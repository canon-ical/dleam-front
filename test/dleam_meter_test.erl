%% 計量の単体試験(Postgres は要らない):backend の CPU の読み、要求の id、記録の行の組み立て。
-module(dleam_meter_test).
-include_lib("eunit/include/eunit.hrl").
-include("dleam_ctx.hrl").

%% 単一スレッドの子プロセス(Postgres の backend と同じ形)を回し、その CPU 時間が読めて、使えば増える。
%% schedstat / stat の /proc/<pid> は thread group leader の分だけなので、BEAM 自身ではなく子で確かめる
cpu_read_and_grow_test() ->
    Port = open_port({spawn_executable, "/bin/sh"}, [{args, ["-c", "while :; do :; done"]}, exit_status]),
    {os_pid, Pid} = erlang:port_info(Port, os_pid),
    try
        timer:sleep(150),
        {ok, First, Src} = dleam_cpu:read(Pid),
        ?assert(lists:member(Src, [schedstat, stat])),
        ?assert(First >= 50000000),
        timer:sleep(150),
        {ok, Second, _} = dleam_cpu:read(Pid),
        ?assert(Second - First >= 50000000)
    after
        os:cmd("kill " ++ integer_to_list(Pid)),
        catch port_close(Port)
    end.

cpu_missing_pid_test() ->
    ?assertEqual(error, dleam_cpu:read(0)),
    ?assertEqual(error, dleam_cpu:read(2147483646)).

ticks_to_ns_test() ->
    ?assertEqual(30000000, dleam_cpu:ticks_to_ns(3)).

%% 要求の id:台をまたぐ転送では引き継ぎ、形が違えば捨てて作り直す。
%% (外の client が付けた dleam-* は dleam/server.gleam が読む前に落とす。ここはその後の形)
request_id_test() ->
    Good = <<"0123456789abcdef0123456789abcdef">>,
    Fwd = {<<"dleam-forwarded">>, <<"1">>},
    ?assertEqual(Good, dleam_meter:begin_request([Fwd, {<<"dleam-request-id">>, Good}])),
    ?assertMatch(#{forwarded_from := <<"b">>},
                 (begin dleam_meter:begin_request([Fwd, {<<"dleam-forwarded-from">>, <<"b">>}]), get(dleam_req) end)),
    %% 転送でない要求の同名の header は無視する(外の client に id も回した台の名も決めさせない)
    ?assertNotEqual(Good, dleam_meter:begin_request([{<<"dleam-request-id">>, Good}])),
    ?assertMatch(#{forwarded_from := undefined},
                 (begin dleam_meter:begin_request([{<<"dleam-forwarded-from">>, <<"b">>}]), get(dleam_req) end)),
    Fresh = dleam_meter:begin_request([Fwd, {<<"dleam-request-id">>, <<"not-a-hex-id">>}]),
    ?assertMatch(<<_:32/binary>>, Fresh),
    ?assertNotEqual(<<"not-a-hex-id">>, Fresh),
    %% 大文字や長さ違いも作り直す
    Upper = <<"0123456789ABCDEF0123456789ABCDEF">>,
    ?assertNotEqual(Upper, dleam_meter:begin_request([Fwd, {<<"dleam-request-id">>, Upper}])),
    ?assertNotEqual(dleam_meter:begin_request([]), dleam_meter:begin_request([])),
    erase(dleam_req).

%% 受けた本文の byte は client の書いた Content-Length を使わない(読んだ byte を後から入れる)
request_bytes_test() ->
    dleam_meter:begin_request([{<<"content-length">>, <<"99999999999999999999">>}]),
    ?assertMatch(#{request_bytes := 0}, get(dleam_req)),
    dleam_meter:set_request_bytes(16777217),
    ?assertMatch(#{request_bytes := 16777217}, get(dleam_req)),
    erase(dleam_req).

%% 記録を有効にしていない(dleam_meter が起きていない)台では finish は何もしない
finish_without_writer_test() ->
    dleam_meter:begin_request([]),
    ?assertEqual(false, dleam_meter:finish(200, <<"ok">>, <<>>, <<>>, 10, [])),
    ?assertEqual(undefined, get(dleam_req)).

%% 認証が通っていない要求はテナントを書かない。busy はテナントに結ぶが認証は通っていない(authed = false)。
%% kill された要求の CPU を、まだ読めれば今の値で近似する
build_row_test() ->
    Ctx = atomics:new(?S_COUNT, []),
    atomics:put(Ctx, ?S_QUEUE_US, 1200),
    atomics:put(Ctx, ?S_ROWS, 3),
    atomics:put(Ctx, ?S_BYTES, 99),
    Req = #{id => <<"i">>, at_us => 1, t0 => erlang:monotonic_time(microsecond), forwarded_from => undefined,
            forwarded_to => undefined, peer_authed => false, request_bytes => 5, database => <<"db">>, role => <<"r">>, kind => <<"single">>, statements => 1,
            ctx => Ctx, stmts => [#{ix => 0, command => <<"SELECT">>, ok => true, rows => 3, bytes => 99, us => 7}]},
    Unauth = dleam_meter_build(Req, 400, <<"auth_failed">>, <<>>, <<>>, 50, []),
    ?assertEqual(false, maps:get(authed, Unauth)),
    ?assertEqual(false, maps:get(tenant, Unauth)),
    ?assertEqual(direct, maps:get(leg, Unauth)),
    ?assertEqual([], maps:get(stmt_rows, Unauth)),
    ?assertEqual(1200, maps:get(queue_us, Unauth)),
    ?assertEqual(undefined, maps:get(exec_us, Unauth)),
    Busy = dleam_meter_build(Req, 503, <<"busy">>, <<>>, <<>>, 50, []),
    ?assertEqual(false, maps:get(authed, Busy)),
    ?assertEqual(true, maps:get(tenant, Busy)),
    %% 回された要求は実行した側の行、回した要求は client に返した側の行
    ?assertEqual(exec, maps:get(leg, dleam_meter_build(Req#{forwarded_from => <<"b">>}, 200, <<"ok">>, <<>>, <<>>, 5, []))),
    Client = dleam_meter_build(Req#{forwarded_to => <<"a">>, peer_authed => true}, 503, <<"unavailable">>, <<>>, <<>>, 5, []),
    ?assertMatch(#{leg := client, client_status := 503, client_result := <<"unavailable">>, forwarded_to := <<"a">>,
                   authed := true, stmt_rows := []}, Client),
    atomics:put(Ctx, ?S_AUTHED, 1),
    Ok = dleam_meter_build(Req, 200, <<"ok">>, <<>>, <<>>, 50, [40]),
    ?assertEqual(true, maps:get(authed, Ok)),
    ?assertMatch([#{json_bytes := 40}], maps:get(stmt_rows, Ok)),
    ?assertEqual(3, maps:get(rows, Ok)),
    ?assertEqual(99, maps:get(datarow_bytes, Ok)),
    ?assertEqual(undefined, maps:get(cpu_ns, Ok)).

%% 便 D2a:流れた接続の種類(S_LANE。dleam_exec が書く)が記録の lane の列に出る。決める前に終わった要求・Ctx の無い要求は NULL
lane_is_recorded_test() ->
    Ctx = atomics:new(?S_COUNT, []),
    Req = #{id => <<"l">>, at_us => 1, t0 => erlang:monotonic_time(microsecond), forwarded_from => undefined,
            forwarded_to => undefined, peer_authed => false, request_bytes => 5, database => <<"db">>, role => <<"r">>, kind => <<"single">>,
            statements => 1, ctx => Ctx, stmts => []},
    ?assertEqual(undefined, maps:get(lane, dleam_meter_build(Req, 503, <<"busy">>, <<>>, <<>>, 50, []))),
    atomics:put(Ctx, ?S_LANE, 1),
    ?assertEqual(<<"dml">>, maps:get(lane, dleam_meter_build(Req, 200, <<"ok">>, <<>>, <<>>, 50, []))),
    atomics:put(Ctx, ?S_LANE, 2),
    Row = dleam_meter_build(Req, 200, <<"ok">>, <<>>, <<>>, 50, []),
    ?assertEqual(<<"ddl">>, maps:get(lane, Row)),
    persistent_term:put(dleam_meter_self, <<"a">>),
    try
        Sql = iolist_to_binary(dleam_meter:render(#{reqs => [Row], cpus => [], lost => #{}})),
        ?assertMatch({_, _}, binary:match(Sql, <<"lease_us, return_us, lane">>)),
        ?assertMatch({_, _}, binary:match(Sql, <<",'ddl','a',200,'ok'">>))
    after
        persistent_term:erase(dleam_meter_self)
    end.

%% build/7 は内部関数。finish が書き手に cast するのと同じ値を、書き手なしで取り出す
dleam_meter_build(Req, Status, Result, Sqlstate, Limit, Bytes, StmtBytes) ->
    put(dleam_req, Req),
    persistent_term:put(dleam_meter_enabled, true),
    Self = self(),
    Writer = spawn(fun() -> receive {'$gen_cast', {record, Row}} -> Self ! {row, Row} end end),
    register(dleam_meter, Writer),
    try
        dleam_meter:finish(Status, Result, Sqlstate, Limit, Bytes, StmtBytes),
        receive {row, Row} -> Row after 1000 -> erlang:error(no_row) end
    after
        persistent_term:erase(dleam_meter_enabled),
        catch unregister(dleam_meter)
    end.

%% SQL:回さなかった要求は両方の組を 1 行で、回された要求は実行の列だけ、回した要求は client の列だけを書き足す
render_legs_test() ->
    persistent_term:put(dleam_meter_self, <<"b">>),
    Base = #{at_us => 1000000, authed => true, tenant => true, database => <<"db">>, role => <<"r">>, kind => <<"single">>,
             statements => 1, statements_done => 1, status => 200, result => <<"ok">>, sqlstate => <<>>,
             limit_hit => <<>>, queue_us => 1, connect_us => undefined, exec_us => 2, total_us => 3, new_conn => false,
             cpu_ns => undefined, cpu_src => none, request_bytes => 10, rows => 1, datarow_bytes => 4,
             response_bytes => 20, heap_bytes => undefined, stmt_rows => [], forwarded_from => undefined},
    Direct = Base#{leg => direct, id => <<"d1">>},
    Exec = Base#{leg => exec, id => <<"e1">>, forwarded_from => <<"a">>},
    Client = #{leg => client, id => <<"c1">>, at_us => 1000000, authed => false, client_status => 503,
               client_result => <<"unavailable">>, client_total_us => 9, forwarded_to => <<"a">>, stmt_rows => []},
    Sql = iolist_to_binary(dleam_meter:render(#{reqs => [Direct, Exec, Exec, Client], cpus => [], lost => #{}})),
    [_, D, E, C | _] = binary:split(Sql, <<"INSERT INTO ">>, [global]),
    ?assertMatch({_, _}, binary:match(D, <<"'d1'">>)),
    ?assertMatch({_, _}, binary:match(D, <<"ON CONFLICT DO NOTHING">>)),
    ?assertMatch({_, _}, binary:match(D, <<"'b',200,'ok',3,NULL)">>)),
    %% 同じ id は 1 つの INSERT に 1 度だけ(ON CONFLICT DO UPDATE は同じ行を 2 度触れない)
    ?assertEqual(1, length(binary:matches(E, <<"'e1'">>))),
    ?assertMatch({_, _}, binary:match(E, <<"DO UPDATE SET at = least(meter.request.at, EXCLUDED.at), node = EXCLUDED.node">>)),
    ?assertEqual(nomatch, binary:match(E, <<"client_status">>)),
    ?assertMatch({_, _}, binary:match(C, <<"(request_id, at, client_node, client_status, client_result, client_total_us, forwarded_to)">>)),
    ?assertMatch({_, _}, binary:match(C, <<"'b',503,'unavailable',9,'a')">>)),
    ?assertEqual(nomatch, binary:match(C, <<" node = ">>)),
    persistent_term:erase(dleam_meter_self).

%% 画面の道の行(meter 便):screen・sha256 を持つ行は、その 2 列を足した INSERT に分ける。鍵の道の行の INSERT は列を替えない。
%% 回された要求(exec)は実行の列と画面の 2 列だけ、回さなかった要求(direct)は client の列も書く
render_screen_test() ->
    persistent_term:put(dleam_meter_self, <<"b">>),
    Sha = binary:copy(<<"a">>, 64),
    Base = #{at_us => 1000000, authed => true, tenant => true, database => <<"db">>, role => <<"r">>, kind => <<"single">>,
             statements => 1, statements_done => 1, status => 200, result => <<"ok">>, sqlstate => <<>>,
             limit_hit => <<>>, queue_us => 1, connect_us => undefined, exec_us => 2, total_us => 3, new_conn => false,
             cpu_ns => undefined, cpu_src => none, request_bytes => 10, rows => 1, datarow_bytes => 4,
             response_bytes => 20, heap_bytes => undefined, stmt_rows => [], forwarded_from => undefined},
    Key = Base#{leg => direct, id => <<"k1">>},
    Direct = Base#{leg => direct, id => <<"s1">>, screen => <<"todo">>, sha256 => Sha},
    Exec = Base#{leg => exec, id => <<"s2">>, forwarded_from => <<"a">>, screen => <<"todo">>, sha256 => Sha},
    Sql = iolist_to_binary(dleam_meter:render(#{reqs => [Key, Direct, Exec], cpus => [], lost => #{}})),
    Inserts = binary:split(Sql, <<"INSERT INTO ">>, [global, trim_all]),
    ?assertEqual(3, length(Inserts)),
    [K, S1, S2] = Inserts,
    ?assertEqual(nomatch, binary:match(K, <<"sha256">>)),
    ?assertMatch({_, _}, binary:match(S1, <<"forwarded_to, screen, sha256)">>)),
    ?assertMatch({_, _}, binary:match(S1, <<"'todo','", Sha/binary, "')">>)),
    ?assertMatch({_, _}, binary:match(S1, <<"'s1'">>)),
    ?assertMatch({_, _}, binary:match(S2, <<"(request_id, at, node, forwarded_from">>)),
    ?assertMatch({_, _}, binary:match(S2, <<"screen = EXCLUDED.screen, sha256 = EXCLUDED.sha256">>)),
    ?assertEqual(nomatch, binary:match(S2, <<"client_status">>)),
    persistent_term:erase(dleam_meter_self).

%% 画面の名と指紋は要求の行に溜まる。要求の計量を起こしていない呼び(dleam_screen:run の試し)では何もしない
screen_identity_test() ->
    ?assertEqual(nil, dleam_meter:screen(<<"todo">>, <<"x">>)),
    dleam_meter:begin_request([]),
    ?assertEqual(nil, dleam_meter:screen(<<"todo">>, <<"abc">>)),
    ?assertMatch(#{screen := <<"todo">>, sha256 := <<"abc">>}, get(dleam_req)),
    erase(dleam_req).

%% Postgres が値を受けなかった batch は 2 つに割る。1 行になったら捨てる。捨てた件数の行は前の半分に付ける
split_test() ->
    R = fun(I) -> #{id => integer_to_binary(I), stmt_rows => []} end,
    Lost = #{{request, buffer_full} => {1, 1, 1}},
    {A, B} = dleam_meter:split(#{reqs => [R(1), R(2), R(3)], cpus => [#{at_us => 1}], lost => Lost}),
    ?assertMatch(#{reqs := [_, _], cpus := [], lost := Lost}, A),
    ?assertMatch(#{reqs := [_], cpus := [_]}, B),
    ?assertEqual(#{}, maps:get(lost, B)),
    ?assertEqual(single, dleam_meter:split(#{reqs => [R(1)], cpus => [], lost => #{}})),
    ?assertMatch({#{reqs := [], lost := Lost}, #{reqs := [_]}}, dleam_meter:split(#{reqs => [R(1)], cpus => [], lost => Lost})),
    ?assertEqual(gap_only, dleam_meter:split(#{reqs => [], cpus => [], lost => Lost})).

%% 文字の値:NUL と UTF-8 でない byte を含む値は ? に替える(文を途中で切らない・22021 で詰まらない)。' は重ねる
quote_test() ->
    ?assertEqual(<<"'it''s'">>, iolist_to_binary(dleam_meter:q(<<"it's">>))),
    ?assertEqual(<<"'日本'"/utf8>>, iolist_to_binary(dleam_meter:q(<<"日本"/utf8>>))),
    ?assertEqual(<<"'a?b'">>, iolist_to_binary(dleam_meter:q(<<"a", 0, "b">>))),
    ?assertEqual(<<"'a?''b'">>, iolist_to_binary(dleam_meter:q(<<"a", 255, "'b">>))),
    ?assertEqual(<<"NULL">>, dleam_meter:q(undefined)).

%% ---------------------------------------------------------------- DU(便 f0)
%% 1 要求の DU:max(1, ceil(ページ ÷ 128) + ceil(max(0, WAL − FPI × 8192) ÷ 2048))。境の前後で数える
du_formula_test() ->
    D = fun dleam_meter:du/3,
    %% 最小 1(何も触らない・読めない)
    ?assertEqual(1, D(0, 0, 0)),
    ?assertEqual(1, D(undefined, undefined, undefined)),
    %% 読み:128 ページで 1、129 で 2(切り上げ)
    ?assertEqual(1, D(128, 0, 0)),
    ?assertEqual(2, D(129, 0, 0)),
    ?assertEqual(1742, D(222947, 0, 0)),            % unit.v0 の全社検索 222,947 ページ = 1,742 DU
    %% 書き:2048 byte で 1、2049 で 2。書きの文はページと WAL の和(往復の最小は 1 回だけ)
    ?assertEqual(1, D(0, 2048, 0)),
    ?assertEqual(2, D(0, 2049, 0)),
    ?assertEqual(3, D(5, 2049, 0)),
    %% FPI は 1 件 8192 byte を引く。引きすぎは 0 で止める
    ?assertEqual(1, D(0, 8192 + 100, 1)),
    ?assertEqual(2, D(1, 8192 * 2 + 2048, 2)),
    ?assertEqual(1, D(0, 4000, 3)),
    %% 読めなかった項は 0(ページだけ読めた・WAL は読めて FPI が読めない)
    ?assertEqual(3, D(300, undefined, undefined)),
    ?assertEqual(1, D(undefined, 100000, undefined)).

%% 前段の DU の値は infra/du.env と同じ(片方だけ替えると落ちる)
du_env_test() ->
    {ok, Bin} = file:read_file(du_env_path()),
    Get = fun(K) ->
              {match, [V]} = re:run(Bin, <<"(?m)^", K/binary, "=([0-9]+)">>, [{capture, all_but_first, binary}]),
              binary_to_integer(V)
          end,
    Pages = Get(<<"DLEAM_DU_PAGES">>), Wal = Get(<<"DLEAM_DU_WAL_BYTES">>), Fpi = Get(<<"DLEAM_DU_FPI_BYTES">>),
    ?assertEqual(1, dleam_meter:du(Pages, 0, 0)),
    ?assertEqual(2, dleam_meter:du(Pages + 1, 0, 0)),
    ?assertEqual(1, dleam_meter:du(0, Wal, 0)),
    ?assertEqual(2, dleam_meter:du(0, Wal + 1, 0)),
    ?assertEqual(1, dleam_meter:du(0, Fpi + Wal, 1)),
    ?assertEqual(2, dleam_meter:du(0, Fpi + Wal + 1, 1)).

du_env_path() ->
    %% 試験は front/ でも build の下でも走る。上へ辿って infra/du.env を探す
    find_up(filename:absname("."), 6).

find_up(_Dir, 0) -> erlang:error(du_env_not_found);
find_up(Dir, N) ->
    P = filename:join([Dir, "infra", "du.env"]),
    case filelib:is_regular(P) of
        true -> P;
        false -> find_up(filename:dirname(Dir), N - 1)
    end.

%% 要求の atomics のページ・FPI が記録の行に入り、SQL の du の列に式の値が出る
build_and_render_du_test() ->
    Ctx = atomics:new(?S_COUNT, []),
    atomics:put(Ctx, ?S_AUTHED, 1),
    atomics:put(Ctx, ?S_PAGES, 300 + 1),
    atomics:put(Ctx, ?S_FPI, 1 + 1),
    atomics:put(Ctx, ?S_WAL, 8192 + 3000 + 1),
    %% 核の接続を借りてから返すまでと後始末(便 C1。+1 で書く、0 = 借りていない)
    atomics:put(Ctx, ?S_LEASE_US, 1234 + 1),
    atomics:put(Ctx, ?S_RETURN_US, 0 + 1),
    Req = #{id => <<"du1">>, at_us => 1, t0 => erlang:monotonic_time(microsecond), forwarded_from => undefined,
            forwarded_to => undefined, peer_authed => false, request_bytes => 5, database => <<"db">>, role => <<"r">>,
            kind => <<"single">>, statements => 1, ctx => Ctx, stmts => []},
    Row = dleam_meter_build(Req, 200, <<"ok">>, <<>>, <<>>, 90000, []),
    ?assertMatch(#{pages := 300, wal_fpi := 1, wal_bytes := 11192, lease_us := 1234, return_us := 0}, Row),
    %% 読めなかった要求(atomics が 0)は NULL
    Ctx2 = atomics:new(?S_COUNT, []),
    atomics:put(Ctx2, ?S_AUTHED, 1),
    Row2 = dleam_meter_build(Req#{id => <<"du2">>, ctx => Ctx2}, 200, <<"ok">>, <<>>, <<>>, 90000, []),
    ?assertMatch(#{pages := undefined, wal_fpi := undefined, wal_bytes := undefined, lease_us := undefined,
                   return_us := undefined}, Row2),
    persistent_term:put(dleam_meter_self, <<"a">>),
    try
        Sql = iolist_to_binary(dleam_meter:render(#{reqs => [Row, Row2], cpus => [], lost => #{}})),
        ?assertMatch({_, _}, binary:match(Sql, <<"wal_bytes, pages, wal_fpi, du, lease_us, return_us, lane, client_node">>)),
        %% 300 ページ = 3、正味の WAL 3000 byte = 2 → 5。応答 90,000 byte(units 22)は入らない
        ?assertMatch({_, _}, binary:match(Sql, <<",11192,300,1,5,1234,0,NULL,'a',200,'ok'">>)),
        %% 読めなかった要求は最小の 1
        ?assertMatch({_, _}, binary:match(Sql, <<",NULL,NULL,NULL,1,NULL,NULL,NULL,'a',200,'ok'">>))
    after
        persistent_term:erase(dleam_meter_self)
    end.

%% 台の数の採り(便 C1):meter.conn_sample の行は CPU の行と分けて書き、核の session の数は書く時に数える
conn_sample_render_test() ->
    persistent_term:put(dleam_meter_self, <<"a">>),
    try
        Row = #{table => conn_sample, at_us => 1700000000000000, node => <<"a">>, interval_ms => 10000, lent => 2, idle => 5,
                third => 0, listen => 0, client_sessions => 40, queued => 1, auth => 3, internal => 4, unanswered => 0},
        Sql = iolist_to_binary(dleam_meter:render(#{reqs => [], cpus => [Row], lost => #{}})),
        ?assertMatch({_, _}, binary:match(Sql, <<"INSERT INTO meter.conn_sample (at, node, interval_ms, lent, idle, third, listen, "
                                                 "client_sessions, queued, auth, internal, unanswered, core_sessions, core_source, "
                                                 "core_at) VALUES (">>)),
        %% 数えるのは核の席の数(便 C6、dleam.core_sessions の seat)、無ければ SECURITY DEFINER の関数(便 C1r3。書き手の role で
        %% pg_stat_activity を読むと自分の backend しか数えない)
        ?assertMatch({_, _}, binary:match(Sql, <<",'a',10000,2,5,0,0,40,1,3,4,0,"
                                                 "COALESCE(meter.core_seat(), meter.core_client_backends()),"
                                                 "CASE WHEN meter.core_seat() IS NULL THEN 'pg_stat_activity' ELSE 'core_seat' END,now())">>)),
        %% 前の形の行(数えの無い行)は NULL
        Old = maps:without([auth, internal, unanswered], Row),
        ?assertMatch({_, _}, binary:match(iolist_to_binary(dleam_meter:render(#{reqs => [], cpus => [Old], lost => #{}})),
                                          <<",40,1,NULL,NULL,NULL,">>)),
        %% CPU の表には入らない
        ?assertEqual(nomatch, binary:match(Sql, <<"meter.cpu_sample">>))
    after
        persistent_term:erase(dleam_meter_self)
    end.

%% 統計の問いの 1 行と差(dleam_pg_text)
stats_row_test() ->
    Cell = fun(null) -> <<-1:32/signed>>; (V) -> <<(byte_size(V)):32, V/binary>> end,
    Row = fun(Vs) -> iolist_to_binary([<<(length(Vs)):16>> | [Cell(V) || V <- Vs]]) end,
    ?assertEqual({10, 1, 7}, dleam_pg_text:stats_row(Row([<<"10">>, <<"1">>, <<"7">>]))),
    ?assertEqual(undefined, dleam_pg_text:stats_row(Row([<<"10">>, <<"1">>, null]))),
    ?assertEqual(undefined, dleam_pg_text:stats_row(Row([<<"10">>]))),
    ?assertEqual(#{wal_bytes => 5, wal_fpi => 0, pages => 3}, dleam_pg_text:stats_delta({10, 1, 7}, {15, 1, 10})),
    %% 統計を消された(どれかが減った)・起点が無い:3 つとも分からない
    ?assertEqual(#{wal_bytes => undefined, wal_fpi => undefined, pages => undefined},
                 dleam_pg_text:stats_delta({10, 1, 7}, {15, 1, 2})),
    ?assertEqual(#{wal_bytes => undefined, wal_fpi => undefined, pages => undefined},
                 dleam_pg_text:stats_delta(undefined, {15, 1, 2})).

%% 対話の口の借りの時間(便 C1r3):取引の行は取引の終わりで INSERT し、返した時の lease_us・return_us は後から UPDATE で足す。
%% 同じ batch では行の INSERT の後に流す。足しは行ではないので、溢れても meter.gap に数えない
ws_lease_render_test() ->
    persistent_term:put(dleam_meter_self, <<"a">>),
    try
        Lease = #{leg => ws_lease, id => <<"tx1">>, at_us => 1, authed => true, stmt_rows => [], lease_us => 950,
                  return_us => 35},
        Closed = Lease#{id => <<"tx2">>, return_us => undefined},
        Sql = iolist_to_binary(dleam_meter:render(#{reqs => [Lease, Closed], cpus => [], lost => #{}})),
        ?assertMatch({_, _}, binary:match(Sql, <<"UPDATE meter.request AS r SET lease_us = v.l, return_us = v.rt FROM (VALUES ">>)),
        ?assertMatch({_, _}, binary:match(Sql, <<"('tx1',950::bigint,35::bigint)">>)),
        ?assertMatch({_, _}, binary:match(Sql, <<"('tx2',950::bigint,NULL::bigint)">>)),
        ?assertEqual(nomatch, binary:match(Sql, <<"INSERT">>))
    after
        persistent_term:erase(dleam_meter_self)
    end.

%% 溜めた要求を古い順に flush_rows 件ずつ(便 C6)。Reqs は新しい順
take_oldest_test() ->
    ?assertEqual({[1, 2], [5, 4, 3]}, dleam_meter:take_oldest([5, 4, 3, 2, 1], 2)),
    ?assertEqual({[1, 2, 3], []}, dleam_meter:take_oldest([3, 2, 1], 3)),
    ?assertEqual({[1, 2, 3], []}, dleam_meter:take_oldest([3, 2, 1], 200)),
    ?assertEqual({[], []}, dleam_meter:take_oldest([], 200)).
