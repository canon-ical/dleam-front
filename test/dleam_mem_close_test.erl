%% 核のメモリの断り・切り・遊ぶ接続の閉じを、全テナントのプールの捨てにしないことの試し(便 M6a)。
%%
%% 核(business/dleam-core、host/MEM.md の見張り)は線を越えると、遊んでいる太った箱を `FATAL 57P05`(idle の閉じ)で閉じ、一番重い
%% テナントの一番大きい箱を `FATAL 53200 out of memory`(DETAIL は dleam_exec:mem_kill_detail/0)で切る。切りの印を名替えの外の
%% CHECK_FOR_INTERRUPTS が先に拾うと素の `FATAL 57P01` で終わる。前段は今まで、実行中の FATAL を全部 sock_closed として受け、
%% distrust で全部のプールを捨てていた。
%%
%% 核の代わり:PG の bin(DLEAM_TEST_PG_BIN、既定 /usr/lib/postgresql/18/bin)で立てた Postgres の前に Unix socket の中継を置く
%% (dleam_tx_conn_test と同じ形)。中継は arm/3 で database ごとに、次の形で FATAL を差し込んで両側を閉じる:
%%   now        すぐ(遊んでいる接続を核が閉じた = 57P05 の閉じ)
%%   on_next    客の次の字を渡さずに(貸しの入れ違い:文を送った直後に閉じが届く。返事は 1 つも無い)
%%   {after, N} 客の字は渡し、PG の返事を N 個渡した後(文が走った後 = 実行中の切り)
%%   at_commit  客の字は渡し、PG の返事を COMMIT の CommandComplete の手前まで渡した所(COMMIT の返事待ち)
%%   close      客の次の字を渡さずに、FATAL 無しで閉じる(遊んでいる間の切断)
%% 「全部のプールを捨てた」(distrust)は、前段が中継へ開いた接続の数(database ごとの accept の数)で見る:捨てると、別のテナントの次の
%% 要求も新しい接続を開く。同期の受け手の名を置いた PG(受け手は居ない)で xid を取る取引は COMMIT が待つので、文は読みだけの
%% `select 'm6a_mark'` で、PG に届いた回数を中継が渡した印の数で数える(同じ文を 2 度流していないこと)。PG の bin が無ければ飛ばす。
%%
%% 便 X8:核の X6 が DDL を塞ぐ DML の session を終わらせる `FATAL 53000`(文言の頭は X7 の断りと同じ)も、同じ中継で差し込んで
%% 全テナントのプールを捨てないことを見る。
-module(dleam_mem_close_test).
-include_lib("eunit/include/eunit.hrl").
-include_lib("epgsql/include/epgsql.hrl").

%% ---------------------------------------------------------------- 分けと答え(PG 無し)

err(Code, Message, Detail) ->
    #error{severity = fatal, code = Code, message = Message,
           extra = [{severity, <<"FATAL">>}] ++ [{detail, Detail} || Detail =/= undefined]}.

kill_53200() -> err(<<"53200">>, <<"out of memory">>, dleam_exec:mem_kill_detail()).
kill_57p01() -> err(<<"57P01">>, <<"terminating connection due to administrator command">>, dleam_exec:mem_kill_detail()).
admin_57p01() -> err(<<"57P01">>, <<"terminating connection due to administrator command">>, undefined).
idle_57p05() -> err(<<"57P05">>, <<"terminating connection due to idle-session timeout">>, undefined).

fatal_kind_test() ->
    ?assertEqual(mem_kill, dleam_exec:fatal_kind(kill_53200())),
    %% 帳簿の断りの 53200(DETAIL は Failed on request of size …)も同じ
    ?assertEqual(mem_kill, dleam_exec:fatal_kind(err(<<"53200">>, <<"out of memory">>, <<"Failed on request of size 1048576.">>))),
    ?assertEqual(mem_kill, dleam_exec:fatal_kind(kill_57p01())),
    ?assertEqual(other, dleam_exec:fatal_kind(admin_57p01())),
    ?assertEqual(other, dleam_exec:fatal_kind(err(<<"57P01">>, <<"terminating connection due to administrator command">>,
                                                  <<"something else">>))),
    ?assertEqual(idle_close, dleam_exec:fatal_kind(idle_57p05())),
    ?assertEqual(other, dleam_exec:fatal_kind(err(<<"57P02">>, <<"crash">>, undefined))),
    ?assertEqual(other, dleam_exec:fatal_kind(err(<<"08006">>, <<"x">>, undefined))).

%% COMMIT を送る前の段の切りはその要求の 400(code 53200、本文は Postgres の message)。57P01 の切りも 53200 で返す
fatal_outcome_before_commit_is_400_test() ->
    [begin
         {error, {postgres, Pg}} = dleam_exec:fatal_outcome(E, #{stage => Stage}),
         ?assertEqual(<<"out of memory">>, element(2, Pg)),
         ?assertEqual(<<"53200">>, element(3, Pg)),
         ?assertEqual({some, dleam_exec:mem_kill_detail()}, element(4, Pg))
     end || E <- [kill_53200()], Stage <- [main, wal_before]],
    {error, {postgres, Pg2}} = dleam_exec:fatal_outcome(kill_57p01(), #{stage => main}),
    ?assertEqual(<<"53200">>, element(3, Pg2)).

%% COMMIT の返事を待つ段より後は、結果の分からない COMMIT の 503(400 にしない)
fatal_outcome_after_commit_is_unknown_test() ->
    [?assertMatch({error, {unavailable, <<"the database session ended", _/binary>>}},
                  dleam_exec:fatal_outcome(E, #{stage => Stage}))
     || E <- [kill_53200(), kill_57p01(), idle_57p05()], Stage <- [commit, check, discard, wal_after]].

%% 流し直せない 57P05(走った後・流し直した後)は 503。distrust は呼ばない(下の試しで数で見る)
fatal_outcome_idle_close_is_503_test() ->
    ?assertMatch({error, {unavailable, <<"the database closed the idle connection", _/binary>>}},
                 dleam_exec:fatal_outcome(idle_57p05(), #{stage => main})).

%% 便 X8:核の字(契約 2026-12-08_05、核 X6)
ddl_head() -> <<"dleam: database busy: this database is running DDL">>.
ddl_detail() ->
    <<"The server ended this session because its open transaction held locks that DDL on this database was waiting for.">>.
ddl_evict_53000() -> err(<<"53000">>, ddl_head(), ddl_detail()).

%% 番号と文言の頭の両方で分ける。字の違う 53000 の FATAL は other のまま
ddl_evict_kind_test() ->
    ?assertEqual(ddl_evict, dleam_exec:fatal_kind(ddl_evict_53000())),
    ?assertEqual(ddl_evict, dleam_exec:fatal_kind(err(<<"53000">>, <<(ddl_head())/binary, " (more)">>, undefined))),
    [?assertEqual(other, dleam_exec:fatal_kind(err(Code, Message, ddl_detail())))
     || {Code, Message} <- [{<<"53000">>, <<"the cluster's DDL lane is busy">>},
                            {<<"53000">>, <<"dleam: database busy: this database is running">>},
                            {<<"53000">>, <<"ERROR: ", (ddl_head())/binary>>},
                            {<<"53000">>, <<>>},
                            {<<"53400">>, ddl_head()},
                            {<<"57P01">>, ddl_head()}]].

%% COMMIT を送る前の段:Postgres のエラーのまま返り、/sql の答えは X7 の断りと同じ(503 + Retry-After 1・retryable・busy/ddl_running)
ddl_evict_before_commit_is_503_busy_test() ->
    [begin
         {error, {postgres, Pg}} = dleam_exec:fatal_outcome(ddl_evict_53000(), #{stage => Stage}),
         assert_ddl_running_503(Pg)
     end || Stage <- [main, wal_before]].

assert_ddl_running_503(Pg) ->
    {outcome, Status, Headers, Body, Verdict} = 'dleam@server':postgres_outcome(Pg),
    ?assertEqual(503, Status),
    ?assertEqual([{<<"retry-after">>, <<"1">>}], Headers),
    ?assertEqual({verdict, <<"busy">>, <<"53000">>, <<"ddl_running">>, []}, Verdict),
    ?assertNotEqual(nomatch, string:find(Body, <<"\"neon:retryable\":true">>)).

%% COMMIT の返事を待つ段より後は、結果の分からない COMMIT の 503
ddl_evict_after_commit_is_unknown_test() ->
    [?assertMatch({error, {unavailable, <<"the database session ended (FATAL 53000", _/binary>>}},
                  dleam_exec:fatal_outcome(ddl_evict_53000(), #{stage => Stage}))
     || Stage <- [commit, check, discard, wal_after]].

closed_before_reply_test() ->
    ?assert(dleam_exec:closed_before_reply({error, sock_closed}, false)),
    ?assertNot(dleam_exec:closed_before_reply({error, sock_closed}, true)),
    ?assert(dleam_exec:closed_before_reply({exit, {noproc, x}}, false)),
    ?assertNot(dleam_exec:closed_before_reply({exit, {noproc, x}}, true)),
    ?assert(dleam_exec:closed_before_reply({error, {sock_error, econnreset}}, false)),
    ?assertNot(dleam_exec:closed_before_reply({error, sync_required}, false)),
    ?assertNot(dleam_exec:closed_before_reply({ok, #{}}, false)).

%% /v2:核の閉じの分け(dleam_exec:fatal_kind/1 と同じ)と、commit しえた往復
ws_core_close_test() ->
    D = dleam_exec:mem_kill_detail(),
    ?assert(dleam_ws:core_close(<<"53200">>, #{})),
    ?assert(dleam_ws:core_close(<<"57P05">>, #{})),
    %% X8:DDL のための終わらせ(字の違う 53000 は今のまま)
    ?assert(dleam_ws:core_close(<<"53000">>, #{$M => ddl_head()})),
    ?assertNot(dleam_ws:core_close(<<"53000">>, #{$M => <<"the cluster's DDL lane is busy">>})),
    ?assertNot(dleam_ws:core_close(<<"53000">>, #{})),
    ?assert(dleam_ws:core_close(<<"57P01">>, #{$D => D})),
    ?assertNot(dleam_ws:core_close(<<"57P01">>, #{})),
    ?assertNot(dleam_ws:core_close(<<"57P01">>, #{$D => <<"x">>})),
    ?assertNot(dleam_ws:core_close(<<"08006">>, #{})).

ws_may_have_committed_test() ->
    Rt = #{commit => false, may_commit => false, sync_warning => false, start_tx => $T, began => false, ccs => 0},
    ?assertNot(dleam_ws:may_have_committed(Rt)),
    %% 取引の中の往復:文が済んでも commit していない
    ?assertNot(dleam_ws:may_have_committed(Rt#{ccs => 3})),
    ?assert(dleam_ws:may_have_committed(Rt#{commit => true})),
    ?assert(dleam_ws:may_have_committed(Rt#{may_commit => true})),
    ?assert(dleam_ws:may_have_committed(Rt#{sync_warning => true})),
    %% 取引の外で始まった往復:文が済んでいなければ何も commit していない、済んでいれば暗黙の取引の commit がありうる
    ?assertNot(dleam_ws:may_have_committed(Rt#{start_tx => $I})),
    ?assert(dleam_ws:may_have_committed(Rt#{start_tx => $I, ccs => 1})),
    %% BEGIN で始めた往復は往復の終わりに commit しない
    ?assertNot(dleam_ws:may_have_committed(Rt#{start_tx => $I, ccs => 2, began => true})).

%% 核の文の写し(DLEAM_CORE_SRC に核の木 business/dleam-core を渡した時だけ。台の試し front/test/ci/mem-core-box.sh が渡す):
%% 見張りの切りの DETAIL と遊ぶ接続の閉じの code が核の字と同じ。核の文が替われば落ちる
core_texts_test() ->
    case os:getenv("DLEAM_CORE_SRC") of
        false -> ?debugMsg("DLEAM_CORE_SRC が無いので核の字の照らしを飛ばす");
        Dir ->
            {ok, Intr} = file:read_file(filename:join(Dir, "guest/layer/intr_sig.c")),
            ?assertNotEqual(nomatch, binary:match(Intr, <<"errdetail(\"", (dleam_exec:mem_kill_detail())/binary, "\")">>)),
            ?assertNotEqual(nomatch, binary:match(Intr, <<"ERRCODE_OUT_OF_MEMORY">>)),
            {ok, Link} = file:read_file(filename:join(Dir, "host/src/link.rs")),
            ?assertNotEqual(nomatch, binary:match(Link, <<"\"57P05\", \"terminating connection due to idle-session timeout\"">>))
    end.

%% ---------------------------------------------------------------- Postgres と中継

pg_bin() ->
    Bin = case os:getenv("DLEAM_TEST_PG_BIN") of false -> "/usr/lib/postgresql/18/bin"; B -> B end,
    case filelib:is_file(Bin ++ "/postgres") of true -> {ok, Bin}; false -> none end.

sh(Cmd) -> string:trim(os:cmd(Cmd)).

start_pg(Bin) ->
    Dir = sh("mktemp -d /tmp/dleam-m6a.XXXXXX"),
    Sock = Dir ++ "/sock",
    Data = Dir ++ "/data",
    Port = 61800 + rand:uniform(199),
    ok = filelib:ensure_dir(Sock ++ "/x"),
    _ = sh(Bin ++ "/initdb -D " ++ Data ++ " -U postgres --auth=trust >/dev/null 2>&1"),
    %% 書ける primary(TCP も開く)で同期の受け手の名を置く(前段の確かめ dleam_exec:writable_query/0 が空を断る)。受け手は居ないので
    %% xid を取る取引の COMMIT は待つ:試しの文は nextval だけ
    Opts = "-p " ++ integer_to_list(Port) ++ " -c listen_addresses='127.0.0.1' -c unix_socket_directories=" ++ Sock
        ++ " -c fsync=off -c lc_messages=C",
    _ = sh(Bin ++ "/pg_ctl -D " ++ Data ++ " -l " ++ Dir ++ "/log -w -o \"" ++ Opts ++ "\" start >/dev/null 2>&1"),
    Psql = fun(Db, Sql) -> sh(Bin ++ "/psql -X -At -h " ++ Sock ++ " -p " ++ integer_to_list(Port)
                              ++ " -U postgres -d " ++ Db ++ " -c \"" ++ Sql ++ "\" 2>&1") end,
    ?assertEqual("f", Psql("postgres", "select pg_is_in_recovery()")),
    [_ = Psql("postgres", "create database " ++ D) || D <- ["m6a_a", "m6a_b"]],
    %% 名は作った後に置く(置いた後に xid を取る文は COMMIT で待ち続ける)
    _ = Psql("postgres", "alter system set synchronous_standby_names = 'm6a_nobody'"),
    "t" = Psql("postgres", "select pg_reload_conf()"),
    true = until(fun() -> Psql("postgres", "show synchronous_standby_names") =:= "m6a_nobody" end, 5000),
    #{dir => Dir, data => Data, bin => Bin, psql => Psql, path => Sock ++ "/.s.PGSQL." ++ integer_to_list(Port)}.

stop_pg(#{dir := Dir, data := Data, bin := Bin}) ->
    _ = sh(Bin ++ "/pg_ctl -D " ++ Data ++ " -m immediate stop >/dev/null 2>&1"),
    _ = sh("rm -rf " ++ Dir),
    ok.

%% 中継が PG へ渡した試しの文の数(全部の database の和)
marks(#{tab := Tab}) ->
    case ets:lookup(Tab, marks) of [{_, N}] -> N; [] -> 0 end.

proxy_start(Upstream, Dir) ->
    Path = Dir ++ "/proxy.sock",
    Tab = ets:new(m6a_proxy, [public, set]),
    Parent = self(),
    Pid = spawn(fun() ->
        {ok, L} = gen_tcp:listen(0, [{ifaddr, {local, Path}}, binary, {active, false}, {packet, raw}]),
        Parent ! {proxy_up, self()},
        accept_loop(L, Upstream, Tab)
    end),
    receive {proxy_up, Pid} -> ok after 5000 -> error(proxy_not_up) end,
    #{path => Path, tab => Tab, pid => Pid}.

accept_loop(L, Upstream, Tab) ->
    {ok, Client} = gen_tcp:accept(L),
    R = spawn(fun() -> receive {go, C} -> relay_start(C, Upstream, Tab) end end),
    ok = gen_tcp:controlling_process(Client, R),
    R ! {go, Client},
    accept_loop(L, Upstream, Tab).

relay_start(Client, Upstream, Tab) ->
    {ok, Up} = gen_tcp:connect({local, Upstream}, 0, [binary, {active, true}, {packet, raw}]),
    %% startup の packet(型の byte 無し)から database を読む
    {ok, <<Len:32>>} = gen_tcp:recv(Client, 4),
    {ok, Body} = gen_tcp:recv(Client, Len - 4),
    Db = startup_db(Body),
    ets:insert(Tab, {{relay, self()}, Db}),
    ets:update_counter(Tab, {accepts, Db}, 1, {{accepts, Db}, 0}),
    ok = gen_tcp:send(Up, <<Len:32, Body/binary>>),
    ok = inet:setopts(Client, [{active, true}]),
    relay(Client, Up, Tab, #{mode => none, buf => <<>>, passed => 0}).

startup_db(<<_Proto:32, Rest/binary>>) -> kv(binary:split(Rest, <<0>>, [global])).

kv([<<"database">>, Db | _]) -> Db;
kv([_, _ | T]) -> kv(T);
kv(_) -> <<>>.

fatal_bytes({Code, Message, Detail}) ->
    Fields = [<<"SFATAL", 0, "VFATAL", 0>>, <<$C, Code/binary, 0>>, <<$M, Message/binary, 0>>,
              [<<$D, Detail/binary, 0>> || Detail =/= undefined], <<0>>],
    Bin = iolist_to_binary(Fields),
    <<$E, (byte_size(Bin) + 4):32, Bin/binary>>.

cut(Client, Up, Tab, Fatal) ->
    ets:update_counter(Tab, cuts, 1, {cuts, 0}),
    case Fatal of
        none -> ok;
        _ -> _ = gen_tcp:send(Client, fatal_bytes(Fatal))
    end,
    gen_tcp:close(Client), gen_tcp:close(Up),
    ets:delete(Tab, {relay, self()}).

relay(Client, Up, Tab, #{mode := Mode} = S) ->
    receive
        {arm, now, Fatal} -> cut(Client, Up, Tab, Fatal);
        {arm, M, Fatal} -> relay(Client, Up, Tab, S#{mode := {M, Fatal}, passed := 0});
        disarm -> relay(Client, Up, Tab, S#{mode := none});
        {tcp, Client, _} when element(1, Mode) =:= on_next -> cut(Client, Up, Tab, element(2, Mode));
        {tcp, Client, _} when element(1, Mode) =:= close -> cut(Client, Up, Tab, none);
        {tcp, Client, D} ->
            length(binary:matches(D, <<"m6a_mark">>)) > 0
                andalso ets:update_counter(Tab, marks, length(binary:matches(D, <<"m6a_mark">>)), {marks, 0}),
            ok = gen_tcp:send(Up, D), relay(Client, Up, Tab, S);
        {tcp, Up, D} when Mode =:= none -> _ = gen_tcp:send(Client, D), relay(Client, Up, Tab, S);
        {tcp, Up, D} -> upstream(Client, Up, Tab, S#{buf := <<(maps:get(buf, S))/binary, D/binary>>});
        {tcp_closed, _} -> gen_tcp:close(Client), gen_tcp:close(Up), ets:delete(Tab, {relay, self()})
    end.

%% 武装した中継:PG の返事を message ごとに渡し、決めた所で FATAL を差し込んで閉じる
upstream(Client, Up, Tab, #{mode := {M, Fatal}, buf := Buf, passed := P} = S) ->
    case Buf of
        <<T, Len:32, Rest/binary>> when byte_size(Rest) >= Len - 4 ->
            <<Body:(Len - 4)/binary, Rest2/binary>> = Rest,
            Stop = case M of
                       {'after', N} -> P >= N;
                       at_commit -> T =:= $C andalso Body =:= <<"COMMIT", 0>>;
                       _ -> false
                   end,
            case Stop of
                true -> cut(Client, Up, Tab, Fatal);
                false ->
                    _ = gen_tcp:send(Client, <<T, Len:32, Body/binary>>),
                    upstream(Client, Up, Tab, S#{buf := Rest2, passed := P + 1})
            end;
        _ ->
            relay(Client, Up, Tab, S)
    end.

%% database の今の中継に武装を送る(Mode は上の頭書き)
arm(#{tab := Tab}, Db, Mode, Fatal) ->
    [R ! {arm, Mode, Fatal} || {{relay, R}, D} <- ets:tab2list(Tab), D =:= Db],
    ok.

disarm(#{tab := Tab}, Db) ->
    [R ! disarm || {{relay, R}, D} <- ets:tab2list(Tab), D =:= Db],
    ok.

accepts(#{tab := Tab}, Db) ->
    case ets:lookup(Tab, {accepts, Db}) of [{_, N}] -> N; [] -> 0 end.

cuts(#{tab := Tab}) ->
    case ets:lookup(Tab, cuts) of [{_, N}] -> N; [] -> 0 end.

%% 中継の今の接続の数(database ごと)。閉じが中継に届くまで待つのに使う
relays(#{tab := Tab}, Db) ->
    length([R || {{relay, R}, D} <- ets:tab2list(Tab), D =:= Db]).

until(F, Ms) ->
    T = erlang:monotonic_time(millisecond) + Ms,
    until_loop(F, T).

until_loop(F, T) ->
    case F() of
        true -> true;
        false ->
            case erlang:monotonic_time(millisecond) >= T of
                true -> false;
                false -> receive after 5 -> until_loop(F, T) end
            end
    end.

-define(A, <<"m6a_a">>).
-define(B, <<"m6a_b">>).

run(Db) ->
    dleam_exec:execute(Db, <<"postgres">>, <<"x">>, [{<<"select 'm6a_mark'::text">>, []}], none).

%% A に遊んでいる接続を 2 本(同時に 2 つ流す)、B に 1 本
warm(P) ->
    Self = self(),
    [spawn(fun() -> Self ! {warm, dleam_exec:execute(?A, <<"postgres">>, <<"x">>,
                                                     [{<<"select pg_catalog.pg_sleep(0.3)::text">>, []}], none)} end)
     || _ <- [1, 2]],
    [receive {warm, R} -> ?assertMatch({ok, _}, R) after 10000 -> error(warm_timeout) end || _ <- [1, 2]],
    ?assertMatch({ok, _}, run(?B)),
    ?assertEqual(2, accepts(P, ?A)),
    ?assertEqual(1, accepts(P, ?B)).

with_core(Fun) ->
    case pg_bin() of
        none -> ?debugMsg("PG の bin が無いので飛ばす(DLEAM_TEST_PG_BIN)"), ok;
        {ok, Bin} ->
            {ok, _} = application:ensure_all_started(epgsql),
            Pg = start_pg(Bin),
            P = proxy_start(maps:get(path, Pg), maps:get(dir, Pg)),
            Trap = process_flag(trap_exit, true),
            PrevTarget = persistent_term:get(dleam_pg_target, undefined),
            PrevConf = persistent_term:get(dleam_pool_conf, undefined),
            Conf = #{size => 2, wait_ms => 2000, idle_ms => 600000, auth_ttl_ms => 600000, max_age_ms => 600000},
            %% プールの登録の役が無ければ自分で起こし、終わりに止める(他の試し dleam_ws_test が自分の枠 1 で起こし直す)。在れば枠だけ替えて戻す
            Started = case whereis(dleam_pool_registry) of
                          undefined -> {ok, _} = dleam_pool:start_registry(Conf), true;
                          _ -> persistent_term:put(dleam_pool_conf, Conf), false
                      end,
            persistent_term:put(dleam_pg_target, #{host => {local, maps:get(path, P)}, port => 0}),
            try
                warm(P),
                Fun(Pg, P)
            after
                %% この試しのプールを畳む(次の試しは新しいプールで数え直す)
                dleam_pool:flush_all(),
                [catch gen_server:stop(Pid) || {{D, _}, Pid} <- ets:tab2list(dleam_pools), D =:= ?A orelse D =:= ?B],
                exit(maps:get(pid, P), kill), stop_pg(Pg), process_flag(trap_exit, Trap),
                PrevTarget =/= undefined andalso persistent_term:put(dleam_pg_target, PrevTarget),
                case Started of
                    true ->
                        catch gen_server:stop(dleam_pool_registry),
                        persistent_term:erase(dleam_pool_conf);
                    false ->
                        PrevConf =/= undefined andalso persistent_term:put(dleam_pool_conf, PrevConf)
                end
            end
    end.

pg_code({error, {postgres, Pg}}) -> element(3, Pg);
pg_code(Other) -> Other.

%% ---------------------------------------------------------------- 実行中の切り:その要求の 400、その接続だけ捨てる

%% 文が走った後に FATAL 53200(見張りの切り):A は 400(code 53200)。A のもう 1 本の遊ぶ接続も、B の接続も捨てない
%% (次の A・B の要求は新しい接続を開かない)
kill_53200_is_400_and_drops_only_that_connection_test_() ->
    {timeout, 60, fun() -> with_core(fun(_Pg, P) ->
        M0 = marks(P),
        arm(P, ?A, {'after', 1}, {<<"53200">>, <<"out of memory">>, dleam_exec:mem_kill_detail()}),
        R = run(?A),
        ?assertEqual(M0 + 1, marks(P)),
        ?assertEqual(<<"53200">>, pg_code(R)),
        {error, {postgres, PgErr}} = R,
        ?assertEqual(<<"out of memory">>, element(2, PgErr)),
        ?assertEqual(1, cuts(P)),
        %% 流し直さない(新しい接続を開いていない)
        ?assertEqual(2, accepts(P, ?A)),
        disarm(P, ?A),
        ?assertMatch({ok, _}, run(?A)),
        ?assertMatch({ok, _}, run(?B)),
        ?assertEqual(2, accepts(P, ?A)),
        ?assertEqual(1, accepts(P, ?B))
    end) end}.

%% 見張りの切りが素の 57P01 で終わった形(DETAIL が見張りの文):53200 と同じ
kill_57p01_with_the_watch_detail_is_400_test_() ->
    {timeout, 60, fun() -> with_core(fun(_Pg, P) ->
        arm(P, ?A, {'after', 1}, {<<"57P01">>, <<"terminating connection due to administrator command">>,
                                  dleam_exec:mem_kill_detail()}),
        ?assertEqual(<<"53200">>, pg_code(run(?A))),
        disarm(P, ?A),
        ?assertMatch({ok, _}, run(?A)),
        ?assertMatch({ok, _}, run(?B)),
        ?assertEqual(2, accepts(P, ?A)),
        ?assertEqual(1, accepts(P, ?B))
    end) end}.

%% 他の 57P01(管理者の停止・primary の替わり)は今のまま:503、全部のプールを捨てる(B の次の要求は新しい接続を開く)
admin_57p01_still_flushes_every_pool_test_() ->
    {timeout, 60, fun() -> with_core(fun(_Pg, P) ->
        arm(P, ?A, {'after', 1}, {<<"57P01">>, <<"terminating connection due to administrator command">>, undefined}),
        ?assertMatch({error, {unavailable, _}}, run(?A)),
        ?assertMatch({ok, _}, run(?B)),
        ?assertEqual(2, accepts(P, ?B))
    end) end}.

%% COMMIT の返事を待っている時の切りは、結果の分からない COMMIT の 503(400 にしない)。distrust は呼ばない
kill_while_waiting_for_commit_is_503_test_() ->
    {timeout, 60, fun() -> with_core(fun(_Pg, P) ->
        arm(P, ?A, at_commit, {<<"53200">>, <<"out of memory">>, dleam_exec:mem_kill_detail()}),
        R = run(?A),
        ?assertMatch({error, {unavailable, <<"the database session ended", _/binary>>}}, R),
        ?assertEqual(1, cuts(P)),
        ?assertMatch({ok, _}, run(?B)),
        ?assertEqual(1, accepts(P, ?B))
    end) end}.

%% ---------------------------------------------------------------- DDL のための終わらせ(X8):その要求の 503、その接続だけ捨てる

%% 文が走った後に FATAL 53000(DDL のための終わらせ):A は 503 busy/ddl_running。流し直さない。A のもう 1 本の遊ぶ接続も、B の接続も
%% 捨てない(次の A・B の要求は新しい接続を開かない)
ddl_evict_is_503_and_drops_only_that_connection_test_() ->
    {timeout, 60, fun() -> with_core(fun(_Pg, P) ->
        M0 = marks(P),
        arm(P, ?A, {'after', 1}, {<<"53000">>, ddl_head(), ddl_detail()}),
        {error, {postgres, PgErr}} = run(?A),
        assert_ddl_running_503(PgErr),
        ?assertEqual(M0 + 1, marks(P)),
        ?assertEqual(1, cuts(P)),
        ?assertEqual(2, accepts(P, ?A)),
        disarm(P, ?A),
        ?assertMatch({ok, _}, run(?A)),
        ?assertMatch({ok, _}, run(?B)),
        ?assertEqual(2, accepts(P, ?A)),
        ?assertEqual(1, accepts(P, ?B))
    end) end}.

%% COMMIT の返事待ちの時の終わらせは結果の分からない 503。distrust は呼ばない
ddl_evict_while_waiting_for_commit_is_503_test_() ->
    {timeout, 60, fun() -> with_core(fun(_Pg, P) ->
        arm(P, ?A, at_commit, {<<"53000">>, ddl_head(), ddl_detail()}),
        ?assertMatch({error, {unavailable, <<"the database session ended", _/binary>>}}, run(?A)),
        ?assertEqual(1, cuts(P)),
        ?assertMatch({ok, _}, run(?B)),
        ?assertEqual(1, accepts(P, ?B))
    end) end}.

%% 字の違う 53000 の FATAL は今のまま:全部のプールを捨てる(B の次の要求は新しい接続を開く)
other_53000_fatal_still_flushes_every_pool_test_() ->
    {timeout, 60, fun() -> with_core(fun(_Pg, P) ->
        arm(P, ?A, {'after', 1}, {<<"53000">>, <<"something else">>, undefined}),
        ?assertMatch({error, {unavailable, _}}, run(?A)),
        ?assertMatch({ok, _}, run(?B)),
        ?assertEqual(2, accepts(P, ?B))
    end) end}.

%% ---------------------------------------------------------------- 遊ぶ接続の閉じ:静かな繋ぎ直し

%% 遊んでいる A の接続を核が 57P05 で閉じた:次の A の要求は 200(閉じた接続を捨てて新しく繋ぐ)、B は捨てない
idle_close_reconnects_quietly_test_() ->
    {timeout, 60, fun() -> with_core(fun(_Pg, P) ->
        M0 = marks(P),
        arm(P, ?A, now, {<<"57P05">>, <<"terminating connection due to idle-session timeout">>, undefined}),
        %% 中継が 2 本とも閉じた後に流す(閉じを前段が見つけるのは、借りる時か接続のプロセスの終わり)
        ?assert(until(fun() -> relays(P, ?A) =:= 0 end, 5000)),
        ?assertMatch({ok, _}, run(?A)),
        ?assertEqual(M0 + 1, marks(P)),
        ?assertEqual(3, accepts(P, ?A)),
        ?assertMatch({ok, _}, run(?B)),
        ?assertEqual(1, accepts(P, ?B))
    end) end}.

%% 貸しの入れ違い:借りた A の接続に文を送った直後に 57P05 が届く(返事は 1 つも無い)。同じ要求を新しい接続で 1 度だけ流し直して 200、
%% 文は 1 度だけ走る。B は捨てない
idle_close_race_retries_once_on_a_new_connection_test_() ->
    {timeout, 60, fun() -> with_core(fun(_Pg, P) ->
        M0 = marks(P),
        arm(P, ?A, on_next, {<<"57P05">>, <<"terminating connection due to idle-session timeout">>, undefined}),
        ?assertMatch({ok, _}, run(?A)),
        ?assertEqual(1, cuts(P)),
        ?assertEqual(M0 + 1, marks(P)),
        %% 流し直しは遊んでいる別の A の接続(武装したまま)でなく新しい接続で
        ?assertEqual(3, accepts(P, ?A)),
        ?assertMatch({ok, _}, run(?B)),
        ?assertEqual(1, accepts(P, ?B))
    end) end}.

%% 遊んでいる間の切断(FATAL 無し)と貸しの入れ違い:同じく 1 度だけ流し直して 200
idle_cut_race_retries_once_test_() ->
    {timeout, 60, fun() -> with_core(fun(_Pg, P) ->
        M0 = marks(P),
        arm(P, ?A, close, none),
        ?assertMatch({ok, _}, run(?A)),
        ?assertEqual(1, cuts(P)),
        ?assertEqual(M0 + 1, marks(P)),
        ?assertEqual(3, accepts(P, ?A)),
        ?assertMatch({ok, _}, run(?B)),
        ?assertEqual(1, accepts(P, ?B))
    end) end}.

%% 返事を受けた後の切断(FATAL 無し)は流し直さない:今まで通り DB に届かない側として 503、全部のプールを捨てる
closed_after_a_reply_is_not_retried_test_() ->
    {timeout, 60, fun() -> with_core(fun(_Pg, P) ->
        M0 = marks(P),
        arm(P, ?A, {'after', 1}, none),
        ?assertMatch({error, {unavailable, <<"connection lost", _/binary>>}}, run(?A)),
        ?assertEqual(M0 + 1, marks(P)),
        ?assertEqual(2, accepts(P, ?A)),
        ?assertMatch({ok, _}, run(?B)),
        ?assertEqual(2, accepts(P, ?B))
    end) end}.

%% 返事を受けた後(文が走った後)の 57P05 は流し直さない(同じ文を 2 度流さない):503、新しい接続を開かない
idle_close_after_the_statement_ran_is_not_retried_test_() ->
    {timeout, 60, fun() -> with_core(fun(_Pg, P) ->
        M0 = marks(P),
        arm(P, ?A, {'after', 1}, {<<"57P05">>, <<"terminating connection due to idle-session timeout">>, undefined}),
        ?assertMatch({error, {unavailable, _}}, run(?A)),
        ?assertEqual(M0 + 1, marks(P)),
        ?assertEqual(2, accepts(P, ?A)),
        ?assertMatch({ok, _}, run(?B)),
        ?assertEqual(1, accepts(P, ?B))
    end) end}.

%% 流し直した接続もまた閉じられたら、流し直しは 1 度だけ(繰り返さない)。2 度目は今の扱い(503)
idle_close_race_retries_only_once_test_() ->
    {timeout, 60, fun() -> with_core(fun(_Pg, P) ->
        Self = self(),
        %% 新しい接続が開いたら、その接続も次の字で閉じる:中継の数が増えるのを見て武装し直す
        Watcher = spawn_link(fun() -> rearm_loop(P, Self, 2) end),
        arm(P, ?A, on_next, {<<"57P05">>, <<"terminating connection due to idle-session timeout">>, undefined}),
        R = run(?A),
        unlink(Watcher), exit(Watcher, kill),
        ?assertMatch({error, {unavailable, _}}, R),
        ?assertEqual(2, cuts(P)),
        ?assertEqual(3, accepts(P, ?A))
    end) end}.

%% A の accept の数が増えた(流し直しの新しい接続)時に、その接続を on_next で武装する(startup の後の客の最初の字で閉じる。
%% 確かめの問いで閉じられた接続は開けずに 503)。性質は「2 度目は流し直さない」:開いた接続は 3 本で止まり、要求は誤りで返る
rearm_loop(P, Parent, Want) ->
    case accepts(P, ?A) >= Want + 1 of
        true ->
            arm(P, ?A, on_next, {<<"57P05">>, <<"terminating connection due to idle-session timeout">>, undefined}),
            Parent ! rearmed;
        false ->
            receive after 1 -> rearm_loop(P, Parent, Want) end
    end.
