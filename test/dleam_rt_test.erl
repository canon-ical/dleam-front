%% 核の往復の印 `dleam.rt` で尾と頭の統計を省く(5a)・同じ session の借り直しで DISCARD ALL・頭・Parse を省く(5b)
%% (便 P5r、契約 2026-12-10_02、設計 light-first v1 3・5 節)。
%%
%% 核の代わり(核の見せかけ):PG の bin(DLEAM_TEST_PG_BIN、既定 /usr/lib/postgresql/18/bin)で立てた Postgres の前に Unix socket の
%% 中継を置く。中継は v1 3 節の字を真似る:
%%   - startup の `_dleam.*` の項は PG へ渡さない(核は項をゲストへ渡さない)。`_dleam.rt=1` の接続(opt-in)だけ、ReadyForQuery の直前に
%%     毎回ちょうど 1 本 ParameterStatus `dleam.rt` = `1,<seq>,<state>,<wal_records>,<wal_bytes>,<wal_fpi>,<pages>,<cpu_ns>,<sync>` を送る
%%   - 累計は往復(simple Query 1 つ、拡張の問いは Sync まで)の字で足す:`p5_read` 1 つで頁 +5、`p5_write` 1 つで record +1・byte +100、
%%     `p5_fpi` 1 つで record +1・byte +8192・FPI +1。CPU は Z ごとに +1000
%%   - state は session の状態の真似:`set_config('名', '値', false)` の値・`p5_state` の数・DISCARD ALL / RESET ALL で空に。digest は 16 桁の hex
%%   - sync は arm(P, {sync, V})(既定 11)。arm(P, off) の後に開いた接続には印を送らない(古い核)。arm(P, drop_once) は次の Z の印を
%%     送り損ねる(seq は進めない)。arm(P, skip_seq) は次の印の seq を 1 つ飛ばす
%%   - 核だけの読み(`dleam.session_gucs`・patch の列)は素の PG の字に書き替える。opt-in の接続で `p5_e2` を含む文は、核の E2
%%     (25001、DDL の接続違い)を返す DO に書き替える(DDL の接続 = opt-in なしでは素のまま)
%% 前段が核へ送った message(型と、Q・P は問いの字、B は文の名)を中継が接続ごとに順に覚え、試しは客の文の間に前段が足した物を見る。
%% 前段の session は WebSocket の口(dleam_ws:start_ws/3)で打つ。engine は core。合否に時間を使わない(待つのは中継・計量の記録の状態)。
%% PG の bin が無ければ飛ばす。全部の試しで、client の byte に `dleam.rt` が無いことを閉じる時に見る
-module(dleam_rt_test).
-include_lib("eunit/include/eunit.hrl").

-define(DB, <<"p5db">>).
-define(ROLE, <<"p5app">>).
-define(E2_MESSAGE, "DDL cannot join a transaction that started on the data connection").
%% 試しの本体(fun(P))を核の見せかけの前段で流す。fun はその試しの関数の中で作る(eunit の verbose の名 = 試しの名。壊しの台本が拾う)
%% 枠の 300 秒は台が混んだ時の initdb の分(合否は時間に依らない)
-define(T(F), {timeout, 300, fun() -> with_core(F, #{}) end}).
-define(T(F, Opts), {timeout, 300, fun() -> with_core(F, Opts) end}).

%% ---------------------------------------------------------------- 判定(PG 無し)

parse_rt_test() ->
    S = <<"0123456789abcdef">>,
    ?assertEqual(#{seq => 3, state => S, wr => 1, wb => 200, fpi => 0, pages => 12, cpu => 5000, sync => <<"11">>},
                 dleam_ws:parse_rt(<<"1,3,", S/binary, ",1,200,0,12,5000,11">>)),
    %% ParameterStatus の本文の終わりの NUL を含んでもよい
    ?assertMatch(#{seq := 3}, dleam_ws:parse_rt(<<"1,3,", S/binary, ",1,200,0,12,5000,11", 0>>)),
    ?assertEqual(undefined, dleam_ws:parse_rt(undefined)),
    [?assertEqual(bad, dleam_ws:parse_rt(V))
     || V <- [<<>>, <<"2,3,", S/binary, ",1,200,0,12,5000,11">>,          % 版が違う
              <<"1,3,", S/binary, ",1,200,0,12,5000">>,                  % 欄が足りない
              <<"1,3,", S/binary, ",1,200,0,12,5000,11,9">>,             % 欄が多い
              <<"1,3,0123456789ABCDEF,1,200,0,12,5000,11">>,             % 大文字の hex
              <<"1,3,0123456789abcde,1,200,0,12,5000,11">>,              % 15 桁
              <<"1,3,", S/binary, ",-1,200,0,12,5000,11">>,              % 負
              <<"1,3,", S/binary, ",+1,200,0,12,5000,11">>,
              <<"1,3,", S/binary, ",1,200,0,12,5000,12">>,               % sync の字
              <<"1, 3,", S/binary, ",1,200,0,12,5000,11">>]].            % 空白

rt_delta_test() ->
    B = #{wr => 1, wb => 10, fpi => 0, pages => 5, cpu => 100},
    ?assertEqual(#{wr => 2, wb => 90, fpi => 1, pages => 7, cpu => 50},
                 dleam_ws:rt_delta(B, #{wr => 3, wb => 100, fpi => 1, pages => 12, cpu => 150})),
    %% 累計が減った(別の接続の印・壊れた印):差を取らない
    ?assertEqual(bad, dleam_ws:rt_delta(B, B#{pages := 4})).

%% 同期の判定は今の Q1 と同じ:受け手の名が空は distrust、synchronous_commit を下げたのと同期の待ちの取り消しは 08007
rt_sync_verdict_test() ->
    Rt = #{sync_warning => false},
    ?assertEqual(ok, dleam_ws:rt_sync_verdict(<<"11">>, Rt)),
    ?assertMatch({distrust, _}, dleam_ws:rt_sync_verdict(<<"01">>, Rt)),
    ?assertMatch({distrust, _}, dleam_ws:rt_sync_verdict(<<"00">>, Rt)),
    ?assertMatch({unknown, _}, dleam_ws:rt_sync_verdict(<<"10">>, Rt)),
    ?assertMatch({unknown, _}, dleam_ws:rt_sync_verdict(<<"11">>, Rt#{sync_warning := true})).

%% 帳簿(名 → Parse の byte の hash)の名が今の Parse と違う hash なら、Close('S', 名) + Parse を差し込み、CloseComplete と ParseComplete を捨てる
inject_registry_hash_test() ->
    P1 = parse_msg(<<"s1">>, <<"select 1">>),
    P2 = parse_msg(<<"s1">>, <<"select 2">>),
    Bind = bind_msg(<<"s1">>),
    St = #{preps => #{<<"s1">> => P2}, conn_preps => #{<<"s1">> => crypto:hash(sha256, P1)}, pq => [], cq => []},
    {Out, St1} = dleam_ws:inject(<<"s1">>, Bind, St),
    ?assertEqual(iolist_to_binary([<<$C, 8:32, $S, "s1", 0>>, P2, Bind]), iolist_to_binary(Out)),
    ?assertEqual([true], maps:get(pq, St1)),
    ?assertEqual([true], maps:get(cq, St1)),
    ?assertEqual(#{<<"s1">> => true}, maps:get(conn_preps, St1)),
    %% 同じ hash:何も差し込まない
    {Out2, St2} = dleam_ws:inject(<<"s1">>, Bind, St#{preps := #{<<"s1">> => P1}}),
    ?assertEqual(Bind, iolist_to_binary(Out2)),
    ?assertEqual([], maps:get(pq, St2)),
    %% 帳簿に無い名:今のとおり Parse だけ
    {Out3, _} = dleam_ws:inject(<<"s1">>, Bind, St#{conn_preps := #{}}),
    ?assertEqual(iolist_to_binary([P2, Bind]), iolist_to_binary(Out3)).

%% 持ち物で頭を省いてよいのは、持ち主が自分・入れる物が同じ・digest が返した時のまま・帳簿の名が全部 session の文に在る時だけ
rt_keep_match_test() ->
    D = <<"0123456789abcdef">>,
    L = {[{<<"lock_timeout">>, <<"3000">>}], [], <<>>},
    Own = #{owner => 7, list => L, dhead => D, preps => #{<<"s1">> => <<"h">>}},
    St = #{rt_ok => true, rt_last => #{state => D}, id => 7, head_list => L, preps => #{<<"s1">> => <<"P">>}},
    ?assert(dleam_ws:rt_keep_match(Own, St)),
    ?assertNot(dleam_ws:rt_keep_match(Own, St#{id := 8})),
    ?assertNot(dleam_ws:rt_keep_match(Own, St#{head_list := {[], [], <<>>}})),
    ?assertNot(dleam_ws:rt_keep_match(Own, St#{rt_last := #{state => <<"fedcba9876543210">>}})),
    ?assertNot(dleam_ws:rt_keep_match(Own, St#{rt_ok := false})),
    ?assertNot(dleam_ws:rt_keep_match(Own, St#{preps := #{}})),
    ?assertNot(dleam_ws:rt_keep_match(undefined, St)).

%% ---------------------------------------------------------------- 前段の session で(PG と核の見せかけ)

%% 5a 何も起きていない読み:尾の問い(Q1・統計・状態)も返しの DISCARD ALL も送らない。2 本目は同じ接続で、頭も送らない。
%% DU と CPU は印の差(頁 5、WAL 0、CPU は Z 1 つ分)
read_without_change_sends_nothing_test_() ->
    ?T(fun(P) ->
        S = connect(),
        Q1 = <<"select 'p5_read'">>,
        Q2 = <<"select 'p5_read', 2">>,
        ?assertEqual([[<<"p5_read">>]], query(S, Q1)),
        ?assertEqual([[<<"p5_read">>, <<"2">>]], query(S, Q2)),
        ?assertEqual([], between(P, Q1, Q2)),
        %% 1 本目の借りの頭も統計の起点の問いを送らない(起点は池が持たせた印)
        ?assertEqual([], [T || T <- before(P, Q1), binary:match(T, <<"pg_stat">>) =/= nomatch]),
        [Row1, _] = meter_rows(2),
        ?assertEqual(5, maps:get(pages, Row1)),
        ?assertEqual(0, maps:get(wal_bytes, Row1)),
        ?assertEqual(0, maps:get(wal_fpi, Row1)),
        ?assertEqual(1000, maps:get(cpu_ns, Row1)),
        close(S)
    end).

%% 5a 状態だけが替わった往復:状態の問いだけ(同期の確かめ・統計の問い・force flush は送らない)。状態が頭の後と違うので返しは DISCARD ALL。
%% 写した GUC は次の取引の頭で入る
state_change_sends_only_the_state_query_test_() ->
    ?T(fun(P) ->
        S = connect(),
        Q1 = <<"select pg_catalog.set_config('work_mem', '7MB', false), 'p5_read'">>,
        Q2 = <<"select pg_catalog.current_setting('work_mem')">>,
        _ = query(S, Q1),
        ?assertEqual([[<<"7MB">>]], query(S, Q2)),
        [{$Q, StateQ}, {$Q, <<"DISCARD ALL">>} | Head] = between(P, Q1, Q2),
        ?assertNotEqual(nomatch, binary:match(StateQ, <<"pg_locks">>)),
        assert_no_tail_stats([StateQ | [T || {$Q, T} <- Head]]),
        close(S)
    end).

%% 5a 書いた取引:同期は印の sync(11)で確かめ、問いは送らない。状態は替わらないので返しも省く。DU は印の WAL
write_checks_sync_from_the_marker_test_() ->
    ?T(fun(P) ->
        S = connect(),
        Q1 = <<"select 'p5_write'">>,
        Q2 = <<"select 'p5_read', 3">>,
        _ = query(S, Q1),
        _ = query(S, Q2),
        ?assertEqual([], between(P, Q1, Q2)),
        [Row1, _] = meter_rows(2),
        ?assertEqual(100, maps:get(wal_bytes, Row1)),
        close(S)
    end).

%% 5a 書いた取引で印の sync が「受け手の名が空」:今の Q1 と同じ 08007。書いていない取引は見ない
sync_names_empty_after_a_write_is_08007_test_() ->
    ?T(fun(P) ->
        arm(P, {sync, <<"01">>}),
        S = connect(),
        ?assertEqual([[<<"p5_read">>]], query(S, <<"select 'p5_read'">>)),
        ?assertEqual({error, <<"08007">>}, query(S, <<"select 'p5_write'">>)),
        closed(S)
    end).

%% 5a 書いた取引で印の sync が「synchronous_commit を下げた」:08007
sync_lowered_after_a_write_is_08007_test_() ->
    ?T(fun(P) ->
        arm(P, {sync, <<"10">>}),
        S = connect(),
        ?assertEqual({error, <<"08007">>}, query(S, <<"select 'p5_write'">>)),
        closed(S)
    end).

%% 5a 25006 を見た往復:書ける primary の問いだけ(Q1・統計・状態の問いは送らない)
read_only_error_sends_only_the_writable_query_test_() ->
    ?T(fun(P) ->
        S = connect(),
        Q1 = <<"do $p5$ begin raise exception using errcode = '25006', message = 'p5_read'; end $p5$">>,
        Q2 = <<"select 'p5_read', 4">>,
        {error, <<"25006">>} = query(S, Q1),
        _ = query(S, Q2),
        [{$Q, W}] = between(P, Q1, Q2),
        ?assertNotEqual(nomatch, binary:match(W, <<"pg_is_in_recovery">>)),
        close(S)
    end).

%% 3.4 印の来ない核(古い版):頭は統計の起点、尾は今の確かめ全部、返しは DISCARD ALL(今の形)
no_marker_core_sends_everything_test_() ->
    ?T(fun(P) ->
        arm(P, off),
        S = connect(),
        Q1 = <<"select 'p5_read'">>,
        Q2 = <<"select 'p5_read', 5">>,
        _ = query(S, Q1),
        _ = query(S, Q2),
        Added = [T || {$Q, T} <- between(P, Q1, Q2)],
        assert_full(Added),
        ?assert(lists:member(<<"DISCARD ALL">>, Added)),
        %% 1 本目の頭(借りた時)も統計の起点を取る
        ?assert(lists:any(fun(T) -> binary:match(T, <<"pg_stat_force_next_flush">>) =/= nomatch end, before(P, Q1))),
        close(S)
    end).

%% 3.4 印の来る核で、往復の Z の前の印が届かなかった:その借りの間は legacy(今の確かめ全部と DISCARD ALL)
missing_marker_goes_legacy_for_the_lease_test_() ->
    ?T(fun(P) ->
        S = connect(),
        Q1 = <<"select 'p5_read', 1">>,
        Q2 = <<"select 'p5_read', 2">>,
        Q3 = <<"select 'p5_read', 3">>,
        _ = query(S, Q1),
        arm(P, drop_once),
        _ = query(S, Q2),
        _ = query(S, Q3),
        ?assertEqual([], between(P, Q1, Q2)),
        Added = [T || {$Q, T} <- between(P, Q2, Q3)],
        assert_full(Added),
        ?assert(lists:member(<<"DISCARD ALL">>, Added)),
        close(S)
    end).

%% 3.4 印の seq が +1 で続かない(取りこぼし):その借りの間は legacy
seq_gap_goes_legacy_for_the_lease_test_() ->
    ?T(fun(P) ->
        S = connect(),
        Q1 = <<"select 'p5_read', 1">>,
        Q2 = <<"select 'p5_read', 2">>,
        Q3 = <<"select 'p5_read', 3">>,
        _ = query(S, Q1),
        arm(P, skip_seq),
        _ = query(S, Q2),
        _ = query(S, Q3),
        ?assertEqual([], between(P, Q1, Q2)),
        Added = [T || {$Q, T} <- between(P, Q2, Q3)],
        assert_full(Added),
        ?assert(lists:member(<<"DISCARD ALL">>, Added)),
        close(S)
    end).

%% 5a 同じ作業の DU の和が印の累計の差の和と等しい(読み 3・書き 2・FPI 1)
du_sum_matches_the_markers_test_() ->
    ?T(fun(_P) ->
        S = connect(),
        Qs = [<<"select 'p5_read'">>, <<"select 'p5_write', 'p5_read'">>, <<"select 'p5_fpi'">>,
              <<"select 'p5_read', 'p5_write'">>],
        [_ = query(S, Q) || Q <- Qs],
        Rows = meter_rows(length(Qs)),
        ?assertEqual(15, lists:sum([maps:get(pages, R) || R <- Rows])),
        ?assertEqual(100 + 8192 + 100, lists:sum([maps:get(wal_bytes, R) || R <- Rows])),
        ?assertEqual(1, lists:sum([maps:get(wal_fpi, R) || R <- Rows])),
        ?assertEqual(4000, lists:sum([maps:get(cpu_ns, R) || R <- Rows])),
        close(S)
    end).

%% 5a 応答の上限で切った往復(drain):統計の問い・force flush を送らず、印の差で DU を数えて閉じる。印は client へ渡さない
drain_counts_du_from_the_marker_test_() ->
    ?T(fun(P) ->
        S = connect(),
        Q1 = <<"select pg_catalog.repeat('x', 5000), 'p5_read'">>,
        ?assertEqual({error, <<"54000">>}, query(S, Q1)),
        ?assertEqual([], [T || {$Q, T} <- after_(P, Q1), binary:match(T, <<"pg_stat">>) =/= nomatch]),
        [Row] = meter_rows(1),
        ?assertEqual(5, maps:get(pages, Row)),
        closed(S)
    end, #{max_response_bytes => 1000}).

%% 5a 取引の途中の DDL の移し(核の E2):DML の接続の応答に印が在っても、移しの照らし(rt_hash)に入れないので流し直しが揃う
e2_move_matches_with_markers_test_() ->
    ?T(fun(_P) ->
        S = connect(),
        ?assertEqual([], query(S, <<"begin">>)),
        ?assertEqual([[<<"p5_read">>]], query(S, <<"select 'p5_read'">>)),
        ?assertEqual([[<<"p5_e2">>]], query(S, <<"select 'p5_e2'">>)),
        ?assertEqual([], query(S, <<"commit">>)),
        close(S)
    end).

%% 5b 同じ session の 2 本目(間に別の session の接続が池へ入っても持ち主の接続を先に借りる):核へ送るのは Bind・Execute・Sync だけ
same_session_second_lease_sends_only_bind_execute_sync_test_() ->
    ?T(fun(P) ->
        X = connect(),
        ?assertEqual([[<<"p5_read">>]], ext(X, [parse_msg(<<"s1">>, <<"select 'p5_read'">>), bind_msg(<<"s1">>), exec_msg(), sync_msg()])),
        Y = connect(),
        %% Y の認証の接続が池へ入るのを待つ(遊ぶ接続が 2 本:Y の物が新しい。持ち主の順でなければ X は Y の物を借りる)
        true = until(fun() -> idle(?DB) =:= 2 end, 10000),
        Mark = mark(P),
        ?assertEqual([[<<"p5_read">>]], ext(X, [bind_msg(<<"s1">>), exec_msg(), sync_msg()])),
        %% X の 1 本目の接続で、Bind・Execute・Sync だけ(頭・Parse の差し込み・DISCARD ALL なし)。他の接続には Bind が行っていない
        %% (Y の認証の接続は client へ答えた後に池へ入るので、その確かめの問いは Mark の後にも来うる)
        C = conn_of(P, $P, <<"select 'p5_read'">>),
        Since = conns_since(P, Mark),
        ?assertEqual([{$B, <<"s1">>}, {$E, <<>>}, {$S, <<>>}], proplists:get_value(C, Since)),
        ?assertEqual([], [I || {I, Ms} <- Since, I =/= C, lists:keymember($B, 1, Ms)]),
        close(Y),
        close(X)
    end).

%% 5b 持ち物の付いた接続を別の session が借りる:先頭が DISCARD ALL。X の startup の GUC(lock_timeout)は Y に見えない
foreign_session_gets_discard_all_first_test_() ->
    ?T(fun(P) ->
        X = connect([{<<"lock_timeout">>, <<"3000">>}]),
        Qx = <<"select pg_catalog.current_setting('lock_timeout'), 'p5_read'">>,
        ?assertEqual([[<<"3s">>, <<"p5_read">>]], query(X, Qx)),
        Y = connect(),
        Qy = <<"select pg_catalog.current_setting('lock_timeout')">>,
        ?assertEqual([[<<"0">>]], query(Y, Qy)),
        [{$Q, <<"DISCARD ALL">>} | _] = between(P, Qx, Qy),
        close(Y),
        close(X)
    end, #{pool_size => 1}).

%% 5b 同じ名で違う問いを Parse した 2 つの session が 1 本の接続を順に借りる:取り違えない
same_statement_name_in_two_sessions_test_() ->
    ?T(fun(_P) ->
        X = connect(),
        ?assertEqual([[<<"x1">>]], ext(X, [parse_msg(<<"s1">>, <<"select 'x1'">>), bind_msg(<<"s1">>), exec_msg(), sync_msg()])),
        Y = connect(),
        ?assertEqual([[<<"y2">>]], ext(Y, [parse_msg(<<"s1">>, <<"select 'y2'">>), bind_msg(<<"s1">>), exec_msg(), sync_msg()])),
        ?assertEqual([[<<"x1">>]], ext(X, [bind_msg(<<"s1">>), exec_msg(), sync_msg()])),
        ?assertEqual([[<<"y2">>]], ext(Y, [bind_msg(<<"s1">>), exec_msg(), sync_msg()])),
        close(Y),
        close(X)
    end, #{pool_size => 1}).

assert_full(Added) ->
    Text = iolist_to_binary(lists:join(<<"\n">>, Added)),
    ?assertNotEqual(nomatch, binary:match(Text, <<"synchronous_standby_names">>)),
    ?assertNotEqual(nomatch, binary:match(Text, <<"pg_stat_get_backend_wal">>)),
    ?assertNotEqual(nomatch, binary:match(Text, <<"pg_locks">>)).

assert_no_tail_stats(Texts) ->
    [begin
         ?assertEqual(nomatch, binary:match(T, <<"synchronous_standby_names">>)),
         ?assertEqual(nomatch, binary:match(T, <<"pg_stat_get_backend_wal">>)),
         ?assertEqual(nomatch, binary:match(T, <<"pg_stat_force_next_flush">>))
     end || T <- Texts],
    ok.

%% ---------------------------------------------------------------- Postgres

pg_bin() ->
    Bin = case os:getenv("DLEAM_TEST_PG_BIN") of false -> "/usr/lib/postgresql/18/bin"; B -> B end,
    case filelib:is_file(Bin ++ "/postgres") of true -> {ok, Bin}; false -> none end.

sh(Cmd) -> string:trim(os:cmd(Cmd)).

start_pg(Bin) ->
    Dir = sh("mktemp -d /tmp/dleam-p5r.XXXXXX"),
    Sock = Dir ++ "/sock",
    Data = Dir ++ "/data",
    Port = 62500 + rand:uniform(499),
    ok = filelib:ensure_dir(Sock ++ "/x"),
    _ = sh(Bin ++ "/initdb -D " ++ Data ++ " -U postgres --auth=trust >/dev/null 2>&1"),
    %% TCP も開く(listen_addresses が空の台は、前段の書ける primary の確かめが柵の中と読む)
    Opts = "-p " ++ integer_to_list(Port) ++ " -c listen_addresses='127.0.0.1' -c unix_socket_directories=" ++ Sock
        ++ " -c fsync=off -c lc_messages=C",
    _ = sh(Bin ++ "/pg_ctl -D " ++ Data ++ " -l " ++ Dir ++ "/log -w -o \"" ++ Opts ++ "\" start >/dev/null 2>&1"),
    Psql = fun(Db, Sql) -> sh(Bin ++ "/psql -X -At -h " ++ Sock ++ " -p " ++ integer_to_list(Port)
                              ++ " -U postgres -d " ++ Db ++ " -c \"" ++ Sql ++ "\" 2>&1") end,
    ?assertEqual("f", Psql("postgres", "select pg_is_in_recovery()")),
    _ = Psql("postgres", "create role p5app login"),
    _ = Psql("postgres", "create database p5db owner p5app"),
    %% 同期の受け手の名(書ける primary の確かめが空を断る)。受け手は居ないが、試しの文は xid を取らない
    _ = Psql("postgres", "alter system set synchronous_standby_names = 'p5_nobody'"),
    "t" = Psql("postgres", "select pg_reload_conf()"),
    true = until(fun() -> Psql("postgres", "show synchronous_standby_names") =:= "p5_nobody" end, 5000),
    #{dir => Dir, data => Data, bin => Bin, path => Sock ++ "/.s.PGSQL." ++ integer_to_list(Port)}.

stop_pg(#{dir := Dir, data := Data, bin := Bin}) ->
    _ = sh(Bin ++ "/pg_ctl -D " ++ Data ++ " -m immediate stop >/dev/null 2>&1"),
    _ = sh("rm -rf " ++ Dir),
    ok.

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

%% ---------------------------------------------------------------- 核の見せかけ(中継)

proxy_start(Upstream, Dir) ->
    Path = Dir ++ "/proxy.sock",
    Tab = ets:new(p5r_proxy, [public, set]),
    ets:insert(Tab, [{mode, on}, {seq, 0}, {conn, 0}, {sync, <<"11">>}, {drop_once, false}]),
    Parent = self(),
    Pid = spawn(fun() ->
        {ok, L} = gen_tcp:listen(0, [{ifaddr, {local, Path}}, binary, {active, false}, {packet, raw}]),
        Parent ! {proxy_up, self()},
        accept_loop(L, Upstream, Tab)
    end),
    receive {proxy_up, Pid} -> ok after 5000 -> error(proxy_not_up) end,
    #{path => Path, tab => Tab, pid => Pid}.

arm(#{tab := Tab}, off) -> ets:insert(Tab, {mode, off}), ok;
arm(#{tab := Tab}, drop_once) -> ets:insert(Tab, {drop_once, drop}), ok;
arm(#{tab := Tab}, skip_seq) -> ets:insert(Tab, {drop_once, skip}), ok;
arm(#{tab := Tab}, {sync, V}) -> ets:insert(Tab, {sync, V}), ok.

accept_loop(L, Upstream, Tab) ->
    {ok, Client} = gen_tcp:accept(L),
    R = spawn(fun() -> receive {go, C} -> relay_start(C, Upstream, Tab) end end),
    ok = gen_tcp:controlling_process(Client, R),
    R ! {go, Client},
    accept_loop(L, Upstream, Tab).

relay_start(Client, Upstream, Tab) ->
    {ok, Up} = gen_tcp:connect({local, Upstream}, 0, [binary, {active, true}, {packet, raw}]),
    {ok, <<Len:32>>} = gen_tcp:recv(Client, 4),
    {ok, Body} = gen_tcp:recv(Client, Len - 4),
    case Body of
        <<80877102:32, _/binary>> ->
            %% CancelRequest(前段の締め切り・上限の cancel):そのまま PG へ
            ok = gen_tcp:send(Up, <<Len:32, Body/binary>>),
            receive {tcp_closed, Up} -> ok after 2000 -> ok end,
            gen_tcp:close(Client), gen_tcp:close(Up);
        <<Proto:32, Pairs/binary>> ->
            Kvs = startup_pairs(Pairs),
            OptIn = proplists:get_value(<<"_dleam.rt">>, Kvs) =:= <<"1">>,
            Kept = iolist_to_binary([[K, 0, V, 0] || {K, V} <- Kvs, binary:longest_common_prefix([K, <<"_dleam.">>]) < 7] ++ [0]),
            ok = gen_tcp:send(Up, <<(byte_size(Kept) + 8):32, Proto:32, Kept/binary>>),
            Id = ets:update_counter(Tab, conn, 1),
            ets:insert(Tab, {{conn, Id}, OptIn}),
            On = OptIn andalso ets:lookup_element(Tab, mode, 2) =/= off,
            ok = inet:setopts(Client, [{active, true}]),
            %% rts = 往復(simple Query 1 つ、拡張の問いは Sync まで)ごとの字。ReadyForQuery ごとに先頭の 1 つを取る。startup の分を先に置く
            relay(Client, Up, Tab, #{id => Id, on => On, cbuf => <<>>, ubuf => <<>>, ext => <<>>,
                                     rts => queue:from_list([<<>>]), seq => 0, ctr => {0, 0, 0, 0, 0},
                                     st => #{gucs => #{}, n => 0}})
    end.

startup_pairs(<<0>>) -> [];
startup_pairs(<<>>) -> [];
startup_pairs(B) ->
    [K, R1] = binary:split(B, <<0>>),
    [V, R2] = binary:split(R1, <<0>>),
    [{K, V} | startup_pairs(R2)].

relay(Client, Up, Tab, S) ->
    receive
        {tcp, Client, D} ->
            {Out, S1} = client_msgs(<<(maps:get(cbuf, S))/binary, D/binary>>, Tab, S, []),
            ok = gen_tcp:send(Up, Out),
            relay(Client, Up, Tab, S1);
        {tcp, Up, D} ->
            {Out, S1} = upstream_msgs(<<(maps:get(ubuf, S))/binary, D/binary>>, Tab, S, []),
            _ = gen_tcp:send(Client, Out),
            relay(Client, Up, Tab, S1);
        {tcp_closed, _} ->
            gen_tcp:close(Client), gen_tcp:close(Up)
    end.

record(Tab, Id, Type, Text) ->
    Seq = ets:update_counter(Tab, seq, 1),
    ets:insert(Tab, {{m, Seq}, Id, Type, Text}).

%% 前段 → PG:message を覚え、核だけの読みを素の PG の字に書き替える
client_msgs(<<T, Len:32, Rest/binary>>, Tab, #{id := Id} = S, Acc) when byte_size(Rest) >= Len - 4 ->
    <<Body:(Len - 4)/binary, Rest2/binary>> = Rest,
    {Msg, S1} = case T of
                    $Q ->
                        [Text | _] = binary:split(Body, <<0>>),
                        record(Tab, Id, $Q, Text),
                        Text1 = core_to_pg(Text, S),
                        {<<$Q, (byte_size(Text1) + 5):32, Text1/binary, 0>>, S#{rts := queue:in(Text, maps:get(rts, S))}};
                    $P ->
                        [_Name, Q | _] = binary:split(Body, <<0>>, [global]),
                        record(Tab, Id, $P, Q),
                        {<<T, Len:32, Body/binary>>, S#{ext := <<(maps:get(ext, S))/binary, Q/binary>>}};
                    $B ->
                        [_Portal, Name | _] = binary:split(Body, <<0>>, [global]),
                        record(Tab, Id, $B, Name),
                        {<<T, Len:32, Body/binary>>, S};
                    $S ->
                        record(Tab, Id, $S, <<>>),
                        {<<T, Len:32, Body/binary>>, S#{ext := <<>>, rts := queue:in(maps:get(ext, S), maps:get(rts, S))}};
                    _ ->
                        record(Tab, Id, T, <<>>),
                        {<<T, Len:32, Body/binary>>, S}
                end,
    client_msgs(Rest2, Tab, S1, [Msg | Acc]);
client_msgs(Buf, _Tab, S, Acc) ->
    {lists:reverse(Acc), S#{cbuf := Buf}}.

core_to_pg(Text, #{on := On}) ->
    T1 = binary:replace(Text, patch_column(), <<"'on'::text">>),
    T2 = binary:replace(T1, <<"pg_catalog.current_setting('dleam.session_gucs')">>, pg_gucs_column()),
    case On andalso binary:match(T2, <<"p5_e2">>) =/= nomatch of
        true -> <<"do $p5e2$ begin raise exception using errcode = '25001', message = '" ?E2_MESSAGE "'; end $p5e2$">>;
        false -> T2
    end.

%% PG → 前段:opt-in の接続は Z の直前に印を差し込む
upstream_msgs(<<$Z, Len:32, Rest/binary>>, Tab, S, Acc) when byte_size(Rest) >= Len - 4 ->
    <<Body:(Len - 4)/binary, Rest2/binary>> = Rest,
    Z = <<$Z, Len:32, Body/binary>>,
    {Text, Rts} = case queue:out(maps:get(rts, S)) of
                      {{value, T0}, Q} -> {T0, Q};
                      {empty, Q} -> {<<>>, Q}
                  end,
    S1 = step(Text, S#{rts := Rts}),
    case maps:get(on, S1) of
        false ->
            upstream_msgs(Rest2, Tab, S1, [Z | Acc]);
        true ->
            case ets:lookup_element(Tab, drop_once, 2) of
                drop ->
                    %% 印を送り損ねる(seq も進めない:Z の前の印の有無だけで見分ける)
                    ets:insert(Tab, {drop_once, false}),
                    upstream_msgs(Rest2, Tab, S1, [Z | Acc]);
                Skip ->
                    %% skip = seq を 1 つ飛ばす(印の取りこぼしの形)
                    Skip =:= skip andalso ets:insert(Tab, {drop_once, false}),
                    Seq = maps:get(seq, S1) + case Skip of skip -> 2; false -> 1 end,
                    S2 = S1#{seq := Seq},
                    upstream_msgs(Rest2, Tab, S2, [Z, marker(Seq, S2, ets:lookup_element(Tab, sync, 2)) | Acc])
            end
    end;
upstream_msgs(<<T, Len:32, Rest/binary>>, Tab, S, Acc) when byte_size(Rest) >= Len - 4 ->
    <<Body:(Len - 4)/binary, Rest2/binary>> = Rest,
    upstream_msgs(Rest2, Tab, S, [<<T, Len:32, Body/binary>> | Acc]);
upstream_msgs(Buf, _Tab, S, Acc) ->
    {lists:reverse(Acc), S#{ubuf := Buf}}.

%% 往復の字で累計と状態を進める
step(Text, #{ctr := {Wr, Wb, F, P, C}, st := St} = S) ->
    N = fun(Pat) -> length(binary:matches(Text, Pat)) end,
    W = N(<<"p5_write">>),
    Fp = N(<<"p5_fpi">>),
    St0 = case binary:match(Text, <<"DISCARD ALL">>) =/= nomatch orelse binary:match(Text, <<"RESET ALL">>) =/= nomatch of
              true -> #{gucs => #{}, n => 0};
              false -> St
          end,
    Sets = case re:run(Text, <<"set_config\\('([^']+)', '([^']*)', false\\)">>, [global, {capture, all_but_first, binary}]) of
               {match, Ms} -> [{K, V} || [K, V] <- Ms];
               nomatch -> []
           end,
    St1 = St0#{gucs := maps:merge(maps:get(gucs, St0), maps:from_list(Sets)), n := maps:get(n, St0) + N(<<"p5_state">>)},
    S#{ctr := {Wr + W + Fp, Wb + 100 * W + 8192 * Fp, F + Fp, P + 5 * N(<<"p5_read">>), C + 1000}, st := St1}.

marker(Seq, #{ctr := {Wr, Wb, F, P, C}, st := St}, Sync) ->
    H = erlang:phash2({St, 1}) bsl 32 bor erlang:phash2({St, 2}),
    State = iolist_to_binary(io_lib:format("~16.16.0b", [H])),
    V = iolist_to_binary(lists:join(<<",">>, [<<"1">>, integer_to_binary(Seq), State | [integer_to_binary(X) || X <- [Wr, Wb, F, P, C]]] ++ [Sync])),
    B = <<"dleam.rt", 0, V/binary, 0>>,
    <<$S, (byte_size(B) + 4):32, B/binary>>.

%% session の確かめの patch(dleam-synccommit)の列。核(patch の入った build)は on を返す。素の PG は行が無く NULL
patch_column() ->
    <<"(select setting from pg_catalog.pg_settings where pg_catalog.texteq(name, 'dleam.protect_synchronous_commit') "
      "and pg_catalog.texteq(context, 'postmaster'))">>.

%% 素の PG の尾の GUC の列(dleam_ws:gucs_column(pg) と同じ字)
pg_gucs_column() ->
    <<"(select coalesce(pg_catalog.json_agg(pg_catalog.json_build_array(name, setting))::text, '[]') "
      "from pg_catalog.pg_settings where pg_catalog.texteq(source, 'session') "
      "and not pg_catalog.texteq(name, 'statement_timeout'))">>.

%% ---------------------------------------------------------------- 中継の記録を読む

msgs(#{tab := Tab}) ->
    lists:sort([{Seq, Id, T, X} || {{m, Seq}, Id, T, X} <- ets:tab2list(Tab)]).

mark(#{tab := Tab}) -> ets:lookup_element(Tab, seq, 2).

%% 前段が客の文 A(Q の字か P の問い)の後、同じ接続で客の文 B の前までに送った message の [{型, 字}]。B は A と同じ接続でなくてよい
%% (A の接続で B より前の物を見る)
between(P, A, B) ->
    All = msgs(P),
    {SeqA, Id} = last_of(All, A),
    {SeqB, _} = first_after(All, B, SeqA),
    [{T, X} || {Seq, I, T, X} <- All, I =:= Id, Seq > SeqA, Seq < SeqB].

%% A の後に同じ接続で送った物の全部
after_(P, A) ->
    All = msgs(P),
    {SeqA, Id} = last_of(All, A),
    [{T, X} || {Seq, I, T, X} <- All, I =:= Id, Seq > SeqA].

%% A の前に同じ接続で送った物の全部
before(P, A) ->
    All = msgs(P),
    {SeqA, Id} = last_of(All, A),
    [X || {Seq, I, $Q, X} <- All, I =:= Id, Seq < SeqA].

last_of(All, Text) ->
    lists:last([{Seq, Id} || {Seq, Id, T, X} <- All, X =:= Text, T =:= $Q orelse T =:= $P]).

first_after(All, Text, Seq0) ->
    hd([{Seq, Id} || {Seq, Id, T, X} <- All, X =:= Text, T =:= $Q orelse T =:= $P, Seq > Seq0]).

conn_of(P, Type, Text) ->
    hd([Id || {_, Id, T, X} <- msgs(P), T =:= Type, X =:= Text]).

idle(Db) ->
    lists:sum([I || {{D, app}, #{idle := I}} <- dleam_pool:stats(), D =:= Db]).

%% Mark の後に message を受けた接続ごとの [{型, 字}]
conns_since(P, Mark) ->
    All = [M || {Seq, _, _, _} = M <- msgs(P), Seq > Mark],
    Ids = lists:usort([Id || {_, Id, _, _} <- All]),
    [{Id, [{T, X} || {_, I, T, X} <- All, I =:= Id]} || Id <- Ids].

%% ---------------------------------------------------------------- 前段の支度

with_core(Fun, Opts) ->
    case pg_bin() of
        none -> ?debugMsg("PG の bin が無いので飛ばす(DLEAM_TEST_PG_BIN)"), ok;
        {ok, Bin} ->
            Pg = start_pg(Bin),
            P = proxy_start(maps:get(path, Pg), maps:get(dir, Pg)),
            Trap = process_flag(trap_exit, true),
            Undo = front_up(maps:get(path, P), Opts),
            try Fun(P)
            after
                %% 落ちた試しが閉じなかった session を閉じる(次の試しの枠に残さない)
                [begin unlink(S), exit(S, kill) end || S <- sessions(), is_process_alive(S)],
                erase(p5_sessions), erase(p5_seen),
                Undo(),
                exit(maps:get(pid, P), kill), stop_pg(Pg), process_flag(trap_exit, Trap)
            end
    end.

%% 前段の session が要る物を最小に置く。戻す fun を返す。同じ VM の他の試しが残した設定は退避して外し、終わりに戻す
front_up(ProxyPath, Opts) ->
    Keys = [dleam_ws_conf, dleam_pg_target, dleam_pool_conf, dleam_nodes, dleam_meter_enabled, dleam_engine,
            dleam_route_on, dleam_guard_on, dleam_du_over, dleam_role_source, dleam_role_ttl, dleam_role_clock,
            dleam_role_observer, dleam_ddl_conf],
    Prev = [{K, persistent_term:get(K, '$none')} || K <- Keys],
    %% DDL の接続の池(移しの試し):テナントに 1 本
    ok = dleam_ddl:start(#{role_prefix => <<"dleam_ddl_">>, deadline_ms => 90000, base_deadline_ms => 11000,
                           concurrency => 1}),
    [persistent_term:erase(K) || K <- [dleam_route_on, dleam_guard_on, dleam_du_over, dleam_role_clock,
                                       dleam_role_observer]],
    %% 核の台(印の opt-in は engine = core の接続だけ)
    dleam_engine:set(core),
    persistent_term:put(dleam_ws_conf,
                        #{deadline_ms => 10000, statement_timeout_ms => 10000, max_request_bytes => 1048576,
                          max_response_bytes => maps:get(max_response_bytes, Opts, 16777216), max_heap_bytes => 268435456,
                          max_parallel => 2, max_wal_bytes => 1 bsl 40, tx_deadline_ms => 30000, idle_in_tx_ms => 30000,
                          auth_ms => 5000, session_idle_ms => 60000, tenant_sessions => 10, node_sessions => 100,
                          front_mem_line_bytes => 1 bsl 40, session_wait_ms => 2000, tenant_waiters => 10,
                          node_waiters => 10, repl_sessions => 2, repl_node_sessions => 2, repl_idle_ms => 60000,
                          preauth_sessions => 10, frame_bytes => 1048576, backlog_bytes => 4 * 1048576,
                          notify_backlog_bytes => 1048576}),
    persistent_term:put(dleam_pg_target, #{host => {local, ProxyPath}, port => 0}),
    PoolConf = #{size => maps:get(pool_size, Opts, 2), wait_ms => 2000, idle_ms => 600000, auth_ttl_ms => 600000,
                 max_age_ms => 600000},
    PoolStarted = case whereis(dleam_pool_registry) of
                      undefined -> {ok, _} = dleam_pool:start_registry(PoolConf), true;
                      _ -> persistent_term:put(dleam_pool_conf, PoolConf), false
                  end,
    RegStarted = case whereis(dleam_ws_reg) of
                     undefined -> {ok, _} = dleam_ws_reg:start(#{self => <<"p5r">>, nodes => []}), true;
                     _ -> false
                 end,
    {ok, _} = dleam_third:start(),
    _ = dleam_listen:start(),
    %% 見張りの判定:この台が書ける primary(dleam_probe の表)
    persistent_term:put(dleam_nodes, #{self => <<"p5r">>, fronts => #{}}),
    ProbeTab = case ets:info(dleam_route) of
                   undefined -> ets:new(dleam_route, [named_table, public]), true;
                   _ -> false
               end,
    PrevDecision = ets:lookup(dleam_route, decision),
    ets:insert(dleam_route, {decision, {primary, <<"p5r">>}}),
    %% 役の口は使わない(session の確かめは SQL。patch の列は核の見せかけが on で返す)
    persistent_term:erase(dleam_role_source),
    dleam_role:forget(),
    %% 計量の行を拾う(dleam_meter の名で受ける)
    persistent_term:put(dleam_meter_enabled, true),
    MeterPrev = whereis(dleam_meter),
    MeterPrev =/= undefined andalso unregister(dleam_meter),
    ets:info(p5r_meter) =:= undefined orelse ets:delete(p5r_meter),
    ets:new(p5r_meter, [named_table, public, bag]),
    Meter = spawn(fun meter_loop/0),
    register(dleam_meter, Meter),
    fun() ->
        exit(Meter, kill),
        catch unregister(dleam_meter),
        MeterPrev =/= undefined andalso is_process_alive(MeterPrev) andalso register(dleam_meter, MeterPrev),
        dleam_role:forget(),
        dleam_pool:flush_all(),
        [catch gen_server:stop(Pid) || {{D, _}, Pid} <- ets:tab2list(dleam_pools), D =:= ?DB],
        case ProbeTab of
            true -> ets:delete(dleam_route);
            false -> ets:delete(dleam_route, decision), ets:insert(dleam_route, PrevDecision)
        end,
        RegStarted andalso (catch gen_server:stop(dleam_ws_reg)),
        PoolStarted andalso (catch gen_server:stop(dleam_pool_registry)),
        [case V of '$none' -> persistent_term:erase(K); _ -> persistent_term:put(K, V) end || {K, V} <- Prev],
        ok
    end.

meter_loop() ->
    receive
        {'$gen_cast', {record, Row}} -> ets:insert(p5r_meter, {row, Row}), meter_loop();
        _ -> meter_loop()
    end.

%% 取引の行(leg ws)を N 本まで待ち、書いた順に
meter_rows(N) ->
    Rows = fun() -> lists:sort(fun(A, B) -> maps:get(at_us, A) =< maps:get(at_us, B) end,
                               [R || {row, #{leg := ws} = R} <- ets:tab2list(p5r_meter)]) end,
    true = until(fun() -> length(Rows()) >= N end, 10000),
    Rows().

%% ---------------------------------------------------------------- client(WebSocket の口の byte)

connect() -> connect([]).

connect(Extra) ->
    %% tag は session ごと(前の試しの session の閉じの知らせを拾わない)
    Tag = make_ref(),
    Pid = dleam_ws:start_ws({subject, self(), Tag}, {127, 0, 0, 1}, <<>>),
    put(p5_sessions, [Pid | sessions()]),
    Items = iolist_to_binary([[K, 0, V, 0] || {K, V} <- [{<<"user">>, ?ROLE}, {<<"database">>, ?DB} | Extra]] ++ [0]),
    dleam_ws:client_in(Pid, <<(byte_size(Items) + 8):32, 196608:32, Items/binary>>),
    S0 = #{pid => Pid, tag => Tag, buf => <<>>},
    {Auth, S1} = recv_until(S0, fun(Ms) -> lists:keymember($R, 1, Ms) end),
    {$R, <<3:32>>} = lists:keyfind($R, 1, Auth),
    dleam_ws:client_in(Pid, <<$p, 6:32, "x", 0>>),
    {_, S2} = recv_until(S1, fun(Ms) -> lists:keymember($Z, 1, Ms) end),
    S2.

sessions() -> case get(p5_sessions) of undefined -> []; L -> L end.

%% 閉じる前に、client が受けた byte の全部に印が無いことを見る(startup・頭・往復・確かめ・drain のどの段でも渡さない)
close(#{pid := Pid}) ->
    ?assertEqual(nomatch, binary:match(seen(), <<"dleam.rt">>)),
    dleam_ws:client_in(Pid, <<$X, 4:32>>),
    ok.

%% 前段が閉じた session(FATAL)
closed(_S) ->
    ?assertEqual(nomatch, binary:match(seen(), <<"dleam.rt">>)),
    ok.

%% simple Query 1 つ:行(cells)の並び | {error, Code}
query(#{pid := Pid} = S, Sql) ->
    dleam_ws:client_in(Pid, <<$Q, (byte_size(Sql) + 5):32, Sql/binary, 0>>),
    {Ms, _} = recv_until(S, fun(Ms) -> lists:keymember($Z, 1, Ms) orelse fatal_in(Ms) end),
    case [B || {$E, B} <- Ms] of
        [E | _] -> {error, err_code(E)};
        [] -> [cells(B) || {$D, B} <- Ms]
    end.

%% 拡張の問いの message を 1 度に送り、ReadyForQuery まで:行の並び | {error, Code}
ext(#{pid := Pid} = S, Msgs) ->
    dleam_ws:client_in(Pid, iolist_to_binary(Msgs)),
    {Ms, _} = recv_until(S, fun(Ms) -> lists:keymember($Z, 1, Ms) orelse fatal_in(Ms) end),
    case [B || {$E, B} <- Ms] of
        [E | _] -> {error, err_code(E)};
        [] -> [cells(B) || {$D, B} <- Ms]
    end.

fatal_in(Ms) -> lists:any(fun({$E, B}) -> binary:match(B, <<"FATAL">>) =/= nomatch; (_) -> false end, Ms).

parse_msg(Name, Sql) ->
    B = <<Name/binary, 0, Sql/binary, 0, 0:16>>,
    <<$P, (byte_size(B) + 4):32, B/binary>>.

bind_msg(Name) ->
    B = <<0, Name/binary, 0, 0:16, 0:16, 0:16>>,
    <<$B, (byte_size(B) + 4):32, B/binary>>.

exec_msg() -> <<$E, 9:32, 0, 0:32>>.

sync_msg() -> <<$S, 4:32>>.

seen() -> iolist_to_binary(lists:reverse(case get(p5_seen) of undefined -> []; L -> L end)).

err_code(<<$C, Rest/binary>>) -> hd(binary:split(Rest, <<0>>));
err_code(<<_, Rest/binary>>) -> err_code(tl_field(Rest));
err_code(<<>>) -> <<>>.

tl_field(B) -> case binary:split(B, <<0>>) of [_, R] -> R; _ -> <<>> end.

cells(<<_:16, Rest/binary>>) -> cells_(Rest).
cells_(<<>>) -> [];
cells_(<<-1:32/signed, Rest/binary>>) -> [null | cells_(Rest)];
cells_(<<L:32, V:L/binary, Rest/binary>>) -> [V | cells_(Rest)].

recv_until(#{tag := Tag, buf := Buf} = S, Done) ->
    recv_until(S, Buf, [], Done, Tag).

recv_until(S, Buf, Acc, Done, Tag) ->
    {Ms, Rest} = split(Buf, []),
    Acc1 = Acc ++ Ms,
    case Done(Acc1) of
        true ->
            {Acc1, S#{buf := Rest}};
        false ->
            receive
                {Tag, {to_client, Bin0}} ->
                    Bin = iolist_to_binary(Bin0),
                    put(p5_seen, [Bin | case get(p5_seen) of undefined -> []; L -> L end]),
                    recv_until(S, <<Rest/binary, Bin/binary>>, Acc1, Done, Tag);
                {Tag, close} -> {Acc1, S#{buf := Rest}}
            after 15000 -> error({no_answer, Acc1})
            end
    end.

split(<<T, Len:32, Rest/binary>>, Acc) when byte_size(Rest) >= Len - 4 ->
    <<Body:(Len - 4)/binary, Rest2/binary>> = Rest,
    split(Rest2, [{T, Body} | Acc]);
split(Buf, Acc) ->
    {lists:reverse(Acc), Buf}.
