%% 便 SW2(契約 2026-12-04_01):前段は、締め切りの後も核が答えるまで核の接続を数えに残す。
%%
%% 核(SW1 の後)は CancelRequest でも session の終わりでも同期の待ちを解かない。前段が取り消しの後に時間で接続を閉じると、核の session は
%% 待ち続けたまま前段の数え(database の枠・台の予算 N)から外れ、前段は数えの外で次の接続を開く。素の PG は取り消しで待ちを解くので
%% 試しの相手にならない。そこで**取り消しを受け流し、答えを試しが握る相手**を置く:
%%   - /sql:PG の bin(DLEAM_TEST_PG_BIN、既定 /usr/lib/postgresql/18/bin)で立てた Postgres の前に Unix socket の中継を置く
%%     (dleam_mem_close_test と同じ形)。中継は CancelRequest の接続を数えて捨て(PG へ渡さない)、arm/2 の後は客が印の文
%%     (`sw2_mark`)を送った所から PG の返事を握る。release/2 で握った返事を渡す(答えは合図でだけ返る)
%%   - /v2・TCP:池の生の接続(dleam_rawconn)と loopback の偽の核(pair/0)。偽の核は CancelRequest を受け流し、X を読んでも閉じず、
%%     試しの合図で ReadyForQuery を返して閉じる
%% 「まだ数えに残る」は時間で見ない:核が答える前に、同じ database(台の予算)の次の借りが待ち切れで busy を返した時点で読む。
%% 待ち切れ(wait_ms)は壊した build の閉じの上限(1 秒・drain_ms)より長いので、壊した build では次の借りが空いた枠で通る(落ちる)。
-module(dleam_sw2_hold_test).
-include_lib("eunit/include/eunit.hrl").

-include("dleam_ctx.hrl").

-define(CANCEL_REQ, 80877102).

%% ---------------------------------------------------------------- 共通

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

sh(Cmd) -> string:trim(os:cmd(Cmd)).

pool_of(Key) ->
    case ets:lookup(dleam_pools, Key) of
        [{_, Pid}] -> Pid;
        [] -> none
    end.

%% 池の貸し出しの数(stats/0 の busy)と、池が台の予算 N に数えている接続の数(born。'EXIT' で消え、数えが減る)
pool_busy(Key) ->
    case lists:keyfind(Key, 1, dleam_pool:stats()) of
        {_, #{busy := B}} -> B;
        _ -> 0
    end.

pool_born(Key) ->
    case pool_of(Key) of
        none -> 0;
        Pid -> try map_size(maps:get(born, sys:get_state(Pid))) catch exit:_ -> 0 end
    end.

%% ---------------------------------------------------------------- /sql:PG と、取り消しを受け流し返事を握る中継

pg_bin() ->
    Bin = case os:getenv("DLEAM_TEST_PG_BIN") of false -> "/usr/lib/postgresql/18/bin"; B -> B end,
    case filelib:is_file(Bin ++ "/postgres") of true -> {ok, Bin}; false -> none end.

start_pg(Bin) ->
    Dir = sh("mktemp -d /tmp/dleam-sw2.XXXXXX"),
    Sock = Dir ++ "/sock",
    Data = Dir ++ "/data",
    Port = 62200 + rand:uniform(199),
    ok = filelib:ensure_dir(Sock ++ "/x"),
    _ = sh(Bin ++ "/initdb -D " ++ Data ++ " -U postgres --auth=trust >/dev/null 2>&1"),
    %% 書ける primary(前段の確かめ dleam_exec:writable_query/0 が空の名を断るので、受け手の居ない名を置く。試しの文は読みだけ)
    Opts = "-p " ++ integer_to_list(Port) ++ " -c listen_addresses='127.0.0.1' -c unix_socket_directories=" ++ Sock
        ++ " -c fsync=off -c lc_messages=C",
    _ = sh(Bin ++ "/pg_ctl -D " ++ Data ++ " -l " ++ Dir ++ "/log -w -o \"" ++ Opts ++ "\" start >/dev/null 2>&1"),
    Psql = fun(Db, Sql) -> sh(Bin ++ "/psql -X -At -h " ++ Sock ++ " -p " ++ integer_to_list(Port)
                              ++ " -U postgres -d " ++ Db ++ " -c \"" ++ Sql ++ "\" 2>&1") end,
    ?assertEqual("f", Psql("postgres", "select pg_is_in_recovery()")),
    _ = Psql("postgres", "create database sw2_a"),
    _ = Psql("postgres", "alter system set synchronous_standby_names = 'sw2_nobody'"),
    "t" = Psql("postgres", "select pg_reload_conf()"),
    true = until(fun() -> Psql("postgres", "show synchronous_standby_names") =:= "sw2_nobody" end, 5000),
    #{dir => Dir, data => Data, bin => Bin, psql => Psql, path => Sock ++ "/.s.PGSQL." ++ integer_to_list(Port)}.

stop_pg(#{dir := Dir, data := Data, bin := Bin}) ->
    _ = sh(Bin ++ "/pg_ctl -D " ++ Data ++ " -m immediate stop >/dev/null 2>&1"),
    _ = sh("rm -rf " ++ Dir),
    ok.

proxy_start(Upstream, Dir) ->
    Path = Dir ++ "/proxy.sock",
    Tab = ets:new(sw2_proxy, [public, set]),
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
    {ok, <<Len:32>>} = gen_tcp:recv(Client, 4),
    {ok, Body} = gen_tcp:recv(Client, Len - 4),
    case Body of
        <<?CANCEL_REQ:32, _Pid:32, _Key:32>> ->
            %% 取り消しを受け流す核:数えて捨てる(PG へ渡さない)
            ets:update_counter(Tab, cancels, 1, {cancels, 0}),
            gen_tcp:close(Client);
        _ ->
            {ok, Up} = gen_tcp:connect({local, Upstream}, 0, [binary, {active, true}, {packet, raw}]),
            Db = startup_db(Body),
            ets:insert(Tab, {{relay, self()}, Db}),
            ets:update_counter(Tab, {accepts, Db}, 1, {{accepts, Db}, 0}),
            ok = gen_tcp:send(Up, <<Len:32, Body/binary>>),
            ok = inet:setopts(Client, [{active, true}]),
            relay(Client, Up, Tab, #{mode => none, held => []})
    end.

startup_db(<<_Proto:32, Rest/binary>>) -> kv(binary:split(Rest, <<0>>, [global])).

kv([<<"database">>, Db | _]) -> Db;
kv([_, _ | T]) -> kv(T);
kv(_) -> <<>>.

%% mode:none(素通し)| armed(客が印の文を送ったら握り始める)| holding(PG の返事を握る)
relay(Client, Up, Tab, #{mode := Mode, held := Held} = S) ->
    receive
        arm -> relay(Client, Up, Tab, S#{mode := armed});
        release ->
            _ = gen_tcp:send(Client, lists:reverse(Held)),
            ets:delete(Tab, {holding, self()}),
            relay(Client, Up, Tab, S#{mode := none, held := []});
        {tcp, Client, D} ->
            Mode1 = case Mode =:= armed andalso binary:match(D, <<"sw2_mark">>) =/= nomatch of
                        true -> holding;
                        false -> Mode
                    end,
            ok = gen_tcp:send(Up, D),
            relay(Client, Up, Tab, S#{mode := Mode1});
        {tcp, Up, D} when Mode =:= holding ->
            ets:insert(Tab, {{holding, self()}, true}),
            relay(Client, Up, Tab, S#{held := [D | Held]});
        {tcp, Up, D} ->
            _ = gen_tcp:send(Client, D), relay(Client, Up, Tab, S);
        {tcp_closed, Client} ->
            gen_tcp:close(Up), ets:delete(Tab, {relay, self()});
        {tcp_closed, Up} ->
            gen_tcp:close(Client), ets:delete(Tab, {relay, self()})
    end.

arm(#{tab := Tab}, Db) ->
    [R ! arm || {{relay, R}, D} <- ets:tab2list(Tab), D =:= Db],
    ok.

release(#{tab := Tab}, Db) ->
    [R ! release || {{relay, R}, D} <- ets:tab2list(Tab), D =:= Db],
    ok.

accepts(#{tab := Tab}, Db) ->
    case ets:lookup(Tab, {accepts, Db}) of [{_, N}] -> N; [] -> 0 end.

cancels(#{tab := Tab}) ->
    case ets:lookup(Tab, cancels) of [{_, N}] -> N; [] -> 0 end.

%% 中継が PG の返事を握り始めた(印の文の返事が PG から届いた)
holding(#{tab := Tab}) ->
    [R || {{holding, R}, true} <- ets:tab2list(Tab)] =/= [].

%% 中継の今の接続の数(前段が閉じていない核の接続)
relays(#{tab := Tab}, Db) ->
    length([R || {{relay, R}, D} <- ets:tab2list(Tab), D =:= Db]).

-define(A, <<"sw2_a">>).
-define(KEY_A, {?A, app}).

run() ->
    dleam_exec:execute(?A, <<"postgres">>, <<"x">>, [{<<"select 'sw2_mark'::text">>, []}], none).

%% 客への締め切り(dleam_exec:spawn_limited の外からの kill)つきで流す
run_limited(Ms) ->
    dleam_exec:spawn_limited(fun run/0, Ms, 50000000).

%% 締め切りの kill を「文を送り終えた後」に結ぶ(ゲート 2 の P0-1):spawn_limited と同じ要求ごとの atomics を dleam_phase に置いた
%% 借り手を試しが起こし、中継が印の文の返事を握り始めた(= 文は PG まで届き、終わりはまだ前段に届いていない)のを待ってから
%% kill する。spawn_limited の締め切りの kill と同じ形(外からの exit(kill))で、時間には頼らない
borrow_then_kill(P) ->
    Ctx = atomics:new(?S_COUNT, []),
    {Pid, Mon} = spawn_monitor(fun() -> put(dleam_phase, Ctx), run() end),
    ?assert(until(fun() -> holding(P) end, 5000)),
    %% 池から見て文を送った後(in_flight)
    ?assert(dleam_pg_text:in_flight(Ctx)),
    exit(Pid, kill),
    receive {'DOWN', Mon, process, Pid, killed} -> ok after 5000 -> ?assert(false) end,
    Ctx.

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
            %% 枠 1、待ち切れ 3 秒(壊した build の閉じの上限 1 秒より長い)
            Conf = #{size => 1, wait_ms => 3000, idle_ms => 600000, auth_ttl_ms => 600000, max_age_ms => 600000},
            Started = case whereis(dleam_pool_registry) of
                          undefined -> {ok, _} = dleam_pool:start_registry(Conf), true;
                          _ -> persistent_term:put(dleam_pool_conf, maps:merge(PrevConf, Conf)), false
                      end,
            persistent_term:put(dleam_pg_target, #{host => {local, maps:get(path, P)}, port => 0}),
            try
                %% 温める:A に遊んでいる接続を 1 本
                ?assertMatch({ok, _}, run()),
                ?assertEqual(1, accepts(P, ?A)),
                Fun(Pg, P)
            after
                release(P, ?A),
                dleam_pool:flush_all(),
                [catch gen_server:stop(Pid) || {{D, _}, Pid} <- ets:tab2list(dleam_pools), D =:= ?A],
                exit(maps:get(pid, P), kill), stop_pg(Pg), process_flag(trap_exit, Trap),
                case PrevTarget of
                    undefined -> persistent_term:erase(dleam_pg_target);
                    _ -> persistent_term:put(dleam_pg_target, PrevTarget)
                end,
                case Started of
                    true ->
                        catch gen_server:stop(dleam_pool_registry),
                        persistent_term:erase(dleam_pool_conf);
                    false ->
                        PrevConf =/= undefined andalso persistent_term:put(dleam_pool_conf, PrevConf)
                end
            end
    end.

%% 外から見える完了 1・2・4(/sql、答えが締め切りより後 = 新しい道):締め切りで客へ答えた後(timed_out。HTTP の 503 はこの値から
%% 組む ── 本文と Retry-After は替えていない)、核が答えるまで、その接続は池の貸し出しの数(busy)と台の予算(born)に残り、前段は
%% 核の接続を閉じない。その間の同じ database の次の要求は新しい接続を開かず、枠の待ちの後に busy。核が答えた後に接続は閉じられ、
%% 数えが戻り、次の要求は新しい接続で通る
sql_deadline_keeps_the_connection_counted_until_the_core_answers_test_() ->
    {timeout, 60, fun() -> with_core(fun(_Pg, P) ->
        C0 = cancels(P),
        arm(P, ?A),
        %% 印の文の返事を中継が握った後に、借り手を締め切りと同じ形で kill する(客への timed_out は別の 1 本で見る)
        _ = borrow_then_kill(P),
        %% 池は取り消しを送った(核は受け流した)
        ?assert(until(fun() -> cancels(P) > C0 end, 5000)),
        %% 核が答えない間:次の要求は枠の待ち(3 秒)の後に busy。新しい接続を開かない
        ?assertEqual({error, busy}, run()),
        ?assertEqual(1, accepts(P, ?A)),
        %% その時点で、締め切りの接続はまだ貸し出しの数と台の予算に残り、核の接続は閉じられていない(4)
        ?assertEqual(1, pool_busy(?KEY_A)),
        ?assertEqual(1, pool_born(?KEY_A)),
        ?assertEqual(1, relays(P, ?A)),
        %% 核が答える(合図):接続は閉じられ、数えが戻る(2)
        release(P, ?A),
        ?assert(until(fun() -> pool_busy(?KEY_A) =:= 0 andalso pool_born(?KEY_A) =:= 0 end, 5000)),
        ?assert(until(fun() -> relays(P, ?A) =:= 0 end, 5000)),
        %% 次の要求は新しい接続で通る
        ?assertMatch({ok, _}, run()),
        ?assertEqual(2, accepts(P, ?A))
    end) end}.

%% 客への答え:印の文の返事を中継が握る間に締め切り(300 ms)が来れば、客には timed_out で答える(HTTP の 503 はこの値から組む。
%% 本文と Retry-After は替えていない)。答えは核を待たない。核が答えた後(合図)に数えが戻る
sql_deadline_answers_the_client_with_timed_out_test_() ->
    {timeout, 60, fun() -> with_core(fun(_Pg, P) ->
        arm(P, ?A),
        ?assertMatch({timed_out, _}, run_limited(300)),
        %% 握りの前に締め切りが来ても後に来ても、合図の後は返事が素通しになるので、待ちは終わる
        release(P, ?A),
        ?assert(until(fun() -> pool_busy(?KEY_A) =:= 0 end, 5000))
    end) end}.

%% 答えが締め切りより前(今の道):握った返事を締め切りの前に渡せば、要求は通り、接続は池に返って使い回される(閉じない)
sql_answer_before_the_deadline_is_the_usual_path_test_() ->
    {timeout, 60, fun() -> with_core(fun(_Pg, P) ->
        Self = self(),
        arm(P, ?A),
        spawn_link(fun() -> Self ! {res, run_limited(20000)} end),
        ?assert(until(fun() -> holding(P) end, 5000)),
        ?assertEqual(1, pool_busy(?KEY_A)),
        release(P, ?A),
        R = receive {res, X} -> X after 20000 -> timeout end,
        ?assertMatch({finished, {ok, _}}, R),
        ?assert(until(fun() -> pool_busy(?KEY_A) =:= 0 end, 5000)),
        ?assertEqual(1, pool_born(?KEY_A)),
        ?assertMatch({ok, _}, run()),
        ?assertEqual(1, accepts(P, ?A))
    end) end}.

%% ---------------------------------------------------------------- /v2・TCP:池の生の接続と偽の核

registry() ->
    case whereis(dleam_pool_registry) of
        undefined ->
            {ok, _} = dleam_pool:start_registry(#{size => 1, wait_ms => 200, idle_ms => 60000,
                                                  auth_ttl_ms => 60000, max_age_ms => 60000}),
            ok;
        _ -> ok
    end.

pair() ->
    {ok, L} = gen_tcp:listen(0, [binary, {active, false}, {ip, {127, 0, 0, 1}}]),
    {ok, Port} = inet:port(L),
    {ok, C} = gen_tcp:connect({127, 0, 0, 1}, Port, [binary, {active, false}]),
    {ok, S} = gen_tcp:accept(L),
    gen_tcp:close(L),
    {C, S}.

uniq(Name) -> iolist_to_binary([Name, integer_to_binary(erlang:unique_integer([positive]))]).

%% 池がその接続を台の予算 N に数えている(born に在る)
counted(Db, Conn) ->
    case ets:lookup(dleam_pools, dleam_pool:pool_key(Db, <<"r">>)) of
        [{_, Pool}] -> try maps:is_key(Conn, maps:get(born, sys:get_state(Pool))) catch exit:_ -> false end;
        [] -> false
    end.

%% 偽の核の CancelRequest の口:受けた packet を試しへ送り、受け流す(何もしない)
cancel_listener() ->
    Self = self(),
    {ok, L} = gen_tcp:listen(0, [binary, {active, false}, {ip, {127, 0, 0, 1}}]),
    {ok, Port} = inet:port(L),
    Pid = spawn(fun Loop() ->
                    case gen_tcp:accept(L) of
                        {ok, S} ->
                            Self ! {cancel_req, gen_tcp:recv(S, 16, 2000)},
                            gen_tcp:close(S),
                            Loop();
                        _ -> ok
                    end
                end),
    ok = gen_tcp:controlling_process(L, Pid),
    {Pid, L, Port}.

with_v2(Fun) ->
    registry(),
    {LPid, L, Port} = cancel_listener(),
    PrevTarget = persistent_term:get(dleam_pg_target, undefined),
    persistent_term:put(dleam_pg_target, #{host => {127, 0, 0, 1}, port => Port}),
    OldConf = persistent_term:get(dleam_pool_conf),
    OldBudget = dleam_pool:budget(),
    OldDrain = persistent_term:get(dleam_drain_ms, undefined),
    %% 遊んでいる接続(他の池の LRU の追い出しの的)を残さない
    dleam_pool:flush_all(),
    true = until(fun() -> ets:info(dleam_pool_idle, size) =:= 0 end, 5000),
    %% 台の予算はちょうど 1 本の空き。閉じの待ちの上限 drain_ms は 50 ms、枠の待ち切れは 1 秒(壊した build の上限より長い)
    persistent_term:put(dleam_pool_conf, maps:merge(OldConf, #{size => 2, wait_ms => 1000})),
    dleam_pool:set_budget(dleam_pool:conns() + 1),
    persistent_term:put(dleam_drain_ms, 50),
    try Fun()
    after
        persistent_term:put(dleam_pool_conf, OldConf), dleam_pool:set_budget(OldBudget),
        case OldDrain of undefined -> persistent_term:erase(dleam_drain_ms); _ -> persistent_term:put(dleam_drain_ms, OldDrain) end,
        case PrevTarget of undefined -> persistent_term:erase(dleam_pg_target); _ -> persistent_term:put(dleam_pg_target, PrevTarget) end,
        exit(LPid, kill), catch gen_tcp:close(L)
    end.

%% 外から見える完了 3・4(/v2・TCP、答えが締め切りより後 = 新しい道):session が往復の途中で閉じる(締め切り・WAL の上限・柵・
%% 計量の見張りの取り消し・客の切断は、どれも finish から retire(Cancel = true)へ来る)。接続のプロセスは CancelRequest を送り、
%% X を送るが、核が答えるまで終わらない ── 台の予算 N に残り、他の借りは待ち切れの後に busy。核が ReadyForQuery を返して閉じた後に
%% 終わり、数えが戻る
v2_retire_in_flight_waits_for_the_core_test_() ->
    {timeout, 30, fun() -> with_v2(fun() ->
        Db = uniq(<<"sw2_v2_a">>),
        {ok, C, L, new} = dleam_pool:checkout_raw(Db, <<"r">>, 0),
        {S, Peer} = pair(),
        %% 偽の核は X を読んでも閉じない(閉じるのは試しの合図)
        ok = inet:setopts(Peer, [{exit_on_close, false}]),
        Mon = erlang:monitor(process, C),
        ok = dleam_rawconn:retire(C, S, #{be_pid => 7, be_key => 8}, true),
        dleam_pool:checkin(L, broken, none),
        %% 取り消しが届いた(偽の核は受け流す)。往復の後ろに X が届く
        ?assertMatch({cancel_req, {ok, <<16:32, ?CANCEL_REQ:32, 7:32, 8:32>>}},
                     receive {cancel_req, _} = M -> M after 5000 -> timeout end),
        ?assertEqual({ok, <<$X, 4:32>>}, gen_tcp:recv(Peer, 5, 5000)),
        %% 核が答えない間:台の予算 N は満ちたまま。他の借りは待ち切れ(1 秒 = drain_ms の 20 倍)の後に busy
        ?assertEqual({error, busy}, dleam_pool:checkout_raw(uniq(<<"sw2_v2_b">>), <<"r">>, 0)),
        ?assert(is_process_alive(C)),
        ?assert(counted(Db, C)),
        %% 核が答える(合図):ReadyForQuery を返し、X を読んで閉じる
        ok = gen_tcp:send(Peer, <<$Z, 5:32, $I>>),
        gen_tcp:close(Peer),
        receive {'DOWN', Mon, process, C, _} -> ok after 5000 -> ?assert(false) end,
        ?assert(until(fun() -> not counted(Db, C) end, 5000)),
        %% 数えが戻り、次の借りが通る
        Db2 = uniq(<<"sw2_v2_c">>),
        {ok, C2, L2, new} = dleam_pool:checkout_raw(Db2, <<"r">>, 0),
        Mon2 = erlang:monitor(process, C2),
        dleam_pool:checkin(L2, broken, none),
        receive {'DOWN', Mon2, process, C2, _} -> ok after 5000 -> ?assert(false) end
    end) end}.

%% 答えが締め切りより前(往復が済んだ後の閉じ = Cancel = false。今の道):取り消しは送らず、X と shutdown(write) を送り、
%% 核が閉じれば終わる(drain_ms の上限つきの今の drain)
v2_retire_after_the_answer_is_the_usual_path_test_() ->
    {timeout, 30, fun() -> with_v2(fun() ->
        Db = uniq(<<"sw2_v2_d">>),
        {ok, C, L, new} = dleam_pool:checkout_raw(Db, <<"r">>, 0),
        {S, Peer} = pair(),
        ok = inet:setopts(Peer, [{exit_on_close, false}]),
        Mon = erlang:monitor(process, C),
        ok = dleam_rawconn:retire(C, S, #{be_pid => 7, be_key => 8}, false),
        dleam_pool:checkin(L, broken, none),
        ?assertEqual({ok, <<$X, 4:32>>}, gen_tcp:recv(Peer, 5, 5000)),
        %% 今の道の shutdown(write):核から見て客が閉じた
        ?assertEqual({error, closed}, gen_tcp:recv(Peer, 0, 5000)),
        gen_tcp:close(Peer),
        receive {'DOWN', Mon, process, C, _} -> ok after 5000 -> ?assert(false) end,
        ?assert(until(fun() -> not counted(Db, C) end, 5000)),
        %% 取り消しは送っていない
        ?assertEqual(none, receive {cancel_req, _} = M -> M after 0 -> none end)
    end) end}.

%% drain_inflight/1 は X を送り、往復の残り・ReadyForQuery を読み捨て、核が閉じた時に closed を返す
drain_inflight_returns_only_when_the_core_closes_test_() ->
    {timeout, 30, fun() ->
        persistent_term:put(dleam_drain_ms, 50),
        try
            {S, Peer} = pair(),
            ok = inet:setopts(Peer, [{exit_on_close, false}]),
            Self = self(),
            W = spawn(fun() -> receive {go, Sk} -> Self ! {drained, dleam_rawconn:drain_inflight(Sk)} end end),
            ok = gen_tcp:controlling_process(S, W),
            W ! {go, S},
            ?assertEqual({ok, <<$X, 4:32>>}, gen_tcp:recv(Peer, 5, 5000)),
            %% shutdown(write) はしない:X の後に核から見て客は閉じていない(読みの待ちは X を読んだ後の 0 byte で切れず、送れる)
            ok = gen_tcp:send(Peer, <<$C, 11:32, "COMMIT", 0>>),
            ok = gen_tcp:send(Peer, <<$Z, 5:32, $I>>),
            gen_tcp:close(Peer),
            ?assertEqual({drained, closed}, receive {drained, _} = M2 -> M2 after 5000 -> timeout end)
        after
            persistent_term:erase(dleam_drain_ms)
        end
    end}.

%% ---------------------------------------------------------------- DDL の role の TCP(lease = hold):使い回しの無い口の往復中の閉じ

%% 素の PG へ生の socket で開く(trust)。{Sock, backend の pid}
raw_pg(Path) ->
    {ok, S} = gen_tcp:connect({local, Path}, 0, [binary, {active, false}, {packet, raw}]),
    Params = <<"user", 0, "postgres", 0, "database", 0, "postgres", 0, 0>>,
    ok = gen_tcp:send(S, <<(8 + byte_size(Params)):32, 196608:32, Params/binary>>),
    {S, raw_until_ready(S, undefined)}.

raw_msg(S) ->
    {ok, <<T, Len:32>>} = gen_tcp:recv(S, 5, 5000),
    {ok, Body} = case Len - 4 of 0 -> {ok, <<>>}; N -> gen_tcp:recv(S, N, 5000) end,
    {T, Body}.

raw_until_ready(S, Pid) ->
    case raw_msg(S) of
        {$Z, _} -> Pid;
        {$K, <<BePid:32, _Key:32>>} -> raw_until_ready(S, BePid);
        {$E, Body} -> error({startup_failed, Body});
        _ -> raw_until_ready(S, Pid)
    end.

%% P1-2(ゲート 2、便 SW2 r2):拡張問い合わせのエラーの後、Sync の前に客が閉じても、session が自分で持つ backend の閉じ
%% (dleam_ws:close_own_backend/2 の往復中 = finish の hold の道)は、backend の session を終わらせて返る。
%% 注:PG 18 は Sync を待つ間でも `X` で ignore_till_sync を解いて終わる(postgres.c の SocketBackend の PqMsg_Terminate)ので、この項は
%% shutdown(write) が無くても通る。shutdown(write) の有無は次の項(偽の核)で縛る
hold_in_flight_close_ends_a_backend_waiting_for_sync_test_() ->
    {timeout, 60, fun() ->
        case pg_bin() of
            none -> ?debugMsg("PG の bin が無いので飛ばす(DLEAM_TEST_PG_BIN)"), ok;
            {ok, Bin} ->
                Pg = start_pg(Bin),
                Psql = maps:get(psql, Pg),
                Alive = fun(BePid) -> Psql("postgres", "select count(*) from pg_stat_activity where pid = "
                                                       ++ integer_to_list(BePid)) end,
                try
                    {S, BePid} = raw_pg(maps:get(path, Pg)),
                    ?assertEqual("1", Alive(BePid)),
                    %% 拡張問い合わせ:Parse がエラーになる。Sync は送らない(backend は Sync まで読み捨てる)
                    Parse = <<0, "selec sw2_bogus", 0, 0:16>>,
                    ok = gen_tcp:send(S, <<$P, (4 + byte_size(Parse)):32, Parse/binary>>),
                    ?assertMatch({$E, _}, raw_msg(S)),
                    %% 客が閉じた:session(ここでは試しのプロセス)が往復中の閉じをする
                    Self = self(),
                    W = spawn(fun() -> receive {go, Sk} -> Self ! {closed_own, dleam_ws:close_own_backend(Sk, true)} end end),
                    ok = gen_tcp:controlling_process(S, W),
                    W ! {go, S},
                    %% backend の session が終わり(核から見て接続が閉じ)、閉じが返る(session はこの後に N の 1 本を返す)
                    ?assert(until(fun() -> Alive(BePid) =:= "0" end, 10000)),
                    ?assertEqual({closed_own, closed}, receive {closed_own, _} = M -> M after 10000 -> timeout end)
                after
                    stop_pg(Pg)
                end
        end
    end}.

%% P1-2 の線の上の形:hold の往復中の閉じは `X` の後に EOF(shutdown(write))を渡し、それでも核が閉じるまで返らない(数えに残す形は
%% 崩さない)。偽の核は `X` を読み捨てる backend の代わり:EOF を見た後も閉じず、試しの合図で ReadyForQuery を返して閉じる
hold_in_flight_close_sends_eof_and_waits_for_the_core_test_() ->
    {timeout, 30, fun() ->
        {S, Peer} = pair(),
        ok = inet:setopts(Peer, [{exit_on_close, false}]),
        Self = self(),
        W = spawn(fun() -> receive {go, Sk} -> Self ! {closed_own, dleam_ws:close_own_backend(Sk, true)} end end),
        ok = gen_tcp:controlling_process(S, W),
        W ! {go, S},
        ?assertEqual({ok, <<$X, 4:32>>}, gen_tcp:recv(Peer, 5, 5000)),
        %% EOF が届く(X の後に客が半ば閉じた)
        ?assertEqual({error, closed}, gen_tcp:recv(Peer, 0, 5000)),
        %% 核はまだ閉じていない:閉じは返っていない(session は生きていて N に残る)
        ?assertEqual(none, receive {closed_own, _} = M0 -> M0 after 0 -> none end),
        ?assert(is_process_alive(W)),
        %% 核が答えて閉じる(合図):閉じが返る
        ok = gen_tcp:send(Peer, <<$Z, 5:32, $I>>),
        gen_tcp:close(Peer),
        ?assertEqual({closed_own, closed}, receive {closed_own, _} = M -> M after 5000 -> timeout end)
    end}.
