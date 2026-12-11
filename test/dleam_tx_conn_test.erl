%% 前段が持ち続ける接続が、相手に閉じられていても次の呼びで通ることの試し(便 Tx)。
%%
%% labcore(核 0063f12d)で、台帳(dleam_ledger)・計量の書き手(dleam_meter)・DU の上限の読み(dleam_du_cap)・見張り(dleam_probe)の
%% 接続が約 121 秒ごとに sock_closed で落ちていた。核は session の壁時計の上限(WBX_SESSION_LIMIT_S、既定 120 秒)を越えた session を、
%% 次に客の字を読んだ時に閉じる(文を走らせる前)。前段からは「長く持った接続に送った最初の文が sock_closed で返る」に見える。
%% 台帳では DB の消しの drop が 503 unavailable、見張りでは 1 秒の no_primary、計量では書きの失敗(溜め直し)だった。
%%
%% 核の代わり:PG の bin(DLEAM_TEST_PG_BIN、既定 /usr/lib/postgresql/18/bin)で立てた Postgres の前に、Unix socket の中継を置く。
%% 中継は arm/1 の時に開いていた接続を、次に客から字が届いた時に、字を渡さずに両側とも閉じる(核の trap と同じ所で切る)。
%% 切った数を数え、試しは「切られた上で通った」ことを見る(切られなければ何も示さない)。PG の bin が無ければ飛ばす。
-module(dleam_tx_conn_test).
-include_lib("eunit/include/eunit.hrl").

%% ---------------------------------------------------------------- Postgres と中継

pg_bin() ->
    Bin = case os:getenv("DLEAM_TEST_PG_BIN") of false -> "/usr/lib/postgresql/18/bin"; B -> B end,
    case filelib:is_file(Bin ++ "/postgres") of true -> {ok, Bin}; false -> none end.

sh(Cmd) -> string:trim(os:cmd(Cmd)).

start_pg(Bin) ->
    Dir = sh("mktemp -d /tmp/dleam-tx-conn.XXXXXX"),
    Sock = Dir ++ "/sock",
    Data = Dir ++ "/data",
    Port = 61000 + rand:uniform(799),
    ok = filelib:ensure_dir(Sock ++ "/x"),
    _ = sh(Bin ++ "/initdb -D " ++ Data ++ " -U postgres --auth=trust >/dev/null 2>&1"),
    %% 書ける primary(TCP も開ける = 見張りが socket の接続を持ち続ける形。dleam_exec:writable_query/0)
    Opts = "-p " ++ integer_to_list(Port) ++ " -c listen_addresses='127.0.0.1' -c unix_socket_directories=" ++ Sock
        ++ " -c fsync=off -c lc_messages=C",
    _ = sh(Bin ++ "/pg_ctl -D " ++ Data ++ " -l " ++ Dir ++ "/log -w -o \"" ++ Opts ++ "\" start >/dev/null 2>&1"),
    Psql = fun(Sql) -> sh(Bin ++ "/psql -X -At -h " ++ Sock ++ " -p " ++ integer_to_list(Port)
                          ++ " -U postgres -d postgres -c \"" ++ Sql ++ "\" 2>&1") end,
    ?assertEqual("f", Psql("select pg_is_in_recovery()")),
    _ = Psql("create role dleam_probe login"),
    _ = Psql("create table tx_rows(n int)"),
    _ = Psql("create schema meter"),
    _ = Psql("create table meter.du_cap(tenant text)"),
    _ = Psql("create view meter.du_over as select tenant from meter.du_cap"),
    #{dir => Dir, data => Data, bin => Bin, psql => Psql,
      path => Sock ++ "/.s.PGSQL." ++ integer_to_list(Port)}.

stop_pg(#{dir := Dir, data := Data, bin := Bin}) ->
    _ = sh(Bin ++ "/pg_ctl -D " ++ Data ++ " -m immediate stop >/dev/null 2>&1"),
    _ = sh("rm -rf " ++ Dir),
    ok.

%% 中継:{local, Path} で受け、Upstream(PG の socket)へ繋いで字を渡す。#{path, tab, pid}
proxy_start(Upstream, Dir) ->
    Path = Dir ++ "/proxy.sock",
    Tab = ets:new(tx_proxy, [public, set]),
    ets:insert(Tab, {cut, 0}),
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
    ets:insert(Tab, {{relay, R}, true}),
    accept_loop(L, Upstream, Tab).

relay_start(Client, Upstream, Tab) ->
    {ok, Up} = gen_tcp:connect({local, Upstream}, 0, [binary, {active, true}, {packet, raw}]),
    ok = inet:setopts(Client, [{active, true}]),
    relay(Client, Up, Tab, false).

relay(Client, Up, Tab, Armed) ->
    receive
        arm -> relay(Client, Up, Tab, true);
        {tcp, Client, _} when Armed ->
            %% 核の trap と同じ所:客の次の字を読んだ時に、渡さずに閉じる
            ets:update_counter(Tab, cut, 1),
            gen_tcp:close(Client), gen_tcp:close(Up),
            ets:delete(Tab, {relay, self()});
        {tcp, Client, D} -> ok = gen_tcp:send(Up, D), relay(Client, Up, Tab, Armed);
        {tcp, Up, D} -> _ = gen_tcp:send(Client, D), relay(Client, Up, Tab, Armed);
        {tcp_closed, _} -> gen_tcp:close(Client), gen_tcp:close(Up), ets:delete(Tab, {relay, self()})
    end.

%% 今開いている接続を全部、次の字で切る。arm は呼び手が次に送るより先に中継の mailbox に入る(同じ node の送りは即座に並ぶ)ので、
%% arm の後の呼びの最初の字で切られる
arm(#{tab := Tab}) ->
    [R ! arm || {{relay, R}, true} <- ets:tab2list(Tab)],
    ok.

cuts(#{tab := Tab}) -> ets:lookup_element(Tab, cut, 2).

with_proxy(Fun) ->
    case pg_bin() of
        none -> ?debugMsg("PG の bin が無いので飛ばす(DLEAM_TEST_PG_BIN)"), ok;
        {ok, Bin} ->
            {ok, _} = application:ensure_all_started(epgsql),
            Pg = start_pg(Bin),
            P = proxy_start(maps:get(path, Pg), maps:get(dir, Pg)),
            Trap = process_flag(trap_exit, true),
            try Fun(Pg, P)
            after exit(maps:get(pid, P), kill), stop_pg(Pg), process_flag(trap_exit, Trap)
            end
    end.

count_rows(#{psql := Psql}) -> list_to_integer(Psql("select count(*) from tx_rows")).

%% ---------------------------------------------------------------- 台帳(dleam_ledger)

with_ledger(P, Fun) ->
    persistent_term:put(dleam_pg_target, #{host => {local, maps:get(path, P)}, port => 0}),
    {ok, L} = dleam_ledger:start(#{user => <<"postgres">>, password => "x", database => <<"postgres">>}),
    try Fun() after unlink(L), exit(L, kill), wait_gone(L) end.

wait_gone(Pid) ->
    Ref = erlang:monitor(process, Pid),
    receive {'DOWN', Ref, _, _, _} -> ok end.

%% 持っていた接続が閉じられても、引き(q)は通る
ledger_q_after_server_closed_test_() ->
    {timeout, 60, fun() -> with_proxy(fun(_Pg, P) -> with_ledger(P, fun() ->
        ?assertEqual(ok, dleam_ledger:ping()),
        arm(P),
        ?assertEqual(ok, dleam_ledger:ping()),
        ?assertEqual(1, cuts(P))
    end) end) end}.

%% 持っていた接続が閉じられても、取引(tx)は通り、書きは 1 回だけ(打ち直しで 2 行にならない)
ledger_tx_after_server_closed_test_() ->
    {timeout, 60, fun() -> with_proxy(fun(Pg, P) -> with_ledger(P, fun() ->
        ?assertEqual(ok, dleam_ledger:ping()),
        arm(P),
        Ins = fun(C) -> dleam_ledger:must(epgsql:equery(C, <<"insert into tx_rows values ($1)">>, [1])), ok end,
        ?assertEqual({ok, ok}, dleam_ledger:tx(Ins)),
        ?assertEqual(1, cuts(P)),
        ?assertEqual(1, count_rows(Pg)),
        %% 続けて使える(繋ぎ直した接続を持つ)
        ?assertEqual({ok, ok}, dleam_ledger:tx(Ins)),
        ?assertEqual(2, count_rows(Pg)),
        ?assertEqual(1, cuts(P))
    end) end) end}.

%% 取引の途中(BEGIN の後)で閉じられても、巻き戻った取引を打ち直して 1 行だけ
ledger_tx_closed_mid_transaction_test_() ->
    {timeout, 60, fun() -> with_proxy(fun(Pg, P) -> with_ledger(P, fun() ->
        ?assertEqual(ok, dleam_ledger:ping()),
        Self = self(),
        Ins = fun(C) ->
                  dleam_ledger:must(epgsql:equery(C, <<"insert into tx_rows values ($1)">>, [1])),
                  %% 1 回目だけ:最初の書きの後で切る(2 つ目の文で閉じられる)
                  case get(tx_mid_armed) of
                      undefined -> put(tx_mid_armed, true), Self ! {arm_now, self()}, receive armed -> ok end;
                      _ -> ok
                  end,
                  dleam_ledger:must(epgsql:equery(C, <<"insert into tx_rows values ($1)">>, [2])),
                  ok
              end,
        Caller = spawn_link(fun() -> Self ! {tx_result, dleam_ledger:tx(Ins)} end),
        receive {arm_now, Ledger} -> arm(P), Ledger ! armed end,
        R = receive {tx_result, X} -> X after 20000 -> timeout end,
        unlink(Caller),
        ?assertEqual({ok, ok}, R),
        ?assertEqual(1, cuts(P)),
        ?assertEqual(2, count_rows(Pg))
    end) end) end}.

%% 取引の中の呼びが閉じた接続の誤りを返した形(epgsql が送った後に socket が閉じた:{error, sock_closed})は、pg の誤りでなく接続の落ち
%% (打ち直してよい)として投げる。pg の誤りはそのまま
ledger_must_test() ->
    ?assertThrow({pg_gone, sock_closed}, dleam_ledger:must({error, sock_closed})),
    ?assertThrow({pg_gone, {sock_error, econnreset}}, dleam_ledger:must({error, {sock_error, econnreset}})),
    ?assertThrow({pg_error, <<"XX000">>, _}, dleam_ledger:must({error, timeout})),
    ?assertEqual({ok, 1}, dleam_ledger:must({ok, 1})).

%% 繋ぎ直した接続がまた閉じられたら、打ち直しは 1 度だけで誤りを返す(繰り返さない)
ledger_retries_only_once_test_() ->
    {timeout, 60, fun() -> with_proxy(fun(_Pg, P) -> with_ledger(P, fun() ->
        ?assertEqual(ok, dleam_ledger:ping()),
        Self = self(),
        %% 1 回目の接続を切り、繋ぎ直した接続も最初の字で切る
        Fun = fun(C) ->
                  Self ! {arm_now, self()}, receive armed -> ok end,
                  dleam_ledger:must(epgsql:equery(C, <<"select 1">>, [])),
                  ok
              end,
        Caller = spawn_link(fun() -> Self ! {tx_result, dleam_ledger:tx(Fun)} end),
        Loop = fun Loop(K) ->
                   receive
                       {arm_now, Ledger} -> arm(P), Ledger ! armed, Loop(K + 1);
                       {tx_result, X} -> {K, X}
                   after 20000 -> {K, timeout}
                   end
               end,
        {Arms, R} = Loop(0),
        unlink(Caller),
        ?assertMatch({error, _}, R),
        ?assertEqual(2, Arms),
        ?assertEqual(2, cuts(P))
    end) end) end}.

%% COMMIT を送った後に閉じられた取引(COMMIT の答えが返らない)は、通ったか分からないので打ち直さない(柏木 Txr2 ゲート 2 の P2):
%% 誤りを返し、Fun は 1 度だけ走る。中継は COMMIT を渡さずに切るので、PG に行は残らない。接続は捨て、次の呼びは繋ぎ直して通る
ledger_tx_commit_lost_is_not_retried_test_() ->
    {timeout, 60, fun() -> with_proxy(fun(Pg, P) -> with_ledger(P, fun() ->
        ?assertEqual(ok, dleam_ledger:ping()),
        Self = self(),
        %% Fun の終わりで切る:次に客から届く字は COMMIT
        Ins = fun(C) ->
                  dleam_ledger:must(epgsql:equery(C, <<"insert into tx_rows values ($1)">>, [1])),
                  Self ! {arm_now, self()}, receive armed -> ok end,
                  ok
              end,
        Caller = spawn_link(fun() -> Self ! {tx_result, dleam_ledger:tx(Ins)} end),
        Loop = fun Loop(K) ->
                   receive
                       {arm_now, Ledger} -> arm(P), Ledger ! armed, Loop(K + 1);
                       {tx_result, X} -> {K, X}
                   after 20000 -> {K, timeout}
                   end
               end,
        {Runs, R} = Loop(0),
        unlink(Caller),
        ?assertMatch({error, {commit_failed, _}}, R),
        ?assertEqual(1, Runs),
        ?assertEqual(1, cuts(P)),
        ?assertEqual(0, count_rows(Pg)),
        ?assertEqual(ok, dleam_ledger:ping()),
        ?assertEqual(1, cuts(P))
    end) end) end}.

%% ---------------------------------------------------------------- 計量の書き手(dleam_meter の worker)

meter_conf() -> #{user => <<"postgres">>, password => "x", database => <<"postgres">>}.

meter_write_after_server_closed_test_() ->
    {timeout, 60, fun() -> with_proxy(fun(Pg, P) ->
        Target = #{name => tx_meter, host => {local, maps:get(path, P)}, port => 0},
        Sql = "insert into tx_rows values (1)",
        {C1, tx_meter, ok} = dleam_meter:write(undefined, undefined, Target, meter_conf(), Sql),
        arm(P),
        {C2, tx_meter, R} = dleam_meter:write(C1, tx_meter, Target, meter_conf(), Sql),
        ?assertEqual(ok, R),
        ?assert(is_pid(C2)),
        ?assertNotEqual(C1, C2),
        ?assertEqual(1, cuts(P)),
        ?assertEqual(2, count_rows(Pg)),
        epgsql:close(C2)
    end) end}.

%% ---------------------------------------------------------------- DU の上限の読み(dleam_du_cap)

du_cap_poll_after_server_closed_test_() ->
    {timeout, 60, fun() -> with_proxy(fun(#{psql := Psql}, P) ->
        Pg = #{host => {local, maps:get(path, P)}, port => 0},
        {ok, S0} = dleam_du_cap:init({[Pg], meter_conf(), 100000}),
        receive poll -> ok after 0 -> ok end,
        dleam_du_cap:set([]),
        S1 = dleam_du_cap:poll(S0),
        ?assertMatch(#{failing := false}, S1),
        ?assert(is_pid(maps:get(conn, S1))),
        _ = Psql("insert into meter.du_cap values ('txdb')"),
        arm(P),
        S2 = dleam_du_cap:poll(S1),
        ?assertEqual(1, cuts(P)),
        ?assertMatch(#{failing := false}, S2),
        ?assert(dleam_du_cap:over(<<"txdb">>)),
        catch epgsql:close(maps:get(conn, S2)),
        dleam_du_cap:set([])
    end) end}.

%% ---------------------------------------------------------------- 見張り(dleam_probe)

probe_observe_after_server_closed_test_() ->
    {timeout, 60, fun() -> with_proxy(fun(_Pg, P) ->
        Node = #{name => <<"self">>, host => {local, maps:get(path, P)}, port => 0, tcp_opts => [{send_timeout, infinity}]},
        Probe = #{user => "dleam_probe", password => <<"x">>, database => "postgres"},
        {S1, C1} = dleam_probe:observe(Node, Probe, 1000, undefined),
        ?assertMatch({reachable, false, _}, S1),
        ?assert(is_pid(C1)),
        arm(P),
        {S2, C2} = dleam_probe:observe(Node, Probe, 1000, C1),
        ?assertEqual(1, cuts(P)),
        %% 閉じられた接続は届かない台の印にしない(繋ぎ直して問い直す)
        ?assertMatch({reachable, false, _}, S2),
        ?assert(is_pid(C2)),
        ?assertNotEqual(C1, C2),
        epgsql:close(C2)
    end) end}.

%% 台が本当に落ちた(繋げない)なら、届かない台のまま
probe_unreachable_when_server_is_gone_test_() ->
    {timeout, 60, fun() -> with_proxy(fun(Pg, P) ->
        Node = #{name => <<"self">>, host => {local, maps:get(path, P)}, port => 0, tcp_opts => [{send_timeout, infinity}]},
        Probe = #{user => "dleam_probe", password => <<"x">>, database => "postgres"},
        {S1, C1} = dleam_probe:observe(Node, Probe, 1000, undefined),
        ?assertMatch({reachable, false, _}, S1),
        stop_pg(Pg),
        {S2, C2} = dleam_probe:observe(Node, Probe, 1000, C1),
        ?assertEqual(unreachable, S2),
        ?assertEqual(undefined, C2)
    end) end}.
