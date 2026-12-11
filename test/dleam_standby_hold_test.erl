%% 前段の見張りが、自分の台の Postgres(socket)の recovery 中に接続を持ち続けないことの試し(便 S1-16c、16b の lab 3 節)。
%%
%% pg_auto_failover は落ちた旧 primary を pg_rewind の前に crash recovery のため `postgres -h ''`(socket だけ)で起こし、
%% 済んだら smart shutdown(SIGTERM)で止める。smart shutdown は残った接続が全部切れるまで終わらない ── 前段の見張り(dleam_probe の自分の台の接続、
%% dleam_guard)が socket の接続を 1 本持ち続けると、failover の後の旧 primary の戻りが何分も止まる。
%% S1-16d(M1 の 4 節):この Postgres は hot standby とは限らない。Dleam は crash した旧 primary の crash recovery に standby.signal を使わず(S1-13b)、
%% crash recovery が済むと **書ける**(`in production`)まま smart shutdown を待つ。見張りは recovery でなくても socket だけの server
%% (listen_addresses = '')には接続を持たない。
%%
%% 台の代わり:PG の bin(DLEAM_TEST_PG_BIN、既定 /usr/lib/postgresql/18/bin)で、自分の data dir・port・socket の dir に Postgres を立てる。
%% 形は 3 つ:standby(clean に止めた primary に standby.signal を置いて起こす、listen_addresses='' の hot standby)・
%% crashed(immediate で止めた primary を listen_addresses='' で起こす = pgaf の crash recovery の Postgres、crash recovery の後は書ける)・
%% tcp(listen_addresses='127.0.0.1' の書ける primary を socket で見る = 本番の自分の台)。
%% 止めるのは自分で起こした pid だけ。PG の bin が無ければ飛ばす(CI の段 write が見る)。
-module(dleam_standby_hold_test).
-include_lib("eunit/include/eunit.hrl").

-define(SOCK_WAIT_MS, 10000).

pg_bin() ->
    Bin = case os:getenv("DLEAM_TEST_PG_BIN") of false -> "/usr/lib/postgresql/18/bin"; B -> B end,
    case filelib:is_file(Bin ++ "/postgres") of true -> {ok, Bin}; false -> none end.

sh(Cmd) -> string:trim(os:cmd(Cmd)).

%% hot standby を立てる。#{dir, sock, port, data, pid, bin}
start_standby(Bin) ->
    start_pg(Bin, standby).

%% Shape:standby | crashed | tcp(上の 3 つの形)
start_pg(Bin, Shape) ->
    Dir = sh("mktemp -d /tmp/dleam-standby-hold.XXXXXX"),
    Sock = Dir ++ "/sock",
    Data = Dir ++ "/data",
    %% 61001〜61799(61000〜65535 の内で、ports.sh の固定の port(手元 61811〜、CI 63811〜)と pg/ci の 62601〜・64601〜を外す)。
    %% 母艦の ephemeral の範囲(32768〜60999)の中だと、tcp の形の listen が他の process の出の source port と当たる(便 frontci)
    Port = 61000 + rand:uniform(799),
    ok = filelib:ensure_dir(Sock ++ "/x"),
    _ = sh(Bin ++ "/initdb -D " ++ Data ++ " -U postgres --auth=trust >/dev/null 2>&1"),
    Listen = case Shape of tcp -> "'127.0.0.1'"; _ -> "''" end,
    Opts = "-p " ++ integer_to_list(Port) ++ " -c listen_addresses=" ++ Listen ++ " -c unix_socket_directories=" ++ Sock
        ++ " -c fsync=off -c max_wal_senders=2 -c wal_level=replica -c lc_messages=C",
    Start = fun() -> sh(Bin ++ "/pg_ctl -D " ++ Data ++ " -l " ++ Dir ++ "/log -w -o \"" ++ Opts ++ "\" start >/dev/null 2>&1") end,
    Stop = fun(Mode) -> sh(Bin ++ "/pg_ctl -D " ++ Data ++ " -m " ++ Mode ++ " -w stop >/dev/null 2>&1") end,
    Psql = fun(Args) -> sh(Bin ++ "/psql -X -At -h " ++ Sock ++ " -p " ++ integer_to_list(Port) ++ " -U postgres -d postgres " ++ Args ++ " 2>&1") end,
    Start(),
    _ = Psql("-c \"create role dleam_probe login\""),
    %% front/build/dev/erlang/dleam_front から 4 つ上が front、その上が repo
    GuardSql = filename:join([code:lib_dir(dleam_front), "..", "..", "..", "..", "..", "infra", "guard", "dleam_guard.sql"]),
    _ = Psql("-f " ++ GuardSql),
    ?assertEqual("1", Psql("-c \"select count(*) from pg_namespace where nspname = 'dleam_guard'\"")),
    case Shape of
        standby ->
            Stop("fast"),
            ok = file:write_file(Data ++ "/standby.signal", <<>>),
            Start(),
            ?assertEqual("t", Psql("-c 'select pg_is_in_recovery()'"));
        crashed ->
            %% 書いている最中に落ちた primary の代わり:書いてから immediate で止め、signal なしで起こす(crash recovery を経て書ける)
            _ = Psql("-c \"create table crashed(x int); insert into crashed select generate_series(1, 1000)\""),
            Stop("immediate"),
            Start(),
            ?assertEqual("f", Psql("-c 'select pg_is_in_recovery()'")),
            ?assertMatch({match, _}, re:run(sh("cat " ++ Dir ++ "/log"), "was not properly shut down", [unicode])),
            ?assertEqual("", Psql("-c 'show listen_addresses'"));
        tcp ->
            ?assertEqual("f", Psql("-c 'select pg_is_in_recovery()'"))
    end,
    Pid = list_to_integer(hd(string:split(sh("head -n 1 " ++ Data ++ "/postmaster.pid"), "\n"))),
    #{dir => Dir, sock => Sock, port => Port, data => Data, pid => Pid, bin => Bin,
      path => Sock ++ "/.s.PGSQL." ++ integer_to_list(Port)}.

%% 自分で起こした postmaster だけを後始末する(残っていれば immediate)
cleanup(#{dir := Dir, data := Data, bin := Bin, pid := Pid}) ->
    case alive(Pid) of
        true -> _ = sh(Bin ++ "/pg_ctl -D " ++ Data ++ " -m immediate stop >/dev/null 2>&1");
        false -> ok
    end,
    _ = sh("rm -rf " ++ Dir),
    ok.

alive(Pid) -> sh("kill -0 " ++ integer_to_list(Pid) ++ " 2>&1 && echo up") =:= "up".

%% smart shutdown(SIGTERM)を送り、Ms の間に postmaster が終わるか
smart_shutdown_ends(Pid, Ms) ->
    _ = sh("kill -TERM " ++ integer_to_list(Pid)),
    wait_gone(Pid, erlang:monotonic_time(millisecond) + Ms).

wait_gone(Pid, Until) ->
    case alive(Pid) of
        false -> true;
        true ->
            case erlang:monotonic_time(millisecond) >= Until of
                true -> false;
                false -> timer:sleep(100), wait_gone(Pid, Until)
            end
    end.

node_of(#{path := Path}) ->
    #{name => <<"self">>, host => {local, Path}, port => 0, tcp_opts => [{send_timeout, infinity}]}.

probe_conf() -> #{user => "dleam_probe", password => <<"x">>, database => "postgres"}.

with_standby(Fun) ->
    with_pg(standby, Fun).

with_pg(Shape, Fun) ->
    case pg_bin() of
        none -> ?debugMsg("PG の bin が無いので飛ばす(DLEAM_TEST_PG_BIN)"), ok;
        {ok, Bin} ->
            {ok, _} = application:ensure_all_started(epgsql),
            S = start_pg(Bin, Shape),
            %% 見張りが接続を返して持ったまま失敗しても、後始末で Postgres を止めたときの接続の EXIT で試しのプロセスごと落ちない
            Trap = process_flag(trap_exit, true),
            try Fun(S) after cleanup(S), process_flag(trap_exit, Trap) end
    end.

%% 対照:socket の接続が 1 本残ると smart shutdown は終わらない(この試しの前提 ── これが成り立たなければ、下の「終わる」は何も示さない)。切れれば終わる
held_connection_blocks_smart_shutdown_test_() ->
    {timeout, 60, fun() -> with_standby(fun(#{path := Path, pid := Pid} = S) ->
        {ok, C} = epgsql:connect({local, Path}, "dleam_probe", "x", #{port => 0, database => "postgres", codecs => [],
                                                                      tcp_opts => [{send_timeout, infinity}]}),
        ?assertNot(smart_shutdown_ends(Pid, 3000)),
        ?assert(alive(Pid)),
        epgsql:close(C),
        ?assert(smart_shutdown_ends(Pid, ?SOCK_WAIT_MS)),
        S
    end) end}.

%% dleam_probe:自分の台(socket)が recovery の間、観測のたびに接続を返さない(切る)。smart shutdown は終わる
probe_does_not_hold_the_recovering_socket_test_() ->
    {timeout, 60, fun() -> with_standby(fun(#{pid := Pid} = S) ->
        Node = node_of(S),
        Observe = fun(Conn) -> dleam_probe:observe(Node, probe_conf(), 1000, Conn) end,
        {State1, C1} = Observe(undefined),
        ?assertMatch({reachable, true, _}, State1),
        ?assertEqual(undefined, C1),
        %% 続けて観測しても(1 周期ごとに繋ぎ直す)持ち続けない
        {State2, C2} = Observe(C1),
        ?assertMatch({reachable, true, _}, State2),
        ?assertEqual(undefined, C2),
        ?assert(smart_shutdown_ends(Pid, ?SOCK_WAIT_MS))
    end) end}.

%% 書ける台(crash recovery の後の、listen_addresses = '' の Postgres)でも、socket だけの server なら観測のたびに接続を返さない(S1-16d)。
%% smart shutdown は終わる。観測は「書けない」と報せる(socket だけの server は standby が繋げず、同期の受けを持てない ── primary に採らない)
probe_does_not_hold_the_writable_socket_only_server_test_() ->
    {timeout, 60, fun() -> with_pg(crashed, fun(#{pid := Pid} = S) ->
        Node = node_of(S),
        Observe = fun(Conn) -> dleam_probe:observe(Node, probe_conf(), 1000, Conn) end,
        {State1, C1} = Observe(undefined),
        {State2, C2} = Observe(C1),
        %% 見る順:まず smart shutdown が終わるか(直す前の形はここで落ちる = M1 の 4 節の詰まり)、次に観測と接続
        ?assert(smart_shutdown_ends(Pid, ?SOCK_WAIT_MS)),
        ?assertEqual(undefined, C1),
        ?assertEqual(undefined, C2),
        ?assertMatch({reachable, true, _}, State1),
        ?assertMatch({reachable, true, _}, State2)
    end) end}.

%% 書ける台で TCP も開いている(本番の自分の台)なら、socket の接続を今までどおり持ち続ける(毎秒張り直さない)
probe_keeps_the_writable_socket_test_() ->
    {timeout, 60, fun() -> with_pg(tcp, fun(S) ->
        Node = node_of(S),
        {State, C} = dleam_probe:observe(Node, probe_conf(), 1000, undefined),
        ?assertMatch({reachable, false, _}, State),
        ?assert(is_pid(C)),
        {State2, C2} = dleam_probe:observe(Node, probe_conf(), 1000, C),
        ?assertMatch({reachable, false, _}, State2),
        ?assertEqual(C, C2),
        epgsql:close(C)
    end) end}.

%% 見張りは名前つき・ets つきで 1 つしか立てられない。同じ VM の dleam_guard_test が立てたものがあれば、いったん外して、終わりに同じ設定で戻す
%% (戻すのは寿命の長い別のプロセスの上 ── ets の持ち主が試しの終わりに消えると、後の試しの admit/1 が落ちる)
spawn_guard(Conf) ->
    Parent = self(), Ref = make_ref(),
    Owner = spawn(fun() ->
        {ok, G} = dleam_guard:start(Conf),
        Parent ! {Ref, G},
        receive stop -> ok end
    end),
    receive {Ref, G} -> {Owner, G} after 5000 -> error(guard_not_started) end.

stop_guard({Owner, G}) ->
    catch gen_server:stop(G),
    exit(Owner, kill),
    timer:sleep(50),
    ok.

with_own_guard(Conf, Fun) ->
    Prev = case whereis(dleam_guard) of
               undefined -> none;
               G0 ->
                   #{conf := C0} = sys:get_state(G0),
                   catch gen_server:stop(G0),
                   timer:sleep(50),
                   [catch ets:delete(T) || T <- [dleam_guard_tenants, dleam_guard_last_wal]],
                   C0
           end,
    Mine = spawn_guard(Conf),
    try Fun()
    after
        stop_guard(Mine),
        [catch ets:delete(T) || T <- [dleam_guard_tenants, dleam_guard_last_wal]],
        case Prev of
            none -> persistent_term:erase(dleam_guard_on);
            _ -> _ = spawn_guard(Prev)
        end
    end.

%% dleam_guard:自分の台(socket)が recovery の間、接続を持ち続けない。smart shutdown は終わる
guard_does_not_hold_the_recovering_socket_test_() ->
    {timeout, 60, fun() -> with_standby(fun(#{pid := Pid, path := Path}) ->
        Conf = #{target => #{host => {local, Path}, port => 0, tcp_opts => [{send_timeout, infinity}]},
                 user => "dleam_probe", password => <<"x">>, database => "postgres", interval_ms => 20,
                 max_bytes => 1, rate => 1, burst => 1},
        with_own_guard(Conf, fun() ->
            %% 見張りが何度か読んだ後(standby と分かって接続を切り、間を置いて繋ぎ直す)
            timer:sleep(1500),
            %% 読めていた(読みの失敗で接続が閉じたのではない)。standby なので起点の LSN は無い
            #{reads := Reads, read_errors := 0, lsn := undefined} = dleam_guard:stats(),
            ?assert(Reads >= 2),
            ?assert(smart_shutdown_ends(Pid, ?SOCK_WAIT_MS))
        end)
    end) end}.

guard_conf(Path) ->
    #{target => #{host => {local, Path}, port => 0, tcp_opts => [{send_timeout, infinity}]},
      user => "dleam_probe", password => <<"x">>, database => "postgres", interval_ms => 20,
      max_bytes => 1, rate => 1, burst => 1}.

%% dleam_guard:書ける台でも socket だけの server(crash recovery の旧 primary)なら接続を持ち続けない。smart shutdown は終わる(S1-16d)
guard_does_not_hold_the_writable_socket_only_server_test_() ->
    {timeout, 60, fun() -> with_pg(crashed, fun(#{pid := Pid, path := Path}) ->
        with_own_guard(guard_conf(Path), fun() ->
            timer:sleep(1500),
            Stats = dleam_guard:stats(),
            %% 見る順:まず smart shutdown が終わるか(直す前の形はここで落ちる)、次に止める前の統計
            ?assert(smart_shutdown_ends(Pid, ?SOCK_WAIT_MS)),
            %% 読めていた。socket だけの server では配らない(起点の LSN を持たない = standby と同じ扱い)
            #{reads := Reads, read_errors := 0, lsn := undefined} = Stats,
            ?assert(Reads >= 2)
        end)
    end) end}.

%% dleam_guard:書ける台で TCP も開いているなら、今までどおり配り(起点の LSN を持つ)、接続を持ち続ける
guard_keeps_the_writable_socket_test_() ->
    {timeout, 60, fun() -> with_pg(tcp, fun(#{path := Path}) ->
        with_own_guard(guard_conf(Path), fun() ->
            timer:sleep(500),
            #{conn := C1} = sys:get_state(dleam_guard),
            timer:sleep(500),
            #{reads := Reads, read_errors := 0, lsn := Lsn} = dleam_guard:stats(),
            #{conn := C2} = sys:get_state(dleam_guard),
            ?assert(Reads >= 2),
            ?assert(is_integer(Lsn)),
            ?assert(is_pid(C1)),
            ?assertEqual(C1, C2)
        end)
    end) end}.
