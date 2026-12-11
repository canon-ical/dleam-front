%% 流れ on(dleam.wal_streams)の台で、前段の 1 要求の WAL の上限が、テナントの流れに出た WAL を数えることの試し
%% (便 dleam-ext-rollout-guard。docs/dleam-ext-rollout-guard/results.md)。
%%
%% 台の代わり:Dleam の PG の展開木(env DLEAM_TEST_STREAMS_ROOT、pg/ci/ext-smoke.sh の root と同じ形。PostGIS を含む)で、
%% 作業 dir(env DLEAM_TEST_STREAMS_WORK)に流れ on の台と流れ off の台を立て、infra/guard/dleam_guard.sql を流す。port は
%% env DLEAM_TEST_STREAMS_PORT と +1。env が無ければ何もしない(gleam test・CI の段では流れない。front/test/ci/guard-streams.sh が流す)。
%%   1. 流れ on:t1 の 16MB を超える INSERT が上限(16MB)で cancel される。同時に走る t2 の要求(CPU を使い WAL を出さない)には
%%      t1 の流れの WAL を配らず、t2 は通る
%%   2. 流れ on:PostGIS の CREATE EXTENSION(流れに 9.5MB、G に 53KB)の流れの分を数える(上限 4MB を超えて配る)。
%%      文が見張りの読みより長ければ cancel される(page cache が温まっていると 100ms ほどで終わり、間に合わない)
%%   3. 流れ on:wal_streams の口が無い間は、守りの掛かる要求を断る(admit が {error, 1})。口が戻れば通す
%%   4. 流れ off:同じ INSERT が今までどおり G で数えられて cancel される。流れの行は無い
%% 1〜3 は G だけを数える前の見張り(dleam_guard の基点の版)では落ちる(guard-streams.sh が old の段で見る)。
-module(dleam_guard_streams_test).
-include_lib("eunit/include/eunit.hrl").
-include("dleam_ctx.hrl").

-define(MB, 1048576).

streams_test_() ->
    case os:getenv("DLEAM_TEST_STREAMS_ROOT") of
        false -> [];
        "" -> [];
        Root ->
            Work = os:getenv("DLEAM_TEST_STREAMS_WORK"),
            Port = list_to_integer(os:getenv("DLEAM_TEST_STREAMS_PORT", "61895")),
            {setup,
             fun() ->
                     {ok, _} = application:ensure_all_started(epgsql),
                     #{on => start_pg(Root, Work, "on", Port, on), off => start_pg(Root, Work, "off", Port + 1, off)}
             end,
             fun(#{on := On, off := Off}) -> stop_pg(On), stop_pg(Off) end,
             fun(#{on := On, off := Off}) ->
                     [{"on: big INSERT is canceled, t2 gets none of t1's stream", {timeout, 120, fun() -> big_insert_on(On) end}},
                      {"on: CREATE EXTENSION postgis is counted past 4MB", {timeout, 120, fun() -> postgis_on(On) end}},
                      {"on: no wal_streams() -> refuse, back -> admit", {timeout, 120, fun() -> blind_on(On) end}},
                      {"off: big INSERT is canceled by G as before", {timeout, 120, fun() -> big_insert_off(Off) end}}]
             end}
    end.

%% ---------------------------------------------------------------- 試し

big_insert_on(#{port := Port} = S) ->
    psql(S, "t1", "drop table if exists big; create table big(i int, v text)"),
    with_guard(Port, 16 * ?MB, fun() ->
        %% t2:CPU を使い、WAL を出さない(select の列の SRF は tuplestore を使わない = disk に書かない)
        Parent = self(),
        spawn_link(fun() ->
            Parent ! {t2, guarded(Port, "t2", "select count(*) from (select generate_series(1, 30000000)) s")}
        end),
        timer:sleep(300),
        {R, Hit, Alloc} = guarded(Port, "t1", "insert into big select g, repeat('x', 1000) from generate_series(1, 60000) g"),
        io:format(user, "~non: t1 INSERT -> ~p, hit ~p, allotted ~p~n", [R, Hit, Alloc]),
        ?assertEqual(1, Hit),
        ?assertMatch({error, _}, R),
        ?assertEqual(<<"57014">>, element(3, element(2, R))),
        ?assert(Alloc > 16 * ?MB),
        {R2, Hit2, Alloc2} = receive {t2, X} -> X after 60000 -> error(t2_timeout) end,
        io:format(user, "on: t2 burner -> ~p, hit ~p, allotted ~p~n", [R2, Hit2, Alloc2]),
        ?assertEqual(0, Hit2),
        ?assertMatch({ok, _, _}, R2),
        %% t2 に配られたのは G の分だけ(t1 の流れの分は配らない)
        ?assert(Alloc2 < ?MB),
        #{stream_wal := SW, blind := false} = dleam_guard:stats(),
        io:format(user, "on: stream_wal ~p~n", [SW]),
        ?assert(SW > 16 * ?MB)
    end).

postgis_on(#{port := Port} = S) ->
    psql(S, "t1", "drop extension if exists postgis"),
    with_guard(Port, 4 * ?MB, fun() ->
        T0 = erlang:monotonic_time(millisecond),
        {R, Hit, Alloc} = guarded(Port, "t1", "create extension postgis"),
        Ms = erlang:monotonic_time(millisecond) - T0 - 300,
        io:format(user, "~non: CREATE EXTENSION postgis -> ~p, hit ~p, allotted ~p, ~p ms~n", [R, Hit, Alloc, Ms]),
        %% 流れの 9.5MB を数えた(G だけの見張りは 53KB ほどしか配らない)
        ?assert(Alloc > 4 * ?MB),
        %% page cache が温まっていると文は 100ms ほどで終わり、見張りの読み(50ms ごと)が cancel に間に合わない。
        %% 間に合わなかった回は数えただけ(後から配る)。間に合った回は cancel で取引が巻き戻る
        case Hit of
            1 ->
                ?assertEqual(<<"57014">>, element(3, element(2, R))),
                ?assertEqual("0", psql(S, "t1", "select count(*) from pg_extension where extname = 'postgis'"));
            0 ->
                ?assertMatch({ok, _, _}, R)
        end
    end).

blind_on(#{port := Port} = S) ->
    with_guard(Port, 16 * ?MB, fun() ->
        ?assertEqual({ok, nil}, dleam_guard:admit(<<"t1">>)),
        psql(S, "postgres", "alter function dleam_guard.wal_streams() rename to wal_streams_gone"),
        try
            ?assert(until(fun() -> dleam_guard:admit(<<"t1">>) =:= {error, 1} end, 5000)),
            io:format(user, "~non: without wal_streams(): admit -> ~p, stats blind ~p~n",
                      [dleam_guard:admit(<<"t1">>), maps:get(blind, dleam_guard:stats())])
        after
            psql(S, "postgres", "alter function dleam_guard.wal_streams_gone() rename to wal_streams")
        end,
        ?assert(until(fun() -> dleam_guard:admit(<<"t1">>) =:= {ok, nil} end, 5000)),
        io:format(user, "on: wal_streams() back: admit -> ~p~n", [dleam_guard:admit(<<"t1">>)])
    end).

big_insert_off(#{port := Port} = S) ->
    psql(S, "t1", "drop table if exists big; create table big(i int, v text)"),
    with_guard(Port, 16 * ?MB, fun() ->
        {R, Hit, Alloc} = guarded(Port, "t1", "insert into big select g, repeat('x', 1000) from generate_series(1, 60000) g"),
        io:format(user, "~noff: t1 INSERT -> ~p, hit ~p, allotted ~p~n", [R, Hit, Alloc]),
        ?assertEqual(1, Hit),
        ?assertEqual(<<"57014">>, element(3, element(2, R))),
        %% 流れの行は無い(前の見張りの版は stats にこの鍵を持たない)
        Stats = dleam_guard:stats(),
        io:format(user, "off: streams ~p, stream_wal ~p, blind ~p~n",
                  [maps:get(streams, Stats, none), maps:get(stream_wal, Stats, none), maps:get(blind, Stats, none)]),
        ?assertEqual(#{}, maps:get(streams, Stats, #{})),
        ?assertEqual(0, maps:get(stream_wal, Stats, 0)),
        ?assertEqual(false, maps:get(blind, Stats, false))
    end).

%% ---------------------------------------------------------------- 道具

%% Db の接続で Sql を流す間、見張りに watch させる(dleam_exec と同じ順:phase running → watch → 文 → done → unwatch)。
%% {結果, S_WAL_HIT, 配った byte}
guarded(Port, Db, Sql) ->
    {ok, C} = epgsql:connect("127.0.0.1", "postgres", "", #{port => Port, database => Db, timeout => 5000}),
    {ok, _, [{PidB}]} = epgsql:squery(C, "select pg_backend_pid()"),
    Pid = binary_to_integer(PidB),
    Ctx = atomics:new(?S_COUNT, []),
    put(dleam_phase, Ctx),
    atomics:put(Ctx, ?S_PHASE, 1),
    ok = dleam_guard:watch(Pid, C, list_to_binary(Db)),
    R = epgsql:squery(C, Sql),
    atomics:exchange(Ctx, ?S_PHASE, 3),
    ok = dleam_guard:unwatch(Pid, list_to_binary(Db), undefined),
    %% 最後の分を配らせる
    timer:sleep(300),
    catch epgsql:close(C),
    {R, atomics:get(Ctx, ?S_WAL_HIT), max(0, atomics:get(Ctx, ?S_WAL_ALLOC) - 1)}.

with_guard(Port, Max, Fun) ->
    case whereis(dleam_guard) of
        undefined -> ok;
        G0 -> catch gen_server:stop(G0), timer:sleep(50)
    end,
    [catch ets:delete(T) || T <- [dleam_guard_tenants, dleam_guard_last_wal]],
    Parent = self(), Ref = make_ref(),
    Owner = spawn(fun() ->
        {ok, G} = dleam_guard:start(#{target => #{host => "127.0.0.1", port => Port}, user => "dleam_probe",
                                      password => <<"x">>, database => "postgres", interval_ms => 50,
                                      max_bytes => Max, rate => 0, burst => 0}),
        Parent ! {Ref, G},
        receive stop -> ok end
    end),
    G = receive {Ref, X} -> X after 5000 -> error(guard_not_started) end,
    try
        %% 起点の LSN を持つまで(読めている)
        ?assert(until(fun() -> is_integer(maps:get(lsn, dleam_guard:stats())) end, 5000)),
        Fun()
    after
        catch gen_server:stop(G),
        exit(Owner, kill),
        timer:sleep(50),
        [catch ets:delete(T) || T <- [dleam_guard_tenants, dleam_guard_last_wal]],
        persistent_term:erase(dleam_guard_on)
    end.

until(F, Ms) when Ms =< 0 -> F();
until(F, Ms) ->
    case F() of
        true -> true;
        false -> timer:sleep(50), until(F, Ms - 50)
    end.

sh(Cmd) -> string:trim(os:cmd(Cmd)).

env(Root) ->
    "LD_LIBRARY_PATH=" ++ Root ++ "/usr/lib/x86_64-linux-gnu PROJ_DATA=" ++ Root ++ "/usr/share/proj ".

psql(#{root := Root, bin := Bin, sock := Sock, port := Port}, Db, Sql) ->
    sh(env(Root) ++ Bin ++ "/psql -X -At -v ON_ERROR_STOP=1 -h " ++ Sock ++ " -p " ++ integer_to_list(Port)
       ++ " -U postgres -d " ++ Db ++ " -c \"" ++ Sql ++ "\" 2>&1").

start_pg(Root, Work, Name, Port, Streams) ->
    Bin = Root ++ "/usr/lib/postgresql/18/bin",
    Dir = filename:join(Work, Name),
    Data = Dir ++ "/data", Sock = Dir ++ "/sock",
    ok = filelib:ensure_dir(Sock ++ "/x"),
    "0" = sh(env(Root) ++ Bin ++ "/initdb -D " ++ Data ++ " -U postgres -E UTF8 --locale=C.UTF-8 --auth=trust > "
             ++ Dir ++ "/initdb.log 2>&1; echo $?"),
    ok = file:write_file(Data ++ "/postgresql.conf",
                         ["\nport = ", integer_to_list(Port), "\nlisten_addresses = '127.0.0.1'\n",
                          "unix_socket_directories = '", Sock, "'\nfsync = off\nwal_level = replica\n",
                          "max_wal_size = '1GB'\nlc_messages = 'C'\ndleam.wal_streams = ", atom_to_list(Streams), "\n"],
                         [append]),
    "0" = sh(env(Root) ++ Bin ++ "/pg_ctl -D " ++ Data ++ " -l " ++ Dir ++ "/log -w start >/dev/null 2>&1; echo $?"),
    S = #{root => Root, bin => Bin, sock => Sock, port => Port, data => Data, dir => Dir},
    %% front/build/dev/erlang/dleam_front から 4 つ上が front、その上が repo
    GuardSql = filename:join([code:lib_dir(dleam_front), "..", "..", "..", "..", "..", "infra", "guard", "dleam_guard.sql"]),
    psql(S, "postgres", "create role dleam_probe login"),
    _ = sh(env(Root) ++ Bin ++ "/psql -X -q -v ON_ERROR_STOP=1 -h " ++ Sock ++ " -p " ++ integer_to_list(Port)
           ++ " -U postgres -d postgres -f " ++ GuardSql ++ " 2>&1"),
    psql(S, "postgres", "create database t1"),
    psql(S, "postgres", "create database t2"),
    Rows = psql(S, "postgres", "select stream, datname from dleam_guard.wal_streams() order by stream"),
    io:format(user, "~n~s: wal_streams() =~n~s~n", [Name, Rows]),
    S.

stop_pg(#{root := Root, bin := Bin, data := Data}) ->
    _ = sh(env(Root) ++ Bin ++ "/pg_ctl -D " ++ Data ++ " -m immediate -w stop >/dev/null 2>&1"),
    ok.
