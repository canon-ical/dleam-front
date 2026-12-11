%% DDL は文の種類で接続を選ぶ ── /sql の前段の試し(便 D2a、契約 2026-12-04_01 r3、設計 39 `ddl-route.v0.md` の (9)「D2a の試験」2〜9)。
%%
%% 核の代わり:素の PG の台(DLEAM_TEST_PG_BIN、既定 /usr/lib/postgresql/18/bin。無ければ飛ばす)に、核の印を返す口を置く。
%% - 「接続違い」(E2、25001、設計 39 の (3) の文言):event trigger `ddl_command_start` が、startup の `_dleam.lane` が `ddl` でない接続の
%%   DDL(DO・関数の中の DDL も)を実行の前に断る。核が DML の接続の DDL を断る形の写し(`dleam.lane` の代わりに `_dleam.lane` の startup の項を読む)
%% - 1 文の上限・53000・「DDL の接続の E2」の文言:`dleam_stub.fail(code, message)`(呼んだ回数は `dleam_stub.calls` で数える)
%% 台の DDL は取引ごとに IF 無しの新しい名で打つので、後始末を持たない。時間は状態で作る:DDL の持ち手は別の接続の ACCESS EXCLUSIVE のロックで止め、
%% pg_stat_activity の wait_event が Lock になったのを見てから次へ進む(合否に数と sleep を使わない)。
%% 核の実物の文言・上限との照らしは D3(核の台)。壊した build で落ちることは test/ci/ddl-route-mutants.sh。
-module(dleam_ddl_route_test).
-include_lib("eunit/include/eunit.hrl").
-include("dleam_ctx.hrl").

-define(A, <<"d2a_a">>).
-define(B, <<"d2a_b">>).
-define(DDL_ROLE, <<"dleam_ddl_d2a_a">>).

%% 核の文言(設計 39 の (3)・(4)・(2)・(3))
-define(E2_MESSAGE, "DDL cannot join a transaction that started on the data connection").
-define(LANE_BUSY_MESSAGE, "the cluster's DDL lane is busy").
-define(WAL_MESSAGE, "statement WAL size exceeds \"dleam.statement_wal_limit\" (4000000 bytes)").
-define(CPU_MESSAGE, "canceling statement due to statement CPU time limit").

%% ---------------------------------------------------------------- Postgres と環境

pg_bin() ->
    Bin = case os:getenv("DLEAM_TEST_PG_BIN") of false -> "/usr/lib/postgresql/18/bin"; B -> B end,
    case filelib:is_file(Bin ++ "/postgres") of true -> {ok, Bin}; false -> none end.

sh(Cmd) -> string:trim(os:cmd(Cmd)).

stub_sql() ->
    "create schema dleam_stub;"
    "create sequence dleam_stub.calls;"
    "create function dleam_stub.e2() returns event_trigger language plpgsql as $f$ begin "
    "if coalesce(current_setting('_dleam.lane', true), '') <> 'ddl' then "
    "raise exception using errcode = '25001', message = '" ?E2_MESSAGE "', "
    "detail = format('This transaction ran data statements before %s, and their results could not be repeated on the DDL connection.', tg_tag), "
    "hint = 'Retry the transaction, or put the DDL statement before the data statements.'; "
    "end if; end $f$;"
    "create function dleam_stub.fail(code text, msg text) returns void language plpgsql as $f$ begin "
    "perform nextval('dleam_stub.calls'); raise exception using errcode = code, message = msg; end $f$;"
    "create table dleam_stub.limited(x int);"
    "create function dleam_stub.limit_wal() returns trigger language plpgsql as $f$ begin "
    "perform nextval('dleam_stub.calls'); raise exception using errcode = '53400', message = '" ?WAL_MESSAGE "'; end $f$;"
    "create function dleam_stub.limit_cpu() returns trigger language plpgsql as $f$ begin "
    "perform nextval('dleam_stub.calls'); raise exception using errcode = '57014', message = '" ?CPU_MESSAGE "'; end $f$;"
    "create table dleam_stub.limited_cpu(x int);"
    "create trigger t before insert on dleam_stub.limited for each row execute function dleam_stub.limit_wal();"
    "create trigger t before insert on dleam_stub.limited_cpu for each row execute function dleam_stub.limit_cpu();"
    "create event trigger dleam_stub_e2 on ddl_command_start execute function dleam_stub.e2();".

start_pg(Bin) ->
    Dir = sh("mktemp -d /tmp/dleam-d2a-route.XXXXXX"),
    Sock = Dir ++ "/sock",
    Data = Dir ++ "/data",
    Port = 61800 + 2 * rand:uniform(150),
    ok = filelib:ensure_dir(Sock ++ "/x"),
    _ = sh(Bin ++ "/initdb -D " ++ Data ++ " -U postgres --auth=trust >/dev/null 2>&1"),
    %% 書ける primary(TCP も開ける。dleam_exec:writable_query/0)
    Opts = "-p " ++ integer_to_list(Port) ++ " -c listen_addresses='127.0.0.1' -c unix_socket_directories=" ++ Sock
        ++ " -c fsync=off -c lc_messages=C -c max_connections=60",
    _ = sh(Bin ++ "/pg_ctl -D " ++ Data ++ " -l " ++ Dir ++ "/log -w -o \"" ++ Opts ++ "\" start >/dev/null 2>&1"),
    Psql = fun(Db, Sql) ->
                   File = Dir ++ "/q.sql",
                   ok = file:write_file(File, Sql),
                   %% 台の後始末・読みの psql は DDL の接続の印を付ける(event trigger の E2 を受けない)
                   sh("PGOPTIONS='-c _dleam.lane=ddl' " ++ Bin ++ "/psql -X -At -v ON_ERROR_STOP=1 -h " ++ Sock ++ " -p "
                      ++ integer_to_list(Port) ++ " -U postgres -d " ++ Db ++ " -f " ++ File ++ " 2>&1")
           end,
    ?assertEqual("f", Psql("postgres", "select pg_is_in_recovery()")),
    _ = Psql("postgres", "create database d2a_a; create database d2a_b;"
                         "create role dleam_ddl_d2a_a login superuser;"),
    _ = Psql("d2a_a", stub_sql()),
    _ = Psql("d2a_b", stub_sql()),
    %% 前段の「書ける primary」の確かめは同期の受け手の名が空でないことを見て、COMMIT は同期の受け手を待つ(synchronous_commit = on)。
    %% 本物の同期の standby を 1 つ置く(pg_basebackup の物理の複製。接続は受けない)。名は d2a_standby
    SData = Dir ++ "/standby", SSock = Dir ++ "/ssock", SPort = Port + 1,
    ok = filelib:ensure_dir(SSock ++ "/x"),
    _ = sh(Bin ++ "/pg_basebackup -h " ++ Sock ++ " -p " ++ integer_to_list(Port) ++ " -U postgres -D " ++ SData ++ " -R -X stream --checkpoint=fast >/dev/null 2>&1"),
    _ = sh("sed -i \"s/^primary_conninfo = '/primary_conninfo = 'application_name=d2a_standby /\" " ++ SData ++ "/postgresql.auto.conf"),
    SOpts = "-p " ++ integer_to_list(SPort) ++ " -c listen_addresses='' -c unix_socket_directories=" ++ SSock ++ " -c fsync=off",
    _ = sh(Bin ++ "/pg_ctl -D " ++ SData ++ " -l " ++ Dir ++ "/slog -w -o \"" ++ SOpts ++ "\" start >/dev/null 2>&1"),
    _ = Psql("postgres", "alter system set synchronous_standby_names = 'd2a_standby'; select pg_reload_conf();"),
    ?assert(wait_until_true(fun() -> Psql("postgres", "select sync_state from pg_stat_replication where application_name = 'd2a_standby'") =:= "sync" end, 400)),
    #{dir => Dir, data => Data, sdata => SData, bin => Bin, psql => Psql, port => Port, sock => Sock,
      path => Sock ++ "/.s.PGSQL." ++ integer_to_list(Port)}.

stop_pg(#{dir := Dir, data := Data, sdata := SData, bin := Bin}) ->
    _ = sh(Bin ++ "/pg_ctl -D " ++ SData ++ " -m immediate stop >/dev/null 2>&1"),
    _ = sh(Bin ++ "/pg_ctl -D " ++ Data ++ " -m immediate stop >/dev/null 2>&1"),
    _ = sh("rm -rf " ++ Dir),
    ok.

%% 台(Postgres)と前段の部品を立てる(module で 1 回)。部品の値は cleanup で戻す。Env = #{pg => Pg, saved => ...}
setup_env(Bin) ->
    {ok, _} = application:ensure_all_started(epgsql),
    Pg = start_pg(Bin),
    Trap = process_flag(trap_exit, true),
    Saved = #{target => persistent_term:get(dleam_pg_target, undefined),
              pool_conf => persistent_term:get(dleam_pool_conf, undefined),
              ddl => persistent_term:get(dleam_ddl_conf, undefined),
              ws => persistent_term:get(dleam_ws_conf, undefined),
              engine => dleam_engine:get(), guard => persistent_term:get(dleam_guard_on, undefined), trap => Trap},
    Target = #{host => {local, maps:get(path, Pg)}, port => 0},
    PoolConf = #{size => 2, wait_ms => 2000, idle_ms => 600000, auth_ttl_ms => 600000, max_age_ms => 600000},
    Started = case whereis(dleam_pool_registry) of
                  undefined -> {ok, _} = dleam_pool:start_registry(PoolConf), true;
                  _ -> persistent_term:put(dleam_pool_conf, PoolConf), false
              end,
    persistent_term:put(dleam_pg_target, Target),
    %% DDL の接続の startup は dleam_ffi が組むのと同じ形(application_name の後ろに項を足す。`_dleam.lane=ddl` は dleam_ddl:lane_startup/0)
    DdlTarget = Target#{application_name => ["dleam-front", 0, "statement_timeout", 0, "85000"] ++ dleam_ddl:lane_startup()},
    ok = dleam_ddl:start(#{role_prefix => <<"dleam_ddl_">>, deadline_ms => 90000, base_deadline_ms => 11000,
                           statement_timeout_ms => 85000, concurrency => 1, ddl_target => DdlTarget}),
    %% DDL の接続の枠の待ち(session_wait_ms)は、持ち手が居る間の待ち切れ(busy)を短く作るためだけの値(合否は busy かどうかで見る)
    persistent_term:put(dleam_ws_conf, #{session_wait_ms => 300, repl_sessions => 2}),
    {ok, _} = dleam_third:start(),
    dleam_engine:set(pg),
    %% 前段の WAL の守り(dleam_guard。速さの枠の 503)は、この試しの関心の外:他の試しが入れた状態を外す(終わりに戻す)
    persistent_term:erase(dleam_guard_on),
    Pg#{saved => Saved#{started => Started}}.

cleanup_env(#{saved := #{trap := Trap, started := Started} = Saved} = Pg) ->
    dleam_pool:flush_all(),
    [catch gen_server:stop(Pid) || {{D, _}, Pid} <- ets:tab2list(dleam_pools), D =:= ?A orelse D =:= ?B],
    stop_pg(Pg), process_flag(trap_exit, Trap),
    dleam_engine:set(maps:get(engine, Saved)),
    restore(dleam_guard_on, maps:get(guard, Saved)),
    restore(dleam_pg_target, maps:get(target, Saved)), restore(dleam_ddl_conf, maps:get(ddl, Saved)),
    restore(dleam_ws_conf, maps:get(ws, Saved)),
    case Started of
        true -> catch gen_server:stop(dleam_pool_registry), persistent_term:erase(dleam_pool_conf);
        false -> restore(dleam_pool_conf, maps:get(pool_conf, Saved))
    end,
    ok.

restore(Key, undefined) -> persistent_term:erase(Key), ok;
restore(Key, Value) -> persistent_term:put(Key, Value), ok.

%% 試しの一覧(順に流す。名は壊しの台本の狙い。名の字は [a-z0-9_] だけ)
cases() ->
    [{ddl_and_dml_pass_in_both_orders, fun ddl_and_dml_pass_in_both_orders/1},
     {limits_on_dml_in_a_ddl_transaction_are_not_rerun, fun limits_on_dml_in_a_ddl_transaction_are_not_rerun/1},
     {lane_is_chosen_by_the_statement_kind, fun lane_is_chosen_by_the_statement_kind/1},
     {ddl_does_not_take_the_dml_slots, fun ddl_does_not_take_the_dml_slots/1},
     {e2_reruns_the_whole_request_on_the_ddl_connection, fun e2_reruns_the_whole_request_on_the_ddl_connection/1},
     {rerun_is_in_flight_until_its_end, fun rerun_is_in_flight_until_its_end/1},
     {a_second_e2_is_a_400_not_a_third_run, fun a_second_e2_is_a_400_not_a_third_run/1},
     {other_errors_are_not_rerun, fun other_errors_are_not_rerun/1},
     {one_ddl_connection_per_tenant, fun one_ddl_connection_per_tenant/1},
     {ddl_connection_is_separate_from_the_exit_slots, fun ddl_connection_is_separate_from_the_exit_slots/1},
     {ddl_role_is_ordinary_on_a_core_engine, fun ddl_role_is_ordinary_on_a_core_engine/1}].

route_test_() ->
    case pg_bin() of
        none -> ?debugMsg("PG の bin が無いので飛ばす(DLEAM_TEST_PG_BIN)"), [];
        {ok, Bin} ->
            {setup, fun() -> setup_env(Bin) end, fun cleanup_env/1,
             fun(Env) -> {inorder, [{timeout, 120, {atom_to_list(Name), fun() -> Fun(Env) end}} || {Name, Fun} <- cases()]} end}
    end.

%% ---------------------------------------------------------------- 要求を流す

stmts(List) -> [{iolist_to_binary(S), []} || S <- List].
begin_tx() -> {some, <<"BEGIN">>}.

%% -> {Result, Lane}(Lane は meter の S_LANE を読んだ値:dml | ddl | none)
run(Db, Sqls, Begin) -> run(Db, <<"postgres">>, Sqls, Begin).

run(Db, Role, Sqls, Begin) ->
    {Result, Lane, _Ctx} = run_ctx(Db, Role, Sqls, Begin, atomics:new(?S_COUNT, [])),
    {Result, Lane}.

%% 要求ごとの atomics(Ctx)を呼び手が渡す形(流し直しの数えを見る試し)。-> {Result, Lane, Ctx}
run_ctx(Db, Role, Sqls, Begin, Ctx) ->
    put(dleam_phase, Ctx),
    Result = try dleam_exec:execute(Db, Role, <<"x">>, stmts(Sqls), Begin) after erase(dleam_phase) end,
    {Result, case atomics:get(Ctx, ?S_LANE) of 1 -> dml; 2 -> ddl; _ -> none end, Ctx}.

%% 別のプロセスで流す(結果は {run, Tag, {Result, Lane}} で届く)
spawn_run(Db, Sqls, Begin) ->
    Self = self(), Tag = make_ref(),
    Pid = spawn_link(fun() -> Self ! {run, Tag, run(Db, Sqls, Begin)} end),
    put(d2a_runs, [Tag | runs()]),
    {Tag, Pid}.

await_run({Tag, _Pid}) ->
    put(d2a_runs, lists:delete(Tag, runs())),
    receive {run, Tag, R} -> R after 20000 -> error(run_timeout) end.

runs() -> case get(d2a_runs) of undefined -> []; L -> L end.

%% 試しの後始末(落ちた時も):止めた持ち手を放した後に、まだ受けていない要求の終わりを受ける。止めたままの要求が DDL の接続の枠・
%% DML の池・lock を持ち越すと、後の試しが壊しと関わりなく落ちる(壊しの判定「狙いの外の FAIL が 0」が崩れる)
drain_runs() ->
    _ = [receive {run, Tag, _} -> ok after 20000 -> ok end || Tag <- runs()],
    erase(d2a_runs),
    ok.

%% 流している途中:database Db のロック待ちの backend のうち、Pattern の文を流している物の数(状態を見る)
lock_waiters(#{psql := Psql}, Db, Pattern) ->
    list_to_integer(Psql("postgres", "select count(*) from pg_stat_activity where datname = '" ++ binary_to_list(Db)
                                     ++ "' and wait_event_type = 'Lock' and query like '" ++ Pattern ++ "%';")).

lock_waiting(Pg, Db, Pattern) -> lock_waiters(Pg, Db, Pattern) =:= 1.

wait_until_true(F, N) ->
    case F() of
        true -> true;
        false when N > 0 -> receive after 25 -> ok end, wait_until_true(F, N - 1);
        false -> false
    end.

wait_until(F) -> wait_until(F, 400).
wait_until(F, N) ->
    case F() of
        true -> ok;
        false when N > 0 -> receive after 25 -> ok end, wait_until(F, N - 1);
        false -> error(wait_until_timeout)
    end.

%% 別の接続で表に ACCESS EXCLUSIVE のロックを取って取引を開いたままにする(DDL の持ち手を止める)。返り値は解く関数
lock_table(#{path := Path, psql := Psql}, Db, Table) ->
    _ = Psql(binary_to_list(Db), "create table " ++ Table ++ "(x int);"),
    {ok, C} = epgsql:connect({local, Path}, "postgres", "x", #{database => binary_to_list(Db), port => 0}),
    {ok, [], []} = epgsql:squery(C, "BEGIN"),
    {ok, [], []} = epgsql:squery(C, "LOCK TABLE " ++ Table ++ " IN ACCESS EXCLUSIVE MODE"),
    fun() -> {ok, [], []} = epgsql:squery(C, "ROLLBACK"), epgsql:close(C), ok end.

uniq(Prefix) -> Prefix ++ integer_to_list(erlang:unique_integer([positive])).

count(#{psql := Psql}, Db, Sql) -> list_to_integer(Psql(binary_to_list(Db), Sql)).

pg_code({error, {postgres, Pg}}) -> element(3, Pg);
pg_code(_) -> none.

%% 流した要求の応答(Gleam の `postgres_verdict`)の分類
verdict(Pg) -> dleam@server:postgres_verdict(Pg).

%% ---------------------------------------------------------------- 2 DDL の取引の中の DML が通る(両方の順)

%% [CREATE TABLE, INSERT] と [INSERT, CREATE TABLE] は、どちらも DDL の接続(lane = ddl)で 200、両方の書きが在る
ddl_and_dml_pass_in_both_orders(Pg) ->
        T1 = uniq("d2a_o1_"), T2 = uniq("d2a_o2_"), T3 = uniq("d2a_o3_"),
        %% DDL 先
        {R1, L1} = run(?A, ["create table " ++ T1 ++ "(x int)", "insert into " ++ T1 ++ " values (1)"], begin_tx()),
        ?assertMatch({ok, _}, R1),
        ?assertEqual(ddl, L1),
        ?assertEqual(1, count(Pg, ?A, "select count(*) from " ++ T1 ++ ";")),
        %% DML 先(DDL は後ろ。前段は並びを見ずに DDL の接続を選ぶ ── 取引の頭から DDL の接続なので E2 は出ない)
        _ = (maps:get(psql, Pg))("d2a_a", "create table " ++ T2 ++ "(x int);"),
        {R2, L2} = run(?A, ["insert into " ++ T2 ++ " values (1)", "create table " ++ T3 ++ "(x int)"], begin_tx()),
        ?assertMatch({ok, _}, R2),
        ?assertEqual(ddl, L2),
        ?assertEqual(1, count(Pg, ?A, "select count(*) from " ++ T2 ++ ";")),
        ?assertEqual(0, count(Pg, ?A, "select count(*) from " ++ T3 ++ ";")),
        %% 1 文ずつ(取引でない 1 要求)の DDL も DDL の接続
        {R3, L3} = run(?A, ["create table " ++ uniq("d2a_o4_") ++ "(x int)"], none),
        ?assertMatch({ok, _}, R3),
        ?assertEqual(ddl, L3).

%% DDL の取引の中の DML に核の 1 文の上限の誤りが来れば、どちらの順でも 400 で上限の分類(流し直さない、ddl_after_data でない)
limits_on_dml_in_a_ddl_transaction_are_not_rerun(Pg) ->
        Calls = fun() -> count(Pg, ?A, "select case when is_called then last_value else 0 end from dleam_stub.calls;") end,
        C0 = Calls(),
        %% DDL 先・DML(WAL の上限)
        {R1, L1} = run(?A, ["create table " ++ uniq("d2a_l1_") ++ "(x int)", "insert into dleam_stub.limited values (1)"], begin_tx()),
        ?assertEqual(<<"53400">>, pg_code(R1)),
        ?assertEqual(ddl, L1),
        {error, {postgres, E1}} = R1,
        ?assertEqual({verdict, <<"limit">>, <<"53400">>, <<"statement_wal">>, []}, verdict(E1)),
        %% DML 先・DDL 後(CPU の上限が DML に来る)
        {R2, L2} = run(?A, ["insert into dleam_stub.limited_cpu values (1)", "create table " ++ uniq("d2a_l2_") ++ "(x int)"], begin_tx()),
        ?assertEqual(<<"57014">>, pg_code(R2)),
        ?assertEqual(ddl, L2),
        {error, {postgres, E2}} = R2,
        ?assertEqual({verdict, <<"limit">>, <<"57014">>, <<"statement_cpu">>, []}, verdict(E2)),
        %% DML だけ(DML の池)にも同じ上限:流し直さない
        {R3, L3} = run(?A, ["insert into dleam_stub.limited values (1)"], none),
        ?assertEqual(<<"53400">>, pg_code(R3)),
        ?assertEqual(dml, L3),
        %% 3 つの要求で、上限の誤りは各 1 回だけ起きた(流し直していない)
        ?assertEqual(C0 + 3, Calls()).

%% ---------------------------------------------------------------- 3 DDL の接続へ

%% DDL を含む要求は DDL の接続(startup の `_dleam.lane=ddl`)、含まない要求は DML の池(印が無い)
lane_is_chosen_by_the_statement_kind(_Pg) ->
        Mark = "select current_setting('_dleam.lane', true)",
        {R1, L1} = run(?A, ["create table " ++ uniq("d2a_k1_") ++ "(x int)", Mark], begin_tx()),
        ?assertEqual(ddl, L1),
        ?assertEqual({ok, ddl_mark}, mark(R1, <<"ddl">>)),
        {R2, L2} = run(?A, ["select 1", Mark], begin_tx()),
        ?assertEqual(dml, L2),
        {ok, [_, {statement_result, _, [[Value]], _}]} = R2,
        ?assertEqual(none, Value),
        {R3, L3} = run(?A, ["select 1"], none),
        ?assertMatch({ok, _}, R3),
        ?assertEqual(dml, L3),
        %% DDL の接続は遊ばせず返したら閉じる:次の DML の要求は DML の池の接続
        {R4, L4} = run(?A, ["select 2"], none),
        ?assertMatch({ok, _}, R4),
        ?assertEqual(dml, L4).

mark({ok, [_, {statement_result, _, [[{some, V}]], _}]}, V) -> {ok, ddl_mark};
mark(Other, _) -> {unexpected, Other}.

%% ---------------------------------------------------------------- 4 DML の 2 本を食わない

%% 同じテナントの DDL の取引を止めたまま、DML の要求 2 本が同時に在る(2 本とも接続を持って流れている)状態を作れ、両方が通る(503 busy でない)。
%% DML 2 本は、別の接続が排他で持つ advisory lock の共有を待つ(待っている間も 2 本の接続を持つ)ので、DDL が DML の 2 本の枠を 1 つでも借りていれば
%% 2 本目の DML は接続を取れず、2 本が lock を待つ状態に届かない
ddl_does_not_take_the_dml_slots(Pg) ->
    Table = uniq("d2a_s4_"),
    Release = lock_table(Pg, ?A, Table),
    {ok, Locker} = epgsql:connect({local, maps:get(path, Pg)}, "postgres", "x", #{database => binary_to_list(?A), port => 0}),
    try
        Held = spawn_run(?A, ["alter table " ++ Table ++ " add column c int"], none),
        ok = wait_until(fun() -> lock_waiting(Pg, ?A, "alter table " ++ Table) end),
        {ok, _, _} = epgsql:squery(Locker, "select pg_advisory_lock(7777)"),
        Wait = "select pg_advisory_xact_lock_shared(7777)",
        D1 = spawn_run(?A, [Wait], none),
        D2 = spawn_run(?A, [Wait], none),
        ok = wait_until(fun() -> lock_waiters(Pg, ?A, Wait) =:= 2 end, 300),
        %% DDL の持ち手もまだ止まっている(DML の 2 本と並んで在る)
        ?assert(lock_waiting(Pg, ?A, "alter table " ++ Table)),
        {ok, _, _} = epgsql:squery(Locker, "select pg_advisory_unlock(7777)"),
        {R1, L1} = await_run(D1),
        {R2, L2} = await_run(D2),
        ?assertMatch({ok, _}, R1),
        ?assertMatch({ok, _}, R2),
        ?assertEqual(dml, L1), ?assertEqual(dml, L2),
        ok = Release(),
        {RH, LH} = await_run(Held),
        ?assertMatch({ok, _}, RH),
        ?assertEqual(ddl, LH)
    after
        %% 落ちた時も lock を放し、止めた要求の終わりを受ける(drain_runs/0)
        _ = (catch epgsql:squery(Locker, "select pg_advisory_unlock_all()")),
        _ = (catch epgsql:close(Locker)),
        _ = (catch Release()),
        drain_runs()
    end.

%% ---------------------------------------------------------------- 5 流し直し

%% DML の接続に来た DDL(前段が頭の語で見落とした DO の中の CREATE TYPE)を核が E2 で断る:要求を丸ごと 1 度だけ DDL の接続で流し直して 200。
%% b の行は 1 つ(二重に入らない)
e2_reruns_the_whole_request_on_the_ddl_connection(Pg) ->
        Tab = uniq("d2a_r5_"), Ty = uniq("d2a_ty_"),
        _ = (maps:get(psql, Pg))("d2a_a", "create table " ++ Tab ++ "(x int);"),
        {R, L, Ctx} = run_ctx(?A, <<"postgres">>, ["insert into " ++ Tab ++ " values (1)",
                                                    "do $$ begin create type " ++ Ty ++ " as enum ('a'); end $$"], begin_tx(),
                              atomics:new(?S_COUNT, [])),
        ?assertMatch({ok, _}, R),
        ?assertEqual(ddl, L),
        ?assertEqual(1, count(Pg, ?A, "select count(*) from " ++ Tab ++ ";")),
        ?assertEqual(1, count(Pg, ?A, "select count(*) from pg_type where typname = '" ++ Ty ++ "';")),
        %% 記録は流し直しの側の 1 行:返事まで届いた文の数は要求の文の数(1 度目の DML の接続で済んだ INSERT を足し込まない)
        ?assertEqual(2, atomics:get(Ctx, ?S_STMTS_DONE)).

%% 流し直しの文を送った後は「走っている」(dleam_pg_text:in_flight/1)。1 度目の終わりの印(S_END)が残っていると、締め切り・heap の
%% kill の時にプールが終わりを待たずに接続を閉じる(便 SW2)。流し直しの最後の文を advisory lock で止め、待ちに入ったのを見てから印を見る。
%% 見た値は lock を放して要求の終わりを受けてから照らす(落ちた時に lock と DDL の接続の枠を後の試しへ残さない)
rerun_is_in_flight_until_its_end(Pg) ->
        Tab = uniq("d2a_r5b_"), Ty = uniq("d2a_tyb_"),
        _ = (maps:get(psql, Pg))("d2a_a", "create table " ++ Tab ++ "(x int);"),
        {ok, Locker} = epgsql:connect({local, maps:get(path, Pg)}, "postgres", "x", #{database => binary_to_list(?A), port => 0}),
        {ok, _, _} = epgsql:squery(Locker, "select pg_advisory_lock(5151)"),
        Wait = "select pg_advisory_xact_lock(5151)",
        Ctx = atomics:new(?S_COUNT, []),
        Self = self(), Tag = make_ref(),
        _ = spawn_link(fun() ->
                               Self ! {run, Tag, run_ctx(?A, <<"postgres">>,
                                                         ["insert into " ++ Tab ++ " values (1)",
                                                          "do $$ begin create type " ++ Ty ++ " as enum ('a'); end $$",
                                                          Wait], begin_tx(), Ctx)}
                       end),
        %% 1 度目(DML の接続)は DO の E2 で止まり、lock の文まで届かない。待ちに入ったのは流し直し(DDL の接続)の lock の文
        Seen = try
                   ok = wait_until(fun() -> lock_waiting(Pg, ?A, Wait) end),
                   {lane, atomics:get(Ctx, ?S_LANE), in_flight, dleam_pg_text:in_flight(Ctx)}
               catch Class:Reason -> {Class, Reason}
               end,
        {ok, _, _} = epgsql:squery(Locker, "select pg_advisory_unlock(5151)"),
        epgsql:close(Locker),
        {R, L, _} = receive {run, Tag, Got} -> Got after 20000 -> error(run_timeout) end,
        ?assertEqual({lane, 2, in_flight, true}, Seen),
        ?assertMatch({ok, _}, R),
        ?assertEqual(ddl, L),
        ?assertEqual(1, count(Pg, ?A, "select count(*) from " ++ Tab ++ ";")).

%% 流し直しは 1 度だけ:DDL の接続でも E2 が来たら、核の誤りのまま返す(400・ddl_after_data)。DO は 2 度走る(DML の接続で 1 度・DDL の接続で 1 度)
a_second_e2_is_a_400_not_a_third_run(Pg) ->
        Calls = fun() -> count(Pg, ?A, "select case when is_called then last_value else 0 end from dleam_stub.calls;") end,
        C0 = Calls(),
        %% DML の接続の DO は CREATE TYPE の E2 でなく、DO の中の stub が E2 の文言を返す(DDL の接続でも同じに来る形)
        Sql = "do $$ begin perform dleam_stub.fail('25001', '" ?E2_MESSAGE "'); end $$",
        {R, L} = run(?A, [Sql], none),
        ?assertEqual(<<"25001">>, pg_code(R)),
        ?assertEqual(ddl, L),
        {error, {postgres, E}} = R,
        ?assertEqual({verdict, <<"limit">>, <<"25001">>, <<"ddl_after_data">>, []}, verdict(E)),
        ?assertEqual(C0 + 2, Calls()).

%% DML の接続で E2 でない誤りは流し直さない(1 度だけ走る)
other_errors_are_not_rerun(Pg) ->
        Calls = fun() -> count(Pg, ?A, "select case when is_called then last_value else 0 end from dleam_stub.calls;") end,
        C0 = Calls(),
        {R, L} = run(?A, ["do $$ begin perform dleam_stub.fail('22012', 'x'); end $$"], none),
        ?assertEqual(<<"22012">>, pg_code(R)),
        ?assertEqual(dml, L),
        ?assertEqual(C0 + 1, Calls()).

%% ---------------------------------------------------------------- 6 テナントの DDL の接続は 1 本

%% 止めた DDL の取引が在る間、同じテナントの 2 本目の DDL の要求は 503 busy。別のテナントの DDL の要求は前段では待たない(列は核)
one_ddl_connection_per_tenant(Pg) ->
        Table = uniq("d2a_s6_"),
        Release = lock_table(Pg, ?A, Table),
        try
            Held = spawn_run(?A, ["alter table " ++ Table ++ " add column c int"], none),
            ok = wait_until(fun() -> lock_waiting(Pg, ?A, "alter table " ++ Table) end),
            %% 同じテナントの 2 本目の DDL
            {R2, L2} = run(?A, ["create table " ++ uniq("d2a_s6b_") ++ "(x int)"], none),
            ?assertEqual({error, busy}, R2),
            ?assertEqual(ddl, L2),
            %% 別のテナントの DDL は通る
            {R3, L3} = run(?B, ["create table " ++ uniq("d2a_s6c_") ++ "(x int)"], none),
            ?assertMatch({ok, _}, R3),
            ?assertEqual(ddl, L3),
            ?assert(lock_waiting(Pg, ?A, "alter table " ++ Table)),
            ok = Release(),
            ?assertMatch({{ok, _}, ddl}, await_run(Held))
        after
            %% 落ちた時も表の lock を放し、止めた要求の終わりを受ける(drain_runs/0)
            _ = (catch Release()),
            drain_runs()
        end.

%% ---------------------------------------------------------------- 7 出口と同時に持てる

%% 出口の枠を 2 本とも持ったテナントで、/sql の DDL の要求が通る(DDL の接続は出口の 3 本目の枠と別の数)
ddl_connection_is_separate_from_the_exit_slots(_Pg) ->
        ok = dleam_third:acquire(?A, exit, 1000),
        ok = dleam_third:acquire(?A, exit, 1000),
        try
            ?assertEqual({exit, 2}, dleam_third:holders(?A)),
            {R, L} = run(?A, ["create table " ++ uniq("d2a_x7_") ++ "(x int)"], none),
            ?assertMatch({ok, _}, R),
            ?assertEqual(ddl, L),
            %% 出口の持ち手の数は DDL の接続で替わらない(出口だけの数)
            ?assertEqual({exit, 2}, dleam_third:holders(?A))
        after
            dleam_third:release(?A), dleam_third:release(?A)
        end.

%% ---------------------------------------------------------------- 8 誤りの分け(Gleam の分類と 503)

%% 核の文言を写した誤りの分類(Gleam の `postgres_verdict`。D3 で核の実物の文言と一字違わず照らす)
verdicts_split_by_code_and_message_test() ->
    Pg = fun(Code, Message) ->
                 {pg_error, iolist_to_binary(Message), Code, none, none, none, none, none, <<"ERROR">>, none, none, none, none, none,
                  none, none, none, none}
         end,
    %% 列の待ち切れの 53000 → busy・ddl_lane(/sql は 503)
    ?assertEqual({verdict, <<"busy">>, <<"53000">>, <<"ddl_lane">>, []}, verdict(Pg(<<"53000">>, ?LANE_BUSY_MESSAGE))),
    %% ほかの 53000 は今のまま(400 の pg_error)
    ?assertEqual({verdict, <<"pg_error">>, <<"53000">>, <<>>, []}, verdict(Pg(<<"53000">>, "insufficient resources"))),
    %% E2 → 400・ddl_after_data(DDL の接続で来た時)
    ?assertEqual({verdict, <<"limit">>, <<"25001">>, <<"ddl_after_data">>, []}, verdict(Pg(<<"25001">>, ?E2_MESSAGE))),
    %% ほかの 25001 は今のまま
    ?assertEqual({verdict, <<"pg_error">>, <<"25001">>, <<>>, []},
                 verdict(Pg(<<"25001">>, "BEGIN cannot run inside a transaction block"))),
    %% 文言が同じでも番号が違えば分けない
    ?assertEqual({verdict, <<"pg_error">>, <<"42000">>, <<>>, []}, verdict(Pg(<<"42000">>, ?E2_MESSAGE))),
    ?assertEqual({verdict, <<"pg_error">>, <<"42000">>, <<>>, []}, verdict(Pg(<<"42000">>, ?LANE_BUSY_MESSAGE))).

%% E2 の判定(dleam_exec:is_ddl_join/1):番号 25001 と文言の頭の両方
is_ddl_join_test() ->
    Pg = fun(Code, Message) ->
                 {pg_error, iolist_to_binary(Message), Code, none, none, none, none, none, <<"ERROR">>, none, none, none, none, none,
                  none, none, none, none}
         end,
    ?assert(dleam_exec:is_ddl_join(Pg(<<"25001">>, ?E2_MESSAGE))),
    ?assertNot(dleam_exec:is_ddl_join(Pg(<<"25001">>, "BEGIN cannot run inside a transaction block"))),
    ?assertNot(dleam_exec:is_ddl_join(Pg(<<"42000">>, ?E2_MESSAGE))),
    ?assertNot(dleam_exec:is_ddl_join({front, <<"x">>, true})).

%% ---------------------------------------------------------------- 9 DDL の role

%% 核の台(engine = core)で、DDL の role の /sql は ddl_unavailable にならず、他の role と同じく文の種類で接続が選ばれる。
%% 素の PG の台(engine = pg)は今のまま(ddl_unavailable)
ddl_role_is_ordinary_on_a_core_engine(_Pg) ->
        dleam_engine:set(core),
        try
            %% DML だけ:DML の池(role に依らない)
            {R1, L1} = run(?A, ?DDL_ROLE, ["select 1"], none),
            ?assertMatch({ok, _}, R1),
            ?assertEqual(dml, L1),
            %% DDL を含む:DDL の接続
            {R2, L2} = run(?A, ?DDL_ROLE, ["create table " ++ uniq("d2a_x9_") ++ "(x int)"], none),
            ?assertMatch({ok, _}, R2),
            ?assertEqual(ddl, L2)
        after
            dleam_engine:set(pg)
        end,
        %% 素の PG の台:DDL の role は PG の中の速さの上限が効いている database だけ(今のまま)
        {R3, _L3} = run(?A, ?DDL_ROLE, ["select 1"], none),
        ?assertEqual({error, ddl_unavailable}, R3),
        %% アプリの role はどちらの台でも通る
        {R4, _} = run(?A, ["select 1"], none),
        ?assertMatch({ok, _}, R4).
