%% 便 Q19f:眠った DB の池を畳む(IDLE FOOTPRINT)と、forget_role の回数を池の外に持つ試し。Postgres は要らない
%% (接続のプロセスは開くだけで繋がない。dleam_pool_test と同じ)。池の時計は persistent_term の dleam_pool_clock で止め、
%% 見回りは池へ sweep を直に送って起こす(時間の線・sleep の後の assert を置かない)。
%% 壊し:test/ci/pool-asleep-mutants.sh
-module(dleam_pool_asleep_test).
-include_lib("eunit/include/eunit.hrl").

-define(CLOCK_BASE, -576460751878).
-define(IDLE_MS, 60000).

registry() ->
    case whereis(dleam_pool_registry) of
        undefined ->
            {ok, _} = dleam_pool:start_registry(#{size => 1, wait_ms => 200, idle_ms => ?IDLE_MS,
                                                  auth_ttl_ms => 60000, max_age_ms => 3600000}),
            ok;
        _ -> ok
    end.

with_clock(Fun) ->
    registry(),
    Tab = ets:new(pool_asleep_clock, [public, set]),
    ets:insert(Tab, {now, ?CLOCK_BASE}),
    persistent_term:put(dleam_pool_clock, fun() -> ets:lookup_element(Tab, now, 2) end),
    Old = persistent_term:get(dleam_pool_conf),
    persistent_term:put(dleam_pool_conf, Old#{idle_ms := ?IDLE_MS, size := 1, max_age_ms := 3600000}),
    try Fun(Tab)
    after
        persistent_term:put(dleam_pool_conf, Old),
        persistent_term:erase(dleam_pool_clock),
        ets:delete(Tab)
    end.

clock_set(Tab, Ms) -> ets:insert(Tab, {now, ?CLOCK_BASE + Ms}).

pool_of(Key) ->
    case ets:lookup(dleam_pools, Key) of
        [{_, Pid}] -> Pid;
        [] -> none
    end.

%% 池の開いた接続が全部終わるまで(閉じた接続の 'EXIT' を池が捌くまで)待つ。上限 2 秒
born_empty(Pid) -> born_empty(Pid, 200).
born_empty(_Pid, 0) -> error(born_not_empty);
born_empty(Pid, N) ->
    case map_size(maps:get(born, sys:get_state(Pid))) of
        0 -> ok;
        _ -> receive after 10 -> born_empty(Pid, N - 1) end
    end.

%% 見回りを起こし、池が捌き終えるまで待つ(畳まれたら DOWN を返す)
sweep(Pid, Mon) ->
    Pid ! sweep,
    case catch sys:get_state(Pid, 2000) of
        #{} -> alive;
        _ -> receive {'DOWN', Mon, process, Pid, R} -> {down, R} after 2000 -> timeout end
    end.

%% 認証の通った池でも、接続も借り手も無く、最後の借りから idle_ms 経てば畳む。行も消え、次の借りは新しい池
asleep_verified_pool_is_retired_test() ->
    with_clock(fun(Clock) ->
        Db = <<"asleep_db">>, Key = {Db, app},
        {ok, _, Lease, {new, Hash}} = dleam_pool:checkout(Db, <<"asleep_db">>, <<"pa">>),
        dleam_pool:checkin(Lease, clean, Hash),
        Pid = pool_of(Key),
        Mon = erlang:monitor(process, Pid),
        ?assertEqual(#{idle => 1, busy => 0, waiting => 0}, gen_server:call(Pid, stats)),
        %% 遊ぶ接続のある間は畳まない(見回りは遊ぶ接続を idle_ms で閉じるまで)
        ?assertEqual(alive, sweep(Pid, Mon)),
        %% idle_ms 経った見回り:遊ぶ接続を閉じる。閉じ終えた後の見回りで畳む
        clock_set(Clock, ?IDLE_MS + 1),
        _ = sweep(Pid, Mon),
        born_empty_or_down(Pid),
        ?assertMatch({down, normal}, down_or_sweep(Pid, Mon)),
        ?assertEqual(none, pool_of(Key)),
        %% 同じ鍵で来れば新しい池(畳んだ池に当たった借りは引き直す)
        {ok, _, Lease2, {new, _}} = dleam_pool:checkout(Db, <<"asleep_db">>, <<"pa">>),
        Pid2 = pool_of(Key),
        ?assert(is_pid(Pid2) andalso Pid2 =/= Pid),
        dleam_pool:checkin(Lease2, broken, none)
    end).

%% 借りの頼みから idle_ms 経っていない空の池は畳まない(起きている DB の池を回し続けない)
recently_used_empty_pool_stays_test() ->
    with_clock(fun(Clock) ->
        Db = <<"awake_db">>, Key = {Db, app},
        clock_set(Clock, 1000),
        {ok, _, Lease, {new, Hash}} = dleam_pool:checkout(Db, <<"awake_db">>, <<"pa">>),
        %% 壊れた接続として返す:印は残り(認証は通った)、接続は閉じる → 空の池
        dleam_pool:checkin(Lease, broken, Hash),
        Pid = pool_of(Key),
        Mon = erlang:monitor(process, Pid),
        born_empty(Pid),
        clock_set(Clock, 1000 + ?IDLE_MS - 1),
        ?assertEqual(alive, sweep(Pid, Mon)),
        ?assertEqual(Pid, pool_of(Key)),
        %% 間際にもう 1 度借りる:最後の借りから数え直す(池を立てた時刻からではない)
        {ok, _, Lease2, {new, Hash2}} = dleam_pool:checkout(Db, <<"awake_db">>, <<"pa">>),
        dleam_pool:checkin(Lease2, broken, Hash2),
        born_empty(Pid),
        clock_set(Clock, 1000 + ?IDLE_MS),
        ?assertEqual(alive, sweep(Pid, Mon)),
        clock_set(Clock, 1000 + 2 * ?IDLE_MS - 1),
        ?assertEqual({down, normal}, sweep(Pid, Mon)),
        ?assertEqual(none, pool_of(Key))
    end).

%% forget_role の回数は池を畳んでも戻らない。池が無い間の forget も数える(回す前に認証した session の Epoch が古いままになる)
epoch_survives_retire_test() ->
    with_clock(fun(Clock) ->
        Db = <<"epoch_db">>, Role = <<"epoch_db">>, Key = {Db, app},
        {ok, _, Lease, {new, Hash}} = dleam_pool:checkout(Db, Role, <<"pa">>),
        dleam_pool:checkin(Lease, broken, Hash),
        Pid = pool_of(Key),
        Before = dleam_pool:role_epoch(Db, Role),
        ok = dleam_pool:forget_role(Db, <<"epoch_db__ro">>),
        ok = dleam_pool:forget_role(Db, Role),
        After = dleam_pool:role_epoch(Db, Role),
        ?assertNotEqual(Before, After),
        Mon = erlang:monitor(process, Pid),
        clock_set(Clock, ?IDLE_MS + 1),
        born_empty_or_down(Pid),
        %% forget で印が空になり、接続も無いので畳まれている(retire_if_unused)か、見回りで畳む
        ?assertMatch({down, normal}, down_or_sweep(Pid, Mon)),
        ?assertEqual(none, pool_of(Key)),
        ?assertEqual(After, dleam_pool:role_epoch(Db, Role)),
        %% 池が無い間の forget も進める
        ok = dleam_pool:forget_role(Db, Role),
        ?assertNotEqual(After, dleam_pool:role_epoch(Db, Role)),
        %% 新しい池の接続は今の回数で作られ、古い Epoch の借りには使い回されない(new)
        Now = dleam_pool:role_epoch(Db, Role),
        {ok, _, L2, {new, _}} = dleam_pool:checkout(Db, Role, <<"pa">>),
        Pid2 = pool_of(Key),
        #{busy := Busy} = sys:get_state(Pid2),
        ?assertMatch([{_, _, Role, Now}], maps:values(Busy)),
        dleam_pool:checkin(L2, broken, none)
    end).

born_empty_or_down(Pid) ->
    case is_process_alive(Pid) of
        true -> catch born_empty(Pid), ok;
        false -> ok
    end.

%% 既に畳まれていれば DOWN、まだなら見回りをもう 1 度
down_or_sweep(Pid, Mon) ->
    receive {'DOWN', Mon, process, Pid, R} -> {down, R}
    after 0 -> sweep(Pid, Mon)
    end.
