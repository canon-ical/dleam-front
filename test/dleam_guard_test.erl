%% WAL の見張りの単体試験(Postgres は要らない)。配り方・cancel・接続の統計は CI の段 write(test/compat/write.mjs)で見る。
-module(dleam_guard_test).
-include_lib("eunit/include/eunit.hrl").
-include("dleam_ctx.hrl").

-define(MB, 1048576).

%% 満杯から始まり、使った分だけ減り、経過で補充され、大きさを超えない
refill_test() ->
    Rate = 16 * ?MB, Burst = 128 * ?MB,
    {T1, 0} = dleam_guard:refill({Burst, 0}, 0, 64 * ?MB, Rate, Burst),
    ?assertEqual(64 * ?MB, round(T1)),
    {T2, 1000} = dleam_guard:refill({T1, 0}, 1000, 0, Rate, Burst),
    ?assertEqual(80 * ?MB, round(T2)),
    {T3, 60000} = dleam_guard:refill({T2, 1000}, 60000, 0, Rate, Burst),
    ?assertEqual(Burst, round(T3)),
    %% 上限 64MB を 3 本続けると負になる(4 本目の前に断る)
    {T4, _} = dleam_guard:refill({Burst, 0}, 0, 3 * 64 * ?MB, Rate, Burst),
    ?assert(T4 < 0).

%% 台の WAL を CPU の比で配る。合計は配る量と一致し、CPU が全部 0 なら等分、相手が居なければ配らない
allocate_test() ->
    ?assertEqual([], dleam_guard:allocate(100, [])),
    ?assertEqual([{x, 100}], dleam_guard:allocate(100, [{x, 0}])),
    %% X が CPU の 99%、Y が 1%
    Shares = maps:from_list(dleam_guard:allocate(100 * ?MB, [{x, 99000000}, {y, 1000000}])),
    ?assertEqual(100 * ?MB, maps:get(x, Shares) + maps:get(y, Shares)),
    ?assertEqual(?MB, maps:get(y, Shares)),
    %% 等分と端数(重い順に 1 ずつ)
    ?assertEqual(lists:sort([{a, 4}, {b, 3}, {c, 3}]), lists:sort(dleam_guard:allocate(10, [{a, 0}, {b, 0}, {c, 0}]))),
    ?assertEqual(lists:sort([{a, 7}, {b, 3}]), lists:sort(dleam_guard:allocate(10, [{a, 2}, {b, 1}]))),
    ?assertEqual([{a, 0}, {b, 0}], lists:sort(dleam_guard:allocate(0, [{a, 5}, {b, 1}]))).

retry_after_test() ->
    ?assertEqual(0, dleam_guard:retry_after_s(1000, 1000)),
    ?assertEqual(0, dleam_guard:retry_after_s(1000, 2000)),
    ?assertEqual(1, dleam_guard:retry_after_s(1001, 1000)),
    ?assertEqual(1, dleam_guard:retry_after_s(2000, 1000)),
    ?assertEqual(2, dleam_guard:retry_after_s(2001, 1000)).

%% 見張りが Postgres に届かなくても、要求は止めずに数えずに通す。断る表に無いテナントは通す。
%% 正確な値はテナントの枠に引く(見張りが読めなくても、要求の流れの中で読んだ値なので数える)
unreachable_test() ->
    {ok, _} = application:ensure_all_started(epgsql),
    case whereis(dleam_guard) of
        undefined ->
            {ok, _} = dleam_guard:start(#{target => #{host => "127.0.0.1", port => 1}, user => "dleam_probe",
                                          password => <<"x">>, database => "postgres", interval_ms => 20,
                                          max_bytes => 1, rate => 1, burst => 1});
        _ -> ok
    end,
    ?assertEqual({ok, nil}, dleam_guard:admit(<<"t">>)),
    Ctx = atomics:new(?S_COUNT, []),
    put(dleam_phase, Ctx),
    %% watch・unwatch は cast で、見張りを待たない(ゲート 2 r1 の P1-1)。秒で縛ると母艦の負荷で揺れるので、
    %% 見張りを止めた(suspend)まま watch が返ることで縛る。見張りに問い合わせる形なら返らず、3 秒で試しのプロセスが kill される
    %% (suspend は止めた側のプロセスが終われば外れる)
    Guard = whereis(dleam_guard),
    true = erlang:suspend_process(Guard),
    {ok, Kill} = timer:kill_after(3000),
    ok = dleam_guard:watch(12345, self(), <<"t">>),
    {ok, cancel} = timer:cancel(Kill),
    true = erlang:resume_process(Guard),
    timer:sleep(60),
    ok = dleam_guard:unwatch(12345, <<"t">>, undefined),
    erase(dleam_phase),
    _ = dleam_guard:stats(),
    %% 数えていない(0 = 計らなかった)・cancel もしていない
    ?assertEqual(0, atomics:get(Ctx, ?S_WRITE)),
    ?assertEqual(0, atomics:get(Ctx, ?S_WAL_ALLOC)),
    ?assertEqual(0, atomics:get(Ctx, ?S_WAL_HIT)),
    ?assertEqual({ok, nil}, dleam_guard:admit(<<"t">>)),
    %% 正確な値(接続の統計の差)はテナントの枠に引く。rate = 1 byte/秒・burst = 1 なので、2 byte で断る側に回る
    ok = dleam_guard:unwatch(12346, <<"v">>, 2),
    _ = dleam_guard:stats(),
    ?assertMatch({error, S} when S >= 1, dleam_guard:admit(<<"v">>)),
    ets:delete(dleam_guard_tenants, <<"v">>),
    %% 断る表に載ったテナントだけ、残りの秒を返す
    ets:insert(dleam_guard_tenants, {<<"u">>, erlang:monotonic_time(millisecond) + 2500}),
    ?assertEqual({error, 3}, dleam_guard:admit(<<"u">>)),
    ?assertEqual({ok, nil}, dleam_guard:admit(<<"t">>)),
    ets:delete(dleam_guard_tenants, <<"u">>).
