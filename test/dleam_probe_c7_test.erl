%% 便 C7(契約 2026-12-01_09、設計 D2 3.4 の 1・2):見張りの往復中の猶予、往復の時間の数え、試しの遅らせの問い。
%% 台の上の試しは test/compat/ws_c7.mjs(試し 1〜5)、壊した build で落ちることは test/ci/c7-mutants.sh
-module(dleam_probe_c7_test).
-include_lib("eunit/include/eunit.hrl").

-define(I, 1000).
-define(STALL, 15000).

%% 3 周期より新しい観測はそのまま
fresh_test() ->
    S = {reachable, false, <<"b">>},
    ?assertEqual(S, dleam_probe:seen_state(S, 10000, undefined, 13000, ?I, ?STALL)),
    ?assertEqual(S, dleam_probe:seen_state(S, 10000, 11000, 13000, ?I, ?STALL)).

%% 古い観測:往復中でなければ届かない台(今の形)
stale_without_probe_test() ->
    S = {reachable, false, <<"b">>},
    ?assertEqual(unreachable, dleam_probe:seen_state(S, 10000, undefined, 13001, ?I, ?STALL)).

%% 古い観測でも、問いが往復中で送ってから stall_ms 以内なら最後の観測のまま。越えたら届かない台
in_flight_test() ->
    S = {reachable, false, <<"b">>},
    %% 問いを 11000 に送り、4 秒答えが無い(T3 の揺れの形)
    ?assertEqual(S, dleam_probe:seen_state(S, 10000, 11000, 15000, ?I, ?STALL)),
    ?assertEqual(S, dleam_probe:seen_state(S, 10000, 11000, 11000 + ?STALL, ?I, ?STALL)),
    ?assertEqual(unreachable, dleam_probe:seen_state(S, 10000, 11000, 11001 + ?STALL, ?I, ?STALL)),
    %% 最後の観測が届かない台なら、往復中でも届かない台のまま
    ?assertEqual(unreachable, dleam_probe:seen_state(unreachable, 10000, 11000, 15000, ?I, ?STALL)).

%% 往復の時間の数え:答えの数・最大・1 秒を越えた数は全部、p50・p99 は窓の中
rtt_test() ->
    R = lists:foldl(fun(Ms, Acc) -> dleam_probe:record_rtt(Acc, Ms) end, undefined,
                    lists:seq(1, 98) ++ [1500, 4000]),
    ?assertMatch(#{answers := 100, p50_ms := 50, p99_ms := 1500, max_ms := 4000, slow := 2, window := 100},
                 dleam_probe:rtt_stats(R)),
    %% 窓(1024)を越えたら古い答えから落とす。最大と越えた数は落とさない
    R2 = lists:foldl(fun(Ms, Acc) -> dleam_probe:record_rtt(Acc, Ms) end, R, lists:duplicate(1024, 7)),
    ?assertMatch(#{answers := 1124, p50_ms := 7, p99_ms := 7, max_ms := 4000, slow := 2, window := 1024},
                 dleam_probe:rtt_stats(R2)).

percentile_test() ->
    ?assertEqual(undefined, dleam_probe:percentile([], 50)),
    ?assertEqual(3, dleam_probe:percentile([3], 99)),
    ?assertEqual(2, dleam_probe:percentile([1, 2, 3], 50)),
    ?assertEqual(3, dleam_probe:percentile([1, 2, 3], 99)).

%% 試しの遅らせ:置いた台への問いだけ pg_sleep を噛ませ、答えの列は替えない。置かなければ今の問い
probe_query_test() ->
    persistent_term:erase(dleam_test_probe_sleep_ms),
    Plain = dleam_probe:probe_query(<<"a">>),
    ?assertEqual(nomatch, binary:match(Plain, <<"pg_sleep">>)),
    persistent_term:put(dleam_test_probe_sleep_ms, #{<<"a">> => 4050}),
    try
        ?assertEqual(<<"with dleam_test_sleep as materialized (select pg_catalog.pg_sleep(4.050)) ",
                       Plain/binary, " from dleam_test_sleep">>, dleam_probe:probe_query(<<"a">>)),
        ?assertEqual(Plain, dleam_probe:probe_query(<<"b">>))
    after
        persistent_term:erase(dleam_test_probe_sleep_ms)
    end.
