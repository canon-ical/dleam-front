%% 便 Q16(契約 2026-12-10_02):SCRAM の派生鍵の覚え(dleam_scram_cache)と、認証後の設定と池へ入れる前の問いの 1 往復(dleam_ws:settings_pipelined/3)
-module(dleam_q16_test).
-include_lib("eunit/include/eunit.hrl").

-define(TAB, dleam_scram_keys).

%% 表はこの試しのプロセスが持ち、終わりで消す(他の試しの registry が同じ名で作る)
cache_setup() ->
    persistent_term:put(dleam_pool_salt, crypto:strong_rand_bytes(16)),
    ok = dleam_scram_cache:init().

cache_done() ->
    _ = (catch ets:delete(?TAB)),
    ok.

keys() -> {crypto:strong_rand_bytes(32), crypto:strong_rand_bytes(32)}.

%% 覚えた鍵は同じ password・塩・回数の時だけ返る。違う password(照合値が合わない)では返らない ── 照合値を見ない build
%% (get が check を比べない)では wrong の項が落ちる
cache_needs_the_same_password_test() ->
    cache_setup(),
    try cache_needs_the_same_password() after cache_done() end.

cache_needs_the_same_password() ->
    Salt = crypto:strong_rand_bytes(16),
    K = keys(),
    ok = dleam_scram_cache:put(<<"db">>, <<"app">>, Salt, 4096, <<"pw1">>, K, 0),
    ?assertEqual({ok, K}, dleam_scram_cache:get(<<"db">>, <<"app">>, Salt, 4096, <<"pw1">>, 1000)),
    ?assertEqual(miss, dleam_scram_cache:get(<<"db">>, <<"app">>, Salt, 4096, <<"wrong">>, 1000)),
    %% 別の database・role では返らない
    ?assertEqual(miss, dleam_scram_cache:get(<<"db2">>, <<"app">>, Salt, 4096, <<"pw1">>, 1000)),
    ?assertEqual(miss, dleam_scram_cache:get(<<"db">>, <<"own">>, Salt, 4096, <<"pw1">>, 1000)),
    %% 照合値の password を間違えても覚えは残る(断られた別の客で正しい客の覚えを消さない)
    ?assertEqual({ok, K}, dleam_scram_cache:get(<<"db">>, <<"app">>, Salt, 4096, <<"pw1">>, 1000)),
    %% 表に平文の password は無い
    [Row] = ets:tab2list(?TAB),
    ?assertEqual(nomatch, binary:match(term_to_binary(Row), <<"pw1">>)).

%% 寿命(5 分)を過ぎた覚えは使わず捨てる ── 寿命を見ない build では落ちる
cache_expires_test() ->
    cache_setup(),
    try cache_expires() after cache_done() end.

cache_expires() ->
    Salt = crypto:strong_rand_bytes(16),
    K = keys(),
    ok = dleam_scram_cache:put(<<"db">>, <<"app">>, Salt, 4096, <<"pw">>, K, 0),
    ?assertEqual({ok, K}, dleam_scram_cache:get(<<"db">>, <<"app">>, Salt, 4096, <<"pw">>, 299999)),
    ?assertEqual(miss, dleam_scram_cache:get(<<"db">>, <<"app">>, Salt, 4096, <<"pw">>, 300000)),
    ?assertEqual(0, dleam_scram_cache:size()).

%% password が回された:塩か回数が R11 と違えば使わず捨てる。覚えた鍵で開けて断られたら、その鍵の行を捨てる
cache_dropped_on_password_change_test() ->
    cache_setup(),
    try cache_dropped_on_password_change() after cache_done() end.

cache_dropped_on_password_change() ->
    Salt = crypto:strong_rand_bytes(16),
    K = keys(),
    ok = dleam_scram_cache:put(<<"db">>, <<"app">>, Salt, 4096, <<"pw">>, K, 0),
    ?assertEqual(miss, dleam_scram_cache:get(<<"db">>, <<"app">>, crypto:strong_rand_bytes(16), 4096, <<"pw">>, 1)),
    ?assertEqual(miss, dleam_scram_cache:get(<<"db">>, <<"app">>, Salt, 4096, <<"pw">>, 1)),
    ok = dleam_scram_cache:put(<<"db">>, <<"app">>, Salt, 4096, <<"pw">>, K, 0),
    ?assertEqual(miss, dleam_scram_cache:get(<<"db">>, <<"app">>, Salt, 8192, <<"pw">>, 1)),
    ?assertEqual(0, dleam_scram_cache:size()),
    %% 断られた鍵だけを捨てる(別の鍵で置き直された行は残す)
    ok = dleam_scram_cache:put(<<"db">>, <<"app">>, Salt, 4096, <<"pw">>, K, 0),
    ok = dleam_scram_cache:drop(<<"db">>, <<"app">>, keys()),
    ?assertEqual(1, dleam_scram_cache:size()),
    ok = dleam_scram_cache:drop(<<"db">>, <<"app">>, K),
    ?assertEqual(0, dleam_scram_cache:size()),
    %% forget_role の道(drop/2)
    ok = dleam_scram_cache:put(<<"db">>, <<"app">>, Salt, 4096, <<"pw">>, K, 0),
    ok = dleam_scram_cache:drop(<<"db">>, <<"app">>),
    ?assertEqual(0, dleam_scram_cache:size()).

%% scram_keys/4:覚えに当たれば PBKDF2 を回さず同じ鍵、外れれば PBKDF2 の鍵を put の印付きで。覚えた鍵の開けは覚えを引かない
scram_keys_uses_the_cache_test() ->
    cache_setup(),
    try scram_keys_uses_the_cache() after cache_done() end.

scram_keys_uses_the_cache() ->
    Salt = crypto:strong_rand_bytes(16),
    {ok, K, {put, Salt, 4096, <<"pw">>, K}} = dleam_ws:scram_keys({password, <<"pw">>}, {<<"db">>, <<"app">>}, Salt, 4096),
    {ok, Salted} = dleam_ws:salted({password, <<"pw">>}, Salt, 4096),
    ?assertEqual({epgsql_scram:hmac(Salted, "Client Key"), epgsql_scram:hmac(Salted, "Server Key")}, K),
    ok = dleam_scram_cache:put(<<"db">>, <<"app">>, Salt, 4096, <<"pw">>, K),
    ?assertEqual({ok, K, {hit, K}}, dleam_ws:scram_keys({password, <<"pw">>}, {<<"db">>, <<"app">>}, Salt, 4096)),
    ?assertMatch({ok, _, {put, _, _, _, _}}, dleam_ws:scram_keys({password, <<"other">>}, {<<"db">>, <<"app">>}, Salt, 4096)),
    ?assertEqual({ok, K, none}, dleam_ws:scram_keys({key, {scram, Salt, 4096, K}}, {<<"db">>, <<"app">>}, Salt, 4096)),
    ?assertEqual(stale, dleam_ws:scram_keys({key, {scram, Salt, 4096, K}}, {<<"db">>, <<"app">>}, crypto:strong_rand_bytes(16), 4096)).

%% ---------------------------------------------------------------- 往復の数

%% 偽の核:最初の Query の応答を返す前に、2 つ目の Query まで受け取れることを見る(前段が 1 つ目の Z を待ってから 2 つ目を送る
%% build では、偽の核は 2 つ目を待ったまま応答せず、前段の読みが落ちる)。応答は 1 つ目の SET に ParameterStatus と印、2 つ目に戻し
fake_core(Mark2) ->
    {ok, L} = gen_tcp:listen(0, [binary, {active, false}, {reuseaddr, true}]),
    {ok, Port} = inet:port(L),
    Parent = self(),
    spawn_link(fun() ->
                       {ok, S} = gen_tcp:accept(L),
                       Qs = read_queries(S, <<>>, 2, 2000),
                       Parent ! {queries, Qs},
                       Z = <<$Z, 5:32, $I>>,
                       First = [msg($T, <<0:16>>), msg($D, <<1:16, 3:32, "abc">>), msg($C, <<"SELECT 1", 0>>),
                                msg($S, <<"application_name", 0, "mine", 0>>),
                                msg($S, <<"dleam.rt", 0, "1,2,0123456789abcdef,0,0,0,0,777,00", 0>>), Z],
                       Second = case Mark2 of
                                    mark -> [msg($C, <<"RESET", 0>>), msg($S, <<"application_name", 0, "dleam-front", 0>>),
                                             msg($S, <<"dleam.rt", 0, "1,3,0123456789abcdef,0,0,0,0,900,00", 0>>), Z];
                                    nomark -> [msg($T, <<0:16>>), msg($D, <<1:16, 3:32, "555">>), msg($C, <<"SELECT 1", 0>>),
                                               msg($C, <<"RESET", 0>>), Z]
                                end,
                       ok = gen_tcp:send(S, [First, Second]),
                       receive stop -> ok after 5000 -> ok end
               end),
    {ok, C} = gen_tcp:connect({127, 0, 0, 1}, Port, [binary, {active, false}, {packet, raw}]),
    C.

read_queries(_S, _Buf, 0, _T) -> [];
read_queries(S, <<$Q, Len:32, Rest/binary>> = Buf, N, T) when byte_size(Rest) >= Len - 4 ->
    <<Body:(Len - 4)/binary, Rest2/binary>> = Rest,
    _ = Buf,
    [Body | read_queries(S, Rest2, N - 1, T)];
read_queries(S, Buf, N, T) ->
    case gen_tcp:recv(S, 0, T) of
        {ok, More} -> read_queries(S, <<Buf/binary, More/binary>>, N, T);
        {error, timeout} -> [timeout]
    end.

msg(T, B) -> [T, <<(byte_size(B) + 4):32>>, B].

%% 印の来る核:2 つ目は戻しだけ、CPU は 1 つ目の Z の印(777。戻しの後の 900 ではない)、client へ渡す ParameterStatus は 1 つ目の物
settings_and_reset_in_one_round_trip_test() ->
    C = fake_core(mark),
    put(dleam_rt_auth, #{seq => 1, cpu => 100}),
    R = dleam_ws:settings_pipelined(C, <<"select pg_catalog.set_config('application_name', 'mine', false);">>, [x]),
    receive {queries, Qs} -> ok end,
    ?assertEqual(2, length(Qs)),
    ?assertNot(lists:member(timeout, Qs)),
    [Q1, Q2] = Qs,
    ?assertMatch({_, _}, binary:match(Q1, <<"set_config">>)),
    ?assertEqual(<<"SET SESSION AUTHORIZATION DEFAULT; RESET ROLE; RESET ALL", 0>>, Q2),
    ?assertMatch({ok, #{<<"application_name">> := <<"mine">>}, [x], {777, {ok, _}}}, R),
    {ok, Ps, _, _} = R,
    ?assertNot(maps:is_key(<<"dleam.rt">>, Ps)),
    %% 池へ渡す印は 2 つ目の Z の物(戻しの後)
    ?assertMatch(#{seq := 3, cpu := 900}, get(dleam_rt_auth)),
    erase(dleam_rt_auth),
    gen_tcp:close(C).

%% 印の無い核:2 つ目は Q11r の形(CPU の文と戻し)、CPU はその行
settings_and_cpu_without_mark_test() ->
    C = fake_core(nomark),
    erase(dleam_rt_auth),
    R = dleam_ws:settings_pipelined(C, <<"select pg_catalog.set_config('application_name', 'mine', false);">>, [x]),
    receive {queries, [_, Q2]} -> ok end,
    ?assertEqual(<<(dleam_ws:adopt_query(core, true))/binary, 0>>, Q2),
    ?assertMatch({ok, #{<<"application_name">> := <<"mine">>}, [x], {555, {ok, _}}}, R),
    gen_tcp:close(C).

auth_mark_cpu_test() ->
    erase(dleam_rt_auth),
    ?assertEqual(none, dleam_ws:auth_mark_cpu()),
    put(dleam_rt_auth, bad),
    ?assertEqual(none, dleam_ws:auth_mark_cpu()),
    put(dleam_rt_auth, #{seq => 1, cpu => 42}),
    ?assertEqual({ok, 42}, dleam_ws:auth_mark_cpu()),
    erase(dleam_rt_auth).
