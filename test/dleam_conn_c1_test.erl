%% 便 C1(契約 2026-12-01_09):取引の間だけ核の接続を借りる形の単体試験(Postgres は要らない)。
%% - SaltedPassword から作る SCRAM の client-final が epgsql_scram(password から作る)と同じ byte になる
%% - 尾の状態の問いの答えの読み(断り・写し)、往復の終わりで返してよいか、PREPARE の流し直しの可否
%% - 池の生の接続:貸す・返す・遊ぶ接続の使い回し・台の予算 N の LRU(他の池の遊ぶ接続を閉じる)・認証の backend を入れる枠・
%%   遊ぶ間に相手が閉じた接続を外す・forget の後の鍵(epoch)
-module(dleam_conn_c1_test).
-include_lib("eunit/include/eunit.hrl").

%% ---------------------------------------------------------------- SCRAM

scram_from_salted_matches_epgsql_test() ->
    Password = <<"ws-pass">>,
    Nonce = epgsql_scram:get_nonce(16),
    Salt = crypto:strong_rand_bytes(16),
    Iter = 4096,
    ServerFirst = iolist_to_binary([<<"r=">>, Nonce, <<"srv">>, <<",s=">>, base64:encode(Salt), <<",i=">>,
                                    integer_to_binary(Iter)]),
    Parts = epgsql_scram:parse_server_first(ServerFirst, Nonce),
    {Want, WantSig} = epgsql_scram:get_client_final(Parts, Nonce, <<>>, Password),
    {ok, Salted} = dleam_ws:salted({password, Password}, Salt, Iter),
    {Got, GotSig} = dleam_ws:scram_final(Parts, Nonce, Salted),
    ?assertEqual(iolist_to_binary(Want), iolist_to_binary(Got)),
    ?assertEqual(WantSig, GotSig),
    %% 覚えた鍵は同じ塩・回数の時だけ使う(password が回されたら stale)
    ?assertEqual({ok, Salted}, dleam_ws:salted({key, {scram, Salt, Iter, Salted}}, Salt, Iter)),
    ?assertEqual(stale, dleam_ws:salted({key, {scram, Salt, Iter, Salted}}, crypto:strong_rand_bytes(16), Iter)),
    ?assertEqual(stale, dleam_ws:salted({key, {md5, <<"x">>}}, Salt, Iter)).

%% 便 Q9:SaltedPassword は crypto の NIF で回す。epgsql_scram:hi/3(Erlang の loop)と同じ byte になる ── 回数・塩の長さ・
%% SASLprep を通る password(非 ASCII・空白)を替えて見る。epgsql_scram:hi に戻すと値は同じなので落ちない ── 遅さは試しの線にしない
salted_matches_epgsql_hi_test() ->
    Pws = [<<"ws-pass">>, <<"p">>, unicode:characters_to_binary("päss wörd 日本"), binary:copy(<<"x">>, 200)],
    [begin
         Salt = crypto:strong_rand_bytes(SaltLen),
         Want = epgsql_scram:hi(epgsql_sasl_prep_profile:validate(Pw), Salt, Iter),
         ?assertEqual({ok, Want}, dleam_ws:salted({password, Pw}, Salt, Iter))
     end || Pw <- Pws, Iter <- [1, 2, 4096], SaltLen <- [16, 28]],
    ok.

%% ---------------------------------------------------------------- 尾と返す合図

%% 尾の答え:1 つ目の文(客の statement_timeout の値・source・締め切りの set_config)と 2 つ目の文(状態)の 1 行ずつ
state(Gucs, Adv, Hold, Listen, Preps) ->
    state(<<"0">>, <<"default">>, Gucs, Adv, Hold, Listen, Preps).

state(StSetting, StSource, Gucs, Adv, Hold, Listen, Preps) ->
    [[StSetting, StSource, <<"3000">>], [Gucs, Adv, Hold, <<"0">>, listen_col(Listen), Preps]].

%% 尾の 5 列目は LISTEN の channel の json の配列(便 C3)。<<"0">> は聞いていない、<<"1">> は 1 つ聞いている
listen_col(<<"0">>) -> <<"[]">>;
listen_col(<<"1">>) -> <<"[\"ws_chan\"]">>;
listen_col(L) -> L.

st() -> #{gucs => [], sqlpreps => []}.

state_verdict_test() ->
    %% 客の statement_timeout は 1 つ目の文で読んだ値(source が session の時だけ写す。2 つ目の文の値は尾の締め切り)
    {ok, St} = dleam_ws:state_verdict(state(<<"4321">>, <<"session">>, <<"[[\"search_path\",\"a, public\"]]">>,
                                            <<"0">>, <<"0">>, <<"0">>, <<"[\"PREPARE p1 AS select 1\"]">>), st()),
    ?assertEqual([{<<"search_path">>, <<"a, public">>}, {<<"statement_timeout">>, <<"4321">>}], maps:get(gucs, St)),
    {ok, St0} = dleam_ws:state_verdict(state(<<"[[\"search_path\",\"a, public\"]]">>, <<"0">>, <<"0">>, <<"0">>, <<"[]">>), st()),
    ?assertEqual([{<<"search_path">>, <<"a, public">>}], maps:get(gucs, St0)),
    ?assertEqual([<<"PREPARE p1 AS select 1">>], maps:get(sqlpreps, St)),
    Code = fun(R) -> element(2, R) end,
    ?assertEqual(<<"0A000">>, Code(dleam_ws:state_verdict(state(<<"[]">>, <<"1">>, <<"0">>, <<"0">>, <<"[]">>), st()))),
    ?assertEqual(<<"0A000">>, Code(dleam_ws:state_verdict(state(<<"[]">>, <<"0">>, <<"2">>, <<"0">>, <<"[]">>), st()))),
    %% LISTEN は断らず、集まりを写す(便 C3。置き直しは dleam_listen:tail/1)
    {ok, StL} = dleam_ws:state_verdict(state(<<"[]">>, <<"0">>, <<"0">>, <<"1">>, <<"[]">>), st()),
    ?assertEqual([<<"ws_chan">>], maps:get(listen_seen, StL)),
    ?assertMatch({fatal, <<"XX000">>, _}, dleam_ws:state_verdict(state(<<"[]">>, <<"0">>, <<"0">>, <<"7">>, <<"[]">>), st())),
    Seventeen = iolist_to_binary(json:encode([<<"prepare p", (integer_to_binary(I))/binary, " as select 1">>
                                              || I <- lists:seq(1, 17)])),
    ?assertEqual(<<"0A000">>, Code(dleam_ws:state_verdict(state(<<"[]">>, <<"0">>, <<"0">>, <<"0">>, Seventeen), st()))),
    ?assertEqual(<<"0A000">>, Code(dleam_ws:state_verdict(state(<<"[[\"client_encoding\",\"LATIN1\"]]">>, <<"0">>,
                                                                <<"0">>, <<"0">>, <<"[]">>), st()))),
    %% 他の文と 1 つの問いで送った PREPARE は流し直せない
    ?assertEqual(<<"0A000">>, Code(dleam_ws:state_verdict(state(<<"[]">>, <<"0">>, <<"0">>, <<"0">>,
                                                                <<"[\"insert into t values (1); prepare p as select 1\"]">>),
                                                          st()))),
    %% 答えが無い・読めない・2 つ目の文が落ちた(締め切り・誤り)時は session を閉じる(fail-closed、便 C1r3)
    ?assertMatch({fatal, <<"XX000">>, _}, dleam_ws:state_verdict(state(<<"{bad">>, <<"0">>, <<"0">>, <<"0">>, <<"[]">>), st())),
    ?assertMatch({fatal, <<"XX000">>, _}, dleam_ws:state_verdict([], st())),
    ?assertMatch({fatal, <<"XX000">>, _}, dleam_ws:state_verdict([hd(state(<<"[]">>, <<"0">>, <<"0">>, <<"0">>, <<"[]">>))], st())).

single_prepare_test() ->
    ?assert(dleam_ws:single_prepare(<<"PREPARE p1 AS select $1::int">>)),
    ?assert(dleam_ws:single_prepare(<<"  prepare p1 as select 1;  ">>)),
    ?assertNot(dleam_ws:single_prepare(<<"select 1; prepare p as select 1">>)),
    ?assertNot(dleam_ws:single_prepare(<<"select 1">>)).

merge_gucs_test() ->
    ?assertEqual([{<<"lock_timeout">>, <<"1">>}, {<<"statement_timeout">>, <<"9">>}],
                 dleam_ws:merge_gucs([{<<"statement_timeout">>, <<"5">>}, {<<"lock_timeout">>, <<"1">>}],
                                     [{<<"statement_timeout">>, <<"9">>}])).

next_message_ready_test() ->
    ?assertNot(dleam_ws:next_message_ready(<<>>)),
    ?assertNot(dleam_ws:next_message_ready(<<"Q", 0, 0, 0, 9, "sel">>)),
    ?assert(dleam_ws:next_message_ready(<<"S", 0, 0, 0, 4>>)),
    ?assert(dleam_ws:next_message_ready(<<"Q", 0, 0, 0, 6, "x", 0, "rest">>)).

%% ---------------------------------------------------------------- 池の生の接続

registry() ->
    case whereis(dleam_pool_registry) of
        undefined ->
            {ok, _} = dleam_pool:start_registry(#{size => 1, wait_ms => 200, idle_ms => 60000,
                                                  auth_ttl_ms => 60000, max_age_ms => 60000}),
            ok;
        _ -> ok
    end.

%% 繋がった loopback の組(Client は呼び手が controlling process。Server は相手の側)
pair() ->
    {ok, L} = gen_tcp:listen(0, [binary, {active, false}, {ip, {127, 0, 0, 1}}]),
    {ok, Port} = inet:port(L),
    {ok, C} = gen_tcp:connect({127, 0, 0, 1}, Port, [binary, {active, false}]),
    {ok, S} = gen_tcp:accept(L),
    gen_tcp:close(L),
    {C, S}.

wait_until(F, N) ->
    case F() of
        true -> true;
        false when N > 0 -> timer:sleep(20), wait_until(F, N - 1);
        false -> false
    end.

with_conf(Extra, Fun) ->
    registry(),
    Old = persistent_term:get(dleam_pool_conf),
    persistent_term:put(dleam_pool_conf, maps:merge(Old, Extra)),
    %% 台の予算 N は dleam_pool:set_budget/1 で替える(便 C4:見張りが核の値で替える。conf の core_conns は既定)
    OldBudget = dleam_pool:budget(),
    maps:is_key(core_conns, Extra) andalso dleam_pool:set_budget(maps:get(core_conns, Extra)),
    %% 閉じの待ち(便 C9):試しの偽の核(pair の相手)は閉じないことがある。待ちの上限を枠の待ち(wait_ms)より短く(既定 50 ms)
    OldDrain = persistent_term:get(dleam_drain_ms, undefined),
    persistent_term:put(dleam_drain_ms, maps:get(drain_ms, Extra, 50)),
    try Fun()
    after
        persistent_term:put(dleam_pool_conf, Old), dleam_pool:set_budget(OldBudget),
        case OldDrain of undefined -> persistent_term:erase(dleam_drain_ms); _ -> persistent_term:put(dleam_drain_ms, OldDrain) end
    end.

uniq(Name) -> iolist_to_binary([Name, integer_to_binary(erlang:unique_integer([positive]))]).

raw_lend_reuse_and_lru_test() ->
    Base = begin registry(), dleam_pool:conns() end,
    with_conf(#{size => 2, core_conns => Base + 1}, fun() ->
        [DbA, DbB, DbC] = [uniq(<<"c1_unit_a">>), uniq(<<"c1_unit_b">>), uniq(<<"c1_unit_c">>)],
        R = <<"r">>,
        %% 新しく貸す → 借り手が開いた socket を渡して返す → 遊ぶ接続
        {ok, C1, L1, new} = dleam_pool:checkout_raw(DbA, R, 0),
        {S1, Peer1} = pair(),
        ok = dleam_rawconn:give(C1, S1, #{be_pid => 11, be_key => 12}),
        dleam_pool:checkin(L1, clean, none),
        ?assertEqual(Base + 1, dleam_pool:conns()),
        %% 同じ role は遊ぶ接続を使い回す(socket が借り手へ渡る)
        {ok, C1, L1b, reuse} = dleam_pool:checkout_raw(DbA, R, 0),
        {ok, S1b, #{be_pid := 11}} = dleam_rawconn:take(C1, self()),
        ok = gen_tcp:send(S1b, <<"ping">>),
        ?assertEqual({ok, <<"ping">>}, gen_tcp:recv(Peer1, 4, 1000)),
        ok = dleam_rawconn:give(C1, S1b, #{be_pid => 11, be_key => 12}),
        dleam_pool:checkin(L1b, clean, none),
        %% 台の予算 N に満ちている:認証の backend は入れない(待たない)
        ?assertEqual({error, full}, dleam_pool:adopt_raw(DbC, R, 0)),
        %% 他のテナントの新しい借りは、台の全部の池で一番長く遊んでいる接続を閉じさせ、閉じ終えた後に貸す(LRU。便 C4 から
        %% 池は閉じ終えを待たず、借り手が wait_ms の内で待つ)。同じ VM の他の試しの
        %% 池が遊ぶ接続を残していれば、それが先に閉じられる(どれが閉じられたかを表から引いて見る)
        [{Oldest, _, _} | _] = lists:keysort(2, ets:tab2list(dleam_pool_idle)),
        Mon = erlang:monitor(process, Oldest),
        {ok, C2, L2, new} = dleam_pool:checkout_raw(DbB, R, 0),
        receive {'DOWN', Mon, process, Oldest, _} -> ok after 2000 -> ?assert(false) end,
        %% 閉じる時は Terminate(X)を送ってから閉じる(epgsql の close と同じ)
        Oldest =:= C1 andalso ?assertEqual({ok, <<$X, 4:32>>}, gen_tcp:recv(Peer1, 5, 1000)),
        Oldest =:= C1 andalso ?assertEqual({error, closed}, gen_tcp:recv(Peer1, 0, 1000)),
        ?assert(wait_until(fun() -> dleam_pool:conns() =:= Base + 1 end, 100)),
        %% forget の後の鍵(古い epoch)の session には遊ぶ接続を使わせず、新しく貸す
        {S2, _Peer2} = pair(),
        ok = dleam_rawconn:give(C2, S2, #{be_pid => 21, be_key => 22}),
        dleam_pool:checkin(L2, clean, none),
        {ok, C3, L3, new} = dleam_pool:checkout_raw(DbB, R, 7),
        ?assert(C3 =/= C2),
        dleam_pool:checkin(L3, broken, none),
        ?assert(wait_until(fun() -> dleam_pool:conns() =< Base + 1 end, 100))
    end).

%% 便 C9(設計 D2 1.5):池が閉じた生の接続は、X と shutdown(write) の後、相手(核)が閉じるまで終わらない ── 台の予算 N に
%% 残る。相手が閉じれば終わり、閉じなければ drain_ms で終わる。待つのは接続のプロセスで、池は答える
raw_close_waits_for_core_test() ->
    registry(),
    with_conf(#{size => 2, core_conns => dleam_pool:conns() + 2, drain_ms => 5000}, fun() ->
        Db = uniq(<<"c9_unit_a">>),
        {ok, C, L, new} = dleam_pool:checkout_raw(Db, <<"r">>, 0),
        {S, Peer} = pair(),
        %% 偽の核は EOF を読んでも閉じない(閉じるのは試しが決める)
        ok = inet:setopts(Peer, [{exit_on_close, false}]),
        ok = dleam_rawconn:give(C, S, #{be_pid => 1, be_key => 2}),
        dleam_pool:checkin(L, clean, none),
        Mon = erlang:monitor(process, C),
        ok = dleam_pool:flush_all(),
        ?assertEqual({ok, <<$X, 4:32>>}, gen_tcp:recv(Peer, 5, 1000)),
        ?assertEqual({error, closed}, gen_tcp:recv(Peer, 0, 1000)),
        receive {'DOWN', Mon, process, C, _} -> ?assert(false) after 300 -> ok end,
        ?assert(counted(Db, C)),
        %% 待つ間も池は答える
        ?assert(is_list(dleam_pool:stats())),
        gen_tcp:close(Peer),
        receive {'DOWN', Mon, process, C, _} -> ok after 2000 -> ?assert(false) end,
        ?assert(wait_until(fun() -> not counted(Db, C) end, 100))
    end).

raw_close_wait_is_bounded_test() ->
    registry(),
    with_conf(#{size => 2, core_conns => dleam_pool:conns() + 2, drain_ms => 300}, fun() ->
        Db = uniq(<<"c9_unit_b">>),
        {ok, C, L, new} = dleam_pool:checkout_raw(Db, <<"r">>, 0),
        {S, Peer} = pair(),
        ok = inet:setopts(Peer, [{exit_on_close, false}]),
        ok = dleam_rawconn:give(C, S, #{be_pid => 1, be_key => 2}),
        dleam_pool:checkin(L, clean, none),
        Mon = erlang:monitor(process, C),
        T0 = erlang:monotonic_time(millisecond),
        ok = dleam_pool:flush_all(),
        %% 相手は閉じない:drain_ms の後に終わり、数えが戻る
        receive {'DOWN', Mon, process, C, _} -> ok after 3000 -> ?assert(false) end,
        ?assert(erlang:monotonic_time(millisecond) - T0 >= 300),
        ?assert(wait_until(fun() -> not counted(Db, C) end, 100)),
        gen_tcp:close(Peer)
    end).

%% 借り手が閉じる(finish・壊れた返し):socket を接続のプロセスへ渡し(retire/4)、待ちはそちら。借り手は待たない
raw_retire_hands_the_wait_to_the_conn_test() ->
    registry(),
    with_conf(#{size => 2, core_conns => dleam_pool:conns() + 2, drain_ms => 5000}, fun() ->
        Db = uniq(<<"c9_unit_c">>),
        {ok, C, L, new} = dleam_pool:checkout_raw(Db, <<"r">>, 0),
        {S, Peer} = pair(),
        ok = inet:setopts(Peer, [{exit_on_close, false}]),
        Mon = erlang:monitor(process, C),
        ok = dleam_rawconn:retire(C, S, #{be_pid => 0, be_key => 0}, false),
        dleam_pool:checkin(L, broken, none),
        ?assertEqual({ok, <<$X, 4:32>>}, gen_tcp:recv(Peer, 5, 1000)),
        receive {'DOWN', Mon, process, C, _} -> ?assert(false) after 300 -> ok end,
        ?assert(counted(Db, C)),
        gen_tcp:close(Peer),
        receive {'DOWN', Mon, process, C, _} -> ok after 2000 -> ?assert(false) end,
        ?assert(wait_until(fun() -> not counted(Db, C) end, 100))
    end).

%% 池がその接続を台の予算 N に数えている(born に在る。接続のプロセスの 'EXIT' で消え、数えが減る)。同じ VM の他の試しの接続の
%% 閉じが数えを動かすので、台全体の conns() でなく池の表で見る
counted(Db, Conn) ->
    case ets:lookup(dleam_pools, dleam_pool:pool_key(Db, <<"r">>)) of
        [{_, Pool}] -> try maps:is_key(Conn, maps:get(born, sys:get_state(Pool))) catch exit:_ -> false end;
        [] -> false
    end.

raw_idle_closed_by_peer_is_dropped_test() ->
    Base = begin registry(), dleam_pool:conns() end,
    with_conf(#{size => 2, core_conns => Base + 2}, fun() ->
        Db = uniq(<<"c1_unit_d">>),
        {ok, C, L, new} = dleam_pool:checkout_raw(Db, <<"r">>, 0),
        {S, Peer} = pair(),
        ok = dleam_rawconn:give(C, S, #{be_pid => 1, be_key => 2}),
        dleam_pool:checkin(L, clean, none),
        Mon = erlang:monitor(process, C),
        %% 核が遊ぶ接続を閉じた(57P05 の FATAL を送って閉じる形)
        ok = gen_tcp:send(Peer, <<"E">>),
        gen_tcp:close(Peer),
        receive {'DOWN', Mon, process, C, _} -> ok after 2000 -> ?assert(false) end,
        ?assert(wait_until(fun() -> dleam_pool:conns() =:= Base end, 100)),
        %% 次の借りは新しい接続
        {ok, C2, L2, new} = dleam_pool:checkout_raw(Db, <<"r">>, 0),
        ?assert(C2 =/= C),
        dleam_pool:checkin(L2, broken, none)
    end).
