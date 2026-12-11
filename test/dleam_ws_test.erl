%% 対話の口(dleam_ws)の単体試験(Postgres は要らない):startup の項目、patch の確かめ、frame の割り方、message の切り方、
%% 接続を伴わない枠の貸し出し(dleam_pool の slot)。
-module(dleam_ws_test).
-include_lib("eunit/include/eunit.hrl").

startup(KVs) -> iolist_to_binary([[K, 0, V, 0] || {K, V} <- KVs] ++ [0]).

startup_accepts_the_driver_items_test() ->
    {ok, P} = dleam_ws:parse_startup(startup([{<<"user">>, <<"t">>}, {<<"database">>, <<"d">>},
                                             {<<"client_encoding">>, <<"UTF8">>},
                                             {<<"application_name">>, <<"app">>},
                                             {<<"options">>, <<"-c search_path=x endpoint=ep-1">>}])),
    ?assertEqual(<<"t">>, maps:get(<<"user">>, P)),
    ?assertEqual(<<"d">>, maps:get(<<"database">>, P)).

startup_refuses_unknown_items_test() ->
    ?assertMatch({error, _}, dleam_ws:parse_startup(startup([{<<"user">>, <<"t">>}, {<<"DateStyle">>, <<"ISO">>}]))),
    ?assertMatch({error, _}, dleam_ws:parse_startup(startup([{<<"user">>, <<"t">>},
                                                             {<<"client_encoding">>, <<"LATIN1">>}]))),
    ?assertMatch({error, _}, dleam_ws:parse_startup(startup([{<<"database">>, <<"d">>}]))).

%% replication は項目として受け、値と口と role で見る(TCP の口の database を出口の role だけ。便 dleam-f1-front-tcp)
startup_takes_replication_as_an_item_test() ->
    {ok, P} = dleam_ws:parse_startup(startup([{<<"user">>, <<"t">>}, {<<"replication">>, <<"database">>}])),
    ?assertEqual(<<"database">>, maps:get(<<"replication">>, P)).

replication_only_logical_for_the_exit_role_on_the_tcp_port_test() ->
    ?assertEqual(<<>>, dleam_ws:replication_refusal(tcp, <<"database">>, <<"d1_exit">>, <<"d1">>)),
    [?assertNotEqual(<<>>, dleam_ws:replication_refusal(tcp, V, <<"d1_exit">>, <<"d1">>))
     || V <- [<<"true">>, <<"on">>, <<"yes">>, <<"1">>, <<"false">>, <<"Database">>, <<"DATABASE">>, <<" database">>,
              <<"database ">>, <<"t">>, <<"ON">>, <<"">>]],
    [?assertNotEqual(<<>>, dleam_ws:replication_refusal(tcp, <<"database">>, R, <<"d1">>))
     || R <- [<<"d1">>, <<"_exit">>, <<"d1_exit2">>, <<"postgres">>, <<"d1_EXIT">>]],
    ?assertNotEqual(<<>>, dleam_ws:replication_refusal(ws, <<"database">>, <<"d1_exit">>, <<"d1">>)).

%% 出口の role と database の組(r2 P1-3):他の database の出口の role、`_exit` で終わる database の所有 role は断る
replication_needs_the_exit_role_of_the_same_database_test() ->
    [?assertNotEqual(<<>>, dleam_ws:replication_refusal(tcp, <<"database">>, R, Db))
     || {R, Db} <- [{<<"d2_exit">>, <<"d1">>}, {<<"d1_exit">>, <<"d2">>}, {<<"d1_exit">>, <<"bench">>},
                    {<<"foo_exit">>, <<"foo_exit">>}, {<<"_exit">>, <<>>}, {<<"d1_exit_exit">>, <<"d1">>}]],
    ?assertEqual(<<>>, dleam_ws:replication_refusal(tcp, <<"database">>, <<"foo_exit_exit">>, <<"foo_exit">>)).

%% pg_settings の postmaster の行の値(素の PG と patch の無い build では行が無く NULL)
patch_check_needs_the_postmaster_guc_on_test() ->
    ?assert(dleam_ws:patch_ok(<<"on">>)),
    ?assertNot(dleam_ws:patch_ok(null)),
    ?assertNot(dleam_ws:patch_ok(<<"off">>)).

%% 本番の build には確かめを外す module が無い(gleam が src/ と test/ の .erl を shipment に入れるので、試験の build の
%% module は front/testbuild/ に置き、run.sh が写しにだけ足す)。この試験の build(gleam test)でも読み込めない
bypass_module_is_not_built_by_gleam_test() ->
    ?assertEqual(non_existing, code:which(dleam_ws_unpatched)),
    ?assertEqual({error, nofile}, code:ensure_loaded(dleam_ws_unpatched)).

frames_are_split_at_the_limit_test() ->
    ?assertEqual([<<"abc">>], dleam_ws:frames(<<"abc">>, 3)),
    ?assertEqual([<<"ab">>, <<"cd">>, <<"e">>], dleam_ws:frames(<<"abcde">>, 2)),
    Big = binary:copy(<<1>>, 2500000),
    Fs = dleam_ws:frames(Big, 1048576),
    ?assertEqual([1048576, 1048576, 402848], [byte_size(F) || F <- Fs]).

%% WebSocket の message の境と Postgres の message の境は一致しない:連ねた byte から切る
messages_are_cut_from_the_byte_stream_test() ->
    Q = <<$Q, 13:32, "select 1", 0>>,
    S = <<$S, 4:32>>,
    {Msgs, Rest} = dleam_ws:split_messages(<<Q/binary, S/binary, $Q, 0, 0>>, []),
    ?assertEqual([{$Q, <<"select 1", 0>>}, {$S, <<>>}], Msgs),
    ?assertEqual(<<$Q, 0, 0>>, Rest),
    {[], Part} = dleam_ws:split_messages(binary:part(Q, 0, 7), []),
    ?assertEqual(7, byte_size(Part)).

error_response_has_the_postgres_fields_test() ->
    E = dleam_ws:error_response(<<"FATAL">>, <<"08007">>, <<"m">>),
    {[{$E, Body}], <<>>} = dleam_ws:split_messages(E, []),
    ?assertEqual(<<"SFATAL", 0, "VFATAL", 0, "C08007", 0, "Mm", 0, 0>>, Body).

registry() ->
    case whereis(dleam_pool_registry) of
        undefined ->
            {ok, _} = dleam_pool:start_registry(#{size => 1, wait_ms => 200, idle_ms => 60000, auth_ttl_ms => 60000,
                                                  max_age_ms => 60000}),
            ok;
        _ -> ok
    end.

%% 接続を伴わない貸し出しは同じ枠を分け合う:1 枠なら 2 本目は待ちの後に busy、返せば次が取れる
slot_shares_the_tenant_limit_test() ->
    registry(),
    {ok, L1} = dleam_pool:checkout_slot(<<"ws_unit_db">>, <<"ws_unit_role">>),
    Self = self(),
    spawn(fun() -> Self ! {second, dleam_pool:checkout_slot(<<"ws_unit_db">>, <<"ws_unit_role">>)} end),
    receive {second, R} -> ?assertEqual({error, busy}, R) after 2000 -> ?assert(false) end,
    dleam_pool:checkin_slot(L1),
    timer:sleep(20),
    {ok, L2} = dleam_pool:checkout_slot(<<"ws_unit_db">>, <<"ws_unit_role">>),
    dleam_pool:checkin_slot(L2).

%% 借り手が返さずに落ちても枠は戻る
slot_returns_when_the_holder_dies_test() ->
    registry(),
    Self = self(),
    Pid = spawn(fun() -> {ok, _} = dleam_pool:checkout_slot(<<"ws_unit_db2">>, <<"r">>), Self ! got,
                         receive stop -> ok end end),
    receive got -> ok after 2000 -> ?assert(false) end,
    exit(Pid, kill),
    timer:sleep(50),
    {ok, L} = dleam_pool:checkout_slot(<<"ws_unit_db2">>, <<"r">>),
    dleam_pool:checkin_slot(L).

%% 往復の終わりの確かめを飛ばしてよいのは、何も commit していないと tag から言えるときだけ(柏木 ゲート 2 の P0)
rt(Start, Tags) ->
    #{start_tx => Start, ccs => length(Tags), last_tag => case Tags of [] -> <<>>; _ -> lists:last(Tags) end,
      may_commit => lists:any(fun(<<"COMMIT", _/binary>>) -> true; (T) -> lists:member(T, [<<"CALL">>, <<"DO">>]) end,
                              Tags)}.

check_rule_test() ->
    %% COMMIT・CALL・DO を見た往復は最後の tag に関わらず確かめる
    ?assert(dleam_ws:needs_check(rt($I, [<<"BEGIN">>, <<"INSERT 0 1">>, <<"COMMIT">>, <<"ROLLBACK">>]))),
    ?assert(dleam_ws:needs_check(rt($I, [<<"CALL">>, <<"ROLLBACK">>]))),
    ?assert(dleam_ws:needs_check(rt($I, [<<"DO">>, <<"ROLLBACK">>]))),
    ?assert(dleam_ws:needs_check(rt($T, [<<"COMMIT">>]))),
    %% 壊れた取引から:ROLLBACK 1 つだけは飛ばす。続けて書けば確かめる
    ?assertNot(dleam_ws:needs_check(rt($E, [<<"ROLLBACK">>]))),
    ?assert(dleam_ws:needs_check(rt($E, [<<"ROLLBACK">>, <<"INSERT 0 1">>]))),
    ?assert(dleam_ws:needs_check(rt($E, [<<"ROLLBACK">>, <<"INSERT 0 1">>, <<"ROLLBACK">>]))),
    %% 取引の外・取引の中:最後の ROLLBACK がそこまでを戻す。CommandComplete が無ければ何も走っていない
    ?assertNot(dleam_ws:needs_check(rt($T, [<<"INSERT 0 1">>, <<"ROLLBACK">>]))),
    ?assertNot(dleam_ws:needs_check(rt($I, []))),
    ?assert(dleam_ws:needs_check(rt($I, [<<"SELECT 1">>]))),
    ?assert(dleam_ws:needs_check(rt($T, [<<"ROLLBACK">>, <<"INSERT 0 1">>]))).

%% 便 Q6:backend の idle_in_transaction_session_timeout(後ろの守り)は、核の席の待ち(12-10 13:48:23Z の tyotn9hbytj で 7.9 秒)を
%% 越える幅を前段の idle_in_tx_ms(client の沈黙の上限)の上に持つ。前の +1 秒は 6 秒で、取引の途中の pgbench 4 本を 25P03 で落とした
backend_idle_margin_outlasts_seat_waits_test() ->
    SeatWaitSeenMs = 7923,
    [?assert(dleam_ws:backend_idle_in_tx_ms(#{idle_in_tx_ms => I}) - I > 4 * SeatWaitSeenMs) || I <- [1500, 5000, 60000]],
    ?assertEqual(65000, dleam_ws:backend_idle_in_tx_ms(#{idle_in_tx_ms => 5000})).

%% 便 Q11r:新しい接続の確かめは、startup の ParameterStatus が読みだけでも受けの間でもなく、台の patch を覚えていれば pg_settings を
%% 引かない(冷えた catcache の view の走査が前段↔核の段の最大、Q11)。読みだけの時は full で source を読み分ける(ゲート 2 r1 の P1-2)。
%% 壊し:session_check_query/2 の Light を常に false にした src(light の項が落ちる)、ParameterStatus を見ずに常に true(full の項が落ちる)
session_check_skips_pg_settings_when_startup_says_writable_test() ->
    Off = #{<<"default_transaction_read_only">> => <<"off">>, <<"in_hot_standby">> => <<"off">>},
    Text = fun({Shape, Q}) -> {Shape, iolist_to_binary(Q)} end,
    {light, L} = Text(dleam_ws:session_check_query(Off, true)),
    ?assertEqual(nomatch, binary:match(L, <<"pg_settings">>)),
    %% 軽い形でも recovery・socket だけの server・同期の受け手の名・印は問う(列は 5 つのまま)
    [?assertNotEqual(nomatch, binary:match(L, W)) || W <- [<<"pg_is_in_recovery()">>, <<"listen_addresses">>,
                                                            <<"synchronous_standby_names">>, <<"dleam_patchset">>, <<"dleam.wal_rate">>]],
    ?assertMatch({light, _}, dleam_ws:session_check_query(Off, false)),
    %% 読みだけ(柵か、テナントの ALTER DATABASE/ROLE か)・受けの間・ParameterStatus が無い(PG 13 以前)・patch を覚えていない → full
    Full = [Off#{<<"default_transaction_read_only">> := <<"on">>}, Off#{<<"in_hot_standby">> := <<"on">>},
            maps:remove(<<"default_transaction_read_only">>, Off), maps:remove(<<"in_hot_standby">>, Off), #{}],
    [begin
         {full, F} = Text(dleam_ws:session_check_query(P, true)),
         ?assertNotEqual(nomatch, binary:match(F, <<"'configuration file'">>)),
         ?assertNotEqual(nomatch, binary:match(F, <<"dleam.protect_synchronous_commit">>))
     end || P <- Full],
    ?assertMatch({full, _}, dleam_ws:session_check_query(Off, undefined)).

%% 便 Q11r:池へ入れる前の核の CPU の問いと戻しは 1 つの simple Query(往復 1 つ)。壊し:adopt_query(core, true) を CPU の問いだけにした src
adopt_reads_cpu_and_resets_in_one_query_test() ->
    Q = dleam_ws:adopt_query(core, true),
    ?assertMatch({_, _}, binary:match(Q, <<"dleam.backend_cpu_ns">>)),
    ?assertMatch({_, _}, binary:match(Q, <<"SET SESSION AUTHORIZATION DEFAULT; RESET ROLE; RESET ALL">>)),
    %% CPU の文が先(1 行目の答えが CPU)
    {C, _} = binary:match(Q, <<"dleam.backend_cpu_ns">>),
    {R, _} = binary:match(Q, <<"RESET ALL">>),
    ?assert(C < R),
    ?assertEqual(nomatch, binary:match(dleam_ws:adopt_query(core, false), <<"RESET">>)),
    ?assertEqual(<<"SET SESSION AUTHORIZATION DEFAULT; RESET ROLE; RESET ALL">>, dleam_ws:adopt_query(pg, true)),
    ?assertEqual(none, dleam_ws:adopt_query(pg, false)).

options_are_capped_like_the_startup_items_test() ->
    Caps = #{<<"statement_timeout">> => 10000, <<"idle_in_transaction_session_timeout">> => 6000},
    ?assertEqual([{<<"statement_timeout">>, <<"10000">>}, {<<"idle_in_transaction_session_timeout">>, <<"6000">>},
                  {<<"search_path">>, <<"x">>}, {<<"statement_timeout">>, <<"500">>}],
                 dleam_ws:cap_options(<<"-c statement_timeout=0 --idle-in-transaction-session-timeout=99999999 "
                                        "-csearch_path=x endpoint=ep-1 -c statement_timeout=500">>, Caps)).

%% replication の session の message の切れ目(便 dleam-x1c-front-exit r2 の repl_idle):頭が割れて届く形・本文が割れて
%% 届く形・1 回に複数の message
msg_scan_test() ->
    Z = <<$Z, 5:32, $I>>,
    C = <<$C, 13:32, "SELECT 1", 0>>,
    D = <<$d, 8:32, "abcd">>,
    ?assertEqual({{0, <<>>, $Z}, 2}, dleam_ws:msg_scan(<<C/binary, Z/binary>>, {0, <<>>, 0}, 0)),
    %% 頭が 2 回に割れる
    {S1, 0} = dleam_ws:msg_scan(<<$Z, 0, 0>>, {0, <<>>, 0}, 0),
    ?assertEqual({0, <<$Z, 0, 0>>, 0}, S1),
    {S2, 0} = dleam_ws:msg_scan(<<0, 5>>, S1, 0),
    ?assertEqual({1, <<>>, $Z}, S2),
    ?assertEqual({{0, <<>>, $Z}, 1}, dleam_ws:msg_scan(<<$I>>, S2, 0)),
    %% 本文が割れる(CopyData の途中では流していない間にならない)
    {S3, 0} = dleam_ws:msg_scan(binary:part(D, 0, 7), {0, <<>>, $Z}, 0),
    ?assertEqual({2, <<>>, $d}, S3),
    ?assertEqual({{0, <<>>, $Z}, 2}, dleam_ws:msg_scan(<<"cd", Z/binary>>, S3, 0)),
    %% 本文の無い message(長さ 4)
    ?assertEqual({{0, <<>>, $c}, 1}, dleam_ws:msg_scan(<<$c, 4:32>>, {0, <<>>, 0}, 0)).
