%% 予約名の判定の単体試験(Postgres は要らない)。本物の口での断りは CI の段 reserved(test/compat/reserved.mjs)。
-module(dleam_reserved_test).
-include_lib("eunit/include/eunit.hrl").

setup() ->
    ok = dleam_ddl:start(#{role_prefix => <<"dleam_ddl_">>, deadline_ms => 90000, base_deadline_ms => 11000,
                           statement_timeout_ms => 85000, concurrency => 1, ddl_target => ddl}).

reserved_databases_test() ->
    [?assert(dleam_reserved:database(N)) || N <- [<<"postgres">>, <<"template0">>, <<"template1">>, <<"dleam_meter">>,
                                                  <<"dleam_x">>, <<"pg_catalog">>, <<"autoctl">>, <<"autoctl_node">>,
                                                  <<"pgautofailover">>, <<"pgautofailover_monitor">>]],
    %% 大文字は畳む
    [?assert(dleam_reserved:database(N)) || N <- [<<"Dleam_meter">>, <<"DLEAM_METER">>, <<"POSTGRES">>, <<"Template1">>,
                                                  <<"PG_x">>, <<"AutoCtl">>]].

tenant_names_pass_test() ->
    [?assertNot(dleam_reserved:database(N)) || N <- [<<"index_db">>, <<"acme">>, <<"bench">>, <<"template">>,
                                                    <<"template2">>, <<"dleam">>, <<"dleamx">>, <<"pgx">>, <<"pg">>,
                                                    <<"postgres2">>, <<"postgre">>, <<"my_postgres">>, <<"autoc">>]],
    [?assertNot(dleam_reserved:role(N)) || N <- [<<"t_index">>, <<"acme">>, <<"app">>, <<"dleam">>, <<"pgx">>,
                                                 <<"postgres1">>]].

reserved_roles_test() ->
    [?assert(dleam_reserved:role(N)) || N <- [<<"postgres">>, <<"Postgres">>, <<"pg_read_all_stats">>, <<"dleam_meter">>,
                                              <<"dleam_sampler">>, <<"dleam_probe">>, <<"dleam_ddl_acme">>,
                                              <<"autoctl_node">>, <<"pgautofailover_monitor">>]].

%% 断る理由:正しい組は空、予約は文言
refusal_test() ->
    setup(),
    ?assertEqual(<<>>, dleam_reserved:refusal(<<"index_db">>, <<"t_index">>)),
    ?assertMatch(<<"dleam: the database name is reserved", _/binary>>, dleam_reserved:refusal(<<"dleam_meter">>, <<"dleam_meter">>)),
    ?assertMatch(<<"dleam: the database name is reserved", _/binary>>, dleam_reserved:refusal(<<"postgres">>, <<"postgres">>)),
    ?assertMatch(<<"dleam: the database name is reserved", _/binary>>, dleam_reserved:refusal(<<"template1">>, <<"t_index">>)),
    ?assertMatch(<<"dleam: the database name is reserved", _/binary>>, dleam_reserved:refusal(<<"Dleam_meter">>, <<"t_index">>)),
    ?assertMatch(<<"dleam: the role name is reserved", _/binary>>, dleam_reserved:refusal(<<"index_db">>, <<"dleam_sampler">>)),
    ?assertMatch(<<"dleam: the role name is reserved", _/binary>>, dleam_reserved:refusal(<<"index_db">>, <<"postgres">>)),
    ?assertMatch(<<"dleam: the role name is reserved", _/binary>>, dleam_reserved:refusal(<<"index_db">>, <<"PG_monitor">>)).

%% DDL の口の role は、その database の分だけ通す(他のテナントの DDL の role・予約の database の分は断る)
ddl_role_exempt_test() ->
    setup(),
    ?assertEqual(<<>>, dleam_reserved:refusal(<<"index_db">>, <<"dleam_ddl_index_db">>)),
    ?assertMatch(<<"dleam: the role name is reserved", _/binary>>, dleam_reserved:refusal(<<"index_db">>, <<"dleam_ddl_acme">>)),
    ?assertMatch(<<"dleam: the role name is reserved", _/binary>>, dleam_reserved:refusal(<<"index_db">>, <<"Dleam_ddl_index_db">>)),
    ?assertMatch(<<"dleam: the database name is reserved", _/binary>>,
                 dleam_reserved:refusal(<<"dleam_meter">>, <<"dleam_ddl_dleam_meter">>)),
    ?assertMatch(<<"dleam: the database name is reserved", _/binary>>,
                 dleam_reserved:refusal(<<"postgres">>, <<"dleam_ddl_postgres">>)).

%% 出口の role(`<database>_exit`)は普通の SQL の session で断る(sql_refusal/2、便 dleam-x1c-front-exit)。
%% refusal/2(replication = database の session が見る)は出口の role を断らない
exit_role_test() ->
    setup(),
    Exit = <<"dleam: the exit role is for logical replication only">>,
    ?assertEqual(Exit, dleam_reserved:sql_refusal(<<"d1">>, <<"d1_exit">>)),
    ?assertEqual(Exit, dleam_reserved:sql_refusal(<<"d1">>, <<"D1_EXIT">>)),
    ?assertEqual(<<>>, dleam_reserved:refusal(<<"d1">>, <<"d1_exit">>)),
    %% テナントの正しい組・DDL の口の role は通す。名に _exit を含むテナント(`x_exit` の所有 role)も通す
    ?assertEqual(<<>>, dleam_reserved:sql_refusal(<<"d1">>, <<"d1">>)),
    ?assertEqual(<<>>, dleam_reserved:sql_refusal(<<"index_db">>, <<"dleam_ddl_index_db">>)),
    ?assertEqual(<<>>, dleam_reserved:sql_refusal(<<"x_exit">>, <<"x_exit">>)),
    ?assertEqual(Exit, dleam_reserved:sql_refusal(<<"x_exit">>, <<"x_exit_exit">>)),
    %% 他の database の出口の role も断る(database に依らず `_exit` で終わる名。柏木 gate2 r1 P1-1、鷹野の決め)
    ?assertEqual(Exit, dleam_reserved:sql_refusal(<<"d1">>, <<"d2_exit">>)),
    ?assertEqual(Exit, dleam_reserved:sql_refusal(<<"d2">>, <<"D1_Exit">>)),
    ?assertEqual(Exit, dleam_reserved:sql_refusal(<<"x_exit">>, <<"y_exit">>)),
    ?assertEqual(Exit, dleam_reserved:sql_refusal(<<"d1">>, <<"_exit">>)),
    ?assert(dleam_reserved:exit_role(<<>>, <<"d1_exit">>)),
    %% 他の database の DDL の口の role は予約名(dleam_)の断りが先
    ?assertMatch(<<"dleam: the role name is reserved", _/binary>>,
                 dleam_reserved:sql_refusal(<<"d1">>, <<"dleam_ddl_x_exit">>)),
    ?assertEqual(<<>>, dleam_reserved:sql_refusal(<<"x_exit">>, <<"dleam_ddl_x_exit">>)),
    %% `_exit` を含むが終わらない名は通す
    ?assertEqual(<<>>, dleam_reserved:sql_refusal(<<"d1">>, <<"d1_exits">>)),
    ?assertEqual(<<>>, dleam_reserved:sql_refusal(<<"d1">>, <<"exit">>)),
    %% 予約名が先(予約の database の出口の名も予約の文言)
    ?assertMatch(<<"dleam: the database name is reserved", _/binary>>,
                 dleam_reserved:sql_refusal(<<"dleam_meter">>, <<"dleam_meter_exit">>)).
