%% DDL の口と、PG の中の上限が効いている database の見分けの単体試験(Postgres は要らない)。
%% 本物の台での分岐は CI の段 ddl(test/compat/ddl.mjs)で見る。
-module(dleam_ddl_test).
-include_lib("eunit/include/eunit.hrl").

%% dleam_patchset が無い台(素の PGDG)は、dleam.wal_rate が何であっても信じない(テナントが ALTER ROLE … SET で偽れる)
parse_mode_distrusts_plain_pg_test() ->
    ?assertEqual(guarded, dleam_ddl:parse_mode(undefined, <<"8MB">>)),
    ?assertEqual(guarded, dleam_ddl:parse_mode(<<>>, <<"8388608">>)).

parse_mode_reads_the_rate_test() ->
    P = <<"dleam-abc">>,
    %% SHOW の byte の表記・素の数・placeholder の文字列
    ?assertEqual(unguarded, dleam_ddl:parse_mode(P, <<"8MB">>)),
    ?assertEqual(unguarded, dleam_ddl:parse_mode(P, <<"512kB">>)),
    ?assertEqual(unguarded, dleam_ddl:parse_mode(P, <<"1000B">>)),
    ?assertEqual(unguarded, dleam_ddl:parse_mode(P, <<"1000">>)),
    ?assertEqual(unguarded, dleam_ddl:parse_mode(P, <<" 2 GB ">>)),
    %% 0・空・読めない・NULL・負は守りを外さない
    ?assertEqual(guarded, dleam_ddl:parse_mode(P, <<"0">>)),
    ?assertEqual(guarded, dleam_ddl:parse_mode(P, <<"0MB">>)),
    ?assertEqual(guarded, dleam_ddl:parse_mode(P, <<>>)),
    ?assertEqual(guarded, dleam_ddl:parse_mode(P, undefined)),
    ?assertEqual(guarded, dleam_ddl:parse_mode(P, <<"-5">>)),
    ?assertEqual(guarded, dleam_ddl:parse_mode(P, <<"fast">>)),
    ?assertEqual(guarded, dleam_ddl:parse_mode(P, <<"8 ZB">>)).

%% DDL の role は `<prefix><database>` だけ(is_role・役の名で選ぶ /v2・TCP のプールの枠)。
%% 便 D2a:/sql の長い締め切り・1 本の枠・長い statement_timeout は role でなく**接続の種類(Lane = ddl)**で決まる
ddl_role_test() ->
    ok = dleam_ddl:start(#{role_prefix => <<"dleam_ddl_">>, deadline_ms => 90000, base_deadline_ms => 11000,
                           statement_timeout_ms => 85000, concurrency => 1, ddl_target => ddl}),
    ?assert(dleam_ddl:is_role(<<"acme">>, <<"dleam_ddl_acme">>)),
    %% アプリの role・他のテナントの DDL の role・接頭辞だけ
    ?assertNot(dleam_ddl:is_role(<<"acme">>, <<"acme">>)),
    ?assertNot(dleam_ddl:is_role(<<"acme">>, <<"dleam_ddl_other">>)),
    ?assertNot(dleam_ddl:is_role(<<"acme">>, <<"dleam_ddl_">>)),
    ?assertEqual(1, dleam_ddl:pool_size(<<"acme">>, <<"dleam_ddl_acme">>, 2)),
    ?assertEqual(2, dleam_ddl:pool_size(<<"acme">>, <<"acme">>, 2)).

%% 接続の種類で決まる値:DDL の接続(ddl)だけ長い締め切り・1 本の枠・DDL の startup。role の名は見ない
ddl_lane_values_test() ->
    ok = dleam_ddl:start(#{role_prefix => <<"dleam_ddl_">>, deadline_ms => 90000, base_deadline_ms => 11000,
                           statement_timeout_ms => 85000, concurrency => 1, ddl_target => ddl}),
    ?assertEqual(79000, dleam_ddl:deadline_extra_ms(ddl)),
    ?assertEqual(0, dleam_ddl:deadline_extra_ms(dml)),
    ?assertEqual(1, dleam_ddl:lane_pool_size()),
    ?assertEqual(ddl, dleam_ddl:target(ddl, app)),
    ?assertEqual(app, dleam_ddl:target(dml, app)).

%% 便 D2a:/sql の締め切りは、確かな DDL を含む要求(DDL の接続で流れる)だけ延びる。DDL の role の名では決めない(Gleam の extern 先)
ddl_extra_ms_follows_the_statement_kind_test() ->
    ok = dleam_ddl:start(#{role_prefix => <<"dleam_ddl_">>, deadline_ms => 90000, base_deadline_ms => 11000,
                           statement_timeout_ms => 85000, concurrency => 1, ddl_target => ddl}),
    ?assertEqual(79000, dleam_ffi:ddl_extra_ms([<<"create table a(x int)">>])),
    ?assertEqual(79000, dleam_ffi:ddl_extra_ms([<<"select 1">>, <<"-- c\nalter table a add b int">>])),
    ?assertEqual(0, dleam_ffi:ddl_extra_ms([<<"select 1">>])),
    ?assertEqual(0, dleam_ffi:ddl_extra_ms([<<"create temp table t(x int)">>, <<"insert into t values (1)">>])),
    %% 確かでない語(DROP・DO)は DML の接続で始める(核の E2 で DDL の接続へ流し直す)ので、延ばさない
    ?assertEqual(0, dleam_ffi:ddl_extra_ms([<<"drop table a">>])),
    ?assertEqual(0, dleam_ffi:ddl_extra_ms([])).

%% 接続ごとの印は OS pid で覚える。覚えていない pid は undefined
mode_table_test() ->
    ok = dleam_ddl:start(#{role_prefix => <<"dleam_ddl_">>, deadline_ms => 1, base_deadline_ms => 1,
                           statement_timeout_ms => 1, concurrency => 1}),
    ?assertEqual(undefined, dleam_ddl:mode(4242)),
    ok = dleam_ddl:remember_mode(4242, unguarded),
    ?assertEqual(unguarded, dleam_ddl:mode(4242)),
    ok = dleam_ddl:remember_mode(4242, guarded),
    ?assertEqual(guarded, dleam_ddl:mode(4242)),
    ok = dleam_ddl:remember_mode(0, unguarded),
    ?assertEqual(undefined, dleam_ddl:mode(0)).
