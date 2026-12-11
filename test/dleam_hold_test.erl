%% 貸さない session(dleam_hold)の単体試験(Postgres は要らない)。便 CXr2:DDL の role の TCP の session を開く判定。
%% gleam test の build には試験の module(dleam_ws_unpatched)が無いので、ここの判定は本番の build と同じ
-module(dleam_hold_test).
-include_lib("eunit/include/eunit.hrl").

ddl(Engine) -> #{ddl_tcp => true, engine => Engine}.

%% 核の台(engine = core)は dleam.wal_rate が無くても(guarded)開く:核がテナントの WAL の帯域をホストで掛けている
ddl_tcp_opens_on_the_core_test() ->
    ?assertEqual({ok, guarded}, dleam_hold:checks(ddl(core), {ok, guarded})),
    ?assertEqual({ok, unguarded}, dleam_hold:checks(ddl(core), {ok, unguarded})).

%% 素の PG の台(engine = pg)は今のまま:dleam.wal_rate が効いていない database は 0A000
ddl_tcp_is_refused_on_pg_without_the_wal_rate_test() ->
    ?assertEqual(non_existing, code:which(dleam_ws_unpatched)),
    ?assertMatch({fatal, <<"0A000">>, _}, dleam_hold:checks(ddl(pg), {ok, guarded})),
    ?assertEqual({ok, unguarded}, dleam_hold:checks(ddl(pg), {ok, unguarded})),
    %% engine の無い state は pg と同じ扱い(核と見ない)
    ?assertMatch({fatal, <<"0A000">>, _}, dleam_hold:checks(#{ddl_tcp => true}, {ok, guarded})).

%% DDL の role でない session・確かめの断りは素通り
other_sessions_pass_through_test() ->
    ?assertEqual({ok, guarded}, dleam_hold:checks(#{ddl_tcp => false, engine => pg}, {ok, guarded})),
    ?assertEqual({fatal, <<"57P03">>, <<"x">>}, dleam_hold:checks(ddl(core), {fatal, <<"57P03">>, <<"x">>})).
