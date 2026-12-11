%% 経路表の写しの単体試験(DO も Postgres も要らない)。本物の 2 クラスタでの確かめは CI の段 route(test/compat/route.mjs)。
-module(dleam_route_test).
-include_lib("eunit/include/eunit.hrl").

setup() ->
    dleam_route:setup_tables(),
    persistent_term:put(dleam_route_on, true),
    persistent_term:put(dleam_route_conf, conf(#{})),
    ets:insert(dleam_route_tab, {'$version', -1}),
    ets:delete(dleam_route_tab, '$generation'),
    ets:delete(dleam_route_tab, '$clusters'),
    ets:delete(dleam_route_tab, '$tls'),
    %% 写しは今確かめた(古い写しの 503 は stale_copy_test で見る)
    ets:insert(dleam_route_tab, {'$confirmed', erlang:system_time(millisecond)}),
    dleam_route:apply_diff(#{<<"version">> => 0, <<"full">> => true, <<"tenants">> => []}).

conf(Over) ->
    maps:merge(#{cluster => <<"c1">>, clusters => #{<<"c2">> => <<"https://c2/sql">>},
                 id_domain => <<"dleam.io">>, retry_after_s => 30, stale_retry_after_s => 5, ping_ms => 30000,
                 poll_ms => 60000}, Over).

row(Db, Owner, State, Id, Fence) ->
    #{<<"database">> => Db, <<"role">> => Db, <<"owner">> => Owner, <<"state">> => State, <<"tenant_id">> => Id,
      <<"fence">> => case Fence of none -> null; F -> #{<<"id">> => F} end}.

lookup_and_versions_test() ->
    setup(),
    %% 表に無い database は今のクラスタのもの(admit は owned)
    ?assertEqual(none, dleam_route:lookup(<<"index_db">>)),
    {owned, T0} = dleam_route:admit(<<"index_db">>, 0, http),
    dleam_route:leave(T0),
    applied = dleam_route:apply_diff(#{<<"version">> => 3, <<"tenants">> =>
                                           [row(<<"a">>, <<"c1">>, <<"owned">>, <<"ida">>, none),
                                            row(<<"b">>, <<"c2">>, <<"owned">>, <<"idb">>, none)]}),
    ?assertEqual({owned, none}, dleam_route:lookup(<<"a">>)),
    ?assertEqual({moved, <<"c2">>}, dleam_route:lookup(<<"b">>)),
    ?assertMatch({moved, <<"c2">>, <<"https://c2/sql">>, 3}, dleam_route:admit(<<"b">>, 0, http)),
    %% 古い版の差分は捨てる(遅れて届いた応答で戻さない)。全表でも捨てる
    stale = dleam_route:apply_diff(#{<<"version">> => 2, <<"full">> => true, <<"tenants">> => []}),
    ?assertEqual({owned, none}, dleam_route:lookup(<<"a">>)),
    %% tombstone で消える
    applied = dleam_route:apply_diff(#{<<"version">> => 4, <<"tenants">> =>
                                           [#{<<"database">> => <<"a">>, <<"deleted">> => true}]}),
    ?assertEqual(none, dleam_route:lookup(<<"a">>)),
    ?assertEqual(4, dleam_route:version()).

fenced_waits_until_deadline_test() ->
    setup(),
    applied = dleam_route:apply_diff(#{<<"version">> => 5, <<"tenants">> =>
                                           [row(<<"f">>, <<"c1">>, <<"fenced">>, <<"idf">>, <<"F1">>)]}),
    T0 = erlang:monotonic_time(millisecond),
    ?assertEqual({fence_timeout, 30}, dleam_route:admit(<<"f">>, T0 + 100, http)),
    ?assert(erlang:monotonic_time(millisecond) - T0 >= 100),
    %% 待っている間に版が上がり、持ち主が替われば新しい持ち主へ回す
    spawn(fun() ->
                  timer:sleep(50),
                  dleam_route:apply_diff(#{<<"version">> => 6, <<"tenants">> =>
                                               [row(<<"f">>, <<"c2">>, <<"owned">>, <<"idf">>, none)]})
          end),
    ?assertMatch({moved, <<"c2">>, _, 6}, dleam_route:admit(<<"f">>, erlang:monotonic_time(millisecond) + 2000, http)).

%% 便 Td:消しの柵(DO の行の `fence.to` が null、console の db_delete)の下でも、当社の署名の台帳の drop(Kind = drop)だけは待たずに通す。
%% 同じ柵の下の客の要求(http・/v2 と TCP の ws)は今のまま締め切りまで待って fence_timeout。移しの柵(`to` が名)・`to` の無い行の下の drop は待つ。
%% 行の形は DO の行のまま(`fence` は {id, to, set_at, drained_at, drained_by}。時刻は route/src/index.js の toISOString の字)
fence_row(Db, Owner, Id, FenceId, To) ->
    #{<<"database">> => Db, <<"role">> => Db, <<"owner">> => Owner, <<"state">> => <<"fenced">>, <<"tenant_id">> => Id,
      <<"reserved_by">> => <<"console">>,
      <<"fence">> => #{<<"id">> => FenceId, <<"to">> => To, <<"set_at">> => <<"2026-11-28T03:40:00.000Z">>,
                       <<"drained_at">> => <<"2026-11-28T03:40:00.100Z">>, <<"drained_by">> => <<"c1">>}}.

release_fence_lets_only_drop_test() ->
    setup(),
    applied = dleam_route:apply_diff(#{<<"version">> => 7, <<"tenants">> =>
                                           [fence_row(<<"gone">>, <<"c1">>, <<"idg">>, <<"F1">>, null),
                                            fence_row(<<"mv">>, <<"c1">>, <<"idm">>, <<"F2">>, <<"c2">>),
                                            fence_row(<<"theirs">>, <<"c2">>, <<"idt">>, <<"F3">>, null),
                                            row(<<"nofield">>, <<"c1">>, <<"fenced">>, <<"idn">>, <<"F4">>)]}),
    %% 消しの柵:drop は締め切りの済んだ時刻でも通り(待たない)、走っている表に印が残る(drainer が drop の終わりを待つ)
    {owned, T} = dleam_route:admit(<<"gone">>, erlang:monotonic_time(millisecond), drop),
    ?assertMatch([_], ets:lookup(dleam_route_inflight, T)),
    dleam_route:leave(T),
    ?assertEqual([], ets:lookup(dleam_route_inflight, T)),
    %% 同じ柵の下の客の要求は締め切りまで待って fence_timeout(/sql・/v2 と TCP の session)
    D = fun() -> erlang:monotonic_time(millisecond) + 100 end,
    ?assertEqual({fence_timeout, 30}, dleam_route:admit(<<"gone">>, D(), http)),
    ?assertEqual({unavailable, <<"the tenant is being moved to another cluster">>}, dleam_route:ws_admit(<<"gone">>, D())),
    %% 移しの柵の下の drop は待つ(dleam_screen が 503 moving にする)
    ?assertEqual({fence_timeout, 30}, dleam_route:admit(<<"mv">>, D(), drop)),
    %% `to` の無い行(DO の行の形でない)は消しの柵と見ない
    ?assertEqual({fence_timeout, 30}, dleam_route:admit(<<"nofield">>, D(), drop)),
    %% 他のクラスタが持ち主の消しの柵は moved のまま(drop は other_cluster)
    ?assertMatch({moved, <<"c2">>, _, 7}, dleam_route:admit(<<"theirs">>, D(), drop)),
    %% 待たされた要求の印は残らない
    ?assertEqual([], [K || {{Db, _, _} = K, _} <- ets:tab2list(dleam_route_inflight),
                           lists:member(Db, [<<"gone">>, <<"mv">>, <<"nofield">>, <<"theirs">>])]),
    %% 柵が外れれば(console の db_release の後の tombstone)表に無い database として通る
    applied = dleam_route:apply_diff(#{<<"version">> => 8, <<"tenants">> =>
                                           [#{<<"database">> => <<"gone">>, <<"deleted">> => true}]}),
    {owned, T2} = dleam_route:admit(<<"gone">>, 0, http),
    dleam_route:leave(T2).

host_id_test() ->
    setup(),
    applied = dleam_route:apply_diff(#{<<"version">> => 7, <<"tenants">> =>
                                           [row(<<"shop">>, <<"c1">>, <<"owned">>, <<"k3j9">>, none)]}),
    ?assertEqual({ok, <<"k3j9">>}, dleam_route:tenant_id_of(<<"K3J9.dleam.io:443">>, <<"dleam.io">>)),
    ?assertEqual(malformed, dleam_route:tenant_id_of(<<"x.k3j9.dleam.io">>, <<"dleam.io">>)),
    ?assertEqual(malformed, dleam_route:tenant_id_of(<<"dleam.io">>, <<"dleam.io">>)),
    ?assertEqual(error, dleam_route:tenant_id_of(<<"dleam.yumemism.com">>, <<"dleam.io">>)),
    ?assertEqual(error, dleam_route:tenant_id_of(<<"xdleam.io">>, <<"dleam.io">>)),
    Conn = fun(H) -> <<"postgresql://shop:pw@", H/binary, "/shop">> end,
    ?assertNot(dleam_route:host_refusal(<<"k3j9.dleam.io">>, Conn(<<"k3j9.dleam.io">>), <<"shop">>)),
    %% 今の形(host を見ない)はそのまま
    ?assertNot(dleam_route:host_refusal(<<"dleam.yumemism.com">>, Conn(<<"dleam.yumemism.com">>), <<"shop">>)),
    ?assertNot(dleam_route:host_refusal(<<"dleam.yumemism.com">>, Conn(<<"dleam.yumemism.com">>), <<"other">>)),
    %% 無い id・他のテナントの id・接続文字列の host の id の食い違い
    ?assert(dleam_route:host_refusal(<<"nope.dleam.io">>, Conn(<<"x">>), <<"shop">>)),
    ?assert(dleam_route:host_refusal(<<"k3j9.dleam.io">>, Conn(<<"x">>), <<"other">>)),
    ?assert(dleam_route:host_refusal(<<"dleam.yumemism.com">>, Conn(<<"nope.dleam.io">>), <<"shop">>)).

%% 便 dleam-r3b(P1-5):id_domain の下で `<id>.<id_domain>` の 1 段でない名は、HTTP の Host でも接続文字列の host でも
%% 断る。id_domain の外の名(`xdleam.io` も)は今までどおり照らさない
host_id_malformed_test() ->
    setup(),
    applied = dleam_route:apply_diff(#{<<"version">> => 7, <<"tenants">> =>
                                           [row(<<"shop">>, <<"c1">>, <<"owned">>, <<"k3j9">>, none)]}),
    Conn = fun(H) -> <<"postgresql://shop:pw@", H/binary, "/shop">> end,
    Odd = [<<"dleam.io">>, <<"DLEAM.IO.">>, <<"dleam.io:443">>, <<".dleam.io">>, <<"a.b.dleam.io">>, <<"k3j9.x.dleam.io">>,
           <<"X.K3J9.DLEAM.IO">>, <<"a.b.dleam.io.">>, <<"..dleam.io">>],
    [?assertEqual(malformed, dleam_route:tenant_id_of(H, <<"dleam.io">>)) || H <- Odd],
    [?assert(dleam_route:host_refusal(H, Conn(<<"k3j9.dleam.io">>), <<"shop">>)) || H <- Odd],
    [?assert(dleam_route:host_refusal(<<"k3j9.dleam.io">>, Conn(H), <<"shop">>)) || H <- Odd, binary:match(H, <<":">>) =:= nomatch],
    [?assert(dleam_route:host_refusal(H, Conn(<<"dleam.yumemism.com">>), <<"legacy">>)) || H <- Odd],
    [?assertEqual(<<"-.dleam.io">>, dleam_route:peer_host(H)) || H <- Odd],
    [?assert(dleam_route:host_refusal(dleam_route:peer_host(H), <<>>, <<"shop">>)) || H <- Odd],
    ?assertNot(dleam_route:host_refusal(<<"xdleam.io">>, Conn(<<"xdleam.io">>), <<"legacy">>)),
    ?assertEqual(<<>>, dleam_route:peer_host(<<"xdleam.io">>)),
    ?assertNot(dleam_route:host_refusal(<<"dleam.yumemism.com">>, Conn(<<"dleam.yumemism.com">>), <<"legacy">>)).

%% 終わったプロセスの印(/v2 の session・kill したクエリのプロセス)は prune/0 で消え、生きている印は残る
prune_test() ->
    setup(),
    Dead = spawn(fun() -> ok end),
    Mon = erlang:monitor(process, Dead),
    receive {'DOWN', Mon, process, Dead, _} -> ok end,
    ets:insert(dleam_route_inflight, {{<<"w">>, Dead, make_ref()}, ws}),
    ets:insert(dleam_route_running, {Dead, <<"w">>, self()}),
    {owned, Live} = dleam_route:admit(<<"w">>, 0, http),
    ok = dleam_route:prune(),
    ?assertEqual([{Live, http}], ets:match_object(dleam_route_inflight, {{<<"w">>, '_', '_'}, '_'})),
    ?assertEqual([], ets:lookup(dleam_route_running, Dead)),
    dleam_route:leave(Live).

%% P1-8:host の末尾の `.`(FQDN の形)も同じ id として照らす
trailing_dot_test() ->
    setup(),
    applied = dleam_route:apply_diff(#{<<"version">> => 7, <<"tenants">> =>
                                           [row(<<"shop">>, <<"c1">>, <<"owned">>, <<"k3j9">>, none)]}),
    ?assertEqual({ok, <<"k3j9">>}, dleam_route:tenant_id_of(<<"k3j9.dleam.io.">>, <<"dleam.io">>)),
    ?assertEqual({ok, <<"k3j9">>}, dleam_route:tenant_id_of(<<"k3j9.dleam.io.:443">>, <<"dleam.io">>)),
    Conn = fun(H) -> <<"postgresql://shop:pw@", H/binary, "/shop">> end,
    ?assert(dleam_route:host_refusal(<<"nope.dleam.io.">>, Conn(<<"x">>), <<"shop">>)),
    ?assert(dleam_route:host_refusal(<<"x">>, Conn(<<"nope.dleam.io.">>), <<"shop">>)),
    ?assertNot(dleam_route:host_refusal(<<"k3j9.dleam.io.">>, Conn(<<"k3j9.dleam.io.">>), <<"shop">>)).

%% 便 dleam-r3-names:/v2 の session を台の間で回すとき照らす台へ運ぶ host。照らす形でなければ運ばない、id の字でなければ
%% どの行にも当たらない `-`、空白・改行を 1 行目に載せない。運んだ host は照らす台で同じ答えになる
peer_host_test() ->
    setup(),
    applied = dleam_route:apply_diff(#{<<"version">> => 7, <<"tenants">> =>
                                           [row(<<"shop">>, <<"c1">>, <<"owned">>, <<"k3j9">>, none)]}),
    ?assertEqual(<<>>, dleam_route:peer_host(<<"dleam.yumemism.com">>)),
    ?assertEqual(<<>>, dleam_route:peer_host(<<"127.0.0.1:55821">>)),
    ?assertEqual(<<"-.dleam.io">>, dleam_route:peer_host(<<"x.k3j9.dleam.io">>)),
    ?assertEqual(<<"k3j9.dleam.io">>, dleam_route:peer_host(<<"K3J9.dleam.io:443">>)),
    ?assertEqual(<<"k3j9.dleam.io">>, dleam_route:peer_host(<<"k3j9.dleam.io.">>)),
    ?assertEqual(<<"-.dleam.io">>, dleam_route:peer_host(<<"k3 j9.dleam.io">>)),
    ?assertEqual(<<"-.dleam.io">>, dleam_route:peer_host(<<"k3j9\n.dleam.io">>)),
    ?assertEqual(<<"-.dleam.io">>, dleam_route:peer_host(<<(binary:copy(<<"a">>, 33))/binary, ".dleam.io">>)),
    ?assertNot(dleam_route:host_refusal(dleam_route:peer_host(<<"k3j9.dleam.io">>), <<>>, <<"shop">>)),
    ?assert(dleam_route:host_refusal(dleam_route:peer_host(<<"k3j8.dleam.io">>), <<>>, <<"shop">>)),
    ?assert(dleam_route:host_refusal(dleam_route:peer_host(<<"k3 j9.dleam.io">>), <<>>, <<"shop">>)),
    %% id_domain の無い設定は運ばない
    persistent_term:put(dleam_route_conf, conf(#{id_domain => <<>>})),
    ?assertEqual(<<>>, dleam_route:peer_host(<<"k3j9.dleam.io">>)),
    persistent_term:put(dleam_route_conf, conf(#{})).

%% P1-1:2 つ以上のクラスタの設定で、写しを 1 度も引けていない前段は、表に無いテナントも含めて全要求に 503
fail_closed_without_a_copy_test() ->
    setup(),
    ets:insert(dleam_route_tab, {'$version', -1}),
    ?assertMatch({route_stale, 5, _}, dleam_route:admit(<<"legacy">>, 0, http)),
    ?assertMatch({unavailable, _}, dleam_route:ws_admit(<<"legacy">>, 0)),
    %% 設定のクラスタが自分だけなら、今のまま流す
    persistent_term:put(dleam_route_conf, conf(#{clusters => #{<<"c1">> => <<"https://c1/sql">>}})),
    {owned, T} = dleam_route:admit(<<"legacy">>, 0, http),
    dleam_route:leave(T),
    persistent_term:put(dleam_route_conf, conf(#{})).

%% r2 のゲート 2 の P1-3:クラスタの間の口(route.listen、ROUTE_PEER=on)を持つ前段は、設定のクラスタが自分だけでも、
%% 写しを 1 度も引けていない間は全要求に 503(新しい台の前段が全部の database を自分のクラスタで流さない)。
%% 引けた後は 1 つのクラスタの扱い(表に無い database は自分のクラスタ)
peer_fail_closed_without_a_copy_test() ->
    setup(),
    Peer = conf(#{clusters => #{}, inbound => #{<<"host">> => <<"100.64.0.9">>, <<"port">> => 4446}}),
    persistent_term:put(dleam_route_conf, Peer),
    ets:insert(dleam_route_tab, {'$version', -1}),
    ?assertMatch({route_stale, 5, _}, dleam_route:admit(<<"legacy">>, 0, http)),
    ?assertMatch({unavailable, _}, dleam_route:ws_admit(<<"legacy">>, 0)),
    applied = dleam_route:apply_diff(#{<<"version">> => 3, <<"full">> => true, <<"tenants">> => []}),
    {owned, T} = dleam_route:admit(<<"legacy">>, 0, http),
    dleam_route:leave(T),
    persistent_term:put(dleam_route_conf, conf(#{})).

%% P1-1 → 便 R2(設計 27-router の (3)):ping_ms × 6 を超えて版を確かめられていない写しでは、最後の写しで柵の
%% 立っていた行だけ 503。柵の無い行(自分の持ち主・他のクラスタの持ち主)と表に無いテナントは最後の写しで回す
stale_copy_test() ->
    setup(),
    applied = dleam_route:apply_diff(#{<<"version">> => 8, <<"tenants">> =>
                                           [row(<<"a">>, <<"c1">>, <<"owned">>, <<"ida">>, none),
                                            row(<<"b">>, <<"c2">>, <<"owned">>, <<"idb">>, none),
                                            row(<<"f">>, <<"c1">>, <<"fenced">>, <<"idf">>, <<"F1">>),
                                            row(<<"g">>, <<"c2">>, <<"fenced">>, <<"idg">>, <<"F2">>)]}),
    Now = erlang:system_time(millisecond),
    ets:insert(dleam_route_tab, {'$confirmed', Now - 6 * 30000 - 1}),
    {owned, T} = dleam_route:admit(<<"a">>, 0, http),
    dleam_route:leave(T),
    ?assertMatch({moved, <<"c2">>, <<"https://c2/sql">>, 8}, dleam_route:admit(<<"b">>, 0, http)),
    {owned, T1} = dleam_route:admit(<<"legacy">>, 0, http),
    dleam_route:leave(T1),
    %% 柵の行は持ち主に寄らず、締め切りを待たずに 503 + Retry-After(stale_retry_after_s)
    ?assertMatch({route_stale, 5, _}, dleam_route:admit(<<"f">>, erlang:monotonic_time(millisecond) + 5000, http)),
    ?assertMatch({route_stale, 5, _}, dleam_route:admit(<<"g">>, erlang:monotonic_time(millisecond) + 5000, http)),
    ?assertMatch({unavailable, _}, dleam_route:ws_admit(<<"f">>, 0)),
    %% /v2 の session の印はプロセスが終わるまで残るので、終わるプロセスで見る(後の prune の試しに残さない)
    Self = self(),
    spawn(fun() -> Self ! {ws, dleam_route:ws_admit(<<"a">>, 0)} end),
    receive {ws, W} -> ?assertEqual(local, W) after 2000 -> error(no_ws_admit) end,
    %% 1 つのクラスタでは見ない(柵の行は今までどおり締め切りまで待つ)
    persistent_term:put(dleam_route_conf, conf(#{clusters => #{}})),
    ?assertEqual({fence_timeout, 30}, dleam_route:admit(<<"f">>, erlang:monotonic_time(millisecond), http)),
    persistent_term:put(dleam_route_conf, conf(#{})),
    %% 確かめ直せば柵の行は締め切りまで待つ(今の柵の振る舞い)
    ets:insert(dleam_route_tab, {'$confirmed', Now}),
    ?assertEqual({fence_timeout, 30}, dleam_route:admit(<<"f">>, erlang:monotonic_time(millisecond), http)).

%% 便 R2:クラスタの一覧と口は押し出し(差分・全表の clusters)から。届くまでは設定の route.clusters、front_url が null の
%% 名は設定の口。届いた一覧に無いクラスタ(退いた)は回す先から消え、設定に無いクラスタも口があれば回せる
pushed_clusters_test() ->
    setup(),
    ets:delete(dleam_route_tab, '$clusters'),
    ?assertEqual(#{<<"c2">> => <<"https://c2/sql">>}, dleam_route:clusters()),
    %% 設定が自分だけ(押し出しの前)の前段:c3 の行は口が無い
    persistent_term:put(dleam_route_conf, conf(#{clusters => #{}})),
    applied = dleam_route:apply_diff(#{<<"version">> => 10, <<"tenants">> =>
                                           [row(<<"x">>, <<"c3">>, <<"owned">>, <<"idx">>, none)]}),
    ?assertMatch({route_unavailable, _}, dleam_route:admit(<<"x">>, 0, http)),
    %% 押し出しに c3 の口が載ると、起こし直さずに c3 へ回す
    applied = dleam_route:apply_diff(#{<<"version">> => 11, <<"tenants">> => [],
                                       <<"clusters">> => [#{<<"name">> => <<"c1">>, <<"region">> => null, <<"front_url">> => null},
                                                          #{<<"name">> => <<"c3">>, <<"region">> => <<"iad">>,
                                                            <<"front_url">> => <<"https://c3:4446/sql">>}]}),
    ?assertMatch({moved, <<"c3">>, <<"https://c3:4446/sql">>, 11}, dleam_route:admit(<<"x">>, 0, http)),
    %% 2 つ以上のクラスタになったので写しの古さを見る(柵の行だけ)
    ets:insert(dleam_route_tab, {'$confirmed', erlang:system_time(millisecond) - 6 * 30000 - 1}),
    applied = dleam_route:apply_diff(#{<<"version">> => 12, <<"tenants">> =>
                                           [row(<<"y">>, <<"c1">>, <<"fenced">>, <<"idy">>, <<"F3">>)]}),
    ets:insert(dleam_route_tab, {'$confirmed', erlang:system_time(millisecond) - 6 * 30000 - 1}),
    ?assertMatch({route_stale, 5, _}, dleam_route:admit(<<"y">>, 0, http)),
    ets:insert(dleam_route_tab, {'$confirmed', erlang:system_time(millisecond)}),
    %% front_url が null の名は設定の口(var の初めの値で回る DO)
    persistent_term:put(dleam_route_conf, conf(#{})),
    applied = dleam_route:apply_diff(#{<<"version">> => 13, <<"tenants">> => [],
                                       <<"clusters">> => [#{<<"name">> => <<"c1">>, <<"front_url">> => null},
                                                          #{<<"name">> => <<"c2">>, <<"front_url">> => null}]}),
    ?assertEqual(#{<<"c1">> => null, <<"c2">> => <<"https://c2/sql">>}, dleam_route:clusters()),
    %% c3 が退いた:一覧から消え、c3 の行は回す先が無い
    ?assertMatch({route_unavailable, _}, dleam_route:admit(<<"x">>, 0, http)),
    %% 差分に clusters が無い(古い DO)なら一覧はそのまま
    applied = dleam_route:apply_diff(#{<<"version">> => 14, <<"tenants">> => []}),
    ?assertEqual(#{<<"c1">> => null, <<"c2">> => <<"https://c2/sql">>}, dleam_route:clusters()),
    ets:delete(dleam_route_tab, '$clusters').

%% 便 R2(P1-7):route.tls の file を替えると、起こし直さずに新しい接続(handshake の options)が新しい証明書を見る
tls_reload_test_() ->
    {timeout, 30, fun tls_reload/0}.

tls_reload() ->
    setup(),
    ets:delete(dleam_route_tab, '$tls'),
    {ok, _} = application:ensure_all_started(ssl),
    Dir = string:trim(os:cmd("mktemp -d")),
    Sh = fun(C) -> os:cmd("cd " ++ Dir ++ " && " ++ C ++ " 2>/dev/null") end,
    Sh("openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -days 1 -subj /CN=ca -keyout ca.key -out ca.pem"),
    Issue = fun(Cn) ->
                    Sh("openssl req -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -subj /CN=" ++ Cn ++
                       " -keyout " ++ Cn ++ ".key -out " ++ Cn ++ ".csr && printf 'subjectAltName=IP:127.0.0.1\n"
                       "extendedKeyUsage=serverAuth,clientAuth\n' > x.ext && openssl x509 -req -in " ++ Cn ++
                       ".csr -CA ca.pem -CAkey ca.key -CAcreateserial -days 1 -extfile x.ext -out " ++ Cn ++ ".pem")
            end,
    Issue("one"), Issue("two"),
    Put = fun(Cn) -> Sh("cp " ++ Cn ++ ".pem cert.pem.tmp && mv cert.pem.tmp cert.pem && cp " ++ Cn ++
                         ".key key.pem.tmp && mv key.pem.tmp key.pem") end,
    Put("one"),
    Files = [{certfile, Dir ++ "/cert.pem"}, {keyfile, Dir ++ "/key.pem"}, {cacertfile, Dir ++ "/ca.pem"}],
    persistent_term:put(dleam_route_conf, conf(#{tls => Files})),
    Cn = fun(Opts) ->
                 Der = hd(proplists:get_value(cert, Opts)),
                 {'OTPCertificate', Tbs, _, _} = public_key:pkix_decode_cert(Der, otp),
                 {rdnSequence, [[{'AttributeTypeAndValue', _, {utf8String, V}}]]} = element(7, Tbs),
                 V
         end,
    ?assertEqual(<<"one">>, Cn(dleam_route:tls_opts())),
    %% 受けの口:listen は起こした時の証明書のまま、handshake のたびに今の file の物を渡す(dleam_route:relay と同じ形)
    {ok, L} = ssl:listen(0, [binary, {ip, {127, 0, 0, 1}}, {active, false}, {verify, verify_peer},
                             {fail_if_no_peer_cert, true}, {reuseaddr, true} | dleam_route:tls_opts()]),
    {ok, {_, Port}} = ssl:sockname(L),
    Peer = fun() ->
                   Self = self(),
                   spawn(fun() ->
                                 {ok, T} = ssl:transport_accept(L),
                                 R = ssl:handshake(T, dleam_route:tls_opts(), 5000),
                                 Self ! {accepted, R}
                         end),
                   {ok, C} = ssl:connect({127, 0, 0, 1}, Port,
                                         [binary, {active, false}, {verify, verify_peer}, {cacertfile, Dir ++ "/ca.pem"},
                                          {certfile, Dir ++ "/one.pem"}, {keyfile, Dir ++ "/one.key"},
                                          {customize_hostname_check, [{match_fun, fun(_, _) -> true end}]}], 5000),
                   {ok, PeerDer} = ssl:peercert(C),
                   receive {accepted, {ok, _}} -> ok after 5000 -> error(no_accept) end,
                   ssl:close(C),
                   {'OTPCertificate', Tbs, _, _} = public_key:pkix_decode_cert(PeerDer, otp),
                   {rdnSequence, [[{'AttributeTypeAndValue', _, {utf8String, V}}]]} = element(7, Tbs),
                   V
           end,
    ?assertEqual(<<"one">>, Peer()),
    Put("two"),
    %% 1 秒に 1 度まで読み直す
    timer:sleep(1100),
    ?assertEqual(<<"two">>, Cn(dleam_route:tls_opts())),
    ?assertEqual(<<"two">>, Peer()),
    %% 証明書だけ替わって鍵が古い間(2 つの file を順に替える途中)は前の組のまま、鍵が揃えば新しい組
    Sh("cp one.pem cert.pem.tmp && mv cert.pem.tmp cert.pem"),
    timer:sleep(1100),
    ?assertEqual(<<"two">>, Cn(dleam_route:tls_opts())),
    ?assertEqual(<<"two">>, Peer()),
    Sh("cp one.key key.pem.tmp && mv key.pem.tmp key.pem"),
    timer:sleep(1100),
    ?assertEqual(<<"one">>, Cn(dleam_route:tls_opts())),
    ?assertEqual(<<"one">>, Peer()),
    %% 壊れた file は前の証明書のまま(前段は止まらない)
    Sh("echo broken > cert.pem"),
    timer:sleep(1100),
    ?assertEqual(<<"one">>, Cn(dleam_route:tls_opts())),
    ssl:close(L),
    os:cmd("rm -rf " ++ Dir),
    ets:delete(dleam_route_tab, '$tls'),
    persistent_term:put(dleam_route_conf, conf(#{})).

%% P1-1:route の節があるなら cache_path は必須
cache_path_required_test() ->
    R = #{<<"table">> => <<"http://127.0.0.1:1">>, <<"key">> => <<"k">>, <<"cluster">> => <<"c1">>},
    ?assertError({route_config, _}, dleam_route:conf(R, <<"127.0.0.1">>, 1)),
    ?assertError({route_config, _}, dleam_route:conf(R#{<<"cache_path">> => <<>>}, <<"127.0.0.1">>, 1)),
    ?assertMatch(#{cache_path := <<"/x">>}, dleam_route:conf(R#{<<"cache_path">> => <<"/x">>}, <<"127.0.0.1">>, 1)).

%% P1-3:写しと違う世代の表は受けない(最後の写しで振り続ける)。世代の無い写しは最初に見た世代を持つ
generation_test() ->
    setup(),
    applied = dleam_route:apply_diff(#{<<"version">> => 9, <<"generation">> => <<"g1">>, <<"full">> => true,
                                       <<"tenants">> => [row(<<"a">>, <<"c2">>, <<"owned">>, <<"ida">>, none)]}),
    ?assertEqual({moved, <<"c2">>}, dleam_route:lookup(<<"a">>)),
    %% 作り直した DO(空、版は小さい・大きいどちらでも)
    other_generation = dleam_route:apply_diff(#{<<"version">> => 0, <<"generation">> => <<"g2">>, <<"full">> => true,
                                                <<"tenants">> => []}),
    other_generation = dleam_route:apply_diff(#{<<"version">> => 50, <<"generation">> => <<"g2">>, <<"full">> => true,
                                                <<"tenants">> => [row(<<"a">>, <<"c1">>, <<"owned">>, <<"idz">>, none)]}),
    ?assertEqual({moved, <<"c2">>}, dleam_route:lookup(<<"a">>)),
    ?assertEqual(9, dleam_route:version()),
    %% 同じ世代を import で戻した DO(版は上がり、全表)は受ける
    applied = dleam_route:apply_diff(#{<<"version">> => 10, <<"generation">> => <<"g1">>, <<"full">> => true,
                                       <<"tenants">> => [row(<<"a">>, <<"c2">>, <<"owned">>, <<"ida">>, none)]}),
    ?assertEqual(10, dleam_route:version()).

%% P1-7:dleam_route の gen_server は supervisor の下。落ちても起こし直され、走っている表の印は poll ごとに捨てられる
%% (柵の無い前段を長く走らせる形 ── R-1 の P2-2 の再発を見る)
supervised_and_pruned_test_() ->
    {timeout, 30, fun supervised_and_pruned/0}.

supervised_and_pruned() ->
    setup(),
    {ok, _} = application:ensure_all_started([ssl, inets]),
    _ = inets:start(httpc, [{profile, dleam_route}]),
    Conf = conf(#{table => <<"http://127.0.0.1:1">>, key => <<"k">>, poll_ms => 50, ping_ms => 1000,
                  cache_path => <<>>, fence_cancel_ms => 2000, tls => [], relay_ip => undefined}),
    persistent_term:put(dleam_route_conf, Conf),
    {ok, Sup} = dleam_route:start_supervised(Conf),
    P1 = whereis(dleam_route),
    ?assert(is_pid(P1)),
    exit(P1, kill),
    ok = wait_until(fun() -> is_pid(whereis(dleam_route)) andalso whereis(dleam_route) =/= P1 end, 3000),
    %% 10 周期のあいだ、終わったプロセスの印を入れ続けても溜まらない
    lists:foreach(fun(_) ->
                          Dead = spawn(fun() -> ok end),
                          timer:sleep(5),
                          [ets:insert(dleam_route_inflight, {{<<"w">>, Dead, make_ref()}, ws}) || _ <- lists:seq(1, 100)],
                          ets:insert(dleam_route_running, {Dead, <<"w">>, self()}),
                          timer:sleep(50)
                  end, lists:seq(1, 10)),
    ok = wait_until(fun() -> ets:info(dleam_route_inflight, size) =:= 0 andalso
                                 ets:info(dleam_route_running, size) =:= 0 end, 1000),
    unlink(Sup),
    exit(Sup, shutdown),
    persistent_term:put(dleam_route_conf, conf(#{})).

wait_until(F, Left) when Left =< 0 -> F() orelse error(timeout), ok;
wait_until(F, Left) ->
    case F() of
        true -> ok;
        false -> timer:sleep(20), wait_until(F, Left - 20)
    end.
