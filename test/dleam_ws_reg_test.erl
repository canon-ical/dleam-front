%% 対話の口の帳簿(dleam_ws_reg)の単体試験:session の上限に当たった session の待ちの列(便 dleam-ws-session-wait)。
%% 列の session は数えない・空いたら来た順に、全部の鍵に空きのある session に渡す・待ちの上限で full・落ちた session は列から外す。
%% r2:待ちの列の長さの上限(鍵ごと)で並ばずに full、kill された待ち手も列から外れる
-module(dleam_ws_reg_test).
-include_lib("eunit/include/eunit.hrl").

-define(NODE, {node, 2, 10}).

session_wait_test_() ->
    {setup,
     fun() -> {ok, Pid} = dleam_ws_reg:start(#{self => <<"a">>, nodes => [#{name => <<"a">>, ws_peer => none}]}), Pid end,
     fun(Pid) -> gen_server:stop(Pid) end,
     [fun waits_in_arrival_order_and_skips_blocked_tenants/0,
      fun gives_up_after_the_wait/0,
      fun drops_a_waiter_that_went_away/0,
      fun refuses_when_the_tenant_queue_is_full/0,
      fun refuses_when_the_node_queue_is_full/0,
      fun drops_a_killed_waiter/0]}.

%% 鍵を取る session の代わり。結果と待ちの終わりを試験のプロセスへ渡し、stop で落ちる
session(Keys, WaitMs) ->
    Parent = self(),
    P = spawn(fun() ->
                  Parent ! {self(), dleam_ws_reg:acquire_session(Keys, WaitMs,
                                                                 #{id => <<"t">>, at_us => 0, forwarded_from => undefined})},
                  receive
                      {dleam_ws_slot, _, R} -> Parent ! {self(), slot, R}, receive stop -> ok end;
                      stop -> ok
                  end
              end),
    receive {P, R} -> {P, R} after 1000 -> error(no_reply) end.

slot(P, Ms) ->
    receive {P, slot, R} -> R after Ms -> none end.

stop(P) ->
    Ref = erlang:monitor(process, P),
    P ! stop,
    receive {'DOWN', Ref, _, _, _} -> ok end.

%% 帳簿は session の落ちたのを monitor で知る(試験のプロセスの DOWN と前後しうる)ので、少し待って見る
counts(Want) -> counts(Want, 50).
counts(Want, 0) -> ?assertEqual(Want, dleam_ws_reg:counts());
counts(Want, N) ->
    case dleam_ws_reg:counts() of
        Want -> ok;
        _ -> timer:sleep(10), counts(Want, N - 1)
    end.

waits_in_arrival_order_and_skips_blocked_tenants() ->
    X = {{tenant, <<"x">>}, 1, 10}, Y = {{tenant, <<"y">>}, 1, 10}, Z = {{tenant, <<"z">>}, 1, 10},
    {P1, ok} = session([X, ?NODE], 5000),
    {P2, {wait, _}} = session([X, ?NODE], 5000),            % テナント x が埋まっている
    {P3, ok} = session([Y, ?NODE], 5000),                   % 台が 2/2
    {P4, {wait, _}} = session([Z, ?NODE], 5000),            % 台が埋まっている
    counts(#{{tenant, <<"x">>} => 1, {tenant, <<"y">>} => 1, node => 2}),
    %% 台が 1 つ空く:列の頭の P2 はテナント x が埋まったまま。後ろの P4(テナント z)が台の空きを使う
    stop(P3),
    ?assertEqual(ok, slot(P4, 1000)),
    ?assertEqual(none, slot(P2, 100)),
    %% テナント x と台が空く:P2
    stop(P1),
    ?assertEqual(ok, slot(P2, 1000)),
    counts(#{{tenant, <<"x">>} => 1, {tenant, <<"z">>} => 1, node => 2}),
    stop(P2), stop(P4),
    counts(#{}).

gives_up_after_the_wait() ->
    X = {{tenant, <<"x">>}, 1, 10},
    {P1, ok} = session([X, ?NODE], 5000),
    T0 = erlang:monotonic_time(millisecond),
    {P2, {wait, _}} = session([X, ?NODE], 200),
    ?assertEqual(full, slot(P2, 1000)),
    ?assert(erlang:monotonic_time(millisecond) - T0 >= 190),
    %% 断った session は数えていない。後から空いても渡さない
    counts(#{{tenant, <<"x">>} => 1, node => 1}),
    stop(P1),
    ?assertEqual(none, slot(P2, 100)),
    stop(P2),
    counts(#{}).

drops_a_waiter_that_went_away() ->
    X = {{tenant, <<"x">>}, 1, 10},
    {P1, ok} = session([X, ?NODE], 5000),
    {P2, {wait, _}} = session([X, ?NODE], 5000),
    {P3, {wait, _}} = session([X, ?NODE], 5000),
    stop(P2),                                               % 待っている間に client が閉じた
    stop(P1),
    ?assertEqual(ok, slot(P3, 1000)),
    counts(#{{tenant, <<"x">>} => 1, node => 1}),
    stop(P3),
    counts(#{}).

refuses_when_the_tenant_queue_is_full() ->
    %% テナント x:session 1・列 2。3 本目の待ち手は並ばずに full。テナント y は x の列に関わらず並べる
    X = {{tenant, <<"x">>}, 1, 2}, Y = {{tenant, <<"y">>}, 0, 2},
    {P1, ok} = session([X, ?NODE], 5000),
    {P2, {wait, _}} = session([X, ?NODE], 5000),
    {P3, {wait, _}} = session([X, ?NODE], 5000),
    {P4, full} = session([X, ?NODE], 5000),
    {P5, {wait, _}} = session([Y, ?NODE], 5000),
    %% 列が 1 つ空けば(P2 が通る)、次の 1 本は並べる
    stop(P1),
    ?assertEqual(ok, slot(P2, 1000)),
    {P6, {wait, _}} = session([X, ?NODE], 5000),
    [stop(P) || P <- [P2, P3, P4, P5, P6]],
    counts(#{}).

refuses_when_the_node_queue_is_full() ->
    %% 台:session 1・列 1。別のテナントでも台の列が埋まっていれば full
    N = {node, 1, 1},
    {P1, ok} = session([{{tenant, <<"x">>}, 5, 5}, N], 5000),
    {P2, {wait, _}} = session([{{tenant, <<"y">>}, 5, 5}, N], 5000),
    {P3, full} = session([{{tenant, <<"z">>}, 5, 5}, N], 5000),
    %% 列の上限 0 は待たせない
    {P4, full} = session([{{tenant, <<"w">>}, 0, 0}, ?NODE], 5000),
    [stop(P) || P <- [P1, P2, P3, P4]],
    counts(#{}).

drops_a_killed_waiter() ->
    %% heap の上限で kill された待ち手(帳簿は列から外し、meter.session の行を書く ── 試験では dleam_meter が無いので
    %% 書かずに戻る)。列が空くので次の待ち手が並べる
    X = {{tenant, <<"x">>}, 1, 1},
    {P1, ok} = session([X, ?NODE], 5000),
    {P2, {wait, _}} = session([X, ?NODE], 5000),
    {P3, full} = session([X, ?NODE], 5000),
    Ref = erlang:monitor(process, P2),
    exit(P2, kill),
    receive {'DOWN', Ref, _, _, _} -> ok end,
    timer:sleep(50),
    {P4, {wait, _}} = session([X, ?NODE], 5000),
    stop(P1),
    ?assertEqual(ok, slot(P4, 1000)),
    [stop(P) || P <- [P3, P4]],
    counts(#{}).
