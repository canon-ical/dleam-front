%% 便 f0 r3:上限で切った要求の DU(Postgres は要らない)。台の通しは test/compat/du.mjs の 17〜20 が見る。ここで縛るのは:
%%  1. 応答の上限を超えた接続のプロセスは止まらず、以後の行を捨てて pipeline の終わり(終わりの統計の問い)まで受け、
%%     切るまでの統計の差を要求ごとの atomics に書いて S_END を立て、{response_too_large, Bytes, Result} で終わる
%%  2. 呼び手(run/2)は超えた知らせの後、終わりを上限つきで待ち、受け切れなければ統計なしで {response_too_large, Bytes, #{}}
%%  3. await_end/2 は文を送った後の要求だけ、S_END を上限つきで待つ
%%  4. 応答に書く DU(dleam_meter:request_du/0)は、終わりまで受けて統計が読めたときだけ
-module(dleam_pg_text_test).
-include_lib("eunit/include/eunit.hrl").
-include_lib("epgsql/include/epgsql.hrl").
-include("dleam_ctx.hrl").

ctx() -> atomics:new(?S_COUNT, []).

%% 統計の問いの 1 行(3 列)
stats_row(W, F, P) ->
    Cells = << <<(byte_size(V)):32, V/binary>> || V <- [integer_to_binary(X) || X <- [W, F, P]] >>,
    <<3:16, Cells/binary>>.

data_row(Bin) -> <<1:16, (byte_size(Bin)):32, Bin/binary>>.

step(Type, Payload, St) ->
    case dleam_pg_text:handle_message(Type, Payload, sock, St) of
        {noaction, sock, St1} -> St1;
        {finish, Result, done, sock} -> {finished, Result}
    end.

steps([], St) -> St;
steps([{T, P} | Rest], St) -> steps(Rest, step(T, P, St)).

overflow_drains_to_the_end_and_notes_stats_test() ->
    Ctx = ctx(),
    Ref = make_ref(),
    St0 = dleam_pg_text:init(#{statements => [{<<"select big">>, []}], 'begin' => <<"BEGIN">>, ref => Ref,
                               reply_to => self(), phase => Ctx, max_bytes => 30,
                               wal_stats => {true, {1000, 2, 500}}}),
    %% execute/2 が送った時点で置く段(running)
    atomics:put(Ctx, ?S_PHASE, 1),
    St1 = steps([{$1, <<>>}, {$2, <<>>}, {$C, <<"BEGIN", 0>>},          % BEGIN
                 {$1, <<>>}, {$2, <<>>}, {$T, <<0:16>>},
                 {$D, data_row(<<"0123456789">>)}], St0),            % 16 byte:送る
    ?assert(dleam_pg_text:in_flight(Ctx)),
    %% 上限(30 byte)を超えた行:送らず、呼び手に超えたことを知らせ、自分に cancel を cast する
    St2 = step($D, data_row(<<"abcdefghijklmnopqrst">>), St1),
    receive {dleam_overflow, Ref, Over} -> ?assertEqual(42, Over) after 0 -> ?assert(false) end,
    receive {'$gen_cast', cancel} -> ok after 0 -> ?assert(false) end,
    %% cancel が届くまでに来た行は送らず数えない
    St3 = step($D, data_row(<<"late row">>), St2),
    Canceled = #error{severity = error, code = <<"57014">>, message = <<"canceling statement due to user request">>},
    Final = steps([{$E, Canceled}, {$Z, <<$E>>},                         % Sync まで
                   {$C, <<"ROLLBACK", 0>>}, {$Z, <<$I>>},                 % Q COMMIT → ROLLBACK
                   {$T, <<>>}, {$D, <<1:16, 3:32, "x,y">>}, {$C, <<"SELECT 1", 0>>}, {$Z, <<$I>>},
                   {$C, <<"DISCARD ALL", 0>>}, {$Z, <<$I>>},
                   {$T, <<>>}, {$D, stats_row(1500, 3, 90500)}, {$C, <<"SELECT 1", 0>>}],
                  St3),
    {finished, {response_too_large, 42, Result}} = step($Z, <<$I>>, Final),
    ?assertMatch(#{pages := 90000, wal_bytes := 500, wal_fpi := 1}, Result),
    %% 切るまでの統計を atomics に(差 + 1)、その後に S_END
    ?assertEqual(90001, atomics:get(Ctx, ?S_PAGES)),
    ?assertEqual(501, atomics:get(Ctx, ?S_WAL)),
    ?assertEqual(2, atomics:get(Ctx, ?S_FPI)),
    ?assertEqual(1, atomics:get(Ctx, ?S_END)),
    ?assertNot(dleam_pg_text:in_flight(Ctx)),
    %% 送った行は超える前の 1 行だけ。数えた byte は送った行と超えた行まで(後から来た行は数えない)
    Rows = fun Loop(Acc) -> receive {dleam_row, Ref, _, P} -> Loop([P | Acc]) after 0 -> Acc end end([]),
    ?assertEqual(1, length(Rows)),
    ?assertEqual(16 + 26, atomics:get(Ctx, ?S_BYTES)).

%% 超えなければ今までと同じ {ok, Result}。終わりで統計を atomics に書く(kill された要求の記録もこれを読む)
normal_request_notes_stats_at_the_end_test() ->
    Ctx = ctx(),
    St0 = dleam_pg_text:init(#{statements => [], 'begin' => <<"BEGIN">>, ref => make_ref(), reply_to => self(),
                               phase => Ctx, wal_stats => {true, {0, 0, 0}}}),
    Last = steps([{$C, <<"BEGIN", 0>>}, {$Z, <<$T>>}, {$C, <<"COMMIT", 0>>}, {$Z, <<$I>>},
                  {$C, <<"SELECT 1", 0>>}, {$Z, <<$I>>}, {$C, <<"DISCARD ALL", 0>>}, {$Z, <<$I>>},
                  {$D, stats_row(40, 0, 3)}, {$C, <<"SELECT 1", 0>>}], St0),
    {finished, {ok, #{pages := 3}}} = step($Z, <<$I>>, Last),
    ?assertEqual(4, atomics:get(Ctx, ?S_PAGES)),
    ?assertEqual(1, atomics:get(Ctx, ?S_END)).

%% 偽の接続:command(async の cast)を受けたら Script(From, CRef, Ref) を走らせる
fake_conn(Script) ->
    spawn(fun() ->
              receive
                  {'$gen_cast', {{cast, From, CRef}, dleam_pg_text, #{ref := Ref}}} -> Script(From, CRef, Ref)
              end
          end).

%% 超えた後、終わりが来なければ(backend が止まった・網が切れた)上限つきで待って諦める:統計なし
run_gives_up_when_the_end_does_not_come_test() ->
    Conn = fake_conn(fun(From, _CRef, Ref) -> From ! {dleam_overflow, Ref, 99}, receive never -> ok end end),
    ?assertEqual({response_too_large, 99, #{}}, dleam_pg_text:run(Conn, #{ref => make_ref()})),
    exit(Conn, kill).

%% 超えた後に終わりまで受けた:接続のプロセスの返り(統計つき)をそのまま返す
run_returns_the_drained_result_test() ->
    Conn = fake_conn(fun(From, CRef, Ref) ->
                             From ! {dleam_overflow, Ref, 99},
                             From ! {self(), CRef, {response_too_large, 99, #{pages => 7}}}
                     end),
    ?assertEqual({response_too_large, 99, #{pages => 7}}, dleam_pg_text:run(Conn, #{ref => make_ref()})).

%% 超えた後に接続のプロセスが落ちた:統計なしで response_too_large(lost にしない)
run_overflow_then_conn_down_test() ->
    Conn = fake_conn(fun(From, _CRef, Ref) -> From ! {dleam_overflow, Ref, 5}, exit(sock_closed) end),
    ?assertEqual({response_too_large, 5, #{}}, dleam_pg_text:run(Conn, #{ref => make_ref()})).

%% 超える前に落ちた:今までと同じく exit(呼び手 dleam_exec が lost にする)
run_conn_down_before_overflow_exits_test() ->
    Conn = fake_conn(fun(_, _, _) -> exit(sock_closed) end),
    ?assertExit({sock_closed, _}, dleam_pg_text:run(Conn, #{ref => make_ref()})).

await_end_test() ->
    Ctx = ctx(),
    %% 文を送る前(waiting):待つ物が無い
    ?assert(dleam_pg_text:await_end(Ctx, 50)),
    atomics:put(Ctx, ?S_PHASE, 1),
    ?assertNot(dleam_pg_text:await_end(Ctx, 50)),
    spawn(fun() -> timer:sleep(20), atomics:put(Ctx, ?S_END, 1) end),
    ?assert(dleam_pg_text:await_end(Ctx, 2000)),
    %% 返事を全部受けた後(done)も待たない
    Ctx2 = ctx(),
    atomics:put(Ctx2, ?S_PHASE, 3),
    ?assert(dleam_pg_text:await_end(Ctx2, 50)),
    ?assert(dleam_pg_text:await_end(none, 50)).

%% 応答に書く DU:終わりまで受けてページが読めたときだけ
request_du_test() ->
    Ctx = ctx(),
    put(dleam_phase, Ctx),
    try
        ?assertEqual(none, dleam_meter:request_du()),
        atomics:put(Ctx, ?S_PAGES, 300 + 1),
        ?assertEqual(none, dleam_meter:request_du()),
        atomics:put(Ctx, ?S_END, 1),
        ?assertEqual({some, 3}, dleam_meter:request_du()),
        atomics:put(Ctx, ?S_WAL, 8192 * 2 + 4096 + 1),
        atomics:put(Ctx, ?S_FPI, 2 + 1),
        ?assertEqual({some, 3 + 2}, dleam_meter:request_du())
    after
        erase(dleam_phase)
    end.
