%% 便 C3(契約 2026-12-01_09):LISTEN の聞き役と配り(dleam_listen)の単体試験(Postgres は要らない)。
%% 尾の 5 列目の読み、下塗りの文、通知の pid の書き替えの byte、session の側の溜めと送り・読まない客の切りの判定。
%% 核の接続を伴う形(聞き役の本数・配り・切り)は test/compat/ws_listen.mjs が素の PG の台で見る
-module(dleam_listen_test).
-include_lib("eunit/include/eunit.hrl").

decode_test() ->
    ?assertEqual({ok, []}, dleam_listen:decode(<<"[]">>)),
    ?assertEqual({ok, [<<"a">>, <<"b">>]}, dleam_listen:decode(<<"[\"b\",\"a\",\"b\"]">>)),
    ?assertEqual(error, dleam_listen:decode(<<"0">>)),
    ?assertEqual(error, dleam_listen:decode(<<"[1]">>)),
    ?assertEqual(error, dleam_listen:decode(null)).

base_coat_test() ->
    ?assertEqual(<<>>, dleam_listen:base_coat(#{})),
    ?assertEqual(<<"LISTEN \"a\";LISTEN \"x\"\"y\";">>,
                 dleam_listen:base_coat(#{listen => #{chans => [<<"a">>, <<"x\"y">>]}})).

notification_test() ->
    %% NotificationResponse:'A' Int32 長さ、Int32 pid、channel\0、payload\0
    Rest = <<"chan", 0, "hello", 0>>,
    Bin = dleam_listen:notification(42, Rest, byte_size(Rest)),
    ?assertEqual(<<$A, (4 + 4 + byte_size(Rest)):32, 42:32, Rest/binary>>, Bin).

%% session の map(dleam_ws の形の要る所だけ)。transport は ws(送りは Owner へ)
session(Over, Rt, Tx) ->
    Ctr = atomics:new(1, [{signed, true}]),
    #{phase => ready, rt => Rt, tx => Tx, unacked => 0, bytes_out => 0, transport => {ws, self(), t},
      conf => #{frame_bytes => 1048576, backlog_bytes => 4194304, notify_backlog_bytes => 100},
      paused => false, close_reason => undefined,
      listen => #{chans => [<<"c">>], ctr => Ctr, pid => self(), mon => undefined, q => [], qb => 0, over => Over,
                  stall => undefined}}.

sent() ->
    receive {t, {to_client, B}} -> [B | sent()] after 0 -> [] end.

session_queue_and_flush_test() ->
    A1 = dleam_listen:notification(1, <<"c", 0, "1", 0>>, 4),
    A2 = dleam_listen:notification(1, <<"c", 0, "2", 0>>, 4),
    %% 取引の中(T)・往復の間は溜め、I に戻った往復の終わりで順に送る
    St0 = session(false, undefined, $T),
    Ctr = maps:get(ctr, maps:get(listen, St0)),
    atomics:add(Ctr, 1, byte_size(A1) + byte_size(A2)),
    {loop, St1} = dleam_listen:session_msg({notify, <<"c">>, A1}, St0),
    {loop, St2} = dleam_listen:session_msg({notify, <<"c">>, A2}, St1),
    ?assertEqual([], sent()),
    %% mailbox から出た分は聞き役の数えから外れ、session の溜めに数える
    ?assertEqual(0, atomics:get(Ctr, 1)),
    ?assertEqual(byte_size(A1) + byte_size(A2), maps:get(qb, maps:get(listen, St2))),
    {loop, St3} = dleam_listen:flush(St2),
    ?assertEqual([], sent()),
    {loop, St4} = dleam_listen:flush(St3#{tx := $I}),
    ?assertEqual([<<A1/binary, A2/binary>>], sent()),
    ?assertEqual(0, maps:get(qb, maps:get(listen, St4))),
    ?assertEqual([], maps:get(q, maps:get(listen, St4))),
    %% 溜めが上限の 8 倍を越えたら、往復の外なら切る
    Huge = dleam_listen:notification(1, <<"c", 0, (binary:copy(<<"x">>, 900))/binary, 0>>, 903),
    {finish, St5} = dleam_listen:session_msg({notify, <<"c">>, Huge}, St4#{tx := $T}),
    ?assertEqual(<<"54000">>, maps:get(close_reason, St5)),
    _ = sent().

session_cut_test() ->
    Big = dleam_listen:notification(1, <<"c", 0, (binary:copy(<<"x">>, 200))/binary, 0>>, 203),
    %% 取引の外:送れていない byte(WebSocket の未送の分を含む)が上限を越えたら 54000 で切る
    St0 = (session(false, undefined, $I))#{unacked => 0},
    Ctr = maps:get(ctr, maps:get(listen, St0)),
    atomics:add(Ctr, 1, byte_size(Big)),
    %% 上限を越えた瞬間は切らない(束の間の越え)。越えたまま時計が鳴れば切る
    {loop, St1a} = dleam_listen:session_msg({notify, <<"c">>, Big}, St0),
    {Ref, _} = maps:get(stall, maps:get(listen, St1a)),
    ?assert(is_reference(Ref)),
    %% 時計まで client へ書けた byte が進まず、越えたまま:読んでいない
    {finish, St1} = dleam_listen:session_msg({stall, Ref}, St1a),
    ?assertEqual(<<"54000">>, maps:get(close_reason, St1)),
    ?assertEqual(<<"notify_backlog">>, maps:get(limit_hit, St1)),
    %% 時計までに読めた(未送が減った):切らない
    {loop, _} = dleam_listen:session_msg({stall, Ref}, St1a#{unacked := 0}),
    %% 越えたままでも書けた byte が進んでいれば(読んでいる客に続けて流れている)切らずに時計を掛け直す
    {loop, St1b} = dleam_listen:session_msg({stall, Ref}, St1a#{bytes_out := maps:get(bytes_out, St1a) + 50}),
    ?assertMatch({R2, _} when R2 =/= Ref, maps:get(stall, maps:get(listen, St1b))),
    _ = sent(),
    %% 往復の間は印だけ付け、往復の終わり(flush)で切る
    St2 = session(false, #{}, $I),
    {loop, St3} = dleam_listen:session_msg(overflow, St2),
    ?assert(maps:get(over, maps:get(listen, St3))),
    {finish, St4} = dleam_listen:flush(St3#{rt := undefined}),
    ?assertEqual(<<"54000">>, maps:get(close_reason, St4)),
    _ = sent(),
    %% 聞き役を失った:57P01
    {finish, St5} = dleam_listen:session_msg(lost, session(false, undefined, $I)),
    ?assertEqual(<<"57P01">>, maps:get(close_reason, St5)),
    _ = sent().

%% ---------------------------------------------------------------- 便 CX(柏木 C3 ゲート 2 の P1-1・P1-2・P1-6)

registry() ->
    case dleam_listen:start() of
        {ok, _} -> ok;
        {error, {already_started, _}} -> ok
    end.

%% 先に掛けた monitor で待つ(止める前に掛ける)
down_within(Pid, M, Ms) ->
    receive {'DOWN', M, process, Pid, Why} -> {down, Why}
    after Ms -> erlang:demonitor(M, [flush]), alive
    end.

%% P1-1:primary の判定が替わったら聞き役を全部止める({shutdown, lost} で。聞いている session は monitor の DOWN で 57P01)
switched_stops_listeners_test() ->
    registry(),
    {ok, P1} = gen_server:call(dleam_listen, {start, <<"cx_sw1">>}),
    {ok, P2} = gen_server:call(dleam_listen, {start, <<"cx_sw2">>}),
    {M1, M2} = {erlang:monitor(process, P1), erlang:monitor(process, P2)},
    ok = dleam_listen:switched(),
    ?assertEqual({down, {shutdown, lost}}, down_within(P1, M1, 2000)),
    ?assertEqual({down, {shutdown, lost}}, down_within(P2, M2, 2000)),
    %% 次に聞けば新しい聞き役
    {ok, P3} = gen_server:call(dleam_listen, {start, <<"cx_sw1">>}),
    ?assert(P3 =/= P1),
    M3 = erlang:monitor(process, P3),
    ok = dleam_listen:switched(),
    {down, _} = down_within(P3, M3, 2000).

%% P1-6:接続を持たない聞き役(session が接続を渡さなかった)は空の時計で閉じ、数えに残らない
no_conn_listener_closes_test() ->
    registry(),
    {ok, P} = gen_server:call(dleam_listen, {start, <<"cx_noconn">>}),
    M = erlang:monitor(process, P),
    need_conn = gen_server:call(P, {set, self(), 0, [<<"x">>], atomics:new(1, [{signed, true}]), undefined}),
    ?assertEqual({down, normal}, down_within(P, M, 3000)),
    %% 登録の行は登録の DOWN で消える
    ok = wait_until(fun() -> ets:lookup(dleam_listen_reg, <<"cx_noconn">>) =:= [] end, 2000).

wait_until(F, Ms) when Ms =< 0 -> F() orelse error(timeout), ok;
wait_until(F, Ms) ->
    case F() of
        true -> ok;
        false -> timer:sleep(20), wait_until(F, Ms - 20)
    end.

%% 偽の聞き役:{set, …} に ok と答える
fake_listener() ->
    spawn(fun Loop() ->
                  receive
                      {'$gen_call', From, {set, _, _, _, _, _}} -> gen_server:reply(From, ok), Loop();
                      stop -> ok
                  end
          end).

tail_session(Db, OldPid, Mon) ->
    Ctr = atomics:new(1, [{signed, true}]),
    #{database => Db, my_pid => 7, listen_seen => [<<"a">>, <<"b">>],
      listen => #{chans => [<<"a">>], ctr => Ctr, pid => OldPid, mon => Mon, q => [], qb => 0, over => false,
                  stall => undefined}}.

%% P1-2:聞いていた聞き役が替わっていたら(前の聞き役の DOWN が往復の答えより後ろに並んでいても)黙って張り直さず 57P01
listener_changed_is_lost_test() ->
    registry(),
    Db = <<"cx_changed">>,
    Old = fake_listener(),
    New = fake_listener(),
    ets:insert(dleam_listen_reg, {Db, New}),
    %% 前の聞き役を見張っていた(mon が在る)session:57P01
    Mon = erlang:monitor(process, Old),
    ?assertMatch({fatal, <<"57P01">>, _}, dleam_listen:tail(tail_session(Db, Old, Mon))),
    %% 同じ聞き役なら張り直して続く
    {ok, St} = dleam_listen:tail(tail_session(Db, New, erlang:monitor(process, New))),
    ?assertEqual([<<"a">>, <<"b">>], maps:get(chans, maps:get(listen, St))),
    %% まだ聞いていなかった session(mon が無い)は新しい聞き役を見張る
    {ok, St2} = dleam_listen:tail(tail_session(Db, undefined, undefined)),
    ?assertMatch(#{pid := New, mon := R} when is_reference(R), maps:get(listen, St2)),
    ets:delete(dleam_listen_reg, Db),
    Old ! stop, New ! stop.
