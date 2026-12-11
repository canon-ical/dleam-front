%% 前段の計量の書き(dleam_meter)が、書きが時間切れになる間に行を捨てないことの試し(便 M3、契約 2026-12-04_01。T12 r2 で
%% P の 1 OCPU の DB が遅く、342 行の書きが毎分 10〜20 本 57014 で切れ、メモリの上限を越えた分が落ちて 00:00 JST 以降の meter.request が欠けた)。
%%
%% 偽の DB:PostgreSQL の wire を話す小さな server(Unix socket)。書き(simple query の INSERT)を受けたとき、
%%   stall        返事をしない(前段が締め切りで CancelRequest を送ると 57014 を返す)── 書きが時間切れになる DB
%%   apply_stall  行を入れた上で返事をしない(書けたのに返事が来ない batch。前段は溜め直して送り直す。送り直しは二重に入りうる形)
%%   ok           行を入れて CommandComplete を返す
%%   {stall_over, K} 要求の行が K 件を越える書きは stall、K 件以下は ok(大きい束だけ締め切りを越える DB。便 Q3)
%% DB は request_id の集合(ON CONFLICT DO NOTHING と同じ。重なって入らない)。ON CONFLICT の無い INSERT(meter.gap 以外)は 42601 で断る
%% = 前段が重なりうる INSERT を送る形に変わったら落ちる。
%% 待ちは「条件が成り立つまで」(wait_until)で、決まった秒だけ寝て 1 回見る形にしない。速さは合否に使わない。
-module(dleam_meter_spill_test).
-include_lib("eunit/include/eunit.hrl").
-export([log/2]).

-define(N, 200).
-define(MAX_BUFFER, 30).

%% ---------------------------------------------------------------- 偽の DB

fake_start(Dir) ->
    Path = Dir ++ "/fake.sock",
    Tab = ets:new(fake_db, [public, set]),
    ets:insert(Tab, [{mode, stall}, {cancels, 0}, {attempts, 0}, {bad, []}]),
    Parent = self(),
    Pid = spawn_link(fun() ->
        {ok, L} = gen_tcp:listen(0, [{ifaddr, {local, Path}}, binary, {active, false}, {packet, raw}]),
        Parent ! {fake_up, self()},
        fake_accept(L, Tab)
    end),
    receive {fake_up, Pid} -> ok after 5000 -> error(fake_not_up) end,
    #{path => Path, tab => Tab, pid => Pid}.

fake_mode(#{tab := Tab}, Mode) -> ets:insert(Tab, {mode, Mode}), ok.
fake_ids(#{tab := Tab}) -> lists:sort([Id || {{id, Id}, _} <- ets:tab2list(Tab)]).
fake_cancels(#{tab := Tab}) -> ets:lookup_element(Tab, cancels, 2).
fake_attempts(#{tab := Tab}) -> ets:lookup_element(Tab, attempts, 2).
fake_bad(#{tab := Tab}) -> ets:lookup_element(Tab, bad, 2).

fake_accept(L, Tab) ->
    {ok, S} = gen_tcp:accept(L),
    Pid = spawn(fun() -> receive {go, Sock} -> fake_conn(Sock, Tab) end end),
    ok = gen_tcp:controlling_process(S, Pid),
    Pid ! {go, S},
    fake_accept(L, Tab).

recv_n(S, N) -> {ok, B} = gen_tcp:recv(S, N, 10000), B.

fake_conn(S, Tab) ->
    <<Len:32, Code:32>> = recv_n(S, 8),
    case Code of
        80877102 ->                                   %% CancelRequest:<<16:32, 80877102:32, Pid:32, Key:32>>
            <<Pid:32, Key:32>> = recv_n(S, Len - 8),
            ets:update_counter(Tab, cancels, 1),
            case ets:lookup(Tab, {conn, Pid, Key}) of
                [{_, C}] -> C ! cancel;
                [] -> ok
            end,
            gen_tcp:close(S);
        196608 ->
            _ = recv_n(S, Len - 8),
            Pid = erlang:unique_integer([positive]) rem 1000000,
            Key = rand:uniform(1000000),
            ets:insert(Tab, {{conn, Pid, Key}, self()}),
            Param = fun(K, V) -> msg($S, <<K/binary, 0, V/binary, 0>>) end,
            ok = gen_tcp:send(S, [msg($R, <<0:32>>), Param(<<"server_version">>, <<"18.0">>),
                                  Param(<<"server_encoding">>, <<"UTF8">>), Param(<<"client_encoding">>, <<"UTF8">>),
                                  Param(<<"integer_datetimes">>, <<"on">>), msg($K, <<Pid:32, Key:32>>), msg($Z, <<"I">>)]),
            ok = inet:setopts(S, [{active, once}]),
            fake_loop(S, Tab, <<>>)
    end.

msg(Type, Body) -> <<Type, (byte_size(Body) + 4):32, Body/binary>>.

fake_loop(S, Tab, Buf) ->
    receive
        {tcp, S, Data} ->
            ok = inet:setopts(S, [{active, once}]),
            fake_frames(S, Tab, <<Buf/binary, Data/binary>>);
        {tcp_closed, S} -> ok;
        cancel -> fake_loop(S, Tab, Buf)               %% 走っている文が無い時の cancel は何もしない
    end.

fake_frames(S, Tab, <<Type, Len:32, Rest/binary>> = All) ->
    BodyLen = Len - 4,
    case Rest of
        <<Body:BodyLen/binary, Tail/binary>> ->
            fake_msg(S, Tab, Type, Body),
            fake_frames(S, Tab, Tail);
        _ -> fake_loop(S, Tab, All)
    end;
fake_frames(S, Tab, Buf) -> fake_loop(S, Tab, Buf).

fake_msg(_S, _Tab, $X, _) -> exit(normal);
fake_msg(S, Tab, $Q, Body) ->
    Sql = binary:part(Body, 0, byte_size(Body) - 1),
    case binary:match(Sql, <<"synchronous_commit">>) of
        {_, _} -> ok = gen_tcp:send(S, [msg($C, <<"SET", 0>>), msg($Z, <<"I">>)]);
        nomatch -> fake_write(S, Tab, Sql)
    end.

fake_write(S, Tab, Sql) ->
    [{_, Mode}] = ets:lookup(Tab, mode),
    ets:update_counter(Tab, attempts, 1),
    %% 重なりうる INSERT(ON CONFLICT の無いもの)を断る。meter.gap は ON CONFLICT を持たない(捨てた件数の行)ので除く
    Inserts = [I || I <- binary:split(Sql, <<"INSERT INTO ">>, [global]), I =/= <<>>],
    Bad = [binary:part(I, 0, min(60, byte_size(I))) || I <- Inserts, not is_gap(I), binary:match(I, <<"ON CONFLICT">>) =:= nomatch],
    case Bad of
        [] -> ok;
        _ -> ets:insert(Tab, {bad, Bad ++ ets:lookup_element(Tab, bad, 2)})
    end,
    Apply = fun() ->
        {match, Ids} = case re:run(Sql, "'(req-[0-9]+)'", [global, {capture, all_but_first, binary}]) of
                           nomatch -> {match, []};
                           M -> M
                       end,
        [ets:insert(Tab, {{id, Id}, true}) || [Id] <- Ids],
        ok
    end,
    case {Bad, Mode} of
        {[_ | _], _} -> error_reply(S, <<"42601">>, <<"insert without ON CONFLICT">>);
        {_, ok} -> Apply(), ok = gen_tcp:send(S, [msg($C, <<"INSERT 0 1", 0>>), msg($Z, <<"I">>)]);
        {_, stall} -> wait_cancel(S);
        {_, apply_stall} -> Apply(), wait_cancel(S);
        {_, {stall_over, K}} ->
            case length(binary:matches(Sql, <<"'req-">>)) > K of
                true -> wait_cancel(S);
                false -> Apply(), ok = gen_tcp:send(S, [msg($C, <<"INSERT 0 1", 0>>), msg($Z, <<"I">>)])
            end
    end.

is_gap(<<"meter.gap", _/binary>>) -> true;
is_gap(_) -> false.

wait_cancel(S) ->
    receive cancel -> error_reply(S, <<"57014">>, <<"canceling statement due to user request">>)
    after 30000 -> error_reply(S, <<"57014">>, <<"no cancel came">>)
    end.

error_reply(S, Code, Msg) ->
    ok = gen_tcp:send(S, [msg($E, <<"SERROR", 0, "C", Code/binary, 0, "M", Msg/binary, 0, 0>>), msg($Z, <<"I">>)]).

%% ---------------------------------------------------------------- 前段の書き手

row(N) ->
    Id = iolist_to_binary(io_lib:format("req-~6..0B", [N])),
    #{leg => direct, id => Id, at_us => 1700000000000000 + N, authed => true, tenant => true, database => <<"db">>, role => <<"r">>,
      kind => <<"single">>, statements => 1, statements_done => 1, status => 200, result => <<"ok">>, sqlstate => <<>>,
      limit_hit => <<>>, queue_us => 1, connect_us => undefined, exec_us => 2, total_us => 3, new_conn => false,
      cpu_ns => undefined, cpu_src => none, request_bytes => 10, rows => 1, datarow_bytes => 4,
      response_bytes => 20, heap_bytes => undefined, stmt_rows => [], forwarded_from => undefined}.

ids(From, To) -> [maps:get(id, row(N)) || N <- lists:seq(From, To)].

wait_until(Pred, What) -> wait_until(Pred, What, erlang:monotonic_time(millisecond) + 30000).
wait_until(Pred, What, Deadline) ->
    case Pred() of
        true -> ok;
        false ->
            case erlang:monotonic_time(millisecond) > Deadline of
                true -> erlang:error({timeout_waiting_for, What});
                false -> timer:sleep(20), wait_until(Pred, What, Deadline)
            end
    end.

start_meter(Fake, Dir, Extra) ->
    case ets:info(dleam_route) of
        undefined -> ets:new(dleam_route, [named_table, public, {read_concurrency, true}]);
        _ -> ok
    end,
    ets:insert(dleam_route, {decision, {primary, <<"a">>}}),
    persistent_term:put(dleam_node_pgs, #{<<"a">> => #{host => {local, maps:get(path, Fake)}, port => 0}}),
    Conf = maps:merge(#{user => <<"dleam_meter">>, password => "x", database => <<"dleam_meter">>, flush_ms => 50, flush_rows => 20,
                        max_buffer_rows => ?MAX_BUFFER, spool_path => list_to_binary(Dir ++ "/meter-lost.bin"),
                        write_timeout_ms => 200}, Extra),
    {ok, Pid} = dleam_meter:start(Conf, <<"a">>),
    unlink(Pid),
    Pid.

stop_meter() ->
    catch gen_server:stop(dleam_meter, normal, 5000),
    persistent_term:erase(dleam_meter_enabled),
    ok.

with_fake(Fun) ->
    {ok, _} = application:ensure_all_started(epgsql),
    Dir = os:cmd("mktemp -d /tmp/dleam-meter-spill.XXXXXX") -- "\n",
    Fake = fake_start(Dir),
    try Fun(Fake, Dir)
    after
        stop_meter(),
        catch unlink(maps:get(pid, Fake)), exit(maps:get(pid, Fake), kill),
        persistent_term:erase(dleam_node_pgs),
        os:cmd("rm -rf " ++ Dir)
    end.

stats() -> dleam_meter:stats().

%% 退避のファイルの中の request_id(<<Size:32, term_to_binary(Row)>> の並び)
spill_ids(Path) ->
    {ok, Bin} = file:read_file(Path),
    spill_ids(Bin, []).
spill_ids(<<Len:32, Rest/binary>>, Acc) when byte_size(Rest) >= Len ->
    <<Term:Len/binary, Tail/binary>> = Rest,
    spill_ids(Tail, [maps:get(id, binary_to_term(Term)) | Acc]);
spill_ids(_, Acc) -> lists:sort(Acc).

%% ---------------------------------------------------------------- 試し

%% 書きが時間切れ(57014)になり続ける間に ?N 行が来ても、メモリの上限を越えた分は退避され、捨てた数(lost)が 0 のまま。
%% DB が返ったら全部が入る(古い順に読み戻して書く)
spill_survives_write_timeouts_test_() ->
    {timeout, 120, fun() -> with_fake(fun(Fake, Dir) ->
        start_meter(Fake, Dir, #{}),
        [dleam_meter:record(row(N)) || N <- lists:seq(1, ?N)],
        wait_until(fun() -> #{spilled := S} = stats(), S >= ?N - ?MAX_BUFFER - 20 end, spilled),
        wait_until(fun() -> fake_cancels(Fake) >= 1 end, a_write_was_cancelled),
        #{lost := Lost1, buffered := Buffered1} = stats(),
        ?assertEqual(#{}, Lost1),
        ?assert(Buffered1 =< ?MAX_BUFFER),
        ?assertEqual([], fake_ids(Fake)),
        fake_mode(Fake, ok),
        wait_until(fun() -> length(fake_ids(Fake)) =:= ?N end, all_rows_written),
        wait_until(fun() -> #{spill_pending := P, buffered := B, inflight := I} = stats(), P =:= 0 andalso B =:= 0 andalso not I end, drained),
        ?assertEqual(ids(1, ?N), fake_ids(Fake)),
        ?assertEqual(#{}, maps:get(lost, stats())),
        ?assertEqual([], fake_bad(Fake)),
        ?assertEqual(false, filelib:is_file(Dir ++ "/meter-lost.bin.spill"))
    end) end}.

%% 書けたのに返事が来なかった batch(apply_stall)を前段が送り直しても、DB には 1 行ずつ(重ならない)で、行は欠けない
resend_after_applied_write_does_not_double_test_() ->
    {timeout, 120, fun() -> with_fake(fun(Fake, Dir) ->
        fake_mode(Fake, apply_stall),
        start_meter(Fake, Dir, #{}),
        [dleam_meter:record(row(N)) || N <- lists:seq(1, 80)],
        wait_until(fun() -> fake_attempts(Fake) >= 3 end, resent),
        fake_mode(Fake, ok),
        wait_until(fun() -> #{spill_pending := P, buffered := B, inflight := I} = stats(), P =:= 0 andalso B =:= 0 andalso not I end, drained),
        ?assertEqual(ids(1, 80), fake_ids(Fake)),
        ?assertEqual(#{}, maps:get(lost, stats())),
        ?assertEqual([], fake_bad(Fake)),
        %% 同じ行を送り直した(attempts が行の数 ÷ 1 回の行数より多い)上で、DB の行は重なっていない
        ?assert(fake_attempts(Fake) > 80 div 20)
    end) end}.

%% 前段が落ちて起き直しても、退避した行は残りから書き戻される(メモリにあった行は落ちた時に失う ── 前から)
spilled_rows_survive_a_restart_test_() ->
    {timeout, 120, fun() -> with_fake(fun(Fake, Dir) ->
        start_meter(Fake, Dir, #{}),
        [dleam_meter:record(row(N)) || N <- lists:seq(1, ?N)],
        wait_until(fun() -> #{spilled := S} = stats(), S >= ?N - ?MAX_BUFFER - 20 end, spilled),
        #{spilled := Spilled} = stats(),
        Pid = whereis(dleam_meter),
        exit(Pid, kill),
        wait_until(fun() -> whereis(dleam_meter) =:= undefined end, meter_down),
        ?assert(filelib:is_file(Dir ++ "/meter-lost.bin.spill")),
        InFile = spill_ids(Dir ++ "/meter-lost.bin.spill"),
        ?assert(length(InFile) > 0),
        fake_mode(Fake, ok),
        start_meter(Fake, Dir, #{}),
        wait_until(fun() -> #{spill_pending := P, buffered := B, inflight := I} = stats(), P =:= 0 andalso B =:= 0 andalso not I end, drained),
        %% 落ちた時にファイルにあった行は全部入る。落ちる前にメモリにあった行(書き込み中の batch と溜めた行)は入らなくてよい
        Got = fake_ids(Fake),
        Spilled > 0 orelse erlang:error(nothing_spilled),
        ?assertEqual([], InFile -- Got),
        ?assertEqual([], fake_bad(Fake))
    end) end}.

%% 退避の先が無い(spool_path 無し)台は、前のとおり捨てて数える(meter.gap の reason = buffer_full の元)
no_spill_path_still_counts_drops_test_() ->
    {timeout, 120, fun() -> with_fake(fun(Fake, Dir) ->
        start_meter(Fake, Dir, #{spool_path => <<>>}),
        [dleam_meter:record(row(N)) || N <- lists:seq(1, ?N)],
        wait_until(fun() -> #{lost := L} = stats(), maps:get({request, buffer_full}, L, {0, 0, 0}) =/= {0, 0, 0} end, drops_counted),
        #{lost := #{{request, buffer_full} := {Dropped, _, _}}, buffered := B} = stats(),
        ?assert(Dropped > 0),
        ?assert(B =< ?MAX_BUFFER)
    end) end}.

%% 前の起動が書いている最中に落ちて、退避のファイルの末尾が書きかけ(長さだけ書いて中身が足りない)でも、前の読める行と、
%% 起き直した後に退避した行が全部入る(柏木 M3 ゲート 2 P2:書きかけの後ろへ書き足すと、読み戻しが書きかけの長さで次の行の途中へずれ、
%% 後ろの行を黙って失った)
cut_short_tail_does_not_hide_later_rows_test_() ->
    {timeout, 120, fun() -> with_fake(fun(Fake, Dir) ->
        Old = [begin B = term_to_binary(row(N)), <<(byte_size(B)):32, B/binary>> end || N <- lists:seq(1001, 1003)],
        ok = file:write_file(Dir ++ "/meter-lost.bin.spill", [Old, <<100:32, "abc">>]),
        start_meter(Fake, Dir, #{}),
        [dleam_meter:record(row(N)) || N <- lists:seq(1, ?N)],
        wait_until(fun() -> #{spilled := S} = stats(), S >= ?N - ?MAX_BUFFER - 20 end, spilled),
        fake_mode(Fake, ok),
        wait_until(fun() -> #{spill_pending := P, buffered := B, inflight := I} = stats(), P =:= 0 andalso B =:= 0 andalso not I end, drained),
        ?assertEqual(ids(1, ?N) ++ ids(1001, 1003), fake_ids(Fake)),
        ?assertEqual(#{}, maps:get(lost, stats())),
        ?assertEqual([], fake_bad(Fake))
    end) end}.

%% メモリの上限より大きい 1 行(文の行が max_buffer_rows を越える要求)は退避しない ── 読み戻しはメモリの空きに収まる分だけなので、
%% 退避すると読み戻しの先頭で止まり、後ろの退避した行を全部塞ぐ(柏木 M3 ゲート 2 P2)。その 1 行は前のとおり捨てて数え、後ろの行は全部入る
oversized_row_does_not_block_the_spill_test_() ->
    {timeout, 120, fun() -> with_fake(fun(Fake, Dir) ->
        start_meter(Fake, Dir, #{}),
        Stmt = fun(I) -> #{ix => I, command => <<"SELECT">>, ok => true, rows => 1, bytes => 4, json_bytes => 4, us => 1} end,
        Big = (row(61))#{statements := ?MAX_BUFFER + 1, statements_done := ?MAX_BUFFER + 1,
                         stmt_rows := [Stmt(I) || I <- lists:seq(0, ?MAX_BUFFER)]},
        [dleam_meter:record(row(N)) || N <- lists:seq(1, 60)],
        dleam_meter:record(Big),
        [dleam_meter:record(row(N)) || N <- lists:seq(62, ?N)],
        wait_until(fun() -> #{spilled := S} = stats(), S >= ?N - 1 - ?MAX_BUFFER - 20 end, spilled),
        fake_mode(Fake, ok),
        wait_until(fun() -> #{spill_pending := P, buffered := B, inflight := I} = stats(), P =:= 0 andalso B =:= 0 andalso not I end, drained),
        ?assertEqual(ids(1, 60) ++ ids(62, ?N), fake_ids(Fake)),
        ?assertEqual([], fake_bad(Fake))
    end) end}.

%% ---------------------------------------------------------------- 溢れの log

%% logger の handler:前段の log の 1 件ごとに {meter_log, Level, 文} を試しの process へ送る
log(#{level := Level, msg := Msg}, #{config := #{pid := Pid}}) ->
    Text = case Msg of
               {string, S} -> unicode:characters_to_list(S);
               {report, R} -> io_lib:format("~p", [R]);
               {Fmt, Args} -> io_lib:format(Fmt, Args)
           end,
    Pid ! {meter_log, Level, lists:flatten(Text)},
    ok.

drain_logs(Acc) ->
    receive {meter_log, L, T} -> drain_logs([{L, T} | Acc]) after 0 -> lists:reverse(Acc) end.

matching(Logs, Re) -> [T || {_, T} <- Logs, re:run(T, Re, [unicode]) =/= nomatch].

%% 退避のファイルが上限に達して、上限を越えた要求を捨て続ける間の log は、状態に入った時の 1 行だけ(前は 1 本ごとに logger:error を出し、
%% 上限・disk full の間は毎分数千行で disk を埋めた。柏木 M3 ゲート 2 P1-1)。捨てた本数は状態を抜けた時(退避を読み切った時)に 1 行で出し、
%% その数 + DB に入った行 = 来た行(捨てた本数が log に正しく出る)
spill_full_logs_once_per_state_test_() ->
    {timeout, 120, fun() -> with_fake(fun(Fake, Dir) ->
        ok = logger:add_handler(meter_log_test, ?MODULE, #{level => all, config => #{pid => self()}}),
        try
            start_meter(Fake, Dir, #{max_spill_bytes => 3000}),
            [dleam_meter:record(row(N)) || N <- lists:seq(1, ?N)],
            wait_until(fun() -> #{lost := L} = stats(), element(1, maps:get({request, buffer_full}, L, {0, 0, 0})) >= 50 end,
                       many_dropped),
            fake_mode(Fake, ok),
            wait_until(fun() -> #{spill_pending := P, buffered := B, inflight := I} = stats(), P =:= 0 andalso B =:= 0 andalso not I end,
                       drained),
            wait_until(fun() -> not filelib:is_file(Dir ++ "/meter-lost.bin.spill") end, spill_removed),
            Logs = drain_logs([]),
            Written = length(fake_ids(Fake)),
            ?assert(Written < ?N),
            %% 上限に達した 1 行は 1 回だけ(捨てた本数は 50 を越える)
            ?assertEqual(1, length(matching(Logs, "reached 3000 bytes"))),
            %% 抜けた時の 1 行に捨てた本数。その数 + 入った行 = 来た行
            [End] = matching(Logs, "requests were dropped while the spill"),
            {match, [D]} = re:run(End, "^dleam meter: ([0-9]+) requests", [{capture, all_but_first, list}]),
            ?assertEqual(?N, list_to_integer(D) + Written),
            ?assertEqual([], fake_bad(Fake))
        after
            logger:remove_handler(meter_log_test)
        end
    end) end}.

%% 便 Q3(監査 B-P1-1):書きが締め切りを越えた(57014)後は、束を半分(下限 1)に割って送る。DB は 3 件を越える書きを返さない(stall_over)。
%% 直す前は同じ flush_rows(20)件の束を送り直し続け、1 行も書けなかった(all_rows_written を待つ間に時間切れ)。
%% 20 → 10 → 5 → 2 と下げて書ける。行は欠けず重ならない(溜め直しと退避の作りは今どおり)
deadline_halves_the_batch_test_() ->
    {timeout, 120, fun() -> with_fake(fun(Fake, Dir) ->
        fake_mode(Fake, {stall_over, 3}),
        start_meter(Fake, Dir, #{}),
        [dleam_meter:record(row(N)) || N <- lists:seq(1, 20)],
        wait_until(fun() -> length(fake_ids(Fake)) =:= 20 end, all_rows_written),
        wait_until(fun() -> #{spill_pending := P, buffered := B, inflight := I} = stats(), P =:= 0 andalso B =:= 0 andalso not I end, drained),
        ?assertEqual(ids(1, 20), fake_ids(Fake)),
        ?assertEqual(#{}, maps:get(lost, stats())),
        ?assertEqual([], fake_bad(Fake)),
        ?assert(fake_cancels(Fake) >= 3)
    end) end}.
