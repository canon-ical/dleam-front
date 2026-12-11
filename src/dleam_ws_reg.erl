%% 対話の口(dleam_ws)の台ごとの帳簿と、前段どうしの内向きの口(nodes[].ws_peer)。
%%
%% - session の数:認証の前(台ごと)・認証の後(テナントごと・台ごと)。session のプロセスを monitor し、
%%   落ちたら(heap の上限の kill を含む)数を返す
%% - 認証の後の上限に当たった session は、空きを待つ列に来た順に並ぶ(待ちの上限は取引の枠の待ちと同じ)。
%%   列の session は数えない(backend を閉じて待つ。dleam_ws の admitted)。空いたら列の頭から、テナントと台の
%%   両方に空きのある session に渡す。列の長さにも鍵ごとの上限があり(テナントごと・台ごと)、超えた session は
%%   並ばずに full(53300)。heap の上限で kill された待ち手の meter.session の行もここが書く
%% - cancel の鍵:session ごとに前段の BackendKeyData(pid と鍵)を渡す。pid の上位の byte に台の番号 + 1 を入れ、
%%   別の台に着いた CancelRequest はその台へ回す(dleam_ws が見る)
%% - heap の上限で kill された session は、ここが meter.session の行を書く(session のプロセスの中身は残らない)
%% - 内向きの口:他の台の前段の peer_ip から来た TCP だけを受け、最初の 1 行(`DLEAM-WS1 <session id> <台の名>`、
%%   照らす host の id があれば後ろに ` <host>`。TCP の口の session は `DLEAM-PG1` で始まる)を読んでから、その後ろの
%%   byte を session に渡す
-module(dleam_ws_reg).
-behaviour(gen_server).
-export([start/1, acquire/2, acquire_session/3, release/1, register_session/4, sessions/0, node_of_pid/1, cancel/2,
         connect_peer/1, counts/0, stop_sessions/1]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2]).

-define(KEYS, dleam_ws_keys).

%% Conf = #{self, nodes => [#{name, ws_peer, peer_ip}]}
start(#{self := Self, nodes := Nodes} = Conf) ->
    {Ix, _} = lists:foldl(fun(#{name := N}, {Found, I}) ->
                              case N of Self -> {I, I + 1}; _ -> {Found, I + 1} end
                          end, {0, 0}, Nodes),
    persistent_term:put(dleam_ws_self, Self),
    persistent_term:put(dleam_ws_node_ix, Ix),
    persistent_term:put(dleam_ws_nodes, Nodes),
    gen_server:start({local, ?MODULE}, ?MODULE, Conf, []).

%% ok | full。呼び手のプロセスが落ちたら返す
acquire(Key, Limit) ->
    gen_server:call(?MODULE, {acquire, self(), Key, Limit}, 5000).

%% 認証の後の session の上限(テナントと台の両方を一度に取る)。Keys = [{Key, 上限, 待ちの列の上限}]。
%% ok | {wait, Ref} | full。{wait, Ref} のときは WaitMs の内に {dleam_ws_slot, Ref, ok | full} が呼び手に届く(full は
%% 待ちを使い切った)。待っている間は数えない。full は待ちの列がどれかの鍵で上限に達していた(並ばない)。
%% Info = #{id, at_us, forwarded_from}(待つ間に heap の上限で kill されたときの meter.session の行に)
acquire_session(Keys, WaitMs, Info) ->
    gen_server:call(?MODULE, {acquire_session, self(), Keys, WaitMs, Info}, 5000).

release(Key) ->
    gen_server:cast(?MODULE, {release, self(), Key}).

%% {Pid32, Key32}。CancelRequest の照合に使う。database と role は heap の上限で kill されたときの記録に
register_session(Id, AtUs, Database, Role) ->
    gen_server:call(?MODULE, {register, self(), Id, AtUs, Database, Role}, 5000).

sessions() ->
    try gen_server:call(?MODULE, sessions, 5000) catch exit:_ -> [] end.

counts() ->
    gen_server:call(?MODULE, counts, 5000).

%% 前段の止め(SIGTERM、dleam_signal。便 E1):この台の session を全部閉じる。帳簿が見ている session のプロセス(認証の前・
%% 待ちの列・認証の後・回した・継いだ、TCP の口の TLS の前を含む)に {dleam_ws_switched, stop} を送り(往復中は 08007、ほかは
%% 57P01。dleam_ws)、以後に帳簿へ来た session にも同じ合図を送る。全部の session が終わるか WaitMs を過ぎたら返る。ok | timeout
%% TCP の口の TLS の前の接続(dleam_pgwire の conn)は、TLS の前の読みの中なら合図の後の猶予で閉じる(便 E1 r2)。TLS の
%% handshake の最中は合図を読まず、session になってから 57P01 を受けるか、TLS の締め切りで閉じる。止めはそれまで待つ。
%% 止めの間の /v2 の上がりは 101 で受け(dleam/server.gleam)、session が始まりで止めの間と見て 57P01 で閉じる(dleam_ws:stop_first_byte)
stop_sessions(WaitMs) ->
    try gen_server:call(?MODULE, {stop_sessions, WaitMs}, WaitMs + 5000) catch exit:_ -> timeout end.

%% self | {peer, Name} | unknown
node_of_pid(Pid) ->
    Ix = (Pid bsr 24) - 1,
    Nodes = persistent_term:get(dleam_ws_nodes, []),
    case Ix =:= persistent_term:get(dleam_ws_node_ix, -1) of
        true -> self;
        false when Ix >= 0, Ix < length(Nodes) -> {peer, maps:get(name, lists:nth(Ix + 1, Nodes))};
        false -> unknown
    end.

cancel(Pid, Key) ->
    case ets:lookup(?KEYS, Pid) of
        [{Pid, Key, Session}] -> Session ! dleam_ws_cancel, ok;
        _ -> ok
    end.

%% 他の台の内向きの口へ繋ぐ(自分の peer_ip から出る。相手はその IP から来た接続だけ受ける)
connect_peer(Name) ->
    Nodes = persistent_term:get(dleam_ws_nodes, []),
    Self = persistent_term:get(dleam_ws_self),
    case {[N || #{name := Nm} = N <- Nodes, Nm =:= Name], [N || #{name := Nm} = N <- Nodes, Nm =:= Self]} of
        {[#{ws_peer := Port, peer_ip := {ok, Ip}}], Mine} when is_integer(Port) ->
            Src = case Mine of [#{peer_ip := {ok, S}}] -> [{ip, S}]; _ -> [] end,
            gen_tcp:connect(Ip, Port, [binary, {active, true}, {packet, raw}, {nodelay, true} | Src], 2000);
        _ ->
            {error, no_ws_peer}
    end.

%% ---------------------------------------------------------------- gen_server

init(#{self := Self, nodes := Nodes}) ->
    process_flag(trap_exit, true),
    ets:new(?KEYS, [named_table, protected, {read_concurrency, true}]),
    case [N || #{name := Nm} = N <- Nodes, Nm =:= Self] of
        [#{ws_peer := Port, peer_ip := {ok, Ip}}] when is_integer(Port) ->
            {ok, L} = gen_tcp:listen(Port, [binary, {ip, Ip}, {active, false}, {reuseaddr, true}, {packet, raw},
                                            {nodelay, true}, {backlog, 128}]),
            spawn_link(fun() -> accept_loop(L) end);
        _ -> ok
    end,
    {ok, #{counts => #{}, holds => #{}, mons => #{}, sessions => #{}, waiters => []}}.

handle_call({acquire, Pid, Key, Limit}, _From, #{counts := C, holds := H} = St) ->
    N = maps:get(Key, C, 0),
    case N < Limit of
        true ->
            St1 = watch(Pid, St),
            {reply, ok, St1#{counts := C#{Key => N + 1},
                             holds := H#{Pid => [Key | maps:get(Pid, H, [])]}}};
        false ->
            {reply, full, St}
    end;
handle_call({acquire_session, Pid, Keys, WaitMs, Info}, _From, #{waiters := W} = St) ->
    case {fits(Keys, St), queue_full(Keys, W)} of
        {true, _} ->
            {reply, ok, take(Pid, Keys, watch(Pid, St))};
        {false, true} ->
            {reply, full, St};
        {false, false} ->
            Ref = make_ref(),
            Timer = erlang:send_after(WaitMs, self(), {wait_timeout, Ref}),
            Wt = {Ref, Pid, Keys, Timer, Info#{wait_t0 => erlang:monotonic_time(microsecond)}},
            {reply, {wait, Ref}, (watch(Pid, St))#{waiters := W ++ [Wt]}}
    end;
handle_call({register, Pid, Id, AtUs, Db, Role}, _From, #{sessions := S} = St) ->
    Ix = persistent_term:get(dleam_ws_node_ix, 0),
    MyPid = new_pid(Ix),
    %% 鍵は推し量れない乱数で(rand は種が読めれば次が分かる。柏木 P1-9)。0 は避ける
    <<Key0:31, _:1>> = crypto:strong_rand_bytes(4),
    Key = max(1, Key0),
    ets:insert(?KEYS, {MyPid, Key, Pid}),
    St1 = watch(Pid, St),
    {reply, {MyPid, Key}, St1#{sessions := S#{Pid => {MyPid, Id, AtUs, Db, Role}}}};
handle_call({stop_sessions, WaitMs}, From, #{mons := M} = St) ->
    [P ! {dleam_ws_switched, stop} || P <- maps:keys(M)],
    St1 = St#{stopping => true},
    case map_size(M) of
        0 -> {reply, ok, St1};
        _ ->
            erlang:send_after(WaitMs, self(), stop_wait_timeout),
            {noreply, St1#{stop_from => From}}
    end;
handle_call(sessions, _From, #{sessions := S} = St) ->
    {reply, maps:keys(S), St};
handle_call(counts, _From, #{counts := C} = St) ->
    {reply, C, St}.

new_pid(Ix) ->
    <<Low:24>> = crypto:strong_rand_bytes(3),
    P = ((Ix + 1) bsl 24) bor max(1, Low),
    case ets:member(?KEYS, P) of true -> new_pid(Ix); false -> P end.

watch(Pid, #{mons := M} = St) ->
    case M of
        #{Pid := _} -> St;
        _ ->
            %% 止めの間に来た session(新しい上がり・TCP の口)にも止めの合図を送る(便 E1)
            maps:get(stopping, St, false) andalso (Pid ! {dleam_ws_switched, stop}),
            St#{mons := M#{Pid => erlang:monitor(process, Pid)}}
    end.

handle_cast({release, Pid, Key}, #{counts := C, holds := H} = St) ->
    case maps:get(Pid, H, []) of
        [] -> {noreply, St};
        Keys ->
            case lists:member(Key, Keys) of
                true ->
                    {noreply, grant(St#{counts := dec(Key, C), holds := H#{Pid => lists:delete(Key, Keys)}})};
                false ->
                    {noreply, St}
            end
    end;
handle_cast(_, St) ->
    {noreply, St}.

fits(Keys, #{counts := C}) ->
    lists:all(fun({Key, Limit, _}) -> maps:get(Key, C, 0) < Limit end, Keys).

%% 待ちの列に、どれかの鍵で上限の数だけ並んでいる(列は上限で短く保つので、数えるのは列をなめて足りる)
queue_full(Keys, W) ->
    lists:any(fun({Key, _, MaxW}) ->
                  length([x || {_, _, WKeys, _, _} <- W, lists:keymember(Key, 1, WKeys)]) >= MaxW
              end, Keys).

take(Pid, Keys, #{counts := C, holds := H} = St) ->
    C1 = lists:foldl(fun({Key, _, _}, Acc) -> Acc#{Key => maps:get(Key, Acc, 0) + 1} end, C, Keys),
    St#{counts := C1, holds := H#{Pid => [Key || {Key, _, _} <- Keys] ++ maps:get(Pid, H, [])}}.

%% 空きが出たら、列を来た順に見て、全部の鍵に空きのある session に渡す(テナント X の空きを待つ session は、
%% 後ろに並んだテナント Y の session が台の空きを使うのを止めない)
grant(#{waiters := W} = St) ->
    {Keep, St1} = lists:foldl(fun({Ref, Pid, Keys, Timer, _} = Wt, {Acc, S}) ->
                                  case fits(Keys, S) of
                                      true ->
                                          _ = erlang:cancel_timer(Timer),
                                          Pid ! {dleam_ws_slot, Ref, ok},
                                          {Acc, take(Pid, Keys, S)};
                                      false ->
                                          {[Wt | Acc], S}
                                  end
                              end, {[], St}, W),
    St1#{waiters := lists:reverse(Keep)}.

dec(Key, C) ->
    case maps:get(Key, C, 0) of
        N when N =< 1 -> maps:remove(Key, C);
        N -> C#{Key => N - 1}
    end.

handle_info({'DOWN', _, process, Pid, Reason}, #{counts := C, holds := H, mons := M, sessions := S, waiters := W} = St) ->
    C1 = lists:foldl(fun dec/2, C, maps:get(Pid, H, [])),
    %% 待っている間に落ちた session(client が閉じた)は列から外す
    {Gone, W1} = lists:partition(fun({_, P, _, _, _}) -> P =:= Pid end, W),
    [erlang:cancel_timer(T) || {_, _, _, T, _} <- Gone],
    %% 待つ間に heap の上限で kill された(session のプロセスの中身は残らない。行はここが書く)
    [killed_waiting(Info) || Reason =:= killed, {_, _, _, _, Info} <- Gone],
    St0 = St#{counts := C1, holds := maps:remove(Pid, H), mons := maps:remove(Pid, M), waiters := W1},
    case maps:take(Pid, S) of
        {{MyPid, Id, AtUs, Db, Role}, S1} ->
            ets:delete(?KEYS, MyPid),
            Reason =:= killed andalso killed(Id, AtUs, Db, Role),
            {noreply, stop_done(grant(St0#{sessions := S1}))};
        error ->
            {noreply, stop_done(grant(St0))}
    end;
handle_info(stop_wait_timeout, #{stop_from := From} = St) ->
    gen_server:reply(From, timeout),
    {noreply, maps:remove(stop_from, St)};
handle_info({wait_timeout, Ref}, #{waiters := W} = St) ->
    case lists:keytake(Ref, 1, W) of
        {value, {Ref, Pid, _, _, _}, W1} ->
            Pid ! {dleam_ws_slot, Ref, full},
            {noreply, St#{waiters := W1}};
        false ->
            {noreply, St}
    end;
handle_info(_, St) ->
    {noreply, St}.

%% 止めを待つ呼び手(stop_sessions/1)へ、見ている session が無くなったら返す
stop_done(#{stop_from := From, mons := M} = St) when map_size(M) =:= 0 ->
    gen_server:reply(From, ok),
    maps:remove(stop_from, St);
stop_done(St) -> St.

%% heap の上限で kill された session(取引の途中の記録は session と一緒に消える。session の行だけ残す)
killed(Id, AtUs, Db, Role) ->
    logger:warning("dleam: ws session ~s exceeded its memory limit and was killed", [Id]),
    dleam_meter:record(#{leg => ws_session, id => Id, at_us => AtUs, closed_at_us => erlang:system_time(microsecond),
                         forwarded_from => undefined, authed => true, database => Db, role => Role,
                         connect_us => undefined, backend_cpu_ns => undefined, bytes_in => undefined,
                         bytes_out => undefined, transactions => undefined, round_trips => undefined,
                         close_reason => <<"54000">>, limit_hit => <<"heap">>, reductions => undefined,
                         stmt_rows => []}).

%% 待ちの列に居る間に heap の上限で kill された session。待って断った session(53300)と同じく authed = false
%% (session は開いていない)で、待った時間を queue_us に
killed_waiting(#{id := Id, at_us := AtUs, forwarded_from := From, wait_t0 := T0}) ->
    logger:warning("dleam: ws session ~s exceeded its memory limit while waiting for a session slot and was killed", [Id]),
    dleam_meter:record(#{leg => ws_session, id => Id, at_us => AtUs, closed_at_us => erlang:system_time(microsecond),
                         forwarded_from => From, authed => false, database => undefined, role => undefined,
                         connect_us => undefined, backend_cpu_ns => undefined, bytes_in => undefined,
                         bytes_out => undefined, transactions => undefined, round_trips => undefined,
                         close_reason => <<"54000">>, limit_hit => <<"heap">>, reductions => undefined,
                         queue_us => erlang:monotonic_time(microsecond) - T0, stmt_rows => []}).

%% ---------------------------------------------------------------- 内向きの口

accept_loop(L) ->
    case gen_tcp:accept(L) of
        {ok, Sock} ->
            Pid = spawn(fun() -> receive {go, S} -> peer_handshake(S) after 5000 -> ok end end),
            case gen_tcp:controlling_process(Sock, Pid) of
                ok -> Pid ! {go, Sock};
                _ -> gen_tcp:close(Sock)
            end,
            accept_loop(L);
        {error, closed} ->
            ok;
        {error, _} ->
            accept_loop(L)
    end.

peer_handshake(Sock) ->
    Peers = persistent_term:get(dleam_peer_ips, []),
    case inet:peername(Sock) of
        {ok, {Ip, _}} ->
            case lists:member(Ip, Peers) of
                true -> read_line(Sock, Ip, <<>>);
                false -> refuse(Sock, Ip, <<"not a peer address">>)
            end;
        _ -> gen_tcp:close(Sock)
    end.

%% 1 行目の長さの上限(`DLEAM-WS1 ` 10 + id 32 + 空白 1 + 台の名 64 + 空白 1 + host(id 32 + `.` + id_domain)+ 改行 1 に
%% 余裕を見た)。
%% 上限で見るのは 1 行目だけ。1 行目の後ろには回した側が先に受けていた client の byte(startup・password・
%% pipelineConnect で重ねた最初の問い)が同じ recv で続いて届くので、受けた byte の全体では見ない
%% (r4:全体を 200 で見ていたため、長い password と extended の最初の問いを重ねた session を黙って閉じていた)
-define(MAX_LINE, 400).

read_line(Sock, Ip, Buf) ->
    case binary:split(Buf, <<"\n">>) of
        [Line, Rest] when byte_size(Line) =< ?MAX_LINE ->
            case binary:split(Line, <<" ">>, [global]) of
                [Magic, Id, From] when byte_size(Id) =:= 32, byte_size(From) > 0, byte_size(From) =< 64,
                                       Magic =:= <<"DLEAM-WS1">> orelse Magic =:= <<"DLEAM-PG1">> ->
                    _ = dleam_ws:start_peer(Sock, Id, From, Rest, <<>>, iface(Magic)),
                    ok;
                [Magic, Id, From, Host] when byte_size(Id) =:= 32, byte_size(From) > 0, byte_size(From) =< 64,
                                              byte_size(Host) > 0,
                                              Magic =:= <<"DLEAM-WS1">> orelse Magic =:= <<"DLEAM-PG1">> ->
                    _ = dleam_ws:start_peer(Sock, Id, From, Rest, Host, iface(Magic)),
                    ok;
                _ -> refuse(Sock, Ip, <<"malformed first line">>)
            end;
        [_, _] ->
            refuse(Sock, Ip, <<"first line too long">>);
        [_] when byte_size(Buf) > ?MAX_LINE ->
            refuse(Sock, Ip, <<"first line too long">>);
        [_] ->
            case gen_tcp:recv(Sock, 0, 5000) of
                {ok, More} -> read_line(Sock, Ip, <<Buf/binary, More/binary>>);
                {error, Reason} -> refuse(Sock, Ip, iolist_to_binary(io_lib:format("no first line: ~p", [Reason])))
            end
    end.

%% 1 行目の名は client が着いた口:DLEAM-WS1 = 対話の口(/v2)、DLEAM-PG1 = TCP の口(dleam_pgwire)
iface(<<"DLEAM-PG1">>) -> tcp;
iface(<<"DLEAM-WS1">>) -> ws.

%% 内向きの口で断った接続は log に残す(session のプロセスは起きないので meter.session の実行の側の行は無い。
%% 回した側は close_reason を relay_no_reply で書く ── dleam_ws の relay_closed)
refuse(Sock, Ip, Why) ->
    logger:warning(lists:flatten(io_lib:format("dleam: ws peer connection from ~s refused: ~s", [inet:ntoa(Ip), Why]))),
    gen_tcp:close(Sock).
