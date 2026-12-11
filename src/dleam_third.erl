%% 3 本目の枠(契約 2026-12-01_09 の便 C2、設計 D0 v0 の 4 節):テナント(database)に 1 つの数 {third, Db}。
%%
%% 便 D2a・D2b(設計 39 `ddl-route.v0.md` の (5)):DDL の接続は**別の数** `{ddl, Db}`(テナントに 1 本)で数え、出口と同時に持てる
%% (3 本目の枠 Db は出口だけ)。/sql の DDL を含む取引(with_ddl/3)と /v2・TCP の DDL の接続の取引(dleam_ws の lease_conn)は種類 conn、
%% DDL の role の TCP の session(dleam_ws の admitted_keys)は種類 ddl で取る(種類が違えば同じ鍵を同時に持てない = テナントに 1 本)
%%
%% - 持ち手の種類で上限が替わる:DDL の接続(conn・ddl)なら 1 本、出口(replication = database)なら
%%   `limits.repl_sessions_per_tenant`(既定 2。apply 1 と初期の写し 1)本まで。数えは role でなく database ごと
%% - (前の「DDL と出口は同時に持てない」は便 D2b で無くなった。DDL と出口は別の鍵)
%% - 空かなければ来た順に待つ。待つ時間は呼び手が渡す(session の待ちと同じ queue_wait_ms)。過ぎれば full
%% - 持ち手と待ち手のプロセスを monitor し、落ちたら返す(heap の上限の kill・締め切りの kill を含む)
%%
%% 待ちの知らせは dleam_ws_reg の session の待ちと同じ形 `{dleam_ws_slot, Ref, ok | full}`(dleam_ws の session_waited が受ける)。
%% HTTP の DDL の口は acquire_sync/3 で呼び手のプロセスを止めて待つ
-module(dleam_third).
-behaviour(gen_server).
-export([start/0, acquire/3, acquire_sync/3, release/1, count/0, holders/1, with_ddl/3, refusal/0, ddl_conn_key/1]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2]).

%% 1 テナントの待ち手の上限(越えたら待たずに full)
-define(MAX_WAITERS, 16).

start() ->
    case whereis(?MODULE) of
        undefined -> gen_server:start({local, ?MODULE}, ?MODULE, [], []);
        Pid -> {ok, Pid}
    end.

%% 客に返す断り(FATAL 53300。HTTP の DDL の口は今と同じ busy)
refusal() ->
    <<"dleam: the tenant's DDL/dump/exit connection is in use">>.

%% Kind = ddl | exit。ok | {wait, Ref} | full。{wait, Ref} のときは WaitMs の内に {dleam_ws_slot, Ref, ok | full} が
%% 呼び手に届く。取った枠は release/1 か、呼び手のプロセスの終わりで返る
acquire(Db, Kind, WaitMs) ->
    gen_server:call(?MODULE, {acquire, self(), Db, Kind, limit(Kind), WaitMs, async}, 5000).

%% 待つ間は呼び手を止める。ok | busy
acquire_sync(Db, Kind, WaitMs) ->
    try gen_server:call(?MODULE, {acquire, self(), Db, Kind, limit(Kind), WaitMs, sync}, WaitMs + 5000) of
        ok -> ok;
        _ -> busy
    catch exit:_ -> busy
    end.

release(Db) ->
    gen_server:cast(?MODULE, {release, self(), Db}).

%% 台の全部のテナントの持ち手の数(meter.conn_sample の third)
count() ->
    try gen_server:call(?MODULE, count, 1000) catch exit:_ -> 0 end.

%% {Kind | none, 持ち手の数}(試し)
holders(Db) ->
    gen_server:call(?MODULE, {holders, Db}, 1000).

%% /sql の DDL の接続の数の鍵(テナントごと。出口の数 Db とは別の鍵)
ddl_conn_key(Database) -> {ddl, Database}.

%% /sql:DDL を含む取引(Lane = ddl)は、DDL の接続の枠 {ddl, Db} を取ってから流す(取れなければ待ち、session_wait_ms で {error, busy})。
%% DML の取引(Lane = dml)は取らない。Fun は枠の内で呼ぶ
with_ddl(Database, ddl, Fun) ->
    WaitMs = maps:get(session_wait_ms, persistent_term:get(dleam_ws_conf, #{}), 2000),
    Key = ddl_conn_key(Database),
    case acquire_sync(Key, conn, WaitMs) of
        ok -> try Fun() after release(Key) end;
        busy -> {error, busy}
    end;
with_ddl(_Database, _Lane, Fun) ->
    Fun().

limit(ddl) -> 1;
limit(conn) -> 1;
limit(exit) -> max(1, maps:get(repl_sessions, persistent_term:get(dleam_ws_conf, #{}), 2)).

%% ---------------------------------------------------------------- gen_server
%% tenants:Db => {Kind, [Pid]}、waiters:Db => [{Ref, Pid, Kind, Limit, Timer, How}](先頭が古い)、
%% mons:Pid => {MRef, 数}(持つ枠と待ちの合計)

init([]) ->
    {ok, #{tenants => #{}, waiters => #{}, mons => #{}}}.

handle_call({acquire, Pid, Db, Kind, Limit, WaitMs, How}, From, #{tenants := T, waiters := W} = St) ->
    Ws = maps:get(Db, W, []),
    case Ws =:= [] andalso fits(Kind, Limit, maps:get(Db, T, none)) of
        true ->
            {reply, ok, hold(Pid, Db, Kind, watch(Pid, St))};
        false when length(Ws) >= ?MAX_WAITERS ->
            {reply, full, St};
        false ->
            Ref = make_ref(),
            Timer = erlang:send_after(WaitMs, self(), {wait_timeout, Db, Ref}),
            St1 = watch(Pid, St),
            case How of
                async ->
                    {reply, {wait, Ref}, St1#{waiters := W#{Db => Ws ++ [{Ref, Pid, Kind, Limit, Timer, async}]}}};
                sync ->
                    {noreply, St1#{waiters := W#{Db => Ws ++ [{Ref, Pid, Kind, Limit, Timer, {sync, From}}]}}}
            end
    end;
handle_call(count, _From, #{tenants := T} = St) ->
    %% 出口と DDL の role の TCP の持ち手の数(/sql・/v2・TCP の取引の DDL の接続 {ddl, Db} の種類 conn は pool の数えにある。
    %% DDL の role の TCP の session は便 D2b から {ddl, Db} を種類 ddl で持つ)
    {reply, lists:sum([length(Ps) || {Db, {K, Ps}} <- maps:to_list(T), not is_tuple(Db) orelse K =:= ddl]), St};
handle_call({holders, Db}, _From, #{tenants := T} = St) ->
    {reply, case maps:get(Db, T, none) of none -> {none, 0}; {K, Ps} -> {K, length(Ps)} end, St}.

handle_cast({release, Pid, Db}, #{tenants := T} = St) ->
    case maps:get(Db, T, none) of
        {_, Ps} -> case lists:member(Pid, Ps) of
                       true -> {noreply, grant(Db, unwatch(Pid, drop_holder(Pid, Db, St)))};
                       false -> {noreply, St}
                   end;
        none -> {noreply, St}
    end.

handle_info({wait_timeout, Db, Ref}, #{waiters := W} = St) ->
    Ws = maps:get(Db, W, []),
    case lists:keytake(Ref, 1, Ws) of
        {value, {Ref, Pid, _, _, _, How}, Rest} ->
            answer(How, Ref, Pid, full),
            St1 = unwatch(Pid, St#{waiters := put_list(Db, Rest, W)}),
            %% 頭の待ち手が抜けたので、後ろの待ち手に空きが合うかもしれない
            {noreply, grant(Db, St1)};
        false ->
            {noreply, St}
    end;
handle_info({'DOWN', _MRef, process, Pid, _}, #{tenants := T, waiters := W, mons := M} = St) ->
    Dbs = lists:usort([Db || {Db, {_, Ps}} <- maps:to_list(T), lists:member(Pid, Ps)]
                      ++ [Db || {Db, Ws} <- maps:to_list(W), lists:keymember(Pid, 2, Ws)]),
    T1 = maps:fold(fun(Db, {K, Ps}, Acc) ->
                           case [P || P <- Ps, P =/= Pid] of
                               [] -> maps:remove(Db, Acc);
                               Ps1 -> Acc#{Db => {K, Ps1}}
                           end
                   end, T, T),
    W1 = maps:fold(fun(Db, Ws, Acc) ->
                           [erlang:cancel_timer(Tm) || {_, P, _, _, Tm, _} <- Ws, P =:= Pid],
                           put_list(Db, [X || {_, P, _, _, _, _} = X <- Ws, P =/= Pid], Acc)
                   end, W, W),
    St1 = St#{tenants := T1, waiters := W1, mons := maps:remove(Pid, M)},
    {noreply, lists:foldl(fun grant/2, St1, Dbs)};
handle_info(_, St) ->
    {noreply, St}.

%% 持ち手の種類が同じで上限の内なら入れる。誰も持っていなければ入れる
fits(_Kind, _Limit, none) -> true;
fits(Kind, Limit, {Kind, Ps}) -> length(Ps) < Limit;
fits(_, _, _) -> false.

hold(Pid, Db, Kind, #{tenants := T} = St) ->
    Ps = case maps:get(Db, T, none) of none -> []; {_, P} -> P end,
    St#{tenants := T#{Db => {Kind, [Pid | Ps]}}}.

drop_holder(Pid, Db, #{tenants := T} = St) ->
    case maps:get(Db, T, none) of
        none -> St;
        {K, Ps} ->
            case lists:member(Pid, Ps) of
                false -> St;
                true ->
                    case lists:delete(Pid, Ps) of
                        [] -> St#{tenants := maps:remove(Db, T)};
                        Ps1 -> St#{tenants := T#{Db => {K, Ps1}}}
                    end
            end
    end.

%% 来た順に渡す:列の頭が合わなければ後ろも渡さない(DDL の待ち手を出口が追い越し続けない)
grant(Db, #{tenants := T, waiters := W} = St) ->
    case maps:get(Db, W, []) of
        [{Ref, Pid, Kind, Limit, Timer, How} | Rest] ->
            case fits(Kind, Limit, maps:get(Db, T, none)) of
                true ->
                    erlang:cancel_timer(Timer),
                    answer(How, Ref, Pid, ok),
                    grant(Db, hold(Pid, Db, Kind, St#{waiters := put_list(Db, Rest, W)}));
                false ->
                    St
            end;
        [] ->
            St
    end.

answer(async, Ref, Pid, Result) -> Pid ! {dleam_ws_slot, Ref, Result};
answer({sync, From}, _Ref, _Pid, Result) -> gen_server:reply(From, Result).

put_list(Db, [], W) -> maps:remove(Db, W);
put_list(Db, L, W) -> W#{Db => L}.

watch(Pid, #{mons := M} = St) ->
    case maps:get(Pid, M, none) of
        none -> St#{mons := M#{Pid => {erlang:monitor(process, Pid), 1}}};
        {MRef, N} -> St#{mons := M#{Pid => {MRef, N + 1}}}
    end.

unwatch(Pid, #{mons := M} = St) ->
    case maps:get(Pid, M, none) of
        none -> St;
        {MRef, 1} -> erlang:demonitor(MRef, [flush]), St#{mons := maps:remove(Pid, M)};
        {MRef, N} -> St#{mons := M#{Pid => {MRef, N - 1}}}
    end.
