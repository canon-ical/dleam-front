%% dleam_pool(Gleam の dleam_pool_core)から呼ぶ薄い橋。1 関数 = 1 呼びか、項の形の写しだけ。判定・分岐は入れない。
-module(dleam_pool_ffi).
-export([coerce/1, try_badarg/1, try_exit/1, try_any/1, erlang_catch/1, with_cleanup/2,
         queue_out/1, st_to_map/1, map_to_st/1, log/3, spawn_fun/1]).

coerce(X) -> X.

%% error:badarg だけ拾う(ets の表が無い間)
try_badarg(F) ->
    try {ok, F()} catch error:badarg -> {error, nil} end.

%% exit だけ拾う(gen_server:call の落ち)
try_exit(F) ->
    try {ok, F()} catch exit:Reason -> {error, Reason} end.

%% `_ = (catch ...)` の写し
try_any(F) ->
    try {ok, F()} catch _:_ -> {error, nil} end.

%% `catch F()` そのまま(落ちは {'EXIT', _} で返る)
erlang_catch(F) ->
    catch F().

%% try ... after
with_cleanup(Body, After) ->
    try Body() after After() end.

spawn_fun(F) -> spawn(F).

queue_out(Q) ->
    case queue:out(Q) of
        {{value, V}, Q1} -> {ok, {V, Q1}};
        {empty, _} -> {error, nil}
    end.

log(Level, Fmt, Args) ->
    logger:log(Level, unicode:characters_to_list(Fmt), Args).

%% 池の状態:Gleam の record {pool_st, ...} と、sys:get_state を読む試験が見る map の写し(項の形の写しだけ)
-define(NAMES, [key, conf, gen, used, idle, busy, waiters, verified, ctxs, raws, closing, reopen, retiring,
                reopen_hold, owners, born, evicting]).

st_to_map(Rec) ->
    [pool_st | Vals] = tuple_to_list(Rec),
    M = maps:from_list(lists:zip(?NAMES, Vals)),
    case maps:get(evicting, M) of
        none -> maps:remove(evicting, M);
        {some, E} -> M#{evicting := E}
    end.

map_to_st(M) ->
    Ev = case maps:find(evicting, M) of
             {ok, E} -> {some, E};
             error -> none
         end,
    list_to_tuple([pool_st | [maps:get(N, M) || N <- lists:droplast(?NAMES)]] ++ [Ev]).
