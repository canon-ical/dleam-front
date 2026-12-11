%% dleam_screen.gleam の薄い FFI(1 関数 = 1 呼び。判定・分岐は dleam_screen.gleam に置く)。
-module(dleam_screen_ffi).
-export([identity/1, throw_http/2, throw_term/1, catch_http/1, try_catch/1, try_after/2, json_decode_try/1,
         b64u_decode/1, b64u_encode/1, format/2, await/3]).

%% Gleam の型を外す(Dynamic ⇄ 実の型)。値は触らない
identity(X) -> X.

%% fail/3 の本体。{http, Status, Map} を throw する
throw_http(Status, Map) -> throw({http, Status, Map}).

throw_term(T) -> throw(T).

%% throw:{http, Status, Map} だけを拾う(ほかの例外は通す)。-> {ok, Value} | {error, {Status, Map}}
catch_http(F) ->
    try {ok, F()}
    catch throw:{http, Status, Map} -> {error, {Status, Map}}
    end.

%% 例外を全部拾う。-> {ok, Value} | {error, {Class, Reason}}
try_catch(F) ->
    try {ok, F()}
    catch Class:Reason -> {error, {Class, Reason}}
    end.

%% try F() after After() end
try_after(F, After) ->
    try F() after After() end.

%% -> {ok, Term} | {error, nil}
json_decode_try(Raw) ->
    try {ok, json:decode(Raw)}
    catch _:_ -> {error, nil}
    end.

%% -> {ok, Raw} | {error, nil}
b64u_decode(B) ->
    try {ok, base64:decode(B, #{mode => urlsafe, padding => false})}
    catch _:_ -> {error, nil}
    end.

b64u_encode(Bin) -> base64:encode(Bin, #{mode => urlsafe, padding => false}).

%% iolist_to_binary(io_lib:format(Fmt, Args))
format(Fmt, Args) -> iolist_to_binary(io_lib:format(Fmt, Args)).

%% receive {Ref, Node, R} -> {Node, R} after Timeout -> Default end
await(Ref, Timeout, Default) ->
    receive {Ref, Node, R} -> {Node, R} after Timeout -> Default end.
