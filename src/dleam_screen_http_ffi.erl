%% dleam_screen_http(Gleam の dleam_screen_http_core)の橋。try/catch・try/after・戻りの形の写しだけ(判定は Gleam 側)。
-module(dleam_screen_http_ffi).
-export([try_/1, after_/2, json_decode/1, uri_parse/1, binary_to_int/1]).

%% route の中の throw({reply, Status, Map}) とそれ以外の例外を分ける
try_(Fun) ->
    try {done, Fun()}
    catch throw:{reply, Status, Map} -> {replied, Status, Map};
          Class:Reason -> {thrown, Class, Reason}
    end.

after_(Fun, After) ->
    try Fun() after After() end.

json_decode(Body) ->
    try {ok, json:decode(Body)}
    catch _:_ -> {error, nil}
    end.

uri_parse(Conn) ->
    try {ok, uri_string:parse(Conn)}
    catch _:_ -> {error, nil}
    end.

binary_to_int(V) ->
    try {ok, binary_to_integer(V)}
    catch _:_ -> {error, nil}
    end.
