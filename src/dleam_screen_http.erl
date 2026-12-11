%% 画面の口の HTTP の側の玄関。中身は dleam_screen_http_core(Gleam)。Gleam は同じ名前で引数の数が違う関数を持てないので、
%% 元の export(serve/4・serve/6・parse_conn/1)をここで出して委譲するだけ。
-module(dleam_screen_http).
-export([serve/4, serve/6, parse_conn/1]).

%% Opts = #{internal, relay, self, request_id(32 桁の hex)}
serve(Path, Headers, Body, Opts) -> dleam_screen_http_core:serve_with(Path, Headers, Body, Opts).

serve(Path, Headers, Body, Internal, Relay, Self) ->
    dleam_screen_http_core:serve(Path, Headers, Body, Internal, Relay, Self).

parse_conn(Conn) -> dleam_screen_http_core:parse_conn(Conn).
