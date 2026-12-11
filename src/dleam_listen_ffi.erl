%% dleam_listen.gleam から呼ぶ薄い橋(receive と try/catch だけ。判定は Gleam 側)。
-module(dleam_listen_ffi).
-export([catch_call/3, catch_lookup/2, rescue/1, quietly/1, receive_notify/1, receive_tcp/1, set_active_once/1]).

%% catch gen_server:call(Pid, Msg, Ms)
catch_call(Pid, Msg, Ms) ->
    catch gen_server:call(Pid, Msg, Ms).

%% catch ets:lookup(Tab, Key)
catch_lookup(Tab, Key) ->
    catch ets:lookup(Tab, Key).

%% try F() の値を {ok, V} に、投げられたら {error, nil}
rescue(F) ->
    try {ok, F()} catch _:_ -> {error, nil} end.

%% 投げられても気にせず F() を呼ぶ
quietly(F) ->
    try F() of _ -> nil catch _:_ -> nil end.

%% mailbox に在る {dleam_listen, {notify, Chan, Bin}} を 1 つ取る(待たない)。{ok, Bin} | {error, nil}
receive_notify(Chan) ->
    receive
        {dleam_listen, {notify, Chan, B}} -> {ok, B}
    after 0 -> {error, nil}
    end.

%% mailbox に在る {tcp, Sock, Data} を 1 つ取る(待たない)。{ok, Data} | {error, nil}
receive_tcp(Sock) ->
    receive
        {tcp, Sock, Data} -> {ok, Data}
    after 0 -> {error, nil}
    end.

set_active_once(Sock) ->
    inet:setopts(Sock, [{active, once}]) =:= ok.
