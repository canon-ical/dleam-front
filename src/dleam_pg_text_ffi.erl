%% dleam_pg_text の薄い FFI(1 関数 = 1 呼び)。selective receive は gleam_erlang の selector で書けない形なのでここだけ。
-module(dleam_pg_text_ffi).
-export([await_reply/5, await_down/2]).

%% run/2 の返事待ち。Timeout は infinity | ms
await_reply(Conn, Mon, CRef, Ref, Timeout) ->
    receive
        {Conn, CRef, Result} -> {reply, Result};
        {dleam_overflow, Ref, Bytes} -> {overflow, Bytes};
        {'DOWN', Mon, process, Conn, Reason} -> {down, Reason}
    after Timeout -> timeout
    end.

%% Mon の 'DOWN' を Ms だけ待つ(受けたら true)
await_down(Mon, Ms) ->
    receive
        {'DOWN', Mon, process, _, _} -> true
    after Ms -> false
    end.
