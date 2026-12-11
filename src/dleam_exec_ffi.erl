%% dleam_exec.gleam から呼ぶ薄い橋(1 関数 = 1 呼び)。判定・分岐は Gleam 側。
-module(dleam_exec_ffi).
-export([identity/1, now_us/0, now_ms/0, try_any/1, try_exit/1, try_exit_after/2, try_after/2, fmt/2,
         take_first_reply/1, take_msg/2, spawn_monitor_heap/2, wait_event/4, await_down/2, flush_reply/1]).

identity(X) -> X.

now_us() -> erlang:monotonic_time(microsecond).
now_ms() -> erlang:monotonic_time(millisecond).

%% try Fun() catch Class:Reason -> {error, {Class, Reason}} end
try_any(Fun) ->
    try {ok, Fun()} catch Class:Reason -> {error, {Class, Reason}} end.

%% try Fun() catch exit:Reason -> {error, Reason} end(exit 以外の class はそのまま上げる)
try_exit(Fun) ->
    try {ok, Fun()} catch exit:Reason -> {error, Reason} end.

%% try Fun() catch exit:Reason -> {error, Reason} after After() end
try_exit_after(Fun, After) ->
    try {ok, Fun()} catch exit:Reason -> {error, Reason} after After() end.

%% try Fun() after After() end
try_after(Fun, After) ->
    try Fun() after After() end.

%% iolist_to_binary(io_lib:format(Format, Args))
fmt(Format, Args) ->
    iolist_to_binary(io_lib:format(Format, Args)).

%% receive {dleam_first_reply, Ref} -> true after 0 -> false end
take_first_reply(Ref) ->
    receive {dleam_first_reply, Ref} -> true after 0 -> false end.

%% receive の 1 通:{row, I, Payload} | {notice, Notice} | drained
take_msg(Ref, Conn) ->
    receive
        {dleam_row, Ref, I, Payload} -> {row, I, Payload};
        {epgsql, Conn, {notice, Notice}} -> {notice, Notice}
    after 0 -> drained
    end.

spawn_monitor_heap(Body, MaxHeapWords) ->
    spawn_opt(Body, [monitor, {max_heap_size, #{size => MaxHeapWords, kill => true, error_logger => true}}]).

%% 締め切りまでの 1 通:{extend, Ms} | {value, V, Stmts} | down_killed | {down_other, Reason} | timeout
wait_event(Pid, Mon, Tag, LeftMs) ->
    receive
        {Tag, extend, Ms} -> {extend, Ms};
        {Tag, Value, Stmts} -> {value, Value, Stmts};
        {'DOWN', Mon, process, Pid, killed} -> down_killed;
        {'DOWN', Mon, process, Pid, Reason} -> {down_other, Reason}
    after LeftMs -> timeout
    end.

await_down(Mon, Pid) ->
    receive {'DOWN', Mon, process, Pid, _} -> ok end.

flush_reply(Tag) ->
    receive {Tag, _, _} -> ok after 0 -> ok end.
