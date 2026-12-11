%% dleam_pgwire.gleam から呼ぶ薄い橋(receive と catch だけ。判定は Gleam 側)。
-module(dleam_pgwire_ffi).
-export([raw_spawn/1, raw_spawn_link/1, recv_once/2, set_active_once/1, receive_exit/1, await_go/1, receive_self_check/1,
         tcp_close_quiet/1, ssl_close_quiet/1, tcp_send_quiet/2]).

%% active once で届いた 1 つを読む。{data, Bin} | closed | stop | timeout
recv_once(Sock, Ms) ->
    receive
        {tcp, Sock, More} -> {data, More};
        {tcp_closed, Sock} -> closed;
        {tcp_error, Sock, _} -> closed;
        {dleam_ws_switched, stop} -> stop
    after Ms ->
        timeout
    end.

%% ok なら true、{error, _} なら false
set_active_once(Sock) ->
    inet:setopts(Sock, [{active, once}]) =:= ok.

%% 見張りが link した accept のプロセスの EXIT を待つ。理由を返す
receive_exit(Pid) ->
    receive {'EXIT', Pid, Reason} -> Reason end.

%% accept したプロセスが socket を受け取る。{ok, Sock} | {error, nil}
await_go(Ms) ->
    receive {go, S} -> {ok, S} after Ms -> {error, nil} end.

receive_self_check(Ms) ->
    receive {dleam_pgwire_self_check, R} -> R after Ms -> {error, timeout} end.

tcp_close_quiet(Sock) ->
    catch gen_tcp:close(Sock),
    nil.

ssl_close_quiet(Sock) ->
    catch ssl:close(Sock),
    nil.

tcp_send_quiet(Sock, Data) ->
    catch gen_tcp:send(Sock, Data),
    nil.

raw_spawn(F) -> spawn(F).

raw_spawn_link(F) -> spawn_link(F).
