%% dleam_meter.gleam の薄い FFI。1 関数 = 1 呼び。判定・分岐は Gleam 側。
-module(dleam_meter_ffi).
-export([pd_get/1, pd_put/2, pd_erase/1, try_call/1, worker_receive/1]).

%% プロセス辞書(get/put/erase)
pd_get(Key) ->
    case get(Key) of
        undefined -> {error, nil};
        V -> {ok, V}
    end.

pd_put(Key, V) ->
    put(Key, V),
    nil.

pd_erase(Key) ->
    case erase(Key) of
        undefined -> {error, nil};
        V -> {ok, V}
    end.

%% try … catch(落ちたら {error, {Class, Reason}})
try_call(F) ->
    try F() of
        V -> {ok, V}
    catch
        Class:Reason -> {error, {Class, Reason}}
    end.

%% worker の receive。Conn は今持つ接続(その接続の EXIT だけを分ける)
worker_receive(Conn) ->
    receive
        {write, From, Ref, Target, Conf, Sql} -> {w_write, From, Ref, Target, Conf, Sql};
        {'EXIT', Conn, _} -> exit_conn;
        {'EXIT', _, _} -> exit_other
    end.
