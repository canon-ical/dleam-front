%% dleam_guard の玄関:中身は dleam_guard_core.gleam。元の export を全部出して core へ委譲するだけ
%% (gen_server の callback の先・登録名は dleam_guard のまま。watch/3・unwatch/3 は Guarded = true で /4 へ)
-module(dleam_guard).
-behaviour(gen_server).
-export([start/1, enabled/0, admit/1, watch/3, watch/4, unwatch/3, unwatch/4, stats/0, last_wal/1, remember_wal/2]).
-export([refill/5, retry_after_s/2, allocate/2]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2]).

start(Conf) -> dleam_guard_core:start(Conf).
enabled() -> dleam_guard_core:enabled().
admit(Database) -> dleam_guard_core:admit(Database).
watch(OsPid, Conn, Database) -> watch(OsPid, Conn, Database, true).
watch(OsPid, Conn, Database, Guarded) -> dleam_guard_core:watch(OsPid, Conn, Database, Guarded).
unwatch(OsPid, Database, Wal) -> unwatch(OsPid, Database, Wal, true).
unwatch(OsPid, Database, Wal, Guarded) -> dleam_guard_core:unwatch(OsPid, Database, Wal, Guarded).
stats() -> dleam_guard_core:stats().
last_wal(OsPid) -> dleam_guard_core:last_wal(OsPid).
remember_wal(OsPid, Bytes) -> dleam_guard_core:remember_wal(OsPid, Bytes).
refill(Bucket, Now, Bytes, Rate, Burst) -> dleam_guard_core:refill(Bucket, Now, Bytes, Rate, Burst).
retry_after_s(Until, Now) -> dleam_guard_core:retry_after_s(Until, Now).
allocate(Bytes, Weights) -> dleam_guard_core:allocate(Bytes, Weights).
%% gen_server の状態は外(sys:get_state)では元と同じ map。core の中の record とは callback の出入りで写す
init(Conf) ->
    {ok, St} = dleam_guard_core:init(Conf),
    {ok, dleam_guard_ffi:st_to_map(St)}.
handle_call(Msg, From, Map) ->
    {reply, Reply, St} = dleam_guard_core:handle_call(Msg, From, dleam_guard_ffi:map_to_st(Map)),
    {reply, Reply, dleam_guard_ffi:st_to_map(St)}.
handle_cast(Msg, Map) ->
    {noreply, St} = dleam_guard_core:handle_cast(Msg, dleam_guard_ffi:map_to_st(Map)),
    {noreply, dleam_guard_ffi:st_to_map(St)}.
handle_info(Msg, Map) ->
    {noreply, St} = dleam_guard_core:handle_info(Msg, dleam_guard_ffi:map_to_st(Map)),
    {noreply, dleam_guard_ffi:st_to_map(St)}.
