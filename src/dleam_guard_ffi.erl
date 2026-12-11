%% dleam_guard の薄い FFI:try / catch の包みだけ(判定・分岐は dleam_guard.gleam)
-module(dleam_guard_ffi).
-export([catch_any/1, catch_badarg/1, lookup_or_empty/2, connect/4, squery/2, st_to_map/1, map_to_st/1]).

%% catch Expr(結果は捨てる)
catch_any(F) ->
    catch F(),
    ok.

%% try F() catch error:badarg -> ok(ets の表が無いとき)
catch_badarg(F) ->
    try F() catch error:badarg -> ok end,
    ok.

%% try ets:lookup(Tab, Key) catch error:badarg -> []
lookup_or_empty(Tab, Key) ->
    try ets:lookup(Tab, Key) catch error:badarg -> [] end.

%% try epgsql:connect(...) of {ok, C} | {error, R} catch _:R
connect(Host, User, Password, Opts) ->
    try epgsql:connect(Host, User, Password, Opts) of
        {ok, C} -> {ok, C};
        {error, R} -> {error, R}
    catch _:R -> {error, R}
    end.

%% try epgsql:squery(C, Sql) of {ok, _, Rows} | {error, E} catch _:R
squery(C, Sql) ->
    try epgsql:squery(C, Sql) of
        {ok, _, Rows} -> {ok, Rows};
        {error, E} -> {error, E}
    catch _:R -> {error, R}
    end.

%% ---- gen_server の状態:core の中は Gleam の record、外(sys:get_state)は元と同じ map。callback の出入りで写す
%% St = {st, conf, conn, retry_at, broken, watched, ended, buckets, lsn, others, others_db, streams, streams_fn, blind,
%%       stream_wal, wal, unattributed, padding, sampled_at, hits, reads, read_errors, deferred, stream_read, streams_now}
%% Entry = {entry, key, conn, ctx, db, mon, cpu, alloc, wbase, guarded, cpu_end, exact}(Option は none | {some, X})
st_to_map({st, Conf, Conn, RetryAt, Broken, Watched, Ended, Buckets, Lsn, Others, OthersDb, Streams, StreamsFn, Blind,
           StreamWal, Wal, Unattributed, Padding, SampledAt, Hits, Reads, ReadErrors, Deferred, _StreamRead, _StreamsNow}) ->
    #{conf => Conf, conn => out(Conn), retry_at => RetryAt, broken => Broken,
      watched => maps:map(fun(_, E) -> entry_to_map(E, false) end, Watched),
      ended => [entry_to_map(E, true) || E <- Ended],
      buckets => Buckets, lsn => out(Lsn), others => maps:map(fun(_, C) -> out(C) end, Others), others_db => OthersDb,
      streams => Streams, streams_fn => StreamsFn, blind => Blind, stream_wal => StreamWal, wal => Wal,
      unattributed => Unattributed, padding => Padding, sampled_at => SampledAt, hits => Hits, reads => Reads,
      read_errors => ReadErrors, deferred => Deferred}.

map_to_st(#{conf := Conf, conn := Conn, retry_at := RetryAt, broken := Broken, watched := Watched, ended := Ended,
            buckets := Buckets, lsn := Lsn, others := Others, others_db := OthersDb, streams := Streams,
            streams_fn := StreamsFn, blind := Blind, stream_wal := StreamWal, wal := Wal, unattributed := Unattributed,
            padding := Padding, sampled_at := SampledAt, hits := Hits, reads := Reads, read_errors := ReadErrors,
            deferred := Deferred}) ->
    {st, Conf, inn(Conn), RetryAt, Broken, maps:map(fun(_, E) -> map_to_entry(E) end, Watched),
     [map_to_entry(E) || E <- Ended], Buckets, inn(Lsn), maps:map(fun(_, C) -> inn(C) end, Others), OthersDb, Streams,
     StreamsFn, Blind, StreamWal, Wal, Unattributed, Padding, SampledAt, Hits, Reads, ReadErrors, Deferred, none, none}.

entry_to_map({entry, Key, Conn, Ctx, Db, Mon, Cpu, Alloc, Wbase, Guarded, CpuEnd, Exact}, Ended) ->
    Base = #{key => Key, conn => Conn, ctx => Ctx, db => Db, mon => Mon, cpu => out(Cpu), alloc => Alloc,
             wbase => out(Wbase), guarded => Guarded},
    case Ended of
        true -> Base#{cpu_end => out(CpuEnd), exact => out(Exact)};
        false -> Base
    end.

map_to_entry(#{key := Key, conn := Conn, ctx := Ctx, db := Db, mon := Mon, cpu := Cpu, alloc := Alloc, wbase := Wbase,
               guarded := Guarded} = E) ->
    {entry, Key, Conn, Ctx, Db, Mon, inn(Cpu), Alloc, inn(Wbase), Guarded, inn(maps:get(cpu_end, E, undefined)),
     inn(maps:get(exact, E, undefined))}.

out(none) -> undefined;
out({some, X}) -> X.

inn(undefined) -> none;
inn(X) -> {some, X}.
