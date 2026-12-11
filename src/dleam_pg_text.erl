%% dleam_pg_text の玄関。中身は dleam_pg_text_core(Gleam)。Gleam は同名で引数の数の違う関数を持てないので、
%% 元の export(await_end/1・/2、wal_stats_query/0・/1、warm_stats_query/0・/1)をここで出して core へ委譲するだけ。
%% epgsql の command の callback(init・execute・handle_message)もこの module 名で呼ばれる。
-module(dleam_pg_text).
-export([init/1, execute/2, handle_message/4]).
-export([run/2, sync_commit_check/0, wal_stats_query/0, wal_stats_query/1, warm_stats_query/0, warm_stats_query/1,
         stats_row/1, stats_delta/2,
         await_end/1, await_end/2, await_end_drain/2, in_flight/1]).

init(Plan) -> dleam_pg_text_core:init(Plan).
execute(Sock, St) -> dleam_pg_text_core:execute(Sock, St).
handle_message(Type, Payload, Sock, St) -> dleam_pg_text_core:handle_message(Type, Payload, Sock, St).
run(Conn, Plan) -> dleam_pg_text_core:run(Conn, Plan).
sync_commit_check() -> dleam_pg_text_core:sync_commit_check().
wal_stats_query() -> dleam_pg_text_core:wal_stats_query_current().
wal_stats_query(Engine) -> dleam_pg_text_core:wal_stats_query(Engine).
warm_stats_query() -> dleam_pg_text_core:warm_stats_query_current().
warm_stats_query(Engine) -> dleam_pg_text_core:warm_stats_query(Engine).
stats_row(Cells) -> dleam_pg_text_core:stats_row(Cells).
stats_delta(Before, After) -> dleam_pg_text_core:stats_delta(Before, After).
await_end(Ctx) -> dleam_pg_text_core:await_end_default(Ctx).
await_end(Ctx, Ms) -> dleam_pg_text_core:await_end(Ctx, Ms).
await_end_drain(Ctx, Conn) -> dleam_pg_text_core:await_end_drain(Ctx, Conn).
in_flight(Ctx) -> dleam_pg_text_core:in_flight(Ctx).
