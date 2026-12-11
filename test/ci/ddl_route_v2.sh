#!/usr/bin/env bash
# 段 ddl-route-v2(契約 2026-12-04_01 r3 の便 D2b、設計 39 `ddl-route.v0.md` の (9)「D2b の試験」1〜11 と D2a の柏木 P1-1):
# /v2・TCP は文の種類で接続を選び、取引の途中の DDL・COPY は照らして DDL の接続へ移す。run.sh の tcp の段の後(試験の build)。
# 前段 a・b を tcp の節つき・max_request_bytes 1 MiB(試し 5 の覚えの上)で起こし直し、終わりに節なしへ戻す。
# 核の代わり(event trigger と COPY の既定の関数)は ddl_route_v2.py の頭。12(一括の列の待ち切れの分け)は test/dleam_ddl_verdict_test.gleam。
#
#   D2B_ONLY=<正規表現>   ddl_route_v2.py の step の名(t1-tls・t1-ws・t2〜t11・p1)を絞る(壊しの台本 ddl-route-v2-mutants.sh)
set -euo pipefail
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
. "$here/ports.sh"
front_dir=$(cd "$here/../.." && pwd)
ci=${DLEAM_CI_DIR:-$front_dir/.ci}
cluster=$here/cluster.sh
max_req=1048576
sql_a() { DB=${2:-postgres} "$cluster" sql a "$1"; }

fronts() { for n in a b; do "$cluster" front "$n" stop; done; for n in a b; do "$cluster" front "$n" start; done; }
cleanup() { [[ ${D2B_KEEP_FRONTS:-0} == 1 ]] || DLEAM_CI_TCP=0 fronts >/dev/null 2>&1 || true; }
trap cleanup EXIT
if [[ ${D2B_NO_RESTART:-0} != 1 ]]; then
  DLEAM_CI_TCP=1 DLEAM_CI_LIMITS="{\"max_request_bytes\":$max_req}" fronts > /dev/null
fi

for d in d2b_a; do sql_a "drop database if exists $d with (force)" >/dev/null; done
for r in dleam_ddl_d2b_a d2b_a_exit d2b_a; do sql_a "drop role if exists $r" >/dev/null; done
sql_a "create role d2b_a login password 'app-pass'"
sql_a "create database d2b_a owner d2b_a"
sql_a "revoke connect on database d2b_a from public"
sql_a "create role dleam_ddl_d2b_a login password 'ddl-pass' in role d2b_a"
sql_a "create role d2b_a_exit login replication password 'exit-pass'"
sql_a "grant connect on database d2b_a to d2b_a, dleam_ddl_d2b_a, d2b_a_exit"
# 核の代わり(素の PG):E2 の event trigger・COPY の E2(列の既定と問いの WHERE の immutable の関数)・1 文の WAL の上限の文言。
# 台の管理の psql(superuser)は断らない
sql_a "$(cat <<'SQL'
create schema dleam_stub;
grant usage on schema dleam_stub to public;
create sequence dleam_stub.e2_calls;
grant usage, select on sequence dleam_stub.e2_calls to public;
create function dleam_stub.lane_ok() returns boolean language sql stable as $f$
  select coalesce(current_setting('_dleam.lane', true), '') = 'ddl' or (select rolsuper from pg_roles where rolname = session_user) $f$;
create function dleam_stub.e2_raise(tag text) returns void language plpgsql as $f$ begin
  perform nextval('dleam_stub.e2_calls');
  raise exception using errcode = '25001', message = 'DDL cannot join a transaction that started on the data connection',
    detail = format('This transaction ran data statements before %s, and their results could not be repeated on the DDL connection.', tag),
    hint = 'Retry the transaction, or put the DDL statement before the data statements.'; end $f$;
create function dleam_stub.e2() returns event_trigger language plpgsql as $f$ begin
  if not dleam_stub.lane_ok() then perform dleam_stub.e2_raise(tg_tag); end if; end $f$;
create event trigger dleam_stub_e2 on ddl_command_start execute function dleam_stub.e2();
create function dleam_stub.copy_guard() returns int language plpgsql immutable as $f$ begin
  if not dleam_stub.lane_ok() then perform dleam_stub.e2_raise('COPY'); end if; return 0; end $f$;
create function dleam_stub.limit_wal() returns trigger language plpgsql as $f$ begin
  raise exception using errcode = '53400', message = 'statement WAL size exceeds "dleam.statement_wal_limit" (4000000 bytes)'; end $f$;
select nextval('dleam_stub.e2_calls');
SQL
)" d2b_a >/dev/null
sql_a "$(cat <<'SQL'
set role d2b_a;
create table schema_migrations(v text);
create table lk(v int); insert into lk values (0);
create table b6(x int);
create table ct(x int, g int default dleam_stub.copy_guard());
create table limited(x int);
reset role;
create trigger t before insert on limited for each row execute function dleam_stub.limit_wal();
SQL
)" d2b_a >/dev/null

wait_up() { for _ in $(seq 1 150); do python3 -I -c "
import sys; sys.path.insert(0, '$here')
from tcp_wire import login
r, e = login($DLEAM_TCP_A, 'd2b_a', 'app-pass', db='d2b_a')
sys.exit(0 if r else 1)" 2>/dev/null && return 0; sleep 0.2; done; return 1; }
wait_up || { echo "FAIL the front's TCP port did not answer"; exit 1; }

D2B_MAX_REQUEST_BYTES=$max_req D2B_SOCK=$("$cluster" sock) D2B_PORT_A=$DLEAM_PORT_A \
  python3 -I "$here/ddl_route_v2.py" "$DLEAM_TCP_A" "$DLEAM_FRONT_A" "$cluster" "${D2B_ONLY:-.}"
