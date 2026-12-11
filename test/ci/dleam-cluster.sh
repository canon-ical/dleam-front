#!/usr/bin/env bash
# 便 dleam-ddl の CI 用:Dleam の build(pg/build.sh の deb を root なしで展開)の primary と streaming の standby、
# 前段 1 つ(front-d)。cluster.sh の台(素の PGDG)とは別の dir・port。
#
#   dleam-cluster.sh up | down | sql <SQL>(db は env DB、既定 postgres) | front start|stop | sock | available
#
# 環境変数:
#   DLEAM_DDL_PG_DEBS     Dleam の deb の dir(postgresql-18・postgresql-client-18・libpq5 の *+dleam* の deb があるところ)。
#                         無ければ available が失敗し、呼ぶ側(ddl.mjs)がこの段を skip と出す
#   DLEAM_DDL_PORT_D / _S / DLEAM_DDL_FRONT   port(ports.sh の base+81・82・91)
#   DLEAM_CI_LIMITS / DLEAM_CI_DDL   前段の設定の limits / ddl の節(front start のたびに読む)
# 置き場は $DLEAM_CI_DIR/dleam(既定 front/.ci/dleam)。socket は path の長さを避けて /tmp に置く。
set -euo pipefail
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# 試しの台の port(61000〜65535 の内。ports.sh)
. "$here/ports.sh"
front_dir=$(cd "$here/../.." && pwd)
ci=${DLEAM_CI_DIR:-$front_dir/.ci}/dleam
debs=${DLEAM_DDL_PG_DEBS:-}
port_d=$DLEAM_DDL_PORT_D
port_s=$DLEAM_DDL_PORT_S
front_d=$DLEAM_DDL_FRONT
root=$ci/root
bin=$root/usr/lib/postgresql/18/bin
export LD_LIBRARY_PATH=$root/usr/lib/x86_64-linux-gnu${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}
export PGPASSWORD=postgres PGUSER=postgres
guard_ddl=$front_dir/../infra/guard/dleam_guard.sql
meter_ddl=$front_dir/../infra/meter/dleam_meter.sql
mkdir -p "$ci"

available() { [[ -n $debs && -f $(ls "$debs"/postgresql-18_*+dleam*_amd64.deb 2>/dev/null | head -n1) ]]; }

sock() {
  if [[ ! -f $ci/sockdir ]]; then mktemp -d /tmp/dleam-ddl.XXXXXX > "$ci/sockdir"; fi
  cat "$ci/sockdir"
}

unpack() {
  [[ -x $bin/postgres ]] && return 0
  available || { echo "DLEAM_DDL_PG_DEBS に Dleam の deb が無い($debs)" >&2; return 1; }
  rm -rf "$root"; mkdir -p "$root"
  local p d
  for p in postgresql-18 postgresql-client-18 libpq5; do
    d=$(ls "$debs/${p}"_*+dleam*_amd64.deb | head -n1)
    dpkg-deb -x "$d" "$root"
  done
}

sql() { psql -X -q -v ON_ERROR_STOP=1 -h "$(sock)" -p "$port_d" -d "${DB:-postgres}" -tAc "$1"; }

conf() { # conf <dir>
  cat >> "$1/postgresql.conf" <<CONF
listen_addresses = '127.0.0.1'
unix_socket_directories = '$(sock)'
timezone = 'UTC'
log_timezone = 'UTC'
wal_level = replica
max_wal_senders = 5
hot_standby = on
synchronous_commit = on
client_connection_check_interval = '1s'
max_connections = 50
shared_buffers = '512MB'
password_encryption = 'scram-sha-256'
log_line_prefix = '%m [%p] %d %u '
log_statement = 'all'
CONF
}

front_conf() {
  local limits=${DLEAM_CI_LIMITS:-"{}"} ddl=${DLEAM_CI_DDL:-"{}"}
  cat > "$ci/front-d.json" <<JSON
{
  "listen": {"host": "127.0.0.1", "port": $front_d},
  "self": "d",
  "nodes": [{"name": "d", "pg": {"socket": "$(sock)/.s.PGSQL.$port_d"}, "front": "http://127.0.0.1:$front_d/sql"}],
  "probe": {"user": "dleam_probe", "password": "probe", "database": "postgres", "interval_ms": 1000},
  "limits": $limits,
  "ddl": $ddl,
  "meter": {"user": "dleam_meter", "password": "meter", "database": "dleam_meter", "flush_ms": 300, "spool_path": "$ci/front-d-meter-lost.bin"}
}
JSON
}

front() { # front start|stop
  local pidfile=$ci/front-d.pid
  case $1 in
    start)
      front_conf
      DLEAM_FRONT_CONFIG=$ci/front-d.json setsid nohup \
        "$front_dir/build/erlang-shipment/entrypoint.sh" run > "$ci/front-d.log" 2>&1 < /dev/null &
      echo $! > "$pidfile"
      for _ in $(seq 1 100); do
        kill -0 "$(cat "$pidfile")" 2>/dev/null || break
        curl -s -o /dev/null "http://127.0.0.1:$front_d/" && return 0
        sleep 0.1
      done
      echo "front-d did not start" >&2; cat "$ci/front-d.log" >&2; return 1 ;;
    stop)
      if [[ -f $pidfile ]]; then
        local pid; pid=$(cat "$pidfile")
        kill -- -"$pid" 2>/dev/null || kill "$pid" 2>/dev/null || true
        for _ in $(seq 1 100); do kill -0 "$pid" 2>/dev/null || break; sleep 0.1; done
        rm -f "$pidfile"
      fi ;;
  esac
}

up() {
  down >/dev/null 2>&1 || true
  unpack
  printf 'postgres\n' > "$ci/pwfile"
  "$bin/initdb" -D "$ci/d" -U postgres --pwfile="$ci/pwfile" --auth=scram-sha-256 --no-locale -E UTF8 > "$ci/initdb.log"
  conf "$ci/d"
  "$bin/pg_ctl" -D "$ci/d" -l "$ci/d.log" -w -o "-p $port_d" start >/dev/null
  sql "create role dleam_probe login password 'probe'"
  psql -X -q -v ON_ERROR_STOP=1 -h "$(sock)" -p "$port_d" -d postgres -f "$guard_ddl" > "$ci/guard-ddl.log"
  sql "create role dleam_meter login password 'meter' connection limit 8"
  sql "create role dleam_sampler login password 'sampler' connection limit 4 in role pg_read_all_stats"
  # dleam.protect_synchronous_commit = on の台(dleam-0003)で local で書くための権限(infra/meter-provision.sh と同じ)
  sql "grant set on parameter synchronous_commit to dleam_meter, dleam_sampler"
  sql "create database dleam_meter"
  sql "revoke connect on database dleam_meter from public"
  sql "grant connect on database dleam_meter to dleam_meter, dleam_sampler"
  psql -X -q -v ON_ERROR_STOP=1 -h "$(sock)" -p "$port_d" -d dleam_meter -f "$meter_ddl" > "$ci/meter-ddl.log"
  "$bin/pg_basebackup" -h 127.0.0.1 -p "$port_d" -D "$ci/s" -X stream -c fast -R > "$ci/basebackup.log" 2>&1
  echo "primary_conninfo = 'host=127.0.0.1 port=$port_d user=postgres password=postgres application_name=b'" \
    >> "$ci/s/postgresql.auto.conf"
  "$bin/pg_ctl" -D "$ci/s" -l "$ci/s.log" -w -o "-p $port_s" start >/dev/null
  for _ in $(seq 1 50); do
    [[ $(sql "select count(*) from pg_stat_replication where application_name = 'b' and state = 'streaming'") == 1 ]] && break
    sleep 0.2
  done
  sql "alter system set synchronous_standby_names = 'ANY 1 (b)'"
  sql "select pg_reload_conf()" >/dev/null
  front start
  echo "up: d=$port_d s=$port_s front-d=$front_d socket=$(sock) $("$bin/postgres" --version)"
}

down() {
  front stop
  for n in s d; do
    [[ -f $ci/$n/postmaster.pid ]] && "$bin/pg_ctl" -D "$ci/$n" -m immediate -w stop >/dev/null 2>&1 || true
  done
  [[ -f $ci/sockdir ]] && rm -rf "$(cat "$ci/sockdir")" "$ci/sockdir"
  rm -rf "$ci/d" "$ci/s"
  rm -f "$ci/front-d-meter-lost.bin"
}

cmd=${1:-}
shift || true
case $cmd in
  up) up ;;
  down) down ;;
  sql) sql "$*" ;;
  front) front "$@" ;;
  sock) sock ;;
  available) available ;;
  *) echo "usage: $0 up|down|sql|front|sock|available" >&2; exit 2 ;;
esac
