#!/usr/bin/env bash
# CI と手元で使う一式:Postgres 18 の primary(a)・streaming の standby(b)・monitor の stub(w)と、
# 前段 2 つ(front-a は a の台、front-b は b の台)。
#
#   cluster.sh up          台と前段を起こす(前段は erlang-shipment を先に作っておく)
#   cluster.sh down        全部止めて消す
#   cluster.sh sql <a|b|w> <SQL>        superuser で 1 文
#   cluster.sh front <a|b> start|stop   前段を 1 つだけ起こす / 止める
#   cluster.sh pg <a|b|w> start|stop|promote
#   cluster.sh standby <a|b> <from>     台を消し、<from> からの streaming の standby に作り直す(昇格の後の試験)
#
# 環境変数:
#   DLEAM_PORT_A / _B / _W、DLEAM_FRONT_A / _B   port(ports.sh。ほかの作業木の CI と同時に流すなら DLEAM_CI_PORT_BASE を替える)
#   DLEAM_CI_CPUS=2,3           Postgres と前段をその CPU だけで流す(2 vCPU の台に近づける実験用)
#   DLEAM_CI_LIMITS='{"concurrency":1}'   前段の設定の limits の節(front start のたびに読む)
#   DLEAM_CI_ENGINE=core         前段の設定の top の engine(この台の Postgres が核か素か。既定は入れない = pg。便 C10f の試し 1e
#                                が素の PG の台に dleam.backend_cpu_ns の既定を置いて、核の台の読みを通すのに使う)
#   DLEAM_CI_METER_FLUSH_MS / DLEAM_CI_METER_MAX_BUFFER   記録の書き込みの周期とメモリの上限
#   DLEAM_CI_METER_FLUSH_ROWS / DLEAM_CI_METER_WRITE_TIMEOUT_MS   1 回の書きの要求の数と書きの締め切り(便 C6)
#   DLEAM_WS_PEER_A / _B         対話の口の内向きの口の port(ports.sh)
#   (前段は DLEAM_FRONT_FORGET_DIR=$DLEAM_CI_DIR/forget-<a|b> で起こす(台ごとに別の dir ── 同じ dir を 2 つの前段が読むと、片方が知らせを消して、もう片方に届かない):infra/tenant-role.sh が回した・取り消した role の知らせを置く dir。段 roles-front)
#   DLEAM_CI_SHIPMENT            前段の build(既定 build/erlang-shipment。run.sh の ws の段が試験の build に替える)
#   DLEAM_CI_PG_CONF_EXTRA       postgresql.conf に足す行(Dleam の build の台の dleam.protect_synchronous_commit = on)
#   DLEAM_PEER_IP_A / _B         前段どうしの転送の IP(既定 127.0.0.2・127.0.0.3。2 つ目のクラスタを同じ母艦に立てるとき替える)
#   DLEAM_CI_ROUTE_DIR           経路表の節(route-<a|b>.json)の置き場。あれば前段の設定に "route" として入れる(段 route)
#   DLEAM_CI_SCREEN=1            前段の設定に画面の口の ledger・screen の節を入れる(段 screen-front。鍵・token・JWKS は $DLEAM_CI_DIR/screen/ にその段が作る)
#   DLEAM_CI_TCP=1               前段の設定に TCP の口(PostgreSQL の wire + TLS、便 dleam-f1-front-tcp)の tcp の節を入れる
#                                (既定は入れない。段 tcp だけが入れて起こし直す ── 入れると ssl の app が起き、ws-limits の
#                                P1-1 の RSS の伸びが変わったため。docs/f1-front-tcp/results.md)
#   DLEAM_TCP_A / _B             TCP の口の port(ports.sh)。証明書は $DLEAM_CI_DIR/tls に自己署名で作る
#                                (CN = *.pg.dleam.io)
#   DLEAM_CI_TCP_SEND_TIMEOUT_MS  TCP の口の送りの締め切り(tcp.send_timeout_ms、既定 6000。段 tcp が読まない client で閉じるのを見る)
#   DLEAM_CI_TCP_KEEPALIVE_IDLE_S TCP の口の keepalive の idle(tcp.keepalive_idle_s、既定 60。間 1 秒・2 回。段 tcp は 2)
#   (終了の flush に間に合わなかった件数は $DLEAM_CI_DIR/front-<a|b>-meter-lost.bin)
# 置き場は $DLEAM_CI_DIR(既定 front/.ci)。socket は path の長さ(107 byte)を避けて /tmp に置く。
# pgvector は apt-get download した deb を展開し、PG 18 の extension_control_path で読ませる(root 不要)。
set -euo pipefail
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# 試しの台の port(61000〜65535 の内。ports.sh)
. "$here/ports.sh"
front_dir=$(cd "$here/../.." && pwd)
ci=${DLEAM_CI_DIR:-$front_dir/.ci}
pg_bin=${PG_BIN:-/usr/lib/postgresql/18/bin}
port_a=$DLEAM_PORT_A
port_b=$DLEAM_PORT_B
port_w=$DLEAM_PORT_W
front_a=$DLEAM_FRONT_A
front_b=$DLEAM_FRONT_B
# 対話の口(/v2)の内向きの口(nodes[].ws_peer)。a は 127.0.0.2、b は 127.0.0.3 で受ける
ws_peer_a=$DLEAM_WS_PEER_A
ws_peer_b=$DLEAM_WS_PEER_B
peer_ip_a=${DLEAM_PEER_IP_A:-127.0.0.2}
peer_ip_b=${DLEAM_PEER_IP_B:-127.0.0.3}
tcp_a=$DLEAM_TCP_A
tcp_b=$DLEAM_TCP_B
# 前段の build。対話の口の試験を素の PGDG の台で流すときは、patch の確かめを外した試験の build
# (run.sh が作る build/erlang-shipment-ws-test)を DLEAM_CI_SHIPMENT で渡す
shipment=${DLEAM_CI_SHIPMENT:-$front_dir/build/erlang-shipment}
export PGPASSWORD=postgres PGUSER=postgres
mkdir -p "$ci"
meter_ddl=$front_dir/../infra/meter/dleam_meter.sql
guard_ddl=$front_dir/../infra/guard/dleam_guard.sql

# 台の CPU を絞る(2 vCPU の台に近づける実験用):DLEAM_CI_CPUS=2,3 なら Postgres と前段をその CPU だけで流す。
# 関数で包むと background の $! が subshell になり、停めるときに process group を殺せない ── 配列で前置きする
pin=()
if [[ -n ${DLEAM_CI_CPUS:-} ]]; then pin=(taskset -c "$DLEAM_CI_CPUS"); fi

sock() {
  if [[ ! -f $ci/sockdir ]]; then mktemp -d /tmp/dleam-ci.XXXXXX > "$ci/sockdir"; fi
  cat "$ci/sockdir"
}
port_of() { case $1 in a) echo "$port_a" ;; b) echo "$port_b" ;; w) echo "$port_w" ;; esac; }

pgvector() {
  local dir=$ci/pgvector
  if [[ ! -f $dir/usr/share/postgresql/18/extension/vector.control ]]; then
    mkdir -p "$ci/deb"
    (cd "$ci/deb" && apt-get download postgresql-18-pgvector >/dev/null)
    dpkg-deb -x "$(ls "$ci"/deb/postgresql-18-pgvector_*.deb | head -n1)" "$dir"
  fi
  echo "$dir"
}

sql() { # sql <node> <db> <SQL>
  psql -X -q -v ON_ERROR_STOP=1 -h "$(sock)" -p "$(port_of "$1")" -d "$2" -tAc "$3"
}

pg_ctl_node() { # pg_ctl_node <node> start|stop|promote
  local node=$1 action=$2
  case $action in
    start) "${pin[@]}" "$pg_bin/pg_ctl" -D "$ci/$node" -l "$ci/$node.log" -w -o "-p $(port_of "$node")" start >/dev/null ;;
    stop) "$pg_bin/pg_ctl" -D "$ci/$node" -m fast -w stop >/dev/null ;;
    promote) "$pg_bin/pg_ctl" -D "$ci/$node" -w promote >/dev/null ;;
  esac
}

conf() { # conf <node>:Postgres の設定(Dleam の台が持つべき値。TimeZone は Neon と同じ UTC)
  # wal_keep_size(便 CY):standby b は slot を使わずに流れを受ける。a を起こし直した直後に b が数 segment 遅れて繋ぎ直す間に、
  # 次の段の頭の DROP DATABASE(強制の checkpoint)が b のまだ受けていない segment を消すと、b は二度と追い付けず、a の
  # 同期 commit が止まり続ける(便 C4r2 の conn-c2 の段で 42 分、build/conn-cy/results.md)。試しの台だけの値で、本番の台の形ではない
  local vec; vec=$(pgvector)
  cat >> "$ci/$1/postgresql.conf" <<EOF
listen_addresses = '127.0.0.1'
unix_socket_directories = '$(sock)'
timezone = 'UTC'
log_timezone = 'UTC'
wal_level = replica
max_wal_senders = 5
wal_keep_size = '1GB'
hot_standby = on
synchronous_commit = on
client_connection_check_interval = '1s'
max_connections = 50
shared_buffers = '1GB'
password_encryption = 'scram-sha-256'
extension_control_path = '\$system:$vec/usr/share/postgresql/18'
dynamic_library_path = '\$libdir:$vec/usr/lib/postgresql/18/lib'
$(grep -v '^#' "$front_dir/../infra/cost/pgss.conf")
${DLEAM_CI_PG_CONF_EXTRA:-}
EOF
}

initdb_node() {
  printf 'postgres\n' > "$ci/pwfile"
  "$pg_bin/initdb" -D "$ci/$1" -U postgres --pwfile="$ci/pwfile" --auth=scram-sha-256 \
    --no-locale -E UTF8 > "$ci/initdb-$1.log"
  conf "$1"
}

# 前段の limits の節。CI の台の database には CONNECTION LIMIT が無いので、対話の口のテナントごとの session の上限
# (既定 3 は本番の database の CONNECTION LIMIT 8 からの逆算)を 16 に広げる。台ごとの上限は既定のまま(BEAM のメモリの線から
# 引いた値。契約 2026-12-01_09 の便 C1 で台全体の 11 を外した)。DLEAM_CI_LIMITS に書けばそちらが勝つ
ci_limits() {
  jq -c '{ws_tenant_sessions: 16} + .' <<< "${DLEAM_CI_LIMITS:-{\}}"
}

# TCP の口の証明書(自己署名。試験の client は sslmode=require で検証しない)
tls() {
  local dir=$ci/tls
  if [[ ! -f $dir/server.key ]]; then
    mkdir -p "$dir"
    openssl req -x509 -newkey rsa:2048 -nodes -days 30 -subj '/CN=*.pg.dleam.io' \
      -keyout "$dir/server.key" -out "$dir/server.crt" > "$dir/openssl.log" 2>&1
  fi
  echo "$dir"
}

front_conf() { # front_conf <self>
  local s; s=$(sock)
  local a_pg b_pg
  if [[ $1 == a ]]; then
    a_pg="{\"socket\": \"$s/.s.PGSQL.$port_a\"}"; b_pg="{\"host\": \"127.0.0.1\", \"port\": $port_b}"
  else
    a_pg="{\"host\": \"127.0.0.1\", \"port\": $port_a}"; b_pg="{\"socket\": \"$s/.s.PGSQL.$port_b\"}"
  fi
  local port; [[ $1 == a ]] && port=$front_a || port=$front_b
  local tport; [[ $1 == a ]] && tport=$tcp_a || tport=$tcp_b
  local tcp_conf=
  local engine_conf=
  if [[ -n ${DLEAM_CI_ENGINE:-} ]]; then engine_conf="  \"engine\": \"$DLEAM_CI_ENGINE\","; fi
  # DDL の口の節(便 C2 の conn_c2.sh が DDL の role の TCP の取引の締め切りを短くする)
  if [[ -n ${DLEAM_CI_DDL:-} ]]; then engine_conf="$engine_conf
  \"ddl\": $DLEAM_CI_DDL,"; fi
  if [[ ${DLEAM_CI_TCP:-0} == 1 ]]; then
    local t; t=$(tls)
    tcp_conf="  \"tcp\": {\"host\": \"127.0.0.1\", \"port\": $tport, \"cert\": \"$t/server.crt\", \"key\": \"$t/server.key\",
          \"send_timeout_ms\": ${DLEAM_CI_TCP_SEND_TIMEOUT_MS:-6000},
          \"keepalive_idle_s\": ${DLEAM_CI_TCP_KEEPALIVE_IDLE_S:-60}, \"keepalive_interval_s\": 1, \"keepalive_count\": 2},"
  fi
  local route=
  if [[ -n ${DLEAM_CI_ROUTE_DIR:-} && -f $DLEAM_CI_ROUTE_DIR/route-$1.json ]]; then
    route=",
  \"route\": $(cat "$DLEAM_CI_ROUTE_DIR/route-$1.json")"
  fi
  local screen=
  if [[ ${DLEAM_CI_SCREEN:-0} == 1 ]]; then
    local sd=$ci/screen sj
    sj=$(cat "$sd/screen.json")
    # 前段 b の暗号の鍵の file を a と別の path にする(その段が $sd/ledger-b.key を置いた時だけ)。本番は 2 台に別々の file(同じ中身を deploy が置く)なので、
    # 回しで「もう 1 台の前段が file を読み直した」ことを見える形にする
    if [[ $1 == b && -f $sd/ledger-b.key ]]; then sj=$(jq --arg k "$sd/ledger-b.key" '.crypt_key_file = $k' <<<"$sj"); fi
    screen=",
  \"ledger\": {\"user\": \"dleam_front_ledger\", \"password\": \"ledger-pass\", \"database\": \"dleam_ledger\"},
  \"screen\": $sj"
  fi
  # 見張りの往復中の猶予(便 C7 の ws_c7.mjs が短くする。無ければ設定に書かず既定の 15 秒)
  local probe_extra=
  if [[ -n ${DLEAM_CI_PROBE_STALL_MS:-} ]]; then probe_extra=", \"stall_ms\": $DLEAM_CI_PROBE_STALL_MS"; fi
  # 前段どうしの転送は peer_ip から出る(a は 127.0.0.2、b は 127.0.0.3)。試験の client は 127.0.0.1 から来るので、
  # 本番の「相手の台の private IP」と「cloudflared の 127.0.0.1」の見分けと同じ形になる
  cat > "$ci/front-$1.json" <<EOF
{
  "listen": {"host": "127.0.0.1", "port": $port},
$engine_conf
$tcp_conf
  "self": "$1",
  "nodes": [
    {"name": "a", "pg": $a_pg, "front": "http://127.0.0.1:$front_a/sql", "peer_ip": "$peer_ip_a", "ws_peer": $ws_peer_a},
    {"name": "b", "pg": $b_pg, "front": "http://127.0.0.1:$front_b/sql", "peer_ip": "$peer_ip_b", "ws_peer": $ws_peer_b}
  ],
  "probe": {"user": "dleam_probe", "password": "probe", "database": "postgres", "interval_ms": 1000$probe_extra},
  "monitor": {"pg": {"host": "127.0.0.1", "port": $port_w}, "user": "dleam_monitor", "password": "monitor",
              "database": "monitor", "sql": "select name from stub_node where goalstate = 'primary'"},
  "limits": $(ci_limits),
  "meter": {"user": "dleam_meter", "password": "meter", "database": "dleam_meter", "flush_ms": ${DLEAM_CI_METER_FLUSH_MS:-300},
            "flush_rows": ${DLEAM_CI_METER_FLUSH_ROWS:-200}, "write_timeout_ms": ${DLEAM_CI_METER_WRITE_TIMEOUT_MS:-5000},
            "max_buffer_rows": ${DLEAM_CI_METER_MAX_BUFFER:-20000}, "spool_path": "$ci/front-$1-meter-lost.bin"}$route$screen
}
EOF
}

front() { # front <a|b> start|stop
  local node=$1 action=$2 pidfile=$ci/front-$1.pid
  case $action in
    start)
      front_conf "$node"
      DLEAM_FRONT_FORGET_DIR=$ci/forget-$node DLEAM_FRONT_CONFIG=$ci/front-$node.json "${pin[@]}" setsid nohup \
        "$shipment/entrypoint.sh" run > "$ci/front-$node.log" 2>&1 < /dev/null &
      echo $! > "$pidfile"
      local port; [[ $node == a ]] && port=$front_a || port=$front_b
      for _ in $(seq 1 100); do
        kill -0 "$(cat "$pidfile")" 2>/dev/null || break
        curl -s -o /dev/null "http://127.0.0.1:$port/" && return 0
        sleep 0.1
      done
      echo "front-$node did not start" >&2; cat "$ci/front-$node.log" >&2; return 1 ;;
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
  # a:primary。同期の受け手の設定は b が繋がってから入れる(先に入れると準備の書き込みが待ち続ける)
  initdb_node a
  pg_ctl_node a start
  sql a postgres "create role dleam_probe login password 'probe'"
  # 前段の WAL の見張りが台の WAL の位置・backend の write_bytes・前段の外の process を読む口(infra/provision.sh と同じ DDL)
  psql -X -q -v ON_ERROR_STOP=1 -h "$(sock)" -p "$port_a" -d postgres -f "$guard_ddl" > "$ci/guard-ddl.log"
  sql a postgres "create role t_index login password 'index-pass'"
  sql a postgres "create database index_db owner t_index"
  sql a index_db "create extension vector"
  PGUSER=t_index PGPASSWORD=index-pass psql -X -q -v ON_ERROR_STOP=1 -h "$(sock)" -p "$port_a" \
    -d index_db -f "$here/index_schema.sql"
  sql a postgres "create database bench"
  # 上限:temp_file_limit は SUSET なので role ごとに敷く(本番は infra/tenant-provision.sh の既定 256MB)
  sql a postgres "alter role t_index set temp_file_limit = '256MB'"
  # 計量の記録(infra/meter-provision.sh と同じ形):書き手 dleam_meter、採取 dleam_sampler(pg_read_all_stats)
  sql a postgres "create role dleam_meter login password 'meter' connection limit 8"
  sql a postgres "create role dleam_sampler login password 'sampler' connection limit 4 in role pg_read_all_stats"
  # dleam.protect_synchronous_commit = on の台(dleam-0003)で local で書くための権限(infra/meter-provision.sh と同じ)
  sql a postgres "grant set on parameter synchronous_commit to dleam_meter, dleam_sampler"
  sql a postgres "create database dleam_meter"
  sql a postgres "revoke connect on database dleam_meter from public"
  sql a postgres "grant connect on database dleam_meter to dleam_meter, dleam_sampler"
  psql -X -q -v ON_ERROR_STOP=1 -h "$(sock)" -p "$port_a" -d dleam_meter -f "$meter_ddl" > "$ci/meter-ddl.log"
  # b:a からの streaming の standby(application_name = b)
  "$pg_bin/pg_basebackup" -h 127.0.0.1 -p "$port_a" -D "$ci/b" -X stream -c fast -R > "$ci/basebackup.log" 2>&1
  echo "primary_conninfo = 'host=127.0.0.1 port=$port_a user=postgres password=postgres application_name=b'" \
    >> "$ci/b/postgresql.auto.conf"
  pg_ctl_node b start
  for _ in $(seq 1 50); do
    [[ $(sql a postgres "select count(*) from pg_stat_replication where application_name = 'b' and state = 'streaming'") == 1 ]] && break
    sleep 0.2
  done
  sql a postgres "alter system set synchronous_standby_names = 'ANY 1 (b)'"
  sql a postgres "select pg_reload_conf()" >/dev/null
  # w:monitor の stub。goal state が primary の台を 1 行で持つ
  initdb_node w
  pg_ctl_node w start
  sql w postgres "create role dleam_monitor login password 'monitor'"
  sql w postgres "create database monitor owner dleam_monitor"
  PGUSER=dleam_monitor PGPASSWORD=monitor sql w monitor \
    "create table stub_node(name text primary key, goalstate text not null); insert into stub_node values ('a', 'primary'), ('b', 'secondary')"
  front a start
  front b start
  echo "up: a=$port_a b=$port_b w=$port_w front-a=$front_a front-b=$front_b socket=$(sock)"
}

standby() { # standby <node> <from>:<node> を消して <from> の standby に(application_name = <node>)
  local node=$1 from=$2
  [[ -f $ci/$node/postmaster.pid ]] && "$pg_bin/pg_ctl" -D "$ci/$node" -m immediate -w stop >/dev/null 2>&1 || true
  rm -rf "${ci:?}/$node"
  "$pg_bin/pg_basebackup" -h 127.0.0.1 -p "$(port_of "$from")" -D "$ci/$node" -X stream -c fast -R \
    > "$ci/basebackup-$node.log" 2>&1
  echo "primary_conninfo = 'host=127.0.0.1 port=$(port_of "$from") user=postgres password=postgres application_name=$node'" \
    >> "$ci/$node/postgresql.auto.conf"
  pg_ctl_node "$node" start
}

down() {
  front a stop; front b stop
  for n in a b w; do
    [[ -f $ci/$n/postmaster.pid ]] && "$pg_bin/pg_ctl" -D "$ci/$n" -m immediate -w stop >/dev/null 2>&1 || true
  done
  [[ -f $ci/sockdir ]] && rm -rf "$(cat "$ci/sockdir")" "$ci/sockdir"
  rm -rf "$ci/a" "$ci/b" "$ci/w"
  # 前段が終了の flush に間に合わなかった件数(記録の DB ごと消したので、次の台に持ち越さない)
  rm -f "$ci"/front-[ab]-meter-lost.bin
}

cmd=${1:-}
shift || true
case $cmd in
  up) up ;;
  down) down ;;
  sql) node=$1; shift; sql "$node" "${DB:-postgres}" "$*" ;;
  front) front "$@" ;;
  pg) pg_ctl_node "$@" ;;
  standby) standby "$@" ;;
  sock) sock ;;
  *) echo "usage: $0 up|down|sql|front|pg|standby|sock" >&2; exit 2 ;;
esac
