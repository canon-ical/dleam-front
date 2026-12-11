#!/usr/bin/env bash
# 段 route(便 dleam-r1-route):経路表(DO)と 2 つのクラスタで、柵・クラスタの間の 1 段の転送・host の id を試す。
#
#   route.sh        run.sh の cluster-up の後(台 a・b と前段 a・b が c1)。2 つ目のクラスタ c2 を DLEAM_CI_DIR/c2 に
#                   立て、DO を wrangler dev(--local、状態は使い捨て)で起こし、前段 4 つを route の節つきで起こし直して
#                   test/compat/route.mjs を流す。終われば c2 と DO を止め、c1 の前段を route の節なしで起こし直す
#
# port:DLEAM_ROUTE_PORT_BASE=<N>(ports.sh、既定 DLEAM_CI_PORT_BASE + 50)から、c2 の台 N〜N+2・前段 N+3/N+4・ws_peer N+5/N+6、
#   mTLS の口 N+7〜N+10、DO N+11(DLEAM_ROUTE_DO_PORT、inspector N+12)、TCP の口 N+13/N+14
#   (ほかの作業木の CI と同時に流すときは DLEAM_CI_PORT_BASE を替える。c1 の port は cluster.sh と同じ ports.sh)
# 2 つのクラスタの前段どうしの IP:c1 は 127.0.0.2/3(relay 127.0.0.8)、c2 は 127.0.0.6/7(relay 127.0.0.9)
set -euo pipefail
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# 試しの台の port(61000〜65535 の内。ports.sh)
. "$here/ports.sh"
front_dir=$(cd "$here/../.." && pwd)
repo=$(cd "$front_dir/.." && pwd)
ci=${DLEAM_CI_DIR:-$front_dir/.ci}
rdir=$ci/route
pb=$DLEAM_ROUTE_PORT_BASE
c2_pg=$pb c2_front=$((pb + 3)) c2_peer=$((pb + 5)) inb=$((pb + 7)) do_port=${DLEAM_ROUTE_DO_PORT:-$((pb + 11))}
c2_tcp=$((pb + 13))
# DO の状態(SQLite)の置き場。母艦の disk が他の試験で詰まっている(IO の圧が高い)と、DO の書き込みの fsync で
# 応答が秒の単位で遅れ、workerd が落ちることがある。そのときは DLEAM_ROUTE_DO_STATE=/dev/shm/... で tmpfs に置く
do_state=${DLEAM_ROUTE_DO_STATE:-$rdir/do-state}
rm -rf "$rdir" "$do_state"; mkdir -p "$rdir/tls" "$do_state"

# ---- mTLS の証明書(CA 1 つ、クラスタごとに 1 枚。server と client の両方に使う)
(
  cd "$rdir/tls"
  openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -days 2 -subj /CN=dleam-route-ci-ca \
    -keyout ca.key -out ca.pem 2>/dev/null
  for c in c1 c2; do
    openssl req -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -subj "/CN=dleam-$c" -keyout $c.key -out $c.csr 2>/dev/null
    printf 'subjectAltName=IP:127.0.0.1\nextendedKeyUsage=serverAuth,clientAuth\n' > $c.ext
    openssl x509 -req -in $c.csr -CA ca.pem -CAkey ca.key -CAcreateserial -days 2 -extfile $c.ext -out $c.pem 2>/dev/null
  done
  # 対照:CA の外の証明書(mTLS の口が断ること)
  openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -days 2 -subj /CN=stranger \
    -addext subjectAltName=IP:127.0.0.1 -keyout stranger.key -out stranger.pem 2>/dev/null
)

# ---- DO(wrangler dev --local)
wrangler=${DLEAM_WRANGLER:-$repo/route/node_modules/.bin/wrangler}
if [[ ! -x $wrangler ]]; then (cd "$repo/route" && npm ci --no-audit --no-fund >/dev/null); fi
# 便 R2:var CLUSTERS は今の本番と同じ c1 だけ。c2 は試しの中で制御の鍵(ci-control-key、secret は hash だけ)の
# POST /v1/clusters で足す。c2 の前段の鍵は表が空の間だけ secret から通る(今の形)
printf 'ROUTE_WRITE_KEY=ci-write-key\nROUTE_FRONT_KEYS={"c1":"ci-front-c1","c2":"ci-front-c2"}\nROUTE_CONTROL_KEY_SHA256=%s\n' \
  "$(printf %s ci-control-key | sha256sum | cut -d' ' -f1)" > "$repo/route/.dev.vars"
# wrangler は子の workerd を別の group に起こすことがあり、group を止めても port を握ったまま残る。port で探して止める
port_pids() { ss -ltnpH "sport = :$1" 2>/dev/null | grep -o 'pid=[0-9]*' | cut -d= -f2 | sort -u; }
do_up() {
  if [[ -n $(port_pids "$do_port") ]]; then echo "port $do_port is in use" >&2; return 1; fi
  # setsid を subshell に包まない($! が wrangler の pid = group になるように)
  pushd "$repo/route" >/dev/null
  setsid "$wrangler" dev --local --ip 127.0.0.1 --port "$do_port" --inspector-port $((do_port + 1)) \
    --persist-to "$do_state" --var CLUSTERS:c1 > "$rdir/do.log" 2>&1 < /dev/null &
  echo $! > "$rdir/do.pid"
  popd >/dev/null
  for _ in $(seq 1 150); do
    curl -s -o /dev/null "http://127.0.0.1:$do_port/" && return 0
    sleep 0.2
  done
  cat "$rdir/do.log"; return 1
}
do_down() {
  [[ -f $rdir/do.pid ]] && { kill -- -"$(cat "$rdir/do.pid")" 2>/dev/null || true; rm -f "$rdir/do.pid"; }
  # wrangler は workerd が落ちると起こし直すので、wrangler(persist の path で探す)を先に止める
  pkill -9 -f -- "--persist-to $do_state" 2>/dev/null || true
  for _ in $(seq 1 50); do
    local pids; pids=$(port_pids "$do_port") || true
    [[ -z $pids ]] && return 0
    # workerd は SIGTERM で止まらないことがある(手元で 5 秒以上残った)。1 秒待って KILL
    if (( _ > 10 )); then kill -9 $pids 2>/dev/null || true; else kill $pids 2>/dev/null || true; fi
    sleep 0.1
  done
}

# 便 R2:前段の設定の clusters は自分のクラスタだけ(他のクラスタの口は経路表の押し出しで届く)。mTLS の口(listen)と
# 証明書(tls)は 1 つのクラスタの間から置いておく(2 つ目のクラスタを足しても起こし直さない)
route_conf() { # route_conf <cluster> <node> <inbound port>
  local self_url; [[ $1 == c1 ]] && self_url=https://127.0.0.1:$inb/sql || self_url=https://127.0.0.1:$((inb + 2))/sql
  local cl="\"$1\": \"$self_url\""
  # DLEAM_ROUTE_CONF_PEERS=1:前の形(台の設定に両方のクラスタの口)。直す前の前段で R2 の段が落ちることを見る時だけ
  [[ ${DLEAM_ROUTE_CONF_PEERS:-} == 1 ]] && cl="\"c1\": \"https://127.0.0.1:$inb/sql\", \"c2\": \"https://127.0.0.1:$((inb + 2))/sql\""
  cat <<EOF
{"table": "http://127.0.0.1:$do_port", "key": "ci-front-$1", "cluster": "$1", "poll_ms": ${DLEAM_ROUTE_POLL_MS:-60000},
 "ping_ms": ${DLEAM_ROUTE_PING_MS:-30000}, "initial_fetch_ms": 5000,
 "cache_path": "$rdir/cache-$1-$2.json", "id_domain": "dleam.io",
 "clusters": {$cl},
 "tls": {"cert": "$rdir/tls/$1.pem", "key": "$rdir/tls/$1.key", "ca": "$rdir/tls/ca.pem"},
 "listen": {"host": "127.0.0.1", "port": $3}, "relay_ip": "$( [[ $1 == c1 ]] && echo 127.0.0.8 || echo 127.0.0.9 )"}
EOF
}
mkdir -p "$rdir/c1" "$rdir/c2"
route_conf c1 a $inb > "$rdir/c1/route-a.json"; route_conf c1 b $((inb + 1)) > "$rdir/c1/route-b.json"
route_conf c2 a $((inb + 2)) > "$rdir/c2/route-a.json"; route_conf c2 b $((inb + 3)) > "$rdir/c2/route-b.json"

# /v2 を素の PGDG の台で流すには patch の確かめを外した試験の build が要る(run.sh の ws-test-build と同じ作り)。
# DLEAM_PG_DEBS で Dleam の build の台を起こしたときは本番の build のまま
if [[ -z ${DLEAM_PG_DEBS:-} ]]; then
  test_build=$front_dir/build/erlang-shipment-route-test
  rm -rf "$test_build" && cp -r "$front_dir/build/erlang-shipment" "$test_build"
  erlc -o "$test_build/dleam_front/ebin" "$front_dir/testbuild/dleam_ws_unpatched.erl"
  export DLEAM_CI_SHIPMENT=$test_build
fi
c1() { "$here/cluster.sh" "$@"; }
c2() {
  DLEAM_CI_DIR=$ci/c2 DLEAM_PORT_A=$c2_pg DLEAM_PORT_B=$((c2_pg + 1)) DLEAM_PORT_W=$((c2_pg + 2)) \
    DLEAM_FRONT_A=$c2_front DLEAM_FRONT_B=$((c2_front + 1)) \
    DLEAM_WS_PEER_A=$c2_peer DLEAM_WS_PEER_B=$((c2_peer + 1)) DLEAM_PEER_IP_A=127.0.0.6 DLEAM_PEER_IP_B=127.0.0.7 \
    DLEAM_TCP_A=$c2_tcp DLEAM_TCP_B=$((c2_tcp + 1)) \
    "$here/cluster.sh" "$@"
}
cleanup() {
  do_down || true
  c2 down >/dev/null 2>&1 || true
  # c1 の前段を route の節なしに戻す(後の段は今の形で流す)
  c1 front a stop; c1 front b stop
  c1 front a start >/dev/null 2>&1 || true; c1 front b start >/dev/null 2>&1 || true
}
trap cleanup EXIT

# ---- 回さない形の往復の基準(route の節なし、c1 の今の前段)
echo "c2: up"
c2 up > "$rdir/c2-up.log" 2>&1 || { tail -n 30 "$rdir/c2-up.log"; exit 1; }
do_up
echo "do: up on $do_port"

export DLEAM_CI_DIR=$ci DLEAM_ROUTE_DIR=$rdir DLEAM_ROUTE_DO_STATE=$do_state DLEAM_ROUTE_DO=http://127.0.0.1:$do_port DLEAM_ROUTE_WRITE_KEY=ci-write-key
export DLEAM_ROUTE_CONTROL_KEY=ci-control-key ROUTE_INBOUND_C1=$inb
export ROUTE_C1_A=$DLEAM_FRONT_A ROUTE_C1_B=$DLEAM_FRONT_B ROUTE_C2_A=$c2_front ROUTE_C2_B=$((c2_front + 1))
export ROUTE_INBOUND_C2=$((inb + 2))
export ROUTE_C1_SOCK=$(c1 sock) ROUTE_C2_SOCK=$(DLEAM_CI_DIR=$ci/c2 "$here/cluster.sh" sock)
export ROUTE_C1_PG=$DLEAM_PORT_A ROUTE_C2_PG=$c2_pg

# 経路表を使う前の往復(基準)。route.mjs の段 0 が測る
node "$front_dir/test/compat/route.mjs" baseline

# 前段 4 つを route の節つきで起こし直す
restart_fronts() {
  c1 front a stop; c1 front b stop; c2 front a stop; c2 front b stop
  DLEAM_CI_ROUTE_DIR=$rdir/c1 c1 front a start; DLEAM_CI_ROUTE_DIR=$rdir/c1 c1 front b start
  DLEAM_CI_ROUTE_DIR=$rdir/c2 c2 front a start; DLEAM_CI_ROUTE_DIR=$rdir/c2 c2 front b start
}
export -f c1 c2 do_up do_down restart_fronts port_pids
export here ci rdir do_port do_state wrangler repo c2_pg c2_front c2_peer
restart_fronts
# DLEAM_ROUTE_STEPS=names で便 dleam-r3-names の段(名の払い出しと /v2 の host の id)だけを流す
node "$front_dir/test/compat/route.mjs" "${DLEAM_ROUTE_STEPS:-main}"
echo "route ok"
