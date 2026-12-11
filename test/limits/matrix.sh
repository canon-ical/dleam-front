#!/usr/bin/env bash
# 同時実行の仮の値を実測で決める台本:テナントごとの同時実行(concurrency)を 1・2・3 に替えて、重い側の暴走・全社検索の
# 下で、軽い側の遅延がどう変わるかを測る。台(Postgres + 前段)を 2 つの CPU に絞って流す(Lightsail の 2 vCPU に合わせる)。
#
#   matrix.sh [outdir]      env: LIMITS_CPUS(台の CPU、既定 2,3)、LIMITS_LOAD_CPUS(負荷を出す側、既定 6,7)、
#                               LIMITS_ROWS(kb の doc_chunks、既定 18833 = 庵野の写し。台の速さに合わせるなら 4.9 倍 ≈ 92000)、
#                               LIMITS_SECONDS(1 run の秒数、既定 20)
#
# run の一覧:
#   E1 隣への影響 … 軽いテナント(light)に 40 本/秒。重いテナント(kb)が
#        none(基準)/ spin(暴走 4 本、statement_timeout 10 秒まで 1 コアずつ食う)/ search(全社検索 4 本を続けて流す)
#        を concurrency 1・2・3 で
#   E2 同じテナントの中 … kb に軽い読み 40 本/秒 + 全社検索 1 本/秒を同じテナントで流し、concurrency 1・2・3 で
#        軽い読みの遅延と、枠の待ち・断り(503)を見る
set -euo pipefail
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# 試しの台の port(61000〜65535 の内。../ci/ports.sh)
. "$here/../ci/ports.sh"
front_dir=$(cd "$here/../.." && pwd)
cluster=$front_dir/test/ci/cluster.sh
out=${1:-${DLEAM_CI_DIR:-$front_dir/.ci}/limits-load}
secs=${LIMITS_SECONDS:-20}
rows=${LIMITS_ROWS:-18833}
export DLEAM_CI_CPUS=${LIMITS_CPUS:-2,3}
load_cpus=${LIMITS_LOAD_CPUS:-6,7}
export FRONT_A=$DLEAM_FRONT_A DLEAM_PORT_A=$DLEAM_PORT_A
mkdir -p "$out"

ld() { taskset -c "$load_cpus" node "$here/load.mjs" "$@" > /dev/null; }
front_with() { # limits-json
  "$cluster" front a stop
  DLEAM_CI_LIMITS=$1 "$cluster" front a start
}
runit() { # label limits-json load.mjs-run-args...
  local label=$1 limits=$2; shift 2
  front_with "$limits"
  DLEAM_CI_LIMITS=$limits ld run --label "$label" --duration "$secs" --out "$out/$label.json" "$@"
  echo "done $label"
}

# 台を CPU を絞って立て直す(Postgres も前段もこの CPU の中で動く)
"$cluster" down >/dev/null 2>&1 || true
"$cluster" up
node "$here/load.mjs" seed --rows "$rows"
front_with '{}'
# 基準の前に、台が落ち着くまで少し流す
ld run --label warm --duration 5 > /dev/null

runit e1-base-c2 '{"concurrency":2}' --heavy none
for c in 1 2 3; do
  runit "e1-spin-c$c" "{\"concurrency\":$c}" --heavy spin --heavy-clients 4
  runit "e1-search-c$c" "{\"concurrency\":$c}" --heavy search --heavy-clients 4
done
runit e2-base-c2 '{"concurrency":2}' --light-tenant kb --heavy none
for c in 1 2 3; do
  runit "e2-mixed-c$c" "{\"concurrency\":$c}" --light-tenant kb --heavy search --heavy-rate 1
done
echo "all done: $out"
