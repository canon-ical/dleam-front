#!/usr/bin/env bash
# yumemi-bench の neonshim の smoke を前段に向けて流す:yumemi の生成物(workerd の上の Notes の CRUD)が、
# 接続先を neonshim(127.0.0.1:4444)から前段に替えるだけで、neonshim と同じ応答を返すこと。
#
#   smoke.sh            env: YUMEMI_BENCH(既定 ~/yumemism_repo/yumemi-bench)、DLEAM_FRONT_A、SMOKE_PORT
#
# bench の build 済みの apps/yumemi/dist/entry.js を写し、neon-local.mjs が埋めた fetchEndpoint
# ('http://127.0.0.1:4444/sql')だけを前段の URL に置き換えて、別の port の workerd で起こす。
# 期待する出力は smoke.expected(2026-10-12 に bench が neonshim に向けて取った smoke-0121-8787.txt を、uuid を伏せたもの)。
set -euo pipefail
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# 試しの台の port(61000〜65535 の内。ports.sh)
. "$here/ports.sh"
front_dir=$(cd "$here/../.." && pwd)
ci=${DLEAM_CI_DIR:-$front_dir/.ci}
bench=${YUMEMI_BENCH:-$HOME/yumemism_repo/yumemi-bench}
front_port=$DLEAM_FRONT_A
port=$SMOKE_PORT
work=$ci/smoke
entry=$bench/apps/yumemi/dist/entry.js
workerd=$bench/apps/yumemi/node_modules/@cloudflare/workerd-linux-64/bin/workerd
for f in "$entry" "$workerd" "$bench/schema.sql" "$bench/scripts/smoke.sh"; do
  [[ -e $f ]] || { echo "smoke: $f が無い(yumemi-bench の scripts/setup.sh と build.sh を先に)" >&2; exit 1; }
done

# bench の DB:schema と 1000 行(bench の setup.sh と同じ)。前段には role t_bench(bench の持ち主)で入る
# (role `postgres` は予約名で、前段の口は認証の前に断る ── 便 dleam-front-reserved)。流すのは superuser から `set role t_bench` で
"$here/cluster.sh" sql a "drop database if exists bench" >/dev/null
"$here/cluster.sh" sql a "drop role if exists t_bench" >/dev/null
"$here/cluster.sh" sql a "create role t_bench login password 'bench-pass'" >/dev/null
"$here/cluster.sh" sql a "create database bench owner t_bench" >/dev/null
DB=bench "$here/cluster.sh" sql a "set role t_bench; $(cat "$bench/schema.sql")" >/dev/null
DB=bench "$here/cluster.sh" sql a "set role t_bench; INSERT INTO app.note SELECT gen_random_uuid(), 'note '||g, repeat('z',200), 1 FROM generate_series(1,1000) g" >/dev/null

rm -rf "$work"; mkdir -p "$work"
grep -c "http://127.0.0.1:4444/sql" "$entry" >/dev/null || { echo "smoke: entry.js に neonshim の URL が無い" >&2; exit 1; }
sed "s#http://127.0.0.1:4444/sql#http://127.0.0.1:$front_port/sql#g" "$entry" > "$work/entry.js"
cat > "$work/workerd.capnp" <<EOF
using Workerd = import "/workerd/workerd.capnp";
const config :Workerd.Config = (
  services = [
    (name = "yumemi", worker = .yumemiWorker),
    (name = "net", network = (allow = ["public", "private", "local"])),
  ],
  sockets = [(name = "y", address = "127.0.0.1:$port", http = (), service = "yumemi")],
);
const yumemiWorker :Workerd.Worker = (
  modules = [(name = "entry.js", esModule = embed "entry.js")],
  compatibilityDate = "2026-06-01",
  globalOutbound = "net",
  bindings = [
    (name = "DATABASE_URL", text = "postgres://t_bench:bench-pass@db.local:5432/bench"),
    (name = "API_HOST", text = "localhost:$port"),
  ],
);
EOF
(cd "$work" && exec setsid nohup "$workerd" serve workerd.capnp > "$work/workerd.log" 2>&1 < /dev/null) &
pid=$!
trap 'kill -- -$pid 2>/dev/null || kill $pid 2>/dev/null || true' EXIT
for _ in $(seq 1 100); do curl -s -o /dev/null "http://127.0.0.1:$port/" && break; sleep 0.1; done

bash "$bench/scripts/smoke.sh" "$port" > "$work/smoke.out"
sed -E 's/[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}/<id>/g; s/^(L \{"page":\{"items":\[).*/\1…/' \
  "$work/smoke.out" > "$work/smoke.normalized"
if diff -u "$here/smoke.expected" "$work/smoke.normalized"; then
  echo "smoke: yumemi の生成物が前段で neonshim と同じ 9 行を返した"
else
  echo "smoke: neonshim と違う(上の diff、生の出力は $work/smoke.out、workerd の log は $work/workerd.log)" >&2
  exit 1
fi
