#!/usr/bin/env bash
# 重いテナント(暴走)と軽いテナントを同時に流し、重い側が上限で落ち、軽い側の遅延が基準から外れないことを確かめる
# (CI の台で。同時実行は設定の既定のまま)。台を立て直す ── run.sh では最後の段。
#
#   isolation.sh        env: LIMITS_CPUS(台の CPU、既定は CPU が 6 つ以上なら 2,3)、LIMITS_LOAD_CPUS(既定 4,5)
#
# 流すもの:
#   基準  … 軽いテナント(light)に 40 本/秒を 8 秒
#   暴走  … 同じ 40 本/秒に、重いテナント(kb)の暴走(CPU を食い続ける文)を 4 本同時に 14 秒。
#            statement_timeout を 3 秒に縮めて落とす(本番の仮の値は 10 秒)
# 確かめるもの:
#   - 重い側:statement_timeout で落ちたもの(400 / 57014)と、枠の待ちで断られたもの(503)がある。落ちた要求の CPU が記録されている
#   - 軽い側:全部 200。遅延の p99 が基準の p99 + 40 ms に収まる(同じ台で 2 つの CPU に絞っているので、暴走が 2 つの CPU を埋めても…
#            という条件は同時実行の既定に依る ── 値と測った遅延は docs/dleam-limits/results.md)
set -euo pipefail
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# 試しの台の port(61000〜65535 の内。../ci/ports.sh)
. "$here/../ci/ports.sh"
front_dir=$(cd "$here/../.." && pwd)
cluster=$front_dir/test/ci/cluster.sh
ci=${DLEAM_CI_DIR:-$front_dir/.ci}
out=$ci/limits-isolation
mkdir -p "$out"
cpus=$(nproc)
if (( cpus >= 6 )); then
  export DLEAM_CI_CPUS=${LIMITS_CPUS:-2,3}
  load_cpus=${LIMITS_LOAD_CPUS:-4,5}
else
  unset DLEAM_CI_CPUS
  load_cpus=0-$((cpus - 1))
fi
export FRONT_A=$DLEAM_FRONT_A DLEAM_PORT_A=$DLEAM_PORT_A

"$cluster" down >/dev/null 2>&1 || true
"$cluster" up
node "$here/load.mjs" seed --rows 18833

limits='{"statement_timeout_ms": 3000, "deadline_ms": 4000}'
"$cluster" front a stop
DLEAM_CI_LIMITS=$limits "$cluster" front a start
ld() { DLEAM_CI_LIMITS=$limits taskset -c "$load_cpus" node "$here/load.mjs" "$@" > /dev/null; }
ld run --label warm --duration 3
ld run --label base --duration 8 --heavy none --out "$out/base.json"
ld run --label spin --duration 14 --heavy spin --heavy-clients 4 --out "$out/spin.json"

node - "$out" <<'JS'
import { readFileSync } from 'node:fs';
import { strict as assert } from 'node:assert';
const dir = process.argv[2];
const base = JSON.parse(readFileSync(`${dir}/base.json`, 'utf8'));
const spin = JSON.parse(readFileSync(`${dir}/spin.json`, 'utf8'));
const fmt = r => `n=${r.light.n} p50=${r.light.p50} p90=${r.light.p90} p99=${r.light.p99} max=${r.light.max} ms ${JSON.stringify(r.light.status)}`;
console.log(`軽い側(基準)   ${fmt(base)}`);
console.log(`軽い側(暴走中) ${fmt(spin)}`);
console.log(`重い側         n=${spin.heavy_result.n} ${JSON.stringify(spin.heavy_result.status)}`);
assert.deepEqual(Object.keys(base.light.status), ['200'], '基準の軽い側に 200 以外');
assert.deepEqual(Object.keys(spin.light.status), ['200'], '暴走中の軽い側に 200 以外がある');
assert.ok(spin.light.p99 <= base.light.p99 + 40, `軽い側の p99 が基準 ${base.light.p99} ms から 40 ms を超えて ${spin.light.p99} ms`);
const heavy = spin.heavy_result.status;
assert.ok((heavy['400/57014'] ?? 0) >= 1, '重い側に statement_timeout で落ちた要求が無い');
assert.ok((heavy['503'] ?? 0) >= 1, '重い側に枠の待ちで断られた要求が無い');
const kb = spin.meter.filter(m => m.database === 'kb');
const timeout = kb.find(m => m.result === 'limit' && m.limit_hit === 'statement_timeout');
assert.ok(timeout && timeout.cpu_ms_p50 > 2000, `落ちた要求の CPU が記録されていない: ${JSON.stringify(timeout)}`);
const busy = kb.find(m => m.result === 'busy');
assert.ok(busy && !kb.some(m => m.result === 'busy' && m.limit_hit), '断られた要求は上限に当たった(limit)と別の印');
console.log(`ok   重い側は上限で落ち(statement_timeout ${timeout.n} 本、CPU p50 ${timeout.cpu_ms_p50} ms)、枠の待ちで断られ(busy ${busy.n} 本)、`
  + `軽い側は全部 200 で p99 ${spin.light.p99} ms(基準 ${base.light.p99} ms)`);
JS
