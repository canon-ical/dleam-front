// 記録(dleam_meter)が要求を遅くしないこと、記録自体の CPU が小さいことを測る。
//
//   node overhead.mjs [--requests 4000] [--clients 8]
//
// 同じ台の前段 2 つに同じ文を流して比べる:front-a(記録あり)と、記録の設定を外した前段(別 port、同じ primary)。
// 軽い文(`select 1`)を逐次(client 1 本)と並列(--clients 本)で流し、遅延の p50 / p99 と、流している間の
// - 前段の記録の書き手の CPU(BEAM 内の近似)と記録用の backend(application_name = dleam-meter)の CPU
// - 記録した行数
// を出す。台の CPU は絞らない(絞った台での値は matrix.sh)。
import { execFileSync, spawn } from 'node:child_process';
import { readFileSync, writeFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';

const cluster = process.env.CLUSTER ?? fileURLToPath(new URL('../ci/cluster.sh', import.meta.url));
const ciDir = process.env.DLEAM_CI_DIR ?? fileURLToPath(new URL('../../.ci/', import.meta.url));
const portA = Number(process.env.FRONT_A ?? 61821);
const portPlain = Number(process.env.FRONT_PLAIN ?? 61829);
const sock = execFileSync(cluster, ['sock'], { encoding: 'utf8' }).trim();
const sql = (db, text) => execFileSync(cluster, ['sql', 'a', text], { encoding: 'utf8', env: { ...process.env, DB: db } }).trim();
const sleep = ms => new Promise(r => setTimeout(r, ms));
const args = Object.fromEntries(process.argv.slice(2).reduce((a, x, i, all) => x.startsWith('--') ? [...a, [x.slice(2), all[i + 1]]] : a, []));
const requests = Number(args.requests ?? 4000);
const clients = Number(args.clients ?? 8);

// 記録の設定を外した前段を別 port で起こす(cluster.sh の front-a.json から meter を抜く)
const conf = JSON.parse(readFileSync(`${ciDir}/front-a.json`, 'utf8'));
delete conf.meter;
conf.listen.port = portPlain;
writeFileSync(`${ciDir}/front-plain.json`, JSON.stringify(conf));
const front = spawn(`${fileURLToPath(new URL('../../build/erlang-shipment/entrypoint.sh', import.meta.url))}`, ['run'],
  { env: { ...process.env, DLEAM_FRONT_CONFIG: `${ciDir}/front-plain.json` }, stdio: 'ignore', detached: true });
for (let i = 0; i < 100; i++) {
  try { await fetch(`http://127.0.0.1:${portPlain}/`); break; } catch { await sleep(100); }
}

async function one(port) {
  const t = performance.now();
  const res = await fetch(`http://127.0.0.1:${port}/sql`, {
    method: 'POST',
    headers: { 'Neon-Connection-String': 'postgresql://t_index:index-pass@x/index_db', 'Neon-Raw-Text-Output': 'true', 'Neon-Array-Mode': 'true' },
    body: '{"query":"select 1"}',
  });
  await res.arrayBuffer();
  if (res.status !== 200) throw new Error(`status ${res.status}`);
  return performance.now() - t;
}
const pct = (xs, p) => xs[Math.min(xs.length - 1, Math.floor(p * xs.length))];
async function bench(port, n, c) {
  const ms = [];
  const start = performance.now();
  let next = 0;
  await Promise.all(Array.from({ length: c }, async () => {
    while (next < n) { next++; ms.push(await one(port)); }
  }));
  const wall = performance.now() - start;
  ms.sort((a, b) => a - b);
  return { n, clients: c, rps: Math.round(n / (wall / 1000)), p50: +pct(ms, 0.5).toFixed(3), p90: +pct(ms, 0.9).toFixed(3), p99: +pct(ms, 0.99).toFixed(3) };
}

function meterBackendNs() {
  // application_name = dleam-meter の backend の CPU(ns、累計)
  const pids = sql('postgres', "select pid from pg_stat_activity where application_name = 'dleam-meter'").split('\n').filter(Boolean);
  let total = 0;
  for (const pid of pids) {
    try { total += Number(readFileSync(`/proc/${pid}/schedstat`, 'utf8').split(' ')[0]); } catch { /* 居なくなった */ }
  }
  return total;
}

await one(portA); await one(portPlain);   // 温める
const out = {};
for (const [label, port] of [['plain', portPlain], ['meter', portA], ['plain2', portPlain], ['meter2', portA]]) {
  for (const c of [1, clients]) {
    const before = label.startsWith('meter') ? { rows: Number(sql('dleam_meter', 'select count(*) from meter.request')), ns: meterBackendNs() } : null;
    const r = await bench(port, c === 1 ? Math.round(requests / 4) : requests, c);
    if (before) {
      await sleep(1500);
      const rows = Number(sql('dleam_meter', 'select count(*) from meter.request')) - before.rows;
      r.recorded_rows = rows;
      r.meter_backend_cpu_ms = +((meterBackendNs() - before.ns) / 1e6).toFixed(1);
      r.meter_backend_cpu_us_per_request = +((meterBackendNs() - before.ns) / 1e3 / Math.max(1, rows)).toFixed(2);
    }
    out[`${label}-c${c}`] = r;
    console.log(label, JSON.stringify(r));
  }
}
const beam = sql('dleam_meter', "select coalesce(sum(cpu_us_approx_by_reductions), 0), count(*) from meter.cpu_sample where scope = 'beam' and node = 'a'");
console.log('BEAM 内の記録の書き手(reductions の比の近似、µs / 周期数):', beam);
process.kill(-front.pid);
process.exit(0);
