// 対話の口(/v2)の計量(設計 06「4」「4-2」):1 取引 = meter.request 1 行(interface = ws)、文ごとに meter.statement、
// session ごとに meter.session、meter.daily と meter.daily_by_interface に出る。
// 同じ問いを HTTP の口と対話の口に流し、response_bytes・units・backend_cpu_ns・wal_bytes を並べる(値段の材料の最初の表)。
//
//   node ws_meter.mjs [out.md]   env:FRONT_A、CLUSTER
import { writeFileSync } from 'node:fs';
import { strictEqual, ok } from 'node:assert/strict';
import { sql } from 'kysely';
import { driver, makePool, kysely, step, done, setupTenant, portA, sleep, meterRows, waitRows } from './ws_common.mjs';

setupTenant();
const d = await driver('1.1.0');
const t0 = new Date(Date.now() - 1000).toISOString();
const since = `at >= '${t0}'`;

await step('1 取引 = meter.request 1 行(interface・kind・round_trips・idle_us・backend_cpu_ns・wal_bytes・response_bytes)、文ごとに meter.statement、session ごとに meter.session', async () => {
  const pool = makePool(d, { max: 1 });
  const db = kysely(pool);
  await db.transaction().execute(async trx => {
    await sql`select count(*) from items`.execute(trx);
    await sleep(50);
    await sql`insert into items (name) values ('meter-tx')`.execute(trx);
  });
  await pool.query('select 1 as one');
  await pool.end();
  const rows = await waitRows(`select request_id, kind, interface, round_trips, idle_us, backend_cpu_ns, wal_bytes, response_bytes,
      statements, statements_done, result, session_id, database, authed, queue_us, exec_us, total_us
    from meter.request where interface = 'ws' and database = 'ws_db' and ${since} order by at`, 2);
  const tx = rows.find(r => r.kind === 'interactive');
  const auto = rows.find(r => r.kind === 'autocommit');
  ok(tx && auto, JSON.stringify(rows));
  strictEqual(tx.result, 'ok');
  strictEqual(tx.round_trips, 4); // BEGIN・select・insert・COMMIT
  strictEqual(tx.statements, 4);
  ok(tx.idle_us >= 40000, `idle_us ${tx.idle_us}`);
  ok(tx.backend_cpu_ns > 0, `cpu ${tx.backend_cpu_ns}`);
  ok(tx.wal_bytes > 0, `wal ${tx.wal_bytes}`);
  ok(tx.response_bytes > 0);
  ok(tx.total_us >= tx.exec_us + tx.idle_us, JSON.stringify(tx));
  strictEqual(auto.round_trips, 1);
  strictEqual(auto.session_id, tx.session_id);
  const stmts = await waitRows(`select stmt_ix, command, ok from meter.statement where request_id = '${tx.request_id}' order by stmt_ix`, 4);
  strictEqual(stmts.map(s => s.command).join(','), 'BEGIN,SELECT,INSERT,COMMIT');
  const [s] = await waitRows(`select transactions, round_trips, authed, node, connect_us, bytes_in, bytes_out, close_reason
    from meter.session where session_id = '${tx.session_id}' and closed_at is not null`);
  ok(s, 'no session row');
  strictEqual(s.transactions, 2);
  strictEqual(s.round_trips, 5);
  strictEqual(s.authed, true);
  strictEqual(s.node, 'a');
  strictEqual(s.close_reason, 'client');
  ok(s.connect_us > 0 && s.bytes_in > 0 && s.bytes_out > 0, JSON.stringify(s));
});

await step('meter.daily(sessions・round_trips・idle_seconds・session_overhead_bytes・session_cpu_seconds)と meter.daily_by_interface に出る', async () => {
  const [daily] = meterRows(`select sessions, round_trips, idle_seconds, session_overhead_bytes, session_cpu_seconds, queries
    from meter.daily where tenant = 'ws_db' and day = (now() at time zone 'UTC')::date`);
  ok(daily && daily.sessions >= 1 && daily.round_trips >= 5 && daily.session_overhead_bytes > 0, JSON.stringify(daily));
  const by = meterRows(`select interface, queries, round_trips, sessions from meter.daily_by_interface
    where tenant = 'ws_db' and day = (now() at time zone 'UTC')::date order by interface`);
  const ws = by.find(r => r.interface === 'ws');
  ok(ws && ws.queries >= 2 && ws.sessions >= 1, JSON.stringify(by));
});

// ---- HTTP の口と対話の口に同じ問いを流して並べる
const queries = [
  ['select 1', 'select 1 as one'],
  ['1,000 行 × int', 'select g from generate_series(1, 1000) g'],
  ['1,000 行 × text 100 byte', "select g, repeat('x', 100) as t from generate_series(1, 1000) g"],
  ['1 行の INSERT', "insert into items (name) values ('cmp')"],
  ['100 行の INSERT … SELECT', "insert into items (name) select 'cmp-' || g from generate_series(1, 100) g"],
];

async function viaHttp(text) {
  const res = await fetch(`http://127.0.0.1:${portA}/sql`, {
    method: 'POST',
    headers: { 'Neon-Connection-String': 'postgresql://t_ws:ws-pass@x/ws_db', 'Neon-Raw-Text-Output': 'true',
               'Neon-Array-Mode': 'true' },
    body: JSON.stringify({ query: text, params: [] }),
  });
  await res.json();
  strictEqual(res.status, 200);
  const id = res.headers.get('dleam-request-id');
  const [r] = await waitRows(`select response_bytes, units, backend_cpu_ns, wal_bytes, new_connection from meter.request
    where request_id = '${id}'`);
  return r;
}

const table = [];
await step('同じ問いを HTTP の口と対話の口に流し、response_bytes・units・backend_cpu_ns・wal_bytes を並べる', async () => {
  const pool = makePool(d, { max: 1 });
  await pool.query('select 1'); // 温める(backend を開いた分は meter.session の側)
  for (const [label, text] of queries) {
    // HTTP は温まった接続で比べる(1 回流して接続を開かせてから)
    await viaHttp('select 1');
    const h = await viaHttp(text);
    const before = new Date().toISOString();
    await pool.query(text);
    const [w] = await waitRows(`select response_bytes, units, backend_cpu_ns, wal_bytes from meter.request
      where interface = 'ws' and database = 'ws_db' and kind = 'autocommit' and at >= '${before}' order by at desc limit 1`);
    ok(h && w, label);
    table.push({ label, text, h, w });
  }
  await pool.end();
});

const fmt = v => v === null || v === undefined ? '—' : String(v);
const md = [
  '| 問い | HTTP response_bytes | ws response_bytes | HTTP units | ws units | HTTP backend_cpu_ns | ws backend_cpu_ns | HTTP wal_bytes | ws wal_bytes |',
  '|---|---:|---:|---:|---:|---:|---:|---:|---:|',
  ...table.map(({ label, h, w }) =>
    `| ${label} | ${fmt(h.response_bytes)} | ${fmt(w.response_bytes)} | ${fmt(h.units)} | ${fmt(w.units)} | `
    + `${fmt(h.backend_cpu_ns)} | ${fmt(w.backend_cpu_ns)} | ${fmt(h.wal_bytes)} | ${fmt(w.wal_bytes)} |`),
].join('\n');
console.log(md);
if (process.argv[2]) writeFileSync(process.argv[2], md + '\n');
done('ws meter');
