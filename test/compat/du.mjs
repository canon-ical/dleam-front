// 便 f0:前段が要求ごとに書く DU(meter.request の pages・wal_bytes・wal_fpi・du)が、同じ文を superuser の
// EXPLAIN (ANALYZE, BUFFERS, WAL) から手で数えた DU と一致する。式は tech _drafts/dleam/14-billing-unit/unit.v0.md の
// 「実測の後の式」:max(1, ceil(ページ ÷ 128) + ceil(max(0, WAL − FPI × 8192) ÷ 2048))。
//
// 問いの形は 14 の cases.mjs の並び(実物の写しは手元に無いので、同じ形の表を作って流す):
//   session の照合(索引で 1 行)・小さな読み(秘密の 1 行)・全件を舐める重い検索(kb.search の今の形)・
//   小さな書き(監査の insert・health の insert)・checkpoint の直後の書き(FPI が出る)・取引の中の 2 文(書きの文はページと WAL の和)
// HTTP の口(/sql)と対話の口(/v2、本物の driver 1.1.0 の Pool)の両方で流す。
//
//   node du.mjs            cluster.sh up の後(front/test/ci/cluster.sh。FRONT_A と DLEAM_CI_PORT_BASE は run.sh と同じ)
//
// 壊した前段(front/test/ci/du-mutants.sh)では落ちる:式を応答の byte に戻す・FPI を引かない・最小 1 を外す。
// 秒や回数の閾値は合否に掛けない。手で数えた側(EXPLAIN)と前段の側のページの差は表に出すだけ。
import { execFileSync } from 'node:child_process';
import { strictEqual, ok } from 'node:assert/strict';
import { fileURLToPath } from 'node:url';
import { driver, rawSession, wire } from './ws_common.mjs';

const portA = Number(process.env.FRONT_A ?? 61821);
const cluster = process.env.CLUSTER ?? fileURLToPath(new URL('../ci/cluster.sh', import.meta.url));
const run = (env, ...args) => execFileSync(cluster, args, { encoding: 'utf8', env: { ...process.env, ...env } }).trim();
const sh = (...args) => run({}, ...args);
const sql = (db, text) => run({ DB: db }, 'sql', 'a', text);
const sleep = ms => new Promise(r => setTimeout(r, ms));
const T = 'dut';
const tenant = `postgresql://${T}:${T}-pass@ep-dleam.example/${T}`;
const A = 128, B = 2048, F = 8192;
const du = (pages, wal, fpi) => Math.max(1, Math.ceil(pages / A) + Math.ceil(Math.max(0, wal - fpi * F) / B));

async function post(payload) {
  const req = () => fetch(`http://127.0.0.1:${portA}/sql`, {
    method: 'POST',
    headers: { 'Neon-Connection-String': tenant, 'Neon-Raw-Text-Output': 'true', 'Neon-Array-Mode': 'true' },
    body: JSON.stringify(payload),
  });
  // 遊んでいた keep-alive の socket を前段が閉じた所へ送った(other side closed、要求は前段に届いていない):1 度だけ送り直す
  // (台の checkpoint が長い時に 6 で踏んだ)
  const res = await req().catch(e => { if (e.cause?.code === 'UND_ERR_SOCKET') return req(); throw e; });
  const text = await res.text();
  return { status: res.status, id: res.headers.get('dleam-request-id'), text };
}

async function meterRow(where) {
  for (let i = 0; i < 60; i++) {
    const row = sql('dleam_meter', `select row_to_json(r) from (select request_id, interface, kind, result, new_connection, pages, wal_bytes, wal_fpi, du, units, response_bytes
                                     from meter.request where ${where} order by at desc limit 1) r`);
    if (row) return JSON.parse(row);
    await sleep(150);
  }
  throw new Error(`meter.request に ${where} が無い`);
}

// 手で数える側:前段に流す文そのものを EXPLAIN (ANALYZE, BUFFERS, WAL, FORMAT JSON) で包み、同じ 1 回の実行の
// 計画と実行の shared hit + read・WAL・FPI を足す(書きは流し直すと物理の状態が替わるので、同じ実行で突き合わせる)。
// 前段の側はこれに前段が包む文(BEGIN・確かめ・COMMIT・DISCARD ALL・統計の問い)の分が乗る:温まった接続でページは 0〜数枚、
// WAL は COMMIT の記録(数十 byte)
const EX = s => `explain (analyze, buffers, wal, format json) ${s}`;
function fromPlans(plans) {
  let pages = 0, wal = 0, fpi = 0;
  for (const plan of plans) {
    const p = plan.Plan, pl = plan.Planning ?? {};
    pages += (p['Shared Hit Blocks'] ?? 0) + (p['Shared Read Blocks'] ?? 0) + (pl['Shared Hit Blocks'] ?? 0) + (pl['Shared Read Blocks'] ?? 0);
    wal += p['WAL Bytes'] ?? 0; fpi += p['WAL FPI'] ?? 0;
  }
  return { pages, wal, fpi };
}
const planOf = cell => (typeof cell === 'string' ? JSON.parse(cell) : cell)[0];
// HTTP の口の応答(raw text・array mode)から EXPLAIN の JSON を取り出す。単文は rows、取引は results[].rows
function plansHttp(text) {
  const b = JSON.parse(text);
  const results = Array.isArray(b.results) ? b.results : [b];
  return results.map(r => planOf(r.rows[0][0]));
}

let failed = 0;
const table = [];
async function step(name, fn) {
  try { await fn(); console.log(`ok   ${name}`); }
  catch (e) { failed++; console.log(`FAIL ${name}: ${e.stack ?? e}${e.cause ? `\n  cause: ${e.cause.stack ?? e.cause}` : ''}`); }
}

// ---------------------------------------------------------------- 台の用意
sh('sql', 'a', `drop database if exists ${T} with (force)`);
sh('sql', 'a', `drop role if exists ${T}`);
sh('sql', 'a', `create role ${T} login password '${T}-pass'`);
sh('sql', 'a', `create database ${T} owner ${T}`);
// 並列の worker のページは worker の backend に付き、前段の統計に入らない(dleam_pg_text の注)。手で数える側と揃えて切る
sh('sql', 'a', `alter database ${T} set max_parallel_workers_per_gather = 0`);
sql(T, `set role ${T};
  create table sessions (token text primary key, staff_id int not null, expires_at timestamptz not null);
  insert into sessions select md5(g::text), g, now() + interval '1 day' from generate_series(1, 20000) g;
  create table secrets (name text primary key, value text not null);
  insert into secrets select 'k' || g, repeat('s', 40) from generate_series(1, 500) g;
  create table doc_chunks (id int primary key, path text not null, content text not null);
  insert into doc_chunks select g, 'doc/' || (g % 300), repeat(md5(g::text), 12) from generate_series(1, 9000) g;
  create table audit (id bigserial primary key, at timestamptz not null default now(), actor text not null, verb text not null, detail jsonb);
  create table health (id bigserial primary key, at timestamptz not null default now(), node text not null, ok boolean not null);
  create table counters (id int primary key, n bigint not null, pad text not null);
  insert into counters select g, 0, repeat('p', 200) from generate_series(1, 2000) g;
  analyze`);
// autovacuum を切る(柏木 f0 gate2):流し直しの間に counters へ autovacuum・autoanalyze が走ると、checkpoint の後に
// vacuum が先に頁を書いて update の FPI が 0 になり、無効化された relcache を文の解析(EXPLAIN の Planning の外)で
// 読み直す分だけ前段のページが EXPLAIN より多くなる(6 が 769 / 754 で落ちた)
sql(T, ['sessions', 'secrets', 'doc_chunks', 'audit', 'health', 'counters'].map(t => `alter table ${t} set (autovacuum_enabled = off)`).join('; '));

const SESSION = `select s.staff_id, s.expires_at from sessions s where s.token = 'c4ca4238a0b923820dcc509a6f75849b' and s.expires_at > now()`;
const SECRET = `select value from secrets where name = 'k42'`;
const SEARCH = `select id, path, left(content, 40) from doc_chunks order by md5(content || path) limit 5`;
const AUDIT = `insert into audit (actor, verb, detail) values ('staff:7', 'start', '{"ref":"x"}')`;
const HEALTH = `insert into health (node, ok) values ('a', true)`;
const FPI_UPD = `update counters set n = n + 1 where id % 20 = 0`;  // 2000 行 × 約 240 byte の表の 100 行(多くのページに 1 行ずつ)
const PAIR = [`update counters set n = n + 1 where id = 7`, `select count(*) from doc_chunks where path = 'doc/7'`];

// 1 つの形を流す:温め 2 回(接続を開いた分・計画の catalog を温める。unit.v0「冷えた接続」は HTTP の口では原価として
// 取るが、ここでは温まった接続の 1 回を数える)→(checkpoint)→ EXPLAIN で包んだ同じ文を前段で 1 回
async function caseHttp(label, stmts, { checkpoint = false } = {}) {
  const ex = stmts.map(EX);
  const payload = ex.length === 1 ? { query: ex[0], params: [] } : { queries: ex.map(s => ({ query: s, params: [] })) };
  for (let i = 0; i < 2; i++) strictEqual((await post(payload)).status, 200);
  if (checkpoint) sql(T, 'checkpoint');
  const r = await post(payload);
  strictEqual(r.status, 200, r.text);
  const m = await meterRow(`request_id = '${r.id}'`);
  return record(label, 'http', m, fromPlans(plansHttp(r.text)));
}

function record(label, iface, m, h) {
  const hand = du(h.pages, h.wal, h.fpi);
  table.push({ label, iface, frontPages: m.pages, handPages: h.pages, frontWal: m.wal_bytes, handWal: h.wal, frontFpi: m.wal_fpi, handFpi: h.fpi,
               frontDu: m.du, handDu: hand, units: m.units, response: m.response_bytes });
  ok(m.pages !== null && m.wal_bytes !== null && m.wal_fpi !== null, `${label}: 前段が統計を読めていない ${JSON.stringify(m)}`);
  strictEqual(m.du, du(m.pages, m.wal_bytes, m.wal_fpi), `${label}: du の列が pages・wal_bytes・wal_fpi の式と合わない ${JSON.stringify(m)}`);
  strictEqual(m.du, hand, `${label}: 前段の DU ${m.du}(pages ${m.pages}・WAL ${m.wal_bytes}・FPI ${m.wal_fpi})と EXPLAIN の DU ${hand}(${JSON.stringify(h)})`);
  return { m, h, hand };
}

// ---------------------------------------------------------------- HTTP の口
await step('1. session の照合(索引で 1 行):1 DU', async () => {
  const { m } = await caseHttp('session の照合', [SESSION]);
  strictEqual(m.du, 1);
});
await step('2. 小さな読み(秘密の 1 行):1 DU', async () => {
  const { m } = await caseHttp('秘密の 1 行', [SECRET]);
  strictEqual(m.du, 1);
});
await step('3. 全件を舐める検索:ページの DU(応答は小さく units は 1)', async () => {
  const { m } = await caseHttp('全件の検索', [SEARCH]);
  ok(m.pages > A && m.du > 1, `pages ${m.pages} du ${m.du}`);
});
// 書きの文はページの DU と WAL の DU の和(cost-ec2.md「書きの文はページと WAL の DU の和」)。小さな insert は 1 + 1
await step('4. 小さな書き(監査の insert):ページ 1 + WAL 1 = 2 DU', async () => {
  const { m } = await caseHttp('監査の insert', [AUDIT]);
  strictEqual(m.du, 2);
  ok(m.wal_bytes > 0, `wal ${m.wal_bytes}`);
});
await step('5. 小さな書き(health の insert):2 DU', async () => {
  const { m } = await caseHttp('health の insert', [HEALTH]);
  strictEqual(m.du, 2);
});
await step('6. checkpoint の直後の書き:FPI は 8192 byte ずつ引く(引かなければ DU が跳ねる)', async () => {
  const { m } = await caseHttp('CKPT 直後の update', [FPI_UPD], { checkpoint: true });
  ok(m.wal_fpi > 0, `fpi ${m.wal_fpi}`);
  ok(du(m.pages, m.wal_bytes, 0) > m.du + 10, `FPI を引かない DU ${du(m.pages, m.wal_bytes, 0)} / 引いた DU ${m.du}`);
});
await step('7. 取引の中の 2 文(書きと読み):ページと WAL の和、最小 1 は 1 回だけ', async () => {
  const { m } = await caseHttp('2 文の取引', PAIR);
  ok(m.wal_bytes > 0 && m.pages > 0, JSON.stringify(m));
});
await step('7b. 何も触らない要求(select 1):最小の 1 DU', async () => {
  const { m } = await caseHttp('select 1', ['select 1']);
  strictEqual(m.du, 1, JSON.stringify(m));
});
await step('8. 応答の byte は DU に入らない(大きな応答・少ないページ)', async () => {
  const r = await post({ query: `select repeat('x', 200000) from secrets where name = 'k1'`, params: [] });
  strictEqual(r.status, 200);
  const m = await meterRow(`request_id = '${r.id}'`);
  ok(m.units >= 49, `units ${m.units}`);
  strictEqual(m.du, du(m.pages, m.wal_bytes, m.wal_fpi));
  // 読みの DU はページだけ(9 ページ前後で 1)。hint bit の FPI が出れば WAL の項が 1 足る(checksum の台)
  ok(m.du <= 2 && m.du < m.units, JSON.stringify(m));
});
await step('9. 文が失敗した要求も、そこまでのページと WAL で数える(Postgres のエラーの 400)', async () => {
  const r = await post({ query: `select 1 / (count(*) - count(*)) from doc_chunks`, params: [] });
  strictEqual(r.status, 400);
  const m = await meterRow(`request_id = '${r.id}'`);
  strictEqual(m.result, 'pg_error');
  ok(m.pages > 0, `pages ${m.pages}`);
  strictEqual(m.du, du(m.pages, m.wal_bytes, m.wal_fpi));
});

// ---------------------------------------------------------------- 対話の口(/v2)
const d = await driver('1.1.0');
const pool = new d.Pool({ connectionString: `postgres://${T}:${T}-pass@127.0.0.1:${portA}/${T}`, max: 1 });
pool.on('error', () => {});
const client = await pool.connect();
const wsTx = async (label, stmts, { checkpoint = false, tx = false, end = 'commit' } = {}) => {
  const runOnce = async () => {
    const plans = [];
    if (tx) await client.query('begin');
    for (const s of stmts) plans.push(planOf((await client.query(EX(s))).rows[0]['QUERY PLAN']));
    if (tx) await client.query(end);
    return plans;
  };
  await runOnce(); await runOnce();
  if (checkpoint) sql(T, 'checkpoint');
  const mark = sql('dleam_meter', `select coalesce(max(at), '-infinity')::text from meter.request where database = '${T}' and interface = 'ws'`);
  const plans = await runOnce();
  const m = await meterRow(`database = '${T}' and interface = 'ws' and at > '${mark}'`);
  return record(label, 'ws', m, fromPlans(plans));
};
await step('10. /v2 の 1 往復の読み(確かめの要らない取引の終わりにも読む):session の照合 1 DU', async () => {
  const { m } = await wsTx('session の照合', [SESSION]);
  strictEqual(m.du, 1);
});
await step('11. /v2 の全件の検索', async () => {
  const { m } = await wsTx('全件の検索', [SEARCH]);
  ok(m.pages > A && m.du > 1, `pages ${m.pages} du ${m.du}`);
});
await step('12. /v2 の checkpoint の直後の書き(FPI を引く)', async () => {
  const { m } = await wsTx('CKPT 直後の update', [FPI_UPD], { checkpoint: true });
  ok(m.wal_fpi > 0, `fpi ${m.wal_fpi}`);
});
await step('13. /v2 の明示の取引(begin・2 文・commit で 1 行)', async () => {
  const { m } = await wsTx('2 文の取引', PAIR, { tx: true });
  ok(m.wal_bytes > 0 && m.pages > 0, JSON.stringify(m));
  strictEqual(m.kind, 'interactive');
});
// 確かめの要らない取引の終わり(ROLLBACK)は確かめの問いを流さず、統計の問いだけ(dleam_ws の send_check(stats))。柏木 f0 gate2
await step('13b. /v2 の ROLLBACK で終えた取引(begin・全件の検索・rollback):統計だけの問いで数える', async () => {
  const { m } = await wsTx('ROLLBACK の取引', [SEARCH], { tx: true, end: 'rollback' });
  ok(m.pages > A && m.du > 1, JSON.stringify(m));
  strictEqual(m.kind, 'interactive');
});
client.release();
await pool.end().catch(() => {});

// ---------------------------------------------------------------- 14. 新しい session の最初の取引は backend を開いた分を数えない
// startup・認証・確かめの問いの分は起点で除く。最初の問いの計画で冷えた catalog を読む分は残る(素の PG の EXPLAIN の Planning と同じ)
await step('14. /v2 の新しい session の最初の取引:backend を開いた分のページは数えない(1 DU)', async () => {
  const p2 = new d.Pool({ connectionString: `postgres://${T}:${T}-pass@127.0.0.1:${portA}/${T}`, max: 1 });
  p2.on('error', () => {});
  const mark = sql('dleam_meter', `select coalesce(max(at), '-infinity')::text from meter.request where database = '${T}' and interface = 'ws'`);
  await p2.query(SECRET);
  await p2.end().catch(() => {});
  const m = await meterRow(`database = '${T}' and interface = 'ws' and at > '${mark}'`);
  table.push({ label: '新しい session の最初', iface: 'ws', frontPages: m.pages, frontWal: m.wal_bytes, frontFpi: m.wal_fpi, frontDu: m.du, units: m.units, response: m.response_bytes });
  ok(m.pages !== null, JSON.stringify(m));
  strictEqual(m.du, 1, JSON.stringify(m));
});

// ---------------------------------------------------------------- 15. 統計の問いが名の無い文を消さない(柏木 f0 gate2)
// 取引の外で Parse("")+Sync の往復(何も実行しない)の後に Bind("")+Execute+Sync。lib/pq の引数つきの問いの既定の形と
// libpq の PQprepare("") → PQexecPrepared("")。往復の間に前段が simple Query を挟むと 26000 になる
await step('15. /v2 の Parse("")+Sync の後の Bind("")+Execute+Sync:名の無い文が残る', async () => {
  const s = await rawSession({ user: T, database: T, pass: `${T}-pass` });
  try {
    s.send([wire.parse('select 41 + 1'), wire.sync()]);
    strictEqual(s.errors(await s.until()).length, 0);
    s.send([wire.bind(), wire.execute(), wire.sync()]);
    const r = await s.until();
    strictEqual(JSON.stringify(s.errors(r)), '[]');
    strictEqual(s.tags(r)[0], 'SELECT 1');
  } finally { s.close(); }
});

// ---------------------------------------------------------------- 16. HTTP の口の新しい接続の最初の要求は、接続を開いた分を数えない(f0 r2、柏木 gate2 P1-2)
// 前段は新しい接続で確かめの後に統計を温めて書き切らせ、その後を起点にする(dleam_exec:stats_base/3、/v2 の 14 と同じ)。
// テナントの backend を全部落とし、同じ問いを新しい接続(1 回目)と温まった接続(2 回目)で流して、ページを比べる
async function newConnPair(label, query) {
  for (let i = 0; i < 5; i++) {
    sql('postgres', `select pg_catalog.count(pg_catalog.pg_terminate_backend(pid)) from pg_catalog.pg_stat_activity where datname = '${T}' and backend_type = 'client backend'`);
    await sleep(300);
    const r1 = await post({ query, params: [] });
    if (r1.status !== 200) continue;  // 落とした接続を引いた(前段が捨てて次で開き直す)
    const m1 = await meterRow(`request_id = '${r1.id}'`);
    if (!m1.new_connection) continue;
    const r2 = await post({ query, params: [] });
    strictEqual(r2.status, 200, r2.text);
    const m2 = await meterRow(`request_id = '${r2.id}'`);
    strictEqual(m2.new_connection, false, JSON.stringify(m2));
    table.push({ label: `${label}(新しい接続)`, iface: 'http', frontPages: m1.pages, frontWal: m1.wal_bytes, frontFpi: m1.wal_fpi, frontDu: m1.du, units: m1.units, response: m1.response_bytes });
    table.push({ label: `${label}(温まった接続)`, iface: 'http', frontPages: m2.pages, frontWal: m2.wal_bytes, frontFpi: m2.wal_fpi, frontDu: m2.du, units: m2.units, response: m2.response_bytes });
    ok(m1.pages !== null && m2.pages !== null, `${JSON.stringify(m1)} ${JSON.stringify(m2)}`);
    return { m1, m2 };
  }
  throw new Error(`${label}: 新しい接続の要求が流れない`);
}
await step('16. HTTP の口の新しい接続の最初の要求:接続を開いた分のページを数えない', async () => {
  // テナントの表に触れない問い:前段が包む文(確かめの DO を含む)も温めたので、新しい接続と温まった接続でページが同じ。
  // 起点を取らない前段(du-mutants の M4)では startup・確かめの問い・温めの分が乗る
  const { m1, m2 } = await newConnPair('select 1', 'select 1');
  console.log(`     16: new ${JSON.stringify(m1)} warm ${JSON.stringify(m2)}`);
  strictEqual(m1.pages, m2.pages, `新しい接続 ${m1.pages} ページ / 温まった接続 ${m2.pages} ページ`);
  strictEqual(m1.du, m2.du);
  // テナントの表を引く問い:最初の問いの計画で冷えた catalog を読む分は残る(brief f0 r2「今のまま客に付く」。/v2 の 14 と同じ形)。表に出すだけ
  const s = await newConnPair('秘密の 1 行', SECRET);
  console.log(`     16: new ${JSON.stringify(s.m1)} warm ${JSON.stringify(s.m2)}`);
});

// ---------------------------------------------------------------- 17〜20. 上限で切った要求(f0 r3、鷹野の裁定 A)
// 切った後も接続を殺さず、送ってある pipeline(COMMIT・確かめ・DISCARD ALL・終わりの統計の問い)を上限 1 秒で最後まで受け、
// 切るまでのページと WAL で DU を数える。応答の本文に `du` を 1 つ足す。受け切れなければ du = 1 で欄を出さない。
// 前段 a を上限を下げた設定で起こし直す(limits.mjs の restartFront と同じ形)。終われば既定に戻す
function restartFront(limits) {
  sh('front', 'a', 'stop');
  run({ DLEAM_CI_LIMITS: JSON.stringify(limits) }, 'front', 'a', 'start');
}
const CUT = { deadline_ms: 3000, tx_deadline_ms: 3000, max_response_bytes: 1000000 };
// 索引で 1 行ずつ引き続ける重い読み(statement_timeout = 0 を置いて、前段の締め切りで切る。ページが増え続ける)
// (generate_series は select の並びに置く:FROM に置くと全行を先に tuplestore に溜め、索引を引き始める前に締め切りが来る。
// 引くのは select の並びの副問い合わせ:join にするとハッシュ結合で表を 1 回読むだけになる)
const HEAVY = `select sum((select length(path) from doc_chunks where id = (s.g % 9000) + 1)) from (select generate_series(1, 1000000000) g) s`;
async function cutCase(label, payload, { code, limit }) {
  const t0 = Date.now();
  const r = await post(payload);
  const ms = Date.now() - t0;
  strictEqual(r.status, 400, r.text);
  const body = JSON.parse(r.text);
  strictEqual(body.code, code, r.text);
  const m = await meterRow(`request_id = '${r.id}'`);
  const lim = sql('dleam_meter', `select limit_hit from meter.request where request_id = '${r.id}'`);
  strictEqual(lim, limit, `${label}: limit_hit ${lim}`);
  table.push({ label: `${label}(${ms} ms)`, iface: 'http', frontPages: m.pages, frontWal: m.wal_bytes, frontFpi: m.wal_fpi, frontDu: m.du, handDu: body.du, units: m.units, response: m.response_bytes });
  console.log(`     ${label}: ${ms} ms body.du ${body.du} ${JSON.stringify(m)}`);
  return { m, body, ms };
}
const assertCut = ({ m, body }, label) => {
  ok(m.pages !== null && m.wal_bytes !== null && m.wal_fpi !== null, `${label}: 切るまでの統計を読めていない ${JSON.stringify(m)}`);
  strictEqual(m.du, du(m.pages, m.wal_bytes, m.wal_fpi), `${label}: du の列が式と合わない ${JSON.stringify(m)}`);
  ok(m.du > 1, `${label}: du ${m.du}(切るまでのページが数わっていない)`);
  strictEqual(body.du, m.du, `${label}: 応答の du ${body.du} と記録の du ${m.du}`);
};

restartFront(CUT);
await step('17. 締め切りで切った重い読み(statement_timeout = 0):切るまでのページの DU を記録と応答の du に書く', async () => {
  await post({ query: 'select 1', params: [] });
  const c = await cutCase('締め切りで切った読み', { queries: [{ query: 'set local statement_timeout = 0', params: [] }, { query: HEAVY, params: [] }] },
                          { code: '57014', limit: 'deadline' });
  assertCut(c, '17');
  // 切るまで索引を引き続けた分(3 秒で数十万ページ)。切った時点の前で読み止めた(r1 の形)なら最小の 1
  ok(c.m.pages > 1000 * A, `17: pages ${c.m.pages}`);
});
await step('18. 応答の上限(1MB)で切った要求:全件を並べ替えてから返す読みの DU を記録と応答の du に書く', async () => {
  const c = await cutCase('応答の上限で切った読み', { query: `select repeat(content, 4) from doc_chunks order by md5(content || path)`, params: [] },
                          { code: '54000', limit: 'response_bytes' });
  assertCut(c, '18');
  ok(c.m.pages >= 2 * A, `18: pages ${c.m.pages}`);
});
// /v2:上限で切った往復は FATAL で閉じる。DETAIL に `du=<DU>` を書く(受け切れなければ DETAIL なし)
async function cutWs(label, setup, query, { code, limit, result = 'limit', stopBackend = false }) {
  const p2 = new d.Pool({ connectionString: `postgres://${T}:${T}-pass@127.0.0.1:${portA}/${T}`, max: 1 });
  p2.on('error', () => {});
  const c = await p2.connect();
  c.on('error', () => {});
  try {
    for (const s of setup) await c.query(s);
    const pid = (await c.query('select pg_backend_pid() as p')).rows[0].p;
    const mark = sql('dleam_meter', `select coalesce(max(at), '-infinity')::text from meter.request where database = '${T}' and interface = 'ws'`);
    const t0 = Date.now();
    const q = c.query(query).then(() => null, e => e);
    if (stopBackend) { await sleep(1000); process.kill(Number(pid), 'SIGSTOP'); }
    let err;
    try { err = await q; } finally { if (stopBackend) process.kill(Number(pid), 'SIGCONT'); }
    const ms = Date.now() - t0;
    ok(err, `${label}: 誤りで終わっていない`);
    strictEqual(err.code, code, `${label}: ${err.code} ${err.message}`);
    const m = await meterRow(`database = '${T}' and interface = 'ws' and at > '${mark}' and result = '${result}'`);
    const lim = sql('dleam_meter', `select coalesce(limit_hit, '') from meter.request where request_id = '${m.request_id}'`);
    strictEqual(lim, limit, `${label}: limit_hit ${lim}`);
    const bodyDu = /^du=(\d+)$/.exec(err.detail ?? '')?.[1];
    const body = { du: bodyDu === undefined ? undefined : Number(bodyDu), detail: err.detail };
    table.push({ label: `${label}(${ms} ms)`, iface: 'ws', frontPages: m.pages, frontWal: m.wal_bytes, frontFpi: m.wal_fpi, frontDu: m.du, handDu: body.du, units: m.units, response: m.response_bytes });
    console.log(`     ${label}: ${ms} ms detail ${err.detail} ${JSON.stringify(m)}`);
    return { m, body, ms };
  } finally {
    c.release(true);
    await p2.end().catch(() => {});
  }
}
await step('17w. /v2 の取引の締め切りで切った重い読み(statement_timeout = 0):切るまでの DU を記録と FATAL の DETAIL に書く', async () => {
  const c = await cutWs('/v2 締め切りで切った読み', ['set statement_timeout = 0', 'select 1'], HEAVY, { code: '57014', limit: 'deadline' });
  assertCut(c, '17w');
  ok(c.m.pages > 1000 * A, `17w: pages ${c.m.pages}`);
});
await step('18w. /v2 の応答の上限(1MB)で切った往復:切るまでの DU を記録と FATAL の DETAIL に書く', async () => {
  const c = await cutWs('/v2 応答の上限で切った読み', ['select 1'], `select repeat(content, 4) from doc_chunks order by md5(content || path)`,
                        { code: '54000', limit: 'response_bytes' });
  assertCut(c, '18w');
  ok(c.m.pages >= 2 * A, `18w: pages ${c.m.pages}`);
});
// 止めた backend は cancel に答えないので、今の道のとおり deadline_grace(1 秒)の後に 08007(commit したか分からない)で閉じる
await step('20w. /v2 で切った後に受け切れない(締め切りの前に backend を止めた):du = 1、DETAIL なし', async () => {
  const c = await cutWs('/v2 受け切れない', ['set statement_timeout = 0', 'select 1'], HEAVY,
                        { code: '08007', limit: '', result: 'unavailable', stopBackend: true });
  strictEqual(c.body.du, undefined, `20w: DETAIL ${c.body.detail}`);
  strictEqual(c.m.du, 1, JSON.stringify(c.m));
  strictEqual(c.m.pages, null, JSON.stringify(c.m));
});
await step('20. 切った後に受け切れない(締め切りの後に backend を止めた):du = 1、応答に du の欄を出さない', async () => {
  await post({ query: 'select 1', params: [] });
  const p = post({ queries: [{ query: 'set local statement_timeout = 0', params: [] }, { query: HEAVY, params: [] }] });
  let pid = '';
  for (let i = 0; i < 40 && !pid; i++) {
    await sleep(100);
    pid = sql('postgres', `select pid from pg_catalog.pg_stat_activity where datname = '${T}' and state = 'active' and query like '%generate_series(1, 1000000000)%' limit 1`);
  }
  ok(pid, 'backend が見つからない');
  await sleep(1000);
  process.kill(Number(pid), 'SIGSTOP');
  let r;
  try { r = await p; } finally { process.kill(Number(pid), 'SIGCONT'); }
  strictEqual(r.status, 400, r.text);
  const body = JSON.parse(r.text);
  strictEqual(body.code, '57014');
  ok(!('du' in body), `20: 受け切れないのに du ${body.du}`);
  const m = await meterRow(`request_id = '${r.id}'`);
  strictEqual(m.du, 1, JSON.stringify(m));
  strictEqual(m.pages, null, JSON.stringify(m));
  table.push({ label: '受け切れない(backend を止めた)', iface: 'http', frontPages: m.pages, frontWal: m.wal_bytes, frontFpi: m.wal_fpi, frontDu: m.du, handDu: body.du, units: m.units, response: m.response_bytes });
});
restartFront({ deadline_ms: 20000, statement_timeout_ms: 15000, max_response_bytes: 134217728, max_heap_bytes: 16777216 });
await step('19. heap の上限(16MB)で切った要求:切るまでのページの DU を記録と応答の du に書く', async () => {
  await post({ query: 'select 1', params: [] });
  // 全件を並べ替えてから(ページを読み切ってから)小さな行を多く返す(270 万行、応答の上限の内)。クエリのプロセスは返事を受けた後に
  // 行を集める段で heap の上限で kill される(実測:9 億行にしても、応答の上限の cancel の後に終わりまで受けてから kill される)。
  // 接続のプロセスが終わりで統計を書くので数わる(r2 までは dleam_exec が行を集めた後に書いていたので du 1)
  const c = await cutCase('heap の上限で切った読み', { query: `select d.id, g from (select id from doc_chunks order by md5(content || path)) d, generate_series(1, 300) g`, params: [] },
                          { code: '54000', limit: 'heap' });
  assertCut(c, '19');
});
restartFront({});

console.log('\n| 形 | 口 | 前段のページ | EXPLAIN のページ | 前段の WAL | EXPLAIN の WAL | 前段の FPI | EXPLAIN の FPI | 前段の DU | 手の DU | 前の単位(units) | 応答 byte |');
console.log('|---|---|---|---|---|---|---|---|---|---|---|---|');
for (const r of table) console.log(`| ${r.label} | ${r.iface} | ${r.frontPages} | ${r.handPages ?? '-'} | ${r.frontWal} | ${r.handWal ?? '-'} | ${r.frontFpi} | ${r.handFpi ?? '-'} | ${r.frontDu} | ${r.handDu ?? '-'} | ${r.units} | ${r.response} |`);
console.log(failed ? `\n${failed} failed` : '\nall ok');
process.exit(failed ? 1 : 0);
