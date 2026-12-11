// 対話の口(/v2)の上限(設計 06「3」「3-2」「3-3」):同時実行の枠は取引で数えて HTTP の口と分け合う、session の上限、
// 時間の上限(取引の締め切り・取引の中の沈黙・session の沈黙・statement_timeout)、応答・要求・WAL の上限。
// front-a を縮めた limits で起こし直し、終わりに既定へ戻す。
//
//   node ws_limits.mjs   env:FRONT_A、CLUSTER
import { strictEqual, ok } from 'node:assert/strict';
import { sql } from 'kysely';
import { readFileSync } from 'node:fs';
import { execFileSync } from 'node:child_process';
import { driver, makePool, kysely, step, done, rejectsCode, setupTenant, tenantUrl, sleep, restartFront, portA, portB,
         waitRows, rawSession, wire, sqlOn, sh, meter } from './ws_common.mjs';

const tenantSql = setupTenant();
const count = name => Number(tenantSql(`select count(*) from items where name = '${name}'`));
const limits = {
  concurrency: 2, queue_wait_ms: 2000, tx_deadline_ms: 3000, idle_in_tx_ms: 1500, session_idle_ms: 2500,
  ws_tenant_sessions: 8, max_response_bytes: 1048576, max_request_bytes: 1048576, max_wal_bytes: 4194304,
  tenant_wal_bytes_per_s: 0,
};
restartFront('a', limits);
const d = await driver('1.1.0');
const client = async () => {
  const c = new d.Client({ connectionString: tenantUrl() });
  c.errors = [];
  c.on('error', e => c.errors.push(e));
  await c.connect();
  // pipelineConnect の既定では connect() は認証の結果を待たずに戻る。1 往復流して、認証が通り session が数えられた
  // ことを確かめてから返す(並べて認証に入ると、どれが上限で断られるかは決まらない)
  await c.query('select 1');
  return c;
};
const http = async query => {
  const res = await fetch(`http://127.0.0.1:${portA}/sql`, {
    method: 'POST',
    headers: { 'Neon-Connection-String': 'postgresql://t_ws:ws-pass@x/ws_db', 'Neon-Raw-Text-Output': 'true' },
    body: JSON.stringify({ query, params: [] }),
  });
  return { status: res.status, body: await res.json() };
};
const closedWith = async (c, ms = 4000) => {
  for (let i = 0; i < ms / 50 && c.errors.length === 0; i++) await sleep(50);
  return c.errors[0];
};

await step('同時実行:取引 2 本を開いたまま、3 本目の BEGIN が 2 秒待って 53000(session は続く)。その間の HTTP の口は 503 busy', async () => {
  const [a, b, c] = [await client(), await client(), await client()];
  await a.query('begin');
  await b.query('begin');
  // 2 本とも取引の中で文を走らせておく(黙らせると取引の中の沈黙の上限 1.5 秒で閉じ、枠が空く)
  const running = [a.query('select pg_sleep(2.4)'), b.query('select pg_sleep(2.4)')];
  const t0 = performance.now();
  const [third, viaHttp] = await Promise.all([rejectsCode(c.query('begin'), '53000'), http('select 1')]);
  await Promise.all(running);
  const waited = performance.now() - t0;
  ok(waited >= 1900, `waited ${waited} ms`);
  ok(/busy/.test(third.message), third.message);
  strictEqual(viaHttp.status, 503);
  ok(/busy/.test(viaHttp.body.message), viaHttp.body.message);
  // 断った往復は取引を始めていない。session は続き、枠が空けば通る
  await a.query('commit');
  strictEqual((await c.query('select 3 as n')).rows[0].n, 3);
  await b.query('rollback');
  await Promise.all([a.end(), b.end(), c.end()]);
});

await step('遊んでいる session は枠を塞がない(session を 5 本開いて黙らせ、取引 2 本が通る)', async () => {
  const idle = await Promise.all([1, 2, 3, 4, 5].map(() => client()));
  await Promise.all(idle.map(c => c.query('select 1')));
  const pool = makePool(d, { max: 2 });
  const db = kysely(pool);
  const res = await Promise.all([1, 2].map(i => db.transaction().execute(async trx =>
    (await sql`select ${i}::int as i, pg_sleep(0.2)`.execute(trx)).rows[0].i)));
  strictEqual(res.join(','), '1,2');
  await pool.end();
  await Promise.all(idle.map(c => c.end()));
});

await step('session の上限(テナントごと):超えた session は認証の後に、枠の待ち(2 秒)を使い切って 53300', async () => {
  // 1 本ずつ順に(client() は 1 往復流してから返す)
  const open = [];
  for (let i = 0; i < limits.ws_tenant_sessions; i++) open.push(await client());
  const extra = new d.Client({ connectionString: tenantUrl() });
  extra.on('error', () => {});
  const t0 = performance.now();
  await rejectsCode(extra.connect().then(() => extra.query('select 1')), '53300');
  ok(performance.now() - t0 >= 1900, `refused after ${Math.round(performance.now() - t0)} ms`);
  await Promise.all(open.map(c => c.end()));
});

// ---- session の上限で待つ(便 dleam-ws-session-wait):上限に当たった session は queue_wait_ms(2 秒)の間だけ来た順に
// 空きを待つ。待つ間は backend を閉じて数えない(Postgres の接続を増やさない)。上限 + 3 本:先の上限の本数を開いて握り、
// 後の 3 本を同時に開く
const sessionWait = { tenant: 3, node: 3 };
const backends = () => Number(sqlOn('a', "select count(*) from pg_stat_activity where datname = 'ws_db' "
  + "and backend_type = 'client backend'"));
const meterSince = () => sqlOn('a', "select now()");
// 後の 3 本を同時に開き、各々が通るか断られるまでの時間と結果を返す
const openLater = (n, t0, port = portA) => Promise.all(Array.from({ length: n }, async () => {
  const c = new d.Client({ connectionString: tenantUrl(port) });
  c.on('error', () => {});
  try {
    await c.connect();
    const r = await c.query('select 1 as n');
    return { c, ok: r.rows[0].n === 1, ms: performance.now() - t0 };
  } catch (e) {
    return { c, code: e.code, ms: performance.now() - t0 };
  }
}));
// 待っている間の Postgres の接続の数の最大(認証の一瞬の backend が閉じた後から見る)
const peakBackends = async (fromMs, toMs, t0) => {
  let peak = 0;
  while (performance.now() - t0 < fromMs) await sleep(20);
  while (performance.now() - t0 < toMs) { peak = Math.max(peak, backends()); await sleep(80); }
  return peak;
};
const passesAfterClose = async (held, label) => {
  const first = [];
  for (let i = 0; i < held; i++) first.push(await client());
  // 便 C1:遊ぶ session は核の接続を持たない。Postgres の接続はテナントの池の枠(concurrency)まで
  const base = backends();
  ok(base <= limits.concurrency, `backends before the later sessions ${base} > pool ${limits.concurrency} (${label})`);
  const since = meterSince();
  const t0 = performance.now();
  const later = openLater(3, t0);
  const peak = await peakBackends(200, 450, t0);
  // 先の本数が数百 ms で閉じる
  await Promise.all(first.map(c => c.end()));
  const res = await later;
  console.log(`     ${label}: later sessions ${res.map(r => `${r.ok ? 'ok' : r.code} ${Math.round(r.ms)} ms`).join(', ')}; `
    + `backends while waiting ${peak} (held ${held})`);
  ok(res.every(r => r.ok), `later sessions: ${JSON.stringify(res.map(r => r.code ?? 'ok'))}`);
  ok(res.every(r => r.ms >= 450 && r.ms < 1900), `later sessions waited ${res.map(r => Math.round(r.ms))} ms`);
  ok(peak <= limits.concurrency, `Postgres backends while 3 sessions wait ${peak} > pool ${limits.concurrency} (${label})`);
  await Promise.all(res.map(r => r.c.end()));
  const rows = await waitRows(`select queue_us, close_reason from meter.session where database = 'ws_db' and authed
    and at >= '${since}' and queue_us is not null and closed_at is not null`, 3);
  ok(rows.length === 3 && rows.every(r => r.queue_us >= 300000 && r.queue_us < 1900000 && r.close_reason === 'client'),
     `meter.session: ${JSON.stringify(rows)}`);
};

restartFront('a', { ...limits, ws_tenant_sessions: sessionWait.tenant });

await step(`session の上限で待つ(テナントごと ${sessionWait.tenant}):上限 + 3 本、先の ${sessionWait.tenant} 本が数百 ms で閉じれば後の 3 本も通る(待つ間 Postgres の接続は増えない、meter.session.queue_us)`, async () => {
  await passesAfterClose(sessionWait.tenant, 'tenant');
});

await step(`session の上限で待つ(テナントごと ${sessionWait.tenant}):待ちの順は来た順(先の本数を 1 本ずつ閉じると、来た順に 1 本ずつ通る)`, async () => {
  const first = [];
  for (let i = 0; i < sessionWait.tenant; i++) first.push(await client());
  const t0 = performance.now();
  const later = [];
  for (let i = 0; i < 3; i++) { later.push(openLater(1, t0).then(([r]) => r)); await sleep(100); }
  for (const c of first) { await sleep(300); await c.end(); }
  const res = await Promise.all(later);
  console.log(`     in arrival order: ${res.map(r => `${r.ok ? 'ok' : r.code} ${Math.round(r.ms)} ms`).join(', ')}`);
  ok(res.every(r => r.ok), `later sessions: ${JSON.stringify(res.map(r => r.code ?? 'ok'))}`);
  ok(res[0].ms < res[1].ms && res[1].ms < res[2].ms, `passed out of arrival order: ${res.map(r => Math.round(r.ms))} ms`);
  await Promise.all(res.map(r => r.c.end()));
});

await step(`session の上限で待つ(テナントごと ${sessionWait.tenant}):先の ${sessionWait.tenant} 本が閉じなければ、後の 3 本は約 2 秒で 53300(待つ間 Postgres の接続は増えない)`, async () => {
  const first = [];
  for (let i = 0; i < sessionWait.tenant; i++) first.push(await client());
  const since = meterSince();
  const t0 = performance.now();
  const later = openLater(3, t0);
  const peak = await peakBackends(200, 1700, t0);
  const res = await later;
  console.log(`     later sessions ${res.map(r => `${r.ok ? 'ok' : r.code} ${Math.round(r.ms)} ms`).join(', ')}; `
    + `backends while waiting ${peak} (held ${sessionWait.tenant})`);
  ok(res.every(r => r.code === '53300'), `later sessions: ${JSON.stringify(res.map(r => r.code ?? 'ok'))}`);
  ok(res.every(r => r.ms >= 1900 && r.ms < 3500), `refused after ${res.map(r => Math.round(r.ms))} ms`);
  ok(peak <= limits.concurrency, `Postgres backends while 3 sessions wait ${peak} > pool ${limits.concurrency}`);
  // 先の本数は待ちの間も使える
  strictEqual((await Promise.all(first.map(c => c.query('select 2 as n')))).map(r => r.rows[0].n).join(','), '2,2,2');
  await Promise.all(first.map(c => c.end()));
  const rows = await waitRows(`select queue_us from meter.session where close_reason = '53300' and at >= '${since}'
    and queue_us is not null`, 3);
  ok(rows.length === 3 && rows.every(r => r.queue_us >= 1900000), `meter.session: ${JSON.stringify(rows)}`);
});

// ---- r2:待ちの列の上限・待つ間の byte の上限・待つ間に閉じる・回された session・開き直しの失敗
// 生の wire で startup と password を送り、R 0 を待たずに返す(上限に当たれば列で待つ)
const waiter = async () => {
  const s = await rawSession({ auth: false });
  s.send(wire.password('ws-pass'));
  return s;
};
const holdTenant = async () => {
  const first = [];
  for (let i = 0; i < sessionWait.tenant; i++) first.push(await client());
  return first;
};

await step(`待ちの列の上限(テナントごと、既定 = ws_tenant_sessions = ${sessionWait.tenant}):列が埋まっていれば並ばずにすぐ 53300(meter.session.queue_us は NULL)、列の 3 本は空けば通る`, async () => {
  const first = await holdTenant();
  const t0 = performance.now();
  const later = openLater(sessionWait.tenant, t0);
  await sleep(300);
  const since = meterSince();
  const t1 = performance.now();
  const [over] = await openLater(1, t1);
  const overMs = performance.now() - t1;
  console.log(`     over the queue: ${over.ok ? 'ok' : over.code} ${Math.round(overMs)} ms`);
  strictEqual(over.code, '53300');
  ok(overMs < 500, `refused after ${Math.round(overMs)} ms (should not wait)`);
  await Promise.all(first.map(c => c.end()));
  const res = await later;
  console.log(`     queued: ${res.map(r => `${r.ok ? 'ok' : r.code} ${Math.round(r.ms)} ms`).join(', ')}`);
  ok(res.every(r => r.ok), `queued sessions: ${JSON.stringify(res.map(r => r.code ?? 'ok'))}`);
  // 断られた client の end() は返らない(r1 の段と同じく、通った分だけ閉じる)
  await Promise.all(res.map(r => r.c.end()));
  const rows = await waitRows(`select queue_us from meter.session where close_reason = '53300' and at >= '${since}'`, 1);
  ok(rows.length === 1 && rows[0].queue_us === null, `meter.session: ${JSON.stringify(rows)}`);
});

await step('待つ間に溜める client の byte は max_request_bytes(1MB)まで:100KB の問いを 12 本重ねた session は FATAL 54000(limit_hit = request_bytes、queue_us)', async () => {
  const first = await holdTenant();
  const since = meterSince();
  const s = await waiter();
  await sleep(300);
  const t0 = performance.now();
  // 1 本ずつは上限の内(1 message の上限の検査には当たらない)、合わせて上限を超える
  s.send(Array.from({ length: 12 }, () => wire.query(`select '${'q'.repeat(100000)}'`)));
  const msgs = await s.until(3000);
  const ms = performance.now() - t0;
  const err = s.errors(msgs)[0];
  console.log(`     waiting session: ${err?.C} ${Math.round(ms)} ms (${err?.M}); messages ${msgs.map(m => m.type).join('')}`);
  strictEqual(err?.C, '54000');
  ok(ms < 1500, `closed after ${Math.round(ms)} ms (should not wait for the slot)`);
  ok(!msgs.some(m => m.type === 'Z'), 'the waiting session got ReadyForQuery');
  s.close();
  await Promise.all(first.map(c => c.end()));
  const rows = await waitRows(`select limit_hit, queue_us, authed from meter.session where close_reason = '54000'
    and at >= '${since}'`, 1);
  ok(rows.length === 1 && rows[0].limit_hit === 'request_bytes' && rows[0].queue_us >= 250000 && rows[0].authed === false,
     `meter.session: ${JSON.stringify(rows)}`);
});

await step('待つ間に client が閉じた session は列から外れ、枠を残さない(閉じるまでの時間を queue_us に)', async () => {
  const first = await holdTenant();
  const since = meterSince();
  const ws = [await waiter(), await waiter(), await waiter()];
  await sleep(400);
  ws[0].close();
  ws[1].close();
  await sleep(200);
  // 1 本空ける:閉じた 2 本を飛ばして 3 本目が通る
  const t0 = performance.now();
  await first[0].end();
  const msgs = await ws[2].until(1500);
  const ms = performance.now() - t0;
  console.log(`     remaining waiter: ${msgs.map(m => m.type).join('')} ${Math.round(ms)} ms after a slot freed`);
  ok(msgs.some(m => m.type === 'Z') && ws[2].errors(msgs).length === 0, `remaining waiter: ${JSON.stringify(ws[2].errors(msgs))}`);
  ok(ms < 1000, `passed ${Math.round(ms)} ms after a slot freed`);
  ws[2].close();
  await Promise.all(first.slice(1).map(c => c.end()));
  // 閉じた待ち手は枠を残していない:上限の本数がまた開ける
  await sleep(300);
  const again = await holdTenant();
  await Promise.all(again.map(c => c.end()));
  const rows = await waitRows(`select queue_us from meter.session where close_reason = 'client' and not authed
    and queue_us is not null and at >= '${since}'`, 2);
  ok(rows.length === 2 && rows.every(r => r.queue_us >= 350000 && r.queue_us < 1500000), `meter.session: ${JSON.stringify(rows)}`);
});

await step('回された session(primary でない台 b に着いた)は primary の台 a で待ち、空けば通る(待つ間 a の Postgres の接続は増えない)', async () => {
  const first = await holdTenant();
  const since = meterSince();
  const t0 = performance.now();
  const later = openLater(3, t0, portB);
  const peak = await peakBackends(250, 500, t0);
  await Promise.all(first.map(c => c.end()));
  const res = await later;
  console.log(`     relayed: ${res.map(r => `${r.ok ? 'ok' : r.code} ${Math.round(r.ms)} ms`).join(', ')}; backends on a while waiting ${peak}`);
  ok(res.every(r => r.ok), `relayed sessions: ${JSON.stringify(res.map(r => r.code ?? 'ok'))}`);
  ok(res.every(r => r.ms >= 500 && r.ms < 1900), `relayed sessions waited ${res.map(r => Math.round(r.ms))} ms`);
  ok(peak <= limits.concurrency, `Postgres backends on a while 3 relayed sessions wait ${peak} > pool ${limits.concurrency}`);
  await Promise.all(res.map(r => r.c.end()));
  const rows = await waitRows(`select queue_us, forwarded_from from meter.session where database = 'ws_db' and authed
    and forwarded_from is not null and queue_us is not null and closed_at is not null and at >= '${since}'`, 3);
  ok(rows.length === 3 && rows.every(r => r.queue_us >= 300000), `meter.session: ${JSON.stringify(rows)}`);
});

await step('開き直しの失敗:待つ間に password を替えられた session は、空いた後の開き直しで 28P01(queue_us)', async () => {
  const first = await holdTenant();
  const since = meterSince();
  const t0 = performance.now();
  const later = openLater(1, t0);
  await sleep(400);
  try {
    sqlOn('a', "alter role t_ws password 'ws-pass-changed'");
    await first[0].end();
    const [r] = await later;
    console.log(`     waiter after the password change: ${r.ok ? 'ok' : r.code} ${Math.round(r.ms)} ms`);
    strictEqual(r.code, '28P01');
  } finally {
    sqlOn('a', "alter role t_ws password 'ws-pass'");
  }
  await Promise.all(first.slice(1).map(c => c.end()));
  const rows = await waitRows(`select queue_us from meter.session where close_reason = '28P01' and at >= '${since}'`, 1);
  ok(rows.length === 1 && rows[0].queue_us >= 350000, `meter.session: ${JSON.stringify(rows)}`);
});

await step('開き直しの失敗:待つ間に台 a が書けなくなった(pg_auto_failover の柵 default_transaction_read_only)session は、開き直しで 57P03', async () => {
  const first = await holdTenant();
  const since = meterSince();
  const t0 = performance.now();
  const later = openLater(1, t0);
  await sleep(400);
  let r;
  try {
    sqlOn('a', 'alter system set default_transaction_read_only = on');
    sqlOn('a', 'select pg_reload_conf()');
    await sleep(100);
    // 見張りが柵を見て握った session を閉じる(57P01)より先でも後でも、待ち手は開き直しの確かめで 57P03。
    // 見張りに閉じられた client の end() は返らないので待たない
    for (const c of first) c.end().catch(() => {});
    [r] = await later;
  } finally {
    sqlOn('a', 'alter system reset default_transaction_read_only');
    sqlOn('a', 'select pg_reload_conf()');
  }
  console.log(`     waiter after the fence: ${r.ok ? 'ok' : r.code} ${Math.round(r.ms)} ms`);
  strictEqual(r.code, '57P03');
  // 見張りが a を書ける primary に戻すまで待つ
  let back = false;
  for (let i = 0; i < 100 && !back; i++) {
    try { const c = await client(); c.end().catch(() => {}); back = true; } catch { await sleep(200); }
  }
  ok(back, 'front a did not come back after the fence was lifted');
  const rows = await waitRows(`select queue_us from meter.session where close_reason = '57P03' and at >= '${since}'
    and queue_us is not null`, 1);
  ok(rows.length >= 1 && rows[0].queue_us >= 350000, `meter.session: ${JSON.stringify(rows)}`);
});

restartFront('a', { ...limits, ws_tenant_sessions: 16, ws_node_sessions: sessionWait.node });

await step(`session の上限で待つ(台ごと ${sessionWait.node}):上限 + 3 本、先の ${sessionWait.node} 本が数百 ms で閉じれば後の 3 本も通る(待つ間 Postgres の接続は増えない)`, async () => {
  await passesAfterClose(sessionWait.node, 'node');
});

await step(`待ちの列の上限(台ごと、既定 = ws_node_sessions = ${sessionWait.node}):列が埋まっていれば並ばずにすぐ 53300`, async () => {
  const first = [];
  for (let i = 0; i < sessionWait.node; i++) first.push(await client());
  const t0 = performance.now();
  const later = openLater(sessionWait.node, t0);
  await sleep(300);
  const t1 = performance.now();
  const [over] = await openLater(1, t1);
  const overMs = performance.now() - t1;
  console.log(`     over the node queue: ${over.ok ? 'ok' : over.code} ${Math.round(overMs)} ms`);
  strictEqual(over.code, '53300');
  ok(overMs < 500, `refused after ${Math.round(overMs)} ms (should not wait)`);
  await Promise.all(first.map(c => c.end()));
  const res = await later;
  ok(res.every(r => r.ok), `queued sessions: ${JSON.stringify(res.map(r => r.code ?? 'ok'))}`);
  // 断られた client の end() は返らない(r1 の段と同じく、通った分だけ閉じる)
  await Promise.all(res.map(r => r.c.end()));
});

restartFront('a', limits);

await step('取引の締め切りで 57014 の FATAL(走っている文に cancel)', async () => {
  const c = await client();
  await c.query('begin');
  const e = await rejectsCode(c.query('select pg_sleep(5)'), '57014');
  ok(/transaction deadline/.test(e.message), e.message);
});

await step('取引の中の沈黙で 25P03', async () => {
  const c = await client();
  await c.query('begin');
  await c.query('select 1');
  const e = await closedWith(c);
  ok(e, 'not closed');
  strictEqual(e.code, '25P03');
});

await step('session の沈黙で 57P05', async () => {
  const c = await client();
  await c.query('select 1');
  const e = await closedWith(c, 5000);
  ok(e, 'not closed');
  strictEqual(e.code, '57P05');
});

await step('statement_timeout で落ちても session は続き、ROLLBACK の後に次の取引が通る', async () => {
  const c = await client();
  await c.query('begin');
  await c.query('set local statement_timeout = 200');
  const e = await rejectsCode(c.query('select pg_sleep(1)'), '57014');
  ok(/statement timeout/.test(e.message), e.message);
  await c.query('rollback');
  await c.query('begin');
  strictEqual((await c.query('select 7 as n')).rows[0].n, 7);
  await c.query('commit');
  await c.end();
});

await step('1 往復の応答の上限で 54000 の FATAL', async () => {
  const c = await client();
  await rejectsCode(c.query("select repeat('x', 2000000) as big"), '54000');
});

await step('1 message の要求の上限で 54000 の FATAL(本文を読む前)', async () => {
  const c = await client();
  await rejectsCode(c.query(`select '${'y'.repeat(1100000)}' as big`), '54000');
});

await step('1 取引の WAL の上限で 54000 の FATAL(見張りの cancel)', async () => {
  const c = await client();
  await c.query('begin');
  const e = await rejectsCode(c.query("insert into items (name) select repeat('w', 500) from generate_series(1, 200000)"),
    '54000');
  ok(/WAL/.test(e.message), e.message);
});

await step('P1-3:1 取引の WAL の上限は往復をまたいで数える(1/4 ずつの往復に割っても 54000)', async () => {
  // 前の段で cancel した backend が書き終えて消えるのを待つ(見張りは、前段の外になったその backend の WAL を、
  // その間に走っている前段の要求へ CPU の比で配る。HTTP の口と同じ配り方)
  await sleep(2500);
  const c = await client();
  await c.query('begin');
  let hit, at;
  for (let i = 0; i < 10 && !hit; i++) {
    // 1 往復は上限(4MB)の 1/4 ほど。往復の中で眠って見張りの読みを待つ
    await c.query("insert into items (name) select repeat('w', 500) from generate_series(1, 2000); select pg_sleep(0.5)")
      .catch(e => { hit = e; at = i; });
  }
  ok(hit, 'the WAL limit did not trip across round trips');
  console.log(`     tripped at round trip ${at}`);
  ok(at >= 2, `tripped at round trip ${at} (a single round trip already exceeded the limit)`);
  strictEqual(hit.code, '54000');
  ok(/WAL/.test(hit.message), hit.message);
});

await step('P1-4:同じ往復で COMMIT の後に WAL の上限 → 08007(commit は済んでいる。54000 の「巻き戻した」と言わない)', async () => {
  const c = await client();
  const name = `wl-${Date.now()}`;
  await c.query('begin');
  await c.query(`insert into items (name) select '${name}' from generate_series(1, 1)`);
  // COMMIT の後ろの取引の外の文で WAL を出して眠る(見張りはその間に止める)
  const e = await rejectsCode(c.query(`commit; insert into items (name) select repeat('v', 500) from generate_series(1, 12000); `
    + 'select pg_sleep(2)'), '08007');
  ok(/WAL limit after a commit|committed locally/.test(e.message), e.message);
  strictEqual(count(name), 1);
});

await step('P1-5:締め切りの cancel が同じ往復の COMMIT の後ろの文に当たる → 08007', async () => {
  const c = await client();
  const name = `dl-${Date.now()}`;
  await c.query('begin');
  const e = await rejectsCode(c.query(`insert into items (name) values ('${name}'); commit; select pg_sleep(10)`), '08007');
  ok(/committed locally/.test(e.message), e.message);
  strictEqual(count(name), 1);
});

await step('P2-3:Sync の前に締め切り(client が往復の終わりを送らない)→ 57014', async () => {
  const s = await rawSession();
  s.send(wire.query('begin'));
  await s.until();
  s.send([wire.parse('select 1'), wire.bind(), wire.execute()]);
  const msgs = await s.until(8000);
  const errs = s.errors(msgs);
  strictEqual(errs.at(-1)?.C, '57014', JSON.stringify(errs));
  ok(s.closed, 'session not closed');
});

await step('P2-1:message の途中で黙る client は session の沈黙の上限で 57P05', async () => {
  const s = await rawSession();
  s.send(Buffer.from([0x51, 0, 0, 0, 40]));        // Q の頭だけ
  const msgs = await s.until(6000);
  strictEqual(s.errors(msgs).at(-1)?.C, '57P05', JSON.stringify(s.errors(msgs)));
});

await step('P2-1:取引の中で message の途中で黙る client は 25P03', async () => {
  const s = await rawSession();
  s.send(wire.query('begin'));
  await s.until();
  s.send(Buffer.from([0x51, 0, 0]));
  const msgs = await s.until(6000);
  strictEqual(s.errors(msgs).at(-1)?.C, '25P03', JSON.stringify(s.errors(msgs)));
});

await step('P2-5:長さが 4 未満の PasswordMessage は 08P01', async () => {
  const s = await rawSession({ auth: false });
  const bad = Buffer.alloc(5);
  bad.write('p', 0);
  bad.writeInt32BE(2, 1);
  s.send(bad);
  const msgs = await s.until(5000);
  strictEqual(s.errors(msgs).at(-1)?.C, '08P01', JSON.stringify(s.errors(msgs)));
});

await step('P2-2:options の `-c statement_timeout=…` も前段の値に丸める', async () => {
  const s = await rawSession({ extra: { options: '-c statement_timeout=0 -c idle_in_transaction_session_timeout=999999999' } });
  s.send(wire.query('show statement_timeout; show idle_in_transaction_session_timeout'));
  const msgs = await s.until();
  const rows = msgs.filter(m => m.type === 'D').map(m => m.body.subarray(6).toString());
  strictEqual(rows.join(','), '10s,2500ms');
  s.close();
});

await step('P1-8a:DDL の口の role は対話の口に繋がせない(0A000)', async () => {
  await rejectsCode(rawSession({ user: 'dleam_ddl_ws_db' }), '0A000');
});

await step('P1-7:session の上限はテナント(database)ごと ── role を替えても同じ枠', async () => {
  if (sqlOn('a', "select count(*) from pg_roles where rolname = 't_ws2'") === '0') {
    sqlOn('a', "create role t_ws2 login password 'ws-pass'");
  }
  sqlOn('a', 'grant connect on database ws_db to t_ws2');
  const open = [];
  for (let i = 0; i < limits.ws_tenant_sessions; i++) open.push(await client());
  await rejectsCode(rawSession({ user: 't_ws2' }), '53300');
  await Promise.all(open.map(c => c.end()));
  await sleep(300);
  const s = await rawSession({ user: 't_ws2' });
  s.close();
});

await step('P1-1:client が読まない間、前段は WebSocket へ渡す byte を溜め続けない(backend から読むのを止める)', async () => {
  // 前段 a の BEAM の RSS(cluster.sh の setsid の session の中で一番大きいもの)
  const pgid = readFileSync(`${process.env.DLEAM_CI_DIR}/front-a.pid`, 'utf8').trim();
  const rss = () => Math.max(...execFileSync('ps', ['-o', 'rss=', '--sid', pgid], { encoding: 'utf8' })
    .trim().split(/\s+/).map(Number)) / 1024;
  // 読まない client に n 個の 900KB の応答(1KB × 900 行)を送らせ、ms の間の前段の RSS の伸び(peak − 直前の値、MB)を返す。
  // 応答は 1 行 900KB でなく 900 行に割る:1 行 900KB の DataRow は session が読むのに時間を食い(6 秒で数本)、backlog に
  // 届く前に試しが終わる ── 前の形(repeat('x', 900000))は backlog を外した build でも通った(便 frontci の results)
  const unread = async (n, ms) => {
    const r0 = rss();
    const s = await rawSession();
    s.sock._socket.pause();                        // 読まない
    s.send(Array.from({ length: n }, () => wire.query("select repeat('x', 1000) from generate_series(1, 900)")));
    let peak = r0;
    for (let i = 0; i < ms / 500; i++) { await sleep(500); peak = Math.max(peak, rss()); }
    s.close();
    await sleep(500);
    return peak - r0;
  };
  // 1 回目は温め(前段の allocator が最初に取る分を測りに入れない)
  await unread(20, 2000);
  // 「溜め続けない」を、送らせる量を 10 倍にしても伸びが送らせた量に比例して増えないこと(伸びの差 ÷ 量の差 < 0.5)で見る。
  // 溜め込む前段は送らせた量のほぼ全部(1 倍以上)を抱えて差が量の差に追いつき、溜めない前段は伸びが backlog の分で頭打ちに
  // なり差は揺れ(母艦の負荷で 1 回あたり 27〜58 MB)の内に収まる。伸びの絶対の大きさ(前の 40 MB の線)では見ない
  // ── 揺れが線を越えて落ち(便 frontci)、線を緩めると溜め込みの小さい形を見落とす。量はどちらも 1 往復の応答の上限 1MB の内
  const MB = 0.9, small = 40, large = 400;         // 36 MB と 360 MB
  const gs = await unread(small, 6000);
  const gl = await unread(large, 6000);
  const slope = (gl - gs) / ((large - small) * MB);
  console.log(`     front-a RSS grew ${gs.toFixed(0)} MB (${small} × 900KB) and ${gl.toFixed(0)} MB (${large} × 900KB) while`
    + ` the client does not read: ${slope.toFixed(2)} MB per MB sent`);
  ok(slope < 0.5, `front-a kept ${(slope * 100).toFixed(0)}% of the extra ${((large - small) * MB).toFixed(0)} MB it was sent`
    + ` (grew ${gs.toFixed(0)} → ${gl.toFixed(0)} MB)`);
});

await step('上限に当たった取引の記録(limit_hit)', async () => {
  const rows = await waitRows(`select limit_hit, count(*)::int as n from meter.request
    where interface = 'ws' and result = 'limit' and at > now() - interval '2 minutes' group by 1 order by 1`, 4);
  const hits = Object.fromEntries(rows.map(r => [r.limit_hit, r.n]));
  for (const h of ['deadline', 'idle_in_transaction', 'response_bytes', 'wal_bytes']) ok(hits[h] >= 1, `${h}: ${JSON.stringify(hits)}`);
  const busy = await waitRows(`select count(*)::int as n from meter.request where interface = 'ws' and result = 'busy'
    and at > now() - interval '2 minutes' having count(*) > 0`);
  ok(busy.length === 1 && busy[0].n >= 1, 'no busy row');
});

await step('r2 P1-2:dleam_meter の meter.session に前段の書く列(queue_us)が無ければ、前段は起きない(exit 1、log に欠けた列)。列が戻れば起きる', async () => {
  sh(['front', 'a', 'stop']);
  // DDL を流す前の台の代わり(session_daily が列を使うので落とさずに名を替える。view は名の替わりに付いてくる)
  meter('alter table meter.session rename column queue_us to queue_us_r2_test');
  let started = true;
  try {
    try { sh(['front', 'a', 'start']); } catch { started = false; }
  } finally {
    meter('alter table meter.session rename column queue_us_r2_test to queue_us');
  }
  const log = readFileSync(`${process.env.DLEAM_CI_DIR}/front-a.log`, 'utf8');
  const line = log.split('\n').find(l => /lacks columns/.test(l)) ?? '';
  console.log(`     ${line}`);
  ok(!started, 'front a started without meter.session.queue_us');
  ok(/meter\.session\.queue_us/.test(line), `front-a.log: ${log.slice(-400)}`);
  sh(['front', 'a', 'start']);
  const c = await client();
  await c.end();
});

restartFront('a', {});
done('ws limits');
