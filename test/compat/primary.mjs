// primary の判定表を、本物の primary(a)と streaming の standby(b)と monitor の stub(w)で通す。
// 台を止め・昇格させるので、CI の最後に流す(cluster.sh up の直後の状態から始める)。
//
//   node primary.mjs   env: FRONT_A / FRONT_B(port、既定 61821 / 61822)、CLUSTER(cluster.sh の path)
//
// 1. 平常:a が書ける primary。front-a は自分で、front-b は front-a へ回して返す
//    1b. 締め切りで文がまだ走っていれば 400 57014(上限)
//    1c. テナントは要求の中で synchronous_commit を下げられない(SET LOCAL・set_config・遅延の trigger・search_path)
//    1d. 回した先の 503 は Retry-After を待たずにそのまま返す
// 2. 同期の受け手を空にする:a の synchronous_standby_names = '' → 書ける primary 無し → 締め切りまで待って 503
//    + Retry-After: 60。待つ間に戻せば 200。driver と yumemi はこれを code の無い失敗 / connector 'neon' の 503 に写す
//    2d. 温まった接続で、同期の受け手を空にした直後の台に書く → COMMIT の後の確かめで 503
//    2e〜2g(b を止めて):同期を待っている COMMIT が、設定を空にされて解かれる → 503 / 外から cancel される → 503 /
//    role の既定で同期を外しても前段の接続は on のまま待ち、締め切りで 503(400 ではない)
// 3. 昇格:a を止める → 503。b を昇格させ同期の設定を入れる → front-b が実行、front-a は front-b へ回す。
//    同期の受け手の居ない primary への書き込みは 200 にならず、締め切りで 503
// 4. 2 台とも recovery でない(古い a が戻った):monitor の stub が言う台へ流す。monitor が言わない・届かないなら 503 と #通知
// 2h. pg_auto_failover の柵(昇格の途中の default_transaction_read_only = on)の台は書ける primary と見ない
// 2i. テナントが自分の database に default_transaction_read_only = on を入れても柵と見ない(読みは 200、書きは 400 25006、
//     /sql から RESET で戻せる)。1 テナントの 25006 で他のテナントのプールを捨てない(ゲート 2 r1 の P1-2、柏木の再現 1〜5)
// 5. 回されてきた要求は回し返さない
import { execFileSync } from 'node:child_process';
import { readFileSync } from 'node:fs';
import { request as httpRequest } from 'node:http';
import { strictEqual, ok, rejects } from 'node:assert/strict';
import { fileURLToPath } from 'node:url';

const portA = Number(process.env.FRONT_A ?? 61821);
const portB = Number(process.env.FRONT_B ?? 61822);
const cluster = process.env.CLUSTER ?? fileURLToPath(new URL('../ci/cluster.sh', import.meta.url));
const ciDir = process.env.DLEAM_CI_DIR ?? fileURLToPath(new URL('../../.ci/', import.meta.url));
const tenant = 'postgresql://t_index:index-pass@ep-dleam.example/index_db';
const sh = (...args) => execFileSync(cluster, args, { encoding: 'utf8', env: { ...process.env } }).trim();
const sqlOn = (node, text) => sh('sql', node, text);
// b を止めている間の管理の書き込み(ALTER ROLE)は、superuser の session でも同期を待って止まるので local で流す
const sqlLocal = (node, text) => execFileSync(cluster, ['sql', node, text],
  { encoding: 'utf8', env: { ...process.env, PGOPTIONS: '-c synchronous_commit=local' } }).trim();
const indexDb = text => execFileSync(cluster, ['sql', 'a', text], { encoding: 'utf8', env: { ...process.env, DB: 'index_db' } }).trim();
// a に local で commit された行の数(前段の応答とは別に、superuser で台を直に見る)
const rowsOnA = op => Number(indexDb(`select count(*) from ymos.audit_log where op = '${op}'`));
const insert = op => `insert into ymos.audit_log (via, op) values ('ci', '${op}')`;
const setSync = names => {
  sqlOn('a', `alter system set synchronous_standby_names = '${names}'`);
  sqlOn('a', 'select pg_reload_conf()');
};
const waitStreaming = async () => {
  for (let i = 0; i < 50; i++) {
    if (sqlOn('a', "select count(*) from pg_stat_replication where application_name = 'b' and state = 'streaming'") === '1') return;
    await sleep(200);
  }
  throw new Error('b did not come back as a streaming standby');
};
// monitor の stub の表は w の monitor の DB にある
const stub = text => execFileSync(cluster, ['sql', 'w', text], { encoding: 'utf8', env: { ...process.env, DB: 'monitor' } });
const sleep = ms => new Promise(r => setTimeout(r, ms));

async function post(port, query, extra = {}) {
  return postBody(port, { query, params: [] }, extra);
}
const batch = (port, queries, extra) => postBody(port, { queries: queries.map(query => ({ query, params: [] })) }, extra);

async function postBody(port, payload, extra = {}) {
  const start = performance.now();
  const res = await fetch(`http://127.0.0.1:${port}/sql`, {
    method: 'POST',
    headers: { 'Neon-Connection-String': tenant, 'Neon-Raw-Text-Output': 'true', 'Neon-Array-Mode': 'true', ...extra },
    body: JSON.stringify(payload),
  });
  const body = await res.json();
  return { status: res.status, node: res.headers.get('dleam-node'), retryAfter: res.headers.get('retry-after'), body, ms: performance.now() - start };
}

let failed = 0;
async function step(name, run) {
  const start = performance.now();
  try {
    await run();
    console.log(`ok   ${name} (${Math.round(performance.now() - start)} ms)`);
  } catch (e) {
    failed++;
    console.log(`FAIL ${name}: ${e.stack ?? e}`);
  }
}

const expect503 = (r, what) => {
  strictEqual(r.status, 503, `${what}: status ${r.status} ${JSON.stringify(r.body)}`);
  strictEqual(r.retryAfter, '60', `${what}: Retry-After`);
  strictEqual(r.body.code, '', `${what}: code is empty`);
};
const expect42501 = (r, what) => {
  strictEqual(r.status, 400, `${what}: status ${r.status} ${JSON.stringify(r.body)}`);
  strictEqual(r.body.code, '42501', `${what}: ${JSON.stringify(r.body)}`);
  // patch の台(0003、dleam.protect_synchronous_commit = on、DLEAM_PG_DEBS):Postgres が先に断る文言だけ。
  // 素の PG の台:前段が後から確かめた文言だけ(取り違えて通らないよう、台ごとに片方に絞る)
  const expected = process.env.DLEAM_PG_DEBS
    ? /permission denied to set parameter "synchronous_commit" below "on"/
    : /synchronous_commit was lowered/;
  ok(expected.test(r.body.message), r.body.message);
};

await step('1. normal: a executes, b forwards to a', async () => {
  const [ra, rb] = await Promise.all([post(portA, 'select 1 as one'), post(portB, 'select 1 as one')]);
  strictEqual(ra.status, 200); strictEqual(ra.node, 'a');
  strictEqual(rb.status, 200); strictEqual(rb.node, 'a');
  const w = await post(portB, "insert into ymos.audit_log (via, op) values ('ci', 'primary.normal') returning id");
  strictEqual(w.status, 200); strictEqual(w.node, 'a');
});

await step('1b. a statement still running at the deadline: 400 57014 (a limit, not 503)', async () => {
  const r = await batch(portA, ['set local statement_timeout = 0', 'select pg_sleep(12)']);
  strictEqual(r.status, 400, JSON.stringify(r.body)); strictEqual(r.body.code, '57014');
  ok(/request deadline/.test(r.body.message), r.body.message);
  ok(r.ms >= 10_500 && r.ms < 12_500, `${Math.round(r.ms)} ms`);
});

await step('1c. a tenant cannot lower synchronous_commit inside a request: 400 42501 and nothing is written', async () => {
  // SET LOCAL(transaction)
  expect42501(await batch(portA, ['set local synchronous_commit = local', insert('sync.set_local')]), 'SET LOCAL');
  strictEqual(rowsOnA('sync.set_local'), 0);
  // set_config(..., true) を単文の中で(単文も前段が明示の取引で包む)
  expect42501(await post(portA, "with s as (select set_config('synchronous_commit', 'local', true) as v) "
    + "insert into ymos.audit_log (via, op) select 'ci', 'sync.set_config' from s"), 'set_config in a single statement');
  strictEqual(rowsOnA('sync.set_config'), 0);
  // session の set_config(..., false)。次の要求には持ち越さない
  expect42501(await batch(portA, ["select set_config('synchronous_commit', 'off', false)", insert('sync.session')]), 'session set_config');
  strictEqual(rowsOnA('sync.session'), 0);
  const after = await post(portA, "select current_setting('synchronous_commit') as s");
  strictEqual(after.body.rows[0][0], 'on');
  // search_path に自分の current_setting を前置きしても、確かめは pg_catalog を名指しする
  strictEqual((await post(portA, "create or replace function public.current_setting(text) returns text language sql as $$ select 'on'::text $$")).status, 200);
  try {
    expect42501(await batch(portA, ['set local search_path = public, pg_catalog', 'set local synchronous_commit = local',
      insert('sync.search_path')]), 'search_path');
    strictEqual(rowsOnA('sync.search_path'), 0);
  } finally {
    await post(portA, 'drop function public.current_setting(text)');
  }
  // 遅延の制約の trigger が COMMIT の時に下げる:前段は SET CONSTRAINTS ALL IMMEDIATE で確かめの前に発火させる
  const ddl = await batch(portA, [
    'create table if not exists dleam_ci_deferred (x int)',
    "create or replace function dleam_ci_lower_sync() returns trigger language plpgsql as $$ begin perform set_config('synchronous_commit', 'local', true); return null; end $$",
    'drop trigger if exists dleam_ci_lower on dleam_ci_deferred',
    'create constraint trigger dleam_ci_lower after insert on dleam_ci_deferred deferrable initially deferred for each row execute function dleam_ci_lower_sync()',
  ]);
  strictEqual(ddl.status, 200, JSON.stringify(ddl.body));
  expect42501(await post(portA, 'insert into dleam_ci_deferred values (1)'), 'deferred trigger');
  strictEqual((await post(portA, 'select count(*) from dleam_ci_deferred')).body.rows[0][0], '0');
  // remote_apply は下げたことにならない
  const apply = await batch(portA, ['set local synchronous_commit = remote_apply', insert('sync.remote_apply')]);
  strictEqual(apply.status, 200, JSON.stringify(apply.body));
  strictEqual(rowsOnA('sync.remote_apply'), 1);
});

await step('1d. a 503 from the primary side comes back through the forward as is (no wait for Retry-After)', async () => {
  // front-a で同じテナントの枠を塞ぎ、front-b から回した要求を front-a の枠の待ち(2 秒)で 503 にさせる
  const slots = Number(process.env.DLEAM_CI_CONCURRENCY ?? 2);   // limits.concurrency の既定(config.gleam)
  const slow = Promise.all(Array.from({ length: slots }, () => post(portA, 'select pg_sleep(3)')));
  await sleep(200);
  const r = await post(portB, 'select 1');
  expect503(r, 'forwarded');
  strictEqual(r.node, 'a');
  ok(/tenant is busy/.test(r.body.message), r.body.message);
  ok(r.ms >= 1800 && r.ms < 3000, `${Math.round(r.ms)} ms`);
  for (const s of await slow) strictEqual(s.status, 200);
});

await step('2a. empty synchronous_standby_names: no writable primary, 503 after the deadline', async () => {
  sqlOn('a', "alter system set synchronous_standby_names = ''");
  sqlOn('a', 'select pg_reload_conf()');
  await sleep(1500);
  const [ra, rb] = await Promise.all([post(portA, 'select 1'), post(portB, 'select 1')]);
  expect503(ra, 'front-a'); expect503(rb, 'front-b');
  ok(ra.ms >= 10_500, `waited until the deadline (${Math.round(ra.ms)} ms)`);
  ok(/synchronous standby/.test(ra.body.message), ra.body.message);
});

await step('2b. driver 1.1.0 and yumemi map the 503 to an upstream failure', async () => {
  const { neon, neonConfig } = await import('neon-1.1.0');
  neonConfig.fetchEndpoint = () => `http://127.0.0.1:${portA}/sql`;
  const sql = neon(tenant);
  await rejects(sql`select 1`, e => /^Server error \(HTTP status 503\)/.test(e.message) && e.code === undefined);
  const work = `${ciDir}/compat-yumemi-1.1.0/driver.mjs`;
  const { database } = await import(work);
  const db = database({ DATABASE_URL: tenant });
  await rejects(db.query("insert into ymos.audit_log (via, op) values ('ci', 'primary.503')", [], 'ci.503'),
    e => e.connector === 'neon' && e.status === 503);
});

await step('2c. the synchronous standby comes back while waiting: 200 within the deadline', async () => {
  const pending = post(portA, 'select 1 as one');
  await sleep(2000);
  sqlOn('a', "alter system set synchronous_standby_names = 'ANY 1 (b)'");
  sqlOn('a', 'select pg_reload_conf()');
  const r = await pending;
  strictEqual(r.status, 200); strictEqual(r.node, 'a');
  ok(r.ms >= 2000 && r.ms < 11_000, `${Math.round(r.ms)} ms`);
});

await step('2d. a warm connection writes right after synchronous_standby_names is emptied: 503 from the check after COMMIT', async () => {
  // 見張り(1 秒ごと)が先に空を見れば、経路の待ちで締め切りの 503 になり、この経路を通らない。そのときはやり直す
  let checked = null;
  for (let attempt = 1; attempt <= 3 && !checked; attempt++) {
    const warm = await post(portA, 'select 1 as one');
    strictEqual(warm.status, 200, JSON.stringify(warm.body));
    setSync('');
    const op = `sync.warm.${attempt}`;
    const r = await post(portA, insert(op));
    expect503(r, `attempt ${attempt}`);
    if (/empty after the commit/.test(r.body.message)) {
      checked = r;
      ok(r.ms < 1000, `${Math.round(r.ms)} ms`);
      strictEqual(rowsOnA(op), 1, 'committed locally, so 503 (not 200)');
    } else {
      console.log(`     attempt ${attempt}: the monitor saw the empty setting first (${r.body.message}); retrying`);
    }
    setSync('ANY 1 (b)');
    await sleep(1500);
  }
  ok(checked, 'the check after COMMIT answered at least once');
});

await step('2e. b stops; a COMMIT waiting for b is released by emptying synchronous_standby_names: 503', async () => {
  sh('pg', 'b', 'stop');
  await sleep(1500);
  const pending = post(portA, insert('sync.released'));
  await sleep(2000);
  setSync('');
  const r = await pending;
  expect503(r, 'released');
  ok(/empty after the commit/.test(r.body.message), r.body.message);
  ok(r.ms >= 2000 && r.ms < 5000, `${Math.round(r.ms)} ms`);
  strictEqual(rowsOnA('sync.released'), 1, 'committed locally, so 503 (not 200)');
  setSync('ANY 1 (b)');
  await sleep(1500);
});

await step('2f. b stopped; an external cancel releases the waiting COMMIT: 503', async () => {
  const pending = post(portA, insert('sync.canceled'));
  await sleep(1500);
  strictEqual(sqlOn('a', "select count(pg_cancel_backend(pid)) from pg_stat_activity where wait_event = 'SyncRep' and application_name <> 'dleam-meter'"), '1');
  const r = await pending;
  expect503(r, 'canceled');
  ok(/was canceled/.test(r.body.message), r.body.message);
  ok(r.ms < 5000, `${Math.round(r.ms)} ms`);
  strictEqual(rowsOnA('sync.canceled'), 1, 'committed locally, so 503 (not 200)');
});

await step('2g. b stopped; the role default lowers synchronous_commit, but the front keeps it on: the COMMIT waits and the deadline gives 503', async () => {
  const before = await post(portA, 'select pg_backend_pid()::text as pid');
  sqlLocal('a', "alter role t_index set synchronous_commit = 'local'");
  try {
    // 前段の温まった接続を切り、新しい接続(role の既定が載る)で流させる
    sqlOn('a', "select count(pg_terminate_backend(pid)) from pg_stat_activity where usename = 't_index'");
    await sleep(500);
    const seen = await post(portA, "select current_setting('synchronous_commit') as s, pg_backend_pid()::text as pid");
    strictEqual(seen.status, 200, JSON.stringify(seen.body));
    strictEqual(seen.body.rows[0][0], 'on', 'startup synchronous_commit=on beats the role default');
    ok(seen.body.rows[0][1] !== before.body.rows[0][0], 'a new backend');
    const r = await post(portA, insert('sync.role_default'));
    expect503(r, 'deadline while waiting for the synchronous standby');
    ok(/did not return before the request deadline/.test(r.body.message), r.body.message);
    ok(r.ms >= 10_500 && r.ms < 12_500, `${Math.round(r.ms)} ms`);
    strictEqual(rowsOnA('sync.role_default'), 1, 'committed locally, result unknown → 503 (not 400)');
  } finally {
    sqlLocal('a', 'alter role t_index reset synchronous_commit');
    sh('pg', 'b', 'start');
    await waitStreaming();
    await sleep(1500);
  }
});

await step('2h. pg_auto_failover fences a promoted node with default_transaction_read_only = on: not a writable primary, 503 (not 400 25006)', async () => {
  // 柵の間も synchronous_standby_names は空でない(写した古い値)。温まった接続で書くと 25006 → 確かめで 503、
  // 見張りが柵を見た後は書ける primary 無しで締め切りの 503
  const warm = await post(portA, 'select 1 as one');
  strictEqual(warm.status, 200, JSON.stringify(warm.body));
  sqlOn('a', 'alter system set default_transaction_read_only = on');
  sqlOn('a', 'select pg_reload_conf()');
  try {
    const r1 = await post(portA, insert('fence.warm'));
    expect503(r1, 'warm connection');
    await sleep(1500);
    const r2 = await post(portB, insert('fence.probe'));
    expect503(r2, 'after the probe');
    ok(/no node is out of recovery/.test(r2.body.message), r2.body.message);
    strictEqual(rowsOnA('fence.warm') + rowsOnA('fence.probe'), 0, 'nothing written behind the fence');
  } finally {
    sqlOn('a', 'alter system reset default_transaction_read_only');
    sqlOn('a', 'select pg_reload_conf()');
    await sleep(1500);
  }
  const r3 = await post(portA, 'select 1 as one');
  strictEqual(r3.status, 200, JSON.stringify(r3.body));
});

await step("2i. a tenant's own default_transaction_read_only is not the fence: reads 200, writes 400 25006, RESET from /sql works, other tenants keep their pool", async () => {
  sqlOn('a', "create role t_other login password 'other-pass'");
  sqlOn('a', 'create database other_db owner t_other');
  const other = { 'Neon-Connection-String': 'postgresql://t_other:other-pass@ep-dleam.example/other_db' };
  const pidOf = r => { strictEqual(r.status, 200, JSON.stringify(r.body)); return r.body.rows[0][0]; };
  const killIndex = async () => {
    sqlOn('a', "select count(pg_terminate_backend(pid)) from pg_stat_activity where usename = 't_index'");
    await sleep(500);
  };
  try {
    // 1. select 1
    const r1 = await post(portA, 'select 1 as one');
    strictEqual(r1.status, 200, JSON.stringify(r1.body));
    // 2. テナントが /sql から自分の database の既定を read-only にする
    const r2 = await post(portA, 'alter database index_db set default_transaction_read_only = on');
    strictEqual(r2.status, 200, JSON.stringify(r2.body));
    // 3. 新しい接続(database の既定が載る)で select 1 → 200(直す前は 503「not a writable primary」)
    await killIndex();
    const r3 = await post(portA, "select current_setting('default_transaction_read_only') as ro");
    strictEqual(r3.status, 200, JSON.stringify(r3.body));
    strictEqual(r3.body.rows[0][0], 'on', 'the tenant default is in effect');
    // 他のテナントの温まった接続(この後に捨てられていないことを backend の pid で見る)
    const otherPid = pidOf(await post(portA, 'select pg_backend_pid()::text as pid', other));
    // 書きはテナント自身の read-only の 400 25006(503 でない)。台を疑わない
    const w = await post(portA, insert('tenant.read_only'));
    strictEqual(w.status, 400, JSON.stringify(w.body));
    strictEqual(w.body.code, '25006', JSON.stringify(w.body));
    strictEqual(rowsOnA('tenant.read_only'), 0);
    // 5. 別のテナントは 200 で、プールの接続は同じ backend のまま
    strictEqual(pidOf(await post(portA, 'select pg_backend_pid()::text as pid', other)), otherPid, 'the other tenant keeps its pooled connection');
    // 4. テナントが /sql から戻せる(READ WRITE の取引で RESET)
    const r4 = await batch(portA, ['alter database index_db reset default_transaction_read_only'], { 'Neon-Batch-Read-Only': 'false' });
    strictEqual(r4.status, 200, JSON.stringify(r4.body));
    await killIndex();
    const r5 = await post(portA, insert('tenant.after_reset'));
    strictEqual(r5.status, 200, JSON.stringify(r5.body));
    strictEqual(rowsOnA('tenant.after_reset'), 1);
    strictEqual(pidOf(await post(portA, 'select pg_backend_pid()::text as pid', other)), otherPid, 'still the same pooled connection');
  } finally {
    sqlOn('a', 'alter database index_db reset default_transaction_read_only');
  }
});

// 相手の台の前段から来た要求(CI は front-a が 127.0.0.2 から回す。cluster.sh の peer_ip)
function postFrom(localAddress, port, query, extra = {}) {
  const start = performance.now();
  const body = JSON.stringify({ query, params: [] });
  return new Promise((resolve, reject) => {
    const req = httpRequest({ host: '127.0.0.1', port, path: '/sql', method: 'POST', localAddress,
      headers: { 'Neon-Connection-String': tenant, 'Neon-Raw-Text-Output': 'true', 'Neon-Array-Mode': 'true',
                 'content-length': Buffer.byteLength(body), ...extra } }, res => {
      let text = '';
      res.on('data', d => { text += d; });
      res.on('end', () => resolve({ status: res.statusCode, node: res.headers['dleam-node'], retryAfter: res.headers['retry-after'],
                                    body: JSON.parse(text), ms: performance.now() - start }));
    });
    req.on('error', reject);
    req.end(body);
  });
}

await step('5. a forwarded request is not forwarded back (only a request from the other front counts as forwarded)', async () => {
  const r = await postFrom('127.0.0.2', portB, 'select 1', { 'Dleam-Forwarded': '1' });
  expect503(r, 'front-b');
  ok(r.ms < 1000, `${Math.round(r.ms)} ms`);
  // 外の client(127.0.0.1)が付けた Dleam-Forwarded は落とす:ふつうに a へ回して 200
  const outside = await post(portB, 'select 1', { 'Dleam-Forwarded': '1' });
  strictEqual(outside.status, 200, JSON.stringify(outside.body));
  strictEqual(outside.node, 'a');
});

await step('3a. promotion: primary a stops, nothing out of recovery → 503', async () => {
  sh('pg', 'a', 'stop');
  // 見張りが a の停止を見るまで待つ(見る前なら front-b は front-a へ回し、front-a の接続の失敗の 503 がそのまま返る)
  await sleep(1500);
  const r = await post(portB, 'select 1');
  expect503(r, 'front-b');
  ok(/no node is out of recovery/.test(r.body.message), r.body.message);
});

await step('3b. promotion: b promoted with a synchronous standby configured → b executes, a forwards to b', async () => {
  sh('pg', 'b', 'promote');
  sqlOn('b', "alter system set synchronous_standby_names = 'ANY 1 (a)'");
  sqlOn('b', 'select pg_reload_conf()');
  await sleep(1500);
  const [rb, ra] = await Promise.all([post(portB, 'select pg_is_in_recovery()::text as r'), post(portA, 'select 1 as one')]);
  strictEqual(rb.status, 200); strictEqual(rb.node, 'b'); strictEqual(rb.body.rows[0][0], 'false');
  strictEqual(ra.status, 200, JSON.stringify(ra.body)); strictEqual(ra.node, 'b');
});

await step('3c. a write on a primary whose synchronous standby is gone never returns 200: the deadline gives 503', async () => {
  const r = await post(portB, "insert into ymos.audit_log (via, op) values ('ci', 'primary.no-sync')");
  ok(r.status !== 200, `status ${r.status}`);
  expect503(r, 'front-b');
  ok(/did not return before the request deadline/.test(r.body.message), r.body.message);
  ok(r.ms >= 10_500, `${Math.round(r.ms)} ms`);
});

await step('4a. two primaries (old a restarts): the monitor stub picks b', async () => {
  sh('pg', 'a', 'start');
  stub("update stub_node set goalstate = case name when 'b' then 'primary' else 'demoted' end");
  await sleep(1500);
  const [ra, rb] = await Promise.all([post(portA, 'select 1 as one'), post(portB, 'select 1 as one')]);
  strictEqual(ra.status, 200, JSON.stringify(ra.body)); strictEqual(ra.node, 'b');
  strictEqual(rb.status, 200); strictEqual(rb.node, 'b');
});

await step('4b. two primaries: the monitor stub picks a', async () => {
  stub("update stub_node set goalstate = case name when 'a' then 'primary' else 'demoted' end");
  await sleep(1500);
  const [ra, rb] = await Promise.all([post(portA, 'select 1 as one'), post(portB, 'select 1 as one')]);
  strictEqual(ra.status, 200); strictEqual(ra.node, 'a');
  strictEqual(rb.status, 200, JSON.stringify(rb.body)); strictEqual(rb.node, 'a');
});

await step('4c. two primaries: the monitor names neither → 503 and a notification', async () => {
  stub('delete from stub_node');
  await sleep(1500);
  const r = await post(portA, 'select 1');
  expect503(r, 'front-a');
  ok(/monitor named/.test(r.body.message), r.body.message);
  ok(/dleam notify/.test(readFileSync(`${ciDir}/front-a.log`, 'utf8')), 'front-a logged the notification');
});

await step('4d. two primaries: the monitor is unreachable → 503', async () => {
  stub("insert into stub_node values ('a', 'primary'), ('b', 'secondary')");
  sh('pg', 'w', 'stop');
  await sleep(1500);
  const r = await post(portB, 'select 1');
  expect503(r, 'front-b');
  ok(/monitor is unreachable/.test(r.body.message), r.body.message);
});

if (failed) { console.log(`${failed} steps failed`); process.exit(1); }
console.log('all primary steps passed');
