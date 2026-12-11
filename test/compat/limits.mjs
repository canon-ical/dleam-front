// 上限と計量の記録(dleam_meter)を、本物の primary(a)と前段で通す。cluster.sh up の直後の状態から始め、
// front-a を設定を変えて何度か起こし直す(最後に既定に戻す)。台は壊さない。
//
//   node limits.mjs   env: FRONT_A / FRONT_B(port、既定 61821 / 61822)、CLUSTER(cluster.sh の path)
//
// 1. 記録の形:1 要求 = meter.request の 1 行、文 = meter.statement の 1 行。要求の id で束ねる。応答の dleam-request-id と一致。
//    4KB 単位の数、DataRow と JSON の byte、backend の CPU が実行の時間と同じ桁
// 2. 上限(締め切り 3 秒・statement_timeout 2 秒・応答 1MB・要求 100KB・heap 16MB・temp_file_limit 4MB)に当たると
//    400 になり、記録は result = limit と limit_hit の種類を残す。応答の上限は backend も止まる
// 3. 同時実行:枠を待たされたが通った要求(waited)と、待ちきれず断った要求(503、busy)は、上限に当たった(400)と別の印
// 4. 回された要求は id 1 つに 1 行:回した台が client_* を、回された台が実行の列を書く。転送が締め切りに当たっても
//    client が受けた 503(client_status)と、回された台の実行の結果(http_status・result)の両方が残る。
//    外の client が付けた転送の header(id・回した台)は受けない
// 5. 認証の前に断った要求は、1 周期に 50 件までしか記録しない(超えた分は meter.gap)
// 6. 記録の書き込みが止まっても要求は通り、メモリの上限を超えた分は meter.gap に件数を残す。戻れば溜めた分が重ならずに入る
// 2d2・2d3. client の書いた Content-Length は記録に入らない。Postgres が受けない行は、その行だけ捨てて後ろを詰まらせない
// 8. 前段の終了(SIGTERM)で溜めた記録を書き切る。書けなければ件数を残し、次に起きた前段が meter.gap に書く
import { execFileSync } from 'node:child_process';
import { connect } from 'node:net';
import { strictEqual, ok } from 'node:assert/strict';
import { fileURLToPath } from 'node:url';

const portA = Number(process.env.FRONT_A ?? 61821);
const portB = Number(process.env.FRONT_B ?? 61822);
const cluster = process.env.CLUSTER ?? fileURLToPath(new URL('../ci/cluster.sh', import.meta.url));
const run = (env, ...args) => execFileSync(cluster, args, { encoding: 'utf8', env: { ...process.env, ...env } }).trim();
const sh = (...args) => run({}, ...args);
const sql = (db, text) => run({ DB: db }, 'sql', 'a', text);
const sleep = ms => new Promise(r => setTimeout(r, ms));
const conn = (role, pass, db) => `postgresql://${role}:${pass}@ep-dleam.example/${db}`;

async function post(port, tenant, payload, extra = {}) {
  const start = performance.now();
  const res = await fetch(`http://127.0.0.1:${port}/sql`, {
    method: 'POST',
    headers: { connection: 'close', 'Neon-Connection-String': tenant, 'Neon-Raw-Text-Output': 'true', 'Neon-Array-Mode': 'true', ...extra },
    body: typeof payload === 'string' ? payload : JSON.stringify(payload),
  });
  const text = await res.text();
  let body; try { body = JSON.parse(text); } catch { body = text; }
  return { status: res.status, id: res.headers.get('dleam-request-id'), node: res.headers.get('dleam-node'), body, ms: performance.now() - start };
}
const q = (port, tenant, query, params = []) => post(port, tenant, { query, params });

// meter.request の 1 行を待つ(書き手は 300ms ごとに書く)
async function request(id, columns = '*') {
  for (let i = 0; i < 40; i++) {
    const row = sql('dleam_meter', `select row_to_json(r) from (select ${columns} from meter.request where request_id = '${id}') r`);
    if (row) return JSON.parse(row);
    await sleep(150);
  }
  throw new Error(`meter.request に ${id} が無い`);
}
// 条件が成るまで待つ(期限つき)。切れたら最後に見た値を出して落とす。成った時の値を返す
async function until(read, done, ms, what) {
  const end = performance.now() + ms;
  let last;
  for (;;) {
    last = read();
    if (done(last)) return last;
    if (performance.now() > end) throw new Error(`${what}: ${ms} ms の内に成らなかった(最後に見た値 ${JSON.stringify(last)})`);
    await sleep(200);
  }
}
const rows = text => sql('dleam_meter', `select coalesce(json_agg(r), '[]') from (${text}) r`);
const json = (_db, text) => JSON.parse(rows(text));

function restartFront(limits = {}, bufferRows, node = 'a', extraEnv = {}) {
  sh('front', node, 'stop');
  const env = { DLEAM_CI_LIMITS: JSON.stringify(limits), ...extraEnv };
  if (bufferRows) env.DLEAM_CI_METER_MAX_BUFFER = String(bufferRows);
  run(env, 'front', node, 'start');
}

// 回した要求の行:両方の台の組が揃うまで待つ
async function bothLegs(id) {
  for (let i = 0; i < 40; i++) {
    const m = await request(id);
    if (m.node && m.client_node) return m;
    await sleep(150);
  }
  return request(id);
}

// 生の HTTP/1.1(fetch は Content-Length を書き換えられない)。status と dleam-request-id を返す
function rawPost(port, head) {
  return new Promise((resolve, reject) => {
    const sock = connect(port, '127.0.0.1', () => sock.end(head));
    let buf = '';
    sock.on('data', d => { buf += d; });
    sock.on('end', () => {
      const status = Number(buf.split(' ')[1]);
      const id = (buf.match(/^dleam-request-id: *([0-9a-f]+)/mi) ?? [])[1];
      resolve({ status, id, text: buf });
    });
    sock.on('error', reject);
  });
}

let failed = 0;
async function step(name, fn) {
  const start = performance.now();
  try {
    await fn();
    console.log(`ok   ${name} (${Math.round(performance.now() - start)} ms)`);
  } catch (e) {
    failed++;
    console.log(`FAIL ${name}: ${e.stack ?? e}`);
  }
}

// ---- テナントを払い出す(role = database、temp_file_limit は role ごと)
for (const [name, extra] of [['lim', "temp_file_limit = '4MB'"], ['lim2', "temp_file_limit = '256MB'"]]) {
  sh('sql', 'a', `drop database if exists ${name}`);
  sh('sql', 'a', `drop role if exists ${name}`);
  sh('sql', 'a', `create role ${name} login password '${name}-pass'`);
  sh('sql', 'a', `create database ${name} owner ${name}`);
  sh('sql', 'a', `alter role ${name} set ${extra}`);
}
const lim = conn('lim', 'lim-pass', 'lim');
const lim2 = conn('lim2', 'lim2-pass', 'lim2');
sql('lim', 'create table big as select g, repeat(md5(g::text), 20) as pad from generate_series(1, 50000) g; grant select on big to lim');

// ---------------------------------------------------------------- 1. 記録の形
const LIMITS_1 = { deadline_ms: 3000, statement_timeout_ms: 2000, max_response_bytes: 1000000, max_request_bytes: 100000,
                   max_heap_bytes: 16777216 };
restartFront(LIMITS_1);

await step('1a. 単文 1 行:id・時間・byte・単位・backend の CPU が揃い、応答の dleam-request-id と一致する', async () => {
  // 温める(新しい接続の分を CPU から外す)
  await q(portA, lim, 'select 1');
  const r = await q(portA, lim, 'select g, repeat(\'x\', 5000) from generate_series(1, 4) g');
  strictEqual(r.status, 200);
  ok(/^[0-9a-f]{32}$/.test(r.id), `dleam-request-id: ${r.id}`);
  const m = await request(r.id);
  strictEqual(m.database, 'lim'); strictEqual(m.role, 'lim'); strictEqual(m.node, 'a');
  strictEqual(m.kind, 'single'); strictEqual(m.statements, 1); strictEqual(m.statements_done, 1);
  strictEqual(m.http_status, 200); strictEqual(m.result, 'ok'); strictEqual(m.limit_hit, null);
  strictEqual(m.rows, 4);
  ok(m.datarow_bytes > 20000 && m.datarow_bytes < 20100, `datarow_bytes ${m.datarow_bytes}`);
  ok(m.response_bytes > 20000, `response_bytes ${m.response_bytes}`);
  strictEqual(m.units, Math.max(1, Math.ceil(m.response_bytes / 4096)));
  strictEqual(m.request_bytes, JSON.stringify({ query: 'select g, repeat(\'x\', 5000) from generate_series(1, 4) g', params: [] }).length);
  strictEqual(m.new_connection, false);
  ok(m.queue_us > 0 && m.exec_us > 0 && m.total_us >= m.exec_us, JSON.stringify(m));
  ok(m.backend_cpu_ns > 0 && m.cpu_source === 'schedstat', `cpu ${m.backend_cpu_ns} ${m.cpu_source}`);
  ok(m.heap_bytes > 0);
  const s = json('dleam_meter', `select * from meter.statement where request_id = '${r.id}'`);
  strictEqual(s.length, 1);
  strictEqual(s[0].stmt_ix, 0); strictEqual(s[0].command, 'SELECT'); strictEqual(s[0].ok, true);
  strictEqual(s[0].rows, 4); strictEqual(s[0].datarow_bytes, m.datarow_bytes); strictEqual(s[0].response_bytes, m.response_bytes);
});

await step('1b. transaction:要求 1 行 + 文ごとに 1 行、文ごとの JSON の byte の和 + 包み = 要求の応答の byte', async () => {
  const r = await post(portA, lim, { queries: [
    { query: 'select generate_series(1, 3)', params: [] },
    { query: 'create temp table t(a int)', params: [] },
    { query: 'select repeat(\'y\', 9000)', params: [] }] });
  strictEqual(r.status, 200);
  const m = await request(r.id);
  strictEqual(m.kind, 'batch'); strictEqual(m.statements, 3); strictEqual(m.statements_done, 3);
  const s = json('dleam_meter', `select * from meter.statement where request_id = '${r.id}' order by stmt_ix`);
  strictEqual(s.length, 3);
  strictEqual(s[1].command, 'CREATE');
  strictEqual(s[2].units, 3);
  strictEqual(s.reduce((a, x) => a + x.response_bytes, 0) + '{"results":[]}'.length + 2, m.response_bytes);
});

await step('1c. CPU:CPU を食う文の backend_cpu_ns が exec_us と同じ桁(新しい接続では connect の分も入る)', async () => {
  const r = await q(portA, lim2, 'select sum(x) from (select generate_series(1, 4000000) x) s');
  strictEqual(r.status, 200);
  const m = await request(r.id);
  const execNs = m.exec_us * 1000;
  ok(m.backend_cpu_ns > execNs * 0.5 && m.backend_cpu_ns < execNs * 1.5, `cpu ${m.backend_cpu_ns} ns, exec ${execNs} ns`);
});

await step('1d. 素の台:テナントが dleam.backend_cpu_ns を置いても(set_config・role の既定)前段の CPU は変わらない(便 C10f。素の PG では placeholder で誰でも置ける。前段は engine = pg の台でこの列を読まない)', async () => {
  const work = 'select sum(x) from (select generate_series(1, 4000000) x) s';
  // 要求の中で 0 にする・大きくする:CPU は /proc の差のまま(exec_us と同じ桁)
  for (const v of ['0', '9999999999999']) {
    const r = await q(portA, lim2, `select set_config('dleam.backend_cpu_ns', '${v}', false), (${work}) as s`);
    strictEqual(r.status, 200, JSON.stringify(r.body));
    const m = await request(r.id);
    const execNs = m.exec_us * 1000;
    ok(m.backend_cpu_ns > execNs * 0.5 && m.backend_cpu_ns < execNs * 1.5, `set ${v}: cpu ${m.backend_cpu_ns} ns, exec ${execNs} ns`);
    strictEqual(m.cpu_source, 'schedstat');
  }
  // role の既定で小さい値にする(接続を開いた時から効く。DISCARD ALL の後も残るのでこちらが本命。0 は「計らなかった」と区別が
  // つかないので 1000 ns)。前段を起こし直して接続を新しくする
  sh('sql', 'a', `alter role lim2 set dleam.backend_cpu_ns = '1000'`);
  restartFront(LIMITS_1);
  try {
    const r = await q(portA, lim2, work);
    strictEqual(r.status, 200);
    const m = await request(r.id);
    const execNs = m.exec_us * 1000;
    ok(m.backend_cpu_ns > execNs * 0.5 && m.backend_cpu_ns < execNs * 1.5, `role default: cpu ${m.backend_cpu_ns} ns, exec ${execNs} ns`);
  } finally {
    sh('sql', 'a', `alter role lim2 reset dleam.backend_cpu_ns`);
    restartFront(LIMITS_1);
  }
});

await step('1e. 核の台の形(engine = core):CPU は統計の列 dleam.backend_cpu_ns の差(新しい接続は 0 から、温まった接続は前の要求の終わりから)。CPU を食う文でも /proc の値ではない(便 C10f。素の PG の台の role の既定を核の値の代わりに置く)', async () => {
  const work = 'select sum(x) from (select generate_series(1, 4000000) x) s';
  sh('sql', 'a', `alter role lim2 set dleam.backend_cpu_ns = '5000000'`);
  restartFront(LIMITS_1, undefined, 'a', { DLEAM_CI_ENGINE: 'core' });
  try {
    const first = await q(portA, lim2, 'select 1');
    strictEqual(first.status, 200, JSON.stringify(first.body));
    const m1 = await request(first.id);
    strictEqual(m1.new_connection, true);
    strictEqual(m1.backend_cpu_ns, 5000000); strictEqual(m1.cpu_source, 'schedstat');
    // 温まった接続:起点は前の要求の終わりの値(同じ 5000000)なので 0。CPU を食う文でも列は動かない
    const second = await q(portA, lim2, work);
    strictEqual(second.status, 200);
    const m2 = await request(second.id);
    strictEqual(m2.backend_cpu_ns, m2.new_connection ? 5000000 : 0, JSON.stringify(m2));
    ok(m2.exec_us > 50000, `exec ${m2.exec_us} us`);
  } finally {
    sh('sql', 'a', `alter role lim2 reset dleam.backend_cpu_ns`);
    restartFront(LIMITS_1);
  }
});

// ---------------------------------------------------------------- 2. 上限
await step('2a. statement_timeout(2 秒)は Postgres の 57014:上限に当たった(limit_hit = statement_timeout)', async () => {
  const r = await q(portA, lim, 'select pg_sleep(30)');
  strictEqual(r.status, 400); strictEqual(r.body.code, '57014');
  ok(r.ms > 1900 && r.ms < 2900, `${r.ms} ms`);
  const m = await request(r.id);
  strictEqual(m.result, 'limit'); strictEqual(m.limit_hit, 'statement_timeout'); strictEqual(m.sqlstate, '57014');
});

await step('2b. 締め切り(3 秒)は前段が kill:limit_hit = deadline、文はまだ走っていた', async () => {
  const r = await post(portA, lim, { queries: [
    { query: 'set local statement_timeout = 0', params: [] }, { query: 'select pg_sleep(30)', params: [] }] });
  strictEqual(r.status, 400); strictEqual(r.body.code, '57014');
  ok(r.ms > 2900 && r.ms < 3900, `${r.ms} ms`);
  const m = await request(r.id);
  strictEqual(m.result, 'limit'); strictEqual(m.limit_hit, 'deadline'); strictEqual(m.statements, 2);
  // backend は cancel で止まる
  await sleep(500);
  strictEqual(sql('postgres', "select count(*) from pg_stat_activity where datname = 'lim' and state = 'active' and query like '%pg_sleep%' and pid <> pg_backend_pid()"), '0');
});

await step('2c. 応答の上限(1MB):DataRow の段で止めて 400 / 54000、backend は止まり、その接続は捨てる', async () => {
  const ok1 = await q(portA, lim, "select repeat('x', 400000)");
  strictEqual(ok1.status, 200);
  const r = await q(portA, lim, 'select pad from big');
  strictEqual(r.status, 400); strictEqual(r.body.code, '54000');
  ok(/response exceeded 1000000 bytes/.test(r.body.message), r.body.message);
  const m = await request(r.id);
  strictEqual(m.result, 'limit'); strictEqual(m.limit_hit, 'response_bytes');
  ok(m.datarow_bytes <= 1000000 + 700 && m.datarow_bytes > 900000, `datarow_bytes ${m.datarow_bytes}`);
  // 止める前に読んだ backend の CPU が残る(止めた後は backend がすぐ居なくなる)
  ok(m.backend_cpu_ns > 0, `backend_cpu_ns ${m.backend_cpu_ns}`);
  // 受けた分の途中で止めた(50,000 行 × 約 650 byte = 32MB を全部は受けていない)
  ok(m.rows < 2000, `rows ${m.rows}`);
  await sleep(1200);
  strictEqual(sql('postgres', "select count(*) from pg_stat_activity where datname = 'lim' and state = 'active' and pid <> pg_backend_pid()"), '0');
  const next = await q(portA, lim, 'select 1');
  strictEqual(next.status, 200);
  strictEqual((await request(next.id)).new_connection, true);
});

await step('2d. 要求の上限(100KB):本文を読んだ時点で 400 / 54000。認証の前なのでテナントは NULL', async () => {
  const r = await post(portA, lim, { query: 'select $1', params: ['z'.repeat(200000)] });
  strictEqual(r.status, 400); strictEqual(r.body.code, '54000');
  const m = await request(r.id);
  strictEqual(m.result, 'limit'); strictEqual(m.limit_hit, 'request_bytes'); strictEqual(m.database, null); strictEqual(m.kind, 'none');
});

await step('2d2. Content-Length に巨大な値を書いた要求(認証なし):記録は上限 + 1。後ろの要求の記録は止まらない', async () => {
  const r = await rawPost(portA, 'POST /sql HTTP/1.1\r\nhost: 127.0.0.1\r\nneon-connection-string: ' + lim +
    '\r\ncontent-length: 99999999999999999999\r\nconnection: close\r\n\r\n');
  ok(r.status === 400 || r.status === 413, r.text.slice(0, 200));
  const after = [];
  for (let i = 0; i < 5; i++) after.push((await q(portA, lim, `select ${i}`)).id);
  for (const id of after) strictEqual((await request(id)).result, 'ok');
  if (r.id) {
    const m = await request(r.id);
    strictEqual(m.request_bytes, 100001); strictEqual(m.limit_hit, 'request_bytes');
  }
  strictEqual(sql('dleam_meter', "select count(*) from meter.gap where reason like 'data_error%'"), '0');
});

await step('2d3. Postgres が受けない 1 行(CHECK に当たる):その行だけ捨てて meter.gap(data_error 23514)に数え、同じ batch の他の行は入る', async () => {
  sql('dleam_meter', 'alter table meter.request add constraint ci_poison check (request_bytes is distinct from 4242)');
  try {
    const base = JSON.stringify({ query: 'select 1 -- ', params: [] }).length;
    const poison = JSON.stringify({ query: 'select 1 -- ' + 'x'.repeat(4242 - base), params: [] });
    strictEqual(poison.length, 4242);
    await q(portA, lim, 'select 0');
    const rs = await Promise.all([
      ...Array.from({ length: 9 }, (_, i) => q(portA, lim, `select ${i} as n`)),
      post(portA, lim, poison)]);
    ok(rs.every(r => r.status === 200), rs.map(r => r.status).join());
    for (const r of rs.slice(0, 9)) strictEqual((await request(r.id)).result, 'ok');
    await sleep(1000);
    strictEqual(sql('dleam_meter', `select count(*) from meter.request where request_id = '${rs[9].id}'`), '0');
    const g = json('', "select kind, sum(lost_rows)::int as n from meter.gap where reason = 'data_error 23514' group by kind order by kind");
    strictEqual(JSON.stringify(g), JSON.stringify([{ kind: 'request', n: 1 }, { kind: 'statement', n: 1 }]));
    // 後ろの要求も入り続ける
    const next = await q(portA, lim, 'select 99');
    strictEqual((await request(next.id)).result, 'ok');
  } finally {
    sql('dleam_meter', 'alter table meter.request drop constraint ci_poison');
  }
});

await step('2e. heap の上限(16MB):行を集めるクエリのプロセスを kill して 400 / 54000、limit_hit = heap', async () => {
  restartFront({ deadline_ms: 20000, statement_timeout_ms: 15000, max_response_bytes: 134217728, max_heap_bytes: 16777216 });
  const r = await q(portA, lim2, 'select generate_series(1, 1500000)');
  strictEqual(r.status, 400); strictEqual(r.body.code, '54000');
  ok(/memory limit/.test(r.body.message), r.body.message);
  const m = await request(r.id);
  strictEqual(m.result, 'limit'); strictEqual(m.limit_hit, 'heap'); strictEqual(m.heap_bytes, 16777216);
  await sleep(500);
  strictEqual(sql('postgres', "select count(*) from pg_stat_activity where datname = 'lim2' and state = 'active' and pid <> pg_backend_pid()"), '0');
});

await step('2f. temp_file_limit(role に 4MB):53400 で止まる。limit_hit = temp_file', async () => {
  const r = await q(portA, lim, 'select g from generate_series(1, 2000000) g order by random()');
  strictEqual(r.status, 400); strictEqual(r.body.code, '53400');
  const m = await request(r.id);
  strictEqual(m.result, 'limit'); strictEqual(m.limit_hit, 'temp_file');
  // 上限が 256MB の別 role なら同じ文が通る
  const r2 = await q(portA, lim2, 'select g from generate_series(1, 2000000) g order by random() offset 1999999 limit 1');
  strictEqual(r2.status, 200);
});

await step('2g. 利用者の cancel(user request)は上限に数えない', async () => {
  const slow = q(portA, lim, 'select pg_sleep(30)');
  await sleep(500);
  sql('postgres', "select pg_cancel_backend(pid) from pg_stat_activity where datname = 'lim' and query like '%pg_sleep(30)%' and pid <> pg_backend_pid()");
  const r = await slow;
  strictEqual(r.status, 400); strictEqual(r.body.code, '57014');
  const m = await request(r.id);
  strictEqual(m.result, 'pg_error'); strictEqual(m.limit_hit, null); strictEqual(m.sqlstate, '57014');
});

// ---------------------------------------------------------------- 3. 同時実行
await step('3a. 枠 1 + 待ち 700ms:待たされて通った要求は waited、待ちきれず断った要求は 503 / busy(どちらも上限に当たった数に入れない)', async () => {
  restartFront({ concurrency: 1, queue_wait_ms: 700, deadline_ms: 5000, statement_timeout_ms: 4000 });
  await q(portA, lim2, 'select 1');
  await sleep(600);
  const hits0 = json('', "select limit_hits from meter.daily where tenant = 'lim2'")[0].limit_hits;
  const first = q(portA, lim2, 'select pg_sleep(0.5)');
  await sleep(100);
  const waited = await q(portA, lim2, 'select 2');       // 約 0.4 秒待って通る
  strictEqual(waited.status, 200);
  const mw = await request(waited.id);
  strictEqual(mw.result, 'ok'); strictEqual(mw.limit_hit, null);
  ok(mw.queue_us > 300000 && mw.queue_us < 700000, `queue_us ${mw.queue_us}`);
  await first;
  const long = q(portA, lim2, 'select pg_sleep(1.5)');
  await sleep(100);
  const busy = await q(portA, lim2, 'select 4');         // 0.7 秒待っても枠が空かない
  strictEqual(busy.status, 503);
  ok(busy.ms >= 650 && busy.ms < 1000, `${busy.ms} ms`);
  const mb = await request(busy.id);
  strictEqual(mb.result, 'busy'); strictEqual(mb.limit_hit, null); strictEqual(mb.http_status, 503);
  ok(mb.queue_us >= 650000, `queue_us ${mb.queue_us}`);
  await long;
  await sleep(600);
  const d = json('', "select * from meter.daily where tenant = 'lim2'")[0];
  ok(d.busy_rejected >= 1 && d.waited >= 1, JSON.stringify(d));
  strictEqual(d.limit_hits, hits0, JSON.stringify(d));
});

await step('3b. 枠が埋まっている間の誤った password:busy の行はテナントに結ぶが authed = false。クエリ数・単位数に入らない', async () => {
  await sleep(600);
  const before = json('', "select * from meter.daily where tenant = 'lim2'")[0];
  const long = q(portA, lim2, 'select pg_sleep(1.2)');
  await sleep(150);
  const busy = await q(portA, conn('lim2', 'wrong', 'lim2'), 'select 1');
  strictEqual(busy.status, 503);
  const mb = await request(busy.id);
  strictEqual(mb.result, 'busy'); strictEqual(mb.authed, false); strictEqual(mb.database, 'lim2');
  const held = await long;
  strictEqual((await request(held.id)).authed, true);
  await sleep(600);
  const after = json('', "select * from meter.daily where tenant = 'lim2'")[0];
  strictEqual(after.queries, before.queries + 1, `${JSON.stringify(before)} → ${JSON.stringify(after)}`);
  strictEqual(after.units_by_request, before.units_by_request + 1);
  strictEqual(after.busy_rejected, before.busy_rejected + 1);
});

// ---------------------------------------------------------------- 4. 回された要求
restartFront({});
await step('4. front-b が受けて front-a へ回した要求は id 1 つに 1 行:b が client_*、a が実行の列を書く', async () => {
  const r = await q(portB, lim2, 'select 41');
  strictEqual(r.status, 200); strictEqual(r.node, 'a');
  ok(r.id && !r.id.includes(','), `dleam-request-id ${r.id}`);
  const m = await bothLegs(r.id);
  strictEqual(m.node, 'a'); strictEqual(m.forwarded_from, 'b'); strictEqual(m.http_status, 200); strictEqual(m.result, 'ok');
  strictEqual(m.client_node, 'b'); strictEqual(m.client_status, 200); strictEqual(m.client_result, 'forwarded');
  strictEqual(m.forwarded_to, 'a'); strictEqual(m.authed, true);
  ok(m.client_total_us >= m.total_us, JSON.stringify(m));
  await sleep(800);
  strictEqual(sql('dleam_meter', `select count(*) from meter.request where request_id = '${r.id}'`), '1');
  // 回された台は応答に dleam-authed を付けるが、回した台は client へ写さない
  const raw = await fetch(`http://127.0.0.1:${portB}/sql`, { method: 'POST', headers: { 'Neon-Connection-String': lim2 },
    body: JSON.stringify({ query: 'select 1', params: [] }) });
  strictEqual(raw.headers.get('dleam-authed'), null);
});

await step('4b. 外の client が転送の header(同じ id・回した台の名)を付けても受けない:id は受けた台が作り、5 本とも別の行', async () => {
  const fixed = 'ab'.repeat(16);
  const spoofed = await Promise.all(Array.from({ length: 5 }, (_, i) => post(portA, lim2, { query: `select ${i}`, params: [] },
    { 'dleam-forwarded': '1', 'dleam-request-id': fixed, 'dleam-forwarded-from': 'b' })));
  ok(spoofed.every(r => r.status === 200));
  const ids = new Set(spoofed.map(r => r.id));
  strictEqual(ids.size, 5); ok(!ids.has(fixed));
  for (const r of spoofed) {
    const m = await request(r.id);
    strictEqual(m.forwarded_from, null); strictEqual(m.client_node, 'a'); strictEqual(m.result, 'ok');
  }
  strictEqual(sql('dleam_meter', `select count(*) from meter.request where request_id = '${fixed}'`), '0');
});

await step('4c. 回した要求の転送が締め切りに当たる(締め切り 2 秒、b へ pg_sleep(3) を 6 本):client はほぼ 503、記録は 1 本に 1 行で client_status = client が受けた status、実行した a の結果(400 / deadline と CPU、枠を待った分は 503)も残る', async () => {
  const lim = { deadline_ms: 2000, statement_timeout_ms: 5000 };
  restartFront(lim, undefined, 'a');
  restartFront(lim, undefined, 'b');
  try {
    await q(portB, lim2, 'select 1');
    const rs = await Promise.all(Array.from({ length: 6 }, () => q(portB, lim2, 'select pg_sleep(3)')));
    // b の締め切りは a より先に始まるので、ほとんどは b の転送が先に時間切れになって 503。a の kill が数 ms 差で
    // 先に返れば client は a の 400 を受ける。どちらでも、記録の client_status が client の受けた status
    const s503 = rs.filter(r => r.status === 503).length;
    ok(s503 >= 3 && rs.every(r => r.status === 503 || r.status === 400), rs.map(r => r.status).join());
    const execs = [];
    for (const r of rs) {
      const m = await bothLegs(r.id);
      strictEqual(m.client_node, 'b'); strictEqual(m.client_status, r.status); strictEqual(m.forwarded_to, 'a');
      strictEqual(m.client_result, r.status === 503 ? 'unavailable' : 'forwarded');
      if (r.status === 400) strictEqual(m.http_status, 400);
      // 実行した側(a)の結果も同じ行に残る。枠 2 つで走った 2 本は a の締め切りで kill(400 / deadline、CPU あり)、
      // 枠を待った 4 本は a が待ちの間に締め切りを過ぎて 503
      strictEqual(m.node, 'a'); strictEqual(m.forwarded_from, 'b');
      execs.push(`${m.http_status}/${m.result}/${m.limit_hit}`);
      if (m.result === 'limit') ok(m.backend_cpu_ns > 0, JSON.stringify(m));
      strictEqual(sql('dleam_meter', `select count(*) from meter.request where request_id = '${r.id}'`), '1');
    }
    execs.sort();
    const deadline = execs.filter(x => x === '400/limit/deadline').length;
    ok(deadline >= 2 && execs.every(x => x === '400/limit/deadline' || x.startsWith('503/')), execs.join());
    console.log(`     a の側: ${execs.join(', ')}`);
    const d = json('', "select forward_unavailable from meter.daily where tenant = 'lim2'")[0];
    // 集計は認証が通った分(a で走った分)だけ数える。a で枠を待ったまま締め切りを過ぎた分は認証の前
    ok(d.forward_unavailable >= deadline - (6 - s503), JSON.stringify(d));
    console.log(`     client の側: ${rs.map(r => r.status).join(', ')}`);
  } finally {
    restartFront({}, undefined, 'b');
    restartFront({});
  }
});

// ---------------------------------------------------------------- 5. 認証の前
await step('5. 誤った password の連打:記録は 1 周期に 50 件まで、超えた分は meter.gap に件数', async () => {
  const bad = conn('lim2', 'wrong', 'lim2');
  const count = () => Number(sql('dleam_meter', 'select count(*) from meter.request where database is null'));
  const before = count();
  const gap0 = Number(sql('dleam_meter', "select coalesce(sum(lost_rows), 0) from meter.gap where reason = 'unauthenticated_cap'"));
  const rs = await Promise.all(Array.from({ length: 300 }, () => q(portA, bad, 'select 1')));
  ok(rs.every(r => r.status === 400 || r.status === 503));
  await sleep(1500);
  const recorded = count() - before;
  const gap = Number(sql('dleam_meter', "select coalesce(sum(lost_rows), 0) from meter.gap where reason = 'unauthenticated_cap'")) - gap0;
  ok(recorded >= 1 && recorded <= 250, `recorded ${recorded}`);
  ok(gap > 0 && Math.abs(recorded + gap - 300) <= 5, `recorded ${recorded}, gap ${gap}`);
});

// ---------------------------------------------------------------- 6. 記録の書き込みが止まる
await step('6. 書き込みが止まっても要求は通る。メモリの上限(80 行 = 要求 40 本)を超えた分は捨てずにファイルへ退避し(便 M3)、戻れば重ならずに全部入る(meter.gap の buffer_full は増えない)', async () => {
  restartFront({}, 80);
  await q(portA, lim2, 'select 0');
  await sleep(800);
  const base = Number(sql('dleam_meter', "select count(*) from meter.request where database = 'lim2'"));
  const lost0 = Number(sql('dleam_meter', "select coalesce(sum(lost_rows), 0) from meter.gap where reason = 'buffer_full' and kind = 'request'"));
  sql('postgres', "alter role dleam_meter nologin");
  sql('postgres', "select pg_terminate_backend(pid) from pg_stat_activity where application_name = 'dleam-meter'");
  const ids = [];
  for (let i = 0; i < 60; i++) {
    const r = await q(portA, lim2, `select ${i}`);
    strictEqual(r.status, 200);
    ids.push(r.id);
  }
  await sleep(1500);
  strictEqual(Number(sql('dleam_meter', "select count(*) from meter.request where database = 'lim2'")), base);
  sql('postgres', "alter role dleam_meter login");
  // 書き手の繋ぎ直しと退避した 20 本の読み戻しが済むまで待つ(期限つきの poll。決まった秒だけ寝て 1 回見る形にしない。柏木 M3 ゲート 2 P0-1)
  const got = await until(() => Number(sql('dleam_meter', "select count(*) from meter.request where database = 'lim2'")) - base,
    n => n === 60, 30000, '戻した後に lim2 の meter.request が 60 本入る');
  const lost = Number(sql('dleam_meter', "select coalesce(sum(lost_rows), 0) from meter.gap where reason = 'buffer_full' and kind = 'request'"));
  // 上限(40 本)を超えた 20 本はファイルへ退避されて、落ちない(前は buffer_full で 20 本を捨てて数えた)
  strictEqual(got, 60); strictEqual(lost - lost0, 0);
  const kept = sql('dleam_meter', `select count(*) from meter.request where request_id in ('${ids.join("','")}')`);
  strictEqual(kept, '60');
});

await step('6b. 同期の受け手(b)が止まっても記録は途切れない(記録の書き込みは同期の受け手を待たず、SyncRep の待ちに残らない)', async () => {
  restartFront({});
  await q(portA, lim2, 'select 0');
  await sleep(800);
  sh('pg', 'b', 'stop');
  try {
    await sleep(1500);
    const r = await q(portA, lim2, 'select 61');   // 書かない取引は受け手を待たない
    strictEqual(r.status, 200);
    const m = await request(r.id);
    strictEqual(m.result, 'ok');
    strictEqual(sql('postgres', "select count(*) from pg_stat_activity where wait_event = 'SyncRep'"), '0');
  } finally {
    sh('pg', 'b', 'start');
  }
  for (let i = 0; i < 50; i++) {
    if (sql('postgres', "select count(*) from pg_stat_replication where application_name = 'b' and state = 'streaming'") === '1') return;
    await sleep(200);
  }
  throw new Error('b did not come back as a streaming standby');
});

await step('7. 集計の view:テナントごとの 1 日の数が引ける', async () => {
  const d = json('dleam_meter', 'select * from meter.daily order by tenant');
  const t = Object.fromEntries(d.map(x => [x.tenant, x]));
  ok(t.lim && t.lim2, Object.keys(t).join());
  ok(t.lim.limit_hits >= 4, JSON.stringify(t.lim));
  strictEqual(t.lim.limit_deadline >= 1 && t.lim.limit_statement_timeout >= 1 && t.lim.limit_response_bytes >= 1
    && t.lim.limit_temp_file >= 1, true, JSON.stringify(t.lim));
  ok(t.lim2.limit_heap >= 1, JSON.stringify(t.lim2));
  ok(t.lim.cpu_seconds > 0 && t.lim.units_by_request >= t.lim.queries);
});

await step('8. 前段の終了(SIGTERM):溜めた記録を書き切ってから止まる。書けなければ件数を残し、次に起きた前段が meter.gap(shutdown)に書く', async () => {
  // 周期を 60 秒にし、終了の flush でしか書かれないようにする
  const slow = { DLEAM_CI_METER_FLUSH_MS: '60000' };
  const since = sql('dleam_meter', 'select now()');
  const before = json('', "select node, kind, lost_rows, at, first_lost_at from meter.gap where reason = 'shutdown'");
  if (before.length) console.log(`     この段の前の shutdown の行: ${JSON.stringify(before)}`);
  const shutdownGap = () => json('', `select kind, sum(lost_rows)::int as n from meter.gap where reason = 'shutdown' and node = 'a'
                                      and first_lost_at >= '${since}' group by kind order by kind`);
  restartFront({}, undefined, 'a', slow);
  const ids = [];
  for (let i = 0; i < 10; i++) ids.push((await q(portA, lim2, `select ${i}`)).id);
  await sleep(500);
  const n = () => Number(sql('dleam_meter', `select count(*) from meter.request where request_id in ('${ids.join("','")}')`));
  strictEqual(n(), 0);
  sh('front', 'a', 'stop');
  strictEqual(n(), 10);
  // 書けない間に止まる:件数をファイルへ残し、次に起きた前段が書く
  run(slow, 'front', 'a', 'start');
  sql('postgres', 'alter role dleam_meter nologin');
  sql('postgres', "select pg_terminate_backend(pid) from pg_stat_activity where application_name = 'dleam-meter'");
  try {
    const lost = [];
    for (let i = 0; i < 7; i++) lost.push((await q(portA, lim2, `select ${i}`)).id);
    const t0 = performance.now();
    sh('front', 'a', 'stop');
    ok(performance.now() - t0 < 7000, `stop ${performance.now() - t0} ms`);
  } finally {
    sql('postgres', 'alter role dleam_meter login');
  }
  strictEqual(JSON.stringify(shutdownGap()), '[]');
  restartFront({});
  let g = [];
  for (let i = 0; i < 20 && g.length === 0; i++) {
    await sleep(300);
    g = shutdownGap();
  }
  strictEqual(JSON.stringify(g), JSON.stringify([{ kind: 'request', n: 7 }, { kind: 'statement', n: 7 }]));
});

restartFront({});
console.log(failed === 0 ? 'limits: all passed' : `limits: ${failed} failed`);
process.exit(failed === 0 ? 0 : 1);
