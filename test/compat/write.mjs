// 台の WAL の上限(dleam_guard、便 dleam-guard r3・r4)を、本物の primary(a)と前段で通す。cluster.sh up の後の状態から
// 始め、front-a を設定を変えて起こし直す(最後に既定に戻す)。台は壊さない。
//
//   node write.mjs   env: FRONT_A(port、既定 61821)、CLUSTER(cluster.sh の path)
//
// 記録の wal_bytes とテナントの速さの枠は、要求が出した WAL の正確な値(接続の backend の統計の前後の差、r4)。
// 1 要求の上限だけ、見張りが write_check_ms ごとに台の LSN の差(切り替えの詰め物を除く)を、その間に走っていた前段の
// 要求すべてと前段の外の process に CPU の比で配った値で切る。
// 1. 1 要求の上限:配った WAL が上限を超えると、文の実行中に cancel され 400 / 54000。取引は巻き戻り(batch の前の文も
//    残らない)、記録は limit_hit = wal_bytes と wal_bytes。上限の内の要求は通り、wal_bytes が記録に入る。
//    cancel された接続は戻さず、次の要求は通る。重い書き込みと同時に流した隣の小さい書き込みは切られない
//    (重い書き込みが前段を通さない管理の経路でも)
// 2. テナントの速さ:枠を使い切ったテナントの次の要求は 503 + Retry-After(記録は result = throttled)。他のテナントは通る。
//    Retry-After の後は通る。切られてもすぐ次を打ち続けても、出せるのは枠 + 速さ × 秒 + 枠を割った要求(2 本)が実際に出した分まで
// 3. 見張りが読めない(関数の EXECUTE を外す)間は、上限を掛けずに通す(記録の wal_bytes は要求の流れの中で読むので入る)
// 4. 台の WAL と、誰にも配らなかった分が meter.wal_sample に残る
// 5. ゲート 2 r1 の反例(r4):1 本で短い insert を順に打っても枠を抜けない(P0-1)/ 読みだけで出した FPI は読んだ
//    テナントに付く(P0-2)/ pg_switch_wal() の詰め物は走っている要求に配らない(P0-2)
import { execFileSync, execFile } from 'node:child_process';
import { promisify } from 'node:util';
import { strictEqual, ok } from 'node:assert/strict';
import { fileURLToPath } from 'node:url';

const portA = Number(process.env.FRONT_A ?? 61821);
const cluster = process.env.CLUSTER ?? fileURLToPath(new URL('../ci/cluster.sh', import.meta.url));
const run = (env, ...args) => execFileSync(cluster, args, { encoding: 'utf8', env: { ...process.env, ...env } }).trim();
const sh = (...args) => run({}, ...args);
const sql = (db, text) => run({ DB: db }, 'sql', 'a', text);
const sleep = ms => new Promise(r => setTimeout(r, ms));
const conn = (role, pass, db) => `postgresql://${role}:${pass}@ep-dleam.example/${db}`;
const MB = 1048576;

async function post(tenant, payload) {
  const start = performance.now();
  const res = await fetch(`http://127.0.0.1:${portA}/sql`, {
    method: 'POST',
    headers: { connection: 'close', 'Neon-Connection-String': tenant, 'Neon-Raw-Text-Output': 'true', 'Neon-Array-Mode': 'true' },
    body: JSON.stringify(payload),
  });
  const text = await res.text();
  let body; try { body = JSON.parse(text); } catch { body = text; }
  return { status: res.status, id: res.headers.get('dleam-request-id'), retryAfter: res.headers.get('retry-after'), body,
           ms: performance.now() - start };
}
const q = (tenant, query, params = []) => post(tenant, { query, params });

async function request(id) {
  for (let i = 0; i < 40; i++) {
    const row = sql('dleam_meter', `select row_to_json(r) from (select * from meter.request where request_id = '${id}') r`);
    if (row) return JSON.parse(row);
    await sleep(150);
  }
  throw new Error(`meter.request に ${id} が無い`);
}

function restartFront(limits = {}) {
  sh('front', 'a', 'stop');
  run({ DLEAM_CI_LIMITS: JSON.stringify(limits) }, 'front', 'a', 'start');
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

// ---- テナント 2 つ(書く側 wr、隣 wr2)
for (const name of ['wr', 'wr2']) {
  sh('sql', 'a', `drop database if exists ${name}`);
  sh('sql', 'a', `drop role if exists ${name}`);
  sh('sql', 'a', `create role ${name} login password '${name}-pass'`);
  sh('sql', 'a', `create database ${name} owner ${name}`);
  sql(name, `create table w (g int, pad text); alter table w owner to ${name}`);
}
const wr = conn('wr', 'wr-pass', 'wr');
const wr2 = conn('wr2', 'wr2-pass', 'wr2');
// 1 文で数百 MB の WAL を出す
const heavy = 'insert into w select g, repeat(md5(g::text), 6) from generate_series(1, 3000000) g';
const count = db => Number(sql(db, 'select count(*) from w'));

// ---------------------------------------------------------------- 1. 1 要求の上限
restartFront({ max_wal_bytes: 8 * MB, write_check_ms: 50, tenant_wal_bytes_per_s: 0 });

await step('1a. 上限の内の書き込みは通り、出した WAL(接続の統計の差)が記録に入る。何も書かない読みは 0', async () => {
  await q(wr, 'select 1');
  const r = await q(wr, 'insert into w values (1, $1)', ['x']);
  strictEqual(r.status, 200, JSON.stringify(r.body));
  const m = await request(r.id);
  strictEqual(m.result, 'ok');
  // 1 行の insert は見張りの読みの間に終わっても、統計で数える(r3 では 0 になった、ゲート 2 r1 の P0-1)
  ok(m.wal_bytes > 0 && m.wal_bytes < 64 * 1024, `insert 1 行の wal_bytes ${m.wal_bytes}`);
  console.log(`     1a: insert 1 行の wal_bytes ${m.wal_bytes}・write_bytes ${m.write_bytes}(1 回の読みの間に終われば NULL)`);
  const s = await q(wr, 'select 1');
  strictEqual(s.status, 200);
  const ms = await request(s.id);
  strictEqual(ms.wal_bytes, 0, `select の wal_bytes ${ms.wal_bytes}`);
  sql('wr', 'truncate w');
});

await step('1b. 上限を超えると実行中に cancel され 400 / 54000、取引は巻き戻り、記録は limit_hit = wal_bytes', async () => {
  sql('wr', 'truncate w');
  const r = await q(wr, heavy);
  strictEqual(r.status, 400, JSON.stringify(r.body));
  strictEqual(r.body.code, '54000');
  ok(/generated more than 8388608 bytes of WAL/.test(r.body.message), r.body.message);
  ok(r.ms < 5000, `${Math.round(r.ms)} ms で返った(締め切りより前)`);
  strictEqual(count('wr'), 0);
  const m = await request(r.id);
  strictEqual(m.result, 'limit'); strictEqual(m.limit_hit, 'wal_bytes'); strictEqual(m.sqlstate, '54000');
  // 記録は切った要求が実際に出した WAL(統計の差)。配った値が上限を超えた所で切るので、上限の前後になる
  ok(m.wal_bytes > 4 * MB && m.wal_bytes < 80 * MB, `wal_bytes ${m.wal_bytes}`);
  console.log(`     1b: ${Math.round(r.ms)} ms で切れた、wal_bytes ${(m.wal_bytes / MB).toFixed(1)}MB・write_bytes ${(m.write_bytes / MB).toFixed(1)}MB`);
});

await step('1c. batch:2 文目で上限に当たると 1 文目も残らない。次の要求は通る(cancel した接続は戻さない)', async () => {
  const r = await post(wr, { queries: [{ query: 'insert into w values (-1, $1)', params: ['first'] }, { query: heavy, params: [] }] });
  strictEqual(r.status, 400, JSON.stringify(r.body));
  strictEqual(count('wr'), 0);
  for (let i = 0; i < 5; i++) {
    const n = await q(wr, 'select $1::int', [String(i)]);
    strictEqual(n.status, 200, JSON.stringify(n.body));
  }
  const live = Number(sql('postgres', "select count(*) from pg_stat_activity where usename = 'wr' and state = 'active'"));
  strictEqual(live, 0);
});

await step('1d. 隣のテナントには掛からない(同時に流す)', async () => {
  const [a, b] = await Promise.all([q(wr, heavy), q(wr2, 'insert into w select g, \'y\' from generate_series(1, 1000) g')]);
  strictEqual(a.status, 400);
  strictEqual(b.status, 200, JSON.stringify(b.body));
  strictEqual(count('wr2'), 1000);
  sql('wr2', 'truncate w');
});

await step('1e. 重い書き込み(X)と同時に流した隣の小さい書き込み(Y)は切られず、記録は Y が出した分だけ', async () => {
  // X の時間は縛らない(縛るのは Y)。母艦の disk が混むと X は 40 秒を越え、既定の statement_timeout(10 秒)で
  // 57014 になって、Y の性質を見る前に落ちた(docs/front-write-ci/results.md)。締め切りは X が終わるまで待つ値に
  restartFront({ max_wal_bytes: 1024 * MB, write_check_ms: 50, tenant_wal_bytes_per_s: 0, deadline_ms: 180000, statement_timeout_ms: 175000 });
  await q(wr, 'select 1'); await q(wr2, 'select 1');
  let done = false;
  const ys = [];
  const yloop = (async () => {
    while (!done) {
      const r = await q(wr2, 'insert into w values (1, $1)', ['y']);
      ys.push(r);
      await sleep(20);
    }
  })();
  await sleep(100);
  const x = await q(wr, heavy);
  done = true;
  await yloop;
  strictEqual(x.status, 200, JSON.stringify(x.body));
  ok(ys.every(r => r.status === 200), `Y の status ${[...new Set(ys.map(r => r.status))]}`);
  const mx = await request(x.id);
  const my = [];
  for (const r of ys) my.push((await request(r.id)).wal_bytes);
  const sorted = [...my].sort((a, b) => a - b);
  const median = sorted[Math.floor(sorted.length / 2)], max = sorted[sorted.length - 1];
  const ysum = my.reduce((a, b) => a + b, 0);
  console.log(`     1e: X ${(mx.wal_bytes / MB).toFixed(1)}MB(${Math.round(x.ms)} ms)、Y ${my.length} 本:中央 ${median}・最大 ${max}・計 ${(ysum / MB).toFixed(2)}MB`);
  ok(mx.wal_bytes > 64 * MB, `X の wal_bytes ${mx.wal_bytes}`);
  ok(ysum < mx.wal_bytes / 10, `Y の計 ${ysum} / X ${mx.wal_bytes}`);
  sql('wr', 'truncate w'); sql('wr2', 'truncate w');
});

await step('1f. 前段を通さない管理の経路の重い書き込みと同時に流した小さい書き込みも、切られず記録は自分の分だけ', async () => {
  const before = Number(sql('postgres', "select pg_current_wal_insert_lsn() - '0/0'"));
  let done = false;
  const ys = [];
  const yloop = (async () => {
    while (!done) {
      ys.push(await q(wr2, 'insert into w values (1, $1)', ['y']));
      await sleep(20);
    }
  })();
  await sleep(100);
  await promisify(execFile)(cluster, ['sql', 'a', heavy], { env: { ...process.env, DB: 'wr' } });
  done = true;
  await yloop;
  const wal = Number(sql('postgres', "select pg_current_wal_insert_lsn() - '0/0'")) - before;
  ok(ys.every(r => r.status === 200), `Y の status ${[...new Set(ys.map(r => r.status))]}`);
  const my = [];
  for (const r of ys) my.push((await request(r.id)).wal_bytes);
  const sorted = [...my].sort((a, b) => a - b);
  const ysum = my.reduce((a, b) => a + b, 0);
  console.log(`     1f: 台の WAL ${(wal / MB).toFixed(1)}MB、Y ${my.length} 本:中央 ${sorted[Math.floor(sorted.length / 2)]}・最大 ${sorted.at(-1)}・計 ${(ysum / MB).toFixed(2)}MB`);
  ok(wal > 64 * MB, `台の WAL ${wal}`);
  ok(ysum < wal / 10, `Y の計 ${ysum} / 台の WAL ${wal}`);
  sql('wr', 'truncate w'); sql('wr2', 'truncate w');
});

// ---------------------------------------------------------------- 2. テナントの速さ
restartFront({ max_wal_bytes: 4 * MB, write_check_ms: 50, tenant_wal_bytes_per_s: 2 * MB, tenant_wal_burst_bytes: 4 * MB });

await step('2a. 枠を使い切ったテナントの次の要求は 503 + Retry-After、隣は通る。Retry-After の後は通る', async () => {
  const first = await q(wr, heavy);
  strictEqual(first.status, 400, JSON.stringify(first.body));
  const t = await q(wr, 'select 1');
  strictEqual(t.status, 503, JSON.stringify(t.body));
  const ra = Number(t.retryAfter);
  ok(ra >= 1 && ra <= 60, `retry-after ${t.retryAfter}`);
  ok(/retry after/.test(t.body.message), t.body.message);
  const m = await request(t.id);
  strictEqual(m.result, 'throttled'); strictEqual(m.http_status, 503); strictEqual(m.database, 'wr');
  strictEqual(m.authed, false); strictEqual(m.limit_hit, null);
  const other = await q(wr2, 'insert into w values (1, $1)', ['z']);
  strictEqual(other.status, 200, JSON.stringify(other.body));
  await sleep(ra * 1000 + 100);
  const after = await q(wr, 'select 1');
  strictEqual(after.status, 200, JSON.stringify(after.body));
});

// 枠を割るのは、枠が 0 以上の間に通った要求(1 本)と、その記録が見張りに届く前に通った次の 1 本まで。割った分は
// 上限(max_wal_bytes)でなく、切られるまでに実際に出した WAL(記録)。切られるまでの速さは 1b が縛る。
// 上限の 4MB で数えると、disk が混んで cancel が遅れた回に枠の外で落ちた(docs/front-write-ci/results.md)
await step('2b. 切られてもすぐ次を打ち続けても、配られるのは枠 + 速さ × 秒 + 枠を割った 2 本の分まで', async () => {
  await sleep(3000); // 枠を満たす
  const ids = [];
  const t0 = performance.now();
  let served = 0, throttled = 0;
  while (performance.now() - t0 < 8000) {
    const r = await q(wr, heavy);
    ids.push(r.id);
    if (r.status === 503) { throttled++; await sleep(100); } else served++;
  }
  const secs = (performance.now() - t0) / 1000;
  await sleep(800);
  const each = JSON.parse(sql('dleam_meter', `select coalesce(json_agg(coalesce(wal_bytes, 0) order by coalesce(wal_bytes, 0) desc), '[]') from meter.request where request_id in ('${ids.join("','")}')`));
  const total = each.reduce((a, b) => a + b, 0);
  const over = (each[0] ?? 0) + (each[1] ?? 0);
  const bound = 4 * MB + 2 * MB * secs + over;
  console.log(`     2b: ${served} 本実行(上限で切られた)・${throttled} 本 503、計 ${(total / MB).toFixed(1)}MB / ${secs.toFixed(1)} 秒、大きい順 ${each.slice(0, served).map(b => (b / MB).toFixed(1)).join('・')}MB`);
  ok(total <= bound, `配った ${(total / MB).toFixed(1)}MB(${secs.toFixed(1)} 秒、枠の計算 ${(bound / MB).toFixed(1)}MB、うち割った 2 本 ${(over / MB).toFixed(1)}MB)`);
  ok(throttled > 0 && served > 0, `served ${served} throttled ${throttled}`);
});

// ---------------------------------------------------------------- 3. 読めない間は数えずに通す
await step('3. 見張りが関数を呼べない間は上限を掛けずに通す(上限を超える書き込みも通る。記録の wal_bytes は入る)', async () => {
  restartFront({ max_wal_bytes: 4 * MB, write_check_ms: 50, tenant_wal_bytes_per_s: 0 });
  sql('postgres', 'revoke execute on function dleam_guard.backend_state(integer) from dleam_probe');
  try {
    const r = await q(wr, 'insert into w select g, \'v\' from generate_series(1, 200000) g');
    strictEqual(r.status, 200, JSON.stringify(r.body));
    const m = await request(r.id);
    ok(m.wal_bytes > 4 * MB, `wal_bytes ${m.wal_bytes}`);
    strictEqual(m.write_bytes, null);
  } finally {
    sql('postgres', 'grant execute on function dleam_guard.backend_state(integer) to dleam_probe');
  }
  sql('wr', 'truncate w');
});

// ---------------------------------------------------------------- 4. 台の分
await step('4. 台の WAL と、誰にも配らなかった分が meter.wal_sample に残る', async () => {
  restartFront({ max_wal_bytes: 4 * MB, write_check_ms: 50, tenant_wal_bytes_per_s: 0 });
  await sleep(1000); // 見張りが起点の LSN を読むのを待つ
  // 前段を通さない書き込み(管理の経路)は誰にも配らない
  sql('wr', 'insert into w select g, \'m\' from generate_series(1, 100000) g');
  await sleep(11500);
  const row = sql('dleam_meter', "select row_to_json(r) from (select sum(wal_bytes)::bigint as wal, sum(unattributed_bytes)::bigint as un, count(*) as n from meter.wal_sample where node = 'a' and at > now() - interval '15 s') r");
  const w = JSON.parse(row);
  ok(w.n >= 1 && w.wal > MB && w.un > MB && w.un <= w.wal, JSON.stringify(w));
  console.log(`     4: wal_sample ${w.n} 行、台の WAL ${(w.wal / MB).toFixed(1)}MB のうち配らなかった分 ${(w.un / MB).toFixed(1)}MB`);
  sql('wr', 'truncate w');
});

// ---------------------------------------------------------------- 5. ゲート 2 r1 の反例(r4)
const lsn = () => Number(sql('postgres', "select pg_current_wal_insert_lsn() - '0/0'"));

// 速さは 1 本の短い insert が混んだ disk でも出せる WAL より遅く置く(混んだ母艦では 1 本 600 ms・0.6MB/秒しか出ず、
// 2MB/秒では枠に届かないまま 503 が 0 本で落ち、数えない build でも記録の計が枠の内に収まって見分けられなかった)。
// 8 秒流し、まだ枠に届いていなければ 503 を見るまで流す(60 秒まで)
await step('5a. 1 本で短い insert を順に打っても、枠 + 速さ × 秒 + 1 本の分までしか出せない。どの要求も 0 にならない', async () => {
  const rate = MB / 4, burst = MB;
  restartFront({ max_wal_bytes: 16 * MB, write_check_ms: 100, tenant_wal_bytes_per_s: rate, tenant_wal_burst_bytes: burst });
  sql('wr', 'truncate w');
  await q(wr, 'select 1');
  const short = 'insert into w select g, md5(g::text) || md5((g + 1)::text) from generate_series(1, 3000) g';
  const ids = [];
  let served = 0, throttled = 0;
  const l0 = lsn();
  const t0 = performance.now();
  while (performance.now() - t0 < 8000 || (throttled === 0 && performance.now() - t0 < 60000)) {
    const r = await q(wr, short);
    if (r.status === 200) { served++; ids.push(r.id); }
    else if (r.status === 503) { throttled++; await sleep(Number(r.retryAfter ?? 1) * 1000); }
    else throw new Error(`status ${r.status} ${JSON.stringify(r.body)}`);
  }
  const secs = (performance.now() - t0) / 1000;
  const wal = lsn() - l0;
  await sleep(1500);
  const rows = JSON.parse(sql('dleam_meter', `select json_build_object('sum', coalesce(sum(wal_bytes), 0), 'zero', count(*) filter (where wal_bytes = 0 or wal_bytes is null), 'max', max(wal_bytes), 'n', count(*)) from meter.request where request_id in ('${ids.join("','")}')`));
  const bound = burst + rate * secs + rows.max;
  console.log(`     5a: ${served} 本 200・${throttled} 本 503、記録の計 ${(rows.sum / MB).toFixed(1)}MB(枠の計算 ${(bound / MB).toFixed(1)}MB)・台の WAL ${(wal / MB).toFixed(1)}MB・1 本の最大 ${rows.max}・0 の本数 ${rows.zero}`);
  strictEqual(rows.n, served);
  strictEqual(rows.zero, 0);
  ok(throttled > 0, `throttled ${throttled}`);
  ok(rows.sum <= bound, `記録の計 ${rows.sum} / 枠の計算 ${bound}`);
  // 台の WAL のほとんどは X が出した(記録の書き込み・checkpoint の分を除く)。r3 の配り方では 2〜3 割しか付かなかった
  ok(rows.sum >= wal * 0.6, `記録の計 ${rows.sum} / 台の WAL ${wal}`);
  sql('wr', 'truncate w');
});

await step('5b. 読みだけで出した FPI(hint bit)は読んだテナントに付き、そのテナントの枠から引かれる。隣は断られない', async () => {
  restartFront({ max_wal_bytes: 256 * MB, write_check_ms: 100, tenant_wal_bytes_per_s: 1 * MB, tenant_wal_burst_bytes: 4 * MB });
  // 管理の経路で作る(前段越しの初めての読みが hint bit を立て、checksum が on なので checkpoint の後の初めての書き換えで頁ごとに FPI)
  sql('wr', 'drop table if exists fresh');
  sql('wr', 'create table fresh as select g, md5(g::text) v from generate_series(1, 200000) g; alter table fresh owner to wr');
  const size = Number(sql('wr', "select pg_relation_size('fresh')"));
  sql('postgres', 'checkpoint');
  strictEqual(sql('postgres', 'show data_checksums'), 'on');
  await q(wr, 'select 1'); await q(wr2, 'select 1');
  const r = await q(wr, 'select count(*) from fresh');
  strictEqual(r.status, 200, JSON.stringify(r.body));
  const ys = [];
  for (let i = 0; i < 10; i++) ys.push(await q(wr2, 'insert into w values (1, $1)', ['y']));
  const next = await q(wr, 'select 1');
  const m = await request(r.id);
  console.log(`     5b: 表 ${(size / MB).toFixed(1)}MB を読んだ要求の wal_bytes ${(m.wal_bytes / MB).toFixed(1)}MB、次の要求 ${next.status}、隣 ${[...new Set(ys.map(y => y.status))]}`);
  ok(m.wal_bytes > size / 2, `読みの wal_bytes ${m.wal_bytes} / 表 ${size}`);
  strictEqual(next.status, 503, JSON.stringify(next.body));
  ok(ys.every(y => y.status === 200), `隣の status ${[...new Set(ys.map(y => y.status))]}`);
  sql('wr', 'drop table fresh'); sql('wr2', 'truncate w');
});

await step('5c. 走っている要求の最中に pg_switch_wal() を挟んでも、詰め物は配らない(切られない)', async () => {
  restartFront({ max_wal_bytes: 8 * MB, write_check_ms: 50, tenant_wal_bytes_per_s: 0 });
  await q(wr2, 'select 1');
  // 新しい segment の頭から始める(切り替えの詰め物が上限 8MB より大きくなるように)
  sql('postgres', 'select pg_switch_wal()');
  const seg0 = sql('postgres', 'select pg_walfile_name(pg_current_wal_insert_lsn())');
  const batch = post(wr2, { queries: [{ query: 'insert into w values (1, $1)', params: ['y'] },
                                      { query: "do $$ begin while clock_timestamp() < statement_timestamp() + interval '1.5 s' loop end loop; end $$", params: [] }] });
  await sleep(300);
  const l0 = lsn();
  sql('wr2', "insert into w values (2, 'admin')");
  sql('postgres', 'select pg_switch_wal()');
  const jumped = lsn() - l0;
  const r = await batch;
  const seg1 = sql('postgres', 'select pg_walfile_name(pg_current_wal_insert_lsn())');
  const m = await request(r.id);
  console.log(`     5c: 切り替えで LSN が ${(jumped / MB).toFixed(1)}MB 進んだ(${seg0} → ${seg1})、batch ${r.status} ${Math.round(r.ms)} ms、記録 ${m.wal_bytes}`);
  ok(jumped > 8 * MB, `切り替えの跳び ${jumped}`);
  strictEqual(r.status, 200, JSON.stringify(r.body));
  ok(r.ms > 400, `batch が切り替えより前に終わった(${Math.round(r.ms)} ms)`);
  ok(m.wal_bytes < MB, `batch の wal_bytes ${m.wal_bytes}`);
  sql('wr2', 'truncate w');
});

restartFront({});
console.log(failed === 0 ? 'write: all passed' : `write: ${failed} failed`);
process.exit(failed === 0 ? 0 : 1);
