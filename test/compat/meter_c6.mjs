// 便 C6(契約 2026-12-01_09、設計 D1 v1 の 5.3・3.3・6 節 C6):計量の書き手が role の CONNECTION LIMIT 8 に当たらないこと、
// 溜め直した batch を flush_rows ごとに割ること、meter.conn_sample の新しい列。cluster.sh up の後の台で流す。
// 前段 b は止め(書き手を a の 1 つにする)、前段 a を書きの締め切り 400ms で起こし直し、終わりに a・b とも既定で起こし直す。
//
//   node meter_c6.mjs [試しの番号の正規表現]   env: FRONT_A(port)、CLUSTER(cluster.sh の path)、DLEAM_CI_DIR(台 a の log)
//
// 1. ○ 締め切り:meter.request に表の lock を張り、書きを締め切りで止める(CancelRequest)を 50 回 → 書き手の dleam_meter の
//    backend は毎 100ms 見て常に 1 本以下、台 a の log の role の 53300 が 0。壊し:cancel せずに kill(meter-c6-mutants.sh)
// 2. 取りこぼし無し:1 の間に送った要求の数 = meter.request に書けた行の数(id で照らす)、meter.gap に a の行が 0
// 3. ○ 大きな batch を割る:lock の間に 5,000 要求を溜め直させ、外した後の meter.request への INSERT は 1 文 flush_rows(200)行
//    以下(文ごとの行の数は試しの trigger の遷移表で数える)、5,000 行が全部書ける。壊し:割らない
// 4. ○ conn_sample の新しい列(auth・internal・unanswered・core_source)が入る。素の PG では core_source = pg_stat_activity で
//    core_sessions は meter.core_client_backends() の値。核の席の数(dleam.core_sessions の seat)は placeholder の GUC で模す
//    (ALTER DATABASE … SET。台の build が dleam の接頭辞を予約していれば skip と出す)。壊し:internal を書かない
import { execFileSync, execFile, spawn } from 'node:child_process';
import { readFileSync } from 'node:fs';
import { strictEqual, ok } from 'node:assert/strict';
import { fileURLToPath } from 'node:url';

const portA = Number(process.env.FRONT_A ?? 61821);
const cluster = process.env.CLUSTER ?? fileURLToPath(new URL('../ci/cluster.sh', import.meta.url));
const ciDir = process.env.DLEAM_CI_DIR ?? fileURLToPath(new URL('../../.ci', import.meta.url));
const only = new RegExp(process.argv[2] ?? '.');
const run = (env, ...args) => execFileSync(cluster, args, { encoding: 'utf8', env: { ...process.env, ...env } }).trim();
const sh = (...args) => run({}, ...args);
const sql = (db, text) => run({ DB: db }, 'sql', 'a', text);
const sqlAsync = (db, text) => new Promise((resolve, reject) =>
  execFile(cluster, ['sql', 'a', text], { encoding: 'utf8', env: { ...process.env, DB: db } },
           (err, out) => err ? reject(err) : resolve(out.trim())));
const sleep = ms => new Promise(r => setTimeout(r, ms));
const tenant = 'postgresql://c6:c6-pass@ep-dleam.example/c6';

let failed = 0;
async function step(name, fn) {
  const n = name.split('.')[0];
  if (!only.test(n)) return;
  try { await fn(); console.log(`ok   ${name}`); } catch (e) { failed++; console.log(`FAIL ${name}\n     ${e.stack?.split('\n').slice(0, 4).join('\n     ')}`); }
}

// 条件を待つ(sleep の後の assert にしない)。満ちなければ msg で落ちる
async function until(fn, ms, msg) {
  const end = Date.now() + ms;
  for (;;) {
    const v = await fn();
    if (v) return v;
    if (Date.now() > end) throw new Error(`待ちきれない(${ms} ms):${msg}`);
    await sleep(100);
  }
}

async function post(query) {
  const res = await fetch(`http://127.0.0.1:${portA}/sql`, {
    method: 'POST',
    headers: { connection: 'close', 'Neon-Connection-String': tenant, 'Neon-Raw-Text-Output': 'true', 'Neon-Array-Mode': 'true' },
    body: JSON.stringify({ query, params: [] }),
  });
  await res.text();
  return { status: res.status, id: res.headers.get('dleam-request-id') };
}

// N 要求を同時 C 本で送る。200 の id を返す
async function burst(n, c) {
  const ids = [];
  let next = 0;
  await Promise.all(Array.from({ length: c }, async () => {
    while (next < n) {
      next++;
      const r = await post('select 1');
      strictEqual(r.status, 200, `要求が通らない ${r.status}`);
      ids.push(r.id);
    }
  }));
  return ids;
}

const logA = `${ciDir}/a.log`;
const logCount = re => (readFileSync(logA, 'utf8').match(re) ?? []).length;
const ROLE_53300 = /too many connections for role "dleam_meter"/g;
const CANCELED = /canceling statement due to user request/g;

// 書き手の backend:role dleam_meter の backend のうち DU の読み(meter.du_over を問う)を除いた物
const WRITERS = "select count(*) from pg_stat_activity where usename = 'dleam_meter' and coalesce(query, '') not like '%du_over%'";

// 書けた行の数(id で照らす)
function written(ids) {
  let n = 0;
  for (let i = 0; i < ids.length; i += 1000) {
    const list = ids.slice(i, i + 1000).map(id => `'${id}'`).join(',');
    n += Number(sql('dleam_meter', `select count(*) from meter.request where request_id in (${list})`));
  }
  return n;
}

// meter.request に表の lock を張る superuser の session(application_name = c6-lock の psql が lock を取って pg_sleep で待つ)。
// release で pg_cancel_backend(取引は巻き戻り lock が外れる)、psql の終わりを待つ
function lockRequest() {
  // cluster.sh の sql(台の superuser と password の渡し方はそちらに任せる)
  const p = spawn(cluster, ['sql', 'a', 'begin; lock table meter.request in share row exclusive mode; select pg_sleep(600); commit;'],
                  { stdio: ['ignore', 'pipe', 'pipe'], env: { ...process.env, DB: 'dleam_meter', PGAPPNAME: 'c6-lock' } });
  let out = '';
  let exited = false;
  p.stdout.on('data', d => { out += d; });
  p.stderr.on('data', d => { out += d; });
  const done = new Promise(r => p.on('exit', () => { exited = true; r(); }));
  return {
    locked: () => until(async () => {
      if (exited) throw new Error(`lock の psql が終わった:${out}`);
      return Number(await sqlAsync('dleam_meter',
        "select count(*) from pg_locks l join pg_stat_activity a on a.pid = l.pid where a.application_name = 'c6-lock' " +
        "and l.relation = 'meter.request'::regclass and l.mode = 'ShareRowExclusiveLock' and l.granted")) === 1;
    }, 10000, `lock が取れない ${out}`),
    release: async () => {
      sql('postgres', "select pg_cancel_backend(pid) from pg_stat_activity where application_name = 'c6-lock'");
      await done;
    },
  };
}

// 前段 a を書きの締め切り 400ms・flush 200ms・flush_rows 200 で起こし直す(b は止める)
function frontC6(extra = {}) {
  sh('front', 'a', 'stop');
  run({ DLEAM_CI_METER_WRITE_TIMEOUT_MS: '400', DLEAM_CI_METER_FLUSH_MS: '200', DLEAM_CI_METER_FLUSH_ROWS: '200', ...extra },
      'front', 'a', 'start');
}

// ---- テナント
sh('sql', 'a', 'drop database if exists c6');
sh('sql', 'a', 'drop role if exists c6');
sh('sql', 'a', "create role c6 login password 'c6-pass'");
sh('sql', 'a', 'create database c6 owner c6');
sh('front', 'b', 'stop');
frontC6();
await until(async () => (await post('select 1')).status === 200, 20000, '前段 a が答えない');
// DU の読みが繋ぐまで待つ(書き手の数えから外す印が要る)
await until(async () => Number(await sqlAsync('postgres', "select count(*) from pg_stat_activity where usename = 'dleam_meter' and query like '%du_over%'")) >= 1,
            30000, 'DU の読みの backend が見えない');
const t0 = sql('postgres', 'select now()');

await step('1. 締め切りを 50 回越えても書き手の backend は 1 本以下・role の 53300 が 0', async () => {
  const r53300 = logCount(ROLE_53300);
  const c0 = logCount(CANCELED);
  const ids = await burst(50, 10);
  const lock = lockRequest();
  await lock.locked();
  let max = 0, samples = 0, stop = false;
  const watch = (async () => {
    while (!stop) {
      const n = Number(await sqlAsync('postgres', WRITERS));
      max = Math.max(max, n); samples++;
      if (n > 1) { stop = true; break; }
      await sleep(100);
    }
  })();
  // 締め切りの間も要求を送り続ける(毎 100ms に 1 つ)
  const feed = (async () => { while (!stop) { ids.push(...await burst(1, 1)); await sleep(100); } })();
  try {
    await until(async () => stop || logCount(CANCELED) - c0 >= 50, 120000, `締め切りの cancel が 50 回に届かない(${logCount(CANCELED) - c0})`);
  } finally {
    stop = true;
    await watch; await feed;
    await lock.release();
  }
  ok(max <= 1, `書き手の dleam_meter の backend が ${max} 本(${samples} 回見た)`);
  ok(samples >= 50, `見た回数 ${samples}`);
  strictEqual(logCount(ROLE_53300) - r53300, 0, 'role dleam_meter の 53300');
  console.log(`     cancel ${logCount(CANCELED) - c0} 回、見た ${samples} 回、書き手の backend の山 ${max}、要求 ${ids.length}`);

  // 2. 取りこぼし無し(1 の間に送った分)
  await until(async () => written(ids) === ids.length, 60000, `書けた行 ${written(ids)} / 送った ${ids.length}`);
  strictEqual(written(ids), ids.length);
  strictEqual(sql('dleam_meter', `select coalesce(sum(lost_rows), 0) from meter.gap where node = 'a' and at >= '${t0}'`), '0', 'meter.gap');
  console.log(`ok   2. 取りこぼし無し:送った ${ids.length} = 書けた ${written(ids)}、meter.gap 0`);
});

await step('3. 溜め直した 5,000 要求は flush_rows(200)ごとに書かれる', async () => {
  sql('dleam_meter', `drop trigger if exists c6_count on meter.request;
    create table if not exists public.c6_stmt (at timestamptz not null default clock_timestamp(), n integer not null);
    truncate public.c6_stmt;
    create or replace function public.c6_count() returns trigger language plpgsql security definer set search_path = pg_catalog as
      $f$ begin insert into public.c6_stmt (n) select count(*) from newrows; return null; end $f$;
    create trigger c6_count after insert on meter.request referencing new table as newrows
      for each statement execute function public.c6_count()`);
  try {
    const lock = lockRequest();
    await lock.locked();
    let ids;
    try {
      ids = await burst(5000, 50);
      // 全部の要求が書き手に溜まり、溜め直しが 2 回は回った(cancel が 2 回増えた)後に外す
      const c0 = logCount(CANCELED);
      await until(async () => logCount(CANCELED) - c0 >= 2, 30000, '溜め直しが回らない');
    } finally {
      await lock.release();
    }
    await until(async () => written(ids) === ids.length, 120000, `書けた行 ${written(ids)} / 5000`);
    const s = JSON.parse(sql('dleam_meter', "select json_build_object('stmts', count(*), 'max', coalesce(max(n), 0), 'sum', coalesce(sum(n), 0)) from public.c6_stmt"));
    console.log(`     INSERT ${s.stmts} 文、1 文の行の山 ${s.max}、行の和 ${s.sum}`);
    ok(s.max <= 200, `1 回の INSERT が ${s.max} 行(flush_rows 200 を越える)`);
    ok(s.stmts >= 25, `INSERT の文の数 ${s.stmts}(5,000 ÷ 200 = 25 以上)`);
    strictEqual(sql('dleam_meter', `select coalesce(sum(lost_rows), 0) from meter.gap where node = 'a' and at >= '${t0}'`), '0', 'meter.gap');
  } finally {
    sql('dleam_meter', 'drop trigger if exists c6_count on meter.request; drop function if exists public.c6_count(); drop table if exists public.c6_stmt');
  }
});

await step('4. conn_sample の新しい列(素の PG:core_source = pg_stat_activity、core_sessions は今の関数の値)', async () => {
  const t = sql('postgres', 'select now()');
  const row = await until(async () => {
    const r = sql('dleam_meter', `select row_to_json(c) from meter.conn_sample c where node = 'a' and at >= '${t}' order by at limit 1`);
    return r ? JSON.parse(r) : null;
  }, 30000, `conn_sample の行が来ない(最後の行 ${sql('dleam_meter', "select row_to_json(c) from meter.conn_sample c order by at desc limit 1")}、` +
            `gap ${sql('dleam_meter', "select json_agg(g) from meter.gap g")})`);
  const live = Number(sql('dleam_meter', 'select meter.core_client_backends()'));
  console.log(`     ${JSON.stringify(row)} / 今の meter.core_client_backends() = ${live}`);
  strictEqual(row.core_source, 'pg_stat_activity');
  ok(Number.isInteger(row.auth) && row.auth >= 0, `auth ${row.auth}`);
  ok(Number.isInteger(row.unanswered) && row.unanswered === 0, `unanswered ${row.unanswered}`);
  // 内の接続:書き手・DU の読み・見張り(probe)・WAL の見張り。少なくとも書き手と DU の読み
  ok(Number.isInteger(row.internal) && row.internal >= 2, `internal ${row.internal}`);
  ok(Number.isInteger(row.core_sessions) && row.core_sessions >= 2 && Math.abs(row.core_sessions - live) <= 5,
     `core_sessions ${row.core_sessions}(今の関数 ${live})`);
  // 核の席の数:placeholder の GUC で模す
  let placeholder = true;
  try { sql('postgres', `alter database dleam_meter set dleam.core_sessions = '{"seat": 4242, "parked": 1, "worker": 2}'`); }
  catch (e) { placeholder = false; console.log(`     skip 4b(dleam.core_sessions を placeholder で置けない台:${String(e.message).split('\n')[1] ?? e.message})`); }
  if (!placeholder) return;
  try {
    frontC6();
    const t2 = sql('postgres', 'select now()');
    const r2 = await until(async () => {
      const r = sql('dleam_meter', `select row_to_json(c) from meter.conn_sample c where node = 'a' and at >= '${t2}' order by at limit 1`);
      return r ? JSON.parse(r) : null;
    }, 30000, 'conn_sample の行が来ない(4b)');
    console.log(`     4b ${JSON.stringify(r2)}`);
    strictEqual(r2.core_source, 'core_seat');
    strictEqual(r2.core_sessions, 4242);
  } finally {
    sql('postgres', 'alter database dleam_meter reset dleam.core_sessions');
  }
});

// 既定に戻す(a・b とも)
sh('front', 'a', 'stop');
sh('front', 'a', 'start');
sh('front', 'b', 'start');
if (failed) { console.log(`${failed} failed`); process.exit(1); }
console.log('all passed');
