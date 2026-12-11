// DDL の口(テナントごとの別の role)と、前段の WAL の守りの持ち替え(dleam_ddl、便 dleam-ddl)。
//
//   node ddl.mjs   (B の段は dleam-cluster.sh up を自分で流す)  env: FRONT_A(素の PGDG の台の前段、既定 61821)、CLUSTER(cluster.sh)、DLEAM_CI_DIR
//                       DLEAM_DDL_PG_DEBS(Dleam の deb の dir。無ければ B の段は skip と出して通す)
//
// A. 素の PGDG の cluster(cluster.sh の台 a、dleam_patchset が無い):
//    - infra/tenant-provision.sh が DDL の role を払い出す(所有 role のメンバー・ログインしたときの role は所有 role・別の password)
//    - dleam.wal_rate は placeholder の設定。管理者が database に置いても(前段の接続からは 8MB と見える)前段は信じず、
//      守りは外れない(1 要求の WAL の cancel が効く)。DDL の口は 400(この台では使えない)
// B. Dleam の build(dleam-cluster.sh の台 d、dleam_patchset が在る。この build では dleam.wal_rate はまだ placeholder で、
//    PG は眠らせない ── 分岐だけを確かめる):
//    - dleam.wal_rate > 0 の database だけ、前段の速さの枠(503)と 1 要求の WAL の cancel が外れる。0・無し・database ごとの差
//    - 計量の記録(wal_bytes)はどちらでも書く。印は接続を開いたときに 1 回読むだけ(要求ごとの問い直しなし)
//    - DDL の接続(便 D2a・D2b:/sql は role でなく文の種類で接続を選ぶ。DDL を含む要求は DDL の接続、DML だけの要求は DDL の role でも
//      DML の接続):11 秒を超える文が通る(DML の接続は 10 秒で切れる)。同時実行はテナントに 1 本。ログインしたときの role は所有 role で、
//      DISCARD ALL の後も戻る。DDL の接続の statement_timeout と締め切りは設定に従う
import { execFileSync, spawn } from 'node:child_process';
import { readFileSync, statSync, existsSync } from 'node:fs';
import { strictEqual, ok } from 'node:assert/strict';
import { fileURLToPath } from 'node:url';
import { join } from 'node:path';

const here = fileURLToPath(new URL('.', import.meta.url));
const frontA = Number(process.env.FRONT_A ?? 61821);
const frontD = Number(process.env.DLEAM_DDL_FRONT ?? 61891);
const cluster = process.env.CLUSTER ?? join(here, '../ci/cluster.sh');
const dcluster = join(here, '../ci/dleam-cluster.sh');
const provisionLocal = join(here, '../ci/provision-local.sh');
const ciDir = process.env.DLEAM_CI_DIR ?? join(here, '../../.ci');
const sleep = ms => new Promise(r => setTimeout(r, ms));
// 条件が成るまで待つ(成らなければ最後の値を返す)。合否に時間を使わない ── sleep の後に見る形にしない(柏木 D2b gate2 P0-2)
async function until(seconds, fn) {
  const end = Date.now() + seconds * 1000;
  let v = await fn();
  while (!v && Date.now() < end) { await sleep(100); v = await fn(); }
  return v;
}
const MB = 1048576;

const sh = (cmd, args, env = {}) => execFileSync(cmd, args, { encoding: 'utf8', env: { ...process.env, ...env } }).trim();
// 素の台 a(cluster.sh)と Dleam の台 d(dleam-cluster.sh)
const sqlA = (db, text) => sh(cluster, ['sql', 'a', text], { DB: db });
const sqlD = (db, text) => sh(dcluster, ['sql', text], { DB: db });
const conn = (role, pass, db) => `postgresql://${role}:${pass}@ep-dleam.example/${db}`;
const envOf = file => Object.fromEntries(readFileSync(file, 'utf8').trim().split('\n').map(l => l.split(/=(.*)/s).slice(0, 2)));

async function post(port, tenant, payload) {
  const start = performance.now();
  const res = await fetch(`http://127.0.0.1:${port}/sql`, {
    method: 'POST',
    headers: { connection: 'close', 'Neon-Connection-String': tenant, 'Neon-Raw-Text-Output': 'true', 'Neon-Array-Mode': 'true' },
    body: JSON.stringify(payload),
  });
  const text = await res.text();
  let body; try { body = JSON.parse(text); } catch { body = text; }
  return { status: res.status, id: res.headers.get('dleam-request-id'), retryAfter: res.headers.get('retry-after'), body, ms: performance.now() - start };
}
const q = (port, tenant, query, params = []) => post(port, tenant, { query, params });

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

// 台ごとの払い出し(infra/tenant-provision.sh の写しを、root なしで手元の cluster に流す)
function provision(kind, name, ...args) {
  const state = join(ciDir, 'provision', kind);
  if (kind === 'plain') {
    const sock = sh(cluster, ['sock']);
    sh(provisionLocal, [sock, process.env.DLEAM_PORT_A ?? '61811', '/usr/lib/postgresql/18/bin', state, name, ...args]);
  } else {
    const sock = sh(dcluster, ['sock']);
    const bin = join(ciDir, 'dleam/root/usr/lib/postgresql/18/bin');
    sh(provisionLocal, [sock, process.env.DLEAM_DDL_PORT_D ?? '61881', bin, state, name, ...args],
       { LD_LIBRARY_PATH: join(ciDir, 'dleam/root/usr/lib/x86_64-linux-gnu') });
  }
  const app = envOf(join(state, 'tenants', `${name}.env`));
  const ddlFile = join(state, 'tenants', `${name}.ddl.env`);
  const ddl = existsSync(ddlFile) ? envOf(ddlFile) : null;
  return { state, app, ddl, appConn: conn(app.TENANT_ROLE, app.TENANT_PASSWORD, name), ddlConn: ddl && conn(ddl.TENANT_ROLE, ddl.TENANT_PASSWORD, name) };
}

function restartFront(kind, limits = {}, ddl = {}) {
  if (kind === 'plain') {
    sh(cluster, ['front', 'a', 'stop']);
    sh(cluster, ['front', 'a', 'start'], { DLEAM_CI_LIMITS: JSON.stringify(limits) });
  } else {
    sh(dcluster, ['front', 'stop']);
    sh(dcluster, ['front', 'start'], { DLEAM_CI_LIMITS: JSON.stringify(limits), DLEAM_CI_DDL: JSON.stringify(ddl) });
  }
}

const DDL_REFUSED = /the DDL role is not available on this node/;
// 1 文で 70MB ほどの WAL を出す(app の role の 10 秒の内に終わる大きさ)
const heavy = 'insert into w select g, repeat(md5(g::text), 6) from generate_series(1, 300000) g';

// ================================================================= A. 素の PGDG
await step('A0. 素の台には dleam_patchset が無い(前段が信じない根拠)', async () => {
  strictEqual(sqlA('postgres', "select current_setting('dleam_patchset', true) is null"), 't');
});

let a;
await step('A1. 払い出し:DDL の role が所有 role のメンバーで、ログインしたときの role は所有 role。別の password・別の file', async () => {
  for (const n of ['da', 'dn']) { sqlA('postgres', `drop database if exists ${n}`); sqlA('postgres', `drop role if exists dleam_ddl_${n}`); sqlA('postgres', `drop role if exists ${n}`); }
  a = provision('plain', 'da');
  ok(a.ddl, 'da.ddl.env が無い');
  strictEqual(a.ddl.TENANT_ROLE, 'dleam_ddl_da');
  strictEqual(a.ddl.TENANT_DATABASE, 'da');
  ok(a.ddl.TENANT_PASSWORD !== a.app.TENANT_PASSWORD, 'DDL の password がアプリと同じ');
  strictEqual(statSync(join(a.state, 'tenants', 'da.ddl.env')).mode & 0o777, 0o600);
  const row = sqlA('postgres', "select rolcanlogin, rolsuper, rolcreatedb, rolcreaterole, rolconnlimit, rolconfig::text from pg_roles where rolname = 'dleam_ddl_da'");
  ok(row.startsWith('t|f|f|f|2|'), row);
  ok(row.includes('role=da') && row.includes('statement_timeout=85s') && row.includes('temp_file_limit=2GB'), row);
  strictEqual(sqlA('postgres', "select m.inherit_option::text || m.set_option::text from pg_auth_members m join pg_roles r on r.oid = m.roleid join pg_roles u on u.oid = m.member where r.rolname = 'da' and u.rolname = 'dleam_ddl_da'"), 'truetrue');
  // アプリの role は DDL の role のメンバーでない(DDL の鍵を持たない)
  strictEqual(sqlA('postgres', "select count(*) from pg_auth_members m join pg_roles r on r.oid = m.roleid join pg_roles u on u.oid = m.member where r.rolname = 'dleam_ddl_da' and u.rolname = 'da'"), '0');
  // 冪等:もう一度流しても password は同じ
  const b = provision('plain', 'da');
  strictEqual(b.ddl.TENANT_PASSWORD, a.ddl.TENANT_PASSWORD);
  strictEqual(b.app.TENANT_PASSWORD, a.app.TENANT_PASSWORD);
  // --rotate-password は両方付け替える
  const c = provision('plain', 'da', '--rotate-password');
  ok(c.ddl.TENANT_PASSWORD !== a.ddl.TENANT_PASSWORD && c.app.TENANT_PASSWORD !== a.app.TENANT_PASSWORD);
  a = c;
  // --no-ddl-role は払い出さない
  const n = provision('plain', 'dn', '--no-ddl-role');
  strictEqual(n.ddl, null);
  strictEqual(sqlA('postgres', "select count(*) from pg_roles where rolname = 'dleam_ddl_dn'"), '0');
});

await step('A2. 素の PG では dleam.wal_rate が見えても(管理者が database に置いても)守りは外れず、DDL の口は 400', async () => {
  sqlA('da', 'create table w (g int, pad text); alter table w owner to da');
  sqlA('postgres', "alter database da set dleam.wal_rate = '8MB'");
  restartFront('plain', { max_wal_bytes: 8 * MB, write_check_ms: 50, tenant_wal_bytes_per_s: 0 });
  const set = await q(frontA, a.appConn, "select current_setting('dleam.wal_rate', true)");
  strictEqual(set.status, 200, JSON.stringify(set.body));
  strictEqual(set.body.rows[0][0], '8MB', '前段の接続から dleam.wal_rate が見えている(信じないのは前段の側)');
  // テナント自身は ALTER ROLE / ALTER DATABASE で永続には置けない(PG 15 以降、placeholder の SET は権限が要る)。
  // 接続の中の SET は通るが、要求の終わりの DISCARD ALL で消え、接続を開いたときの読みには届かない
  for (const stmt of ["alter role da set dleam.wal_rate = '16MB'", "alter database da set dleam.wal_rate = '16MB'"]) {
    const own = await q(frontA, a.appConn, stmt);
    strictEqual(own.status, 400, stmt);
    strictEqual(own.body.code, '42501', JSON.stringify(own.body));
  }
  const r = await q(frontA, a.appConn, heavy);
  strictEqual(r.status, 400, JSON.stringify(r.body));
  strictEqual(r.body.code, '54000');
  ok(/generated more than 8388608 bytes of WAL/.test(r.body.message), r.body.message);
  const d = await q(frontA, a.ddlConn, 'select 1');
  strictEqual(d.status, 400, JSON.stringify(d.body));
  ok(DDL_REFUSED.test(d.body.message), d.body.message);
  strictEqual(d.body.code, '');
  // 認証が通らなければ DDL の口の有無は見せない(password が合わない 400 のまま)
  const bad = await q(frontA, conn('dleam_ddl_da', 'wrong-password', 'da'), 'select 1');
  strictEqual(bad.status, 400);
  ok(/password authentication failed/.test(bad.body.message), bad.body.message);
});

sh(cluster, ['front', 'a', 'stop']);
sh(cluster, ['front', 'a', 'start'], { DLEAM_CI_LIMITS: '{}' });

// ================================================================= B. Dleam の build
let skippedB = false;
const haveDleam = (() => { try { sh(dcluster, ['available']); return true; } catch { return false; } })();
if (!haveDleam) {
  skippedB = true;
  console.log('SKIP B. Dleam の build の段:DLEAM_DDL_PG_DEBS に Dleam の deb が無い(pg/build.sh の出力の dir を渡す)。黙って通さず、この段は走っていない');
} else {
  console.log(`     ${sh(dcluster, ['up'])}`);
  const treeId = sh(join(here, '../../../pg/patchset-id.sh'), []);
  let u, g, z, logStart = 0;
  const logLines = () => readFileSync(join(ciDir, 'dleam/d.log'), 'utf8').split('\n');
  const limitsOn = { max_wal_bytes: 8 * MB, write_check_ms: 50, tenant_wal_bytes_per_s: 0 };
  const dleamRequest = async rid => {
    for (let i = 0; i < 40; i++) {
      const row = sqlD('dleam_meter', `select row_to_json(r) from (select * from meter.request where request_id = '${rid}') r`);
      if (row) return JSON.parse(row);
      await sleep(150);
    }
    throw new Error(`meter.request に ${rid} が無い`);
  };

  await step('B0. Dleam の build:dleam_patchset が在る。この build の dleam.wal_rate はまだ placeholder', async () => {
    const got = sqlD('postgres', 'show dleam_patchset');
    ok(/^dleam[0-9]+-[0-9a-f]{12}$/.test(got), `dleam_patchset ${got}`);
    // 渡された deb がこの木の patch の列の build でないときは、そのことを出す(分岐の確かめには dleam_patchset が在れば足りる)
    console.log(got === treeId ? `     dleam_patchset ${got}(この木の build.sh の id と同じ)` : `     dleam_patchset ${got}(この木の id は ${treeId}。別の patch の列の build の deb)`);
    // 便 2 が実 GUC にする前の印:SHOW が空で返る(placeholder)か、実 GUC の既定 0
    const v = sqlD('postgres', "select coalesce(current_setting('dleam.wal_rate', true), '(null)')");
    console.log(`     dleam.wal_rate の既定: ${v}`);
  });

  await step('B1. 払い出しと、dleam.wal_rate を置いた database(un)・置いていない database(gd)・0 の database(z0)', async () => {
    for (const n of ['un', 'gd', 'z0']) { sqlD('postgres', `drop database if exists ${n}`); sqlD('postgres', `drop role if exists dleam_ddl_${n}`); sqlD('postgres', `drop role if exists ${n}`); }
    u = provision('dleam', 'un'); g = provision('dleam', 'gd'); z = provision('dleam', 'z0');
    for (const t of [['un', u], ['gd', g], ['z0', z]]) sqlD(t[0], 'create table w (g int, pad text); alter table w owner to ' + t[0]);
    // 新しい接続から効く。前段が接続を開く前に置く
    sqlD('postgres', "alter database un set dleam.wal_rate = '8MB'");
    sqlD('postgres', "alter database z0 set dleam.wal_rate = '0'");
    logStart = logLines().length;   // B4 は、これより後の log だけ数える
    restartFront('dleam', { max_wal_bytes: 8 * MB, write_check_ms: 50, tenant_wal_bytes_per_s: 0 });
  });

  await step('B2. 1 要求の WAL の上限:置いていない database(gd)は cancel され、置いた database(un)は完走する。記録の wal_bytes はどちらも入る', async () => {
    const r = await q(frontD, g.appConn, heavy);
    strictEqual(r.status, 400, JSON.stringify(r.body));
    strictEqual(r.body.code, '54000');
    const m0 = await dleamRequest(r.id);
    strictEqual(m0.limit_hit, 'wal_bytes');
    ok(m0.wal_bytes > 4 * MB, `gd の wal_bytes ${m0.wal_bytes}`);
    const s = await q(frontD, u.appConn, heavy);
    strictEqual(s.status, 200, JSON.stringify(s.body));
    strictEqual(sqlD('un', 'select count(*) from w'), '300000');
    const m1 = await dleamRequest(s.id);
    strictEqual(m1.result, 'ok');
    ok(m1.wal_bytes > 8 * MB, `un の wal_bytes ${m1.wal_bytes}(上限 8MB を超えて完走し、記録は入る)`);
    console.log(`     un: ${Math.round(s.ms)} ms で完走、wal_bytes ${(m1.wal_bytes / MB).toFixed(1)}MB(前段の上限 8MB を掛けない)`);
    // 0 の database は掛かる
    const t = await q(frontD, z.appConn, heavy);
    strictEqual(t.status, 400, JSON.stringify(t.body));
    strictEqual(t.body.code, '54000');
  });

  await step('B3. 速さの枠(503):置いていない database は枠を使い切ると次の要求が 503、置いた database は 503 にならない', async () => {
    restartFront('dleam', { max_wal_bytes: 1024 * MB, write_check_ms: 50, tenant_wal_bytes_per_s: MB, tenant_wal_burst_bytes: 4 * MB });
    sqlD('gd', 'truncate w'); sqlD('un', 'truncate w'); sqlD('z0', 'truncate w');
    for (const [t, expect] of [[g, 503], [z, 503], [u, 200]]) {
      const r = await q(frontD, t.appConn, heavy);
      strictEqual(r.status, 200, JSON.stringify(r.body));
      // 配り終えて枠に引くまで:503 の側は次の要求が 503 になるまで待つ。200 の側(un)は、その要求の WAL を前段が測り終えた
      // (記録の行に wal_bytes が入った)のを見てから次の要求を出す
      let next;
      if (expect === 503) {
        await until(30, async () => (next = await q(frontD, t.appConn, 'select 1')).status === 503);
      } else {
        const m = await dleamRequest(r.id);
        ok(m.wal_bytes > 4 * MB, `un の wal_bytes ${m.wal_bytes}`);
        next = await q(frontD, t.appConn, 'select 1');
      }
      strictEqual(next.status, expect, `${t.app.TENANT_DATABASE} の次の要求 ${next.status} ${JSON.stringify(next.body)}`);
      if (expect === 503) ok(Number(next.retryAfter) >= 1, `Retry-After ${next.retryAfter}`);
    }
  });

  await step('B4. 印は接続を開いたときに 1 回だけ読む(要求ごとに問い直さない)', async () => {
    const reads = () => logLines().slice(logStart).filter(l => l.includes(' un un ') && l.includes("current_setting('dleam.wal_rate', true)")).length;
    await q(frontD, u.appConn, 'select 1');
    const before = reads();
    for (let i = 0; i < 8; i++) strictEqual((await q(frontD, u.appConn, 'select 1')).status, 200);
    strictEqual(reads(), before, `温まった接続で 8 要求したのに印の問いが ${reads() - before} 回増えた`);
    ok(before >= 1 && before <= 6, `un の印の問い ${before} 回(接続を開いた数)`);
  });

  await step('B5. DDL の接続:ログインしたときの role は所有 role、DISCARD ALL の後も戻る。作った object の持ち主は所有 role。DDL を含む要求の statement_timeout は 85 秒、DML だけの要求は DML の接続(10 秒)', async () => {
    restartFront('dleam', { max_wal_bytes: 8 * MB, write_check_ms: 50, tenant_wal_bytes_per_s: MB, tenant_wal_burst_bytes: 4 * MB });
    const probe = "select current_user, session_user, current_setting('statement_timeout')";
    for (let i = 0; i < 3; i++) {
      const r = await post(frontD, u.ddlConn, { queries: [{ query: 'create table if not exists b5 (id int)' }, { query: probe }] });
      strictEqual(r.status, 200, JSON.stringify(r.body));
      strictEqual(r.body.results[1].rows[0].join(','), 'un,dleam_ddl_un,85s');
    }
    // DDL の role でも DML だけの要求は DML の接続(文の種類で選ぶ)
    const dml = await q(frontD, u.ddlConn, probe);
    strictEqual(dml.status, 200, JSON.stringify(dml.body));
    strictEqual(dml.body.rows[0][2], '10s');
    // set role で別の role になっても DISCARD ALL で戻る
    const s = await post(frontD, u.ddlConn, { queries: [{ query: 'set role dleam_ddl_un' }, { query: 'select current_user' }] });
    strictEqual(s.body.results[1].rows[0][0], 'dleam_ddl_un');
    const back = await q(frontD, u.ddlConn, 'select current_user');
    strictEqual(back.body.rows[0][0], 'un');
    const c = await q(frontD, u.ddlConn, 'create table dt (id int primary key)');
    strictEqual(c.status, 200, JSON.stringify(c.body));
    strictEqual(sqlD('un', "select tableowner from pg_tables where tablename = 'dt'"), 'un');
    // アプリの role で作った表を DDL の口で ALTER でき、DDL の口で作った表をアプリの role が読める(同じ持ち主)
    strictEqual((await q(frontD, u.ddlConn, 'alter table w add column extra int')).status, 200);
    strictEqual((await q(frontD, u.appConn, 'insert into dt values (1)')).status, 200);
    // DDL の role は PG の中の上限が効かない database だけ
    for (const t of [g, z]) {
      const r = await q(frontD, t.ddlConn, 'select 1');
      strictEqual(r.status, 400, JSON.stringify(r.body));
      ok(DDL_REFUSED.test(r.body.message), r.body.message);
    }
    // アプリの role は DDL の role になれない
    const hop = await q(frontD, u.appConn, 'set role dleam_ddl_un');
    strictEqual(hop.status, 400, JSON.stringify(hop.body));
  });

  await step('B6. DDL を含む要求(DDL の接続)は 11 秒を超える文が通る(DDL の role でもアプリの role でも)。DML だけの要求は今どおり 10 秒で切れる', async () => {
    // 合否は性質で見る(DDL の接続の要求は 12 秒の文を 200 で終え、DML の接続の要求は statement_timeout の誤り)。ms は log だけ
    const ddl = await post(frontD, u.ddlConn, { queries: [{ query: 'create table if not exists b6 (id int)' }, { query: 'select pg_sleep(12)' }] });
    strictEqual(ddl.status, 200, JSON.stringify(ddl.body));
    const appDdl = await post(frontD, u.appConn, { queries: [{ query: 'create table if not exists b6a (id int)' }, { query: 'select pg_sleep(12)' }] });
    strictEqual(appDdl.status, 200, JSON.stringify(appDdl.body));
    const app = await q(frontD, u.appConn, 'select pg_sleep(12)');
    strictEqual(app.status, 400, JSON.stringify(app.body));
    strictEqual(app.body.code, '57014');
    ok(/statement timeout/.test(app.body.message), app.body.message);
    console.log(`     DDL の接続 ${Math.round(ddl.ms)} ms で完走、DML の接続 ${Math.round(app.ms)} ms で statement_timeout`);
  });

  await step('B7. 同時実行:DDL の接続はテナントに 1 本(DDL を含む 2 本目の要求は枠の待ち 2 秒で 503。role を問わない)、DML の接続は 2 本', async () => {
    // 1 本目は試しが持つ advisory lock を待たせて DDL の接続を塞ぎ、それが pg_stat_activity に見えてから 2 本目を出す(時間は状態で作る。
    // 柏木 D2b gate2 P0-2)。DML の接続の 2 本も同じ形。後始末は finally(lock を放してから 1 本目の終わりを待つ)
    const holder = spawn('psql', ['-X', '-q', '-h', sh(dcluster, ['sock']), '-p', process.env.DLEAM_DDL_PORT_D ?? '61881', '-d', 'un'],
                         { stdio: ['pipe', 'ignore', 'inherit'], env: { ...process.env, PGUSER: 'postgres', PGPASSWORD: 'postgres' } });
    const waiting = key => sqlD('un', `select count(*) from pg_stat_activity where datname = 'un' and wait_event = 'advisory' and state = 'active' and query like '%pg_advisory_xact_lock(${key})%' and pid <> pg_backend_pid()`) === '1';
    const unlock = key => holder.stdin.write(`select pg_advisory_unlock(${key});\n`);
    let first = null;
    try {
      holder.stdin.write('select pg_advisory_lock(7707); select pg_advisory_lock(7708);\n');
      ok(await until(20, () => sqlD('un', "select count(*) from pg_locks where locktype = 'advisory' and objid in (7707, 7708) and granted") === '2'), '試しが lock を持つ');
      first = post(frontD, u.ddlConn, { queries: [{ query: 'create table if not exists b7 (id int)' }, { query: 'select pg_advisory_xact_lock(7707)' }] });
      ok(await until(20, () => waiting(7707)), '1 本目が DDL の接続で lock を待っている');
      const d2 = await q(frontD, u.appConn, 'create table if not exists b7b (id int)');
      strictEqual(d2.status, 503, JSON.stringify(d2.body));
      ok(/tenant is busy/.test(d2.body.message), d2.body.message);
      unlock(7707);
      const d1 = await first; first = null;
      strictEqual(d1.status, 200, JSON.stringify(d1.body));
      first = q(frontD, u.appConn, 'select pg_advisory_xact_lock(7708)');
      ok(await until(20, () => waiting(7708)), '1 本目の DML の要求が lock を待っている');
      const a2 = await q(frontD, u.appConn, 'select 1');
      strictEqual(a2.status, 200, JSON.stringify(a2.body));
      unlock(7708);
      const a1 = await first; first = null;
      strictEqual(a1.status, 200, JSON.stringify(a1.body));
    } finally {
      holder.stdin.end('select pg_advisory_unlock_all();\n\\q\n');
      await new Promise(r => holder.exitCode !== null ? r() : holder.on('exit', r));
      if (first) await first.catch(() => null);
    }
  });

  await step('B8. DDL の接続の statement_timeout と締め切りは設定に従う(既定は Cloudflare の proxy の時間の上限より短い 90 秒・85 秒)', async () => {
    // 既定値は設定の既定(90 秒・85 秒)── 実際に待たず、起動した前段の設定の値を確かめる
    const cfg = JSON.parse(readFileSync(join(ciDir, 'dleam/front-d.json'), 'utf8'));
    ok(!cfg.ddl || Object.keys(cfg.ddl).length === 0, '試験の設定は ddl を省いている(既定の値)');
    // 短くした値で切れ方を見る:statement_timeout 13 秒・締め切り 15 秒
    restartFront('dleam', { max_wal_bytes: 8 * MB, write_check_ms: 50, tenant_wal_bytes_per_s: 0 }, { statement_timeout_ms: 13000, deadline_ms: 15000 });
    // 13 秒の側で切ったことは時間でなく値で見る:DDL の接続の statement_timeout は 13s(DML の接続は 10s)
    const show = await post(frontD, u.ddlConn, { queries: [{ query: 'create table if not exists b8 (id int)' }, { query: "select current_setting('statement_timeout')" }] });
    strictEqual(show.status, 200, JSON.stringify(show.body));
    strictEqual(show.body.results[1].rows[0][0], '13s');
    const st = await post(frontD, u.ddlConn, { queries: [{ query: 'create table if not exists b8 (id int)' }, { query: 'select pg_sleep(20)' }] });
    strictEqual(st.status, 400, JSON.stringify(st.body));
    strictEqual(st.body.code, '57014');
    ok(/statement timeout/.test(st.body.message), st.body.message);
    // statement_timeout を外した文は前段の締め切りが切る(メッセージの値も DDL の締め切り)
    const dl = await post(frontD, u.ddlConn, { queries: [{ query: 'create table if not exists b8 (id int)' }, { query: 'set local statement_timeout = 0' }, { query: 'select pg_sleep(20)' }] });
    strictEqual(dl.status, 400, JSON.stringify(dl.body));
    strictEqual(dl.body.code, '57014');
    ok(/request deadline \(15000 ms\)/.test(dl.body.message), dl.body.message);
    // 合否は SQLSTATE と文言(statement_timeout の誤り・締め切りの 15000 ms)。ms は log だけ
    console.log(`     DDL の接続:statement_timeout ${Math.round(st.ms)} ms、締め切り ${Math.round(dl.ms)} ms`);
    // DML だけの要求の締め切りは替わらない(11 秒)
    const app = await post(frontD, u.appConn, { queries: [{ query: 'set local statement_timeout = 0' }, { query: 'select pg_sleep(20)' }] });
    ok(/request deadline \(11000 ms\)/.test(app.body.message), app.body.message);
  });

  sh(dcluster, ['down']);
}

console.log(failed === 0 ? `ddl: all passed${skippedB ? '(B の Dleam の build の段は SKIP ── DLEAM_DDL_PG_DEBS が無い)' : ''}` : `ddl: ${failed} failed`);
process.exit(failed === 0 ? 0 : 1);
