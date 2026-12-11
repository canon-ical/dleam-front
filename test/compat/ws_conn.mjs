// 便 C1(契約 2026-12-01_09、設計 `_contract/2026-12-01_09/D0/design.v0.md` の 8 節):TCP・/v2 の session は取引の間だけ
// テナントの池 {Db, app} から核の接続を借り、I に戻った往復の ReadyForQuery を送り終えて次の message が無ければ返す。
// 試し 1〜16(○ は壊した build で落ちることを conn-c1-mutants.sh が見る)。試しは前段 a を limits を替えて起こし直し、
// 終わりに既定へ戻す。合否は性質で縛る(数の線は置かない。数は「測り」の行に出すだけ)。待つのは条件が成るまで。
//
//   node ws_conn.mjs [試しの番号の正規表現]   env:FRONT_A、CLUSTER、DLEAM_CI_DIR
import { strictEqual, ok, deepStrictEqual } from 'node:assert/strict';
import { writeFileSync, mkdirSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import ws from 'ws';
import { spawn } from 'node:child_process';
import { driver, step, done, rejectsCode, sleep, restartFront, portA, rawSession, wire, sqlOn, sh, meterRows, cluster } from './ws_common.mjs';

const only = new RegExp(process.argv[2] ?? '.');
const T = n => only.test(String(n));
const ciDir = process.env.DLEAM_CI_DIR ?? fileURLToPath(new URL('../../.ci', import.meta.url));

// ---------------------------------------------------------------- テナント(c1_000〜c1_199、持ち主 t_c1)
const ROLE = 't_c1', PASS = 'c1-pass', NT = 200;
const dbName = i => `c1_${String(i).padStart(3, '0')}`;
if (sqlOn('a', `select count(*) from pg_roles where rolname = '${ROLE}'`) === '0') {
  sqlOn('a', `create role ${ROLE} login password '${PASS}'`);
}
const have = new Set(sqlOn('a', "select string_agg(datname, ',') from pg_database where datname like 'c1\\_%'").split(','));
for (let i = 0; i < NT; i++) if (!have.has(dbName(i))) sqlOn('a', `create database ${dbName(i)} owner ${ROLE}`);
const url = (i = 0, pass = PASS, role = ROLE) => `postgresql://${role}:${pass}@127.0.0.1:${portA}/${dbName(i)}`;
// 前段の核の接続(c1 のテナントの database、client backend)
const frontConns = (like = 'c1\\_%') => Number(sqlOn('a', `select count(*) from pg_stat_activity where datname like '${like}' `
  + "and backend_type = 'client backend' and application_name = 'dleam-front'"));
const waitUntil = async (cond, ms, what) => {
  const deadline = Date.now() + ms;
  for (;;) {
    const v = await cond();
    if (v) return v;
    if (Date.now() > deadline) throw new Error(`timed out waiting for ${what}`);
    await sleep(100);
  }
};

// 台 a の Postgres に superuser の psql を後ろで流す(application_name = tag。終わりを待つ done)
const bgSql = (tag, text, db = 'postgres') => {
  const p = spawn(cluster, ['sql', 'a', text], { env: { ...process.env, DB: db, PGAPPNAME: tag }, stdio: 'ignore' });
  p.done = new Promise(r => p.on('exit', r));
  return p;
};
// 核の client backend を superuser で数える(数える psql 自身は外す)
const superCount = () => Number(sqlOn('a', "select count(*) from pg_stat_activity where backend_type = 'client backend' "
  + 'and pid <> pg_backend_pid()'));
// 尾の状態の問いだけを待たせる:superuser が view pg_cursors に ACCESS EXCLUSIVE を ms の間持つ(尾の問いの他に
// pg_cursors を読む物は無い)。lock の鍵は database ごとなので、テナントの database で取る。lock を取ったのを見てから返す
const lockCursors = async (ms, db) => {
  const p = bgSql('c1r3-lock', `begin; lock table pg_catalog.pg_cursors in access exclusive mode; select pg_sleep(${ms / 1000}); commit`, db);
  await waitUntil(() => sqlOn('a', "select count(*) from pg_locks where relation = 'pg_catalog.pg_cursors'::regclass "
    + `and database = (select oid from pg_database where datname = '${db}') and mode = 'AccessExclusiveLock' and granted`) === '1',
    5000, 'the lock on pg_cursors');
  return p;
};

const d = await driver('1.1.0');
const client = async (i = 0, opts = {}) => {
  const c = new d.Client({ connectionString: url(i, opts.pass, opts.role) });
  c.errors = [];
  c.on('error', e => c.errors.push(e));
  await c.connect();
  await c.query('select 1');
  return c;
};
const one = async (c, q) => (await c.query(q)).rows[0];

// 既定の limits(試しの間)。core_conns は台の予算 N
const base = { ws_tenant_sessions: 3, concurrency: 2, queue_wait_ms: 2000, tenant_wal_bytes_per_s: 0, idle_in_tx_ms: 5000 };
const restart = extra => restartFront('a', { ...base, ...extra });

// ---------------------------------------------------------------- 1 ○ 遊ぶ session は核の接続を持たない
if (T(1)) {
  // 台の Postgres は max_connections 50(cluster.sh)。認証は session ごとに backend を開くので、10 本ずつ繋ぎ
  // (認証の前の上限 ws_preauth_sessions 16 の内)、台の予算 N = 20 と合わせて 50 の内に収める
  restart({ core_conns: 20 });
  await step('1 ○ 遊ぶ session は核の接続を持たない:100 テナント × 3 session を開いたまま、前段の核の接続 ≤ 台の予算、idle_ms の後は 0', async () => {
    const sessions = [];
    for (let i = 0; i < 300; i += 10) {
      sessions.push(...await Promise.all(Array.from({ length: 10 }, (_, k) => client((i + k) % 100))));
    }
    let peak = 0;
    const t0 = Date.now();
    while (Date.now() - t0 < 10000) { peak = Math.max(peak, frontConns()); await sleep(250); }
    console.log(`     測り:session ${sessions.length}、核の接続の山 ${peak}(予算 20)`);
    ok(peak <= 20, `front core connections ${peak} > budget 20 while ${sessions.length} sessions are idle`);
    // 池の遊び(pool.idle_ms 5 秒)と見回りの後、遊ぶ接続は 0 まで閉じる(session は開いたまま)
    await waitUntil(() => frontConns() === 0, 20000, 'idle pooled connections to close');
    strictEqual(sessions.filter(c => c.errors.length > 0).length, 0, 'sessions stay open');
    await Promise.all(sessions.map(c => c.end()));
  });
}

// ---------------------------------------------------------------- 2 ○ 返す合図
if (T(2)) {
  restart({});
  await step('2 ○ 返す合図:BEGIN; select;(1 秒黙る)COMMIT の間は 1 本を持ち、Parse・Bind の後 500 ms 黙っても同じ接続で Execute・Sync が通る', async () => {
    const c = await client(1);
    await c.query('begin');
    const pid = (await one(c, 'select pg_backend_pid() as p')).p;
    await sleep(1000);
    const held = Number(sqlOn('a', `select count(*) from pg_stat_activity where pid = ${pid} and state = 'idle in transaction'`));
    strictEqual(held, 1, 'the transaction keeps its backend while the client is silent');
    strictEqual((await one(c, 'select pg_backend_pid() as p')).p, pid, 'same backend inside the transaction');
    await c.query('commit');
    await c.end();
    // 拡張の問い:Sync の前は返さない(名の無い portal は同じ接続にしか無い)
    const s = await rawSession({ user: ROLE, database: dbName(1), pass: PASS });
    s.send([wire.parse('select 41 + 1 as n'), wire.bind()]);
    await sleep(500);
    s.send([wire.execute(), wire.sync()]);
    const msgs = await s.until();
    deepStrictEqual(s.errors(msgs), []);
    const row = msgs.find(m => m.type === 'D');
    ok(row && row.body.subarray(6).toString() === '42', `row ${row?.body}`);
    s.close();
  });
}

// ---------------------------------------------------------------- 3 ○ SET の作り直しと漏れなし(両方の順)
const setOrder = async (first, label) => {
  const [a, b] = [await client(2), await client(2)];
  const [x, y] = first === 'a' ? [a, b] : [b, a];
  await x.query("set search_path = c1_custom, public");
  await x.query("select set_config('statement_timeout', '4321', false)");
  await x.query("set app.t = 'a'");
  // 同じテナントの別の session(池の枠 1 なので同じ接続を借りる)は、前の借り手の値を見ない
  const seen = await one(y, "select current_setting('search_path') as sp, current_setting('statement_timeout') as st, "
    + "current_setting('app.t', true) as t");
  ok(!seen.sp.includes('c1_custom'), `${label}: search_path leaked: ${seen.sp}`);
  ok(seen.st !== '4321ms', `${label}: statement_timeout leaked: ${seen.st}`);
  ok(seen.t === null || seen.t === '', `${label}: placeholder leaked: ${seen.t}`);
  // 置いた session の次の取引で値が在る(作り直し)
  const mine = await one(x, "select current_setting('search_path') as sp, current_setting('statement_timeout') as st, "
    + "current_setting('app.t', true) as t");
  ok(mine.sp.includes('c1_custom'), `${label}: search_path not restored: ${mine.sp}`);
  strictEqual(mine.st, '4321ms', `${label}: statement_timeout not restored`);
  // 素の PG では placeholder は pg_settings に出ない(核は K1 の dleam_session_gucs() で取る)
  console.log(`     ${label}: placeholder app.t after the return = ${JSON.stringify(mine.t)}(素の PG では xfail)`);
  await Promise.all([a.end(), b.end()]);
};
if (T(3)) {
  restart({ concurrency: 1 });
  await step('3 ○ SET の作り直しと漏れなし:A が先', () => setOrder('a', 'A first'));
  await step('3 ○ SET の作り直しと漏れなし:B が先', () => setOrder('b', 'B first'));
}

// ---------------------------------------------------------------- 4 ○ 名前付きの文が返しをまたぐ
if (T(4)) {
  restart({ concurrency: 1 });
  await step('4 ○ 名前付きの文が返しをまたぐ(差し込んだ Parse の ParseComplete は client に見せない)と lib/pq の名の無い文', async () => {
    const a = await rawSession({ user: ROLE, database: dbName(3), pass: PASS });
    a.send([wire.parse('select 41 + 1 as n', 's1'), wire.sync()]);
    deepStrictEqual(a.errors(await a.until()), []);
    // 他の session がその接続を使う(池の枠 1)
    const b = await client(3);
    await b.query('select 1');
    await b.end();
    a.send([wire.bind('', 's1'), wire.execute(), wire.sync()]);
    const msgs = await a.until();
    deepStrictEqual(a.errors(msgs), []);
    deepStrictEqual(msgs.map(m => m.type).join(''), '2DCZ', 'no ParseComplete for the injected Parse');
    // Describe(S)も同じ形
    const c = await client(3); await c.query('select 2'); await c.end();
    a.send([wire.describe('s1'), wire.sync()]);
    const dm = await a.until();
    deepStrictEqual(a.errors(dm), []);
    ok(!dm.some(m => m.type === '1'), `describe after the return: ${dm.map(m => m.type).join('')}`);
    // lib/pq:Parse("")+Sync の後に Bind("")+Execute+Sync(間に他の session)
    a.send([wire.parse('select 7 as n', ''), wire.sync()]);
    deepStrictEqual(a.errors(await a.until()), []);
    const e = await client(3); await e.query('select 3'); await e.end();
    a.send([wire.bind('', ''), wire.execute(), wire.sync()]);
    const um = await a.until();
    deepStrictEqual(a.errors(um), []);
    deepStrictEqual(um.map(m => m.type).join(''), '2DCZ');
    a.close();
  });
}

// ---------------------------------------------------------------- 5 ○ session の advisory lock
if (T(5)) {
  restart({});
  await step('5 ○ session の advisory lock は FATAL 0A000、すぐ別の session が同じ lock を取れる', async () => {
    const a = await client(4);
    const e = await rejectsCode(a.query('select pg_advisory_lock(1)'), '0A000');
    ok(/advisory locks/.test(e.message), e.message);
    // b は取引の lock で見る(session の lock を取れば b も断られる)。a が session の lock を持ったままなら取れない
    const b = await client(4);
    await b.query('begin');
    strictEqual((await one(b, 'select pg_try_advisory_xact_lock(1) as got')).got, true);
    await b.query('commit');
    // 取引の advisory lock は通る
    await b.query('begin'); await b.query('select pg_advisory_xact_lock(2)'); await b.query('commit');
    await b.end();
  });
}

// ---------------------------------------------------------------- 6 一時表
if (T(6)) {
  restart({});
  await step('6 一時表:取引の中で作って使えば通る、取引の外で作れば次の文で 42P01、他の session からは見えない', async () => {
    const a = await client(5);
    await a.query('begin');
    await a.query('create temp table tt (x int)');
    await a.query('insert into tt values (1)');
    strictEqual(Number((await one(a, 'select count(*) as n from tt')).n), 1);
    await a.query('commit');
    await a.query('create temp table tt2 (x int)');
    await rejectsCode(a.query('select * from tt2'), '42P01');
    const b = await client(5);
    await rejectsCode(b.query('select * from tt'), '42P01');
    await Promise.all([a.end(), b.end()]);
  });
}

// ---------------------------------------------------------------- 7 WITH HOLD・SQL の PREPARE
if (T(7)) {
  restart({ concurrency: 1 });
  await step('7 WITH HOLD は FATAL 0A000。SQL の PREPARE が返しをまたいで EXECUTE でき、17 個目が 0A000', async () => {
    const a = await client(6);
    await a.query('begin');
    await a.query('declare c1 cursor with hold for select 1');
    const e = await rejectsCode(a.query('commit'), '0A000');
    ok(/WITH HOLD/.test(e.message), e.message);
    const b = await client(6);
    await b.query('prepare p1 as select 40 + $1::int as n');
    const other = await client(6); await other.query('select 1'); await other.end();
    strictEqual((await one(b, 'execute p1(2)')).n, 42);
    for (let i = 2; i <= 16; i++) await b.query(`prepare p${i} as select ${i} as n`);
    strictEqual((await one(b, 'execute p16')).n, 16);
    await rejectsCode(b.query('prepare p17 as select 17 as n'), '0A000');
  });
}

// ---------------------------------------------------------------- 8 ○ 台の上限
if (T(8)) {
  // 600 本を開いたままにする。台の Postgres は max_connections 50 なので、認証の backend が同時に 10 本を越えないよう
  // 10 本ずつ繋ぎ(認証の前の上限 16 の内)、台の予算 N = 20。メモリの線は 1024MB に広げる:既定の 256MB には CI の台で
  // 約 410 本で届いた(session 1 本 約 0.5MB。見込みの session_bytes 200kB より重い ── 数は results に出す)。この段が
  // 見るのは「台の上限が 11 でなく線から引いた値」で、線で断ることは次の段が見る
  restart({ core_conns: 20, front_mem_line_mb: 1024 });
  await step('8 ○ 台の上限:200 テナントから同時に 600 session(テナント 3)が 53300 も cannot connect も無く繋がる', async () => {
    const res = [];
    for (let i = 0; i < NT * 3; i += 10) {
      res.push(...await Promise.all(Array.from({ length: 10 }, async (_, k) => {
        const c = new d.Client({ connectionString: url((i + k) % NT) });
        c.on('error', () => {});
        try { await c.connect(); await c.query('select 1'); return { c }; } catch (e) { return { c, code: e.code ?? e.message, msg: e.message }; }
      })));
    }
    const bad = res.filter(r => r.code);
    const why = [...new Set(bad.map(r => `${r.code} ${r.msg}`))].join(' / ');
    console.log(`     測り:600 session、断り ${bad.length}(${why || '無し'})、前段の核の接続 ${frontConns()}`);
    deepStrictEqual(bad.map(r => r.code), [], 'no session is refused');
    await Promise.all(res.map(r => r.c.end().catch(() => {})));
  });
  restart({ front_mem_line_mb: 1 });
  await step('8 ○ メモリの線(front_mem_line_mb = 1)を越えていれば、新しい session は 53300', async () => {
    const c = new d.Client({ connectionString: url(7) });
    c.on('error', () => {});
    const e = await rejectsCode(c.connect().then(() => c.query('select 1')), '53300');
    ok(/memory line/.test(e.message), e.message);
  });
}

// ---------------------------------------------------------------- 9 枠の分け合い
if (T(9)) {
  restart({});
  await step('9 枠の分け合い:同じテナントの HTTP 2 本が走る間、/v2 の取引は queue_wait_ms の後 53000', async () => {
    const http = query => fetch(`http://127.0.0.1:${portA}/sql`, {
      method: 'POST',
      headers: { 'Neon-Connection-String': `postgresql://${ROLE}:${PASS}@x/${dbName(8)}`, 'Neon-Raw-Text-Output': 'true' },
      body: JSON.stringify({ query, params: [] }),
    }).then(r => r.status);
    const c = await client(8);
    const running = [http('select pg_sleep(3)'), http('select pg_sleep(3)')];
    await waitUntil(() => Number(sqlOn('a', `select count(*) from pg_stat_activity where datname = '${dbName(8)}' `
      + "and wait_event = 'PgSleep'")) === 2, 3000, 'two HTTP requests running');
    const t0 = performance.now();
    await rejectsCode(c.query('select 1'), '53000');
    ok(performance.now() - t0 >= 1900, `refused after ${Math.round(performance.now() - t0)} ms`);
    deepStrictEqual(await Promise.all(running), [200, 200]);
    strictEqual((await one(c, 'select 5 as n')).n, 5);
    await c.end();
  });
}

// ---------------------------------------------------------------- 10 ○ 台の予算の LRU
if (T(10)) {
  restart({ core_conns: 10 });
  await step('10 ○ 台の予算の LRU:N = 10 で 30 テナントに順に打ち、前段の核の接続の山 ≤ 10 + 借りている数', async () => {
    const sessions = [];
    for (let i = 0; i < 30; i++) sessions.push(await client(10 + i));
    let peak = 0, stop = false;
    const sampler = (async () => { while (!stop) { peak = Math.max(peak, frontConns()); await sleep(50); } })();
    const errs = [];
    for (let round = 0; round < 2; round++) {
      for (const c of sessions) {
        try { await c.query('select 1'); } catch (e) { errs.push(e.code ?? e.message); }
      }
    }
    stop = true; await sampler;
    console.log(`     測り:30 テナント × 2 巡、核の接続の山 ${peak}(N = 10、順に打つので借りている数は 1)`);
    deepStrictEqual(errs, [], 'no transaction is refused (the LRU idle connection is closed instead)');
    ok(peak <= 11, `front core connections ${peak} > 10 + 1`);
    await Promise.all(sessions.map(c => c.end()));
  });
}

// ---------------------------------------------------------------- 11 cancel
if (T(11)) {
  restart({ concurrency: 1 });
  const cancel = (pid, key) => new Promise(res => {
    const s = new ws(`ws://127.0.0.1:${portA}/v2`);
    s.on('open', () => {
      const b = Buffer.alloc(16);
      b.writeInt32BE(16, 0); b.writeInt32BE(80877102, 4); b.writeUInt32BE(pid, 8); b.writeUInt32BE(key, 12);
      s.send(b);
    });
    s.on('close', res); s.on('error', res);
  });
  await step('11 cancel:借りている接続の文を止める。遊ぶ session への cancel は何もしない。pg_backend_pid が替わっても効く', async () => {
    const a = await rawSession({ user: ROLE, database: dbName(9), pass: PASS });
    const k = a.first.find(m => m.type === 'K');
    const [pid, key] = [k.body.readUInt32BE(0), k.body.readUInt32BE(4)];
    // 遊ぶ間の cancel は何もしない(session は続く)
    await cancel(pid, key);
    a.send(wire.query('select pg_backend_pid()'));
    deepStrictEqual(a.errors(await a.until()), []);
    // 他の session が間に接続を使う
    const b = await client(9); await b.query('select 1'); await b.end();
    a.send(wire.query('select pg_sleep(5)'));
    await waitUntil(() => Number(sqlOn('a', `select count(*) from pg_stat_activity where datname = '${dbName(9)}' `
      + "and wait_event = 'PgSleep'")) === 1, 3000, 'the sleep to start');
    await cancel(pid, key);
    const msgs = await a.until(4000);
    strictEqual(a.errors(msgs)[0]?.C, '57014', `cancel: ${JSON.stringify(a.errors(msgs))}`);
    a.close();
  });
}

// ---------------------------------------------------------------- 12 計量:借りの時間・台の数の採り・上乗せ
// lease_us・return_us(meter.request)と meter.conn_sample(設計 D0 の 2.1 節)。du.mjs の同じ問いの突き合わせは run.sh の段 du
// (/v2 の取引も借りて返す形で流れ、前段の DU が EXPLAIN から手で数えた DU と合う)
if (T(12)) {
  restart({});
  await step('12 計量:/v2 の取引の行に lease_us・return_us が入る(返した往復の行。借りの時間は後始末を含む)', async () => {
    const mark = sqlOn('a', "select coalesce(max(at), '-infinity')::text from meter.request", 'dleam_meter');
    const c = await client(12);
    for (let i = 0; i < 5; i++) await c.query('select 1');
    // 取引の中の往復は返さない:begin・select・commit の 1 取引の行も、返した往復(commit)の行として 1 つ
    await c.query('begin'); await c.query('select 2'); await c.query('commit');
    await c.end();
    const rows = await waitUntil(() => {
      const r = meterRows(`select lease_us, return_us, kind from meter.request where database = '${dbName(12)}' and interface = 'ws'
                           and authed and at > '${mark}'`);
      // client() の select 1 + 5 + 取引 1。借りの時間は返した時に後から UPDATE で足す(便 C1r3)ので、足されるまで待つ
      return r.length >= 7 && r.every(x => x.lease_us !== null) ? r : null;
    }, 15000, 'meter.request の /v2 の行');
    for (const r of rows) {
      ok(r.lease_us !== null && r.return_us !== null, `lease_us・return_us が無い行 ${JSON.stringify(r)}`);
      ok(r.lease_us >= r.return_us, `借りの時間が後始末より短い ${JSON.stringify(r)}`);
    }
    strictEqual(rows.filter(r => r.kind === 'interactive').length, 1, JSON.stringify(rows));
    const ls = rows.map(r => Number(r.lease_us)).sort((a, b) => a - b), rs = rows.map(r => Number(r.return_us)).sort((a, b) => a - b);
    console.log(`     測り:/v2 の lease_us 中央 ${ls[ls.length >> 1]} us・最大 ${ls.at(-1)} us、return_us 中央 ${rs[rs.length >> 1]} us・最大 ${rs.at(-1)} us(${rows.length} 行)`);
  });
  await step('12 計量:HTTP の /sql の行にも lease_us・return_us が入る', async () => {
    const res = await fetch(`http://127.0.0.1:${portA}/sql`, {
      method: 'POST',
      headers: { 'Neon-Connection-String': url(12), 'Neon-Raw-Text-Output': 'true', 'Neon-Array-Mode': 'true' },
      body: JSON.stringify({ query: 'select 1', params: [] }),
    });
    strictEqual(res.status, 200, await res.text());
    const id = res.headers.get('dleam-request-id');
    const [r] = await waitUntil(() => {
      const x = meterRows(`select lease_us, return_us from meter.request where request_id = '${id}'`);
      return x.length ? x : null;
    }, 15000, `meter.request の ${id}`);
    ok(r.lease_us !== null && r.return_us !== null, JSON.stringify(r));
    ok(r.lease_us >= r.return_us, JSON.stringify(r));
  });
  await step('12 計量:meter.conn_sample に台の数が 10 秒ごとに入る(貸している・遊ぶ・client の session・核の session)', async () => {
    const c = await client(13);
    const mark = sqlOn('a', "select now()::text", 'dleam_meter');
    // client の session を 1 つ開いたままの間に採った行(採りは 10 秒ごと、前段 a・b がそれぞれ書く)。a の行に開いた session が出るまで待つ
    const rows = await waitUntil(() => {
      const r = meterRows(`select node, lent, idle, third, listen, client_sessions, queued, core_sessions, core_at >= at as later
                           from meter.conn_sample where at > '${mark}' order by at`);
      return r.some(x => x.client_sessions >= 1) ? r : null;
    }, 30000, 'meter.conn_sample の開いた session の行');
    await c.end();
    for (const r of rows) {
      ok(r.later, `核の session の数が書く時に数えられていない ${JSON.stringify(r)}`);
      // 物差し (c) の式の左辺と右辺(核の session ≤ 貸している + 遊ぶ + 内の接続)は T の台で見る。ここは値を出すだけ
      strictEqual(r.third + r.listen, 0, JSON.stringify(r));
    }
    console.log(`     測り:conn_sample ${JSON.stringify(rows.find(x => x.client_sessions >= 1))}`);
  });
  await step('12 ○ 計量:conn_sample.core_sessions は核の client backend を cluster 全体で数える(superuser で数えた値と比べる)', async () => {
    // 核へ直に 8 本(superuser の pg_sleep)を開いておく。書き手の role(dleam_meter)が自分で pg_stat_activity を読むと
    // 見えない backend(backend_type が NULL)。前段の書き手が数えた値が、同じ間に superuser で数えた値の幅に入ること
    const K = 8;
    const holders = Array.from({ length: K }, () => bgSql('c1r3-hold', 'select pg_sleep(60)'));
    try {
      await waitUntil(() => sqlOn('a', "select count(*) from pg_stat_activity where application_name = 'c1r3-hold' "
        + "and wait_event = 'PgSleep'") === String(K), 10000, 'the held backends');
      const mark = sqlOn('a', 'select now()::text', 'dleam_meter');
      const seen = [];
      const rows = await waitUntil(() => {
        seen.push(superCount());
        const r = meterRows(`select node, core_sessions from meter.conn_sample where core_at > '${mark}' order by core_at`);
        // 前段 a・b がそれぞれ書く。a・b の両方の行が出るまで(数えの間に superuser の数を採り続ける)
        return new Set(r.map(x => x.node)).size >= 2 ? r : null;
      }, 30000, 'meter.conn_sample の行');
      seen.push(superCount());
      const lo = Math.min(...seen), hi = Math.max(...seen);
      console.log(`     測り:core_sessions ${rows.map(r => r.core_sessions).join(',')}、superuser の数 ${lo}〜${hi}(直に開いた ${K} 本を含む)`);
      ok(lo >= K, `superuser の数 ${lo} が直に開いた ${K} 本より少ない`);
      // 数えの時刻と superuser の時刻は揃わないので、出入りする短い接続(試しの psql など)の分だけ 2 の幅を置く
      for (const r of rows) {
        ok(r.core_sessions >= lo - 2 && r.core_sessions <= hi + 2,
           `core_sessions ${r.core_sessions} が superuser の数 ${lo}〜${hi} と合わない ${JSON.stringify(r)}`);
      }
    } finally {
      sqlOn('a', "select count(pg_terminate_backend(pid)) from pg_stat_activity where application_name = 'c1r3-hold'");
      await Promise.all(holders.map(p => p.done));
    }
  });
  await step('12 測り:取引の外の 1 文の往復(借りて返す形)の p50・p99', async () => {
    const c = await client(11);
    const ts = [];
    for (let i = 0; i < 200; i++) { const t = performance.now(); await c.query('select 1'); ts.push(performance.now() - t); }
    ts.sort((x, y) => x - y);
    console.log(`     測り:select 1 の往復 p50 ${ts[100].toFixed(2)} ms、p99 ${ts[197].toFixed(2)} ms(200 回、借りて返す)`);
    await c.end();
  });
}

// ---------------------------------------------------------------- 15 ○ 尾の状態の問いの締め切りと fail-closed(便 C1r3)
// 尾の問い(advisory lock・WITH HOLD・LISTEN・PREPARE の断りと GUC の写し)は客の statement_timeout でなく自分の締め切り
// (dleam_ws の STATE_QUERY_TIMEOUT_MS = 3 秒)で流す。答えない時は session を FATAL で閉じる。尾だけを待たせるのに、
// superuser が view pg_cursors を lock する(尾の問いの 3 列目が読む)
if (T(15)) {
  restart({});
  await step('15 ○ 尾の問いは自分の締め切りで流す:客の statement_timeout 50ms の下で尾が lock を約 1.5 秒待っても、session の advisory lock は FATAL 0A000', async () => {
    const a = await client(15);
    await a.query("set statement_timeout = '50ms'");
    const holder = await lockCursors(1500, dbName(15));
    const t0 = Date.now();
    const e = await rejectsCode(a.query('select pg_advisory_lock(15)'), '0A000');
    ok(/advisory locks/.test(e.message), e.message);
    const waited = Date.now() - t0;
    console.log(`     測り:尾が lock を待った往復 ${waited} ms(客の statement_timeout 50ms)`);
    ok(waited >= 300, `尾の問いが lock を待たずに答えた(${waited} ms)。pg_cursors の lock が尾に効いていない`);
    await holder.done;
    // 断りの前に DISCARD ALL で白紙に戻して返すので、別の session が同じ lock を取れる
    const b = await client(15);
    strictEqual((await one(b, 'select pg_try_advisory_xact_lock(15) as got')).got, true);
    // 客の statement_timeout は写されて、次の取引(別の接続でもよい)でも効く
    await b.query("set statement_timeout = '50ms'");
    await rejectsCode(b.query('select pg_sleep(1)'), '57014');
    await b.end();
  });
  await step('15 ○ 尾の問いが答えない時は session を FATAL XX000 で閉じる(fail-closed):尾が締め切り 3 秒を越えて lock を待つ', async () => {
    const a = await client(15);
    const holder = await lockCursors(6000, dbName(15));
    const t0 = Date.now();
    const e = await rejectsCode(a.query('select pg_advisory_lock(16)'), 'XX000');
    ok(/session state/.test(e.message), e.message);
    console.log(`     測り:FATAL まで ${Date.now() - t0} ms`);
    await holder.done;
    // 閉じる前に返した接続は白紙(advisory lock は放されている)
    const b = await client(15);
    strictEqual((await one(b, 'select pg_try_advisory_xact_lock(16) as got')).got, true);
    await b.end();
  });
}

// ---------------------------------------------------------------- 16 ○ 取引の行は取引の終わりで書く(便 C1r3)
// 借りの時間(lease_us・return_us)は返した時に UPDATE で足す。返す前に session が落ちても取引の行は残る
if (T(16)) {
  restart({});
  await step('16 ○ 取引の行は取引の終わりで書く:返さずに次の取引を流している(pipeline、核の接続を持ったまま)間に、前の取引の行が meter.request にある', async () => {
    const db = dbName(16);
    const mark = sqlOn('a', "select coalesce(max(at), '-infinity')::text from meter.request", 'dleam_meter');
    const s = await rawSession({ user: ROLE, database: db, pass: PASS });
    // 2 つの問いを 1 度に送る:1 つ目の往復の終わりで cbuf に次が有るので、接続を返さずに 2 つ目(6 秒眠る)を流す
    s.send([wire.query('select 16'), wire.query('select pg_sleep(6)')]);
    deepStrictEqual(s.errors(await s.until()), []);
    const rows = await waitUntil(() => {
      const r = meterRows(`select statements, result, lease_us, return_us from meter.request where database = '${db}'
                           and interface = 'ws' and authed and at > '${mark}'`);
      return r.length >= 1 ? r : null;
    }, 4000, '1 つ目の取引の行(2 つ目の取引が核の接続を持っている間)');
    // 行が出た時、2 つ目の取引はまだ同じ接続で眠っている(返していない)
    strictEqual(sqlOn('a', `select count(*) from pg_stat_activity where datname = '${db}' and wait_event = 'PgSleep'`), '1');
    strictEqual(rows.length, 1, JSON.stringify(rows));
    // pipeline で返さなかった行は借りの時間が NULL
    ok(rows[0].lease_us === null && rows[0].return_us === null, JSON.stringify(rows));
    // 借りたまま session を落とす:眠っている取引の行(abandoned)が残り、閉じるまでの時間が lease_us に足される
    s.close();
    const all = await waitUntil(() => {
      const r = meterRows(`select result, lease_us, return_us from meter.request where database = '${db}'
                           and interface = 'ws' and authed and at > '${mark}' and result = 'abandoned'`);
      return r.length === 1 && r[0].lease_us !== null ? r : null;
    }, 10000, '借りたまま閉じた取引の行と借りの時間');
    strictEqual(all[0].return_us, null, JSON.stringify(all));
  });
}

// ---------------------------------------------------------------- 14 password を回す
if (T(14)) {
  restart({});
  await step('14 password を回す:forget_role の後、開いている session の次の取引は新しい接続の SCRAM で 28P01 の FATAL', async () => {
    const role = 't_c1rot', db = dbName(12);
    if (sqlOn('a', `select count(*) from pg_roles where rolname = '${role}'`) === '0') sqlOn('a', `create role ${role} login`);
    sqlOn('a', `alter role ${role} password 'rot-1'`);
    sqlOn('a', `grant connect on database ${db} to ${role}`);
    const a = await client(12, { role, pass: 'rot-1' });
    sqlOn('a', `alter role ${role} password 'rot-2'`);
    // 前段の forget_dir に知らせを置く(infra/tenant-role.sh rotate と同じ形)
    mkdirSync(`${ciDir}/forget-a`, { recursive: true });
    writeFileSync(`${ciDir}/forget-a/${role}.${Date.now()}`, `${db}\n${role}\n`);
    await waitUntil(() => Number(sqlOn('a', `select count(*) from pg_stat_activity where usename = '${role}'`)) === 0,
                    5000, 'the forgotten role connections to close');
    await rejectsCode(a.query('select 1'), '28P01');
    const b = await client(12, { role, pass: 'rot-2' });
    await b.query('select 1');
    await b.end();
  });
}

restartFront('a', {});
done('ws-conn');
