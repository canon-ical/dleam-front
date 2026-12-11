// 便 C9(契約 2026-12-01_09、設計 `_contract/2026-12-01_09/D2/design.v1.md` の 2.4・1.5 節と 6 節「C9」):
// 認証の道の問いを減らす(C1 の道で stats_baseline と DISCARD ALL を流さない)と、核の接続の閉じで N の 1 本を返す時機
// (X と shutdown(write) の後、核が閉じるのを limits.drain_ms まで待ってから接続のプロセスを終える)。
// 試し 1〜6(○ は壊した build で落ちることを c9-mutants.sh が見る。7 = 既存の段は run.sh が流す)。
//
// 前段の中の数(dleam_pool:counts/0)は ws_c4.mjs と同じく、前段を Erlang の分散(-name)で起こし、隠れた node から rpc で読む。
// 合否は性質で縛る(数の線は置かない。数は「測り」の行に出すだけ)。待つのは条件が成るまで。
//
//   node ws_c9.mjs [試しの番号の正規表現]   env:FRONT_A、CLUSTER、DLEAM_CI_DIR
import { strictEqual, ok } from 'node:assert/strict';
import { spawn, execFileSync } from 'node:child_process';
import { readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { driver, step, done, sleep, restartFront, portA, rawSession, wire, sqlOn, sh, meterRows } from './ws_common.mjs';

const only = new RegExp(process.argv[2] ?? process.env.C9_ONLY ?? '^[1-6]$');
const T = n => only.test(String(n));
const ciDir = process.env.DLEAM_CI_DIR ?? fileURLToPath(new URL('../../.ci', import.meta.url));

// ---------------------------------------------------------------- 前段の node へ rpc(ws_c4.mjs と同じ形)
const FRONT_NODE = 'c9a@127.0.0.1', COOKIE = 'dleamc9';
const LOOP = `F = '${FRONT_NODE}', L = fun L() -> case io:get_line("") of eof -> halt(); Line ->
  [Id, Src] = string:split(string:trim(Line), "\\t"),
  R = try {ok, Ts, _} = erl_scan:string(Src), {ok, Es} = erl_parse:parse_exprs(Ts),
          {value, V, _} = erl_eval:exprs(Es, [{'F', F}]), V
      catch C:E -> {error, C, E} end,
  io:format("~s\\t~0p~n", [Id, R]), L() end end, L().`;
const fe = (() => {
  let child, buf = '', seq = 0;
  const pend = new Map();
  const start = () => {
    child = spawn('erl', ['-name', 'c9t@127.0.0.1', '-setcookie', COOKIE, '-hidden', '-noshell', '-eval', LOOP],
      { stdio: ['pipe', 'pipe', 'inherit'] });
    child.stdout.setEncoding('utf8');
    child.stdout.on('data', d => {
      buf += d;
      for (let i; (i = buf.indexOf('\n')) >= 0;) {
        const line = buf.slice(0, i); buf = buf.slice(i + 1);
        const t = line.indexOf('\t');
        const p = t > 0 && pend.get(line.slice(0, t));
        if (p) { pend.delete(line.slice(0, t)); p(line.slice(t + 1)); }
      }
    });
  };
  return {
    call: expr => new Promise(r => {
      if (!child) start();
      const id = String(++seq);
      pend.set(id, r);
      child.stdin.write(`${id}\t${expr.replace(/\s*\n\s*/g, ' ')}.\n`);
    }),
    stop: () => child?.stdin.end(),
  };
})();
const rpc = (m, f, a = '[]') => fe.call(`rpc:call(F, ${m}, ${f}, ${a}, 5000)`);
const counts = async () => {
  const r = await rpc('dleam_pool', 'counts');
  const g = k => Number((String(r).match(new RegExp(`${k} => (\\d+)`)) ?? [])[1]);
  return { conns: g('conns'), internal: g('internal'), auth: g('auth') };
};
// 池と認証の分(内の接続を除く。ws_c4.mjs の conns() と同じ)
const conns = async () => { const c = await counts(); return c.conns - c.internal; };

// ---------------------------------------------------------------- テナント(c9_000〜c9_009、持ち主 t_c9)
const ROLE = 't_c9', PASS = 'c9-pass', NT = 10;
const dbName = i => `c9_${String(i).padStart(3, '0')}`;
if (sqlOn('a', `select count(*) from pg_roles where rolname = '${ROLE}'`) === '0') {
  sqlOn('a', `create role ${ROLE} login password '${PASS}'`);
}
const have = new Set(sqlOn('a', "select string_agg(datname, ',') from pg_database where datname like 'c9\\_%'").split(','));
for (let i = 0; i < NT; i++) if (!have.has(dbName(i))) sqlOn('a', `create database ${dbName(i)} owner ${ROLE}`);
// 試し 3:t_c9 が member の role(startup の `options=-c role=…` で SET ROLE する先。login しない)
const SUBROLE = 'c9_sub';
if (sqlOn('a', `select count(*) from pg_roles where rolname = '${SUBROLE}'`) === '0') sqlOn('a', `create role ${SUBROLE} nologin`);
sqlOn('a', `grant ${SUBROLE} to ${ROLE}`);
// 試し 1・2 は核の log(log_statement = all)で、その backend に流れた文を数える。database の設定は backend の始まりで効く
for (const i of [1, 2]) sqlOn('a', `alter database ${dbName(i)} set log_statement = 'all'`);
const url = (i, role = ROLE, pass = PASS) => `postgresql://${role}:${pass}@127.0.0.1:${portA}/${dbName(i)}`;
// 前段の核の接続(c9 のテナントの database、client backend、role t_c9)
const frontConns = (like = 'c9\\_%') => Number(sqlOn('a', `select count(*) from pg_stat_activity where datname like '${like}' `
  + `and backend_type = 'client backend' and usename = '${ROLE}'`));
const frontPids = db => sqlOn('a', `select coalesce(string_agg(pid::text, ',' order by pid), '') from pg_stat_activity `
  + `where datname = '${db}' and backend_type = 'client backend' and usename = '${ROLE}'`).split(',').filter(Boolean).map(Number);
const waitUntil = async (cond, ms, what) => {
  const deadline = Date.now() + ms;
  for (;;) {
    const v = await cond();
    if (v) return v;
    if (Date.now() > deadline) throw new Error(`timed out waiting for ${what}`);
    await sleep(100);
  }
};
// 100 ms ごとに数を採る(stop で止めて標本を返す)
const sampler = fn => {
  const samples = [];
  let on = true;
  const run = (async () => { while (on) { samples.push(await fn()); await sleep(100); } })();
  const stop = async () => { on = false; await run; return samples; };
  stop.samples = samples;
  return stop;
};
// 核の log の文(log_statement = all)を pid ごとに
const logOf = () => readFileSync(`${ciDir}/a.log`, 'utf8').split('\n')
  .map(l => l.match(/\[(\d+)\] LOG:  statement: (.*)$/)).filter(Boolean).map(m => ({ pid: Number(m[1]), text: m[2] }));

const d = await driver('1.1.0');
const client = async (i, opts = {}) => {
  const c = new d.Client({ connectionString: url(i, opts.role, opts.pass) });
  c.errors = [];
  c.on('error', e => c.errors.push(e));
  await c.connect();
  if (opts.query) await c.query('select 1');
  return c;
};

const base = { concurrency: 2, queue_wait_ms: 2000, tenant_wal_bytes_per_s: 0, idle_in_tx_ms: 5000, core_conns: 40 };
const restart = (extra = {}, env = {}) => {
  sh(['front', 'a', 'stop']);
  sh(['front', 'a', 'start'], { DLEAM_CI_LIMITS: JSON.stringify({ ...base, ...extra }),
    ERL_FLAGS: `-name ${FRONT_NODE} -setcookie ${COOKIE}`, ...env });
};
// 認証の backend が池へ入り終えた(registry の認証の 1 本が無い)
const adopted = async what => waitUntil(async () => (await counts()).auth === 0, 10000, `${what}: the auth backend to move into the pool`);
// その database の前段の backend が n 本になり、認証の 1 本が無い(driver の connect は pipeline で認証の終わりより先に返る)
const adoptedN = async (db, n, what) => waitUntil(async () => frontPids(db).length === n && (await counts()).auth === 0, 10000,
  `${what}: ${n} backends on ${db} with no auth backend in flight`);
// その database の前段の接続を全部閉じ、核の側も 0 に
const flushDb = async db => {
  strictEqual(await rpc('dleam_pool', 'flush_all'), 'ok');
  await waitUntil(() => frontConns(db) === 0, 15000, `${db}: the flushed connections to close`);
};

restart();
const engine = String(await rpc('dleam_engine', 'get'));
console.log(`     (engine ${engine})`);

// ---------------------------------------------------------------- 1 ○ 認証の後の問いの数
if (T(1)) {
  const db = dbName(1);
  await step('1 ○ 認証の後の問い:1 本の認証で核に流れる問いは session_checks と backend_cpu(素の台は /proc なので session_checks だけ)。stats_baseline・DISCARD ALL は流れない', async () => {
    await flushDb(db);
    const s = await rawSession({ user: ROLE, database: db, pass: PASS });
    try {
      await adopted('1');
      const [pid] = frontPids(db);
      ok(pid, 'the auth backend is in pg_stat_activity');
      // 客の最初の文(借りる時の頭の前まで)を印にする
      s.send(wire.query("select 'c9-q1-mark' as k"));
      strictEqual(s.errors(await s.until()).length, 0);
      await waitUntil(() => logOf().some(l => l.pid === pid && l.text.includes("'c9-q1-mark'")), 5000, 'the mark in the log');
      const mine = logOf().filter(l => l.pid === pid);
      // 客の文の直前の 2 つが借りる時の頭(温めと書き切り・起点の読み。この session は startup の項目も PREPARE も持たない)。
      // その前までが認証の問い(認証の stats_baseline は頭の 2 つと同じ字なので、字でなく位置で分ける)
      const mark = mine.findIndex(l => l.text.includes("'c9-q1-mark'"));
      const head = mine.slice(mark - 2, mark).map(l => l.text);
      const auth = mine.slice(0, mark - 2).map(l => l.text);
      console.log(`     測り:認証の問い ${auth.length} 個 ${JSON.stringify(auth.map(t => t.slice(0, 60)))}`);
      ok(mark >= 2 && head[0].includes('pg_stat_force_next_flush') && head[1].includes('pg_stat_get_backend_wal')
        && !head[1].includes('pg_stat_force_next_flush'), `the lease head ran on the auth backend (pid ${pid}): ${JSON.stringify(mine.map(l => l.text.slice(0, 60)))}`);
      strictEqual(auth.length, engine === 'core' ? 2 : 1, `queries on the auth backend before the first lease: ${JSON.stringify(auth)}`);
      ok(auth[0].includes('pg_is_in_recovery'), `the first is session_checks: ${auth[0]}`);
      ok(!auth.some(t => t.includes('DISCARD ALL') || t.includes('pg_stat_get_backend_wal')), `no stats_baseline nor DISCARD ALL: ${JSON.stringify(auth)}`);
    } finally {
      s.close();
    }
  });
}

// ---------------------------------------------------------------- 2 ○ DU(両方の順)
if (T(2)) {
  const db = dbName(2);
  await step('2 ○ DU:認証の直後の backend を同じ session が借りる順と別の session が借りる順の両方で、最初の取引の pages・wal_bytes が使い回しの取引と同じ(認証の問いの統計が客に乗らない)', async () => {
    const mark = meterRows("select coalesce(max(at), '-infinity')::text as m from meter.request")[0].m;
    const q = k => `select 'c9-du-${k}' as k, pg_backend_pid() as p`;
    const pidOf = async (c, k) => (await c.query(q(k))).rows[0].p;
    // 同じ session:認証の backend を池へ入れた直後に、その session が借りる(1)・使い回す(2)
    await flushDb(db);
    const c1 = await client(2);
    await adoptedN(db, 1, '2 same');
    const [auth1] = frontPids(db);
    const p1 = await pidOf(c1, 1);
    const p2 = await pidOf(c1, 2);
    // 別の session:c2 の backend を捨て、c3 の認証の backend を池へ入れた直後に c2 が借りる(3)・使い回す(4)
    const c2 = await client(2);
    await adoptedN(db, 2, '2 other (c2)');
    await c1.end();
    await flushDb(db);
    const c3 = await client(2);
    await adoptedN(db, 1, '2 other (c3)');
    const [auth3] = frontPids(db);
    const p3 = await pidOf(c2, 3);
    const p4 = await pidOf(c2, 4);
    await Promise.all([c2.end(), c3.end()]);
    console.log(`     測り:pid 認証 ${auth1} → 1 ${p1}・2 ${p2}、認証(c3)${auth3} → 3(c2)${p3}・4 ${p4}`);
    ok(p1 === auth1 && p2 === auth1, 'the same session leases its own auth backend');
    ok(p3 === auth3 && p4 === auth3 && auth3 !== auth1, "the other session leases c3's auth backend");
    const rows = await waitUntil(() => {
      const r = meterRows(`select pages, wal_bytes, wal_fpi, du from meter.request where database = '${db}' and interface = 'ws' and at > '${mark}' order by at`);
      return r.length >= 4 && r;
    }, 10000, 'four meter rows');
    console.log(`     測り:${JSON.stringify(rows)}`);
    ok(rows.every(r => r.pages !== null && r.wal_bytes !== null), `DU sources are recorded: ${JSON.stringify(rows)}`);
    // 認証の直後の借り(1・3)は使い回し(2・4)と同じ ── 起点は借りる時の頭の force flush の後
    const same = (a, b) => a.pages === b.pages && a.wal_bytes === b.wal_bytes && a.wal_fpi === b.wal_fpi;
    ok(same(rows[0], rows[1]), `same session: the first lease differs from the reuse: ${JSON.stringify(rows.slice(0, 2))}`);
    ok(same(rows[2], rows[3]), `other session: the first lease differs from the reuse: ${JSON.stringify(rows.slice(2, 4))}`);
    ok(same(rows[0], rows[2]), `the two orders differ: ${JSON.stringify(rows)}`);
  });
}

// ---------------------------------------------------------------- 3 状態:認証の直後の backend を別の session が借りる
if (T(3)) {
  const db = dbName(3);
  await step('3 ○ 状態:startup の項目(application_name・lock_timeout・statement_timeout・options の role)を持つ session の認証の backend を別の session が借りる → startup の値は残らず current_user は借りた session の login role、prepared statement・一時表も無い', async () => {
    const other = await client(3);
    await adoptedN(db, 1, '3 other');
    const ref = (await other.query("select current_setting('statement_timeout') as st")).rows[0].st;
    await flushDb(db);
    const s = await rawSession({ user: ROLE, database: db, pass: PASS,
      extra: { application_name: 'c9-app', options: `-c lock_timeout=4321 -c role=${SUBROLE}`, statement_timeout: '1234' } });
    try {
      await adoptedN(db, 1, '3 set');
      const [pid] = frontPids(db);
      const r = (await other.query(`select current_setting('application_name') as a, current_setting('lock_timeout') as l,
        current_setting('statement_timeout') as st, current_user as cu, session_user as su, current_setting('role') as r,
        (select count(*) from pg_prepared_statements)::int as ps,
        (select count(*) from pg_class where relnamespace = pg_my_temp_schema())::int as tt, pg_backend_pid() as p`)).rows[0];
      console.log(`     測り:${JSON.stringify(r)}(認証の backend ${pid}、借りる前の statement_timeout ${ref})`);
      strictEqual(r.p, pid, "the other session leases the set session's auth backend");
      strictEqual(r.a, 'dleam-front');
      strictEqual(r.l, '0');
      strictEqual(r.st, ref);
      // role は GUC_NO_RESET_ALL(RESET ALL では戻らない)。池へ入れる時の戻しが SET SESSION AUTHORIZATION DEFAULT・RESET ROLE も流す
      strictEqual(r.cu, ROLE, `the other session runs as its own login role, not the role the set session chose: ${r.cu}`);
      strictEqual(r.su, ROLE);
      strictEqual(r.r, 'none');
      strictEqual(r.ps, 0);
      strictEqual(r.tt, 0);
      // 項目を持つ session は借りるたびに頭で入れ直す
      s.send(wire.query("select current_setting('application_name') || '/' || current_setting('lock_timeout') || '/' || current_user"));
      const m = await s.until();
      strictEqual(s.errors(m).length, 0);
      const row = m.find(x => x.type === 'D');
      ok(row && row.body.toString('utf8').includes(`c9-app/4321ms/${SUBROLE}`), `the set session keeps its settings: ${row?.body}`);
    } finally {
      s.close();
      await other.end();
    }
  });
}

// ---------------------------------------------------------------- 4 ○ N の返し:往復中に前段が閉じる
if (T(4)) {
  const db = dbName(4);
  await step('4 ○ N の返し:pg_sleep(3) を借りて流している間に client が去って前段が接続を閉じる → 毎 100ms の標本で conns() は核の前段の backend の数を下回らない', async () => {
    await flushDb(db);
    await waitUntil(async () => (await conns()) === frontConns(), 15000, 'conns() to match the front backends before the round trip');
    const s = await rawSession({ user: ROLE, database: db, pass: PASS });
    s.send(wire.query("select pg_sleep(3), 'c9-sleep'"));
    await waitUntil(() => sqlOn('a', `select count(*) from pg_stat_activity where datname = '${db}' and state = 'active' and query like '%c9-sleep%'`) === '1',
      5000, 'the sleep to run on the core');
    // 前段の数えを先に読み、核の数を後に読む(核の backend は前段が数えから外す前に居なくなっている)
    const stop = sampler(async () => { const c = await conns(); return { c, pg: frontConns(), t: Date.now() }; });
    await waitUntil(() => stop.samples.length >= 2, 5000, 'two samples before the close');
    const t0 = Date.now();
    s.close();
    await waitUntil(() => frontConns(db) === 0, 15000, 'the core backend to go away');
    await sleep(300);
    const samples = await stop();
    const under = samples.filter(x => x.c < x.pg);
    console.log(`     測り:標本 ${samples.length}、閉じてから核の backend が去るまで ${samples.find(x => x.t > t0 && x.pg < samples[0].pg)?.t - t0} ms、`
      + `conns() の最小 ${Math.min(...samples.map(x => x.c))}、核の最大 ${Math.max(...samples.map(x => x.pg))}`);
    strictEqual(under.length, 0, `conns() below the front backends on the core: ${JSON.stringify(under.slice(0, 5))}`);
  });
}

// ---------------------------------------------------------------- 5 ○ drain_ms の上限
if (T(5)) {
  const db = dbName(5), DRAIN = 3000;
  restart({ drain_ms: DRAIN });
  await step(`5 ○ drain_ms の上限:SIGSTOP した backend の遊ぶ接続を前段が閉じる → 核が閉じなくても drain_ms(${DRAIN})の後に N の 1 本が返る。待つ間、池と registry は答え、同じテナントの文も通る`, async () => {
    const other = await client(5, { query: true });
    const c = await client(5);
    const pid = (await c.query('select pg_backend_pid() as p')).rows[0].p;
    await c.end();
    // 遊ぶ接続 2 本(other・c の物)。c の物を止める
    await waitUntil(async () => frontPids(db).length === 2 && (await counts()).auth === 0, 10000, 'two idle connections');
    // 止める backend を持つ接続のプロセス(dleam_rawconn)を前段の node に覚える。N の 1 本はそのプロセスの終わり('EXIT')で返る
    // (台全体の conns() は他のテナントの遊ぶ接続の掃除でも減るので、返った印にはこのプロセスの終わりを見る)
    strictEqual(await fe.call(`rpc:call(F, erlang, apply, [fun() -> [{_, P}] = ets:lookup(dleam_pools, {<<"${db}">>, app}),
      [C] = [C || C <- maps:keys(maps:get(born, sys:get_state(P))), case dleam_rawconn:info(C) of #{be_pid := ${pid}} -> true; _ -> false end],
      persistent_term:put(c9_stopped_conn, C) end, []], 5000)`), 'ok');
    const stoppedConnAlive = async () =>
      (await fe.call('rpc:call(F, erlang, apply, [fun() -> is_process_alive(persistent_term:get(c9_stopped_conn)) end, []], 5000)')) === 'true';
    ok(await stoppedConnAlive(), 'the connection process of the stopped backend');
    process.kill(pid, 'SIGSTOP');
    let returnedMs, alive, during;
    try {
      // 前段の数えを核の数の前と後に読み、大きい方を使う(試し 6 と同じ:開く時・閉じる時の読みの入れ違いを越えと見ない)。
      // 止めた接続のプロセスが生きているかは後の数えの後に読む(その時に生きていれば、両方の数えに入っている)
      const stop = sampler(async () => {
        const c1 = await conns(), pg = frontConns(), c2 = await conns(), alive = await stoppedConnAlive();
        return { c: Math.max(c1, c2), pg, alive, t: Date.now() };
      });
      const t0 = Date.now();
      strictEqual(await rpc('dleam_pool', 'flush_all'), 'ok');
      // 待つ間:池(stats)と registry(counts)が答え、同じテナントの文が新しい接続で通る
      const st = await rpc('dleam_pool', 'stats');
      ok(!String(st).includes('timeout') && String(st).includes('c9_005'), `pool stats answer while draining: ${st}`);
      ok(Number.isFinite((await counts()).conns), 'the registry answers while draining');
      strictEqual((await other.query("select 'c9-during' as k")).rows[0].k, 'c9-during');
      during = Date.now() - t0;
      // 止めた backend の 1 本:drain_ms の後に数えから外れる(上限の無い待ちなら外れない)
      await waitUntil(async () => frontPids(db).includes(pid) && !(await stoppedConnAlive()), DRAIN + 7000,
        `the stopped backend's connection process to end after drain_ms`);
      returnedMs = Date.now() - t0;
      alive = frontPids(db).includes(pid);
      await sleep(200);
      const samples = await stop();
      // 止めた接続のプロセスが生きている間は、止めた 1 本も数えに残る。後は止めた 1 本だけが外れる(核には残る)。
      // そのプロセスは池・registry・同じテナントの文が答えた後も待っている(すぐ返す形では、答えより先に終わっている)
      const early = samples.filter(x => x.alive && x.c < x.pg);
      const waited = samples.filter(x => x.alive && x.t - t0 > during);
      const under = samples.filter(x => x.c < x.pg - 1);
      console.log(`     測り:閉じてから N の 1 本が返るまで ${returnedMs} ms、待つ間の他の答え ${during} ms、止めた backend は核に${alive ? '残る' : '無い'}、`
        + `標本 ${samples.length}(生きている間 ${samples.filter(x => x.alive).length}、他が答えた後に生きている ${waited.length})`);
      ok(alive, 'the stopped backend is still on the core when the slot returns');
      strictEqual(early.length, 0, `the slot returned while the connection process was still draining: ${JSON.stringify(early.slice(0, 5))}`);
      ok(waited.length > 0, `the connection process was still draining after the pool, the registry and the tenant answered (${during} ms): ${JSON.stringify(samples.slice(0, 5))}`);
      strictEqual(under.length, 0, `conns() fell below the other backends: ${JSON.stringify(under.slice(0, 5))}`);
      ok(during < returnedMs, `the pool and the registry answered before the drain ended (${during} / ${returnedMs} ms)`);
    } finally {
      process.kill(pid, 'SIGCONT');
      await other.end().catch(() => {});
    }
    await waitUntil(() => !frontPids(db).includes(pid), 10000, 'the stopped backend to exit after SIGCONT');
  });
  restart();
}

// ---------------------------------------------------------------- 6 認証の締め切りで捨てた backend
if (T(6)) {
  const db = dbName(6);
  await step('6 認証の締め切り(核の startup を pre_auth_delay = 6 秒遅らせる。ws_auth_ms 5 秒)→ 57P03、捨てた backend の 1 本は核が閉じるまで N に残る(その backend が核の口の socket を持つ間、前段の数えに残る)', async () => {
    // 前段 a は自分の台の核へ unix socket で繋ぐ(cluster.sh の a_pg)。核の側の受けた socket(local の名が核の socket の path)を
    // 持つ process を ss -p で引く。前段が閉じても backend が閉じるまで残る。この試しの間は psql を流さない(psql も同じ socket)。
    // 数えるのは捨てた backend の 1 本だけ:57P03 の後に見張り(probe_now)が開き直す内の接続は、開き終えてから N に数える
    // (便 CY の決め。pre_auth_delay の間は核の口だけに在る)ので除く。postmaster は accept から fork までの間 socket を持つので除く
    const sockPath = `${sqlOn('a', 'show unix_socket_directories').split(',')[0].trim()}/.s.PGSQL.${sqlOn('a', 'show port')}`;
    const postmaster = readFileSync(`${sqlOn('a', 'show data_directory')}/postmaster.pid`, 'utf8').split('\n')[0].trim();
    const corePids = () => new Set(execFileSync('ss', ['-Hxnp'], { encoding: 'utf8' }).split('\n')
      .filter(l => l.split(/\s+/).includes(sockPath)).flatMap(l => [...l.matchAll(/pid=(\d+)/g)].map(m => m[1]))
      .filter(p => p !== postmaster));
    await waitUntil(async () => (await counts()).auth === 0, 10000, 'no auth backends');
    const base = corePids();
    const B = (await counts()).conns;
    // reload が postmaster に届いた印:postmaster の log の `parameter "pre_auth_delay" changed to "6"`(この試しで足した log の分だけ
    // 見る)。postmaster が設定を読み直した後に fork した backend にだけ効く
    const logFrom = readFileSync(`${ciDir}/a.log`).length;
    sqlOn('a', 'alter system set pre_auth_delay = 6');
    sqlOn('a', 'select pg_reload_conf()');
    let err, samples;
    try {
      await waitUntil(() => readFileSync(`${ciDir}/a.log`).subarray(logFrom).toString('utf8')
        .includes('parameter "pre_auth_delay" changed to "6"'), 10000, 'the postmaster to reload pre_auth_delay = 6');
      // 前段の数えを核の口の前と後に読み、大きい方と比べる(前段は開く前に足し、核が閉じた後に引く。前だけで読むと開く時に、
      // 後だけで読むと閉じる時に、読みの間の入れ違いを越えと見る)
      const stop = sampler(async () => {
        const c1 = (await counts()).conns, pids = [...corePids()].filter(p => !base.has(p)), c2 = (await counts()).conns;
        return { c: Math.max(c1, c2) - B, pids, t: Date.now() };
      });
      const t0 = Date.now();
      err = await rawSession({ user: ROLE, database: db, pass: PASS }).then(s => { s.close(); return null; }, e => e);
      const tEnd = Date.now() - t0;
      // 捨てた backend:session の間(57P03 の前)に核の口に現れた新しい process
      const target = stop.samples.filter(x => x.t - t0 < tEnd).flatMap(x => x.pids)[0];
      ok(target, `the auth backend appeared on the core socket: ${JSON.stringify(stop.samples.slice(0, 5))}`);
      await waitUntil(() => !corePids().has(target), 10000, `the discarded backend ${target} to close`);
      await sleep(300);
      samples = (await stop()).map(x => ({ c: x.c, s: x.pids.includes(target) ? 1 : 0, at: x.t - t0 }));
      const over = samples.filter(x => x.s > x.c);
      const held = samples.filter(x => x.s === 1);
      console.log(`     測り:57P03 まで ${tEnd} ms、捨てた backend ${target} が核の口に居た間 ${held[0]?.at}〜${held.at(-1)?.at} ms、標本 ${samples.length}、`
        + `前段の数えの山 ${Math.max(...samples.map(x => x.c))}、核の口 > 数え の標本 ${over.length}`);
      strictEqual(err?.code, '57P03', `the session fails with 57P03: ${err?.code} ${err?.message}`);
      ok(held.some(x => x.at > tEnd), `the discarded backend stays on the core after the session got 57P03 (${tEnd} ms)`);
      strictEqual(over.length, 0, `the core held the discarded backend while the front had returned it: ${JSON.stringify(over.slice(0, 5))}`);
    } finally {
      sqlOn('a', 'alter system reset pre_auth_delay');
      sqlOn('a', 'select pg_reload_conf()');
    }
  });
}

for (const i of [1, 2]) sqlOn('a', `alter database ${dbName(i)} reset log_statement`);
fe.stop();
restartFront('a', {});
done('ws-c9');
