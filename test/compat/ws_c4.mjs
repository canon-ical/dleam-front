// 便 C4(契約 2026-12-01_09、設計 `_contract/2026-12-01_09/D1/design.v1.md` の 4.1 節と 6 節「C4」):前段の核の接続を
// 1 つの予算 N に数える(池・認証の backend)。N は核の dleam.front_conn_budget(読めなければ limits.core_conns)。
// 池が接続を閉じた直後に畳んで 'EXIT' を受け損ねる予算の漏れを塞ぐ。認証の前の枠は即断らずに待つ。池は追い出しを待たない。
// 試し 1〜8(○ は壊した build で落ちることを c4-mutants.sh が見る。8 は ○ でない)。4p は本番の build で流す(session を開かない分だけ)。
// 便 C4r2(ゲート 2 の P1):9 認証の 1 本の待ちの列、10 池の閉じの守り、11 池が落ちた時の漏れ(どれも ○)。7 は前提を確かめる形に
//
// 前段の中の数(dleam_pool:conns/0・budget/0)は、前段を Erlang の分散(-name)で起こし、試しの側の隠れた node から rpc で読む
// (本番の起こし方には無い。この試しの restart だけが ERL_FLAGS を渡す)。合否は性質で縛る(数の線は置かない。数は「測り」の行に
// 出すだけ)。待つのは条件が成るまで。
//
//   node ws_c4.mjs [試しの番号の正規表現]   env:FRONT_A、CLUSTER、DLEAM_CI_DIR
import { strictEqual, ok } from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { driver, step, done, sleep, restartFront, portA, sqlOn, sh, cluster, meterRows } from './ws_common.mjs';

const only = new RegExp(process.argv[2] ?? process.env.C4_ONLY ?? '^([1-9]|1[01])$');
const T = n => only.test(String(n));
const ciDir = process.env.DLEAM_CI_DIR ?? fileURLToPath(new URL('../../.ci', import.meta.url));

// ---------------------------------------------------------------- 前段の node へ rpc(隠れた node を 1 つ起こして使い回す)
const FRONT_NODE = 'c4a@127.0.0.1', COOKIE = 'dleamc4';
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
    child = spawn('erl', ['-name', 'c4t@127.0.0.1', '-setcookie', COOKIE, '-hidden', '-noshell', '-eval', LOOP],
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
// 便 CY:台の予算 N には前段の内の接続(見張り・計量の書き手・DU の読み・WAL の見張り・台帳)も数わる。試しの conns() は
// 池と認証の分(dleam_pool:counts/0 の conns − internal。1 回の答えの中で揃っている)。核の本物の数 frontConns() と比べる物
const counts = async () => {
  const r = await rpc('dleam_pool', 'counts');
  const g = k => Number((String(r).match(new RegExp(`${k} => (\\d+)`)) ?? [])[1]);
  return { conns: g('conns'), internal: g('internal'), auth: g('auth') };
};
const conns = async () => { const c = await counts(); return c.conns - c.internal; };
const internal = async () => (await counts()).internal;
const budget = async () => Number(await rpc('dleam_pool', 'budget'));
const closeDelay = ms => rpc('persistent_term', 'put', `[dleam_test_rawconn_close_ms, ${ms}]`);

// ---------------------------------------------------------------- テナント(c4_000〜c4_059、持ち主 t_c4)
const ROLE = 't_c4', PASS = 'c4-pass', NT = 60;
const dbName = i => `c4_${String(i).padStart(3, '0')}`;
if (sqlOn('a', `select count(*) from pg_roles where rolname = '${ROLE}'`) === '0') {
  sqlOn('a', `create role ${ROLE} login password '${PASS}'`);
}
const have = new Set(sqlOn('a', "select string_agg(datname, ',') from pg_database where datname like 'c4\\_%'").split(','));
for (let i = 0; i < NT; i++) if (!have.has(dbName(i))) sqlOn('a', `create database ${dbName(i)} owner ${ROLE}`);
const url = (i, role = ROLE, pass = PASS) => `postgresql://${role}:${pass}@127.0.0.1:${portA}/${dbName(i)}`;
// 前段の核の接続(c4 のテナントの database、client backend。認証の backend も application_name = dleam-front)
const frontConns = (like = 'c4\\_%') => Number(sqlOn('a', `select count(*) from pg_stat_activity where datname like '${like}' `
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
// 100 ms ごとに数を採る(stop で止めて標本を返す)
const sampler = fn => {
  const samples = [];
  let on = true;
  const run = (async () => { while (on) { samples.push(await fn()); await sleep(100); } })();
  return async () => { on = false; await run; return samples; };
};

const d = await driver('1.1.0');
const client = async (i, opts = {}) => {
  const c = new d.Client({ connectionString: url(i, opts.role, opts.pass) });
  c.errors = [];
  c.on('error', e => c.errors.push(e));
  await c.connect();
  if (opts.query !== false) await c.query('select 1');
  return c;
};

const base = { concurrency: 2, queue_wait_ms: 2000, tenant_wal_bytes_per_s: 0, idle_in_tx_ms: 5000 };
const restart = (extra, env = {}) => {
  sh(['front', 'a', 'stop']);
  sh(['front', 'a', 'start'], { DLEAM_CI_LIMITS: JSON.stringify({ ...base, ...extra }),
    ERL_FLAGS: `-name ${FRONT_NODE} -setcookie ${COOKIE}`, ...env });
};
// 内の接続の数が落ち着いた値(書き手・DU の読みは最初の書き・読みで開く)。3 秒替わらなければその値(上限 30 秒)
const settledInternal = async () => {
  let last = -1, since = Date.now();
  for (const t0 = Date.now(); Date.now() - t0 < 30000; await sleep(200)) {
    const v = await internal();
    if (v !== last) { last = v; since = Date.now(); } else if (v >= 1 && Date.now() - since >= 3000) return v;
  }
  return last;
};
// 池と認証に N 本を使える形で起こす(便 CY):core_conns = N + 内の接続の数。計量の書き手は最初の記録の書きで接続を開くので、
// 文を 1 つ流してから数える(流さないと試しの最初の文の後に内が 1 本増え、N を越えた分だけ池の遊ぶ接続がもう 1 本追い出される)。
// 起こし直した後も同じく文を 1 つ流し、内の接続がその数に戻るまで待つ(流した文の池の接続は各試しの頭の flush で閉じる)
const warmWriter = async () => { const c = await client(NT - 1); await c.end(); };
const restartN = async (N, extra = {}, env = {}) => {
  restart({ core_conns: 30 });
  await warmWriter();
  const I = await settledInternal();
  restart({ core_conns: N + I, ...extra }, env);
  await warmWriter();
  await waitUntil(async () => (await internal()) >= I, 30000, `internal connections back to ${I}`);
  console.log(`     (内の接続 ${I} 本、core_conns ${N + I})`);
  return I;
};
// 前段の数えと核の本物の数が揃い、両方 0 に戻る(池の遊び 5 秒と見回りの後)
const settledZero = async what => {
  await waitUntil(async () => (await conns()) === 0 && frontConns() === 0, 25000, `${what}: conns() and the front backends to return to 0`);
};
// 前段の数えが核の本物の数と一致する(閉じ・開きの途中でない時)
const settledEqual = async what => {
  await waitUntil(async () => { const c = await conns(); return c === frontConns() && c >= 0; }, 10000,
    `${what}: conns() to match the front backends in pg_stat_activity`);
};

// ---------------------------------------------------------------- 1 ○ 漏れ:借りて broken で返す
if (T(1)) {
  restart({ core_conns: 30 });
  await step('1 ○ 漏れ:50 テナントで、取引の中で閉じる(池へ broken で返す)を 200 回 → conns() が 0 に戻る', async () => {
    let n = 0;
    for (let round = 0; round < 8; round++) {
      // 25 本ずつ(台の予算 30 の内)。テナントは回ごとに 25 個ずらす(50 テナント)
      await Promise.all(Array.from({ length: 25 }, async (_, k) => {
        const c = await client((round % 2) * 25 + k, { query: false });
        await c.query('begin');
        await c.query('select 1');
        // 取引の中で閉じる:session は借りたまま閉じ、池へ broken で返す(池はその接続を閉じる。開いた池はその後すぐ空になる)
        await c.end();
        n++;
      }));
    }
    strictEqual(n, 200);
    await settledZero('after 200 broken returns');
  });
}

// ---------------------------------------------------------------- 2 ○ 借り手の死(両方の順)
const killRound = async (order, round) => {
  const cs = await Promise.all(Array.from({ length: 10 }, (_, k) => client(round % 5 * 10 + k, { query: false })));
  for (const c of cs) { await c.query('begin'); await c.query('select 1'); }
  if (order === 'exit-first') {
    // 接続のプロセス(dleam_rawconn)が先に終わり、池は 'EXIT' を受けてから借り手の 'DOWN' を受ける
    await fe.call(`rpc:call(F, erlang, apply, [fun() -> [exit(C, kill) || {_, P} <- ets:tab2list(dleam_pools),
      {C, _, _, _} <- maps:values(maps:get(busy, sys:get_state(P))), is_pid(C)], ok end, []])`);
  }
  // 借りている session を kill(池は 'DOWN' で接続を閉じる。down-first では閉じた接続の終わりは 300 ms 遅れて届く)
  const killed = Number(await fe.call(`rpc:call(F, erlang, apply, [fun() -> length([exit(P, kill) || P <- dleam_ws_reg:sessions()]) end, []])`));
  strictEqual(killed, 10, `${order}: killed sessions`);
  await settledEqual(`${order} round ${round}`);
};
if (T(2)) {
  const N = 30;
  restart({ core_conns: N });
  await step('2 ○ 借り手の死:借りている session を 200 回 kill → conns() が 0、毎 100ms の標本で核の本物の数 ≤ N、回ごとに一致(畳む前に EXIT が届く順・返した後に畳む順)', async () => {
    const stop = sampler(async () => ({ c: await conns(), pg: frontConns() }));
    try {
      // 返した後に池が畳まれうる順:閉じた接続の終わりを 300 ms 遅らせる(池は 'DOWN' で閉じ、終わりの 'EXIT' を待たずに畳むと漏れる)
      await closeDelay(300);
      for (let r = 0; r < 10; r++) await killRound('down-first', r);
      await closeDelay(0);
      for (let r = 0; r < 10; r++) await killRound('exit-first', r);
    } finally {
      await closeDelay(0);
    }
    const samples = await stop();
    const over = samples.filter(s => s.pg > N);
    console.log(`     測り:標本 ${samples.length}、conns() の最大 ${Math.max(...samples.map(s => s.c))}、核の本物の最大 ${Math.max(...samples.map(s => s.pg))}、`
      + `差の最大 ${Math.max(...samples.map(s => Math.abs(s.c - s.pg)))}`);
    strictEqual(over.length, 0, `front backends above the budget: ${JSON.stringify(over.slice(0, 5))}`);
    ok(samples.every(s => s.c >= 0), 'conns() never negative');
    await settledZero('after 200 kills');
  });
}

// ---------------------------------------------------------------- 3 ○ flush_all の間に借りていた接続が返る
if (T(3)) {
  restart({ core_conns: 30 });
  await step('3 ○ flush_all の間に借りていた 10 本が返る(古い世代として閉じる)→ conns() が核の本物の数と一致し、0 に戻る', async () => {
    try {
      await closeDelay(300);
      for (let r = 0; r < 3; r++) {
        const cs = await Promise.all(Array.from({ length: 10 }, (_, k) => client(r * 10 + k, { query: false })));
        for (const c of cs) { await c.query('begin'); await c.query('select 1'); }
        strictEqual(await rpc('dleam_pool', 'flush_all'), 'ok');
        for (const c of cs) { await c.query('commit'); }
        await settledEqual(`flush round ${r}`);
        for (const c of cs) { strictEqual((await c.query('select 2 as n')).rows[0].n, 2); }
        await Promise.all(cs.map(c => c.end()));
        await settledEqual(`flush round ${r} after end`);
      }
    } finally {
      await closeDelay(0);
    }
    await settledZero('after flush_all');
  });
}

// ---------------------------------------------------------------- 4 ○ N を核から
const budgetFromCore = async (withSessions) => {
  const set = v => { sqlOn('a', v === null ? 'alter system reset dleam.front_conn_budget' : `alter system set dleam.front_conn_budget = '${v}'`); sqlOn('a', 'select pg_reload_conf()'); };
  try {
    await waitUntil(async () => (await budget()) === 30, 5000, 'the budget to start at limits.core_conns 30');
    let cs = [];
    if (withSessions) {
      // 20 テナントの遊ぶ接続(認証の backend が池へ入る)
      cs = await Promise.all(Array.from({ length: 20 }, (_, k) => client(k, { query: false })));
    }
    set(10);
    const t0 = Date.now();
    await waitUntil(async () => (await budget()) === 10, 5000, 'the budget to follow dleam.front_conn_budget = 10');
    console.log(`     測り:GUC を置いてから前段の N が 10 になるまで ${Date.now() - t0} ms(見張りの周期 1 秒)`);
    if (withSessions) {
      // 下がった後:遊ぶ接続から閉じて N の内へ。その後 20 テナントが同時に 0.3 秒の文を流しても、核の本物の数は N の内
      await waitUntil(async () => (await conns()) <= 10 && frontConns() <= 10, 5000, 'idle connections to be closed down to the new budget');
      const stop = sampler(async () => frontConns());
      const res = await Promise.all(cs.map(c => c.query('select pg_sleep(0.3)').then(() => 'ok', e => e.code)));
      const samples = await stop();
      console.log(`     測り:20 本の文の後の核の本物の最大 ${Math.max(...samples)}(N = 10)`);
      deepOk(res, 'statements under the lowered budget');
      ok(samples.every(n => n <= 10), `front backends above the lowered budget: ${samples}`);
      await Promise.all(cs.map(c => c.end()));
    }
    // 数でない値・消した GUC は limits.core_conns
    set('abc');
    await waitUntil(async () => (await budget()) === 30, 5000, 'an invalid value to fall back to limits.core_conns');
    set(12);
    await waitUntil(async () => (await budget()) === 12, 5000, 'the budget to follow 12');
    set(null);
    await waitUntil(async () => (await budget()) === 30, 5000, 'a reset GUC to fall back to limits.core_conns');
  } finally {
    set(null);
  }
};
const deepOk = (res, what) => ok(res.every(r => r === 'ok'), `${what}: ${res.filter(r => r !== 'ok').join(',')}`);
if (T(4)) {
  restart({ core_conns: 30 });
  await step('4 ○ N を核から:dleam.front_conn_budget(素の PG の placeholder)= 10 → 前段の N が次の tick で 10、遊ぶ接続から閉じて N の内。数でない・無い時は limits.core_conns', () => budgetFromCore(true));
}
// 本番の build(素の PG では対話の口が閉じる。session を開かずに N の替わりだけを見る)
if (only.test('4p')) {
  restart({ core_conns: 30 });
  await step('4p N を核から(本番の build):dleam.front_conn_budget = 10・12 に付いてくる、数でない・無い時は limits.core_conns', () => budgetFromCore(false));
}

// ---------------------------------------------------------------- 5 ○ 認証も N に
if (T(5)) {
  const N = 10, db = dbName(55);
  await restartN(N, { ws_tenant_sessions: 40 });
  await step('5 ○ 認証も N に:N = 10 で同じテナントの 40 session を同時に認証(認証の確かめを 1.5 秒待たせる)→ 毎 100ms の標本で核の本物の数 ≤ N、全部通る', async () => {
    // 認証の確かめの問い(session_checks)は pg_settings を読む。superuser がそのテナントの database で view に
    // ACCESS EXCLUSIVE を 1.5 秒持つ間、認証の backend は開いたまま待つ
    const lock = bgSql('c4-lock', 'begin; lock table pg_catalog.pg_settings in access exclusive mode; select pg_sleep(1.5); commit', db);
    await waitUntil(() => sqlOn('a', "select count(*) from pg_locks where relation = 'pg_catalog.pg_settings'::regclass "
      + `and database = (select oid from pg_database where datname = '${db}') and mode = 'AccessExclusiveLock' and granted`) === '1',
      5000, 'the lock on pg_settings');
    const stop = sampler(async () => frontConns(db));
    const t0 = Date.now();
    const res = await Promise.all(Array.from({ length: 40 }, () => client(55).then(c => c, e => e)));
    const took = Date.now() - t0;
    await lock.done;
    const samples = await stop();
    const bad = res.filter(r => !(r instanceof d.Client));
    console.log(`     測り:40 session の認証 ${took} ms、核の本物の最大 ${Math.max(...samples)}(N = ${N})、標本 ${samples.length}`);
    strictEqual(bad.length, 0, `sessions refused: ${bad.map(e => `${e.code} ${e.message}`).slice(0, 3)}`);
    ok(samples.every(n => n <= N), `front backends above the budget during authentication: ${samples}`);
    await Promise.all(res.map(c => c.end()));
    await settledZero('after the authentications');
  });
}

// ---------------------------------------------------------------- 6 ○ 認証待ちが待つ
if (T(6)) {
  restart({ core_conns: 30, ws_preauth_sessions: 4, queue_wait_ms: 8000 }, { DLEAM_TEST_AUTH_DELAY_MS: '200' });
  await step('6 ○ 認証待ちが待つ:認証の前の上限 4、認証を 200 ms 遅らせ、40 本を同時に → 全部通る。待ちを越えれば 53300', async () => {
    const t0 = Date.now();
    const res = await Promise.all(Array.from({ length: 40 }, (_, k) => client(k).then(c => c, e => e)));
    const bad = res.filter(r => !(r instanceof d.Client));
    console.log(`     測り:40 本 ${Date.now() - t0} ms(上限 4 × 200 ms)`);
    strictEqual(bad.length, 0, `sessions refused while waiting: ${bad.map(e => `${e.code} ${e.message}`).slice(0, 3)}`);
    await Promise.all(res.map(c => c.end()));
    // 待ちを短く(300 ms):待ちを越えた物は 53300、通った物は普通に使える
    restart({ core_conns: 30, ws_preauth_sessions: 4, queue_wait_ms: 300 }, { DLEAM_TEST_AUTH_DELAY_MS: '200' });
    const res2 = await Promise.all(Array.from({ length: 40 }, (_, k) => client(k).then(c => c, e => e)));
    const refused = res2.filter(r => !(r instanceof d.Client));
    const passed = res2.filter(r => r instanceof d.Client);
    console.log(`     測り:待ち 300 ms で通った ${passed.length}、断られた ${refused.length}`);
    ok(refused.length > 0, 'some sessions exceed the 300 ms wait');
    ok(passed.length >= 4, 'sessions within the wait pass');
    ok(refused.every(e => e.code === '53300' && /waiting for authentication/.test(e.message)),
      `refusals: ${refused.map(e => `${e.code} ${e.message}`).slice(0, 3)}`);
    await Promise.all(passed.map(c => c.end()));
  });
}

// ---------------------------------------------------------------- 7 ○ 池を塞がない
if (T(7)) {
  await restartN(4);
  await step('7 ○ 池を塞がない:N に満ちた状態で A の池が追い出しの終わりを待つ間に、A と B の池の stats が返る(追い出した接続が終わる前)。A の文は空いた後に通る', async () => {
    const A = 50;
    // A と C1〜C4 の session。文を 1 つ流して、認証の backend を池へ入れ終えたのを確かめる(入るのは RFQ の後。入る前に
    // flush_all すると、後から A の池に A の遊ぶ接続が入り、A は追い出しを待たずにそれを使う ── ゲート 2 の P1-1)
    const a = await client(A);
    const cs = [];
    for (let k = 1; k <= 4; k++) cs.push(await client(A + k));
    const idleSize = async () => Number(await fe.call('rpc:call(F, ets, info, [dleam_pool_idle, size])'));
    // 遊ぶ表の池の database の名(並べて)と、A の池の stats
    const idleDbs = async () => (await fe.call(`rpc:call(F, erlang, apply, [fun() -> lists:sort([D || {_, _, P} <- ets:tab2list(dleam_pool_idle),
      {{D, _}, P0} <- ets:tab2list(dleam_pools), P0 =:= P]) end, []])`)).replace(/\s+/g, '');
    const statsA = () => fe.call(`rpc:call(F, erlang, apply, [fun() -> case ets:lookup(dleam_pools, {<<"${dbName(A)}">>, app}) of
      [{_, P}] -> gen_server:call(P, stats, 5000); [] -> no_pool end end, []])`);
    const wantDbs = `[${[1, 2, 3, 4].map(k => `<<"${dbName(A + k)}">>`).join(',')}]`;
    // 組む:遊ぶ接続を全部捨て、C1〜C4 の順に 1 つずつ文を流して遊ぶ接続を 1 本ずつ作る(C1 が一番古い)。
    // 前提「A の池が空・遊ぶ表が C1〜C4 だけ」が成らなければ組み直す(見張りの判定の替わりの flush_all などが重なった回)
    let built = false;
    for (let attempt = 1; attempt <= 5 && !built; attempt++) {
      strictEqual(await rpc('dleam_pool', 'flush_all'), 'ok');
      await waitUntil(async () => (await conns()) === 0 && (await idleSize()) === 0, 5000, 'the flushed pools to close');
      for (const c of cs) await c.query('select 1');
      await waitUntil(async () => (await conns()) === 4 && (await idleSize()) === 4, 5000, 'four idle connections');
      const dbs = await idleDbs(), sa = await statsA();
      built = dbs === wantDbs && (sa === 'no_pool' || /idle=>0(?!\d)/.test(sa.replace(/\s+/g, '')) && /busy=>0(?!\d)/.test(sa.replace(/\s+/g, '')));
      console.log(`     前提(${attempt} 回目):遊ぶ表 ${dbs}、A の池 ${sa}${built ? '' : ' → 組み直す'}`);
    }
    ok(built, 'the precondition (A has no pooled connection, the idle table holds only C1..C4) did not hold in 5 attempts');
    try {
      // 追い出した接続のプロセスの終わりを 150 ms 遅らせる(待つ形の池はその間塞がる)
      await closeDelay(150);
      // 前段の node に見張りを置く:一番長く遊んでいる接続が表から消える(追い出された)のを待ち、A の池と B(C2)の池に stats を
      // 問い、追い出した接続がまだ終わっていないかを persistent_term に置く。見張りが構えてから A の文を打つ
      const armed = await fe.call(`rpc:call(F, erlang, apply, [fun() -> Parent = self(), persistent_term:put(c4_t7, none),
        spawn(fun() ->
          Snap = fun() -> [{K, S} || {_, S, P} <- lists:keysort(2, ets:tab2list(dleam_pool_idle)), [K] <- [[K0 || {K0, P0} <- ets:tab2list(dleam_pools), P0 =:= P]]] end,
          R = try
            [{L, _, _} | _] = lists:keysort(2, ets:tab2list(dleam_pool_idle)), Before = Snap(), M = erlang:monitor(process, L), Parent ! armed,
            W = fun W(0) -> timeout; W(K) -> case ets:member(dleam_pool_idle, L) of true -> receive after 1 -> ok end, W(K - 1); false -> ok end end,
            case W(5000) of
              ok ->
                Stats = fun(Db) -> case ets:lookup(dleam_pools, {Db, app}) of [{_, P}] -> gen_server:call(P, stats, 5000); [] -> no_pool end end,
                SA = Stats(<<"${dbName(A)}">>), SB = Stats(<<"${dbName(A + 2)}">>),
                Alive = receive {'DOWN', M, _, _, _} -> ended after 0 -> alive end,
                {Alive, SA, SB, dleam_pool:conns(), Before, Snap()};
              timeout -> {not_evicted, Before, Snap(), dleam_pool:conns()}
            end
          catch C:E:St -> {crash, C, E, St} end,
          persistent_term:put(c4_t7, R) end),
        receive armed -> armed after 3000 -> not_armed end end, []], 10000)`);
      strictEqual(armed, 'armed', `watcher: ${await rpc('persistent_term', 'get', '[c4_t7]')}`);
      const stop = sampler(async () => ({ c: await conns(), pg: frontConns() }));
      const q = a.query('select 1 as n');
      const r = await waitUntil(async () => { const v = await rpc('persistent_term', 'get', '[c4_t7]'); return v !== 'none' && v; },
        15000, 'the watcher on the front node');
      const n = (await q).rows[0].n;
      const samples = await stop();
      ok(samples.every(x => x.c <= 4 && x.pg <= 4), `budget 4 exceeded: ${JSON.stringify(samples)}`);
      console.log(`     測り:{追い出した接続, A の池, B の池, conns(), 前の遊ぶ接続の表, 後の表} = ${r}`);
      // 見張りが構えた時の表の一番古い 1 本は C1 の物(構える間に替わっていない)
      ok(r.replace(/\s+/g, '').includes(`[{{<<"${dbName(A + 1)}">>,app},`), `the watcher saw C1 as the oldest idle connection: ${r}`);
      ok(/^\{alive,/.test(r), `the pool answered only after the evicted connection ended: ${r}`);
      strictEqual(n, 1);
      // 追い出しは 1 本だけ(閉じ終えるまで次を閉じさせない):C の 4 本のうち 3 本は遊んだまま。A の池の遊ぶ接続(A の文の後に
      // 返った 1 本)は数えない ── 数えると C を 2 本追い出しても 3 に見える
      const leftC = Number(await fe.call(`rpc:call(F, erlang, apply, [fun() ->
        PA = case ets:lookup(dleam_pools, {<<"${dbName(A)}">>, app}) of [{_, P0}] -> P0; [] -> none end,
        length([C || {C, _, P} <- ets:tab2list(dleam_pool_idle), P =/= PA]) end, []])`));
      ok(leftC >= 3, `only one idle connection of C1..C4 was evicted: ${leftC} left`);
    } finally {
      await closeDelay(0);
    }
    await Promise.all([a, ...cs].map(c => c.end()));
  });
}

// ---------------------------------------------------------------- 8 ○ 頭を軽く(使い回しは起点を前の借り手の尾から)
if (T(8)) {
  const db = dbName(58);
  sqlOn('a', `alter database ${db} set log_statement = 'all'`);
  restart({});
  await step('8 頭(○ でない。設計 D1 4.1 の 6 は入れていない):頭の問いの数と DU の元を、新しい接続 → 使い回し、使い回し → 新しい接続の両方の順で出す。使い回しの DU の元は最初の借りと同じ(返す時の後始末・尾の状態の問いを数えない)', async () => {
    const mark = meterRows("select coalesce(max(at), '-infinity')::text as m from meter.request")[0].m;
    const c = await client(58, { query: false });
    // 1:認証の backend を入れた接続(尾の統計を持たない → 頭で 2 問い)、2:1 の続き(使い回し)
    const pid1 = (await c.query("select 'c4-head-1' as k, pg_backend_pid() as p")).rows[0].p;
    const pid2 = (await c.query("select 'c4-head-2' as k, pg_backend_pid() as p")).rows[0].p;
    strictEqual(pid2, pid1, 'the second lease reuses the connection');
    // 3:遊ぶ接続を捨てて新しい接続、4:3 の続き(使い回し)
    strictEqual(await rpc('dleam_pool', 'flush_all'), 'ok');
    await waitUntil(async () => frontConns(db) === 0, 5000, 'the flushed connection to close');
    const pid3 = (await c.query("select 'c4-head-3' as k, pg_backend_pid() as p")).rows[0].p;
    const pid4 = (await c.query("select 'c4-head-4' as k, pg_backend_pid() as p")).rows[0].p;
    ok(pid3 !== pid1 && pid4 === pid3, `pids ${pid1} ${pid3} ${pid4}`);
    await c.end();
    // 核の log(log_statement = all)で、その backend の直前の DISCARD ALL(または接続の始まり)から客の文までの頭の問いを数える
    const logOf = () => readFileSync(`${ciDir}/a.log`, 'utf8').split('\n')
      .map(l => l.match(/\[(\d+)\] LOG:  statement: (.*)$/)).filter(Boolean).map(m => ({ pid: Number(m[1]), text: m[2] }));
    await waitUntil(() => logOf().some(l => l.text.includes("'c4-head-4'")), 5000, 'the statements in the log');
    const log = logOf();
    const head = (k, pid) => {
      const mine = log.filter(l => l.pid === pid);
      const at = mine.findIndex(l => l.text.includes(`'c4-head-${k}'`));
      let from = at - 1;
      while (from >= 0 && mine[from].text !== 'DISCARD ALL') from--;
      return mine.slice(from + 1, at).map(l => l.text);
    };
    const heads = [head(1, pid1), head(2, pid1), head(3, pid3), head(4, pid3)];
    console.log(`     測り:頭の問いの数 新しい(認証)${heads[0].length} → 使い回し ${heads[1].length}、新しい ${heads[2].length} → 使い回し ${heads[3].length}`);
    const flushes = h => h.filter(t => t.includes('pg_stat_force_next_flush')).length;
    // 頭は借りるたびに温めて書き切らせ、その後を起点にする(使い回しでも)。起点の前に流れた後始末(DISCARD ALL)・尾の状態の問いは数えない
    ok(heads.every(h => flushes(h) === 1), `every lease flushes the statistics in the head: ${JSON.stringify(heads)}`);
    // DU の元:同じ文の 4 つの取引で pages・wal_bytes が同じ(起点が前の借り手の尾でも、返す時の後始末を数えない)
    const rows = await waitUntil(() => {
      const r = meterRows(`select pages, wal_bytes, wal_fpi from meter.request where database = '${db}' and interface = 'ws' and at > '${mark}' order by at`);
      return r.length >= 4 && r;
    }, 10000, 'four meter rows');
    console.log(`     測り:${JSON.stringify(rows)}`);
    ok(rows.every(r => r.pages !== null && r.wal_bytes !== null), `DU sources are recorded: ${JSON.stringify(rows)}`);
    // 使い回しの借り(2・4)は最初の借り(1)と同じ。新しい池の接続(3)は表に出すだけ(新しい backend の最初の文の catalog の分。
    // この便の外 ── results の「確かめていないこと」)
    ok([rows[1], rows[3]].every(r => r.pages === rows[0].pages && r.wal_bytes === rows[0].wal_bytes), `DU sources of reused leases differ: ${JSON.stringify(rows)}`);
  });
  sqlOn('a', `alter database ${db} reset log_statement`);
}

// ---------------------------------------------------------------- 9 ○ 認証の 1 本の待ちは列(便 C4r2、ゲート 2 の P1-2)
if (T(9)) {
  const N = 4, W = 200, db = dbName(54);
  await restartN(N, { ws_tenant_sessions: 250, ws_node_sessions: 400, ws_preauth_sessions: 300, queue_wait_ms: 8000 });
  await step('9 ○ 認証の待ちは列:N = 4 で 200 session が同時に認証の 1 本を待つ(最初の 4 本の確かめを 1.5 秒待たせる)→ registry への call は待ち手の数の小さな倍(poll しない)、全部 ws_auth_ms の内で通るか 53300、核の本物の数 ≤ N', async () => {
    const lock = bgSql('c4-lock9', 'begin; lock table pg_catalog.pg_settings in access exclusive mode; select pg_sleep(1.5); commit', db);
    await waitUntil(() => sqlOn('a', "select count(*) from pg_locks where relation = 'pg_catalog.pg_settings'::regclass "
      + `and database = (select oid from pg_database where datname = '${db}') and mode = 'AccessExclusiveLock' and granted`) === '1',
      5000, 'the lock on pg_settings');
    const calls0 = Number(await rpc('dleam_pool', 'registry_calls'));
    const stop = sampler(async () => ({ pg: frontConns(db), w: Number(await rpc('dleam_pool', 'auth_waiting')) }));
    const t0 = Date.now();
    // 文を 1 つ流すまで待つ(driver は connect を startup の応答を待たずに返す。認証が済んだのは最初の文の答えで分かる)
    const res = await Promise.all(Array.from({ length: W }, () => client(54).then(c => c, e => e)));
    const took = Date.now() - t0;
    await lock.done;
    const samples = await stop();
    const calls = Number(await rpc('dleam_pool', 'registry_calls')) - calls0;
    // 列は空に戻る(締め切りで抜けた・渡した待ち手が残らない)。認証の 1 本は全部返るか池へ回る(池へ入るのは RFQ の後)
    const qOf = () => fe.call('rpc:call(F, gen_server, call, [dleam_pool_registry, auth_queue], 5000)');
    const empty = v => ['queued', 'waiters', 'evicting', 'holders'].every(k => new RegExp(`${k}=>0(?!\\d)`).test(v.replace(/\s+/g, '')));
    const q = await waitUntil(async () => { const v = await qOf(); return empty(v) && v; }, 3000, 'the queue to be empty').catch(async () => qOf());
    const passed = res.filter(r => r instanceof d.Client), refused = res.filter(r => !(r instanceof d.Client));
    const maxW = Math.max(...samples.map(s => s.w));
    console.log(`     測り:${W} session ${took} ms、通った ${passed.length}、断られた ${refused.length}、registry への call ${calls}、`
      + `列の長さの最大 ${maxW}、核の本物の最大 ${Math.max(...samples.map(s => s.pg))}(N = ${N})、終わりの列 ${q}`);
    // 前提:確かめを待たせた間、多くの session が列で待った
    ok(maxW >= W / 2, `sessions did not wait in the queue: max ${maxW}`);
    ok(refused.every(e => e.code === '53300'), `refusals other than 53300: ${refused.map(e => `${e.code} ${e.message}`).slice(0, 3)}`);
    strictEqual(refused.length, 0, `sessions refused: ${refused.map(e => `${e.code} ${e.message}`).slice(0, 3)}`);
    // 待ち手 1 人に auth_take が 1 回、池へ入れる auth_moved、池を引く call。poll(10 ms ごと)なら万の桁
    ok(calls <= 3 * W, `registry calls ${calls} for ${W} waiters`);
    ok(samples.every(s => s.pg <= N), `front backends above the budget: ${samples.map(s => s.pg)}`);
    ok(empty(q), `the queue is empty after all sessions are admitted: ${q}`);
    for (const c of passed) strictEqual((await c.query('select 1 as n')).rows[0].n, 1);
    await Promise.all(passed.map(c => c.end()));
    await settledZero('after the queued authentications');
  });
}

// ---------------------------------------------------------------- 10 ○ 池の閉じの守り(便 C4r2、ゲート 2 の P1-4)
if (T(10)) {
  const db = dbName(40), ROLE_B = 't_c4b', PASS_B = 'c4b-pass';
  if (sqlOn('a', `select count(*) from pg_roles where rolname = '${ROLE_B}'`) === '0') sqlOn('a', `create role ${ROLE_B} login password '${PASS_B}'`);
  sqlOn('a', `grant connect on database ${db} to ${ROLE_B}`);
  restart({ core_conns: 30 });
  await step('10 ○ 池の閉じの守り:枠 2 に t_c4 の遊ぶ接続 2 本、別の role が借りる(grant_new の道)。閉じを 300 ms 遅らせても、閉じ中は 1 本まで・もう 1 本は遊んだまま', async () => {
    const a1 = await client(40), a2 = await client(40);
    // 2 本を同時に借りて返し、t_c4 の遊ぶ接続を 2 本にする
    await Promise.all([a1, a2].map(c => c.query('begin')));
    await Promise.all([a1, a2].map(c => c.query('select 1')));
    await Promise.all([a1, a2].map(c => c.query('commit')));
    const poolStats = () => fe.call(`rpc:call(F, erlang, apply, [fun() -> case ets:lookup(dleam_pools, {<<"${db}">>, app}) of
      [{_, P}] -> gen_server:call(P, stats, 5000); [] -> no_pool end end, []])`);
    await waitUntil(async () => /idle=>2(?!\d)/.test((await poolStats()).replace(/\s+/g, '')), 5000, 'two idle connections of t_c4');
    const b = await client(40, { role: ROLE_B, pass: PASS_B, query: false });
    await waitUntil(async () => /idle=>2(?!\d)/.test((await poolStats()).replace(/\s+/g, '')), 5000, 'the pool to hold two idle connections of t_c4');
    try {
      await closeDelay(300);
      // 前段の node で池の closing の本数を 1 ms ごとに見る(c4_t10_stop を置くまで)
      const armed = await fe.call(`rpc:call(F, erlang, apply, [fun() -> Parent = self(), persistent_term:put(c4_t10, none), persistent_term:put(c4_t10_stop, false),
        spawn(fun() ->
          [{_, P}] = ets:lookup(dleam_pools, {<<"${db}">>, app}),
          Loop = fun L(Max, K) -> case persistent_term:get(c4_t10_stop) of
              true -> {Max, K};
              false -> M = try map_size(maps:get(closing, sys:get_state(P, 1000))) catch _:_ -> 0 end, receive after 1 -> ok end, L(max(M, Max), K + 1) end end,
          Parent ! armed, persistent_term:put(c4_t10, Loop(0, 0)) end),
        receive armed -> armed after 3000 -> not_armed end end, []], 10000)`);
      strictEqual(armed, 'armed');
      const t0 = Date.now();
      strictEqual((await b.query('select 1 as n')).rows[0].n, 1);
      const took = Date.now() - t0;
      await rpc('persistent_term', 'put', '[c4_t10_stop, true]');
      const r = await waitUntil(async () => { const v = await rpc('persistent_term', 'get', '[c4_t10]'); return v !== 'none' && v; }, 5000, 'the closing watcher');
      const [maxClosing, looks] = r.replace(/[{}\s]/g, '').split(',').map(Number);
      const st = await waitUntil(async () => { const v = await poolStats(); return /busy=>0(?!\d)/.test(v.replace(/\s+/g, '')) && v; }, 3000, 'the lease to return');
      console.log(`     測り:別の role の文 ${took} ms、閉じ中の最大 ${maxClosing}(見た回数 ${looks})、後の池 ${st}`);
      ok(took >= 250, `the borrower waited for the close to end: ${took} ms`);
      strictEqual(maxClosing, 1, 'at most one connection is being closed for room');
      // もう 1 本の t_c4 の接続は遊んだまま(b の接続は返って遊ぶ。2 本 = t_c4 の 1 本 + t_c4b の 1 本)
      ok(/idle=>2(?!\d)/.test(st.replace(/\s+/g, '')), `only one idle connection was closed: ${st}`);
    } finally {
      await closeDelay(0);
    }
    await Promise.all([a1, a2, b].map(c => c.end()));
    await settledZero('after the role switch');
  });
}

// ---------------------------------------------------------------- 11 ○ 池が落ちた時の漏れ(便 C4r2、ゲート 2 の P1-6)
if (T(11)) {
  restart({ core_conns: 30 });
  await step('11 ○ 池が落ちた時の漏れ:遊ぶ接続を持つ池のプロセスを kill → conns() が核の本物の数と一致に戻り、遊ぶ表にその池の行が残らない。その session の次の文は新しい池で通る', async () => {
    const cs = await Promise.all([41, 42, 43, 44, 45].map(i => client(i)));
    await Promise.all(cs.map(c => c.query('begin').then(() => c.query('select 1')).then(() => c.query('commit'))));
    await settledEqual('before the kill');
    const before = await conns();
    const killed = await fe.call(`rpc:call(F, erlang, apply, [fun() -> [{_, P}] = ets:lookup(dleam_pools, {<<"${dbName(41)}">>, app}),
      [{_, B}] = ets:lookup(dleam_pool_born, P), M = erlang:monitor(process, P), exit(P, kill),
      receive {'DOWN', M, _, _, R} -> {B, R} after 2000 -> {B, alive} end end, []])`);
    console.log(`     測り:kill した池の {開いた接続, 終わり} = ${killed}、前の conns() ${before}`);
    ok(/^\{[1-9]\d*,killed\}$/.test(killed.replace(/\s+/g, '')), `the killed pool held connections: ${killed}`);
    await settledEqual('after the pool was killed');
    const after = await conns();
    const left = await fe.call(`rpc:call(F, erlang, apply, [fun() -> length([x || {_, _, P} <- ets:tab2list(dleam_pool_idle), not is_process_alive(P)]) end, []])`);
    console.log(`     測り:後の conns() ${after}、核の本物 ${frontConns()}、死んだ池の遊ぶ表の行 ${left}`);
    ok(after < before, `conns() went down: ${before} -> ${after}`);
    strictEqual(left, '0', 'no idle rows of the dead pool');
    strictEqual((await cs[0].query('select 2 as n')).rows[0].n, 2);
    await Promise.all(cs.map(c => c.end()));
    await settledZero('after the killed pool');
  });
}

fe.stop();
restartFront('a', {});
done('ws-c4');
