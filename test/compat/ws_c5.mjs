// 便 C5(契約 2026-12-01_09、設計 `_contract/2026-12-01_09/D1/design.v1.md` の 4.2 節と 6 節「C5」):判定の替わりで遊ぶ session を
// 閉じない・借りる時に判定を見る・distrust を絞る。試し 1〜4(○ は壊した build で落ちることを c5-mutants.sh が見る。試し 5 は核の台で
// cx-core-box.sh の段 h)。
//
// 見張りの判定は、前段の node へ rpc で置く偽の観測(persistent_term dleam_test_probe_fake、dleam_probe:decide/1)で替える。
// 前段の中の数・判定は ws_c4.mjs と同じく、前段を Erlang の分散(-name)で起こし、試しの側の隠れた node から rpc で読む。
// 合否は性質で縛る(数の線は置かない)。待つのは条件が成るまで。
//
//   node ws_c5.mjs [試しの番号の正規表現]   env:FRONT_A、CLUSTER、DLEAM_CI_DIR
import { strictEqual, ok } from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { readFileSync } from 'node:fs';
import { driver, step, done, sleep, rejectsCode, portA, sqlOn, sh, restartFront, meter } from './ws_common.mjs';

const only = new RegExp(process.argv[2] ?? process.env.C5_ONLY ?? '^(1|2|3a|3b|3c|4)$');
const T = n => only.test(String(n));

// ---------------------------------------------------------------- 前段の node へ rpc(隠れた node を 1 つ起こして使い回す)
const FRONT_NODE = 'c5a@127.0.0.1', COOKIE = 'dleamc5';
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
    child = spawn('erl', ['-name', 'c5t@127.0.0.1', '-setcookie', COOKIE, '-hidden', '-noshell', '-eval', LOOP],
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
const decision = () => rpc('dleam_probe', 'decision');
const sessions = async () => Number(await fe.call('length(rpc:call(F, dleam_ws_reg, sessions, [], 5000))'));
// 偽の観測:{a: 'unreachable' | [inRecovery, names]}(Erlang の {reachable, InRecovery, Names})
const setFake = async fake => {
  const items = Object.entries(fake).map(([n, v]) => `<<"${n}">> => ${v === 'unreachable' ? 'unreachable'
    : `{reachable, ${v[0]}, <<"${v[1]}">>}`}`);
  strictEqual(await rpc('persistent_term', 'put', `[dleam_test_probe_fake, #{${items.join(', ')}}]`), 'ok');
};
const clearFake = async () => { await rpc('persistent_term', 'erase', '[dleam_test_probe_fake]'); };
const waitUntil = async (cond, ms, what) => {
  const deadline = Date.now() + ms;
  for (;;) {
    const v = await cond();
    if (v) return v;
    if (Date.now() > deadline) throw new Error(`timed out waiting for ${what}`);
    await sleep(100);
  }
};
const waitDecision = (re, what) => waitUntil(async () => re.test(await decision()), 10000, `the decision to become ${what}`);
const SELF = /^\{primary,<<"a">>\}$/, NOPRIMARY = /^\{no_primary,/, OTHER = /^\{primary,<<"b">>\}$/;
// 借りる時の待ち(dleam_probe:route/1 の 50ms ごとの見直し)に入っている session が在るか
const waitingAtLease = () => fe.call(`lists:any(fun(P) -> case rpc:call(F, erlang, process_info, [P, current_function], 5000) of
  {current_function, {dleam_probe, route, 1}} -> true; _ -> false end end, rpc:call(F, dleam_ws_reg, sessions, [], 5000))`);
const backToSelf = async () => { await clearFake(); await waitDecision(SELF, 'Primary(a)'); };

// ---------------------------------------------------------------- テナント(c5_000〜c5_059、持ち主 t_c5)
const ROLE = 't_c5', PASS = 'c5-pass', NT = 60;
const dbName = i => `c5_${String(i).padStart(3, '0')}`;
if (sqlOn('a', `select count(*) from pg_roles where rolname = '${ROLE}'`) === '0') {
  sqlOn('a', `create role ${ROLE} login password '${PASS}'`);
}
const have = new Set(sqlOn('a', "select string_agg(datname, ',') from pg_database where datname like 'c5\\_%'").split(','));
for (let i = 0; i < NT; i++) if (!have.has(dbName(i))) sqlOn('a', `create database ${dbName(i)} owner ${ROLE}`);
sqlOn('a', `create table if not exists c5_t (x int); grant all on c5_t to ${ROLE}`, dbName(0));
const url = i => `postgresql://${ROLE}:${PASS}@127.0.0.1:${portA}/${dbName(i)}`;

const d = await driver('1.1.0');
const client = async (i, opts = {}) => {
  const c = new d.Client({ connectionString: url(i) });
  c.errors = [];
  c.on('error', e => c.errors.push(e));
  await c.connect();
  if (opts.query !== false) await c.query('select 1');
  return c;
};
const fatalOf = async (c, what, ms = 10000) => {
  await waitUntil(() => c.errors.length > 0, ms, `${what} to be closed`);
  return c.errors[0];
};
// 閉じられた client の end() は返らないことがある(閉じの知らせの後)。閉じの知らせの無い client だけ待って閉じ、他は socket を捨てる
const endOne = c => c.errors.length > 0 ? Promise.resolve() : Promise.race([c.end().catch(() => {}), sleep(3000)]);
const endAll = cs => Promise.all(cs.map(endOne));
// 核の backend の数(このテナントの、走っている文)
const active = (text, like = 'c5\\_%') => Number(sqlOn('a', `select count(*) from pg_stat_activity where datname like '${like}' `
  + `and state = 'active' and query = '${text}'`));

const base = { concurrency: 2, queue_wait_ms: 2000, tenant_wal_bytes_per_s: 0, idle_in_tx_ms: 30000 };
const restart = (extra = {}) => {
  sh(['front', 'a', 'stop']);
  sh(['front', 'a', 'start'], { DLEAM_CI_LIMITS: JSON.stringify({ ...base, ...extra }),
    ERL_FLAGS: `-name ${FRONT_NODE} -setcookie ${COOKIE}` });
};

if (T(1) || T(2) || T('3a') || T('3b') || T('3c')) {
  restart({ core_conns: 30 });
  await waitDecision(SELF, 'Primary(a) after the restart');
}

// ---------------------------------------------------------------- 1 ○ Primary(Self) → NoPrimary → Primary(Self)
if (T(1)) {
  await step('1 ○ Primary(Self) → NoPrimary → Primary(Self)(偽の観測):遊ぶ 300 session は閉じない。NoPrimary の間の文は待った後 ERROR 57P03 で session は残り、戻った後の文は通る', async () => {
    const cs = [];
    for (let b = 0; b < 12; b++) {
      cs.push(...await Promise.all(Array.from({ length: 25 }, (_, k) => client((b * 25 + k) % NT))));
    }
    strictEqual(cs.length, 300);
    const before = await sessions();
    ok(before >= 300, `sessions ${before}`);
    let tq;
    try {
      await setFake({ a: 'unreachable' });
      await waitDecision(NOPRIMARY, 'NoPrimary');
      // NoPrimary の間の文:queue_wait_ms(2000)待ってから ERROR 57P03。取引は始まらず、session は残る
      tq = meter('select now()');
      const t0 = Date.now();
      const e = await rejectsCode(cs[0].query('select 1'), '57P03');
      const waited = Date.now() - t0;
      ok(/database unavailable/.test(e.message), e.message);
      ok(waited >= 1900, `refused after ${waited} ms (queue_wait_ms 2000)`);
      strictEqual(await sessions(), before, 'the front closed sessions while NoPrimary');
      console.log(`  測り:57P03 まで ${waited} ms、session ${before}`);
    } finally {
      await backToSelf();
    }
    // 借りる時の 57P03 は busy・limit・throttled と同じ形で計量に残る(result unavailable・sqlstate 57P03・authed false、
    // queue_us は判定を待った時間。便 CY、柏木 C5 ゲート 2 の P1-2)。書き手は書ける primary へ書くので、Primary(Self) に
    // 戻った後の flush を待つ(条件が成るまで)
    const q = `select count(*) from meter.request where interface = 'ws' and result = 'unavailable' and sqlstate = '57P03' `
      + `and not authed and queue_us >= 1900000 and at >= '${tq}'`;
    let n = 0;
    for (const t1 = Date.now(); Date.now() - t1 < 30000 && n < 1; await sleep(200)) n = Number(meter(q));
    ok(n >= 1, `meter.request に 57P03 の断りの行が無い(${n})`);
    console.log(`  計量:57P03 の断りの行 ${n}`);
    // 判定が 2 度替わった後も、300 本とも同じ session で文が通り、閉じの知らせは 1 つも無い
    for (let b = 0; b < 12; b++) {
      const rows = await Promise.all(cs.slice(b * 25, b * 25 + 25).map(c => c.query('select 2 as x')));
      ok(rows.every(r => r.rows[0].x === 2));
    }
    const errs = cs.flatMap(c => c.errors);
    strictEqual(errs.length, 0, `closed sessions: ${errs.slice(0, 3).map(e => `${e.code} ${e.message}`).join('; ')}`);
    await endAll(cs);
  });
}

// ---------------------------------------------------------------- 2 ○ Primary(Other)
if (T(2)) {
  await step('2 ○ Primary(Other)(偽の観測で b が書ける primary):遊ぶ session は 57P01、往復中は 08007(今と同じ)', async () => {
    const idle = await Promise.all(Array.from({ length: 20 }, (_, k) => client(k)));
    const busy = await Promise.all(Array.from({ length: 3 }, (_, k) => client(20 + k)));
    const qs = busy.map(c => c.query('select pg_sleep(5)').then(() => null, e => e));
    await waitUntil(() => active('select pg_sleep(5)') === 3, 5000, 'the 3 round trips to run');
    try {
      await setFake({ a: [true, ''], b: [false, 'ANY 1 (a)'] });
      await waitDecision(OTHER, 'Primary(b)');
      const busyErrs = await Promise.all(qs);
      for (const e of busyErrs) { ok(e, 'the round trip succeeded'); strictEqual(e.code, '08007'); }
      for (const [k, c] of idle.entries()) strictEqual((await fatalOf(c, `idle session ${k}`)).code, '57P01');
    } finally {
      await backToSelf();
    }
    await endAll([...idle, ...busy]);
  });
}

// ---------------------------------------------------------------- 3 替わりが往復の最中・借りる直前・直後
if (T('3a')) {
  await step('3a ○ 替わり(NoPrimary)が借りた直後(往復の最中)に来る:08007。取引の中で client を待っている session は 57P01。遊ぶ session は残る', async () => {
    const running = await client(30), inTx = await client(31), idle = await client(32);
    await inTx.query('begin');
    await inTx.query('select 1');
    const q = running.query('select pg_sleep(5)').then(() => null, e => e);
    await waitUntil(() => active('select pg_sleep(5)') === 1, 5000, 'the round trip to run');
    try {
      await setFake({ a: 'unreachable' });
      await waitDecision(NOPRIMARY, 'NoPrimary');
      const e = await q;
      ok(e, 'the round trip succeeded');
      strictEqual(e.code, '08007');
      strictEqual((await fatalOf(inTx, 'the session in a transaction')).code, '57P01');
    } finally {
      await backToSelf();
    }
    strictEqual((await idle.query('select 3 as x')).rows[0].x, 3);
    strictEqual(idle.errors.length, 0);
    await endAll([running, inTx, idle]);
  });
}
if (T('3b')) {
  await step('3b ○ 替わり(NoPrimary)が借りる直前に来る:文は待った後 ERROR 57P03 で session は残る。待つ間に戻れば流れる', async () => {
    const c = await client(33);
    try {
      await setFake({ a: 'unreachable' });
      await waitDecision(NOPRIMARY, 'NoPrimary');
      await rejectsCode(c.query('select 1'), '57P03');
      strictEqual(c.errors.length, 0);
      // 待っている間に戻す:同じ文が流れる(借りる時の待ちは 50ms ごとに判定を見直す)
      const q = c.query('select 4 as x');
      await waitUntil(async () => (await waitingAtLease()) === 'true', 5000, 'the session to wait for the writable primary');
      await clearFake();
      strictEqual((await q).rows[0].x, 4);
    } finally {
      await backToSelf();
    }
    strictEqual((await c.query('select 5 as x')).rows[0].x, 5);
    strictEqual(c.errors.length, 0);
    await endOne(c);
  });
}
if (T('3c')) {
  await step('3c ○ 借りる時の待ちの間に Primary(Other) へ替わる:FATAL 57P01', async () => {
    const c = await client(34);
    try {
      await setFake({ a: 'unreachable' });
      await waitDecision(NOPRIMARY, 'NoPrimary');
      const q = c.query('select 1').then(() => null, e => e);
      await waitUntil(async () => (await waitingAtLease()) === 'true', 5000, 'the session to wait for the writable primary');
      await setFake({ a: [true, ''], b: [false, 'ANY 1 (a)'] });
      await waitDecision(OTHER, 'Primary(b)');
      const e = await q;
      ok(e, 'the statement succeeded');
      strictEqual(e.code, '57P01');
    } finally {
      await backToSelf();
    }
    await endOne(c);
  });
}

// ---------------------------------------------------------------- 4 ○ 開けない理由が締め切りなら池を捨てない
if (T(4)) {
  // 認証の backend の締め切り ws_auth_ms を 1 秒に。池の遊び(pool.idle_ms 5 秒)より短く済ませる
  restart({ core_conns: 30, ws_auth_ms: 1000 });
  await waitDecision(SELF, 'Primary(a) after the restart');
  const pidOf = async c => Number((await c.query('select pg_backend_pid() as p')).rows[0].p);
  // 10 テナントの session が 1 本ずつ。池の遊ぶ接続(認証の backend を池に入れた物)の pid を覚える
  const warm = async () => {
    const cs = await Promise.all(Array.from({ length: 10 }, (_, k) => client(40 + k)));
    const pids = new Set(await Promise.all(cs.map(pidOf)));
    return { cs, pids };
  };
  // 池が捨てられていない:同じ session の次の文は覚えた pid のどれか(遊ぶ接続を使い回す)。捨てられていれば新しい接続
  const reused = async ({ cs, pids }) => (await Promise.all(cs.map(pidOf))).filter(p => pids.has(p)).length;
  const dataDir = sqlOn('a', 'show data_directory');
  const postmaster = Number(readFileSync(`${dataDir}/postmaster.pid`, 'utf8').split('\n')[0]);

  await step('4 ○ 開けない理由が締め切り(台 a の postmaster を止めて認証の backend を開けない):池の遊ぶ接続は捨てない', async () => {
    const w = await warm();
    let e;
    process.kill(postmaster, 'SIGSTOP');
    try {
      const c = new d.Client({ connectionString: url(50) });
      c.on('error', () => {});
      e = await c.connect().then(() => c.query('select 1')).then(() => null, x => x);
    } finally {
      process.kill(postmaster, 'SIGCONT');
    }
    ok(e, 'the session opened while the postmaster was stopped');
    strictEqual(e.code, '57P03');
    strictEqual(await reused(w), 10, 'the pools were flushed after an open timeout');
    await endAll(w.cs);
  });

  await step('4 ○ 対照:往復の中の FATAL 57P01(pg_terminate_backend、メモリの切りでない)は今のとおり全部の池を捨てる', async () => {
    const w = await warm();
    const victim = await client(51);
    const q = victim.query('select pg_sleep(5)').then(() => null, x => x);
    await waitUntil(() => active('select pg_sleep(5)') === 1, 5000, 'the round trip to run');
    sqlOn('a', "select pg_terminate_backend(pid) from pg_stat_activity where query = 'select pg_sleep(5)' and datname like 'c5\\_%'");
    const e = await q;
    ok(e, 'the round trip succeeded');
    strictEqual(e.code, '08007');
    strictEqual(await reused(w), 0, 'the pools were not flushed after 57P01');
    await endAll([...w.cs, victim]);
  });

  await step('4 ○ 対照:commit の後の synchronous_standby_names が空(判定は Primary(a) に留めた)は今のとおり全部の池を捨てる', async () => {
    const w = await warm();
    const writer = await client(0);
    const sync = sqlOn('a', 'show synchronous_standby_names');
    try {
      await setFake({ a: [false, sync] });
      sqlOn('a', "alter system set synchronous_standby_names = ''");
      sqlOn('a', 'select pg_reload_conf()');
      await waitUntil(() => sqlOn('a', 'show synchronous_standby_names') === '', 5000, 'the empty synchronous_standby_names');
      await rejectsCode(writer.query('insert into c5_t values (1)'), '08007');
    } finally {
      sqlOn('a', `alter system set synchronous_standby_names = '${sync}'`);
      sqlOn('a', 'select pg_reload_conf()');
    }
    try {
      // 受け手の設定を戻してから見る(空のままでは次の文も確かめで 08007)
      await waitUntil(() => sqlOn('a', 'show synchronous_standby_names') === sync, 5000, 'the restored synchronous_standby_names');
      strictEqual(await reused(w), 0, 'the pools were not flushed after the empty synchronous_standby_names');
    } finally {
      await backToSelf();
    }
    await endAll([...w.cs, writer]);
  });
}

fe.stop();
restartFront('a', {});
done('ws-c5');
