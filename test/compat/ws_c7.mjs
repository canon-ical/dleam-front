// 便 C7(契約 2026-12-01_09、設計 `_contract/2026-12-01_09/D2/design.v1.md` の 3.4 節と 6 節「C7」):見張りの往復中の猶予と
// 往復の時間の数え。試し 1〜4(○ は壊した build で落ちることを c7-mutants.sh が見る)。試し 5 は既存の段(ws-c5・ws-c4・route)が
// 同じ CI で通ること(run.sh)。
//
// 見張りの問いは、前段の node へ rpc で置く ms(persistent_term dleam_test_probe_sleep_ms、dleam_probe:probe_query/1)だけ核の中で
// pg_sleep を噛ませて遅らせる(問いは socket に出て答えを待つ、本当の往復中)。前段は Erlang の分散(-name)で起こし、判定・
// 往復の数えを試しの側の隠れた node から rpc で読む(ws_c5.mjs と同じ形)。前段 a の probe.stall_ms は 6000 で起こす
// (既定の 15 秒の代わり。設定が効くことも試し 2 で見る)。合否は性質で縛る:判定の替わりは前段の log の `dleam: route` の行と
// 100ms ごとの判定の両方で見て、待つのは条件が成るまで。
//
//   node ws_c7.mjs [試しの番号の正規表現]   env:FRONT_A、CLUSTER、DLEAM_CI_DIR
import { strictEqual, ok, deepStrictEqual } from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { step, done, sleep, sqlOn, sh, restartFront, cluster } from './ws_common.mjs';

const only = new RegExp(process.argv[2] ?? process.env.C7_ONLY ?? '^(1|2|3|4)$');
const T = n => only.test(String(n));
const ciDir = process.env.DLEAM_CI_DIR ?? fileURLToPath(new URL('../../.ci', import.meta.url));
const STALL = 6000;

// ---------------------------------------------------------------- 前段の node へ rpc(隠れた node を 1 つ起こして使い回す)
const FRONT_NODE = 'c7a@127.0.0.1', COOKIE = 'dleamc7';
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
    child = spawn('erl', ['-name', 'c7t@127.0.0.1', '-setcookie', COOKIE, '-hidden', '-noshell', '-eval', LOOP],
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
const SELF = /^\{primary,<<"a">>\}$/, NOPRIMARY = /^\{no_primary,/;
// 台 a への見張りの問いを ms だけ遅らせる(0 で外す)
const delayA = async ms => {
  strictEqual(await rpc('persistent_term', 'put', `[dleam_test_probe_sleep_ms, #{<<"a">> => ${ms}}]`), 'ok');
};
// stats/0 の 1 台の 1 項(数か undefined)
const stat = async (node, key) => {
  const v = await fe.call(`case rpc:call(F, dleam_probe, stats, [], 5000) of
    #{<<"${node}">> := #{${key} := V}} -> V; _ -> none end`);
  return v === 'undefined' || v === 'none' ? v : Number(v);
};
const waitUntil = async (cond, ms, what, every = 100) => {
  const deadline = Date.now() + ms;
  for (;;) {
    const v = await cond();
    if (v) return v;
    if (Date.now() > deadline) throw new Error(`timed out waiting for ${what}`);
    await sleep(every);
  }
};
const waitDecision = (re, what, ms = 10000) => waitUntil(async () => re.test(await decision()), ms, `the decision to become ${what}`);
// 前段 a の log:off から後ろ
const logA = () => readFileSync(`${ciDir}/front-a.log`, 'utf8');
const logFrom = off => logA().slice(off);
// 判定の替わりの行。logging の formatter は形と引数の組を展開せずに出すので、形の字 `dleam: route ~p` で引く
const routeLines = text => text.split('\n').filter(l => l.includes('dleam: route '));
// 台 a の核で、前段 a の見張りの遅らせた問いが走っているか(前段 b には置かないので a の前段の物だけ)
const inFlight = () => Number(sqlOn('a', "select count(*) from pg_stat_activity where state = 'active' "
  + "and query like '%dleam_test_sleep%' and pid <> pg_backend_pid()")) > 0;
const inFlightAgeMs = () => Number(sqlOn('a', "select coalesce(max(extract(epoch from now() - query_start) * 1000)::int, -1) "
  + "from pg_stat_activity where state = 'active' and query like '%dleam_test_sleep%' and pid <> pg_backend_pid()"));
// 遅らせを外し、往復中の遅らせた問いの答えが戻って(cancel はしない ── cancel した問いは見張りが届かない台と見る)判定が
// Primary(a) に戻るまで待つ
const undelay = async () => {
  await rpc('persistent_term', 'erase', '[dleam_test_probe_sleep_ms]');
  await waitUntil(async () => !inFlight(), 3 * STALL, 'the delayed probe to answer');
  await waitDecision(SELF, 'Primary(a) after removing the delay', 3 * STALL);
};
// 判定を 100ms ごとに見続ける(止めるまで)。見た判定の一覧を返す
const watchDecision = () => {
  const seen = [];
  let on = true;
  const loop = (async () => { while (on) { seen.push(await decision()); await sleep(100); } })();
  return async () => { on = false; await loop; return seen; };
};

sh(['front', 'a', 'stop']);
sh(['front', 'a', 'start'], { DLEAM_CI_LIMITS: '{}', DLEAM_CI_PROBE_STALL_MS: String(STALL),
  ERL_FLAGS: `-name ${FRONT_NODE} -setcookie ${COOKIE}` });
await waitDecision(SELF, 'Primary(a) after the restart');
ok(/"stall_ms": 6000/.test(readFileSync(`${ciDir}/front-a.json`, 'utf8')), 'front-a.json carries probe.stall_ms');

// ---------------------------------------------------------------- 1 ○ 4 秒遅れる問い(往復中)で判定は揺れない
// ---------------------------------------------------------------- 4 往復の時間の数えと notice
if (T(1) || T(4)) {
  await step('1 ○ 見張りの問いを 4 秒遅らせる(3 周期 = 3 秒を越える)→ 判定は Primary(a) のまま(log の dleam: route も 100ms ごとの判定も替わらない)。'
    + '4 往復の時間の数え(stats/0 の p50・p99・最大・越えた数)と、1 秒を越えた答えごとに notice が 1 行', async () => {
    const slow0 = await stat('a', 'slow');
    const answers0 = Number(await stat('a', 'answers'));
    ok(answers0 > 0, `answers before the delay: ${answers0}`);
    strictEqual(slow0, 0, 'no slow answer before the delay');
    const off = logA().length;
    const stop = watchDecision();
    let seen;
    try {
      await delayA(4000);
      await waitUntil(inFlight, 5000, 'the delayed probe to be in flight');
      // 遅らせた答えが 3 つ戻るまで(1 つ 4 秒 + 1 周期)。どの答えの前も 3 周期より古い観測の時間が 1 秒ある
      await waitUntil(async () => Number(await stat('a', 'slow')) >= 3, 30000, 'three slow answers', 200);
      // 往復中の最後の問いの答えも待つ(遅らせを外した後は 1 秒を越える答えが増えない)
      await undelay();
    } finally {
      seen = await stop();
    }
    const text = logFrom(off);
    deepStrictEqual(routeLines(text), [], 'the decision changed while the probe was in flight');
    ok(seen.length > 50, `decisions sampled: ${seen.length}`);
    deepStrictEqual(seen.filter(s => !SELF.test(s)), [], 'a sampled decision left Primary(a)');
    if (T(4)) {
      const slow = Number(await stat('a', 'slow'));
      const max = Number(await stat('a', 'max_ms'));
      const p50 = Number(await stat('a', 'p50_ms'));
      const p99 = Number(await stat('a', 'p99_ms'));
      ok(max >= 4000, `max_ms ${max}`);
      ok(p99 >= 4000 && p99 <= max, `p99_ms ${p99} (max ${max})`);
      ok(p50 <= p99, `p50_ms ${p50} p99_ms ${p99}`);
      ok(Number(await stat('a', 'answers')) >= answers0 + slow, 'every answer is counted');
      // notice は 1 秒を越えた答えごとに 1 行(数えの slow と同じ数。log の file への書き出しを待つ)。遅らせていない台 b には無い
      const slowLines = () => logFrom(off).split('\n').filter(l => /dleam: probe slow \d+ ms \(a\)/.test(l));
      await waitUntil(() => slowLines().length >= slow, 5000, `${slow} probe slow lines`);
      const lines = slowLines();
      strictEqual(lines.length, slow, `probe slow lines ${lines.length} vs slow ${slow}`);
      ok(lines.every(l => Number(/probe slow (\d+) ms/.exec(l)[1]) > 1000), 'every notice is over 1 second');
      strictEqual(logFrom(off).split('\n').filter(l => /dleam: probe slow \d+ ms \(b\)/.test(l)).length, Number(await stat('b', 'slow')));
      ok(Number(await stat('b', 'answers')) > 0, 'node b answers are counted too');
    }
  });
}

// ---------------------------------------------------------------- 2 ○ stall_ms を越える問いは届かない台
if (T(2)) {
  await step(`2 ○ 見張りの問いを probe.stall_ms(${STALL})+ 2 秒遅らせる → 答えが無いまま stall_ms を越えた所で NoPrimary へ替わり、`
    + '遅らせを外すと Primary(a) へ戻る', async () => {
    const off = logA().length;
    let age;
    try {
      await delayA(STALL + 2000);
      await waitUntil(inFlight, 5000, 'the delayed probe to be in flight');
      // 遅らせた問いが答えを返す前(往復中のまま)に NoPrimary へ。猶予が無限なら答えが戻るまで Primary(a) のまま
      await waitDecision(NOPRIMARY, 'NoPrimary while the probe is still in flight', 3 * (STALL + 3000));
      age = inFlightAgeMs();
    } finally {
      await undelay();
    }
    ok(age >= STALL, `the probe had been in flight ${age} ms (stall ${STALL} ms) when the decision changed`);
    // 判定の替わりの行(dleam_probe の `dleam: route` の notice。logging の formatter は形と引数の組のまま出す)
    ok(routeLines(logFrom(off)).length > 0, 'the log has the switch');
  });
}

// ---------------------------------------------------------------- 3 核を止める(接続が閉じる)→ 猶予を待たない
if (T(3)) {
  await step('3 往復中に台 a の Postgres を止める(見張りの接続が閉じ、繋ぎ直せない)→ 往復中の猶予を待たずに NoPrimary。起こし直すと Primary(a)', async () => {
    let tStop, tNo, ageAtStop;
    let stopper;
    try {
      await delayA(60000);
      await waitUntil(inFlight, 5000, 'the delayed probe to be in flight');
      ageAtStop = inFlightAgeMs();
      tStop = Date.now();
      stopper = new Promise((res, rej) => {
        const c = spawn(cluster, ['pg', 'a', 'stop'], { stdio: 'inherit' });
        c.on('exit', code => code === 0 ? res() : rej(new Error(`pg a stop: ${code}`)));
      });
      // 往復中の猶予が残っている間(stall_ms - 往復の経った時間)に NoPrimary へ。猶予を閉じまで延ばしていれば、ここで落ちる
      const left = STALL - ageAtStop;
      await waitDecision(NOPRIMARY, 'NoPrimary after the Postgres stopped', left);
      tNo = Date.now();
      await stopper;
    } finally {
      await rpc('persistent_term', 'erase', '[dleam_test_probe_sleep_ms]');
      await stopper?.catch(() => {});
      sh(['pg', 'a', 'start']);
    }
    console.log(`  NoPrimary ${tNo - tStop} ms after the stop (probe in flight ${ageAtStop} ms at the stop, stall ${STALL} ms)`);
    await waitDecision(SELF, 'Primary(a) after the Postgres started', 30000);
    // 同期の受け手 b が繋ぎ直すまで待つ(次の段の書き込みが同期の待ちで止まらない)
    await waitUntil(() => Number(sqlOn('a', "select count(*) from pg_stat_replication where state = 'streaming'")) > 0,
      60000, 'the standby b to stream again', 500);
  });
}

fe.stop();
restartFront('a', {});
done('ws-c7');
