// 便 C3(契約 2026-12-01_09、設計 `_contract/2026-12-01_09/D0/design.v0.md` の 5 節と 8 節の C3):LISTEN の聞き役と配り。
// テナントで誰かが聞いている間だけ、前段の聞き役(dleam_listen、application_name = dleam-listen)が核の接続を 1 本持ち、
// 届いた通知をその channel を聞いている session へ配る。試し 1〜6(○ は壊した build で落ちることを listen-c3-mutants.sh が
// 見る)。試し 7 は聞き役の生死の確かめ(便 CX)。LISTEN / NOTIFY と 3,000 通は ws.mjs の段。合否は性質で縛り、待つのは条件が成るまで。
//
//   node ws_listen.mjs [試しの番号の正規表現]   env:FRONT_A、CLUSTER、DLEAM_CI_DIR
import { strictEqual, ok, deepStrictEqual } from 'node:assert/strict';
import { step, done, sleep, restartFront, rawSession, wire, sqlOn, waitRows } from './ws_common.mjs';

const only = new RegExp(process.argv[2] ?? '.');
const T = n => only.test(String(n));

// ---------------------------------------------------------------- テナント(c3_000〜c3_004、持ち主 t_c3、もう 1 つの role t_c3b)
const ROLE = 't_c3', ROLE_B = 't_c3b', PASS = 'c3-pass', NT = 5;
const dbName = i => `c3_${String(i).padStart(3, '0')}`;
for (const r of [ROLE, ROLE_B]) {
  if (sqlOn('a', `select count(*) from pg_roles where rolname = '${r}'`) === '0') sqlOn('a', `create role ${r} login password '${PASS}'`);
}
const have = new Set(sqlOn('a', "select string_agg(datname, ',') from pg_database where datname like 'c3\\_%'").split(','));
for (let i = 0; i < NT; i++) if (!have.has(dbName(i))) sqlOn('a', `create database ${dbName(i)} owner ${ROLE}`);

const waitUntil = async (cond, ms, what) => {
  const deadline = Date.now() + ms;
  for (;;) {
    const v = await cond();
    if (v) return v;
    if (Date.now() > deadline) throw new Error(`timed out waiting for ${what}`);
    await sleep(50);
  }
};
// 聞き役の核の接続(テナントの database、application_name = dleam-listen)
const listeners = i => Number(sqlOn('a', `select count(*) from pg_stat_activity where datname = '${dbName(i)}' `
  + "and application_name = 'dleam-listen'"));

// 生の session(WebSocket の /v2)。前段の pid(BackendKeyData)を myPid に
const session = async (i, role = ROLE) => {
  const s = await rawSession({ user: role, database: dbName(i), pass: PASS });
  const k = s.first.find(m => m.type === 'K');
  s.myPid = k.body.readInt32BE(0);
  return s;
};
const parseA = m => {
  const pid = m.body.readInt32BE(0);
  const [channel, payload] = m.body.subarray(4).toString('utf8').split('\0');
  return { pid, channel, payload };
};
// 1 往復(simple Query)。誤りがあれば投げる。返すのは ReadyForQuery までの message
const q = async (s, text) => {
  s.send([wire.query(text)]);
  const msgs = await s.until();
  // 問いを送った後、前段がそれを受ける前に配った通知は ReadyForQuery の前に並ぶ:落とさずに数える
  s.got = (s.got ?? []).concat(msgs.filter(m => m.type === 'A').map(m => parseA(m)));
  const errs = s.errors(msgs);
  if (errs.length) throw Object.assign(new Error(`${text}: ${errs[0].C} ${errs[0].M}`), { code: errs[0].C });
  return msgs;
};
// 届いた NotificationResponse を s.msgs から取り出す({pid, channel, payload})
const notes = s => {
  const out = [];
  for (let i = 0; i < s.msgs.length;) {
    if (s.msgs[i].type === 'A') out.push(parseA(s.msgs.splice(i, 1)[0])); else i++;
  }
  s.got = (s.got ?? []).concat(out);
  return s.got;
};
const waitNotes = (s, n, ms = 5000) => waitUntil(() => notes(s).length >= n, ms, `${n} notifications`);
// 目印の通知(channel m)が届くまで待つ。配りは commit の順で、聞き役から session へは順のまま送るので、目印より前に
// commit された通知が届くなら目印より前に並ぶ(「届かない」を時間の幅でなく目印で見る。柏木 C3 ゲート 2 の P1-5)
const waitMark = (s, tag, ch = 'm') => waitUntil(() => notes(s).some(n => n.channel === ch && n.payload === tag), 5000, `mark ${tag}`);
// 目印を除いた payload を取り出す
const payloads = s => take(s).filter(n => n.channel !== 'm').map(n => n.payload);
const take = s => { const g = notes(s); s.got = []; return g; };
// 届かないことを見る:ms の間待って、届いた分を返す
const quiet = async (ss, ms = 700) => { await sleep(ms); return ss.map(s => take(s)); };
// FATAL を受けて閉じるのを待つ
const fatalOf = async (s, ms = 10000) => {
  await waitUntil(() => s.closed || s.errors(s.msgs).length > 0, ms, 'FATAL');
  await waitUntil(() => s.closed, ms, 'close');
  return s.errors(s.msgs).at(-1);
};

const base = { ws_tenant_sessions: 16, concurrency: 2, queue_wait_ms: 2000, tenant_wal_bytes_per_s: 0 };
const restart = extra => restartFront('a', { ...base, ...extra });

// ---------------------------------------------------------------- 1 ○ 配りと絞り
if (T(1)) {
  restart({});
  await step('1 ○ A が LISTEN x、B(同じテナント、別の role)の NOTIFY x が A に 1 度だけ届く。ROLLBACK した通知は届かない。他のテナント・他の channel には届かない', async () => {
    const A = await session(0), C = await session(0), D = await session(1), B = await session(0, ROLE_B);
    await q(A, 'listen x');
    await q(C, 'listen y');     // 聞き役は x と y の両方を聞く(channel で絞らない build なら A に y が届く)
    await q(D, 'listen x');     // 他のテナントの同じ名の channel
    await q(B, "notify x, 'one'");
    await waitNotes(A, 1);
    await q(B, "notify y, 'why'");
    await waitNotes(C, 1);
    await q(B, 'begin'); await q(B, "notify x, 'rolled'"); await q(B, 'rollback');
    // 目印:x と y に 'end' を 1 つの取引で。A・C がそれを受けた時点で、それより前の通知は全部届いている
    await q(B, "notify x, 'end'; notify y, 'end'");
    await waitUntil(() => notes(A).some(n => n.payload === 'end'), 5000, 'A to get end');
    await waitUntil(() => notes(C).some(n => n.payload === 'end'), 5000, 'C to get end');
    // 他のテナントの目印(D の聞き役は別)
    const B1 = await session(1, ROLE_B);
    await q(B1, "notify x, 'endD'");
    await waitUntil(() => notes(D).some(n => n.payload === 'endD'), 5000, 'D to get endD');
    const [a, c, d] = [notes(A), notes(C), notes(D)];
    deepStrictEqual(a.map(n => [n.channel, n.payload]), [['x', 'one'], ['x', 'end']], 'A gets x once, not y, not the rolled-back one');
    deepStrictEqual(c.map(n => [n.channel, n.payload]), [['y', 'why'], ['y', 'end']]);
    deepStrictEqual(d.map(n => [n.channel, n.payload]), [['x', 'endD']], 'another tenant does not get it');
    B1.close();
    // pid は送った session(B)の前段の pid に書き替える(B が最後に借りた核の pid)
    strictEqual(a[0].pid, B.myPid, `pid ${a[0].pid} (B's front pid ${B.myPid})`);
    for (const s of [A, B, C, D]) s.close();
  });
}

// ---------------------------------------------------------------- 2 2 つの session、UNLISTEN(同じ取引・別の取引)と下塗り
if (T(2)) {
  restart({});
  await step('2 2 つの session が同じ channel で各 1 度。取引の中の LISTEN、ROLLBACK した LISTEN、同じ取引の UNLISTEN、別の取引の UNLISTEN(下塗り)', async () => {
    const A1 = await session(2), A2 = await session(2), A3 = await session(2), A4 = await session(2), B = await session(2, ROLE_B);
    const all = [A1, A2, A3, A4];
    for (const s of all) await q(s, 'listen m');                                // 目印の channel(waitMark)
    // B が x に payload を、続けて同じ取引で目印を送り、4 つが目印を受けるまで待つ
    const round = async (p, tag) => { await q(B, `notify x, '${p}'; notify m, '${tag}'`); for (const s of all) await waitMark(s, tag); };
    await q(A1, 'listen x');                                                    // 取引の外
    await q(A2, 'begin'); await q(A2, 'listen x'); await q(A2, 'commit');       // 取引の中
    await q(A3, 'begin'); await q(A3, 'listen x'); await q(A3, 'rollback');     // 巻き戻した LISTEN
    await q(A4, 'begin'); await q(A4, 'listen x'); await q(A4, 'unlisten x'); await q(A4, 'commit');  // 同じ取引の UNLISTEN
    await round('n1', 'k1');
    let [g1, g2, g3, g4] = all.map(payloads);
    deepStrictEqual([g1, g2], [['n1'], ['n1']], 'each listener once');
    deepStrictEqual([g3, g4], [[], []], 'the rolled-back LISTEN and LISTEN+UNLISTEN in one transaction do not listen');
    // 別の取引を何度か流す(取引ごとに新しく借りる。下塗りが無ければ尾が集まりを空と読み、A1 が聞かなくなる)
    for (let i = 0; i < 3; i++) await q(A1, 'select 1');
    await round('n2', 'k2');
    [g1, g2, g3, g4] = all.map(payloads);
    deepStrictEqual([g1, g2], [['n2'], ['n2']], 'still listening after other transactions');
    // 別の取引で UNLISTEN(BEGIN・UNLISTEN・COMMIT を別の往復で)
    await q(A1, 'begin'); await q(A1, 'unlisten x'); await q(A1, 'commit');
    await round('n3', 'k3');
    [g1, g2, g3, g4] = all.map(payloads);
    deepStrictEqual([g1, g2], [[], ['n3']], 'A1 unlistened in another transaction');
    await q(A2, 'unlisten x');
    await round('n4', 'k4');
    [g1, g2, g3, g4] = all.map(payloads);
    deepStrictEqual([g1, g2, g3, g4], [[], [], [], []], 'nobody listens');
    for (const s of [A1, A2, A3, A4, B]) s.close();
  });
}

// ---------------------------------------------------------------- 3 取引の間に割り込まない、順
if (T(3)) {
  restart({});
  await step('3 A が取引の中・往復の間に居る間の通知は、A の取引・往復の終わりの後に届く。commit の順が保たれる', async () => {
    const A = await session(3), B = await session(3, ROLE_B);
    await q(A, 'listen x');
    await q(A, 'begin'); await q(A, 'select 1');
    for (const p of ['a', 'b', 'c']) await q(B, `notify x, '${p}'`);
    const [inTx] = await quiet([A], 800);
    deepStrictEqual(inTx, [], 'no notification inside the transaction');
    const commit = await q(A, 'commit');
    ok(commit.every(m => m.type !== 'A'), 'nothing before the ReadyForQuery of COMMIT');
    await waitNotes(A, 3);
    deepStrictEqual(take(A).map(n => n.payload), ['a', 'b', 'c'], 'commit order');
    // 往復の間(取引の外の長い文)。A の文が核で走り出したのを pg_stat_activity で見てから B が通知する(時間で前提を作らない。
    // 柏木 C3 ゲート 2 の P0-1)。文は 3 秒眠るので、B の往復は A の往復の中に入る
    A.send([wire.query('select pg_sleep(3)')]);
    await waitUntil(() => sqlOn('a', `select count(*) from pg_stat_activity where datname = '${dbName(3)}' `
      + "and state = 'active' and query like '%pg_sleep(3)%' and query not like '%pg_stat_activity%'") === '1', 5000, "A's pg_sleep to be running");
    await q(B, "notify x, 'during'");
    ok(sqlOn('a', `select count(*) from pg_stat_activity where datname = '${dbName(3)}' `
      + "and state = 'active' and query like '%pg_sleep(3)%' and query not like '%pg_stat_activity%'") === '1', "B's NOTIFY committed while A's round trip was still running");
    const rt = await A.until();
    ok(rt.every(m => m.type !== 'A'), `not inside the round trip (${rt.map(m => m.type).join('')})`);
    await waitNotes(A, 1);
    deepStrictEqual(take(A).map(n => n.payload), ['during']);
    // 取引の外で黙っている間はすぐ届く
    await q(B, "notify x, 'idle'");
    await waitNotes(A, 1, 2000);
    deepStrictEqual(take(A).map(n => n.payload), ['idle']);
    A.close(); B.close();
  });
}

// ---------------------------------------------------------------- 4 聞き役の本数
if (T(4)) {
  restart({});
  await step('4 聞き役の本数:テナントで誰かが聞いている間 1 本、全部が閉じて約 1 秒で 0。UNLISTEN で空になった session は開いたまま', async () => {
    strictEqual(listeners(4), 0);
    const A = await session(4), A2 = await session(4), A3 = await session(4);
    await q(A, 'listen x'); await q(A2, 'listen y'); await q(A3, 'listen x');
    strictEqual(listeners(4), 1, 'one listener for the tenant');
    A.close(); A3.close();
    await sleep(1500);
    strictEqual(listeners(4), 1, 'still one while A2 listens');
    await q(A2, 'unlisten y');
    const t0 = Date.now();
    await waitUntil(() => listeners(4) === 0, 5000, 'the listener to close');
    const ms = Date.now() - t0;
    console.log(`     測り:集まりが空になってから聞き役が閉じるまで ${ms} ms`);
    ok(ms >= 700, `closed too early (${ms} ms)`);
    await sleep(300);
    await q(A2, 'select 1');   // 聞き役が閉じても、聞いていない session は 57P01 にならない
    ok(!A2.closed);
    // 閉じた後にまた聞けば新しい聞き役で届く
    const B = await session(4, ROLE_B);
    await q(A2, 'listen z');
    strictEqual(listeners(4), 1);
    await q(B, "notify z, 'again'");
    await waitNotes(A2, 1);
    A2.close(); B.close();
    await waitUntil(() => listeners(4) === 0, 5000, 'the listener to close');
  });
}

// ---------------------------------------------------------------- 5 ○ 読まない客
if (T(5)) {
  // 上限は既定の 1 MiB。1 回の取引の通知の束(約 4MB)は上限を越えるが、読んでいる C は切らない(越えたまま 2 秒で切る)
  restart({});
  await step('5 ○ 読まない客:A が読まずに通知を溜め、notify_backlog_bytes(既定 1 MiB)を越えたまま 2 秒で A だけ 54000、C には届き続ける', async () => {
    const since = new Date(Date.now() - 1000).toISOString();   // meter.session.at は session の始まり
    const A = await session(0), C = await session(0), B = await session(0, ROLE_B);
    await q(A, 'listen big'); await q(C, 'listen big');
    // A は読まない(kernel の受けの窓が埋まると前段の WebSocket の送りが溜まる)。ws の受けは自分で socket を resume し直す
    // (受けの drain)ので、resume を塞いでから止める
    const sock = A.sock._socket;
    sock.resume = () => sock;
    sock.pause();
    // 中身は乱数の hex(WebSocket の permessage-deflate で縮まないように。'ppp…' だと千分の 1 に縮んで kernel の窓に収まった)。
    // 1 通 7,872 byte、1 回 500 通で約 4MB(縮めて約 2MB)、計 約 80MB(台の kernel の窓 約 10MB より十分大きく)
    const per = 500, rounds = 20;
    let sent = 0;
    for (let r = 0; r < rounds; r++) {
      await q(B, `select pg_notify('big', g || ':' || (select string_agg(md5(random()::text || g || i), '') `
        + `from generate_series(1, 246) i)) from generate_series(${sent + 1}, ${sent + per}) g`);
      sent += per;
      await waitUntil(() => notes(C).length >= sent || C.closed, 20000, `C to receive ${sent}`);
      ok(!C.closed, `C was closed: ${JSON.stringify(C.errors(C.msgs))}`);
    }
    strictEqual(notes(C).length, sent, 'C keeps receiving all');
    ok(!C.closed);
    // A が読み直せば、溜まっていた分の後ろに FATAL 54000 が届いて閉じる
    delete sock.resume;
    sock.resume();
    const e = await fatalOf(A, 30000);
    const gotA = notes(A).length;
    console.log(`     測り:送った ${sent} 通、A が切られるまでに受けた ${gotA} 通、C は ${notes(C).length} 通`);
    strictEqual(e?.C, '54000', JSON.stringify(e));
    ok(/not reading notifications/.test(e.M), e.M);
    ok(gotA < sent, 'A was cut before getting everything');
    // 前段の記録の limit_hit = notify_backlog は meter.session の CHECK が値を受ける時だけ縛る(DDL は infra/meter。便 C3 では
    // 触れない ── result の「鷹野さんの決めが要る所」)。受けない間は行ごと断られる(meter の log に 23514)
    const admits = sqlOn('a', "select count(*) from pg_constraint where conname = 'session_limit_hit_check' "
      + "and pg_get_constraintdef(oid) like '%notify_backlog%'", 'dleam_meter') === '1';
    if (admits) {
      const rows = await waitRows(`select close_reason, limit_hit from meter.session where database = '${dbName(0)}' `
        + `and at >= '${since}' and close_reason = '54000'`, 1, 100);
      deepStrictEqual(rows, [{ close_reason: '54000', limit_hit: 'notify_backlog' }], `meter.session: ${JSON.stringify(rows)}`);
    } else {
      console.log('     注:meter.session の limit_hit の CHECK に notify_backlog が無い(DDL 待ち)。記録の行は見ない');
    }
    // C と B は止まらない
    await q(B, "select pg_notify('big', 'after')");
    await waitUntil(() => notes(C).some(n => n.payload === 'after'), 5000, 'C to keep receiving');
    C.close(); B.close();
  });
}

// ---------------------------------------------------------------- 6 ○ 聞き役を失った
if (T(6)) {
  restart({});
  await step('6 ○ 聞き役の核の接続を pg_terminate_backend で切ると、聞いている session が 57P01 で閉じる(聞いていない session は続く)', async () => {
    const A = await session(1), A2 = await session(1), N = await session(1), B = await session(1, ROLE_B);
    await q(A, 'listen x'); await q(A2, 'listen y');
    strictEqual(listeners(1), 1);
    sqlOn('a', `select pg_terminate_backend(pid) from pg_stat_activity where datname = '${dbName(1)}' and application_name = 'dleam-listen'`);
    for (const s of [A, A2]) {
      const e = await fatalOf(s);
      strictEqual(e?.C, '57P01', JSON.stringify(e));
      ok(/listener of this tenant was lost/.test(e.M), e.M);
    }
    await q(N, 'select 1');
    ok(!N.closed, 'a session that is not listening goes on');
    // 繋ぎ直して聞けば届く
    const A3 = await session(1);
    await q(A3, 'listen x');
    await q(B, "notify x, 'back'");
    await waitNotes(A3, 1);
    for (const s of [N, A3, B]) s.close();
  });
}

// ---------------------------------------------------------------- 7 ○ 聞き役の生死の確かめ(便 CX、柏木 C3 ゲート 2 の P1-1)
if (T(7)) {
  restart({});
  await step('7 ○ 聞き役の核の backend を SIGSTOP で止める(接続は開いたまま答えない)と、10 秒ごとの SELECT 1 が 5 秒の内に答えず、聞いている session が 57P01 で閉じる', async () => {
    const A = await session(4), N = await session(4);
    await q(A, 'listen x');
    const pid = Number(sqlOn('a', `select pid from pg_stat_activity where datname = '${dbName(4)}' and application_name = 'dleam-listen'`));
    ok(pid > 0, `listener backend pid ${pid}`);
    const t0 = Date.now();
    process.kill(pid, 'SIGSTOP');
    let e;
    try {
      e = await fatalOf(A, 30000);
    } finally {
      process.kill(pid, 'SIGCONT');
    }
    const ms = Date.now() - t0;
    console.log(`     測り:止めてから A が閉じるまで ${ms} ms`);
    strictEqual(e?.C, '57P01', JSON.stringify(e));
    ok(/listener of this tenant was lost/.test(e.M), e.M);
    ok(ms < 16000, `closed within ping interval + deadline (${ms} ms)`);
    await q(N, 'select 1');
    ok(!N.closed, 'a session that is not listening goes on');
    N.close();
    await waitUntil(() => listeners(4) === 0, 10000, 'the stopped listener backend to go away');
  });
}

done('ws_listen');
