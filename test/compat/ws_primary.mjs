// 対話の口(/v2)の約束:同期の受け手の無い commit に成功を返さない、切り替えで閉じる、primary でない台から回す
// (設計 06「6-2」の約束。primary.mjs の場面を WebSocket で)。台は壊さない(同期の設定を替えて戻す・b を止めて戻す)。
//
//   node ws_primary.mjs [--patched]   env:FRONT_A / FRONT_B、CLUSTER
//   --patched:Dleam の build(dleam-synccommit を含む)の台。synchronous_commit を下げる道が 42501 になることを見る
import { strictEqual, ok } from 'node:assert/strict';
import { sql } from 'kysely';
import { driver, makePool, kysely, step, done, rejectsCode, setupTenant, tenantUrl, sqlOn, sh, sleep, portB,
         waitRows, rawSession, wire, setupLongPassRole, relayedTransactions } from './ws_common.mjs';

const patched = process.argv.includes('--patched');
const tenantSql = setupTenant();
const d = await driver('1.1.0');
const tag = `p-${Date.now()}`;
const count = name => Number(tenantSql(`select count(*) from items where name = '${name}'`));
const setSync = names => {
  sqlOn('a', `alter system set synchronous_standby_names = '${names}'`);
  sqlOn('a', 'select pg_reload_conf()');
};
const decisionA = async want => {
  // 前段 a の見張りが a を書ける primary と見るまで待つ(HTTP の口で 1 文流して確かめる)
  for (let i = 0; i < 60; i++) {
    const res = await fetch(`http://127.0.0.1:${process.env.FRONT_A ?? 61821}/sql`, {
      method: 'POST',
      headers: { 'Neon-Connection-String': 'postgresql://t_ws:ws-pass@x/ws_db', 'Neon-Raw-Text-Output': 'true' },
      body: JSON.stringify({ query: 'select 1', params: [] }),
    }).catch(() => null);
    if (res && (res.status === 200) === want) return;
    await sleep(200);
  }
  throw new Error(`front-a did not become ${want ? 'writable' : 'unavailable'}`);
};
const fresh = (port) => {
  const c = new d.Client({ connectionString: tenantUrl(port) });
  c.on('error', () => {});
  return c;
};

await step('同期の受け手を空にして commit → 08007 で閉じ、成功を受け取らない', async () => {
  const c = fresh();
  await c.connect();
  const name = `${tag}-empty`;
  await c.query('begin');
  await c.query('insert into items (name) values ($1)', [name]);
  setSync('');
  try {
    await rejectsCode(c.query('commit'), '08007');
  } finally {
    setSync('ANY 1 (b)');
  }
  // 手元では commit 済み(だから「結果が分からない」で、成功とは言わない)
  strictEqual(count(name), 1);
  await decisionA(true);
});

await step('温まった session で、同期を外した台に書く(取引の外の文)→ 08007', async () => {
  const c = fresh();
  await c.connect();
  await c.query('select 1');
  const name = `${tag}-warm`;
  setSync('');
  try {
    await rejectsCode(c.query('insert into items (name) values ($1)', [name]), '08007');
  } finally {
    setSync('ANY 1 (b)');
  }
  await decisionA(true);
});

// 柏木 ゲート 2 の P0:往復の最後の tag が ROLLBACK でも、その前に commit していれば確かめる
const unconfirmed = async (name, prep, text) => {
  const c = fresh();
  await c.connect();
  await c.query('select 1');
  if (prep) await prep(c);
  setSync('');
  try {
    await rejectsCode(c.query(text), '08007');
  } finally {
    setSync('ANY 1 (b)');
  }
  await decisionA(true);
};

await step('P0:`begin; insert; commit; rollback`(最後の ROLLBACK は取引が無い)→ 同期の受け手が無ければ 08007', async () => {
  const name = `${tag}-crb`;
  await unconfirmed(name, null, `begin; insert into items (name) values ('${name}'); commit; rollback`);
  strictEqual(count(name), 1);
});

await step('P0:壊れた取引(E)からの `rollback; insert`(INSERT は取引の外で commit)→ 08007', async () => {
  const name = `${tag}-erb`;
  await unconfirmed(name, async c => {
    await c.query('begin');
    await rejectsCode(c.query('select 1/0'), '22012');
  }, `rollback; insert into items (name) values ('${name}')`);
  strictEqual(count(name), 1);
});

await step('P0:壊れた取引(E)からの ROLLBACK 1 つは確かめない(同期の受け手が無くても通る)', async () => {
  const c = fresh();
  await c.connect();
  await c.query('begin');
  await rejectsCode(c.query('select 1/0'), '22012');
  setSync('');
  try {
    await c.query('rollback');
  } finally {
    setSync('ANY 1 (b)');
  }
  await decisionA(true);
  strictEqual((await c.query('select 1 as one')).rows[0].one, 1);
  await c.end();
});

// 1 つの Sync に Execute を 2 つ:procedure の中で commit(CALL)してから ROLLBACK。node-postgres は 1 つの Sync に
// 1 つの文しか載せないので、生の wire で組む
const callThenRollback = name => [
  wire.parse(`call p_commit('${name}')`), wire.bind(), wire.execute(),
  wire.parse('rollback'), wire.bind(), wire.execute(), wire.sync(),
];

await step('P0:1 つの往復で CALL(中で commit)→ ROLLBACK(生の wire)。受け手があれば CALL・ROLLBACK が通る', async () => {
  const name = `${tag}-call-ok`;
  const s = await rawSession();
  s.send(callThenRollback(name));
  const msgs = await s.until();
  strictEqual(s.errors(msgs).length, 0, JSON.stringify(s.errors(msgs)));
  strictEqual(s.tags(msgs).join(','), 'CALL,ROLLBACK');
  strictEqual(msgs.at(-1).body.toString(), 'I');
  s.close();
  // procedure の中の commit が効いている(ROLLBACK は「取引が無い」で何も戻さない)
  strictEqual(count(name), 1);
});

await step('P0:同じ CALL → ROLLBACK を同期の受け手が無い台で → 08007(CALL の成功を受け取らない)', async () => {
  const name = `${tag}-call`;
  const s = await rawSession();
  setSync('');
  let msgs;
  try {
    s.send(callThenRollback(name));
    msgs = await s.until();
  } finally {
    setSync('ANY 1 (b)');
  }
  const errs = s.errors(msgs);
  strictEqual(errs.length, 1, JSON.stringify(errs));
  strictEqual(errs[0].C, '08007');
  strictEqual(s.tags(msgs).length, 0, `delivered ${s.tags(msgs)}`);
  s.close();
  strictEqual(count(name), 1);
  await decisionA(true);
});

await step('同期の受け手を待って止まった commit を外から cancel → WARNING を拾って 08007', async () => {
  sh(['pg', 'b', 'stop']);
  try {
    const c = fresh();
    await c.connect();
    const name = `${tag}-cancel`;
    const q = c.query('insert into items (name) values ($1)', [name]);
    await sleep(500);
    // superuser で、同期を待っている前段の backend に cancel
    sqlOn('a', "select pg_cancel_backend(pid) from pg_stat_activity where application_name = 'dleam-front' "
      + "and wait_event = 'SyncRep'");
    const e = await rejectsCode(q, '08007');
    ok(/synchronous standby/.test(e.message), e.message);
  } finally {
    sh(['pg', 'b', 'start']);
  }
  for (let i = 0; i < 50; i++) {
    if (sqlOn('a', "select count(*) from pg_stat_replication where application_name = 'b' and state = 'streaming'") === '1') break;
    await sleep(200);
  }
});

await step('session の中で synchronous_commit を off にする往復 → その往復の終わりの確かめで 08007(後ろの守り)', async () => {
  const c = fresh();
  await c.connect();
  if (patched) {
    await rejectsCode(c.query('set synchronous_commit = off'), '42501');
    return;
  }
  // 素の PG では SET は通るが、その往復は idle に戻るので確かめが走り、synchronous_commit = off を見て閉じる
  await rejectsCode(c.query('set synchronous_commit = off'), '08007');
});

await step(`synchronous_commit を下げる道(SET LOCAL・set_config(…, true)・遅延の trigger)→ 42501${patched ? '' : '(patch の台だけ。素の PG では skip)'}`, async () => {
  if (!patched) {
    console.log('skip: the Postgres build lacks dleam-synccommit (42501 needs the patched build)');
    return;
  }
  const pool = makePool(d, { max: 2 });
  const db = kysely(pool);
  await rejectsCode(db.transaction().execute(async trx => {
    await sql`set local synchronous_commit = off`.execute(trx);
  }), '42501');
  await rejectsCode(pool.query("select set_config('synchronous_commit', 'off', true)"), '42501');
  tenantSql(`set role t_ws;
    create or replace function lower_sync() returns trigger language plpgsql as $$
      begin perform set_config('synchronous_commit', 'off', true); return null; end $$;
    drop trigger if exists lower_sync on deferred_t;
    create constraint trigger lower_sync after insert on deferred_t deferrable initially deferred
      for each row execute function lower_sync();`);
  await rejectsCode(pool.query('insert into deferred_t values (1)'), '42501');
  tenantSql('set role t_ws; drop trigger lower_sync on deferred_t');
  await pool.end();
});

await step('25006(読み取り専用の取引で書いた)の後も、書ける primary なら session は続く', async () => {
  const c = fresh();
  await c.connect();
  await c.query('begin read only');
  await rejectsCode(c.query('insert into items (name) values ($1)', [`${tag}-ro`]), '25006');
  await c.query('rollback');
  strictEqual((await c.query('select 1 as one')).rows[0].one, 1);
  await c.end();
});

// 便 C5(契約 2026-12-01_09、設計 D1 4.2 の 1):書ける primary 無しへの替わり(自分の台の同期の受け手が外れた)では、遊んでいる
// session(核の接続を持たない)は閉じない。他の台の primary への替わりで全部閉じるのは ws_c5.mjs の試し 2 と ws_failover.mjs
await step('切り替え(見張りの判定が書ける primary 無しへ替わる):往復の走っている session は 08007、遊んでいる session は閉じず、戻った後の文が通る', async () => {
  const idle = fresh();
  const idleErrors = [];
  idle.removeAllListeners('error');
  idle.on('error', e => idleErrors.push(e));
  await idle.connect();
  await idle.query('select 1');
  const busy = fresh();
  await busy.connect();
  // 居ない受け手を待たせて commit を止める
  setSync('ANY 1 (zz)');
  const q = busy.query('insert into items (name) values ($1)', [`${tag}-switch`]);
  await sleep(300);
  // 判定を替える(受け手の設定が空 = 書ける primary 無し)
  setSync('');
  try {
    await rejectsCode(q, '08007');
  } finally {
    setSync('ANY 1 (b)');
  }
  await decisionA(true);
  // 遊んでいた session は閉じていない(判定が 2 度替わった後も、同じ session で文が通る)
  strictEqual((await idle.query('select 3 as three')).rows[0].three, 3);
  strictEqual(idleErrors.length, 0, `idle session got: ${idleErrors.map(e => `${e.code} ${e.message}`).join('; ')}`);
  await idle.end();
  // 新しい session は通る
  const again = fresh();
  await again.connect();
  strictEqual((await again.query('select 2 as two')).rows[0].two, 2);
  await again.end();
});

await step('書ける primary でない台(front-b)に繋いでも primary の前段へ回されて取引が通る。両方の台が meter.session に同じ id の行', async () => {
  const pool = makePool(d, { port: portB, max: 1 });
  const db = kysely(pool);
  const name = `${tag}-fwd`;
  await db.transaction().execute(async trx => {
    const { rows: [r] } = await sql`select count(*)::int as n from items`.execute(trx);
    await sql`insert into items (name, qty) values (${name}, ${r.n})`.execute(trx);
  });
  strictEqual(count(name), 1);
  await pool.end();
  await sleep(300);
  // 回した側(b)は client の列、回された側(a)は実行の列。取引の行(meter.request)は a だけが書く
  const rows = await waitRows(`select session_id, node, forwarded_from, client_node, forwarded_to, transactions, authed
    from meter.session where client_node = 'b' and node is not null and at > now() - interval '30 seconds'`);
  ok(rows.length >= 1, 'no forwarded session row');
  const s = rows.at(-1);
  strictEqual(s.node, 'a');
  strictEqual(s.forwarded_from, 'b');
  strictEqual(s.forwarded_to, 'a');
  strictEqual(s.authed, true);
  const tx = await waitRows(`select node, forwarded_from, client_node from meter.request where session_id = '${s.session_id}'`);
  ok(tx.length >= 1, 'no transaction row');
  ok(tx.every(r => r.node === 'a' && r.forwarded_from === 'b' && r.client_node === null), JSON.stringify(tx));
});

// r4:回した session の 3 本(既定の繋ぎ方で最初の問いが extended・pipelineConnect false・savepoint の Kysely)。
// 逆の向き(a → b)は ws_failover.mjs(b を昇格させ、a を b の standby に作り直した後)
setupLongPassRole();
await relayedTransactions(d, { port: portB, from: 'b', to: 'a', tag: `${tag}-ba`, count });

await step('他の台に着いた CancelRequest は、その台の session へ回る', async () => {
  // a の session に、b の前段から cancel を送る
  const c = fresh();
  await c.connect();
  const q = c.query('select pg_sleep(5)');
  await sleep(300);
  const canceller = new d.Client({ connectionString: tenantUrl(portB) });
  canceller.cancel(c, c.activeQuery);
  await rejectsCode(q, '57014');
  await c.end();
});

done('ws primary');
