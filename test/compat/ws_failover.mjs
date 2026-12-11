// 対話の口(/v2)の昇格(設計 06「6-2」の約束:昇格で session が 57P01 で閉じ、新しい session は新しい primary に着く)。
// 台を壊すので CI の最後に流す。始めに cluster.sh up で台を作り直す(取引の締め切りは 3 秒に縮める)。
//
//   node ws_failover.mjs   env:FRONT_A / FRONT_B、CLUSTER、DLEAM_CI_SHIPMENT(素の PG の台では試験の build)
import { strictEqual, ok } from 'node:assert/strict';
import { driver, step, done, rejectsCode, setupTenant, tenantUrl, sqlOn, sh, sleep, portA, portB, setupLongPassRole,
         relayedTransactions } from './ws_common.mjs';

sh(['up'], { DLEAM_CI_LIMITS: JSON.stringify({ tx_deadline_ms: 3000 }) });
setupTenant();
setupLongPassRole();
const d = await driver('1.1.0');
const client = async port => {
  const c = new d.Client({ connectionString: tenantUrl(port) });
  c.errors = [];
  c.on('error', e => c.errors.push(e));
  await c.connect();
  await c.query('select 1');
  return c;
};
const closedWith = async (c, ms = 5000) => {
  for (let i = 0; i < ms / 50 && c.errors.length === 0; i++) await sleep(50);
  return c.errors[0];
};

await step('昇格の前:front-a は自分で、front-b は a へ回して取引が通る', async () => {
  for (const port of [portA, portB]) {
    const c = await client(port);
    await c.query('begin');
    await c.query("insert into items (name) values ('failover-before')");
    await c.query('commit');
    await c.end();
  }
});

// 便 C5(契約 2026-12-01_09、設計 D1 4.2 の 1):primary が止まった間(書ける primary 無し)は、遊んでいる session を閉じない。
// その間の文は queue_wait_ms 待って ERROR 57P03(session は残る)。書ける primary が他の台へ移った時(b の昇格)に 57P01 で閉じる
let onA, viaB;
await step('書ける primary が無い間の新しい session は締め切りまで待って 57P03。a の遊ぶ session と b から回した session は閉じず、文は 57P03 で断られる', async () => {
  onA = await client(portA);
  viaB = await client(portB);
  sh(['pg', 'a', 'stop']);
  await sleep(1500);
  const c = new d.Client({ connectionString: tenantUrl(portB) });
  c.on('error', () => {});
  const t0 = performance.now();
  await rejectsCode(c.connect().then(() => c.query('select 1')), '57P03');
  ok(performance.now() - t0 >= 10000, `${Math.round(performance.now() - t0)} ms`);
  // 書ける primary 無しが 10 秒続いた後:遊ぶ session は閉じていない。文は ERROR 57P03(FATAL でない)
  strictEqual(onA.errors.length, 0, `a: ${onA.errors[0]?.code} ${onA.errors[0]?.message}`);
  strictEqual(viaB.errors.length, 0, `b: ${viaB.errors[0]?.code} ${viaB.errors[0]?.message}`);
  await rejectsCode(onA.query('select 1'), '57P03');
  await rejectsCode(viaB.query('select 1'), '57P03');
  strictEqual(onA.errors.length + viaB.errors.length, 0);
});

await step('b を昇格させると、a の session も b から回した session も 57P01 で閉じ、新しい session は b に着く(front-b は自分で、front-a は b へ回す)', async () => {
  sh(['pg', 'b', 'promote']);
  sqlOn('b', "alter system set synchronous_standby_names = 'ANY 1 (a)'");
  sqlOn('b', 'select pg_reload_conf()');
  const [ea, eb] = await Promise.all([closedWith(onA, 15000), closedWith(viaB, 15000)]);
  ok(ea && eb, `a: ${ea?.message}, b: ${eb?.message}`);
  strictEqual(ea.code, '57P01');
  strictEqual(eb.code, '57P01');
  await sleep(1500);
  for (const port of [portB, portA]) {
    const c = await client(port);
    strictEqual((await c.query('select pg_is_in_recovery()::text as r')).rows[0].r, 'false');
    await c.end();
  }
});

await step('同期の受け手の居ない新しい primary への書き込みは成功を返さない(締め切りの cancel で同期の待ちが解かれ 08007)', async () => {
  const c = await client(portB);
  const e = await rejectsCode(c.query("insert into items (name) values ('failover-nosync')"), '08007');
  ok(/synchronous standby/.test(e.message), e.message);
});

// r4:a を新しい primary(b)の同期の standby に作り直し、front-a に着いた session が b へ回される向き(a → b)で
// 回した session の 3 本を流す(b → a は ws_primary.mjs)
let standbyA = false;
await step('a を b の standby に作り直す(同期の受け手 a)と、front-a は b へ回して取引が通る', async () => {
  sh(['standby', 'a', 'b']);
  for (let i = 0; i < 50; i++) {
    if (sqlOn('b', "select count(*) from pg_stat_replication where application_name = 'a' and state = 'streaming'") === '1') break;
    await sleep(200);
  }
  strictEqual(sqlOn('b', "select count(*) from pg_stat_replication where application_name = 'a' and state = 'streaming'"), '1');
  await sleep(1500);
  const c = await client(portA);
  await c.query('begin');
  await c.query("insert into items (name) values ('failover-after')");
  await c.query('commit');
  await c.end();
  standbyA = true;
});
if (standbyA) {
  const tag = `f-${Date.now()}`;
  const count = name => Number(sqlOn('b', `select count(*) from items where name = '${name}'`, 'ws_db'));
  await relayedTransactions(d, { port: portA, from: 'a', to: 'b', tag, count });
}

done('ws failover');
