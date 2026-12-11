// 対話の口(/v2)の互換:本物の @neondatabase/serverless の Pool を Kysely の PostgresDialect に渡し、
// `db.transaction().execute(fn)` で「読んで JS で分けて書く」取引を流す(設計 06「6-2」の互換)。
//
//   node ws.mjs <1.1.0|1.0.2>   env:FRONT_A、CLUSTER
import { strictEqual, deepStrictEqual, ok } from 'node:assert/strict';
import ws from 'ws';
import { sql } from 'kysely';
import { driver, makePool, kysely, step, done, rejectsCode, setupTenant, tenantUrl, portA, sleep, rawSession, wire } from './ws_common.mjs';

const version = process.argv[2];
if (!['1.1.0', '1.0.2'].includes(version)) throw new Error('usage: node ws.mjs <1.1.0|1.0.2>');
const tenantSql = setupTenant();
const d = await driver(version);
const pool = makePool(d);
const db = kysely(pool);
const tag = `${version}-${Date.now()}`;

await step(`[${version}] wsProxy の既定(host + '/v2')のままで来る`, async () => {
  const seen = [];
  // 既定の wsProxy は port を持たないので、URL を記録してから前段の port に付け替える
  class Spy extends ws {
    constructor(url, ...rest) {
      seen.push(String(url));
      super(String(url).replace('ws://127.0.0.1/v2', `ws://127.0.0.1:${portA}/v2`), ...rest);
    }
  }
  const saved = [d.neonConfig.webSocketConstructor, d.neonConfig.wsProxy];
  d.neonConfig.webSocketConstructor = Spy;
  d.neonConfig.wsProxy = undefined;
  try {
    const c = new d.Client({ connectionString: tenantUrl(5432) });
    await c.connect();
    const r = await c.query('select 1 as one');
    deepStrictEqual(r.rows, [{ one: 1 }]);
    await c.end();
  } finally {
    [d.neonConfig.webSocketConstructor, d.neonConfig.wsProxy] = saved;
  }
  ok(seen[0].startsWith('ws://127.0.0.1/v2'), seen[0]);
});

await step(`[${version}] Kysely の取引:set_config を畳んだ文 → 読み → JS で分岐 → 書き → commit`, async () => {
  const name = `kysely-${tag}`;
  const out = await db.transaction().execute(async trx => {
    await sql`select set_config('app.user', ${'u1'}, true), set_config('app.role', ${'owner'}, true),
              set_config('app.req', ${tag}, true)`.execute(trx);
    const { rows: [acct] } = await sql`select balance from accounts where id = 1`.execute(trx);
    const qty = acct.balance >= 0 ? 7 : -1;
    const { rows: [who] } = await sql`select current_setting('app.role', true) as role`.execute(trx);
    strictEqual(who.role, 'owner');
    await sql`insert into items (name, qty) values (${name}, ${qty})`.execute(trx);
    return qty;
  });
  strictEqual(out, 7);
  // commit の後に別の接続で書けている(superuser で台を直に見る)
  strictEqual(tenantSql(`select qty from items where name = '${name}'`), '7');
});

await step(`[${version}] fn の中で投げたら ROLLBACK で何も残らない`, async () => {
  const name = `rollback-${tag}`;
  await (async () => {
    try {
      await db.transaction().execute(async trx => {
        await sql`insert into items (name) values (${name})`.execute(trx);
        throw new Error('boom');
      });
    } catch (e) {
      strictEqual(e.message, 'boom');
      return;
    }
    throw new Error('did not throw');
  })();
  strictEqual(tenantSql(`select count(*) from items where name = '${name}'`), '0');
});

await step(`[${version}] serializable の取引と、並べた 2 本の衝突で 40001`, async () => {
  const one = await db.transaction().setIsolationLevel('serializable').execute(async trx =>
    (await sql`select current_setting('transaction_isolation') as iso`.execute(trx)).rows[0].iso);
  strictEqual(one, 'serializable');
  // 2 本が互いの読んだ行を書く(write skew)
  let gate;
  const both = new Promise(r => { gate = r; });
  let reads = 0;
  const run = (me, other) => db.transaction().setIsolationLevel('serializable').execute(async trx => {
    const { rows: [r] } = await sql`select sum(balance)::int as s from accounts`.execute(trx);
    if (++reads === 2) gate();
    await both;
    await sql`update accounts set balance = ${r.s - 1} where id = ${me}`.execute(trx);
    void other;
  });
  const results = await Promise.allSettled([run(1, 2), run(2, 1)]);
  const codes = results.map(r => r.status === 'rejected' ? r.reason.code : 'ok').sort();
  deepStrictEqual(codes, ['40001', 'ok']);
});

await step(`[${version}] 取引の外の文:connect の hook(SET search_path TO DEFAULT)と続く INSERT・SELECT`, async () => {
  const p = makePool(d, { max: 2 });
  p.on('connect', c => c.query('SET search_path TO DEFAULT'));
  const name = `auto-${tag}`;
  await p.query('insert into items (name) values ($1)', [name]);
  const r = await p.query('select count(*)::int as n from items where name = $1', [name]);
  strictEqual(r.rows[0].n, 1);
  await p.end();
});

await step(`[${version}] pipelineConnect の既定と false の両方で繋がる`, async () => {
  for (const pipelineConnect of ['password', false]) {
    const c = new d.Client({ connectionString: tenantUrl() });
    c.neonConfig.pipelineConnect = pipelineConnect;
    await c.connect();
    strictEqual((await c.query('select 41 + 1 as n')).rows[0].n, 42);
    await c.end();
  }
});

await step(`[${version}] 誤った password で 28P01`, async () => {
  for (const pipelineConnect of ['password', false]) {
    const c = new d.Client({ connectionString: tenantUrl(portA, 'wrong') });
    c.neonConfig.pipelineConnect = pipelineConnect;
    c.on('error', () => {});
    const e = await rejectsCode(c.connect().then(() => c.query('select 1')), '28P01');
    ok(/password authentication failed for user "t_ws"/.test(e.message), e.message);
  }
});

await step(`[${version}] 名前付きの文、1 つの simple Query に複数の文`, async () => {
  const c = await pool.connect();
  try {
    for (const v of [1, 2]) {
      const r = await c.query({ name: 'ws_named', text: 'select $1::int + 1 as n', values: [v] });
      strictEqual(r.rows[0].n, v + 1);
    }
    const multi = await c.query('select 1 as a; select 2 as b');
    strictEqual(multi.length, 2);
    deepStrictEqual(multi.map(r => r.rows[0]), [{ a: 1 }, { b: 2 }]);
  } finally {
    c.release();
  }
});

await step(`[${version}] savepoint(Kysely の controlled transaction の savepoint)`, async () => {
  const name = `sp-${tag}`;
  const trx = await db.startTransaction().execute();
  await sql`insert into items (name) values (${name + '-kept'})`.execute(trx);
  const sp = await trx.savepoint('sp1').execute();
  await sql`insert into items (name) values (${name + '-dropped'})`.execute(sp);
  await sp.rollbackToSavepoint('sp1').execute();
  await trx.commit().execute();
  strictEqual(tenantSql(`select string_agg(name, ',') from items where name like '${name}-%'`), `${name}-kept`);
});

// 便 C3(契約 2026-12-01_09):核の接続は取引の間だけ借りるので、LISTEN は前段のテナントの聞き役(dleam_listen)が配る。
// C1 で断っていた段を元の形へ戻した(設計 8 節の C3 の試し 7)
await step(`[${version}] LISTEN / NOTIFY の通知が届く`, async () => {
  const listener = new d.Client({ connectionString: tenantUrl() });
  await listener.connect();
  const got = new Promise(r => listener.on('notification', n => r(n)));
  await listener.query('listen ws_chan');
  await pool.query(`notify ws_chan, '${tag}'`);
  const n = await Promise.race([got, sleep(3000).then(() => null)]);
  ok(n, 'no notification');
  strictEqual(n.channel, 'ws_chan');
  strictEqual(n.payload, tag);
  await listener.end();
});

if (version === '1.1.0') {
  await step(`[${version}] P1-2:確かめの問いの間に届いた通知も捨てない(3,000 通、受け手は往復を流し続ける)`, async () => {
    const fresh = () => { const c = new d.Client({ connectionString: tenantUrl() }); c.on('error', () => {}); return c; };
    const l = fresh();
    await l.connect();
    let got = 0;
    l.on('notification', () => { got++; });
    await l.query('listen r2_notify');
    const s = fresh();
    await s.connect();
    const N = 3000;
    let stop = false;
    // 受け手は取引の外の往復を流し続ける(往復ごとに確かめの問いが走る)
    const busy = (async () => { let n = 0; while (!stop) { await l.query('select 1'); n++; } return n; })();
    for (let i = 0; i < N; i += 100) {
      await s.query(`select pg_notify('r2_notify', g::text) from generate_series(${i}, ${i + 99}) g`);
    }
    for (let i = 0; i < 100 && got < N; i++) await sleep(100);
    stop = true;
    const rts = await busy;
    console.log(`     sent ${N}, received ${got}, listener round trips ${rts}`);
    strictEqual(got, N);
    await Promise.all([l.end(), s.end()]);
  });

  await step(`[${version}] P1-6:COMMIT の後ろに留める 8 万行が、留めずに流すのと同じ桁で返る`, async () => {
    const c = new d.Client({ connectionString: tenantUrl() });
    c.on('error', () => {});
    await c.connect();
    const time = async q => { const t = performance.now(); await c.query(q); return performance.now() - t; };
    await time('select generate_series(1, 1000)');
    const plain = await time('select generate_series(1, 80000)');
    const held = await time('begin; commit; select generate_series(1, 80000)');
    console.log(`     80,000 rows: plain ${Math.round(plain)} ms, held after COMMIT ${Math.round(held)} ms`);
    ok(held < Math.max(1000, plain * 5), `held ${held} ms vs plain ${plain} ms`);
    await c.end();
  });
}

await step(`[${version}] cancel(CancelRequest を別の WebSocket で)で 57014、session は続く`, async () => {
  const c = new d.Client({ connectionString: tenantUrl() });
  await c.connect();
  const q = c.query('select pg_sleep(5)');
  await sleep(300);
  const canceller = new d.Client({ connectionString: tenantUrl() });
  canceller.cancel(c, c.activeQuery);
  const e = await rejectsCode(q, '57014');
  ok(/user request/.test(e.message), e.message);
  strictEqual((await c.query('select 1 as one')).rows[0].one, 1);
  await c.end();
});

await step(`[${version}] 型:timestamptz・jsonb・bytea・配列・numeric・int8(HTTP の口の drivers.mjs と同じ値)`, async () => {
  const r = await pool.query(
    'select $1::int4 as i, $2::text as t, $3::timestamptz as ts, $4::bool as b, $5::text as n, $6::jsonb as j, '
      + '$7::numeric as num, $8::int4[] as arr, $9::bytea as by, $10::int8 as big',
    [42, '日本語', new Date('2026-10-12T18:10:06.056Z'), true, null, { a: 1 }, '1.5', [1, 2], Buffer.from([1, 2]), 9007199254740993n],
  );
  deepStrictEqual(r.fields.map(f => [f.name, f.dataTypeID]), [
    ['i', 23], ['t', 25], ['ts', 1184], ['b', 16], ['n', 25], ['j', 3802], ['num', 1700], ['arr', 1007], ['by', 17], ['big', 20],
  ]);
  const [row] = r.rows;
  strictEqual(row.i, 42);
  strictEqual(row.t, '日本語');
  strictEqual(row.ts.toISOString(), '2026-10-12T18:10:06.056Z');
  strictEqual(row.b, true);
  strictEqual(row.n, null);
  deepStrictEqual(row.j, { a: 1 });
  strictEqual(row.num, '1.5');
  deepStrictEqual(row.arr, [1, 2]);
  deepStrictEqual([...row.by], [1, 2]);
  strictEqual(row.big, '9007199254740993');
});

await step(`[${version}] procedure の中の COMMIT と、取引の外の DO の中の COMMIT が通る`, async () => {
  const name = `proc-${tag}`;
  await pool.query(`call p_commit('${name}')`);
  await pool.query(`do $$ begin insert into items (name) values ('${name}-do'); commit; end $$`);
  strictEqual(tenantSql(`select count(*) from items where name like '${name}%'`), '3');
});

// ---- 断るもの
const fresh = () => {
  const c = new d.Client({ connectionString: tenantUrl() });
  c.on('error', () => {});
  return c;
};

await step(`[${version}] COPY は 0A000 で閉じる`, async () => {
  const c = fresh();
  await c.connect();
  await rejectsCode(c.query('copy items to stdout'), '0A000');
  await rejectsCode(c.query('select 1'), undefined).catch(() => {});
});

await step(`[${version}] 行数を限った Execute(portal の途中で止める)は 0A000`, async () => {
  const c = fresh();
  await c.connect();
  // pg-cursor と同じ形:node-postgres の submittable で Execute に max_rows = 3 を入れる
  const e = await new Promise(resolve => {
    const noop = () => {};
    c.query({
      submit(con) {
        con.parse({ text: 'select generate_series(1, 10) as n' }, true);
        con.bind({}, true);
        con.describe({ type: 'P' }, true);
        con.execute({ rows: 3 }, true);
        con.flush();
      },
      handleError: resolve, handleReadyForQuery: () => resolve(null), handleRowDescription: noop, handleDataRow: noop,
      handlePortalSuspended: noop, handleCommandComplete: noop, handleEmptyQuery: noop, handleParseComplete: noop,
      handleBindComplete: noop, handleCopyInResponse: noop, handleCopyData: noop,
    });
  });
  ok(e, 'did not fail');
  strictEqual(e.code, '0A000');
});

await step(`[${version}] replication の startup は 08P01`, async () => {
  const c = new d.Client({ connectionString: tenantUrl(), replication: 'database' });
  c.on('error', () => {});
  await rejectsCode(c.connect().then(() => c.query('select 1')), '08P01');
});

await step(`[${version}] text の frame は断って閉じる`, async () => {
  const sock = new ws(`ws://127.0.0.1:${portA}/v2`);
  await new Promise((resolve, reject) => { sock.once('open', resolve); sock.once('error', reject); });
  const closed = new Promise(r => sock.once('close', r));
  const frames = [];
  sock.on('message', m => frames.push(Buffer.from(m)));
  sock.send('hello');
  await Promise.race([closed, sleep(3000).then(() => { throw new Error('not closed'); })]);
  const all = Buffer.concat(frames);
  strictEqual(String.fromCharCode(all[0]), 'E');
  ok(all.includes(Buffer.from('C08P01\0')), all.toString('latin1'));
});

await step(`[${version}] upgrade でない GET /v2 と、/v2 以外の upgrade は 404`, async () => {
  strictEqual((await fetch(`http://127.0.0.1:${portA}/v2`)).status, 404);
  const other = new ws(`ws://127.0.0.1:${portA}/v3`);
  const status = await new Promise(r => {
    other.on('unexpected-response', (_req, res) => r(res.statusCode));
    other.on('open', () => r('open'));
    other.on('error', () => {});
  });
  strictEqual(status, 404);
});

await step(`[${version}] 1 つの frame に複数の message・1 つの message が複数の frame に割れても切り分ける`, async () => {
  // 生の WebSocket で:startup + password + Query を 1 byte ずつの frame に割って送る
  const user = 't_ws', dbName = 'ws_db';
  const kv = Buffer.from(`user\0${user}\0database\0${dbName}\0client_encoding\0UTF8\0\0`);
  const startup = Buffer.alloc(8 + kv.length);
  startup.writeInt32BE(8 + kv.length, 0);
  startup.writeInt32BE(196608, 4);
  kv.copy(startup, 8);
  const msg = (type, body) => {
    const b = Buffer.alloc(5 + body.length);
    b.write(type, 0, 'latin1');
    b.writeInt32BE(4 + body.length, 1);
    body.copy(b, 5);
    return b;
  };
  const bytes = Buffer.concat([startup, msg('p', Buffer.from('ws-pass\0')), msg('Q', Buffer.from('select 12345 as n\0'))]);
  const sock = new ws(`ws://127.0.0.1:${portA}/v2`);
  await new Promise((resolve, reject) => { sock.once('open', resolve); sock.once('error', reject); });
  const frames = [];
  sock.on('message', m => frames.push(Buffer.from(m)));
  for (let i = 0; i < bytes.length; i += 3) sock.send(bytes.subarray(i, i + 3));
  for (let i = 0; i < 40 && !Buffer.concat(frames).includes(Buffer.from('12345')); i++) await sleep(50);
  const all = Buffer.concat(frames);
  ok(all.includes(Buffer.from('12345')), 'no row');
  // ReadyForQuery が 2 回(認証の後と問いの後)
  let z = 0;
  for (let i = 0; i + 5 < all.length;) {
    const len = all.readInt32BE(i + 1);
    if (all[i] === 0x5a) z++;
    i += 1 + len;
  }
  strictEqual(z, 2);
  sock.close();
});

await pool.end();
done(`ws ${version}`);
