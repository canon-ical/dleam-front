// 対話の口(/v2)の試験の共通:本物の @neondatabase/serverless の Pool を Node の ws で前段に向け、Kysely に渡す。
//
// env:FRONT_A / FRONT_B(前段の port)、CLUSTER(cluster.sh の path)、DLEAM_CI_DIR
import { execFileSync } from 'node:child_process';
import { strictEqual, ok } from 'node:assert/strict';
import { fileURLToPath } from 'node:url';
import ws from 'ws';
import { Kysely, PostgresDialect } from 'kysely';

export const portA = Number(process.env.FRONT_A ?? 61821);
export const portB = Number(process.env.FRONT_B ?? 61822);
export const cluster = process.env.CLUSTER ?? fileURLToPath(new URL('../ci/cluster.sh', import.meta.url));
export const sleep = ms => new Promise(r => setTimeout(r, ms));
export const sh = (args, env = {}) => execFileSync(cluster, args, { encoding: 'utf8', env: { ...process.env, ...env } }).trim();
export const sqlOn = (node, text, db = 'postgres', env = {}) => sh(['sql', node, text], { DB: db, ...env });
export const meter = text => sqlOn('a', text, 'dleam_meter');
export const meterRows = text => JSON.parse(meter(`select coalesce(json_agg(r), '[]') from (${text}) r`));

// 対話の口の試験のテナント(t_ws / ws_db)。何度流しても同じ形
export const tenantUrl = (port = portA, pass = 'ws-pass', extra = '') =>
  `postgresql://t_ws:${pass}@127.0.0.1:${port}/ws_db${extra}`;

export function setupTenant() {
  if (sqlOn('a', "select count(*) from pg_roles where rolname = 't_ws'") === '0') {
    sqlOn('a', "create role t_ws login password 'ws-pass'");
    sqlOn('a', 'create database ws_db owner t_ws');
    sqlOn('a', "alter role t_ws set temp_file_limit = '256MB'");
  }
  // cluster.sh の sql は superuser。テナントの物は role を替えて作る(持ち主を t_ws に)
  const tenantSql = text => sh(['sql', 'a', text], { DB: 'ws_db' });
  tenantSql(`set role t_ws;
           create table if not exists items (id bigserial primary key, name text not null, qty int not null default 0,
             at timestamptz not null default now());
           create table if not exists accounts (id int primary key, balance int not null);
           insert into accounts values (1, 100), (2, 100) on conflict do nothing;
           create table if not exists deferred_t (id int primary key);
           create or replace procedure p_commit(n text) language plpgsql as $$
             begin insert into items (name) values (n); commit; insert into items (name) values (n || '-2'); end $$;`);
  return tenantSql;
}

// driver の版を読み込み、Node の ws で前段へ向ける。wsProxy は「<host>:<port>/v2」(既定の host + '/v2' は port を持たない)
export async function driver(version) {
  const d = await import(`neon-${version}`);
  d.neonConfig.webSocketConstructor = ws;
  d.neonConfig.useSecureWebSocket = false;
  d.neonConfig.wsProxy = (host, port) => `${host}:${port}/v2`;
  return d;
}

export function makePool(d, opts = {}) {
  const pool = new d.Pool({ connectionString: tenantUrl(opts.port), max: opts.max ?? 5, ...opts.pool });
  pool.errors = [];
  // 往復の外で接続が閉じると Pool は error を出す(consumer は listener を付ける。設計 06「2-3」)
  pool.on('error', e => pool.errors.push(e));
  return pool;
}

export const kysely = pool => new Kysely({ dialect: new PostgresDialect({ pool }) });

let failed = 0;
export async function step(name, run) {
  const start = performance.now();
  try {
    await run();
    console.log(`ok   ${name} (${Math.round(performance.now() - start)} ms)`);
  } catch (e) {
    failed++;
    console.log(`FAIL ${name}: ${e.stack ?? e}`);
  }
}
export function done(label) {
  if (failed > 0) {
    console.log(`${failed} failed (${label})`);
    process.exit(1);
  }
  console.log(`all passed (${label})`);
  process.exit(0);
}

// 失敗の SQLSTATE を待つ(node-postgres の error.code)
export async function rejectsCode(promise, code) {
  try {
    await promise;
  } catch (e) {
    if (e.code !== code) throw new Error(`expected ${code}, got ${e.code}: ${e.message}`);
    return e;
  }
  throw new Error(`expected ${code}, but it succeeded`);
}

// 前段の設定を替えて起こし直す(limits の節)
export function restartFront(node, limits = {}) {
  sh(['front', node, 'stop']);
  sh(['front', node, 'start'], { DLEAM_CI_LIMITS: JSON.stringify(limits) });
}

// 記録が primary の dleam_meter に届くまで待つ
export async function waitRows(text, n = 1, tries = 60) {
  for (let i = 0; i < tries; i++) {
    const rows = meterRows(text);
    if (rows.length >= n) return rows;
    await sleep(150);
  }
  return meterRows(text);
}

// ---------------------------------------------------------------- 生の wire の試験の client
// node-postgres が作らない message の並び(1 つの Sync に Execute を 2 つ並べる・長さの壊れた PasswordMessage・
// 読まない client)を組むため。Postgres の message を 1 つずつ切って持つ
export const wire = {
  msg: (type, body = Buffer.alloc(0)) => {
    const h = Buffer.alloc(5);
    h.write(type, 0);
    h.writeInt32BE(body.length + 4, 1);
    return Buffer.concat([h, body]);
  },
  z: s => Buffer.from(s + '\0'),
  startup: (user = 't_ws', database = 'ws_db', extra = {}) => {
    const kv = Object.entries({ user, database, ...extra }).flatMap(([k, v]) => [wire.z(k), wire.z(v)]);
    const params = Buffer.concat([...kv, Buffer.from([0])]);
    const head = Buffer.alloc(8);
    head.writeInt32BE(params.length + 8, 0);
    head.writeInt32BE(196608, 4);
    return Buffer.concat([head, params]);
  },
  password: pass => wire.msg('p', wire.z(pass)),
  query: text => wire.msg('Q', wire.z(text)),
  parse: (text, name = '') => wire.msg('P', Buffer.concat([wire.z(name), wire.z(text), Buffer.from([0, 0])])),
  describe: (name = '') => wire.msg('D', Buffer.concat([Buffer.from('S'), wire.z(name)])),
  bind: (portal = '', stmt = '') => wire.msg('B', Buffer.concat([wire.z(portal), wire.z(stmt), Buffer.from([0, 0, 0, 0, 0, 0])])),
  execute: (portal = '') => wire.msg('E', Buffer.concat([wire.z(portal), Buffer.alloc(4)])),
  sync: () => wire.msg('S'),
  fields: body => Object.fromEntries(body.toString('utf8').split('\0').filter(Boolean).map(f => [f[0], f.slice(1)])),
};

// 前段の /v2 へ繋いで startup と password を送り、最初の ReadyForQuery まで待つ(auth: false なら startup だけ送る)
export async function rawSession({ port = portA, user = 't_ws', database = 'ws_db', pass = 'ws-pass', auth = true,
                                   extra = {} } = {}) {
  const sock = new ws(`ws://127.0.0.1:${port}/v2`);
  const s = { sock, buf: Buffer.alloc(0), msgs: [], closed: false, waiters: [] };
  const wake = () => { for (const w of s.waiters.splice(0)) w(); };
  sock.on('message', data => {
    s.buf = Buffer.concat([s.buf, data]);
    while (s.buf.length >= 5) {
      const len = s.buf.readInt32BE(1);
      if (s.buf.length < len + 1) break;
      s.msgs.push({ type: String.fromCharCode(s.buf[0]), body: s.buf.subarray(5, len + 1) });
      s.buf = s.buf.subarray(len + 1);
    }
    wake();
  });
  sock.on('close', () => { s.closed = true; wake(); });
  sock.on('error', () => {});
  await new Promise((res, rej) => { sock.once('open', res); sock.once('error', rej); });
  s.send = bufs => sock.send(Buffer.concat([].concat(bufs)));
  // ReadyForQuery か close まで集めて返す(届いた message を消費する)
  s.until = async (ms = 10000) => {
    const deadline = Date.now() + ms;
    for (;;) {
      const i = s.msgs.findIndex(m => m.type === 'Z');
      if (i >= 0) return s.msgs.splice(0, i + 1);
      if (s.closed) return s.msgs.splice(0);
      if (Date.now() > deadline) throw new Error(`no ReadyForQuery in ${ms} ms (${s.msgs.map(m => m.type).join('')})`);
      await new Promise(r => { s.waiters.push(r); setTimeout(r, 100); });
    }
  };
  s.errors = msgs => msgs.filter(m => m.type === 'E').map(m => wire.fields(m.body));
  s.tags = msgs => msgs.filter(m => m.type === 'C').map(m => m.body.toString('utf8').replace(/\0$/, ''));
  s.close = () => sock.terminate();
  s.send(wire.startup(user, database, extra));
  if (auth) {
    s.send(wire.password(pass));
    const first = await s.until();
    // 認証の応答(BackendKeyData を含む。cancel の試しが使う)
    s.first = first;
    const err = s.errors(first)[0];
    if (err) throw Object.assign(new Error(err.M), { code: err.C });
  }
  return s;
}

// ---------------------------------------------------------------- 回した session の取引(便 dleam-ws r4)
// 書ける primary でない台(port)の前段に着き、内向きの口で primary の台(to)へ回される session で、driver の既定の
// 繋ぎ方(pipelineConnect: "password" は startup・password・最初の問いを 1 つの frame に重ねる)と、重ねない繋ぎ方と、
// savepoint を含む Kysely の取引を流す。r4 まで内向きの口は 1 行目と一緒に届いた byte の全体を 200 で見て、超えると
// 何も返さずに閉じていた(長い password と extended の最初の問いで超える)。password は本番(openssl rand -hex 24 の
// 48 桁)の 2 倍の 96 桁:Kysely の取引の最初の問い(begin)は短く、48 桁では 1 行目と合わせて 168 byte で 200 に届かない。
// 96 桁なら 3 本のうち重ねる 2 本(既定の繋ぎ方)が直しの無い build で落ちる。pipelineConnect: false は startup だけが
// 1 行目に続くので、直しの有無に依らず通る(重ねない繋ぎ方が回送で通ることの守り)
export const longPassRole = 't_ws_lp';
export const longPass = 'lp-' + 'k'.repeat(93);

export function setupLongPassRole() {
  if (sqlOn('a', `select count(*) from pg_roles where rolname = '${longPassRole}'`) === '0') {
    sqlOn('a', `create role ${longPassRole} login in role t_ws`);
  }
  sqlOn('a', `alter role ${longPassRole} password '${longPass}'`);
}

export async function relayedTransactions(d, { port, from, to, tag, count }) {
  const url = `postgresql://${longPassRole}:${longPass}@127.0.0.1:${port}/ws_db`;
  const since = new Date(Date.now() - 1000).toISOString();
  const forwardedRows = async (n) => {
    const rows = await waitRows(`select session_id, node, forwarded_from, client_node, forwarded_to, close_reason
      from meter.session where client_node = '${from}' and at >= '${since}' and node is not null`, n);
    ok(rows.length >= n, `forwarded session rows: ${JSON.stringify(rows)}`);
    for (const s of rows) {
      strictEqual(s.node, to);
      strictEqual(s.forwarded_from, from);
      strictEqual(s.forwarded_to, to);
    }
  };

  await step(`回送 ${from} → ${to}:driver の既定(pipelineConnect "password")で最初の問いが extended(Parse/Bind/Describe/Execute/Sync)の取引`, async () => {
    strictEqual(d.neonConfig.pipelineConnect, 'password');
    const c = new d.Client({ connectionString: url });
    c.on('error', () => {});
    await c.connect();
    const name = `${tag}-ext`;
    // 最初の問いは startup・password と同じ frame に重なる
    const first = await c.query('insert into items (name, qty) values ($1, $2) returning id, qty', [name, 7]);
    strictEqual(first.rows[0].qty, 7);
    await c.query('begin');
    const { rows: [r] } = await c.query('insert into items (name, qty) values ($1, $2) returning id', [`${name}-tx`, 8]);
    ok(r.id > first.rows[0].id);
    strictEqual((await c.query('select count(*)::int as n from items where name like $1', [`${name}%`])).rows[0].n, 2);
    await c.query('commit');
    await c.end();
    strictEqual(count(name), 1);
    strictEqual(count(`${name}-tx`), 1);
    await forwardedRows(1);
  });

  await step(`回送 ${from} → ${to}:pipelineConnect: false(R 3 を待ってから password、問いは ReadyForQuery の後)`, async () => {
    d.neonConfig.pipelineConnect = false;
    try {
      const c = new d.Client({ connectionString: url });
      c.on('error', () => {});
      await c.connect();
      const name = `${tag}-nopipe`;
      const { rows: [r] } = await c.query('select $1::int as n', [7]);
      strictEqual(r.n, 7);
      await c.query('begin');
      await c.query('insert into items (name) values ($1)', [name]);
      await c.query('commit');
      await c.end();
      strictEqual(count(name), 1);
    } finally {
      d.neonConfig.pipelineConnect = 'password';
    }
  });

  await step(`回送 ${from} → ${to}:savepoint を含む Kysely の取引(Pool、既定の繋ぎ方)`, async () => {
    const pool = new d.Pool({ connectionString: url, max: 1 });
    pool.on('error', () => {});
    // 繋ぐ途中で閉じられると client が error を出す(listener が無いと process ごと落ち、後ろの段が流れない)
    pool.on('connect', client => client.on('error', () => {}));
    const db = kysely(pool);
    const name = `${tag}-sp`;
    const trx = await db.startTransaction().execute();
    await trx.insertInto('items').values({ name, qty: 1 }).execute();
    const sp = await trx.savepoint('sp1').execute();
    await sp.insertInto('items').values({ name: `${name}-undone`, qty: 2 }).execute();
    const back = await sp.rollbackToSavepoint('sp1').execute();
    await back.insertInto('items').values({ name: `${name}-kept`, qty: 3 }).execute();
    await back.commit().execute();
    await db.destroy();
    strictEqual(count(name), 1);
    strictEqual(count(`${name}-undone`), 0);
    strictEqual(count(`${name}-kept`), 1);
  });
}
