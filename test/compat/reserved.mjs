// 予約名の database と role(便 dleam-front-reserved):Dleam 自身の database・role には、公開の口(HTTP の /sql と
// 対話の /v2)から届かない。認証の前(password を見る前、HTTP は本文を読む前、/v2 は R 3 の前)に 28000 で断り、
// Postgres へは 1 本も繋がない。テナントの正しい組と、DDL の口の role は今のまま。
//
//   node reserved.mjs   env:FRONT_A / FRONT_B、CLUSTER、DLEAM_CI_DIR(台 a の log は <DLEAM_CI_DIR>/a.log)
//
// Postgres に繋がないことは台 a の log で見る:`password authentication failed` などの FATAL は、接続が Postgres まで
// 届けば必ず 1 行出る(password を誤らせた要求で数える)。同じ数え方で、正しい組に誤った password を送ると
// 数が増えることを対照として見る。
import { strictEqual, ok, deepStrictEqual } from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import net from 'node:net';
import { fileURLToPath } from 'node:url';
import { join } from 'node:path';
import { step, done, setupTenant, sqlOn, rawSession, rejectsCode, waitRows, wire, portA, portB, sleep } from './ws_common.mjs';

const ciDir = process.env.DLEAM_CI_DIR ?? fileURLToPath(new URL('../../.ci', import.meta.url));
const pgLog = join(ciDir, 'a.log');
const reachedPostgres = () =>
  (readFileSync(pgLog, 'utf8').match(/FATAL:\s+(password authentication failed|role ".*" does not exist|permission denied for database|database ".*" does not exist)/g) ?? []).length;

setupTenant();
const startedAt = new Date().toISOString();
// 対話の口は DDL の role に 0A000、HTTP の口は DDL の role で認証まで行く。素の台でも流れるよう role だけ作る
if (sqlOn('a', "select count(*) from pg_roles where rolname = 'dleam_ddl_ws_db'") === '0') {
  sqlOn('a', "create role dleam_ddl_ws_db login password 'ddl-pass' in role t_ws");
}

const http = async (port, database, role, pass, { query = 'select 1 as one', rawBody } = {}) => {
  const res = await fetch(`http://127.0.0.1:${port}/sql`, {
    method: 'POST',
    headers: { 'Neon-Connection-String': `postgresql://${role}:${pass}@ep-x.example/${database}`, 'Neon-Raw-Text-Output': 'true' },
    body: rawBody ?? JSON.stringify({ query, params: [] }),
  });
  const text = await res.text();
  let body; try { body = JSON.parse(text); } catch { body = text; }
  return { status: res.status, id: res.headers.get('dleam-request-id'), body };
};

// 生の TCP:header を送り、少し置いて本文(のつもりの bytes)を別の packet で送る。本文を読まずに返す応答は keep-alive のままだと、
// あとから届いた bytes が 2 本目の要求として解かれる(要求の密輸)。応答が 1 本で、接続が閉じることを見る
const SMUGGLED = 'GET /smuggled HTTP/1.1\r\nHost: x\r\n\r\n';
const splitRequest = (port, path, { connection, contentLength = SMUGGLED.length }) => new Promise(resolve => {
  const s = net.createConnection({ port, host: '127.0.0.1' });
  s.setNoDelay(true);
  let data = '';
  let closed = false;
  const finish = () => { clearTimeout(timer); s.destroy(); resolve({ data, closed }); };
  const timer = setTimeout(finish, 2500);
  s.on('data', d => { data += d.toString('latin1'); });
  s.on('error', () => {});
  s.on('close', () => { closed = true; finish(); });
  const head = `POST ${path} HTTP/1.1\r\nHost: 127.0.0.1\r\n${connection ? `Neon-Connection-String: ${connection}\r\n` : ''}`
    + `Neon-Raw-Text-Output: true\r\nContent-Length: ${contentLength}\r\n\r\n`;
  s.write(head);
  setTimeout(() => { if (!s.destroyed) s.write(SMUGGLED); }, 300);
});
const expectOneResponseThenClose = (r, status, label) => {
  strictEqual(r.data.split('HTTP/1.1 ').length - 1, 1, `${label}: more than one response on the connection: ${JSON.stringify(r.data)}`);
  ok(r.data.startsWith(`HTTP/1.1 ${status} `), `${label}: ${JSON.stringify(r.data.slice(0, 80))}`);
  ok(/\r\nconnection: close\r\n/i.test(r.data), `${label}: no connection: close ${JSON.stringify(r.data.slice(0, 200))}`);
  ok(r.closed, `${label}: the connection stayed open`);
};

// [database, role]。HTTP の口では database・role を percent-encode した書き方も混ぜる
const pairs = [
  ['dleam_meter', 'dleam_meter'],
  ['postgres', 'postgres'],
  ['dleam_meter', 't_ws'],            // 予約の database に、テナントの role
  ['ws_db', 'dleam_sampler'],         // テナントの database に、予約の role
  ['ws_db', 'dleam_meter'],
  ['ws_db', 'dleam_probe'],
  ['ws_db', 'postgres'],
  ['ws_db', 'pg_monitor'],
  ['ws_db', 'pg_read_all_stats'],
  ['ws_db', 'autoctl_node'],
  ['ws_db', 'pgautofailover_monitor'],
  ['template1', 't_ws'],
  ['template0', 't_ws'],
  ['pg_catalog', 't_ws'],
  ['autoctl', 't_ws'],
  ['pgautofailover', 't_ws'],
  ['dleam_x', 't_ws'],
  ['Dleam_meter', 't_ws'],            // 大文字(引用された名)も通さない
  ['DLEAM_METER', 'DLEAM_METER'],
  ['POSTGRES', 'postgres'],
  ['Template1', 't_ws'],
  ['ws_db', 'Postgres'],
  ['ws_db', 'DLEAM_SAMPLER'],
  ['ws_db', 'PG_monitor'],
  ['ws_db', 'dleam_ddl_index_db'],    // 他のテナントの DDL の role
  ['dleam_meter', 'dleam_ddl_dleam_meter'],  // 予約の database の DDL の role の形
  ['postgres', 'dleam_ddl_postgres'],
];
const encoded = [
  ['dleam%5Fmeter', 'dleam%5Fmeter'],
  ['%64leam_meter', 't_ws'],
  ['ws_db', '%64leam_sampler'],
  ['ws_db', 'dleam%5fsampler'],
  ['%50ostgres', 'postgres'],
  ['ws_db', 'PG%5Fmonitor'],
  ['%44leam_meter', 't_ws'],
];

const expectRefusedHttp = (r, label) => {
  strictEqual(r.status, 400, `${label}: status ${r.status} ${JSON.stringify(r.body)}`);
  strictEqual(r.body.code, '28000', `${label}: ${JSON.stringify(r.body)}`);
  ok(/reserved/.test(r.body.message), `${label}: ${r.body.message}`);
  ok(/^[0-9a-f]{32}$/.test(r.id), `${label}: dleam-request-id`);
};

// ---- 記録:1 件だけ先に(認証の前の要求は 1 周期 50 件で頭打ち。あとの段で多く送る前に見る)
let refusedId;
await step('HTTP:予約の組(dleam_meter / dleam_meter、password も正しい)は 400 28000 で、meter.request に認証の前の要求として 1 行残る', async () => {
  const r = await http(portA, 'dleam_meter', 'dleam_meter', 'meter');
  expectRefusedHttp(r, 'dleam_meter');
  refusedId = r.id;
  const [row] = await waitRows(`select result, sqlstate, authed, database, role, kind, http_status, statements, request_bytes
                                from meter.request where request_id = '${refusedId}'`);
  ok(row, 'no meter.request row');
  deepStrictEqual(
    { ...row },
    { result: 'auth_failed', sqlstate: '28000', authed: false, database: null, role: null, kind: 'none', http_status: 400,
      statements: 0, request_bytes: 0 },
  );
});

await step('HTTP:本文を読む前に断る(本文が JSON でなくても、大きくても 28000)', async () => {
  expectRefusedHttp(await http(portA, 'dleam_meter', 'dleam_meter', 'meter', { rawBody: 'this is not json' }), 'garbage body');
  // 本文を読まずに接続を閉じるので、socket の buffer に収まらない大きさの本文を送り続ける client は応答の前に RST を受けうる。
  // ここは buffer に収まる大きさ(読まずに断ること自体は、本文が JSON でないことと、下の段の分割の送りで見る)
  expectRefusedHttp(await http(portA, 'postgres', 'postgres', 'x', { rawBody: 'x'.repeat(256 * 1024) }), 'large body');
});

await step('HTTP:本文を読まずに返す応答は接続を閉じる(本文が別の packet で届いても 2 本目の要求にならない。予約名・本文の上限・POST の未知の path)', async () => {
  for (const port of [portA, portB]) {
    expectOneResponseThenClose(await splitRequest(port, '/sql', { connection: 'postgresql://dleam_meter:x@h/dleam_meter' }), 400, `reserved:${port}`);
    expectOneResponseThenClose(await splitRequest(port, '/sql', { connection: 'postgresql://t_ws:x@h/ws_db', contentLength: 64 * 1024 * 1024 }), 400, `excess body:${port}`);
    expectOneResponseThenClose(await splitRequest(port, '/nope', { connection: 'postgresql://t_ws:x@h/ws_db' }), 404, `POST /nope:${port}`);
  }
});

await step('HTTP:本文を読み切った後の応答は keep-alive のまま(同じ接続で 2 本目が通る)', async () => {
  const s = net.createConnection({ port: portA, host: '127.0.0.1' });
  s.on('error', () => {});
  let data = '';
  s.on('data', d => { data += d.toString('latin1'); });
  const body = JSON.stringify({ query: 'select 1 as one', params: [] });
  const req = `POST /sql HTTP/1.1\r\nHost: x\r\nNeon-Connection-String: postgresql://t_ws:ws-pass@h/ws_db\r\nNeon-Raw-Text-Output: true\r\nContent-Length: ${body.length}\r\n\r\n${body}`;
  s.write(req);
  await sleep(500);
  s.write(req);
  await sleep(500);
  s.destroy();
  strictEqual(data.split('HTTP/1.1 200 ').length - 1, 2, `two responses on one connection: ${JSON.stringify(data.slice(0, 300))}`);
  ok(!/\r\nconnection: close\r\n/i.test(data), 'connection: close after the body was read');
});

await step('HTTP:正しい password の予約の組も、select が返らず 28000(dleam_meter・dleam_sampler・postgres)', async () => {
  for (const [db, role, pass] of [['dleam_meter', 'dleam_meter', 'meter'], ['postgres', 'dleam_sampler', 'sampler'],
                                  ['postgres', 'postgres', 'postgres'], ['dleam_meter', 'dleam_sampler', 'sampler']]) {
    for (const port of [portA, portB]) {
      expectRefusedHttp(await http(port, db, role, pass, { query: 'select count(*) from meter.request' }), `${role}@${db}:${port}`);
    }
  }
});

// ---- Postgres に 1 本も繋がない
let before;
await step('HTTP:予約の組・大文字・percent-encode の変種は全部 28000(2 つの前段とも)', async () => {
  before = reachedPostgres();
  for (const [db, role] of [...pairs, ...encoded]) {
    for (const port of [portA, portB]) {
      expectRefusedHttp(await http(port, db, role, 'wrong-pw'), `${role}@${db}:${port}`);
    }
  }
});

await step('/v2:予約の組・大文字の変種は R 3 の前に FATAL 28000(2 つの前段とも。password は送らない)', async () => {
  for (const [db, role] of pairs) {
    for (const port of [portA, portB]) {
      const s = await rawSession({ port, user: role, database: db, auth: false });
      const msgs = await s.until();
      s.close();
      const types = msgs.map(m => m.type).join('');
      strictEqual(types, 'E', `${role}@${db}:${port}: messages ${types} (no AuthenticationRequest before the error)`);
      const err = s.errors(msgs)[0];
      strictEqual(err.C, '28000', `${role}@${db}:${port}: ${JSON.stringify(err)}`);
      strictEqual(err.S, 'FATAL');
      ok(/reserved/.test(err.M), err.M);
    }
  }
});

await step('/v2:正しい password を続けて送る driver の形(startup + password)でも 28000', async () => {
  for (const [db, role, pass] of [['dleam_meter', 'dleam_meter', 'meter'], ['ws_db', 'dleam_sampler', 'sampler'],
                                  ['postgres', 'postgres', 'postgres'], ['template1', 't_ws', 'ws-pass']]) {
    await rejectsCode(rawSession({ user: role, database: db, pass }), '28000');
  }
});

await step('Postgres に接続が行かない:台 a の log に、認証の失敗も無い database・role も出ていない', async () => {
  await sleep(500);
  strictEqual(reachedPostgres(), before, 'the refused requests reached Postgres');
});

await step('対照:テナントの正しい組に誤った password を送ると Postgres まで届き、log に出る(数え方が効いている)', async () => {
  const r = await http(portA, 'ws_db', 't_ws', 'wrong-pw');
  strictEqual(r.status, 400, JSON.stringify(r.body));
  ok(r.body.code !== '28000' && /password authentication failed/.test(r.body.message), JSON.stringify(r.body));
  await rejectsCode(rawSession({ user: 't_ws', database: 'ws_db', pass: 'wrong-pw' }), '28P01');
  for (let i = 0; i < 40 && reachedPostgres() < before + 2; i++) await sleep(100);
  ok(reachedPostgres() >= before + 2, `${before} -> ${reachedPostgres()}`);
});

await step('/v2:断った session は meter.session に認証の前の行(authed = false、database・role は NULL、close_reason = 28000)', async () => {
  const rows = await waitRows(`select authed, database, role, close_reason from meter.session
                               where close_reason = '28000' and at > '${startedAt}'`);
  ok(rows.length >= 1, 'no meter.session row for the refused sessions');
  for (const row of rows) deepStrictEqual({ ...row }, { authed: false, database: null, role: null, close_reason: '28000' });
});

// ---- 今のまま通るもの
await step('テナントの正しい組は通る(HTTP の 2 つの前段・/v2)', async () => {
  for (const port of [portA, portB]) {
    const r = await http(port, 'ws_db', 't_ws', 'ws-pass');
    strictEqual(r.status, 200, JSON.stringify(r.body));
    strictEqual(r.body.rows[0][0] ?? r.body.rows[0].one, '1');
  }
  const r = await http(portA, 'index_db', 't_index', 'index-pass');
  strictEqual(r.status, 200, JSON.stringify(r.body));
  const s = await rawSession({ user: 't_ws', database: 'ws_db', pass: 'ws-pass' });
  s.send(wire.query('select 42'));
  const msgs = await s.until();
  ok(msgs.some(m => m.type === 'D'), 'no DataRow');
  s.close();
});

await step('テナントの名が予約名に似ていても通る(template・dleam・pgx・postgres2 は予約でない)', async () => {
  // 該当する database は無いので、前段は断らずに Postgres まで行き、3D000 / 28P01 など Postgres 自身の断りが返る
  for (const [db, role] of [['template', 't_ws'], ['dleam', 't_ws'], ['pgx', 't_ws'], ['postgres2', 't_ws'], ['ws_db', 'dleamx']]) {
    const r = await http(portA, db, role, 'ws-pass');
    ok(r.body.code !== '28000' || !/reserved/.test(r.body.message), `${role}@${db}: ${JSON.stringify(r.body)}`);
    ok(!/reserved/.test(JSON.stringify(r.body)), `${role}@${db}: ${JSON.stringify(r.body)}`);
  }
});

await step('DDL の口の role(dleam_ddl_<database>)は HTTP の口で予約名として断られない(認証まで行く)。/v2 は今のまま 0A000', async () => {
  const r = await http(portA, 'ws_db', 'dleam_ddl_ws_db', 'ddl-pass');
  ok(!/reserved/.test(JSON.stringify(r.body)) && r.body.code !== '28000', JSON.stringify(r.body));
  // 認証が通ったことは meter.request の authed で見る(DDL の口は素の台では 400 "the DDL role is not available on this node")
  const [row] = await waitRows(`select authed, database, role from meter.request where request_id = '${r.id}'`);
  ok(row && row.authed === true && row.role === 'dleam_ddl_ws_db', JSON.stringify(row));
  // password を誤らせれば Postgres の 28P01 相当で断られる(予約名の断りではない)
  const bad = await http(portA, 'ws_db', 'dleam_ddl_ws_db', 'wrong-pw');
  ok(bad.status === 400 && bad.body.code !== '28000' && /password authentication failed/.test(bad.body.message), JSON.stringify(bad.body));
  const s = await rawSession({ user: 'dleam_ddl_ws_db', database: 'ws_db', auth: false });
  const msgs = await s.until();
  s.close();
  strictEqual(s.errors(msgs)[0].C, '0A000');
});

done('reserved');
