// 便 E1 の (g):前段の止めの FATAL。遊ぶ session 1 本と往復中の session 1 本を持たせたまま前段 a に SIGTERM を送り、
//   - 遊ぶ方は FATAL 57P01(terminating connection due to administrator command)、往復中の方は FATAL 08007 の ErrorResponse を受けてから閉じる
//   - TCP の口へ繋いで何も送らない接続(TLS の前の読みの中)は、止めの合図の後の猶予で前段が閉じる(認証の締め切りまで待たせない。r2、柏木 P1-1)
//   - 止めの間に来た新しい上がり:TCP の口は FATAL(57P01 か 57P03)を受けて閉じる。/v2 の上がりは 101 で受けられ、t24 の道
//     (PgSession。道は ws の lib で transport-workers.mjs と同じ形)で startup の後に PgError 57P01|57P03 を受け、t24 の classifyWire が wire_switch:<code> と分ける
//     (r2、柏木 ゲート 2 P0-1。前段の 503 は classifyWire で reset_raw・bad)。HTTP の /sql は前段の 503(retry-after、本文は database unavailable)
//   - 前段の process は終わる
// 止めの区間を開けておく手:SIGTERM の前に TCP の口へ SSLRequest を送って `S` を受け、ClientHello を送らない接続を 1 本置く(前段は TLS の
// handshake の中に居て合図を読まない)。止めはこの接続も閉じるまで待つので、これを閉じるまで前段は止めの間に居る(試しが閉じたら終わる)。
// 認証の締め切り(ws_auth_ms)は長くして起こす。
// 合否は性質だけ(数・寝る秒で決めない)。待つのは条件が成るまでで、limit は来なかった時に落とすためだけ。
//   node stop_fatal.mjs     env:FRONT_A・DLEAM_TCP_A・DLEAM_CI_DIR・CLUSTER(run.sh の段 stop-fatal から)
import net from 'node:net';
import tls from 'node:tls';
import { readFileSync, writeFileSync } from 'node:fs';
import { setupTenant, rawSession, wire, sh, sqlOn, portA, sleep } from './ws_common.mjs';
import ws from 'ws';
import { PgSession } from '../../../t24/lib/pgwire.mjs';
import { classifyWire } from '../../../t24/src/shard.mjs';

const ci = process.env.DLEAM_CI_DIR;
const tcpA = Number(process.env.DLEAM_TCP_A ?? 61841);
const results = [];
const rec = (name, ok, why = '') => { results.push({ name, ok: !!ok }); console.log(`${ok ? 'ok  ' : 'FAIL'} ${name}${why && !ok ? `: ${why}` : ''}`); };
const waitFor = async (cond, what, limit = 60_000) => {
  const end = Date.now() + limit;
  for (;;) { if (await cond()) return; if (Date.now() > end) throw new Error(`${limit} ms 待っても成らない:${what}`); await sleep(20); }
};
// 条件が成ったか(limit は来なかった時に落とすためだけ)
const until = async (cond, limit = 30_000) => {
  const end = Date.now() + limit;
  for (;;) { if (await cond()) return true; if (Date.now() > end) return false; await sleep(20); }
};
const alive = pid => { try { process.kill(pid, 0); return true; } catch { return false; } };
const errorsOf = s => s.errors(s.msgs);

// 閉じた session の ErrorResponse(閉じの event の後に見る)
const fatalOf = s => s.errors(s.msgs.filter(m => m.type === 'E'))[0] ?? null;

// TCP の口:SSLRequest → 'S' → TLS → startup。返りの ErrorResponse(か何も無く閉じた)を、閉じの event の後に返す
function tcpStartup() {
  return new Promise((resolve) => {
    const out = { ssl: null, msgs: [], closed: false, error: null };
    const sock = net.connect(tcpA, '127.0.0.1');
    sock.on('error', e => { out.error = String(e.code ?? e.message); });
    sock.once('connect', () => {
      const req = Buffer.alloc(8); req.writeInt32BE(8, 0); req.writeInt32BE(80877103, 4);
      sock.write(req);
      sock.once('data', d => {
        out.ssl = d.toString('latin1');
        if (d[0] !== 0x53) { sock.destroy(); resolve(out); return; }
        const t = tls.connect({ socket: sock, rejectUnauthorized: false, servername: 'abc.pg.dleam.io' }, () => t.write(wire.startup()));
        let buf = Buffer.alloc(0);
        t.on('data', d2 => {
          buf = Buffer.concat([buf, d2]);
          while (buf.length >= 5 && buf.length >= buf.readInt32BE(1) + 1) {
            const len = buf.readInt32BE(1);
            out.msgs.push({ type: String.fromCharCode(buf[0]), body: buf.subarray(5, len + 1) });
            buf = buf.subarray(len + 1);
          }
        });
        t.on('error', e => { out.error = String(e.code ?? e.message); });
        t.on('close', () => { out.closed = true; resolve(out); });
      });
    });
    sock.on('close', () => { if (out.ssl === null) { out.closed = true; resolve(out); } });
  });
}

// 何も送らない TCP の接続(TLS の前の読み)。閉じの event と、受けた byte を見る
async function silentTcp() {
  const out = { sock: null, got: 0, closed: false };
  out.sock = net.connect(tcpA, '127.0.0.1');
  out.sock.on('data', d => { out.got += d.length; });
  out.sock.on('error', () => {});
  out.sock.on('close', () => { out.closed = true; });
  await new Promise((res, rej) => { out.sock.once('connect', res); out.sock.once('error', rej); });
  return out;
}

// 止めの区間を開けておく接続:SSLRequest → `S` を受けて、ClientHello を送らない(前段は TLS の handshake の中)
async function holdInHandshake() {
  const sock = net.connect(tcpA, '127.0.0.1');
  sock.on('error', () => {});
  await new Promise((res, rej) => { sock.once('connect', res); sock.once('error', rej); });
  const req = Buffer.alloc(8); req.writeInt32BE(8, 0); req.writeInt32BE(80877103, 4);
  const r = await new Promise(res => { sock.once('data', d => res(d)); sock.write(req); });
  if (r[0] !== 0x53) throw new Error(`SSLRequest に S が返らない: ${r.toString('latin1')}`);
  return sock;
}

// t24 の道(lib/transport-workers.mjs の connectWs と同じ形:101 でなければ素の Error を投げる、message を溜めて read で返す)を
// ws の lib で作る。t24 の lib/transport-node.mjs(Node の global WebSocket)は使わない ── 前段は FATAL の frame の直後に close を送って
// TCP を閉じ、permessage-deflate が効いていると Node の WebSocket は message を出さずに error・1006 で閉じる(r2 の台で見た。止めに限らない)
async function wsLibTransport(url) {
  const s = new ws(url);
  const q = []; let wake = null; let closed = false;
  const kick = () => { if (wake) { wake(); wake = null; } };
  s.on('message', d => { q.push(new Uint8Array(d)); kick(); });
  s.on('close', () => { closed = true; kick(); });
  s.on('error', () => { closed = true; kick(); });
  await new Promise((res, rej) => {
    s.once('open', res);
    s.once('unexpected-response', (_req, r) => { rej(new Error(`t24: WebSocket に上がらなかった status=${r.statusCode}`)); r.resume(); s.terminate(); });
    s.once('error', e => rej(e));
  });
  return {
    async write(u8) { s.send(u8); },
    async read() { for (;;) { if (q.length) return q.shift(); if (closed) return null; await new Promise(r => { wake = r; }); } },
    close() { try { s.close(); } catch { /* */ } },
  };
}

// t24 の PgSession で /v2 に上がって startup(user・database・password は setupTenant の物)。PgSession.open が投げた物を t24 の classifyWire で分ける
async function t24Upgrade() {
  try {
    const t = await wsLibTransport(`ws://127.0.0.1:${portA}/v2`);
    const s = await PgSession.open({ transport: t, user: 't_ws', database: 'ws_db', password: 'ws-pass' });
    s.t.close();
    return { opened: true };
  } catch (e) {
    return { opened: false, err: e?.constructor?.name, sev: e?.severity, code: e?.code ?? e?.fields?.C ?? null, cls: classifyWire(e).cls, msg: String(e?.message ?? e).slice(0, 200) };
  }
}

// /v2 の上がり:status(101 でなければ unexpected-response の status)
function upgradeStatus() {
  return new Promise((resolve) => {
    const s = new ws(`ws://127.0.0.1:${portA}/v2`);
    // 101 の後は閉じの event まで待ち、受けた frame の頭と閉じの code を返す(何を受けて閉じたかを記録に残す)
    const frames = [];
    s.on('upgrade', () => {
      s.on('message', d => frames.push(Buffer.from(d).subarray(0, 1).toString('latin1') + ':' + Buffer.from(d).length));
      s.on('close', (c) => resolve({ status: 101, frames, close: c }));
      setTimeout(() => { resolve({ status: 101, frames, close: 'none within 30 s' }); s.terminate(); }, 30_000).unref();
    });
    s.on('unexpected-response', (_req, res) => {
      let body = ''; res.on('data', d => { body += d; }); res.on('end', () => resolve({ status: res.statusCode, retryAfter: res.headers['retry-after'], body }));
    });
    s.on('error', e => resolve({ status: 0, error: String(e.code ?? e.message) }));
  });
}

let code = 1;
let holder = null;
let silent = null;
try {
  sh(['front', 'a', 'stop']);
  sh(['front', 'a', 'start'], { DLEAM_CI_TCP: '1', DLEAM_CI_LIMITS: JSON.stringify({ ws_auth_ms: 120_000 }) });
  setupTenant();
  const pid = Number(readFileSync(`${ci}/front-a.pid`, 'utf8').trim());
  const comm = readFileSync(`/proc/${pid}/comm`, 'utf8').trim();
  rec('front-a pid is the BEAM', /beam/.test(comm), comm);

  // 止めの区間を開けておく接続(TLS の handshake の中で黙る)と、TLS の前の読みの中で黙る接続
  holder = await holdInHandshake();
  silent = await silentTcp();

  const idle = await rawSession();
  const busy = await rawSession();
  busy.send(wire.query("select pg_sleep(600) /* e1-stop-fatal */"));
  await waitFor(() => sqlOn('a', "select count(*) from pg_stat_activity where state = 'active' and query like '%e1-stop-fatal%' and pid <> pg_backend_pid()", 'ws_db') === '1',
    '往復中の session の問いが核で走らない');
  rec('before SIGTERM: both sessions open', !idle.closed && !busy.closed && errorsOf(idle).length === 0);

  process.kill(pid, 'SIGTERM');
  await waitFor(() => idle.closed && busy.closed, `session が閉じない idle=${idle.closed} busy=${busy.closed}`);
  const fi = fatalOf(idle), fb = fatalOf(busy);
  rec('idle session got FATAL 57P01', fi?.S === 'FATAL' && fi?.V === 'FATAL' && fi?.C === '57P01' && fi?.M === 'terminating connection due to administrator command', JSON.stringify(fi));
  rec('round-trip session got FATAL 08007', fb?.S === 'FATAL' && fb?.C === '08007', JSON.stringify(fb));

  // 止めの間(holder を閉じるまで前段は終わらない)
  rec('front is still in the stop (holder open)', alive(pid));
  const silentClosed = await until(() => silent.closed);
  rec('silent pre-TLS TCP connection was closed by the stop (no bytes, front still in the stop)', silentClosed && silent.got === 0 && alive(pid),
    JSON.stringify({ closed: silent.closed, got: silent.got, alive: alive(pid) }));
  silent.sock.destroy();
  const t = await tcpStartup();
  const ft = t.msgs.filter(m => m.type === 'E').map(m => wire.fields(m.body))[0] ?? null;
  rec('new TCP session during the stop got FATAL (57P01|57P03) then closed', t.ssl === 'S' && t.closed && ft?.S === 'FATAL' && /^(57P01|57P03)$/.test(ft?.C ?? '')
    && !t.msgs.some(m => m.type === 'R' || m.type === 'Z'), JSON.stringify({ ssl: t.ssl, closed: t.closed, ft, types: t.msgs.map(m => m.type).join(''), error: t.error }));
  const u = await upgradeStatus();
  console.log(`     /v2 upgrade during the stop: ${JSON.stringify(u)}`);
  rec('new /v2 upgrade during the stop is accepted with 101', u.status === 101, JSON.stringify(u));
  const v = await t24Upgrade();
  rec('new /v2 session during the stop (t24 PgSession): FATAL 57P01|57P03 after 101, classifyWire wire_switch', !v.opened && v.err === 'PgError'
    && v.sev === 'FATAL' && /^(57P01|57P03)$/.test(v.code ?? '') && v.cls === `wire_switch:${v.code}`, JSON.stringify(v));
  const h = await fetch(`http://127.0.0.1:${portA}/sql`, { method: 'POST', headers: { 'content-type': 'application/json' }, body: '{"query":"select 1","params":[]}' }).then(async r => ({ status: r.status, ra: r.headers.get('retry-after'), body: await r.text() }), e => ({ status: 0, error: String(e) }));
  rec('HTTP /sql during the stop got the front 503', h.status === 503 && h.ra === '60' && /"message":"dleam: database unavailable: /.test(h.body), JSON.stringify(h));
  rec('front is still in the stop after the new attempts', alive(pid));

  holder.destroy(); holder = null;
  await waitFor(() => !alive(pid), '前段の process が終わらない');
  rec('front process exited', !alive(pid));
  code = 0;
} catch (e) {
  rec('run', false, String(e?.stack ?? e).slice(0, 1500));
} finally {
  if (holder) holder.destroy();
  if (silent) silent.sock.destroy();
  // 止めの間の前段 a の log を残す(起こし直すと上書きされる)
  try { writeFileSync(`${ci}/front-a.stop-fatal.log`, readFileSync(`${ci}/front-a.log`)); } catch { /* 無ければ無し */ }
  // 後の段のために前段 a を既定の設定で起こし直す
  try { sh(['front', 'a', 'stop']); sh(['front', 'a', 'start']); } catch (e) { rec('restart front a', false, String(e)); }
}
const bad = results.filter(r => !r.ok);
console.log(bad.length === 0 && code === 0 ? `stop-fatal: all passed (${results.length})` : `stop-fatal: ${bad.length} failed`);
process.exit(bad.length === 0 && code === 0 ? 0 : 1);
