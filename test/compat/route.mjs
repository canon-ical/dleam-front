// 経路表と柵(便 dleam-r1-route):2 つのクラスタ(c1・c2、各 primary 1 台 + standby)と経路表の DO(wrangler dev)で、
//   - 名の予約(一意・予約名・鍵の別)と、版の押し出し(WebSocket)が前段に届くまで
//   - 持ち主でない側に着いた要求の 1 段の転送(mTLS)と、回し返さない 503・CA の外の証明書を断る
//   - host の id と database の食い違いを、無い id と同じ応答(password 違いと同じ)で断る
//   - 柵:走っている取引の終わりを待って返事、返事の前の版上げは 409、柵の後に着いた要求が新しい持ち主で流れる、
//     版が上がる前に新しい持ち主の側で書けない(書けたのは古い持ち主だけ、古い側は返事の後に書かれていない)
//   - 段 0 の移しの窓:柵のまま締め切りを過ぎた要求に 503 + Retry-After、/v2 の session は 57P01 で閉じる
//   - 経路表が引けなくても要求は流れる(前段を起こし直してもキャッシュで振る)
//   - 往復の上乗せ(回さない形・表にある形・回す形)
//   便 dleam-r1b(柏木のゲート 2 の P1):
//   - host の id は持ち主のクラスタの書ける primary の台で照らす(standby・持ち主でないクラスタに着いても、header の値
//     まで password 違いと同じ)。末尾の `.` も照らす
//   - クラスタの間で回した要求の記録は、回された側も同じ request_id
//   - 2 段目の締め切り:回した側の残りで流す、残りが 500ms を切っていたら回さない(503 の書き込みは通っていない)
//   - キャッシュも DO も無い起動(台の設定に他のクラスタがある時)は全要求に 503
//   - DO の作り直し:違う世代の表を受けず最後の写しで振る、export を import で戻すと同じ世代で続く
//   便 R2(設計 27-router の (2)・(3)、M-1c3 の P1-7):
//   - DO の var CLUSTERS は c1 だけ、前段の設定の clusters は自分のクラスタだけで起こし、制御の鍵の POST /v1/clusters で
//     c2 を足す。前段は押し出しで一覧と口を受け、起こし直さずに c2 との間で回す(キャッシュにも載り、起こし直しても回す)
//   - DO に繋がらないまま ping_ms × 6 を過ぎても、柵の無いテナントは読み書きが通り、最後の写しで柵の立っていた
//     テナントだけ 503 + Retry-After
//   - mTLS の証明書の file を替えると、前段を起こし直さずに新しい接続が新しい証明書を見る
//   便 dleam-r3-names:
//   - 新しい払い出しの接続文字列(infra/tenant-conn.sh が組む <id>.dleam.io と fetchEndpoint)で HTTP と /v2 が通る。
//     id を 1 文字替えると password 違いと同じ応答(HTTP は status・本文・header、/v2 は FATAL の code・本文)。
//     /v2 は standby の台に着いて primary の台へ回されても同じ。id の無い今のテナントは dleam.yumemism.com で通り、
//     id_domain の下の名では断られる
//
//   便 x-relay(T24 の入口の調べの a):
//   - 持ち主が c2 のテナントの /v2 と TCP の口の session が c1 の前段(primary・standby の台のどちらでも)に着くと、c2 の前段の
//     mTLS の口へ 1 行目の印 `DLEAM-XR1` 付きで継がれて c2 で流れる。c2 の standby の台に着いた継ぎはクラスタの中で 1 段回る
//   - 印の無い接続は HTTP の口へ、印の版が違う・自分のクラスタから来た・形の崩れた 1 行目・CA の外の証明書は断る
//   - 継いだ session は持ち主の drainer に見える(取引の中の継いだ session は柵の締め切りで閉じ、commit は通らない。取引の外は 57P01)
//   - 柵の間の版で継がれた session が move の後の c2 に着いても回し返さず 57P01
//
//   node route.mjs baseline|main|names   env は ci/route.sh が渡す(names は r3 の段だけ)
import { strictEqual, ok, deepStrictEqual, match } from 'node:assert/strict';
import http from 'node:http';
import https from 'node:https';
import { readFileSync, writeFileSync } from 'node:fs';
import { execFileSync, execSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import tlsMod from 'node:tls';
import ws from 'ws';
import { step, done, sleep } from './ws_common.mjs';

const env = process.env;
const DO = env.DLEAM_ROUTE_DO;
const rdir = env.DLEAM_ROUTE_DIR;
const ports = { c1a: +env.ROUTE_C1_A, c1b: +env.ROUTE_C1_B, c2a: +env.ROUTE_C2_A, c2b: +env.ROUTE_C2_B };
const inboundC2 = +(env.ROUTE_INBOUND_C2 ?? 61859);   // c2-a の mTLS の口
const pg = { c1: [env.ROUTE_C1_SOCK, env.ROUTE_C1_PG], c2: [env.ROUTE_C2_SOCK, env.ROUTE_C2_PG] };
const bash = cmd => execSync(cmd, { shell: '/bin/bash', env, encoding: 'utf8', stdio: ['ignore', 'pipe', 'pipe'] });

const psql = (cl, db, text) =>
  execFileSync('psql', ['-X', '-q', '-v', 'ON_ERROR_STOP=1', '-h', pg[cl][0], '-p', pg[cl][1], '-U', 'postgres', '-d', db, '-tAc', text],
    { encoding: 'utf8', env: { ...env, PGPASSWORD: 'postgres' } }).trim();

// 前段の /sql へ 1 本(Host を替えられるよう node:http で)
function q(port, { db = 'shop', role = db, pass = `${db}-pass`, query = 'select 1 as one', params = [], host, connHost = 'dleam.yumemism.com', headers = {} } = {}) {
  const body = JSON.stringify({ query, params });
  const t0 = performance.now();
  return new Promise((resolve, reject) => {
    const req = http.request({
      host: '127.0.0.1', port, path: '/sql', method: 'POST', agent: keepAlive,
      headers: {
        host: host ?? `127.0.0.1:${port}`, 'content-type': 'application/json', 'content-length': Buffer.byteLength(body),
        'neon-connection-string': `postgresql://${role}:${pass}@${connHost}/${db}`, 'neon-raw-text-output': 'true', ...headers,
      },
    }, res => {
      let text = '';
      res.on('data', c => text += c);
      res.on('end', () => {
        let parsed; try { parsed = JSON.parse(text); } catch { parsed = text; }
        resolve({ status: res.statusCode, headers: res.headers, body: parsed, ms: performance.now() - t0, t0, t1: performance.now() });
      });
    });
    req.on('error', reject);
    req.end(body);
  });
}
let keepAlive = new http.Agent({ keepAlive: true, maxSockets: 64 });
// 前段を起こし直した後は、閉じた keep-alive の socket を使わない
const freshSockets = () => { keepAlive.destroy(); keepAlive = new http.Agent({ keepAlive: true, maxSockets: 64 }); };

async function ctl(method, path, body, key = env.DLEAM_ROUTE_WRITE_KEY, retried = false) {
  try {
    const res = await fetch(`${DO}${path}`, {
      method, headers: { ...(key ? { authorization: `Bearer ${key}` } : {}), 'content-type': 'application/json' },
      body: body === undefined ? undefined : JSON.stringify(body),
    });
    return { status: res.status, body: await res.json() };
  } catch (e) {
    // DO を起こし直した直後、fetch の keep-alive の接続が止めた workerd のものを掴んでいることがある(便 dleam-r3-names で
    // 段 P1-3 が 2 回続けて fetch failed)。網の層の失敗だけ 1 度だけ打ち直し、原因を出す
    if (retried || e?.message !== 'fetch failed') throw e;
    console.log(`     ctl ${method} ${path}: fetch failed (${e.cause?.code ?? e.cause?.message ?? e.cause}), retrying once`);
    return ctl(method, path, body, key, true);
  }
}

async function waitFor(what, fn, timeoutMs = 5000) {
  const t0 = performance.now();
  for (;;) {
    const v = await fn();
    if (v) return performance.now() - t0;
    if (performance.now() - t0 > timeoutMs) throw new Error(`timed out waiting for ${what}`);
    await sleep(10);
  }
}

const marker = r => r.status === 200 ? r.body.rows?.[0]?.v ?? r.body.rows?.[0]?.m : `${r.status}`;
const where = (port, db = 'shop') => q(port, { db, query: 'select v from marker' }).then(marker);
// 前段 4 つの pid(cluster.sh の front-<a|b>.pid)。起こし直していないことを見る
const frontPids = () => ['', '/c2'].flatMap(d => ['a', 'b'].map(n => readFileSync(`${env.DLEAM_CI_DIR}${d}/front-${n}.pid`, 'utf8').trim()));

function stats(xs) {
  const s = [...xs].sort((a, b) => a - b);
  const at = p => s[Math.min(s.length - 1, Math.floor(p * s.length))];
  return { n: s.length, p50: +at(0.5).toFixed(2), p90: +at(0.9).toFixed(2), p99: +at(0.99).toFixed(2) };
}
async function bench(port, opts, n = 300) {
  for (let i = 0; i < 20; i++) await q(port, opts);
  const ms = [];
  for (let i = 0; i < n; i++) {
    const r = await q(port, opts);
    strictEqual(r.status, 200, JSON.stringify(r.body));
    ms.push(r.ms);
  }
  return stats(ms);
}

function setupTenants() {
  for (const cl of ['c1', 'c2']) {
    for (const t of ['shop', 'legacy', 'idt', 'nt']) {
      if (psql(cl, 'postgres', `select count(*) from pg_database where datname = '${t}'`) === '1') continue;
      psql(cl, 'postgres', `create role ${t} login password '${t}-pass'`);
      psql(cl, 'postgres', `create database ${t} owner ${t}`);
      psql(cl, t, `create table marker(v text); insert into marker values ('${cl}');
        create table log(n int, via text, at timestamptz default clock_timestamp());
        alter table marker owner to ${t}; alter table log owner to ${t}`);
    }
  }
}

const mode = process.argv[2];
let shop; // DO の行
const latencyFile = `${rdir}/latency.json`;

// ---- 便 dleam-r3-names:払い出しの接続文字列で HTTP と /v2
const tenantConn = new URL('../../../infra/tenant-conn.sh', import.meta.url).pathname;
// /v2 の Host を替える(driver の wsProxy は 127.0.0.1 の前段へ、Host は接続文字列の host)
let wsHost, wsPort;
class HostWs extends ws {
  constructor(url, protocols, opts) { super(url, protocols, { ...opts, headers: { ...(opts?.headers ?? {}), host: wsHost } }); }
}
// 結果は {v} か FATAL の {code, severity, message}。5 秒で決着しなければ {timeout}(driver が閉じた socket を待ち続ける形を見る)
const v2 = (port, url, host) => Promise.race([v2once(port, url, host), sleep(5000).then(() => ({ timeout: host }))]);
async function v2once(port, url, host) {
  const neon = await import('neon-1.1.0');
  neon.neonConfig.webSocketConstructor = HostWs;
  neon.neonConfig.useSecureWebSocket = false;
  neon.neonConfig.wsProxy = () => `127.0.0.1:${wsPort}/v2`;
  wsHost = host; wsPort = port;
  const c = new neon.Client(url);
  c.on('error', () => {});
  try {
    await c.connect();
    return { v: (await c.query('select v from marker')).rows[0].v };
  } catch (e) {
    return { code: e.code, severity: e.severity, message: e.message };
  } finally {
    // FATAL の後の end は決着しないことがある(待たない)
    c.end().catch(() => {});
  }
}
const sansVolatile = h => Object.fromEntries(Object.entries(h).filter(([k]) => !['date', 'dleam-request-id'].includes(k)));

async function namesStep() {
  await step('names (r3): a new tenant\'s <id>.dleam.io string works over HTTP and /v2; one changed id char answers like a wrong password; tenants without an id keep dleam.yumemism.com', async () => {
    // 払い出し(infra/tenant.sh と同じ順):経路表に名を取り、DO の id で tenant-conn.sh が接続文字列を組む
    const nt = (await ctl('POST', '/v1/reserve', { database: 'nt', role: 'nt', owner: 'c1' })).body.tenant;
    writeFileSync(`${rdir}/nt.env`, `TENANT_DATABASE=nt\nTENANT_ROLE=nt\nTENANT_PASSWORD=nt-pass\nDLEAM_TENANT_ID=${nt.tenant_id}\n`);
    const conn = Object.fromEntries(execFileSync(tenantConn, [`${rdir}/nt.env`], { encoding: 'utf8' }).trim().split('\n')
      .map(l => [l.slice(0, l.indexOf('=')), l.slice(l.indexOf('=') + 1)]));
    const host = new URL(conn.DLEAM_FETCH_ENDPOINT).host;
    strictEqual(host, `${nt.tenant_id}.dleam.io`);
    strictEqual(new URL(conn.DATABASE_URL).hostname, host);
    strictEqual(new URL(conn.DLEAM_FETCH_ENDPOINT).pathname, '/sql');
    // id を 1 文字替えた名(表に無い id)
    const last = nt.tenant_id.at(-1);
    const badHost = `${nt.tenant_id.slice(0, -1)}${last === 'a' ? 'b' : 'a'}.dleam.io`;
    const urlWith = (h, pass = 'nt-pass') => conn.DATABASE_URL.replace('nt-pass', pass).replace(host, h);
    for (const port of [ports.c1a, ports.c1b]) {
      await waitFor(`nt to reach ${port}`, async () => (await q(port, { db: 'nt', host, connHost: host, query: 'select v from marker' })).status === 200, 3000);
      // 通る:HTTP(Host と接続文字列の host が id の名)と /v2(Host が id の名)
      strictEqual(marker(await q(port, { db: 'nt', host, connHost: host, query: 'select v from marker' })), 'c1', `${port} http`);
      deepStrictEqual(await v2(port, conn.DATABASE_URL, host), { v: 'c1' }, `${port} v2`);
      // id を替えると password 違いと同じ(HTTP)
      const wrongPass = await q(port, { db: 'nt', host, connHost: host, pass: 'nope' });
      strictEqual(wrongPass.status, 400);
      for (const r of [await q(port, { db: 'nt', host: badHost, connHost: badHost }), await q(port, { db: 'nt', host: badHost, connHost: host }),
                       await q(port, { db: 'nt', host, connHost: badHost })]) {
        strictEqual(r.status, wrongPass.status, `${port} http`);
        deepStrictEqual(r.body, wrongPass.body, `${port} http`);
        deepStrictEqual(sansVolatile(r.headers), sansVolatile(wrongPass.headers), `${port} http`);
      }
      // id を替えると password 違いと同じ(/v2。c1-b は standby の台の前段で、primary の台へ回されて照らされる)
      const wsWrongPass = await v2(port, urlWith(host, 'nope'), host);
      strictEqual(wsWrongPass.code, '28P01', JSON.stringify(wsWrongPass));
      deepStrictEqual(await v2(port, urlWith(badHost), badHost), wsWrongPass, `${port} v2 changed id`);
      deepStrictEqual(await v2(port, urlWith(badHost), `${badHost.toUpperCase()}:443`), wsWrongPass, `${port} v2 changed id, upper case and port`);
      deepStrictEqual(await v2(port, urlWith(badHost), `${badHost}.`), wsWrongPass, `${port} v2 changed id, trailing dot`);
      deepStrictEqual(await v2(port, urlWith(host), `${shop.tenant_id}.dleam.io`), wsWrongPass, `${port} v2 another tenant's id`);
      deepStrictEqual(await v2(port, urlWith(host), `n t.dleam.io`), wsWrongPass, `${port} v2 id with a space`);
      // 合っている id は大文字・port・末尾の `.` でも通る
      deepStrictEqual(await v2(port, conn.DATABASE_URL, `${host.toUpperCase()}:443`), { v: 'c1' }, `${port} v2 upper`);
      deepStrictEqual(await v2(port, conn.DATABASE_URL, `${host}.`), { v: 'c1' }, `${port} v2 dot`);
      // id の無い今のテナント:dleam.yumemism.com は今までどおり、id_domain の下の名は id が要る
      const legacyUrl = h => `postgresql://legacy:legacy-pass@${h}/legacy`;
      strictEqual(marker(await q(port, { db: 'legacy', host: 'dleam.yumemism.com', query: 'select v from marker' })), 'c1');
      deepStrictEqual(await v2(port, legacyUrl('dleam.yumemism.com'), 'dleam.yumemism.com'), { v: 'c1' }, `${port} v2 legacy`);
      deepStrictEqual(await v2(port, legacyUrl('127.0.0.1'), `127.0.0.1:${port}`), { v: 'c1' }, `${port} v2 legacy by address`);
      const legacyWrongPass = await q(port, { db: 'legacy', host: 'dleam.yumemism.com', pass: 'nope' });
      const legacyById = await q(port, { db: 'legacy', host, connHost: host });
      strictEqual(legacyById.status, legacyWrongPass.status); deepStrictEqual(legacyById.body, legacyWrongPass.body);
      const wsLegacyWrongPass = await v2(port, `postgresql://legacy:nope@dleam.yumemism.com/legacy`, 'dleam.yumemism.com');
      strictEqual(wsLegacyWrongPass.code, '28P01');
      deepStrictEqual(await v2(port, legacyUrl(host), host), wsLegacyWrongPass, `${port} v2 legacy by an id name`);
      // 便 dleam-r3b(P1-5):id_domain の下で `<id>.<id_domain>` の 1 段でない名は、id の合わない名と同じに断る
      for (const odd of ['dleam.io', 'a.b.dleam.io', `${nt.tenant_id}.x.dleam.io`, `X.${host}`.toUpperCase(), 'DLEAM.IO.', `a.b.dleam.io.`]) {
        for (const [r, want] of [[await q(port, { db: 'nt', host: odd, connHost: host }), wrongPass],
                                 [await q(port, { db: 'nt', host, connHost: odd }), wrongPass],
                                 [await q(port, { db: 'legacy', host: odd }), legacyWrongPass],
                                 [await q(port, { db: 'legacy', connHost: odd }), legacyWrongPass]]) {
          strictEqual(r.status, want.status, `${port} http ${odd}`);
          deepStrictEqual(r.body, want.body, `${port} http ${odd}`);
          deepStrictEqual(sansVolatile(r.headers), sansVolatile(want.headers), `${port} http ${odd}`);
        }
        deepStrictEqual(await v2(port, urlWith(host), odd), wsWrongPass, `${port} v2 ${odd}`);
        deepStrictEqual(await v2(port, legacyUrl('dleam.yumemism.com'), odd), wsLegacyWrongPass, `${port} v2 legacy ${odd}`);
      }
      deepStrictEqual(await v2(port, urlWith(host), `dleam.io:443`), wsWrongPass, `${port} v2 dleam.io with a port`);
    }
    // 時間の道(ゲート 2):/v2 で「合う id と違う password」と「違う id と合う password」の往復の中央値を並べて出す。
    // 母艦の負荷で揺れるので assert はしない(どちらも backend の SCRAM を 1 度打つ同じ道)
    const median = async f => {
      const ts = [];
      for (let i = 0; i < 15; i++) { const t0 = performance.now(); await f(); ts.push(performance.now() - t0); }
      return ts.sort((x, y) => x - y)[7].toFixed(1);
    };
    for (const [name, port] of [['c1-a', ports.c1a], ['c1-b', ports.c1b]]) {
      console.log(`     v2 timing ${name} (median of 15, ms): wrong password ${await median(() => v2(port, urlWith(host, 'nope'), host))}, ` +
        `changed id ${await median(() => v2(port, urlWith(badHost), badHost))}`);
    }
    console.log(`     nt ${host}, fetchEndpoint ${conn.DLEAM_FETCH_ENDPOINT}`);
  });
}

// 便 R2:制御の鍵で c2 を足し、c1 に口を書く(var CLUSTERS は c1 だけ)。打ち直しは 200
const sha256 = t => createHash('sha256').update(t).digest('hex');
const urlOf = cl => `https://127.0.0.1:${cl === 'c1' ? env.ROUTE_INBOUND_C1 : inboundC2}/sql`;
async function addClusters() {
  const key = env.DLEAM_ROUTE_CONTROL_KEY;
  let r = await ctl('POST', '/v1/clusters', { op: 'update', name: 'c1', region: 'nrt', front_url: urlOf('c1') }, key);
  strictEqual(r.status, 200, JSON.stringify(r.body));
  r = await ctl('POST', '/v1/clusters', { op: 'add', name: 'c2', region: 'lhr', front_url: urlOf('c2'), front_key_sha256: sha256('ci-front-c2') }, key);
  ok([200, 201].includes(r.status), JSON.stringify(r.body));
  return r;
}

if (mode === 'names') {
  setupTenants();
  await addClusters();
  shop = (await ctl('POST', '/v1/reserve', { database: 'shop', role: 'shop', owner: 'c1' })).body.tenant;
  await namesStep();
  done('route names');
}

if (mode === 'baseline') {
  setupTenants();
  await step('baseline: the route section is absent, legacy at c1 (select 1)', async () => {
    const b = await bench(ports.c1a, { db: 'legacy' });
    writeFileSync(latencyFile, JSON.stringify({ baseline_no_route: b }));
    console.log(`     ${JSON.stringify(b)}`);
  });
  done('route baseline');
}

await step('clusters (R2): c2 is added with the control key; fronts that only know their own cluster get the list by push, no restart', async () => {
  const key = env.DLEAM_ROUTE_CONTROL_KEY;
  // 足す前:var CLUSTERS は c1 だけ(今の本番の形)。c2 は知らないクラスタ
  let r = await ctl('GET', '/v1/clusters', undefined, key);
  deepStrictEqual([r.status, r.body.source, r.body.clusters.map(c => c.name)], [200, 'env', ['c1']]);
  r = await ctl('POST', '/v1/reserve', { database: 'x0', role: 'x0', owner: 'c2' });
  deepStrictEqual([r.status, r.body.error.code], [400, 'unknown_cluster']);
  // 管理の鍵・前段の鍵では書けない
  strictEqual((await ctl('POST', '/v1/clusters', { op: 'add', name: 'c2' })).status, 403);
  strictEqual((await ctl('POST', '/v1/clusters', { op: 'add', name: 'c2' }, undefined, 'ci-front-c1')).status, 403);
  const before = frontPids();
  const added = await addClusters();
  strictEqual(added.status, 201, JSON.stringify(added.body));
  r = await ctl('GET', '/v1/clusters', undefined, key);
  deepStrictEqual([r.body.source, r.body.clusters.map(c => c.name).sort()], ['table', ['c1', 'c2']]);
  // 押し出しの差分に一覧と口(鍵の hash は載らない)
  const t = await ctl('GET', '/v1/table?since=0', undefined, 'ci-front-c2');
  deepStrictEqual(t.body.clusters.map(c => [c.name, c.front_url]).sort(), [['c1', urlOf('c1')], ['c2', urlOf('c2')]]);
  ok(!JSON.stringify(t.body).includes(sha256('ci-front-c2')));
  // 前段は起こし直していない(後の段の 1 段の転送は、設定に無い相手の口を押し出しで受けて回す)
  deepStrictEqual(frontPids(), before);
});

await step('reserve: names are unique across clusters, reserved names refused, keys are separate', async () => {
  let r = await ctl('POST', '/v1/reserve', { database: 'shop', role: 'shop', owner: 'c1' });
  strictEqual(r.status, 201, JSON.stringify(r.body));
  shop = r.body.tenant;
  match(shop.tenant_id, /^[a-z][a-z0-9]{11}$/);
  strictEqual(shop.state, 'owned');
  // 同じ組の打ち直しは同じ行
  r = await ctl('POST', '/v1/reserve', { database: 'shop', role: 'shop', owner: 'c1' });
  strictEqual(r.status, 200); strictEqual(r.body.tenant.tenant_id, shop.tenant_id);
  r = await ctl('POST', '/v1/reserve', { database: 'shop', role: 'other', owner: 'c2' });
  deepStrictEqual([r.status, r.body.error.code, r.body.error.field], [409, 'name_taken', 'database']);
  r = await ctl('POST', '/v1/reserve', { database: 'shop2', role: 'shop', owner: 'c2' });
  deepStrictEqual([r.status, r.body.error.code, r.body.error.field], [409, 'name_taken', 'role']);
  r = await ctl('POST', '/v1/reserve', { database: 'pg_x', role: 'x1', owner: 'c1' });
  deepStrictEqual([r.status, r.body.error.code], [400, 'reserved_name']);
  r = await ctl('POST', '/v1/reserve', { database: 'Bad-Name', role: 'x1', owner: 'c1' });
  deepStrictEqual([r.status, r.body.error.code], [400, 'invalid_name']);
  r = await ctl('POST', '/v1/reserve', { database: 'x2', role: 'x2', owner: 'c9' });
  deepStrictEqual([r.status, r.body.error.code], [400, 'unknown_cluster']);
  // 前段の鍵では書けない(前段に開いていない口は Worker が 401 で断る、r2 のゲート 2 の P0-2)、鍵が無ければ 401
  r = await ctl('POST', '/v1/reserve', { database: 'x3', role: 'x3', owner: 'c1' }, 'ci-front-c1');
  deepStrictEqual([r.status, r.body.error.code], [401, 'unauthorized']);
  r = await ctl('GET', '/v1/table', undefined, null);
  deepStrictEqual([r.status, r.body.error.code], [401, 'unauthorized']);
  r = await ctl('GET', '/v1/table?since=0', undefined, 'ci-front-c2');
  strictEqual(r.status, 200); ok(r.body.tenants.some(t => t.database === 'shop'));
  // release:柵(to なし)と持ち主の返事の後だけ。消えた行は差分に tombstone で載る
  const x9 = (await ctl('POST', '/v1/reserve', { database: 'x9', role: 'x9', owner: 'c1' })).body.tenant;
  r = await ctl('POST', '/v1/release', { database: 'x9', tenant_id: x9.tenant_id });
  deepStrictEqual([r.status, r.body.error.code], [409, 'not_drained']);
  const fx = await ctl('POST', '/v1/fence', { database: 'x9', from: 'c1' });
  strictEqual(fx.status, 200, JSON.stringify(fx.body));
  const vBefore = fx.body.version;
  r = await ctl('POST', '/v1/move', { database: 'x9', fence_id: fx.body.tenant.fence.id, to: 'c2' });
  deepStrictEqual([r.status, r.body.error.code], [409, 'fence_mismatch']);
  await waitFor('c1 to ack the x9 fence', async () => (await ctl('GET', '/v1/tenants/x9')).body.tenant.fence?.drained_at, 5000);
  r = await ctl('POST', '/v1/release', { database: 'x9', tenant_id: x9.tenant_id, fence_id: fx.body.tenant.fence.id });
  strictEqual(r.status, 200, JSON.stringify(r.body));
  strictEqual((await ctl('GET', '/v1/tenants/x9')).status, 404);
  r = await ctl('GET', `/v1/table?since=${vBefore}`, undefined, 'ci-front-c1');
  deepStrictEqual(r.body.tenants.map(t => [t.database, t.deleted]), [['x9', true]]);
  r = await ctl('GET', '/v1/table?since=0', undefined, 'ci-front-c1');
  ok(!r.body.tenants.some(t => t.database === 'x9'));
  // 差分:since が今の版なら行は無い
  r = await ctl('GET', `/v1/table?since=${r.body.version}`, undefined, 'ci-front-c2');
  deepStrictEqual(r.body.tenants, []);
});

const pushed = {};
await step('push: the reserve reaches every front over the watch WebSocket; c2 forwards shop to c1 in one hop', async () => {
  // c2 の前段にとって shop は今まで表に無い(自分のもの)。版が届くと持ち主 c1 へ回す
  pushed.c2a = await waitFor('c2-a to forward shop', async () => (await where(ports.c2a)) === 'c1', 3000);
  pushed.c2b = await waitFor('c2-b to forward shop', async () => (await where(ports.c2b)) === 'c1', 3000);
  strictEqual(await where(ports.c1a), 'c1');
  strictEqual(await where(ports.c1b), 'c1');
  // 表に無いテナントは今のクラスタのもの(今の振る舞いのまま)
  strictEqual(await where(ports.c1a, 'legacy'), 'c1');
  strictEqual(await where(ports.c2a, 'legacy'), 'c2');
  console.log(`     push reached c2-a in ${pushed.c2a.toFixed(0)} ms, c2-b in ${pushed.c2b.toFixed(0)} ms`);
});

await step('creating cluster (R2, r14 gate P1-1): a tenant reserved on a cluster with no front yet gets 503 + Retry-After from every front; the cluster is not pushed', async () => {
  // Router が 0 クラスタのリージョンに立てる時:台も前段も無いうちに名を載せ(creating)、console がその名で reserve する
  let r = await ctl('POST', '/v1/clusters', { op: 'add', name: 'c3', region: 'iad', state: 'creating' }, env.DLEAM_ROUTE_CONTROL_KEY);
  strictEqual(r.status, 201, JSON.stringify(r.body));
  r = await ctl('POST', '/v1/reserve', { database: 'nw', role: 'nw', owner: 'c3' });
  strictEqual(r.status, 201, JSON.stringify(r.body));
  const t = await ctl('GET', '/v1/table?since=0', undefined, 'ci-front-c1');
  deepStrictEqual(t.body.clusters.map(c => c.name).sort(), ['c1', 'c2']);
  for (const [name, port] of Object.entries(ports)) {
    const nw = () => q(port, { db: 'nw', role: 'nw', pass: 'nw-pass', query: 'select 1' });
    await waitFor(`${name} to refuse nw`, async () => (await nw()).status === 503, 5000);
    const x = await nw();
    ok(x.headers['retry-after'], `${name} ${JSON.stringify(x.headers)}`);
    match(x.body.message, /cluster c3 has no address/);
  }
  // 他のテナントはそのまま
  strictEqual(await where(ports.c1a, 'legacy'), 'c1');
  strictEqual(await where(ports.c2a), 'c1');
});

await step('one hop only: a routed request that lands on a non-owner is 503, never sent back; mTLS refuses a stranger', async () => {
  const tls = n => ({ cert: readFileSync(`${rdir}/tls/${n}.pem`), key: readFileSync(`${rdir}/tls/${n}.key`), ca: readFileSync(`${rdir}/tls/ca.pem`) });
  const viaInbound = (port, cert, headers) => new Promise((resolve, reject) => {
    const body = JSON.stringify({ query: 'select v from marker', params: [] });
    const req = https.request({
      host: '127.0.0.1', port, path: '/sql', method: 'POST', ...tls(cert), servername: undefined,
      headers: { 'content-type': 'application/json', 'neon-connection-string': 'postgresql://shop:shop-pass@x/shop',
                 'neon-raw-text-output': 'true', ...headers },
    }, res => { let t = ''; res.on('data', c => t += c); res.on('end', () => resolve({ status: res.statusCode, body: JSON.parse(t), headers: res.headers })); });
    req.on('error', reject);
    req.end(body);
  });
  // c2 の mTLS の口に、c1 から回されてきた形(dleam-routed)で shop を送る。c2 から見て持ち主は c1 で、c2 の版は
  // 回した側(c1)の版と同じ → 回し返さず 503
  const version = (await ctl('GET', '/v1/table?since=0')).body.version;
  const r = await viaInbound(inboundC2, 'c1', { 'dleam-routed': 'c1', 'dleam-route-version': String(version) });
  strictEqual(r.status, 503); match(r.body.message, /routed to a cluster that does not own the tenant/);
  // 回した側の版が古い(回した側がまだ新しい持ち主を知らなかった)ときだけ、新しい版を付けて持ち主へ回す
  const rOld = await viaInbound(inboundC2, 'c1', { 'dleam-routed': 'c1', 'dleam-route-version': String(version - 1) });
  strictEqual(rOld.status, 200); strictEqual(rOld.body.rows[0].v, 'c1');
  // 印の無い要求は c2 が持ち主 c1 へ回す(mTLS の口から入っても、クラスタの間で 1 段)
  const r2 = await viaInbound(inboundC2, 'c1', {});
  strictEqual(r2.status, 200); strictEqual(r2.body.rows[0].v, 'c1');
  // CA の外の証明書は TLS で断る
  await viaInbound(inboundC2, 'stranger', {}).then(() => { throw new Error('stranger cert was accepted'); }, e => ok(e));
  // 外の client が付けた dleam-routed は読む前に落ちる(普通に回されて c1 で流れる)
  const r3 = await q(ports.c2a, { query: 'select v from marker', headers: { 'dleam-routed': 'c1', 'dleam-route-version': '999' } });
  strictEqual(marker(r3), 'c1');
});

await step('host id: <id>.dleam.io must match the database; unknown id and mismatch answer exactly like a wrong password', async () => {
  const idt = (await ctl('POST', '/v1/reserve', { database: 'idt', role: 'idt', owner: 'c1' })).body.tenant;
  await waitFor('idt to reach c1-a', async () => (await q(ports.c1a, { db: 'idt', host: `${idt.tenant_id}.dleam.io`, query: 'select v from marker' })).status === 200, 3000);
  strictEqual(marker(await q(ports.c1a, { host: `${shop.tenant_id}.dleam.io`, query: 'select v from marker' })), 'c1');
  strictEqual(marker(await q(ports.c1a, { host: `${shop.tenant_id.toUpperCase()}.dleam.io:443`, connHost: `${shop.tenant_id}.dleam.io`, query: 'select v from marker' })), 'c1');
  const wrongPass = await q(ports.c1a, { pass: 'nope' });
  strictEqual(wrongPass.status, 400);
  const unknownId = await q(ports.c1a, { host: 'zzzzzzzzzzzz.dleam.io' });
  const otherId = await q(ports.c1a, { host: `${idt.tenant_id}.dleam.io` });
  const connHostId = await q(ports.c1a, { connHost: `${idt.tenant_id}.dleam.io` });
  for (const r of [unknownId, otherId, connHostId]) {
    strictEqual(r.status, wrongPass.status);
    deepStrictEqual(r.body, wrongPass.body);
    deepStrictEqual(Object.keys(r.headers).sort(), Object.keys(wrongPass.headers).sort());
  }
  // host を見ない今の形は今のまま
  strictEqual(marker(await q(ports.c1a, { host: 'dleam.yumemism.com', query: 'select v from marker' })), 'c1');
  strictEqual(marker(await q(ports.c1a, { db: 'legacy', host: 'dleam.yumemism.com', query: 'select v from marker' })), 'c1');
});

await namesStep();

const moveLog = {};
await step('fence and move c1 → c2 under writes: drain waits for the running transaction, no write on c2 before the version, none on c1 after the ack', async () => {
  const results = [];
  let stop = false, n = 0;
  const writer = async (port, via) => {
    while (!stop) {
      const i = n++;
      const r = await q(port, { query: "insert into log(n, via) values ($1, $2) returning (select v from marker) as v", params: [i, via] });
      results.push({ ...r, via, i, m: marker(r) });
      await sleep(5);
    }
  };
  const writers = [writer(ports.c1a, 'c1a'), writer(ports.c1b, 'c1b'), writer(ports.c2a, 'c2a'), writer(ports.c2b, 'c2b')];
  await sleep(200);
  // 走っている取引:柵の後も 1 秒走り、c1 で終わる
  const long = q(ports.c1a, { query: "select pg_sleep(1.0), (select v from marker) as v" });
  await sleep(100);
  const tFence = performance.now();
  const f = await ctl('POST', '/v1/fence', { database: 'shop', from: 'c1', to: 'c2' });
  strictEqual(f.status, 200, JSON.stringify(f.body));
  const fenceId = f.body.tenant.fence.id;
  // 古い持ち主の返事の前に版を上げる道は無い
  const early = await ctl('POST', '/v1/move', { database: 'shop', fence_id: fenceId, to: 'c2' });
  deepStrictEqual([early.status, early.body.error.code], [409, 'not_drained']);
  // 返事は持ち主のクラスタの前段だけ:制御の鍵・他のクラスタの鍵では返せない
  for (const key of [env.DLEAM_ROUTE_WRITE_KEY, 'ci-front-c2']) {
    const r = await ctl('POST', '/v1/fence-ack', { database: 'shop', fence_id: fenceId }, key);
    deepStrictEqual([r.status, r.body.error.code], [403, 'forbidden']);
  }
  let row;
  await waitFor('the drain ack from c1', async () => {
    row = (await ctl('GET', '/v1/tenants/shop')).body.tenant;
    return row.fence?.drained_at;
  }, 8000);
  // 柵を立てた時刻から測る(上の 409・403 の確かめの往復を含めない)
  const drainMs = performance.now() - tFence;
  strictEqual(row.fence.drained_by, 'c1');
  const lr = await long;
  strictEqual(lr.status, 200); strictEqual(lr.body.rows[0].v, 'c1');
  ok(lr.t1 <= performance.now());
  ok(drainMs >= 700, `drained in ${drainMs} ms while a 1 s transaction was running`);
  // 段 0 の移し(台本の代わり):c1 の log を c2 へ写す
  bash(`export PGPASSWORD=postgres; psql -X -q -h ${pg.c1[0]} -p ${pg.c1[1]} -U postgres -d shop -c "copy log to stdout" | psql -X -q -h ${pg.c2[0]} -p ${pg.c2[1]} -U postgres -d shop -c "copy log from stdin"`);
  const c1Count = psql('c1', 'shop', 'select count(*) from log');
  await sleep(300);
  const tMove = performance.now();
  const mv = await ctl('POST', '/v1/move', { database: 'shop', fence_id: fenceId, to: 'c2' });
  strictEqual(mv.status, 200, JSON.stringify(mv.body));
  strictEqual(mv.body.tenant.owner, 'c2');
  await sleep(1000);
  stop = true;
  await Promise.all(writers);
  // 全部 200(待った要求も締め切りの内に新しい持ち主で流れた)
  const bad = results.filter(r => r.status !== 200);
  deepStrictEqual(bad.map(r => [r.via, r.status, r.body.message]), []);
  // 版が上がる前に新しい持ち主の側で書けない:c2 で流れた書き込みは、move を打った後に返ったものだけ
  const c2Early = results.filter(r => r.m === 'c2' && r.t1 < tMove);
  deepStrictEqual(c2Early.map(r => r.via), []);
  // 古い持ち主は返事の後に書かれていない(写した後の数のまま。返事の時刻より後の行も無い)
  strictEqual(psql('c1', 'shop', 'select count(*) from log'), c1Count);
  strictEqual(psql('c1', 'shop', `select count(*) from log where at > '${row.fence.drained_at}'`), '0');
  // 返した 200 は全部どちらかの log にある(c1 で返したものは c1 に、c2 で返したものは c2 に)
  const c1Rows = new Set(psql('c1', 'shop', 'select n from log').split('\n').map(Number));
  const c2Rows = new Set(psql('c2', 'shop', 'select n from log').split('\n').map(Number));
  ok(results.filter(r => r.m === 'c1').every(r => c1Rows.has(r.i)));
  ok(results.filter(r => r.m === 'c2').every(r => c2Rows.has(r.i)));
  // 柵で待っていた要求(move を打った時に走っていた)が新しい持ち主で流れた。書き手 4 つのうち sleep の 5ms に
  // 居た分を除き、ほぼ全部がここに入る
  const waited = results.filter(r => r.t0 < tMove && r.t1 > tMove);
  ok(waited.length >= 2, `waited ${waited.length}`);
  ok(waited.every(r => r.m === 'c2'));
  // move の後はどの前段に着いても c2
  for (const p of Object.values(ports)) strictEqual(await where(p), 'c2');
  Object.assign(moveLog, {
    writes: results.length, c1: results.filter(r => r.m === 'c1').length, c2: results.filter(r => r.m === 'c2').length,
    waited: waited.length, waited_max_ms: Math.max(...waited.map(r => r.ms)).toFixed(0), drain_ms: drainMs.toFixed(0),
  });
  console.log(`     ${JSON.stringify(moveLog)}`);
});

await step('stage 0 window: fenced past the deadline → 503 + Retry-After; /v2 sessions closed with 57P01; unfence restores', async () => {
  const neon = await import('neon-1.1.0');
  neon.neonConfig.webSocketConstructor = ws;
  neon.neonConfig.useSecureWebSocket = false;
  neon.neonConfig.wsProxy = (host, port) => `${host}:${port}/v2`;
  const pool = new neon.Pool({ connectionString: `postgresql://shop:shop-pass@127.0.0.1:${ports.c2a}/shop`, max: 2 });
  const errors = [];
  pool.on('error', e => errors.push(e));
  const idle = await pool.connect();
  idle.on('error', e => errors.push(e));
  strictEqual((await idle.query('select v from marker')).rows[0].v, 'c2');
  const inTx = await pool.connect();
  inTx.on('error', e => errors.push(e));
  await inTx.query('begin');
  await inTx.query("insert into log(n, via) values (-1, 'ws')");
  idle.release();
  const t0 = performance.now();
  const f = await ctl('POST', '/v1/fence', { database: 'shop', from: 'c2', to: 'c1' });
  const fenceId = f.body.tenant.fence.id;
  // 取引の外の session は 57P01、取引の中の session は締め切り(2 秒)で閉じる
  const drainMs = await waitFor('drain ack from c2', async () => (await ctl('GET', '/v1/tenants/shop')).body.tenant.fence?.drained_at, 6000);
  ok(drainMs >= 1800 && drainMs < 4000, `drained in ${drainMs} ms with a session in a transaction`);
  await inTx.query('commit').then(() => { throw new Error('commit after fence succeeded'); }, e => ok(e));
  inTx.release(true);
  ok(errors.some(e => e.code === '57P01'), JSON.stringify(errors.map(e => [e.code, e.message])));
  strictEqual(psql('c2', 'shop', "select count(*) from log where via = 'ws'"), '0');
  // 新しい session は締め切りまで待って 57P03
  // HTTP:締め切り(11 秒)まで待たせ、過ぎたら 503 + Retry-After
  const r = await q(ports.c2a, { query: 'select v from marker' });
  strictEqual(r.status, 503); strictEqual(r.headers['retry-after'], '30');
  match(r.body.message, /being moved/);
  ok(r.ms >= 10500 && r.ms < 12500, `${r.ms}`);
  // 持ち主でない c1 に着いた要求も、回された先の c2 で待って 503(回した側の締め切りの内)
  const r1 = await q(ports.c1a, { query: 'select v from marker' });
  strictEqual(r1.status, 503);
  const u = await ctl('POST', '/v1/unfence', { database: 'shop', fence_id: fenceId });
  strictEqual(u.status, 200);
  await waitFor('unfence to reach c2-a', async () => (await where(ports.c2a)) === 'c2', 3000);
  strictEqual(await where(ports.c1a), 'c2');
  await pool.end();
  console.log(`     ws drain ${drainMs.toFixed(0)} ms, http window 503 after ${r.ms.toFixed(0)} ms (since fence ${(performance.now() - t0).toFixed(0)} ms ago)`);
});

// ---------------------------------------------------------------- 便 x-relay(T24 の入口の調べの a)
// 生の PostgreSQL の wire(c2 の mTLS の口へ 1 行目の印を自分で書いて送る)
const pgStartup = (user, db) => {
  const kv = Buffer.from(`user\0${user}\0database\0${db}\0\0`);
  const b = Buffer.alloc(8 + kv.length); b.writeInt32BE(8 + kv.length, 0); b.writeInt32BE(196608, 4); kv.copy(b, 8);
  return b;
};
const pgMsg = (type, body) => { const b = Buffer.alloc(5 + body.length); b.write(type, 0); b.writeInt32BE(4 + body.length, 1); body.copy(b, 5); return b; };
const pgFields = body => Object.fromEntries(body.toString('utf8').split('\0').filter(Boolean).map(f => [f[0], f.slice(1)]));
// 1 行目の後ろに startup を続けて送り、返った message を集める(相手が閉じる・'E'・password を求める 'R' 3 のどれかで返す。
// password を渡せば 'R' 3 に password を返して 'Z' まで、query を渡せばその答えの 'Z' まで)。上限は成らなかった時に落とすためだけ
function rawSession(port, cert, line, { password, query, tail = '' } = {}) {
  return new Promise((resolve, reject) => {
    const s = tlsMod.connect({ host: '127.0.0.1', port, cert: readFileSync(`${rdir}/tls/${cert}.pem`), key: readFileSync(`${rdir}/tls/${cert}.key`),
      ca: readFileSync(`${rdir}/tls/ca.pem`), checkServerIdentity: () => undefined });
    let buf = Buffer.alloc(0), first = true, asked = false, done_ = false;
    const msgs = [];
    const finish = closed => { if (done_) return; done_ = true; clearTimeout(t); s.destroy(); resolve({ msgs, closed, raw: buf }); };
    const t = setTimeout(() => { done_ = true; s.destroy(); reject(new Error(`raw session on ${port}: no answer (${JSON.stringify(msgs.map(m => m.type))})`)); }, 15000);
    s.on('secureConnect', () => s.write(Buffer.concat([line === null ? Buffer.alloc(0) : Buffer.from(`${line}\n`), pgStartup('shop', 'shop'), Buffer.from(tail)])));
    s.on('data', d => {
      buf = Buffer.concat([buf, d]);
      if (first && buf.length >= 1 && buf[0] === 0x48) return finish(false);   // HTTP の応答(印の無い接続は HTTP の口へ)
      first = false;
      while (buf.length >= 5) {
        const len = buf.readInt32BE(1);
        if (buf.length < 1 + len) break;
        const type = String.fromCharCode(buf[0]), body = buf.subarray(5, 1 + len);
        buf = buf.subarray(1 + len);
        const m = { type, body };
        if (type === 'E') m.err = pgFields(body);
        if (type === 'R') m.auth = body.readInt32BE(0);
        if (type === 'D') m.cell = body.subarray(6).toString('utf8');
        msgs.push(m);
        if (type === 'E') return finish(false);
        if (type === 'R' && m.auth === 3) {
          if (password === undefined) return finish(false);
          s.write(pgMsg('p', Buffer.from(`${password}\0`)));
        }
        if (type === 'Z') {
          if (query && !asked) { asked = true; s.write(pgMsg('Q', Buffer.from(`${query}\0`))); }
          else return finish(false);
        }
      }
    });
    s.on('close', () => finish(true));
    s.on('error', () => finish(true));
  });
}
const sid = () => createHash('sha256').update(String(Math.random())).digest('hex').slice(0, 32);

await step('x-relay: /v2 and TCP sessions for a c2 tenant that arrive at c1 are carried to c2 over mTLS (one hop between clusters, one inside); the owner\'s drainer sees them; a move in flight closes them with 57P01 and they are never sent back; unmarked and unknown-version session lines are refused', async () => {
  const neon = await import('neon-1.1.0');
  neon.neonConfig.webSocketConstructor = ws;
  neon.neonConfig.useSecureWebSocket = false;
  neon.neonConfig.wsProxy = (host, port) => `${host}:${port}/v2`;
  const tcpA = +env.DLEAM_TCP_A, tcpB = +env.DLEAM_TCP_B, inboundC2b = inboundC2 + 1;
  // c1 の前段 2 つに TCP の口も開ける(段 route の他の項は TCP の口を使わない。終わりに戻す)
  bash(`c1 front a stop; c1 front b stop; DLEAM_CI_TCP=1 DLEAM_CI_ROUTE_DIR=${rdir}/c1 c1 front a start; DLEAM_CI_TCP=1 DLEAM_CI_ROUTE_DIR=${rdir}/c1 c1 front b start`);
  freshSockets();
  for (const p of [ports.c1a, ports.c1b]) await waitFor(`front ${p} routes shop to c2`, async () => (await where(p)) === 'c2', 10000);
  const pools = [], errors = [];
  // 遊んでいる client の閉じ(柵の 57P01)は Pool の error に来る。listener の無い Pool は落ちるので全部に付ける
  const pool = (port, max = 1) => {
    const p = new neon.Pool({ connectionString: `postgresql://shop:shop-pass@127.0.0.1:${port}/shop`, max });
    p.on('error', e => errors.push(e));
    pools.push(p);
    return p;
  };
  try {
    // 1. /v2:c1 の primary の台(a)と standby の台(b)のどちらに着いても c2 で流れる(select 1、取引の往復も)
    for (const [via, port] of [['c1a', ports.c1a], ['c1b', ports.c1b]]) {
      const p = pool(port);
      const r = await p.query('select 1 as one, (select v from marker) as v');
      deepStrictEqual([r.rows[0].one, r.rows[0].v], [1, 'c2'], via);
      const c = await p.connect();
      await c.query('begin');
      await c.query("insert into log(n, via) values (-2, $1)", [`xr-${via}`]);
      await c.query('commit');
      c.release();
    }
    strictEqual(psql('c2', 'shop', "select count(*) from log where via like 'xr-c1%'"), '2');
    strictEqual(psql('c1', 'shop', "select count(*) from log where via like 'xr-c1%'"), '0');
    // 2. TCP の口:c1 の前段の TCP の口(a・b)に着いた SQL の session も c2 で流れる
    for (const port of [tcpA, tcpB]) {
      const out = execFileSync('psql', ['-X', '-tA', '-c', 'select 1, (select v from marker)',
        `host=127.0.0.1 port=${port} sslmode=require user=shop dbname=shop password=shop-pass`], { encoding: 'utf8', env }).trim();
      strictEqual(out, '1|c2', `TCP ${port}`);
    }
    // 3. 受ける側の印:c2 の standby の台(b)の mTLS の口に着いた継ぎは、クラスタの中で 1 段だけ primary の台(a)へ回って流れる
    const version = (await ctl('GET', '/v1/table?since=0')).body.version;
    const viaB = await rawSession(inboundC2b, 'c1', `DLEAM-XR1 ${sid()} c1 ${version} ws`, { password: 'shop-pass', query: 'select v from marker' });
    deepStrictEqual(viaB.msgs.filter(m => m.type === 'D').map(m => m.cell), ['c2'], JSON.stringify(viaB.msgs.map(m => [m.type, m.err])));
    // 印の無い接続は HTTP の口へ行き、session にならない(password を求める 'R' が返らない。HTTP の口が行の終わりを
    // 待たずに答えるよう startup の後ろに空行を足す)
    const bare = await rawSession(inboundC2, 'c1', null, { tail: '\r\n\r\n' });
    ok(!bare.msgs.some(m => m.type === 'R'), JSON.stringify(bare.msgs.map(m => m.type)));
    // 印の版が違う・自分のクラスタから来た・形の崩れた 1 行目は、何も返さずに閉じる
    for (const line of [`DLEAM-XR2 ${sid()} c1 ${version} ws`, `DLEAM-XR1 ${sid()} c2 ${version} ws`, `DLEAM-XR1 ${sid()} c1 v${version} ws`]) {
      const r = await rawSession(inboundC2, 'c1', line);
      deepStrictEqual([r.closed, r.msgs.length, r.raw.length], [true, 0, 0], line);
    }
    // CA の外の証明書は TLS で断る
    const stranger = await rawSession(inboundC2, 'stranger', `DLEAM-XR1 ${sid()} c1 ${version} ws`);
    deepStrictEqual([stranger.closed, stranger.msgs.length], [true, 0]);
    // 4. 柵は持ち主の drainer に見える:c1 から継いだ session が取引の中なら、c2 の drainer は終わりを待ち、
    //    締め切り(fence_cancel_ms)で閉じる。取引の外の継いだ session は 57P01
    errors.length = 0;
    const mv = pool(ports.c1a, 2);
    const idle = await mv.connect();
    idle.on('error', e => errors.push(e));
    strictEqual((await idle.query('select v from marker')).rows[0].v, 'c2');
    const inTx = await mv.connect();
    inTx.on('error', e => errors.push(e));
    await inTx.query('begin');
    await inTx.query("insert into log(n, via) values (-3, 'xr-tx')");
    idle.release();
    const f = await ctl('POST', '/v1/fence', { database: 'shop', from: 'c2', to: 'c1' });
    strictEqual(f.status, 200, JSON.stringify(f.body));
    const fenceId = f.body.tenant.fence.id;
    await waitFor('drain ack from c2', async () => (await ctl('GET', '/v1/tenants/shop')).body.tenant.fence?.drained_by === 'c2', 15000);
    // drainer が継いだ取引を見ていなければ ack の後もこの取引は開いていて commit が通る
    await inTx.query('commit').then(() => { throw new Error('commit after the fence ack succeeded'); }, e => ok(e));
    inTx.release(true);
    strictEqual(psql('c2', 'shop', "select count(*) from log where via = 'xr-tx'"), '0');
    await waitFor('57P01 on the idle carried session', async () => errors.some(e => e.code === '57P01'), 5000);
    // 5. 移しの途中で継いだ session は回し返さない:柵の間の版(持ち主 c2)で c1 が継いだ形を、move の後の c2 に着ける
    const vFenced = (await ctl('GET', '/v1/table?since=0')).body.version;
    const m = await ctl('POST', '/v1/move', { database: 'shop', fence_id: fenceId, to: 'c1' });
    strictEqual(m.status, 200, JSON.stringify(m.body));
    await waitFor('c2-a to learn the move', async () => (await where(ports.c2a)) === 'c1', 5000);
    const late = await rawSession(inboundC2, 'c1', `DLEAM-XR1 ${sid()} c1 ${vFenced} ws`);
    deepStrictEqual(late.msgs.map(x => x.type), ['E']);
    strictEqual(late.msgs[0].err.C, '57P01'); match(late.msgs[0].err.M, /not sent back/);
    // 逆向きも同じ道:c2 に着いた /v2 と TCP は持ち主 c1 へ継がれる
    strictEqual((await pool(ports.c2a).query('select v from marker')).rows[0].v, 'c1');
    await waitFor('c1-a to learn the move', async () => (await where(ports.c1a)) === 'c1', 5000);
    strictEqual((await pool(ports.c1a).query('select v from marker')).rows[0].v, 'c1');
  } finally {
    await Promise.all(pools.map(p => p.end().catch(() => {})));
  }
  // 持ち主を c2 に戻す(後の項は shop が c2 の持ち物の前提)
  const back = await ctl('POST', '/v1/fence', { database: 'shop', from: 'c1', to: 'c2' });
  strictEqual(back.status, 200, JSON.stringify(back.body));
  await waitFor('drain ack from c1', async () => (await ctl('GET', '/v1/tenants/shop')).body.tenant.fence?.drained_by === 'c1', 15000);
  strictEqual((await ctl('POST', '/v1/move', { database: 'shop', fence_id: back.body.tenant.fence.id, to: 'c2' })).status, 200);
  bash(`c1 front a stop; c1 front b stop; DLEAM_CI_ROUTE_DIR=${rdir}/c1 c1 front a start; DLEAM_CI_ROUTE_DIR=${rdir}/c1 c1 front b start`);
  freshSockets();
  for (const p of Object.values(ports)) await waitFor(`front ${p} routes shop to c2 again`, async () => (await where(p)) === 'c2', 10000);
});

await step('latency: the route section adds no round trip on the local path; one cross-cluster hop over mTLS', async () => {
  // 同じ前段(c1-a)を route の節なし・ありで交互に起こし直し、同じ時間帯で比べる(2 周)
  const lat = { no_route_not_in_table: [], route_not_in_table: [], route_forwarded_mtls: [], route_owned_local: [], intra_cluster_hop: [] };
  for (let round = 0; round < 2; round++) {
    bash('c1 front a stop; c1 front a start');
    freshSockets();
    lat.no_route_not_in_table.push(await bench(ports.c1a, { db: 'legacy' }));
    bash(`c1 front a stop; DLEAM_CI_ROUTE_DIR=${rdir}/c1 c1 front a start`);
    freshSockets();
    await waitFor('c1-a to load the table', async () => (await where(ports.c1a)) === 'c2', 3000);
    lat.route_not_in_table.push(await bench(ports.c1a, { db: 'legacy' }));
    lat.route_forwarded_mtls.push(await bench(ports.c1a, { db: 'shop' }));
    lat.route_owned_local.push(await bench(ports.c2a, { db: 'shop' }));
    // 比べ:クラスタの中の 1 段(primary でない台 → primary の台、平文)
    lat.intra_cluster_hop.push(await bench(ports.c2b, { db: 'legacy' }));
  }
  const base = JSON.parse(readFileSync(latencyFile, 'utf8'));
  const out = { baseline_first: base.baseline_no_route, ...lat };
  writeFileSync(latencyFile, JSON.stringify(out, null, 1));
  for (const [k, v] of Object.entries(out)) console.log(`     ${k.padEnd(22)} ${JSON.stringify(v)}`);
  writeFileSync(`${rdir}/move.json`, JSON.stringify({ push_ms: pushed, move: moveLog }, null, 1));
});

await step('table unreachable: requests still flow on the last copy, and a restarted front routes from its cache', async () => {
  bash('do_down');
  strictEqual(await where(ports.c1a), 'c2');
  strictEqual(await where(ports.c2a), 'c2');
  strictEqual(await where(ports.c1a, 'legacy'), 'c1');
  bash(`c1 front a stop; DLEAM_CI_ROUTE_DIR=${rdir}/c1 c1 front a start`);
  freshSockets();
  strictEqual(await where(ports.c1a), 'c2');
  strictEqual(await where(ports.c1a, 'legacy'), 'c1');
  ok(readFileSync(`${env.DLEAM_CI_DIR ?? ''}/front-a.log`, 'utf8').includes('loaded the cached table'));
  bash('do_up');
});

// ---------------------------------------------------------------- 便 dleam-r1b
const nonVolatile = h => Object.fromEntries(Object.entries(h).filter(([k]) => !['date', 'dleam-request-id'].includes(k)));
const frontLog = (cl, node) => readFileSync(cl === 'c1' ? `${env.DLEAM_CI_DIR}/front-${node}.log` : `${env.DLEAM_CI_DIR}/c2/front-${node}.log`, 'utf8');

await step('host id (P1-5, P1-8): checked on the owner cluster\'s writable primary — standby and non-owner arrivals answer like a wrong password, header values included', async () => {
  // shop の持ち主は c2(書ける primary は c2-a)。c1-a・c1-b は持ち主でないクラスタ、c2-b は standby
  const idt = (await ctl('GET', '/v1/tenants/idt')).body.tenant;
  for (const [name, port] of Object.entries(ports)) {
    const wrongPass = await q(port, { pass: 'nope' });
    strictEqual(wrongPass.status, 400, `${name} ${JSON.stringify(wrongPass.body)}`);
    const tries = {
      unknownId: await q(port, { host: 'zzzzzzzzzzzz.dleam.io' }),
      otherId: await q(port, { host: `${idt.tenant_id}.dleam.io` }),
      connHostId: await q(port, { connHost: `${idt.tenant_id}.dleam.io` }),
      unknownIdDot: await q(port, { host: 'zzzzzzzzzzzz.dleam.io.' }),
      connHostDot: await q(port, { connHost: 'zzzzzzzzzzzz.dleam.io.' }),
    };
    for (const [k, r] of Object.entries(tries)) {
      strictEqual(r.status, wrongPass.status, `${name} ${k}`);
      deepStrictEqual(r.body, wrongPass.body, `${name} ${k}`);
      deepStrictEqual(nonVolatile(r.headers), nonVolatile(wrongPass.headers), `${name} ${k}`);
    }
    // 合っている id は末尾の `.` があっても流れる
    strictEqual(marker(await q(port, { host: `${shop.tenant_id}.dleam.io.`, connHost: `${shop.tenant_id}.dleam.io.`, query: 'select v from marker' })), 'c2', name);
  }
});

await step('request id (P1-6): the cluster that runs a routed request records it under the sender\'s id', async () => {
  const r = await q(ports.c1b, { query: 'select v from marker' });
  strictEqual(marker(r), 'c2');
  const id = r.headers['dleam-request-id'];
  match(id, /^[0-9a-f]{32}$/);
  const meter = (cl, sql) => psql(cl, 'dleam_meter', sql);
  await waitFor('the row on c2', async () => meter('c2', `select count(*) from meter.request where request_id = '${id}'`) === '1', 5000);
  await waitFor('the row on c1', async () => meter('c1', `select count(*) from meter.request where request_id = '${id}'`) === '1', 5000);
  strictEqual(meter('c1', `select client_status || ' ' || coalesce(forwarded_to, '') from meter.request where request_id = '${id}'`), `200 https://127.0.0.1:${inboundC2}/sql`);
  strictEqual(meter('c2', `select http_status || ' ' || result || ' ' || database from meter.request where request_id = '${id}'`), '200 ok shop');
});

await step('second-hop deadline (P1-2): a retryable 503 is never a committed write; too little time left → not forwarded', async () => {
  const fenceAndHold = async (from, to) => {
    const f = await ctl('POST', '/v1/fence', { database: 'shop', from, to });
    strictEqual(f.status, 200, JSON.stringify(f.body));
    await waitFor(`the ${from} drain ack`, async () => (await ctl('GET', '/v1/tenants/shop')).body.tenant.fence?.drained_at, 6000);
    return f.body.tenant.fence.id;
  };
  const write = (port, n, sleepS) => q(port, {
    params: [n],
    query: `with i as (insert into log(n, via) values ($1, 'deadline') returning n) select pg_sleep(${sleepS}), (select v from marker) as v from i`,
  });
  const has = (cl, n) => psql(cl, 'shop', `select count(*) from log where n = ${n}`) === '1';
  const other = c => c === 'c1' ? 'c2' : 'c1';
  const portOf = c => c === 'c1' ? ports.c1a : ports.c2a;
  // 書き込みを持ち主(from)の前段に送り、柵で待たせ、at ms で持ち主を to へ付け替える。
  // どの形でも「200 なら to にだけ書かれている、200 でなければどちらにも書かれていない」
  let owner = 'c2';
  const holdAndMove = async (n, at, sleepS) => {
    const from = owner, to = other(owner);
    const fenceId = await fenceAndHold(from, to);
    const t0 = performance.now();
    const pending = write(portOf(from), n, sleepS);
    await sleep(at - (performance.now() - t0));
    strictEqual((await ctl('POST', '/v1/move', { database: 'shop', fence_id: fenceId, to })).status, 200);
    owner = to;
    const r = await pending;
    await sleep(sleepS * 1000 + 1000);
    strictEqual(has(to, n), r.status === 200, `status ${r.status} but committed on ${to}=${has(to, n)}`);
    ok(!has(from, n), `written on the old owner ${from}`);
    ok(!/owner cluster front unreachable/.test(r.body.message ?? ''), JSON.stringify(r.body));
    return r;
  };
  const out = { a: [] };
  // A:柵で約 10.65 秒待ってから持ち主が替わる → 残りは 500ms を切る。回さずに 503。前段に付け替えが届く時刻は
  // DO の書き込みの速さで揺れるので、締め切り(11 秒)を過ぎた(柵の 503)なら早め、回した(残りで止めた 400)なら遅めに
  // 打ち直す(最大 4 回。どの形でも上の「503 は書かれていない」を確かめる)
  let at = 10650, hit = false;
  for (let i = 0; i < 4 && !hit; i++) {
    const r = await holdAndMove(-1001 - i, at, 1);
    out.a.push([at, r.status, r.body.message, r.ms.toFixed(0)]);
    hit = r.status === 503 && /too close to forward/.test(r.body.message);
    if (!hit) at += /being moved/.test(r.body.message) ? -250 : 150;
  }
  ok(hit, JSON.stringify(out.a));
  // B:柵で 9 秒待ってから持ち主が替わる → 残り約 2 秒で回す。回された側は 3 秒の文を残りの締め切りで止める
  // (付け替えが前段に届くのが締め切りの後になった ── 柵の 503 ── なら 1 秒早めて打ち直す、最大 3 回)
  out.b = [];
  let r;
  for (let i = 0, atB = 9000; i < 3; i++, atB -= 1000) {
    r = await holdAndMove(-1010 - i, atB, 3);
    out.b.push([atB, r.status, r.body.code ?? '', r.body.message, r.ms.toFixed(0)]);
    if (!(r.status === 503 && /being moved/.test(r.body.message))) break;
  }
  strictEqual(r.status, 400, JSON.stringify(out.b)); strictEqual(r.body.code, '57014');
  ok(r.ms < 11500, `${r.ms}`);
  // 後の段のために持ち主を c2 に戻す
  if (owner !== 'c2') {
    const fenceId = await fenceAndHold(owner, 'c2');
    strictEqual((await ctl('POST', '/v1/move', { database: 'shop', fence_id: fenceId, to: 'c2' })).status, 200);
    owner = 'c2';
    await waitFor('shop back on c2', async () => (await where(ports.c1a)) === 'c2' && (await where(ports.c2a)) === 'c2', 3000);
  }
  for (const p of Object.values(ports)) strictEqual(await where(p), 'c2');
  console.log(`     ${JSON.stringify(out)}`);
});

await step('no copy at start (P1-1): no cache and no table, other clusters in the front config → every request 503 + Retry-After; served again once the table is read', async () => {
  // 便 R2:他のクラスタの一覧は押し出しで届く。キャッシュも無い起動で他のクラスタを知るのは台の設定の初めの値だけなので、
  // この段では c2 を設定に書いて起こす(終わりに戻す)
  const confPath = `${rdir}/c1/route-a.json`;
  const orig = readFileSync(confPath, 'utf8');
  const o = JSON.parse(orig);
  writeFileSync(confPath, JSON.stringify({ ...o, clusters: { ...o.clusters, c2: urlOf('c2') } }));
  bash('do_down');
  bash(`c1 front a stop; rm -f ${rdir}/cache-c1-a.json; DLEAM_CI_ROUTE_DIR=${rdir}/c1 c1 front a start`);
  writeFileSync(confPath, orig);
  freshSockets();
  for (const db of ['shop', 'legacy']) {
    const r = await q(ports.c1a, { db, query: 'select v from marker' });
    strictEqual(r.status, 503, `${db} ${JSON.stringify(r.body)}`);
    strictEqual(r.headers['retry-after'], '5');
    match(r.body.message, /has not been read yet/);
  }
  ok(frontLog('c1', 'a').includes('dleam notify: the route table could not be read at start'));
  bash('do_up');
  const ms = await waitFor('c1-a to read the table', async () => (await where(ports.c1a)) === 'c2', 8000);
  strictEqual(await where(ports.c1a, 'legacy'), 'c1');
  console.log(`     served again ${ms.toFixed(0)} ms after the table came back`);
});

await step('stale copy (R2, design 27-router (3)): with the table unreachable past ping_ms × 6, tenants without a fence read and write on the last copy; only a tenant fenced in the last copy gets 503 + Retry-After', async () => {
  // 移しの最中の形:fz(c1 の持ち物)に c1 → c2 の柵を立て、c1 の前段が返事を返すまで待つ
  const fz = await ctl('POST', '/v1/reserve', { database: 'fz', role: 'fz', owner: 'c1' });
  strictEqual(fz.status, 201, JSON.stringify(fz.body));
  const ff = await ctl('POST', '/v1/fence', { database: 'fz', from: 'c1', to: 'c2' });
  strictEqual(ff.status, 200, JSON.stringify(ff.body));
  await waitFor('c1 to ack the fz fence', async () => (await ctl('GET', '/v1/tenants/fz')).body.tenant.fence?.drained_at, 5000);
  const confPath = `${rdir}/c1/route-a.json`;
  const orig = readFileSync(confPath, 'utf8');
  writeFileSync(confPath, JSON.stringify({ ...JSON.parse(orig), ping_ms: 300 }));
  let down = false;
  try {
    bash(`c1 front a stop; DLEAM_CI_ROUTE_DIR=${rdir}/c1 c1 front a start`);
    freshSockets();
    await waitFor('c1-a to route shop', async () => (await where(ports.c1a)) === 'c2', 3000);
    bash('do_down');
    down = true;
    // ping_ms × 6 を過ぎるまで待つ(最後に確かめた時刻は DO を止め始めた時刻より前)
    await sleep(6 * 300 + 1500);
    // 柵の行:締め切り(柵の 503 は Retry-After 30)を待たずに、写しの古さの 503(Retry-After 5)
    const r = await q(ports.c1a, { db: 'fz', role: 'fz', pass: 'fz-pass', query: 'select 1' });
    strictEqual(r.status, 503, JSON.stringify(r.body));
    strictEqual(r.headers['retry-after'], '5');
    // 柵の無い行は最後の写しのまま読み書きが通る:shop(c2 の持ち物、c1 から 1 段回す)、legacy(表に無い、c1)
    const tag = `stale-${Date.now()}`;
    for (const [port, db, at] of [[ports.c1a, 'shop', 'c2'], [ports.c1a, 'legacy', 'c1'], [ports.c2a, 'shop', 'c2']]) {
      strictEqual(await where(port, db), at, `${db} read via ${port}`);
      const w = await q(port, { db, query: 'insert into log(n, via) values (1, $1) returning n', params: [`${tag}-${port}`] });
      strictEqual(w.status, 200, `${db} write via ${port}: ${JSON.stringify(w.body)}`);
      strictEqual(psql(at, db, `select count(*) from log where via = '${tag}-${port}'`), '1');
    }
    // まだ止まっている(上の読み書きは古さの後)。503 の理由は柵の行の古さ
    const r2 = await q(ports.c1a, { db: 'fz', role: 'fz', pass: 'fz-pass', query: 'select 1' });
    strictEqual(r2.headers['retry-after'], '5');
    match(r2.body.message, /being moved when the route table copy was last confirmed/);
    bash('do_up');
    down = false;
    await waitFor('c1-a to confirm the table again', async () => (await where(ports.c1a)) === 'c2', 40000);
  } finally {
    if (down) bash('do_up');
    writeFileSync(confPath, orig);
    bash(`c1 front a stop; DLEAM_CI_ROUTE_DIR=${rdir}/c1 c1 front a start`);
    freshSockets();
  }
  // 柵を解いて名を返す(後の段に残さない)
  strictEqual((await ctl('POST', '/v1/unfence', { database: 'fz', fence_id: ff.body.tenant.fence.id })).status, 200);
  const f2 = await ctl('POST', '/v1/fence', { database: 'fz', from: 'c1' });
  await waitFor('c1 to ack the fz release fence', async () => (await ctl('GET', '/v1/tenants/fz')).body.tenant.fence?.drained_at, 5000);
  strictEqual((await ctl('POST', '/v1/release', { database: 'fz', tenant_id: fz.body.tenant.tenant_id, fence_id: f2.body.tenant.fence.id })).status, 200);
});

await step('certificates (R2, P1-7): replacing the mTLS files is seen by new connections without restarting the fronts', async () => {
  const before = frontPids();
  const peerCn = (port, cert) => new Promise((resolve, reject) => {
    const s = tlsMod.connect({ host: '127.0.0.1', port, cert: readFileSync(`${rdir}/tls/${cert}.pem`), key: readFileSync(`${rdir}/tls/${cert}.key`),
      ca: readFileSync(`${rdir}/tls/ca.pem`), checkServerIdentity: () => undefined }, () => {
      const cn = s.getPeerCertificate().subject.CN; s.end(); resolve(cn);
    });
    s.on('error', reject);
  });
  strictEqual(await peerCn(inboundC2, 'c1'), 'dleam-c2');
  // 同じ CA で新しい証明書を出し、file を替える(c2 の受けの口と、c1 の回す側の client の証明書の両方)
  bash(`cd ${rdir}/tls && for c in c1 c2; do
    openssl req -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -subj /CN=dleam-$c-rotated -keyout $c-r.key -out $c-r.csr 2>/dev/null
    openssl x509 -req -in $c-r.csr -CA ca.pem -CAkey ca.key -CAcreateserial -days 2 -extfile $c.ext -out $c-r.pem 2>/dev/null
    cp $c-r.pem $c.pem.tmp && mv $c.pem.tmp $c.pem && cp $c-r.key $c.key.tmp && mv $c.key.tmp $c.key; done`);
  await waitFor('c2-a to present the new certificate', async () => (await peerCn(inboundC2, 'c1')) === 'dleam-c2-rotated', 10000);
  // 回す道(c1 の前段 → c2 の mTLS の口)も新しい証明書どうしで通る
  freshSockets();
  strictEqual(await where(ports.c1a), 'c2');
  strictEqual(await where(ports.c1b), 'c2');
  ok(frontLog('c2', 'a').includes('reloaded the inter-cluster TLS certificate'));
  ok(frontLog('c1', 'a').includes('reloaded the inter-cluster TLS certificate'));
  deepStrictEqual(frontPids(), before);
});

await step('table recreated (P1-3): a new empty Durable Object is refused (another generation), import restores the same generation', async () => {
  const exp = await ctl('GET', '/v1/export');
  strictEqual(exp.status, 200);
  ok(exp.body.tenants.some(t => t.database === 'x9' && t.deleted), 'the export keeps tombstones');
  strictEqual((await ctl('GET', '/v1/export', undefined, 'ci-front-c1')).status, 401);
  // 作り直す:状態を消して起こす(新しい世代、空の表)
  bash(`do_down; rm -rf ${env.DLEAM_ROUTE_DO_STATE} && mkdir -p ${env.DLEAM_ROUTE_DO_STATE}; do_up`);
  const fresh = await ctl('GET', '/v1/table?since=0');
  ok(fresh.body.generation && fresh.body.generation !== exp.body.generation);
  deepStrictEqual(fresh.body.tenants, []);
  // 前段は違う世代の表を受けず、最後の写しで振る(shop は c2 のまま)
  await waitFor('c1-a and c2-a to notice the other generation', async () =>
    frontLog('c1', 'a').includes('another generation') && frontLog('c2', 'a').includes('another generation'), 40000);
  for (const p of Object.values(ports)) strictEqual(await where(p), 'c2');
  // import は空の DO にだけ。版は戻した版 + 1
  let r = await ctl('POST', '/v1/import', exp.body);
  strictEqual(r.status, 200, JSON.stringify(r.body));
  deepStrictEqual([r.body.generation, r.body.version], [exp.body.generation, exp.body.version + 1]);
  r = await ctl('POST', '/v1/import', exp.body);
  deepStrictEqual([r.status, r.body.error.code], [409, 'not_empty']);
  strictEqual((await ctl('GET', '/v1/tenants/shop')).body.tenant.tenant_id, shop.tenant_id);
  // 戻した世代の表の変更は前段に届く:legacy を c2 の持ち物にすると c1 の前段が c2 へ回す
  strictEqual((await ctl('POST', '/v1/reserve', { database: 'legacy', role: 'legacy', owner: 'c2' })).status, 201);
  await waitFor('c1-a to route legacy to c2', async () => (await where(ports.c1a, 'legacy')) === 'c2', 40000);
  for (const p of Object.values(ports)) strictEqual(await where(p), 'c2');
});

done('route');
