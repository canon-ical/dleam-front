// 重いテナントと軽いテナントを同時に流す台本(CI の台で)。
//
//   node load.mjs seed [--rows 18833]           テナント kb(全社検索の形)と light を払い出して材料を入れる
//   node load.mjs run --label L --duration 15 [--light-rate 40] [--light-tenant light|kb]
//                     [--heavy search|spin|none] [--heavy-clients 4] [--heavy-rate 0] [--out file.json]
//
// 材料(庵野の実測 `tech _drafts/dleam/measure/results.md` の形):
//   kb     … 索引 DB の形(documents 1,847 本 / doc_chunks に埋め込み vector(1024) を --rows 本)。
//            全社検索 `kb.search` の文は measure/cases.mjs の KB_SEARCH そのまま(距離を 2 回、excerpt の regexp_replace を全行で計算)。
//            庵野の母艦で CPU 0.185 秒(Lightsail 換算 0.56 秒)、要求 25KB、応答 3〜8KB
//   light  … 軽い読み(主キーの 1 行 + 小さな集計)。庵野の表の「読み」「session の照合」「集計」の桁(手元 0.05〜3 ms)
// 重い側:
//   search … 全社検索を closed loop で --heavy-clients 本、または --heavy-rate 本/秒(open loop)で流す
//   spin   … 暴走(CPU を食い続ける文)。statement_timeout で落ちるまで 1 本が 1 コアを使い切る
// 軽い側は --light-rate 本/秒の open loop(--light-tenant kb なら重い側と同じテナント)。
// 出力:軽い側の遅延(p50 / p90 / p99 / max)と status の内訳、重い側の status の内訳(200 / 400 の種類 / 503)、前段が記録した CPU。
import { execFileSync } from 'node:child_process';
import { writeFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';

const cluster = process.env.CLUSTER ?? fileURLToPath(new URL('../ci/cluster.sh', import.meta.url));
const portA = Number(process.env.FRONT_A ?? 61821);
const run = (env, ...args) => execFileSync(cluster, args, { encoding: 'utf8', env: { ...process.env, ...env }, maxBuffer: 1 << 28 }).trim();
const sql = (db, text) => run({ DB: db }, 'sql', 'a', text);
const sleep = ms => new Promise(r => setTimeout(r, ms));
const conn = name => `postgresql://${name}:${name}-pass@ep-dleam.example/${name}`;

const KB_SEARCH = `
      SELECT
        round((1 - (c.embedding <=> $1::vector))::numeric, 3)::float8 AS score,
        c.path,
        d.title,
        c.heading,
        left(regexp_replace(c.content, E'[\\r\\n]+', ' ', 'g'), 120) AS excerpt
      FROM public.doc_chunks AS c
      JOIN public.documents AS d ON d.path = c.path
      ORDER BY c.embedding <=> $2::vector
      LIMIT $3`;
// 暴走:パイプラインのまま CPU を食う(関数の結果を表にしないので temp file に出ない)
const SPIN = 'select sum(x) from (select generate_series(1, 2000000000::bigint) x) s';
// 軽い読み:主キーの 1 行(約 0.1 ms)と、小さな集計(数 ms)
const LIGHT_READ = 'select id, label, n from pages where id = $1';
const LIGHT_AGG = 'select bucket, count(*), sum(n) from pages group by bucket order by bucket';

function args(argv) {
  const out = { _: [] };
  for (let i = 0; i < argv.length; i++) {
    if (argv[i].startsWith('--')) { out[argv[i].slice(2)] = argv[i + 1]; i++; } else out._.push(argv[i]);
  }
  return out;
}

function seed(rows) {
  for (const name of ['kb', 'light']) {
    sql('postgres', `drop database if exists ${name}`);
    sql('postgres', `drop role if exists ${name}`);
    sql('postgres', `create role ${name} login password '${name}-pass'`);
    sql('postgres', `create database ${name} owner ${name}`);
    sql('postgres', `alter role ${name} set temp_file_limit = '256MB'`);
  }
  sql('kb', 'create extension if not exists vector');
  const schema = fileURLToPath(new URL('../ci/index_schema.sql', import.meta.url));
  execFileSync('psql', ['-X', '-q', '-v', 'ON_ERROR_STOP=1', '-h', run({}, 'sock'), '-p', String(process.env.DLEAM_PORT_A ?? 61811),
    '-U', 'kb', '-d', 'kb', '-f', schema], { env: { ...process.env, PGPASSWORD: 'kb-pass' }, stdio: 'ignore' });
  const docs = 1847;
  const per = Math.ceil(rows / docs);
  sql('kb', `insert into documents (path, title, body) select 'doc/' || g, 'Title ' || g, repeat('body ', 40) from generate_series(1, ${docs}) g`);
  // 埋め込み:1024 次元の乱数(中身は問わない。読む量と距離の計算が同じ)。本文は 1 本 約 800 文字
  sql('kb', `insert into doc_chunks (path, chunk_ix, section_no, heading, content, embedding)
    select 'doc/' || d, c, c, 'Heading ' || c, repeat(md5((d * 1000 + c)::text), 25),
           (select array_agg(random()::real) from generate_series(1, 1024 + (d * 0) + (c * 0)))::vector
    from generate_series(1, ${docs}) d, generate_series(1, ${per}) c
    limit ${rows}`);
  for (const name of ['kb', 'light']) {
    sql(name, 'create table if not exists pages (id int primary key, label text not null, bucket int not null, n int not null)');
    sql(name, "insert into pages select g, 'page ' || g, g % 50, (g * 7919) % 1000 from generate_series(1, 5000) g on conflict do nothing");
    sql(name, 'grant select on pages to ' + name);
    sql(name, 'analyze');
  }
  console.log(`seeded: kb.doc_chunks = ${sql('kb', 'select count(*) from doc_chunks')} rows, pages 5000 rows x 2`);
}

async function post(tenant, payload) {
  const start = performance.now();
  try {
    const res = await fetch(`http://127.0.0.1:${portA}/sql`, {
      method: 'POST',
      headers: { 'Neon-Connection-String': conn(tenant), 'Neon-Raw-Text-Output': 'true', 'Neon-Array-Mode': 'true' },
      body: JSON.stringify(payload),
    });
    const body = await res.text();
    let code = '';
    if (res.status !== 200) { try { code = JSON.parse(body).code ?? ''; } catch { code = ''; } }
    return { status: res.status, code, id: res.headers.get('dleam-request-id'), ms: performance.now() - start };
  } catch (e) {
    return { status: 0, code: String(e.cause?.code ?? e.message), ms: performance.now() - start };
  }
}

const pct = (sorted, p) => sorted.length ? sorted[Math.min(sorted.length - 1, Math.floor(p * sorted.length))] : null;
function summarize(rs) {
  const ms = rs.map(r => r.ms).sort((a, b) => a - b);
  const by = {};
  for (const r of rs) { const k = r.status === 200 ? '200' : `${r.status}${r.code ? '/' + r.code : ''}`; by[k] = (by[k] ?? 0) + 1; }
  const round = x => x === null ? null : Math.round(x * 100) / 100;
  return { n: rs.length, status: by, p50: round(pct(ms, 0.5)), p90: round(pct(ms, 0.9)), p99: round(pct(ms, 0.99)), max: round(ms.at(-1) ?? null),
           mean: round(ms.reduce((a, b) => a + b, 0) / (ms.length || 1)) };
}

async function load(opt) {
  const duration = Number(opt.duration ?? 15) * 1000;
  const lightRate = Number(opt['light-rate'] ?? 40);
  const lightTenant = opt['light-tenant'] ?? 'light';
  const heavy = opt.heavy ?? 'none';
  const clients = Number(opt['heavy-clients'] ?? 4);
  const heavyRate = Number(opt['heavy-rate'] ?? 0);
  const [{ v }] = [{ v: sql('kb', "select embedding::text from doc_chunks order by path, chunk_ix offset 9000 limit 1") }];
  const heavyPayload = heavy === 'search' ? { query: KB_SEARCH, params: [v, v, '5'] } : { query: SPIN, params: [] };

  // 温める(接続・キャッシュ)
  await post(lightTenant, { query: LIGHT_READ, params: ['1'] });
  if (heavy === 'search') { await post('kb', heavyPayload); await post('kb', heavyPayload); }
  const since = sql('dleam_meter', 'select now()');

  const lightRs = [], heavyRs = [];
  const t0 = performance.now();
  const end = t0 + duration;
  const pending = new Set();
  const track = p => { pending.add(p); p.finally(() => pending.delete(p)); return p; };

  // 軽い側:open loop(一定間隔)。読み 3 : 集計 1
  const gap = 1000 / lightRate;
  let i = 0;
  const lightLoop = (async () => {
    for (let next = t0; next < end; next += gap, i++) {
      const wait = next - performance.now();
      if (wait > 0) await sleep(wait);
      const payload = i % 4 === 3 ? { query: LIGHT_AGG, params: [] } : { query: LIGHT_READ, params: [String(1 + (i * 37) % 5000)] };
      track(post(lightTenant, payload).then(r => lightRs.push(r)));
    }
  })();

  // 重い側
  const heavyTenant = heavy === 'search' ? 'kb' : 'kb';
  const heavyLoops = [];
  if (heavy !== 'none' && heavyRate > 0) {
    heavyLoops.push((async () => {
      const g = 1000 / heavyRate;
      for (let next = t0; next < end; next += g) {
        const wait = next - performance.now();
        if (wait > 0) await sleep(wait);
        track(post(heavyTenant, heavyPayload).then(r => heavyRs.push(r)));
      }
    })());
  } else if (heavy !== 'none') {
    for (let c = 0; c < clients; c++) {
      heavyLoops.push((async () => {
        while (performance.now() < end) heavyRs.push(await post(heavyTenant, heavyPayload));
      })());
    }
  }
  await Promise.all([lightLoop, ...heavyLoops]);
  await Promise.all(pending);
  await sleep(800);   // 記録の書き込みを待つ

  // 前段が記録した CPU(要求ごとの backend の CPU 時間)
  const cpu = sql('dleam_meter', `select coalesce(json_agg(r), '[]') from (
      select database, result, coalesce(limit_hit, '') as limit_hit, count(*) as n,
             round((percentile_cont(0.5) within group (order by backend_cpu_ns) / 1e6)::numeric, 3) as cpu_ms_p50,
             round((max(backend_cpu_ns) / 1e6)::numeric, 3) as cpu_ms_max,
             round((percentile_cont(0.5) within group (order by queue_us) / 1e3)::numeric, 3) as queue_ms_p50,
             round((max(queue_us) / 1e3)::numeric, 3) as queue_ms_max
      from meter.request where at >= '${since}' and database is not null group by 1, 2, 3 order by 1, 2, 3) r`);
  const result = {
    label: opt.label ?? '', duration_s: duration / 1000, light_rate: lightRate, light_tenant: lightTenant, heavy, heavy_clients: clients,
    heavy_rate: heavyRate, front_limits: process.env.DLEAM_CI_LIMITS ?? '{}', cpus: process.env.DLEAM_CI_CPUS ?? '',
    light: summarize(lightRs), heavy_result: heavy === 'none' ? null : summarize(heavyRs), meter: JSON.parse(cpu),
  };
  if (opt.out) writeFileSync(opt.out, JSON.stringify(result, null, 1));
  console.log(JSON.stringify(result));
}

const opt = args(process.argv.slice(2));
const cmd = opt._[0];
if (cmd === 'seed') seed(Number(opt.rows ?? 18833));
else if (cmd === 'run') await load(opt);
else { console.error('usage: load.mjs seed|run'); process.exit(2); }
