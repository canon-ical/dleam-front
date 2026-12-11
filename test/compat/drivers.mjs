// 本物の `@neondatabase/serverless` を `fetchEndpoint` で前段に向け、現物の Worker と yumemi が流す文を通す。
//
//   node drivers.mjs <1.1.0|1.0.2>   env: FRONT_URL(既定 http://127.0.0.1:61821/sql)、TENANT_URL、WORK_DIR
//
// - harness-poc(索引の書き込み):`indexDocument` の非対話の transaction と `removeDocument`(harness `worker/src/index.ts`)
// - ymos-dispatch:`handlers/kb.ts` の cosine の上位 N、`audit.ts` の INSERT・一意の衝突・SELECT・UPDATE
// - yumemi 0.12.2 の `driver.mjs`:query(読み・書き)と transaction、date が文字列のまま、SQLSTATE の失敗
import { cpSync, mkdirSync, rmSync, symlinkSync } from 'node:fs';
import { strictEqual, deepStrictEqual, ok, rejects } from 'node:assert/strict';
import { fileURLToPath } from 'node:url';

const version = process.argv[2];
if (!['1.1.0', '1.0.2'].includes(version)) throw new Error('usage: node drivers.mjs <1.1.0|1.0.2>');
const front = process.env.FRONT_URL ?? 'http://127.0.0.1:61821/sql';
const tenant = process.env.TENANT_URL ?? 'postgresql://t_index:index-pass@ep-dleam.example/index_db?sslmode=require';

const driver = await import(`neon-${version}`);
const { neon, neonConfig, NeonDbError } = driver;
neonConfig.fetchEndpoint = () => front;
const sql = neon(tenant);

let failed = 0;
async function check(name, run) {
  try {
    await run();
    console.log(`ok   [${version}] ${name}`);
  } catch (e) {
    failed++;
    console.log(`FAIL [${version}] ${name}: ${e.stack ?? e}`);
  }
}

await check('tagged template select', async () => {
  deepStrictEqual(await sql`select 1 as one`, [{ one: 1 }]);
});

await check('types with the driver parsers (fullResults)', async () => {
  const r = await sql.query(
    'select $1::int4 as i, $2::text as t, $3::timestamptz as ts, $4::bool as b, $5::text as n, $6::jsonb as j, '
      + '$7::numeric as num, $8::int4[] as arr, $9::bytea as by, $10::int8 as big',
    [42, '日本語', new Date('2026-10-12T18:10:06.056Z'), true, null, { a: 1 }, '1.5', [1, 2], Buffer.from([1, 2]), 9007199254740993n],
    { fullResults: true },
  );
  strictEqual(r.command, 'SELECT');
  strictEqual(r.rowCount, 1);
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

await check('postgres error keeps the SQLSTATE fields', async () => {
  await rejects(sql`select * from no_such_table`, e => {
    ok(e instanceof NeonDbError);
    strictEqual(e.code, '42P01');
    strictEqual(e.position, '15');
    strictEqual(e.severity, 'ERROR');
    strictEqual(e.routine, 'parserOpenTable');
    strictEqual(e.message, 'relation "no_such_table" does not exist');
    return true;
  });
});

// --- harness-poc:indexDocument / removeDocument(文は harness `worker/src/index.ts` のまま) ---
const vector = seed => Array.from({ length: 1024 }, (_, i) => Math.sin(seed * 31 + i) / 32);
const storedPath = `yumemism/dleam/ci-${version}.md`;
const chunks = [0, 1, 2].map(i => ({ chunkIx: i, sectionNo: i, heading: `節 ${i}`, sectionId: i === 1 ? 'pricing' : null, content: `本文 ${i} ${'x'.repeat(200)}` }));
const vectors = chunks.map((_, i) => vector(i + 1));

async function indexDocument() {
  const title = 'Dleam CI';
  const body = '# Dleam CI\n\n## 節 0\n本文';
  const documentWarnings = ['dup-section-id=pricing'];
  const frontmatter = { sessionId: '2026-10-13_01', dateStart: '2026-10-13', dateEnd: null, officers: ['役員'], drafters: ['鷹野'], mode: 'sync', repo: 'dleam', topics: ['前段'], state: '決着', format: 'md', extra: { k: 'v' }, warnings: [] };
  const decisions = [{ decisionIx: 0, chunkIx: 1, sectionNo: 1, heading: '節 1', domain: '技術', arbiter: '役員', decidedOn: '2026-10-13', proposer: '鷹野', reflected: ['SPEC'], revokedOn: null, note: null, raw: '- 決定:…', warnings: [] }];
  const chunkPayload = JSON.stringify(chunks.map((chunk, index) => ({
    chunk_ix: chunk.chunkIx, section_no: chunk.sectionNo, heading: chunk.heading, section_id: chunk.sectionId,
    content: chunk.content, embedding: `[${vectors[index].join(',')}]`,
  })));
  const decisionPayload = JSON.stringify(decisions.map(decision => ({
    decision_ix: decision.decisionIx, chunk_ix: decision.chunkIx, section_no: decision.sectionNo, heading: decision.heading,
    domain: decision.domain, arbiter: decision.arbiter, decided_on: decision.decidedOn, proposer: decision.proposer,
    reflected: decision.reflected, revoked_on: decision.revokedOn, note: decision.note, raw: decision.raw, warnings: decision.warnings,
  })));
  await sql.transaction([
    sql`
      INSERT INTO documents (path, title, body, warnings)
      VALUES (${storedPath}, ${title}, ${body},
        ARRAY(SELECT jsonb_array_elements_text(${JSON.stringify(documentWarnings)}::jsonb)))
      ON CONFLICT (path) DO UPDATE
      SET title = EXCLUDED.title, body = EXCLUDED.body,
        warnings = EXCLUDED.warnings, updated_at = now()
    `,
    sql`DELETE FROM doc_chunks WHERE path = ${storedPath}`,
    sql`
      INSERT INTO doc_chunks (path, chunk_ix, section_no, heading, section_id, content, embedding)
      SELECT ${storedPath}, chunk.chunk_ix, chunk.section_no, chunk.heading, chunk.section_id,
        chunk.content, chunk.embedding::vector
      FROM jsonb_to_recordset(${chunkPayload}::jsonb)
        AS chunk(chunk_ix int, section_no int, heading text, section_id text,
          content text, embedding text)
    `,
    sql`DELETE FROM doc_frontmatter WHERE path = ${storedPath}`,
    sql`
          INSERT INTO doc_frontmatter
            (path, session_id, date_start, date_end, officers, drafters, mode, repo,
             topics, state, format, extra, warnings)
          VALUES
            (${storedPath}, ${frontmatter.sessionId}, ${frontmatter.dateStart},
             ${frontmatter.dateEnd},
             ARRAY(SELECT jsonb_array_elements_text(${JSON.stringify(frontmatter.officers)}::jsonb)),
             ARRAY(SELECT jsonb_array_elements_text(${JSON.stringify(frontmatter.drafters)}::jsonb)),
             ${frontmatter.mode}, ${frontmatter.repo},
             ARRAY(SELECT jsonb_array_elements_text(${JSON.stringify(frontmatter.topics)}::jsonb)),
             ${frontmatter.state}, ${frontmatter.format},
             ${JSON.stringify(frontmatter.extra)}::jsonb,
             ARRAY(SELECT jsonb_array_elements_text(${JSON.stringify(frontmatter.warnings)}::jsonb)))
        `,
    sql`DELETE FROM doc_decisions WHERE path = ${storedPath}`,
    sql`
          INSERT INTO doc_decisions
            (path, decision_ix, chunk_ix, section_no, heading, domain, arbiter, decided_on,
             proposer, reflected, revoked_on, note, raw, warnings)
          SELECT ${storedPath}, decision.decision_ix, decision.chunk_ix, decision.section_no,
            decision.heading, decision.domain, decision.arbiter, decision.decided_on,
            decision.proposer,
            ARRAY(SELECT jsonb_array_elements_text(decision.reflected)),
            decision.revoked_on, decision.note, decision.raw,
            ARRAY(SELECT jsonb_array_elements_text(decision.warnings))
          FROM jsonb_to_recordset(${decisionPayload}::jsonb) AS decision(
            decision_ix int, chunk_ix int, section_no int, heading text, domain text, arbiter text,
            decided_on date, proposer text, reflected jsonb, revoked_on date,
            note text, raw text, warnings jsonb
          )
        `,
  ]);
}

await check('harness-poc indexDocument transaction (twice: insert, then ON CONFLICT update)', async () => {
  await indexDocument();
  await indexDocument();
  const [counts] = await sql`
    select (select count(*) from doc_chunks where path = ${storedPath})::int as chunks,
           (select count(*) from doc_frontmatter where path = ${storedPath})::int as fm,
           (select count(*) from doc_decisions where path = ${storedPath})::int as decisions,
           (select warnings from documents where path = ${storedPath}) as warnings,
           (select officers from doc_frontmatter where path = ${storedPath}) as officers,
           (select decided_on from doc_decisions where path = ${storedPath}) as decided_on`;
  strictEqual(counts.chunks, 3);
  strictEqual(counts.fm, 1);
  strictEqual(counts.decisions, 1);
  deepStrictEqual(counts.warnings, ['dup-section-id=pricing']);
  deepStrictEqual(counts.officers, ['役員']);
  ok(counts.decided_on instanceof Date);
});

// --- ymos-dispatch:kb search(文は yumemism-os `worker/src/handlers/kb.ts` のまま) ---
await check('dispatch kb search (cosine top N over vector(1024))', async () => {
  const vectorLiteral = `[${vectors[1].join(',')}]`;
  const topN = 2;
  const rows = await sql`
      SELECT
        round((1 - (c.embedding <=> ${vectorLiteral}::vector))::numeric, 3)::float8 AS score,
        c.path,
        d.title,
        c.heading,
        left(regexp_replace(c.content, E'[\\r\\n]+', ' ', 'g'), 120) AS excerpt
      FROM public.doc_chunks AS c
      JOIN public.documents AS d ON d.path = c.path
      ORDER BY c.embedding <=> ${vectorLiteral}::vector
      LIMIT ${topN}
    `;
  strictEqual(rows.length, 2);
  strictEqual(rows[0].score, 1);
  strictEqual(rows[0].heading, '節 1');
  strictEqual(typeof rows[1].score, 'number');
  strictEqual(rows[0].excerpt.length, 120);
});

// --- ymos-dispatch:audit(文は yumemism-os `worker/src/audit.ts` のまま) ---
await check('dispatch audit: insert, unique violation, select, update, finish', async () => {
  const intent = { actor: 'ci@yumemism.dev', via: 'oauth', role: 'ci', op: 'secret.lease', target: 'DLEAM', detail: { n: 1 } };
  const dedupeKey = `ci-${version}-${Date.now()}`;
  const insert = () => sql`
      INSERT INTO ymos.audit_log (actor, via, role, op, target, detail, dedupe_key)
      VALUES (
        ${intent.actor},
        ${intent.via},
        ${intent.role},
        ${intent.op},
        ${intent.target},
        ${intent.detail ? JSON.stringify(intent.detail) : null}::jsonb,
        ${dedupeKey ?? null}
      )
      RETURNING id
      `;
  const [first] = await insert();
  ok(/^\d+$/.test(first.id), 'bigserial comes back as a string');
  await rejects(insert(), e => e.code === '23505' && e.constraint === 'audit_log_dedupe_key_idx');
  const [found] = await sql`
        SELECT id
        FROM ymos.audit_log
        WHERE dedupe_key = ${dedupeKey}
      `;
  strictEqual(found.id, first.id);
  await sql`
        UPDATE ymos.audit_log
        SET detail = COALESCE(detail, '{}'::jsonb) || '{"resend":true}'::jsonb
        WHERE id = ${found.id}
      `;
  const serializedDetail = JSON.stringify({ done: true });
  const finished = await sql.query(`
    UPDATE ymos.audit_log
    SET finished_at = now(),
        ok = $1,
        detail = CASE
          WHEN detail ->> 'resend' = 'true'
            THEN COALESCE($2::jsonb, '{}'::jsonb) || '{"resend":true}'::jsonb
          ELSE $2::jsonb
        END
    WHERE id = $3`, [true, serializedDetail, found.id], { fullResults: true });
  strictEqual(finished.command, 'UPDATE');
  strictEqual(finished.rowCount, 1);
  const [row] = await sql`select ok, detail from ymos.audit_log where id = ${found.id}`;
  deepStrictEqual(row, { ok: true, detail: { done: true, resend: true } });
});

await check('harness-poc removeDocument cascades', async () => {
  await sql`DELETE FROM documents WHERE path = ${storedPath}`;
  const [{ n }] = await sql`select count(*)::int as n from doc_chunks where path = ${storedPath}`;
  strictEqual(n, 0);
});

await check('transaction options: read-only + serializable, and a write in a read-only transaction', async () => {
  const [a, b] = await sql.transaction([sql`select 1 as a`, sql`select current_setting('transaction_isolation') as iso`],
    { isolationLevel: 'Serializable', readOnly: true, deferrable: true });
  deepStrictEqual(a, [{ a: 1 }]);
  deepStrictEqual(b, [{ iso: 'serializable' }]);
  await rejects(sql.transaction([sql`insert into ymos.audit_log (via, op) values ('x', 'y')`], { readOnly: true }),
    e => e.code === '25006');
});

await check('session does not carry over between requests (DISCARD ALL)', async () => {
  const [[set], [inside]] = await sql.transaction([sql`select set_config('statement_timeout', '1234', false) as v`, sql`select current_setting('statement_timeout') as v`]);
  strictEqual(inside.v, '1234ms');
  const [after] = await sql`select current_setting('statement_timeout') as v`;
  strictEqual(after.v, '10s');
  void set;
});

// --- プール:接続を要求ごとに張らない、照合していない password では借りられない、同時実行の枠 ---
const raw = (query, connection = tenant) => fetch(front, {
  method: 'POST',
  headers: { 'Neon-Connection-String': connection, 'Neon-Raw-Text-Output': 'true', 'Neon-Array-Mode': 'true' },
  body: JSON.stringify({ query, params: [] }),
}).then(async r => ({ status: r.status, retryAfter: r.headers.get('retry-after'), body: await r.json() }));

await check('pool: consecutive requests reuse one backend (no SCRAM per request)', async () => {
  const pids = [];
  for (let i = 0; i < 11; i++) pids.push((await sql`select pg_backend_pid() as pid`)[0].pid);
  strictEqual(new Set(pids).size, 1, `backends: ${[...new Set(pids)]}`);
});

await check('pool: a wrong password is refused even while the tenant has a warm connection', async () => {
  const wrong = tenant.replace(':index-pass@', ':not-the-password@');
  const r = await raw('select 1', wrong);
  strictEqual(r.status, 400);
  // Neon の形(見本 bad_password):code も severity も空、retryable、文言は単引用
  strictEqual(r.body.code, '');
  strictEqual(r.body.severity, '');
  strictEqual(r.body['neon:retryable'], true);
  strictEqual(r.body.message, "password authentication failed for user 't_index'");
  strictEqual((await raw('select 1')).status, 200);
});

await check('a NUL or control character in the database or role is refused (no extra startup fields)', async () => {
  for (const connection of [tenant.replace('/index_db', '/index_db%00a.b%001'), tenant.replace('t_index:', 't_index%00x:'),
    tenant.replace('/index_db', '/index_db%0A')]) {
    const r = await raw('select 1', connection);
    strictEqual(r.status, 400, JSON.stringify(r.body));
    ok(/control characters/.test(r.body.message), r.body.message);
  }
});

if (version === '1.1.0') {
  // テナントごとの同時実行(設定 limits.concurrency、既定は front/src/dleam/config.gleam の default_concurrency = 2)
  const slots = Number(process.env.DLEAM_CI_CONCURRENCY ?? 2);
  await check(`pool: ${slots} executions per tenant; the next one waits 2 s, then 503`, async () => {
    const slow = Promise.all(Array.from({ length: slots }, () => raw('select pg_sleep(3)')));
    await new Promise(r => setTimeout(r, 200));
    const start = performance.now();
    const second = await raw('select 1');
    const waited = performance.now() - start;
    strictEqual(second.status, 503, JSON.stringify(second.body));
    strictEqual(second.retryAfter, '60');
    ok(waited >= 1900 && waited < 3000, `${Math.round(waited)} ms`);
    for (const r of await slow) strictEqual(r.status, 200);
  });

  await check('statement_timeout (10 s) fires before the deadline (11 s): 400 57014 from Postgres', async () => {
    const r = await raw('select pg_sleep(12)');
    strictEqual(r.status, 400);
    strictEqual(r.body.code, '57014');
    strictEqual(r.body.message, 'canceling statement due to statement timeout');
  });
}

// --- yumemi 0.12.2 の driver.mjs ---
const ciDir = process.env.DLEAM_CI_DIR ?? fileURLToPath(new URL('../../.ci/', import.meta.url));
const work = process.env.WORK_DIR ?? `${ciDir}/compat-yumemi-${version}`;
rmSync(work, { recursive: true, force: true });
mkdirSync(`${work}/node_modules/@neondatabase`, { recursive: true });
cpSync(new URL('./yumemi/', import.meta.url), work, { recursive: true });
symlinkSync(fileURLToPath(new URL(`./node_modules/neon-${version}`, import.meta.url)), `${work}/node_modules/@neondatabase/serverless`);
const { database } = await import(`${work}/driver.mjs`);
const observed = [];
const db = database({ DATABASE_URL: tenant }, o => observed.push(o));

await check('yumemi driver.mjs query (read): date stays a string', async () => {
  const rows = await db.query('select $1::date as d, $2::int4 as n', ['2026-10-12', '7'], 'ci.read');
  deepStrictEqual(rows, [{ d: '2026-10-12', n: 7 }]);
});

await check('yumemi driver.mjs query (write) and transaction', async () => {
  const [row] = await db.query("insert into ymos.audit_log (via, op, target) values ($1, $2, $3) returning id", ['oauth', 'yumemi.ci', version], 'ci.write');
  ok(/^\d+$/.test(row.id));
  const [inserted, counted] = await db.transaction([
    { sql: 'insert into ymos.audit_log (via, op, target) values ($1, $2, $3) returning id', params: ['oauth', 'yumemi.ci', version], key: 'ci.tx.insert' },
    { sql: 'select count(*)::int as n from ymos.audit_log where op = $1 and target = $2', params: ['yumemi.ci', version], key: 'ci.tx.count' },
  ]);
  strictEqual(inserted.length, 1);
  ok(counted[0].n >= 2);
  ok(observed.some(o => o.kind === 'transaction' && o.statements === 2));
});

await check('COPY is refused with 400 0A000 and the tenant keeps working', async () => {
  const r = await raw('copy docs from stdin');
  strictEqual(r.status, 400);
  strictEqual(r.body.code, '0A000');
  strictEqual((await raw('select 1')).status, 200);
});

await check('yumemi driver.mjs: a wrong password reads as Neon does (no SQLSTATE → connector neon, 503)', async () => {
  const wrongDb = database({ DATABASE_URL: tenant.replace(':index-pass@', ':not-the-password@') });
  await rejects(wrongDb.query('select 1', [], 'ci.wrong'), e => e.code === '' && e.connector === 'neon' && e.status === 503);
});

await check('yumemi driver.mjs: SQLSTATE failures pass through without connector', async () => {
  await rejects(db.query('select * from no_such_table', [], 'ci.err'), e => e.code === '42P01' && e.connector === undefined);
  await rejects(db.transaction([{ sql: 'select 1/0', params: [] }]), e => e.code === '22012' && e.connector === undefined);
});

if (failed) { console.log(`[${version}] ${failed} checks failed`); process.exit(1); }
console.log(`[${version}] all checks passed`);
