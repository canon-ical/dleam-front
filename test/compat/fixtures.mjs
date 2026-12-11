// Neon の `/sql` の見本(test/fixtures/neon/)と、同じ要求を前段に送った応答を突き合わせる。
// 本文は byte の並びまで同じ JSON であること(key の並び・重なった key も含む)、status と header(content-type・CORS・
// Neon-Batch-* の写し)が同じこと。見本ごとの要求は fixtures/neon/README.md の説明から組み直したもの(見本は要求を含めていない)。
// 前段が意図して Neon と違える見本は `differs` に理由を書き、前段が 400 で断ることを確かめる。
//
//   node fixtures.mjs   env: FRONT_URL(既定 http://127.0.0.1:61821/sql)、TENANT_URL
import { readFileSync } from 'node:fs';
import { strictEqual, ok } from 'node:assert/strict';

const here = new URL('../fixtures/neon/', import.meta.url);
const front = process.env.FRONT_URL ?? 'http://127.0.0.1:61821/sql';
const tenant = process.env.TENANT_URL ?? 'postgresql://t_index:index-pass@ep-dleam.example/index_db?sslmode=require';
const base = { 'Neon-Connection-String': tenant, 'Neon-Raw-Text-Output': 'true', 'Neon-Array-Mode': 'true' };
const typesQuery = {
  query: 'select $1::int4 as i, $2::text as t, $3::timestamptz as ts, $4::date as d, $5::bool as b, $6::text as n, '
    + '$7::jsonb as j, $8::numeric as num, $9::int4[] as arr, $10::bytea as by',
  params: ['42', '日本語', '2026-10-12 18:10:06.056675+00', '2026-10-12', 'true', null, '{"a":1}', '1.5', '{1,2}', '\\x0102'],
};
// table_cols の見本の行(Neon の索引 DB の documents の 1 行目)を CI の台にも置く
const shellDoc = 'satellite/yumemism-os/docs/spec/shell.md';

const cases = {
  select1: { body: { query: 'select 1 as one', params: [] } },
  types: { body: typesQuery },
  error: { body: { query: 'select * from no_such_table', params: [] } },
  two_stmt: { body: { query: 'select 1; select 2', params: [] } },
  tx: {
    headers: { 'Neon-Batch-Read-Only': 'true', 'Neon-Batch-Isolation-Level': 'RepeatableRead' },
    body: { queries: [{ query: 'select 1 as a', params: [] }, { query: "select 'x'::text as b", params: [] }] },
  },
  tx_ro_write: {
    headers: { 'Neon-Batch-Read-Only': 'true' },
    body: { queries: [{ query: 'create table dleam_ro_probe (x int)', params: [] }] },
  },
  docs_count: { body: { query: 'select count(*) from docs', params: [] } },
  // --- 追加の 9 つ(2026-10-13)---
  // 表の OID は台ごとに違うので、前段の tableID が正の数であることを見て見本の値に揃える(columnID は比べる)
  table_cols: { body: { query: 'select path from documents limit 1', params: [] }, tableId: true },
  // 認証の失敗は Neon の形(code・severity が空、retryable)に合わせた。文言の role 名だけ CI の role に読み替える
  bad_password: {
    connection: tenant.replace(':index-pass@', ':not-the-password@'),
    body: { query: 'select 1', params: [] },
    expect: text => text.replace("'neondb_owner'", "'t_index'"),
  },
  bad_isolation: {
    headers: { 'Neon-Batch-Isolation-Level': 'Snapshot' },
    body: { queries: [{ query: 'select 1', params: [] }] },
  },
  types_parsed: {
    headers: { 'Neon-Raw-Text-Output': 'false' },
    body: typesQuery,
    differs: 'Neon は型を JSON の数・真偽・object・配列に解く。driver と yumemi は常に Raw-Text: true を送り、'
      + '見本に無い型(int8・float・配列の入れ子・range など)の解き方を推測で組むと黙って違う値になるので、前段は 400 で断る',
  },
  types_noheader: {
    headers: { 'Neon-Raw-Text-Output': null, 'Neon-Array-Mode': null },
    body: { query: 'select $1::int4 as i, $2::bool as b, $3::text as n, $4::jsonb as j', params: ['42', 'true', null, '{"a":1}'] },
    differs: 'header が無いときの Neon の既定は「型を解く・object の行」。types_parsed と同じ理由で 400',
  },
  object_rows: { headers: { 'Neon-Array-Mode': 'false' }, body: { query: 'select 1 as one, 2 as one', params: [] } },
  tx_no_rows: {
    body: { queries: [{ query: 'create temp table t(x int)', params: [] }, { query: 'select 1', params: [] }] },
  },
  tx_deferrable: {
    headers: { 'Neon-Batch-Deferrable': 'true', 'Neon-Batch-Read-Only': 'true', 'Neon-Batch-Isolation-Level': 'Serializable' },
    body: { queries: [{ query: 'select 1', params: [] }] },
  },
  empty_query: { body: { query: '', params: [] } },
};

// 見本の header のうち、前段も同じ値で返すもの(neon-request-id・date・content-length は除く)
const compared = ['content-type', 'access-control-allow-origin', 'neon-batch-read-only', 'neon-batch-isolation-level',
  'neon-batch-deferrable'];

function sample(name) {
  const [status, ...lines] = readFileSync(new URL(`${name}.headers`, here), 'utf8').trim().split(/\r?\n/);
  const headers = Object.fromEntries(lines.map(l => l.split(/:\s*/, 2)).map(([k, v]) => [k.toLowerCase(), v]));
  return { status: Number(status.split(' ')[1]), headers, body: readFileSync(new URL(`${name}.json`, here), 'utf8').trim() };
}

async function post(c) {
  const headers = { ...base, ...(c.connection ? { 'Neon-Connection-String': c.connection } : {}), ...c.headers };
  for (const [k, v] of Object.entries(headers)) if (v === null) delete headers[k];
  const res = await fetch(front, { method: 'POST', headers, body: JSON.stringify(c.body) });
  return { res, text: await res.text() };
}

// table_cols の行を置く(前段を通して、テナントとして)
{
  const { res, text } = await post({ body: {
    query: 'insert into documents (path, title, body) values ($1, $2, $3) on conflict (path) do nothing',
    params: [shellDoc, 'shell', 'ci'] } });
  strictEqual(res.status, 200, text);
}

let failed = 0, differs = 0;
for (const [name, c] of Object.entries(cases)) {
  const want = sample(name);
  const { res, text } = await post(c);
  try {
    if (c.differs) {
      strictEqual(want.status, 200, 'the sample is a success');
      strictEqual(res.status, 400, 'front refuses');
      const body = JSON.parse(text);
      strictEqual(body.code, '');
      ok(/raw text output only/.test(body.message), body.message);
      differs++;
      console.log(`diff ${name} (Neon ${want.status}, front ${res.status}: ${body.message}) ── ${c.differs}`);
      continue;
    }
    strictEqual(res.status, want.status, 'status');
    for (const h of compared) strictEqual(res.headers.get(h), want.headers[h] ?? null, `header ${h}`);
    let expected = c.expect ? c.expect(want.body) : want.body;
    let got = text;
    // エラーの `line` は Postgres のソースの行番号で、Neon は手を入れた Postgres なので行がずれる(two_stmt は
    // postgres.c 1475 と 1473、tx_ro_write は utility.c 412 と 407)。前段は server の値をそのまま渡すので、数字の
    // 文字列であることだけを見て見本の値に揃える
    const line = /"line":"(\d+)"/.exec(expected);
    if (line) {
      ok(/"line":"\d+"/.test(got), `line is a number string: ${got}`);
      got = got.replace(/"line":"\d+"/, `"line":"${line[1]}"`);
    }
    if (c.tableId) {
      const want = /"tableID":(\d+)/.exec(expected)[1];
      const id = /"tableID":(\d+)/.exec(got)?.[1];
      ok(Number(id) > 0, `tableID is a table oid: ${id}`);
      got = got.replace(`"tableID":${id}`, `"tableID":${want}`);
    }
    // byte の並びで比べる(JSON.parse は重なった key を 1 つに潰すので、object_rows はこれでしか比べられない)
    strictEqual(got, expected, 'body');
    console.log(`ok   ${name} (${res.status}, ${Buffer.byteLength(text)} bytes; sample ${Buffer.byteLength(want.body)} bytes)`);
  } catch (e) {
    failed++;
    console.log(`FAIL ${name}: ${e.message}\n  got:  ${text}\n  want: ${want.body}`);
  }
}
const total = Object.keys(cases).length;
if (failed) { console.log(`${failed} of ${total} samples differ`); process.exit(1); }
console.log(`all ${total} samples checked: ${total - differs} match, ${differs} differ on purpose`);
