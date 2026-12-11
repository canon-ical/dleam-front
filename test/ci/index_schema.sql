-- 索引 DB(harness-poc の書き込み・ymos-dispatch の検索と監査)の CI 用の表。
-- 正の DDL は Neon の索引 DB にある。ここは現物の文(harness `worker/src/index.ts`・`worker/SPEC.md` の DDL 節、
-- yumemism-os `worker/schema.sql`、`handlers/kb.ts`・`audit.ts`)が通る形に組んだもの。
-- vector の拡張は superuser が先に入れる(払い出しのときに基盤が入れる、設計 v2)。テナントの role で流す。

CREATE TABLE documents (
  path       text PRIMARY KEY,
  title      text NOT NULL,
  body       text NOT NULL,
  warnings   text[] NOT NULL DEFAULT '{}',
  updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE doc_chunks (
  path       text NOT NULL REFERENCES documents(path) ON DELETE CASCADE,
  chunk_ix   int  NOT NULL,
  section_no int  NOT NULL,
  heading    text NOT NULL,
  section_id text,
  content    text NOT NULL,
  embedding  vector(1024) NOT NULL,
  PRIMARY KEY (path, chunk_ix)
);

CREATE TABLE doc_frontmatter (
  path       text PRIMARY KEY REFERENCES documents(path) ON DELETE CASCADE,
  session_id text,
  date_start date,
  date_end   date,
  officers   text[],
  drafters   text[],
  mode       text,
  repo       text,
  topics     text[],
  state      text,
  format     text,
  extra      jsonb  NOT NULL DEFAULT '{}'::jsonb,
  warnings   text[] NOT NULL DEFAULT '{}'
);

CREATE TABLE doc_decisions (
  path        text NOT NULL REFERENCES documents(path) ON DELETE CASCADE,
  decision_ix int  NOT NULL,
  chunk_ix    int,
  section_no  int,
  heading     text,
  domain      text,
  arbiter     text,
  decided_on  date,
  proposer    text,
  reflected   text[],
  revoked_on  date,
  note        text,
  raw         text   NOT NULL,
  warnings    text[] NOT NULL DEFAULT '{}',
  PRIMARY KEY (path, decision_ix)
);

CREATE SCHEMA ymos;
CREATE TABLE ymos.audit_log (
  id          bigserial   primary key,
  started_at  timestamptz not null default now(),
  finished_at timestamptz,
  actor       text,
  via         text        not null,
  role        text,
  op          text        not null,
  target      text,
  ok          boolean,
  detail      jsonb,
  dedupe_key  text
);
CREATE UNIQUE INDEX ON ymos.audit_log (dedupe_key) WHERE dedupe_key IS NOT NULL;

-- Neon の見本の docs_count・types を写すための表(見本は `select count(*) from <実在の表>`)
CREATE TABLE docs (id int PRIMARY KEY);
INSERT INTO docs SELECT generate_series(1, 1847);
