//// 便 Q2(契約 2026-12-04_01 r3、設計 39 の F1):核の 1 文の WAL(53400)・CPU(57014)の上限を、前段が文言で分けて返す。
//// 合否は性質で見る(分類・番号・retryable)。数と sleep は使わない。
//// 壊し:`front/test/ci/stmt-limits-mutants.sh`(文言の照らしを外すと、ここの試しが落ちる)

import dleam/neon
import dleam/pg.{PgError}
import dleam/server.{Verdict}
import gleam/option.{None}
import gleam/string

fn pg_error(code: String, message: String) -> pg.PgError {
  PgError(
    message,
    code,
    None,
    None,
    None,
    None,
    None,
    "ERROR",
    None,
    None,
    None,
    None,
    None,
    None,
    None,
    None,
    None,
  )
}

// 核が返す文言(設計 39 の (2)・(3))
const wal_message =
  "statement WAL size exceeds \"dleam.statement_wal_limit\" (4000000 bytes)"

const cpu_message = "canceling statement due to statement CPU time limit"

pub fn statement_wal_is_a_limit_test() {
  let verdict = server.postgres_verdict(pg_error("53400", wal_message))
  assert verdict == Verdict("limit", "53400", "statement_wal", [])
}

pub fn statement_cpu_is_a_limit_test() {
  let verdict = server.postgres_verdict(pg_error("57014", cpu_message))
  assert verdict == Verdict("limit", "57014", "statement_cpu", [])
}

// 今の分け方は替わらない
pub fn existing_classes_are_unchanged_test() {
  assert server.postgres_verdict(pg_error(
      "57014",
      "canceling statement due to statement timeout",
    ))
    == Verdict("limit", "57014", "statement_timeout", [])
  assert server.postgres_verdict(pg_error(
      "53400",
      "temporary file size exceeds temp_file_limit (262144kB)",
    ))
    == Verdict("limit", "53400", "temp_file", [])
  // 利用者の cancel は上限ではない
  assert server.postgres_verdict(pg_error(
      "57014",
      "canceling statement due to user request",
    ))
    == Verdict("pg_error", "57014", "", [])
  // 文言に当たらない 53400 は上限に数えない
  assert server.postgres_verdict(pg_error("53400", "something else"))
    == Verdict("pg_error", "53400", "", [])
  assert server.postgres_verdict(pg_error("23505", wal_message))
    == Verdict("pg_error", "23505", "", [])
}

// 客へ返す本文:Postgres のエラーそのもの(番号と文言)で、送り直しても通らない(neon:retryable: false)
pub fn statement_limits_render_as_postgres_errors_test() {
  let wal = neon.render_pg_error(pg_error("53400", wal_message))
  assert string.contains(wal, "\"code\":\"53400\"")
  assert string.contains(wal, "dleam.statement_wal_limit")
  assert string.contains(wal, "\"neon:retryable\":false")
  let cpu = neon.render_pg_error(pg_error("57014", cpu_message))
  assert string.contains(cpu, "\"code\":\"57014\"")
  assert string.contains(cpu, "statement CPU time limit")
  assert string.contains(cpu, "\"neon:retryable\":false")
}
