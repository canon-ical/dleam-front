//// 便 D2a(契約 2026-12-04_01 r3、設計 39 `ddl-route.v0.md` の (3)・(4)):核の「接続違い」(E2、25001)とクラスタの DDL の列の待ち切れ
//// (53000)を、前段が文言で分けて返す。合否は性質で見る(status・header・本文の欄・記録の分類)。数と sleep は使わない。
//// 核の実物の文言との照らし(一字違わず)は D3。壊し:`front/test/ci/ddl-route-mutants.sh`

import dleam/pg.{PgError}
import dleam/server.{Verdict}
import gleam/list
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

// 核が返す文言(設計 39 の (3)・(4))
const e2_message =
  "DDL cannot join a transaction that started on the data connection"

const lane_message = "the cluster's DDL lane is busy"

// 列の待ち切れ:503 + Retry-After 60・`code` は空・retryable。記録は result = busy・limit_hit = ddl_lane(上限(400)でない)
pub fn ddl_lane_timeout_is_a_503_busy_test() {
  let outcome = server.postgres_outcome(pg_error("53000", lane_message))
  assert outcome.status == 503
  assert outcome.headers == [#("retry-after", "60")]
  assert outcome.verdict == Verdict("busy", "53000", "ddl_lane", [])
  assert string.contains(
    outcome.body,
    "dleam: database busy: another database on this cluster is running DDL (the cluster runs one DDL statement at a time)",
  )
  assert string.contains(outcome.body, "\"code\":\"\"")
  assert string.contains(outcome.body, "\"neon:retryable\":true")
}

// 記録の分類(postgres_verdict)も同じ:busy・ddl_lane(上限に数えない)
pub fn ddl_lane_timeout_is_not_a_limit_verdict_test() {
  assert server.postgres_verdict(pg_error("53000", lane_message))
    == Verdict("busy", "53000", "ddl_lane", [])
}

// ほかの 53000 は今のまま 400(上限でも busy でもない pg_error)
pub fn other_53000_stays_a_400_test() {
  let outcome =
    server.postgres_outcome(pg_error("53000", "insufficient resources"))
  assert outcome.status == 400
  assert outcome.headers == []
  assert outcome.verdict == Verdict("pg_error", "53000", "", [])
  assert string.contains(outcome.body, "\"code\":\"53000\"")
}

// DDL の接続で E2 が返った(流し直しの 2 度目、前段の誤り):400・`ddl_after_data`。Postgres のエラーそのもので、送り直しても通らない
pub fn e2_on_the_ddl_connection_is_a_400_test() {
  let outcome = server.postgres_outcome(pg_error("25001", e2_message))
  assert outcome.status == 400
  assert outcome.verdict == Verdict("limit", "25001", "ddl_after_data", [])
  assert string.contains(outcome.body, "\"code\":\"25001\"")
  assert string.contains(outcome.body, "DDL cannot join a transaction")
  assert string.contains(outcome.body, "\"neon:retryable\":false")
}

// 文言が違う 25001・文言が同じで番号が違う誤りは分けない
pub fn markers_need_both_code_and_message_test() {
  assert server.postgres_verdict(pg_error(
      "25001",
      "BEGIN cannot run inside a transaction block",
    ))
    == Verdict("pg_error", "25001", "", [])
  assert server.postgres_verdict(pg_error("42000", e2_message))
    == Verdict("pg_error", "42000", "", [])
  assert server.postgres_outcome(pg_error("42000", lane_message)).status == 400
}

// Q2 の分け方は替わらない(53400・57014 の文言)
pub fn statement_limits_are_unchanged_test() {
  assert server.postgres_verdict(pg_error(
      "53400",
      "statement WAL size exceeds \"dleam.statement_wal_limit\" (4000000 bytes)",
    ))
    == Verdict("limit", "53400", "statement_wal", [])
  let outcome =
    server.postgres_outcome(pg_error(
      "57014",
      "canceling statement due to statement CPU time limit",
    ))
  assert outcome.status == 400
  assert outcome.verdict == Verdict("limit", "57014", "statement_cpu", [])
}

// 便 D2b(設計 39 の (4)・(9) の 12):一括の列の待ち切れは `bulk_lane`(busy)。DDL の列(`ddl_lane`)と混ぜない
const bulk_message = "the cluster's bulk copy lane is busy"

pub fn bulk_lane_timeout_is_a_busy_verdict_test() {
  assert server.postgres_verdict(pg_error("53000", bulk_message))
    == Verdict("busy", "53000", "bulk_lane", [])
  assert server.postgres_outcome(pg_error("53000", bulk_message)).verdict
    == Verdict("busy", "53000", "bulk_lane", [])
}

pub fn bulk_and_ddl_lanes_stay_apart_test() {
  assert server.postgres_verdict(pg_error("53000", lane_message)).limit_hit
    == "ddl_lane"
  assert server.postgres_verdict(pg_error("53000", bulk_message)).limit_hit
    == "bulk_lane"
  // 番号が違えば文言が同じでも分けない
  assert server.postgres_verdict(pg_error("53400", bulk_message))
    == Verdict("pg_error", "53400", "", [])
}

// 便 X7(契約 2026-12-08_05):同じ DB の DDL の間に核が DML の接続の文を断る 53000。核の文言の頭で分け、503 + Retry-After 1・
// `code` は空・文言は核のまま・retryable。記録は result = busy・limit_hit = ddl_running
const running_head = "dleam: database busy: this database is running DDL"

const running_message =
  "dleam: database busy: this database is running DDL (statements on the data connection wait until it ends)"

pub fn ddl_running_is_a_503_busy_test() {
  let outcome = server.postgres_outcome(pg_error("53000", running_message))
  assert outcome.status == 503
  assert outcome.headers == [#("retry-after", "1")]
  assert outcome.verdict == Verdict("busy", "53000", "ddl_running", [])
  assert string.contains(
    outcome.body,
    "\"message\":\"" <> running_message <> "\"",
  )
  assert string.contains(outcome.body, "\"code\":\"\"")
  assert string.contains(outcome.body, "\"neon:retryable\":true")
}

// 照らすのは頭:頭だけの文言も当たる
pub fn ddl_running_matches_on_the_head_test() {
  assert server.postgres_verdict(pg_error("53000", running_head))
    == Verdict("busy", "53000", "ddl_running", [])
}

// 当たらない:頭が途中にある・頭が欠ける・番号が違う。ほかの 53000 と同じく 400(pg_error)
pub fn ddl_running_needs_code_and_head_test() {
  let misses = [
    pg_error("53000", "ERROR: " <> running_head),
    pg_error("53000", "dleam: database busy: this database is running"),
    pg_error("53400", running_message),
    pg_error("42000", running_message),
  ]
  list.each(misses, fn(error) {
    let outcome = server.postgres_outcome(error)
    assert outcome.status == 400
    assert outcome.headers == []
    assert outcome.verdict == Verdict("pg_error", error.code, "", [])
  })
}

// 列の待ち切れ(他のテナントの DDL)と混ぜない:Retry-After も記録の値も別
pub fn ddl_running_and_ddl_lane_stay_apart_test() {
  let running = server.postgres_outcome(pg_error("53000", running_message))
  let lane = server.postgres_outcome(pg_error("53000", lane_message))
  assert running.verdict.limit_hit == "ddl_running"
  assert lane.verdict.limit_hit == "ddl_lane"
  assert running.headers == [#("retry-after", "1")]
  assert lane.headers == [#("retry-after", "60")]
}
