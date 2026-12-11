import dleam/config
import dleam/neon
import dleam/pg.{StatementResult}
import dleam/route.{
  MonitorSays, MonitorUnreachable, NoPrimary, NotAsked, Observation, Primary,
  Reachable, Unreachable,
}
import gleam/option.{None, Some}
import gleeunit

pub fn main() -> Nil {
  gleeunit.main()
}

// --- 判定表 ---

const primary_a = Observation("a", Reachable(False, "ANY 1 (b, w)"))

const standby_b = Observation("b", Reachable(True, ""))

pub fn one_primary_with_sync_test() {
  assert route.needs_monitor([primary_a, standby_b]) == False
  assert route.decide([primary_a, standby_b], NotAsked) == Primary("a")
}

pub fn primary_without_sync_is_not_writable_test() {
  let a = Observation("a", Reachable(False, ""))
  let assert NoPrimary(_, False) = route.decide([a, standby_b], NotAsked)
  let spaces = Observation("a", Reachable(False, "  "))
  let assert NoPrimary(_, False) = route.decide([spaces, standby_b], NotAsked)
}

pub fn nothing_out_of_recovery_test() {
  let assert NoPrimary(_, False) =
    route.decide([Observation("a", Unreachable), standby_b], NotAsked)
  let assert NoPrimary(_, False) =
    route.decide(
      [Observation("a", Unreachable), Observation("b", Unreachable)],
      NotAsked,
    )
}

pub fn unreachable_nodes_do_not_count_test() {
  assert route.decide([primary_a, Observation("b", Unreachable)], NotAsked)
    == Primary("a")
}

pub fn two_primaries_ask_the_monitor_test() {
  let b = Observation("b", Reachable(False, "ANY 1 (a, w)"))
  assert route.needs_monitor([primary_a, b])
  assert route.decide([primary_a, b], MonitorSays(["b"])) == Primary("b")
  assert route.decide([primary_a, b], MonitorSays(["a"])) == Primary("a")
  let assert NoPrimary(_, True) =
    route.decide([primary_a, b], MonitorUnreachable)
  let assert NoPrimary(_, True) = route.decide([primary_a, b], MonitorSays([]))
  let assert NoPrimary(_, True) =
    route.decide([primary_a, b], MonitorSays(["a", "b"]))
}

pub fn monitor_choice_still_needs_sync_test() {
  let b = Observation("b", Reachable(False, ""))
  let assert NoPrimary(_, False) =
    route.decide([primary_a, b], MonitorSays(["b"]))
}

// --- 口の形 ---

pub fn command_tag_test() {
  assert neon.command_tag("SELECT 1") == #("SELECT", Some(1))
  assert neon.command_tag("INSERT 0 3") == #("INSERT", Some(3))
  assert neon.command_tag("UPDATE 0") == #("UPDATE", Some(0))
  assert neon.command_tag("CREATE TABLE") == #("CREATE", None)
  assert neon.command_tag("BEGIN") == #("BEGIN", None)
}

pub fn connection_string_test() {
  assert neon.parse_connection_string(
      "postgresql://t_index:p%40ss%3Aw@ep-x.example/index_db?sslmode=require",
    )
    == Ok(neon.Tenant("index_db", "t_index", "p@ss:w"))
  assert neon.parse_connection_string("postgres://u:p@h:5432/db")
    == Ok(neon.Tenant("db", "u", "p"))
  let assert Error(_) = neon.parse_connection_string("mysql://u:p@h/db")
  let assert Error(_) = neon.parse_connection_string("postgres://u@h/db")
  let assert Error(_) = neon.parse_connection_string("postgres://u:p@h/")
}

/// database と role の NUL・制御文字は startup の項目を足せるので断る(柏木 P1-1)
pub fn connection_string_control_characters_test() {
  let refused =
    Error(
      "invalid Neon-Connection-String: database and role must not contain control characters",
    )
  assert neon.parse_connection_string("postgres://u:p@h/index_db%00a.b%001")
    == refused
  assert neon.parse_connection_string("postgres://u%00user%00x:p@h/db")
    == refused
  assert neon.parse_connection_string("postgres://u:p@h/db%0Ax") == refused
  assert neon.parse_connection_string("postgres://u%7F:p@h/db") == refused
  // password は startup に載らない(SCRAM で送る)ので、制御文字があっても受ける
  assert neon.parse_connection_string("postgres://u:p%01@h/db")
    == Ok(neon.Tenant("db", "u", "p\u{0001}"))
}

const driver_headers = [
  #("neon-connection-string", "postgresql://u:p@h/db"),
  #("neon-raw-text-output", "true"),
  #("neon-array-mode", "true"),
]

pub fn single_query_test() {
  let assert Ok(req) =
    neon.parse_request(driver_headers, <<
      "{\"query\":\"select $1, $2\",\"params\":[\"\\\\x0102\",null]}":utf8,
    >>)
  assert req.array_mode
  assert req.body
    == neon.Single(neon.Query("select $1, $2", [Some("\\x0102"), None]))
}

pub fn json_params_test() {
  let assert Ok(req) =
    neon.parse_request(driver_headers, <<
      "{\"query\":\"q\",\"params\":[1,true,[1,null,\"a\\\"b\"],[[1,2],[3,4]]]}":utf8,
    >>)
  assert req.body
    == neon.Single(
      neon.Query("q", [
        Some("1"),
        Some("true"),
        Some("{\"1\",NULL,\"a\\\"b\"}"),
        Some("{{\"1\",\"2\"},{\"3\",\"4\"}}"),
      ]),
    )
}

pub fn batch_test() {
  let headers = [
    #("neon-batch-isolation-level", "RepeatableRead"),
    #("neon-batch-read-only", "true"),
    ..driver_headers
  ]
  let assert Ok(req) =
    neon.parse_request(headers, <<
      "{\"queries\":[{\"query\":\"select 1\",\"params\":[]},{\"query\":\"select 2\"}]}":utf8,
    >>)
  assert req.body
    == neon.Batch([neon.Query("select 1", []), neon.Query("select 2", [])])
  assert neon.begin_sql(req.batch)
    == "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY"
  assert neon.batch_response_headers(req.batch)
    == [
      #("neon-batch-read-only", "true"),
      #("neon-batch-isolation-level", "RepeatableRead"),
    ]
}

pub fn refused_requests_test() {
  let body = <<"{\"query\":\"select 1\"}":utf8>>
  let assert Error(_) = neon.parse_request([], body)
  let assert Error(_) =
    neon.parse_request(
      [
        #("neon-connection-string", "postgresql://u:p@h/db"),
        #("neon-array-mode", "true"),
      ],
      body,
    )
  let assert Error(_) =
    neon.parse_request([#("authorization", "Bearer x"), ..driver_headers], body)
  // Neon と同じ文言(見本 bad_isolation)
  assert neon.parse_request(
      [#("neon-batch-isolation-level", "Snapshot"), ..driver_headers],
      body,
    )
    == Error("invalid isolation level")
  let assert Error(_) = neon.parse_request(driver_headers, <<"{}":utf8>>)
}

// --- 上限の設定 ---

const minimal_config =
  "{\"listen\":{\"host\":\"127.0.0.1\",\"port\":1},\"self\":\"a\",\"nodes\":[],\"probe\":{\"password\":\"p\"}"

pub fn limits_default_test() {
  let assert Ok(conf) = config.parse(minimal_config <> "}")
  assert conf.limits.deadline_ms == 11_000
  assert conf.limits.statement_timeout_ms == 10_000
  assert conf.limits.max_request_bytes == 16_777_216
  assert conf.limits.max_response_bytes == 8_388_608
  assert conf.limits.max_heap_bytes == 134_217_728
  assert conf.limits.queue_wait_ms == 2000
  assert conf.limits.max_parallel_workers_per_gather == 0
  // 枠の数と待ちは limits から、プールの掃除は pool から
  assert conf.pool.size == conf.limits.concurrency
  assert conf.pool.wait_ms == 2000
  // 池の遊びは 5 秒(契約 2026-12-01_09 の鷹野の決め 2)
  assert conf.pool.idle_ms == 5000
  assert conf.meter == None
  // 対話の口(/v2)の仮の値(設計 06「3」「3-2」)
  assert conf.limits.tx_deadline_ms == 11_000
  assert conf.limits.idle_in_tx_ms == 5000
  assert conf.limits.session_idle_ms == 60_000
  assert conf.limits.ws_auth_ms == 5000
  assert conf.limits.ws_tenant_sessions == 3
  // 台の上限はメモリの線から(線 × 0.75 ÷ 200kB。台全体の 11 を外した、便 C1)。線の既定は台の MemTotal の 1/8
  // (便 C4、鷹野の決め 4)。認証の前の上限も同じ式(設計 D1 4.1 の 4)
  let line = conf.limits.front_mem_line_mb
  assert line == mem_total_mb() / 8 || line == 256
  assert line > 0
  let from_mem = line * 1_048_576 * 3 / 4 / 204_800
  assert conf.limits.core_conns == 100
  assert conf.limits.ws_node_sessions == from_mem
  assert conf.limits.ws_preauth_sessions == from_mem
  assert conf.limits.ws_frame_bytes == 1_048_576
  // 待ちの列の上限の既定は session の上限と同じ数(便 dleam-ws-session-wait r2)
  assert conf.limits.ws_tenant_waiters == 3
  assert conf.limits.ws_node_waiters == from_mem
  // replication の session の別の枠(便 dleam-x1c-front-exit)
  assert conf.limits.repl_sessions_per_tenant == 2
}

pub fn ws_node_from_mem_test() {
  let base =
    "{\"listen\":{\"host\":\"127.0.0.1\",\"port\":1},\"self\":\"a\",\"probe\":{\"password\":\"p\"},"
    <> "\"nodes\":[{\"name\":\"a\",\"pg\":{\"socket\":\"/s\"},\"front\":\"http://10.0.0.1:8080/sql\"}],"
  // メモリの線を替えれば台の上限の既定がそれに付いてくる(64MB × 0.75 ÷ 100kB = 503)
  let assert Ok(conf) =
    config.parse(
      base <> "\"limits\":{\"front_mem_line_mb\":64,\"session_bytes\":100000}}",
    )
  assert conf.limits.ws_node_sessions == 503
  assert conf.limits.ws_node_waiters == 503
  assert conf.limits.ws_preauth_sessions == 503
  assert conf.limits.front_mem_line_mb == 64
}

@external(erlang, "dleam_ffi", "mem_total_mb")
fn mem_total_mb() -> Int

pub fn ws_waiters_test() {
  let base =
    "{\"listen\":{\"host\":\"127.0.0.1\",\"port\":1},\"self\":\"a\",\"probe\":{\"password\":\"p\"},"
    <> "\"nodes\":[{\"name\":\"a\",\"pg\":{\"socket\":\"/s\"},\"front\":\"http://10.0.0.1:8080/sql\"}],"
  // session の上限を替えれば、待ちの列の上限の既定もそれに付いてくる
  let assert Ok(conf) =
    config.parse(
      base <> "\"limits\":{\"ws_tenant_sessions\":5,\"ws_node_sessions\":7}}",
    )
  assert conf.limits.ws_tenant_waiters == 5
  assert conf.limits.ws_node_waiters == 7
  let assert Ok(conf) =
    config.parse(
      base
      <> "\"limits\":{\"ws_tenant_sessions\":5,\"ws_tenant_waiters\":0,\"ws_node_waiters\":2}}",
    )
  assert conf.limits.ws_tenant_waiters == 0
  assert conf.limits.ws_node_waiters == 2
}

pub fn repl_sessions_test() {
  let base =
    "{\"listen\":{\"host\":\"127.0.0.1\",\"port\":1},\"self\":\"a\",\"probe\":{\"password\":\"p\"},"
    <> "\"nodes\":[{\"name\":\"a\",\"pg\":{\"socket\":\"/s\"},\"front\":\"http://10.0.0.1:8080/sql\"}],"
  // 普通の session の枠を替えても replication の枠は付いてこない(別の枠)
  let assert Ok(conf) =
    config.parse(base <> "\"limits\":{\"ws_tenant_sessions\":5}}")
  assert conf.limits.repl_sessions_per_tenant == 2
  let assert Ok(conf) =
    config.parse(base <> "\"limits\":{\"repl_sessions_per_tenant\":1}}")
  assert conf.limits.repl_sessions_per_tenant == 1
  assert conf.limits.ws_tenant_sessions == 3
  // 台ごとの replication の上限(既定 14 = max_wal_senders 20 - pgaf の分 6)と、流していない間の沈黙(既定 10 分)
  assert conf.limits.repl_node_sessions == 14
  assert conf.limits.repl_idle_ms == 600_000
  let assert Ok(conf) =
    config.parse(
      base <> "\"limits\":{\"repl_node_sessions\":2,\"repl_idle_ms\":3000}}",
    )
  assert conf.limits.repl_node_sessions == 2
  assert conf.limits.repl_idle_ms == 3000
  assert conf.limits.repl_sessions_per_tenant == 2
}

pub fn ws_peer_test() {
  let assert Ok(conf) =
    config.parse(
      "{\"listen\":{\"host\":\"127.0.0.1\",\"port\":1},\"self\":\"a\",\"probe\":{\"password\":\"p\"},"
      <> "\"nodes\":[{\"name\":\"a\",\"pg\":{\"socket\":\"/s\"},\"front\":\"http://10.0.0.1:8080/sql\",\"ws_peer\":4445},"
      <> "{\"name\":\"b\",\"pg\":{\"socket\":\"/s\"},\"front\":\"http://10.0.0.2:8080/sql\"}]}",
    )
  let assert [a, b] = conf.nodes
  assert a.ws_peer == Some(4445)
  assert b.ws_peer == None
}

pub fn limits_override_test() {
  let assert Ok(conf) =
    config.parse(
      minimal_config
      <> ",\"limits\":{\"concurrency\":3,\"queue_wait_ms\":500,\"max_response_bytes\":1000},"
      <> "\"pool\":{\"idle_ms\":5},"
      <> "\"meter\":{\"password\":\"m\",\"flush_ms\":250}}",
    )
  assert conf.limits.concurrency == 3
  assert conf.limits.max_response_bytes == 1000
  // 指定しなかった項目は仮の値のまま
  assert conf.limits.deadline_ms == 11_000
  assert conf.pool == config.PoolConf(3, 500, 5, 60_000, 90_000)
  let assert Some(meter) = conf.meter
  assert meter.user == "dleam_meter"
  assert meter.database == "dleam_meter"
  assert meter.flush_ms == 250
  assert meter.flush_rows == 200
  assert meter.max_buffer_rows == 20_000
  assert meter.write_timeout_ms == 5000
}

pub fn ddl_defaults_and_override_test() {
  let assert Ok(conf) = config.parse(minimal_config <> "}")
  // 締め切りは Cloudflare の proxy の 100 秒より短い
  assert conf.ddl
    == config.DdlConf(
      "dleam_ddl_",
      90_000,
      85_000,
      1,
      1_800_000,
      60_000,
      600_000,
    )
  let assert Ok(conf) =
    config.parse(
      minimal_config
      <> ",\"ddl\":{\"deadline_ms\":60000,\"statement_timeout_ms\":55000}}",
    )
  assert conf.ddl
    == config.DdlConf(
      "dleam_ddl_",
      60_000,
      55_000,
      1,
      1_800_000,
      60_000,
      600_000,
    )
  // アプリの role の上限は替わらない
  assert conf.limits.deadline_ms == 11_000
  assert conf.limits.statement_timeout_ms == 10_000
}

// --- 応答の組み立て ---

pub fn render_statements_test() {
  let one = StatementResult([], [[Some("1")]], "SELECT 1")
  let two = StatementResult([], [], "CREATE TABLE")
  let parts = neon.render_statements([one, two], True)
  // 文ごとに 1 回だけ組んだ JSON を包んだものが、batch の応答そのもの(byte の数を文ごとに取れる)
  assert neon.wrap_batch(parts) == neon.render_batch([one, two], True)
  assert neon.wrap_batch([]) == "{\"results\":[]}"
  let assert [first, ..] = parts
  assert first == neon.render_single(one, True)
}
