//// Neon の `/sql` の口の形:要求を読み、応答とエラーを Neon と同じ JSON に組む。
////
//// 形の正は `test/fixtures/neon/`(2026-10-13 に Neon の pooler の endpoint から取った実物)と、
//// `@neondatabase/serverless` 1.1.0 の HTTP モードの実装。

import dleam/pg.{type Column, type PgError, type StatementResult}
import gleam/dict
import gleam/dynamic/decode
import gleam/float
import gleam/int
import gleam/json.{type Json}
import gleam/list
import gleam/option.{type Option, None, Some}
import gleam/result
import gleam/string
import gleam/uri

pub type Tenant {
  Tenant(database: String, role: String, password: String)
}

pub type Query {
  Query(sql: String, params: List(Option(String)))
}

pub type Body {
  Single(Query)
  Batch(List(Query))
}

pub type BatchOptions {
  BatchOptions(
    isolation: Option(String),
    read_only: Option(Bool),
    deferrable: Option(Bool),
  )
}

pub type Request {
  Request(tenant: Tenant, body: Body, array_mode: Bool, batch: BatchOptions)
}

/// 要求の header は小文字の名で受ける(mist が小文字にする)
pub fn parse_request(
  headers: List(#(String, String)),
  body: BitArray,
) -> Result(Request, String) {
  let header = fn(name) { list.key_find(headers, name) }
  use <- refuse_jwt(header("authorization"))
  use connection <- result.try(
    header("neon-connection-string")
    |> result.replace_error("missing Neon-Connection-String header"),
  )
  use tenant <- result.try(parse_connection_string(connection))
  use <- raw_text_only(header("neon-raw-text-output"))
  use batch <- result.try(batch_options(header))
  use body <- result.try(parse_body(body))
  Ok(Request(
    tenant: tenant,
    body: body,
    array_mode: flag(header("neon-array-mode")) == Some(True),
    batch: batch,
  ))
}

fn refuse_jwt(
  authorization: Result(String, Nil),
  next: fn() -> Result(Request, String),
) -> Result(Request, String) {
  case authorization {
    Ok(_) -> Error("Authorization (JWT) is not supported by Dleam")
    Error(_) -> next()
  }
}

/// driver は常に `Neon-Raw-Text-Output: true` を送る。型を JSON に解く側(false)は見本が無いので受けず、
/// 黙って違う形を返す代わりに 400 で断る
fn raw_text_only(
  raw: Result(String, Nil),
  next: fn() -> Result(Request, String),
) -> Result(Request, String) {
  case flag(raw) {
    Some(True) -> next()
    _ ->
      Error(
        "Dleam returns raw text output only: send Neon-Raw-Text-Output: true",
      )
  }
}

fn flag(value: Result(String, Nil)) -> Option(Bool) {
  case value {
    Ok(v) ->
      case string.lowercase(v) {
        "true" -> Some(True)
        "false" -> Some(False)
        _ -> None
      }
    Error(_) -> None
  }
}

fn batch_options(
  header: fn(String) -> Result(String, Nil),
) -> Result(BatchOptions, String) {
  let bool_header = fn(name) {
    case header(name) {
      Error(_) -> Ok(None)
      Ok(v) ->
        case flag(Ok(v)) {
          Some(b) -> Ok(Some(b))
          None -> Error("invalid " <> name <> " header: " <> v)
        }
    }
  }
  use isolation <- result.try(case header("neon-batch-isolation-level") {
    Error(_) -> Ok(None)
    Ok(level) ->
      isolation_sql(level)
      |> result.map(fn(_) { Some(level) })
      // Neon と同じ文言(見本 bad_isolation)
      |> result.replace_error("invalid isolation level")
  })
  use read_only <- result.try(bool_header("neon-batch-read-only"))
  use deferrable <- result.try(bool_header("neon-batch-deferrable"))
  Ok(BatchOptions(isolation, read_only, deferrable))
}

fn isolation_sql(level: String) -> Result(String, Nil) {
  case level {
    "ReadUncommitted" -> Ok("READ UNCOMMITTED")
    "ReadCommitted" -> Ok("READ COMMITTED")
    "RepeatableRead" -> Ok("REPEATABLE READ")
    "Serializable" -> Ok("SERIALIZABLE")
    _ -> Error(Nil)
  }
}

/// 非対話の transaction の頭の文
pub fn begin_sql(options: BatchOptions) -> String {
  let isolation = case options.isolation {
    Some(level) ->
      case isolation_sql(level) {
        Ok(sql) -> " ISOLATION LEVEL " <> sql
        Error(_) -> ""
      }
    None -> ""
  }
  let read_only = case options.read_only {
    Some(True) -> " READ ONLY"
    Some(False) -> " READ WRITE"
    None -> ""
  }
  let deferrable = case options.deferrable {
    Some(True) -> " DEFERRABLE"
    Some(False) -> " NOT DEFERRABLE"
    None -> ""
  }
  "BEGIN" <> isolation <> read_only <> deferrable
}

/// 応答に写し返す header(Neon は transaction の要求で受けた `Neon-Batch-*` をそのまま返していた)
pub fn batch_response_headers(
  options: BatchOptions,
) -> List(#(String, String)) {
  let bool = fn(b) {
    case b {
      True -> "true"
      False -> "false"
    }
  }
  list.flatten([
    option.map(options.read_only, fn(b) { [#("neon-batch-read-only", bool(b))] })
      |> option.unwrap([]),
    option.map(options.isolation, fn(l) { [#("neon-batch-isolation-level", l)] })
      |> option.unwrap([]),
    option.map(options.deferrable, fn(b) {
      [#("neon-batch-deferrable", bool(b))]
    })
      |> option.unwrap([]),
  ])
}

/// `postgres://role:password@host/database?...` から (database, role, password) を取る。host は見ない。
/// database と role に NUL・制御文字があれば断る ── NUL は startup の包の区切りなので、`index_db%00x` は
/// startup に項目を足せ、プールの鍵がずれて同時実行の上限をすり抜ける
pub fn parse_connection_string(text: String) -> Result(Tenant, String) {
  let invalid = Error("invalid Neon-Connection-String")
  let control =
    Error(
      "invalid Neon-Connection-String: database and role must not contain control characters",
    )
  case uri.parse(text) {
    Ok(u) ->
      case u.scheme, u.userinfo, u.path {
        Some("postgres"), Some(info), "/" <> db
        | Some("postgresql"), Some(info), "/" <> db
        -> {
          case string.split_once(info, ":"), uri.percent_decode(db) {
            Ok(#(role, password)), Ok(database) if database != "" -> {
              case uri.percent_decode(role), uri.percent_decode(password) {
                Ok(r), Ok(p) if r != "" ->
                  case has_control(database) || has_control(r) {
                    True -> control
                    False -> Ok(Tenant(database, r, p))
                  }
                _, _ -> invalid
              }
            }
            _, _ -> invalid
          }
        }
        _, _, _ -> invalid
      }
    Error(_) -> invalid
  }
}

/// C0 の制御文字(NUL を含む)と DEL
fn has_control(text: String) -> Bool {
  string.to_utf_codepoints(text)
  |> list.any(fn(c) {
    let n = string.utf_codepoint_to_int(c)
    n < 0x20 || n == 0x7f
  })
}

// --- 本文 ---

type JValue {
  JNull
  JString(String)
  JInt(Int)
  JFloat(Float)
  JBool(Bool)
  JArray(List(JValue))
  JObject(List(#(String, JValue)))
}

fn jvalue() -> decode.Decoder(JValue) {
  use <- decode.recursive
  decode.one_of(decode.string |> decode.map(JString), [
    decode.bool |> decode.map(JBool),
    decode.int |> decode.map(JInt),
    decode.float |> decode.map(JFloat),
    decode.list(jvalue()) |> decode.map(JArray),
    decode.dict(decode.string, jvalue())
      |> decode.map(fn(d) { JObject(dict.to_list(d)) }),
    decode.success(JNull),
  ])
}

fn query_decoder() -> decode.Decoder(Query) {
  use sql <- decode.field("query", decode.string)
  use params <- decode.optional_field("params", [], decode.list(jvalue()))
  decode.success(Query(sql, list.map(params, param_text)))
}

fn body_decoder() -> decode.Decoder(Body) {
  decode.one_of(
    {
      use queries <- decode.field("queries", decode.list(query_decoder()))
      decode.success(Batch(queries))
    },
    [query_decoder() |> decode.map(Single)],
  )
}

fn parse_body(body: BitArray) -> Result(Body, String) {
  json.parse_bits(body, body_decoder())
  |> result.replace_error(
    "invalid request body: expected {\"query\", \"params\"} or {\"queries\": [...]}",
  )
}

/// 引数を Postgres の text 形式へ。driver は文字列か null しか送らない(bytea は `\x` の 16 進)。
/// それ以外の JSON の値は、数と真偽はそのまま、配列は Postgres の配列の表記、object は JSON の文字列にする
fn param_text(value: JValue) -> Option(String) {
  case value {
    JNull -> None
    JString(s) -> Some(s)
    JInt(i) -> Some(int.to_string(i))
    JFloat(f) -> Some(float.to_string(f))
    JBool(True) -> Some("true")
    JBool(False) -> Some("false")
    JArray(items) -> Some(array_literal(items))
    JObject(_) -> Some(json.to_string(to_json(value)))
  }
}

fn array_literal(items: List(JValue)) -> String {
  let element = fn(item) {
    case item {
      JNull -> "NULL"
      JArray(inner) -> array_literal(inner)
      _ -> {
        let text = param_text(item) |> option.unwrap("")
        "\""
        <> text
        |> string.replace("\\", "\\\\")
        |> string.replace("\"", "\\\"")
        <> "\""
      }
    }
  }
  "{" <> { items |> list.map(element) |> string.join(",") } <> "}"
}

fn to_json(value: JValue) -> Json {
  case value {
    JNull -> json.null()
    JString(s) -> json.string(s)
    JInt(i) -> json.int(i)
    JFloat(f) -> json.float(f)
    JBool(b) -> json.bool(b)
    JArray(items) -> json.array(items, to_json)
    JObject(entries) ->
      json.object(list.map(entries, fn(e) { #(e.0, to_json(e.1)) }))
  }
}

// --- 応答 ---

pub fn render_single(result: StatementResult, array_mode: Bool) -> String {
  statement_json(result, array_mode) |> json.to_string
}

pub fn render_batch(
  results: List(StatementResult),
  array_mode: Bool,
) -> String {
  render_statements(results, array_mode) |> wrap_batch
}

/// 文ごとの JSON。文ごとの応答の byte を数えるため、1 文を 1 回だけ組んで、batch はこの並びを包む
pub fn render_statements(
  results: List(StatementResult),
  array_mode: Bool,
) -> List(String) {
  list.map(results, fn(r) { statement_json(r, array_mode) |> json.to_string })
}

/// `{"results":[<文の JSON>,…]}`(json.object と同じ、空白の無い形)
pub fn wrap_batch(statements: List(String)) -> String {
  "{\"results\":[" <> string.join(statements, ",") <> "]}"
}

fn statement_json(result: StatementResult, array_mode: Bool) -> Json {
  let #(command, row_count) = command_tag(result.tag)
  let cell = fn(value) { json.nullable(value, json.string) }
  let rows = case array_mode {
    True -> json.array(result.rows, fn(row) { json.array(row, cell) })
    False ->
      json.array(result.rows, fn(row) {
        json.object(
          list.map2(result.columns, row, fn(column, value) {
            #(column.name, cell(value))
          }),
        )
      })
  }
  json.object([
    #("fields", json.array(result.columns, field_json)),
    #("rows", rows),
    #("command", json.string(command)),
    #("rowCount", json.nullable(row_count, json.int)),
    #("rowAsArray", json.bool(array_mode)),
  ])
}

fn field_json(column: Column) -> Json {
  json.object([
    #("name", json.string(column.name)),
    #("dataTypeID", json.int(column.type_oid)),
    #("tableID", json.int(column.table_oid)),
    #("columnID", json.int(column.attnum)),
    #("dataTypeSize", json.int(column.size)),
    #("dataTypeModifier", json.int(column.modifier)),
    #("format", json.string("text")),
  ])
}

/// CommandComplete の tag:最初の語が command、最後の語が数なら rowCount(`INSERT 0 1` → 1)
pub fn command_tag(tag: String) -> #(String, Option(Int)) {
  let words = string.split(tag, " ")
  let command = list.first(words) |> result.unwrap("")
  let count = case words {
    [_, _, ..] ->
      list.last(words) |> result.try(int.parse) |> option.from_result
    _ -> None
  }
  #(command, count)
}

/// Postgres のエラー(400)。項目の並びは Neon の応答と同じ
pub fn render_pg_error(error: PgError) -> String {
  let s = fn(v) { json.nullable(v, json.string) }
  json.object([
    #("message", json.string(error.message)),
    #("code", json.string(error.code)),
    #("detail", s(error.detail)),
    #("hint", s(error.hint)),
    #("position", s(error.position)),
    #("internalPosition", s(error.internal_position)),
    #("internalQuery", s(error.internal_query)),
    #("severity", json.string(error.severity)),
    #("where", s(error.where_)),
    #("table", s(error.table)),
    #("column", s(error.column)),
    #("schema", s(error.schema)),
    #("dataType", s(error.data_type)),
    #("constraint", s(error.constraint)),
    #("file", s(error.file)),
    #("line", s(error.line)),
    #("routine", s(error.routine)),
    #("neon:retryable", json.bool(False)),
  ])
  |> json.to_string
}

/// Postgres に由来しないエラー(要求の誤り・認証の失敗・上限・DB に届かない)。`code` は空か前段の SQLSTATE、
/// `severity` は空の文字列、他の項目は null
pub fn render_front_error(
  message: String,
  code: String,
  retryable: Bool,
) -> String {
  front_error_fields(message, code, retryable)
  |> json.object
  |> json.to_string
}

/// 上限で切った要求のエラー(締め切り・heap・応答の上限)。render_front_error の欄に、切るまでに使った DU を `du` として
/// 1 つ足す(便 f0 r3。11-14 の裁定「上限で切った要求も、切るまでに使った分を取り、応答にその DU を書く」)。
/// 終わりまで受け切れず DU が分からなければ欄を出さない(記録は最小の 1)
pub fn render_limit_error(
  message: String,
  code: String,
  du: option.Option(Int),
) -> String {
  let fields = front_error_fields(message, code, False)
  case du {
    option.Some(d) -> list.append(fields, [#("du", json.int(d))])
    option.None -> fields
  }
  |> json.object
  |> json.to_string
}

fn front_error_fields(
  message: String,
  code: String,
  retryable: Bool,
) -> List(#(String, json.Json)) {
  let null = json.null()
  [
    #("message", json.string(message)),
    #("code", json.string(code)),
    #("detail", null),
    #("hint", null),
    #("position", null),
    #("internalPosition", null),
    #("internalQuery", null),
    // Neon が自分で組むエラー(見本 bad_password・bad_isolation)は severity を空の文字列で返す
    #("severity", json.string("")),
    #("where", null),
    #("table", null),
    #("column", null),
    #("schema", null),
    #("dataType", null),
    #("constraint", null),
    #("file", null),
    #("line", null),
    #("routine", null),
    #("neon:retryable", json.bool(retryable)),
  ]
}
