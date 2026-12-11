//// IdP の token で SQL を流す口 `POST /idp/sql`(契約 2026-11-20_06 remote 便、設計 v0 の 3・4 節、remote/verify の直し)。
////
//// 入るのは IdP の JWT(typ dleam-front+jwt、宛先 aud = dleam_idp_path:audience(db))だけ。鍵の道(Neon-Connection-String)は 400。
//// 確かめは dleam_idp_path:authorize/3 の 1 回(token・宛先・発行した role・結び・預かった鍵)で、通れば /sql と同じ実行の道
//// (dleam_exec:execute:枠・SCRAM・取引の包み・SET CONSTRAINTS と synchronous_commit の確かめ・COMMIT の後の確かめ・締め切り・計量)。
//// 経路は /screen と同じ(dleam_screen_http が本文の db で経路を引き、書ける primary の台で local に来る)。
////
//// 本文(JSON、256 KiB まで):{"op": "run" | "explain" | "tables" | "cost", "db", "role"?, "sql"?(64 KiB まで), "params"?(64 個まで), "analyze"?}
////   run      sql を 1 文。Execute の行数 501 で portal を止め、前段で 500 行・本文 32 KiB に切る(truncated)
////   explain  BEGIN → EXPLAIN (GENERIC_PLAN, FORMAT JSON) sql(params 無し)→(analyze で params の数が $n と合えば)
////            EXPLAIN (ANALYZE, BUFFERS, WAL, FORMAT JSON) sql → 必ず ROLLBACK。2 段は別の EXPLAIN(併用は 22023、verify R8)。
////            params が空でも extended protocol の Parse を使う(dleam_pg_text は常に Parse・Bind。simple だと `; commit` が通る)
////   tables   その role が読むか書く表・view と列(固定の文。search_path は pg_catalog だけ)。200 表まで
////   cost     cost 便の view dleam.query_cost の、文の読める行(= その role の文)を DU の降順 20
//// PG の誤りは 400 {ok:false, error:"postgres", code, message, detail, hint, position}。前段の誤りは {ok:false, error, message}。
//// 計量:meter.request・meter.statement に 1 行ずつ(kind single)。principal = JWT の sub、client = JWT の client_id(7 節)。
//// 客の行・SQL・引数の値は log に出さない。

import gleam/bit_array
import gleam/dict.{type Dict}
import gleam/dynamic.{type Dynamic}
import gleam/dynamic/decode
import gleam/erlang/atom.{type Atom}
import gleam/int
import gleam/list
import gleam/option.{type Option, None, Some}

const max_body = 262_144

// ---- 項の形の橋
@external(erlang, "gleam_stdlib", "identity")
fn dyn(a: a) -> Dynamic

@external(erlang, "gleam_stdlib", "identity")
fn coerce(a: a) -> b

fn a(name: String) -> Dynamic {
  dyn(atom.create(name))
}

fn null() -> Dynamic {
  a("null")
}

fn obj(kvs: List(#(String, Dynamic))) -> Dict(Atom, Dynamic) {
  dict.from_list(list.map(kvs, fn(kv) { #(atom.create(kv.0), kv.1) }))
}

fn put(m: Dict(Atom, Dynamic), k: String, v: Dynamic) -> Dict(Atom, Dynamic) {
  dict.insert(m, atom.create(k), v)
}

@external(erlang, "json", "encode")
fn json_encode(term: Dynamic) -> Dynamic

@external(erlang, "json", "decode")
fn json_decode(bin: BitArray) -> Dynamic

@external(erlang, "erlang", "iolist_size")
fn iolist_size(io: Dynamic) -> Int

@external(erlang, "erlang", "iolist_to_binary")
fn iolist_to_binary(io: Dynamic) -> BitArray

fn enc_size(term: Dynamic) -> Int {
  iolist_size(json_encode(term))
}

@external(erlang, "maps", "get")
fn maps_get(key: Dynamic, m: Dynamic) -> Dynamic

@external(erlang, "maps", "get")
fn maps_get3(key: Dynamic, m: Dynamic, default: Dynamic) -> Dynamic

@external(erlang, "maps", "is_key")
fn maps_is_key(key: Dynamic, m: Dynamic) -> Bool

@external(erlang, "maps", "put")
fn maps_put(key: Dynamic, value: Dynamic, m: Dynamic) -> Dynamic

@external(erlang, "erlang", "is_binary")
fn is_binary(a: Dynamic) -> Bool

@external(erlang, "erlang", "is_tuple")
fn is_tuple(a: Dynamic) -> Bool

@external(erlang, "erlang", "tuple_size")
fn tuple_size(a: Dynamic) -> Int

@external(erlang, "erlang", "<")
fn term_lt(x: Dynamic, y: Dynamic) -> Bool

@external(erlang, "erlang", "error")
fn erlang_error(reason: Dynamic) -> a

@external(erlang, "erlang", "integer_to_binary")
fn integer_to_binary(i: Int) -> BitArray

@external(erlang, "erlang", "float_to_binary")
fn float_to_binary(f: Float, opts: List(Dynamic)) -> BitArray

@external(erlang, "binary", "split")
fn binary_split(
  b: BitArray,
  pattern: BitArray,
  opts: List(Atom),
) -> List(BitArray)

@external(erlang, "file", "read_file")
fn read_file(path: Dynamic) -> Result(BitArray, Dynamic)

@external(erlang, "persistent_term", "get")
fn pt_get(key: Atom, default: Dynamic) -> Dynamic

@external(erlang, "persistent_term", "put")
fn pt_put(key: Atom, value: Dynamic) -> Dynamic

@external(erlang, "logger", "error")
fn log_error(fmt: String, args: List(Dynamic)) -> Dynamic

@external(erlang, "dleam_idp_sql_ffi", "throw_reply")
fn throw_reply(status: Int, m: Dict(Atom, Dynamic)) -> a

@external(erlang, "dleam_idp_sql_ffi", "run")
fn run_caught(f: fn() -> r) -> Run(r)

@external(erlang, "dleam_idp_sql_ffi", "to_int")
fn bin_to_int(b: BitArray) -> Result(Int, Nil)

@external(erlang, "dleam_idp_sql_ffi", "to_float")
fn bin_to_float(b: BitArray) -> Result(Float, Nil)

@external(erlang, "dleam_meter", "begin_request")
fn meter_begin_request(headers: List(#(BitArray, BitArray))) -> Dynamic

@external(erlang, "dleam_meter", "set_request_bytes")
fn meter_set_request_bytes(n: Int) -> Dynamic

@external(erlang, "dleam_meter", "request_id")
fn meter_request_id() -> BitArray

@external(erlang, "dleam_meter", "finish")
fn meter_finish(
  status: Int,
  result: BitArray,
  sqlstate: BitArray,
  limit_hit: BitArray,
  bytes: Int,
  stmt_bytes: List(Int),
) -> Dynamic

@external(erlang, "dleam_meter", "parsed")
fn meter_parsed(db: Dynamic, role: Dynamic, kind: BitArray, n: Int) -> Dynamic

@external(erlang, "dleam_meter", "identity")
fn meter_identity(sub: Dynamic, client: BitArray) -> Dynamic

@external(erlang, "dleam_ledger", "enabled")
fn ledger_enabled() -> Bool

@external(erlang, "dleam_du_cap", "over")
fn du_cap_over(db: Dynamic) -> Bool

@external(erlang, "dleam_du_cap", "refusal")
fn du_cap_refusal() -> Dynamic

@external(erlang, "dleam_du_cap", "message")
fn du_cap_message() -> Dynamic

@external(erlang, "dleam_idp_path", "authorize")
fn idp_authorize(token: BitArray, db: Dynamic, requested: Dynamic) -> Dynamic

@external(erlang, "dleam_exec", "execute")
fn exec_execute(
  db: Dynamic,
  role: Dynamic,
  password: Dynamic,
  statements: List(#(BitArray, List(Option(BitArray)))),
  begin: Option(BitArray),
  opts: Dict(Atom, Dynamic),
) -> Dynamic

@external(erlang, "dleam_exec", "spawn_limited")
fn exec_spawn_limited(
  f: fn() -> Dynamic,
  deadline_ms: Int,
  max_heap: Int,
) -> Limited

@external(erlang, "dleam_exec", "with_conn")
fn exec_with_conn(
  db: Dynamic,
  role: Dynamic,
  pw: Dynamic,
  f: fn(Dynamic) -> Dynamic,
) -> Dynamic

@external(erlang, "dleam_screen_db", "key_next_fresh")
fn key_next_fresh(db: Dynamic, role: Dynamic) -> Dynamic

@external(erlang, "dleam_screen_db", "key_promote")
fn key_promote(
  db: Dynamic,
  role: Dynamic,
  ct: Dynamic,
  who: BitArray,
) -> Dynamic

@external(erlang, "dleam_crypt", "decrypt")
fn crypt_decrypt(
  db: Dynamic,
  role: Dynamic,
  kid: Dynamic,
  nonce_ct: #(Dynamic, Dynamic),
) -> Result(Dynamic, Dynamic)

@external(erlang, "dleam_pool", "forget_role")
fn pool_forget_role(db: Dynamic, role: Dynamic) -> Dynamic

// ---- 型
pub type Run(r) {
  Done(r)
  Replied(Int, Dict(Atom, Dynamic))
  Crashed(Dynamic, Dynamic)
}

/// dleam_exec:spawn_limited/3 の返り(項の形はそのまま)
pub type Limited {
  Finished(Dynamic)
  TimedOut(Dynamic)
  HeapExceeded
  Crashed2(Dynamic)
}

/// 計量に足す値(Erlang 側の #{result, sqlstate, limit_hit, stmt_bytes})
pub type Meter {
  Meter(
    result: Option(BitArray),
    sqlstate: Option(BitArray),
    limit_hit: Option(BitArray),
    stmt_bytes: Option(List(Int)),
  )
}

pub type Statement {
  Statement(
    columns: List(Dynamic),
    rows: List(List(Option(BitArray))),
    tag: BitArray,
  )
}

type ExecError {
  PgFail(
    message: Dynamic,
    code: BitArray,
    detail: Option(BitArray),
    hint: Option(BitArray),
    position: Option(BitArray),
  )
  Front(Dynamic)
  Busy
  Throttled(Dynamic)
  Unavailable(Dynamic)
  ResponseTooLarge
  WalLimit
  DeadlineRunning
  DeadlineOther
  DdlUnavailable
  Unknown
}

type Outcome {
  Rows(List(Statement))
  Failure(ExecError)
}

fn no_meter() -> Meter {
  Meter(None, None, None, None)
}

fn with_result(r: String) -> Meter {
  Meter(Some(bit_array.from_string(r)), None, None, None)
}

fn limit_meter(sqlstate: String, hit: String) -> Meter {
  Meter(
    Some(<<"limit":utf8>>),
    Some(bit_array.from_string(sqlstate)),
    Some(bit_array.from_string(hit)),
    None,
  )
}

// ---------------------------------------------------------------- 設定(remote2 便。設計 v0 の 4 節「どれも前段の設定 idp_sql.* に置く」)

fn conf_key() -> Atom {
  atom.create("dleam_idp_sql_conf")
}

/// 既定は設計の推しの値。`max_result_bytes` の上は、console の控え(前段の返りが 64 KiB を超えたら unavailable)に当たらない大きさ
pub fn defaults() -> Dict(Atom, Int) {
  dict.from_list([
    #(atom.create("max_rows"), 500),
    #(atom.create("max_result_bytes"), 32_768),
    #(atom.create("max_sql_bytes"), 65_536),
    #(atom.create("max_params"), 64),
    #(atom.create("max_param_bytes"), 65_536),
    #(atom.create("max_tables"), 200),
    #(atom.create("max_shapes"), 20),
  ])
}

/// {キーの名, 下限, 上限}。範囲の外・整数でない値は起動を止める(黙って既定に戻さない)
fn limits(key: String) -> #(Int, Int) {
  case key {
    "max_rows" -> #(1, 10_000)
    "max_result_bytes" -> #(1024, 49_152)
    "max_sql_bytes" -> #(1, max_body)
    "max_params" -> #(0, 1024)
    "max_param_bytes" -> #(1, max_body)
    "max_tables" -> #(1, 1000)
    _ -> #(1, 100)
  }
}

/// 設定のファイル(DLEAM_FRONT_CONFIG)の idp_sql の節:{"max_rows", "max_result_bytes", "max_sql_bytes", "max_params",
/// "max_param_bytes", "max_tables", "max_shapes"}。節が無ければ全部既定。
pub fn start(path: Dynamic) -> Nil {
  let assert Ok(bin) = read_file(path)
  let top = json_decode(bin)
  case parse_conf(maps_get3(dyn("idp_sql"), top, null())) {
    Ok(conf) -> {
      let _ = pt_put(conf_key(), dyn(conf))
      Nil
    }
    Error(why) -> {
      let _ =
        log_error("dleam idp sql: not started: idp_sql.~ts is wrong", [why])
      erlang_error(dyn(#(atom.create("bad_idp_sql_config"), why)))
    }
  }
}

/// 設定の節(decode 済み。null = 無い)→ {ok, Conf} | {error, 悪かったキー}
pub fn parse_conf(section: Dynamic) -> Result(Dict(Atom, Int), Dynamic) {
  case section == null() {
    True -> Ok(defaults())
    False ->
      case decode.run(section, decode.dict(decode.dynamic, decode.dynamic)) {
        Error(_) -> Error(dyn("(the section)"))
        Ok(sec) -> {
          let known =
            list.map(dict.keys(defaults()), fn(k) { #(atom.to_string(k), k) })
          let unknown =
            list.filter(dict.keys(sec), fn(k) {
              !list.any(known, fn(bk) { dyn(bk.0) == k })
            })
          case unknown {
            [u, ..] -> Error(u)
            [] ->
              list.try_fold(known, defaults(), fn(acc, bk) {
                case dict.get(sec, dyn(bk.0)) {
                  Error(_) -> Ok(acc)
                  Ok(v) -> {
                    let #(lo, hi) = limits(bk.0)
                    case decode.run(v, decode.int) {
                      Ok(i) if i >= lo && i <= hi ->
                        Ok(dict.insert(acc, bk.1, i))
                      _ -> Error(dyn(bk.0))
                    }
                  }
                }
              })
          }
        }
      }
  }
}

fn conf(key: String) -> Int {
  let c: Dict(Atom, Int) = coerce(pt_get(conf_key(), dyn(defaults())))
  let assert Ok(v) = dict.get(c, atom.create(key))
  v
}

// ---------------------------------------------------------------- serve

fn header(
  headers: List(#(BitArray, BitArray)),
  name: BitArray,
) -> Option(BitArray) {
  case list.find(headers, fn(h) { h.0 == name }) {
    Ok(#(_, v)) -> Some(v)
    Error(_) -> None
  }
}

fn err(status: Int, code: String, message: String) -> a {
  throw_reply(
    status,
    obj([#("ok", dyn(False)), #("error", dyn(code)), #("message", dyn(message))]),
  )
}

/// Headers は小文字の名の {名, 値}。-> {Status, Headers, BodyBin}
pub fn serve(
  headers: List(#(BitArray, BitArray)),
  body: BitArray,
  json: Dynamic,
  _opts: Dynamic,
) -> #(Int, List(#(BitArray, BitArray)), BitArray) {
  let _ = meter_begin_request(headers)
  let _ = meter_set_request_bytes(bit_array.byte_size(body))
  case
    run_caught(fn() {
      let #(status, map, meter) = handle(headers, body, json)
      reply(status, map, meter)
    })
  {
    Done(r) -> r
    Replied(s, m) -> reply(s, m, no_meter())
    Crashed(class, reason) -> {
      let _ =
        log_error("dleam idp sql: internal error ~p:~p", [class, tag(reason)])
      reply(
        500,
        obj([
          #("ok", dyn(False)),
          #("error", dyn("internal")),
          #("message", dyn("internal error")),
        ]),
        no_meter(),
      )
    }
  }
}

fn reply(
  status: Int,
  map0: Dict(Atom, Dynamic),
  meter0: Meter,
) -> #(Int, List(#(BitArray, BitArray)), BitArray) {
  let map = put(map0, "request_id", dyn(meter_request_id()))
  // 429 は Free の 1 日の DU の上限だけ(limits 便)。記録の CHECK((result = 'limit') = (limit_hit IS NOT NULL))に合わせる
  let meter = case status {
    429 ->
      Meter(
        result: option.or(meter0.result, Some(<<"limit":utf8>>)),
        sqlstate: option.or(meter0.sqlstate, Some(<<"53400":utf8>>)),
        limit_hit: option.or(meter0.limit_hit, Some(<<"daily_units":utf8>>)),
        stmt_bytes: meter0.stmt_bytes,
      )
    _ -> meter0
  }
  let bin = iolist_to_binary(json_encode(dyn(map)))
  let result = case meter.result {
    Some(r) -> r
    None ->
      case status {
        200 -> <<"ok":utf8>>
        400 -> <<"bad_request":utf8>>
        401 | 403 -> <<"auth_failed":utf8>>
        429 -> <<"limit":utf8>>
        503 -> <<"unavailable":utf8>>
        _ -> <<"internal":utf8>>
      }
  }
  let _ =
    meter_finish(
      status,
      result,
      option.unwrap(meter.sqlstate, <<>>),
      option.unwrap(meter.limit_hit, <<>>),
      bit_array.byte_size(bin),
      option.unwrap(meter.stmt_bytes, []),
    )
  #(status, [#(<<"dleam-request-id":utf8>>, meter_request_id())], bin)
}

fn tag(reason: Dynamic) -> Dynamic {
  case decode.run(reason, atom.decoder()) {
    Ok(_) -> reason
    Error(_) ->
      case decode.run(reason, decode.field(0, atom.decoder(), decode.success)) {
        Ok(t) -> dyn(t)
        Error(_) -> a("unknown")
      }
  }
}

fn handle(
  headers: List(#(BitArray, BitArray)),
  body: BitArray,
  json: Dynamic,
) -> #(Int, Dict(Atom, Dynamic), Meter) {
  case header(headers, <<"neon-connection-string":utf8>>) {
    None -> Nil
    Some(_) ->
      err(
        400,
        "bad_request",
        "the IdP SQL interface takes only a bearer token, not a connection string",
      )
  }
  case bit_array.byte_size(body) <= max_body {
    True -> Nil
    False -> err(400, "too_large", "the body is larger than 256 KiB")
  }
  let token = case header(headers, <<"authorization":utf8>>) {
    Some(<<"Bearer ":utf8, t:bytes>>) if t != <<>> -> t
    _ -> err(401, "bad_token", "a bearer token is required")
  }
  case ledger_enabled() {
    True -> Nil
    False -> err(503, "unavailable", "the screen ledger is not available")
  }
  let db = maps_get(dyn("db"), json)
  let op = case
    decode.run(maps_get3(dyn("op"), json, a("undefined")), decode.string)
  {
    Ok("run") -> "run"
    Ok("explain") -> "explain"
    Ok("tables") -> "tables"
    Ok("cost") -> "cost"
    _ -> err(400, "bad_request", "`op` must be run, explain, tables or cost")
  }
  let requested = {
    let r = maps_get3(dyn("role"), json, null())
    case r == null() {
      True -> a("undefined")
      False ->
        case is_binary(r) {
          True -> r
          False -> err(400, "bad_role", "`role` must be a string")
        }
    }
  }
  // 文と引数の形は token の前に見る(誤った形の要求で台帳を引かない)
  let max_sql = conf("max_sql_bytes")
  let sql = case op {
    "run" | "explain" -> {
      let s = maps_get3(dyn("sql"), json, a("undefined"))
      case decode.run(s, decode.bit_array) {
        Ok(b) ->
          case b != <<>> && bit_array.byte_size(b) <= max_sql {
            True -> b
            False ->
              case bit_array.byte_size(b) > max_sql {
                True ->
                  err(
                    400,
                    "too_large",
                    "`sql` is larger than "
                      <> int.to_string(max_sql)
                      <> " bytes",
                  )
                False -> err(400, "bad_request", "`sql` is required")
              }
          }
        Error(_) -> err(400, "bad_request", "`sql` is required")
      }
    }
    _ -> <<>>
  }
  let params = params(maps_get3(dyn("params"), json, dyn([])))
  let analyze = maps_get3(dyn("analyze"), json, dyn(False)) == dyn(True)
  let auth = idp_authorize(token, db, requested)
  let auth_map = case
    decode.run(auth, decode.field(0, atom.decoder(), decode.success))
  {
    Ok(t) ->
      case atom.to_string(t) {
        "ok" -> {
          let assert Ok(m) =
            decode.run(auth, decode.field(1, decode.dynamic, decode.success))
          m
        }
        _ -> {
          let assert Ok(#(s1, c1, m1)) =
            decode.run(
              auth,
              decode.field(
                1,
                {
                  use s <- decode.field(0, decode.int)
                  use c <- decode.field(1, decode.string)
                  use m <- decode.field(2, decode.string)
                  decode.success(#(s, c, m))
                },
                decode.success,
              ),
            )
          err(s1, c1, m1)
        }
      }
    Error(_) -> panic as "case_clause"
  }
  let sub = maps_get(a("sub"), auth_map)
  let claims = maps_get(a("claims"), auth_map)
  let role = maps_get(a("role"), auth_map)
  let password = maps_get(a("password"), auth_map)
  let client = {
    let c = maps_get3(dyn("client_id"), claims, dyn(<<>>))
    case is_binary(c) {
      True -> {
        let assert Ok(b) = decode.run(c, decode.bit_array)
        b
      }
      False -> <<>>
    }
  }
  let _ = meter_parsed(db, role, <<"single":utf8>>, 1)
  let _ = meter_identity(sub, client)
  // Free の 1 日の DU の上限(limits 便、dleam_du_cap):実行の前に断る。記録は流していないので authed = false(DU に数えない)
  case du_cap_over(db) {
    True ->
      throw_reply(
        429,
        obj([
          #("ok", dyn(False)),
          #("error", du_cap_refusal()),
          #("message", du_cap_message()),
        ]),
      )
    False -> Nil
  }
  let base = obj([#("ok", dyn(True)), #("db", db), #("role", role)])
  op_run(op, db, role, password, sql, params, analyze, base)
}

fn params(l: Dynamic) -> List(Option(BitArray)) {
  case decode.run(l, decode.list(decode.dynamic)) {
    Ok(items) -> {
      case list.length(items) <= conf("max_params") {
        True -> Nil
        False ->
          err(
            400,
            "bad_params",
            "at most " <> int.to_string(conf("max_params")) <> " parameters",
          )
      }
      list.map(items, param)
    }
    Error(_) -> err(400, "bad_params", "`params` must be a list")
  }
}

fn param(p: Dynamic) -> Option(BitArray) {
  case p == null() {
    True -> None
    False ->
      case is_binary(p) {
        True -> {
          let assert Ok(b) = decode.run(p, decode.bit_array)
          case bit_array.byte_size(b) <= conf("max_param_bytes") {
            True -> Nil
            False -> err(400, "bad_params", "a parameter is too large")
          }
          Some(b)
        }
        False ->
          case decode.run(p, decode.int), decode.run(p, decode.float) {
            Ok(i), _ -> Some(integer_to_binary(i))
            _, Ok(f) -> Some(float_to_binary(f, [a("short")]))
            _, _ ->
              case p == dyn(True) {
                True -> Some(<<"true":utf8>>)
                False ->
                  case p == dyn(False) {
                    True -> Some(<<"false":utf8>>)
                    False ->
                      err(
                        400,
                        "bad_params",
                        "a parameter must be a string, a number, a boolean or null",
                      )
                  }
              }
          }
      }
  }
}

// ---------------------------------------------------------------- op

fn cell(c: Option(BitArray)) -> Dynamic {
  case c {
    None -> null()
    Some(b) -> dyn(b)
  }
}

fn op_run(
  op: String,
  db: Dynamic,
  role: Dynamic,
  password: Dynamic,
  sql: BitArray,
  params: List(Option(BitArray)),
  analyze: Bool,
  base: Dict(Atom, Dynamic),
) -> #(Int, Dict(Atom, Dynamic), Meter) {
  case op {
    "run" -> {
      let r =
        execute(
          db,
          role,
          password,
          [#(sql, params)],
          None,
          obj([#("max_rows", dyn(conf("max_rows") + 1))]),
        )
      case outcome(r) {
        Rows([Statement(columns, rows, tag)]) -> {
          let max = conf("max_rows")
          let #(kept, truncated) =
            truncate_rows(rows, max, conf("max_result_bytes"))
          let suspended = tag == <<"SUSPENDED":utf8>>
          let truncated2 = case
            truncated == null(),
            suspended || list.length(rows) > max
          {
            True, True ->
              dyn(
                obj([
                  #("reason", dyn("rows")),
                  #("returned", dyn(list.length(kept))),
                ]),
              )
            _, _ -> truncated
          }
          let #(command, count) = case suspended {
            True -> #(null(), null())
            False -> command_tag(tag)
          }
          let map =
            base
            |> put(
              "fields",
              dyn(
                list.map(columns, fn(c) {
                  dyn(
                    obj([
                      #("name", col_field(c, 1)),
                      #("dataTypeID", col_field(c, 4)),
                    ]),
                  )
                }),
              ),
            )
            |> put("rows", dyn(kept))
            |> put("command", command)
            |> put("rowCount", count)
            |> put("truncated", truncated2)
          #(200, map, Meter(None, None, None, Some([enc_size(dyn(kept))])))
        }
        other -> failed(other)
      }
    }
    "explain" -> {
      // GENERIC_PLAN は値を使わないが、extended protocol の Bind は $n の数だけ値を要る(NULL を数だけ渡す)
      let n = nparams(sql)
      let generic = #(
        bit_array.append(<<"EXPLAIN (GENERIC_PLAN, FORMAT JSON) ":utf8>>, sql),
        list.repeat(None, n),
      )
      let run_analyze = analyze && n == list.length(params)
      let stmts = case run_analyze {
        True -> [
          generic,
          #(
            bit_array.append(
              <<"EXPLAIN (ANALYZE, BUFFERS, WAL, FORMAT JSON) ":utf8>>,
              sql,
            ),
            params,
          ),
        ]
        False -> [generic]
      }
      case
        outcome(execute(
          db,
          role,
          password,
          stmts,
          None,
          obj([#("finish", a("rollback"))]),
        ))
      {
        Rows(results) -> {
          let assert [g, ..rest] =
            list.map(results, fn(s) { plan_json(s.rows) })
          let an = case rest {
            [x] -> x
            _ -> null()
          }
          let pages_v = pages(an)
          let #(g2, a2, trunc) = cut_plans(g, an, conf("max_result_bytes"))
          let du = case pages_v == null() {
            True -> null()
            False -> {
              let p: Int = coerce(pages_v)
              dyn(round_hundredths(p))
            }
          }
          let map =
            base
            |> put("generic", g2)
            |> put("analyze", a2)
            |> put("pages", pages_v)
            |> put("du", du)
            |> put("analyze_skipped", case analyze, run_analyze {
              True, False -> dyn("params")
              _, _ -> null()
            })
            |> put("truncated", trunc)
          #(200, map, no_meter())
        }
        other -> failed(other)
      }
    }
    "tables" ->
      case
        outcome(execute(
          db,
          role,
          password,
          [search_path(), #(tables_sql(), [])],
          Some(<<"START TRANSACTION READ ONLY":utf8>>),
          obj([]),
        ))
      {
        Rows([_, Statement(_, rows, _)]) -> {
          let tables = group_tables(list.map(rows, fn(r) { list.map(r, cell) }))
          // 200 表で切り、残りを本文の byte(run と同じ max_result_bytes)で切る(返りが大きすぎて console が 503 にしない)
          let #(listed, by_count) = case
            list.length(tables) > conf("max_tables")
          {
            True -> #(
              list.take(tables, conf("max_tables")),
              dyn(
                obj([
                  #("reason", dyn("tables")),
                  #("returned", dyn(conf("max_tables"))),
                ]),
              ),
            )
            False -> #(tables, null())
          }
          let #(kept, by_bytes) =
            cut_items(listed, conf("max_result_bytes"), trim_columns)
          let map =
            base
            |> put("tables", dyn(kept))
            |> put("truncated", first_cut(by_bytes, by_count))
          #(200, map, no_meter())
        }
        other -> failed(other)
      }
    _ ->
      case
        outcome(execute(
          db,
          role,
          password,
          [search_path(), #(cost_sql(), [])],
          Some(<<"START TRANSACTION READ ONLY":utf8>>),
          obj([]),
        ))
      {
        Rows([_, Statement(_, rows, _)]) -> {
          let shapes =
            list.map(list.take(rows, conf("max_shapes")), fn(r) {
              shape(list.map(r, cell))
            })
          let since = case rows {
            [] -> null()
            // 元の lists:min([S || ..., S =/= null] ++ [null])。atom は binary より小さいので常に null になる(そのまま)
            _ ->
              list.fold(
                list.filter_map(shapes, fn(s) {
                  let n = null()
                  case dict.get(s, atom.create("since")) {
                    Ok(v) if v != n -> Ok(v)
                    _ -> Error(Nil)
                  }
                }),
                null(),
                fn(m, x) {
                  case term_lt(x, m) {
                    True -> x
                    False -> m
                  }
                },
              )
          }
          let #(kept, trunc) =
            cut_items(
              list.map(shapes, fn(s) {
                dyn(dict.delete(s, atom.create("since")))
              }),
              conf("max_result_bytes"),
              trim_query,
            )
          let map =
            base
            |> put("shapes", dyn(kept))
            |> put("since", since)
            |> put("truncated", trunc)
          #(200, map, no_meter())
        }
        other -> failed(other)
      }
  }
}

fn col_field(c: Dynamic, i: Int) -> Dynamic {
  let assert Ok(v) =
    decode.run(c, decode.field(i, decode.dynamic, decode.success))
  v
}

@external(erlang, "erlang", "round")
fn erl_round(f: Float) -> Int

fn round_hundredths(p: Int) -> Float {
  let x: Float = coerce(erl_round(coerce(int.to_float(p) /. 128.0 *. 100.0)))
  x /. 100.0
}

/// 切りの印は 2 つ重なったら、byte で切った方(読み手が見る物の足りなさ)を先に出す
fn first_cut(by_bytes: Dynamic, other: Dynamic) -> Dynamic {
  case by_bytes == null() {
    True -> other
    False -> by_bytes
  }
}

/// 項目(表・文の形)を順に JSON にし、本文の byte が上限を超える手前で止める(run の truncate_rows と同じ数え方:全体の `[]` 2 byte と項目ごとの `,` 1 byte)。
/// 1 つ目で超えるなら Trim(Item, 入る byte)で切り詰めて 1 つだけ返す(reason row_too_large、returned 1)。
/// -> {Kept, null | #{reason, returned}}
pub fn cut_items(
  items: List(Dynamic),
  max_bytes: Int,
  trim: fn(Dynamic, Int) -> Dynamic,
) -> #(List(Dynamic), Dynamic) {
  cut_loop(items, max_bytes, trim, 2, [], 0)
}

fn cut_loop(
  items: List(Dynamic),
  max_bytes: Int,
  trim: fn(Dynamic, Int) -> Dynamic,
  bytes: Int,
  acc: List(Dynamic),
  n: Int,
) -> #(List(Dynamic), Dynamic) {
  case items {
    [] -> #(list.reverse(acc), null())
    [item, ..rest] -> {
      let size = enc_size(item) + 1
      case bytes + size > max_bytes {
        True ->
          case acc {
            [] -> #(
              [trim(item, max_bytes - 3)],
              dyn(
                obj([#("reason", dyn("row_too_large")), #("returned", dyn(1))]),
              ),
            )
            _ -> #(
              list.reverse(acc),
              dyn(obj([#("reason", dyn("bytes")), #("returned", dyn(n))])),
            )
          }
        False ->
          cut_loop(rest, max_bytes, trim, bytes + size, [item, ..acc], n + 1)
      }
    }
  }
}

/// 列が多すぎる 1 つ目の表:列を頭から入るだけ
pub fn cut_items_trim_columns(table: Dynamic, budget: Int) -> Dynamic {
  trim_columns(table, budget)
}

fn trim_columns(table: Dynamic, budget: Int) -> Dynamic {
  let assert Ok(cols) =
    decode.run(maps_get(a("columns"), table), decode.list(decode.dynamic))
  let head = enc_size(maps_put(a("columns"), dyn([]), table))
  let fit = fit_columns(head, cols, budget, [])
  maps_put(a("columns"), dyn(fit), table)
}

fn fit_columns(
  used: Int,
  cols: List(Dynamic),
  budget: Int,
  acc: List(Dynamic),
) -> List(Dynamic) {
  case cols {
    [] -> list.reverse(acc)
    [c, ..t] -> {
      let s = enc_size(c) + 1
      case used + s > budget {
        True -> list.reverse(acc)
        False -> fit_columns(used + s, t, budget, [c, ..acc])
      }
    }
  }
}

/// 文の形が大きすぎる 1 つ目:query の字を頭から入るだけ(UTF-8 の字の途中で切らない)
pub fn cut_items_trim_query(shape: Dynamic, budget: Int) -> Dynamic {
  trim_query(shape, budget)
}

fn trim_query(shape: Dynamic, budget: Int) -> Dynamic {
  // 元の `trim_query(Shape, _) -> Shape`:query の鍵が無い形はそのまま返す(badkey で落とさない)
  let q = maps_get3(a("query"), shape, null())
  case is_binary(q) {
    True -> {
      let assert Ok(qb) = decode.run(q, decode.bit_array)
      let head = enc_size(maps_put(a("query"), dyn(<<>>), shape))
      // 1 字(code point)は JSON の escape で最大 6 byte
      let room = int.max(0, { budget - head } / 6)
      maps_put(a("query"), dyn(utf8_head(qb, room)), shape)
    }
    False -> shape
  }
}

/// 頭から Chars 個の code point。string:slice は書記素で数えるので、結合文字の長い列が 1 字になり上限を超える(ゲート 2 の P2)。
/// UTF-8 として読めない byte の手前で止める
fn utf8_head(bin: BitArray, chars: Int) -> BitArray {
  let total = bit_array.byte_size(bin)
  let n = utf8_prefix(bin, total, chars)
  let assert Ok(head) = bit_array.slice(bin, 0, n)
  head
}

fn utf8_prefix(rest: BitArray, total: Int, chars: Int) -> Int {
  case chars {
    0 -> total - bit_array.byte_size(rest)
    _ ->
      case rest {
        <<_:utf8_codepoint, r:bytes>> -> utf8_prefix(r, total, chars - 1)
        _ -> total - bit_array.byte_size(rest)
      }
  }
}

/// 固定の文の search_path を pg_catalog だけにする(role の search_path に自前の schema が前に来ても乗っ取られない。設計 v0 の 3 節)
fn search_path() -> #(BitArray, List(Option(BitArray))) {
  #(
    <<"select pg_catalog.set_config('search_path', 'pg_catalog', true)":utf8>>,
    [],
  )
}

pub fn tables_sql() -> BitArray {
  bit_array.from_string(
    "select n.nspname::text, c.relname::text, c.relkind::text, a.attname::text, pg_catalog.format_type(a.atttypid, a.atttypmod), "
    <> "pg_catalog.has_column_privilege(c.oid, a.attnum, 'SELECT')::text, "
    <> "pg_catalog.has_column_privilege(c.oid, a.attnum, 'INSERT, UPDATE')::text "
    <> "from pg_catalog.pg_class c "
    <> "join pg_catalog.pg_namespace n on n.oid = c.relnamespace "
    <> "join pg_catalog.pg_attribute a on a.attrelid = c.oid and a.attnum > 0 and not a.attisdropped "
    <> "where c.relkind in ('r', 'p', 'v', 'm', 'f') "
    <> "and n.nspname not in ('pg_catalog', 'information_schema', 'pg_toast', 'extensions', 'dleam_exit') "
    <> "and n.nspname !~ '^pg_' and n.nspname !~ '^dleam' "
    <> "and (pg_catalog.has_column_privilege(c.oid, a.attnum, 'SELECT') or pg_catalog.has_column_privilege(c.oid, a.attnum, 'INSERT, UPDATE')) "
    <> "order by n.nspname, c.relname, a.attnum",
  )
}

/// cost 便の view(security_invoker)。文の読める行(queryid が有る)= 呼んだ role の文。他の role は文が隠れて queryid が NULL の行になる
pub fn cost_sql() -> BitArray {
  bit_array.from_string(
    "select queryid::text, query, calls::text, du_est::text, du_per_call::text, pages_per_call::text, rows_per_call::text, "
    <> "mean_ms::text, pg_catalog.array_to_json(signals)::text, "
    <> "pg_catalog.to_char(stats_since at time zone 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS\"Z\"') "
    <> "from dleam.query_cost where queryid is not null and kind <> 'ddl_role' "
    <> "order by du_est desc nulls last, calls desc limit "
    <> int.to_string(conf("max_shapes")),
  )
}

fn shape(cells: List(Dynamic)) -> Dict(Atom, Dynamic) {
  let assert [
    query_id,
    query,
    calls,
    du,
    du_per,
    pages_per,
    rows_per,
    mean,
    signals,
    since,
  ] = cells
  obj([
    #("queryid", query_id),
    #("query", query),
    #("calls", num(calls)),
    #("du", num(du)),
    #("du_per_call", num(du_per)),
    #("pages_per_call", num(pages_per)),
    #("rows_per_call", num(rows_per)),
    #("mean_ms", num(mean)),
    #("signals", case signals == null() {
      True -> dyn([])
      False -> {
        let assert Ok(s) = decode.run(signals, decode.bit_array)
        json_decode(s)
      }
    }),
    #("since", since),
  ])
}

fn num(c: Dynamic) -> Dynamic {
  case c == null() {
    True -> null()
    False -> {
      let assert Ok(b) = decode.run(c, decode.bit_array)
      case bin_to_int(b) {
        Ok(i) -> dyn(i)
        Error(_) ->
          case bin_to_float(b) {
            Ok(f) -> dyn(f)
            Error(_) -> c
          }
      }
    }
  }
}

type Group {
  Group(
    key: #(Dynamic, Dynamic),
    kind: Dynamic,
    cols: List(#(Dynamic, Dynamic, Bool, Bool)),
  )
}

fn group_tables(rows: List(List(Dynamic))) -> List(Dynamic) {
  let grouped =
    list.fold(rows, [], fn(acc, row) {
      let assert [schema, name, kind, col, type_, r, w] = row
      let key = #(schema, name)
      let column = #(
        col,
        type_,
        r == dyn(<<"true":utf8>>),
        w == dyn(<<"true":utf8>>),
      )
      case acc {
        [Group(k, kd, cols), ..rest] if k == key -> [
          Group(k, kd, [column, ..cols]),
          ..rest
        ]
        _ -> [Group(key, kind, [column]), ..acc]
      }
    })
  list.map(list.reverse(grouped), fn(g) {
    let cols = list.reverse(g.cols)
    dyn(
      obj([
        #("schema", { g.key }.0),
        #("name", { g.key }.1),
        #("kind", kind(g.kind)),
        #(
          "columns",
          dyn(
            list.map(cols, fn(c) {
              dyn(
                obj([
                  #("name", c.0),
                  #("type", c.1),
                  #("read", dyn(c.2)),
                  #("write", dyn(c.3)),
                ]),
              )
            }),
          ),
        ),
        #("read", dyn(list.any(cols, fn(c) { c.2 }))),
        #("write", dyn(list.any(cols, fn(c) { c.3 }))),
      ]),
    )
  })
}

fn kind(k: Dynamic) -> Dynamic {
  case decode.run(k, decode.bit_array) {
    Ok(<<"r":utf8>>) | Ok(<<"p":utf8>>) -> dyn("table")
    Ok(<<"v":utf8>>) -> dyn("view")
    Ok(<<"m":utf8>>) -> dyn("materialized_view")
    Ok(<<"f":utf8>>) -> dyn("foreign_table")
    _ -> k
  }
}

/// EXPLAIN (FORMAT JSON) の 1 行 1 列
fn plan_json(rows: List(List(Option(BitArray)))) -> Dynamic {
  case rows {
    [[Some(text)], ..] -> json_decode(text)
    _ -> null()
  }
}

/// ANALYZE の計画の読みのページ(計画の段と実行の段の shared hit + read)。ANALYZE が無ければ null
pub fn pages(plan: Dynamic) -> Dynamic {
  case decode.run(plan, decode.list(decode.dynamic)) {
    Ok([top, ..]) ->
      case is_map(top) && maps_is_key(dyn("Plan"), top) {
        True -> {
          let planning = maps_get3(dyn("Planning"), top, dyn(dict.new()))
          dyn(blocks(maps_get(dyn("Plan"), top)) + blocks(planning))
        }
        False -> null()
      }
    _ -> null()
  }
}

@external(erlang, "erlang", "is_map")
fn is_map(a: Dynamic) -> Bool

fn blocks(m: Dynamic) -> Int {
  case is_map(m) {
    True ->
      num0(maps_get3(dyn("Shared Hit Blocks"), m, dyn(0)))
      + num0(maps_get3(dyn("Shared Read Blocks"), m, dyn(0)))
    False -> 0
  }
}

fn num0(n: Dynamic) -> Int {
  case decode.run(n, decode.int) {
    Ok(i) -> i
    Error(_) -> 0
  }
}

/// 計画の JSON も 2 段の合わせて上限で切る(ANALYZE から落とす)
fn cut_plans(
  g: Dynamic,
  an: Dynamic,
  max: Int,
) -> #(Dynamic, Dynamic, Dynamic) {
  let size = fn(x: Dynamic) {
    case x == null() {
      True -> 0
      False -> enc_size(x)
    }
  }
  let sg = size(g)
  case sg + size(an) <= max {
    True -> #(g, an, null())
    False ->
      case an != null() && sg <= max {
        True -> #(
          g,
          null(),
          dyn(obj([#("reason", dyn("bytes")), #("returned", dyn(1))])),
        )
        False -> #(
          null(),
          null(),
          dyn(obj([#("reason", dyn("bytes")), #("returned", dyn(0))])),
        )
      }
  }
}

/// 文の中の $n の最大(字列・注釈の中も数える近似。合わなければ ANALYZE を飛ばすだけで、誤って流すことは無い ── PG が数の違いを断る)
pub fn nparams(sql: BitArray) -> Int {
  scan_params(sql, 0)
}

fn scan_params(rest: BitArray, max: Int) -> Int {
  case rest {
    <<"$":utf8, r:bytes>> -> {
      let #(n, digits, r2) = read_digits(r, 0, 0)
      case digits {
        0 -> scan_params(r, max)
        _ -> scan_params(r2, int.max(max, n))
      }
    }
    <<_, r:bytes>> -> scan_params(r, max)
    _ -> max
  }
}

fn read_digits(rest: BitArray, n: Int, digits: Int) -> #(Int, Int, BitArray) {
  case rest {
    <<d, r:bytes>> if d >= 48 && d <= 57 ->
      read_digits(r, n * 10 + { d - 48 }, digits + 1)
    _ -> #(n, digits, rest)
  }
}

/// 行(text の値の list)を順に JSON にし、上限の行数か本文の byte を超える手前で止める。
/// -> {KeptRows, null | #{reason, returned}}
pub fn truncate_rows(
  rows: List(List(Option(BitArray))),
  max_rows: Int,
  max_bytes: Int,
) -> #(List(List(Dynamic)), Dynamic) {
  truncate_loop(rows, max_rows, max_bytes, 2, [], 0)
}

fn truncate_loop(
  rows: List(List(Option(BitArray))),
  max_rows: Int,
  max_bytes: Int,
  bytes: Int,
  acc: List(List(Dynamic)),
  n: Int,
) -> #(List(List(Dynamic)), Dynamic) {
  case rows {
    [] -> #(list.reverse(acc), null())
    [row, ..rest] ->
      case n >= max_rows {
        True -> #(
          list.reverse(acc),
          dyn(obj([#("reason", dyn("rows")), #("returned", dyn(n))])),
        )
        False -> {
          let cells = list.map(row, cell)
          let size = enc_size(dyn(cells)) + 1
          case bytes + size > max_bytes {
            True ->
              case acc {
                [] -> #(
                  [],
                  dyn(
                    obj([
                      #("reason", dyn("row_too_large")),
                      #("returned", dyn(0)),
                    ]),
                  ),
                )
                _ -> #(
                  list.reverse(acc),
                  dyn(obj([#("reason", dyn("bytes")), #("returned", dyn(n))])),
                )
              }
            False ->
              truncate_loop(
                rest,
                max_rows,
                max_bytes,
                bytes + size,
                [cells, ..acc],
                n + 1,
              )
          }
        }
      }
  }
}

fn command_tag(tag: BitArray) -> #(Dynamic, Dynamic) {
  let words =
    binary_split(tag, <<" ":utf8>>, [
      atom.create("global"),
      atom.create("trim_all"),
    ])
  let command = case words {
    [w, ..] -> dyn(w)
    [] -> null()
  }
  let count = case words {
    [_, _, ..] -> {
      let assert Ok(last) = list.last(words)
      case bin_to_int(last) {
        Ok(i) -> dyn(i)
        Error(_) -> null()
      }
    }
    _ -> null()
  }
  #(command, count)
}

// ---------------------------------------------------------------- 実行(クエリのプロセス、締め切りと heap の上限つき)

fn execute(
  db: Dynamic,
  role: Dynamic,
  password: Dynamic,
  statements: List(#(BitArray, List(Option(BitArray)))),
  begin: Option(BitArray),
  opts: Dict(Atom, Dynamic),
) -> Dynamic {
  let c: Dict(Atom, Dynamic) =
    coerce(pt_get(atom.create("dleam_ws_conf"), null()))
  let assert Ok(d) = dict.get(c, atom.create("deadline_ms"))
  let assert Ok(deadline_ms) = decode.run(d, decode.int)
  let assert Ok(h) = dict.get(c, atom.create("max_heap_bytes"))
  let assert Ok(max_heap) = decode.run(h, decode.int)
  let run = fn() {
    stored(db, role, password, fn(pw) {
      exec_execute(db, role, pw, statements, begin, opts)
    })
  }
  case exec_spawn_limited(run, deadline_ms, max_heap) {
    Finished(result) -> result
    TimedOut(phase) ->
      case phase == a("running") {
        True -> dyn(#(a("error"), dyn(#(a("deadline"), a("running")))))
        False -> dyn(#(a("error"), dyn(#(a("deadline"), a("committing")))))
      }
    HeapExceeded -> dyn(#(a("error"), dyn(#(a("response_too_large"), dyn(0)))))
    // spawn_limited が返すのは {crashed, Why}。constructor の Crashed2 は {crashed2, _} になり当たらないので、残りの形で受ける
    // (元の `{crashed, _} -> {error, crashed}`。当たらないと case_clause で 500 internal に化ける)
    _ -> dyn(#(a("error"), a("crashed")))
  }
}

fn is_front_refused(r: Dynamic) -> Bool {
  let d = {
    use t <- decode.field(0, atom.decoder())
    use inner <- decode.field(1, {
      use t2 <- decode.field(0, atom.decoder())
      use _ <- decode.field(1, decode.dynamic)
      use _ <- decode.field(2, decode.dynamic)
      decode.success(atom.to_string(t2))
    })
    decode.success(#(atom.to_string(t), inner))
  }
  decode.run(r, d) == Ok(#("error", "front"))
}

/// 今の鍵が古ければ(28P01 = {front, _, _})次の鍵で試し、通れば次を今へ移す(dleam_screen の stored/4 と同じ道。keys 便)
fn stored(
  db: Dynamic,
  role: Dynamic,
  cur: Dynamic,
  f: fn(Dynamic) -> Dynamic,
) -> Dynamic {
  let result = f(cur)
  case is_front_refused(result) {
    True -> try_next(db, role, f, result)
    False -> result
  }
}

fn try_next(
  db: Dynamic,
  role: Dynamic,
  f: fn(Dynamic) -> Dynamic,
  refused: Dynamic,
) -> Dynamic {
  let d = {
    use kid <- decode.field(0, decode.dynamic)
    use nonce <- decode.field(1, decode.dynamic)
    use ct <- decode.field(2, decode.dynamic)
    decode.success(#(kid, nonce, ct))
  }
  // 元と同じく台帳を 1 回だけ引く(引くたびに SELECT が走り、間に key_promote が入ると返りが食い違う)
  let next_key = key_next_fresh(db, role)
  case is_tuple(next_key) && tuple_size(next_key) == 3 {
    False -> refused
    True ->
      case decode.run(next_key, d) {
        Ok(#(kid, nonce, ct)) ->
          case crypt_decrypt(db, role, kid, #(nonce, ct)) {
            Ok(next) ->
              case
                exec_with_conn(db, role, next, fn(_) { a("ok") }) == a("ok")
              {
                True -> {
                  let _ = key_promote(db, role, ct, <<"front":utf8>>)
                  let _ = pool_forget_role(db, role)
                  f(next)
                }
                False -> refused
              }
            Error(_) -> refused
          }
        Error(_) -> refused
      }
  }
}

// ---- 返りの項を型へ(形の合わない物は Unknown)
fn option_decoder() -> decode.Decoder(Option(BitArray)) {
  decode.one_of(
    decode.field(1, decode.bit_array, fn(b) { decode.success(Some(b)) }),
    [
      atom.decoder()
      |> decode.then(fn(x) {
        case atom.to_string(x) {
          "none" -> decode.success(None)
          _ -> decode.failure(None, "none")
        }
      }),
    ],
  )
}

fn outcome(r: Dynamic) -> Outcome {
  let st = {
    use cols <- decode.field(1, decode.list(decode.dynamic))
    use rows <- decode.field(2, decode.list(decode.list(option_decoder())))
    use tag <- decode.field(3, decode.bit_array)
    decode.success(Statement(cols, rows, tag))
  }
  let head = decode.run(r, decode.field(0, atom.decoder(), decode.success))
  case head {
    Ok(t) ->
      case atom.to_string(t) {
        "ok" ->
          case decode.run(r, decode.field(1, decode.list(st), decode.success)) {
            Ok(l) -> Rows(l)
            Error(_) -> Failure(Unknown)
          }
        "error" ->
          case decode.run(r, decode.field(1, decode.dynamic, decode.success)) {
            Ok(e) -> Failure(classify_error(e))
            Error(_) -> Failure(Unknown)
          }
        _ -> Failure(Unknown)
      }
    Error(_) -> Failure(Unknown)
  }
}

fn classify_error(e: Dynamic) -> ExecError {
  case decode.run(e, atom.decoder()) {
    Ok(t) ->
      case atom.to_string(t) {
        "busy" -> Busy
        "ddl_unavailable" -> DdlUnavailable
        _ -> Unknown
      }
    Error(_) ->
      case decode.run(e, decode.field(0, atom.decoder(), decode.success)) {
        Error(_) -> Unknown
        Ok(t) -> {
          let second =
            decode.run(e, decode.field(1, decode.dynamic, decode.success))
          case atom.to_string(t), second {
            "postgres", Ok(inner) -> pg_error(inner)
            "front", Ok(m) -> Front(m)
            "throttled", Ok(x) -> Throttled(x)
            "unavailable", Ok(x) -> Unavailable(x)
            "response_too_large", _ -> ResponseTooLarge
            "wal_limit", _ -> WalLimit
            "deadline", Ok(p) ->
              case p == a("running") {
                True -> DeadlineRunning
                False -> DeadlineOther
              }
            _, _ -> Unknown
          }
        }
      }
  }
}

fn pg_error(inner: Dynamic) -> ExecError {
  case is_tuple(inner) && tuple_size(inner) == 18 {
    False -> Unknown
    True -> {
      let d = {
        use t <- decode.field(0, atom.decoder())
        use message <- decode.field(1, decode.dynamic)
        use code <- decode.field(2, decode.bit_array)
        use detail <- decode.field(3, opt_cell_decoder())
        use hint <- decode.field(4, opt_cell_decoder())
        use position <- decode.field(5, opt_cell_decoder())
        decode.success(#(
          atom.to_string(t),
          PgFail(message, code, detail, hint, position),
        ))
      }
      case decode.run(inner, d) {
        Ok(#("pg_error", f)) -> f
        _ -> Unknown
      }
    }
  }
}

fn opt_cell_decoder() -> decode.Decoder(Option(BitArray)) {
  decode.one_of(
    {
      use b <- decode.field(1, decode.bit_array)
      decode.success(Some(b))
    },
    [
      atom.decoder()
      |> decode.then(fn(x) {
        case atom.to_string(x) {
          "none" -> decode.success(None)
          _ -> decode.failure(None, "none")
        }
      }),
    ],
  )
}

fn unavailable_map(message: Dynamic) -> Dict(Atom, Dynamic) {
  obj([
    #("ok", dyn(False)),
    #("error", dyn("unavailable")),
    #("message", message),
  ])
}

fn pg_like(code: String, message: String) -> Dict(Atom, Dynamic) {
  obj([
    #("ok", dyn(False)),
    #("error", dyn("postgres")),
    #("code", dyn(code)),
    #("message", dyn(message)),
    #("detail", null()),
    #("hint", null()),
    #("position", null()),
  ])
}

fn failed(o: Outcome) -> #(Int, Dict(Atom, Dynamic), Meter) {
  let e = case o {
    Failure(e) -> e
    Rows(_) -> Unknown
  }
  case e {
    PgFail(message, code, detail, hint, position) -> {
      let limit = case code {
        <<"54000":utf8>> -> <<"memory":utf8>>
        <<"57014":utf8>> -> <<"deadline":utf8>>
        _ -> <<>>
      }
      #(
        400,
        obj([
          #("ok", dyn(False)),
          #("error", dyn("postgres")),
          #("code", dyn(code)),
          #("message", message),
          #("detail", cell(detail)),
          #("hint", cell(hint)),
          #("position", case position {
            None -> null()
            Some(p) -> num(dyn(p))
          }),
        ]),
        Meter(Some(<<"pg_error":utf8>>), Some(code), Some(limit), None),
      )
    }
    Front(message) -> #(
      503,
      unavailable_map(message),
      with_result("unavailable"),
    )
    Busy -> #(
      503,
      obj([
        #("ok", dyn(False)),
        #("error", dyn("busy")),
        #("message", dyn("the database is busy; retry in a few seconds")),
        #("retry_after", dyn(1)),
      ]),
      with_result("busy"),
    )
    Throttled(after) -> #(
      503,
      obj([
        #("ok", dyn(False)),
        #("error", dyn("busy")),
        #("message", dyn("the database is writing too fast; retry")),
        #("retry_after", after),
      ]),
      with_result("throttled"),
    )
    Unavailable(why) -> #(503, unavailable_map(why), with_result("unavailable"))
    ResponseTooLarge -> #(
      400,
      pg_like("54000", "the result is too large"),
      limit_meter("54000", "response_bytes"),
    )
    WalLimit -> #(
      400,
      pg_like("54000", "the statement wrote too much"),
      limit_meter("54000", "wal"),
    )
    DeadlineRunning -> #(
      400,
      pg_like("57014", "canceling statement due to request deadline"),
      limit_meter("57014", "deadline"),
    )
    DeadlineOther -> #(
      503,
      unavailable_map(dyn("the database did not answer in time")),
      with_result("unavailable"),
    )
    DdlUnavailable -> #(
      503,
      unavailable_map(dyn("not available")),
      with_result("unavailable"),
    )
    Unknown -> #(
      503,
      unavailable_map(dyn("the request failed")),
      with_result("unavailable"),
    )
  }
}
