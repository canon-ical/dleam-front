//// 画面の口の HTTP の側(契約 2026-11-20_03 front 便)。Gleam の handler(dleam/server.gleam)が本文を読んで serve/4 を呼ぶ。
////
////   POST /screen/register   置く(鍵の道:Neon-Connection-String、IdP の道:Authorization: Bearer <token exchange の JWT>)
////   POST /screen            流す(Worker の署名 Dleam-Sig、用途 screen-run)
////   POST /screen/meta       Worker が見せ方の判定のために画面の今の版・見せ方・password の hash を読み、designated の見る人を確かめる(Worker の署名、用途 screen-meta)
////   POST /screen/admin      外し・止め・戻し・台帳の掃除(当社の署名 Dleam-Sig の用途 screen-admin:withdraw・suspend・resume・drop)と、台の上の運用(Dleam-Admin-Token:key_put・key_delete・rekey)・台の間の forget・reload_keys
////   POST /screen/bind       結びの書き(持ち主の鍵 Neon-Connection-String で bind・unbind・list。当社の署名 Dleam-Sig の用途 screen-admin は unbind・list だけ)
////   POST /screen/keys       鍵の預かり(持ち主の鍵で put_next・delete・status。当社の署名の用途 screen-keys は delete・status。keys 便)
////   POST /screen/access     Dleam Access(見せ方の上げ下げと読み。打てるのは ledger.app_access の manage の主体と当社の署名。H1b)
////   POST /screen/password   password の券を使って hash を置く(Worker の署名、用途 screen-password。private 便)
////   POST /idp/sql           IdP の token で SQL を流す(remote 便、dleam_idp_sql。docs/SPEC.md §8)
//// 応答は JSON。誤りは {ok: false, error, message}。
////
//// 経路:本文の database(register・bind は接続文字列、run・admin は署名した本文の db)で経路表を引き、書ける primary の前段で実行する
//// (台帳は primary の台にある)。自分が primary でなければ、その台の /screen* へ丸ごと回す。他のクラスタが持ち主なら 1 段だけ回す。
//// 署名・鍵・token は受けた台(primary)が確かめるので、回すときに作り直さない。
////
//// 応答は {Status, Headers, BodyBin}(Erlang の tuple)。本文・Opts・Json は Erlang の map なので Dynamic で持つ。

import gleam/dynamic.{type Dynamic}
import gleam/dynamic/decode
import gleam/int
import gleam/list

const max_screen_body = 8_388_608

type Resp =
  #(Int, List(#(String, String)), String)

/// throw({reply, Status, Map}) の項
type Reply {
  Reply(Int, Dynamic)
}

type Caught(a) {
  Done(a)
  Replied(Int, Dynamic)
  Thrown(Dynamic, Dynamic)
}

type Kind {
  Run
  Meta
  Register
  Admin
  Bind
  Keys
  Access
  Password
  Manage
  IdpSql
  NotFound
}

/// dleam_route:admit の戻り
type Admit {
  Owned(Dynamic)
  Moved(Dynamic, String, Int)
  FenceTimeout(Dynamic)
  RouteStale(Dynamic, String)
  RouteUnavailable(String)
}

/// dleam_ffi:route の戻り
type Routing {
  Local
  Forward(String)
  Unavailable(String)
}

/// dleam_ffi:spawn_limited の戻り
type Limited {
  Finished(#(Int, Dynamic))
  TimedOut(Dynamic)
  HeapExceeded
  Crashed(Dynamic)
}

/// 認証の形(dleam_screen が受ける)
type Auth {
  Key(String, String, String)
  Idp(String)
  Company(String, String)
}

// ---------------------------------------------------------------- 薄い橋

@external(erlang, "dleam_screen_db_ffi", "identity")
fn cast(x: a) -> b

@external(erlang, "erlang", "binary_to_atom")
fn atom(name: String) -> Dynamic

@external(erlang, "erlang", "throw")
fn throw_(term: a) -> b

@external(erlang, "erlang", "is_map")
fn is_map(x: Dynamic) -> Bool

@external(erlang, "erlang", "is_atom")
fn is_atom(x: Dynamic) -> Bool

@external(erlang, "erlang", "is_tuple")
fn is_tuple(x: Dynamic) -> Bool

@external(erlang, "erlang", "tuple_size")
fn tuple_size(x: Dynamic) -> Int

@external(erlang, "erlang", "element")
fn element(n: Int, x: Dynamic) -> Dynamic

@external(erlang, "erlang", "byte_size")
fn byte_size(s: String) -> Int

@external(erlang, "erlang", "monotonic_time")
fn monotonic_time(unit: Dynamic) -> Int

@external(erlang, "erlang", "iolist_to_binary")
fn iolist_to_binary(x: Dynamic) -> String

@external(erlang, "erlang", "integer_to_binary")
fn integer_to_binary(i: Int) -> String

@external(erlang, "erlang", "binary_to_list")
fn binary_to_list(s: String) -> List(Int)

@external(erlang, "json", "encode")
fn json_encode(x: Dynamic) -> Dynamic

@external(erlang, "maps", "from_list")
fn maps_from_list(l: List(#(Dynamic, Dynamic))) -> Dynamic

@external(erlang, "maps", "get")
fn maps_get(k: Dynamic, m: Dynamic) -> Dynamic

@external(erlang, "maps", "get")
fn maps_get_or(k: Dynamic, m: Dynamic, default: Dynamic) -> Dynamic

@external(erlang, "maps", "put")
fn maps_put(k: String, v: String, m: Dynamic) -> Dynamic

@external(erlang, "binary", "split")
fn binary_split(s: String, pattern: String) -> List(String)

@external(erlang, "binary", "split")
fn binary_split_opts(
  s: String,
  pattern: String,
  opts: List(Dynamic),
) -> List(String)

@external(erlang, "binary", "encode_hex")
fn encode_hex(b: Dynamic, case_: Dynamic) -> String

@external(erlang, "crypto", "strong_rand_bytes")
fn strong_rand_bytes(n: Int) -> Dynamic

@external(erlang, "re", "run")
fn re_run(s: String, re: String, opts: List(Dynamic)) -> Dynamic

@external(erlang, "uri_string", "percent_decode")
fn percent_decode(s: String) -> String

@external(erlang, "persistent_term", "get")
fn persistent_term_get(k: Dynamic, default: Dynamic) -> Dynamic

@external(erlang, "logger", "error")
fn logger_error(fmt: String, args: List(Dynamic)) -> Dynamic

@external(erlang, "dleam_screen_http_ffi", "try_")
fn try_(f: fn() -> a) -> Caught(a)

@external(erlang, "dleam_screen_http_ffi", "after_")
fn after_(f: fn() -> a, after: fn() -> b) -> a

@external(erlang, "dleam_screen_http_ffi", "json_decode")
fn json_decode(body: String) -> Result(Dynamic, Nil)

@external(erlang, "dleam_screen_http_ffi", "uri_parse")
fn uri_parse(conn: String) -> Result(Dynamic, Nil)

@external(erlang, "dleam_screen_http_ffi", "binary_to_int")
fn binary_to_int(v: String) -> Result(Int, Nil)

@external(erlang, "dleam_screen", "enabled")
fn screen_enabled() -> Bool

@external(erlang, "dleam_screen", "run")
fn screen_run(body: String, sig: String) -> #(Int, Dynamic)

@external(erlang, "dleam_screen", "meta")
fn screen_meta(body: String, sig: String) -> #(Int, Dynamic)

@external(erlang, "dleam_screen", "register")
fn screen_register(auth: Auth, json: Dynamic, client: String) -> #(Int, Dynamic)

@external(erlang, "dleam_screen", "bind_op")
fn screen_bind_op(auth: Auth, json: Dynamic, x: String) -> #(Int, Dynamic)

@external(erlang, "dleam_screen", "keys")
fn screen_keys(auth: Auth, json: Dynamic) -> #(Int, Dynamic)

@external(erlang, "dleam_screen", "access")
fn screen_access(auth: Auth, json: Dynamic) -> #(Int, Dynamic)

@external(erlang, "dleam_screen", "manage")
fn screen_manage(auth: Auth, json: Dynamic) -> #(Int, Dynamic)

@external(erlang, "dleam_screen", "password")
fn screen_password(body: String, sig: String) -> #(Int, Dynamic)

@external(erlang, "dleam_screen", "admin_token")
fn screen_admin_token(
  token: String,
  body: String,
  internal: Bool,
) -> #(Int, Dynamic)

@external(erlang, "dleam_screen", "admin_signed")
fn screen_admin_signed(body: String, sig: String) -> #(Int, Dynamic)

@external(erlang, "dleam_meter", "begin_request")
fn meter_begin_request(headers: List(#(String, String))) -> Dynamic

@external(erlang, "dleam_meter", "set_request_bytes")
fn meter_set_request_bytes(n: Int) -> Dynamic

@external(erlang, "dleam_meter", "finish")
fn meter_finish(
  status: Int,
  result: String,
  sqlstate: String,
  limit_hit: String,
  bytes: Int,
  parts: List(Int),
) -> Dynamic

@external(erlang, "dleam_meter", "request_id")
fn meter_request_id() -> String

@external(erlang, "dleam_reserved", "sql_refusal")
fn sql_refusal(db: String, role: String) -> String

@external(erlang, "dleam_route", "ensure_version")
fn route_ensure_version(version: Int, deadline: Int) -> Dynamic

@external(erlang, "dleam_route", "admit")
fn route_admit(db: String, deadline: Int, kind: Dynamic) -> Admit

@external(erlang, "dleam_route", "leave")
fn route_leave(token: Dynamic) -> Dynamic

@external(erlang, "dleam_route", "cluster")
fn route_cluster() -> String

@external(erlang, "dleam_route", "forward")
fn route_forward(
  url: String,
  headers: List(#(String, String)),
  body: String,
  ms: Int,
) -> Result(#(Int, List(#(String, String)), String), String)

@external(erlang, "dleam_ffi", "route")
fn ffi_route(deadline: Int, forward_ok: Bool) -> Routing

@external(erlang, "dleam_ffi", "forward")
fn ffi_forward(
  url: String,
  headers: List(#(String, String)),
  body: String,
  ms: Int,
) -> Result(#(Int, List(#(String, String)), String), String)

@external(erlang, "dleam_ffi", "spawn_limited")
fn spawn_limited(f: fn() -> #(Int, Dynamic), timeout: Int, heap: Int) -> Limited

@external(erlang, "dleam_idp_sql", "serve")
fn idp_sql_serve(
  headers: List(#(String, String)),
  body: String,
  json: Dynamic,
  opts: Dynamic,
) -> Dynamic

// ---------------------------------------------------------------- 小さな道具

fn p(x: a) -> Dynamic {
  cast(x)
}

fn amap(pairs: List(#(String, Dynamic))) -> Dynamic {
  maps_from_list(list.map(pairs, fn(kv) { #(atom(kv.0), kv.1) }))
}

fn now_ms() -> Int {
  monotonic_time(atom("millisecond"))
}

fn body_of(status: Int, map: Dynamic) -> Resp {
  #(status, [], iolist_to_binary(json_encode(map)))
}

fn reply(status: Int, map: Dynamic) -> Resp {
  body_of(status, map)
}

fn reply_map(status: Int, map: Dynamic) -> Dynamic {
  p(reply(status, map))
}

fn tag(r: Dynamic) -> Dynamic {
  case is_atom(r) {
    True -> r
    False ->
      case is_tuple(r) && tuple_size(r) > 0 && is_atom(element(1, r)) {
        True -> element(1, r)
        False -> atom("unknown")
      }
  }
}

fn err(status: Int, code: String, message: String) -> a {
  throw_(Reply(
    status,
    amap([
      #("ok", p(False)),
      #("error", p(code)),
      #("message", p(message)),
    ]),
  ))
}

fn h(headers: List(#(String, String)), name: String) -> Result(String, Nil) {
  list.key_find(headers, name)
}

fn default(v: Result(String, Nil)) -> String {
  case v {
    Ok(s) -> s
    Error(_) -> ""
  }
}

// ---------------------------------------------------------------- 入口

/// 注:Erlang の元は serve/4(Opts の map を直に渡す。試験が使う)と serve/6 の 2 本。Gleam は同じ名前で引数の数が違う関数を持てないので、
/// serve/4 の玄関は dleam_screen_http.erl(薄い Erlang)で、中身は serve_with。
/// Gleam の handler から:Internal = 他の台の前段から来た要求、Relay = 他のクラスタの前段から、Self = この台の名。
/// Headers は小文字の名の {名, 値}(dleam-* は handler が許す物だけ残してある)。-> {Status, Headers, BodyBin}
pub fn serve(
  path: String,
  headers: List(#(String, String)),
  body: String,
  internal: Bool,
  relay: Dynamic,
  self: String,
) -> Dynamic {
  serve_with(
    path,
    headers,
    body,
    amap([
      #("internal", p(internal)),
      #("relay", relay),
      #("self", p(self)),
      #("request_id", p(encode_hex(strong_rand_bytes(16), atom("lowercase")))),
    ]),
  )
}

/// Opts = #{internal, relay, self, request_id(32 桁の hex)}
pub fn serve_with(
  path: String,
  headers: List(#(String, String)),
  body: String,
  opts: Dynamic,
) -> Dynamic {
  case screen_enabled() {
    False ->
      reply_map(
        404,
        amap([
          #("ok", p(False)),
          #("error", p("not_found")),
          #("message", p("not found")),
        ]),
      )
    True ->
      case try_(fn() { route(path, headers, body, opts) }) {
        Done(r) -> r
        Replied(status, map) -> reply_map(status, map)
        Thrown(class, reason) -> {
          // 例外の値と stack には引数(鍵)が載りうるので、種類と tag だけを残す
          logger_error("dleam screen: internal error ~p:~p", [
            class,
            tag(reason),
          ])
          reply_map(
            500,
            amap([
              #("ok", p(False)),
              #("error", p("internal")),
              #("message", p("internal error")),
            ]),
          )
        }
      }
  }
}

fn route(
  path: String,
  headers: List(#(String, String)),
  body: String,
  opts: Dynamic,
) -> Dynamic {
  let kind = case path {
    "/screen" -> Run
    "/screen/meta" -> Meta
    "/screen/register" -> Register
    "/screen/admin" -> Admin
    "/screen/bind" -> Bind
    "/screen/keys" -> Keys
    "/screen/access" -> Access
    "/screen/password" -> Password
    // 画面を読む・名を替える・消す(deploy-a 便。認証は /screen/access と同じ道)
    "/screen/manage" -> Manage
    // IdP の token で SQL を流す口(契約 2026-11-20_06 remote 便。dleam_idp_sql)。経路と台の回しは画面の口と同じ
    "/idp/sql" -> IdpSql
    _ -> NotFound
  }
  case kind == NotFound {
    True -> err(404, "not_found", "not found")
    False -> Nil
  }
  case byte_size(body) <= max_screen_body {
    True -> Nil
    False -> err(400, "too_large", "the body is too large")
  }
  let json = decode(body)
  let db = database_of(kind, headers, json)
  let op = maps_get_or(p("op"), json, atom("undefined"))
  case kind == Admin && { op == p("forget") || op == p("reload_keys") } {
    True -> local(kind, headers, body, json, db, opts)
    False -> routed(kind, path, headers, body, json, db, opts)
  }
}

fn decode(body: String) -> Dynamic {
  case json_decode(body) {
    Ok(m) ->
      case is_map(m) {
        True -> m
        False -> err(400, "bad_request", "the body must be a JSON object")
      }
    Error(_) -> err(400, "bad_request", "the body is not JSON")
  }
}

/// 経路を決める database。形が違えば 400。署名の前の値(経路のためだけ。実行する台が署名を確かめ、中の値で流す)
fn database_of(
  kind: Kind,
  headers: List(#(String, String)),
  json: Dynamic,
) -> String {
  case
    kind == Register
    || kind == Bind
    || kind == Access
    || kind == Keys
    || kind == Manage
  {
    False -> from_json(json)
    True ->
      case h(headers, "neon-connection-string") {
        Error(_) -> {
          // 接続文字列が無ければ、署名の道(bind・keys は当社の署名、access は当社の署名か IdP の token)の本文の db
          case
            kind == Access
            || kind == Manage
            || kind == Register
            || h(headers, "dleam-sig") != Error(Nil)
          {
            True -> Nil
            False ->
              err(
                401,
                "unauthorized",
                "a connection string or a signature is required",
              )
          }
          from_json(json)
        }
        Ok(conn) ->
          case parse_conn_inner(conn) {
            Ok(#(_, _, db)) -> valid(db)
            Error(_) ->
              err(
                400,
                "bad_connection_string",
                "the connection string is not readable",
              )
          }
      }
  }
}

/// 経路を引く database。本文の `db`。/screen/admin の suspend・resume・drop は `dbs` の先頭(同じクラスタの database だけを入れる)
fn from_json(json: Dynamic) -> String {
  let db = maps_get_or(p("db"), json, atom("undefined"))
  let dbs = maps_get_or(p("dbs"), json, atom("undefined"))
  let bad = fn() { err(400, "bad_request", "`db` is required") }
  case decode.run(db, decode.string) {
    Ok(d) -> valid(d)
    Error(_) ->
      case db == atom("undefined") {
        False -> bad()
        True ->
          case decode.run(dbs, decode.list(decode.dynamic)) {
            Ok([first, ..]) ->
              case decode.run(first, decode.string) {
                Ok(d) -> valid(d)
                Error(_) -> bad()
              }
            _ -> bad()
          }
      }
  }
}

fn valid(db: String) -> String {
  let m =
    re_run(db, "^[a-z][a-z0-9_]{0,40}$", [p(#(atom("capture"), atom("none")))])
  case m == atom("match") {
    True -> db
    False -> err(400, "bad_db", "the database name is not valid")
  }
}

fn routed(
  kind: Kind,
  path: String,
  headers: List(#(String, String)),
  body: String,
  json: Dynamic,
  db: String,
  opts: Dynamic,
) -> Dynamic {
  let internal: Bool = cast(maps_get(atom("internal"), opts))
  let deadline = now_ms() + deadline_ms(kind)
  let is_routed = h(headers, "dleam-routed") != Error(Nil)
  let sender_version = case h(headers, "dleam-route-version") {
    Error(_) -> 0
    Ok(v) ->
      case binary_to_int(v) {
        Ok(i) -> i
        Error(_) -> 0
      }
  }
  case is_routed {
    True -> {
      route_ensure_version(sender_version, deadline)
      Nil
    }
    False -> Nil
  }
  case route_admit(db, deadline, admit_kind(kind, json)) {
    Owned(token) ->
      after_(
        fn() {
          p(in_cluster(
            kind,
            path,
            headers,
            body,
            json,
            db,
            deadline,
            internal,
            opts,
          ))
        },
        fn() { route_leave(token) },
      )
    Moved(_, _, version) if is_routed && version <= sender_version ->
      err(
        503,
        "unavailable",
        "routed to a cluster that does not own the tenant (the route table is changing)",
      )
    Moved(_, url, version) ->
      p(relay(url, path, headers, body, deadline, version, opts))
    FenceTimeout(after) ->
      unavailable(after, "the tenant is being moved to another cluster")
    RouteStale(after, why) -> unavailable(after, why)
    RouteUnavailable(why) -> err(503, "unavailable", why)
  }
}

/// 経路表の柵で待たせる種(dleam_route:admit)。/screen/admin の op drop(働き手の台帳の drop)だけ drop:消しの柵(`fence.to` が null)の下でも
/// 待たせずに中へ通す(便 Td)。署名はこの後に受けた台が確かめ、中の書き(dleam_screen の each_db)も drop の種で柵を見直す。他は http
fn admit_kind(kind: Kind, json: Dynamic) -> Dynamic {
  case
    kind == Admin && maps_get_or(p("op"), json, atom("undefined")) == p("drop")
  {
    True -> atom("drop")
    False -> atom("http")
  }
}

fn deadline_ms(kind: Kind) -> Int {
  case kind {
    Register -> 70_000
    _ ->
      cast(maps_get(
        atom("deadline_ms"),
        persistent_term_get(
          atom("dleam_ws_conf"),
          amap([#("deadline_ms", p(11_000))]),
        ),
      ))
  }
}

fn unavailable(after: Dynamic, why: String) -> a {
  throw_(Reply(
    503,
    amap([
      #("ok", p(False)),
      #("error", p("unavailable")),
      #("message", p(why)),
      #("retry_after", after),
    ]),
  ))
}

fn in_cluster(
  kind: Kind,
  path: String,
  headers: List(#(String, String)),
  body: String,
  json: Dynamic,
  db: String,
  deadline: Int,
  internal: Bool,
  opts: Dynamic,
) -> Dynamic {
  let intra = h(headers, "dleam-forwarded") == Ok("1") && internal
  case ffi_route(deadline, !intra) {
    Local -> local(kind, headers, body, json, db, opts)
    Forward(url) if !intra ->
      p(pass_on(url, path, headers, body, deadline, opts))
    Forward(_) ->
      err(
        503,
        "unavailable",
        "forwarded to a node that is not the writable primary",
      )
    Unavailable(why) -> err(503, "unavailable", why)
  }
}

fn carried() -> List(String) {
  [
    "neon-connection-string",
    "authorization",
    "dleam-sig",
    "dleam-admin-token",
    "dleam-client",
  ]
}

fn back_headers(back: List(#(String, String))) -> List(#(String, String)) {
  list.filter(back, fn(kv) { kv.0 == "retry-after" || kv.0 == "dleam-node" })
}

/// 他の台の前段(書ける primary)へ回す。Url は台の /sql の URL なので、末尾を要求の path に替える
fn pass_on(
  url: String,
  path: String,
  headers: List(#(String, String)),
  body: String,
  deadline: Int,
  opts: Dynamic,
) -> Resp {
  let self: String = cast(maps_get(atom("self"), opts))
  let id: String = cast(maps_get(atom("request_id"), opts))
  let sent =
    list.append(
      list.filter(headers, fn(kv) { list.contains(carried(), kv.0) }),
      [
        #("dleam-forwarded", "1"),
        #("dleam-forwarded-from", self),
        #("dleam-request-id", id),
      ],
    )
  case ffi_forward(swap_path(url, path), sent, body, deadline - now_ms()) {
    Ok(#(status, back, rbody)) -> #(status, back_headers(back), rbody)
    Error(why) -> err(503, "unavailable", "primary front unreachable: " <> why)
  }
}

fn swap_path(url: String, path: String) -> String {
  case binary_split_opts(url, "/sql", [atom("trim")]) {
    [base, ..] -> base <> path
    _ -> url <> path
  }
}

/// 持ち主の他のクラスタの前段へ 1 段だけ回す(dleam-routed の印。受けた側は回し返さない)
fn relay(
  url: String,
  path: String,
  headers: List(#(String, String)),
  body: String,
  deadline: Int,
  version: Int,
  opts: Dynamic,
) -> Resp {
  let id: String = cast(maps_get(atom("request_id"), opts))
  let left = deadline - now_ms()
  case left >= 500 {
    True -> Nil
    False ->
      err(
        503,
        "unavailable",
        "the request deadline is too close to forward to the owner cluster",
      )
  }
  let sent =
    list.append(
      list.filter(headers, fn(kv) {
        list.contains(carried(), kv.0) || kv.0 == "dleam-host"
      }),
      [
        #("dleam-routed", route_cluster()),
        #("dleam-route-version", integer_to_binary(version)),
        #("dleam-request-id", id),
        #("dleam-deadline-ms", integer_to_binary(int.max(0, left - 200))),
      ],
    )
  case route_forward(swap_path(url, path), sent, body, left) {
    Ok(#(status, back, rbody)) -> #(status, back_headers(back), rbody)
    Error(why) ->
      err(503, "unavailable", "owner cluster front unreachable: " <> why)
  }
}

// ---------------------------------------------------------------- 自分が書ける primary

/// 接続文字列の道の認証(予約された role・database は 400)
fn conn_auth(conn: String) -> Auth {
  let assert Ok(#(role, password, db2)) = parse_conn_inner(conn)
  case sql_refusal(db2, role) {
    "" -> Key(db2, role, password)
    why -> err(400, "reserved", why)
  }
}

fn local(
  kind: Kind,
  headers: List(#(String, String)),
  body: String,
  json: Dynamic,
  db: String,
  opts: Dynamic,
) -> Dynamic {
  case kind {
    Run -> {
      // 画面の文も 1 要求として計量する(DU に数える、設計 v3「上限と記録」。meter 便)。行は dleam_screen:run が database・role・画面・指紋を足し、
      // 文を流した要求だけが authed になる(署名・期限・台帳の外れ・止めは認証の前の要求と同じく authed = false)
      meter_begin_request(headers)
      meter_set_request_bytes(byte_size(body))
      let sig = default(h(headers, "dleam-sig"))
      let #(status, map) = screen_run(body, sig)
      let bin = iolist_to_binary(json_encode(map))
      let #(result, sqlstate, limit_hit) = run_result(status, map)
      let _ =
        meter_finish(
          status,
          result,
          sqlstate,
          limit_hit,
          byte_size(bin),
          case status {
            200 -> [byte_size(bin)]
            _ -> []
          },
        )
      p(#(status, [#("dleam-request-id", meter_request_id())], bin))
    }
    Meta -> {
      let sig = default(h(headers, "dleam-sig"))
      let #(status, map) = screen_meta(body, sig)
      p(body_of(status, map))
    }
    Register -> {
      let auth = case h(headers, "neon-connection-string") {
        Error(_) -> idp_auth(headers, db)
        Ok(conn) -> conn_auth(conn)
      }
      let client = default(h(headers, "dleam-client"))
      limited(fn() { screen_register(auth, json, client) }, 65_000)
    }
    Bind ->
      case h(headers, "neon-connection-string"), h(headers, "dleam-sig") {
        Error(_), Error(_) ->
          err(
            401,
            "unauthorized",
            "a connection string or a signature is required",
          )
        Error(_), Ok(sig) ->
          limited(fn() { screen_bind_op(Company(body, sig), json, "") }, 30_000)
        Ok(conn), _ -> {
          let assert Ok(#(role, password, db2)) = parse_conn_inner(conn)
          limited(
            fn() { screen_bind_op(Key(db2, role, password), json, "") },
            30_000,
          )
        }
      }
    Keys -> {
      let auth = case
        h(headers, "neon-connection-string"),
        h(headers, "dleam-sig")
      {
        Ok(conn), _ -> conn_auth(conn)
        Error(_), Ok(sig) -> Company(body, sig)
        _, _ ->
          err(
            401,
            "unauthorized",
            "a connection string or a signature is required",
          )
      }
      limited(fn() { screen_keys(auth, json) }, 30_000)
    }
    Access -> {
      let auth = three_way_auth(headers, body)
      limited(fn() { screen_access(auth, json) }, 30_000)
    }
    Manage -> {
      let auth = three_way_auth(headers, body)
      limited(fn() { screen_manage(auth, json) }, 30_000)
    }
    IdpSql -> idp_sql_serve(headers, body, maps_put("db", db, json), opts)
    Password -> {
      let #(status, map) =
        screen_password(body, default(h(headers, "dleam-sig")))
      p(body_of(status, map))
    }
    Admin -> {
      let internal: Bool = cast(maps_get(atom("internal"), opts))
      let #(status, map) = case h(headers, "dleam-sig") {
        Error(_) ->
          screen_admin_token(
            default(h(headers, "dleam-admin-token")),
            body,
            internal,
          )
        Ok(sig) -> screen_admin_signed(body, sig)
      }
      p(body_of(status, map))
    }
    NotFound -> panic as "function_clause"
  }
}

/// access・manage の認証:接続文字列 → 当社の署名 → IdP の token
fn three_way_auth(headers: List(#(String, String)), body: String) -> Auth {
  case
    h(headers, "neon-connection-string"),
    h(headers, "dleam-sig"),
    h(headers, "authorization")
  {
    Ok(conn), _, _ -> conn_auth(conn)
    Error(_), Ok(sig), _ -> Company(body, sig)
    Error(_), Error(_), Ok("Bearer " <> token) -> Idp(token)
    _, _, _ ->
      err(
        401,
        "unauthorized",
        "a connection string, a signature or a bearer token is required",
      )
  }
}

/// /screen の応答を meter.request の result・sqlstate・limit_hit に写す(CHECK:result = 'limit' ⇔ limit_hit がある)
fn run_result(status: Int, map: Dynamic) -> #(String, String, String) {
  let name = case
    decode.run(
      maps_get_or(atom("error"), map, atom("undefined")),
      decode.string,
    )
  {
    Ok(s) -> s
    Error(_) -> ""
  }
  let code = fn() -> String { cast(maps_get_or(atom("code"), map, p(""))) }
  case status, name {
    200, _ -> #("ok", "", "")
    _, "postgres" -> #("pg_error", code(), "")
    _, "statement_timeout" -> #("limit", code(), "deadline")
    _, "response_too_large" -> #("limit", code(), "heap")
    _, "busy" -> #("busy", "", "")
    s, _ if s == 401 || s == 403 -> #("auth_failed", "", "")
    s, _ if s >= 400 && s < 500 -> #("bad_request", "", "")
    503, _ -> #("unavailable", "", "")
    _, _ -> #("internal", "", "")
  }
}

fn idp_auth(headers: List(#(String, String)), _db: String) -> Auth {
  case h(headers, "authorization") {
    Ok("Bearer " <> token) -> Idp(token)
    _ ->
      err(
        401,
        "unauthorized",
        "a connection string or a bearer token is required",
      )
  }
}

/// クエリのプロセスで走らせる(heap の上限と締め切りつき)。置く時は検査の process と台帳の書きを含むので長い
fn limited(f: fn() -> #(Int, Dynamic), timeout_ms: Int) -> Dynamic {
  let max_heap: Int =
    cast(maps_get(
      atom("max_heap_bytes"),
      persistent_term_get(
        atom("dleam_ws_conf"),
        amap([#("max_heap_bytes", p(134_217_728))]),
      ),
    ))
  case spawn_limited(fn() { f() }, timeout_ms, max_heap * 4) {
    Finished(#(status, map)) -> p(body_of(status, map))
    TimedOut(_) -> err(503, "unavailable", "the request took too long")
    HeapExceeded -> err(400, "too_large", "the request is too large to process")
    Crashed(_) -> err(503, "internal", "the request failed")
  }
}

// ---------------------------------------------------------------- 接続文字列(Neon-Connection-String と同じ形)

fn parse_conn_inner(conn: String) -> Result(#(String, String, String), Nil) {
  case uri_parse(conn) {
    Error(_) -> Error(Nil)
    Ok(m) ->
      case is_map(m) {
        False -> Error(Nil)
        True -> {
          let get = fn(k: String) {
            decode.run(
              maps_get_or(atom(k), m, atom("undefined")),
              decode.string,
            )
          }
          case get("scheme"), get("userinfo"), get("path") {
            Ok(scheme), Ok(ui), Ok("/" <> db)
              if scheme == "postgres" || scheme == "postgresql"
            ->
              case binary_split(ui, ":") {
                [user, pw] -> {
                  let r = pct(user)
                  let pass = pct(pw)
                  let d = pct(db)
                  case
                    list.all([r, pass, d], clean)
                    && r != ""
                    && d != ""
                    && pass != ""
                  {
                    True -> Ok(#(r, pass, d))
                    False -> Error(Nil)
                  }
                }
                _ -> Error(Nil)
              }
            _, _, _ -> Error(Nil)
          }
        }
      }
  }
}

/// postgres(ql)://<role>:<password>@<host>/<database>。role・password・database は percent-decode する。
/// 制御文字(NUL を含む)があれば error(/sql と同じ縛り)。-> {ok, Role, Password, Database} | error
pub fn parse_conn(conn: String) -> Dynamic {
  case parse_conn_inner(conn) {
    Ok(#(r, pw, d)) -> p(#(atom("ok"), r, pw, d))
    Error(_) -> atom("error")
  }
}

fn pct(b: String) -> String {
  percent_decode(b)
}

fn clean(b: String) -> Bool {
  !list.any(binary_to_list(b), fn(c) { c < 0x20 || c == 0x7f })
}
