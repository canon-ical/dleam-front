//// `POST /sql` の handler。1 HTTP 要求 = 1 クエリのプロセス。
////
//// 1. 本文を読み、Neon の形として解く(誤りは 400、`code` は空)
//// 2. 書ける primary を引く。他の台なら、その台の前段へ `Dleam-Forwarded: 1` を付けて丸ごと回す。
////    書ける primary が無ければ締め切りまで待ち、戻らなければ 503 + `Retry-After: 60`。
////    転送の header(`dleam-*`)は、相手の台の IP から来た要求でだけ受ける(他から来たものは読む前に落とす)
//// 3. 自分の台ならクエリのプロセスを起こし(heap の上限付き)、締め切りを過ぎたら外から kill する。
////    文がまだ走っていれば 400 `57014`(上限)。全文が済んで COMMIT の返事を待っていた(同期の受け手を待って
////    止まった COMMIT を含む)・プールや SCRAM の待ちで使い切ったなら、結果が分からない / DB に届かないので 503

import dleam/config.{type Config, type Limits}
import dleam/neon
import dleam/pg.{type ExecError, type StatementResult}
import dleam/ws
import gleam/bit_array
import gleam/bool
import gleam/bytes_tree
import gleam/http.{Get, Options, Post}
import gleam/http/request.{type Request}
import gleam/http/response.{type Response}
import gleam/int
import gleam/list
import gleam/option.{None, Some}
import gleam/result
import gleam/string
import logging
import mist.{type Connection, type ResponseData}

pub type Outcome {
  Outcome(
    status: Int,
    headers: List(#(String, String)),
    body: String,
    verdict: Verdict,
  )
}

/// 計量の記録(dleam_meter の meter.request)に書く結果の分類。空の文字列は「無し」。
/// result:ok | pg_error | limit | busy | throttled | unavailable | bad_request | auth_failed | internal | forwarded
///   (forwarded = 回した先の応答をそのまま返した。この台は client に返した側の列だけを書き、実行の列は回した先が書く)
/// result の throttled = テナントの書き込みの速さの上限で、実行せずに断った(503 + Retry-After)
/// limit_hit:deadline | statement_timeout | statement_wal | statement_cpu | request_bytes | response_bytes | heap | temp_file | wal_bytes
///   | daily_units | ddl_after_data | ddl_lane | bulk_lane | ddl_running
///   (statement_wal = 核の 1 文の WAL の上限の 53400、statement_cpu = 核の 1 文の CPU の上限の 57014。設計 39 の (2)・(3)。
///    deadline・statement_timeout は外側の網で、1 文の上限ではない)
///   (上限に当たった = 400。枠の待ちで断った busy(503)や、枠を待たされたが通った要求は上限に当たったと数えない)
///   (ddl_lane・bulk_lane・ddl_running は result = busy の 503 の分け:核の 53000 のうち、クラスタの DDL の列・一括の列の待ち切れ
///    (便 D2a・D2b)と、同じ DB の DDL の間の DML の断り(便 X7)。meter の CHECK が result = busy に縛る)
/// stmt_bytes:結果まで届いた文の応答 JSON の byte(順に)
pub type Verdict {
  Verdict(
    result: String,
    sqlstate: String,
    limit_hit: String,
    stmt_bytes: List(Int),
  )
}

fn verdict(result: String) -> Verdict {
  Verdict(result, "", "", [])
}

fn limit(sqlstate: String, hit: String) -> Verdict {
  Verdict("limit", sqlstate, hit, [])
}

type Route {
  Local
  Forward(url: String)
  Unavailable(reason: String)
}

/// 経路表の写し(dleam_route:admit/3)。要求の道では DO を引かない
type Admission {
  /// 表に無い・自分のクラスタが持ち主。token は走っている要求の表の印(済んだら leave)
  Owned(token: Token)
  /// 持ち主は他のクラスタ。その前段(mTLS の口)へ 1 段だけ回す
  Moved(cluster: String, url: String, version: Int)
  /// 柵(fenced)のまま締め切りを過ぎた(段 0 の移しの窓)。503 + Retry-After
  FenceTimeout(retry_after: Int)
  RouteUnavailable(reason: String)
  /// 2 つ以上のクラスタの設定で、写しを 1 度も引けていない(全要求)か、最後に版を確かめてから ping_ms × 6 を
  /// 超えた(表にあるテナント)。503 + Retry-After
  RouteStale(retry_after: Int, reason: String)
}

type Token

type Limited(a) {
  Finished(a)
  TimedOut(phase: Phase)
  HeapExceeded
  Crashed(reason: String)
}

/// 締め切りで kill したときに、クエリのプロセスがどこに居たか(dleam_exec:phase/1)
type Phase {
  /// プールの枠・SCRAM・書ける primary の確かめ
  Waiting
  /// 文が走っている
  Running
  /// 全文が済み、COMMIT か Sync の返事を待っている
  Committing
}

@external(erlang, "dleam_ffi", "route")
fn route(deadline_at: Int, wait: Bool) -> Route

@external(erlang, "dleam_ffi", "now_ms")
fn now_ms() -> Int

@external(erlang, "dleam_route", "admit")
fn admit(database: String, deadline_at: Int, kind: Kind) -> Admission

type Kind {
  Http
}

@external(erlang, "dleam_route", "leave")
fn leave(token: Token) -> Nil

@external(erlang, "dleam_route", "is_relay")
fn is_relay(ip: String) -> Bool

@external(erlang, "dleam_route", "host_refusal")
fn host_refusal(http_host: String, connection: String, database: String) -> Bool

@external(erlang, "dleam_route", "ensure_version")
fn ensure_version(version: Int, deadline_at: Int) -> Nil

@external(erlang, "dleam_route", "cluster")
fn route_cluster() -> String

@external(erlang, "dleam_route", "refusal_password")
fn refusal_password() -> String

@external(erlang, "dleam_route", "forward")
fn forward_cluster(
  url: String,
  headers: List(#(String, String)),
  body: BitArray,
  timeout_ms: Int,
) -> Result(#(Int, List(#(String, String)), BitArray), String)

/// DDL の接続で流れる要求(確かな DDL を 1 文でも含む。便 D2a、dleam_sqlkind)の締め切りを、DML の接続より延ばす ms(DDL を含まなければ 0)。
/// 引数は要求の文の SQL の列。role では決めない
@external(erlang, "dleam_ffi", "ddl_extra_ms")
fn ddl_extra_ms(sqls: List(String)) -> Int

@external(erlang, "dleam_ffi", "forward")
fn forward(
  url: String,
  headers: List(#(String, String)),
  body: BitArray,
  timeout_ms: Int,
) -> Result(#(Int, List(#(String, String)), BitArray), String)

@external(erlang, "dleam_meter", "begin_request")
fn meter_begin(headers: List(#(String, String))) -> String

@external(erlang, "dleam_meter", "set_request_bytes")
fn meter_request_bytes(bytes: Int) -> Nil

@external(erlang, "dleam_meter", "parsed")
fn meter_parsed(
  database: String,
  role: String,
  kind: String,
  statements: Int,
) -> Nil

@external(erlang, "dleam_meter", "forwarding")
fn meter_forwarding(url: String) -> Nil

@external(erlang, "dleam_meter", "forwarded_back")
fn meter_forwarded_back(authed: Bool) -> Nil

/// 予約名(Dleam 自身の database・role)か出口の role(`<database>_exit`)なら断る理由、そうでなければ ""
/// (dleam_reserved:sql_refusal/2)
@external(erlang, "dleam_reserved", "sql_refusal")
fn reserved_refusal(database: String, role: String) -> String

/// Free の 1 日の DU の上限に届いた DB か(dleam_du_cap、limits 便。計量の DB の meter.du_over を 10 秒ごとに読んだ組)
@external(erlang, "dleam_du_cap", "over")
fn du_over(database: String) -> Bool

@external(erlang, "dleam_du_cap", "message")
fn du_over_message() -> String

/// Free の 1 日 1 万 DU を使い切った DB の要求:400・SQLSTATE 53400(configuration_limit_exceeded)・retryable でない
/// (UTC の 0 時まで同じ答え)。上限に当たった要求は 400 の決まり(SPEC §1。driver は 400 の本文だけを code つきの誤りに読む)。
/// 認証の前に返すので記録は authed = false(DU に数えない)
fn daily_unit_limit() -> Outcome {
  Outcome(
    400,
    [],
    neon.render_front_error(du_over_message(), "53400", False),
    limit("53400", "daily_units"),
  )
}

@external(erlang, "dleam_ffi", "is_peer")
fn is_peer(ip: String) -> Bool

@external(erlang, "dleam_meter", "finish")
fn meter_finish(
  status: Int,
  result: String,
  sqlstate: String,
  limit_hit: String,
  response_bytes: Int,
  stmt_bytes: List(Int),
) -> Bool

/// 上限で切った要求が切るまでに使った DU(便 f0 r3)。接続のプロセスが pipeline の終わりまで受け、統計が読めたときだけ Some。
/// クエリのプロセスの中でも(応答の上限)、kill の後の handler でも(締め切り・heap、spawn_limited が終わりを待った後)読める
@external(erlang, "dleam_meter", "request_du")
fn request_du() -> option.Option(Int)

@external(erlang, "dleam_ffi", "spawn_limited")
fn spawn_limited(
  run: fn() -> a,
  timeout_ms: Int,
  max_heap_bytes: Int,
) -> Limited(a)

/// 回す要求に写す header
const forwarded_headers = [
  "neon-connection-string", "neon-raw-text-output", "neon-array-mode",
  "neon-batch-isolation-level", "neon-batch-read-only", "neon-batch-deferrable",
  "authorization",
]

/// クラスタの中で回すときに引き継ぐ経路表の印(他のクラスタから回されてきた要求を、もう一度クラスタの間で回さない)
const routed_headers = ["dleam-routed", "dleam-route-version"]

/// 他のクラスタの前段(mTLS の口の relay)から来た要求で読む header。ほかの dleam-* は読む前に落とす。
/// dleam-host は client が着いた台の Host(host の id を持ち主のクラスタで照らす)、dleam-request-id は回した側の
/// 要求の id(記録の行を結ぶ)、dleam-deadline-ms は回した側の締め切りの残り
const relay_headers = [
  "dleam-routed", "dleam-route-version", "dleam-host", "dleam-request-id",
  "dleam-deadline-ms",
]

/// クラスタの間で回すとき、回した側の締め切りの残りがこれを切っていたら回さずに 503(回した先で流れても、
/// 回した側が先に締め切りで 503 を返す ── 打ち直してよいと言った書き込みが通っている形を作らない)
const relay_min_ms = 500

/// 回した先に渡す締め切りの残りから引く ms(回した先の応答が、回した側の締め切りより前に届くように)
const relay_margin_ms = 200

/// 回した先の応答から写し返す header
const returned_headers = [
  "retry-after", "neon-batch-isolation-level", "neon-batch-read-only",
  "neon-batch-deferrable", "dleam-node",
]

pub fn handler(
  config: Config,
) -> fn(Request(Connection)) -> Response(ResponseData) {
  fn(req: Request(Connection)) {
    case stopping(), req.method, req.path {
      // 前段の止めの間(SIGTERM の後、dleam_signal。便 E1 r2、柏木 ゲート 2 P0-1):/v2 の上がりは 503 にせず 101 で受ける。
      // session は始まりで止めの間と見て、client の最初の message(startup)を受けてから FATAL 57P01 を返して閉じる(dleam_ws の stop_first_byte)。
      // 上がりの非 101 は t24 の classifyWire で reset_raw(bad)になる ── 入口(dleam-edge)が /v2 を 101 + FATAL に替えるのと同じ理由
      True, Get, "/v2" ->
        case ws.is_upgrade(req) {
          True -> ws.upgrade(req)
          False -> stopping_unavailable()
        }
      // ほかの要求は前段の 503 で断る。本文は読まないので接続を閉じる(close_header)
      True, _, _ -> stopping_unavailable()
      False, _, _ -> route_request(config, req)
    }
  }
}

fn stopping_unavailable() -> Response(ResponseData) {
  respond(
    Outcome(..unavailable("the front is shutting down"), headers: [
      #("retry-after", "60"),
      close_header,
    ]),
    "",
  )
}

@external(erlang, "dleam_signal", "stopping")
fn stopping() -> Bool

fn route_request(
  config: Config,
  req: Request(Connection),
) -> Response(ResponseData) {
  case req.method, req.path {
    Post, "/sql" -> sql(config, req)
    // Dleam App の画面の口(契約 2026-11-20_03 front 便。dleam_screen_http)。設定に ledger の節が無ければ 404
    Post, "/screen" -> screen(config, req)
    Post, "/screen/register" -> screen(config, req)
    Post, "/screen/admin" -> screen(config, req)
    Post, "/screen/meta" -> screen(config, req)
    Post, "/screen/bind" -> screen(config, req)
    Post, "/screen/keys" -> screen(config, req)
    // private 便:見せ方・招き・変更権・所有者の移し(Dleam Access)と、password の券を使う口(Worker)
    Post, "/screen/access" -> screen(config, req)
    Post, "/screen/password" -> screen(config, req)
    Post, "/screen/manage" -> screen(config, req)
    // remote 便(契約 2026-11-20_06):IdP の token で SQL を流す口。経路・台の回しは画面の口と同じ(dleam_screen_http → dleam_idp_sql)
    Post, "/idp/sql" -> screen(config, req)
    // 対話の取引の口(Neon の serverless driver の WebSocket と同じ口)。upgrade でない GET /v2 は下の 404
    Get, "/v2" ->
      case ws.is_upgrade(req) {
        True -> ws.upgrade(req)
        False -> not_found(False)
      }
    Options, "/sql" ->
      response.new(204)
      |> response.set_header("access-control-allow-origin", "*")
      |> response.set_header("access-control-allow-methods", "POST")
      |> response.set_header("access-control-allow-headers", "*")
      |> response.set_body(mist.Bytes(bytes_tree.new()))
    // 本文のある method(POST など)は本文を読まずに返す。接続を閉じる(下の close)
    method, _ -> not_found(method != Get)
  }
}

/// 本文を読まずに返す応答は `connection: close` を付ける。付けないと keep-alive のまま、あとから届いた本文が
/// 2 本目の要求として解かれる(要求の密輸)。mist はこの header で応答の後に接続を閉じる
const close_header = #("connection", "close")

fn not_found(close: Bool) -> Response(ResponseData) {
  respond(
    Outcome(
      404,
      case close {
        True -> [close_header]
        False -> []
      },
      neon.render_front_error("not found", "", False),
      verdict("bad_request"),
    ),
    "",
  )
}

@external(erlang, "dleam_screen_http", "serve")
fn screen_serve(
  path: String,
  headers: List(#(String, String)),
  body: BitArray,
  internal: Bool,
  relay: Bool,
  self_name: String,
) -> #(Int, List(#(String, String)), String)

/// 画面の口の header のうち、外の client が付けてよい `dleam-*`(署名・運用の token・MCP の client の名)
const screen_client_headers = ["dleam-sig", "dleam-admin-token", "dleam-client"]

/// `POST /screen*`。本文を読み、dleam_screen_http に渡す。他の台・他のクラスタの前段から来た要求だけが経路の header を持ち込める
/// (外の client の `dleam-forwarded` ほかは落とす ── /sql と同じ)。応答は JSON(CORS は付けない。Worker と置く側の口)
fn screen(config: Config, req: Request(Connection)) -> Response(ResponseData) {
  let peer_ip = case mist.get_connection_info(req.body) {
    Ok(info) -> mist.ip_address_to_string(info.ip_address)
    Error(_) -> ""
  }
  let internal = is_peer(peer_ip)
  let relay = is_relay(peer_ip)
  let headers =
    list.filter(req.headers, fn(h) {
      !string.starts_with(h.0, "dleam-")
      || internal
      || list.contains(screen_client_headers, h.0)
      || { relay && list.contains(relay_headers, h.0) }
    })
  let reply = case mist.read_body(req, 8_388_608 + 65_536) {
    Error(_) -> #(
      400,
      [close_header],
      "{\"ok\":false,\"error\":\"too_large\",\"message\":\"the body is too large or malformed\"}",
    )
    Ok(req2) ->
      screen_serve(
        req.path,
        headers,
        req2.body,
        internal,
        relay,
        config.self_name,
      )
  }
  let #(status, extra, body) = reply
  let base =
    response.new(status)
    |> response.set_header("content-type", "application/json")
    |> response.set_header("dleam-node", config.self_name)
  list.fold(extra, base, fn(r, h) { response.set_header(r, h.0, h.1) })
  |> response.set_body(mist.Bytes(bytes_tree.from_string(body)))
}

fn sql(config: Config, req: Request(Connection)) -> Response(ResponseData) {
  // 転送の header は相手の台の前段からだけ。外の client(cloudflared は 127.0.0.1 から来る)が付けたものは落とす。
  // 要求の id は client から受けた台が作る(外から付けた id で記録の行を重ねて消させない)
  let peer_ip = case mist.get_connection_info(req.body) {
    Ok(info) -> mist.ip_address_to_string(info.ip_address)
    Error(_) -> ""
  }
  // 他のクラスタの前段からの要求(経路表の mTLS の口の relay から来る)は、経路表の印だけを読む
  let req = case is_peer(peer_ip), is_relay(peer_ip) {
    True, _ -> req
    False, True ->
      request.Request(
        ..req,
        headers: list.filter(req.headers, fn(h) {
          !string.starts_with(h.0, "dleam-")
          || list.contains(relay_headers, h.0)
        }),
      )
    False, False ->
      request.Request(
        ..req,
        headers: list.filter(req.headers, fn(h) {
          !string.starts_with(h.0, "dleam-")
        }),
      )
  }
  // host の id の照らし(dleam_route:host_refusal/3)に HTTP の Host を渡す。client の dleam-* は上で落ちている。
  // 他の台・他のクラスタから回されてきた要求は、client が着いた台の Host を持ってくる(照らすのは書ける primary の台)
  let req = case list.key_find(req.headers, "dleam-host") {
    Ok(_) -> req
    Error(_) -> request.set_header(req, "dleam-host", req.host)
  }
  let forwarded =
    list.key_find(req.headers, "dleam-forwarded") == Ok("1")
    || list.key_find(req.headers, "dleam-routed") |> result.is_ok
  let id = meter_begin(req.headers)
  let deadline_at = now_ms() + config.limits.deadline_ms
  // 予約名の database・role と出口の role は、本文を読む前・認証の前に断る(接続文字列は header。読めなければ従来の道で断る)
  let outcome = case refuse_reserved(req.headers) {
    Some(outcome) -> outcome
    None -> read_and_handle(config, req, deadline_at, id)
  }
  // 回した要求は client に返した側の列だけ、回された要求は実行した側の列だけを書く(dleam_meter:finish/6)
  let authed =
    meter_finish(
      outcome.status,
      outcome.verdict.result,
      outcome.verdict.sqlstate,
      outcome.verdict.limit_hit,
      string.byte_size(outcome.body),
      outcome.verdict.stmt_bytes,
    )
  // 回した台に、認証が通ったかを返す(回した台の記録の行に、認証の前の要求の上限を掛けるため。client へは写さない)
  let outcome = case forwarded && authed {
    True ->
      Outcome(..outcome, headers: [#("dleam-authed", "1"), ..outcome.headers])
    False -> outcome
  }
  respond(outcome, id)
}

/// 本文を読み、口の形として解いて流す
fn read_and_handle(
  config: Config,
  req: Request(Connection),
  deadline_at: Int,
  id: String,
) -> Outcome {
  case mist.read_body(req, config.limits.max_request_bytes) {
    Error(mist.ExcessBody) -> {
      // 本文は読まずに断る。記録は上限 + 1(client の書いた Content-Length は使わない)
      meter_request_bytes(config.limits.max_request_bytes + 1)
      Outcome(
        400,
        [close_header],
        neon.render_front_error("dleam: request body too large", "54000", False),
        // 本文は認証の前に読む。このため上限に当たった要求はテナントに結べない(記録の database は NULL)
        limit("54000", "request_bytes"),
      )
    }
    Error(mist.MalformedBody) ->
      Outcome(
        400,
        [close_header],
        neon.render_front_error("dleam: malformed body", "", False),
        verdict("bad_request"),
      )
    Ok(req) -> {
      meter_request_bytes(bit_array.byte_size(req.body))
      handle(config, req.headers, req.body, deadline_at, id)
    }
  }
}

/// 接続文字列の database か role が予約名なら 400 `28000`。Postgres へは繋がず、password も見ない。
/// 記録(meter.request)は認証の前の要求として残る(result = auth_failed、database・role は NULL。認証が通っていない
/// 要求の上限と周期の数に乗る)
fn refuse_reserved(headers: List(#(String, String))) -> option.Option(Outcome) {
  case list.key_find(headers, "neon-connection-string") {
    Error(_) -> None
    Ok(connection) ->
      case neon.parse_connection_string(connection) {
        Error(_) -> None
        Ok(tenant) ->
          case reserved_refusal(tenant.database, tenant.role) {
            "" -> None
            message ->
              Some(Outcome(
                400,
                [close_header],
                neon.render_front_error(message, "28000", False),
                Verdict("auth_failed", "28000", "", []),
              ))
          }
      }
  }
}

pub fn handle(
  config: Config,
  headers: List(#(String, String)),
  body: BitArray,
  deadline_at: Int,
  request_id: String,
) -> Outcome {
  case neon.parse_request(headers, body) {
    // Neon が要求を読んで断るエラーは `neon:retryable: true` で来る(見本 bad_isolation・bad_password の 2 つとも)
    Error(message) ->
      Outcome(
        400,
        [],
        neon.render_front_error(message, "", True),
        verdict("bad_request"),
      )
    Ok(parsed) -> {
      let #(kind, statements) = case parsed.body {
        neon.Single(_) -> #("single", 1)
        neon.Batch(qs) -> #("batch", list.length(qs))
      }
      meter_parsed(parsed.tenant.database, parsed.tenant.role, kind, statements)
      // Free の 1 日の DU の上限(limits 便):回す前・実行の前に断る(回された先・他のクラスタの前段も同じ組を見る)
      use <- bool.guard(du_over(parsed.tenant.database), daily_unit_limit())
      // DDL を含む要求(DDL の接続で流れる)は、受付からの締め切りを長く取る(回す先への待ちもこの締め切りの内)。role では決めない
      let extra = ddl_extra_ms(request_sqls(parsed.body))
      let routed = list.key_find(headers, "dleam-routed") |> result.is_ok
      // 他のクラスタから回されてきた要求は、回した側の締め切りの残りと自分の締め切りの小さい方で流す
      // (回した側が締め切りで 503 を返した後に、こちらで commit しない)
      let deadline_at = case
        routed,
        list.key_find(headers, "dleam-deadline-ms") |> result.try(int.parse)
      {
        True, Ok(left) -> int.min(deadline_at + extra, now_ms() + left)
        _, _ -> deadline_at + extra
      }
      // 回した側の写しの版(印の無い要求は 0)
      let sender_version =
        list.key_find(headers, "dleam-route-version")
        |> result.try(int.parse)
        |> result.unwrap(0)
      // 回した側の写しの版に追いつく(回した側は新しい版で「持ち主はこちら」と読んだ)。host の id も追いついた写しで
      // 照らす(払い出した直後のテナントの id を、古い写しで「無い id」と断らない)
      case routed {
        True -> ensure_version(sender_version, deadline_at)
        False -> Nil
      }
      // host の id は、SCRAM を打つのと同じ所(持ち主のクラスタの書ける primary の台、in_cluster の Local)で照らす
      case admit(parsed.tenant.database, deadline_at, Http) {
        Owned(token) -> {
          let outcome =
            in_cluster(
              config,
              parsed,
              headers,
              body,
              deadline_at,
              extra,
              request_id,
            )
          leave(token)
          outcome
        }
        // 他のクラスタから回されてきた先も持ち主でない。回した側より新しい版を持っていなければ(回した側の方が
        // 新しいか同じ ── 版の伝わる途中)回し返さず 503。新しい版を持っている(回されてきて柵で待つ間に版が
        // 上がった)なら、その版を付けて新しい持ち主へ回す ── 版は回すたびに真に増えるので、回し続けることは無い
        Moved(_, _, version) if routed && version <= sender_version ->
          unavailable(
            "routed to a cluster that does not own the tenant (the route table is changing)",
          )
        Moved(_, url, version) ->
          pass_cluster(url, headers, body, deadline_at, version, request_id)
        FenceTimeout(retry_after) -> fenced(retry_after)
        RouteStale(retry_after, reason) -> stale_route(retry_after, reason)
        RouteUnavailable(reason) -> unavailable(reason)
      }
    }
  }
  |> with_node(config.self_name)
}

/// クラスタの中:書ける primary を引き、自分の台なら実行、他の台なら回す
fn in_cluster(
  config: Config,
  parsed: neon.Request,
  headers: List(#(String, String)),
  body: BitArray,
  deadline_at: Int,
  extra: Int,
  request_id: String,
) -> Outcome {
  let intra = list.key_find(headers, "dleam-forwarded") == Ok("1")
  // 回されてきた要求は待たない(待つのは回した側の締め切りの内)、回し返さない
  case route(deadline_at, !intra) {
    Unavailable(reason) -> unavailable(reason)
    Forward(_) if intra ->
      unavailable("forwarded to a node that is not the writable primary")
    Forward(url) ->
      pass_on(url, headers, body, deadline_at, request_id, config.self_name)
    Local -> execute(config, refuse_host(headers, parsed), deadline_at, extra)
  }
}

/// host の id(`<id>.<route.id_domain>`)が接続文字列の database に対応しなければ、SCRAM で必ず落ちる password に
/// 替えて流す。password 違いと同じ所(書ける primary の台)・同じ道(プール・SCRAM)を通るので、応答の status・本文・
/// header の値(dleam-node を含む)・記録・時間が password 違いと同じになる(id があるかを確かめる口を作らない)
fn refuse_host(
  headers: List(#(String, String)),
  parsed: neon.Request,
) -> neon.Request {
  let host = list.key_find(headers, "dleam-host") |> result.unwrap("")
  let connection =
    list.key_find(headers, "neon-connection-string") |> result.unwrap("")
  case host_refusal(host, connection, parsed.tenant.database) {
    False -> parsed
    True ->
      neon.Request(
        ..parsed,
        tenant: neon.Tenant(..parsed.tenant, password: refusal_password()),
      )
  }
}

/// 写しが古い・まだ無い(2 つ以上のクラスタの設定)。持ち主が替わったかもしれないので流さない
fn stale_route(retry_after: Int, reason: String) -> Outcome {
  Outcome(
    503,
    [#("retry-after", int.to_string(retry_after))],
    neon.render_front_error(
      "dleam: database unavailable: "
        <> reason
        <> "; retry after "
        <> int.to_string(retry_after)
        <> " s",
      "",
      True,
    ),
    verdict("unavailable"),
  )
}

/// 柵の間に締め切りを過ぎた(段 0 の移しの窓)
fn fenced(retry_after: Int) -> Outcome {
  Outcome(
    503,
    [#("retry-after", int.to_string(retry_after))],
    neon.render_front_error(
      "dleam: database unavailable: the tenant is being moved to another cluster; retry after "
        <> int.to_string(retry_after)
        <> " s",
      "",
      True,
    ),
    verdict("unavailable"),
  )
}

/// 持ち主のクラスタの前段(mTLS の口)へ 1 段だけ回す。印は dleam-routed(回した側のクラスタ)と、
/// 回した側の写しの版(受けた側が古ければ追いつく)。client の Host・要求の id・締め切りの残りも渡す
fn pass_cluster(
  url: String,
  headers: List(#(String, String)),
  body: BitArray,
  deadline_at: Int,
  version: Int,
  request_id: String,
) -> Outcome {
  let left = deadline_at - now_ms()
  case left < relay_min_ms {
    True ->
      unavailable(
        "the request deadline is too close to forward to the owner cluster",
      )
    False -> relay_cluster(url, headers, body, left, version, request_id)
  }
}

fn relay_cluster(
  url: String,
  headers: List(#(String, String)),
  body: BitArray,
  left: Int,
  version: Int,
  request_id: String,
) -> Outcome {
  let sent =
    list.filter(headers, fn(h) {
      list.contains(forwarded_headers, h.0) || h.0 == "dleam-host"
    })
    |> list.prepend(#("dleam-routed", route_cluster()))
    |> list.prepend(#("dleam-route-version", int.to_string(version)))
    |> list.prepend(#("dleam-request-id", request_id))
    |> list.prepend(#(
      "dleam-deadline-ms",
      int.to_string(left - relay_margin_ms),
    ))
  meter_forwarding(url)
  case forward_cluster(url, sent, body, left) {
    Ok(#(status, back, body)) -> {
      meter_forwarded_back(list.key_find(back, "dleam-authed") == Ok("1"))
      Outcome(
        status,
        list.filter(back, fn(h) { list.contains(returned_headers, h.0) }),
        bit_array.to_string(body) |> result.unwrap(""),
        verdict("forwarded"),
      )
    }
    Error(reason) -> unavailable("owner cluster front unreachable: " <> reason)
  }
}

/// 要求の文の SQL(Single は 1 つ、Batch は全部)
fn request_sqls(body: neon.Body) -> List(String) {
  case body {
    neon.Single(q) -> [q.sql]
    neon.Batch(qs) -> list.map(qs, fn(q) { q.sql })
  }
}

fn with_node(outcome: Outcome, node: String) -> Outcome {
  case list.key_find(outcome.headers, "dleam-node") {
    Ok(_) -> outcome
    Error(_) ->
      Outcome(..outcome, headers: [#("dleam-node", node), ..outcome.headers])
  }
}

fn execute(
  config: Config,
  req: neon.Request,
  deadline_at: Int,
  extra_ms: Int,
) -> Outcome {
  let limits = config.limits
  let #(statements, begin) = case req.body {
    neon.Single(q) -> #([#(q.sql, q.params)], None)
    neon.Batch(qs) -> #(
      list.map(qs, fn(q) { #(q.sql, q.params) }),
      Some(neon.begin_sql(req.batch)),
    )
  }
  let tenant = req.tenant
  let run = fn() {
    pg.execute(tenant.database, tenant.role, tenant.password, statements, begin)
    |> render(req, limits)
  }
  let deadline_ms = limits.deadline_ms + extra_ms
  case spawn_limited(run, deadline_at - now_ms(), limits.max_heap_bytes) {
    Finished(outcome) -> outcome
    TimedOut(Running) ->
      Outcome(
        400,
        [],
        neon.render_limit_error(
          "canceling statement due to request deadline ("
            <> int.to_string(deadline_ms)
            <> " ms)",
          "57014",
          request_du(),
        ),
        limit("57014", "deadline"),
      )
    TimedOut(Committing) ->
      unavailable(
        "the commit did not return before the request deadline (waiting for the synchronous standby); "
        <> "it may be committed locally but is not confirmed on the standby",
      )
    TimedOut(Waiting) ->
      unavailable(
        "the request deadline passed while waiting for a connection to the database",
      )
    HeapExceeded ->
      Outcome(
        400,
        [],
        neon.render_limit_error(
          "dleam: query process exceeded its memory limit",
          "54000",
          request_du(),
        ),
        limit("54000", "heap"),
      )
    Crashed(reason) -> {
      logging.log(logging.Error, "dleam: query process crashed: " <> reason)
      Outcome(
        500,
        [],
        neon.render_front_error("dleam: internal error", "", False),
        verdict("internal"),
      )
    }
  }
}

fn render(
  result: Result(List(StatementResult), ExecError),
  req: neon.Request,
  limits: Limits,
) -> Outcome {
  case result, req.body {
    Ok([single, ..]), neon.Single(_) -> {
      let body = neon.render_single(single, req.array_mode)
      Outcome(200, [], body, Verdict("ok", "", "", [string.byte_size(body)]))
    }
    Ok(results), neon.Batch(_) -> {
      let parts = neon.render_statements(results, req.array_mode)
      Outcome(
        200,
        neon.batch_response_headers(req.batch),
        neon.wrap_batch(parts),
        Verdict("ok", "", "", list.map(parts, string.byte_size)),
      )
    }
    Ok([]), neon.Single(_) ->
      Outcome(
        500,
        [],
        neon.render_front_error("dleam: no result", "", False),
        verdict("internal"),
      )
    Error(pg.Postgres(error)), _ -> postgres_outcome(error)
    Error(pg.Front(message, retryable)), _ ->
      // 前段が組む 400 は、テナントの password が合わない / 認可されないときだけ
      Outcome(
        400,
        [],
        neon.render_front_error(message, "", retryable),
        verdict("auth_failed"),
      )
    Error(pg.Busy), _ -> busy()
    Error(pg.Throttled(retry_after)), _ -> throttled(retry_after)
    Error(pg.DdlUnavailable), _ ->
      // 認証は通った。この台(この database)では DDL の口は使えない ── アプリの role で流すか、管理の経路を使う
      Outcome(
        400,
        [],
        neon.render_front_error(
          "dleam: the DDL role is not available on this node: no database-level WAL rate limit is in effect inside Postgres (dleam.wal_rate)",
          "",
          False,
        ),
        verdict("bad_request"),
      )
    Error(pg.Unavailable(reason)), _ -> unavailable(reason)
    Error(pg.WalLimit(bytes)), _ ->
      Outcome(
        400,
        [],
        neon.render_front_error(
          "dleam: request generated more than "
            <> int.to_string(limits.max_wal_bytes)
            <> " bytes of WAL (canceled at "
            <> int.to_string(bytes)
            <> " bytes); the transaction was rolled back",
          "54000",
          False,
        ),
        limit("54000", "wal_bytes"),
      )
    Error(pg.ResponseTooLarge(bytes)), _ ->
      Outcome(
        400,
        [],
        neon.render_limit_error(
          "dleam: response exceeded "
            <> int.to_string(limits.max_response_bytes)
            <> " bytes (stopped at "
            <> int.to_string(bytes)
            <> " bytes of DataRow)",
          "54000",
          request_du(),
        ),
        limit("54000", "response_bytes"),
      )
  }
}

/// 核の 1 文の WAL の上限(53400)の文言に入る GUC の名(設計 39 の (2))
const statement_wal_marker = "dleam.statement_wal_limit"

/// 核の 1 文の CPU の上限(57014)の文言(設計 39 の (3)。`statement timeout` の字を含まない)
const statement_cpu_marker = "statement CPU time limit"

/// 核の「接続違い」(E2、設計 39 の (3))の文言の頭。DDL の接続で流しても核がこれを返した時(2 度目の E2。前段の誤り)の分類に使う
const ddl_join_marker = "DDL cannot join a transaction"

/// 核のクラスタの DDL の列の待ち切れ(53000、設計 39 の (4))の文言の頭
const ddl_lane_marker = "the cluster's DDL lane is busy"

/// 核のクラスタの一括の列(client と流す COPY)の待ち切れ(53000、設計 39 の (4)「一括の列」、便 D2b)の文言の頭
const bulk_lane_marker = "the cluster's bulk copy lane is busy"

/// 同じ DB の DDL の間に、核が DML の接続の文を断る 53000(契約 2026-12-08_05、核 X6)の文言の頭。DDL がクラスタの 1 本を取った後に
/// 来た新しい文と、走っていて 1000ms を限りに取り消された文が同じ文言(役員 12-09「先着順。先にDDLが着いたのなら、
/// あとからきたDMLはDDLが終わるまで503。どんなに遅くても1000ms以内にDDLに入る。」)
const ddl_running_marker = "dleam: database busy: this database is running DDL"

/// 上の文言の頭を Erlang の側へ(`dleam_exec:ddl_evict/2`)。核は同じ頭の FATAL 53000 で DDL を塞ぐ DML の session を終わらせる(便 X8)
pub fn ddl_running_head() -> String {
  ddl_running_marker
}

fn ddl_lane_busy(error: pg.PgError) -> Bool {
  error.code == "53000" && string.starts_with(error.message, ddl_lane_marker)
}

fn ddl_running(error: pg.PgError) -> Bool {
  error.code == "53000" && string.starts_with(error.message, ddl_running_marker)
}

/// Postgres のエラーの応答。クラスタの DDL の列の待ち切れと、同じ DB の DDL の間の DML の断り(どちらも核の 53000)は、
/// 送り直せば通りうるので上限(400)でなく 503 + Retry-After。ほかは 400(Postgres のエラーそのもの)
pub fn postgres_outcome(error: pg.PgError) -> Outcome {
  case ddl_lane_busy(error), ddl_running(error) {
    True, _ -> ddl_lane_busy_outcome()
    _, True -> ddl_running_outcome(error.message)
    _, _ ->
      Outcome(400, [], neon.render_pg_error(error), postgres_verdict(error))
  }
}

/// 同じ DB の DDL の間の DML の断り:503 + Retry-After 1・`code` は空・文言は核のまま・retryable。
/// 記録は result = busy・limit_hit = ddl_running
fn ddl_running_outcome(message: String) -> Outcome {
  Outcome(
    503,
    [#("retry-after", "1")],
    neon.render_front_error(message, "", True),
    Verdict("busy", "53000", "ddl_running", []),
  )
}

/// クラスタの DDL の列の待ち切れ:503 + Retry-After 60・`code` は空・retryable。記録は result = busy・limit_hit = ddl_lane
fn ddl_lane_busy_outcome() -> Outcome {
  Outcome(
    503,
    [#("retry-after", "60")],
    neon.render_front_error(
      "dleam: database busy: another database on this cluster is running DDL (the cluster runs one DDL statement at a time)",
      "",
      True,
    ),
    Verdict("busy", "53000", "ddl_lane", []),
  )
}

/// Postgres のエラーのうち、設定した上限に当たったもの(statement_timeout・temp_file_limit と、核の 1 文の WAL・CPU の上限)は
/// 上限に数える。文言で分ける(核の 53400・57014 は Postgres のエラーそのもので、番号は temp_file_limit・statement_timeout と同じ)。
/// 57014 でも、利用者の cancel(`canceling statement due to user request`)は上限ではない
pub fn postgres_verdict(error: pg.PgError) -> Verdict {
  case error.code {
    "57014" ->
      case string.contains(error.message, statement_cpu_marker) {
        True -> limit("57014", "statement_cpu")
        False ->
          case string.contains(error.message, "statement timeout") {
            True -> limit("57014", "statement_timeout")
            False -> Verdict("pg_error", "57014", "", [])
          }
      }
    "53400" ->
      case string.contains(error.message, statement_wal_marker) {
        True -> limit("53400", "statement_wal")
        False ->
          case string.contains(error.message, "temp_file_limit") {
            True -> limit("53400", "temp_file")
            False -> Verdict("pg_error", "53400", "", [])
          }
      }
    // 核の「接続違い」:DDL の接続でも返った(前段が DDL を DML の接続へ流した = 前段の誤り。/sql は DML の接続の 1 度目の E2 を
    // 丸ごと DDL の接続で流し直すので、ここへ来るのは 2 度目)。400・`ddl_after_data`
    "25001" ->
      case string.starts_with(error.message, ddl_join_marker) {
        True -> limit("25001", "ddl_after_data")
        False -> Verdict("pg_error", "25001", "", [])
      }
    // クラスタの DDL の列の待ち切れ(/sql は 503。記録は busy・ddl_lane)と、同じ DB の DDL の間の DML の断り(503、
    // busy・ddl_running)。ほかの 53000 は今のまま 400(pg_error)
    "53000" ->
      case
        string.starts_with(error.message, ddl_lane_marker),
        string.starts_with(error.message, bulk_lane_marker)
      {
        True, _ -> Verdict("busy", "53000", "ddl_lane", [])
        // 一括の列の待ち切れ(便 D2b。/sql は COPY の data を流せないので普段は来ない。分けは DDL の列と別の `bulk_lane`)
        _, True -> Verdict("busy", "53000", "bulk_lane", [])
        _, _ ->
          case ddl_running(error) {
            True -> Verdict("busy", "53000", "ddl_running", [])
            False -> Verdict("pg_error", "53000", "", [])
          }
      }
    code -> Verdict("pg_error", code, "", [])
  }
}

/// 枠の待ちで断った:上限に当たった(400)ではなく、DB に届かない側(503)として数える
fn busy() -> Outcome {
  Outcome(
    503,
    [#("retry-after", "60")],
    neon.render_front_error(
      "dleam: database unavailable: tenant is busy",
      "",
      True,
    ),
    verdict("busy"),
  )
}

/// テナントが書き込みの速さの枠を使い切った:実行せずに 503 + Retry-After(枠が戻るまでの秒)。他のテナントには掛けない。
/// 断るのは認証の後(dleam_exec)。認証していない呼び手には、その database が最近 WAL を多く出したことを見せない
fn throttled(retry_after: Int) -> Outcome {
  Outcome(
    503,
    [#("retry-after", int.to_string(retry_after))],
    neon.render_front_error(
      "dleam: tenant generated too much WAL recently; retry after "
        <> int.to_string(retry_after)
        <> " s",
      "",
      True,
    ),
    verdict("throttled"),
  )
}

/// DB に届かない:503 + Retry-After: 60(yumemi はこれを upstream_unavailable の 503 に写す)
fn unavailable(reason: String) -> Outcome {
  Outcome(
    503,
    [#("retry-after", "60")],
    neon.render_front_error("dleam: database unavailable: " <> reason, "", True),
    verdict("unavailable"),
  )
}

fn pass_on(
  url: String,
  headers: List(#(String, String)),
  body: BitArray,
  deadline_at: Int,
  request_id: String,
  self_name: String,
) -> Outcome {
  let routed = list.key_find(headers, "dleam-routed") |> result.is_ok
  let sent =
    list.filter(headers, fn(h) {
      list.contains(forwarded_headers, h.0)
      || list.contains(routed_headers, h.0)
      || h.0 == "dleam-host"
    })
    // 他のクラスタから回されてきた要求は、締め切りの残りも primary の台へ渡す(回した側より後に commit しない)
    |> fn(hs) {
      case routed {
        True -> [
          #(
            "dleam-deadline-ms",
            int.to_string(int.max(0, deadline_at - now_ms() - relay_margin_ms)),
          ),
          ..hs
        ]
        False -> hs
      }
    }
    |> list.prepend(#("dleam-forwarded", "1"))
    |> list.prepend(#("dleam-forwarded-from", self_name))
    |> list.prepend(#("dleam-request-id", request_id))
  meter_forwarding(url)
  case forward(url, sent, body, deadline_at - now_ms()) {
    Ok(#(status, back, body)) -> {
      meter_forwarded_back(list.key_find(back, "dleam-authed") == Ok("1"))
      Outcome(
        status,
        list.filter(back, fn(h) { list.contains(returned_headers, h.0) }),
        bit_array.to_string(body) |> result.unwrap(""),
        verdict("forwarded"),
      )
    }
    Error(reason) -> unavailable("primary front unreachable: " <> reason)
  }
}

fn respond(outcome: Outcome, request_id: String) -> Response(ResponseData) {
  let base =
    response.new(outcome.status)
    |> response.set_header("content-type", "application/json")
    |> response.set_header("access-control-allow-origin", "*")
  let base = case request_id {
    "" -> base
    id -> response.set_header(base, "dleam-request-id", id)
  }
  list.fold(outcome.headers, base, fn(r, h) { response.set_header(r, h.0, h.1) })
  |> response.set_body(mist.Bytes(bytes_tree.from_string(outcome.body)))
}
