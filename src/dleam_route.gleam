//// 経路表の写し(便 dleam-r1-route、契約は docs/route-contract.md、設計は tech 08 の「移す」の節)。
////
//// 前段は経路表(Durable Object)の写しを手元の ETS に持ち、要求の道の上では DO を引かない。写しは
////   - 起動時:キャッシュのファイル(route.cache_path、必須)を読み、DO から since=<版> の差分を 1 回引く。
////     キャッシュが無ければ、DO を締め切り(route.initial_fetch_ms、既定 10 秒)つきで 1 回同期で引いてから要求を受ける
////   - 押し出し:DO への hibernation の WebSocket(/v1/watch)。版が変わると DO が差分を送る
////   - 控え:WebSocket が切れている間だけ、route.poll_ms(既定 60 秒)ごとに GET /v1/table?since=<版>。
////     WebSocket が切れた(pong が ping_ms × 3 来ない)ら、すぐ 1 回引く
//// で更新する。表に無い database は今のクラスタのもの(今の振る舞いのまま)。
////
//// クラスタの一覧と口(便 R2、設計 27-router の (2)):DO の差分・全表・押し出しに載る `clusters`
//// ([{name, region, front_url}])を写しと一緒に持ち(キャッシュにも書く)、他のクラスタへ回す口はそこから引く。
//// front_url が null のクラスタ(DO のクラスタの表が空で var の初めの値で回っている間)と、押し出しが 1 度も届いていない
//// 間は、設定の route.clusters を初めの値として使う。クラスタを足しても前段の deploy も起こし直しも要らない。
////
//// 写しの古さ(便 dleam-r1b、柏木 P1-1。便 R2 で柵の行だけに狭めた、設計 27-router の (3)):自分の外のクラスタがある
//// (2 つ以上のクラスタ)とき
////   - 写しを 1 度も引けていない(キャッシュも無い)間は、全要求に 503 + Retry-After を返し、1 秒ごとに引き直す。
////     クラスタの間の口(route.listen、ROUTE_PEER=on)を持つ前段は、設定のクラスタが自分だけでもこれをする(r2 の P1-3)
////   - DO から最後に版を確かめた時刻(差分・全表・pong を受けた時刻、キャッシュにも残す)から ping_ms × 6 を超えたら、
////     最後の写しで柵の立っていた(移しの最中の)テナントだけに 503 + Retry-After。それ以外の行は最後の写しのまま回す。
////     古い写しで古いクラスタへ書かせない守りは PG の側(柵の段の NOLOGIN・CONNECT の外し・backend の切りと、
////     版上げの後の close_old)が持つ
//// 1 つのクラスタでは見ない(引けない間は最後の写しで振る)。
////
//// 証明書(便 R2、M-1c3 の P1-7):クラスタの間の mTLS の証明書・鍵・CA(route.tls)は、file の更新の時刻と大きさが
//// 替わったら読み直す。前段を起こし直さずに、新しい接続(受けの handshake・回しの接続)から新しい証明書を使う。
////
//// 世代(便 dleam-r1b、柏木 P1-3):DO の表は世代の id を持つ。写しと違う世代の表(作り直した空の DO)は受けず、
//// 最後の写しで振り続けて `dleam notify:` を出す。import で同じ世代を戻した DO の表は受ける。
////
//// 状態は 3 つ(クラスタから見た形):owned(持ち主で流す)、fenced(持ち主だが新しい要求を待たせる)、
//// moved(持ち主でない、持ち主のクラスタの前段へ 1 段だけ回す)。
////
//// 柵:自分のクラスタが持ち主で fenced になったら、走っている要求(HTTP の要求・/v2 の session)の終わりを待ち、
//// route.fence_cancel_ms(既定 2 秒)を超えたら文を cancel し、/v2 の session を閉じる。全部が終わったら、
//// 書ける primary の台の前段が DO に fence-ack を返す。DO は ack の無い柵の持ち主を付け替えない。
////
//// 走っている要求の数え方:要求は表を引く「前に」自分を走っている表(?INF)に入れ、引いた結果が fenced なら抜ける。
//// 柵を立てる側は表を fenced に替えて「から」走っている表を読む。このため柵の後に owned と読んだ要求は
//// 無く、owned と読んだ要求は必ず drainer に見える(順の保証は ETS の 1 操作ごとの原子性)。

import gleam/bit_array
import gleam/dict.{type Dict}
import gleam/dynamic.{type Dynamic}
import gleam/dynamic/decode
import gleam/erlang/atom.{type Atom}
import gleam/erlang/process.{type Pid}
import gleam/int
import gleam/list
import gleam/result
import gleam/string

// ---------------------------------------------------------------- 項の形(Erlang と同じ項になる型)

/// `none` / `null` / `undefined` の atom
type Nothing {
  None
}

type Null {
  Null
}

type Undefined {
  Undefined
}

/// 写しの表(ETS)の名
type EtsName {
  DleamRouteTab
  DleamRouteIds
  DleamRouteInflight
  DleamRouteRunning
}

type PKey {
  DleamRouteConf
  DleamRouteOn
  DleamRouteStarted
}

/// 設定の map(atom の key)。conf/3 の返す形
pub type ConfKey {
  Table
  Key
  Cluster
  Clusters
  PollMs
  PingMs
  InitialFetchMs
  StaleRetryAfterS
  CachePath
  IdDomain
  FenceCancelMs
  RetryAfterS
  RelayIp
  Inbound
  RelayTo
  Tls
}

type Conf =
  Dict(ConfKey, Dynamic)

type TlsKey {
  Certfile
  Keyfile
  Cacertfile
}

/// 写しの行の state の atom。fenced だけ見分ける(owned・moved はそのまま通す)
type RowState {
  Fenced
}

/// 要求の種類(session の口は ws | tcp)
pub type Kind {
  Http
  Ws
  Drop
  Tcp
}

/// admit / ws_admit の返す項。ws_admit は Owned の代わりに Local、Unavailable を返す
pub type Admission {
  Owned(token: Dynamic)
  Moved(cluster: String, url: String, version: Int)
  FenceTimeout(retry_after_s: Int)
  RouteUnavailable(reason: String)
  RouteStale(retry_after_s: Int, reason: String)
  Local
  Unavailable(reason: String)
}

pub type Applied {
  Applied
  Stale
  OtherGeneration
}

type Lookup {
  Absent
  Mine(state: RowState, fence_id: Dynamic)
  Elsewhere(owner: String)
}

type TenantId {
  TId(String)
  Malformed
  NotUnder
}

pub type SessionKey {
  Id
  From
  Version
  Iface
  Host
}

type Transport {
  Ssl
  GenTcp
}

type Frame {
  Frame(op: Int, payload: BitArray, rest: BitArray)
  More
}

type WsMsg {
  DleamWsFenced
  DleamWsFenceKill
}

type Relay {
  SslData(BitArray)
  TcpData(BitArray)
  SslClosed
  TcpClosed
  SslError
  TcpError
}

type RouteConfigError {
  RouteConfig(String)
}

type TlsError {
  NoCertificate
  KeyDoesNotMatchCertificate
}

type TimeUnit {
  Millisecond
}

type HexCase {
  Lowercase
}

type HttpsScheme {
  Https
}

type Me {
  DleamRoute
  DleamRouteSup
}

/// gen_server に届くメッセージ(cast・info)
type Msg {
  Fetch
  Poll
  Confirmed
  Fetched
  Diff(Dynamic)
  WsUp(Bool)
  Acked(Dynamic)
  Exit(Pid, Dynamic)
}

pub type Reply(s) {
  Reply(Atom, s)
  // gen_server が受ける形は {noreply, St}。名を NoReply にすると {no_reply, St} になり、gen_server が bad_return_value で落ちる
  Noreply(s)
}

pub type State {
  State(
    conf: Conf,
    ws: Pid,
    ws_up: Bool,
    acked: Dict(Dynamic, Bool),
    draining: Dict(Dynamic, Pid),
    fetching: Bool,
    saved_at: Int,
  )
}

// ---------------------------------------------------------------- 外の関数

@external(erlang, "gleam_stdlib", "identity")
fn coerce(a: a) -> b

fn dyn(a: a) -> Dynamic {
  coerce(a)
}

@external(erlang, "ets", "lookup")
fn ets_lookup(t: EtsName, k: k) -> List(r)

@external(erlang, "ets", "insert")
fn ets_insert(t: EtsName, row: r) -> Bool

@external(erlang, "ets", "insert_new")
fn ets_insert_new(t: EtsName, row: r) -> Bool

@external(erlang, "ets", "delete")
fn ets_delete(t: EtsName, k: k) -> Bool

@external(erlang, "ets", "delete_all_objects")
fn ets_delete_all(t: EtsName) -> Bool

@external(erlang, "ets", "tab2list")
fn ets_tab2list(t: EtsName) -> List(r)

@external(erlang, "ets", "whereis")
fn ets_whereis(t: EtsName) -> Dynamic

@external(erlang, "dleam_route_ffi", "new_read")
fn new_read(t: EtsName) -> Dynamic

@external(erlang, "dleam_route_ffi", "new_ordered")
fn new_ordered(t: EtsName) -> Dynamic

@external(erlang, "dleam_route_ffi", "new_write")
fn new_write(t: EtsName) -> Dynamic

@external(erlang, "dleam_route_ffi", "clear_rows")
fn clear_rows() -> Int

@external(erlang, "dleam_route_ffi", "tenant_rows")
fn tenant_rows() -> List(#(String, String, RowState, Dynamic, String, Dynamic))

@external(erlang, "dleam_route_ffi", "live_entries")
fn live_entries(db: String) -> List(List(Dynamic))

@external(erlang, "dleam_route_ffi", "run_conns")
fn run_conns(db: String) -> List(List(Dynamic))

@external(erlang, "dleam_route_ffi", "try_run")
fn try_run(f: fn() -> a) -> Result(a, #(Dynamic, Dynamic))

@external(erlang, "dleam_route_ffi", "spawn_plain")
fn spawn_plain(f: fn() -> a) -> Pid

@external(erlang, "dleam_route_ffi", "spawn_linked")
fn spawn_linked(f: fn() -> a) -> Pid

@external(erlang, "dleam_route_ffi", "catch_any")
fn catch_any(f: fn() -> a) -> Dynamic

@external(erlang, "dleam_route_ffi", "key_matches")
fn key_matches(cert_der: BitArray, key_entry: Dynamic) -> Bool

@external(erlang, "persistent_term", "get")
fn pt_get(k: PKey) -> v

@external(erlang, "persistent_term", "get")
fn pt_get_or(k: PKey, default: d) -> v

@external(erlang, "persistent_term", "put")
fn pt_put(k: PKey, v: v) -> Atom

@external(erlang, "erlang", "monotonic_time")
fn monotonic_time(u: TimeUnit) -> Int

@external(erlang, "erlang", "system_time")
fn system_time(u: TimeUnit) -> Int

@external(erlang, "erlang", "make_ref")
fn make_ref() -> Dynamic

@external(erlang, "erlang", "send")
fn send(to: Pid, msg: m) -> m

@external(erlang, "erlang", "send_after")
fn send_after(ms: Int, to: Pid, msg: m) -> Dynamic

@external(erlang, "erlang", "is_atom")
fn is_atom(d: Dynamic) -> Bool

@external(erlang, "erlang", "error")
fn raise_error(reason: r) -> a

@external(erlang, "erlang", "raise")
fn raise(class: Dynamic, reason: Dynamic, stack: List(Dynamic)) -> a

@external(erlang, "erlang", "element")
fn element(n: Int, tuple: Dynamic) -> Dynamic

@external(erlang, "erlang", "binary_to_list")
fn binary_to_list(b: String) -> List(Int)

@external(erlang, "erlang", "list_to_binary")
fn list_to_binary(l: List(Int)) -> String

@external(erlang, "erlang", "binary_to_integer")
fn binary_to_integer(b: BitArray) -> Int

@external(erlang, "erlang", "binary_to_existing_atom")
fn to_existing_atom(s: String) -> RowState

@external(erlang, "erlang", "iolist_to_binary")
fn iolist_to_binary(d: Dynamic) -> String

@external(erlang, "erlang", "exit")
fn exit_pid(pid: Pid, reason: Atom) -> Bool

@external(erlang, "binary", "part")
fn binary_part(b: String, start: Int, len: Int) -> String

@external(erlang, "binary", "part")
fn bits_part(b: BitArray, start: Int, len: Int) -> BitArray

@external(erlang, "binary", "split")
fn bits_split(b: BitArray, sep: BitArray) -> List(BitArray)

@external(erlang, "binary", "split")
fn bits_split_global(
  b: BitArray,
  sep: BitArray,
  opts: List(Atom),
) -> List(BitArray)

@external(erlang, "binary", "encode_hex")
fn encode_hex(b: BitArray, c: HexCase) -> String

@external(erlang, "crypto", "strong_rand_bytes")
fn strong_rand_bytes(n: Int) -> BitArray

@external(erlang, "crypto", "hash")
fn crypto_hash(alg: Atom, data: List(BitArray)) -> BitArray

@external(erlang, "json", "decode")
fn json_decode(b: BitArray) -> Dynamic

@external(erlang, "json", "encode")
fn json_encode(d: Dynamic) -> Dynamic

@external(erlang, "maps", "get")
fn mget(k: k, m: Dynamic, default: d) -> Dynamic

@external(erlang, "maps", "get")
fn mget_strict(k: k, m: Dynamic) -> Dynamic

@external(erlang, "maps", "put")
fn mput(k: k, v: v, m: Dynamic) -> Dynamic

@external(erlang, "file", "read_file")
fn file_read(path: String) -> Result(BitArray, Dynamic)

@external(erlang, "file", "write_file")
fn file_write(path: String, data: Dynamic) -> Dynamic

@external(erlang, "file", "rename")
fn file_rename(from: String, to: String) -> Dynamic

@external(erlang, "uri_string", "parse")
fn uri_parse(u: String) -> Dynamic

@external(erlang, "unicode", "characters_to_binary")
fn characters_to_binary(d: Dynamic) -> String

@external(erlang, "inet", "parse_address")
fn inet_parse_address(l: List(Int)) -> Result(Dynamic, Dynamic)

@external(erlang, "inet", "ntoa")
fn inet_ntoa(ip: Dynamic) -> Dynamic

@external(erlang, "io_lib", "format")
fn io_format(fmt: String, args: List(Dynamic)) -> Dynamic

@external(erlang, "lists", "flatten")
fn flatten(d: Dynamic) -> Dynamic

@external(erlang, "logger", "notice")
fn log_notice(fmt: String, args: List(Dynamic)) -> Dynamic

@external(erlang, "logger", "warning")
fn log_warning(fmt: String, args: List(Dynamic)) -> Dynamic

@external(erlang, "logger", "warning")
fn log_warning_chars(msg: Dynamic) -> Dynamic

@external(erlang, "logger", "error")
fn log_error(fmt: String, args: List(Dynamic)) -> Dynamic

@external(erlang, "gen_server", "cast")
fn gen_cast(to: p, msg: Dynamic) -> Atom

@external(erlang, "gen_server", "start_link")
fn gen_start_link(
  name: #(Atom, Me),
  module: Me,
  arg: Conf,
  opts: List(Atom),
) -> Dynamic

@external(erlang, "supervisor", "start_link")
fn sup_start_link(m: Me, arg: Conf) -> Result(Pid, Dynamic)

@external(erlang, "httpc", "request")
fn httpc_request(
  method: Atom,
  request: r,
  http_opts: List(Dynamic),
  opts: List(Dynamic),
  profile: Me,
) -> Result(
  #(#(Dynamic, Int, Dynamic), List(#(List(Int), List(Int))), BitArray),
  Dynamic,
)

@external(erlang, "inets", "start")
fn inets_start(kind: Atom, opts: List(Dynamic)) -> Result(Dynamic, Dynamic)

@external(erlang, "application", "ensure_all_started")
fn ensure_all_started(apps: List(Atom)) -> Result(Dynamic, Dynamic)

@external(erlang, "public_key", "cacerts_get")
fn cacerts_get() -> Dynamic

@external(erlang, "public_key", "pkix_verify_hostname_match_fun")
fn hostname_match_fun(scheme: HttpsScheme) -> Dynamic

@external(erlang, "public_key", "pem_decode")
fn pem_decode(pem: BitArray) -> List(#(Atom, BitArray, Dynamic))

@external(erlang, "ssl", "listen")
fn ssl_listen(port: Int, opts: List(Dynamic)) -> Result(Dynamic, Dynamic)

@external(erlang, "ssl", "transport_accept")
fn ssl_accept(l: Dynamic) -> Result(Dynamic, Dynamic)

@external(erlang, "ssl", "controlling_process")
fn ssl_controlling_process(s: Dynamic, pid: Pid) -> Dynamic

@external(erlang, "ssl", "handshake")
fn ssl_handshake(
  s: Dynamic,
  opts: List(Dynamic),
  timeout: Int,
) -> Result(Dynamic, Dynamic)

@external(erlang, "ssl", "setopts")
fn ssl_setopts(s: Dynamic, opts: List(Dynamic)) -> Dynamic

@external(erlang, "ssl", "peername")
fn ssl_peername(s: Dynamic) -> Result(#(Dynamic, Int), Dynamic)

@external(erlang, "ssl", "close")
fn ssl_close(s: Dynamic) -> Dynamic

@external(erlang, "ssl", "send")
fn ssl_send(s: Dynamic, data: BitArray) -> Dynamic

@external(erlang, "ssl", "recv")
fn ssl_recv(s: Dynamic, len: Int, timeout: Int) -> Result(BitArray, Dynamic)

@external(erlang, "ssl", "connect")
fn ssl_connect(
  host: List(Int),
  port: Int,
  opts: List(Dynamic),
  timeout: Int,
) -> Result(Dynamic, Dynamic)

@external(erlang, "gen_tcp", "connect")
fn tcp_connect(
  host: List(Int),
  port: Int,
  opts: List(Dynamic),
  timeout: Int,
) -> Result(Dynamic, Dynamic)

@external(erlang, "gen_tcp", "close")
fn tcp_close(s: Dynamic) -> Dynamic

@external(erlang, "gen_tcp", "send")
fn tcp_send(s: Dynamic, data: BitArray) -> Dynamic

@external(erlang, "gen_tcp", "recv")
fn tcp_recv(s: Dynamic, len: Int, timeout: Int) -> Result(BitArray, Dynamic)

@external(erlang, "epgsql", "cancel")
fn epgsql_cancel(c: Dynamic) -> Dynamic

@external(erlang, "dleam_engine", "set_conf")
fn engine_set_conf(e: Dynamic) -> Dynamic

@external(erlang, "dleam_engine", "parse")
fn engine_parse(v: Dynamic) -> Dynamic

@external(erlang, "dleam_engine", "conf")
fn engine_conf() -> Dynamic

@external(erlang, "dleam_engine", "get")
fn engine_get() -> Dynamic

@external(erlang, "dleam_engine", "set")
fn engine_set(e: Dynamic) -> Dynamic

@external(erlang, "dleam_role", "set_source")
fn role_set_source(v: Dynamic) -> Dynamic

@external(erlang, "dleam_role", "set_ttl")
fn role_set_ttl(v: Dynamic) -> Dynamic

@external(erlang, "dleam_probe", "route")
fn probe_route(now: Int) -> Dynamic

@external(erlang, "dleam_ws", "start_routed")
fn ws_start_routed(
  s: Dynamic,
  id: BitArray,
  from: BitArray,
  v: Int,
  rest: BitArray,
  host: BitArray,
  iface: Kind,
) -> Dynamic

// ---------------------------------------------------------------- 小さい道具

fn tag(name: String) -> Atom {
  atom.create(name)
}

fn ok() -> Atom {
  tag("ok")
}

fn null() -> Dynamic {
  dyn(Null)
}

fn atom_is(d: Dynamic, name: String) -> Bool {
  is_atom(d) && atom.to_string(atom.cast_from_dynamic(d)) == name
}

/// 元の `ok = …` と同じく、ok でなければ {badmatch, 返った値} で落ちる(ws_loop などの log が閉じた理由を読む)
fn must_ok(d: Dynamic) -> Nil {
  case atom_is(d, "ok") {
    True -> Nil
    False -> raise_error(#(tag("badmatch"), d))
  }
}

fn now_ms() -> Int {
  monotonic_time(Millisecond)
}

fn wall_ms() -> Int {
  system_time(Millisecond)
}

fn cast(to: p, msg: Dynamic) -> Nil {
  let _ = gen_cast(to, msg)
  Nil
}

fn field_of(d: Dynamic, key: String, dec: decode.Decoder(a)) -> Result(a, Nil) {
  decode.run(d, decode.at([key], dec))
  |> result.replace_error(Nil)
}

fn has_key(d: Dynamic, key: String) -> Bool {
  result.is_ok(field_of(d, key, decode.dynamic))
}

fn trim_trailing(s: String, c: String) -> String {
  case string.ends_with(s, c) {
    True -> trim_trailing(string.drop_end(s, 1), c)
    False -> s
  }
}

fn current_conf() -> Conf {
  pt_get(DleamRouteConf)
}

fn cd(c: Conf, k: ConfKey) -> Dynamic {
  let assert Ok(v) = dict.get(c, k)
  v
}

fn cint(c: Conf, k: ConfKey) -> Int {
  coerce(cd(c, k))
}

fn cstr(c: Conf, k: ConfKey) -> String {
  coerce(cd(c, k))
}

pub fn enabled() -> Bool {
  pt_get_or(DleamRouteOn, False)
}

pub fn cluster() -> String {
  cstr(current_conf(), Cluster)
}

// ---------------------------------------------------------------- 起動

/// 設定のファイル(DLEAM_FRONT_CONFIG)の route の節を読む。無ければ経路表を使わない(今の振る舞いのまま)
pub fn start(path: String) -> Nil {
  let assert Ok(bin) = file_read(path)
  let top = json_decode(bin)
  // この台の Postgres が核か素か(top の `engine`。経路表の自分のクラスタの行が届けばそちらが正、dleam_engine)。
  // 経路表を使わない台もここで決める
  let _ = engine_set_conf(engine_parse(mget("engine", top, null())))
  // 新しい接続の書ける確かめの役の口(top の `role_file` = keeper の状態の file。無ければ今どおり SQL の確かめ。dleam_role、便 P1b)
  let _ = role_set_source(mget("role_file", top, null()))
  // 役の口の経路で覚えた印・patch の期限(top の `role_ttl_ms`、既定 30 秒。dleam_role、便 P1d)
  let _ = role_set_ttl(mget("role_ttl_ms", top, null()))
  let r = mget("route", top, null())
  case r == null() {
    True -> {
      let _ = pt_put(DleamRouteOn, False)
      Nil
    }
    False -> {
      let listen = mget_strict("listen", top)
      let l_host: String = coerce(mget_strict("host", listen))
      let l_port: Int = coerce(mget_strict("port", listen))
      let c = make_conf(r, l_host, l_port)
      let _ = setup_tables()
      let _ = pt_put(DleamRouteConf, c)
      let _ = pt_put(DleamRouteOn, True)
      let assert Ok(_) = ensure_all_started([tag("ssl"), tag("inets")])
      case inets_start(tag("httpc"), [dyn(#(tag("profile"), DleamRoute))]) {
        Ok(_) -> Nil
        Error(_) -> Nil
      }
      load_cache(c)
      initial_fetch(c)
      keep(c)
      let _ = start_listener(c)
      Nil
    }
  }
}

/// gen_server は supervisor(dleam_route_sup)の下。落ちたら起こし直し、起き直した gen_server が `dleam notify:` を
/// 出す。supervisor が諦めた(10 秒に 5 回落ちた)ら通知して 10 秒後に起こし直す。前段(main)とは link しない ──
/// 写しの ETS は main が持つので、落ちている間も最後の写しで振る
fn keep(c: Conf) -> Nil {
  let parent = process.self()
  let _ =
    spawn_plain(fn() {
      process.trap_exits(True)
      keeper(c, Ok(parent))
    })
  let _ =
    process.new_selector()
    |> process.select_record(tag("dleam_route_kept"), 1, fn(d) { d })
    |> process.selector_receive(5000)
  Nil
}

fn notify_kept(notify: Result(Pid, Nil)) -> Nil {
  case notify {
    Ok(pid) -> {
      let _ = send(pid, #(tag("dleam_route_kept"), ok()))
      Nil
    }
    Error(_) -> Nil
  }
}

fn keeper(c: Conf, notify: Result(Pid, Nil)) -> Nil {
  case start_supervised(c) {
    Ok(sup) -> {
      notify_kept(notify)
      let exit_reason =
        process.new_selector()
        |> process.select_record(tag("EXIT"), 2, fn(d) { element(3, d) })
        |> process.selector_receive_forever
      let _ = sup
      let _ =
        log_error(
          "dleam notify: the route table supervisor gave up (~p); restarting it in 10 s. "
            <> "Until then the copy is not updated and fences are not acked",
          [exit_reason],
        )
      Nil
    }
    other -> {
      notify_kept(notify)
      let _ =
        log_error(
          "dleam notify: could not start the route table process: ~p; retrying in 10 s",
          [dyn(other)],
        )
      Nil
    }
  }
  process.sleep(10_000)
  keeper(c, Error(Nil))
}

pub fn start_supervised(c: Conf) -> Result(Pid, Dynamic) {
  sup_start_link(DleamRouteSup, c)
}

pub fn start_link(c: Conf) -> Dynamic {
  gen_start_link(#(tag("local"), DleamRoute), DleamRoute, c, [])
}

/// キャッシュが無い(写しが空)起動:DO を締め切りつきで同期で引いてから要求を受ける。引けなければ、2 つ以上の
/// クラスタの設定では admit が全要求に 503 を返す(gen_server が 1 秒ごとに引き直す)
fn initial_fetch(c: Conf) -> Nil {
  case version() >= 0 {
    True -> Nil
    False -> initial_fetch_until(c, now_ms() + cint(c, InitialFetchMs))
  }
}

fn initial_fetch_until(c: Conf, until: Int) -> Nil {
  let left = until - now_ms()
  case left > 0 {
    False -> {
      case unread_closed() {
        True -> {
          let _ =
            log_error(
              "dleam notify: the route table could not be read at start and there is no cache; "
                <> "answering 503 to every request until it is read",
              [],
            )
          Nil
        }
        False -> {
          let _ =
            log_warning(
              "dleam route: the route table could not be read at start; "
                <> "a single cluster runs every database here",
              [],
            )
          Nil
        }
      }
    }
    True ->
      case get_json("/v1/table?since=0", int.min(5000, left)) {
        Ok(diff) -> {
          let _ = apply_diff(diff)
          confirm()
          save_cache(c)
          let _ =
            log_notice("dleam route: read the table version ~b at start", [
              dyn(version()),
            ])
          Nil
        }
        Error(why) -> {
          let _ =
            log_warning("dleam route: could not read the table at start: ~p", [
              why,
            ])
          process.sleep(int.min(500, int.max(0, until - now_ms())))
          initial_fetch_until(c, until)
        }
      }
  }
}

pub fn conf(r: Dynamic, l_host: String, l_port: Int) -> Conf {
  make_conf(r, l_host, l_port)
}

fn make_conf(r: Dynamic, l_host: String, l_port: Int) -> Conf {
  let tls = mget("tls", r, dyn(dict.new()))
  let str = fn(k: String, d: String) -> String {
    let v = mget(k, r, dyn(d))
    case v == null() {
      True -> d
      False -> coerce(v)
    }
  }
  // キャッシュの無い前段は、起き直しのたびに空の写しから始まる(移したテナントを古いクラスタで流す窓)。必須にする
  case str("cache_path", "") == "" {
    True ->
      raise_error(RouteConfig(
        "route.cache_path is required when the route section is present",
      ))
    False -> Nil
  }
  let table: String = coerce(mget_strict("table", r))
  let relay_ip = case mget("relay_ip", r, null()) == null() {
    True -> dyn(Undefined)
    False -> {
      let ip: String = coerce(mget_strict("relay_ip", r))
      let assert Ok(a) = inet_parse_address(binary_to_list(ip))
      a
    }
  }
  let tls_files = case
    field_of(tls, "cert", decode.string),
    field_of(tls, "key", decode.string),
    field_of(tls, "ca", decode.string)
  {
    Ok(cert), Ok(key), Ok(ca) -> [
      dyn(#(Certfile, binary_to_list(cert))),
      dyn(#(Keyfile, binary_to_list(key))),
      dyn(#(Cacertfile, binary_to_list(ca))),
    ]
    _, _, _ -> []
  }
  dict.from_list([
    #(Table, dyn(trim_trailing(table, "/"))),
    #(Key, mget_strict("key", r)),
    #(Cluster, mget_strict("cluster", r)),
    #(Clusters, mget("clusters", r, dyn(dict.new()))),
    #(PollMs, mget("poll_ms", r, dyn(60_000))),
    #(PingMs, mget("ping_ms", r, dyn(30_000))),
    #(InitialFetchMs, mget("initial_fetch_ms", r, dyn(10_000))),
    #(StaleRetryAfterS, mget("stale_retry_after_s", r, dyn(5))),
    #(CachePath, dyn(str("cache_path", ""))),
    #(IdDomain, dyn(string.lowercase(str("id_domain", "")))),
    #(FenceCancelMs, mget("fence_cancel_ms", r, dyn(2000))),
    #(RetryAfterS, mget("fence_retry_after_s", r, dyn(30))),
    #(RelayIp, relay_ip),
    #(Inbound, mget("listen", r, null())),
    #(RelayTo, dyn(#(binary_to_list(l_host), l_port))),
    #(Tls, dyn(tls_files)),
  ])
}

pub fn setup_tables() -> Atom {
  list.each([DleamRouteTab, DleamRouteIds], fn(t) {
    case ets_whereis(t) == dyn(Undefined) {
      True -> {
        let _ = new_read(t)
        Nil
      }
      False -> Nil
    }
  })
  case ets_whereis(DleamRouteInflight) == dyn(Undefined) {
    True -> {
      let _ = new_ordered(DleamRouteInflight)
      Nil
    }
    False -> Nil
  }
  case ets_whereis(DleamRouteRunning) == dyn(Undefined) {
    True -> {
      let _ = new_write(DleamRouteRunning)
      Nil
    }
    False -> Nil
  }
  let _ = ets_insert_new(DleamRouteTab, #(tag("$version"), -1))
  ok()
}

/// 自分の外のクラスタがある(2 つ以上のクラスタ)か。1 つのクラスタの間は写しの古さを見ない
fn multi() -> Bool {
  dict.size(dict.delete(clusters(), cluster())) > 0
}

/// 写しを 1 度も引けていない間、全要求を 503 にするか。2 つ以上のクラスタの設定に加えて、クラスタの間の口
/// (route.listen、infra の ROUTE_PEER=on・ROUTE_CLUSTERS)を持つ前段も:設定に自分しか無い新しい台の前段が、キャッシュも
/// 表も無い起動で全部の database を自分のクラスタで流さない(r2 のゲート 2 の P1-3)。route.listen の無い前段(今の 1 つの
/// クラスタ)は今のまま流す
fn unread_closed() -> Bool {
  multi() || inbound_of(current_conf()) != null()
}

fn inbound_of(c: Conf) -> Dynamic {
  result.unwrap(dict.get(c, Inbound), null())
}

/// 今のクラスタの一覧と口:#{名 => 口(https://…:4446/sql)| null}。押し出しが 1 度も届いていなければ設定の route.clusters。
/// 届いた一覧の front_url が null の名は、設定の口を使う(DO のクラスタの表が空で var の初めの値で回っている間)
pub fn clusters() -> Dict(String, Dynamic) {
  let from_conf: Dict(String, Dynamic) = coerce(cd(current_conf(), Clusters))
  case ets_lookup(DleamRouteTab, tag("$clusters")) {
    [#(_, pushed)] -> {
      let pushed: List(Dynamic) = pushed
      dict.from_list(
        list.filter_map(pushed, fn(c) {
          use n <- result.try(field_of(c, "name", decode.string))
          let url =
            result.unwrap(field_of(c, "front_url", decode.dynamic), null())
          case url == null() {
            True -> Ok(#(n, result.unwrap(dict.get(from_conf, n), null())))
            False -> Ok(#(n, url))
          }
        }),
      )
    }
    _ -> from_conf
  }
}

/// 最後の写しで柵の立っていた行か(持ち主に寄らない)
fn fenced_row(db: String) -> Bool {
  case ets_lookup(DleamRouteTab, db) {
    [#(_, _, state, _, _, _)] -> {
      let state: RowState = state
      state == Fenced
    }
    _ -> False
  }
}

/// DO から版を確かめた(差分・全表・pong を受けた)
fn confirm() -> Nil {
  let _ = ets_insert(DleamRouteTab, #(tag("$confirmed"), wall_ms()))
  Nil
}

/// 最後に版を確かめてから ping_ms × 6 を超えた
fn stale() -> Bool {
  case ets_lookup(DleamRouteTab, tag("$confirmed")) {
    [#(_, t)] -> wall_ms() - t > 6 * cint(current_conf(), PingMs)
    _ -> True
  }
}

fn generation() -> Dynamic {
  case ets_lookup(DleamRouteTab, tag("$generation")) {
    [#(_, g)] -> g
    _ -> null()
  }
}

/// 写しの版。まだ 1 度も引けていなければ -1
pub fn version() -> Int {
  case ets_lookup(DleamRouteTab, tag("$version")) {
    [#(_, v)] -> v
    _ -> -1
  }
}

// ---------------------------------------------------------------- 要求の道(DO を引かない)

fn locate(db: String) -> Lookup {
  case ets_lookup(DleamRouteTab, db) {
    [#(_, owner, state, fence_id, _, _)] -> {
      let owner: String = owner
      case owner == cluster() {
        True -> Mine(state, fence_id)
        False -> Elsewhere(owner)
      }
    }
    _ -> Absent
  }
}

/// none(表に無い)| {owned | fenced, FenceId} | {moved, Owner}
pub fn lookup(db: String) -> Dynamic {
  case locate(db) {
    Absent -> dyn(None)
    Mine(state, fence_id) -> dyn(#(state, fence_id))
    Elsewhere(owner) -> dyn(#(tag("moved"), owner))
  }
}

/// HTTP の要求を受けてよいか。Gleam の dleam/server の Admission:
///   {owned, Token} | {moved, Cluster, Url, Version} | {fence_timeout, RetryAfterS} | {route_unavailable, Reason} |
///   {route_stale, RetryAfterS, Reason}
/// fenced の間は締め切りまで 20ms ごとに見直す(版が上がれば moved になり、新しい持ち主へ回す)。
/// Kind = http | ws | drop(drop は当社の署名の台帳の drop だけ。消しの柵の下でも通す、admit_found)
pub fn admit(db: String, deadline_at: Int, kind: Kind) -> Admission {
  case enabled() {
    False -> Owned(dyn(None))
    True ->
      // 2 つ以上のクラスタの設定・クラスタの間の口を持つ前段で写しを 1 度も引けていない:どのテナントの持ち主も
      // 分からない(fail-closed)
      case version() < 0 && unread_closed() {
        True ->
          RouteStale(
            cint(current_conf(), StaleRetryAfterS),
            "the route table has not been read yet",
          )
        False -> admit_loop(db, deadline_at, kind)
      }
  }
}

fn admit_loop(db: String, deadline_at: Int, kind: Kind) -> Admission {
  let token = #(db, process.self(), make_ref())
  let _ = ets_insert(DleamRouteInflight, #(token, kind))
  case locate(db) {
    Absent -> Owned(dyn(token))
    found ->
      // 写しを確かめられていない間、最後の写しで柵の立っていた行だけ 503(移しの最中で、持ち主が替わったかもしれない)。
      // 他の行は最後の写しで回す(古いクラスタへの書きは PG の側が塞ぐ)
      case multi() && stale() && fenced_row(db) {
        True -> {
          let _ = ets_delete(DleamRouteInflight, token)
          RouteStale(
            cint(current_conf(), StaleRetryAfterS),
            "the tenant was being moved when the route table copy was last confirmed",
          )
        }
        False -> admit_found(found, db, deadline_at, kind, token)
      }
  }
}

/// 消しの柵(`fence.to` が null の柵、console の db_delete が立てる)の下の、働き手の台帳の drop(Kind = drop、dleam_screen の
/// 当社の署名の drop)だけは待たせずに通す(便 Td、鷹野の決め)。console は drop の済んだ消しの仕事の後に柵を外すので、drop を待たせると
/// 柵が外れず消しが終わらない。drop は台の PG に database が残っていれば 409 で断る(台帳を消すのは database の消えた後だけ)。
/// 走っている表の印は残す(drainer が drop の終わりを待つ)。移しの柵(`to` が在る)の下の drop と、客の要求(http・ws)は今のまま待たせる
fn admit_found(
  found: Lookup,
  db: String,
  deadline_at: Int,
  kind: Kind,
  token: #(String, Pid, Dynamic),
) -> Admission {
  case found {
    Mine(state, _) if state == Fenced ->
      case kind == Drop && release_fence(db) {
        True -> Owned(dyn(token))
        False -> {
          let _ = ets_delete(DleamRouteInflight, token)
          let left = deadline_at - now_ms()
          case left <= 0 {
            True -> FenceTimeout(cint(current_conf(), RetryAfterS))
            False -> {
              process.sleep(int.min(20, left))
              admit_loop(db, deadline_at, kind)
            }
          }
        }
      }
    Elsewhere(owner) -> {
      let _ = ets_delete(DleamRouteInflight, token)
      case dict.get(clusters(), owner) {
        Ok(url) ->
          case dynamic.classify(url) == "String" {
            True -> Moved(owner, coerce(url), version())
            False -> no_address(owner)
          }
        Error(_) -> no_address(owner)
      }
    }
    _ -> Owned(dyn(token))
  }
}

fn no_address(owner: String) -> Admission {
  RouteUnavailable(
    "the tenant's cluster " <> owner <> " has no address in the cluster list",
  )
}

pub fn leave(token: Dynamic) -> Nil {
  case is_atom(token) {
    True -> Nil
    False -> {
      let _ = ets_delete(DleamRouteInflight, token)
      Nil
    }
  }
}

/// 写しの行の柵が消しの柵(DO の行の `fence` に `to` が在って null)か。`to` の無い行・`to` が名の行(移しの柵)は false
fn release_fence(db: String) -> Bool {
  case ets_lookup(DleamRouteTab, db) {
    [#(_, _, state, _, _, row)] -> {
      let state: RowState = state
      let row: Dynamic = row
      state == Fenced
      && {
        case decode.run(row, decode.at(["fence", "to"], decode.dynamic)) {
          Ok(to) -> to == null()
          Error(_) -> False
        }
      }
    }
    _ -> False
  }
}

/// /v2 と TCP の口の session(startup を受けた時点)。走っている表の印は session のプロセスが終わっても抜かない(drainer は
/// 生きているかで見る。終わったプロセスの印は prune/0 が捨てる)。
/// local | {moved, Owner, Url, Version}(持ち主のクラスタの mTLS の口と写しの版。便 x-relay)| {unavailable, Reason}
pub fn ws_admit(db: String, deadline_at: Int) -> Admission {
  case admit(db, deadline_at, Ws) {
    Owned(_) -> Local
    Moved(o, u, v) -> Moved(o, u, v)
    FenceTimeout(_) ->
      Unavailable("the tenant is being moved to another cluster")
    RouteStale(_, reason) -> Unavailable(reason)
    RouteUnavailable(reason) -> Unavailable(reason)
    other -> other
  }
}

/// クエリのプロセスが文を流す間(dleam_exec:run)。柵の締め切りを超えたら drainer がこの接続に cancel を送る
pub fn running(db: String, conn: Dynamic) -> Atom {
  case enabled() {
    True -> {
      let _ = ets_insert(DleamRouteRunning, #(process.self(), db, conn))
      Nil
    }
    False -> Nil
  }
  ok()
}

pub fn not_running() -> Atom {
  case enabled() {
    True -> {
      let _ = ets_delete(DleamRouteRunning, process.self())
      Nil
    }
    False -> Nil
  }
  ok()
}

/// host の id:HTTP の Host か接続文字列の host が `<id>.<id_domain>` なら、表でその id が接続文字列の database に
/// 対応しなければ true(断る。応答は password 違いと同じ形 ── dleam/server)。`id_domain` の下でも 1 段の形でない名
/// (`dleam.io` そのもの、`a.b.dleam.io`)は id の無い名として断る。写しをまだ 1 度も引けていなければ見ない
pub fn host_refusal(
  http_host: String,
  conn_string: String,
  db: String,
) -> Bool {
  case enabled() && cstr(current_conf(), IdDomain) != "" && version() >= 0 {
    False -> False
    True -> {
      let domain = cstr(current_conf(), IdDomain)
      list.any([http_host, conn_host(conn_string)], fn(h) {
        case tenant_id(h, domain) {
          TId(id) -> {
            let found: List(#(String, String)) = ets_lookup(DleamRouteIds, id)
            found != [#(id, db)]
          }
          Malformed -> True
          NotUnder -> False
        }
      })
    }
  }
}

fn conn_host(conn_string: String) -> String {
  case
    try_run(fn() {
      let m = uri_parse(conn_string)
      let h = mget(tag("host"), m, dyn(Undefined))
      case h == dyn(Undefined) {
        True -> ""
        False -> characters_to_binary(h)
      }
    })
  {
    Ok(h) -> h
    Error(_) -> ""
  }
}

/// /v2 の session を台の間で回すとき、照らす台(書ける primary)へ運ぶ host(dleam_ws の `DLEAM-WS1` の 1 行目)。
/// `id_domain` の外の名なら <<>>(照らさない。行は今の 3 項目のまま)。id が表の id の字(英小文字と数字)でないか、
/// `id_domain` の下で 1 段の形でなければ、どの行にも当たらない `-` に替える(照らす台で必ず断られる。1 行目に空白・
/// 改行を載せない)
pub fn peer_host(host: String) -> String {
  let domain = case enabled() {
    True -> cstr(current_conf(), IdDomain)
    False -> ""
  }
  case domain != "" {
    False -> ""
    True ->
      case tenant_id(host, domain) {
        TId(id) -> {
          let safe =
            string.byte_size(id) <= 32
            && list.all(string.to_utf_codepoints(id), fn(cp) {
              let c = string.utf_codepoint_to_int(cp)
              { c >= 97 && c <= 122 } || { c >= 48 && c <= 57 }
            })
          case safe {
            True -> id <> "." <> domain
            False -> "-." <> domain
          }
        }
        Malformed -> "-." <> domain
        NotUnder -> ""
      }
  }
}

/// <<"abc.dleam.io:443">>, <<"dleam.io">> → {ok, <<"abc">>}。`id_domain` の下でも 1 段の `<id>.` の形でない名
/// (`dleam.io` そのもの、`a.b.dleam.io`)は malformed、`id_domain` の外の名は error。末尾の `.`(FQDN の形)は外してから照らす
pub fn tenant_id_of(host0: String, domain: String) -> Dynamic {
  case tenant_id(host0, domain) {
    TId(id) -> dyn(Ok(id))
    Malformed -> dyn(Malformed)
    NotUnder -> dyn(tag("error"))
  }
}

fn tenant_id(host0: String, domain: String) -> TenantId {
  let first = case string.split_once(host0, ":") {
    Ok(#(h, _)) -> h
    Error(_) -> host0
  }
  let host = trim_trailing(string.lowercase(first), ".")
  let suffix = "." <> domain
  let under =
    string.byte_size(host) >= string.byte_size(suffix)
    && string.ends_with(host, suffix)
  case host == domain || under {
    True -> {
      let id =
        binary_part(
          host,
          0,
          int.max(0, string.byte_size(host) - string.byte_size(suffix)),
        )
      case id != "" && !string.contains(id, ".") {
        True -> TId(id)
        False -> Malformed
      }
    }
    False -> NotUnder
  }
}

/// host の id が合わない要求に、SCRAM で必ず落ちる password を渡す(dleam/server)。password 違いと同じ道(書ける
/// primary の台・プール・SCRAM)を通り、同じ応答・同じ記録になる
pub fn refusal_password() -> String {
  "dleam-host-refusal-" <> encode_hex(strong_rand_bytes(24), Lowercase)
}

/// 他のクラスタの前段から mTLS の口(下の relay)を経て来た要求か
pub fn is_relay(ip_text: String) -> Bool {
  enabled()
  && case inet_parse_address(binary_to_list(ip_text)) {
    Ok(ip) -> ip == cd(current_conf(), RelayIp)
    _ -> False
  }
}

/// 回されてきた要求が回した側の版を持っていて、写しがそれより古ければ、引き直して(最大 1 秒)追いつく
pub fn ensure_version(v: Int, deadline_at: Int) -> Nil {
  case enabled() && version() < v {
    False -> Nil
    True -> {
      cast(DleamRoute, dyn(Fetch))
      wait_version(v, int.min(deadline_at, now_ms() + 1000))
    }
  }
}

fn wait_version(v: Int, until: Int) -> Nil {
  case version() >= v || now_ms() >= until {
    True -> Nil
    False -> {
      process.sleep(10)
      wait_version(v, until)
    }
  }
}

fn ws_msg(up: Bool) -> Dynamic {
  dyn(#(tag("ws"), up))
}

fn forward_headers(
  hs: List(#(String, String)),
) -> List(#(List(Int), List(Int))) {
  list.map(hs, fn(h) { #(binary_to_list(h.0), binary_to_list(h.1)) })
}

/// 持ち主のクラスタの前段(mTLS の口)へ要求を丸ごと回す。{ok, {Status, Headers, Body}} | {error, Reason}
pub fn forward(
  url: String,
  headers: List(#(String, String)),
  body: Dynamic,
  timeout_ms: Int,
) -> Result(#(Int, List(#(String, String)), BitArray), String) {
  let request = #(
    binary_to_list(url),
    forward_headers(headers),
    binary_to_list("application/json"),
    body,
  )
  let http_opts =
    list.append(
      [
        dyn(#(tag("timeout"), int.max(1, timeout_ms))),
        dyn(#(tag("connect_timeout"), 1000)),
        dyn(#(tag("autoretry"), 0)),
      ],
      ssl_opts(url),
    )
  case
    httpc_request(
      tag("post"),
      request,
      http_opts,
      [dyn(#(tag("body_format"), tag("binary")))],
      DleamRoute,
    )
  {
    Ok(#(#(_, status, _), rheaders, rbody)) ->
      Ok(#(
        status,
        list.map(rheaders, fn(h) { #(list_to_binary(h.0), list_to_binary(h.1)) }),
        rbody,
      ))
    Error(reason) -> Error(iolist_to_binary(io_format("~p", [reason])))
  }
}

/// クラスタの間(https)は mTLS:自分の証明書を出し、相手を route.tls.ca で確かめる。DO(https)は公開の CA で確かめる
fn ssl_opts(url: String) -> List(Dynamic) {
  case string.starts_with(url, "https://") {
    False -> []
    True -> {
      let check = [
        dyn(
          #(tag("customize_hostname_check"), [
            dyn(#(tag("match_fun"), hostname_match_fun(Https))),
          ]),
        ),
      ]
      let verify = dyn(#(tag("verify"), tag("verify_peer")))
      case is_table_url(url) {
        True -> [
          dyn(
            #(tag("ssl"), [
              verify,
              dyn(#(tag("cacerts"), cacerts_get())),
              ..check
            ]),
          ),
        ]
        False -> [
          dyn(#(tag("ssl"), list.append([verify, ..tls_opts()], check))),
        ]
      }
    }
  }
}

fn is_table_url(url: String) -> Bool {
  string.starts_with(url, cstr(current_conf(), Table))
}

// ---------------------------------------------------------------- 写しの更新

/// DO の応答 {generation, version, full, tenants} を写しに当てる。版が今より古い差分は捨てる(遅れて届いた応答で戻さない)。
/// 写しと違う世代の表は受けない(other_generation)。写しに世代が無ければ(初めて引く・世代の前のキャッシュ)受けて持つ
pub fn apply_diff(diff: Dynamic) -> Applied {
  let assert Ok(v) = field_of(diff, "version", decode.int)
  let assert Ok(rows) = field_of(diff, "tenants", decode.list(decode.dynamic))
  let gen = mget("generation", diff, null())
  let full = mget("full", diff, dyn(False)) == dyn(True)
  let cur = version()
  let mine = generation()
  let null_d = null()
  case mine != null_d && gen != mine {
    True -> {
      case ets_insert_new(DleamRouteTab, #(#(tag("$foreign"), gen), True)) {
        True -> {
          let _ =
            log_error(
              "dleam notify: the route table answered with another generation (~p, version ~b) "
                <> "than this copy (~p, version ~b). The Durable Object was likely recreated; "
                <> "this front keeps routing on its last copy. Import the export (docs/route/results.md)",
              [gen, dyn(v), mine, dyn(cur)],
            )
          Nil
        }
        False -> Nil
      }
      OtherGeneration
    }
    False ->
      case v < cur || { v == cur && !full } {
        True -> {
          case full && v < cur {
            // 全表なのに写しより古い:DO が写しより後ろへ戻った(作り直して古い export を import した)
            True -> {
              let _ =
                log_error(
                  "dleam notify: the route table is behind this copy (full table version ~b, "
                    <> "this copy ~b); keeping the copy",
                  [dyn(v), dyn(cur)],
                )
              Nil
            }
            False ->
              case v < cur {
                True -> {
                  let _ =
                    log_warning(
                      "dleam route: ignored a table of version ~b (have ~b)",
                      [dyn(v), dyn(cur)],
                    )
                  Nil
                }
                False -> Nil
              }
          }
          Stale
        }
        False -> {
          case full {
            True -> clear()
            False -> Nil
          }
          list.each(rows, put_row)
          case mget("clusters", diff, null()) {
            cs -> {
              case dynamic.classify(cs) == "List" {
                True -> {
                  let assert Ok(cs_list) =
                    decode.run(cs, decode.list(decode.dynamic))
                  let _ =
                    ets_insert(DleamRouteTab, #(
                      tag("$clusters"),
                      list.filter(cs_list, fn(c) { has_key(c, "name") }),
                    ))
                  apply_engine(cs_list)
                }
                False -> Nil
              }
            }
          }
          case gen != null_d {
            True -> {
              let _ = ets_insert(DleamRouteTab, #(tag("$generation"), gen))
              Nil
            }
            False -> Nil
          }
          let _ = ets_insert(DleamRouteTab, #(tag("$version"), v))
          Applied
        }
      }
  }
}

/// 自分のクラスタの行の `engine`("pg" | "core")を、この台の Postgres が核か素かとして持つ(便 C10f、dleam_engine)。
/// 行に `engine` が在ればそれ。**行が来ていない・行に `engine` が無い(null も)なら設定の top の値のまま**(pg で上書きしない。
/// 設定にも無ければ pg)。替わったら `dleam notify:`
fn apply_engine(cs: List(Dynamic)) -> Nil {
  let c: Dynamic = pt_get_or(DleamRouteConf, Undefined)
  case c == dyn(Undefined) {
    True -> Nil
    False ->
      case dict.get(coerce(c), Cluster) {
        Ok(self) -> {
          let self: String = coerce(self)
          let found =
            list.find(cs, fn(row) {
              case field_of(row, "name", decode.string) {
                Ok(n) -> n == self
                Error(_) -> False
              }
            })
          case found {
            Ok(row) -> {
              let ev = mget("engine", row, null())
              let e = case ev == null() {
                True -> engine_conf()
                False -> engine_parse(ev)
              }
              let was = engine_get()
              case was == e {
                True -> Nil
                False -> {
                  let _ =
                    log_warning(
                      "dleam notify: this cluster's engine is now ~p (was ~p)",
                      [e, was],
                    )
                  Nil
                }
              }
              let _ = engine_set(e)
              Nil
            }
            Error(_) -> Nil
          }
        }
        Error(_) -> Nil
      }
  }
}

fn clear() -> Nil {
  let _ = clear_rows()
  let _ = ets_delete_all(DleamRouteIds)
  Nil
}

fn put_row(row: Dynamic) -> Nil {
  let assert Ok(db) = field_of(row, "database", decode.string)
  case ets_lookup(DleamRouteTab, db) {
    [#(_, _, _, _, old_id, _)] -> {
      let _ = ets_delete(DleamRouteIds, old_id)
      Nil
    }
    _ -> Nil
  }
  case mget("deleted", row, dyn(False)) == dyn(True) {
    True -> {
      let _ = ets_delete(DleamRouteTab, db)
      Nil
    }
    False -> {
      let assert Ok(owner) = field_of(row, "owner", decode.string)
      let assert Ok(state) = field_of(row, "state", decode.string)
      let assert Ok(id) = field_of(row, "tenant_id", decode.string)
      let fence_id = case
        decode.run(row, decode.at(["fence", "id"], decode.dynamic))
      {
        Ok(f) -> f
        Error(_) -> dyn(None)
      }
      let _ =
        ets_insert(DleamRouteTab, #(
          db,
          owner,
          to_existing_atom(state),
          fence_id,
          id,
          row,
        ))
      let _ = ets_insert(DleamRouteIds, #(id, db))
      Nil
    }
  }
}

/// DO の行そのもの(キャッシュに書く。DO の POST /v1/import の tenants に渡せる)
fn rows() -> List(Dynamic) {
  list.map(tenant_rows(), fn(r) { r.5 })
}

fn load_cache(c: Conf) -> Nil {
  let path = cstr(c, CachePath)
  case file_read(path) {
    Ok(bin) ->
      case
        try_run(fn() {
          let cache = json_decode(bin)
          let _ = apply_diff(mput("full", True, cache))
          // 最後に確かめた時刻(壁時計)。先の時刻は今に寄せる
          case field_of(cache, "confirmed_at", decode.int) {
            Ok(t) -> {
              let _ =
                ets_insert(DleamRouteTab, #(
                  tag("$confirmed"),
                  int.min(t, wall_ms()),
                ))
              Nil
            }
            Error(_) -> Nil
          }
        })
      {
        Ok(_) -> {
          let _ =
            log_notice("dleam route: loaded the cached table version ~b", [
              dyn(version()),
            ])
          Nil
        }
        Error(#(cl, e)) -> {
          let _ =
            log_warning("dleam route: ignored the cache ~ts: ~p:~p", [
              dyn(path),
              cl,
              e,
            ])
          Nil
        }
      }
    Error(e) ->
      case atom_is(e, "enoent") {
        True -> Nil
        False -> {
          let _ =
            log_warning("dleam route: could not read the cache ~ts: ~p", [
              dyn(path),
              e,
            ])
          Nil
        }
      }
  }
}

fn save_cache(c: Conf) -> Nil {
  let path = cstr(c, CachePath)
  case path == "" {
    True -> Nil
    False -> {
      let tmp = path <> ".tmp"
      let confirmed = case ets_lookup(DleamRouteTab, tag("$confirmed")) {
        [#(_, t)] -> dyn(t)
        _ -> null()
      }
      let pushed = case ets_lookup(DleamRouteTab, tag("$clusters")) {
        [#(_, cs)] -> dyn(cs)
        _ -> null()
      }
      let bin =
        json_encode(
          dyn(
            dict.from_list([
              #("generation", generation()),
              #("version", dyn(version())),
              #("confirmed_at", confirmed),
              #("tenants", dyn(rows())),
              #("clusters", pushed),
            ]),
          ),
        )
      let w = file_write(tmp, bin)
      case atom_is(w, "ok") {
        True -> {
          let _ = file_rename(tmp, path)
          Nil
        }
        False -> {
          let _ =
            log_warning("dleam route: could not write the cache ~ts: ~p", [
              dyn(path),
              element(2, w),
            ])
          Nil
        }
      }
    }
  }
}

// ---------------------------------------------------------------- gen_server:引き・押し出し・柵

fn msg_decoder() -> decode.Decoder(Msg) {
  decode.one_of(
    {
      use a <- decode.then(atom.decoder())
      case atom.to_string(a) {
        "fetch" -> decode.success(Fetch)
        "poll" -> decode.success(Poll)
        "confirmed" -> decode.success(Confirmed)
        "fetched" -> decode.success(Fetched)
        _ -> decode.failure(Fetch, "Msg")
      }
    },
    [
      {
        use t <- decode.field(0, atom.decoder())
        case atom.to_string(t) {
          "diff" -> {
            use d <- decode.field(1, decode.dynamic)
            decode.success(Diff(d))
          }
          "ws" -> {
            use b <- decode.field(1, decode.bool)
            decode.success(WsUp(b))
          }
          "acked" -> {
            use d <- decode.field(1, decode.dynamic)
            decode.success(Acked(d))
          }
          "EXIT" -> {
            use p <- decode.field(1, decode.dynamic)
            use r <- decode.field(2, decode.dynamic)
            decode.success(Exit(coerce(p), r))
          }
          _ -> decode.failure(Fetch, "Msg")
        }
      },
    ],
  )
}

pub fn init(c: Conf) -> Result(State, Nil) {
  process.trap_exits(True)
  // 2 度目からの init は supervisor の起こし直し(前の gen_server が落ちた)
  case pt_get_or(DleamRouteStarted, False) {
    True -> {
      let _ =
        log_error(
          "dleam notify: the route table process crashed and was restarted; "
            <> "the copy is refetched and fences are drained again",
          [],
        )
      Nil
    }
    False -> {
      let _ = pt_put(DleamRouteStarted, True)
      Nil
    }
  }
  let self = process.self()
  let ws = spawn_linked(fn() { ws_loop(self, c, 1000) })
  let _ = send(self, dyn(Fetch))
  let _ = send_after(cint(c, PollMs), self, dyn(Poll))
  Ok(
    fences(State(
      conf: c,
      ws: ws,
      ws_up: False,
      acked: dict.new(),
      draining: dict.new(),
      fetching: False,
      saved_at: now_ms(),
    )),
  )
}

pub fn handle_call(_msg: Dynamic, _from: Dynamic, st: State) -> Reply(State) {
  Reply(ok(), st)
}

pub fn handle_cast(msg: Dynamic, st: State) -> Reply(State) {
  let self = process.self()
  case decode.run(msg, msg_decoder()) {
    Ok(Fetch) -> handle_info(dyn(Fetch), st)
    Ok(Diff(d)) -> Noreply(applied(d, st))
    Ok(Confirmed) -> Noreply(confirmed(st))
    Ok(WsUp(False)) if st.ws_up -> {
      // 押し出しが切れた:控えの引きをすぐ 1 回(次の poll を待たない)
      let _ = send(self, dyn(Fetch))
      Noreply(State(..st, ws_up: False))
    }
    Ok(WsUp(up)) -> Noreply(State(..st, ws_up: up))
    Ok(Fetched) -> {
      // 写しを 1 度も引けていない(2 つ以上のクラスタでは全要求に 503)間は 1 秒ごとに引き直す
      case version() < 0 {
        True -> {
          let _ = send_after(1000, self, dyn(Fetch))
          Nil
        }
        False -> Nil
      }
      Noreply(State(..st, fetching: False))
    }
    Ok(Acked(f)) -> Noreply(State(..st, acked: dict.insert(st.acked, f, True)))
    _ -> Noreply(st)
  }
}

/// 引きは 1 本ずつ(回されてきた要求の ensure_version が重なっても DO を何度も引かない)
pub fn handle_info(msg: Dynamic, st: State) -> Reply(State) {
  case decode.run(msg, msg_decoder()) {
    Ok(Fetch) ->
      case st.fetching {
        True -> Noreply(st)
        False -> {
          let self = process.self()
          let v = int.max(0, version())
          let _ =
            spawn_plain(fn() {
              case get_json("/v1/table?since=" <> int.to_string(v), 5000) {
                Ok(diff) -> cast(self, dyn(#(tag("diff"), diff)))
                Error(why) -> {
                  let _ =
                    log_warning("dleam route: could not read the table: ~p", [
                      why,
                    ])
                  Nil
                }
              }
              cast(self, dyn(Fetched))
            })
          Noreply(State(..st, fetching: True))
        }
      }
    Ok(Poll) -> {
      // 控え:押し出しの WebSocket が切れている間だけ引く
      case st.ws_up {
        True -> Nil
        False -> {
          let _ = send(process.self(), dyn(Fetch))
          Nil
        }
      }
      let _ = prune()
      let _ = send_after(cint(st.conf, PollMs), process.self(), dyn(Poll))
      Noreply(st)
    }
    Ok(Exit(pid, reason)) ->
      case pid == st.ws {
        True -> {
          let _ =
            log_warning("dleam route: the watch process stopped: ~p", [reason])
          let self = process.self()
          let c = st.conf
          Noreply(
            State(
              ..st,
              ws: spawn_linked(fn() { ws_loop(self, c, 1000) }),
              ws_up: False,
            ),
          )
        }
        False ->
          Noreply(
            State(
              ..st,
              draining: dict.filter(st.draining, fn(_, p) { p != pid }),
            ),
          )
      }
    _ -> Noreply(st)
  }
}

/// DO の応答(差分・全表)は、写しに当てたか(applied)に寄らず「版を確かめた」に数える。違う世代の表(作り直した
/// DO)も数える ── その DO には写しのテナントの行が無く、柵も付け替えも打てないので、写しはまだ正しい
fn applied(diff: Dynamic, st: State) -> State {
  confirm()
  case apply_diff(diff) {
    Applied -> {
      save_cache(st.conf)
      fences(State(..st, saved_at: now_ms()))
    }
    _ -> fences(confirmed(st))
  }
}

/// pong を受けた・DO から応答が来た。確かめた時刻を、ping_ms ごとにキャッシュにも書く(起き直した前段が古さを知る)
fn confirmed(st: State) -> State {
  confirm()
  case now_ms() - st.saved_at >= cint(st.conf, PingMs) {
    True -> {
      save_cache(st.conf)
      State(..st, saved_at: now_ms())
    }
    False -> st
  }
}

/// 自分のクラスタが持ち主で fenced の行ごとに drainer を 1 つ。柵が外れた・付け替わった行の drainer は止める
fn fences(st: State) -> State {
  let self = cluster()
  let fenced =
    dict.from_list(
      list.filter_map(tenant_rows(), fn(r) {
        case r.1 == self && r.2 == Fenced {
          True -> Ok(#(r.3, r.0))
          False -> Error(Nil)
        }
      }),
    )
  dict.each(st.draining, fn(f, p) {
    case dict.has_key(fenced, f) {
      True -> Nil
      False -> {
        let _ = exit_pid(p, tag("kill"))
        Nil
      }
    }
  })
  let d1 = dict.filter(st.draining, fn(f, _) { dict.has_key(fenced, f) })
  let d2 =
    dict.fold(fenced, d1, fn(acc, f, db) {
      case dict.has_key(acc, f) || dict.has_key(st.acked, f) {
        True -> acc
        False -> dict.insert(acc, f, spawn_linked(fn() { drain(db, f) }))
      }
    })
  State(
    ..st,
    draining: d2,
    acked: dict.filter(st.acked, fn(f, _) { dict.has_key(fenced, f) }),
  )
}

/// 走っている要求の終わりを待ち、締め切りを超えたら cancel し、全部終わったら DO に返す
fn drain(db: String, fence_id: Dynamic) -> Nil {
  let t0 = now_ms()
  let _ =
    log_notice("dleam route: fenced ~ts (~ts); draining", [dyn(db), fence_id])
  drain_loop(db, fence_id, t0, t0)
}

fn drain_loop(db: String, fence_id: Dynamic, t0: Int, next_kill: Int) -> Nil {
  case live(db) {
    [] -> {
      let _ =
        log_notice("dleam route: ~ts drained in ~b ms", [
          dyn(db),
          dyn(now_ms() - t0),
        ])
      ack_loop(db, fence_id)
    }
    live -> {
      // /v2 の session:取引の外にいれば 57P01 で閉じる(取引の中・往復の間は終わるまで待つ)
      list.each(live, fn(e) {
        case e.1 == Ws {
          True -> {
            let _ = send(e.0, DleamWsFenced)
            Nil
          }
          False -> Nil
        }
      })
      let now = now_ms()
      let next_kill1 = case
        now - t0 >= cint(current_conf(), FenceCancelMs) && now >= next_kill
      {
        True -> {
          // 締め切りを超えた:走っている文を cancel し、/v2 の session は取引の中でも閉じる
          list.each(run_conns(db), fn(m) {
            case m {
              [c] -> {
                let _ = catch_any(fn() { epgsql_cancel(c) })
                Nil
              }
              _ -> Nil
            }
          })
          list.each(live, fn(e) {
            case e.1 == Ws {
              True -> {
                let _ = send(e.0, DleamWsFenceKill)
                Nil
              }
              False -> Nil
            }
          })
          now + 200
        }
        False -> next_kill
      }
      process.sleep(10)
      drain_loop(db, fence_id, t0, next_kill1)
    }
  }
}

/// 終わったプロセスの印を捨てる(poll_ms ごと)。/v2 の session は印を抜かずに終わり、締め切りで kill したクエリの
/// プロセスは not_running/0 を通らない。柵の無い間は drainer が捨てないので、ここで捨てないと溜まり続ける
pub fn prune() -> Atom {
  let inflight: List(#(#(String, Pid, Dynamic), Kind)) =
    ets_tab2list(DleamRouteInflight)
  list.each(inflight, fn(e) {
    case process.is_alive(e.0.1) {
      True -> Nil
      False -> {
        let _ = ets_delete(DleamRouteInflight, e.0)
        Nil
      }
    }
  })
  let running: List(#(Pid, String, Dynamic)) = ets_tab2list(DleamRouteRunning)
  list.each(running, fn(e) {
    case process.is_alive(e.0) {
      True -> Nil
      False -> {
        let _ = ets_delete(DleamRouteRunning, e.0)
        Nil
      }
    }
  })
  ok()
}

fn live(db: String) -> List(#(Pid, Kind)) {
  list.filter_map(live_entries(db), fn(e) {
    case e {
      [pid, rf, kind] -> {
        let pid: Pid = coerce(pid)
        case process.is_alive(pid) {
          True -> Ok(#(pid, coerce(kind)))
          False -> {
            let _ = ets_delete(DleamRouteInflight, #(db, pid, rf))
            Error(Nil)
          }
        }
      }
      _ -> Error(Nil)
    }
  })
}

/// 返すのは、このクラスタの書ける primary の台の前段だけ(他の台の前段は実行していない)
fn ack_loop(db: String, fence_id: Dynamic) -> Nil {
  case atom_is(probe_route(now_ms()), "local") {
    True -> {
      let body =
        json_encode(
          dyn(
            dict.from_list([
              #("database", dyn(db)),
              #("fence_id", fence_id),
            ]),
          ),
        )
      case post_json("/v1/fence-ack", body) {
        Ok(#(200, _)) -> {
          let _ = log_notice("dleam route: acked the fence on ~ts", [dyn(db)])
          cast(DleamRoute, dyn(#(tag("acked"), fence_id)))
        }
        Ok(#(409, _)) -> Nil
        other -> {
          let shown = case other {
            Ok(#(s, b)) -> dyn(#(ok(), s, b))
            Error(e) -> dyn(#(tag("error"), e))
          }
          let _ = log_warning("dleam route: fence-ack failed: ~p", [shown])
          process.sleep(500)
          ack_loop(db, fence_id)
        }
      }
    }
    False -> {
      process.sleep(200)
      ack_loop(db, fence_id)
    }
  }
}

// ---------------------------------------------------------------- DO への HTTP

fn auth() -> List(#(List(Int), List(Int))) {
  [
    #(
      binary_to_list("authorization"),
      list.append(
        binary_to_list("Bearer "),
        binary_to_list(cstr(current_conf(), Key)),
      ),
    ),
  ]
}

fn get_json(path: String, timeout_ms: Int) -> Result(Dynamic, Dynamic) {
  let url = cstr(current_conf(), Table) <> path
  case
    httpc_request(
      tag("get"),
      #(binary_to_list(url), auth()),
      list.append(
        [
          dyn(#(tag("timeout"), timeout_ms)),
          dyn(#(tag("connect_timeout"), int.min(2000, timeout_ms))),
        ],
        ssl_opts(url),
      ),
      [dyn(#(tag("body_format"), tag("binary")))],
      DleamRoute,
    )
  {
    Ok(#(#(_, 200, _), _, body)) -> Ok(json_decode(body))
    Ok(#(#(_, status, _), _, body)) -> Error(dyn(#(status, body)))
    Error(why) -> Error(why)
  }
}

fn post_json(path: String, body: Dynamic) -> Result(#(Int, BitArray), Dynamic) {
  let url = cstr(current_conf(), Table) <> path
  case
    httpc_request(
      tag("post"),
      #(binary_to_list(url), auth(), binary_to_list("application/json"), body),
      list.append(
        [
          dyn(#(tag("timeout"), 5000)),
          dyn(#(tag("connect_timeout"), 2000)),
        ],
        ssl_opts(url),
      ),
      [dyn(#(tag("body_format"), tag("binary")))],
      DleamRoute,
    )
  {
    Ok(#(#(_, status, _), _, rbody)) -> Ok(#(status, rbody))
    Error(why) -> Error(why)
  }
}

// ---------------------------------------------------------------- 押し出し:DO への WebSocket

fn t_close(t: Transport, s: Dynamic) -> Dynamic {
  case t {
    Ssl -> ssl_close(s)
    GenTcp -> tcp_close(s)
  }
}

fn t_send(t: Transport, s: Dynamic, data: BitArray) -> Dynamic {
  case t {
    Ssl -> ssl_send(s, data)
    GenTcp -> tcp_send(s, data)
  }
}

fn t_recv(t: Transport, s: Dynamic, timeout: Int) -> Result(BitArray, Dynamic) {
  case t {
    Ssl -> ssl_recv(s, 0, timeout)
    GenTcp -> tcp_recv(s, 0, timeout)
  }
}

/// 繋ぎ、差分を受けて gen_server に渡す。切れたら繋ぎ直す(1 秒から倍々、上限 30 秒)。
/// ping は route.ping_ms(既定 30 秒)の間 何も来なければ送る。DO は auto response で返す(DO を起こさない)。
/// pong も差分も ping_ms × 3 来ない接続は死んだとみなし、gen_server がすぐ控えの引きに移る。pong は「版を確かめた」に
/// 数える(押し出しの道が生きていれば、版が変わったときに差分が来ている)
fn ws_loop(parent: Pid, c: Conf, backoff: Int) -> Nil {
  case ws_connect(c) {
    Ok(#(t, s, rest)) -> {
      cast(parent, ws_msg(True))
      let why =
        catch_any(fn() { ws_recv(parent, t, s, rest, cint(c, PingMs), 0) })
      let _ = catch_any(fn() { t_close(t, s) })
      cast(parent, ws_msg(False))
      let _ = log_warning("dleam route: the watch WebSocket closed: ~p", [why])
      process.sleep(1000)
      ws_loop(parent, c, 1000)
    }
    Error(why) -> {
      cast(parent, ws_msg(False))
      let _ =
        log_warning("dleam route: could not open the watch WebSocket: ~p", [
          why,
        ])
      process.sleep(backoff)
      ws_loop(parent, c, int.min(30_000, backoff * 2))
    }
  }
}

fn ws_connect(c: Conf) -> Result(#(Transport, Dynamic, BitArray), Dynamic) {
  let table = cstr(c, Table)
  let key = cstr(c, Key)
  let u = uri_parse(table)
  let scheme: String = coerce(mget_strict(tag("scheme"), u))
  let host: String = coerce(mget_strict(tag("host"), u))
  let #(t, def_port) = case scheme {
    "https" -> #(Ssl, 443)
    _ -> #(GenTcp, 80)
  }
  let port: Int = coerce(mget(tag("port"), u, dyn(def_port)))
  let path0 = mget(tag("path"), u, dyn(""))
  let base: String = case path0 == dyn("/") {
    True -> ""
    False -> coerce(path0)
  }
  let path = base <> "/v1/watch?since=" <> int.to_string(int.max(0, version()))
  let opts = [
    dyn(tag("binary")),
    dyn(#(tag("active"), False)),
    dyn(#(tag("packet"), tag("raw"))),
  ]
  let tls_opts = case t {
    Ssl -> [
      dyn(#(tag("verify"), tag("verify_peer"))),
      dyn(#(tag("cacerts"), cacerts_get())),
      dyn(#(tag("server_name_indication"), binary_to_list(host))),
      dyn(
        #(tag("customize_hostname_check"), [
          dyn(#(tag("match_fun"), hostname_match_fun(Https))),
        ]),
      ),
    ]
    GenTcp -> []
  }
  let connected = case t {
    Ssl ->
      ssl_connect(binary_to_list(host), port, list.append(opts, tls_opts), 5000)
    GenTcp ->
      tcp_connect(binary_to_list(host), port, list.append(opts, tls_opts), 5000)
  }
  case connected {
    Ok(s) -> {
      let ws_key = bit_array.base64_encode(strong_rand_bytes(16), True)
      let req =
        "GET "
        <> path
        <> " HTTP/1.1\r\nHost: "
        <> host
        <> "\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
        <> "Sec-WebSocket-Key: "
        <> ws_key
        <> "\r\nSec-WebSocket-Version: 13\r\nAuthorization: Bearer "
        <> key
        <> "\r\n\r\n"
      must_ok(t_send(t, s, bit_array.from_string(req)))
      case read_head(t, s, <<>>) {
        Ok(#(head, rest)) ->
          case head {
            <<"HTTP/1.1 101":utf8, _:bytes>> -> Ok(#(t, s, rest))
            _ -> {
              let _ = t_close(t, s)
              let first = case bits_split(head, <<"\r\n":utf8>>) {
                [h, ..] -> h
                [] -> <<>>
              }
              Error(dyn(#(tag("handshake"), first)))
            }
          }
        Error(why) -> {
          let _ = t_close(t, s)
          Error(why)
        }
      }
    }
    Error(why) -> Error(why)
  }
}

fn read_head(
  t: Transport,
  s: Dynamic,
  buf: BitArray,
) -> Result(#(BitArray, BitArray), Dynamic) {
  case bits_split(buf, <<"\r\n\r\n":utf8>>) {
    [head, rest] -> Ok(#(head, rest))
    _ ->
      case bit_array.byte_size(buf) > 16_384 {
        True -> Error(dyn(tag("head_too_large")))
        False ->
          case t_recv(t, s, 5000) {
            Ok(more) -> read_head(t, s, <<buf:bits, more:bits>>)
            Error(why) -> Error(why)
          }
      }
  }
}

fn ws_recv(
  parent: Pid,
  t: Transport,
  s: Dynamic,
  buf: BitArray,
  ping_ms: Int,
  missed: Int,
) -> Dynamic {
  case ws_frame(buf) {
    Frame(op, payload, rest) ->
      case op {
        1 -> {
          case payload == <<"pong":utf8>> {
            // 確かめた時刻はここで入れる(gen_server がキャッシュの書き込みで詰まっていても遅れない)。
            // gen_server へは、キャッシュに時刻を書く周期のために知らせるだけ
            True -> {
              confirm()
              cast(parent, dyn(Confirmed))
            }
            False -> cast(parent, dyn(#(tag("diff"), json_decode(payload))))
          }
          ws_recv(parent, t, s, rest, ping_ms, 0)
        }
        8 -> dyn(#(tag("closed_by_peer"), payload))
        9 -> {
          must_ok(t_send(t, s, ws_encode(10, payload)))
          ws_recv(parent, t, s, rest, ping_ms, 0)
        }
        _ -> ws_recv(parent, t, s, rest, ping_ms, 0)
      }
    More ->
      case t_recv(t, s, ping_ms) {
        Ok(more) -> ws_recv(parent, t, s, <<buf:bits, more:bits>>, ping_ms, 0)
        Error(why) ->
          case atom_is(why, "timeout") {
            True ->
              case missed >= 2 {
                True -> dyn(tag("no_pong"))
                False -> {
                  must_ok(t_send(t, s, ws_encode(1, <<"ping":utf8>>)))
                  ws_recv(parent, t, s, buf, ping_ms, missed + 1)
                }
              }
            False -> why
          }
      }
  }
}

/// 送り手(DO)の frame は mask されない。断片(FIN = 0)は DO が送らないので扱わない
fn ws_frame(buf: BitArray) -> Frame {
  case buf {
    <<_:1, _:3, op:4, 0:1, 126:7, len:16, payload:bytes-size(len), rest:bytes>> ->
      Frame(op, payload, rest)
    <<_:1, _:3, op:4, 0:1, 127:7, len:64, payload:bytes-size(len), rest:bytes>> ->
      Frame(op, payload, rest)
    <<_:1, _:3, op:4, 0:1, len:7, payload:bytes-size(len), rest:bytes>>
      if len < 126
    -> Frame(op, payload, rest)
    _ -> More
  }
}

/// client の frame は mask する
fn ws_encode(op: Int, payload: BitArray) -> BitArray {
  let mask = strong_rand_bytes(4)
  let len = bit_array.byte_size(payload)
  let len_bits = case len < 126, len < 65_536 {
    True, _ -> <<1:1, len:7>>
    False, True -> <<1:1, 126:7, len:16>>
    False, False -> <<1:1, 127:7, len:64>>
  }
  <<1:1, 0:3, op:4, len_bits:bits, mask:bits, mask_payload(payload, mask):bits>>
}

fn mask_payload(payload: BitArray, mask: BitArray) -> BitArray {
  let assert <<m:32>> = mask
  let assert <<m1:8, m2:8, m3:8, _:8>> = mask
  mask_words(payload, m, [m1, m2, m3], <<>>)
}

fn mask_words(
  rest: BitArray,
  m: Int,
  tail_key: List(Int),
  acc: BitArray,
) -> BitArray {
  case rest {
    <<w:32, more:bytes>> ->
      mask_words(more, m, tail_key, <<
        acc:bits,
        { int.bitwise_exclusive_or(w, m) }:32,
      >>)
    _ -> mask_tail(rest, tail_key, acc)
  }
}

fn mask_tail(rest: BitArray, key: List(Int), acc: BitArray) -> BitArray {
  case rest, key {
    <<b:8, more:bytes>>, [k, ..ks] ->
      mask_tail(more, ks, <<acc:bits, { int.bitwise_exclusive_or(b, k) }:8>>)
    _, _ -> acc
  }
}

// ---------------------------------------------------------------- クラスタの間の mTLS の証明書(P1-7)

/// route.tls の証明書・鍵・CA を DER で渡す ssl の options。1 秒に 1 度まで file の中身を読み直し、替わっていれば
/// 新しい物を返す(読めない・形が違う時は前に読めた物を使い続け、log に出す)。route.tls が無ければ []。
/// 写しは ETS の {'$tls', 確かめた時刻, 中身の hash, Opts}(persistent_term は替えるたびに全体の GC が走るので使わない)
pub fn tls_opts() -> List(Dynamic) {
  tls_opts_of(coerce(cd(current_conf(), Tls)))
}

fn tls_opts_of(files: List(#(TlsKey, List(Int)))) -> List(Dynamic) {
  case files {
    [] -> []
    _ -> {
      let now = now_ms()
      let prev: List(#(Atom, Int, BitArray, List(Dynamic))) =
        ets_lookup(DleamRouteTab, tag("$tls"))
      case prev {
        [#(_, at, _, opts)] if now - at < 1000 -> opts
        _ -> {
          let paths =
            list.map([Certfile, Keyfile, Cacertfile], fn(k) {
              let assert Ok(p) = list.key_find(files, k)
              list_to_binary(p)
            })
          case
            try_run(fn() {
              let bins =
                list.map(paths, fn(p) {
                  let assert Ok(b) = file_read(p)
                  b
                })
              let hash = crypto_hash(tag("sha256"), bins)
              let opts = case prev {
                [#(_, _, h, o)] if h == hash -> o
                _ -> load_tls(bins)
              }
              #(hash, opts)
            })
          {
            Ok(#(new_hash, new_opts)) -> {
              case prev {
                [#(_, _, h, _)] if h != new_hash -> {
                  let _ =
                    log_notice(
                      "dleam route: reloaded the inter-cluster TLS certificate",
                      [],
                    )
                  Nil
                }
                _ -> Nil
              }
              let _ =
                ets_insert(DleamRouteTab, #(
                  tag("$tls"),
                  now,
                  new_hash,
                  new_opts,
                ))
              new_opts
            }
            Error(#(cl, e)) ->
              case prev {
                [#(_, _, h, old)] -> {
                  let _ =
                    log_error(
                      "dleam notify: could not reload the inter-cluster TLS files (~p:~p); "
                        <> "keeping the last certificate",
                      [cl, e],
                    )
                  let _ = ets_insert(DleamRouteTab, #(tag("$tls"), now, h, old))
                  old
                }
                _ -> raise(cl, e, [])
              }
          }
        }
      }
    }
  }
}

fn pem_certs(pem: BitArray) -> List(BitArray) {
  list.filter_map(pem_decode(pem), fn(e) {
    case atom.to_string(e.0) == "Certificate" && atom_is(e.2, "not_encrypted") {
      True -> Ok(e.1)
      False -> Error(Nil)
    }
  })
}

fn load_tls(bins: List(BitArray)) -> List(Dynamic) {
  let assert [cert_pem, key_pem, ca_pem] = bins
  let chain = pem_certs(cert_pem)
  let key_entries =
    list.filter(pem_decode(key_pem), fn(e) {
      list.contains(
        ["ECPrivateKey", "RSAPrivateKey", "PrivateKeyInfo"],
        atom.to_string(e.0),
      )
    })
  let assert [key_entry, ..] = key_entries
  let assert True = atom_is(key_entry.2, "not_encrypted")
  let cas = pem_certs(ca_pem)
  case chain != [] && cas != [] {
    True -> Nil
    False -> raise_error(#(tag("route_tls"), NoCertificate))
  }
  // 証明書と鍵を別々の file で替える間(片方だけ新しい)の組は使わない(前の組のまま、次の読み直しで揃う)
  let assert [first_cert, ..] = chain
  case key_matches(first_cert, dyn(key_entry)) {
    True -> Nil
    False -> raise_error(#(tag("route_tls"), KeyDoesNotMatchCertificate))
  }
  [
    dyn(#(tag("cert"), chain)),
    dyn(#(tag("key"), #(key_entry.0, key_entry.1))),
    dyn(#(tag("cacerts"), cas)),
  ]
}

// ---------------------------------------------------------------- 他のクラスタからの口(mTLS)

/// route.listen に mTLS で受け、相手の証明書を route.tls.ca で確かめる。最初の byte が `DLEAM-` の接続は他のクラスタから
/// 継がれた /v2・TCP の口の session(下の routed_session、便 x-relay)、ほかは自分の前段の口(listen)へ route.relay_ip から
/// byte を継ぐ。前段は relay_ip から来た要求だけ dleam-routed・dleam-route-version を読む(server.gleam)
pub fn start_listener(c: Conf) -> Atom {
  let inbound = inbound_of(c)
  case inbound == null() {
    True -> ok()
    False -> {
      let tls: List(Dynamic) = coerce(cd(c, Tls))
      let assert True = tls != []
      let assert Ok(port) = field_of(inbound, "port", decode.int)
      let host =
        result.unwrap(field_of(inbound, "host", decode.string), "0.0.0.0")
      let assert Ok(ip) = inet_parse_address(binary_to_list(host))
      let assert Ok(l) =
        ssl_listen(
          port,
          list.append(
            [
              dyn(tag("binary")),
              dyn(#(tag("ip"), ip)),
              dyn(#(tag("reuseaddr"), True)),
              dyn(#(tag("active"), False)),
              dyn(#(tag("verify"), tag("verify_peer"))),
              dyn(#(tag("fail_if_no_peer_cert"), True)),
              dyn(#(tag("versions"), [tag("tlsv1.3"), tag("tlsv1.2")])),
            ],
            tls_opts_of(coerce(tls)),
          ),
        )
      let pid = spawn_plain(fn() { accept_loop(l) })
      must_ok(ssl_controlling_process(l, pid))
      ok()
    }
  }
}

fn accept_loop(l: Dynamic) -> Nil {
  case ssl_accept(l) {
    Ok(t) -> {
      let pid =
        spawn_plain(fn() {
          let sock =
            process.new_selector()
            |> process.select_record(tag("go"), 1, fn(d) { element(2, d) })
            |> process.selector_receive_forever
          relay(sock)
        })
      case atom_is(ssl_controlling_process(t, pid), "ok") {
        True -> {
          let _ = send(pid, #(tag("go"), t))
          Nil
        }
        False -> {
          let _ = exit_pid(pid, tag("kill"))
          let _ = ssl_close(t)
          Nil
        }
      }
      accept_loop(l)
    }
    Error(e) ->
      case atom_is(e, "closed") {
        True -> Nil
        False -> accept_loop(l)
      }
  }
}

fn relay(t: Dynamic) -> Nil {
  // 証明書は handshake のたびに今の file から(替わっていれば読み直した物)。listen の時の物は使わない
  case ssl_handshake(t, tls_opts(), 5000) {
    Ok(s) -> {
      // 1 行目の印(`DLEAM-XR1 …`)で始まる接続は他のクラスタの前段が継ぐ /v2・TCP の口の session(便 x-relay)。
      // それ以外は HTTP の要求として前段の口へ継ぐ(読んだ byte から先に渡す)
      let first = first_bytes(fn(timeout) { ssl_recv(s, 0, timeout) })
      case decode.run(first, first_decoder()) {
        Ok(#("session", line, rest)) -> routed_session(s, line, rest)
        Ok(#(_, head, _)) -> http_relay(s, head)
        Error(_) -> {
          let why: Dynamic = element(2, first)
          let _ =
            log_warning_chars(
              flatten(
                io_format("dleam route: inbound connection refused: ~s", [
                  why,
                ]),
              ),
            )
          let _ = ssl_close(s)
          Nil
        }
      }
    }
    Error(why) -> {
      let _ =
        log_warning("dleam route: inbound mTLS handshake failed: ~p", [why])
      let _ = ssl_close(t)
      Nil
    }
  }
}

fn first_decoder() -> decode.Decoder(#(String, BitArray, BitArray)) {
  use t <- decode.field(0, atom.decoder())
  case atom.to_string(t) {
    "session" -> {
      use line <- decode.field(1, decode.bit_array)
      use rest <- decode.field(2, decode.bit_array)
      decode.success(#("session", line, rest))
    }
    "http" -> {
      use head <- decode.field(1, decode.bit_array)
      decode.success(#("http", head, <<>>))
    }
    _ -> decode.failure(#("", <<>>, <<>>), "first_bytes")
  }
}

fn http_relay(s: Dynamic, head: BitArray) -> Nil {
  let c = current_conf()
  let relay_to: #(List(Int), Int) = coerce(cd(c, RelayTo))
  let relay_ip = cd(c, RelayIp)
  case
    tcp_connect(
      relay_to.0,
      relay_to.1,
      [
        dyn(tag("binary")),
        dyn(#(tag("active"), True)),
        dyn(#(tag("ip"), relay_ip)),
        dyn(#(tag("nodelay"), True)),
      ],
      2000,
    )
  {
    Ok(cs) -> {
      must_ok(tcp_send(cs, head))
      must_ok(ssl_setopts(s, [dyn(#(tag("active"), True))]))
      relay_loop(s, cs)
    }
    Error(why) -> {
      let _ =
        log_warning("dleam route: inbound relay could not reach the front: ~p", [
          why,
        ])
      let _ = ssl_close(s)
      Nil
    }
  }
}

fn relay_loop(s: Dynamic, c: Dynamic) -> Nil {
  let msg =
    process.new_selector()
    |> process.select_record(tag("ssl"), 2, fn(d) {
      SslData(coerce(element(3, d)))
    })
    |> process.select_record(tag("tcp"), 2, fn(d) {
      TcpData(coerce(element(3, d)))
    })
    |> process.select_record(tag("ssl_closed"), 1, fn(_) { SslClosed })
    |> process.select_record(tag("tcp_closed"), 1, fn(_) { TcpClosed })
    |> process.select_record(tag("ssl_error"), 2, fn(_) { SslError })
    |> process.select_record(tag("tcp_error"), 2, fn(_) { TcpError })
    |> process.selector_receive_forever
  case msg {
    SslData(data) -> {
      let _ = tcp_send(c, data)
      relay_loop(s, c)
    }
    TcpData(data) -> {
      let _ = ssl_send(s, data)
      relay_loop(s, c)
    }
    SslClosed -> {
      let _ = tcp_close(c)
      Nil
    }
    TcpClosed -> {
      let _ = ssl_close(s)
      Nil
    }
    SslError -> {
      let _ = tcp_close(c)
      Nil
    }
    TcpError -> {
      let _ = ssl_close(s)
      Nil
    }
  }
}

// ---------------------------------------------------------------- /v2・TCP の口の session のクラスタの間の継ぎ(便 x-relay)
//
// 持ち主が他のクラスタのテナントの session は、着いた前段が持ち主のクラスタの mTLS の口(写しのクラスタの一覧の
// front_url の host と port。HTTP の /sql と同じ口・同じ証明書)へ継ぐ。最初の 1 行は
//   DLEAM-XR1 <session id> <回したクラスタ> <回した側の写しの版> <ws | pg>[ <照らす host>]\n
// で、その後ろに startup と先に受けていた client の byte が続く。受ける側は印で HTTP の relay と分け、/sql と同じく
// 回した側の版に追いついてから(dleam_ws の route)持ち主を引く。持ち主でなければ回し返さない(57P01)。
// 印の名(版)が違う・形が違う 1 行は断る(log に残して閉じる。session は起きない)

const session_magic = <<"DLEAM-XR1":utf8>>

const mark_prefix = <<"DLEAM-":utf8>>

/// 1 行目の上限(印 9 + id 32 + クラスタの名 64 + 版 20 + 口 2 + host + 空白と改行。dleam_ws_reg と同じ 400)
const max_session_line = 400

/// 受けた最初の byte で分ける。Recv(Timeout) は {ok, Bin} | {error, R}。
/// {session, Line, Rest} | {http, Head} | {error, Why}
pub fn first_bytes(recv: fn(Int) -> Result(BitArray, Dynamic)) -> Dynamic {
  first_bytes_buf(recv, <<>>)
}

fn first_bytes_buf(
  recv: fn(Int) -> Result(BitArray, Dynamic),
  buf: BitArray,
) -> Dynamic {
  let n = int.min(bit_array.byte_size(buf), 6)
  case bits_part(buf, 0, n) == bits_part(mark_prefix, 0, n) {
    False -> dyn(#(tag("http"), buf))
    True ->
      case n == 6 {
        True ->
          case bits_split(buf, <<"\n":utf8>>) {
            [line, rest] ->
              case bit_array.byte_size(line) <= max_session_line {
                True -> dyn(#(tag("session"), line, rest))
                False -> dyn(Error("session line too long"))
              }
            _ ->
              case bit_array.byte_size(buf) > max_session_line {
                True -> dyn(Error("session line too long"))
                False -> more(recv, buf)
              }
          }
        False -> more(recv, buf)
      }
  }
}

fn more(recv: fn(Int) -> Result(BitArray, Dynamic), buf: BitArray) -> Dynamic {
  case recv(5000) {
    Ok(m) -> first_bytes_buf(recv, <<buf:bits, m:bits>>)
    Error(why) ->
      case atom_is(why, "closed") && buf == <<>> {
        True -> dyn(Error("closed before any byte"))
        False ->
          dyn(Error(iolist_to_binary(io_format("no first line: ~p", [why]))))
      }
  }
}

/// {ok, #{id, from, version, iface, host}} | {error, Why}
pub fn parse_session_line(
  line: BitArray,
) -> Result(Dict(SessionKey, Dynamic), BitArray) {
  case bits_split_global(line, <<" ":utf8>>, [tag("global")]) {
    [magic, ..] if magic != session_magic ->
      Error(<<
        "unknown session mark ":utf8,
        printable(magic):bits,
        " (this front speaks ":utf8,
        session_magic:bits,
        ")":utf8,
      >>)
    [_, id, from, ver, iface, ..host] ->
      case
        bit_array.byte_size(id) == 32
        && bit_array.byte_size(from) > 0
        && bit_array.byte_size(from) <= 64
        && list.length(host) <= 1
      {
        False -> Error(<<"malformed session line":utf8>>)
        True ->
          case version_of(ver), iface_of(iface), host {
            Error(_), _, _ -> Error(<<"malformed route version":utf8>>)
            _, Error(_), _ -> Error(<<"unknown interface":utf8>>)
            _, _, [<<>>] -> Error(<<"empty host":utf8>>)
            Ok(v), Ok(i), _ ->
              Ok(
                dict.from_list([
                  #(Id, dyn(id)),
                  #(From, dyn(from)),
                  #(Version, dyn(v)),
                  #(Iface, dyn(i)),
                  #(Host, case host {
                    [h] -> dyn(h)
                    _ -> dyn(<<>>)
                  }),
                ]),
              )
          }
      }
    _ -> Error(<<"malformed session line":utf8>>)
  }
}

fn version_of(b: BitArray) -> Result(Int, Nil) {
  case try_run(fn() { binary_to_integer(b) }) {
    Ok(v) if v >= 0 ->
      case bit_array.byte_size(b) <= 20 {
        True -> Ok(v)
        False -> Error(Nil)
      }
    _ -> Error(Nil)
  }
}

fn iface_of(b: BitArray) -> Result(Kind, Nil) {
  case b {
    <<"ws":utf8>> -> Ok(Ws)
    <<"pg":utf8>> -> Ok(Tcp)
    _ -> Error(Nil)
  }
}

fn printable(b: BitArray) -> BitArray {
  let head = bits_part(b, 0, int.min(16, bit_array.byte_size(b)))
  printable_loop(head, <<>>)
}

fn printable_loop(rest: BitArray, acc: BitArray) -> BitArray {
  case rest {
    <<c:8, more:bytes>> ->
      case c >= 0x21 && c < 0x7f {
        True -> printable_loop(more, <<acc:bits, c:8>>)
        False -> printable_loop(more, <<acc:bits, 63:8>>)
      }
    _ -> acc
  }
}

/// 回す側の 1 行目(Host は dleam_route:peer_host/1 の値。<<>> なら付けない)
pub fn session_line(
  id: String,
  version: Int,
  iface: Kind,
  host: String,
) -> String {
  let i = case iface {
    Tcp -> "pg"
    _ -> "ws"
  }
  let base =
    "DLEAM-XR1 "
    <> id
    <> " "
    <> cluster()
    <> " "
    <> int.to_string(version)
    <> " "
    <> i
  case host {
    "" -> base <> "\n"
    _ -> base <> " " <> host <> "\n"
  }
}

fn routed_session(s: Dynamic, line: BitArray, rest: BitArray) -> Nil {
  let self = cluster()
  case parse_session_line(line) {
    Ok(m) -> {
      let get = fn(k) {
        let assert Ok(v) = dict.get(m, k)
        v
      }
      let from: BitArray = coerce(get(From))
      case from == bit_array.from_string(self) {
        // 自分のクラスタから来た印は、写しの食い違い(回し返し)。受けない
        True ->
          refuse_session(s, <<"a session routed from this cluster itself":utf8>>)
        False -> {
          let _ =
            ws_start_routed(
              s,
              coerce(get(Id)),
              from,
              coerce(get(Version)),
              rest,
              coerce(get(Host)),
              coerce(get(Iface)),
            )
          Nil
        }
      }
    }
    Error(why) -> refuse_session(s, why)
  }
}

fn refuse_session(s: Dynamic, why: BitArray) -> Nil {
  let peer = case ssl_peername(s) {
    Ok(#(ip, _)) -> inet_ntoa(ip)
    _ -> dyn(binary_to_list("?"))
  }
  let _ =
    log_warning_chars(
      flatten(
        io_format("dleam route: routed session from ~s refused: ~s", [
          peer,
          dyn(why),
        ]),
      ),
    )
  let _ = ssl_close(s)
  Nil
}

/// 持ち主のクラスタの mTLS の口(`https://<host>:<port>/sql`)へ TLS で繋ぐ(自分の証明書を出し、相手を route.tls.ca と
/// 名(IP の SAN)で確かめる。/sql の回しの httpc と同じ確かめ)。socket は active false で返す
pub fn connect_cluster(url: String) -> Result(Dynamic, Dynamic) {
  // uri_string:parse は形の悪い URL で {error, _, _} を返す。元はそれも bad_cluster_url に落とした(maps:get で落とさない)
  let parsed = uri_parse(url)
  let u = case dynamic.classify(parsed) == "Dict" {
    True -> parsed
    False -> dyn(dict.new())
  }
  let scheme = mget(tag("scheme"), u, dyn(None))
  let host = mget(tag("host"), u, dyn(None))
  let port = mget(tag("port"), u, dyn(None))
  case
    scheme == dyn("https")
    && dynamic.classify(host) == "String"
    && dynamic.classify(port) == "Int"
  {
    True -> {
      let h: String = coerce(host)
      let opts =
        list.append(
          [
            dyn(tag("binary")),
            dyn(#(tag("active"), False)),
            dyn(#(tag("nodelay"), True)),
            dyn(#(tag("verify"), tag("verify_peer"))),
            dyn(#(tag("versions"), [tag("tlsv1.3"), tag("tlsv1.2")])),
            dyn(
              #(tag("customize_hostname_check"), [
                dyn(#(tag("match_fun"), hostname_match_fun(Https))),
              ]),
            ),
          ],
          tls_opts(),
        )
      ssl_connect(binary_to_list(h), coerce(port), opts, 2000)
    }
    False -> Error(dyn(#(tag("bad_cluster_url"), url)))
  }
}
