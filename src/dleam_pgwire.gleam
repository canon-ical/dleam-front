//// TCP の口(PostgreSQL の wire をそのまま、TLS だけ。便 dleam-f1-front-tcp)。設計は tech
//// `_drafts/dleam/08-sync-replication.v0.md` の「出ていく:網は前段の TCP の口を開ける案を推し…」(A 案)。
////
//// - 設定のファイル(DLEAM_FRONT_CONFIG)の tcp の節:{"host", "port", "cert", "key"}。節が無ければ口を開けない(既定は閉じる)。
////   任意:"send_timeout_ms"(client への送りの締め切り、既定 120000。wal_sender_timeout の既定 60 秒より長く)、
////   "pretls_connections"(TLS を張る前の接続の数の上限、既定 64。r2 P1-4)、"backlog"(listen の backlog、既定 128。
////   便 C1:手 core.sh front が両方を台の核の接続の上限 WBX_MAX_CONNECTIONS と同じに置く ── 切り替えの後に全テナントが一度に繋ぎ直す形を受ける)、
////   "keepalive_idle_s"・"keepalive_interval_s"・"keepalive_count"(client の socket の TCP keepalive、既定 60・10・6。
////   黙って消えた client ── 台が落ちた・NAT が切れた、FIN の来ない切れ方 ── を約 2 分で切り、session と枠を返す。
////   便 dleam-x1c-front-exit r2)
//// - 起動時に証明書と鍵で自分に 1 回 handshake する(読めない・組が合わない・暗号つきの鍵は起きるときに落とす。r2 P1-7)
//// - accept のプロセスは見張りのプロセスが起こし直す(60 秒に 5 回を超えたら前段ごと落とす。r2 P1-4)
//// - TLS は 2 通り:SSLRequest(8 byte に `S` を返してから TLS)と、PG 17 の direct(sslnegotiation=direct。最初の
////   byte が TLS の handshake の 0x16、ALPN `postgresql` が要る)
//// - TLS の無い startup は FATAL 28000 で断る(TLS 無しで password を受けない)。GSSENCRequest は `N`(GSS の暗号は
////   無い)を返し、続く SSLRequest を待つ。TLS の無い CancelRequest は受ける(libpq の PQcancel は TLS を張らない。
////   password も鍵の外の値も運ばない)
//// - TLS を解いた後の byte は対話の口の session(dleam_ws:serve_tcp)がそのまま受ける:同じ startup・認証・枠・計量・
////   primary への回し・経路表の回し。replication = database はこの口だけで出口の role に許す(dleam_ws)

import gleam/bit_array
import gleam/dict.{type Dict}
import gleam/dynamic.{type Dynamic}
import gleam/dynamic/decode
import gleam/erlang/atom.{type Atom}
import gleam/erlang/process.{type Pid}
import gleam/list

// 定数(Erlang の -define)。bit 列の pattern には const が使えないので、pattern では値を直に書く。
// PROTO_3 = 196608、SSL_REQ = 80877103、GSS_REQ = 80877104、CANCEL_REQ = 80877102
const stop_deadline_key = "dleam_pgwire_stop_deadline"

/// 前段の止めの合図を TLS の前の読みで受けた後、client の byte を待つ猶予(便 E1 r2)。止めの間に繋いだ client も SSLRequest・TLS を
/// 済ませて session になり、FATAL 57P01 を読める(合図ですぐ閉じると、client は `S` の前に切られ、t24 では reset_raw)。黙る接続は
/// 認証の締め切り(ws_auth_ms)まで待たせず、この猶予で閉じる
const stop_grace_ms = 2000

type Socket

pub type IpAddr

pub type Opt {
  Binary
  Ip(IpAddr)
  Active(Bool)
  Reuseaddr(Bool)
  Packet(Atom)
  Nodelay(Bool)
  Backlog(Int)
  SendTimeout(Int)
  SendTimeoutClose(Bool)
  Keepalive(Bool)
  Raw(Int, Int, BitArray)
  Certfile(List(Int))
  Keyfile(List(Int))
  Versions(List(Atom))
  AlpnPreferredProtocols(List(String))
  ClientRenegotiation(Bool)
  AlpnAdvertisedProtocols(List(String))
  Verify(Atom)
}

type Transport {
  Tcp(Socket)
  Ssl(Socket)
}

type How {
  Direct
  Request
}

type Recv {
  Data(BitArray)
  Closed
  Stop
  Timeout
}

type Take {
  Taken(BitArray, BitArray)
  TakeClosed
  TakeTimeout
}

type Go {
  Go(Socket)
}

@external(erlang, "erlang", "=:=")
fn eq(a: a, b: b) -> Bool

@external(erlang, "erlang", "error")
fn erl_error(reason: a) -> b

@external(erlang, "erlang", "exit")
fn erl_exit(reason: a) -> b

@external(erlang, "erlang", "halt")
fn erl_halt(code: Int) -> a

@external(erlang, "erlang", "send")
fn send(pid: Pid, message: a) -> a

@external(erlang, "erlang", "process_flag")
fn process_flag(flag: Atom, value: Bool) -> Bool

@external(erlang, "erlang", "binary_to_list")
fn binary_to_list(b: String) -> List(Int)

@external(erlang, "erlang", "list_to_binary")
fn list_to_binary(l: List(Int)) -> BitArray

@external(erlang, "erlang", "monotonic_time")
fn monotonic_time(unit: Atom) -> Int

@external(erlang, "erlang", "get")
fn pd_get(key: Atom) -> Dynamic

@external(erlang, "erlang", "put")
fn pd_put(key: Atom, value: Int) -> Dynamic

@external(erlang, "persistent_term", "put")
fn pt_put(key: Atom, value: a) -> Dynamic

@external(erlang, "persistent_term", "get")
fn pt_get(key: Atom) -> a

@external(erlang, "maps", "get")
fn maps_get(key: Atom, map: Dynamic) -> Int

@external(erlang, "os", "type")
fn os_type() -> #(Atom, Atom)

@external(erlang, "logger", "error")
fn log_error(format: String, args: List(Dynamic)) -> Dynamic

@external(erlang, "logger", "warning")
fn log_warning(format: String, args: List(Dynamic)) -> Dynamic

@external(erlang, "file", "read_file")
fn read_file(path: String) -> Result(BitArray, Dynamic)

@external(erlang, "json", "decode")
fn json_decode(bin: BitArray) -> Dynamic

@external(erlang, "public_key", "pem_decode")
fn pem_decode(bin: BitArray) -> List(Dynamic)

@external(erlang, "application", "ensure_all_started")
fn ensure_all_started(app: Atom) -> Result(Dynamic, Dynamic)

@external(erlang, "inet", "parse_address")
fn parse_address(host: List(Int)) -> Result(IpAddr, Dynamic)

@external(erlang, "inet", "ntoa")
fn ntoa(ip: IpAddr) -> List(Int)

@external(erlang, "inet", "peername")
fn inet_peername(sock: Socket) -> Result(#(IpAddr, Int), Dynamic)

@external(erlang, "gen_tcp", "listen")
fn tcp_listen(port: Int, opts: List(Opt)) -> Result(Socket, Dynamic)

@external(erlang, "gen_tcp", "accept")
fn tcp_accept(l: Socket) -> Result(Socket, Dynamic)

@external(erlang, "gen_tcp", "controlling_process")
fn controlling_process(sock: Socket, pid: Pid) -> Dynamic

@external(erlang, "gen_tcp", "send")
fn tcp_send(sock: Socket, data: BitArray) -> Dynamic

@external(erlang, "gen_tcp", "close")
fn tcp_close(sock: Socket) -> Dynamic

@external(erlang, "gen_tcp", "unrecv")
fn tcp_unrecv(sock: Socket, data: BitArray) -> Dynamic

@external(erlang, "ssl", "listen")
fn ssl_listen(port: Int, opts: List(Opt)) -> Result(Socket, Dynamic)

@external(erlang, "ssl", "sockname")
fn ssl_sockname(sock: Socket) -> Result(#(IpAddr, Int), Dynamic)

@external(erlang, "ssl", "peername")
fn ssl_peername(sock: Socket) -> Result(#(IpAddr, Int), Dynamic)

@external(erlang, "ssl", "transport_accept")
fn ssl_transport_accept(l: Socket, ms: Int) -> Result(Socket, Dynamic)

@external(erlang, "ssl", "handshake")
fn ssl_handshake(sock: Socket, ms: Int) -> Result(Socket, Dynamic)

@external(erlang, "ssl", "handshake")
fn ssl_handshake_with(
  sock: Socket,
  opts: List(Opt),
  ms: Int,
) -> Result(Socket, Dynamic)

@external(erlang, "ssl", "connect")
fn ssl_connect(
  host: IpAddr,
  port: Int,
  opts: List(Opt),
  ms: Int,
) -> Result(Socket, Dynamic)

@external(erlang, "ssl", "close")
fn ssl_close(sock: Socket) -> Dynamic

@external(erlang, "ssl", "negotiated_protocol")
fn ssl_negotiated_protocol(sock: Socket) -> Result(String, Dynamic)

@external(erlang, "dleam_ws_reg", "acquire")
fn ws_reg_acquire(kind: Atom, limit: Int) -> Atom

@external(erlang, "dleam_ws_reg", "release")
fn ws_reg_release(kind: Atom) -> Dynamic

@external(erlang, "dleam_ws", "serve_tcp")
fn ws_serve_tcp(
  transport: Transport,
  client_ip: BitArray,
  initial: BitArray,
) -> Dynamic

@external(erlang, "dleam_ws", "error_response")
fn ws_error_response(
  severity: String,
  code: String,
  message: String,
) -> BitArray

/// 元と同じ素の spawn・spawn_link(gleam_erlang の spawn は proc_lib 経由で、落ちるたびに CRASH REPORT が出る)
@external(erlang, "dleam_pgwire_ffi", "raw_spawn")
fn raw_spawn(f: fn() -> a) -> Pid

@external(erlang, "dleam_pgwire_ffi", "raw_spawn_link")
fn raw_spawn_link(f: fn() -> a) -> Pid

@external(erlang, "dleam_pgwire_ffi", "recv_once")
fn recv_once(sock: Socket, ms: Int) -> Recv

@external(erlang, "dleam_pgwire_ffi", "set_active_once")
fn set_active_once(sock: Socket) -> Bool

@external(erlang, "dleam_pgwire_ffi", "receive_exit")
fn receive_exit(pid: Pid) -> Dynamic

@external(erlang, "dleam_pgwire_ffi", "await_go")
fn await_go(ms: Int) -> Result(Socket, Nil)

@external(erlang, "dleam_pgwire_ffi", "receive_self_check")
fn receive_self_check(ms: Int) -> Result(Socket, Dynamic)

@external(erlang, "dleam_pgwire_ffi", "tcp_close_quiet")
fn tcp_close_quiet(sock: Socket) -> Nil

@external(erlang, "dleam_pgwire_ffi", "ssl_close_quiet")
fn ssl_close_quiet(sock: Socket) -> Nil

@external(erlang, "dleam_pgwire_ffi", "tcp_send_quiet")
fn tcp_send_quiet(sock: Socket, data: BitArray) -> Nil

@external(erlang, "erlang", "binary_to_atom")
fn a(name: String) -> Atom

fn is_ok(d: Dynamic) -> Bool {
  eq(d, a("ok"))
}

/// 設定のファイルの tcp の節を読み、口を開ける。無ければ何もしない
pub fn start(path: String) -> Nil {
  let assert Ok(bin) = read_file(path)
  let top = as_dict(json_decode(bin))
  let tcp = case dict.get(top, "tcp") {
    Ok(t) -> t
    Error(_) -> dynamic.nil()
  }
  case eq(tcp, a("null")) || eq(tcp, a("nil")) {
    True -> Nil
    False -> open_port(as_dict(tcp))
  }
}

fn as_dict(d: Dynamic) -> Dict(String, Dynamic) {
  let assert Ok(m) = decode.run(d, decode.dict(decode.string, decode.dynamic))
  m
}

fn open_port(t: Dict(String, Dynamic)) -> Nil {
  let assert Ok(port_d) = dict.get(t, "port")
  let assert Ok(cert_d) = dict.get(t, "cert")
  let assert Ok(key_d) = dict.get(t, "key")
  let assert Ok(port) = decode.run(port_d, decode.int)
  let assert Ok(cert) = decode.run(cert_d, decode.string)
  let assert Ok(key) = decode.run(key_d, decode.string)
  let assert Ok(_) = ensure_all_started(a("ssl"))
  let host = case dict.get(t, "host") {
    Ok(h) -> {
      let assert Ok(s) = decode.run(h, decode.string)
      s
    }
    Error(_) -> "0.0.0.0"
  }
  let assert Ok(ip) = parse_address(binary_to_list(host))
  let send_timeout = int_opt(t, "send_timeout_ms", 120_000)
  let pretls = int_opt(t, "pretls_connections", 64)
  let backlog = int_opt(t, "backlog", 128)
  let assert True = list.all([send_timeout, pretls, backlog], fn(v) { v > 0 })
  let keep_alive = keepalive_opts(t)
  // 証明書と鍵が読めない設定は起きるときに落とす(最初の client の handshake で気づくのでは遅い)
  list.each([cert, key], pem)
  // client からの再交渉は受けない(TLS 1.2。r2 P1-7)
  let tls = [
    Certfile(binary_to_list(cert)),
    Keyfile(binary_to_list(key)),
    Versions([a("tlsv1.3"), a("tlsv1.2")]),
    AlpnPreferredProtocols(["postgresql"]),
    ClientRenegotiation(False),
  ]
  self_check(tls)
  pt_put(a("dleam_pgwire_tls"), tls)
  pt_put(a("dleam_pgwire_pretls"), pretls)
  // 内向きの口(dleam_ws:start_peer)も同じ締め切り
  pt_put(a("dleam_tcp_send_timeout_ms"), send_timeout)
  // 送りの締め切り:client が読まない session は送りが失敗して閉じる(dleam_ws の send_failed。r2 P1-2)。
  // keepalive:黙って消えた client は socket の誤り(etimedout)で session が閉じる。accept した socket が受け継ぐ
  let assert Ok(l) =
    tcp_listen(
      port,
      list.append(
        [
          Binary,
          Ip(ip),
          Active(False),
          Reuseaddr(True),
          Packet(a("raw")),
          Nodelay(True),
          Backlog(backlog),
          SendTimeout(send_timeout),
          SendTimeoutClose(True),
        ],
        keep_alive,
      ),
    )
  let pid =
    raw_spawn(fn() {
      process_flag(a("trap_exit"), True)
      keep(l, [])
    })
  let assert True = is_ok(controlling_process(l, pid))
  Nil
}

/// 数の項目。無ければ既定、整数でなければ 0(正の数の確かめで落ちる)
fn int_opt(t: Dict(String, Dynamic), key: String, default: Int) -> Int {
  // keepalive_opts/1 から呼ばれる:ebin だけで呼ばれうる(gleam_stdlib が path に無い)ので maps:get/3 を直に呼ぶ
  let v = maps_get_default(key, t, default)
  case is_integer(v) {
    True -> v
    False -> 0
  }
}

@external(erlang, "maps", "get")
fn maps_get_default(key: String, map: Dict(String, Dynamic), default: a) -> b

@external(erlang, "erlang", "is_integer")
fn is_integer(a: a) -> Bool

/// TCP keepalive の socket の項目。idle(最後の受けから最初の probe まで)・interval(probe の間)・count(返事の無い
/// probe の数)の秒は Linux の TCP_KEEPIDLE(4)・TCP_KEEPINTVL(5)・TCP_KEEPCNT(6)。既定 60 + 10 × 6 = 約 2 分で切る。
/// 流していない replication の session を止めた client は dleam_ws の repl_idle(limits.repl_idle_ms)が見る ──
/// 台が生きていれば kernel が probe に返事をするので、keepalive は client の台ごと消えた形だけを見る
pub fn keepalive_opts(t: Dict(String, Dynamic)) -> List(Opt) {
  let idle = int_opt(t, "keepalive_idle_s", 60)
  let intvl = int_opt(t, "keepalive_interval_s", 10)
  let cnt = int_opt(t, "keepalive_count", 6)
  // list.all も gleam_stdlib なので使わず、1 つずつ見る
  let assert True =
    idle > 0
    && idle <= 32_767
    && intvl > 0
    && intvl <= 32_767
    && cnt > 0
    && cnt <= 32_767
  [
    Keepalive(True),
    ..case os_type() == #(a("unix"), a("linux")) {
      True -> [
        Raw(6, 4, <<idle:32-native>>),
        Raw(6, 5, <<intvl:32-native>>),
        Raw(6, 6, <<cnt:32-native>>),
      ]
      False -> []
    }
  ]
}

/// 起動時の確かめ:設定の証明書と鍵で 127.0.0.1 に口を開け、自分で 1 回 handshake する。鍵と証明書の組が合わない
/// (署名が通らない)・暗号つきの鍵(password が無いので読めない)は、ここで起動を落とす(r2 P1-7)
pub fn self_check(tls: List(Opt)) -> Atom {
  let assert Ok(loopback) = parse_address(binary_to_list("127.0.0.1"))
  case
    ssl_listen(
      0,
      list.append([Binary, Ip(loopback), Active(False), Reuseaddr(True)], tls),
    )
  {
    Ok(ls) -> {
      let assert Ok(#(_, port)) = ssl_sockname(ls)
      let self = process.self()
      raw_spawn(fn() {
        let r = case ssl_transport_accept(ls, 5000) {
          Ok(t) -> ssl_handshake(t, 5000)
          Error(e) -> Error(e)
        }
        send(self, #(a("dleam_pgwire_self_check"), r))
      })
      let client =
        ssl_connect(
          loopback,
          port,
          [
            Binary,
            Active(False),
            Verify(a("verify_none")),
            AlpnAdvertisedProtocols(["postgresql"]),
          ],
          5000,
        )
      let server = receive_self_check(6000)
      list.each([client, server], fn(r) {
        case r {
          Ok(s) -> ssl_close_quiet(s)
          Error(_) -> Nil
        }
      })
      ssl_close(ls)
      case client, server {
        Ok(_), Ok(_) -> a("ok")
        _, _ -> erl_error(#(a("tcp_tls_self_check_failed"), client, server))
      }
    }
    Error(reason) -> erl_error(#(a("tcp_tls_unusable"), reason))
  }
}

fn pem(path: String) -> Nil {
  case read_file(path) {
    Ok(b) if b != <<>> ->
      case pem_decode(b) {
        [_, ..] -> Nil
        [] -> erl_error(#(a("tcp_tls_not_pem"), path))
      }
    other -> erl_error(#(a("tcp_tls_unreadable"), path, other))
  }
}

/// 見張り:listen の socket を持ち、accept のプロセスを link で起こす。accept のプロセスが落ちたら起こし直し、60 秒に
/// 5 回を超えるか listen の socket が閉じたら、前段ごと落とす(口が黙って閉じたまま前段が動き続けない。systemd が
/// 前段を起こし直す。r2 P1-4)
fn keep(l: Socket, restarts0: List(Int)) -> Nil {
  let pid = raw_spawn_link(fn() { accept_loop(l) })
  let reason = receive_exit(pid)
  let now = now_ms()
  let restarts = list.filter(restarts0, fn(t) { now - t < 60_000 })
  case eq(reason, a("listen_closed")) || list.length(restarts) >= 5 {
    True -> {
      log_error(
        "dleam: the TCP port's accept process stopped (~p); stopping the front",
        [reason],
      )
      process.sleep(200)
      erl_halt(1)
    }
    False -> {
      log_error(
        "dleam: the TCP port's accept process stopped (~p); restarting it",
        [reason],
      )
      process.sleep(100)
      keep(l, [now, ..restarts])
    }
  }
}

fn accept_loop(l: Socket) -> Nil {
  case tcp_accept(l) {
    Ok(sock) -> {
      let pid =
        raw_spawn(fn() {
          case await_go(5000) {
            Ok(s) -> conn(s)
            Error(_) -> Nil
          }
        })
      case is_ok(controlling_process(sock, pid)) {
        True -> {
          send(pid, Go(sock))
          Nil
        }
        False -> {
          process.kill(pid)
          tcp_close(sock)
          Nil
        }
      }
      accept_loop(l)
    }
    Error(e) ->
      case eq(e, a("closed")) {
        True -> erl_exit(a("listen_closed"))
        False ->
          case eq(e, a("emfile")) || eq(e, a("enfile")) {
            True -> {
              // fd が尽きた:待たずに回ると空回りする。少し待ってから回り直す(r2 P1-4)
              log_warning("dleam: the TCP port cannot accept: ~p", [e])
              process.sleep(200)
              accept_loop(l)
            }
            False -> accept_loop(l)
          }
      }
  }
}

/// 1 接続 = 1 プロセス。TLS を張るまでの締め切りは対話の口の認証の締め切り(limits.ws_auth_ms)と同じ。
/// TLS を張る前の接続は台ごとに tcp.pretls_connections まで(数は dleam_ws_reg が持ち、このプロセスが終われば返す)。
/// 超えた接続は何も返さずに閉じる(r2 P1-4)。
/// TLS の前の読みは active once で受け、前段の止めの合図({dleam_ws_switched, stop}、dleam_ws_reg:stop_sessions/1)も読む。
/// 合図の後は締め切りを STOP_GRACE_MS 先までに縮め(left/1)、その内に client が TLS を張れば session が始まりで止めの間と見て
/// (dleam_signal:stopping/0)、startup を受けてから 57P01 で閉じる(dleam_ws の stop_first_byte/1)。来なければ何も返さずに閉じる(client は `S`・`N` か TLS の byte を待っていて、FATAL を読む
/// 口が無い)。gen_tcp:recv の中に居ると合図を読まず、止めが認証の締め切りまで延びた(便 E1 r2、柏木 ゲート 2 P1-1)。
/// 読み過ぎた byte は Buf で持ち越す。TLS の handshake の最中(ssl:handshake)は合図を読まない(締め切りは縮めた物)
fn conn(sock: Socket) -> Nil {
  case
    eq(ws_reg_acquire(a("pretls"), pt_get(a("dleam_pgwire_pretls"))), a("ok"))
  {
    True -> {
      let deadline =
        now_ms() + maps_get(a("auth_ms"), pt_get(a("dleam_ws_conf")))
      first(sock, deadline, False, <<>>)
    }
    False -> {
      tcp_close(sock)
      Nil
    }
  }
}

fn first(sock: Socket, deadline: Int, gss_done: Bool, buf0: BitArray) -> Nil {
  case take(sock, 1, deadline, buf0) {
    Taken(<<0x16>> as b, rest) -> {
      // direct の TLS:ClientHello が先に来る。読んだ byte を戻して TLS に渡す
      let assert True = is_ok(tcp_unrecv(sock, <<b:bits, rest:bits>>))
      tls(sock, Direct, deadline)
    }
    Taken(b, rest) ->
      case take(sock, 3, deadline, rest) {
        Taken(b3, rest3) ->
          packet(sock, <<b:bits, b3:bits>>, deadline, gss_done, rest3)
        _ -> {
          tcp_close(sock)
          Nil
        }
      }
    _ -> {
      tcp_close(sock)
      Nil
    }
  }
}

fn packet(
  sock: Socket,
  head: BitArray,
  deadline: Int,
  gss_done: Bool,
  buf: BitArray,
) -> Nil {
  let assert <<len:32>> = head
  case len < 8 || len > 10_240 {
    True -> refuse(sock, "08P01", "invalid length of startup packet")
    False ->
      case take(sock, len - 4, deadline, buf) {
        // SSL_REQ
        Taken(<<80_877_103:32>>, rest) -> {
          let assert True = is_ok(tcp_send(sock, <<"S":utf8>>))
          let assert True = unrecv(sock, rest)
          tls(sock, Request, deadline)
        }
        // GSS_REQ
        Taken(<<80_877_104:32>>, rest) if gss_done == False -> {
          let assert True = is_ok(tcp_send(sock, <<"N":utf8>>))
          first(sock, deadline, True, rest)
        }
        // CANCEL_REQ:TLS の無い CancelRequest:鍵の照合と他の台への回しは session がする(dleam_ws の startup_packet)
        Taken(<<80_877_102:32, _:64>> as body, rest) ->
          serve(sock, Tcp(sock), <<head:bits, body:bits, rest:bits>>)
        // PROTO_3
        Taken(<<196_608:32, _:bits>>, _) ->
          refuse(
            sock,
            "28000",
            "dleam: SSL is required on this port (use sslmode=require)",
          )
        Taken(_, _) -> refuse(sock, "08P01", "invalid startup packet")
        _ -> {
          tcp_close(sock)
          Nil
        }
      }
  }
}

/// TLS の前の読み:N byte を Deadline まで。Taken(Bytes, Rest) | 閉じ | 時間切れ(止めの合図の後は猶予の締め切り)。
/// 1 回の受けごとに active once を掛け直す(受けた後の socket は passive に戻る。TLS の handshake・serve の前の形のまま)
fn take(sock: Socket, n: Int, deadline: Int, buf: BitArray) -> Take {
  let size = bit_array.byte_size(buf)
  case size >= n {
    True -> {
      let assert Ok(b) = bit_array.slice(buf, 0, n)
      let assert Ok(rest) = bit_array.slice(buf, n, size - n)
      Taken(b, rest)
    }
    False ->
      case set_active_once(sock) {
        True ->
          case recv_once(sock, left(deadline)) {
            Data(more) -> take(sock, n, deadline, bit_array.append(buf, more))
            Closed -> TakeClosed
            Stop -> {
              stopped()
              take(sock, n, deadline, buf)
            }
            Timeout -> TakeTimeout
          }
        False -> TakeClosed
      }
  }
}

/// 止めの合図を受けた:締め切りを猶予の先までに縮める(left/1 が読む)
fn stopped() -> Nil {
  case stop_deadline() {
    Error(_) -> {
      pd_put(a(stop_deadline_key), now_ms() + stop_grace_ms)
      Nil
    }
    Ok(_) -> Nil
  }
}

fn stop_deadline() -> Result(Int, Nil) {
  case decode.run(pd_get(a(stop_deadline_key)), decode.int) {
    Ok(i) -> Ok(i)
    Error(_) -> Error(Nil)
  }
}

fn unrecv(sock: Socket, rest: BitArray) -> Bool {
  case rest {
    <<>> -> True
    _ -> is_ok(tcp_unrecv(sock, rest))
  }
}

fn tls(sock: Socket, how: How, deadline: Int) -> Nil {
  case ssl_handshake_with(sock, pt_get(a("dleam_pgwire_tls")), left(deadline)) {
    Ok(s) ->
      // direct は ALPN `postgresql` が要る(PG 17 の server と同じ。他の protocol の TLS を PG と取り違えない)
      case how, ssl_negotiated_protocol(s) {
        Direct, Ok("postgresql") -> serve(s, Ssl(s), <<>>)
        Direct, _ -> {
          ssl_close(s)
          Nil
        }
        Request, _ -> serve(s, Ssl(s), <<>>)
      }
    Error(_) -> tcp_close_quiet(sock)
  }
}

fn serve(sock: Socket, transport: Transport, initial: BitArray) -> Nil {
  // TLS を張り終えた(か TLS の無い CancelRequest)。ここから先は session の認証の前の数(ws_preauth_sessions)
  ws_reg_release(a("pretls"))
  let ip = case transport {
    Ssl(_) -> ssl_peername(sock)
    Tcp(_) -> inet_peername(sock)
  }
  let client_ip = case ip {
    Ok(#(addr, _)) -> list_to_binary(ntoa(addr))
    _ -> <<>>
  }
  ws_serve_tcp(transport, client_ip, initial)
  Nil
}

/// TLS の前の断り(client は平文の ErrorResponse を読む)
fn refuse(sock: Socket, code: String, message: String) -> Nil {
  tcp_send_quiet(sock, ws_error_response("FATAL", code, message))
  tcp_close(sock)
  Nil
}

fn left(deadline0: Int) -> Int {
  let deadline = case stop_deadline() {
    Error(_) -> deadline0
    Ok(stop) -> int_min(deadline0, stop)
  }
  int_max(0, deadline - now_ms())
}

fn int_min(x: Int, y: Int) -> Int {
  case x < y {
    True -> x
    False -> y
  }
}

fn int_max(x: Int, y: Int) -> Int {
  case x > y {
    True -> x
    False -> y
  }
}

fn now_ms() -> Int {
  monotonic_time(a("millisecond"))
}
