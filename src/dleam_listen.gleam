//// LISTEN の聞き役と配り(契約 2026-12-01_09 の設計 5 節の A 案、便 C3)。
//// 
//// TCP・/v2 の session は核の接続を取引の間だけ借りる(便 C1)ので、借りた接続に LISTEN を残せない。代わりに:
//// 
//// - **聞き役:**テナント(database)ごとのプロセス 1 つ。テナントで誰かが聞いている間だけ、生の核の接続を 1 本、池の外で持つ
////   (application_name = dleam-listen)。数えは台の予算 N(dleam_pool_count)に入れ、{Db, app} の 2 本と 3 本目の枠の外に置く。
////   接続は最初に聞いた session が自分の鍵で開いて渡す(鍵は session のプロセスの外へ出さない。鷹野の決め 12-01 の 1)
//// - **集まり:**session の channel の集まりは往復の尾の 5 列目(pg_listening_channels())で置き直す(tail/1)。替わった時だけ
////   聞き役へ同期で知らせ、聞き役は channel ごとの参照の数が 0 → 1 で LISTEN、1 → 0 で UNLISTEN を流し、その Z を受けてから答える
////   (client が LISTEN の答えを受けた時には聞き役が聞いている)。session が落ちれば聞き役は monitor で外す
//// - **下塗り:**聞いている session が新しく借りた接続には、往復の頭で今の集まりを LISTEN し直す(base_coat/1)。そうしないと
////   別の取引で打った UNLISTEN の後の尾が集まりの全部を映さない。借りた接続に届いた通知は dleam_ws が捨てる(配りは聞き役だけ)。
////   返す時の DISCARD ALL が UNLISTEN * も流す
//// - **配り:**聞き役は届いた NotificationResponse を、その channel を聞いている session へ順のまま送る。pid は、それを最後に
////   借りた session の前段の pid に書き替える(近似。note_lease/3 が借りるたびに覚える)
//// - **session の送り:**取引の外で往復が走っていない時はすぐ client へ。それ以外は session が溜め、往復の終わりで I に戻った時に
////   送る(素の PG と同じく、通知は取引の間に割り込まない)
//// - **読まない客:**session ごとの送れていない通知の byte(session が溜めた分 + WebSocket の未送の分)が
////   limits.notify_backlog_bytes を越えたまま ?STALL_MS(2 秒)の間 client へ書けた byte が進まなかった時(読んでいない)、
////   または上限の 8 倍を越えた時に、その session だけ FATAL 54000(limit_hit = notify_backlog)。他の session は止めない。
////   越えた瞬間や「2 秒後にまだ越えている」で切らないのは、通知の束(1 つの取引で上限より大きくありうる)を読んでいる客まで
////   切らないため(WebSocket の未送は読んでいる客でも続けて流れる間は上限を越える。台で 4MB の束を続けて見た)。聞き役は session の mailbox に在る分(送って session がまだ受けていない分)も数え、上限の 8 倍を越えたら送るのを
////   止めて切りの印を送る(TCP の口の session が client への送りで塞がっている間も前段のメモリを伸ばさない)
//// - **聞き役を失った時:**核が閉じた・切れた時は聞き役が終わり、聞いている session は monitor の DOWN で FATAL 57P01 で閉じる
////   (黙って通知を落とさない)
//// - **閉じる時機:**テナントの集まりが空になって 1 秒で聞き役の接続を閉じる。接続を持たないまま(開けなかった・渡す前に
////   session が落ちた)の聞き役も 1 秒で閉じる(柏木 C3 ゲート 2 の P1-6)
//// - **primary の判定の替わり(便 CX、柏木 C3 ゲート 2 の P1-1):**dleam_probe が判定を替えたら switched/0 で聞き役を全部
////   止める(古い primary への接続を持つ聞き役に、繋ぎ直した客が入らないように)。聞いている session は 57P01 で閉じる
//// - **生死の確かめ(同):**聞き役は ?PING_MS(10 秒)ごとに `SELECT 1` を流し、?PING_DEADLINE_MS(5 秒)の内に
////   ReadyForQuery が返らなければ聞き役を失ったとして止める(核の箱が RST 無しで落ちた時。TCP の keepalive でなく ping)
//// - **核の上限:**聞き役の接続は startup に `_dleam.hold=1` を付けて開く(核の session の上限を延ばす。鷹野の決め 12-01 22:4x)

import gleam/bit_array
import gleam/dict.{type Dict}
import gleam/dynamic.{type Dynamic}
import gleam/dynamic/decode as dec
import gleam/erlang/atom.{type Atom}
import gleam/erlang/process.{type Pid}
import gleam/int
import gleam/list
import gleam/option.{type Option, None, Some}
import gleam/result

// 定数(Erlang の -define)
// REG = dleam_listen(登録のプロセスの名)
// TAB = dleam_listen_reg:{Db, ListenerPid}
// PIDS = dleam_listen_pid:{{Db, CorePid}, FrontPid}(核の pid を最後に借りた session の前段の pid。聞き役の在るテナントだけ)
const tab = "dleam_listen_reg"

const pids = "dleam_listen_pid"

const empty_ms = 1000

const call_ms = 10_000

const default_limit = 1_048_576

/// 上限を越えたまま、これだけたったら読んでいないとみなす
const stall_ms = 2000

/// 越えた瞬間に切る線(前段のメモリの線。上限の倍数)
const hard = 8

/// 生死の確かめの間と締め切り
const ping_ms = 10_000

const ping_deadline_ms = 5000

// ---------------------------------------------------------------- 型と外の関数

type Socket

pub type Ref

type Atomics

/// session の map(dleam_ws の形。atom の key)と、その中の listen の map。他の module と渡し合うので Erlang の map のまま持つ
pub type Session =
  Dict(Atom, Dynamic)

type Map =
  Dict(Atom, Dynamic)

/// session へ送る知らせ({dleam_listen, M} の M)
pub type SessionMsg {
  Notify(String, BitArray)
  Stall(Ref)
  Overflow
  Lost
}

pub type Step {
  Loop(Session)
  Finish(Session)
}

type FatalMsg {
  Fatal(String, String)
}

pub type InitArg {
  Registry
  Listener(String)
}

type EtsOpt {
  NamedTable
  Public
  Set
  ReadConcurrency(Bool)
  WriteConcurrency(Bool)
}

type AtomicsOpt {
  Signed(Bool)
}

type SockOpt {
  Active(Bool)
}

/// 聞き役の中の状態(gen_server の state。他の module は見ない)
pub opaque type State {
  RegistryState
  ListenerState(Listen)
}

/// err:NoErr = 問いの外(key が無い)、Pending = 問いの間で誤りはまだ無い(undefined)、Failed = 最後の ErrorResponse の欄
type Err {
  NoErr
  Pending
  Failed(Dict(Int, String))
}

type Listen {
  Listen(
    db: String,
    sock: Option(Socket),
    be_pid: Int,
    buf: BitArray,
    subs: Dict(Pid, Sub),
    by_chan: Dict(String, Dict(Pid, Bool)),
    empty: Option(Ref),
    pending_z: Int,
    zs: Int,
    ping: Option(#(Ref, Int)),
    err: Err,
  )
}

type Sub {
  Sub(chans: List(String), front: Int, ctr: Atomics, over: Bool, mon: Ref)
}

type QueryResult {
  QOk(Listen)
  QError(Dict(Int, String), Listen)
  QLost(Listen)
}

@external(erlang, "gleam_stdlib", "identity")
fn coerce(a: a) -> b

@external(erlang, "erlang", "=:=")
fn eq(a: a, b: b) -> Bool

@external(erlang, "erlang", "is_tuple")
fn is_tuple(a: a) -> Bool

@external(erlang, "erlang", "tuple_size")
fn tuple_size(a: a) -> Int

@external(erlang, "erlang", "element")
fn element(i: Int, t: a) -> b

@external(erlang, "erlang", "make_ref")
fn make_ref() -> Ref

@external(erlang, "erlang", "send_after")
fn send_after(ms: Int, pid: Pid, message: a) -> Ref

@external(erlang, "erlang", "send")
fn send(pid: Pid, message: a) -> a

@external(erlang, "erlang", "monitor")
fn monitor(kind: Atom, pid: Pid) -> Ref

@external(erlang, "erlang", "demonitor")
fn demonitor(ref: Ref, opts: List(Atom)) -> Bool

@external(erlang, "erlang", "process_flag")
fn process_flag(flag: Atom, value: Bool) -> Bool

@external(erlang, "erlang", "--")
fn list_subtract(a: List(a), b: List(a)) -> List(a)

@external(erlang, "lists", "usort")
fn usort(l: List(a)) -> List(a)

@external(erlang, "binary", "replace")
fn binary_replace(
  subject: String,
  pattern: String,
  replacement: String,
  opts: List(Atom),
) -> String

@external(erlang, "binary", "split")
fn binary_split(subject: BitArray, pattern: BitArray) -> List(String)

@external(erlang, "maps", "get")
fn maps_get3(key: Atom, map: Dynamic, default: Int) -> Int

@external(erlang, "json", "decode")
fn json_decode(bin: BitArray) -> Dynamic

@external(erlang, "persistent_term", "get")
fn pt_get(key: Atom, default: a) -> a

@external(erlang, "logger", "warning")
fn log_warning(format: String, args: List(Dynamic)) -> Dynamic

@external(erlang, "ets", "new")
fn ets_new(name: Atom, opts: List(EtsOpt)) -> Atom

@external(erlang, "ets", "lookup")
fn ets_lookup(tab: Atom, key: a) -> List(b)

@external(erlang, "ets", "tab2list")
fn ets_tab2list(tab: Atom) -> List(#(String, Dynamic))

@external(erlang, "ets", "insert")
fn ets_insert(tab: Atom, object: a) -> Bool

@external(erlang, "ets", "member")
fn ets_member(tab: Atom, key: a) -> Bool

@external(erlang, "ets", "info")
fn ets_info(tab: Atom, item: Atom) -> Dynamic

@external(erlang, "ets", "match_delete")
fn ets_match_delete(tab: Atom, pattern: a) -> Bool

@external(erlang, "ets", "delete_object")
fn ets_delete_object(tab: Atom, object: a) -> Bool

@external(erlang, "atomics", "new")
fn atomics_new(n: Int, opts: List(AtomicsOpt)) -> Atomics

@external(erlang, "atomics", "sub")
fn atomics_sub(a: Atomics, i: Int, n: Int) -> Atom

@external(erlang, "atomics", "add")
fn atomics_add(a: Atomics, i: Int, n: Int) -> Atom

@external(erlang, "atomics", "add_get")
fn atomics_add_get(a: Atomics, i: Int, n: Int) -> Int

@external(erlang, "gen_server", "start")
fn gen_server_start(
  name: #(Atom, Atom),
  module: Atom,
  arg: InitArg,
  opts: List(Dynamic),
) -> Result(Pid, Dynamic)

@external(erlang, "gen_server", "start")
fn gen_server_start_anon(
  module: Atom,
  arg: InitArg,
  opts: List(Dynamic),
) -> Result(Pid, Dynamic)

@external(erlang, "gen_server", "cast")
fn gen_server_cast(pid: Pid, message: a) -> Atom

@external(erlang, "gen_tcp", "send")
fn tcp_send(sock: Socket, data: BitArray) -> Dynamic

@external(erlang, "gen_tcp", "close")
fn tcp_close(sock: Socket) -> Dynamic

@external(erlang, "gen_tcp", "recv")
fn tcp_recv(sock: Socket, length: Int, ms: Int) -> Result(BitArray, Dynamic)

@external(erlang, "gen_tcp", "controlling_process")
fn controlling_process(sock: Socket, pid: Pid) -> Dynamic

@external(erlang, "inet", "setopts")
fn inet_setopts(sock: Socket, opts: List(SockOpt)) -> Dynamic

@external(erlang, "dleam_ws", "open_backend")
fn ws_open_backend(
  db: String,
  role: Dynamic,
  cred: #(Atom, Dynamic),
  conf: Dynamic,
  repl: Atom,
) -> Dynamic

@external(erlang, "dleam_ws", "error_fields")
fn ws_error_fields(body: BitArray) -> Dict(Int, String)

@external(erlang, "dleam_ws", "out")
fn ws_out(st: Session, data: a) -> Session

@external(erlang, "dleam_ws", "fatal")
fn ws_fatal(st: Session, code: String, message: String) -> Session

@external(erlang, "dleam_ws", "limit_fatal")
fn ws_limit_fatal(
  st: Session,
  code: String,
  hit: String,
  message: String,
) -> Session

@external(erlang, "dleam_listen_ffi", "catch_call")
fn catch_call(pid: Pid, message: a, ms: Int) -> Dynamic

@external(erlang, "dleam_listen_ffi", "catch_lookup")
fn catch_lookup(tab: Atom, key: a) -> Dynamic

@external(erlang, "dleam_listen_ffi", "rescue")
fn rescue(f: fn() -> a) -> Result(a, Nil)

@external(erlang, "dleam_listen_ffi", "quietly")
fn quietly(f: fn() -> a) -> Nil

@external(erlang, "dleam_listen_ffi", "receive_notify")
fn receive_notify(chan: String) -> Result(BitArray, Nil)

@external(erlang, "dleam_listen_ffi", "receive_tcp")
fn receive_tcp(sock: Socket) -> Result(BitArray, Nil)

@external(erlang, "dleam_listen_ffi", "set_active_once")
fn set_active_once(sock: Socket) -> Bool

fn a(name: String) -> Atom {
  atom.create(name)
}

fn undefined() -> Atom {
  a("undefined")
}

fn tagged(d: a, tag: String, size: Int) -> Bool {
  is_tuple(d) && tuple_size(d) == size && eq(element(1, d), a(tag))
}

fn int_max(x: Int, y: Int) -> Int {
  case x > y {
    True -> x
    False -> y
  }
}

// ---------------------------------------------------------------- 登録(台に 1 つ)

pub fn start() -> Result(Pid, Dynamic) {
  gen_server_start(
    #(a("local"), a("dleam_listen")),
    a("dleam_listen"),
    Registry,
    [],
  )
}

/// primary の判定が替わった(dleam_probe):聞き役を全部止める。聞いている session は monitor の DOWN で 57P01
pub fn switched() -> Atom {
  list.each(ets_tab2list(a(tab)), fn(row) {
    let p: Dynamic = row.1
    let _ = case is_pid(p) {
      True -> gen_server_cast(coerce(p), a("switched"))
      False -> a("ok")
    }
    Nil
  })
  a("ok")
}

@external(erlang, "erlang", "is_pid")
fn is_pid(a: a) -> Bool

/// 今開いている聞き役の数(meter.conn_sample の listen)
pub fn count() -> Int {
  case dec.run(ets_info(a(tab), a("size")), dec.int) {
    Ok(n) -> n
    Error(_) -> 0
  }
}

/// 借りた核の pid を覚える(聞き役の在るテナントだけ。通知の pid の書き替え)
pub fn note_lease(db: String, core_pid: Int, front_pid: Int) -> Atom {
  quietly(fn() {
    case ets_member(a(tab), db) {
      True -> ets_insert(a(pids), #(#(db, core_pid), front_pid))
      False -> False
    }
  })
  a("ok")
}

/// Fresh = true:登録に聞いて引き直す(落ちた聞き役の行が残っていれば消して起こし直す)
fn listener_for(db: String, fresh: Bool) -> Result(Pid, Nil) {
  case fresh {
    False ->
      case
        dec.run(catch_lookup(a(tab), db), dec.list(dec.at([1], dec.dynamic)))
      {
        Ok([p]) -> Ok(coerce(p))
        _ -> listener_for(db, True)
      }
    True -> {
      let r = catch_call(registry_pid(), #(a("start"), db), call_ms)
      case tagged(r, "ok", 2) {
        True -> Ok(element(2, r))
        False -> Error(Nil)
      }
    }
  }
}

/// 登録のプロセス(名前 dleam_listen)。gen_server:call の宛先に名前を渡す
fn registry_pid() -> Pid {
  coerce(a("dleam_listen"))
}

// ---------------------------------------------------------------- session の側

fn sget(st: Session, name: String) -> Result(a, Nil) {
  case dict.get(st, a(name)) {
    Ok(d) -> Ok(coerce(d))
    Error(_) -> Error(Nil)
  }
}

fn sput(st: Session, name: String, v: a) -> Session {
  dict.insert(st, a(name), coerce(v))
}

fn sreq(st: Session, name: String) -> a {
  let assert Ok(v) = sget(st, name)
  v
}

fn int_or(st: Session, name: String, default: Int) -> Int {
  case sget(st, name) {
    Ok(v) -> v
    Error(_) -> default
  }
}

/// session の listen が map ならそれを返す
fn listen_map(st: Session) -> Result(Map, Nil) {
  case dict.get(st, a("listen")) {
    Ok(d) ->
      case dec.run(d, dec.dict(atom.decoder(), dec.dynamic)) {
        Ok(l) -> Ok(l)
        Error(_) -> Error(Nil)
      }
    Error(_) -> Error(Nil)
  }
}

fn lget(l: Map, name: String) -> a {
  let assert Ok(v) = dict.get(l, a(name))
  coerce(v)
}

fn lput(l: Map, name: String, v: a) -> Map {
  dict.insert(l, a(name), coerce(v))
}

fn lis(l: Map, name: String, v: a) -> Bool {
  case dict.get(l, a(name)) {
    Ok(d) -> eq(d, v)
    Error(_) -> False
  }
}

/// 尾の 5 列目(json の配列)を読む。{ok, 並べて重複を除いた channel の列} | error
pub fn decode(text: Dynamic) -> Dynamic {
  case dec.run(text, dec.bit_array) {
    Ok(bin) ->
      case rescue(fn() { json_decode(bin) }) {
        Ok(v) ->
          case dec.run(v, dec.list(dec.bit_array)) {
            Ok(l) -> coerce(Ok(usort(l)))
            Error(_) -> coerce(a("error"))
          }
        Error(_) -> coerce(a("error"))
      }
    Error(_) -> coerce(a("error"))
  }
}

fn chans(st: Session) -> List(String) {
  case listen_map(st) {
    Ok(l) ->
      case dict.get(l, a("chans")) {
        Ok(c) -> coerce(c)
        Error(_) -> []
      }
    Error(_) -> []
  }
}

/// 往復の頭の下塗り(聞いている session が新しく借りた接続にだけ)
pub fn base_coat(st: Session) -> BitArray {
  chans(st)
  |> list.map(fn(c) { "LISTEN " <> ident(c) <> ";" })
  |> list.fold("", fn(acc, s) { acc <> s })
  |> bit_array.from_string
}

fn ident(c: String) -> String {
  "\"" <> binary_replace(c, "\"", "\"\"", [a("global")]) <> "\""
}

pub fn quote_ident(c: String) -> List(Dynamic) {
  [
    coerce(34),
    coerce(binary_replace(c, "\"", "\"\"", [a("global")])),
    coerce(34),
  ]
}

/// 尾の答えの集まり(listen_seen)を置き直す。{ok, St} | {fatal, Code, Message}
pub fn tail(st0: Session) -> Dynamic {
  case dict.get(st0, a("listen_seen")) {
    Ok(new) -> {
      let new: List(String) = coerce(new)
      let st = dict.delete(st0, a("listen_seen"))
      let old = chans(st)
      case old == new {
        True -> coerce(Ok(st))
        False ->
          case set(old, new, st) {
            Ok(st1) -> coerce(Ok(st1))
            Error(f) -> coerce(f)
          }
      }
    }
    Error(_) -> coerce(Ok(st0))
  }
}

fn new_listen() -> Map {
  dict.from_list([
    #(a("chans"), coerce([])),
    #(a("ctr"), coerce(atomics_new(1, [Signed(True)]))),
    #(a("pid"), coerce(undefined())),
    #(a("mon"), coerce(undefined())),
    #(a("q"), coerce([])),
    #(a("qb"), coerce(0)),
    #(a("over"), coerce(False)),
    #(a("stall"), coerce(undefined())),
  ])
}

fn set(
  old: List(String),
  new: List(String),
  st: Session,
) -> Result(Session, FatalMsg) {
  let db: String = sreq(st, "database")
  let l0 = case listen_map(st) {
    Ok(l) -> l
    Error(_) -> new_listen()
  }
  case sync(db, new, lget(l0, "ctr"), st, 2) {
    Ok(pid) -> {
      // 聞いている間だけ聞き役を見張る(集まりが空になれば外す ── 空の 1 秒の後に聞き役が閉じても 57P01 にしない)
      let old_pid: Dynamic = lget(l0, "pid")
      let m0: Dynamic = lget(l0, "mon")
      case !eq(m0, undefined()) && !eq(old_pid, pid) {
        True ->
          // 聞いていた聞き役が替わった(柏木 C3 ゲート 2 の P1-2):前の聞き役は落ちている(聞いている間は空の時計で
          // 閉じない)。その DOWN が mailbox で往復の答えより後ろに並んでいても、間の通知は落ちているので黙って
          // 張り直さず 57P01 で閉じる(新しい聞き役の行は session の DOWN で外れる)
          Error(Fatal("57P01", lost_message()))
        False -> {
          let mon: Dynamic = case new {
            [] -> {
              case !eq(m0, undefined()) {
                True -> {
                  demonitor(coerce(m0), [a("flush")])
                  Nil
                }
                False -> Nil
              }
              coerce(undefined())
            }
            _ ->
              case !eq(m0, undefined()) {
                True -> m0
                False -> coerce(monitor(a("process"), pid))
              }
          }
          let l1 =
            l0
            |> lput("chans", new)
            |> lput("pid", pid)
            |> lput("mon", mon)
            |> purge(list_subtract(old, new))
          Ok(sput(st, "listen", l1))
        }
      }
    }
    Error(#(code, message)) -> Error(Fatal(code, message))
  }
}

fn sync(
  db: String,
  new: List(String),
  ctr: Atomics,
  st: Session,
  tries: Int,
) -> Result(Pid, #(String, String)) {
  case tries {
    0 ->
      Error(#(
        "57P03",
        "dleam: the notification listener of this tenant could not be started",
      ))
    _ -> {
      let front: Int = int_or(st, "my_pid", 0)
      case listener_for(db, tries < 2) {
        Ok(pid) -> {
          let r =
            catch_call(
              pid,
              #(a("set"), process.self(), front, new, ctr, undefined()),
              call_ms,
            )
          case eq(r, a("ok")), eq(r, a("need_conn")) {
            True, _ -> Ok(pid)
            _, True ->
              // 聞き役はまだ接続を持たない:この session の鍵で開いて渡す(鍵は session の外へ出さない)
              case open(st) {
                Ok(#(sock, be_pid)) -> {
                  let assert True = eq(controlling_process(sock, pid), a("ok"))
                  let r2 =
                    catch_call(
                      pid,
                      #(
                        a("set"),
                        process.self(),
                        front,
                        new,
                        ctr,
                        #(sock, be_pid),
                      ),
                      call_ms,
                    )
                  case eq(r2, a("ok")) {
                    True -> Ok(pid)
                    False ->
                      case tagged(r2, "error", 3) {
                        True -> Error(#(element(2, r2), element(3, r2)))
                        False -> {
                          quietly(fn() { tcp_close(sock) })
                          sync(db, new, ctr, st, tries - 1)
                        }
                      }
                  }
                }
                Error(e) -> Error(e)
              }
            _, _ ->
              case tagged(r, "error", 3) {
                True -> Error(#(element(2, r), element(3, r)))
                // 閉じかけた聞き役に当たった(空の 1 秒の後):登録から消えているので、もう 1 度引く
                False -> sync(db, new, ctr, st, tries - 1)
              }
          }
        }
        Error(_) -> sync(db, new, ctr, st, tries - 1)
      }
    }
  }
}

fn open(st: Session) -> Result(#(Socket, Int), #(String, String)) {
  let db: String = sreq(st, "database")
  let role: Dynamic = sreq(st, "role")
  let conf: Dynamic = sreq(st, "conf")
  let key: fn() -> Dynamic = sreq(st, "key")
  // `_dleam.hold=1`(dleam_hold:startup_extra(listen)):核の session の上限を延ばす
  let r = ws_open_backend(db, role, #(a("key"), key()), conf, a("listen"))
  case tagged(r, "ok", 6) {
    True -> Ok(#(element(2, r), element(3, r)))
    False ->
      case tagged(r, "error", 2) {
        True -> {
          let reason: Dynamic = element(2, r)
          case tagged(reason, "pg", 2) {
            True -> {
              let fields: Dict(Int, String) = element(2, reason)
              Error(#(
                result.unwrap(dict.get(fields, 67), "57P03"),
                result.unwrap(dict.get(fields, 77), "could not connect"),
              ))
            }
            False -> {
              log_warning(
                "dleam: listen: could not open the listener connection: ~p",
                [reason],
              )
              Error(#(
                "57P03",
                "dleam: the notification listener of this tenant could not be started",
              ))
            }
          }
        }
        False -> panic as "dleam_listen:open_backend returned an unexpected term"
      }
  }
}

/// UNLISTEN した channel の通知を、溜めた分と mailbox から捨てる(聞き役は外してから答えたので、それより前に送った分は
/// もう mailbox に在る)
fn purge(l: Map, removed: List(String)) -> Map {
  case removed {
    [] -> l
    _ -> {
      let q: List(#(String, BitArray)) = lget(l, "q")
      let qb: Int = lget(l, "qb")
      let ctr: Atomics = lget(l, "ctr")
      let #(keep, drop) =
        list.partition(q, fn(entry) { !list.contains(removed, entry.0) })
      list.each(removed, fn(c) { purge_chan(c, ctr) })
      l
      |> lput("q", keep)
      |> lput(
        "qb",
        qb - list.fold(drop, 0, fn(acc, e) { acc + bit_array.byte_size(e.1) }),
      )
    }
  }
}

fn purge_chan(c: String, ctr: Atomics) -> Nil {
  case receive_notify(c) {
    Ok(b) -> {
      atomics_sub(ctr, 1, bit_array.byte_size(b))
      purge_chan(c, ctr)
    }
    Error(_) -> Nil
  }
}

/// 聞き役からの知らせ。{loop, St} | {finish, St}
/// channel の絞りは聞き役の 1 か所(dispatch の by_chan)。UNLISTEN との行き違いは set/3 の purge が拾う
pub fn session_msg(msg: SessionMsg, st: Session) -> Step {
  case msg {
    Notify(chan, bin) ->
      case listen_map(st) {
        Ok(l) -> {
          let size = bit_array.byte_size(bin)
          case lis(l, "over", True) && dict.has_key(l, a("ctr")) {
            True -> {
              // 切ると決めた後(往復の終わりの flush/1 が送らずに切る):溜めずに捨てる(往復の間も前段のメモリを伸ばさない)
              atomics_sub(lget(l, "ctr"), 1, size)
              Loop(st)
            }
            False -> {
              // mailbox から出た(聞き役の数えから外す)
              atomics_sub(lget(l, "ctr"), 1, size)
              case deliverable(st) {
                True -> over_check(ws_out(st, bin))
                False -> {
                  let q: List(#(String, BitArray)) = lget(l, "q")
                  let qb: Int = lget(l, "qb")
                  over_check(sput(
                    st,
                    "listen",
                    l |> lput("q", [#(chan, bin), ..q]) |> lput("qb", qb + size),
                  ))
                }
              }
            }
          }
        }
        Error(_) -> Loop(st)
      }
    Stall(ref) ->
      case listen_map(st) {
        Ok(l) ->
          case
            dict.get(l, a("stall")),
            dict.has_key(l, a("qb")),
            sget(st, "conf")
          {
            Ok(stall), True, Ok(conf) ->
              case
                is_tuple(stall)
                && tuple_size(stall) == 2
                && eq(element(1, stall), ref)
              {
                True -> {
                  let was: Int = element(2, stall)
                  // 上限を越えてから ?STALL_MS:まだ越えていて、client へ書けた byte が進んでいなければ読んでいない
                  let now = written(st)
                  let qb: Int = lget(l, "qb")
                  case qb + int_or(st, "unacked", 0) > limit(conf) {
                    True ->
                      case now == was {
                        True ->
                          cut_or_mark(sput(
                            st,
                            "listen",
                            l
                              |> lput("stall", undefined())
                              |> lput("over", True),
                          ))
                        False ->
                          Loop(sput(
                            st,
                            "listen",
                            lput(l, "stall", arm_stall(now)),
                          ))
                      }
                    False ->
                      Loop(sput(st, "listen", lput(l, "stall", undefined())))
                  }
                }
                False -> Loop(st)
              }
            _, _, _ -> Loop(st)
          }
        Error(_) -> Loop(st)
      }
    Overflow ->
      case dict.get(st, a("listen")) {
        Ok(l) ->
          cut_or_mark(sput(
            st,
            "listen",
            dict.insert(coerce(l), a("over"), coerce(True)),
          ))
        Error(_) -> Loop(st)
      }
    Lost -> Finish(ws_fatal(st, "57P01", lost_message()))
    // 元の `session_msg(_, St) -> {loop, St}`:知らない形は捨てて続ける(dleam_ws は届いた {dleam_listen, M} の M をそのまま渡す)
    _ -> Loop(st)
  }
}

fn lost_message() -> String {
  "dleam: the notification listener of this tenant was lost; reconnect and LISTEN again"
}

/// 取引の外で往復が走っていない時だけ client へ送る
fn deliverable(st: Session) -> Bool {
  let get = fn(name) { result.unwrap(dict.get(st, a(name)), coerce(Nil)) }
  eq(get("phase"), a("ready"))
  && eq(get("rt"), undefined())
  && eq(get("tx"), 73)
}

fn over_check(st: Session) -> Step {
  let assert Ok(l) = listen_map(st)
  let qb: Int = lget(l, "qb")
  let conf: Dynamic = sreq(st, "conf")
  let pending = qb + int_or(st, "unacked", 0)
  let lim = limit(conf)
  case pending > hard * lim {
    True -> cut_or_mark(sput(st, "listen", lput(l, "over", True)))
    False ->
      case pending > lim && lis(l, "stall", undefined()) {
        True ->
          Loop(sput(st, "listen", lput(l, "stall", arm_stall(written(st)))))
        False -> Loop(st)
      }
  }
}

fn arm_stall(written: Int) -> #(Ref, Int) {
  let ref = make_ref()
  send_after(stall_ms, process.self(), #(a("dleam_listen"), Stall(ref)))
  #(ref, written)
}

/// client へ書けた byte の累計(前段が渡した byte から WebSocket の未送を引く)
fn written(st: Session) -> Int {
  int_or(st, "bytes_out", 0) - int_or(st, "unacked", 0)
}

/// 往復が走っている間は切らない(commit の答えを留めている。往復の終わりの flush/1 で切る)。印の後に届いた通知は
/// session_msg/2 が溜めずに捨てるので、その間も溜まりは伸びない
fn cut_or_mark(st: Session) -> Step {
  case dict.get(st, a("rt")) {
    Ok(rt) ->
      case eq(rt, undefined()) {
        True -> Finish(cut(st))
        False -> Loop(st)
      }
    Error(_) -> Loop(st)
  }
}

fn cut(st: Session) -> Session {
  let conf: Dynamic = sreq(st, "conf")
  ws_limit_fatal(
    st,
    "54000",
    "notify_backlog",
    "dleam: the client is not reading notifications (backlog over "
      <> int.to_string(limit(conf))
      <> " bytes)",
  )
}

fn limit(conf: Dynamic) -> Int {
  maps_get3(a("notify_backlog_bytes"), conf, default_limit)
}

/// 往復の終わり(dleam_ws:deliver)の後:I に戻ったら溜めた通知を順に送る。読まない客の印が付いていればここで切る。
/// {loop, St} | {finish, St}
pub fn flush(st: Session) -> Step {
  case listen_map(st) {
    Ok(l) ->
      case lis(l, "over", True) {
        True -> Finish(cut(st))
        False -> {
          let q: List(#(String, BitArray)) = result.unwrap(sget_dyn(l, "q"), [])
          case q, dict.get(st, a("tx")) {
            [_, ..], Ok(tx) ->
              case eq(tx, 73) {
                True ->
                  over_check(ws_out(
                    sput(st, "listen", l |> lput("q", []) |> lput("qb", 0)),
                    list.map(list.reverse(q), fn(e) { e.1 }),
                  ))
                False -> Loop(st)
              }
            _, _ -> Loop(st)
          }
        }
      }
    Error(_) -> Loop(st)
  }
}

fn sget_dyn(l: Map, name: String) -> Result(a, Nil) {
  case dict.get(l, a(name)) {
    Ok(d) -> Ok(coerce(d))
    Error(_) -> Error(Nil)
  }
}

// ---------------------------------------------------------------- gen_server

fn reply(r: a, st: State) -> Dynamic {
  coerce(#(a("reply"), r, st))
}

fn noreply(st: State) -> Dynamic {
  coerce(#(a("noreply"), st))
}

fn stop_lost_reply(r: a, st: State) -> Dynamic {
  coerce(#(a("stop"), #(a("shutdown"), a("lost")), r, st))
}

fn stop_lost(st: State) -> Dynamic {
  coerce(#(a("stop"), #(a("shutdown"), a("lost")), st))
}

pub fn init(arg: InitArg) -> Result(State, Nil) {
  case arg {
    Registry -> {
      ets_new(a(tab), [NamedTable, Public, Set, ReadConcurrency(True)])
      ets_new(a(pids), [NamedTable, Public, Set, WriteConcurrency(True)])
      Ok(RegistryState)
    }
    Listener(db) -> {
      process_flag(a("trap_exit"), True)
      Ok(
        ListenerState(Listen(
          db: db,
          sock: None,
          be_pid: 0,
          buf: <<>>,
          subs: dict.new(),
          by_chan: dict.new(),
          empty: None,
          pending_z: 0,
          zs: 0,
          ping: None,
          err: NoErr,
        )),
      )
    }
  }
}

pub fn handle_call(msg: Dynamic, _from: Dynamic, st: State) -> Dynamic {
  case st {
    RegistryState ->
      case tagged(msg, "start", 2) {
        True -> {
          let db: String = element(2, msg)
          let rows: List(#(String, Pid)) = ets_lookup(a(tab), db)
          case list.filter(rows, fn(row) { process.is_alive(row.1) }) {
            [#(_, pid)] -> reply(Ok(pid), st)
            [] -> {
              let assert Ok(pid) =
                gen_server_start_anon(a("dleam_listen"), Listener(db), [])
              monitor(a("process"), pid)
              ets_insert(a(tab), #(db, pid))
              reply(Ok(pid), st)
            }
            _ -> panic as "dleam_listen: several listeners in one row"
          }
        }
        False -> unexpected(st)
      }
    ListenerState(l) ->
      case tagged(msg, "set", 6) {
        True -> {
          let session: Pid = element(2, msg)
          let front: Int = element(3, msg)
          let new: List(String) = element(4, msg)
          let ctr: Atomics = element(5, msg)
          let conn: Dynamic = element(6, msg)
          case eq(conn, undefined()) && option.is_none(l.sock) {
            True ->
              // 接続を持たない間は空の時計を掛けておく(開けなかった・渡す前に session が落ちた時に、接続の無い聞き役を残さない。
              // 柏木 C3 ゲート 2 の P1-6)。接続付きの set で集まりが空でなくなれば外れる
              reply(a("need_conn"), ListenerState(arm_empty(l)))
            False -> set_call(l, session, front, new, ctr, conn)
          }
        }
        False -> unexpected(st)
      }
  }
}

fn unexpected(st: State) -> Dynamic {
  reply(#(a("error"), "XX000", "unexpected"), st)
}

fn set_call(
  l0: Listen,
  session: Pid,
  front: Int,
  new: List(String),
  ctr: Atomics,
  conn: Dynamic,
) -> Dynamic {
  let l1 = adopt(conn, l0)
  let #(add, drop, l2) = subscribe(session, front, new, ctr, l1)
  let q =
    list.fold(
      [
        case !eq(conn, undefined()) {
          True -> ["SET application_name = 'dleam-listen';"]
          False -> []
        },
        list.map(add, fn(c) { "LISTEN " <> ident(c) <> ";" }),
        list.map(drop, fn(c) { "UNLISTEN " <> ident(c) <> ";" }),
      ],
      "",
      fn(acc, part) { acc <> list.fold(part, "", fn(x, y) { x <> y }) },
    )
  case q {
    "" -> reply(a("ok"), ListenerState(arm_empty(l2)))
    _ ->
      case query(q, l2) {
        QOk(l3) -> reply(a("ok"), ListenerState(arm_empty(l3)))
        QError(fields, l3) ->
          // LISTEN が通らなかった(channel の名は pg_listening_channels() から来るので起きない見込み)
          reply(
            #(
              a("error"),
              result.unwrap(dict.get(fields, 67), "XX000"),
              result.unwrap(dict.get(fields, 77), "LISTEN failed"),
            ),
            ListenerState(l3),
          )
        QLost(l3) ->
          stop_lost_reply(
            #(a("error"), "57P01", lost_message()),
            ListenerState(l3),
          )
      }
  }
}

pub fn handle_cast(msg: Dynamic, st: State) -> Dynamic {
  case st, eq(msg, a("switched")) {
    // trap_exit なので exit 信号でなく cast で止める
    ListenerState(_), True -> stop_lost(st)
    _, _ -> noreply(st)
  }
}

pub fn handle_info(msg: Dynamic, st: State) -> Dynamic {
  case st {
    RegistryState ->
      case tagged(msg, "DOWN", 5) {
        True -> {
          ets_match_delete(a(tab), #(a("_"), element(4, msg)))
          noreply(st)
        }
        False -> noreply(st)
      }
    ListenerState(l) -> listener_info(msg, l)
  }
}

fn listener_info(msg: Dynamic, l: Listen) -> Dynamic {
  let st = ListenerState(l)
  let sock_is = fn(i) {
    case l.sock {
      Some(s) -> eq(element(i, msg), s)
      None -> False
    }
  }
  case True {
    _ ->
      case tagged(msg, "tcp", 3) && sock_is(2) {
        True -> {
          let data: BitArray = element(3, msg)
          case messages(Listen(..l, buf: bit_array.append(l.buf, data))) {
            Ok(l1) -> {
              let assert Some(sock) = l1.sock
              inet_setopts_once(sock)
              noreply(ListenerState(l1))
            }
            Error(l1) -> stop_lost(ListenerState(l1))
          }
        }
        False ->
          // sock は残す:terminate/2 が台の予算の 1 本を戻す(sock を外すと、FATAL 無しで切れた時に数えが戻らない)
          case tagged(msg, "tcp_closed", 2) && sock_is(2) {
            True -> stop_lost(st)
            False ->
              case tagged(msg, "tcp_error", 3) && sock_is(2) {
                True -> stop_lost(st)
                False ->
                  case tagged(msg, "DOWN", 5) {
                    True -> {
                      let pid: Pid = element(4, msg)
                      case dict.has_key(l.subs, pid) {
                        True -> {
                          let #(_, drop, l1) =
                            subscribe(pid, 0, [], coerce(undefined()), l)
                          let l2 = case drop {
                            [] -> l1
                            _ ->
                              send_async(
                                list.fold(drop, "", fn(acc, c) {
                                  acc <> "UNLISTEN " <> ident(c) <> ";"
                                }),
                                l1,
                              )
                          }
                          noreply(ListenerState(arm_empty(l2)))
                        }
                        False -> noreply(st)
                      }
                    }
                    False -> other_info(msg, l)
                  }
              }
          }
      }
  }
}

fn inet_setopts_once(sock: Socket) -> Nil {
  set_active_once(sock)
  Nil
}

fn other_info(msg: Dynamic, l: Listen) -> Dynamic {
  let st = ListenerState(l)
  case tagged(msg, "empty", 2) {
    True ->
      case l.empty, dict.size(l.subs) == 0 {
        Some(ref), True ->
          case eq(element(2, msg), ref) {
            True -> coerce(#(a("stop"), a("normal"), st))
            False -> noreply(st)
          }
        _, _ -> noreply(st)
      }
    False ->
      case eq(msg, a("ping")) {
        True ->
          case l.sock, l.ping {
            Some(_), None -> {
              // 生死の確かめ:SELECT 1 を流し、その Z が返るまでの締め切りを掛ける(Z は順に返るので、今までに受けた Z の数 + まだ
              // 返っていない Z の数に届けば答えた)
              let l1 = send_async("SELECT 1", l)
              let ref = make_ref()
              send_after(ping_deadline_ms, process.self(), #(
                a("ping_deadline"),
                ref,
              ))
              noreply(ListenerState(
                Listen(..l1, ping: Some(#(ref, l1.zs + l1.pending_z))),
              ))
            }
            // 前の確かめがまだ答えを待っている(締め切りの方が次を掛ける)
            _, _ -> noreply(st)
          }
        False ->
          case tagged(msg, "ping_deadline", 2), l.ping {
            True, Some(#(ref, want)) ->
              case eq(element(2, msg), ref) {
                True ->
                  case l.zs < want {
                    True -> {
                      log_warning(
                        "dleam: listen: the listener of ~s did not answer SELECT 1 in ~b ms; closing it",
                        [coerce(l.db), coerce(ping_deadline_ms)],
                      )
                      stop_lost(st)
                    }
                    False ->
                      noreply(ListenerState(arm_ping(Listen(..l, ping: None))))
                  }
                False -> noreply(st)
              }
            _, _ -> noreply(st)
          }
      }
  }
}

pub fn terminate(_reason: Dynamic, st: State) -> Atom {
  case st {
    ListenerState(l) -> {
      quietly(fn() { ets_delete_object(a(tab), #(l.db, process.self())) })
      quietly(fn() { ets_match_delete(a(pids), #(#(l.db, a("_")), a("_"))) })
      case l.sock {
        None -> Nil
        Some(sock) -> {
          quietly(fn() { tcp_send(sock, <<88, 4:32>>) })
          quietly(fn() { tcp_close(sock) })
          budget(-1)
        }
      }
      a("ok")
    }
    RegistryState -> a("ok")
  }
}

// ---------------------------------------------------------------- 聞き役の中

fn adopt(conn: Dynamic, l: Listen) -> Listen {
  case eq(conn, undefined()) {
    True -> l
    False -> {
      let sock: Socket = element(1, conn)
      let be_pid: Int = element(2, conn)
      case l.sock {
        Some(_) -> {
          // 並んだ 2 つの session が同時に開いた:後の 1 本は閉じる
          quietly(fn() { tcp_send(sock, <<88, 4:32>>) })
          quietly(fn() { tcp_close(sock) })
          l
        }
        None -> {
          budget(1)
          arm_ping(Listen(..l, sock: Some(sock), be_pid: be_pid))
        }
      }
    }
  }
}

fn arm_ping(l: Listen) -> Listen {
  send_after(ping_ms, process.self(), a("ping"))
  l
}

/// 台の予算 N の数え(dleam_pool の池の接続と同じ atomics。聞き役は池の外だが数えには入れる。設計 5 節)
fn budget(n: Int) -> Nil {
  let c: Dynamic = pt_get(a("dleam_pool_count"), coerce(undefined()))
  case eq(c, undefined()) {
    True -> Nil
    False -> {
      atomics_add(coerce(c), 1, n)
      Nil
    }
  }
}

/// Session の集まりを New に置き直す。{0 → 1 になった channel, 1 → 0 になった channel, St}
fn subscribe(
  session: Pid,
  front: Int,
  new: List(String),
  ctr: Atomics,
  l: Listen,
) -> #(List(String), List(String), Listen) {
  let old = case dict.get(l.subs, session) {
    Ok(s) -> s.chans
    Error(_) -> []
  }
  let gone = list_subtract(old, new)
  let came = list_subtract(new, old)
  let by1 =
    list.fold(gone, l.by_chan, fn(b, c) {
      let m = dict.delete(result.unwrap(dict.get(b, c), dict.new()), session)
      case dict.size(m) == 0 {
        True -> dict.delete(b, c)
        False -> dict.insert(b, c, m)
      }
    })
  let by2 =
    list.fold(came, by1, fn(b, c) {
      dict.insert(
        b,
        c,
        dict.insert(result.unwrap(dict.get(b, c), dict.new()), session, True),
      )
    })
  let drop = list.filter(gone, fn(c) { !dict.has_key(by2, c) })
  let add = list.filter(came, fn(c) { !dict.has_key(by1, c) })
  let subs1 = case new, dict.get(l.subs, session) {
    [], Ok(s) -> {
      demonitor(s.mon, [a("flush")])
      dict.delete(l.subs, session)
    }
    [], Error(_) -> l.subs
    _, Ok(s) -> dict.insert(l.subs, session, Sub(..s, chans: new, front: front))
    _, Error(_) ->
      dict.insert(
        l.subs,
        session,
        Sub(
          chans: new,
          front: front,
          ctr: ctr,
          over: False,
          mon: monitor(a("process"), session),
        ),
      )
  }
  #(add, drop, Listen(..l, subs: subs1, by_chan: by2))
}

/// 集まりが空になったら 1 秒の時計を掛ける。空でなくなったら外す
fn arm_empty(l: Listen) -> Listen {
  case dict.size(l.subs) == 0 {
    True ->
      case l.empty {
        None -> {
          let ref = make_ref()
          send_after(empty_ms, process.self(), #(a("empty"), ref))
          Listen(..l, empty: Some(ref))
        }
        Some(_) -> l
      }
    False -> Listen(..l, empty: None)
  }
}

fn send_async(q: String, l: Listen) -> Listen {
  let assert Some(sock) = l.sock
  tcp_send(sock, query_packet(q))
  Listen(..l, pending_z: l.pending_z + 1)
}

fn query_packet(q: String) -> BitArray {
  let bin = bit_array.from_string(q)
  <<"Q":utf8, { bit_array.byte_size(bin) + 5 }:32, bin:bits, 0>>
}

/// 同期の問い(LISTEN・UNLISTEN)。その間に届いた通知も順に配る。QOk | QError(欄) | QLost
fn query(q: String, l0: Listen) -> QueryResult {
  let assert Some(sock) = l0.sock
  inet_setopts(sock, [Active(False)])
  let l = drain_mailbox(l0, sock)
  case is_ok_d(tcp_send(sock, query_packet(q))) {
    True -> {
      let want = l.pending_z + 1
      let r = wait_z(Listen(..l, pending_z: want, err: Pending), sock)
      set_active_once(sock)
      r
    }
    False -> QLost(l)
  }
}

fn is_ok_d(d: Dynamic) -> Bool {
  eq(d, a("ok"))
}

fn drain_mailbox(l: Listen, sock: Socket) -> Listen {
  case receive_tcp(sock) {
    Ok(data) ->
      drain_mailbox(Listen(..l, buf: bit_array.append(l.buf, data)), sock)
    Error(_) -> l
  }
}

fn wait_z(l: Listen, sock: Socket) -> QueryResult {
  case l.pending_z, l.err {
    0, Pending -> QOk(Listen(..l, err: NoErr))
    0, Failed(fields) -> QError(fields, Listen(..l, err: NoErr))
    _, _ ->
      case messages(l) {
        Error(l1) -> QLost(l1)
        Ok(l1) ->
          case l1.pending_z {
            0 -> wait_z(l1, sock)
            _ ->
              case tcp_recv(sock, 0, call_ms) {
                Ok(data) ->
                  wait_z(
                    Listen(..l1, buf: bit_array.append(l1.buf, data)),
                    sock,
                  )
                Error(_) -> QLost(l1)
              }
          }
      }
  }
}

/// 届いた byte を message に切って扱う。Ok(状態) | Error(聞き役を失った状態)
fn messages(l: Listen) -> Result(Listen, Listen) {
  case l.buf {
    <<t, len:32, rest:bytes>> -> {
      case bit_array.byte_size(rest) >= len - 4 {
        True -> {
          let assert Ok(body) = bit_array.slice(rest, 0, len - 4)
          let assert Ok(rest2) =
            bit_array.slice(
              rest,
              len - 4,
              bit_array.byte_size(rest) - { len - 4 },
            )
          case message(t, body, Listen(..l, buf: rest2)) {
            Ok(l1) -> messages(l1)
            Error(l1) -> Error(l1)
          }
        }
        False -> Ok(l)
      }
    }
    _ -> Ok(l)
  }
}

fn message(t: Int, body: BitArray, l: Listen) -> Result(Listen, Listen) {
  case t {
    // $A
    65 -> Ok(dispatch(body, l))
    // $Z
    90 -> Ok(Listen(..l, pending_z: int_max(0, l.pending_z - 1), zs: l.zs + 1))
    // $E
    69 -> {
      let fields = ws_error_fields(body)
      let severity = case dict.get(fields, 86) {
        Ok(s) -> s
        Error(_) -> result.unwrap(dict.get(fields, 83), "")
      }
      case severity == "FATAL" || severity == "PANIC" {
        True -> Error(l)
        False ->
          Ok(case l.err {
            NoErr -> l
            _ -> Listen(..l, err: Failed(fields))
          })
      }
    }
    _ -> Ok(l)
  }
}

/// 届いた通知を、その channel を聞いている session へ送る
fn dispatch(body: BitArray, l: Listen) -> Listen {
  case body {
    <<core_pid:32, rest:bytes>> -> {
      let assert [chan, ..] = binary_split(rest, <<0>>)
      let front = case
        dec.run(
          catch_lookup(a(pids), #(l.db, core_pid)),
          dec.list(dec.at([1], dec.int)),
        )
      {
        Ok([f]) if f > 0 -> f
        _ -> core_pid
      }
      let bin = notification(front, rest, bit_array.byte_size(rest))
      let size = bit_array.byte_size(bin)
      // session の mailbox に在る分の線(上限の 8 倍。頭の注記)
      let lim = hard * limit(pt_get(a("dleam_ws_conf"), coerce(dict.new())))
      let targets =
        dict.keys(result.unwrap(dict.get(l.by_chan, chan), dict.new()))
      let subs1 =
        list.fold(targets, l.subs, fn(acc, pid) {
          case dict.get(acc, pid) {
            Ok(Sub(over: False, ctr: ctr, ..) as s) ->
              case atomics_add_get(ctr, 1, size) > lim {
                True -> {
                  atomics_sub(ctr, 1, size)
                  send(pid, #(a("dleam_listen"), Overflow))
                  dict.insert(acc, pid, Sub(..s, over: True))
                }
                False -> {
                  send(pid, #(a("dleam_listen"), Notify(chan, bin)))
                  acc
                }
              }
            _ -> acc
          }
        })
      Listen(..l, subs: subs1)
    }
    _ -> l
  }
}

pub fn notification(pid: Int, rest: BitArray, n: Int) -> BitArray {
  <<65, { n + 8 }:32, pid:32, rest:bits>>
}
