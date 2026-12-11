//// 計量の記録(設計 v2「記録」):要求ごとに 1 行(meter.request)と文ごとに 1 行(meter.statement)を、primary の
//// database `dleam_meter` に書く。
////
//// 要求の応答は記録の書き込みを待たない。
//// - handler(mist の接続のプロセス)は要求の終わりに、生の値の map を 1 つ cast するだけ(SQL は組まない)
//// - 書き手(この gen_server)がメモリに溜め、`flush_ms`(仮 1 秒)か `flush_rows` 件ごとに、1 回の simple query で
////   まとめて INSERT する。DB に触るのは worker プロセス(接続を持ち続ける)で、書き手は止まらない
//// - 書き込みの宛先は dleam_probe の判定が指す primary の台。primary が決まらない・書けない間はメモリに溜める。
////   上限(`max_buffer_rows`)を超えた分は捨て、捨てた件数を meter.gap に書く(書けるようになった最初の書き込みで)
//// - INSERT は ON CONFLICT で重ねない。書いた返事が来なかった batch を送り直しても重ならない
//// - 他の台へ回した要求は id 1 つに 1 行。回した側(client に返した側)は client_* の列、回された側(実行した側)は
////   実行の列だけを書き足す(ON CONFLICT (request_id) DO UPDATE)。どちらが先に届いても、片方が片方を消さない
//// - Postgres が行の値を受けない(SQLSTATE 22・23 系)batch は、割って書き直し、受けない行だけを捨てて
////   meter.gap(reason = data_error <SQLSTATE>)に数える。接続の失敗(溜め直す)とは分ける
//// - 前段の終了(SIGTERM、dleam_signal)では溜めた記録を flush し、間に合わない分は件数を spool_path のファイルへ
////   残す(次に起きた前段が meter.gap の reason = shutdown に書く)
//// - 認証が通る前に断った要求(database が決まらない)は、1 周期に `unauth_cap` 件までしか溜めない
////   (誤った password の連打で記録が際限なく増えない)。超えた分は meter.gap の reason = unauthenticated_cap
////
//// 書き込みは synchronous_commit = local(同期の受け手を待たない)。受け手が止まっても記録は途切れず、
//// 止まった書き込みの backend が溜まらない。引き換えに、primary が受け手に届ける前に落ちると直近の flush 1 回分を失う。
////
//// 記録の書き込みの CPU:worker の接続は application_name = 'dleam-meter'(台の採取が backend を分ける)。
//// BEAM の中の書き手の分は、10 秒ごとに BEAM 全体の CPU を reductions の比で割った近似を meter.cpu_sample
//// (scope = beam、cpu_us_approx_by_reductions)に書く。
////
//// 書きの締め切り(便 C6、設計 D1 v1 の 5.3):`write_timeout_ms`(既定 5 秒)で返らない書きは、worker を kill せずに
//// その backend へ CancelRequest を送り(epgsql:cancel)、最大 5 秒その書きの返事を待つ。返事(57014)が来れば接続はそのまま
//// 次の書きに使う。来なければ worker と接続を kill し、接続のプロセスが終わるまで次の接続を開かない。kill だけだと核の
//// backend は INSERT を続け、次の書きの INSERT … ON CONFLICT が同じ request_id で前の取引を待ち、書き手の backend が
//// role の CONNECTION LIMIT 8 まで積もった。書き手の backend は CancelRequest が効く限り 1 本まで(返事が無く kill した時は、
//// kill した接続の backend が文を終えるまで、その分だけ増えうる。接続のプロセスは kill ですぐ終わるので、その終わりの待ちは
//// backend の終わりを待たない)。
//// 溜め直した分は古い順に `flush_rows` 件ずつ送る(1 回の INSERT の大きさに上限。溜め直した 5,000 行を 1 文で送ると
//// それ自体が締め切りを越えて、また溜め直す)。書きが締め切りを越えた(57014・kill)後は、その束の要求の行の半分(下限 1)まで
//// 下げて送り、書けるたびに 2 倍に戻す(batch_cap、便 Q3)。書き手と DU の読みの接続は startup に `_dleam.hold=1`(核が 120 秒で切らない)。
////
//// 台の WAL(便 dleam-guard r3):書き込みの見張り(dleam_guard)が 10 秒ごとに渡す、台が出した WAL と、そのうち誰にも
//// 配らなかった分を meter.wal_sample に書く。CPU の行と同じ列(cpus)に溜め、table = wal_sample の印で分ける。
////
//// 要求ごとの atomics の slot は dleam_ctx.hrl の -define を const に写した(下)。

import gleam/bit_array
import gleam/dict.{type Dict}
import gleam/dynamic.{type Dynamic}
import gleam/dynamic/decode
import gleam/erlang/atom.{type Atom}
import gleam/erlang/charlist.{type Charlist}
import gleam/erlang/process.{type Pid}
import gleam/float
import gleam/int
import gleam/list
import gleam/option.{type Option, None, Some}
import gleam/result
import gleam/string

// ---------------------------------------------------------------- dleam_ctx.hrl の slot

const s_phase = 1

const s_authed = 2

const s_queue_us = 3

const s_connect_us = 4

const s_exec_us = 5

const s_rows = 6

const s_bytes = 7

const s_stmts_done = 8

const s_new_conn = 9

const s_pid = 10

const s_cpu_before = 11

const s_cpu_after = 12

const s_cpu_src = 13

const cpu_src_core = 3

const s_heap = 14

const s_write = 15

const s_wal_hit = 16

const s_wal = 17

const s_wal_alloc = 18

const s_fpi = 19

const s_pages = 20

const s_end = 21

const s_lease_us = 22

const s_return_us = 23

const s_lane = 24

const s_count = 24

const unauth_cap = 50

const write_timeout_ms = 5000

// 締め切りで CancelRequest を送った後、その書きの返事を待つ間(設計 D1 v1 の 5.3 の 1)
const cancel_wait_ms = 5000

const beam_sample_ms = 10_000

// 台の数の採り(meter.conn_sample、便 C1 の設計 D0 の 2.1 節)の周期
const conn_sample_ms = 10_000

const spill_max_bytes = 1_073_741_824

const du_pages = 128

const du_wal_bytes = 2048

const du_fpi_bytes = 8192

// ---------------------------------------------------------------- 型

/// 行・要求の map・設定・台の接続先:Erlang の map(atom の key)のまま渡し合う
pub type Row =
  Dict(Atom, Dynamic)

pub type Conf =
  Dict(Atom, Dynamic)

/// 捨てた件数:#{{Kind, Reason} => {Count, FirstAt, LastAt}}
pub type Lost =
  Dict(#(Atom, Dynamic), #(Int, Int, Int))

pub type Batch {
  Batch(reqs: List(Row), cpus: List(Row), lost: Lost)
}

pub type Spill {
  Spill(fd: Dynamic, path: BitArray, rpos: Int, wpos: Int, count: Int)
}

pub type Closing {
  NotClosing
  Closing(from: Dynamic, timer: Dynamic)
  Done
}

pub type Beam {
  Beam(runtime: Int, reductions: Int, mine: Int)
}

pub type St {
  St(
    conf: Conf,
    reqs: List(Row),
    cpus: List(Row),
    n: Int,
    nreq: Int,
    unauth: Int,
    lost: Lost,
    spill: Option(Spill),
    spilled: Int,
    spill_fail: Option(#(#(String, BitArray, Dynamic), Int)),
    pending: List(Batch),
    worker: Option(Pid),
    inflight: Option(#(Dynamic, Batch, Dynamic)),
    wconn: Option(Dynamic),
    cancelling: Option(Dynamic),
    draining: Option(#(Dynamic, Dynamic)),
    cancels: Int,
    kills: Int,
    max_batch: Int,
    batch_cap: Option(Int),
    written: Int,
    failed_flushes: Int,
    data_errors: Int,
    closing: Closing,
    beam: Beam,
  )
}

/// gen_server の callback の返り値({reply, R, St} | {noreply, St})
pub type GsRes {
  Reply(Dynamic, St)
  Noreply(St)
}

/// worker の receive の結果(dleam_meter_ffi:worker_receive/1 が返す形)
pub type WMsg {
  WWrite(from: Dynamic, ref: Dynamic, target: Row, conf: Conf, sql: Dynamic)
  ExitConn
  ExitOther
}

pub type Split {
  Halves(Batch, Batch)
  Single
  GapOnly
}

pub type Item {
  ReqItem(Row)
  CpuItem(Row)
}

pub type Outcome {
  Fine
  Failed(err: Dynamic, why: Dynamic)
}

// ---------------------------------------------------------------- 外の関数

@external(erlang, "gleam_stdlib", "identity")
fn d(a: a) -> Dynamic

@external(erlang, "gleam_stdlib", "identity")
fn coerce(a: a) -> b

@external(erlang, "dleam_meter_ffi", "pd_get")
fn pd_get(key: Atom) -> Result(a, Nil)

@external(erlang, "dleam_meter_ffi", "pd_put")
fn pd_put(key: Atom, value: a) -> Nil

@external(erlang, "dleam_meter_ffi", "pd_erase")
fn pd_erase(key: Atom) -> Result(a, Nil)

@external(erlang, "dleam_meter_ffi", "try_call")
fn try_call(f: fn() -> a) -> Result(a, #(Dynamic, Dynamic))

@external(erlang, "dleam_meter_ffi", "worker_receive")
fn worker_receive(conn: Dynamic) -> WMsg

@external(erlang, "persistent_term", "put")
fn pt_put(key: Atom, value: a) -> Dynamic

@external(erlang, "persistent_term", "get")
fn pt_get(key: Atom) -> a

@external(erlang, "persistent_term", "get")
fn pt_get_or(key: Atom, default: a) -> a

@external(erlang, "gen_server", "start_link")
fn gs_start_link(
  name: #(Atom, Atom),
  module: Atom,
  arg: Conf,
  opts: List(Atom),
) -> Dynamic

@external(erlang, "gen_server", "cast")
fn gs_cast(name: Atom, msg: Dynamic) -> Dynamic

@external(erlang, "gen_server", "call")
fn gs_call(name: Atom, msg: Dynamic, timeout: Int) -> Dynamic

@external(erlang, "gen_server", "reply")
fn gs_reply(from: Dynamic, reply: Dynamic) -> Dynamic

@external(erlang, "erlang", "system_time")
fn system_time(unit: Atom) -> Int

@external(erlang, "erlang", "monotonic_time")
fn monotonic_time(unit: Atom) -> Int

@external(erlang, "erlang", "send_after")
fn send_after(ms: Int, to: Pid, msg: Dynamic) -> Dynamic

@external(erlang, "erlang", "cancel_timer")
fn cancel_timer(timer: Dynamic) -> Dynamic

@external(erlang, "erlang", "make_ref")
fn make_ref() -> Dynamic

@external(erlang, "erlang", "monitor")
fn monitor(kind: Atom, pid: Dynamic) -> Dynamic

@external(erlang, "erlang", "demonitor")
fn demonitor(mon: Dynamic, opts: List(Atom)) -> Dynamic

@external(erlang, "erlang", "exit")
fn exit_(pid: a, reason: Atom) -> Dynamic

@external(erlang, "erlang", "send")
fn send_to(pid: a, msg: Dynamic) -> Dynamic

@external(erlang, "erlang", "is_pid")
fn is_pid(a: Dynamic) -> Bool

@external(erlang, "erlang", "is_tuple")
fn is_tuple(a: Dynamic) -> Bool

@external(erlang, "erlang", "is_atom")
fn is_atom(a: Dynamic) -> Bool

@external(erlang, "erlang", "is_map")
fn is_map(a: Dynamic) -> Bool

@external(erlang, "erlang", "is_reference")
fn is_reference(a: Dynamic) -> Bool

@external(erlang, "erlang", "element")
fn element(n: Int, t: Dynamic) -> Dynamic

@external(erlang, "erlang", "tuple_size")
fn tuple_size(t: Dynamic) -> Int

@external(erlang, "erlang", "process_flag")
fn process_flag(flag: Atom, value: Bool) -> Dynamic

@external(erlang, "erlang", "statistics")
fn statistics(what: Atom) -> #(Int, Int)

@external(erlang, "erlang", "term_to_binary")
fn term_to_binary(t: a) -> BitArray

@external(erlang, "erlang", "binary_to_term")
fn binary_to_term(b: BitArray) -> Dynamic

@external(erlang, "erlang", "binary_to_term")
fn binary_to_term_safe(b: BitArray, opts: List(Atom)) -> Dynamic

@external(erlang, "erlang", "process_info")
fn process_info(pid: Pid, item: Atom) -> Dynamic

@external(erlang, "erlang", "spawn_link")
fn spawn_link(f: fn() -> Nil) -> Pid

@external(erlang, "erlang", "spawn")
fn spawn_(f: fn() -> Nil) -> Pid

@external(erlang, "erlang", "atom_to_binary")
fn atom_to_binary(a: Atom) -> BitArray

@external(erlang, "erlang", "binary_to_list")
fn binary_to_list(b: BitArray) -> List(Int)

@external(erlang, "atomics", "get")
fn atomics_get(ref: Dynamic, ix: Int) -> Int

@external(erlang, "binary", "encode_hex")
fn encode_hex(b: BitArray, c: Atom) -> BitArray

// byte 単位の置き換え(string.replace は grapheme 単位で、' の直後に結合文字が続くと ' を見落とす)
@external(erlang, "binary", "replace")
fn binary_replace(
  subject: String,
  pattern: String,
  replacement: String,
  options: List(Atom),
) -> String

@external(erlang, "crypto", "strong_rand_bytes")
fn strong_rand_bytes(n: Int) -> BitArray

@external(erlang, "file", "open")
fn file_open(path: BitArray, opts: List(Atom)) -> Result(Dynamic, Dynamic)

@external(erlang, "file", "close")
fn file_close(fd: Dynamic) -> Dynamic

@external(erlang, "file", "delete")
fn file_delete(path: BitArray) -> Dynamic

@external(erlang, "file", "pread")
fn file_pread(fd: Dynamic, pos: Int, n: Int) -> Dynamic

@external(erlang, "file", "pwrite")
fn file_pwrite(fd: Dynamic, pos: Int, data: BitArray) -> Dynamic

@external(erlang, "file", "truncate")
fn file_truncate(fd: Dynamic) -> Dynamic

@external(erlang, "file", "position")
fn file_position(fd: Dynamic, pos: Int) -> Dynamic

@external(erlang, "file", "read_file")
fn file_read_file(path: BitArray) -> Result(BitArray, Dynamic)

@external(erlang, "file", "write_file")
fn file_write_file(path: BitArray, data: BitArray) -> Dynamic

@external(erlang, "filelib", "file_size")
fn file_size(path: BitArray) -> Int

@external(erlang, "calendar", "system_time_to_rfc3339")
fn rfc3339(us: Int, opts: List(Dynamic)) -> Charlist

@external(erlang, "epgsql", "cancel")
fn epgsql_cancel(conn: Dynamic) -> Dynamic

@external(erlang, "epgsql", "close")
fn epgsql_close(conn: Dynamic) -> Dynamic

@external(erlang, "epgsql", "squery")
fn epgsql_squery(conn: Dynamic, sql: a) -> Dynamic

@external(erlang, "epgsql", "connect")
fn epgsql_connect(
  host: Dynamic,
  user: List(Int),
  pass: Dynamic,
  opts: Dict(Atom, Dynamic),
) -> Dynamic

@external(erlang, "dleam_probe", "decision")
fn probe_decision() -> Dynamic

@external(erlang, "dleam_engine", "get")
fn engine_get() -> Dynamic

@external(erlang, "dleam_cpu", "read")
fn cpu_read(pid: Int) -> Dynamic

@external(erlang, "dleam_pgconn", "gone")
fn pgconn_gone(conn: Dynamic, why: Dynamic) -> Bool

@external(erlang, "dleam_pool", "internal_open")
fn pool_internal_open(conn: Dynamic, target: Row) -> Dynamic

@external(erlang, "dleam_pool", "stats")
fn pool_stats() -> List(Dynamic)

@external(erlang, "dleam_pool", "counts")
fn pool_counts() -> Dynamic

@external(erlang, "dleam_ws_reg", "counts")
fn ws_reg_counts() -> Dict(Atom, Int)

@external(erlang, "dleam_third", "count")
fn third_count() -> Dynamic

@external(erlang, "dleam_listen", "count")
fn listen_count() -> Dynamic

@external(erlang, "dleam_hold", "epgsql_app_name")
fn hold_app_name(base: Charlist) -> Dynamic

@external(erlang, "logger", "warning")
fn log_warning(fmt: String, args: List(Dynamic)) -> Dynamic

@external(erlang, "logger", "error")
fn log_error(fmt: String, args: List(Dynamic)) -> Dynamic

// ---------------------------------------------------------------- 小さな道具

fn k(s: String) -> Atom {
  atom.create(s)
}

fn undef() -> Dynamic {
  d(k("undefined"))
}

fn ok_atom() -> Atom {
  k("ok")
}

fn is_undef(v: Dynamic) -> Bool {
  v == undef()
}

fn gt(m: Dict(Atom, Dynamic), key: String) -> Dynamic {
  let assert Ok(v) = dict.get(m, k(key))
  v
}

fn gto(m: Dict(Atom, Dynamic), key: String) -> Dynamic {
  result.unwrap(dict.get(m, k(key)), undef())
}

fn to_int(v: Dynamic) -> Int {
  let assert Ok(i) = decode.run(v, decode.int)
  i
}

fn gi(m: Dict(Atom, Dynamic), key: String) -> Int {
  to_int(gt(m, key))
}

fn is_int(v: Dynamic) -> Bool {
  result.is_ok(decode.run(v, decode.int))
}

fn atom_name(v: Dynamic) -> String {
  atom.to_string(atom.cast_from_dynamic(v))
}

fn put_all(
  m: Dict(Atom, Dynamic),
  pairs: List(#(String, Dynamic)),
) -> Dict(Atom, Dynamic) {
  list.fold(pairs, m, fn(acc, p) { dict.insert(acc, k(p.0), p.1) })
}

fn row_of(pairs: List(#(String, Dynamic))) -> Dict(Atom, Dynamic) {
  put_all(dict.new(), pairs)
}

/// メッセージの頭の atom(atom 1 つ、または tuple の第 1 要素)
fn msg_tag(m: Dynamic) -> String {
  case is_atom(m) {
    True -> atom_name(m)
    False ->
      case is_tuple(m) {
        True ->
          case is_atom(element(1, m)) {
            True -> atom_name(element(1, m))
            False -> ""
          }
        False -> ""
      }
  }
}

fn tuple_tag_size(v: Dynamic, tag: String, size: Int) -> Bool {
  is_tuple(v) && tuple_size(v) == size && msg_tag(v) == tag
}

/// file:pread の {ok, Data}
fn pread(fd: Dynamic, pos: Int, n: Int) -> Result(BitArray, Nil) {
  let r = file_pread(fd, pos, n)
  case tuple_tag_size(r, "ok", 2) {
    True -> Ok(coerce(element(2, r)))
    False -> Error(Nil)
  }
}

/// ok | {error, Reason}
fn ok_or_error(r: Dynamic) -> Result(Nil, Dynamic) {
  case is_tuple(r) {
    True -> Error(element(2, r))
    False -> Ok(Nil)
  }
}

fn bits(s: String) -> BitArray {
  bit_array.from_string(s)
}

fn lst(s: String) -> Charlist {
  charlist.from_string(s)
}

/// 退避のファイルの名
fn spill_file(conf: Conf) -> Option(BitArray) {
  case dict.get(conf, k("spool_path")) {
    Ok(p) ->
      case is_binary_nonempty(p) {
        True -> Some(bit_array.append(coerce(p), bits(".spill")))
        False -> None
      }
    Error(_) -> None
  }
}

@external(erlang, "erlang", "is_binary")
fn is_binary(a: Dynamic) -> Bool

fn is_binary_nonempty(p: Dynamic) -> Bool {
  is_binary(p) && bit_array.byte_size(coerce(p)) > 0
}

fn conf_int(conf: Conf, key: String, default: Int) -> Int {
  case dict.get(conf, k(key)) {
    Ok(v) -> to_int(v)
    Error(_) -> default
  }
}

// ---------------------------------------------------------------- start / enabled

/// Conf = #{user, password, database, flush_ms, flush_rows, max_buffer_rows, spool_path, write_timeout_ms}、Self = この台の名
pub fn start(conf: Conf, self: Dynamic) -> Dynamic {
  pt_put(k("dleam_meter_enabled"), True)
  pt_put(k("dleam_meter_self"), self)
  gs_start_link(#(k("local"), k("dleam_meter")), k("dleam_meter"), conf, [])
}

pub fn enabled() -> Bool {
  pt_get_or(k("dleam_meter_enabled"), False)
}

fn meter_self() -> Dynamic {
  pt_get(k("dleam_meter_self"))
}

// ---------------------------------------------------------------- handler 側(mist の接続のプロセス)

/// 要求を受けた時点。Headers は小文字の header の一覧。要求の id を返す(応答の header に付ける)。
/// id は client から受けた台が作る。前段どうしの転送(Dleam-Forwarded: 1)では、回した台の id と名を引き継ぐ。
/// 転送の header は、相手の台の IP から来た要求でだけ残っている(dleam/server.gleam が他の IP からの dleam-* を落とす)。
/// 形が違う id は捨てて作り直す
pub fn begin_request(headers: List(#(BitArray, BitArray))) -> BitArray {
  let forwarded =
    list.key_find(headers, bits("dleam-forwarded")) == Ok(bits("1"))
  // 他のクラスタの前段から回されてきた要求(dleam-routed、mTLS の口の relay からだけ残る)も、回した側の id を
  // 引き継ぐ(便 dleam-r1b、柏木 P1-6)。行は回された側のクラスタの dleam_meter に、回した側と同じ id で書く
  // (leg は direct のまま ── 2 つのクラスタの記録は request_id で結ぶ)
  let routed = result.is_ok(list.key_find(headers, bits("dleam-routed")))
  let id = case forwarded || routed {
    True ->
      case list.key_find(headers, bits("dleam-request-id")) {
        Ok(v) ->
          case bit_array.byte_size(v) == 32 {
            True ->
              case valid_id(v) {
                True -> v
                False -> new_id()
              }
            False -> new_id()
          }
        Error(_) -> new_id()
      }
    False -> new_id()
  }
  let from = case forwarded {
    True ->
      case list.key_find(headers, bits("dleam-forwarded-from")) {
        Ok(f) ->
          case bit_array.byte_size(f) > 0 && bit_array.byte_size(f) <= 64 {
            True -> d(f)
            False -> undef()
          }
        Error(_) -> undef()
      }
    False -> undef()
  }
  // request_bytes は読んだ本文の byte を後から入れる(client の書いた Content-Length は使わない)
  pd_put(
    k("dleam_req"),
    row_of([
      #("id", d(id)),
      #("at_us", d(system_time(k("microsecond")))),
      #("t0", d(monotonic_time(k("microsecond")))),
      #("forwarded_from", from),
      #("forwarded_to", undef()),
      #("peer_authed", d(False)),
      #("request_bytes", d(0)),
      #("database", undef()),
      #("role", undef()),
      #("kind", d(k("none"))),
      #("statements", d(0)),
    ]),
  )
  id
}

fn new_id() -> BitArray {
  encode_hex(strong_rand_bytes(16), k("lowercase"))
}

fn valid_id(b: BitArray) -> Bool {
  case b {
    <<>> -> True
    <<c, rest:bytes>> if c >= 0x30 && c <= 0x39 -> valid_id(rest)
    <<c, rest:bytes>> if c >= 0x61 && c <= 0x66 -> valid_id(rest)
    _ -> False
  }
}

pub fn request_id() -> BitArray {
  case pd_get(k("dleam_req")) {
    Ok(r) ->
      case dict.get(r, k("id")) {
        Ok(id) -> coerce(id)
        Error(_) -> <<>>
      }
    Error(_) -> <<>>
  }
}

pub fn set_request_bytes(bytes: Int) -> Nil {
  update(fn(r) { dict.insert(r, k("request_bytes"), d(bytes)) })
  Nil
}

/// 本文が口の形として読めた時点:テナントと文の数。Kind は <<"single">> | <<"batch">>
pub fn parsed(
  database: Dynamic,
  role: Dynamic,
  kind: Dynamic,
  statements: Int,
) -> Nil {
  update(fn(r) {
    put_all(r, [
      #("database", database),
      #("role", role),
      #("kind", kind),
      #("statements", d(statements)),
    ])
  })
  Nil
}

/// IdP の道の要求(POST /idp/sql、remote 便の設計 v0 の 7 節):JWT の sub(github:… | google:…)と client_id(200 字で切る)。
/// 鍵の道の要求は呼ばない(meter.request の principal・client は NULL のまま)
pub fn identity(principal: BitArray, client: BitArray) -> Nil {
  update(fn(r) {
    let assert Ok(p) =
      bit_array.slice(
        principal,
        0,
        int.min(200, bit_array.byte_size(principal)),
      )
    put_all(r, [#("principal", d(p)), #("client", d(cut_utf8(client, 200)))])
  })
  Nil
}

/// 画面の道の要求(POST /screen、meter 便):画面の名と文の指紋(sha256 の hex)。画面のどの文が重いかを持ち主が引くため。
/// 鍵の道・IdP の道の行は NULL のまま
pub fn screen(screen: BitArray, sha: BitArray) -> Nil {
  update(fn(r) { put_all(r, [#("screen", d(screen)), #("sha256", d(sha))]) })
  Nil
}

fn cut_utf8(b: BitArray, max: Int) -> BitArray {
  case bit_array.byte_size(b) <= max {
    True -> b
    False -> {
      let assert Ok(part) = bit_array.slice(b, 0, max)
      case bit_array.to_string(part) {
        Ok(_) -> part
        Error(_) -> cut_utf8(b, max - 1)
      }
    }
  }
}

fn update(f: fn(Row) -> Row) -> Atom {
  case pd_get(k("dleam_req")) {
    Ok(r) -> {
      pd_put(k("dleam_req"), f(r))
      ok_atom()
    }
    Error(_) -> ok_atom()
  }
}

/// spawn_limited が、クエリのプロセスが終わった(または kill した)後に呼ぶ
pub fn stash_context(ctx: Dynamic, stmts: List(Row)) -> Atom {
  update(fn(r) { put_all(r, [#("ctx", ctx), #("stmts", d(stmts))]) })
}

/// 他の台の前段へ回す直前。この台は client に返した側の列だけを書く
pub fn forwarding(url: Dynamic) -> Nil {
  let names: Dict(Dynamic, Dynamic) =
    pt_get_or(k("dleam_front_names"), dict.new())
  let to = result.unwrap(dict.get(names, url), url)
  update(fn(r) { dict.insert(r, k("forwarded_to"), to) })
  Nil
}

/// 回した先の応答の dleam-authed(回した先で認証が通ったか)。認証の前の要求の上限をこちらの行にも掛ける
pub fn forwarded_back(authed: Bool) -> Nil {
  update(fn(r) { dict.insert(r, k("peer_authed"), d(authed)) })
  Nil
}

/// 要求の終わり。Result は <<"ok">> | <<"pg_error">> | <<"limit">> | <<"busy">> | <<"throttled">> | <<"unavailable">> | <<"bad_request">> |
/// <<"auth_failed">> | <<"internal">> | <<"forwarded">>。Sqlstate・LimitHit は無ければ <<>>。
/// StmtBytes は結果まで届いた文の JSON の byte(順に)。認証が通ったかを返す(回された要求の応答の dleam-authed)
///   回した要求(forwarding/1 の後):client に返した側の行(leg = client)
///   回された要求(Dleam-Forwarded):実行した側の行(leg = exec)
///   それ以外:両方の組を 1 つの台が書く行(leg = direct)
pub fn finish(
  status: Int,
  result: BitArray,
  sqlstate: BitArray,
  limit_hit: BitArray,
  response_bytes: Int,
  stmt_bytes: List(Int),
) -> Bool {
  let req: Result(Row, Nil) = pd_erase(k("dleam_req"))
  case enabled(), req {
    True, Ok(r) -> {
      let to = gto(r, "forwarded_to")
      case dict.has_key(r, k("forwarded_to")) && !is_undef(to) {
        True -> {
          let row = client_row(r, status, result)
          gs_cast(k("dleam_meter"), d(#(k("record"), row)))
          False
        }
        False ->
          case dict.has_key(r, k("id")) {
            True -> {
              let row =
                build(
                  r,
                  status,
                  result,
                  sqlstate,
                  limit_hit,
                  response_bytes,
                  stmt_bytes,
                )
              gs_cast(k("dleam_meter"), d(#(k("record"), row)))
              gt(row, "authed") == d(True)
            }
            False -> False
          }
      }
    }
    _, _ -> False
  }
}

/// 対話の口(dleam_ws)が組んだ行をそのまま溜める。leg = ws(取引 1 つ = meter.request 1 行)|
/// ws_session(実行した側の meter.session)| ws_session_client(回した側の meter.session の client の列)
pub fn record(row: Row) -> Atom {
  case enabled() {
    True -> {
      gs_cast(k("dleam_meter"), d(#(k("record"), row)))
      Nil
    }
    False -> Nil
  }
  ok_atom()
}

fn client_row(r: Row, status: Int, result: BitArray) -> Row {
  row_of([
    #("leg", d(k("client"))),
    #("id", gt(r, "id")),
    #("at_us", gt(r, "at_us")),
    #("authed", gt(r, "peer_authed")),
    #("client_status", d(status)),
    #("client_result", d(result)),
    #("forwarded_to", gt(r, "forwarded_to")),
    #("client_total_us", d(monotonic_time(k("microsecond")) - gi(r, "t0"))),
    #("stmt_rows", d([])),
  ])
}

fn leg_of(r: Row) -> Dynamic {
  case is_undef(gt(r, "forwarded_from")) {
    True -> d(k("direct"))
    False -> d(k("exec"))
  }
}

fn opt(n: Int) -> Dynamic {
  case n {
    0 -> undef()
    _ -> d(n)
  }
}

fn opt1(n: Int) -> Dynamic {
  case n {
    0 -> undef()
    _ -> d(n - 1)
  }
}

fn src(n: Int) -> Dynamic {
  case n {
    1 -> d(k("schedstat"))
    2 -> d(k("stat"))
    // 核の台(S_CPU_SRC = 3):ns の分解能。cpu_source の CHECK は schedstat | stat だけなので schedstat で記録する(便 C10f)
    3 -> d(k("schedstat"))
    _ -> d(k("none"))
  }
}

fn lane_name(n: Int) -> Dynamic {
  case n {
    1 -> d(bits("dml"))
    2 -> d(bits("ddl"))
    _ -> undef()
  }
}

fn build(
  r: Row,
  status: Int,
  result: BitArray,
  sqlstate: BitArray,
  limit_hit: BitArray,
  response_bytes: Int,
  stmt_bytes: List(Int),
) -> Row {
  case dict.get(r, k("ctx")) {
    Ok(ctx) -> {
      // 枠の待ちで断った要求(busy)は SCRAM の前。どのテナントの枠が詰まっているかが要るのでテナントは残すが、
      // 認証は通っていない(authed = false):クエリ数・単位数に入れず、認証の前の要求の上限も掛ける
      // 書き込みの速さの枠で断った要求(throttled)は認証の後だが実行していない。busy と同じく authed = false で残す
      let authed = atomics_get(ctx, s_authed) == 1
      let tenant =
        authed || result == bits("busy") || result == bits("throttled")
      let total = monotonic_time(k("microsecond")) - gi(r, "t0")
      let pid = atomics_get(ctx, s_pid)
      let before = atomics_get(ctx, s_cpu_before)
      // 核の台の要求か:dleam_exec:run/9 の頭で印(3)を立てた要求に加え、印の前に終わった要求(S_PID は立った後の DDL の口の
      // 断り・確かめの問いの失敗・締め切りの kill)も台が核なら核(柏木 C10f ゲート 2。印だけで見ると、その要求は /proc の
      // 同じ番号の別の process の生まれてからの CPU を記録した)
      let core =
        atomics_get(ctx, s_cpu_src) == cpu_src_core
        || engine_get() == d(k("core"))
      let #(after, srcv) = case atomics_get(ctx, s_cpu_after) {
        // 核の台:backend の CPU は backend 自身にしか聞けない(/proc は読まない、便 C10f)。計らなかった
        0 if pid > 0 && core -> #(0, d(k("none")))
        0 if pid > 0 -> {
          // kill した要求:backend はまだ cancel の最中。今の値で近似する
          let rd = cpu_read(pid)
          case tuple_tag_size(rd, "ok", 3) {
            True -> #(to_int(element(2, rd)), element(3, rd))
            False -> #(0, d(k("none")))
          }
        }
        0 -> #(0, d(k("none")))
        a -> #(a, src(atomics_get(ctx, s_cpu_src)))
      }
      let cpu = case after {
        0 -> undef()
        _ -> d(int.max(0, after - before))
      }
      let heap = case limit_hit == bits("heap") {
        True -> pt_get_or(k("dleam_max_heap_bytes"), undef())
        False -> opt(atomics_get(ctx, s_heap))
      }
      let done = atomics_get(ctx, s_stmts_done)
      let stmts = case authed {
        True -> statements(as_rows(gto_or(r, "stmts", d([]))), stmt_bytes)
        False -> []
      }
      dict.merge(
        r,
        row_of([
          #("leg", leg_of(r)),
          #("status", d(status)),
          #("result", d(result)),
          #("sqlstate", d(sqlstate)),
          #("limit_hit", d(limit_hit)),
          #("total_us", d(total)),
          #("authed", d(authed)),
          #("tenant", d(tenant)),
          #("queue_us", opt(atomics_get(ctx, s_queue_us))),
          #("connect_us", opt(atomics_get(ctx, s_connect_us))),
          #("exec_us", opt(atomics_get(ctx, s_exec_us))),
          #("new_conn", d(atomics_get(ctx, s_new_conn) == 1)),
          #("cpu_ns", cpu),
          #("cpu_src", case is_undef(cpu) {
            True -> d(k("none"))
            False -> srcv
          }),
          #("rows", d(atomics_get(ctx, s_rows))),
          #("datarow_bytes", d(atomics_get(ctx, s_bytes))),
          #("response_bytes", d(response_bytes)),
          #("heap_bytes", heap),
          // backend が disk へ書いた byte(dleam_guard が数えた。見張っていなければ NULL)
          #("write_bytes", opt1(atomics_get(ctx, s_write))),
          // この要求が出した WAL(接続の backend の統計の前後の差、dleam_exec が置いた。見張っていない・
          // 読めなかった(kill・接続を止めた)なら NULL)。1 要求の上限で配った値(S_WAL_ALLOC)は書かない
          #("wal_bytes", opt1(atomics_get(ctx, s_wal))),
          // 同じ問いの差の FPI の件数と触ったページ(DU の元、便 f0。読めなければ NULL)
          #("wal_fpi", opt1(atomics_get(ctx, s_fpi))),
          #("pages", opt1(atomics_get(ctx, s_pages))),
          // 核の接続を借りてから返すまでと、返す時の後始末(便 C1。dleam_exec が書く)
          #("lease_us", opt1(atomics_get(ctx, s_lease_us))),
          #("return_us", opt1(atomics_get(ctx, s_return_us))),
          // 流れた接続の種類(便 D2a。dml | ddl。決める前に終わった要求は NULL。E2 の流し直しは ddl)
          #("lane", lane_name(atomics_get(ctx, s_lane))),
          #("statements_done", d(done)),
          #("stmt_rows", d(stmts)),
        ]),
      )
    }
    Error(_) -> {
      // クエリのプロセスを起こす前に終わった要求(口の誤り・本文が大きすぎる・経路が無い)
      let total = monotonic_time(k("microsecond")) - gi(r, "t0")
      dict.merge(
        r,
        row_of([
          #("leg", leg_of(r)),
          #("status", d(status)),
          #("result", d(result)),
          #("sqlstate", d(sqlstate)),
          #("limit_hit", d(limit_hit)),
          #("total_us", d(total)),
          #("authed", d(False)),
          #("tenant", d(False)),
          #("queue_us", undef()),
          #("connect_us", undef()),
          #("exec_us", undef()),
          #("new_conn", d(False)),
          #("cpu_ns", undef()),
          #("cpu_src", d(k("none"))),
          #("rows", d(0)),
          #("datarow_bytes", d(0)),
          #("response_bytes", d(response_bytes)),
          #("heap_bytes", undef()),
          #("write_bytes", undef()),
          #("wal_bytes", undef()),
          #("statements_done", d(0)),
          #("stmt_rows", d([])),
        ]),
      )
    }
  }
}

fn gto_or(m: Dict(Atom, Dynamic), key: String, default: Dynamic) -> Dynamic {
  result.unwrap(dict.get(m, k(key)), default)
}

fn as_rows(v: Dynamic) -> List(Row) {
  coerce(v)
}

fn stmt_rows_of(r: Row) -> List(Row) {
  as_rows(gt(r, "stmt_rows"))
}

/// クエリのプロセスが残した文ごとの値([#{ix, command, ok, rows, bytes, us}])に JSON の byte を付ける。
/// StmtBytes は ok の文の順
fn statements(stmts: List(Row), stmt_bytes: List(Int)) -> List(Row) {
  let #(_, out) =
    list.map_fold(stmts, stmt_bytes, fn(acc, s) {
      case dict.get(s, k("ok")) == Ok(d(True)) {
        True ->
          case acc {
            [b, ..rest] -> #(rest, dict.insert(s, k("json_bytes"), d(b)))
            [] -> #([], dict.insert(s, k("json_bytes"), d(0)))
          }
        False -> #(acc, dict.insert(s, k("json_bytes"), d(0)))
      }
    })
  out
}

pub fn stats() -> Dynamic {
  gs_call(k("dleam_meter"), d(k("stats")), 1000)
}

/// 台の WAL(dleam_guard が 10 秒ごとに呼ぶ):IntervalMs の間に台が出した WAL と、そのうち誰にも配らなかった分
pub fn wal_sample(
  interval_ms: Int,
  wal_bytes: Int,
  unattributed_bytes: Int,
) -> Dynamic {
  let row =
    row_of([
      #("table", d(k("wal_sample"))),
      #("at_us", d(system_time(k("microsecond")))),
      #("node", meter_self()),
      #("interval_ms", d(interval_ms)),
      #("wal_bytes", d(wal_bytes)),
      #("unattributed_bytes", d(unattributed_bytes)),
    ])
  gs_cast(k("dleam_meter"), d(#(k("cpu"), row)))
}

/// 前段の終了の前(dleam_signal が SIGTERM で呼ぶ)。溜めた記録を書き切るか、TimeoutMs を過ぎるまで待つ。
/// 書けなかった分は件数を spool_path のファイルへ残す
pub fn shutdown(timeout_ms: Int) -> Dynamic {
  gs_call(k("dleam_meter"), d(#(k("shutdown"), timeout_ms)), timeout_ms + 1000)
}

// ---------------------------------------------------------------- 書き手

pub fn init(conf: Conf) -> Result(St, Dynamic) {
  process_flag(k("trap_exit"), True)
  let flush_ms = gi(conf, "flush_ms")
  let me = process.self()
  send_after(flush_ms, me, d(k("flush_tick")))
  send_after(beam_sample_ms, me, d(k("beam_tick")))
  send_after(conn_sample_ms, me, d(k("conn_tick")))
  Ok(St(
    conf: conf,
    reqs: [],
    cpus: [],
    n: 0,
    nreq: 0,
    unauth: 0,
    // 捨てた件数。前の終了で残した分を読んで始める
    lost: read_spool(conf),
    // 上限を越えた要求のファイルへの退避(便 M3)。前の起動の残りがあればそれを引き継ぐ(前の分は書けたかが分からない:
    // 送り直しても ON CONFLICT で重ならない)
    spill: spill_open(conf),
    spilled: 0,
    // 退避できずに捨てている状態:その状態で捨てた件数。log は状態が替わった時だけ
    spill_fail: None,
    // Postgres が値を受けなかった batch を割ったもの。溜めた分より先に書く
    pending: [],
    worker: None,
    inflight: None,
    // 書き込み中の接続(worker が知らせる)・CancelRequest を送った書きの Ref・kill した接続の終わりの待ち(便 C6)
    wconn: None,
    cancelling: None,
    draining: None,
    cancels: 0,
    kills: 0,
    max_batch: 0,
    // 1 回の書きの要求の行の上限(便 Q3、監査 B-P1-1)。None = flush_rows。書きが締め切りを越えた(57014・cancel に返事が無く kill)ら
    // その batch の要求の行の半分(下限 1)に下げ、書けるたびに 2 倍に戻す(flush_rows まで)
    batch_cap: None,
    written: 0,
    failed_flushes: 0,
    data_errors: 0,
    closing: NotClosing,
    beam: Beam(
      runtime: statistics(k("runtime")).0,
      reductions: statistics(k("reductions")).0,
      mine: 0,
    ),
  ))
}

pub fn handle_call(msg: Dynamic, from: Dynamic, st: St) -> GsRes {
  case is_atom(msg) && msg_tag(msg) == "stats" {
    True ->
      Reply(
        d(
          row_of([
            #("buffered", d(st.n)),
            #("lost", d(st.lost)),
            #("written", d(st.written)),
            #("failed_flushes", d(st.failed_flushes)),
            #("inflight", d(option.is_some(st.inflight))),
            #("data_errors", d(st.data_errors)),
            #("pending", d(list.length(st.pending))),
            #("spilled", d(st.spilled)),
            #("spill_pending", d(spill_pending(st.spill))),
            #("cancels", d(st.cancels)),
            #("kills", d(st.kills)),
            #("max_batch", d(st.max_batch)),
          ]),
        ),
        st,
      )
    False ->
      case tuple_tag_size(msg, "shutdown", 2) {
        True ->
          case st.closing {
            NotClosing -> {
              let timeout_ms = to_int(element(2, msg))
              let timer =
                send_after(timeout_ms, process.self(), d(k("shutdown_timeout")))
              Noreply(
                closing(maybe_flush(St(..st, closing: Closing(from, timer)))),
              )
            }
            _ -> Reply(d(ok_atom()), st)
          }
        False -> Reply(d(ok_atom()), st)
      }
  }
}

pub fn handle_cast(msg: Dynamic, st: St) -> GsRes {
  case tuple_tag_size(msg, "record", 2) {
    True -> Noreply(maybe_flush_full(add_record(coerce(element(2, msg)), st)))
    False ->
      case tuple_tag_size(msg, "cpu", 2) {
        True -> {
          let row: Row = coerce(element(2, msg))
          case list.length(st.cpus) < 1000 {
            True -> Noreply(St(..st, cpus: [row, ..st.cpus], n: st.n + 1))
            False ->
              case dict.get(row, k("table")) == Ok(d(k("conn_sample"))) {
                True ->
                  Noreply(lose(
                    k("conn_sample"),
                    d(k("buffer_full")),
                    1,
                    row,
                    st,
                  ))
                False ->
                  Noreply(lose(k("wal_sample"), d(k("buffer_full")), 1, row, st))
              }
          }
        }
        False -> Noreply(st)
      }
  }
}

pub fn handle_info(msg: Dynamic, st: St) -> GsRes {
  let a2 = case is_tuple(msg) && tuple_size(msg) >= 2 {
    True -> element(2, msg)
    False -> undef()
  }
  case msg_tag(msg) {
    "flush_tick" -> {
      let flush_ms = gi(st.conf, "flush_ms")
      send_after(flush_ms, process.self(), d(k("flush_tick")))
      // 認証前の要求の枠は周期ごとに空ける
      Noreply(closing(maybe_flush(St(..st, unauth: 0))))
    }
    "beam_tick" -> {
      send_after(beam_sample_ms, process.self(), d(k("beam_tick")))
      Noreply(beam_sample(st))
    }
    "conn_tick" -> {
      send_after(conn_sample_ms, process.self(), d(k("conn_tick")))
      conn_sample()
      Noreply(st)
    }
    // worker が書きに使う接続(繋いだ・繋ぎ直した時に知らせる)。締め切りの CancelRequest の宛先
    "writing" ->
      case st.inflight {
        Some(#(ref, _, _)) if ref == a2 ->
          Noreply(St(..st, wconn: Some(element(3, msg))))
        _ -> Noreply(st)
      }
    "written" ->
      case st.inflight {
        Some(#(ref, batch, timer)) if ref == a2 -> {
          cancel_timer(timer)
          let st1 = St(..st, inflight: None, cancelling: None)
          let res = element(3, msg)
          case is_tuple(res) {
            False ->
              Noreply(
                closing(
                  maybe_flush(grow_cap(
                    St(..st1, written: st1.written + batch_rows(batch)),
                  )),
                ),
              )
            True -> Noreply(closing(write_failed(batch, element(2, res), st1)))
          }
        }
        _ -> Noreply(st)
      }
    // 締め切り:接続が分かっていれば CancelRequest を送り、その書きの返事を最大 CANCEL_WAIT_MS 待つ(返事は {written, Ref, _} で
    // 普段の道を通る。57014 なら溜め直し、間に合って書けていれば書けた分)。接続がまだ無い(繋いでいる最中)なら kill する
    "write_timeout" ->
      case st.inflight {
        Some(#(ref, batch, _)) if ref == a2 ->
          case st.wconn, st.cancelling {
            Some(conn), None ->
              case is_pid(conn) {
                True -> {
                  log_warning(
                    "dleam meter: write of ~p rows passed the deadline; cancelling the backend's statement",
                    [d(batch_rows(batch))],
                  )
                  epgsql_cancel(conn)
                  let timer =
                    send_after(
                      cancel_wait_ms,
                      process.self(),
                      d(#(k("cancel_timeout"), ref)),
                    )
                  Noreply(
                    St(
                      ..st,
                      inflight: Some(#(ref, batch, timer)),
                      cancelling: Some(ref),
                      cancels: st.cancels + 1,
                    ),
                  )
                }
                False -> Noreply(closing(kill_writer(batch, st)))
              }
            _, _ -> Noreply(closing(kill_writer(batch, st)))
          }
        _ -> Noreply(st)
      }
    // CancelRequest の後も返事が無い:worker と接続を kill し、接続のプロセスの終わりを待つまで次の接続を開かない
    "cancel_timeout" ->
      case st.inflight, st.cancelling {
        Some(#(ref, batch, _)), Some(cref) if ref == a2 && cref == ref -> {
          log_error(
            "dleam meter: the cancelled write did not answer in ~p ms; dropping the connection",
            [d(cancel_wait_ms)],
          )
          Noreply(closing(kill_writer(batch, st)))
        }
        _, _ -> Noreply(st)
      }
    "DOWN" ->
      case st.draining {
        Some(#(mon, timer)) if mon == a2 -> {
          cancel_timer(timer)
          Noreply(closing(maybe_flush(St(..st, draining: None))))
        }
        _ -> Noreply(st)
      }
    "drain_timeout" ->
      case st.draining {
        Some(#(mon, _)) if mon == a2 -> {
          demonitor(mon, [k("flush")])
          Noreply(closing(maybe_flush(St(..st, draining: None))))
        }
        _ -> Noreply(st)
      }
    "shutdown_timeout" ->
      case st.closing {
        Closing(from, _) -> Noreply(give_up(from, st))
        _ -> Noreply(st)
      }
    "EXIT" ->
      case st.worker {
        Some(pid) ->
          case d(pid) == a2 {
            True -> Noreply(St(..st, worker: None, wconn: None))
            False -> Noreply(st)
          }
        None -> Noreply(st)
      }
    _ -> Noreply(st)
  }
}

/// worker と書きの接続を kill して batch を溜め直す。接続のプロセスが終わる(DOWN)まで次の書き(次の接続)を出さない
fn kill_writer(batch: Batch, st: St) -> St {
  let draining = case st.wconn {
    Some(conn) ->
      case is_pid(conn) {
        True -> {
          let mon = monitor(k("process"), conn)
          exit_(conn, k("kill"))
          Some(#(
            mon,
            send_after(
              cancel_wait_ms,
              process.self(),
              d(#(k("drain_timeout"), mon)),
            ),
          ))
        }
        False -> None
      }
    None -> None
  }
  case st.worker {
    Some(w) -> {
      exit_(w, k("kill"))
      Nil
    }
    None -> Nil
  }
  write_failed(
    batch,
    d(k("timeout")),
    St(
      ..st,
      inflight: None,
      worker: None,
      wconn: None,
      cancelling: None,
      draining: draining,
      kills: st.kills + 1,
    ),
  )
}

// ---------------------------------------------------------------- 終了

/// 終了の flush の最中:書くものが無くなれば返事をする。書き手が失敗しても次の flush_tick でまた試す
fn closing(st: St) -> St {
  case st.closing, st.inflight, st.pending, st.reqs, st.cpus {
    Closing(from, timer), None, [], [], [] ->
      case dict.is_empty(st.lost) {
        True -> {
          cancel_timer(timer)
          gs_reply(from, d(ok_atom()))
          St(..spill_fail_end(st), closing: Done)
        }
        False -> st
      }
    _, _, _, _, _ -> st
  }
}

/// 終了の flush に間に合わなかった:書き込み中の batch・割った batch・溜めた行を全部 reason = shutdown で数え、
/// 捨てた件数と合わせて spool_path に残す
fn give_up(from: Dynamic, st: St) -> St {
  case st.worker {
    Some(w) -> {
      exit_(w, k("kill"))
      Nil
    }
    None -> Nil
  }
  let batches = case st.inflight {
    Some(#(_, b, _)) -> [b, ..st.pending]
    None -> st.pending
  }
  let shutdown_r = d(k("shutdown"))
  let lost1 =
    list.fold(batches, st.lost, fn(acc, b) {
      count_dropped(b.reqs, b.cpus, shutdown_r, merge_lost(acc, b.lost))
    })
  let lost = count_dropped(st.reqs, st.cpus, shutdown_r, lost1)
  write_spool(st.conf, lost)
  log_warning(
    "dleam meter: shutdown before the records were written; counts kept for meter.gap: ~p",
    [d(lost)],
  )
  gs_reply(from, d(ok_atom()))
  St(
    ..spill_fail_end(st),
    closing: Done,
    inflight: None,
    worker: None,
    wconn: None,
    cancelling: None,
    pending: [],
    reqs: [],
    cpus: [],
    n: 0,
    nreq: 0,
    lost: dict.new(),
  )
}

/// 行を捨てたものとして数える(要求 1 行と、その文の行、CPU の行)。借りの時間の足し(ws_lease)は行でないので数えない
fn count_dropped(
  reqs: List(Row),
  cpus: List(Row),
  reason: Dynamic,
  lost0: Lost,
) -> Lost {
  let lost1 =
    list.fold(reqs, lost0, fn(l, row) {
      case leg_is(row, "ws_lease") {
        True -> l
        False -> {
          let at = gi(row, "at_us")
          let l1 =
            merge_lost(
              l,
              dict.from_list([#(#(row_kind(row), reason), #(1, at, at))]),
            )
          case list.length(stmt_rows_of(row)) {
            0 -> l1
            kk ->
              merge_lost(
                l1,
                dict.from_list([#(#(k("statement"), reason), #(kk, at, at))]),
              )
          }
        }
      }
    })
  list.fold(cpus, lost1, fn(l, c) {
    let at = gi(c, "at_us")
    let table = atom.cast_from_dynamic(gto_or(c, "table", d(k("cpu_sample"))))
    merge_lost(l, dict.from_list([#(#(table, reason), #(1, at, at))]))
  })
}

fn read_spool(conf: Conf) -> Lost {
  case dict.get(conf, k("spool_path")) {
    Ok(p) ->
      case is_binary_nonempty(p) {
        True -> {
          let path: BitArray = coerce(p)
          case file_read_file(path) {
            Ok(bin) -> {
              file_delete(path)
              case try_call(fn() { binary_to_term_safe(bin, [k("safe")]) }) {
                Ok(t) ->
                  case is_map(t) {
                    True -> {
                      let m: Dict(Dynamic, Dynamic) = coerce(t)
                      m
                      |> dict.filter(valid_lost)
                      |> coerce
                    }
                    False -> dict.new()
                  }
                Error(_) -> dict.new()
              }
            }
            Error(_) -> dict.new()
          }
        }
        False -> dict.new()
      }
    Error(_) -> dict.new()
  }
}

fn valid_lost(key: Dynamic, v: Dynamic) -> Bool {
  is_tuple(key)
  && tuple_size(key) == 2
  && is_atom(element(1, key))
  && is_tuple(v)
  && tuple_size(v) == 3
  && is_int(element(1, v))
  && is_int(element(2, v))
  && is_int(element(3, v))
}

fn write_spool(conf: Conf, lost: Lost) -> Nil {
  case dict.get(conf, k("spool_path")) {
    Ok(p) ->
      case is_binary_nonempty(p) && !dict.is_empty(lost) {
        True -> {
          let path: BitArray = coerce(p)
          case ok_or_error(file_write_file(path, term_to_binary(lost))) {
            Ok(_) -> Nil
            Error(reason) -> {
              log_error("dleam meter: cannot write ~ts: ~p", [d(path), reason])
              Nil
            }
          }
        }
        False -> Nil
      }
    Error(_) -> Nil
  }
}

// ---------------------------------------------------------------- 溜める・捨てる

fn leg_is(row: Row, name: String) -> Bool {
  dict.get(row, k("leg")) == Ok(d(k(name)))
}

/// 借りの時間の足し(leg ws_lease、便 C1r3)は行ではない:溢れたら黙って捨てる(meter.gap に数えない。取引の行は残り、
/// lease_us・return_us が NULL になるだけ)
fn add_record(row: Row, st: St) -> St {
  let max = conf_int(st.conf, "max_buffer_rows", 0)
  case leg_is(row, "ws_lease") && st.n + 1 > max {
    True -> st
    False ->
      case
        dict.get(row, k("authed")) == Ok(d(False)) && st.unauth >= unauth_cap
      {
        True -> lose(row_kind(row), d(k("unauthenticated_cap")), 1, row, st)
        False -> {
          let authed = gt(row, "authed") == d(True)
          let stmts = stmt_rows_of(row)
          let need = 1 + list.length(stmts)
          case st.n + need > max {
            True ->
              case spill_add(row, st) {
                Ok(st2) -> st2
                Error(st0) -> {
                  let st1 =
                    lose(row_kind(row), d(k("buffer_full")), 1, row, st0)
                  case list.length(stmts) {
                    0 -> st1
                    kk ->
                      lose(k("statement"), d(k("buffer_full")), kk, row, st1)
                  }
                }
              }
            False ->
              St(
                ..st,
                reqs: [row, ..st.reqs],
                n: st.n + need,
                nreq: st.nreq + 1,
                unauth: case authed {
                  True -> st.unauth
                  False -> st.unauth + 1
                },
              )
          }
        }
      }
  }
}

fn row_kind(row: Row) -> Atom {
  case leg_is(row, "ws_session") || leg_is(row, "ws_session_client") {
    True -> k("session")
    False -> k("request")
  }
}

fn lose(kind: Atom, reason: Dynamic, count: Int, row: Row, st: St) -> St {
  let at = case dict.get(row, k("at_us")) {
    Ok(a) -> to_int(a)
    Error(_) -> system_time(k("microsecond"))
  }
  St(
    ..st,
    lost: merge_lost(
      st.lost,
      dict.from_list([#(#(kind, reason), #(count, at, at))]),
    ),
  )
}

fn batch_rows(b: Batch) -> Int {
  list.length(b.reqs)
  + int.sum(list.map(b.reqs, fn(row) { list.length(stmt_rows_of(row)) }))
  + list.length(b.cpus)
}

fn merge_lost(a: Lost, b: Lost) -> Lost {
  dict.fold(b, a, fn(acc, key, v) {
    let #(c, f, l) = v
    case dict.get(acc, key) {
      Ok(#(c0, f0, l0)) ->
        dict.insert(acc, key, #(c0 + c, int.min(f0, f), int.max(l0, l)))
      Error(_) -> dict.insert(acc, key, v)
    }
  })
}

// ---------------------------------------------------------------- 退避(便 M3)
// メモリの上限(max_buffer_rows)を越えた要求の行は、spool_path のある台ではファイル `<spool_path>.spill` に退避して捨てない
// (T12 r2:DB が遅くて 342 行の書きが 15:00Z から毎分 10〜20 本 57014 で切れ、上限を越えた分が落ちて 00:00 JST 以降の meter.request が欠けた。
// 使った量は請求の元なので、書けない間に行を捨てない)。形式は <<Size:32, term_to_binary(Row)/binary>> の並び。書き込みは末尾へ、
// 読み戻しは先頭から(rpos)。全部読み戻したらファイルを消す。読み戻した行はメモリの上限に収まる分だけ(収まらなければ次の機会)。
// 前の起動の残りは init で引き継ぐ(前の起動が書けたか分からない行も入っていてよい:INSERT は ON CONFLICT で、送り直しても重ならない)。
// 数えた件数(meter.gap)に入れるのは、退避の先が無い・書けない(disk full・上限 max_spill_bytes、既定 1 GiB)ときだけ。

fn rw_opts() -> List(Atom) {
  [k("raw"), k("binary"), k("read"), k("write")]
}

fn spill_open(conf: Conf) -> Option(Spill) {
  case spill_file(conf) {
    None -> None
    Some(path) -> {
      let size = file_size(path)
      case size > 0 {
        True ->
          case file_open(path, rw_opts()) {
            Ok(fd) -> {
              // 末尾の書きかけ(前の起動が書いている最中に落ちた)は切り捨てて、その手前から書き足す。残したまま後ろへ
              // 書き足すと、読み戻しが書きかけの長さで次の行の途中へずれ、後ろの行を全部読めずに黙って失う(柏木 M3 ゲート 2 P2)
              let #(count, end) = spill_count(fd, 0, size, 0)
              spill_trim(fd, path, end, size)
              let sp =
                Spill(fd: fd, path: path, rpos: 0, wpos: end, count: count)
              log_error(
                "dleam meter: found ~p requests left in ~ts by the previous run; they will be written back",
                [d(count), d(path)],
              )
              Some(sp)
            }
            Error(reason) -> {
              log_error("dleam meter: cannot open ~ts: ~p", [d(path), reason])
              None
            }
          }
        False -> {
          file_delete(path)
          None
        }
      }
    }
  }
}

/// 読める行の数と、最後の読める行の終わりの位置。#(N, End)。長さ 0 の行は無い(term_to_binary は 2 byte 以上)ので、0 は書きかけとみなす
fn spill_count(fd: Dynamic, pos: Int, size: Int, n: Int) -> #(Int, Int) {
  case pos + 4 <= size {
    True ->
      case pread(fd, pos, 4) {
        Ok(<<len:size(32)>>) if len > 0 && pos + 4 + len <= size ->
          spill_count(fd, pos + 4 + len, size, n + 1)
        _ -> #(n, pos)
      }
    False -> #(n, pos)
  }
}

fn spill_trim(fd: Dynamic, path: BitArray, end: Int, size: Int) -> Nil {
  case end >= size {
    True -> Nil
    False -> {
      log_error(
        "dleam meter: the last ~p bytes of ~ts were a record cut short by the previous run; dropped them",
        [d(size - end), d(path)],
      )
      file_position(fd, end)
      file_truncate(fd)
      Nil
    }
  }
}

fn spill_pending(sp: Option(Spill)) -> Int {
  case sp {
    Some(s) -> s.count
    None -> 0
  }
}

/// 1 行を退避する。Ok(St) | Error(St)(退避の先が無い・書けない・メモリの上限より大きい行)
/// メモリの上限より大きい 1 行(文の行が max_buffer_rows を越える要求)は読み戻せない(読み戻しはメモリの空きに収まる分だけ)。
/// 退避すると読み戻しの先頭で止まり、後ろの退避した行を全部塞ぐので、前のとおり捨てて数える(柏木 M3 ゲート 2 P2)
fn spill_add(row: Row, st: St) -> Result(St, St) {
  let max = conf_int(st.conf, "max_buffer_rows", 0)
  case 1 + list.length(stmt_rows_of(row)) > max {
    True -> Error(st)
    False ->
      case spill_file(st.conf) {
        None -> Error(st)
        Some(path) ->
          case ensure_spill(st.spill, path) {
            Ok(sp) -> {
              let bin = term_to_binary(row)
              let rec = <<bit_array.byte_size(bin):size(32), bin:bits>>
              let cap = conf_int(st.conf, "max_spill_bytes", spill_max_bytes)
              case sp.wpos + bit_array.byte_size(rec) <= cap {
                False ->
                  Error(spill_fail(
                    #("full", path, d(cap)),
                    St(..st, spill: Some(sp)),
                  ))
                True ->
                  case ok_or_error(file_pwrite(sp.fd, sp.wpos, rec)) {
                    Ok(_) -> {
                      case sp.count == 0 {
                        True -> {
                          log_error(
                            "dleam meter: the in-memory buffer is full (~p rows); spilling requests to ~ts so none is lost "
                              <> "(the meter write is not keeping up)",
                            [d(max), d(path)],
                          )
                          Nil
                        }
                        False -> Nil
                      }
                      Ok(spill_fail_end(
                        St(
                          ..st,
                          spill: Some(
                            Spill(
                              ..sp,
                              wpos: sp.wpos + bit_array.byte_size(rec),
                              count: sp.count + 1,
                            ),
                          ),
                          spilled: st.spilled + 1,
                        ),
                      ))
                    }
                    Error(reason) ->
                      Error(spill_fail(
                        #("write", path, reason),
                        St(..st, spill: Some(sp)),
                      ))
                  }
              }
            }
            Error(reason) -> Error(spill_fail(#("open", path, reason), st))
          }
      }
  }
}

fn ensure_spill(sp: Option(Spill), path: BitArray) -> Result(Spill, Dynamic) {
  case sp {
    Some(s) -> Ok(s)
    None ->
      case file_open(path, rw_opts()) {
        Ok(fd) -> {
          // 残りを引き継がない新しいファイル(古い物が残っていれば捨てる)
          file_truncate(fd)
          Ok(Spill(fd: fd, path: path, rpos: 0, wpos: 0, count: 0))
        }
        Error(reason) -> Error(reason)
      }
  }
}

/// 退避できずに 1 本捨てた。log は捨てる状態に入った時(と理由が替わった時)の 1 行だけで、件数は状態を抜ける時に 1 行で出す
/// (前は 1 本ごとに logger:error を出し、上限・disk full の間は毎分数千行で、disk full ならその disk を埋めた。柏木 M3 ゲート 2 P1-1)。
/// 捨てた本数そのものは前のとおり meter.gap(buffer_full)に数える
fn spill_fail(key: #(String, BitArray, Dynamic), st: St) -> St {
  case st.spill_fail {
    Some(#(cur, n)) if cur == key -> St(..st, spill_fail: Some(#(key, n + 1)))
    _ -> {
      let st1 = spill_fail_end(st)
      let #(why, path, detail) = key
      let tail =
        "(counted in meter.gap; logged once until the spill works again)"
      case why {
        "full" ->
          log_error(
            "dleam meter: the spill file ~ts reached ~p bytes; dropping requests that do not fit in memory "
              <> tail,
            [d(path), detail],
          )
        "write" ->
          log_error(
            "dleam meter: cannot write ~ts: ~p; dropping requests that do not fit in memory "
              <> tail,
            [d(path), detail],
          )
        _ ->
          log_error(
            "dleam meter: cannot open ~ts: ~p; dropping requests that do not fit in memory "
              <> tail,
            [d(path), detail],
          )
      }
      St(..st1, spill_fail: Some(#(key, 1)))
    }
  }
}

/// 捨てる状態を抜けた(退避が書けた・退避を読み切った・終了):その状態で捨てた本数を 1 行で
fn spill_fail_end(st: St) -> St {
  case st.spill_fail {
    Some(#(#(why, path, _), n)) -> {
      log_warning(
        "dleam meter: ~p requests were dropped while the spill to ~ts failed (~p)",
        [d(n), d(path), d(k(why))],
      )
      St(..st, spill_fail: None)
    }
    None -> st
  }
}

/// 行を古い順に退避する。#(St, 退避できなかった行(元の順))
fn spill_all(rows: List(Row), st: St) -> #(St, List(Row)) {
  list.fold(rows, #(st, []), fn(acc, row) {
    let #(s, failed) = acc
    case spill_add(row, s) {
      Ok(s1) -> #(s1, failed)
      Error(s1) -> #(s1, list.append(failed, [row]))
    }
  })
}

/// 溜めた行に空きがあれば、退避した行を古い順に flush_rows 件までメモリへ戻す(書き込み中・終了の flush の最中は戻さない)
fn spill_refill(st: St) -> St {
  case st.closing {
    Closing(_, _) -> st
    _ ->
      case st.spill {
        Some(sp) -> {
          let max = conf_int(st.conf, "max_buffer_rows", 0)
          case sp.count > 0 && st.n < max / 2 {
            True -> {
              let #(rows, sp1) = spill_take(sp, flush_rows(st), max - st.n, [])
              case rows {
                [] -> spill_drained(St(..st, spill: spill_finish(sp1)))
                _ -> {
                  let used =
                    int.sum(
                      list.map(rows, fn(r) { 1 + list.length(stmt_rows_of(r)) }),
                    )
                  spill_drained(
                    St(
                      ..st,
                      reqs: list.append(list.reverse(rows), st.reqs),
                      n: st.n + used,
                      nreq: st.nreq + list.length(rows),
                      spill: spill_finish(sp1),
                    ),
                  )
                }
              }
            }
            False ->
              case sp.count == 0 {
                True -> spill_drained(St(..st, spill: spill_finish(sp)))
                False -> st
              }
          }
        }
        None -> st
      }
  }
}

/// 退避を読み切ってファイルを消したら、捨てる状態(上限に達していた等)も抜ける
fn spill_drained(st: St) -> St {
  case st.spill {
    None -> spill_fail_end(st)
    Some(_) -> st
  }
}

/// 古い順に Left 件・Room 行までを読む。#(読んだ行(古い順)、読み進めた退避の状態)
fn spill_take(
  sp: Spill,
  left: Int,
  room: Int,
  acc: List(Row),
) -> #(List(Row), Spill) {
  case left {
    0 -> #(list.reverse(acc), sp)
    _ ->
      case sp.rpos + 4 <= sp.wpos {
        False -> #(list.reverse(acc), Spill(..sp, rpos: sp.wpos, count: 0))
        True ->
          case pread(sp.fd, sp.rpos, 4) {
            Ok(<<len:size(32)>>) if sp.rpos + 4 + len <= sp.wpos ->
              case pread(sp.fd, sp.rpos + 4, len) {
                Ok(bin) ->
                  case bit_array.byte_size(bin) == len {
                    False -> #(
                      list.reverse(acc),
                      Spill(..sp, rpos: sp.wpos, count: 0),
                    )
                    True -> {
                      let next =
                        Spill(
                          ..sp,
                          rpos: sp.rpos + 4 + len,
                          count: sp.count - 1,
                        )
                      let decoded = case
                        try_call(fn() { binary_to_term(bin) })
                      {
                        Ok(t) ->
                          case is_map(t) {
                            True -> Ok(as_row(t))
                            False -> Error(Nil)
                          }
                        Error(_) -> Error(Nil)
                      }
                      case decoded {
                        Error(_) -> {
                          log_error(
                            "dleam meter: a record in the spill file could not be read; skipped",
                            [],
                          )
                          spill_take(next, left, room, acc)
                        }
                        Ok(row) -> {
                          let need = case dict.has_key(row, k("stmt_rows")) {
                            True -> 1 + list.length(stmt_rows_of(row))
                            False -> 0
                          }
                          case need > room {
                            True -> #(list.reverse(acc), sp)
                            False ->
                              spill_take(next, left - 1, room - need, [
                                row,
                                ..acc
                              ])
                          }
                        }
                      }
                    }
                  }
                // 末尾の書きかけ(落ちた時の)。ここで終わり
                Error(_) -> #(
                  list.reverse(acc),
                  Spill(..sp, rpos: sp.wpos, count: 0),
                )
              }
            _ -> #(list.reverse(acc), Spill(..sp, rpos: sp.wpos, count: 0))
          }
      }
  }
}

fn as_row(v: Dynamic) -> Row {
  coerce(v)
}

/// 全部読み戻したらファイルを消す
fn spill_finish(sp: Spill) -> Option(Spill) {
  case sp.rpos >= sp.wpos {
    True -> {
      file_close(sp.fd)
      file_delete(sp.path)
      log_warning(
        "dleam meter: the spilled requests were all read back from ~ts",
        [d(sp.path)],
      )
      None
    }
    False -> Some(sp)
  }
}

// ---------------------------------------------------------------- 書く

fn maybe_flush_full(st: St) -> St {
  case st.nreq >= conf_int(st.conf, "flush_rows", 1_000_000_000_000) {
    True -> maybe_flush(st)
    False -> st
  }
}

/// 書き込み中でなく、書くものがあり、primary の台が決まっていれば worker に渡す。割った batch を先に書く。
/// 溜めた要求は古い順に batch_cap 件(普段は flush_rows、締め切りを越えた後は下げた値。便 Q3)までを 1 つの batch にする
/// (残りは次の書きで。便 C6)。kill した接続の終わりを待つ間は書かない
fn maybe_flush(st: St) -> St {
  case st.inflight, st.draining {
    Some(_), _ -> st
    _, Some(_) -> st
    _, _ -> flush(spill_refill(st))
  }
}

fn flush(st: St) -> St {
  case st.pending {
    [next, ..rest] ->
      case target() {
        None -> st
        Some(t) -> send(next, t, St(..st, pending: rest))
      }
    [] ->
      case st.reqs, st.cpus, dict.is_empty(st.lost) {
        [], [], True -> st
        _, _, _ ->
          case target() {
            None -> st
            Some(t) -> {
              let #(take, rest) = take_oldest(st.reqs, batch_cap(st))
              let batch =
                Batch(reqs: take, cpus: list.reverse(st.cpus), lost: st.lost)
              let used =
                int.sum(
                  list.map(take, fn(r) { 1 + list.length(stmt_rows_of(r)) }),
                )
                + list.length(st.cpus)
              send(
                batch,
                t,
                St(
                  ..st,
                  reqs: rest,
                  cpus: [],
                  n: int.max(0, st.n - used),
                  nreq: list.length(rest),
                  lost: dict.new(),
                ),
              )
            }
          }
      }
  }
}

fn flush_rows(st: St) -> Int {
  case dict.get(st.conf, k("flush_rows")) {
    Ok(v) ->
      case is_int(v) && to_int(v) > 0 {
        True -> to_int(v)
        False -> 200
      }
    Error(_) -> 200
  }
}

/// 1 回の書きの要求の行の上限(便 Q3、監査 B-P1-1):締め切りを越えた後は下げた値、無ければ flush_rows。
/// 前は 57014 の後も同じ flush_rows 件の束を送り直し、DB が遅い間は同じ締め切りを越え続けて 1 行も書けなかった
fn batch_cap(st: St) -> Int {
  case st.batch_cap {
    Some(cap) -> int.min(cap, flush_rows(st))
    None -> flush_rows(st)
  }
}

/// 書きが締め切りを越えた batch(57014 = CancelRequest で止めた、timeout = cancel に返事が無く kill した):上限をその batch の要求の行の
/// 半分に下げる(下限 1。要求の行の無い batch では替えない)。行は溜め直しの道(requeue)が今どおり持つ
fn shrink_cap(batch: Batch, reason: Dynamic, st: St) -> St {
  let n = list.length(batch.reqs)
  case deadline_missed(reason) && n > 0 {
    True -> {
      let cap = int.max(1, int.min(n, batch_cap(st)) / 2)
      log_warning(
        "dleam meter: the write of ~p requests passed the deadline; sending at most ~p per write",
        [d(n), d(cap)],
      )
      St(..st, batch_cap: Some(cap))
    }
    False -> st
  }
}

fn deadline_missed(reason: Dynamic) -> Bool {
  reason == d(k("timeout")) || pg_code(reason) == Ok(bits("57014"))
}

/// epgsql の {error, Severity, Code, _, Message, _}
fn pg_code(reason: Dynamic) -> Result(BitArray, Nil) {
  case tuple_tag_size(reason, "error", 6) {
    True -> Ok(coerce(element(3, reason)))
    False -> Error(Nil)
  }
}

/// 書けた:下げた上限を 2 倍に戻す(flush_rows に届いたら外す)
fn grow_cap(st: St) -> St {
  case st.batch_cap {
    Some(cap) ->
      case cap * 2 >= flush_rows(st) {
        True -> St(..st, batch_cap: None)
        False -> St(..st, batch_cap: Some(cap * 2))
      }
    None -> st
  }
}

/// Reqs は新しい順。古い順の先頭 Max 件(古い順)と、残り(新しい順のまま)
pub fn take_oldest(reqs: List(a), max: Int) -> #(List(a), List(a)) {
  case list.length(reqs) <= max {
    True -> #(list.reverse(reqs), [])
    False -> {
      let #(rest, old) = list.split(reqs, list.length(reqs) - max)
      #(list.reverse(old), rest)
    }
  }
}

fn send(batch: Batch, target: Row, st: St) -> St {
  let ref = make_ref()
  let worker = ensure_worker(st)
  send_to(
    worker,
    d(#(k("write"), process.self(), ref, target, st.conf, render_batch(batch))),
  )
  let timer =
    send_after(
      conf_int(st.conf, "write_timeout_ms", write_timeout_ms),
      process.self(),
      d(#(k("write_timeout"), ref)),
    )
  // 書きの接続は worker が知らせ直す(同じ接続を使い続けるなら前の値のまま)
  St(
    ..st,
    worker: Some(worker),
    inflight: Some(#(ref, batch, timer)),
    max_batch: int.max(st.max_batch, list.length(batch.reqs)),
  )
}

fn ensure_worker(st: St) -> Pid {
  case st.worker {
    Some(pid) -> pid
    None -> spawn_link(worker_init)
  }
}

/// 書けなかった batch。Postgres が値を受けなかった(22・23 系)なら割って書き直し、1 行まで割っても受けなければ捨てて数える。
/// それ以外(接続・時間切れ・primary でない)は溜め直す(上限を超える古い分は捨てて数える)
fn write_failed(batch: Batch, reason: Dynamic, st: St) -> St {
  case data_error(reason) {
    Ok(code) -> {
      log_warning(
        "dleam meter: Postgres rejected the values (~ts: ~ts); splitting a batch of ~p rows",
        [d(code), d(error_message(reason)), d(batch_rows(batch))],
      )
      let st1 = St(..st, data_errors: st.data_errors + 1)
      case split_batch(batch) {
        Halves(h1, h2) ->
          maybe_flush(St(..st1, pending: [h1, h2, ..st1.pending]))
        Single -> {
          let reason_d = d(bit_array.append(bits("data_error "), code))
          let lost =
            count_dropped(
              batch.reqs,
              batch.cpus,
              reason_d,
              merge_lost(st1.lost, batch.lost),
            )
          maybe_flush(St(..st1, lost: lost))
        }
        GapOnly -> {
          // 捨てた件数の行そのものを受けない(起きないはず)。件数は log にだけ残す
          log_error(
            "dleam meter: dropping gap rows Postgres did not accept: ~p",
            [d(batch.lost)],
          )
          maybe_flush(st1)
        }
      }
    }
    Error(_) -> requeue(batch, reason, shrink_cap(batch, reason, st))
  }
}

/// batch を 2 つに割る(要求の行と CPU の行を並べた列の半分で)。捨てた件数の行は前の半分に付ける
fn split_batch(b: Batch) -> Split {
  let items = list.append(list.map(b.reqs, ReqItem), list.map(b.cpus, CpuItem))
  case list.length(items) {
    0 -> GapOnly
    1 ->
      case dict.is_empty(b.lost) {
        True -> Single
        False ->
          Halves(
            Batch(reqs: [], cpus: [], lost: b.lost),
            unsplit(items, dict.new()),
          )
      }
    n -> {
      let #(a, bb) = list.split(items, n / 2)
      Halves(unsplit(a, b.lost), unsplit(bb, dict.new()))
    }
  }
}

fn unsplit(items: List(Item), lost: Lost) -> Batch {
  Batch(
    reqs: list.filter_map(items, fn(i) {
      case i {
        ReqItem(r) -> Ok(r)
        CpuItem(_) -> Error(Nil)
      }
    }),
    cpus: list.filter_map(items, fn(i) {
      case i {
        CpuItem(c) -> Ok(c)
        ReqItem(_) -> Error(Nil)
      }
    }),
    lost: lost,
  )
}

fn batch_to_dyn(b: Batch) -> Dynamic {
  d(row_of([#("reqs", d(b.reqs)), #("cpus", d(b.cpus)), #("lost", d(b.lost))]))
}

fn batch_of_dyn(v: Dynamic) -> Batch {
  let m: Dict(Atom, Dynamic) = coerce(v)
  Batch(
    reqs: as_rows(gt(m, "reqs")),
    cpus: as_rows(gt(m, "cpus")),
    lost: coerce(gt(m, "lost")),
  )
}

/// 試験用(dleam_meter_test):Batch の map を割る。{A, B} | single | gap_only
pub fn split(batch: Dynamic) -> Dynamic {
  case split_batch(batch_of_dyn(batch)) {
    Halves(a, b) -> d(#(batch_to_dyn(a), batch_to_dyn(b)))
    Single -> d(Single)
    GapOnly -> d(GapOnly)
  }
}

fn data_error(reason: Dynamic) -> Result(BitArray, Nil) {
  case pg_code(reason) {
    Ok(<<c1, c2, _:bytes>> as code)
      if c1 == 0x32 && { c2 == 0x32 || c2 == 0x33 }
    -> Ok(code)
    _ -> Error(Nil)
  }
}

fn error_message(reason: Dynamic) -> BitArray {
  case tuple_tag_size(reason, "error", 6) && is_binary(element(5, reason)) {
    True -> coerce(element(5, reason))
    False -> <<>>
  }
}

fn requeue(batch: Batch, reason: Dynamic, st0: St) -> St {
  log_warning("dleam meter: write failed (~p); ~p requests kept in memory", [
    reason,
    d(list.length(batch.reqs)),
  ])
  let st = St(..st0, failed_flushes: st0.failed_flushes + 1)
  let max = conf_int(st.conf, "max_buffer_rows", 0)
  let merged = merge_lost(batch.lost, st.lost)
  // 古い batch を先頭に、失敗の間に溜まった分を後ろに、時間順に並べ直す。上限に収まらない分(新しい側)は捨てて数える
  let all = list.append(batch.reqs, list.reverse(st.reqs))
  let #(keep, drop, _) =
    list.fold(all, #([], [], 0), fn(acc, row) {
      let #(kp, dr, used) = acc
      let need = 1 + list.length(stmt_rows_of(row))
      case used + need > max {
        True -> #(kp, [row, ..dr], used)
        False -> #([row, ..kp], dr, used + need)
      }
    })
  // 上限に収まらない分(新しい側)は、退避の先があればファイルへ(古い順に)。無い・書けない分だけ捨てて数える(便 M3)
  let #(st_spilled, failed) = spill_all(list.reverse(drop), st)
  let lost1 = count_dropped(failed, [], d(k("buffer_full")), merged)
  let cpus = list.append(batch.cpus, list.reverse(st.cpus))
  let used =
    int.sum(list.map(keep, fn(row) { 1 + list.length(stmt_rows_of(row)) }))
  St(
    ..st_spilled,
    reqs: keep,
    cpus: list.reverse(list.take(cpus, 1000)),
    n: used + int.min(list.length(cpus), 1000),
    nreq: list.length(keep),
    lost: lost1,
  )
}

/// 宛先:dleam_probe が書ける primary と判定した台の Postgres
fn target() -> Option(Row) {
  case try_call(probe_decision) {
    Ok(dec) ->
      case tuple_tag_size(dec, "primary", 2) {
        True -> {
          let name = element(2, dec)
          let pgs: Dict(Dynamic, Row) =
            pt_get_or(k("dleam_node_pgs"), dict.new())
          case dict.get(pgs, name) {
            Ok(pg) -> Some(dict.insert(pg, k("name"), name))
            Error(_) -> None
          }
        }
        False -> None
      }
    Error(_) -> None
  }
}

// ---------------------------------------------------------------- SQL

const exec_cols =
  "node, forwarded_from, authed, database, role, kind, statements, statements_done, http_status, result, sqlstate, limit_hit, queue_us, connect_us, exec_us, total_us, new_connection, backend_cpu_ns, cpu_source, request_bytes, rows, datarow_bytes, response_bytes, heap_bytes, write_bytes, wal_bytes, pages, wal_fpi, du, lease_us, return_us, lane"

const client_cols =
  "client_node, client_status, client_result, client_total_us, forwarded_to"

// IdP の道の主体と client(remote 便。infra/meter/dleam_meter.sql の列と、dleam_meter の UPDATE (principal, client) の GRANT)
const idp_cols = "principal, client"

// 画面の道の画面の名と指紋(meter 便。infra/meter/dleam_meter.sql の列と、dleam_meter の UPDATE (screen, sha256) の GRANT)
const screen_cols = "screen, sha256"

const ws_cols = "interface, session_id, round_trips, idle_us"

const session_cols =
  "closed_at, node, forwarded_from, authed, database, role, connect_us, backend_cpu_ns, bytes_in, bytes_out, transactions, round_trips, close_reason, limit_hit, reductions, queue_us"

const session_client_cols =
  "client_node, forwarded_to, client_closed_at, relayed_bytes_in, relayed_bytes_out"

const on_conflict_at =
  " ON CONFLICT (request_id) DO UPDATE SET at = least(meter.request.at, EXCLUDED.at)"

/// 試験用(dleam_meter_test):batch の map を SQL の列にする
pub fn render(batch: Dynamic) -> List(String) {
  render_batch(batch_of_dyn(batch))
}

fn render_batch(b: Batch) -> List(String) {
  let self = meter_self()
  let reqs = b.reqs
  let cpus = b.cpus
  let of_leg = fn(name) { uniq(list.filter(reqs, fn(r) { leg_is(r, name) })) }
  let has = fn(key) { fn(r: Row) { dict.has_key(r, k(key)) } }
  let direct0 = of_leg("direct")
  let exec0 = of_leg("exec")
  // IdP の道の行(principal・client を持つ)は列を足した INSERT に分ける(鍵の道の行の INSERT は列を替えない)
  let #(direct_idp, direct1) = list.partition(direct0, has("principal"))
  let #(exec_idp, exec1) = list.partition(exec0, has("principal"))
  // 画面の道の行(screen・sha256 を持つ)も同じ(meter 便)
  let #(direct_scr, direct) = list.partition(direct1, has("screen"))
  let #(exec_scr, exec) = list.partition(exec1, has("screen"))
  let client = of_leg("client")
  let ws = of_leg("ws")
  let ws_session = of_leg("ws_session")
  let ws_client = of_leg("ws_session_client")
  // 対話の口の取引の行に、返した時の借りの時間を足す(便 C1r3)。行の INSERT(Ws)より後に流す
  let ws_lease = of_leg("ws_lease")
  let stmt_rows =
    list.flat_map(
      list.flatten([
        direct,
        direct_idp,
        direct_scr,
        exec,
        exec_idp,
        exec_scr,
        ws,
      ]),
      fn(r) { list.map(stmt_rows_of(r), fn(s) { stmt_values(r, s) }) },
    )
  let cpu_rows =
    list.filter(cpus, fn(c) { !dict.has_key(c, k("table")) })
    |> list.map(cpu_values)
  let table_is = fn(c: Row, t: String) {
    dict.get(c, k("table")) == Ok(d(k(t)))
  }
  let wal_rows =
    list.filter(cpus, fn(c) { table_is(c, "wal_sample") })
    |> list.map(wal_values)
  let conn_rows =
    list.filter(cpus, fn(c) { table_is(c, "conn_sample") })
    |> list.map(conn_values)
  let gap_rows =
    list.map(dict.to_list(b.lost), fn(kv) { gap_values(self, kv.0, kv.1) })
  let client_c = fn(r: Row) {
    client_cells(
      self,
      gt(r, "status"),
      gt(r, "result"),
      gt(r, "total_us"),
      undef(),
    )
  }
  [
    insert(
      "meter.request (request_id, at, "
        <> exec_cols
        <> ", "
        <> client_cols
        <> ")",
      list.map(direct, fn(r) {
        "(" <> exec_cells(r) <> "," <> client_c(r) <> ")"
      }),
      " ON CONFLICT DO NOTHING",
    ),
    insert(
      "meter.request (request_id, at, " <> exec_cols <> ")",
      list.map(exec, fn(r) { "(" <> exec_cells(r) <> ")" }),
      on_conflict_at <> set_excluded(exec_cols),
    ),
    insert(
      "meter.request (request_id, at, "
        <> exec_cols
        <> ", "
        <> client_cols
        <> ", "
        <> idp_cols
        <> ")",
      list.map(direct_idp, fn(r) {
        "(" <> exec_cells(r) <> "," <> client_c(r) <> "," <> idp_cells(r) <> ")"
      }),
      " ON CONFLICT DO NOTHING",
    ),
    insert(
      "meter.request (request_id, at, " <> exec_cols <> ", " <> idp_cols <> ")",
      list.map(exec_idp, fn(r) {
        "(" <> exec_cells(r) <> "," <> idp_cells(r) <> ")"
      }),
      on_conflict_at <> set_excluded(exec_cols <> ", " <> idp_cols),
    ),
    insert(
      "meter.request (request_id, at, "
        <> exec_cols
        <> ", "
        <> client_cols
        <> ", "
        <> screen_cols
        <> ")",
      list.map(direct_scr, fn(r) {
        "("
        <> exec_cells(r)
        <> ","
        <> client_c(r)
        <> ","
        <> screen_cells(r)
        <> ")"
      }),
      " ON CONFLICT DO NOTHING",
    ),
    insert(
      "meter.request (request_id, at, "
        <> exec_cols
        <> ", "
        <> screen_cols
        <> ")",
      list.map(exec_scr, fn(r) {
        "(" <> exec_cells(r) <> "," <> screen_cells(r) <> ")"
      }),
      on_conflict_at <> set_excluded(exec_cols <> ", " <> screen_cols),
    ),
    insert(
      "meter.request (request_id, at, " <> client_cols <> ")",
      list.map(client, fn(r) { client_values(self, r) }),
      on_conflict_at <> set_excluded(client_cols),
    ),
    // 対話の口の取引。回された session でも実行した台だけが書く(回した台は meter.session の client の列だけ)
    insert(
      "meter.request (request_id, at, " <> exec_cols <> ", " <> ws_cols <> ")",
      list.map(ws, ws_values),
      " ON CONFLICT DO NOTHING",
    ),
    lease_update(list.map(ws_lease, lease_values)),
    insert(
      "meter.session (session_id, at, " <> session_cols <> ")",
      list.map(ws_session, session_values),
      " ON CONFLICT (session_id) DO UPDATE SET at = least(meter.session.at, EXCLUDED.at)"
        <> set_excluded(session_cols),
    ),
    // close_reason は実行した側の値が正。回した側の値(client・relay・relay_no_reply)は、実行した側の行が無い
    // (回された側が session を起こせなかった)ときに残る。後から実行した側が書けば上書きされる(SESSION_COLS)
    insert(
      "meter.session (session_id, at, "
        <> session_client_cols
        <> ", close_reason)",
      list.map(ws_client, fn(r) { session_client_values(self, r) }),
      " ON CONFLICT (session_id) DO UPDATE SET at = least(meter.session.at, EXCLUDED.at)"
        <> set_excluded(session_client_cols)
        <> ", close_reason = coalesce(meter.session.close_reason, EXCLUDED.close_reason)",
    ),
    insert(
      "meter.statement (request_id, stmt_ix, at, database, command, ok, rows, datarow_bytes, response_bytes, exec_us)",
      stmt_rows,
      " ON CONFLICT DO NOTHING",
    ),
    insert(
      "meter.cpu_sample (at, node, interval_ms, scope, component, tenant, cpu_us, cpu_us_approx_by_reductions)",
      cpu_rows,
      " ON CONFLICT DO NOTHING",
    ),
    insert(
      "meter.wal_sample (at, node, interval_ms, wal_bytes, unattributed_bytes)",
      wal_rows,
      " ON CONFLICT DO NOTHING",
    ),
    insert(
      "meter.conn_sample (at, node, interval_ms, lent, idle, third, listen, client_sessions, queued, auth, internal, unanswered, core_sessions, core_source, core_at)",
      conn_rows,
      " ON CONFLICT DO NOTHING",
    ),
    insert(
      "meter.gap (at, node, source, kind, lost_rows, reason, first_lost_at, last_lost_at)",
      gap_rows,
      "",
    ),
  ]
}

/// 1 つの INSERT … ON CONFLICT DO UPDATE に同じ id を 2 度入れると Postgres が断る(21000)。先の 1 行だけ残す
fn uniq(rows: List(Row)) -> List(Row) {
  let #(out, _) =
    list.fold(rows, #([], dict.new()), fn(acc, r) {
      let #(o, seen) = acc
      let id = gt(r, "id")
      case dict.has_key(seen, id) {
        True -> acc
        False -> #([r, ..o], dict.insert(seen, id, True))
      }
    })
  list.reverse(out)
}

fn set_excluded(cols: String) -> String {
  cols
  |> string.split(",")
  |> list.map(string.trim)
  |> list.filter(fn(c) { c != "" })
  |> list.map(fn(c) { ", " <> c <> " = EXCLUDED." <> c })
  |> string.concat
}

fn insert(target: String, rows: List(String), tail: String) -> String {
  case rows {
    [] -> ""
    _ ->
      "INSERT INTO "
      <> target
      <> " VALUES "
      <> string.join(rows, ",")
      <> tail
      <> ";"
  }
}

/// 取引の行(先に INSERT した)へ借りの時間を足す。同じ batch では行の INSERT の後に流す。行が無ければ何も足さない
/// (data_error で batch を割った時は、新しい側の半分を先に書くので、足しが行より先に流れて借りの時間が抜けうる。行は抜けない)
fn lease_update(rows: List(String)) -> String {
  case rows {
    [] -> ""
    _ ->
      "UPDATE meter.request AS r SET lease_us = v.l, return_us = v.rt FROM (VALUES "
      <> string.join(rows, ",")
      <> ") AS v(id, l, rt) WHERE r.request_id OPERATOR(pg_catalog.=) v.id;"
  }
}

fn lease_values(r: Row) -> String {
  "("
  <> q(gt(r, "id"))
  <> ","
  <> n(gto(r, "lease_us"))
  <> "::bigint,"
  <> n(gto(r, "return_us"))
  <> "::bigint)"
}

fn screen_cells(r: Row) -> String {
  string.join([q(gt(r, "screen")), q(gt(r, "sha256"))], ",")
}

fn idp_cells(r: Row) -> String {
  string.join([q(gt(r, "principal")), q(gt(r, "client"))], ",")
}

fn client_values(self: Dynamic, r: Row) -> String {
  "("
  <> string.join([q(gt(r, "id")), ts(gi(r, "at_us"))], ",")
  <> ","
  <> client_cells(
    self,
    gt(r, "client_status"),
    gt(r, "client_result"),
    gt(r, "client_total_us"),
    gt(r, "forwarded_to"),
  )
  <> ")"
}

fn client_cells(
  self: Dynamic,
  status: Dynamic,
  result: Dynamic,
  total_us: Dynamic,
  to: Dynamic,
) -> String {
  string.join([q(self), n(status), q(result), n(total_us), q(to)], ",")
}

fn exec_cells(r: Row) -> String {
  let tenant = fn(key) {
    case gt(r, "tenant") == d(True) {
      True -> q(gt(r, key))
      False -> "NULL"
    }
  }
  string.join(
    [
      q(gt(r, "id")),
      ts(gi(r, "at_us")),
      q(meter_self()),
      q(gt(r, "forwarded_from")),
      bool(gt(r, "authed")),
      tenant("database"),
      tenant("role"),
      q(kind(gt(r, "kind"))),
      n(gt(r, "statements")),
      n(gt(r, "statements_done")),
      n(gt(r, "status")),
      q(gt(r, "result")),
      q(empty(gt(r, "sqlstate"))),
      q(empty(gt(r, "limit_hit"))),
      n(gt(r, "queue_us")),
      n(gt(r, "connect_us")),
      n(gt(r, "exec_us")),
      n(gt(r, "total_us")),
      bool(gt(r, "new_conn")),
      n(gt(r, "cpu_ns")),
      q(src_name(gt(r, "cpu_src"))),
      n(gt(r, "request_bytes")),
      n(gt(r, "rows")),
      n(gt(r, "datarow_bytes")),
      n(gt(r, "response_bytes")),
      n(gt(r, "heap_bytes")),
      n(gto(r, "write_bytes")),
      n(gto(r, "wal_bytes")),
      n(gto(r, "pages")),
      n(gto(r, "wal_fpi")),
      int.to_string(du(gto(r, "pages"), gto(r, "wal_bytes"), gto(r, "wal_fpi"))),
      // 核の接続を借りてから返すまでと、返す時の後始末(便 C1。HTTP の /sql・/v2・TCP の全部)
      n(gto(r, "lease_us")),
      n(gto(r, "return_us")),
      // 流れた接続の種類(便 D2a。/sql だけ。/v2・TCP は D2b が足すまで NULL)
      q(gto(r, "lane")),
    ],
    ",",
  )
}

// ---------------------------------------------------------------- DU(便 f0)
// 1 要求(HTTP 1 回・対話の口の取引 1 つ)の DU。tech _drafts/dleam/14-billing-unit/unit.v0.md の「実測の後の式」:
//   max(1, ceil(ページ ÷ 128) + ceil(max(0, WAL の byte − FPI の件数 × 8192) ÷ 2048))
// 値は infra/du.env(DLEAM_DU_PAGES・DLEAM_DU_WAL_BYTES・DLEAM_DU_FPI_BYTES)と同じ。替えたら両方(dleam_meter_test が突き合わせる)。
// 応答の byte は入れない(列 response_bytes・GENERATED の units は記録として残る)。
// 読めなかった項は 0 として数える(kill・接続を止めた・統計が取れない:客に多く請求する向きに倒さない)。WAL の項は
// WAL と FPI の両方が読めたときだけ数える(FPI が分からないまま WAL を数えると FPI の分を取りすぎる)。どちらも読めなければ最小の 1

pub fn du(pages: Dynamic, wal: Dynamic, fpi: Dynamic) -> Int {
  let read = case is_int(pages) && to_int(pages) > 0 {
    True -> ceil_div(to_int(pages), du_pages)
    False -> 0
  }
  let write = case is_int(wal) && is_int(fpi) {
    True ->
      ceil_div(
        int.max(0, to_int(wal) - to_int(fpi) * du_fpi_bytes),
        du_wal_bytes,
      )
    False -> 0
  }
  int.max(1, read + write)
}

fn ceil_div(a: Int, b: Int) -> Int {
  { a + b - 1 } / b
}

/// 上限で切った要求の応答に書く DU(便 f0 r3、server.gleam の request_du)。Gleam の Option(Int):{some, Du} | none。
/// 要求ごとの atomics は、クエリのプロセスでは dleam_phase に、handler では spawn_limited が stash_context で置いた ctx に在る。
/// 接続のプロセスが終わりまで受け(S_END)、ページの差が読めたときだけ出す。分からなければ none(応答に欄を出さない。記録は 1)
pub fn request_du() -> Option(Int) {
  let ctx: Result(Dynamic, Nil) = case pd_get(k("dleam_phase")) {
    Ok(c) ->
      case is_reference(c) {
        True -> Ok(c)
        False -> req_ctx()
      }
    Error(_) -> req_ctx()
  }
  case ctx {
    Error(_) -> None
    Ok(c) ->
      case atomics_get(c, s_end), atomics_get(c, s_pages) {
        1, p if p > 0 ->
          Some(du(
            d(p - 1),
            opt1(atomics_get(c, s_wal)),
            opt1(atomics_get(c, s_fpi)),
          ))
        _, _ -> None
      }
  }
}

fn req_ctx() -> Result(Dynamic, Nil) {
  case pd_get(k("dleam_req")) {
    Ok(r) -> dict.get(r, k("ctx")) |> result.replace_error(Nil)
    Error(_) -> Error(Nil)
  }
}

fn ws_values(r: Row) -> String {
  "("
  <> exec_cells(r)
  <> ","
  <> string.join(
    [
      q(gt(r, "interface")),
      q(gt(r, "session_id")),
      n(gt(r, "round_trips")),
      n(gt(r, "idle_us")),
    ],
    ",",
  )
  <> ")"
}

fn session_values(r: Row) -> String {
  "("
  <> string.join(
    [
      q(gt(r, "id")),
      ts(gi(r, "at_us")),
      ts(gi(r, "closed_at_us")),
      q(meter_self()),
      q(gt(r, "forwarded_from")),
      bool(gt(r, "authed")),
      q(gt(r, "database")),
      q(gt(r, "role")),
      n(gt(r, "connect_us")),
      n(gt(r, "backend_cpu_ns")),
      n(gt(r, "bytes_in")),
      n(gt(r, "bytes_out")),
      n(gt(r, "transactions")),
      n(gt(r, "round_trips")),
      q(gt(r, "close_reason")),
      q(empty(gt(r, "limit_hit"))),
      n(gt(r, "reductions")),
      n(gto(r, "queue_us")),
    ],
    ",",
  )
  <> ")"
}

fn session_client_values(self: Dynamic, r: Row) -> String {
  "("
  <> string.join(
    [
      q(gt(r, "id")),
      ts(gi(r, "at_us")),
      q(self),
      q(gt(r, "forwarded_to")),
      ts(gi(r, "client_closed_at_us")),
      n(gt(r, "relayed_in")),
      n(gt(r, "relayed_out")),
      q(gto(r, "close_reason")),
    ],
    ",",
  )
  <> ")"
}

fn kind(v: Dynamic) -> Dynamic {
  case v == d(k("none")) {
    True -> d(bits("none"))
    False -> v
  }
}

fn src_name(v: Dynamic) -> Dynamic {
  case v == d(k("none")) {
    True -> undef()
    False -> d(atom_to_binary(atom.cast_from_dynamic(v)))
  }
}

fn empty(v: Dynamic) -> Dynamic {
  case v == d(<<>>) {
    True -> undef()
    False -> v
  }
}

fn stmt_values(r: Row, s: Row) -> String {
  "("
  <> string.join(
    [
      q(gt(r, "id")),
      n(gt(s, "ix")),
      ts(gi(r, "at_us")),
      q(gt(r, "database")),
      q(gt(s, "command")),
      bool(gt(s, "ok")),
      n(gt(s, "rows")),
      n(gt(s, "bytes")),
      n(gt(s, "json_bytes")),
      n(gt(s, "us")),
    ],
    ",",
  )
  <> ")"
}

fn cpu_values(row: Row) -> String {
  "("
  <> string.join(
    [
      ts(gi(row, "at_us")),
      q(gt(row, "node")),
      n(gt(row, "interval_ms")),
      q(gt(row, "scope")),
      q(gt(row, "component")),
      q(gt(row, "tenant")),
      n(gto(row, "cpu_us")),
      n(gto(row, "cpu_us_approx_by_reductions")),
    ],
    ",",
  )
  <> ")"
}

fn wal_values(row: Row) -> String {
  "("
  <> string.join(
    [
      ts(gi(row, "at_us")),
      q(gt(row, "node")),
      n(gt(row, "interval_ms")),
      n(gt(row, "wal_bytes")),
      n(gt(row, "unattributed_bytes")),
    ],
    ",",
  )
  <> ")"
}

/// 核の session の数は書く時点で数える(core_at)。核の台では核の全テナントの席の数(読みだけの GUC dleam.core_sessions の
/// seat、K5)を meter.core_seat() で読む(便 C6、設計 D1 v1 の 3.3。素の PG では NULL)。核の GUC は superuser だけが
/// 読めるので meter.core_seat() も superuser の持ち物の SECURITY DEFINER(便 C6r2、K5r2)。読めなければ
/// superuser の持ち物の SECURITY DEFINER の関数 meter.core_client_backends()(infra/meter/dleam_meter.sql の末尾)。
/// 書き手の role(dleam_meter)は pg_read_all_stats を持たないので、自分で pg_stat_activity を読むと他の role の backend の行は
/// backend_type が NULL になり、書き手自身の backend しか数えない(柏木 C1r2 ゲート 2 の P1-1)
fn conn_values(row: Row) -> String {
  "("
  <> string.join(
    [
      ts(gi(row, "at_us")),
      q(gt(row, "node")),
      n(gt(row, "interval_ms")),
      n(gt(row, "lent")),
      n(gt(row, "idle")),
      n(gt(row, "third")),
      n(gt(row, "listen")),
      n(gt(row, "client_sessions")),
      n(gt(row, "queued")),
      n(gto(row, "auth")),
      n(gto(row, "internal")),
      n(gto(row, "unanswered")),
      "COALESCE(meter.core_seat(), meter.core_client_backends())",
      "CASE WHEN meter.core_seat() IS NULL THEN 'pg_stat_activity' ELSE 'core_seat' END",
      "now()",
    ],
    ",",
  )
  <> ")"
}

fn gap_values(
  node: Dynamic,
  key: #(Atom, Dynamic),
  v: #(Int, Int, Int),
) -> String {
  let #(kind, reason) = key
  let #(count, first, last) = v
  "("
  <> string.join(
    [
      ts(system_time(k("microsecond"))),
      q(node),
      q(d(bits("front"))),
      q(d(atom_to_binary(kind))),
      int.to_string(count),
      q(reason),
      ts(first),
      ts(last),
    ],
    ",",
  )
  <> ")"
}

/// 文字の値。NUL は simple query の文を途中で切り(後ろが構文の誤りになって書き込みが詰まる)、UTF-8 でない byte は
/// Postgres が 22021 で断る。どちらも含む値は、印字できる ASCII 以外を ? に替えて書く
pub fn q(v: Dynamic) -> String {
  case is_atom(v) {
    True ->
      case atom_name(v) {
        "undefined" | "null" -> "NULL"
        s -> quote(bits(s))
      }
    False -> quote(coerce(v))
  }
}

fn quote(bin: BitArray) -> String {
  // 元の binary:replace(…, [global])。string.replace(grapheme 単位)は ' + U+0301 の ' を二重にしない
  "'" <> binary_replace(clean(bin), "'", "''", [k("global")]) <> "'"
}

fn clean(bin: BitArray) -> String {
  case has_nul(bin) {
    True -> mask(bin, <<>>)
    False ->
      case bit_array.to_string(bin) {
        Ok(s) -> s
        Error(_) -> mask(bin, <<>>)
      }
  }
}

fn has_nul(b: BitArray) -> Bool {
  case b {
    <<0, _:bytes>> -> True
    <<_, rest:bytes>> -> has_nul(rest)
    _ -> False
  }
}

fn mask(b: BitArray, acc: BitArray) -> String {
  case b {
    <<c, rest:bytes>> ->
      case c >= 0x20 && c < 0x7f {
        True -> mask(rest, <<acc:bits, c>>)
        False -> mask(rest, <<acc:bits, 63>>)
      }
    _ -> {
      let assert Ok(s) = bit_array.to_string(acc)
      s
    }
  }
}

fn n(v: Dynamic) -> String {
  case is_undef(v) {
    True -> "NULL"
    False -> int.to_string(to_int(v))
  }
}

fn bool(v: Dynamic) -> String {
  case v == d(True) {
    True -> "true"
    False -> "false"
  }
}

fn ts(us: Int) -> String {
  "'"
  <> charlist.to_string(
    rfc3339(us, [
      d(#(k("unit"), k("microsecond"))),
      d(#(k("offset"), lst("Z"))),
    ]),
  )
  <> "'"
}

// ---------------------------------------------------------------- worker(DB に触る)

fn worker_init() -> Nil {
  process_flag(k("trap_exit"), True)
  worker_loop(undef(), undef())
}

fn worker_loop(conn: Dynamic, current: Dynamic) -> Nil {
  case worker_receive(conn) {
    WWrite(from, ref, target, conf, sql) -> {
      pd_put(k("dleam_meter_writing"), #(from, ref))
      let #(conn1, current1, result) = write(conn, current, target, conf, sql)
      let _: Result(Dynamic, Nil) = pd_erase(k("dleam_meter_writing"))
      send_to(from, d(#(k("written"), ref, result)))
      worker_loop(conn1, current1)
    }
    ExitConn -> worker_loop(undef(), undef())
    ExitOther -> worker_loop(conn, current)
  }
}

fn ignore_any(_a: a) -> Nil {
  Nil
}

/// 持っていた接続が相手に閉じられていた(核の session の上限、dleam_pgconn。便 Tx)時は、繋ぎ直して 1 度だけ書き直す。閉じられた
/// session の書きは巻き戻っている(1 回の simple query は 1 つの取引)。繋いだばかりの接続の落ちと、2 度目の落ちは今までどおり
/// 呼び手へ返す(batch を溜め直して次の flush で書く)。書き直しは繋いだばかりの接続で走るので、それがまた落ちても書き直さない
pub fn write(
  conn: Dynamic,
  current: Dynamic,
  target: Row,
  conf: Conf,
  sql: Dynamic,
) -> #(Dynamic, Dynamic, Dynamic) {
  let name = gt(target, "name")
  let held = is_pid(conn) && current == name
  case ensure_conn(conn, current, target, conf) {
    Ok(c) -> {
      // 書き手(gen_server)へ接続を知らせる:締め切りの CancelRequest の宛先(便 C6)
      case pd_get_pair(k("dleam_meter_writing")) {
        Ok(#(from, ref)) -> {
          send_to(from, d(#(k("writing"), ref, c)))
          Nil
        }
        Error(_) -> Nil
      }
      let outcome = case try_call(fn() { epgsql_squery(c, sql) }) {
        Ok(res) ->
          case failed(res) {
            None -> Fine
            Some(e) -> Failed(e, e)
          }
        Error(#(class, reason)) -> Failed(d(#(class, reason)), reason)
      }
      case outcome {
        Fine -> #(c, name, d(ok_atom()))
        // 締め切りの CancelRequest で止めた書き(57014)。接続は生きていて取引は巻き戻っている:接続を持ち続け、
        // 次の書きに使う(閉じて開き直すと、閉じた backend の終わりを待たずに 2 本目を開きうる。便 C6)
        Failed(err, why) ->
          case pg_code(err) == Ok(bits("57014")) {
            True -> #(c, name, d(Error(err)))
            False -> {
              let gone = pgconn_gone(c, why)
              try_call(fn() { epgsql_close(c) })
              case held && gone {
                True -> write(undef(), undef(), target, conf, sql)
                False -> #(undef(), undef(), d(Error(err)))
              }
            }
          }
      }
    }
    Error(reason) -> #(undef(), undef(), d(Error(reason)))
  }
}

@external(erlang, "dleam_meter_ffi", "pd_get")
fn pd_get_pair(key: Atom) -> Result(#(Dynamic, Dynamic), Nil)

fn failed(res: Dynamic) -> Option(Dynamic) {
  case tuple_tag_size(res, "error", 2) {
    True -> Some(element(2, res))
    False ->
      case is_tuple(res) || is_atom(res) {
        True -> None
        False -> {
          let items: List(Dynamic) = coerce(res)
          list.find_map(items, fn(i) {
            case tuple_tag_size(i, "error", 2) {
              True -> Ok(element(2, i))
              False -> Error(Nil)
            }
          })
          |> option.from_result
        }
      }
  }
}

pub fn ensure_conn(
  conn: Dynamic,
  name: Dynamic,
  target: Row,
  conf: Conf,
) -> Result(Dynamic, Dynamic) {
  case is_pid(conn) && dict.get(target, k("name")) == Ok(name) {
    True -> Ok(conn)
    False -> {
      let host = gt(target, "host")
      let user = gt(conf, "user")
      let pass = gt(conf, "password")
      let db = gt(conf, "database")
      case is_pid(conn) {
        True -> {
          try_call(fn() { epgsql_close(conn) })
          Nil
        }
        False -> Nil
      }
      let port = gto_or(target, "port", d(5432))
      // startup の `_dleam.hold=1`(便 C6、設計 D1 v1 の 4.2 の 3):核はこの項のある session を 120 秒で切らない
      // (WBX_HOLD_SESSION_LIMIT_S)。見張り・台帳と同じ dleam_hold:epgsql_app_name/1 で足す(便 C5 と C6 の 2 つの道を 1 つに、便 CY)
      let base =
        row_of([
          #("port", port),
          #("database", d(binary_to_list(coerce(db)))),
          #("timeout", d(2000)),
          #("codecs", d([])),
          #("application_name", hold_app_name(lst("dleam-meter"))),
        ])
      let opts = case tuple_tag_size(host, "local", 2) {
        True ->
          case dict.get(target, k("tcp_opts")) {
            Ok(t) -> dict.insert(base, k("tcp_opts"), t)
            Error(_) -> base
          }
        False ->
          put_all(base, [
            #("ssl", d(True)),
            #("ssl_opts", d([#(k("verify"), k("verify_none"))])),
          ])
      }
      case
        try_call(fn() {
          epgsql_connect(host, binary_to_list(coerce(user)), pass, opts)
        })
      {
        Ok(res) ->
          case tuple_tag_size(res, "ok", 2) {
            True -> {
              let c = element(2, res)
              // 自分の台の核への接続なら台の予算 N に数える(書き手・DU の読み。便 CY、設計 D1 4.1)
              pool_internal_open(c, target)
              // 記録は同期の受け手を待たない。待たせると、受け手が居ない間に書き込みが止まって未送の batch が溜まり、
              // 書き込みの backend も SyncRep の待ちに残る(接続を閉じても待ちは解けない)。受け手に届く前に primary が
              // 落ちたときに失う記録は、直近の flush 1 回分まで
              let r = epgsql_squery(c, "SET synchronous_commit = local")
              case tuple_tag_size(r, "ok", 3) {
                True -> Ok(c)
                False -> {
                  try_call(fn() { epgsql_close(c) })
                  Error(d(#(k("set_synchronous_commit"), r)))
                }
              }
            }
            False -> Error(element(2, res))
          }
        Error(#(_, reason)) -> Error(reason)
      }
    }
  }
}

// ---------------------------------------------------------------- 起動の時の列の確かめ

/// meter.session に前段が書く列と、meter.request の IdP の道の列(principal・client。remote 便)・画面の道の列・DU の列
/// (pages・wal_fpi・du。便 f0)と、Free の 1 日の DU の上限の view meter.du_over(limits 便。書き手の role に SELECT)が揃って
/// いるか(前段が起きるときに 1 回。dleam_ffi の start_backend)。meter.request の 2 列は、書き手の role が UPDATE できることまで見る
/// (回した要求の ON CONFLICT の UPDATE。GRANT が無いと 42501 で batch が溜め直され続ける、remote/verify R10)。台を順に試し、
/// 最初に答えた台で決める(standby でも schema は primary と同じ)。ok | {missing, [表.列]} | {unreachable, 理由}
pub fn check_schema(pgs: List(Row), conf: Conf) -> Dynamic {
  let cols = fn(s) {
    s |> string.split(",") |> list.map(fn(c) { string.trim(c) })
  }
  let session =
    cols(
      "session_id, at, "
      <> session_cols
      <> ", "
      <> session_client_cols
      <> ", close_reason",
    )
    |> list.map(fn(c) { "meter.session." <> c })
  let request =
    cols(
      idp_cols
      <> ", "
      <> screen_cols
      <> ", pages, wal_fpi, du, lease_us, return_us, lane",
    )
    |> list.map(fn(c) { "meter.request." <> c })
  // Free の 1 日の DU の上限(limits 便、dleam_du_cap):view meter.du_over を書き手の role が読めること
  let du_cap = ["meter.du_over.tenant"]
  // 台の数の採り(便 C1):meter.conn_sample に書き手の role が INSERT できること
  // と、核の session の数の関数 meter.core_client_backends() を EXECUTE できること(便 C1r3)
  let conn_sample = [
    "meter.conn_sample.core_sessions",
    "meter.core_client_backends()",
    // 前段の側の数えと核の席の数(便 C6)
    "meter.conn_sample.auth",
    "meter.conn_sample.internal",
    "meter.conn_sample.unanswered",
    "meter.conn_sample.core_source",
    "meter.core_seat()",
  ]
  let want =
    list.flatten([session, request, du_cap, conn_sample])
    |> list.sort(string.compare)
    |> list.unique
  check_schema_loop(pgs, conf, want, d(k("none")))
}

fn check_schema_loop(
  pgs: List(Row),
  conf: Conf,
  want: List(String),
  why: Dynamic,
) -> Dynamic {
  case pgs {
    [] -> d(#(k("unreachable"), why))
    [pg, ..rest] ->
      case
        ensure_conn(
          undef(),
          undef(),
          dict.insert(pg, k("name"), d(k("schema_check"))),
          conf,
        )
      {
        Ok(c) -> {
          let query =
            "SELECT 'meter.' || c.relname::text || '.' || a.attname::text "
            <> "FROM pg_catalog.pg_attribute a JOIN pg_catalog.pg_class c ON c.oid = a.attrelid "
            <> "WHERE (a.attrelid = pg_catalog.to_regclass('meter.session') "
            <> "OR (a.attrelid = pg_catalog.to_regclass('meter.request') "
            <> "AND pg_catalog.has_column_privilege(a.attrelid, a.attnum, 'UPDATE')) "
            <> "OR (a.attrelid = pg_catalog.to_regclass('meter.du_over') "
            <> "AND pg_catalog.has_table_privilege(a.attrelid, 'SELECT')) "
            <> "OR (a.attrelid = pg_catalog.to_regclass('meter.conn_sample') "
            <> "AND pg_catalog.has_table_privilege(a.attrelid, 'INSERT'))) "
            <> "AND a.attnum > 0 AND NOT a.attisdropped "
            // 核の session の数の関数(便 C1r3):書き手の role が EXECUTE できること
            <> "UNION ALL SELECT 'meter.core_client_backends()' "
            <> "WHERE pg_catalog.has_function_privilege(pg_catalog.to_regprocedure('meter.core_client_backends()'), 'EXECUTE') "
            // 核の席の数(便 C6)
            <> "UNION ALL SELECT 'meter.core_seat()' "
            <> "WHERE pg_catalog.has_function_privilege(pg_catalog.to_regprocedure('meter.core_seat()'), 'EXECUTE')"
          let res = try_call(fn() { epgsql_squery(c, query) })
          try_call(fn() { epgsql_close(c) })
          case res {
            Ok(r) ->
              case tuple_tag_size(r, "ok", 3) {
                True -> {
                  let rows: List(Dynamic) = coerce(element(3, r))
                  let have =
                    list.map(rows, fn(row) {
                      let assert Ok(s) =
                        bit_array.to_string(coerce(element(1, row)))
                      s
                    })
                  case list.filter(want, fn(w) { !list.contains(have, w) }) {
                    [] -> d(ok_atom())
                    missing -> d(#(k("missing"), list.map(missing, lst)))
                  }
                }
                False -> check_schema_loop(rest, conf, want, r)
              }
            Error(#(class, reason)) ->
              check_schema_loop(rest, conf, want, d(#(class, reason)))
          }
        }
        Error(reason) -> check_schema_loop(rest, conf, want, reason)
      }
  }
}

// ---------------------------------------------------------------- 台の数の採り(meter.conn_sample、便 C1)
// 前段の池の核の接続(貸している・遊んでいる・借りの待ち)と client の session の数。池に 1 つずつ問うので、書き手の
// プロセスを止めないよう別のプロセスで数えて cast で返す(数えられなければ行を書かない)。内の接続は書き手の worker も含めて
// dleam_pool の registry が数える(便 CY)
fn conn_sample() -> Nil {
  let self = meter_self()
  spawn_(fn() {
    case try_call(fn() { conn_row(self) }) {
      Ok(row) -> {
        gs_cast(k("dleam_meter"), d(#(k("cpu"), row)))
        Nil
      }
      Error(_) -> Nil
    }
  })
  Nil
}

fn conn_row(self: Dynamic) -> Row {
  // stats が 1 秒で返らなかった池は数えに足せない:その数を unanswered に出す(便 C6、設計 D1 v1 の 3.2。塞がった池の lent は見えない)
  let #(idle, lent, queued, unanswered) =
    list.fold(pool_stats(), #(0, 0, 0, 0), fn(acc, e) {
      let #(ai, ab, aw, au) = acc
      case is_tuple(e) && tuple_size(e) == 2 && is_map(element(2, e)) {
        True -> {
          let m: Row = coerce(element(2, e))
          case
            dict.has_key(m, k("idle"))
            && dict.has_key(m, k("busy"))
            && dict.has_key(m, k("waiting"))
          {
            True -> #(
              ai + gi(m, "idle"),
              ab + gi(m, "busy"),
              aw + gi(m, "waiting"),
              au,
            )
            False -> #(ai, ab, aw, au + 1)
          }
        }
        False -> #(ai, ab, aw, au + 1)
      }
    })
  let counts = ws_reg_counts()
  // 認証の backend・内の接続は台の予算 N の数えと同じ所(dleam_pool の registry)から読む(便 CY)。registry が答えなければ NULL
  let pc = pool_counts()
  let pool: Row = case is_map(pc) {
    True -> coerce(pc)
    False -> dict.new()
  }
  row_of([
    #("table", d(k("conn_sample"))),
    #("at_us", d(system_time(k("microsecond")))),
    #("node", self),
    #("interval_ms", d(conn_sample_ms)),
    #("lent", d(lent)),
    #("idle", d(idle)),
    #("third", third_count()),
    #("listen", listen_count()),
    // 台の上限の鍵 node の数(認証が通って枠を取った TCP・/v2 の session。待っている物は数えない)
    #("client_sessions", d(result.unwrap(dict.get(counts, k("node")), 0))),
    #("queued", d(queued)),
    #("unanswered", d(unanswered)),
    // 認証の backend:台の予算 N から取った認証の 1 本を持つ session の数(DDL の role の TCP の持ち手は除く)
    #("auth", gto(pool, "auth")),
    // 内の接続:見張り・WAL の見張り・計量の書き手・DU の読み・台帳が自分の台の核へ開いた epgsql の接続(台の予算 N に数わる物)
    #("internal", gto(pool, "internal")),
  ])
}

// ---------------------------------------------------------------- BEAM の中の書き手の分(近似)

fn beam_sample(st: St) -> St {
  let rt1 = statistics(k("runtime")).0
  let red1 = statistics(k("reductions")).0
  let mine1 = mine_reductions(st)
  let drt = int.max(0, rt1 - st.beam.runtime)
  let dred = int.max(1, red1 - st.beam.reductions)
  let dmine = int.max(0, mine1 - st.beam.mine)
  let approx =
    float.round(int.to_float(drt * 1000 * dmine) /. int.to_float(dred))
  let row =
    row_of([
      #("at_us", d(system_time(k("microsecond")))),
      #("node", meter_self()),
      #("interval_ms", d(beam_sample_ms)),
      #("scope", d(bits("beam"))),
      #("component", d(bits("meter-writer"))),
      #("tenant", undef()),
      #("cpu_us_approx_by_reductions", d(approx)),
    ])
  St(
    ..st,
    beam: Beam(runtime: rt1, reductions: red1, mine: mine1),
    cpus: [row, ..st.cpus],
    n: st.n + 1,
  )
}

fn mine_reductions(st: St) -> Int {
  one_reductions(process.self())
  + case st.worker {
    None -> 0
    Some(w) -> one_reductions(w)
  }
}

fn one_reductions(pid: Pid) -> Int {
  let r = process_info(pid, k("reductions"))
  case tuple_tag_size(r, "reductions", 2) {
    True -> to_int(element(2, r))
    False -> 0
  }
}
