//// 1 テナントの書き込みで、台の disk の帯域を埋めさせない(便 dleam-guard、裁定 r4-1・r4-2)。
////
//// 量は 2 つに分ける。
//// - テナントの速さの枠(`rate`・`burst`、テナント(database)ごとの token bucket)は、要求が出した WAL の正確な値で
////   引く。プールの接続は (database, role) 専用なので、接続の backend の統計(pg_stat_get_backend_wal)の要求の前後の
////   差が、そのテナントが出した WAL そのもの(配らない)。前後の値は要求の流れの中で前段が読む(dleam_pg_text の
////   wal_stats。終わりの問いの前に統計を書き切らせる)。終わった要求は unwatch でその値を渡し、見張りはそれを枠から
////   引く。負になったテナントは、0 に戻るまで次の要求を 503 + Retry-After で断る(認証の後、dleam_exec)。
////   前段の外の backend(autovacuum・checkpointer・管理の経路)の WAL は誰にも付かない
//// - 1 要求の上限(`max_bytes` = 設定の max_wal_bytes)は、実行中に切るために、台の WAL を配った値で見る
////   (backend の統計は文の終わりまで増えない、矛盾 1)。見張りは `interval_ms` ごとに 1 文で
////     - 台の WAL の位置と、前の読みからの間に入った segment の切り替えの詰め物(archive_timeout・pg_switch_wal()。
////       infra/guard/dleam_guard.sql の wal_position。詰め物は file に書かれない頁で見分ける。見分けられるのは書いた
////       位置の手前だけなので、segment の境が書いた位置の先にある間は、書いた位置までを配る)
////     - 見張っている要求の backend の write_bytes(記録だけ)
////     - 前段の外で WAL を出しうる process(autovacuum の worker・background worker・手すきでない client backend)
////   を読み、LSN の差から詰め物を除いた量を、その間に走っていた前段の要求すべて(読みだけの要求も、間の途中で
////   終わった要求も)と前段の外の process に、CPU の差(/proc/<pid>/schedstat)の比で配る。前段の外の分は誰にも
////   付けない。配った合計が上限を超え、文が走っている間(phase = running)なら cancel を送る。取引は Postgres が
////   巻き戻す。cancel を送った接続はプールへ戻さず閉じる。前段は 400 / 54000、記録は limit_hit = wal_bytes
//// - 流れ on(dleam.wal_streams)の台では、テナントの database の WAL は G でなくその database が載る流れに出る(PostGIS の
////   CREATE EXTENSION なら 99%。便 dleam-ext-rollout-guard)。上の LSN の差(G)に加えて、流れごと(1 = 共有、2〜 = database の
////   番号)の書いた記録の累計(infra/guard/dleam_guard.sql の wal_streams)の差を、その流れに載る database の前段の要求と
////   前段の外の process(wal_writer_dbs の database で分ける)に同じ CPU の比で配り、要求ごとに G の分と足して上限と比べる。
////   流れ off の台では行が無く、値は今までと同じ。流れ on なのに流れの累計が読めない(口が古い・無い)間は、上限を掛けられない
////   ので、守りの掛かる要求を 503 + Retry-After で断る(緩める側に倒さない)。台の記録(meter.wal_sample)は G のまま
//// - 要求の道筋で見張りを待たない(ゲート 2 r1 の P1-1)。watch・unwatch は cast で、読みは tick だけ。
////   CPU は要求のプロセスが /proc から読んで渡す
//// - 正確な値が無い要求(締め切りで kill・応答が大きすぎて接続を止めた・接続が切れた)は、統計が backend と一緒に
////   消えるので、配った値をテナントの枠に引く(引かないと、kill されるまで書くだけで枠を抜けられる)
//// - 配らなかった分(前段の外の分・詰め物・走っている前段の要求が無かった間)は 10 秒ごとに meter.wal_sample へ
//// - PG の中の速さの上限(`dleam.wal_rate`、dleam_ddl)が効いている database の接続(watch/unwatch の Guarded = false)は、
////   CPU の比で配る台帳には載せるが、速さの枠(503)にも 1 要求の cancel にも掛けない。記録の wal_bytes は同じに書く
//// - 読めない(関数が無い・接続が落ちた・standby)間は数えずに通す(要求は止めない)。状態が替わったときだけ log に出す。
////   流れの累計だけが読めない間は上のとおり断る

import gleam/dict.{type Dict}
import gleam/dynamic.{type Dynamic}
import gleam/dynamic/decode
import gleam/erlang/atom.{type Atom}
import gleam/erlang/process.{type Pid}
import gleam/int
import gleam/list
import gleam/option.{type Option, None, Some}
import gleam/result
import gleam/string

// ---- dleam_ctx.hrl の -define(要求ごとの atomics の slot。使う分だけ写す)
const s_phase = 1

const s_write = 15

const s_wal_hit = 16

const s_wal_alloc = 18

// ---- このモジュールの -define
/// 接続の backend の統計の、前の要求の終わりの値(次の要求の起点):{OsPid, {WAL の byte, FPI の件数, ページ}}(便 f0 で 3 つに)
const max_last = 20_000

const call_ms = 1000

const reconnect_ms = 1000

/// socket の台が recovery の間に、繋ぎ直すまで置く間(release/1)。昇格の後に数えられない間がこれだけ延びる
const standby_reconnect_ms = 500

/// 台の WAL(配った分・配らなかった分)を meter.wal_sample に残す周期
const sample_ms = 10_000

/// 共有の流れ(自分の番号を持たない database が載る)
const shared_stream = 1

// ---- 項の形の橋(Erlang の項を Gleam の型へ渡す。値は変えない)
@external(erlang, "gleam_stdlib", "identity")
fn dyn(a: a) -> Dynamic

@external(erlang, "gleam_stdlib", "identity")
fn coerce(a: a) -> b

fn a(name: String) -> Dynamic {
  dyn(atom.create(name))
}

fn opt_dyn(o: Option(Int)) -> Dynamic {
  case o {
    Some(i) -> dyn(i)
    None -> a("undefined")
  }
}

@external(erlang, "ets", "new")
fn ets_new(name: Atom, opts: List(Dynamic)) -> Dynamic

@external(erlang, "ets", "member")
fn ets_member(table: Atom, key: Dynamic) -> Bool

@external(erlang, "ets", "lookup")
fn ets_lookup(table: Atom, key: Dynamic) -> List(#(Dynamic, Int))

@external(erlang, "ets", "insert")
fn ets_insert(table: Atom, row: row) -> Dynamic

@external(erlang, "ets", "delete")
fn ets_delete(table: Atom, key: Dynamic) -> Dynamic

@external(erlang, "ets", "delete_all_objects")
fn ets_delete_all(table: Atom) -> Dynamic

@external(erlang, "ets", "info")
fn ets_info_size(table: Atom, item: Atom) -> Int

@external(erlang, "dleam_guard_ffi", "lookup_or_empty")
fn ets_lookup_or_empty(table: Atom, key: Dynamic) -> List(#(Dynamic, Dynamic))

@external(erlang, "dleam_guard_ffi", "catch_any")
fn catch_any(f: fn() -> Dynamic) -> Dynamic

@external(erlang, "dleam_guard_ffi", "catch_badarg")
fn catch_badarg(f: fn() -> Dynamic) -> Dynamic

@external(erlang, "dleam_guard_ffi", "connect")
fn pg_connect(
  host: Dynamic,
  user: Dynamic,
  password: Dynamic,
  opts: Dict(Atom, Dynamic),
) -> Result(Dynamic, Dynamic)

@external(erlang, "dleam_guard_ffi", "squery")
fn pg_squery(conn: Dynamic, sql: String) -> Result(Dynamic, Dynamic)

@external(erlang, "epgsql", "squery")
fn pg_squery_raw(conn: Dynamic, sql: String) -> Dynamic

@external(erlang, "epgsql", "close")
fn pg_close(conn: Dynamic) -> Dynamic

@external(erlang, "epgsql_sock", "cancel")
fn pg_cancel(conn: Dynamic) -> Dynamic

@external(erlang, "persistent_term", "get")
fn pt_get(key: Atom, default: Dynamic) -> Dynamic

@external(erlang, "persistent_term", "put")
fn pt_put(key: Atom, value: Dynamic) -> Dynamic

@external(erlang, "erlang", "monotonic_time")
fn monotonic_time(unit: Atom) -> Int

@external(erlang, "erlang", "get")
fn pdict_get(key: Atom) -> Dynamic

@external(erlang, "erlang", "is_reference")
fn is_reference(a: Dynamic) -> Bool

@external(erlang, "erlang", "is_tuple")
fn is_tuple(a: Dynamic) -> Bool

@external(erlang, "erlang", "is_list")
fn is_list(a: Dynamic) -> Bool

@external(erlang, "erlang", "is_binary")
fn is_binary(a: Dynamic) -> Bool

@external(erlang, "erlang", "process_flag")
fn process_flag(flag: Atom, value: Bool) -> Dynamic

@external(erlang, "erlang", "send_after")
fn send_after(ms: Int, to: Pid, msg: Atom) -> Dynamic

@external(erlang, "erlang", "monitor")
fn monitor(kind: Atom, pid: Pid) -> Dynamic

@external(erlang, "erlang", "demonitor")
fn demonitor(mon: Dynamic, opts: List(Atom)) -> Dynamic

@external(erlang, "erlang", "send")
fn send(to: Dynamic, msg: Atom) -> Dynamic

@external(erlang, "unicode", "characters_to_binary")
fn characters_to_binary(l: Dynamic) -> Dynamic

@external(erlang, "erlang", "binary_to_integer")
fn binary_to_integer(b: BitArray) -> Int

@external(erlang, "binary", "split")
fn binary_split(b: BitArray, pattern: BitArray) -> List(BitArray)

@external(erlang, "logger", "error")
fn log_error(fmt: String, args: List(Dynamic)) -> Dynamic

@external(erlang, "logger", "warning")
fn log_warning(fmt: String, args: List(Dynamic)) -> Dynamic

@external(erlang, "logger", "notice")
fn log_notice(fmt: String, args: List(Dynamic)) -> Dynamic

@external(erlang, "atomics", "put")
fn atomics_put(ref: Dynamic, index: Int, value: Int) -> Dynamic

@external(erlang, "atomics", "get")
fn atomics_get(ref: Dynamic, index: Int) -> Int

@external(erlang, "atomics", "compare_exchange")
fn atomics_cas(ref: Dynamic, index: Int, expected: Int, desired: Int) -> Dynamic

@external(erlang, "gen_server", "start_link")
fn gen_server_start_link(
  name: #(Atom, Atom),
  module: Atom,
  args: Dynamic,
  opts: List(Dynamic),
) -> Dynamic

@external(erlang, "gen_server", "cast")
fn gen_server_cast(name: Atom, msg: Cast) -> Dynamic

@external(erlang, "gen_server", "call")
fn gen_server_call(name: Atom, msg: Atom, timeout: Int) -> Dynamic

@external(erlang, "dleam_engine", "get")
fn engine_get() -> Dynamic

@external(erlang, "dleam_cpu", "read_user")
fn cpu_read_user(pid: Int) -> Dynamic

@external(erlang, "dleam_cpu", "read")
fn cpu_read(pid: Int) -> Dynamic

@external(erlang, "dleam_pool", "internal_open")
fn pool_internal_open(conn: Dynamic, target: Dynamic) -> Dynamic

@external(erlang, "dleam_hold", "epgsql_app_name")
fn epgsql_app_name(prefix: List(Int)) -> Dynamic

@external(erlang, "dleam_meter", "enabled")
fn meter_enabled() -> Bool

@external(erlang, "dleam_meter", "wal_sample")
fn meter_wal_sample(ms: Int, wal: Int, unattributed: Int) -> Dynamic

@external(erlang, "maps", "with")
fn maps_with(keys: List(Atom), m: Dynamic) -> Dict(Atom, Dynamic)

// 数(整数か実数)をそのまま erlang の演算で扱う(refill の試験は整数も実数も渡す)
@external(erlang, "erlang", "+")
fn num_add(x: Dynamic, y: Dynamic) -> Dynamic

@external(erlang, "erlang", "-")
fn num_sub(x: Dynamic, y: Dynamic) -> Dynamic

@external(erlang, "erlang", "-")
fn num_neg(x: Dynamic) -> Dynamic

@external(erlang, "erlang", "*")
fn num_mul(x: Dynamic, y: Dynamic) -> Dynamic

@external(erlang, "erlang", "/")
fn num_div(x: Dynamic, y: Dynamic) -> Dynamic

@external(erlang, "erlang", "min")
fn num_min(x: Dynamic, y: Dynamic) -> Dynamic

@external(erlang, "erlang", "max")
fn num_max(x: Dynamic, y: Dynamic) -> Dynamic

@external(erlang, "erlang", "<")
fn num_lt(x: Dynamic, y: Dynamic) -> Bool

@external(erlang, "erlang", ">")
fn num_gt(x: Dynamic, y: Dynamic) -> Bool

@external(erlang, "erlang", "ceil")
fn num_ceil(x: Dynamic) -> Int

// ---- 型
/// 見張っている要求(Erlang 側の #{key, conn, ctx, db, mon, cpu, alloc, wbase, guarded} に当たる)
pub type Entry {
  Entry(
    key: Dynamic,
    conn: Dynamic,
    ctx: Dynamic,
    db: Dynamic,
    mon: Dynamic,
    cpu: Option(Int),
    alloc: Int,
    wbase: Option(Int),
    guarded: Bool,
    cpu_end: Option(Int),
    exact: Option(Int),
  )
}

/// read/3 が置く、この回の流れの累計が読めたか
pub type StreamRead {
  StreamOn
  StreamOff
  StreamLater
  StreamUnread
}

pub type St {
  St(
    conf: Dict(Atom, Dynamic),
    conn: Option(Dynamic),
    retry_at: Int,
    broken: Dynamic,
    watched: Dict(Int, Entry),
    ended: List(Entry),
    buckets: Dict(Dynamic, #(Dynamic, Dynamic)),
    lsn: Option(Int),
    others: Dict(Int, Option(Int)),
    others_db: Dict(Int, Dynamic),
    streams: Dict(Int, Int),
    streams_fn: Bool,
    blind: Bool,
    stream_wal: Int,
    wal: Int,
    unattributed: Int,
    padding: Int,
    sampled_at: Int,
    hits: Int,
    reads: Int,
    read_errors: Int,
    deferred: Int,
    stream_read: Option(StreamRead),
    streams_now: Option(Dict(Int, #(Int, Option(Dynamic)))),
  )
}

/// 要求のプロセスから見張りへの cast(見張りの中だけで読む)
pub type Cast {
  Watch(
    os_pid: Int,
    from: Pid,
    conn: Dynamic,
    ctx: Dynamic,
    db: Dynamic,
    cpu: Option(Int),
    guarded: Bool,
  )
  Unwatch(
    os_pid: Int,
    db: Dynamic,
    wal: Option(Int),
    cpu: Option(Int),
    guarded: Bool,
  )
}

fn tenants() -> Atom {
  atom.create("dleam_guard_tenants")
}

fn last_table() -> Atom {
  atom.create("dleam_guard_last_wal")
}

/// 流れ on の台で流れの累計が読めない間、admit が断る印(tenants の行。database の名は binary なので重ならない)
fn blind_key() -> Atom {
  atom.create("$streams_unread")
}

fn self_name() -> Atom {
  atom.create("dleam_guard")
}

fn conf_get(conf: Dict(Atom, Dynamic), key: String) -> Result(Dynamic, Nil) {
  dict.get(conf, atom.create(key))
}

fn conf_int(conf: Dict(Atom, Dynamic), key: String) -> Int {
  let assert Ok(v) = conf_get(conf, key)
  let assert Ok(i) = decode.run(v, decode.int)
  i
}

fn as_int(d: Dynamic) -> Option(Int) {
  case decode.run(d, decode.int) {
    Ok(i) -> Some(i)
    Error(_) -> None
  }
}

fn now_ms() -> Int {
  monotonic_time(atom.create("millisecond"))
}

/// Conf = #{target => #{host, port, tcp_opts?}, user, password, database, interval_ms, max_bytes, rate, burst, share_by}
/// share_by:配る比の CPU。cpu = schedstat(user + sys、ns。裁定 r3-1)| user_cpu = /proc/<pid>/stat の utime(10ms 刻み)
pub fn start(conf: Dynamic) -> Dynamic {
  let _ =
    ets_new(tenants(), [
      a("named_table"),
      a("public"),
      dyn(#(atom.create("read_concurrency"), True)),
    ])
  let _ =
    ets_new(last_table(), [
      a("named_table"),
      a("public"),
      dyn(#(atom.create("write_concurrency"), True)),
    ])
  let _ = pt_put(atom.create("dleam_guard_on"), dyn(True))
  let m: Dict(Atom, Dynamic) = coerce(conf)
  let share_by = result.unwrap(conf_get(m, "share_by"), a("cpu"))
  let _ = pt_put(atom.create("dleam_guard_share_by"), share_by)
  // callback の module は玄関の dleam_guard(init・handle_* を core へ委譲する)
  gen_server_start_link(
    #(atom.create("local"), self_name()),
    self_name(),
    conf,
    [],
  )
}

pub fn enabled() -> Bool {
  pt_get(atom.create("dleam_guard_on"), dyn(False)) == dyn(True)
}

/// クエリのプロセス側(認証の後):テナントの次の要求を通すか。{ok, nil} | {error, RetryAfterSeconds}
pub fn admit(database: Dynamic) -> Result(Nil, Int) {
  case enabled() && ets_member(tenants(), dyn(blind_key())) {
    True -> Error(1)
    False -> admit_tenant(database)
  }
}

fn admit_tenant(database: Dynamic) -> Result(Nil, Int) {
  case enabled() {
    False -> Ok(Nil)
    True ->
      case ets_lookup(tenants(), database) {
        [#(_, until)] ->
          case retry_after_s(until, now_ms()) {
            0 -> Ok(Nil)
            s -> Error(s)
          }
        _ -> Ok(Nil)
      }
  }
}

fn os_pid(d: Dynamic) -> Option(Int) {
  case as_int(d) {
    Some(p) if p > 0 -> Some(p)
    _ -> None
  }
}

/// クエリのプロセス側:文を送る直前。Ctx は要求ごとの atomics(none なら数えない)。
/// Guarded が false の接続(PG の中の上限が効いている database。dleam_ddl)は、CPU の比で配る台帳には載せるが、
/// 1 要求の WAL の上限の cancel とテナントの速さの枠(503)には掛けない
///
/// 注:watch/3(Guarded = true)は玄関の dleam_guard.erl が /4 へ委譲する
pub fn watch(
  pid: Dynamic,
  conn: Dynamic,
  database: Dynamic,
  guarded: Bool,
) -> Dynamic {
  case os_pid(pid) {
    Some(p) -> {
      let ctx = case enabled() && engine_get() != a("core") {
        True -> pdict_get(atom.create("dleam_phase"))
        False -> dyn(False)
      }
      case is_reference(ctx) {
        True -> {
          let _ =
            gen_server_cast(
              self_name(),
              Watch(p, process.self(), conn, ctx, database, cpu_now(p), guarded),
            )
          a("ok")
        }
        False -> a("ok")
      }
    }
    None -> a("ok")
  }
}

/// 返事を全部受けた後。Wal はこの要求が出した WAL(接続の統計の前後の差)| undefined(読めなかった)
///
/// 注:unwatch/3 も玄関が /4 へ委譲する
pub fn unwatch(
  pid: Dynamic,
  database: Dynamic,
  wal: Dynamic,
  guarded: Bool,
) -> Dynamic {
  case os_pid(pid) {
    Some(p) ->
      case enabled() && engine_get() != a("core") {
        True -> {
          let _ =
            gen_server_cast(
              self_name(),
              Unwatch(p, database, as_int(wal), cpu_now(p), guarded),
            )
          a("ok")
        }
        False -> a("ok")
      }
    None -> a("ok")
  }
}

pub fn stats() -> Dynamic {
  gen_server_call(self_name(), atom.create("stats"), call_ms)
}

/// クエリのプロセス側:温まった接続の統計の起点(前の要求の終わりの値)| undefined(覚えていない)
pub fn last_wal(pid: Dynamic) -> Dynamic {
  case ets_lookup_or_empty(last_table(), pid) {
    [#(_, bytes)] -> bytes
    _ -> a("undefined")
  }
}

/// 要求の終わりの値を覚える(読めなかったら忘れる。起点を誤るより、次の要求で読み直す)。閉じた接続の行は残るので、
/// 数が上限を超えたら全部捨てる(以後の要求は 1 回ずつ読み直す)
pub fn remember_wal(pid: Dynamic, bytes: Dynamic) -> Dynamic {
  case os_pid(pid) {
    Some(p) -> {
      let _ =
        catch_badarg(fn() {
          case is_tuple(bytes) {
            True -> {
              case
                ets_info_size(last_table(), atom.create("size")) >= max_last
              {
                True -> ets_delete_all(last_table())
                False -> dyn(False)
              }
              ets_insert(last_table(), #(p, bytes))
            }
            False -> ets_delete(last_table(), dyn(p))
          }
        })
      a("ok")
    }
    None -> a("ok")
  }
}

// ---------------------------------------------------------------- 計算(試験用に外に出す)

/// {Tokens, AtMs} に経過分を足し(Burst まで)、Bytes を引く。新しい {Tokens, AtMs} を返す
pub fn refill(
  bucket: #(Dynamic, Dynamic),
  now: Dynamic,
  bytes: Dynamic,
  rate: Dynamic,
  burst: Dynamic,
) -> #(Dynamic, Dynamic) {
  let #(tokens, at) = bucket
  let elapsed = num_max(dyn(0), num_sub(now, at))
  let filled =
    num_min(burst, num_add(tokens, num_div(num_mul(rate, elapsed), dyn(1000))))
  #(num_sub(filled, bytes), now)
}

/// 断る残りの秒(切り上げ)。0 = 通す
pub fn retry_after_s(until: Int, now: Int) -> Int {
  case now >= until {
    True -> 0
    False -> { until - now + 999 } / 1000
  }
}

/// Bytes を [{Key, Weight}] に Weight の比で配る(整数、合計は Bytes)。Weight が全部 0 なら等分。端数は重い順に 1 ずつ
pub fn allocate(
  bytes: Int,
  weights: List(#(Dynamic, Int)),
) -> List(#(Dynamic, Int)) {
  case weights {
    [] -> []
    _ -> {
      let ws = case int.sum(list.map(weights, fn(w) { w.1 })) {
        0 -> list.map(weights, fn(w) { #(w.0, 1) })
        _ -> weights
      }
      let sum = int.sum(list.map(ws, fn(w) { w.1 }))
      let floors = list.map(ws, fn(w) { #(w.0, w.1, bytes * w.1 / sum) })
      let left = bytes - int.sum(list.map(floors, fn(f) { f.2 }))
      let ranked = list.sort(floors, fn(x, y) { int.compare(y.1, x.1) })
      let #(_, out) =
        list.fold(ranked, #(left, []), fn(acc, f) {
          let #(l, out) = acc
          case l > 0 {
            True -> #(l - 1, [#(f.0, f.2 + 1), ..out])
            False -> #(l, [#(f.0, f.2), ..out])
          }
        })
      list.reverse(out)
    }
  }
}

// ---------------------------------------------------------------- 見張り

pub fn init(conf: Dynamic) -> Result(St, Nil) {
  let m: Dict(Atom, Dynamic) = coerce(conf)
  let assert Ok(i) = conf_get(m, "interval_ms")
  let assert Ok(interval) = decode.run(i, decode.int)
  // 見張りの接続(epgsql は呼び手に link する)が落ちても、見張り自身は落ちない
  let _ = process_flag(atom.create("trap_exit"), True)
  // 読みは見張る要求が無い間も interval_ms ごと(起点の LSN を新しく保ち、要求の最初の間も配れるように)
  let _ = send_after(interval, process.self(), atom.create("tick"))
  let _ = send_after(sample_ms, process.self(), atom.create("sample"))
  // monotonic の時計は負から始まることがあるので、0 でなく今を起点にする
  let now = now_ms()
  Ok(St(
    conf: m,
    conn: None,
    retry_at: now,
    broken: a("none"),
    // 走っている要求:#{Pid => Entry}
    watched: dict.new(),
    // 前の読みの後に終わった要求(次の読みで最後の分を配ってから捨てる)
    ended: [],
    buckets: dict.new(),
    // 最後に読んだ台の LSN(byte)。None = 起点が無い(起きた直後・読めなかった・standby)
    lsn: None,
    // 前段の外の process(前の読みの時点):#{Pid => Cpu | undefined}
    others: dict.new(),
    // その database の名(wal_writer_dbs が読めた台だけ):#{Pid => Datname}
    others_db: dict.new(),
    // 流れ on の台の、流れごとの累計(前の読み):#{Stream => Bytes}。streams_fn は wal_streams の口がある台か
    streams: dict.new(),
    streams_fn: False,
    blind: False,
    stream_wal: 0,
    // 前の sample からの台の WAL と、そのうち誰にも配らなかった分(詰め物を含む)
    wal: 0,
    unattributed: 0,
    padding: 0,
    sampled_at: now,
    hits: 0,
    reads: 0,
    read_errors: 0,
    deferred: 0,
    stream_read: None,
    streams_now: None,
  ))
}

fn entry_map(e: Entry, ended: Bool) -> Dynamic {
  let base = [
    #(a("key"), e.key),
    #(a("conn"), e.conn),
    #(a("ctx"), e.ctx),
    #(a("db"), e.db),
    #(a("mon"), e.mon),
    #(a("cpu"), opt_dyn(e.cpu)),
    #(a("alloc"), dyn(e.alloc)),
    #(a("wbase"), opt_dyn(e.wbase)),
    #(a("guarded"), dyn(e.guarded)),
  ]
  let all = case ended {
    True ->
      list.append(base, [
        #(a("cpu_end"), opt_dyn(e.cpu_end)),
        #(a("exact"), opt_dyn(e.exact)),
      ])
    False -> base
  }
  dyn(dict.from_list(all))
}

pub fn handle_call(
  _msg: Dynamic,
  _from: Dynamic,
  st: St,
) -> #(Dynamic, Dynamic, St) {
  let stats =
    dict.from_list([
      #(
        a("watched"),
        dyn(dict.map_values(st.watched, fn(_, e) { entry_map(e, False) })),
      ),
      #(a("ended"), dyn(list.map(st.ended, fn(e) { entry_map(e, True) }))),
      #(a("buckets"), dyn(st.buckets)),
      #(a("hits"), dyn(st.hits)),
      #(a("reads"), dyn(st.reads)),
      #(a("read_errors"), dyn(st.read_errors)),
      #(a("deferred"), dyn(st.deferred)),
      #(a("broken"), st.broken),
      #(a("lsn"), opt_dyn(st.lsn)),
      #(a("wal"), dyn(st.wal)),
      #(a("unattributed"), dyn(st.unattributed)),
      #(a("padding"), dyn(st.padding)),
      #(a("others"), dyn(dict.map_values(st.others, fn(_, c) { opt_dyn(c) }))),
      #(a("streams"), dyn(st.streams)),
      #(a("streams_fn"), dyn(st.streams_fn)),
      #(a("blind"), dyn(st.blind)),
      #(a("stream_wal"), dyn(st.stream_wal)),
    ])
  #(a("reply"), dyn(stats), st)
}

pub fn handle_cast(msg: Cast, st: St) -> #(Dynamic, St) {
  case msg {
    Watch(pid, from, conn, ctx, db, cpu, guarded) -> {
      let mon = monitor(atom.create("process"), from)
      let entry =
        Entry(
          key: mon,
          conn: conn,
          ctx: ctx,
          db: db,
          mon: mon,
          cpu: cpu,
          alloc: 0,
          wbase: None,
          guarded: guarded,
          cpu_end: None,
          exact: None,
        )
      #(a("noreply"), St(..st, watched: dict.insert(st.watched, pid, entry)))
    }
    Unwatch(pid, db, wal, cpu, guarded) -> {
      // テナントの枠は正確な値で引く。読めなかった要求は、次の読みで配り終えた値で引く。
      // PG の中の上限が効いている接続(Guarded = false)は枠に引かない
      let st1 = case wal, guarded {
        Some(w), True -> charge(db, w, st)
        _, _ -> st
      }
      case dict.get(st.watched, pid) {
        Ok(e) -> {
          let _ = demonitor(e.mon, [atom.create("flush")])
          let w1 = dict.delete(st.watched, pid)
          #(
            a("noreply"),
            ended(Entry(..e, cpu_end: cpu, exact: wal), St(..st1, watched: w1)),
          )
        }
        // watch を受けていない(watch の後に見張りが起き直した)。正確な値だけ引く
        Error(_) -> #(a("noreply"), st1)
      }
    }
    // 元の `handle_cast(_, St) -> {noreply, St}`:知らない cast は捨てる(見張りは supervisor の下に居ないので落とさない)
    _ -> #(a("noreply"), st)
  }
}

type Info {
  Tick
  Sample
  Down(mon: Dynamic)
  Exit(conn: Dynamic)
  Other
}

fn classify(msg: Dynamic) -> Info {
  let tag = decode.run(msg, atom.decoder())
  case tag {
    Ok(t) ->
      case atom.to_string(t) {
        "tick" -> Tick
        "sample" -> Sample
        _ -> Other
      }
    Error(_) -> {
      let down = {
        use t <- decode.field(0, atom.decoder())
        use mon <- decode.field(1, decode.dynamic)
        use _ <- decode.field(4, decode.dynamic)
        decode.success(#(atom.to_string(t), mon))
      }
      case decode.run(msg, down) {
        Ok(#("DOWN", mon)) -> Down(mon)
        _ -> {
          let exit = {
            use t <- decode.field(0, atom.decoder())
            use c <- decode.field(1, decode.dynamic)
            use _ <- decode.field(2, decode.dynamic)
            decode.success(#(atom.to_string(t), c))
          }
          case decode.run(msg, exit) {
            Ok(#("EXIT", c)) -> Exit(c)
            _ -> Other
          }
        }
      }
    }
  }
}

pub fn handle_info(msg: Dynamic, st0: St) -> #(Dynamic, St) {
  case classify(msg) {
    Tick -> {
      let i = conf_int(st0.conf, "interval_ms")
      let _ = send_after(i, process.self(), atom.create("tick"))
      #(a("noreply"), step(st0))
    }
    Sample -> {
      let _ = send_after(sample_ms, process.self(), atom.create("sample"))
      #(a("noreply"), emit(st0))
    }
    Down(mon) ->
      // クエリのプロセスが unwatch せずに終わった(締め切りの kill・heap の上限)。backend は cancel・close の最中で、
      // 統計は backend と一緒に消える。次の読みで最後の分を配り、配った値をテナントの枠に引く
      case
        list.filter(dict.to_list(st0.watched), fn(pe) { { pe.1 }.mon == mon })
      {
        [#(pid, e)] -> #(
          a("noreply"),
          ended(
            Entry(..e, cpu_end: cpu_now(pid), exact: None),
            St(..st0, watched: dict.delete(st0.watched, pid)),
          ),
        )
        _ -> #(a("noreply"), st0)
      }
    Exit(c) ->
      case st0.conn {
        Some(conn) if conn == c -> #(a("noreply"), lost(St(..st0, conn: None)))
        _ -> #(a("noreply"), st0)
      }
    Other -> #(a("noreply"), st0)
  }
}

fn ended(e: Entry, st: St) -> St {
  St(..st, ended: [e, ..st.ended])
}

/// 1 回の読みと配り
fn step(st0: St) -> St {
  step_engine(engine_get(), st0)
}

/// 核の台(便 C10f):WAL の配りを止める(読みも配りもしない)。配りの比は backend の CPU の差(/proc/<pid>/schedstat)だが、
/// 核の backend は OS の pid を持たず、他の backend の CPU は外から読めない(session ごとの値は自分の接続でだけ読める)。
/// 台の WAL を読む `dleam_guard.*` の関数も素の PG の拡張の物。要求は台帳に載せない(watch/unwatch が core では何もしない)。
/// 1 要求の WAL の上限とテナントの WAL の速さの枠は、核の台では前段では掛からない(核の側で持つ)
fn step_engine(engine: Dynamic, st0: St) -> St {
  case engine == a("core") {
    True -> st0
    False ->
      case read(st0.lsn, dict.keys(st0.watched), st0) {
        ReadOk(Some(lsn), Some(padding), values, writers, st) ->
          distribute(lsn, padding, values, writers, blind(st))
        ReadOk(Some(_), None, _, _, st) ->
          // 詰め物が分からない(wal_position は返さない形。r4 の初めの形の名残を守りとして残す)。この回は配らない
          St(..st, deferred: st.deferred + 1)
        ReadOk(None, _, _, _, st) ->
          // standby(recovery 中)か socket だけの server。socket の接続は持ち続けない(release/1)
          lost(release(st))
        ReadErr(_, st) -> lost(st)
      }
  }
}

fn is_local_host(host: Dynamic) -> Bool {
  let d = {
    use t <- decode.field(0, atom.decoder())
    use _ <- decode.field(1, decode.dynamic)
    decode.success(atom.to_string(t))
  }
  decode.run(host, d) == Ok("local")
}

/// 自分の台の Postgres(socket)が recovery か socket だけの間は、見張りの接続を閉じて間を置いてから繋ぎ直す。pg_auto_failover は落ちた旧 primary を pg_rewind の前に
/// crash recovery のため `postgres -h ''`(socket だけ。済むと書ける、S1-16d)で起こし、済んだら smart shutdown(SIGTERM)で止める。smart shutdown は残った接続が
/// 全部切れるまで終わらず、見張りが 1 本持ち続けると何分も止まる(S1-16b の lab で 551 秒・900 秒超)。TCP の相手には持ち続ける(dleam_probe の observe と同じ線)
fn release(st: St) -> St {
  let local = case conf_get(st.conf, "target") {
    Ok(t) -> {
      let tm: Dict(Atom, Dynamic) = coerce(t)
      case conf_get(tm, "host") {
        Ok(h) -> is_local_host(h)
        Error(_) -> False
      }
    }
    Error(_) -> False
  }
  case st.conn {
    Some(c) if local -> {
      let _ = catch_any(fn() { pg_close(c) })
      St(..st, conn: None, retry_at: now_ms() + standby_reconnect_ms)
    }
    _ -> st
  }
}

/// 起点を捨てる(読めなかった間の差を、次に読めた要求へ配らない)。終わった要求は配り終えた値で枠に引いて捨てる
fn lost(st: St) -> St {
  let st1 = list.fold(st.ended, st, fn(acc, e) { finish(e, acc) })
  set_blind(
    False,
    St(
      ..st1,
      lsn: None,
      others: dict.new(),
      others_db: dict.new(),
      ended: [],
      streams: dict.new(),
    ),
  )
}

/// 流れ on の台で、この回の流れの累計が読めたか(read/3 が置いた stream_read)。読めなければ断る印を立てる
fn blind(st0: St) -> St {
  case st0.stream_read {
    None -> st0
    Some(read) -> {
      let st = St(..st0, stream_read: None)
      case read {
        StreamOff -> set_blind(False, St(..st, streams: dict.new()))
        StreamOn -> set_blind(False, st)
        // 口はあるがこの回の問いに入れていない(繋いだ後に口が入った)。次の回から読む
        StreamLater -> St(..st, streams: dict.new())
        StreamUnread -> set_blind(True, St(..st, streams: dict.new()))
      }
    }
  }
}

fn set_blind(blind: Bool, st: St) -> St {
  case st.blind == blind, blind {
    True, _ -> st
    False, True -> {
      let _ =
        log_error(
          "dleam: WAL guard cannot read the WAL streams (dleam.wal_streams is on; dleam_guard.wal_streams() is missing "
            <> "or unreadable); refusing guarded requests until it can",
          [],
        )
      let _ = catch_any(fn() { ets_insert(tenants(), #(blind_key(), True)) })
      St(..st, blind: True)
    }
    False, False -> {
      let _ = log_notice("dleam: WAL guard reads the WAL streams again", [])
      let _ = catch_any(fn() { ets_delete(tenants(), dyn(blind_key())) })
      St(..st, blind: False)
    }
  }
}

fn add_to(d: Dict(Dynamic, Int), k: Dynamic, x: Int) -> Dict(Dynamic, Int) {
  dict.upsert(d, k, fn(v) {
    case v {
      Some(n) -> n + x
      None -> x
    }
  })
}

fn distribute(
  lsn: Int,
  padding: Int,
  values: Dict(Int, #(Bool, Option(Int))),
  writer_dbs: List(#(Int, Option(Dynamic))),
  st0: St,
) -> St {
  let writers = list.map(writer_dbs, fn(w) { w.0 })
  let raw = case st0.lsn {
    Some(p) if lsn >= p -> lsn - p
    _ -> 0
  }
  let delta = int.max(0, raw - padding)
  // 走っている要求(今の CPU)・前の読みの後に終わった要求(終わりの CPU)・前段の外の process
  let live =
    list.map(dict.to_list(st0.watched), fn(pe) { #(pe.0, pe.1, cpu_now(pe.0)) })
  let mine = list.map(live, fn(l) { l.0 })
  let is_mine = fn(p) { list.contains(mine, p) }
  let writer_pids =
    list.append(writers, dict.keys(st0.others))
    |> list.filter(fn(p) { !is_mine(p) })
    |> list.sort(int.compare)
    |> list.unique
  let writer_cpu =
    dict.from_list(list.map(writer_pids, fn(p) { #(p, cpu_now(p)) }))
  let weights =
    list.flatten([
      list.map(live, fn(l) {
        let #(_, e, c1) = l
        #(e.key, cpu_delta(e.cpu, c1))
      }),
      list.map(st0.ended, fn(e) { #(e.key, cpu_delta(e.cpu, e.cpu_end)) }),
      list.map(writer_pids, fn(p) {
        let before = dict.get(st0.others, p) |> result.unwrap(None)
        let after = case dict.get(writer_cpu, p) {
          Ok(c) -> c
          Error(_) -> panic as "badkey"
        }
        #(dyn(#(atom.create("other"), p)), cpu_delta(before, after))
      }),
    ])
  let shares0 = dict.from_list(allocate(delta, weights))
  let given =
    dict.to_list(shares0)
    |> list.filter(fn(ks) { !is_tuple(ks.0) })
    |> list.map(fn(ks) { ks.1 })
    |> int.sum
  // 流れ on の台:流れごとの差を、その流れに載る database の要求と前段の外の process に同じ CPU の比で配り、G の分に足す
  let others_db =
    dict.merge(
      st0.others_db,
      dict.from_list(
        list.filter_map(writer_dbs, fn(wd) {
          case wd.1 {
            Some(d) -> Ok(#(wd.0, d))
            None -> Error(Nil)
          }
        }),
      ),
    )
  let dbs =
    dict.from_list(
      list.flatten([
        list.map(live, fn(l) { #({ l.1 }.key, Some({ l.1 }.db)) }),
        list.map(st0.ended, fn(e) { #(e.key, Some(e.db)) }),
        list.map(writer_pids, fn(p) {
          #(
            dyn(#(atom.create("other"), p)),
            dict.get(others_db, p) |> option.from_result,
          )
        }),
      ]),
    )
  let now_streams = option.unwrap(st0.streams_now, dict.new())
  let #(stream_shares, stream_wal) =
    stream_shares(now_streams, st0.streams, weights, dbs)
  let shares =
    dict.fold(stream_shares, shares0, fn(acc, k, s) { add_to(acc, k, s) })
  let st1 =
    St(
      ..st0,
      streams_now: None,
      lsn: Some(lsn),
      ended: [],
      streams: dict.map_values(now_streams, fn(_, bs) { bs.0 }),
      stream_wal: st0.stream_wal + stream_wal,
      others: dict.from_list(
        list.filter_map(writers, fn(p) {
          case is_mine(p) {
            True -> Error(Nil)
            False -> {
              let assert Ok(c) = dict.get(writer_cpu, p)
              Ok(#(p, c))
            }
          }
        }),
      ),
      others_db: dict.take(
        others_db,
        list.filter(writers, fn(p) { !is_mine(p) }),
      ),
      wal: st0.wal + raw,
      padding: st0.padding + int.min(raw, padding),
      unattributed: st0.unattributed + raw - given,
    )
  let st2 =
    list.fold(live, st1, fn(acc, l) {
      let #(pid, e, cpu) = l
      let share = dict.get(shares, e.key) |> result.unwrap(0)
      let e1 =
        note_alloc(
          Entry(..e, alloc: e.alloc + share, cpu: case cpu {
            None -> e.cpu
            Some(_) -> cpu
          }),
        )
      let e2 = note_write(e1, dict.get(values, pid) |> option.from_result)
      check_limit(pid, e2, put_entry(pid, e2, acc))
    })
  list.fold(st0.ended, st2, fn(acc, e) {
    let share = dict.get(shares, e.key) |> result.unwrap(0)
    finish(note_alloc(Entry(..e, alloc: e.alloc + share)), acc)
  })
}

/// 流れごとの差(累計が前の読みより戻っていない流れだけ。戻った = 台が起き直した)を、その流れに載る相手に Weights の比で
/// 配る。Now = #{Stream => {Bytes, Datname | undefined}}(この回の読み。Datname は自分の番号を持つ database)、
/// Prev = #{Stream => Bytes}、Dbs = #{Key => Database | undefined}。自分の番号を持たない database は共有の流れ(1)に載る。
/// 載る相手が居ない流れの差は誰にも配らない。{#{Key => Bytes}, 差の合計}
fn stream_shares(
  now: Dict(Int, #(Int, Option(Dynamic))),
  prev: Dict(Int, Int),
  weights: List(#(Dynamic, Int)),
  dbs: Dict(Dynamic, Option(Dynamic)),
) -> #(Dict(Dynamic, Int), Int) {
  let stream_of =
    dict.from_list(
      list.filter_map(dict.to_list(now), fn(sb) {
        let #(s, #(_, d)) = sb
        case d {
          Some(db) if s != shared_stream -> Ok(#(db, s))
          _ -> Error(Nil)
        }
      }),
    )
  let of = fn(db: Option(Dynamic)) -> Option(Int) {
    case db {
      None -> None
      Some(d) ->
        Some(dict.get(stream_of, to_name(d)) |> result.unwrap(shared_stream))
    }
  }
  dict.fold(now, #(dict.new(), 0), fn(acc, s, bd) {
    let #(shares, sum) = acc
    let b = bd.0
    case dict.get(prev, s) {
      Ok(b0) if b > b0 -> {
        let on =
          list.filter(weights, fn(kw) {
            of(dict.get(dbs, kw.0) |> result.unwrap(None)) == Some(s)
          })
        #(
          list.fold(allocate(b - b0, on), shares, fn(a2, kx) {
            add_to(a2, kx.0, kx.1)
          }),
          sum + b - b0,
        )
      }
      _ -> acc
    }
  })
}

fn to_name(db: Dynamic) -> Dynamic {
  case is_binary(db), is_list(db) {
    True, _ -> db
    _, True -> characters_to_binary(db)
    _, _ -> db
  }
}

/// 終わった要求の最後:正確な値が無ければ、配り終えた値をテナントの枠に引く
fn finish(e: Entry, st: St) -> St {
  case e.exact {
    Some(_) -> st
    None ->
      case e.guarded {
        True -> charge(e.db, e.alloc, st)
        False -> st
      }
  }
}

fn ok_ns(r: Dynamic) -> Option(Int) {
  let d = {
    use t <- decode.field(0, atom.decoder())
    use ns <- decode.field(1, decode.int)
    decode.success(#(atom.to_string(t), ns))
  }
  case decode.run(r, d) {
    Ok(#("ok", ns)) -> Some(ns)
    _ -> None
  }
}

fn cpu_now(pid: Int) -> Option(Int) {
  case pt_get(atom.create("dleam_guard_share_by"), a("cpu")) == a("user_cpu") {
    True -> ok_ns(cpu_read_user(pid))
    False -> ok_ns(cpu_read(pid))
  }
}

fn cpu_delta(before: Option(Int), after: Option(Int)) -> Int {
  case before, after {
    Some(b), Some(a) -> int.max(0, a - b)
    _, _ -> 0
  }
}

/// 配った WAL を要求の atomics に置く(cancel の後の応答の値)
fn note_alloc(e: Entry) -> Entry {
  let _ = atomics_put(e.ctx, s_wal_alloc, e.alloc + 1)
  e
}

/// write_bytes(記録だけ):要求の中で最初に読めた値を起点に、その後に読めた値との差を置く。
/// 1 回の読みの間に終わる要求は数えない(NULL)
fn note_write(e: Entry, value: Option(#(Bool, Option(Int)))) -> Entry {
  case e.wbase, value {
    _, Some(#(_, None)) -> e
    None, Some(#(_, Some(wb))) -> {
      let _ = atomics_put(e.ctx, s_write, 1)
      Entry(..e, wbase: Some(wb))
    }
    Some(base), Some(#(_, Some(wb))) -> {
      let _ = atomics_put(e.ctx, s_write, int.max(0, wb - base) + 1)
      e
    }
    _, None -> e
  }
}

/// 文が走っている間だけ cancel を送る。要求の側は返事を全部受けると phase を done にしてから S_WAL_HIT を読む
/// (dleam_exec)。こちらは S_WAL_HIT を立ててから phase を読み直す ── どちらかが相手の書きを必ず見るので、
/// 返事を受け終えてプールへ戻した接続(次の要求が使う)に cancel が届くことは無い
fn check_limit(pid: Int, e: Entry, st: St) -> St {
  let max = conf_int(st.conf, "max_bytes")
  let hit =
    e.guarded
    && max > 0
    && e.alloc > max
    && atomics_get(e.ctx, s_phase) == 1
    && atomics_cas(e.ctx, s_wal_hit, 0, 1) == a("ok")
    && atomics_get(e.ctx, s_phase) == 1
  case hit {
    True -> {
      let ws = {
        use t <- decode.field(0, atom.decoder())
        use session <- decode.field(1, decode.dynamic)
        decode.success(#(atom.to_string(t), session))
      }
      // 対話の口の session:session が backend に cancel を送り、54000 の FATAL で閉じる
      case decode.run(e.conn, ws) {
        Ok(#("dleam_ws", session)) ->
          send(session, atom.create("dleam_ws_wal_limit"))
        _ -> pg_cancel(e.conn)
      }
      let _ =
        log_warning(
          "dleam: WAL limit: tenant ~s backend ~p was allotted ~p bytes of WAL (limit ~p), canceled",
          [e.db, dyn(pid), dyn(e.alloc), dyn(max)],
        )
      St(..st, hits: st.hits + 1)
    }
    False -> st
  }
}

fn put_entry(pid: Int, e: Entry, st: St) -> St {
  St(..st, watched: dict.insert(st.watched, pid, e))
}

fn charge(db: Dynamic, bytes: Int, st: St) -> St {
  case bytes {
    0 -> st
    _ ->
      case conf_get(st.conf, "rate"), conf_get(st.conf, "burst") {
        Ok(rate), Ok(burst) ->
          case num_gt(rate, dyn(0)) {
            True -> {
              let now = now_ms()
              let bucket =
                refill(
                  dict.get(st.buckets, db)
                    |> result.unwrap(#(burst, dyn(now))),
                  dyn(now),
                  dyn(bytes),
                  rate,
                  burst,
                )
              let tokens = bucket.0
              case num_lt(tokens, dyn(0)) {
                True -> {
                  let until =
                    now
                    + num_ceil(num_div(
                      num_mul(num_neg(tokens), dyn(1000)),
                      rate,
                    ))
                  case ets_lookup(tenants(), db) {
                    [] -> {
                      let _ =
                        log_warning(
                          "dleam: WAL rate: tenant ~s is over its budget, refusing for ~p ms",
                          [db, dyn(until - now)],
                        )
                      Nil
                    }
                    _ -> Nil
                  }
                  let _ = ets_insert(tenants(), #(db, until))
                  Nil
                }
                False -> {
                  let _ = ets_delete(tenants(), db)
                  Nil
                }
              }
              St(..st, buckets: dict.insert(st.buckets, db, bucket))
            }
            False -> st
          }
        _, _ -> st
      }
  }
}

/// 台の分を記録へ。primary で読めた周期だけ(standby・読めない間は 0 のまま)
fn emit(st: St) -> St {
  case st.wal {
    0 -> St(..st, sampled_at: now_ms(), unattributed: 0, padding: 0)
    wal -> {
      let now = now_ms()
      case meter_enabled() {
        True -> {
          let _ = meter_wal_sample(now - st.sampled_at, wal, st.unattributed)
          Nil
        }
        False -> Nil
      }
      St(..st, wal: 0, unattributed: 0, padding: 0, sampled_at: now)
    }
  }
}

/// read/3 の結果。Lsn は配ってよい位置で、standby(recovery 中)か socket だけの server なら None。Padding は Prev から Lsn までの切り替えの詰め物
/// (Prev が無ければ 0)。居ない・対象外の pid は Values に入らない。Writers は前段の外で WAL を出しうる process
pub type ReadResult {
  ReadOk(
    lsn: Option(Int),
    padding: Option(Int),
    values: Dict(Int, #(Bool, Option(Int))),
    writers: List(#(Int, Option(Dynamic))),
    st: St,
  )
  ReadErr(reason: Dynamic, st: St)
}

type Row {
  Row(tag: BitArray, a: Option(BitArray), b: Option(BitArray))
}

fn opt_bin() -> decode.Decoder(Option(BitArray)) {
  decode.one_of(decode.bit_array |> decode.map(Some), [
    atom.decoder()
    |> decode.then(fn(x) {
      case atom.to_string(x) {
        "null" -> decode.success(None)
        _ -> decode.failure(None, "null")
      }
    }),
  ])
}

fn row_decoder() -> decode.Decoder(Row) {
  use tag <- decode.field(0, decode.bit_array)
  use x <- decode.field(1, opt_bin())
  use y <- decode.field(2, opt_bin())
  decode.success(Row(tag, x, y))
}

fn pid_list(pids: List(Int)) -> String {
  string.join(list.map(pids, int.to_string), ",")
}

fn read(prev: Option(Int), pids: List(Int), st0: St) -> ReadResult {
  case conn(st0) {
    ConnErr(reason, st) -> ReadErr(reason, st)
    ConnOk(c, st) -> {
      let since = case prev {
        None -> "null"
        Some(p) -> int.to_string(p)
      }
      let sql =
        "select 'lsn', w.lsn::text, w.padding::text from dleam_guard.wal_position("
        <> since
        <> ") w "
        <> "union all select 'req', p::text, s.has_xid::text || ' ' || coalesce(s.write_bytes::text, '') "
        <> "from unnest('{"
        <> pid_list(pids)
        <> "}'::int[]) p, dleam_guard.backend_state(p) s "
        <> "union all select 'listen', pg_catalog.btrim(pg_catalog.current_setting('listen_addresses')), null "
        // 流れ on か、wal_streams の口があるか(口は繋いだ後に入ることもある。次の回の問いの形を決める)
        <> "union all select 'streams', coalesce(pg_catalog.current_setting('dleam.wal_streams', true), 'off'), "
        <> "(pg_catalog.to_regprocedure('dleam_guard.wal_streams()') is not null)::text "
        <> case st.streams_fn {
          True ->
            "union all select 'writer', o.pid::text, o.datname::text from dleam_guard.wal_writer_dbs() o "
            <> "union all select 'stream', s.stream::text || ' ' || s.bytes::text, s.datname::text "
            <> "from dleam_guard.wal_streams() s"
          False ->
            "union all select 'writer', o::text, null from dleam_guard.wal_writers() o"
        }
      case pg_squery(c, sql) {
        Ok(rows_d) -> {
          let assert Ok(rows) = decode.run(rows_d, decode.list(row_decoder()))
          // socket だけの server(crash recovery の旧 primary。dleam_exec:writable_query/0)は standby と同じく
          // 配らず、接続を持たない(step/1 の release/1)。書けても前段の要求は来ない
          let listen_only =
            list.any(rows, fn(r) {
              r.tag == <<"listen":utf8>> && r.a == Some(<<>>) && r.b == None
            })
          let #(lsn, pad) = case listen_only {
            True -> #(None, None)
            False -> {
              let assert [Row(_, l, d)] =
                list.filter(rows, fn(r) { r.tag == <<"lsn":utf8>> })
              #(value_opt(l), value_opt(d))
            }
          }
          let values =
            list.filter(rows, fn(r) { r.tag == <<"req":utf8>> })
            |> list.map(fn(r) {
              let assert Row(_, Some(p), Some(v)) = r
              #(binary_to_integer(p), req_value(v))
            })
            |> dict.from_list
          let writers =
            list.filter(rows, fn(r) { r.tag == <<"writer":utf8>> })
            |> list.map(fn(r) {
              let assert Row(_, Some(p), d) = r
              #(binary_to_integer(p), option.map(d, dyn))
            })
          let assert [#(on, fnb)] =
            list.filter(rows, fn(r) { r.tag == <<"streams":utf8>> })
            |> list.map(fn(r) {
              let assert Row(_, Some(o), f) = r
              #(o, f == Some(<<"true":utf8>>))
            })
          let streams =
            list.filter(rows, fn(r) { r.tag == <<"stream":utf8>> })
            |> list.map(fn(r) {
              let assert Row(_, Some(v), d) = r
              stream_row(v, d)
            })
            |> dict.from_list
          let read = case
            on == <<"on":utf8>>,
            st.streams_fn,
            fnb,
            dict.size(streams) > 0
          {
            True, True, _, True -> StreamOn
            True, False, True, _ -> StreamLater
            True, _, _, _ -> StreamUnread
            _, _, _, _ -> StreamOff
          }
          ReadOk(
            lsn,
            pad,
            values,
            writers,
            ok_state(
              St(
                ..st,
                reads: st.reads + 1,
                streams_fn: fnb,
                stream_read: Some(read),
                streams_now: Some(streams),
              ),
            ),
          )
        }
        Error(reason) -> ReadErr(reason, fail(Some(c), reason, st))
      }
    }
  }
}

/// 'stream' の行:{Stream, {Bytes, Datname | undefined}}
fn stream_row(
  v: BitArray,
  d: Option(BitArray),
) -> #(Int, #(Int, Option(Dynamic))) {
  let assert [s, b] = binary_split(v, <<" ":utf8>>)
  #(
    binary_to_integer(s),
    #(option.unwrap(value_opt(Some(b)), 0), option.map(d, dyn)),
  )
}

fn req_value(v: BitArray) -> #(Bool, Option(Int)) {
  let assert [x, wb] = binary_split(v, <<" ":utf8>>)
  #(x == <<"true":utf8>>, case wb {
    <<>> -> None
    _ -> value_opt(Some(wb))
  })
}

fn value_opt(v: Option(BitArray)) -> Option(Int) {
  case v {
    None -> None
    // LSN・詰め物は numeric("123" か "123.0")、write_bytes は bigint
    Some(b) -> {
      let assert [head, ..] = binary_split(b, <<".":utf8>>)
      Some(binary_to_integer(head))
    }
  }
}

type ConnResult {
  ConnOk(Dynamic, St)
  ConnErr(Dynamic, St)
}

fn conn(st: St) -> ConnResult {
  case st.conn {
    Some(c) -> ConnOk(c, st)
    None -> {
      let now = now_ms()
      case now < st.retry_at {
        True -> ConnErr(a("backoff"), st)
        False -> {
          let assert Ok(target) = conf_get(st.conf, "target")
          let t: Dict(Atom, Dynamic) = coerce(target)
          let assert Ok(host) = conf_get(t, "host")
          let assert Ok(port) = conf_get(t, "port")
          let assert Ok(user) = conf_get(st.conf, "user")
          let assert Ok(password) = conf_get(st.conf, "password")
          let assert Ok(database) = conf_get(st.conf, "database")
          // startup の `_dleam.hold=1`(核が WBX_SESSION_LIMIT_S で切らない。便 C5、設計 D1 4.2 の 3)
          let opts =
            dict.merge(
              dict.from_list([
                #(atom.create("port"), port),
                #(atom.create("database"), database),
                #(atom.create("timeout"), dyn(1000)),
                #(atom.create("codecs"), dyn([])),
                #(atom.create("application_name"), epgsql_app_name([])),
              ]),
              maps_with([atom.create("tcp_opts")], target),
            )
          case pg_connect(host, user, password, opts) {
            Ok(c) -> {
              // 台の予算 N に数える(便 CY、設計 D1 4.1)
              let _ = pool_internal_open(c, target)
              // 見張りの問いが詰まっても、次の tick を長く待たせない
              let _ = pg_squery_raw(c, "SET statement_timeout = '500ms'")
              // wal_streams の口があるか(流れ on の台の最初の回から流れを読む。無ければ最初の回は口の無い形)
              let fnb =
                is_true_result(pg_squery_raw(
                  c,
                  "select pg_catalog.to_regprocedure('dleam_guard.wal_streams()') is not null",
                ))
              ConnOk(c, St(..st, conn: Some(c), streams_fn: fnb))
            }
            Error(reason) -> ConnErr(reason, fail(None, reason, st))
          }
        }
      }
    }
  }
}

/// {ok, _, [{<<"t">>}]} か
fn is_true_result(r: Dynamic) -> Bool {
  let d = {
    use t <- decode.field(0, atom.decoder())
    use rows <- decode.field(
      2,
      decode.list({
        use x <- decode.field(0, decode.bit_array)
        decode.success(x)
      }),
    )
    decode.success(#(atom.to_string(t), rows))
  }
  decode.run(r, d) == Ok(#("ok", [<<"t":utf8>>]))
}

fn fail(c: Option(Dynamic), reason: Dynamic, st: St) -> St {
  case c {
    Some(conn) -> {
      let _ = catch_any(fn() { pg_close(conn) })
      Nil
    }
    None -> Nil
  }
  let kind = kind(reason)
  case kind == st.broken {
    True -> Nil
    False -> {
      let _ =
        log_error(
          "dleam: WAL guard cannot read the WAL position and backends (~p); requests run unmetered",
          [reason],
        )
      Nil
    }
  }
  // 繋ぎ直しで口の有無を見直す(conn/1)。口が消えていれば口の無い形で問い直し、流れ on なら断る側に倒れる。
  // 口が在って ERROR を返し続ける間は、繋ぎ直すたびに同じ形で落ち、断らずに「数えずに通す」のまま(ゲート 2 の P1-1)
  St(
    ..st,
    conn: None,
    retry_at: now_ms() + reconnect_ms,
    broken: kind,
    streams_fn: False,
    read_errors: st.read_errors + 1,
  )
}

/// epgsql の #error{} は {error, Severity, Code, …}。同じ種類の失敗が続く間は log を 1 回にする
fn kind(reason: Dynamic) -> Dynamic {
  let d = {
    use t <- decode.field(0, atom.decoder())
    use code <- decode.field(2, decode.dynamic)
    decode.success(#(atom.to_string(t), code))
  }
  case decode.run(reason, d) {
    Ok(#("error", code)) -> code
    _ -> reason
  }
}

fn ok_state(st: St) -> St {
  case st.broken == a("none") {
    True -> st
    False -> {
      let _ =
        log_notice(
          "dleam: WAL guard reads the WAL position and backends again",
          [],
        )
      St(..st, broken: a("none"))
    }
  }
}
