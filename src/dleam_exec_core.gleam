//// 1 要求の実行(クエリのプロセスの中で呼ばれる):プールから借り、新しい接続なら SCRAM と
//// 「書ける primary か」の確かめを済ませ、dleam_pg_text で流し、行を集め、白紙に戻して返す。
//// COMMIT の後の確かめ(synchronous_standby_names が空でないこと、同期の待ちが cancel で解かれていないこと)を
//// 通らなければ、commit 済みでも 2 か所に在るか分からないので 503 にする。
////
//// 戻り値は Gleam の型(dleam/pg.gleam)に合わせる:
////   Ok([StatementResult(columns, rows, tag)])
////   Error(Postgres(PgError)) | Error(Front(message, retryable)) | Error(Busy)
////   | Error(Unavailable(reason)) | Error(ResponseTooLarge(bytes)) | Error(WalLimit(bytes))
////   | Error(Throttled(retry_after_seconds)) | Error(DdlUnavailable)
////
//// 計量:枠の待ち・接続を開いた分・文の実行・backend の CPU・行数と byte・heap を、要求ごとの atomics
//// (dleam_ctx.hrl の slot。下の s_* の const)に書く。handler が kill の後にも読むので、クエリのプロセスの中には溜めない。
////
//// 玄関は dleam_exec.erl(元の export を全部出して、この module へ委譲する。execute/5 はそこで Opts = #{} を渡す)。
////
//// 公開の関数のうち単体試験が見るもの:
////   COMMIT の後の確かめ(test/dleam_exec_test.erl):committed_safely core_cpu remember_base stats_base
////   D2a:/sql の接続の選び方(文の種類)と核の E2(接続違い)の見分け:lane_of is_ddl_join ddl_join_marker
////   M6a:核のメモリの切り・遊ぶ接続の閉じの見分けと、FATAL の後の答え:fatal_kind fatal_outcome closed_before_reply mem_kill_detail ddl_evict
////   Q3:背景の確かめが台の予算 N から待たずに取ること:refresh_check

import dleam/pg
import gleam/dict.{type Dict}
import gleam/dynamic.{type Dynamic}
import gleam/erlang/atom
import gleam/erlang/process
import gleam/int
import gleam/list
import gleam/option.{type Option}
import gleam/string

// ---------------------------------------------------------------- 型と橋

/// Erlang の項(形が決まらない物)
pub type Term =
  Dynamic

/// 接続の種類:DDL の接続か DML の接続か(atom ddl | dml)
pub type Lane {
  Dml
  Ddl
}

/// プールの貸し出しの種類:reuse | {new, Hash}
pub type Kind {
  Reuse
  New(hash: Term)
}

/// この台の Postgres が核か素か(dleam_engine)
pub type Engine {
  Core
  Pg
}

/// PG の中の上限の印(dleam_ddl):undefined は覚えていない
pub type Mode {
  Unguarded
  Guarded
  Undefined
}

/// 池へ返す時の接続の状態
pub type LeaseState {
  Clean
  Broken
}

/// 締め切りで kill したときの段
pub type Phase {
  Waiting
  Running
  Committing
  Done
}

/// FATAL の ErrorResponse の分け
pub type FatalKind {
  MemKill
  IdleClose
  DdlEvict
  Other
}

/// spawn_limited の結果(dleam/server.Limited と同じ形)
pub type Limited {
  Finished(value: Term)
  TimedOut(phase: Term)
  HeapExceeded
  Crashed(reason: String)
}

type Prep {
  Prepared(verified: Term)
  ConnLimit(message: String)
  CheckError(error: pg.PgError)
  PrepFailed(error: pg.ExecError)
}

type Once {
  Finished1(result: Result(List(pg.StatementResult), pg.ExecError))
  RetryFresh(why: String)
}

type RoleCheck {
  RoleWritable(mode: Term)
  RoleNotWritable
  RoleSql
}

type Outcome {
  TooLarge(bytes: Int, result: Term)
  OkOut(result: Term)
  PgFail(error: Term, result: Term)
  CopyNotSupported
  Fatal(error: Term, info: Term)
  Closed(reason: Term)
  Exited(reason: Term)
}

type Msg {
  Row(index: Int, payload: BitArray)
  Notice(notice: Term)
  Drained
}

type Event {
  Extend(ms: Int)
  Value(value: Term, stmts: Term)
  DownKilled
  DownOther(reason: Term)
  Timeout
}

type Statements =
  List(#(String, List(Option(String))))

@external(erlang, "dleam_exec_ffi", "identity")
fn coerce(a: a) -> b

@external(erlang, "dleam_exec_ffi", "now_us")
fn now_us() -> Int

@external(erlang, "dleam_exec_ffi", "now_ms")
fn now_ms() -> Int

@external(erlang, "dleam_exec_ffi", "try_any")
fn try_any(fun: fn() -> a) -> Result(a, #(Term, Term))

@external(erlang, "dleam_exec_ffi", "try_exit")
fn try_exit(fun: fn() -> a) -> Result(a, Term)

@external(erlang, "dleam_exec_ffi", "try_exit_after")
fn try_exit_after(fun: fn() -> a, after: fn() -> b) -> Result(a, Term)

@external(erlang, "dleam_exec_ffi", "try_after")
fn try_after(fun: fn() -> a, after: fn() -> b) -> a

@external(erlang, "dleam_exec_ffi", "fmt")
fn fmt(format: String, args: List(Term)) -> String

@external(erlang, "dleam_exec_ffi", "take_first_reply")
fn take_first_reply(ref: Term) -> Bool

@external(erlang, "dleam_exec_ffi", "take_msg")
fn take_msg(ref: Term, conn: Term) -> Msg

@external(erlang, "dleam_exec_ffi", "spawn_monitor_heap")
fn spawn_monitor_heap(body: fn() -> Nil, max_heap_words: Int) -> #(Term, Term)

@external(erlang, "dleam_exec_ffi", "wait_event")
fn wait_event(pid: Term, mon: Term, tag: Term, left_ms: Int) -> Event

@external(erlang, "dleam_exec_ffi", "await_down")
fn await_down(mon: Term, pid: Term) -> Term

@external(erlang, "dleam_exec_ffi", "flush_reply")
fn flush_reply(tag: Term) -> Term

// erlang の BIF
@external(erlang, "erlang", "element")
fn element(index: Int, tuple: Term) -> Term

@external(erlang, "erlang", "tuple_size")
fn tuple_size(tuple: Term) -> Int

@external(erlang, "erlang", "is_tuple")
fn is_tuple(t: Term) -> Bool

@external(erlang, "erlang", "is_atom")
fn is_atom(t: Term) -> Bool

@external(erlang, "erlang", "is_binary")
fn is_binary(t: Term) -> Bool

@external(erlang, "erlang", "is_integer")
fn is_integer(t: Term) -> Bool

@external(erlang, "erlang", "is_list")
fn is_list(t: Term) -> Bool

@external(erlang, "erlang", "is_map")
fn is_map(t: Term) -> Bool

@external(erlang, "erlang", "is_reference")
fn is_reference(t: Term) -> Bool

@external(erlang, "erlang", "=:=")
fn same(a: a, b: b) -> Bool

@external(erlang, "erlang", "make_ref")
fn make_ref() -> Term

@external(erlang, "erlang", "get")
fn pd_get(key: Term) -> Term

@external(erlang, "erlang", "put")
fn pd_put(key: Term, value: a) -> Term

@external(erlang, "erlang", "erase")
fn pd_erase(key: Term) -> Term

@external(erlang, "erlang", "send")
fn send(pid: Term, msg: a) -> Term

@external(erlang, "erlang", "exit")
fn exit_with(pid: Term, reason: Term) -> Term

@external(erlang, "erlang", "demonitor")
fn demonitor(mon: Term, options: List(Term)) -> Term

@external(erlang, "erlang", "binary_to_list")
fn binary_to_list(bin: String) -> Term

@external(erlang, "erlang", "map_get")
fn map_get(key: Term, map: Term) -> Term

@external(erlang, "maps", "get")
fn maps_get(key: Term, map: Term, default: Term) -> Term

@external(erlang, "maps", "put")
fn maps_put(key: Term, value: Term, map: Term) -> Term

@external(erlang, "erlang", "process_info")
fn process_info(pid: Term, item: Term) -> Term

@external(erlang, "erlang", "system_info")
fn system_info(item: Term) -> Int

@external(erlang, "persistent_term", "get")
fn pt_get(key: Term) -> Term

@external(erlang, "persistent_term", "get")
fn pt_get_default(key: Term, default: Term) -> Term

@external(erlang, "atomics", "new")
fn atomics_new(size: Int, opts: List(Term)) -> Term

@external(erlang, "atomics", "put")
fn atomics_put(ref: Term, index: Int, value: Int) -> Term

@external(erlang, "atomics", "get")
fn atomics_get(ref: Term, index: Int) -> Int

@external(erlang, "atomics", "exchange")
fn atomics_exchange(ref: Term, index: Int, value: Int) -> Int

@external(erlang, "logger", "notice")
fn logger_notice(format: String, args: List(Term)) -> Term

// epgsql
@external(erlang, "epgsql", "connect")
fn epgsql_connect(
  conn: Term,
  host: Term,
  user: Term,
  password: String,
  opts: Term,
) -> Term

@external(erlang, "epgsql", "connect")
fn epgsql_connect4(host: Term, user: Term, password: String, opts: Term) -> Term

@external(erlang, "epgsql", "squery")
fn epgsql_squery(conn: Term, sql: String) -> Term

@external(erlang, "epgsql", "sync")
fn epgsql_sync(conn: Term) -> Term

@external(erlang, "epgsql", "close")
fn epgsql_close(conn: Term) -> Term

@external(erlang, "epgsql", "set_notice_receiver")
fn epgsql_set_notice_receiver(conn: Term, pid: Term) -> Term

@external(erlang, "epgsql_sock", "get_backend_pid")
fn epgsql_backend_pid(conn: Term) -> Int

// 他の module(Erlang のまま)
@external(erlang, "dleam_pool", "checkout")
fn pool_checkout(
  db: String,
  role: String,
  password: String,
  which: Term,
  lane: Lane,
) -> Term

@external(erlang, "dleam_pool", "checkout")
fn pool_checkout3(db: String, role: String, password: String) -> Term

@external(erlang, "dleam_pool", "checkin")
fn pool_checkin(lease: Term, state: LeaseState, verified: Term) -> Term

@external(erlang, "dleam_pool", "auth_take")
fn pool_auth_take(n: Int) -> Term

@external(erlang, "dleam_pool", "auth_give")
fn pool_auth_give() -> Term

@external(erlang, "dleam_third", "with_ddl")
fn third_with_ddl(db: String, lane: Lane, fun: fn() -> a) -> a

@external(erlang, "dleam_sqlkind", "has_ddl")
fn sqlkind_has_ddl(sql: String) -> Bool

@external(erlang, "dleam_ddl", "mode_columns")
fn ddl_mode_columns() -> String

@external(erlang, "dleam_ddl", "mode_query")
fn ddl_mode_query() -> String

@external(erlang, "dleam_ddl", "deadline_extra_ms")
fn ddl_deadline_extra_ms(lane: Lane) -> Int

@external(erlang, "dleam_ddl", "is_role")
fn ddl_is_role(db: String, role: String) -> Bool

@external(erlang, "dleam_ddl", "mode")
fn ddl_mode(pid: Int) -> Mode

@external(erlang, "dleam_ddl", "parse_mode")
fn ddl_parse_mode(patchset: Term, rate: Term) -> Mode

@external(erlang, "dleam_ddl", "remember_mode")
fn ddl_remember_mode(pid: Int, mode: Mode) -> Term

@external(erlang, "dleam_ddl", "target")
fn ddl_target(lane: Lane, target: Term) -> Term

@external(erlang, "dleam_engine", "get")
fn engine_get() -> Engine

@external(erlang, "dleam_hold", "test_ddl_allowed")
fn hold_test_ddl_allowed() -> Bool

@external(erlang, "dleam_guard", "admit")
fn guard_admit(db: String) -> Term

@external(erlang, "dleam_guard", "enabled")
fn guard_enabled() -> Bool

@external(erlang, "dleam_guard", "watch")
fn guard_watch(pid: Int, conn: Term, db: String, guarded: Bool) -> Term

@external(erlang, "dleam_guard", "unwatch")
fn guard_unwatch(pid: Int, db: String, wal: Term, guarded: Bool) -> Term

@external(erlang, "dleam_guard", "remember_wal")
fn guard_remember_wal(pid: Term, wal: Term) -> Term

@external(erlang, "dleam_guard", "last_wal")
fn guard_last_wal(pid: Term) -> Term

@external(erlang, "dleam_probe", "probe_now")
fn probe_now() -> Term

@external(erlang, "dleam_probe", "distrust")
fn probe_distrust(why: String) -> Term

@external(erlang, "dleam_probe", "open_failed")
fn probe_open_failed(message: String, reason: Term) -> Term

@external(erlang, "dleam_role", "ask")
fn role_ask() -> Term

@external(erlang, "dleam_role", "forget")
fn role_forget() -> Term

@external(erlang, "dleam_role", "lookup_mode")
fn role_lookup_mode(db: String, refresh: fn() -> Term) -> Term

@external(erlang, "dleam_role", "remember_mode")
fn role_remember_mode(db: String, mode: Mode) -> Term

@external(erlang, "dleam_route", "running")
fn route_running(db: String, conn: Term) -> Term

@external(erlang, "dleam_route", "not_running")
fn route_not_running() -> Term

@external(erlang, "dleam_pg_text", "run")
fn pg_text_run(conn: Term, plan: Term) -> Term

@external(erlang, "dleam_pg_text", "sync_commit_check")
fn pg_text_sync_commit_check() -> String

@external(erlang, "dleam_pg_text", "warm_stats_query")
fn pg_text_warm_stats_query(engine: Engine) -> String

@external(erlang, "dleam_pg_text", "await_end")
fn pg_text_await_end(ctx: Term) -> Term

@external(erlang, "dleam_cpu", "read")
fn cpu_read(pid: Int) -> Term

@external(erlang, "dleam_meter", "stash_context")
fn meter_stash_context(ctx: Term, stmts: Term) -> Term

@external(erlang, "dleam@server", "ddl_running_head")
fn server_ddl_running_head() -> String

// ---------------------------------------------------------------- 小さな道具

fn a(name: String) -> Term {
  atom.to_dynamic(atom.create(name))
}

fn undefined() -> Term {
  a("undefined")
}

fn name_of(t: Term) -> String {
  case is_atom(t) {
    True -> atom.to_string(atom.cast_from_dynamic(t))
    False -> ""
  }
}

fn size(t: Term) -> Int {
  case is_tuple(t) {
    True -> tuple_size(t)
    False -> 0
  }
}

/// atom ならその名、tuple なら 1 つ目の atom の名
fn tag(t: Term) -> String {
  case is_tuple(t) {
    True ->
      case tuple_size(t) >= 1 {
        True -> name_of(element(1, t))
        False -> ""
      }
    False -> name_of(t)
  }
}

/// epgsql の #error{severity, code, codename, message, extra}
fn is_err(t: Term) -> Bool {
  size(t) == 6 && tag(t) == "error"
}

fn err_severity(e: Term) -> Term {
  element(2, e)
}

fn err_code(e: Term) -> String {
  coerce(element(3, e))
}

fn err_message(e: Term) -> String {
  coerce(element(5, e))
}

fn err_extra(e: Term) -> List(#(Term, Term)) {
  coerce(element(6, e))
}

fn null_to_bin(v: Term) -> Term {
  case same(v, a("null")) {
    True -> undefined()
    False -> v
  }
}

fn is_ok_empty(r: Term) -> Bool {
  // {ok, [], []}
  size(r) == 3
  && tag(r) == "ok"
  && same(element(2, r), [])
  && same(element(3, r), [])
}

// ---------------------------------------------------------------- 要求ごとの atomics の slot(dleam_ctx.hrl)

/// 0 waiting | 1 running | 2 committing | 3 done(締め切りで kill したとき、どこに居たか。
/// 3 は返事を全部受けた後。WAL の見張りは 1 の間だけ cancel を送る)
const s_phase = 1

/// 1 = SCRAM が通った(または照合済みの password の印で温まった接続を借りた)
const s_authed = 2

/// 同時実行の枠の待ち(プールの checkout)
const s_queue_us = 3

/// 新しい接続を開いた分(SCRAM + 書ける primary の確かめ)
const s_connect_us = 4

/// 文を送ってから最後の返事まで
const s_exec_us = 5

/// 受けた DataRow の数
const s_rows = 6

/// 受けた DataRow の byte
const s_bytes = 7

/// CommandComplete まで届いた文の数
const s_stmts_done = 8

/// 1 = 新しい接続を開いた
const s_new_conn = 9

/// backend の OS pid
const s_pid = 10

/// 借りた時点の backend の CPU(ns)。新しい接続は 0(開いた分も入れる)
const s_cpu_before = 11

/// 返事を受けた後の backend の CPU(ns)。0 = 読めていない
const s_cpu_after = 12

/// 1 schedstat | 2 stat | 3 核の台(統計の問いの 4 列目 dleam.backend_cpu_ns、/proc を読まない。記録の cpu_source は schedstat、ns の分解能で CHECK の値が足りる)
const s_cpu_src = 13

const cpu_src_core = 3

/// クエリのプロセスの total_heap_size(byte)
const s_heap = 14

/// 1 = 1 要求に配った WAL が上限を超え、dleam_guard が cancel を送った
const s_wal_hit = 16

/// この要求が出した WAL の byte + 1(接続の backend の統計の前後の差。dleam_exec が書く)。0 = 数えていない
const s_wal = 17

/// この要求に配った台の WAL の byte + 1(1 要求の上限を切るためだけ。dleam_guard が書く)。0 = 配っていない
const s_wal_alloc = 18

/// この要求の WAL の FPI の件数 + 1(S_WAL と同じ問いの差。dleam_exec が書く)。0 = 数えていない
const s_fpi = 19

/// この要求が触ったページ(shared buffer の hit + read)+ 1(同じ問いの差)。0 = 数えていない
const s_pages = 20

/// 1 = 接続のプロセス(dleam_pg_text)が pipeline の終わり(最後の ReadyForQuery)まで受けた。統計の差は
/// S_WAL・S_FPI・S_PAGES に書き終えている(読めた分だけ)。上限で切った要求は、プールと handler がこれを上限つきで待つ(便 f0 r3)
const s_end = 21

/// 核の接続を借りてから池へ返す(checkin)までの us + 1。0 = 借りていない(便 C1。dleam_exec が書く)
const s_lease_us = 22

/// 返す時の後始末(取引が残った時の ROLLBACK + DISCARD ALL)の us + 1。pipeline の終わりで済んだ要求は 1(= 0 us)
const s_return_us = 23

/// この要求が流れた接続の種類:1 dml | 2 ddl。0 = 決めていない(便 D2a。E2 の流し直しは ddl に上書きする。dleam_exec が書く)
const s_lane = 24

const s_count = 24

/// テナントの接続の socket の active N(prepare/6)
const socket_active = 16

/// 新しい接続が 53300(database の接続数の上限)で断られた時の打ち直し(ゲート 2 roles の P1-3)。role の切り替えで遊んでいる接続を
/// 閉じた直後は、閉じた backend が PG の側でまだ数えられていて、新しい接続が一瞬 3 本目になる。閉じたことを待つ(dleam_pool)うえで、
/// それでも断られたら、backend が抜ける間(数十 ms)だけ待って借り直す。本当に埋まっている時は最後に 503(今まで通り)
const conn_retries = 6

fn conn_backoff_ms(n: Int) -> Int {
  20 * int.bitwise_shift_left(1, int.min(n, 4))
}

// ---------------------------------------------------------------- 計量の書き口

fn ctx() -> Term {
  pd_get(a("dleam_phase"))
}

fn ctx_ref() -> Result(Term, Nil) {
  let c = ctx()
  case is_reference(c) {
    True -> Ok(c)
    False -> Error(Nil)
  }
}

fn meter_put(slot: Int, value: Int) -> Nil {
  case ctx_ref() {
    Ok(r) -> {
      atomics_put(r, slot, value)
      Nil
    }
    Error(_) -> Nil
  }
}

fn wal_hit() -> Bool {
  case ctx_ref() {
    Ok(r) -> atomics_get(r, s_wal_hit) == 1
    Error(_) -> False
  }
}

/// 見張りがこの要求に配った WAL(cancel を送った時点の値。応答の文に出す)
fn wal_bytes() -> Int {
  case ctx_ref() {
    Ok(r) -> int.max(0, atomics_get(r, s_wal_alloc) - 1)
    Error(_) -> 0
  }
}

/// クエリのプロセスの heap(上限の 128MB に対する実測)。結果を集め終えた時点と、応答の JSON を組み終えた時点の大きい方。
/// GC で縮んだ後の値なので、実際の最大より小さいことがある(上限で落ちた要求は上限の値を記録する)
fn note_heap() -> Nil {
  let words: Int =
    coerce(element(
      2,
      process_info(coerce(process.self()), a("total_heap_size")),
    ))
  let bytes = words * system_info(a("wordsize"))
  case ctx_ref() {
    Error(_) -> Nil
    Ok(r) ->
      case atomics_get(r, s_heap) < bytes {
        True -> {
          atomics_put(r, s_heap, bytes)
          Nil
        }
        False -> Nil
      }
  }
}

/// 締め切りで kill したときの段:waiting(経路・プール・SCRAM)| running(文が走っている)|
/// committing(全文が済んで COMMIT か Sync の返事を待っている)。要求ごとの atomics に置き、クエリのプロセスと
/// epgsql の接続のプロセス(dleam_pg_text)が書き、締め切りで kill するときに handler が読む。message にしないのは、
/// kill の後に接続のプロセスから遅れて届く知らせが mist の handler の mailbox に残らないようにするため
fn phase(p: Phase) -> Term {
  set_phase(ctx(), p)
}

/// ref は要求ごとの atomics | undefined | none(無ければ何もしない)。戻り値は atom ok
pub fn set_phase(ref: Term, p: Phase) -> Term {
  case name_of(ref) {
    "undefined" | "none" -> a("ok")
    _ ->
      case p {
        Waiting -> atomics_put(ref, s_phase, 0)
        Running -> atomics_put(ref, s_phase, 1)
        Committing -> atomics_put(ref, s_phase, 2)
        // exchange(読みと書きを 1 つの命令で)にして、この後の wal_hit/0 の読みより前に、見張りから見えるようにする
        Done -> {
          atomics_exchange(ref, s_phase, 3)
          a("ok")
        }
      }
  }
}

fn read_phase(ref: Term) -> Phase {
  case atomics_get(ref, s_phase) {
    0 -> Waiting
    1 -> Running
    _ -> Committing
  }
}

// ---------------------------------------------------------------- 書けるかの問い

/// 1 列目は「書けない」:recovery の中か、pg_auto_failover の柵(昇格の stop_replication で
/// default_transaction_read_only = on にし、古い primary の降格を待つ間は書かせない)が立っている。
/// 柵の間も synchronous_standby_names は pg_basebackup で写した古い値のまま空でないことがあり、
/// 2 列目だけでは書ける primary と見誤る(実機の切り替えで 25006 が 400 で返った、便 dleam-ha)。
/// 柵は設定ファイル(pg_autoctl の ALTER SYSTEM)から来た値だけを見る。テナントの接続でも問うので、
/// テナントが自分の database・role の既定に入れた read-only(source が database・user)は柵と見ない
/// (見ると自分を 503 で締め出し、/sql から戻せなくなる。ゲート 2 r1 の P1-2)。
/// socket だけの server(listen_addresses = '')も書けないとみなす:pg_auto_failover が crash した旧 primary を pg_rewind の前の
/// crash recovery に起こす形(`postgres -h ''`)で、crash recovery が済むと recovery でなくなる(Dleam は standby.signal を使わない、S1-13b)。
/// TCP を開かないので standby が繋げず同期の受けを持てない、本番の primary ではない。前段はこの台を primary に採らず、
/// 自分の台の見張りの接続も持たない(smart shutdown を塞がない。S1-16d、M1 の 4 節)。
/// テナントの search_path に被せられないよう pg_catalog で名指す(dleam_pg_text の DO と同じ)
pub fn writable_query() -> String {
  "select (pg_catalog.pg_is_in_recovery() or exists (select from pg_catalog.pg_settings "
  <> "where pg_catalog.texteq(name, 'default_transaction_read_only') "
  <> "and pg_catalog.texteq(setting, 'on') "
  <> "and pg_catalog.texteq(source, 'configuration file')) "
  <> "or pg_catalog.texteq(pg_catalog.btrim(pg_catalog.current_setting('listen_addresses')), ''))::text, "
  <> "pg_catalog.current_setting('synchronous_standby_names')"
}

/// 新しい接続の確かめ:writable_query/0 に dleam_ddl の印の列(dleam_patchset・dleam.wal_rate)を足した問い
fn open_query() -> String {
  writable_query() <> ", " <> ddl_mode_columns()
}

/// 背景の確かめの問い:SQL の確かめと同じ列(書けるか 2 列・patch・印の 2 列、dleam_ws:sql_session_checks と同じ並び)に PG の起動の印を足す
pub fn refresh_query() -> String {
  writable_query()
  <> ", (select setting from pg_catalog.pg_settings "
  <> "where pg_catalog.texteq(name, 'dleam.protect_synchronous_commit') "
  <> "and pg_catalog.texteq(context, 'postmaster')), "
  <> ddl_mode_columns()
  <> ", pg_catalog.pg_postmaster_start_time()::text"
}

// ---------------------------------------------------------------- 実行の入口

/// Statements :: [{Sql, [none | {some, Bin}]}]、Begin :: none | {some, Sql}
///
/// Opts(IdP の SQL の口 dleam_idp_sql が使う):max_rows = user の文の Execute の行数(0 = 全部。止まった文の tag は SUSPENDED)、
/// finish = commit(既定)| rollback(Sync の後に ROLLBACK を送る。COMMIT の後の確かめは掛けない ── 書きは残らない)
///
/// 接続は role でなく**文の種類**で選ぶ(便 D2a、設計 39 `ddl-route.v0.md` の (2)):確かな DDL(dleam_sqlkind)を 1 文でも含む要求は
/// 要求ごと DDL の接続(`{ddl, Db}` の枠を取り、プール {Db, ddl}、startup に `_dleam.lane=ddl`)、無ければ DML のプール。
/// DML の接続に DDL が来たら(前段が頭の語で見落とした DDL)核が実行の前に E2(25001、接続違い)を返す ── 取引は何も commit していないので、
/// 要求を丸ごと 1 度だけ DDL の接続で流し直す。DDL の接続の E2 は来ない(来たら 2 度目として、核の誤りのまま 400・ddl_after_data)。
/// 流し直しの要求は記録の 1 行で、lane = ddl(S_LANE を DDL に上書きする)
pub fn execute(
  database: String,
  role: String,
  password: String,
  statements: Statements,
  begin: Option(String),
  opts: Term,
) -> Result(List(pg.StatementResult), pg.ExecError) {
  case is_map(opts) {
    False -> panic as "function_clause"
    True -> Nil
  }
  pd_put(a("dleam_exec_opts"), opts)
  try_after(
    fn() {
      case lane_of(statements) {
        Ddl -> on_lane(Ddl, database, role, password, statements, begin)
        Dml ->
          case on_lane(Dml, database, role, password, statements, begin) {
            Error(pg.Postgres(pg_error)) as error ->
              case is_ddl_join(coerce(pg_error)) {
                True -> {
                  pd_erase(a("dleam_exec_fresh"))
                  reset_for_rerun()
                  // 流し直しは DDL の接続の時計(ddl.deadline_ms)で流す:受付からの締め切りを DDL の接続の分だけ延ばす
                  // (DML の 11 秒で切らない。便 D2b、D2a の柏木 P1-1、鷹野の決め)
                  extend_deadline(ddl_deadline_extra_ms(Ddl))
                  on_lane(Ddl, database, role, password, statements, begin)
                }
                False -> error
              }
            result -> result
          }
      }
    },
    fn() {
      pd_erase(a("dleam_exec_opts"))
      pd_erase(a("dleam_exec_fresh"))
    },
  )
}

/// 呼び手(spawn_limited の待ち)の締め切りを Ms 延ばす。spawn_limited の外(試し・IdP の口)では何もしない
fn extend_deadline(ms: Int) -> Nil {
  let slot = pd_get(a("dleam_deadline_extend"))
  case size(slot) == 2 {
    True -> {
      send(element(1, slot), #(element(2, slot), a("extend"), ms))
      Nil
    }
    False -> Nil
  }
}

/// 要求の文のうち確かな DDL を 1 つでも含めば ddl、無ければ dml。文の並び(DML 先か DDL 先か)は見ない
pub fn lane_of(statements: Statements) -> Lane {
  case list.any(statements, fn(s) { sqlkind_has_ddl(s.0) }) {
    True -> Ddl
    False -> Dml
  }
}

/// 核の E2(接続違い。設計 39 の (3)):SQLSTATE 25001・文言の頭 `DDL cannot join a transaction`(テナントが RAISE で偽れるのは
/// 自分の要求の流し直し 1 回だけ。Q2 の `postgres_verdict` の文言の見分けと同じ作り)
pub fn ddl_join_marker() -> String {
  "DDL cannot join a transaction"
}

pub fn is_ddl_join(e: Term) -> Bool {
  case size(e) >= 3 && tag(e) == "pg_error" {
    True -> {
      let message = element(2, e)
      let code = element(3, e)
      case same(code, "25001") && is_binary(message) {
        True -> string.starts_with(coerce(message), ddl_join_marker())
        False -> False
      }
    }
    False -> False
  }
}

/// Lane の枠を取って、その接続の種類で 1 回流す
fn on_lane(
  lane: Lane,
  database: String,
  role: String,
  password: String,
  statements: Statements,
  begin: Option(String),
) -> Result(List(pg.StatementResult), pg.ExecError) {
  meter_put(s_lane, lane_code(lane))
  // DDL の接続の枠 {ddl, Db}(dleam_third。テナントに 1 本、出口と同時に持てる)を取ってから流す
  third_with_ddl(database, lane, fn() {
    execute_lane(database, role, password, statements, begin, lane, 0)
  })
}

fn lane_code(lane: Lane) -> Int {
  case lane {
    Dml -> 1
    Ddl -> 2
  }
}

/// E2 の流し直しの前に、1 度目(DML の接続)が要求ごとの atomics に書いた数えを 0 に戻す(記録は流し直しの側の 1 行)。
/// - S_END:1 度目の終わり(ReadyForQuery)で 1 が立っている。戻さないと、流し直しの文を送った後に締め切り・heap の上限で kill された時、
///   プールが in_flight を false と読み、終わりを待たずに接続を閉じる(便 SW2 の待ちが外れ、核の session が数えの外に残る)。
///   handler の await_end も待たずに 1 度目の統計で記録を組む
/// - S_STMTS_DONE・S_ROWS・S_BYTES は足し込みで、戻さないと 1 度目の分が二重に乗る(statements_done が文の数を越える)
/// - S_WAL・S_FPI・S_PAGES・CPU の前後と出どころは、流し直しが終わりまで受けなければ書き替わらず 1 度目の値が残る
fn reset_for_rerun() -> Nil {
  case ctx_ref() {
    Ok(r) ->
      list.each(
        [
          s_end,
          s_stmts_done,
          s_rows,
          s_bytes,
          s_wal,
          s_fpi,
          s_pages,
          s_cpu_before,
          s_cpu_after,
          s_cpu_src,
        ],
        fn(slot) { atomics_put(r, slot, 0) },
      )
    Error(_) -> Nil
  }
}

fn execute_lane(
  database: String,
  role: String,
  password: String,
  statements: Statements,
  begin: Option(String),
  lane: Lane,
  retry: Int,
) -> Result(List(pg.StatementResult), pg.ExecError) {
  let first =
    execute_once(database, role, password, statements, begin, lane, retry)
  let once = case first {
    RetryFresh(why) -> {
      // M6a:借りた遊んでいる接続が、文を 1 つも走らせないうちに核に閉じられた(見張りの遊ぶ接続の閉じ 57P05 と貸しの入れ違い、
      // 遊んでいる間の切断)。その接続だけを捨て、同じ要求を新しい接続で 1 度だけ流し直す(2 度目は今の扱い)。distrust は呼ばない
      logger_notice(
        "dleam: a pooled connection of ~ts was closed before the request ran (~ts); retrying once on a new connection",
        [coerce(database), coerce(why)],
      )
      pd_put(a("dleam_exec_fresh"), True)
      execute_once(database, role, password, statements, begin, lane, retry)
    }
    other -> other
  }
  case once {
    Finished1(result) -> result
    RetryFresh(_) -> panic as "retry_fresh after a fresh retry"
  }
}

fn is_fresh() -> Bool {
  same(pd_get(a("dleam_exec_fresh")), True)
}

fn execute_once(
  database: String,
  role: String,
  password: String,
  statements: Statements,
  begin: Option(String),
  lane: Lane,
  retry: Int,
) -> Once {
  phase(Waiting)
  let t0 = now_us()
  let which = case is_fresh() {
    True -> a("new")
    False -> a("any")
  }
  let checked = pool_checkout(database, role, password, which, lane)
  case tag(checked), size(checked) {
    "ok", 4 -> {
      let conn = element(2, checked)
      let lease = element(3, checked)
      let kind = parse_kind(element(4, checked))
      meter_put(s_queue_us, int.max(1, now_us() - t0))
      let t1 = now_us()
      pd_put(a("dleam_lease_t0"), t1)
      case prepare(conn, kind, database, role, password, lane) {
        ConnLimit(_) if retry < conn_retries -> {
          lease_back(lease, Broken, a("none"))
          process.sleep(conn_backoff_ms(retry))
          execute_once(
            database,
            role,
            password,
            statements,
            begin,
            lane,
            retry + 1,
          )
        }
        ConnLimit(message) -> {
          lease_back(lease, Broken, a("none"))
          Finished1(Error(pg.Unavailable(message)))
        }
        Prepared(verified) -> {
          case kind {
            New(_) -> {
              meter_put(s_new_conn, 1)
              meter_put(s_connect_us, int.max(1, now_us() - t1))
            }
            Reuse -> Nil
          }
          let pid = backend_pid(conn)
          case conn_mode(conn, pid, kind, ddl_is_role(database, role)) {
            Error(_) if kind == Reuse -> {
              // 温まった接続の印の問いが通らない:核が遊んでいる接続を閉じた入れ違いでありうる(M6a)。印の問いは客の文でないので
              // 新しい接続で 1 度だけ流し直す
              lease_back(lease, Broken, verified)
              retry_or(
                fn() { Error(pg.Unavailable("mode check failed")) },
                "mode check failed",
              )
            }
            Error(error) -> {
              lease_back(lease, Broken, verified)
              Finished1(Error(error))
            }
            Ok(mode) ->
              admitted(
                conn,
                lease,
                verified,
                kind,
                statements,
                begin,
                database,
                role,
                pid,
                mode,
              )
          }
        }
        // 書ける確かめの問いが DB の誤りで返った(便 P1):客の要求にはその誤りのまま(400 の Postgres の誤り)
        CheckError(pg_error) -> {
          lease_back(lease, Broken, a("none"))
          Finished1(Error(pg.Postgres(pg_error)))
        }
        PrepFailed(error) -> {
          lease_back(lease, Broken, a("none"))
          Finished1(Error(error))
        }
      }
    }
    "error", 2 ->
      case name_of(element(2, checked)) {
        "busy" -> {
          meter_put(s_queue_us, int.max(1, now_us() - t0))
          Finished1(Error(pg.Busy))
        }
        "pool_down" -> Finished1(Error(pg.Unavailable("pool is down")))
        _ -> panic as "case_clause"
      }
    _, _ -> panic as "case_clause"
  }
}

fn parse_kind(k: Term) -> Kind {
  case is_tuple(k) {
    True -> New(element(2, k))
    False -> Reuse
  }
}

/// 文を流さずに接続を使う(登録の時の Parse・Describe と権限の引き。dleam_screen)。借りる・新しい接続の SCRAM と「書ける primary か」の
/// 確かめは execute/6 と同じ(枠も同じ database の 2 本)。Fun(Conn) の戻り値をそのまま返す。Fun が誤りの後に sync_required のまま
/// 残した接続は、ここで sync してから DISCARD ALL で白紙にする(戻せなければ接続を捨てる)。
/// -> Fun の値 | {error, Error}(Error は execute/6 と同じ形:{front, Message, Retryable}・{postgres, PgError}・{unavailable, Reason}・busy)
pub fn with_conn(
  database: String,
  role: String,
  password: String,
  fun: fn(Term) -> Term,
) -> Term {
  with_conn_retry(database, role, password, fun, 0)
}

fn with_conn_retry(
  database: String,
  role: String,
  password: String,
  fun: fn(Term) -> Term,
  retry: Int,
) -> Term {
  let checked = pool_checkout3(database, role, password)
  case tag(checked), size(checked) {
    "ok", 4 -> {
      let conn = element(2, checked)
      let lease = element(3, checked)
      let kind = parse_kind(element(4, checked))
      case prepare(conn, kind, database, role, password, Dml) {
        ConnLimit(_) if retry < conn_retries -> {
          pool_checkin(lease, Broken, a("none"))
          process.sleep(conn_backoff_ms(retry))
          with_conn_retry(database, role, password, fun, retry + 1)
        }
        ConnLimit(message) -> {
          pool_checkin(lease, Broken, a("none"))
          coerce(Error(pg.Unavailable(message)))
        }
        Prepared(verified) -> {
          let result = case try_any(fn() { fun(conn) }) {
            Ok(v) -> v
            Error(#(class, reason)) ->
              coerce(Error(pg.Unavailable(fmt("~p:~p", [class, reason]))))
          }
          let state = case
            try_any(fn() {
              epgsql_sync(conn)
              is_ok_empty(epgsql_squery(conn, "ROLLBACK"))
              && is_ok_empty(epgsql_squery(conn, "DISCARD ALL"))
            })
          {
            Ok(True) -> Clean
            _ -> Broken
          }
          pool_checkin(lease, state, verified)
          result
        }
        // 書ける確かめの問いが DB の誤り(負荷の下の 57014 など)で返った:鍵の確かめの口(dleam_screen・dleam_idp_sql)は
        // {postgres, _} を「鍵が Postgres に断られた」(401 bad_key)と読むので、今まで通り unavailable(503)で返す(便 P1 の追従)
        CheckError(_) -> {
          pool_checkin(lease, Broken, a("none"))
          coerce(Error(pg.Unavailable("writable check failed")))
        }
        PrepFailed(error) -> {
          pool_checkin(lease, Broken, a("none"))
          coerce(Error(error))
        }
      }
    }
    "error", 2 ->
      case name_of(element(2, checked)) {
        "busy" -> coerce(Error(pg.Busy))
        "pool_down" -> coerce(Error(pg.Unavailable("pool is down")))
        _ -> panic as "case_clause"
      }
    _, _ -> panic as "case_clause"
  }
}

/// Mode = unguarded(PG の中の上限が効いている database。前段の WAL の守りを掛けない)| guarded。
/// DDL の口(dleam_ddl の role)は unguarded の database だけで開く。断った要求は実行していない
fn admitted(
  conn: Term,
  lease: Term,
  verified: Term,
  kind: Kind,
  statements: Statements,
  begin: Option(String),
  database: String,
  role: String,
  pid: Int,
  mode: Mode,
) -> Once {
  // 便 D2a:DDL の role の断りは素の PG の台(engine = pg)だけ。核の台(engine = core)は role で何も選ばず、文の種類で接続を選ぶ
  // (核がテナントごとの WAL の帯域・DDL の列を持つ。DDL の role の DML・DDL も他の role と同じ)
  case
    ddl_is_role(database, role)
    && mode != Unguarded
    && engine_get() == Pg
    && !hold_test_ddl_allowed()
  {
    True -> {
      // SCRAM は通った(認証の数に入れる)。DDL の口は PG の中の上限が効いていない台では使えない
      meter_put(s_authed, 1)
      lease_back(lease, Clean, verified)
      Finished1(Error(pg.DdlUnavailable))
    }
    False ->
      // テナントの書き込みの速さの枠は認証の後に見る(認証していない呼び手に、その database が最近
      // WAL を多く出したことを見せない。ゲート 2 r1 の P1-4)。断った要求は実行していないので、
      // 記録では busy と同じく認証の数(クエリ数・単位数)に入れない。
      // PG の中の上限が効いている database には掛けない
      case mode == Unguarded {
        True -> {
          meter_put(s_authed, 1)
          run(
            conn,
            lease,
            verified,
            kind,
            statements,
            begin,
            database,
            pid,
            False,
          )
        }
        False -> {
          let admit = guard_admit(database)
          case tag(admit) {
            "true" -> {
              meter_put(s_authed, 1)
              run(
                conn,
                lease,
                verified,
                kind,
                statements,
                begin,
                database,
                pid,
                True,
              )
            }
            "ok" -> {
              // SCRAM が通った(温まった接続は、照合済みの password の印で借りた)
              meter_put(s_authed, 1)
              run(
                conn,
                lease,
                verified,
                kind,
                statements,
                begin,
                database,
                pid,
                True,
              )
            }
            "error" -> {
              lease_back(lease, Clean, verified)
              Finished1(Error(pg.Throttled(coerce(element(2, admit)))))
            }
            _ -> panic as "case_clause"
          }
        }
      }
  }
}

/// 接続を開いたときに読んだ印(prepare)を引く。覚えていない温まった接続(印の表を捨てた後・OS pid が読めなかった)は、
/// 要る(見張りが動いている・DDL の口)ときだけ 1 回問い直す。要らなければ guarded
fn conn_mode(
  conn: Term,
  pid: Int,
  kind: Kind,
  is_ddl: Bool,
) -> Result(Mode, pg.ExecError) {
  let needed = kind == Reuse && pid > 0 && { is_ddl || guard_enabled() }
  case ddl_mode(pid) {
    Unguarded -> Ok(Unguarded)
    Guarded -> Ok(Guarded)
    Undefined if needed ->
      case try_any(fn() { epgsql_squery(conn, ddl_mode_query()) }) {
        Ok(r) ->
          case tag(r), size(r) {
            "ok", 3 ->
              case rows_of(r) {
                [row] ->
                  case size(row) == 2 {
                    True -> {
                      let mode =
                        ddl_parse_mode(
                          null_to_bin(element(1, row)),
                          null_to_bin(element(2, row)),
                        )
                      ddl_remember_mode(pid, mode)
                      Ok(mode)
                    }
                    False -> Error(pg.Unavailable("mode check failed"))
                  }
                _ -> Error(pg.Unavailable("mode check failed"))
              }
            _, _ -> Error(pg.Unavailable("mode check failed"))
          }
        Error(_) -> Error(pg.Unavailable("mode check failed"))
      }
    Undefined -> Ok(Guarded)
  }
}

/// {ok, Cols, Rows} の Rows(リストでなければ空)
fn rows_of(r: Term) -> List(Term) {
  let rows = element(3, r)
  case is_list(rows) {
    True -> coerce(rows)
    False -> []
  }
}

/// Lane:接続の種類(ddl = DDL の接続の startup:statement_timeout 85 秒・`_dleam.lane=ddl`、dml = アプリの startup)
fn prepare(
  conn: Term,
  kind: Kind,
  database: String,
  role: String,
  password: String,
  lane: Lane,
) -> Prep {
  case kind {
    Reuse -> Prepared(a("none"))
    New(hash) -> {
      let target = ddl_target(lane, pt_get(a("dleam_pg_target")))
      let host = map_get(a("host"), target)
      // socket は active N(epgsql の既定は active true):backend が速く行を出すと、接続のプロセスの mailbox に socket の中身が
      // 際限なく溜まり、kill の後にプールが送る cancel(接続のプロセスへの cast)がその後ろに並んで、切るまでの統計の問いが
      // 上限の 1 秒の内に届かない(便 f0 r3、du.mjs の 19 で実測:heap の上限で kill した要求が du 1)。active N なら
      // 読む速さを接続のプロセスが決め、溜まりは N 回の読みまで(背圧は backend の書きへ返る)
      let opts =
        target
        |> maps_put(a("database"), binary_to_list(database), _)
        |> maps_put(a("codecs"), coerce([]), _)
        |> maps_put(a("socket_active"), coerce(socket_active), _)
      case
        try_exit(fn() {
          epgsql_connect(conn, host, binary_to_list(role), password, opts)
        })
      {
        Error(reason) -> connect_failed(reason)
        Ok(r) -> connect_result(r, conn, hash, database, role, password)
      }
    }
  }
}

fn connect_result(
  r: Term,
  conn: Term,
  hash: Term,
  database: String,
  role: String,
  password: String,
) -> Prep {
  case tag(r), size(r) {
    "ok", 2 ->
      // 開いた接続でも、書ける primary に繋がったかを確かめる(見張りとの間の窓を塞ぐ)。役の口(dleam_role、便 P1b)が答えれば
      // SQL の問いを流さない:P の CPU が詰まっても確かめが客の文の列に並ばない。印(dleam_ddl)は前に読んだこの database の値
      case role_check(database, role, password) {
        RoleWritable(mode) -> {
          ddl_remember_mode(backend_pid(conn), coerce(mode))
          Prepared(hash)
        }
        RoleNotWritable -> not_writable()
        RoleSql -> sql_check(conn, hash, database)
      }
    "error", 2 -> {
      let reason = element(2, r)
      case is_err(reason) {
        True ->
          case err_code(reason) {
            "53300" -> ConnLimit(err_message(reason))
            // 核が起き上がる最中・止まる最中(57P03)も、核の席が埋まっている時と同じく間を置いて借り直す(便 K2b、核の持ち越し #7)。
            // 打ち直しが尽きれば今まで通り unavailable(503)。タグの conn_limit は「核が今は受けられない」の意
            "57P03" -> ConnLimit(err_message(reason))
            code ->
              case unavailable_code(code) {
                True -> PrepFailed(pg.Unavailable(err_message(reason)))
                False -> PrepFailed(pg.Postgres(pg_error(reason)))
              }
          }
        False ->
          case name_of(reason) {
            // epgsql は認証の段の ErrorResponse を atom に縮める。Neon は認証の失敗を Postgres の項目で返さず、自分の 400(`code` も `severity` も空、retryable)で返す
            // (見本 bad_password)。driver と yumemi が同じに読むよう、その形に合わせる
            "invalid_password" ->
              PrepFailed(pg.Front(
                "password authentication failed for user '" <> role <> "'",
                True,
              ))
            "invalid_authorization_specification" ->
              PrepFailed(pg.Front(
                "authorization failed for user '" <> role <> "'",
                True,
              ))
            _ -> connect_failed(reason)
          }
      }
    }
    _, _ -> panic as "try_clause"
  }
}

fn connect_failed(reason: Term) -> Prep {
  let message = fmt("connect: ~p", [reason])
  // 締め切り・接続の拒み(核が混んでいる)では全部のプールを捨てない(便 C5、設計 D1 4.2 の 2)
  probe_open_failed(message, reason)
  PrepFailed(pg.Unavailable(message))
}

/// 役の口(dleam_role)で書けるかを読む。RoleWritable(Mode)(SQL の問いを飛ばす)| RoleNotWritable(切り替えの類)| RoleSql(今どおり SQL の確かめ)。
/// 答えて「書ける」でも、この database の印(Mode)を覚えていなければ SQL の確かめで読む(覚える)
fn role_check(database: String, role: String, password: String) -> RoleCheck {
  case name_of(role_ask()) {
    "writable" -> {
      // 覚えた印の期限が来ていれば、客の開けは覚えた印のまま通し、背景で SQL の確かめを 1 本流して入れ替える(便 P1d)
      let mode =
        role_lookup_mode(database, fn() {
          coerce(refresh_check(database, role, password))
        })
      case name_of(mode) {
        "undefined" -> RoleSql
        _ -> RoleWritable(mode)
      }
    }
    "not_writable" -> {
      role_forget()
      RoleNotWritable
    }
    // 同期の受け手の無い primary(single・wait_primary):SQL の確かめで synchronous_standby_names が空なのと同じく書けない
    "unsynced" -> {
      role_forget()
      RoleNotWritable
    }
    "no_answer" -> {
      role_forget()
      RoleSql
    }
    "none" -> RoleSql
    _ -> panic as "case_clause"
  }
}

/// 背景の確かめ(便 P1d、dleam_role の期限):新しい接続を 1 本開け、確かめの 1 行を読んで閉じる。客の接続とは別の接続
/// (客の文の列に並ばない)。繋げない・問いが誤りで返った時は {error, _}(dleam_role が覚えた値を捨てる)。
/// 開く 1 本は台の予算 N から待たずに取る(便 Q3、監査 B-P0-1):空きが無ければ繋がず {error, busy}。閉じ終えたら返す。
/// 呼び手は dleam_role の確かめのプロセスで、切られて('DOWN')も registry が 1 本を返す
pub fn refresh_check(
  database: String,
  role: String,
  password: String,
) -> Result(List(Term), Term) {
  case name_of(pool_auth_take(0)) {
    "ok" ->
      try_after(fn() { refresh_conn(database, role, password) }, fn() {
        pool_auth_give()
      })
    _ -> Error(a("busy"))
  }
}

fn refresh_conn(
  database: String,
  role: String,
  password: String,
) -> Result(List(Term), Term) {
  let target = pt_get(a("dleam_pg_target"))
  let host = map_get(a("host"), target)
  let opts =
    target
    |> maps_put(a("database"), binary_to_list(database), _)
    |> maps_put(a("codecs"), coerce([]), _)
    |> maps_put(a("socket_active"), coerce(socket_active), _)
  let r = epgsql_connect4(host, binary_to_list(role), password, opts)
  case tag(r), size(r) {
    "ok", 2 -> {
      let c = element(2, r)
      try_after(
        fn() {
          let q = epgsql_squery(c, refresh_query())
          case tag(q), size(q) {
            "ok", 3 ->
              case rows_of(q) {
                [row] ->
                  Ok(list.map(coerce_tuple_list(row), fn(v) { null_to_bin(v) }))
                _ -> Error(a("no_row"))
              }
            "error", 2 -> Error(element(2, q))
            _, _ -> panic as "case_clause"
          }
        },
        fn() { try_any(fn() { epgsql_close(c) }) },
      )
    }
    "error", 2 -> Error(element(2, r))
    _, _ -> panic as "case_clause"
  }
}

@external(erlang, "erlang", "tuple_to_list")
fn coerce_tuple_list(t: Term) -> List(Term)

/// SQL の確かめ:書けるかの 2 列と、PG の中の速さの上限の印(dleam_ddl)を 1 つの問いで(往復は増やさない)
fn sql_check(conn: Term, hash: Term, database: String) -> Prep {
  let r = epgsql_squery(conn, open_query())
  case tag(r), size(r) {
    "ok", 3 ->
      case rows_of(r) {
        [row] ->
          case
            size(row) == 4
            && same(element(1, row), "false")
            && !same(element(2, row), "")
          {
            True ->
              case string.trim(coerce(element(2, row))) {
                "" -> not_writable()
                _ -> {
                  let mode =
                    ddl_parse_mode(
                      null_to_bin(element(3, row)),
                      null_to_bin(element(4, row)),
                    )
                  ddl_remember_mode(backend_pid(conn), mode)
                  role_remember_mode(database, mode)
                  Prepared(hash)
                }
              }
            False -> not_writable()
          }
        _ -> not_writable()
      }
    // 確かめの問い自体が DB の誤りで返った(負荷の下の 57014 など):primary でないとは分からない。その誤りのまま客へ返す
    // (切り替えの類 503 `writable check failed` にしない。便 P1、T12 r3 の F13)。DB に届かない側(08・57P01..03・53300)
    // の字と、誤りの形が無い失敗(socket が閉じた等)だけが今まで通りの unavailable。
    // check_error は繋ぐ時の断り({postgres, _})と分けるための印:execute は {postgres, _} に、with_conn は unavailable に替える
    "error", 2 -> {
      let error = element(2, r)
      case is_err(error) {
        True ->
          case unavailable_code(err_code(error)) {
            True -> PrepFailed(pg.Unavailable("writable check failed"))
            False -> CheckError(pg_error(error))
          }
        False -> PrepFailed(pg.Unavailable("writable check failed"))
      }
    }
    _, _ -> not_writable()
  }
}

/// 繋いだ台が書けない。プールは捨てず、見張りを即座に回すだけ(台を疑うのは見張りの判定で、判定が替われば
/// 見張りが全プールを捨てる)。1 テナントの接続で見えたことで全テナントのプールを捨てない
fn not_writable() -> Prep {
  probe_now()
  PrepFailed(pg.Unavailable("connected node is not a writable primary"))
}

// ---------------------------------------------------------------- 1 要求を流す

fn param(p: Option(String)) -> Term {
  case p {
    option.None -> a("null")
    option.Some(bin) -> coerce(bin)
  }
}

fn exec_opts() -> Term {
  let o = pd_get(a("dleam_exec_opts"))
  case is_map(o) {
    True -> o
    False -> coerce(dict.new())
  }
}

fn finish_opt() -> Term {
  maps_get(a("finish"), exec_opts(), a("commit"))
}

fn run(
  conn: Term,
  lease: Term,
  verified: Term,
  kind: Kind,
  statements: Statements,
  begin: Option(String),
  database: String,
  pid: Int,
  guarded: Bool,
) -> Once {
  let ref = make_ref()
  // この台の Postgres が核か素か(経路表のクラスタの行の engine、dleam_engine)。この要求の間は同じ値で通す
  let engine = engine_get()
  // backend の CPU:新しい接続は 0 から(接続を開いた分も、この要求の CPU に入れる)、温まった接続は借りた時点の値から。
  // 核の台は /proc を読まない(backend は OS の pid を持たない)。CPU は backend 自身に統計の問いで聞き(4 列目)、
  // 起点は前の要求の終わりの値か頭の問い。計測の出どころの印(3)を最初に立てる
  let have_before = case engine {
    Core -> {
      meter_put(s_cpu_src, cpu_src_core)
      True
    }
    Pg ->
      case kind {
        Reuse -> read_cpu(pid, s_cpu_before)
        New(_) -> True
      }
  }
  // 統計の起点(便 f0 r2):新しい接続は、確かめの後に統計を温めて書き切らせてから起点を読む(startup と確かめの問いの分を
  // 最初の要求に付けない。dleam_pg_text:warm_stats_query/0、対話の口と同じ)。起点は pipeline の頭の統計の問いで読む(undefined)。
  // 温めが通らなければ起点を取れない:統計は読まない(多く取る向きに倒さない ── 最小の 1)。
  // 温まった接続は同じ接続の前の要求の終わりの値(覚えていなければ要求の前にも読む)
  let base = stats_base(conn, kind, coerce(pid), engine)
  let t0 = now_us()
  let phase_now = pd_get(a("dleam_phase"))
  let plan =
    dict.from_list([
      #(a("ref"), ref),
      #(
        a("max_bytes"),
        pt_get_default(a("dleam_max_response_bytes"), a("infinity")),
      ),
      #(a("os_pid"), coerce(pid)),
      #(a("engine"), coerce(engine)),
      #(
        a("statements"),
        coerce(list.map(statements, fn(s) { #(s.0, list.map(s.1, param)) })),
      ),
      // 単文も明示の取引で包み、COMMIT の前の確かめを通す
      #(a("begin"), case begin {
        option.None -> coerce("BEGIN")
        option.Some(b) -> coerce(b)
      }),
      #(a("phase"), case name_of(phase_now) {
        "undefined" -> a("none")
        _ -> phase_now
      }),
      #(a("max_rows"), maps_get(a("max_rows"), exec_opts(), coerce(0))),
      #(a("finish"), finish_opt()),
      // この要求が出した WAL・FPI の件数・触ったページを接続の backend の統計の前後で読む(DU の元。見張りが
      // 止まっていても読む、便 f0)。起点は上の stats_base/4
      #(a("wal_stats"), base),
    ])
  // 実行中の台の WAL を見張りに配らせる(配った分が上限を超えれば見張りが cancel を送る)。cast で、待たない
  guard_watch(pid, conn, database, guarded)
  let outcome_raw = case
    try_exit_after(
      fn() {
        // 同期の待ちが cancel で解かれた WARNING を拾う(epgsql は notice を command に渡さない)
        let n = epgsql_set_notice_receiver(conn, coerce(process.self()))
        case tag(n) {
          "ok" -> Nil
          _ -> panic as "badmatch"
        }
        // 経路表の柵(dleam_route):締め切りを超えて走っている文は drainer が cancel する
        route_running(database, conn)
        pg_text_run(conn, coerce(plan))
      },
      fn() { route_not_running() },
    )
  {
    Ok(o) -> o
    Error(exit) -> coerce(#(a("exit"), exit))
  }
  // この command の返事を 1 つでも受けたか(dleam_pg_text が最初の返事で 1 度だけ送る印。返事・'DOWN' より先に届いている)
  let started = take_first_reply(ref)
  // 返事を全部受けた。見張りはこれより後に cancel を送らない(送るのは running の間だけ。下の wal_hit/0 と対)
  phase(Done)
  let #(rows, notices) = drain(ref, conn, dict.new(), [])
  meter_put(s_exec_us, int.max(1, now_us() - t0))
  // この要求が出した WAL(統計の前後の差)。テナントの速さの枠に引く値。読めなければ undefined。
  // 記録の値(S_WAL・S_FPI・S_PAGES、DU の元)は接続のプロセスが終わりを受けた時点で書いている(dleam_pg_text の note_end、
  // 便 f0 r3:クエリのプロセスが kill された要求も、接続のプロセスが終わりまで受ければ書かれる)
  let wal = outcome_stat("wal_bytes", outcome_raw)
  remember_base(engine, coerce(pid), outcome_raw)
  // 借りた時点の値が読めなかったときは、生まれてからの累計を要求の CPU と誤らないよう後も読まない
  case engine {
    Core -> core_cpu(kind, base, outcome_raw)
    Pg -> have_before && read_cpu(pid, s_cpu_after)
  }
  guard_unwatch(pid, database, wal, guarded)
  // 見張りが cancel を送った(か送ろうとした)接続は戻さない(遅れて届いた cancel が次の要求の文を止めないように)
  let hit = wal_hit()
  let back = fn(state: LeaseState) {
    case hit {
      True -> Broken
      False -> state
    }
  }
  case parse_outcome(outcome_raw) {
    TooLarge(bytes, _) -> {
      // 上限を超えた:接続のプロセスは cancel の後に終わりまで受けた(受け切れなければ待ちを諦めた)。切るまでの統計は
      // 接続のプロセスが書いた。この接続は捨てる(遅れて届いた cancel が次の要求の文を止めないように)
      lease_back(lease, Broken, verified)
      note_heap()
      Finished1(Error(pg.ResponseTooLarge(bytes)))
    }
    OkOut(result) -> {
      lease_back(lease, back(timed_settle(conn, result)), verified)
      pd_put(a("dleam_stmts"), maps_get(a("stmts"), result, coerce([])))
      note_heap()
      let metas = map_get(a("results"), result)
      // 元の `rollback orelse committed_safely(…)`:確かめ(distrust の副作用を持つ)は 1 回だけ
      case same(finish_opt(), a("rollback")) {
        True -> Finished1(Ok(results(metas, rows)))
        False ->
          case committed_check(result, notices) {
            Error(reason) -> Finished1(Error(pg.Unavailable(reason)))
            Ok(_) -> Finished1(Ok(results(metas, rows)))
          }
      }
    }
    PgFail(error, result) ->
      case hit && err_code(error) == "57014" {
        True -> {
          // 見張りの cancel で止まった。取引は Postgres が巻き戻した(Sync の後の COMMIT は ROLLBACK になる)
          lease_back(lease, Broken, verified)
          pd_put(a("dleam_stmts"), maps_get(a("stmts"), result, coerce([])))
          note_heap()
          Finished1(Error(pg.WalLimit(wal_bytes())))
        }
        False -> {
          lease_back(lease, back(timed_settle(conn, result)), verified)
          pd_put(a("dleam_stmts"), maps_get(a("stmts"), result, coerce([])))
          note_heap()
          Finished1(failure(conn, err_code(error), error, begin))
        }
      }
    CopyNotSupported -> {
      // COPY は HTTP の口では流せない。server は CopyData を待っているので、この接続は捨てる
      lease_back(lease, Broken, verified)
      Finished1(
        Error(
          pg.Postgres(
            pg_error_of(
              a("error"),
              "0A000",
              "COPY is not supported over the HTTP interface",
              [#(a("severity"), coerce("ERROR"))],
            ),
          ),
        ),
      )
    }
    Fatal(error, info) -> {
      // backend が FATAL で session を終えた(M6a)。この接続だけを捨てる
      lease_back(lease, Broken, verified)
      pd_put(a("dleam_stmts"), maps_get(a("stmts"), info, coerce([])))
      note_heap()
      case
        kind == Reuse
        && fatal_kind(error) == IdleClose
        // 元の `not maps:get(started, Info, true)`:最初の返事より前(started = false)の閉じだけ流し直す
        && same(maps_get(a("started"), info, coerce(True)), False)
      {
        True ->
          retry_or(
            fn() { fatal_outcome(error, info) },
            "FATAL 57P05 before the first reply",
          )
        False -> Finished1(fatal_outcome(error, info))
      }
    }
    Closed(reason) -> {
      // closed・sync_required
      lease_back(lease, Broken, verified)
      case kind == Reuse && closed_before_reply(outcome_raw, started) {
        True -> retry_or(fn() { lost(reason) }, "closed before the first reply")
        False -> Finished1(lost(reason))
      }
    }
    Exited(reason) -> {
      lease_back(lease, Broken, verified)
      case kind == Reuse && closed_before_reply(outcome_raw, started) {
        True ->
          retry_or(
            fn() { lost(reason) },
            "the connection process ended before the request was sent",
          )
        False -> Finished1(lost(reason))
      }
    }
  }
}

fn parse_outcome(o: Term) -> Outcome {
  case tag(o), size(o) {
    "response_too_large", 3 -> TooLarge(coerce(element(2, o)), element(3, o))
    "ok", 2 -> OkOut(element(2, o))
    "error", 3 -> PgFail(element(2, o), element(3, o))
    "copy_not_supported", 0 -> CopyNotSupported
    "fatal", 3 -> Fatal(element(2, o), element(3, o))
    "error", 2 -> Closed(element(2, o))
    "exit", 2 -> Exited(element(2, o))
    _, _ -> panic as "case_clause"
  }
}

/// 流し直しの印を返すか(この要求でまだ流し直していない)、流し直した後なら Otherwise()(今の扱い)。fun にするのは、lost/1 の
/// distrust を流し直す時に呼ばないため
fn retry_or(
  otherwise: fn() -> Result(List(pg.StatementResult), pg.ExecError),
  why: String,
) -> Once {
  case is_fresh() {
    True -> Finished1(otherwise())
    False -> RetryFresh(why)
  }
}

/// 要求の終わりの統計の値を次の要求の起点に覚える。核の台は覚えない:要求の間にその接続で流れる分(借りるときの SCRAM の
/// 確かめの sync、返すときの ROLLBACK・DISCARD ALL、settle の別流し、conn_mode の問い)の CPU が次の要求に付かないよう、
/// 次の要求の頭の問いで読み直す(便 C10f r2、柏木 ゲート 2 P1-1)。素の台は今のまま
pub fn remember_base(engine: Engine, pid: Term, outcome: Term) -> Term {
  case engine {
    Core -> guard_remember_wal(pid, undefined())
    Pg -> guard_remember_wal(pid, outcome_stat("wal_after", outcome))
  }
}

/// 統計の起点:{true, 起点 | undefined(要求の頭で読む)} | false(読まない)
pub fn stats_base(conn: Term, kind: Kind, pid: Term, engine: Engine) -> Term {
  case kind {
    Reuse -> coerce(#(True, guard_last_wal(pid)))
    New(_) -> {
      // 前段が要求ごとに包む文のうち、新しい backend で catalog を冷えたまま読むのは COMMIT の前の確かめ(DO の plpgsql の
      // 翻訳)。これも温めに入れる:同じ問い(select 1)が新しい接続と温まった接続で同じページになる(du.mjs の 16)。
      // 1 往復の simple Query で 2 文(DO が断れば ── テナントが role の既定で synchronous_commit を下げた ── 温めは通らない)
      let warm =
        pg_text_sync_commit_check() <> "; " <> pg_text_warm_stats_query(engine)
      case try_any(fn() { epgsql_squery(conn, warm) }) {
        Ok(rs) ->
          case is_list(rs) && list.length(coerce(rs)) == 2 {
            True ->
              case list.any(coerce(rs), fn(r: Term) { tag(r) == "error" }) {
                False -> coerce(#(True, undefined()))
                True -> coerce(False)
              }
            False -> coerce(False)
          }
        Error(_) -> coerce(False)
      }
    }
  }
}

/// COMMIT の後の確かめ。ok | {unknown, Reason}
pub fn committed_safely(result: Term, notices: List(Term)) -> Term {
  case committed_check(result, notices) {
    Ok(_) -> a("ok")
    Error(reason) -> coerce(#(a("unknown"), reason))
  }
}

fn committed_check(result: Term, notices: List(Term)) -> Result(Nil, String) {
  let names = map_get(a("sync_names"), result)
  case list.any(notices, sync_wait_canceled) {
    True ->
      // 外からの cancel(または締め切りの cancel)で同期の待ちが解かれた。手元では commit 済み、受け手に在るかは分からない
      Error(
        "the commit's wait for the synchronous standby was canceled; "
        <> "it is committed locally but may not be on the standby",
      )
    False ->
      case tag(names), size(names) {
        "ok", 2 ->
          case string.trim(coerce(element(2, names))) {
            "" -> {
              // 同期の受け手を外した台に書いた(待っていた COMMIT が解かれた、または温まった接続で空の台に当たった)
              probe_distrust(
                "synchronous_standby_names is empty after the commit",
              )
              Error(
                "synchronous_standby_names is empty after the commit; "
                <> "it is committed locally but may not be on the standby",
              )
            }
            _ -> Ok(Nil)
          }
        _, _ ->
          Error("could not confirm synchronous_standby_names after the commit")
      }
  }
}

fn sync_wait_canceled(n: Term) -> Bool {
  case is_err(n) && name_of(err_severity(n)) == "warning" {
    True -> string.contains(err_message(n), "synchronous replication")
    False -> False
  }
}

fn failure(
  conn: Term,
  code: String,
  error: Term,
  begin: Option(String),
) -> Result(List(pg.StatementResult), pg.ExecError) {
  case unavailable_code(code) {
    True -> {
      probe_distrust(code <> " " <> err_message(error))
      Error(pg.Unavailable(err_message(error)))
    }
    False if code == "25006" ->
      // read-only の取引で書いた。テナントが READ ONLY を頼んだのでなければ、台が standby に
      // 降りた可能性を確かめる(降りていれば書けない primary に当たったので 503)
      case read_only_requested(begin) || still_writable(conn) {
        True -> Error(pg.Postgres(pg_error(error)))
        False -> {
          probe_now()
          Error(pg.Unavailable("node is no longer a writable primary"))
        }
      }
    False -> Error(pg.Postgres(pg_error(error)))
  }
}

fn read_only_requested(begin: Option(String)) -> Bool {
  case begin {
    option.Some(b) -> string.contains(b, "READ ONLY")
    option.None -> False
  }
}

fn still_writable(conn: Term) -> Bool {
  case try_any(fn() { epgsql_squery(conn, writable_query()) }) {
    Ok(r) ->
      case tag(r), size(r) {
        "ok", 3 ->
          case rows_of(r) {
            [row] ->
              size(row) == 2
              && same(element(1, row), "false")
              && !same(element(2, row), "")
            _ -> False
          }
        _, _ -> False
      }
    Error(_) -> False
  }
}

fn lost(reason: Term) -> Result(List(pg.StatementResult), pg.ExecError) {
  let message = fmt("connection lost: ~p", [reason])
  probe_distrust(message)
  Error(pg.Unavailable(message))
}

// ---------------------------------------------------------------- 核のメモリの断り・切り・遊ぶ接続の閉じ(M6a)・DDL のための終わらせ(X8)

/// 核の見張りの切りの DETAIL(核 business/dleam-core の guest/layer/intr_sig.c の mem_kill_check、host/MEM.md の「切り(3)」)。
/// 核の切りは普通 `FATAL 53200 out of memory` で来るが、名替えの外の CHECK_FOR_INTERRUPTS が先に拾うと素の FATAL 57P01 で終わる
/// (核 M5 の P1-1)。57P01 はこの DETAIL が付いている時だけメモリの切りと読む(管理者の停止・primary の替わりの 57P01 は今の扱い)。
/// 核の文が替われば dleam_exec_test の core_texts_test が落ちる(DLEAM_CORE_SRC に核の木を渡した時)
pub fn mem_kill_detail() -> String {
  "The server ended this session to stay within its memory line."
}

/// FATAL の ErrorResponse の分け:mem_kill(核の帳簿の断り・見張りの切り。その要求の失敗)| idle_close(核が遊んでいる接続を
/// 閉じた 57P05。素の idle_session_timeout と同じ字)| ddl_evict(核が DDL を塞ぐ DML の session を終わらせた、ddl_evict/2)|
/// other(今の扱い:DB に届かない側として全部のプールを捨てる)
pub fn fatal_kind(error: Term) -> FatalKind {
  case err_code(error) {
    "53200" -> MemKill
    "57P01" ->
      case list.key_find(err_extra(error), a("detail")) {
        Ok(d) ->
          case is_binary(d) {
            True ->
              case string.contains(coerce(d), mem_kill_detail()) {
                True -> MemKill
                False -> Other
              }
            False -> Other
          }
        Error(_) -> Other
      }
    "57P05" -> IdleClose
    code ->
      case ddl_evict(code, err_message(error)) {
        True -> DdlEvict
        False -> Other
      }
  }
}

/// 核の X6(契約 2026-12-08_05)の FATAL か:DDL が 1000ms 待っても入れない時、ロックを持ったまま client の読みで止まる DML の
/// session を 53000 で終わらせる。文言の頭は /sql の ERROR の断り(X7)と同じ字(server.gleam の ddl_running_marker)。
/// /v2・TCP(dleam_ws:core_close/2)もこれで分ける
pub fn ddl_evict(code: String, message: String) -> Bool {
  case code {
    "53000" -> string.starts_with(message, server_ddl_running_head())
    _ -> False
  }
}

/// FATAL を受けた要求の答え。Info は dleam_pg_text の {fatal, _, Info}(stage = 受けた段)。
/// COMMIT を送る前の段(wal_before・main)で受けたら取引は核の側で流れている(session ごと終わった):
///   mem_kill はその要求の 400(code 53200、本文は Postgres の message。57P01 の切りも 53200 で返す)、idle_close は 503(流し直せない時だけ)、
///   ddl_evict は Postgres のエラーのまま返す(server.gleam の postgres_outcome が X7 の断りと同じ 503 + Retry-After 1・
///   busy/ddl_running に写す。流し直さない)。
/// COMMIT の返事を待つ段より後(commit・check・discard・wal_after)は、COMMIT が通ったか・受け手に在るか分からないので 503
/// (要件「200 は 2 か所に書けた後だけ」、役員 2026-10-13)。mem_kill・idle_close・ddl_evict では distrust を呼ばない
/// (1 テナントの重さ・DDL で台の全部の客のプールを捨てない)。other は今まで(閉じを sock_closed で受けた時)と同じく distrust して 503
pub fn fatal_outcome(
  error: Term,
  info: Term,
) -> Result(List(pg.StatementResult), pg.ExecError) {
  let code = err_code(error)
  let message = err_message(error)
  let stage = name_of(maps_get(a("stage"), info, a("main")))
  let before = stage == "main" || stage == "wal_before"
  case fatal_kind(error), before {
    MemKill, True ->
      Error(
        pg.Postgres(pg_error_of(
          err_severity(error),
          "53200",
          message,
          err_extra(error),
        )),
      )
    DdlEvict, True -> Error(pg.Postgres(pg_error(error)))
    IdleClose, True ->
      Error(pg.Unavailable(
        "the database closed the idle connection ("
        <> code
        <> " "
        <> message
        <> "); the request did not run",
      ))
    Other, _ -> {
      probe_distrust("FATAL " <> code <> " " <> message)
      Error(pg.Unavailable(message))
    }
    _, False ->
      Error(pg.Unavailable(
        "the database session ended (FATAL "
        <> code
        <> " "
        <> message
        <> ") while the commit was in flight; it may be committed locally but is not confirmed "
        <> "on the standby",
      ))
  }
}

/// 接続が閉じた(socket の閉じ・接続のプロセスの終わり)のが、この command の返事を 1 つも受けないうちか。そうなら backend は
/// COMMIT に届いていない(extended protocol の返事は Sync で書き出され、Sync の ReadyForQuery は Sync の後の COMMIT を読む前に書き出される。
/// 最初の Sync の ReadyForQuery を受けていない)。文は走っていたかもしれないが、取引は session と一緒に流れて何も commit していない
/// (客が文に COMMIT を書いた要求はこの前提の外 ── 前段は客の COMMIT を断っていない。M6a のゲート 2 の P1)。
/// 借りた遊んでいる接続なら、核が遊んでいる間に閉じた接続と貸しの入れ違い(M6a)
pub fn closed_before_reply(outcome: Term, started: Bool) -> Bool {
  case tag(outcome), size(outcome) {
    "error", 2 -> {
      let reason = element(2, outcome)
      case
        name_of(reason) == "sock_closed"
        || tag(reason) == "sock_error"
        && size(reason) == 2
      {
        True -> !started
        False -> False
      }
    }
    "exit", 2 -> !started
    _, _ -> False
  }
}

/// 08(接続)・57P01..03(管理者による停止・crash・起動中)・53300(接続数の上限)は DB に届かない側
pub fn unavailable_code(code: String) -> Bool {
  case code {
    "08" <> _ -> True
    // 57P05(idle-session timeout):核が遊んでいる接続を閉じた字(M6a)。DB に届かない側ではない
    "57P05" -> False
    "57P0" <> _ -> True
    "53300" -> True
    _ -> False
  }
}

// ---------------------------------------------------------------- 接続を池へ返す

/// 取引が閉じていて DISCARD ALL が通っていれば clean(文が失敗しても、Sync の後の COMMIT が ROLLBACK になって閉じる)。
/// そうでなければ(文の中で BEGIN を重ねた・COMMIT の後に開いた など)ROLLBACK と DISCARD ALL を別に流して戻す
/// 核の接続を池へ返す。借りてから返すまでを記録の lease_us に(便 C1、設計 D0 の 2.1 節)
fn lease_back(lease: Term, state: LeaseState, verified: Term) -> Term {
  let t = pd_get(a("dleam_lease_t0"))
  case is_integer(t) {
    True -> meter_put(s_lease_us, int.max(0, now_us() - coerce(t)) + 1)
    False -> Nil
  }
  pool_checkin(lease, state, verified)
}

/// 返す時の後始末の時間を記録の return_us に。DISCARD ALL を pipeline の終わりに重ねて済んだ要求は 0
fn timed_settle(conn: Term, result: Term) -> LeaseState {
  let t0 = now_us()
  let state = settle(conn, result)
  meter_put(s_return_us, int.max(0, now_us() - t0) + 1)
  state
}

fn settle(conn: Term, result: Term) -> LeaseState {
  // #{txstatus := $I, discarded := ok}
  case
    same(maps_get(a("txstatus"), result, undefined()), 73)
    && same(maps_get(a("discarded"), result, undefined()), a("ok"))
  {
    True -> Clean
    False ->
      case
        // 元は ROLLBACK が {ok,[],[]} でなければ badmatch で止まり、DISCARD ALL を送らない(&& は短絡)
        try_any(fn() {
          is_ok_empty(epgsql_squery(conn, "ROLLBACK"))
          && is_ok_empty(epgsql_squery(conn, "DISCARD ALL"))
        })
      {
        Ok(True) -> Clean
        _ -> Broken
      }
  }
}

fn backend_pid(conn: Term) -> Int {
  case
    try_any(fn() {
      let os_pid = epgsql_backend_pid(conn)
      meter_put(s_pid, os_pid)
      os_pid
    })
  {
    Ok(p) -> p
    Error(_) -> 0
  }
}

/// 核の台の CPU(便 C10f):統計の問いの 4 列目(backend 自身の `dleam.backend_cpu_ns`)の前後。新しい接続の起点は 0
/// (接続を開いた分も入れる、素の台と同じ)、温まった接続の起点は前の要求の終わりの値(Base。覚えていなければ頭の問いの値)。
/// 終わりが読めない・起点が分からない・減ったときは書かない(0 のまま = 計らなかった。/proc へは落とさない)
pub fn core_cpu(kind: Kind, base: Term, outcome: Term) -> Bool {
  let after = outcome_stat("cpu_after", outcome)
  let before = case kind {
    New(_) -> coerce(0)
    Reuse ->
      case size(base) == 2 && same(element(1, base), True) {
        True -> {
          let start = element(2, base)
          case size(start) == 4 && is_integer(element(4, start)) {
            True -> element(4, start)
            False -> outcome_stat("cpu_before", outcome)
          }
        }
        False -> outcome_stat("cpu_before", outcome)
      }
  }
  case is_integer(before) && is_integer(after) {
    True -> {
      let b: Int = coerce(before)
      let af: Int = coerce(after)
      case af >= b {
        True -> {
          meter_put(s_cpu_before, b)
          meter_put(s_cpu_after, af)
          True
        }
        False -> False
      }
    }
    False -> False
  }
}

/// Slot は s_cpu_before | s_cpu_after。読めなければ書かず(0 のまま = 計らなかった)False を返す
fn read_cpu(pid: Int, slot: Int) -> Bool {
  let r = cpu_read(pid)
  case tag(r), size(r) {
    "ok", 3 -> {
      meter_put(slot, coerce(element(2, r)))
      meter_put(s_cpu_src, case name_of(element(3, r)) {
        "schedstat" -> 1
        _ -> 2
      })
      True
    }
    _, _ -> False
  }
}

fn outcome_stat(key: String, outcome: Term) -> Term {
  let m = case tag(outcome), size(outcome) {
    "ok", 2 -> element(2, outcome)
    "error", 3 -> element(3, outcome)
    "response_too_large", 3 -> element(3, outcome)
    _, _ -> undefined()
  }
  case is_map(m) {
    True -> maps_get(a(key), m, undefined())
    False -> undefined()
  }
}

// ---------------------------------------------------------------- 行と文の結果

fn drain(
  ref: Term,
  conn: Term,
  acc: Dict(Int, List(List(Option(String)))),
  notices: List(Term),
) -> #(Dict(Int, List(List(Option(String)))), List(Term)) {
  case take_msg(ref, conn) {
    Row(i, payload) -> {
      let prev = case dict.get(acc, i) {
        Ok(rows) -> rows
        Error(_) -> []
      }
      drain(ref, conn, dict.insert(acc, i, [row(payload), ..prev]), notices)
    }
    Notice(n) -> drain(ref, conn, acc, [n, ..notices])
    Drained -> #(acc, notices)
  }
}

fn results(
  metas: Term,
  rows: Dict(Int, List(List(Option(String)))),
) -> List(pg.StatementResult) {
  let metas: List(#(List(#(String, Int, Int, Int, Int, Int)), String)) =
    coerce(metas)
  list.index_map(metas, fn(meta, i) {
    let #(cols, tag) = meta
    let columns =
      list.map(cols, fn(c) { pg.Column(c.0, c.1, c.2, c.3, c.4, c.5) })
    let rs = case dict.get(rows, i) {
      Ok(r) -> list.reverse(r)
      Error(_) -> []
    }
    pg.StatementResult(columns, rs, tag)
  })
}

fn row(payload: BitArray) -> List(Option(String)) {
  case payload {
    <<_count:16, bin:bytes>> -> cells(bin, [])
    _ -> panic as "function_clause"
  }
}

fn cells(bin: BitArray, acc: List(Option(String))) -> List(Option(String)) {
  case bin {
    <<>> -> list.reverse(acc)
    <<len:32-signed, rest:bytes>> ->
      case len == -1 {
        True -> cells(rest, [option.None, ..acc])
        False ->
          case rest {
            <<value:bytes-size(len), rest2:bytes>> ->
              cells(rest2, [option.Some(coerce(value)), ..acc])
            _ -> panic as "function_clause"
          }
      }
    _ -> panic as "function_clause"
  }
}

/// Gleam の dleam/pg.PgError に合わせた tuple
fn pg_error(e: Term) -> pg.PgError {
  pg_error_of(err_severity(e), err_code(e), err_message(e), err_extra(e))
}

fn pg_error_of(
  sev: Term,
  code: String,
  message: String,
  extra: List(#(Term, Term)),
) -> pg.PgError {
  let get = fn(k: String) -> Option(String) {
    case list.key_find(extra, a(k)) {
      Ok(v) -> option.Some(coerce(v))
      Error(_) -> option.None
    }
  }
  let severity = case list.key_find(extra, a("severity")) {
    Ok(s) -> coerce(s)
    Error(_) -> string.uppercase(atom.to_string(atom.cast_from_dynamic(sev)))
  }
  pg.PgError(
    message,
    code,
    get("detail"),
    get("hint"),
    get("position"),
    get("internal_position"),
    get("internal_query"),
    severity,
    get("where"),
    get("table_name"),
    get("column_name"),
    get("schema_name"),
    get("data_type_name"),
    get("constraint_name"),
    get("file"),
    get("line"),
    get("routine"),
  )
}

// ---------------------------------------------------------------- クエリのプロセスの制限つき実行

/// Fun をクエリのプロセスで走らせる。heap の上限(語)で kill、Timeout(ms)を過ぎれば外から kill。
/// Gleam の dleam/server.Limited:{finished, Value} | {timed_out, Phase} | heap_exceeded | {crashed, Reason}
/// 終わったら(kill を含む)要求ごとの atomics と文ごとの計量を、handler の計量(dleam_meter)に渡す。
pub fn spawn_limited(
  fun: fn() -> Term,
  timeout_ms: Int,
  max_heap_words: Int,
) -> Limited {
  let parent: Term = coerce(process.self())
  let tag = make_ref()
  let ctx = atomics_new(s_count, [])
  let #(pid, mon) =
    spawn_monitor_heap(
      fn() {
        pd_put(a("dleam_phase"), ctx)
        // 締め切りを延ばす口(便 D2b、D2a の柏木 P1-1):E2 の流し直しが DDL の接続の時計を頼む(extend_deadline/1)
        pd_put(a("dleam_deadline_extend"), #(parent, tag))
        let value = fun()
        note_heap()
        send(parent, #(tag, value, pd_erase(a("dleam_stmts"))))
        Nil
      },
      max_heap_words,
    )
  limited_wait(pid, mon, tag, ctx, now_ms() + int.max(0, timeout_ms), False)
}

/// 締め切り(Deadline、monotonic の ms)まで終わりを待つ。query のプロセスが E2 の流し直しで {Tag, extend, Ms} を送ったら、1 度だけ
/// 締め切りを Ms 延ばす(DML の接続の締め切り + DDL の接続との差 = DDL の接続の締め切り。便 D2b、D2a の柏木 P1-1、鷹野の決め)
fn limited_wait(
  pid: Term,
  mon: Term,
  tag: Term,
  ctx: Term,
  deadline: Int,
  extended: Bool,
) -> Limited {
  let left = int.max(0, deadline - now_ms())
  case wait_event(pid, mon, tag, left) {
    Extend(ms) ->
      case extended {
        False ->
          limited_wait(pid, mon, tag, ctx, deadline + int.max(0, ms), True)
        True -> limited_wait(pid, mon, tag, ctx, deadline, extended)
      }
    Value(value, stmts) -> {
      demonitor(mon, [a("flush")])
      meter_stash_context(ctx, case name_of(stmts) {
        "undefined" -> coerce([])
        _ -> stmts
      })
      Finished(value)
    }
    DownKilled -> {
      // heap の上限で kill した:プールが cancel を送り、接続のプロセスは終わりまで受ける。記録の行と応答(du)を組む前に
      // その終わりを上限つきで待つ(便 f0 r3)
      pg_text_await_end(ctx)
      meter_stash_context(ctx, coerce([]))
      HeapExceeded
    }
    DownOther(reason) -> {
      meter_stash_context(ctx, coerce([]))
      Crashed(fmt("~p", [reason]))
    }
    Timeout -> {
      // kill の前に段を読む(kill の後に接続が COMMIT を受けても、締め切りの時点の段で答える)
      let at = read_phase(ctx)
      exit_with(pid, a("kill"))
      await_down(mon, pid)
      // 返事が kill と競った場合は捨てる
      flush_reply(tag)
      // 文を送った後なら、プールが cancel を送り、接続のプロセスは終わりまで受ける。記録の行と応答(du)を組む前に
      // その終わりを上限つきで待つ(便 f0 r3)
      pg_text_await_end(ctx)
      meter_stash_context(ctx, coerce([]))
      TimedOut(coerce(at))
    }
  }
}
