//// epgsql の独自 command:文を extended protocol で流し、結果を text 形式のまま受ける。
////
//// 1 回の送信に次を並べる(往復は 1 つ):
////
////   [Q WAL の統計(起点が分からないときだけ)] /
////   BEGIN … / 文ごとの Parse・Bind(引数も結果も全部 text、型 OID 0)・Describe・Execute /
////   SET CONSTRAINTS ALL IMMEDIATE / DO(synchronous_commit の確かめ)/ Sync /
////   Q COMMIT / Q current_setting('synchronous_standby_names') / Q DISCARD ALL / [Q WAL の統計]
////
//// - 単文も BEGIN で包む。文が synchronous_commit を下げていれば(`SET LOCAL`・`set_config`)、DO が 42501 を
////   上げて取引は流れる。遅延の制約の trigger が COMMIT の時に下げる道は、SET CONSTRAINTS で DO の前に発火させて塞ぐ
//// - COMMIT は Sync の後の simple query で送る。文が失敗して取引が壊れていれば、この COMMIT が ROLLBACK になり、
////   後ろの問いと DISCARD ALL が通る(失敗のときに往復が増えない)。COMMIT の時の失敗(40001 など)は文の失敗と同じに返す
//// - COMMIT の後に synchronous_standby_names を問う。同期の受け手を待っていた COMMIT が設定を空にされて解かれた場合や、
////   温まった接続で空になった台に書いた場合を、呼び手が「結果が分からない」として拾う(backend は message の間に設定を読み直す)
//// - 同期の待ちが cancel で解かれたときの WARNING は NoticeResponse で来る。epgsql は notice を command に渡さず
////   notice の受け手へ送るので、呼び手が受け手になって拾う(dleam_exec)
//// - `wal_stats`:要求が出した WAL と FPI の件数と触ったページを、その接続の backend の統計
////   (pg_stat_get_backend_wal・pg_stat_get_backend_io(自分の pid))の前後の差で数える(便 dleam-guard r4 の裁定 1・2。
////   ページと FPI は便 f0 で足した。DU の元で、見張りが止まっていても読む)。
////   統計は backend が手すきになった時点(ReadyForQuery の前)に書かれるが、前の書き出しから 1 秒たっていなければ
////   書かずに持ち越し、手すきのまま 10 秒たつまで書かない(lab3 の Postgres 18 で実測、results の r4)。
////   そこで synchronous_standby_names の問いで pg_stat_force_next_flush() を打ち、その問いの終わりで必ず書かせる。
////   後ろの問いで読む値はこの要求の分まで入っている。前の要求も同じく書き切っているので、起点は同じ接続の前の要求の
////   後ろの値(呼び手が覚えて渡す。新しい接続は 0)。分からないときだけ前にも問いを置いて読む。
////   名は全部 pg_catalog で書く(テナントは同じ名の関数を自分の schema に置ける)。DISCARD ALL の後に読むので、
////   テナントが session に残した設定(stats_fetch_consistency など)は効かない
////
//// DataRow は解かずに、そのまま呼び手(クエリのプロセス)へ `{dleam_row, Ref, Index, Payload}` で送る ──
//// 行が epgsql の接続プロセスに溜まらず、呼び手の heap の上限で縛れる。同じ送り手からの message は順序が
//// 保たれるので、sync_command の返りを受けた時点で行は全部呼び手の mailbox に在る。
////
//// 応答の byte は DataRow を受けるたびに数え(`max_bytes`)、超えた時点で cancel を送り、以後の DataRow は呼び手へ送らず
//// 終わりまで受ける(その間の WAL とページを終わりの統計で読む。`{dleam_overflow, Ref, Bytes}` を先に呼び手へ送る)。
////
//// 終わり(最後の ReadyForQuery)を受けたら、統計の差を要求ごとの atomics(S_WAL・S_FPI・S_PAGES)に書いて S_END を立てる。
//// クエリのプロセスが締め切り・heap の上限で kill されても接続のプロセスは生きている(プールに link)ので、プールは閉じる前に
//// S_END を上限なしで待ち(await_end_drain/2、便 SW2)、handler は記録の行と応答を組む前に上限つきで待つ(await_end/2)。
//// handler の側で待っても立たなければ DU は最小の 1
//// 行数・byte・文ごとの計量(行数・byte・返事までの時間)は要求ごとの atomics と Result の `stmts` に残す。
////
//// 進み具合は要求ごとの atomics(`phase`、dleam_exec:spawn_limited/3 が作る)に running | committing で書く。
//// 締め切りで kill するときに、文がまだ走っているのか(400)、全文が済んで COMMIT の返事を待っているのか(503)を分けるため。
////
//// 【Gleam 化の注】この module は `dleam_pg_text`(src/dleam_pg_text.erl の玄関)の中身。Gleam は同名で引数の数の違う関数を
//// 持てないので、`await_end/1`・`wal_stats_query/0`・`warm_stats_query/0` は `await_end_default/1`・`wal_stats_query_current/0`・
//// `warm_stats_query_current/0` の名でここに在り、玄関が元の名で出す。

import gleam/bit_array
import gleam/dict.{type Dict}
import gleam/dynamic.{type Dynamic}
import gleam/dynamic/decode
import gleam/erlang/process.{type Pid}
import gleam/int
import gleam/list
import gleam/option.{type Option, None, Some}

// ---------------------------------------------------------------- dleam_ctx.hrl の -define

const s_phase = 1

const s_rows = 6

const s_bytes = 7

const s_stmts_done = 8

const s_cpu_after = 12

const s_cpu_src = 13

const s_wal = 17

const s_fpi = 19

const s_pages = 20

const s_end = 21

/// 上限で切った要求の終わりを待つ上限(ms)。鷹野 f0 r3「上限 1 秒」
const end_wait_ms = 1000

// ---------------------------------------------------------------- 型

/// 送る文の種類
pub type StmtKind {
  User
  Control
}

/// wal_before | main(Sync まで)| commit | check | discard | wal_after
pub type Stage {
  WalBefore
  Main
  Commit
  Check
  Discard
  WalAfter
}

pub type Engine {
  Pg
  Core
}

/// backend の統計の 1 回の読み:{WAL の byte, FPI の件数, 触ったページ}。核の台(engine = core)は 4 つ目に backend の CPU
/// (ns、`dleam.backend_cpu_ns`。読めなければ undefined)が付く(便 C10f)。NoStats は undefined
pub type Stats {
  Stats3(Int, Int, Int)
  Stats4(Int, Int, Int, Dynamic)
  NoStats
}

/// epgsql_command の返り値の形
pub type Action {
  Noaction(Dynamic, St)
  SendMulti(List(#(Int, BitArray)), Dynamic, St)
  Finish(Dynamic, Done, Dynamic)
  SyncRequired(SyncReason)
  Unknown
}

pub type Done {
  Done
}

pub type SyncReason {
  CopyNotSupported
}

/// 進み具合(dleam_exec:set_phase/2 の第 2 引数)
pub type Progress {
  Running
  Committing
}

/// 呼び手へ送る message
pub type RowMsg {
  DleamRow(ref: Dynamic, index: Int, payload: BitArray)
}

pub type OverflowMsg {
  DleamOverflow(ref: Dynamic, bytes: Int)
}

pub type FirstReplyMsg {
  DleamFirstReply(ref: Dynamic)
}

/// ffi の await_reply の返り
pub type AwaitMsg {
  Reply(Dynamic)
  Overflow(Int)
  Down(Dynamic)
  Timeout
}

pub type MonitorKind {
  Process
}

pub type DemonitorOpt {
  Flush
}

pub type CommandKind {
  Cast
}

pub type TimeUnit {
  Millisecond
  Microsecond
}

/// 元の `-record(st, …)`(同じ項の形:`{st, …}`)
pub type St {
  St(
    // 送る文:[{Kind, Sql, Params}]
    stmts: List(#(StmtKind, BitArray, List(Option(BitArray)))),
    reply_to: Pid,
    ref: Dynamic,
    // none | atomics の ref
    phase: Dynamic,
    // user の文の数
    users: Int,
    stage: Stage,
    // まだ結果の来ていない文(送った順)
    pending: List(StmtKind),
    // 今受けている user の文の番号と列
    index: Int,
    columns: List(#(BitArray, Int, Int, Int, Int, Int)),
    // 済んだ user の文:[{Columns, Tag}](逆順)
    done: List(#(List(#(BitArray, Int, Int, Int, Int, Int)), BitArray)),
    // 最初の失敗の ErrorResponse
    error: Option(Dynamic),
    // Q COMMIT の tag
    commit_tag: Option(BitArray),
    // COMMIT の後の synchronous_standby_names({ok, Value} | {error, _} | not_sent)
    sync_names: Dynamic,
    // DISCARD ALL の結果(ok | {error, _} | not_sent)
    discarded: Dynamic,
    txstatus: Dynamic,
    wal_stats: Bool,
    wal_before_q: Bool,
    wal_before: Stats,
    wal_after: Stats,
    // 応答の byte の上限(DataRow の byte の合計、要求ごと)。超えたら cancel を送り、以後の行は捨てて終わりまで受ける
    max_bytes: Option(Int),
    // 上限を超えた時点の byte
    overflow: Option(Int),
    // backend の OS pid(上限で止めるときに CPU を読む)
    os_pid: Int,
    engine: Engine,
    bytes: Int,
    stmt_rows: Int,
    stmt_bytes: Int,
    last_us: Int,
    meters: List(Dict(Dynamic, Dynamic)),
    max_rows: Int,
    finish: BitArray,
    // この command の返事を 1 つでも受けたか(M6a:FATAL が最初の返事なら、backend は送った文を 1 つも終えていない)
    got: Bool,
  )
}

// ---------------------------------------------------------------- 外の関数

@external(erlang, "gleam_stdlib", "identity")
fn dyn(a: a) -> Dynamic

@external(erlang, "erlang", "binary_to_atom")
fn binary_to_atom(name: String) -> Dynamic

fn atom(name: String) -> Dynamic {
  binary_to_atom(name)
}

@external(erlang, "atomics", "get")
fn atomics_get(ref: Dynamic, slot: Int) -> Int

@external(erlang, "atomics", "put")
fn atomics_put(ref: Dynamic, slot: Int, value: Int) -> Dynamic

@external(erlang, "atomics", "add")
fn atomics_add(ref: Dynamic, slot: Int, value: Int) -> Dynamic

@external(erlang, "erlang", "monotonic_time")
fn monotonic_time(unit: TimeUnit) -> Int

@external(erlang, "erlang", "is_reference")
fn is_reference(d: Dynamic) -> Bool

@external(erlang, "erlang", "is_pid")
fn is_pid(d: Dynamic) -> Bool

@external(erlang, "erlang", "monitor")
fn monitor(kind: MonitorKind, pid: Dynamic) -> Dynamic

@external(erlang, "erlang", "demonitor")
fn demonitor(mon: Dynamic, opts: List(DemonitorOpt)) -> Dynamic

@external(erlang, "erlang", "exit")
fn exit(reason: Dynamic) -> a

@external(erlang, "erlang", "send")
fn send(to: Pid, msg: a) -> a

@external(erlang, "maps", "get")
fn maps_get2(key: Dynamic, map: Dynamic) -> Dynamic

@external(erlang, "maps", "get")
fn maps_get3(key: Dynamic, map: Dynamic, default: Dynamic) -> Dynamic

@external(erlang, "maps", "put")
fn maps_put(key: Dynamic, value: Dynamic, map: Dynamic) -> Dynamic

@external(erlang, "epgsql_sock", "async_command")
fn async_command(
  conn: Dynamic,
  kind: CommandKind,
  module: Dynamic,
  plan: Dynamic,
) -> Dynamic

@external(erlang, "epgsql_sock", "cancel")
fn epgsql_cancel(conn: Pid) -> Dynamic

@external(erlang, "dleam_engine", "get")
fn engine_get() -> Engine

@external(erlang, "dleam_engine", "cpu_column")
fn cpu_column(engine: Engine) -> BitArray

@external(erlang, "dleam_exec", "set_phase")
fn set_phase(ref: Dynamic, progress: Progress) -> Dynamic

@external(erlang, "dleam_cpu", "read")
fn cpu_read(os_pid: Int) -> Dynamic

@external(erlang, "dleam_pg_text_ffi", "await_reply")
fn ffi_await_reply(
  conn: Dynamic,
  mon: Dynamic,
  cref: Dynamic,
  ref: Dynamic,
  timeout: Dynamic,
) -> AwaitMsg

@external(erlang, "dleam_pg_text_ffi", "await_down")
fn ffi_await_down(mon: Dynamic, ms: Int) -> Bool

// ---------------------------------------------------------------- 問いの字

/// COMMIT の直前に流す確かめ。テナントは search_path に自分の関数や演算子を前置きできるので、名は全部 pg_catalog で書く
pub fn sync_commit_check() -> BitArray {
  <<
    "DO $dleam$BEGIN IF NOT (pg_catalog.texteq(pg_catalog.current_setting('synchronous_commit'), 'on') ":utf8,
    "OR pg_catalog.texteq(pg_catalog.current_setting('synchronous_commit'), 'remote_apply')) THEN ":utf8,
    "RAISE EXCEPTION USING ERRCODE = '42501', ":utf8,
    "MESSAGE = 'dleam: synchronous_commit was lowered to ' ":utf8,
    "OPERATOR(pg_catalog.||) pg_catalog.current_setting('synchronous_commit') ":utf8,
    "OPERATOR(pg_catalog.||) ' in this request; writes must wait for the synchronous standby, ":utf8,
    "so the transaction was rolled back'; ":utf8,
    "END IF; END$dleam$":utf8,
  >>
}

/// 要求の前後で読む、この backend の WAL の統計(byte)
/// 3 列:WAL の byte・FPI の件数・触ったページ(shared buffer の hit + read。read は read_bytes ÷ 8192 ── PG 18 の
/// reads は I/O の回数で、まとめ読みでは 1 回に複数ページ)。ページは object = relation(shared buffer)だけで、temp の表
/// (local buffer)は入れない。並列の worker のページは worker の backend に付くので入らない(WAL は leader に入る)。
/// 便 f0、tech _drafts/dleam/14-billing-unit/unit.v0.md の「実測の後の式」
/// 核の台(engine = core)だけ 4 列目に `current_setting('dleam.backend_cpu_ns', true)::bigint`(backend 自身の CPU、ns)を足す。
/// 素の台は今の 3 列のまま:`dleam.backend_cpu_ns` を読まない(素の PG ではテナントが SET できる placeholder、便 C10f)
/// (元の wal_stats_query/0。Gleam は同名で引数の数の違う関数を持てないので名を替えた)
pub fn wal_stats_query_current() -> BitArray {
  wal_stats_query(engine_get())
}

pub fn wal_stats_query(engine: Engine) -> BitArray {
  // OPERATOR(…) の書き方は優先順位が全部同じ(左から)なので、割り算は括弧で包む
  <<
    "select w.wal_bytes, w.wal_fpi, (select pg_catalog.sum(i.hits) OPERATOR(pg_catalog.+) ":utf8,
    "(pg_catalog.sum(i.read_bytes) OPERATOR(pg_catalog./) 8192) from pg_catalog.pg_stat_get_backend_io(pg_catalog.pg_backend_pid()) i ":utf8,
    "where pg_catalog.texteq(i.object, 'relation'))::bigint":utf8,
    cpu_column(engine):bits,
    " from pg_catalog.pg_stat_get_backend_wal(pg_catalog.pg_backend_pid()) w":utf8,
  >>
}

/// 新しい backend の起点の前に 1 回流す問い(便 f0):統計の問いを 1 度流して catalog を温め、問いの終わりで
/// backend を開いた分(startup・確かめの問い)の統計を書き切らせる(force)。この後に読んだ値が起点 ──
/// 開いた分は客に付かない(unit.v0「冷えた接続の分は顧客に払わせない」)。対話の口(dleam_ws:stats_baseline)と
/// HTTP の口(dleam_exec の新しい接続、f0 r2)が同じ字で流す(dleam.front_wrapped の一覧)
/// (元の warm_stats_query/0)
pub fn warm_stats_query_current() -> BitArray {
  warm_stats_query(engine_get())
}

pub fn warm_stats_query(engine: Engine) -> BitArray {
  <<
    "select pg_catalog.pg_stat_force_next_flush() from (":utf8,
    wal_stats_query(engine):bits,
    ") s":utf8,
  >>
}

// ---------------------------------------------------------------- run

/// Plan = #{statements => [{Sql, Params}], 'begin' => Sql, ref, phase => none | atomics の ref,
///         wal_stats => false | {true, 起点の統計 {WAL の byte, FPI の件数, ページ} | undefined}}
/// 戻り値:{ok, Result} | {error, PgError, Result} | copy_not_supported | {response_too_large, Bytes, Result | #{}} | {error, Reason}
///   | {fatal, PgError, #{stage, started, commit_tag, stmts}}(FATAL の ErrorResponse。backend は session を終えた、M6a)
///   Result = #{results => [{Columns, Tag}], txstatus, discarded, commit_tag, sync_names,
///              stmts => [#{ix, command, ok, rows, bytes, us}],
///              wal_bytes => この要求が出した WAL(統計の前後の差)| undefined(読まなかった・読めなかった),
///              wal_fpi => 同じく FPI の件数 | undefined, pages => 同じく触ったページ | undefined,
///              wal_after => 終わりの統計の値 {WAL, FPI, ページ}(次の要求の起点)| undefined}
/// 行は呼び手の mailbox に {dleam_row, Ref, Index, Payload} で届いている。
/// 返事は async の command(cast)で受ける:応答の上限を超えた後は、終わりを ?END_WAIT_MS だけ待って諦める(台が止まった・
/// ネットが切れたときに、応答を今と同じ時間の上限で返す)。超えていなければ sync_command と同じく終わりまで待つ
pub fn run(conn: Dynamic, plan: Dynamic) -> Dynamic {
  let ref = maps_get2(atom("ref"), plan)
  let mon = monitor(Process, conn)
  let cref =
    async_command(
      conn,
      Cast,
      atom("dleam_pg_text"),
      maps_put(atom("reply_to"), dyn(process.self()), plan),
    )
  await_reply(conn, mon, cref, ref, atom("infinity"), None)
}

fn too_large(over: Option(Int)) -> Dynamic {
  let bytes = case over {
    Some(n) -> dyn(n)
    None -> atom("undefined")
  }
  dyn(#(atom("response_too_large"), bytes, dict.new()))
}

fn await_reply(
  conn: Dynamic,
  mon: Dynamic,
  cref: Dynamic,
  ref: Dynamic,
  timeout: Dynamic,
  over: Option(Int),
) -> Dynamic {
  case ffi_await_reply(conn, mon, cref, ref, timeout) {
    Reply(result) -> {
      demonitor(mon, [Flush])
      result
    }
    Overflow(bytes) ->
      await_reply(conn, mon, cref, ref, dyn(end_wait_ms), Some(bytes))
    Down(reason) ->
      case over {
        None ->
          exit(dyn(#(reason, #(atom("dleam_pg_text"), atom("run"), [conn]))))
        Some(_) -> too_large(over)
      }
    // 超えた後、終わりまで受け切れなかった。呼び手は接続を捨てる(プールが閉じる)
    Timeout -> {
      demonitor(mon, [Flush])
      too_large(over)
    }
  }
}

/// 上限で切った要求(クエリのプロセスを kill した)の接続のプロセスが、pipeline の終わりまで受けるのを待つ。
/// 文を送った後(S_PHASE が running | committing)で、まだ終わっていないときだけ、上限 ?END_WAIT_MS(5 ms ごとに atomics を見る)。
/// -> true(終わった・待つ物が無い)| false(待っても終わらなかった)
/// (元の await_end/1。Gleam は同名で引数の数の違う関数を持てないので名を替えた)
pub fn await_end_default(ctx: Dynamic) -> Bool {
  await_end(ctx, end_wait_ms)
}

pub fn await_end(ctx: Dynamic, ms: Int) -> Bool {
  case is_reference(ctx) {
    True ->
      case in_flight(ctx) {
        False -> True
        True -> await_end_until(ctx, monotonic_time(Millisecond) + ms)
      }
    False -> True
  }
}

fn await_end_until(ctx: Dynamic, until: Int) -> Bool {
  case atomics_get(ctx, s_end) {
    1 -> True
    _ ->
      case monotonic_time(Millisecond) >= until {
        True -> False
        False -> {
          process.sleep(5)
          await_end_until(ctx, until)
        }
      }
  }
}

/// プール(dleam_pool の借り手の 'DOWN')が、cancel を送った接続を閉じる前に、接続のプロセスが pipeline の終わりまで受けるのを
/// **上限なしで**待つ(便 SW2、契約 2026-12-04_01)。核(SW1 の後)は cancel で同期の待ちを解かないので、時間で諦めて閉じると、
/// 核の session は待ち続けたまま前段の数え(枠・CONNECTION LIMIT・台の予算 N)から外れ、前段は数えの外で次の接続を開く。
/// 終わる(S_END)か、接続のプロセスが終わる(核が閉じた・プールが閉じた)まで待つ。5 ms ごとに atomics を見る。
/// 要求のプロセスの側(dleam_exec:spawn_limited、客への答えを組む前)は await_end/1 の上限つきのまま(客への 11 秒は替えない)。
/// -> true(終わった・待つ物が無い)| false(終わりを受ける前に接続のプロセスが終わった)
pub fn await_end_drain(ctx: Dynamic, conn: Dynamic) -> Bool {
  case is_reference(ctx) && is_pid(conn) {
    True ->
      case in_flight(ctx) {
        False -> True
        True -> {
          let mon = monitor(Process, conn)
          let result = await_end_drain_loop(ctx, mon)
          demonitor(mon, [Flush])
          result
        }
      }
    False -> True
  }
}

fn await_end_drain_loop(ctx: Dynamic, mon: Dynamic) -> Bool {
  case atomics_get(ctx, s_end) {
    1 -> True
    _ ->
      case ffi_await_down(mon, 5) {
        True -> atomics_get(ctx, s_end) == 1
        False -> await_end_drain_loop(ctx, mon)
      }
  }
}

/// 文を送り、まだ終わりを受けていない
pub fn in_flight(ctx: Dynamic) -> Bool {
  case is_reference(ctx) {
    True -> {
      let phase = atomics_get(ctx, s_phase)
      { phase == 1 || phase == 2 } && atomics_get(ctx, s_end) == 0
    }
    False -> False
  }
}

// ---------------------------------------------------------------- init・execute

/// `Plan` の読み。必須の key が無ければ maps:get が badkey で落ちる(元は function_clause)
pub fn init(plan: Dynamic) -> St {
  let statements = plan_statements(maps_get2(atom("statements"), plan))
  let begin = as_bits(maps_get2(atom("begin"), plan))
  let reply_to = as_pid(maps_get2(atom("reply_to"), plan))
  let ref = maps_get2(atom("ref"), plan)
  let user = list.map(statements, fn(s) { #(User, s.0, s.1) })
  let stmts =
    list.flatten([
      [#(Control, begin, [])],
      user,
      [
        #(Control, <<"SET CONSTRAINTS ALL IMMEDIATE":utf8>>, []),
        #(Control, sync_commit_check(), []),
      ],
    ])
  let wal_plan = maps_get3(atom("wal_stats"), plan, dyn(False))
  let #(wal_stats, before) = case wal_plan == dyn(False) {
    True -> #(False, NoStats)
    False -> {
      let assert Ok(b) = decode.run(wal_plan, decode.at([1], decode.dynamic))
      #(True, stats_of(b))
    }
  }
  let before_q = wal_stats && before == NoStats
  let max_bytes = case
    decode.run(maps_get3(atom("max_bytes"), plan, atom("infinity")), decode.int)
  {
    Ok(n) -> Some(n)
    Error(_) -> None
  }
  let assert Ok(os_pid) =
    decode.run(maps_get3(atom("os_pid"), plan, dyn(0)), decode.int)
  let assert Ok(max_rows) =
    decode.run(maps_get3(atom("max_rows"), plan, dyn(0)), decode.int)
  let engine = case
    maps_get3(atom("engine"), plan, atom("pg")) == atom("core")
  {
    True -> Core
    False -> Pg
  }
  let finish = case
    maps_get3(atom("finish"), plan, atom("commit")) == atom("rollback")
  {
    True -> <<"ROLLBACK":utf8>>
    False -> <<"COMMIT":utf8>>
  }
  St(
    stmts: stmts,
    reply_to: reply_to,
    ref: ref,
    phase: maps_get3(atom("phase"), plan, atom("none")),
    users: list.length(user),
    stage: case before_q {
      True -> WalBefore
      False -> Main
    },
    pending: list.map(stmts, fn(s) { s.0 }),
    index: 0,
    columns: [],
    done: [],
    error: None,
    commit_tag: None,
    sync_names: atom("not_sent"),
    discarded: atom("not_sent"),
    txstatus: atom("undefined"),
    wal_stats: wal_stats,
    wal_before_q: before_q,
    wal_before: before,
    wal_after: NoStats,
    max_bytes: max_bytes,
    overflow: None,
    os_pid: os_pid,
    engine: engine,
    bytes: 0,
    stmt_rows: 0,
    stmt_bytes: 0,
    last_us: 0,
    meters: [],
    max_rows: max_rows,
    finish: finish,
    got: False,
  )
}

fn as_bits(d: Dynamic) -> BitArray {
  let assert Ok(b) = decode.run(d, decode.bit_array)
  b
}

fn as_pid(d: Dynamic) -> Pid {
  let assert True = is_pid(d)
  unsafe_pid(d)
}

@external(erlang, "gleam_stdlib", "identity")
fn unsafe_pid(d: Dynamic) -> Pid

/// [{Sql, Params}]。Params の要素は null(NULL)か binary
fn plan_statements(d: Dynamic) -> List(#(BitArray, List(Option(BitArray)))) {
  let stmt = {
    use sql <- decode.field(0, decode.bit_array)
    use params <- decode.field(1, decode.list(param_decoder()))
    decode.success(#(sql, params))
  }
  let assert Ok(stmts) = decode.run(d, decode.list(stmt))
  stmts
}

fn param_decoder() -> decode.Decoder(Option(BitArray)) {
  decode.one_of(decode.map(decode.bit_array, Some), or: [
    decode.then(decode.dynamic, fn(d) {
      case d == atom("null") {
        True -> decode.success(None)
        False -> decode.failure(None, "null or binary")
      }
    }),
  ])
}

pub fn execute(sock: Dynamic, st: St) -> Action {
  let engine = st.engine
  let #(before, check, after) = case st.wal_stats {
    True -> #(
      case st.wal_before_q {
        True -> [#(81, <<wal_stats_query(engine):bits, 0>>)]
        False -> []
      },
      <<
        "select pg_catalog.current_setting('synchronous_standby_names'), ":utf8,
        "pg_catalog.pg_stat_force_next_flush()":utf8,
        0,
      >>,
      [#(81, <<wal_stats_query(engine):bits, 0>>)],
    )
    False -> #(
      [],
      <<
        "select pg_catalog.current_setting('synchronous_standby_names')":utf8,
        0,
      >>,
      [],
    )
  }
  let packets =
    list.flatten([
      before,
      list.flat_map(st.stmts, fn(s) { packets(s, st.max_rows) }),
      [
        #(83, <<>>),
        #(81, <<st.finish:bits, 0>>),
        #(81, check),
        #(81, <<"DISCARD ALL":utf8, 0>>),
      ],
      after,
    ])
  phase(Running, st)
  case st.users {
    0 -> phase(Committing, st)
    _ -> Nil
  }
  SendMulti(packets, sock, St(..st, last_us: monotonic_time(Microsecond)))
}

/// MaxRows は user の文の Execute の行数(0 = 全部)。行数で止まった文は PortalSuspended(`s`)で返り、tag は SUSPENDED
fn packets(
  stmt: #(StmtKind, BitArray, List(Option(BitArray))),
  max_rows: Int,
) -> List(#(Int, BitArray)) {
  let #(kind, sql, params) = stmt
  let bind =
    bit_array.concat([
      <<0, 0, 0:16, { list.length(params) }:16>>,
      bit_array.concat(list.map(params, param)),
      <<0:16>>,
    ])
  let describe = case kind {
    User -> [#(68, <<80, 0>>)]
    Control -> []
  }
  let rows = case kind {
    User -> max_rows
    Control -> 0
  }
  list.flatten([
    [#(80, <<0, sql:bits, 0, 0:16>>), #(66, bind)],
    describe,
    [#(69, <<0, rows:32>>)],
  ])
}

fn param(p: Option(BitArray)) -> BitArray {
  case p {
    None -> <<4_294_967_295:32>>
    Some(bin) -> <<{ bit_array.byte_size(bin) }:32, bin:bits>>
  }
}

fn phase(progress: Progress, st: St) -> Nil {
  set_phase(st.phase, progress)
  Nil
}

fn is_none_phase(st: St) -> Bool {
  st.phase == atom("none")
}

// ---------------------------------------------------------------- handle_message

/// FATAL(・PANIC)の ErrorResponse(M6a):backend は session を終え、続けて socket を閉じる。待っていると epgsql が閉じを
/// {error, sock_closed} にして誤りの中身(code)が消えるので、ここで command を終える。呼び手(dleam_exec)が code と段で分ける:
/// 核の見張りの切り・帳簿の断り(53200)はその要求の 400、遊ぶ接続の閉じ(57P05)は繋ぎ直し、COMMIT の返事を待つ段は結果の分からない 503。
/// Info:stage(受けた段)・started(この前に返事を受けていたか ── false なら backend は送った文を 1 つも終えていない。
/// extended protocol の返事は Sync・FATAL の時にまとめて書かれ、FATAL より前の返事は FATAL より先に届く)・stmts・commit_tag
pub fn handle_message(
  msg_type: Int,
  payload: Dynamic,
  sock: Dynamic,
  st: St,
) -> Action {
  case msg_type == 69 && is_fatal(payload) {
    True -> {
      mark_end(st)
      let info =
        map([
          #("stage", dyn(st.stage)),
          #("started", dyn(st.got)),
          #("commit_tag", opt_raw(st.commit_tag)),
          #("stmts", dyn(list.reverse(failed_statement(st)))),
        ])
      Finish(dyn(#(atom("fatal"), payload, info)), Done, sock)
    }
    False ->
      case st.got {
        True -> message(msg_type, payload, sock, st)
        False -> {
          // 最初の返事:呼び手に 1 度だけ知らせる(socket が閉じた {error, sock_closed} を、文を走らせる前の閉じか後の閉じかに分ける。
          // dleam_exec:closed_before_reply/2。同じ送り手の message の順で、返事と 'DOWN' より先に呼び手の mailbox に入る)
          send(st.reply_to, DleamFirstReply(st.ref))
          message(msg_type, payload, sock, St(..st, got: True))
        }
      }
  }
}

/// `#error{}`(epgsql.hrl:{error, Severity, Code, Codename, Message, Extra})
fn is_pg_error(d: Dynamic) -> Bool {
  decode.run(d, decode.at([0], decode.dynamic)) == Ok(atom("error"))
  && result_ok(decode.run(d, decode.at([5], decode.dynamic)))
  && !result_ok(decode.run(d, decode.at([6], decode.dynamic)))
}

fn result_ok(r: Result(a, b)) -> Bool {
  case r {
    Ok(_) -> True
    Error(_) -> False
  }
}

fn is_fatal(d: Dynamic) -> Bool {
  is_pg_error(d)
  && case decode.run(d, decode.at([1], decode.dynamic)) {
    Ok(sev) -> sev == atom("fatal") || sev == atom("panic")
    Error(_) -> False
  }
}

fn bytes_of(d: Dynamic) -> Result(BitArray, Nil) {
  case decode.run(d, decode.bit_array) {
    Ok(b) -> Ok(b)
    Error(_) -> Error(Nil)
  }
}

fn message(msg_type: Int, payload: Dynamic, sock: Dynamic, st: St) -> Action {
  case msg_type {
    // ParseComplete / BindComplete / CloseComplete
    49 | 50 | 51 -> Noaction(sock, st)
    // RowDescription / NoData(Sync の後の問いの列は要らない)
    84 ->
      case st.stage, bytes_of(payload) {
        Main, Ok(<<_:16, bin:bytes>>) ->
          Noaction(sock, St(..st, columns: columns(bin, [])))
        _, _ -> Noaction(sock, st)
      }
    110 -> Noaction(sock, St(..st, columns: []))
    // DataRow
    68 -> data_row(payload, sock, st)
    // PortalSuspended:Execute の行数で止まった(max_rows の時だけ来る。remote/verify R7)
    115 ->
      case st.stage {
        Main -> Noaction(sock, complete(<<"SUSPENDED":utf8>>, st))
        _ -> Unknown
      }
    // CommandComplete / EmptyQueryResponse
    67 -> {
      let assert Ok(bin) = bytes_of(payload)
      case st.stage {
        Main -> Noaction(sock, complete(tag(bin), st))
        Commit -> Noaction(sock, St(..st, commit_tag: Some(tag(bin))))
        Check -> Noaction(sock, st)
        Discard -> Noaction(sock, St(..st, discarded: atom("ok")))
        WalBefore | WalAfter -> Noaction(sock, st)
      }
    }
    73 ->
      case st.stage {
        Main -> Noaction(sock, complete(<<>>, st))
        _ -> Unknown
      }
    // ErrorResponse:main と commit の失敗は要求の失敗(最初の 1 つ)。main で失敗すれば以降の文は Sync まで読み捨てられる
    69 ->
      case is_pg_error(payload) {
        False -> Unknown
        True ->
          case st.stage, st.error {
            Main, None | Commit, None ->
              Noaction(
                sock,
                St(
                  ..st,
                  error: Some(payload),
                  pending: [],
                  meters: failed_statement(st),
                ),
              )
            Check, _ ->
              Noaction(sock, St(..st, sync_names: dyn(Error(payload))))
            Discard, _ ->
              Noaction(sock, St(..st, discarded: dyn(Error(payload))))
            _, _ -> Noaction(sock, st)
          }
      }
    // COPY は受けない。server は CopyFail を待つので、この接続は捨てる(呼び手が閉じる)
    71 | 72 -> SyncRequired(CopyNotSupported)
    // ReadyForQuery:(wal_before →)main → commit → check → discard(→ wal_after)の順に来る
    90 ->
      case bytes_of(payload) {
        Ok(<<status:8>>) -> ready_for_query(status, sock, st)
        _ -> Unknown
      }
    _ -> Unknown
  }
}

fn data_row(payload: Dynamic, sock: Dynamic, st: St) -> Action {
  let bin = case bytes_of(payload) {
    Ok(b) -> b
    Error(_) -> <<>>
  }
  case st.stage {
    Main ->
      case st.overflow {
        // 上限を超えた後の行:cancel が届くまでに来た分。送らず数えずに捨てる
        Some(_) -> Noaction(sock, st)
        None -> {
          let size = bit_array.byte_size(bin)
          let total = st.bytes + size
          let over = case st.max_bytes {
            Some(max) -> total > max
            None -> False
          }
          case over {
            // 上限を超えた:この行は送らず、文を cancel して pipeline の終わりまで受ける(終わりの統計の問いで切るまでの
            // ページと WAL を読む。便 f0 r3)。呼び手には超えたことを先に知らせる(終わりを上限つきで待たせる)。
            // cancel は自分(接続のプロセス)への cast で、この message の後に別の socket で送る。呼び手は接続を捨てる
            // (遅れて届いた cancel が次の要求の文を止めないように)
            True -> {
              meter_add(s_bytes, size, st)
              note_cpu(st)
              epgsql_cancel(process.self())
              send(st.reply_to, DleamOverflow(st.ref, total))
              Noaction(sock, St(..st, overflow: Some(total)))
            }
            False -> {
              meter_add(s_rows, 1, st)
              meter_add(s_bytes, size, st)
              send(st.reply_to, DleamRow(st.ref, st.index, bin))
              Noaction(
                sock,
                St(
                  ..st,
                  bytes: total,
                  stmt_rows: st.stmt_rows + 1,
                  stmt_bytes: st.stmt_bytes + size,
                ),
              )
            }
          }
        }
      }
    Check ->
      case bin {
        <<_:16, len:32-signed, value:bytes-size(len), _:bytes>> ->
          Noaction(sock, St(..st, sync_names: dyn(Ok(value))))
        _ -> Noaction(sock, st)
      }
    WalBefore -> Noaction(sock, St(..st, wal_before: stats_row_of(bin)))
    WalAfter -> Noaction(sock, St(..st, wal_after: stats_row_of(bin)))
    _ -> Noaction(sock, st)
  }
}

fn ready_for_query(status: Int, sock: Dynamic, st: St) -> Action {
  case st.stage == WalAfter || { st.stage == Discard && !st.wal_stats } {
    True -> {
      let st1 = St(..st, txstatus: dyn(status))
      let delta = delta_of(st1.wal_before, st1.wal_after)
      let result0 =
        map([
          #("results", dyn(list.reverse(st1.done))),
          #("txstatus", dyn(status)),
          #("discarded", st1.discarded),
          #("commit_tag", opt_raw(st1.commit_tag)),
          #("sync_names", st1.sync_names),
          #("stmts", dyn(list.reverse(st1.meters))),
          #("wal_after", stats_raw(st1.wal_after)),
        ])
      let result = dict.merge(result0, delta)
      note_end(result, st1)
      case st1.overflow, st1.error {
        None, None -> Finish(dyn(Ok(result)), Done, sock)
        None, Some(error) ->
          Finish(dyn(#(atom("error"), error, result)), Done, sock)
        Some(over), _ ->
          Finish(dyn(#(atom("response_too_large"), over, result)), Done, sock)
      }
    }
    False ->
      case st.stage {
        // pending は main の文のもの。ここでは消さない
        WalBefore ->
          Noaction(sock, St(..st, stage: Main, txstatus: dyn(status)))
        _ -> {
          let next = case st.stage {
            Main -> Commit
            Commit -> Check
            Check -> Discard
            _ -> WalAfter
          }
          Noaction(
            sock,
            St(..st, stage: next, txstatus: dyn(status), pending: []),
          )
        }
      }
  }
}

fn complete(tag: BitArray, st: St) -> St {
  case st.pending {
    [User, ..rest] -> {
      case st.index + 1 == st.users {
        True -> phase(Committing, st)
        False -> Nil
      }
      let now = monotonic_time(Microsecond)
      meter_add(s_stmts_done, 1, st)
      let meter =
        map([
          #("ix", dyn(st.index)),
          #("command", dyn(first_word(tag))),
          #("ok", dyn(True)),
          #("rows", dyn(st.stmt_rows)),
          #("bytes", dyn(st.stmt_bytes)),
          #("us", dyn(int.max(1, now - st.last_us))),
        ])
      St(
        ..st,
        pending: rest,
        index: st.index + 1,
        columns: [],
        done: [#(st.columns, tag), ..st.done],
        stmt_rows: 0,
        stmt_bytes: 0,
        last_us: now,
        meters: [meter, ..st.meters],
      )
    }
    [Control, ..rest] -> St(..st, pending: rest)
    _ -> st
  }
}

/// 失敗した user の文(main の段で、まだ全部の user の文が済んでいないとき)の計量
fn failed_statement(st: St) -> List(Dict(Dynamic, Dynamic)) {
  case st.stage, st.pending {
    Main, [User, ..] -> {
      let now = monotonic_time(Microsecond)
      [
        map([
          #("ix", dyn(st.index)),
          #("command", atom("undefined")),
          #("ok", dyn(False)),
          #("rows", dyn(st.stmt_rows)),
          #("bytes", dyn(st.stmt_bytes)),
          #("us", dyn(int.max(1, now - st.last_us))),
        ]),
        ..st.meters
      ]
    }
    _, _ -> st.meters
  }
}

fn first_word(tag: BitArray) -> BitArray {
  split_first(tag, 32)
}

/// 最初の `sep` の手前まで(無ければ全部)
fn split_first(bin: BitArray, sep: Int) -> BitArray {
  split_first_loop(bin, sep, <<>>)
}

fn split_first_loop(bin: BitArray, sep: Int, acc: BitArray) -> BitArray {
  case bin {
    <<c, rest:bytes>> ->
      case c == sep {
        True -> acc
        False -> split_first_loop(rest, sep, <<acc:bits, c>>)
      }
    _ -> acc
  }
}

/// 接続を止める前の backend の CPU(止めた後は backend が居なくなり、呼び手は読めない)
fn note_cpu(st: St) -> Nil {
  case is_none_phase(st), st.engine {
    True, _ -> Nil
    // 核の台:/proc は読まない(backend は OS の pid を持たない)。切るまでの CPU は終わりの統計の問い(wal_after の 4 列目)が持つ
    _, Core -> Nil
    _, Pg -> {
      let read = {
        use ns <- decode.field(1, decode.int)
        use src <- decode.field(2, decode.dynamic)
        decode.success(#(ns, src))
      }
      case decode.run(cpu_read(st.os_pid), read) {
        Ok(#(ns, src)) -> {
          atomics_put(st.phase, s_cpu_after, ns)
          let slot = case src == atom("schedstat") {
            True -> 1
            False -> {
              let assert True = src == atom("stat")
              2
            }
          }
          atomics_put(st.phase, s_cpu_src, slot)
          Nil
        }
        Error(_) -> Nil
      }
    }
  }
}

/// 終わりを受けた:統計の差(読めた分)を要求ごとの atomics に書いてから S_END を立てる(待つ側は S_END の後に読む)。
/// 値は差 + 1(0 = 数えていない)。クエリのプロセスが kill された後でも、handler の記録の行がこの値を読む
fn note_end(result: Dict(Dynamic, Dynamic), st: St) -> Nil {
  case is_none_phase(st) {
    True -> Nil
    False -> {
      // backend の CPU は、この接続を閉じる前に(終わりを受けた今)読む。借り手が kill された要求(締め切り・heap の上限)は、
      // 呼び手の dleam_exec が CPU を読む前に死に、記録の側が後から /proc を読む形では、プールが cancel の後に接続を閉じて
      // backend が居なくなる(await_end の返りと競る)と CPU が NULL になった(limits 4c の揺れ。契約 2026-12-03_02 K1 #4)。
      // 読む時機を「閉じる前」に決める(競りでなく順序)。温まった要求の呼び手は後で読み直して上書きする(dleam_exec:run/9)
      note_cpu(st)
      list.each(
        [#("wal_bytes", s_wal), #("wal_fpi", s_fpi), #("pages", s_pages)],
        fn(entry) {
          let assert Ok(v) = dict.get(result, atom(entry.0))
          case decode.run(v, decode.int) {
            Ok(n) -> {
              atomics_put(st.phase, entry.1, n + 1)
              Nil
            }
            Error(_) -> Nil
          }
        },
      )
      atomics_put(st.phase, s_end, 1)
      Nil
    }
  }
}

/// FATAL で終えた:統計は読めないが、終わりは受けた(待つ側を待たせない)
fn mark_end(st: St) -> Nil {
  case is_none_phase(st) {
    True -> Nil
    False -> {
      atomics_put(st.phase, s_end, 1)
      Nil
    }
  }
}

fn meter_add(slot: Int, n: Int, st: St) -> Nil {
  case is_none_phase(st) {
    True -> Nil
    False -> {
      atomics_add(st.phase, slot, n)
      Nil
    }
  }
}

// ---------------------------------------------------------------- 統計

/// 統計の問いの 1 行(3 列、どれかが NULL・数でなければ undefined)
/// 核の台の 4 列(4 つ目は backend の CPU。NULL なら undefined ── /proc へは落とさない)
pub fn stats_row(cells_bin: BitArray) -> Dynamic {
  stats_raw(stats_row_of(cells_bin))
}

fn stats_row_of(bin: BitArray) -> Stats {
  case bin {
    <<3:16, rest:bytes>> ->
      case cells(rest, []) {
        [Some(w), Some(f), Some(p)] -> Stats3(w, f, p)
        _ -> NoStats
      }
    <<4:16, rest:bytes>> ->
      case cells(rest, []) {
        [Some(w), Some(f), Some(p), c] ->
          Stats4(w, f, p, case c {
            Some(n) -> dyn(n)
            None -> atom("undefined")
          })
        _ -> NoStats
      }
    _ -> NoStats
  }
}

fn cells(bin: BitArray, acc: List(Option(Int))) -> List(Option(Int)) {
  case bin {
    <<>> -> list.reverse(acc)
    <<len:32-signed, rest:bytes>> if len == -1 -> cells(rest, [None, ..acc])
    <<len:32-signed, v:bytes-size(len), rest:bytes>> -> {
      let n = case bit_array.to_string(v) {
        Ok(s) ->
          case int.parse(s) {
            Ok(n) -> Some(n)
            Error(_) -> None
          }
        Error(_) -> None
      }
      cells(rest, [n, ..acc])
    }
    _ -> []
  }
}

fn stats_raw(s: Stats) -> Dynamic {
  case s {
    Stats3(w, f, p) -> dyn(#(w, f, p))
    Stats4(w, f, p, c) -> dyn(#(w, f, p, c))
    NoStats -> atom("undefined")
  }
}

/// 項({W,F,P} | {W,F,P,C} | undefined)から Stats へ。どれでもなければ NoStats
fn stats_of(d: Dynamic) -> Stats {
  let ints = {
    use w <- decode.field(0, decode.int)
    use f <- decode.field(1, decode.int)
    use p <- decode.field(2, decode.int)
    decode.success(#(w, f, p))
  }
  case decode.run(d, ints) {
    Ok(#(w, f, p)) ->
      case decode.run(d, decode.at([3], decode.dynamic)) {
        Ok(c) -> Stats4(w, f, p, c)
        Error(_) -> Stats3(w, f, p)
      }
    Error(_) -> NoStats
  }
}

/// 統計の差(dleam_ws も使う)。読めなかった・どれかが減った(統計を消された)ときは 3 つとも undefined
pub fn stats_delta(before: Dynamic, after: Dynamic) -> Dict(Dynamic, Dynamic) {
  delta_of(stats_of(before), stats_of(after))
}

fn delta_of(before: Stats, after: Stats) -> Dict(Dynamic, Dynamic) {
  case before, after {
    Stats3(w0, f0, p0), Stats3(w1, f1, p1) if w1 >= w0 && f1 >= f0 && p1 >= p0 ->
      map([
        #("wal_bytes", dyn(w1 - w0)),
        #("wal_fpi", dyn(f1 - f0)),
        #("pages", dyn(p1 - p0)),
      ])
    // 核の台:CPU の起点と終わりの絶対値(cpu_before・cpu_after)も返す。CPU の差は呼び手(dleam_exec・dleam_ws)が、
    // 新しい接続の起点を 0 にするなどの都合で自分で取る。CPU が読めなくても WAL と page の差は有効
    Stats4(w0, f0, p0, c0), Stats4(w1, f1, p1, c1)
      if w1 >= w0 && f1 >= f0 && p1 >= p0
    ->
      map([
        #("wal_bytes", dyn(w1 - w0)),
        #("wal_fpi", dyn(f1 - f0)),
        #("pages", dyn(p1 - p0)),
        #("cpu_before", c0),
        #("cpu_after", c1),
      ])
    Stats4(..), _ | _, Stats4(..) ->
      map([
        #("wal_bytes", atom("undefined")),
        #("wal_fpi", atom("undefined")),
        #("pages", atom("undefined")),
        #("cpu_before", cpu_of(before)),
        #("cpu_after", cpu_of(after)),
      ])
    _, _ ->
      map([
        #("wal_bytes", atom("undefined")),
        #("wal_fpi", atom("undefined")),
        #("pages", atom("undefined")),
      ])
  }
}

fn cpu_of(s: Stats) -> Dynamic {
  case s {
    Stats4(_, _, _, c) -> c
    _ -> atom("undefined")
  }
}

fn map(entries: List(#(String, Dynamic))) -> Dict(Dynamic, Dynamic) {
  dict.from_list(list.map(entries, fn(e) { #(atom(e.0), e.1) }))
}

fn opt_raw(o: Option(BitArray)) -> Dynamic {
  case o {
    Some(b) -> dyn(b)
    None -> atom("none")
  }
}

fn tag(bin: BitArray) -> BitArray {
  split_first(bin, 0)
}

/// RowDescription の列:{Name, TableOid, AttNum, TypeOid, TypLen, TypMod}
fn columns(
  bin: BitArray,
  acc: List(#(BitArray, Int, Int, Int, Int, Int)),
) -> List(#(BitArray, Int, Int, Int, Int, Int)) {
  case bin {
    <<>> -> list.reverse(acc)
    _ -> {
      let name = split_first(bin, 0)
      let n = bit_array.byte_size(name)
      // 名の後ろの 0(無ければ元と同じく badmatch)
      let assert Ok(<<0, rest:bytes>>) =
        bit_array.slice(bin, n, bit_array.byte_size(bin) - n)
      let assert <<
        table:32,
        attnum:16-signed,
        typ:32,
        len:16-signed,
        modifier:32-signed,
        _format:16,
        rest1:bytes,
      >> = rest
      columns(rest1, [#(name, table, attnum, typ, len, modifier), ..acc])
    }
  }
}
