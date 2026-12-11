//// テナント(database)ごとのプール。DDL の口の role だけ別のプール。
////
//// - **同時実行の枠と backend の接続の数は database ごとに 1 つ**(役員 2026-11-20、契約 2026-11-20_03 roles 便)。アプリの側の全部の role
////   (持ち主の role と、infra/tenant-role.sh が発行した role)が同じプールの枠 `size` を分け合う。プールの鍵は {database, app}。
////   DDL の口の role(dleam_ddl:is_role/2)は {database, <role>} の別のプールで、枠は dleam_ddl の concurrency(役の名で選ぶ /v2・TCP の道。
////   /sql は選ばない)。**便 D2a:/sql は文の種類で選ぶ** ── DDL を含む取引は {database, ddl}(テナントに 1 本、客の鍵で開き、遊ばせず返したら閉じる)、
////   含まない取引は {database, app}(role に依らない。DDL の role の DML もここ)。checkout/5 と lane_key/2
//// - 接続は自分の台の Postgres へ、借り手の role の password による SCRAM で開く。前段は秘密を持たない
////   (password は照合済みの印として、(role, 塩付きの hash)だけを `auth_ttl_ms` の間覚える)
//// - 接続の数(遊んでいる接続を含む)は role をまたいで `size` まで。別の role の要求が来たとき、空きが無く遊んでいる接続があれば
////   1 本閉じてから開く(database の CONNECTION LIMIT 8 = HTTP 2 + DDL 2 + 採取 1 + /v2 3 に収める。SPEC §5)
//// - 同時に貸す数は `size`(仮 2)。空かなければ `wait_ms`(仮 2 秒)待って busy を返す
//// - forget_role/2:password を回した・取り消した role の印と遊んでいる接続を捨てる(借り出し中の接続は返ってきた時点で閉じる)
//// - 新しい接続の SCRAM は借り手のプロセスで行う(プールを塞がない)。接続のプロセスはプールに link する
//// - 借り手が死んだら(締め切りで kill された場合を含む)cancel を送ってからその接続を閉じる。借り手が要求ごとの atomics
////   (dleam_exec の ctx)を持ち、文を送った後なら、閉じる前に接続のプロセスが pipeline の終わり(切るまでの統計の問い)まで
////   受けるのを**上限なしで**待つ(便 f0 r3 の上限 1 秒を便 SW2 で外した。dleam_pg_text:await_end_drain/2)。核は cancel で
////   同期の待ちを解かない(SW1)ので、核が答えるまで待つ。待つ間も接続は貸し出しの数に残す(閉じ終えるまで新しい接続を開かない
////   ── database の枠・CONNECTION LIMIT・台の予算 N に収める。その間の同じ database の次の要求は枠の待ちになる)
//// - 遊んでいる接続は `idle_ms`(仮 60 秒)で閉じる
//// - 接続には寿命 `max_age_ms`(pool.max_age_ms、既定 90 秒。便 P2 で 60 秒から:借りたまま持てるのは DML のデッドライン 11 秒までなので、寿命 + 11 秒が 120 秒に収まる)がある。使い回す前に接続の歳(開いた時から)を見て、寿命を越えていれば
////   閉じて新しい接続を開く(遊んでいる接続の掃除でも閉じる)。核は session を壁時計の上限 WBX_SESSION_LIMIT_S(既定 120 秒)で
////   切り、切られた session に送った最初の文は sock_closed で返って distrust/0 が全部のプールを捨てる(便 Tx・Txr2)。
////   前段は上限より短い寿命で先に閉じる。歳を見るのは前段の時計だけで、使い回しのたびの往復は足さない。閉じるのは自分のプールの接続だけ
//// - **寿命の来る前の裏の開き直し**(便 P6):使い回している接続が寿命 - 余白(`reopen_margin_ms`、既定 30 秒。寿命の半分は下回らない)に
////   入ったら、借り手の session が返した後に裏のプロセスで新しい接続を開き、開けたら古い接続と入れ替える(reopen_begin/1・
////   reopen_done/1・reopen_failed/1。開くのは鍵を持つ session の側 ── 池は秘密を持たない)。客の借りは寿命の来た接続を開き直さない
////   (それまでは台が混むと開き直しが秒の単位で遅れ、2 秒に 1 本の客が約 45 本に 1 本それを払っていた)。裏の開きも台の予算 N の
////   1 本を取り(budget_take/0。満ちていれば遊ぶ接続を閉じさせてまでは開かない)、database の枠 size にも 1 本多く数える
////   (入れ替えの間は新旧 2 本)。足りなければ開かず、今の形(寿命を越えたら借りる時に開き直す)のまま。開けなかった時は
////   `reopen_hold_ms`(既定 5 秒)の間この池は裏の開きをしない(詰まった核を叩き直さない)。古い接続は寿命まで使い続ける。
////   余白 30 秒の理由:裏の開き 1 回は取引の前の池の開けと同じ窓(`open_retry_ms`、既定 8 秒)まで掛かりうるので、開けなかった後の
////   止め 5 秒を足して 1 回 13 秒。余白の内に 2 回は試せる。時期を寿命の半分より前に置かないのは、余白を大きく置いても入れ替えの
////   開けが寿命ごとの開き直しの 2 倍より頻くならないため(既定の寿命 90 秒・余白 30 秒なら歳 60 秒から、1.5 倍)
//// - 核が遊んでいる接続を閉じた(M6a:見張りの `FATAL 57P05`・遊んでいる間の切断)時は、接続のプロセスが終わった 'EXIT' でその接続だけを
////   外す(借りる時の grant と見回りの sweep は、外した後の idle だけを見る)。flush_all は呼ばない。借りた直後の入れ違いは dleam_exec が
////   新しい接続(checkout/4 の new)で 1 度だけ流し直す
//// - flush_all/0 で世代を進め、古い世代の接続は返ってきた時点で閉じる(primary が替わったとき)
//// - 認証が一度も通っていないプールは、接続も借り手も待ち手も無くなった時点で畳む(ETS の行も消す)。
////   誤った password・無い role の要求でプールが残り続けない
////
//// ---- Gleam 化の注 ----
//// - Gleam は同じ名前の関数を複数の引数の数で持てないので、checkout/3・4・5 と checkout_raw/3・4・5 は
////   checkout3・checkout4・checkout5・checkout_raw3・4・5 とし、`src/dleam_pool.erl` の薄い玄関(委譲だけ)が元の名前と引数の数で出す。
//// - 池の gen_server の状態は、試験が sys:get_state で map として読む(born・busy・closing・conf)ので、中は record(PoolSt)で書き、
////   callback の出入りで `dleam_pool_ffi:st_to_map/1`・`map_to_st/1` で map と写し合う。registry の状態は元と同じ {registry, Pids, Auth, W}。
//// - 呼び手と池の間の call・cast の項(Call・Cast)は Gleam の型。試験が送る stats・counts・auth_queue・flush は元の atom と同じ。

import gleam/dict.{type Dict}
import gleam/dynamic.{type Dynamic}
import gleam/dynamic/decode
import gleam/erlang/atom.{type Atom}
import gleam/int
import gleam/list
import gleam/option.{type Option, None, Some}

// ---------------------------------------------------------------- 外の関数

@external(erlang, "dleam_pool_ffi", "coerce")
fn coerce(a: a) -> b

@external(erlang, "dleam_pool_ffi", "try_badarg")
fn try_badarg(f: fn() -> a) -> Result(a, Nil)

@external(erlang, "dleam_pool_ffi", "try_exit")
fn try_exit(f: fn() -> a) -> Result(a, Dynamic)

@external(erlang, "dleam_pool_ffi", "try_any")
fn try_any(f: fn() -> a) -> Result(a, Nil)

@external(erlang, "dleam_pool_ffi", "erlang_catch")
fn erlang_catch(f: fn() -> a) -> Dynamic

@external(erlang, "dleam_pool_ffi", "with_cleanup")
fn with_cleanup(body: fn() -> a, after: fn() -> b) -> a

@external(erlang, "dleam_pool_ffi", "spawn_fun")
fn spawn_fun(f: fn() -> a) -> Dynamic

@external(erlang, "dleam_pool_ffi", "queue_out")
fn queue_out(q: Dynamic) -> Result(#(Dynamic, Dynamic), Nil)

@external(erlang, "dleam_pool_ffi", "st_to_map")
fn st_to_map(st: PoolSt) -> Dynamic

@external(erlang, "dleam_pool_ffi", "map_to_st")
fn map_to_st(m: Dynamic) -> PoolSt

@external(erlang, "dleam_pool_ffi", "log")
fn log(level: Atom, fmt: String, args: List(Dynamic)) -> Dynamic

@external(erlang, "queue", "new")
fn queue_new() -> Dynamic

@external(erlang, "queue", "in")
fn queue_in(v: Dynamic, q: Dynamic) -> Dynamic

@external(erlang, "queue", "to_list")
fn queue_to_list(q: Dynamic) -> List(Dynamic)

@external(erlang, "queue", "is_empty")
fn queue_is_empty(q: Dynamic) -> Bool

@external(erlang, "queue", "len")
fn queue_len(q: Dynamic) -> Int

@external(erlang, "queue", "delete")
fn queue_delete(v: Dynamic, q: Dynamic) -> Dynamic

@external(erlang, "ets", "new")
fn ets_new(name: Dynamic, opts: List(Dynamic)) -> Dynamic

@external(erlang, "ets", "lookup")
fn ets_lookup(tab: Dynamic, key: k) -> List(v)

@external(erlang, "ets", "lookup_element")
fn ets_lookup_element(tab: Dynamic, key: k, pos: Int, default: Int) -> Int

@external(erlang, "ets", "insert")
fn ets_insert(tab: Dynamic, obj: o) -> Dynamic

@external(erlang, "ets", "delete")
fn ets_delete(tab: Dynamic, key: k) -> Dynamic

@external(erlang, "ets", "delete_object")
fn ets_delete_object(tab: Dynamic, obj: o) -> Dynamic

@external(erlang, "ets", "match_delete")
fn ets_match_delete(tab: Dynamic, pat: p) -> Dynamic

@external(erlang, "ets", "select_delete")
fn ets_select_delete(tab: Dynamic, spec: s) -> Int

@external(erlang, "ets", "delete_all_objects")
fn ets_delete_all_objects(tab: Dynamic) -> Dynamic

@external(erlang, "ets", "tab2list")
fn ets_tab2list(tab: Dynamic) -> List(v)

@external(erlang, "ets", "member")
fn ets_member(tab: Dynamic, key: k) -> Bool

@external(erlang, "ets", "take")
fn ets_take(tab: Dynamic, key: k) -> List(v)

@external(erlang, "ets", "info")
fn ets_info(tab: Dynamic, item: Atom) -> Dynamic

@external(erlang, "ets", "update_counter")
fn ets_update_counter(tab: Dynamic, key: k, inc: Int, default: d) -> Int

@external(erlang, "atomics", "new")
fn atomics_new(n: Int, opts: List(Dynamic)) -> Dynamic

@external(erlang, "atomics", "get")
fn atomics_get(a: Dynamic, i: Int) -> Int

@external(erlang, "atomics", "put")
fn atomics_put(a: Dynamic, i: Int, v: Int) -> Dynamic

@external(erlang, "atomics", "add")
fn atomics_add(a: Dynamic, i: Int, v: Int) -> Dynamic

@external(erlang, "atomics", "sub")
fn atomics_sub(a: Dynamic, i: Int, v: Int) -> Dynamic

@external(erlang, "atomics", "add_get")
fn atomics_add_get(a: Dynamic, i: Int, v: Int) -> Int

@external(erlang, "atomics", "exchange")
fn atomics_exchange(a: Dynamic, i: Int, v: Int) -> Int

@external(erlang, "persistent_term", "put")
fn pt_put(k: Dynamic, v: v) -> Dynamic

@external(erlang, "persistent_term", "get")
fn pt_get(k: Dynamic) -> v

@external(erlang, "persistent_term", "get")
fn pt_get_default(k: Dynamic, default: Dynamic) -> v

@external(erlang, "crypto", "hash")
fn crypto_hash(kind: Atom, data: List(Dynamic)) -> Dynamic

@external(erlang, "crypto", "strong_rand_bytes")
fn strong_rand_bytes(n: Int) -> Dynamic

@external(erlang, "erlang", "term_to_binary")
fn term_to_binary(t: t) -> Dynamic

@external(erlang, "erlang", "self")
fn self_d() -> Dynamic

@external(erlang, "erlang", "monitor")
fn monitor_(kind: Atom, pid: Dynamic) -> Dynamic

@external(erlang, "erlang", "demonitor")
fn demonitor_(ref: Dynamic, opts: List(Atom)) -> Dynamic

@external(erlang, "erlang", "send_after")
fn send_after(ms: Int, dest: Dynamic, msg: m) -> Dynamic

@external(erlang, "erlang", "cancel_timer")
fn cancel_timer(t: Dynamic) -> Dynamic

@external(erlang, "erlang", "monotonic_time")
fn monotonic_time(unit: Atom) -> Int

@external(erlang, "erlang", "apply")
fn apply0(f: Dynamic, args: List(Dynamic)) -> Int

@external(erlang, "erlang", "get")
fn pd_get(k: Dynamic) -> Dynamic

@external(erlang, "erlang", "put")
fn pd_put(k: Dynamic, v: Dynamic) -> Dynamic

@external(erlang, "erlang", "erase")
fn pd_erase(k: Dynamic) -> Dynamic

@external(erlang, "erlang", "is_reference")
fn is_reference(d: Dynamic) -> Bool

@external(erlang, "erlang", "is_map")
fn is_map(d: Dynamic) -> Bool

@external(erlang, "erlang", "is_tuple")
fn is_tuple(d: Dynamic) -> Bool

@external(erlang, "erlang", "tuple_size")
fn tuple_size(d: Dynamic) -> Int

@external(erlang, "erlang", "element")
fn element(i: Int, d: Dynamic) -> Dynamic

@external(erlang, "gen_server", "call")
fn gen_server_call(target: Dynamic, msg: m, timeout: Dynamic) -> r

@external(erlang, "gen_server", "cast")
fn gen_server_cast(target: Dynamic, msg: m) -> Dynamic

@external(erlang, "gen_server", "reply")
fn gen_server_reply(from: Dynamic, reply: r) -> Dynamic

@external(erlang, "gen_server", "start")
fn gen_server_start(
  name: Dynamic,
  module: Dynamic,
  arg: Dynamic,
  opts: List(Dynamic),
) -> Dynamic

@external(erlang, "gen_server", "start_link")
fn gen_server_start_link(
  module: Dynamic,
  arg: Dynamic,
  opts: List(Dynamic),
) -> Result(Dynamic, Dynamic)

@external(erlang, "epgsql", "close")
fn epgsql_close(conn: Dynamic) -> Dynamic

@external(erlang, "epgsql_sock", "start_link")
fn epgsql_sock_start_link() -> Result(Dynamic, Dynamic)

@external(erlang, "epgsql_sock", "cancel")
fn epgsql_sock_cancel(conn: Dynamic) -> Dynamic

@external(erlang, "dleam_rawconn", "start_link")
fn rawconn_start_link() -> Result(Dynamic, Dynamic)

@external(erlang, "dleam_pg_text", "in_flight")
fn pg_in_flight(ctx: Dynamic) -> Bool

@external(erlang, "dleam_pg_text", "await_end_drain")
fn pg_await_end_drain(ctx: Dynamic, conn: Dynamic) -> Dynamic

@external(erlang, "dleam_ddl", "is_role")
fn ddl_is_role(database: Dynamic, role: Dynamic) -> Bool

@external(erlang, "dleam_ddl", "lane_pool_size")
fn ddl_lane_pool_size() -> Int

@external(erlang, "dleam_ddl", "pool_size")
fn ddl_pool_size(database: Dynamic, role: Dynamic, size: Int) -> Int

@external(erlang, "dleam_scram_cache", "init")
fn scram_cache_init() -> Dynamic

@external(erlang, "dleam_scram_cache", "drop")
fn scram_cache_drop(database: Dynamic, role: Dynamic) -> Dynamic

// ---------------------------------------------------------------- 型

fn a(name: String) -> Dynamic {
  atom.to_dynamic(atom.create(name))
}

fn at(name: String) -> Atom {
  atom.create(name)
}

/// 貸した印(元の `#lease{}`。{lease, Pool, Ref, Conn, Gen, Near})。
/// near:貸した時に、この接続が裏の開き直しの時期に入っていたか(寿命 - 余白を越え、池が開き直しを止めていない)。生の接続の使い回しだけ立つ
pub type Lease {
  Lease(pool: Dynamic, ref: Dynamic, conn: Dynamic, gen: Int, near: Bool)
}

pub type Which {
  Any
  New
}

pub type Lane {
  Ddl
  Dml
}

/// 借りる頼みの種類(grant の相手)
type Want {
  Hashed(Dynamic)
  NewOnly(Dynamic)
  SlotW
  Adopt(Int, Dynamic)
  RawW(Int, Option(Dynamic))
  RawNew
}

/// 池が貸し手に返す物
type Lent {
  Lent(conn: Dynamic, ref: Dynamic, gen: Int, kind: Dynamic)
  LentNear(conn: Dynamic, ref: Dynamic, gen: Int, kind: Dynamic, near: Bool)
  Refused(Dynamic)
}

type ReopenR {
  ReopenOk(Dynamic)
  ReopenNo
}

type Call {
  Stats
  Epoch(Dynamic)
  ReopenBegin(Dynamic, Dynamic)
  ReopenDone(Dynamic)
  Checkout(Dynamic, Dynamic, Want, Option(Dynamic))
  PoolReq(#(Dynamic, Dynamic))
  AuthTake(Dynamic, Int)
  AuthMoved(Dynamic)
  Counts
  AuthQueue
}

type Cast {
  Evict(Dynamic)
  Checkin(Dynamic, Dynamic, Dynamic, Dynamic)
  ReopenFailed(Dynamic)
  Forget(Dynamic)
  Flush
  AuthGive(Dynamic)
  AuthHeld(Dynamic)
  Internal(Dynamic)
  AuthFreed
}

type Info {
  Down(Dynamic, Dynamic)
  Exit(Dynamic)
  Sweep
  RetryWaiters
  WaitExpired(Dynamic)
  AuthExpired(Dynamic)
  AuthEvictStale(Dynamic)
  AuthTick
  Other
}

type ReopenE {
  ReopenE(old: Dynamic, mon: Dynamic, role: Dynamic, ep: Int, gen: Int)
}

type Conf =
  Dict(Atom, Dynamic)

type IdleE =
  #(Dynamic, Int, Int, Dynamic, Int)

type BusyE =
  #(Dynamic, Int, Dynamic, Int)

type WaiterE =
  #(Dynamic, Dynamic, Want, Dynamic, Dynamic)

/// 池の状態(元の map。ctxs・raws・closing … の意味は init の注のまま)
type PoolSt {
  PoolSt(
    key: #(Dynamic, Dynamic),
    conf: Conf,
    gen: Int,
    // 最後に借りの頼みを受けた時刻(ms)。眠った池を畳む時に見る(便 Q19f、retire_if_asleep)
    used: Int,
    // [{Conn, Gen, Since, Role, Epoch}]、先頭が最近返ったもの
    idle: List(IdleE),
    // Ref => {Conn | slot, Gen, Role, Epoch}
    busy: Dict(Dynamic, BusyE),
    // [{Ref, Role, Hash, Timer, From}]、先頭が古い
    waiters: List(WaiterE),
    // {Role, Hash} => 照合した時刻(ms)
    verified: Dict(#(Dynamic, Dynamic), Int),
    // Ref => 借り手の要求ごとの atomics(持つ借り手だけ)
    ctxs: Dict(Dynamic, Dynamic),
    // Conn => true(生の接続 dleam_rawconn。HTTP の epgsql の借りには貸さない)
    raws: Dict(Dynamic, Bool),
    // Conn => true(閉じると決め、接続のプロセスが終わるのを待っている物。database の数に数える)
    closing: Dict(Dynamic, Bool),
    // 新しい Conn => 裏で開いている最中(便 P6。database の数に数える)
    reopen: Dict(Dynamic, ReopenE),
    // 古い Conn => true(裏の開きで新しい接続に替わった貸し中の接続:返ってきたら遊ばせず閉じる)
    retiring: Dict(Dynamic, Bool),
    // この時刻(ms)まで裏の開きをしない(開けなかった後)。始めは池を立てた時刻(止めていない)。0 にしない:BEAM の
    // 単調時刻(erlang:monotonic_time/1)は負の値から始まるので、0 だと台が立ってから何年も「止めている間」になり、裏の開きが起きない
    reopen_hold: Int,
    // 遊ぶ接続のうち DISCARD ALL なしで返された物の持ち主の session(便 P5r-b。借りの順だけに使う)
    owners: Dict(Dynamic, Dynamic),
    // Conn => 開いた時刻(ms)。接続のプロセスが終わった 'EXIT' で消し、台の予算の数えを減らす
    born: Dict(Dynamic, Int),
    // 他の池に閉じさせた接続 {monitor の Ref | done, Conn, 頼んだ時刻}(無い間は map に key が無い)
    evicting: Option(#(Dynamic, Dynamic, Int)),
  )
}

/// 認証の 1 本を待つ列。q = 来た順の monitor の Ref、ws = Ref => 待ち手、
/// ev = 追い出しを頼んだ接続の monitor => {待ち手の Ref | none(待ち手が抜けた), Conn}、tick = 見直しの timer を張ったか
type Waiters {
  Waiters(
    q: Dynamic,
    ws: Dict(Dynamic, WEntry),
    ev: Dict(Dynamic, EvEntry),
    tick: Bool,
  )
}

/// 待ち手 {Pid, From, 締め切りの Timer, 追い出し中の monitor | none}
type WEntry {
  WEntry(pid: Dynamic, from: Dynamic, timer: Dynamic, ev: Option(Dynamic))
}

type EvEntry {
  EvEntry(ref: Option(Dynamic), conn: Dynamic)
}

/// registry の状態 {registry, Pids, Auth, W}
type Registry {
  Registry(
    pids: Dict(Dynamic, Dynamic),
    auth: Dict(Dynamic, Dynamic),
    w: Waiters,
  )
}

type Out(s) {
  Reply(Dynamic, s)
  Noreply(s)
  Stop(s)
}

type Grant {
  Granted(Lent, PoolSt)
  Wait(PoolSt)
}

type Room {
  RoomOk(PoolSt)
  RoomFull(PoolSt)
}

// ---------------------------------------------------------------- 表の名前

fn registry_name() -> Dynamic {
  a("dleam_pool_registry")
}

fn tab_pools() -> Dynamic {
  a("dleam_pools")
}

/// 認証が通った鍵の記録 {{Database, Role, Hash}, 通った時刻(ms)}(便 S2d)。置き場は台で 1 つ(session をまたぐ。池の `verified` は
/// HTTP の epgsql の道の印で、池が畳まれると消えるので別に持つ)。寿命は auth_ttl_ms(forget_role で role の分を捨てる)。
/// 鍵は客の手元の物(R11 に依らない。核の偽の交わしの R11 は偽の塩。便 S2dr2):{password, P} と、通った開けの ClientKey・ServerKey
/// (便 Q16 より前は SaltedPassword。md5 は内側の hash。session が覚えて {key, _} で開く物)。持つのは台の塩で hash した物だけ。前に通っていない鍵(初めての客・password の誤り)は無いので、
/// 28P01 を繋ぎ直す理由にならない(核を叩き直す総当たりの手助けにしない)。表が無い(registry が居ない)間は「通った記録なし」
fn tab_passed() -> Dynamic {
  a("dleam_open_passed")
}

const passed_max = 100_000

/// forget_role の回数 {{Database, Role}, N}(便 Q19f)。台で 1 つ、池の外に持つ:眠った DB の池は畳む(sweep の retire_if_asleep)ので、
/// 池の中に持つと畳んだ時に 0 へ戻り、回す前に認証した session(覚えた Epoch が 0)が回した後に開いた遊ぶ生の接続を使い回せてしまう。
/// 池が無い間の forget_role もここで数える(前は池の無い forget は何もしなかった)。行は forget のあった (database, role) だけ
fn tab_epochs() -> Dynamic {
  a("dleam_pool_epochs")
}

/// 台の全部のプールの遊んでいる接続 {Conn, Since, Pool}(台の予算 N に満ちた時、一番長く遊んでいる 1 本を閉じる。設計 6.2 節)
fn tab_idle() -> Dynamic {
  a("dleam_pool_idle")
}

/// 池ごとの開いた接続の数 {Pool, born の数}(池が状態を替えるたびに書く。池のプロセスが落ちた時に registry がこの数を
/// 台の予算の数えから引く。便 C4r2 の P1-6)
fn tab_born() -> Dynamic {
  a("dleam_pool_born")
}

/// 前段の内の接続(見張り・WAL の見張り・計量の書き手・DU の読み・台帳)で自分の台の核へ開いた物 {Conn, monitor の Ref}。
/// registry が monitor し、足す時と終わった 'DOWN' で台の予算の数えを同じだけ動かす(便 CY)。meter.conn_sample の internal はこの表の行の数
fn tab_internal() -> Dynamic {
  a("dleam_pool_internal")
}

/// 認証の 1 本を session の間持ち続ける DDL の role の TCP の session {Pid}(dleam_hold:keep/1。registry の Auth にも居る)。
/// meter.conn_sample の auth からは外す(third に数わる。柏木 C4 ゲート 2 の P1-7)
fn tab_held() -> Dynamic {
  a("dleam_pool_held")
}

fn dleam_pool_module() -> Dynamic {
  a("dleam_pool")
}

// ---------------------------------------------------------------- 小さな道具

fn conf_req(conf: Conf, key: String) -> Int {
  let assert Ok(v) = dict.get(conf, at(key))
  let assert Ok(n) = decode.run(v, decode.int)
  n
}

fn conf_or(conf: Conf, key: String, default: Int) -> Int {
  case dict.get(conf, at(key)) {
    Ok(v) -> {
      let assert Ok(n) = decode.run(v, decode.int)
      n
    }
    Error(_) -> default
  }
}

/// 試しだけ:persistent_term の dleam_pool_clock(fun() -> ms)で時計を止められる(歳・開き直しの時期を、台の速さに依らず試しが決める)
fn now_ms() -> Int {
  let clock = pt_get_default(a("dleam_pool_clock"), a("undefined"))
  case clock == a("undefined") {
    True -> monotonic_time(at("millisecond"))
    False -> apply0(clock, [])
  }
}

fn monitor(pid: Dynamic) -> Dynamic {
  monitor_(at("process"), pid)
}

fn demonitor_flush(ref: Dynamic) -> Dynamic {
  demonitor_(ref, [at("flush")])
}

fn delete_first(l: List(e), x: e) -> List(e) {
  case l {
    [] -> []
    [h, ..t] ->
      case h == x {
        True -> t
        False -> [h, ..delete_first(t, x)]
      }
  }
}

fn take_idle(
  l: List(IdleE),
  conn: Dynamic,
) -> Result(#(IdleE, List(IdleE)), Nil) {
  case l {
    [] -> Error(Nil)
    [h, ..t] ->
      case h.0 == conn {
        True -> Ok(#(h, t))
        False ->
          case take_idle(t, conn) {
            Ok(#(x, rest)) -> Ok(#(x, [h, ..rest]))
            Error(_) -> Error(Nil)
          }
      }
  }
}

fn take_waiter(
  l: List(WaiterE),
  ref: Dynamic,
) -> Result(#(WaiterE, List(WaiterE)), Nil) {
  case l {
    [] -> Error(Nil)
    [h, ..t] ->
      case h.0 == ref {
        True -> Ok(#(h, t))
        False ->
          case take_waiter(t, ref) {
            Ok(#(x, rest)) -> Ok(#(x, [h, ..rest]))
            Error(_) -> Error(Nil)
          }
      }
  }
}

/// lists:keysort(2, ets:tab2list(?IDLE))
fn idle_table_sorted() -> List(#(Dynamic, Int, Dynamic)) {
  list.sort(ets_tab2list(tab_idle()), fn(x: #(Dynamic, Int, Dynamic), y) {
    int.compare(x.1, y.1)
  })
}

// ---------------------------------------------------------------- 公開

/// Conf = #{size, wait_ms, idle_ms, auth_ttl_ms, max_age_ms}
pub fn start_registry(conf0: Conf) -> Dynamic {
  // core_conns:台の核の接続の予算 N の既定(池の接続・遊ぶ物・認証の backend。設計 D1 4.1 節)。数えは台の全部のプールで 1 つ。
  // 見張り(dleam_probe)が tick ごとに核の dleam.front_conn_budget を読んで set_budget/1 で替える(読めなければこの値)
  let conf =
    dict.merge(dict.from_list([#(at("core_conns"), coerce(100))]), conf0)
  let _ = pt_put(a("dleam_pool_conf"), conf)
  let _ = pt_put(a("dleam_pool_count"), atomics_new(1, []))
  let limit = atomics_new(1, [])
  let _ = atomics_put(limit, 1, conf_req(conf, "core_conns"))
  let _ = pt_put(a("dleam_pool_limit"), limit)
  // 1 = 認証の 1 本を待つ session の数(registry の列の長さ)、2 = registry への call の数(試しの採り)
  let _ = pt_put(a("dleam_pool_auth"), atomics_new(2, []))
  let _ = pt_put(a("dleam_pool_salt"), strong_rand_bytes(16))
  gen_server_start(
    coerce(#(a("local"), registry_name())),
    dleam_pool_module(),
    a("registry"),
    [],
  )
}

pub fn password_hash(password: Dynamic) -> Dynamic {
  crypto_hash(at("sha256"), [pt_get(a("dleam_pool_salt")), password])
}

/// {ok, Conn, Lease, reuse} | {ok, Conn, Lease, {new, Hash}} | {error, busy} | {error, pool_down}
pub fn checkout3(
  database: Dynamic,
  role: Dynamic,
  password: Dynamic,
) -> Dynamic {
  checkout4(database, role, password, Any)
}

/// Which = any(遊んでいる接続を使い回してよい)| new(新しい接続だけ。M6a:核が遊んでいる接続を閉じた入れ違いの流し直しは、
/// 遊んでいる別の接続でなく新しい接続で流す ── 核は太った遊ぶ箱を 1 つずつ閉じるので、隣の遊ぶ接続も閉じられうる)。
/// 枠が埋まっていれば遊んでいる接続を 1 本閉じて開く(role の切り替えと同じ)
pub fn checkout4(
  database: Dynamic,
  role: Dynamic,
  password: Dynamic,
  which: Which,
) -> Dynamic {
  case which {
    Any ->
      checkout_key(
        pool_key(database, role),
        role,
        Hashed(password_hash(password)),
        3,
      )
    New ->
      checkout_key(
        pool_key(database, role),
        role,
        NewOnly(password_hash(password)),
        3,
      )
  }
}

/// /sql の借り方(便 D2a):接続は role でなく文の種類で選ぶ。Lane = ddl は DDL を含む取引の接続 {database, ddl}(テナントに 1 本、
/// 客の鍵で開く、遊ばせない)、Lane = dml は {database, app}(role に依らない。DDL の role の DML もここ)
pub fn checkout5(
  database: Dynamic,
  role: Dynamic,
  password: Dynamic,
  which: Which,
  lane: Lane,
) -> Dynamic {
  case which {
    Any ->
      checkout_key(
        lane_key(database, lane),
        role,
        Hashed(password_hash(password)),
        3,
      )
    New ->
      checkout_key(
        lane_key(database, lane),
        role,
        NewOnly(password_hash(password)),
        3,
      )
  }
}

pub fn lane_key(database: Dynamic, lane: Lane) -> #(Dynamic, Dynamic) {
  case lane {
    Ddl -> #(database, a("ddl"))
    Dml -> #(database, a("app"))
  }
}

/// プールの鍵(役の名で選ぶ道:/v2・TCP の取引の借り・生の接続・鍵の確かめの口):DDL の口の role は {database, role}、
/// アプリの側の全部の role は {database, app}。/sql は lane_key/2(文の種類)で選ぶ
pub fn pool_key(database: Dynamic, role: Dynamic) -> #(Dynamic, Dynamic) {
  case ddl_is_role(database, role) {
    True -> #(database, role)
    False -> #(database, a("app"))
  }
}

/// exit:{Reason, _} で Reason が normal か noproc(畳んだばかりのプールに当たった:ETS の行は畳む前に消えているので、引き直せば新しいプールが出る)
fn retryable(reason: Dynamic) -> Bool {
  is_tuple(reason)
  && tuple_size(reason) == 2
  && {
    let r = element(1, reason)
    r == a("normal") || r == a("noproc")
  }
}

fn checkout_key(
  key: #(Dynamic, Dynamic),
  role: Dynamic,
  want: Want,
  tries: Int,
) -> Dynamic {
  let pool = pool_for(key)
  // 借り手の要求ごとの atomics(dleam_exec:spawn_limited/3 の ctx)。借り手が死んだときに終わりを待つため
  let ctx = case pd_get(a("dleam_phase")) {
    c ->
      case is_reference(c) {
        True -> Some(c)
        False -> None
      }
  }
  case
    try_exit(fn() {
      let r: Lent =
        gen_server_call(
          pool,
          Checkout(self_d(), role, want, ctx),
          a("infinity"),
        )
      r
    })
  {
    Ok(Lent(conn, ref, gen, kind)) ->
      coerce(#(a("ok"), conn, Lease(pool, ref, conn, gen, False), kind))
    Ok(Refused(e)) -> coerce(Error(e))
    Ok(LentNear(..)) -> panic as "case_clause"
    Error(reason) ->
      case retryable(reason) && tries > 1 {
        True -> checkout_key(key, role, want, tries - 1)
        False -> coerce(Error(a("pool_down")))
      }
  }
}

/// 接続を伴わない貸し出し(対話の口 dleam_ws の取引):同じ枠(size)を同じ待ち(wait_ms)で取る。
/// 遊んでいる接続しか枠を塞いでいなければ、1 本閉じて貸す。{ok, Lease} | {error, busy} | {error, pool_down}
pub fn checkout_slot(
  database: Dynamic,
  role: Dynamic,
) -> Result(Lease, Dynamic) {
  checkout_slot_key(pool_key(database, role), role, 3)
}

fn checkout_slot_key(
  key: #(Dynamic, Dynamic),
  role: Dynamic,
  tries: Int,
) -> Result(Lease, Dynamic) {
  let pool = pool_for(key)
  case
    try_exit(fn() {
      let r: Lent =
        gen_server_call(
          pool,
          Checkout(self_d(), role, SlotW, None),
          a("infinity"),
        )
      r
    })
  {
    Ok(Lent(_, ref, gen, _)) -> Ok(Lease(pool, ref, a("slot"), gen, False))
    Ok(Refused(e)) -> Error(e)
    Ok(_) -> panic as "case_clause"
    Error(reason) ->
      case retryable(reason) && tries > 1 {
        True -> checkout_slot_key(key, role, tries - 1)
        False -> Error(a("pool_down"))
      }
  }
}

pub fn checkin_slot(lease: Lease) -> Dynamic {
  gen_server_cast(
    lease.pool,
    Checkin(lease.ref, a("slot"), a("none"), a("none")),
  )
}

/// 生の接続を借りる(dleam_ws の session、取引の間だけ)。Epoch は session が認証した時の role_epoch/2。
/// 同じ role の遊ぶ生の接続があれば {ok, Conn, Lease, reuse}(Conn は dleam_rawconn。dleam_rawconn:take/2 で socket を受ける)、
/// 無ければ {ok, Conn, Lease, new}(借り手が session の鍵で SCRAM して開き、返す時に dleam_rawconn:give/3 で渡す)。
/// forget_role の後(Epoch が古い)は遊ぶ接続を使わせず new(古い鍵の SCRAM が 28P01 で落ちる。試し 14)。
/// 空かなければ wait_ms 待って {error, busy} | {error, pool_down}
pub fn checkout_raw3(database: Dynamic, role: Dynamic, epoch: Int) -> Dynamic {
  raw_key(pool_key(database, role), role, RawW(epoch, None), 3)
}

/// 便 D2b(/v2・TCP の取引の借り):接続は role でなく文の種類で選ぶ。Lane = ddl は DDL の接続の池 {database, ddl}(/sql と同じ池、
/// テナントに 1 本、返したら閉じる)、Lane = dml は {database, app}(DDL の role の取引の DML もここ)
pub fn checkout_raw4(
  database: Dynamic,
  role: Dynamic,
  epoch: Int,
  lane: Lane,
) -> Dynamic {
  raw_key(lane_key(database, lane), role, RawW(epoch, None), 3)
}

/// 便 P5r-b:Owner(借り手の session の id)が DISCARD ALL なしで返した遊ぶ接続を先に渡す(無ければ checkout_raw/4 と同じ)。
/// 渡した接続が誰の物かは接続の持ち物(dleam_rawconn の Info の own)で借り手が見る ── 池の覚えは順だけに使う
pub fn checkout_raw5(
  database: Dynamic,
  role: Dynamic,
  epoch: Int,
  lane: Lane,
  owner: Dynamic,
) -> Dynamic {
  raw_key(lane_key(database, lane), role, RawW(epoch, owner_opt(owner)), 3)
}

fn owner_opt(owner: Dynamic) -> Option(Dynamic) {
  case owner == a("none") {
    True -> None
    False -> Some(owner)
  }
}

/// 生の接続を返す(checkin(Lease, clean, none) と同じ)。Owner =/= none は DISCARD ALL なしで返した接続の持ち主の session(便 P5r-b)
pub fn checkin_raw(lease: Lease, owner: Dynamic) -> Dynamic {
  gen_server_cast(lease.pool, Checkin(lease.ref, a("clean"), a("none"), owner))
}

/// 認証で開いた backend を遊ぶ接続として入れる枠(待たない。枠が無ければ {error, full})。
/// 返った Lease に dleam_rawconn:give/3 で socket を渡し、checkin(Lease, clean, none) する
pub fn adopt_raw(database: Dynamic, role: Dynamic, epoch: Int) -> Dynamic {
  raw_key(pool_key(database, role), role, Adopt(epoch, self_d()), 3)
}

fn raw_key(
  key: #(Dynamic, Dynamic),
  role: Dynamic,
  want: Want,
  tries: Int,
) -> Dynamic {
  let pool = pool_for(key)
  case
    try_exit(fn() {
      let r: Lent =
        gen_server_call(
          pool,
          Checkout(self_d(), role, want, None),
          a("infinity"),
        )
      r
    })
  {
    Ok(Lent(conn, ref, gen, kind)) ->
      coerce(#(a("ok"), conn, Lease(pool, ref, conn, gen, False), kind))
    Ok(LentNear(conn, ref, gen, kind, near)) ->
      coerce(#(a("ok"), conn, Lease(pool, ref, conn, gen, near), kind))
    Ok(Refused(e)) -> coerce(Error(e))
    Error(reason) ->
      case retryable(reason) && tries > 1 {
        True -> raw_key(key, role, want, tries - 1)
        False -> coerce(Error(a("pool_down")))
      }
  }
}

/// その role の forget_role の回数(session が認証した時に覚え、借りる時に渡す)
pub fn role_epoch(database: Dynamic, role: Dynamic) -> Int {
  db_epoch(database, role)
}

/// 台で 1 つの回数(?EPOCHS。表が無い = registry が居ない間は 0)
fn db_epoch(database: Dynamic, role: Dynamic) -> Int {
  case
    try_badarg(fn() {
      ets_lookup_element(tab_epochs(), #(database, role), 2, 0)
    })
  {
    Ok(n) -> n
    Error(_) -> 0
  }
}

/// 台の全部のプールの核の接続の数(遊ぶ物と認証の backend を含む。試しと計量の採り)
pub fn conns() -> Int {
  atomics_get(pt_get(a("dleam_pool_count")), 1)
}

/// 今の台の予算 N
pub fn budget() -> Int {
  atomics_get(pt_get(a("dleam_pool_limit")), 1)
}

/// 台の予算 N を替える(見張りが核の dleam.front_conn_budget を読んだ値、読めなければ limits.core_conns)。下がって数えが越えて
/// いれば、台の全部のプールの遊ぶ接続を古い順に越えた分だけ閉じさせる(貸している接続と認証の backend は閉じない。返った時に
/// 新しく開かないことで N に戻る)
pub fn set_budget(n: Dynamic) -> Dynamic {
  case n == a("undefined") {
    True -> {
      let conf: Conf = pt_get(a("dleam_pool_conf"))
      set_budget(coerce(conf_req(conf, "core_conns")))
    }
    False ->
      case decode.run(n, decode.int) {
        Ok(n) if n > 0 -> {
          let limit = pt_get(a("dleam_pool_limit"))
          let old = atomics_exchange(limit, 1, n)
          case old == n {
            True -> a("ok")
            False -> {
              let _ =
                log(
                  at("notice"),
                  "dleam: front core connection budget ~b -> ~b",
                  [coerce(old), coerce(n)],
                )
              let over = conns() - n
              case over > 0 {
                True -> evict_lru(over)
                False -> Nil
              }
              // 上がった時は認証の 1 本を待つ列に渡す
              wake()
              a("ok")
            }
          }
        }
        _ -> panic as "function_clause"
      }
  }
}

/// 台の全部のプールで一番長く遊んでいる接続を N 本、持ち主のプールに閉じさせる(待たない。閉じ終えた 'EXIT' で数えが減る)
fn evict_lru(n: Int) -> Nil {
  list.each(list.take(idle_table_sorted(), n), fn(e) {
    gen_server_cast(e.2, Evict(e.0))
    Nil
  })
}

/// 認証の backend の 1 本を台の予算 N から取る(設計 D1 4.1 の 3)。session のプロセスが開く前に呼ぶ。ok | full。
/// 満ちていれば registry の待ち手の列に並び(来た順)、数えが減った時に registry が列の頭から渡す。WaitMs で列から抜けて full。
/// 待つ間 registry は待ち手 1 人につき遊ぶ接続を 1 本まで閉じさせる(閉じ終えるか、表が古くて閉じなかったと見るまで次を
/// 閉じさせない)。待つのは呼び手の session で、registry への call は待ち手 1 人に 1 回(便 C4r2 の P1-2。前は 10 ms ごとの poll)。
/// 取った 1 本は registry が session を monitor して持ち、auth_give/0 で返すか、adopt_raw/3 で池の 1 本に回すか、
/// session が落ちた時に返す
pub fn auth_take(wait_ms: Int) -> Dynamic {
  gen_server_call(registry_name(), AuthTake(self_d(), wait_ms), a("infinity"))
}

pub fn registry_calls() -> Int {
  atomics_get(pt_get(a("dleam_pool_auth")), 2)
}

pub fn auth_waiting() -> Int {
  atomics_get(pt_get(a("dleam_pool_auth")), 1)
}

/// 認証の backend の 1 本を返す(池へ入れずに閉じた・session の上限を待つ間閉じた)。持っていなければ何もしない
pub fn auth_give() -> Dynamic {
  gen_server_cast(registry_name(), AuthGive(self_d()))
}

/// 認証の 1 本を session の間持ち続ける(DDL の role の TCP の session、dleam_hold:keep/1)。数えは替えず、内訳を auth から外す
pub fn auth_held() -> Dynamic {
  gen_server_cast(registry_name(), AuthHeld(self_d()))
}

/// 前段の内の接続(epgsql の接続のプロセス Conn)を開いた。Target(#{host, port})が自分の台の Postgres なら台の予算 N に数える
/// (待たない・断らない。見張りと計量は予算に空きが無くても開く)。数えは Conn の終わり('DOWN')で registry が戻す。
/// 他の台への接続(相手の台の見張り・primary が他の台の時の計量の書き手・DU の読み)は自分の核の席を使わないので数えない
pub fn internal_open(conn: Dynamic, target: Dynamic) -> Dynamic {
  case is_pid(conn) {
    True -> {
      case is_self_target(target) {
        True -> {
          let _ = gen_server_cast(registry_name(), Internal(conn))
          Nil
        }
        False -> Nil
      }
      a("ok")
    }
    False -> a("ok")
  }
}

@external(erlang, "erlang", "is_pid")
fn is_pid(d: Dynamic) -> Bool

fn host_decoder() -> decode.Decoder(Dynamic) {
  decode.field(at("host"), decode.dynamic, fn(h) { decode.success(h) })
}

fn port_of(m: Dynamic) -> Dynamic {
  let d = {
    use p <- decode.optional_field(at("port"), coerce(5432), decode.dynamic)
    decode.success(p)
  }
  let assert Ok(p) = decode.run(m, d)
  p
}

/// Target が自分の台の Postgres(persistent_term の dleam_pg_target、dleam_ffi が pg(SelfPg) で置く)か。host と port で比べる
/// (計量の設定は port を省くことがある:既定 5432)
pub fn is_self_target(t: Dynamic) -> Bool {
  case decode.run(t, host_decoder()) {
    Error(_) -> False
    Ok(host) -> {
      let self = pt_get_default(a("dleam_pg_target"), a("undefined"))
      case decode.run(self, host_decoder()) {
        Ok(h2) if h2 == host -> port_of(t) == port_of(self)
        _ -> False
      }
    }
  }
}

/// 台の予算 N の数えとその内訳(meter.conn_sample・試し)。conns = 予算の数え(池の開いた接続 + 認証の backend + DDL の TCP の持ち手
/// + 内の接続 + 聞き役)、auth = 認証の backend(DDL の TCP の持ち手を除く)、ddl_tcp = DDL の role の TCP の持ち手、internal = 内の接続。
/// 内訳は registry が 1 か所で持つ(便 CY)。registry が答えなければ undefined
pub fn counts() -> Dynamic {
  case
    try_exit(fn() { gen_server_call(registry_name(), Counts, coerce(1000)) })
  {
    Ok(r) -> r
    Error(_) -> a("undefined")
  }
}

/// State = clean | broken。Verified = none | Hash(SCRAM が通った password)
pub fn checkin(lease: Lease, state: Dynamic, verified: Dynamic) -> Dynamic {
  gen_server_cast(lease.pool, Checkin(lease.ref, state, verified, a("none")))
}

// --- 寿命の来る前の裏の開き直し(便 P6) ---
/// 借りた接続が裏の開き直しの時期に入っていたか(貸した時の判断。返した後に呼び手が見る。call を足さない)
pub fn reopen_due(lease: Lease) -> Bool {
  lease.near
}

/// 返した接続(Lease の conn。遊んでいる)の入れ替えを始める。呼び手は裏のプロセスで、開く鍵を持つ session の側。
/// 取れれば {ok, 新しい接続のプロセス, 新しい接続の Lease}(呼び手が socket を開いて dleam_rawconn:give/3 で渡し、reopen_done/1。
/// 開けなければ reopen_failed/1)、取れなければ no(予算 N・database の枠に 1 本の空きが無い、古い接続が貸されている・
/// 時期でない・開き直しを止めている間)。呼び手が落ちれば池が新しい接続を閉じる(monitor)
pub fn reopen_begin(lease: Lease) -> Dynamic {
  case
    try_exit(fn() {
      let r: ReopenR =
        gen_server_call(
          lease.pool,
          ReopenBegin(self_d(), lease.conn),
          a("infinity"),
        )
      r
    })
  {
    Ok(ReopenOk(new)) ->
      coerce(#(a("ok"), new, Lease(lease.pool, a("none"), new, 0, False)))
    Ok(ReopenNo) -> a("no")
    Error(_) -> a("no")
  }
}

/// 新しい接続に socket を渡した。古い接続と入れ替える(古い接続が貸されていれば、返ってきた時に閉じる)。ok | stale(池が捨てた)
pub fn reopen_done(lease: Lease) -> Dynamic {
  case
    try_exit(fn() {
      gen_server_call(lease.pool, ReopenDone(lease.conn), a("infinity"))
    })
  {
    Ok(r) -> r
    Error(_) -> a("stale")
  }
}

/// 開けなかった(新しい接続は閉じる。古い接続は今のまま使い続ける。池は reopen_hold_ms の間裏の開きをしない)
pub fn reopen_failed(lease: Lease) -> Dynamic {
  gen_server_cast(lease.pool, ReopenFailed(lease.conn))
}

pub fn flush_all() -> Dynamic {
  list.each(ets_tab2list(tab_pools()), fn(e: #(Dynamic, Dynamic)) {
    let _ = gen_server_cast(e.1, Flush)
    Nil
  })
  a("ok")
}

/// その (database, role) の password の印と、遊んでいる接続を捨てる。回した(ALTER ROLE … PASSWORD)・取り消した role に呼ぶ
/// (infra/tenant-role.sh rotate・delete が前段の forget_dir に置く知らせを dleam_forget が読んで呼ぶ)。
/// 借り出し中の接続は返ってきた時点で閉じる。足さなければ古い鍵が auth_ttl_ms(60 秒)通る
pub fn forget_role(database: Dynamic, role: Dynamic) -> Dynamic {
  let _ =
    try_any(fn() {
      ets_match_delete(tab_passed(), #(#(database, role, a("_")), a("_")))
    })
  let _ = scram_cache_drop(database, role)
  // 回数は池の外で先に進める(池が無くても。便 Q19f)。池はこの後の forget の cast で遊ぶ接続と印を捨てる
  let _ =
    try_any(fn() {
      ets_update_counter(tab_epochs(), #(database, role), 1, #(
        #(database, role),
        0,
      ))
    })
  // 役の名のプール(pool_key)と、DDL の接続のプール({database, ddl}。遊ばせないが、借り出し中の接続は返ってきた時に閉じる)
  list.each(
    list.unique([pool_key(database, role), lane_key(database, Ddl)]),
    fn(key) {
      case ets_lookup(tab_pools(), key) {
        [#(_, pid)] -> {
          let _ = gen_server_cast(coerce(pid), Forget(role))
          Nil
        }
        _ -> Nil
      }
    },
  )
  a("ok")
}

/// 認証が通った鍵(dleam_ws:cred_key/1 の {password, P}、open の ClientKey・ServerKey〈便 Q16〉・md5 の内側の hash)を覚える / 前に通った鍵かを見る。
/// 覚える側は通るたびに時刻を更新する(使われ続ける間は消えない)。表が溢れたら期限切れを払い、それでも溢れれば全部捨てる
/// (記録が無い = 繋ぎ直さない、の側に倒れる)
pub fn passed_put(database: Dynamic, role: Dynamic, mat: Dynamic) -> Dynamic {
  case mat == a("none") {
    True -> a("ok")
    False -> {
      let _ =
        try_badarg(fn() {
          let now = now_ms()
          case passed_full() {
            True -> {
              let ttl = passed_ttl()
              let _ =
                ets_select_delete(tab_passed(), [
                  #(
                    #(a("_"), a("$1")),
                    [#(a("=<"), a("$1"), coerce(now - ttl))],
                    [a("true")],
                  ),
                ])
              case passed_full() {
                True -> {
                  let _ = ets_delete_all_objects(tab_passed())
                  Nil
                }
                False -> Nil
              }
            }
            False -> Nil
          }
          let _ =
            ets_insert(tab_passed(), #(#(database, role, passed_hash(mat)), now))
          Nil
        })
      a("ok")
    }
  }
}

/// ets:info(size) >= ?PASSED_MAX(表が無ければ undefined で、atom は数より大きいので真 → 続く select_delete が badarg で落ちる)
fn passed_full() -> Bool {
  case decode.run(ets_info(tab_passed(), at("size")), decode.int) {
    Ok(n) -> n >= passed_max
    Error(_) -> True
  }
}

pub fn passed_known(database: Dynamic, role: Dynamic, mat: Dynamic) -> Bool {
  case mat == a("none") {
    True -> False
    False ->
      case
        try_badarg(fn() {
          let r: List(#(Dynamic, Int)) =
            ets_lookup(tab_passed(), #(database, role, passed_hash(mat)))
          r
        })
      {
        Ok([#(_, at_)]) -> now_ms() - at_ < passed_ttl()
        Ok(_) -> False
        Error(_) -> False
      }
  }
}

fn passed_hash(mat: Dynamic) -> Dynamic {
  crypto_hash(at("sha256"), [pt_get(a("dleam_pool_salt")), term_to_binary(mat)])
}

fn passed_ttl() -> Int {
  let conf: Conf = pt_get(a("dleam_pool_conf"))
  conf_req(conf, "auth_ttl_ms")
}

pub fn stats() -> List(#(Dynamic, Dynamic)) {
  list.map(ets_tab2list(tab_pools()), fn(e: #(Dynamic, Dynamic)) {
    #(e.0, erlang_catch(fn() { gen_server_call(e.1, Stats, coerce(1000)) }))
  })
}

fn pool_for(key: #(Dynamic, Dynamic)) -> Dynamic {
  case ets_lookup(tab_pools(), key) {
    [#(_, pid)] -> coerce(pid)
    _ -> gen_server_call(registry_name(), PoolReq(key), a("infinity"))
  }
}

// ---------------------------------------------------------------- registry と pool は同じ module の 2 つの役

fn sweep_ms(conf: Conf) -> Int {
  int.max(1000, int.min(5000, conf_req(conf, "idle_ms") / 2))
}

pub fn init(arg: Dynamic) -> Result(Dynamic, Dynamic) {
  case arg == a("registry") {
    True -> {
      let _ = erlang_process_flag_trap_exit()
      let _ =
        ets_new(tab_pools(), [
          a("named_table"),
          a("public"),
          coerce(#(a("read_concurrency"), True)),
        ])
      let _ = ets_new(tab_idle(), [a("named_table"), a("public"), a("set")])
      let _ = ets_new(tab_born(), [a("named_table"), a("public"), a("set")])
      let _ =
        ets_new(tab_internal(), [a("named_table"), a("protected"), a("set")])
      let _ = ets_new(tab_held(), [a("named_table"), a("protected"), a("set")])
      let _ =
        ets_new(tab_passed(), [
          a("named_table"),
          a("public"),
          a("set"),
          coerce(#(a("write_concurrency"), True)),
        ])
      let _ = ets_new(tab_epochs(), [a("named_table"), a("public"), a("set")])
      // 便 Q16:SCRAM の派生鍵の覚え(dleam_scram_cache)
      let assert True = scram_cache_init() == a("ok")
      // 3 つ目:認証の backend の予算の 1 本を持つ session(Pid => monitor の Ref)。4 つ目:その 1 本を待つ列(auth_waiters/0)
      Ok(coerce(Registry(dict.new(), dict.new(), auth_waiters())))
    }
    False -> {
      let key: #(Dynamic, Dynamic) = coerce(element(2, arg))
      let #(database, scope) = key
      let _ = erlang_process_flag_trap_exit()
      // DDL の口(dleam_ddl)はテナントに 1 本。アプリの側は database に size 本(role をまたいで)
      let conf0: Conf = pt_get(a("dleam_pool_conf"))
      let conf = case scope == a("app") {
        True -> conf0
        // /sql の DDL の接続のプール(便 D2a、lane_key/2):テナントに 1 本(`ddl.concurrency`。同時実行は dleam_third の {ddl, Db} でも 1)
        False ->
          case scope == a("ddl") {
            True -> dict.insert(conf0, at("size"), coerce(ddl_lane_pool_size()))
            False ->
              dict.insert(
                conf0,
                at("size"),
                coerce(ddl_pool_size(database, scope, conf_req(conf0, "size"))),
              )
          }
      }
      let _ = send_after(sweep_ms(conf), self_d(), Sweep)
      Ok(
        st_to_map(PoolSt(
          key: key,
          conf: conf,
          gen: 0,
          used: now_ms(),
          idle: [],
          busy: dict.new(),
          waiters: [],
          verified: dict.new(),
          ctxs: dict.new(),
          raws: dict.new(),
          closing: dict.new(),
          reopen: dict.new(),
          retiring: dict.new(),
          reopen_hold: now_ms(),
          owners: dict.new(),
          born: dict.new(),
          evicting: None,
        )),
      )
    }
  }
}

@external(erlang, "erlang", "process_flag")
fn process_flag(flag: Atom, value: Bool) -> Dynamic

fn erlang_process_flag_trap_exit() -> Dynamic {
  process_flag(at("trap_exit"), True)
}

/// 遊ぶ接続の表(?IDLE)を、プールの状態が替わるたびに自分の分だけ書き直す(遊ぶ接続はプールに size 本まで)
pub fn handle_call(req: Dynamic, from: Dynamic, st: Dynamic) -> Dynamic {
  case is_map(st) {
    True -> sync_idle(pool_call(coerce(req), from, map_to_st(st)))
    False -> {
      let _ = atomics_add(pt_get(a("dleam_pool_auth")), 2, 1)
      registry_out(registry_call(coerce(req), from, coerce(st)))
    }
  }
}

pub fn handle_cast(req: Dynamic, st: Dynamic) -> Dynamic {
  case is_map(st) {
    True -> sync_idle(pool_cast(coerce(req), map_to_st(st)))
    False -> registry_out(registry_cast(coerce(req), coerce(st)))
  }
}

pub fn handle_info(msg: Dynamic, st: Dynamic) -> Dynamic {
  case is_map(st) {
    True -> sync_idle(pool_info(classify(msg), map_to_st(st)))
    False -> registry_out(registry_info(classify(msg), coerce(st)))
  }
}

fn classify(msg: Dynamic) -> Info {
  case is_tuple(msg) && tuple_size(msg) >= 1 {
    True -> {
      let tag = element(1, msg)
      let n = tuple_size(msg)
      case tag == a("DOWN") && n == 5 {
        True -> Down(element(2, msg), element(4, msg))
        False ->
          case tag == a("EXIT") && n == 3 {
            True -> Exit(element(2, msg))
            False ->
              case tag == a("wait_expired") && n == 2 {
                True -> WaitExpired(element(2, msg))
                False ->
                  case tag == a("auth_expired") && n == 2 {
                    True -> AuthExpired(element(2, msg))
                    False ->
                      case tag == a("auth_evict_stale") && n == 2 {
                        True -> AuthEvictStale(element(2, msg))
                        False -> Other
                      }
                  }
              }
          }
      }
    }
    False ->
      case msg == a("sweep") {
        True -> Sweep
        False ->
          case msg == a("retry_waiters") {
            True -> RetryWaiters
            False ->
              case msg == a("auth_tick") {
                True -> AuthTick
                False -> Other
              }
          }
      }
  }
}

fn registry_out(out: Out(Registry)) -> Dynamic {
  case out {
    Reply(r, st) -> coerce(#(a("reply"), r, st))
    Noreply(st) -> coerce(#(a("noreply"), st))
    Stop(st) -> coerce(#(a("stop"), a("normal"), st))
  }
}

fn sync_idle(out: Out(PoolSt)) -> Dynamic {
  case out {
    Stop(st) -> {
      let _ = ets_match_delete(tab_idle(), #(a("_"), a("_"), self_d()))
      let _ = ets_delete(tab_born(), self_d())
      coerce(#(a("stop"), a("normal"), st_to_map(st)))
    }
    Reply(r, st) -> {
      write_idle(st)
      coerce(#(a("reply"), r, st_to_map(st)))
    }
    Noreply(st) -> {
      write_idle(st)
      coerce(#(a("noreply"), st_to_map(st)))
    }
  }
}

fn write_idle(st: PoolSt) -> Nil {
  let _ = ets_match_delete(tab_idle(), #(a("_"), a("_"), self_d()))
  let _ =
    ets_insert(
      tab_idle(),
      list.map(st.idle, fn(i: IdleE) { #(i.0, i.2, self_d()) }),
    )
  let _ = ets_insert(tab_born(), #(self_d(), dict.size(st.born)))
  Nil
}

fn registry_call(req: Call, from: Dynamic, st: Registry) -> Out(Registry) {
  case req {
    PoolReq(key) ->
      case ets_lookup(tab_pools(), key) {
        [#(_, pid)] -> Reply(pid, st)
        _ -> {
          let assert Ok(pid) =
            gen_server_start_link(
              dleam_pool_module(),
              coerce(#(a("pool"), key)),
              [],
            )
          let _ = ets_insert(tab_pools(), #(key, pid))
          Reply(
            pid,
            Registry(..st, pids: dict.insert(st.pids, pid, coerce(key))),
          )
        }
      }
    AuthTake(pid, wait_ms) ->
      case dict.has_key(st.auth, pid) {
        True -> Reply(a("ok"), st)
        False ->
          case wait_ms <= 0 {
            True ->
              // 待たない:列が空で予算に空きがある時だけ
              case queue_is_empty(st.w.q) && budget_take() {
                True ->
                  Reply(
                    a("ok"),
                    Registry(
                      ..st,
                      auth: dict.insert(st.auth, pid, monitor(pid)),
                    ),
                  )
                False -> Reply(a("full"), st)
              }
            False -> {
              // 列に並べてから渡せる分を渡す(列が空なら今の 1 本、在れば来た順の後ろ)。待ち手の数を先に足す(release/1 の注記)
              let mon = monitor(pid)
              let timer = send_after(wait_ms, self_d(), AuthExpired(mon))
              let _ = atomics_add(pt_get(a("dleam_pool_auth")), 1, 1)
              let w1 =
                Waiters(
                  ..st.w,
                  q: queue_in(mon, st.w.q),
                  ws: dict.insert(st.w.ws, mon, WEntry(pid, from, timer, None)),
                )
              Noreply(auth_evict(auth_serve(Registry(..st, w: w1))))
            }
          }
      }
    // 認証の backend を池の 1 本に回す(プールが adopt の grant で呼ぶ):持っていれば数えを足さずに外して true
    AuthMoved(pid) ->
      case dict.get(st.auth, pid) {
        Ok(mon) -> {
          let _ = demonitor_flush(mon)
          let _ = ets_delete(tab_held(), pid)
          Reply(coerce(True), Registry(..st, auth: dict.delete(st.auth, pid)))
        }
        Error(_) -> Reply(coerce(False), st)
      }
    // 数えの内訳(counts/0)。conns は数えの atomics、他は registry の表
    Counts -> {
      let held = decode_int(ets_info(tab_held(), at("size")))
      Reply(
        coerce(
          dict.from_list([
            #(at("conns"), conns()),
            #(at("auth"), dict.size(st.auth) - held),
            #(at("ddl_tcp"), held),
            #(at("internal"), decode_int(ets_info(tab_internal(), at("size")))),
          ]),
        ),
        st,
      )
    }
    // 試し:列の中身(待ち手の数・追い出しの数)
    AuthQueue ->
      Reply(
        coerce(
          dict.from_list([
            #(at("queued"), queue_len(st.w.q)),
            #(at("waiters"), dict.size(st.w.ws)),
            #(at("evicting"), dict.size(st.w.ev)),
            #(at("holders"), dict.size(st.auth)),
          ]),
        ),
        st,
      )
    _ -> panic as "function_clause"
  }
}

fn decode_int(d: Dynamic) -> Int {
  let assert Ok(n) = decode.run(d, decode.int)
  n
}

fn registry_cast(req: Cast, st: Registry) -> Out(Registry) {
  case req {
    AuthGive(pid) ->
      case dict.get(st.auth, pid) {
        Ok(mon) -> {
          let _ = demonitor_flush(mon)
          let _ = ets_delete(tab_held(), pid)
          count(-1)
          Noreply(auth_serve(Registry(..st, auth: dict.delete(st.auth, pid))))
        }
        Error(_) -> Noreply(st)
      }
    AuthHeld(pid) -> {
      case dict.has_key(st.auth, pid) {
        True -> {
          let _ = ets_insert(tab_held(), #(pid))
          Nil
        }
        False -> Nil
      }
      Noreply(st)
    }
    // 内の接続を数えに足す(終わりの 'DOWN' で戻す)。同じ接続を二度足さない
    Internal(conn) -> {
      case ets_member(tab_internal(), conn) {
        True -> Nil
        False -> {
          let _ = ets_insert(tab_internal(), #(conn, monitor(conn)))
          count(1)
        }
      }
      Noreply(st)
    }
    // 数えが減った(池の接続の 'EXIT'・予算が上がった。release/1・wake/0)
    AuthFreed -> Noreply(auth_evict(auth_serve(st)))
    _ -> Noreply(st)
  }
}

fn auth_waiters() -> Waiters {
  Waiters(q: queue_new(), ws: dict.new(), ev: dict.new(), tick: False)
}

/// 列の頭から、予算の 1 本が取れる間渡す(来た順)。渡した待ち手の monitor はそのまま 1 本を持つ印(Auth)に回す
fn auth_serve(r: Registry) -> Registry {
  case queue_out(r.w.q) {
    Error(_) -> r
    Ok(#(mon, q1)) ->
      case budget_take() {
        False -> r
        True -> {
          let assert Ok(entry) = dict.get(r.w.ws, mon)
          let ws1 = dict.delete(r.w.ws, mon)
          // 締め切りの知らせが既に届いていても、auth_expired は列に無い Ref を捨てる
          let _ = cancel_timer(entry.timer)
          let _ = atomics_sub(pt_get(a("dleam_pool_auth")), 1, 1)
          let _ = gen_server_reply(entry.from, a("ok"))
          auth_serve(
            Registry(
              ..r,
              auth: dict.insert(r.auth, entry.pid, mon),
              w: ev_orphan(entry.ev, Waiters(..r.w, q: q1, ws: ws1)),
            ),
          )
        }
      }
  }
}

/// 待ち手が列を出た(渡した・締め切り・落ちた):頼んだ追い出しは続ける(終わるまで同じ接続を二度頼まない)が、誰の物でもなくする
fn ev_orphan(ev_mon: Option(Dynamic), w: Waiters) -> Waiters {
  case ev_mon {
    None -> w
    Some(m) ->
      case dict.get(w.ev, m) {
        Ok(e) -> Waiters(..w, ev: dict.insert(w.ev, m, EvEntry(None, e.conn)))
        Error(_) -> w
      }
  }
}

/// 追い出しを頼んでいない待ち手(来た順)に、台の全部の池で一番長く遊んでいる接続を 1 本ずつ閉じさせる(頼んだ接続は除く)。
/// 待ち手 1 人につき 1 本まで:閉じ終えた 'DOWN' か、500 ms で閉じなかった(頼んだ時には貸した後だった)と見た時に次を頼める。
/// 遊ぶ接続が足りず頼めない待ち手が残れば、見直しを 20 ms 後に 1 つ張る(待ち手の数に比例しない。返った接続が遊ぶ接続になるのは
/// 池の中で、registry は知らされない)
fn auth_evict(r: Registry) -> Registry {
  let need =
    list.filter(queue_to_list(r.w.q), fn(ref) {
      let assert Ok(e) = dict.get(r.w.ws, ref)
      e.ev == None
    })
  case need {
    [] -> r
    _ -> {
      let taken = list.map(dict.values(r.w.ev), fn(e: EvEntry) { e.conn })
      let idle =
        list.filter(idle_table_sorted(), fn(i) { !list.contains(taken, i.0) })
      let #(ws1, ev1) = auth_evict_pairs(need, idle, r.w.ws, r.w.ev)
      let w1 = Waiters(..r.w, ws: ws1, ev: ev1)
      let left = list.length(need) > list.length(idle)
      Registry(..r, w: auth_tick(left, w1))
    }
  }
}

fn auth_evict_pairs(
  refs: List(Dynamic),
  idle: List(#(Dynamic, Int, Dynamic)),
  ws: Dict(Dynamic, WEntry),
  ev: Dict(Dynamic, EvEntry),
) -> #(Dict(Dynamic, WEntry), Dict(Dynamic, EvEntry)) {
  case refs, idle {
    [ref, ..refs], [#(conn, _, pool), ..idle] -> {
      let ev_mon = monitor(conn)
      let _ = gen_server_cast(pool, Evict(conn))
      let _ = send_after(500, self_d(), AuthEvictStale(ev_mon))
      let assert Ok(e) = dict.get(ws, ref)
      auth_evict_pairs(
        refs,
        idle,
        dict.insert(ws, ref, WEntry(..e, ev: Some(ev_mon))),
        dict.insert(ev, ev_mon, EvEntry(Some(ref), conn)),
      )
    }
    _, _ -> #(ws, ev)
  }
}

fn auth_tick(left: Bool, w: Waiters) -> Waiters {
  case left && !w.tick {
    True -> {
      let _ = send_after(20, self_d(), AuthTick)
      Waiters(..w, tick: True)
    }
    False -> w
  }
}

fn ev_done(ev_mon: Dynamic, w: Waiters) -> Waiters {
  // 追い出しが終わった(閉じ終えた 'DOWN')・諦めた(500 ms):頼んだ待ち手が次を頼めるようにする
  case dict.get(w.ev, ev_mon) {
    Ok(e) -> {
      let ws1 = case e.ref {
        Some(ref) ->
          case dict.get(w.ws, ref) {
            Ok(we) if we.ev == Some(ev_mon) ->
              dict.insert(w.ws, ref, WEntry(..we, ev: None))
            _ -> w.ws
          }
        None -> w.ws
      }
      Waiters(..w, ev: dict.delete(w.ev, ev_mon), ws: ws1)
    }
    Error(_) -> w
  }
}

// ---------------------------------------------------------------- pool の call

fn pool_call(req: Call, from: Dynamic, st: PoolSt) -> Out(PoolSt) {
  case req {
    Stats ->
      Reply(
        coerce(
          dict.from_list([
            #(at("idle"), list.length(st.idle)),
            #(at("busy"), dict.size(st.busy)),
            #(at("waiting"), list.length(st.waiters)),
          ]),
        ),
        st,
      )
    Epoch(role) -> Reply(coerce(epoch(role, st)), st)
    // 便 P6:遊んでいる古い接続の裏の入れ替えを始める。時期・予算 N・database の枠が揃う時だけ新しい接続のプロセスを起こす
    // (開くのは呼び手 = 鍵を持つ session。池は塞がない)。予算の 1 本は budget_take/0(満ちていても他の遊ぶ接続は閉じさせない)
    ReopenBegin(opener, old) ->
      case list.find(st.idle, fn(i: IdleE) { i.0 == old }) {
        Ok(#(_, igen, _, role, ep)) if igen == st.gen ->
          case dict.has_key(st.raws, old) {
            False -> Reply(coerce(ReopenNo), st)
            True ->
              case
                ep == epoch(role, st)
                && reopen_ripe(old, st)
                && total(st) < conf_req(st.conf, "size")
                && budget_take()
              {
                True -> {
                  let assert Ok(new) = rawconn_start_link()
                  let mon = monitor(opener)
                  let entry = ReopenE(old, mon, role, ep, st.gen)
                  Reply(
                    coerce(ReopenOk(new)),
                    PoolSt(
                      ..st,
                      born: dict.insert(st.born, new, now_ms()),
                      raws: dict.insert(st.raws, new, True),
                      reopen: dict.insert(st.reopen, new, entry),
                    ),
                  )
                }
                False -> Reply(coerce(ReopenNo), st)
              }
          }
        _ -> Reply(coerce(ReopenNo), st)
      }
    // 新しい接続が開いた socket を持った:古い接続と入れ替える(遊んでいれば閉じ、貸し中なら返ってきた時に閉じる)。
    // forget・flush の後(epoch・世代が変わった)なら新しい接続も捨てる
    ReopenDone(new) ->
      case dict.get(st.reopen, new) {
        Ok(ReopenE(old, mon, role, ep, egen)) -> {
          let _ = demonitor_flush(mon)
          let st1 = PoolSt(..st, reopen: dict.delete(st.reopen, new))
          case egen == st.gen && ep == epoch(role, st1) {
            False -> Reply(a("stale"), close_plain([new], st1))
            True -> {
              let st2 = case take_idle(st1.idle, old) {
                Ok(#(_, idle1)) -> close_conn(old, PoolSt(..st1, idle: idle1))
                Error(_) ->
                  case
                    list.any(dict.values(st1.busy), fn(b: BusyE) { b.0 == old })
                  {
                    True ->
                      PoolSt(
                        ..st1,
                        retiring: dict.insert(st1.retiring, old, True),
                      )
                    False -> st1
                  }
              }
              let st3 =
                PoolSt(..st2, idle: [
                  #(new, st.gen, now_ms(), role, ep),
                  ..st2.idle
                ])
              Reply(a("ok"), serve_waiters(st3))
            }
          }
        }
        Error(_) -> Reply(a("stale"), st)
      }
    Checkout(pid, role, want, ctx) -> {
      let ref = monitor(pid)
      let st1 = case ctx {
        None -> PoolSt(..st, used: now_ms())
        Some(c) ->
          PoolSt(..st, ctxs: dict.insert(st.ctxs, ref, c), used: now_ms())
      }
      case grant(ref, role, want, st1) {
        Wait(st2) ->
          case want {
            Adopt(_, _) -> {
              let _ = demonitor_flush(ref)
              Reply(
                coerce(Refused(a("full"))),
                PoolSt(..st2, ctxs: dict.delete(st2.ctxs, ref)),
              )
            }
            _ -> {
              let timer =
                send_after(
                  conf_req(st.conf, "wait_ms"),
                  self_d(),
                  WaitExpired(ref),
                )
              // 台の予算で待つ借り手は、他の池で空いても起こされない。短い周期で見直す
              arm_retry()
              // 返事は貸せた時点か待ちの期限で送る(serve_waiters / wait_expired)
              Noreply(
                PoolSt(
                  ..st2,
                  waiters: list.append(st2.waiters, [
                    #(ref, role, want, timer, from),
                  ]),
                ),
              )
            }
          }
        Granted(reply, st2) -> Reply(coerce(reply), st2)
      }
    }
    _ -> panic as "function_clause"
  }
}

/// 貸せるなら Granted、待たせるなら Wait。寿命を越えた遊んでいる接続は、使い回す前に閉じる
fn grant(ref: Dynamic, role: Dynamic, want: Want, st: PoolSt) -> Grant {
  grant_fresh(ref, role, want, drop_aged(st))
}

fn grant_fresh(ref: Dynamic, role: Dynamic, want: Want, st: PoolSt) -> Grant {
  case want {
    SlotW -> {
      let busy1 =
        dict.insert(st.busy, ref, #(a("slot"), st.gen, role, epoch(role, st)))
      case total(st) < conf_req(st.conf, "size") {
        True ->
          Granted(
            Lent(a("slot"), ref, st.gen, a("slot")),
            PoolSt(..st, busy: busy1),
          )
        // 遊ぶ接続を閉じ、閉じ終えた 'EXIT' の serve_waiters で貸す(待たない。プールを塞がない、設計 D1 4.1 の 5)
        False -> Wait(close_for_room(st))
      }
    }
    NewOnly(h) -> grant_new(ref, role, Hashed(h), st)
    // 認証の backend を入れる:枠に空きがある時だけ(遊ぶ接続を閉じてまで入れない)。古い鍵の session の物は入れない。
    // 台の予算は認証の時に取った 1 本をそのまま回す(数えを足さない。設計 D1 4.1 の 3)。持っていなければ取る
    Adopt(ep, pid) ->
      case
        ep == epoch(role, st)
        && total(st) < conf_req(st.conf, "size")
        && {
          let moved: Bool =
            gen_server_call(registry_name(), AuthMoved(pid), a("infinity"))
          moved || budget_take()
        }
      {
        True -> new_raw(ref, role, st)
        False -> Wait(st)
      }
    RawW(ep, owner) -> {
      let mine0 =
        list.filter(st.idle, fn(i: IdleE) {
          i.3 == role && dict.has_key(st.raws, i.0)
        })
      // 持ち主が借り手の接続を先に(便 P5r-b)
      let #(own, other) =
        list.partition(mine0, fn(i: IdleE) {
          case owner {
            None -> False
            Some(o) ->
              case dict.get(st.owners, i.0) {
                Ok(x) -> x == o
                Error(_) -> False
              }
          }
        })
      case list.append(own, other) {
        [#(conn, cgen, _, _, cep) as item, ..] if ep == cep ->
          Granted(
            LentNear(conn, ref, st.gen, a("reuse"), reopen_ripe(conn, st)),
            PoolSt(
              ..st,
              idle: delete_first(st.idle, item),
              busy: dict.insert(st.busy, ref, #(conn, cgen, role, cep)),
              owners: dict.delete(st.owners, conn),
            ),
          )
        _ -> grant_new(ref, role, RawNew, st)
      }
    }
    RawNew -> grant_new(ref, role, RawNew, st)
    Hashed(h) ->
      case fresh_idle(role, h, st) {
        Ok(#(conn, cgen, _, _, ep) as item) ->
          Granted(
            Lent(conn, ref, st.gen, a("reuse")),
            PoolSt(
              ..st,
              idle: delete_first(st.idle, item),
              busy: dict.insert(st.busy, ref, #(conn, cgen, role, ep)),
            ),
          )
        Error(_) -> grant_new(ref, role, want, st)
      }
  }
}

fn grant_new(ref: Dynamic, role: Dynamic, want: Want, st: PoolSt) -> Grant {
  case total(st) < conf_req(st.conf, "size") {
    // 台の予算 N:満ちていれば台の全部のプールで一番長く遊んでいる接続を 1 本閉じさせ、待つ(閉じ終えた 'EXIT' で
    // 数えが減り、serve_waiters・arm_retry が拾う)
    True ->
      case make_room(st) {
        RoomOk(st1) ->
          case want {
            RawNew -> new_raw(ref, role, st1)
            Hashed(h) -> new_conn(ref, role, h, st1)
            _ -> panic as "function_clause"
          }
        RoomFull(st1) -> Wait(st1)
      }
    // 遊んでいる接続はあるが、この role の物でないか、この password はまだ照合していない(または期限切れ)。
    // 1 本閉じて(別の role の接続も。database の接続の数を size に収める)、閉じ終えたら借り手に新しい接続で
    // SCRAM を通させる(閉じ終えるまで closing に数える。待つのはプールでなく借り手、設計 D1 4.1 の 5)
    False -> Wait(close_for_room(st))
  }
}

/// 枠を空けるために、一番古く返った遊ぶ接続を 1 本閉じる(grant_new・slot の道)。閉じ終えていない物(closing)が在る間は
/// 次を閉じさせない:閉じ終えれば 1 本空く(make_room と同じ守り)。遊ぶ接続が無ければ何もしない(返るのを待つ)
fn close_for_room(st: PoolSt) -> PoolSt {
  case list.reverse(st.idle), dict.size(st.closing) == 0 {
    [#(conn, _, _, _, _), ..rest], True ->
      close_conn(conn, PoolSt(..st, idle: list.reverse(rest)))
    _, _ -> st
  }
}

/// database の接続の数:遊ぶ・貸している・閉じ終えていない
fn total(st: PoolSt) -> Int {
  list.length(st.idle)
  + dict.size(st.busy)
  + dict.size(st.closing)
  + dict.size(st.reopen)
}

/// 空きを作るために閉じる接続(role の切り替え・寿命・台の予算の LRU):閉じを送り、プロセスが終わるまで closing に置いて
/// database の数に数える(待たない)。台の予算の数えは、どの閉じも 'EXIT' で減らす。
/// 生の接続(dleam_rawconn)のプロセスは、`X` と shutdown(write) の後に核が閉じるのを limits.drain_ms まで待ってから終わる(便 C9)
fn close_conn(conn: Dynamic, st: PoolSt) -> PoolSt {
  let _ = epgsql_close(conn)
  case dict.has_key(st.born, conn) {
    True -> PoolSt(..st, closing: dict.insert(st.closing, conn, True))
    False -> st
  }
}

fn close_all(conns: List(Dynamic), st: PoolSt) -> PoolSt {
  list.fold(conns, st, fn(s, c) { close_conn(c, s) })
}

/// 空きを作るためでない閉じ(壊れた・古い世代・forget・flush・遊びの掃除・追い出し・借り手の死):今までどおり閉じを送るだけ
/// (database の数に残さない)。数えは 'EXIT'、畳むのは born が空の時
fn close_plain(conns: List(Dynamic), st: PoolSt) -> PoolSt {
  list.each(conns, fn(c) {
    let _ = epgsql_close(c)
    Nil
  })
  st
}

/// 生の接続のプロセスを起こして貸す。借り手が session の鍵で SCRAM して開く。
/// 予算の 1 本は呼び手が取ってある(make_room・認証の 1 本を回す adopt)
fn new_raw(ref: Dynamic, role: Dynamic, st: PoolSt) -> Grant {
  let assert Ok(conn) = rawconn_start_link()
  Granted(
    Lent(conn, ref, st.gen, a("new")),
    PoolSt(
      ..st,
      busy: dict.insert(st.busy, ref, #(conn, st.gen, role, epoch(role, st))),
      born: dict.insert(st.born, conn, now_ms()),
      raws: dict.insert(st.raws, conn, True),
    ),
  )
}

fn new_conn(ref: Dynamic, role: Dynamic, hash: Dynamic, st: PoolSt) -> Grant {
  let assert Ok(conn) = epgsql_sock_start_link()
  // 歳は借り手が SCRAM で繋ぐ前から数える(繋いだ時より古く見えるだけで、寿命を越えて使うことはない)
  Granted(
    Lent(conn, ref, st.gen, coerce(#(a("new"), hash))),
    PoolSt(
      ..st,
      busy: dict.insert(st.busy, ref, #(conn, st.gen, role, epoch(role, st))),
      born: dict.insert(st.born, conn, now_ms()),
    ),
  )
}

fn count(n: Int) -> Nil {
  let _ = atomics_add(pt_get(a("dleam_pool_count")), 1, n)
  Nil
}

/// 数えを減らす(接続が終わった・認証の 1 本を返した)。認証の 1 本を待つ列があれば registry に知らせる。
/// 待ち手の数を足してから予算を見る registry と、数えを減らしてから待ち手の数を見るこちらの順で、知らせの取りこぼしは無い
fn release(n: Int) -> Nil {
  count(-n)
  wake()
}

fn wake() -> Nil {
  case auth_waiting() > 0 {
    True -> {
      let _ = gen_server_cast(registry_name(), AuthFreed)
      Nil
    }
    False -> Nil
  }
}

fn arm_retry() -> Nil {
  case pd_get(a("dleam_pool_retry")) == a("undefined") {
    True -> {
      let t = send_after(50, self_d(), RetryWaiters)
      let _ = pd_put(a("dleam_pool_retry"), t)
      Nil
    }
    False -> Nil
  }
}

/// 台の予算 N の 1 本を取る。足してから比べる(池ごとに「空きがあるか」を見てから足すと、並んだ池が同時に越える)。
/// 越えていれば戻して false。N は核の値(set_budget/1)
fn budget_take() -> Bool {
  let cnt = pt_get(a("dleam_pool_count"))
  case atomics_add_get(cnt, 1, 1) <= budget() {
    True -> True
    False -> {
      let _ = atomics_sub(cnt, 1, 1)
      False
    }
  }
}

/// 台の予算に満ちていれば、台の全部のプールで一番長く遊んでいる接続を 1 本閉じさせる(LRU。貸している接続は閉じない)。
/// 閉じ終えるのは待たない(設計 D1 4.1 の 5)。閉じ終えていない物(自分の closing・頼んだ追い出し)が在る間は次を閉じさせない。
/// 頼んだ追い出しは 500 ms で諦める(頼んだ時には貸した後だった ── 表が古い)
fn make_room(st: PoolSt) -> Room {
  case budget_take() {
    True -> RoomOk(st)
    False ->
      case dict.size(st.closing) > 0 || evicting(st) {
        True -> RoomFull(st)
        False -> evict_one(st)
      }
  }
}

fn evicting(st: PoolSt) -> Bool {
  case st.evicting {
    Some(#(_, _, at_)) -> now_ms() - at_ < 500
    None -> False
  }
}

fn evict_one(st0: PoolSt) -> Room {
  let st = case st0.evicting {
    Some(#(mon0, _, _)) -> {
      case is_reference(mon0) {
        True -> {
          let _ = demonitor_flush(mon0)
          Nil
        }
        False -> Nil
      }
      PoolSt(..st0, evicting: None)
    }
    None -> st0
  }
  case idle_table_sorted() {
    [] -> RoomFull(st)
    [#(conn, _, pool), ..] ->
      case pool == self_d() {
        True ->
          RoomFull(close_conn(
            conn,
            PoolSt(
              ..st,
              idle: list.filter(st.idle, fn(i: IdleE) { i.0 != conn }),
            ),
          ))
        False -> {
          let mon = monitor(conn)
          let _ = gen_server_cast(pool, Evict(conn))
          RoomFull(PoolSt(..st, evicting: Some(#(mon, conn, now_ms()))))
        }
      }
  }
}

/// この role の遊んでいる接続で、password の印が生きている物(先頭が最近返った物)
fn fresh_idle(role: Dynamic, hash: Dynamic, st: PoolSt) -> Result(IdleE, Nil) {
  case fresh(role, hash, st) {
    True ->
      list.find(st.idle, fn(i: IdleE) {
        i.3 == role && !dict.has_key(st.raws, i.0)
      })
    False -> Error(Nil)
  }
}

/// 寿命(max_age_ms)を越えた遊んでいる接続を閉じる。このプールの接続だけ(他のテナントのプールは替えない)。
/// 閉じ終えるまでは closing に数える:grant はこの後新しい接続を開きうるので、数えないと database の接続が一瞬 size + 1 本になる。
/// プロセスが終わっても PG の backend が抜けるまでの数 ms は残りうるので、新しい接続が 53300 で断られた時の打ち直しは dleam_exec にある
fn drop_aged(st: PoolSt) -> PoolSt {
  let now = now_ms()
  let #(old, keep) =
    list.partition(st.idle, fn(i: IdleE) { aged(i.0, now, st) })
  close_all(list.map(old, fn(i: IdleE) { i.0 }), PoolSt(..st, idle: keep))
}

fn aged(conn: Dynamic, now: Int, st: PoolSt) -> Bool {
  case dict.get(st.born, conn) {
    Ok(at_) -> now - at_ >= conf_req(st.conf, "max_age_ms")
    Error(_) -> False
  }
}

/// 裏の開き直しの時期:歳が 寿命 - 余白 を越え(余白は寿命の半分までしか食い込まない)、池が開き直しを止めておらず、その接続の
/// 入れ替えが始まっていない(便 P6)
fn reopen_ripe(conn: Dynamic, st: PoolSt) -> Bool {
  let now = now_ms()
  let max_age = conf_req(st.conf, "max_age_ms")
  let margin = conf_or(st.conf, "reopen_margin_ms", 30_000)
  case dict.get(st.born, conn) {
    Ok(at_) ->
      now - at_ >= int.max(max_age - margin, max_age / 2)
      && now >= st.reopen_hold
      && !list.any(dict.values(st.reopen), fn(r: ReopenE) { r.old == conn })
    Error(_) -> False
  }
}

/// 裏の開きをやめる(開けなかった・呼び手が落ちた):新しい接続は閉じ(数えは 'EXIT' で戻す。畳むのも born が空になってから)、
/// 池は reopen_hold_ms の間裏の開きをしない。枠が 1 本空くので待ち手を見る。古い接続は触らない
fn reopen_gone(new: Dynamic, st: PoolSt) -> PoolSt {
  case dict.get(st.reopen, new) {
    Ok(r) -> {
      let _ = demonitor_flush(r.mon)
      let hold = now_ms() + conf_or(st.conf, "reopen_hold_ms", 5000)
      serve_waiters(close_plain(
        [new],
        PoolSt(..st, reopen: dict.delete(st.reopen, new), reopen_hold: hold),
      ))
    }
    Error(_) -> st
  }
}

/// forget_role の回数(接続・印を作った時の値と違えば捨てる)。池の外の ?EPOCHS から読む(便 Q19f)
fn epoch(role: Dynamic, st: PoolSt) -> Int {
  db_epoch(st.key.0, role)
}

fn fresh(role: Dynamic, hash: Dynamic, st: PoolSt) -> Bool {
  case dict.get(st.verified, #(role, hash)) {
    Ok(at_) -> now_ms() - at_ < conf_req(st.conf, "auth_ttl_ms")
    Error(_) -> False
  }
}

// ---------------------------------------------------------------- pool の cast

fn pool_cast(req: Cast, st: PoolSt) -> Out(PoolSt) {
  case req {
    // 他のプールが台の予算のために閉じさせる(まだ遊んでいれば。貸した後なら何もしない ── 頼んだ側は待ち切れで待つ)
    Evict(conn) ->
      case take_idle(st.idle, conn) {
        Ok(#(_, idle1)) ->
          Noreply(close_plain([conn], PoolSt(..st, idle: idle1)))
        Error(_) -> Noreply(st)
      }
    Checkin(ref, state, verified, owner) -> {
      let _ = demonitor_flush(ref)
      let st1 = PoolSt(..st, ctxs: dict.delete(st.ctxs, ref))
      case dict.get(st1.busy, ref) {
        Ok(#(conn, cgen, role, ep)) -> {
          let busy1 = dict.delete(st1.busy, ref)
          // forget_role の後に返ってきた接続・印は捨てる(回す前の password で開いた物)
          let current = ep == epoch(role, st1)
          let st2 = case verified == a("none") || !current {
            True -> st1
            False ->
              PoolSt(
                ..st1,
                verified: dict.insert(st1.verified, #(role, verified), now_ms()),
              )
          }
          let st3 = PoolSt(..st2, busy: busy1)
          let st4 = case conn == a("slot") {
            True -> st3
            False -> {
              let clean = state == a("clean") && cgen == st3.gen && current
              case clean {
                // 裏の開きで新しい接続に替わった接続(便 P6):遊ばせず閉じる(閉じ終えるまで database の数に残す)
                True ->
                  case dict.has_key(st3.retiring, conn) {
                    True -> close_conn(conn, st3)
                    // DDL の口の池の接続は遊ばせない(便 C2:3 本目の枠を返したら核の接続も残さない)
                    False ->
                      case st3.key.1 == a("app") {
                        True ->
                          PoolSt(
                            ..st3,
                            idle: [
                              #(conn, cgen, now_ms(), role, ep),
                              ..st3.idle
                            ],
                            owners: case owner == a("none") {
                              True -> dict.delete(st3.owners, conn)
                              False -> dict.insert(st3.owners, conn, owner)
                            },
                          )
                        False -> close_plain([conn], st3)
                      }
                  }
                // 閉じる。数えは閉じ終えた 'EXIT' で減らし、それまで池は畳まない(retire_if_unused の born)
                False -> close_plain([conn], st3)
              }
            }
          }
          retire_if_unused(serve_waiters(st4))
        }
        Error(_) -> Noreply(st1)
      }
    }
    ReopenFailed(new) -> Noreply(reopen_gone(new, st))
    Forget(role) -> {
      let #(drop, keep) = list.partition(st.idle, fn(i: IdleE) { i.3 == role })
      retire_if_unused(close_plain(
        list.map(drop, fn(i: IdleE) { i.0 }),
        PoolSt(
          ..st,
          idle: keep,
          verified: dict.filter(st.verified, fn(k, _) { k.0 != role }),
        ),
      ))
    }
    Flush ->
      Noreply(close_plain(
        list.map(st.idle, fn(i: IdleE) { i.0 }),
        PoolSt(..st, idle: [], gen: st.gen + 1, verified: dict.new()),
      ))
    _ -> panic as "function_clause"
  }
}

// ---------------------------------------------------------------- pool の info

fn pool_info(msg: Info, st: PoolSt) -> Out(PoolSt) {
  case msg {
    WaitExpired(ref) ->
      case take_waiter(st.waiters, ref) {
        Ok(#(#(_, _, _, _, from), w1)) -> {
          let _ = demonitor_flush(ref)
          let _ = gen_server_reply(from, Refused(a("busy")))
          Noreply(PoolSt(..st, waiters: w1, ctxs: dict.delete(st.ctxs, ref)))
        }
        Error(_) -> Noreply(st)
      }
    Down(mon, pid) ->
      case st.evicting {
        Some(#(m, conn, _)) if m == mon ->
          // 他の池に閉じさせた接続が終わった:待ち手に回す。数えはその池が 'EXIT' で減らすので、この 'DOWN' が先に届くと
          // まだ空いていない。その間に次の遊ぶ接続を閉じさせないよう、追い出しの印を 100 ms 残す(待ち手は arm_retry が拾う)
          retire_if_unused(serve_waiters(
            PoolSt(..st, evicting: Some(#(a("done"), conn, now_ms() - 400))),
          ))
        _ ->
          case dict.size(st.reopen) > 0 {
            True ->
              // 裏で開いている呼び手が落ちた(便 P6):新しい接続を閉じる。古い接続はそのまま
              case
                list.find(dict.to_list(st.reopen), fn(p: #(Dynamic, ReopenE)) {
                  { p.1 }.mon == mon
                })
              {
                Ok(#(new, _)) -> Noreply(reopen_gone(new, st))
                Error(_) -> pool_down(mon, st)
              }
            False -> pool_down(mon, st)
          }
      }
      |> keep_pid(pid)
    // 接続のプロセスが終わった(server が切った・池が閉じた)。貸し出し中なら借り手が sync_command の失敗で知る。
    // 台の予算の数えを減らすのはここだけ(歳の表に在る = この池が開いた接続)。裏で開いている最中の新しい接続が終わっていれば、
    // その入れ替えも終える(呼び手の monitor を外す。便 P6)
    Exit(conn) -> {
      let busy1 = dict.filter(st.busy, fn(_, e) { e.0 != conn })
      let idle1 = list.filter(st.idle, fn(i: IdleE) { i.0 != conn })
      let reopen1 = case dict.get(st.reopen, conn) {
        Ok(r) -> {
          let _ = demonitor_flush(r.mon)
          dict.delete(st.reopen, conn)
        }
        Error(_) -> st.reopen
      }
      case dict.has_key(st.born, conn) {
        True -> release(1)
        False -> Nil
      }
      retire_if_unused(serve_waiters(
        PoolSt(
          ..st,
          idle: idle1,
          busy: busy1,
          born: dict.delete(st.born, conn),
          closing: dict.delete(st.closing, conn),
          raws: dict.delete(st.raws, conn),
          reopen: reopen1,
          retiring: dict.delete(st.retiring, conn),
          owners: dict.delete(st.owners, conn),
        ),
      ))
    }
    Sweep -> {
      let now = now_ms()
      let idle_ms = conf_req(st.conf, "idle_ms")
      let #(keep, old) =
        list.partition(st.idle, fn(i: IdleE) { now - i.2 < idle_ms })
      let _ = send_after(sweep_ms(st.conf), self_d(), Sweep)
      // 台の予算の待ち手は他のプールの閉じでは起こされないので、見回りでも空きを見る
      retire_if_asleep(
        now,
        idle_ms,
        serve_waiters(
          drop_aged(close_plain(
            list.map(old, fn(i: IdleE) { i.0 }),
            PoolSt(..st, idle: keep),
          )),
        ),
      )
    }
    RetryWaiters -> {
      let _ = pd_erase(a("dleam_pool_retry"))
      let st1 = serve_waiters(st)
      case st1.waiters {
        [] -> Nil
        _ -> arm_retry()
      }
      Noreply(st1)
    }
    _ -> Noreply(st)
  }
}

fn keep_pid(out: Out(PoolSt), _pid: Dynamic) -> Out(PoolSt) {
  out
}

fn pool_down(ref: Dynamic, st0: PoolSt) -> Out(PoolSt) {
  let #(ctx, st1) = case dict.get(st0.ctxs, ref) {
    Ok(c) -> #(c, PoolSt(..st0, ctxs: dict.delete(st0.ctxs, ref)))
    Error(_) -> #(a("none"), st0)
  }
  case dict.get(st1.busy, ref) {
    Ok(#(conn, _, _, _)) ->
      case conn == a("slot") {
        // 接続を伴わない貸し出しの借り手(対話の口の session)が落ちた:枠だけ返す
        True ->
          retire_if_unused(serve_waiters(
            PoolSt(..st1, busy: dict.delete(st1.busy, ref)),
          ))
        False ->
          case pg_in_flight(ctx) {
            // 借り手(クエリのプロセス)が文を送った後に kill された(締め切り・heap の上限):文を止め、接続のプロセスが
            // pipeline の終わり(切るまでの統計の問い)まで受けるのを待ってから閉じる(便 f0 r3)。待ちに時間の上限は
            // 置かない(便 SW2):核は cancel で同期の待ちを解かないので、時間で閉じると核の session が数えの外に残る。
            // 待つのは別のプロセスで(プールを塞がない)。貸し出しの数には閉じ終えるまで残す:接続のプロセスが
            // 終わった 'EXIT' で外し、待ち手に回す
            True -> {
              let _ =
                spawn_fun(fn() {
                  with_cleanup(
                    fn() {
                      let _ = epgsql_sock_cancel(conn)
                      pg_await_end_drain(ctx, conn)
                    },
                    fn() { epgsql_close(conn) },
                  )
                })
              Noreply(st1)
            }
            // 借り手が返さずに死んだ:実行中かもしれない文を止めてから閉じる(数えは 'EXIT' で減らす)
            False -> {
              let _ = epgsql_sock_cancel(conn)
              retire_if_unused(
                serve_waiters(close_plain(
                  [conn],
                  PoolSt(..st1, busy: dict.delete(st1.busy, ref)),
                )),
              )
            }
          }
      }
    Error(_) ->
      case take_waiter(st1.waiters, ref) {
        Ok(#(#(_, _, _, timer, _), w1)) -> {
          let _ = cancel_timer(timer)
          Noreply(PoolSt(..st1, waiters: w1))
        }
        Error(_) -> Noreply(st1)
      }
  }
}

/// 認証が一度も通っておらず(verified が空)、接続も借り手も待ち手も無く、開いた接続が全部終わっていれば(born が空)畳む。
/// born を見ないと、閉じた直後に畳んだ池にはその接続の 'EXIT' が届かず、台の予算の数えが戻らない(設計 D1 2.2 節の根 A)。
/// 行を先に消すので、後から来た checkout は registry で新しいプールを引く(既に Pid を引いていた checkout は
/// noproc / normal で落ち、引き直す)
fn retire_if_unused(st: PoolSt) -> Out(PoolSt) {
  case
    st.idle == []
    && st.waiters == []
    && dict.size(st.busy) == 0
    && dict.size(st.verified) == 0
    && dict.size(st.born) == 0
  {
    True -> {
      let _ = ets_delete_object(tab_pools(), #(st.key, self_d()))
      Stop(st)
    }
    False -> Noreply(st)
  }
}

/// 眠った DB の池を畳む(便 Q19f、IDLE FOOTPRINT):接続(遊ぶ・貸し中・閉じ中・裏の開き中)も借り手も待ち手も無く、最後の借りの頼みから
/// idle_ms 経った池は、認証が通っていても畳む。池のプロセスは眠った DB にも残り、借りを捌いた heap を抱えたまま見回りで 5 秒ごとに
/// 起きるだけなので、DB の数に比例して前段の PSS を食っていた。畳んで失う物は貸す接続の無い池の印(verified)と世代だけで、
/// 次の借りは新しい池で新しい接続を開く。forget_role の回数は池の外(?EPOCHS)。行を先に消すので、後から来た checkout は新しい池を引く
fn retire_if_asleep(now: Int, idle_ms: Int, st: PoolSt) -> Out(PoolSt) {
  case
    st.idle == []
    && st.waiters == []
    && dict.size(st.busy) == 0
    && dict.size(st.born) == 0
    && dict.size(st.closing) == 0
    && dict.size(st.reopen) == 0
    && now - st.used >= idle_ms
  {
    True -> {
      let _ = ets_delete_object(tab_pools(), #(st.key, self_d()))
      Stop(st)
    }
    False -> Noreply(st)
  }
}

fn serve_waiters(st: PoolSt) -> PoolSt {
  case st.waiters {
    [] -> st
    [#(ref, role, want, timer, from), ..rest] as w ->
      case grant(ref, role, want, PoolSt(..st, waiters: rest)) {
        Wait(st1) -> PoolSt(..st1, waiters: w)
        Granted(reply, st1) -> {
          let _ = cancel_timer(timer)
          let _ = gen_server_reply(from, reply)
          serve_waiters(st1)
        }
      }
  }
}

// ---------------------------------------------------------------- registry の info

fn registry_info(msg: Info, st: Registry) -> Out(Registry) {
  case msg {
    Exit(pid) ->
      case dict.get(st.pids, pid) {
        Ok(key) -> {
          let pids1 = dict.delete(st.pids, pid)
          // 同じ鍵で新しいプールが既に立っていれば、その行は消さない
          let _ = ets_delete_object(tab_pools(), #(key, pid))
          // 池のプロセスが落ちた(畳んだ池は born が空で行も消している):開いた接続の数を台の予算の数えから引き、遊ぶ表の行を
          // 消す(接続のプロセスは池に link していて一緒に終わる。池が受けるはずだった 'EXIT' はもう届かない。P1-6)
          let _ = ets_match_delete(tab_idle(), #(a("_"), a("_"), pid))
          let n = case ets_take(tab_born(), pid) {
            [#(_, b)] -> b
            _ -> 0
          }
          case n > 0 {
            True -> {
              let _ =
                log(
                  at("warning"),
                  "dleam: pool ~0p ended with ~b connections; returned to the budget",
                  [key, coerce(n)],
                )
              Nil
            }
            False -> Nil
          }
          count(-n)
          Noreply(auth_evict(auth_serve(Registry(..st, pids: pids1))))
        }
        Error(_) -> Noreply(st)
      }
    Down(mon, pid) -> {
      let internal = ets_lookup(tab_internal(), pid) == [#(pid, mon)]
      case internal {
        // 内の接続が終わった:数えを戻す
        True -> {
          let _ = ets_delete(tab_internal(), pid)
          count(-1)
          Noreply(auth_evict(auth_serve(st)))
        }
        False ->
          case dict.get(st.auth, pid) {
            // 認証の backend の 1 本を持ったまま session が落ちた(kill・client の切断):返す
            Ok(m) if m == mon -> {
              let _ = ets_delete(tab_held(), pid)
              count(-1)
              Noreply(auth_serve(
                Registry(..st, auth: dict.delete(st.auth, pid)),
              ))
            }
            _ ->
              case dict.has_key(st.w.ws, mon) {
                // 列で待つ session が落ちた:列から外す
                True -> Noreply(Registry(..st, w: auth_leave(mon, st.w)))
                False ->
                  case dict.has_key(st.w.ev, mon) {
                    // 追い出しを頼んだ接続が終わった(数えはその池が 'EXIT' で減らし、auth_freed で知らせる)
                    True ->
                      Noreply(
                        auth_evict(auth_serve(
                          Registry(..st, w: ev_done(mon, st.w)),
                        )),
                      )
                    False -> Noreply(st)
                  }
              }
          }
      }
    }
    AuthExpired(mon) ->
      case dict.get(st.w.ws, mon) {
        // 締め切り:列から抜けて full(渡した後に届いた知らせは、列に無いので捨てる)
        Ok(e) -> {
          let _ = demonitor_flush(mon)
          let _ = gen_server_reply(e.from, a("full"))
          Noreply(Registry(..st, w: auth_leave(mon, st.w)))
        }
        Error(_) -> Noreply(st)
      }
    AuthEvictStale(ev_mon) ->
      case dict.has_key(st.w.ev, ev_mon) {
        True -> {
          let _ = demonitor_flush(ev_mon)
          Noreply(
            auth_evict(auth_serve(Registry(..st, w: ev_done(ev_mon, st.w)))),
          )
        }
        False -> Noreply(st)
      }
    AuthTick ->
      Noreply(
        auth_evict(auth_serve(Registry(..st, w: Waiters(..st.w, tick: False)))),
      )
    _ -> Noreply(st)
  }
}

/// 待ち手を列から外す(締め切り・落ちた)。締め切りの timer は止める(落ちた時)
fn auth_leave(mon: Dynamic, w: Waiters) -> Waiters {
  let assert Ok(e) = dict.get(w.ws, mon)
  let _ = cancel_timer(e.timer)
  let _ = atomics_sub(pt_get(a("dleam_pool_auth")), 1, 1)
  ev_orphan(
    e.ev,
    Waiters(..w, q: queue_delete(mon, w.q), ws: dict.delete(w.ws, mon)),
  )
}
