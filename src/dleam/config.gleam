//// 前段の設定(JSON のファイル 1 つ)。仮の値は既定値に置き、便の中では変えずに流す。
//// 上限は `limits` の 1 か所に集める(締め切り・statement_timeout・要求と応答の byte・heap・テナントごとの
//// 同時実行と待ち・並列 worker・disk への書き込み)。`temp_file_limit` だけは Postgres の SUSET なので、role ごとに
//// infra/tenant-provision.sh が敷く(前段の startup からは入れられない)。

import gleam/dynamic/decode
import gleam/json
import gleam/option.{type Option, None}
import gleam/result

pub type PgAddress {
  Tcp(host: String, port: Int)
  /// Unix socket のファイル(例 /var/run/postgresql/.s.PGSQL.5432。核の台の自台の核は /run/dleam-core/.s.PGSQL.<port>:
  /// 核の unit の RuntimeDirectory(0750 dleam-core:dleam-sock)で、前段の unit が SupplementaryGroups=dleam-sock で通る。
  /// 核は SO_PEERCRED の uid(dleam-front)でこの接続を「前段の箱」に入れる。hand/node/core.sh が front.json に書く)
  Socket(path: String)
}

pub type NodeConf {
  /// front:その台の前段の `/sql` の URL(書ける primary が他の台にあるとき、そこへ回す)
  /// peer_ip:その台の前段が他の台へ回すときに出る IP。他の台はこの IP から来た要求だけを転送として受け、
  /// 要求の id と回した台の名(dleam-* の header)を引き継ぐ。無ければ front の URL の host
  /// ws_peer:その台の前段の内向きの口(対話の口の session を回す TCP の port、peer_ip で受ける)。無ければ回さない
  NodeConf(
    name: String,
    pg: PgAddress,
    front: String,
    peer_ip: Option(String),
    ws_peer: Option(Int),
  )
}

/// stall_ms:見張りの問いが往復中の間、問いを送ってからこの ms までは観測を古いと見ない(便 C7)
pub type ProbeConf {
  ProbeConf(
    user: String,
    password: String,
    database: String,
    interval_ms: Int,
    stall_ms: Int,
  )
}

/// monitor の引き方は便 4 で現物から決めるので、接続と SQL をそのまま受ける。SQL の 1 列目が
/// goal state が primary の台の名(nodes の name と同じ綴り)
pub type MonitorConf {
  MonitorConf(
    pg: PgAddress,
    user: String,
    password: String,
    database: String,
    sql: String,
  )
}

pub type PoolConf {
  PoolConf(
    size: Int,
    wait_ms: Int,
    idle_ms: Int,
    auth_ttl_ms: Int,
    /// 接続の寿命(開いた時から)。使い回す前に見て、越えていれば閉じて繋ぎ直す。核の session の壁時計の上限
    /// WBX_SESSION_LIMIT_S(既定 120 秒)より短く置く(便 Txr2)
    max_age_ms: Int,
  )
}

/// DDL の口(テナントごとの別の role、`<role_prefix><database>`)の上限。アプリの role の `limits` と別に持ち、
/// 長い DDL を前段越しに切らずに流す。締め切りは Cloudflare の proxy の 100 秒より短く置く(利用者に切れたのに PG で
/// 走り続けない)。PG の中の速さの上限(`dleam.wal_rate`)が効いている database だけで使える
pub type DdlConf {
  DdlConf(
    role_prefix: String,
    deadline_ms: Int,
    statement_timeout_ms: Int,
    concurrency: Int,
    /// DDL の role の TCP の session(移し・dump)の取引の締め切り(便 C2、鷹野の決め 12-01 の 4。既定 30 分)
    tcp_tx_deadline_ms: Int,
    /// DDL の role の TCP の session の取引の中の沈黙の上限(便 CX、鷹野の決め 12-01 22:4x。既定 60 秒。越えれば 25P03)
    tcp_idle_in_tx_ms: Int,
    /// DDL の role の TCP の session の取引の外の沈黙の上限(同。既定 10 分。越えれば 57P05、3 本目の枠を返す)
    tcp_session_idle_ms: Int,
  )
}

/// 1 要求の上限(設計 v2「仮の上限値」)。値の根拠は docs/dleam-limits/results.md
pub type Limits {
  Limits(
    /// 要求ごとの締め切り。過ぎたら外から kill する(本当の上限)
    deadline_ms: Int,
    /// 接続の startup で入れる statement_timeout(第一の線。締め切りより 1 秒短く)
    statement_timeout_ms: Int,
    /// 受ける本文の byte。超えれば 400 / 54000
    max_request_bytes: Int,
    /// Postgres から受ける DataRow の byte の合計(要求ごと)。超えた時点で止めて 400 / 54000
    max_response_bytes: Int,
    /// クエリのプロセスの heap。超えれば kill して 400 / 54000
    max_heap_bytes: Int,
    /// テナントごとの同時実行(プールの枠)
    concurrency: Int,
    /// 枠が空くのを待つ時間。過ぎれば 503
    queue_wait_ms: Int,
    /// 接続の startup で入れる max_parallel_workers_per_gather
    max_parallel_workers_per_gather: Int,
    /// 1 要求に配った台の WAL の上限(byte)。台の LSN の差を、xid を持って走っていた要求に backend の CPU の比で配った合計。
    /// 超えたら cancel して 400 / 54000。0 なら見張らない
    max_wal_bytes: Int,
    /// 台の LSN と実行中の要求の backend を読んで配る間隔
    write_check_ms: Int,
    /// テナントごとの WAL の速さ(配った WAL の token bucket の補充、byte/秒)。使い切ったテナントの次の要求は 503 + Retry-After。0 なら掛けない
    tenant_wal_bytes_per_s: Int,
    /// token bucket の大きさ(続けて出せる WAL の byte)
    tenant_wal_burst_bytes: Int,
    /// 台の WAL を配る比の CPU。"cpu" = schedstat(user + sys。既定)| "user_cpu" = utime だけ(10ms 刻み)
    wal_share_by: String,
    /// 対話の口(/v2)の取引の締め切り:取引の最初の往復の始まりから commit の確かめが通るまで。取引の外の往復も 1 往復ずつ
    tx_deadline_ms: Int,
    /// 対話の口:取引が開いたまま client から message が来ない時間の上限(25P03 で閉じる)
    idle_in_tx_ms: Int,
    /// 対話の口:startup から認証が通るまでの締め切り
    ws_auth_ms: Int,
    /// 対話の口:認証の後の session の数の上限(テナントごと・台ごと)と、認証の前の session の数の上限(台ごと)
    ws_tenant_sessions: Int,
    ws_node_sessions: Int,
    ws_preauth_sessions: Int,
    /// 対話の口:client へ送る WebSocket の frame の大きさの上限(byte)
    ws_frame_bytes: Int,
    /// 対話の口:取引の外で client から何も来ない時間の上限(57P05 で閉じる。既定は pool.idle_ms と同じ 60 秒)
    session_idle_ms: Int,
    /// 対話の口:session の上限に当たって空きを待つ session の数の上限(テナントごと・台ごと)。超えた session は
    /// 待たずに 53300。既定はそれぞれ ws_tenant_sessions・ws_node_sessions と同じ数
    ws_tenant_waiters: Int,
    ws_node_waiters: Int,
    /// TCP の口:replication の session(出口の role の replication = database)の数の上限(テナントごと)。普通の
    /// session の枠(ws_tenant_sessions・ws_node_sessions)とは別に数え、超えた接続は待たずに 53300
    repl_sessions_per_tenant: Int,
    /// TCP の口:台ごとの replication の session の数の上限。認証の前(startup を受け、書ける primary の台の前段が
    /// 認証を求める時)から数え、超えた接続は認証の前に待たずに 53300。password を持たない相手が walsender の席
    /// (max_wal_senders)を埋めて pgaf の standby の繋ぎ直しを止めないように(便 dleam-x1c-front-exit r2)
    repl_node_sessions: Int,
    /// TCP の口:replication の session が流していない間(backend が ReadyForQuery を返し、client が次を送らない間)の
    /// 沈黙の上限。過ぎれば 57P05 で閉じ、枠を返す(START_REPLICATION の前・命令の間で止まった client。流している間は
    /// walsender の wal_sender_timeout が見る)
    repl_idle_ms: Int,
    /// 前段の BEAM のメモリの線(MB)。認証の後に数える時 erlang:memory(total) がこれを越えていれば 53300
    /// (契約 2026-12-01_09 の設計 6.2 節。台の客の接続の上限は核の席でなく前段のメモリで決まる)
    front_mem_line_mb: Int,
    /// 遊ぶ session 1 本の重さの見込み(byte)。ws_node_sessions の既定 = front_mem_line × 0.75 ÷ これ
    session_bytes: Int,
    /// 台の核の接続の予算 N(前段の全部の池の接続。遊ぶ物を含む)。満ちたら一番長く遊んでいる 1 本を閉じて開く
    core_conns: Int,
    /// TCP・/v2 の session ごとの送れていない通知の byte の上限(LISTEN の聞き役が配った分 + WebSocket の未送の分)。
    /// 越えた session だけ FATAL 54000(契約 2026-12-01_09 の設計 5 節、便 C3)
    notify_backlog_bytes: Int,
    /// 前段が核の接続を閉じる時、`X` と shutdown(write) の後に核が閉じるのを待つ上限(ms)。待つ間は台の予算 N に残す
    /// (核は文が終わるか片付けが済むまで席を持つ。契約 2026-12-01_09 の設計 D2 1.5、便 C9)
    drain_ms: Int,
  )
}

/// 計量の記録(dleam_meter database)への書き込み。無ければ記録しない
pub type MeterConf {
  MeterConf(
    user: String,
    password: String,
    database: String,
    flush_ms: Int,
    flush_rows: Int,
    max_buffer_rows: Int,
    /// 前段の終了の flush に間に合わなかった件数を残すファイル(次に起きた前段が meter.gap に書く)。空なら残さない
    spool_path: String,
    /// 1 回の書きの締め切り(ms)。過ぎたら backend へ CancelRequest を送って溜め直す(便 C6)。既定 5 秒
    write_timeout_ms: Int,
  )
}

pub type Config {
  Config(
    listen_host: String,
    listen_port: Int,
    self_name: String,
    nodes: List(NodeConf),
    probe: ProbeConf,
    monitor: Option(MonitorConf),
    limits: Limits,
    pool: PoolConf,
    meter: Option(MeterConf),
    ddl: DdlConf,
  )
}

fn pg_address() -> decode.Decoder(PgAddress) {
  decode.one_of(
    {
      use path <- decode.field("socket", decode.string)
      decode.success(Socket(path))
    },
    [
      {
        use host <- decode.field("host", decode.string)
        use port <- decode.optional_field("port", 5432, decode.int)
        decode.success(Tcp(host, port))
      },
    ],
  )
}

fn node() -> decode.Decoder(NodeConf) {
  use name <- decode.field("name", decode.string)
  use pg <- decode.field("pg", pg_address())
  use front <- decode.field("front", decode.string)
  use peer_ip <- decode.optional_field(
    "peer_ip",
    None,
    decode.optional(decode.string),
  )
  use ws_peer <- decode.optional_field(
    "ws_peer",
    None,
    decode.optional(decode.int),
  )
  decode.success(NodeConf(name, pg, front, peer_ip, ws_peer))
}

fn probe() -> decode.Decoder(ProbeConf) {
  use user <- decode.optional_field("user", "dleam_probe", decode.string)
  use password <- decode.field("password", decode.string)
  use database <- decode.optional_field("database", "postgres", decode.string)
  use interval <- decode.optional_field("interval_ms", 1000, decode.int)
  use stall <- decode.optional_field("stall_ms", 15_000, decode.int)
  decode.success(ProbeConf(user, password, database, interval, stall))
}

fn monitor() -> decode.Decoder(MonitorConf) {
  use pg <- decode.field("pg", pg_address())
  use user <- decode.field("user", decode.string)
  use password <- decode.field("password", decode.string)
  use database <- decode.field("database", decode.string)
  use sql <- decode.field("sql", decode.string)
  decode.success(MonitorConf(pg, user, password, database, sql))
}

/// 同時実行の仮の値。根拠は docs/dleam-limits/results.md の「同時実行」
const default_concurrency = 2

/// 台の WAL の仮の値。根拠は docs/dleam-guard/results.md の r3「値」(lab の d4 で、Y の失敗が 0 になった値)
const default_max_wal_bytes = 16_777_216

const default_write_check_ms = 100

/// 前段のメモリの線(MB)と遊ぶ session 1 本の重さの見込み(設計 6.2 節。どちらも [推測]、T の測りで見直す)。
/// 台の対話の session の上限の既定はここから引く(256MB × 0.75 ÷ 200kB ≈ 983)。前は台の max_connections から逆算した
/// 11 だった ── session が核の接続を 1 本ずつ持っていた時の値(契約 2026-12-01_09 で外した)
/// 前段のメモリの線の既定:台の MemTotal の 1/8(MB。鷹野の決め 4、契約 2026-12-01_09 の D1。M の台で約 475MB)。
/// /proc/meminfo が読めなければ 256。設定に front_mem_line_mb を置けばそれが勝つ
fn default_front_mem_line_mb() -> Int {
  case mem_total_mb() {
    m if m >= 8 -> m / 8
    _ -> fallback_front_mem_line_mb
  }
}

const fallback_front_mem_line_mb = 256

@external(erlang, "dleam_ffi", "mem_total_mb")
fn mem_total_mb() -> Int

const default_session_bytes = 204_800

const default_core_conns = 100

/// 読まない客の通知の溜まりの上限(1 MiB。設計 5 節の [推測] の値)
const default_notify_backlog_bytes = 1_048_576

/// 核が閉じるのを待つ上限(10 秒。設計 D2 1.5)
const default_drain_ms = 10_000

fn node_sessions_from_mem(line_mb: Int, session_bytes: Int) -> Int {
  case session_bytes > 0 {
    True -> line_mb * 1_048_576 * 3 / 4 / session_bytes
    False -> 0
  }
}

/// テナント(database)ごとの対話の session の上限。database の CONNECTION LIMIT 8 から HTTP のプール(2)・
/// DDL の口の role(CONNECTION LIMIT 2)・採取(1)を引いた値(同じ節)
const default_ws_tenant_sessions = 3

/// テナントごとの replication の session の上限。3 本目の枠(便 C2、設計 D0 v0 の 4 節)の出口の持ち手の本数:
/// apply 1 と初期の写し 1(受け手は max_sync_workers_per_subscription = 1。DDL とは同時に持てない)
const default_repl_sessions_per_tenant = 2

/// 台ごとの replication の session の上限。M-1c の max_wal_senders 20 から pgaf の分 6(standby 2 台の walreceiver 2、
/// 繋ぎ直しの pg_basebackup の本体と WAL の 2、keeper の IDENTIFY_SYSTEM・SHOW の 1、余り 1)を引いた値
const default_repl_node_sessions = 14

/// replication の session の流していない間の沈黙の上限。tablesync は初期の写しの COMMIT の後、apply の worker が
/// 追いつくまで同じ接続を黙って持つので、短くしない(便 dleam-x1c-front-exit r2)
const default_repl_idle_ms = 600_000

const default_tenant_wal_bytes_per_s = 4_194_304

const default_tenant_wal_burst_bytes = 33_554_432

fn limits() -> decode.Decoder(Limits) {
  // 仮の値(設計 v2「仮の上限値」):締め切り 11 秒、statement_timeout 10 秒、heap 128MB、要求 16MB、応答 8MB
  use deadline <- decode.optional_field("deadline_ms", 11_000, decode.int)
  use statement_timeout <- decode.optional_field(
    "statement_timeout_ms",
    10_000,
    decode.int,
  )
  use max_request <- decode.optional_field(
    "max_request_bytes",
    16_777_216,
    decode.int,
  )
  use max_response <- decode.optional_field(
    "max_response_bytes",
    8_388_608,
    decode.int,
  )
  use max_heap <- decode.optional_field(
    "max_heap_bytes",
    134_217_728,
    decode.int,
  )
  use concurrency <- decode.optional_field(
    "concurrency",
    default_concurrency,
    decode.int,
  )
  use queue_wait <- decode.optional_field("queue_wait_ms", 2000, decode.int)
  use parallel <- decode.optional_field(
    "max_parallel_workers_per_gather",
    0,
    decode.int,
  )
  // 台の WAL の仮の値(根拠は docs/dleam-guard/results.md r3):1 要求 16MB、100ms ごとに配る、テナントは 4MB/秒・32MB
  use max_wal <- decode.optional_field(
    "max_wal_bytes",
    default_max_wal_bytes,
    decode.int,
  )
  use write_check <- decode.optional_field(
    "write_check_ms",
    default_write_check_ms,
    decode.int,
  )
  use tenant_rate <- decode.optional_field(
    "tenant_wal_bytes_per_s",
    default_tenant_wal_bytes_per_s,
    decode.int,
  )
  use tenant_burst <- decode.optional_field(
    "tenant_wal_burst_bytes",
    default_tenant_wal_burst_bytes,
    decode.int,
  )
  use share_by <- decode.optional_field("wal_share_by", "cpu", decode.string)
  // 対話の口(設計 06「時間の上限は 5 つ」「session の上限」):仮の値
  use tx_deadline <- decode.optional_field("tx_deadline_ms", 11_000, decode.int)
  use idle_in_tx <- decode.optional_field("idle_in_tx_ms", 5000, decode.int)
  use ws_auth <- decode.optional_field("ws_auth_ms", 5000, decode.int)
  use ws_tenant <- decode.optional_field(
    "ws_tenant_sessions",
    default_ws_tenant_sessions,
    decode.int,
  )
  use front_mem_line <- decode.optional_field(
    "front_mem_line_mb",
    default_front_mem_line_mb(),
    decode.int,
  )
  use session_bytes <- decode.optional_field(
    "session_bytes",
    default_session_bytes,
    decode.int,
  )
  use core_conns <- decode.optional_field(
    "core_conns",
    default_core_conns,
    decode.int,
  )
  use ws_node <- decode.optional_field(
    "ws_node_sessions",
    node_sessions_from_mem(front_mem_line, session_bytes),
    decode.int,
  )
  // 認証の前の session の上限(台ごと):認証の後の台の上限と同じくメモリの線から(設計 D1 4.1 の 4。満ちたら
  // queue_wait_ms 待つ。核の負荷の頭打ちは台の予算 N が持つ)
  use ws_preauth <- decode.optional_field(
    "ws_preauth_sessions",
    node_sessions_from_mem(front_mem_line, session_bytes),
    decode.int,
  )
  use ws_frame <- decode.optional_field("ws_frame_bytes", 1_048_576, decode.int)
  use session_idle <- decode.optional_field(
    "session_idle_ms",
    60_000,
    decode.int,
  )
  use ws_tenant_waiters <- decode.optional_field(
    "ws_tenant_waiters",
    ws_tenant,
    decode.int,
  )
  use ws_node_waiters <- decode.optional_field(
    "ws_node_waiters",
    ws_node,
    decode.int,
  )
  use repl_sessions <- decode.optional_field(
    "repl_sessions_per_tenant",
    default_repl_sessions_per_tenant,
    decode.int,
  )
  use repl_node <- decode.optional_field(
    "repl_node_sessions",
    default_repl_node_sessions,
    decode.int,
  )
  use repl_idle <- decode.optional_field(
    "repl_idle_ms",
    default_repl_idle_ms,
    decode.int,
  )
  use notify_backlog <- decode.optional_field(
    "notify_backlog_bytes",
    default_notify_backlog_bytes,
    decode.int,
  )
  use drain_ms <- decode.optional_field(
    "drain_ms",
    default_drain_ms,
    decode.int,
  )
  decode.success(Limits(
    deadline_ms: deadline,
    statement_timeout_ms: statement_timeout,
    max_request_bytes: max_request,
    max_response_bytes: max_response,
    max_heap_bytes: max_heap,
    concurrency:,
    queue_wait_ms: queue_wait,
    max_parallel_workers_per_gather: parallel,
    max_wal_bytes: max_wal,
    write_check_ms: write_check,
    tenant_wal_bytes_per_s: tenant_rate,
    tenant_wal_burst_bytes: tenant_burst,
    wal_share_by: share_by,
    tx_deadline_ms: tx_deadline,
    idle_in_tx_ms: idle_in_tx,
    ws_auth_ms: ws_auth,
    ws_tenant_sessions: ws_tenant,
    ws_node_sessions: ws_node,
    ws_preauth_sessions: ws_preauth,
    ws_frame_bytes: ws_frame,
    session_idle_ms: session_idle,
    ws_tenant_waiters:,
    ws_node_waiters:,
    repl_sessions_per_tenant: repl_sessions,
    repl_node_sessions: repl_node,
    repl_idle_ms: repl_idle,
    front_mem_line_mb: front_mem_line,
    session_bytes:,
    core_conns:,
    notify_backlog_bytes: notify_backlog,
    drain_ms:,
  ))
}

/// 枠の数と待ちは `limits`、接続の掃除・寿命と password の印の期限だけが `pool`
fn pool(limits: Limits) -> decode.Decoder(PoolConf) {
  // 池の遊び:60 秒 → 5 秒(契約 2026-12-01_09 の鷹野の決め 2。黙っている客の接続は核の接続を持たない)
  use idle <- decode.optional_field("idle_ms", 5000, decode.int)
  use ttl <- decode.optional_field("auth_ttl_ms", 60_000, decode.int)
  use max_age <- decode.optional_field(
    "max_age_ms",
    default_pool_max_age_ms,
    decode.int,
  )
  decode.success(PoolConf(
    limits.concurrency,
    limits.queue_wait_ms,
    idle,
    ttl,
    max_age,
  ))
}

/// 接続の寿命の既定:90 秒。核の session の壁時計の上限 WBX_SESSION_LIMIT_S(既定 120 秒)より短くして、使い回した接続が
/// 取引の途中で核に切られないようにするのが理由(便 Txr2)。借りたまま持てるのは DML のデッドライン(既定 11 秒)までで、DDL の接続は
/// 池に残らず返却で閉じる(使い回さない)ので、寿命 + 11 秒が 120 秒に収まる範囲まで延ばせる。寿命ごとに全部の接続が開き直すので、
/// 台の予算を上げると(P1)開き直しの数が増える ── 60 秒から 90 秒で開き直しは 1/3 減る(便 P2)。100 秒以上にすると核の上限との余白が
/// 10 秒を切る。DML のデッドライン(/v2・TCP の取引の limits.tx_deadline_ms と HTTP の limits.deadline_ms。どちらも既定 11 秒)を
/// 伸ばす時はこの既定も見直す
const default_pool_max_age_ms = 90_000

fn ddl() -> decode.Decoder(DdlConf) {
  // 締め切り 90 秒・statement_timeout 85 秒(Cloudflare の proxy は 100 秒で応答を切る。docs/dleam-ddl/results.md)、
  // 同時実行はテナントに 1 本
  use prefix <- decode.optional_field(
    "role_prefix",
    "dleam_ddl_",
    decode.string,
  )
  use deadline <- decode.optional_field("deadline_ms", 90_000, decode.int)
  use statement_timeout <- decode.optional_field(
    "statement_timeout_ms",
    85_000,
    decode.int,
  )
  use concurrency <- decode.optional_field("concurrency", 1, decode.int)
  use tcp_tx_deadline <- decode.optional_field(
    "tcp_tx_deadline_ms",
    1_800_000,
    decode.int,
  )
  use tcp_idle_in_tx <- decode.optional_field(
    "tcp_idle_in_tx_ms",
    60_000,
    decode.int,
  )
  use tcp_session_idle <- decode.optional_field(
    "tcp_session_idle_ms",
    600_000,
    decode.int,
  )
  decode.success(DdlConf(
    prefix,
    deadline,
    statement_timeout,
    concurrency,
    tcp_tx_deadline,
    tcp_idle_in_tx,
    tcp_session_idle,
  ))
}

fn default_ddl() -> DdlConf {
  DdlConf("dleam_ddl_", 90_000, 85_000, 1, 1_800_000, 60_000, 600_000)
}

fn meter() -> decode.Decoder(MeterConf) {
  use user <- decode.optional_field("user", "dleam_meter", decode.string)
  use password <- decode.field("password", decode.string)
  use database <- decode.optional_field(
    "database",
    "dleam_meter",
    decode.string,
  )
  use flush_ms <- decode.optional_field("flush_ms", 1000, decode.int)
  use flush_rows <- decode.optional_field("flush_rows", 200, decode.int)
  use max_buffer <- decode.optional_field("max_buffer_rows", 20_000, decode.int)
  use spool_path <- decode.optional_field("spool_path", "", decode.string)
  use write_timeout_ms <- decode.optional_field(
    "write_timeout_ms",
    5000,
    decode.int,
  )
  decode.success(MeterConf(
    user,
    password,
    database,
    flush_ms,
    flush_rows,
    max_buffer,
    spool_path,
    write_timeout_ms,
  ))
}

pub fn decoder() -> decode.Decoder(Config) {
  use listen_host <- decode.subfield(["listen", "host"], decode.string)
  use listen_port <- decode.subfield(["listen", "port"], decode.int)
  use self_name <- decode.field("self", decode.string)
  use nodes <- decode.field("nodes", decode.list(node()))
  use probe <- decode.field("probe", probe())
  use monitor <- decode.optional_field(
    "monitor",
    None,
    decode.optional(monitor()),
  )
  use limits <- decode.optional_field("limits", default_limits(), limits())
  use pool <- decode.optional_field("pool", default_pool(limits), pool(limits))
  use meter <- decode.optional_field("meter", None, decode.optional(meter()))
  use ddl <- decode.optional_field("ddl", default_ddl(), ddl())
  decode.success(Config(
    listen_host:,
    listen_port:,
    self_name:,
    nodes:,
    probe:,
    monitor:,
    limits:,
    pool:,
    meter:,
    ddl:,
  ))
}

fn default_limits() -> Limits {
  Limits(
    deadline_ms: 11_000,
    statement_timeout_ms: 10_000,
    max_request_bytes: 16_777_216,
    max_response_bytes: 8_388_608,
    max_heap_bytes: 134_217_728,
    concurrency: default_concurrency,
    queue_wait_ms: 2000,
    max_parallel_workers_per_gather: 0,
    max_wal_bytes: default_max_wal_bytes,
    write_check_ms: default_write_check_ms,
    tenant_wal_bytes_per_s: default_tenant_wal_bytes_per_s,
    tenant_wal_burst_bytes: default_tenant_wal_burst_bytes,
    wal_share_by: "cpu",
    tx_deadline_ms: 11_000,
    idle_in_tx_ms: 5000,
    ws_auth_ms: 5000,
    ws_tenant_sessions: default_ws_tenant_sessions,
    ws_node_sessions: node_sessions_from_mem(
      default_front_mem_line_mb(),
      default_session_bytes,
    ),
    ws_preauth_sessions: node_sessions_from_mem(
      default_front_mem_line_mb(),
      default_session_bytes,
    ),
    ws_frame_bytes: 1_048_576,
    session_idle_ms: 60_000,
    ws_tenant_waiters: default_ws_tenant_sessions,
    ws_node_waiters: node_sessions_from_mem(
      default_front_mem_line_mb(),
      default_session_bytes,
    ),
    repl_sessions_per_tenant: default_repl_sessions_per_tenant,
    repl_node_sessions: default_repl_node_sessions,
    repl_idle_ms: default_repl_idle_ms,
    front_mem_line_mb: default_front_mem_line_mb(),
    session_bytes: default_session_bytes,
    core_conns: default_core_conns,
    notify_backlog_bytes: default_notify_backlog_bytes,
    drain_ms: default_drain_ms,
  )
}

fn default_pool(limits: Limits) -> PoolConf {
  PoolConf(
    limits.concurrency,
    limits.queue_wait_ms,
    5000,
    60_000,
    default_pool_max_age_ms,
  )
}

pub fn parse(text: String) -> Result(Config, String) {
  json.parse(text, decoder())
  |> result.map_error(fn(e) { "invalid config: " <> describe(e) })
}

pub fn load(path: String) -> Result(Config, String) {
  use text <- result.try(read_file(path))
  parse(text)
}

@external(erlang, "dleam_ffi", "read_file")
fn read_file(path: String) -> Result(String, String)

fn describe(error: json.DecodeError) -> String {
  case error {
    json.UnableToDecode(errors) ->
      errors
      |> list_errors
    json.UnexpectedEndOfInput -> "unexpected end of input"
    json.UnexpectedByte(b) -> "unexpected byte " <> b
    json.UnexpectedSequence(s) -> "unexpected sequence " <> s
  }
}

fn list_errors(errors: List(decode.DecodeError)) -> String {
  case errors {
    [] -> ""
    [decode.DecodeError(expected, found, path), ..] ->
      "expected " <> expected <> ", found " <> found <> " at " <> join(path)
  }
}

fn join(path: List(String)) -> String {
  case path {
    [] -> "(root)"
    [one] -> one
    [first, ..rest] -> first <> "." <> join(rest)
  }
}
