//// Dleam App の画面の口(契約 2026-11-20_03 front 便、設計 tech `_drafts/dleam/22-static-apps/design.v4.md`)。
//// H1a(契約 2026-12-02_01、設計 tech `_drafts/dleam/30-console-er/design.v1.md` 10 節):1 App = 1 画面。台帳の鍵は (database, app, version)、
//// 見せ方の段は App の物(ledger.apps.level:designated・password・public)。App は当社の署名の app_put で作り、台帳に無い App は 404 no_such_app。
////
//// 画面は、置く時に検査して登録した文だけを、画面の role で流す。この module は HTTP を知らない(dleam_screen_http が包む)。
////   register/3  置く(`POST /screen/register`):鍵の道(Key)と IdP の道(Idp)。検査は外の process
////               (dleam_screen_check)、通った文を画面の role で Parse・Describe と権限の引きにかけ、台帳に書く。登録するのは検査の body だけ。
////   run/2       流す(`POST /screen`):Worker の署名(dleam_screen_sig)を確かめ、(db・App・指紋)で台帳を引き、台帳の本文を画面の role で流す。
////   admin/2     App を作る・消す・外し・鍵の置き替え・結び(`POST /screen/admin`・`/screen/bind`)。
////   access/2    Dleam Access(`POST /screen/access`):見せ方の上げ下げと読み(便 private)。誰が使える・管理できるかは ledger.app_access(H1b、console の写し)。
////   password/2  password の券を使って hash を置く(`POST /screen/password`。Worker の署名、用途 screen-password。便 private)。
//// すべて #(HttpStatus, Map) を返す(Map は JSON にする前の応答)。誤りは {ok => false, error => <コード>, message => <文>}。
//// 設計と違えた所は result.md。
////
//// Gleam への書き直し(試し、2026-12-11):外から来る項(JSON の map・台帳の行)は Dynamic のまま atom の鍵・文字列の鍵で引く。
//// 失敗の飛び方(fail = throw {http, Status, Map})は元のまま FFI(dleam_screen_ffi)の throw と catch で保つ。

import gleam/bit_array
import gleam/dict.{type Dict}
import gleam/dynamic.{type Dynamic}
import gleam/dynamic/decode
import gleam/erlang/atom.{type Atom}
import gleam/int
import gleam/list
import gleam/option.{type Option, Some}
import gleam/result
import gleam/string

// ---------------------------------------------------------------- 型と外の呼び

/// {HttpStatus, Map}
pub type Reply =
  #(Int, Dynamic)

/// 置く・読む・結ぶの認証。Key = {key, Db, Role, Password}、Idp = {idp, Token}、Company = {company, Raw, Sig}
pub type Auth {
  Key(db: String, role: String, password: String)
  Idp(token: String)
  Company(raw: String, sig: String)
}

/// dleam_route:admit/3 の Kind
pub type AdmitKind {
  Http
  Drop
}

type Undefined {
  Undefined
}

type Null {
  Null
}

type All {
  All
}

type TimeUnit {
  Second
  Millisecond
}

type Bad {
  Bad(String)
}

/// {app, App}(置き場の後始末の宛先)
type Forget {
  App(String)
}

type FloatOpt {
  Short
}

type ReOpt {
  Capture(Option(Nil))
}

type ReRes {
  Match
  Nomatch
}

type KeyKind {
  WorkerKeys
  WorkerMetaKeys
  CompanyKeys
}

type KeyMode {
  ClearNext
  KeepNext
}

type Perm {
  Use
  Manage
}

type Authority {
  AuthManage
  AuthUse
  AuthNone
}

type RoleClass {
  Owner
  Issued
  Denied
  LedgerError
}

type Admit {
  Owned(Dynamic)
  Moved(Dynamic, Dynamic, Dynamic)
  FenceTimeout(Dynamic)
  RouteStale(Dynamic, Dynamic)
  RouteUnavailable(Dynamic)
}

/// dleam_exec:spawn_limited の答え({finished, V} | {timed_out, Phase} | heap_exceeded | {crashed, Reason})
type Limited {
  Finished(Result(List(StatementResult), Dynamic))
  TimedOut(Dynamic)
  HeapExceeded
  Crashed(Dynamic)
}

type StatementResult {
  StatementResult(
    columns: List(Column),
    rows: List(List(Option(String))),
    tag: String,
  )
}

type Column {
  Column(
    name: Dynamic,
    table_id: Dynamic,
    column_id: Dynamic,
    type_id: Dynamic,
    size: Dynamic,
    modifier: Dynamic,
  )
}

type PgError {
  PgError(
    message: String,
    code: String,
    f3: Dynamic,
    f4: Dynamic,
    f5: Dynamic,
    f6: Dynamic,
    f7: Dynamic,
    f8: Dynamic,
    f9: Dynamic,
    f10: Dynamic,
    f11: Dynamic,
    f12: Dynamic,
    f13: Dynamic,
    f14: Dynamic,
    f15: Dynamic,
    f16: Dynamic,
    f17: Dynamic,
  )
}

type Jev {
  Passed
  Skipped
}

type Src {
  Body(html: String, sha256: String)
  Previous
  Version(Int)
}

type Req {
  Req(name: String, src: Src)
}

type Screen {
  Screen(name: String, html: String, sha256: String, from_version: Option(Int))
}

type Plan {
  Plan(
    name: String,
    sha256: String,
    html: String,
    from_version: Option(Int),
    changed: Bool,
    jev: Jev,
    version: Option(Int),
  )
}

type Item {
  Item(name: String, sha256: String, statements: List(Dynamic))
}

/// parse_config の答え(外へは disabled | {error, Why} | {ok, Conf} の形で返す)
type Parsed {
  Disabled
  Failed(String)
  Loaded(Dynamic)
}

type Scope {
  Account
  Person
  RoleScope(String)
  PersonScope(String, String)
}

type Looked {
  Absent
  Found(Dynamic)
  Failed2(Dynamic)
}

type Pv {
  Allowed(sub: String, name: String)
  Deny(status: Int, code: String, message: String)
}

type Vm {
  ViewOk
  ViewForbidden
  ViewError
}

type Priv {
  Has
  NotHas
  PrivError(String)
}

type ConnErr {
  ConnFront(String)
  ConnPostgres
  ConnBusy
  ConnUnavailable(String)
  ConnOther
}

@external(erlang, "dleam_screen_ffi", "identity")
fn coerce(a: a) -> b

@external(erlang, "dleam_screen_ffi", "throw_http")
fn throw_http(status: Int, body: Dynamic) -> a

@external(erlang, "dleam_screen_ffi", "throw_term")
fn throw_term(t: a) -> b

@external(erlang, "dleam_screen_ffi", "catch_http")
fn catch_http(f: fn() -> a) -> Result(a, #(Int, Dynamic))

@external(erlang, "dleam_screen_ffi", "try_catch")
fn try_catch(f: fn() -> a) -> Result(a, #(Dynamic, Dynamic))

@external(erlang, "dleam_screen_ffi", "try_after")
fn try_after(f: fn() -> a, after: fn() -> b) -> a

@external(erlang, "dleam_screen_ffi", "json_decode_try")
fn json_decode_try(raw: String) -> Result(Dynamic, Nil)

@external(erlang, "dleam_screen_ffi", "b64u_decode")
fn b64u_decode(b: Dynamic) -> Result(BitArray, Nil)

@external(erlang, "dleam_screen_ffi", "b64u_encode")
fn b64u_encode(b: BitArray) -> String

@external(erlang, "dleam_screen_ffi", "format")
fn format(fmt: String, args: List(Dynamic)) -> String

@external(erlang, "dleam_screen_ffi", "await")
fn await(
  ref: Dynamic,
  timeout: Int,
  default: #(Dynamic, Dynamic),
) -> #(Dynamic, Dynamic)

@external(erlang, "erlang", "is_binary")
fn is_binary(d: Dynamic) -> Bool

@external(erlang, "erlang", "is_integer")
fn is_integer(d: Dynamic) -> Bool

@external(erlang, "erlang", "is_list")
fn is_list(d: Dynamic) -> Bool

@external(erlang, "erlang", "is_float")
fn is_float(d: Dynamic) -> Bool

@external(erlang, "erlang", "is_boolean")
fn is_boolean(d: Dynamic) -> Bool

@external(erlang, "erlang", "is_map")
fn is_map(d: Dynamic) -> Bool

@external(erlang, "erlang", "is_atom")
fn is_atom(d: Dynamic) -> Bool

@external(erlang, "erlang", "byte_size")
fn byte_size(s: String) -> Int

@external(erlang, "erlang", "system_time")
fn system_time(unit: TimeUnit) -> Int

@external(erlang, "erlang", "monotonic_time")
fn monotonic_time(unit: TimeUnit) -> Int

@external(erlang, "erlang", "binary_to_list")
fn binary_to_list(s: String) -> Dynamic

@external(erlang, "erlang", "float_to_binary")
fn float_to_binary(f: Dynamic, opts: List(FloatOpt)) -> String

@external(erlang, "erlang", "iolist_to_binary")
fn iolist_to_binary(d: Dynamic) -> String

@external(erlang, "erlang", "binary_part")
fn binary_part(b: String, start: Int, len: Int) -> String

@external(erlang, "erlang", "spawn")
fn spawn(f: fn() -> a) -> Dynamic

@external(erlang, "erlang", "send")
fn send(pid: Dynamic, msg: a) -> Dynamic

@external(erlang, "erlang", "self")
fn self_pid() -> Dynamic

@external(erlang, "erlang", "make_ref")
fn make_ref() -> Dynamic

@external(erlang, "maps", "get")
fn maps_get(key: k, map: m) -> v

@external(erlang, "maps", "get")
fn maps_get_or(key: k, map: m, default: v) -> v

@external(erlang, "re", "run")
fn re_run(subject: String, pattern: String, opts: List(ReOpt)) -> ReRes

@external(erlang, "crypto", "hash")
fn crypto_hash(kind: Atom, data: String) -> BitArray

@external(erlang, "crypto", "hash_equals")
fn crypto_hash_equals(a: String, b: String) -> Bool

@external(erlang, "crypto", "strong_rand_bytes")
fn strong_rand_bytes(n: Int) -> BitArray

@external(erlang, "json", "decode")
fn json_decode(raw: String) -> Dynamic

@external(erlang, "json", "encode")
fn json_encode(d: Dynamic) -> Dynamic

@external(erlang, "file", "read_file")
fn read_file(path: Dynamic) -> Result(String, Dynamic)

@external(erlang, "string", "trim")
fn string_trim(s: String) -> String

@external(erlang, "persistent_term", "put")
fn pt_put(key: Atom, value: a) -> Dynamic

@external(erlang, "persistent_term", "get")
fn pt_get(key: Atom) -> a

@external(erlang, "persistent_term", "get")
fn pt_get_or(key: Atom, default: a) -> a

@external(erlang, "logger", "error")
fn log_error(fmt: String, args: List(Dynamic)) -> Dynamic

@external(erlang, "logger", "notice")
fn log_notice(fmt: String, args: List(Dynamic)) -> Dynamic

@external(erlang, "logger", "warning")
fn log_warning(fmt: String, args: List(Dynamic)) -> Dynamic

@external(erlang, "epgsql", "equery")
fn epgsql_equery(conn: Dynamic, sql: String, params: List(String)) -> Dynamic

@external(erlang, "epgsql", "parse")
fn epgsql_parse(
  conn: Dynamic,
  name: Dynamic,
  sql: String,
  types: Dynamic,
) -> Dynamic

@external(erlang, "epgsql", "sync")
fn epgsql_sync(conn: Dynamic) -> Dynamic

@external(erlang, "dleam_ledger", "enabled")
fn ledger_enabled() -> Bool

@external(erlang, "dleam_ledger", "start")
fn ledger_start(conf: Dynamic) -> Result(Dynamic, Dynamic)

@external(erlang, "dleam_ledger", "must")
fn ledger_must(d: Dynamic) -> Dynamic

@external(erlang, "dleam_crypt", "load")
fn crypt_load(key_file: Dynamic) -> Dynamic

@external(erlang, "dleam_crypt", "encrypt")
fn crypt_encrypt(db: String, role: String, plain: String) -> Dynamic

@external(erlang, "dleam_crypt", "decrypt")
fn crypt_decrypt(
  db: String,
  role: String,
  kid: Dynamic,
  blob: #(Dynamic, Dynamic),
) -> Result(String, Dynamic)

@external(erlang, "dleam_crypt", "reload")
fn crypt_reload() -> Dynamic

@external(erlang, "dleam_crypt", "current_kid")
fn crypt_current_kid() -> Result(Dynamic, Dynamic)

@external(erlang, "dleam_crypt", "kids")
fn crypt_kids() -> List(String)

@external(erlang, "dleam_exec", "with_conn")
fn with_conn(
  db: String,
  role: String,
  password: String,
  f: fn(Dynamic) -> Dynamic,
) -> Dynamic

@external(erlang, "dleam_exec", "execute")
fn exec_execute(
  db: String,
  role: String,
  password: String,
  statements: List(#(String, List(Option(String)))),
  begin: Option(String),
) -> Dynamic

@external(erlang, "dleam_ffi", "spawn_limited")
fn spawn_limited(f: fn() -> Dynamic, timeout_ms: Int, max_heap: Int) -> Limited

@external(erlang, "dleam_ffi", "forward")
fn forward(
  url: String,
  headers: List(#(String, String)),
  body: String,
  timeout_ms: Int,
) -> Result(#(Int, Dynamic, String), String)

@external(erlang, "dleam_pool", "forget_role")
fn pool_forget_role(db: String, role: String) -> Dynamic

@external(erlang, "dleam_meter", "parsed")
fn meter_parsed(db: String, role: String, kind: String, n: Int) -> Dynamic

@external(erlang, "dleam_meter", "screen")
fn meter_screen(app: String, sha: String) -> Dynamic

@external(erlang, "dleam_route", "admit")
fn route_admit(db: String, deadline: Int, kind: AdmitKind) -> Admit

@external(erlang, "dleam_route", "leave")
fn route_leave(token: Dynamic) -> Dynamic

@external(erlang, "dleam_reserved", "sql_refusal")
fn reserved_sql_refusal(db: String, role: String) -> String

@external(erlang, "dleam_screen_sig", "configure")
fn sig_configure(conf: Dynamic) -> Dynamic

@external(erlang, "dleam_screen_sig", "verify")
fn sig_verify(kind: KeyKind, purpose: String, req: #(String, String)) -> Dynamic

@external(erlang, "dleam_screen_sig", "check_exp")
fn sig_check_exp(exp: Dynamic, now: Int) -> Dynamic

@external(erlang, "dleam_screen_sig", "first_use")
fn sig_first_use(request_id: String, exp: Dynamic, now: Int) -> Bool

@external(erlang, "dleam_screen_check", "configure")
fn check_configure(conf: Dynamic) -> Dynamic

@external(erlang, "dleam_screen_check", "run")
fn check_run(req: String) -> Dynamic

@external(erlang, "dleam_screen_deploy", "configure")
fn deploy_configure(conf: Dynamic) -> Dynamic

@external(erlang, "dleam_screen_deploy", "configured")
fn deploy_configured() -> Bool

@external(erlang, "dleam_screen_deploy", "delete")
fn deploy_delete(db: String, which: Dynamic) -> Dynamic

@external(erlang, "dleam_screen_deploy", "get")
fn deploy_get(db: String, app: String, sha: String) -> Result(String, Dynamic)

@external(erlang, "dleam_screen_deploy", "put")
fn deploy_put(db: String, app: String, sha: String, html: String) -> Dynamic

@external(erlang, "dleam_screen_deploy", "jev")
fn deploy_jev(db: String, items: List(#(String, String, String))) -> Dynamic

@external(erlang, "dleam_idp_path", "configure")
fn idp_configure(conf: Dynamic) -> Dynamic

@external(erlang, "dleam_idp_path", "viewer_audience")
fn idp_viewer_audience2(db: String, label: String) -> Dynamic

@external(erlang, "dleam_idp_path", "viewer_audience")
fn idp_viewer_audience3(db: String, name: String, label: String) -> Dynamic

@external(erlang, "dleam_idp_path", "role_name")
fn idp_role_name(db: String, role: String) -> Dynamic

@external(erlang, "dleam_idp_path", "role_class")
fn idp_role_class(db: String, role: String) -> RoleClass

@external(erlang, "dleam_idp_path", "credentials")
fn idp_credentials(
  db: String,
  role: String,
) -> Result(String, #(Int, String, String))

@external(erlang, "dleam_idp_path", "authorize")
fn idp_authorize(
  token: String,
  db: String,
  role: Dynamic,
) -> Result(Dynamic, #(Int, String, String))

@external(erlang, "dleam_idp_path", "verify_viewer")
fn idp_verify_viewer(
  token: String,
  db: String,
  app: String,
  host: String,
) -> Result(Dynamic, Dynamic)

@external(erlang, "dleam_idp_path", "verify")
fn idp_verify(token: String, db: String) -> Result(Dynamic, Dynamic)

@external(erlang, "dleam_screen_db", "init")
fn db_init() -> Dynamic

@external(erlang, "dleam_screen_db", "invalidate")
fn db_invalidate(db: String) -> Dynamic

@external(erlang, "dleam_screen_db", "statements")
fn db_statements(db: String, app: String, fp: String) -> Dynamic

@external(erlang, "dleam_screen_db", "key")
fn db_key(db: String, role: String) -> Dynamic

@external(erlang, "dleam_screen_db", "level")
fn db_level(db: String, app: String) -> Dynamic

@external(erlang, "dleam_screen_db", "access")
fn db_access(db: String, app: String, principal: String) -> Dynamic

@external(erlang, "dleam_screen_db", "access_of")
fn db_access_of(db: String, app: String) -> Dynamic

@external(erlang, "dleam_screen_db", "screen_current")
fn db_screen_current(db: String, app: String) -> Dynamic

@external(erlang, "dleam_screen_db", "app_row")
fn db_app_row(db: String, app: String) -> Dynamic

@external(erlang, "dleam_screen_db", "apps_list")
fn db_apps_list(db: String) -> Dynamic

@external(erlang, "dleam_screen_db", "register")
fn db_register(
  db: String,
  role: String,
  who: #(String, String),
  items: List(Dynamic),
  key_row: Dynamic,
  auth_fun: fn(Dynamic, String, Dynamic) -> Dynamic,
) -> Result(List(#(String, Int)), Dynamic)

@external(erlang, "dleam_screen_db", "withdraw")
fn db_withdraw(db: String, app: String, version: Dynamic, by: String) -> Dynamic

@external(erlang, "dleam_screen_db", "key_put")
fn db_key_put(
  db: String,
  role: String,
  blob: #(Dynamic, Dynamic, Dynamic),
  actor: String,
  mode: Dynamic,
) -> Dynamic

@external(erlang, "dleam_screen_db", "key_delete")
fn db_key_delete(db: String, role: String, actor: String) -> Dynamic

@external(erlang, "dleam_screen_db", "bind")
fn db_bind(
  db: String,
  role: String,
  iss: String,
  sub: String,
  actor: String,
) -> Dynamic

@external(erlang, "dleam_screen_db", "unbind")
fn db_unbind(
  db: String,
  role: String,
  who: #(String, String),
  actor: String,
) -> Dynamic

@external(erlang, "dleam_screen_db", "bindings")
fn db_bindings(db: String) -> Dynamic

@external(erlang, "dleam_screen_db", "all_keys")
fn db_all_keys() -> Result(
  List(#(String, String, Dynamic, Dynamic, Dynamic)),
  Dynamic,
)

@external(erlang, "dleam_screen_db", "key_replace")
fn db_key_replace(
  db: String,
  role: String,
  blob: #(Dynamic, Dynamic, Dynamic),
  kid: Dynamic,
) -> Dynamic

@external(erlang, "dleam_screen_db", "key_next_fresh")
fn db_key_next_fresh(db: String, role: String) -> Dynamic

@external(erlang, "dleam_screen_db", "key_next_put")
fn db_key_next_put(
  db: String,
  role: String,
  blob: #(Dynamic, Dynamic, Dynamic),
  actor: String,
) -> Dynamic

@external(erlang, "dleam_screen_db", "key_promote")
fn db_key_promote(db: String, role: String, ct: Dynamic, by: String) -> Dynamic

@external(erlang, "dleam_screen_db", "key_row_delete")
fn db_key_row_delete(db: String, role: String, actor: String) -> Dynamic

@external(erlang, "dleam_screen_db", "keys_status")
fn db_keys_status(db: String, which: Dynamic) -> Dynamic

@external(erlang, "dleam_screen_db", "all_next_keys")
fn db_all_next_keys() -> Result(
  List(#(String, String, Dynamic, Dynamic, Dynamic)),
  Dynamic,
)

@external(erlang, "dleam_screen_db", "key_next_replace")
fn db_key_next_replace(
  db: String,
  role: String,
  blob: #(Dynamic, Dynamic, Dynamic),
  kid: Dynamic,
  ct: Dynamic,
) -> Dynamic

@external(erlang, "dleam_screen_db", "suspended")
fn db_suspended(db: String) -> Dynamic

@external(erlang, "dleam_screen_db", "suspend")
fn db_suspend(db: String, reason: String, actor: String) -> Dynamic

@external(erlang, "dleam_screen_db", "resume")
fn db_resume(db: String, actor: String) -> Dynamic

@external(erlang, "dleam_screen_db", "drop_database")
fn db_drop_database(db: String, actor: String) -> Dynamic

@external(erlang, "dleam_screen_db", "app_put")
fn db_app_put(
  db: String,
  app: String,
  org: String,
  owner: String,
  actor: String,
) -> Dynamic

@external(erlang, "dleam_screen_db", "app_drop")
fn db_app_drop(db: String, app: String, actor: String) -> Dynamic

@external(erlang, "dleam_screen_db", "access_replace")
fn db_access_replace(
  db: String,
  app: String,
  rev: Int,
  entries: List(#(String, Perm)),
  actor: String,
) -> Dynamic

@external(erlang, "dleam_screen_db", "set_level")
fn db_set_level(
  db: String,
  app: String,
  level: String,
  principal: String,
) -> Dynamic

@external(erlang, "dleam_screen_db", "ticket_issue")
fn db_ticket_issue(
  db: String,
  app: String,
  hash: String,
  principal: String,
) -> Dynamic

@external(erlang, "dleam_screen_db", "ticket_redeem")
fn db_ticket_redeem(
  db: String,
  app: String,
  hash: String,
  pw_hash: String,
  by: String,
) -> Dynamic

@external(erlang, "dleam_screen_db", "current_row")
fn db_current_row(db: String, app: String) -> Dynamic

@external(erlang, "dleam_screen_db", "versions_of")
fn db_versions_of(db: String, app: String) -> Result(List(Dynamic), Dynamic)

@external(erlang, "dleam_screen_db", "version_row")
fn db_version_row(db: String, app: String, version: Int) -> Dynamic

@external(erlang, "dleam_screen_db", "company_withdrawn")
fn db_company_withdrawn(db: String, sha: String) -> Dynamic

@external(erlang, "dleam_screen_db", "audit_only")
fn db_audit_only(
  db: String,
  app: String,
  principal: String,
  client: String,
  what: #(String, Dynamic),
) -> Dynamic

@external(erlang, "dleam_screen_db", "manage_rows")
fn db_manage_rows(db: String) -> Result(List(Dynamic), Dynamic)

@external(erlang, "dleam_screen_db", "principal_apps")
fn db_principal_apps(
  db: String,
  principal: String,
) -> Result(Dict(String, Dynamic), Dynamic)

@external(erlang, "dleam_screen_db", "delete_versions")
fn db_delete_versions(db: String, app: String, principal: String) -> Dynamic

// ---------------------------------------------------------------- 小さな道具

fn dyn(a: a) -> Dynamic {
  coerce(a)
}

fn int_of(d: Dynamic) -> Int {
  coerce(d)
}

fn atm(s: String) -> Atom {
  atom.create(s)
}

fn ok_atom() -> Dynamic {
  dyn(atm("ok"))
}

fn null() -> Dynamic {
  dyn(Null)
}

/// atom の鍵の map(JSON にする前の応答)を作る
fn obj(pairs: List(#(String, Dynamic))) -> Dynamic {
  pairs
  |> list.map(fn(p) { #(atm(p.0), p.1) })
  |> dict.from_list
  |> dyn
}

fn am(m: Dynamic) -> Dict(Atom, Dynamic) {
  coerce(m)
}

/// maps:merge(A, B)
fn merge(a: Dynamic, b: Dynamic) -> Dynamic {
  dict.merge(am(a), am(b)) |> dyn
}

/// Map#{Key => Value}
fn aput(m: Dynamic, key: String, value: Dynamic) -> Dynamic {
  dict.insert(am(m), atm(key), value) |> dyn
}

/// maps:get(Key, Map)(atom の鍵。無ければ crash)
fn aget(m: Dynamic, key: String) -> a {
  maps_get(atm(key), m)
}

fn aget_or(m: Dynamic, key: String, default: Dynamic) -> Dynamic {
  maps_get_or(atm(key), m, default)
}

/// maps:get(Key, Map)(binary の鍵。無ければ crash)
fn bget(m: Dynamic, key: String) -> a {
  maps_get(key, m)
}

/// maps:get(Key, Json, undefined)
fn jget(json: Dynamic, key: String) -> Dynamic {
  maps_get_or(key, json, dyn(Undefined))
}

fn sm(m: Dynamic) -> Dict(String, Dynamic) {
  coerce(m)
}

fn elem(d: Dynamic, i: Int) -> Result(Dynamic, Nil) {
  decode.run(d, decode.at([i], decode.dynamic))
  |> result.replace_error(Nil)
}

fn elem1(d: Dynamic) -> Dynamic {
  case elem(d, 1) {
    Ok(x) -> x
    Error(_) -> dyn(Nil)
  }
}

/// atom の名、または tuple の頭の atom の名(それ以外は "")
fn tag_of(d: Dynamic) -> String {
  case is_atom(d) {
    True -> atom.to_string(atom.cast_from_dynamic(d))
    False ->
      case elem(d, 0) {
        Ok(h) ->
          case is_atom(h) {
            True -> atom.to_string(atom.cast_from_dynamic(h))
            False -> ""
          }
        Error(_) -> ""
      }
  }
}

fn is_ok_atom(d: Dynamic) -> Bool {
  d == ok_atom()
}

/// ok | {error, E} を Result に
fn plain_ok(d: Dynamic) -> Result(Nil, Dynamic) {
  case is_ok_atom(d) {
    True -> Ok(Nil)
    False -> Error(elem1(d))
  }
}

fn is_err(d: Dynamic) -> Bool {
  tag_of(d) == "error"
}

fn look(d: Dynamic) -> Looked {
  case is_err(d) {
    True -> Failed2(d)
    False ->
      case d == dyn(option.None) {
        True -> Absent
        False -> Found(d)
      }
  }
}

fn re_match(subject: String, pattern: String) -> Bool {
  case re_run(subject, pattern, [Capture(option.None)]) {
    Match -> True
    Nomatch -> False
  }
}

fn hex(bin: BitArray) -> String {
  bit_array.base16_encode(bin) |> string.lowercase
}

fn sha256_hex(s: String) -> String {
  hex(crypto_hash(atm("sha256"), s))
}

fn fail(status: Int, code: String, message: String) -> a {
  throw_http(
    status,
    obj([
      #("ok", dyn(False)),
      #("error", dyn(code)),
      #("message", dyn(message)),
    ]),
  )
}

/// Cond orelse fail(...)
fn ensure(cond: Bool, status: Int, code: String, message: String) -> Nil {
  case cond {
    True -> Nil
    False -> fail(status, code, message)
  }
}

fn guard(f: fn() -> Reply) -> Reply {
  case catch_http(f) {
    Ok(r) -> r
    Error(r) -> r
  }
}

fn conf_key(name: String) -> Atom {
  atm(name)
}

pub fn enabled() -> Bool {
  pt_get_or(conf_key("dleam_screen_on"), False)
}

fn need_ledger() -> Nil {
  ensure(
    ledger_enabled(),
    503,
    "unavailable",
    "the screen ledger is not available",
  )
}

fn ledger_unreadable() -> a {
  fail(503, "unavailable", "the screen ledger could not be read")
}

// ---------------------------------------------------------------- 起動と設定

/// 設定のファイル(DLEAM_FRONT_CONFIG)の ledger・screen の節を読む。ledger が無ければ /screen は 404 のまま(今の前段のまま)。
pub fn start(path: String) -> Nil {
  let assert Ok(bin) = read_file(dyn(path))
  let top = json_decode(bin)
  case parse(top) {
    Disabled -> {
      let _ = pt_put(conf_key("dleam_screen_on"), False)
      Nil
    }
    Failed(why) -> {
      let _ = pt_put(conf_key("dleam_screen_on"), False)
      let _ = log_error("dleam screen: not started: ~ts", [dyn(why)])
      Nil
    }
    Loaded(conf) -> {
      let key_file: Dynamic = aget(conf, "crypt_key_file")
      case plain_ok(crypt_load(key_file)) {
        Ok(_) -> {
          let _ = db_init()
          let assert Ok(_) = ledger_start(aget(conf, "ledger"))
          let assert True =
            is_ok_atom(
              sig_configure(
                dyn(
                  dict.take(am(conf), [
                    atm("worker_keys"),
                    atm("worker_meta_keys"),
                    atm("company_keys"),
                  ]),
                ),
              ),
            )
          let assert True = is_ok_atom(check_configure(aget(conf, "check")))
          let assert True =
            is_ok_atom(
              deploy_configure(
                deploy_conf(aget_or(conf, "deploy", dyn(Undefined))),
              ),
            )
          let assert True = is_ok_atom(idp_configure(idp_path_conf(conf)))
          let _ =
            pt_put(
              conf_key("dleam_screen_conf"),
              dict.drop(am(conf), [atm("ledger")]),
            )
          let _ = pt_put(conf_key("dleam_screen_on"), True)
          Nil
        }
        Error(reason) -> {
          let _ = pt_put(conf_key("dleam_screen_on"), False)
          let _ =
            log_error(
              "dleam screen: not started: the key file ~ts is unusable (~p). It must be a regular file with mode 600 "
                <> "holding `<kid> <base64 of 32 bytes>` lines",
              [key_file, reason],
            )
          Nil
        }
      }
    }
  }
}

/// 設定の JSON(decode 済みの map)→ disabled | {error, Why} | {ok, Conf}。値の形をここで縛る(試しが見る)
pub fn parse_config(top: Dynamic) -> Dynamic {
  case parse(top) {
    Disabled -> dyn(atm("disabled"))
    Failed(why) -> dyn(Error(why))
    Loaded(conf) -> dyn(Ok(conf))
  }
}

fn parse(top: Dynamic) -> Parsed {
  let l = maps_get_or("ledger", top, null())
  case l == null() {
    True -> Disabled
    False ->
      case ledger_triple(l) {
        Ok(ledger) ->
          case maps_get_or("screen", top, null()) {
            s -> {
              case is_map(s) {
                True -> screen_conf(s, ledger)
                False -> Failed("the `screen` section is missing")
              }
            }
          }
        Error(_) ->
          Failed("the `ledger` section needs user, password and database")
      }
  }
}

fn ledger_triple(l: Dynamic) -> Result(Dynamic, Nil) {
  case is_map(l) {
    False -> Error(Nil)
    True -> {
      let m = sm(l)
      use u <- result.try(dict.get(m, "user"))
      use p <- result.try(dict.get(m, "password"))
      use d <- result.try(dict.get(m, "database"))
      case is_binary(u) && is_binary(p) && is_binary(d) {
        True -> Ok(obj([#("user", u), #("password", p), #("database", d)]))
        False -> Error(Nil)
      }
    }
  }
}

fn screen_conf(s: Dynamic, ledger: Dynamic) -> Parsed {
  case try_catch(fn() { conf_body(s, ledger) }) {
    Ok(conf) -> Loaded(conf)
    Error(#(class, reason)) ->
      case tag_of(class) == "throw" && tag_of(reason) == "bad" {
        True -> {
          let k: String = coerce(elem1(reason))
          Failed("screen." <> k <> " is wrong")
        }
        False ->
          Failed(
            "the `screen` section is malformed (kid/pub of the keys must be {kid, pub = base64url of 32 bytes})",
          )
      }
  }
}

fn conf_body(s: Dynamic, ledger: Dynamic) -> Dynamic {
  let bin = fn(k: String, default: String) -> String {
    let v = maps_get_or(k, s, dyn(default))
    case is_binary(v) {
      True -> coerce(v)
      False -> throw_term(Bad(k))
    }
  }
  let keys = fn(k: String) -> List(#(String, BitArray)) {
    let l = maps_get_or(k, s, dyn([]))
    case is_list(l) {
      True ->
        list.map(coerce(l), fn(e: Dynamic) {
          let kid: Dynamic = bget(e, "kid")
          let pub_: Dynamic = bget(e, "pub")
          let assert Ok(raw) = b64u_decode(pub_)
          let assert 32 = bit_array.byte_size(raw)
          let assert True =
            is_binary(kid) && re_match(coerce(kid), "^[A-Za-z0-9_-]{1,32}$")
          #(coerce(kid), raw)
        })
      False -> throw_term(Bad(k))
    }
  }
  let issuers = case maps_get_or("issuers", s, dyn([])) {
    l2 ->
      case is_list(l2) {
        True ->
          list.filter_map(coerce(l2), fn(e: Dynamic) {
            case is_map(e) {
              False -> Error(Nil)
              True ->
                case dict.get(sm(e), "iss"), dict.get(sm(e), "jwks") {
                  Ok(iss), Ok(jwks) ->
                    case is_binary(iss) && is_binary(jwks) {
                      True -> Ok(#(iss, jwks))
                      False -> Error(Nil)
                    }
                  _, _ -> Error(Nil)
                }
            }
          })
        False -> throw_term(Bad("issuers"))
      }
  }
  let worker = keys("worker_keys")
  let worker_meta = keys("worker_meta_keys")
  let company = keys("company_keys")
  let _ = case worker == [] {
    True -> throw_term(Bad("worker_keys"))
    False -> Nil
  }
  let crypt_key_file =
    binary_to_list(bin("crypt_key_file", "/etc/dleam-front/ledger.key"))
  let check =
    obj([
      #(
        "bin",
        binary_to_list(bin("check_bin", "/usr/local/bin/dleam-app-check")),
      ),
      #(
        "work_dir",
        binary_to_list(bin("work_dir", "/var/lib/dleam-front/check")),
      ),
    ])
  let aud = bin("aud", "https://{id}.dleam.io")
  let app_domain = bin("app_domain", "dleam.app")
  // host の label の後ろ付け(stgapp 便)。本番は空、staging は `-stg`。形は `-` で始まる英数字(空でもよい)
  let label_suffix = case bin("label_suffix", "") {
    sfx ->
      case byte_size(sfx) <= 16 {
        True -> {
          let _ = case sfx == "" || re_match(sfx, "^-[a-z0-9]+$") {
            True -> Nil
            False -> throw_term(Bad("label_suffix"))
          }
          sfx
        }
        False -> throw_term(Bad("label_suffix"))
      }
  }
  let admin_token_sha256 = case maps_get_or("admin_token_sha256", s, null()) {
    h ->
      case is_binary(h) && byte_size(coerce(h)) == 64 {
        True -> h
        False ->
          case h == null() {
            True -> dyn(Undefined)
            False -> throw_term(Bad("admin_token_sha256"))
          }
      }
  }
  let idp_module = atm(bin("idp_module", "dleam_idp_token"))
  // 置く側の Worker(deploy-a 便)。無ければ置く(dry_run でない register)・戻し・source は 503
  let deploy = case maps_get_or("deploy", s, null()) {
    dv ->
      case dv == null() {
        True -> dyn(Undefined)
        False ->
          case is_map(dv) {
            False -> throw_term(Bad("deploy"))
            True ->
              case dict.get(sm(dv), "url"), dict.get(sm(dv), "token_file") {
                Ok(durl), Ok(dfile) ->
                  case is_binary(durl) && is_binary(dfile) {
                    True -> {
                      let assert True =
                        re_match(coerce(durl), "^https?://[^\\s]+$")
                      obj([
                        #("url", durl),
                        #("token_file", binary_to_list(coerce(dfile))),
                      ])
                    }
                    False -> throw_term(Bad("deploy"))
                  }
                _, _ -> throw_term(Bad("deploy"))
              }
          }
      }
  }
  obj([
    #("ledger", ledger),
    #("crypt_key_file", crypt_key_file),
    #("check", check),
    #("worker_keys", dyn(worker)),
    #("worker_meta_keys", dyn(worker_meta)),
    #("company_keys", dyn(company)),
    #("issuers", dyn(issuers)),
    #("aud", dyn(aud)),
    #("app_domain", dyn(app_domain)),
    #("label_suffix", dyn(label_suffix)),
    #("admin_token_sha256", admin_token_sha256),
    #("idp_module", dyn(idp_module)),
    #("deploy", deploy),
  ])
}

fn conf() -> Dynamic {
  pt_get(conf_key("dleam_screen_conf"))
}

/// 見る人の宛先(dleam_idp_path)の設定。画面の URL(screen_url/2)も同じ設定の viewer_audience から作る(label・後ろ付け・domain の規則は 1 か所)
pub fn idp_path_conf(conf: Dynamic) -> Dynamic {
  obj([
    #("issuers", aget(conf, "issuers")),
    #("aud", aget(conf, "aud")),
    #("app_domain", aget(conf, "app_domain")),
    #("label_suffix", aget(conf, "label_suffix")),
    #("module", aget(conf, "idp_module")),
  ])
}

/// 置く側の Worker の token の file(1 行)を読む。読めなければ log に出して置く側なし(置く要求は 503)
fn deploy_conf(d: Dynamic) -> Dynamic {
  case d == dyn(Undefined) {
    True -> d
    False -> {
      let url: Dynamic = aget(d, "url")
      let file: Dynamic = aget(d, "token_file")
      case read_file(file) {
        Ok(raw) -> {
          let t = string_trim(raw)
          case byte_size(t) >= 16 {
            True -> obj([#("url", url), #("token", dyn(t))])
            False -> {
              let _ =
                log_error(
                  "dleam screen: the deploy token file ~ts is too short",
                  [file],
                )
              dyn(Undefined)
            }
          }
        }
        Error(why) -> {
          let _ =
            log_error(
              "dleam screen: the deploy token file ~ts is unreadable (~p)",
              [file, why],
            )
          dyn(Undefined)
        }
      }
    }
  }
}

// ---------------------------------------------------------------- 置く

/// Auth = Key(Db, Role, Password) | Idp(Token)。Json = decode 済みの要求の本文。Client = <<>> | MCP の client の名
pub fn register(auth: Auth, json: Dynamic, client: Dynamic) -> Reply {
  guard(fn() { do_register(auth, json, sanitize_client(client)) })
}

fn sanitize_client(c: Dynamic) -> String {
  case is_binary(c) {
    True ->
      case re_match(coerce(c), "^[ -~]{0,128}$") {
        True -> coerce(c)
        False -> ""
      }
    False -> ""
  }
}

fn do_register(auth: Auth, json: Dynamic, client0: String) -> Reply {
  need_ledger()
  let dry_run = bool_field(json, "dry_run", False)
  // 段 1:host を持てる database か(pg_name の形 `<名>_<slug>`。label は `_` を `-` に替えた物)。名の形だけなので認証の前に見る
  host_form(auth_db(auth, json))
  // 持ち主の鍵かどうか(4 番目)は、置いてよいかに効かない(H1b:置けるのは ledger.app_access の manage の主体だけ。鍵の道の主体は key:<role>)
  let #(db, role, principal, _is_owner_key, password, key_put, token_client) =
    authenticate(auth, json)
  check_not_suspended(db)
  // client:header Dleam-Client が先、無ければ IdP の token の client_id(claude.ai ほか。dleam・dcr_…・web)
  let client = case client0 {
    "" -> sanitize_client(token_client)
    _ -> client0
  }
  // 台帳に無い App には置けない(App を作るのは当社の署名の app_put。H1a)。認証の後に見る(名の有無を認証の前に教えない)
  let req = request_screen(json)
  let _ = app_exists(db, req.name)
  // 戻し(from_version)は、書き替えてよい人かを先に見てから台帳の版の sha256 で置き場から HTML を引く(読めない人に前の版の文を検査の誤りで見せない)
  let screens = [source_of(db, req, principal)]
  let check = run_check(json, screens)
  let ok_flag = jget(check, "ok")
  case ok_flag == dyn(True) {
    True -> {
      let checked: List(Dynamic) = bget(check, "screens")
      let items = items_of(screens, checked)
      let stmts =
        list.flat_map(items, fn(i) {
          list.map(i.statements, fn(s) { #(i.name, s) })
        })
      // 預かった鍵(IdP の道・持ち主の鍵で作る発行した role の画面)で繋ぐ時は、今の鍵が古ければ次の鍵で試す(keys 便)
      let problems = describe(db, role, password, stmts, !key_put)
      let _ = case problems {
        [] -> Nil
        _ ->
          throw_http(
            400,
            obj([
              #("ok", dyn(False)),
              #("error", dyn("role_cannot_run")),
              #(
                "message",
                dyn(
                  "the statements cannot be run by the screen's role; nothing was registered",
                ),
              ),
              #("role", dyn(role)),
              #("problems", dyn(problems)),
            ]),
          )
      }
      let _ = case dry_run {
        True -> {
          let assert [s, ..] = screens
          throw_http(
            200,
            merge(
              obj([
                #("ok", dyn(True)),
                #("dry_run", dyn(True)),
                #("db", dyn(db)),
                #("role", dyn(role)),
                #("put_by", dyn(principal)),
              ]),
              merge(
                screen_out(s.name, items, checked),
                obj([#("bytes", dyn(byte_size(s.html)))]),
              ),
            ),
          )
        }
        False -> Nil
      }
      // 段 4:変わったか・Jev を飛ばすか・当社が外した中身か(台帳の読みだけ)。書き替えてよいかもここで見る(取引の中でもう 1 度見る)
      let plans = list.map(screens, fn(s) { plan(db, role, s, principal) })
      let changed = list.filter(plans, fn(p) { p.changed })
      // 段 5:Jev(変わった画面のうち、この画面の過去の版に無い中身だけ)。1 つでも止まれば何も上げず何も書かない
      jev_gate(
        db,
        list.filter(changed, fn(p) { p.jev == Passed }),
        principal,
        client,
      )
      // 段 6:置き場へ上げる(中身の sha256 で名を付けるので、台帳の取引の前に上げてよい)。1 つでも落ちれば台帳は書かない。
      // 変わらない画面も上げる(同じ key・同じ中身で冪等。Jev は飛ばすまま)── 消し・名替えの後の /delete と競って object が消えても、
      // 同じ HTML で置き直せば戻る(r2、柏木のゲート 2 P1-3)
      list.each(plans, fn(p) { store(db, p) })
      // 段 7:台帳の 1 取引(取引の中で外へ出ない)
      let changed_items =
        list.filter(items, fn(i) {
          list.any(changed, fn(p) { p.name == i.name })
        })
      let key_row = case key_put && deposit_kept(db, role) {
        True -> encrypt_key(db, role, password, key_mode(db, role, password))
        False -> dyn(option.None)
      }
      let auth_fun = fn(c: Dynamic, name: String, _owner: Dynamic) -> Dynamic {
        may_rewrite(c, db, name, principal)
      }
      let done = case changed_items == [] && key_row == dyn(option.None) {
        True -> []
        False ->
          case
            db_register(
              db,
              role,
              #(principal, client),
              list.map(changed_items, item_map),
              key_row,
              auth_fun,
            )
          {
            Ok(d) -> d
            Error(e) -> register_error(e)
          }
      }
      // 段 8:返す(1 App = 1 画面なので、画面の結果を本文の頭に並べる)
      let assert [first, ..] =
        list.map(plans, fn(p) { screen_result(db, p, done, items, checked) })
      #(
        200,
        merge(
          obj([
            #("ok", dyn(True)),
            #("db", dyn(db)),
            #("role", dyn(role)),
            #("put_by", dyn(principal)),
          ]),
          first,
        ),
      )
    }
    False ->
      case ok_flag == dyn(False) {
        True -> #(
          400,
          obj([
            #("ok", dyn(False)),
            #("error", dyn("check_failed")),
            #(
              "message",
              dyn("the screens did not pass the check; nothing was registered"),
            ),
            #("check", check),
          ]),
        )
        False -> panic as "case_clause: the check answer has no ok"
      }
  }
}

fn register_error(e: Dynamic) -> a {
  let other = fn() {
    let _ = log_error("dleam screen: ledger write failed: ~p", [e])
    fail(503, "unavailable", "the screen ledger could not be written")
  }
  case forbidden_of(dyn(Error(e))) {
    Error(_) -> other()
    Ok(x) ->
      case is_pair(x) {
        True ->
          case tag_of(elem1(x)) == "no_such_app" {
            True -> no_such_app()
            False -> {
              let assert Ok(name) = elem(x, 0)
              fail(
                403,
                "not_allowed",
                format("you may not rewrite the app ~ts (~ts)", [name, elem1(x)]),
              )
            }
          }
        False ->
          case x == dyn(atm("moving")) {
            True -> fail_moving()
            False -> other()
          }
      }
  }
}

/// {error, {forbidden, X}} の X
fn forbidden_of(e: Dynamic) -> Result(Dynamic, Nil) {
  case is_err(e) {
    False -> Error(Nil)
    True -> {
      let inner = elem1(e)
      case tag_of(inner) == "forbidden" && !is_atom(inner) {
        True -> elem(inner, 1)
        False -> Error(Nil)
      }
    }
  }
}

fn is_pair(d: Dynamic) -> Bool {
  result.is_ok(elem(d, 1)) && result.is_error(elem(d, 2))
}

fn is_triple(d: Dynamic) -> Bool {
  result.is_ok(elem(d, 2)) && result.is_error(elem(d, 3))
}

fn auth_db(auth: Auth, json: Dynamic) -> String {
  case auth {
    Key(db, _, _) -> db
    _ -> {
      let d = jget(json, "db")
      case is_binary(d) {
        True -> coerce(d)
        False -> fail(400, "db_required", "`db` is required")
      }
    }
  }
}

/// host を持てる database の名(console の pg_name `<名>_<slug>`)。-> ok | 400 no_host
/// r2(柏木のゲート 2 P1-6):アカウント名が予約の一覧(正は app/worker/src/reserved.json)にある database も、Worker(label.js の labelFor)が host を断るので 400 no_host
fn host_form(db: String) -> Nil {
  case re_match(db, "^[a-z][a-z0-9]{0,19}_[a-z][a-z0-9]{2,19}$") {
    True -> {
      let assert Ok(#(_, slug)) = string.split_once(db, "_")
      ensure(
        !list.contains(reserved_slugs, slug),
        400,
        "no_host",
        "this database cannot have a dleam.app host (its account name `"
          <> slug
          <> "` is reserved)",
      )
    }
    False ->
      fail(
        400,
        "no_host",
        "this database cannot have a dleam.app host (its name is not <name>_<account>, made by the console)",
      )
  }
  // 後ろ付け(staging の `-stg`)を足した host の label も 63 字まで
  case tag_of(idp_viewer_audience2(db, label_of(db))) {
    "ok" -> Nil
    _ ->
      fail(
        400,
        "no_host",
        "this database cannot have a dleam.app host (its host name is too long)",
      )
  }
}

// reserved-slugs:begin ── host の予約のアカウント名。正は app/worker/src/reserved.json で、これはその写し(Erlang は JSON を build で読まない)。試し app/worker/test/unit.test.mjs が JSON と同じかを照らす
const reserved_slugs = [
  "www", "api", "admin", "mail", "app", "apps", "console", "dashboard", "static",
  "assets", "cdn", "status", "support", "help", "docs", "blog", "security",
  "abuse", "postmaster", "webmaster", "hostmaster", "ftp", "smtp", "imap", "pop",
  "ns", "dns", "mx", "login", "signin", "auth", "account", "accounts", "billing",
  "pay", "payment", "payments", "dleam", "yumemi", "yumemism", "cloudflare",
  "google", "microsoft", "apple", "amazon", "paypal", "stripe", "github",
  "facebook", "meta", "instagram", "twitter", "line", "rakuten", "docomo",
  "mufg", "smbc", "mizuho", "stg",
]

// reserved-slugs:end

fn label_of(db: String) -> String {
  string.replace(db, "_", "-")
}

/// 置き場の後始末(取引の後。落ちても台帳は戻さない)。Which = undefined(DB の全部)| {app, App}(App の全部)| {App, [Sha]}(名指した object だけ)
fn store_forget(db: String, which: Dynamic) -> Nil {
  let empty = case elem(which, 1) {
    Ok(x) -> x == dyn([])
    Error(_) -> False
  }
  case empty {
    True -> Nil
    False ->
      case deploy_configured() {
        False ->
          log_notice(
            "dleam screen: the screen store is not configured; ~ts was not cleaned",
            [dyn(db)],
          )
          |> fn(_) { Nil }
        True ->
          case is_ok_atom(deploy_delete(db, which)) {
            True -> Nil
            False ->
              log_notice(
                "dleam screen: the screen store could not be cleaned for ~ts (infra/screen-r2-sweep.sh picks it up)",
                [dyn(db)],
              )
              |> fn(_) { Nil }
          }
      }
  }
}

/// App の URL = 見る人の宛先(dleam_idp_path:viewer_audience/3)と同じ host `<org>-<App>` の頭 `/`(1 App = 1 画面。H2 の host、H7 で前段も揃えた)。
/// label・後ろ付け・domain の規則は 1 か所(stgapp 便)
pub fn screen_url(db: String, name: String) -> String {
  let org = case string.split_once(db, "_") {
    Ok(#(_, o)) -> o
    Error(_) -> ""
  }
  let r = idp_viewer_audience3(db, name, org <> "-" <> name)
  case tag_of(r) {
    "ok" -> {
      let aud: String = coerce(elem1(r))
      aud <> "/"
    }
    _ ->
      fail(
        400,
        "no_host",
        "this database cannot have a dleam.app host (its host name is too long)",
      )
  }
}

/// 戻しの画面:書き替えてよい人か → 台帳の版 → 置き場の HTML。-> 画面(html・sha256 が埋まる)
fn source_of(db: String, req: Req, principal: String) -> Screen {
  case req.src {
    Body(html, sha) -> Screen(req.name, html, sha, option.None)
    from -> {
      let name = req.name
      rewrite_allowed(db, name, principal)
      let versions = ledger_ok(db_versions_of(db, name))
      let v = case from {
        Previous -> {
          let live =
            list.filter(versions, fn(x) { aget(x, "withdrawn") == dyn(False) })
          let cur =
            list.filter(live, fn(x) { aget(x, "superseded_at") == null() })
          let found =
            list.filter(live, fn(x) {
              case cur {
                [] -> True
                [c, ..] -> {
                  let xv: Int = aget(x, "version")
                  let cv: Int = aget(c, "version")
                  xv < cv
                }
              }
            })
          case found {
            [p, ..] -> p
            [] ->
              fail(
                404,
                "no_such_version",
                "there is no earlier version of " <> name,
              )
          }
        }
        Version(n) ->
          case
            list.filter(versions, fn(x) {
              let xv: Int = aget(x, "version")
              xv == n
            })
          {
            [x] -> x
            [] -> fail(404, "no_such_version", "no such version of " <> name)
            _ -> panic as "case_clause: more than one row for a version"
          }
        Body(_, _) -> panic as "unreachable"
      }
      let from_v: Int = aget(v, "version")
      let sha: String = aget(v, "bundle_sha256")
      ensure(
        deploy_configured(),
        503,
        "store_unavailable",
        "the screen store is not configured",
      )
      case deploy_get(db, name, sha) {
        Ok(html) -> Screen(name, html, sha, Some(from_v))
        Error(e) ->
          case tag_of(e) == "not_found" {
            True ->
              fail(
                404,
                "no_such_version",
                "the source of that version is no longer stored",
              )
            False ->
              fail(
                503,
                "store_unavailable",
                "the screen store could not be read; nothing was registered",
              )
          }
      }
    }
  }
}

/// {error, _} → 503。他はそのまま
fn ledger(d: Dynamic) -> Dynamic {
  case is_err(d) {
    True -> ledger_unreadable()
    False -> d
  }
}

/// {ok, V} の V。{error, _} → 503
fn ledger_ok(r: Result(a, b)) -> a {
  case r {
    Ok(v) -> v
    Error(_) -> ledger_unreadable()
  }
}

/// 書き替えてよいか(取引の外の前確かめ。取引の中の may_rewrite と同じ線)。H1b:ledger.app_access で manage の主体だけ(console の写し)。
/// 所有者(ledger.apps.owner)・持ち主の鍵というだけでは置けない(所有者の力は console が manage の行に計算して写す。鍵の道の主体は key:<role> で引く)。
/// IdP の道は、これに足して画面の role に結ばれていること(authenticate の dleam_idp_path:authorize)
fn rewrite_allowed(db: String, app: String, principal: String) -> Nil {
  let _ = app_exists(db, app)
  case authority_of(ledger(db_access(db, app, principal))) {
    AuthManage -> Nil
    _ ->
      fail(
        403,
        "not_allowed",
        "you may not rewrite the app " <> app <> " (you do not manage it)",
      )
  }
}

fn authority_of(d: Dynamic) -> Authority {
  case tag_of(d) {
    "manage" -> AuthManage
    "use" -> AuthUse
    _ -> AuthNone
  }
}

/// 台帳に無い App は 404 no_such_app(H1a)
fn app_exists(db: String, app: String) -> Dynamic {
  case look(ledger(db_app_row(db, app))) {
    Absent -> no_such_app()
    Found(row) -> row
    Failed2(_) -> no_such_app()
  }
}

fn no_such_app() -> a {
  fail(
    404,
    "no_such_app",
    "no such app (an app is made by Dleam with app_put before anything is put on it)",
  )
}

/// 段 4。変わったか・Jev を飛ばすか・当社が外した中身か
fn plan(db: String, role: String, s: Screen, principal: String) -> Plan {
  let w = db_company_withdrawn(db, s.sha256)
  case w == dyn(False) {
    True -> Nil
    False ->
      case w == dyn(True) {
        True ->
          fail(
            403,
            "withdrawn_content",
            "the content of "
              <> s.name
              <> " was withdrawn by Dleam and cannot be published again",
          )
        False -> ledger_unreadable()
      }
  }
  // 書き替えてよい人でなければ、変わらない画面でも 403(置けない人に「変わらない」を返さない)
  rewrite_allowed(db, s.name, principal)
  let versions = ledger_ok(db_versions_of(db, s.name))
  let current =
    list.filter(versions, fn(x) {
      aget(x, "withdrawn") == dyn(False) && aget(x, "superseded_at") == null()
    })
  let unchanged = case current {
    [x, ..] -> {
      let xsha: String = aget(x, "bundle_sha256")
      let xrole: String = aget(x, "role")
      case xsha == s.sha256 && xrole == role {
        True -> {
          let cv: Int = aget(x, "version")
          Some(cv)
        }
        False -> option.None
      }
    }
    [] -> option.None
  }
  case unchanged {
    Some(cv) ->
      Plan(s.name, s.sha256, s.html, s.from_version, False, Skipped, Some(cv))
    option.None -> {
      let seen =
        list.any(versions, fn(x) {
          let xsha: String = aget(x, "bundle_sha256")
          xsha == s.sha256
        })
      Plan(
        s.name,
        s.sha256,
        s.html,
        s.from_version,
        True,
        case seen {
          True -> Skipped
          False -> Passed
        },
        option.None,
      )
    }
  }
}

fn jev_gate(
  db: String,
  plans: List(Plan),
  principal: String,
  client: String,
) -> Nil {
  case plans {
    [] -> Nil
    _ -> {
      ensure(
        deploy_configured(),
        503,
        "jev_unavailable",
        "Jev is not configured; nothing was registered",
      )
      let r =
        deploy_jev(db, list.map(plans, fn(p) { #(p.name, p.sha256, p.html) }))
      case tag_of(r) {
        "ok" -> {
          let verdicts: List(Dynamic) = coerce(elem1(r))
          // 切った答え(truncated: true)は pass でも通さない(r2、柏木のゲート 2 P1-1。置く側の Worker は片に分けて全部を見る)
          let cut =
            list.filter_map(verdicts, fn(v) {
              case aget_or(v, "truncated", dyn(Undefined)) == dyn(True) {
                True -> Ok(aget_or(v, "name", dyn(Undefined)))
                False -> Error(Nil)
              }
            })
          let _ = case cut {
            [] -> Nil
            _ -> too_large_for_review(cut)
          }
          let blocked =
            list.filter(verdicts, fn(v) {
              aget_or(v, "verdict", dyn(Undefined)) == dyn("block")
            })
          case blocked {
            [] -> Nil
            _ -> {
              list.each(blocked, fn(b) {
                let bn: String = aget(b, "name")
                let cats: Dynamic = aget(b, "categories")
                let assert [p, ..] = list.filter(plans, fn(p) { p.name == bn })
                // audit に sha256 と条だけ(HTML は書かない)
                let _ =
                  db_audit_only(db, bn, principal, client, #(
                    "jev_reject",
                    obj([#("sha256", dyn(p.sha256)), #("categories", cats)]),
                  ))
                Nil
              })
              throw_http(
                400,
                obj([
                  #("ok", dyn(False)),
                  #("error", dyn("jev_rejected")),
                  #(
                    "message",
                    dyn(
                      "Jev (the security screen) refused a screen; nothing was registered",
                    ),
                  ),
                  #(
                    "screens",
                    dyn(
                      list.map(blocked, fn(b) {
                        obj([
                          #("name", aget(b, "name")),
                          #("categories", aget(b, "categories")),
                          #("truncated", aget(b, "truncated")),
                        ])
                      }),
                    ),
                  ),
                ]),
              )
            }
          }
        }
        _ -> {
          let e = elem1(r)
          case tag_of(e) == "too_large" {
            True -> too_large_for_review(coerce(elem1(e)))
            False ->
              fail(
                503,
                "jev_unavailable",
                "Jev (the security screen) could not be reached; nothing was registered",
              )
          }
        }
      }
    }
  }
}

fn too_large_for_review(names: List(Dynamic)) -> a {
  throw_http(
    400,
    obj([
      #("ok", dyn(False)),
      #("error", dyn("too_large_for_review")),
      #(
        "message",
        dyn(
          "a screen is too large for Jev (the security screen) to review in full; split the screen, "
          <> "or move its images to an outside store. Nothing was registered",
        ),
      ),
      #("screens", dyn(list.filter(names, is_binary))),
    ]),
  )
}

fn store(db: String, p: Plan) -> Nil {
  ensure(
    deploy_configured(),
    503,
    "store_unavailable",
    "the screen store is not configured",
  )
  case is_ok_atom(deploy_put(db, p.name, p.sha256, p.html)) {
    True -> Nil
    False ->
      fail(
        503,
        "store_unavailable",
        "the screen store could not be written; nothing was registered",
      )
  }
}

fn screen_out(
  name: String,
  items: List(Item),
  checked: List(Dynamic),
) -> Dynamic {
  let assert Ok(item) = list.find(items, fn(i) { i.name == name })
  obj([
    #("app", dyn(name)),
    #(
      "statements",
      dyn(
        list.map(item.statements, fn(s) {
          obj([
            #("id", aget(s, "id")),
            #("fingerprint", aget(s, "fingerprint")),
            #("args", aget(s, "nparams")),
          ])
        }),
      ),
    ),
    #("touches", touches_of(name, checked)),
    #("warnings", warnings_of(name, checked)),
  ])
}

fn screen_result(
  db: String,
  p: Plan,
  done: List(#(String, Int)),
  items: List(Item),
  checked: List(Dynamic),
) -> Dynamic {
  let version = case p.changed {
    True -> {
      let assert [#(_, v), ..] = list.filter(done, fn(nv) { nv.0 == p.name })
      v
    }
    False -> {
      let assert Some(v) = p.version
      v
    }
  }
  let l = db_level(db, p.name)
  let level = case is_binary(l) {
    True -> l
    False -> dyn("designated")
  }
  let out =
    merge(
      screen_out(p.name, items, checked),
      obj([
        #("version", dyn(version)),
        #("changed", dyn(p.changed)),
        #("jev", dyn(p.jev)),
        #("url", dyn(screen_url(db, p.name))),
        #("level", level),
        #("bytes", dyn(byte_size(p.html))),
      ]),
    )
  case p.from_version {
    Some(fv) -> aput(out, "from_version", dyn(fv))
    option.None -> out
  }
}

fn checked_for(name: String, checked: List(Dynamic)) -> List(Dynamic) {
  list.filter(checked, fn(s) {
    is_map(s) && maps_get_or("name", s, dyn(Undefined)) == dyn(name)
  })
}

fn warnings_of(name: String, checked: List(Dynamic)) -> Dynamic {
  case checked_for(name, checked) {
    [s, ..] -> {
      let w = maps_get_or("warnings", s, dyn([]))
      case is_list(w) {
        True -> w
        False -> dyn([])
      }
    }
    [] -> dyn([])
  }
}

fn touches_of(name: String, checked: List(Dynamic)) -> Dynamic {
  case checked_for(name, checked) {
    [s, ..] -> maps_get_or("touches", s, dyn([]))
    [] -> dyn([])
  }
}

fn conn_err(e: Dynamic) -> ConnErr {
  case tag_of(e) {
    "front" -> ConnFront(coerce(elem1(e)))
    "postgres" -> ConnPostgres
    "busy" -> ConnBusy
    "unavailable" -> ConnUnavailable(coerce(elem1(e)))
    _ -> ConnOther
  }
}

/// with_conn の答えが ok か、ok でなければ 401・503 で断る。Busy・Unavail は、その枝を持つ呼び手だけ true
fn check_conn(r: Dynamic, with_busy: Bool, with_unavailable: Bool) -> Nil {
  case is_ok_atom(r) {
    True -> Nil
    False ->
      case conn_err(elem1(r)) {
        ConnFront(message) -> fail(401, "bad_key", message)
        ConnPostgres -> fail(401, "bad_key", "the key was refused by Postgres")
        ConnBusy if with_busy -> fail(503, "busy", "the database is busy; retry")
        ConnUnavailable(why) if with_unavailable -> fail(503, "unavailable", why)
        _ -> fail(503, "unavailable", "the database could not be reached")
      }
  }
}

/// 確かめる。-> #(Db, Role, Principal, IsOwnerKey, Password, KeyPut, TokenClient)。鍵の道は預かる(KeyPut = true。ただし預けない role は預からない ──
/// deposit_kept)、IdP の道は預かった鍵で流す
fn authenticate(
  auth: Auth,
  json: Dynamic,
) -> #(String, String, String, Bool, String, Bool, Dynamic) {
  case auth {
    Key(db, key_role, password) -> {
      valid_db(db)
      let _ = case maps_get_or("db", json, dyn(db)) == dyn(db) {
        True -> Nil
        False ->
          fail(
            400,
            "db_mismatch",
            "`db` does not match the database of the connection string",
          )
      }
      // 鍵の道の画面の role は、既定では鍵の role。`role` が別の role を指す時は、**持ち主の鍵でだけ**その role(発行した role)の画面を作れる
      // (設計 v4「持ち主の鍵で発行した role の画面を作る」。柏木 front のゲート 2 P1-12)。発行した role の鍵で別の role を頼めば 400 role_mismatch
      let asked = jget(json, "role")
      let target = case asked == dyn(Undefined) || asked == dyn(key_role) {
        True -> key_role
        False ->
          case is_binary(asked) {
            True -> {
              let rn = role_name(db, coerce(asked))
              case rn {
                Ok(full) if full == key_role -> key_role
                Ok(full) if key_role == db -> full
                _ ->
                  fail(
                    400,
                    "role_mismatch",
                    "with a connection string the screen's role is the key's role; `role` names another role "
                      <> "(send that role's key, or the owner's key to build a screen for an issued role)",
                  )
              }
            }
            False -> fail(400, "bad_role", "`role` must be a string")
          }
      }
      let class = idp_role_class(db, key_role)
      let _ = case class {
        LedgerError -> ledger_unreadable()
        _ -> Nil
      }
      let _ = case class {
        Denied ->
          fail(
            403,
            "role_not_allowed",
            "this role cannot be a screen's role: use the owner role or a role issued for this database",
          )
        _ -> Nil
      }
      check_conn(
        with_conn(db, key_role, password, fn(_) { ok_atom() }),
        True,
        True,
      )
      case target == key_role {
        True -> #(
          db,
          key_role,
          "key:" <> key_role,
          key_role == db,
          password,
          True,
          dyn(""),
        )
        False -> {
          // 持ち主の鍵が確かめられた。その発行した role の画面を、前段が預かったその role の鍵で作る(持ち主の鍵は預け直さない。
          // 置く人は持ち主の鍵 = key:<持ち主>)。預かった鍵が無ければ 409 no_stored_key(その role の鍵を回して預け直す)
          case idp_role_class(db, target) {
            Issued -> Nil
            LedgerError -> ledger_unreadable()
            _ ->
              fail(
                403,
                "role_not_allowed",
                "the owner's key can build a screen only for a role issued for this database",
              )
          }
          let target_password = case idp_credentials(db, target) {
            Ok(p) -> p
            Error(#(s, c, m)) -> fail(s, c, m)
          }
          #(
            db,
            target,
            "key:" <> key_role,
            True,
            target_password,
            False,
            dyn(""),
          )
        }
      }
    }
    Idp(token) -> {
      let d = jget(json, "db")
      let db = case is_binary(d) {
        True -> coerce(d)
        False -> fail(400, "db_required", "`db` is required")
      }
      valid_db(db)
      // IdP の口の部品(dleam_idp_path。21 の SQL の口も使い回す):token → 主体 → 発行した role(持ち主の role・DDL の口の role は断る)→
      // 結び → 預かった鍵
      case idp_authorize(token, db, maps_get_or("role", json, dyn(Undefined))) {
        Ok(a) -> {
          let sub: String = aget(a, "sub")
          let role: String = aget(a, "role")
          let password: String = aget(a, "password")
          let claims: Dynamic = aget(a, "claims")
          #(
            db,
            role,
            "sub:" <> sub,
            False,
            password,
            False,
            maps_get_or("client_id", claims, dyn("")),
          )
        }
        Error(#(status, code, message)) -> fail(status, code, message)
      }
    }
    Company(_, _) -> panic as "function_clause: authenticate"
  }
}

fn role_name(db: String, role: String) -> Result(String, Nil) {
  let r = idp_role_name(db, role)
  case tag_of(r) == "ok" && !is_atom(r) {
    True -> Ok(coerce(elem1(r)))
    False -> Error(Nil)
  }
}

fn valid_db(db: String) -> Nil {
  case re_match(db, "^[a-z][a-z0-9_]{0,40}$") {
    True -> Nil
    False -> fail(400, "bad_db", "the database name is not valid")
  }
}

/// 鍵の道で預かる(置き替える)のは、持ち主の鍵と、もう預かっている発行した role の鍵だけ(H7、H6br2 のゲートの P1-2。鷹野の決め「前段で預けない」)。
/// 預けない role(`dleam role create --no-deposit`・tenant-role.sh の前段の口の無い発行)は台帳 ledger.keys に行が無く、CI がその鍵で置いても預からない
/// ── 預かると、console は預けない role の鍵を回した時に put_next を打たないので、前段の鍵が古いまま残る。画面はその鍵で検査して置く(describe)
fn deposit_kept(db: String, role: String) -> Bool {
  case db == role {
    True -> True
    False -> {
      let k = db_key(db, role)
      case k == dyn(option.None) {
        True -> False
        False ->
          case is_triple(k) {
            True -> True
            False -> ledger_unreadable()
          }
      }
    }
  }
}

fn encrypt_key(
  db: String,
  role: String,
  password: String,
  mode: KeyMode,
) -> Dynamic {
  let r = crypt_encrypt(db, role, password)
  case tag_of(r) == "ok" {
    True -> {
      let assert Ok(kid) = elem(r, 1)
      let assert Ok(nonce) = elem(r, 2)
      let assert Ok(ct) = elem(r, 3)
      dyn(#(role, kid, nonce, ct, mode))
    }
    False -> fail(503, "unavailable", "the key store is not loaded")
  }
}

/// 置く今の鍵が、置いてある次の鍵と同じ物(console に当たった後の置き直し)なら次を捨てる。違えば次はそのまま
/// (当たる前に古い鍵で置き直しても、置いてある次を消さない)
fn key_mode(db: String, role: String, password: String) -> KeyMode {
  let k = db_key_next_fresh(db, role)
  case triple_of(k) {
    Ok(#(kid, nonce, ct)) ->
      case crypt_decrypt(db, role, kid, #(nonce, ct)) {
        Ok(p) if p == password -> ClearNext
        _ -> KeepNext
      }
    Error(_) -> KeepNext
  }
}

fn triple_of(d: Dynamic) -> Result(#(Dynamic, Dynamic, Dynamic), Nil) {
  case is_triple(d) {
    True -> {
      use a <- result.try(elem(d, 0))
      use b <- result.try(elem(d, 1))
      use c <- result.try(elem(d, 2))
      Ok(#(a, b, c))
    }
    False -> Error(Nil)
  }
}

/// プランの替えで止めている database(ledger.suspended。/screen/admin の suspend)は、置く・流すを 403 suspended で断る
fn check_not_suspended(db: String) -> Nil {
  let s = db_suspended(db)
  case s == dyn(False) {
    True -> Nil
    False ->
      case is_map(s) {
        True ->
          fail(
            403,
            "suspended",
            "the screens of this database are suspended (plan change); they come back when the plan is restored",
          )
        False -> ledger_unreadable()
      }
  }
}

// ---------------------------------------------------------------- 今の鍵が古い時の次の鍵(keys 便)

/// 預かった鍵(Cur = 今の鍵)で F(Password) を流し、今の鍵が認証で断られた(28P01・28000 = {front, _, _})時だけ、次の鍵があればそれで繋げるか試す。
/// 通れば次を今へ移し(ledger.keys の 1 取引。key_promote)、F を次の鍵でやり直す。次でも通らない・次が無い時は、今の鍵の結果をそのまま返す
/// (今の扱い。次が置かれていない時の 28P01 は止まる)。F の結果が認証以外の誤り(文の誤り・busy)なら次は試さない。
fn stored(
  db: String,
  role: String,
  cur: String,
  f: fn(String) -> Dynamic,
) -> Dynamic {
  let r = f(cur)
  case is_err(r) && tag_of(elem1(r)) == "front" && is_triple(elem1(r)) {
    True -> try_next(db, role, f, r)
    False -> r
  }
}

fn try_next(
  db: String,
  role: String,
  f: fn(String) -> Dynamic,
  refused: Dynamic,
) -> Dynamic {
  case triple_of(db_key_next_fresh(db, role)) {
    Ok(#(kid, nonce, ct)) ->
      case crypt_decrypt(db, role, kid, #(nonce, ct)) {
        Ok(next) ->
          case is_ok_atom(with_conn(db, role, next, fn(_) { ok_atom() })) {
            True -> {
              let pr = db_key_promote(db, role, ct, "front")
              let _ = case tag_of(pr) == "ok" {
                True -> Nil
                False -> {
                  let _ =
                    log_notice(
                      "dleam screen: the next key of ~ts/~ts passed but could not be moved to current (~p)",
                      [dyn(db), dyn(role), elem1(pr)],
                    )
                  Nil
                }
              }
              // 古い password で開いた温かい接続を捨てる(新しい鍵の接続から始める)
              let _ = pool_forget_role(db, role)
              f(next)
            }
            False -> refused
          }
        Error(_) -> refused
      }
    Error(_) -> refused
  }
}

/// App の画面(1 App = 1 画面)。-> Req(名・大きさを縛る)。
/// 本文:{"db"?, "app", "html" | "from_version", "readonly"?, "tables"?, "role"?, "dry_run"?}。`readonly`・`tables` は検査へ渡す(run_check)。
/// `from_version`(戻し)は `html` と排他:整数ならその版、null なら今の版の 1 つ前(外していない版)。
/// H1a より前の `screens`(画面の列)は受けない(400 bad_request)
fn request_screen(json: Dynamic) -> Req {
  let _ = case dict.has_key(sm(json), "screens") {
    True ->
      fail(
        400,
        "bad_request",
        "`screens` is gone: one app has one screen; send `app` and `html` (or `from_version`)",
      )
    False -> Nil
  }
  let a = jget(json, "app")
  let name = case is_binary(a) {
    True -> {
      let s: String = coerce(a)
      ensure(
        re_match(s, app_re),
        400,
        "bad_app",
        "an app name is a-z then a-z or 0-9 (up to 20 characters, no '-')",
      )
      s
    }
    False -> fail(400, "app_required", "`app` is required")
  }
  let html = jget(json, "html")
  let from = dict.get(sm(json), "from_version")
  case is_binary(html), from {
    True, Error(_) -> {
      let h: String = coerce(html)
      Req(name, Body(h, sha256_hex(h)))
    }
    _, _ ->
      case html == dyn(Undefined), from {
        True, Ok(v) ->
          case v == null() {
            True -> Req(name, Previous)
            False ->
              case is_integer(v) && int_of(v) > 0 {
                True -> Req(name, Version(coerce(v)))
                False ->
                  fail(
                    400,
                    "bad_request",
                    "`from_version` must be a positive integer or null",
                  )
              }
          }
        True, Error(_) ->
          fail(400, "bad_request", "`html` or `from_version` is required")
        _, _ ->
          fail(
            400,
            "bad_request",
            "`html` and `from_version` cannot be given together",
          )
      }
  }
}

fn run_check(json: Dynamic, screens: List(Screen)) -> Dynamic {
  let req0 =
    dict.from_list([
      #(
        "screens",
        dyn(
          list.map(screens, fn(s) {
            dict.from_list([#("name", dyn(s.name)), #("html", dyn(s.html))])
          }),
        ),
      ),
    ])
  let req = dict.merge(req0, dict.take(sm(json), ["readonly", "tables"]))
  let r = check_run(iolist_to_binary(json_encode(dyn(req))))
  case tag_of(r) {
    "ok" -> elem1(r)
    _ ->
      case tag_of(elem1(r)) == "busy" {
        True -> fail(503, "busy", "too many screens are being checked; retry")
        False -> {
          let _ =
            log_error("dleam screen: the check could not run: ~p", [elem1(r)])
          fail(503, "check_unavailable", "the check could not run; retry")
        }
      }
  }
}

/// 検査の結果から、登録する物だけを取る。**本文は検査の body のまま**(前段で組み直さない)
fn items_of(screens: List(Screen), checked: List(Dynamic)) -> List(Item) {
  list.map(screens, fn(s) {
    let c = find_checked(s.name, checked)
    let stmts: List(Dynamic) = bget(c, "statements")
    Item(
      s.name,
      s.sha256,
      list.map(stmts, fn(st) {
        obj([
          #("id", bget(st, "id")),
          #("fingerprint", bget(st, "fingerprint")),
          #("body", bget(st, "body")),
          #("nparams", bget(st, "args")),
          #("kind", bget(st, "kind")),
          #("access", bget(st, "access")),
          #("tables", bget(st, "tables")),
          #("marks", bget(st, "marks")),
        ])
      }),
    )
  })
}

fn item_map(i: Item) -> Dynamic {
  obj([
    #("name", dyn(i.name)),
    #("sha256", dyn(i.sha256)),
    #("statements", dyn(i.statements)),
  ])
}

fn find_checked(name: String, checked: List(Dynamic)) -> Dynamic {
  case checked_for(name, checked) {
    [c, ..] -> c
    [] -> fail(500, "internal", "the check result lacks a screen")
  }
}

/// 書き替えてよいか(取引の中、App の行の lock を取った後)。H1b:ledger.app_access で manage の主体だけ(写しの 5 秒を通さず台帳を引く)。
/// 版の無い App・版を外した App にも同じ線
fn may_rewrite(
  c: Dynamic,
  db: String,
  app: String,
  principal: String,
) -> Dynamic {
  let r =
    ledger_must(
      epgsql_equery(
        c,
        "select 1 from ledger.app_access where database = $1 and app = $2 and principal = $3 and perm = 'manage'",
        [db, app, principal],
      ),
    )
  let assert Ok(rows_d) = elem(r, 2)
  let rows: List(Dynamic) = coerce(rows_d)
  case rows {
    [_, ..] -> ok_atom()
    [] -> dyn(Error("you do not manage it"))
  }
}

// ---------------------------------------------------------------- 登録の時の Parse・Describe と権限の引き

/// 画面の role で、各文を Parse・Describe(PG には流さない)し、触れる表の権限を引く。-> [問題の map]
fn describe(
  db: String,
  role: String,
  password: String,
  stmts: List(#(String, Dynamic)),
  stored_key: Bool,
) -> List(Dynamic) {
  let conn = fn(pw: String) -> Dynamic {
    with_conn(db, role, pw, fn(c) {
      dyn(list.map(stmts, fn(sp) { problems(c, role, sp.0, sp.1) }))
    })
  }
  let result = case stored_key {
    True -> stored(db, role, password, conn)
    False -> conn(password)
  }
  case is_list(result) {
    True -> {
      let lists: List(List(Dynamic)) = coerce(result)
      list.flatten(lists)
    }
    False -> {
      let e = elem1(result)
      case conn_err(e) {
        ConnFront(message) -> fail(401, "bad_key", message)
        ConnBusy -> fail(503, "busy", "the database is busy; retry")
        ConnUnavailable(why) -> fail(503, "unavailable", why)
        _ -> fail(503, "unavailable", "the database could not be reached")
      }
    }
  }
}

fn problems(
  conn: Dynamic,
  role: String,
  app: String,
  s: Dynamic,
) -> List(Dynamic) {
  let id: Dynamic = aget(s, "id")
  let body: String = aget(s, "body")
  let kind: String = aget(s, "kind")
  let tables: List(Dynamic) = aget(s, "tables")
  let base = obj([#("app", dyn(app)), #("statement", id)])
  let r = epgsql_parse(conn, dyn([]), body, dyn([]))
  case tag_of(r) {
    "ok" ->
      list.flat_map(tables, fn(t) { table_problems(conn, role, base, kind, t) })
    _ -> {
      let e = elem1(r)
      case tag_of(e) == "error" && result.is_ok(elem(e, 5)) {
        True -> {
          let assert Ok(code) = elem(e, 2)
          let assert Ok(message) = elem(e, 4)
          let _ = epgsql_sync(conn)
          [
            merge(
              base,
              obj([
                #("code", dyn("describe_failed")),
                #("sqlstate", code),
                #("message", message),
              ]),
            ),
          ]
        }
        False -> [
          merge(
            base,
            obj([
              #("code", dyn("describe_failed")),
              #("message", dyn(format("~p", [e]))),
            ]),
          ),
        ]
      }
    }
  }
}

fn table_problems(
  conn: Dynamic,
  role: String,
  base: Dynamic,
  kind: String,
  t: Dynamic,
) -> List(Dynamic) {
  let table: String = bget(t, "table")
  let access: String = bget(t, "access")
  list.flat_map(privilege_need(kind, access), fn(priv) {
    case has_priv(conn, role, table, priv) {
      Has -> []
      NotHas -> [
        merge(
          base,
          obj([
            #("code", dyn("privilege")),
            #("table", dyn(table)),
            #("need", dyn(priv)),
            #(
              "message",
              dyn("the role " <> role <> " lacks " <> priv <> " on " <> table),
            ),
          ]),
        ),
      ]
      PrivError(msg) -> [
        merge(
          base,
          obj([
            #("code", dyn("describe_failed")),
            #("table", dyn(table)),
            #("message", dyn(msg)),
          ]),
        ),
      ]
    }
  })
}

/// 触れる表の読み書きの別から、要る権限の組(全部要る)。write は文の種類で決まる(INSERT・UPDATE・DELETE)。
/// WITH の中で別の表に書く SELECT は kind が select で write の表がある ── その表には INSERT・UPDATE・DELETE のどれか 1 つを引く(any_write)
pub fn privilege_need(kind: String, access: String) -> List(String) {
  case kind, access {
    _, "read" -> ["SELECT"]
    "insert", "write" -> ["INSERT"]
    "update", "read_write" -> ["SELECT", "UPDATE"]
    "delete", "read_write" -> ["SELECT", "DELETE"]
    _, "write" -> ["any_write"]
    _, "read_write" -> ["SELECT", "any_write"]
    _, _ -> ["SELECT"]
  }
}

fn has_priv(conn: Dynamic, role: String, table: String, priv: String) -> Priv {
  case priv {
    "any_write" ->
      case has_priv(conn, role, table, "INSERT") {
        Has -> Has
        _ ->
          case has_priv(conn, role, table, "UPDATE") {
            Has -> Has
            _ -> has_priv(conn, role, table, "DELETE")
          }
      }
    _ -> {
      let sql =
        "select pg_catalog.has_table_privilege($1::name, "
        <> "case when position('.' in $2::text) > 0 "
        <> "then pg_catalog.format('%I.%I', pg_catalog.split_part($2::text, '.', 1), pg_catalog.substr($2::text, position('.' in $2::text) + 1)) "
        <> "else pg_catalog.quote_ident($2::text) end, $3::text)"
      let r = epgsql_equery(conn, sql, [role, table, priv])
      case tag_of(r) {
        "ok" -> {
          let assert Ok(rows_d) = elem(r, 2)
          let rows: List(Dynamic) = coerce(rows_d)
          case rows {
            [row] -> {
              let assert Ok(b) = elem(row, 0)
              case b == dyn(True) {
                True -> Has
                False -> NotHas
              }
            }
            _ -> PrivError("privilege check failed")
          }
        }
        "error" -> {
          let e = elem1(r)
          case tag_of(e) == "error" && result.is_ok(elem(e, 5)) {
            True -> {
              let assert Ok(m) = elem(e, 4)
              let _ = epgsql_sync(conn)
              PrivError(coerce(m))
            }
            False -> PrivError("privilege check failed")
          }
        }
        _ -> PrivError("privilege check failed")
      }
    }
  }
}

// ---------------------------------------------------------------- 流す

/// Raw = 要求の本文そのまま、Sig = `Dleam-Sig` の値(<<>> なら無し)。-> #(Status, Map)
pub fn run(raw: String, sig: String) -> Reply {
  guard(fn() { do_run(raw, sig) })
}

/// 署名を確かめる(用途 Purpose)。通らなければ 401 bad_signature
fn verify_sig(kind: KeyKind, purpose: String, sig: String, raw: String) -> Nil {
  case is_ok_atom(sig_verify(kind, purpose, #(sig, raw))) {
    True -> Nil
    False -> fail(401, "bad_signature", "the signature is not valid")
  }
}

/// 期限(exp)を確かめる。Both = true なら expired と bad_exp を分け、false なら誤りは全部 expired
fn verify_exp(json: Dynamic, both: Bool) -> Nil {
  let r = sig_check_exp(jget(json, "exp"), system_time(Second))
  case is_ok_atom(r) {
    True -> Nil
    False ->
      case both {
        False -> fail(401, "expired", "the request has expired")
        True ->
          case tag_of(elem1(r)) == "expired" {
            True -> fail(401, "expired", "the request has expired")
            False -> fail(401, "bad_exp", "the expiry is not acceptable")
          }
      }
  }
}

fn first_use_or_fail(json: Dynamic, request_id: String) -> Nil {
  ensure(
    sig_first_use(request_id, maps_get("exp", json), system_time(Second)),
    401,
    "replayed",
    "this request id was already used",
  )
}

fn do_run(raw: String, sig: String) -> Reply {
  need_ledger()
  verify_sig(WorkerKeys, "screen-run", sig, raw)
  let json = decode_object(raw)
  verify_exp(json, True)
  let db = field(json, "db", db_re)
  let app = field(json, "app", app_re)
  let sha = field(json, "sha256", "^[0-9a-f]{64}$")
  // 同じ request_id の要求は期限の間に 1 度だけ(署名つきの要求の再送で書く文を繰り返させない)
  let request_id = field(json, "request_id", rid_re)
  first_use_or_fail(json, request_id)
  let visitor0 = visitor(json)
  // (db・App・指紋)で台帳を引く(App を鍵に入れる。別の App の版の文は、この App の名では引けない)。外した版・猶予を過ぎた版の文は無い物として扱う。
  // 台帳に無い App は 404 no_such_app
  let stmt = usable(db, app, db_statements(db, app, sha))
  let visitor = visitor_access(db, app, visitor0)
  let params =
    stage_params(
      maps_get_or("params", json, dyn([])),
      stmt,
      obj([#("visitor", visitor), #("app", dyn(app))]),
    )
  let role: String = aget(stmt, "role")
  check_not_suspended(db)
  // 計量の行(meter.request)に database・role・画面の名・指紋を残す(meter 便。持ち主が重い文を画面の名で引く。
  // 本文の読みは済んでいる。要求の計量を起こしていない呼び(試し)では何もしない)
  let _ = meter_parsed(db, role, "single", 1)
  let _ = meter_screen(app, sha)
  let password = case idp_credentials(db, role) {
    Ok(p) -> p
    Error(#(s, c, m)) -> fail(s, c, m)
  }
  // **読む文**(access = read。readonly の画面の文を含む)は READ ONLY の取引で流す。持ち主の関数の中の書きを PG が止める
  // (検査は文の字面を見るだけで、関数の中までは見ない。柏木 front のゲート 2 P1-13)。書ける文は rw のまま。
  // H1b:読むだけの招き(ro)は無くなった(use は見る・入れる。書けなくしたい App は読む文だけを登録する)
  let access_kind: String = aget(stmt, "access")
  let begin = case access_kind {
    "read" -> Some("START TRANSACTION READ ONLY")
    _ -> option.None
  }
  let body: String = aget(stmt, "body")
  execute(db, role, password, [#(body, params)], begin)
}

// ---------------------------------------------------------------- Worker の読みの口(用途 screen-meta。便 worker)

/// Worker が HTML を返す前・/_dleam/q の前の見せ方の判定と、頭の `/` の一覧に使う。**画面の role も鍵も本文も返さない**。
/// 署名は run と別の鍵の組(worker_meta_keys)で、用途 `screen-meta`(run の署名で読めず、meta の署名で流せない)。
/// 本文:{"op": "app", "db", "app", "exp", "request_id"} | {"op": "list", "db", "exp", "request_id", "host"?, "token"?}
///     | {"op": "viewer", "db", "app", "host", "token"?, "exp", "request_id"}(便 private)。H1a で画面を App に替えた。
///   app    -> {ok, db, app, exists, version, bundle_sha256, level, password_hash}(H1b で invites を外した。誰が見られるかは viewer で前段が答える)
///             (版の無い App は exists = false と level。台帳に無い App は 404 no_such_app)
///   list   -> {ok, db, apps: [{app, version, level, allow?}]}(allow は designated の App だけ。token・host を前段が確かめた答え。H2 で無くなる)
///   viewer -> {ok, db, app, exists, allow, mode?, sub?, reason?}(designated の HTML の前。run の designated と同じ判定)
pub fn meta(raw: String, sig: String) -> Reply {
  guard(fn() { do_meta(raw, sig) })
}

fn do_meta(raw: String, sig: String) -> Reply {
  need_ledger()
  verify_sig(WorkerMetaKeys, "screen-meta", sig, raw)
  let json = decode_object(raw)
  verify_exp(json, True)
  let db = field(json, "db", db_re)
  let request_id = field(json, "request_id", rid_re)
  first_use_or_fail(json, request_id)
  // プランの替えで止めている database は、どの op にも suspended を返す(Worker は当社の「止まっている」頁を返す)
  let s = ledger(db_suspended(db))
  let _ = case is_map(s) {
    True ->
      throw_http(
        200,
        obj([
          #("ok", dyn(True)),
          #("db", dyn(db)),
          #("suspended", dyn(True)),
          #("reason", aget(s, "reason")),
        ]),
      )
    False ->
      case s == dyn(False) {
        True -> Nil
        False -> panic as "case_clause: suspended"
      }
  }
  case op_of(json) {
    "app" -> {
      let app = field(json, "app", app_re)
      let row = app_exists(db, app)
      let level: Dynamic = aget(row, "level")
      let hash: Dynamic = aget(row, "password_hash")
      case look(ledger(db_current_row(db, app))) {
        Absent -> #(
          200,
          obj([
            #("ok", dyn(True)),
            #("db", dyn(db)),
            #("app", dyn(app)),
            #("exists", dyn(False)),
            #("level", level),
          ]),
        )
        Found(cur) ->
          // bundle_sha256:Worker は置き場の `<db>/<app>/<bundle_sha256>.html` を引く(deploy-a 便)
          #(
            200,
            obj([
              #("ok", dyn(True)),
              #("db", dyn(db)),
              #("app", dyn(app)),
              #("exists", dyn(True)),
              #("version", aget(cur, "version")),
              #("bundle_sha256", aget(cur, "bundle_sha256")),
              #("level", level),
              #("password_hash", case hash == dyn(Undefined) {
                True -> null()
                False -> hash
              }),
            ]),
          )
        Failed2(_) -> ledger_unreadable()
      }
    }
    "list" -> {
      let rows: List(#(String, Dynamic, String, Dynamic)) =
        coerce(ledger(db_apps_list(db)))
      // token と host があれば、designated の App に前段が確かめた allow(その主体が見てよいか)を付ける。
      // H7r2(H7 のゲート 2 の P1-4):token は要求の App(`app`。必須)の host `<slug>-<app>` に出た物だけを受け(verify_viewer/4)、
      // allow を付けるのもその App だけ(1 App = 1 host。org の中の別の App の host に出た token で、他の App の allow を引かせない)。
      // token があって `app` が無ければ 400(宛先を縛れない読みは受けない)
      let t = jget(json, "token")
      let h = jget(json, "host")
      let viewer = case
        is_binary(t)
        && is_binary(h)
        && byte_size(coerce(t)) <= 4096
        && byte_size(coerce(h)) <= 63
      {
        True -> {
          let vapp = case jget(json, "app") == dyn(Undefined) {
            True -> fail(400, "bad_request", "`app` is required with `token`")
            False -> field(json, "app", app_re)
          }
          case idp_verify_viewer(coerce(t), db, vapp, coerce(h)) {
            Ok(claims) -> {
              let _viss: Dynamic = bget(claims, "iss")
              let vsub: String = bget(claims, "sub")
              Some(#(vapp, vsub))
            }
            Error(_) -> option.None
          }
        }
        False -> option.None
      }
      let entry = fn(r: #(String, Dynamic, String, Dynamic)) -> Dynamic {
        let #(a, v, l, _role) = r
        let base = obj([#("app", dyn(a)), #("version", v), #("level", dyn(l))])
        case l, viewer {
          "designated", Some(#(va, esub)) if va == a ->
            aput(
              base,
              "allow",
              dyn(case viewer_mode(db, a, esub) {
                ViewOk -> True
                _ -> False
              }),
            )
          "designated", _ -> aput(base, "allow", dyn(False))
          _, _ -> base
        }
      }
      #(
        200,
        obj([
          #("ok", dyn(True)),
          #("db", dyn(db)),
          #("apps", dyn(list.map(rows, entry))),
        ]),
      )
    }
    "viewer" -> {
      // designated の App の HTML を返す前の確かめ(Worker は見る人の token を持ち、前段が確かめて答える。run と同じ判定)。
      // サインインが要る・token が確かめられない → allow false・reason signin_required、見てよくない人 → forbidden
      let app = field(json, "app", app_re)
      let host = field(json, "host", "^[a-z0-9]+(-[a-z0-9]+)*$")
      let t = jget(json, "token")
      let token = case is_binary(t) && byte_size(coerce(t)) <= 4096 {
        True -> t
        False ->
          case t == dyn(Undefined) {
            True -> t
            False -> fail(400, "bad_request", "`token` must be a string")
          }
      }
      let level: String = aget(app_exists(db, app), "level")
      case look(ledger(db_screen_current(db, app))) {
        Absent -> #(
          200,
          obj([
            #("ok", dyn(True)),
            #("db", dyn(db)),
            #("app", dyn(app)),
            #("exists", dyn(False)),
          ]),
        )
        _ ->
          case level {
            "designated" ->
              case private_viewer(db, app, token, dyn(host)) {
                Allowed(sub, _name) -> #(
                  200,
                  obj([
                    #("ok", dyn(True)),
                    #("db", dyn(db)),
                    #("app", dyn(app)),
                    #("exists", dyn(True)),
                    #("allow", dyn(True)),
                    #("mode", dyn("rw")),
                    #("sub", dyn(sub)),
                  ]),
                )
                Deny(503, _, _) -> ledger_unreadable()
                Deny(_, code, _) -> {
                  let reason = case code {
                    "forbidden" -> "forbidden"
                    _ -> "signin_required"
                  }
                  #(
                    200,
                    obj([
                      #("ok", dyn(True)),
                      #("db", dyn(db)),
                      #("app", dyn(app)),
                      #("exists", dyn(True)),
                      #("allow", dyn(False)),
                      #("reason", dyn(reason)),
                    ]),
                  )
                }
              }
            _ -> #(
              200,
              obj([
                #("ok", dyn(True)),
                #("db", dyn(db)),
                #("app", dyn(app)),
                #("exists", dyn(True)),
                #("allow", dyn(True)),
                #("mode", dyn("rw")),
              ]),
            )
          }
      }
    }
    _ -> fail(400, "bad_request", "unknown op")
  }
}

/// 本文の op(文字列でなければ "")
fn op_of(json: Dynamic) -> String {
  let op = jget(json, "op")
  case is_binary(op) {
    True -> coerce(op)
    False -> ""
  }
}

/// 移しの窓の間は、この database の台帳の書きを断る(dleam_screen_db:guard_move)。待てば窓が閉じる
fn fail_moving() -> a {
  fail(
    503,
    "moving",
    "this database is being moved to another cluster; the screen ledger is read-only for it until the move finishes. Retry later",
  )
}

/// 台帳の書きの失敗を 503 にする(moving は理由つき)
fn write_failed(e: Dynamic) -> a {
  case e == dyn(Error(#(atm("forbidden"), atm("moving")))) {
    True -> fail_moving()
    False -> fail(503, "unavailable", "the screen ledger could not be written")
  }
}

fn decode_object(raw: String) -> Dynamic {
  case json_decode_try(raw) {
    Ok(m) ->
      case is_map(m) {
        True -> m
        False -> fail(400, "bad_request", "the body must be a JSON object")
      }
    Error(_) -> fail(400, "bad_request", "the body is not JSON")
  }
}

fn field(json: Dynamic, key: String, pattern: String) -> String {
  let v = jget(json, key)
  case is_binary(v) {
    True ->
      case re_match(coerce(v), pattern) {
        True -> coerce(v)
        False -> fail(400, "bad_request", "`" <> key <> "` is not valid")
      }
    False -> fail(400, "bad_request", "`" <> key <> "` is required")
  }
}

/// 署名の中の訪問者。#{id, name, kind, token, host}。**Worker の言う sub・iss は受けない**(private 便。front のゲート 2 P1-2):
/// private の主体は `visitor.token`(IdP が出した見る人の token)を前段が自分で確かめて取る(visitor_access)。public・password は Worker の id のまま。
fn visitor(json: Dynamic) -> Dynamic {
  let v = maps_get_or("visitor", json, dyn(dict.new()))
  let _ = case is_map(v) {
    True -> Nil
    False -> fail(400, "bad_request", "`visitor` must be an object")
  }
  let str = fn(k: String) -> Dynamic {
    let b = maps_get_or(k, v, dyn(""))
    case is_binary(b) && byte_size(coerce(b)) <= 256 {
      True -> b
      False -> fail(400, "bad_request", "`visitor` has a wrong field")
    }
  }
  let opt = fn(k: String, max: Int) -> Dynamic {
    let b = jget(v, k)
    case b == dyn(Undefined) {
      True -> b
      False ->
        case is_binary(b) && byte_size(coerce(b)) <= max {
          True -> b
          False -> fail(400, "bad_request", "`visitor` has a wrong field")
        }
    }
  }
  let id = str("id")
  let name = str("name")
  let kind = str("kind")
  let token = opt("token", 4096)
  let host = opt("host", 63)
  obj([
    #("id", id),
    #("name", name),
    #("kind", kind),
    #("token", token),
    #("host", host),
  ])
}

fn usable(db: String, app: String, rows: Dynamic) -> Dynamic {
  case is_err(rows) {
    True -> ledger_unreadable()
    False -> {
      let now = system_time(Second)
      let rs: List(Dynamic) = coerce(rows)
      let ok_rows =
        list.filter(rs, fn(r) {
          let s: Dynamic = aget(r, "superseded")
          s == dyn(Undefined)
          || { is_integer(s) && int_of(s) > now - grace_sec }
        })
      case ok_rows {
        [r, ..] -> r
        [] -> {
          let _ = app_exists(db, app)
          fail(
            409,
            "unknown_statement",
            "no such statement is registered for this app",
          )
        }
      }
    }
  }
}

/// 見る人の線(設計 v4「見る人の線」、private 便)。-> 訪問者(通さなければ 401(サインインが要る・token が確かめられない)・403(見てよくない人))。
///   public・password:Worker が cookie を確かめた。画面の role で流す(訪問者は Worker の id)
///   designated(旧 private):`visitor.token`(IdP の見る人の token。typ dleam-app-viewer+jwt)を**前段が自分で確かめ**、主体を token から取る(Worker の言う主体は使わない)。
///           見られるのは、ledger.app_access にその App の行がある主体だけ(use・manage。H1b、console の写し)。use は登録した文で見る・入れる
///           (書けなくしたい App は読む文だけを登録する)ので rw。**DB の role の結び・App の所有者というだけでは見られない**(役員 2026-12-02 の問い 5)。
///           写しは要求のたびに引く(写しの 5 秒の後。置き替えた台では次の要求から効く)。
///           `@visitor` は token の主体(`github:123`)、`@visitor_name` は token の名、`@visitor_kind` は `signed_in`
/// (元の access/4。Gleam は同じ名を 2 つ持てないので改名)
fn visitor_access(db: String, app: String, visitor: Dynamic) -> Dynamic {
  let level = db_level(db, app)
  case is_err(level) {
    True -> ledger_unreadable()
    False ->
      case level == dyn(option.None) {
        True -> no_such_app()
        False ->
          case level == dyn("public") || level == dyn("password") {
            True -> visitor
            False ->
              case level == dyn("designated") {
                True ->
                  case
                    private_viewer(
                      db,
                      app,
                      aget(visitor, "token"),
                      aget(visitor, "host"),
                    )
                  {
                    Allowed(sub, name) ->
                      aput(
                        aput(aput(visitor, "id", dyn(sub)), "name", dyn(name)),
                        "kind",
                        dyn("signed_in"),
                      )
                    Deny(status, code, message) -> fail(status, code, message)
                  }
                False -> panic as "case_clause: level"
              }
          }
      }
  }
}

fn private_viewer(
  db: String,
  app: String,
  token: Dynamic,
  host: Dynamic,
) -> Pv {
  case is_binary(token) && is_binary(host) {
    False ->
      Deny(401, "signin_required", "this app is for designated people: sign in")
    True ->
      case idp_verify_viewer(coerce(token), db, app, coerce(host)) {
        Ok(claims) -> {
          let sub: String = bget(claims, "sub")
          case viewer_mode(db, app, sub) {
            ViewOk -> Allowed(sub, claim_name(claims))
            ViewForbidden -> Deny(403, "forbidden", "you may not view this app")
            ViewError ->
              Deny(503, "unavailable", "the screen ledger could not be read")
          }
        }
        Error(_) ->
          Deny(
            401,
            "bad_token",
            "the visitor's token is not valid: sign in again",
          )
      }
  }
}

fn claim_name(claims: Dynamic) -> String {
  let n = maps_get_or("name", claims, dyn(""))
  case is_binary(n) && byte_size(coerce(n)) <= 256 {
    True -> coerce(n)
    False -> ""
  }
}

/// 台帳の引き(H1b:ledger.app_access だけ。結び・所有者・持ち主は見ない)。-> ok(rw) | forbidden | error
fn viewer_mode(db: String, app: String, sub: String) -> Vm {
  let p = db_access(db, app, "sub:" <> sub)
  case tag_of(p) {
    "use" | "manage" -> ViewOk
    "none" -> ViewForbidden
    _ -> ViewError
  }
}

/// 要求の引数(画面の値)に、印の値を入れる。引数の数は登録の nparams と同じでなければ 400(訪問者は印の値を送れない)。
/// 印の値:visitor = 訪問者の id、visitor_name = 名、visitor_kind = 種類、screen = App の名(印の名は検査の物のまま)。-> [none | {some, Bin}]
pub fn stage_params(
  given: Dynamic,
  stmt: Dynamic,
  ctx: Dynamic,
) -> List(Option(String)) {
  let n: Int = aget(stmt, "nparams")
  let marks: List(Dynamic) = aget(stmt, "marks")
  let visitor: Dynamic = aget(ctx, "visitor")
  let app: String = aget(ctx, "app")
  ensure(is_list(given), 400, "bad_request", "`params` must be a list")
  let given_list: List(Dynamic) = coerce(given)
  ensure(
    list.length(given_list) == n,
    400,
    "bad_params",
    "this statement takes " <> int.to_string(n) <> " parameters",
  )
  let values = list.map(given_list, param)
  let mark_val = fn(name: String) -> String {
    case name {
      "visitor" -> aget(visitor, "id")
      "visitor_name" -> aget(visitor, "name")
      "visitor_kind" -> aget(visitor, "kind")
      "screen" -> app
      _ -> panic as "function_clause: mark_val"
    }
  }
  let extra =
    list.filter_map(marks, fn(m) {
      case is_map(m) {
        False -> Error(Nil)
        True ->
          case dict.get(sm(m), "name"), dict.get(sm(m), "param") {
            Ok(name), Ok(p) -> {
              let pn: Int = coerce(p)
              Ok(#(pn, Some(mark_val(coerce(name)))))
            }
            _, _ -> Error(Nil)
          }
      }
    })
  let sorted = list.sort(extra, fn(a, b) { int.compare(a.0, b.0) })
  // 印の番号は N + 1 から切れ目なく並ぶ(検査の保証)。並びが違えば登録の誤りなので 500
  let in_order =
    list.index_map(sorted, fn(e, i) { e.0 == n + 1 + i })
    |> list.all(fn(b) { b })
  case in_order {
    True -> list.append(values, list.map(sorted, fn(e) { e.1 }))
    False -> fail(500, "internal", "the registered marks are out of order")
  }
}

fn param(p: Dynamic) -> Option(String) {
  case p == null() {
    True -> option.None
    False ->
      case is_binary(p) {
        True -> {
          let b: String = coerce(p)
          case byte_size(b) <= max_param_bytes {
            True -> Some(b)
            False -> fail(400, "bad_params", "a parameter is too large")
          }
        }
        False ->
          case is_integer(p) {
            True -> Some(int.to_string(coerce(p)))
            False ->
              case is_float(p) {
                True -> Some(float_to_binary(p, [Short]))
                False ->
                  case p == dyn(True) {
                    True -> Some("true")
                    False ->
                      case p == dyn(False) {
                        True -> Some("false")
                        False ->
                          fail(
                            400,
                            "bad_params",
                            "a parameter must be a string, a number, a boolean or null",
                          )
                      }
                  }
              }
          }
      }
  }
}

/// 台帳の本文を、画面の role で流す(クエリのプロセスで、締め切りと heap の上限つき。dleam_ws_conf の値)。
fn execute(
  db: String,
  role: String,
  password: String,
  statements: List(#(String, List(Option(String)))),
  begin: Option(String),
) -> Reply {
  let ws_conf: Dynamic = pt_get(conf_key("dleam_ws_conf"))
  let deadline_ms: Int = aget(ws_conf, "deadline_ms")
  let max_heap: Int = aget(ws_conf, "max_heap_bytes")
  // 今の鍵が古ければ(28P01)次の鍵で試し、通れば次を今へ移す(keys 便)。台帳の読み書きもこのクエリの process の中
  let run = fn() {
    stored(db, role, password, fn(pw) {
      exec_execute(db, role, pw, statements, begin)
    })
  }
  case spawn_limited(run, deadline_ms, max_heap) {
    Finished(Ok(results)) -> #(200, render(results))
    Finished(Error(error)) -> render_error(error)
    TimedOut(phase) ->
      case tag_of(phase) == "running" {
        True -> #(
          400,
          obj([
            #("ok", dyn(False)),
            #("error", dyn("statement_timeout")),
            #("code", dyn("57014")),
            #("message", dyn("canceling statement due to request deadline")),
          ]),
        )
        False -> #(
          503,
          obj([
            #("ok", dyn(False)),
            #("error", dyn("unavailable")),
            #("message", dyn("the database did not answer in time")),
          ]),
        )
      }
    HeapExceeded -> #(
      400,
      obj([
        #("ok", dyn(False)),
        #("error", dyn("response_too_large")),
        #("code", dyn("54000")),
        #("message", dyn("the result is too large")),
      ]),
    )
    Crashed(_) -> #(
      503,
      obj([
        #("ok", dyn(False)),
        #("error", dyn("internal")),
        #("message", dyn("the request failed")),
      ]),
    )
  }
}

/// /sql の応答と同じ形(1 文なので results でなく 1 つ)。Worker はそのまま返す
fn render(results: List(StatementResult)) -> Dynamic {
  let assert [StatementResult(columns, rows, tag)] = results
  let #(command, count) = command_tag(tag)
  obj([
    #(
      "fields",
      dyn(
        list.map(columns, fn(c) {
          obj([
            #("name", c.name),
            #("dataTypeID", c.type_id),
            #("tableID", c.table_id),
            #("columnID", c.column_id),
            #("dataTypeSize", c.size),
            #("dataTypeModifier", c.modifier),
            #("format", dyn("text")),
          ])
        }),
      ),
    ),
    #("rows", dyn(list.map(rows, fn(row) { list.map(row, cell) }))),
    #("command", dyn(command)),
    #("rowCount", count),
    #("rowAsArray", dyn(True)),
  ])
}

fn cell(c: Option(String)) -> Dynamic {
  case c {
    option.None -> null()
    Some(b) -> dyn(b)
  }
}

fn command_tag(tag: String) -> #(String, Dynamic) {
  let words = list.filter(string.split(tag, " "), fn(w) { w != "" })
  let command = case words {
    [w, ..] -> w
    [] -> ""
  }
  let count = case words {
    [_, ..] -> {
      let assert Ok(last) = list.last(words)
      case int.parse(last) {
        Ok(i) -> dyn(i)
        Error(_) -> null()
      }
    }
    _ -> null()
  }
  #(command, case list.length(words) > 1 {
    True -> count
    False -> null()
  })
}

fn render_error(e: Dynamic) -> Reply {
  case tag_of(e) {
    "postgres" -> {
      let pg: PgError = coerce(elem1(e))
      #(
        400,
        obj([
          #("ok", dyn(False)),
          #("error", dyn("postgres")),
          #("code", dyn(pg.code)),
          #("message", dyn(pg.message)),
        ]),
      )
    }
    "front" -> {
      let message: String = coerce(elem1(e))
      #(
        503,
        obj([
          #("ok", dyn(False)),
          #("error", dyn("unavailable")),
          #("message", dyn(message)),
        ]),
      )
    }
    "busy" -> #(
      503,
      obj([
        #("ok", dyn(False)),
        #("error", dyn("busy")),
        #("message", dyn("the database is busy; retry")),
      ]),
    )
    "unavailable" -> #(
      503,
      obj([
        #("ok", dyn(False)),
        #("error", dyn("unavailable")),
        #("message", elem1(e)),
      ]),
    )
    "response_too_large" -> #(
      400,
      obj([
        #("ok", dyn(False)),
        #("error", dyn("response_too_large")),
        #("code", dyn("54000")),
        #("message", dyn("the result is too large")),
      ]),
    )
    "wal_limit" -> #(
      400,
      obj([
        #("ok", dyn(False)),
        #("error", dyn("wal_limit")),
        #("code", dyn("54000")),
        #("message", dyn("the statement wrote too much")),
      ]),
    )
    "throttled" -> #(
      503,
      obj([
        #("ok", dyn(False)),
        #("error", dyn("throttled")),
        #("retry_after", elem1(e)),
        #("message", dyn("the database is writing too fast; retry")),
      ]),
    )
    "ddl_unavailable" -> #(
      503,
      obj([
        #("ok", dyn(False)),
        #("error", dyn("unavailable")),
        #("message", dyn("not available")),
      ]),
    )
    _ -> #(
      503,
      obj([
        #("ok", dyn(False)),
        #("error", dyn("unavailable")),
        #("message", dyn("the request failed")),
      ]),
    )
  }
}

// ---------------------------------------------------------------- 外し・鍵・結び

/// 当社の署名(screen-admin)で受ける。App を作る・消す(app_put・app_drop。H1a)・使える人の写し(app_access_replace。H1b)と、外す向き(版を外す・止める・台帳の掃除)。Raw = 本文そのまま
pub fn admin_signed(raw: String, sig: String) -> Reply {
  guard(fn() {
    verify_sig(CompanyKeys, "screen-admin", sig, raw)
    let json = decode_object(raw)
    verify_exp(json, False)
    need_ledger()
    case op_of(json) {
      "withdraw" -> {
        let db = field(json, "db", db_re)
        let app = field(json, "app", app_re)
        let v = maps_get_or("version", json, null())
        let version = case v == null() {
          True -> dyn(All)
          False ->
            case is_integer(v) && int_of(v) > 0 {
              True -> v
              False ->
                fail(
                  400,
                  "bad_request",
                  "`version` must be a positive integer or null",
                )
            }
        }
        let r = db_withdraw(db, app, version, "company")
        case tag_of(r) == "ok" {
          True -> #(
            200,
            obj([
              #("ok", dyn(True)),
              #("db", dyn(db)),
              #("app", dyn(app)),
              #("withdrawn", elem1(r)),
            ]),
          )
          False -> write_failed(r)
        }
      }
      // App を作る・置き直す(H1a。呼ぶのは console)。{op, db, app, org, owner, request_id, exp}。冪等(同じ中身なら changed = false)。
      // 無ければ見せ方 designated で作る。あれば org・所有者を置き直す(label・見せ方・版は替えない)
      "app_put" -> {
        let db = field(json, "db", db_re)
        let app = field(json, "app", app_re)
        let org = field(json, "org", "^[a-z][a-z0-9]{2,19}$")
        let owner = field(json, "owner", principal_re)
        signed_once(json)
        one_db(
          db,
          fn(d) { db_app_put(d, app, org, owner, "company") },
          fn(result) {
            obj([
              #("ok", dyn(True)),
              #("db", dyn(db)),
              #("app", dyn(app)),
              #("org", dyn(org)),
              #("owner", dyn(owner)),
              #("result", dyn(tag_of(result))),
              #("changed", dyn(tag_of(result) != "same")),
            ])
          },
        )
      }
      // App を消す(H1a)。App の行と版・文・使える人(rev の高さは残す。H1b)・券を台帳から消し、置き場の HTML を消す(取引の後。落ちても台帳は戻さない)。
      // 無い App は dropped = false(打ち直しで落ちない)
      "app_drop" -> {
        let db = field(json, "db", db_re)
        let app = field(json, "app", app_re)
        signed_once(json)
        one_db(db, fn(d) { db_app_drop(d, app, "company") }, fn(detail) {
          // 置く側の /delete {db, app}(App の全部。H2 の置く側の口)。消した App が無ければ呼ばない
          let apps: Int = maps_get_or("apps", detail, 0)
          let _ = case apps > 0 {
            True -> store_forget(db, dyn(App(app)))
            False -> Nil
          }
          obj([
            #("ok", dyn(True)),
            #("db", dyn(db)),
            #("app", dyn(app)),
            #("dropped", dyn(apps > 0)),
            #("removed", dyn(dict.drop(sm(detail), ["bundles"]))),
          ])
        })
      }
      // App を使える・管理できる人を丸ごと置き替える(H1b。呼ぶのは console。設計 design.v1 の 4 節「案 A」)。
      // {op, db, app, rev, entries: [{principal, perm: use | manage}], request_id, exp}。差分を送らない(打ち直しても同じになる)。
      // rev は console の数(console 全体で増える数)。今の高さより古い rev は 409 stale_rev(遅れて届いた古い写しで外した人を戻さない)、
      // 同じ rev は中身が同じなら changed false(打ち直し)・違えば 409 rev_conflict。台帳に無い App は 404 no_such_app
      "app_access_replace" -> {
        let db = field(json, "db", db_re)
        let app = field(json, "app", app_re)
        let r = jget(json, "rev")
        let rev: Int = case is_integer(r) {
          True ->
            case int_of(r) > 0 && int_of(r) < 9_223_372_036_854_775_807 {
              True -> coerce(r)
              False ->
                fail(400, "bad_request", "`rev` must be a positive integer")
            }
          False -> fail(400, "bad_request", "`rev` must be a positive integer")
        }
        let entries = access_entries(jget(json, "entries"))
        signed_once(json)
        case
          owned_write(db, monotonic_time(Millisecond) + 8000, Http, fn(d) {
            db_access_replace(d, app, rev, entries, "company")
          })
        {
          Ok(result) -> #(
            200,
            obj([
              #("ok", dyn(True)),
              #("db", dyn(db)),
              #("app", dyn(app)),
              #("rev", dyn(rev)),
              #("entries", dyn(list.length(entries))),
              #("result", dyn(tag_of(result))),
              #("changed", dyn(tag_of(result) == "replaced")),
            ]),
          )
          Error(e) -> {
            let whole = dyn(Error(e))
            let reason = case forbidden_of(whole) {
              Ok(x) -> x
              Error(_) -> dyn(Nil)
            }
            case forbidden_of(whole) {
              Ok(_) ->
                case tag_of(reason) {
                  "no_such_app" -> no_such_app()
                  "stale_rev" ->
                    throw_http(
                      409,
                      obj([
                        #("ok", dyn(False)),
                        #("error", dyn("stale_rev")),
                        #("current_rev", elem1(reason)),
                        #(
                          "message",
                          dyn(
                            "a newer rev of this app's access is already in place; nothing was changed",
                          ),
                        ),
                      ]),
                    )
                  "rev_conflict" ->
                    throw_http(
                      409,
                      obj([
                        #("ok", dyn(False)),
                        #("error", dyn("rev_conflict")),
                        #("current_rev", elem1(reason)),
                        #(
                          "message",
                          dyn(
                            "this rev is already in place with other entries; send a newer rev",
                          ),
                        ),
                      ]),
                    )
                  _ -> write_failed(whole)
                }
              Error(_) ->
                case tag_of(e) == "other_cluster" {
                  True ->
                    fail(
                      409,
                      "other_cluster",
                      "this database belongs to another cluster; send it to the front of its own cluster",
                    )
                  False -> write_failed(whole)
                }
            }
          }
        }
      }
      // プランの替えで画面を止める・戻す(契約 2026-11-20_03 の取り決め 4。呼ぶのは 21 の console)。冪等。画面・文・鍵・見せ方は消さない
      "suspend" -> {
        let _ = case jget(json, "reason") == dyn("plan") {
          True -> Nil
          False -> fail(400, "bad_request", "`reason` must be \"plan\"")
        }
        let dbs = dbs_field(json)
        signed_once(json)
        each_db(dbs, Http, fn(db) { db_suspend(db, "plan", "company") })
      }
      "resume" -> {
        let dbs = dbs_field(json)
        signed_once(json)
        each_db(dbs, Http, fn(db) { db_resume(db, "company") })
      }
      // database の台帳の全部の行を消す(audit は残す。21 の消しの仕事が tenant-drop.sh の後に呼ぶ)。同じ名で作り直した database が何も引き継がない
      // まだその台の PG に database が残っていれば断る(409 database_exists。台帳は消さない)。tenant-drop.sh の後だけ通る
      "drop" -> {
        let dbs = dbs_field(json)
        signed_once(json)
        // 台帳を消した database の画面の HTML と host の行を置き場から消す(落ちても台帳は戻さない。infra/screen-r2-sweep.sh が拾う。deploy-a 便)
        // 消しの柵(経路表の行の `fence.to` が null、console の db_delete が立てる)の下でも待たせずに通す(admit の Kind = drop、便 Td)。
        // 移しの柵の下は今のまま待って 503 moving
        each_db(dbs, Drop, fn(db) {
          let r = db_drop_database(db, "company")
          case tag_of(r) == "ok" {
            True -> {
              store_forget(db, dyn(Undefined))
              r
            }
            False -> r
          }
        })
      }
      _ -> fail(400, "bad_request", "unknown op")
    }
  })
}

/// app_access_replace の entries。-> [{Principal, use | manage}](principal の順、重ならない)。1 App に 5000 行まで(設計の見込みは人 100 × 身元 1.5)
fn access_entries(l: Dynamic) -> List(#(String, Perm)) {
  case is_list(l) && list.length(coerce(l)) <= 5000 {
    True -> {
      let entry = fn(e: Dynamic) -> #(String, Perm) {
        let ok =
          is_map(e)
          && dict.size(sm(e)) == 2
          && dict.has_key(sm(e), "principal")
          && dict.has_key(sm(e), "perm")
          && is_binary(bget(e, "principal"))
        case ok {
          False ->
            fail(400, "bad_request", "each entry must be {principal, perm}")
          True -> {
            let p: String = bget(e, "principal")
            ensure(
              re_match(p, principal_re),
              400,
              "bad_request",
              "an entry's `principal` must be sub:github:…, sub:google:… or key:<role>",
            )
            let pm: Dynamic = bget(e, "perm")
            case pm == dyn("use"), pm == dyn("manage") {
              True, _ -> #(p, Use)
              _, True -> #(p, Manage)
              _, _ ->
                fail(
                  400,
                  "bad_request",
                  "an entry's `perm` must be use or manage",
                )
            }
          }
        }
      }
      let es =
        list.map(coerce(l), entry)
        |> list.sort(fn(a: #(String, Perm), b: #(String, Perm)) {
          string.compare(a.0, b.0)
        })
      let ps = list.map(es, fn(e) { e.0 })
      ensure(
        list.length(list.unique(ps)) == list.length(ps),
        400,
        "bad_request",
        "`entries` has a principal twice",
      )
      es
    }
    False -> fail(400, "bad_request", "`entries` must be a list (up to 5000)")
  }
}

/// `dbs`:database の名の配列(1〜50、重ならない)。経路は dbs の先頭の database で引く(dleam_screen_http)ので、同じクラスタの database だけを入れる
fn dbs_field(json: Dynamic) -> List(String) {
  let l = jget(json, "dbs")
  case is_list(l) && l != dyn([]) && list.length(coerce(l)) <= 50 {
    True -> {
      let dbs: List(Dynamic) = coerce(l)
      list.each(dbs, fn(d) {
        ensure(
          is_binary(d) && re_match(coerce(d), db_re),
          400,
          "bad_request",
          "`dbs` must be a list of database names",
        )
      })
      ensure(
        list.length(list.unique(dbs)) == list.length(dbs),
        400,
        "bad_request",
        "`dbs` has a name twice",
      )
      coerce(l)
    }
    False ->
      fail(400, "bad_request", "`dbs` must be a non-empty list (up to 50)")
  }
}

/// 当社の署名の口(suspend・resume・drop・keys の delete・status・bind の unbind・list)は、同じ request_id を期限(exp)の間に 1 度だけ受ける
/// (`/screen/meta` と同じ。署名つきの要求の再送で、resume の後に前の suspend を打ち直させない)。本文に request_id が無ければ 400。
/// 署名と期限を確かめた後に呼ぶ(正しい署名でない要求は id を使い切らない)
fn signed_once(json: Dynamic) -> Nil {
  let request_id = field(json, "request_id", rid_re)
  first_use_or_fail(json, request_id)
}

/// `dbs` の database を 1 つずつ経路表で引く。この台(クラスタ)が持つ database だけを 1 取引ずつ書き、他のクラスタの database は書かずに
/// `{db, error: "other_cluster"}` で返す(持ち主の前段へ回さない ── 署名の request_id は 1 度きりで、回しは別の台の台帳への書きに署名を持ち出すことになる。
/// 呼び手(21)が database の host ごとに分けて打つ)。書いている間は移しの窓の柵(admit の token)を持つ。
/// 全部書けたら 200 {dbs: [{db, changed}]}。移しの窓の中・台帳が書けない database があれば 503(書けた database の結果も返す。冪等なので打ち直せる)。
/// drop でまだ database が残っていれば 409 database_exists、他のクラスタの database があれば 409 other_cluster(どちらも dbs に全部の database の結果が並ぶ)
pub fn each_db(
  dbs: List(String),
  kind: AdmitKind,
  f: fn(String) -> Dynamic,
) -> Reply {
  let deadline = monotonic_time(Millisecond) + 8000
  let results =
    list.map(dbs, fn(db) { #(db, owned_write(db, deadline, kind, f)) })
  let entries =
    list.map(results, fn(r) {
      case r.1 {
        Ok(v) -> obj([#("db", dyn(r.0)), #("changed", v)])
        Error(why) ->
          obj([#("db", dyn(r.0)), #("error", dyn(entry_error(why)))])
      }
    })
  let errors =
    list.filter_map(results, fn(r) {
      case r.1 {
        Error(why) -> Ok(why)
        Ok(_) -> Error(Nil)
      }
    })
  case errors {
    [] -> #(200, obj([#("ok", dyn(True)), #("dbs", dyn(entries))]))
    _ -> {
      let has = fn(k: String) {
        list.any(errors, fn(why) { entry_error(why) == k })
      }
      let first =
        list.find(
          ["moving", "unavailable", "database_exists", "other_cluster"],
          has,
        )
      case first {
        Ok("moving") -> #(
          503,
          obj([
            #("ok", dyn(False)),
            #("error", dyn("moving")),
            #(
              "message",
              dyn(
                "some of the databases are being moved to another cluster; retry them later",
              ),
            ),
            #("dbs", dyn(entries)),
          ]),
        )
        Ok("unavailable") -> #(
          503,
          obj([
            #("ok", dyn(False)),
            #("error", dyn("unavailable")),
            #(
              "message",
              dyn(
                "the screen ledger could not be written for some of the databases; retry",
              ),
            ),
            #("dbs", dyn(entries)),
          ]),
        )
        Ok("database_exists") -> #(
          409,
          obj([
            #("ok", dyn(False)),
            #("error", dyn("database_exists")),
            #(
              "message",
              dyn(
                "some of the databases still exist in Postgres; drop them first (tenant-drop.sh), then retry",
              ),
            ),
            #("dbs", dyn(entries)),
          ]),
        )
        _ -> #(
          409,
          obj([
            #("ok", dyn(False)),
            #("error", dyn("other_cluster")),
            #(
              "message",
              dyn(
                "some of the databases belong to another cluster; send each one to the front of its own cluster",
              ),
            ),
            #("dbs", dyn(entries)),
          ]),
        )
      }
    }
  }
}

/// 1 つの database の書き(app_put・app_drop)。この台が持つ database だけ、移しの柵を持って書く(each_db と同じ線)。
/// -> #(200, Ok(V)) | 503 moving・unavailable | 409 other_cluster
fn one_db(
  db: String,
  f: fn(String) -> Dynamic,
  ok: fn(Dynamic) -> Dynamic,
) -> Reply {
  case owned_write(db, monotonic_time(Millisecond) + 8000, Http, f) {
    Ok(v) -> #(200, ok(v))
    Error(e) ->
      case tag_of(e) == "other_cluster" {
        True ->
          fail(
            409,
            "other_cluster",
            "this database belongs to another cluster; send it to the front of its own cluster",
          )
        False -> write_failed(dyn(Error(e)))
      }
  }
}

fn owned_write(
  db: String,
  deadline: Int,
  kind: AdmitKind,
  f: fn(String) -> Dynamic,
) -> Result(Dynamic, Dynamic) {
  case route_admit(db, deadline, kind) {
    Owned(token) -> {
      let r = try_after(fn() { f(db) }, fn() { route_leave(token) })
      coerce(r)
    }
    Moved(_, _, _) -> Error(dyn(atm("other_cluster")))
    FenceTimeout(_) -> Error(dyn(#(atm("forbidden"), atm("moving"))))
    RouteStale(_, _) -> Error(dyn(atm("route")))
    RouteUnavailable(_) -> Error(dyn(atm("route")))
  }
}

fn entry_error(why: Dynamic) -> String {
  case why == dyn(atm("other_cluster")) {
    True -> "other_cluster"
    False ->
      case why == dyn(#(atm("forbidden"), atm("moving"))) {
        True -> "moving"
        False ->
          case tag_of(why) == "pg" && elem1(why) == dyn("55006") {
            True -> "database_exists"
            False -> "unavailable"
          }
      }
  }
}

/// 台の上の運用の口(token。tenant-role.sh・tenant-provision.sh の create・rotate・delete が呼ぶ)。Token = 受けた token、Raw = 本文。
/// Internal = 他の台の前段から来た要求(forget・reload_keys だけは token なしで受ける ── 回した台が他の台へ知らせる)
pub fn admin_token(token: Dynamic, raw: String, internal: Bool) -> Reply {
  guard(fn() {
    let json = decode_object(raw)
    let op = op_of(json)
    ensure(
      token_ok(token)
        || { internal && { op == "forget" || op == "reload_keys" } },
      401,
      "bad_token",
      "the admin token is not valid",
    )
    let db = field(json, "db", db_re)
    let told_by = case internal {
      True -> "a peer front"
      False -> "the admin"
    }
    case op {
      "key_put" -> {
        need_ledger()
        let role = admin_role(db, json)
        let pw = jget(json, "password")
        let password = case
          is_binary(pw) && pw != dyn("") && byte_size(coerce(pw)) <= 256
        {
          True -> coerce(pw)
          False -> fail(400, "bad_request", "`password` is required")
        }
        let #(kid, nonce, ct) = encrypt3(db, role, password)
        let r =
          db_key_put(db, role, #(kid, nonce, ct), "admin", dyn(option.None))
        case tag_of(r) == "ok" {
          True -> {
            let _ = forget_everywhere(db, role)
            #(
              200,
              obj([
                #("ok", dyn(True)),
                #("db", dyn(db)),
                #("role", dyn(role)),
                #("kid", kid),
              ]),
            )
          }
          False -> write_failed(r)
        }
      }
      "key_delete" -> {
        need_ledger()
        let role = admin_role(db, json)
        let r = db_key_delete(db, role, "admin")
        case tag_of(r) == "ok" {
          True -> {
            let kb = elem1(r)
            let assert Ok(k) = elem(kb, 0)
            let assert Ok(b) = elem(kb, 1)
            let _ = forget_everywhere(db, role)
            #(200, obj([#("ok", dyn(True)), #("keys", k), #("bindings", b)]))
          }
          False -> write_failed(r)
        }
      }
      "forget" -> {
        // 台の間の知らせ(回した・取り消した role の印とプールを捨てる)。受けた台だけで捨て、さらに回さない
        let role = admin_role(db, json)
        let _ = pool_forget_role(db, role)
        let _ =
          log_notice("dleam screen: forgot ~ts/~ts (told by ~ts)", [
            dyn(db),
            dyn(role),
            dyn(told_by),
          ])
        #(200, obj([#("ok", dyn(True))]))
      }
      "reload_keys" ->
        // 暗号の鍵の file を読み直す(回した台が他の台へ知らせる。読み直すだけで、台帳には触れない)
        case plain_ok(crypt_reload()) {
          Ok(_) -> {
            let assert Ok(kid) = crypt_current_kid()
            let _ =
              log_notice(
                "dleam screen: reloaded the key file (kid ~ts, told by ~ts)",
                [kid, dyn(told_by)],
              )
            #(
              200,
              obj([
                #("ok", dyn(True)),
                #("kid", kid),
                #("kids", dyn(crypt_kids())),
              ]),
            )
          }
          Error(why) -> {
            let _ =
              log_error("dleam screen: reload of the key file failed (~p)", [
                why,
              ])
            fail(
              503,
              "unavailable",
              "the key file could not be read; the old keys stay in use",
            )
          }
        }
      "flush" -> {
        // 台帳の写し(5 秒)を捨てる。台帳を前段の外から直した後(復旧・手で直した行)に、すぐ効かせるため
        let _ = db_invalidate(db)
        #(200, obj([#("ok", dyn(True))]))
      }
      "rekey" -> {
        need_ledger()
        rekey_result()
      }
      _ -> fail(400, "bad_request", "unknown op")
    }
  })
}

/// {ok, Kid, Nonce, Ct} = crypt:encrypt(...)(置けなければ 503)
fn encrypt3(
  db: String,
  role: String,
  password: String,
) -> #(Dynamic, Dynamic, Dynamic) {
  let r = crypt_encrypt(db, role, password)
  case tag_of(r) == "ok" {
    True -> {
      let assert Ok(kid) = elem(r, 1)
      let assert Ok(nonce) = elem(r, 2)
      let assert Ok(ct) = elem(r, 3)
      #(kid, nonce, ct)
    }
    False -> fail(503, "unavailable", "the key store is not loaded")
  }
}

/// 鍵の置き場所を引ける role か(持ち主の role か台帳にある発行した role)。名の形だけ。台帳の突き合わせは呼ぶ側の台本が済ませている
fn admin_role(db: String, json: Dynamic) -> String {
  let r = jget(json, "role")
  case is_binary(r) {
    True -> {
      let rs: String = coerce(r)
      let full = case rs == db {
        True -> Ok(rs)
        False -> role_name(db, rs)
      }
      case full {
        Ok(f) ->
          case reserved_sql_refusal(db, f) {
            "" -> f
            _ -> fail(400, "bad_role", "this role name is reserved")
          }
        Error(_) ->
          fail(
            400,
            "bad_role",
            "`role` must be the owner role or <database>__<label>",
          )
      }
    }
    False -> fail(400, "bad_request", "`role` is required")
  }
}

fn token_ok(token: Dynamic) -> Bool {
  case is_binary(token) {
    False -> False
    True -> {
      let hex_want =
        maps_get_or(atm("admin_token_sha256"), conf(), dyn(Undefined))
      case hex_want == dyn(Undefined) {
        True -> False
        False -> {
          let want = sha256_hex(coerce(token))
          crypto_hash_equals(want, coerce(hex_want))
        }
      }
    }
  }
}

/// 回した・取り消した role の印とプールを、この台と他の台で捨てる(P1-2:回した知らせが 2 台に届く)。
/// 他の台は、設定の nodes の front の URL の /screen/admin へ token つきの forget を投げる。届かなくても落とさない(印は auth_ttl_ms で切れる)
pub fn forget_everywhere(db: String, role: String) -> Dynamic {
  let _ = pool_forget_role(db, role)
  let body =
    iolist_to_binary(
      json_encode(
        obj([
          #("op", dyn("forget")),
          #("db", dyn(db)),
          #("role", dyn(role)),
        ]),
      ),
    )
  list.each(peer_fronts(), fn(nu) {
    let _ =
      spawn(fn() {
        let target = admin_url(nu.1)
        let _ =
          try_catch(fn() {
            forward(target, [#("dleam-forwarded", "1")], body, 3000)
          })
        Nil
      })
    Nil
  })
  ok_atom()
}

/// 設定の nodes の、自分以外の前段(Node, Url)
fn peer_fronts() -> List(#(Dynamic, String)) {
  let nodes: Dynamic = pt_get_or(conf_key("dleam_nodes"), dyn(Undefined))
  let self_ = case is_map(nodes) {
    True -> aget_or(nodes, "self", dyn(Undefined))
    False -> dyn(Undefined)
  }
  let fronts: Dict(Dynamic, String) = case
    is_map(nodes) && dict.has_key(am(nodes), atm("fronts"))
  {
    True -> aget(nodes, "fronts")
    False -> dict.new()
  }
  // `self` が無い設定は、元は S = undefined(どの Node も =/= undefined なので全部が相手)
  dict.to_list(fronts)
  |> list.filter(fn(nu) {
    // Gleam の dict は atom 以外の鍵を型で縛るので、鍵は Dynamic のまま比べる
    nu.0 != self_
  })
}

/// 他の台の前段へ reload_keys を投げ、答えを待つ(鍵の file は両方の台に同じ物が置かれている前提。読み直させるだけ)。
/// -> [{Node, ok | {error, Why}}]。届かない台は、起きる時に file を読むので error で返す(呼ぶ側が見える形にする)
fn reload_peers() -> List(#(Dynamic, Dynamic)) {
  let mine = crypt_kids()
  let body =
    iolist_to_binary(
      json_encode(obj([#("op", dyn("reload_keys")), #("db", dyn("dleam"))])),
    )
  let me = self_pid()
  let refs =
    list.map(peer_fronts(), fn(nu) {
      let #(node, url) = nu
      let ref = make_ref()
      let _ =
        spawn(fn() {
          let r = case
            try_catch(fn() {
              forward(admin_url(url), [#("dleam-forwarded", "1")], body, 3000)
            })
          {
            Ok(Ok(#(200, _, rbody0))) ->
              // 読み直した台の鍵の kid の並びが、こちらと同じであること(deploy が片方にしか置いていない・別の file が置かれた台を見つける)
              case json_decode_try(rbody0) {
                Ok(j) -> kids_check(j, mine)
                Error(_) -> dyn(Error("an unexpected answer"))
              }
            Ok(Ok(#(status, _, rbody))) ->
              dyn(
                Error(
                  format("status ~b ~ts", [
                    dyn(status),
                    dyn(binary_part(rbody, 0, int.min(200, byte_size(rbody)))),
                  ]),
                ),
              )
            Ok(Error(why)) -> dyn(Error(why))
            Error(#(_, reason)) -> dyn(Error(format("~p", [reason])))
          }
          send(me, #(ref, node, r))
          Nil
        })
      #(ref, node)
    })
  list.map(refs, fn(rn) {
    let #(ref, node0) = rn
    await(ref, 5000, #(node0, dyn(Error("timeout"))))
  })
}

fn kids_check(j: Dynamic, mine: List(String)) -> Dynamic {
  let kids = case is_map(j) {
    True -> dict.get(sm(j), "kids")
    False -> Error(Nil)
  }
  case kids {
    Ok(theirs) ->
      case theirs == dyn(mine) {
        True -> ok_atom()
        False ->
          case is_list(theirs) {
            True -> {
              let ts: List(String) = coerce(theirs)
              dyn(
                Error(
                  format("the peer's key file holds other keys (~ts), not ~ts", [
                    dyn(string.join(ts, ",")),
                    dyn(string.join(mine, ",")),
                  ]),
                ),
              )
            }
            False -> dyn(Error("an unexpected answer"))
          }
      }
    Error(_) -> dyn(Error("an unexpected answer"))
  }
}

fn admin_url(url: String) -> String {
  case string.split_once(url, "/sql") {
    Ok(#(base, rest)) ->
      case base == "" && rest == "" {
        True -> url <> "/screen/admin"
        False -> base <> "/screen/admin"
      }
    Error(_) -> url <> "/screen/admin"
  }
}

/// 暗号の鍵を回した後(先頭に新しい行を足して dleam_crypt:reload/0 した後)、全部の行を今の鍵で暗号にし直す
pub fn rekey() -> Reply {
  rekey_result()
}

fn rekey_result() -> Reply {
  // 暗号の鍵の file を読み直す(先頭に新しい行を足した後。古い行を消した後も、この呼びで前段の持つ鍵が減る)
  case plain_ok(crypt_reload()) {
    Ok(_) -> Nil
    Error(why) -> {
      let _ =
        log_error("dleam screen: rekey: the key file cannot be read (~p)", [why])
      fail(
        503,
        "unavailable",
        "the key file could not be read; nothing was rekeyed",
      )
    }
  }
  case crypt_current_kid() {
    Error(_) -> fail(503, "unavailable", "the key store is not loaded")
    Ok(current) -> {
      // 行を新しい鍵で暗号にし直す前に、もう 1 台の前段にも file を読み直させる(昇格した台が新しい kid の行を復号できるように)
      let peers = reload_peers()
      case db_all_keys() {
        Ok(rows) -> {
          let #(done, failed) =
            list.fold(rows, #(0, 0), fn(acc, row) {
              let #(db, role, kid, nonce, ct) = row
              case kid != current {
                False -> acc
                True ->
                  case crypt_decrypt(db, role, kid, #(nonce, ct)) {
                    Ok(plain) -> {
                      let #(k2, n2, c2) = encrypt3(db, role, plain)
                      case
                        tag_of(db_key_replace(db, role, #(k2, n2, c2), kid))
                        == "ok"
                      {
                        True -> #(acc.0 + 1, acc.1)
                        False -> #(acc.0, acc.1 + 1)
                      }
                    }
                    Error(_) -> #(acc.0, acc.1 + 1)
                  }
              }
            })
          // 次の鍵(keys 便)も今の暗号の鍵で暗号にし直す。次が古い鍵のままだと、古い鍵を消した後に次が読めなくなる
          let next_rows = case db_all_next_keys() {
            Ok(r) -> r
            Error(_) -> ledger_unreadable()
          }
          let #(done_n, failed_n) =
            list.fold(next_rows, #(0, 0), fn(acc, row) {
              let #(db, role, kid, nonce, ct) = row
              case kid != current {
                False -> acc
                True ->
                  case crypt_decrypt(db, role, kid, #(nonce, ct)) {
                    Ok(plain) -> {
                      let #(k2, n2, c2) = encrypt3(db, role, plain)
                      case
                        tag_of(db_key_next_replace(
                          db,
                          role,
                          #(k2, n2, c2),
                          kid,
                          ct,
                        ))
                        == "ok"
                      {
                        True -> #(acc.0 + 1, acc.1)
                        False -> #(acc.0, acc.1 + 1)
                      }
                    }
                    Error(_) -> #(acc.0, acc.1 + 1)
                  }
              }
            })
          let down =
            list.filter_map(peers, fn(p) {
              case is_ok_atom(p.1) {
                True -> Error(Nil)
                False -> Ok(p.0)
              }
            })
          list.each(peers, fn(p) {
            case is_err(p.1) {
              True -> {
                let _ =
                  log_warning(
                    "dleam screen: rekey: the peer front ~ts did not reload the key file: ~p",
                    [dyn(node_name(p.0)), elem1(p.1)],
                  )
                Nil
              }
              False -> Nil
            }
          })
          #(
            200,
            obj([
              #("ok", dyn(True)),
              #("rekeyed", dyn(done + done_n)),
              #("kid", current),
              #("total", dyn(list.length(rows) + list.length(next_rows))),
              #("failed", dyn(failed + failed_n)),
              #("peers", dyn(list.length(peers))),
              #("peers_failed", dyn(list.map(down, node_name))),
            ]),
          )
        }
        Error(_) -> ledger_unreadable()
      }
    }
  }
}

fn node_name(n: Dynamic) -> String {
  case is_binary(n) {
    True -> coerce(n)
    False ->
      case is_atom(n) {
        True -> atom.to_string(atom.cast_from_dynamic(n))
        False -> format("~p", [n])
      }
  }
}

/// 結び。Auth = Key(Db, Role, Password)(持ち主の role の鍵。bind・unbind・list)| Company(Raw, Sig)(当社の署名、用途 screen-admin。**外す向きだけ**:unbind・list。
/// bind は持ち主の鍵のまま。21 の authz 便の退会・外し・見回りが呼ぶ。keys 便 A1)。Json = bind | unbind | list
pub fn bind_op(auth: Auth, json: Dynamic, _client: Dynamic) -> Reply {
  case auth {
    Key(db, role, password) ->
      guard(fn() {
        valid_db(db)
        ensure(
          role == db,
          403,
          "owner_key_required",
          "bindings are written with the owner's key",
        )
        need_ledger()
        check_conn(
          with_conn(db, role, password, fn(_) { ok_atom() }),
          False,
          False,
        )
        bind_do(db, "key:" <> role, json, True)
      })
    Company(raw, sig) ->
      guard(fn() {
        verify_sig(CompanyKeys, "screen-admin", sig, raw)
        verify_exp(json, True)
        need_ledger()
        let db = field(json, "db", db_re)
        case op_of(json) {
          "unbind" | "list" -> {
            signed_once(json)
            bind_do(db, "company", json, False)
          }
          "bind" ->
            fail(
              403,
              "owner_key_required",
              "bindings are written with the owner's key",
            )
          _ -> fail(400, "bad_request", "unknown op")
        }
      })
    Idp(_) -> panic as "function_clause: bind_op"
  }
}

/// IssuedOnly:持ち主の鍵の道は発行した role だけ結べる・外せる。当社の署名の unbind は、台帳から外れた role の結びも外せる(外す向きだけ)
fn bind_do(
  db: String,
  actor: String,
  json: Dynamic,
  issued_only: Bool,
) -> Reply {
  let op = op_of(json)
  case op {
    "list" -> {
      let r = db_bindings(db)
      case tag_of(r) == "ok" {
        True -> #(200, obj([#("ok", dyn(True)), #("bindings", elem1(r))]))
        False -> ledger_unreadable()
      }
    }
    "bind" | "unbind" -> {
      let lbl = jget(json, "role")
      let label = case is_binary(lbl) {
        True -> coerce(lbl)
        False -> fail(400, "bad_request", "`role` is required")
      }
      let full = case role_name(db, label) {
        Ok(f) -> f
        Error(_) ->
          fail(400, "bad_role", "`role` must be a label or <database>__<label>")
      }
      let iss = field(json, "iss", "^https://[A-Za-z0-9.:/_-]{1,200}$")
      let sub = field(json, "sub", "^(github|google):[A-Za-z0-9_-]{1,64}$")
      // 結べるのは発行した role だけ(持ち主の role・DDL の口の role は結べない)
      ensure(
        !issued_only || idp_role_class(db, full) == Issued,
        403,
        "role_not_allowed",
        "only a role issued for this database can be bound",
      )
      case op {
        "bind" -> {
          let r = ok_or_503(db_bind(db, full, iss, sub, actor))
          let assert True = r == dyn(Ok(ok_atom()))
          #(
            200,
            obj([
              #("ok", dyn(True)),
              #("db", dyn(db)),
              #("role", dyn(full)),
              #("sub", dyn(sub)),
            ]),
          )
        }
        _ -> {
          let r = ok_or_503(db_unbind(db, full, #(iss, sub), actor))
          #(
            200,
            obj([
              #("ok", dyn(True)),
              #("db", dyn(db)),
              #("role", dyn(full)),
              #("sub", dyn(sub)),
              #("removed", elem1(r)),
            ]),
          )
        }
      }
    }
    _ -> fail(400, "bad_request", "unknown op")
  }
}

fn ok_or_503(r: Dynamic) -> Dynamic {
  case tag_of(r) == "ok" && !is_atom(r) {
    True -> r
    False -> write_failed(r)
  }
}

// ---------------------------------------------------------------- Dleam Access(`POST /screen/access`。private 便)

/// 見せ方の上げ下げと、App の今の見せ方・使える人を読む。MCP と console(21)が叩く。
/// Auth = Idp(Token)(IdP の token。dleam-front+jwt、宛先はテナント)| Key(Db, Role, Password)(持ち主の鍵。Role = Db)| Company(Raw, Sig)(当社の署名、用途 screen-access)。
/// 本文:{"op": "get" | "set_level", "db"(鍵の道は省ける)、"app", "level"?}。成功は 200 {ok: true, ...}、誤りは {ok: false, error, message}。
/// 認可(H1b。契約 2026-12-02_01、設計 design.v1 の 3・4 節):ledger.app_access で manage の主体(IdP の主体は sub:…、持ち主の鍵は key:<database>)と当社の署名だけ。
/// use の主体・所有者(ledger.apps.owner)というだけ・DB の role に結ばれているだけでは 403 not_allowed。
/// 台帳に無い App は、認可(403)の後に 404 no_such_app(認可の無い人に App があるかを教えない)。版の無い App にも見せ方を置ける。
/// 招き・変更権・所有者の移し・アカウントの持ち主の口(invite・uninvite・grant_editor・revoke_editor・set_owner・transfer_owner・account_owner_*)は
/// H1b で無くした(400 removed_op)。誰が使えるかは console が計算して /screen/admin の app_access_replace で写す。
pub fn access(auth: Auth, json: Dynamic) -> Reply {
  guard(fn() { do_access(auth, json) })
}

fn do_access(auth: Auth, json: Dynamic) -> Reply {
  need_ledger()
  let #(db, principal, scope) = access_auth(auth, json)
  access_op(op_of(json), db, principal, scope, json)
}

/// -> #(Db, Principal, account | person)
fn access_auth(auth: Auth, json: Dynamic) -> #(String, String, Scope) {
  case auth {
    Key(db, role, password) -> {
      valid_db(db)
      let _ = case maps_get_or("db", json, dyn(db)) == dyn(db) {
        True -> Nil
        False ->
          fail(
            400,
            "db_mismatch",
            "`db` does not match the database of the connection string",
          )
      }
      ensure(
        role == db,
        403,
        "owner_key_required",
        "Dleam Access with a key needs the owner's key",
      )
      check_conn(
        with_conn(db, role, password, fn(_) { ok_atom() }),
        True,
        False,
      )
      #(db, "key:" <> role, Account)
    }
    Company(raw, sig) -> {
      verify_sig(CompanyKeys, "screen-access", sig, raw)
      verify_exp(json, True)
      #(field(json, "db", db_re), "company", Account)
    }
    Idp(token) -> {
      let db = field(json, "db", db_re)
      case idp_verify(token, db) {
        Ok(claims) -> {
          let sub: String = bget(claims, "sub")
          #(db, "sub:" <> sub, Person)
        }
        Error(_) -> fail(401, "bad_token", "the token is not valid")
      }
    }
  }
}

fn access_op(
  op: String,
  db: String,
  principal: String,
  _scope: Scope,
  json: Dynamic,
) -> Reply {
  case op {
    "get" | "set_level" -> {
      let app = field(json, "app", app_re)
      ensure(
        authority(db, app, principal) == AuthManage,
        403,
        "not_allowed",
        "you may not change who can see this app (you do not manage it)",
      )
      let _ = app_exists(db, app)
      screen_op(op, db, app, principal, json)
    }
    "invite"
    | "uninvite"
    | "grant_editor"
    | "revoke_editor"
    | "set_owner"
    | "transfer_owner"
    | "account_owner_add"
    | "account_owner_remove"
    | "account_owner_list" ->
      fail(
        400,
        "removed_op",
        "this operation was removed: who can use an app is computed by Dleam and written with app_access_replace",
      )
    _ -> fail(400, "bad_request", "unknown op")
  }
}

/// App の認可(H1b)。-> manage | use | none。当社の署名は manage。他は ledger.app_access の行だけ(所有者・持ち主の鍵・結びは見ない)
fn authority(db: String, app: String, principal: String) -> Authority {
  case principal {
    "company" -> AuthManage
    _ -> authority_of(ledger(db_access(db, app, principal)))
  }
}

fn need_manage(db: String, app: String, principal: String) -> Nil {
  ensure(
    authority(db, app, principal) == AuthManage,
    403,
    "not_allowed",
    "you do not manage this app",
  )
}

fn write_ok(r: Dynamic) -> Nil {
  case tag_of(r) == "ok" {
    True -> Nil
    False -> write_failed(r)
  }
}

fn bool_field(json: Dynamic, key: String, default: Bool) -> Bool {
  let v = maps_get_or(key, json, dyn(default))
  case is_boolean(v) {
    True -> coerce(v)
    False -> fail(400, "bad_request", "`" <> key <> "` must be a boolean")
  }
}

fn screen_op(
  op: String,
  db: String,
  app: String,
  principal: String,
  json: Dynamic,
) -> Reply {
  case op {
    "get" -> {
      let row = app_exists(db, app)
      let owner: Dynamic = aget(row, "owner")
      let level: Dynamic = aget(row, "level")
      let hash: Dynamic = aget(row, "password_hash")
      let version = case look(ledger(db_current_row(db, app))) {
        Found(cur) -> aget(cur, "version")
        _ -> null()
      }
      let access = elem1(dyn(ledger_ok_dyn(db_access_of(db, app))))
      #(
        200,
        obj([
          #("ok", dyn(True)),
          #("db", dyn(db)),
          #("app", dyn(app)),
          #("version", version),
          #("owner", owner),
          #("level", level),
          #("password_set", dyn(hash != dyn(Undefined))),
          #("access", access),
          #("you", dyn("manage")),
        ]),
      )
    }
    _ -> {
      let lv = jget(json, "level")
      let level = case
        lv == dyn("designated") || lv == dyn("public") || lv == dyn("password")
      {
        True -> coerce(lv)
        False ->
          fail(
            400,
            "bad_request",
            "`level` must be designated, public or password",
          )
      }
      let r = db_set_level(db, app, level, principal)
      case r == dyn(Ok(1)) {
        True -> Nil
        False ->
          case r == dyn(Ok(0)) {
            True -> no_such_app()
            False -> write_failed(r)
          }
      }
      case level {
        "password" -> {
          // 合言葉は MCP・CLI・log に通さない。券(1 回だけ・10 分)を返し、manage の人が Worker の頁(/_dleam/set-password)で打つ
          let ticket = b64u_encode(strong_rand_bytes(32))
          write_ok(db_ticket_issue(db, app, sha256_hex(ticket), principal))
          #(
            200,
            obj([
              #("ok", dyn(True)),
              #("db", dyn(db)),
              #("app", dyn(app)),
              #("level", dyn(level)),
              #("ticket", dyn(ticket)),
              #("ticket_expires_in", dyn(600)),
              #("ticket_path", dyn("/_dleam/set-password?ticket=" <> ticket)),
            ]),
          )
        }
        _ -> #(
          200,
          obj([
            #("ok", dyn(True)),
            #("db", dyn(db)),
            #("app", dyn(app)),
            #("level", dyn(level)),
          ]),
        )
      }
    }
  }
}

/// {ok, X} の包み({error, _} → 503)。X は elem1 で取る
fn ledger_ok_dyn(d: Dynamic) -> Dynamic {
  case tag_of(d) == "ok" {
    True -> d
    False -> ledger_unreadable()
  }
}

// ---------------------------------------------------------------- password の券(`POST /screen/password`。Worker の署名、用途 screen-password)

/// Worker の頁(/_dleam/set-password)が、持ち主の打った合言葉の PBKDF2 の hash と券を送る。合言葉は前段にも来ない(Worker が hash にする)。
/// 本文:{"db", "app", "ticket"(43 字)、"password_hash"(pbkdf2-sha256$100000$…)、"exp", "request_id"}。券は 1 回だけ・10 分・その App の物
/// (H1a:Worker は自分の host の App を名指す。別の App の券は使えない)。台帳に無い App は 404 no_such_app。
/// 使い済み・期限切れ・別の database・別の App・App の見せ方がもう password でない場合は、どれも 403 ticket_invalid。
pub fn password(raw: String, sig: String) -> Reply {
  guard(fn() { do_password(raw, sig) })
}

fn do_password(raw: String, sig: String) -> Reply {
  need_ledger()
  verify_sig(WorkerKeys, "screen-password", sig, raw)
  let json = decode_object(raw)
  verify_exp(json, True)
  let db = field(json, "db", db_re)
  let request_id = field(json, "request_id", rid_re)
  first_use_or_fail(json, request_id)
  let app = field(json, "app", app_re)
  let ticket = field(json, "ticket", "^[A-Za-z0-9_-]{43}$")
  // 回数は 100000 だけ(Worker が弱い hash を置けない)。塩 16〜64 字、鍵 32 byte
  let pw_hash =
    field(
      json,
      "password_hash",
      "^pbkdf2-sha256\\$100000\\$[A-Za-z0-9_-]{16,64}\\$[A-Za-z0-9_-]{43}$",
    )
  let _ = app_exists(db, app)
  let r = db_ticket_redeem(db, app, sha256_hex(ticket), pw_hash, "ticket")
  case tag_of(r) {
    "ok" -> #(
      200,
      obj([#("ok", dyn(True)), #("db", dyn(db)), #("app", dyn(app))]),
    )
    _ -> {
      let reason = case forbidden_of(r) {
        Ok(x) -> tag_of(x)
        Error(_) -> ""
      }
      case reason == "ticket" {
        True ->
          fail(
            403,
            "ticket_invalid",
            "the ticket is not valid (used, expired or not for this app)",
          )
        False -> write_failed(r)
      }
    }
  }
}

// ---------------------------------------------------------------- 鍵の預かり(`POST /screen/keys`。keys 便)

/// 持ち主の鍵と、手元の MCP の tool・面の Worker が、role の password を暗号にして前段に預ける口(21 の console は password を持たず、verifier だけを台に当てる)。
/// 順は「次の鍵を先に置く(put_next)→ console に verifier → 台に当たる」。前段は今の鍵と次の鍵を並べて持ち、流す時に今の鍵が 28P01 なら次の鍵で試し、
/// 通れば次を今へ移す(stored/4)。次が置かれていない時の 28P01 は今まで通り(止まる)。
/// Auth = Key(Db, Role, Password)(持ち主の role の鍵。Neon-Connection-String)| Company(Raw, Sig)(当社の署名、用途 screen-keys)。
/// 本文:{"op": "put_next" | "delete" | "status", "db"?, "role"?, "password"?(put_next)}。応答に password は出さない。
///   put_next  持ち主の鍵の SCRAM で確かめる。role は持ち主の role(省けば)か台帳 ledger.roles にある発行した role(label か <database>__<label>)。
///             次の password を暗号にして置く。**今の鍵の行が無い role(新しく発行した role)は、次ではなく今として置く**(state = current)。
///             持ち主が自分の鍵そのものを置く時(認証に使った password と同じ)は、SCRAM で確かめたので今として置く(次を捨てる)。
///   delete    その role の預かり(今と次)を消す。持ち主の鍵か当社の署名。結びは消さない。
///   status    今と次があるか(値は返さない)。`role` を省けば database の全部の role。持ち主の鍵か当社の署名。
pub fn keys(auth: Auth, json: Dynamic) -> Reply {
  guard(fn() { do_keys(auth, json) })
}

fn do_keys(auth: Auth, json: Dynamic) -> Reply {
  need_ledger()
  let #(db, actor, owner, caller) = keys_auth(auth, json)
  keys_op(op_of(json), db, actor, owner, caller, json)
}

/// -> #(Db, Actor, owner?, CallerPassword | None)
fn keys_auth(
  auth: Auth,
  json: Dynamic,
) -> #(String, String, Bool, Option(String)) {
  case auth {
    Key(db, role, password) -> {
      valid_db(db)
      let _ = case maps_get_or("db", json, dyn(db)) == dyn(db) {
        True -> Nil
        False ->
          fail(
            400,
            "db_mismatch",
            "`db` does not match the database of the connection string",
          )
      }
      ensure(
        role == db,
        403,
        "owner_key_required",
        "/screen/keys needs the owner's key (or the company's signature for delete and status)",
      )
      check_conn(
        with_conn(db, role, password, fn(_) { ok_atom() }),
        True,
        False,
      )
      #(db, "key:" <> role, True, Some(password))
    }
    Company(raw, sig) -> {
      verify_sig(CompanyKeys, "screen-keys", sig, raw)
      verify_exp(json, True)
      let db = field(json, "db", db_re)
      // 当社の署名で書ける・読めるのは delete・status だけ(put_next は keys_op が 403)。この 2 つは request_id を 1 度きりにする
      let _ = case op_of(json) == "delete" || op_of(json) == "status" {
        True -> signed_once(json)
        False -> Nil
      }
      #(db, "company", False, option.None)
    }
    Idp(_) -> panic as "function_clause: keys_auth"
  }
}

fn keys_op(
  op: String,
  db: String,
  actor: String,
  owner: Bool,
  caller: Option(String),
  json: Dynamic,
) -> Reply {
  case op {
    "put_next" -> {
      ensure(owner, 403, "owner_key_required", "put_next needs the owner's key")
      let r = jget(json, "role")
      let target = case r == dyn(Undefined) || r == dyn(db) {
        True -> db
        False ->
          case is_binary(r) {
            True ->
              case role_name(db, coerce(r)) {
                Ok(full) -> full
                Error(_) ->
                  fail(
                    400,
                    "bad_role",
                    "`role` must be the owner role, a label or <database>__<label>",
                  )
              }
            False -> fail(400, "bad_role", "`role` must be a string")
          }
      }
      // 持ち主の role か、台帳 ledger.roles にある発行した role だけ(DDL の口の role・出口の role・予約名・台帳に無い名は断る)
      case idp_role_class(db, target) {
        Owner | Issued -> Nil
        LedgerError -> ledger_unreadable()
        Denied ->
          fail(
            403,
            "role_not_allowed",
            "put_next takes the owner role or a role issued for this database (in the ledger)",
          )
      }
      let pw = jget(json, "password")
      let password = case
        is_binary(pw) && pw != dyn("") && byte_size(coerce(pw)) <= 256
      {
        True -> coerce(pw)
        False ->
          fail(400, "bad_request", "`password` is required (1 to 256 bytes)")
      }
      let #(kid, nonce, ct) = encrypt3(db, target, password)
      // 持ち主が今の自分の鍵そのものを置く(console に当たった後の置き直し)時は、SCRAM で確かめた物なので今として置く。次を置かない
      let proven = target == db && caller == Some(password)
      let written = case proven {
        True -> {
          let w =
            db_key_put(db, target, #(kid, nonce, ct), actor, dyn(option.None))
          case tag_of(w) == "ok" {
            True -> dyn(#(atm("ok"), atm("current")))
            False -> w
          }
        }
        False -> db_key_next_put(db, target, #(kid, nonce, ct), actor)
      }
      case tag_of(written) == "ok" {
        True -> {
          let state = tag_of(elem1(written))
          let _ = case state == "current" {
            True -> forget_everywhere(db, target)
            False -> ok_atom()
          }
          #(
            200,
            obj([
              #("ok", dyn(True)),
              #("db", dyn(db)),
              #("role", dyn(target)),
              #("state", dyn(state)),
            ]),
          )
        }
        False -> write_failed(written)
      }
    }
    "delete" -> {
      let target = admin_role(db, json)
      let r = db_key_row_delete(db, target, actor)
      case tag_of(r) == "ok" {
        True -> {
          let _ = forget_everywhere(db, target)
          #(
            200,
            obj([
              #("ok", dyn(True)),
              #("db", dyn(db)),
              #("role", dyn(target)),
              #("deleted", elem1(r)),
            ]),
          )
        }
        False -> write_failed(r)
      }
    }
    "status" -> {
      let which = case jget(json, "role") == dyn(Undefined) {
        True -> dyn(All)
        False -> dyn(admin_role(db, json))
      }
      let r = db_keys_status(db, which)
      case tag_of(r) == "ok" {
        True -> #(
          200,
          obj([
            #("ok", dyn(True)),
            #("db", dyn(db)),
            #("keys", elem1(r)),
          ]),
        )
        False -> ledger_unreadable()
      }
    }
    _ -> fail(400, "bad_request", "unknown op")
  }
}

// ---------------------------------------------------------------- App を読む・版を消す(`POST /screen/manage`。deploy-a 便、H1a で App に)

/// 認証は /screen/access と同じ 3 つの道(IdP の token・持ち主の鍵・当社の署名 screen-access)。加えて発行した role の鍵は読むだけ(主体 key:<role> に app_access の行がある App。H1b)。
/// 権限(H1b。ledger.app_access、console の写し):list・versions は、その App に行がある主体(use・manage)と当社の署名。
/// source・delete は manage の主体と当社の署名だけ(発行した role の鍵は読むだけ ── source・delete は 403)。鍵の道の主体は key:<role> で引く。
/// DB の role に結ばれている・所有者というだけでは出さない(`you` は use か manage)。
/// H1a:名の替え(rename)は無い(App の label は替えない)。delete は App の版を全部外すだけで、App の行は残る(App を消すのは当社の app_drop)
pub fn manage(auth: Auth, json: Dynamic) -> Reply {
  guard(fn() { do_manage(auth, json) })
}

fn do_manage(auth: Auth, json: Dynamic) -> Reply {
  need_ledger()
  let #(db, principal, scope) = manage_auth(auth, json)
  manage_op(op_of(json), db, principal, scope, json)
}

/// -> #(Db, Principal, account | {role, Role} | {person, Iss, Sub})
fn manage_auth(auth: Auth, json: Dynamic) -> #(String, String, Scope) {
  case auth {
    Key(db, role, password) if role != db -> {
      valid_db(db)
      let _ = case maps_get_or("db", json, dyn(db)) == dyn(db) {
        True -> Nil
        False ->
          fail(
            400,
            "db_mismatch",
            "`db` does not match the database of the connection string",
          )
      }
      case idp_role_class(db, role) {
        Issued -> Nil
        LedgerError -> ledger_unreadable()
        _ ->
          fail(
            403,
            "role_not_allowed",
            "use the owner's key or a role issued for this database",
          )
      }
      check_conn(
        with_conn(db, role, password, fn(_) { ok_atom() }),
        True,
        False,
      )
      #(db, "key:" <> role, RoleScope(role))
    }
    Idp(token) -> {
      let db = field(json, "db", db_re)
      case idp_verify(token, db) {
        Ok(claims) -> {
          let iss: String = bget(claims, "iss")
          let sub: String = bget(claims, "sub")
          #(db, "sub:" <> sub, PersonScope(iss, sub))
        }
        Error(_) -> fail(401, "bad_token", "the token is not valid")
      }
    }
    _ -> access_auth(auth, json)
  }
}

fn manage_op(
  op: String,
  db: String,
  principal: String,
  _scope: Scope,
  json: Dynamic,
) -> Reply {
  case op {
    "list" -> {
      let rows = ledger_ok(db_manage_rows(db))
      let seen = visible_fun(db, principal)
      #(
        200,
        obj([
          #("ok", dyn(True)),
          #("db", dyn(db)),
          #(
            "apps",
            dyn(
              list.filter_map(rows, fn(r) {
                let app: String = aget(r, "app")
                case seen(app) {
                  AuthNone -> Error(Nil)
                  you -> {
                    let with_you = aput(r, "you", authority_atom(you))
                    Ok(
                      dyn(
                        dict.map_values(am(with_you), fn(_, v) {
                          case v == dyn(Undefined) {
                            True -> null()
                            False -> v
                          }
                        }),
                      ),
                    )
                  }
                }
              }),
            ),
          ),
        ]),
      )
    }
    "versions" -> {
      let app = field(json, "app", app_re)
      // 403 を 404 より先に(権限の無い人に App があるかを教えない。r2、柏木のゲート 2 P1-5)。無い App は所有者・role の無い行として見る
      let exists = case look(ledger(db_app_row(db, app))) {
        Absent -> False
        Found(_) -> {
          let _ = ledger(db_current_row(db, app))
          True
        }
        Failed2(_) -> ledger_unreadable()
      }
      ensure(
        visible_fun(db, principal)(app) != AuthNone,
        403,
        "not_allowed",
        "you may not read this app",
      )
      let _ = case exists {
        False -> no_such_app()
        True -> Nil
      }
      let versions = ledger_ok(db_versions_of(db, app))
      let cur = case look(ledger(db_current_row(db, app))) {
        Found(c) -> aget(c, "version")
        _ -> null()
      }
      #(
        200,
        obj([
          #("ok", dyn(True)),
          #("db", dyn(db)),
          #("app", dyn(app)),
          #(
            "versions",
            dyn(
              list.map(versions, fn(v) {
                let kept =
                  dict.take(am(v), [
                    atm("version"),
                    atm("role"),
                    atm("put_by"),
                    atm("created_at"),
                    atm("superseded_at"),
                    atm("withdrawn"),
                    atm("bundle_sha256"),
                  ])
                aput(dyn(kept), "current", dyn(aget(v, "version") == cur))
              }),
            ),
          ),
        ]),
      )
    }
    "source" -> {
      let app = field(json, "app", app_re)
      need_manage(db, app, principal)
      let _ = app_exists(db, app)
      let live = live_row(db, app)
      let cur_v: Int = aget(live, "version")
      let cur_sha: String = aget(live, "bundle_sha256")
      let vv = maps_get_or("version", json, null())
      let #(version, sha) = case vv == null() {
        True -> #(cur_v, cur_sha)
        False ->
          case is_integer(vv) && int_of(vv) > 0 {
            True -> {
              let n: Int = coerce(vv)
              let vr = ledger(db_version_row(db, app, n))
              case vr == dyn(option.None) {
                True -> fail(404, "no_such_version", "no such version")
                False ->
                  case aget(vr, "withdrawn_by") == dyn("company") {
                    True ->
                      fail(
                        403,
                        "withdrawn_content",
                        "this version was withdrawn by Dleam",
                      )
                    False -> #(n, aget(vr, "bundle_sha256"))
                  }
              }
            }
            False ->
              fail(400, "bad_request", "`version` must be a positive integer")
          }
      }
      ensure(
        deploy_configured(),
        503,
        "store_unavailable",
        "the screen store is not configured",
      )
      case deploy_get(db, app, sha) {
        Ok(html) -> #(
          200,
          obj([
            #("ok", dyn(True)),
            #("db", dyn(db)),
            #("app", dyn(app)),
            #("version", dyn(version)),
            #("bundle_sha256", dyn(sha)),
            #("html", dyn(html)),
            #("bytes", dyn(byte_size(html))),
          ]),
        )
        Error(e) ->
          case tag_of(e) == "not_found" {
            True ->
              fail(
                404,
                "no_such_version",
                "the source of that version is no longer stored",
              )
            False ->
              fail(
                503,
                "store_unavailable",
                "the screen store could not be read",
              )
          }
      }
    }
    "delete" -> {
      let app = field(json, "app", app_re)
      need_manage(db, app, principal)
      let _ = app_exists(db, app)
      let _ = live_row(db, app)
      let r = db_delete_versions(db, app, principal)
      case tag_of(r) == "ok" {
        True -> {
          // 台帳の取引の後に置き場から消す(外した版の sha256 だけ。落ちても台帳は戻さない)
          let nv = elem1(r)
          let assert Ok(n) = elem(nv, 0)
          let assert Ok(gone) = elem(nv, 1)
          store_forget_screen(db, app, coerce(gone))
          #(
            200,
            obj([
              #("ok", dyn(True)),
              #("db", dyn(db)),
              #("app", dyn(app)),
              #("withdrawn", n),
            ]),
          )
        }
        False ->
          case forbidden_of(r) {
            Ok(x) ->
              case tag_of(x) {
                "no_such_screen" ->
                  fail(
                    404,
                    "no_such_version",
                    "the app has no version to delete",
                  )
                "no_such_app" -> no_such_app()
                _ -> write_failed(r)
              }
            Error(_) -> write_failed(r)
          }
      }
    }
    _ -> fail(400, "bad_request", "unknown op")
  }
}

fn authority_atom(a: Authority) -> Dynamic {
  case a {
    AuthManage -> dyn(Manage)
    AuthUse -> dyn(Use)
    AuthNone -> dyn(option.None)
  }
}

/// 版の消しの後:外した版の sha256 のうち、今その App の外していない版が指していない物だけを消す
/// (取引の後に同じ App へ通った register の版の object を消さない。r2、柏木のゲート 2 P1-3)
fn store_forget_screen(db: String, app: String, shas: List(String)) -> Nil {
  let live = case db_versions_of(db, app) {
    Ok(vs) ->
      list.filter_map(vs, fn(v) {
        case aget(v, "withdrawn") == dyn(False) {
          True -> {
            let s: String = aget(v, "bundle_sha256")
            Ok(s)
          }
          False -> Error(Nil)
        }
      })
    // 読めなければ何も消さない(掃きが拾う)
    Error(_) -> shas
  }
  store_forget(
    db,
    dyn(#(app, list.filter(shas, fn(s) { !list.contains(live, s) }))),
  )
}

// H4(H1b のゲートの P1-6):発行した role の鍵 `key:<role>` も、置くのと同じく `ledger.app_access` の manage の行があれば source・delete を通す
// (前は person_or_account で 403。判定は need_manage の 1 本)

fn live_row(db: String, app: String) -> Dynamic {
  case look(ledger(db_current_row(db, app))) {
    Absent -> fail(404, "no_such_version", "the app has no current version")
    Found(r) -> aput(r, "app", dyn(app))
    Failed2(_) -> ledger_unreadable()
  }
}

/// list・versions に出してよいか(H1b)。-> fn(App) -> manage | use | none。当社の署名は全部 manage、他は ledger.app_access の行
fn visible_fun(db: String, principal: String) -> fn(String) -> Authority {
  case principal {
    "company" -> fn(_) { AuthManage }
    _ -> {
      let map = ledger_ok(db_principal_apps(db, principal))
      fn(a) {
        case dict.get(map, a) {
          Ok(v) -> authority_of(v)
          Error(_) -> AuthNone
        }
      }
    }
  }
}

// ---------------------------------------------------------------- 定数

const grace_sec = 86_400

const max_param_bytes = 1_048_576

/// App の名(label。H1a)。host の `<org>-<app>` を最初のハイフンで切るので、ハイフンを含まない
const app_re = "^[a-z][a-z0-9]{0,19}$"

const db_re = "^[a-z][a-z0-9_]{0,40}$"

const rid_re = "^[A-Za-z0-9_-]{8,64}$"

const principal_re =
  "^(sub:(github|google):[A-Za-z0-9_-]{1,64}|key:[a-z][a-z0-9_]{0,60})$"
