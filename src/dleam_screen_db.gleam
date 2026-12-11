//// App と画面の台帳(dleam_ledger の ledger.apps・screens・statements・keys・bindings・app_access・audit)の読みと書き(契約 2026-11-20_03 front 便、
//// H1a で鍵を (database, app) へ。1 App = 1 画面、見せ方は ledger.apps.level)。
////
//// 読み:引いた行を ETS(dleam_screen_cache)に 5 秒だけ写す。**書き(登録・外し・鍵の置き替え・結び)はどれも、書いた後にその database の写しを捨てる**
//// (書く台と引く台は同じ ── 要求は書ける primary の台へ回るので。結びを外した次の要求は台帳から引き直す)。5 秒は、primary が替わる窓で
//// 古い台が引き続ける長さの上限。
//// 書き:1 取引(BEGIN〜COMMIT。同期の受け手に届いてから通す)。App ごとに App の行の lock(FOR UPDATE)で版の採番を直列にする。
//// 値は全部 $n で渡す(SQL に値を組み込まない)。
////
//// Erlang の項(atom キーの map・none・{error, _})を他の module と渡し合うので、返す型は Dynamic。
//// 行は epgsql の tuple(列の並びは SQL の select の並び)。

import gleam/dynamic.{type Dynamic}
import gleam/int
import gleam/list
import gleam/order
import gleam/string

const ttl_ms = 5000

/// 写しの鍵の Rest。コンストラクタは {tag, ...} の形で、Erlang の元の鍵と同じ項になる
type CKey {
  Stmt(String, String)
  App(String)
  Head(String)
  KeyK(String)
  Bound(String, String, String)
  BoundRoles(String, String)
  Current(String)
  AppsList
  Access(String, String)
  Suspended
  CurrentRow(String)
}

// ---------------------------------------------------------------- 薄い橋

@external(erlang, "dleam_screen_db_ffi", "identity")
fn cast(x: a) -> b

@external(erlang, "erlang", "binary_to_atom")
fn atom(name: String) -> Dynamic

@external(erlang, "erlang", "atom_to_binary")
fn atom_to_binary(a: Dynamic) -> String

@external(erlang, "erlang", "binary_to_atom")
fn binary_to_atom(b: String) -> Dynamic

@external(erlang, "erlang", "throw")
fn throw_(term: a) -> b

@external(erlang, "erlang", "is_map")
fn is_map(x: Dynamic) -> Bool

@external(erlang, "erlang", "monotonic_time")
fn monotonic_time(unit: Dynamic) -> Int

@external(erlang, "erlang", "iolist_to_binary")
fn iolist_to_binary(x: Dynamic) -> String

@external(erlang, "json", "encode")
fn json_encode(x: Dynamic) -> Dynamic

@external(erlang, "json", "decode")
fn json_decode(x: String) -> Dynamic

@external(erlang, "maps", "from_list")
fn maps_from_list(l: List(#(Dynamic, Dynamic))) -> Dynamic

@external(erlang, "maps", "get")
fn maps_get(k: Dynamic, m: Dynamic) -> Dynamic

@external(erlang, "maps", "get")
fn maps_get_default(k: String, m: Dynamic, default: Int) -> Int

@external(erlang, "maps", "without")
fn maps_without(ks: List(String), m: Dynamic) -> Dynamic

@external(erlang, "binary", "split")
fn binary_split(s: String, pattern: String) -> List(String)

@external(erlang, "dleam_screen_db_ffi", "tab_exists")
fn tab_exists() -> Bool

@external(erlang, "dleam_screen_db_ffi", "tab_new")
fn tab_new() -> Nil

@external(erlang, "dleam_screen_db_ffi", "tab_lookup")
fn tab_lookup(key: #(String, CKey)) -> List(#(Dynamic, Dynamic, Int))

@external(erlang, "dleam_screen_db_ffi", "tab_insert")
fn tab_insert(row: #(#(String, CKey), Dynamic, Int)) -> Nil

@external(erlang, "dleam_screen_db_ffi", "tab_size")
fn tab_size() -> Int

@external(erlang, "dleam_screen_db_ffi", "tab_clear")
fn tab_clear() -> Nil

@external(erlang, "dleam_screen_db_ffi", "tab_forget")
fn tab_forget(db: String) -> Nil

@external(erlang, "dleam_screen_db_ffi", "q")
fn q(sql: String, params: List(Dynamic)) -> Result(List(r), Dynamic)

@external(erlang, "dleam_ledger", "tx")
fn tx(f: fn(Dynamic) -> a) -> Result(a, Dynamic)

@external(erlang, "dleam_screen_db_ffi", "rows")
fn rows(c: Dynamic, sql: String, params: List(Dynamic)) -> List(r)

@external(erlang, "dleam_screen_db_ffi", "count")
fn count(c: Dynamic, sql: String, params: List(Dynamic)) -> Int

@external(erlang, "dleam_screen_db_ffi", "returning")
fn returning(c: Dynamic, sql: String, params: List(Dynamic)) -> #(Int, List(r))

@external(erlang, "dleam_screen_db_ffi", "exec")
fn exec(c: Dynamic, sql: String, params: List(Dynamic)) -> Nil

// ---------------------------------------------------------------- 小さな道具

@external(erlang, "dleam_screen_db_ffi", "first")
fn first_int(row: r) -> Int

/// 1 列の行 {X} の X
@external(erlang, "dleam_screen_db_ffi", "first")
fn first(row: r) -> a

fn p(x: a) -> Dynamic {
  cast(x)
}

fn null() -> Dynamic {
  atom("null")
}

fn ok() -> Dynamic {
  atom("ok")
}

fn none() -> Dynamic {
  atom("none")
}

/// atom キーの map を作る
fn amap(pairs: List(#(String, Dynamic))) -> Dynamic {
  maps_from_list(list.map(pairs, fn(kv) { #(atom(kv.0), kv.1) }))
}

/// null(epgsql の NULL)は undefined に
fn nullable(v: Dynamic) -> Dynamic {
  case v == null() {
    True -> atom("undefined")
    False -> v
  }
}

fn forbidden(reason: a) -> b {
  throw_(#(atom("forbidden"), reason))
}

fn now_ms() -> Int {
  monotonic_time(atom("millisecond"))
}

fn to_json(x: Dynamic) -> Dynamic {
  p(iolist_to_binary(json_encode(x)))
}

fn err(e: Dynamic) -> Result(Dynamic, Dynamic) {
  Error(e)
}

// ---------------------------------------------------------------- 写し

pub fn init() -> Dynamic {
  case tab_exists() {
    False -> tab_new()
    True -> Nil
  }
  ok()
}

pub fn invalidate(db: String) -> Dynamic {
  tab_forget(db)
  ok()
}

fn cached(
  db: String,
  rest: CKey,
  fun: fn() -> Result(Dynamic, Dynamic),
) -> Dynamic {
  let key = #(db, rest)
  let now = now_ms()
  case tab_lookup(key) {
    [#(_, value, exp)] if exp > now -> value
    _ ->
      case fun() {
        Error(e) -> p(Error(e))
        Ok(value) -> {
          // 写しが溜まりすぎたら全部捨てる(Worker が知らない指紋を送り続けても大きくならない)
          case tab_size() > 50_000 {
            True -> tab_clear()
            False -> Nil
          }
          tab_insert(#(key, value, now + ttl_ms))
          value
        }
      }
  }
}

// ---------------------------------------------------------------- 読み

/// App の版のうち、この指紋の文を持つ物(新しい版から)。外した版は除く。24 時間の猶予は呼ぶ側が superseded(unix 秒)で見る。
/// 鍵は (database, app, fingerprint) ── 別の App の版の文はこの App の名では引けない。
/// -> [#{version, role, body, nparams, kind, access, marks, superseded}] | {error, _}
pub fn statements(db: String, app: String, fp: String) -> Dynamic {
  cached(db, Stmt(app, fp), fn() {
    case
      q(
        "select s.version, s.role, st.body, st.nparams, st.kind, st.access, st.marks::text, "
          <> "extract(epoch from s.superseded_at)::bigint "
          <> "from ledger.statements st join ledger.screens s "
          <> "on s.database = st.database and s.app = st.app and s.version = st.version "
          <> "where st.database = $1 and st.app = $2 and st.fingerprint = $3 and s.withdrawn_at is null "
          <> "order by s.version desc",
        [p(db), p(app), p(fp)],
      )
    {
      Ok(rs) ->
        Ok(
          p(
            list.map(
              rs,
              fn(
                row: #(
                  Dynamic,
                  Dynamic,
                  Dynamic,
                  Dynamic,
                  Dynamic,
                  Dynamic,
                  String,
                  Dynamic,
                ),
              ) {
                let #(v, r, b, n, k, a, m, s) = row
                amap([
                  #("version", v),
                  #("role", r),
                  #("body", b),
                  #("nparams", n),
                  #("kind", k),
                  #("access", a),
                  #("marks", json_decode(m)),
                  #("superseded", nullable(s)),
                ])
              },
            ),
          ),
        )
      Error(e) -> err(e)
    }
  })
}

/// App の行(H1a)。-> none | #{org, owner, level, password_hash} | {error, _}
pub fn app_row(db: String, app: String) -> Dynamic {
  cached(db, App(app), fn() {
    case
      q(
        "select org, owner, level, password_hash from ledger.apps where database = $1 and app = $2",
        [p(db), p(app)],
      )
    {
      Ok([]) -> Ok(none())
      Ok([row]) -> {
        let #(o, ow, l, h): #(Dynamic, Dynamic, Dynamic, Dynamic) = row
        Ok(
          amap([
            #("org", o),
            #("owner", ow),
            #("level", l),
            #("password_hash", nullable(h)),
          ]),
        )
      }
      Ok(_) -> panic as "case_clause"
      Error(e) -> err(e)
    }
  })
}

/// App の最新の版の行(外した版を含む)。所有者は App の行(app_row)。-> none | #{version, role, withdrawn} | {error, _}
pub fn screen_head(db: String, app: String) -> Dynamic {
  cached(db, Head(app), fn() {
    case
      q(
        "select version, role, withdrawn_at is not null from ledger.screens "
          <> "where database = $1 and app = $2 order by version desc limit 1",
        [p(db), p(app)],
      )
    {
      Ok([]) -> Ok(none())
      Ok([row]) -> {
        let #(v, r, w): #(Dynamic, Dynamic, Dynamic) = row
        Ok(amap([#("version", v), #("role", r), #("withdrawn", w)]))
      }
      Ok(_) -> panic as "case_clause"
      Error(e) -> err(e)
    }
  })
}

/// 預かった鍵の行。-> none | {Kid, Nonce, Ciphertext} | {error, _}
pub fn key(db: String, role: String) -> Dynamic {
  cached(db, KeyK(role), fn() {
    case
      q(
        "select kid, nonce, ciphertext from ledger.keys where database = $1 and role = $2",
        [p(db), p(role)],
      )
    {
      Ok([]) -> Ok(none())
      Ok([row]) -> Ok(p(row))
      Ok(_) -> panic as "case_clause"
      Error(e) -> err(e)
    }
  })
}

/// 主体が (database, role) に結ばれているか。-> boolean | {error, _}
pub fn bound(db: String, role: String, iss: String, sub: String) -> Dynamic {
  cached(db, Bound(role, iss, sub), fn() {
    case
      q(
        "select 1 from ledger.bindings where database = $1 and role = $2 and iss = $3 and sub = $4",
        [p(db), p(role), p(iss), p(sub)],
      )
    {
      Ok([]) -> Ok(p(False))
      Ok(_) -> Ok(p(True))
      Error(e) -> err(e)
    }
  })
}

/// 主体が database で結ばれている role の一覧(IdP の道で role を省いた時に 1 つなら決める)
pub fn bound_roles(db: String, iss: String, sub: String) -> Dynamic {
  cached(db, BoundRoles(iss, sub), fn() {
    case
      q(
        "select role from ledger.bindings where database = $1 and iss = $2 and sub = $3 order by role",
        [p(db), p(iss), p(sub)],
      )
    {
      Ok(rs) -> Ok(p(list.map(rs, fn(row) { first(row) })))
      Error(e) -> err(e)
    }
  })
}

/// 見せ方の段(ledger.apps.level)。-> <<"designated">> | <<"password">> | <<"public">> | none(App が無い)| {error, _}
pub fn level(db: String, app: String) -> Dynamic {
  let r = app_row(db, app)
  case is_map(r) {
    True -> maps_get(atom("level"), r)
    False -> r
  }
}

/// Worker の読みの口(screen-meta)用。
/// App の今の版(置き替えられておらず、外されていない版)。-> none | Version | {error, _}
/// 最新の版を外すと、前の版(置きの時に superseded_at が付いた版)には戻さず none(外しは見える物を減らす向きだけ。
/// 戻しは前の版の束を登録し直す ── design v3「版と猶予」。前の版の文の 24 時間の猶予は開いているタブのためで、今の版ではない)
pub fn screen_current(db: String, app: String) -> Dynamic {
  cached(db, Current(app), fn() {
    case
      q(
        "select version from ledger.screens where database = $1 and app = $2 and withdrawn_at is null "
          <> "and superseded_at is null order by version desc limit 1",
        [p(db), p(app)],
      )
    {
      Ok([]) -> Ok(none())
      Ok([row]) -> Ok(p(first(row)))
      Ok(_) -> panic as "case_clause"
      Error(e) -> err(e)
    }
  })
}

/// database の App の一覧(今の版のある App の、今の版と見せ方と role。200 まで。今の版は screen_current と同じ規則)。-> [{App, Version, Level, Role}] | {error, _}
pub fn apps_list(db: String) -> Dynamic {
  cached(db, AppsList, fn() {
    case
      q(
        "select distinct on (s.app) s.app, s.version, a.level, s.role "
          <> "from ledger.screens s join ledger.apps a on a.database = s.database and a.app = s.app "
          <> "where s.database = $1 and s.withdrawn_at is null and s.superseded_at is null "
          <> "order by s.app, s.version desc limit 200",
        [p(db)],
      )
    {
      Ok(rs) -> Ok(p(rs))
      Error(e) -> err(e)
    }
  })
}

/// App を使える・管理できるか(H1b。ledger.app_access、console の写し)。-> none | use | manage | {error, _}
/// 写しは 5 秒(他の読みと同じ)。app_access_replace はその database の写しを捨てる(書いた台が引く台)
pub fn access(db: String, app: String, principal: String) -> Dynamic {
  cached(db, Access(app, principal), fn() {
    case
      q(
        "select perm from ledger.app_access where database = $1 and app = $2 and principal = $3",
        [p(db), p(app), p(principal)],
      )
    {
      Ok([]) -> Ok(none())
      Ok([row]) ->
        case first(row) {
          "manage" -> Ok(atom("manage"))
          "use" -> Ok(atom("use"))
          _ -> panic as "case_clause"
        }
      Ok(_) -> panic as "case_clause"
      Error(e) -> err(e)
    }
  })
}

/// App の使える人の一覧と rev(/screen/access の get)。-> {ok, #{rev, entries => [#{principal, perm}]}} | {error, _}
pub fn access_of(db: String, app: String) -> Dynamic {
  let entries_q =
    q(
      "select principal, perm from ledger.app_access where database = $1 and app = $2 order by principal limit 5000",
      [p(db), p(app)],
    )
  let rev_q =
    q(
      "select rev from ledger.app_access_revs where database = $1 and app = $2",
      [p(db), p(app)],
    )
  case entries_q, rev_q {
    Ok(rs), Ok(rev_rows) -> {
      let rev = case rev_rows {
        [row] -> p(first(row))
        _ -> null()
      }
      p(
        Ok(
          amap([
            #("rev", rev),
            #(
              "entries",
              p(
                list.map(rs, fn(row: #(Dynamic, Dynamic)) {
                  amap([#("principal", row.0), #("perm", row.1)])
                }),
              ),
            ),
          ]),
        ),
      )
    }
    Error(e), _ -> p(Error(e))
    _, Error(e) -> p(Error(e))
  }
}

/// 発行した role か(ledger.roles の行。名は <database>__<label>)
pub fn issued_role(db: String, role: String) -> Dynamic {
  case binary_split(role, "__") {
    [d, label] if d == db && label != "" ->
      case
        q("select 1 from ledger.roles where database = $1 and label = $2", [
          p(db),
          p(label),
        ])
      {
        Ok([]) -> p(False)
        Ok(_) -> p(True)
        Error(e) -> p(Error(e))
      }
    _ -> p(False)
  }
}

pub fn all_keys() -> Dynamic {
  p(
    q(
      "select database, role, kid, nonce, ciphertext from ledger.keys order by database, role",
      [],
    ),
  )
}

pub fn bindings(db: String) -> Dynamic {
  case
    q(
      "select role, iss, sub, bound_by, extract(epoch from bound_at)::bigint "
        <> "from ledger.bindings where database = $1 order by role, iss, sub",
      [p(db)],
    )
  {
    Ok(rs) ->
      p(
        Ok(
          list.map(rs, fn(row: #(Dynamic, Dynamic, Dynamic, Dynamic, Dynamic)) {
            amap([
              #("role", row.0),
              #("iss", row.1),
              #("sub", row.2),
              #("bound_by", row.3),
              #("bound_at", row.4),
            ])
          }),
        ),
      )
    Error(e) -> p(Error(e))
  }
}

// ---------------------------------------------------------------- 書き

/// 移しの窓の間(ledger.moves に database の行がある。infra/tenant-move.sh が写す元の台帳に置き、戻すか retire で消す)は、この database の
/// 台帳の書きを断る。移しは窓の中でこの database の行を写す先へ写す ── 写した後の書きは写す先に届かず、版上げの後に消える。
/// 取引の頭で見る(行があれば throw して巻き戻す。呼ぶ側は {error, {forbidden, moving}} を 503 `moving` にする)。
/// rekey(kid が変わるだけで平文は同じ)は断らない。
fn guard_move(c: Dynamic, db: String) -> Nil {
  case rows(c, "select 1 from ledger.moves where database = $1", [p(db)]) {
    [] -> Nil
    [_, ..] -> forbidden(atom("moving"))
  }
}

fn audit(
  c: Dynamic,
  db: String,
  app: Dynamic,
  version: Dynamic,
  actor: Dynamic,
  client: Dynamic,
  action: String,
  detail: Dynamic,
) -> Nil {
  exec(
    c,
    "insert into ledger.audit (database, app, version, actor, client, action, detail) "
      <> "values ($1, $2, $3, $4, $5, $6, $7::jsonb)",
    [p(db), app, version, actor, client, p(action), to_json(detail)],
  )
}

/// 書いた後にその database の写しを捨てて、取引の結果をそのまま返す
fn write(db: String, f: fn(Dynamic) -> a) -> Dynamic {
  let r = tx(f)
  tab_forget(db)
  p(r)
}

/// App に版を置く(1 取引)。Items = [#{name(= App), sha256, statements => [#{fingerprint, body, nparams, kind, access, tables, marks}]}]。
/// Auth = fun(Conn, App, Owner) -> ok | {error, Reason}(Owner は App の行の所有者。取引の中、App の行の lock を取った後に呼ぶ)。
/// 台帳に無い App は {error, {forbidden, {App, no_such_app}}}(App を作るのは当社の署名の app_put だけ)。
/// KeyRow = none | {Role, Kid, Nonce, Ciphertext, Mode}(鍵の道:その role の鍵を同じ取引で置き替える。Mode = clear_next | keep_next:
/// 置いた鍵が次と同じ物なら clear_next(次を捨てる)、そうでなければ keep_next(console に当たる前の置き直しが、置いてある次を消さない。keys 便))。
/// -> {ok, [{App, Version}]} | {error, Reason}
pub fn register(
  db: String,
  role: String,
  who: #(Dynamic, Dynamic),
  items: List(Dynamic),
  key_row: Dynamic,
  auth: fn(Dynamic, String, String) -> Dynamic,
) -> Dynamic {
  let #(principal, client) = who
  write(db, fn(c) {
    guard_move(c, db)
    let done =
      list.map(items, fn(item) {
        one(c, db, role, principal, client, item, auth)
      })
    case key_row == none() {
      True -> Nil
      False -> {
        let #(k_role, kid, nonce, ct, mode): #(
          String,
          Dynamic,
          Dynamic,
          Dynamic,
          Dynamic,
        ) = cast(key_row)
        put_key(c, db, k_role, kid, nonce, ct, principal, mode)
      }
    }
    done
  })
}

fn one(
  c: Dynamic,
  db: String,
  role: String,
  principal: Dynamic,
  client: Dynamic,
  item: Dynamic,
  auth: fn(Dynamic, String, String) -> Dynamic,
) -> #(String, Int) {
  let app: String = cast(maps_get(atom("name"), item))
  let sha = maps_get(atom("sha256"), item)
  let stmts: List(Dynamic) = cast(maps_get(atom("statements"), item))
  // App の行の lock で版の採番を直列にする(同じ App への 2 つの置きが同じ版を取らない。app_drop とも待ち合う)
  let app_rows: List(Dynamic) =
    rows(
      c,
      "select owner from ledger.apps where database = $1 and app = $2 for update",
      [p(db), p(app)],
    )
  let owner = case app_rows {
    [o] -> first(o)
    [] -> forbidden(#(app, atom("no_such_app")))
    _ -> panic as "case_clause"
  }
  let verdict = auth(c, app, owner)
  case verdict == ok() {
    True -> Nil
    False -> {
      let #(_, reason): #(Dynamic, Dynamic) = cast(verdict)
      forbidden(#(app, reason))
    }
  }
  let assert [max_row]: List(Dynamic) =
    rows(
      c,
      "select coalesce(max(version), 0) from ledger.screens where database = $1 and app = $2",
      [p(db), p(app)],
    )
  let version = first_int(max_row) + 1
  let previous = case
    rows(
      c,
      "select version from ledger.screens where database = $1 and app = $2 "
        <> "and superseded_at is null and withdrawn_at is null order by version desc limit 1",
      [p(db), p(app)],
    )
  {
    [pv] -> p(first(pv))
    [] -> null()
    _ -> panic as "case_clause"
  }
  exec(
    c,
    "update ledger.screens set superseded_at = now() "
      <> "where database = $1 and app = $2 and superseded_at is null",
    [p(db), p(app)],
  )
  exec(
    c,
    "insert into ledger.screens (database, app, version, role, put_by, client, bundle_sha256) "
      <> "values ($1, $2, $3, $4, $5, $6, $7)",
    [p(db), p(app), p(version), p(role), principal, client, sha],
  )
  list.each(stmts, fn(s) {
    let g = fn(k: String) { maps_get(atom(k), s) }
    exec(
      c,
      "insert into ledger.statements (database, app, version, fingerprint, body, nparams, kind, access, tables, marks) "
        <> "values ($1, $2, $3, $4, $5, $6, $7, $8, $9::jsonb, $10::jsonb) "
        <> "on conflict do nothing",
      [
        p(db),
        p(app),
        p(version),
        g("fingerprint"),
        g("body"),
        g("nparams"),
        g("kind"),
        g("access"),
        to_json(g("tables")),
        to_json(g("marks")),
      ],
    )
  })
  audit(
    c,
    db,
    p(app),
    p(version),
    principal,
    client,
    "screen_put",
    amap([
      #("role", p(role)),
      #("statements", p(list.length(stmts))),
      #("previous", previous),
    ]),
  )
  #(app, version)
}

/// 今の鍵を置く(置き替える)。Mode = clear_next(次も捨てる:台本の置き替え・回しは「今の鍵はこれ」と決める)| keep_next(次はそのまま)
fn put_key(
  c: Dynamic,
  db: String,
  role: String,
  kid: Dynamic,
  nonce: Dynamic,
  ct: Dynamic,
  actor: Dynamic,
  mode: Dynamic,
) -> Nil {
  let sql =
    "insert into ledger.keys (database, role, kid, nonce, ciphertext, put_by) values ($1, $2, $3, $4, $5, $6) "
    <> "on conflict (database, role) do update set kid = excluded.kid, nonce = excluded.nonce, "
    <> "ciphertext = excluded.ciphertext, put_by = excluded.put_by, put_at = now()"
    <> case mode == atom("clear_next") {
      True ->
        ", next_kid = null, next_nonce = null, next_ciphertext = null, next_put_by = null, next_put_at = null"
      False -> ""
    }
  exec(c, sql, [p(db), p(role), kid, nonce, ct, actor])
  audit(
    c,
    db,
    null(),
    null(),
    actor,
    p(""),
    "key_put",
    amap([#("role", p(role)), #("kid", kid)]),
  )
}

pub fn key_put(
  db: String,
  role: String,
  k: #(Dynamic, Dynamic, Dynamic),
  actor: Dynamic,
  _unused: Dynamic,
) -> Dynamic {
  write(db, fn(c) {
    guard_move(c, db)
    put_key(c, db, role, k.0, k.1, k.2, actor, atom("clear_next"))
    ok()
  })
}

// ---------------------------------------------------------------- 次の鍵(keys 便。POST /screen/keys)

/// 次の鍵の行(キャッシュ無し。今の鍵が 28P01 で通らなかった時の 1 回だけ引く)。-> none | {Kid, Nonce, Ciphertext} | {error, _}
pub fn key_next_fresh(db: String, role: String) -> Dynamic {
  case
    q(
      "select next_kid, next_nonce, next_ciphertext from ledger.keys where database = $1 and role = $2 and next_kid is not null",
      [p(db), p(role)],
    )
  {
    Ok([]) -> none()
    Ok([row]) -> p(row)
    Ok(_) -> panic as "case_clause"
    Error(e) -> p(Error(e))
  }
}

/// 次の鍵を置く。今の鍵の行が無い role(新しく発行した role)には、次でなく今として置く。-> {ok, current | next} | {error, _}
pub fn key_next_put(
  db: String,
  role: String,
  k: #(Dynamic, Dynamic, Dynamic),
  actor: Dynamic,
) -> Dynamic {
  write(db, fn(c) {
    guard_move(c, db)
    let found =
      rows(
        c,
        "select 1 from ledger.keys where database = $1 and role = $2 for update",
        [p(db), p(role)],
      )
    case found {
      [] -> {
        put_key(c, db, role, k.0, k.1, k.2, actor, atom("clear_next"))
        atom("current")
      }
      [_] -> {
        exec(
          c,
          "update ledger.keys set next_kid = $3, next_nonce = $4, next_ciphertext = $5, next_put_by = $6, next_put_at = now() "
            <> "where database = $1 and role = $2",
          [p(db), p(role), k.0, k.1, k.2, actor],
        )
        audit(
          c,
          db,
          null(),
          null(),
          actor,
          p(""),
          "key_next_put",
          amap([#("role", p(role)), #("kid", k.0)]),
        )
        atom("next")
      }
      _ -> panic as "case_clause"
    }
  })
}

/// 次を今へ移す(1 取引)。次の ciphertext が、試して通った物のままの時だけ(その間に別の put_next が次を置き替えていたら移さない)。
/// -> {ok, 移した行数 0 | 1} | {error, _}。移しの窓の中は {error, {forbidden, moving}}(通った次で今の要求は流し、移しは次の要求がやり直す)
pub fn key_promote(
  db: String,
  role: String,
  next_ct: Dynamic,
  actor: Dynamic,
) -> Dynamic {
  write(db, fn(c) {
    guard_move(c, db)
    let n =
      count(
        c,
        "update ledger.keys set kid = next_kid, nonce = next_nonce, ciphertext = next_ciphertext, "
          <> "put_by = next_put_by, put_at = now(), "
          <> "next_kid = null, next_nonce = null, next_ciphertext = null, next_put_by = null, next_put_at = null "
          <> "where database = $1 and role = $2 and next_ciphertext = $3",
        [p(db), p(role), next_ct],
      )
    case n > 0 {
      True ->
        audit(
          c,
          db,
          null(),
          null(),
          actor,
          p(""),
          "key_promote",
          amap([#("role", p(role))]),
        )
      False -> Nil
    }
    n
  })
}

/// 預かった鍵の行だけ消す(今と次。結びは消さない:取り消した role の password を置き直せば、結びのまま使える)。-> {ok, 行数}
pub fn key_row_delete(db: String, role: String, actor: Dynamic) -> Dynamic {
  write(db, fn(c) {
    guard_move(c, db)
    let k =
      count(c, "delete from ledger.keys where database = $1 and role = $2", [
        p(db),
        p(role),
      ])
    audit(
      c,
      db,
      null(),
      null(),
      actor,
      p(""),
      "key_delete",
      amap([
        #("role", p(role)),
        #("keys", p(k)),
        #("via", p("keys")),
      ]),
    )
    k
  })
}

/// 今と次があるか(値は返さない)。Role = all | role の名。-> {ok, [#{role, next, put_at, next_put_at}]} | {error, _}
pub fn keys_status(db: String, role: Dynamic) -> Dynamic {
  let #(sql, params) = case role == atom("all") {
    True -> #(
      "select role, next_kid is not null, extract(epoch from put_at)::bigint, extract(epoch from next_put_at)::bigint "
        <> "from ledger.keys where database = $1 order by role",
      [p(db)],
    )
    False -> #(
      "select role, next_kid is not null, extract(epoch from put_at)::bigint, extract(epoch from next_put_at)::bigint "
        <> "from ledger.keys where database = $1 and role = $2 order by role",
      [p(db), role],
    )
  }
  case q(sql, params) {
    Ok(rs) ->
      p(
        Ok(
          list.map(rs, fn(row: #(Dynamic, Dynamic, Dynamic, Dynamic)) {
            amap([
              #("role", row.0),
              #("current", p(True)),
              #("next", row.1),
              #("put_at", row.2),
              #("next_put_at", nullable(row.3)),
            ])
          }),
        ),
      )
    Error(e) -> p(Error(e))
  }
}

/// 次の鍵の行(rekey が次も今の暗号の鍵で暗号にし直す)
pub fn all_next_keys() -> Dynamic {
  p(
    q(
      "select database, role, next_kid, next_nonce, next_ciphertext from ledger.keys where next_kid is not null order by database, role",
      [],
    ),
  )
}

pub fn key_next_replace(
  db: String,
  role: String,
  k: #(Dynamic, Dynamic, Dynamic),
  old_kid: Dynamic,
  old_ct: Dynamic,
) -> Dynamic {
  write(db, fn(c) {
    count(
      c,
      "update ledger.keys set next_kid = $3, next_nonce = $4, next_ciphertext = $5 "
        <> "where database = $1 and role = $2 and next_kid = $6 and next_ciphertext = $7",
      [p(db), p(role), k.0, k.1, k.2, old_kid, old_ct],
    )
  })
}

// ---------------------------------------------------------------- 止めの印(/screen/admin の suspend・resume)

/// -> false | #{reason} | {error, _}
pub fn suspended(db: String) -> Dynamic {
  cached(db, Suspended, fn() {
    case q("select reason from ledger.suspended where database = $1", [p(db)]) {
      Ok([]) -> Ok(p(False))
      Ok([row]) -> Ok(amap([#("reason", p(first(row)))]))
      Ok(_) -> panic as "case_clause"
      Error(e) -> err(e)
    }
  })
}

/// 止める(冪等。止めている database には印をもう 1 つ置かず、audit も書かない)。-> {ok, 1 | 0}(新しく止めた = 1)
pub fn suspend(db: String, reason: Dynamic, actor: Dynamic) -> Dynamic {
  write(db, fn(c) {
    guard_move(c, db)
    let n =
      count(
        c,
        "insert into ledger.suspended (database, reason, suspended_by) values ($1, $2, $3) "
          <> "on conflict (database) do nothing",
        [p(db), reason, actor],
      )
    case n > 0 {
      True ->
        audit(
          c,
          db,
          null(),
          null(),
          actor,
          p(""),
          "suspend",
          amap([#("reason", reason)]),
        )
      False -> Nil
    }
    n
  })
}

/// 戻す(冪等)。-> {ok, 1 | 0}(印を消した = 1)
pub fn resume(db: String, actor: Dynamic) -> Dynamic {
  write(db, fn(c) {
    guard_move(c, db)
    let n =
      count(c, "delete from ledger.suspended where database = $1", [p(db)])
    case n > 0 {
      True -> audit(c, db, null(), null(), actor, p(""), "resume", amap([]))
      False -> Nil
    }
    n
  })
}

/// database の台帳の行を全部消す(audit は残す。ledger.drop_database。DDL の SECURITY DEFINER の関数)。-> {ok, #{表 => 行数}} | {error, _}
pub fn drop_database(db: String, actor: Dynamic) -> Dynamic {
  write(db, fn(c) {
    guard_move(c, db)
    let assert [counts]: List(Dynamic) =
      rows(c, "select ledger.drop_database($1)::text", [p(db)])
    let detail = json_decode(first(counts))
    audit(c, db, null(), null(), actor, p(""), "database_drop", detail)
    detail
  })
}

/// App を作る・替える(H1a。/screen/admin の app_put、当社の署名)。無ければ作り(見せ方は designated)、あれば org・所有者を置き直す
/// (label は替えない。見せ方・版・使える人〈app_access〉は触らない)。-> {ok, created | updated | same} | {error, _}
pub fn app_put(
  db: String,
  app: String,
  org: String,
  owner: String,
  actor: Dynamic,
) -> Dynamic {
  write(db, fn(c) {
    guard_move(c, db)
    let found: List(#(String, String)) =
      rows(
        c,
        "select org, owner from ledger.apps where database = $1 and app = $2 for update",
        [p(db), p(app)],
      )
    let result = case found {
      [] -> {
        exec(
          c,
          "insert into ledger.apps (database, app, org, owner, created_by, updated_by) "
            <> "values ($1, $2, $3, $4, $5, $5)",
          [p(db), p(app), p(org), p(owner), actor],
        )
        atom("created")
      }
      [#(o, ow)] if o == org && ow == owner -> atom("same")
      [_] -> {
        exec(
          c,
          "update ledger.apps set org = $3, owner = $4, updated_by = $5, updated_at = now() "
            <> "where database = $1 and app = $2",
          [p(db), p(app), p(org), p(owner), actor],
        )
        atom("updated")
      }
      _ -> panic as "case_clause"
    }
    case result == atom("same") {
      True -> Nil
      False ->
        audit(
          c,
          db,
          p(app),
          null(),
          actor,
          p(""),
          "app_put",
          amap([
            #("org", p(org)),
            #("owner", p(owner)),
            #("result", result),
          ]),
        )
    }
    result
  })
}

/// App を消す(H1a。/screen/admin の app_drop。ledger.drop_app、DDL の SECURITY DEFINER の関数)。無い App は apps 0。
/// -> {ok, #{表 => 行数, <<"bundles">> => [sha256]}} | {error, _}
pub fn app_drop(db: String, app: String, actor: Dynamic) -> Dynamic {
  write(db, fn(c) {
    guard_move(c, db)
    let assert [counts]: List(Dynamic) =
      rows(c, "select ledger.drop_app($1, $2)::text", [p(db), p(app)])
    let detail = json_decode(first(counts))
    case maps_get_default("apps", detail, 0) > 0 {
      True ->
        audit(
          c,
          db,
          p(app),
          null(),
          actor,
          p(""),
          "app_drop",
          maps_without(["bundles"], detail),
        )
      False -> Nil
    }
    detail
  })
}

/// 鍵の置き替え(rekey。kid が変わるだけで、audit は 1 行にまとめる)
pub fn key_replace(
  db: String,
  role: String,
  k: #(Dynamic, Dynamic, Dynamic),
  old: Dynamic,
) -> Dynamic {
  write(db, fn(c) {
    count(
      c,
      "update ledger.keys set kid = $3, nonce = $4, ciphertext = $5, put_at = now() "
        <> "where database = $1 and role = $2 and kid = $6",
      [p(db), p(role), k.0, k.1, k.2, old],
    )
  })
}

/// role の鍵と結びを消す(role の取り消し。その role の画面は鍵が無くなって止まる)
pub fn key_delete(db: String, role: String, actor: Dynamic) -> Dynamic {
  write(db, fn(c) {
    guard_move(c, db)
    let k =
      count(c, "delete from ledger.keys where database = $1 and role = $2", [
        p(db),
        p(role),
      ])
    let b =
      count(c, "delete from ledger.bindings where database = $1 and role = $2", [
        p(db),
        p(role),
      ])
    audit(
      c,
      db,
      null(),
      null(),
      actor,
      p(""),
      "key_delete",
      amap([#("role", p(role)), #("keys", p(k)), #("bindings", p(b))]),
    )
    #(k, b)
  })
}

/// 画面・版を外す(見える物を減らす向きだけ)。Version = all | 整数。-> {ok, 外した版の数}
pub fn withdraw(
  db: String,
  app: String,
  version: Dynamic,
  actor: Dynamic,
) -> Dynamic {
  write(db, fn(c) {
    guard_move(c, db)
    let all = version == atom("all")
    let #(sql, params) = case all {
      True -> #(
        "update ledger.screens set withdrawn_at = now(), withdrawn_by = 'company' "
          <> "where database = $1 and app = $2 and withdrawn_at is null",
        [p(db), p(app)],
      )
      False -> #(
        "update ledger.screens set withdrawn_at = now(), withdrawn_by = 'company' "
          <> "where database = $1 and app = $2 and version = $3 and withdrawn_at is null",
        [p(db), p(app), version],
      )
    }
    let n = count(c, sql, params)
    audit(
      c,
      db,
      p(app),
      case all {
        True -> null()
        False -> version
      },
      actor,
      p(""),
      "screen_withdraw",
      amap([#("versions", p(n))]),
    )
    n
  })
}

pub fn bind(
  db: String,
  role: String,
  iss: String,
  sub: String,
  actor: Dynamic,
) -> Dynamic {
  write(db, fn(c) {
    guard_move(c, db)
    exec(
      c,
      "insert into ledger.bindings (database, role, iss, sub, bound_by) values ($1, $2, $3, $4, $5) "
        <> "on conflict do nothing",
      [p(db), p(role), p(iss), p(sub), actor],
    )
    audit(
      c,
      db,
      null(),
      null(),
      actor,
      p(""),
      "bind",
      amap([#("role", p(role)), #("iss", p(iss)), #("sub", p(sub))]),
    )
    ok()
  })
}

pub fn unbind(
  db: String,
  role: String,
  who: #(String, String),
  actor: Dynamic,
) -> Dynamic {
  let #(iss, sub) = who
  write(db, fn(c) {
    guard_move(c, db)
    let n =
      count(
        c,
        "delete from ledger.bindings where database = $1 and role = $2 and iss = $3 and sub = $4",
        [p(db), p(role), p(iss), p(sub)],
      )
    audit(
      c,
      db,
      null(),
      null(),
      actor,
      p(""),
      "unbind",
      amap([
        #("role", p(role)),
        #("iss", p(iss)),
        #("sub", p(sub)),
        #("removed", p(n)),
      ]),
    )
    n
  })
}

// ---------------------------------------------------------------- private 便の書き(見せ方・使える人の写し・券。H1b で招き・変更権・所有者の書きを消した)
// どれも 1 取引で audit を書き、書いた後にその database の写しを捨てる。値は全部 $n。呼ぶ側(dleam_screen)が認可を済ませている。
// 移しの窓の間は、どれも取引の頭の guard_move で断る(写した後に写す元へ書くと写す先に届かず、外した人・下げた見せ方が写す先で元に戻る。
// 柏木 front2 ゲート 2 r2 の P2)。

fn tx_audit(
  db: String,
  app: String,
  actor: Dynamic,
  action: String,
  detail: Dynamic,
  fun: fn(Dynamic) -> a,
) -> Dynamic {
  write(db, fn(c) {
    guard_move(c, db)
    let v = fun(c)
    audit(c, db, p(app), null(), actor, p(""), action, detail)
    v
  })
}

/// 見せ方の段を置く(ledger.apps.level)。Level = designated | public | password。designated・public は password の hash を消す。
/// password は、すでに password の App なら hash を残す(券を出し直すだけ)。そうでなければ hash なし(券で合言葉が置かれるまで誰も通らない)。
/// -> {ok, 1} | {ok, 0}(App が無い)| {error, _}
pub fn set_level(
  db: String,
  app: String,
  level: String,
  actor: Dynamic,
) -> Dynamic {
  case level == "designated" || level == "public" || level == "password" {
    False -> panic as "function_clause"
    True -> Nil
  }
  tx_audit(db, app, actor, "level_set", amap([#("level", p(level))]), fn(c) {
    count(
      c,
      "update ledger.apps set "
        <> "password_hash = case when $3 = 'password' and level = 'password' then password_hash else null end, "
        <> "level = $3, updated_by = $4, updated_at = now() "
        <> "where database = $1 and app = $2",
      [p(db), p(app), p(level), actor],
    )
  })
}

/// App の使える人を丸ごと置き替える(H1b。/screen/admin の app_access_replace、当社の署名)。Entries = [{Principal, use | manage}](principal で
/// 並べて重ならない。呼ぶ側が形を縛る)。Rev は console の数:
///   今の rev の高さ(ledger.app_access_revs。無ければ 0)より新しい → App の行を全部消して Entries を入れ、高さを Rev へ上げる(replaced)
///   同じ rev → 今の行が Entries と同じなら何もしない(same。打ち直し)、違えば {forbidden, {rev_conflict, Cur}}
///   古い rev → {forbidden, {stale_rev, Cur}}(遅れて届いた古い写しで、外した人を戻さない)
/// App の行の lock(FOR UPDATE)で同じ App の置き替え・置き・app_drop と直列にする。台帳に無い App は {forbidden, no_such_app}。
/// -> {ok, replaced | same} | {error, {forbidden, _}} | {error, _}
pub fn access_replace(
  db: String,
  app: String,
  rev: Int,
  entries: List(#(String, Dynamic)),
  actor: Dynamic,
) -> Dynamic {
  write(db, fn(c) {
    guard_move(c, db)
    let app_rows =
      rows(
        c,
        "select 1 from ledger.apps where database = $1 and app = $2 for update",
        [p(db), p(app)],
      )
    case app_rows {
      [] -> forbidden(atom("no_such_app"))
      _ -> Nil
    }
    let rev_rows: List(Dynamic) =
      rows(
        c,
        "select rev from ledger.app_access_revs where database = $1 and app = $2 for update",
        [p(db), p(app)],
      )
    let cur = case rev_rows {
      [cr] -> first_int(cr)
      _ -> 0
    }
    let want = list.map(entries, fn(e) { #(e.0, atom_to_binary(e.1)) })
    case int.compare(rev, cur) {
      order.Lt -> forbidden(#(atom("stale_rev"), cur))
      order.Eq -> {
        let have: List(#(String, String)) =
          rows(
            c,
            "select principal, perm from ledger.app_access where database = $1 and app = $2",
            [p(db), p(app)],
          )
        // 並びは揃えてから比べる(台帳の照合順に頼らない)
        case sort_pairs(have) == sort_pairs(want) {
          True -> Nil
          False -> forbidden(#(atom("rev_conflict"), cur))
        }
        atom("same")
      }
      order.Gt -> {
        let gone =
          count(
            c,
            "delete from ledger.app_access where database = $1 and app = $2",
            [p(db), p(app)],
          )
        case want {
          [] -> Nil
          _ ->
            exec(
              c,
              "insert into ledger.app_access (database, app, principal, perm, rev) "
                <> "select $1, $2, p, m, $3 from unnest($4::text[], $5::text[]) as t(p, m)",
              [
                p(db),
                p(app),
                p(rev),
                p(list.map(want, fn(w) { w.0 })),
                p(list.map(want, fn(w) { w.1 })),
              ],
            )
        }
        exec(
          c,
          "insert into ledger.app_access_revs (database, app, rev) values ($1, $2, $3) "
            <> "on conflict (database, app) do update set rev = excluded.rev, replaced_at = now()",
          [p(db), p(app), p(rev)],
        )
        audit(
          c,
          db,
          p(app),
          null(),
          actor,
          p(""),
          "app_access_replace",
          amap([
            #("rev", p(rev)),
            #("previous_rev", p(cur)),
            #("removed", p(gone)),
            #("use", p(list.count(entries, fn(e) { e.1 == atom("use") }))),
            #("manage", p(list.count(entries, fn(e) { e.1 == atom("manage") }))),
          ]),
        )
        atom("replaced")
      }
    }
  })
}

fn sort_pairs(l: List(#(String, String))) -> List(#(String, String)) {
  list.sort(l, fn(a, b) {
    case string.compare(a.0, b.0) {
      order.Eq -> string.compare(a.1, b.1)
      o -> o
    }
  })
}

/// password の券を出す(券の像 = SHA-256 の hex)。同じ App の使っていない前の券は消す。寿命は 10 分
pub fn ticket_issue(
  db: String,
  app: String,
  hash: Dynamic,
  actor: Dynamic,
) -> Dynamic {
  tx_audit(db, app, actor, "password_ticket_issue", amap([]), fn(c) {
    exec(
      c,
      "delete from ledger.password_tickets where database = $1 and app = $2 and used_at is null",
      [p(db), p(app)],
    )
    exec(
      c,
      "insert into ledger.password_tickets (hash, database, app, issued_by, expires_at) "
        <> "values ($1, $2, $3, $4, now() + interval '10 minutes')",
      [hash, p(db), p(app), actor],
    )
    ok()
  })
}

/// 券を 1 回だけ使って、App の password の hash を置く。-> {ok, App} | {error, {forbidden, {ticket, Why}}} | {error, _}
/// 使い済み・期限切れ・別の database の券・別の App の券(H1a:券はその App の物。Worker は自分の host の App を名指す)・
/// App の見せ方がもう password でない は、どれも同じ ticket_invalid(App の版は見ない:外した App の行に hash が入っても、その App は流れない)
pub fn ticket_redeem(
  db: String,
  app: String,
  hash: Dynamic,
  password_hash: Dynamic,
  actor: Dynamic,
) -> Dynamic {
  write(db, fn(c) {
    guard_move(c, db)
    let #(_, used): #(Int, List(Dynamic)) =
      returning(
        c,
        "update ledger.password_tickets set used_at = now() "
          <> "where hash = $1 and database = $2 and app = $3 and used_at is null and expires_at > now() returning app",
        [hash, p(db), p(app)],
      )
    case used {
      [] -> forbidden(#(atom("ticket"), atom("invalid")))
      _ -> Nil
    }
    let n =
      count(
        c,
        "update ledger.apps set password_hash = $3, updated_by = $4, updated_at = now() "
          <> "where database = $1 and app = $2 and level = 'password'",
        [p(db), p(app), password_hash, actor],
      )
    case n == 1 {
      True -> Nil
      False -> forbidden(#(atom("ticket"), atom("invalid")))
    }
    audit(c, db, p(app), null(), actor, p(""), "password_set", amap([]))
    app
  })
}

// ---------------------------------------------------------------- 置く側(deploy-a 便)

/// App の今の版(置き替えられておらず、外されていない版)の行。-> none | #{version, role, bundle_sha256} | {error, _}
pub fn current_row(db: String, app: String) -> Dynamic {
  cached(db, CurrentRow(app), fn() {
    case
      q(
        "select version, role, bundle_sha256 from ledger.screens where database = $1 and app = $2 "
          <> "and withdrawn_at is null and superseded_at is null order by version desc limit 1",
        [p(db), p(app)],
      )
    {
      Ok([]) -> Ok(none())
      Ok([row]) -> {
        let #(v, r, s): #(Dynamic, Dynamic, Dynamic) = row
        Ok(amap([#("version", v), #("role", r), #("bundle_sha256", s)]))
      }
      Ok(_) -> panic as "case_clause"
      Error(e) -> err(e)
    }
  })
}

// App の版の「始まり」(r2、柏木のゲート 2 P1-2)。客が消した App の版は、消しの後に置いた版の前の物として見せない:
// 版は「客が外した最も新しい版」の次から(客の消しは、その時の外していない版を全部外す)。列は足さず、台帳の withdrawn_by から引く。
// 消す前の版は、from_version・manage の versions・source のどれにも出さない(404 no_such_version)。

/// App の今の版の列(新しい順。消す前の版を含まない)。withdrawn_by は NULL の古い行を company と読む。-> {ok, [map]} | {error, _}
pub fn versions_of(db: String, app: String) -> Dynamic {
  case
    q(
      "select version, role, put_by, extract(epoch from created_at)::bigint, extract(epoch from superseded_at)::bigint, "
        <> "withdrawn_at is not null, case when withdrawn_at is null then null else coalesce(withdrawn_by, 'company') end, bundle_sha256 "
        <> "from ledger.screens where database = $1 and app = $2 "
        <> "and version > coalesce((select max(w.version) from ledger.screens w where w.database = $1 and w.app = $2 "
        <> "and w.withdrawn_at is not null and coalesce(w.withdrawn_by, 'company') <> 'company'), 0) "
        <> "order by version desc limit 1000",
      [p(db), p(app)],
    )
  {
    Ok(rs) ->
      p(
        Ok(
          list.map(
            rs,
            fn(
              row: #(
                Dynamic,
                Dynamic,
                Dynamic,
                Dynamic,
                Dynamic,
                Dynamic,
                Dynamic,
                Dynamic,
              ),
            ) {
              let #(v, r, pb, cr, su, w, wb, s) = row
              amap([
                #("version", v),
                #("role", r),
                #("put_by", pb),
                #("created_at", cr),
                #("superseded_at", su),
                #("withdrawn", w),
                #("withdrawn_by", wb),
                #("bundle_sha256", s),
              ])
            },
          ),
        ),
      )
    Error(e) -> p(Error(e))
  }
}

/// 1 つの版(今の版の列だけ。消す前の版は none)。-> none | #{version, bundle_sha256, withdrawn_by} | {error, _}
pub fn version_row(db: String, app: String, version: Int) -> Dynamic {
  case
    q(
      "select bundle_sha256, case when withdrawn_at is null then null else coalesce(withdrawn_by, 'company') end "
        <> "from ledger.screens where database = $1 and app = $2 and version = $3 "
        <> "and $3 > coalesce((select max(w.version) from ledger.screens w where w.database = $1 and w.app = $2 "
        <> "and w.withdrawn_at is not null and coalesce(w.withdrawn_by, 'company') <> 'company'), 0) ",
      [p(db), p(app), p(version)],
    )
  {
    Ok([]) -> none()
    Ok([row]) -> {
      let #(s, wb): #(Dynamic, Dynamic) = row
      amap([
        #("version", p(version)),
        #("bundle_sha256", s),
        #("withdrawn_by", wb),
      ])
    }
    Ok(_) -> panic as "case_clause"
    Error(e) -> p(Error(e))
  }
}

/// 当社が外した版にこの中身(sha256)があるか(database の全部の App で)。-> boolean | {error, _}
pub fn company_withdrawn(db: String, sha: Dynamic) -> Dynamic {
  case
    q(
      "select 1 from ledger.screens where database = $1 and bundle_sha256 = $2 and withdrawn_at is not null "
        <> "and coalesce(withdrawn_by, 'company') = 'company' limit 1",
      [p(db), sha],
    )
  {
    Ok([]) -> p(False)
    Ok(_) -> p(True)
    Error(e) -> p(Error(e))
  }
}

/// 取引で audit だけを 1 行(Jev が止めた時の jev_reject。HTML は書かない)
pub fn audit_only(
  db: String,
  app: Dynamic,
  actor: Dynamic,
  client: Dynamic,
  what: #(String, Dynamic),
) -> Dynamic {
  p(
    tx(fn(c) {
      audit(c, db, app, null(), actor, client, what.0, what.1)
      ok()
    }),
  )
}

/// /screen/manage の list:database の App の行(App の名の順、500 まで)。今の版が無い App は version・role・bundle_sha256 が null。
/// -> {ok, [map]} | {error, _}
pub fn manage_rows(db: String) -> Dynamic {
  case
    q(
      "select a.app, s.version, s.role, a.owner, a.level, s.bundle_sha256, extract(epoch from coalesce(s.created_at, a.created_at))::bigint "
        <> "from ledger.apps a left join lateral (select version, role, bundle_sha256, created_at from ledger.screens x "
        <> "where x.database = a.database and x.app = a.app and x.withdrawn_at is null and x.superseded_at is null "
        <> "order by x.version desc limit 1) s on true "
        <> "where a.database = $1 order by a.app limit 500",
      [p(db)],
    )
  {
    Ok(rs) ->
      p(
        Ok(
          list.map(
            rs,
            fn(
              row: #(
                Dynamic,
                Dynamic,
                Dynamic,
                Dynamic,
                Dynamic,
                Dynamic,
                Dynamic,
              ),
            ) {
              let #(a, v, r, o, l, b, u) = row
              amap([
                #("app", a),
                #("version", nullable(v)),
                #("role", nullable(r)),
                #("owner", o),
                #("level", l),
                #("bundle_sha256", nullable(b)),
                #("updated_at", u),
              ])
            },
          ),
        ),
      )
    Error(e) -> p(Error(e))
  }
}

/// 主体が使える・管理できる App(H1b。ledger.app_access)。-> {ok, #{App => use | manage}} | {error, _}
pub fn principal_apps(db: String, principal: String) -> Dynamic {
  case
    q(
      "select app, perm from ledger.app_access where database = $1 and principal = $2",
      [p(db), p(principal)],
    )
  {
    Ok(rs) ->
      p(
        Ok(
          maps_from_list(
            list.map(rs, fn(row: #(Dynamic, String)) {
              #(row.0, binary_to_atom(row.1))
            }),
          ),
        ),
      )
    Error(e) -> p(Error(e))
  }
}

/// 見せ方・券を App から外す(客の消し。消した後に置き直す版に前の見せ方を継がせない)。見せ方は designated に戻す。
/// 使える人(ledger.app_access)は console の写しなので触らない(H1b。ずれは console が勝つ)
fn clear_app(c: Dynamic, db: String, app: String, actor: Dynamic) -> Nil {
  exec(
    c,
    "update ledger.apps set level = 'designated', password_hash = null, updated_by = $3, updated_at = now() "
      <> "where database = $1 and app = $2",
    [p(db), p(app), actor],
  )
  exec(
    c,
    "delete from ledger.password_tickets where database = $1 and app = $2",
    [p(db), p(app)],
  )
}

/// App の版を全部外す(客の消し。1 取引)。全部の版を外し(withdrawn_by = 消した人)、見せ方・券を外す。App の行は残す
/// (App を消すのは当社の署名の app_drop)。-> {ok, {外した版の数, 外した sha256 の列}} | {error, {forbidden, no_such_screen}} | {error, _}
pub fn delete_versions(db: String, app: String, actor: Dynamic) -> Dynamic {
  write(db, fn(c) {
    guard_move(c, db)
    let app_rows =
      rows(
        c,
        "select 1 from ledger.apps where database = $1 and app = $2 for update",
        [p(db), p(app)],
      )
    case app_rows {
      [] -> forbidden(atom("no_such_app"))
      _ -> Nil
    }
    let #(n, gone): #(Int, List(Dynamic)) =
      returning(
        c,
        "update ledger.screens set withdrawn_at = now(), withdrawn_by = $3 "
          <> "where database = $1 and app = $2 and withdrawn_at is null returning bundle_sha256",
        [p(db), p(app), actor],
      )
    case n > 0 {
      True -> Nil
      False -> forbidden(atom("no_such_screen"))
    }
    clear_app(c, db, app, actor)
    audit(
      c,
      db,
      p(app),
      null(),
      actor,
      p(""),
      "screen_delete",
      amap([#("versions", p(n))]),
    )
    #(
      n,
      list.map(gone, fn(g) { first(g) })
        |> list.sort(string.compare)
        |> list.unique,
    )
  })
}
