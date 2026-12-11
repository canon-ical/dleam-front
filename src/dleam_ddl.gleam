//// DDL の口(テナントごとの別の role)と、PG の中の速さの上限が効いている database の見分け(便 dleam-ddl)。
////
//// - DDL の role は `<role_prefix><database>`(既定 `dleam_ddl_`。`dleam_*` は予約名なのでテナントの名と重ならない)。
////   /sql では role で何も選ばない(便 D2a:接続は文の種類で選ぶ。DDL を含む取引は DDL の接続 = テナントに 1 本、statement_timeout
////   85 秒・締め切り 90 秒、startup の `_dleam.lane=ddl`)。role で選ぶのは /v2・TCP の道(D2b が替える)と、素の PG の台の
////   「DDL の role は PG の中の速さの上限が効いている database だけ」の断りだけ
//// - 前段の WAL の守り(速さの枠の 503・1 要求の WAL の cancel)は、PG の中の上限(`dleam.wal_rate`)が効いている
////   database では掛けない。接続を開いたときに 1 回だけ読み(新しい接続の確かめの問いに載せる)、backend の OS pid に
////   覚える(要求ごとには問い直さない)。**`dleam_patchset` が無い台(素の PGDG)は `dleam.wal_rate` を信じない**
////   ── 素の PG では `dleam.wal_rate` は誰でも置ける placeholder で、テナントが `ALTER ROLE … SET` で偽れる。
////   `ALTER DATABASE … SET` の切り替えは新しい接続から効く(古い接続は pool.idle_ms で閉じるまで前の値)

import gleam/bit_array
import gleam/dynamic.{type Dynamic}
import gleam/dynamic/decode
import gleam/int

const conf_key = "dleam_ddl_conf"

const table = "dleam_conn_mode"

const max_modes = 20_000

/// unguarded:PG の中の上限が効いている / guarded:それ以外。Undefined は mode/1 の「覚えていない」
pub type Mode {
  Unguarded
  Guarded
  Undefined
}

@external(erlang, "gleam_stdlib", "identity")
fn dyn(a: a) -> Dynamic

fn atom(name: String) -> Dynamic {
  dyn(binary_to_atom(name))
}

@external(erlang, "erlang", "binary_to_atom")
fn binary_to_atom(name: String) -> Dynamic

@external(erlang, "persistent_term", "put")
fn pt_put(key: Dynamic, value: Dynamic) -> Dynamic

@external(erlang, "persistent_term", "get")
fn pt_get(key: Dynamic, default: Dynamic) -> Dynamic

@external(erlang, "ets", "info")
fn ets_info(table: Dynamic) -> Dynamic

@external(erlang, "ets", "info")
fn ets_info_item(table: Dynamic, item: Dynamic) -> Dynamic

@external(erlang, "ets", "new")
fn ets_new(table: Dynamic, options: List(Dynamic)) -> Dynamic

@external(erlang, "ets", "delete_all_objects")
fn ets_delete_all(table: Dynamic) -> Dynamic

@external(erlang, "ets", "insert")
fn ets_insert(table: Dynamic, object: Dynamic) -> Dynamic

@external(erlang, "ets", "lookup")
fn ets_lookup(table: Dynamic, key: Dynamic) -> Dynamic

@external(erlang, "maps", "get")
fn maps_get2(key: Dynamic, map: Dynamic) -> Dynamic

@external(erlang, "maps", "get")
fn maps_get3(key: Dynamic, map: Dynamic, default: Dynamic) -> Dynamic

@external(erlang, "maps", "find")
fn maps_find(key: Dynamic, map: Dynamic) -> Dynamic

@external(erlang, "erlang", "binary_to_list")
fn binary_to_list(s: String) -> List(Int)

@external(erlang, "string", "trim")
fn string_trim(value: BitArray) -> BitArray

@external(erlang, "dleam_ddl_ffi", "catch_badarg")
fn catch_badarg(f: fn() -> a) -> Result(a, Nil)

/// Conf = #{role_prefix, deadline_ms, statement_timeout_ms, concurrency, base_deadline_ms, targets => {App, Ddl}}
/// targets は接続先(startup の statement_timeout を入れた形)。プロセスを起こした側(main)が ETS を持つ
pub fn start(conf: Dynamic) -> Dynamic {
  pt_put(atom(conf_key), conf)
  case ets_info(atom(table)) == atom("undefined") {
    True -> {
      ets_new(atom(table), [
        atom("named_table"),
        atom("public"),
        dyn(#(atom("write_concurrency"), True)),
        dyn(#(atom("read_concurrency"), True)),
      ])
      Nil
    }
    False -> Nil
  }
  atom("ok")
}

fn conf() -> Dynamic {
  pt_get(atom(conf_key), atom("undefined"))
}

/// conf の map から key を引く。conf が map でない(start 前の `undefined`)か、key が無ければ Error
fn conf_find(key: String) -> Result(Dynamic, Nil) {
  case is_map(conf()) {
    False -> Error(Nil)
    True ->
      case
        decode.run(maps_find(atom(key), conf()), decode.at([1], decode.dynamic))
      {
        Ok(v) -> Ok(v)
        Error(_) -> Error(Nil)
      }
  }
}

@external(erlang, "erlang", "is_map")
fn is_map(d: Dynamic) -> Bool

fn conf_int(key: String) -> Result(Int, Nil) {
  case conf_find(key) {
    Ok(v) ->
      case decode.run(v, decode.int) {
        Ok(n) -> Ok(n)
        Error(_) -> Error(Nil)
      }
    Error(_) -> Error(Nil)
  }
}

/// DDL の口の role か(database と role は bytes)
pub fn is_role(database: Dynamic, role: Dynamic) -> Bool {
  case
    decode.run(database, decode.bit_array),
    decode.run(role, decode.bit_array)
  {
    Ok(db), Ok(r) ->
      case conf_find("role_prefix") {
        Ok(p) ->
          case decode.run(p, decode.bit_array) {
            Ok(prefix) -> r == bit_array.append(prefix, db)
            Error(_) -> False
          }
        Error(_) -> False
      }
    _, _ -> False
  }
}

/// 締め切り(要求の受付から)を DML の接続より延ばす ms。DDL の接続(Lane = ddl)だけ。/sql は文の種類で接続を選ぶので、
/// role では決めない(便 D2a、設計 39 `ddl-route.v0.md` の (2)・(8))
pub fn deadline_extra_ms(lane: Dynamic) -> Int {
  case lane == atom("ddl") {
    True ->
      case conf_int("deadline_ms"), conf_int("base_deadline_ms") {
        Ok(d), Ok(b) -> int.max(0, d - b)
        _, _ -> 0
      }
    False -> 0
  }
}

/// 役の名で選ぶプールの枠の数({database, <DDL の role>} のプール。/v2・TCP の道が今も使う。/sql は使わない)
pub fn pool_size(
  database: Dynamic,
  role: Dynamic,
  default: Dynamic,
) -> Dynamic {
  case is_role(database, role) {
    True -> maps_get2(atom("concurrency"), conf())
    False -> default
  }
}

/// DDL の接続のプール({database, ddl})の枠の数:テナントに 1 本(conf の concurrency、既定 1)
pub fn lane_pool_size() -> Dynamic {
  maps_get3(atom("concurrency"), conf(), dyn(1))
}

/// 接続先:DDL の接続(Lane = ddl)は statement_timeout を長くし、startup に `_dleam.lane=ddl` を足した形(dleam_ffi が組む)。
/// DML の接続は Default(アプリの startup)
pub fn target(lane: Dynamic, default: Dynamic) -> Dynamic {
  case lane == atom("ddl") {
    True -> maps_get3(atom("ddl_target"), conf(), default)
    False -> default
  }
}

/// DDL の接続の startup に足す項(application_name の値の後ろに足す形。dleam_ffi が ddl_target を組む時に使う)。
/// `_dleam.lane=ddl` は前段だけが付ける(client が送れば前段が 08P01、核は項をゲストへ渡さない)
pub fn lane_startup() -> List(Dynamic) {
  [
    dyn(0),
    dyn(binary_to_list("_dleam.lane")),
    dyn(0),
    dyn(binary_to_list("ddl")),
  ]
}

// ---------------------------------------------------------------- 接続ごとの印

/// 新しい接続の確かめの問い(dleam_exec:writable_query/0)の後ろに足す列。テナントの search_path に被せられないよう pg_catalog で名指す
pub fn mode_columns() -> BitArray {
  <<
    "pg_catalog.current_setting('dleam_patchset', true), pg_catalog.current_setting('dleam.wal_rate', true)":utf8,
  >>
}

/// 温まった接続に印が無いときの問い(ETS を捨てた後)
pub fn mode_query() -> BitArray {
  <<"select ":utf8, mode_columns():bits>>
}

/// unguarded:PG の中の上限が効いている(Dleam の build で dleam.wal_rate > 0)。guarded:それ以外(読めない・0・素の PG)
pub fn parse_mode(patchset: Dynamic, rate: Dynamic) -> Mode {
  case decode.run(patchset, decode.bit_array) {
    Ok(p) if p != <<>> ->
      case rate_bytes(rate) {
        Ok(n) if n > 0 -> Unguarded
        _ -> Guarded
      }
    _ -> Guarded
  }
}

/// GUC の byte の表記(SHOW は 8MB・512kB・1000B・0 の形。placeholder は置かれた文字列のまま)
/// 元は `^([0-9]{1,15})\s*(B|kB|MB|GB|TB)?$`(string:trim した後)。正規表現を使わず同じ形を手で読む
fn rate_bytes(value: Dynamic) -> Result(Int, Nil) {
  case decode.run(value, decode.bit_array) {
    Ok(v) -> {
      let #(digits, rest) = take_digits(string_trim(v), <<>>)
      let n = digit_count(digits)
      case n >= 1 && n <= 15 {
        True -> {
          let assert Ok(num) = int.parse(bit_array_to_string(digits))
          case skip_space(rest) {
            <<>> -> Ok(num)
            <<"B">> -> Ok(num)
            <<"kB">> -> Ok(num * 1024)
            <<"MB">> -> Ok(num * 1024 * 1024)
            <<"GB">> -> Ok(num * 1024 * 1024 * 1024)
            <<"TB">> -> Ok(num * 1024 * 1024 * 1024 * 1024)
            _ -> Error(Nil)
          }
        }
        False -> Error(Nil)
      }
    }
    Error(_) -> Error(Nil)
  }
}

@external(erlang, "erlang", "byte_size")
fn digit_count(b: BitArray) -> Int

fn bit_array_to_string(b: BitArray) -> String {
  let assert Ok(s) = bit_array.to_string(b)
  s
}

fn take_digits(bin: BitArray, acc: BitArray) -> #(BitArray, BitArray) {
  case bin {
    <<c, rest:bytes>> if c >= 48 && c <= 57 -> take_digits(rest, <<acc:bits, c>>)
    _ -> #(acc, bin)
  }
}

/// `\s*`(PCRE:空白・\t・\n・\v・\f・\r)
fn skip_space(bin: BitArray) -> BitArray {
  case bin {
    <<c, rest:bytes>>
      if c == 32 || c == 9 || c == 10 || c == 11 || c == 12 || c == 13
    -> skip_space(rest)
    _ -> bin
  }
}

/// 接続の backend の OS pid ごとに覚える。閉じた接続の行は残る(OS pid は使い回される)が、新しい接続は
/// 開いたときに必ず上書きする。数が上限を超えたら全部捨てる(温まった接続は問い直す)
pub fn remember_mode(os_pid: Dynamic, mode: Mode) -> Dynamic {
  case decode.run(os_pid, decode.int) {
    Ok(pid) if pid > 0 -> {
      let _ =
        catch_badarg(fn() {
          // 表が無いと ets:info は undefined を返し、項の順で数より大きい(元の `undefined >= ?MAX_MODES` と同じ)
          let over = case
            decode.run(ets_info_item(atom(table), atom("size")), decode.int)
          {
            Ok(n) -> n >= max_modes
            Error(_) -> True
          }
          case over {
            True -> {
              ets_delete_all(atom(table))
              Nil
            }
            False -> Nil
          }
          ets_insert(atom(table), dyn(#(pid, mode)))
        })
      atom("ok")
    }
    _ -> atom("ok")
  }
}

/// unguarded | guarded | undefined(覚えていない)
pub fn mode(os_pid: Dynamic) -> Mode {
  case catch_badarg(fn() { ets_lookup(atom(table), os_pid) }) {
    Ok(found) ->
      case decode.run(found, decode.list(decode.at([1], decode.dynamic))) {
        Ok([m]) ->
          case m == atom("unguarded"), m == atom("guarded") {
            True, _ -> Unguarded
            _, True -> Guarded
            _, _ -> Undefined
          }
        _ -> Undefined
      }
    Error(_) -> Undefined
  }
}
