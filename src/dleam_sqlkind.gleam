//// 文の頭の語から「確かな DDL か」を読む(契約 2026-12-04_01 の便 D2a、設計 39 `ddl-route.v0.md` の (1)・(2))。
////
//// 種類の正は核(PG の構文木、`GetCommandLogLevel` に REINDEX・VACUUM・ANALYZE を足し、一時の表の CREATE・DROP を外した分け)。
//// 前段は**接続を選ぶためだけに**文の頭の語を読む:確かな DDL を 1 つでも含む取引は DDL の接続へ、ほかは DML の池へ。
//// 確かでない語(DROP・`SELECT … INTO`・DO・CALL・EXECUTE・EXPLAIN)は DDL と読まず、核の E2(接続違い)と
//// 前段の流し直しに任せる(見落としは E2 で吸う。DDL でない物を DDL と読むのは、DDL の 1 本の列に並ぶだけで誤りではない)。
////
//// /sql の口は 1 つの Query の文字列を 1 つの文として読むが、/v2・TCP の simple Query は `;` で区切られた複数の文を持つので、
//// 文の区切り(`split/1`)もここに置く(D2b が使う。/sql に寄せない口)。
////
//// 読み方:
//// - 頭の語:空白・`--` から行末・入れ子の `/* */` を飛ばした最初の語(大文字小文字を区別しない)。先頭の `(` は読み(DML)
//// - CREATE は次の語まで読む:`OR REPLACE`・`GLOBAL`・`LOCAL` を飛ばして TEMP・TEMPORARY なら DML(一時の表は DDL の分けから外す)
//// - 区切り `;`:単引用(`''` の二重)・`E'…'`(`\` の逃げ)・二重引用の名・`$tag$ … $tag$`・`--`・入れ子の `/* */` の中では区切らない

import gleam/bit_array
import gleam/dynamic.{type Dynamic}
import gleam/list

/// 1 つの文の種類:ddl(確かな DDL)| dml(確かな DML・読み)| other(取引の印・SET など、どちらでもない)| unsure(核に任せる)
/// | empty(語が無い:空白と comment だけ)
pub type Kind {
  Ddl
  Dml
  Other
  Unsure
  Empty
}

/// 頭の読み:語が無い | 先頭が `(` | 語(小文字)と残り。next_word は Paren を返さない
type Head {
  NoWord
  OpenParen(rest: BitArray)
  Word(word: BitArray, rest: BitArray)
}

type Marker {
  None
  Paren
}

@external(erlang, "gleam_stdlib", "identity")
fn dyn(a: a) -> Dynamic

pub fn kind(sql: BitArray) -> Kind {
  case head(sql) {
    NoWord -> Empty
    OpenParen(_) -> Dml
    Word(word, rest) -> word_kind(word, rest)
  }
}

/// Sql の中(`;` で区切った各文)に確かな DDL が 1 つでもあるか
pub fn has_ddl(sql: BitArray) -> Bool {
  list.any(split(sql), fn(s) { kind(s) == Ddl })
}

/// 各文の種類(空の文を除く。試し・D2b の借りる先)
pub fn statement_kinds(sql: BitArray) -> List(Kind) {
  list.filter_map(split(sql), fn(s) {
    case kind(s) {
      Empty -> Error(Nil)
      k -> Ok(k)
    }
  })
}

/// 最初の語(小文字)。語が無ければ none、先頭が `(` なら paren(試し)
pub fn head_word(sql: BitArray) -> Dynamic {
  case head(sql) {
    NoWord -> dyn(None)
    OpenParen(_) -> dyn(Paren)
    Word(w, _) -> dyn(w)
  }
}

/// 頭から N 語まで(小文字。空白・comment を飛ばす。語でない字に当たればそこまで)。D2b の移しで取引の印(`ROLLBACK TO`・
/// `PREPARE TRANSACTION`)を読む
pub fn head_words(sql: BitArray, n: Int) -> List(BitArray) {
  head_words_loop(sql, n, [])
}

fn head_words_loop(
  sql: BitArray,
  n: Int,
  acc: List(BitArray),
) -> List(BitArray) {
  case n {
    0 -> list.reverse(acc)
    _ ->
      case next_word(sql) {
        Word(w, rest) if w != <<>> -> head_words_loop(rest, n - 1, [w, ..acc])
        _ -> list.reverse(acc)
      }
  }
}

// ---------------------------------------------------------------- 語の分け

fn word_kind(word: BitArray, rest: BitArray) -> Kind {
  case word {
    // DDL(確か)
    <<"create">> ->
      case create_temp(rest) {
        True -> Dml
        False -> Ddl
      }
    <<"alter">>
    | <<"comment">>
    | <<"grant">>
    | <<"revoke">>
    | <<"security">>
    | <<"refresh">>
    | <<"cluster">>
    | <<"reindex">>
    | <<"vacuum">>
    | <<"analyze">>
    | <<"analyse">>
    | <<"import">>
    | <<"reassign">> -> Ddl
    // DML・読み(確か)
    <<"select">>
    | <<"with">>
    | <<"values">>
    | <<"table">>
    | <<"insert">>
    | <<"update">>
    | <<"delete">>
    | <<"merge">>
    | <<"truncate">>
    | <<"copy">>
    | <<"declare">>
    | <<"fetch">>
    | <<"move">> -> Dml
    // どちらでもない(取引の印・SET・SHOW・LOCK など)
    <<"begin">>
    | <<"start">>
    | <<"commit">>
    | <<"end">>
    | <<"rollback">>
    | <<"abort">>
    | <<"savepoint">>
    | <<"release">>
    | <<"set">>
    | <<"reset">>
    | <<"show">>
    | <<"lock">>
    | <<"discard">>
    | <<"listen">>
    | <<"unlisten">>
    | <<"notify">>
    | <<"prepare">>
    | <<"deallocate">>
    | <<"close">>
    | <<"checkpoint">> -> Other
    // 確かでない(DROP は一時の表か見えない・DO・CALL は中で決まる・EXECUTE・EXPLAIN は中の文の種類)と、知らない語は核に任せる
    _ -> Unsure
  }
}

/// CREATE の後ろ:`OR REPLACE`・`GLOBAL`・`LOCAL` を飛ばして TEMP・TEMPORARY か
fn create_temp(rest: BitArray) -> Bool {
  case next_word(rest) {
    Word(<<"or">>, r1) ->
      case next_word(r1) {
        Word(<<"replace">>, r2) -> create_temp(r2)
        _ -> False
      }
    Word(w, r1) if w == <<"global">> || w == <<"local">> ->
      case next_word(r1) {
        Word(t, _) if t == <<"temp">> || t == <<"temporary">> -> True
        _ -> False
      }
    Word(t, _) if t == <<"temp">> || t == <<"temporary">> -> True
    _ -> False
  }
}

// ---------------------------------------------------------------- 頭の語の読み

fn head(bin: BitArray) -> Head {
  case skip_blank(bin) {
    <<>> -> NoWord
    <<"(", rest:bytes>> -> OpenParen(rest)
    bin1 -> next_word_raw(bin1)
  }
}

fn next_word(bin: BitArray) -> Head {
  case skip_blank(bin) {
    <<>> -> NoWord
    bin1 -> next_word_raw(bin1)
  }
}

/// 語の字:英字・`_`・数字・`$`・多 byte。語は英字か `_` で始まる。それ以外の頭(記号・数字)は語でなく、unsure の語 <<>>
fn next_word_raw(bin: BitArray) -> Head {
  case word_end(bin, 0) {
    0 -> Word(<<>>, bin)
    n -> {
      let assert <<w:bytes-size(n), rest:bytes>> = bin
      Word(lower(w, <<>>), rest)
    }
  }
}

fn word_end(bin: BitArray, n: Int) -> Int {
  case bin {
    <<c, rest:bytes>> ->
      case is_word_char(c) {
        True -> word_end(rest, n + 1)
        False -> n
      }
    _ -> n
  }
}

fn is_word_char(c: Int) -> Bool {
  { c >= 97 && c <= 122 }
  || { c >= 65 && c <= 90 }
  || c == 95
  || { c >= 48 && c <= 57 }
  || c == 36
  || c >= 128
}

fn lower(bin: BitArray, acc: BitArray) -> BitArray {
  case bin {
    <<c, rest:bytes>> -> lower(rest, <<acc:bits, { lower_c(c) }>>)
    _ -> acc
  }
}

fn lower_c(c: Int) -> Int {
  case c >= 65 && c <= 90 {
    True -> c + 32
    False -> c
  }
}

/// 空白・`--` から行末・入れ子の `/* */` を飛ばす。閉じていない `/*` は末尾まで comment
fn skip_blank(bin: BitArray) -> BitArray {
  case bin {
    <<c, rest:bytes>>
      if c == 32 || c == 9 || c == 10 || c == 13 || c == 12 || c == 11
    -> skip_blank(rest)
    <<"--", rest:bytes>> -> skip_blank(line_end(rest))
    <<"/*", rest:bytes>> -> skip_blank(block_end(rest, 1))
    _ -> bin
  }
}

fn line_end(bin: BitArray) -> BitArray {
  case bin {
    <<10, rest:bytes>> -> rest
    <<_, rest:bytes>> -> line_end(rest)
    _ -> <<>>
  }
}

/// 入れ子の深さ Depth の comment の中。閉じた後の残りを返す
fn block_end(bin: BitArray, depth: Int) -> BitArray {
  case bin {
    <<"*/", rest:bytes>> ->
      case depth {
        1 -> rest
        _ -> block_end(rest, depth - 1)
      }
    <<"/*", rest:bytes>> -> block_end(rest, depth + 1)
    <<_, rest:bytes>> -> block_end(rest, depth)
    _ -> <<>>
  }
}

// ---------------------------------------------------------------- 文の区切り

/// `;` で区切った文(`;` は含めない)。語の無い文(空白と comment だけ)は捨てる
pub fn split(sql: BitArray) -> List(BitArray) {
  list.filter(scan(sql, 0, 0, False, []), fn(s) { head(s) != NoWord })
}

/// Whole:全体、Start:今の文の始め、Pos:今見ている位置、Prev:前の字が語の字か(`$` が語の中の `$` か、引用の始めかを分ける)
fn scan(
  whole: BitArray,
  start: Int,
  pos: Int,
  prev: Bool,
  acc: List(BitArray),
) -> List(BitArray) {
  let size = bit_array.byte_size(whole)
  case pos >= size {
    True -> list.reverse([slice(whole, start, pos), ..acc])
    False -> {
      let assert Ok(rest) = bit_array.slice(whole, pos, size - pos)
      case rest {
        <<";", _:bytes>> ->
          scan(whole, pos + 1, pos + 1, False, [slice(whole, start, pos), ..acc])
        <<"--", _:bytes>> ->
          scan(whole, start, skip_to(whole, line_end(rest)), False, acc)
        <<"/*", tail:bytes>> ->
          scan(whole, start, skip_to(whole, block_end(tail, 1)), False, acc)
        <<"'", tail:bytes>> ->
          scan(
            whole,
            start,
            skip_to(whole, quote_end(tail, 39, False)),
            False,
            acc,
          )
        // E'…':`\` が次の 1 字を逃がす(`E'\''`)
        <<e, "'", tail:bytes>> if { e == 69 || e == 101 } && !prev ->
          scan(
            whole,
            start,
            skip_to(whole, quote_end(tail, 39, True)),
            False,
            acc,
          )
        <<"\"", tail:bytes>> ->
          scan(
            whole,
            start,
            skip_to(whole, quote_end(tail, 34, False)),
            False,
            acc,
          )
        <<"$", tail:bytes>> if !prev ->
          case dollar_tag(tail) {
            // $tag$ … $tag$。閉じが無ければ末尾まで
            Ok(#(tag, after)) -> {
              let close = <<"$", tag:bits, "$">>
              scan(
                whole,
                start,
                skip_to(whole, dollar_end(after, close)),
                False,
                acc,
              )
            }
            Error(Nil) -> scan(whole, start, pos + 1, False, acc)
          }
        <<c, _:bytes>> -> scan(whole, start, pos + 1, is_word_char(c), acc)
        _ -> list.reverse([slice(whole, start, pos), ..acc])
      }
    }
  }
}

fn slice(whole: BitArray, start: Int, pos: Int) -> BitArray {
  let assert Ok(s) = bit_array.slice(whole, start, pos - start)
  s
}

/// Rest(Whole の Pos から始まる残り)を飛ばした後の、Whole の中の位置。Remaining は飛ばした後に残った binary
fn skip_to(whole: BitArray, remaining: BitArray) -> Int {
  bit_array.byte_size(whole) - bit_array.byte_size(remaining)
}

/// 引用の中(開きの引用符の後)。Q の 2 つ並びは引用の字、Escapes なら `\` が次の 1 字を逃がす。閉じた後の残りを返す
fn quote_end(bin: BitArray, q: Int, esc: Bool) -> BitArray {
  case bin {
    <<c1, c2, rest:bytes>> if c1 == q && c2 == q -> quote_end(rest, q, esc)
    <<c, rest:bytes>> if c == q -> rest
    <<92, _, rest:bytes>> if esc -> quote_end(rest, q, esc)
    <<_, rest:bytes>> -> quote_end(rest, q, esc)
    _ -> <<>>
  }
}

/// `$` の後ろ:`tag$`(tag は空か、英字・`_`・多 byte で始まる語の字の並び)。`$1` のような数字は引数で、引用でない
fn dollar_tag(bin: BitArray) -> Result(#(BitArray, BitArray), Nil) {
  case bin {
    <<"$", rest:bytes>> -> Ok(#(<<>>, rest))
    <<c, _:bytes>>
      if { c >= 97 && c <= 122 } || { c >= 65 && c <= 90 } || c == 95 || c >= 128
    -> tag_end(bin, bin, 0)
    _ -> Error(Nil)
  }
}

fn tag_end(
  whole: BitArray,
  cur: BitArray,
  n: Int,
) -> Result(#(BitArray, BitArray), Nil) {
  case cur {
    <<c, rest:bytes>> ->
      case c == 36 && n > 0 {
        True -> {
          let assert <<tag:bytes-size(n), 36, after:bytes>> = whole
          Ok(#(tag, after))
        }
        False ->
          case is_word_char(c) && c != 36 {
            True -> tag_end(whole, rest, n + 1)
            False -> Error(Nil)
          }
      }
    _ -> Error(Nil)
  }
}

/// 閉じの `$tag$` まで飛ばす。無ければ末尾
fn dollar_end(bin: BitArray, close: BitArray) -> BitArray {
  let n = bit_array.byte_size(close)
  case bin {
    <<head:bytes-size(n), rest:bytes>> if head == close -> rest
    <<_, rest:bytes>> -> dollar_end(rest, close)
    _ -> <<>>
  }
}
