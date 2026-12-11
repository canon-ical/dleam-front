//// 前段から Postgres へ:結果は text 形式のまま受ける(dleam_pg_text.erl)。型は解かない。

import gleam/option.{type Option}

/// RowDescription の 1 列
pub type Column {
  Column(
    name: String,
    table_oid: Int,
    attnum: Int,
    type_oid: Int,
    size: Int,
    modifier: Int,
  )
}

/// 1 文の結果。行の値は Postgres の text 出力そのもの、NULL は None
pub type StatementResult {
  StatementResult(
    columns: List(Column),
    rows: List(List(Option(String))),
    tag: String,
  )
}

/// Postgres の ErrorResponse(Neon の 400 の本文と同じ項目)
pub type PgError {
  PgError(
    message: String,
    code: String,
    detail: Option(String),
    hint: Option(String),
    position: Option(String),
    internal_position: Option(String),
    internal_query: Option(String),
    severity: String,
    where_: Option(String),
    table: Option(String),
    column: Option(String),
    schema: Option(String),
    data_type: Option(String),
    constraint: Option(String),
    file: Option(String),
    line: Option(String),
    routine: Option(String),
  )
}

pub type ExecError {
  /// Postgres が返したエラー → 400
  Postgres(PgError)
  /// 前段が組む 400(Postgres の項目を持たない。Neon の認証の失敗と同じ形、`code` は空)
  Front(message: String, retryable: Bool)
  /// テナントの同時実行の枠が空かなかった → 503
  Busy
  /// DB に届かない・書ける primary でなくなった・接続が切れた・COMMIT が 2 か所に在るか分からない → 503
  Unavailable(reason: String)
  /// 応答の byte(DataRow の合計)が上限を超えて、受けるのを止めた → 400 / 54000。bytes は止めた時点までの合計
  ResponseTooLarge(bytes: Int)
  /// 要求に配った台の WAL が 1 要求の上限を超え、見張りが cancel した → 400 / 54000。
  /// 取引は巻き戻っている。bytes は見張りが cancel を送った時点に配っていた合計
  WalLimit(bytes: Int)
  /// テナントが書き込みの速さの枠を使い切っている(認証の後に見る)→ 実行せずに 503 + Retry-After(秒)
  Throttled(retry_after: Int)
  /// DDL の口の role で、その database に PG の中の速さの上限が効いていない(認証の後に見る)→ 実行せずに 400
  DdlUnavailable
}

/// 文と引数(NULL は None)。begin が Some なら非対話の transaction
@external(erlang, "dleam_exec", "execute")
pub fn execute(
  database: String,
  role: String,
  password: String,
  statements: List(#(String, List(Option(String)))),
  begin: Option(String),
) -> Result(List(StatementResult), ExecError)
