# Neon の `/sql` の応答の見本

2026-10-13 に鷹野[PDM]が、索引 DB(Neon、PG 18、pooler の endpoint)へ curl で取った実物。要求の header は driver と同じ `Neon-Raw-Text-Output: true` と `Neon-Array-Mode: true`。`*.json` は応答の本文、`*.headers` は応答の header(要求の header と接続文字列は含めていない)。

- `select1`:単文の最小
- `types`:int4・text・timestamptz・date・bool・null・jsonb・numeric・int4[]・bytea を params 付きで
- `error`:無い表(42P01、400)
- `two_stmt`:1 つの query に文 2 つ(400)
- `tx`:非対話の transaction、`Neon-Batch-Read-Only: true`・`Neon-Batch-Isolation-Level: RepeatableRead`
- `tx_ro_write`:read-only の transaction で書く(400)
- `docs_count`:実在の表の count

CI から Neon を叩かない。足りない見本が要れば、results に「何をどの header で」と書けば鷹野が取る。

## 追加の 9 つ(2026-10-13、便 1 r1 の「足りない見本」に答えて)

- `table_cols`:表の列(`documents.path`)の `tableID`・`columnID`
- `bad_password`:password だけを違えた接続文字列(400、`code` は空、`severity` も空、`neon:retryable: true`、文言の引用符は単引用)
- `bad_isolation`:`Neon-Batch-Isolation-Level: Snapshot`
- `types_parsed`:`types` と同じ文を `Neon-Raw-Text-Output: false`・`Neon-Array-Mode: true` で
- `types_noheader`:Raw-Text と Array-Mode の header を両方付けない
- `object_rows`:`Neon-Array-Mode: false` で列名の重なる `select 1 as one, 2 as one`
- `tx_no_rows`:transaction で `create temp table` と `select 1`
- `tx_deferrable`:`Neon-Batch-Deferrable: true`・`Read-Only: true`・`Serializable` の応答の header
- `empty_query`:空の文
