# front(BEAM 接続プロキシ: dleam_front)

Neon の `/sql`・`/v2` と同じエンドポイントで受け、1 要求 = 1 プロセスで自ノードの Postgres(素の PG か核 `wbxcore`)に流す BEAM のプロキシ(front)。仕様の全体は [../docs/SPEC.md](../docs/SPEC.md)。ここは運用で見分けの要る所だけを書く。

## 接続が切れた時の扱い(便 M6a)

front は「DB に届かない」兆し(実行中の 57P01〜03・08xxx・切断)を見ると、全テナントのプールを捨ててヘルスチェックを即座に回す(`dleam_probe:distrust/1`、log に `dleam: distrust: flushing every pool (<理由>)`)。核のメモリ監視(核 `host/MEM.md`)が 1 テナントの重さで出す閉じは、これに入れない。

| 受けた物 | HTTP(`/sql`) | `/v2` | 全部のプール |
|---|---|---|---|
| FATAL 53200(核の帳簿の断り・メモリ監視の切断)、COMMIT の前 | その要求の 400(`code` 53200、本文は Postgres の message)。その接続だけ捨てる | 往復が何も commit していなければ FATAL をそのまま client へ、commit しえた往復は 08007 | 捨てない |
| 同、COMMIT の返事を待つ段より後 | 503(結果の分からない COMMIT) | 08007 | 捨てない |
| FATAL 57P01 で DETAIL がメモリ監視の文(`dleam_exec:mem_kill_detail/0`) | 53200 と同じ(`code` は 53200) | 53200 と同じ | 捨てない |
| 他の FATAL 57P01(管理者の停止・primary の替わり)・57P02・57P03・08xxx | 503 | 08007 / 57P01 | **捨てる**(今まで通り) |
| 遊んでいる接続への FATAL 57P05・切断 | 気づかない(接続のプロセスの終わりでその接続を外し、次は新しく繋ぐ) | 遊んでいる session は FATAL をそのまま client へ | 捨てない |
| 借りた直後の 57P05・切断(返事を 1 つも受けていない) | 新しい接続で 1 度だけリトライする(log `dleam: a pooled connection of <db> was closed before the request ran …`) | 往復の中なら FATAL をそのまま client へ | 捨てない |
| 返事を受けた後の 57P05 | 503(リトライしない) | 上と同じ | 捨てない |
| 返事を受けた後の切断(FATAL 無し) | 503(リトライしない) | 08007 | **捨てる**(今まで通り) |

- リトライは「backend がまだ COMMIT に届いていない」時だけ:extended protocol の返事は Sync で書き出され、Sync の ReadyForQuery は Sync の後の COMMIT を読む前に書き出されるので、返事が 1 つも無ければ何も commit していない(文が走っていても取引は session と一緒に流れる)。返事を受けた後(取引の中で文が終わった後)はリトライしない。客が文に `COMMIT` を書いた要求はこの前提の外(front は客の `COMMIT` を断っていない)
- 核の今の 57P01 の道(強制終了フラグを名替えの外の CHECK_FOR_INTERRUPTS が先に拾った形)は、メモリ監視の DETAIL を client へ送らない。front からは他の 57P01 と同じに見え、全部のプールを捨てる(核の側に DETAIL を足す頼みが要る)
- テスト:`test/dleam_mem_close_test.erl`(PG の前に FATAL を差し込む中継を置く)、ミューテーションテストは `test/ci/mem-close-mutants.sh`、本物の核では `test/ci/mem-core-box.sh`(binbox インスタンス)

## 核の認証の断り(28P01・53300・57P03)の扱い(便 K2b・S2d・S2dr2)

/v2・TCP エンドポイントが核へ backend を開く時(`dleam_ws:open_backend/5`)の、1 つの道・1 つのタイムウィンドウ(`open_retry_ms`、8 秒)で数える開け直し。細かい規則は `docs/SPEC.md` の同じ名の項。核への接続の socket は `nodelay = true`(Erlang の既定の false だと、核の宛先が TCP の時に小さい要求が遅延 ACK と Nagle で 40 ms 刻みに遅れうる。自台の核の Unix socket(配備の既定)には Nagle が無く効かない。便 Q5)。

| 核の断り | front |
|---|---|
| FATAL 53300・57P03、socket がまだ無い(econnrefused) | 50 ms から倍にして 1 秒まで間を置いて開け直す(タイムウィンドウ内)。過ぎたら最後の断りを返す |
| 鍵を使った答え(client-final・md5)の後の 28P01、**客の手元の鍵**(password、または session が覚えた鍵)が**前に同じ (database, role) で通った物** | **1 回だけ**間(`auth_retry_ms`、1 秒)を置いて繋ぎ直す。2 回目の 28P01 は返す。タイムウィンドウの外に出るなら繋がず返す |
| 覚えた鍵の塩・回数が R11 と違う(核の偽の交わしの偽の塩か、password の回し)で、その鍵が前に通った物 | 同じ 1 回の繋ぎ直しに載せる。返す時は核と同じ `password authentication failed for user "<role>"`(「回された」と言わない) |
| 覚えた鍵の塩・回数が R11 と違い、記録が無い(`forget_role` で捨てた・寿命切れ) | 繋ぎ直さず front の 28P01「the role's password was changed」 |
| 28P01 で、前に通っていない鍵(初めての客・password の誤入力・回した後の新しい password)・R10 の前の 28P01 | 繋ぎ直さず返す |
| 池の接続の開け(取引の間だけ借りる新しい接続)で、核が startup の後に答えずに閉じた(closed。便 P2) | **1 回だけ** 50 ms 置いて開け直す(タイムウィンドウ内)。2 回目の closed は返す(客には 57P03)。認証の開き・聞き役の開き・開けた後(取引の途中)の切断は開け直さない |
| その他(3D000 など)・replication の session | 待たない |

池の接続の寿命(`pool.max_age_ms`、90 秒)の来る前の裏の開き直し(便 P6、契約 2026-12-10_02):寿命の来た接続を客が借りる時に開き直すと、台が混んだ時は開き直しが秒の単位で遅れ、2 秒に 1 本の客の約 45 本に 1 本がそれを払う(p99)。使い回している接続が 寿命 − 余白(30 秒。寿命の半分までしか食い込まない)に入ったら、**返した後に** session のプロセスが裏のプロセスで新しい接続を開き(`dleam_ws:reopen_run/5`。取引の前の池の開けと同じ道で、P2 の closed の 1 度のやり直しも同じ)、開けたら `dleam_pool` が古い接続と入れ替える(貸し中なら返ってきた時に閉じる)。開く 1 本は台の予算 N(`budget_take/0`。満ちていても他の遊ぶ接続は閉じさせない)とデータベースの枠 `size`(新旧 2 本)に数え、足りなければ開かず従来どおり。開けなかった時は古い接続を寿命まで使い、池は 5 秒裏の開きを止める。寿命を越えた接続は今までどおり客に貸さず、借りる時に開き直す。DDL の接続(遊ばせない)と HTTP の口(`dleam_exec`)は対象外。テストは `test/dleam_pool_reopen_test.erl`(池の時計は `dleam_pool_clock` で止める)、ミューテーションテストは `test/ci/pool-reopen-mutants.sh`。

核は在る DB だけの理由の断り(戻し中など)を無い DB と同じ偽の SCRAM の交わしに落とし、その R11 の塩は role の本物の塩でなく `mock_salt(db, user)`(dleam-core `host/src/authmock.rs`)。なので「前に通った」かは断られた開けの R11 からでなく客の手元の鍵で引く(便 S2dr2)。記録はノード単位で 1 つの表(`dleam_pool` の `dleam_open_passed`):(database, role, 客の手元の鍵の hash)→ 時刻。通った時に `{password, P}` とその開けの SaltedPassword(覚えた鍵の道の照合の鍵)を記録、寿命 `pool.auth_ttl_ms`、`forget_role` で role の分を捨てる。テストは `test/dleam_open_retry_test.erl`(`s2d_*`。見せかけの核の偽の交わしは authmock.rs からコピーし、`s2d_0` が形を確かめる)、ミューテーションテストは `test/ci/s2d-mutants.sh`(K2b の 53300・57P03 のミューテーションテストは `k2b-mutants.sh`)。

## 眠った DB の池を畳む・メモリの読み口(便 Q19f、契約 2026-12-10_02)

- IDLE FOOTPRINT:池(`dleam_pool` の gen_server、DB ごとに `{database, app}` と `{database, ddl}`)は認証が通ると残り続け、借りを捌いた heap を抱えて 5 秒ごとの見回りで起きるだけだった。見回りで、接続も借り手も待ち手も無く最後の借りの頼みから `idle_ms` 経った池は畳む(`retire_if_asleep/3`)。`forget_role` の回数は池の外(`dleam_pool_epochs`)に移した(畳むと 0 に戻り、回す前に認証した session が回した後の遊ぶ生の接続を使い回せるため)
- 読むだけの口:`/var/lib/dleam-front/memory.txt`(`dleam_memdump`、60 秒ごと。env `DLEAM_FRONT_MEMDUMP_MS`)。`alloc <名> mbcs_carriers … mbcs_blocks …` の carriers − blocks が carrier に残った空き。`pools` が池の数、`pgroup` がプロセスの組(`dleam_pool:init/1` が池)
- テストは `test/dleam_pool_asleep_test.erl`・`test/dleam_memdump_test.erl`、ミューテーションテストは `test/ci/pool-asleep-mutants.sh`(4 件)

## 核の往復の印で問いを省く(便 P5r、契約 2026-12-10_02、設計 `light-first/design.v1.md` 5 節)

- 5a:池の接続の startup で `_dleam.rt=1` を送り、核が Z の前に返す印 `dleam.rt`(seq・状態の digest・同期・DU・CPU)を全部の段(startup・頭・往復・遊び・確かめ・やり直し)で客へ渡さずに捨てる(移しの照らしの hash にも入れない)。印が seq +1 で続く接続では頭の統計の起点の問いを送らず、往復の尾は状態の digest が変わった時(状態の問いだけ)と read_only の誤りの時(書ける primary の問いだけ)しか送らない。書いた取引の同期は印の同期の欄で決める(空・下がったなら 08007)。DU・CPU は印の差から置く。印が来ない・続かない接続は、その借りの間は今のとおり全部送る(設計 3.4)
- 5b:同じ session が DISCARD ALL なしで返した接続を池が先に渡し、入れる物が同じなら頭と Parse の差し込みを省く(Parse は帳簿の hash が同じ時だけ省く)。**別の session(または入れる物の違う同じ session)が借りる時は、頭の先に必ず DISCARD ALL を置く**
- 5c:BEAM の空回りを止める(`ERL_FLAGS=+sbwt none +sbwtdcpu none +sbwtdio none`。unit の 3 か所)

テストは `test/dleam_rt_test.erl`(PG の前に核の見せかけを置いて印を作る)、ミューテーションテストは `test/ci/rt-p5r-mutants.sh`。

## DDL は文の種類で接続を選ぶ(便 D2a、契約 2026-12-04_01 r3、設計 39 `ddl-route.v0.md`)

`/sql` は **role でなく文の種類**で接続を選ぶ。確かな DDL(`dleam_sqlkind:has_ddl/1`、文の先頭のキーワード)を 1 文でも含む要求は要求ごと DDL の接続(`dleam_pool` の `{database, ddl}`、テナントに 1 本、`dleam_third:with_ddl/3` のスロット `{ddl, Db}`、startup に `_dleam.lane=ddl`、`ddl.statement_timeout_ms`・`ddl.deadline_ms`)で、無ければ DML のプール(`{database, app}`)。DML の接続に来た DDL(front が先頭のキーワードで見落とした DO の中の CREATE・DROP ほか)を核が実行の前に E2(25001、文言の頭 `DDL cannot join a transaction`)で断れば、`dleam_exec:execute/6` が要求を丸ごと 1 度だけ DDL の接続でリトライする(`meter.request.lane = ddl`)。DDL の接続でも E2 なら 2 度目は流さず 400・`ddl_after_data`。クラスタの DDL キューのタイムアウト(核の 53000、文言の頭 `the cluster's DDL lane is busy`)は 503 + `Retry-After: 60`・`ddl_lane`(`server.gleam` の `postgres_outcome`)。

- テスト(核の代わりは素の PG に置いた event trigger と `dleam_stub.fail`):`test/dleam_sqlkind_test.erl`(先頭のキーワード・文の区切りと、区切りが引用・comment の内に落ちないプロパティテスト。Postgres は要らない)、`test/dleam_ddl_route_test.erl`(素の PG と同期の standby を `DLEAM_TEST_PG_BIN` で立てて、DDL の取引の中の DML が両方の順で通る・上限エラーはリトライしない・DML の 2 本を食わない・E2 の丸ごとのリトライ・DDL の接続はテナントに 1 本で別のテナントは待たない・出口と同時に持てる・DDL の role)、`test/dleam_ddl_verdict_test.gleam`(エラー分類)、`test/dleam_ddl_test.erl`(デッドライン・接続先の値)
- ミューテーションテスト:`test/ci/ddl-route-mutants.sh`(31 件。`mutants-count.sh` の fast に入る)。核の実物の文言・上限・キューとの照合は D3
- /v2・TCP の経路は下の便 D2b で揃えた
- リトライのデッドライン(便 D2b、D2a ゲート 2 の P1-1):E2 のリトライは `dleam_exec:extend_deadline/1` で要求のデッドラインを DDL の接続の値(`ddl.deadline_ms`)まで延ばす(子が親の `limited_wait` に 1 度だけ知らせる)。ノード間・クラスタ間の転送の待ちは延ばしていない

## /v2・TCP の DDL・COPY の接続(便 D2b、設計 39 `ddl-route.v0.md` の (2)・(5))

`dleam_ws` は往復の頭の語(`round_trip_has_ddl/3`。Query の文・Parse の文・名前付きの文は Parse の時の文)で借りる先を選ぶ:確かな DDL があれば DDL の接続(`dleam_pool:checkout_raw/4` の `{database, ddl}`、`dleam_third` の `{ddl, Db}` の種類 conn、startup に `_dleam.lane=ddl` 〈`dleam_hold:startup_extra(lane_ddl)`〉、`statement_timeout` は `ddl.statement_timeout_ms`)、無ければ DML のプール。

- **覚え:**DML の接続の取引の間、往復ごとに client の message の byte(`rt.cin`)と、client へ送った応答の SHA-256・長さ(`rt_hash`。front が足した `$1`・`$N` を除く)を `rec` に積む(`note_round_trip`)。`max_request_bytes` を越えた・取引の外で始まり commit しうる往復を見た取引は覚えを止める
- **移し(`move_start`):**DML の接続の取引に確かな DDL の往復が来た時(front が見た `{pending, …}`)と、DML の接続の核の E2(`e2_caught`。今の往復の送った前の部分 `{partial, …}`)の時。DML の接続を ROLLBACK して返し(`settle`)、DDL の接続を借り(`lease_ddl`。デッドラインは取引の始めから `ddl.deadline_ms`)、覚えた往復を 1 つずつ流して ReadyForQuery ごとに hash と長さを照合する(`replay_message`)。揃えば今の往復を DDL の接続で続ける。照合が済むまで DDL の接続で commit させない(柏木 D2b gate2 P0-1):今の往復を照合する時(照合する長さが 0 でない)、暗黙の取引なら front の `BEGIN` を先に置き(`wrap_begin`)、往復の終わりの ReadyForQuery で front が COMMIT(エラーなら ROLLBACK)を送って client へ I を返す(`implicit_wrap`・`wrap_end`)。今の往復に取引を閉じる文(`round_trip_closes_tx`)があれば移さず 25001
- **揃わない時(`fail_move`):**client へ 25001(`front_e2`。DETAIL の TAG は往復の頭の DDL の語)を返し、取引は front が持つエラー状態(`aborted`。接続を借りず、ROLLBACK・COMMIT まで 25P02、`aborted_message`)。記録は result `limit`・`ddl_after_data`
- DDL の role の TCP の session は `{ddl, Db}` の種類 ddl(出口は 3 本目のスロット Db の種類 exit。同時に持てる)。出口の walsender の接続は startup に `_dleam.lane=exit`。client の `_dleam.` の項目(startup・`options` の `-c`)は 08P01
- エラー分類:`postgres_verdict` にバルクコピーキューのタイムアウト(53000 `the cluster's bulk copy lane is busy` → busy・`bulk_lane`)。記録の CHECK は `infra/meter/dleam_meter.sql` の D2b の節
- テスト:段 `test/ci/ddl_route_v2.sh`(`ddl_route_v2.py`。素の PG に置いた event trigger と COPY の守り〈`dleam_stub.copy_guard()`〉が核の E2 の代わり。試験 1〜11 と 7b・9b・P1-1、1 は TLS と `/v2` の両方、3 は両方の順)、`test/dleam_ddl_verdict_test.gleam`(12、`bulk_lane`)、段 conn-c2 の third(1・2 を新しい形に)、`test/compat/ddl.mjs` の B5〜B8(DDL を含む要求で DDL の接続を見る)
- ミューテーションテスト:`test/ci/ddl-route-v2-mutants.sh`(17 件、段を丸ごと流して対象外が落ちないことも見る。`mutants-count.sh` のインスタンスが必要なスクリプト)、`ddl-route-mutants.sh` に `bulk-marker-off`・`bulk-as-ddl-lane`、`c2-mutants.sh` の `third-by-iface`
- 核の実物(E2 の文言・バルクコピーキュー・`_dleam.lane` を読む側)との照合は D3

## 同じ DB の DDL の間の DML(便 X7、契約 2026-12-08_05)

役員 12-09「先着順。先にDDLが着いたのなら、あとからきたDMLはDDLが終わるまで503。どんなに遅くても1000ms以内にDDLに入る。」
待ちと取り消しは核(dleam-core の X6)が持つ:DDL がクラスタの 1 本を取った後の DML の接続の新しい文と、1000ms を限りに取り消す走っていた文を、`53000`・文言の頭 `dleam: database busy: this database is running DDL` で断る。front は `/sql` でこれを番号と文言の頭で分けて 503 + `Retry-After: 1`(`code` は空、文言は核のまま、retryable。`server.gleam` の `ddl_running_marker`)にし、記録は `busy`・`ddl_running`(`infra/meter/dleam_meter.sql` の X7 の節。front より先に当てる)。`/v2`・TCP は核の ERROR のまま。リトライはしない。テスト:`test/dleam_ddl_verdict_test.gleam`、ミューテーションテスト:`ddl-route-mutants.sh` の `running-marker-off`、記録の CHECK:`infra/meter/test/daily-read.sh` の 1f

核は、DDL が 1000ms 待っても入れない時、ロックを持ったまま client の読みで止まる DML の session を同じ頭の `FATAL 53000` で終わらせる(便 X8)。front はこれを DB に届かない側にしない(`dleam_exec:ddl_evict/2`。全部のプールを捨てず、終わった接続だけを捨てる)。`/sql` は COMMIT を送る前の段なら上と同じ 503 + `Retry-After: 1`・`busy`・`ddl_running`、COMMIT の返事を待つ段より後は結果の分からない COMMIT の 503。`/v2`・TCP は、往復の外(取引の中で client の次の文を待つ間。この終わらせの普段の形で、往復の外の FATAL は元から client へ返して閉じるだけ)と、何も commit していない往復の途中では FATAL をそのまま client へ返して閉じ、commit しえた往復は 08007。どれも distrust しない(往復の途中の分けは `dleam_ws:core_close/2`)。テスト:`test/dleam_mem_close_test.erl` の `ddl_evict` の項、ミューテーションテスト:`mem-close-mutants.sh` の `ddl-evict-off`

## TCP エンドポイントの TLS 前の同時接続と backlog(便 C1、契約 2026-12-09_07)

設定の `tcp` セクションの 2 つの値で、客の TCP エンドポイント(`dleam_pgwire`)が一度に受ける接続数を決める。

- `tcp.pretls_connections`(既定 64):TLS ハンドシェイク前の接続数の上限(ノードごと。数は `dleam_ws_reg` の `pretls`、TLS を張り終えるか接続が終われば返す)。超えた接続は何も返さずに閉じる
- `tcp.backlog`(既定 128):listen の backlog(kernel の `net.core.somaxconn` が上限)

hand(`hand/node/core.sh front`)は両方を、そのノードの dleam-core の接続上限(`/etc/dleam/core.env` の `WBX_MAX_CONNECTIONS`、M は 648)と同じに置く。フェイルオーバー後に全テナントが一斉に再接続する形(ベンチの 600 DB の一斉接続も同じ形)を、front の既定のままだと 65 本目から切ってしまうため(役員 12-09:ベンチのツールは測るだけ、製品が受ける)。`core.env` に行が無いティア(S)は書かず、front の既定のまま。テスト:`test/dleam_pgwire_c1_test.erl`(上限を N にしたエンドポイントに TLS 前の接続を N 本同時に開き、全部が数えに入って閉じられず、全部が TLS を張れる。backlog は `ss` の LISTEN の Send-Q と一致)、ミューテーションテスト `test/ci/pretls-c1-mutants.sh`

## ミューテーションテストの一覧と集計(`test/ci/*-mutants.sh`・`mutants-count.sh`)

ガードのテストが本当にそのガードを捉えているかを、**ガードを 1 つ抜いた build** で見る。抜き方の一覧がミューテーション定義(各 `*-mutants.sh` の `mutants=( … )`)で、集計スクリプトが `test/ci/mutants-count.sh`(契約 2026-12-03_02 K1、C11 の持ち越し)。

### 表の形

1 行 = 1 つのミュータント。`名@@ファイル@@元の字@@替えの字@@対象テスト`(複数行の字も可。`@@` で切る)。

| 欄 | 意味 |
|---|---|
| 名 | ミュータント名(スクリプト内で一意。`mutants-count.sh run` の結果の行の名) |
| ファイル | `front/src/` の下の file(`move-front` は `infra/` の file、`screen-front` は 3 つ組を繰り返す。テストの file を替える壊しは `front/src/` から `../test/<file>` ── `pretls-c1` の `conf-without-limits`) |
| 元の字 | その file に**ちょうど 1 回**ある字。0 回(守りが書き替わって消えた)も 2 回(別の所にも出る)も BROKEN |
| 替えの字 | 元の字を替えて守りを抜いた形 |
| 対象テスト | そのミュータントが**落とすはずのテスト**。実行方法で 3 つの書き方:①テスト番号を引数に渡すスクリプト(c2 以外の `c*`・`conn-c1`・`listen-c3`・`meter-c6`)は表の 5 つ目に番号の正規表現(`^4$`)── 実行するのがそのテストだけなので、落ちれば狙いどおり ②eunit の module を丸ごと実行するスクリプト(`pool-age`・`pool-reopen`・`rt-p5r`・`peer-profile`・`tx-conn`・`xrelay`・`screen-deploy`・`mem-close`・`meter-spill`)は表の外の `declare -A target=([名]='eunit の項の名の正規表現')`。落ちた項が対象に入らなければ WRONG ③段で決まるスクリプト(`idp-sql`・`c2`・`xrelay-route`・`move-front`・`screen-front`)はスクリプトの段が対象 |

対象テストが表に無いミュータントは BROKEN(「何を落とすために抜いたか」を書く)。核の 51 件のミュータント(`break-f<件>` の cargo feature、dleam-core)も同じ 2 欄(ミュータント名・対象テスト)で表にして、同じ結果の言葉で集計する。

### 集計

```
bash test/ci/mutants-count.sh static          # build せずに数える(元の字が 1 回ずつ当たるか・狙いが表にあるか)。数秒。run.sh の段 mutants-static
bash test/ci/mutants-count.sh run fast        # 台を起こさない台本を流し、壊しごとに KILLED / MISSED / BROKEN / WRONG を数える。run.sh の段 mutants-run(env DLEAM_CI_MUTANTS)
bash test/ci/mutants-count.sh run all         # 全部(台 a・b と前段を起こす。binbox の台で数時間)
bash test/ci/mutants-count.sh run '^(c4|c9)$' # 台本の名の正規表現
```

| 言葉 | 意味 | 段 |
|---|---|---|
| KILLED | 対象テストで落ちた(守りを捉えている) | ok |
| MISSED | ガードを抜いても通った(そのガードをテストが捉えていない) | **落とす** |
| BROKEN | ミュータント検証に失敗(元の字が 1 回でない=NOMATCH・build が通らない・対象が表に無い・結果の行が無い) | **落とす** |
| WRONG | 対象と違うテストで落ちた(別の所で落ちている、または対象表が古い) | **落とす** |

結果は `$DLEAM_CI_DIR/mutants-count/<台本>.txt`(スクリプトの出力)と `summary.txt`(スクリプトごとの 1 行:`<台本>: N 件 KILLED a / MISSED b / BROKEN c / WRONG d`)。ミュータントを足す時は、表に 1 行足し、(②なら)`target` に 1 行足して `mutants-count.sh static` を通す。テストは母艦で実行しない(役員 11-28)。binbox インスタンスで。
