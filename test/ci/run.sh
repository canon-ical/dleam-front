#!/usr/bin/env bash
# 前段の CI の全部(.forgejo/workflows/front.yml が呼ぶ。手元でも同じに流せる)。
#
# 1. Gleam の単体試験と書式、erlang-shipment
# 2. Postgres 18 + pgvector の primary(a)・streaming の standby(b)・monitor の stub(w)と前段 2 つを起こす
# 3. Neon の見本 16 と突き合わせる(fixtures.mjs、2 つは意図して違える)
# 4. 本物の @neondatabase/serverless 1.1.0 と 1.0.2 で現物の文を流す(drivers.mjs)
# 5. yumemi-bench の neonshim の smoke を前段に向ける(smoke.sh)
# 6. 上限と計量の記録(limits.mjs。front-a を設定を替えて起こし直す)と、台の WAL の上限(write.mjs)と、
#    台の CPU の内訳の採取(sampler.sh)
#    DDL の口と、前段の WAL の守りの持ち替え(ddl.mjs。素の PGDG の台と、Dleam の build の台 ── 後者は env DLEAM_DDL_PG_DEBS
#    に pg/build.sh の deb の dir を渡す。無ければその段は SKIP と出して通す。port は ports.sh の base+81・82・91:DLEAM_DDL_PORT_D / _S / DLEAM_DDL_FRONT)
# 7. primary の判定表(昇格・同期の受け手を空にする・monitor の stub。台を壊す、primary.mjs)
# 8. 重いテナント(暴走)と軽いテナントを同時に流す(isolation.sh。台を CPU を絞って立て直すので最後)
# ws. 対話の取引の口(/v2、便 dleam-ws。primary の前に流す):本番の build で patch の確かめが外せないこと(ws-prod-guard)、
#    本物の driver 1.1.0・1.0.2 の Pool + Kysely の e2e(ws-*)、約束(08007・切り替え・回送)、上限、計量、workerd の 1 本、
#    昇格(ws-failover。台を作り直して壊すので isolation の後)。
#    DLEAM_PG_DEBS(dleam-synccommit を含む Dleam の build の deb の dir)を渡せば、台をその build で起こし
#    (dleam.protect_synchronous_commit = on)、42501 の段まで流す。無ければ素の PGDG の台で、patch の確かめを外した
#    試験の build(build/erlang-shipment-ws-test、front/testbuild/ の module を足した写し)を使い、patch の要る段は skip と出す
# roles-script・roles-front. role の発行(便 roles、契約 2026-11-20_03):infra/test/tenant-role.sh(台本・台帳・型の権限・CONNECT の守り・
#    移し。使い捨てのクラスタ)と roles-front.sh(前段の枠を database で 1 つ・接続 2 本・回した時の forget。smoke の後)
# screen-front. Dleam App の画面の口(便 front、契約 2026-11-20_03、screen-front.sh):前段 a・b を画面の口つきで起こし直し、2 テナント・3 role で
#    鍵の道・IdP の道・拒否(登録に無い指紋・他の DB・別の画面の指紋・本文の直送・署名と期限・結ばれていない role・持ち主の role・外された主体)・
#    版と 24 時間・外し・回し(預かった鍵の置き替え・2 台への forget・暗号の鍵の rekey)・接続(53300 の打ち直し)を通す。本物の dleam-app-check が要る
#    (app/check を cargo build --release。無ければこの段が build する)。壊した build で落ちることは screen-front-mutants.sh(手で流す)
# idp-sql. IdP の token で SQL を流す口(契約 2026-11-20_06 remote 便、idp-sql.sh)。screen-front の後
# tcp. TCP の口(PostgreSQL の wire + TLS、便 dleam-f1-front-tcp、tcp.sh):素の PGDG 18 の psql・libpq で SSLRequest と
#    direct の TLS、TLS 無し・物理の流し・出口でない role の断り、出口の role の CREATE SUBSCRIPTION(台 a を wal_level =
#    logical で起こし直し、終わりに戻す。ws の段の後)
# reserved. 予約名の database・role(便 dleam-front-reserved):HTTP の口と /v2 の両方で、認証の前に 28000 で断り、
#    Postgres に接続が 1 本も行かない(台 a の log で見る)。テナントの正しい組と DDL の口の role は今のまま(ws の段の後)
# route. 経路表と柵(便 dleam-r1-route、route.sh):2 つ目のクラスタ c2 と経路表の DO(wrangler dev)を起こし、名の予約・
#    押し出し・クラスタの間の 1 段の転送(mTLS)・host の id・柵と付け替え・段 0 の移しの窓・表が引けない間を試し、
#    /v2 と TCP の口の session のクラスタの間の継ぎ(便 x-relay、印 DLEAM-XR1。壊した build は xrelay-mutants.sh と xrelay-route-mutants.sh)・往復の上乗せを測る。終われば c2 と DO を止め、c1 の前段を route の節なしで起こし直す(reserved の後)
#
# stop-fatal・stop-fatal-break. 前段の止めの FATAL(便 E1、stop_fatal.mjs):SIGTERM で遊ぶ session は 57P01・往復中は 08007 を受けて閉じ、TLS の前で黙る
#    TCP の接続は止めで閉じ、止めの間の新しい上がりは FATAL(TCP と、101 の後の /v2。t24 の classifyWire で wire_switch)、HTTP は前段の 503、前段の process は
#    終わる。直しを 1 つずつ抜いた build(止めの合図・/v2 を 503 に戻す・TLS の前の読みが合図で抜けない)で落ちることは stop-fatal-break.sh(k2b-log の後)
#
# mutants-static・mutants-run. 壊しの表(*-mutants.sh)の当たりを数える段(契約 2026-12-03_02 K1、中身は mutants-count.sh と README の「壊しの表と数え」)。
#    static は元の字が 1 回ずつ当たるか・狙いの試しが表にあるか(数秒、npm-ci の後)。run は DLEAM_CI_MUTANTS(fast | all | 台本の名の正規表現)の時だけ最後に、
#    壊しごとに狙った試しで落ちたかを数え、MISSED・BROKEN・WRONG があれば落とす
#
# 各段の出力は $DLEAM_CI_DIR/logs/<段>.txt。失敗した段の末尾を出して止まる。
# DLEAM_CI_SKIP='^(primary|isolation)$' のように段の名の正規表現を渡すと、その段を skip と出して飛ばす。
#
# 続きの流し(便 dleam-flaky-infra):手で流す runner は 1 回の前景が締め切り(570 秒)で切られる。負荷で段が延びると段の途中で
# 切れて、それまで通った段を次の回に流し直す(締め切りを延ばすか段を手で割るしか無かった)。DLEAM_CI_RESUME=<file> を渡すと、
# 通った段の名をその file に足し、次の回はそれを「done」と出して飛ばす。台と前段を起こす段(cluster-up と前段の起こし直し)は
# 毎回流す(切られた回の EXIT の trap が台を止める)。切られた(TERM・INT)段は「CUT」と出し、その段が起こした子を印で拾って消し、
# rc 124 で終わる。同じ file で打ち直すと、通っていない段から続く。全部通れば file に「all」を足す
#   DLEAM_CI_RESUME=$DLEAM_CI_DIR/done timeout 570 test/ci/run.sh   # rc 124 なら同じ行を打ち直す
set -euo pipefail
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# 試しの台の port(61000〜65535 の内。ports.sh)
. "$here/ports.sh"
front_dir=$(cd "$here/../.." && pwd)
export DLEAM_CI_DIR=${DLEAM_CI_DIR:-$front_dir/.ci}
# 前段の port は DLEAM_FRONT_A / _B の 1 か所で替える(node の試験は FRONT_A / FRONT_B / FRONT_URL で読む)。
# 他の作業木の CI と同時に流すときは DLEAM_CI_PORT_BASE を替える(ports.sh。台・前段・TCP の口・route などの port がまとめて動く)
export FRONT_A=${FRONT_A:-$DLEAM_FRONT_A} FRONT_B=${FRONT_B:-$DLEAM_FRONT_B}
export DLEAM_FRONT_A=$FRONT_A DLEAM_FRONT_B=$FRONT_B FRONT_URL=${FRONT_URL:-http://127.0.0.1:$FRONT_A/sql}
logs=$DLEAM_CI_DIR/logs
resume=${DLEAM_CI_RESUME:-}
if [[ -n $resume && -s $resume ]]; then
  mkdir -p "$logs"
  ! grep -qx all "$resume" || { echo "all stages passed (前の回で。$resume を消せば初めから)"; exit 0; }
else
  rm -rf "$logs"; mkdir -p "$logs"
  [[ -z $resume ]] || : > "$resume"
fi
# 段の子は印 DLEAM_TEST_RUN で拾う(切られた段の子を消す)。flock の鍵の fd は子に渡さない
# shellcheck source=../../../infra/test/lib-reap.sh
. "$here/../../../infra/test/lib-reap.sh"
reap_init "$DLEAM_CI_DIR/run.$$"
always='^(cluster-up|ws-fronts-test-build|ws-fronts-prod-build)$'   # 続きの流しでも毎回流す段(台と前段の起こし)
cur='' cur_pid='' cur_start=''
cut() {
  trap - TERM INT
  if [[ -n $cur_pid ]]; then
    kill -TERM "$cur_pid" 2>/dev/null || true
    echo "CUT  $cur ($((SECONDS - cur_start)) s、締め切りで切れた。落ちた項 $(grep -cE '^(FAIL|not ok)' "$logs/$cur.txt" 2>/dev/null || true) ── $logs/$cur.txt)"
  fi
  reap_kill '^postgres$'   # 台は EXIT の trap が止める(その後に残りを消す)
  [[ -z $resume ]] || echo "続き:同じ DLEAM_CI_RESUME=$resume で打ち直す(通った段 $(grep -cvx all "$resume") 個)"
  exit 124
}
trap cut TERM INT

stage() { # stage <name> <command...>
  local name=$1; shift
  # DLEAM_CI_SKIP(段の名の正規表現)に当たる段は流さず skip と出す(長い CI を前景で 2 回に割って流すため)
  if [[ -n ${DLEAM_CI_SKIP:-} && $name =~ $DLEAM_CI_SKIP ]]; then echo "skip $name (DLEAM_CI_SKIP)"; return 0; fi
  if [[ -n $resume && ! $name =~ $always ]] && grep -qx -- "$name" "$resume"; then echo "done $name (前の回で通った)"; return 0; fi
  local start=$SECONDS rc=0
  # 段は子で流して wait で待つ(前景の子を待つ間は bash が TERM の trap を動かさない)
  cur=$name cur_start=$start
  "$@" > "$logs/$name.txt" 2>&1 &
  cur_pid=$!
  wait "$cur_pid" || rc=$?
  cur='' cur_pid=''
  if [[ $rc = 0 ]]; then
    echo "ok   $name ($((SECONDS - start)) s) ── $(tail -n 1 "$logs/$name.txt")"
    [[ -z $resume ]] || echo "$name" >> "$resume"
  else
    echo "FAIL $name ($((SECONDS - start)) s) ── $logs/$name.txt"
    tail -n 40 "$logs/$name.txt"
    exit 1
  fi
}

# 対話の口の段の台:Dleam の build の deb があれば root なしで展開して使う(pg/ci/run.sh と同じ形)
ws_patched=
if [[ -n ${DLEAM_PG_DEBS:-} ]]; then
  dleam_pg=$DLEAM_CI_DIR/dleam-pg
  rm -rf "$dleam_pg"; mkdir -p "$dleam_pg"
  for p in postgresql-18 postgresql-client-18 libpq5; do
    d=$(ls "$DLEAM_PG_DEBS/${p}_"*.deb 2>/dev/null | head -n1) || true
    [[ -n $d ]] || { echo "FAIL dleam-pg ── $p の deb が $DLEAM_PG_DEBS に無い"; exit 1; }
    dpkg-deb -x "$d" "$dleam_pg"
  done
  export PG_BIN=$dleam_pg/usr/lib/postgresql/18/bin
  export LD_LIBRARY_PATH=$dleam_pg/usr/lib/x86_64-linux-gnu${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}
  export DLEAM_CI_PG_CONF_EXTRA="dleam.protect_synchronous_commit = on"
  ws_patched=--patched
fi

cd "$front_dir"
# 検査の部品 dleam-app-check(Rust、libclang と C compiler が要る)を build する。**gleam-test より前**:単体試験の検査の process の 2 本
# (check_runner_test_・check_concurrency_cap_test_)は binary が要り、無い台では落ちる(前は黙って 0 本になり、新しい台では build 済みの台より 2 本少ないまま通った)
check_bin=${DLEAM_CHECK_BIN:-$front_dir/../app/check/target/release/dleam-app-check}
export DLEAM_CHECK_BIN=$check_bin
stage screen-check-build bash -c "[[ -x '$check_bin' ]] || (cd '$front_dir/../app/check' && cargo build --release --locked --bin dleam-app-check) && echo '$check_bin'"
stage gleam-test gleam test
stage gleam-format gleam format --check src test
stage shipment gleam export erlang-shipment
stage npm-ci bash -c "cd '$front_dir/test/compat' && npm ci --no-audit --no-fund"
# 壊しの表の当たり(契約 2026-12-03_02 K1 #3、C11 の持ち越し):全部の表(*-mutants.sh)の元の字が src に 1 回ずつ当たるか(NOMATCH・2 回当たりは BROKEN)、
# 狙いの試しが表にあるか。build も台も要らない(数秒)。落ちるかを流して数える段は最後の mutants-run
stage mutants-static "$here/mutants-count.sh" static

trap '"$here/dleam-cluster.sh" down >/dev/null 2>&1 || true; "$here/cluster.sh" down >/dev/null 2>&1 || true; reap_kill' EXIT
stage cluster-up "$here/cluster.sh" up
stage fixtures node "$front_dir/test/compat/fixtures.mjs"
stage drivers-1.1.0 node "$front_dir/test/compat/drivers.mjs" 1.1.0
stage drivers-1.0.2 node "$front_dir/test/compat/drivers.mjs" 1.0.2
stage smoke "$here/smoke.sh"
# role の発行(契約 2026-11-20_03 roles 便)。roles-script:台本・台帳・CONNECT の守り・移しの試し(使い捨てのクラスタ、PG_BIN の PG。
# CONNECT の守りは基盤の database を足して外し忘れると落ちる)。roles-front:前段の枠が database ごとに 1 つ(3 つの role で
# 同時実行 2 本・backend 2 本)と、回した・取り消した時に古い鍵がすぐ通らないこと
stage roles-script "$front_dir/../infra/test/tenant-role.sh"
stage roles-front "$here/roles-front.sh"
# 画面の口(契約 2026-11-20_03 front 便)。検査の部品 dleam-app-check は上(gleam-test の前)で build 済み。前段を画面の口つきで通す
stage screen-front "$here/screen-front.sh"
# IdP の token で SQL を流す口 /idp/sql(契約 2026-11-20_06 remote 便、idp-sql.sh):2 テナント・2 role・3 主体の分離、上限(500 行・32 KiB)、explain の ROLLBACK、
# cost、計量の principal・client、/screen/access の dleam-front+jwt。壊した build で落ちることは idp-sql-mutants.sh(手で流す)
stage idp-sql "$here/idp-sql.sh"
stage limits node "$front_dir/test/compat/limits.mjs"
stage write node "$front_dir/test/compat/write.mjs"
# ddl の A は台 a が素の PGDG であることを確かめる段(dleam_patchset が無い・dleam.wal_rate を信じない)なので、
# 台 a を Dleam の build で起こしたときは流さない。Dleam の build の側(B)は素の台の流しに DLEAM_DDL_PG_DEBS を渡して流す
if [[ -n $ws_patched ]]; then
  echo "skip ddl (DLEAM_PG_DEBS: A は素の PGDG の台 a の段。B は素の台の流しで DLEAM_DDL_PG_DEBS を渡して流す)"
else
  stage ddl node "$front_dir/test/compat/ddl.mjs"
fi
stage sampler "$here/sampler.sh"
# 便 C6(契約 2026-12-01_09):計量の書き手(締め切りで CancelRequest・書き手の backend 1 本・flush_rows ごとに割る)と
# meter.conn_sample の新しい列。壊した build で落ちることは meter-c6-mutants.sh(手で流す。cluster-up の後)
stage meter-c6 node "$front_dir/test/compat/meter_c6.mjs"
# ---- 対話の口(/v2)
fronts() { "$here/cluster.sh" front a stop; "$here/cluster.sh" front b stop; "$here/cluster.sh" front a start; "$here/cluster.sh" front b start; }
ws_test_build=$front_dir/build/erlang-shipment-ws-test
stage ws-test-build bash -c "rm -rf '$ws_test_build' && cp -r '$front_dir/build/erlang-shipment' '$ws_test_build' \
  && erlc -o '$ws_test_build/dleam_front/ebin' '$front_dir/testbuild/dleam_ws_unpatched.erl' && echo '$ws_test_build'"
stage ws-prod-guard node "$front_dir/test/compat/ws_guard.mjs" "$front_dir/build/erlang-shipment" $ws_patched
if [[ -z $ws_patched ]]; then
  echo "note ws: the Postgres build lacks dleam-synccommit; the interactive stages run on the test build (patch check bypassed)"
  export DLEAM_CI_SHIPMENT=$ws_test_build
  stage ws-fronts-test-build fronts
fi
stage ws-1.1.0 node "$front_dir/test/compat/ws.mjs" 1.1.0
stage ws-1.0.2 node "$front_dir/test/compat/ws.mjs" 1.0.2
stage ws-primary node "$front_dir/test/compat/ws_primary.mjs" $ws_patched
stage ws-limits node "$front_dir/test/compat/ws_limits.mjs"
stage ws-meter node "$front_dir/test/compat/ws_meter.mjs" "$logs/ws-meter-table.md"
# 便 C1(契約 2026-12-01_09):取引の間だけ核の接続を借りる形(遊ぶ session は核の接続を持たない・作り直し・断り・台の予算)。
# 壊した build で落ちることは conn-c1-mutants.sh(手で流す。cluster-up の後)
stage ws-conn node "$front_dir/test/compat/ws_conn.mjs"
# 便 C3(契約 2026-12-01_09):LISTEN の聞き役と配り(試し 1〜6。7 は ws-1.1.0 の LISTEN / NOTIFY と 3,000 通)。
# 壊した build で落ちることは listen-c3-mutants.sh(手で流す。cluster-up の後)
stage ws-listen node "$front_dir/test/compat/ws_listen.mjs"
# 便 C4(契約 2026-12-01_09、設計 D1 4.1 節):前段の核の接続を 1 つの予算 N に(予算の漏れ・N を核の dleam.front_conn_budget から・
# 認証の backend も N に・認証の前の枠は待つ・池は追い出しを待たない)。試し 1〜8(8 は ○ でない)。
# 壊した build で落ちることは c4-mutants.sh(手で流す。cluster-up の後)
stage ws-c4 node "$front_dir/test/compat/ws_c4.mjs"
# 便 C5(契約 2026-12-01_09、設計 D1 4.2 節):判定の替わりで遊ぶ session を閉じない(Primary(Other) だけ全部閉じる)・借りる時に
# 判定を見て待ち、戻らなければ ERROR 57P03・開けない理由が締め切りなら池を捨てない。試し 1〜4(偽の観測を rpc で置く)。
# 壊した build で落ちることは c5-mutants.sh(手で流す。cluster-up の後)。試し 5(内の接続の _dleam.hold)は核の台の cx-core-box.sh の段 h
stage ws-c5 node "$front_dir/test/compat/ws_c5.mjs"
# 便 C7(契約 2026-12-01_09、設計 D2 3.4 節):見張りの往復中の猶予(probe.stall_ms)と往復の時間の数え(dleam_probe:stats/0・
# notice)。試し 1〜4(問いを前段の rpc で pg_sleep を噛ませて遅らせる。3 は台 a の Postgres を止めて起こし直す)。
# 壊した build で落ちることは c7-mutants.sh(手で流す。cluster-up の後)
stage ws-c7 node "$front_dir/test/compat/ws_c7.mjs"
# 便 C9(契約 2026-12-01_09、設計 D2 1.5・2.4 節):認証の道の問いを 2 つに(stats_baseline・DISCARD ALL を流さない)・核の接続の閉じは
# 核が閉じるのを limits.drain_ms まで待ってから N の 1 本を返す。試し 1〜6。壊した build で落ちることは c9-mutants.sh(手で流す)
stage ws-c9 node "$front_dir/test/compat/ws_c9.mjs"
# 便 K2b(契約 2026-12-03_02 の #8):前段の log の formatter が {形, 引数} を展開する。ここまでの前段 a・b の log に、展開されない形
# (`#("dleam: ... ~b", [..])`)が無く、起きる時の 1 行(dleam_logfmt:install が {形, 引数} で出す)が展開された形で在る。
# dleam_front.gleam の install_log_format の呼びを抜いた build では行が無く落ちる(unit の壊しは k2b-mutants.sh。この段の壊しは job.sh logmut)
stage k2b-log bash -c "cd '$DLEAM_CI_DIR' && ! grep -aEh '(EROR|WARN|NTCE|INFO).{0,12} #\\(\"' front-a.log front-b.log \
  && grep -aq 'dleam front: the log formatter expands {format, args} (dleam_logfmt)' front-a.log \
  && grep -aq 'dleam front: the log formatter expands {format, args} (dleam_logfmt)' front-b.log"
# 便 E1(契約 2026-12-04_01):前段の止めの FATAL。遊ぶ session と往復中の session を持たせたまま前段 a に SIGTERM を送り、57P01・08007 を受けて
# 閉じる・TLS の前で黙る TCP の接続が閉じる・止めの間の新しい上がり(TCP と /v2 は FATAL ── /v2 は 101 の後、HTTP は前段の 503)・前段の process が
# 終わる。前段 a を TCP の口つきで起こし直し、終わりに既定の設定で起こし直す。壊した build(止めの合図を抜く・/v2 を 503 に戻す・TLS の前の読みが
# 合図で抜けない)で落ちることは段 stop-fatal-break(stop-fatal-break.sh。gleam の壊しは src を替えて build し、終わりに戻して build し直す)
stage stop-fatal node "$front_dir/test/compat/stop_fatal.mjs"
stage stop-fatal-break "$here/stop-fatal-break.sh"
# 試し 12 の突き合わせ:/v2 の取引も借りて返す形で流し、前段の DU(pages・wal_bytes・wal_fpi)が EXPLAIN から手で数えた DU と合う
# (壊した build で落ちることは du-mutants.sh)
stage du node "$front_dir/test/compat/du.mjs"
stage tcp "$here/tcp.sh"
# 便 C2(契約 2026-12-01_09):3 本目の枠(DDL・dump・出口)と DDL の role の TCP の session(COPY・pg_dump・advisory lock・締め切り・
# _dleam.hold・同期の確かめ)。壊した build で落ちることは c2-mutants.sh(手で流す。cluster-up の後)
stage conn-c2 "$here/conn_c2.sh"
stage reserved node "$front_dir/test/compat/reserved.mjs"
stage route "$here/route.sh"
stage ws-workerd "$here/ws_workerd.sh"
if [[ -z $ws_patched ]]; then
  unset DLEAM_CI_SHIPMENT
  stage ws-fronts-prod-build fronts
fi
# 便 C4 の試し 4 を本番の build で(素の PG では対話の口が閉じるので、session を開かない N の替わりだけ)
stage ws-c4-prod node "$front_dir/test/compat/ws_c4.mjs" '^4p$'
stage primary node "$front_dir/test/compat/primary.mjs"
stage isolation "$front_dir/test/limits/isolation.sh"
# 対話の口の昇格(台を作り直して壊すので最後。素の PG の台では試験の build で)
if [[ -z $ws_patched ]]; then export DLEAM_CI_SHIPMENT=$ws_test_build; fi
stage ws-failover node "$front_dir/test/compat/ws_failover.mjs"
# 壊しの表を流して、壊しごとに「狙った試しで落ちたか」を数える(KILLED / MISSED / BROKEN / WRONG。MISSED・BROKEN・WRONG があれば段を落とす)。
# 台本は前段の src を壊して build し直すので全部の段の後。env DLEAM_CI_MUTANTS が fast(台を起こさない台本)・all(全部。台 a・b を起こし直す)・台本の名の
# 正規表現。無ければ飛ばす(skip と出す)。中身は mutants-count.sh と README の「壊しの表と数え」
if [[ -n ${DLEAM_CI_MUTANTS:-} ]]; then
  stage mutants-run "$here/mutants-count.sh" run "$DLEAM_CI_MUTANTS"
else
  echo "skip mutants-run (DLEAM_CI_MUTANTS が無い。fast | all | 台本の名の正規表現)"
fi
[[ -z $resume ]] || echo all >> "$resume"
echo "all stages passed (logs: $logs)"
