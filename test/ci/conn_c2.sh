#!/usr/bin/env bash
# 段 conn-c2(契約 2026-12-01_09 の便 C2、設計 D0 v0 の 4 節・8 節 C2 の試し):3 本目の枠(DDL・dump・出口)と、DDL の role の
# TCP の session。run.sh の tcp の段の後(試験の build。素の PG の台は DDL の role を test build だけが開く)。
#
# 1. ○ DDL の role の TCP の session が開いている間、2 本目の DDL の session と /sql の DDL を含む要求は待って 53300・busy。閉じれば通る。
#    両方の順(TCP の DDL が先・/sql の DDL が先)。テナントの DDL の接続は 1 本 {ddl, Db}(便 D2b、設計 39 の (5))で、出口とは別に
#    数える(DDL の間も出口が開く)。/sql の DML だけの要求は DDL の role でも DML の接続(便 D2a)。壊し:枠を口ごとに数える(c2-mutants.sh の third-by-iface)
# 2. ○ 出口は 2 本まで、3 本目は 53300。出口が繋がっている間も DDL(TCP・/sql)は通り、DDL の session の間も出口は 2 本まで(両方の順)。
#    壊し:出口 3 本(third-exit-3)
# 3. pg_dump(-Fc)→ pg_restore(-j 1)が DDL の role で通り、表の中身が同じ(COPY OUT・COPY IN。DataRow の上限を越える量)。
#    アプリの role の pg_dump は COPY で 0A000
# 4. session の advisory lock を取ったまま(移しの道具の形)次の取引へ進める(DDL の role)。アプリの role は今のまま 0A000
# 5. DDL の TCP の取引の締め切り(この段は ddl.tcp_tx_deadline_ms = 20 秒)の内の長い取引(13 秒、アプリの 11 秒を越える)は
#    通り、越えれば 57014。核の _dleam.hold の 120 秒越えは K1 の build の台(素の PG では見られない。results に書く)
# 6. client が startup に _dleam.hold を送れば 08P01。前段は DDL の TCP の backend にだけ _dleam.hold=1 を付ける
# 7. DDL の session の commit も、受け手を空にすると 08007
# 8. COPY FROM STDIN の途中で backend が誤り(主キーの重なり)を返した後に client が送り続けた CopyData・CopyDone を前段が捨て、
#    同じ session で次の文が通る(便 CX、柏木 C2 ゲート 2 の P1-1。素の PG と同じ形)。pg_restore(--exit-on-error 無し)が
#    誤りの表の次の表へ進む
# 9. TCP の口(TLS)の読まない LISTEN の客(便 CX、柏木 C3 ゲート 2 の P1-7):読んでいる客は約 80MB の通知を全部受け、読まない
#    客だけが閉じられ(54000 か送りの締め切り)、前段の RSS の伸びは 60 MB 未満
# 10. DDL の role の TCP の session の沈黙の上限は DDL の値(便 CX、鷹野の決め 12-01 22:4x。既定 60 秒・10 分を設定に出した):
#    この段は取引の中 8 秒(アプリの 5 秒より長い)・取引の外 9 秒(アプリの 60 秒より短い)に置き、25P03・57P05 が DDL の値で届く
set -euo pipefail
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
. "$here/ports.sh"
front_dir=$(cd "$here/../.." && pwd)
ci=${DLEAM_CI_DIR:-$front_dir/.ci}
cluster=$here/cluster.sh
tcp_a=$DLEAM_TCP_A
tcp_b=$DLEAM_TCP_B
front_a=$DLEAM_FRONT_A
pgdg=/usr/lib/postgresql/18/bin
plain() { env -u LD_LIBRARY_PATH -u PGUSER -u PGPASSWORD "$@"; }
work=$(mktemp -d "$ci/conn-c2.XXXXXX")
fails=0
# C2_ONLY=<正規表現>(hold|third|dump|lock|deadline|sync|meter|copyerr|listen|idle):その部分だけ流す(c2-mutants.sh)
want() { [[ $1 =~ ${C2_ONLY:-.} ]]; }
pass() { echo "ok   $1"; }
fail() { echo "FAIL $1"; fails=$((fails + 1)); }
expect_eq() { if [[ $2 == "$3" ]]; then pass "$1"; else fail "$1 (want '$2', got '$3')"; fi; }
sql_a() { DB=${2:-postgres} "$cluster" sql a "$1"; }
conn() { echo "host=127.0.0.1 port=$1 dbname=${4:-d1} user=$2 password=$3 sslmode=require gssencmode=disable connect_timeout=10"; }
psql_c() { plain "$pgdg/psql" -X -q -tA -v ON_ERROR_STOP=1 "$@"; }
wire() { local out rc=0; out=$(python3 -I "$here/conn_c2.py" "$@" 2>&1) || rc=$?; echo "$out"
  fails=$((fails + $(grep -c '^FAIL' <<< "$out" || true))); [[ $rc -eq 0 || $(grep -c '^FAIL' <<< "$out") -gt 0 ]] || fail "conn_c2.py $1 (rc $rc)"; }

fronts() { for n in a b; do "$cluster" front "$n" stop; done; for n in a b; do "$cluster" front "$n" start; done; }
cleanup() {
  rm -rf "$work"
  DLEAM_CI_TCP=0 fronts >/dev/null 2>&1 || true
}
trap cleanup EXIT

# 前段 a・b を tcp の節つき、DDL の TCP の締め切り 20 秒、空きの待ち 1.5 秒で起こし直す(終わりに節なしへ戻す)
DLEAM_CI_TCP=1 DLEAM_CI_DDL='{"tcp_tx_deadline_ms":20000}' \
  DLEAM_CI_LIMITS='{"ws_tenant_sessions":3,"queue_wait_ms":1500}' fronts > /dev/null

# ---- テナント d1(写しの元)と d3(写しの先)。DDL の role は持ち主の role の member(払い出しの形)、出口の role は REPLICATION
# 段 tcp が残した d2・d2_exit・d1_other(d1_exit に d2 の CONNECT がある)も消す
for d in d1 d2 d3; do sql_a "drop database if exists $d with (force)" >/dev/null; done
for r in dleam_ddl_d1 dleam_ddl_d3 d1_exit d1_other d2_exit d1 d2 d3; do sql_a "drop role if exists $r" >/dev/null; done
for d in d1 d3; do
  sql_a "create role $d login password '$d-pass'"
  sql_a "create database $d owner $d"
  sql_a "revoke connect on database $d from public"
  sql_a "create role dleam_ddl_$d login password 'ddl-pass' in role $d"
  sql_a "grant connect on database $d to $d, dleam_ddl_$d"
done
sql_a "create role d1_exit login replication password 'exit-pass'"
sql_a "grant connect on database d1 to d1_exit"
# DataRow の上限(limits.max_response_bytes)を越える量の表(COPY OUT は上限を掛けない)
max_resp=$(jq -r '.limits.max_response_bytes // empty' "$ci/front-a.json" 2>/dev/null || true)
rows=$(( (${max_resp:-10485760} / 1000) + 2000 ))
PGPASSWORD=d1-pass psql -X -q -v ON_ERROR_STOP=1 -h "$("$cluster" sock)" -p "$DLEAM_PORT_A" -U d1 -d d1 -c \
  "create table t(id int primary key, v text); insert into t select i, repeat(md5(i::text), 31) from generate_series(1, $rows) i;
   create table u(id int primary key, note text); insert into u values (1, 'a'), (2, e'b\\tc\\nd')"

wait_up() { for _ in $(seq 1 150); do psql_c "$(conn "$tcp_a" d1 d1-pass)" -c "select 1" >/dev/null 2>&1 && return 0; sleep 0.2; done; return 1; }
wait_up || { echo "FAIL the front's TCP port did not answer"; exit 1; }

# ---- 6. _dleam.hold
! want hold || wire hold "$tcp_a" "$front_a"

# ---- 1・2. 3 本目の枠(両方の順)
! want third || wire third "$tcp_a" "$tcp_b" "$front_a" "$cluster"

# ---- 3. pg_dump → pg_restore(DDL の role)
if want dump; then
want=$(sql_a "select count(*), sum(id), md5(string_agg(v, ',' order by id)) from t" d1)
if plain "$pgdg/pg_dump" -Fc -f "$work/d1.dump" "$(conn "$tcp_a" dleam_ddl_d1 ddl-pass)" 2> "$work/dump.err"; then
  pass "3. pg_dump -Fc が DDL の role の TCP の session で通る($(stat -c %s "$work/d1.dump") byte、表 t は $rows 行)"
else
  fail "3. pg_dump -Fc(DDL の role): $(head -c 600 "$work/dump.err")"
fi
if plain "$pgdg/pg_restore" -j 1 --no-owner --no-acl -d "$(conn "$tcp_a" dleam_ddl_d3 ddl-pass d3)" "$work/d1.dump" 2> "$work/restore.err"; then
  pass "3. pg_restore -j 1 が DDL の role の TCP の session で通る(COPY FROM STDIN)"
else
  fail "3. pg_restore -j 1(DDL の role): $(head -c 600 "$work/restore.err")"
fi
expect_eq "3. 写した表 t の中身が同じ" "$want" "$(sql_a "select count(*), sum(id), md5(string_agg(v, ',' order by id)) from t" d3)"
expect_eq "3. 写した表 u の中身(タブ・改行を含む)が同じ" "$(sql_a "select string_agg(id || ':' || note, '|' order by id) from u" d1)" \
  "$(sql_a "select string_agg(id || ':' || note, '|' order by id) from u" d3)"
out=$(plain "$pgdg/pg_dump" -Fc -f "$work/app.dump" "$(conn "$tcp_a" d1 d1-pass)" 2>&1) && rc=0 || rc=$?
if [[ $rc -ne 0 && $out == *"COPY is not supported"* ]]; then pass "3. アプリの role の pg_dump は COPY で断られる(0A000)"; else fail "3. アプリの role の pg_dump (rc $rc: $(head -c 400 <<< "$out"))"; fi

fi

# ---- 4. session の advisory lock を持ったまま次の取引へ(移しの道具の形)
if want lock; then
got=$(psql_c "$(conn "$tcp_a" dleam_ddl_d1 ddl-pass)" <<'SQL' 2>&1 || true
select pg_advisory_lock(72707);
begin; create table mig1(id int); commit;
begin; insert into mig1 values (1); commit;
select count(*) from pg_locks where locktype = 'advisory' and pid = pg_backend_pid();
select pg_advisory_unlock(72707);
SQL
)
expect_eq "4. DDL の role は session の advisory lock を持ったまま 2 つの取引を流せる(lock の数・unlock)" \
  "1|t" "$(grep -v '^$' <<< "$got" | paste -sd'|')"
out=$(psql_c "$(conn "$tcp_a" d1 d1-pass)" -c "select pg_advisory_lock(72707)" 2>&1) && rc=0 || rc=$?
if [[ $rc -ne 0 && $out == *"advisory locks are not supported"* ]]; then pass "4. アプリの role の session の advisory lock は今のまま断られる"; else fail "4. アプリの role の advisory lock (rc $rc: $out)"; fi

fi

# ---- 8. COPY FROM STDIN の誤りの後も session が続く
if want copyerr; then
# 2 行目で主キーが重なる。行は多く(約 3MB)、psql は backend の誤りに気づくまで CopyData を送り続ける
{ echo "drop table if exists cpe; create table cpe(id int primary key, v text);"
  echo "copy cpe from stdin;"
  echo -e "1\tone"; seq 1 200000 | sed 's/$/\tvvvvvvvv/'; echo '\.'
  echo "select 'alive-' || count(*) from cpe;"
  echo "copy cpe from stdin;"; echo -e "7\tseven"; echo '\.'
  echo "select 'after-' || count(*) from cpe;"
} > "$work/copyerr.sql"
out=$(plain "$pgdg/psql" -X -q -tA -v ON_ERROR_STOP=0 -f "$work/copyerr.sql" "$(conn "$tcp_a" dleam_ddl_d1 ddl-pass)" 2> "$work/copyerr.err") && rc=0 || rc=$?
expect_eq "8. COPY の誤り(23505)の後、同じ session で次の文と次の COPY が通る" "alive-0|after-1" "$(grep -E '^(alive|after)-' <<< "$out" | paste -sd'|')"
if grep -q '23505\|duplicate key' "$work/copyerr.err" && ! grep -q 'COPY is not supported\|server closed\|terminated' "$work/copyerr.err"; then
  pass "8. psql が受けたのは COPY の誤りだけ(接続は切れない)"
else
  fail "8. psql の stderr: $(head -c 600 "$work/copyerr.err")"
fi
# pg_restore(--exit-on-error 無し):先の表に同じ行があって誤る表の次の表へ進む
# 表の持ち主はテナントの role(DDL の role はその member)
sql_a "drop table if exists t2; drop table if exists t3; create table t2(id int primary key); insert into t2 values (1);
       create table t3(id int primary key); insert into t3 select generate_series(1, 1000); alter table t2 owner to d1; alter table t3 owner to d1" d1 >/dev/null
sql_a "drop table if exists t2; drop table if exists t3; create table t2(id int primary key); insert into t2 values (1);
       create table t3(id int primary key); alter table t2 owner to d3; alter table t3 owner to d3" d3 >/dev/null
plain "$pgdg/pg_dump" -Fc -a -t t2 -t t3 -f "$work/t23.dump" "$(conn "$tcp_a" dleam_ddl_d1 ddl-pass)" 2> "$work/t23.err" || fail "8. pg_dump -a -t t2 -t t3: $(head -c 400 "$work/t23.err")"
plain "$pgdg/pg_restore" -j 1 -a -d "$(conn "$tcp_a" dleam_ddl_d3 ddl-pass d3)" "$work/t23.dump" 2> "$work/t23r.err" || true
expect_eq "8. pg_restore が誤った表(t2)の次の表(t3)へ進む" "1|1000" "$(sql_a "select (select count(*) from t2) || '|' || (select count(*) from t3)" d3)"
if grep -q 'COPY is not supported\|server closed\|connection to server' "$work/t23r.err"; then fail "8. pg_restore の接続が切れた: $(head -c 400 "$work/t23r.err")"; else pass "8. pg_restore の接続は切れない"; fi
sql_a "drop table if exists t2; drop table if exists t3" d1 >/dev/null; sql_a "drop table if exists t2; drop table if exists t3; drop table if exists cpe" d3 >/dev/null
sql_a "drop table if exists cpe" d1 >/dev/null
fi

# ---- 5. DDL の TCP の取引の締め切り
! want deadline || wire deadline "$tcp_a" 13 20000

# ---- 9. TCP の口(TLS)の読まない LISTEN の客(便 CX、柏木 C3 ゲート 2 の P1-7)
! want listen || wire listen "$tcp_a" "$cluster" "$ci/front-a.pid"

# ---- 7. 同期の確かめ
! want sync || wire sync "$tcp_a" "$cluster"

# 計量の採り(meter.conn_sample の third)は前段の 10 秒ごとの行。DDL の session を開いて、third が 1 の行が出るまで待つ
if want meter; then
hold_pid=
( psql_c "$(conn "$tcp_a" dleam_ddl_d1 ddl-pass)" -c "select pg_sleep(25)" >/dev/null 2>&1 ) & hold_pid=$!
seen=
for _ in $(seq 1 150); do
  n=$(DB=dleam_meter "$cluster" sql a "select count(*) from meter.conn_sample where node = 'a' and third >= 1 and at > now() - interval '30 seconds'")
  [[ $n -ge 1 ]] && { seen=1; break; }; sleep 0.2
done
[[ -n $seen ]] && pass "meter.conn_sample の third が DDL の session を数える" || fail "meter.conn_sample の third が 1 にならない"
kill "$hold_pid" 2>/dev/null || true; wait "$hold_pid" 2>/dev/null || true
fi

# ---- 10. DDL の TCP の沈黙の上限(最後に:前段を沈黙の短い DDL の節で起こし直す。他の試しの DDL の session を閉じないように)
if want idle; then
  DLEAM_CI_TCP=1 DLEAM_CI_DDL='{"tcp_tx_deadline_ms":20000,"tcp_idle_in_tx_ms":8000,"tcp_session_idle_ms":9000}' \
    DLEAM_CI_LIMITS='{"ws_tenant_sessions":3,"queue_wait_ms":1500}' fronts > /dev/null
  wait_up || fail "10. 前段の TCP の口が起き直らない"
  wire idle "$tcp_a" 8000 9000
fi

echo "conn-c2: $([[ $fails -eq 0 ]] && echo 'all passed' || echo "$fails FAIL")"
[[ $fails -eq 0 ]]
