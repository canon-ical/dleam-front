#!/usr/bin/env bash
# 段 tcp(便 dleam-f1-front-tcp):前段の TCP の口(PostgreSQL の wire + TLS)を素の PGDG 18 の psql・libpq で試す。
#
#   tcp.sh        run.sh の cluster-up の後。前段 a・b を tcp の節つき(cluster.sh の DLEAM_CI_TCP=1)で起こし直し、
#                 終わりに節なしへ戻す。対話の口の段と同じ前段の build で流す(素の PG の台では patch の確かめを外した
#                 試験の build ── SQL の session の確かめ)
#
# 1. sslmode=require(SSLRequest)と sslnegotiation=direct の両方で繋がり、普通の SQL が台 a に直に問うたのと同じ答え。
#    standby の台(b)の前段に着いた SQL の session も primary の台へ回る
# 2. TLS 無し(sslmode=disable)は 28000 で断られる
# 3. replication=true(pg_basebackup・pg_receivewal・psql)は 08P01
# 4. 出口でない role の replication=database は 08P01(REPLICATION の属性を持つ role でも)
# 5. 出口の role(L-7 の 039 の d1_exit の形)で、素の PGDG 18 の台が CREATE SUBSCRIPTION … WITH (failover = true)
#    して初期の写しに追いつき、続きの行も届く。standby の台の前段に着いた replication の接続は primary へ回る
# 6. 生の wire(tcp_wire.py、r2):ErrorResponse の C で見る断り(28000・08P01)、SSLRequest に平文を重ねる形、ALPN の
#    無い direct、replication の値の揺れ、出口の role と database の組(P1-3)、TCP の口の CancelRequest(TLS 無し・あり)
# 7. 読まない client(r2 P0-1):約 2GB の応答を読まない間の前段の RSS の伸びが 40 MB 未満(前段 a の口と、standby の台
#    の前段 b の口 ── 回された側の前段 a も測る)。送りの締め切り(tcp.send_timeout_ms)で前段が session を閉じる(P1-2)
# 8. 出口の role(便 dleam-x1c-front-exit):d1_exit の普通の接続(TCP の口の SQL・/v2・HTTP の /sql)は認証の前に
#    28000。replication の session は 3 本目の枠(便 C2。limits.repl_sessions_per_tenant。この段は 3 に置く ── 既定の 2 は
#    conn_c2.sh が見る)で数え、3 本が開いている間に所有 role の /v2 の session が待たずに開き、4 本目は queue_wait_ms の後に 53300。読まない出口の client(初期の写しの COPY と流し)は
#    送りの締め切りで閉じ、台 a の walsender が pg_stat_replication から消える
# 9. r2(柏木 gate2 r1 の P1-1〜P1-4):他の database の出口の role(d2_exit で d1、d1_exit で d2。台は CONNECT を緩めて
#    ある)も 3 つの口で 28000、断りのすり抜けの形(replication の値の揺れ・二重の項・HTTP の percent-encode)、台ごとの
#    replication の上限(limits.repl_node_sessions、CI は 4)を認証の前に 53300、流していない replication の session の
#    沈黙(limits.repl_idle_ms、CI は 8 秒)で SIGSTOP した client の枠が返る、TCP の口の keepalive(CI は idle 2 秒)と、
#    黙って消えた client の socket が keepalive で閉じること(unshare -Urn の中で lo を落とす。keepalive_netns.escript)
#    ── user namespace を作れない台(全段 CI の runner)では後者を skip と出す。CI の外で後者を流す手(userns を作れる shell で):
#      cd front && unshare -Urn sh -c 'ip link set lo up && escript test/ci/keepalive_netns.escript build/erlang-shipment/dleam_front/ebin'
# 10. 便 CX(柏木 C2 ゲート 2 の P1-3):出口の枠を既定の 2 本に戻し、受け手の max_sync_workers_per_subscription が 1 でも 2
#    でも subscription が初期の写し(4 表)を終える(srsubstate が全部 r、中身が同じ)
#
# 台 a は論理の流しのため wal_level = logical で起こし直し、終わりに元(replica)へ戻す。subscriber の台は
# $DLEAM_CI_DIR/tcp-sub(port DLEAM_TCP_SUB、ports.sh)。
set -euo pipefail
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# 試しの台の port(61000〜65535 の内。ports.sh)
. "$here/ports.sh"
front_dir=$(cd "$here/../.." && pwd)
ci=${DLEAM_CI_DIR:-$front_dir/.ci}
cluster=$here/cluster.sh
tcp_a=$DLEAM_TCP_A
tcp_b=$DLEAM_TCP_B
sub_port=$DLEAM_TCP_SUB
front_a=$DLEAM_FRONT_A
# client と subscriber は素の PGDG 18(台が Dleam の build でも、LD_LIBRARY_PATH の libpq を使わない)
pgdg=/usr/lib/postgresql/18/bin
plain() { env -u LD_LIBRARY_PATH -u PGUSER -u PGPASSWORD "$@"; }
sub=$ci/tcp-sub
sub_sock=$(mktemp -d /tmp/dleam-tcp-sub.XXXXXX)
fails=0

sql_a() { DB=${2:-postgres} "$cluster" sql a "$1"; }
# テナントの role で台 a に直に(cluster.sh の sql は superuser に固定)
sql_d1() { PGPASSWORD=d1-pass psql -X -q -v ON_ERROR_STOP=1 -h "$("$cluster" sock)" -p "$DLEAM_PORT_A" -U d1 -d d1 -tAc "$1"; }
sql_sub() { plain "$pgdg/psql" -X -q -v ON_ERROR_STOP=1 -h "$sub_sock" -p "$sub_port" -U postgres -d postgres -tAc "$1"; }
conn() { # conn <port> <user> <password> [extra...]
  local port=$1 user=$2 pw=$3; shift 3
  echo "host=127.0.0.1 port=$port dbname=d1 user=$user password=$pw gssencmode=disable connect_timeout=10 $*"
}
pass() { echo "ok   $1"; }
fail() { echo "FAIL $1"; fails=$((fails + 1)); }
expect_eq() { # expect_eq <name> <want> <got>
  if [[ $2 == "$3" ]]; then pass "$1"; else fail "$1 (want '$2', got '$3')"; fi
}
expect_refused() { # expect_refused <name> <SQLSTATE か文の一部> <command...>:失敗し、stderr に印がある
  local name=$1 mark=$2; shift 2
  local out rc=0
  out=$("$@" 2>&1) || rc=$?
  if [[ $rc -ne 0 && $out == *"$mark"* ]]; then pass "$name"; else fail "$name (rc $rc: $(head -c 400 <<< "$out"))"; fi
}
psql_c() { plain "$pgdg/psql" -X -q -tA -v ON_ERROR_STOP=1 "$@"; }

cleanup() {
  if [[ -f $sub/postmaster.pid ]]; then
    sql_sub "drop subscription if exists s" >/dev/null 2>&1 || true
    plain "$pgdg/pg_ctl" -D "$sub" -m immediate -w stop >/dev/null 2>&1 || true
  fi
  rm -rf "$sub" "$sub_sock" "$ci/tcp-basebackup" "$ci/tcp-receivewal"
  # 論理の slot が残ると wal_level を戻した台 a が起きない
  sql_a "select pg_drop_replication_slot(slot_name) from pg_replication_slots where slot_type = 'logical'" >/dev/null 2>&1 || true
  sql_a "alter system reset wal_level" >/dev/null 2>&1 || true
  "$cluster" pg a stop >/dev/null 2>&1 || true
  "$cluster" pg a start >/dev/null 2>&1 || true
  DLEAM_CI_TCP=0 fronts >/dev/null 2>&1 || true
}
trap cleanup EXIT

# 前段 a・b を tcp の節つきで起こし直す(終わりに節なしへ戻す。cluster.sh の DLEAM_CI_TCP)。テナントごとの対話の
# session の枠は本番の既定の 3 に戻す(CI の既定 16 のままだと、replication の session が枠を食っても 8 の項が落ちない)。
# 台ごとの replication の上限は 4(テナントの枠 3 + 1。9 の exit_node)、流していない間の沈黙は 8 秒(9 の exit_idle)
repl_node=4 repl_idle_s=8 keepalive_idle_s=2
fronts() { for n in a b; do "$cluster" front "$n" stop; done; for n in a b; do "$cluster" front "$n" start; done; }
DLEAM_CI_TCP=1 DLEAM_CI_TCP_KEEPALIVE_IDLE_S=$keepalive_idle_s \
  DLEAM_CI_LIMITS=${DLEAM_CI_LIMITS:-"{\"ws_tenant_sessions\":3,\"repl_node_sessions\":$repl_node,\"repl_sessions_per_tenant\":3,\"repl_idle_ms\":$((repl_idle_s * 1000))}"} \
  fronts > /dev/null

wait_for() { # wait_for <秒> <command...>:成功するまで繰り返す
  local n=$(( $1 * 5 )); shift
  for _ in $(seq 1 "$n"); do "$@" >/dev/null 2>&1 && return 0; sleep 0.2; done
  return 1
}

# ---- 台 a を論理の流しの出せる形に(wal_level = logical)し、テナント d1 と出口の role を作る
sql_a "alter system set wal_level = logical" >/dev/null
"$cluster" pg a stop
"$cluster" pg a start
expect_eq "台 a の wal_level" logical "$(sql_a "show wal_level")"
sql_a "drop database if exists d1" >/dev/null
sql_a "drop database if exists d2" >/dev/null
for r in d1 d1_exit d1_other d2 d2_exit; do sql_a "drop role if exists $r" >/dev/null; done
sql_a "create role d1 login password 'd1-pass'"
sql_a "create database d1 owner d1"
sql_a "revoke connect on database d1 from public"
# 出口の role(L-7 の 039 の d1_exit の形):LOGIN REPLICATION、superuser でない、d1 の CONNECT と publication の表の SELECT
sql_a "create role d1_exit login replication password 'exit-pass'"
# 対照:REPLICATION を持つが出口の名でない role(PG は通すが前段が断る)
sql_a "create role d1_other login replication password 'other-pass'"
sql_a "grant connect on database d1 to d1, d1_exit, d1_other"
# 出口の role と database の組(r2 P1-3):PG の CONNECT は緩めておき(d1_exit は d2 にも、d2_exit は d1 にも繋げる)、
# 前段が組で断ることを見る
sql_a "create role d2 login password 'd2-pass'"
sql_a "create database d2 owner d2"
sql_a "revoke connect on database d2 from public"
sql_a "create role d2_exit login replication password 'exit2-pass'"
sql_a "grant connect on database d2 to d2, d2_exit, d1_exit"
sql_a "grant connect on database d1 to d2_exit"
sql_d1 \
  "create table t(id int primary key, v text); insert into t select i, 'v' || i from generate_series(1, 3) i;
   create publication p for table t; grant select on t to d1_exit"
# 読まない出口の client の写し(約 100MB の COPY)と流し(publication pbig)の表
sql_d1 \
  "create table big(id int, v text); insert into big select i, repeat('x', 1000) from generate_series(1, 100000) i;
   create publication pbig for table big; grant select on big to d1_exit"

# 前段 a が起こし直した台 a を primary と見るまで待つ
wait_for 30 psql_c "$(conn "$tcp_a" d1 d1-pass sslmode=require)" -c "select 1" \
  || { echo "FAIL the front's TCP port did not answer after restarting a"; exit 1; }

# ---- 1. SQL(SSLRequest と direct)
want=$(sql_d1 "select count(*), sum(id), current_user from t")
expect_eq "sslmode=require で SQL" "$want" "$(psql_c "$(conn "$tcp_a" d1 d1-pass sslmode=require)" \
  -c "select count(*), sum(id), current_user from t")"
expect_eq "sslnegotiation=direct で SQL" "$want" "$(psql_c "$(conn "$tcp_a" d1 d1-pass sslmode=require sslnegotiation=direct)" \
  -c "select count(*), sum(id), current_user from t")"
expect_eq "standby の台(b)の前段の TCP の口の SQL は primary へ" "f|3" "$(psql_c "$(conn "$tcp_b" d1 d1-pass sslmode=require)" \
  -c "select pg_is_in_recovery(), count(*) from t")"
expect_eq "TCP の口で取引(BEGIN … COMMIT)" "4" "$(psql_c "$(conn "$tcp_a" d1 d1-pass sslmode=require)" \
  -c "begin" -c "insert into t values (4, 'v4')" -c "commit" -c "select count(*) from t")"
expect_refused "password 違いは断る(28P01)" "password authentication failed" psql_c "$(conn "$tcp_a" d1 wrong sslmode=require)" -c "select 1"

# ---- 7. 読まない client(P0-1)と送りの締め切り(P1-2)
wire() { # wire <tcp_wire.py の引数...>:出力の FAIL を数える。FAIL を出さずに落ちた(例外)ときも 1 つ数える
  local out rc=0 n
  out=$(python3 -I "$here/tcp_wire.py" "$@" 2>&1) || rc=$?
  echo "$out"
  n=$(grep -c '^FAIL' <<< "$out" || true)
  fails=$((fails + n))
  if [[ $rc -ne 0 && $n -eq 0 ]]; then fail "tcp_wire.py $1 (rc $rc)"; fi
}
wire unread "$tcp_a" 40 "$ci/front-a.pid" "$ci/front-b.pid"
wire unread "$tcp_b" 40 "$ci/front-a.pid" "$ci/front-b.pid"
wire stuck "$tcp_a" 12 "$cluster"
wire stuck "$tcp_b" 12 "$cluster"

# ---- 2. TLS 無し
expect_refused "sslmode=disable は断る" "SSL is required" psql_c "$(conn "$tcp_a" d1 d1-pass sslmode=disable)" -c "select 1"

# ---- 3. 物理の流し(replication=true)
rm -rf "$ci/tcp-basebackup" "$ci/tcp-receivewal"; mkdir -p "$ci/tcp-receivewal"
expect_refused "pg_basebackup は 08P01" "only logical replication" \
  plain "$pgdg/pg_basebackup" -d "$(conn "$tcp_a" d1_exit exit-pass sslmode=require)" -D "$ci/tcp-basebackup" -X none
expect_refused "pg_receivewal は 08P01" "only logical replication" \
  timeout 20 env -u LD_LIBRARY_PATH "$pgdg/pg_receivewal" -d "$(conn "$tcp_a" d1_exit exit-pass sslmode=require)" \
  -D "$ci/tcp-receivewal" -n
for v in true on yes 1 false; do
  expect_refused "replication=$v は 08P01" "only logical replication" \
    psql_c "$(conn "$tcp_a" postgres postgres sslmode=require replication=$v)" -c "IDENTIFY_SYSTEM"
done

# ---- 4. 出口でない role の replication=database
expect_refused "テナントの role の replication=database は 08P01" "exit role" \
  psql_c "$(conn "$tcp_a" d1 d1-pass sslmode=require replication=database)" -c "IDENTIFY_SYSTEM"
expect_refused "REPLICATION を持つ出口でない role は 08P01" "exit role" \
  psql_c "$(conn "$tcp_a" d1_other other-pass sslmode=require replication=database)" -c "IDENTIFY_SYSTEM"

# ---- 6. 生の wire の断りと cancel
wire checks "$tcp_a"

# ---- 8. 出口の role(便 dleam-x1c-front-exit)。subscription(5)の apply が replication の枠を使う前に流す
wire exit_sql "$tcp_a" "$front_a"
wire exit_sql "$tcp_b" "$DLEAM_FRONT_B"
wire exit_node "$tcp_a" "$tcp_b" "$repl_node"
wire exit_cap "$tcp_a" "$tcp_b" "$front_a" 3
wire exit_idle "$tcp_a" "$repl_idle_s" "$cluster"
wire keepalive "$tcp_a" "$keepalive_idle_s"
# 黙って消えた client(FIN の来ない切れ方)は同じ台では作れない(止めた process の socket にも kernel が probe の返事を
# する)ので、前段の socket の項目(dleam_pgwire:keepalive_opts/1)を network namespace の中で試す。
# user namespace を作れない台(母艦の runner:kernel.apparmor_restrict_unprivileged_userns = 1 で AppArmor が素の unconfined)
# では、netns の要る項(黙って消えた socket が etimedout で閉じる)を skip と出し、既定の値が socket に付く項だけを流す。
# CI の外で netns の項を流す手は頭の 9(tcp.sh の段の全部は要らない、build/erlang-shipment があればよい)
ka_ebin=${DLEAM_CI_SHIPMENT:-$front_dir/build/erlang-shipment}/dleam_front/ebin
if userns_err=$(unshare -Urn true 2>&1); then
  ka_out=$(unshare -Urn sh -c 'ip link set lo up && escript "$1" "$2"' _ "$here/keepalive_netns.escript" "$ka_ebin" 2>&1) || true
  ka_want=2
else
  ka_out=$(escript "$here/keepalive_netns.escript" "$ka_ebin" defaults 2>&1) || true
  ka_want=1
  echo "skip keepalive_netns.escript の黙って消えた socket の項(user namespace を作れない台:$(head -n 1 <<< "$userns_err"))"
fi
echo "$ka_out"
n=$(grep -c '^ok' <<< "$ka_out" || true)
[[ $n -eq $ka_want ]] || fail "keepalive_netns.escript(ok $n / $ka_want)"
wire exit_unread copy "$tcp_a" 15 "$cluster"
wire exit_unread stream "$tcp_a" 15 "$cluster"
wire exit_unread stream "$tcp_b" 15 "$cluster"

# ---- 5. 出口の role の論理の流し
expect_eq "出口の role の IDENTIFY_SYSTEM(dbname が d1)" "d1" "$(psql_c "$(conn "$tcp_a" d1_exit exit-pass sslmode=require replication=database)" \
  -c "IDENTIFY_SYSTEM" | awk -F'|' '{print $4}')"
expect_eq "standby の台(b)の前段の replication の接続は primary へ" "f" \
  "$(psql_c "$(conn "$tcp_b" d1_exit exit-pass sslmode=require replication=database)" -c "select pg_is_in_recovery()")"

plain "$pgdg/initdb" -D "$sub" -U postgres --auth=trust --no-locale -E UTF8 > "$ci/tcp-sub-initdb.log"
cat >> "$sub/postgresql.conf" <<EOF
listen_addresses = ''
unix_socket_directories = '$sub_sock'
wal_level = logical
EOF
plain "$pgdg/pg_ctl" -D "$sub" -l "$ci/tcp-sub.log" -w -o "-p $sub_port" start >/dev/null
sql_sub "create table t(id int primary key, v text)"
sql_sub "create subscription s connection '$(conn "$tcp_a" d1_exit exit-pass sslmode=require)' publication p with (failover = true)"
count_is() { [[ $(sql_sub "select count(*) from t") == "$1" ]]; }
if wait_for 60 count_is 4; then pass "subscription が初期の写しに追いつく(4 行)"; else fail "初期の写し(got $(sql_sub "select count(*) from t"))"; fi
sql_d1 "insert into t select i, 'v' || i from generate_series(5, 104) i; update t set v = 'u1' where id = 1"
if wait_for 60 count_is 104; then pass "続きの行が届く(104 行)"; else fail "続きの行(got $(sql_sub "select count(*) from t"))"; fi
expect_eq "更新も届く" "u1" "$(sql_sub "select v from t where id = 1")"
expect_eq "slot は failover で、出口の role の database" "t|d1" \
  "$(sql_a "select failover, database from pg_replication_slots where slot_name = 's'")"
expect_eq "walsender は出口の role で台 a に" "d1_exit" \
  "$(sql_a "select usename from pg_stat_replication where application_name = 's'")"

# ---- 10. 出口の枠 2 本(既定の repl_sessions_per_tenant)のまま、受け手の max_sync_workers_per_subscription が 1 でも 2 でも
# subscription が初期の写しを終える(srsubstate が全部 r。便 CX、柏木 C2 ゲート 2 の P1-3)。apply の walsender が 1 本、表の
# 同期の worker が 1 本ずつ walsender を開くので、2 のとき 3 本目は 3 本目の枠で待つか断られて worker が繋ぎ直す
sql_sub "drop subscription s"
DLEAM_CI_TCP=1 DLEAM_CI_TCP_KEEPALIVE_IDLE_S=$keepalive_idle_s \
  DLEAM_CI_LIMITS="{\"ws_tenant_sessions\":3,\"repl_node_sessions\":$repl_node,\"repl_sessions_per_tenant\":2,\"repl_idle_ms\":$((repl_idle_s * 1000))}" \
  fronts > /dev/null
wait_for 30 psql_c "$(conn "$tcp_a" d1 d1-pass sslmode=require)" -c "select 1" || fail "10. 前段 a の TCP の口が起き直らない"
nw=4 wrows=20000
for i in $(seq 1 $nw); do
  sql_d1 "create table w$i(id int primary key, v text); insert into w$i select g, repeat(md5(g::text), 4) from generate_series(1, $wrows) g;
          grant select on w$i to d1_exit"
done
sql_d1 "create publication pw for table $(seq -s, -f 'w%g' 1 $nw)"
want_w=$(for i in $(seq 1 $nw); do sql_d1 "select count(*) || ':' || md5(string_agg(v, ',' order by id)) from w$i"; done | paste -sd'|')
for n in 1 2; do
  sql_sub "alter system set max_sync_workers_per_subscription = $n" >/dev/null
  sql_sub "select pg_reload_conf()" >/dev/null
  for i in $(seq 1 $nw); do sql_sub "drop table if exists w$i; create table w$i(id int primary key, v text)"; done
  sql_sub "create subscription sw connection '$(conn "$tcp_a" d1_exit exit-pass sslmode=require)' publication pw"
  ready() { [[ $(sql_sub "select count(*) filter (where r.srsubstate <> 'r') || '|' || count(*) from pg_subscription_rel r
                          join pg_subscription s on s.oid = r.srsubid where s.subname = 'sw'") == "0|$nw" ]]; }
  if wait_for 180 ready; then
    pass "10. 出口の枠 2 本・max_sync_workers_per_subscription = $n で初期の写しが終わる(srsubstate が $nw 表とも r)"
  else
    fail "10. 出口の枠 2 本・max_sync_workers_per_subscription = $n で初期の写しが終わらない($(sql_sub "select string_agg(r.srrelid::regclass || '=' || r.srsubstate, ',') from pg_subscription_rel r join pg_subscription s on s.oid = r.srsubid where s.subname = 'sw'"))"
  fi
  expect_eq "10. max_sync_workers_per_subscription = $n で写した $nw 表の中身が同じ" "$want_w" \
    "$(for i in $(seq 1 $nw); do sql_sub "select count(*) || ':' || md5(string_agg(v, ',' order by id)) from w$i"; done | paste -sd'|')"
  sql_sub "drop subscription sw" >/dev/null
done

[[ $fails -eq 0 ]] || { echo "$fails check(s) failed"; exit 1; }
echo "tcp: all checks passed"
