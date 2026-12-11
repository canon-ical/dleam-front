#!/usr/bin/env bash
# テナントの容量と表・索引の統計の採取(dleam-sample の 1 時間の段)と、日次の view を CI の台で通す。
# cluster.sh up の直後の状態から始める。前段は使わない。sampler.sh の最後が呼ぶ(単独でも流せる)。
#
#   sampler-daily.sh      env: DLEAM_PORT_A(primary)/ DLEAM_PORT_B(standby。無ければ standby の確かめを飛ばす)
#
# 1. 採取の role に CONNECT が無いテナントは、0 を書かず meter.gap(tenant_unreadable)に残る。GRANT の後は読める
# 2. 2 テナント(大文字・引用符・タブ・改行の名の表と索引、採取の関数を乗っ取る public の同名の関数を含む)に表と索引を作って書き、
#    1 時間の段を 2 回回す
#    (周期を縮める代わりに、書きを挟んで 1 回ずつ起こす)。日次の view に、書いた数の差が出る
# 3. pg_stat_reset の後は「戻った」区間を捨てる(reset の後の累計が前の値を超えていても stats_reset の変化で捨てる)
# 4. 合成の行で view の規則を引く:負の差・stats_reset の変化・database の作り直し・台の切り替え・日またぎ
#    クラッシュ後の復旧(pg_stat_database.stats_reset は NULL のまま累計だけ 0 に戻る)も「戻った」区間として捨てる
# 5. standby では採らない。常駐の thread は 10 秒ごとの CPU の採取を止めない。DDL は流し直せる
# 6. 1 テナントが全テナントの採取を止めない:ALTER DATABASE … SET client_encoding = 'LATIN1' と非 ASCII の表の名のテナント、
#    読みの例外、書けない記録(1 件ずつ書き直す)、書き先が健全なら上限で削らない、write の失敗の log に ERROR の行
set -euo pipefail
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# 試しの台の port(61000〜65535 の内。ports.sh)
. "$here/ports.sh"
front_dir=$(cd "$here/../.." && pwd)
sampler=$front_dir/../infra/sampler/dleam-sample.py
meter_ddl=$front_dir/../infra/meter/dleam_meter.sql
cluster=$here/cluster.sh
port_a=$DLEAM_PORT_A
port_b=$DLEAM_PORT_B
sock=$("$cluster" sock)
ci=${DLEAM_CI_DIR:-$front_dir/.ci}
export PGPASSWORD=postgres

fail() { echo "FAIL sampler-daily: $*" >&2; exit 1; }
conn() { echo "host=$sock port=$1 dbname=dleam_meter user=$2 password=$3"; }
q() { psql -X -q -At -v ON_ERROR_STOP=1 -h "$sock" -p "$port_a" -U postgres -d dleam_meter -c "$1"; }
qf() { psql -X -q -At -v ON_ERROR_STOP=1 -h "$sock" -p "$port_a" -U postgres -d dleam_meter -f -; }
pgdb() { psql -X -q -At -v ON_ERROR_STOP=1 -h "$sock" -p "$port_a" -U postgres -d "$1" -c "$2"; }
tenant() { # tenant <role> <database>(SQL は stdin)
  PGPASSWORD=$1-pass psql -X -q -At -v ON_ERROR_STOP=1 -h "$sock" -p "$port_a" -U "$1" -d "$2" -f - > /dev/null
}
target=$(conn "$port_a" dleam_sampler sampler)
pass() { # pass <node>:1 時間の段を 1 回
  python3 "$sampler" --node "$1" --storage-only --ticks 1 --instance "a,$target" --target "$target" 2>> "$ci/sampler-storage.log" \
    || fail "1 時間の段が失敗した($ci/sampler-storage.log)"
}
expect() { # expect <説明> <実際> <期待>
  [[ $2 == "$3" ]] || fail "$1:$2(期待 $3)"
}

: > "$ci/sampler-storage.log"
cleanup_db() {
  for t in daily_a daily_b daily_c daily_e; do
    pgdb postgres "drop database if exists $t with (force)" >/dev/null
    pgdb postgres "drop role if exists $t" >/dev/null
  done
}
cleanup_db
q "truncate meter.storage_sample, meter.table_sample, meter.index_sample, meter.gap" >/dev/null

# テナントの払い出し(infra/tenant-provision.sh と同じ:所有 role・REVOKE CONNECT FROM PUBLIC・GRANT CONNECT は所有者だけ)
for t in daily_a daily_b; do
  pgdb postgres "create role $t login password '$t-pass'" >/dev/null
  pgdb postgres "create database $t owner $t" >/dev/null
  pgdb postgres "revoke connect on database $t from public" >/dev/null
  pgdb postgres "grant connect on database $t to $t" >/dev/null
done

# ---- 1. CONNECT が無いテナントは 0 でなく gap
pass a
expect "CONNECT の無い 2 テナントの gap" \
  "$(q "select string_agg(reason, ',' order by reason) from meter.gap where kind = 'storage_sample' and source = 'sampler'")" \
  "tenant_unreadable daily_a,tenant_unreadable daily_b"
expect "読めないテナントの storage_sample の行(0 を書かない)" \
  "$(q "select count(*) from meter.storage_sample where tenant in ('daily_a', 'daily_b')")" 0
n=$(q "select count(*) from meter.storage_sample where tenant = 'bench'")
[[ $n == 1 ]] || fail "読めるテナント bench の storage_sample が $n 行"
echo "ok   採取の role に CONNECT が無いテナントは 0 を書かず、meter.gap に tenant_unreadable と残った(読めるテナントは採れた)"

# 採取の role に CONNECT を渡す(infra/tenant-provision.sh に足す GRANT と同じ)
for t in daily_a daily_b; do pgdb postgres "grant connect on database $t to dleam_sampler" >/dev/null; done

# ---- 2. 表と索引を作って書き、2 回採る
tenant daily_a daily_a <<'SQL'
create table "Mixed Case"(id int primary key, v text);
create index "Idx ""q"" 'x'" on "Mixed Case"(v);
insert into "Mixed Case" select g, 'v' || g from generate_series(1, 100) g;
create table "t'a\b"(x int);
create table U&"tab\0009name\000anl"(x int);
create schema "S ""x""";
create table "S ""x""".inner_t(id int primary key);
-- テナントが自分の database に置ける物で採取を乗っ取れないこと:public の同名の関数と、database の既定の search_path。
-- 採取の SQL が pg_catalog に解決しなければ、この関数を呼んで落ちる(0 除算)か、他の台の物を読む
create function public.pg_table_size(oid) returns bigint language sql as 'select 1/0';
create function public.pg_indexes_size(oid) returns bigint language sql as 'select 1/0';
create function public.pg_relation_size(oid) returns bigint language sql as 'select 1/0';
create function public.pg_database_size(oid) returns bigint language sql as 'select 1/0';
alter database daily_a set search_path = public;
create table events(id int primary key, payload text, n int, note text) with (fillfactor = 50);
create index events_n_idx on events(n);
create index events_unused_idx on events(payload);
insert into events select g, 'p' || g, g, null from generate_series(1, 500) g;
SQL
tenant daily_b daily_b <<'SQL'
create table plain(id int primary key, v int);
insert into plain select g, g from generate_series(1, 10) g;
SQL
sleep 1
pass a

# 名が引用符・タブ・改行・バックスラッシュを含んでも、そのまま入る
cnt=$(qf <<'SQL'
select count(*) from meter.table_sample
where tenant = 'daily_a' and (table_name, schema_name) in
  (('Mixed Case', 'public'), ($$t'a\b$$, 'public'), (E'tab\tname\nnl', 'public'), ('inner_t', $$S "x"$$), ('events', 'public'));
SQL
)
expect "引用の要る名の表" "$cnt" 5
cnt=$(qf <<'SQL'
select count(*) from meter.index_sample
where tenant = 'daily_a' and index_name in ($$Idx "q" 'x'$$, 'Mixed Case_pkey', 'events_pkey', 'events_n_idx', 'events_unused_idx', 'inner_t_pkey');
SQL
)
expect "引用の要る名の索引" "$cnt" 6
echo "ok   大文字・引用符・タブ・改行・バックスラッシュ・schema の名を含む表と索引が、そのままの名で入った"

# 書き:挿入 1000、索引の列を替える更新 100(HOT でない)、索引の無い列の更新 50(HOT)、全表走査 2、PK の索引走査 3
tenant daily_a daily_a <<'SQL'
insert into events select g, 'q' || g, g + 1000, null from generate_series(501, 1500) g;
update events set n = n + 5000 where id <= 100;
update events set note = 'x' where id between 101 and 150;
set enable_indexscan = off; set enable_bitmapscan = off; set enable_indexonlyscan = off;
select count(*) from events where note is not null;
select count(*) from events where note is not null;
reset enable_indexscan; reset enable_bitmapscan; reset enable_indexonlyscan;
set enable_seqscan = off;
select id from events where id = 7;
select id from events where id = 8;
select id from events where id = 9;
SQL
tenant daily_b daily_b <<'SQL'
insert into plain select g, g from generate_series(11, 40) g;
SQL
sleep 1
pass a

stat=$(qf <<'SQL'
select concat_ws(' ', n_tup_ins, n_tup_upd, n_tup_hot_upd, n_tup_del, intervals, reset_intervals) from meter.table_daily
where tenant = 'daily_a' and table_name = 'events';
SQL
)
expect "events の日次の n_tup_ins n_tup_upd n_tup_hot_upd n_tup_del intervals reset_intervals" "$stat" "1000 150 50 0 1 0"
seq=$(qf <<'SQL'
select seq_scan from meter.table_daily where tenant = 'daily_a' and table_name = 'events';
SQL
)
(( seq >= 2 )) || fail "events の seq_scan が $seq"
expect "daily_b の plain の n_tup_ins" "$(q "select n_tup_ins from meter.table_daily where tenant = 'daily_b' and table_name = 'plain'")" 30
expect "書いていない表の差" \
  "$(q "select concat_ws(' ', n_tup_ins, n_tup_upd, seq_scan, intervals) from meter.table_daily where tenant = 'daily_a' and table_name = 'inner_t'")" "0 0 0 1"
echo "ok   日次の view に書いた数の差が出た(events:挿入 1000・更新 150 のうち HOT 50・全表走査 $seq、plain:挿入 30)"

bal=$(qf <<'SQL'
select concat_ws(' ', index_name, idx_scans > 2, entry_inserts, table_index_count, index_bytes_change > 0)
from meter.index_balance_daily where tenant = 'daily_a' and table_name = 'events' order by index_name;
SQL
)
expect "events の索引の得と払い" "$bal" "events_n_idx f 1100 3 t
events_pkey t 1100 3 t
events_unused_idx f 1100 3 t"
expect "使われなかった索引の idx_scans" \
  "$(q "select idx_scans from meter.index_balance_daily where tenant = 'daily_a' and index_name = 'events_unused_idx'")" 0
t=$(q "select concat_ws(' ', indexes, unused_indexes, entry_inserts > 0, reset_intervals) from meter.index_balance_tenant_daily where tenant = 'daily_a'")
expect "daily_a の索引の合計" "$t" "6 5 t 0"
q "select tenant_wal_bytes from meter.index_balance_tenant_daily limit 1" >/dev/null
echo "ok   索引の得と払い:events_pkey は読みで引かれ、events_n_idx・events_unused_idx は 0 回のまま 1100 エントリを払った(表 3 本の索引 × HOT でない 1100 行)"

# 容量:日の最大。表と索引の合計は database 全体を超えない
cap=$(qf <<'SQL'
select concat_ws(' ', database_bytes > 0, table_bytes > 0, index_bytes > 0, table_bytes + index_bytes <= database_bytes, samples)
from meter.storage_daily where tenant = 'daily_a';
SQL
)
expect "daily_a の容量" "$cap" "t t t t 2"
live=$(pgdb daily_a "select pg_database_size(current_database())")
last=$(q "select database_bytes from meter.storage_sample where tenant = 'daily_a' order by at desc limit 1")
first=$(q "select database_bytes from meter.storage_sample where tenant = 'daily_a' order by at limit 1")
(( last >= first && last <= live )) || fail "database_bytes:最初 $first、最後 $last、いま $live"
expect "storage_daily の database_bytes は日の最大" "$(q "select database_bytes from meter.storage_daily where tenant = 'daily_a'")" "$(q "select max(database_bytes) from meter.storage_sample where tenant = 'daily_a'")"
echo "ok   容量:daily_a の database $first → $last byte(いま $live)。表 + 索引は database 全体以下"

# ---- 3. pg_stat_reset
pgdb daily_a "select pg_stat_reset()" >/dev/null
pgdb daily_b "select pg_stat_reset()" >/dev/null
# reset の後の累計が前の値を超える(events:前 1500、後 3000)/ 超えない(plain:前 40、後 5)
tenant daily_a daily_a <<'SQL'
insert into events select g, 'r' || g, g + 100000, null from generate_series(2001, 5000) g;
SQL
tenant daily_b daily_b <<'SQL'
insert into plain select g, g from generate_series(100, 104) g;
SQL
sleep 1
pass a
tenant daily_a daily_a <<'SQL'
insert into events select g, 's' || g, g + 200000, null from generate_series(6001, 6007) g;
SQL
sleep 1
pass a
# 日をまたいでも合計は同じ(UTC の 0 時をまたぐ試験の実行でも崩れない)
tot=$(qf <<'SQL'
select concat_ws(' ', sum(n_tup_ins), sum(intervals), sum(reset_intervals)) from meter.table_daily where tenant = 'daily_a' and table_name = 'events';
SQL
)
expect "reset を挟んだ events の挿入の合計・数えた区間・捨てた区間" "$tot" "1007 2 1"
tot=$(qf <<'SQL'
select concat_ws(' ', sum(n_tup_ins), sum(intervals), sum(reset_intervals)) from meter.table_daily where tenant = 'daily_b' and table_name = 'plain';
SQL
)
expect "reset を挟んだ plain の挿入の合計・数えた区間・捨てた区間" "$tot" "30 2 1"
echo "ok   pg_stat_reset の後:累計が前を超えた events も、下回った plain も、戻った区間は捨て(events は挿入 1000 + 7、plain は 30)、reset_intervals に 1 と残る"

# ---- 3b. クラッシュ後の復旧:pg_stat_database.stats_reset は NULL のまま累計だけ 0 に戻る(PG 18)。
# sampler は stats_reset の列に greatest(database の reset, checkpointer の reset) を書くので、復旧も「戻った」区間として捨てる
# pg_stat_reset をしていないテナント(stats_reset は NULL → 復旧後も NULL のまま)
pgdb postgres "create role daily_c login password 'daily_c-pass'" >/dev/null
pgdb postgres "create database daily_c owner daily_c" >/dev/null
pgdb postgres "revoke connect on database daily_c from public" >/dev/null
pgdb postgres "grant connect on database daily_c to daily_c, dleam_sampler" >/dev/null
tenant daily_c daily_c <<'SQL'
create table crash_t(x int);
insert into crash_t select g from generate_series(1, 50) g;
SQL
sleep 1
pass a
expect "クラッシュの前の daily_c の pg_stat_database.stats_reset は NULL" \
  "$(pgdb postgres "select stats_reset is null from pg_stat_database where datname = 'daily_c'")" t
tenant daily_c daily_c <<'SQL'
insert into crash_t select g from generate_series(1, 10) g;
SQL
sleep 1
pass a
PGPASSWORD=daily_c-pass psql -X -q -At -h "$sock" -p "$port_a" -U daily_c -d daily_c -c "select pg_sleep(120)" > /dev/null 2>&1 &
sleeper=$!
sleep 1
victim=$(pgdb postgres "select pid from pg_stat_activity where datname = 'daily_c' and query like 'select pg_sleep(120)%' limit 1")
[[ -n $victim ]] || fail "クラッシュさせる backend が見つからない"
kill -9 "$victim"
wait "$sleeper" 2>/dev/null || true
for _ in $(seq 1 100); do
  [[ $(pgdb postgres "select 1" 2>/dev/null || true) == 1 ]] && break
  sleep 0.3
done
for _ in $(seq 1 100); do
  [[ $(pgdb postgres "select count(*) from pg_stat_replication where application_name = 'b' and state = 'streaming'" 2>/dev/null || true) == 1 ]] && break
  sleep 0.3
done
expect "クラッシュの後に standby が繋ぎ直した" \
  "$(pgdb postgres "select count(*) from pg_stat_replication where application_name = 'b' and state = 'streaming'")" 1
echo "note クラッシュの後の pg_stat_database(daily_c):stats_reset が NULL か = $(pgdb postgres "select stats_reset is null from pg_stat_database where datname = 'daily_c'")、n_tup_ins の累計は 0 に戻った(crash_t = $(pgdb daily_c "select coalesce(n_tup_ins, 0) from pg_stat_user_tables where relname = 'crash_t'"))"
# 復旧の後の書きが、前の採取の累計(60)を超える:stats_reset を見なければ 240 を数えてしまう
tenant daily_c daily_c <<'SQL'
insert into crash_t select g from generate_series(1, 300) g;
SQL
sleep 1
pass a
tot=$(q "select concat_ws(' ', sum(n_tup_ins), sum(intervals), sum(reset_intervals)) from meter.table_daily where tenant = 'daily_c' and table_name = 'crash_t'")
expect "クラッシュを挟んだ crash_t の挿入の合計・数えた区間・捨てた区間" "$tot" "10 1 1"
tenant daily_c daily_c <<'SQL'
insert into crash_t select g from generate_series(1, 5) g;
SQL
sleep 1
pass a
tot=$(q "select concat_ws(' ', sum(n_tup_ins), sum(intervals), sum(reset_intervals)) from meter.table_daily where tenant = 'daily_c' and table_name = 'crash_t'")
expect "クラッシュの次の区間は数える" "$tot" "15 2 1"
echo "ok   クラッシュ後の復旧:累計が戻ったので、書きが前の累計を超えていても捨て(挿入 10 + 5、240 を数えない)、reset_intervals に 1 と残る"

# ---- 4. 合成の行で view の規則を引く(台・database・stats_reset の変化、日またぎ)
q "delete from meter.table_sample where tenant = 'vt'; delete from meter.index_sample where tenant = 'vt'" >/dev/null
qf <<'SQL' >/dev/null
-- table_sample(at, node, tenant, db_oid, stats_reset, relid, schema, table, table_bytes, index_bytes, index_count,
--              seq_scan, idx_scan, n_tup_ins, n_tup_upd, n_tup_hot_upd, n_tup_del)。relid 1 を節ごとに見る
INSERT INTO meter.table_sample VALUES
  -- node n1:D1 23:00 に最初(基準)→ D2 01:00 +50 → 02:00 累計が戻る(同じ stats_reset)→ 03:00 +20 → 04:00 stats_reset が替わる(累計は大きい)
  --         → 05:00 +10 → 08:00 database が作り直された(db_oid が替わる)
  ('2026-01-01 23:00+00', 'n1', 'vt', 1, '2026-01-01 00:00+00', 1, 's', 't', 100, 10, 1, 5, 5, 100, 10, 5, 1),
  ('2026-01-02 01:00+00', 'n1', 'vt', 1, '2026-01-01 00:00+00', 1, 's', 't', 110, 10, 1, 7, 6, 150, 12, 6, 2),
  ('2026-01-02 02:00+00', 'n1', 'vt', 1, '2026-01-01 00:00+00', 1, 's', 't', 110, 10, 1, 1, 1, 20, 1, 1, 0),
  ('2026-01-02 03:00+00', 'n1', 'vt', 1, '2026-01-01 00:00+00', 1, 's', 't', 120, 10, 1, 3, 2, 40, 2, 1, 0),
  ('2026-01-02 04:00+00', 'n1', 'vt', 1, '2026-01-02 03:30+00', 1, 's', 't', 130, 10, 1, 9, 9, 500, 50, 20, 9),
  ('2026-01-02 05:00+00', 'n1', 'vt', 1, '2026-01-02 03:30+00', 1, 's', 't', 140, 10, 1, 10, 10, 510, 52, 20, 9),
  ('2026-01-02 08:00+00', 'n1', 'vt', 2, '2026-01-02 07:30+00', 1, 's', 't', 150, 10, 1, 1, 1, 5, 0, 0, 0),
  -- node n2(切り替えの後の台):最初の採取は基準になるだけ(n1 の値との差は引かない。累計 9000 は n1 より桁が大きい)→ +100
  ('2026-01-02 06:00+00', 'n2', 'vt', 1, NULL, 1, 's', 't', 140, 10, 1, 90, 90, 9000, 900, 90, 90),
  ('2026-01-02 07:00+00', 'n2', 'vt', 1, NULL, 1, 's', 't', 145, 10, 1, 95, 95, 9100, 910, 95, 91);
SQL
v=$(qf <<'SQL'
select concat_ws(' ', day, n_tup_ins, n_tup_upd, n_tup_hot_upd, n_tup_del, seq_scan, idx_scan, intervals, reset_intervals, table_bytes)
from meter.table_daily where tenant = 'vt' order by day;
SQL
)
expect "合成:table_daily" "$v" "2026-01-01 0 0 0 0 0 0 0 0 100
2026-01-02 180 15 6 2 10 8 4 3 150"
echo "ok   合成の行:戻った区間(負の差・stats_reset の変化・database の作り直し)は捨て、台が替わった区間は引かず、日またぎの差は後の日に入る"

qf <<'SQL' >/dev/null
-- index_sample(at, node, tenant, db_oid, stats_reset, indexrelid, table_relid, schema, table, index, is_unique, is_primary, index_bytes, idx_scan)
INSERT INTO meter.index_sample VALUES
  ('2026-01-01 23:00+00', 'n1', 'vt', 1, NULL, 7, 1, 's', 't', 'i', false, false, 8192, 10),
  ('2026-01-02 01:00+00', 'n1', 'vt', 1, NULL, 7, 1, 's', 't', 'i', false, false, 24576, 25),
  ('2026-01-02 02:00+00', 'n1', 'vt', 1, NULL, 7, 1, 's', 't', 'i', false, false, 16384, 3),
  ('2026-01-02 03:00+00', 'n1', 'vt', 1, NULL, 7, 1, 's', 't', 'i', false, false, 16384, 8);
SQL
v=$(qf <<'SQL'
select concat_ws(' ', day, idx_scans, index_bytes, index_bytes_change, intervals, reset_intervals) from meter.index_daily where tenant = 'vt' order by day;
SQL
)
expect "合成:index_daily(大きさの増減は戻った区間でも引く)" "$v" "2026-01-01 0 8192 0 0 0
2026-01-02 20 24576 8192 2 1"
echo "ok   合成の行:索引の idx_scans は戻った区間を捨て(15 + 5)、大きさの増減は +16384 − 8192 + 0 = +8192"
q "delete from meter.table_sample where tenant = 'vt'; delete from meter.index_sample where tenant = 'vt'" >/dev/null

# 切り替えて戻す(A → B → A):大きさは物理的に複製された同じ物なので、台を問わず隣り合う採取どうしの差で、二重に数えない
qf <<'SQL' >/dev/null
INSERT INTO meter.index_sample VALUES
  ('2026-01-03 01:00+00', 'n1', 'vs', 1, NULL, 9, 1, 's', 't', 'i', false, false, 100, 1),
  ('2026-01-03 02:00+00', 'n2', 'vs', 1, NULL, 9, 1, 's', 't', 'i', false, false, 110, 1),
  ('2026-01-03 03:00+00', 'n2', 'vs', 1, NULL, 9, 1, 's', 't', 'i', false, false, 150, 1),
  ('2026-01-03 04:00+00', 'n1', 'vs', 1, NULL, 9, 1, 's', 't', 'i', false, false, 160, 1);
SQL
expect "合成:A → B → A の index_bytes_change(10 + 40 + 10。台ごとに引くと 100)" \
  "$(q "select index_bytes_change from meter.index_daily where tenant = 'vs'")" 60
echo "ok   合成の行:A(100)→ B(110, 150)→ A(160)で index_bytes_change は 60(二重に数えない)"
q "delete from meter.index_sample where tenant = 'vs'" >/dev/null

# ---- 5. standby では採らない / 常駐の thread / DDL の流し直し
if pg_isready -q -h "$sock" -p "$port_b"; then
  b_target=$(conn "$port_b" dleam_sampler sampler)
  python3 "$sampler" --node b-skip --storage-only --ticks 1 --instance "b,$b_target" --target "$target" 2> "$ci/sampler-storage-b.log" \
    || fail "standby に向けた 1 時間の段が失敗した"
  expect "standby の storage_sample の行" "$(q "select count(*) from meter.storage_sample where node = 'b-skip'")" 0
  grep -q 'standby; skipped' "$ci/sampler-storage-b.log" || fail "standby を飛ばした log が無い"
  echo "ok   standby に向けた採取は何も採らない(統計は台ごとで、standby の値は 0 のままなので)"
else
  echo "skip standby の確かめ(port $port_b に standby が無い)"
fi

q "delete from meter.cpu_sample where node = 'thread'; delete from meter.storage_sample where node = 'thread'" >/dev/null
python3 "$sampler" --node thread --interval 1 --ticks 4 --storage-interval 2 --instance "a,$target" \
  --target "$target" 2> "$ci/sampler-storage-thread.log" || fail "常駐の段(thread)が失敗した"
n=$(q "select count(distinct at) from meter.storage_sample where node = 'thread' and tenant = 'daily_a'")
(( n >= 1 )) || fail "thread の段が storage_sample を書かなかった(log: $ci/sampler-storage-thread.log)"
c=$(q "select count(distinct at) from meter.cpu_sample where node = 'thread'")
(( c >= 3 )) || fail "thread の段と並んで、10 秒ごとの CPU の採取が $c 周期に止まった"
echo "ok   常駐の段は別の thread:storage_sample $n 回、その間も CPU の採取は $c 周期(1 秒周期)"

# ---- 6. 1 テナントが全テナントの採取を止めない
# 6a. テナントが ALTER DATABASE … SET client_encoding = 'LATIN1' と非 ASCII の表の名を置く(採取の decode が落ちて全体が失敗した)
pgdb postgres "create role daily_e login password 'daily_e-pass'" >/dev/null
pgdb postgres "create database daily_e owner daily_e" >/dev/null
pgdb postgres "revoke connect on database daily_e from public" >/dev/null
pgdb postgres "grant connect on database daily_e to daily_e, dleam_sampler" >/dev/null
tenant daily_e daily_e <<'SQL'
create table "café_é"(id int primary key);
insert into "café_é" select g from generate_series(1, 5) g;
SQL
pgdb postgres "alter database daily_e set client_encoding = 'LATIN1'" >/dev/null
q "truncate meter.gap" >/dev/null
pass a
expect "LATIN1 のテナントの表の名(UTF-8 のまま入る)" \
  "$(q "select count(*) from meter.table_sample where tenant = 'daily_e' and table_name = 'café_é'")" \
  "$(q "select count(*) from meter.storage_sample where tenant = 'daily_e'")"
expect "LATIN1 のテナントが読めた(gap に残らない)" "$(q "select count(*) from meter.gap where reason like 'tenant_unreadable daily_e%'")" 0
expect "ほかのテナントも同じ回に採れた" \
  "$(q "select count(*) from meter.storage_sample s where tenant in ('daily_a', 'daily_b', 'daily_e') and at = (select max(at) from meter.storage_sample)")" 3
echo "ok   ALTER DATABASE … SET client_encoding = 'LATIN1' と非 ASCII の表の名のテナントも、UTF-8 のまま採れ、ほかのテナントの採取を止めない"

# 6b-d. 読みの例外・書けない記録・上限・write の log(sampler の中を直接呼ぶ)
SAMPLER=$sampler TARGET=$target ADMIN=$(conn "$port_a" postgres postgres) python3 - <<'PY' || fail "sampler の中の確かめが落ちた"
import importlib.util, io, os, sys, contextlib

spec = importlib.util.spec_from_file_location("dleam_sample", os.environ["SAMPLER"])
m = importlib.util.module_from_spec(spec)
spec.loader.exec_module(m)
target = os.environ["TARGET"]
admin = os.environ["ADMIN"]   # 読み返しと掃除は superuser(採取の role は INSERT だけ)


def sampler(**kw):
    argv = ["--node", "harness", "--instance", f"a,{target}", "--target", kw.pop("target", target)]
    for k, v in kw.items():
        argv += [f"--{k.replace('_', '-')}", str(v)]
    a = m.parse_args(argv)
    s = m.Sampler(a)
    return a, s, m.StorageSampler(a, s)


def rows(sql):
    r = m.psql(admin, sql)
    assert r.returncode == 0, r.stderr
    return [ln for ln in r.stdout.splitlines() if ln]


def check(cond, msg):
    if not cond:
        print(f"FAIL {msg}", file=sys.stderr)
        sys.exit(1)


rows("delete from meter.storage_sample where node = 'harness'; delete from meter.table_sample where node = 'harness'; "
     "delete from meter.index_sample where node = 'harness'; delete from meter.gap where node = 'harness'")

# 6b. 1 テナントの読みが例外(decode など)で抜けても、ほかのテナントは採れ、そのテナントは gap に残る
a, s, st = sampler()
orig = st.read_tenant
def flaky(inst, database, db_oid, now):
    if database == "daily_e":
        raise UnicodeDecodeError("utf-8", b"\xe9", 0, 1, "invalid continuation byte")
    return orig(inst, database, db_oid, now)
st.read_tenant = flaky
buf = io.StringIO()
with contextlib.redirect_stderr(buf):
    st.pass_once(1_800_000_000.0)
check(not st.pending, f"書けるのに溜まった: {len(st.pending)}")
got = rows("select tenant from meter.storage_sample where node = 'harness' order by tenant")
check("daily_a" in got and "daily_b" in got and "daily_e" not in got, f"例外のテナントだけ抜けるはず: {got}")
gaps = rows("select reason from meter.gap where node = 'harness' and kind = 'storage_sample'")
check(gaps == ["tenant_unreadable daily_e"], f"gap: {gaps}")
check("daily_e" in buf.getvalue() and "UnicodeDecodeError" in buf.getvalue(), "例外の log が無い")
print("ok   読みの例外はテナントごとに受け、そのテナントだけ tenant_unreadable の gap に残る(ほかは採れる)")
rows("delete from meter.storage_sample where node = 'harness'; delete from meter.table_sample where node = 'harness'; "
     "delete from meter.index_sample where node = 'harness'; delete from meter.gap where node = 'harness'")

# 6c. 書けない記録が 1 つあっても、ほかのテナントは書ける。通らない記録は溜めに残る(送り直しで重ならない)
a, s, st = sampler()
good = st.read_tenant(target, "daily_a", int(rows("select oid from pg_database where datname = 'daily_a'")[0]), 1_800_000_100.0)
good2 = st.read_tenant(target, "daily_b", int(rows("select oid from pg_database where datname = 'daily_b'")[0]), 1_800_000_100.0)
bad = st.read_tenant(target, "daily_e", int(rows("select oid from pg_database where datname = 'daily_e'")[0]), 1_800_000_100.0)
bad["sample"]["database_bytes"] = 10 ** 30   # bigint を超える ── 書きが SQL の誤りで落ちる
st.pending = [good, bad, good2]
st.pending_rows = sum(r.get("rows", 1) for r in st.pending)
buf = io.StringIO()
with contextlib.redirect_stderr(buf):
    ok = st.flush()
check(ok is False and len(st.pending) == 1 and st.pending[0]["sample"]["tenant"] == "daily_e", f"通らない 1 件だけが残るはず: {st.pending}")
got = rows("select tenant from meter.storage_sample where node = 'harness' order by tenant")
check(got == ["daily_a", "daily_b"], f"ほかのテナントは書けるはず: {got}")
# 6e. write の失敗の log に ERROR の行が出る(最後の行の `^` だけにならない)
check("ERROR:" in buf.getvalue() and "out of range" in buf.getvalue(), f"write の失敗の log に ERROR の行が無い: {buf.getvalue()!r}")
# 送り直しで重ならない(同じ行を 2 回流しても増えない)
bad["sample"]["database_bytes"] = 1
st.pending = [good, bad, good2]
check(st.flush() is True and not st.pending, "直した記録は書けるはず")
got = rows("select tenant from meter.storage_sample where node = 'harness' order by tenant")
check(got == ["daily_a", "daily_b", "daily_e"], f"送り直しで重ならず、通らなかった分が足される: {got}")
print("ok   書けない記録が 1 つあっても、ほかのテナントは書ける(テナントごとの取引)。通らない記録は溜めに残り、直れば足されて重ならない")
print("ok   write の失敗の log に ERROR の行が出る")
rows("delete from meter.storage_sample where node = 'harness'; delete from meter.table_sample where node = 'harness'; "
     "delete from meter.index_sample where node = 'harness'; delete from meter.gap where node = 'harness'")

# 6d. --max-storage-buffer は書けずに残った分にだけ当てる
a, s, st = sampler(max_storage_buffer=1)
buf = io.StringIO()
with contextlib.redirect_stderr(buf):
    st.pass_once(1_800_000_200.0)
check(st.lost == 0 and not st.pending, f"書き先が健全なのに削った: lost={st.lost} pending={len(st.pending)}")
n = int(rows("select count(distinct tenant) from meter.storage_sample where node = 'harness'")[0])
check(n >= 3, f"上限 1 でも全テナントが書けるはず: {n}")
check(not rows("select 1 from meter.gap where node = 'harness' and reason = 'buffer_full'"), "buffer_full の gap が出た")
# 書き先が止まっていれば削る
rows("delete from meter.storage_sample where node = 'harness'; delete from meter.table_sample where node = 'harness'; "
     "delete from meter.index_sample where node = 'harness'")
a, s, st = sampler(max_storage_buffer=1, target="host=/nonexistent port=1 dbname=dleam_meter user=dleam_sampler")
with contextlib.redirect_stderr(buf):
    st.pass_once(1_800_000_300.0)
check(st.lost > 0 and len(st.pending) == 1, f"書けなければ上限で削るはず: lost={st.lost} pending={len(st.pending)}")
print("ok   --max-storage-buffer は書けずに残った分にだけ当たる(書き先が健全なら大きな採取も削らない。止まっていれば削る)")
rows("delete from meter.storage_sample where node = 'harness'; delete from meter.table_sample where node = 'harness'; "
     "delete from meter.index_sample where node = 'harness'; delete from meter.gap where node = 'harness'")
PY

psql -X -q -v ON_ERROR_STOP=1 -h "$sock" -p "$port_a" -U postgres -d dleam_meter -f "$meter_ddl" > "$ci/meter-ddl-rerun.log" 2>&1 \
  || fail "DDL の流し直しが失敗した($ci/meter-ddl-rerun.log)"
echo "ok   infra/meter/dleam_meter.sql は流し直せる"

cleanup_db
q "truncate meter.storage_sample, meter.table_sample, meter.index_sample, meter.gap" >/dev/null
q "delete from meter.cpu_sample where node in ('thread', 'b-skip')" >/dev/null
echo "sampler-daily: all passed"
