#!/usr/bin/env bash
# 発行した role と前段の枠(契約 2026-11-20_03 roles 便)を CI の台で通す。cluster.sh up の直後の状態から始める。
#
#   roles-front.sh      env: DLEAM_PORT_A / DLEAM_FRONT_A / DLEAM_CI_DIR
#
# 台 a に本物の払い出し(tenant-provision.sh)・台帳(ledger-provision.sh)・発行(tenant-role.sh)を手元の形で流し、前段 a に /sql を流す。
# 1. 発行した role の鍵で /sql に入れる(予約名・出口の role・DDL の口の見分けにかからない。current_user が role の名)。許されない表は 400 / 42501
# 2. **同時実行の枠は database ごとに 1 つ**(アプリの側の全部の role で 2 本):role を 3 つ発行して /sql を同時に流すと、実行しているのは 2 本まで、
#    3 本目は枠を待つ(待ちの内に空けば通る)・待ちを使い切れば 503(Retry-After)
# 3. **接続の数は database に 2 本まで**:3 つの role で交互に・同時に流し続けても、前段の backend(application_name = dleam-front)の数が
#    台の側で数えて 2 を超えない(遊んでいる接続を含む)
# 4. **回した時は古い鍵がすぐ通らない**:rotate が前段の forget_dir に置く知らせで、その role の印とプールを捨て、rotate 自身が古い鍵で入っていた backend を切る。
#    対照:知らせを届けない回でも backend が切れているので、古い鍵は通らない(front2 便で替えた。前は印の間通った)。取り消した role もすぐ通らない
set -euo pipefail
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# 試しの台の port(61000〜65535 の内。ports.sh)
. "$here/ports.sh"
front_dir=$(cd "$here/../.." && pwd)
cluster=$here/cluster.sh
port_a=$DLEAM_PORT_A
front_a=$DLEAM_FRONT_A
sock=$("$cluster" sock)
ci=${DLEAM_CI_DIR:-$front_dir/.ci}
pg_bin=${PG_BIN:-/usr/lib/postgresql/18/bin}
state=$ci/roles-state
keys=$ci/roles-keys
rm -rf "$state" "$keys"; mkdir -p "$state" "$keys" "$ci/forget-a"; chmod 700 "$keys"
export PGPASSWORD=postgres
fail() { echo "FAIL roles-front: $*" >&2; exit 1; }
ok() { echo "ok   $*"; }
S() { psql -X -q -At -h "$sock" -p "$port_a" -U postgres -d "${1:-postgres}" -c "$2"; }
rsh() { DLEAM_FORGET_DIR=${FORGET_DIR:-$ci/forget-a} "$here/roles-local.sh" "$sock" "$port_a" "$pg_bin" "$state" tenant-role "$@"; }
pwof() { sed -n 's/^TENANT_PASSWORD=//p' "$1"; }

# 前の回の残り(手元で打ち直す時)を消す
S postgres "drop database if exists rl with (force)" >/dev/null
for r in $(S postgres "select rolname from pg_roles where starts_with(rolname, 'rl__') or rolname in ('rl', 'dleam_ddl_rl')"); do S postgres "drop role \"$r\"" >/dev/null; done
[ "$(S postgres "select count(*) from pg_database where datname = 'dleam_ledger'")" = 0 ] || S dleam_ledger "delete from ledger.roles where database = 'rl'" >/dev/null
"$here/roles-local.sh" "$sock" "$port_a" "$pg_bin" "$state" ledger-provision >/dev/null
"$here/provision-local.sh" "$sock" "$port_a" "$pg_bin" "$state" rl >/dev/null
RL_PW=$(pwof "$state/tenants/rl.env")
PGPASSWORD=$RL_PW psql -X -q -h "$sock" -p "$port_a" -U rl -d rl -c "create table t(id serial primary key, v text); insert into t(v) values ('x'); create table hidden(k text); insert into hidden values ('h')" >/dev/null
for l in r1 r2 r3; do rsh create rl $l --type readwrite --key-file "$keys/$l.env" >/dev/null 2>&1 || fail "role $l を発行できない"; done
rsh create rl ro --type tables --tables t:read --key-file "$keys/ro.env" >/dev/null 2>&1 || fail "role ro を発行できない"

# 1 要求:sql [role の鍵の file] <SQL> → 本文を $out.body、status と時間(ms)を stdout に "<status> <ms>"
req() { # req <key file> <SQL> <out prefix> [<password を替える>]
  local f=$1 q=$2 out=$3 pw role t0 t1 code
  role=$(sed -n 's/^TENANT_ROLE=//p' "$f"); pw=${4:-$(pwof "$f")}
  t0=$(date +%s%N)
  code=$(curl -s -o "$out.body" -D "$out.hdr" -w '%{http_code}' -XPOST "http://127.0.0.1:$front_a/sql" \
    -H "Neon-Connection-String: postgres://$role:$pw@x/rl" -H 'Neon-Raw-Text-Output: true' \
    --data-binary "$(jq -cn --arg q "$q" '{query: $q}')" --max-time 20) || code=000
  t1=$(date +%s%N)
  echo "$code $(( (t1 - t0) / 1000000 ))" > "$out.res"
}
status() { cut -d' ' -f1 "$1.res"; }
ms() { cut -d' ' -f2 "$1.res"; }
# 前段の backend(台の側で数える。遊んでいる接続を含む。DDL の口の role は別)
front_backends() { S rl "select count(*) from pg_stat_activity where datname = 'rl' and application_name = 'dleam-front' and usename not like 'dleam\_ddl\_%'"; }
T=$ci/roles-front-tmp; mkdir -p "$T"
# 終わったら(落ちても)台に残さない:後の段(採取の段はテナントの database を数える)に見えない形に戻す
cleanup() {
  S postgres "drop database if exists rl with (force)" >/dev/null 2>&1 || true
  for r in $(S postgres "select rolname from pg_roles where starts_with(rolname, 'rl__') or rolname in ('rl', 'dleam_ddl_rl')" 2>/dev/null); do S postgres "drop role \"$r\"" >/dev/null 2>&1 || true; done
  S postgres "drop database if exists dleam_ledger with (force)" >/dev/null 2>&1 || true
  rm -rf "$T" "$ci/forget-nowhere" "$keys"
}
trap cleanup EXIT

# ---- 1. 発行した role の鍵で入れる
req "$keys/r1.env" "select current_user" "$T/a1"
[ "$(status "$T/a1")" = 200 ] || fail "発行した role の鍵で /sql に入れない($(cat "$T/a1.res") $(cat "$T/a1.body"))"
jq -e '.rows[0].current_user == "rl__r1"' "$T/a1.body" >/dev/null || fail "current_user が rl__r1 でない: $(cat "$T/a1.body")"
ok "発行した role の鍵で /sql に入れる(current_user = rl__r1。予約名・出口の role の見分けにかからない)"
req "$keys/ro.env" "select count(*) from t" "$T/a2"; [ "$(status "$T/a2")" = 200 ] || fail "tables の role が許した表を読めない: $(cat "$T/a2.body")"
req "$keys/ro.env" "select * from hidden" "$T/a3"
{ [ "$(status "$T/a3")" = 400 ] && jq -e '.code == "42501"' "$T/a3.body" >/dev/null; } || fail "許されない表が 42501 で断られない: $(cat "$T/a3.res") $(cat "$T/a3.body")"
ok "許された表だけ読める(許されない表は 400 / 42501)"

# ---- 2. 枠:role を 3 つ発行して同時に流す(同時実行は database に 2 本)
sample_active() { # 同時に走っている文の数(台の側。発行した role の物)の最大を $1 に書く。$2 秒の間
  local end=$((SECONDS + $2)) max=0 n
  while ((SECONDS < end)); do
    n=$(S rl "select count(*) from pg_stat_activity where datname = 'rl' and state = 'active' and usename like 'rl\_\_%' and query like '%pg_sleep%'")
    ((n > max)) && max=$n
    sleep 0.1
  done
  echo "$max" > "$1"
}
sample_active "$T/max1" 3 &
smp=$!
sleep 0.2
pids=()
for l in r1 r2 r3; do req "$keys/$l.env" "select pg_sleep(1.2)" "$T/b-$l" & pids+=($!); sleep 0.05; done
wait "${pids[@]}" "$smp"
max=$(cat "$T/max1")
[ "$max" = 2 ] || fail "同時に走る文が ${max}(2 を期待。3 つの role で database の枠を分け合うこと)"
for l in r1 r2 r3; do [ "$(status "$T/b-$l")" = 200 ] || fail "role $l が $(cat "$T/b-$l.res")(枠の待ちの内に空けば通る)"; done
slow=$(for l in r1 r2 r3; do ms "$T/b-$l"; done | sort -n | tail -n 1)
[ "$slow" -ge 2200 ] || fail "3 本目が待っていない(いちばん遅い物 ${slow} ms。1200 ms の文が 2 本ずつ流れれば 2400 ms 前後)"
ok "3 つの role で同時に流す:走る文は 2 本まで(最大 $max)、3 本目は枠を待って通る(いちばん遅い物 ${slow} ms)"
# 待ちを使い切る(枠の待ち 2 秒、文は 4 秒):3 本目は 503
pids=()
for l in r1 r2 r3; do req "$keys/$l.env" "select pg_sleep(4)" "$T/c-$l" & pids+=($!); sleep 0.05; done
wait "${pids[@]}"
n503=$(for l in r1 r2 r3; do status "$T/c-$l"; done | grep -c '^503$')
[ "$n503" = 1 ] || fail "待ちを使い切った要求が 503 でない($(for l in r1 r2 r3; do status "$T/c-$l"; done | paste -sd' '))"
b=$(for l in r1 r2 r3; do [ "$(status "$T/c-$l")" = 503 ] && echo "$T/c-$l"; done)
grep -qi '^retry-after:' "$b.hdr" || fail "503 に Retry-After が無い"
ok "待ちを使い切れば 3 本目は 503(Retry-After 付き)、ほかの 2 本は通る"

# ---- 3. 接続の数:3 つの role で交互・同時に流しても、前段の backend は database に 2 本まで
peak=0
for i in $(seq 1 12); do
  l=r$(( i % 3 + 1 ))
  req "$keys/$l.env" "select $i" "$T/d$i"
  [ "$(status "$T/d$i")" = 200 ] || fail "交互の要求が通らない($(cat "$T/d$i.res"))"
  n=$(front_backends); ((n > peak)) && peak=$n
done
for rep in 1 2 3; do
  pids=()
  for l in r1 r2 r3 ro; do req "$keys/$l.env" "select pg_sleep(0.3), 1 from t" "$T/e-$l-$rep" & pids+=($!); done
  for _ in $(seq 1 6); do n=$(front_backends); ((n > peak)) && peak=$n; sleep 0.1; done
  wait "${pids[@]}"
done
[ "$peak" -le 2 ] || fail "前段の backend が最大 ${peak} 本(database に 2 本まで)"
ok "3 つの role で交互・同時に 12 + 12 回流しても、前段の backend は database に最大 $peak 本(遊んでいる接続を含む。2 以下)"
# 前の台の見積り:database の CONNECTION LIMIT 8 の内(HTTP 2 + DDL 2 + 採取 1 + /v2 3)
[ "$(S postgres "select datconnlimit from pg_database where datname = 'rl'")" = 8 ] || fail "database の CONNECTION LIMIT が 8 でない"

# ---- 4. 回した時:前段の印とプールを捨てる
OLD=$(pwof "$keys/r1.env")
req "$keys/r1.env" "select 1" "$T/f0"; [ "$(status "$T/f0")" = 200 ] || fail "回す前の鍵が通らない"
rsh rotate rl r1 --key-file "$keys/r1.new" >/dev/null 2>&1 || fail "rotate が落ちた"
t_rot=$SECONDS
# 前段が知らせを読む(1 秒おき)。負荷で遅れても数秒の内に効くこと(8 秒まで待ち、効くまでの秒を出す)
until req "$keys/r1.env" "select 1" "$T/f2" "$OLD"; [ "$(status "$T/f2")" = 400 ] || ((SECONDS - t_rot > 8)); do sleep 0.2; done
lag=$((SECONDS - t_rot))
if [ "$(status "$T/f2")" != 400 ]; then
  echo "診断:forget dir = $(ls -la "$ci/forget-a" 2>&1 | tr '\n' ';')" >&2
  echo "診断:PG に古い鍵で直に繋ぐ → $(PGPASSWORD=$OLD psql -X -At -h "$sock" -p "$port_a" -U rl__r1 -d rl -c 'select 1' 2>&1 | head -1)" >&2
  echo "診断:backend → $(S postgres "select usename || '/' || state || '/' || backend_start::time(2) from pg_stat_activity where datname = 'rl' and application_name = 'dleam-front'" | tr '\n' ';')" >&2
  echo "診断:body → $(cat "$T/f2.body" | head -c 200)" >&2
  fail "回した後の古い鍵が ${lag} 秒たっても通る($(cat "$T/f2.res"))"
fi
req "$keys/r1.new" "select 1" "$T/f1"; [ "$(status "$T/f1")" = 200 ] || fail "回した後の新しい鍵が通らない($(cat "$T/f1.res") $(cat "$T/f1.body"))"
ok "回した後:古い鍵は(印を覚えていた role でも)${lag} 秒以内に通らなくなり、新しい鍵は通る"
# 対照(front2 便で替えた):知らせを届けない回(別の dir に置く)でも、rotate は古い鍵で入っていた backend を切る(roles P1-1)ので、
# 前段の遊んでいる接続(印を覚えていた role の pool)は死に、古い鍵は 400 で通らない。前は auth_ttl_ms の間 200 で通った(backend を切らなかった)。
# 「知らせ(forget)」は印とプールを捨てる側、「切る」は PG の側。後者が効いていることをここで見る
OLD2=$(pwof "$keys/r1.new")
req "$keys/r1.new" "select 1" "$T/g0"; [ "$(status "$T/g0")" = 200 ] || fail "対照の前の鍵が通らない"
mkdir -p "$ci/forget-nowhere"
FORGET_DIR=$ci/forget-nowhere rsh rotate rl r1 --key-file "$keys/r1.new2" >/dev/null 2>&1 || fail "対照の rotate が落ちた"
sleep 3
req "$keys/r1.new" "select 1" "$T/g1" "$OLD2"
[ "$(status "$T/g1")" = 400 ] || fail "対照:知らせを届けなかった回でも、rotate が古い鍵の backend を切るので古い鍵は通らないはず($(cat "$T/g1.res"))。backend を切っていない"
ok "対照:知らせを届けない回でも、rotate が古い鍵で入っていた backend を切る(roles P1-1)ので、古い鍵は 400 で通らない(forget の知らせが無くても)"
# 取り消し
req "$keys/r2.env" "select 1" "$T/h0"; [ "$(status "$T/h0")" = 200 ] || fail "取り消す前の鍵が通らない"
rsh delete rl r2 >/dev/null 2>&1 || fail "delete が落ちた"
t_del=$SECONDS
until req "$keys/r2.env" "select 1" "$T/h1"; [ "$(status "$T/h1")" = 400 ] || ((SECONDS - t_del > 8)); do sleep 0.2; done
[ "$(status "$T/h1")" = 400 ] || fail "取り消した role の鍵が通る($(cat "$T/h1.res"))"
ok "取り消した role の鍵はすぐ通らない(role が無く、前段の接続・印も捨てられる)"
echo "roles-front: all passed"
