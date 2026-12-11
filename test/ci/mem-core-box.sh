#!/usr/bin/env bash
# 便 M6a:本物の核(business/dleam-core の staging を台で build した物)の前に前段を 1 つ置き、核のメモリの断り・見張りの切り・遊ぶ接続の閉じが
# 全テナントのプールの捨て(distrust)にならないことを見る。binbox の台(核の像)の上で。
#   母艦: binbox up <名>
#         binbox run <名> <核の木> -- bash '~/dleam-core-poc/ci/binbox/core-build.sh' all      核を台で build(母艦では build しない)
#         front/test/ci/mem-core-box.sh send <名> <前段の shipment の tgz>   この台本と shipment と OTP の版を台の /tmp/m6aw へ送り、台で box を流して
#                                                                         build/m6a/core-box${TAG:-}.txt へ
#   台:   bash /tmp/m6aw/mem-core-box.sh box [m1 m2 m3 m4]
# 台の中:核(scram・admin socket・強制あり・同期の名 ANY 1 (s1) と受けの WAL の node s1)を cgroup v2 の m6abox の中で起こす(見張りの線を
# memory.high で動かす。核の scripts/exp/m5-box.sh の i と同じ形)。前段は engine core で 1 つ。テナントは A(m6a_a)・B(m6a_b、横で流し続ける側)・
# C(m6a_c)・D(m6a_d)。brief の「A」は段ごとに別のテナントにする(前の段で太った A の遊ぶ接続を、次の段の見張りが先に閉じないように)。
#   m1 核の帳簿の断り:A の frame.mem を 32MB にし、A の重い問い(string_agg)が ERROR 53200 → A は 400 / 53200、その間の B の要求は全部 200、前段の log に
#      全プールの捨ての行が無い
#   m2 核の見張りの切り:D の問いが太り終えたら sequence m6a_m2_seq を進めて眠り続ける(自分では終わらない)。sequence が進んだのを見てから線(memory.high の
#      95%)を使いの下へ置く → 見張りが D の箱を FATAL 53200 で切る(log `mem watch: cut tenant=m6a_d`)→ D は 400 / 53200(DETAIL は見張りの文)、その間の
#      B の要求は全部 200、全プールの捨ての行が無い、D の次の要求は 200
#   m3 遊ぶ接続の閉じ:C の問いで C の前段の接続(プールで遊ぶ)を太らせ、線を使いの下へ置く → 見張りが閉じる(log `mem watch: closing an idle session tenant=m6a_c`、
#      FATAL 57P05)→ C の次の要求は 200、全プールの捨ての行が無い
#   m4 壊していないこと:A の眠り続ける(自分では終わらない)session を基盤の役の pg_terminate_backend で切る(FATAL 57P01、管理者の停止)→ A は 503、前段の log に全プールの捨ての行が出る
# 待ちは全部「条件が成るまで」(上限は成らなかった時に落とすためだけ。役員 11-27)。成らなかった待ちは note で先へ進まず、その項を FAIL にして段を降りる
# (M6a ゲート 2 の P0-1)。切る問いは自分では終わらない形(切られるか、前段の statement_timeout で 57014 になって FAIL)で、壁時計の窓で合否が決まらない。
# 合否は性質だけ(数の線を置かない)。各項目は ok / FAIL、最後に PASS か FAIL
set -uo pipefail
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)

if [ "${1:-}" = send ]; then
  name=${2:?usage: mem-core-box.sh send <binbox の名> <shipment の tgz> [段...]} ship=${3:?shipment の tgz}; shift 3
  repo=$(cd "$here/../../.." && pwd)
  ip=$(cat "$HOME/.cache/binbox/$name/ip") || { echo "台 $name の ip が無い(binbox up)"; exit 1; }
  key=${BINBOX_KEY:-$HOME/.config/harness/dleam-core-poc/key.pem}
  so=(-i "$key" -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o LogLevel=ERROR -o ConnectTimeout=8 -o ServerAliveInterval=15 -o IdentitiesOnly=yes -o ForwardAgent=no)
  t=$(mktemp -d); mkdir -p "$t/m6aw"
  cp "$here/mem-core-box.sh" "$t/m6aw/"; cp "$ship" "$t/m6aw/front.tgz"
  grep -E '^OTP_(VERSION|SHA256)=' "$repo/infra/hosts.env" > "$t/m6aw/otp.env"
  tar -C "$t" -czf - m6aw | ssh "${so[@]}" "ubuntu@$ip" 'rm -rf /tmp/m6aw && tar -C /tmp -xzf -' || { echo "送れない"; exit 1; }
  rm -rf "$t"; mkdir -p "$repo/build/m6a"
  ssh "${so[@]}" "ubuntu@$ip" "bash /tmp/m6aw/mem-core-box.sh box $*" 2>&1 | tee "$repo/build/m6a/core-box${TAG:-}.txt"
  rc=${PIPESTATUS[0]}
  # 台の log(核・前段)を母艦へ写す(台は 2 本目の流しで消える)
  ssh "${so[@]}" "ubuntu@$ip" 'tar -C $HOME/runs --exclude=m6a/walsend.key -czf - m6a' > "$repo/build/m6a/core-box${TAG:-}-logs.tgz" 2>/dev/null || true
  exit "$rc"
fi
[ "${1:-}" = box ] || { sed -n '2,20p' "$0"; exit 2; }
shift; STEPS=${*:-m1 m2 m3 m4}

export LC_ALL=C; cd "$HOME"
R=$HOME/dleam-core-poc; PG=$HOME/pg-native/bin; BIN=${WBXBIN:-$R/host/target/release/wbxcore}; G=$HOME/gbuild/guest.wasm
W=/tmp/m6aw; OUT=$HOME/runs/m6a; rm -rf "$OUT"; mkdir -p "$OUT"
PORT=5633; DD=$HOME/pgdata-m6a; SOCK=/tmp/m6asock; ASOCK=$SOCK/admin.sock; WS=5636; SB=$HOME/m6a-s1
FP=5635; FV=/var/lib/m6a-front; FE=/opt/m6a-front
CG=/sys/fs/cgroup/m6abox; MS=$OUT/mem-stats.txt; SLOG=$OUT/server.log; FLOG=$OUT/front.log
MB=1048576
fail=""
ok() { echo "  ok   $1"; }
ng() { echo "  FAIL $1"; fail="$fail|$1"; }
chk() { if [ "$2" = 0 ]; then ok "$1"; else ng "$1"; fi; }
note() { echo "  note $1: $(echo "$2" | head -6 | tr '\n' ' ' | cut -c1-400)"; }
until_true() { local lim=$1; shift; local t0=$SECONDS; until eval "$*"; do [ $((SECONDS - t0)) -ge "$lim" ] && return 1; sleep 0.2; done; return 0; }
uuid() { cat /proc/sys/kernel/random/uuid; }
# 管理の口は root か dleam-ops の peer だけを受ける(核の host/src/provision.rs の allowed)
adm() { sudo python3 -c 'import socket,sys
s=socket.socket(socket.AF_UNIX); s.connect(sys.argv[1]); s.sendall((sys.argv[2]+"\n").encode()); b=b""
while not b.endswith(b"\n"):
    c=s.recv(65536)
    if not c: break
    b+=c
print(b.decode().strip())' "$ASOCK" "$1"; }
# 基盤の役(台の root の peer = bootstrap superuser、核の host/FRONT.md の b3c。infra/ops/test/core-box.sh と同じ)
SU() { local db=$1; shift; sudo "$PG/psql" -X -q -At -v ON_ERROR_STOP=1 -h "$SOCK" -p "$PORT" -U "$(whoami)" -d "$db" "$@" 2>&1; }
wst() { grep '^watch ' "$MS" 2>/dev/null | grep -oE " $1=[0-9]+" | cut -d= -f2; }
wst_ge() { local v; v=$(wst "$1"); [ -n "$v" ] && [ "$v" -ge "$2" ]; }
# 見張りが線と比べる使い(数えの file の watch の行)。読んだ刻みの後の値。刻みが進まなければ何も出さず 1(呼び手が FAIL にする)
wused() { local t; t=$(wst ticks); [ -n "$t" ] && until_true 30 "wst_ge ticks $((t + 3))" || return 1; wst used; }
wst_lt() { local v; v=$(wst "$1"); [ -n "$v" ] && [ "$v" -lt "$2" ]; }
cg_set() { echo "$1" | sudo tee $CG/memory.high >/dev/null; echo "$2" | sudo tee $CG/memory.max >/dev/null; echo "  cgroup: memory.high=$(cat $CG/memory.high) memory.max=$(cat $CG/memory.max)"; }
distrusts() { grep -c 'dleam: distrust: flushing every pool' "$FLOG"; }

# ---- 核(cgroup の中で起こす。後から移すと移す前の確保が元の cgroup に数えられたまま)
pkill -x wbxcore 2>/dev/null; until_true 30 '! pgrep -x wbxcore >/dev/null' || { echo "前の核が止まらない"; exit 1; }
grep -q memory /sys/fs/cgroup/cgroup.subtree_control || echo "+memory" | sudo tee /sys/fs/cgroup/cgroup.subtree_control >/dev/null
[ -d $CG ] && sudo rmdir $CG 2>/dev/null
sudo mkdir -p $CG; echo max | sudo tee $CG/memory.high >/dev/null; echo max | sudo tee $CG/memory.max >/dev/null
printf '#!/bin/sh\necho $$ | sudo tee %s/cgroup.procs >/dev/null\nexec "$@"\n' $CG > "$OUT/cgwrap.sh"; chmod +x "$OUT/cgwrap.sh"
rm -rf "$DD" "$DD.wal" "$DD.slru" "$DD.tenants" "$DD.wasi" "$DD.sweep" "$SB"; cp -a "$HOME/pgtemplate" "$DD"
mkdir -p "$SOCK"; chmod 0777 "$SOCK"; : > "$OUT/tenants.txt"; touch "$OUT/enforce.on"
( umask 077; openssl rand -hex 32 > "$OUT/walsend.key" )
(env WBX_AUTH=scram-sha-256 WBX_QUIET=1 WBX_SESSION_LIMIT_S=1000000 WBX_TENANTS="$OUT/tenants.txt" WBX_ENFORCE_FILE="$OUT/enforce.on" \
   WBX_SOCKET_DIR="$SOCK" WBX_ADMIN_SOCKET="$ASOCK" WBX_WALSEND_LISTEN=127.0.0.1:$WS WBX_WALSEND_KEY_FILE="$OUT/walsend.key" WBX_START_UNFENCED=1 \
   "WBX_SYNC_STANDBY_NAMES=ANY 1 (s1)" WBX_MEM_STATS="$MS" \
   setsid "$OUT/cgwrap.sh" "$BIN" "$G" "$DD" "$PORT" > "$SLOG" 2>&1 &)
(env WBX_STANDBY_OF=127.0.0.1:$WS WBX_NODE_NAME=s1 WBX_WALSEND_KEY_FILE="$OUT/walsend.key" setsid "$BIN" --walnode "$SB" > "$OUT/s1.log" 2>&1 &)
until_true 180 '[ -S "$ASOCK" ] && (echo > /dev/tcp/127.0.0.1/$PORT) 2>/dev/null' || { echo "核が起きない"; tail -20 "$SLOG"; exit 1; }
until_true 30 'test -s "$MS"' || { echo "見張りの数えの file が書かれない"; tail -5 "$SLOG"; exit 1; }
CPID=$(pgrep -f "$G $DD $PORT" | head -n 1)
grep -q '/m6abox$' /proc/$CPID/cgroup || { echo "核が cgroup に居ない($(cat /proc/$CPID/cgroup))"; exit 1; }
until_true 30 'wst_ge cg 1' || { echo "見張りが cgroup を読まない"; exit 1; }
echo "  核 pid $CPID($(sha256sum "$BIN" | cut -c1-12))、$(grep -m1 '\[host\] mem watch on' "$SLOG" | cut -c1-200)"

# ---- テナントと role(基盤の役 = bootstrap superuser が Unix socket で)
declare -A PW
for d in probe m6a_a m6a_b m6a_c m6a_d; do adm "create $d id=$(uuid)" > "$OUT/create-$d.txt"; grep -q '"ok":true' "$OUT/create-$d.txt" || { echo "create $d が落ちた:$(cat "$OUT/create-$d.txt")"; exit 1; }; done
for d in m6a_a m6a_b m6a_c m6a_d; do
  PW[$d]=$(openssl rand -hex 16)
  printf "create role %s_app login password '%s'; grant connect on database %s to %s_app" "$d" "${PW[$d]}" "$d" "$d" | SU "$d" > "$OUT/role-$d.txt" \
    || { echo "role $d が作れない:$(cat "$OUT/role-$d.txt")"; exit 1; }
  adm "plan $d frame.mem=1GB" > "$OUT/plan-$d.txt"
done
PPW=$(openssl rand -hex 16)
printf "create role dleam_probe login password '%s'; grant connect on database probe to dleam_probe" "$PPW" | SU probe > "$OUT/probe-role.txt" || { echo "見張りの role を作れない"; exit 1; }

# ---- 前段(engine core。OTP は builds.hex.pm、hosts.env の版と sha256)
. "$W/otp.env"; OTP=/opt/OTP-$OTP_VERSION
if [ ! -x "$OTP/bin/erl" ]; then
  curl -fsS -o /tmp/otp.tgz "https://builds.hex.pm/builds/otp/amd64/ubuntu-24.04/OTP-$OTP_VERSION.tar.gz" || { echo "OTP を落とせない"; exit 1; }
  echo "$OTP_SHA256  /tmp/otp.tgz" | sha256sum -c --quiet - || { echo "OTP の sha256 が合わない"; exit 1; }
  sudo tar -C /opt -xzf /tmp/otp.tgz && ( cd "$OTP" && sudo ./Install -minimal "$OTP" > /dev/null ) || { echo "OTP を入れられない"; exit 1; }
fi
id dleam-front >/dev/null 2>&1 || sudo useradd -M -s /usr/sbin/nologin dleam-front
sudo pkill -u dleam-front 2>/dev/null; sudo rm -rf "$FE" "$FV"; sudo mkdir -p "$FE"; sudo tar -C "$FE" -xzf "$W/front.tgz"; sudo chmod -R go-w,o+rX "$FE"
sudo install -d -m 755 -o dleam-front -g dleam-front "$FV"
PPW=$PPW python3 - "$FP" "$PORT" <<'PY' | sudo install -m 640 -o root -g dleam-front /dev/stdin "$FV/front.json"
import json, os, sys
fp, port = sys.argv[1:3]
print(json.dumps({"listen": {"host": "127.0.0.1", "port": int(fp)}, "engine": "core", "self": "box",
  "nodes": [{"name": "box", "pg": {"host": "127.0.0.1", "port": int(port)}, "front": "http://127.0.0.1:%s/sql" % fp}],
  "probe": {"user": "dleam_probe", "password": os.environ["PPW"], "database": "probe", "interval_ms": 1000},
  # 太らせる問いと pg_sleep が締め切りで切れないよう締め切りを延ばす(見張りの切り・管理者の停止は締め切りより前に来る)
  "limits": {"deadline_ms": 61000, "statement_timeout_ms": 60000},
  # 池の遊びは 2 分(便 C1 で既定が 5 秒になった。5 秒だと m3 で見張りが閉じる前に前段が C の遊ぶ接続を自分で閉じ、m3a が見たい形にならない)
  "pool": {"idle_ms": 120000}}))
PY
: > "$FLOG"; sudo chmod 666 "$FLOG"
# 前段の cwd は dleam-front の読める所(~ubuntu は読めず、erl の code server が起動で落ちる)
( cd "$FV" && sudo -u dleam-front env -i PATH="$OTP/bin:/usr/bin:/bin" HOME="$FV" DLEAM_FRONT_CONFIG="$FV/front.json" \
    setsid sh "$FE/entrypoint.sh" run >> "$FLOG" 2>&1 & )
until_true 120 'curl -s -o /dev/null --max-time 2 "http://127.0.0.1:$FP/"' || { echo "前段が起きない"; tail -20 "$FLOG"; exit 1; }

# 前段の /sql(Neon の形):status、code、message、detail を tab で。password は env で(argv に載せない)
fq() { local db=$1; FQ_PW=${PW[$db]} python3 - "$FP" "${db}_app" "$db" "$2" <<'PY'
import json, os, sys, urllib.request, urllib.error, urllib.parse
port, user, db, sql = sys.argv[1:5]
cs = "postgresql://%s:%s@x/%s" % (urllib.parse.quote(user, safe=""), urllib.parse.quote(os.environ["FQ_PW"], safe=""), db)
req = urllib.request.Request("http://127.0.0.1:%s/sql" % port, data=json.dumps({"query": sql, "params": []}).encode(), method="POST",
      headers={"Neon-Connection-String": cs, "Neon-Raw-Text-Output": "true", "Neon-Array-Mode": "true", "Content-Type": "application/json"})
try:
    with urllib.request.urlopen(req, timeout=60) as r: st, b = r.status, r.read()
except urllib.error.HTTPError as e: st, b = e.code, e.read()
try: j = json.loads(b)
except Exception: j = {}
print("%s\t%s\t%s\t%s" % (st, j.get("code", ""), str(j.get("message", ""))[:160], str(j.get("detail", "") or "")[:160]))
PY
}
# B の要求の輪(印の file が在る間、1 本ずつ)。行ごとに status
bloop() { local f=$1; : > "$f"; while [ -e "$OUT/bloop.on" ]; do fq m6a_b "select 'b-ok'" | cut -f1 >> "$f"; done; }
bloop_start() { touch "$OUT/bloop.on"; bloop "$1" & BLP=$!; until_true 60 "[ -s $1 ]" || { ng "($2) B の輪が始まった(60 秒の内に 1 本目が返らない)"; return 1; }; }
bloop_stop() { rm -f "$OUT/bloop.on"; wait "$BLP" 2>/dev/null; }
b_all_200() { [ -s "$1" ] && ! grep -qv '^200$' "$1"; }
# テナントの走っている問い(印の字を含む)の pid
running_pid() { SU "$1" -c "select pid from pg_stat_activity where query like '%$2%' and query not like '%pg_stat_activity%' and state = 'active' limit 1"; }
# sequence が 1 度でも進んだ(nextval は commit を待たずに他の session から見える。核は pg_stat_activity に PgSleep を出さないので、これで問いの段を見る)
seq_called() { [ "$(SU "$1" -c "select is_called from $2")" = t ]; }
# 切られるまで眠る(pg_sleep の長さで終わらせない。前段の statement_timeout(60 秒)の方が先に来て、その時は 57014 で FAIL)
FOREVER=86400

echo "== 0 前段と核"
chk "(0a) 前段の /sql が A・B・C・D で通る" "$(for d in m6a_a m6a_b m6a_c m6a_d; do fq $d "select 1" | cut -f1 | grep -qx 200 || exit 1; done; echo $?)"
note "(0b) 前段の log の全プールの捨ての行(始め)" "$(distrusts)"

FAT="select length(string_agg(md5(g::text), ',')) from generate_series(1, 1500000) g"

for step in $STEPS; do case $step in
m1)
  echo "== m1 核の帳簿の断り(ERROR 53200)"
  # 32MB:A の箱が見張りの「太った箱」(64MB)に届かない大きさで断る(m2・m3 の見張りが A の遊ぶ接続を先に閉じない)
  adm "plan m6a_a frame.mem=32MB" > "$OUT/plan-m1.txt"; note "(m1-) A の frame.mem" "$(cat "$OUT/plan-m1.txt" | cut -c1-200)"
  d0=$(distrusts); bloop_start "$OUT/b-m1.txt" m1-b || { bloop_stop; continue; }
  r=$(fq m6a_a "select 'm6a_m1', length(string_agg(md5(g::text), ',')) from generate_series(1, 3000000) g")
  bloop_stop
  note "(m1-) A の答え" "$r"
  chk "(m1a) A は 400 / 53200" "$([ "$(cut -f1,2 <<<"$r")" = "$(printf '400\t53200')" ]; echo $?)"
  chk "(m1b) その間の B の要求は全部 200($(wc -l < "$OUT/b-m1.txt") 本)" "$(b_all_200 "$OUT/b-m1.txt"; echo $?)"
  chk "(m1c) 前段の log に全プールの捨ての行が増えない" "$([ "$(distrusts)" = "$d0" ]; echo $?)"
  adm "plan m6a_a frame.mem=1GB" > /dev/null
  chk "(m1d) A の次の要求は 200" "$(fq m6a_a "select 1" | cut -f1 | grep -qx 200; echo $?)";;
m2)
  echo "== m2 核の見張りの切り(FATAL 53200)"
  printf "drop sequence if exists m6a_m2_seq; create sequence m6a_m2_seq; grant usage on sequence m6a_m2_seq to m6a_d_app" | SU m6a_d > "$OUT/seq-m2.txt" \
    || { ng "(m2-0) D の sequence を作れる:$(cat "$OUT/seq-m2.txt" | head -3)"; continue; }
  d0=$(distrusts); u0=$(wused) || { ng "(m2-0) 見張りの刻みが進む(前の使い)"; continue; }
  # 太らせる副問いが終わってから nextval(外の行は副問いの集約の後にしか出ない。a.l を使わないと planner が集約を NULL に替えて太らない)、
  # それから切られるまで眠る
  ( fq m6a_d "select 'm6a_m2', pg_catalog.pg_sleep($FOREVER + 0 * x.n)::text, x.n from (select nextval('m6a_m2_seq') + 0 * a.l n from (select length(string_agg(md5(g::text), ',')) l from generate_series(1, 1500000) g) a) x" > "$OUT/d-m2.txt" ) & AP=$!
  if ! until_true 120 'seq_called m6a_d m6a_m2_seq'; then
    ng "(m2-w) D の問いが太り終えた(sequence m6a_m2_seq が進んだ):$(SU m6a_d -c "select state || ':' || left(query, 40) from pg_stat_activity" | tr '\n' ' ' | cut -c1-200)"
    wait $AP; note "(m2-) D の答え" "$(cat "$OUT/d-m2.txt")"; continue
  fi
  ok "(m2-w) D の問いが太り終えた(sequence m6a_m2_seq が進んだ)"
  u1=$(wused) || { ng "(m2-0) 見張りの刻みが進む(太った後の使い)"; wait $AP; continue; }
  F=$((u1 - u0)); line=$((u1 - F / 2))
  note "(m2-) 帳簿" "$(grep -E '^(total|tenant)' "$MS" | tr '\n' ' ' | cut -c1-300)"
  note "(m2-) 使い" "前 $((u0 / MB)) MB、D が太った後 $((u1 / MB)) MB、置く線 $((line / MB)) MB"
  bloop_start "$OUT/b-m2.txt" m2-b || { bloop_stop; wait $AP; continue; }
  cg_set $((line / 19 * 20)) $((u1 + 400 * MB))
  chk "(m2a) 見張りが D の箱を切った" "$(until_true 120 "grep -q 'mem watch: cut tenant=m6a_d ' $SLOG"; echo $?)"
  wait $AP; cg_set max max
  bloop_stop
  r=$(cat "$OUT/d-m2.txt"); note "(m2-) D の答え" "$r"; note "(m2-) 見張りの log" "$(grep 'mem watch: \(cut\|closing\|returned\)' $SLOG | cut -c1-200)"
  chk "(m2b) D は 400 / 53200" "$([ "$(cut -f1,2 <<<"$r")" = "$(printf '400\t53200')" ]; echo $?)"
  chk "(m2c) D の答えの DETAIL は核の見張りの文(前段の定数 dleam_exec:mem_kill_detail/0 と同じ字)" \
      "$([ "$(cut -f4 <<<"$r")" = "The server ended this session to stay within its memory line." ]; echo $?)"
  chk "(m2d) その間の B の要求は全部 200($(wc -l < "$OUT/b-m2.txt") 本)" "$(b_all_200 "$OUT/b-m2.txt"; echo $?)"
  chk "(m2e) 前段の log に全プールの捨ての行が増えない" "$([ "$(distrusts)" = "$d0" ]; echo $?)"
  chk "(m2f) D の次の要求は 200" "$(fq m6a_d "select 1" | cut -f1 | grep -qx 200; echo $?)";;
m3)
  echo "== m3 遊ぶ接続の閉じ(FATAL 57P05)"
  d0=$(distrusts); n0=$(grep -c 'mem watch: closing an idle session tenant=m6a_c ' $SLOG); u0=$(wused) || { ng "(m3-0) 見張りの刻みが進む(前の使い)"; continue; }
  r=$(fq m6a_c "$FAT"); note "(m3-) C の太らせる問い" "$r"
  chk "(m3-0) C の太らせる問いは 200" "$([ "$(cut -f1 <<<"$r")" = 200 ]; echo $?)"
  u1=$(wused) || { ng "(m3-0) 見張りの刻みが進む(太った後の使い)"; continue; }
  F=$((u1 - u0)); line=$((u1 - F / 2))
  note "(m3-) 使い" "前 $((u0 / MB)) MB、C の接続が太った後 $((u1 / MB)) MB、置く線 $((line / MB)) MB"
  cg_set $((line / 19 * 20)) $((u1 + 400 * MB))
  chk "(m3a) 見張りが C の遊んでいる太った接続を閉じた" "$(until_true 120 "[ \$(grep -c 'mem watch: closing an idle session tenant=m6a_c ' $SLOG) -gt $n0 ]"; echo $?)"
  # 閉じた C の箱が返り、見張りの使いが置いた線の下に戻る(戻る前に線を外さない)
  chk "(m3e) 閉じの後、見張りの使いが線の下に戻った" "$(until_true 60 "wst_lt used $line"; echo $?)"
  cg_set max max
  note "(m3-) 見張りの log" "$(grep 'mem watch: \(cut\|closing\|returned\)' $SLOG | tail -n 4 | cut -c1-200)"
  r2=$(fq m6a_c "select 'c-after'"); note "(m3-) C の次の要求" "$r2"
  chk "(m3b) C の次の要求は 200" "$([ "$(cut -f1 <<<"$r2")" = 200 ]; echo $?)"
  chk "(m3c) 前段の log に全プールの捨ての行が増えない" "$([ "$(distrusts)" = "$d0" ]; echo $?)"
  chk "(m3d) B の要求も 200" "$(fq m6a_b "select 1" | cut -f1 | grep -qx 200; echo $?)"
  note "(m3-) 前段の流し直しの log" "$(grep -c 'was closed before the request ran' "$FLOG")";;
m4)
  echo "== m4 管理者の停止の 57P01 は今のまま全部のプールを捨てる"
  d0=$(distrusts)
  ( fq m6a_a "select 'm6a_m4', pg_catalog.pg_sleep($FOREVER)::text" > "$OUT/a-m4.txt" ) & AP=$!
  if ! until_true 50 '[ -n "$(running_pid m6a_a m6a_m4)" ]'; then
    ng "(m4-0) A の問いが pg_stat_activity に見える"; wait $AP; note "(m4-) A の答え" "$(cat "$OUT/a-m4.txt")"; continue
  fi
  p=$(running_pid m6a_a m6a_m4); tr=$(SU m6a_a -c "select pg_terminate_backend($p)"); note "(m4-) 切る pid" "$p $tr"
  chk "(m4-0) pg_terminate_backend が t" "$([ "$tr" = t ]; echo $?)"
  wait $AP; r=$(cat "$OUT/a-m4.txt"); note "(m4-) A の答え" "$r"
  chk "(m4a) A は 503" "$([ "$(cut -f1 <<<"$r")" = 503 ]; echo $?)"
  chk "(m4b) 前段の log に全プールの捨ての行が出た" "$(until_true 30 '[ "$(distrusts)" -gt "$d0" ]'; echo $?)"
  note "(m4-) 捨ての行" "$(grep 'dleam: distrust' "$FLOG" | tail -n 1 | cut -c1-200)"
  chk "(m4c) B の次の要求は 200" "$(fq m6a_b "select 1" | cut -f1 | grep -qx 200; echo $?)";;
*) echo "段 $step を知らない"; fail="$fail|$step";;
esac; done

echo "== 終わり"
chk "(z1) 核が生きている(管理の口が答える)" "$(adm list | grep -q '"ok":true'; echo $?)"
note "(z-) 前段の log の全プールの捨ての行(終わり)" "$(distrusts) $(grep 'dleam: distrust' "$FLOG" | cut -c1-160 | tr '\n' ' ')"
note "(z-) 核の log の panicked・trapped" "$(grep -c panicked $SLOG) $(grep -c 'session trapped' $SLOG)"
sudo pkill -u dleam-front 2>/dev/null; pkill -x wbxcore 2>/dev/null
until_true 30 '! pgrep -x wbxcore >/dev/null' || true
echo max | sudo tee $CG/memory.high >/dev/null 2>&1; sudo rmdir $CG 2>/dev/null
if [ -z "$fail" ]; then echo PASS; else echo "FAIL $fail"; exit 1; fi
