#!/usr/bin/env bash
# 便 C6r2(契約 2026-12-01_09):本物の核(business/dleam-core の staging c9ca54ab、K5・K5r2 入り。dleam.core_sessions は
# superuser だけが読める)の前に本番の build の前段を 1 つ置き、計量の書き手(dleam_meter)を核のテナント dleam_meter に書かせて
# 次を見る。binbox の台(核の像)の上で。形は cx-core-box.sh(便 CX)と同じ。
#   (m) ○ 書き手の conn_sample が core_source = core_seat で、core_sessions が ctl の conns の seat と合う(core_at の前後の
#       ctl の読みで挟む:min ≤ core_sessions ≤ max)。壊し C6R2_MUT=invoker:meter.core_seat() を SECURITY INVOKER に戻す
#   (r) テナントの role(作った c6t と、払い出しの dleam_owner・dleam_admin を SET ROLE で)から meter.core_seat() は EXECUTE が
#       無く 42501、current_setting('dleam.core_sessions', true) も 42501。書き手の dleam_meter も GUC は直に読めない(関数だけ)
#   (k) 柏木 C6 ゲート 2 の P1-2:meter.request に表の lock を張り、書きを締め切り(write_timeout_ms 400)で止める。CancelRequest が
#       核に効いて 57014 が返り(前段の log の write failed の 57014、kill 0)、書き手の backend は毎 100ms 見て 1 本以下
#       (核のテナントの pg_stat_activity と ctl の seat の両方)。外した後、送った要求は全部 meter.request に書ける
#   便 C6r3 の直し:(m) ctl の読みは最後の core_at より後に始めた読みが入るまで続け、読みの始めと終わりで挟む。
#   (k) 書き手の数から DU の読み(dleam_du_cap、application_name は書き手と同じ dleam-meter)を backend の pid で除く。
#   (f1) 最後の route の行の今の判定(2 つ目)が Primary(…)。記録は build/${C6_REC:-c6r3}/
#   便 CY:(n) ○ 前段の数え(conn_sample の lent + idle + third + listen + auth + internal。内の接続は台の予算 N と同じ registry の数え)が、
#       その行の at の前後の ctl の conns の seat で挟まれる(min ≤ 前段の数え ≤ max)。前段に TCP の客 1 本(100ms ごとの select 1)と
#       LISTEN の客 1 本を置き、ctl の読みの窓の間は psql を開かない(核の session を足さない)。
#       壊し C6R2_MUT=no-internal:内の接続を数えに足さない(dleam_pool:internal_open/2 を何もしない形に)
#   母艦: binbox up c6r2-core; binbox run c6r2-core <核 c9ca54ab の木> -- 'bash ~/binbox-bin/core-build.sh all'
#         front/test/ci/c6r2-core-box.sh send <名> [段...]   → build/c6r2/core-box${TAG:-}.txt
#   台:   bash /tmp/c6w/c6r2-core-box.sh box [m r k]
# 待ちは全部「条件が成るまで」。合否は性質で見る(数の線を置かない)
set -uo pipefail
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)

if [ "${1:-}" = send ]; then
  name=${2:?usage: c6r2-core-box.sh send <binbox の名> [段...]}; shift 2
  repo=$(cd "$here/../../.." && pwd)
  ip=$(cat "$HOME/.cache/binbox/$name/ip") || { echo "台 $name の ip が無い(binbox up)"; exit 1; }
  key=${BINBOX_KEY:-$HOME/.config/harness/dleam-core-poc/key.pem}
  so=(-i "$key" -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o LogLevel=ERROR -o ConnectTimeout=8 -o ServerAliveInterval=15 -o IdentitiesOnly=yes -o ForwardAgent=no)
  t=$(mktemp -d); mkdir -p "$t/c6w"
  cp "$here/c6r2-core-box.sh" "$here/tcp_wire.py" "$t/c6w/"
  cp "$repo/.cx-tools/gleam" "$repo/.cx-tools/rebar3" "$t/c6w/"
  grep -E '^OTP_(VERSION|SHA256)=' "$repo/infra/hosts.env" > "$t/c6w/otp.env"
  ( cd "$repo" && git archive --format=tar HEAD front infra/du.env infra/meter/dleam_meter.sql ) > "$t/c6w/front.tar"
  tar -C "$t" -czf - c6w | ssh "${so[@]}" "ubuntu@$ip" 'rm -rf /tmp/c6w && tar -C /tmp -xzf -' || { echo "送れない"; exit 1; }
  rec=$repo/build/${C6_REC:-c6r3}; rm -rf "$t"; mkdir -p "$rec"
  ssh "${so[@]}" "ubuntu@$ip" "C6R2_MUT=${C6R2_MUT:-} bash /tmp/c6w/c6r2-core-box.sh box $*" 2>&1 | tee "$rec/core-box${TAG:-}.txt"
  rc=${PIPESTATUS[0]}
  ssh "${so[@]}" "ubuntu@$ip" 'tar -C $HOME/runs --exclude=c6r2/tls --exclude=c6r2/walsend.key -czf - c6r2' > "$rec/core-box${TAG:-}-logs.tgz" 2>/dev/null || true
  exit "$rc"
fi
[ "${1:-}" = box ] || { sed -n '2,20p' "$0"; exit 2; }
shift; STEPS=${*:-m r k n}

export LC_ALL=C.UTF-8 LANG=C.UTF-8; cd "$HOME"
R=$HOME/dleam-core-poc; PG=$HOME/pg-native/bin; BIN=${WBXBIN:-$R/host/target/release/wbxcore}; G=$HOME/gbuild/guest.wasm
W=/tmp/c6w; OUT=$HOME/runs/c6r2; rm -rf "$OUT"; mkdir -p "$OUT"
PORT=5643; DD=$HOME/pgdata-c6r2; SOCK=/tmp/c6sock; ASOCK=$SOCK/admin.sock; CTL=$SOCK/ctl.sock; WS=5646; SB=$HOME/c6-s1
FP=5645; FT=5647; FV=/var/lib/c6-front; FE=/opt/c6-front
SLOG=$OUT/server.log; FLOG=$OUT/front.log
fail=""
ok() { echo "  ok   $1"; }
ng() { echo "  FAIL $1"; fail="$fail|$1"; }
chk() { if [ "$2" = 0 ]; then ok "$1"; else ng "$1"; fi; }
note() { echo "  note $1: $(echo "$2" | head -8 | tr '\n' ' ' | cut -c1-600)"; }
until_true() { local lim=$1; shift; local t0=$SECONDS; until eval "$*"; do [ $((SECONDS - t0)) -ge "$lim" ] && return 1; sleep 0.2; done; return 0; }
uuid() { cat /proc/sys/kernel/random/uuid; }
sockcmd() { sudo python3 -c 'import socket,sys
s=socket.socket(socket.AF_UNIX); s.settimeout(10); s.connect(sys.argv[1]); s.sendall((sys.argv[2]+"\n").encode()); b=b""
while not b.endswith(b"\n"):
    c=s.recv(65536)
    if not c: break
    b+=c
print(b.decode().strip())' "$1" "$2"; }
adm() { sockcmd "$ASOCK" "$1"; }
ctl() { sockcmd "$CTL" "$1"; }
seat() { ctl conns | sed -n 's/.*seat=\([0-9]*\).*/\1/p'; }
# 基盤の役(台の root の peer = bootstrap superuser)
SU() { local db=$1; shift; sudo "$PG/psql" -X -q -At -v ON_ERROR_STOP=1 -h "$SOCK" -p "$PORT" -U "$(whoami)" -d "$db" "$@" 2>&1; }
# 名前の role で核へ直に(TCP、password)。誤りは SQLSTATE つきで
AS() { local role=$1 pw=$2; shift 2; PGPASSWORD=$pw "$PG/psql" -X -q -At -v VERBOSITY=verbose -h 127.0.0.1 -p "$PORT" -U "$role" -d dleam_meter "$@" 2>&1; }

# ---- 前段の道具と前段の build(本番の build)
. "$W/otp.env"; OTP=/opt/OTP-$OTP_VERSION
if [ ! -x "$OTP/bin/erl" ]; then
  curl -fsS -o /tmp/otp.tgz "https://builds.hex.pm/builds/otp/amd64/ubuntu-24.04/OTP-$OTP_VERSION.tar.gz" || { echo "OTP を落とせない"; exit 1; }
  echo "$OTP_SHA256  /tmp/otp.tgz" | sha256sum -c --quiet - || { echo "OTP の sha256 が合わない"; exit 1; }
  sudo tar -C /opt -xzf /tmp/otp.tgz && ( cd "$OTP" && sudo ./Install -minimal "$OTP" > /dev/null ) || { echo "OTP を入れられない"; exit 1; }
fi
sudo install -m 755 "$W/gleam" "$W/rebar3" /usr/local/bin/
export PATH=$OTP/bin:/usr/local/bin:$PATH
rm -rf "$W/src"; mkdir -p "$W/src"; tar -C "$W/src" -xf "$W/front.tar"
if [ "${C6R2_MUT:-}" = no-internal ]; then
  f=$W/src/front/src/dleam_pool.erl; from='        true -> gen_server:cast(?REGISTRY, {internal, Conn});'
  [ "$(grep -cF -- "$from" "$f")" = 1 ] || { echo "壊し no-internal が当たらない"; exit 1; }
  FROM=$from python3 -c 'import os,sys; p=sys.argv[1]; s=open(p).read(); open(p,"w").write(s.replace(os.environ["FROM"], "        true -> ok;"))' "$f"
  echo "  壊し no-internal:内の接続を台の予算の数えに足さない"
fi
( cd "$W/src/front" && gleam export erlang-shipment > "$OUT/ship.txt" 2>&1 ) || { echo "前段の build が落ちた"; tail -20 "$OUT/ship.txt"; exit 1; }
echo "  前段 $(cd "$W/src/front" && gleam --version)、本番の build"

# ---- 核(K5 の ctl の口つき)
pkill -x wbxcore 2>/dev/null; until_true 30 '! pgrep -x wbxcore >/dev/null' || { echo "前の核が止まらない"; exit 1; }
rm -rf "$DD" "$DD.wal" "$DD.slru" "$DD.tenants" "$DD.wasi" "$DD.sweep" "$SB"; cp -a "$HOME/pgtemplate" "$DD"
mkdir -p "$SOCK"; chmod 0777 "$SOCK"; : > "$OUT/tenants.txt"; touch "$OUT/enforce.on"
( umask 077; openssl rand -hex 32 > "$OUT/walsend.key" )
(env -u WBX_SESSION_LIMIT_S WBX_AUTH=scram-sha-256 WBX_QUIET=1 WBX_TENANTS="$OUT/tenants.txt" WBX_ENFORCE_FILE="$OUT/enforce.on" \
   WBX_SOCKET_DIR="$SOCK" WBX_ADMIN_SOCKET="$ASOCK" WBX_CTL_LISTEN="$CTL" WBX_START_UNFENCED=1 \
   WBX_WALSEND_LISTEN=127.0.0.1:$WS WBX_WALSEND_KEY_FILE="$OUT/walsend.key" "WBX_SYNC_STANDBY_NAMES=ANY 1 (s1)" \
   setsid "$BIN" "$G" "$DD" "$PORT" > "$SLOG" 2>&1 &)
# 前段は同期の standby の無い primary へ道を開かない(cx-core-box.sh と同じ受けの WAL の node s1)
(env WBX_STANDBY_OF=127.0.0.1:$WS WBX_NODE_NAME=s1 WBX_WALSEND_KEY_FILE="$OUT/walsend.key" setsid "$BIN" --walnode "$SB" > "$OUT/s1.log" 2>&1 &)
until_true 180 '[ -S "$ASOCK" ] && [ -S "$CTL" ] && (echo > /dev/tcp/127.0.0.1/$PORT) 2>/dev/null' || { echo "核が起きない"; tail -20 "$SLOG"; exit 1; }
echo "  核 $(sha256sum "$BIN" | cut -c1-12)、ctl conns: $(ctl conns)"

# ---- テナント:probe・cxa(要求を送る客)・dleam_meter(計量の記録。cluster.sh と infra/meter-provision.sh と同じ role の形)
for d in probe cxa dleam_meter; do adm "create $d id=$(uuid)" > "$OUT/create-$d.txt"; grep -q '"ok":true' "$OUT/create-$d.txt" || { echo "create $d が落ちた:$(cat "$OUT/create-$d.txt")"; exit 1; }; done
APW=$(openssl rand -hex 16); PPW=$(openssl rand -hex 16); MPW=$(openssl rand -hex 16); TPW=$(openssl rand -hex 16)
printf "create role cxa_app login password '%s'; grant connect, create on database cxa to cxa_app" "$APW" | SU cxa > "$OUT/role-cxa.txt" || { echo "role cxa:$(cat "$OUT/role-cxa.txt")"; exit 1; }
printf "create role dleam_probe login password '%s'; grant connect on database probe to dleam_probe" "$PPW" | SU probe > "$OUT/probe-role.txt" || { echo "見張りの role:$(cat "$OUT/probe-role.txt")"; exit 1; }
printf "create role dleam_meter login password '%s' connection limit 8;
        create role dleam_sampler login password '%s' connection limit 4 in role pg_read_all_stats;
        grant set on parameter synchronous_commit to dleam_meter, dleam_sampler;
        revoke connect on database dleam_meter from public;
        grant connect on database dleam_meter to dleam_meter, dleam_sampler" "$MPW" "$(openssl rand -hex 16)" | SU dleam_meter > "$OUT/meter-role.txt" \
  || { echo "計量の role:$(cat "$OUT/meter-role.txt")"; exit 1; }
SU dleam_meter -f "$W/src/infra/meter/dleam_meter.sql" > "$OUT/meter-ddl.txt" || { echo "計量の DDL が落ちた"; tail -20 "$OUT/meter-ddl.txt"; exit 1; }
# 冪等:もう 1 度当てる
SU dleam_meter -f "$W/src/infra/meter/dleam_meter.sql" > "$OUT/meter-ddl-2.txt"; chk "(d1) 計量の DDL を 2 度当てても通る" $?
note "(d-) meter.core_seat() の形" "$(SU dleam_meter -c "select 'secdef='||p.prosecdef||' owner_super='||r.rolsuper||' config='||coalesce(array_to_string(p.proconfig, ','), '')||' acl='||coalesce(p.proacl::text, '') from pg_proc p join pg_roles r on r.oid = p.proowner where p.oid = 'meter.core_seat()'::regprocedure")"
if [ "${C6R2_MUT:-}" = invoker ]; then
  SU dleam_meter -c 'alter function meter.core_seat() security invoker' > /dev/null && echo "  壊し invoker:meter.core_seat() を SECURITY INVOKER に戻した" || { echo "壊し invoker が当たらない"; exit 1; }
fi

# ---- 前段(engine core、本番の build、計量の書き手つき。締め切り 400ms・flush 200ms・flush_rows 200)
mkdir -p "$OUT/tls"; openssl req -x509 -newkey rsa:2048 -nodes -days 2 -subj '/CN=*.pg.dleam.io' -keyout "$OUT/tls/server.key" -out "$OUT/tls/server.crt" > /dev/null 2>&1
id dleam-front >/dev/null 2>&1 || sudo useradd -M -s /usr/sbin/nologin dleam-front
sudo pkill -u dleam-front 2>/dev/null; until_true 30 '! pgrep -u dleam-front >/dev/null'
sudo rm -rf "$FE" "$FV"; sudo mkdir -p "$FE"; sudo cp -r "$W/src/front/build/erlang-shipment/." "$FE/"; sudo chmod -R go-w,o+rX "$FE"
sudo install -d -m 755 -o dleam-front -g dleam-front "$FV"
sudo install -m 640 -o root -g dleam-front "$OUT/tls/server.key" "$FV/server.key"; sudo install -m 644 "$OUT/tls/server.crt" "$FV/server.crt"
PPW=$PPW MPW=$MPW python3 - "$FP" "$PORT" "$FT" "$FV" <<'PY' | sudo install -m 640 -o root -g dleam-front /dev/stdin "$FV/front.json"
import json, os, sys
fp, port, ft, fv = sys.argv[1:5]
print(json.dumps({"listen": {"host": "127.0.0.1", "port": int(fp)}, "engine": "core", "self": "box",
  "nodes": [{"name": "box", "pg": {"host": "127.0.0.1", "port": int(port)}, "front": "http://127.0.0.1:%s/sql" % fp}],
  "probe": {"user": "dleam_probe", "password": os.environ["PPW"], "database": "probe", "interval_ms": 1000},
  "tcp": {"host": "127.0.0.1", "port": int(ft), "cert": fv + "/server.crt", "key": fv + "/server.key"},
  "meter": {"user": "dleam_meter", "password": os.environ["MPW"], "database": "dleam_meter", "flush_ms": 200, "flush_rows": 200,
            "write_timeout_ms": 400, "max_buffer_rows": 20000, "spool_path": fv + "/meter-lost.bin"}}))
PY
: > "$FLOG"; sudo chmod 666 "$FLOG"
( cd "$FV" && sudo -u dleam-front env -i PATH="$OTP/bin:/usr/bin:/bin" HOME="$FV" DLEAM_FRONT_CONFIG="$FV/front.json" \
    setsid sh "$FE/entrypoint.sh" run >> "$FLOG" 2>&1 & )
until_true 120 'curl -s -o /dev/null --max-time 2 "http://127.0.0.1:$FP/"' || { echo "前段が起きない"; tail -20 "$FLOG"; exit 1; }
until_true 60 '(echo > /dev/tcp/127.0.0.1/$FT) 2>/dev/null' || { echo "前段の TCP の口が開かない"; tail -20 "$FLOG"; exit 1; }
# route の行は「route <前の判定> -> <今の判定> (<観測>)」。最後の行の今の判定(-> の後)が Primary(…) になるまで
# 引数の組 [<前の判定>, <今の判定>, [<観測>…]] の 2 つ目が Primary(…)
route_now() { grep 'dleam: route' "$FLOG" | tail -n 1 | grep -qE '\), \[[A-Za-z]+(\([^()]*\))?, Primary\('; }
until_true 60 route_now
chk "(f1) 前段が核へ道を開く(最後の route の判定が Primary(…))" $?
note "(f-) 最後の route の行" "$(grep 'dleam: route' "$FLOG" | tail -n 1 | sed 's/.*from_string("[^"]*"), //' | cut -c1-300)"
echo "  前段:HTTP $FP・TCP $FT(engine core、計量の書き手 dleam_meter → 核のテナント dleam_meter)"

# 書き手の backend の数(核のテナント dleam_meter の pg_stat_activity。DU の読み・lock の session を除く)
# 核のテナント dleam_meter の pg_stat_activity の dleam_meter の行(書き手の worker と DU の読み dleam_du_cap は同じ
# ensure_conn で繋ぐので application_name は同じ dleam-meter。DU の読みは backend の pid で除く)。1 行 =
# pid・application_name・state・backend_type・backend_start の ms・query の頭(空白は _)
ACT="select pid||' '||coalesce(nullif(application_name, ''), '-')||' '||coalesce(nullif(state, ''), '-')||' '||coalesce(backend_type, '-')||' '||coalesce((extract(epoch from backend_start) * 1000)::bigint::text, '-')||' '||coalesce(nullif(regexp_replace(left(query, 60), '\\s+', '_', 'g'), ''), '-') from pg_stat_activity where usename = 'dleam_meter' order by pid"
# 前段の TCP の口へ cxa_app で繋ぎ、stop の file が出るまで 100ms ごとに select 1(1 つの autocommit の要求)。送った数を書く
feed() { python3 -I - "$W" "$FT" "$APW" "$1" "$2" <<'PY'
import os, sys, time
sys.path.insert(0, sys.argv[1])
from tcp_wire import login, query, read_msg
ft, pw, stop, outf = int(sys.argv[2]), sys.argv[3], sys.argv[4], sys.argv[5]
r, e = login(ft, 'cxa_app', pw, 'cxa')
if not r:
    open(outf, 'w').write(f'login FAIL {e}\n'); sys.exit(1)
s, n, errs = r[0], 0, 0
while not os.path.exists(stop):
    query(s, 'select 1')
    while True:
        t, body = read_msg(s)
        if t == b'E': errs += 1
        if t == b'Z': break
    n += 1
    open(outf, 'w').write(f'{n} {errs}\n')
    time.sleep(0.1)
s.close()
PY
}

for st in $STEPS; do case $st in
m)
  echo "== m 書き手の conn_sample が core_source = core_seat で、core_sessions が ctl の conns の seat と合う"
  : > "$OUT/seat.txt"; T0=$(SU dleam_meter -c 'select now()')
  # ctl の読み 1 つ = 「読みを始めた ms・seat・読み終えた ms」
  ( while [ ! -f "$OUT/seat.stop" ]; do tb=$(date +%s%3N); v=$(seat); echo "$tb $v $(date +%s%3N)" >> "$OUT/seat.txt"; sleep 0.1; done ) &
  SP=$!
  until_true 60 "[ \"\$(SU dleam_meter -c \"select count(*) from meter.conn_sample where at >= '$T0'\")\" -ge 3 ]"; chk "(m0) conn_sample の行が 3 つ来る" $?
  # ctl の読みは、行の最後の core_at より後に始めた読みが入るまで止めない
  LAST=$(SU dleam_meter -c "select (extract(epoch from max(core_at)) * 1000)::bigint from meter.conn_sample where at >= '$T0'")
  until_true 20 "awk -v t=\"$LAST\" 'NF >= 3 && \$1 > t {f=1} END {exit !f}' \"$OUT/seat.txt\""
  chk "(m0b) 最後の core_at($LAST)より後に始めた ctl の読みがある" $?
  touch "$OUT/seat.stop"; wait "$SP"; rm -f "$OUT/seat.stop"
  SU dleam_meter -F ' ' -c "select (extract(epoch from core_at) * 1000)::bigint, core_sessions, coalesce(core_source, 'NULL'), auth, internal, unanswered, lent, idle from meter.conn_sample where at >= '$T0' order by at" > "$OUT/m-rows.txt"
  note "(m-) 行(core_at の ms・core_sessions・core_source・auth・internal・unanswered・lent・idle)" "$(cat "$OUT/m-rows.txt")"
  chk "(m1) 全部の行が core_source = core_seat" "$(awk '$3 != "core_seat" {b=1} END {exit b+0}' "$OUT/m-rows.txt"; echo $?)"
  o=$(python3 -I - "$OUT/m-rows.txt" "$OUT/seat.txt" <<'PY'
import sys
rows = [l.split() for l in open(sys.argv[1]) if l.strip()]
# (読み始め, seat, 読み終わり)。seat が空の読み(ctl が答えない)は捨てる
seats = [(int(a), int(b), int(c)) for a, b, c in (l.split() for l in open(sys.argv[2]) if len(l.split()) == 3)]
bad = 0
for r in rows:
    at, cs = int(r[0]), (int(r[1]) if r[1] not in ('', 'NULL') else None)
    # 前:core_at までに読み終えた最後の読み。後:core_at より後に読み始めた最初の読み。挟みはその間の読み全部の min・max
    bi = [i for i, (tb, v, ta) in enumerate(seats) if ta <= at]
    ai = [i for i, (tb, v, ta) in enumerate(seats) if tb > at]
    if not bi or not ai or cs is None:
        print(f'row core_at={at} cs={cs}: 前後の ctl の読みが無い'); bad += 1; continue
    span = [v for tb, v, ta in seats[bi[-1]:ai[0] + 1]]
    lo, hi = min(span), max(span)
    good = lo <= cs <= hi
    print(f'row core_at={at} core_sessions={cs} ctl 前 {seats[bi[-1]][1]}・後 {seats[ai[0]][1]}(間 {len(span)} 読み、{lo}〜{hi})→ {"ok" if good else "NG"}')
    bad += not good
sys.exit(1 if bad else 0)
PY
); rc=$?; echo "$o" | sed 's/^/    /'
  chk "(m2) core_sessions が core_at の前後の ctl の conns の seat で挟まれる(全部の行)" $rc
  ;;
r)
  echo "== r テナントの role からは meter.core_seat() も dleam.core_sessions も 42501"
  printf "create role c6t login password '%s'; grant connect on database dleam_meter to c6t; grant usage on schema meter to c6t" "$TPW" | SU dleam_meter > /dev/null
  o=$(AS c6t "$TPW" -c 'select meter.core_seat()' 2>&1); note "(r-) c6t:select meter.core_seat()" "$o"
  chk "(r1) テナントの role c6t の meter.core_seat() は EXECUTE が無く 42501" "$(echo "$o" | grep -q '42501.*permission denied for function core_seat'; echo $?)"
  o=$(AS c6t "$TPW" -c "select current_setting('dleam.core_sessions', true)" 2>&1); note "(r-) c6t:current_setting(…, true)" "$o"
  chk "(r2) テナントの role c6t の current_setting('dleam.core_sessions', true) は 42501" "$(echo "$o" | grep -q '42501.*permission denied to examine'; echo $?)"
  for r in dleam_owner dleam_admin; do
    if [ "$(SU dleam_meter -c "select count(*) from pg_roles where rolname = '$r'")" = 1 ]; then
      o=$(SU dleam_meter -v VERBOSITY=verbose -v ON_ERROR_STOP=0 -c "set role $r" -c 'select meter.core_seat()' -c "select current_setting('dleam.core_sessions', true)")
      note "(r-) $r(SET ROLE)" "$o"
      chk "(r3-$r) 払い出しの $r からも meter.core_seat() と current_setting は 42501" \
        "$(echo "$o" | grep -q '42501.*permission denied for \(function core_seat\|schema meter\)' && echo "$o" | grep -q '42501.*permission denied to examine'; echo $?)"
    else note "(r-) $r" "テナント dleam_meter に無い"; fi
  done
  o=$(AS dleam_meter "$MPW" -c "select 'seat='||coalesce(meter.core_seat()::text, 'NULL')" -c "select current_setting('dleam.core_sessions', true)" 2>&1); note "(r-) dleam_meter" "$o"
  chk "(r4) 書き手の dleam_meter は meter.core_seat() で seat が読め(NULL でない)、GUC を直には読めない(42501)" \
    "$(echo "$o" | grep -qE '^seat=[0-9]+$' && echo "$o" | grep -q '42501.*permission denied to examine'; echo $?)"
  note "(r-) psql が終わった後の dleam_meter の行で application_name が dleam-meter でないもの(pid state query)" \
    "$(SU dleam_meter -c "select pid||' '||coalesce(state, '-')||' '||left(coalesce(query, ''), 60) from pg_stat_activity where usename = 'dleam_meter' and coalesce(application_name, '') <> 'dleam-meter'")"
  ;;
k)
  echo "== k 書きを lock で止めて締め切りを越えさせる:CancelRequest が核に効いて 57014、書き手の backend は 1 本以下"
  rm -f "$OUT"/k.*; T0=$(SU dleam_meter -c 'select now()')
  c0=$(grep -c 'passed the deadline; cancelling' "$FLOG"); e0=$(grep -c 'write failed.*57014' "$FLOG"); k0=$(grep -c 'did not answer' "$FLOG")
  # 一次の見え方:lock の前の dleam_meter の行。DU の読みの pid は query が du_over の行(DU は 10 秒ごとに読むので出るまで待つ)
  until_true 30 "[ -n \"\$(SU dleam_meter -c \"select pid from pg_stat_activity where usename = 'dleam_meter' and query like '%du_over%'\")\" ]"
  chk "(k0b) DU の読みの backend が核の pg_stat_activity に見える(query が du_over)" $?
  SU dleam_meter -c "$ACT" > "$OUT/k.act0"; note "(k-) lock の前の dleam_meter の行(pid app state type start query)" "$(cat "$OUT/k.act0")"
  DUP=$(SU dleam_meter -c "select pid from pg_stat_activity where usename = 'dleam_meter' and query like '%du_over%'" | tr '\n' ' ')
  # meter.request に表の lock(application_name = c6-lock の superuser の session)
  ( sudo env PGAPPNAME=c6-lock "$PG/psql" -X -q -At -h "$SOCK" -p "$PORT" -U "$(whoami)" -d dleam_meter \
      -c 'begin' -c 'lock table meter.request in share row exclusive mode' -c 'select pg_sleep(90)' -c 'commit' > "$OUT/k.lock" 2>&1 ) &
  LP=$!
  until_true 20 "[ \"\$(SU dleam_meter -c \"select count(*) from pg_locks l join pg_stat_activity a on a.pid = l.pid where a.application_name = 'c6-lock' and l.relation = 'meter.request'::regclass and l.granted\")\" = 1 ]"
  chk "(k0) lock が取れた" $?
  feed "$OUT/k.stop" "$OUT/k.sent" & FP_=$!
  # 見る回ごとに「# ms seat」の行と、その回の pg_stat_activity の行(頭に ms)
  ( while [ ! -f "$OUT/k.wstop" ]; do t=$(date +%s%3N); a=$(SU dleam_meter -c "$ACT"); echo "# $t $(seat)" >> "$OUT/k.watch"
      [ -n "$a" ] && echo "$a" | sed "s/^/$t /" >> "$OUT/k.watch"; sleep 0.1; done ) & WP=$!
  until_true 60 "[ \$(( \$(grep -c 'write failed.*57014' \"$FLOG\") - $e0 )) -ge 20 ]"; rc=$?
  touch "$OUT/k.wstop"; wait "$WP"
  sudo "$PG/psql" -X -q -At -h "$SOCK" -p "$PORT" -U "$(whoami)" -d dleam_meter -c "select pg_cancel_backend(pid) from pg_stat_activity where application_name = 'c6-lock'" > /dev/null
  wait "$LP"; touch "$OUT/k.stop"; wait "$FP_"
  cancels=$(( $(grep -c 'passed the deadline; cancelling' "$FLOG") - c0 )); e57=$(( $(grep -c 'write failed.*57014' "$FLOG") - e0 )); kills=$(( $(grep -c 'did not answer' "$FLOG") - k0 ))
  # DU の読みの pid:lock の前に見た DU の pid と、見た間に query が du_over だった pid。書き手の数 = 回ごとの、application_name が
  # dleam-meter で DU でない pid の数(便 C6r3 の一次の見え方:核の pg_stat_activity には r の psql(dleam_meter、application_name 空)の
  # 行が k の間も idle で残る。usename だけで数えると書き手に数えてしまう)
  o=$(python3 -I - "$OUT/k.watch" "$DUP" <<'PY2'
import sys, collections
du = set(sys.argv[2].split())
samples, rows = [], collections.defaultdict(list)
for l in open(sys.argv[1]):
    f = l.split()
    if not f: continue
    if f[0] == '#': samples.append(f[1]); continue
    rows[f[0]].append(f[1:])
    if 'du_over' in ' '.join(f[6:]): du.add(f[1])
# 書き手 = application_name が dleam-meter(ensure_conn の名)で DU の pid でない行。それ以外の dleam_meter の行(r の psql など)は other
def kind(r): return 'du' if r[0] in du else ('writer' if r[1] == 'dleam-meter' else 'other')
w = [len({r[0] for r in rows[t] if kind(r) == 'writer'}) for t in samples]
seen = collections.OrderedDict()
for t in samples:
    for r in rows[t]: seen.setdefault(r[0], r)
print(f'{max(w) if w else -1} {len(samples)}')
print('DU の pid:', ' '.join(sorted(du)) or '無し', '/ 書き手の数の分布:', dict(collections.Counter(w)))
for pid, r in seen.items(): print('pid', pid, kind(r), ' '.join(r[1:]))
PY2
)
  maxw=$(echo "$o" | head -1 | cut -d' ' -f1); n=$(echo "$o" | head -1 | cut -d' ' -f2); echo "$o" | sed -n '2,$p' | sed 's/^/    /' | cut -c1-220
  note "(k-) cancel $cancels 回・57014 $e57 回・kill $kills 回、見た $n 回、書き手の backend の山 $maxw、seat の幅" "$(awk '$1 == "#" {print $3}' "$OUT/k.watch" | sort -n | uniq -c | tr '\n' ' ')"
  note "(k-) 前段の log の 57014 の例" "$(grep 'write failed.*57014' "$FLOG" | tail -n 1 | cut -c1-300)"
  chk "(k1) 締め切りの CancelRequest に核が 57014 を返す(20 回)" $rc
  chk "(k2) 返事が無くて kill した回は 0" "$([ "$kills" = 0 ]; echo $?)"
  chk "(k3) 書き手の dleam_meter の backend は毎 100ms 見て 1 本以下($n 回見た)" "$([ "$maxw" -le 1 ] && [ "$n" -ge 30 ]; echo $?)"
  sent=$(awk '{print $1}' "$OUT/k.sent" 2>/dev/null); sent=${sent:-0}; note "(k-) 送った要求(数・誤り)" "$(cat "$OUT/k.sent")"
  until_true 60 "[ \"\$(SU dleam_meter -c \"select count(*) from meter.request where database = 'cxa' and role = 'cxa_app' and at >= '$T0'\")\" -ge $sent ]"
  w=$(SU dleam_meter -c "select count(*) from meter.request where database = 'cxa' and role = 'cxa_app' and at >= '$T0'")
  g=$(SU dleam_meter -c "select coalesce(sum(lost_rows), 0) from meter.gap where at >= '$T0'")
  chk "(k4) 外した後、送った $sent 要求が meter.request に全部書ける(書けた $w)・meter.gap 0($g)" "$([ "$w" = "$sent" ] && [ "$g" = 0 ]; echo $?)"
  ;;
n)
  echo "== n 前段の数え(池 + 認証 + 内 + 聞き役 + 3 本目)が核の seat と前後の ctl の読みで挟まれる"
  rm -f "$OUT"/n.*
  # 客:TCP の 1 本(100ms ごとの select 1)と LISTEN の 1 本(聞き役の接続が 1 本開く)
  feed "$OUT/n.stop" "$OUT/n.sent" & NF=$!
  python3 -I - "$W" "$FT" "$APW" "$OUT/n.stop" "$OUT/n.listen" <<'PY3' &
import os, sys, time
sys.path.insert(0, sys.argv[1])
from tcp_wire import login, query, read_msg
ft, pw, stop, outf = int(sys.argv[2]), sys.argv[3], sys.argv[4], sys.argv[5]
r, e = login(ft, 'cxa_app', pw, 'cxa')
if not r:
    open(outf, 'w').write(f'login FAIL {e}\n'); sys.exit(1)
s = r[0]
query(s, 'listen cyn')
while True:
    t, body = read_msg(s)
    if t == b'Z': break
open(outf, 'w').write('listening\n')
while not os.path.exists(stop): time.sleep(0.2)
s.close()
PY3
  NL=$!
  until_true 30 "[ -s \"$OUT/n.sent\" ] && grep -q listening \"$OUT/n.listen\""; chk "(n0) 客 2 本(TCP の文・LISTEN)が流れている" $?
  # 窓:ctl の読みだけを 35 秒(conn_sample は 10 秒ごと)。窓の間は psql を開かない。行が 3 つに足りなければ窓を足す(最大 3 つ)
  : > "$OUT/n.seat"; got=0
  for w in 1 2 3; do
    tw0=$(date +%s%3N)
    while [ $(( $(date +%s%3N) - tw0 )) -lt 35000 ]; do tb=$(date +%s%3N); v=$(seat); echo "$tb $v $(date +%s%3N) $w" >> "$OUT/n.seat"; sleep 0.1; done
    tw1=$(date +%s%3N); echo "W $w $tw0 $tw1" >> "$OUT/n.win"
    got=$(SU dleam_meter -c "select count(*) from meter.conn_sample where (extract(epoch from at) * 1000)::bigint between $tw0 + 500 and $tw1 - 500")
    [ "$got" -ge 3 ] && break
  done
  touch "$OUT/n.stop"; wait "$NF" "$NL"
  SU dleam_meter -F ' ' -c "select (extract(epoch from at) * 1000)::bigint, lent, idle, third, listen, auth, internal, coalesce(core_sessions::text, 'NULL') from meter.conn_sample where at >= to_timestamp($(head -1 "$OUT/n.win" | cut -d' ' -f3) / 1000.0) order by at" > "$OUT/n.rows"
  note "(n-) 行(at の ms・lent・idle・third・listen・auth・internal・core_sessions)" "$(cat "$OUT/n.rows")"
  o=$(python3 -I - "$OUT/n.rows" "$OUT/n.seat" "$OUT/n.win" <<'PY4'
import sys
rows = [l.split() for l in open(sys.argv[1]) if l.strip()]
seats = [(int(a), int(b), int(c), w) for a, b, c, w in (l.split() for l in open(sys.argv[2]) if len(l.split()) == 4)]
wins = [(int(a), int(b)) for _, _, a, b in (l.split() for l in open(sys.argv[3]))]
bad = n = 0
for r in rows:
    at = int(r[0]); f = sum(int(x) for x in r[1:7])
    win = [w for w in wins if w[0] + 500 <= at <= w[1] - 500]
    if not win: continue
    # 前:at までに読み終えた最後の読み。後:at より後に読み始めた最初の読み。挟みはその間の読み全部の min・max
    bi = [i for i, (tb, v, ta, _) in enumerate(seats) if ta <= at]
    ai = [i for i, (tb, v, ta, _) in enumerate(seats) if tb > at]
    if not bi or not ai: print(f'row at={at}: 前後の ctl の読みが無い'); bad += 1; continue
    span = [v for _, v, _, _ in seats[bi[-1]:ai[0] + 1]]
    lo, hi = min(span), max(span); good = lo <= f <= hi; n += 1
    print(f'row at={at} 前段の数え {f}(lent {r[1]} idle {r[2]} third {r[3]} listen {r[4]} auth {r[5]} internal {r[6]})・'
          f'core_sessions {r[7]}・ctl 前 {seats[bi[-1]][1]}・後 {seats[ai[0]][1]}({lo}〜{hi})→ {"ok" if good else "NG"}')
    bad += not good
print(f'窓の中の行 {n}')
sys.exit(1 if bad or n < 3 else 0)
PY4
); rc=$?; echo "$o" | sed 's/^/    /'
  chk "(n1) 前段の数えが窓の中の全部の行(3 つ以上)で ctl の seat の前後の読みに挟まれる" $rc
  chk "(n2) 最後の行で内の接続が 3 本以上(見張り・書き手・DU の読み)数えられている" "$(tail -n 1 "$OUT/n.rows" | awk '{exit !($7 >= 3)}'; echo $?)"
  ;;
esac; done

echo "== z 後始末"
chk "(z1) 核が生きている(管理の口が答える)" "$(adm list | grep -q '"ok":true'; echo $?)"
note "(z-) 前段の log の誤り(error)" "$(grep -c '\[error\]' "$FLOG") 行($(grep '\[error\]' "$FLOG" | tail -n 3 | cut -c1-200 | tr '\n' ' '))"
note "(z-) 前段の log の meter の warning" "$(grep -c 'dleam meter' "$FLOG") 行($(grep 'dleam meter' "$FLOG" | grep -v '57014\|passed the deadline' | tail -n 3 | cut -c1-200 | tr '\n' ' '))"
sudo pkill -u dleam-front 2>/dev/null; pkill -x wbxcore 2>/dev/null
if [ -n "$fail" ]; then echo "FAIL${fail}"; exit 1; fi
echo PASS
