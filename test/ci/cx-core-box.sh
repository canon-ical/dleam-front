#!/usr/bin/env bash
# 便 CX(契約 2026-12-01_09):本物の核(business/dleam-core の staging ff542403、K1・K3 入り。台で build した物)の前に前段を
# 1 つ置き、核の session の上限(WBX_SESSION_LIMIT_S、既定の 120 秒のまま)の下で次の 3 つを見る。binbox の台(核の像)の上で。
# 形は mem-core-box.sh(便 M6a)と同じ。
#   (a) DDL の role の TCP の session(前段が startup に _dleam.hold=1 を付ける)が 120 秒を越えて生き、取引も 120 秒をまたぐ。
#       対照:前段を通さず核へ直に繋いだ session は 120 秒で切られる
#   (b) LISTEN の聞き役(_dleam.hold=1 で開く)が 120 秒を越えて生き、通知が届き続ける。聞き役の核の backend は同じ
#   (c) /v2・TCP の session が SET した値(placeholder の app.x・work_mem・statement_timeout)が、借りて返す形で次に借りた
#       別の核の接続に写される(前段は核の上で dleam.session_gucs を読む)
#   母艦: binbox up <名>
#         binbox run <名> <核の木> -- 'bash ~/binbox-bin/core-build.sh all'      核を台で build(母艦では build しない)
#         front/test/ci/cx-core-box.sh send <名> [段...]   前段の木(git の HEAD の front・infra/hosts.env)と .cx-tools の gleam・
#                                                         rebar3 を台の /tmp/cxw へ送り、台で前段を build して box を流し、
#                                                         build/cx/core-box${TAG:-}.txt へ
#   台:   bash /tmp/cxw/cx-core-box.sh box [u a b c p]
#   (p) 便 CXr2:同じ本番の build の前段を engine pg で起こし直すと、dleam.wal_rate の無い核の database で DDL の role の TCP は
#       0A000、アプリの role は開く(素の PG の台の判定が今のまま)。終わったら engine core で起こし直す
#   (u) 台で gleam test(単体。母艦では流さない)
# 前段は本番の build(gleam export erlang-shipment のまま。試験の module dleam_ws_unpatched が入っていないことを見る)。便 CXr2 で
# dleam_hold:checks が engine = core の台を「核の WAL の帯域が効いている」と見て DDL の role の TCP を開く(核は dleam.wal_rate を
# 持たない)。CX_FRONT_BUILD=test で試験の build(CX の形)。合否は性質だけ(数の線を置かない)
# 壊し:CX_MUT=hold は判定を CX の形(engine を見ない)へ戻して build する。(a) が (a1) の 0A000 で落ちれば KILLED
#   (h) 便 C5(設計 D1 4.2 の 3、試し 5):前段の内の接続(見張り dleam_probe・書き込みの見張り dleam_guard。role dleam_probe)が
#       startup の _dleam.hold=1 で核の WBX_SESSION_LIMIT_S(120 秒)を越えて生きる(同じ backend の pid のまま 150 秒)。
#       対照:同じ role で核へ直に繋いだ session は 120 秒で切られる。壊し:C5_MUT=nohold は _dleam.hold を外して build する
#       (見張りの backend が 120 秒で切られて繋ぎ直す ── pid が替われば KILLED)
#   (q) 便 CZ:便 C9 の試し 1 を核の上で。前段と核の間に wire の中継(cz_core.py)を挟み、1 本の認証で核に流れる問い(借りる時の
#       頭・客の文より前の Q・P)が 2 つ以下、stats_baseline・DISCARD ALL が無い
#   (w) 便 CZ:便 C7 を核の上で。probe.stall_ms は既定(15 秒)のまま、核を SIGSTOP で 25 秒固めると 14 秒の間は Primary のまま・
#       猶予を越えて NoPrimary・解くと戻る。核を止める(SIGTERM)と次の周期で NoPrimary(3 秒の内)、起こし直すと戻る。最後に流す
set -uo pipefail
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)

if [ "${1:-}" = send ]; then
  name=${2:?usage: cx-core-box.sh send <binbox の名> [段...]}; shift 2
  repo=$(cd "$here/../../.." && pwd)
  ip=$(cat "$HOME/.cache/binbox/$name/ip") || { echo "台 $name の ip が無い(binbox up)"; exit 1; }
  key=${BINBOX_KEY:-$HOME/.config/harness/dleam-core-poc/key.pem}
  so=(-i "$key" -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o LogLevel=ERROR -o ConnectTimeout=8 -o ServerAliveInterval=15 -o IdentitiesOnly=yes -o ForwardAgent=no)
  t=$(mktemp -d); mkdir -p "$t/cxw"
  cp "$here/cx-core-box.sh" "$here/cx_core.py" "$here/cz_core.py" "$here/tcp_wire.py" "$t/cxw/"
  cp "$repo/.cx-tools/gleam" "$repo/.cx-tools/rebar3" "$t/cxw/"
  grep -E '^OTP_(VERSION|SHA256)=' "$repo/infra/hosts.env" > "$t/cxw/otp.env"
  ( cd "$repo" && git archive --format=tar HEAD front infra/du.env ) > "$t/cxw/front.tar"   # infra/du.env は単体の du_env_test が読む
  tar -C "$t" -czf - cxw | ssh "${so[@]}" "ubuntu@$ip" 'rm -rf /tmp/cxw && tar -C /tmp -xzf -' || { echo "送れない"; exit 1; }
  rm -rf "$t"; mkdir -p "$repo/build/cx"
  ssh "${so[@]}" "ubuntu@$ip" "CX_MUT=${CX_MUT:-} C5_MUT=${C5_MUT:-} CX_FRONT_BUILD=${CX_FRONT_BUILD:-prod} bash /tmp/cxw/cx-core-box.sh box $*" 2>&1 | tee "$repo/build/cx/core-box${TAG:-}.txt"
  rc=${PIPESTATUS[0]}
  ssh "${so[@]}" "ubuntu@$ip" 'tar -C $HOME/runs --exclude=cx/walsend.key --exclude=cx/tls -czf - cx' > "$repo/build/cx/core-box${TAG:-}-logs.tgz" 2>/dev/null || true
  exit "$rc"
fi
[ "${1:-}" = box ] || { sed -n '2,20p' "$0"; exit 2; }
shift; STEPS=${*:-a b c}

export LC_ALL=C.UTF-8 LANG=C.UTF-8; cd "$HOME"
R=$HOME/dleam-core-poc; PG=$HOME/pg-native/bin; BIN=${WBXBIN:-$R/host/target/release/wbxcore}; G=$HOME/gbuild/guest.wasm
W=/tmp/cxw; OUT=$HOME/runs/cx; rm -rf "$OUT"; mkdir -p "$OUT"
PORT=5643; DD=$HOME/pgdata-cx; SOCK=/tmp/cxsock; ASOCK=$SOCK/admin.sock; WS=5646; SB=$HOME/cx-s1
FP=5645; FT=5647; FV=/var/lib/cx-front; FE=/opt/cx-front
SLOG=$OUT/server.log; FLOG=$OUT/front.log
fail=""
ok() { echo "  ok   $1"; }
ng() { echo "  FAIL $1"; fail="$fail|$1"; }
chk() { if [ "$2" = 0 ]; then ok "$1"; else ng "$1"; fi; }
note() { echo "  note $1: $(echo "$2" | head -6 | tr '\n' ' ' | cut -c1-400)"; }
until_true() { local lim=$1; shift; local t0=$SECONDS; until eval "$*"; do [ $((SECONDS - t0)) -ge "$lim" ] && return 1; sleep 0.2; done; return 0; }
uuid() { cat /proc/sys/kernel/random/uuid; }
adm() { sudo python3 -c 'import socket,sys
s=socket.socket(socket.AF_UNIX); s.connect(sys.argv[1]); s.sendall((sys.argv[2]+"\n").encode()); b=b""
while not b.endswith(b"\n"):
    c=s.recv(65536)
    if not c: break
    b+=c
print(b.decode().strip())' "$ASOCK" "$1"; }
# 基盤の役(台の root の peer = bootstrap superuser)
SU() { local db=$1; shift; sudo "$PG/psql" -X -q -At -v ON_ERROR_STOP=1 -h "$SOCK" -p "$PORT" -U "$(whoami)" -d "$db" "$@" 2>&1; }

# ---- 前段の道具(OTP は builds.hex.pm、hosts.env の版と sha256。gleam・rebar3 は母艦の写し)と、前段の build(試験の build)
. "$W/otp.env"; OTP=/opt/OTP-$OTP_VERSION
if [ ! -x "$OTP/bin/erl" ]; then
  curl -fsS -o /tmp/otp.tgz "https://builds.hex.pm/builds/otp/amd64/ubuntu-24.04/OTP-$OTP_VERSION.tar.gz" || { echo "OTP を落とせない"; exit 1; }
  echo "$OTP_SHA256  /tmp/otp.tgz" | sha256sum -c --quiet - || { echo "OTP の sha256 が合わない"; exit 1; }
  sudo tar -C /opt -xzf /tmp/otp.tgz && ( cd "$OTP" && sudo ./Install -minimal "$OTP" > /dev/null ) || { echo "OTP を入れられない"; exit 1; }
fi
sudo install -m 755 "$W/gleam" "$W/rebar3" /usr/local/bin/
export PATH=$OTP/bin:/usr/local/bin:$PATH
rm -rf "$W/src"; mkdir -p "$W/src"; tar -C "$W/src" -xf "$W/front.tar"
if [ "${CX_MUT:-}" = hold ]; then
  sed -i 's/maps:get(engine, St, pg) =:= core orelse test_ddl_allowed()/test_ddl_allowed()/' "$W/src/front/src/dleam_hold.erl"
  grep -q 'case test_ddl_allowed() of' "$W/src/front/src/dleam_hold.erl" || { echo "壊し hold が当たらない"; exit 1; }
  echo "  壊し hold:dleam_hold:checks を engine を見ない形(CX)へ戻した"
fi
if [ "${C5_MUT:-}" = nohold ]; then
  sed -i 's/^epgsql_app_name(Name) -> \[Name, 0, "_dleam.hold", 0, "1"\]\./epgsql_app_name(Name) -> Name./' "$W/src/front/src/dleam_hold.erl"
  grep -q '^epgsql_app_name(Name) -> Name\.' "$W/src/front/src/dleam_hold.erl" || { echo "壊し nohold が当たらない"; exit 1; }
  echo "  壊し nohold:内の接続(見張り・書き込みの見張り・台帳)の startup から _dleam.hold=1 を外した"
fi
( cd "$W/src/front" && gleam export erlang-shipment > "$OUT/ship.txt" 2>&1 \
  && if [ "${CX_FRONT_BUILD:-prod}" = test ]; then erlc -o build/erlang-shipment/dleam_front/ebin testbuild/dleam_ws_unpatched.erl; fi ) \
  || { echo "前段の build が落ちた"; tail -20 "$OUT/ship.txt"; exit 1; }
echo "  前段 $(cd "$W/src/front" && gleam --version) / $(erl -noshell -eval 'io:format("~s",[erlang:system_info(otp_release)]),halt().')、build ${CX_FRONT_BUILD:-prod}"
if [ "${CX_FRONT_BUILD:-prod}" = prod ]; then
  chk "(s1) 本番の build:shipment に試験の module(dleam_ws_unpatched)が無い" \
    "$(find "$W/src/front/build/erlang-shipment" -name 'dleam_ws_unpatched*' | grep -q .; [ $? = 1 ]; echo $?)"
fi

# ---- 核(既定の session の上限 120 秒のまま。scram・admin socket・同期の名 ANY 1 (s1) と受けの WAL の node s1)
pkill -x wbxcore 2>/dev/null; until_true 30 '! pgrep -x wbxcore >/dev/null' || { echo "前の核が止まらない"; exit 1; }
rm -rf "$DD" "$DD.wal" "$DD.slru" "$DD.tenants" "$DD.wasi" "$DD.sweep" "$SB"; cp -a "$HOME/pgtemplate" "$DD"
mkdir -p "$SOCK"; chmod 0777 "$SOCK"; : > "$OUT/tenants.txt"; touch "$OUT/enforce.on"
( umask 077; openssl rand -hex 32 > "$OUT/walsend.key" )
# run_core:核を起こす(段 w は止めた後にこれで起こし直す。log は足していく)
run_core() {
(env -u WBX_SESSION_LIMIT_S WBX_AUTH=scram-sha-256 WBX_QUIET=1 WBX_TENANTS="$OUT/tenants.txt" WBX_ENFORCE_FILE="$OUT/enforce.on" \
   WBX_SOCKET_DIR="$SOCK" WBX_ADMIN_SOCKET="$ASOCK" WBX_WALSEND_LISTEN=127.0.0.1:$WS WBX_WALSEND_KEY_FILE="$OUT/walsend.key" WBX_START_UNFENCED=1 \
   "WBX_SYNC_STANDBY_NAMES=ANY 1 (s1)" \
   setsid "$BIN" "$G" "$DD" "$PORT" >> "$SLOG" 2>&1 &)
}
: > "$SLOG"; run_core
(env WBX_STANDBY_OF=127.0.0.1:$WS WBX_NODE_NAME=s1 WBX_WALSEND_KEY_FILE="$OUT/walsend.key" setsid "$BIN" --walnode "$SB" > "$OUT/s1.log" 2>&1 &)
until_true 180 '[ -S "$ASOCK" ] && (echo > /dev/tcp/127.0.0.1/$PORT) 2>/dev/null' || { echo "核が起きない"; tail -20 "$SLOG"; exit 1; }
CPID=$(pgrep -f "$G $DD $PORT" | head -n 1)
echo "  核 pid $CPID($(sha256sum "$BIN" | cut -c1-12))、WBX_SESSION_LIMIT_S は既定(120 秒)"

# ---- テナント cxa と role(アプリの role cxa_app、DDL の role dleam_ddl_cxa はその member)
for d in probe cxa; do adm "create $d id=$(uuid)" > "$OUT/create-$d.txt"; grep -q '"ok":true' "$OUT/create-$d.txt" || { echo "create $d が落ちた:$(cat "$OUT/create-$d.txt")"; exit 1; }; done
APW=$(openssl rand -hex 16); DPW=$(openssl rand -hex 16); PPW=$(openssl rand -hex 16)
printf "create role cxa_app login password '%s'; grant connect, create on database cxa to cxa_app; grant create on schema public to cxa_app;
        create role dleam_ddl_cxa login password '%s' in role cxa_app; grant connect on database cxa to dleam_ddl_cxa" "$APW" "$DPW" \
  | SU cxa > "$OUT/role-cxa.txt" || { echo "role cxa が作れない:$(cat "$OUT/role-cxa.txt")"; exit 1; }
printf "create role dleam_probe login password '%s'; grant connect on database probe to dleam_probe" "$PPW" | SU probe > "$OUT/probe-role.txt" || { echo "見張りの role を作れない"; exit 1; }

# ---- 前段(engine core、TCP の口つき、本番の build)。池の遊びは 1 秒((c) で借り直しを作る。条件は「前の接続が消えた」で見る)
mkdir -p "$OUT/tls"; openssl req -x509 -newkey rsa:2048 -nodes -days 2 -subj '/CN=*.pg.dleam.io' -keyout "$OUT/tls/server.key" -out "$OUT/tls/server.crt" > /dev/null 2>&1
id dleam-front >/dev/null 2>&1 || sudo useradd -M -s /usr/sbin/nologin dleam-front
sudo pkill -u dleam-front 2>/dev/null; sudo rm -rf "$FE" "$FV"; sudo mkdir -p "$FE"; sudo cp -r "$W/src/front/build/erlang-shipment/." "$FE/"; sudo chmod -R go-w,o+rX "$FE"
sudo install -d -m 755 -o dleam-front -g dleam-front "$FV"
sudo install -m 640 -o root -g dleam-front "$OUT/tls/server.key" "$FV/server.key"; sudo install -m 644 "$OUT/tls/server.crt" "$FV/server.crt"
# start_front <engine>:前段を(止めて)その engine で起こす
start_front() {
sudo pkill -u dleam-front 2>/dev/null; until_true 30 '! pgrep -u dleam-front >/dev/null' || { echo "前の前段が止まらない"; exit 1; }
PPW=$PPW python3 - "$FP" "${2:-$PORT}" "$FT" "$FV" "$1" <<'PY' | sudo install -m 640 -o root -g dleam-front /dev/stdin "$FV/front.json"
import json, os, sys
fp, port, ft, fv, engine = sys.argv[1:6]
print(json.dumps({"listen": {"host": "127.0.0.1", "port": int(fp)}, "engine": engine, "self": "box",
  "nodes": [{"name": "box", "pg": {"host": "127.0.0.1", "port": int(port)}, "front": "http://127.0.0.1:%s/sql" % fp}],
  "probe": {"user": "dleam_probe", "password": os.environ["PPW"], "database": "probe", "interval_ms": 1000},
  "tcp": {"host": "127.0.0.1", "port": int(ft), "cert": fv + "/server.crt", "key": fv + "/server.key"},
  "pool": {"idle_ms": 1000}}))
PY
: >> "$FLOG"; sudo chmod 666 "$FLOG"
( cd "$FV" && sudo -u dleam-front env -i PATH="$OTP/bin:/usr/bin:/bin" HOME="$FV" DLEAM_FRONT_CONFIG="$FV/front.json" \
    setsid sh "$FE/entrypoint.sh" run >> "$FLOG" 2>&1 & )
until_true 120 'curl -s -o /dev/null --max-time 2 "http://127.0.0.1:$FP/"' || { echo "前段が起きない"; tail -20 "$FLOG"; exit 1; }
until_true 60 '(echo > /dev/tcp/127.0.0.1/$FT) 2>/dev/null' || { echo "前段の TCP の口が開かない"; tail -20 "$FLOG"; exit 1; }
echo "  前段:HTTP $FP・TCP $FT(engine $1、核の口 ${2:-$PORT})"
}
start_front core
# cx_core.py の確かめ(ok / FAIL の行)は台本の合否にも数える
PY_() { local o rc; o=$(python3 -I "$W/cx_core.py" "$@" 2>&1); rc=$?; echo "$o" | sed 's/^/  /'
  [ $rc = 0 ] || ng "cx_core.py $1 の確かめ($(grep -c '^FAIL' <<< "$o") FAIL, rc $rc)"; }

for st in $STEPS; do case $st in
u)
  echo "== u 単体(gleam test、台で)"
  ( cd "$W/src/front" && gleam test > "$OUT/gleam-test.txt" 2>&1 ); rc=$?
  note "(u-) gleam test の終わり" "$(grep -E 'passed|failed|Failed' "$OUT/gleam-test.txt" | tail -n 3)"
  chk "(u1) gleam test が通る(rc $rc)" "$rc"
  ;;
p)
  echo "== p engine pg の前段(同じ本番の build)では DDL の role の TCP は今どおり 0A000"
  start_front pg
  PY_ refused "$FT" cxa dleam_ddl_cxa "$DPW" cxa_app "$APW"
  start_front core
  ;;
a)
  echo "== a DDL の role の TCP の session(_dleam.hold=1)が 120 秒を越えて生きる"
  # 対照:前段を通さず核へ直に(_dleam.hold 無し)。150 秒眠る文は核の session の上限で切られる
  ( PGPASSWORD=$APW "$PG/psql" -X -q -At -h 127.0.0.1 -p "$PORT" -U cxa_app -d cxa -c "select pg_sleep(150)" > "$OUT/a-direct.txt" 2>&1; echo "rc=$?" >> "$OUT/a-direct.txt" ) &
  DIRECT=$!
  PY_ hold "$FT" cxa dleam_ddl_cxa "$DPW" 150
  wait "$DIRECT"
  note "(a-) 核へ直に繋いだ session の答え" "$(cat "$OUT/a-direct.txt")"
  chk "(a6) 対照:前段を通さず核へ直に繋いだ session は 120 秒の上限で切られる" "$(grep -q 'rc=0' "$OUT/a-direct.txt"; [ $? = 1 ]; echo $?)"
  ;;
b)
  echo "== b LISTEN の聞き役(_dleam.hold=1)が 120 秒を越えて生きる"
  PY_ listen "$FT" cxa cxa_app "$APW" 150 \
    "sudo $PG/psql -X -q -At -h $SOCK -p $PORT -U $(whoami) -d cxa -c \"select pg_notify('cx', '@N@')\"" \
    "sudo $PG/psql -X -q -At -h $SOCK -p $PORT -U $(whoami) -d cxa -c \"select string_agg(pid::text, ',') from pg_stat_activity where application_name = 'dleam-listen'\""
  ;;
c)
  echo "== c 借りて返す形で dleam.session_gucs の写しが効く(TCP・/v2)"
  note "(c-) 核の dleam.session_gucs の形" "$(SU cxa -c "set app.cx = 'x'; select current_setting('dleam.session_gucs')")"
  PY_ gucs "$FT" "$FP" cxa cxa_app "$APW" \
    "sudo $PG/psql -X -q -At -h $SOCK -p $PORT -U $(whoami) -d cxa -c \"select string_agg(pid::text, ' ') from pg_stat_activity where usename = 'cxa_app' and application_name = 'dleam-front'\""
  ;;
h)
  echo "== h 内の接続(見張り・書き込みの見張り、_dleam.hold=1)が 120 秒を越えて生きる(便 C5 の試し 5)"
  PIDS="SU probe -c \"select string_agg(pid::text, ',' order by pid) from pg_stat_activity where usename = 'dleam_probe' and application_name = '' and pid <> pg_backend_pid()\""
  until_true 30 '[ -n "$(eval "$PIDS")" ]' || ng "(h0) 見張りの接続が核に見えない"
  H0=$(eval "$PIDS"); T0=$SECONDS
  note "(h-) 始めの見張りの backend" "$H0"
  # 対照:同じ role で前段を通さず核へ直に(_dleam.hold 無し。application_name は psql なので上の組に入らない)。
  # 150 秒眠る文は核の session の上限で切られる
  ( PGPASSWORD=$PPW "$PG/psql" -X -q -At -h 127.0.0.1 -p "$PORT" -U dleam_probe -d probe -c "select pg_sleep(150)" > "$OUT/h-direct.txt" 2>&1; echo "rc=$?" >> "$OUT/h-direct.txt" ) &
  DIRECT=$!
  # 150 秒の間、10 秒ごとに見る:見張りの backend の組が替わらない(核が切れば前段は同じ周期で繋ぎ直し、pid が替わる)
  HB=""
  while [ $((SECONDS - T0)) -lt 150 ]; do
    sleep 10; H=$(eval "$PIDS"); [ "$H" = "$H0" ] || HB="$HB $((SECONDS - T0))s:$H"
  done
  wait "$DIRECT"
  note "(h-) 150 秒の後の見張りの backend" "$(eval "$PIDS")$( [ -n "$HB" ] && echo "(替わった:$HB)")"
  chk "(h1) 見張り・書き込みの見張りの backend が 150 秒の間同じ(核の 120 秒の上限で切られない)" "$( [ -n "$H0" ] && [ -z "$HB" ]; echo $?)"
  note "(h-) 核へ直に繋いだ session の答え" "$(cat "$OUT/h-direct.txt")"
  chk "(h2) 対照:同じ role で核へ直に繋いだ session は 120 秒の上限で切られる" "$(grep -q 'rc=0' "$OUT/h-direct.txt"; [ $? = 1 ]; echo $?)"
  ;;
q)
  echo "== q 1 本の認証で核に流れる問いが 2 つ以下(便 C9 の試し 1 を核の上で。便 CZ)"
  # 核の log は文を出さないので、前段と核の間に wire の中継(cz_core.py proxy)を挟み、前段が核へ送った Q・P を接続ごとに数える
  QP=5649; QLOG=$OUT/q-wire.txt; : > "$QLOG"
  ( setsid python3 -I "$W/cz_core.py" proxy "$QP" "$PORT" "$QLOG" > "$OUT/q-proxy.txt" 2>&1 & )
  until_true 10 '(echo > /dev/tcp/127.0.0.1/$QP) 2>/dev/null' || ng "(q0) 中継が開かない"
  start_front core "$QP"
  o=$(python3 -I "$W/cz_core.py" authq "$FT" cxa cxa_app "$APW" 4 "$QLOG" 2>&1); rc=$?; echo "$o" | sed 's/^/  /'
  grep -q '^FAIL' <<< "$o" && ng "(q) cz_core.py authq の確かめ($(grep -c '^FAIL' <<< "$o") FAIL)"
  [ $rc = 0 ] || ng "(q) cz_core.py authq rc $rc"
  start_front core
  pkill -f "cz_core.py proxy $QP" 2>/dev/null
  ;;
w)
  echo "== w 見張りの往復中の猶予(probe.stall_ms 既定 15 秒のまま)が核の上で効き、核を止めると次の tick で NoPrimary(便 C7 を核の上で。便 CZ)"
  # 判定の替わりは前段の log の「dleam: route」の行(NoPrimary( / Primary("box"))を、行が届いた時刻つきで写して見る
  ( tail -n 0 -F "$FLOG" 2>/dev/null | while IFS= read -r l; do printf '%s %s\n' "$(date +%s.%N)" "$l"; done > "$OUT/w-flog-ts.txt" ) &
  WT=$!
  routes_after() { awk -v t="$1" '$1 >= t && /dleam: route/' "$OUT/w-flog-ts.txt"; }
  # 行は「#(charlist.from_string("dleam: route ~p -> ~p (~p)"), [前, 新, 観測])」(formatter が形を展開しない。便 C7 の記録)。
  # 新しい判定(2 つ目)の種類 Primary / NoPrimary を取り出す
  new_of() { sed -E 's/.*dleam: route[^"]*"\), \[//; s/^(No)?Primary\([^)]*\), //; s/^((No)?Primary)\(.*/\1/'; }
  first_after() { routes_after "$1" | while read -r ts rest; do [ "$(printf '%s' "$rest" | new_of)" = "$2" ] && { echo "$ts"; break; }; done; }
  sleep 3
  CPID=$(pgrep -f "$G $DD $PORT" | head -n 1)
  # (w1)(w2):核を SIGSTOP で 25 秒固める(見張りの問いは socket に出て答えを待つ往復中のまま)。猶予の 15 秒は Primary のまま
  T1=$(date +%s.%N); sudo kill -STOP "$CPID" 2>/dev/null || kill -STOP "$CPID"
  until_true 25 '[ -n "$(first_after "$T1" NoPrimary)" ]'
  while [ "$(echo "$(date +%s.%N) - $T1 < 25" | bc)" = 1 ]; do sleep 0.5; done
  T2=$(date +%s.%N); sudo kill -CONT "$CPID" 2>/dev/null || kill -CONT "$CPID"
  N1=$(first_after "$T1" NoPrimary)
  D1=$( [ -n "$N1" ] && echo "$N1 - $T1" | bc )
  note "(w-) 固めた後に NoPrimary へ替わるまで(秒)" "${D1:-来ない}"
  chk "(w1) 固めてから 14 秒の間は NoPrimary にならない(往復中の猶予 15 秒。猶予が無ければ数周期で替わる)" "$( [ -z "$N1" ] || [ "$(echo "$D1 >= 14" | bc)" = 1 ]; echo $?)"
  chk "(w2) 猶予を越えたら答えが無いまま NoPrimary へ(固めてから 25 秒の内)" "$( [ -n "$N1" ] && [ "$(echo "$D1 < 25" | bc)" = 1 ]; echo $?)"
  until_true 30 '[ -n "$(first_after "$T2" Primary)" ]'
  P1=$(first_after "$T2" Primary)
  chk "(w3) 解くと Primary(box) へ戻る" "$( [ -n "$P1" ]; echo $?)"
  note "(w-) 解いた後の見張りの遅い答えの notice" "$(awk -v t="$T2" '$1 >= t && /probe slow/' "$OUT/w-flog-ts.txt" | head -n 2 | cut -c1-200)"
  chk "(w4) 往復中だった問いの答えが 15 秒を越えた遅い答えとして数わる(probe slow の notice)" \
    "$(awk -v t="$T2" '$1 >= t && /probe slow/' "$OUT/w-flog-ts.txt" | grep -qE 'probe slow (1[5-9]|2[0-9]|3[0-9])[0-9]{3} ms'; echo $?)"
  sleep 3
  # (w5):核を止める(SIGTERM)→ 見張りの接続が閉じ、次の周期(1 秒)で NoPrimary。往復中の猶予を待たない
  T3=$(date +%s.%N); kill -TERM "$CPID"
  until_true 20 '[ -n "$(first_after "$T3" NoPrimary)" ]'
  N2=$(first_after "$T3" NoPrimary)
  D2=$( [ -n "$N2" ] && echo "$N2 - $T3" | bc )
  note "(w-) 止めてから NoPrimary へ替わるまで(秒)" "${D2:-来ない}"
  chk "(w5) 核を止めると次の周期で NoPrimary(止めてから 3 秒の内。猶予の 15 秒を待たない)" "$( [ -n "$N2" ] && [ "$(echo "$D2 < 3" | bc)" = 1 ]; echo $?)"
  until_true 60 '! pgrep -f "$G $DD $PORT" >/dev/null' || note "(w-) 核が止まらない" "$(pgrep -af wbxcore)"
  T4=$(date +%s.%N); run_core
  until_true 180 '[ -S "$ASOCK" ] && (echo > /dev/tcp/127.0.0.1/$PORT) 2>/dev/null' || ng "(w6-) 核が起き直らない"
  until_true 60 '[ -n "$(first_after "$T4" Primary)" ]'
  chk "(w6) 核を起こし直すと Primary(box) へ戻る" "$( [ -n "$(first_after "$T4" Primary)" ]; echo $?)"
  note "(w-) この段の route の行" "$(routes_after "$T1" | awk '{printf "%.1fs ", $1 - '"$T1"'; $1=""; print substr($0, 1, 160)}')"
  kill "$WT" 2>/dev/null; pkill -f "tail -n 0 -F $FLOG" 2>/dev/null
  CPID=$(pgrep -f "$G $DD $PORT" | head -n 1)
  ;;
esac; done

echo "== z 後始末"
chk "(z1) 核が生きている(管理の口が答える)" "$(adm list | grep -q '"ok":true'; echo $?)"
note "(z-) 前段の log の警告・誤り" "$(grep -cE '\[(warning|error)\]' "$FLOG") 行($(grep -E '\[(warning|error)\]' "$FLOG" | tail -n 3 | cut -c1-200 | tr '\n' ' '))"
sudo pkill -u dleam-front 2>/dev/null; pkill -x wbxcore 2>/dev/null
if [ -n "$fail" ]; then echo "FAIL${fail}"; exit 1; fi
echo PASS
