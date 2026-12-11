#!/usr/bin/env bash
# 便 E1 の壊し:止めの FATAL の直しを 1 つずつ抜いた build で、段 stop-fatal(test/compat/stop_fatal.mjs)の狙いの項が FAIL になることを見る。
#   B-f   no-stop-fatal   dleam_signal.erl の止めの合図(stop_sessions)を抜く → 遊ぶ方の 57P01・往復中の方の 08007 の項が落ちる
#   B-v2  v2-503          server.gleam の止めの枝で /v2 の上がりを 503 に戻す(r2、柏木 ゲート 2 P0-1)→ 101 と t24 の PgSession・classifyWire の wire_switch の項が落ちる
#   B-pt  pretls-no-stop  dleam_pgwire.erl の TLS の前の読みが合図で抜けない(r1 の gen_tcp:recv と同じ形。柏木 P1-1)→ 黙る TCP の接続の項が落ちる
# erl の壊しは今の前段の build(DLEAM_CI_SHIPMENT か build/erlang-shipment)を写し、壊した .erl を erlc で写しの ebin に入れる。
# gleam の壊しは src を替えて gleam export erlang-shipment し、出来た build を写す(試験の build なら testbuild の module を足す)。src は終わりに
# 元へ戻して build し直す(trap)。前段 a を壊した写しで起こして stop_fatal.mjs を流し、終わりに元の build で起こし直す。
# 狙いの項が全部 FAIL なら KILLED、1 つでも MISSED があれば非 0。run.sh の段 stop-fatal-break(stop-fatal の後)
#   stop-fatal-break.sh [名の正規表現]
set -uo pipefail
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
front=$(cd "$here/../.." && pwd)
ship=${DLEAM_CI_SHIPMENT:-$front/build/erlang-shipment}
ci=${DLEAM_CI_DIR:-$front/.ci}
only=${1:-.}
t=$ci/stop-fatal-break; rm -rf "$t"; mkdir -p "$t"
gleam_touched=
restore() {
  if [[ -n $gleam_touched ]]; then
    cp "$t/server.gleam.orig" "$front/src/dleam/server.gleam"
    ( cd "$front" && gleam export erlang-shipment > "$t/restore.build.txt" 2>&1 ) || echo "WARN 元の src での build し直しが落ちた($t/restore.build.txt)"
  fi
}
trap restore EXIT

# 1 回だけ当たる元の字を替えた写しを出す。当たりが 1 回でなければ NOMATCH
mutate() { # <src> <out> <元> <替え>
  python3 - "$@" <<'PY'
import sys
src, out, old, new = sys.argv[1:5]
s = open(src).read()
n = s.count(old)
if n != 1:
    print(f"NOMATCH ({src} に元の字が {n} 回)"); sys.exit(1)
open(out, 'w').write(s.replace(old, new))
PY
}

# erl の壊しの写し:<名> <module のファイル> <元> <替え> → $t/<名>/ship
erl_ship() {
  local d=$t/$1; mkdir -p "$d"
  mutate "$front/src/$2" "$d/$2" "$3" "$4" || return 1
  cp -r "$ship" "$d/ship"
  erlc -o "$d/ship/dleam_front/ebin" "$d/$2" > "$d/erlc.txt" 2>&1 || { echo "ERLC_FAIL $1"; return 1; }
}

# gleam の壊しの写し:<名> <元> <替え>(src/dleam/server.gleam)→ $t/<名>/ship
gleam_ship() {
  local d=$t/$1; mkdir -p "$d"
  cp "$front/src/dleam/server.gleam" "$t/server.gleam.orig"
  mutate "$t/server.gleam.orig" "$d/server.gleam" "$2" "$3" || return 1
  gleam_touched=1
  cp "$d/server.gleam" "$front/src/dleam/server.gleam"
  ( cd "$front" && gleam export erlang-shipment > "$d/build.txt" 2>&1 ) || { echo "BUILD_FAIL $1"; return 1; }
  cp -r "$front/build/erlang-shipment" "$d/ship"
  # 試験の build(run.sh の ws-test-build)で流している時は、同じ module を足す
  if [[ -f $ship/dleam_front/ebin/dleam_ws_unpatched.beam ]]; then
    erlc -o "$d/ship/dleam_front/ebin" "$front/testbuild/dleam_ws_unpatched.erl" >> "$d/build.txt" 2>&1 || { echo "ERLC_FAIL $1"; return 1; }
  fi
  restore; gleam_touched=
}

# 名@@狙いの項(FAIL になるはずの項の頭。| で並べる)
declare -A target=(
  [no-stop-fatal]='idle session got FATAL 57P01|round-trip session got FATAL 08007'
  [v2-503]='new /v2 upgrade during the stop is accepted with 101|new /v2 session during the stop \(t24 PgSession\)'
  [pretls-no-stop]='silent pre-TLS TCP connection was closed by the stop'
)

build() {
  case $1 in
    no-stop-fatal) erl_ship no-stop-fatal dleam_signal.erl '              catch dleam_ws_reg:stop_sessions(?STOP_WAIT_MS),
' '' ;;
    v2-503) gleam_ship v2-503 '      True, Get, "/v2" ->' '      True, Get, "/v2-stop-fatal-break" ->' ;;
    pretls-no-stop) erl_ship pretls-no-stop dleam_pgwire.erl '                {tcp_error, Sock, _} -> closed;
                {dleam_ws_switched, stop} -> stopped(), take(Sock, N, Deadline, Buf)
' '                {tcp_error, Sock, _} -> closed
' ;;
  esac
}

missed=0
for name in no-stop-fatal v2-503 pretls-no-stop; do
  [[ $name =~ $only ]] || continue
  if ! build "$name"; then echo "BROKEN $name"; missed=1; continue; fi
  DLEAM_CI_SHIPMENT=$t/$name/ship node "$front/test/compat/stop_fatal.mjs" > "$t/$name/run.txt" 2>&1; rc=$?
  "$here/cluster.sh" front a stop; "$here/cluster.sh" front a start
  sed 's/^/  /' "$t/$name/run.txt"
  ok=1
  IFS='|' read -ra items <<<"${target[$name]}"
  for it in "${items[@]}"; do grep -qE "^FAIL $it" "$t/$name/run.txt" || ok=; done
  if [[ $rc != 0 && -n $ok ]]; then echo "KILLED $name (rc $rc)"; else echo "MISSED $name (rc $rc)"; missed=1; fi
done
exit $missed
