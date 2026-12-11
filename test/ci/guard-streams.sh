#!/usr/bin/env bash
# 流れ on(dleam.wal_streams)の台で、前段の 1 要求の WAL の上限がテナントの流れの WAL を数えることの試し(便 dleam-ext-rollout-guard。
# 中身は front/test/dleam_guard_streams_test.erl)。PG の build は要らない(Dleam の PG の展開木を読むだけ)。台・lab・AWS には触れない。
#
#   front/test/ci/guard-streams.sh [new|old]
#
#   new(既定):この作業木の見張り。4 つとも通る
#   old:G だけを数える前の見張り(GUARD_STREAMS_BASE の front/src/dleam_guard.erl)を code path の先に置いて同じ試しを流す。
#        流れ on の 3 つが落ち、流れ off の 1 つは通る(守りを外した形で落ちることを見る)
# env:DLEAM_TEST_STREAMS_ROOT(既定 ~/.cache/dleam-e4/root。PostGIS を含む展開木、読むだけ)・GUARD_STREAMS_WORK(既定
#      ~/.cache/dleam-ext-guard/run。tmpfs に置かない。終われば消す)・DLEAM_TEST_STREAMS_PORT(ports.sh。+1 も使う)・
#      GUARD_STREAMS_BASE(既定 2005742)。erl は systemd-run --user --scope(MemoryMax 4G、swap なし)の中で走る。
#      空きが 20GB を切っていれば流さずに exit 2(PG は build せず、書くのは 100MB ほど。40GB は build の線)
set -euo pipefail
mode=${1:-new}
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# 試しの台の port(61000〜65535 の内。ports.sh)
. "$here/ports.sh"
front=$(cd "$here/../.." && pwd)
export DLEAM_TEST_STREAMS_ROOT=${DLEAM_TEST_STREAMS_ROOT:-$HOME/.cache/dleam-e4/root}
export DLEAM_TEST_STREAMS_PORT=$DLEAM_TEST_STREAMS_PORT
work=${GUARD_STREAMS_WORK:-$HOME/.cache/dleam-ext-guard/run}
base=${GUARD_STREAMS_BASE:-2005742}
[[ -x $DLEAM_TEST_STREAMS_ROOT/usr/lib/postgresql/18/bin/postgres ]] || { echo "Dleam の PG の展開木が無い($DLEAM_TEST_STREAMS_ROOT)"; exit 1; }
[[ -f $DLEAM_TEST_STREAMS_ROOT/usr/share/postgresql/18/extension/postgis.control ]] || { echo "展開木に PostGIS が無い"; exit 1; }
avail=$(df -B1G --output=avail "$(dirname "$work")" 2>/dev/null | tail -n 1 | tr -d ' ' || df -B1G --output=avail "$HOME" | tail -n 1 | tr -d ' ')
(( avail >= 20 )) || { echo "空きが ${avail}GB(20GB を切っている)。流さない"; exit 2; }
[[ $(stat -f -c %T "$(dirname "$work")" 2>/dev/null || echo x) != tmpfs ]] || { echo "作業 dir が tmpfs($work)"; exit 1; }

rm -rf "$work"; mkdir -p "$work"
export DLEAM_TEST_STREAMS_WORK=$work/pg
trap 'for d in "$work"/pg/*/data; do [[ -f $d/postmaster.pid ]] && LD_LIBRARY_PATH=$DLEAM_TEST_STREAMS_ROOT/usr/lib/x86_64-linux-gnu "$DLEAM_TEST_STREAMS_ROOT/usr/lib/postgresql/18/bin/pg_ctl" -D "$d" -m immediate -w stop >/dev/null 2>&1 || true; done; rm -rf "$work"' EXIT

cd "$front"
gleam build >/dev/null
pa=()
if [[ $mode == old ]]; then
  mkdir -p "$work/old"
  git -C "$front" show "$base:front/src/dleam_guard.erl" > "$work/old/dleam_guard.erl"
  erlc -I "$front/src" -o "$work/old" "$work/old/dleam_guard.erl"
  pa=("$work/old")
  echo "old:$base の dleam_guard($(git -C "$front" rev-parse --short "$base"))を先に置く"
fi
# -pa は並べた dir を逆順で code path の頭に足す(OTP 28)。old の dir は eval の code:add_patha で確実に先頭へ置く
systemd-run --user --scope -q -p MemoryMax=4G -p MemorySwapMax=0 \
  env GUARD_STREAMS_OLD="${pa[*]}" erl -noshell -pa build/dev/erlang/*/ebin \
  -eval 'case os:getenv("GUARD_STREAMS_OLD") of "" -> ok; false -> ok; D -> true = code:add_patha(D) end,
         io:format("dleam_guard: ~s~n", [code:which(dleam_guard)]),
         R = eunit:test(dleam_guard_streams_test, [verbose]), halt(case R of ok -> 0; _ -> 1 end).'
