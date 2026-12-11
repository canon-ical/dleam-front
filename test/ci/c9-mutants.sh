#!/usr/bin/env bash
# 便 C9(契約 2026-12-01_09、設計 D2 6 節「C9」)の「壊した build で落ちること」:認証の道の問いを減らす・核が閉じるのを見てから
# N の 1 本を返す試し(test/compat/ws_c9.mjs)の ○ の試し 1・2・3・4・5 と、6 の壊し。形は c5-mutants.sh と同じ。
#
#   c9-mutants.sh [名の正規表現]     前提:cluster.sh up 済み(run.sh の cluster-up の後。台 a・b と前段が立っている)
#
# 壊しを 1 つずつ入れた src で gleam export erlang-shipment し、試験の build(patch の確かめを外す module を足す。run.sh の
# ws-test-build と同じ)を作って DLEAM_CI_SHIPMENT で前段 a を起こし直し、その壊しが当たる試しだけを ws_c9.mjs で流す。
# 落ちなければ MISSED で、最後に非 0。元の字が src にちょうど 1 回ある物だけを替える(当たらなければ NOMATCH で非 0)。
# src は終わりに元へ戻す(trap)。まず壊さない build で同じ試しが通ることを見る(base)。
# 試しは母艦で流さない(役員 11-28)。binbox の台で流す。
set -uo pipefail
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
front=$(cd "$here/../.." && pwd)
. "$here/ports.sh"
export FRONT_A=${FRONT_A:-$DLEAM_FRONT_A} FRONT_B=${FRONT_B:-$DLEAM_FRONT_B}
export DLEAM_CI_DIR=${DLEAM_CI_DIR:-$front/.ci}
only=${1:-.}
out=${C9_OUT:-$front/.ci/c9-mutants}; rm -rf "$out"; mkdir -p "$out"
backup=$(mktemp -d); cp -r "$front/src" "$backup/"
restore() { rm -rf "$front/src"; cp -r "$backup/src" "$front/src"; }
trap restore EXIT

# 名@@ファイル@@元@@替え@@試しの番号(ws_c9.mjs の引数)
mutants=(
  # 1:C1 の道の認証で stats_baseline を流す(C9 の前の形)
  'auth-baseline@@dleam_ws.erl@@                              false -> St#{stats_prev := undefined}@@                              false -> St#{stats_prev := stats_baseline(Sock, maps:get(engine, St))}@@^1$'
  # 1:認証の backend を池へ入れる前に DISCARD ALL を流す(C9 の前の形)
  'auth-discard@@dleam_ws.erl@@                [] -> {ok, #{}};@@                [] -> sync_simple(Sock, <<"DISCARD ALL">>);@@^1$'
  # 2:借りる時の頭で統計を書き切らせない(force flush を外す。認証の問いの統計が最初の取引に乗る。便 P5r から印の来ない核の頭の形)
  'head-no-flush@@dleam_ws.erl@@                     false -> [<<Coat/binary, (dleam_pg_text:warm_stats_query(Engine))/binary>>]@@                     false -> [<<Coat/binary, (dleam_pg_text:wal_stats_query(Engine))/binary>>]@@^2$'
  # 3:startup の項目を SET した認証の backend を戻さずに池へ入れる
  'no-reset@@dleam_ws.erl@@                _ -> sync_simple(Sock, <<"SET SESSION AUTHORIZATION DEFAULT; RESET ROLE; RESET ALL">>)@@                _ -> {ok, #{}}@@^3$'
  # 3:RESET ALL だけで戻す(C9 の形。role は GUC_NO_RESET_ALL で戻らず、別の session が options の role のまま借りる。便 C9r2)
  'reset-all-only@@dleam_ws.erl@@                _ -> sync_simple(Sock, <<"SET SESSION AUTHORIZATION DEFAULT; RESET ROLE; RESET ALL">>)@@                _ -> sync_simple(Sock, <<"RESET ALL">>)@@^3$'
  # 4:借りた接続の閉じで待たない(今までの形:socket は接続のプロセスへ渡らず、閉じた時に N の 1 本がすぐ返る)
  'close-at-once@@dleam_rawconn.erl@@handle({retire, Sock, Info, Cancel}, _St) ->@@handle({retire, Sock, Info, Cancel}, _St) when Cancel =:= never ->@@^4$'
  # 5:閉じの待ちに上限が無い(drain_ms の 1000 倍)
  'drain-unbounded@@dleam_rawconn.erl@@    R = drain_wait(Sock, erlang:monotonic_time(millisecond) + Ms),@@    R = drain_wait(Sock, erlang:monotonic_time(millisecond) + Ms * 1000),@@^5$'
  # 5:閉じで待たない(drain_ms = 0。遊ぶ接続の閉じでも核が閉じる前に N の 1 本が返る)
  'drain-zero@@dleam_rawconn.erl@@    persistent_term:get(dleam_drain_ms, 10000).@@    0 * persistent_term:get(dleam_drain_ms, 10000).@@^5$'
  # 6:認証の締め切りで捨てた backend を待たずに閉じる(C9 の前の形)
  'auth-close-at-once@@dleam_ws.erl@@        After -> dleam_rawconn:drain(After)@@        After -> gen_tcp:close(After)@@^6$'
)

build() { # $1 = 名。試験の build を $out/ship-$1 に作り、そのパスを出す
  local ship=$out/ship-$1
  ( cd "$front" && gleam export erlang-shipment > "$out/$1.build.txt" 2>&1 ) || return 1
  rm -rf "$ship" && cp -r "$front/build/erlang-shipment" "$ship" \
    && erlc -o "$ship/dleam_front/ebin" "$front/testbuild/dleam_ws_unpatched.erl" && echo "$ship"
}

run() { # $1 = 名、$2 = 試しの番号の正規表現
  local ship; ship=$(build "$1") || { echo "BUILD_FAIL"; return 0; }
  DLEAM_CI_SHIPMENT=$ship node "$front/test/compat/ws_c9.mjs" "$2" > "$out/$1.txt" 2>&1
  echo "rc=$? $(grep -cE '^ok ' "$out/$1.txt") ok, $(grep -cE '^FAIL ' "$out/$1.txt") FAIL"
}

all_tests=$(for m in "${mutants[@]}"; do echo "${m##*@@}"; done | sed 's/[$^()]//g' | tr '|' '\n' | sort -u | paste -sd'|')
echo "base: $(run base "^($all_tests)$")"
grep -q '^all passed' "$out/base.txt" || { echo "STOP: 壊さない build で ws_c9.mjs の ○ の試しが通らない($out/base.txt)"; exit 3; }
bad=0
for m in "${mutants[@]}"; do
  # 元・替えは複数行を含みうる(@@ で切る)
  readarray -d '' f < <(M=$m python3 -c 'import os,sys; sys.stdout.write("\0".join(os.environ["M"].split("@@")) + "\0")')
  name=${f[0]} file=${f[1]} from=${f[2]} to=${f[3]} tests=${f[4]}
  [[ $name =~ $only ]] || continue
  restore
  n=$(FROM=$from python3 -c 'import os,sys; print(open(sys.argv[1]).read().count(os.environ["FROM"]))' "$front/src/$file")
  if [ "$n" != 1 ]; then echo "NOMATCH $name ($n)"; bad=1; continue; fi
  FROM=$from TO=$to python3 -c 'import os,sys; p=sys.argv[1]; s=open(p).read(); open(p,"w").write(s.replace(os.environ["FROM"], os.environ["TO"]))' "$front/src/$file"
  r=$(run "mut-$name" "$tests")
  case $r in
    rc=0*) echo "MISSED $name :: $r"; bad=1;;
    *) echo "KILLED $name :: $r";;
  esac
done
restore
( cd "$front" && gleam export erlang-shipment > "$out/restore.build.txt" 2>&1 )
"$here/cluster.sh" front a stop; "$here/cluster.sh" front a start
exit $bad
