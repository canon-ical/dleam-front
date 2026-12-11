#!/usr/bin/env bash
# 便 C3(契約 2026-12-01_09)の「壊した build で落ちること」:LISTEN の聞き役と配りの試し(test/compat/ws_listen.mjs)の
# ○ の試し 1・5・6・7(と 2 の下塗り、3 の割り込まない配り)。
#
#   listen-c3-mutants.sh [名の正規表現]     前提:cluster.sh up 済み(run.sh の cluster-up の後。台 a・b と前段が立っている)
#
# 形は conn-c1-mutants.sh と同じ:壊しを 1 つずつ入れた src で shipment を作り、前段 a を起こし直し、その壊しが当たる試しだけを
# ws_listen.mjs で流す。落ちなければ MISSED で、最後に非 0。元の字が src にちょうど 1 回ある物だけを替える(NOMATCH で非 0)。
# 試しは母艦で流さない(役員 11-28)。binbox の台で流す。
set -uo pipefail
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
front=$(cd "$here/../.." && pwd)
. "$here/ports.sh"
export FRONT_A=${FRONT_A:-$DLEAM_FRONT_A} FRONT_B=${FRONT_B:-$DLEAM_FRONT_B}
export DLEAM_CI_DIR=${DLEAM_CI_DIR:-$front/.ci}
only=${1:-.}
out=${C3_OUT:-$front/.ci/listen-c3-mutants}; rm -rf "$out"; mkdir -p "$out"
backup=$(mktemp -d); cp -r "$front/src" "$backup/"
restore() { rm -rf "$front/src"; cp -r "$backup/src" "$front/src"; }
trap restore EXIT

# 名@@ファイル@@元@@替え@@試しの番号(ws_listen.mjs の引数)
mutants=(
  # 1:channel で絞らない(聞き役がテナントの全部の聞き手へ配る)
  'no-filter@@dleam_listen.erl@@    Targets = maps:keys(maps:get(Chan, By, #{})),@@    Targets = maps:keys(Subs),@@^1$'
  # 2:下塗りをしない(別の取引の尾が集まりを空と読み、聞いている session が聞かなくなる)
  'no-base-coat@@dleam_listen.erl@@ || C <- chans(St)]).@@ || C <- chans(St), false]).@@^2$'
  # 5:読まない客を切らない(前段の WebSocket の送りが伸び続ける)
  'no-cut@@dleam_listen.erl@@cut_or_mark(#{rt := undefined} = St) -> {finish, cut(St)};@@cut_or_mark(#{rt := undefined} = St) -> {loop, St};@@^5$'
  # 6:聞き役を失っても session を閉じない(黙って通知を落とす)
  'silent-lost@@dleam_listen.erl@@session_msg(lost, St) ->@@session_msg(lost, St) -> {loop, St};
session_msg(lost_ignored, St) ->@@^6$'
  # 3:往復の間・取引の中でも通知を client へ送る(便 CX、柏木 C3 ゲート 2 の P0-1 の直しの確かめ)
  'interrupt@@dleam_listen.erl@@deliverable(#{phase := ready, rt := undefined, tx := $I}) -> true;@@deliverable(#{phase := ready}) -> true;@@^3$'
  # 7:生死の確かめの締め切りを見ない(答えない聞き役を残し、黙って通知を落とす。便 CX、P1-1)
  'no-ping@@dleam_listen.erl@@ping := {Ref, Want}, zs := Zs} = St) when Zs < Want ->@@ping := {Ref, Want}, zs := Zs} = St) when Zs < Want, false ->@@^7$'
)

build() { # $1 = 名。試験の build を $out/ship-$1 に作り、そのパスを出す
  local ship=$out/ship-$1
  ( cd "$front" && gleam export erlang-shipment > "$out/$1.build.txt" 2>&1 ) || return 1
  rm -rf "$ship" && cp -r "$front/build/erlang-shipment" "$ship" \
    && erlc -o "$ship/dleam_front/ebin" "$front/testbuild/dleam_ws_unpatched.erl" && echo "$ship"
}

run() { # $1 = 名、$2 = 試しの番号の正規表現
  local ship; ship=$(build "$1") || { echo "BUILD_FAIL"; return 0; }
  DLEAM_CI_SHIPMENT=$ship node "$front/test/compat/ws_listen.mjs" "$2" > "$out/$1.txt" 2>&1
  echo "rc=$? $(grep -cE '^ok ' "$out/$1.txt") ok, $(grep -cE '^FAIL ' "$out/$1.txt") FAIL"
}

all_tests=$(for m in "${mutants[@]}"; do echo "${m##*@@}"; done | sed 's/[$^]//g' | sort -un | paste -sd'|')
echo "base: $(run base "^($all_tests)$")"
grep -q '^all passed' "$out/base.txt" || { echo "STOP: 壊さない build で ws_listen.mjs の ○ の試しが通らない($out/base.txt)"; exit 3; }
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
