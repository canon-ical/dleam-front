#!/usr/bin/env bash
# 便 C6(契約 2026-12-01_09)の「壊した build で落ちること」:計量の書き手の試し(test/compat/meter_c6.mjs)の ○ の試し 1・3・4。
#
#   meter-c6-mutants.sh [名の正規表現]     前提:cluster.sh up 済み(run.sh の cluster-up の後。台 a・b と前段が立っている)
#
# 形は listen-c3-mutants.sh と同じ:壊しを 1 つずつ入れた src で shipment を作り、その壊しが当たる試しだけを meter_c6.mjs で流す
# (meter_c6.mjs が前段 a を起こし直す)。落ちなければ MISSED で、最後に非 0。元の字が src にちょうど 1 回ある物だけを替える。
# 試しは母艦で流さない(役員 11-28)。binbox の台で流す。
set -uo pipefail
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
front=$(cd "$here/../.." && pwd)
. "$here/ports.sh"
export FRONT_A=${FRONT_A:-$DLEAM_FRONT_A} FRONT_B=${FRONT_B:-$DLEAM_FRONT_B}
export DLEAM_CI_DIR=${DLEAM_CI_DIR:-$front/.ci}
only=${1:-.}
out=${C6_OUT:-$front/.ci/meter-c6-mutants}; rm -rf "$out"; mkdir -p "$out"
backup=$(mktemp -d); cp -r "$front/src" "$backup/"
restore() { rm -rf "$front/src"; cp -r "$backup/src" "$front/src"; }
trap restore EXIT

# 名@@ファイル@@元@@替え@@試しの番号(meter_c6.mjs の引数)
mutants=(
  # 1:締め切りで cancel せずに kill(前の形。核の backend は INSERT を続け、次の書きが新しい接続で積もる)
  'kill-no-cancel@@dleam_meter.erl@@  when is_pid(Conn) ->@@  when is_pid(Conn), false ->@@^1$'
  # 3:溜め直した分を割らない(1 回の INSERT に全部)
  'no-split@@dleam_meter.erl@@{Take, Rest} = take_oldest(maps:get(reqs, St), flush_rows(St)),@@{Take, Rest} = take_oldest(maps:get(reqs, St), 100000000),@@^3$'
  # 4:内の接続の数えを書かない
  'no-internal@@dleam_meter.erl@@n(maps:get(internal, Row, undefined)),@@n(undefined),@@^4$'
)

build() { # $1 = 名。試験の build を $out/ship-$1 に作り、そのパスを出す
  local ship=$out/ship-$1
  ( cd "$front" && gleam export erlang-shipment > "$out/$1.build.txt" 2>&1 ) || return 1
  rm -rf "$ship" && cp -r "$front/build/erlang-shipment" "$ship" \
    && erlc -o "$ship/dleam_front/ebin" "$front/testbuild/dleam_ws_unpatched.erl" && echo "$ship"
}

run() { # $1 = 名、$2 = 試しの番号の正規表現
  local ship; ship=$(build "$1") || { echo "BUILD_FAIL"; return 0; }
  DLEAM_CI_SHIPMENT=$ship node "$front/test/compat/meter_c6.mjs" "$2" > "$out/$1.txt" 2>&1
  echo "rc=$? $(grep -cE '^ok ' "$out/$1.txt") ok, $(grep -cE '^FAIL ' "$out/$1.txt") FAIL"
}

all_tests=$(for m in "${mutants[@]}"; do echo "${m##*@@}"; done | sed 's/[$^]//g' | sort -un | paste -sd'|')
echo "base: $(run base "^($all_tests)$")"
grep -q '^all passed' "$out/base.txt" || { echo "STOP: 壊さない build で meter_c6.mjs の ○ の試しが通らない($out/base.txt)"; exit 3; }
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
"$here/cluster.sh" front b stop >/dev/null 2>&1; "$here/cluster.sh" front b start
exit $bad
