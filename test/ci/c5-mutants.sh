#!/usr/bin/env bash
# 便 C5(契約 2026-12-01_09)の「壊した build で落ちること」:判定の替わりで遊ぶ session を閉じない・借りる時に判定を見る・distrust を
# 絞る試し(test/compat/ws_c5.mjs)の ○ の試し 1〜4(5 は核の台の cx-core-box.sh の段 h。壊しは C5_MUT=nohold)。形は c4-mutants.sh と同じ。
#
#   c5-mutants.sh [名の正規表現]     前提:cluster.sh up 済み(run.sh の cluster-up の後。台 a・b と前段が立っている)
#
# 壊しを 1 つずつ入れた src で gleam export erlang-shipment し、試験の build(patch の確かめを外す module を足す。run.sh の
# ws-test-build と同じ)を作って DLEAM_CI_SHIPMENT で前段 a を起こし直し、その壊しが当たる試しだけを ws_c5.mjs で流す。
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
out=${C5_OUT:-$front/.ci/c5-mutants}; rm -rf "$out"; mkdir -p "$out"
backup=$(mktemp -d); cp -r "$front/src" "$backup/"
restore() { rm -rf "$front/src"; cp -r "$backup/src" "$front/src"; }
trap restore EXIT

# 名@@ファイル@@元@@替え@@試しの番号(ws_c5.mjs の引数)
mutants=(
  # 1:NoPrimary と Primary(Self) の行き来でも全部閉じる(C5 の前の形)
  'switch-closes-all@@dleam_probe.erl@@switch_kind(_, _, _) -> held.@@switch_kind(_, _, _) -> other.@@^1$'
  # 1・3b:借りる時に判定を見ない(NoPrimary の間の文がそのまま流れる)
  'no-lease-check@@dleam_ws.erl@@    case lease_gate(now_ms() + maps:get(session_wait_ms, Conf)) of@@    case begin _ = Conf, local end of@@^(1|3b)$'
  # 3b:借りる前に届いていた替わりの知らせ(待つ間に NoPrimary → Primary(Self))を読み捨てない(借りた後に受けて 08007)
  'keep-stale-switch@@dleam_ws.erl@@            case pending_switch(none) of@@            case none of@@^3b$'
  # 2:Primary(Other) でも遊ぶ session を閉じない(設計 6 節の失敗例)
  'other-spares-idle@@dleam_probe.erl@@switch_kind(_Previous, {primary, Other}, Self) when Other =/= Self -> other;@@switch_kind(_Previous, {primary, Other}, Self) when Other =/= Self -> held;@@^2$'
  # 3a:NoPrimary への替わりで、取引の中で借りている session も閉じない
  'held-spares-leased@@dleam_ws.erl@@handle({dleam_ws_switched, held}, #{phase := ready, lease := undefined} = St) ->@@handle({dleam_ws_switched, held}, #{phase := ready} = St) ->@@^3a$'
  # 3a:NoPrimary への替わりで往復の最中の session を 57P01 にする(08007 でない)
  'held-rt-57p01@@dleam_ws.erl@@handle({dleam_ws_switched, _}, #{phase := ready, rt := #{}} = St) ->@@handle({dleam_ws_switched, other}, #{phase := ready, rt := #{}} = St) ->@@^3a$'
  # 4:開けない理由が締め切りでも全部の池を捨てる(C5 の前の形)
  'timeout-flushes@@dleam_probe.erl@@crowded(timeout) -> true;@@crowded(timeout) -> false;@@^4$'
  # 1:借りる時の 57P03 を計量に残さない(C5 の形。便 CY、柏木 C5 ゲート 2 の P1-2)
  'unavailable-unrecorded@@dleam_ws.erl@@            record_refused(St, <<"unavailable">>, max(1, now_us() - T0), <<"57P03">>),@@            _ = T0,@@^1$'
)

build() { # $1 = 名。試験の build を $out/ship-$1 に作り、そのパスを出す
  local ship=$out/ship-$1
  ( cd "$front" && gleam export erlang-shipment > "$out/$1.build.txt" 2>&1 ) || return 1
  rm -rf "$ship" && cp -r "$front/build/erlang-shipment" "$ship" \
    && erlc -o "$ship/dleam_front/ebin" "$front/testbuild/dleam_ws_unpatched.erl" && echo "$ship"
}

run() { # $1 = 名、$2 = 試しの番号の正規表現
  local ship; ship=$(build "$1") || { echo "BUILD_FAIL"; return 0; }
  DLEAM_CI_SHIPMENT=$ship node "$front/test/compat/ws_c5.mjs" "$2" > "$out/$1.txt" 2>&1
  echo "rc=$? $(grep -cE '^ok ' "$out/$1.txt") ok, $(grep -cE '^FAIL ' "$out/$1.txt") FAIL"
}

all_tests=$(for m in "${mutants[@]}"; do echo "${m##*@@}"; done | sed 's/[$^()]//g' | tr '|' '\n' | sort -u | paste -sd'|')
echo "base: $(run base "^($all_tests)$")"
grep -q '^all passed' "$out/base.txt" || { echo "STOP: 壊さない build で ws_c5.mjs の ○ の試しが通らない($out/base.txt)"; exit 3; }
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
