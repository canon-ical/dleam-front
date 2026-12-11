#!/usr/bin/env bash
# 便 Q19f の「直しを抜いた build で落ちること」:眠った DB の池を畳む・forget_role の回数を池の外に持つ(test/dleam_pool_asleep_test.erl)。
#
#   pool-asleep-mutants.sh [名の正規表現]
#
# 直しを 1 つずつ抜いた src で gleam build し、dleam_pool_asleep_test の eunit が落ちることを見る。落ちなければ MISSED で、最後に非 0。
# 元の字が src にちょうど 1 回ある物だけを替える(当たらなければ NOMATCH で非 0)。src は終わりに元へ戻す(trap)。Postgres は要らない
set -uo pipefail
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
front=$(cd "$here/../.." && pwd)
only=${1:-.}
out=${TX_OUT:-$front/.ci/pool-asleep-mutants}; rm -rf "$out"; mkdir -p "$out"
backup=$(mktemp -d); cp "$front"/src/*.erl "$backup/"
restore() { cp "$backup"/*.erl "$front/src/"; }
trap restore EXIT
# 名@@ファイル@@元@@替え
mutants=(
  # 眠った池を畳まない(前の形:認証の通った池は残り続ける)
  'asleep-never-retired@@dleam_pool.erl@@       Now - Used >= IdleMs ->@@       false andalso Now - Used >= IdleMs ->'
  # 最後の借りの時刻を見ない(空になった瞬間に畳む。起きている DB の池を回し続ける)
  'asleep-ignores-last-use@@dleam_pool.erl@@       Now - Used >= IdleMs ->@@       Now >= Used - IdleMs ->'
  # 借りの頼みで時刻を進めない
  'asleep-use-not-noted@@dleam_pool.erl@@             none -> St0#{used := now_ms()};@@             none -> St0;'
  # forget_role の回数を池の外で進めない(池を畳むと回す前の Epoch が通る)
  'epoch-not-counted@@dleam_pool.erl@@    _ = (catch ets:update_counter(?EPOCHS, {Database, Role}, 1, {{Database, Role}, 0})),@@    _ = Database,'
)
fail=0
for m in "${mutants[@]}"; do
  IFS=$'\x01' read -r name file from to <<<"${m//@@/$'\x01'}"
  [[ $name =~ $only ]] || continue
  restore
  n=$(grep -cF -- "$from" "$front/src/$file")
  if [ "$n" != 1 ]; then echo "NOMATCH $name ($n)"; fail=1; continue; fi
  python3 -I - "$front/src/$file" "$from" "$to" <<'PY'
import sys
p, a, b = sys.argv[1:4]
s = open(p).read(); open(p, 'w').write(s.replace(a, b, 1))
PY
  if ! (cd "$front" && gleam build) > "$out/$name.build.txt" 2>&1; then echo "BUILD_FAIL $name"; fail=1; continue; fi
  (cd "$front" && timeout 300 erl -noshell -pa build/dev/erlang/*/ebin \
     -eval 'R = eunit:test(dleam_pool_asleep_test, [verbose]), halt(case R of ok -> 0; _ -> 1 end).') > "$out/$name.txt" 2>&1
  rc=$?
  # 試しの名の行と *failed* の行の間に log が挟まるので、最後に見た試しの名を覚えて拾う
  failed=$(awk 'match($0, /dleam_pool_asleep_test: [a-z_0-9]+_test/) { t = substr($0, RSTART + 24, RLENGTH - 24) } /\*(failed|timed out)\*/ { print t }' "$out/$name.txt" | sort -u | tr '\n' ' ')
  if [ "$rc" != 0 ]; then echo "KILLED $name rc=$rc failed: $failed"; else echo "MISSED $name"; fail=1; fi
done
restore
(cd "$front" && gleam build) > "$out/restore.build.txt" 2>&1
exit $fail
