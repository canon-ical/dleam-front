#!/usr/bin/env bash
# 便 C1(契約 2026-12-01_09)の「壊した build で落ちること」:取引の間だけ核の接続を借りる形の試し(test/compat/ws_conn.mjs)の
# ○ の試し 1・2・3・4・5・8・10・12・15・16(12・15・16 は便 C1r3)。
#
#   conn-c1-mutants.sh [名の正規表現]     前提:cluster.sh up 済み(run.sh の cluster-up の後。台 a・b と前段が立っている)
#
# 壊しを 1 つずつ入れた src で gleam export erlang-shipment し、試験の build(patch の確かめを外す module を足す。run.sh の
# ws-test-build と同じ)を作って DLEAM_CI_SHIPMENT で前段 a を起こし直し、その壊しが当たる試しだけを ws_conn.mjs で流す。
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
out=${C1_OUT:-$front/.ci/conn-c1-mutants}; rm -rf "$out"; mkdir -p "$out"
backup=$(mktemp -d); cp -r "$front/src" "$backup/"
restore() { rm -rf "$front/src"; cp -r "$backup/src" "$front/src"; }
trap restore EXIT

# 名@@ファイル@@元@@替え@@試しの番号(ws_conn.mjs の引数)
mutants=(
  # 1:session が借りたまま返さない(DLEAM_BREAK_HOLD_BACKEND。遊ぶ session が核の接続を持ち続ける)
  'hold-backend@@dleam_ws.erl@@              true -> release_lease(St3, keep);@@              true -> St3;@@^1$'
  # 2:取引の中(T)でも往復の終わりで返す(CommandComplete・ReadyForQuery T で返す形)
  'release-in-tx@@dleam_ws.erl@@    St4 = case Status =:= $I andalso not next_message_ready(maps:get(cbuf, St3)) of@@    St4 = case not next_message_ready(maps:get(cbuf, St3)) of@@^2$'
  # 3:頭の作り直しを飛ばす(A が落ちる)
  'no-replay@@dleam_ws.erl@@    Gucs = merge_gucs(maps:get(settings, St), maps:get(gucs, St)),@@    Gucs = [],@@^3$'
  # 3:返す時の後始末を飛ばす(B が A の値を見る。A が状態を変えたので、便 P5r の持ち物なしの返しの DISCARD ALL)
  'no-discard@@dleam_ws.erl@@                          case gen_tcp:send(Sock, [$Q, <<16:32>>, <<"DISCARD ALL">>, 0]) of@@                          case gen_tcp:send(Sock, [$Q, <<16:32>>, <<"SELECT 1234">>, 0]) of@@^3$'
  # 4:差し込んだ Parse の ParseComplete を client へ通す(client の数えが狂う)
  'pass-injected-parse@@dleam_ws.erl@@    backend_step(St#{pq := Q});@@    pass(Whole, St#{pq := Q});@@^4$'
  # 5:尾の 2 列目(session の advisory lock)を見ない
  'ignore-advisory@@dleam_ws.erl@@                Adv =/= <<"0">> ->@@                Adv =:= adv_ignored ->@@^5$'
  # 8:台全体の上限を 11 に戻す
  'node-11@@dleam/config.gleam@@    "ws_node_sessions",
    node_sessions_from_mem(front_mem_line, session_bytes),@@    "ws_node_sessions",
    11,@@^8$'
  # 10:台の予算を数えない
  'no-budget@@dleam_pool.erl@@    case atomics:add_get(Count, 1, 1) =< budget() of@@    case atomics:add_get(Count, 1, 1) > -1 of@@^10$'
  # 10:予算に満ちた時、一番長く遊んでいる接続を閉じない(待ち切れで 53000)
  'no-lru@@dleam_pool.erl@@    case lists:keysort(2, ets:tab2list(?IDLE)) of
        [] -> {full, St};@@    case [] of
        [] -> {full, St};@@^10$'
  # 12:核の session を書き手の role のまま pg_stat_activity から数える(C1r2 の形。書き手自身の backend しか数えない)
  # (便 CY:C6 が core_sessions を COALESCE(meter.core_seat(), meter.core_client_backends()) にしたので、その字に合わせた)
  "core-count-own@@dleam_meter.erl@@<<\"COALESCE(meter.core_seat(), meter.core_client_backends())\">>,@@<<\"COALESCE(meter.core_seat(), (SELECT count(*)::int FROM pg_catalog.pg_stat_activity WHERE backend_type = 'client backend'))\">>,@@^12\$"
  # 15:尾の問いが答えない時に warning を出して続ける(fail-open。C1r2 の形)
  'tail-warn@@dleam_ws.erl@@state_verdict(Other, _St) ->@@state_verdict(Other, St) -> logger:warning("dleam: ws: the session state query returned no row (~p)", [Other]), {ok, St};
state_verdict(Other, _St) ->@@^15$'
  # 15:尾の問いの締め切りを替えない(客の statement_timeout で切られる)
  "tail-no-deadline@@dleam_ws.erl@@pg_catalog.set_config('statement_timeout', '\",@@pg_catalog.set_config('dleam.c1r3', '\",@@^15\$"
  # 16:核の接続を借りている間の取引の行を取引の終わりで書かない
  'row-at-return@@dleam_ws.erl@@    dleam_meter:record(Row),
    St0 = case maps:get(lease, St, undefined) of@@    _ = maps:get(lease, St, undefined) =:= undefined andalso dleam_meter:record(Row),
    St0 = case maps:get(lease, St, undefined) of@@^16$'
)

build() { # $1 = 名。試験の build を $out/ship-$1 に作り、そのパスを出す
  local ship=$out/ship-$1
  ( cd "$front" && gleam export erlang-shipment > "$out/$1.build.txt" 2>&1 ) || return 1
  rm -rf "$ship" && cp -r "$front/build/erlang-shipment" "$ship" \
    && erlc -o "$ship/dleam_front/ebin" "$front/testbuild/dleam_ws_unpatched.erl" && echo "$ship"
}

run() { # $1 = 名、$2 = 試しの番号の正規表現
  local ship; ship=$(build "$1") || { echo "BUILD_FAIL"; return 0; }
  DLEAM_CI_SHIPMENT=$ship node "$front/test/compat/ws_conn.mjs" "$2" > "$out/$1.txt" 2>&1
  echo "rc=$? $(grep -cE '^ok ' "$out/$1.txt") ok, $(grep -cE '^FAIL ' "$out/$1.txt") FAIL"
}

all_tests=$(for m in "${mutants[@]}"; do echo "${m##*@@}"; done | sed 's/[$^]//g' | sort -un | paste -sd'|')
echo "base: $(run base "^($all_tests)$")"
grep -q '^all passed' "$out/base.txt" || { echo "STOP: 壊さない build で ws_conn.mjs の ○ の試しが通らない($out/base.txt)"; exit 3; }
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
