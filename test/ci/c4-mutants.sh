#!/usr/bin/env bash
# 便 C4(契約 2026-12-01_09)の「壊した build で落ちること」:前段の核の接続を 1 つの予算に数える試し(test/compat/ws_c4.mjs)の
# ○ の試し 1〜7 と 9〜11(8 は ○ でない。設計 D1 4.1 の 6 は入れていない ── results の「矛盾」。9〜11 は便 C4r2)。形は conn-c1-mutants.sh と同じ。
#
#   c4-mutants.sh [名の正規表現]     前提:cluster.sh up 済み(run.sh の cluster-up の後。台 a・b と前段が立っている)
#
# 壊しを 1 つずつ入れた src で gleam export erlang-shipment し、試験の build(patch の確かめを外す module を足す。run.sh の
# ws-test-build と同じ)を作って DLEAM_CI_SHIPMENT で前段 a を起こし直し、その壊しが当たる試しだけを ws_c4.mjs で流す。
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
out=${C4_OUT:-$front/.ci/c4-mutants}; rm -rf "$out"; mkdir -p "$out"
backup=$(mktemp -d); cp -r "$front/src" "$backup/"
restore() { rm -rf "$front/src"; cp -r "$backup/src" "$front/src"; }
trap restore EXIT

# 名@@ファイル@@元@@替え@@試しの番号(ws_c4.mjs の引数)
mutants=(
  # 1・2・3:池を畳む時に born(開いた接続が全部終わったか)を見ない(閉じた直後に畳み、'EXIT' を受け損ねる。設計 D1 2.2 の根 A)
  'retire-born@@dleam_pool.erl@@  when map_size(Busy) =:= 0, map_size(V) =:= 0, map_size(Born) =:= 0 ->@@  when map_size(Busy) =:= 0, map_size(V) =:= 0, Born =/= x ->@@^(1|2|3)$'
  # 4:核の dleam.front_conn_budget を無視する(いつも limits.core_conns)
  'ignore-guc@@dleam_probe.erl@@    dleam_pool:set_budget(case N of I when is_integer(I), I > 0 -> I; _ -> undefined end);@@    _ = N, dleam_pool:set_budget(undefined);@@^4$'
  # 5:認証の backend を予算の外に
  'auth-outside@@dleam_ws.erl@@    case Repl orelse dleam_pool:auth_take(maps:get(auth_ms, Conf)) of@@    case Repl orelse ok of@@^5$'
  # 6:認証の前の枠に満ちたら即断る(待たない)
  'preauth-no-wait@@dleam_ws.erl@@        {wait, Ref} ->
            receive
                {dleam_ws_slot, Ref, R} -> R;
                {dleam_ws_switched, stop} = Stop -> self() ! Stop, ok
            end@@        {wait, _Ref} -> full@@^6$'
  # 7:他の池の追い出しの終わりを池が待つ(receive … after 200 に戻す)
  'pool-waits-evict@@dleam_pool.erl@@            gen_server:cast(Pool, {evict, Conn}),
            {full, St#{evicting => {Mon, Conn, now_ms()}}}@@            gen_server:cast(Pool, {evict, Conn}),
            receive {'"'"'DOWN'"'"', Mon, process, Conn, _} -> ok after 200 -> erlang:demonitor(Mon, [flush]) end,
            {full, St}@@^7$'
  # 9(便 C4r2):認証の 1 本の待ちを poll に戻す(列に並ばず、10 ms ごとに registry へ取りに行く)
  'auth-poll@@dleam_pool.erl@@    gen_server:call(?REGISTRY, {auth_take, self(), WaitMs}, infinity).@@    D = now_ms() + WaitMs,
    P = fun P() -> case gen_server:call(?REGISTRY, {auth_take, self(), 0}, infinity) of
                       ok -> ok;
                       full -> case now_ms() < D of true -> receive after 10 -> ok end, P(); false -> full end
                   end end,
    P().@@^9$'
  # 10(便 C4r2):grant_new・slot の道の「閉じ終えるまで次を閉じさせない」守りを外す
  'room-guard@@dleam_pool.erl@@close_for_room(#{idle := Idle, closing := Closing} = St) when Idle =/= [], map_size(Closing) =:= 0 ->@@close_for_room(#{idle := Idle, closing := Closing} = St) when Idle =/= [], Closing =/= x ->@@^10$'
  # 11(便 C4r2):池のプロセスが落ちた時に、その池の数を数えから引かない
  'dead-pool-count@@dleam_pool.erl@@            count(-N),@@            _ = N,@@^11$'
)

build() { # $1 = 名。試験の build を $out/ship-$1 に作り、そのパスを出す
  local ship=$out/ship-$1
  ( cd "$front" && gleam export erlang-shipment > "$out/$1.build.txt" 2>&1 ) || return 1
  rm -rf "$ship" && cp -r "$front/build/erlang-shipment" "$ship" \
    && erlc -o "$ship/dleam_front/ebin" "$front/testbuild/dleam_ws_unpatched.erl" && echo "$ship"
}

run() { # $1 = 名、$2 = 試しの番号の正規表現
  local ship; ship=$(build "$1") || { echo "BUILD_FAIL"; return 0; }
  DLEAM_CI_SHIPMENT=$ship node "$front/test/compat/ws_c4.mjs" "$2" > "$out/$1.txt" 2>&1
  echo "rc=$? $(grep -cE '^ok ' "$out/$1.txt") ok, $(grep -cE '^FAIL ' "$out/$1.txt") FAIL"
}

all_tests=$(for m in "${mutants[@]}"; do echo "${m##*@@}"; done | sed 's/[$^()]//g' | tr '|' '\n' | sort -un | paste -sd'|')
echo "base: $(run base "^($all_tests)$")"
grep -q '^all passed' "$out/base.txt" || { echo "STOP: 壊さない build で ws_c4.mjs の ○ の試しが通らない($out/base.txt)"; exit 3; }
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
