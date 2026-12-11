#!/usr/bin/env bash
# 核の台の CPU の読み(便 C10f、front/test/dleam_engine_test.erl)の壊し方の試し。Postgres は要らない。
#
#   front/test/ci/engine-mutants.sh
#
# まず今の木で dleam_engine_test が全部通ることを見て、次に前段の module を 1 つずつ壊した写し(erlc、一時の dir)を code path の
# 先に置いて同じ試しを流し、**落ちる**ことを見る。壊し方:
#   select-by-column  素の台でも統計の問いに dleam.backend_cpu_ns の列を足す(engine を見ずに列で選ぶ形)
#   core-reads-proc-pg_text   核の台でも上限で止めるとき /proc を読む(dleam_pg_text:note_cpu)
#   core-reads-proc-guard     核の台でも WAL の配りが /proc を読む(dleam_guard:watch・unwatch)
#   core-reads-proc-meter     核の台でも kill した要求の CPU を /proc で近似する(dleam_meter:build)
#   core-reads-proc-meter-early  run/9 の印(S_CPU_SRC = 3)だけで核を見分け、印の前に終わった要求で /proc を読む(dleam_meter:build。
#                             柏木 C10f ゲート 2)
#   core-reads-proc-ws        核の台でも対話の口が取引の CPU を /proc から読む(dleam_ws:tx_cpu)
#   route-ignores-engine      経路表のクラスタの行の engine を見ない(dleam_route:apply_engine)
#   route-row-without-engine-is-pg  行に engine が無ければ設定のまま、でなく pg に倒す(dleam_route:apply_engine。柏木 C10f ゲート 2 P1-2)
#   core-keeps-warm-origin    核の台でも終わりの統計を次の要求の起点に覚える = 起点を読み直さない(dleam_exec:remember_base。
#                             柏木 C10f ゲート 2 P1-1。要求の間の ROLLBACK・DISCARD ALL の CPU が次の要求に付く)
# 落ちなかった壊し方があれば exit 1。
set -euo pipefail
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
front=$(cd "$here/../.." && pwd)
cd "$front"
gleam build >/dev/null 2>&1
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
ebins=(build/dev/erlang/*/ebin)
pas=(); for e in "${ebins[@]}"; do pas+=(-pa "$e"); done

run_tests() { # $1 = 先に置く dir(無ければ今の木)
  erl -noshell -pa "${ebins[@]}" -eval '
    case os:getenv("ENGINE_MUTANT_DIR") of "" -> ok; false -> ok; D -> true = code:add_patha(D) end,
    R = eunit:test(dleam_engine_test, []), halt(case R of ok -> 0; _ -> 1 end).' 2>&1
}

ENGINE_MUTANT_DIR= run_tests > "$work/base.txt" || { echo "FAIL 今の木で dleam_engine_test が落ちる"; tail -n 20 "$work/base.txt"; exit 1; }
echo "ok   今の木:$(tail -n 1 "$work/base.txt")"

fail=0
mutant() { # name module sed-expr
  local name=$1 mod=$2 expr=$3 d="$work/$1"
  mkdir -p "$d"
  sed -e "$expr" "src/$mod.erl" > "$d/$mod.erl"
  if cmp -s "src/$mod.erl" "$d/$mod.erl"; then echo "FAIL $name ── 壊し方が当たらない(sed が何も替えなかった)"; fail=1; return; fi
  erlc -I src -I build/packages "${pas[@]}" -o "$d" "$d/$mod.erl" >"$d/erlc.txt" 2>&1 || { echo "FAIL $name ── 壊した写しが build できない"; cat "$d/erlc.txt"; fail=1; return; }
  rm -f "$d/$mod.erl"
  if ENGINE_MUTANT_DIR=$d run_tests > "$d/out.txt"; then
    echo "FAIL $name ── 壊したのに試しが通った"; fail=1
  else
    echo "ok   $name ── 落ちた:$(grep -m1 -E 'Failed:|failed' "$d/out.txt" || true)"
  fi
}

mutant select-by-column dleam_pg_text 's/(dleam_engine:cpu_column(Engine))\/binary,/(dleam_engine:cpu_column(core))\/binary,/'
mutant core-reads-proc-pg_text dleam_pg_text 's/^note_cpu(#st{engine = core}) ->$/note_cpu(#st{engine = coreX}) ->/'
mutant core-reads-proc-guard dleam_guard 's/enabled() andalso dleam_engine:get() =\/= core/enabled()/'
mutant core-reads-proc-meter dleam_meter 's/0 when Pid > 0, Core -> {0, none};/0 when Pid > 0, Core =:= 99 -> {0, none};/'
mutant core-reads-proc-meter-early dleam_meter 's/ orelse dleam_engine:get() =:= core,$/,/'
mutant core-reads-proc-ws dleam_ws 's/^tx_cpu(#{engine := core}, Txm) ->$/tx_cpu(#{engine := coreX}, Txm) ->/'
mutant route-ignores-engine dleam_route 's/V -> dleam_engine:parse(V)$/V -> pg/'
mutant route-row-without-engine-is-pg dleam_route 's/null -> dleam_engine:conf();/null -> pg;/'
mutant core-keeps-warm-origin dleam_exec 's/^remember_base(core, Pid, _Outcome) -> dleam_guard:remember_wal(Pid, undefined);/remember_base(core, Pid, Outcome) -> dleam_guard:remember_wal(Pid, outcome_wal_after(Outcome));/'
exit $fail
