#!/usr/bin/env bash
# 便 M3 の「直しを抜いた build で落ちること」:計量の書きが時間切れの間も行を捨てない試し(test/dleam_meter_spill_test.erl。偽の DB の eunit。台は要らない)。
#
#   meter-spill-mutants.sh [名の正規表現]
#
# 直しを 1 つずつ抜いた src で gleam build し、dleam_meter_spill_test の eunit が落ちることを見る。落ちなければ MISSED で、最後に非 0。
# 元の字が src にちょうど 1 回ある物だけを替える(当たらなければ NOMATCH で非 0)。src は終わりに元へ戻す(trap)。
# 試しは母艦で流さない(役員 11-28)。ただしこの台本は台(Postgres)も前段も起こさない偽の DB の試しで、数十秒。
set -uo pipefail
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
front=$(cd "$here/../.." && pwd)
only=${1:-.}
out=${SPILL_OUT:-$front/.ci/meter-spill-mutants}; rm -rf "$out"; mkdir -p "$out"
backup=$(mktemp -d); cp "$front"/src/*.erl "$backup/"
restore() { cp "$backup"/*.erl "$front/src/"; }
trap 'restore; ( cd "$front" && gleam build >/dev/null 2>&1 )' EXIT
. "$here/mutants-lib.sh"

# 名@@ファイル@@元@@替え
mutants=(
  # 退避の先を無くす(前の形:メモリの上限を越えた分は捨てて meter.gap に数える)
  'no-spill@@dleam_meter.erl@@when is_binary(Path), Path =/= <<>> -> <<Path/binary, ".spill">>;@@when false -> <<Path/binary, ".spill">>;'
  # 退避した行を読み戻さない
  'no-refill@@dleam_meter.erl@@when C > 0, N < Max div 2 ->@@when false ->'
  # 溜め直しで上限を越えた分を退避せず捨てる(退避は add_record の道だけ)
  'requeue-drops@@dleam_meter.erl@@{StSpilled, Failed} = spill_all(lists:reverse(Drop), St),@@{StSpilled, Failed} = {St, Drop},'
  # 回さなかった要求の INSERT から ON CONFLICT を外す(送り直しで二重に入りうる形。偽の DB が断る)
  'no-conflict@@dleam_meter.erl@@[direct_values(Self, R) || R <- Direct], <<" ON CONFLICT DO NOTHING">>),@@[direct_values(Self, R) || R <- Direct], <<>>),'
  # 前の起動の退避のファイルの末尾の書きかけを切らずに、その後ろへ書き足す(柏木 M3 ゲート 2 P2 の前の形)
  'spill-tail@@dleam_meter.erl@@{Count, End} = spill_count(Fd, 0, Size, 0),@@{Count, _} = spill_count(Fd, 0, Size, 0), End = Size,'
  # メモリの上限より大きい 1 行も退避する(読み戻しの先頭で止まり、後ろを塞ぐ。柏木 M3 ゲート 2 P2 の前の形)
  'oversized-spill@@dleam_meter.erl@@when 1 + length(Stmts) > Max ->@@when false ->'
  # 退避できずに捨てる 1 本ごとに log を出す(柏木 M3 ゲート 2 P1-1 の前の形。上限・disk full の間は毎分数千行)
  'spill-log-per-row@@dleam_meter.erl@@spill_fail(Key, #{spill_fail := {Key, N}} = St) ->@@spill_fail(Key, #{spill_fail := {Key, N}} = St) when false ->'
)

# 狙いの試し(その壊しが落とすはずの eunit の項の名の正規表現。`|` で並べる。mutants-lib.sh の頭と README の「壊しの表」)
declare -A target=(
  [no-spill]='spill_survives_write_timeouts_test_|spilled_rows_survive_a_restart_test_'
  [no-refill]='spill_survives_write_timeouts_test_|spilled_rows_survive_a_restart_test_'
  [requeue-drops]='spill_survives_write_timeouts_test_'
  [no-conflict]='spill_survives_write_timeouts_test_|resend_after_applied_write_does_not_double_test_|spilled_rows_survive_a_restart_test_'
  [spill-tail]='cut_short_tail_does_not_hide_later_rows_test_'
  [oversized-spill]='oversized_row_does_not_block_the_spill_test_'
  [spill-log-per-row]='spill_full_logs_once_per_state_test_'
)

eunit() { # $1 = log
  ( cd "$front" && gleam build > "$out/$1.build.txt" 2>&1 ) || { echo "BUILD_FAIL"; return 0; }
  ( cd "$front" && erl -noshell -pa build/dev/erlang/*/ebin -eval '
      R = eunit:test([dleam_meter_spill_test], [verbose]),
      io:format("EUNIT_RESULT ~p~n", [R]), halt(case R of ok -> 0; _ -> 1 end).' > "$out/$1.txt" 2>&1 )
  local rc=$?
  echo "rc=$rc $(grep -E 'All [0-9]+ tests passed|Failed: [0-9]+' "$out/$1.txt" | tail -n1)"
}

echo "base: $(eunit base)"
grep -q 'All [0-9]* tests passed' "$out/base.txt" || { echo "STOP: 直しの入った src で dleam_meter_spill_test が通らない($out/base.txt)"; exit 3; }
bad=0
for m in "${mutants[@]}"; do
  name=${m%%@@*}; rest=${m#*@@}; file=${rest%%@@*}; rest=${rest#*@@}; from=${rest%%@@*}; to=${rest#*@@}
  [[ $name =~ $only ]] || continue
  restore
  n=$(FROM=$from python3 -c 'import os,sys; print(open(sys.argv[1]).read().count(os.environ["FROM"]))' "$front/src/$file")
  if [ "$n" != 1 ]; then echo "NOMATCH $name ($n)"; bad=1; continue; fi
  FROM=$from TO=$to python3 -c 'import os,sys; p=sys.argv[1]; s=open(p).read(); open(p,"w").write(s.replace(os.environ["FROM"], os.environ["TO"]))' "$front/src/$file"
  r=$(eunit "mut-$name")
  mut_judge "$name" "$r" "$(mut_failed_tests "$out/mut-$name.txt" dleam_meter_spill_test)" "${target[$name]:-}" || bad=1
done
restore
( cd "$front" && gleam build > "$out/restore.build.txt" 2>&1 )
exit $bad
