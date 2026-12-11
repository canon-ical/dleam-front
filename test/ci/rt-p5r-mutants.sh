#!/usr/bin/env bash
# 便 P5r の「直しを抜いた build で落ちること」(設計 light-first v1 5a・5b、契約 2026-12-10_02):核の往復の印 `dleam.rt` で尾と頭の統計を
# 省く(5a)・同じ session の借り直しで DISCARD ALL・頭・Parse を省く(5b)。試しは test/dleam_rt_test.erl(核の見せかけの中継)。
#
#   rt-p5r-mutants.sh [名の正規表現]     env: DLEAM_TEST_PG_BIN(PG の bin。無いと試しが飛ぶので、ここでは止める)
#
# 直しを 1 つずつ抜いた src で gleam build し、dleam_rt_test の eunit が狙いの試しで落ちることを見る(mutants-lib.sh の KILLED)。
# 元の字が src にちょうど 1 回ある物だけを替える(当たらなければ NOMATCH で非 0)。src は終わりに元へ戻す(trap)。
# 試しは母艦で流さない(役員 11-28)。binbox の台で流す。
set -uo pipefail
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
front=$(cd "$here/../.." && pwd)
only=${1:-.}
out=${RT_OUT:-${DLEAM_CI_DIR:-$front/.ci}/rt-p5r-mutants}; rm -rf "$out"; mkdir -p "$out"
pg=${DLEAM_TEST_PG_BIN:-/usr/lib/postgresql/18/bin}
[ -x "$pg/postgres" ] || { echo "STOP: PG の bin が無い($pg)"; exit 2; }
backup=$(mktemp -d); cp "$front"/src/*.erl "$backup/"
restore() { cp "$backup"/*.erl "$front/src/"; }
trap restore EXIT
. "$here/mutants-lib.sh"

# 名@@ファイル@@元@@替え
mutants=(
  # 5a startup の印を client へ渡す
  'p5-break-strip-startup@@dleam_ws.erl@@            Ps = maps:remove(?RT_NAME, maps:merge(Params, Extra)),@@            Ps = maps:merge(Params, Extra),'
  # 5a 印を移しの照らしの hash(rt_hash)に入れる
  'p5-break-hash@@dleam_ws.erl@@    backend_step(rt_note(V, St));@@    backend_step(rt_note(V, rt_hash($S, <<$S, (byte_size(V) + 12):32, "dleam.rt", 0, V/binary>>, St)));'
  # 5a 状態の digest を見ずに省く(session の GUC が写らない)
  'p5-break-skip-state@@dleam_ws.erl@@                    S = maps:get(state, M) =/= maps:get(rt_dref, St),@@                    S = false,'
  # 5a 書いた取引の同期(印の sync)を見ずに省く
  'p5-break-skip-sync@@dleam_ws.erl@@                       true -> rt_sync_verdict(maps:get(sync, M), Rt);@@                       true -> ok;'
  # 5a Z の前に印が届かなくても印で決め続ける
  'p5-break-z-without-marker@@dleam_ws.erl@@    backend_dispatch($Z, Body, Whole, St#{rt_ok := Pend, rt_pend := false});@@    backend_dispatch($Z, Body, Whole, St#{rt_ok := Pend orelse true, rt_pend := false});'
  # 5a seq が +1 で続かなくても印で決め続ける
  'p5-break-seq-gap@@dleam_ws.erl@@            Cont = case Last of #{seq := S0} -> S =:= S0 + 1; _ -> false end,@@            Cont = Last =/= undefined,'
  # 3.4 印の来ない核(池が起点の印を持たない接続)でも頭の統計の起点を省く
  'p5-break-legacy-head@@dleam_ws.erl@@        rt_ok := Rt0 =/= undefined, rt_last := Rt0,@@        rt_ok := true, rt_last := Rt0,'
  # 5a 印の来る接続の頭で統計の起点の問いを送る(省きの効きが無い)
  'p5-break-head-stats@@dleam_ws.erl@@                     true -> [Coat || Coat =/= <<>>];@@                     true -> [<<Coat/binary, (dleam_pg_text:warm_stats_query(Engine))/binary>>];'
  # 5a 省いた取引の DU・CPU を印の差から置かない
  'p5-break-du@@dleam_ws.erl@@            St = rt_du(M, St0),@@            St = St0,'
  # 5a drain で統計の問い(force flush)を送る
  'p5-break-drain-stats@@dleam_ws.erl@@               true -> [];@@               true -> [<<"select pg_catalog.pg_stat_force_next_flush()">>];'
  # 5b 別の session にも DISCARD ALL を省く
  'p5-break-foreign-no-discard@@dleam_ws.erl@@            Discard = [<<"DISCARD ALL">> || maps:get(own_in, St) =/= undefined],@@            Discard = [],'
  # 5b 帳簿の Parse の hash を見ない
  'p5-break-registry-hash@@dleam_ws.erl@@                H -> {Whole, St#{conn_preps := C#{Name => true}}};@@                X when is_binary(X) -> {Whole, St#{conn_preps := C#{Name => true}}};'
  # 5b 池が持ち主の接続を先に渡さない
  'p5-break-owner-pref@@dleam_pool.erl@@    {Own, Other} = lists:partition(fun({C, _, _, _, _}) -> Owner =/= none andalso maps:get(C, Owners, none) =:= Owner end, Mine0),@@    {Own, Other} = lists:partition(fun({C, _, _, _, _}) -> Owner =:= C andalso maps:get(C, Owners, none) =:= Owner end, Mine0),'
)

# 狙いの試し(その壊しが落とすはずの eunit の項の名の正規表現。`|` で並べる。mutants-lib.sh の頭と README の「壊しの表」)
declare -A target=(
  [p5-break-strip-startup]='read_without_change_sends_nothing_test_|state_change_sends_only_the_state_query_test_|write_checks_sync_from_the_marker_test_|read_only_error_sends_only_the_writable_query_test_|no_marker_core_sends_everything_test_|missing_marker_goes_legacy_for_the_lease_test_|seq_gap_goes_legacy_for_the_lease_test_|du_sum_matches_the_markers_test_|e2_move_matches_with_markers_test_|same_session_second_lease_sends_only_bind_execute_sync_test_|foreign_session_gets_discard_all_first_test_|same_statement_name_in_two_sessions_test_|sync_names_empty_after_a_write_is_08007_test_|sync_lowered_after_a_write_is_08007_test_|drain_counts_du_from_the_marker_test_'
  [p5-break-hash]='e2_move_matches_with_markers_test_'
  [p5-break-skip-state]='state_change_sends_only_the_state_query_test_'
  [p5-break-skip-sync]='sync_names_empty_after_a_write_is_08007_test_|sync_lowered_after_a_write_is_08007_test_'
  [p5-break-z-without-marker]='missing_marker_goes_legacy_for_the_lease_test_'
  [p5-break-seq-gap]='seq_gap_goes_legacy_for_the_lease_test_'
  [p5-break-legacy-head]='no_marker_core_sends_everything_test_'
  [p5-break-head-stats]='read_without_change_sends_nothing_test_'
  [p5-break-du]='read_without_change_sends_nothing_test_|write_checks_sync_from_the_marker_test_|du_sum_matches_the_markers_test_'
  [p5-break-drain-stats]='drain_counts_du_from_the_marker_test_'
  [p5-break-foreign-no-discard]='foreign_session_gets_discard_all_first_test_|same_statement_name_in_two_sessions_test_'
  [p5-break-registry-hash]='inject_registry_hash_test'
  [p5-break-owner-pref]='same_session_second_lease_sends_only_bind_execute_sync_test_'
)

eunit() { # $1 = log
  ( cd "$front" && gleam build > "$out/$1.build.txt" 2>&1 ) || { echo "BUILD_FAIL"; return 0; }
  ( cd "$front" && DLEAM_TEST_PG_BIN=$pg timeout 900 erl -noshell -pa build/dev/erlang/*/ebin -eval '
      R = eunit:test([dleam_rt_test], [verbose]),
      io:format("EUNIT_RESULT ~p~n", [R]), halt(case R of ok -> 0; _ -> 1 end).' > "$out/$1.txt" 2>&1 )
  local rc=$?
  echo "rc=$rc $(grep -E 'All [0-9]+ tests passed|Failed: [0-9]+' "$out/$1.txt" | tail -n1)"
}

echo "base: $(eunit base)"
grep -q 'All [0-9]* tests passed' "$out/base.txt" || { echo "STOP: 直しの入った src で dleam_rt_test が通らない($out/base.txt)"; exit 3; }
bad=0
for m in "${mutants[@]}"; do
  name=${m%%@@*}; rest=${m#*@@}; file=${rest%%@@*}; rest=${rest#*@@}; from=${rest%%@@*}; to=${rest#*@@}
  [[ $name =~ $only ]] || continue
  restore
  n=$(FROM=$from python3 -c 'import os,sys; print(open(sys.argv[1]).read().count(os.environ["FROM"]))' "$front/src/$file")
  if [ "$n" != 1 ]; then echo "BROKEN $name :: NOMATCH ($n)"; bad=1; continue; fi
  FROM=$from TO=$to python3 -c 'import os,sys; p=sys.argv[1]; s=open(p).read(); open(p,"w").write(s.replace(os.environ["FROM"], os.environ["TO"]))' "$front/src/$file"
  r=$(eunit "mut-$name")
  mut_judge "$name" "$r" "$(mut_failed_tests "$out/mut-$name.txt" dleam_rt_test)" "${target[$name]:-}" || bad=1
done
restore
( cd "$front" && gleam build > "$out/restore.build.txt" 2>&1 )
exit $bad
