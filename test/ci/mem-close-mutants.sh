#!/usr/bin/env bash
# 便 M6a の「直しを抜いた build で落ちること」:核のメモリの断り・切り・遊ぶ接続の閉じ(X8:DDL のための終わらせも)を全テナントのプールの捨てにしない
# (test/dleam_mem_close_test.erl)。
#
#   mem-close-mutants.sh [名の正規表現]
#
# 直しを 1 つずつ抜いた src で gleam build し、dleam_mem_close_test の eunit が落ちることを見る。落ちなければ MISSED で、最後に非 0。
# 元の字が src にちょうど 1 回ある物だけを替える(当たらなければ NOMATCH で非 0)。src は終わりに元へ戻す(trap)。
# MUT_SHIP=<名の正規表現> を渡すと、その壊しの src の erlang-shipment も $out/ship-<名>.tgz に書く。
# Postgres の bin が要る(DLEAM_TEST_PG_BIN。無ければ e2e の項が飛ばされ、壊しが MISSED に出る)。試しは母艦で流さない(役員 11-28)。binbox の台で流す。
set -uo pipefail
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
front=$(cd "$here/../.." && pwd)
only=${1:-.}
out=${TX_OUT:-$front/.ci/mem-close-mutants}; rm -rf "$out"; mkdir -p "$out"
backup=$(mktemp -d); cp "$front"/src/*.erl "$backup/"
restore() { cp "$backup"/*.erl "$front/src/"; }
trap restore EXIT
. "$here/mutants-lib.sh"

# 名@@ファイル@@元@@替え
mutants=(
  # 53200(見張りの切り)で distrust を呼ぶ(全テナントのプールを捨てる)
  'mem-kill-distrusts@@dleam_exec.erl@@        mem_kill when Before ->
            {error, {postgres, pg_error(Error#error{code = <<"53200">>})}};@@        mem_kill when Before ->
            dleam_probe:distrust(<<"mutant">>),
            {error, {postgres, pg_error(Error#error{code = <<"53200">>})}};'
  # 57P05(遊ぶ接続の閉じ)を DB に届かない側に読む(今までの形:distrust して 503)
  'idle-close-unavailable@@dleam_exec.erl@@fatal_kind(#error{code = <<"57P05">>}) -> idle_close;@@fatal_kind(#error{code = <<"57P05">>}) -> other;'
  # COMMIT の返事待ちの切りまで 400 にする(失敗例:結果の分からない COMMIT は 503 のまま)
  'mem-kill-at-commit-400@@dleam_exec.erl@@        mem_kill when Before ->@@        mem_kill ->'
  # 57P01 を全部メモリの切りと読む(管理者の停止でもプールを捨てない)
  'admin-57p01-as-mem@@dleam_exec.erl@@            case binary:match(D, mem_kill_detail()) of nomatch -> other; _ -> mem_kill end;@@            mem_kill;'
  # 見張りの文の 57P01 を他の 57P01 と同じに読む
  'mem-57p01-as-admin@@dleam_exec.erl@@            case binary:match(D, mem_kill_detail()) of nomatch -> other; _ -> mem_kill end;@@            other;'
  # (便 X8)DDL のための終わらせの分けを外す(FATAL 53000 が other になり distrust する。/sql も /v2・TCP も)
  'ddl-evict-off@@dleam_exec.erl@@ddl_evict(<<"53000">>, Message) ->@@ddl_evict(<<"53000.off">>, Message) ->'
  # 返事を受けた後(文が走った後)でも流し直す(同じ文を 2 度流す)
  'retry-after-started@@dleam_exec.erl@@fatal_kind(Error) =:= idle_close andalso not maps:get(started, Info, true) of@@fatal_kind(Error) =:= idle_close of'
  'retry-closed-after-reply@@dleam_exec.erl@@closed_before_reply({error, sock_closed}, Started) -> not Started;@@closed_before_reply({error, sock_closed}, _Started) -> true;'
  # 流し直さない(入れ違いを要求の失敗にする)
  'no-retry@@dleam_exec.erl@@        _ -> {retry_fresh, Why}
    end.@@        _ -> _ = Why, Otherwise()
    end.'
  # 流し直しを 1 度で止めない
  'retry-forever@@dleam_exec.erl@@            put(dleam_exec_fresh, true),
            execute_once(Database, Role, Password, Statements, Begin, Lane, Retry);@@            execute_lane(Database, Role, Password, Statements, Begin, Lane, Retry);'
  # 流し直しを遊んでいる別の接続で流す(新しい接続でなく)
  'retry-reuses-idle@@dleam_exec.erl@@    Which = case get(dleam_exec_fresh) of true -> new; _ -> any end,@@    Which = any,'
  # FATAL を pg_text で拾わない(今までの形:閉じを sock_closed で受ける)
  'fatal-not-caught@@dleam_pg_text.erl@@handle_message($E, #error{severity = Sev} = Error, Sock, St) when Sev =:= fatal; Sev =:= panic ->@@handle_message($E, #error{severity = Sev} = Error, Sock, St) when Sev =:= no_such_severity ->'
  # /v2:commit しえた往復を見ない(取引の外の暗黙の commit の後の FATAL をそのまま返す)
  'ws-implicit-commit@@dleam_ws.erl@@    C orelse M orelse W orelse (Tx =:= $I andalso not B andalso N > 0).@@    C orelse M orelse W orelse (Tx =:= $I andalso not B andalso N > 0 andalso false).'
  # /v2:見張りの文の 57P01 を核の閉じと読まない
  'ws-57p01-ignored@@dleam_ws.erl@@core_close(<<"57P01">>, Fields) -> binary:match(maps:get($D, Fields, <<>>), dleam_exec:mem_kill_detail()) =/= nomatch;@@core_close(<<"57P01">>, _Fields) -> false;'
)

# 狙いの項(壊しごとに落ちるべき試しの名の正規表現)。落ちた試しの名と、狙いの項が落ちた中に在るかを 1 行に出す(ゲート 2 の P1-5)
declare -A target=(
  [mem-kill-distrusts]='kill_53200_is_400_and_drops_only_that_connection_test_|kill_57p01_with_the_watch_detail_is_400_test_|kill_while_waiting_for_commit_is_503_test_'
  [idle-close-unavailable]='fatal_kind_test|fatal_outcome_idle_close_is_503_test|idle_close_reconnects_quietly_test_'
  [mem-kill-at-commit-400]='fatal_outcome_after_commit_is_unknown_test|kill_while_waiting_for_commit_is_503_test_'
  [admin-57p01-as-mem]='fatal_kind_test|admin_57p01_still_flushes_every_pool_test_'
  [mem-57p01-as-admin]='fatal_kind_test|fatal_outcome_before_commit_is_400_test|kill_57p01_with_the_watch_detail_is_400_test_'
  [ddl-evict-off]='ddl_evict_kind_test|ddl_evict_before_commit_is_503_busy_test|ddl_evict_after_commit_is_unknown_test|ddl_evict_is_503_and_drops_only_that_connection_test_|ddl_evict_while_waiting_for_commit_is_503_test_|ws_core_close_test'
  [retry-after-started]='idle_close_after_the_statement_ran_is_not_retried_test_'
  [retry-closed-after-reply]='closed_before_reply_test|closed_after_a_reply_is_not_retried_test_'
  [no-retry]='idle_close_race_retries_once_on_a_new_connection_test_|idle_cut_race_retries_once_test_'
  [retry-forever]='idle_close_race_retries_only_once_test_'
  [retry-reuses-idle]='idle_close_race_retries_once_on_a_new_connection_test_|idle_cut_race_retries_once_test_'
  [fatal-not-caught]='kill_53200_is_400_and_drops_only_that_connection_test_|kill_57p01_with_the_watch_detail_is_400_test_'
  [ws-implicit-commit]='ws_may_have_committed_test'
  [ws-57p01-ignored]='ws_core_close_test'
)
eunit() { # $1 = log
  ( cd "$front" && gleam build > "$out/$1.build.txt" 2>&1 ) || { echo "BUILD_FAIL"; return 0; }
  ( cd "$front" && erl -noshell -pa build/dev/erlang/*/ebin -eval '
      R = eunit:test([dleam_mem_close_test], [verbose]),
      io:format("EUNIT_RESULT ~p~n", [R]), halt(case R of ok -> 0; _ -> 1 end).' > "$out/$1.txt" 2>&1 )
  local rc=$?
  echo "rc=$rc $(grep -E 'All [0-9]+ tests passed|Failed: [0-9]+' "$out/$1.txt" | tail -n1)"
}

echo "base: $(eunit base)"
grep -q 'All [0-9]* tests passed' "$out/base.txt" || { echo "STOP: 直しの入った src で dleam_mem_close_test が通らない($out/base.txt)"; exit 3; }
bad=0
for m in "${mutants[@]}"; do
  name=${m%%@@*}; rest=${m#*@@}; file=${rest%%@@*}; rest=${rest#*@@}; from=${rest%%@@*}; to=${rest#*@@}
  [[ $name =~ $only ]] || continue
  restore
  n=$(FROM=$from python3 -c 'import os,sys; print(open(sys.argv[1]).read().count(os.environ["FROM"]))' "$front/src/$file")
  if [ "$n" != 1 ]; then echo "NOMATCH $name ($n)"; bad=1; continue; fi
  FROM=$from TO=$to python3 -c 'import os,sys; p=sys.argv[1]; s=open(p).read(); open(p,"w").write(s.replace(os.environ["FROM"], os.environ["TO"]))' "$front/src/$file"
  r=$(eunit "mut-$name")
  mut_judge "$name" "$r" "$(mut_failed_tests "$out/mut-$name.txt" dleam_mem_close_test)" "${target[$name]:-}" || bad=1
  # MUT_SHIP(名の正規表現)に当たる壊しは、壊した src の erlang-shipment を $out/ship-<名>.tgz へ(本物の核の台の試し mem-core-box.sh に渡す)
  if [ -n "${MUT_SHIP:-}" ] && [[ $name =~ $MUT_SHIP ]]; then
    ( cd "$front" && gleam export erlang-shipment > "$out/ship-$name.export.txt" 2>&1 && tar -C build/erlang-shipment -czf "$out/ship-$name.tgz" . ) \
      && echo "SHIP $name $out/ship-$name.tgz" || { echo "SHIP_FAIL $name"; bad=1; }
  fi
done
restore
( cd "$front" && gleam build > "$out/restore.build.txt" 2>&1 )
exit $bad
