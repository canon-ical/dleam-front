#!/usr/bin/env bash
# 便 Q2(契約 2026-12-04_01 r3、設計 39 の F1)の「壊した build で落ちること」:核の 1 文の WAL(53400)・CPU(57014)の上限を、前段が文言で分ける照らし
# (src/dleam/server.gleam の postgres_verdict)。test/dleam_stmt_limits_test.gleam の eunit が落ちることを見る。落ちなければ MISSED で、最後に非 0。
#
#   stmt-limits-mutants.sh [名の正規表現]
#
# 元の字が src にちょうど 1 回ある物だけを替える(当たらなければ NOMATCH で非 0)。src は終わりに元へ戻す(trap)。Postgres は要らない。
# 事前に `gleam test`(または `gleam build --test` 相当)で試しの module が build されていること(この台本は base を先に流し、通らなければ STOP)。
set -uo pipefail
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
front=$(cd "$here/../.." && pwd)
only=${1:-.}
out=${Q2_OUT:-$front/.ci/stmt-limits-mutants}; rm -rf "$out"; mkdir -p "$out"
backup=$(mktemp -d); cp "$front/src/dleam/server.gleam" "$backup/"
restore() { cp "$backup/server.gleam" "$front/src/dleam/server.gleam"; }
trap restore EXIT
. "$here/mutants-lib.sh"

# 名@@ファイル(src/ の下)@@元@@替え
mutants=(
  # WAL の文言の照らしを外す(53400 が temp_file か pg_error に落ちる = limit_hit が statement_wal にならない)
  'wal-marker-off@@dleam/server.gleam@@const statement_wal_marker = "dleam.statement_wal_limit"@@const statement_wal_marker = "dleam.statement_wal_limit.off"'
  # CPU の文言の照らしを外す(57014 が pg_error に落ちる = limit_hit が statement_cpu にならない)
  'cpu-marker-off@@dleam/server.gleam@@const statement_cpu_marker = "statement CPU time limit"@@const statement_cpu_marker = "statement CPU time limit.off"'
  # WAL の上限を番号だけで temp_file に数える(文言で分けない。今の temp_file の照らしの前に分けないと、核の 53400 が temp_file になる)
  'wal-as-temp-file@@dleam/server.gleam@@        True -> limit("53400", "statement_wal")@@        True -> limit("53400", "temp_file")'
  # CPU の上限を statement_timeout に数える
  'cpu-as-timeout@@dleam/server.gleam@@        True -> limit("57014", "statement_cpu")@@        True -> limit("57014", "statement_timeout")'
)

declare -A target=(
  [wal-marker-off]='statement_wal_is_a_limit_test'
  [cpu-marker-off]='statement_cpu_is_a_limit_test'
  [wal-as-temp-file]='statement_wal_is_a_limit_test'
  [cpu-as-timeout]='statement_cpu_is_a_limit_test'
)

eunit() { # $1 = log
  ( cd "$front" && gleam build > "$out/$1.build.txt" 2>&1 ) || { echo "BUILD_FAIL"; return 0; }
  ( cd "$front" && erl -noshell -pa build/dev/erlang/*/ebin -eval '
      R = eunit:test([dleam_stmt_limits_test], [verbose]),
      io:format("EUNIT_RESULT ~p~n", [R]), halt(case R of ok -> 0; _ -> 1 end).' > "$out/$1.txt" 2>&1 )
  local rc=$?
  echo "rc=$rc $(grep -E 'All [0-9]+ tests passed|Failed: [0-9]+' "$out/$1.txt" | tail -n1)"
}

echo "base: $(eunit base)"
grep -q 'All [0-9]* tests passed' "$out/base.txt" || { echo "STOP: 直しの入った src で dleam_stmt_limits_test が通らない($out/base.txt)"; exit 3; }
bad=0
for m in "${mutants[@]}"; do
  name=${m%%@@*}; rest=${m#*@@}; file=${rest%%@@*}; rest=${rest#*@@}; from=${rest%%@@*}; to=${rest#*@@}
  [[ $name =~ $only ]] || continue
  restore
  n=$(FROM=$from python3 -c 'import os,sys; print(open(sys.argv[1]).read().count(os.environ["FROM"]))' "$front/src/$file")
  if [ "$n" != 1 ]; then echo "NOMATCH $name ($n)"; bad=1; continue; fi
  FROM=$from TO=$to python3 -c 'import os,sys; p=sys.argv[1]; s=open(p).read(); open(p,"w").write(s.replace(os.environ["FROM"], os.environ["TO"]))' "$front/src/$file"
  r=$(eunit "mut-$name")
  mut_judge "$name" "$r" "$(mut_failed_tests "$out/mut-$name.txt" dleam_stmt_limits_test)" "${target[$name]:-}" || bad=1
done
restore
( cd "$front" && gleam build > "$out/restore.build.txt" 2>&1 )
exit $bad
