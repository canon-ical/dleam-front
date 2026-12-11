#!/usr/bin/env bash
# 便 C1(契約 2026-12-09_07)の「直す前で落ちること」:客の TCP の口の TLS の前の同時接続の上限と listen の backlog を設定から読む
# (test/dleam_pgwire_c1_test.erl)。
#
#   pretls-c1-mutants.sh [名の正規表現]
#
# 壊しを 1 つずつ入れて gleam build し、dleam_pgwire_c1_test の eunit が落ちることを見る。落ちなければ MISSED で、最後に非 0。
# 元の字がファイルにちょうど 1 回ある物だけを替える(当たらなければ NOMATCH で非 0)。src と試しのファイルは終わりに元へ戻す(trap)。
# 試しは母艦で流さない(役員 11-28)。binbox の台で流す。openssl と ss(iproute2)が要る。
set -uo pipefail
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
front=$(cd "$here/../.." && pwd)
only=${1:-.}
out=${C1P_OUT:-$front/.ci/pretls-c1-mutants}; rm -rf "$out"; mkdir -p "$out"
backup=$(mktemp -d); mkdir -p "$backup/src" "$backup/test"
cp "$front"/src/*.erl "$backup/src/"; cp "$front/test/dleam_pgwire_c1_test.erl" "$backup/test/"
restore() { cp "$backup"/src/*.erl "$front/src/"; cp "$backup/test/dleam_pgwire_c1_test.erl" "$front/test/"; }
trap restore EXIT
. "$here/mutants-lib.sh"

# 名@@ファイル(front/src から ── 表の決まり。mutants-count.py static も front/src/ に足して引く。試しの file は ../test/)@@元@@替え
mutants=(
  # 直す前の設定:front.json の tcp の節に pretls_connections・backlog が無い(手が値を書かない ── 前段の既定 64・128)
  'conf-without-limits@@../test/dleam_pgwire_c1_test.erl@@-define(LIMITS, #{<<"pretls_connections">> => ?N, <<"backlog">> => ?N}).@@-define(LIMITS, #{}).'
  # 前段が設定の上限を読まない(TLS の前は 64 本まで)
  'pretls-ignores-conf@@dleam_pgwire.erl@@            PreTls = maps:get(<<"pretls_connections">>, T, 64),@@            PreTls = 64,'
  # 直す前の前段:listen の backlog が 128 の固定
  'backlog-fixed-128@@dleam_pgwire.erl@@                                            {nodelay, true}, {backlog, Backlog},@@                                            {nodelay, true}, {backlog, 128},'
)

declare -A target=(
  [conf-without-limits]='pretls_limit_from_config_test_|backlog_from_config_test_'
  [pretls-ignores-conf]='pretls_limit_from_config_test_'
  [backlog-fixed-128]='backlog_from_config_test_'
)
eunit() { # $1 = log
  ( cd "$front" && gleam build > "$out/$1.build.txt" 2>&1 ) || { echo "BUILD_FAIL"; return 0; }
  ( cd "$front" && erl -noshell -pa build/dev/erlang/*/ebin -eval '
      R = eunit:test([dleam_pgwire_c1_test], [verbose]),
      io:format("EUNIT_RESULT ~p~n", [R]), halt(case R of ok -> 0; _ -> 1 end).' > "$out/$1.txt" 2>&1 )
  local rc=$?
  echo "rc=$rc $(grep -E 'tests? passed|Failed: [0-9]+' "$out/$1.txt" | tail -n1)"
}

echo "base: $(eunit base)"
grep -qE '(Test|tests) passed' "$out/base.txt" || { echo "STOP: 直しの入った src で dleam_pgwire_c1_test が通らない($out/base.txt)"; exit 3; }
bad=0
for m in "${mutants[@]}"; do
  name=${m%%@@*}; rest=${m#*@@}; file=${rest%%@@*}; rest=${rest#*@@}; from=${rest%%@@*}; to=${rest#*@@}
  [[ $name =~ $only ]] || continue
  restore
  n=$(FROM=$from python3 -c 'import os,sys; print(open(sys.argv[1]).read().count(os.environ["FROM"]))' "$front/src/$file")
  if [ "$n" != 1 ]; then echo "NOMATCH $name ($n)"; bad=1; continue; fi
  FROM=$from TO=$to python3 -c 'import os,sys; p=sys.argv[1]; s=open(p).read(); open(p,"w").write(s.replace(os.environ["FROM"], os.environ["TO"]))' "$front/src/$file"
  r=$(eunit "mut-$name")
  mut_judge "$name" "$r" "$(mut_failed_tests "$out/mut-$name.txt" dleam_pgwire_c1_test)" "${target[$name]:-}" || bad=1
done
restore
( cd "$front" && gleam build > "$out/restore.build.txt" 2>&1 )
exit $bad
