#!/usr/bin/env bash
# 便 Txr2 の「直しを抜いた build で落ちること」:前段の pool の接続の寿命(pool.max_age_ms。test/dleam_pool_test.erl の寿命の 3 項)。
#
#   pool-age-mutants.sh [名の正規表現]
#
# 直しを 1 つずつ抜いた src で gleam build し、dleam_pool_test の eunit が落ちることを見る。落ちなければ MISSED で、最後に非 0。
# 元の字が src にちょうど 1 回ある物だけを替える(当たらなければ NOMATCH で非 0)。src は終わりに元へ戻す(trap)。
# Postgres は要らない(プールの試しは接続のプロセスを開くだけで繋がない)。試しは母艦で流さない(役員 11-28)。binbox の台で流す。
set -uo pipefail
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
front=$(cd "$here/../.." && pwd)
only=${1:-.}
out=${TX_OUT:-$front/.ci/pool-age-mutants}; rm -rf "$out"; mkdir -p "$out"
backup=$(mktemp -d); cp "$front"/src/*.erl "$backup/"
restore() { cp "$backup"/*.erl "$front/src/"; }
trap restore EXIT
. "$here/mutants-lib.sh"

# 名@@ファイル@@元@@替え
mutants=(
  # 寿命を見ない(使い回しの前も掃除でも、歳を数えない)
  'pool-age-ignored@@dleam_pool.erl@@        #{Conn := At} -> Now - At >= MaxAge;@@        #{Conn := At} -> (Now - At >= MaxAge) andalso false;'
  # 寿命を越えた接続を見つけたら、全部のプールを捨てる(distrust/0 と同じ捨て方)。flush_all は古い接続 1 本ごとに呼ぶ
  # (Old が空なら呼ばない。drop_aged は借りるたびと見回りで通るので、無条件に呼ぶと寿命と関係ない試しまで落ちる)
  'pool-age-flushes-all@@dleam_pool.erl@@    close_all([C || {C, _, _, _, _} <- Old], St#{idle := Keep}).@@    close_all([begin dleam_pool:flush_all(), C end || {C, _, _, _, _} <- Old], St#{idle := Keep}).'
)

# 狙いの試し(その壊しが落とすはずの eunit の項の名の正規表現。`|` で並べる。mutants-lib.sh の頭と README の「壊しの表」)
declare -A target=(
  [pool-age-ignored]='aged_conn_is_not_reused_test|aged_drop_keeps_other_tenants_test'
  # 8 回流して 4 回ずつ、どちらか 1 本だけが落ちる(flush_all は全部のプールへ非同期に届くので、他の試しの若い接続の側に当たる回がある。どちらも他の接続を巻き込む守り)
  [pool-age-flushes-all]='aged_drop_keeps_other_tenants_test|young_conn_is_reused_test'
)

eunit() { # $1 = log
  ( cd "$front" && gleam build > "$out/$1.build.txt" 2>&1 ) || { echo "BUILD_FAIL"; return 0; }
  ( cd "$front" && erl -noshell -pa build/dev/erlang/*/ebin -eval '
      R = eunit:test([dleam_pool_test], [verbose]),
      io:format("EUNIT_RESULT ~p~n", [R]), halt(case R of ok -> 0; _ -> 1 end).' > "$out/$1.txt" 2>&1 )
  local rc=$?
  echo "rc=$rc $(grep -E 'All [0-9]+ tests passed|Failed: [0-9]+' "$out/$1.txt" | tail -n1)"
}

echo "base: $(eunit base)"
grep -q 'All [0-9]* tests passed' "$out/base.txt" || { echo "STOP: 直しの入った src で dleam_pool_test が通らない($out/base.txt)"; exit 3; }
bad=0
for m in "${mutants[@]}"; do
  name=${m%%@@*}; rest=${m#*@@}; file=${rest%%@@*}; rest=${rest#*@@}; from=${rest%%@@*}; to=${rest#*@@}
  [[ $name =~ $only ]] || continue
  restore
  n=$(FROM=$from python3 -c 'import os,sys; print(open(sys.argv[1]).read().count(os.environ["FROM"]))' "$front/src/$file")
  if [ "$n" != 1 ]; then echo "NOMATCH $name ($n)"; bad=1; continue; fi
  FROM=$from TO=$to python3 -c 'import os,sys; p=sys.argv[1]; s=open(p).read(); open(p,"w").write(s.replace(os.environ["FROM"], os.environ["TO"]))' "$front/src/$file"
  r=$(eunit "mut-$name")
  mut_judge "$name" "$r" "$(mut_failed_tests "$out/mut-$name.txt" dleam_pool_test)" "${target[$name]:-}" || bad=1
done
restore
( cd "$front" && gleam build > "$out/restore.build.txt" 2>&1 )
exit $bad
