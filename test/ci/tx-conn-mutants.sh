#!/usr/bin/env bash
# 便 Tx の「直しを抜いた build で落ちること」:前段の長い接続が閉じられた後の打ち直し(test/dleam_tx_conn_test.erl)。
#
#   tx-conn-mutants.sh [名の正規表現]     env: DLEAM_TEST_PG_BIN(PG の bin。無いと試しが飛ぶので、ここでは止める)
#
# 直しを 1 つずつ抜いた src で gleam build し、dleam_tx_conn_test の eunit が落ちることを見る。落ちなければ MISSED で、最後に非 0。
# 元の字が src にちょうど 1 回ある物だけを替える(当たらなければ NOMATCH で非 0)。src は終わりに元へ戻す(trap)。
# 試しは母艦で流さない(役員 11-28)。binbox の台で流す。
set -uo pipefail
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
front=$(cd "$here/../.." && pwd)
only=${1:-.}
out=${TX_OUT:-$front/.ci/tx-mutants}; rm -rf "$out"; mkdir -p "$out"
pg=${DLEAM_TEST_PG_BIN:-/usr/lib/postgresql/18/bin}
[ -x "$pg/postgres" ] || { echo "STOP: PG の bin が無い($pg)"; exit 2; }
backup=$(mktemp -d); cp "$front"/src/*.erl "$backup/"
restore() { cp "$backup"/*.erl "$front/src/"; }
trap restore EXIT
. "$here/mutants-lib.sh"

# 名@@ファイル@@元@@替え
mutants=(
  'ledger-no-retry@@dleam_ledger.erl@@case Broken =:= gone andalso Held =:= C of@@case false of'
  'ledger-retry-forever@@dleam_ledger.erl@@case Broken =:= gone andalso Held =:= C of@@case Broken =:= gone of'
  # COMMIT の答えが返らずに落ちた tx も、閉じた接続なら打ち直す(通ったかもしれない書きを 2 度入れる道。柏木 Txr2 ゲート 2 の P2)
  'ledger-retry-after-commit@@dleam_ledger.erl@@                Other -> {{error, {commit_failed, Other}}, true}@@                Other -> {{error, {commit_failed, Other}}, broken(C, Other)}'
  'ledger-gone-in-tx-as-pg-error@@dleam_ledger.erl@@    dleam_pgconn:closed(Reason) andalso throw({pg_gone, Reason}),@@    ok,'
  'meter-no-retry@@dleam_meter.erl@@case Held andalso Gone of@@case false of'
  'du-cap-next-node@@dleam_du_cap.erl@@true -> poll([Pg | Rest], S1, Other);@@true -> poll(Rest, S1, Other);'
  'probe-gone-as-unreachable@@dleam_probe.erl@@        true -> {gone, Reason};@@        true -> {unreachable, undefined};'
)

# 狙いの試し(その壊しが落とすはずの eunit の項の名の正規表現。`|` で並べる。mutants-lib.sh の頭と README の「壊しの表」)
declare -A target=(
  [ledger-no-retry]='ledger_q_after_server_closed_test_|ledger_tx_after_server_closed_test_|ledger_tx_closed_mid_transaction_test_|ledger_retries_only_once_test_'
  [ledger-retry-forever]='ledger_retries_only_once_test_'
  [ledger-retry-after-commit]='ledger_tx_commit_lost_is_not_retried_test_'
  [ledger-gone-in-tx-as-pg-error]='ledger_must_test|ledger_tx_closed_mid_transaction_test_'
  [meter-no-retry]='meter_write_after_server_closed_test_'
  [du-cap-next-node]='du_cap_poll_after_server_closed_test_'
  [probe-gone-as-unreachable]='probe_observe_after_server_closed_test_|probe_unreachable_when_server_is_gone_test_'
)

eunit() { # $1 = log
  ( cd "$front" && gleam build > "$out/$1.build.txt" 2>&1 ) || { echo "BUILD_FAIL"; return 0; }
  ( cd "$front" && DLEAM_TEST_PG_BIN=$pg erl -noshell -pa build/dev/erlang/*/ebin -eval '
      R = eunit:test([dleam_tx_conn_test], [verbose]),
      io:format("EUNIT_RESULT ~p~n", [R]), halt(case R of ok -> 0; _ -> 1 end).' > "$out/$1.txt" 2>&1 )
  local rc=$?
  echo "rc=$rc $(grep -E 'All [0-9]+ tests passed|Failed: [0-9]+' "$out/$1.txt" | tail -n1)"
}

echo "base: $(eunit base)"
grep -q 'All [0-9]* tests passed' "$out/base.txt" || { echo "STOP: 直しの入った src で dleam_tx_conn_test が通らない($out/base.txt)"; exit 3; }
bad=0
for m in "${mutants[@]}"; do
  name=${m%%@@*}; rest=${m#*@@}; file=${rest%%@@*}; rest=${rest#*@@}; from=${rest%%@@*}; to=${rest#*@@}
  [[ $name =~ $only ]] || continue
  restore
  n=$(FROM=$from python3 -c 'import os,sys; print(open(sys.argv[1]).read().count(os.environ["FROM"]))' "$front/src/$file")
  if [ "$n" != 1 ]; then echo "NOMATCH $name ($n)"; bad=1; continue; fi
  FROM=$from TO=$to python3 -c 'import os,sys; p=sys.argv[1]; s=open(p).read(); open(p,"w").write(s.replace(os.environ["FROM"], os.environ["TO"]))' "$front/src/$file"
  r=$(eunit "mut-$name")
  mut_judge "$name" "$r" "$(mut_failed_tests "$out/mut-$name.txt" dleam_tx_conn_test)" "${target[$name]:-}" || bad=1
done
restore
( cd "$front" && gleam build > "$out/restore.build.txt" 2>&1 )
exit $bad
