#!/usr/bin/env bash
# 便 SW2 の「直しを抜いた build で落ちること」:前段は締め切りの後も核が答えるまで核の接続を数えに残す
# (test/dleam_sw2_hold_test.erl)。
#
#   sw2-mutants.sh [名の正規表現]
#
# 直しを 1 つずつ抜いた src で gleam build し、dleam_sw2_hold_test の eunit が狙いの項で落ちることを見る。落ちなければ MISSED で、最後に非 0。
# 元の字が src にちょうど 1 回ある物だけを替える(当たらなければ NOMATCH で非 0)。src は終わりに元へ戻す(trap)。
# Postgres の bin が要る(DLEAM_TEST_PG_BIN。無ければ /sql の項が飛ばされ、壊しが MISSED に出る)。母艦で流さない。binbox の台で流す。
set -uo pipefail
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
front=$(cd "$here/../.." && pwd)
only=${1:-.}
out=${TX_OUT:-$front/.ci/sw2-mutants}; rm -rf "$out"; mkdir -p "$out"
backup=$(mktemp -d); cp "$front"/src/*.erl "$backup/"
restore() { cp "$backup"/*.erl "$front/src/"; }
trap restore EXIT
. "$here/mutants-lib.sh"

# 名@@ファイル@@元@@替え
mutants=(
  # /sql:池の借り手の 'DOWN' の後、上限 1 秒で閉じる(便 f0 r3 の形に戻す)
  'sw2-pool-capped@@dleam_pool.erl@@dleam_pg_text:await_end_drain(Ctx, Conn)@@dleam_pg_text:await_end(Ctx)'
  # /sql:上限なしの待ちを上限つきの待ちにする
  'sw2-pg-text-bounded@@dleam_pg_text.erl@@try await_end_drain_loop(Ctx, Mon) after@@try await_end(Ctx) after'
  # /v2・TCP:往復中の閉じを今までの drain(drain_ms の上限)に戻す
  'sw2-raw-capped@@dleam_rawconn.erl@@        true -> drain_inflight(Sock);@@        true -> drain(Sock);'
  # /v2・TCP:上限なしの待ちに drain_ms の上限を足す
  'sw2-inflight-bounded@@dleam_rawconn.erl@@        case gen_tcp:recv(Sock, 0) of
            {ok, _} -> drain_inflight_wait(Sock);@@        case gen_tcp:recv(Sock, 0, drain_ms()) of
            {ok, _} -> drain_inflight_wait(Sock);'
  # DDL の role の TCP(hold):往復中の閉じから shutdown(write) の EOF を外す(r1 の形。Sync を待つ backend が終わらない。ゲート 2 の P1-2)
  'sw2-hold-no-eof@@dleam_rawconn.erl@@    catch gen_tcp:shutdown(Sock, write),
    _ = (catch inet:setopts(Sock, [{active, false}])),
    R = drain_inflight_wait(Sock),@@    _ = (catch inet:setopts(Sock, [{active, false}])),
    R = drain_inflight_wait(Sock),'
  # DDL の role の TCP(hold):finish の往復中の閉じを X だけの drain_inflight/1 に戻す
  'sw2-hold-x-only@@dleam_ws.erl@@close_own_backend(Sock, true) -> dleam_rawconn:drain_inflight_eof(Sock);@@close_own_backend(Sock, true) -> dleam_rawconn:drain_inflight(Sock);'
)

declare -A target=(
  [sw2-pool-capped]='sql_deadline_keeps_the_connection_counted_until_the_core_answers_test_'
  [sw2-pg-text-bounded]='sql_deadline_keeps_the_connection_counted_until_the_core_answers_test_'
  [sw2-raw-capped]='v2_retire_in_flight_waits_for_the_core_test_'
  [sw2-inflight-bounded]='v2_retire_in_flight_waits_for_the_core_test_'
  [sw2-hold-no-eof]='hold_in_flight_close_sends_eof_and_waits_for_the_core_test_'
  [sw2-hold-x-only]='hold_in_flight_close_sends_eof_and_waits_for_the_core_test_'
)
eunit() { # $1 = log
  ( cd "$front" && gleam build > "$out/$1.build.txt" 2>&1 ) || { echo "BUILD_FAIL"; return 0; }
  ( cd "$front" && erl -noshell -pa build/dev/erlang/*/ebin -eval '
      R = eunit:test([dleam_sw2_hold_test], [verbose]),
      io:format("EUNIT_RESULT ~p~n", [R]), halt(case R of ok -> 0; _ -> 1 end).' > "$out/$1.txt" 2>&1 )
  local rc=$?
  echo "rc=$rc $(grep -E 'All [0-9]+ tests passed|Failed: [0-9]+' "$out/$1.txt" | tail -n1)"
}

echo "base: $(eunit base)"
grep -q 'All [0-9]* tests passed' "$out/base.txt" || { echo "STOP: 直しの入った src で dleam_sw2_hold_test が通らない($out/base.txt)"; exit 3; }
bad=0
for m in "${mutants[@]}"; do
  name=${m%%@@*}; rest=${m#*@@}; file=${rest%%@@*}; rest=${rest#*@@}; from=${rest%%@@*}; to=${rest#*@@}
  [[ $name =~ $only ]] || continue
  restore
  n=$(FROM=$from python3 -c 'import os,sys; print(open(sys.argv[1]).read().count(os.environ["FROM"]))' "$front/src/$file")
  if [ "$n" != 1 ]; then echo "NOMATCH $name ($n)"; bad=1; continue; fi
  FROM=$from TO=$to python3 -c 'import os,sys; p=sys.argv[1]; s=open(p).read(); open(p,"w").write(s.replace(os.environ["FROM"], os.environ["TO"]))' "$front/src/$file"
  r=$(eunit "mut-$name")
  mut_judge "$name" "$r" "$(mut_failed_tests "$out/mut-$name.txt" dleam_sw2_hold_test)" "${target[$name]:-}" || bad=1
done
restore
( cd "$front" && gleam build > "$out/restore.build.txt" 2>&1 )
exit $bad
