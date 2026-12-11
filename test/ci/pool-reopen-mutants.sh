#!/usr/bin/env bash
# 便 P6 の「直しを抜いた build で落ちること」:池の接続の寿命の来る前の裏の開き直し(test/dleam_pool_reopen_test.erl)。
#
#   pool-reopen-mutants.sh [名の正規表現]
#
# 直しを 1 つずつ抜いた src で gleam build し、dleam_pool_reopen_test の eunit が落ちることを見る。落ちなければ MISSED で、最後に非 0。
# 元の字が src にちょうど 1 回ある物だけを替える(当たらなければ NOMATCH で非 0)。src は終わりに元へ戻す(trap)。
# Postgres は要らない(核は Unix socket の見せかけ、池の時計は止める)。試しは母艦で流さない(役員 11-28)。binbox の台で流す。
# 待ちの試し(古い接続が閉じない・呼び手の落ちを見ない)は eunit の timeout(60 秒)で落ちる
set -uo pipefail
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
front=$(cd "$here/../.." && pwd)
only=${1:-.}
out=${TX_OUT:-$front/.ci/pool-reopen-mutants}; rm -rf "$out"; mkdir -p "$out"
backup=$(mktemp -d); cp "$front"/src/*.erl "$backup/"
restore() { cp "$backup"/*.erl "$front/src/"; }
trap restore EXIT
. "$here/mutants-lib.sh"

# 名@@ファイル@@元@@替え
mutants=(
  # 時期に入っても裏の開きを起こさない(客の借りが開き直す今の形)
  'reopen-never-started@@dleam_ws.erl@@        true -> {started, spawn(fun() -> reopen_run(Lease, Db, Role, Conf, Key) end)};@@        true -> none;'
  # 時期を見ない(余白に入る前から開き直す)
  'reopen-ignores-the-margin@@dleam_pool.erl@@            Now - At >= max(MaxAge - Margin, MaxAge div 2) andalso Now >= Hold@@            Now - At >= 0 andalso Now >= Hold'
  # database の枠を見ない(新旧 2 本を枠の外に持つ)
  'reopen-ignores-the-slots@@dleam_pool.erl@@ andalso total(St) < Size andalso budget_take() of@@ andalso budget_take() of'
  # 台の予算 N を見ない(数えずに開く)
  'reopen-ignores-the-budget@@dleam_pool.erl@@total(St) < Size andalso budget_take() of@@total(St) < Size andalso (budget_take() orelse true) of'
  # 止めている間の始めを 0 にする(BEAM の単調時刻は負から始まるので、本番では時期が来ても裏の開きが起きない。柏木 P6 ゲート 2 の P2)
  'reopen-hold-starts-at-zero@@dleam_pool.erl@@           reopen_hold => now_ms(),@@           reopen_hold => 0,'
  # 開けなかった後も止めない(詰まった核を叩き続ける)
  'reopen-no-hold@@dleam_pool.erl@@            Hold = now_ms() + maps:get(reopen_hold_ms, Conf, 5000),@@            Hold = 0,'
  # 入れ替えたのに古い接続を閉じない(遊ぶ表から外すだけで残る)
  'reopen-keeps-the-old@@dleam_pool.erl@@                                  close_conn(Old, St1#{idle := Idle1});@@                                  St1#{idle := Idle1};'
  # 貸し中だった古い接続が返ってきても閉じない(遊ばせる)
  'reopen-lent-old-stays@@dleam_pool.erl@@                      clean when CGen =:= Gen, Current, is_map_key(Conn, map_get(retiring, St3)) ->@@                      clean when CGen =:= Gen, Current, false andalso is_map_key(Conn, map_get(retiring, St3)) ->'
  # 開いている最中に呼び手が落ちても新しい接続を閉じない(台の数えに残る)
  'reopen-dead-opener-leaks@@dleam_pool.erl@@        [New] -> {noreply, reopen_gone(New, St)};@@        [New] -> _ = New, {noreply, St};'
  # 寿命を越えた接続を貸す(歳を見ない。池の寿命の守りと同じ字)
  'reopen-lends-aged@@dleam_pool.erl@@        #{Conn := At} -> Now - At >= MaxAge;@@        #{Conn := At} -> (Now - At >= MaxAge) andalso false;'
)

# 狙いの試し(その壊しが落とすはずの eunit の項の名の正規表現。`|` で並べる)
declare -A target=(
  [reopen-never-started]='p6_a_reopens_in_the_background_before_the_lifetime_ends_test_'
  [reopen-ignores-the-margin]='p6_a_reopens_in_the_background_before_the_lifetime_ends_test_'
  [reopen-ignores-the-slots]='p6_c_no_background_open_when_the_database_slots_are_full_test_'
  [reopen-ignores-the-budget]='p6_c_no_background_open_when_the_host_budget_is_full_test_'
  [reopen-hold-starts-at-zero]='p6_a_reopens_in_the_background_before_the_lifetime_ends_test_'
  [reopen-no-hold]='p6_b_a_failed_background_open_keeps_the_old_connection_until_its_lifetime_test_|p6_f_a_dead_opener_leaves_no_connection_behind_test_'
  [reopen-keeps-the-old]='p6_a_reopens_in_the_background_before_the_lifetime_ends_test_'
  [reopen-lent-old-stays]='p6_e_a_lent_old_connection_is_closed_when_it_comes_back_test_'
  [reopen-dead-opener-leaks]='p6_f_a_dead_opener_leaves_no_connection_behind_test_'
  [reopen-lends-aged]='p6_d_a_connection_past_its_lifetime_is_not_lent_test_|p6_b_a_failed_background_open_keeps_the_old_connection_until_its_lifetime_test_'
)

eunit() { # $1 = log
  ( cd "$front" && gleam build > "$out/$1.build.txt" 2>&1 ) || { echo "BUILD_FAIL"; return 0; }
  ( cd "$front" && erl -noshell -pa build/dev/erlang/*/ebin -eval '
      R = eunit:test([dleam_pool_reopen_test], [verbose]),
      io:format("EUNIT_RESULT ~p~n", [R]), halt(case R of ok -> 0; _ -> 1 end).' > "$out/$1.txt" 2>&1 )
  local rc=$?
  echo "rc=$rc $(grep -E 'All [0-9]+ tests passed|Failed: [0-9]+' "$out/$1.txt" | tail -n1)"
}

echo "base: $(eunit base)"
grep -q 'All [0-9]* tests passed' "$out/base.txt" || { echo "STOP: 直しの入った src で dleam_pool_reopen_test が通らない($out/base.txt)"; exit 3; }
bad=0
for m in "${mutants[@]}"; do
  name=${m%%@@*}; rest=${m#*@@}; file=${rest%%@@*}; rest=${rest#*@@}; from=${rest%%@@*}; to=${rest#*@@}
  [[ $name =~ $only ]] || continue
  restore
  n=$(FROM=$from python3 -c 'import os,sys; print(open(sys.argv[1]).read().count(os.environ["FROM"]))' "$front/src/$file")
  if [ "$n" != 1 ]; then echo "NOMATCH $name ($n)"; bad=1; continue; fi
  FROM=$from TO=$to python3 -c 'import os,sys; p=sys.argv[1]; s=open(p).read(); open(p,"w").write(s.replace(os.environ["FROM"], os.environ["TO"]))' "$front/src/$file"
  r=$(eunit "mut-$name")
  mut_judge "$name" "$r" "$(mut_failed_tests "$out/mut-$name.txt" dleam_pool_reopen_test)" "${target[$name]:-}" || bad=1
done
restore
( cd "$front" && gleam build > "$out/restore.build.txt" 2>&1 )
exit $bad
