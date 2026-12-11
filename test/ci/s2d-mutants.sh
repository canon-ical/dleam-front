#!/usr/bin/env bash
# 便 S2d・S2dr2(契約 2026-12-03_02、役員 12-03「推しのとおりで」の (2))の「直しを抜いた build で落ちること」:前段が核から
# 鍵を使った答えの後に 28P01(核の偽の交わしの断り)を受けた時、客の手元の鍵(password・session が覚えた鍵)が前に同じ (db, role) で
# 通った物なら 1 回だけ繋ぎ直す(test/dleam_open_retry_test.erl の s2d_*)。
# 壊す所は src の外に、見せかけの核(test/dleam_open_retry_test.erl の mock_exchange)を本物の核と違う形に戻す物も 1 つ置く。
#
#   s2d-mutants.sh [名の正規表現]
#
# 直しを 1 つずつ抜いた src で gleam build し、dleam_open_retry_test が狙いの試しで落ちることを見る。落ちなければ MISSED で、最後に非 0。
# 落ちるのは assert で(eunit の *failed*)、時間切れ(*timed out*)では落ちたと数えない ── 台の速さで合否が決まらない形の確かめ(便 K2br2 と同じ)
# 元の字が src にちょうど 1 回ある物だけを替える(当たらなければ NOMATCH で非 0)。src は終わりに元へ戻す(trap)。
# Postgres は要らない(核は見せかけ)。試しは母艦で流さない(役員 11-28)。binbox の台で流す。
set -uo pipefail
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
front=$(cd "$here/../.." && pwd)
only=${1:-.}
out=${S2D_OUT:-$front/.ci/s2d-mutants}; rm -rf "$out"; mkdir -p "$out"
backup=$(mktemp -d); cp "$front"/src/*.erl "$backup/"; cp "$front/test/dleam_open_retry_test.erl" "$backup/test.erl.orig"
restore() { cp "$backup"/*.erl "$front/src/"; cp "$backup/test.erl.orig" "$front/test/dleam_open_retry_test.erl"; }
trap restore EXIT

# 名@@ファイル(src からの path。見せかけの核は ../test/…)@@元@@替え
mutants=(
  # 28P01 を繋ぎ直さない(S2d の前の形)
  's2d-no-retry@@dleam_ws.erl@@        {error, {pg, #{$C := <<"28P01">>}}, Sock, Sent} = Refused0 when Sent =/= none ->@@        {error, {pg, #{$C := <<"28P01">>}}, Sock, Sent} = Refused0 when Sent =:= never ->'
  # 照合を断られた開けの R11 から作った鍵で引く(S2d の形。柏木 S2d ゲート 2 の P0-1:偽の交わしの R11 は偽の塩なので必ず外れる)
  's2d-key-from-r11@@dleam_ws.erl@@            case dleam_pool:passed_known(Db, Role, cred_key(Cred)) of@@            case dleam_pool:passed_known(Db, Role, Sent) of'
  # 通った時に客の手元の鍵を記録せず、その開けの鍵(R11 の塩から作った物)だけを記録する(S2d の形)
  's2d-record-only-r11@@dleam_ws.erl@@ || K <- lists:usort([cred_key(Cred), Mat])],@@ || K <- [Mat]],'
  # 前に通った鍵かを見ずに繋ぎ直す(password の誤りでも核を叩き直す)
  's2d-retry-any-key@@dleam_ws.erl@@            case dleam_pool:passed_known(Db, Role, cred_key(Cred)) of@@            case dleam_pool:passed_known(Db, Role, cred_key(Cred)) orelse Sent =/= none of'
  # 繋ぎ直しの数を 1 回に絞らない(2 回目の 28P01 もまた繋ぎ直す)
  's2d-retry-twice@@dleam_ws.erl@@                                       Db, Role, Cred, Conf, Repl, Deadline, N, true, Closed);@@                                       Db, Role, Cred, Conf, Repl, Deadline, N, false, Closed);'
  # 鍵を使う前(R10 の前)の 28P01 も繋ぎ直す
  's2d-retry-before-scram@@dleam_ws.erl@@        {error, {pg, #{$C := <<"28P01">>}}, Sock, Sent} = Refused0 when Sent =/= none ->@@        {error, {pg, #{$C := <<"28P01">>}}, Sock, Sent} = Refused0 when true ->'
  # password を回した知らせ(forget_role)で通った鍵の記録を捨てない
  's2d-forget-keeps-record@@dleam_pool.erl@@    _ = (catch ets:match_delete(?PASSED, {{Database, Role, '"'"'_'"'"'}, '"'"'_'"'"'})),@@    ok,'
  # 53300・57P03 の待ちの後に 28P01 の繋ぎ直しの数を戻す(2 つの道が別々に回る)
  's2d-busy-retry-resets-the-count@@dleam_ws.erl@@            retry_open(Refused, Code, Sock, min(1000, 50 bsl min(N, 5)), Db, Role, Cred, Conf, Repl, Deadline, N + 1, Auth, Closed);@@            retry_open(Refused, Code, Sock, min(1000, 50 bsl min(N, 5)), Db, Role, Cred, Conf, Repl, Deadline, N + 1, false, Closed);'
  # 繋ぎ直しの待ちが窓(open_retry_ms)の外でも繋ぎ直す(待ちの上限が 2 つになる)
  's2d-ignore-window@@dleam_ws.erl@@    case open_clock(Conf) + Wait * 1000 < Deadline of
        true ->
            %% 断られた socket は核が閉じるまで待って閉じる(呼び手を待たせない)。待つ間も N の 1 本は呼び手が持つ@@    case open_clock(Conf) + Wait * 1000 < Deadline orelse Why =:= <<"28P01 on a key that passed before">> of
        true ->
            %% 断られた socket は核が閉じるまで待って閉じる(呼び手を待たせない)。待つ間も N の 1 本は呼び手が持つ'
  # 覚えた鍵の塩が R11 と合わない(stale)時を繋ぎ直しに載せない(S2d の形。偽の交わしに「password が回された」を返して閉じる)
  's2d-stale-not-retried@@dleam_ws.erl@@                                           "reconnect with the new password">>}}, stale}@@                                           "reconnect with the new password">>}}, none}'
  # 前に通った鍵の stale を繋ぎ直した後も「password が回された」と言う
  's2d-stale-says-changed@@dleam_ws.erl@@as_core_refusal({error, {pg, _}, Sock, stale}, Role) ->@@as_core_refusal({error, {pg, _}, Sock, never}, Role) ->'
  # 見せかけの核の偽の交わしを verifier の塩に戻す(S2d の見せかけの形。本物の核と違う前提)
  's2d-double-verifier-salt@@../test/dleam_open_retry_test.erl@@                                    ",s=", base64:encode(mock_salt(Seed, Db, User)), ",i=4096"]),@@                                    ",s=", base64:encode(verifier_salt(<<"pw1">>)), ",i=4096"]),'
)

# 狙いの項(壊しごとに落ちるべき試しの名の正規表現)
declare -A target=(
  [s2d-no-retry]='s2d_a_retries_once_on_a_key_that_passed_before_test_|s2d_e2_retries_28p01_after_a_busy_retry_test_'
  [s2d-key-from-r11]='s2d_a_retries_once_on_a_key_that_passed_before_test_|s2d_k1_a_lent_connection_retries_a_mock_refusal_test_'
  [s2d-record-only-r11]='s2d_a_retries_once_on_a_key_that_passed_before_test_'
  [s2d-retry-any-key]='s2d_c_does_not_retry_a_key_that_never_passed_test_|s2d_c2_does_not_retry_a_wrong_password_test_|s2d_c3_does_not_retry_a_wrong_password_on_the_real_salt_test_|s2d_d1_does_not_retry_after_the_password_changed_test_'
  [s2d-retry-twice]='s2d_b_returns_the_second_28p01_and_retries_only_once_test_|s2d_k3_a_lent_connection_does_not_say_the_password_changed_test_'
  [s2d-retry-before-scram]='s2d_g_does_not_retry_a_28p01_before_scram_test_'
  [s2d-forget-keeps-record]='s2d_d2_forget_role_drops_the_record_test_|s2d_k4_a_forgotten_key_says_the_password_changed_test_'
  [s2d-busy-retry-resets-the-count]='s2d_e_shares_one_loop_with_the_busy_retry_test_'
  [s2d-ignore-window]='s2d_f_the_window_also_bounds_the_28p01_retry_test_'
  [s2d-stale-not-retried]='s2d_k1_a_lent_connection_retries_a_mock_refusal_test_|s2d_k2_a_listener_retries_a_mock_refusal_test_'
  [s2d-stale-says-changed]='s2d_k3_a_lent_connection_does_not_say_the_password_changed_test_'
  [s2d-double-verifier-salt]='s2d_0_the_double_refuses_like_the_core_test_'
)
# eunit の verbose の log から、印($2 = failed か timed out)の付いた試しの名(一意、空白区切り)。印は試しの始まりの行
# (`  <module>[:行]: <名>...`)の後に、間に試しの出力を挟んで来るので、最後に始まった試しの名を拾う。
# 落ちたと数えるのは *failed*(assert)だけ。*timed out* は別に出し、狙いの項に当たっても KILLED にしない(便 K2br2)
marked_tests() { awk -v mark="*$2*" '/^  (dleam_open_retry_test)(:[0-9]+)?: / { cur = ""; if (match($0, /[a-z0-9_]+_test_?(\/|\.\.\.)/)) { cur = substr($0, RSTART, RLENGTH); sub(/(\/|\.\.\.)$/, "", cur) } }
    index($0, mark) { if (cur != "") print cur }' "$1" | sort -u | tr '\n' ' '; }
failed_tests() { marked_tests "$1" failed; }

eunit() { # $1 = log
  ( cd "$front" && gleam build > "$out/$1.build.txt" 2>&1 ) || { echo "BUILD_FAIL"; return 0; }
  ( cd "$front" && erl -noshell -pa build/dev/erlang/*/ebin -eval '
      R = eunit:test([dleam_open_retry_test], [verbose]),
      io:format("EUNIT_RESULT ~p~n", [R]), halt(case R of ok -> 0; _ -> 1 end).' > "$out/$1.txt" 2>&1 )
  local rc=$?
  echo "rc=$rc $(grep -E 'All [0-9]+ tests passed|Failed: [0-9]+' "$out/$1.txt" | tail -n1)"
}

echo "base: $(eunit base)"
grep -q 'All [0-9]* tests passed' "$out/base.txt" || { echo "STOP: 直しの入った src で dleam_open_retry_test が通らない($out/base.txt)"; exit 3; }
bad=0
for m in "${mutants[@]}"; do
  name=${m%%@@*}; rest=${m#*@@}; file=${rest%%@@*}; rest=${rest#*@@}; from=${rest%%@@*}; to=${rest#*@@}
  [[ $name =~ $only ]] || continue
  restore
  n=$(FROM=$from python3 -c 'import os,sys; print(open(sys.argv[1]).read().count(os.environ["FROM"]))' "$front/src/$file")
  if [ "$n" != 1 ]; then echo "NOMATCH $name ($n)"; bad=1; continue; fi
  FROM=$from TO=$to python3 -c 'import os,sys; p=sys.argv[1]; s=open(p).read(); open(p,"w").write(s.replace(os.environ["FROM"], os.environ["TO"]))' "$front/src/$file"
  r=$(eunit "mut-$name")
  f=$(failed_tests "$out/mut-$name.txt"); tg=${target[$name]:-}
  if [ -z "$tg" ]; then hit="狙いの項が無い"; bad=1
  elif grep -qE "^($tg)\$" <<<"$(tr ' ' '\n' <<<"$f")"; then hit="狙いの項で落ちた"
  else hit="狙いの項で落ちていない(狙い:$tg)"; bad=1; fi
  case $r in
    rc=0*) echo "MISSED $name :: $r"; bad=1;;
    *) to_=$(marked_tests "$out/mut-$name.txt" 'timed out'); echo "KILLED $name :: $r :: $hit :: 落ちた項 $f${to_:+:: 時間切れ(落ちたと数えない) $to_}";;
  esac
done
restore
( cd "$front" && gleam build > "$out/restore.build.txt" 2>&1 )
exit $bad
