#!/usr/bin/env bash
# 便 K2b(契約 2026-12-03_02、核の持ち越し #7・#8)の「直しを抜いた build で落ちること」:核の断り(53300・57P03)を待って開け直す
# (test/dleam_open_retry_test.erl)と、前段の log の formatter が {形, 引数} を展開する(test/dleam_logfmt_test.erl)。
#
#   k2b-mutants.sh [名の正規表現]
#
# 直しを 1 つずつ抜いた src で gleam build し、2 つの eunit が落ちることを見る。落ちなければ MISSED で、最後に非 0。
# 便 K2br2:落ちるのは assert で(eunit の *failed*)、時間切れ(*timed out*)では落ちたと数えない ── 台の速さで合否が決まらない形の確かめ
# 元の字が src にちょうど 1 回ある物だけを替える(当たらなければ NOMATCH で非 0)。src は終わりに元へ戻す(trap)。
# Postgres は要らない(核は見せかけ)。試しは母艦で流さない(役員 11-28)。binbox の台で流す。
set -uo pipefail
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
front=$(cd "$here/../.." && pwd)
only=${1:-.}
out=${K2B_OUT:-$front/.ci/k2b-mutants}; rm -rf "$out"; mkdir -p "$out"
backup=$(mktemp -d); cp "$front"/src/*.erl "$backup/"
restore() { cp "$backup"/*.erl "$front/src/"; }
trap restore EXIT

# 名@@ファイル@@元@@替え
mutants=(
  # 断りを待たずに client に返す(T4 の足しの形。53300・57P03 がそのまま client に出る)
  'no-retry@@dleam_ws.erl@@    open_backend_retry(Db, Role, Cred, Conf, Repl, Deadline, 0, false, Closed).@@    _ = {Deadline, Closed}, open_backend_once(Db, Role, Cred, Conf, Repl).'
  # 待ちの窓を無くす(核が戻らないまま無限に待つ)。試しの時計で窓が過ぎた後も開け直し、見せかけの 4 度目で通ってしまう
  'retry-forever@@dleam_ws.erl@@    case open_clock(Conf) + Wait * 1000 < Deadline of@@    case open_clock(Conf) + Wait * 1000 < Deadline orelse true of'
  # 窓が過ぎた時に最後の断りでない物を返す(57P03 を client に渡さない)
  'give-up-other@@dleam_ws.erl@@        false ->
            open_refused(Refused)
    end.@@        false ->
            _ = Refused, {error, open_retry_window}
    end.'
  # 「今は受けられない」でない断り(password の誤りなど)まで待つ
  'retry-all-refusals@@dleam_ws.erl@@        {error, {pg, #{$C := Code}}, Sock, _Sent} = Refused when Code =:= <<"53300">>; Code =:= <<"57P03">> ->@@        {error, {pg, #{$C := Code}}, Sock, _Sent} = Refused when is_binary(Code) ->'
  # HTTP の口:新しい接続の 57P03 を打ち直さない(今までの形。503 をそのまま返す)
  'http-57p03-not-retried@@dleam_exec.erl@@        {error, #error{code = <<"57P03">>} = Error} ->
            {error, {conn_limit, Error#error.message}};
@@'
  # 便 P1(T12 r3 の F13):HTTP の口で、書ける確かめの 57014 などを切り替えの類(unavailable 503)に畳む(前の形)
  'http-check-error-folded@@dleam_exec.erl@@                false -> {error, {check_error, pg_error(Error)}}
            end;
        {error, _} ->@@                false -> {error, {unavailable, <<"writable check failed">>}}
            end;
        {error, _} ->'
  # 便 P1:/v2 で、書ける確かめの 57014 などを 57P03 `writable check failed` に畳む(前の形)
  'ws-check-error-folded@@dleam_ws.erl@@                false -> {fatal, Code, maps:get($M, Fields, <<"writable check failed">>)}@@                false -> {fatal, <<"57P03">>, <<"dleam: database unavailable: writable check failed">>}'
  # 便 P1:DB に届かない側の誤り(57P01 など)まで DB の誤りとして返す(切り替えの類が出なくなる)
  'http-check-unreachable-as-pg@@dleam_exec.erl@@                true -> {error, {unavailable, <<"writable check failed">>}};
                false -> {error, {check_error, pg_error(Error)}}@@                true -> {error, {check_error, pg_error(Error)}};
                false -> {error, {check_error, pg_error(Error)}}'
  # 便 P1 の追従(柏木 ゲート 2 P2):鍵の確かめの口(with_conn)にも確かめの誤りを {postgres, _} で返す(dleam_screen が 401 bad_key と読む)
  'with-conn-check-as-pg@@dleam_exec.erl@@                {error, {check_error, _}} ->
                    dleam_pool:checkin(Lease, broken, none),
                    {error, {unavailable, <<"writable check failed">>}};@@                {error, {check_error, PgError}} ->
                    dleam_pool:checkin(Lease, broken, none),
                    {error, {postgres, PgError}};'
  'ws-check-unreachable-as-pg@@dleam_ws.erl@@                true -> {fatal, <<"57P03">>, <<"dleam: database unavailable: writable check failed">>};
                false -> {fatal, Code, maps:get($M, Fields, <<"writable check failed">>)}@@                true -> {fatal, Code, maps:get($M, Fields, <<"writable check failed">>)};
                false -> {fatal, Code, maps:get($M, Fields, <<"writable check failed">>)}'
  # 便 P1b:役の口を読まず、いつも SQL の確かめに戻す(P1 までの形。詰まった確かめに客の文が並ぶ)
  'http-role-to-sql@@dleam_exec.erl@@    case dleam_role:ask() of@@    case none of'
  'ws-role-to-sql@@dleam_ws.erl@@    case dleam_role:ask() of@@    case none of'
  # 便 P1b:役の口の「書けない」を聞かず SQL の確かめに回す(確かめが「書ける」と答えれば書けない台で通す)
  'http-role-not-writable-ignored@@dleam_exec.erl@@        not_writable ->
            dleam_role:forget(),
            not_writable;@@        not_writable ->
            dleam_role:forget(),
            sql;'
  'ws-role-not-writable-ignored@@dleam_ws.erl@@        not_writable ->
            dleam_role:forget(),
            dleam_probe:probe_now(),
            {fatal, <<"57P03">>, <<"dleam: database unavailable: connected node is not a writable primary">>};@@        not_writable ->
            dleam_role:forget(),
            sql_session_checks(St);'
  # 便 P1b:同期の受け手の無い wait_primary を書けると読む(SQL の確かめは synchronous_standby_names が空なら書けない)
  'role-wait-primary-writable@@dleam_role.erl@@writable_state(<<"apply_settings">>) -> true;@@writable_state(<<"apply_settings">>) -> true;
writable_state(<<"wait_primary">>) -> true;'
  # 柏木 P1b ゲート 2 P2:同期の受け手の無い primary(single・wait_primary)を「書けない」と読む(replication の session まで 57P03。
  # SQL の確かめは replication では pg_is_in_recovery() だけを見て通す)
  'role-unsynced-as-not-writable@@dleam_role.erl@@            {false, true} -> unsynced;@@            {false, true} -> not_writable;'
  'ws-role-unsynced-repl-refused@@dleam_ws.erl@@        unsynced when Repl ->
            {ok, unguarded};@@        unsynced when false ->
            {ok, unguarded};'
  # 同:同期の受け手の無い primary の普通の session を SQL の確かめに回す(確かめが「書ける」と答えれば通す)
  'http-role-unsynced-to-sql@@dleam_exec.erl@@        unsynced ->
            dleam_role:forget(),
            not_writable;@@        unsynced ->
            sql;'
  'ws-role-unsynced-to-sql@@dleam_ws.erl@@        unsynced ->
            dleam_role:forget(),
            dleam_probe:probe_now(),@@        unsynced ->
            sql_session_checks(St);
        unsynced_ ->
            dleam_role:forget(),
            dleam_probe:probe_now(),'
  # 便 P1d:覚えた値の期限を見ない(期限が来ても背景の確かめを流さない。P1 のゲート所見 P1-1 の形)
  'role-ttl-ignored@@dleam_role.erl@@        [{_, _, At}] -> Now - At >= Ttl;@@        [{_, _, At}] -> _ = {At, Now, Ttl}, false;'
  # 便 P1d:期限を待たず開けのたびに背景の確かめを流す
  'role-ttl-every-open@@dleam_role.erl@@        [{_, _, At}] -> Now - At >= Ttl;@@        [{_, _, At}] -> _ = {At, Now, Ttl}, true;'
  # 便 P1d:客の開けが背景の確かめの結果を待つ(詰まった確かめに開けが並ぶ)
  'role-refresh-waits@@dleam_role.erl@@            _ = spawn(fun() -> run_refresh(Database, Refresh) end),@@            run_refresh(Database, Refresh),'
  # 便 P1d:同じ database に背景の確かめを並べて流す(席を取らない)
  'role-refresh-no-lock@@dleam_role.erl@@    try ets:insert_new(?TAB, {{refreshing, Database}, started, now_ms()}) of@@    try (ets:insert(?TAB, {{refreshing, Database}, started, now_ms()}) orelse true) of'
  # 便 P1d:背景の確かめが「書けない」「誤り」を返しても覚えた値を捨てない
  'role-refresh-keeps-on-failure@@dleam_role.erl@@apply_refresh(Database, _) ->
    drop(Database).@@apply_refresh(_Database, _) ->
    dropped.'
  # 便 P1d:PG の起動の印が替わっても他の database の値を捨てない
  'role-start-mark-ignored@@dleam_role.erl@@Before =/= Start andalso forget(),@@Before =/= Start andalso false andalso forget(),'
  # 便 P1d(柏木 ゲート 2 の P2):背景の確かめが patch の行の無い(NULL)答えを「分からない」として、覚えた patch の true を残す
  'role-refresh-null-protect-kept@@dleam_role.erl@@            put_known(patch, Protect =:= <<"on">>),@@            is_binary(Protect) andalso put_known(patch, Protect =:= <<"on">>),'
  # 便 P1d:HTTP の口が期限の来た値で背景の確かめを起こさない
  'http-role-no-refresh@@dleam_exec.erl@@            case dleam_role:lookup_mode(Database, fun() -> refresh_check(Database, Role, Password) end) of@@            case dleam_role:known_mode(Database) of'
  # 便 P1d:/v2 が期限の来た値で背景の確かめを起こさない
  'ws-role-no-refresh@@dleam_ws.erl@@            case dleam_role:lookup(Db, fun() -> refresh_check(St) end) of
                {Mode, Patch} -> patch_checked(Patch, Mode);
                undefined -> sql_session_checks(St)
            end;@@            case {dleam_role:known_mode(Db), dleam_role:known_patch()} of
                {Mode, Patch} when Mode =/= undefined, is_boolean(Patch) -> patch_checked(Patch, Mode);
                _ -> sql_session_checks(St)
            end;'
  # 便 P1d(P1b のゲート所見 P1-3):役の口の時間切れで no_answer でなく「書けない」と返す
  'role-ask-timeout-not-writable@@dleam_role.erl@@        erlang:demonitor(MRef, [flush]),
        no_answer
    end.@@        erlang:demonitor(MRef, [flush]),
        not_writable
    end.'
  # 同:役の口に時間切れを置かない(file の読みが返らないと開けも返らない)
  # 同:詰まった読みが残っていても新しい読みを起こす(詰まりのたびに thread を 1 本ずつ失う)
  'role-ask-no-single-flight@@dleam_role.erl@@        true -> no_answer;
        false -> ask_read(Path)@@        true -> ask_read(Path);
        false -> ask_read(Path)'
  'role-ask-no-timeout@@dleam_role.erl@@    after ?ASK_MS ->@@    after infinity ->'
  # formatter が {形, 引数} を展開しない(logging_ffi の今までの形)
  'logfmt-no-expand@@dleam_logfmt.erl@@format(#{msg := {Format, Args}} = Event, Conf) when is_list(Args),@@format(#{msg := {Format, Args}} = Event, Conf) when false, is_list(Args),'
  # 入れる formatter を替えない
  'logfmt-not-installed@@dleam_logfmt.erl@@    ok = logger:update_handler_config(default, formatter, {?MODULE, maybe_map(Conf)}),@@    _ = maybe_map(Conf),'
)

# 狙いの項(壊しごとに落ちるべき試しの名の正規表現)
declare -A target=(
  [no-retry]='retries_57p03_until_the_core_is_up_test_|retries_53300_until_a_seat_frees_test_|concurrent_opens_stay_within_the_budget_test_'
  [http-57p03-not-retried]='http_retries_57p03_on_a_new_connection_test_'
  [http-check-error-folded]='http_check_57014_is_returned_as_57014_test_'
  [ws-check-error-folded]='ws_check_57014_is_returned_as_57014_test_'
  [http-check-unreachable-as-pg]='http_check_unreachable_code_is_unavailable_test_'
  [ws-check-unreachable-as-pg]='ws_check_unreachable_code_is_57p03_test_'
  [with-conn-check-as-pg]='with_conn_check_57014_is_unavailable_test_'
  [http-role-to-sql]='http_role_writable_skips_a_stalled_check_test_'
  [ws-role-to-sql]='ws_role_writable_skips_a_stalled_check_test_'
  [http-role-not-writable-ignored]='http_role_not_writable_is_unavailable_test_'
  [ws-role-not-writable-ignored]='ws_role_not_writable_is_57p03_test_'
  [role-wait-primary-writable]='role_states_test'
  [role-unsynced-as-not-writable]='role_answers_test|role_unsynced_passes_replication_only_test_'
  [ws-role-unsynced-repl-refused]='role_unsynced_passes_replication_only_test_'
  [http-role-unsynced-to-sql]='role_unsynced_passes_replication_only_test_'
  [ws-role-unsynced-to-sql]='role_unsynced_passes_replication_only_test_'
  [role-ttl-ignored]='http_ttl_refreshes_in_the_background_without_making_the_open_wait_test_|ws_ttl_replaces_the_mode_after_the_expiry_test_|ws_ttl_a_stalled_refresh_does_not_stop_the_opens_test_|ws_ttl_a_refresh_that_fails_drops_the_values_test_|ws_ttl_a_changed_start_mark_drops_the_other_values_test_'
  [role-ttl-every-open]='http_ttl_refreshes_in_the_background_without_making_the_open_wait_test_|ws_ttl_replaces_the_mode_after_the_expiry_test_'
  [role-refresh-waits]='http_ttl_refreshes_in_the_background_without_making_the_open_wait_test_|ws_ttl_a_stalled_refresh_does_not_stop_the_opens_test_'
  [role-refresh-no-lock]='http_ttl_refreshes_in_the_background_without_making_the_open_wait_test_|ws_ttl_a_stalled_refresh_does_not_stop_the_opens_test_'
  [role-refresh-keeps-on-failure]='ws_ttl_a_refresh_that_fails_drops_the_values_test_'
  [role-start-mark-ignored]='ws_ttl_a_changed_start_mark_drops_the_other_values_test_'
  [role-refresh-null-protect-kept]='ws_ttl_a_refresh_without_the_patch_row_drops_the_patch_test_'
  [http-role-no-refresh]='http_ttl_refreshes_in_the_background_without_making_the_open_wait_test_'
  [ws-role-no-refresh]='ws_ttl_replaces_the_mode_after_the_expiry_test_|ws_ttl_a_stalled_refresh_does_not_stop_the_opens_test_|ws_ttl_a_refresh_that_fails_drops_the_values_test_|ws_ttl_a_changed_start_mark_drops_the_other_values_test_'
  [role-ask-timeout-not-writable]='role_ask_times_out_on_a_file_that_does_not_answer_test_'
  [role-ask-no-single-flight]='role_ask_times_out_on_a_file_that_does_not_answer_test_'
  [role-ask-no-timeout]='role_ask_times_out_on_a_file_that_does_not_answer_test_'
  [retry-forever]='gives_up_after_the_window_test_'
  [give-up-other]='gives_up_after_the_window_test_'
  [retry-all-refusals]='does_not_retry_other_refusals_test_'
  [logfmt-no-expand]='format_and_args_are_expanded_test'
  [logfmt-not-installed]='install_swaps_the_default_handler_formatter_test'
)
# eunit の verbose の log から、印($2 = failed か timed out)の付いた試しの名(一意、空白区切り)。印は試しの始まりの行
# (`  <module>[:行]: <名>...`)の後に、間に試しの出力を挟んで来るので、最後に始まった試しの名を拾う。
# 落ちたと数えるのは *failed*(assert)だけ。*timed out* は別に出し、狙いの項に当たっても KILLED にしない(便 K2br2)
marked_tests() { awk -v mark="*$2*" '/^  (dleam_open_retry_test|dleam_logfmt_test)(:[0-9]+)?: / { cur = ""; if (match($0, /[a-z0-9_]+_test_?(\/|\.\.\.)/)) { cur = substr($0, RSTART, RLENGTH); sub(/(\/|\.\.\.)$/, "", cur) } }
    index($0, mark) { if (cur != "") print cur }' "$1" | sort -u | tr '\n' ' '; }
failed_tests() { marked_tests "$1" failed; }

eunit() { # $1 = log
  ( cd "$front" && gleam build > "$out/$1.build.txt" 2>&1 ) || { echo "BUILD_FAIL"; return 0; }
  ( cd "$front" && erl -noshell -pa build/dev/erlang/*/ebin -eval '
      R = eunit:test([dleam_open_retry_test, dleam_logfmt_test], [verbose]),
      io:format("EUNIT_RESULT ~p~n", [R]), halt(case R of ok -> 0; _ -> 1 end).' > "$out/$1.txt" 2>&1 )
  local rc=$?
  echo "rc=$rc $(grep -E 'All [0-9]+ tests passed|Failed: [0-9]+' "$out/$1.txt" | tail -n1)"
}

echo "base: $(eunit base)"
grep -q 'All [0-9]* tests passed' "$out/base.txt" || { echo "STOP: 直しの入った src で dleam_open_retry_test・dleam_logfmt_test が通らない($out/base.txt)"; exit 3; }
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
