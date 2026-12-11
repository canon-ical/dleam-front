#!/usr/bin/env bash
# 便 D2a(契約 2026-12-04_01 r3、設計 39 `ddl-route.v0.md` の (9)「D2a の試験」)の「壊した build で落ちること」:DDL は文の種類で接続を選ぶ(前段、/sql)。
#
#   ddl-route-mutants.sh [名の正規表現]
#
# 守りを 1 つずつ抜いた src で gleam build し、狙いの module の eunit が狙いの試しで落ちることを見る。落ちなければ MISSED で、最後に非 0。
# 元の字が src にちょうど 1 回ある物だけを替える(当たらなければ NOMATCH で非 0)。src は終わりに元へ戻す(trap)。
# 試しの module は 4 つ:dleam_sqlkind_test(頭の語・文の区切り)・dleam_ddl_route_test(素の PG の台。DLEAM_TEST_PG_BIN、既定 /usr/lib/postgresql/18/bin。
# 無ければ route の壊しは MISSED)・dleam_ddl_verdict_test(Gleam の誤りの分け)・dleam_ddl_test(締め切り・接続先の値)。
# 壊しの表の形:`名@@ファイル(src/ の下)@@元の字@@替えの字`。狙いの試しは表の外の declare -A target、流す module は declare -A mods。
# 試しは母艦で流さない(役員 11-28)。binbox の台で(route の module は一時の Postgres を 2 つ立てる ── 十数秒)。
set -uo pipefail
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
front=$(cd "$here/../.." && pwd)
only=${1:-.}
out=${D2A_OUT:-$front/.ci/ddl-route-mutants}; rm -rf "$out"; mkdir -p "$out"
backup=$(mktemp -d); mkdir -p "$backup/dleam"; cp "$front"/src/*.erl "$backup/"; cp "$front/src/dleam/server.gleam" "$backup/dleam/"
restore() { cp "$backup"/*.erl "$front/src/"; cp "$backup/dleam/server.gleam" "$front/src/dleam/server.gleam"; }
trap restore EXIT
. "$here/mutants-lib.sh"

# 名@@ファイル@@元@@替え
mutants=(
  # ---- 頭の語・文の区切り(dleam_sqlkind)
  # CREATE TEMP を DDL と読む(一時の表の一括の書きが DDL の接続の 1 本に並ぶ)
  'create-temp-is-ddl@@dleam_sqlkind.erl@@    case create_temp(Rest) of
        true -> dml;
        false -> ddl
    end;@@    case create_temp(Rest) of
        true -> ddl;
        false -> ddl
    end;'
  # DROP を DDL と読む(一時の表かが見えない語は、核に任せる)
  'drop-is-ddl@@dleam_sqlkind.erl@@                     W =:= <<"reassign">> ->
    ddl;@@                     W =:= <<"reassign">>; W =:= <<"drop">> ->
    ddl;'
  # ドル引用の中の `;` で区切る
  'dollar-quote-off@@dleam_sqlkind.erl@@        <<"$", Tail/binary>> when not Prev ->@@        <<"$", Tail/binary>> when false andalso not Prev ->'
  # E'…' の `\` の逃げを見ない(`E'\\'';'` で閉じる)
  'e-string-escape-off@@dleam_sqlkind.erl@@skip_to(Whole, Pos, quote_end(Tail, $'"'"', true)), false, Acc);@@skip_to(Whole, Pos, quote_end(Tail, $'"'"', false)), false, Acc);'
  # 入れ子の /* */ を入れ子と読まない
  'nested-comment-flat@@dleam_sqlkind.erl@@block_end(<<"/*", Rest/binary>>, D) -> block_end(Rest, D + 1);@@block_end(<<"/*", Rest/binary>>, D) -> block_end(Rest, D);'
  # 単引用の中の `;` で区切る
  'single-quote-off@@dleam_sqlkind.erl@@        <<"'"'"'", Tail/binary>> ->
            scan(@@        <<"'"'"'", Tail/binary>> when false ->
            scan('
  # 頭の語の前の comment を飛ばさない(`/* x */ create …` を確かでない語と読む)
  'head-block-comment-kept@@dleam_sqlkind.erl@@skip_blank(<<"/*", Rest/binary>>) ->
    skip_blank(block_end(Rest, 1));@@skip_blank(<<"/*", Rest/binary>>) ->
    <<"/*", Rest/binary>>;'
  # ---- /sql の決め方(dleam_exec)
  # 確かな DDL と DML が同じ要求にあれば 400(v0 の「混ざりで断る」を戻す)
  'mixed-is-400@@dleam_exec.erl@@            ddl ->
                on_lane(ddl, Database, Role, Password, Statements, Begin);@@            ddl ->
                case lists:any(fun({S, _}) -> dleam_sqlkind:kind(S) =:= dml end, Statements) of
                    true -> {error, {postgres, {pg_error, <<"mixed">>, <<"25001">>, none, none, none, none, none, <<"ERROR">>, none, none, none, none, none, none, none, none, none}}};
                    false -> on_lane(ddl, Database, Role, Password, Statements, Begin)
                end;'
  # 接続を役の名で選ぶ(DDL の role なら DDL の接続)
  'lane-by-role@@dleam_exec.erl@@        case lane_of(Statements) of
            ddl ->@@        case (case dleam_ddl:is_role(Database, Role) of true -> ddl; false -> lane_of(Statements) end) of
            ddl ->'
  # E2 を流し直さない(丸ごと 400)。E2 でない誤りは今のまま(前の形は true と false の枝を入れ替え、E2 でない誤りまで流し直していた ── ゲート 2 の P2)
  'no-rerun@@dleam_exec.erl@@                        case is_ddl_join(PgError) of@@                        case is_ddl_join(PgError) andalso is_ddl_join(none) of'
  # 流し直しの前に 1 度目の数え(S_END・文の数ほか)を戻さない(流し直しの途中の kill でプールが終わりを待たない・statements_done が二重)
  'rerun-keeps-counters@@dleam_exec.erl@@                                reset_for_rerun(),@@                                ok,'
  # どの誤りも E2 と読んで流し直す(上限の誤りも 2 度走る)
  'rerun-on-any-error@@dleam_exec.erl@@        {Message, <<"25001">>} when is_binary(Message) ->
            binary:longest_common_prefix([Message, Marker]) =:= byte_size(Marker);@@        {Message, _} when is_binary(Message) ->
            _ = {Message, Marker}, true;'
  # DDL の role を核の台でも断る(role で選ぶ)
  'ddl-role-refused-on-core@@dleam_exec.erl@@ andalso dleam_engine:get() =:= pg
         andalso not dleam_hold:test_ddl_allowed() of@@
         andalso not dleam_hold:test_ddl_allowed() of'
  # 流れた接続の種類を記録に書かない
  'lane-not-recorded@@dleam_exec.erl@@    meter_put(?S_LANE, lane_code(Lane)),@@    _ = lane_code(Lane),'
  # DDL の接続の記録を dml と書く
  'lane-code-swapped@@dleam_exec.erl@@lane_code(ddl) -> 2.@@lane_code(ddl) -> 1.'
  # ---- 接続の数(dleam_pool・dleam_third)
  # DDL の取引を DML の池({Db, app})から借りる
  'ddl-uses-dml-pool@@dleam_pool.erl@@lane_key(Database, ddl) -> {Database, ddl};@@lane_key(Database, ddl) -> {Database, app};'
  # DML の取引も DDL の接続の枠を取る
  'dml-takes-ddl-slot@@dleam_third.erl@@with_ddl(_Database, _Lane, Fun) ->
    Fun().@@with_ddl(Database, _Lane, Fun) ->
    with_ddl(Database, ddl, Fun).'
  # DDL の接続の枠を出口の 3 本目の枠({third, Db})に戻す
  'ddl-slot-is-exit-slot@@dleam_third.erl@@    Key = ddl_conn_key(Database),
    case acquire_sync(Key, conn, WaitMs) of@@    Key = Database,
    case acquire_sync(Key, ddl, WaitMs) of'
  # DDL の接続の startup に `_dleam.lane=ddl` を足さない
  'no-lane-startup@@dleam_ddl.erl@@    [0, "_dleam.lane", 0, "ddl"].@@    [].'
  # 締め切りを DDL の接続でも延ばさない
  'no-extra-deadline@@dleam_ddl.erl@@deadline_extra_ms(ddl) ->
    case conf() of
        #{deadline_ms := D, base_deadline_ms := B} -> max(0, D - B);@@deadline_extra_ms(ddl) ->
    case conf() of
        #{deadline_ms := D, base_deadline_ms := B} -> max(0, D - D - B);'
  # DDL を含まない要求まで締め切りを延ばす
  'extra-deadline-always@@dleam_ffi.erl@@    case lists:any(fun dleam_sqlkind:has_ddl/1, Sqls) of
        true -> dleam_ddl:deadline_extra_ms(ddl);@@    case lists:any(fun dleam_sqlkind:has_ddl/1, Sqls) orelse true of
        true -> dleam_ddl:deadline_extra_ms(ddl);'
  # ---- 誤りの分け(server.gleam)
  # 列の待ち切れの文言の照らしを外す
  'lane-marker-off@@dleam/server.gleam@@const ddl_lane_marker = "the cluster'"'"'s DDL lane is busy"@@const ddl_lane_marker = "the cluster'"'"'s DDL lane is busy.off"'
  # 53000 を全部列の待ち切れと読む
  'lane-any-53000@@dleam/server.gleam@@  error.code == "53000" && string.starts_with(error.message, ddl_lane_marker)@@  error.code == "53000"'
  # 列の待ち切れを 400 で返す(上限と同じに数える)
  'lane-as-400@@dleam/server.gleam@@  Outcome(
    503,
    [#("retry-after", "60")],
    neon.render_front_error(
      "dleam: database busy@@  Outcome(
    400,
    [#("retry-after", "60")],
    neon.render_front_error(
      "dleam: database busy'
  # 列の待ち切れを送り直せないと書く
  'lane-not-retryable@@dleam/server.gleam@@      "",
      True,
    ),
    Verdict("busy", "53000", "ddl_lane", []),@@      "",
      False,
    ),
    Verdict("busy", "53000", "ddl_lane", []),'
  # 列の待ち切れを limit に数える
  'lane-as-limit@@dleam/server.gleam@@        True, _ -> Verdict("busy", "53000", "ddl_lane", [])@@        True, _ -> Verdict("limit", "53000", "ddl_lane", [])'
  # (便 D2b)一括の列の待ち切れの文言の照らしを外す
  'bulk-marker-off@@dleam/server.gleam@@const bulk_lane_marker = "the cluster'"'"'s bulk copy lane is busy"@@const bulk_lane_marker = "the cluster'"'"'s bulk copy lane is busy.off"'
  # (便 D2b)一括の列の待ち切れを DDL の列と同じ ddl_lane に数える
  'bulk-as-ddl-lane@@dleam/server.gleam@@        _, True -> Verdict("busy", "53000", "bulk_lane", [])@@        _, True -> Verdict("busy", "53000", "ddl_lane", [])'
  # (便 X7)同じ DB の DDL の間の DML の断りの照らしを外す(400 の pg_error に落ちる)
  'running-marker-off@@dleam/server.gleam@@const ddl_running_marker = "dleam: database busy: this database is running DDL"@@const ddl_running_marker = "dleam: database busy: this database is running DDL.off"'
  # E2 の文言の照らしを外す
  'e2-marker-off@@dleam/server.gleam@@const ddl_join_marker = "DDL cannot join a transaction"@@const ddl_join_marker = "DDL cannot join a transaction.off"'
  # E2 を pg_error に数える(ddl_after_data に分けない)
  'e2-as-pg-error@@dleam/server.gleam@@        True -> limit("25001", "ddl_after_data")@@        True -> Verdict("pg_error", "25001", "", [])'
)

# 流す module(空白区切り)
declare -A mods=(
  [create-temp-is-ddl]='sqlkind' [drop-is-ddl]='sqlkind' [dollar-quote-off]='sqlkind' [e-string-escape-off]='sqlkind'
  [nested-comment-flat]='sqlkind' [single-quote-off]='sqlkind' [head-block-comment-kept]='sqlkind'
  [mixed-is-400]='route' [lane-by-role]='route' [no-rerun]='route' [rerun-keeps-counters]='route' [rerun-on-any-error]='route'
  [ddl-role-refused-on-core]='route'
  [lane-not-recorded]='route' [lane-code-swapped]='route' [ddl-uses-dml-pool]='route' [dml-takes-ddl-slot]='route'
  [ddl-slot-is-exit-slot]='route' [no-lane-startup]='route'
  [no-extra-deadline]='ddl' [extra-deadline-always]='ddl'
  [lane-marker-off]='verdict' [lane-any-53000]='verdict' [lane-as-400]='verdict' [lane-not-retryable]='verdict' [lane-as-limit]='verdict'
  [e2-marker-off]='verdict' [e2-as-pg-error]='verdict'
  [bulk-marker-off]='verdict' [bulk-as-ddl-lane]='verdict'
  [running-marker-off]='verdict'
)

# 狙いの試し(壊しごとに落ちるべき試しの名の正規表現)。壊した性質を直に照らす試しを全部並べる(ゲート 2:lane の記録・DDL の startup・池の取り違えは、
# lane・E2 を照らす route の試しが全部落ちる。表の外の FAIL は試しの間の持ち越し〈lock・枠〉の印で、route の試しは drain_runs/0 で後始末する)。route の試しは `(名)` の名、ほかは eunit の項の名
declare -A target=(
  [create-temp-is-ddl]='create_temp_is_dml_test_'
  [drop-is-ddl]='unsure_words_are_left_to_the_core_test_|statement_kinds_test_'
  [dollar-quote-off]='split_does_not_cut_inside_quotes_and_comments_test_|split_boundaries_are_never_inside_quotes_property_test|split_trailing_semicolon_property_test|statement_kinds_test_'
  [e-string-escape-off]='split_does_not_cut_inside_quotes_and_comments_test_|split_boundaries_are_never_inside_quotes_property_test|split_trailing_semicolon_property_test'
  [nested-comment-flat]='head_skips_blank_and_comments_test_|split_does_not_cut_inside_quotes_and_comments_test_|split_boundaries_are_never_inside_quotes_property_test|split_trailing_semicolon_property_test'
  [single-quote-off]='split_does_not_cut_inside_quotes_and_comments_test_|split_boundaries_are_never_inside_quotes_property_test|split_trailing_semicolon_property_test|statement_kinds_test_|quoted_words_are_not_heads_test_'
  [head-block-comment-kept]='head_skips_blank_and_comments_test_|create_temp_is_dml_test_|split_basic_test_'
  [mixed-is-400]='ddl_and_dml_pass_in_both_orders|limits_on_dml_in_a_ddl_transaction_are_not_rerun|lane_is_chosen_by_the_statement_kind'
  [lane-by-role]='ddl_role_is_ordinary_on_a_core_engine'
  [no-rerun]='e2_reruns_the_whole_request_on_the_ddl_connection|rerun_is_in_flight_until_its_end|a_second_e2_is_a_400_not_a_third_run'
  [rerun-keeps-counters]='e2_reruns_the_whole_request_on_the_ddl_connection|rerun_is_in_flight_until_its_end'
  [rerun-on-any-error]='limits_on_dml_in_a_ddl_transaction_are_not_rerun|other_errors_are_not_rerun|is_ddl_join_test'
  [ddl-role-refused-on-core]='ddl_role_is_ordinary_on_a_core_engine'
  [lane-not-recorded]='ddl_and_dml_pass_in_both_orders|limits_on_dml_in_a_ddl_transaction_are_not_rerun|lane_is_chosen_by_the_statement_kind|ddl_does_not_take_the_dml_slots|e2_reruns_the_whole_request_on_the_ddl_connection|rerun_is_in_flight_until_its_end|a_second_e2_is_a_400_not_a_third_run|other_errors_are_not_rerun|one_ddl_connection_per_tenant|ddl_connection_is_separate_from_the_exit_slots|ddl_role_is_ordinary_on_a_core_engine'
  [lane-code-swapped]='ddl_and_dml_pass_in_both_orders|limits_on_dml_in_a_ddl_transaction_are_not_rerun|lane_is_chosen_by_the_statement_kind|ddl_does_not_take_the_dml_slots|e2_reruns_the_whole_request_on_the_ddl_connection|rerun_is_in_flight_until_its_end|a_second_e2_is_a_400_not_a_third_run|other_errors_are_not_rerun|one_ddl_connection_per_tenant|ddl_connection_is_separate_from_the_exit_slots|ddl_role_is_ordinary_on_a_core_engine'
  [ddl-uses-dml-pool]='ddl_does_not_take_the_dml_slots|lane_is_chosen_by_the_statement_kind|e2_reruns_the_whole_request_on_the_ddl_connection|rerun_is_in_flight_until_its_end|ddl_role_is_ordinary_on_a_core_engine'
  [dml-takes-ddl-slot]='ddl_does_not_take_the_dml_slots'
  [ddl-slot-is-exit-slot]='ddl_connection_is_separate_from_the_exit_slots'
  [no-lane-startup]='ddl_and_dml_pass_in_both_orders|limits_on_dml_in_a_ddl_transaction_are_not_rerun|lane_is_chosen_by_the_statement_kind|ddl_does_not_take_the_dml_slots|e2_reruns_the_whole_request_on_the_ddl_connection|rerun_is_in_flight_until_its_end|a_second_e2_is_a_400_not_a_third_run|other_errors_are_not_rerun|one_ddl_connection_per_tenant|ddl_connection_is_separate_from_the_exit_slots|ddl_role_is_ordinary_on_a_core_engine'
  [no-extra-deadline]='ddl_lane_values_test|ddl_extra_ms_follows_the_statement_kind_test'
  [extra-deadline-always]='ddl_extra_ms_follows_the_statement_kind_test'
  [lane-marker-off]='ddl_lane_timeout_is_a_503_busy_test|markers_need_both_code_and_message_test|ddl_lane_timeout_is_not_a_limit_verdict_test|bulk_and_ddl_lanes_stay_apart_test'
  [lane-any-53000]='other_53000_stays_a_400_test|markers_need_both_code_and_message_test|bulk_lane_timeout_is_a_busy_verdict_test'
  [lane-as-400]='ddl_lane_timeout_is_a_503_busy_test'
  [lane-not-retryable]='ddl_lane_timeout_is_a_503_busy_test'
  [lane-as-limit]='ddl_lane_timeout_is_not_a_limit_verdict_test'
  [e2-marker-off]='e2_on_the_ddl_connection_is_a_400_test|markers_need_both_code_and_message_test'
  [e2-as-pg-error]='e2_on_the_ddl_connection_is_a_400_test'
  [bulk-marker-off]='bulk_lane_timeout_is_a_busy_verdict_test|bulk_and_ddl_lanes_stay_apart_test'
  [bulk-as-ddl-lane]='bulk_lane_timeout_is_a_busy_verdict_test|bulk_and_ddl_lanes_stay_apart_test'
  [running-marker-off]='ddl_running_is_a_503_busy_test|ddl_running_matches_on_the_head_test|ddl_running_and_ddl_lane_stay_apart_test'
)

# route の module は試しが (名) の形で出る。落ちた試しの名(一意、空白区切り)
route_failed() { # $1 = log
  { sed -n 's/^  dleam_ddl_route_test: .* (\([a-z0-9_]*\))\.\.\..*\*failed\*.*$/\1/p' "$1"
    sed -n 's/^  dleam_ddl_route_test: \([a-z0-9_]*\)\.\.\..*\*failed\*.*$/\1/p' "$1"; } | sort -u | tr '\n' ' '
}

eunit() { # $1 = log、$2 = module の組(sqlkind | route | verdict | ddl)
  local mods_erl
  case $2 in
    sqlkind) mods_erl='dleam_sqlkind_test' ;;
    route) mods_erl='dleam_ddl_route_test' ;;
    verdict) mods_erl='dleam_ddl_verdict_test' ;;
    ddl) mods_erl='dleam_ddl_test' ;;
  esac
  ( cd "$front" && gleam build > "$out/$1.build.txt" 2>&1 ) || { echo "BUILD_FAIL"; return 0; }
  ( cd "$front" && timeout 300 erl -noshell -pa build/dev/erlang/*/ebin -eval "
      R = eunit:test([$mods_erl], [verbose]),
      io:format(\"EUNIT_RESULT ~p~n\", [R]), halt(case R of ok -> 0; _ -> 1 end)." > "$out/$1.txt" 2>&1 )
  local rc=$?
  echo "rc=$rc $(grep -E 'All [0-9]+ tests passed|Failed: [0-9]+' "$out/$1.txt" | tail -n1)"
}

failed_names() { # $1 = log、$2 = 組
  case $2 in
    sqlkind) mut_failed_tests "$1" dleam_sqlkind_test ;;
    route) route_failed "$1" ;;
    verdict) mut_failed_tests "$1" dleam_ddl_verdict_test ;;
    ddl) mut_failed_tests "$1" dleam_ddl_test ;;
  esac
}

for set in sqlkind route verdict ddl; do
  r=$(eunit "base-$set" "$set")
  echo "base $set: $r"
  grep -qE 'All [0-9]+ tests passed' "$out/base-$set.txt" || { echo "STOP: 直しの入った src で $set の試しが通らない($out/base-$set.txt)"; exit 3; }
done
bad=0
for m in "${mutants[@]}"; do
  name=${m%%@@*}; rest=${m#*@@}; file=${rest%%@@*}; rest=${rest#*@@}; from=${rest%%@@*}; to=${rest#*@@}
  [[ $name =~ $only ]] || continue
  restore
  n=$(FROM=$from python3 -I -c 'import os,sys; print(open(sys.argv[1]).read().count(os.environ["FROM"]))' "$front/src/$file")
  if [ "$n" != 1 ]; then echo "NOMATCH $name ($n)"; bad=1; continue; fi
  FROM=$from TO=$to python3 -I -c 'import os,sys; p=sys.argv[1]; s=open(p).read(); open(p,"w").write(s.replace(os.environ["FROM"], os.environ["TO"]))' "$front/src/$file"
  set=${mods[$name]}
  r=$(eunit "mut-$name" "$set")
  mut_judge "$name" "$r" "$(failed_names "$out/mut-$name.txt" "$set")" "${target[$name]:-}" || bad=1
done
restore
( cd "$front" && gleam build > "$out/restore.build.txt" 2>&1 )
exit $bad
