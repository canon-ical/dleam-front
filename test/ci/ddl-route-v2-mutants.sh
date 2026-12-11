#!/usr/bin/env bash
# 便 D2b(設計 39 `ddl-route.v0.md` の (9)「D2b の試験」)の「壊した build で落ちること」:/v2・TCP の借りる先・移しと照らし・25P02・
# DDL の接続の取引の時計・`_dleam.lane`、/sql の流し直しの締め切り(P1-1)。
#
#   ddl-route-v2-mutants.sh [名の正規表現]     前提:cluster.sh up 済み(台 a と前段)。ポートと作業の dir は DLEAM_CI_PORT_BASE・DLEAM_CI_DIR
#
# 壊しを 1 つずつ入れた src で gleam export erlang-shipment し、試験の build(run.sh の ws-test-build と同じ)を作って DLEAM_CI_SHIPMENT で
# 段 ddl_route_v2.sh を丸ごと流す(狙いの外の試しが落ちないことも見る)。判定:
#   KILLED  狙いの試しが落ち、狙いの外の試しは 1 つも落ちていない
#   WRONG   狙いの外の試しが落ちた(壊しが別の所を壊している、または狙いの表が古い)・狙いの試しが落ちていない
#   MISSED  何も落ちない      BROKEN  元の字が src に 1 回でない(NOMATCH)・build が通らない
# 試しの名は `ok   <番>. …` / `FAIL <番>. …` の <番>(1[tls]・1[ws]・2〜7・7b・8・9・9b・10・11・P1-1)。src は終わりに元へ戻す(trap)。まず壊さない build で通ることを見る(base)。
set -uo pipefail
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
front=$(cd "$here/../.." && pwd)
export DLEAM_CI_DIR=${DLEAM_CI_DIR:-$front/.ci}
only=${1:-.}
out=${D2B_OUT:-$DLEAM_CI_DIR/ddl-route-v2-mutants}; mkdir -p "$out"
backup=$(mktemp -d); cp -r "$front/src" "$backup/"
restore() { rm -rf "$front/src"; cp -r "$backup/src" "$front/src"; }
trap restore EXIT

# 名@@ファイル(src/ の下)@@元@@替え
mutants=(
  # (2) 4:移しで覚えた往復を流し直さない(移しは全部 E2)
  'ws-replay-off@@dleam_ws.erl@@        {#{over := false, rts := Rts}, _} ->
            St1 = settle(St0),@@        {#{over := false, rts := Rts}, _} when false ->
            St1 = settle(St0),'
  # (2) 4:照らしの hash を見ない(SELECT now() の取引も移る)
  'ws-compare-loose@@dleam_ws.erl@@            case N1 =:= EL andalso crypto:hash_final(H1) =:= EH of@@            case N1 =:= EL of'
  # (2) 1:前段が頭の語で DDL を見ない(全部 DML の接続へ。核の E2 で初めて移す)
  'ws-head-word-off@@dleam_ws.erl@@               _ -> case round_trip_has_ddl(Type, Whole, St) of true -> ddl; false -> dml end@@               _ -> case round_trip_has_ddl(Type, Whole, St) of true -> dml; false -> dml end'
  # (2) 5:覚えの byte の上限を見ない
  'ws-rec-no-cap@@dleam_ws.erl@@    case B1 > Max orelse Committed of@@    case Committed of'
  # (2) 6:照らしが揃わない取引の続く往復を 25P02 にしない(ReadyForQuery E だけ)
  'ws-no-25p02@@dleam_ws.erl@@        false -> client_messages(out(St, [in_failed_tx(), <<$Z, 5:32, $E>>]))@@        false -> client_messages(out(St, [<<$Z, 5:32, $E>>]))'
  # (2) 7:DDL の接続の取引も DML の締め切り
  'ws-ddl-clock-off@@dleam_ws.erl@@        #{deadline_ms := D} -> D;
        _ -> maps:get(tx_deadline_ms, Conf)
    end;@@        #{deadline_ms := D} -> D - D + maps:get(tx_deadline_ms, Conf);
        _ -> maps:get(tx_deadline_ms, Conf)
    end;'
  # (2) 8:/v2・TCP の DDL の接続の startup に `_dleam.lane=ddl` を載せない
  'lane-ddl-startup-off@@dleam_hold.erl@@startup_extra(lane_ddl) -> [<<"_dleam.lane">>, 0, <<"ddl">>, 0];@@startup_extra(lane_ddl) -> [];'
  # (2) 8:出口の walsender の接続に `_dleam.lane=exit` を載せない
  'lane-exit-startup-off@@dleam_hold.erl@@startup_extra(true) -> [<<"_dleam.hold">>, 0, <<"1">>, 0, <<"_dleam.lane">>, 0, <<"exit">>, 0];@@startup_extra(true) -> [<<"_dleam.hold">>, 0, <<"1">>, 0];'
  # (2) 8:client の options の `-c _dleam.lane` を断らない
  'reserved-option-off@@dleam_ws.erl@@        <<"_dleam.", _/binary>> -> true;
        _ -> false@@        <<"_dleam.", _/binary>> -> false;
        _ -> false'
  # (5) DDL の role の TCP の session を出口の枠で数える({ddl, Db} でない)
  'ddl-tcp-on-exit-key@@dleam_ws.erl@@              ddl -> dleam_third:ddl_conn_key(Db);
              _ -> Db@@              ddl -> Db;
              _ -> Db'
  # (2) 6:DDL の接続の取引の尾で session の statement_timeout を持ち越さない(柏木 gate2 P2)
  'ws-st-carry-off@@dleam_ws.erl@@                          _ -> GucList0 ++ kept_statement_timeout(St)@@                          _ -> GucList0'
  # (5) 往復の頭の DDL の借りの断りを DML の池と同じ文言にする(柏木 gate2 P2)
  'ws-head-busy-text@@dleam_ws.erl@@                       ddl -> element(2, lease_refusal(busy));@@                       ddl -> <<"dleam: tenant is busy (concurrency limit reached)">>;'
  # (5) 移しの借りの断りを上限(limit・ddl_after_data)に数える(柏木 gate2 P2)
  'ws-move-busy-as-limit@@dleam_ws.erl@@                   {_, _} -> {<<"busy">>, <<>>}@@                   {_, _} -> {<<"limit">>, <<"ddl_after_data">>}'
  # (3) 移せない暗黙の取引も BEGIN の取引と同じく ReadyForQuery E と 25P02 にする(柏木 gate2 P2)
  'ws-implicit-as-explicit@@dleam_ws.erl@@    Implicit = maps:get(e2_status, St, $E) =:= $I,@@    Implicit = false,'
  # (2) 4:暗黙の取引の往復を移す時に DDL の接続で前段の BEGIN を先に置かない(照らしの前に往復の終わりで commit する。柏木 gate2 P0-1)
  'ws-wrap-off@@dleam_ws.erl@@               {partial, Msgs, H, L} when Implicit, L > 0 -> [wrap_begin, {prefix, Msgs, H, L}];@@               {partial, Msgs, H, L} when false -> [wrap_begin, {prefix, Msgs, H, L}];'
  # (2) 4:今の往復に取引を閉じる文(COMMIT など)があっても移す(照らしの前に client の COMMIT で commit する。柏木 gate2 P0-1)
  'ws-closes-off@@dleam_ws.erl@@        _ when Closes ->@@        _ when false ->'
  # P1-1:/sql の E2 の流し直しの締め切りを延ばさない
  'rerun-no-extend@@dleam_exec.erl@@                                extend_deadline(dleam_ddl:deadline_extra_ms(ddl)),@@                                ok,'
)

# 狙いの試し(落ちるべき試しの <番> の正規表現)。reserved-option-off は 8 の client の `_dleam.lane` が池の DML の接続に残り、11 の
# 「DML の接続に載らない」も落ちる。移しに頼る試し(9 の DDL の取引・4 の別の session の DDL の取引も移しで開く)は、移しと
# DDL の接続の壊しで全部落ちる
declare -A target=(
  [ws-replay-off]='1\[tls\]|1\[ws\]|2|3|4|6|7|7b|9|9b|10'
  [ws-compare-loose]='4'
  [ws-head-word-off]='1\[tls\]|1\[ws\]'
  [ws-rec-no-cap]='5'
  [ws-no-25p02]='4'
  [ws-ddl-clock-off]='7b'
  [lane-ddl-startup-off]='1\[tls\]|1\[ws\]|2|3|4|6|7|7b|9|9b|10'
  [lane-exit-startup-off]='11'
  [reserved-option-off]='8|11'
  [ddl-tcp-on-exit-key]='9b'
  [ws-st-carry-off]='7'
  [ws-head-busy-text]='9b'
  [ws-move-busy-as-limit]='9b'
  [ws-implicit-as-explicit]='4|9b'
  [ws-wrap-off]='4'
  [ws-closes-off]='4'
  [rerun-no-extend]='P1-1'
)

build() {
  local ship=$out/ship-$1
  ( cd "$front" && gleam export erlang-shipment > "$out/$1.build.txt" 2>&1 ) || return 1
  rm -rf "$ship" && cp -r "$front/build/erlang-shipment" "$ship" \
    && erlc -o "$ship/dleam_front/ebin" "$front/testbuild/dleam_ws_unpatched.erl" && echo "$ship"
}
run() {
  local ship; ship=$(build "$1") || { echo "BUILD_FAIL"; return 0; }
  DLEAM_CI_SHIPMENT=$ship timeout 900 bash "$here/ddl_route_v2.sh" > "$out/$1.txt" 2>&1
  echo "rc=$? $(grep -cE '^ok ' "$out/$1.txt") ok, $(grep -cE '^FAIL ' "$out/$1.txt") FAIL"
  rm -rf "$ship"
}
# 落ちた試しの <番>(一意、空白区切り)
failed_steps() { sed -n 's/^FAIL \([^ .]*\)\. .*$/\1/p' "$1" | sort -u | tr '\n' ' '; }

# D2B_SKIP_BASE=1:base を飛ばす(名を分けて何度かに流す時、2 度目から)
if [[ ${D2B_SKIP_BASE:-0} != 1 ]]; then
echo "base: $(run base)"
if grep -q '^FAIL ' "$out/base.txt" || ! grep -q '^ok   P1-1' "$out/base.txt"; then
  echo "STOP: 壊さない build で段が通らない($out/base.txt)"; exit 3
fi
fi
bad=0
for m in "${mutants[@]}"; do
  readarray -d '' f < <(M=$m python3 -I -c 'import os,sys; sys.stdout.write("\0".join(os.environ["M"].split("@@")) + "\0")')
  name=${f[0]} file=${f[1]} from=${f[2]} to=${f[3]}
  [[ $name =~ $only ]] || continue
  restore
  n=$(FROM=$from python3 -I -c 'import os,sys; print(open(sys.argv[1]).read().count(os.environ["FROM"]))' "$front/src/$file")
  if [ "$n" != 1 ]; then echo "BROKEN $name :: NOMATCH ($n)"; bad=1; continue; fi
  FROM=$from TO=$to python3 -I -c 'import os,sys; p=sys.argv[1]; s=open(p).read(); open(p,"w").write(s.replace(os.environ["FROM"], os.environ["TO"]))' "$front/src/$file"
  r=$(run "$name")
  case $r in BUILD_FAIL*) echo "BROKEN $name :: build が通らない"; bad=1; continue;; esac
  fs=$(failed_steps "$out/$name.txt"); tg=${target[$name]:-}
  if [ -z "$fs" ]; then echo "MISSED $name :: $r"; bad=1; continue; fi
  hit=0 stray=''
  for s in $fs; do
    if grep -qE "^($tg)\$" <<<"$s"; then hit=1; else stray="$stray $s"; fi
  done
  if [ $hit = 1 ] && [ -z "$stray" ]; then echo "KILLED $name :: $r :: 落ちた試し $fs"
  else echo "WRONG $name :: $r :: 落ちた試し $fs(狙い $tg、狙いの外${stray:- 無し})"; bad=1; fi
done
restore
( cd "$front" && gleam export erlang-shipment > "$out/restore.build.txt" 2>&1 )
exit $bad
