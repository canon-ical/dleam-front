#!/usr/bin/env bash
# 前段の壊しの表(*-mutants.sh)の当たりを数える段(契約 2026-12-03_02 K1 #3、C11 の持ち越し。run.sh の mutants-static・mutants-run が呼ぶ)。
#
#   mutants-count.sh static                  全部の表を build せずに数える:元の字が src に 1 回ずつ当たるか(NOMATCH・2 回当たりは BROKEN)、
#                                            狙いの試しが表にあるか。数秒。台も build も要らない
#   mutants-count.sh run <fast|all|台本の名の正規表現>
#                                            台本を流し、壊しごとに「狙った試しで落ちたか」を数える。
#                                              KILLED  狙いの試しで落ちた(捉えている)
#                                              MISSED  壊しても通った
#                                              BROKEN  壊せていない(元の字が 1 回でない・build が通らない・狙いが表に無い・結果の行が無い)
#                                              WRONG   狙いと違う試しで落ちた
#                                            MISSED・BROKEN・WRONG が 1 件でもあれば rc 1(段を落とす)。結果は $DLEAM_CI_DIR/mutants-count/<台本>.txt と summary.txt
#     fast   台を起こさない台本(engine・mem-close・pool-age・pool-reopen・peer-profile・screen-deploy・tx-conn・xrelay・move-front・meter-spill・stmt-limits・ddl-route)
#     all    全部(台 a・b と前段を cluster.sh で起こして、台が要る台本を流す。数時間。binbox の台で)
#     <正規表現>  台本の名(c4・conn-c1・screen-front ほか。-mutants.sh の前)に当たる物
#   env: DLEAM_MUT_TIMEOUT(1 台本の上限の秒、既定 3600)、DLEAM_MUT_NAMES(壊しの名の正規表現。台本へ渡す)
# 表の形・結果の言葉・足し方は README の「壊しの表」。試しは母艦で流さない(役員 11-28)。binbox の台で
set -uo pipefail
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
front=$(cd "$here/../.." && pwd)
mode=${1:-static}
case $mode in
  static) exec python3 -I "$here/mutants-count.py" static ;;
  run) ;;
  *) sed -n '2,19p' "${BASH_SOURCE[0]}"; exit 2 ;;
esac
sel=${2:-fast}
fast='^(engine|mem-close|pool-age|pool-reopen|peer-profile|screen-deploy|tx-conn|xrelay|move-front|meter-spill|stmt-limits|ddl-route)$'
cluster_needed='^(c2|c4|c5|c7|c9|conn-c1|listen-c3|meter-c6|du|idp-sql|screen-front|ddl-route-v2)$'
case $sel in fast) re=$fast ;; all) re='.' ;; *) re=$sel ;; esac
export DLEAM_CI_DIR=${DLEAM_CI_DIR:-$front/.ci}
out=$DLEAM_CI_DIR/mutants-count; rm -rf "$out"; mkdir -p "$out"
timeout_s=${DLEAM_MUT_TIMEOUT:-3600}
picked=()
for f in "$here"/*-mutants.sh; do
  b=$(basename "$f" -mutants.sh)
  [[ $b =~ $re ]] && picked+=("$b")
done
((${#picked[@]})) || { echo "FAIL 台本が選ばれない(selector=$sel)"; exit 2; }
echo "mutants-count run: ${picked[*]}"
cluster_up=0
trap '((cluster_up)) && "$here/cluster.sh" down >/dev/null 2>&1' EXIT
rc=0
: > "$out/summary.txt"
for b in "${picked[@]}"; do
  if [[ $b =~ $cluster_needed ]] && ((!cluster_up)); then
    # 台が要る台本の前提:cluster.sh up 済み(前の段の状態を引き継がない。出来立ての台 a・b と前段)
    "$here/cluster.sh" down >/dev/null 2>&1 || true
    ( cd "$front" && gleam export erlang-shipment > "$out/shipment.txt" 2>&1 ) || { echo "FAIL shipment(gleam export erlang-shipment)── $out/shipment.txt"; tail -n 20 "$out/shipment.txt"; exit 1; }
    "$here/cluster.sh" up > "$out/cluster-up.txt" 2>&1 || { echo "FAIL cluster up ── $out/cluster-up.txt"; tail -n 20 "$out/cluster-up.txt"; exit 1; }
    cluster_up=1
  fi
  echo "== $b"
  start=$SECONDS
  timeout "$timeout_s" bash "$here/$b-mutants.sh" "${DLEAM_MUT_NAMES:-.}" > "$out/$b.txt" 2>&1
  srcrc=$?
  echo "   台本 rc=$srcrc ($((SECONDS - start)) s)"
  python3 -I "$here/mutants-count.py" parse "$b" "$out/$b.txt" | tee -a "$out/summary.txt" || rc=1
  # 台本が前段を起こし直したまま止まることがある(trap で戻す所まで行かなかった)。次の台本のために元の build で起こし直す
  if ((cluster_up)) && [[ $b =~ $cluster_needed ]]; then
    ( cd "$front" && gleam export erlang-shipment > "$out/restore-$b.txt" 2>&1 ) || true
    "$here/cluster.sh" front a stop >/dev/null 2>&1; "$here/cluster.sh" front a start >/dev/null 2>&1 || true
  fi
done
echo
echo "== 数え(壊しの表)"
cat "$out/summary.txt"
tot=$(grep -hE '件 KILLED' "$out/summary.txt" | awk '{n+=$2; k+=$5; m+=$8; b+=$11; w+=$14} END {printf "壊し %d 件:KILLED %d / MISSED %d / BROKEN %d / WRONG %d", n, k, m, b, w}')
echo "$tot"
((rc == 0)) && echo "mutants-count run: all killed" || echo "FAIL mutants-count run: MISSED・BROKEN・WRONG がある(上の行)"
exit $rc
