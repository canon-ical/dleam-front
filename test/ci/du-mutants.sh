#!/usr/bin/env bash
# 便 f0:DU の試し(test/compat/du.mjs)が、壊した前段で落ちることを見る(手で流す。cluster.sh up の後)。
#   M1 式を抜く   du の列に応答の byte の単位(max(1, ceil(応答 ÷ 4096)))を書く
#   M2 FPI を引かない
#   M3 最小 1 を外す
#   M4 HTTP の口の新しい接続で起点を取らない(f0 r2 の前の形:backend の 0 から数え、startup と確かめの問いの分が最初の要求に乗る)
#   M5 締め切り・heap の上限で kill した要求の接続を、プールがすぐ閉じる(f0 r3 の前の形:終わりを待たない)
#   M6 応答の上限を超えた接続のプロセスを止める(f0 r3 の前の形:cancel して終わりまで受けない)
#   M7 HTTP の口の上限の応答に du を書かない
#   M8 /v2 の上限で切った往復を、終わりを受けずにすぐ閉じる(f0 r3 の前の形)
#   M9 /v2 の上限の FATAL に du の DETAIL を書かない
# 壊すたびに src を書き替えて erlang-shipment を作り(試験の build と同じく dleam_ws_unpatched を足す)、
# front a をその build で起こし直して du.mjs を流す。終われば src を元に戻し、front a を元の build で起こし直す。
# 出力:各 M の du.mjs の rc と FAIL の行。全部 rc ≠ 0 なら「all mutants killed」
#   du-mutants.sh [M…]   M を並べればそれだけ流す(既定は全部)
set -euo pipefail
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
front_dir=$(cd "$here/../.." && pwd)
src=$front_dir/src
files=("$src/dleam_meter.erl" "$src/dleam_exec.erl" "$src/dleam_pool.erl" "$src/dleam_pg_text.erl" "$src/dleam_ws.erl" "$src/dleam/neon.gleam")
orig=$(mktemp -d)
for f in "${files[@]}"; do cp "$f" "$orig/$(basename "$f")"; done
restore_src() { for f in "${files[@]}"; do cp "$orig/$(basename "$f")" "$f"; done; }
restore() { restore_src; rm -rf "$orig"; }
trap restore EXIT
declare -A file=([M1]=$src/dleam_meter.erl [M2]=$src/dleam_meter.erl [M3]=$src/dleam_meter.erl [M4]=$src/dleam_exec.erl
                 [M5]=$src/dleam_pool.erl [M6]=$src/dleam_pg_text.erl [M7]=$src/dleam/neon.gleam
                 [M8]=$src/dleam_ws.erl [M9]=$src/dleam_ws.erl)
declare -A mut=(
  [M1]='s|n(du(maps:get(pages, R, undefined), maps:get(wal_bytes, R, undefined), maps:get(wal_fpi, R, undefined)))|n(max(1, (maps:get(response_bytes, R) + 4095) div 4096))|'
  [M2]='s|ceil_div(max(0, W - F \* ?DU_FPI_BYTES), ?DU_WAL_BYTES)|ceil_div(max(0, W + 0 * F), ?DU_WAL_BYTES)|'
  [M3]='s|    max(1, Read + Write).|    Read + Write.|'
  [M4]='s|                false -> {true, undefined};|                false -> {true, {0, 0, 0}};|'
  [M5]='s|            case dleam_pg_text:in_flight(Ctx) of|            case false andalso dleam_pg_text:in_flight(Ctx) of|'
  [M6]='s|            {noaction, Sock, St#st{overflow = Total}};|            {stop, normal, {response_too_large, Total, #{}}, Sock};|'
  [M7]='s|    option.Some(d) -> list.append(fields, \[#("du", json.int(d))])|    option.Some(_) -> fields|'
  [M8]='s|                false -> start_drain(cancel_limit(map_get(cancel_hit, map_get(rt, St2)), St2), St2)|                false -> finish(cancel_fatal(map_get(cancel_hit, map_get(rt, St2)), St2))|
s|                true -> start_drain(Limit, St1);|                true -> finish(limit_fatal(St1, element(1, Limit), element(2, Limit), element(3, Limit)));|'
  [M9]='s|error_response(<<"FATAL">>, Code, Message, Detail))|error_response(<<"FATAL">>, Code, Message))|'
)
all=(M1 M2 M3 M4 M5 M6 M7 M8 M9)
run=("${@:-${all[@]}}")
killed=0
for m in "${run[@]}"; do
  restore_src
  f=${file[$m]}
  sed -i "${mut[$m]}" "$f"
  if cmp -s "$orig/$(basename "$f")" "$f"; then echo "$m: sed が当たらない"; exit 1; fi
  # M8 は 2 か所:両方当たったか
  if [[ $m == M8 ]] && grep -q 'start_drain(Limit, St1)\|start_drain(cancel_limit' "$f"; then echo "$m: sed が片方しか当たらない"; exit 1; fi
  (cd "$front_dir" && gleam export erlang-shipment >/dev/null 2>&1) || { echo "$m: build が通らない"; exit 1; }
  b=$front_dir/build/erlang-shipment-du-$m
  rm -rf "$b" && cp -r "$front_dir/build/erlang-shipment" "$b"
  erlc -o "$b/dleam_front/ebin" "$front_dir/testbuild/dleam_ws_unpatched.erl"
  "$here/cluster.sh" front a stop >/dev/null 2>&1 || true
  DLEAM_CI_SHIPMENT=$b "$here/cluster.sh" front a start >/dev/null
  set +e
  out=$(DLEAM_CI_SHIPMENT=$b timeout 600 node "$front_dir/test/compat/du.mjs" 2>&1); rc=$?
  set -e
  echo "$m: rc=$rc"; grep -E '^FAIL' <<< "$out" | cut -c1-200 | head -4 || true
  [ "$rc" != 0 ] && killed=$((killed + 1))
done
restore_src
(cd "$front_dir" && gleam export erlang-shipment >/dev/null 2>&1)
"$here/cluster.sh" front a stop >/dev/null 2>&1 || true
"$here/cluster.sh" front a start >/dev/null
[ "$killed" = "${#run[@]}" ] && echo "all mutants killed" || { echo "killed $killed / ${#run[@]}"; exit 1; }
