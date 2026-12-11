#!/usr/bin/env bash
# 便 C2(契約 2026-12-01_09)の「壊した build で落ちること」:3 本目の枠の ○ の試し 1・2(conn_c2.sh の third)。
#
#   c2-mutants.sh [名の正規表現]     前提:cluster.sh up 済み(台 a・b と前段が立っている)
#
# 壊しを 1 つずつ入れた src で gleam export erlang-shipment し、試験の build(run.sh の ws-test-build と同じ)を作って
# DLEAM_CI_SHIPMENT で conn_c2.sh の third だけを流す。落ちなければ MISSED で、最後に非 0。元の字が src にちょうど 1 回ある
# 物だけを替える(当たらなければ NOMATCH)。src は終わりに元へ戻す(trap)。まず壊さない build で通ることを見る(base)。
set -uo pipefail
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
front=$(cd "$here/../.." && pwd)
. "$here/ports.sh"
export DLEAM_CI_DIR=${DLEAM_CI_DIR:-$front/.ci}
only=${1:-.}
out=${C2_OUT:-$front/.ci/c2-mutants}; rm -rf "$out"; mkdir -p "$out"
backup=$(mktemp -d); cp -r "$front/src" "$backup/"
restore() { rm -rf "$front/src"; cp -r "$backup/src" "$front/src"; }
trap restore EXIT

# 名@@ファイル@@元@@替え
mutants=(
  # 1:枠を口ごとに数える(DDL の role の TCP の session が /sql・/v2・TCP の DDL の接続と別の鍵。便 D2b でテナントの DDL の接続 {ddl, Db} 1 本に揃えた)
  'third-by-iface@@dleam_ws.erl@@              ddl -> dleam_third:ddl_conn_key(Db);@@              ddl -> {ddl_tcp, Db};'
  # (便 D2b)「持ち手の種類を見ない」の壊し third-any-kind は外した:出口の鍵 Db は出口だけ、DDL の接続の鍵 {ddl, Db} の種類(conn・ddl)は
  # どちらも上限 1 なので、種類を見なくても数えが同じ(同値の壊し)。DDL と出口は別の鍵で、同時に持てるのが正しい形
  # 2:出口を 3 本まで(今までの {repl, Db} の数)
  'third-exit-3@@dleam_third.erl@@limit(exit) -> max(1, maps:get(repl_sessions, persistent_term:get(dleam_ws_conf, #{}), 2)).@@limit(exit) -> 3.'
  # 1:DDL の TCP の session が 3 本目の枠を取らない(今までの対話の session の枠で数える)
  'ddl-no-third@@dleam_hold.erl@@third_kind(#{ddl_tcp := true}) -> ddl;@@third_kind(#{ddl_tcp := true}) -> none;'
  # 1a:DDL の role の TCP の session の認証の 1 本を conn_sample の auth に数える(便 CY の前の形。柏木 C4 ゲート 2 の P1-7)
  'held-as-auth@@dleam_hold.erl@@    dleam_pool:auth_held(),@@    ok,'
)

build() {
  local ship=$out/ship-$1
  ( cd "$front" && gleam export erlang-shipment > "$out/$1.build.txt" 2>&1 ) || return 1
  rm -rf "$ship" && cp -r "$front/build/erlang-shipment" "$ship" \
    && erlc -o "$ship/dleam_front/ebin" "$front/testbuild/dleam_ws_unpatched.erl" && echo "$ship"
}
run() {
  local ship; ship=$(build "$1") || { echo "BUILD_FAIL"; return 0; }
  DLEAM_CI_SHIPMENT=$ship C2_ONLY=third bash "$here/conn_c2.sh" > "$out/$1.txt" 2>&1
  echo "rc=$? $(grep -cE '^ok ' "$out/$1.txt") ok, $(grep -cE '^FAIL ' "$out/$1.txt") FAIL"
}

echo "base: $(run base)"
grep -q 'conn-c2: all passed' "$out/base.txt" || { echo "STOP: 壊さない build で third が通らない($out/base.txt)"; exit 3; }
bad=0
for m in "${mutants[@]}"; do
  readarray -d '' f < <(M=$m python3 -c 'import os,sys; sys.stdout.write("\0".join(os.environ["M"].split("@@")) + "\0")')
  name=${f[0]} file=${f[1]} from=${f[2]} to=${f[3]}
  [[ $name =~ $only ]] || continue
  restore
  n=$(FROM=$from python3 -c 'import os,sys; print(open(sys.argv[1]).read().count(os.environ["FROM"]))' "$front/src/$file")
  if [ "$n" != 1 ]; then echo "NOMATCH $name ($n)"; bad=1; continue; fi
  FROM=$from TO=$to python3 -c 'import os,sys; p=sys.argv[1]; s=open(p).read(); open(p,"w").write(s.replace(os.environ["FROM"], os.environ["TO"]))' "$front/src/$file"
  r=$(run "$name")
  if grep -q '^FAIL ' "$out/$name.txt"; then
    echo "KILLED $name ($r): $(grep -m1 '^FAIL ' "$out/$name.txt" | cut -c1-200)"
  else
    echo "MISSED $name ($r)"; bad=1
  fi
done
restore
exit $bad
