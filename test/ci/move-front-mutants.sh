#!/usr/bin/env bash
# 段 roles-script の M(移し)の「直しを抜いた tenant-move.sh で落ちること」(契約 2026-11-20_03 front2 便の完了の条件。screen-front-mutants.sh の移し版)。
#
#   move-front-mutants.sh [名の正規表現]     env: DLEAM_CI_PORT_BASE(infra/test/tenant-role.sh と同じ。使い捨てのクラスタを立てるので cluster.sh up は要らない)
#
# 守りを 1 つずつ抜いた infra/tenant-move.sh の写し(infra/.tenant-move-mutant.sh。自分の dir から exit/・ledger-recrypt.escript を引くので infra/ の中に置く)で
# infra/test/tenant-role.sh を流し(env MOVE_SH)、落ちる(FAIL 行が出て非 0)ことを見る。落ちなければ MISSED で、最後に非 0 で終わる。
# 元の行が tenant-move.sh にちょうど 1 回ある物だけを替える(元が変わって当たらなくなった壊し方は落とす)。1 つの試しは 2〜3 分。
set -euo pipefail
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
front=$(cd "$here/../.." && pwd)
infra=$(cd "$front/../infra" && pwd)
only=${1:-.}
ci=${DLEAM_CI_DIR:-$front/.ci}
logs=$ci/move-mutants; rm -rf "$logs"; mkdir -p "$logs"
mut=$infra/.tenant-move-mutant.sh
mutr=$infra/.ledger-recrypt-mutant.escript
trap 'rm -f "$mut" "$mutr"' EXIT
scope=(systemd-run --user --scope -q -p MemoryMax=12G -p MemorySwapMax=0)

# 名@@元@@替え(元は infra/tenant-move.sh の中にちょうど 1 回)
mutants=(
  $'move-copies-no-front-rows@@  ledger_copy\n  front_copy@@  ledger_copy\n  true'
  'move-keeps-src-key-ciphertext@@        rows=$(escript "$RECRYPT" convert "$CRYPT_KEY_SRC" "$CRYPT_KEY_DST" <<<"$rows") || die@@        true || die'
  'move-sets-no-window-mark@@  front_mark_set     # 窓を開ける前に@@  true     # 窓を開ける前に'
  $'rollback-keeps-window-mark@@(前段が $tenant の台帳の書きを受け付けに戻る)\n  front_mark_clear@@(前段が $tenant の台帳の書きを受け付けに戻る)\n  true'
  'rollback-keeps-dst-front-rows@@    front_tab_have dst && for t in audit@@    false && for t in audit'
  'retire-keeps-src-front-rows@@"$r" "$tenant"; done@@"$r" "$tenant" | head -c 0; done'
  'precheck-ignores-stale-dst-rows@@    if [ "$f_dst" != 0 ] && [ ! -f "$S/front.copied" ]; then@@    if false; then'
  'precheck-skips-key-decrypt@@      | escript "$RECRYPT" digest "$CRYPT_KEY_SRC" >/dev/null || die@@      | cat >/dev/null || die'
  'move-front-rows-to-other-name@@  [ "$to_db" = "$tenant" ] || die "画面の台帳の行(@@  true || die "画面の台帳の行('
  'move-skips-app-access-and-tickets@@FRONT_TABS=(apps screens statements keys bindings app_access app_access_revs password_tickets suspended audit)@@FRONT_TABS=(apps screens statements keys bindings suspended audit)'
  'move-front-fixed-dollar-tag@@  tag=mvf$(openssl rand -hex 16)@@  tag=mvfront'
  'move-skips-suspended@@FRONT_TABS=(apps screens statements keys bindings app_access app_access_revs password_tickets suspended audit)@@FRONT_TABS=(apps screens statements keys bindings app_access app_access_revs password_tickets audit)'
  'retire-ignores-changed-src-rows@@      || die "写す元の画面の台帳の行が、写した後に変わっている(窓の中の書き)。写す先に無い物があるので消さない。人が見る"@@      || true'
)

# 名@@元@@替え(元は infra/ledger-recrypt.escript の中にちょうど 1 回。keys 便:次の鍵も写す先の鍵で暗号にし直す)
recrypt_mutants=(
  'recrypt-convert-skips-next-key@@                        false -> Row1;@@                        _ -> Row1;'
)

fails=0
for m in "${recrypt_mutants[@]}" "${mutants[@]}"; do
  name=${m%%@@*}
  [[ $name =~ $only ]] || continue
  src=$infra/tenant-move.sh; dstf=$mut; extra=
  case $name in recrypt-*) src=$infra/ledger-recrypt.escript; dstf=$mutr; extra=1;; esac
  python3 - "$src" "$dstf" "$m" <<'PY'
import sys
src, dst, m = sys.argv[1:4]
_, a, b = m.split("@@")
s = open(src, encoding="utf-8").read()
n = s.count(a)
if n != 1:
    sys.exit(f"mutant の元の行が {n} 回出る(1 回のはず): {a}")
open(dst, "w", encoding="utf-8").write(s.replace(a, b))
PY
  chmod +x "$dstf"
  rc=0
  if [[ -n $extra ]]; then export MOVE_RECRYPT=$mutr; MOVE_SH=$infra/tenant-move.sh; else unset MOVE_RECRYPT; MOVE_SH=$mut; fi
  export MOVE_SH
  "${scope[@]}" bash "$infra/test/tenant-role.sh" -o "$logs/$name" > "$logs/$name.txt" 2>&1 || rc=$?
  if [[ $rc -ne 0 ]] && grep -q '^FAIL' "$logs/$name.txt"; then
    echo "  caught  $name  ← $(grep '^FAIL' "$logs/$name.txt" | head -n1 | cut -c1-160)"
  else
    echo "  MISSED  $name(壊した tenant-move.sh でも試しが通った、か別の所で落ちた。$logs/$name.txt)"
    tail -n 3 "$logs/$name.txt"
    fails=$((fails + 1))
  fi
done
[[ $fails -eq 0 ]] || { echo "FAIL: $fails 個の壊し方を試しが捉えていない"; exit 1; }
echo "move-front mutants: all caught"
