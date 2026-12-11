#!/usr/bin/env bash
# mutants-count.py(壊しの表の当たりを数える段)の試し(契約 2026-12-03_02 K1 #3)。手で流す(binbox の台。台も build も要らない)。
#   bash front/test/ci/mutants-count-test.sh
# 1. 今の表で static が通る(元の字が 1 回ずつ・狙いが表にある)
# 2. 元の字が src から消えた(NOMATCH)・2 回出る・狙いが表から消えた、のどれでも static が BROKEN で落ちる
# 3. 結果の行の数え:KILLED だけなら rc 0、MISSED・BROKEN(build が通らない KILLED を含む)・WRONG・結果の行が無い壊し、のどれでも rc 1
set -uo pipefail
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
front=$(cd "$here/../.." && pwd)
tmp=$(mktemp -d); trap 'rm -rf "$tmp"' EXIT
fail=0
ok()  { echo "ok   $1"; }
bad() { echo "FAIL $1"; fail=1; }

# 作業の写し(front/src と test/ci の台本だけ。infra は見ない台本を MUTANTS_ONLY で選ぶ)
mk() {
  rm -rf "$tmp/w"; mkdir -p "$tmp/w/front/test/ci"
  cp -r "$front/src" "$tmp/w/front/src"
  cp "$here"/*-mutants.sh "$here/mutants-count.py" "$here/mutants-lib.sh" "$tmp/w/front/test/ci/"
}
count() { ( cd "$tmp/w/front" && MUTANTS_ONLY='^(c4|pool-age|tx-conn)$' python3 -I test/ci/mutants-count.py "$@" ); }

mk
out=$(count static); rc=$?
[[ $rc = 0 ]] && ok "1 今の表で static が通る($(tail -n 1 <<< "$out"))" || { bad "1 static が落ちた"; echo "$out" | grep BROKEN | head -n 5; }

# 元の字が消えた:c4 の retire-born の元の字(dleam_pool.erl に 1 回)を src から消す
mk
python3 -I - "$tmp/w/front/src/dleam_pool.erl" <<'E2'
import sys; p=sys.argv[1]; s=open(p).read()
a="  when map_size(Busy) =:= 0, map_size(V) =:= 0, map_size(Born) =:= 0 ->"; assert s.count(a)==1
open(p,'w').write(s.replace(a,"  when map_size(Busy) =:= 0, map_size(V) =:= 0 ->"))
E2
out=$(count static); rc=$?
[[ $rc != 0 ]] && grep -q 'BROKEN c4 retire-born :: 元の字が dleam_pool.erl に 0 回' <<< "$out" && ok "2a 元の字が消えた(NOMATCH)で static が落ちる" || bad "2a 元の字が消えても static が通った(rc=$rc)"

# 2 回出る:同じ字を足す
mk
python3 -I - "$tmp/w/front/src/dleam_pool.erl" <<'E2'
import sys; p=sys.argv[1]; s=open(p).read()
a="  when map_size(Busy) =:= 0, map_size(V) =:= 0, map_size(Born) =:= 0 ->"; assert s.count(a)==1
open(p,'w').write(s+"\n%% copy\nx() ->\n"+a+"\n  ok.\n")
E2
out=$(count static); rc=$?
[[ $rc != 0 ]] && grep -q 'BROKEN c4 retire-born :: 元の字が dleam_pool.erl に 2 回' <<< "$out" && ok "2b 元の字が 2 回で static が落ちる" || bad "2b 元の字が 2 回でも static が通った(rc=$rc)"

# 狙いが表から消えた:pool-age の target の 1 行を消す
mk
sed -i "/^  \[pool-age-ignored\]=/d" "$tmp/w/front/test/ci/pool-age-mutants.sh"
out=$(count static); rc=$?
[[ $rc != 0 ]] && grep -q 'BROKEN pool-age pool-age-ignored :: 狙いの試しが表に無い' <<< "$out" && ok "2c 狙いが表に無いと static が落ちる" || bad "2c 狙いが表に無くても static が通った(rc=$rc)"

# ---- 3:結果の行の数え
mk
log() { cat > "$tmp/log.txt"; }
# c4 は 8 件。全部 KILLED
names=$(MUTANTS_ONLY='^c4$' python3 -I - "$tmp/w/front/test/ci" <<'E2'
import sys, os
sys.path.insert(0, sys.argv[1]); os.environ['MUTANTS_ONLY']='^c4$'
import importlib.util
spec = importlib.util.spec_from_file_location('mc', sys.argv[1] + '/mutants-count.py'); mc = importlib.util.module_from_spec(spec); spec.loader.exec_module(mc)
print(' '.join(n for n, _, _ in mc.table(sys.argv[1] + '/c4-mutants.sh')))
E2
)
all_killed() { for n in $names; do echo "KILLED $n :: rc=1 0 ok, 1 FAIL"; done; }
all_killed | log
count parse c4 "$tmp/log.txt" > "$tmp/o.txt" 2>&1; rc=$?; [[ $rc = 0 ]] && ok "3a 全部 KILLED なら rc 0($(tail -n 1 "$tmp/o.txt"))" || { bad "3a 全部 KILLED で rc=$rc"; cat "$tmp/o.txt"; }
first=${names%% *}
{ all_killed | sed "s/^KILLED $first /MISSED $first /"; } | log
count parse c4 "$tmp/log.txt" > "$tmp/o.txt" 2>&1; rc=$?; [[ $rc != 0 ]] && grep -q "^MISSED c4 $first" "$tmp/o.txt" && ok "3b MISSED で rc 1" || bad "3b MISSED で rc=$rc"
{ all_killed | sed "s/^KILLED $first :: .*/KILLED $first :: BUILD_FAIL/"; } | log
count parse c4 "$tmp/log.txt" > "$tmp/o.txt" 2>&1; rc=$?; [[ $rc != 0 ]] && grep -q "^BROKEN c4 $first" "$tmp/o.txt" && ok "3c build が通らない KILLED は BROKEN" || bad "3c build が通らない KILLED で rc=$rc"
{ all_killed | grep -v "^KILLED $first "; } | log
count parse c4 "$tmp/log.txt" > "$tmp/o.txt" 2>&1; rc=$?; [[ $rc != 0 ]] && grep -q "^BROKEN c4 $first :: 結果の行が無い" "$tmp/o.txt" && ok "3d 結果の行が無い壊しは BROKEN" || bad "3d 結果の行が無くて rc=$rc"
{ all_killed | sed "s/^KILLED $first /NOMATCH $first /"; } | log
count parse c4 "$tmp/log.txt" > "$tmp/o.txt" 2>&1; rc=$?; [[ $rc != 0 ]] && grep -q "^BROKEN c4 $first" "$tmp/o.txt" && ok "3e NOMATCH は BROKEN" || bad "3e NOMATCH で rc=$rc"
# eunit の台本:狙いと違う試しで落ちた(WRONG)・狙いで落ちた(KILLED。狙い=ok が要る)
printf 'KILLED pool-age-ignored :: rc=1 :: 狙い=ok :: 落ちた項 x_test \nWRONG pool-age-flushes-all :: 狙いの試しで落ちていない(狙い:y、落ちた項:z_test)\n' | log
count parse pool-age "$tmp/log.txt" > "$tmp/o.txt" 2>&1; rc=$?; [[ $rc != 0 ]] && grep -q '^WRONG pool-age pool-age-flushes-all' "$tmp/o.txt" && ok "3f WRONG で rc 1" || bad "3f WRONG で rc=$rc"
printf 'KILLED pool-age-ignored :: rc=1 Failed: 1\nKILLED pool-age-flushes-all :: rc=1 :: 狙い=ok :: 落ちた項 x_test \n' | log
count parse pool-age "$tmp/log.txt" > "$tmp/o.txt" 2>&1; rc=$?; [[ $rc != 0 ]] && grep -q '^BROKEN pool-age pool-age-ignored' "$tmp/o.txt" && ok "3g 狙いの判定を通っていない KILLED(旧い形の行)は数えない" || bad "3g 旧い形の KILLED で rc=$rc"

[[ $fail = 0 ]] && { echo "mutants-count-test: all ok"; exit 0; } || { echo "mutants-count-test: FAIL"; exit 1; }
