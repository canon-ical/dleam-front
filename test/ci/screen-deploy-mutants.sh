#!/usr/bin/env bash
# 便 Tgt の「壊した build で落ちること」:前段が置く側の Worker を叩く要求は Accept を明示して送る
# (test/dleam_screen_deploy_test.erl)。
#
#   screen-deploy-mutants.sh [名の正規表現]
#
# 直しを 1 つずつ抜いた src で gleam build し、dleam_screen_deploy_test の eunit が落ちることを見る。落ちなければ MISSED で、最後に非 0。
# 元の字が src にちょうど 1 回ある物だけを替える(当たらなければ NOMATCH で非 0)。src は終わりに元へ戻す(trap)。
# 試しは母艦で流さない(役員 11-28)。binbox の台で流す。
set -uo pipefail
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
front=$(cd "$here/../.." && pwd)
only=${1:-.}
out=${SD_OUT:-$front/.ci/sd-mutants}; rm -rf "$out"; mkdir -p "$out"
backup=$(mktemp -d); cp "$front"/src/*.erl "$backup/"
restore() { cp "$backup"/*.erl "$front/src/"; }
trap restore EXIT
. "$here/mutants-lib.sh"

ACC='[{"authorization", "Bearer " ++ binary_to_list(Token)}, {"accept", ?ACCEPT}],'
# 名@@ファイル@@元@@替え
mutants=(
  # Accept を外す(httpc は Accept を送らず、Cloudflare の差し込みの元に戻る)
  "no-accept@@dleam_screen_deploy.erl@@$ACC@@[{\"authorization\", \"Bearer \" ++ binary_to_list(Token)}],"
  # Accept を空にする(header 名だけ在って中身が無い)
  "empty-accept@@dleam_screen_deploy.erl@@-define(ACCEPT, \"application/octet-stream, application/json\")@@-define(ACCEPT, \"\")"
  # 照らしを緩める(失敗例:差し込まれた中身を通す)。Accept を外した上で照らしも緩めると、他の試しだけでは見えない
  "sha-not-checked@@dleam_screen_deploy.erl@@    case hex(crypto:hash(sha256, Html)) of@@    case Sha of"
)

# 狙いの試し(その壊しが落とすはずの eunit の項の名の正規表現。`|` で並べる。mutants-lib.sh の頭と README の「壊しの表」)
declare -A target=(
  [no-accept]='get_sends_accept_test|put_sends_accept_test'
  [empty-accept]='get_sends_accept_test|put_sends_accept_test'
  [sha-not-checked]='mismatch_still_refused_test'
)

eunit() { # $1 = log
  ( cd "$front" && gleam build > "$out/$1.build.txt" 2>&1 ) || { echo "BUILD_FAIL"; return 0; }
  ( cd "$front" && erl -noshell -pa build/dev/erlang/*/ebin -eval '
      R = eunit:test([dleam_screen_deploy_test], [verbose]),
      io:format("EUNIT_RESULT ~p~n", [R]), halt(case R of ok -> 0; _ -> 1 end).' > "$out/$1.txt" 2>&1 )
  local rc=$?
  echo "rc=$rc $(grep -E 'All [0-9]+ tests passed|Failed: [0-9]+' "$out/$1.txt" | tail -n1)"
}

echo "base: $(eunit base)"
grep -q 'All [0-9]* tests passed' "$out/base.txt" || { echo "STOP: 直しの入った src で dleam_screen_deploy_test が通らない($out/base.txt)"; exit 3; }
bad=0
for m in "${mutants[@]}"; do
  name=${m%%@@*}; rest=${m#*@@}; file=${rest%%@@*}; rest=${rest#*@@}; from=${rest%%@@*}; to=${rest#*@@}
  [[ $name =~ $only ]] || continue
  restore
  n=$(FROM=$from python3 -c 'import os,sys; print(open(sys.argv[1]).read().count(os.environ["FROM"]))' "$front/src/$file")
  if [ "$n" != 1 ]; then echo "NOMATCH $name ($n)"; bad=1; continue; fi
  FROM=$from TO=$to python3 -c 'import os,sys; p=sys.argv[1]; s=open(p).read(); open(p,"w").write(s.replace(os.environ["FROM"], os.environ["TO"]))' "$front/src/$file"
  r=$(eunit "mut-$name")
  mut_judge "$name" "$r" "$(mut_failed_tests "$out/mut-$name.txt" dleam_screen_deploy_test)" "${target[$name]:-}" || bad=1
done
restore
( cd "$front" && gleam build > "$out/restore.build.txt" 2>&1 )
exit $bad
