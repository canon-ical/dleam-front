#!/usr/bin/env bash
# 便 Tcj の「壊した build で落ちること」:台どうしの回しの source の番地は回し専用の httpc の profile にだけ掛かる
# (test/dleam_peer_profile_test.erl)。
#
#   peer-profile-mutants.sh [名の正規表現]
#
# 直しを 1 つずつ抜いた src で gleam build し、dleam_peer_profile_test の eunit が落ちることを見る。落ちなければ MISSED で、最後に非 0。
# 元の字が src にちょうど 1 回ある物だけを替える(当たらなければ NOMATCH で非 0)。src は終わりに元へ戻す(trap)。
# 試しは母艦で流さない(役員 11-28)。binbox の台で流す。
set -uo pipefail
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
front=$(cd "$here/../.." && pwd)
only=${1:-.}
out=${PP_OUT:-$front/.ci/pp-mutants}; rm -rf "$out"; mkdir -p "$out"
backup=$(mktemp -d); cp "$front"/src/*.erl "$backup/"
restore() { cp "$backup"/*.erl "$front/src/"; }
trap restore EXIT
. "$here/mutants-lib.sh"

SET='{some, Ip} -> ok = httpc:set_options([{socket_opts, [{ip, Ip}]}], ?PEER_PROFILE);'
# 名@@ファイル@@元@@替え
mutants=(
  # source を既定の profile に掛け戻す(回しの source は通らず、既定の側の試しでも落ちる)
  "source-on-default@@dleam_ffi.erl@@$SET@@{some, Ip} -> ok = httpc:set_options([{socket_opts, [{ip, Ip}]}]);"
  # 既定の profile にも掛ける(置く側の Worker・JWKS が外へ出られなくなる形)
  "source-on-both@@dleam_ffi.erl@@$SET@@{some, Ip} -> ok = httpc:set_options([{socket_opts, [{ip, Ip}]}], ?PEER_PROFILE), ok = httpc:set_options([{socket_opts, [{ip, Ip}]}]);"
  # 回しを既定の profile で打つ(source が回しに掛からない)
  'forward-on-default@@dleam_ffi.erl@@[{body_format, binary}], ?PEER_PROFILE) of@@[{body_format, binary}]) of'
  # source を全部外す(相手の台の見分けが壊れる)
  "no-source@@dleam_ffi.erl@@$SET@@{some, _Ip} -> ok;"
)

# 狙いの試し(その壊しが落とすはずの eunit の項の名の正規表現。`|` で並べる。mutants-lib.sh の頭と README の「壊しの表」)
declare -A target=(
  [source-on-default]='source_test_'
  [source-on-both]='source_test_'
  [forward-on-default]='source_test_'
  [no-source]='source_test_|no_source_test'
)

eunit() { # $1 = log
  ( cd "$front" && gleam build > "$out/$1.build.txt" 2>&1 ) || { echo "BUILD_FAIL"; return 0; }
  ( cd "$front" && erl -noshell -pa build/dev/erlang/*/ebin -eval '
      R = eunit:test([dleam_peer_profile_test], [verbose]),
      io:format("EUNIT_RESULT ~p~n", [R]), halt(case R of ok -> 0; _ -> 1 end).' > "$out/$1.txt" 2>&1 )
  local rc=$?
  echo "rc=$rc $(grep -E 'All [0-9]+ tests passed|Failed: [0-9]+' "$out/$1.txt" | tail -n1)"
}

echo "base: $(eunit base)"
grep -q 'All [0-9]* tests passed' "$out/base.txt" || { echo "STOP: 直しの入った src で dleam_peer_profile_test が通らない($out/base.txt)"; exit 3; }
bad=0
for m in "${mutants[@]}"; do
  name=${m%%@@*}; rest=${m#*@@}; file=${rest%%@@*}; rest=${rest#*@@}; from=${rest%%@@*}; to=${rest#*@@}
  [[ $name =~ $only ]] || continue
  restore
  n=$(FROM=$from python3 -c 'import os,sys; print(open(sys.argv[1]).read().count(os.environ["FROM"]))' "$front/src/$file")
  if [ "$n" != 1 ]; then echo "NOMATCH $name ($n)"; bad=1; continue; fi
  FROM=$from TO=$to python3 -c 'import os,sys; p=sys.argv[1]; s=open(p).read(); open(p,"w").write(s.replace(os.environ["FROM"], os.environ["TO"]))' "$front/src/$file"
  r=$(eunit "mut-$name")
  mut_judge "$name" "$r" "$(mut_failed_tests "$out/mut-$name.txt" dleam_peer_profile_test)" "${target[$name]:-}" || bad=1
done
restore
( cd "$front" && gleam build > "$out/restore.build.txt" 2>&1 )
exit $bad
