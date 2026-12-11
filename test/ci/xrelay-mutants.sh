#!/usr/bin/env bash
# 便 x-relay の「壊した build で落ちること」:/v2・TCP の口の session のクラスタの間の継ぎの 1 行目の印と mTLS の口の分け
# (test/dleam_xrelay_test.erl)。持ち主の引き・回し返さない・柵の drainer は本物の 2 クラスタの段 route(route.mjs の x-relay)が見る。
#
#   xrelay-mutants.sh [名の正規表現]
#
# 直しを 1 つずつ壊した src で gleam build し、dleam_xrelay_test の eunit が落ちることを見る。落ちなければ MISSED で、最後に非 0。
# 元の字が src にちょうど 1 回ある物だけを替える(当たらなければ NOMATCH で非 0)。src は終わりに元へ戻す(trap)。
# 試しは母艦で流さない(役員 11-28)。binbox の台で流す(build/x-relay/front-box.sh の mutants)。
set -uo pipefail
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
front=$(cd "$here/../.." && pwd)
only=${1:-.}
out=${XR_OUT:-$front/.ci/xr-mutants}; rm -rf "$out"; mkdir -p "$out/ebin"
backup=$(mktemp -d); cp "$front"/src/*.erl "$backup/"
restore() { cp "$backup"/*.erl "$front/src/"; }
trap restore EXIT
. "$here/mutants-lib.sh"

HOST_CHECK="{customize_hostname_check, [{match_fun, public_key:pkix_verify_hostname_match_fun(https)}]}
                    | tls_opts()],"
# 名@@ファイル@@元@@替え
mutants=(
  # 印の版を見ない(DLEAM-XR2 などの知らない印を受ける)
  'unknown-mark@@dleam_route.erl@@[Magic | _] when Magic =/= ?SESSION_MAGIC ->@@[Magic | _] when Magic =:= <<"never">> ->'
  # 自分のクラスタから来た印(回し返し)を受ける
  'self-mark@@dleam_route.erl@@{ok, #{from := Self}} ->@@{ok, #{from := <<"no such cluster">>}} ->'
  # 版の数を確かめない(負の版・長すぎる版を受ける)
  'version-unchecked@@dleam_route.erl@@V when V >= 0, byte_size(B) =< 20 -> V;@@V -> V;'
  # 印のある接続も HTTP の口へ継ぐ(session として分けない)
  'mark-to-http@@dleam_route.erl@@{session, Line, Rest} -> routed_session(S, Line, Rest);@@{session, Line, Rest} -> http_relay(S, <<Line/binary, "\n", Rest/binary>>);'
  # HTTP の要求の読んだ頭を前段の口へ渡さない
  'http-head-dropped@@dleam_route.erl@@ok = gen_tcp:send(C, Head),@@_ = Head,'
  # 回す側が相手の証明書を確かめない
  'connect-verify-none@@dleam_route.erl@@Opts = [binary, {active, false}, {nodelay, true}, {verify, verify_peer},@@Opts = [binary, {active, false}, {nodelay, true}, {verify, verify_none},'
  # 回す側が相手の名(IP の SAN)を確かめない
  "connect-any-name@@dleam_route.erl@@$HOST_CHECK@@{customize_hostname_check, [{match_fun, fun(_, _) -> true end}]} | tls_opts()],"
  # 回す側の 1 行目に写しの版を載せない
  'line-no-version@@dleam_route.erl@@Base = [?SESSION_MAGIC, " ", Id, " ", cluster(), " ", integer_to_binary(Version), " ", I],@@Base = [?SESSION_MAGIC, " ", Id, " ", cluster(), " ", I],'
)

# 狙いの試し(その壊しが落とすはずの eunit の項の名の正規表現。`|` で並べる。mutants-lib.sh の頭と README の「壊しの表」)
declare -A target=(
  [unknown-mark]='refuse_test'
  [self-mark]='listener|refuse_test'
  [version-unchecked]='refuse_test'
  [mark-to-http]='listener'
  [http-head-dropped]='listener'
  [connect-verify-none]='listener'
  [connect-any-name]='listener'
  [line-no-version]='line_round_trip_test'
)

eunit() { # $1 = log
  ( cd "$front" && gleam build > "$out/$1.build.txt" 2>&1 ) || { echo "BUILD_FAIL"; return 0; }
  erlc -o "$out/ebin" "$front/test/dleam_xrelay_test.erl" > "$out/$1.erlc.txt" 2>&1 || { echo "ERLC_FAIL"; return 0; }
  ( cd "$front" && erl -noshell -pa "$out/ebin" -pa build/dev/erlang/*/ebin -eval '
      R = eunit:test([dleam_xrelay_test], [verbose]),
      io:format("EUNIT_RESULT ~p~n", [R]), halt(case R of ok -> 0; _ -> 1 end).' > "$out/$1.txt" 2>&1 )
  local rc=$?
  echo "rc=$rc $(grep -E 'All [0-9]+ tests passed|Failed: [0-9]+' "$out/$1.txt" | tail -n1)"
}

echo "base: $(eunit base)"
grep -q 'All [0-9]* tests passed' "$out/base.txt" || { echo "STOP: 直しの入った src で dleam_xrelay_test が通らない($out/base.txt)"; exit 3; }
bad=0
for m in "${mutants[@]}"; do
  name=${m%%@@*}; rest=${m#*@@}; file=${rest%%@@*}; rest=${rest#*@@}; from=${rest%%@@*}; to=${rest#*@@}
  [[ $name =~ $only ]] || continue
  restore
  n=$(FROM=$from python3 -c 'import os,sys; print(open(sys.argv[1]).read().count(os.environ["FROM"]))' "$front/src/$file")
  if [ "$n" != 1 ]; then echo "NOMATCH $name ($n)"; bad=1; continue; fi
  FROM=$from TO=$to python3 -c 'import os,sys; p=sys.argv[1]; s=open(p).read(); open(p,"w").write(s.replace(os.environ["FROM"], os.environ["TO"]))' "$front/src/$file"
  r=$(eunit "mut-$name")
  mut_judge "$name" "$r" "$(mut_failed_tests "$out/mut-$name.txt" dleam_xrelay_test)" "${target[$name]:-}" || bad=1
done
restore
( cd "$front" && gleam build > "$out/restore.build.txt" 2>&1 )
exit $bad
