#!/usr/bin/env bash
# 便 x-relay の「壊した build で落ちること」のうち、本物の 2 クラスタでしか見えない物(dleam_ws の持ち主の引き・回し返さない・
# 柵の drainer に見える)。壊した src で shipment を作り直し、段 cluster-up と route(route.mjs の x-relay)を流して、route の段が
# 落ちることを見る。落ちなければ MISSED で、最後に非 0。src は終わりに元へ戻す(trap)。
#
#   xrelay-route-mutants.sh [名の正規表現]      env は run.sh と同じ(DLEAM_CI_DIR ほか。PATH に PG 18・node・Gleam・OTP)
#
# 1 つの壊し方で台と DO を起こし直して段 route を全部流す(c8a.xlarge で 1 本数分)。試しは母艦で流さない(役員 11-28)
set -uo pipefail
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
front=$(cd "$here/../.." && pwd)
only=${1:-.}
out=${XRR_OUT:-$front/.ci/xr-route-mutants}; rm -rf "$out"; mkdir -p "$out"
backup=$(mktemp -d); cp "$front"/src/*.erl "$backup/"
restore() { cp "$backup"/*.erl "$front/src/"; }
trap restore EXIT
# 段 route の前に要る段だけ流す(gleam-test・format は直しの入った src で別に流す)
skip='^(gleam-test|gleam-format|fixtures|drivers-1\.1\.0|drivers-1\.0\.2|smoke|roles-script|roles-front|screen-check-build|screen-front|idp-sql|limits|write|ddl|sampler|ws-test-build|ws-prod-guard|ws-fronts-test-build|ws-1\.1\.0|ws-1\.0\.2|ws-primary|ws-limits|ws-meter|tcp|reserved|ws-workerd|ws-fronts-prod-build|primary|isolation|ws-failover)$'

# 名@@ファイル@@元@@替え
mutants=(
  # 他のクラスタから継がれてきた session が持ち主でない時も、もう 1 段継ぐ(回し返す)
  'resend@@dleam_ws.erl@@{moved, Owner, Url, Version} when Routed =:= undefined ->@@{moved, Owner, Url, Version} ->'
  # 継がずに閉じる(便の前の形:持ち主が他のクラスタなら 57P03)
  'no-relay@@dleam_ws.erl@@undefined -> relay_cluster(Owner, Url, Version, Raw, St);@@undefined -> cluster_unreachable(Owner, Url, St);'
  # 継がれてきた session が柵を通らない(持ち主の drainer に見えない)
  'drainer-blind@@dleam_ws.erl@@    case dleam_route:ws_admit(Db, Deadline) of
        local -> route_node(St, Raw, Deadline);@@    case case Routed of undefined -> dleam_route:ws_admit(Db, Deadline); _ -> local end of
        local -> route_node(St, Raw, Deadline);'
  # 継いだ先(ssl)から来る byte を client へ渡さない
  'ssl-relay-dropped@@dleam_ws.erl@@handle({ssl, Sock, Bin}, #{relay := Sock} = St) -> relay_bytes(Sock, Bin, St);@@handle({ssl, _Sock, _Bin}, #{relay := _} = St) -> loop(St);'
)

run_route() { # $1 = 印
  local d=$DLEAM_CI_DIR.mut; rm -rf "$d"
  ( cd "$front" && gleam export erlang-shipment > "$out/$1.build.txt" 2>&1 ) || { echo "BUILD_FAIL"; return 0; }
  DLEAM_CI_DIR=$d DLEAM_CI_SKIP=$skip bash "$here/run.sh" > "$out/$1.txt" 2>&1
  local rc=$?
  cp "$d/logs/route.txt" "$out/$1.route.txt" 2>/dev/null
  echo "rc=$rc $(grep -E '^(ok|FAIL) +route ' "$out/$1.txt" | cut -c1-80) $(grep -aE '^not ok|✖|AssertionError' "$out/$1.route.txt" 2>/dev/null | head -n 1 | cut -c1-160)"
}

bad=0
for m in "${mutants[@]}"; do
  name=${m%%@@*}; rest=${m#*@@}; file=${rest%%@@*}; rest=${rest#*@@}; from=${rest%%@@*}; to=${rest#*@@}
  [[ $name =~ $only ]] || continue
  restore
  n=$(FROM=$from python3 -c 'import os,sys; print(open(sys.argv[1]).read().count(os.environ["FROM"]))' "$front/src/$file")
  if [ "$n" != 1 ]; then echo "NOMATCH $name ($n)"; bad=1; continue; fi
  FROM=$from TO=$to python3 -c 'import os,sys; p=sys.argv[1]; s=open(p).read(); open(p,"w").write(s.replace(os.environ["FROM"], os.environ["TO"]))' "$front/src/$file"
  r=$(run_route "mut-$name")
  case $r in
    rc=0*) echo "MISSED $name :: $r"; bad=1;;
    *BUILD_FAIL*) echo "BUILD_FAIL $name"; bad=1;;
    *) echo "KILLED $name :: $r";;
  esac
done
restore
( cd "$front" && gleam export erlang-shipment > "$out/restore.build.txt" 2>&1 )
exit $bad
