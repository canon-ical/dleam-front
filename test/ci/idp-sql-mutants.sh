#!/usr/bin/env bash
# 段 idp-sql の「直しを抜いた build で落ちること」(契約 2026-11-20_06 remote 便の完了の条件)。
#
#   idp-sql-mutants.sh [名の正規表現]     env: DLEAM_CI_PORT_BASE ほか(idp-sql.sh と同じ)。cluster.sh up の後
#
# 守りを 1 つずつ抜いた src で erlang-shipment を作り直し、idp-sql.sh を流して落ちる(FAIL idp-sql)ことを見る。
# 落ちなければ MISSED で、最後に非 0 で終わる。src は終わりに元へ戻して作り直す(落ちても trap で戻す)。
# 元の文字列が file にちょうど 1 回ある物だけを替える(当たらなくなった壊し方は BROKEN で非 0)。
set -euo pipefail
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
front=$(cd "$here/../.." && pwd)
only=${1:-.}
ci=${DLEAM_CI_DIR:-$front/.ci}
logs=$ci/idp-mutants; rm -rf "$logs"; mkdir -p "$logs"
backup=$ci/idp-mutants-src; rm -rf "$backup"; mkdir -p "$backup"
cp "$front"/src/*.erl "$backup/"
restore() { cp "$backup"/*.erl "$front/src/"; (cd "$front" && gleam export erlang-shipment >/dev/null 2>&1) || true; }
trap restore EXIT

# 名@@ファイル@@元@@替え
mutants=(
  'run-without-row-limit@@dleam_idp_sql.erl@@#{max_rows => conf(max_rows) + 1}@@#{max_rows => 0}'
  'explain-commits@@dleam_idp_sql.erl@@#{finish => rollback}@@#{finish => commit}'
  'no-byte-cut@@dleam_idp_sql.erl@@    Size = iolist_size(json:encode(Cells)) + 1,
    case Bytes + Size > MaxBytes of@@    Size = iolist_size(json:encode(Cells)) + 1,
    case false of'
  'tables-no-byte-cut@@dleam_idp_sql.erl@@cut_items(Listed, conf(max_result_bytes), fun trim_columns/2)@@{Listed, null}'
  'meter-without-identity@@dleam_idp_sql.erl@@    dleam_meter:identity(Sub, Client),@@    _ = {Sub, Client},'
  'accepts-connection-string@@dleam_idp_sql.erl@@    h(Headers, <<"neon-connection-string">>) =:= undefined@@    true'
  'tables-ignore-privileges@@dleam_idp_sql.erl@@"and (pg_catalog.has_column_privilege(c.oid, a.attnum, '"'"'SELECT'"'"') or pg_catalog.has_column_privilege(c.oid, a.attnum, '"'"'INSERT, UPDATE'"'"')) "@@""'
  'idp-skips-binding-check@@dleam_idp_path.erl@@            false -> throw({err, {403, <<"not_bound">>, <<"your account is not bound to this role">>}});@@            false -> ok;'
)

missed=0 broken=0
for m in "${mutants[@]}"; do
  name=${m%%@@*}; rest=${m#*@@}; file=${rest%%@@*}; rest=${rest#*@@}; from=${rest%%@@*}; to=${rest#*@@}
  [[ $name =~ $only ]] || continue
  cp "$backup"/*.erl "$front/src/"
  if ! FROM=$from TO=$to python3 - "$front/src/$file" <<'EOF'
import os, sys
p = sys.argv[1]; s = open(p).read(); f = os.environ['FROM']
if s.count(f) != 1: sys.exit(1)
open(p, 'w').write(s.replace(f, os.environ['TO']))
EOF
  then echo "BROKEN $name(元の文字列が $file にちょうど 1 回ない)"; broken=1; continue; fi
  if ! (cd "$front" && gleam export erlang-shipment > "$logs/$name.build.txt" 2>&1); then echo "BROKEN $name(build が通らない ── $logs/$name.build.txt)"; broken=1; continue; fi
  if "$here/idp-sql.sh" > "$logs/$name.txt" 2>&1; then
    echo "MISSED $name(壊しても段 idp-sql が通った)"; missed=1
  else
    echo "caught $name ── $(grep -m1 '^FAIL' "$logs/$name.txt" | cut -c1-200)"
  fi
done
[[ $missed = 0 && $broken = 0 ]] || exit 1
echo "idp-sql-mutants: all caught"
