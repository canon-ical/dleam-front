#!/usr/bin/env bash
# IdP の token で SQL を流す口 POST /idp/sql(契約 2026-11-20_06 remote 便、設計 v0 の 3・4・7 節と完了 7〜11)を CI の台で通す。cluster.sh up の後。
#
#   idp-sql.sh      env: DLEAM_CI_PORT_BASE ほか(ports.sh)/ DLEAM_CI_DIR / DLEAM_CHECK_BIN(前段の画面の口の設定に path が要るだけ。この段は検査を走らせない)
#
# 本物の払い出し(tenant-provision.sh、cost 便の dleam.query_cost を含む)・台帳(ledger-provision.sh)・発行(tenant-role.sh)を手元の形で流し、
# 前段 a・b を画面の口つき(DLEAM_CI_SCREEN=1)で起こし直す。テナント is1・is2、is1 に role r1(orders を読み書き)・r2(secret を読むだけ)、
# 主体 P1 = github:101(r1)・P2 = github:102(r2)・P3 = github:103(r1 と r2)。is2 に r1 と P1。
#  7 分離:通る(P1 の r1 で orders を読み書き)と断り(別の role・宛先違い・role の省き・PG の権限・持ち主/出口/DDL の口・見る人の token・期限切れ・
#    接続文字列・外した次の要求)、tables は role ごとの表だけ、/sql に Bearer は 400 のまま
#  8 上限:select 句の SRF の 1e9 行が 500 行で切れて締め切りの前に返る(rows)・40 KiB の結果で bytes・1 行 64 KiB で row_too_large・65 KiB の sql は 400・
#    explain の ANALYZE の INSERT が残らない・synchronous_commit を下げた run は 42501・枠 2 本を塞ぐと 503 busy
#  9 cost:P1 の流した文が出て、P2 の文と前段の包む文が出ない
#  9b tables の返りの byte の切り:列 900 本の 1 つ目は row_too_large・1、20 表で bytes、返りは 32 KiB の中(remote2 便)
#  10 計量:meter.request の principal・client(IdP の道)と、鍵の道の行の NULL
#  11 /screen/access:console と同じ形の JWT(dleam-front+jwt)で、app_access の manage の主体は get・set_level が通り、行の無い主体は 403(H1b。invite は無い)
# 落ちたら FAIL idp-sql: … で止まる。直しを抜いた build で落ちることは idp-sql-mutants.sh(手で流す)。
set -euo pipefail
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
. "$here/ports.sh"
front_dir=$(cd "$here/../.." && pwd)
cluster=$here/cluster.sh
port_a=$DLEAM_PORT_A
front_a=$DLEAM_FRONT_A
sock=$("$cluster" sock)
ci=${DLEAM_CI_DIR:-$front_dir/.ci}
pg_bin=${PG_BIN:-/usr/lib/postgresql/18/bin}
check_bin=${DLEAM_CHECK_BIN:-$front_dir/../app/check/target/release/dleam-app-check}
jwks_port=$((DLEAM_CI_PORT_BASE + 37))
state=$ci/idp-state
sd=$ci/screen
T=$ci/idp-tmp
export PGPASSWORD=postgres
export DLEAM_INFRA_LOCAL=1 DLEAM_LOCAL_PG_BIN=$pg_bin DLEAM_LOCAL_HOME=$state DLEAM_LOCAL_SOCK=$sock DLEAM_LOCAL_PORT=$port_a PGUSER=postgres
fail() { echo "FAIL idp-sql: $*" >&2; exit 1; }
ok() { echo "ok   $*"; }
S() { psql -X -q -At -h "$sock" -p "$port_a" -U postgres -d "${1:-postgres}" -c "$2"; }
rm -rf "$state" "$sd" "$T"; mkdir -p "$state" "$sd/jwks" "$T" "$ci/forget-a"; chmod 700 "$sd"

drop_all() {
  for d in is1 is2; do S postgres "drop database if exists $d with (force)" >/dev/null 2>&1 || true; done
  for r in $(S postgres "select rolname from pg_roles where rolname ~ '^is[12]__' or rolname in ('is1', 'is2', 'dleam_ddl_is1', 'dleam_ddl_is2')" 2>/dev/null); do S postgres "drop role \"$r\"" >/dev/null 2>&1 || true; done
  S postgres "drop database if exists dleam_ledger with (force)" >/dev/null 2>&1 || true
  S postgres "drop role if exists dleam_front_ledger" >/dev/null 2>&1 || true
}
jwks_pid=
cleanup() {
  [ -z "$jwks_pid" ] || kill "$jwks_pid" 2>/dev/null || true
  drop_all
  cp "$ci/front-a.log" "$ci/idp-front-a.log" 2>/dev/null || true
  DLEAM_CI_SCREEN=0 "$cluster" front a stop >/dev/null 2>&1 || true; DLEAM_CI_SCREEN=0 "$cluster" front b stop >/dev/null 2>&1 || true
  DLEAM_CI_SCREEN=0 "$cluster" front a start >/dev/null 2>&1 || true; DLEAM_CI_SCREEN=0 "$cluster" front b start >/dev/null 2>&1 || true
  rm -rf "$T" "$sd"
}
trap cleanup EXIT
drop_all

# ---- 鍵・token・JWKS・設定(screen-front.sh と同じ形)
b64u() { base64 -w0 | tr '+/' '-_' | tr -d '='; }
printf 'k1 %s\n' "$(openssl rand -base64 32)" > "$sd/ledger.key"; chmod 600 "$sd/ledger.key"
cp "$sd/ledger.key" "$sd/ledger-b.key"; chmod 600 "$sd/ledger-b.key"
for who in worker company meta; do
  openssl genpkey -algorithm ed25519 -out "$sd/$who.pem" 2>/dev/null
  openssl pkey -in "$sd/$who.pem" -pubout -outform DER | tail -c 32 | b64u > "$sd/$who.pub"
done
openssl rand -hex 24 > "$sd/admin.token"; chmod 600 "$sd/admin.token"
"$here/screen_idp.escript" genkey "$sd"; mv "$sd/jwks.json" "$sd/jwks/jwks.json"
( cd "$sd/jwks" && exec python3 -m http.server "$jwks_port" --bind 127.0.0.1 >/dev/null 2>&1 ) &
jwks_pid=$!
ISS=https://idp.test
jq -n --arg key "$sd/ledger.key" --arg bin "$check_bin" --arg work "$sd/work" --arg w "$(cat "$sd/worker.pub")" --arg c "$(cat "$sd/company.pub")" --arg m "$(cat "$sd/meta.pub")" \
  --arg jwks "http://127.0.0.1:$jwks_port/jwks.json" --arg iss "$ISS" --arg tok "$(tr -d '\n' < "$sd/admin.token" | sha256sum | cut -d' ' -f1)" \
  '{crypt_key_file: $key, check_bin: $bin, work_dir: $work, worker_keys: [{kid: "w1", pub: $w}], worker_meta_keys: [{kid: "m1", pub: $m}], company_keys: [{kid: "c1", pub: $c}],
    issuers: [{iss: $iss, jwks: $jwks}], aud: "https://{id}.dleam.io", admin_token_sha256: $tok}' > "$sd/screen.json"

# ---- 台帳・テナント・role
export DLEAM_LEDGER_FRONT_PASSWORD=ledger-pass
rl() { "$here/roles-local.sh" "$sock" "$port_a" "$pg_bin" "$state" "$@"; }
rl ledger-provision >/dev/null
for t in is1 is2; do
  "$here/provision-local.sh" "$sock" "$port_a" "$pg_bin" "$state" "$t" >/dev/null
  PW=$(sed -n 's/^TENANT_PASSWORD=//p' "$state/tenants/$t.env")
  PGPASSWORD=$PW psql -X -q -h "$sock" -p "$port_a" -U "$t" -d "$t" -c "create table orders(id serial primary key, item text, qty int); create table secret(k text); insert into secret values ('top'); insert into orders (item, qty) values ('seed', 1)" >/dev/null
done
OW1=$(sed -n 's/^TENANT_PASSWORD=//p' "$state/tenants/is1.env"); OW2=$(sed -n 's/^TENANT_PASSWORD=//p' "$state/tenants/is2.env")
export DLEAM_CI_SCREEN=1
for n in a b; do "$cluster" front $n stop; done
for n in a b; do "$cluster" front $n start || fail "前段 $n が起きない(画面の口の設定)"; done
export DLEAM_FRONT_ADMIN_URL=http://127.0.0.1:$front_a/screen/admin DLEAM_FRONT_ADMIN_TOKEN_FILE=$sd/admin.token DLEAM_FORGET_DIR=$ci/forget-a
keys=$sd/rolekeys; mkdir -p "$keys"; chmod 700 "$keys"
rsh() { rl tenant-role "$@" >/dev/null 2>"$T/role.err" || { cat "$T/role.err" >&2; fail "role を発行できない: $*"; }; }
rsh create is1 r1 --type tables --tables orders:write --key-file "$keys/r1.env"
rsh create is1 r2 --type tables --tables secret:read --key-file "$keys/r2.env"
rsh create is2 r1 --type tables --tables orders:write --key-file "$keys/is2r1.env"
# tables の型の orders:write は id の sequence も要る(INSERT の serial)
for t in is1 is2; do S "$t" "grant usage on sequence orders_id_seq to ${t}__r1" >/dev/null; done
[ "$(S dleam_ledger "select count(*) from ledger.keys where database in ('is1', 'is2') and role <> database")" = 3 ] || fail "発行の台本が前段に鍵を預けていない"

# ---- 道具
tok() { "$here/screen_idp.escript" mint "$sd" "$ISS" "$1" "${2:-https://is1.dleam.io}" "${3:-300}" "${4:-idp1}" "${5:-front}"; }
bind_key() { curl -s -o "$T/bind" -w '%{http_code}' -XPOST "http://127.0.0.1:$front_a/screen/bind" -H "Neon-Connection-String: postgres://$1:$2@x/$1" --data-binary "$3"; }
bindj() { jq -cn --arg iss "$ISS" --arg op "$1" --arg role "$2" --arg sub "$3" '{op: $op, role: $role, iss: $iss, sub: $sub}'; }
# Q <token> <JSON 本文> [extra curl args...] → status、応答は $T/out
Q() { local t=$1 b=$2; shift 2; printf '%s' "$b" > "$T/body"; curl -s -o "$T/out" -w '%{http_code}' -XPOST "http://127.0.0.1:$front_a/idp/sql" -H "Authorization: Bearer $t" "$@" --data-binary @"$T/body"; }
run() { jq -cn --arg db "${4:-is1}" --arg sql "$2" --arg role "$1" --argjson params "${3:-[]}" '{op: "run", db: $db, sql: $sql, params: $params} + (if $role == "" then {} else {role: $role} end)'; }
code_is() { [ "$1" = "$2" ] || fail "$3(status $1、期待 $2): $(head -c 400 "${4:-$T/out}")"; }
err_is() { jq -e --arg e "$2" '.error == $e' "$1" >/dev/null || fail "error が $2 でない: $(head -c 300 "$1")"; }

c=$(bind_key is1 "$OW1" "$(bindj bind r1 github:101)"); code_is "$c" 200 "P1 を r1 に結べない" "$T/bind"
c=$(bind_key is1 "$OW1" "$(bindj bind r2 github:102)"); code_is "$c" 200 "P2 を r2 に結べない" "$T/bind"
c=$(bind_key is1 "$OW1" "$(bindj bind r1 github:103)"); code_is "$c" 200 "P3 を r1 に結べない" "$T/bind"
c=$(bind_key is1 "$OW1" "$(bindj bind r2 github:103)"); code_is "$c" 200 "P3 を r2 に結べない" "$T/bind"
c=$(bind_key is2 "$OW2" "$(bindj bind r1 github:101)"); code_is "$c" 200 "is2 の r1 に P1 を結べない" "$T/bind"
P1=$(tok github:101); P2=$(tok github:102); P3=$(tok github:103)

# ================= 7. 分離 =================
c=$(Q "$P1" "$(run r1 'insert into orders (item, qty) values ($1, $2) returning id, item' '["apple", 3]')"); code_is "$c" 200 "P1 が r1 で orders に書けない"
jq -e '.ok and .role == "is1__r1" and .db == "is1" and .rows[0][1] == "apple" and .command == "INSERT" and .rowCount == 1 and .truncated == null and (.request_id | length == 32) and (.fields | map(.name) == ["id", "item"])' "$T/out" >/dev/null || fail "run の形: $(head -c 400 "$T/out")"
c=$(Q "$P1" "$(run r1 'select item, qty from orders order by id')"); code_is "$c" 200 "P1 が r1 で orders を読めない"
jq -e '.rows == [["seed", "1"], ["apple", "3"]] and .command == "SELECT" and .rowCount == 2' "$T/out" >/dev/null || fail "読んだ行: $(head -c 400 "$T/out")"
c=$(Q "$P1" "$(run '' 'select current_user::text')"); code_is "$c" 200 "P1 が role を省いて流せない(結びが 1 つ)"
jq -e '.rows == [["is1__r1"]]' "$T/out" >/dev/null || fail "role を省いた P1 の role: $(head -c 300 "$T/out")"
ok "7 通る:P1 が is1 の r1 で orders を読み書き(列・行・command・rowCount・request_id)。結びが 1 つなら role を省ける"
c=$(Q "$P1" "$(run r2 'select k from secret')"); code_is "$c" 403 "P1 が結ばれていない r2 で流せた"; err_is "$T/out" not_bound
c=$(Q "$P1" "$(run r1 'select 1' '[]' is2)"); code_is "$c" 401 "is1 宛ての token が is2 に通った"; err_is "$T/out" bad_token
c=$(Q "$(tok github:101 https://is2.dleam.io)" "$(run r1 'select current_database()::text' '[]' is2)"); code_is "$c" 200 "is2 宛ての token で is2 の r1 が流れない"
jq -e '.rows == [["is2"]] and .role == "is2__r1"' "$T/out" >/dev/null || fail "is2 の結果: $(head -c 300 "$T/out")"
c=$(Q "$P3" "$(run '' 'select 1')"); code_is "$c" 400 "role を省いた P3(結び 2 つ)が流れた"; err_is "$T/out" role_required
c=$(Q "$P3" "$(run r2 'select k from secret')"); code_is "$c" 200 "P3 が r2 で secret を読めない"
c=$(Q "$P2" "$(run r2 'select * from orders')"); code_is "$c" 400 "P2 の r2 で orders が読めた"; err_is "$T/out" postgres
jq -e '.code == "42501" and (.message | test("permission denied")) and has("detail") and has("hint") and has("position")' "$T/out" >/dev/null || fail "PG の誤りの形: $(head -c 300 "$T/out")"
c=$(Q "$P1" "$(run is1 'select 1')"); code_is "$c" 403 "持ち主の role(label is1)が通った"; err_is "$T/out" role_not_allowed
c=$(Q "$P1" "$(run exit 'select 1')"); code_is "$c" 403 "出口の role が通った"; err_is "$T/out" role_not_allowed
c=$(Q "$P1" "$(run dleam_ddl_is1 'select 1')"); code_is "$c" 400 "DDL の口の role の名が通った"; err_is "$T/out" bad_role
c=$(Q "$P1" "$(run nosuch 'select 1')"); code_is "$c" 403 "発行していない role が通った"; err_is "$T/out" role_not_allowed
c=$(Q "$(tok github:101 https://is1-acme.dleam.app 300 idp1 viewer)" "$(run r1 'select 1')"); code_is "$c" 401 "見る人の token が通った"; err_is "$T/out" bad_token
c=$(Q "$(tok github:101 https://is1.dleam.io -60)" "$(run r1 'select 1')"); code_is "$c" 401 "期限切れの token が通った"; err_is "$T/out" bad_token
c=$(Q "$P1" "$(run r1 'select 1')" -H "Neon-Connection-String: postgres://is1:$OW1@x/is1"); code_is "$c" 400 "接続文字列つきの要求が通った"; err_is "$T/out" bad_request
c=$(curl -s -o "$T/out" -w '%{http_code}' -XPOST "http://127.0.0.1:$front_a/idp/sql" --data-binary "$(run r1 'select 1')"); code_is "$c" 401 "token 無しが通った"
c=$(curl -s -o "$T/out" -w '%{http_code}' -XPOST "http://127.0.0.1:$front_a/sql" -H "Authorization: Bearer $P1" -H "Neon-Connection-String: postgres://is1__r1:x@x/is1" --data-binary '{"query":"select 1","params":[]}')
code_is "$c" 400 "/sql に Bearer を付けた要求の扱いが替わった"
ok "7 断る:別の role 403 not_bound・宛先違い 401・role の省き(結び 2 つ)400 role_required・PG の権限 400 postgres 42501・持ち主/出口/発行していない role 403・DDL の口の名 400・見る人の token と期限切れ 401・接続文字列 400・/sql の Bearer は 400 のまま"
c=$(Q "$P1" '{"op":"tables","db":"is1","role":"r1"}'); code_is "$c" 200 "tables(r1)が通らない"
jq -e '[.tables[] | .name] == ["orders"] and (.tables[0].write and .tables[0].read and .tables[0].kind == "table") and (.tables[0].columns | map(.name) == ["id", "item", "qty"])' "$T/out" >/dev/null || fail "r1 の tables: $(head -c 400 "$T/out")"
c=$(Q "$P2" '{"op":"tables","db":"is1"}'); code_is "$c" 200 "tables(r2)が通らない"
jq -e '[.tables[] | .name] == ["secret"] and .tables[0].read and (.tables[0].write | not)' "$T/out" >/dev/null || fail "r2 の tables: $(head -c 400 "$T/out")"
ok "7 tables:r1 には orders(読み書き・列 3)だけ、r2 には secret(読むだけ)だけ"
c=$(bind_key is1 "$OW1" "$(bindj unbind r1 github:101)"); code_is "$c" 200 "P1 の結びを外せない" "$T/bind"
c=$(Q "$P1" "$(run r1 'select 1')"); code_is "$c" 403 "外した直後の P1 の要求が通った"; err_is "$T/out" not_bound
c=$(bind_key is1 "$OW1" "$(bindj bind r1 github:101)"); code_is "$c" 200 "P1 を r1 に結び直せない" "$T/bind"
ok "7 外した直後の次の要求は 403 not_bound(結びは要求のたびに台帳を引く)"

# ================= 8. 上限 =================
t0=$(date +%s%N)
c=$(Q "$P1" "$(run r1 'select generate_series(1, 1000000000)')"); code_is "$c" 200 "select 句の 1e9 行が返らない"
ms=$(( ($(date +%s%N) - t0) / 1000000 ))
jq -e '(.rows | length) == 500 and .truncated == {"reason": "rows", "returned": 500} and .command == null and .rows[499] == ["500"]' "$T/out" >/dev/null || fail "500 行で切れていない: $(jq -c '{n: (.rows | length), truncated, command}' "$T/out")"
(( ms < 10000 )) || fail "1e9 行の SELECT が締め切り(10 秒)の手前で返っていない(${ms} ms)"
c=$(Q "$P1" "$(run r1 'select generate_series(1, 500)')"); code_is "$c" 200 "ちょうど 500 行が返らない"
jq -e '(.rows | length) == 500 and .truncated == null and .rowCount == 500' "$T/out" >/dev/null || fail "ちょうど 500 行が切れた: $(jq -c '{n: (.rows | length), truncated}' "$T/out")"
c=$(Q "$P1" "$(run r1 "select repeat('x', 1000) from generate_series(1, 40)")"); code_is "$c" 200 "40 KiB の結果が返らない"
jq -e '.truncated.reason == "bytes" and (.rows | length) == .truncated.returned and (.rows | length) < 40 and (.rows | length) > 25' "$T/out" >/dev/null || fail "40 KiB で bytes に切れていない: $(jq -c '{n: (.rows | length), truncated}' "$T/out")"
[ "$(wc -c < "$T/out")" -lt 40000 ] || fail "切った応答が 40 KB を超える"
c=$(Q "$P1" "$(run r1 "select repeat('y', 65536)")"); code_is "$c" 200 "1 行 64 KiB が返らない"
jq -e '.truncated == {"reason": "row_too_large", "returned": 0} and .rows == []' "$T/out" >/dev/null || fail "row_too_large でない: $(head -c 300 "$T/out")"
c=$(Q "$P1" "$(run r1 "select '$(head -c 66560 /dev/zero | tr '\0' 'z')'")"); code_is "$c" 400 "65 KiB の sql が通った"; err_is "$T/out" too_large
ok "8 上限:select 句の 1e9 行は 500 行で rows に切れて ${ms} ms で返る(ちょうど 500 は切れない)・40 KiB の結果は bytes・1 行 64 KiB は row_too_large・65 KiB の sql は 400"
c=$(Q "$P1" "$(jq -cn '{op: "explain", db: "is1", role: "r1", sql: "insert into orders (item, qty) values ($1, $2)", params: ["ghost", 9], analyze: true}')"); code_is "$c" 200 "explain(analyze)が通らない"
jq -e '.generic[0].Plan["Node Type"] == "ModifyTable" and .analyze[0].Plan["Node Type"] == "ModifyTable" and (.pages | type == "number") and (.du | type == "number") and .analyze_skipped == null' "$T/out" >/dev/null || fail "explain の形: $(head -c 400 "$T/out")"
[ "$(S is1 "select count(*) from orders where item = 'ghost'")" = 0 ] || fail "explain の ANALYZE の INSERT が残った"
c=$(Q "$P1" "$(jq -cn '{op: "explain", db: "is1", role: "r1", sql: "select * from orders where id = $1", analyze: true}')"); code_is "$c" 200 "params の足りない explain が通らない"
jq -e '.generic != null and .analyze == null and .analyze_skipped == "params" and .pages == null' "$T/out" >/dev/null || fail "params が合わない ANALYZE を流した: $(head -c 300 "$T/out")"
c=$(Q "$P1" "$(jq -cn '{op: "explain", db: "is1", role: "r1", sql: "select 1; commit"}')"); code_is "$c" 400 "explain に ; commit が通った"
jq -e '.code == "42601"' "$T/out" >/dev/null || fail "; commit の誤り: $(head -c 300 "$T/out")"
ok "8 explain:GENERIC_PLAN と ANALYZE の 2 段(pages・du)、ANALYZE の INSERT は残らない、params の数が合わなければ ANALYZE を流さない、; commit は 42601"
c=$(Q "$P1" "$(run r1 "select pg_catalog.set_config('synchronous_commit', 'off', true)")"); code_is "$c" 400 "synchronous_commit を下げた run が通った"
jq -e '.code == "42501"' "$T/out" >/dev/null || fail "synchronous_commit の誤り: $(head -c 300 "$T/out")"
( Q "$P1" "$(run r1 'select pg_sleep(5)')" > "$T/slow1.code"; cp "$T/out" "$T/slow1.out" ) &
s1=$!
sleep 0.3
( c2=$(curl -s -o "$T/slow2.out" -w '%{http_code}' -XPOST "http://127.0.0.1:$front_a/idp/sql" -H "Authorization: Bearer $P2" --data-binary '{"op":"run","db":"is1","sql":"select pg_sleep(5)"}'); echo "$c2" > "$T/slow2.code" ) &
s2=$!
sleep 0.5
c=$(curl -s -o "$T/busy.out" -w '%{http_code}' -XPOST "http://127.0.0.1:$front_a/idp/sql" -H "Authorization: Bearer $P3" --data-binary '{"op":"run","db":"is1","role":"r1","sql":"select 1"}')
wait $s1 $s2 || true
code_is "$c" 503 "枠 2 本を塞いだ時の 3 本目が 503 でない" "$T/busy.out"; err_is "$T/busy.out" busy
ok "8 synchronous_commit を下げた run は 42501・DB の枠 2 本を塞ぐと 3 本目は 503 busy"

# ================= 9. cost =================
c=$(Q "$P1" "$(run r1 'select item from orders where qty > $1 /* p1-shape */' '[0]')"); code_is "$c" 200 "P1 の形の文が流れない"
c=$(Q "$P2" "$(run r2 'select k from secret where k <> $1 /* p2-shape */' '["x"]')"); code_is "$c" 200 "P2 の形の文が流れない"
c=$(Q "$P1" '{"op":"cost","db":"is1","role":"r1"}'); code_is "$c" 200 "cost(r1)が通らない"
jq -e '[.shapes[].query] | any(test("p1-shape"))' "$T/out" >/dev/null || fail "P1 の文が cost に出ない: $(head -c 600 "$T/out")"
jq -e '[.shapes[].query] | any(test("p2-shape|SET CONSTRAINTS|DISCARD|dleam\\$|synchronous_standby_names|wal_bytes|pg_is_in_recovery|query_cost")) | not' "$T/out" >/dev/null || fail "cost に他の role の文か前段の包む文が出た: $(jq -c '[.shapes[].query]' "$T/out")"
jq -e '(.shapes | length) <= 20 and (.shapes[0] | has("du") and has("calls") and has("mean_ms"))' "$T/out" >/dev/null || fail "cost の形: $(head -c 300 "$T/out")"
c=$(Q "$P2" '{"op":"cost","db":"is1"}'); code_is "$c" 200 "cost(r2)が通らない"
jq -e '([.shapes[].query] | any(test("p2-shape"))) and ([.shapes[].query] | any(test("p1-shape")) | not)' "$T/out" >/dev/null || fail "r2 の cost: $(jq -c '[.shapes[].query]' "$T/out")"
ok "9 cost:P1 の文が r1 の cost に出て、P2 の文・前段の包む文・cost 自身は出ない(r2 はその逆)"

# ================= 9b. tables・cost の返りの byte の切り(remote2 便。tables は 200 表で切るだけだった) =================
# 列が 900 本の表を 1 つ目(a_wide)に:列を頭から入るだけに切って row_too_large・1。返りは 32 KiB の中
S is1 "create table a_wide ($(for i in $(seq 1 900); do printf 'c%d text, ' "$i"; done) z text)" >/dev/null
S is1 "grant select on a_wide to is1__r2" >/dev/null
c=$(Q "$P2" '{"op":"tables","db":"is1"}'); code_is "$c" 200 "列の多い表で tables が通らない"
jq -e '.truncated == {"reason": "row_too_large", "returned": 1} and (.tables | length == 1) and .tables[0].name == "a_wide" and (.tables[0].columns | length > 100 and length < 900)' "$T/out" >/dev/null || fail "1 つ目の表の切り: $(head -c 300 "$T/out")"
[ "$(wc -c < "$T/out")" -le 33000 ] || fail "tables の返りが 32 KiB を超えた: $(wc -c < "$T/out")"
S is1 "drop table a_wide" >/dev/null
# 列 40 本の表 20 個(1 つ 3 KiB 前後、合わせて 56 KiB):入る分だけ頭から返して bytes
for i in $(seq -w 1 20); do
  S is1 "create table m$i ($(for k in $(seq 1 39); do printf 'column_%d text, ' "$k"; done) z text)" >/dev/null
  S is1 "grant select on m$i to is1__r2" >/dev/null
done
c=$(Q "$P2" '{"op":"tables","db":"is1"}'); code_is "$c" 200 "表の多い tables が通らない"
jq -e '.truncated.reason == "bytes" and .truncated.returned == (.tables | length) and (.tables | length > 3 and length < 20) and .tables[0].name == "m01"' "$T/out" >/dev/null || fail "表の byte の切り: $(head -c 300 "$T/out")"
[ "$(wc -c < "$T/out")" -le 33000 ] || fail "tables の返りが 32 KiB を超えた: $(wc -c < "$T/out")"
for i in $(seq -w 1 20); do S is1 "drop table m$i" >/dev/null; done
c=$(Q "$P2" '{"op":"tables","db":"is1"}'); code_is "$c" 200 "切りの後の tables が通らない"
jq -e '.truncated == null and ([.tables[].name] == ["secret"])' "$T/out" >/dev/null || fail "切りが残った: $(head -c 300 "$T/out")"
ok "9b tables:列 900 本の 1 つ目は列を切って row_too_large・1、20 表 56 KiB は bytes で頭から(いずれも返りが 32 KiB の中)、戻すと切りが消える"

# ================= 10. 計量 =================
c=$(Q "$P1" "$(run r1 'select 4242')"); code_is "$c" 200 "記録を見る要求が通らない"
RID=$(jq -r .request_id "$T/out")
c=$(curl -s -o "$T/sqlout" -w '%{http_code}' -XPOST "http://127.0.0.1:$front_a/sql" -H "Neon-Connection-String: postgres://is1__r1:$(sed -n 's/^TENANT_PASSWORD=//p' "$keys/r1.env")@is1.dleam.io/is1" -H "Neon-Raw-Text-Output: true" --data-binary '{"query":"select 1","params":[]}')
code_is "$c" 200 "鍵の道(/sql)の r1 が流れない" "$T/sqlout"
SRID=$(curl -s -D - -o /dev/null -XPOST "http://127.0.0.1:$front_a/sql" -H "Neon-Connection-String: postgres://is1__r1:$(sed -n 's/^TENANT_PASSWORD=//p' "$keys/r1.env")@is1.dleam.io/is1" -H "Neon-Raw-Text-Output: true" --data-binary '{"query":"select 2","params":[]}' | tr -d '\r' | sed -n 's/^dleam-request-id: //Ip')
for _ in $(seq 1 30); do [ "$(S dleam_meter "select count(*) from meter.request where request_id in ('$RID', '$SRID')")" = 2 ] && break; sleep 0.2; done
[ "$(S dleam_meter "select principal || '|' || client || '|' || database || '|' || role || '|' || kind || '|' || authed from meter.request where request_id = '$RID'")" = 'github:101|https://claude.ai/test|is1|is1__r1|single|true' ] \
  || fail "meter.request の IdP の道の行: $(S dleam_meter "select row_to_json(r) from meter.request r where request_id = '$RID'")"
[ "$(S dleam_meter "select count(*) from meter.statement where request_id = '$RID'")" = 1 ] || fail "meter.statement に IdP の道の文の行が無い"
[ "$(S dleam_meter "select coalesce(principal, 'NULL') || '|' || coalesce(client, 'NULL') || '|' || role from meter.request where request_id = '$SRID'")" = 'NULL|NULL|is1__r1' ] || fail "鍵の道(/sql)の行($SRID)が無いか principal・client が NULL でない: $(S dleam_meter "select row_to_json(r) from meter.request r where request_id = '$SRID'")"
[ "$(S dleam_meter "select count(*) from meter.request where principal is not null and (role is null or role <> 'is1__r1' and role <> 'is1__r2' and role <> 'is2__r1')")" = 0 ] || fail "IdP の道の行に発行した role でない行がある"
ok "10 計量:/idp/sql の行に principal(github:101)・client(JWT の client_id)・role・kind single、meter.statement に 1 行。鍵の道の行は principal・client が NULL"

# ================= 11. Dleam Access(/screen/access を dleam-front+jwt で) =================
# H1a:App(ledger.apps。所有者は App の列)と、その版
S dleam_ledger "insert into ledger.apps (database, app, org, owner) values ('is1', 'board', 'acme', 'sub:github:101'); insert into ledger.screens (database, app, version, role, put_by, bundle_sha256) values ('is1', 'board', 1, 'is1__r1', 'sub:github:101', repeat('0', 64))" >/dev/null
ACC() { curl -s -o "$T/acc" -w '%{http_code}' -XPOST "http://127.0.0.1:$front_a/screen/access" -H "Authorization: Bearer $1" --data-binary "$2"; }
# H1b:誰が管理できるかは console の写し ledger.app_access(ここでは台帳へ直に置く)。P1 は manage、P2 は use
S dleam_ledger "insert into ledger.app_access (database, app, principal, perm, rev) values ('is1', 'board', 'sub:github:101', 'manage', 1), ('is1', 'board', 'sub:github:102', 'use', 1); insert into ledger.app_access_revs (database, app, rev) values ('is1', 'board', 1)" >/dev/null
c=$(ACC "$P1" '{"op":"get","db":"is1","app":"board"}'); code_is "$c" 200 "manage の P1 の get が通らない" "$T/acc"
jq -e '.you == "manage" and ([.access.entries[].principal] | index("sub:github:102")) != null' "$T/acc" >/dev/null || fail "get に使える人が出ない: $(head -c 400 "$T/acc")"
c=$(ACC "$P1" '{"op":"set_level","db":"is1","app":"board","level":"designated"}'); code_is "$c" 200 "manage の P1 の set_level が通らない" "$T/acc"
c=$(ACC "$P1" '{"op":"invite","db":"is1","app":"board","sub":"github:102"}'); code_is "$c" 400 "無くした invite が通った" "$T/acc"
c=$(ACC "$P3" '{"op":"get","db":"is1","app":"board"}'); code_is "$c" 403 "app_access に行の無い P3 の get が通った" "$T/acc"
ok "11 /screen/access:dleam-front+jwt の manage の P1 で get・set_level が通り、行の無い P3 は 403、無くした invite は 400(H1b)"

echo "idp-sql: all passed"
