#!/usr/bin/env bash
# Dleam App の画面の口(契約 2026-11-20_03 front 便)を CI の台で通す。cluster.sh up の直後の状態から始める。
#
#   screen-front.sh      env: DLEAM_PORT_A / DLEAM_FRONT_A / DLEAM_CI_DIR / DLEAM_CHECK_BIN
#
# 本物の払い出し(tenant-provision.sh)・台帳(ledger-provision.sh)・発行(tenant-role.sh。前段の預かる鍵の置き替えを含む)を手元の形で流し、
# 前段 a・b を画面の口つき(DLEAM_CI_SCREEN=1)で起こし直して、本物の dleam-app-check・本物の epgsql の道で /screen* を叩く。
# 2 テナント(sc1_acme・sc2_acme)・sc1_acme の 3 role(r1 は orders に書ける・r2 は secret だけ読める・rro は orders を読むだけ)。
#  A 鍵の道:置く・流す・預かる(暗号・平文が台帳に無い)・版と 24 時間・外し
#  B 拒否:登録に無い指紋・他の DB の指紋・別の画面の指紋(P1-7)・本文の直送・署名の誤り・期限・引数の数・READ ONLY
#  C IdP の道:結び・role が違う主体・結ばれていない role・持ち主の role・DDL の口の role・外された主体の次の要求・付け替え・app_access の manage(H1b)
#  D 回し:tenant-role.sh rotate が預かった鍵を同じ操作で置き替える(古い鍵が通らない・画面が止まらない)・forget が 2 台の前段に届く・暗号の鍵の rekey
#  E 接続:3 つの role の画面を交互に流しても、database の接続上限 2 の台で 53300 にならない(P1-3)
#  F(front2 便)持ち主の鍵で発行した role の画面(P1-12)・読む文は READ ONLY(P1-13)・回しで古い session を切る(roles P1-1)・暗号の鍵の配りと回し
#    (母艦の正本→2 台、rekey が 2 台の前段に読み直させる。P1-1)・移しの窓の中の断り(roles P1-5)・database を消す時の台帳の掃除(P1-5)
#  F private の見る人(便 private):見る人の token(typ dleam-app-viewer+jwt)を前段が確かめ、主体を token から取る。token 無し・Worker の言う sub・iss だけ・typ 違い・
#    宛先違い・他の host・期限切れ・寿命超過・知らない kid/issuer・app_access に行の無い人(画面の role に結ばれただけの人を含む。H1b)・別のテナント・use の人・
#    外した次の要求・`@visitor` は token の主体
#  G Dleam Access(/screen/access)の認可(H1b):app_access の manage・use・行無し・apps.owner というだけ・持ち主の鍵・当社の署名・他のテナント・無くした口(removed_op)
#  G2 使える人の写し(/screen/admin の app_access_replace。H1b):署名・request_id・形・無い App・rev(新しい・同じ・違う中身・古い・消して作り直した App)
#  H password の券:1 回だけ・10 分・その database の物・同じ画面の新しい券が前の券を殺す・見せ方が替われば使えない・券と合言葉が log と台帳の audit に無い
#  I(keys 便)鍵の預かり(POST /screen/keys):put_next(持ち主の鍵の SCRAM で確かめ、次の鍵を今と並べて置く)→ verifier が台に当たる前は今で通る → 当たった後は次で通って今へ移る。
#    次が置かれていない時の 28P01 は止まる・今の鍵の無い role は今として置く・delete(revoke の後)・status・断り・値が応答/log/audit/台帳に出ない・rekey が次も暗号し直す
#  J(keys 便)結びの外し(当社の署名)・プランの替えで止める(suspend・resume・meta の suspended・403 suspended)・台帳の掃除(drop。作り直した database が何も引き継がない)
# 落ちたら FAIL <段> で止まる。壊した build で落ちることは screen-front-mutants.sh が見る。
set -euo pipefail
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
. "$here/ports.sh"
front_dir=$(cd "$here/../.." && pwd)
cluster=$here/cluster.sh
port_a=$DLEAM_PORT_A
front_a=$DLEAM_FRONT_A
front_b=$DLEAM_FRONT_B
sock=$("$cluster" sock)
ci=${DLEAM_CI_DIR:-$front_dir/.ci}
pg_bin=${PG_BIN:-/usr/lib/postgresql/18/bin}
check_bin=${DLEAM_CHECK_BIN:-$front_dir/../app/check/target/release/dleam-app-check}
jwks_port=$((DLEAM_CI_PORT_BASE + 37))
deploy_port=$((DLEAM_CI_PORT_BASE + 38))   # 置く側の Worker の偽物(deploy_stub.py。deploy-a 便)
state=$ci/screen-state
sd=$ci/screen
T=$ci/screen-tmp
export PGPASSWORD=postgres
# infra/screen-key.sh は、移しの窓の中の database を断るために台の PG を引く(lib.sh の move_window_reason)。手元の台の形で流す
export DLEAM_INFRA_LOCAL=1 DLEAM_LOCAL_PG_BIN=$pg_bin DLEAM_LOCAL_HOME=$state DLEAM_LOCAL_SOCK=$sock DLEAM_LOCAL_PORT=$port_a PGUSER=postgres
fail() { echo "FAIL screen-front: $*" >&2; exit 1; }
ok() { echo "ok   $*"; }
S() { psql -X -q -At -h "$sock" -p "$port_a" -U postgres -d "${1:-postgres}" -c "$2"; }
[ -x "$check_bin" ] || fail "dleam-app-check が無い: $check_bin(app/check で cargo build --release)"
rm -rf "$state" "$sd" "$T"; mkdir -p "$state" "$sd/jwks" "$T" "$ci/forget-a"; chmod 700 "$sd"
# 前の回の /screen の計量の行を消す(計量の段 ── meter 便 ── が今の回の行だけを見る。台は cluster.sh up から使い回す)
S dleam_meter "delete from meter.request where screen is not null or sha256 is not null" >/dev/null

# ---- 後片付け
jwks_pid=
deploy_pid=
cleanup() {
  [ -z "$jwks_pid" ] || kill "$jwks_pid" 2>/dev/null || true
  [ -z "$deploy_pid" ] || kill "$deploy_pid" 2>/dev/null || true
  S postgres "drop database if exists sc1_acme with (force)" >/dev/null 2>&1 || true
  S postgres "drop database if exists sc2_acme with (force)" >/dev/null 2>&1 || true
  S postgres "drop database if exists sc3_acme with (force)" >/dev/null 2>&1 || true
  S postgres "drop database if exists sc4_acme with (force)" >/dev/null 2>&1 || true
  for r in $(S postgres "select rolname from pg_roles where rolname ~ '^sc[1-4]_acme__' or rolname in ('sc1_acme', 'sc2_acme', 'sc3_acme', 'sc4_acme', 'dleam_ddl_sc1_acme', 'dleam_ddl_sc2_acme', 'dleam_ddl_sc3_acme', 'dleam_ddl_sc4_acme')" 2>/dev/null); do S postgres "drop role \"$r\"" >/dev/null 2>&1 || true; done
  S postgres "drop database if exists dleam_ledger with (force)" >/dev/null 2>&1 || true
  S postgres "drop role if exists dleam_front_ledger" >/dev/null 2>&1 || true
  # 前段の log を残してから、画面の口なしの設定に戻す(後の段に影響しない)
  cp "$ci/front-a.log" "$ci/screen-front-a.log" 2>/dev/null || true; cp "$ci/front-b.log" "$ci/screen-front-b.log" 2>/dev/null || true
  DLEAM_CI_SCREEN=0 "$cluster" front a stop >/dev/null 2>&1 || true; DLEAM_CI_SCREEN=0 "$cluster" front b stop >/dev/null 2>&1 || true
  DLEAM_CI_SCREEN=0 "$cluster" front a start >/dev/null 2>&1 || true; DLEAM_CI_SCREEN=0 "$cluster" front b start >/dev/null 2>&1 || true
  rm -rf "$T" "$sd" "$ci/forget-nowhere"
}
trap cleanup EXIT
# 前の回の残り
S postgres "drop database if exists sc1_acme with (force)" >/dev/null; S postgres "drop database if exists sc2_acme with (force)" >/dev/null
S postgres "drop database if exists sc3_acme with (force)" >/dev/null; S postgres "drop database if exists sc4_acme with (force)" >/dev/null
for r in $(S postgres "select rolname from pg_roles where rolname ~ '^sc[1-4]_acme__' or rolname in ('sc1_acme', 'sc2_acme', 'sc3_acme', 'sc4_acme', 'dleam_ddl_sc1_acme', 'dleam_ddl_sc2_acme', 'dleam_ddl_sc3_acme', 'dleam_ddl_sc4_acme')"); do S postgres "drop role \"$r\"" >/dev/null; done
S postgres "drop database if exists dleam_ledger with (force)" >/dev/null; S postgres "drop role if exists dleam_front_ledger" >/dev/null

# ---- 鍵・token・JWKS・設定
b64u() { base64 -w0 | tr '+/' '-_' | tr -d '='; }
printf 'k1 %s\n' "$(openssl rand -base64 32)" > "$sd/ledger.key"; chmod 600 "$sd/ledger.key"
# 前段 b の暗号の鍵の file は a と別の path(中身は同じ。本番の 2 台と同じ。cluster.sh)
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
# 置く側の Worker の偽物(口の形は app/deploy/src/index.js と同じ。本物の Worker を通す e2e は app/worker/test/ci.sh)
DS=$sd/deploy; mkdir -p "$DS"; openssl rand -hex 24 > "$sd/deploy.token"; chmod 600 "$sd/deploy.token"
python3 "$here/deploy_stub.py" "$deploy_port" "$DS" "$(cat "$sd/deploy.token")" >/dev/null 2>&1 &
deploy_pid=$!
jq -n --arg key "$sd/ledger.key" --arg bin "$check_bin" --arg work "$sd/work" --arg w "$(cat "$sd/worker.pub")" --arg c "$(cat "$sd/company.pub")" --arg m "$(cat "$sd/meta.pub")" \
  --arg jwks "http://127.0.0.1:$jwks_port/jwks.json" --arg iss "$ISS" --arg tok "$(tr -d '\n' < "$sd/admin.token" | sha256sum | cut -d' ' -f1)" \
  '{crypt_key_file: $key, check_bin: $bin, work_dir: $work, worker_keys: [{kid: "w1", pub: $w}], worker_meta_keys: [{kid: "m1", pub: $m}], company_keys: [{kid: "c1", pub: $c}],
    issuers: [{iss: $iss, jwks: $jwks}], aud: "https://{id}.dleam.io", admin_token_sha256: $tok,
    deploy: {url: $durl, token_file: $dtok}}' --arg durl "http://127.0.0.1:$deploy_port" --arg dtok "$sd/deploy.token" > "$sd/screen.json"

# ---- 台帳・テナント
export DLEAM_LEDGER_FRONT_PASSWORD=ledger-pass
rl() { "$here/roles-local.sh" "$sock" "$port_a" "$pg_bin" "$state" "$@"; }
rl ledger-provision >/dev/null
[ "$(S dleam_ledger "select count(*) from pg_roles where rolname = 'dleam_front_ledger'")" = 1 ] || fail "前段の role dleam_front_ledger が無い"
# 前段の role の書き口は最小(screens は superseded_at・withdrawn_at の列だけ。role・put_by・版を書き替えず、DELETE も無い。apps は org・owner・level・password_hash ほかの列だけで、
# database・app を書き替えず DELETE も無い ── 消すのは ledger.drop_app。H1a)。role の列は database の物だけ(CHECK)
FL() { PGPASSWORD=ledger-pass psql -X -q -At -h "$sock" -p "$port_a" -U dleam_front_ledger -d dleam_ledger -c "$1" 2>&1 || true; }
for q in "update ledger.screens set role = 'sc1_acme'" "update ledger.screens set put_by = 'x'" "update ledger.screens set version = 9" "delete from ledger.screens" \
         "delete from ledger.apps" "update ledger.apps set app = 'x'" "update ledger.apps set database = 'x'" "delete from ledger.statements" "delete from ledger.audit" "update ledger.audit set actor = 'x'" \
         "update ledger.password_tickets set expires_at = now()" "update ledger.password_tickets set hash = 'x'" \
         "update ledger.app_access set perm = 'manage'" "update ledger.app_access set principal = 'x'" "update ledger.app_access_revs set database = 'x'" "update ledger.app_access_revs set app = 'x'" \
         "delete from ledger.app_access_revs" "update ledger.roles set type = 'readwrite'"; do
  FL "$q" | grep -q 'permission denied' || fail "前段の role が書けてしまう: $q"
done
for q in "update ledger.screens set superseded_at = superseded_at, withdrawn_at = withdrawn_at where false" \
         "update ledger.apps set level = level, password_hash = password_hash, owner = owner, org = org where false" \
         "delete from ledger.app_access where false" "update ledger.app_access_revs set rev = rev, replaced_at = replaced_at where false" \
         "update ledger.password_tickets set used_at = used_at where false" "delete from ledger.password_tickets where false"; do
  FL "$q" | grep -q 'permission denied' && fail "前段の role が private 便の書き口を使えない: $q"
done
# screens の role の CHECK を見る App の行(試しの後に消す)
S dleam_ledger "insert into ledger.apps (database, app, org, owner) values ('sc1_acme', 'x', 'acme', 'o')" >/dev/null
for q in "insert into ledger.bindings (database, role, iss, sub, bound_by) values ('sc1_acme', 'sc2_acme__r1', 'https://x', 'github:1', 't')" \
         "insert into ledger.bindings (database, role, iss, sub, bound_by) values ('sc1_acme', 'sc1_acme', 'https://x', 'github:1', 't')" \
         "insert into ledger.keys (database, role, kid, nonce, ciphertext, put_by) values ('sc1_acme', 'sc2_acme', 'k1', '\\x000000000000000000000000', '\\x00', 't')" \
         "insert into ledger.screens (database, app, version, role, put_by, bundle_sha256) values ('sc1_acme', 'x', 1, 'sc2_acme__r1', 'p', repeat('0', 64))" \
         "insert into ledger.apps (database, app, org, owner) values ('sc1_acme', 'my-app', 'acme', 'o')" "insert into ledger.apps (database, app, org, owner) values ('sc1_acme', 'y', 'Acme', 'o')" \
         "insert into ledger.apps (database, app, org, owner, level) values ('sc1_acme', 'z', 'acme', 'o', 'private')" \
         "insert into ledger.app_access (database, app, principal, perm, rev) values ('sc1_acme', 'x', 'github:1', 'use', 1)" \
         "insert into ledger.app_access (database, app, principal, perm, rev) values ('sc1_acme', 'x', 'sub:github:1', 'admin', 1)" \
         "insert into ledger.app_access (database, app, principal, perm, rev) values ('sc1_acme', 'x', 'sub:github:1', 'use', 0)"; do
  { S dleam_ledger "$q" 2>&1 || true; } | grep -q 'violates check constraint' || fail "台帳の role・主体・App の名・org・段の列が形で縛られていない: $q"
done
S dleam_ledger "delete from ledger.apps where database = 'sc1_acme' and app = 'x'" >/dev/null
# 版・招き・変更権・券は台帳に無い App に付かない(外部キー。H1a)
for q in "insert into ledger.screens (database, app, version, role, put_by, bundle_sha256) values ('sc1_acme', 'noapp', 1, 'sc1_acme', 'p', repeat('0', 64))" \
         "insert into ledger.app_access (database, app, principal, perm, rev) values ('sc1_acme', 'noapp', 'sub:github:1', 'use', 1)" \
         "insert into ledger.password_tickets (hash, database, app, issued_by, expires_at) values (repeat('a', 64), 'sc1_acme', 'noapp', 't', now())"; do
  { S dleam_ledger "$q" 2>&1 || true; } | grep -q 'violates foreign key constraint' || fail "台帳に無い App に行が付いた: $q"
done
# H1b:旧い変更権・招き・アカウントの持ち主の表は無い(前の行で入れる道を残さない)
[ "$(S dleam_ledger "select count(*) from pg_tables where schemaname = 'ledger' and tablename in ('editors', 'invites', 'account_owners')")" = 0 ] || fail "旧い editors・invites・account_owners の表が台帳に残った"
ok "台帳:前段の role の書き口は最小(screens は superseded_at・withdrawn_at の列だけ、apps は名と database を書き替えられず、どちらも DELETE 無し。app_access は INSERT・DELETE だけ、rev の高さは rev を上げるだけで消せない)。role の列は database の物だけ・app_access の主体は sub:/key: の形・perm は use/manage・rev は正・App の名は label の形・org は slug・段は 3 つ(CHECK)。版・使える人・券は台帳に無い App に付かない(外部キー)。旧 3 表は無い(H1b)"
for t in sc1_acme sc2_acme; do
  "$here/provision-local.sh" "$sock" "$port_a" "$pg_bin" "$state" "$t" >/dev/null
  PW=$(sed -n 's/^TENANT_PASSWORD=//p' "$state/tenants/$t.env")
  PGPASSWORD=$PW psql -X -q -h "$sock" -p "$port_a" -U "$t" -d "$t" -c "create table orders(id serial primary key, item text, qty int, created_by text, screen text); create table secret(k text); insert into secret values ('top')" >/dev/null
done
OW1=$(sed -n 's/^TENANT_PASSWORD=//p' "$state/tenants/sc1_acme.env"); OW2=$(sed -n 's/^TENANT_PASSWORD=//p' "$state/tenants/sc2_acme.env")

# ---- 前段を画面の口つきで起こし直す
export DLEAM_CI_SCREEN=1
for n in a b; do "$cluster" front $n stop; done
for n in a b; do "$cluster" front $n start || fail "前段 $n が起きない(画面の口の設定)"; done
admin_url=http://127.0.0.1:$front_a/screen/admin
export DLEAM_FRONT_ADMIN_URL=$admin_url DLEAM_FRONT_ADMIN_TOKEN_FILE=$sd/admin.token
export DLEAM_FORGET_DIR=$ci/forget-a
keys=$sd/rolekeys; mkdir -p "$keys"; chmod 700 "$keys"
rsh() { rl tenant-role "$@"; }
rsh create sc1_acme r1 --type tables --tables orders:write --key-file "$keys/r1.env" >/dev/null 2>"$T/create-r1.err" || { cat "$T/create-r1.err" >&2; fail "role r1 を発行できない"; }
rsh create sc1_acme r2 --type tables --tables secret:read --key-file "$keys/r2.env" >/dev/null 2>&1 || fail "role r2 を発行できない"
rsh create sc1_acme rro --type tables --tables orders:read --key-file "$keys/rro.env" >/dev/null 2>&1 || fail "role rro を発行できない"
rsh create sc2_acme r1 --type tables --tables orders:write --key-file "$keys/sc2r1.env" >/dev/null 2>&1 || fail "sc2_acme の role r1 を発行できない"
# 前段に鍵を置かない role(env を外して発行)
( unset DLEAM_FRONT_ADMIN_URL; rsh create sc1_acme nokey --type readonly --key-file "$keys/nokey.env" >/dev/null 2>&1 ) || fail "role nokey を発行できない"
[ "$(S dleam_ledger "select count(*) from ledger.keys where database = 'sc1_acme'")" = 3 ] || fail "発行の台本が前段に鍵を預けていない(sc1_acme の預かった鍵 $(S dleam_ledger "select count(*) from ledger.keys where database = 'sc1_acme'") 本、期待 3)。create の log:$(tail -n 5 "$T/create-r1.err" | tr '\n' ' ')。前段 a の log:$(tail -n 5 "$ci/front-a.log" | cut -c1-200 | tr '\n' ' ')"
ok "tenant-role.sh create が前段に鍵を預ける(r1・r2・rro。env を外した nokey は預けない)"

# ---- 道具
# 台帳を psql で直に直した後は、前段の写し(5 秒)を捨てさせる(運用の口の flush)
flush() { curl -s -o /dev/null -XPOST "$admin_url" -H "dleam-admin-token: $(tr -d '\n' < "$sd/admin.token")" --data-binary "{\"op\":\"flush\",\"db\":\"${1:-sc1_acme}\"}"; }
now() { date +%s; }
# 見せ方の段を台帳で直に置く(H1a:ledger.apps.level。旧 ledger.exposure の行の足し)。lvl <db> <level> <app>... の後は flush
lvl() { local db=$1 l=$2; shift 2; local a; for a in "$@"; do S dleam_ledger "update ledger.apps set level = '$l' where database = '$db' and app = '$a'" >/dev/null; done; }
sign() { # sign <purpose> <body file> <worker|company> → 署名(base64url)
  local m; m=$(mktemp "$T/msg.XXXXXX")   # 同時の呼びが同じ file を使わない
  { printf '%s\n' "$1"; cat "$2"; } > "$m"
  openssl pkeyutl -sign -inkey "$sd/$3.pem" -rawin -in "$m" | b64u
  rm -f "$m"
}
# Worker の署名つきで /screen へ。wreq <JSON 本文> [kid(既定 w1)] [署名する本文(既定は本文)] → status を stdout、応答は $T/out
wreq() {
  local body=$1 kid=${2:-w1} signed=${3:-$1}
  printf '%s' "$body" > "$T/wbody"; printf '%s' "$signed" > "$T/wsigned"
  curl -s -o "$T/out" -w '%{http_code}' -XPOST "http://127.0.0.1:${FRONT:-$front_a}/screen" -H "dleam-sig: $kid.$(sign screen-run "$T/wsigned" worker)" --data-binary @"$T/wbody"
}
mreq() { # mreq <JSON 本文(exp・request_id を足す)>:Worker の読みの口(用途 screen-meta)。応答は $T/meta
  local body; body=$(printf '%s' "$1" | jq -c --argjson e "$(($(now) + 60))" --arg r "$(openssl rand -hex 8)" '{exp: $e, request_id: ("mq-" + $r)} + .'); printf '%s' "$body" > "$T/mbody"
  curl -s -o "$T/meta" -w '%{http_code}' -XPOST "http://127.0.0.1:${FRONT:-$front_a}/screen/meta" -H "dleam-sig: m1.$(sign screen-meta "$T/mbody" meta)" --data-binary @"$T/mbody"
}
replay() { # replay <path(/screen/admin など)> <用途> <本文の file> <鍵の set(company)>:前に送った本文をそのまま(署名し直して)もう 1 度送る。HTTP code
  curl -s -o "$T/replay" -w '%{http_code}' -XPOST "http://127.0.0.1:${FRONT:-$front_a}$1" -H "dleam-sig: c1.$(sign "$2" "$3" company)" --data-binary @"$3"
}
runbody() { # runbody <db> <screen> <sha> <params JSON> <visitor JSON> [exp]
  jq -cn --arg db "$1" --arg screen "$2" --arg sha "$3" --argjson params "$4" --argjson visitor "$5" --argjson exp "${6:-$(($(now) + 60))}" \
    '{db: $db, app: $screen, sha256: $sha, params: $params, visitor: $visitor, exp: $exp, request_id: ("rq-" + $rid)}' --arg rid "$(openssl rand -hex 8)"
}
VA='{"id":"a_1","name":"Ann","kind":"account"}'
# private の見る人(便 private):visitor は token と host だけが効く(id・name は Worker の言い分で、前段は private では使わない)
vtok() { "$here/screen_idp.escript" mint "$sd" "${ISS_OVERRIDE:-$ISS}" "$1" "${2:-https://acme-vault.dleam.app}" "${3:-1800}" "${4:-idp1}" "${5:-viewer}"; }
vv() { jq -cn --arg t "$1" --arg h "${2:-acme-vault}" '{id: "x_by_worker", name: "worker-name", kind: "account", token: $t, host: $h}'; }
va() { local h=${2:-acme-vault}; vv "$(vtok "$1" "https://$h.dleam.app")" "$h"; }   # H7:見る人の宛先は App の host `acme-<App>`(既定は vault)
# /screen/register:reg_key <db> <pw> <role> <JSON> / reg_idp <token> <JSON>
# App を作る(当社の署名の /screen/admin app_put。H1a)。app_put <db> <app> <所有者の principal> [org]。応答は $T/aput
app_put() {
  jq -cn --arg db "$1" --arg app "$2" --arg o "$3" --arg org "${4:-acme}" --argjson e "$(($(now) + 60))" --arg r "$(openssl rand -hex 8)" \
    '{op: "app_put", db: $db, app: $app, org: $org, owner: $o, exp: $e, request_id: ("ap-" + $r)}' > "$T/apbody"
  curl -s -o "$T/aput" -w '%{http_code}' -XPOST "http://127.0.0.1:$front_a/screen/admin" -H "dleam-sig: c1.$(sign screen-admin "$T/apbody" company)" --data-binary @"$T/apbody"
}
# 使える人の写し(当社の署名の /screen/admin app_access_replace。H1b。console の計算の代わり)。accr <rev> <db> <app> [<principal>:<use|manage> ...]。応答は $T/accr
accr() {
  local rev=$1 db=$2 app=$3; shift 3
  jq -cn --arg db "$db" --arg app "$app" --argjson rev "$rev" --argjson e "$(($(now) + 60))" --arg r "$(openssl rand -hex 8)" \
    '{op: "app_access_replace", db: $db, app: $app, rev: $rev, entries: [$ARGS.positional[] | capture("^(?<principal>.+):(?<perm>[a-z]+)$")], exp: $e, request_id: ("aa-" + $r)}' \
    --args "$@" > "$T/aabody"
  curl -s -o "$T/accr" -w '%{http_code}' -XPOST "http://127.0.0.1:$front_a/screen/admin" -H "dleam-sig: c1.$(sign screen-admin "$T/aabody" company)" --data-binary @"$T/aabody"
}
# rev は console 全体で増える数(試しでは時刻の ns)
acc() { accr "$(date +%s%N)" "$@"; }
# 1 人の行を足す・替える・外す(今の行を台帳から読み、新しい rev で丸ごと置き替える ── console の計算し直しの形)。grant <db> <app> <principal> <use|manage|none>
grant() {
  local cur c; cur=$(S dleam_ledger "select coalesce(string_agg(principal || ':' || perm, ' '), '') from ledger.app_access where database = '$1' and app = '$2' and principal <> '$3'")
  # shellcheck disable=SC2086
  if [ "$4" = none ]; then c=$(acc "$1" "$2" $cur); else c=$(acc "$1" "$2" $cur "$3:$4"); fi
  [ "$c" = 200 ] || fail "使える人を置けない($1/$2 $3 $4、app_access_replace $c): $(head -c 300 "$T/accr")"
}
# 置く前に、台帳に無い App を作る(所有者は置く主体、使える人は所有者の manage 1 行)。H1a より前の「新しい画面は置いた人の物」の試しを、App を当社が所有者つきで作る形に読み替える。
# 無い App の断り(404 no_such_app)を見る所は NOAPP=1 で作らない。label の形でない名は作らない(400 bad_app を見る)
ensure_app() { # ensure_app <db> <要求の JSON> <所有者の principal>
  [ "${NOAPP:-}" = 1 ] && return 0
  local app c; app=$(jq -r '.app // empty' <<<"$2" 2>/dev/null) || return 0
  [[ $app =~ ^[a-z][a-z0-9]{0,19}$ && $1 =~ ^[a-z][a-z0-9]{0,19}_[a-z][a-z0-9]{2,19}$ ]] || return 0
  [ "$(S dleam_ledger "select count(*) from ledger.apps where database = '$1' and app = '$app'")" = 0 ] || return 0
  c=$(app_put "$1" "$app" "$3"); [ "$c" = 200 ] || fail "App $1/$app を作れない(app_put $c): $(head -c 300 "$T/aput")"
  # H1b:所有者の力は console が manage の行に計算して写す(前段は apps.owner を見ない)
  c=$(acc "$1" "$app" "$3:manage"); [ "$c" = 200 ] || fail "App $1/$app の使える人を置けない(app_access_replace $c): $(head -c 300 "$T/accr")"
}
jwt_sub() { local p; p=$(cut -d. -f2 <<<"$1" | tr '_-' '/+'); while [ $(( ${#p} % 4 )) != 0 ]; do p+='='; done; base64 -d <<<"$p" 2>/dev/null | jq -r '.sub // empty' 2>/dev/null; }
reg_key() { ensure_app "$1" "$4" "key:$3" >&2; curl -s -o "$T/reg" -w '%{http_code}' -XPOST "http://127.0.0.1:${FRONT:-$front_a}/screen/register" -H "Neon-Connection-String: postgres://$3:$2@x/$1" -H 'Dleam-Client: ci-cli' --data-binary "$4"; }
reg_idp() {
  local db sub; db=$(jq -r '.db // empty' <<<"$2" 2>/dev/null || true); sub=$(jwt_sub "$1")
  [ -z "$db" ] || [ -z "$sub" ] || ensure_app "$db" "$2" "sub:$sub" >&2
  curl -s -o "$T/reg" -w '%{http_code}' -XPOST "http://127.0.0.1:$front_a/screen/register" -H "Authorization: Bearer $1" -H 'Dleam-Client: claude.ai' --data-binary "$2"
}
tok() { "$here/screen_idp.escript" mint "$sd" "${ISS_OVERRIDE:-$ISS}" "$1" "${2:-https://sc1_acme.dleam.io}" "${3:-300}" "${4:-idp1}"; }
bind_key() { curl -s -o "$T/bind" -w '%{http_code}' -XPOST "http://127.0.0.1:$front_a/screen/bind" -H "Neon-Connection-String: postgres://$2:$3@x/$1" --data-binary "$4"; }
pwof() { sed -n 's/^TENANT_PASSWORD=//p' "$1"; }
code_is() { [ "$1" = "$2" ] || fail "$3(status $1、期待 $2): $(head -c 300 "${4:-$T/out}")"; }
err_is() { jq -e --arg e "$2" '.error == $e' "$1" >/dev/null || fail "error が $2 でない: $(head -c 300 "$1")"; }
html() { # html <id> <sql> ... :1 画面の HTML(script block を id と SQL の組で並べる)
  local out='<!doctype html><title>t</title>'
  while [ $# -gt 0 ]; do out+="<script type=\"application/sql\" id=\"$1\">$2</script>"; shift 2; done
  printf '%s' "$out"
}
ADD='insert into orders (item, qty, created_by, screen) values ($1::text, $2::integer, @visitor, @screen)'
LIST='select id, item, qty, created_by, screen from orders where created_by = @visitor order by id'
SECRET='select k from secret'
fp_of() { jq -r --arg id "$2" '[.statements[] | select(.id == $id)][0].fingerprint' "$1"; }
screens_json() { jq -cn "$@"; }

# ================= A. 鍵の道 =================
H_ENTRY=$(html add "$ADD"); H_LIST=$(html list "$LIST")
# H1a:1 App = 1 画面。App は当社の署名の app_put が所有者つきで作る(この試しの reg_key・reg_idp は、台帳に無い App を置く主体を所有者にして先に作る)
REQ=$(screens_json --arg a "$H_ENTRY" '{app: "entry", html: $a}')
REQL=$(screens_json --arg b "$H_LIST" '{app: "list", html: $b}')
c=$(reg_key sc1_acme "$OW1" sc1_acme "$REQ"); code_is "$c" 200 "持ち主の鍵で置けない" "$T/reg"
jq -e '.ok and .role == "sc1_acme" and .put_by == "key:sc1_acme" and .app == "entry" and .version == 1 and .level == "designated" and (.statements[0].fingerprint | length == 64) and (has("screens") | not)' "$T/reg" >/dev/null || fail "置いた応答の形: $(head -c 400 "$T/reg")"
FP_ADD=$(jq -r '.statements[0].fingerprint' "$T/reg")
c=$(reg_key sc1_acme "$OW1" sc1_acme "$REQL"); code_is "$c" 200 "持ち主の鍵で list を置けない" "$T/reg"
FP_LIST=$(jq -r '.statements[0].fingerprint' "$T/reg")
[ "$(S dleam_ledger "select string_agg(app || '|' || org || '|' || owner || '|' || level, ',' order by app) from ledger.apps where database = 'sc1_acme' and app in ('entry', 'list')")" = 'entry|acme|key:sc1_acme|designated,list|acme|key:sc1_acme|designated' ] \
  || fail "App の行(org・所有者・段): $(S dleam_ledger "select string_agg(app || '|' || org || '|' || owner || '|' || level, ',') from ledger.apps where database = 'sc1_acme'")"
ok "鍵の道:持ち主の鍵で App 2 つ(entry・list)に置ける(version 1・role sc1_acme・put_by key:sc1_acme。App の行は org acme・所有者 key:sc1_acme・段 designated)"
# 鍵の道の `role`:持ち主の鍵でだけ、発行した role の画面を作れる(P1-12)。発行した role の鍵で別の role を頼めば 400 role_mismatch(何も登録しない)
c=$(reg_key sc1_acme "$(pwof "$keys/r1.env")" sc1_acme__r1 "$(screens_json --arg a "$H_ENTRY" '{role: "r2", app: "rolemismatch", html: $a}')"); code_is "$c" 400 "r1 の鍵で role r2 を頼んで置けた" "$T/reg"; err_is "$T/reg" role_mismatch
c=$(reg_key sc1_acme "$OW1" sc1_acme "$(screens_json --arg a "$H_ENTRY" '{role: "sc2_acme__r1", app: "rolemismatch", html: $a}')"); code_is "$c" 400 "持ち主の鍵で他のテナントの role を頼んで置けた" "$T/reg"; err_is "$T/reg" role_mismatch
c=$(reg_key sc1_acme "$OW1" sc1_acme "$(screens_json --arg a "$H_ENTRY" '{role: "dleam_ddl_sc1_acme", app: "rolemismatch", html: $a}')"); code_is "$c" 400 "持ち主の鍵で DDL の口の role を頼んで置けた" "$T/reg"; err_is "$T/reg" role_mismatch
c=$(reg_key sc1_acme "$OW1" sc1_acme "$(screens_json --arg a "$H_ENTRY" '{role: "exit", app: "rolemismatch", html: $a}')"); code_is "$c" 403 "持ち主の鍵で出口の role(予約名)を頼んで置けた" "$T/reg"; err_is "$T/reg" role_not_allowed
c=$(reg_key sc1_acme "$OW1" sc1_acme "$(screens_json --arg a "$H_ENTRY" '{role: "nosuch", app: "rolemismatch", html: $a}')"); code_is "$c" 403 "持ち主の鍵で発行していない role を頼んで置けた" "$T/reg"; err_is "$T/reg" role_not_allowed
[ "$(S dleam_ledger "select count(*) from ledger.screens where database = 'sc1_acme' and app = 'rolemismatch'")" = 0 ] || fail "role の食い違いで断った画面が台帳にある"
ok "鍵の道:発行した role の鍵で別の role は 400 role_mismatch。持ち主の鍵でも他のテナントの role・DDL の口の role は 400、出口の role・発行していない role は 403(何も登録しない)"
KEYS_BEFORE=$(S dleam_ledger "select kid || nonce::text || ciphertext::text from ledger.keys where database = 'sc1_acme' and role = 'sc1_acme'")
c=$(reg_key sc1_acme "$OW1" sc1_acme "$(screens_json --arg a "$(html who 'select current_user::text as who')" '{role: "r1", app: "byowner", html: $a}')"); code_is "$c" 200 "持ち主の鍵で role r1 の画面を作れない" "$T/reg"
jq -e '.ok and .role == "sc1_acme__r1" and .put_by == "key:sc1_acme"' "$T/reg" >/dev/null || fail "持ち主の鍵で r1 の画面を作った応答: $(head -c 300 "$T/reg")"
[ "$(S dleam_ledger "select s.role || '|' || a.owner || '|' || s.put_by from ledger.screens s join ledger.apps a using (database, app) where app = 'byowner'")" = 'sc1_acme__r1|key:sc1_acme|key:sc1_acme' ] || fail "台帳の画面の role・所有者・置いた主体(r1・持ち主の鍵)"
[ "$(S dleam_ledger "select kid || nonce::text || ciphertext::text from ledger.keys where database = 'sc1_acme' and role = 'sc1_acme'")" = "$KEYS_BEFORE" ] || fail "持ち主の鍵で r1 の画面を作ったら、持ち主の預かった鍵が置き替わった(預け直さない形)"
[ "$(S dleam_ledger "select count(*) from ledger.keys where database = 'sc1_acme' and role = 'sc1_acme__r1'")" = 1 ] || fail "r1 の預かった鍵が消えた"
FP_BYOWNER=$(jq -r '.statements[0].fingerprint' "$T/reg")
lvl sc1_acme public byowner; flush sc1_acme
c=$(wreq "$(runbody sc1_acme byowner "$FP_BYOWNER" '[]' "$VA")"); code_is "$c" 200 "持ち主の鍵で作った r1 の画面が流れない"
jq -e '.rows == [["sc1_acme__r1"]]' "$T/out" >/dev/null || fail "持ち主の鍵で作った画面が r1 で流れていない(current_user): $(head -c 300 "$T/out")"
# 画面の role は r1 の力:r1 が持たない表(secret)の読みは、持ち主の鍵で頼んでも登録で落ちる(持ち主の力で登録しない)
c=$(reg_key sc1_acme "$OW1" sc1_acme "$(screens_json --arg a "$(html w "$SECRET")" '{role: "r1", app: "ownersecret", html: $a}')"); code_is "$c" 400 "持ち主の鍵で頼んだ r1 の画面に、r1 の持たない表の読みが通った(持ち主の力で登録された)" "$T/reg"
jq -e '.error == "role_cannot_run" and (.problems | map(.code) | index("privilege"))' "$T/reg" >/dev/null || fail "r1 の力での権限の引きの応答: $(head -c 300 "$T/reg")"
# 預かった鍵が無い role(nokey)は 409 no_stored_key
c=$(reg_key sc1_acme "$OW1" sc1_acme "$(screens_json --arg a "$(html w "$SECRET")" '{role: "nokey", app: "ownernokey", html: $a}')"); code_is "$c" 409 "預かった鍵の無い role の画面を持ち主の鍵で作れた" "$T/reg"; err_is "$T/reg" no_stored_key
# H7(H6br2 のゲートの P1-2。鷹野の決め「前段で預けない」):預けない role(nokey。--no-deposit と同じ形)の鍵で置いても前段は預からない。
# 預けている role(r1)の鍵の道は今のまま預かり直す
c=$(reg_key sc1_acme "$(pwof "$keys/nokey.env")" sc1_acme__nokey "$(screens_json --arg a "$(html who 'select current_user::text as who')" '{app: "nodeposit", html: $a}')"); code_is "$c" 200 "預けない role の鍵で置けない" "$T/reg"
jq -e '.ok and .role == "sc1_acme__nokey" and .put_by == "key:sc1_acme__nokey"' "$T/reg" >/dev/null || fail "預けない role の鍵で置いた応答: $(head -c 300 "$T/reg")"
[ "$(S dleam_ledger "select count(*) from ledger.keys where database = 'sc1_acme' and role = 'sc1_acme__nokey'")" = 0 ] || fail "預けない role の鍵を鍵の道で預かった(KeyPut)"
R1N=$(S dleam_ledger "select nonce::text from ledger.keys where database = 'sc1_acme' and role = 'sc1_acme__r1'")
c=$(reg_key sc1_acme "$(pwof "$keys/r1.env")" sc1_acme__r1 "$(screens_json --arg a "$(html who 'select current_user::text as who')" '{app: "redeposit", html: $a}')"); code_is "$c" 200 "r1 の鍵で置けない" "$T/reg"
[ "$(S dleam_ledger "select count(*) from ledger.keys where database = 'sc1_acme' and role = 'sc1_acme__r1' and nonce::text <> '$R1N'")" = 1 ] || fail "預けている role(r1)の鍵の道で預かり直していない"
ok "鍵の道(H7):預けない role(nokey)の鍵で置いても台帳に鍵の行を作らない。預けている role(r1)の鍵の道は預かり直す"
ok "鍵の道(P1-12):持ち主の鍵で role r1 の画面を作れる(role sc1_acme__r1・置いた主体 key:sc1_acme。r1 の預かった鍵で流れ、持ち主の鍵は預け直さない)。画面の力は r1(持たない表は登録で落ちる)。預かった鍵が無い role は 409"
# 読む文は READ ONLY で流れる(P1-13):持ち主の関数の中の書き(検査は文の字面しか見ない)を PG が止める
PGPASSWORD=$OW1 psql -X -q -h "$sock" -p "$port_a" -U sc1_acme -d sc1_acme -c "create function sneaky() returns int language sql as \$\$ insert into orders (item, qty) values ('sneak', 1) returning 1 \$\$" >/dev/null || fail "関数 sneaky を作れない"
c=$(reg_key sc1_acme "$OW1" sc1_acme "$(screens_json --arg a "$(html sneak 'select sneaky()')" '{app: "sneak", html: $a}')"); code_is "$c" 200 "select sneaky() の画面を置けない" "$T/reg"
FP_SNEAK=$(jq -r '.statements[0].fingerprint' "$T/reg")
S dleam_ledger "select access from ledger.statements where database = 'sc1_acme' and app = 'sneak'" | grep -qx read || fail "select sneaky() の access が read でない(試しの前提): $(S dleam_ledger "select access from ledger.statements where app = 'sneak'")"
c=$(reg_key sc1_acme "$OW1" sc1_acme "$(screens_json --arg a "$(html sneakro 'select sneaky()')" '{app: "sneakro", html: $a, readonly: true}')"); code_is "$c" 200 "readonly の sneakro を置けない" "$T/reg"
FP_SNEAKRO=$(jq -r '.statements[0].fingerprint' "$T/reg")
lvl sc1_acme public sneak; lvl sc1_acme public sneakro; flush sc1_acme
c=$(wreq "$(runbody sc1_acme sneak "$FP_SNEAK" '[]' "$VA")"); code_is "$c" 400 "読む文(access = read)の中の関数の書きが通った(READ ONLY でない)"
jq -e '.code == "25006"' "$T/out" >/dev/null || fail "READ ONLY の取引の拒否(25006)でない: $(head -c 300 "$T/out")"
c=$(wreq "$(runbody sc1_acme sneakro "$FP_SNEAKRO" '[]' "$VA")"); code_is "$c" 400 "readonly の画面の中の関数の書きが通った"
jq -e '.code == "25006"' "$T/out" >/dev/null || fail "readonly の画面の拒否(25006)でない: $(head -c 300 "$T/out")"
[ "$(S sc1_acme "select count(*) from orders where item = 'sneak'")" = 0 ] || fail "READ ONLY で流した読む文が表に書いた"
ok "READ ONLY(P1-13):access = read の文(readonly の画面を含む)は START TRANSACTION READ ONLY で流れ、持ち主の関数の中の書きは 25006(表は変わらない。書く文が今のまま書けることは A の INSERT)"
# 登録するのは検査の body(印が $3::text・$4::text に書き替わった物)
[ "$(S dleam_ledger "select body from ledger.statements where database = 'sc1_acme' and app = 'entry'")" = 'insert into orders (item, qty, created_by, screen) values ($1::text, $2::integer, $3::text, $4::text)' ] || fail "台帳の本文が検査の body でない"
[ "$(S dleam_ledger "select client from ledger.screens where database = 'sc1_acme' and app = 'entry'")" = ci-cli ] || fail "client が台帳に残っていない"
# 鍵は暗号:台帳に平文が無い。Worker の持つ物(署名の秘密鍵)で復号できない
[ "$(S dleam_ledger "select count(*) from ledger.keys where database = 'sc1_acme' and role = 'sc1_acme' and position(convert_to('$OW1', 'UTF8') in ciphertext) > 0")" = 0 ] || fail "台帳の ciphertext に平文の password がある"
[ "$(S dleam_ledger "select count(*) from ledger.keys where database = 'sc1_acme' and role = 'sc1_acme' and kid = 'k1' and octet_length(nonce) = 12")" = 1 ] || fail "持ち主の鍵が預かられていない"
ok "台帳の本文は検査の body。client を残す。預かった鍵は暗号(ciphertext に平文が無い、kid k1)"
lvl sc1_acme public entry; lvl sc1_acme public list
flush sc1_acme; flush sc2_acme
c=$(wreq "$(runbody sc1_acme entry "$FP_ADD" '["pen", 3]' "$VA")"); code_is "$c" 200 "登録した文を流せない"
jq -e '.command == "INSERT" and .rowCount == 1' "$T/out" >/dev/null || fail "INSERT の応答: $(cat "$T/out")"
c=$(wreq "$(runbody sc1_acme list "$FP_LIST" '[]' "$VA")"); code_is "$c" 200 "list を流せない"
jq -e '.rows == [["1","pen","3","a_1","entry"]] and (.fields | map(.name) == ["id","item","qty","created_by","screen"])' "$T/out" >/dev/null || fail "list の行(印の値が訪問者・画面の名で入る): $(cat "$T/out")"
ok "流す:INSERT と SELECT が通り、印 @visitor・@screen は署名の中の訪問者と台帳の画面の名から入る(行 a_1・entry)"
# 別の訪問者の行は見えない(文の where created_by = @visitor)
c=$(wreq "$(runbody sc1_acme list "$FP_LIST" '[]' '{"id":"a_2","name":"Bob","kind":"account"}')"); code_is "$c" 200 "別の訪問者の list"
jq -e '.rows == []' "$T/out" >/dev/null || fail "別の訪問者に行が見える"
ok "印の値は訪問者ごと(別の訪問者の list は空)"

# 書ける primary でない台の前段(b)に着いた要求は、primary の前段(a)へ回って同じに通る(台帳は primary の台にある)
c=$(FRONT=$front_b wreq "$(runbody sc1_acme list "$FP_LIST" '[]' "$VA")"); code_is "$c" 200 "standby の前段(b)に着いた /screen が primary の前段へ回らない"
jq -e '.rows | length >= 1' "$T/out" >/dev/null || fail "b 経由の応答"
c=$(FRONT=$front_b reg_key sc1_acme "$OW1" sc1_acme "$(screens_json --arg a "$H_LIST" '{app: "viab", html: $a}')"); code_is "$c" 200 "standby の前段(b)に着いた /screen/register が回らない" "$T/reg"
jq -e '.app == "viab" and .put_by == "key:sc1_acme"' "$T/reg" >/dev/null || fail "b 経由の置く応答"
ok "台の間:standby の前段(b)に着いた /screen・/screen/register は primary の前段(a)へ回って同じに通る(署名・鍵は primary が確かめる)"

# ================= B. 拒否 =================
H_OTHER=$(html otherstmt "select item from orders where qty > 100")
REQ2=$(screens_json --arg a "$H_OTHER" '{app: "other", html: $a}')
c=$(reg_key sc2_acme "$OW2" sc2_acme "$REQ2"); code_is "$c" 200 "sc2_acme に置けない" "$T/reg"
FP_SC2=$(jq -r '.statements[0].fingerprint' "$T/reg")
lvl sc2_acme public other
flush sc1_acme; flush sc2_acme
c=$(wreq "$(runbody sc2_acme other "$FP_SC2" '[]' "$VA")"); code_is "$c" 200 "sc2_acme の自分の画面が流れない"
c=$(wreq "$(runbody sc1_acme other "$FP_SC2" '[]' "$VA")"); code_is "$c" 404 "他の DB の指紋(sc2_acme の文)が、sc1_acme に無い App の名で通った"; err_is "$T/out" no_such_app
c=$(wreq "$(runbody sc1_acme entry "$FP_SC2" '[]' "$VA")"); code_is "$c" 409 "他の DB の指紋(sc2_acme の文)が sc1_acme の App entry の名で通った"; err_is "$T/out" unknown_statement
ok "拒否:他の DB の指紋(sc2_acme の App の文)は、sc1_acme に無い App の名なら 404 no_such_app、在る App の名(entry)なら 409"
c=$(wreq "$(runbody sc1_acme entry "$(printf x | sha256sum | cut -d' ' -f1)" '[]' "$VA")"); code_is "$c" 409 "登録に無い指紋が通った"
ok "拒否:登録に無い指紋は 409"
# 画面を鍵に入れる(柏木 check の P1-7):別の画面の文の指紋を、別の画面の名で送れない
c=$(wreq "$(runbody sc1_acme list "$FP_ADD" '["x", 1]' "$VA")"); code_is "$c" 409 "別の画面の指紋(entry の書く文)が list の名で通った(P1-7)"
c=$(wreq "$(runbody sc1_acme entry "$FP_LIST" '[]' "$VA")"); code_is "$c" 409 "別の画面の指紋が entry の名で通った"
[ "$(S sc1_acme "select count(*) from orders")" = 1 ] || fail "拒否した要求が表を変えた"
ok "拒否:別の画面の指紋は 409(登録の鍵は (DB・画面・指紋)。list の名で entry の書く文を送れない)"
# 本文の直送:SQL を本文に載せても流れない(sha256 が無ければ 400、あっても台帳の本文だけ)
c=$(wreq "$(jq -cn --argjson exp "$(($(now) + 60))" '{db: "sc1_acme", app: "entry", sql: "drop table orders", query: "drop table orders", exp: $exp, visitor: {id: "a_1"}}')"); code_is "$c" 400 "sha256 の無い要求(本文の直送)が 400 でない"
c=$(wreq "$(jq -cn --arg sha "$FP_ADD" --argjson exp "$(($(now) + 60))" '{db: "sc1_acme", app: "entry", sha256: $sha, sql: "drop table orders", params: ["z", 1], exp: $exp, visitor: {id: "a_1"}, request_id: ("rq-d-" + $rid)}' --arg rid "$(openssl rand -hex 8)")"); code_is "$c" 200 "指紋つきの要求"
[ "$(S sc1_acme "select count(*) from pg_class where relname = 'orders'")" = 1 ] || fail "本文の sql が流れた"
[ "$(S sc1_acme "select item from orders order by id desc limit 1")" = z ] || fail "台帳の本文が流れていない"
ok "拒否:要求の本文の SQL は読まない(sha256 が無ければ 400、あっても流れるのは台帳の本文だけ)"
# 計量(meter 便):文を流した /screen の要求は meter.request の 1 行(DU に数える)で、database・role・画面の名・指紋(sha256)が入る。
# 拒否した要求(署名・指紋・見せ方)は authed でない行か行無しで、画面の名・指紋の入った authed の行は流れた分だけ。鍵の道・IdP の道の行は screen・sha256 が NULL
for _ in $(seq 1 40); do [ "$(S dleam_meter "select count(*) from meter.request where screen = 'entry' and sha256 = '$FP_ADD' and database = 'sc1_acme' and authed and result = 'ok'")" -ge 1 ] && break; sleep 0.25; done
[ "$(S dleam_meter "select count(*) from meter.request where screen = 'entry' and sha256 = '$FP_ADD' and database = 'sc1_acme' and authed and result = 'ok' and role like 'sc1_acme%' and kind = 'single' and statements = 1")" -ge 1 ] \
  || fail "meter.request に /screen の行(screen・sha256・role・kind single)が無い: $(S dleam_meter "select row_to_json(r) from (select request_id, database, role, screen, sha256, authed, result, units from meter.request where screen is not null order by at desc limit 3) r")"
[ "$(S dleam_meter "select count(*) from meter.request where screen is not null and units is null")" = 0 ] || fail "/screen の行に units(DU)が無い"
[ "$(S dleam_meter "select count(*) from meter.request where (screen is null) <> (sha256 is null)")" = 0 ] || fail "screen と sha256 は一緒に入る・一緒に無い"
[ "$(S dleam_meter "select count(*) from meter.request where screen is not null and (principal is not null or client is not null)")" = 0 ] || fail "/screen の行に IdP の道の列が入った"
ok "計量:/screen の行に database・role・画面の名(entry)・指紋・kind single・units(DU)が入る。拒否した要求は流れた行に入らない"
# 署名
body=$(runbody sc1_acme list "$FP_LIST" '[]' "$VA")
c=$(wreq "$body" w1 "$(printf '%s ' "$body")"); code_is "$c" 401 "本文を替えた署名が通った"
c=$(wreq "$body" w9); code_is "$c" 401 "知らない kid が通った"
c=$(wreq "$(runbody sc1_acme list "$FP_LIST" '[]' "$VA" "$(($(now) - 5))")"); code_is "$c" 401 "期限切れが通った"; err_is "$T/out" expired
c=$(wreq "$(runbody sc1_acme list "$FP_LIST" '[]' "$VA" "$(($(now) + 600))")"); code_is "$c" 401 "遠すぎる期限が通った"
printf '%s' "$body" > "$T/wb"
c=$(curl -s -o "$T/out" -w '%{http_code}' -XPOST "http://127.0.0.1:$front_a/screen" -H "dleam-sig: w1.$(sign screen-admin "$T/wb" worker)" --data-binary @"$T/wb"); code_is "$c" 401 "外しの用途の署名が /screen で通った"
c=$(curl -s -o "$T/out" -w '%{http_code}' -XPOST "http://127.0.0.1:$front_a/screen" --data-binary @"$T/wb"); code_is "$c" 401 "署名なしが通った"
c=$(curl -s -o "$T/out" -w '%{http_code}' -XPOST "http://127.0.0.1:$front_a/screen" -H "dleam-sig: w1.$(sign screen-run "$T/wb" company)" --data-binary @"$T/wb"); code_is "$c" 401 "当社の鍵の署名が /screen で通った"
# 署名つきの要求の再送:同じ body(同じ request_id)を 2 度送ると 2 度目は 401 replayed(盗聴した署名つきの INSERT を繰り返させない)
rbody=$(runbody sc1_acme entry "$FP_ADD" '["replay", 1]' "$VA")
c=$(wreq "$rbody"); code_is "$c" 200 "初めての要求が通らない"
c=$(wreq "$rbody"); code_is "$c" 401 "同じ request_id の再送が通った"; err_is "$T/out" replayed
[ "$(S sc1_acme "select count(*) from orders where item = 'replay'")" = 1 ] || fail "再送が書いた"
c=$(wreq "$(jq -c 'del(.request_id)' <<<"$rbody")"); code_is "$c" 400 "request_id の無い要求が通った"
ok "拒否:署名の誤り(本文を替えた・知らない kid・用途違い・別の鍵・署名なし)と期限(切れ・遠すぎ)は 401。同じ request_id の再送は 401 replayed(書き込みは 1 回だけ)"
# 引数の数
c=$(wreq "$(runbody sc1_acme entry "$FP_ADD" '["a"]' "$VA")"); code_is "$c" 400 "引数が足りない要求が通った"
c=$(wreq "$(runbody sc1_acme entry "$FP_ADD" '["a", 1, "extra"]' "$VA")"); code_is "$c" 400 "多い引数が通った"
ok "拒否:引数の数が登録と違えば 400(訪問者は印の値を送れない)"
# 画面の role の力:readonly の画面は登録で書く文を断る(検査)
REQ3=$(screens_json --arg a "$(html w "$ADD")" '{app: "ro", html: $a, readonly: true}')
c=$(reg_key sc1_acme "$OW1" sc1_acme "$REQ3"); code_is "$c" 400 "readonly の画面に書く文が通った" "$T/reg"; err_is "$T/reg" check_failed
[ "$(S dleam_ledger "select count(*) from ledger.screens where app = 'ro'")" = 0 ] || fail "断った画面が台帳に残った"
ok "拒否:readonly の画面に書く文は登録で断る(check_failed。何も登録されない)"
# 持ち主以外の role の鍵で別の画面を書き替えられない / 鍵の誤り
c=$(reg_key sc1_acme wrong sc1_acme "$REQ"); code_is "$c" 401 "間違った鍵で置けた" "$T/reg"
c=$(reg_key sc1_acme "$(pwof "$keys/r1.env")" sc1_acme__r1 "$(screens_json --arg a "$H_ENTRY" '{app: "entry", html: $a}')"); code_is "$c" 403 "r1 の鍵が持ち主の画面 entry を書き替えた" "$T/reg"
ok "拒否:間違った鍵は 401、持ち主の画面を別の role の鍵が書き替えるのは 403(所有者でも変更権者でもない)"
# 登録の時の Parse・Describe と権限の引き
c=$(reg_key sc1_acme "$(pwof "$keys/rro.env")" sc1_acme__rro "$(screens_json --arg a "$(html w "$ADD")" '{app: "rowrite", html: $a}')"); code_is "$c" 400 "読むだけの role の画面に INSERT が通った" "$T/reg"
jq -e '.error == "role_cannot_run" and (.problems | map(.code) | index("privilege"))' "$T/reg" >/dev/null || fail "権限の引きの応答: $(head -c 300 "$T/reg")"
c=$(reg_key sc1_acme "$(pwof "$keys/r1.env")" sc1_acme__r1 "$(screens_json --arg a "$(html w 'select * from nosuchtable')" '{app: "bad", html: $a}')"); code_is "$c" 400 "無い表の文が通った" "$T/reg"
jq -e '.problems[0].code == "describe_failed" and .problems[0].sqlstate == "42P01"' "$T/reg" >/dev/null || fail "Describe の応答: $(head -c 300 "$T/reg")"
c=$(reg_key sc1_acme "$(pwof "$keys/r2.env")" sc1_acme__r2 "$(screens_json --arg a "$(html w "$LIST")" '{app: "r2orders", html: $a}')"); code_is "$c" 400 "role r2 が持たない表(orders)の読みが通った" "$T/reg"
[ "$(S dleam_ledger "select count(*) from ledger.screens where app in ('rowrite', 'bad', 'r2orders')")" = 0 ] || fail "断った画面が台帳に残った"
ok "登録の時、画面の role で Parse・Describe と権限を引く:rro の INSERT・無い表(42P01)・r2 の orders の読みは登録で落ち、何も残らない"

# ================= A2. App(H1a:1 App = 1 画面、台帳の鍵は (database, app)) =================
# App を作る・消すのは当社の署名の /screen/admin(app_put・app_drop。request_id は 1 度きり)。台帳に無い App は置けず・流せず・読めない(404 no_such_app)。
# App の名は label(^[a-z][a-z0-9]{0,19}$。ハイフン無し)
APB() { # APB <JSON 本文(exp・request_id を足す。NO_RID=1 なら request_id を足さない)> [kid] [purpose] [鍵の set]:/screen/admin の当社の署名。応答は $T/aput
  jq -c --argjson e "$(($(now) + 60))" --arg r "$(openssl rand -hex 8)" --arg n "${NO_RID:-}" '{exp: $e} + (if $n == "1" then {} else {request_id: ("ap-" + $r)} end) + .' <<<"$1" > "$T/apbody"
  curl -s -o "$T/aput" -w '%{http_code}' -XPOST "http://127.0.0.1:${FRONT:-$front_a}/screen/admin" -H "dleam-sig: ${2:-c1}.$(sign "${3:-screen-admin}" "$T/apbody" "${4:-company}")" --data-binary @"$T/apbody"
}
# 形:App の名・org・所有者の形、署名、request_id
for bad in '{"app":"my-app"}' '{"app":"1abc"}' '{"app":"abcdefghijklmnopqrstu"}' '{"app":"Abc"}' '{"org":"a-b"}' '{"org":"ab"}' '{"owner":"github:1"}' '{"owner":"sub:evil:1"}' '{"db":"Bad"}'; do
  c=$(APB "$(jq -c '{op: "app_put", db: "sc1_acme", app: "formx", org: "acme", owner: "key:sc1_acme"} + .' <<<"$bad")"); code_is "$c" 400 "形の外れた app_put($bad)が通った" "$T/aput"
done
c=$(APB '{"op":"app_put","db":"sc1_acme","app":"formx","org":"acme","owner":"key:sc1_acme"}' w1 screen-admin worker); code_is "$c" 401 "Worker の鍵の署名で app_put が通った" "$T/aput"
c=$(APB '{"op":"app_put","db":"sc1_acme","app":"formx","org":"acme","owner":"key:sc1_acme"}' c1 screen-access); code_is "$c" 401 "別の用途の署名で app_put が通った" "$T/aput"
c=$(NO_RID=1 APB '{"op":"app_put","db":"sc1_acme","app":"formx","org":"acme","owner":"key:sc1_acme"}'); code_is "$c" 400 "request_id の無い app_put が通った" "$T/aput"
c=$(curl -s -o "$T/aput" -w '%{http_code}' -XPOST "http://127.0.0.1:$front_a/screen/admin" -H "Neon-Connection-String: postgres://sc1_acme:$OW1@x/sc1_acme" --data-binary '{"op":"app_put","db":"sc1_acme","app":"formx","org":"acme","owner":"key:sc1_acme"}'); code_is "$c" 401 "持ち主の鍵で app_put が通った" "$T/aput"
[ "$(S dleam_ledger "select count(*) from ledger.apps where app in ('formx', 'my-app', '1abc', 'abc')")" = 0 ] || fail "断った app_put が App を作った"
# 作る・冪等・置き直し(所有者)・再送
c=$(APB '{"op":"app_put","db":"sc1_acme","app":"gone","org":"acme","owner":"key:sc1_acme"}'); code_is "$c" 200 "app_put で App を作れない" "$T/aput"
jq -e '.result == "created" and .changed == true and .app == "gone" and .org == "acme"' "$T/aput" >/dev/null || fail "app_put の応答: $(cat "$T/aput")"; cp "$T/apbody" "$T/old-aput"
c=$(APB '{"op":"app_put","db":"sc1_acme","app":"gone","org":"acme","owner":"key:sc1_acme"}'); code_is "$c" 200 "2 度目の app_put" "$T/aput"; jq -e '.result == "same" and .changed == false' "$T/aput" >/dev/null || fail "同じ app_put が冪等でない: $(cat "$T/aput")"
c=$(APB '{"op":"app_put","db":"sc1_acme","app":"gone","org":"acme","owner":"sub:github:3001"}'); code_is "$c" 200 "所有者の置き直し" "$T/aput"; jq -e '.result == "updated"' "$T/aput" >/dev/null || fail "所有者を替えた app_put: $(cat "$T/aput")"
c=$(replay /screen/admin screen-admin "$T/old-aput"); code_is "$c" 401 "app_put の再送が通った" "$T/replay"; err_is "$T/replay" replayed
[ "$(S dleam_ledger "select org || '|' || owner || '|' || level || '|' || created_by from ledger.apps where database = 'sc1_acme' and app = 'gone'")" = 'acme|sub:github:3001|designated|company' ] || fail "App の行(再送で所有者が戻った?): $(S dleam_ledger "select owner from ledger.apps where app = 'gone'")"
[ "$(S dleam_ledger "select count(*) from ledger.audit where database = 'sc1_acme' and app = 'gone' and action = 'app_put'")" = 2 ] || fail "audit の app_put が作る・置き直しの 2 行でない(同じ物は書かない)"
ok "A2 app_put:当社の署名(screen-admin)と request_id 1 度きり。App の名(label・ハイフン無し・20 字まで)・org・所有者の形の外は 400、Worker の鍵・別の用途・持ち主の鍵は 401。作る(designated)・同じ物は changed false・所有者の置き直し。再送は 401 replayed"
# 台帳に無い App:置けない(持ち主の鍵でも 404)・流せない・読めない・Dleam Access も 404。label の形でない名は 400 bad_app。H1a より前の screens の形は 400
B_NOAPP=$(S dleam_ledger "select count(*) from ledger.screens where database = 'sc1_acme'")
c=$(NOAPP=1 reg_key sc1_acme "$OW1" sc1_acme "$(screens_json --arg a "$H_LIST" '{app: "nosuchapp", html: $a}')"); code_is "$c" 404 "台帳に無い App に持ち主の鍵で置けた" "$T/reg"; err_is "$T/reg" no_such_app
c=$(reg_key sc1_acme "$OW1" sc1_acme "$(screens_json --arg a "$H_LIST" '{app: "my-list", html: $a}')"); code_is "$c" 400 "label の形でない App の名(ハイフン)で置けた" "$T/reg"; err_is "$T/reg" bad_app
c=$(reg_key sc1_acme "$OW1" sc1_acme "$(screens_json --arg a "$H_LIST" '{app: "averyveryverylongname1", html: $a}')"); code_is "$c" 400 "21 字の App の名で置けた" "$T/reg"; err_is "$T/reg" bad_app
c=$(reg_key sc1_acme "$OW1" sc1_acme "$(screens_json --arg a "$H_LIST" '{screens: [{name: "list", html: $a}]}')"); code_is "$c" 400 "H1a より前の screens の形で置けた" "$T/reg"; err_is "$T/reg" bad_request
c=$(reg_key sc1_acme "$OW1" sc1_acme "$(screens_json --arg a "$H_LIST" '{html: $a}')"); code_is "$c" 400 "app の無い要求で置けた" "$T/reg"; err_is "$T/reg" app_required
[ "$(S dleam_ledger "select count(*) from ledger.screens where database = 'sc1_acme'")" = "$B_NOAPP" ] || fail "断った置きが版を作った"
c=$(wreq "$(runbody sc1_acme nosuchapp "$FP_LIST" '[]' "$VA")"); code_is "$c" 404 "台帳に無い App の名で流せた(別の App の指紋)"; err_is "$T/out" no_such_app
c=$(wreq "$(runbody sc1_acme my-list "$FP_LIST" '[]' "$VA")"); code_is "$c" 400 "label の形でない App の名で /screen が通った"
c=$(mreq '{"op":"app","db":"sc1_acme","app":"nosuchapp"}'); code_is "$c" 404 "台帳に無い App の meta が 404 でない" "$T/meta"; err_is "$T/meta" no_such_app
c=$(mreq '{"op":"viewer","db":"sc1_acme","app":"nosuchapp","host":"acme-nosuchapp"}'); code_is "$c" 404 "台帳に無い App の meta viewer が 404 でない" "$T/meta"
c=$(mreq '{"op":"screen","db":"sc1_acme","screen":"list"}'); code_is "$c" 400 "H1a より前の meta の op screen が通った" "$T/meta"
c=$(mreq '{"op":"app","db":"sc1_acme","app":"gone"}'); code_is "$c" 200 "版の無い App の meta" "$T/meta"; jq -e '.exists == false and .level == "designated"' "$T/meta" >/dev/null || fail "版の無い App の meta: $(cat "$T/meta")"
ok "A2 台帳に無い App:置く(持ち主の鍵。IdP の道は C 節)・流す・meta は 404 no_such_app(何も書かない)。label の形でない名・app の無い要求・H1a より前の screens と meta の op screen は 400。版の無い App の meta は exists false と段"
# 別の App の版の文は、この App の名では流せない(台帳の鍵は (database, app, version, 指紋))。版を重ねても他の App の版は引けない
c=$(reg_key sc1_acme "$OW1" sc1_acme "$(screens_json --arg a "$(html own 'select 41 as n')" '{app: "aone", html: $a}')"); code_is "$c" 200 "aone を置けない" "$T/reg"; FP_AONE=$(fp_of "$T/reg" own)
c=$(reg_key sc1_acme "$OW1" sc1_acme "$(screens_json --arg a "$(html own 'select 42 as n')" '{app: "atwo", html: $a}')"); code_is "$c" 200 "atwo を置けない" "$T/reg"; FP_ATWO=$(fp_of "$T/reg" own)
c=$(reg_key sc1_acme "$OW1" sc1_acme "$(screens_json --arg a "$(html own 'select 42 as n')<!-- v2 -->" '{app: "atwo", html: $a}')"); code_is "$c" 200 "atwo の版 2 を置けない" "$T/reg"
lvl sc1_acme public aone atwo; flush sc1_acme
c=$(wreq "$(runbody sc1_acme aone "$FP_AONE" '[]' "$VA")"); code_is "$c" 200 "aone が流れない"; jq -e '.rows == [["41"]]' "$T/out" >/dev/null || fail "aone の行"
c=$(wreq "$(runbody sc1_acme aone "$FP_ATWO" '[]' "$VA")"); code_is "$c" 409 "atwo の版の文が aone の名で流れた"; err_is "$T/out" unknown_statement
c=$(wreq "$(runbody sc1_acme atwo "$FP_AONE" '[]' "$VA")"); code_is "$c" 409 "aone の版の文が atwo の名で流れた"; err_is "$T/out" unknown_statement
c=$(wreq "$(runbody sc1_acme atwo "$FP_ATWO" '[]' "$VA")"); code_is "$c" 200 "atwo が流れない"; jq -e '.rows == [["42"]]' "$T/out" >/dev/null || fail "atwo の行"
ok "A2 別の App の版:aone の名で atwo の版の文、atwo の名で aone の版の文は 409 unknown_statement(台帳の鍵に App が入る)"
# app_drop:App と版・文・使える人・券を消し、置き場の HTML も消す。audit と rev の高さは残す。無い App は dropped false。消した App は 404
c=$(APB '{"op":"app_put","db":"sc1_acme","app":"gone","org":"acme","owner":"key:sc1_acme"}'); code_is "$c" 200 "gone の所有者を戻せない" "$T/aput"; grant sc1_acme gone key:sc1_acme manage
c=$(reg_key sc1_acme "$OW1" sc1_acme "$(screens_json --arg a "$(html g 'select 7 as n')" '{app: "gone", html: $a}')"); code_is "$c" 200 "gone に置けない" "$T/reg"; FP_GONE=$(fp_of "$T/reg" g)
grant sc1_acme gone sub:github:3002 use; grant sc1_acme gone sub:github:3003 manage
lvl sc1_acme public gone; flush sc1_acme
c=$(wreq "$(runbody sc1_acme gone "$FP_GONE" '[]' "$VA")"); code_is "$c" 200 "gone が流れない"
[ -n "$(ls -A "$DS/objects/sc1_acme/gone" 2>/dev/null)" ] || fail "試しの前提:gone の HTML が置き場に無い"
AUD_GONE=$(S dleam_ledger "select count(*) from ledger.audit where database = 'sc1_acme' and app = 'gone'")
c=$(APB '{"op":"app_drop","db":"sc1_acme","app":"gone"}' w1 screen-admin worker); code_is "$c" 401 "Worker の鍵の署名で app_drop が通った" "$T/aput"
c=$(NO_RID=1 APB '{"op":"app_drop","db":"sc1_acme","app":"gone"}'); code_is "$c" 400 "request_id の無い app_drop が通った" "$T/aput"
c=$(APB '{"op":"app_drop","db":"sc1_acme","app":"gone"}'); code_is "$c" 200 "app_drop が打てない" "$T/aput"
jq -e '.dropped == true and .removed.apps == 1 and .removed.screens == 1 and .removed.statements == 1 and .removed.app_access == 3' "$T/aput" >/dev/null || fail "app_drop の応答(使える人は key:sc1_acme・3002・3003 の 3 行): $(cat "$T/aput")"
[ "$(S dleam_ledger "select count(*) from ledger.app_access_revs where database = 'sc1_acme' and app = 'gone'")" = 1 ] || fail "app_drop が rev の高さを消した(作り直した同じ名の App に古い写しが通る)"
for t in apps screens statements app_access password_tickets; do
  [ "$(S dleam_ledger "select count(*) from ledger.$t where database = 'sc1_acme' and app = 'gone'")" = 0 ] || fail "app_drop の後も ledger.$t に gone の行が残った"
done
[ "$(S dleam_ledger "select count(*) from ledger.audit where database = 'sc1_acme' and app = 'gone'")" -gt "$AUD_GONE" ] && [ "$(S dleam_ledger "select count(*) from ledger.audit where database = 'sc1_acme' and app = 'gone' and action = 'app_drop'")" = 1 ] || fail "app_drop が audit を消した、か app_drop の行が 1 つ無い"
[ -z "$(find "$DS/objects/sc1_acme/gone" -type f 2>/dev/null)" ] || fail "app_drop の後に置き場に HTML が残った"
jq -c 'select(.op == "delete" and .db == "sc1_acme" and .app == "gone")' "$DS/calls.jsonl" | tail -n1 | jq -e 'has("sha256s") | not' >/dev/null || fail "app_drop の後の /delete が {db, app}(App の全部。H2 の置く側の形)でない: $(jq -c 'select(.op == "delete")' "$DS/calls.jsonl" | tail -n1)"
c=$(wreq "$(runbody sc1_acme gone "$FP_GONE" '[]' "$VA")"); code_is "$c" 404 "消した App の文が流れた"; err_is "$T/out" no_such_app
c=$(NOAPP=1 reg_key sc1_acme "$OW1" sc1_acme "$(screens_json --arg a "$(html g 'select 7 as n')" '{app: "gone", html: $a}')"); code_is "$c" 404 "消した App に置けた" "$T/reg"; err_is "$T/reg" no_such_app
c=$(APB '{"op":"app_drop","db":"sc1_acme","app":"gone"}'); code_is "$c" 200 "2 度目の app_drop(無い App)" "$T/aput"; jq -e '.dropped == false' "$T/aput" >/dev/null || fail "無い App の app_drop: $(cat "$T/aput")"
[ "$(S dleam_ledger "select count(*) from ledger.screens where database = 'sc1_acme' and app = 'aone'")" = 1 ] || fail "app_drop gone が他の App(aone)の版を消した"
ok "A2 app_drop:当社の署名だけ(Worker の鍵 401・request_id 無し 400)。App・版・文・招き・変更権を 1 取引で消し(audit は残して app_drop を 1 行)、置き場の HTML も消す。消した App は流せず置けず 404、2 度目は dropped false、他の App は残る"

# ================= 版・猶予・外し =================
H_ENTRY2=$(html add "$ADD" extra "select count(*) from orders")
c=$(reg_key sc1_acme "$OW1" sc1_acme "$(screens_json --arg a "$H_ENTRY2" '{app: "entry", html: $a}')"); code_is "$c" 200 "書き替えられない" "$T/reg"
jq -e '.version == 2' "$T/reg" >/dev/null || fail "版が 2 でない"
[ "$(S dleam_ledger "select count(*) from ledger.screens where database = 'sc1_acme' and app = 'entry' and superseded_at is not null and version = 1")" = 1 ] || fail "前の版に superseded_at が付かない"
FP_EXTRA=$(jq -r '.statements[] | select(.id == "extra") | .fingerprint' "$T/reg")
c=$(wreq "$(runbody sc1_acme entry "$FP_EXTRA" '[]' "$VA")"); code_is "$c" 200 "新しい版の文が流れない"
c=$(wreq "$(runbody sc1_acme entry "$FP_ADD" '["g", 2]' "$VA")"); code_is "$c" 200 "前の版の文が猶予の内で流れない(同じ文は新しい版にもある)"
# 前の版にだけある文:list を落とした版にして、list の文が 24 時間の猶予の内だけ通る
c=$(reg_key sc1_acme "$OW1" sc1_acme "$(screens_json --arg a "$(html only2 'select 2')" '{app: "list", html: $a}')"); code_is "$c" 200 "list の版 2" "$T/reg"
c=$(wreq "$(runbody sc1_acme list "$FP_LIST" '[]' "$VA")"); code_is "$c" 200 "前の版(list の文)が 24 時間の内に流れない"
S dleam_ledger "update ledger.screens set superseded_at = now() - interval '25 hours' where database = 'sc1_acme' and app = 'list' and version = 1" >/dev/null
flush sc1_acme; flush sc2_acme
c=$(wreq "$(runbody sc1_acme list "$FP_LIST" '[]' "$VA")"); code_is "$c" 409 "24 時間を過ぎた前の版の文が通った"
ok "版:書き替えで version が進み、前の版の文は 24 時間だけ通る(25 時間後は 409)"
# 外し(当社の署名)
adm() { printf '%s' "$1" > "$T/abody"; curl -s -o "$T/out" -w '%{http_code}' -XPOST "http://127.0.0.1:$front_a/screen/admin" -H "dleam-sig: ${2:-c1}.$(sign screen-admin "$T/abody" "${3:-company}")" --data-binary @"$T/abody"; }
c=$(adm "$(jq -cn --argjson exp "$(($(now) + 60))" '{op: "withdraw", db: "sc1_acme", app: "entry", version: 2, exp: $exp}')" c1 worker); code_is "$c" 401 "Worker の鍵の署名で外せた"
c=$(adm "$(jq -cn --argjson exp "$(($(now) + 60))" '{op: "withdraw", db: "sc1_acme", app: "entry", version: 2, exp: $exp}')"); code_is "$c" 200 "当社の署名で版を外せない"
c=$(wreq "$(runbody sc1_acme entry "$FP_EXTRA" '[]' "$VA")"); code_is "$c" 409 "外した版の文が通った"
c=$(wreq "$(runbody sc1_acme entry "$FP_ADD" '["h", 2]' "$VA")"); code_is "$c" 200 "版 2 を外したら版 1 の文は流れる(外したのは 2 だけ)"
c=$(adm "$(jq -cn --argjson exp "$(($(now) + 60))" '{op: "withdraw", db: "sc1_acme", app: "entry", exp: $exp}')"); code_is "$c" 200 "画面を消せない"
c=$(wreq "$(runbody sc1_acme entry "$FP_ADD" '["h", 2]' "$VA")"); code_is "$c" 409 "消した画面の文が通った"
ok "外し:当社の署名だけで版・画面を外せる(Worker の鍵は 401)。外した文は次の要求から 409"
# 当社が外した中身(同じ bundle_sha256)は置き直せない(403 withdrawn_content。database の中の別の名でも。deploy-a 便)。以降の置き直しは注釈だけ違う HTML で
c=$(reg_key sc1_acme "$OW1" sc1_acme "$REQ"); code_is "$c" 403 "当社が外した中身を置き直せた" "$T/reg"; err_is "$T/reg" withdrawn_content
c=$(reg_key sc1_acme "$OW1" sc1_acme "$(screens_json --arg a "$H_ENTRY" '{app: "entryagain", html: $a}')"); code_is "$c" 403 "当社が外した中身を別の名で置けた" "$T/reg"; err_is "$T/reg" withdrawn_content
REQ=$(screens_json --arg a "$H_ENTRY<!-- after the withdraw -->" '{app: "entry", html: $a}')
ok "当社が外した中身は同じ名でも別の名でも置き直せない(403 withdrawn_content)"

# ================= C. IdP の道 =================
OWNER_KEYPW=$OW1
c=$(bind_key sc1_acme sc1_acme "$OW1" "$(jq -cn --arg iss "$ISS" '{op: "bind", role: "r1", iss: $iss, sub: "github:111"}')"); code_is "$c" 200 "結べない" "$T/bind"
c=$(bind_key sc1_acme sc1_acme "$OW1" "$(jq -cn --arg iss "$ISS" '{op: "bind", role: "r2", iss: $iss, sub: "github:222"}')"); code_is "$c" 200 "r2 に結べない" "$T/bind"
c=$(bind_key sc1_acme sc1_acme__r1 "$(pwof "$keys/r1.env")" "$(jq -cn --arg iss "$ISS" '{op: "bind", role: "r1", iss: $iss, sub: "github:333"}')"); code_is "$c" 403 "持ち主でない鍵で結べた" "$T/bind"
c=$(bind_key sc1_acme sc1_acme "$OW1" "$(jq -cn --arg iss "$ISS" '{op: "bind", role: "sc1_acme", iss: $iss, sub: "github:333"}')"); code_is "$c" 400 "持ち主の role に結べた" "$T/bind"   # pg_name の形(`_` を持つ)は label でなく 400 bad_role(deploy-a 便。前は label と読んで 403)
c=$(bind_key sc1_acme sc1_acme "$OW1" "$(jq -cn --arg iss "$ISS" '{op: "bind", role: "dleam_ddl_sc1_acme", iss: $iss, sub: "github:333"}')"); code_is "$c" 400 "DDL の口の role に結べた" "$T/bind"
c=$(bind_key sc1_acme sc1_acme "$OW1" "$(jq -cn --arg iss "$ISS" '{op: "bind", role: "nosuch", iss: $iss, sub: "github:333"}')"); code_is "$c" 403 "発行していない role に結べた" "$T/bind"
c=$(bind_key sc1_acme sc1_acme wrongpw "$(jq -cn --arg iss "$ISS" '{op: "bind", role: "r1", iss: $iss, sub: "github:333"}')"); code_is "$c" 401 "間違った鍵で結べた" "$T/bind"
[ "$(S dleam_ledger "select count(*) from ledger.bindings where database = 'sc1_acme'")" = 2 ] || fail "結びの数(2 を期待)"
ok "結び:持ち主の鍵でだけ書ける。持ち主でない role の鍵・持ち主の role・DDL の口の role・発行していない role・間違った鍵は断る"
REQI=$(screens_json --arg a "$(html w "$ADD" e "$SECRET")" '{db: "sc1_acme", role: "r1", app: "notes", html: $a}')
c=$(reg_idp "$(tok github:111)" "$REQI"); code_is "$c" 400 "r1 で secret の読みが通った(r1 は secret を持たない)" "$T/reg"
REQI=$(screens_json --arg a "$(html w "$ADD" l "$LIST")" '{db: "sc1_acme", role: "r1", app: "notes", html: $a}')
# 同じ HTML は版を作らない(unchanged。deploy-a 便)。版を重ねる試しは注釈だけ違う HTML で(文と指紋は同じ)
REQI2=$(screens_json --arg a "$(html w "$ADD" l "$LIST")<!-- v2 -->" '{db: "sc1_acme", role: "r1", app: "notes", html: $a}')
REQI3=$(screens_json --arg a "$(html w "$ADD" l "$LIST")<!-- v3 -->" '{db: "sc1_acme", role: "r1", app: "notes", html: $a}')
c=$(reg_idp "$(tok github:111)" "$REQI"); code_is "$c" 200 "結ばれた主体が IdP の道で置けない" "$T/reg"
jq -e '.role == "sc1_acme__r1" and .put_by == "sub:github:111"' "$T/reg" >/dev/null || fail "IdP の道の応答: $(cat "$T/reg")"
FP_NW=$(jq -r '.statements[] | select(.id == "w") | .fingerprint' "$T/reg"); FP_NL=$(jq -r '.statements[] | select(.id == "l") | .fingerprint' "$T/reg")
[ "$(S dleam_ledger "select a.owner || '|' || s.put_by || '|' || s.client from ledger.screens s join ledger.apps a using (database, app) where app = 'notes'")" = 'sub:github:111|sub:github:111|claude.ai' ] || fail "所有者・置いた主体・client が台帳に無い"
ok "IdP の道:結ばれた主体が role r1 で置ける(role は r1 の名、所有者・置いた主体 sub:github:111・client claude.ai)"
c=$(app_put sc1_acme notes2 sub:github:111); code_is "$c" 200 "App notes2 を作れない" "$T/aput"; grant sc1_acme notes2 sub:github:111 manage
c=$(curl -s -o "$T/reg" -w '%{http_code}' -XPOST "http://127.0.0.1:$front_a/screen/register" -H "Authorization: Bearer $(tok github:111)" --data-binary "$(screens_json --arg a "$(html w "$ADD")" '{db: "sc1_acme", app: "notes2", html: $a}')"); code_is "$c" 200 "role を省いて(結びが 1 つ)置けない" "$T/reg"
[ "$(S dleam_ledger "select client from ledger.screens where app = 'notes2'")" = 'https://claude.ai/test' ] || fail "Dleam-Client が無い時に token の client_id が台帳に残らない"
ok "IdP の道:role を省けば結びが 1 つの role。Dleam-Client が無ければ token の client_id(https://claude.ai/test)が client として残る"
c=$(NOAPP=1 reg_idp "$(tok github:111)" "$(screens_json --arg a "$H_LIST" '{db: "sc1_acme", role: "r1", app: "nosuchapp", html: $a}')"); code_is "$c" 404 "台帳に無い App に IdP の道で置けた" "$T/reg"; err_is "$T/reg" no_such_app
[ "$(S dleam_ledger "select count(*) from ledger.screens where database = 'sc1_acme' and app = 'nosuchapp'")" = 0 ] || fail "台帳に無い App に版ができた"
ok "IdP の道:結ばれた主体でも、台帳に無い App には置けない(404 no_such_app。H1a)"
# 新しい画面でも、結ばれていない role では置けない(書き替えの線に隠れない)
c=$(reg_idp "$(tok github:222)" "$(screens_json --arg a "$(html w "$ADD")" '{db: "sc1_acme", role: "r1", app: "fresh", html: $a}')"); code_is "$c" 403 "r1 に結ばれていない主体が新しい画面を r1 で置けた" "$T/reg"; err_is "$T/reg" not_bound
[ "$(S dleam_ledger "select count(*) from ledger.screens where app = 'fresh'")" = 0 ] || fail "断った画面が台帳に残った"
c=$(reg_idp "$(tok github:222)" "$REQI"); code_is "$c" 403 "r1 に結ばれていない主体が r1 で置けた" "$T/reg"; err_is "$T/reg" not_bound
c=$(reg_idp "$(tok github:222)" "$(screens_json --arg a "$(html w "$ADD")" '{db: "sc1_acme", role: "sc1_acme", app: "ownerrole", html: $a}')"); code_is "$c" 400 "持ち主の role で IdP の道で置けた" "$T/reg"; err_is "$T/reg" bad_role   # pg_name の形の持ち主の role は label でない(deploy-a 便)
c=$(reg_idp "$(tok github:222)" "$(screens_json --arg a "$(html w "$ADD")" '{db: "sc1_acme", role: "dleam_ddl_sc1_acme", app: "ddlrole", html: $a}')"); code_is "$c" 400 "DDL の口の role で IdP の道で置けた" "$T/reg"
c=$(reg_idp "$(tok github:222)" "$(screens_json --arg a "$(html w "$SECRET")" '{db: "sc1_acme", role: "nokey", app: "nokeyscreen", html: $a}')"); code_is "$c" 403 "結ばれていない role(nokey)" "$T/reg"
S dleam_ledger "insert into ledger.bindings (database, role, iss, sub, bound_by) values ('sc1_acme', 'sc1_acme__nokey', '$ISS', 'github:222', 'test')" >/dev/null
flush sc1_acme; flush sc2_acme
c=$(reg_idp "$(tok github:222)" "$(screens_json --arg a "$(html w "$SECRET")" '{db: "sc1_acme", role: "nokey", app: "nokeyscreen", html: $a}')"); code_is "$c" 409 "鍵を預かっていない role で置けた" "$T/reg"; err_is "$T/reg" no_stored_key
c=$(reg_idp "$(tok github:111 https://sc2_acme.dleam.io)" "$REQI"); code_is "$c" 401 "別のテナント宛ての token が通った" "$T/reg"
c=$(reg_idp "$(tok github:111 https://sc1_acme.dleam.io -100)" "$REQI"); code_is "$c" 401 "期限切れの token が通った" "$T/reg"
c=$(reg_idp "$(tok github:111 https://sc1_acme.dleam.io 300 other)" "$REQI"); code_is "$c" 401 "知らない kid の token が通った" "$T/reg"
c=$(ISS_OVERRIDE=https://evil.test reg_idp "$(ISS_OVERRIDE=https://evil.test tok github:111)" "$REQI"); code_is "$c" 401 "知らない issuer の token が通った" "$T/reg"
c=$(curl -s -o "$T/reg" -w '%{http_code}' -XPOST "http://127.0.0.1:$front_a/screen/register" --data-binary "$REQI"); code_is "$c" 401 "認証なしで置けた" "$T/reg"
ok "IdP の道の拒否:r1 に結ばれていない主体・持ち主の role・DDL の口の role・鍵を預かっていない role・別テナント宛て・期限切れ・知らない kid/issuer・認証なし"
# role の取り消しは、結びと預かった鍵を台帳から同じ取引で消す(前段の口が無い設定でも)。同じ名で作り直した role に、取り消す前の結びが付かない
( unset DLEAM_FRONT_ADMIN_URL; rsh delete sc1_acme nokey >/dev/null 2>&1 ) || fail "role nokey を取り消せない"
[ "$(S dleam_ledger "select count(*) from ledger.bindings where database = 'sc1_acme' and role = 'sc1_acme__nokey'")" = 0 ] || fail "取り消した role の結びが台帳に残った(前段の口が無い設定)"
( unset DLEAM_FRONT_ADMIN_URL; rsh create sc1_acme nokey --type readonly --key-file "$keys/nokey2.env" >/dev/null 2>&1 ) || fail "role nokey を作り直せない"
flush sc1_acme
c=$(reg_idp "$(tok github:222)" "$(screens_json --arg a "$(html w "$SECRET")" '{db: "sc1_acme", role: "nokey", app: "nokeyscreen", html: $a}')"); code_is "$c" 403 "作り直した role に、取り消す前の結びが付いた" "$T/reg"; err_is "$T/reg" not_bound
ok "role の取り消しは結びと預かった鍵を台帳から消す(前段の口が無くても)。作り直した role に古い結びは付かない"
# 書き替えの線(H1b):ledger.app_access で manage の主体だけが、その時結ばれていれば書き替えられる。use の人・行の無い人は 403 not_allowed
S dleam_ledger "insert into ledger.bindings (database, role, iss, sub, bound_by) values ('sc1_acme', 'sc1_acme__r1', '$ISS', 'github:222', 'test')" >/dev/null
flush sc1_acme; flush sc2_acme
c=$(reg_idp "$(tok github:222)" "$REQI"); code_is "$c" 403 "app_access に行の無い主体が書き替えられた" "$T/reg"; err_is "$T/reg" not_allowed
grant sc1_acme notes sub:github:222 use
c=$(reg_idp "$(tok github:222)" "$REQI2"); code_is "$c" 403 "use の主体が書き替えられた(置くのは manage だけ)" "$T/reg"; err_is "$T/reg" not_allowed
[ "$(S dleam_ledger "select count(*) from ledger.screens where database = 'sc1_acme' and app = 'notes'")" = 1 ] || fail "断った置きで notes の版が増えた"
# 所有者(ledger.apps.owner)というだけでは置けない(所有者の力は console が manage の行に写す)
c=$(APB '{"op":"app_put","db":"sc1_acme","app":"notes","org":"acme","owner":"sub:github:222"}'); code_is "$c" 200 "notes の所有者を替えられない" "$T/aput"
c=$(reg_idp "$(tok github:222)" "$REQI2"); code_is "$c" 403 "app_access で use の所有者が書き替えられた" "$T/reg"; err_is "$T/reg" not_allowed
c=$(APB '{"op":"app_put","db":"sc1_acme","app":"notes","org":"acme","owner":"sub:github:111"}'); code_is "$c" 200 "notes の所有者を戻せない" "$T/aput"
grant sc1_acme notes sub:github:222 manage
c=$(reg_idp "$(tok github:222)" "$REQI2"); code_is "$c" 200 "manage を写された主体が書き替えられない" "$T/reg"
# 置く取引の中は写し(5 秒)を通さず台帳を引き直す:写しが manage のまま台帳から外れた主体は、取引の中で 403(前確かめの写しに隠れない)
c=$(mreq '{"op":"viewer","db":"sc1_acme","app":"notes","host":"acme-notes","token":"'"$(vtok github:222 https://acme-notes.dleam.app)"'"}'); code_is "$c" 200 "meta viewer(222。写しを温める)" "$T/meta"
S dleam_ledger "delete from ledger.app_access where database = 'sc1_acme' and app = 'notes' and principal = 'sub:github:222'" >/dev/null
c=$(reg_idp "$(tok github:222)" "$REQI3"); code_is "$c" 403 "写しが古い間に、台帳から外した主体が置けた(取引の中で台帳を引き直していない)" "$T/reg"; err_is "$T/reg" not_allowed
grant sc1_acme notes sub:github:222 manage
S dleam_ledger "delete from ledger.bindings where sub = 'github:222' and role = 'sc1_acme__r1'" >/dev/null
flush sc1_acme; flush sc2_acme
c=$(reg_idp "$(tok github:222)" "$REQI3"); code_is "$c" 403 "r1 から外れた manage の主体が書き替えられた" "$T/reg"; err_is "$T/reg" not_bound
c=$(reg_idp "$(tok github:111)" "$REQI3"); code_is "$c" 200 "所有者が書き替えられない" "$T/reg"
cp "$T/reg" "$T/reg-notes"
jq -e '.version == 3' "$T/reg" >/dev/null || fail "notes の版(111 の 1 回目・222 の 1 回・111 の 2 回目で 3): $(cat "$T/reg")"
ok "書き替え(H1b):app_access で manage の主体だけが、その時結ばれていれば書き替えられる(use の人・行の無い人・apps.owner というだけの人は 403 not_allowed、結びを外せば manage でも 403 not_bound)。置くたびに role を付け替える"
# 付け替え:所有者 111(r1)が置いた画面 swap を、変更権を渡された 222(r2 に結ばれている)が r2 で置き直すと、画面の role は r2 に付け替わる
c=$(reg_idp "$(tok github:111)" "$(screens_json --arg a "$(html q "$LIST")" '{db: "sc1_acme", role: "r1", app: "swap", html: $a}')"); code_is "$c" 200 "swap(r1)を置けない" "$T/reg"
grant sc1_acme swap sub:github:222 manage
c=$(reg_idp "$(tok github:222)" "$(screens_json --arg a "$(html q "$SECRET")" '{db: "sc1_acme", role: "r2", app: "swap", html: $a}')"); code_is "$c" 200 "manage の主体が r2 で置き直せない" "$T/reg"
[ "$(S dleam_ledger "select s.role || '|' || a.owner || '|' || s.put_by from ledger.screens s join ledger.apps a using (database, app) where app = 'swap' order by version desc limit 1")" = 'sc1_acme__r2|sub:github:111|sub:github:222' ] || fail "付け替えの後の role・所有者・置いた主体(sc1_acme__r2|sub:github:111|sub:github:222 を期待)"
ok "付け替え:manage の主体が自分の結ばれた role r2 で置き直すと、画面の role が r1 → r2 に替わる(所有者は 111 のまま、置いた主体は 222)"
# 流す(H1b):designated の App を見る・流すのは app_access に行がある主体だけ(見る人の token を前段が確かめる。Worker の言う主体は使わない)。
# 222 は notes の manage から外す(console の計算し直し)。222 は r2 に結ばれているが、それは見る理由にならない
grant sc1_acme notes sub:github:222 none
FP_NL=$(jq -r '.statements[] | select(.id == "l") | .fingerprint' "$T/reg-notes"); FP_NW=$(jq -r '.statements[] | select(.id == "w") | .fingerprint' "$T/reg-notes")
c=$(wreq "$(runbody sc1_acme notes "$FP_NW" '["n1", 1]' "$(va github:111 acme-notes)")"); code_is "$c" 200 "app_access で manage の主体が designated の画面を流せない"
jq -e '.command == "INSERT"' "$T/out" >/dev/null || fail "INSERT の応答"
[ "$(S sc1_acme "select created_by from orders where item = 'n1'")" = github:111 ] || fail "private の @visitor が token の主体(github:111)でない(Worker の id が入った): $(S sc1_acme "select created_by from orders where item = 'n1'")"
c=$(wreq "$(runbody sc1_acme notes "$FP_NL" '[]' "$(va github:111 acme-notes)")"); code_is "$c" 200 "list"
jq -e '.rows | length == 1' "$T/out" >/dev/null || fail "list の行(token の主体の行だけ)"
c=$(wreq "$(runbody sc1_acme notes "$FP_NW" '["n2", 1]' "$(va github:222 acme-notes)")"); code_is "$c" 403 "app_access から外した主体(r2 に結ばれた)が designated の画面を流せた"
c=$(wreq "$(runbody sc1_acme notes "$FP_NL" '[]' "$(va github:999 acme-notes)")"); code_is "$c" 403 "app_access に行の無い主体が流せた"
# 結びだけでは見られない(H1b、役員 2026-12-02 の問い 5):333 を画面の role r1 に結んでも、app_access に行が無ければ 403
c=$(bind_key sc1_acme sc1_acme "$OW1" "$(jq -cn --arg iss "$ISS" '{op: "bind", role: "r1", iss: $iss, sub: "github:333"}')"); code_is "$c" 200 "333 を r1 に結べない" "$T/bind"
c=$(wreq "$(runbody sc1_acme notes "$FP_NL" '[]' "$(va github:333 acme-notes)")"); code_is "$c" 403 "画面の role に結ばれただけの主体が designated の画面を流せた(結びは見る理由にしない)"
c=$(mreq '{"op":"viewer","db":"sc1_acme","app":"notes","host":"acme-notes","token":"'"$(vtok github:333 https://acme-notes.dleam.app)"'"}'); code_is "$c" 200 "meta viewer" "$T/meta"
jq -e '.allow == false and .reason == "forbidden"' "$T/meta" >/dev/null || fail "meta viewer が結ばれただけの主体を通した: $(cat "$T/meta")"
c=$(mreq '{"op":"list","db":"sc1_acme","app":"notes","host":"acme-notes","token":"'"$(vtok github:333 https://acme-notes.dleam.app)"'"}'); code_is "$c" 200 "meta list" "$T/meta"
jq -e '[.apps[] | select(.app == "notes") | .allow] == [false]' "$T/meta" >/dev/null || fail "meta list の allow が結ばれただけの主体に true: $(cat "$T/meta")"
# H7r2(H7 のゲート 2 の P1-4):list の token は要求の App の host に縛る。manage の 111 でも、別の App(swap)の host に出た token では notes の allow は付かない
c=$(mreq '{"op":"list","db":"sc1_acme","app":"notes","host":"acme-notes","token":"'"$(vtok github:111 https://acme-notes.dleam.app)"'"}'); code_is "$c" 200 "meta list(111・notes の host)" "$T/meta"
jq -e '[.apps[] | select(.app == "notes") | .allow] == [true]' "$T/meta" >/dev/null || fail "meta list が notes の host の 111 に notes の allow を付けない: $(cat "$T/meta")"
c=$(mreq '{"op":"list","db":"sc1_acme","app":"swap","host":"acme-swap","token":"'"$(vtok github:111 https://acme-swap.dleam.app)"'"}'); code_is "$c" 200 "meta list(111・swap の host)" "$T/meta"
jq -e '[.apps[] | select(.app == "notes") | .allow] == [false]' "$T/meta" >/dev/null || fail "meta list が別の App(swap)の host の token で notes の allow を付けた: $(cat "$T/meta")"
c=$(mreq '{"op":"list","db":"sc1_acme","app":"notes","host":"acme-swap","token":"'"$(vtok github:111 https://acme-swap.dleam.app)"'"}'); code_is "$c" 200 "meta list(app と host の食い違い)" "$T/meta"
jq -e '[.apps[] | select(.app == "notes") | .allow] == [false]' "$T/meta" >/dev/null || fail "meta list が app と違う host の token で notes の allow を付けた: $(cat "$T/meta")"
c=$(mreq '{"op":"list","db":"sc1_acme","host":"acme-notes","token":"'"$(vtok github:111 https://acme-notes.dleam.app)"'"}'); code_is "$c" 400 "meta list(token があって app が無い)" "$T/meta"
c=$(mreq '{"op":"viewer","db":"sc1_acme","app":"notes","host":"acme-notes","token":"'"$(vtok github:111 https://acme-notes.dleam.app)"'"}'); code_is "$c" 200 "meta viewer(111)" "$T/meta"
jq -e '.allow == true and .mode == "rw" and .sub == "github:111"' "$T/meta" >/dev/null || fail "meta viewer が manage の主体を通さない: $(cat "$T/meta")"
c=$(bind_key sc1_acme sc1_acme "$OW1" "$(jq -cn --arg iss "$ISS" '{op: "unbind", role: "r1", iss: $iss, sub: "github:333"}')"); code_is "$c" 200 "333 を外せない" "$T/bind"
c=$(wreq "$(runbody sc1_acme notes "$FP_NL" '[]' "$VA")"); code_is "$c" 401 "token の無い訪問者が private を流せた"; err_is "$T/out" signin_required
[ "$(S sc1_acme "select count(*) from orders where item = 'n2'")" = 0 ] || fail "断った要求が書いた"
ok "流す(H1b):app_access に行のある主体は流せ、@visitor は token の主体。行の無い主体は、画面の role に結ばれていても 403(meta の viewer・list の allow も false)、token の無い訪問者は 401 signin_required(表は変わらない)"
# use:App を開き、登録した文で見る・入れる(読むだけの招きは無くなった。書けなくしたい App は読む文だけを登録する)
grant sc1_acme notes sub:github:555 use
c=$(wreq "$(runbody sc1_acme notes "$FP_NL" '[]' "$(va github:555 acme-notes)")"); code_is "$c" 200 "use の人が読めない"
c=$(wreq "$(runbody sc1_acme notes "$FP_NW" '["n4", 1]' "$(va github:555 acme-notes)")"); code_is "$c" 200 "use の人が入れられない"
[ "$(S sc1_acme "select created_by from orders where item = 'n4'")" = github:555 ] || fail "use の人の書き込み(n4 が 555 で入る)"
ok "use の人は登録した文で見る・入れる(@visitor は token の主体)"
# 結びを外しても app_access の行があれば見られる(結びは見る理由でも外す理由でもない)。置くには結びが要る(IdP の道)。app_access から外せば次の要求から 403
c=$(bind_key sc1_acme sc1_acme "$OW1" "$(jq -cn --arg iss "$ISS" '{op: "unbind", role: "r1", iss: $iss, sub: "github:111"}')"); code_is "$c" 200 "外せない" "$T/bind"
c=$(wreq "$(runbody sc1_acme notes "$FP_NL" '[]' "$(va github:111 acme-notes)")"); code_is "$c" 200 "結びを外した manage の主体が見られない(結びは見る判定に効かない)"
c=$(reg_idp "$(tok github:111)" "$REQI"); code_is "$c" 403 "結びを外した主体が置けた" "$T/reg"; err_is "$T/reg" not_bound
grant sc1_acme notes sub:github:111 none
c=$(wreq "$(runbody sc1_acme notes "$FP_NL" '[]' "$(va github:111 acme-notes)")"); code_is "$c" 403 "app_access から外した主体の次の要求が通った(所有者であることは見る力にならない)"
ok "結びを外しても app_access の行があれば見られ、置けない(not_bound)。app_access から外せば次の要求から 403(apps.owner のままでも)"
# 画面を public に下げればその画面は role に結ばれていなくても流れる(Worker が cookie を確かめる段)。権限は画面の role のまま(r1)
lvl sc1_acme public notes
flush sc1_acme; flush sc2_acme
c=$(wreq "$(runbody sc1_acme notes "$FP_NL" '[]' "$VA")"); code_is "$c" 200 "public の画面が流れない"
ok "public の画面は、結びの無い訪問者でも、画面の role(r1)の力で流れる"

# ================= F. private の見る人(便 private) =================
# 2 テナント(sc1_acme・sc2_acme)・role r1(sc1_acme・sc2_acme とも)と r2(sc1_acme)・招いた外の人。画面 vault(sc1_acme、role r1)と vault2(sc2_acme、role r1)は private(既定)
KR1=$keys/r1.env; KR2=$keys/r2.env; KS2=$keys/sc2r1.env
REQV=$(screens_json --arg a "$(html w "$ADD" l "$LIST")" '{db: "sc1_acme", app: "vault", html: $a}')
c=$(reg_key sc1_acme "$(pwof "$KR1")" sc1_acme__r1 "$REQV"); code_is "$c" 200 "鍵の道で vault を置けない" "$T/reg"
FP_VW=$(fp_of "$T/reg" w); FP_VL=$(fp_of "$T/reg" l)
REQV2=$(screens_json --arg a "$(html w "$ADD" l "$LIST")" '{db: "sc2_acme", app: "vault2", html: $a}')
c=$(reg_key sc2_acme "$(pwof "$KS2")" sc2_acme__r1 "$REQV2"); code_is "$c" 200 "鍵の道で vault2 を置けない" "$T/reg"
FP_V2W=$(fp_of "$T/reg" w); FP_V2L=$(fp_of "$T/reg" l)
for who in 301:r1 302:r2; do
  c=$(bind_key sc1_acme sc1_acme "$OW1" "$(jq -cn --arg iss "$ISS" --arg r "${who#*:}" --arg s "github:${who%%:*}" '{op: "bind", role: $r, iss: $iss, sub: $s}')"); code_is "$c" 200 "結べない $who" "$T/bind"
done
c=$(bind_key sc2_acme sc2_acme "$OW2" "$(jq -cn --arg iss "$ISS" '{op: "bind", role: "r1", iss: $iss, sub: "github:310"}')"); code_is "$c" 200 "sc2_acme で結べない" "$T/bind"
VW() { runbody sc1_acme vault "$FP_VW" "$1" "$2"; }
VL() { runbody sc1_acme vault "$FP_VL" '[]' "$1"; }
# F1(H1b):vault の role r1 に結ばれただけの 301 は流せない。console が app_access に use を写せば流せ、@visitor は token の主体(Worker の id ではない)
c=$(wreq "$(VL "$(va github:301)")"); code_is "$c" 403 "画面の role に結ばれただけの主体が vault を流せた(結びは見る理由にしない)"
grant sc1_acme vault sub:github:301 use; grant sc2_acme vault2 sub:github:310 use
c=$(wreq "$(VW '["f1", 1]' "$(va github:301)")"); code_is "$c" 200 "use を写された主体が vault を流せない"
[ "$(S sc1_acme "select created_by from orders where item = 'f1'")" = github:301 ] || fail "private の @visitor が token の主体でない"
c=$(wreq "$(VL "$(va github:301)")"); code_is "$c" 200 "list"; jq -e '.rows | length == 1' "$T/out" >/dev/null || fail "list の行"
# F2:token が無い・Worker の言う sub・iss だけ(古い形)・Worker の言う主体と token の主体が違う
c=$(wreq "$(VL "$VA")"); code_is "$c" 401 "token の無い訪問者が通った"; err_is "$T/out" signin_required
c=$(wreq "$(VL "$(jq -cn --arg iss "$ISS" '{id: "a", name: "a", kind: "account", sub: "github:301", iss: $iss}')")"); code_is "$c" 401 "Worker の言う sub・iss だけで通った(front のゲート 2 P1-2)"
c=$(wreq "$(VL "$(jq -cn --arg iss "$ISS" --arg t "$(vtok github:999)" '{id: "a", name: "a", kind: "account", sub: "github:301", iss: $iss, token: $t, host: "acme-vault"}')")"); code_is "$c" 403 "Worker の言う sub(結ばれた 301)が token の主体(999)に勝った"
# F3:token の typ・宛先・host・期限・寿命・kid・issuer
c=$(wreq "$(VL "$(vv "$(vtok github:301 https://acme-vault.dleam.app 300 idp1 front)")")"); code_is "$c" 401 "typ が dleam-front+jwt の token が見る人に通った"; err_is "$T/out" bad_token
c=$(wreq "$(VL "$(vv "$(vtok github:301 https://sc1_acme.dleam.io)")")"); code_is "$c" 401 "テナント宛ての token(typ viewer)が通った"
c=$(wreq "$(VL "$(vv "$(vtok github:301 https://acme-other.dleam.app)")")"); code_is "$c" 401 "他の host 宛ての token が通った"
c=$(wreq "$(VL "$(vv "$(vtok github:301 https://other-vault.dleam.app)" other-vault)")"); code_is "$c" 401 "他のテナントの host で出した token を sc1_acme の画面に使えた(host が database の物でない)"
c=$(wreq "$(VL "$(vv "$(vtok github:301 https://acme-vault.dleam.app)" acme-)")"); code_is "$c" 401 "形の外れた host が通った"
c=$(wreq "$(VL "$(vv "$(vtok github:301 https://acme-vault.dleam.app 1800)" acme-other)")"); code_is "$c" 401 "aud と host の label が違うのに通った"
c=$(wreq "$(VL "$(vv "$(vtok github:301 https://acme-vault.dleam.app -100)")")"); code_is "$c" 401 "期限切れの token が通った"
c=$(wreq "$(VL "$(vv "$(vtok github:301 https://acme-vault.dleam.app 4000)")")"); code_is "$c" 401 "寿命が 1 時間を超える token が通った"
c=$(wreq "$(VL "$(vv "$(vtok github:301 https://acme-vault.dleam.app 300 other)")")"); code_is "$c" 401 "知らない kid の token が通った"
c=$(wreq "$(VL "$(vv "$(ISS_OVERRIDE=https://evil.test vtok github:301)")")"); code_is "$c" 401 "知らない issuer の token が通った"
c=$(wreq "$(VL "$(vv "x.y.z")")"); code_is "$c" 401 "読めない token が通った"
# 見る人の token は IdP の道(register)に使えない
c=$(reg_idp "$(vtok github:301 https://sc1_acme.dleam.io)" "$REQI"); code_is "$c" 401 "見る人の token が IdP の道(register)で通った" "$T/reg"
ok "private の token:token 無し・Worker の sub・iss だけ・typ 違い・宛先違い・他のテナントの host・形の外れた host・期限切れ・寿命超過・知らない kid/issuer は 401、Worker の言う主体は token に勝たない。見る人の token は IdP の道に使えない"
# F4:別の role の主体・結ばれていない主体・別のテナント
c=$(wreq "$(VL "$(va github:302)")"); code_is "$c" 403 "r2 に結ばれた主体が r1 の画面を見られた"
c=$(wreq "$(VL "$(va github:999)")"); code_is "$c" 403 "結ばれていない主体が見られた"
c=$(wreq "$(runbody sc2_acme vault2 "$FP_V2L" '[]' "$(va github:301 acme-vault)")"); code_is "$c" 401 "sc1_acme で結ばれた主体の token(aud sc1-acme)が sc2_acme の画面に通った"
c=$(wreq "$(runbody sc2_acme vault2 "$FP_V2L" '[]' "$(vv "$(vtok github:301 https://acme-vault2.dleam.app)" acme-vault2)")"); code_is "$c" 403 "sc1_acme でだけ結ばれた主体が sc2_acme の画面を見られた"
c=$(wreq "$(runbody sc2_acme vault2 "$FP_V2L" '[]' "$(vv "$(vtok github:310 https://acme-vault2.dleam.app)" acme-vault2)")"); code_is "$c" 200 "sc2_acme で use の主体が sc2_acme の画面を見られない"
c=$(wreq "$(VL "$(vv "$(vtok github:310 https://acme-vault.dleam.app)")")"); code_is "$c" 403 "sc2_acme でだけ結ばれた主体が sc1_acme の画面を見られた"
c=$(wreq "$(runbody sc1_acme vault2 "$FP_V2L" '[]' "$(va github:301 acme-vault2)")"); code_is "$c" 404 "別のテナントの App の名と指紋が sc1_acme で流れた"; err_is "$T/out" no_such_app
ok "designated の判定:app_access に行の無い主体(別の role に結ばれた主体を含む)は 403、2 つ目のテナントの画面は sc2_acme の app_access の主体だけ(sc1_acme の主体は 401/403、逆も 403)"
# F5(H1b):use の行を足す・外すは次の要求から効く(置き替えた台は写しを捨てる)。use は見る・入れる
OWK() { curl -s -o "$T/acc" -w '%{http_code}' -XPOST "http://127.0.0.1:${FRONT:-$front_a}/screen/access" -H "Neon-Connection-String: postgres://$1:$2@x/$3" --data-binary "$4"; }
grant sc1_acme vault sub:github:501 use
c=$(wreq "$(VL "$(va github:501)")"); code_is "$c" 200 "use の外の人が読めない"
c=$(wreq "$(VW '["f5w", 1]' "$(va github:501)")"); code_is "$c" 200 "use の外の人が入れられない"
grant sc1_acme vault sub:github:501 none
c=$(wreq "$(VL "$(va github:501)")"); code_is "$c" 403 "外した人の次の要求が通った"
ok "use の行を足せば見る・入れるができ、外せば次の要求から 403"
# F5b(H7、H1b のゲートの P1-5):外しの遅れ。置き替えた台(a)は写しを捨てる。他の台(b)に着いた要求も、外した後 5 秒(写しの TTL)を越えて流さない
grant sc1_acme vault sub:github:502 use
c=$(FRONT=$front_b wreq "$(VL "$(va github:502)")"); code_is "$c" 200 "b に着いた use の主体の要求が通らない"
grant sc1_acme vault sub:github:502 none; T0=$(date +%s%N)
while :; do
  c=$(FRONT=$front_b wreq "$(VL "$(va github:502)")")
  [ "$c" = 200 ] || break
  [ $(( ($(date +%s%N) - T0) / 1000000 )) -lt 10000 ] || fail "外した後 10 秒たっても b に着いた要求が流れる"
  sleep 0.2
done
MS=$(( ($(date +%s%N) - T0) / 1000000 ))
code_is "$c" 403 "外した後の b の断りが 403 でない"
[ "$MS" -le 5500 ] || fail "外した後 b に着いた要求が流れなくなるまで ${MS} ms(5 秒の写しを越えた)"
c=$(wreq "$(VL "$(va github:502)")"); code_is "$c" 403 "外した後の a に着いた要求が通った"
ok "外しの遅れ(2 台):a で外した後、b に着いた要求は ${MS} ms で 403(5 秒の写しの内)。a は次の要求から 403"
# F6:結びを外しても app_access の行があれば見られる。招き・アカウントの持ち主の口は無い(400 removed_op)
c=$(bind_key sc1_acme sc1_acme "$OW1" "$(jq -cn --arg iss "$ISS" '{op: "unbind", role: "r1", iss: $iss, sub: "github:301"}')"); code_is "$c" 200 "外せない" "$T/bind"
c=$(wreq "$(VL "$(va github:301)")"); code_is "$c" 200 "結びを外した use の主体が見られない(結びは見る判定に効かない)"
c=$(OWK sc1_acme "$OW1" sc1_acme '{"op":"account_owner_add","sub":"github:601"}'); code_is "$c" 400 "アカウントの持ち主の口が残っている" "$T/acc"; err_is "$T/acc" removed_op
c=$(wreq "$(VL "$(va github:601)")"); code_is "$c" 403 "アカウントの持ち主の口で足そうとした主体が見られた"
ok "結びを外しても app_access の行があれば見られる。アカウントの持ち主の口は 400 removed_op(足そうとした主体は見られない)"
# F7:結び直し(後の段の前提)
c=$(bind_key sc1_acme sc1_acme "$OW1" "$(jq -cn --arg iss "$ISS" '{op: "bind", role: "r1", iss: $iss, sub: "github:301"}')"); code_is "$c" 200 "結び直せない" "$T/bind"

# ================= G. Dleam Access の認可(/screen/access。H1b:ledger.app_access で manage の主体と当社の署名だけ) =================
ACC() { curl -s -o "$T/acc" -w '%{http_code}' -XPOST "http://127.0.0.1:${FRONT:-$front_a}/screen/access" -H "Authorization: Bearer $1" --data-binary "$2"; }
ACCC() { # ACCC <JSON 本文(exp を足す)> [kid] [purpose]:当社の署名
  local body; body=$(printf '%s' "$1" | jq -c --argjson e "$(($(now) + 60))" '{exp: $e} + .'); printf '%s' "$body" > "$T/cbody"
  curl -s -o "$T/acc" -w '%{http_code}' -XPOST "http://127.0.0.1:$front_a/screen/access" -H "dleam-sig: ${2:-c1}.$(sign "${3:-screen-access}" "$T/cbody" company)" --data-binary @"$T/cbody"
}
# 持ち主の role の鍵でなければ(r1 の鍵)断る・間違った鍵・他のテナントの database
c=$(OWK sc1_acme__r1 "$(pwof "$KR1")" sc1_acme '{"op":"get","app":"vault"}'); code_is "$c" 403 "発行した role の鍵で Dleam Access が打てた" "$T/acc"; err_is "$T/acc" owner_key_required
c=$(OWK sc1_acme wrongpw sc1_acme '{"op":"get","app":"vault"}'); code_is "$c" 401 "間違った鍵で打てた" "$T/acc"
c=$(OWK sc1_acme "$OW1" sc1_acme '{"op":"get","app":"vault","db":"sc2_acme"}'); code_is "$c" 400 "鍵の database と本文の db が違うのに通った" "$T/acc"; err_is "$T/acc" db_mismatch
c=$(curl -s -o "$T/acc" -w '%{http_code}' -XPOST "http://127.0.0.1:$front_a/screen/access" --data-binary '{"op":"get","db":"sc1_acme","app":"vault"}'); code_is "$c" 401 "認証なしで打てた" "$T/acc"
# 持ち主の鍵というだけでは打てない(key:sc1_acme に vault の行が無い)。無い App も 403(認可の無い人に App があるかを教えない)、当社の署名なら 404
c=$(OWK sc1_acme "$OW1" sc1_acme '{"op":"get","app":"vault"}'); code_is "$c" 403 "持ち主の鍵というだけで Dleam Access が打てた" "$T/acc"; err_is "$T/acc" not_allowed
c=$(OWK sc1_acme "$OW1" sc1_acme '{"op":"get","app":"nonesuch"}'); code_is "$c" 403 "認可の無い鍵に無い App が 404 で見えた" "$T/acc"
c=$(ACCC '{"op":"get","db":"sc1_acme","app":"nonesuch"}'); code_is "$c" 404 "当社の署名で無い App が 404 でない" "$T/acc"; err_is "$T/acc" no_such_app
c=$(OWK sc1_acme "$OW1" sc1_acme '{"op":"get","app":"Vault"}'); code_is "$c" 400 "label の形でない App の名を Dleam Access が受けた" "$T/acc"
c=$(OWK sc1_acme "$OW1" sc1_acme '{"op":"bogus","app":"vault"}'); code_is "$c" 400 "知らない op が通った" "$T/acc"
# 招き・変更権・所有者の移し・アカウントの持ち主の口は無くした(H1b。400 removed_op。台帳は替わらない)
AUD_RM=$(S dleam_ledger "select count(*) from ledger.audit where database = 'sc1_acme'")
for op in invite uninvite grant_editor revoke_editor set_owner transfer_owner account_owner_add account_owner_remove account_owner_list; do
  c=$(OWK sc1_acme "$OW1" sc1_acme "{\"op\":\"$op\",\"app\":\"vault\",\"sub\":\"github:503\",\"from\":\"github:401\",\"to\":\"github:402\"}"); code_is "$c" 400 "無くした口 $op が通った(持ち主の鍵)" "$T/acc"; err_is "$T/acc" removed_op
done
c=$(ACCC '{"op":"transfer_owner","db":"sc1_acme","from":"github:401","to":"github:402"}'); code_is "$c" 400 "無くした口 transfer_owner が当社の署名で通った" "$T/acc"; err_is "$T/acc" removed_op
c=$(ACC "$(tok github:401)" '{"op":"invite","db":"sc1_acme","app":"vault","sub":"github:402"}'); code_is "$c" 400 "無くした口 invite が IdP の token で通った" "$T/acc"; err_is "$T/acc" removed_op
[ "$(S dleam_ledger "select count(*) from ledger.audit where database = 'sc1_acme'")" = "$AUD_RM" ] || fail "無くした口が台帳(audit)に書いた"
# console の写し:401 は manage、403 は use、持ち主の鍵 key:sc1_acme は manage、301 は use のまま。402 は行無し
c=$(acc sc1_acme vault key:sc1_acme:manage sub:github:401:manage sub:github:403:use sub:github:301:use); code_is "$c" 200 "vault の使える人を写せない" "$T/accr"
OWNER=$(tok github:401); STRANGER=$(tok github:402); USE_TOK=$(tok github:403)
c=$(OWK sc1_acme "$OW1" sc1_acme '{"op":"set_level","app":"vault","level":"world"}'); code_is "$c" 400 "知らない level が通った" "$T/acc"
c=$(OWK sc1_acme "$OW1" sc1_acme '{"op":"get","app":"vault"}'); code_is "$c" 200 "manage を写した持ち主の鍵が get できない" "$T/acc"
c=$(ACC "$OWNER" '{"op":"get","db":"sc1_acme","app":"vault"}'); code_is "$c" 200 "manage の主体が get できない" "$T/acc"
jq -e '.you == "manage" and .level == "designated" and (.access.entries | length) == 4 and (.access.rev | type) == "number" and ([.access.entries[] | select(.principal == "sub:github:403") | .perm] == ["use"]) and (has("invites") | not) and (has("editors") | not)' "$T/acc" >/dev/null || fail "get の中身: $(cat "$T/acc")"
c=$(ACC "$STRANGER" '{"op":"get","db":"sc1_acme","app":"vault"}'); code_is "$c" 403 "行の無い他人が get できた" "$T/acc"; err_is "$T/acc" not_allowed
c=$(ACC "$STRANGER" '{"op":"set_level","db":"sc1_acme","app":"vault","level":"designated"}'); code_is "$c" 403 "行の無い他人が見せ方を替えられた" "$T/acc"
c=$(ACC "$USE_TOK" '{"op":"get","db":"sc1_acme","app":"vault"}'); code_is "$c" 403 "use の主体が get できた" "$T/acc"; err_is "$T/acc" not_allowed
c=$(ACC "$USE_TOK" '{"op":"set_level","db":"sc1_acme","app":"vault","level":"public"}'); code_is "$c" 403 "use の主体が見せ方を下げられた" "$T/acc"
# 合言葉の券は manage だけ(use の人・行の無い人には券を出さない。券の行も見せ方も替わらない)
TK_BEFORE=$(S dleam_ledger "select count(*) from ledger.password_tickets where database = 'sc1_acme' and app = 'vault'")
c=$(ACC "$USE_TOK" '{"op":"set_level","db":"sc1_acme","app":"vault","level":"password"}'); code_is "$c" 403 "use の主体が合言葉の券を取れた" "$T/acc"
c=$(ACC "$STRANGER" '{"op":"set_level","db":"sc1_acme","app":"vault","level":"password"}'); code_is "$c" 403 "app_access に無い人が合言葉の券を取れた" "$T/acc"
jq -e 'has("ticket") | not' "$T/acc" >/dev/null || fail "断った応答に券がある"
[ "$(S dleam_ledger "select count(*) from ledger.password_tickets where database = 'sc1_acme' and app = 'vault'")" = "$TK_BEFORE" ] && [ "$(S dleam_ledger "select level from ledger.apps where database = 'sc1_acme' and app = 'vault'")" = designated ] || fail "断った券の要求で券の行か見せ方が替わった"
# 所有者(ledger.apps.owner)というだけでは打てない。DB の role に結ばれた use の主体も打てない
c=$(APB '{"op":"app_put","db":"sc1_acme","app":"vault","org":"acme","owner":"sub:github:404"}'); code_is "$c" 200 "vault の所有者を替えられない" "$T/aput"
c=$(ACC "$(tok github:404)" '{"op":"get","db":"sc1_acme","app":"vault"}'); code_is "$c" 403 "apps.owner というだけで Dleam Access が打てた" "$T/acc"
c=$(ACC "$(tok github:301)" '{"op":"set_level","db":"sc1_acme","app":"vault","level":"public"}'); code_is "$c" 403 "r1 に結ばれた use の主体が見せ方を替えられた" "$T/acc"
c=$(ACC "$(tok github:401 https://sc2_acme.dleam.io)" '{"op":"get","db":"sc1_acme","app":"vault"}'); code_is "$c" 401 "他のテナント宛ての token で打てた" "$T/acc"
c=$(ACC "$(tok github:401 https://sc2_acme.dleam.io)" '{"op":"get","db":"sc2_acme","app":"vault2"}'); code_is "$c" 403 "sc1_acme の manage の主体が sc2_acme の画面を触れた" "$T/acc"
c=$(ACC "$(vtok github:401 https://sc1_acme.dleam.io)" '{"op":"get","db":"sc1_acme","app":"vault"}'); code_is "$c" 401 "見る人の token が Dleam Access に通った" "$T/acc"
# use の主体は置けない(置く・戻すは manage だけ。301 は vault の role r1 に結ばれている)
c=$(reg_idp "$(tok github:301)" "$REQV"); code_is "$c" 403 "use の主体が置けた" "$T/reg"; err_is "$T/reg" not_allowed
c=$(reg_idp "$(tok github:301)" '{"db":"sc1_acme","app":"vault","from_version":null}'); code_is "$c" 403 "use の主体が戻せた" "$T/reg"; err_is "$T/reg" not_allowed
# manage の主体は見せ方を上げ下げできる
c=$(ACC "$OWNER" '{"op":"set_level","db":"sc1_acme","app":"vault","level":"public"}'); code_is "$c" 200 "manage の主体が public に下げられない" "$T/acc"
c=$(wreq "$(VL "$VA")"); code_is "$c" 200 "public に下げた画面が流れない(Worker が cookie を確かめる段)"
c=$(ACC "$OWNER" '{"op":"set_level","db":"sc1_acme","app":"vault","level":"designated"}'); code_is "$c" 200 "manage の主体が designated に戻せない" "$T/acc"
c=$(wreq "$(VL "$VA")"); code_is "$c" 401 "designated に戻した画面が token 無しで流れた"
# 写しから外した manage の主体は次の要求から 403。当社の署名は写しが無くても打てる
c=$(acc sc1_acme vault key:sc1_acme:manage sub:github:402:manage sub:github:301:use); code_is "$c" 200 "vault の使える人を写し直せない" "$T/accr"
c=$(ACC "$OWNER" '{"op":"get","db":"sc1_acme","app":"vault"}'); code_is "$c" 403 "写しから外した主体の次の要求が通った" "$T/acc"
c=$(ACC "$STRANGER" '{"op":"get","db":"sc1_acme","app":"vault"}'); code_is "$c" 200 "写しで manage になった主体が打てない" "$T/acc"
c=$(ACCC '{"op":"get","db":"sc1_acme","app":"vault"}'); code_is "$c" 200 "当社の署名で get できない" "$T/acc"
c=$(ACCC '{"op":"get","db":"sc1_acme","app":"vault"}' c1 screen-admin); code_is "$c" 401 "外しの用途の署名で Dleam Access が通った" "$T/acc"
c=$(ACCC '{"op":"get","db":"sc1_acme","app":"vault"}' w1); code_is "$c" 401 "知らない kid が通った" "$T/acc"
c=$(ACCC "$(jq -cn '{op: "get", db: "sc1_acme", app: "vault", exp: 1}')"); code_is "$c" 401 "期限切れの署名が通った" "$T/acc"
c=$(wreq "$(VL "$(va github:301)")"); code_is "$c" 200 "写し直しの後も use の主体が流せない"
ok "Dleam Access の認可(H1b):app_access で manage の主体(IdP の主体・持ち主の鍵 key:<db>)と当社の署名だけ。use の主体・行の無い他人・apps.owner というだけ・結ばれただけは 403(合言葉の券も出ない)。無くした口は 400 removed_op。写しから外した主体は次の要求から 403"

# ================= G2. 使える人の写し(/screen/admin の app_access_replace。H1b) =================
APX() { # APX <JSON 本文(exp・request_id を足す。NO_RID=1 なら足さない)> [kid] [purpose]
  local body; body=$(printf '%s' "$1" | jq -c --argjson e "$(($(now) + 60))" --arg r "$(openssl rand -hex 8)" '{exp: $e} + (if env.NO_RID == "1" then {} else {request_id: ("ax-" + $r)} end) + .'); printf '%s' "$body" > "$T/axbody"
  curl -s -o "$T/accr" -w '%{http_code}' -XPOST "http://127.0.0.1:$front_a/screen/admin" -H "dleam-sig: ${2:-c1}.$(sign "${3:-screen-admin}" "$T/axbody" company)" --data-binary @"$T/axbody"
}
c=$(app_put sc1_acme rv key:sc1_acme); code_is "$c" 200 "App rv を作れない" "$T/aput"
c=$(reg_key sc1_acme "$OW1" sc1_acme "$(screens_json --arg a "$(html l "$LIST")" '{app: "rv", html: $a}')"); code_is "$c" 403 "app_access の無い App に持ち主の鍵で置けた" "$T/reg"; err_is "$T/reg" not_allowed
# 署名の無い・Worker の鍵・別の用途の署名・request_id の無い置き替えは断る(台帳は替わらない)
c=$(curl -s -o "$T/accr" -w '%{http_code}' -XPOST "http://127.0.0.1:$front_a/screen/admin" --data-binary "{\"op\":\"app_access_replace\",\"db\":\"sc1_acme\",\"app\":\"rv\",\"rev\":5,\"entries\":[{\"principal\":\"sub:github:701\",\"perm\":\"manage\"}],\"request_id\":\"nosig-0001\",\"exp\":$(($(now) + 60))}")
code_is "$c" 401 "署名の無い置き替えが通った" "$T/accr"
c=$(APX '{"op":"app_access_replace","db":"sc1_acme","app":"rv","rev":5,"entries":[{"principal":"sub:github:701","perm":"manage"}]}' w1 screen-admin); code_is "$c" 401 "Worker の鍵の署名で置き替えが通った" "$T/accr"
c=$(APX '{"op":"app_access_replace","db":"sc1_acme","app":"rv","rev":5,"entries":[{"principal":"sub:github:701","perm":"manage"}]}' c1 screen-access); code_is "$c" 401 "別の用途の署名で置き替えが通った" "$T/accr"
c=$(NO_RID=1 APX '{"op":"app_access_replace","db":"sc1_acme","app":"rv","rev":5,"entries":[{"principal":"sub:github:701","perm":"manage"}]}'); code_is "$c" 400 "request_id の無い置き替えが通った" "$T/accr"
[ "$(S dleam_ledger "select count(*) from ledger.app_access where database = 'sc1_acme' and app = 'rv'")" = 0 ] || fail "断った置き替えが台帳に書いた"
# 形:perm・主体の形・同じ主体 2 つ・entries が配列でない・rev が正の整数でない・知らない欄は 400。台帳に無い App は 404
for b in '{"rev":5,"entries":[{"principal":"sub:github:701","perm":"admin"}]}' '{"rev":5,"entries":[{"principal":"github:701","perm":"use"}]}' \
         '{"rev":5,"entries":[{"principal":"sub:github:701","perm":"use"},{"principal":"sub:github:701","perm":"manage"}]}' '{"rev":5,"entries":{"principal":"sub:github:701","perm":"use"}}' \
         '{"rev":0,"entries":[]}' '{"rev":"5","entries":[]}' '{"entries":[]}' '{"rev":5,"entries":[{"principal":"sub:github:701","perm":"use","extra":1}]}'; do
  c=$(APX "$(jq -c '{op: "app_access_replace", db: "sc1_acme", app: "rv"} + .' <<<"$b")"); code_is "$c" 400 "形の外れた置き替えが通った: $b" "$T/accr"
done
c=$(APX '{"op":"app_access_replace","db":"sc1_acme","app":"nosuchapp","rev":5,"entries":[]}'); code_is "$c" 404 "台帳に無い App の置き替えが 404 でない" "$T/accr"; err_is "$T/accr" no_such_app
# rev:新しい rev は置き替え、同じ rev・同じ中身は changed false、同じ rev・違う中身は 409 rev_conflict、古い rev は 409 stale_rev(何も替えない)
c=$(APX '{"op":"app_access_replace","db":"sc1_acme","app":"rv","rev":10,"entries":[{"principal":"sub:github:701","perm":"use"},{"principal":"key:sc1_acme","perm":"manage"}]}'); code_is "$c" 200 "置き替えられない" "$T/accr"
jq -e '.changed == true and .rev == 10 and .entries == 2' "$T/accr" >/dev/null || fail "置き替えの応答: $(cat "$T/accr")"
c=$(replay /screen/admin screen-admin "$T/axbody"); code_is "$c" 401 "同じ request_id の置き替えの再送が通った" "$T/replay"; err_is "$T/replay" replayed
c=$(APX '{"op":"app_access_replace","db":"sc1_acme","app":"rv","rev":10,"entries":[{"principal":"key:sc1_acme","perm":"manage"},{"principal":"sub:github:701","perm":"use"}]}'); code_is "$c" 200 "同じ rev・同じ中身の打ち直しが 200 でない" "$T/accr"
jq -e '.changed == false' "$T/accr" >/dev/null || fail "同じ rev・同じ中身の打ち直しが changed: $(cat "$T/accr")"
c=$(APX '{"op":"app_access_replace","db":"sc1_acme","app":"rv","rev":10,"entries":[{"principal":"sub:github:701","perm":"manage"}]}'); code_is "$c" 409 "同じ rev・違う中身が通った" "$T/accr"; err_is "$T/accr" rev_conflict
c=$(APX '{"op":"app_access_replace","db":"sc1_acme","app":"rv","rev":7,"entries":[{"principal":"sub:github:701","perm":"manage"}]}'); code_is "$c" 409 "古い rev の置き替えが通った" "$T/accr"; err_is "$T/accr" stale_rev
jq -e '.current_rev == 10' "$T/accr" >/dev/null || fail "stale_rev の current_rev: $(cat "$T/accr")"
[ "$(S dleam_ledger "select string_agg(principal || ':' || perm || ':' || rev, ',' order by principal) from ledger.app_access where database = 'sc1_acme' and app = 'rv'")" = 'key:sc1_acme:manage:10,sub:github:701:use:10' ] || fail "断った置き替えで台帳が替わった: $(S dleam_ledger "select string_agg(principal || ':' || perm, ',') from ledger.app_access where app = 'rv'")"
c=$(reg_key sc1_acme "$OW1" sc1_acme "$(screens_json --arg a "$(html l "$LIST")" '{app: "rv", html: $a}')"); code_is "$c" 200 "manage を写した持ち主の鍵で置けない" "$T/reg"; FP_RV=$(fp_of "$T/reg" l)
c=$(wreq "$(runbody sc1_acme rv "$FP_RV" '[]' "$(va github:701 acme-rv)")"); code_is "$c" 200 "use の 701 が rv を流せない"
# 外しの写し(rev 20、701 無し)の後に、遅れて届いた古い写し(rev 15、701 あり)が来ても 701 は戻らない
c=$(APX '{"op":"app_access_replace","db":"sc1_acme","app":"rv","rev":20,"entries":[{"principal":"key:sc1_acme","perm":"manage"}]}'); code_is "$c" 200 "外しの写しが通らない" "$T/accr"
c=$(wreq "$(runbody sc1_acme rv "$FP_RV" '[]' "$(va github:701 acme-rv)")"); code_is "$c" 403 "外した 701 の次の要求が通った"
c=$(APX '{"op":"app_access_replace","db":"sc1_acme","app":"rv","rev":15,"entries":[{"principal":"key:sc1_acme","perm":"manage"},{"principal":"sub:github:701","perm":"manage"}]}'); code_is "$c" 409 "遅れて届いた古い写しが通った" "$T/accr"; err_is "$T/accr" stale_rev
c=$(wreq "$(runbody sc1_acme rv "$FP_RV" '[]' "$(va github:701 acme-rv)")"); code_is "$c" 403 "遅れて届いた古い写しで外した 701 が戻った"
[ "$(S dleam_ledger "select count(*) from ledger.audit where database = 'sc1_acme' and app = 'rv' and action = 'app_access_replace' and actor = 'company'")" = 2 ] || fail "置き替えの audit が 2 行でない(rev 10・20。打ち直しと断りは書かない)"
# 空の集合(rev 30):designated の App は誰も見られず置けない(持ち主の鍵も)。App を消して作り直しても、前の App の古い rev は通らない
c=$(APX '{"op":"app_access_replace","db":"sc1_acme","app":"rv","rev":30,"entries":[]}'); code_is "$c" 200 "空の集合へ置き替えられない" "$T/accr"
c=$(reg_key sc1_acme "$OW1" sc1_acme "$(screens_json --arg a "$(html l "$LIST")<!-- 2 -->" '{app: "rv", html: $a}')"); code_is "$c" 403 "空の集合の App に持ち主の鍵で置けた" "$T/reg"
c=$(APB '{"op":"app_drop","db":"sc1_acme","app":"rv"}'); code_is "$c" 200 "rv を消せない" "$T/aput"
c=$(app_put sc1_acme rv key:sc1_acme); code_is "$c" 200 "rv を作り直せない" "$T/aput"
c=$(APX '{"op":"app_access_replace","db":"sc1_acme","app":"rv","rev":25,"entries":[{"principal":"sub:github:701","perm":"manage"}]}'); code_is "$c" 409 "消して作り直した App に、前の App の古い rev の写しが通った" "$T/accr"; err_is "$T/accr" stale_rev
c=$(APX '{"op":"app_access_replace","db":"sc1_acme","app":"rv","rev":31,"entries":[{"principal":"key:sc1_acme","perm":"manage"}]}'); code_is "$c" 200 "作り直した App に新しい rev で写せない" "$T/accr"
ok "app_access_replace:当社の署名(screen-admin)と request_id が要る(署名無し・Worker の鍵・別の用途・request_id 無し・再送は断る)。形の外れは 400、無い App は 404。新しい rev は丸ごと置き替え、同じ rev は同じ中身なら changed false・違えば 409 rev_conflict、古い rev は 409 stale_rev(遅れて届いた古い写しで外した人が戻らない。App を消して作り直しても)"

# ================= H. password の券 =================
PWH() { printf 'pbkdf2-sha256$%s$%s$%s' "${1:-100000}" "AAAAAAAAAAAAAAAAAAAAAA" "BBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBB"; }
pwreq() { # pwreq <db> <ticket> <hash> [kid] [purpose]。App は env PWAPP(既定 vault。H1a:Worker は自分の host の App を名指す)
  local body; body=$(jq -cn --arg db "$1" --arg app "${PWAPP:-vault}" --arg t "$2" --arg h "$3" --argjson e "$(($(now) + 60))" --arg r "$(openssl rand -hex 8)" '{db: $db, app: $app, ticket: $t, password_hash: $h, exp: $e, request_id: ("pw-" + $r)}')
  printf '%s' "$body" > "$T/pbody"
  curl -s -o "$T/pwout" -w '%{http_code}' -XPOST "http://127.0.0.1:$front_a/screen/password" -H "dleam-sig: ${4:-w1}.$(sign "${5:-screen-password}" "$T/pbody" worker)" --data-binary @"$T/pbody"
}
c=$(ACC "$STRANGER" '{"op":"set_level","db":"sc1_acme","app":"vault","level":"password"}'); code_is "$c" 200 "password に下げられない(新しい所有者)" "$T/acc"
TICKET=$(jq -r .ticket "$T/acc"); [ "${#TICKET}" = 43 ] || fail "券が 43 字でない: $TICKET"
jq -e '.ticket_expires_in == 600 and (.ticket_path | startswith("/_dleam/set-password?ticket="))' "$T/acc" >/dev/null || fail "券の応答の形: $(jq 'del(.ticket, .ticket_path)' "$T/acc")"
[ "$(S dleam_ledger "select level || '|' || coalesce(password_hash, 'NULL') from ledger.apps where database = 'sc1_acme' and app = 'vault'")" = 'password|NULL' ] || fail "券を出した直後は password・hash なし(誰も通さない)のはず"
TH=$(printf '%s' "$TICKET" | sha256sum | cut -d' ' -f1)
[ "$(S dleam_ledger "select count(*) from ledger.password_tickets where hash = '$TH' and used_at is null")" = 1 ] || fail "券の像(SHA-256)が台帳に無い"
[ "$(S dleam_ledger "select count(*) from ledger.password_tickets where hash = '$TICKET'")" = 0 ] || fail "券の値そのものが台帳に入った"
# 券と別の database・弱い hash・読めない hash・署名の誤り・用途の違い
c=$(PWAPP=vault2 pwreq sc2_acme "$TICKET" "$(PWH)"); code_is "$c" 403 "別の database から券を使えた" "$T/pwout"; err_is "$T/pwout" ticket_invalid
# H1a:券はその App の物。同じ database の別の App(notes)の host から使えない・台帳に無い App は 404
c=$(PWAPP=notes pwreq sc1_acme "$TICKET" "$(PWH)"); code_is "$c" 403 "別の App(notes)から vault の券を使えた" "$T/pwout"; err_is "$T/pwout" ticket_invalid
c=$(PWAPP=nosuchapp pwreq sc1_acme "$TICKET" "$(PWH)"); code_is "$c" 404 "台帳に無い App で券の口が 404 でない" "$T/pwout"; err_is "$T/pwout" no_such_app
c=$(PWAPP=no-such pwreq sc1_acme "$TICKET" "$(PWH)"); code_is "$c" 400 "label の形でない App の名を券の口が受けた" "$T/pwout"
c=$(pwreq sc1_acme "$TICKET" "$(PWH 1000)"); code_is "$c" 400 "弱い hash(回数 1000)が通った" "$T/pwout"
c=$(pwreq sc1_acme "$TICKET" "plaintext-secret"); code_is "$c" 400 "hash でない値が通った" "$T/pwout"
c=$(pwreq sc1_acme "$TICKET" "$(PWH)" w1 screen-run); code_is "$c" 401 "screen-run の署名で券が使えた" "$T/pwout"
c=$(pwreq sc1_acme "$TICKET" "$(PWH)" nokid); code_is "$c" 401 "知らない kid が通った" "$T/pwout"
c=$(pwreq sc1_acme "$(printf 'A%.0s' $(seq 1 43))" "$(PWH)"); code_is "$c" 403 "知らない券が通った" "$T/pwout"
[ "$(S dleam_ledger "select used_at is null from ledger.password_tickets where hash = '$TH'")" = t ] || fail "断った要求が券を使い切った"
# 1 回だけ
c=$(pwreq sc1_acme "$TICKET" "$(PWH)"); code_is "$c" 200 "券で合言葉の hash が置けない" "$T/pwout"
[ "$(S dleam_ledger "select password_hash from ledger.apps where database = 'sc1_acme' and app = 'vault'")" = "$(PWH)" ] || fail "hash が台帳に入っていない"
c=$(pwreq sc1_acme "$TICKET" "$(PWH 100000 | sed 's/BBBB/CCCC/')"); code_is "$c" 403 "使い済みの券がもう一度通った" "$T/pwout"; err_is "$T/pwout" ticket_invalid
[ "$(S dleam_ledger "select password_hash from ledger.apps where database = 'sc1_acme' and app = 'vault'")" = "$(PWH)" ] || fail "使い済みの券で hash が替わった"
# 期限切れ・同じ画面の新しい券が前の券を殺す・見せ方が替われば使えない
c=$(ACC "$STRANGER" '{"op":"set_level","db":"sc1_acme","app":"vault","level":"password"}'); code_is "$c" 200 "券を出し直せない" "$T/acc"; T1=$(jq -r .ticket "$T/acc")
S dleam_ledger "update ledger.password_tickets set expires_at = now() - interval '1 second' where hash = '$(printf '%s' "$T1" | sha256sum | cut -d' ' -f1)'" >/dev/null
c=$(pwreq sc1_acme "$T1" "$(PWH)"); code_is "$c" 403 "期限切れの券が通った" "$T/pwout"
c=$(ACC "$STRANGER" '{"op":"set_level","db":"sc1_acme","app":"vault","level":"password"}'); code_is "$c" 200 "券を出し直せない" "$T/acc"; T2=$(jq -r .ticket "$T/acc")
c=$(ACC "$STRANGER" '{"op":"set_level","db":"sc1_acme","app":"vault","level":"password"}'); code_is "$c" 200 "券を出し直せない" "$T/acc"; T3=$(jq -r .ticket "$T/acc")
c=$(pwreq sc1_acme "$T2" "$(PWH)"); code_is "$c" 403 "新しい券を出したのに前の券が通った" "$T/pwout"
c=$(ACC "$STRANGER" '{"op":"set_level","db":"sc1_acme","app":"vault","level":"designated"}'); code_is "$c" 200 "private に戻せない" "$T/acc"
c=$(pwreq sc1_acme "$T3" "$(PWH)"); code_is "$c" 403 "private に戻した後に券が通った" "$T/pwout"
[ "$(S dleam_ledger "select level || '|' || coalesce(password_hash, 'NULL') from ledger.apps where database = 'sc1_acme' and app = 'vault'")" = 'designated|NULL' ] || fail "designated に戻したら hash は消える"
# 合言葉・券が log と audit に無い
for v in "$TICKET" "$T1" "$T2" "$T3"; do
  grep -qF "$v" "$ci/front-a.log" "$ci/front-b.log" 2>/dev/null && fail "券が前段の log に出た"
  [ "$(S dleam_ledger "select count(*) from ledger.audit where detail::text like '%$v%' or action like '%$v%' or actor like '%$v%'")" = 0 ] || fail "券が audit に入った"
done
[ "$(S dleam_ledger "select count(*) from ledger.audit where action = 'password_set' and app = 'vault'")" = 1 ] || fail "password_set の audit(1 行)"
ok "password の券:台帳には像だけ。別の database・別の App(H1a)・弱い hash・署名の誤り・用途違いは断り(券は使い切られない)、1 回だけ通る。期限切れ・新しい券が出た後の前の券・private に戻した後は 403。券と合言葉は log と audit に出ない"

# ================= D. 回し =================
OLD_R1=$(pwof "$keys/r1.env")
# 前段の log は {形, 引数} を展開する(便 K2b、dleam_logfmt)。展開された行で数える
forgot_count() { grep -c 'dleam screen: forgot sc1_acme/sc1_acme__r1 (told by a peer front)' "$ci/front-b.log" || true; }
FORGOT0=$(forgot_count)
# r1 の画面を温める(プールの印を作る)
c=$(wreq "$(runbody sc1_acme notes "$FP_NL" '[]' "$VA")"); code_is "$c" 200 "回す前"
# 古い鍵で入った session(HTTP の pool・/v2・TCP は全部 PG の backend)を立てておく:rotate の後に残らない(roles P1-1)
( PGPASSWORD=$OLD_R1 psql -X -q -h "$sock" -p "$port_a" -U sc1_acme__r1 -d sc1_acme -c "select pg_sleep(30)" >/dev/null 2>"$T/old-session.err"; echo $? > "$T/old-session.rc" ) &
old_sess=$!
for _ in $(seq 1 20); do [ "$(S postgres "select count(*) from pg_stat_activity where usename = 'sc1_acme__r1' and query like '%pg_sleep(30)%'")" = 1 ] && break; sleep 0.1; done
[ "$(S postgres "select count(*) from pg_stat_activity where usename = 'sc1_acme__r1' and query like '%pg_sleep(30)%'")" = 1 ] || fail "古い鍵の session が立たない(試しの前提)"
rm -f "$keys/r1.env"
rsh rotate sc1_acme r1 --key-file "$keys/r1.env" >/dev/null 2>"$T/rotate.err" || { cat "$T/rotate.err" >&2; fail "rotate が落ちた"; }
for _ in $(seq 1 30); do kill -0 "$old_sess" 2>/dev/null || break; sleep 0.1; done
kill -0 "$old_sess" 2>/dev/null && { kill "$old_sess" 2>/dev/null; fail "rotate の後も、古い鍵で入った session が残っている(backend を切っていない)"; }
wait "$old_sess" 2>/dev/null || true
[ "$(cat "$T/old-session.rc")" != 0 ] || fail "古い session が切られずに終わった"
[ "$(S postgres "select count(*) from pg_stat_activity where usename = 'sc1_acme__r1' and query like '%pg_sleep(30)%'")" = 0 ] || fail "古い session の backend が残っている"
ok "回しで今の session を切る(roles P1-1):rotate の後、古い鍵で入っていた session(pg_sleep 中)は切られ、backend が残らない"
NEW_R1=$(pwof "$keys/r1.env")
[ "$OLD_R1" != "$NEW_R1" ] || fail "鍵が替わっていない"
t0=$(date +%s%N)
c=$(wreq "$(runbody sc1_acme notes "$FP_NL" '[]' "$VA")"); code_is "$c" 200 "回した直後に画面が止まった(預かった鍵が置き替わっていない)"
t1=$(date +%s%N)
ok "回しても止まらない:tenant-role.sh rotate が預かった鍵を同じ操作で置き替え、回した直後の画面が通る($(( (t1 - t0) / 1000000 )) ms)"
# 古い鍵は通らない:前段の印は捨てられている(古い鍵で /sql に入れない)
c=$(curl -s -o "$T/sqlout" -w '%{http_code}' -XPOST "http://127.0.0.1:$front_a/sql" -H "Neon-Connection-String: postgres://sc1_acme__r1:$OLD_R1@x/sc1_acme" -H 'Neon-Raw-Text-Output: true' --data-binary '{"query":"select 1"}')
[ "$c" = 400 ] || fail "回す前の鍵が /sql で通った($c)"
c=$(curl -s -o "$T/sqlout" -w '%{http_code}' -XPOST "http://127.0.0.1:$front_a/sql" -H "Neon-Connection-String: postgres://sc1_acme__r1:$NEW_R1@x/sc1_acme" -H 'Neon-Raw-Text-Output: true' --data-binary '{"query":"select 1"}')
[ "$c" = 200 ] || fail "新しい鍵が /sql で通らない($c)"
ok "回す前の鍵は通らず、新しい鍵が通る"
# 回した知らせは 2 台の前段に届く(roles の P1-2)。b の log に forget が出る。届くまで見続ける(便 K2br2:sleep の後に 1 回見る形を外す。
# 見る回の上限 3000 × 0.1 s は止まった時の守りで、台の速さの線ではない)
for _ in $(seq 1 3000); do [ "$(forgot_count)" -gt "$FORGOT0" ] && break; sleep 0.1; done
[ "$(forgot_count)" -gt "$FORGOT0" ] || fail "もう 1 台の前段(b)に回した知らせが届いていない: $(tail -n 3 "$ci/front-b.log" | cut -c1-200)"
ok "回した知らせが、台本を流した台の前段 a から他の台の前段 b へ届く(P1-2。b の log に forgot sc1_acme/sc1_acme__r1 (told by a peer front))"
# 外からの forget は token が要る(peer でない 127.0.0.1 の要求は token なしで通らない)
c=$(curl -s -o "$T/out" -w '%{http_code}' -XPOST "http://127.0.0.1:$front_b/screen/admin" --data-binary '{"op":"forget","db":"sc1_acme","role":"r1"}'); code_is "$c" 401 "外から token なしの forget が通った"
c=$(curl -s -o "$T/out" -w '%{http_code}' -XPOST "http://127.0.0.1:$front_b/screen/admin" -H 'dleam-admin-token: wrong' --data-binary '{"op":"key_delete","db":"sc1_acme","role":"r1"}'); code_is "$c" 401 "間違った token が通った"
c=$(curl -s -o "$T/out" -w '%{http_code}' -XPOST "http://127.0.0.1:$front_a/screen/admin" -H 'dleam-forwarded: 1' --data-binary '{"op":"forget","db":"sc1_acme","role":"r1"}'); code_is "$c" 401 "外の client が dleam-forwarded を付けて forget できた"
ok "台の運用の口:token なし・間違った token・外の client の dleam-forwarded は 401"
# 持ち主の鍵の回し:screen-key.sh put(tenant-provision.sh --rotate-password が呼ぶ)
NEWOWNER=$(openssl rand -hex 24)
S postgres "alter role sc1_acme password '$NEWOWNER'" >/dev/null
printf '%s\n' "$NEWOWNER" | "$here/../../../infra/screen-key.sh" put sc1_acme sc1_acme 2>/dev/null
c=$(reg_key sc1_acme "$NEWOWNER" sc1_acme "$REQ"); code_is "$c" 200 "回した持ち主の鍵で置けない" "$T/reg"
c=$(wreq "$(runbody sc1_acme entry "$(jq -r '.statements[0].fingerprint' "$T/reg")" '["o", 1]' "$VA")"); code_is "$c" 200 "持ち主の role の画面が回した後に流れない"
ok "持ち主の鍵の回し:screen-key.sh put で置き替えた後、持ち主の role の画面が流れる"
# 持ち主の鍵の回し(tenant-provision.sh --rotate-password)も、古い鍵の session を切り、前段に預けた鍵を置き替える
( PGPASSWORD=$NEWOWNER psql -X -q -h "$sock" -p "$port_a" -U sc1_acme -d sc1_acme -c "select pg_sleep(30)" >/dev/null 2>/dev/null; echo $? > "$T/old-owner.rc" ) &
old_sess=$!
for _ in $(seq 1 20); do [ "$(S postgres "select count(*) from pg_stat_activity where usename = 'sc1_acme' and query like '%pg_sleep(30)%'")" = 1 ] && break; sleep 0.1; done
"$here/provision-local.sh" "$sock" "$port_a" "$pg_bin" "$state" sc1_acme --rotate-password >"$T/provrot.out" 2>&1 || { tail -n 8 "$T/provrot.out" >&2; fail "tenant-provision.sh --rotate-password が落ちた"; }
for _ in $(seq 1 30); do kill -0 "$old_sess" 2>/dev/null || break; sleep 0.1; done
kill -0 "$old_sess" 2>/dev/null && { kill "$old_sess" 2>/dev/null; fail "持ち主の鍵を回した後も、古い鍵の session が残っている"; }
wait "$old_sess" 2>/dev/null || true
[ "$(S postgres "select count(*) from pg_stat_activity where usename = 'sc1_acme' and query like '%pg_sleep(30)%'")" = 0 ] || fail "持ち主の古い session の backend が残っている"
NEWOWNER=$(pwof "$state/tenants/sc1_acme.env"); OW1=$NEWOWNER
c=$(reg_key sc1_acme "$NEWOWNER" sc1_acme "$REQ"); code_is "$c" 200 "持ち主の鍵を回した後(前段に預けた鍵の置き替えの後)に置けない" "$T/reg"
ok "持ち主の鍵の回し:tenant-provision.sh --rotate-password が古い鍵の session を切り、前段の預かった鍵も置き替える(新しい鍵で置ける)"
# 暗号の鍵の回し(rekey)。2 台の前段は別の path の file を読む(本番の 2 台と同じ。中身は deploy が同じ物を置く)。rekey は 1 回で、
# 前段(この台)の読み直しと、もう 1 台の前段の読み直し(reload_keys)と、行の暗号し直しを済ませる
add_key() { # add_key <kid> <file>...:先頭にその kid の鍵を足す(deploy が 2 台に同じ物を置く形)
  local line f kid=$1; shift; line="$kid $(openssl rand -base64 32)"
  for f in "$@"; do printf '%s\n' "$line" | cat - "$f" > "$f.new"; chmod 600 "$f.new"; mv "$f.new" "$f"; done
}
b_reloads() { grep -c 'reloaded the key file' "$ci/front-b.log" || true; }
add_key k2 "$sd/ledger.key" "$sd/ledger-b.key"
cmp -s "$sd/ledger.key" "$sd/ledger-b.key" || fail "試しの前提:2 台の鍵の file が同じでない"
RELOAD0=$(b_reloads)
"$here/../../../infra/screen-key.sh" rekey 2>"$T/rekey.err" || { cat "$T/rekey.err" >&2; fail "rekey が落ちた"; }
grep -q '"peers":1,"peers_failed":\[\]' "$T/rekey.err" || fail "rekey の応答に、もう 1 台の前段の読み直し(peers 1・peers_failed 空)が無い: $(cat "$T/rekey.err")"
[ "$(S dleam_ledger "select count(*) from ledger.keys where kid <> 'k2'")" = 0 ] || fail "rekey の後も古い kid の行がある"
sleep 0.3
[ "$(b_reloads)" -gt "$RELOAD0" ] || fail "rekey がもう 1 台の前段(b)に鍵の file を読み直させていない: $(tail -n 3 "$ci/front-b.log" | cut -c1-200)"
sed -i '/^k1 /d' "$sd/ledger.key" "$sd/ledger-b.key"
RELOAD1=$(b_reloads)
"$here/../../../infra/screen-key.sh" rekey 2>"$T/rekey2.err" || { cat "$T/rekey2.err" >&2; fail "古い鍵を消した後の rekey が落ちた"; }
sleep 0.3
[ "$(b_reloads)" -gt "$RELOAD1" ] || fail "古い鍵を消した後の rekey が、もう 1 台の前段(b)に読み直させていない"
c=$(wreq "$(runbody sc1_acme notes "$FP_NL" '[]' "$VA")"); code_is "$c" 200 "古い暗号の鍵を消した後に画面が止まった"
ok "暗号の鍵の回し(P1-1):k2 を 2 台の file に足して rekey 1 回で、この台の前段・もう 1 台の前段(b)が file を読み直し(b の log)、全部の行が k2。k1 を消した rekey でも b が読み直し、画面が流れる"
# もう 1 台の前段が落ちている間の rekey は、読み直させられなかった台を出して exit 1(古い鍵を消す前に気付く)
"$cluster" front b stop >/dev/null 2>&1
add_key k3 "$sd/ledger.key" "$sd/ledger-b.key"
if "$here/../../../infra/screen-key.sh" rekey 2>"$T/rekey3.err"; then fail "もう 1 台の前段が落ちている間の rekey が exit 0 だった(読み直させられなかった台を見せない)"; fi
grep -q '"peers_failed":\["b"\]' "$T/rekey3.err" || fail "rekey の応答が、読み直させられなかった台(b)を出していない: $(cat "$T/rekey3.err")"
"$cluster" front b start >/dev/null 2>&1 || fail "前段 b が起きない"
ok "暗号の鍵の回し:もう 1 台の前段が落ちている間の rekey は、読み直させられなかった台(peers_failed [\"b\"])を出して exit 1"
# もう 1 台の file が違う(deploy が片方にしか置いていない・別の file が置かれた):読み直しには応えても、持つ鍵の kid の並びが違えば peers_failed に出す
cp "$sd/ledger-b.key" "$T/b.key.bak"; sed -i '/^k3 /d' "$sd/ledger-b.key"
if "$here/../../../infra/screen-key.sh" rekey 2>"$T/rekey4.err"; then fail "もう 1 台の前段の鍵の file が違うのに rekey が exit 0 だった(deploy が片方にしか置いていない形を見逃す)"; fi
grep -q '"peers_failed":\["b"\]' "$T/rekey4.err" || fail "鍵の file が違う台(b)を peers_failed に出していない: $(cat "$T/rekey4.err")"
grep -q "holds other keys" "$ci/front-a.log" || fail "前段 a の log に、もう 1 台が別の鍵を持つ旨が無い"
cp "$T/b.key.bak" "$sd/ledger-b.key"
"$here/../../../infra/screen-key.sh" rekey 2>"$T/rekey5.err" || { cat "$T/rekey5.err" >&2; fail "file を揃えた後の rekey が落ちた"; }
ok "暗号の鍵の回し:もう 1 台の鍵の file が違う(kid の並びが違う)なら peers_failed に出して exit 1。file を揃えれば通る"
# 暗号の鍵の配り(P1-1):母艦の正本を作り、2 台へ同じ物を置く。kid は鍵から導く。回しの 3 段(足す・古い行を消す)
mother=$T/mother.key; hostA=$T/hostA; hostB=$T/hostB
SK() { DLEAM_FRONT_MOTHER_KEY=$mother DLEAM_FRONT_KEYS_OWNER= DLEAM_INFRA_LOCAL=1 DLEAM_LOCAL_PG_BIN=$pg_bin DLEAM_LOCAL_HOME=$state DLEAM_LOCAL_SOCK=$sock DLEAM_LOCAL_PORT=$port_a "$here/../../../infra/screen-keys.sh" "$@"; }
SK mother-init >/dev/null 2>&1 || fail "mother-init が落ちた"
[ "$(stat -c %a "$mother")" = 600 ] || fail "母艦の正本が 600 でない"
[ "$(wc -l < "$mother")" = 1 ] || fail "母艦の正本の行の数"
want_kid=k$(awk '{print $2}' "$mother" | base64 -d | sha256sum | cut -c1-12)
[ "$(cut -d' ' -f1 "$mother")" = "$want_kid" ] || fail "kid が鍵の sha256 から導かれていない(期待 $want_kid、実際 $(cut -d' ' -f1 "$mother"))"
before=$(cat "$mother"); SK mother-init >/dev/null 2>&1; [ "$(cat "$mother")" = "$before" ] || fail "mother-init が 2 度目に正本を作り替えた"
for h in "$hostA" "$hostB"; do DLEAM_FRONT_KEYS_DIR=$h SK install "$mother" >/dev/null 2>&1 || fail "install が落ちた($h)"; done
cmp -s "$hostA/ledger.key" "$hostB/ledger.key" && cmp -s "$hostA/ledger.key" "$mother" || fail "2 台に置いた ledger.key が同じ物でない(正本と)"
[ "$(stat -c %a "$hostA/ledger.key")" = 600 ] || fail "台の ledger.key が 600 でない"
SK mother-rotate >/dev/null 2>&1; [ "$(wc -l < "$mother")" = 2 ] || fail "mother-rotate の後の行の数"
[ "$(sed -n 2p "$mother" | cut -d' ' -f1)" = "$want_kid" ] || fail "mother-rotate が古い行を残していない"
for h in "$hostA" "$hostB"; do DLEAM_FRONT_KEYS_DIR=$h SK install "$mother" >/dev/null 2>&1; done
cmp -s "$hostA/ledger.key" "$hostB/ledger.key" && [ "$(wc -l < "$hostA/ledger.key")" = 2 ] || fail "回した後の 2 台の file が同じ 2 行でない"
SK mother-drop-old >/dev/null 2>&1; [ "$(wc -l < "$mother")" = 1 ] && [ "$(cut -d' ' -f1 "$mother")" != "$want_kid" ] || fail "mother-drop-old が先頭の鍵だけにしていない"
printf 'bad line\n' > "$T/bad.key"; if DLEAM_FRONT_KEYS_DIR=$hostA SK install "$T/bad.key" >/dev/null 2>&1; then fail "形の違う file を install した"; fi
printf 'bad/kid %s\n' "$(openssl rand -base64 32)" > "$T/badkid.key"; if DLEAM_FRONT_KEYS_DIR=$hostA SK install "$T/badkid.key" >/dev/null 2>&1; then fail "kid の形が違う file を install した"; fi
printf 'k9 AAAA\n' > "$T/short.key"; if DLEAM_FRONT_KEYS_DIR=$hostA SK install "$T/short.key" >/dev/null 2>&1; then fail "32 byte でない鍵の file を install した"; fi
cmp -s "$hostA/ledger.key" "$hostB/ledger.key" || fail "形の違う file の install が置き場を壊した"
ok "暗号の鍵の配り(P1-1):母艦の正本(kid は鍵の sha256 から導く)を 2 台へ install すると同じ物(600)。回し(mother-rotate)で先頭に足し、mother-drop-old で先頭だけ。形の違う file は置かない"

# ================= E. 接続(P1-3) =================
S postgres "alter database sc1_acme connection limit 2" >/dev/null
c=$(wreq "$(runbody sc1_acme notes "$FP_NL" '[]' "$VA")"); code_is "$c" 200 "接続上限 2 の database で画面が流れない"
# 3 つの role(r1・r2・rro)の画面を置く
mkscr() { # mkscr <name> <role label> <pw file> <sql>:置いて fingerprint を stdout
  reg_key sc1_acme "$(pwof "$3")" "sc1_acme__$2" "$(screens_json --arg a "$(html q "$4")" --arg n "$1" '{app: $n, html: $a}')" >/dev/null
  jq -r '.statements[0].fingerprint' "$T/reg"
}
FPE1=$(mkscr e1 r1 "$keys/r1.env" 'select count(*) from orders'); FPE2=$(mkscr e2 r2 "$keys/r2.env" 'select count(*) from secret'); FPE3=$(mkscr e3 rro "$keys/rro.env" 'select count(*) from orders')
lvl sc1_acme public e1; lvl sc1_acme public e2; lvl sc1_acme public e3
flush sc1_acme; flush sc2_acme
bad=0
for i in $(seq 1 30); do
  case $((i % 3)) in 0) s=e1; f=$FPE1;; 1) s=e2; f=$FPE2;; 2) s=e3; f=$FPE3;; esac
  c=$(wreq "$(runbody sc1_acme $s "$f" '[]' "$VA")")
  [ "$c" = 200 ] || { bad=$((bad + 1)); echo "  e: $s → $c $(head -c 200 "$T/out")" >&2; }
done
[ "$bad" = 0 ] || fail "database の接続上限 2 で、3 つの role の画面を交互に流して $bad 件が通らなかった(53300 の窓)"
# 同時:3 つの role の画面を同時に流す(遊んでいる 2 本を閉じて 2 本開く切り替えが重なる)。枠の待ちの内に空くので全部 200
burst_bad=0
for rep in $(seq 1 25); do
  pids=()
  for k in 1 2 3; do
    case $(( (rep + k) % 3 )) in 0) s=e1; f=$FPE1;; 1) s=e2; f=$FPE2;; 2) s=e3; f=$FPE3;; esac
    ( printf '%s' "$(runbody sc1_acme $s "$f" '[]' "$VA")" > "$T/bb-$k"
      curl -s -o "$T/bo-$k" -w '%{http_code}' -XPOST "http://127.0.0.1:$front_a/screen" -H "dleam-sig: w1.$(sign screen-run "$T/bb-$k" worker)" --data-binary @"$T/bb-$k" > "$T/bc-$k" ) &
    pids+=($!)
  done
  wait "${pids[@]}"
  for k in 1 2 3; do [ "$(cat "$T/bc-$k")" = 200 ] || { burst_bad=$((burst_bad + 1)); echo "  burst: $(cat "$T/bc-$k") $(head -c 160 "$T/bo-$k")" >&2; }; done
done
[ "$burst_bad" = 0 ] || fail "database の接続上限 2 で、3 つの role の画面を同時に流して $burst_bad 件が通らなかった(53300 の窓)"
ok "接続:database の接続上限 2 の台で、3 つの role の画面を 30 回交互に・25 回 3 本同時に流しても全部 200(role の切り替えの窓で 53300 にならない)"
# 53300 の打ち直し:database の接続が埋まっていて新しい接続が 53300 で断られても、埋めている接続が抜ける数百 ms の間は借り直して通す。
# 前段の遊んでいる接続(r1)+ 持ち主の別の session 1 本で上限 2 を埋め、r2 の画面を流す(新しい接続は 53300 → 0.5 秒で空く)
for l in r1 r2 rro; do curl -s -o /dev/null -XPOST "$admin_url" -H "dleam-admin-token: $(tr -d '\n' < "$sd/admin.token")" --data-binary "{\"op\":\"forget\",\"db\":\"sc1_acme\",\"role\":\"$l\"}"; done   # 遊んでいる接続を閉じる
sleep 0.3
c=$(wreq "$(runbody sc1_acme e1 "$FPE1" '[]' "$VA")"); code_is "$c" 200 "r1 の画面(接続を温める)"
( PGPASSWORD=$NEWOWNER psql -X -q -h "$sock" -p "$port_a" -U sc1_acme -d sc1_acme -c "select pg_sleep(0.5)" >/dev/null 2>&1 ) &
holder=$!
sleep 0.2
t0=$(date +%s%N)
c=$(wreq "$(runbody sc1_acme e2 "$FPE2" '[]' "$VA")"); t1=$(date +%s%N); wait "$holder" || true
code_is "$c" 200 "接続が埋まっている間の新しい接続が借り直されなかった(53300 のまま)"
[ $(( (t1 - t0) / 1000000 )) -ge 100 ] || fail "待たずに通った($(( (t1 - t0) / 1000000 )) ms)。埋めた接続が効いていない試し"
ok "接続:上限 2 が埋まっている間の新しい接続は 53300 で断られても借り直して通る($(( (t1 - t0) / 1000000 )) ms)"
S postgres "alter database sc1_acme connection limit 8" >/dev/null

# ================= F. 移しの窓・database を消す時 =================
# 移しの窓の中(台帳の印 ledger.moves・DDL の止め schema dleam_move・柵 = 持ち主の role が NOLOGIN)では、前段は台帳の書きを 503 moving で断り、
# tenant-role.sh・tenant-provision.sh・screen-key.sh は断る(roles P1-5)。読む(/screen)は通り、他のテナントは影響を受けない
refused() { # refused <何を> <コマンド…>:落ちて、出力に「移しの窓」が出る
  local what=$1; shift
  if "$@" >"$T/ref.out" 2>&1; then fail "移しの窓の中で $what が通った"; fi
  grep -q '移しの窓' "$T/ref.out" || fail "$what の断りの文に移しの窓が出ない: $(tail -n 3 "$T/ref.out" | cut -c1-200)"
}
guards_refused() { # guards_refused <窓の形の名>
  refused "tenant-role.sh rotate($1)" rsh rotate sc1_acme r2 --key-file "$keys/r2.win"
  refused "tenant-role.sh create($1)" rsh create sc1_acme winrole --type readonly --key-file "$keys/win.env"
  refused "tenant-role.sh update($1)" rsh update sc1_acme r2 --type tables --tables secret:read
  refused "tenant-role.sh delete($1)" rsh delete sc1_acme rro
  refused "tenant-role.sh delete-all($1)" rsh delete-all sc1_acme
  refused "tenant-provision.sh の打ち直し($1)" "$here/provision-local.sh" "$sock" "$port_a" "$pg_bin" "$state" sc1_acme
  refused "screen-key.sh put($1)" bash -c "printf 'x1234567890abcdef\n' | '$here/../../../infra/screen-key.sh' put sc1_acme sc1_acme__r2"
  refused "screen-key.sh delete($1)" "$here/../../../infra/screen-key.sh" delete sc1_acme sc1_acme__r2
  [ ! -e "$keys/r2.win" ] && [ ! -e "$keys/win.env" ] || fail "断ったのに鍵の file ができた($1)"
}
S dleam_ledger "insert into ledger.moves (database, move_id) values ('sc1_acme', 'ci-move')" >/dev/null; flush sc1_acme
R2_BEFORE=$(S dleam_ledger "select kid || ciphertext::text from ledger.keys where database = 'sc1_acme' and role = 'sc1_acme__r2'")
c=$(reg_key sc1_acme "$OW1" sc1_acme "$REQ"); code_is "$c" 503 "移しの窓の中で /screen/register が通った" "$T/reg"; err_is "$T/reg" moving
c=$(adm "$(jq -cn --argjson exp "$(($(now) + 60))" '{op: "withdraw", db: "sc1_acme", app: "list", exp: $exp}')"); code_is "$c" 503 "移しの窓の中で外しが通った"; err_is "$T/out" moving
c=$(bind_key sc1_acme sc1_acme "$OW1" "$(jq -cn --arg iss "$ISS" '{op: "bind", role: "r1", iss: $iss, sub: "github:777"}')"); code_is "$c" 503 "移しの窓の中で結びが通った" "$T/bind"; err_is "$T/bind" moving
c=$(curl -s -o "$T/out" -w '%{http_code}' -XPOST "$admin_url" -H "dleam-admin-token: $(tr -d '\n' < "$sd/admin.token")" --data-binary '{"op":"key_put","db":"sc1_acme","role":"r2","password":"abcdefghijklmnop"}'); code_is "$c" 503 "移しの窓の中で前段の key_put が通った"; err_is "$T/out" moving
c=$(curl -s -o "$T/out" -w '%{http_code}' -XPOST "$admin_url" -H "dleam-admin-token: $(tr -d '\n' < "$sd/admin.token")" --data-binary '{"op":"key_delete","db":"sc1_acme","role":"r2"}'); code_is "$c" 503 "移しの窓の中で前段の key_delete が通った"; err_is "$T/out" moving
[ "$(S dleam_ledger "select kid || ciphertext::text from ledger.keys where database = 'sc1_acme' and role = 'sc1_acme__r2'")" = "$R2_BEFORE" ] || fail "窓の中で断ったのに預かった鍵が替わった"
[ "$(S dleam_ledger "select count(*) from ledger.bindings where sub = 'github:777'")" = 0 ] || fail "窓の中で断ったのに結びが入った"
# private 便の書き(/screen/access の見せ方、/screen/admin の使える人の置き替え〈H1b〉、/screen/password の券)も窓の中は 503 moving
# (写した後に写す元へ書くと、写す先に届かずに版上げで消える ── 外した招き・下げた見せ方が写す先で元に戻る。柏木 front2 ゲート 2 r2 の P2)
WT=$(openssl rand -base64 32 | tr '+/' '-_' | tr -d '=\n'); WTH=$(printf '%s' "$WT" | sha256sum | cut -d' ' -f1)
S dleam_ledger "insert into ledger.password_tickets (hash, database, app, issued_by, expires_at) values ('$WTH', 'sc1_acme', 'vault', 'ci', now() + interval '10 minutes')" >/dev/null
priv_fp() { S dleam_ledger "select md5(string_agg(x, ',' order by x)) from (select to_jsonb(e)::text x from ledger.apps e where database = 'sc1_acme'
  union all select (to_jsonb(g) - 'granted_at')::text from ledger.app_access g where database = 'sc1_acme' union all select (to_jsonb(r) - 'replaced_at')::text from ledger.app_access_revs r where database = 'sc1_acme'
  union all select to_jsonb(p)::text from ledger.password_tickets p where database = 'sc1_acme'
  union all select (to_jsonb(s) - 'superseded_at' - 'withdrawn_at')::text from ledger.screens s where database = 'sc1_acme') t"; }
PRIV_BEFORE=$(priv_fp)
c=$(OWK sc1_acme "$OW1" sc1_acme '{"op":"set_level","app":"vault","level":"public"}'); code_is "$c" 503 "移しの窓の中で見せ方の替えが通った" "$T/acc"; err_is "$T/acc" moving
c=$(acc sc1_acme vault key:sc1_acme:manage sub:github:778:manage); code_is "$c" 503 "移しの窓の中で使える人の置き替えが通った" "$T/accr"; err_is "$T/accr" moving
c=$(pwreq sc1_acme "$WT" "$(PWH)"); code_is "$c" 503 "移しの窓の中で password の券が使えた" "$T/pwout"; err_is "$T/pwout" moving
[ "$(priv_fp)" = "$PRIV_BEFORE" ] || fail "窓の中で断ったのに見せ方・使える人・券のどれかが替わった"
c=$(wreq "$(runbody sc1_acme notes "$FP_NL" '[]' "$VA")"); code_is "$c" 200 "移しの窓の中で /screen(読み)が通らない"
c=$(reg_key sc2_acme "$OW2" sc2_acme "$(screens_json --arg a "$(html w "$ADD")" '{app: "duringmove", html: $a}')"); code_is "$c" 200 "他のテナント(sc2_acme)の登録が、sc1_acme の移しの窓に巻き込まれた" "$T/reg"
S dleam_ledger "delete from ledger.moves where database = 'sc1_acme'" >/dev/null; flush sc1_acme
S sc1_acme "create schema dleam_move" >/dev/null
guards_refused "DDL の止め(schema dleam_move)"
S sc1_acme "drop schema dleam_move" >/dev/null
S postgres "alter role sc1_acme nologin" >/dev/null
guards_refused "柵(持ち主の role が NOLOGIN)"
S postgres "alter role sc1_acme login" >/dev/null
c=$(reg_key sc1_acme "$OW1" sc1_acme "$REQ"); code_is "$c" 200 "窓の印を外したのに登録が通らない" "$T/reg"
rsh rotate sc1_acme rro --key-file "$keys/rro.env2" >/dev/null 2>"$T/win-rotate.err" || { cat "$T/win-rotate.err" >&2; fail "窓の外で rotate が通らない"; }
rm -f "$keys/rro.env2"
ok "移しの窓(roles P1-5):台帳の印・DDL の止め・柵のどれでも、前段の登録・外し・結び・key_put・key_delete と、private 便の書き(見せ方・使える人の置き替え・password の券)は 503 moving、tenant-role.sh(create・update・rotate・delete・delete-all)・tenant-provision.sh の打ち直し・screen-key.sh(put・delete)は断る(鍵も台帳も替わらない)。読み(/screen)と他のテナントは通る。窓が閉じれば通る"

# database を消す時(front P1-5):delete-all が、その database の画面の台帳(apps・screens・statements・keys・bindings・app_access・app_access_revs・password_tickets)の行を消す。
# 消さずに同じ名の database を作り直すと、前のテナントの public の見せ方と画面が復活する。台帳に行が残る名の払い出しは断る(belt)
[ "$(S dleam_ledger "select count(*) from ledger.screens where database = 'sc2_acme'")" -gt 0 ] || fail "試しの前提:sc2_acme の画面が台帳に無い"
grant sc2_acme other sub:github:900 use
S dleam_ledger "insert into ledger.password_tickets (hash, database, app, issued_by, expires_at) values (encode(sha256('sc2-t'::bytea), 'hex'), 'sc2_acme', 'other', 'o', now() + interval '10 minutes')" >/dev/null
S postgres "drop database sc2_acme with (force)" >/dev/null
if "$here/provision-local.sh" "$sock" "$port_a" "$pg_bin" "$state" sc2_acme >"$T/reprov.out" 2>&1; then fail "台帳に前のテナントの行が残る名の払い出しが通った(前の public の見せ方・招きを継ぐ)"; fi
grep -q '台帳' "$T/reprov.out" && grep -q 'delete-all' "$T/reprov.out" || fail "払い出しの断りの文に台帳と delete-all が出ない: $(tail -n 3 "$T/reprov.out" | cut -c1-200)"
rsh delete-all sc2_acme >/dev/null 2>"$T/delall.err" || { cat "$T/delall.err" >&2; fail "delete-all sc2_acme が落ちた"; }
for t in apps screens statements keys bindings app_access app_access_revs password_tickets roles; do
  [ "$(S dleam_ledger "select count(*) from ledger.$t where database = 'sc2_acme'")" = 0 ] || fail "delete-all の後も ledger.$t に sc2_acme の行が残っている"
done
[ "$(S dleam_ledger "select count(*) from ledger.audit where database = 'sc2_acme' and action = 'tenant_forget'")" = 1 ] || fail "delete-all が audit に消した記録を残していない"
[ "$(S dleam_ledger "select count(*) from ledger.screens where database = 'sc1_acme'")" -gt 0 ] || fail "delete-all sc2_acme が sc1_acme の行を消した"
flush sc2_acme
"$here/provision-local.sh" "$sock" "$port_a" "$pg_bin" "$state" sc2_acme >/dev/null 2>&1 || fail "消した後の sc2_acme の払い出しが落ちた"
OW2=$(sed -n 's/^TENANT_PASSWORD=//p' "$state/tenants/sc2_acme.env")
PGPASSWORD=$OW2 psql -X -q -h "$sock" -p "$port_a" -U sc2_acme -d sc2_acme -c "create table orders(id serial primary key, item text, qty int, created_by text, screen text)" >/dev/null
c=$(wreq "$(runbody sc2_acme other "$FP_SC2" '[]' "$VA")"); code_is "$c" 404 "同じ名で作り直した sc2_acme で、前のテナントの public の画面が流れた(台帳の行が残っている)"; err_is "$T/out" no_such_app
c=$(reg_key sc2_acme "$OW2" sc2_acme "$(screens_json --arg a "$(html w "$ADD")" '{app: "fresh", html: $a}')"); code_is "$c" 200 "作り直した sc2_acme に置けない" "$T/reg"
jq -e '.version == 1' "$T/reg" >/dev/null || fail "作り直した sc2_acme の画面が version 1 から始まらない(前の版を継いだ)"
ok "database を消す時(front P1-5):台帳に行が残る名の払い出しは断る。delete-all が apps・screens・statements・keys・bindings・app_access・app_access_revs・password_tickets・roles の行を消し(audit は残して 1 行足す)、同じ名で作り直した database で前の public の画面は流れず、版は 1 から始まる"

# ================= I. 鍵の預かり(keys 便。POST /screen/keys)=================
# 次の鍵を先に置き(put_next)、console に verifier が当たった後の最初の流しで次へ移る。持ち主の鍵の SCRAM で確かめる。値は応答・log・audit・台帳の平文に出ない。
KEY() { # KEY <db> <role> <pw> <JSON 本文>:持ち主の鍵(Neon-Connection-String)。応答は $T/keys
  curl -s -o "$T/keys" -w '%{http_code}' -XPOST "http://127.0.0.1:${FRONT:-$front_a}/screen/keys" -H "Neon-Connection-String: postgres://$2:$3@x/$1" --data-binary "$4"
}
KSIG() { # KSIG <JSON 本文(exp・request_id を足す。NO_RID=1 なら request_id を足さない)> [kid] [purpose]:当社の署名(既定の用途 screen-keys)
  local body; body=$(printf '%s' "$1" | jq -c --argjson e "$(($(now) + 60))" --arg r "$(openssl rand -hex 8)" --arg n "${NO_RID:-}" '{exp: $e} + (if $n == "1" then {} else {request_id: ("sg-" + $r)} end) + .'); printf '%s' "$body" > "$T/kbody"
  curl -s -o "$T/keys" -w '%{http_code}' -XPOST "http://127.0.0.1:${FRONT:-$front_a}/screen/keys" -H "dleam-sig: ${2:-c1}.$(sign "${3:-screen-keys}" "$T/kbody" company)" --data-binary @"$T/kbody"
}
ASIG() { # ASIG <JSON 本文(exp・request_id を足す。NO_RID=1 なら request_id を足さない)> [kid] [purpose]:/screen/admin の当社の署名(既定の用途 screen-admin)。応答は $T/adm
  local body; body=$(printf '%s' "$1" | jq -c --argjson e "$(($(now) + 60))" --arg r "$(openssl rand -hex 8)" --arg n "${NO_RID:-}" '{exp: $e} + (if $n == "1" then {} else {request_id: ("sg-" + $r)} end) + .'); printf '%s' "$body" > "$T/abody"
  curl -s -o "$T/adm" -w '%{http_code}' -XPOST "http://127.0.0.1:${FRONT:-$front_a}/screen/admin" -H "dleam-sig: ${2:-c1}.$(sign "${3:-screen-admin}" "$T/abody" company)" --data-binary @"$T/abody"
}
BSIG() { # BSIG <JSON 本文(exp・request_id を足す。NO_RID=1 なら request_id を足さない)> [kid] [purpose]:/screen/bind の当社の署名(既定の用途 screen-admin)。応答は $T/bind
  local body; body=$(printf '%s' "$1" | jq -c --argjson e "$(($(now) + 60))" --arg r "$(openssl rand -hex 8)" --arg n "${NO_RID:-}" '{exp: $e} + (if $n == "1" then {} else {request_id: ("sg-" + $r)} end) + .'); printf '%s' "$body" > "$T/bbody"
  curl -s -o "$T/bind" -w '%{http_code}' -XPOST "http://127.0.0.1:${FRONT:-$front_a}/screen/bind" -H "dleam-sig: ${2:-c1}.$(sign "${3:-screen-admin}" "$T/bbody" company)" --data-binary @"$T/bbody"
}
fgt() { curl -s -o /dev/null -XPOST "$admin_url" -H "dleam-admin-token: $(tr -d '\n' < "$sd/admin.token")" --data-binary "{\"op\":\"forget\",\"db\":\"sc1_acme\",\"role\":\"$1\"}"; }
# console の verifier が台に当たった形:台の role の password を替え、古い鍵の接続を切る(前段のプールの温かい接続も捨てる。次の流しは新しく SCRAM する)
land() { S postgres "alter role \"$1\" password '$2'" >/dev/null; S postgres "select pg_terminate_backend(pid) from pg_stat_activity where usename = '$1'" >/dev/null; fgt "$1"; }
kcol() { S dleam_ledger "select $3 from ledger.keys where database = '$1' and role = '$2'"; }
NEWPWS=()
newpw() { local p; p=$(openssl rand -hex 16); NEWPWS+=("$p"); printf '%s' "$p"; }
WHO='select current_user::text as who'
# 試しの role(本物の発行の台本で作る。前段に鍵を預ける):kra(次→当たる→次へ移る)・krb(次が無いまま古くなる)・krc(置いた次が当たった鍵でない)
for r in kra krb krc; do
  rsh create sc1_acme $r --type tables --tables orders:write --key-file "$keys/$r.env" >/dev/null 2>&1 || fail "role $r を発行できない"
  c=$(reg_key sc1_acme "$OW1" sc1_acme "$(screens_json --arg a "$(html who "$WHO")" --arg r "$r" '{role: $r, app: ("who" + $r), html: $a}')"); code_is "$c" 200 "持ち主の鍵で $r の画面を置けない" "$T/reg"
  eval "FP_WHO_$r=$(jq -r '.statements[0].fingerprint' "$T/reg")"
  lvl sc1_acme public who$r
done
flush sc1_acme
runwho() { wreq "$(runbody sc1_acme "who$1" "$(eval echo "\$FP_WHO_$1")" '[]' "$VA")"; }
for r in kra krb krc; do c=$(runwho $r); code_is "$c" 200 "試しの前提:$r の画面が流れない"; jq -e --arg w "sc1_acme__$r" '.rows == [[$w]]' "$T/out" >/dev/null || fail "$r の画面が role $r で流れていない: $(head -c 200 "$T/out")"; done

# I1 status と put_next の形(値は返さない)
c=$(KEY sc1_acme sc1_acme "$OW1" '{"op":"status"}'); code_is "$c" 200 "status が打てない" "$T/keys"
jq -e '.ok and (.keys | map(.role) | index("sc1_acme__kra")) and (.keys | all(.next == false and .current == true))' "$T/keys" >/dev/null || fail "status の形(全部の role に今があり、次は無い): $(head -c 400 "$T/keys")"
NEW_A=$(newpw)
KRA_CT=$(kcol sc1_acme sc1_acme__kra "md5(ciphertext)")
c=$(KEY sc1_acme sc1_acme "$OW1" "$(jq -cn --arg p "$NEW_A" '{op: "put_next", role: "kra", password: $p}')"); code_is "$c" 200 "put_next が打てない" "$T/keys"
jq -e '.ok and .role == "sc1_acme__kra" and .state == "next" and (has("password") | not)' "$T/keys" >/dev/null || fail "put_next の応答の形(state next・値なし): $(head -c 300 "$T/keys")"
grep -q "$NEW_A" "$T/keys" && fail "put_next の応答に password が出た"
[ "$(kcol sc1_acme sc1_acme__kra "next_kid is not null and octet_length(next_nonce) = 12 and next_put_by = 'key:sc1_acme'")" = t ] || fail "台帳に次の鍵が置かれていない"
[ "$(kcol sc1_acme sc1_acme__kra "md5(ciphertext)")" = "$KRA_CT" ] || fail "次を置いたら今の鍵が替わった"
[ "$(S dleam_ledger "select count(*) from ledger.keys where position(convert_to('$NEW_A', 'UTF8') in next_ciphertext) > 0")" = 0 ] || fail "台帳の次の ciphertext に平文の password がある"
c=$(KEY sc1_acme sc1_acme "$OW1" '{"op":"status","role":"kra"}'); jq -e '(.keys | length == 1) and .keys[0].next == true' "$T/keys" >/dev/null || fail "status が次を見せない: $(head -c 300 "$T/keys")"
# 当たる前:今の鍵で通る(次は動かない)
c=$(runwho kra); code_is "$c" 200 "次を置いた後、console に当たる前の流しが止まった"
[ "$(kcol sc1_acme sc1_acme__kra "next_kid is not null")" = t ] || fail "当たる前に次が今へ移った"
ok "put_next:持ち主の鍵の SCRAM で確かめ、次の鍵を暗号にして今と並べて置く(今は替わらない・平文が台帳に無い・応答に値が無い)。status は今と次の有無だけ。当たる前は今の鍵で流れる"
# 当たった後:今の鍵は 28P01 になり、次の鍵で通って今へ移る
land sc1_acme__kra "$NEW_A"
c=$(runwho kra); code_is "$c" 200 "console の verifier が当たった後、次の鍵で流れない(画面が止まった)"
jq -e '.rows == [["sc1_acme__kra"]]' "$T/out" >/dev/null || fail "次の鍵で流れた応答: $(head -c 200 "$T/out")"
[ "$(kcol sc1_acme sc1_acme__kra "next_kid is null and next_ciphertext is null and put_by = 'key:sc1_acme'")" = t ] || fail "次が今へ移っていない(次の列が空になり、置いた主体 key:sc1_acme が今に載る): $(S dleam_ledger "select next_kid, put_by from ledger.keys where role = 'sc1_acme__kra'")"
[ "$(kcol sc1_acme sc1_acme__kra "md5(ciphertext)")" != "$KRA_CT" ] || fail "今の ciphertext が替わっていない"
[ "$(S dleam_ledger "select count(*) from ledger.audit where database = 'sc1_acme' and action = 'key_promote'")" = 1 ] || fail "audit に key_promote が 1 行無い"
for i in 1 2 3; do c=$(runwho kra); code_is "$c" 200 "移った後の流し($i)が止まった"; done
PGPASSWORD=$NEW_A psql -X -q -At -h "$sock" -p "$port_a" -U sc1_acme__kra -d sc1_acme -c 'select 1' >/dev/null || fail "台の role の password が新しい鍵になっていない(試しの前提)"
ok "当たった後(verifier が台に当たり、古い鍵は 28P01):次の鍵で通り、次が今へ移る(1 取引。次の列が空・audit key_promote 1 行)。移った後の流しも止まらない"

# I2 次が置かれていない時の 28P01 は今の扱い(止まる)。置いた次が当たった鍵でない時も、今を保って止まる
NEW_B=$(newpw)
land sc1_acme__krb "$NEW_B"
c=$(runwho krb); code_is "$c" 503 "次が無いのに古い鍵で流れた(止まるはず)"; jq -e '.error == "unavailable" and (.message | test("password authentication failed"))' "$T/out" >/dev/null || fail "次が無い時の 28P01 の応答: $(head -c 300 "$T/out")"
[ "$(kcol sc1_acme sc1_acme__krb "next_kid is null")" = t ] || fail "次が置かれていない role に次が出来た"
GARBAGE=$(newpw); NEW_C=$(newpw)
c=$(KEY sc1_acme sc1_acme "$OW1" "$(jq -cn --arg p "$GARBAGE" '{op: "put_next", role: "krc", password: $p}')"); code_is "$c" 200 "krc に次を置けない" "$T/keys"
land sc1_acme__krc "$NEW_C"
KRC_CT=$(kcol sc1_acme sc1_acme__krc "md5(ciphertext)")
c=$(runwho krc); code_is "$c" 503 "当たった鍵でない次で流れた"
[ "$(kcol sc1_acme sc1_acme__krc "md5(ciphertext)")" = "$KRC_CT" ] || fail "次が通らなかったのに今が替わった"
[ "$(kcol sc1_acme sc1_acme__krc "next_kid is not null")" = t ] || fail "次が通らなかったのに次が捨てられた(次の put_next で直せる)"
# 直し:krc の正しい鍵を次に置き直す → 次の流しで通って移る。krb も、次を後から置けば直る
c=$(KEY sc1_acme sc1_acme "$OW1" "$(jq -cn --arg p "$NEW_C" '{op: "put_next", role: "krc", password: $p}')"); code_is "$c" 200 "krc の次を置き直せない" "$T/keys"
c=$(runwho krc); code_is "$c" 200 "置き直した次で krc が流れない"
c=$(KEY sc1_acme sc1_acme "$OW1" "$(jq -cn --arg p "$NEW_B" '{op: "put_next", role: "krb", password: $p}')"); code_is "$c" 200 "krb の次を置けない" "$T/keys"
c=$(runwho krb); code_is "$c" 200 "古くなった krb が、次を置いた後に流れない"
ok "次が置かれていない時の 28P01 は今の扱い(止まる。今は替わらず次も出来ない)。置いた次が当たった鍵でない時も止まり、今は替わらず次は残る。次を置き直せば次の流しで直る"

# I3 登録(持ち主の鍵で作る発行した role の画面)も、今の鍵が古ければ次の鍵で通る
NEW_A2=$(newpw)
c=$(KEY sc1_acme sc1_acme "$OW1" "$(jq -cn --arg p "$NEW_A2" '{op: "put_next", role: "kra", password: $p}')"); code_is "$c" 200 "kra に次を置けない" "$T/keys"
land sc1_acme__kra "$NEW_A2"
c=$(reg_key sc1_acme "$OW1" sc1_acme "$(screens_json --arg a "$(html who2 "$WHO")" '{role: "kra", app: "whokra2", html: $a}')"); code_is "$c" 200 "今の鍵が古い時、持ち主の鍵で作る発行した role の画面の登録が次の鍵で通らない" "$T/reg"
[ "$(kcol sc1_acme sc1_acme__kra "next_kid is null")" = t ] || fail "登録が通った次を今へ移していない"
ok "登録(持ち主の鍵で作る発行した role の画面):今の鍵が古ければ次の鍵で Parse・Describe が通り、次が今へ移る"

# I4 今の鍵の無い role(新しく発行した role)は、次ではなく今として置く(作った直後に前段へ預ける)
( unset DLEAM_FRONT_ADMIN_URL; rsh create sc1_acme krd --type tables --tables orders:write --key-file "$keys/krd.env" >/dev/null 2>&1 ) || fail "role krd を発行できない"
[ "$(kcol sc1_acme sc1_acme__krd "count(*)")" = 0 ] || fail "試しの前提:krd の預かった鍵が既にある"
c=$(reg_key sc1_acme "$OW1" sc1_acme "$(screens_json --arg a "$(html who "$WHO")" '{role: "krd", app: "whokrd", html: $a}')"); code_is "$c" 409 "今の鍵が無い role の画面を置けた" "$T/reg"; err_is "$T/reg" no_stored_key
KRD_PW=$(pwof "$keys/krd.env")
c=$(KEY sc1_acme sc1_acme "$OW1" "$(jq -cn --arg p "$KRD_PW" '{op: "put_next", role: "sc1_acme__krd", password: $p}')"); code_is "$c" 200 "今の鍵が無い role に put_next できない" "$T/keys"
jq -e '.state == "current"' "$T/keys" >/dev/null || fail "今の鍵が無い role の put_next が今として置かれていない: $(cat "$T/keys")"
[ "$(kcol sc1_acme sc1_acme__krd "next_kid is null and kid is not null")" = t ] || fail "今の鍵が無い role の put_next で次が出来た"
c=$(reg_key sc1_acme "$OW1" sc1_acme "$(screens_json --arg a "$(html who "$WHO")" '{role: "krd", app: "whokrd", html: $a}')"); code_is "$c" 200 "今として置いた鍵で画面を置けない" "$T/reg"
FP_WHO_krd=$(jq -r '.statements[0].fingerprint' "$T/reg")
lvl sc1_acme public whokrd; flush sc1_acme
c=$(runwho krd); code_is "$c" 200 "今として置いた鍵で流れない"
ok "今の鍵の無い role(作った直後):put_next は次でなく今として置く(state current・次の列は空)。置いた後は画面を作れて流れる"

# I5 持ち主が自分の鍵を置く(console に当たった後の置き直し)は、SCRAM で確かめた物なので今として置く。同じ物の次は捨てる
c=$(KEY sc1_acme sc1_acme "$OW1" "$(jq -cn --arg p "$OW1" '{op: "put_next", password: $p}')"); code_is "$c" 200 "持ち主が自分の鍵を置けない" "$T/keys"
jq -e '.state == "current" and .role == "sc1_acme"' "$T/keys" >/dev/null || fail "持ち主の鍵の put_next の応答: $(cat "$T/keys")"
NEW_O=$(newpw)
c=$(KEY sc1_acme sc1_acme "$OW1" "$(jq -cn --arg p "$NEW_O" '{op: "put_next", password: $p}')"); code_is "$c" 200 "持ち主の次の鍵を置けない" "$T/keys"; jq -e '.state == "next"' "$T/keys" >/dev/null || fail "持ち主の次の鍵が next でない: $(cat "$T/keys")"
# 当たる前に古い鍵で登録し直しても、置いてある次を消さない
c=$(reg_key sc1_acme "$OW1" sc1_acme "$REQ"); code_is "$c" 200 "当たる前に持ち主の古い鍵で置き直せない" "$T/reg"
[ "$(kcol sc1_acme sc1_acme "next_kid is not null")" = t ] || fail "当たる前の置き直しが、置いてある次の鍵を消した"
# 当たる。新しい鍵で置き直せば、次が同じ物なので捨てる
land sc1_acme "$NEW_O"; OW1=$NEW_O
c=$(reg_key sc1_acme "$OW1" sc1_acme "$REQ"); code_is "$c" 200 "当たった後に新しい持ち主の鍵で置き直せない" "$T/reg"
[ "$(kcol sc1_acme sc1_acme "next_kid is null")" = t ] || fail "置いた今の鍵と同じ次が残った(status が次ありに見え続ける)"
c=$(KEY sc1_acme sc1_acme "$OW1" '{"op":"status","role":"sc1_acme"}'); jq -e '.keys[0].next == false' "$T/keys" >/dev/null || fail "status が次なしになっていない"
ok "持ち主の鍵:自分の鍵そのものの put_next は今として置く。当たる前の古い鍵での登録は置いてある次を消さず、当たった後の新しい鍵での登録は(同じ物の)次を捨てる"

# I6 断り:持ち主の鍵でない認証・発行していない role・他のテナントの role・予約名・形
c=$(KEY sc1_acme sc1_acme__kra "$NEW_A2" "$(jq -cn --arg p "$(newpw)" '{op: "put_next", role: "kra", password: $p}')"); code_is "$c" 403 "発行した role の鍵で put_next できた" "$T/keys"; err_is "$T/keys" owner_key_required
c=$(KEY sc1_acme sc1_acme "wrong-$OW1" '{"op":"put_next","password":"x"}'); code_is "$c" 401 "誤った鍵で put_next できた" "$T/keys"; err_is "$T/keys" bad_key
c=$(KEY sc1_acme sc1_acme "$OW1" "$(jq -cn --arg p "$(newpw)" '{op: "put_next", role: "ghost", password: $p}')"); code_is "$c" 403 "台帳に無い role に put_next できた" "$T/keys"; err_is "$T/keys" role_not_allowed
c=$(KEY sc1_acme sc1_acme "$OW1" "$(jq -cn --arg p "$(newpw)" '{op: "put_next", role: "exit", password: $p}')"); code_is "$c" 403 "出口の role(予約名)に put_next できた" "$T/keys"
c=$(KEY sc1_acme sc1_acme "$OW1" "$(jq -cn --arg p "$(newpw)" '{op: "put_next", role: "dleam_ddl_sc1_acme", password: $p}')"); code_is "$c" 400 "DDL の口の role に put_next できた" "$T/keys"
c=$(KEY sc1_acme sc1_acme "$OW1" "$(jq -cn --arg p "$(newpw)" '{op: "put_next", role: "sc2_acme__r1", password: $p}')"); code_is "$c" 400 "他のテナントの role に put_next できた" "$T/keys"
c=$(KEY sc1_acme sc1_acme "$OW1" '{"op":"put_next","role":"kra"}'); code_is "$c" 400 "password 無しで put_next できた" "$T/keys"
c=$(KEY sc1_acme sc1_acme "$OW1" "$(jq -cn --arg p "$(head -c 300 /dev/zero | tr '\0' 'x')" '{op: "put_next", role: "kra", password: $p}')"); code_is "$c" 400 "300 byte の password が通った" "$T/keys"
c=$(KEY sc1_acme sc1_acme "$OW1" '{"op":"put_next","db":"sc2_acme","role":"kra","password":"x"}'); code_is "$c" 400 "接続文字列と違う db が通った" "$T/keys"; err_is "$T/keys" db_mismatch
c=$(KEY sc1_acme sc1_acme "$OW1" '{"op":"nope"}'); code_is "$c" 400 "知らない op が通った" "$T/keys"
c=$(curl -s -o "$T/keys" -w '%{http_code}' -XPOST "http://127.0.0.1:$front_a/screen/keys" --data-binary '{"op":"status","db":"sc1_acme"}'); code_is "$c" 401 "認証なしで status できた" "$T/keys"
# 他のテナントの持ち主は自分の database だけ(接続文字列の database が sc2_acme なので、sc2_acme の台帳の行だけを触る)
c=$(KEY sc2_acme sc2_acme "$OW2" '{"op":"status"}'); code_is "$c" 200 "sc2_acme の持ち主の status" "$T/keys"; jq -e '.keys | map(.role) | all(startswith("sc2_acme"))' "$T/keys" >/dev/null || fail "sc2_acme の status に sc1_acme の role が出た: $(cat "$T/keys")"
# 当社の署名:status・delete だけ。put_next は断る。用途・kid・期限・署名の誤りは 401
c=$(KSIG '{"op":"status","db":"sc1_acme"}'); code_is "$c" 200 "当社の署名で status できない" "$T/keys"; jq -e '(.keys | length > 0) and (.keys | all(has("password") | not))' "$T/keys" >/dev/null || fail "当社の署名の status の形: $(head -c 300 "$T/keys")"
c=$(KSIG "$(jq -cn --arg p "$(newpw)" '{op: "put_next", db: "sc1_acme", role: "kra", password: $p}')"); code_is "$c" 403 "当社の署名で put_next できた" "$T/keys"; err_is "$T/keys" owner_key_required
c=$(KSIG '{"op":"status","db":"sc1_acme"}' c1 screen-admin); code_is "$c" 401 "別の用途(screen-admin)の署名で /screen/keys が通った" "$T/keys"
c=$(KSIG '{"op":"status","db":"sc1_acme"}' c1 screen-access); code_is "$c" 401 "別の用途(screen-access)の署名で /screen/keys が通った" "$T/keys"
c=$(KSIG '{"op":"status","db":"sc1_acme"}' w1); code_is "$c" 401 "知らない kid が通った" "$T/keys"
c=$(KSIG "$(jq -cn '{op: "status", db: "sc1_acme", exp: 1}')"); code_is "$c" 401 "期限切れの署名が通った" "$T/keys"
c=$(curl -s -o "$T/keys" -w '%{http_code}' -XPOST "http://127.0.0.1:$front_a/screen/keys" -H "dleam-sig: c1.$(printf 'x%.0s' $(seq 1 86))" --data-binary "{\"op\":\"status\",\"db\":\"sc1_acme\",\"exp\":$(($(now) + 60))}"); code_is "$c" 401 "署名の誤りが通った" "$T/keys"
ok "断り:発行した role の鍵・誤った鍵・台帳に無い role・出口の role・DDL の口の role・他のテナントの role・password 無し/長すぎ・db の食い違い・知らない op・認証なし。当社の署名は status・delete だけで put_next は 403、用途違い・kid・期限・署名の誤りは 401。持ち主は自分の database の行だけ"

# I7 revoke の後の delete(当社の署名か持ち主の鍵)。結びは消さない。消した後は no_stored_key
S dleam_ledger "insert into ledger.bindings (database, role, iss, sub, bound_by) values ('sc1_acme', 'sc1_acme__krb', 'https://idp.test', 'github:7001', 'ci')" >/dev/null
S postgres "alter role \"sc1_acme__krb\" password null" >/dev/null
c=$(KSIG '{"op":"delete","db":"sc1_acme","role":"krb"}'); code_is "$c" 200 "当社の署名で delete できない" "$T/keys"; jq -e '.deleted == 1 and .role == "sc1_acme__krb"' "$T/keys" >/dev/null || fail "delete の応答: $(cat "$T/keys")"
[ "$(kcol sc1_acme sc1_acme__krb "count(*)")" = 0 ] || fail "delete の後も預かった鍵がある"
[ "$(S dleam_ledger "select count(*) from ledger.bindings where database = 'sc1_acme' and role = 'sc1_acme__krb'")" = 1 ] || fail "delete が結びを消した(預かりだけ消す)"
flush sc1_acme
c=$(runwho krb); code_is "$c" 409 "預かりを消した role の画面が流れた"; err_is "$T/out" no_stored_key
c=$(KSIG '{"op":"delete","db":"sc1_acme","role":"krb"}'); code_is "$c" 200 "2 度目の delete(冪等)" "$T/keys"; jq -e '.deleted == 0' "$T/keys" >/dev/null || fail "2 度目の delete の応答: $(cat "$T/keys")"
c=$(KEY sc1_acme sc1_acme__krc "$NEW_C" '{"op":"delete","role":"krc"}'); code_is "$c" 403 "発行した role の鍵で delete できた" "$T/keys"
c=$(KEY sc1_acme sc1_acme "$OW1" '{"op":"delete","role":"krc"}'); code_is "$c" 200 "持ち主の鍵で delete できない" "$T/keys"; jq -e '.deleted == 1' "$T/keys" >/dev/null || fail "持ち主の鍵の delete の応答: $(cat "$T/keys")"
c=$(KSIG '{"op":"delete","db":"sc1_acme"}'); code_is "$c" 400 "role 無しの delete が通った" "$T/keys"
c=$(KSIG '{"op":"delete","db":"sc1_acme","role":"exit"}'); code_is "$c" 400 "出口の role の delete が通った" "$T/keys"
c=$(KSIG '{"op":"delete","db":"sc1_acme","role":"kra"}' c1 screen-admin); code_is "$c" 401 "別の用途の署名で delete できた" "$T/keys"
[ "$(kcol sc1_acme sc1_acme__kra "count(*)")" = 1 ] || fail "断った delete が kra の鍵を消した"
ok "revoke の後の delete:当社の署名(用途 screen-keys)か持ち主の鍵で預かり(今と次)を消す。結びは残り、画面は 409 no_stored_key。冪等。発行した role の鍵・role 無し・予約名・別の用途の署名は断る"

# I8 鍵の値が応答・log・audit・台帳の平文に出ない
for p in "${NEWPWS[@]}"; do
  grep -qF "$p" "$ci/front-a.log" "$ci/front-b.log" 2>/dev/null && fail "前段の log に password が出た"
  [ "$(S dleam_ledger "select count(*) from (select to_jsonb(a)::text t from ledger.audit a union all select to_jsonb(k)::text from ledger.keys k union all select to_jsonb(s)::text from ledger.screens s union all select to_jsonb(b)::text from ledger.bindings b) x where t like '%$p%'")" = 0 ] || fail "台帳(audit・keys・screens・bindings)の平文に password が出た"
done
grep -qF "$KRD_PW" "$ci/front-a.log" 2>/dev/null && fail "前段の log に krd の password が出た"
[ "$(S dleam_ledger "select count(*) from ledger.audit where action in ('key_next_put', 'key_promote', 'key_put', 'key_delete')")" -gt 0 ] || fail "audit に鍵の操作が無い"
ok "値(put_next した password・今の鍵)は、応答・前段の log・audit・台帳の列の平文のどこにも出ない(audit は role と kid と操作だけ)"

# I9 次も暗号の鍵の回し(rekey)で新しい鍵に暗号し直される(古い鍵を消しても読める)
cmp -s "$sd/ledger.key" "$sd/ledger-b.key" || fail "試しの前提:2 台の鍵の file が同じでない"
NEW_R=$(newpw)
c=$(KEY sc1_acme sc1_acme "$OW1" "$(jq -cn --arg p "$NEW_R" '{op: "put_next", role: "kra", password: $p}')"); code_is "$c" 200 "rekey の試しの前提:次を置けない" "$T/keys"
OLD_KIDS=$(cut -d' ' -f1 "$sd/ledger.key")
add_key k4 "$sd/ledger.key" "$sd/ledger-b.key"
"$here/../../../infra/screen-key.sh" rekey 2>"$T/rekey6.err" || { cat "$T/rekey6.err" >&2; fail "次の鍵のある台帳の rekey が落ちた"; }
[ "$(S dleam_ledger "select count(*) from ledger.keys where kid <> 'k4' or (next_kid is not null and next_kid <> 'k4')")" = 0 ] || fail "rekey の後も古い kid の今・次がある(次を暗号し直していない)"
for k in $OLD_KIDS; do sed -i "/^$k /d" "$sd/ledger.key" "$sd/ledger-b.key"; done
"$here/../../../infra/screen-key.sh" rekey 2>"$T/rekey7.err" || { cat "$T/rekey7.err" >&2; fail "古い鍵を消した後の rekey が落ちた"; }
land sc1_acme__kra "$NEW_R"
c=$(runwho kra); code_is "$c" 200 "古い暗号の鍵を消した後に、暗号し直した次で流れない"
[ "$(kcol sc1_acme sc1_acme__kra "next_kid is null")" = t ] || fail "暗号し直した次が今へ移っていない"
ok "暗号の鍵の回し:rekey が次の鍵も新しい鍵(k4)で暗号にし直し、古い鍵を消しても次で通って今へ移る(rekey の total に次も数える)"

# I10 台本の置き替え(tenant-role.sh rotate・tenant-provision.sh --rotate-password → screen-key.sh put)は「今の鍵はこれ」と決める:置いてある次は捨てる
NEW_X=$(newpw)
c=$(KEY sc1_acme sc1_acme "$OW1" "$(jq -cn --arg p "$NEW_X" '{op: "put_next", role: "kra", password: $p}')"); code_is "$c" 200 "rotate の試しの前提:次を置けない" "$T/keys"
[ "$(kcol sc1_acme sc1_acme__kra "next_kid is not null")" = t ] || fail "試しの前提:次が無い"
rsh rotate sc1_acme kra --key-file "$keys/kra.env2" >/dev/null 2>"$T/rot-kra.err" || { cat "$T/rot-kra.err" >&2; fail "rsh rotate が落ちた"; }
rm -f "$keys/kra.env2"
[ "$(kcol sc1_acme sc1_acme__kra "next_kid is null")" = t ] || fail "台本の rotate が今の鍵を置き替えたのに、古い次が残った(次の流しで古い次が今に上がり得る)"
c=$(runwho kra); code_is "$c" 200 "台本の rotate の後に画面が流れない"
ok "台本の置き替え(rotate):今の鍵を置き替え、置いてあった次は捨てる(古い次が後から今に上がらない)。画面は流れる"

# ================= J. 結びの外し(当社の署名)・プランの替えで止める・台帳の掃除 =================
# A1:/screen/bind に当社の署名(用途 screen-admin)の unbind・list。bind は持ち主の鍵のまま
c=$(bind_key sc1_acme sc1_acme "$OW1" "$(jq -cn --arg iss "$ISS" '{op: "bind", role: "kra", iss: $iss, sub: "github:7100"}')"); code_is "$c" 200 "結べない" "$T/bind"
c=$(BSIG '{"op":"list","db":"sc1_acme"}'); code_is "$c" 200 "当社の署名で結びの一覧が取れない" "$T/bind"; jq -e '.bindings | map(.sub) | index("github:7100")' "$T/bind" >/dev/null || fail "結びの一覧に 7100 が無い: $(head -c 300 "$T/bind")"
c=$(BSIG "$(jq -cn --arg iss "$ISS" '{op: "bind", db: "sc1_acme", role: "kra", iss: $iss, sub: "github:7101"}')"); code_is "$c" 403 "当社の署名で bind できた(bind は持ち主の鍵のまま)" "$T/bind"; err_is "$T/bind" owner_key_required
[ "$(S dleam_ledger "select count(*) from ledger.bindings where sub = 'github:7101'")" = 0 ] || fail "断った bind が書かれた"
c=$(BSIG "$(jq -cn --arg iss "$ISS" '{op: "unbind", db: "sc1_acme", role: "kra", iss: $iss, sub: "github:7100"}')"); code_is "$c" 200 "当社の署名で unbind できない" "$T/bind"; jq -e '.removed == 1' "$T/bind" >/dev/null || fail "unbind の応答: $(cat "$T/bind")"
# 台帳から外れた role(ledger.roles に無い)の結びも、当社の署名なら外せる(外す向きだけ)。持ち主の鍵の道は発行した role だけ
S dleam_ledger "insert into ledger.bindings (database, role, iss, sub, bound_by) values ('sc1_acme', 'sc1_acme__gone', 'https://idp.test', 'github:7102', 'ci')" >/dev/null
c=$(bind_key sc1_acme sc1_acme "$OW1" "$(jq -cn --arg iss "$ISS" '{op: "unbind", role: "gone", iss: $iss, sub: "github:7102"}')"); code_is "$c" 403 "持ち主の鍵の unbind が台帳に無い role に通った(今まで通り発行した role だけ)" "$T/bind"
c=$(BSIG "$(jq -cn --arg iss "$ISS" '{op: "unbind", db: "sc1_acme", role: "gone", iss: $iss, sub: "github:7102"}')"); code_is "$c" 200 "当社の署名の unbind が、台帳から外れた role の結びを外せない" "$T/bind"; jq -e '.removed == 1' "$T/bind" >/dev/null || fail "unbind(台帳から外れた role)の応答: $(cat "$T/bind")"
c=$(BSIG '{"op":"list","db":"sc1_acme"}' c1 screen-access); code_is "$c" 401 "別の用途の署名で /screen/bind が通った" "$T/bind"
c=$(BSIG '{"op":"list","db":"sc1_acme"}' w1); code_is "$c" 401 "知らない kid が通った" "$T/bind"
c=$(BSIG "$(jq -cn '{op: "list", db: "sc1_acme", exp: 1}')"); code_is "$c" 401 "期限切れの署名が通った" "$T/bind"
c=$(curl -s -o "$T/bind" -w '%{http_code}' -XPOST "http://127.0.0.1:$front_a/screen/bind" --data-binary '{"op":"list","db":"sc1_acme"}'); code_is "$c" 401 "認証なしの /screen/bind が通った" "$T/bind"
ok "A1:/screen/bind の当社の署名(用途 screen-admin)は unbind・list だけ。bind は 403(持ち主の鍵のまま)。台帳から外れた role の結びも外せる。用途違い・kid・期限・認証なしは 401"

# 止める・戻す。sc2_acme の画面を 1 つ置いて public にする
REQS2=$(screens_json --arg a "$(html w "$LIST")" '{app: "susp", html: $a}')
c=$(reg_key sc2_acme "$OW2" sc2_acme "$REQS2"); code_is "$c" 200 "sc2_acme に画面を置けない" "$T/reg"; FP_S2=$(jq -r '.statements[0].fingerprint' "$T/reg")
lvl sc2_acme public susp; flush sc2_acme
snap() { S dleam_ledger "select md5(string_agg(t, ',' order by t)) from (select to_jsonb(s)::text t from ledger.screens s where database = '$1' union all select to_jsonb(x)::text from ledger.statements x where database = '$1' union all select to_jsonb(e)::text from ledger.apps e where database = '$1' union all select (to_jsonb(k) - 'put_at')::text from ledger.keys k where database = '$1') q"; }
c=$(wreq "$(runbody sc2_acme susp "$FP_S2" '[]' "$VA")"); code_is "$c" 200 "試しの前提:sc2_acme の画面が流れない"
c=$(mreq '{"op":"app","db":"sc2_acme","app":"susp"}'); code_is "$c" 200 "meta が引けない" "$T/meta"; jq -e '.exists == true and (has("suspended") | not)' "$T/meta" >/dev/null || fail "止める前の meta: $(cat "$T/meta")"
SNAP2=$(snap sc2_acme)
c=$(ASIG '{"op":"suspend","dbs":["sc2_acme"],"reason":"plan"}'); code_is "$c" 200 "suspend が打てない" "$T/adm"; jq -e '.ok and .dbs == [{"db": "sc2_acme", "changed": 1}]' "$T/adm" >/dev/null || fail "suspend の応答: $(cat "$T/adm")"
c=$(ASIG '{"op":"suspend","dbs":["sc2_acme"],"reason":"plan"}'); code_is "$c" 200 "2 度目の suspend(冪等)" "$T/adm"; jq -e '.dbs == [{"db": "sc2_acme", "changed": 0}]' "$T/adm" >/dev/null || fail "2 度目の suspend の応答: $(cat "$T/adm")"
[ "$(S dleam_ledger "select count(*) from ledger.suspended where database = 'sc2_acme' and reason = 'plan'")" = 1 ] || fail "止めの印が 1 つ無い"
[ "$(S dleam_ledger "select count(*) from ledger.audit where database = 'sc2_acme' and action = 'suspend'")" = 1 ] || fail "audit に suspend が 1 行(冪等なので 1 回)でない"
for body in '{"op":"app","db":"sc2_acme","app":"susp"}' '{"op":"list","db":"sc2_acme"}' '{"op":"viewer","db":"sc2_acme","app":"susp","host":"acme-susp"}'; do
  c=$(mreq "$body"); code_is "$c" 200 "止めている間の meta($body)" "$T/meta"; jq -e '.ok and .suspended == true and .reason == "plan"' "$T/meta" >/dev/null || fail "止めている間の meta が suspended を返さない($body): $(cat "$T/meta")"
done
c=$(wreq "$(runbody sc2_acme susp "$FP_S2" '[]' "$VA")"); code_is "$c" 403 "止めている database の /screen が通った"; err_is "$T/out" suspended
c=$(reg_key sc2_acme "$OW2" sc2_acme "$REQS2"); code_is "$c" 403 "止めている database の /screen/register が通った" "$T/reg"; err_is "$T/reg" suspended
c=$(mreq '{"op":"app","db":"sc1_acme","app":"whokra"}'); jq -e 'has("suspended") | not' "$T/meta" >/dev/null || fail "止めていない sc1_acme の meta が suspended を返した"
c=$(runwho kra); code_is "$c" 200 "他のテナント(sc1_acme)が sc2_acme の止めに巻き込まれた"
c=$(KEY sc2_acme sc2_acme "$OW2" '{"op":"status"}'); code_is "$c" 200 "止めている間も鍵の口(/screen/keys)は通る(鍵を回す・取り消す)" "$T/keys"
[ "$(snap sc2_acme)" = "$SNAP2" ] || fail "止めただけで画面・文・鍵・見せ方の行が替わった(消さない)"
# 戻す:冪等。元に戻り、画面は流れる
c=$(ASIG '{"op":"resume","dbs":["sc2_acme"]}'); code_is "$c" 200 "resume が打てない" "$T/adm"; jq -e '.dbs == [{"db": "sc2_acme", "changed": 1}]' "$T/adm" >/dev/null || fail "resume の応答: $(cat "$T/adm")"
c=$(ASIG '{"op":"resume","dbs":["sc2_acme"]}'); code_is "$c" 200 "2 度目の resume(冪等)" "$T/adm"; jq -e '.dbs == [{"db": "sc2_acme", "changed": 0}]' "$T/adm" >/dev/null || fail "2 度目の resume の応答: $(cat "$T/adm")"
c=$(wreq "$(runbody sc2_acme susp "$FP_S2" '[]' "$VA")"); code_is "$c" 200 "戻した後の /screen が流れない"
c=$(mreq '{"op":"app","db":"sc2_acme","app":"susp"}'); jq -e '.exists == true and (has("suspended") | not)' "$T/meta" >/dev/null || fail "戻した後の meta が suspended のまま: $(cat "$T/meta")"
[ "$(S dleam_ledger "select count(*) from ledger.audit where database = 'sc2_acme' and action = 'resume'")" = 1 ] || fail "audit に resume が 1 行でない"
# 2 つの database を 1 回で。移しの窓の中の database があれば 503 moving
c=$(ASIG '{"op":"suspend","dbs":["sc1_acme","sc2_acme"],"reason":"plan"}'); code_is "$c" 200 "2 つの database を 1 回で止められない" "$T/adm"; jq -e '.dbs | map(.changed) == [1, 1]' "$T/adm" >/dev/null || fail "2 つの suspend の応答: $(cat "$T/adm")"
c=$(runwho kra); code_is "$c" 403 "止めた sc1_acme の画面が流れた"
c=$(ASIG '{"op":"resume","dbs":["sc1_acme","sc2_acme"]}'); code_is "$c" 200 "2 つの database を 1 回で戻せない" "$T/adm"
S dleam_ledger "insert into ledger.moves (database, move_id) values ('sc2_acme', 'ci-keys')" >/dev/null
c=$(ASIG '{"op":"suspend","dbs":["sc2_acme"],"reason":"plan"}'); code_is "$c" 503 "移しの窓の中で suspend が通った" "$T/adm"; err_is "$T/adm" moving
[ "$(S dleam_ledger "select count(*) from ledger.suspended where database = 'sc2_acme'")" = 0 ] || fail "窓の中で断ったのに止めの印が入った"
S dleam_ledger "delete from ledger.moves where database = 'sc2_acme'" >/dev/null; flush sc2_acme
# 形・署名
c=$(ASIG '{"op":"suspend","dbs":["sc2_acme"],"reason":"abuse"}'); code_is "$c" 400 "reason が plan でない suspend が通った" "$T/adm"
c=$(ASIG '{"op":"suspend","dbs":["sc2_acme"]}'); code_is "$c" 400 "reason 無しの suspend が通った" "$T/adm"
c=$(ASIG '{"op":"suspend","dbs":[],"reason":"plan"}'); code_is "$c" 400 "dbs が空の suspend が通った" "$T/adm"
c=$(ASIG '{"op":"suspend","dbs":["sc2_acme","sc2_acme"],"reason":"plan"}'); code_is "$c" 400 "dbs に同じ名が 2 つの suspend が通った" "$T/adm"
c=$(ASIG '{"op":"suspend","dbs":["Bad Name"],"reason":"plan"}'); code_is "$c" 400 "dbs に形の違う名が通った" "$T/adm"
c=$(ASIG '{"op":"suspend","dbs":["sc2_acme"],"reason":"plan"}' c1 screen-access); code_is "$c" 401 "別の用途の署名の suspend が通った" "$T/adm"
c=$(ASIG '{"op":"suspend","dbs":["sc2_acme"],"reason":"plan"}' c1 screen-keys); code_is "$c" 401 "鍵の用途の署名の suspend が通った" "$T/adm"
c=$(ASIG "$(jq -cn '{op: "suspend", dbs: ["sc2_acme"], reason: "plan", exp: 1}')"); code_is "$c" 401 "期限切れの suspend が通った" "$T/adm"
c=$(curl -s -o "$T/adm" -w '%{http_code}' -XPOST "http://127.0.0.1:$front_a/screen/admin" -H "Neon-Connection-String: postgres://sc2_acme:$OW2@x/sc2_acme" --data-binary '{"op":"suspend","dbs":["sc2_acme"],"reason":"plan"}'); code_is "$c" 401 "持ち主の鍵で suspend が通った" "$T/adm"
[ "$(S dleam_ledger "select count(*) from ledger.suspended")" = 0 ] || fail "断った suspend が印を書いた"
ok "suspend・resume(/screen/admin の当社の署名。冪等・audit 1 行):止めている間は meta が suspended を返し、/screen・/screen/register は 403 suspended(他のテナントは通る・鍵の口は通る・画面と文と鍵と見せ方の行は変わらない)。戻せば流れる。2 つの database を 1 回で・窓の中は 503 moving・形と署名の誤りは 400/401"

# drop:画面・文・使える人と rev の高さ・見せ方・結び・預かった鍵・止めの印・password の券を消し、audit は残す
grant sc2_acme susp sub:github:7200 use; grant sc2_acme susp sub:github:7201 manage
S dleam_ledger "insert into ledger.bindings (database, role, iss, sub, bound_by) values ('sc2_acme', 'sc2_acme__zz', 'https://idp.test', 'github:7203', 'o')" >/dev/null
S dleam_ledger "insert into ledger.password_tickets (hash, database, app, issued_by, expires_at) values (encode(sha256('sc2-drop'::bytea), 'hex'), 'sc2_acme', 'susp', 'o', now() + interval '10 minutes')" >/dev/null
c=$(ASIG '{"op":"suspend","dbs":["sc2_acme"],"reason":"plan"}'); code_is "$c" 200 "drop の前の suspend" "$T/adm"
SC1_ROWS=$(snap sc1_acme); SC1_OWNERS=$(S dleam_ledger "select count(*) || '/' || (select count(*) from ledger.app_access_revs where database = 'sc1_acme') from ledger.app_access where database = 'sc1_acme'")
S dleam_ledger "insert into ledger.moves (database, move_id) values ('sc2_acme', 'ci-keys')" >/dev/null
c=$(ASIG '{"op":"drop","dbs":["sc2_acme"]}'); code_is "$c" 503 "移しの窓の中で drop が通った" "$T/adm"; err_is "$T/adm" moving
[ "$(S dleam_ledger "select count(*) from ledger.screens where database = 'sc2_acme'")" -gt 0 ] || fail "窓の中で断ったのに画面の行が消えた"
# 鍵の口(put_next・delete)も窓の中は 503 moving(写した後に写す元へ書くと、写す先に届かず版上げで消える)
SC2_KEYS=$(S dleam_ledger "select md5(string_agg(to_jsonb(k)::text, ',' order by role)) from ledger.keys k where database = 'sc2_acme'")
c=$(KEY sc2_acme sc2_acme "$OW2" '{"op":"put_next","password":"moving-next-key"}'); code_is "$c" 503 "移しの窓の中で put_next が通った" "$T/keys"; err_is "$T/keys" moving
c=$(KSIG '{"op":"delete","db":"sc2_acme","role":"sc2_acme"}'); code_is "$c" 503 "移しの窓の中で delete が通った" "$T/keys"; err_is "$T/keys" moving
[ "$(S dleam_ledger "select md5(string_agg(to_jsonb(k)::text, ',' order by role)) from ledger.keys k where database = 'sc2_acme'")" = "$SC2_KEYS" ] || fail "窓の中で断ったのに預かった鍵が替わった"
S dleam_ledger "delete from ledger.moves where database = 'sc2_acme'" >/dev/null; flush sc2_acme
for t in apps screens statements keys bindings app_access app_access_revs password_tickets suspended; do
  [ "$(S dleam_ledger "select count(*) from ledger.$t where database = 'sc2_acme'")" -gt 0 ] || fail "試しの前提:ledger.$t に sc2_acme の行が無い(drop の前)"
done
AUDIT_BEFORE=$(S dleam_ledger "select count(*) from ledger.audit where database = 'sc2_acme'")
# P1-2(keys2 便):その台の PG に database がまだ残っていれば、drop は 409 database_exists で何も消さない(21 の仕事の順の誤り・名の打ち間違いで、生きているテナントの台帳を消さない)。
# 同じ要求の中の、もう残っていない database(ghost)は消せる(dbs に全部の結果が並ぶ)
SC2_ROWS=$(snap sc2_acme)
c=$(ASIG '{"op":"drop","dbs":["sc2_acme","ghost"]}'); code_is "$c" 409 "database が残っている間の drop が通った(生きているテナントの台帳を消す)" "$T/adm"; err_is "$T/adm" database_exists
jq -e '(.dbs | length == 2) and .dbs[0] == {"db": "sc2_acme", "error": "database_exists"} and .dbs[1].db == "ghost" and (.dbs[1].changed | type == "object")' "$T/adm" >/dev/null || fail "残っている database の drop の応答の形: $(cat "$T/adm")"
[ "$(snap sc2_acme)" = "$SC2_ROWS" ] || fail "database が残っているのに drop が sc2_acme の台帳の行を替えた"
for t in apps screens statements keys bindings app_access app_access_revs password_tickets suspended; do
  [ "$(S dleam_ledger "select count(*) from ledger.$t where database = 'sc2_acme'")" -gt 0 ] || fail "database が残っているのに drop が ledger.$t の sc2_acme の行を消した"
done
[ "$(S dleam_ledger "select count(*) from ledger.audit where database = 'sc2_acme' and action = 'database_drop'")" = 0 ] || fail "断った drop が audit に database_drop を書いた"
# tenant-drop.sh が database を落とした後は通る(台の PG から無くなった名)
S postgres "drop database sc2_acme with (force)" >/dev/null; flush sc2_acme
c=$(ASIG '{"op":"drop","dbs":["sc2_acme"]}'); code_is "$c" 200 "drop が打てない" "$T/adm"
jq -e '.ok and (.dbs[0].db == "sc2_acme") and (.dbs[0].changed | .screens > 0 and .statements > 0 and .keys > 0 and .bindings == 1 and .app_access >= 3 and .app_access_revs >= 1 and .apps > 0 and .password_tickets == 1 and .suspended == 1 and (has("invites") | not))' "$T/adm" >/dev/null || fail "drop の応答(消した行の数): $(cat "$T/adm")"
for t in apps screens statements keys bindings app_access app_access_revs password_tickets suspended; do
  [ "$(S dleam_ledger "select count(*) from ledger.$t where database = 'sc2_acme'")" = 0 ] || fail "drop の後も ledger.$t に sc2_acme の行が残っている"
done
[ "$(S dleam_ledger "select count(*) from ledger.audit where database = 'sc2_acme'")" -ge "$AUDIT_BEFORE" ] || fail "drop が audit を消した(残す)"
[ "$(S dleam_ledger "select count(*) from ledger.audit where database = 'sc2_acme' and action = 'database_drop'")" = 1 ] || fail "audit に database_drop が 1 行無い"
[ "$(snap sc1_acme)" = "$SC1_ROWS" ] && [ "$(S dleam_ledger "select count(*) || '/' || (select count(*) from ledger.app_access_revs where database = 'sc1_acme') from ledger.app_access where database = 'sc1_acme'")" = "$SC1_OWNERS" ] || fail "drop sc2_acme が sc1_acme の行を替えた"
c=$(ASIG '{"op":"drop","dbs":["sc2_acme"]}'); code_is "$c" 200 "2 度目の drop(冪等)" "$T/adm"
# database を落としたので、作り直す(消した名の払い出し。ledger.roles は tenant-drop.sh の delete-all の物なので、ここで消してから)
S dleam_ledger "delete from ledger.roles where database = 'sc2_acme'" >/dev/null
"$here/provision-local.sh" "$sock" "$port_a" "$pg_bin" "$state" sc2_acme >"$T/reprov2.out" 2>&1 || { tail -n 5 "$T/reprov2.out" >&2; fail "drop の後の sc2_acme の払い出しが落ちた(台帳の行が残っている)"; }
OW2=$(sed -n 's/^TENANT_PASSWORD=//p' "$state/tenants/sc2_acme.env")
PGPASSWORD=$OW2 psql -X -q -h "$sock" -p "$port_a" -U sc2_acme -d sc2_acme -c "create table orders(id serial primary key, item text, qty int, created_by text, screen text)" >/dev/null
flush sc2_acme
# 同じ名で作り直した database が何も引き継がない:前は public で流れた同じ文が、作り直した後は(見せ方の行が無く)private、招き・変更権・結び・止めも無い
c=$(wreq "$(runbody sc2_acme susp "$FP_S2" '[]' "$VA")"); code_is "$c" 404 "drop した database の古い画面が流れた(App ごと消える)"; err_is "$T/out" no_such_app
c=$(reg_key sc2_acme "$OW2" sc2_acme "$REQS2"); code_is "$c" 200 "drop の後に同じ名の database へ置けない(止めを引き継いだ)" "$T/reg"
jq -e '.version == 1' "$T/reg" >/dev/null || fail "作り直した database の画面が version 1 から始まらない(前の版を継いだ)"
c=$(wreq "$(runbody sc2_acme susp "$FP_S2" '[]' "$VA")"); code_is "$c" 401 "作り直した database の同じ文が public で流れた(前の見せ方を引き継いだ)"
for t in bindings password_tickets suspended; do
  [ "$(S dleam_ledger "select count(*) from ledger.$t where database = 'sc2_acme'")" = 0 ] || fail "作り直した sc2_acme が ledger.$t の行を引き継いだ"
done
[ "$(S dleam_ledger "select count(*) from ledger.app_access where database = 'sc2_acme' and principal in ('sub:github:7200', 'sub:github:7201')")" = 0 ] || fail "作り直した sc2_acme が前の使える人の行を引き継いだ"
c=$(mreq '{"op":"app","db":"sc2_acme","app":"susp"}'); jq -e '.exists == true and .level == "designated" and (has("suspended") | not)' "$T/meta" >/dev/null || fail "作り直した sc2_acme の meta(private・止めなし): $(cat "$T/meta")"
# 形・署名
c=$(ASIG '{"op":"drop","dbs":["sc2_acme"]}' c1 screen-access); code_is "$c" 401 "別の用途の署名の drop が通った" "$T/adm"
c=$(ASIG '{"op":"drop","dbs":[]}'); code_is "$c" 400 "dbs が空の drop が通った" "$T/adm"
c=$(ASIG "$(jq -cn '{op: "drop", dbs: ["sc2_acme"], exp: 1}')"); code_is "$c" 401 "期限切れの drop が通った" "$T/adm"
c=$(curl -s -o "$T/adm" -w '%{http_code}' -XPOST "http://127.0.0.1:$front_a/screen/admin" -H "Neon-Connection-String: postgres://sc2_acme:$OW2@x/sc2_acme" --data-binary '{"op":"drop","dbs":["sc2_acme"]}'); code_is "$c" 401 "持ち主の鍵で drop が通った" "$T/adm"
[ "$(S dleam_ledger "select count(*) from ledger.screens where database = 'sc2_acme'")" -gt 0 ] || fail "断った drop が画面の行を消した"
ok "drop(/screen/admin の当社の署名)が database の台帳の行(画面・文・使える人と rev の高さ・見せ方・結び・預かった鍵・止めの印・password の券)を 1 取引で消し、audit は残して database_drop を 1 行足す(冪等・他の database は変わらない・窓の中は 503 moving)。同じ名で作り直した database は何も引き継がない(version 1・private・招き/変更権/結び/止めなし)。持ち主の鍵・別の用途・期限切れは 401"

# ================= K. 当社の署名の口は同じ要求を 1 度だけ受ける(keys2 便 P1-6)=================
# suspend・resume・drop(/screen/admin)・keys の delete・status・bind の unbind・list。本文の request_id は必須(無ければ 400)、期限(exp)の間に同じ id は 401 replayed。
# 盗んだ署名つきの要求(resume の後の前の suspend)を繰り返させない。署名と期限を通った要求だけが id を使う
c=$(ASIG '{"op":"suspend","dbs":["sc2_acme"],"reason":"plan"}'); code_is "$c" 200 "K:suspend" "$T/adm"; cp "$T/abody" "$T/old-suspend"
c=$(ASIG '{"op":"resume","dbs":["sc2_acme"]}'); code_is "$c" 200 "K:resume" "$T/adm"; cp "$T/abody" "$T/old-resume"
c=$(replay /screen/admin screen-admin "$T/old-suspend"); code_is "$c" 401 "K:resume の後に前の suspend を送り直すと、また止まった" "$T/replay"; err_is "$T/replay" replayed
[ "$(S dleam_ledger "select count(*) from ledger.suspended where database = 'sc2_acme'")" = 0 ] || fail "K:再送の suspend が止めの印を書いた"
c=$(replay /screen/admin screen-admin "$T/old-resume"); code_is "$c" 401 "K:resume の再送が通った" "$T/replay"; err_is "$T/replay" replayed
c=$(ASIG '{"op":"drop","dbs":["ghost2"]}'); code_is "$c" 200 "K:drop" "$T/adm"; cp "$T/abody" "$T/old-drop"
c=$(replay /screen/admin screen-admin "$T/old-drop"); code_is "$c" 401 "K:drop の再送が通った" "$T/replay"; err_is "$T/replay" replayed
[ "$(S dleam_ledger "select count(*) from ledger.audit where database = 'ghost2' and action = 'database_drop'")" = 1 ] || fail "K:drop の再送が audit に 2 行目を書いた"
c=$(KSIG '{"op":"status","db":"sc1_acme"}'); code_is "$c" 200 "K:keys status" "$T/keys"; cp "$T/kbody" "$T/old-kstatus"
c=$(replay /screen/keys screen-keys "$T/old-kstatus"); code_is "$c" 401 "K:keys status の再送が通った" "$T/replay"; err_is "$T/replay" replayed
c=$(KSIG '{"op":"delete","db":"sc1_acme","role":"krb"}'); code_is "$c" 200 "K:keys delete" "$T/keys"; cp "$T/kbody" "$T/old-kdelete"
c=$(replay /screen/keys screen-keys "$T/old-kdelete"); code_is "$c" 401 "K:keys delete の再送が通った" "$T/replay"; err_is "$T/replay" replayed
c=$(BSIG '{"op":"list","db":"sc1_acme"}'); code_is "$c" 200 "K:bind list" "$T/bind"; cp "$T/bbody" "$T/old-blist"
c=$(replay /screen/bind screen-admin "$T/old-blist"); code_is "$c" 401 "K:bind list の再送が通った" "$T/replay"; err_is "$T/replay" replayed
c=$(BSIG "$(jq -cn --arg iss "$ISS" '{op: "unbind", db: "sc1_acme", role: "kra", iss: $iss, sub: "github:7999"}')"); code_is "$c" 200 "K:bind unbind" "$T/bind"; cp "$T/bbody" "$T/old-bunbind"
c=$(replay /screen/bind screen-admin "$T/old-bunbind"); code_is "$c" 401 "K:bind unbind の再送が通った" "$T/replay"; err_is "$T/replay" replayed
# request_id が無い要求は 400(署名と期限は通っても書かない・読まない)
c=$(NO_RID=1 ASIG '{"op":"suspend","dbs":["sc2_acme"],"reason":"plan"}'); code_is "$c" 400 "K:request_id の無い suspend が通った" "$T/adm"
c=$(NO_RID=1 ASIG '{"op":"resume","dbs":["sc2_acme"]}'); code_is "$c" 400 "K:request_id の無い resume が通った" "$T/adm"
c=$(NO_RID=1 ASIG '{"op":"drop","dbs":["ghost3"]}'); code_is "$c" 400 "K:request_id の無い drop が通った" "$T/adm"
c=$(NO_RID=1 KSIG '{"op":"status","db":"sc1_acme"}'); code_is "$c" 400 "K:request_id の無い keys status が通った" "$T/keys"
c=$(NO_RID=1 KSIG '{"op":"delete","db":"sc1_acme","role":"krb"}'); code_is "$c" 400 "K:request_id の無い keys delete が通った" "$T/keys"
c=$(NO_RID=1 BSIG '{"op":"list","db":"sc1_acme"}'); code_is "$c" 400 "K:request_id の無い bind list が通った" "$T/bind"
c=$(NO_RID=1 BSIG "$(jq -cn --arg iss "$ISS" '{op: "unbind", db: "sc1_acme", role: "kra", iss: $iss, sub: "github:7999"}')"); code_is "$c" 400 "K:request_id の無い bind unbind が通った" "$T/bind"
c=$(ASIG '{"op":"suspend","dbs":["sc2_acme"],"reason":"plan","request_id":"x"}'); code_is "$c" 400 "K:短すぎる request_id が通った" "$T/adm"
[ "$(S dleam_ledger "select count(*) from ledger.suspended")" = 0 ] || fail "K:断った suspend が印を書いた"
# 署名が通らない要求は id を使い切らない(誰かが他人の request_id を先に送って、本物の要求を潰せない)
RID_BAD="k-$(openssl rand -hex 8)"
c=$(ASIG "$(jq -cn --arg r "$RID_BAD" '{op: "resume", dbs: ["sc2_acme"], request_id: $r}')" w1); code_is "$c" 401 "K:知らない kid の署名が通った" "$T/adm"
c=$(ASIG "$(jq -cn --arg r "$RID_BAD" '{op: "resume", dbs: ["sc2_acme"], request_id: $r}')"); code_is "$c" 200 "K:署名の誤りの要求が request_id を使い切った" "$T/adm"
ok "K:当社の署名の口(suspend・resume・drop・keys の delete・status・bind の unbind・list)は request_id が必須(無ければ 400)で、同じ id は期限の間に 401 replayed(resume の後に前の suspend を送り直しても止まらない・drop の再送が audit を 2 行にしない)。署名の誤りの要求は id を使い切らない"

# ================= L. 置く側(deploy-a 便):段 1〜8・dry_run・戻し・Jev・置き場・/screen/manage・meta の bundle_sha256・drop の後の消し =================
# 置く側の Worker は偽物(deploy_stub.py。$DS/calls.jsonl に受けた要求、$DS/objects に置いた物、$DS/<口>_down で 503)。2 つの新しいテナント sc3_acme・sc4_acme
for t in sc3_acme sc4_acme; do
  "$here/provision-local.sh" "$sock" "$port_a" "$pg_bin" "$state" "$t" >/dev/null
  PW=$(sed -n 's/^TENANT_PASSWORD=//p' "$state/tenants/$t.env")
  PGPASSWORD=$PW psql -X -q -h "$sock" -p "$port_a" -U "$t" -d "$t" -c "create table orders(id serial primary key, item text, qty int, created_by text, screen text)" >/dev/null
done
OW3=$(pwof "$state/tenants/sc3_acme.env"); OW4=$(pwof "$state/tenants/sc4_acme.env")
rsh create sc3_acme r1 --type tables --tables orders:write --key-file "$keys/sc3r1.env" >/dev/null 2>&1 || fail "sc3_acme の role r1 を発行できない"
KR3=$keys/sc3r1.env
ncalls() { if [ -f "$DS/calls.jsonl" ]; then jq -c --arg op "$1" 'select(.op == $op)' "$DS/calls.jsonl" | wc -l; else echo 0; fi; }
lsnap() { S dleam_ledger "select md5(coalesce(string_agg(t, ',' order by t), '')) from (select to_jsonb(s)::text t from ledger.screens s where database = '$1' union all select to_jsonb(x)::text from ledger.statements x where database = '$1' union all select to_jsonb(e)::text from ledger.apps e where database = '$1' union all select (to_jsonb(d) - 'granted_at')::text from ledger.app_access d where database = '$1' union all select (to_jsonb(k) - 'put_at')::text from ledger.keys k where database = '$1' and '${2:-keys}' = 'keys' union all select (to_jsonb(a) - 'id' - 'at')::text from ledger.audit a where database = '$1' and action = 'screen_put') q"; }
sha_of() { printf '%s' "$1" | sha256sum | cut -d' ' -f1; }
R3() { reg_key sc3_acme "$OW3" sc3_acme "$1"; }
one() { screens_json --arg a "$2" --arg n "$1" '{app: $n, html: $a}'; }
L1=$(html w "$ADD"); L2=$(html w "$ADD" l "$LIST"); L3="$(html w "$ADD")<!-- three -->"

# L1 段 1:pg_name の形でない database は 400 no_host(鍵の道・IdP の道・dry_run。認証の前)
c=$(reg_key sc1 whatever sc1 "$(one x "$L1")"); code_is "$c" 400 "pg_name の形でない database に置けた" "$T/reg"; err_is "$T/reg" no_host
c=$(reg_key sc1 whatever sc1 "$(screens_json --arg a "$L1" '{dry_run: true, app: "x", html: $a}')"); code_is "$c" 400 "pg_name の形でない database の dry_run が通った" "$T/reg"; err_is "$T/reg" no_host
c=$(reg_idp "$(tok github:111 https://sc1.dleam.io)" "$(screens_json --arg a "$L1" '{db: "sc1", app: "x", html: $a}')"); code_is "$c" 400 "IdP の道で pg_name の形でない database に置けた" "$T/reg"; err_is "$T/reg" no_host
ok "L1 段 1:pg_name の形(<名>_<アカウント名>)でない database は 400 no_host(鍵の道・IdP の道・dry_run)"

# L2 dry_run:段 1〜3 で止め、鍵を預けず、台帳も置き場も触らない。検査の部品の warnings は画面ごとにそのまま(無ければ空の列)
# H1a:App は先に作る(台帳の写しは App を作った後から比べる)
for a in one bad tl tr; do c=$(app_put sc3_acme "$a" key:sc3_acme); code_is "$c" 200 "App $a を作れない" "$T/aput"; c=$(acc sc3_acme "$a" key:sc3_acme:manage); code_is "$c" 200 "App $a の使える人を写せない" "$T/accr"; done
B0=$(lsnap sc3_acme); J0=$(ncalls jev); P0=$(ncalls put)
c=$(R3 "$(screens_json --arg a "$L1" '{dry_run: true, app: "one", html: $a}')"); code_is "$c" 200 "dry_run が通らない" "$T/reg"
jq -e --argjson b "$(printf '%s' "$L1" | wc -c)" '.dry_run == true and .app == "one" and (.statements | length) == 1 and .warnings == [] and .bytes == $b and (. | has("version") | not)' "$T/reg" >/dev/null || fail "dry_run の応答: $(cat "$T/reg")"
[ "$(lsnap sc3_acme)" = "$B0" ] || fail "dry_run が台帳を書いた"
[ "$(S dleam_ledger "select count(*) from ledger.keys where database = 'sc3_acme' and role = 'sc3_acme'")" = 0 ] || fail "dry_run が持ち主の鍵を預けた"
[ "$(ncalls jev)" = "$J0" ] && [ "$(ncalls put)" = "$P0" ] || fail "dry_run が置く側を叩いた"
c=$(R3 "$(screens_json --arg a "$(html w "$SECRET")" '{dry_run: true, app: "one", html: $a}')"); code_is "$c" 400 "dry_run で表の無い文が通った" "$T/reg"; err_is "$T/reg" role_cannot_run
ok "L2 dry_run:段 1〜3(検査・Parse・Describe)で止め、鍵を預けず、台帳も置き場も Jev も触らない。warnings は空の列"

# L3 置く:Jev → 置き場(<db>/<画面>/<sha256>.html)→ 台帳。返りに url・exposure・changed・jev・bytes
c=$(R3 "$(one one "$L1")"); code_is "$c" 200 "置けない" "$T/reg"
S1=$(sha_of "$L1")
jq -e --argjson b "$(printf '%s' "$L1" | wc -c)" '. | .version == 1 and .changed == true and .jev == "passed" and .url == "https://acme-one.dleam.app/" and .level == "designated" and .bytes == $b and .warnings == []' "$T/reg" >/dev/null || fail "置いた応答: $(cat "$T/reg")"
cmp -s "$DS/objects/sc3_acme/one/$S1.html" <(printf '%s' "$L1") || fail "置き場に <db>/<画面>/<sha256>.html で置かれていない"
[ "$(S dleam_ledger "select bundle_sha256 from ledger.screens where database = 'sc3_acme' and app = 'one' and version = 1")" = "$S1" ] || fail "台帳の bundle_sha256 が中身の sha256 でない"
[ "$(jq -c 'select(.op == "jev")' "$DS/calls.jsonl" | tail -n1 | jq -r 'select(.app == "one") | .sha256')" = "$S1" ] || fail "Jev に送った sha256(H2 の置く側の形 {db, app, sha256, html})"
! grep -q '<script' "$DS/calls.jsonl" || fail "置く側の記録に HTML が入った(偽物の記録の形)"
c=$(mreq '{"op":"app","db":"sc3_acme","app":"one"}'); code_is "$c" 200 "meta が引けない" "$T/meta"
jq -e --arg s "$S1" '.exists and .version == 1 and .bundle_sha256 == $s' "$T/meta" >/dev/null || fail "meta に bundle_sha256 が無い: $(cat "$T/meta")"
ok "L3 置く:Jev → 置き場(<db>/<画面>/<sha256>.html)→ 台帳の 1 取引。返りに url(label は database の _ を -)・exposure・changed・jev・bytes、meta に bundle_sha256"

# L4 変わらない(同じ sha256・同じ role):版を作らず、Jev を呼ばず、置く回数(audit の screen_put)を書かない。
# 置き場の /put は打つ(同じ key・同じ中身で冪等。r2、柏木のゲート 2 P1-3 ── 消しの後の /delete と競って object が消えても、同じ HTML で置き直せば戻る)
# 鍵の道は変わらない時も預かった鍵を置き直す(前からの振る舞い。nonce が替わる)ので、ここの写しは鍵を除く
B1=$(lsnap sc3_acme nokeys); J1=$(ncalls jev); P1=$(ncalls put); PUTS=$(S dleam_ledger "select count(*) from ledger.audit where database = 'sc3_acme' and action = 'screen_put'")
rm -f "$DS/objects/sc3_acme/one/$S1.html"
c=$(R3 "$(one one "$L1")"); code_is "$c" 200 "変わらない画面で落ちた" "$T/reg"
jq -e '. | .version == 1 and .changed == false and .jev == "skipped"' "$T/reg" >/dev/null || fail "unchanged の応答: $(cat "$T/reg")"
[ "$(lsnap sc3_acme nokeys)" = "$B1" ] && [ "$(ncalls jev)" = "$J1" ] || fail "unchanged で台帳・Jev が動いた"
[ "$(ncalls put)" = "$((P1 + 1))" ] || fail "unchanged で置き場の /put を打たない(r2 P1-3)"
cmp -s "$DS/objects/sc3_acme/one/$S1.html" <(printf '%s' "$L1") || fail "unchanged の /put で消えた object が戻らない(r2 P1-3)"
[ "$(S dleam_ledger "select count(*) from ledger.audit where database = 'sc3_acme' and action = 'screen_put'")" = "$PUTS" ] || fail "unchanged で screen_put を書いた"
ok "L4 unchanged:同じ中身・同じ role は版を作らず、Jev を呼ばず、screen_put を書かない。置き場の /put は打ち直す(消えた object が戻る)"

# L5 中身を替える → 版 2(Jev を通る)。前の中身に戻す → 版 3(この画面の過去の版にある中身は Jev を飛ばす。置き場は打ち直す)
c=$(R3 "$(one one "$L2")"); code_is "$c" 200 "替えた画面を置けない" "$T/reg"; jq -e '. | .version == 2 and .changed and .jev == "passed"' "$T/reg" >/dev/null || fail "版 2: $(cat "$T/reg")"
J2=$(ncalls jev); P2=$(ncalls put)
c=$(R3 "$(one one "$L1")"); code_is "$c" 200 "前の中身に戻せない" "$T/reg"; jq -e '. | .version == 3 and .changed and .jev == "skipped"' "$T/reg" >/dev/null || fail "版 3: $(cat "$T/reg")"
[ "$(ncalls jev)" = "$J2" ] || fail "過去の版にある中身で Jev を呼んだ"
[ "$(ncalls put)" = "$((P2 + 1))" ] || fail "過去の版にある中身を置き場に打ち直さない"
ok "L5 版を重ねる:替えた中身は Jev を通り、この画面の過去の版にある中身は Jev を飛ばす(jev: skipped)"

# L6 戻し(from_version):台帳の版の sha256 → 置き場の /get → 段 1 から。新しい版、Jev は飛ぶ。省けば(null)今の版の 1 つ前
c=$(R3 '{"app":"one","from_version":2}'); code_is "$c" 200 "版 2 に戻せない" "$T/reg"
jq -e '. | .version == 4 and .from_version == 2 and .changed and .jev == "skipped"' "$T/reg" >/dev/null || fail "戻しの応答: $(cat "$T/reg")"
[ "$(S dleam_ledger "select bundle_sha256 from ledger.screens where database = 'sc3_acme' and app = 'one' and version = 4")" = "$(sha_of "$L2")" ] || fail "戻した版の中身が版 2 でない"
c=$(R3 '{"app":"one","from_version":null}'); code_is "$c" 200 "1 つ前に戻せない" "$T/reg"
jq -e '. | .version == 5 and .from_version == 3' "$T/reg" >/dev/null || fail "1 つ前の戻し: $(cat "$T/reg")"
c=$(R3 '{"app":"one","from_version":99}'); code_is "$c" 404 "無い版に戻せた" "$T/reg"; err_is "$T/reg" no_such_version
c=$(R3 "$(screens_json --arg a "$L1" '{app: "one", html: $a, from_version: 1}')"); code_is "$c" 400 "html と from_version を両方受けた" "$T/reg"
c=$(R3 '{"app":"nosuch","from_version":null}'); code_is "$c" 404 "版の無い画面を戻せた" "$T/reg"; err_is "$T/reg" no_such_version
ok "L6 戻し:from_version は台帳の sha256 で置き場から引いて新しい版(Jev は飛ぶ)、null は今の版の 1 つ前、無い版は 404 no_such_version、html と排他"

# L7 Jev が止める:400 jev_rejected(条)、何も上げず何も書かない、audit に jev_reject(sha256 と条だけ。HTML は書かない)
BAD="$(html w "$ADD")<script>/* JEV-FAKE-BLOCK:parent_cookie */ document.cookie = 'x=1; domain=.dleam.app'</script>"
B2=$(lsnap sc3_acme); P3=$(ncalls put)
c=$(R3 "$(one bad "$BAD")"); code_is "$c" 400 "Jev が止めた画面が置けた" "$T/reg"; err_is "$T/reg" jev_rejected
jq -e '.screens == [{"name": "bad", "categories": ["parent_cookie"], "truncated": false}]' "$T/reg" >/dev/null || fail "jev_rejected の中身: $(cat "$T/reg")"
[ "$(lsnap sc3_acme)" = "$B2" ] && [ "$(ncalls put)" = "$P3" ] || fail "Jev が止めた要求で台帳か置き場が動いた"
[ "$(S dleam_ledger "select count(*) from ledger.audit where database = 'sc3_acme' and action = 'jev_reject' and app = 'bad' and detail->>'sha256' = '$(sha_of "$BAD")' and detail->'categories' = '[\"parent_cookie\"]'::jsonb and detail::text not like '%cookie =%'")" = 1 ] || fail "audit の jev_reject"
ok "L7 Jev の block:400 jev_rejected と条、台帳も置き場も触らず、audit に jev_reject(sha256 と条だけ)"

# L8 Jev に届かない → 503 jev_unavailable、置き場に届かない → 503 store_unavailable。どちらも台帳に何も書かない(閉じて落とす)
touch "$DS/jev_down"
c=$(R3 "$(one one "$L3")"); code_is "$c" 503 "Jev に届かないのに置けた" "$T/reg"; err_is "$T/reg" jev_unavailable
[ "$(lsnap sc3_acme)" = "$B2" ] && [ "$(ncalls put)" = "$P3" ] || fail "Jev に届かない要求で台帳か置き場が動いた"
rm -f "$DS/jev_down"; touch "$DS/put_down"
c=$(R3 "$(one one "$L3")"); code_is "$c" 503 "置き場に届かないのに置けた" "$T/reg"; err_is "$T/reg" store_unavailable
[ "$(lsnap sc3_acme)" = "$B2" ] || fail "置き場に届かない要求で台帳を書いた"
rm -f "$DS/put_down"; touch "$DS/get_down"
c=$(R3 '{"app":"one","from_version":1}'); code_is "$c" 503 "置き場から読めないのに戻せた" "$T/reg"; err_is "$T/reg" store_unavailable
rm -f "$DS/get_down"
[ "$(lsnap sc3_acme)" = "$B2" ] || fail "置き場から読めない戻しで台帳を書いた"
ok "L8 Jev に届かない(503 jev_unavailable)・置き場に届かない(503 store_unavailable、/put と /get)は、台帳に何も書かない"

# L9 /screen/manage の権限(H1b):list・versions は app_access に行のある主体(use・manage)と当社の署名。source・delete は manage と当社の署名。結ばれただけの人は出さない
MAN() { curl -s -o "$T/man" -w '%{http_code}' -XPOST "http://127.0.0.1:$front_a/screen/manage" -H "Authorization: Bearer $1" --data-binary "$2"; }
MANK() { curl -s -o "$T/man" -w '%{http_code}' -XPOST "http://127.0.0.1:$front_a/screen/manage" -H "Neon-Connection-String: postgres://$1:$2@x/$3" --data-binary "$4"; }
MANC() { local body; body=$(printf '%s' "$1" | jq -c --argjson e "$(($(now) + 60))" '{exp: $e} + .'); printf '%s' "$body" > "$T/manbody"
  curl -s -o "$T/man" -w '%{http_code}' -XPOST "http://127.0.0.1:$front_a/screen/manage" -H "dleam-sig: c1.$(sign "${2:-screen-access}" "$T/manbody" company)" --data-binary @"$T/manbody"; }
AUD3=https://sc3_acme.dleam.io
T_OWN=$(tok github:901 $AUD3); T_BND=$(tok github:902 $AUD3); T_ED=$(tok github:903 $AUD3); T_DEL=$(tok github:904 $AUD3); T_ACC=$(tok github:905 $AUD3); T_STR=$(tok github:906 $AUD3)
for who in 901 902; do c=$(bind_key sc3_acme sc3_acme "$OW3" "$(jq -cn --arg iss "$ISS" --arg s "github:$who" '{op: "bind", role: "r1", iss: $iss, sub: $s}')"); code_is "$c" 200 "sc3_acme の r1 に $who を結べない" "$T/bind"; done
c=$(reg_idp "$T_OWN" "$(screens_json --arg a "$L1" '{db: "sc3_acme", role: "r1", app: "doc", html: $a}')"); code_is "$c" 200 "IdP の主体が置けない" "$T/reg"
# console の写し:doc は 901・904・905 が manage、903 が use(902 は r1 に結ばれただけ)。one は持ち主の鍵と 905 が manage
c=$(acc sc3_acme doc sub:github:901:manage sub:github:903:use sub:github:904:manage sub:github:905:manage); code_is "$c" 200 "doc の使える人を写せない" "$T/accr"
grant sc3_acme one sub:github:905 manage
c=$(ACC "$T_OWN" '{"op":"set_level","db":"sc3_acme","app":"doc","level":"public"}'); code_is "$c" 200 "見せ方を下げられない" "$T/acc"
you_is() { jq -e --arg s "$1" --arg y "$2" '[.apps[] | select(.app == $s) | .you] == (if $y == "" then [] else [$y] end)' "$T/man" >/dev/null || fail "list の $1 の you が ${2:-(見えない)} でない: $(cat "$T/man")"; }
c=$(MAN "$T_OWN" '{"op":"list","db":"sc3_acme"}'); code_is "$c" 200 "manage の主体が list できない" "$T/man"; you_is doc manage; you_is one ""
jq -e --arg s "$(sha_of "$L1")" '.apps[] | select(.app == "doc") | .version == 1 and .role == "sc3_acme__r1" and .owner == "sub:github:901" and .level == "public" and .bundle_sha256 == $s and (.updated_at | type) == "number"' "$T/man" >/dev/null || fail "list の行の形: $(cat "$T/man")"
c=$(MAN "$T_DEL" '{"op":"list","db":"sc3_acme"}'); code_is "$c" 200 "manage の主体(904)が list できない" "$T/man"; you_is doc manage
c=$(MAN "$T_ED" '{"op":"list","db":"sc3_acme"}'); code_is "$c" 200 "use の主体が list できない" "$T/man"; you_is doc use
c=$(MAN "$T_BND" '{"op":"list","db":"sc3_acme"}'); code_is "$c" 200 "結ばれただけの人の list が 200 でない" "$T/man"; jq -e '.apps == []' "$T/man" >/dev/null || fail "結ばれただけの人に App が見えた(結びは見る理由にしない): $(cat "$T/man")"
c=$(MAN "$T_ACC" '{"op":"list","db":"sc3_acme"}'); code_is "$c" 200 "905 が list できない" "$T/man"; you_is doc manage; you_is one manage
c=$(MAN "$T_STR" '{"op":"list","db":"sc3_acme"}'); code_is "$c" 200 "他人の list が 200 でない" "$T/man"; jq -e '.apps == []' "$T/man" >/dev/null || fail "他人に App が見えた: $(cat "$T/man")"
c=$(MANK sc3_acme "$OW3" sc3_acme '{"op":"list"}'); code_is "$c" 200 "持ち主の鍵で list できない" "$T/man"; you_is one manage; you_is doc ""
c=$(MANK sc3_acme__r1 "$(pwof "$KR3")" sc3_acme '{"op":"list"}'); code_is "$c" 200 "発行した role の鍵の list が 200 でない" "$T/man"; you_is doc ""; you_is one ""
c=$(MANC '{"op":"list","db":"sc3_acme"}'); code_is "$c" 200 "当社の署名で list できない" "$T/man"; you_is doc manage; you_is one manage
c=$(MANC '{"op":"list","db":"sc3_acme"}' screen-admin); code_is "$c" 401 "外しの用途の署名で manage が通った" "$T/man"
c=$(MAN "$(tok github:901 https://sc4_acme.dleam.io)" '{"op":"list","db":"sc3_acme"}'); code_is "$c" 401 "他のテナント宛ての token で list できた" "$T/man"
c=$(MAN "$(vtok github:901 $AUD3)" '{"op":"list","db":"sc3_acme"}'); code_is "$c" 401 "見る人の token で manage が通った" "$T/man"
c=$(curl -s -o "$T/man" -w '%{http_code}' -XPOST "http://127.0.0.1:$front_a/screen/manage" --data-binary '{"op":"list","db":"sc3_acme"}'); code_is "$c" 401 "認証なしで manage が通った" "$T/man"
# versions:list と同じ人(結ばれただけの人は 403)
c=$(MAN "$T_BND" '{"op":"versions","db":"sc3_acme","app":"doc"}'); code_is "$c" 403 "結ばれただけの人が versions を読めた" "$T/man"; err_is "$T/man" not_allowed
c=$(MAN "$T_ED" '{"op":"versions","db":"sc3_acme","app":"doc"}'); code_is "$c" 200 "use の主体が versions を読めない" "$T/man"
jq -e '.versions | length == 1 and .[0].current and .[0].put_by == "sub:github:901" and .[0].withdrawn == false' "$T/man" >/dev/null || fail "versions の形: $(cat "$T/man")"
c=$(MAN "$T_STR" '{"op":"versions","db":"sc3_acme","app":"doc"}'); code_is "$c" 403 "他人が versions を読めた" "$T/man"; err_is "$T/man" not_allowed
c=$(MANK sc3_acme "$OW3" sc3_acme '{"op":"versions","app":"one"}'); code_is "$c" 200 "持ち主の鍵で versions を読めない" "$T/man"; jq -e '[.versions[].version] == [5, 4, 3, 2, 1] and ([.versions[] | select(.current)] | length) == 1' "$T/man" >/dev/null || fail "one の版の列: $(cat "$T/man")"
# source:manage の主体(持ち主の鍵は key:<db> の行)と当社の署名だけ。use の人・結ばれただけの人・他人・role の鍵は 403
c=$(MAN "$T_ED" '{"op":"source","db":"sc3_acme","app":"doc"}'); code_is "$c" 403 "use の主体が source を読めた" "$T/man"; err_is "$T/man" not_allowed
c=$(MAN "$T_DEL" '{"op":"source","db":"sc3_acme","app":"doc"}'); code_is "$c" 200 "manage の主体が source を読めない" "$T/man"
jq -e --arg h "$L1" --arg s "$(sha_of "$L1")" '.html == $h and .version == 1 and .bundle_sha256 == $s and .bytes == ($h | utf8bytelength)' "$T/man" >/dev/null || fail "source の中身: $(head -c 300 "$T/man")"
c=$(MANK sc3_acme "$OW3" sc3_acme '{"op":"source","app":"one","version":2}'); code_is "$c" 200 "持ち主の鍵で前の版の source を読めない" "$T/man"; jq -e --arg h "$L2" '.html == $h and .version == 2' "$T/man" >/dev/null || fail "版 2 の source"
c=$(MAN "$T_BND" '{"op":"source","db":"sc3_acme","app":"doc"}'); code_is "$c" 403 "結ばれただけの人が source を読めた" "$T/man"
c=$(MAN "$T_STR" '{"op":"source","db":"sc3_acme","app":"doc"}'); code_is "$c" 403 "他人が source を読めた" "$T/man"
c=$(MANK sc3_acme__r1 "$(pwof "$KR3")" sc3_acme '{"op":"source","app":"doc"}'); code_is "$c" 403 "発行した role の鍵で source を読めた" "$T/man"
# H4(H1b のゲートの P1-6):発行した role の鍵も、app_access に manage の行があれば置くのと同じく source を読める(行を外せば 403 に戻る)
grant sc3_acme doc key:sc3_acme__r1 manage
c=$(MANK sc3_acme__r1 "$(pwof "$KR3")" sc3_acme '{"op":"source","app":"doc"}'); code_is "$c" 200 "manage の行のある発行した role の鍵で source を読めない" "$T/man"
grant sc3_acme doc key:sc3_acme__r1 none
c=$(MANK sc3_acme__r1 "$(pwof "$KR3")" sc3_acme '{"op":"source","app":"doc"}'); code_is "$c" 403 "行を外した発行した role の鍵で source を読めた" "$T/man"
ok "L9 manage の list・versions・source(H1b):app_access の use・manage と当社の署名だけ(結ばれただけの人・発行した role の鍵は出さない、source は manage だけ)。他人・他のテナント・見る人の token・外しの用途の署名・認証なしは断る。source は access の get の人だけ"

# L10 rename は無い(H1a:App の label は替えない)。変更権の人が打っても 400、台帳は替わらない
B10=$(lsnap sc3_acme nokeys)
c=$(MAN "$T_ED" '{"op":"rename","db":"sc3_acme","app":"doc","to":"doctwo"}'); code_is "$c" 400 "rename が通った(App の名は替えない)" "$T/man"; err_is "$T/man" bad_request
c=$(MANK sc3_acme "$OW3" sc3_acme '{"op":"rename","app":"doc","to":"doctwo"}'); code_is "$c" 400 "持ち主の鍵で rename が通った" "$T/man"
[ "$(lsnap sc3_acme nokeys)" = "$B10" ] || fail "断った rename が台帳を替えた"
ok "L10 rename は無い(H1a:label は替えない。変更権の人も持ち主の鍵も 400 bad_request、台帳は替わらない)"

# L11 delete:delegate が消せる(裁定 2)。全部の版を外し(withdrawn_by)、見せ方を designated に戻し、変更権・招きを外し、取引の後に置き場から消す。
# App の行は残る(App を消すのは当社の app_drop)。H1a:消した後に置けるのも App の所有者・変更権の人だけ(名を取った人が所有者になる道は無い)。当社が外した App も同じ
FPD=$(S dleam_ledger "select fingerprint from ledger.statements where database = 'sc3_acme' and app = 'doc' and version = 1")
c=$(MAN "$T_STR" '{"op":"delete","db":"sc3_acme","app":"doc"}'); code_is "$c" 403 "他人が消せた" "$T/man"
c=$(MAN "$T_DEL" '{"op":"delete","db":"sc3_acme","app":"doc"}'); code_is "$c" 200 "delegate が消せない" "$T/man"; jq -e '.withdrawn == 1' "$T/man" >/dev/null || fail "delete の応答: $(cat "$T/man")"
[ "$(S dleam_ledger "select count(*) from ledger.screens where database = 'sc3_acme' and app = 'doc' and withdrawn_at is not null and withdrawn_by = 'sub:github:904'")" = 1 ] || fail "消した版の withdrawn_by"
[ "$(S dleam_ledger "select (select level || '|' || owner from ledger.apps where database = 'sc3_acme' and app = 'doc') || '|' || (select count(*) from ledger.app_access where database = 'sc3_acme' and app = 'doc')")" = "designated|sub:github:901|4" ] || fail "消した App の見せ方・所有者・使える人(designated|sub:github:901|4 ── 使える人は console の写しなので消しで替えない): $(S dleam_ledger "select level || '|' || owner from ledger.apps where database = 'sc3_acme' and app = 'doc'")"
[ -z "$(ls -A "$DS/objects/sc3_acme/doc" 2>/dev/null)" ] || fail "消した画面が置き場に残った"
c=$(wreq "$(runbody sc3_acme doc "$FPD" '["r", 1]' "$VA")"); code_is "$c" 409 "消した App の文が流れた"
c=$(mreq '{"op":"app","db":"sc3_acme","app":"doc"}'); jq -e '.exists == false and .level == "designated"' "$T/meta" >/dev/null || fail "版を消した App の meta: $(cat "$T/meta")"
c=$(MAN "$T_ED" '{"op":"delete","db":"sc3_acme","app":"doc"}'); code_is "$c" 403 "use の主体が消しを打てた" "$T/man"; err_is "$T/man" not_allowed
c=$(MAN "$T_DEL" '{"op":"delete","db":"sc3_acme","app":"doc"}'); code_is "$c" 404 "版の無い App をもう 1 度消せた" "$T/man"; err_is "$T/man" no_such_version
c=$(reg_idp "$T_BND" "$(screens_json --arg a "$L2" '{db: "sc3_acme", role: "r1", app: "doc", html: $a}')"); code_is "$c" 403 "版を消した App に manage でない人が置けた(名を取って所有者になる道は無い)" "$T/reg"; err_is "$T/reg" not_allowed
c=$(reg_idp "$T_OWN" "$(screens_json --arg a "$L2" '{db: "sc3_acme", role: "r1", app: "doc", html: $a}')"); code_is "$c" 200 "版を消した App に所有者が置き直せない" "$T/reg"
jq -e '.version == 2 and .level == "designated"' "$T/reg" >/dev/null || fail "置き直した App: $(cat "$T/reg")"
c=$(R3 "$(one cw "$L3")"); code_is "$c" 200 "cw を置けない" "$T/reg"
c=$(adm "$(jq -cn --argjson exp "$(($(now) + 60))" '{op: "withdraw", db: "sc3_acme", app: "cw", exp: $exp}')"); code_is "$c" 200 "当社の外し"
c=$(reg_idp "$T_BND" "$(screens_json --arg a "$L2" '{db: "sc3_acme", role: "r1", app: "cw", html: $a}')"); code_is "$c" 403 "当社が外した App に所有者でない人が置けた" "$T/reg"; err_is "$T/reg" not_allowed
c=$(MAN "$T_ACC" '{"op":"delete","db":"sc3_acme","app":"doc"}'); code_is "$c" 200 "manage の主体(905)が消せない" "$T/man"
c=$(MANC '{"op":"delete","db":"sc3_acme","app":"one"}'); code_is "$c" 200 "当社の署名で消せない" "$T/man"
[ "$(S dleam_ledger "select withdrawn_by from ledger.screens where database = 'sc3_acme' and app = 'one' and version = 5")" = company ] || fail "当社の署名の delete の withdrawn_by"
# H7(H4r2 のゲートの P1-3):発行した role の鍵の delete は、app_access に manage の行がある時だけ 200(行が無ければ 403、版は外れない)
c=$(R3 "$(one rkdel "$(html rk 'select 1 as one')")"); code_is "$c" 200 "rkdel を置けない" "$T/reg"
c=$(MANK sc3_acme__r1 "$(pwof "$KR3")" sc3_acme '{"op":"delete","app":"rkdel"}'); code_is "$c" 403 "manage の行の無い発行した role の鍵で消せた" "$T/man"
[ "$(S dleam_ledger "select count(*) from ledger.screens where database = 'sc3_acme' and app = 'rkdel' and withdrawn_at is null")" = 1 ] || fail "断った role の鍵の delete で版が外れた"
grant sc3_acme rkdel key:sc3_acme__r1 manage
c=$(MANK sc3_acme__r1 "$(pwof "$KR3")" sc3_acme '{"op":"delete","app":"rkdel"}'); code_is "$c" 200 "manage の行のある発行した role の鍵で消せない" "$T/man"; jq -e '.withdrawn == 1' "$T/man" >/dev/null || fail "role の鍵の delete の応答: $(cat "$T/man")"
[ "$(S dleam_ledger "select withdrawn_by from ledger.screens where database = 'sc3_acme' and app = 'rkdel'")" = key:sc3_acme__r1 ] || fail "role の鍵で消した版の withdrawn_by: $(S dleam_ledger "select withdrawn_by from ledger.screens where database = 'sc3_acme' and app = 'rkdel'")"
grant sc3_acme rkdel key:sc3_acme__r1 none
ok "L11b 発行した role の鍵の delete(H7):app_access に manage の行がある時だけ 200(withdrawn_by key:<role>)、行が無ければ 403(版は残る)"
ok "L11 delete:delegate・アカウントの持ち主・当社の署名が消せる(他人は 403)。版は外れ(withdrawn_by)、段は designated、変更権・招きも外れ、置き場から消え、文は流れない。App の行と所有者は残り、置き直せるのは所有者だけ(他人は 403)。当社が外した App も同じ"

# L12 /screen/admin の drop の後に置き場の /delete {db}(database の全部と host の行)
c=$(reg_key sc4_acme "$OW4" sc4_acme "$(one four "$L1")"); code_is "$c" 200 "sc4_acme に置けない" "$T/reg"
[ -n "$(ls -A "$DS/objects/sc4_acme" 2>/dev/null)" ] || fail "sc4_acme が置き場に無い"
S postgres "drop database sc4_acme with (force)" >/dev/null
D0=$(jq -c 'select(.op == "delete" and .db == "sc4_acme" and (has("app") | not))' "$DS/calls.jsonl" | wc -l)
c=$(adm "$(jq -cn --argjson exp "$(($(now) + 60))" --arg r "$(openssl rand -hex 8)" '{op: "drop", dbs: ["sc4_acme"], exp: $exp, request_id: ("dr-" + $r)}')"); code_is "$c" 200 "drop できない"
[ "$(jq -c 'select(.op == "delete" and .db == "sc4_acme" and (has("app") | not))' "$DS/calls.jsonl" | wc -l)" = "$((D0 + 1))" ] || fail "drop の後に置き場の /delete {db} を打たない"
[ -z "$(find "$DS/objects/sc4_acme" -type f 2>/dev/null)" ] || fail "drop の後に置き場に残った"
touch "$DS/delete_down"
c=$(adm "$(jq -cn --argjson exp "$(($(now) + 60))" --arg r "$(openssl rand -hex 8)" '{op: "drop", dbs: ["sc4_acme"], exp: $exp, request_id: ("dr-" + $r)}')"); code_is "$c" 200 "置き場に届かない時に drop が落ちた(台帳は戻さない)"
rm -f "$DS/delete_down"
ok "L12 drop の後に置き場の /delete {db}(database の全部と host の行)。置き場に届かなくても drop は 200(台帳は戻さない)"

# ================= L13〜L18. r2(柏木のゲート 2 の P1 を鷹野が P0 として扱った巡)=================
# L13 P1-1:Jev が片に分けても見切れない画面(置く側の 400 too_large_for_review)と、切った答え(truncated: true の pass)は通さない。台帳・置き場は触らない
B13=$(lsnap sc3_acme nokeys); P13=$(ncalls put)
c=$(R3 "$(one tl "$(html w "$ADD")<!-- JEV-FAKE-TOO-LARGE -->")"); code_is "$c" 400 "片が多すぎる画面が置けた" "$T/reg"; err_is "$T/reg" too_large_for_review
jq -e '.screens == ["tl"] and (.message | test("split the screen, or move its images to an outside store"))' "$T/reg" >/dev/null || fail "too_large_for_review の中身: $(cat "$T/reg")"
c=$(R3 "$(one tr "$(html w "$ADD")<!-- JEV-FAKE-TRUNCATED -->")"); code_is "$c" 400 "truncated: true の pass が通った" "$T/reg"; err_is "$T/reg" too_large_for_review
jq -e '.screens == ["tr"]' "$T/reg" >/dev/null || fail "truncated の断りの中身: $(cat "$T/reg")"
[ "$(lsnap sc3_acme nokeys)" = "$B13" ] && [ "$(ncalls put)" = "$P13" ] || fail "見切れない画面で台帳か置き場が動いた"
ok "L13 r2 P1-1:片が多すぎる画面(置く側の 400)と切った答え(truncated: true の pass)は 400 too_large_for_review。台帳・置き場は触らない"

# L14 P1-2:客が版を消した App に置き直した後は、消す前の版を from_version・manage の versions・source で引けない(404 no_such_version)。
# 置き場の /delete が落ちて前の版の object が残っていても(台帳の版の始まりで断る)。H1a:置き直すのは App の所有者
L14A="$(html w "$ADD")<!-- lin a -->"; L14B="$(html w "$ADD")<!-- lin b -->"; L14C="$(html w "$ADD")<!-- lin c -->"
for h in "$L14A" "$L14B"; do c=$(reg_idp "$T_OWN" "$(screens_json --arg a "$h" '{db: "sc3_acme", role: "r1", app: "lin", html: $a}')"); code_is "$c" 200 "lin を置けない" "$T/reg"; done
touch "$DS/delete_down"
c=$(MAN "$T_OWN" '{"op":"delete","db":"sc3_acme","app":"lin"}'); code_is "$c" 200 "lin を消せない" "$T/man"
rm -f "$DS/delete_down"
[ -f "$DS/objects/sc3_acme/lin/$(sha_of "$L14A").html" ] || fail "L14 の前提:/delete が落ちて前の版の object が残る"
c=$(reg_idp "$T_OWN" "$(screens_json --arg a "$L14C" '{db: "sc3_acme", role: "r1", app: "lin", html: $a}')"); code_is "$c" 200 "版を消した App に所有者が置き直せない" "$T/reg"
jq -e '.version == 3' "$T/reg" >/dev/null || fail "lin の置き直した版: $(cat "$T/reg")"
c=$(reg_idp "$T_OWN" '{"db":"sc3_acme","role":"r1","app":"lin","from_version":1}'); code_is "$c" 404 "消す前の版に from_version で戻せた" "$T/reg"; err_is "$T/reg" no_such_version
c=$(reg_idp "$T_OWN" '{"db":"sc3_acme","role":"r1","app":"lin","from_version":null}'); code_is "$c" 404 "from_version null で消す前の版に戻せた" "$T/reg"; err_is "$T/reg" no_such_version
c=$(MAN "$T_OWN" '{"op":"versions","db":"sc3_acme","app":"lin"}'); code_is "$c" 200 "manage の主体が versions を読めない" "$T/man"
jq -e '[.versions[].version] == [3]' "$T/man" >/dev/null || fail "versions に消す前の版が出た: $(cat "$T/man")"
c=$(MAN "$T_OWN" '{"op":"source","db":"sc3_acme","app":"lin","version":1}'); code_is "$c" 404 "消す前の版の source を読めた" "$T/man"; err_is "$T/man" no_such_version
c=$(MAN "$T_OWN" '{"op":"source","db":"sc3_acme","app":"lin","version":3}'); code_is "$c" 200 "置き直した版の source を読めない" "$T/man"
ok "L14 r2 P1-2:版を消して置き直した App からは、消す前の版を from_version(番号・null)・versions・source で引けない(置き場に object が残っていても 404 no_such_version)"

# L15 P1-3:画面の消しの /delete は外した版の sha256 を名指す(prefix ごとに消さない)。同じ画面の他の object(同時に通った register の版)は残る
L15A="$(html w "$ADD")<!-- race a -->"
c=$(R3 "$(one race "$L15A")"); code_is "$c" 200 "race を置けない" "$T/reg"
OTHER=$(sha_of "racing register"); printf 'racing register' > "$DS/objects/sc3_acme/race/$OTHER.html"
c=$(MANK sc3_acme "$OW3" sc3_acme '{"op":"delete","app":"race"}'); code_is "$c" 200 "race を消せない" "$T/man"
jq -c 'select(.op == "delete" and .app == "race")' "$DS/calls.jsonl" | tail -n1 | jq -e --arg s "$(sha_of "$L15A")" '.sha256s == [$s]' >/dev/null || fail "画面の消しの /delete が sha256 を名指していない: $(jq -c 'select(.op == "delete")' "$DS/calls.jsonl" | tail -n1)"
[ ! -f "$DS/objects/sc3_acme/race/$(sha_of "$L15A").html" ] || fail "消した版の object が残った"
[ -f "$DS/objects/sc3_acme/race/$OTHER.html" ] || fail "名指していない object まで消えた"
ok "L15 r2 P1-3:画面の消しの /delete は外した版の sha256 だけを名指し、同じ画面の他の object は残す"

# L17 P1-5:versions は 403 が 404 より先(権限の無い人に、画面があるかを教えない)
c=$(MAN "$T_STR" '{"op":"versions","db":"sc3_acme","app":"nosuchscreen"}'); code_is "$c" 403 "他人に無い画面の versions で 404 を返した" "$T/man"; err_is "$T/man" not_allowed
c=$(MAN "$T_STR" '{"op":"versions","db":"sc3_acme","app":"race"}'); code_is "$c" 403 "他人に在る画面の versions で 403 でない" "$T/man"
c=$(MANC '{"op":"versions","db":"sc3_acme","app":"nosuchscreen"}'); code_is "$c" 404 "当社の署名で無い App の versions が 404 でない" "$T/man"; err_is "$T/man" no_such_app
ok "L17 r2 P1-5:versions は他人には在る名も無い名も 403、見てよい人にだけ無い名の 404"

# L18 P1-6:アカウント名が予約の一覧(app/worker/src/label.js の RESERVED と同じ)にある database は 400 no_host(認証の前)
for db in shop_paypal shop_line sc1_www; do
  c=$(reg_key "$db" whatever "$db" "$(one x "$L1")"); code_is "$c" 400 "予約のアカウント名の database $db に置けた" "$T/reg"; err_is "$T/reg" no_host
done
ok "L18 r2 P1-6:予約のアカウント名(paypal・line・www ほか)の database は 400 no_host"

echo "all passed (screen-front)"
