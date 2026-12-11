#!/usr/bin/env bash
# 段 screen-front の「直しを抜いた build で落ちること」(契約 2026-11-20_03 front 便の完了の条件)。
#
#   screen-front-mutants.sh [名の正規表現]     env: DLEAM_CI_PORT_BASE ほか(screen-front.sh と同じ)。cluster.sh up の後
#
# 守りを 1 つずつ抜いた src で erlang-shipment を作り直し、screen-front.sh を流して、落ちる(FAIL screen-front)ことを見る。
# 落ちなければ MISSED(その守りを試しが捉えていない)で、最後に非 0 で終わる。src は終わりに元へ戻して作り直す(落ちても trap で戻す)。
# 元の行が src にちょうど 1 回ある物だけを替える(元が変わって当たらなくなった壊し方は落とす)。
# 名が unit- で始まる物は、台を起こさず gleam test が落ちることを見る。
# 1 つの試しは数分(build + 台と前段の起こし直し + 落ちるまで)。
set -euo pipefail
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
front=$(cd "$here/../.." && pwd)
only=${1:-.}
ci=${DLEAM_CI_DIR:-$front/.ci}
logs=$ci/mutants; rm -rf "$logs"; mkdir -p "$logs"
backup=$ci/mutants-src; rm -rf "$backup"; mkdir -p "$backup"
infra=$(cd "$front/../infra" && pwd)
# infra の台本と DDL の壊し方も同じ表に置く(file は src からの相対 ../../infra/…)。戻すのは src の .erl と、下の infra の file
infra_files=(tenant-role.sh tenant-provision.sh tenant-move.sh lib.sh screen-key.sh screen-keys.sh ledger/dleam_ledger.sql ledger/dleam_ledger_reader.sql)
# unit- の壊しは gleam test が落ちることで caught と数える。dleam-app-check が無いと単体試験の検査の process の 2 本が(壊しと関係なく)落ちるので、先に求める
check_bin=${DLEAM_CHECK_BIN:-$front/../app/check/target/release/dleam-app-check}
[[ -x $check_bin ]] || { echo "FAIL: dleam-app-check が無い: $check_bin(app/check で cargo build --release --bin dleam-app-check。run.sh の screen-check-build)"; exit 1; }
cp "$front"/src/*.erl "$backup/"
for f in "${infra_files[@]}"; do mkdir -p "$backup/infra/$(dirname "$f")"; cp "$infra/$f" "$backup/infra/$f"; done
restore() { cp "$backup"/*.erl "$front/src/"; for f in "${infra_files[@]}"; do cp "$backup/infra/$f" "$infra/$f"; done; }
trap restore EXIT
scope=(systemd-run --user --scope -q -p MemoryMax=12G -p MemorySwapMax=0)

# 名@@ファイル@@元@@替え
mutants=(
  'h1a-statement-key-without-app@@dleam_screen_db.erl@@where st.database = $1 and st.app = $2 and st.fingerprint = $3 and s.withdrawn_at is null@@where st.database = $1 and st.fingerprint = $3 and s.withdrawn_at is null and $2 = $2'
  'idp-skips-binding-check@@dleam_idp_path.erl@@            false -> throw({err, {403, <<"not_bound">>, <<"your account is not bound to this role">>}});@@            false -> ok;'
  'private-lets-any-visitor-in@@dleam_screen.erl@@                        forbidden -> {deny, 403, <<"forbidden">>, <<"you may not view this app">>};@@                        forbidden -> {ok, rw, #{sub => Sub, name => claim_name(Claims)}};'
  'idp-allows-owner-role@@dleam_idp_path.erl@@            issued -> ok;@@            _ -> ok;'
  'rewrite-needs-no-right@@dleam_screen.erl@@        {ok, _, []} -> {error, <<"you do not manage it">>}@@        {ok, _, []} -> ok'
  'bind-without-owner-key@@dleam_screen.erl@@        Role =:= Db orelse fail(403, <<"owner_key_required">>, <<"bindings are written with the owner'"'"'s key">>),@@        true orelse fail(403, <<"owner_key_required">>, <<"bindings are written with the owner'"'"'s key">>),'
  # 柏木 front のゲート 2 の P2:鍵の道の role の食い違い・role の取り消しで結びを残す・前段の role の書き口・role の列の CHECK
  'role-mismatch-unchecked@@dleam_screen.erl@@                         _ -> fail(400, <<"role_mismatch">>,@@                         _ -> KeyRole; _ -> fail(400, <<"role_mismatch">>,'
  "role-delete-keeps-bindings@@../../infra/tenant-role.sh@@delete from ledger.bindings where database = :'db' and role = :'role';@@select 1;"
  'front-role-updates-any-column@@../../infra/ledger/dleam_ledger.sql@@GRANT UPDATE (superseded_at, withdrawn_at, withdrawn_by) ON ledger.screens@@GRANT UPDATE ON ledger.screens'
  'front-role-deletes-screens@@../../infra/ledger/dleam_ledger.sql@@    GRANT INSERT ON ledger.audit TO dleam_front_ledger;@@    GRANT INSERT ON ledger.audit TO dleam_front_ledger; GRANT DELETE ON ledger.screens TO dleam_front_ledger;'
  'bindings-role-not-tied-to-database@@../../infra/ledger/dleam_ledger.sql@@CONSTRAINT bindings_role_issued CHECK (starts_with(@@CONSTRAINT bindings_role_issued CHECK (true OR starts_with('
  'keys-role-not-tied-to-database@@../../infra/ledger/dleam_ledger.sql@@CONSTRAINT keys_role_of_database CHECK (role = database OR@@CONSTRAINT keys_role_of_database CHECK (true OR role = database OR'
  'screens-role-not-tied-to-database@@../../infra/ledger/dleam_ledger.sql@@CONSTRAINT screens_role_of_database CHECK (role = database OR@@CONSTRAINT screens_role_of_database CHECK (true OR role = database OR'
  'expired-request-accepted@@dleam_screen_sig.erl@@    if Exp =< NowSec -> {error, expired};@@    if false -> {error, expired};'
  'replay-accepted@@dleam_screen_sig.erl@@    ets:insert_new(?REPLAY, {Id, Exp}).@@    ets:insert(?REPLAY, {Id, Exp}), true.'
  'cache-never-invalidated@@dleam_screen_db.erl@@    catch ets:match_delete(?TAB, {{Db, '"'"'_'"'"'}, '"'"'_'"'"', '"'"'_'"'"'}),@@    ok,'
  'forget-not-sent-to-peers@@dleam_screen.erl@@      end, peer_fronts()),@@      end, []),'
  'key-put-keeps-old-key@@dleam_screen_db.erl@@"on conflict (database, role) do update set kid = excluded.kid, nonce = excluded.nonce, "@@"on conflict (database, role) do update set kid = ledger.keys.kid, nonce = ledger.keys.nonce, "'
  # 契約 2026-11-20_03 front2 便:持ち主の鍵の role(P1-12)・読む文は READ ONLY(P1-13)・rekey が 2 台の前段に読み直させる・移しの窓・回しで session を切る・
  # 消す時の台帳の掃除・暗号の鍵の配り
  'owner-key-builds-screen-as-owner@@dleam_screen.erl@@                         {ok, Other} when KeyRole =:= Db -> Other;@@                         {ok, Other} when KeyRole =:= Db -> KeyRole;'
  'issued-key-may-ask-other-role@@dleam_screen.erl@@                         {ok, Other} when KeyRole =:= Db -> Other;@@                         {ok, Other} -> Other;'
  'owner-key-role-class-unchecked@@dleam_screen.erl@@                _ -> fail(403, <<"role_not_allowed">>, <<"the owner'"'"'s key can build a screen only for a role issued for this database">>)@@                _ -> ok'
  'read-statement-not-read-only@@dleam_screen.erl@@                <<"read">> -> {some, <<"START TRANSACTION READ ONLY">>};@@                <<"read">> -> none;'
  'rekey-skips-peer-reload@@dleam_screen.erl@@            Peers = reload_peers(),@@            Peers = [],'
  'peer-reload-needs-primary@@dleam_screen_http.erl@@                <<"reload_keys">> -> local(Kind, Headers, Body, Json, Db, Opts);@@                <<"reload_keys">> -> routed(Kind, Path, Headers, Body, Json, Db, Opts);'
  'moving-not-guarded@@dleam_screen_db.erl@@        {ok, _, [_ | _]} -> throw({forbidden, moving})@@        {ok, _, [_ | _]} -> ok'
  # 柏木 front2 ゲート 2 r2 の P2:private 便の書き(/screen/access・/screen/password)も移しの窓の中は 503 moving。守りを 1 つずつ抜く
  $'access-writes-ignore-move-window@@dleam_screen_db.erl@@              guard_move(C, Db),\n              V = Fun(C),@@              V = Fun(C),'
  $'ticket-redeem-ignores-move-window@@dleam_screen_db.erl@@              guard_move(C, Db),\n              {ok, _, _, Rows} = dleam_ledger:must(\n                                   epgsql:equery(C, <<"update ledger.password_tickets@@              {ok, _, _, Rows} = dleam_ledger:must(\n                                   epgsql:equery(C, <<"update ledger.password_tickets'
  'access-moving-reported-as-unavailable@@dleam_screen.erl@@write_ok({error, _} = WriteErr) -> write_failed(WriteErr).@@write_ok({error, _}) -> fail(503, <<"unavailable">>, <<"the screen ledger could not be written">>).'
  'role-ops-ignore-move-window@@../../infra/lib.sh@@    0) die "$1 は移しの窓の中($reason)。$2 は断る(窓が閉じるか、移しを戻してから)";;@@    0) return 0;;'
  'screen-key-ignores-move-window@@../../infra/screen-key.sh@@      refuse_in_move_window "$db" "前段の預かる鍵の $cmd" ) || exit 1@@      true ) || exit 1'
  'provision-ignores-move-window@@../../infra/tenant-provision.sh@@[ "$db_existed" != 1 ] || refuse_in_move_window "$name" "払い出しの打ち直し・password の付け替え"@@true'
  'delete-all-keeps-front-rows@@../../infra/tenant-role.sh@@  ledger_forget_database "$db"@@  true'
  $'delete-all-keeps-app-access-and-tickets@@../../infra/tenant-role.sh@@delete from ledger.app_access where database = :\'db\';\ndelete from ledger.app_access_revs where database = :\'db\';\ndelete from ledger.password_tickets where database = :\'db\';\n@@'
  'provision-ignores-stale-ledger-rows@@../../infra/tenant-provision.sh@@  [ "$stale" = 0 ] || die@@  true || die'
  'rotate-keeps-old-sessions@@../../infra/tenant-role.sh@@  kill_old_backends "$role" "$cutoff" || die@@  true || die'
  'owner-rotate-keeps-old-sessions@@../../infra/tenant-provision.sh@@  kill_old_backends "$name" "$rotate_cutoff" &&@@  true &&'
  'kid-not-derived-from-key@@../../infra/screen-keys.sh@@kid_of() { printf '"'"'k%s'"'"' "$(printf '"'"'%s'"'"' "$1" | base64 -d | sha256sum | cut -c1-12)"; }@@kid_of() { printf '"'"'k1'"'"'; }'
  'install-accepts-bad-file@@../../infra/screen-keys.sh@@ || die "$src の形が違う(1 行 1 本 <kid> <base64 の 32 byte>)"@@ || true'
  'install-accepts-short-key@@../../infra/screen-keys.sh@@ || die "$src の鍵 $k が 32 byte でない"; done < "$src"@@ || true; done < "$src"'
  'peer-reload-ignores-other-keys@@dleam_screen.erl@@                                          #{<<"kids">> := Mine} -> ok;@@                                          #{<<"kids">> := _} -> ok;'
  # 契約 2026-11-20_03 deploy-a 便:段 1〜8(no_host・unchanged・Jev の飛ばし・当社が外した中身・Jev の block・置き場の落ち・dry_run)・
  # unchanged の前の書き替えの確かめ・/screen/manage(rename は変更権の人も・delete が見せ方を外す)・客が消した名は次の人の物・drop の後の置き場の消し・
  # viewer の label の等しさ(unit-)・withdrawn_by の GRANT
  'deploy-no-host-unchecked@@dleam_screen.erl@@    host_form(auth_db(Auth, Json)),@@    _ = auth_db(Auth, Json),'
  'deploy-unchanged-not-detected@@dleam_screen.erl@@        [#{bundle_sha256 := Sha, role := Role, version := CV} | _] ->@@        [#{bundle_sha256 := Sha, role := Role, version := CV} | _] when CV < 0 ->'
  'deploy-jev-never-skipped@@dleam_screen.erl@@jev => case Seen of true -> skipped; false -> passed end}@@jev => case Seen of true -> passed; false -> passed end}'
  'deploy-withdrawn-content-allowed@@dleam_screen.erl@@    case dleam_screen_db:company_withdrawn(Db, Sha) of@@    case begin _ = dleam_screen_db:company_withdrawn(Db, Sha), false end of'
  'deploy-jev-block-ignored@@dleam_screen.erl@@            Blocked = [V || #{verdict := <<"block">>} = V <- Verdicts],@@            Blocked = [V || #{verdict := <<"never">>} = V <- Verdicts],'
  'deploy-store-failure-ignored@@dleam_screen.erl@@        {error, _} -> fail(503, <<"store_unavailable">>, <<"the screen store could not be written; nothing was registered">>)@@        {error, _} -> ok'
  'deploy-dry-run-writes@@dleam_screen.erl@@            DryRun andalso throw(@@            (DryRun andalso false) andalso throw('
  $'deploy-unchanged-skips-rewrite-check@@dleam_screen.erl@@    rewrite_allowed(Db, Name, Principal),\n    {ok, Versions} = ledger_ok(dleam_screen_db:versions_of(Db, Name)),\n    Base =@@    {ok, Versions} = ledger_ok(dleam_screen_db:versions_of(Db, Name)),\n    Base ='
  $'manage-delete-keeps-level@@dleam_screen_db.erl@@              clear_app(C, Db, App, Actor),\n              audit(C, Db, App, null, {Actor, <<>>, <<"screen_delete">>@@              audit(C, Db, App, null, {Actor, <<>>, <<"screen_delete">>'
  'drop-keeps-store@@dleam_screen.erl@@                                     {ok, _} = Dropped -> store_forget(Db, undefined), Dropped;@@                                     {ok, _} = Dropped -> Dropped;'
  'unit-viewer-audience-prefix@@dleam_idp_path.erl@@    case Label =:= binary:replace(Db, <<"_">>, <<"-">>, [global]) andalso byte_size(Label) + byte_size(Suffix) =< 63@@    case binary:longest_common_prefix([Label, binary:replace(Db, <<"_">>, <<"-">>, [global])]) =:= byte_size(binary:replace(Db, <<"_">>, <<"-">>, [global])) andalso byte_size(Label) + byte_size(Suffix) =< 63'
  'ledger-withdrawn-by-not-granted@@../../infra/ledger/dleam_ledger.sql@@GRANT UPDATE (superseded_at, withdrawn_at, withdrawn_by) ON ledger.screens@@GRANT UPDATE (superseded_at, withdrawn_at) ON ledger.screens'
  # private 便:見る人の token(typ・宛先・host・寿命・主体の出どころ)・Dleam Access の認可・password の券
  'viewer-typ-not-checked@@dleam_idp_token.erl@@    maps:get(<<"typ">>, Header, undefined) =:= Typ orelse throw({refuse, typ}),@@    true orelse throw({refuse, typ}),'
  'viewer-aud-not-checked@@dleam_idp_token.erl@@    maps:get(<<"aud">>, Payload, undefined) =:= maps:get(aud, Opts) orelse throw({refuse, aud}),@@    true orelse throw({refuse, aud}),'
  'viewer-lifetime-unbounded@@dleam_idp_token.erl@@    Exp - Iat =< MaxLife andalso Iat =< Exp orelse throw({refuse, lifetime}),@@    Iat =< Exp orelse throw({refuse, lifetime}),'
  'viewer-host-not-tied-to-database@@dleam_idp_path.erl@@    case Label =:= binary:replace(Db, <<"_">>, <<"-">>, [global]) andalso byte_size(Label) + byte_size(Suffix) =< 63@@    case byte_size(Label) >= 1 andalso byte_size(Label) + byte_size(Suffix) =< 63'
  'private-visitor-id-from-worker@@dleam_screen.erl@@                    {Mode, Visitor#{id := Sub, name := Name, kind := <<"signed_in">>}};@@                    {Mode, Visitor};'
  'access-key-any-role@@dleam_screen.erl@@    Role =:= Db orelse fail(403, <<"owner_key_required">>, <<"Dleam Access with a key needs the owner'"'"'s key">>),@@    true orelse fail(403, <<"owner_key_required">>, <<"Dleam Access with a key needs the owner'"'"'s key">>),'
  'ticket-reusable@@dleam_screen_db.erl@@"where hash = $1 and database = $2 and app = $3 and used_at is null and expires_at > now() returning app">>,@@"where hash = $1 and database = $2 and app = $3 and expires_at > now() returning app">>,'
  'ticket-ignores-expiry@@dleam_screen_db.erl@@"where hash = $1 and database = $2 and app = $3 and used_at is null and expires_at > now() returning app">>,@@"where hash = $1 and database = $2 and app = $3 and used_at is null returning app">>,'
  'old-ticket-survives-reissue@@dleam_screen_db.erl@@"delete from ledger.password_tickets where database = $1 and app = $2 and used_at is null">>, [Db, App])),@@"delete from ledger.password_tickets where database = $1 and app = $2 and used_at is null and false">>, [Db, App])),'
  'weak-password-hash-accepted@@dleam_screen.erl@@<<"^pbkdf2-sha256\\$100000\\$[A-Za-z0-9_-]{16,64}\\$[A-Za-z0-9_-]{43}$">>@@<<"^pbkdf2-sha256\\$[0-9]{1,6}\\$[A-Za-z0-9_-]{16,64}\\$[A-Za-z0-9_-]{43}$">>'
  # 閉じ終えるまで closing に数えない(閉じ終えていない接続が database の数から抜け、PG の backend が残る間に新しい接続を開く)+ 53300 の借り直しを 0 回に。
  # 前の形(C4 より前)は monitor の DOWN を 500 ms 待つ形だった。今は closing の数えと dleam_exec の打ち直し(CONN_RETRIES)が同じ守り(契約 2026-12-01_09 便 C10)
  'pool-close-not-awaited-no-retry@@dleam_pool.erl@@        true -> St#{closing := Closing#{Conn => true}};@@        true -> St;@@dleam_exec.erl@@-define(CONN_RETRIES, 6).@@-define(CONN_RETRIES, 0).'
  # 契約 2026-11-20_03 keys 便:鍵の預かり(次の鍵を並べて持ち、28P01 で次へ移る)・止め・台帳の掃除・結びの外し・移し先の縛り
  'keys-next-never-promoted@@dleam_screen_db.erl@@"where database = $1 and role = $2 and next_ciphertext = $3">>, [Db, Role, NextCt])),@@"where database = $1 and role = $2 and next_ciphertext = $3 and false">>, [Db, Role, NextCt])),'
  'keys-no-fallback-to-next@@dleam_screen.erl@@        {error, {front, _, _}} = Refused -> try_next(Db, Role, F, Refused);@@        {error, {front, _, _}} = Refused -> Refused;'
  'keys-next-not-checked-against-pg@@dleam_screen.erl@@                    case dleam_exec:with_conn(Db, Role, Next, fun(_) -> ok end) of@@                    case ok of'
  $'keys-put-next-overwrites-current@@dleam_screen_db.erl@@              case Rows of\n                  [] ->\n                      put_key(@@              case [] of\n                  [] ->\n                      put_key('
  'keys-put-next-company-allowed@@dleam_screen.erl@@    Scope =:= owner orelse fail(403, <<"owner_key_required">>, <<"put_next needs the owner'"'"'s key">>),@@    true orelse fail(403, <<"owner_key_required">>, <<"put_next needs the owner'"'"'s key">>),'
  'keys-put-next-any-role@@dleam_screen.erl@@        denied -> fail(403, <<"role_not_allowed">>, <<"put_next takes the owner role or a role issued for this database (in the ledger)">>)@@        denied -> ok'
  'keys-auth-needs-no-owner-key@@dleam_screen.erl@@    Role =:= Db orelse fail(403, <<"owner_key_required">>, <<"/screen/keys needs the owner'"'"'s key (or the company'"'"'s signature for delete and status)">>),@@    true orelse fail(403, <<"owner_key_required">>, <<"/screen/keys needs the owner'"'"'s key (or the company'"'"'s signature for delete and status)">>),'
  $'keys-auth-skips-scram@@dleam_screen.erl@@    case dleam_exec:with_conn(Db, Role, Password, fun(_) -> ok end) of\n        ok -> ok;\n        {error, {front, Message, _}} -> fail(401, <<"bad_key">>, Message);\n        {error, {postgres, _}} -> fail(401, <<"bad_key">>, <<"the key was refused by Postgres">>);\n        {error, busy} -> fail(503, <<"busy">>, <<"the database is busy; retry">>);\n        {error, _} -> fail(503, <<"unavailable">>, <<"the database could not be reached">>)\n    end,\n    {Db, <<"key:", Role/binary>>, owner, Password};@@    {Db, <<"key:", Role/binary>>, owner, Password};'
  'keys-signature-purpose-shared-with-admin@@dleam_screen.erl@@    case dleam_screen_sig:verify(company_keys, <<"screen-keys">>, {Sig, Raw}) of@@    case dleam_screen_sig:verify(company_keys, <<"screen-admin">>, {Sig, Raw}) of'
  $'keys-status-leaks-nothing-but-delete-removes-bindings@@dleam_screen_db.erl@@              {ok, K} = dleam_ledger:must(epgsql:equery(C, <<"delete from ledger.keys where database = $1 and role = $2">>, [Db, Role])),\n              audit(C, Db, null, null, {Actor, <<>>, <<"key_delete">>, #{role => Role, keys => K, via => <<"keys">>}}),@@              {ok, K} = dleam_ledger:must(epgsql:equery(C, <<"delete from ledger.keys where database = $1 and role = $2">>, [Db, Role])),\n              dleam_ledger:must(epgsql:equery(C, <<"delete from ledger.bindings where database = $1 and role = $2">>, [Db, Role])),\n              audit(C, Db, null, null, {Actor, <<>>, <<"key_delete">>, #{role => Role, keys => K, via => <<"keys">>}}),'
  $'keys-register-always-clears-next@@dleam_screen.erl@@key_mode(Db, Role, Password) ->@@key_mode(_Db, _Role, _Password) -> clear_next;\nkey_mode(Db, Role, Password) ->'
  'keys-script-put-keeps-next@@dleam_screen_db.erl@@    R = dleam_ledger:tx(fun(C) -> guard_move(C, Db), put_key(C, Db, Role, Kid, Nonce, Ct, Actor, clear_next), ok end),@@    R = dleam_ledger:tx(fun(C) -> guard_move(C, Db), put_key(C, Db, Role, Kid, Nonce, Ct, Actor, keep_next), ok end),'
  'keys-rekey-skips-next@@dleam_screen.erl@@                    {ok, NextRows} = case dleam_screen_db:all_next_keys() of@@                    {ok, NextRows} = case {ok, []} of'
  'keys-describe-no-fallback-for-stored@@dleam_screen.erl@@                 true -> stored(Db, Role, Password, Conn);@@                 true -> Conn(Password);'
  $'keys-suspended-run-allowed@@dleam_screen.erl@@    Role = maps:get(role, Stmt),\n    check_not_suspended(Db),@@    Role = maps:get(role, Stmt),'
  $'keys-suspended-register-allowed@@dleam_screen.erl@@    {Db, Role, Principal, _IsOwnerKey, Password, KeyPut, TokenClient} = authenticate(Auth, Json),\n    check_not_suspended(Db),@@    {Db, Role, Principal, _IsOwnerKey, Password, KeyPut, TokenClient} = authenticate(Auth, Json),'
  'keys-meta-ignores-suspended@@dleam_screen.erl@@        #{reason := SuspendedReason} -> throw({http, 200, #{ok => true, db => Db, suspended => true, reason => SuspendedReason}});@@        #{reason := _} -> ok;'
  'keys-suspend-not-idempotent@@dleam_screen_db.erl@@"on conflict (database) do nothing">>, [Db, Reason, Actor])),@@"on conflict (database) do update set suspended_at = now()">>, [Db, Reason, Actor])),'
  $'keys-suspend-deletes-screens@@dleam_screen_db.erl@@              N > 0 andalso audit(C, Db, null, null, {Actor, <<>>, <<"suspend">>, #{reason => Reason}}),@@              N > 0 andalso audit(C, Db, null, null, {Actor, <<>>, <<"suspend">>, #{reason => Reason}}),\n              dleam_ledger:must(epgsql:equery(C, <<"update ledger.screens set withdrawn_at = now() where database = $1">>, [Db])),'
  'keys-resume-keeps-mark@@dleam_screen_db.erl@@              {ok, N} = dleam_ledger:must(epgsql:equery(C, <<"delete from ledger.suspended where database = $1">>, [Db])),@@              {ok, N} = dleam_ledger:must(epgsql:equery(C, <<"delete from ledger.suspended where database = $1 and false">>, [Db])),'
  "keys-drop-keeps-apps@@../../infra/ledger/dleam_ledger.sql@@  DELETE FROM ledger.apps WHERE database = p_database;             GET DIAGNOSTICS c = ROW_COUNT; n := n || jsonb_build_object('apps', c);@@  GET DIAGNOSTICS c = ROW_COUNT; n := n || jsonb_build_object('apps', 1);"
  "keys-drop-keeps-keys@@../../infra/ledger/dleam_ledger.sql@@  DELETE FROM ledger.keys WHERE database = p_database;             GET DIAGNOSTICS c = ROW_COUNT; n := n || jsonb_build_object('keys', c);@@  GET DIAGNOSTICS c = ROW_COUNT; n := n || jsonb_build_object('keys', 0);"
  "keys-drop-keeps-suspended@@../../infra/ledger/dleam_ledger.sql@@  DELETE FROM ledger.suspended WHERE database = p_database;        GET DIAGNOSTICS c = ROW_COUNT; n := n || jsonb_build_object('suspended', c);@@  GET DIAGNOSTICS c = ROW_COUNT; n := n || jsonb_build_object('suspended', 0);"
  $'keys-drop-deletes-audit@@../../infra/ledger/dleam_ledger.sql@@  DELETE FROM ledger.password_tickets WHERE database = p_database; GET DIAGNOSTICS c = ROW_COUNT; n := n || jsonb_build_object(\'password_tickets\', c);@@  DELETE FROM ledger.password_tickets WHERE database = p_database; GET DIAGNOSTICS c = ROW_COUNT; n := n || jsonb_build_object(\'password_tickets\', c);\n  DELETE FROM ledger.audit WHERE database = p_database;'
  $'keys-drop-ignores-move-window@@dleam_screen_db.erl@@              guard_move(C, Db),\n              {ok, _, [{Counts}]} = dleam_ledger:must(epgsql:equery(C, <<"select ledger.drop_database(@@              {ok, _, [{Counts}]} = dleam_ledger:must(epgsql:equery(C, <<"select ledger.drop_database('
  $'keys-next-put-ignores-move-window@@dleam_screen_db.erl@@              guard_move(C, Db),\n              {ok, _, Rows} = dleam_ledger:must(epgsql:equery(C, <<"select 1 from ledger.keys@@              {ok, _, Rows} = dleam_ledger:must(epgsql:equery(C, <<"select 1 from ledger.keys'
  'keys-front-role-deletes-apps@@../../infra/ledger/dleam_ledger.sql@@    GRANT EXECUTE ON FUNCTION ledger.drop_database(text) TO dleam_front_ledger;@@    GRANT EXECUTE ON FUNCTION ledger.drop_database(text) TO dleam_front_ledger; GRANT DELETE ON ledger.apps TO dleam_front_ledger;'
  'keys-bind-company-may-bind@@dleam_screen.erl@@            Op when Op =:= <<"unbind">>; Op =:= <<"list">> -> signed_once(Json), bind_do(Db, <<"company">>, Json, false);@@            Op when Op =:= <<"unbind">>; Op =:= <<"list">>; Op =:= <<"bind">> -> bind_do(Db, <<"company">>, Json, false);'
  'keys-unbind-company-needs-issued-role@@dleam_screen.erl@@            Op when Op =:= <<"unbind">>; Op =:= <<"list">> -> signed_once(Json), bind_do(Db, <<"company">>, Json, false);@@            Op when Op =:= <<"unbind">>; Op =:= <<"list">> -> signed_once(Json), bind_do(Db, <<"company">>, Json, true);'
  'keys-admin-dbs-routed-nowhere@@dleam_screen_http.erl@@        {undefined, [Db | _]} when is_binary(Db) -> valid(Db);@@        {undefined, [Db | _]} when false andalso is_binary(Db) -> valid(Db);'
  # meter 便:/screen の要求が meter.request の行(DU に数える)になる。行を書き終えない・画面の名と指紋を足さない
  'screen-meter-row-never-finished@@dleam_screen_http.erl@@    _ = dleam_meter:finish(Status, Result, Sqlstate, LimitHit, byte_size(Bin), case Status of 200 -> [byte_size(Bin)]; _ -> [] end),@@    _ = {Result, Sqlstate, LimitHit},'
  'screen-meter-row-without-screen-name@@dleam_screen.erl@@    dleam_meter:screen(App, Sha),@@    ok,'
  # 契約 2026-11-20_03 keys2 便:drop はまだある database を断る(P1-2)・dbs は自分のクラスタの database だけを書く(P1-1。unit- は gleam test が落ちること)・
  # 当社の署名の口は request_id を 1 度きりにする(P1-6)
  "keys2-drop-live-database@@../../infra/ledger/dleam_ledger.sql@@  IF EXISTS (SELECT 1 FROM pg_catalog.pg_database WHERE datname = p_database) THEN@@  IF false AND EXISTS (SELECT 1 FROM pg_catalog.pg_database WHERE datname = p_database) THEN"
  'keys2-database-exists-is-503@@dleam_screen.erl@@entry_error({pg, <<"55006">>, _}) -> <<"database_exists">>;@@entry_error({pg, <<"55006">>, _}) -> <<"unavailable">>;'
  $'keys2-signed-once-off@@dleam_screen.erl@@signed_once(Json) ->@@signed_once(_Json) -> ok;\nsigned_once(Json) ->'
  $'keys2-admin-resume-replayable@@dleam_screen.erl@@                signed_once(Json),\n                each_db(Dbs, http, fun(Db) -> dleam_screen_db:resume(Db, <<"company">>) end);@@                each_db(Dbs, http, fun(Db) -> dleam_screen_db:resume(Db, <<"company">>) end);'
  $'keys2-admin-suspend-replayable@@dleam_screen.erl@@                signed_once(Json),\n                each_db(Dbs, http, fun(Db) -> dleam_screen_db:suspend(Db, <<"plan">>, <<"company">>) end);@@                each_db(Dbs, http, fun(Db) -> dleam_screen_db:suspend(Db, <<"plan">>, <<"company">>) end);'
  $'keys2-admin-drop-replayable@@dleam_screen.erl@@                signed_once(Json),\n                %% 台帳を消した@@                %% 台帳を消した'
  'keys2-keys-signature-replayable@@dleam_screen.erl@@    lists:member(maps:get(<<"op">>, Json, undefined), [<<"delete">>, <<"status">>]) andalso signed_once(Json),@@    ok,'
  'keys2-bind-signature-replayable@@dleam_screen.erl@@            Op when Op =:= <<"unbind">>; Op =:= <<"list">> -> signed_once(Json), bind_do(Db, <<"company">>, Json, false);@@            Op when Op =:= <<"unbind">>; Op =:= <<"list">> -> bind_do(Db, <<"company">>, Json, false);'
  'unit-keys2-dbs-ignores-route@@dleam_screen.erl@@    case dleam_route:admit(Db, Deadline, Kind) of@@    case {owned, none} of'
  'unit-keys2-other-cluster-written@@dleam_screen.erl@@        {moved, _, _, _} -> {error, other_cluster};@@        {moved, _, _, _} -> Fun(Db);'
  'unit-keys2-other-cluster-dropped-from-response@@dleam_screen.erl@@    Entries = [Entry(R) || R <- Results],@@    Entries = [Entry(R) || {_, {ok, _}} = R <- Results],'
  'unit-keys2-moving-hidden-by-other-cluster@@dleam_screen.erl@@            case [K || K <- [<<"moving">>, <<"unavailable">>, <<"database_exists">>, <<"other_cluster">>], Has(K)] of@@            case [K || K <- [<<"other_cluster">>, <<"database_exists">>, <<"unavailable">>, <<"moving">>], Has(K)] of'
  # 便 Td:消しの柵(`fence.to` が null)の下の台帳の drop だけ通す。見分けを外して全部の drop を通す・全部の drop を待たせる・drop の種を http に戻す
  'unit-td-drop-passes-every-fence@@dleam_route.erl@@    case Kind =:= drop andalso release_fence(Db) of@@    case Kind =:= drop of'
  'unit-td-drop-waits-on-release-fence@@dleam_route.erl@@    case Kind =:= drop andalso release_fence(Db) of@@    case false andalso release_fence(Db) of'
  'unit-td-screen-drop-as-http@@dleam_screen.erl@@                each_db(Dbs, drop, fun(Db) ->@@                each_db(Dbs, http, fun(Db) ->'
  'unit-td-http-gate-drop-as-http@@dleam_screen_http.erl@@admit_kind(admin, #{<<"op">> := <<"drop">>}) -> drop;@@admit_kind(admin, #{<<"op">> := <<"drop">>}) -> http;'
  'unit-td-http-gate-every-admin-as-drop@@dleam_screen_http.erl@@admit_kind(admin, #{<<"op">> := <<"drop">>}) -> drop;@@admit_kind(admin, _) -> drop;'
  'unit-td-client-passes-release-fence@@dleam_route.erl@@    case Kind =:= drop andalso release_fence(Db) of@@    case release_fence(Db) of'
  'unit-td-screen-suspend-as-drop@@dleam_screen.erl@@                each_db(Dbs, http, fun(Db) -> dleam_screen_db:suspend(Db, <<"plan">>, <<"company">>) end);@@                each_db(Dbs, drop, fun(Db) -> dleam_screen_db:suspend(Db, <<"plan">>, <<"company">>) end);'
  'unit-td-screen-resume-as-drop@@dleam_screen.erl@@                each_db(Dbs, http, fun(Db) -> dleam_screen_db:resume(Db, <<"company">>) end);@@                each_db(Dbs, drop, fun(Db) -> dleam_screen_db:resume(Db, <<"company">>) end);'
  # 契約 2026-11-20_03 deploy-a 便 r2(柏木のゲート 2 の P1-1〜6 を鷹野が P0 として扱った巡)
  'r2-truncated-pass-accepted@@dleam_screen.erl@@                Cut -> too_large_for_review(Cut)@@                _Cut -> ok'
  'r2-too-large-is-503@@dleam_screen.erl@@        {error, {too_large, Names}} -> too_large_for_review(Names);@@        {error, {too_large, _Names}} -> fail(503, <<"jev_unavailable">>, <<"x">>);'
  'r2-versions-of-previous-owner@@dleam_screen_db.erl@@             "and version > coalesce((select max(w.version)@@             "and version > -1 + 0 * coalesce((select max(w.version)'
  'r2-version-row-of-previous-owner@@dleam_screen_db.erl@@             "and $3 > coalesce((select max(w.version)@@             "and $3 > -1 + 0 * coalesce((select max(w.version)'
  'r2-unchanged-not-put@@dleam_screen.erl@@            [store(Db, P) || P <- Plans],@@            [store(Db, P) || P <- Changed],'
  'r2-forget-names-nothing@@dleam_screen.erl@@    store_forget(Db, {App, Shas -- Live}).@@    _ = {Shas, Live}, store_forget(Db, {App, []}).'
  'r2-versions-404-before-403@@dleam_screen.erl@@    (visible_fun(Db, Principal, Scope))(Row0) =/= none orelse@@    maps:is_key(none, Row0) andalso fail(404, <<"no_such_screen">>, <<"no such screen">>), (visible_fun(Db, Principal, Scope))(Row0) =/= none orelse'
  'r2-reserved-slug-unchecked@@dleam_screen.erl@@            lists:member(Slug, ?RESERVED_SLUGS) andalso@@            _ = ?RESERVED_SLUGS, false andalso lists:member(Slug, []) andalso'
  # 契約 2026-12-02_01 H1a:1 App = 1 画面、台帳の鍵を (database, app) へ。別の App の版で流す(上の h1a-statement-key-without-app)・無い App・label の形の外・app_drop・app_put の再送
  $'h1a-register-on-missing-app@@dleam_screen.erl@@    app_exists(Db, maps:get(name, Req)),\n@@@@dleam_screen_db.erl@@                [] -> throw({forbidden, {App, no_such_app}})@@                [] -> <<"key:nobody">>'
  $'h1a-run-missing-app-is-409@@dleam_screen.erl@@        [] ->\n            app_exists(Db, App),\n            fail(409,@@        [] ->\n            fail(409,'
  'h1a-app-label-form-loose@@dleam_screen.erl@@-define(APP_RE, <<"^[a-z][a-z0-9]{0,19}$">>).@@-define(APP_RE, <<"^[a-z0-9][a-z0-9-]{0,62}$">>).'
  "h1a-ddl-app-label-loose@@../../infra/ledger/dleam_ledger.sql@@  CONSTRAINT apps_app_form CHECK (app ~ '^[a-z][a-z0-9]{0,19}$'),@@  CONSTRAINT apps_app_form CHECK (true OR app ~ '^[a-z][a-z0-9]{0,19}$'),"
  "h1a-app-drop-keeps-app@@../../infra/ledger/dleam_ledger.sql@@  DELETE FROM ledger.apps WHERE database = p_database AND app = p_app;             GET DIAGNOSTICS c = ROW_COUNT; n := n || jsonb_build_object('apps', c);@@  GET DIAGNOSTICS c = ROW_COUNT; n := n || jsonb_build_object('apps', 1);"
  $'h1a-app-put-replayable@@dleam_screen.erl@@                signed_once(Json),\n                one_db(Db, fun(D) -> dleam_screen_db:app_put(@@                one_db(Db, fun(D) -> dleam_screen_db:app_put('
  # 契約 2026-12-02_01 H1b:前段の判定を console の写し ledger.app_access だけに。brief の 5 つ(結びだけで designated を見る・use の人が置く・古い rev で置き替える・
  # 署名の無い置き替え・app_access に無い人が合言葉の券を取る)と、同じ rev の違う中身・request_id・前段の role の書き口・app_drop が rev の高さを消す・移しの窓
  'h1b-binding-lets-viewer-in@@dleam_screen.erl@@        none -> forbidden;@@        none -> case dleam_screen_db:bound_roles(Db, <<"https://idp.test">>, Sub) of [_ | _] -> {ok, rw}; _ -> forbidden end;'
  $'h1b-use-may-put@@dleam_screen.erl@@        manage -> ok;\n        _ -> fail(403, <<"not_allowed">>, iolist_to_binary(io_lib:format("you may not rewrite the app ~ts (you do not manage it)", [App])))@@        manage -> ok;\n        use -> ok;\n        _ -> fail(403, <<"not_allowed">>, iolist_to_binary(io_lib:format("you may not rewrite the app ~ts (you do not manage it)", [App])))@@dleam_screen.erl@@and principal = $3 and perm = \'manage\'">>,@@and principal = $3">>,'
  'h1b-stale-rev-replaces@@dleam_screen_db.erl@@                  Rev < Cur -> throw({forbidden, {stale_rev, Cur}});@@                  Rev < -1 -> throw({forbidden, {stale_rev, Cur}});'
  $'h1b-replace-signature-unchecked@@dleam_screen.erl@@admin_signed(Raw, Sig) ->\n    try\n        case dleam_screen_sig:verify(company_keys, <<"screen-admin">>, {Sig, Raw}) of\n            ok -> ok;\n            {error, _} -> fail(401, <<"bad_signature">>, <<"the signature is not valid">>)@@admin_signed(Raw, Sig) ->\n    try\n        case dleam_screen_sig:verify(company_keys, <<"screen-admin">>, {Sig, Raw}) of\n            ok -> ok;\n            {error, _} -> case binary:match(Raw, <<"app_access_replace">>) of nomatch -> fail(401, <<"bad_signature">>, <<"the signature is not valid">>); _ -> ok end@@dleam_screen_http.erl@@                 undefined -> dleam_screen:admin_token(default(h(Headers, <<"dleam-admin-token">>)), Body, Internal);@@                 undefined -> case binary:match(Body, <<"app_access_replace">>) of nomatch -> dleam_screen:admin_token(default(h(Headers, <<"dleam-admin-token">>)), Body, Internal); _ -> dleam_screen:admin_signed(Body, <<"c1.x">>) end;'
  'h1b-ticket-without-manage@@dleam_screen.erl@@    authority(Db, App, Principal) =:= manage orelse fail(403, <<"not_allowed">>, <<"you may not change who can see this app (you do not manage it)">>),@@    (authority(Db, App, Principal) =:= manage orelse maps:get(<<"level">>, Json, x) =:= <<"password">>) orelse fail(403, <<"not_allowed">>, <<"you may not change who can see this app (you do not manage it)">>),'
  'h1b-same-rev-any-content@@dleam_screen_db.erl@@                      lists:sort(Have) =:= lists:sort(Want) orelse throw({forbidden, {rev_conflict, Cur}}),@@                      _ = Have, true orelse throw({forbidden, {rev_conflict, Cur}}),'
  $'h1b-replace-without-request-id@@dleam_screen.erl@@                Entries = access_entries(maps:get(<<"entries">>, Json, undefined)),\n                signed_once(Json),@@                Entries = access_entries(maps:get(<<"entries">>, Json, undefined)),'
  'h1b-front-role-updates-app-access@@../../infra/ledger/dleam_ledger.sql@@    GRANT INSERT, DELETE ON ledger.app_access TO dleam_front_ledger;@@    GRANT INSERT, UPDATE, DELETE ON ledger.app_access TO dleam_front_ledger;'
  $'h1b-app-drop-drops-rev-height@@../../infra/ledger/dleam_ledger.sql@@  DELETE FROM ledger.app_access WHERE database = p_database AND app = p_app;@@  DELETE FROM ledger.app_access_revs WHERE database = p_database AND app = p_app;\n  DELETE FROM ledger.app_access WHERE database = p_database AND app = p_app;'
  $'h1b-replace-ignores-move-window@@dleam_screen_db.erl@@              guard_move(C, Db),\n              {ok, _, AppRows} = dleam_ledger:must(epgsql:equery(C, <<"select 1 from ledger.apps where database = $1 and app = $2 for update">>, [Db, App])),\n              AppRows =/= [] orelse throw({forbidden, no_such_app}),\n              {ok, _, RevRows}@@              {ok, _, AppRows} = dleam_ledger:must(epgsql:equery(C, <<"select 1 from ledger.apps where database = $1 and app = $2 for update">>, [Db, App])),\n              AppRows =/= [] orelse throw({forbidden, no_such_app}),\n              {ok, _, RevRows}'
  # 便 H7:預けない role の鍵を鍵の道で預かる(H6br2 の P1-2 の前の形)。写しを 5 秒より長く持つ壊し(TTL 9 秒)は F5b で落ちない ──
  # b に着いた /screen は primary の a へ回り、a の写しは app_access_replace で捨てるので、b の写しの長さは外しの遅れに効かない(遅れは 0、H7 の台で 200 ms)
  'h7-deposit-any-role@@dleam_screen.erl@@            KeyRow = case KeyPut andalso deposit_kept(Db, Role) of@@            KeyRow = case KeyPut of'
  # 便 H7:見る人の宛先の label を App の host と照らさない(別の org・別の App の host の token が通る)
  'h7-viewer-label-unchecked@@dleam_idp_path.erl@@                 andalso Label =:= <<Slug/binary, "-", App/binary>> andalso byte_size(Label) + byte_size(Suffix) =< 63 of@@                 andalso byte_size(Label) + byte_size(Suffix) =< 63 of'
  # H7r2(P1-4):list の token を、要求の App でなく host の label から取り出した App で確かめる(前の verify_viewer/3 の形)。org の中の別の App の host の token で allow が付く
  'h7r2-list-any-app-host@@dleam_screen.erl@@                            {<<"designated">>, {A, _EIss, ESub}} -> Base#{allow => case viewer_mode(Db, A, ESub) of {ok, _} -> true; _ -> false end};@@                            {<<"designated">>, {_, _EIss, ESub}} -> Base#{allow => case viewer_mode(Db, A, ESub) of {ok, _} -> true; _ -> false end};'
)

fails=0
for m in "${mutants[@]}"; do
  name=${m%%@@*}
  [[ $name =~ $only ]] || continue
  restore
  python3 - "$front/src" "$m" <<'PY'
import sys
d, m = sys.argv[1:3]
parts = m.split("@@")[1:]
for i in range(0, len(parts), 3):
    f, a, b = parts[i:i + 3]
    p = d + "/" + f
    s = open(p, encoding="utf-8").read()
    n = s.count(a)
    if n != 1:
        sys.exit(f"mutant の元の行が {n} 回出る(1 回のはず): {a}")
    open(p, "w", encoding="utf-8").write(s.replace(a, b))
PY
  # unit-:台と前段を起こさず、単体試験(gleam test)が落ちることを見る
  if [[ $name == unit-* ]]; then
    rc=0
    (cd "$front" && "${scope[@]}" gleam test > "$logs/$name.txt" 2>&1) || rc=$?
    # 試しが走って落ちた(「N passed, M failure(s)」)時だけ caught。通る回の log にも route の `failed_connect` が出るので 'failed' では見ない
    # (build が通らない壊し方を caught と数えない)
    if [[ $rc -ne 0 ]] && grep -qE 'passed, [0-9]+ failure' "$logs/$name.txt"; then
      echo "  caught  $name  ← $(grep -oE '[0-9]+ passed, [0-9]+ failures?' "$logs/$name.txt" | tail -n1)"
    else
      echo "  MISSED  $name(壊した build でも単体試験が通った、か別の所で落ちた。$logs/$name.txt)"
      tail -n 3 "$logs/$name.txt"
      fails=$((fails + 1))
    fi
    continue
  fi
  (cd "$front" && "${scope[@]}" gleam export erlang-shipment > "$logs/$name.build.txt" 2>&1) || { echo "  BUILD-FAIL  $name(build が通らない。$logs/$name.build.txt)"; fails=$((fails + 1)); continue; }
  rc=0
  "${scope[@]}" bash "$here/screen-front.sh" > "$logs/$name.txt" 2>&1 || rc=$?
  if [[ $rc -ne 0 ]] && grep -q '^FAIL screen-front' "$logs/$name.txt"; then
    echo "  caught  $name  ← $(grep '^FAIL screen-front' "$logs/$name.txt" | head -n1 | cut -c1-160)"
  else
    echo "  MISSED  $name(壊した build でも試しが通った、か別の所で落ちた。$logs/$name.txt)"
    tail -n 3 "$logs/$name.txt"
    fails=$((fails + 1))
  fi
done
restore
(cd "$front" && "${scope[@]}" gleam export erlang-shipment > "$logs/final-build.txt" 2>&1)
[[ $fails -eq 0 ]] || { echo "FAIL: $fails 個の壊し方を試しが捉えていない"; exit 1; }
echo "screen-front mutants: all caught"
