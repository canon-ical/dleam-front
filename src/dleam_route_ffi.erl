%% dleam_route(Gleam)の薄い FFI。1 関数 = 1 呼びの包み(ets の表の作成・match・record の分解・try/catch)。判定や分岐は dleam_route.gleam に置く。
-module(dleam_route_ffi).
-include_lib("public_key/include/public_key.hrl").
-export([new_read/1, new_ordered/1, new_write/1, clear_rows/0, tenant_rows/0, live_entries/1, run_conns/1,
         try_run/1, catch_any/1, spawn_plain/1, spawn_linked/1, key_matches/2]).

new_read(T) -> ets:new(T, [set, named_table, public, {read_concurrency, true}]).
new_ordered(T) -> ets:new(T, [ordered_set, named_table, public, {write_concurrency, true}]).
new_write(T) -> ets:new(T, [set, named_table, public, {write_concurrency, true}]).

clear_rows() -> ets:select_delete(dleam_route_tab, [{{'$1', '_', '_', '_', '_', '_'}, [], [true]}]).

%% 表の行({Db, Owner, State, FenceId, TenantId, Row} の 6 項。'$version' などの印は除く)
tenant_rows() -> [R || R = {_, _, _, _, _, _} <- ets:tab2list(dleam_route_tab)].

live_entries(Db) -> ets:match(dleam_route_inflight, {{Db, '$1', '$2'}, '$3'}).

run_conns(Db) -> ets:match(dleam_route_running, {'_', Db, '$1'}).

try_run(F) ->
    try F() of V -> {ok, V}
    catch C:E -> {error, {C, E}}
    end.

catch_any(F) -> catch F().

spawn_plain(F) -> erlang:spawn(F).
spawn_linked(F) -> erlang:spawn_link(F).

key_matches(CertDer, KeyEntry) ->
    Priv = public_key:pem_entry_decode(KeyEntry),
    #'OTPCertificate'{tbsCertificate = #'OTPTBSCertificate'{subjectPublicKeyInfo = Spki}} =
        public_key:pkix_decode_cert(CertDer, otp),
    #'OTPSubjectPublicKeyInfo'{algorithm = #'PublicKeyAlgorithm'{parameters = Params}, subjectPublicKey = Pub} = Spki,
    PubKey = case Pub of
                 #'ECPoint'{} -> {Pub, Params};
                 _ -> Pub
             end,
    Msg = <<"dleam route tls key check">>,
    public_key:verify(Msg, sha256, public_key:sign(Msg, sha256, Priv), PubKey).
