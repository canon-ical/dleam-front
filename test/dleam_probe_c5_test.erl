%% 便 C5(契約 2026-12-01_09、設計 D1 4.2 の 1・2・3):判定の替わりの種類、開けない理由の見分け、内の接続の `_dleam.hold=1`。
%% 台の上の試しは test/compat/ws_c5.mjs(試し 1〜4)と test/ci/cx-core-box.sh の段 h(試し 5)
-module(dleam_probe_c5_test).
-include_lib("eunit/include/eunit.hrl").

%% 新しい判定が Primary(Other) か、前の判定が Primary(Other) なら全部閉じる(other)。NoPrimary と Primary(Self) の行き来は held
switch_kind_test() ->
    Self = <<"a">>,
    NoP = {no_primary, <<"no node is out of recovery">>, false},
    ?assertEqual(held, dleam_probe:switch_kind({primary, Self}, NoP, Self)),
    ?assertEqual(held, dleam_probe:switch_kind(NoP, {primary, Self}, Self)),
    ?assertEqual(held, dleam_probe:switch_kind(NoP, {no_primary, <<"other reason">>, true}, Self)),
    ?assertEqual(other, dleam_probe:switch_kind({primary, Self}, {primary, <<"b">>}, Self)),
    ?assertEqual(other, dleam_probe:switch_kind(NoP, {primary, <<"b">>}, Self)),
    ?assertEqual(other, dleam_probe:switch_kind({primary, <<"b">>}, NoP, Self)),
    ?assertEqual(other, dleam_probe:switch_kind({primary, <<"b">>}, {primary, Self}, Self)).

%% 締め切り・接続の拒みだけが「混んでいる」(プールを捨てない)。他は今のとおり distrust
crowded_test() ->
    [?assert(dleam_probe:crowded(R)) || R <- [timeout, etimedout, econnrefused, {timeout, {gen_server, call, []}}]],
    [?assertNot(dleam_probe:crowded(R)) || R <- [closed, enoent, ehostunreach, scram_server_signature,
                                                 {unsupported_auth, <<>>}, sock_closed, invalid_password]].

%% epgsql の application_name の後ろに `_dleam.hold=1` を足す(startup の項目の並び)
epgsql_app_name_test() ->
    ?assertEqual(<<"dleam-front-ledger", 0, "_dleam.hold", 0, "1">>,
                 iolist_to_binary(dleam_hold:epgsql_app_name("dleam-front-ledger"))),
    ?assertEqual(<<0, "_dleam.hold", 0, "1">>, iolist_to_binary(dleam_hold:epgsql_app_name(""))).
