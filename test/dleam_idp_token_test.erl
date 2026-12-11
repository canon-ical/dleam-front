%% dleam_idp_token の試し(完了 7)。fixture は IdP の本物の exchange と JWKS(console/test/front-fixture.mjs が作る)。
%% 通る 1 本と断る 12 本、鍵の回しの途中(previous で署名した token は上げた後の JWKS で通り、retired の後の JWKS で外れる)。
%% cwd は front/(gleam test と同じ)。走らせ方は console/README.md の「試し」。
-module(dleam_idp_token_test).
-include_lib("eunit/include/eunit.hrl").

fixture() ->
    {ok, B} = file:read_file("test/fixtures/idp_token/fixture.json"),
    json:decode(B).

opts(F, Jwks) ->
    Body = iolist_to_binary(json:encode(Jwks)),
    #{issuers => [{maps:get(<<"iss">>, F), maps:get(<<"jwks_url">>, F)}],
      aud => maps:get(<<"aud">>, F),
      now => maps:get(<<"now">>, F),
      fetch => fun(_Url) -> {ok, Body} end}.

run(F, Token) -> run(F, Token, maps:get(<<"jwks">>, F)).
run(F, Token, Jwks) ->
    dleam_idp_token:forget(),
    dleam_idp_token:verify(Token, opts(F, Jwks)).

valid_test() ->
    F = fixture(),
    {ok, Claims} = run(F, maps:get(<<"valid">>, F)),
    ?assertEqual(<<"github:583231">>, maps:get(<<"sub">>, Claims)),
    ?assertEqual(maps:get(<<"aud">>, F), maps:get(<<"aud">>, Claims)),
    ?assertEqual(<<"dleam">>, maps:get(<<"client_id">>, Claims)).

%% 断る 12 本:fixture の cases の名 → 期待する理由
refusals_test_() ->
    F = fixture(),
    Cases = maps:get(<<"cases">>, F),
    Expect = [{<<"bad_signature">>, signature}, {<<"alg_none">>, alg}, {<<"hs256">>, alg},
              {<<"unknown_kid">>, kid}, {<<"aud">>, aud}, {<<"iss">>, iss}, {<<"expired">>, expired},
              {<<"nbf">>, not_yet}, {<<"lifetime">>, lifetime}, {<<"typ">>, typ}, {<<"sub">>, sub},
              {<<"der_signature">>, signature}],
    ?assertEqual(12, length(Expect)),
    ?assertEqual(lists:sort([N || {N, _} <- Expect]), lists:sort(maps:keys(Cases))),
    [{binary_to_list(Name), ?_assertEqual({error, Reason}, run(F, maps:get(Name, Cases)))} || {Name, Reason} <- Expect].

%% aud と時刻は引数でも縛る(同じ token を別のテナントの口・期限の後に出した形)
arguments_test() ->
    F = fixture(),
    T = maps:get(<<"valid">>, F),
    dleam_idp_token:forget(),
    O = opts(F, maps:get(<<"jwks">>, F)),
    ?assertEqual({error, aud}, dleam_idp_token:verify(T, O#{aud => <<"https://zzzzzzzzzzzz.dleam.io">>})),
    ?assertEqual({error, expired}, dleam_idp_token:verify(T, O#{now => maps:get(<<"now">>, F) + 361})),
    ?assertMatch({ok, _}, dleam_idp_token:verify(T, O#{now => maps:get(<<"now">>, F) + 359})),
    ?assertEqual({error, not_yet}, dleam_idp_token:verify(T, O#{now => maps:get(<<"now">>, F) - 61})),
    ?assertEqual({error, iss}, dleam_idp_token:verify(T, O#{issuers => [{<<"https://console-stg.dleam.io">>, <<"x">>}]})),
    ?assertEqual({error, malformed}, dleam_idp_token:verify(<<"a.b">>, O)).

%% r‖s をそのまま crypto に渡すと落ちる(失敗例 6)── DER に変えた時だけ通る
der_test() ->
    F = fixture(),
    [H, P, S] = binary:split(maps:get(<<"valid">>, F), <<".">>, [global]),
    Sig = base64:decode(S, #{mode => urlsafe, padding => false}),
    Kid = maps:get(<<"kid">>, json:decode(base64:decode(H, #{mode => urlsafe, padding => false}))),
    [#{<<"x">> := X, <<"y">> := Y}] = [K || K = #{<<"kid">> := Id} <- maps:get(<<"keys">>, maps:get(<<"jwks">>, F)), Id =:= Kid],
    D = fun(V) -> base64:decode(V, #{mode => urlsafe, padding => false}) end,
    Pub = <<4, (D(X))/binary, (D(Y))/binary>>,
    Input = <<H/binary, ".", P/binary>>,
    ?assertNot(crypto:verify(ecdsa, sha256, Input, Sig, [Pub, secp256r1])),
    ?assert(crypto:verify(ecdsa, sha256, Input, dleam_idp_token:der_signature(Sig), [Pub, secp256r1])).

%% 鍵の回し:previous の鍵で署名した token は、上げる前と上げた後の JWKS で通り、previous を退かせた後の JWKS で外れる
rotation_test() ->
    F = fixture(),
    Old = maps:get(<<"previous_valid">>, F),
    ?assertMatch({ok, _}, run(F, Old, maps:get(<<"jwks_before">>, F))),
    ?assertMatch({ok, _}, run(F, Old, maps:get(<<"jwks">>, F))),
    ?assertEqual({error, kid}, run(F, Old, maps:get(<<"jwks_retired">>, F))),
    %% 今の鍵の token は退かせた後も通る
    ?assertMatch({ok, _}, run(F, maps:get(<<"valid">>, F), maps:get(<<"jwks_retired">>, F))).

%% 知らない kid の時だけ取り直し、取り直しは 30 秒に 1 回まで。取れない時は前の写しを使い続ける
refetch_test() ->
    F = fixture(),
    Body = iolist_to_binary(json:encode(maps:get(<<"jwks">>, F))),
    Count = counters:new(1, []),
    Fetch = fun(_) -> counters:add(Count, 1, 1), {ok, Body} end,
    O = (opts(F, maps:get(<<"jwks">>, F)))#{fetch => Fetch},
    dleam_idp_token:forget(),
    {ok, _} = dleam_idp_token:verify(maps:get(<<"valid">>, F), O),
    {ok, _} = dleam_idp_token:verify(maps:get(<<"valid">>, F), O),
    ?assertEqual(1, counters:get(Count, 1)),
    {error, kid} = dleam_idp_token:verify(maps:get(<<"unknown_kid">>, maps:get(<<"cases">>, F)), O),
    ?assertEqual(1, counters:get(Count, 1)),
    %% 取れない上流:写しのまま通り続ける
    Down = O#{fetch => fun(_) -> error end},
    ?assertMatch({ok, _}, dleam_idp_token:verify(maps:get(<<"valid">>, F), Down)).

%% 写しの寿命(ゲート 2 の P1-2、front 便):急ぎの回しの後、退いた鍵の token は、写しの寿命(試しでは 60 ms)を過ぎると外れる。
%% 寿命の内は写しのまま通る(設計の「前段は cache の 5 分まで」)。寿命が尽きても今の鍵の token は通り続ける
lifetime_retires_a_withdrawn_key_test() ->
    F = fixture(),
    Cur = iolist_to_binary(json:encode(maps:get(<<"jwks">>, F))),
    Ret = iolist_to_binary(json:encode(maps:get(<<"jwks_retired">>, F))),
    Sel = atomics:new(1, []),
    atomics:put(Sel, 1, 1),
    Count = counters:new(1, []),
    Fetch = fun(_) -> counters:add(Count, 1, 1), {ok, case atomics:get(Sel, 1) of 1 -> Cur; _ -> Ret end} end,
    O = (opts(F, maps:get(<<"jwks">>, F)))#{fetch => Fetch, jwks_max_age_ms => 60},
    Old = maps:get(<<"previous_valid">>, F),
    dleam_idp_token:forget(),
    ?assertMatch({ok, _}, dleam_idp_token:verify(Old, O)),
    ?assertEqual(1, counters:get(Count, 1)),
    %% IdP が退かせた(急ぎの回し)。寿命の内は写しのまま通る
    atomics:put(Sel, 1, 2),
    ?assertMatch({ok, _}, dleam_idp_token:verify(Old, O)),
    ?assertEqual(1, counters:get(Count, 1)),
    %% 寿命を過ぎれば取り直し、退いた鍵は外れる(知っている kid でも)
    timer:sleep(120),
    ?assertEqual({error, kid}, dleam_idp_token:verify(Old, O)),
    ?assertEqual(2, counters:get(Count, 1)),
    ?assertMatch({ok, _}, dleam_idp_token:verify(maps:get(<<"valid">>, F), O)),
    %% 取り直したばかりの写しは、寿命の内は取り直さない
    ?assertEqual(2, counters:get(Count, 1)).

%% 寿命が尽きた時に上流が取れなければ、前の写しで通り続け(IdP の道が止まらない)、取れるようになれば取り直す
lifetime_keeps_serving_while_the_upstream_is_down_test() ->
    F = fixture(),
    Cur = iolist_to_binary(json:encode(maps:get(<<"jwks">>, F))),
    Ret = iolist_to_binary(json:encode(maps:get(<<"jwks_retired">>, F))),
    Up = atomics:new(1, []),
    atomics:put(Up, 1, 0),
    Fetch = fun(_) -> case atomics:get(Up, 1) of 0 -> {ok, Cur}; 1 -> error; _ -> {ok, Ret} end end,
    O = (opts(F, maps:get(<<"jwks">>, F)))#{fetch => Fetch, jwks_max_age_ms => 40},
    Old = maps:get(<<"previous_valid">>, F),
    dleam_idp_token:forget(),
    ?assertMatch({ok, _}, dleam_idp_token:verify(Old, O)),
    atomics:put(Up, 1, 1),
    timer:sleep(80),
    ?assertMatch({ok, _}, dleam_idp_token:verify(Old, O)),
    %% 失敗の後の取り直しは 30 秒の間隔(失敗を連打しない)。試しでは間隔を待たずに、forget で間隔を捨てて確かめる
    dleam_idp_token:forget(),
    atomics:put(Up, 1, 2),
    ?assertEqual({error, kid}, dleam_idp_token:verify(Old, O)).

%% ---------------------------------------------------------------- 見る人の token(private 便。typ dleam-app-viewer+jwt、kind => viewer)
%% IdP の本物の token は console/test/09-viewer.test.mjs が出す。ここでは同じ形を自前の鍵で作り、typ・宛先・寿命の縛りを見る。

b64(B) -> base64:encode(B, #{mode => urlsafe, padding => false}).

viewer_mint(Priv, Typ, Aud, Life) ->
    Now = 1800000000,
    H = #{<<"alg">> => <<"ES256">>, <<"typ">> => Typ, <<"kid">> => <<"v1">>},
    P = #{<<"iss">> => <<"https://idp.test">>, <<"aud">> => Aud, <<"sub">> => <<"github:42">>, <<"iat">> => Now, <<"nbf">> => Now,
          <<"exp">> => Now + Life, <<"name">> => <<"someone">>},
    Input = <<(b64(iolist_to_binary(json:encode(H))))/binary, ".", (b64(iolist_to_binary(json:encode(P))))/binary>>,
    Der = crypto:sign(ecdsa, sha256, Input, [Priv, secp256r1]),
    {'ECDSA-Sig-Value', R, S} = public_key:der_decode('ECDSA-Sig-Value', Der),
    <<Input/binary, ".", (b64(<<R:256, S:256>>))/binary>>.

viewer_opts(Pub, Kind) ->
    <<4, X:32/binary, Y:32/binary>> = Pub,
    Jwks = iolist_to_binary(json:encode(#{<<"keys">> => [#{<<"kty">> => <<"EC">>, <<"crv">> => <<"P-256">>, <<"kid">> => <<"v1">>,
                                                          <<"x">> => b64(X), <<"y">> => b64(Y)}]})),
    #{issuers => [{<<"https://idp.test">>, <<"https://idp.test/jwks">>}], aud => <<"https://sc1-acme.dleam.app">>, now => 1800000000,
      kind => Kind, fetch => fun(_) -> {ok, Jwks} end}.

viewer_token_test() ->
    {Pub, Priv} = crypto:generate_key(ecdh, secp256r1),
    Typ = <<"dleam-app-viewer+jwt">>, Aud = <<"https://sc1-acme.dleam.app">>,
    V = fun(Token, Kind) -> dleam_idp_token:forget(), dleam_idp_token:verify(Token, viewer_opts(Pub, Kind)) end,
    ?assertEqual(Typ, dleam_idp_token:viewer_typ()),
    {ok, Claims} = V(viewer_mint(Priv, Typ, Aud, 1800), viewer),
    ?assertEqual(<<"github:42">>, maps:get(<<"sub">>, Claims)),
    %% 寿命は 1 時間まで(front の token は 5 分まで)
    ?assertMatch({ok, _}, V(viewer_mint(Priv, Typ, Aud, 3600), viewer)),
    ?assertEqual({error, lifetime}, V(viewer_mint(Priv, Typ, Aud, 3601), viewer)),
    ?assertEqual({error, lifetime}, V(viewer_mint(Priv, <<"dleam-front+jwt">>, Aud, 1800), front)),
    %% typ:2 つの token は互いに通らない
    ?assertEqual({error, typ}, V(viewer_mint(Priv, <<"dleam-front+jwt">>, Aud, 300), viewer)),
    ?assertEqual({error, typ}, V(viewer_mint(Priv, Typ, Aud, 300), front)),
    ?assertEqual({error, typ}, V(viewer_mint(Priv, <<"JWT">>, Aud, 300), viewer)),
    %% 宛先(別の host・テナント宛て)
    ?assertEqual({error, aud}, V(viewer_mint(Priv, Typ, <<"https://sc2-acme.dleam.app">>, 300), viewer)),
    ?assertEqual({error, aud}, V(viewer_mint(Priv, Typ, <<"https://abcdefghijkl.dleam.io">>, 300), viewer)),
    %% 別の鍵の署名
    {_, Other} = crypto:generate_key(ecdh, secp256r1),
    ?assertEqual({error, signature}, V(viewer_mint(Other, Typ, Aud, 300), viewer)).

%% 前段が host の label から決める宛先:label は database の `_` を `-` に替えた物そのもの(deploy-a 便)。等しくなければ断る
%% (頭が合うだけの別の label・アカウント名を足した前の形・別のテナントの host で出した token を使わせない)
viewer_audience_test() ->
    ok = dleam_idp_path:configure(#{issuers => [], aud => <<"https://{id}.dleam.io">>, app_domain => <<"dleam.app">>, module => dleam_idp_token}),
    A = fun(Db, L) -> dleam_idp_path:viewer_audience(Db, L) end,
    ?assertEqual({ok, <<"https://sc1-acme.dleam.app">>}, A(<<"sc1_acme">>, <<"sc1-acme">>)),
    ?assertEqual({ok, <<"https://order-acme.dleam.app">>}, A(<<"order_acme">>, <<"order-acme">>)),
    [?assertEqual(error, A(Db, L)) || {Db, L} <- [{<<"sc1_acme">>, <<"sc2-acme">>}, {<<"sc1_acme">>, <<"sc1-acme-acme">>}, {<<"sc1_acme">>, <<"sc1-acme-x">>},
                                                  {<<"sc1">>, <<"sc1-acme">>}, {<<"order_app">>, <<"order-app-acme-co">>}, {<<"sc1_acme">>, <<"sc1">>},
                                                  {<<"sc1_acme">>, <<"sc1-">>}, {<<"sc1_acme">>, <<"SC1-acme">>}, {<<"sc1_acme">>, <<"sc1-acme.x">>},
                                                  {<<"sc1_acme">>, <<"sc1_acme">>}, {<<"a__b">>, <<"a--b">>}, {<<"sc1_acme">>, binary:copy(<<"a">>, 64)},
                                                  {<<"sc1_acme">>, <<>>}, {<<"sc1_acme">>, 7}]],
    ?assertEqual({error, no_issuer}, dleam_idp_path:verify_viewer(<<"x.y.z">>, <<"sc1_acme">>, <<"crm">>, <<"acme-crm">>)),
    ok = dleam_idp_path:configure(#{issuers => [{<<"https://idp.test">>, <<"u">>}], aud => <<"https://{id}.dleam.io">>, app_domain => <<"dleam.app">>, module => dleam_idp_token}),
    ?assertEqual({error, bad_host}, dleam_idp_path:verify_viewer(<<"x.y.z">>, <<"sc1_acme">>, <<"acme">>, <<"sc2-acme">>)),
    ?assertEqual({error, bad_host}, dleam_idp_path:verify_viewer(<<"x.y.z">>, <<"sc1_acme">>, <<"acme">>, <<"sc1-acme-acme">>)),
    %% H7:見る人の宛先は App の host `<slug>-<App>`。database の host(sc1-acme)は断る
    ?assertEqual({error, bad_host}, dleam_idp_path:verify_viewer(<<"x.y.z">>, <<"sc1_acme">>, <<"acme">>, <<"sc1-acme">>)),
    ?assertEqual({error, malformed}, dleam_idp_path:verify_viewer(<<"x.y.z">>, <<"sc1_acme">>, <<"crm">>, <<"acme-crm">>)),
    %% 同じ org の別の App の host の token はこの App に通らない
    ?assertEqual({error, bad_host}, dleam_idp_path:verify_viewer(<<"x.y.z">>, <<"sc1_acme">>, <<"crm">>, <<"acme-board">>)).

%% H7(H2 の host):App の host の宛先。label は `<database の slug>-<App>` と等しい時だけ
viewer_audience_app_test() ->
    ok = dleam_idp_path:configure(#{issuers => [], aud => <<"https://{id}.dleam.io">>, app_domain => <<"dleam.app">>, module => dleam_idp_token}),
    A = fun(Db, App, L) -> dleam_idp_path:viewer_audience(Db, App, L) end,
    ?assertEqual({ok, <<"https://acme-crm.dleam.app">>}, A(<<"sc1_acme">>, <<"crm">>, <<"acme-crm">>)),
    ?assertEqual({ok, <<"https://acme-crm.dleam.app">>}, A(<<"sc2_acme">>, <<"crm">>, <<"acme-crm">>)),
    [?assertEqual(error, A(Db, App, L)) || {Db, App, L} <- [{<<"sc1_acme">>, <<"crm">>, <<"sc1-acme">>}, {<<"sc1_acme">>, <<"crm">>, <<"acme-board">>},
                                                            {<<"sc1_acme">>, <<"crm">>, <<"other-crm">>}, {<<"sc1_acme">>, <<"crm">>, <<"acme-crm-x">>},
                                                            {<<"sc1_acme">>, <<"Crm">>, <<"acme-Crm">>}, {<<"sc1_acme">>, <<"1crm">>, <<"acme-1crm">>},
                                                            {<<"sc1">>, <<"crm">>, <<"sc1-crm">>}, {<<"sc1_acme">>, <<>>, <<"acme-">>},
                                                            {<<"sc1_acme">>, binary:copy(<<"a">>, 21), <<"acme-", (binary:copy(<<"a">>, 21))/binary>>}]],
    ok = dleam_idp_path:configure(#{issuers => [], aud => <<"https://{id}.dleam.io">>, app_domain => <<"dleam.app">>, label_suffix => <<"-stg">>, module => dleam_idp_token}),
    ?assertEqual({ok, <<"https://acme-crm-stg.dleam.app">>}, A(<<"sc1_acme">>, <<"crm">>, <<"acme-crm">>)),
    ?assertEqual(error, A(<<"sc1_acme">>, <<"crm">>, <<"acme-crm-stg">>)).

%% staging(stgapp 便):host は `<label><label_suffix>.<app_domain>`。後ろ付けは前段が足し(Worker は後ろ付けの無い label を送る)、
%% 本番の設定(空)では今のまま。後ろ付けを足した後の 1 label は 63 字まで。設定の読み(screen.label_suffix)は dleam_screen:parse_config
viewer_audience_label_suffix_test() ->
    Conf = fun(Sfx) -> #{issuers => [], aud => <<"https://{id}.dleam.io">>, app_domain => <<"dleam.app">>, label_suffix => Sfx, module => dleam_idp_token} end,
    ok = dleam_idp_path:configure(Conf(<<"-stg">>)),
    ?assertEqual({ok, <<"https://sc1-acme-stg.dleam.app">>}, dleam_idp_path:viewer_audience(<<"sc1_acme">>, <<"sc1-acme">>)),
    %% 後ろ付けを足した label を渡しても(重ねても)等しくないので断る
    ?assertEqual(error, dleam_idp_path:viewer_audience(<<"sc1_acme">>, <<"sc1-acme-stg">>)),
    %% 63 字ちょうどは通り、後ろ付けで 64 字になる label は断る
    L59 = <<(binary:copy(<<"a">>, 19))/binary, "-", (binary:copy(<<"b">>, 20))/binary>>,
    ?assertEqual(40, byte_size(L59)),
    Db59 = <<(binary:copy(<<"a">>, 19))/binary, "_", (binary:copy(<<"b">>, 20))/binary>>,
    ?assertMatch({ok, _}, dleam_idp_path:viewer_audience(Db59, L59)),
    ok = dleam_idp_path:configure(Conf(binary:copy(<<"-s">>, 12))),
    ?assertEqual(error, dleam_idp_path:viewer_audience(Db59, L59)),
    ok = dleam_idp_path:configure(Conf(<<>>)),
    ?assertEqual({ok, <<"https://sc1-acme.dleam.app">>}, dleam_idp_path:viewer_audience(<<"sc1_acme">>, <<"sc1-acme">>)),
    %% 設定に label_suffix が無い(今の設定)も空と同じ
    ok = dleam_idp_path:configure(#{issuers => [], aud => <<"https://{id}.dleam.io">>, app_domain => <<"dleam.app">>, module => dleam_idp_token}),
    ?assertEqual({ok, <<"https://sc1-acme.dleam.app">>}, dleam_idp_path:viewer_audience(<<"sc1_acme">>, <<"sc1-acme">>)).

screen_label_suffix_config_test() ->
    Top = fun(Extra) -> #{<<"ledger">> => #{<<"user">> => <<"u">>, <<"password">> => <<"p">>, <<"database">> => <<"d">>},
                          <<"screen">> => maps:merge(#{<<"worker_keys">> => [#{<<"kid">> => <<"w1">>, <<"pub">> => base64:encode(binary:copy(<<1>>, 32), #{mode => urlsafe, padding => false})}]}, Extra)} end,
    Suffix = fun(Extra) -> case dleam_screen:parse_config(Top(Extra)) of {ok, C} -> {ok, maps:get(label_suffix, C)}; Other -> Other end end,
    ?assertEqual({ok, <<>>}, Suffix(#{})),
    ?assertEqual({ok, <<"-stg">>}, Suffix(#{<<"label_suffix">> => <<"-stg">>})),
    ?assertEqual({ok, <<>>}, Suffix(#{<<"label_suffix">> => <<>>})),
    [?assertMatch({error, _}, Suffix(#{<<"label_suffix">> => B})) || B <- [<<"stg">>, <<"-">>, <<"-Stg">>, <<"-s.g">>, <<"--stg">>, <<"-stg-">>, <<"-a-b">>, 7, binary:copy(<<"-a">>, 9)]].

%% 設定(screen.label_suffix)→ 見る人の宛先・register / rename の返りの url が同じ規則に従う(stgapp 便)
screen_label_suffix_wiring_test() ->
    Top = fun(Extra) -> #{<<"ledger">> => #{<<"user">> => <<"u">>, <<"password">> => <<"p">>, <<"database">> => <<"d">>},
                          <<"screen">> => maps:merge(#{<<"worker_keys">> => [#{<<"kid">> => <<"w1">>, <<"pub">> => base64:encode(binary:copy(<<1>>, 32), #{mode => urlsafe, padding => false})}]}, Extra)} end,
    Run = fun(Extra) ->
              {ok, C} = dleam_screen:parse_config(Top(Extra)),
              ok = dleam_idp_path:configure(dleam_screen:idp_path_conf(C)),
              persistent_term:put(dleam_screen_conf, maps:without([ledger], C))
          end,
    Run(#{<<"label_suffix">> => <<"-stg">>, <<"app_domain">> => <<"dleam.app">>}),
    ?assertEqual(<<"https://acme-todo-stg.dleam.app/">>, dleam_screen:screen_url(<<"order_acme">>, <<"todo">>)),   % H7:App の host
    ?assertEqual({ok, <<"https://order-acme-stg.dleam.app">>}, dleam_idp_path:viewer_audience(<<"order_acme">>, <<"order-acme">>)),
    Run(#{}),
    ?assertEqual(<<"https://acme-todo.dleam.app/">>, dleam_screen:screen_url(<<"order_acme">>, <<"todo">>)),
    ?assertEqual({ok, <<"https://order-acme.dleam.app">>}, dleam_idp_path:viewer_audience(<<"order_acme">>, <<"order-acme">>)),
    persistent_term:erase(dleam_screen_conf).
