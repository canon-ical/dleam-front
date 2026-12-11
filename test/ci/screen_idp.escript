#!/usr/bin/env escript
%% 段 screen-front の IdP の代わり:ES256 の鍵を作り(JWKS の file)、前段が確かめる JWT(typ dleam-front+jwt、5 分)を打つ。
%%   screen_idp.escript genkey <dir>                     <dir>/jwks.json と <dir>/ec.priv(秘密鍵の d、base64url)を作る
%%   screen_idp.escript mint <dir> <iss> <sub> <aud> [<exp の秒の足し> [<kid> [<typ>]]]   JWT を 1 行で出す(exp の足しは既定 300、負なら期限切れ)
%%     typ は front(既定。dleam-front+jwt)か viewer(private 便の見る人の token。dleam-app-viewer+jwt。name の claim を足す)
main(["genkey", Dir]) ->
    {Pub, Priv} = crypto:generate_key(ecdh, secp256r1),
    <<4, X:32/binary, Y:32/binary>> = Pub,
    Jwks = #{<<"keys">> => [#{<<"kty">> => <<"EC">>, <<"crv">> => <<"P-256">>, <<"kid">> => <<"idp1">>, <<"use">> => <<"sig">>,
                              <<"alg">> => <<"ES256">>, <<"x">> => b64(X), <<"y">> => b64(Y)}]},
    ok = file:write_file(filename:join(Dir, "jwks.json"), json:encode(Jwks)),
    ok = file:write_file(filename:join(Dir, "ec.priv"), b64(Priv));
main(["mint", Dir, Iss, Sub, Aud | Rest]) ->
    {ok, PrivB64} = file:read_file(filename:join(Dir, "ec.priv")),
    {ok, Priv} = {ok, base64:decode(PrivB64, #{mode => urlsafe, padding => false})},
    Add = case Rest of [A | _] -> list_to_integer(A); [] -> 300 end,
    Kid = case Rest of [_, K | _] -> K; _ -> "idp1" end,
    Now = erlang:system_time(second),
    Iat = case Add < 0 of true -> Now + Add - 10; false -> Now end,
    Typ = case Rest of [_, _, "viewer" | _] -> <<"dleam-app-viewer+jwt">>; _ -> <<"dleam-front+jwt">> end,
    Header = #{<<"alg">> => <<"ES256">>, <<"typ">> => Typ, <<"kid">> => list_to_binary(Kid)},
    Extra = case Typ of <<"dleam-app-viewer+jwt">> -> #{<<"name">> => <<"Viewer ", (list_to_binary(Sub))/binary>>}; _ -> #{} end,
    Payload = maps:merge(Extra, #{<<"iss">> => list_to_binary(Iss), <<"aud">> => list_to_binary(Aud), <<"sub">> => list_to_binary(Sub),
                <<"iat">> => Iat, <<"nbf">> => Iat, <<"exp">> => Now + Add, <<"jti">> => b64(crypto:strong_rand_bytes(8)),
                <<"client_id">> => <<"https://claude.ai/test">>}),
    Signing = <<(b64(iolist_to_binary(json:encode(Header))))/binary, ".", (b64(iolist_to_binary(json:encode(Payload))))/binary>>,
    Der = crypto:sign(ecdsa, sha256, Signing, [Priv, secp256r1]),
    {'ECDSA-Sig-Value', R, S} = public_key:der_decode('ECDSA-Sig-Value', Der),
    Sig = <<R:256, S:256>>,
    io:format("~s.~s~n", [Signing, b64(Sig)]).

b64(B) -> base64:encode(B, #{mode => urlsafe, padding => false}).
