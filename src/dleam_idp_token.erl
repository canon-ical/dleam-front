%% HTTP の口(前段)が Dleam の IdP の token(dleam-front+jwt、ES256、5 分)を確かめる部品(契約 2026-11-20_06 の idp 便、設計 v0 の 3)。
%% 配線(/screen/register の IdP の形、ユーザーの SQL の口、config.gleam の issuer の一覧)は 22 の front 便と 21 の remote 便。ここは部品と試しだけ。
%%
%% verify(Token, #{issuers => [{Iss, JwksUrl}], aud => Aud, now => Now}) -> {ok, Claims} | {error, Reason}
%%   Opts の kind => viewer で、見る人の token(typ dleam-app-viewer+jwt、寿命は 1 時間まで。private 便。IdP の console/idp/src/viewer.mjs が出す)を確かめる。
%%   typ は kind で決まり、2 つは互いに通らない(front の token を見る人に使えず、見る人の token を IdP の道に使えない)。
%%   縛り:typ が dleam-front+jwt、alg は ES256 だけ(none・HS* は断る)、iss が一覧にある、kid がその JWKS にある、署名、aud が引数と同じ、
%%   exp > Now - 60、nbf =< Now + 60、exp - iat =< 300、sub が ^(github|google):[A-Za-z0-9_-]{1,64}$。
%%   JWKS は persistent_term に issuer ごとに置き(supervisor を触らない)、知らない kid の時と、写しが 5 分(jwks_max_age_ms)を過ぎた時に取り直す
%%   (退いた鍵を受け続けない。ゲート 2 P1-2、front 便)。取り直しは issuer ごとに 30 秒に 1 回まで(寿命が尽きた時の取り直しは、直前が成功なら待たない)。
%%   取れない時は前に取れた物を使い続ける。HTTP は dleam_route.erl と同じ httpc と verify_peer。
%%   試しは opts の fetch(Url -> {ok, Body} | error)で JWKS を差し込む。
%% ES256 の署名は JOSE では r‖s の 64 byte、crypto:verify(ecdsa, …) は DER を要る ── 変えて渡す(設計 v0 の失敗例 6、verify V9)。
-module(dleam_idp_token).
-export([verify/2, der_signature/1, forget/0, viewer_typ/0]).

-define(TYP, <<"dleam-front+jwt">>).
-define(VIEWER_TYP, <<"dleam-app-viewer+jwt">>).
-define(LEEWAY, 60).
-define(MAX_LIFETIME, 300).
-define(VIEWER_MAX_LIFETIME, 3600).
-define(REFETCH_MS, 30000).
-define(MAX_AGE_MS, 300000).

viewer_typ() -> ?VIEWER_TYP.

-spec verify(binary(), map()) -> {ok, map()} | {error, atom()}.
verify(Token, Opts) when is_binary(Token) ->
    try check(Token, Opts)
    catch throw:{refuse, Reason} -> {error, Reason};
          _:_ -> {error, malformed}
    end;
verify(_, _) -> {error, malformed}.

check(Token, Opts) ->
    [H64, P64, S64] = case binary:split(Token, <<".">>, [global]) of
        [_, _, _] = Parts -> Parts;
        _ -> throw({refuse, malformed})
    end,
    Header = json_part(H64),
    Payload = json_part(P64),
    is_map(Header) andalso is_map(Payload) orelse throw({refuse, malformed}),
    {Typ, MaxLife} = case maps:get(kind, Opts, front) of
                         front -> {?TYP, ?MAX_LIFETIME};
                         viewer -> {?VIEWER_TYP, ?VIEWER_MAX_LIFETIME}
                     end,
    maps:get(<<"typ">>, Header, undefined) =:= Typ orelse throw({refuse, typ}),
    maps:get(<<"alg">>, Header, undefined) =:= <<"ES256">> orelse throw({refuse, alg}),
    Iss = maps:get(<<"iss">>, Payload, undefined),
    Issuers = maps:get(issuers, Opts),
    JwksUrl = case lists:keyfind(Iss, 1, Issuers) of
        {Iss, Url} -> Url;
        false -> throw({refuse, iss})
    end,
    Kid = maps:get(<<"kid">>, Header, undefined),
    is_binary(Kid) orelse throw({refuse, kid}),
    Key = case key(Iss, JwksUrl, Kid, Opts) of
        {ok, K} -> K;
        error -> throw({refuse, kid})
    end,
    Sig = b64(S64),
    byte_size(Sig) =:= 64 orelse throw({refuse, signature}),
    crypto:verify(ecdsa, sha256, <<H64/binary, ".", P64/binary>>, der_signature(Sig), [Key, secp256r1])
        orelse throw({refuse, signature}),
    maps:get(<<"aud">>, Payload, undefined) =:= maps:get(aud, Opts) orelse throw({refuse, aud}),
    Now = maps:get(now, Opts, erlang:system_time(second)),
    Exp = int(maps:get(<<"exp">>, Payload, undefined)),
    Nbf = int(maps:get(<<"nbf">>, Payload, undefined)),
    Iat = int(maps:get(<<"iat">>, Payload, undefined)),
    Exp > Now - ?LEEWAY orelse throw({refuse, expired}),
    Nbf =< Now + ?LEEWAY orelse throw({refuse, not_yet}),
    Exp - Iat =< MaxLife andalso Iat =< Exp orelse throw({refuse, lifetime}),
    Sub = maps:get(<<"sub">>, Payload, undefined),
    is_binary(Sub) andalso re:run(Sub, <<"^(github|google):[A-Za-z0-9_-]{1,64}$">>, [{capture, none}]) =:= match
        orelse throw({refuse, sub}),
    {ok, Payload}.

%% JOSE の r‖s(各 32 byte)を ECDSA-Sig-Value の DER に
-spec der_signature(binary()) -> binary().
der_signature(<<R:32/binary, S:32/binary>>) ->
    public_key:der_encode('ECDSA-Sig-Value',
                          {'ECDSA-Sig-Value', binary:decode_unsigned(R), binary:decode_unsigned(S)}).

int(V) when is_integer(V) -> V;
int(_) -> throw({refuse, malformed}).

b64(B) ->
    try base64:decode(B, #{mode => urlsafe, padding => false})
    catch _:_ -> throw({refuse, malformed})
    end.

json_part(B) ->
    try json:decode(b64(B))
    catch throw:T -> throw(T);
          _:_ -> throw({refuse, malformed})
    end.

%% ---------------------------------------------------------------- JWKS(issuer ごとに persistent_term)
pt(Iss) -> {?MODULE, jwks, Iss}.

%% 全部の issuer の写しを捨てる(試しと、急ぎの回しの後に手で)
forget() ->
    [persistent_term:erase(K) || {{?MODULE, jwks, _} = K, _} <- persistent_term:get()],
    ok.

%% 写しの寿命(ゲート 2 の P1-2、22 の front 便の配線):取れた写しは ?MAX_AGE_MS(5 分。Opts の jwks_max_age_ms で替える)を過ぎたら、知っている kid の
%% 時でも取り直す。急ぎの回し(current → retired、next → current)の後に、退いた鍵を設計の「前段は cache の 5 分まで」を超えて受け続けない。
%% 取り直しが取れなければ前の写しを使い続ける(上流が落ちている間も IdP の道が止まらない。次の取り直しは 30 秒後)。
key(Iss, Url, Kid, Opts) ->
    #{keys := Keys} = Cached = persistent_term:get(pt(Iss), #{keys => #{}, tried => never, got => never}),
    NowMs = erlang:monotonic_time(millisecond),
    Have = maps:find(Kid, Keys),
    Stale = stale(Cached, NowMs, Opts),
    case Have of
        {ok, _} when not Stale -> Have;
        _ ->
            %% monotonic_time は負でもありうるので、まだ取っていない印は never。直前の取り直しが成功した写しが古くなった時は、
            %% 30 秒の間隔を待たずに取り直す(間隔は失敗の後と、知らない kid の連打に掛ける)
            Tried = maps:get(tried, Cached),
            Allowed = Tried =:= never orelse NowMs - Tried >= ?REFETCH_MS
                orelse (Stale andalso maps:get(got, Cached) =:= Tried),
            case Allowed of
                false -> found(Have);
                true ->
                    Fresh = case fetch(Url, Opts) of
                        {ok, Body} ->
                            case parse_jwks(Body) of
                                {ok, New} -> #{keys => New, tried => NowMs, got => NowMs};
                                error -> Cached#{tried => NowMs}
                            end;
                        error -> Cached#{tried => NowMs}
                    end,
                    persistent_term:put(pt(Iss), Fresh),
                    case maps:get(got, Fresh) =:= NowMs of
                        true -> found(maps:find(Kid, maps:get(keys, Fresh)));
                        %% 取り直せなかった:前の写しにあればそれを使う
                        false -> found(Have)
                    end
            end
    end.

found({ok, K}) -> {ok, K};
found(error) -> error.

stale(#{got := never}, _, _) -> false;
stale(#{got := Got}, NowMs, Opts) -> NowMs - Got >= maps:get(jwks_max_age_ms, Opts, ?MAX_AGE_MS).

fetch(Url, #{fetch := Fun}) -> Fun(Url);
fetch(Url, _) ->
    {ok, _} = application:ensure_all_started([ssl, inets]),
    Ssl = [{ssl, [{verify, verify_peer}, {cacerts, public_key:cacerts_get()},
                  {customize_hostname_check, [{match_fun, public_key:pkix_verify_hostname_match_fun(https)}]}]}],
    case httpc:request(get, {binary_to_list(Url), [{"accept", "application/json"}]},
                       [{timeout, 5000}, {connect_timeout, 2000}, {autoredirect, false} | Ssl],
                       [{body_format, binary}]) of
        {ok, {{_, 200, _}, _, Body}} -> {ok, Body};
        _ -> error
    end.

%% JWKS の EC P-256 の鍵だけを {kid => {<<4, X, Y>>, secp256r1}} の形に
parse_jwks(Body) ->
    try
        #{<<"keys">> := List} = json:decode(Body),
        Keys = maps:from_list(
                 [{Kid, <<4, (b64(X))/binary, (b64(Y))/binary>>}
                  || #{<<"kty">> := <<"EC">>, <<"crv">> := <<"P-256">>, <<"kid">> := Kid, <<"x">> := X, <<"y">> := Y} <- List,
                     is_binary(Kid), byte_size(b64(X)) =:= 32, byte_size(b64(Y)) =:= 32]),
        {ok, Keys}
    catch _:_ -> error
    end.
