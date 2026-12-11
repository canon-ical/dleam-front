%% IdP の口の部品(契約 2026-11-20_03 front 便、設計 v4「21 の要件 v3 から受けた物」)。
%%
%% 画面専用にしない:画面の登録(dleam_screen)と、21 の「組織のユーザーの SQL の口」が同じ部品を呼ぶ。部品は 3 つ。
%%   verify/2       IdP の JWT を確かめる(dleam_idp_token:verify/2。idp 便の部品)。宛先 aud は設定の雛形 {id} を tenant id か database 名にした物
%%   authorize/3    token → 主体 → role(省けば結びが 1 つの物)→ **発行した role であること**(持ち主の role・DDL の口の role・出口の role・
%%                  予約名は断る)→ **主体がその role に結ばれていること** → 預かった鍵を復号、まで 1 回で。結びは要求のたびに台帳を引く
%%   credentials/2  (database, role) の預かった鍵を復号する(Worker から流す時の画面の role にも同じ道)
%% 誤りは {error, {HttpStatus, Code, Message}}(呼ぶ側が自分の口の形に直す)。issuer の一覧と aud の雛形は前段の設定(screen の節。dleam_screen:start/1)。
-module(dleam_idp_path).
-export([configure/1, verify/2, verify_viewer/4, viewer_audience/2, viewer_audience/3, audience/1, authorize/3, credentials/2, role_name/2, role_class/2, role_class/3]).

-define(CONF, dleam_idp_path_conf).

%% Conf = #{issuers => [{Iss, JwksUrl}], aud => <<"https://{id}.dleam.io">>, module => dleam_idp_token}
configure(Conf) -> persistent_term:put(?CONF, Conf), ok.

conf() -> persistent_term:get(?CONF, #{issuers => [], aud => <<"https://{id}.dleam.io">>, module => dleam_idp_token}).

%% 宛先:雛形の {id} を、経路表の tenant id(あれば)か database 名にした物
audience(Db) ->
    Id = case ets:whereis(dleam_route_ids) of
             undefined -> Db;
             _ -> case ets:match(dleam_route_ids, {'$1', Db}) of
                      [[I] | _] -> I;
                      [] -> Db
                  end
         end,
    binary:replace(maps:get(aud, conf()), <<"{id}">>, Id).

%% -> {ok, Claims} | {error, Reason}
verify(Token, Db) ->
    #{issuers := Issuers, module := Mod} = conf(),
    case Issuers of
        [] -> {error, no_issuer};
        _ ->
            try Mod:verify(Token, #{issuers => Issuers, aud => audience(Db)})
            catch _:_ -> {error, verifier_unavailable}
            end
    end.

%% 見る人の token(private 便。typ dleam-app-viewer+jwt)。宛先 aud は `https://<label>.<app_domain>`(Worker が host から決めた label)。
%% H7(H2 の host `<org>-<App の label>`):label は `<database の slug>-<App>` で、その database の org の、その App の host でなければ断る
%% (前は database の host `<名>-<slug>` を見ていて、H2 の新しい host の token を全部 bad_host で断っていた ── designated の App を誰も見られない)。
%% 別の App の host に出した token は、同じ org・同じ database でもこの App に通らない。**ここで見るのは形だけ**(host の表は Worker の KV で前段は持たない)。
%% -> {ok, Claims} | {error, Reason}。主体は Claims の iss・sub。
%% H7r2(P1-4):App を名指さない形(label から App を取り出す verify_viewer/3)は消した。/screen/meta の list も要求の App を名指す
verify_viewer(Token, Db, App, Label) ->
    #{issuers := Issuers, module := Mod} = conf(),
    case {Issuers, viewer_audience(Db, App, Label)} of
        {[], _} -> {error, no_issuer};
        {_, error} -> {error, bad_host};
        {_, {ok, Aud}} ->
            try Mod:verify(Token, #{issuers => Issuers, aud => Aud, kind => viewer})
            catch _:_ -> {error, verifier_unavailable}
            end
    end.

%% 見る人の宛先(App の host。H2・H7)。Label は後ろ付けの無い `<database の slug>-<App>`(Worker が送る KV の key の形)で、等しいかだけを見る。
%% staging(stgapp 便):host は `<label><label_suffix>.<app_domain>`(後ろ付けは前段が足す)。host の 1 つの label は 63 字まで(足した後で見る)
viewer_audience(Db, App, Label) when is_binary(Db), is_binary(App), is_binary(Label) ->
    C = conf(),
    Suffix = maps:get(label_suffix, C, <<>>),
    case slug_of(Db) of
        {ok, Slug} ->
            case re:run(App, <<"^[a-z][a-z0-9]{0,19}$">>, [{capture, none}]) =:= match
                 andalso Label =:= <<Slug/binary, "-", App/binary>> andalso byte_size(Label) + byte_size(Suffix) =< 63 of
                true -> {ok, <<"https://", Label/binary, Suffix/binary, ".", (maps:get(app_domain, C, <<"dleam.app">>))/binary>>};
                false -> error
            end;
        error -> error
    end;
viewer_audience(_, _, _) -> error.

%% database の host(`<名>-<slug>`、H2 の前の形)。今は host の形の照らし(dleam_screen:host_form の長さ)だけが引く。見る人の宛先には使わない
viewer_audience(Db, Label) when is_binary(Db), is_binary(Label) ->
    C = conf(),
    Suffix = maps:get(label_suffix, C, <<>>),
    case Label =:= binary:replace(Db, <<"_">>, <<"-">>, [global]) andalso byte_size(Label) + byte_size(Suffix) =< 63
         andalso re:run(Label, <<"^[a-z0-9]+(-[a-z0-9]+)*$">>, [{capture, none}]) =:= match of
        true -> {ok, <<"https://", Label/binary, Suffix/binary, ".", (maps:get(app_domain, C, <<"dleam.app">>))/binary>>};
        false -> error
    end;
viewer_audience(_, _) -> error.

%% console の pg_name `<名>_<slug>` の slug。-> {ok, Slug} | error
slug_of(Db) ->
    case re:run(Db, <<"^[a-z][a-z0-9]{0,19}_([a-z][a-z0-9]{2,19})$">>, [{capture, all_but_first, binary}]) of
        {match, [Slug]} -> {ok, Slug};
        nomatch -> error
    end.

%% Requested = undefined | label | <database>__<label>。-> {ok, #{iss, sub, claims, role, password}} | {error, {Status, Code, Message}}
authorize(Token, Db, Requested) ->
    try
        Claims = case verify(Token, Db) of
                     {ok, C} -> C;
                     {error, _} -> throw({err, {401, <<"bad_token">>, <<"the token is not valid">>}})
                 end,
        #{<<"iss">> := Iss, <<"sub">> := Sub} = Claims,
        Role = resolve_role(Db, Iss, Sub, Requested),
        case role_class(Db, Role) of
            issued -> ok;
            ledger_error -> throw({err, {503, <<"unavailable">>, <<"the screen ledger could not be read">>}});
            _ -> throw({err, {403, <<"role_not_allowed">>, <<"the IdP path can use only a role issued for this database">>}})
        end,
        case dleam_screen_db:bound(Db, Role, Iss, Sub) of
            true -> ok;
            false -> throw({err, {403, <<"not_bound">>, <<"your account is not bound to this role">>}});
            {error, _} -> throw({err, {503, <<"unavailable">>, <<"the screen ledger could not be read">>}})
        end,
        case credentials(Db, Role) of
            {ok, Password} -> {ok, #{iss => Iss, sub => Sub, claims => Claims, role => Role, password => Password}};
            {error, E} -> throw({err, E})
        end
    catch throw:{err, Failure} -> {error, Failure}
    end.

%% 省いて結びが 1 つならそれ、0 か 2 つ以上なら誤り
resolve_role(Db, Iss, Sub, Requested) ->
    case Requested of
        R when is_binary(R) ->
            case role_name(Db, R) of
                {ok, Full} -> Full;
                error -> throw({err, {400, <<"bad_role">>, <<"`role` must be a label or <database>__<label>">>}})
            end;
        undefined ->
            case dleam_screen_db:bound_roles(Db, Iss, Sub) of
                [One] -> One;
                [] -> throw({err, {403, <<"not_bound">>, <<"your account is not bound to any role in this database">>}});
                [_, _ | _] -> throw({err, {400, <<"role_required">>, <<"your account is bound to several roles here: pass `role`">>}});
                {error, _} -> throw({err, {503, <<"unavailable">>, <<"the screen ledger could not be read">>}})
            end;
        _ -> throw({err, {400, <<"bad_role">>, <<"`role` must be a string">>}})
    end.

%% 預かった鍵の復号。-> {ok, Password} | {error, {Status, Code, Message}}
credentials(Db, Role) ->
    case dleam_screen_db:key(Db, Role) of
        {Kid, Nonce, Ct} ->
            case dleam_crypt:decrypt(Db, Role, Kid, {Nonce, Ct}) of
                {ok, P} -> {ok, P};
                {error, Why} ->
                    logger:error("dleam idp path: the stored key of ~ts/~ts cannot be decrypted (~p)", [Db, Role, Why]),
                    {error, {503, <<"key_unreadable">>, <<"the stored key cannot be read; the owner must rotate the role's key">>}}
            end;
        none -> {error, {409, <<"no_stored_key">>, <<"no key is stored for this role; the owner must rotate the role's key">>}};
        {error, _} -> {error, {503, <<"unavailable">>, <<"the screen ledger could not be read">>}}
    end.

%% label か完全な名を <database>__<label> にする。形が違えば error
role_name(Db, Role) when is_binary(Db), is_binary(Role) ->
    case re:run(Role, <<"^[a-z][a-z0-9]{0,15}$">>, [{capture, none}]) of
        match -> {ok, <<Db/binary, "__", Role/binary>>};
        nomatch ->
            case binary:split(Role, <<"__">>) of
                [Db, Label] ->
                    case re:run(Label, <<"^[a-z][a-z0-9]{0,15}$">>, [{capture, none}]) of
                        match -> {ok, Role};
                        nomatch -> error
                    end;
                _ -> error
            end
    end.

%% 画面の role・IdP の道の role にしてよいか。owner(持ち主の role = database 名)| issued(台帳にある発行した role)| denied | ledger_error
%% DDL の口の role・出口の role・予約名・台帳に無い名は denied
role_class(Db, Role) -> role_class(Db, Role, fun() -> dleam_screen_db:issued_role(Db, Role) end).

role_class(Db, Role, Issued) ->
    case dleam_reserved:sql_refusal(Db, Role) =/= <<>> orelse dleam_ddl:is_role(Db, Role) of
        true -> denied;
        false when Role =:= Db -> owner;
        false ->
            case Issued() of
                true -> issued;
                {error, _} -> ledger_error;
                _ -> denied
            end
    end.
