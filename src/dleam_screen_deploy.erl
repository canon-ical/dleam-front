%% 置く側の Worker(`app/deploy/`、`dleam-app-deploy`)を叩く(契約 2026-11-20_03 deploy-a 便)。
%%
%% 前段の設定 `screen.deploy: {url, token_file}`。token は `Authorization: Bearer` で送る(Worker は sha256 だけを持つ)。
%% **台帳の取引の中から呼ばない**(台帳の接続は 1 本を gen_server が順に流すので、外へ出ると全部の台帳の読み書きが止まる)。
%% 送るのは database・App の名・sha256・HTML だけ(客の鍵・接続文字列は送らない)。
%% H1a(H2 のゲート 2 の P1-1):置く側の口は App の形(impl/dleam-h2 の app/deploy/src/index.js)。欄 `screen` は置く側が 400 unknown_field、/copy は無い。
%%   jev/2     [{App, Sha, Html}] を 1 App ずつ /jev {db, app, sha256, html} → {ok, app, verdict, categories, truncated, parts}。
%%             → {ok, [#{name, verdict, categories, truncated}]} | {error, {too_large, [App]} | unavailable}
%%   put/4     /put {db, app, sha256, html} → ok | {error, bad | unavailable}
%%   get/3     /get {db, app, sha256} → {ok, Html} | {error, not_found | unavailable}
%%   delete/2  (Db, undefined)       /delete {db}               database の全部(host の行は置く側が消さない ── console の /host-delete)
%%             (Db, {app, App})      /delete {db, app}          App の全部(app_drop の後)
%%             (Db, {App, [Sha]})    /delete {db, app, sha256s} 名指した版の object だけ
%%             → ok | {error, unavailable}(落ちても台帳は戻さない。infra/screen-r2-sweep.sh が拾う)
-module(dleam_screen_deploy).
-export([configure/1, configured/0, jev/2, put/4, get/3, delete/2]).

-define(CONF, dleam_screen_deploy_conf).
-define(JEV_TIMEOUT_MS, 55000).
-define(TIMEOUT_MS, 15000).
-define(MAX_RESPONSE, 33554432).
%% Accept を明示して送る(便 Tgt)。httpc は Accept を送らず、置く側の Worker の応答に Cloudflare(Web Analytics)が script を差し込む元になる。
%% /get は application/octet-stream の byte、他の口は JSON。text/html は求めない
-define(ACCEPT, "application/octet-stream, application/json").

%% Conf = undefined | #{url := binary(), token := binary()}
configure(Conf) -> persistent_term:put(?CONF, Conf), ok.

configured() -> persistent_term:get(?CONF, undefined) =/= undefined.

conf() -> persistent_term:get(?CONF, undefined).

call(Path, Body, TimeoutMs) ->
    case conf() of
        undefined -> {error, not_configured};
        #{url := Url, token := Token} ->
            Req = {binary_to_list(<<(trim_slash(Url))/binary, Path/binary>>),
                   [{"authorization", "Bearer " ++ binary_to_list(Token)}, {"accept", ?ACCEPT}],
                   "application/json", iolist_to_binary(json:encode(Body))},
            %% https は証明書と host 名を確かめる(dleam_idp_token の JWKS の引きと同じ。token と HTML を中間に渡さない)
            {ok, _} = application:ensure_all_started([ssl, inets]),
            Ssl = [{ssl, [{verify, verify_peer}, {cacerts, public_key:cacerts_get()},
                          {customize_hostname_check, [{match_fun, public_key:pkix_verify_hostname_match_fun(https)}]}]}],
            try httpc:request(post, Req, [{timeout, TimeoutMs}, {connect_timeout, 3000}, {autoretry, 0}, {autoredirect, false} | Ssl],
                              [{body_format, binary}]) of
                {ok, {{_, Status, _}, _Headers, RBody}} when byte_size(RBody) =< ?MAX_RESPONSE -> {ok, Status, RBody};
                {ok, _} -> {error, too_large};
                {error, Why} -> {error, Why}
            catch _:Why -> {error, Why}
            end
    end.

trim_slash(U) ->
    case binary:last(U) of
        $/ -> binary:part(U, 0, byte_size(U) - 1);
        _ -> U
    end.

decode(Bin) ->
    try json:decode(Bin) of
        #{} = M -> {ok, M};
        _ -> error
    catch _:_ -> error
    end.

jev(Db, Apps) -> jev(Db, Apps, []).

%% 1 App ずつ聞く(置く側の /jev は 1 App = 1 画面の HTML を 1 つ受ける)。1 つでも届かなければ unavailable、片の多すぎる App は too_large
jev(_Db, [], Acc) -> {ok, lists:reverse(Acc)};
jev(Db, [{App, Sha, Html} | Rest], Acc) ->
    Body = #{<<"db">> => Db, <<"app">> => App, <<"sha256">> => Sha, <<"html">> => Html},
    case call(<<"/jev">>, Body, ?JEV_TIMEOUT_MS) of
        {ok, 200, R} ->
            case decode(R) of
                {ok, #{<<"app">> := App, <<"verdict">> := V, <<"categories">> := C} = E}
                  when (V =:= <<"pass">> orelse V =:= <<"block">>) andalso is_list(C) ->
                    jev(Db, Rest, [#{name => App, verdict => V, categories => C, truncated => maps:get(<<"truncated">>, E, false)} | Acc]);
                _ -> unavailable(jev, bad_answer)
            end;
        {ok, 400, R} ->
            %% 片が 8 を越える App(r2、柏木のゲート 2 P1-1)。Jev に掛けていない
            case decode(R) of
                {ok, #{<<"error">> := <<"too_large_for_review">>}} -> {error, {too_large, [App]}};
                _ -> unavailable(jev, {ok, 400, R})
            end;
        Other -> unavailable(jev, Other)
    end.

put(Db, App, Sha, Html) ->
    case call(<<"/put">>, #{<<"db">> => Db, <<"app">> => App, <<"sha256">> => Sha, <<"html">> => Html}, ?TIMEOUT_MS) of
        {ok, 200, _} -> ok;
        {ok, 400, _} = Bad -> logger:error("dleam screen deploy: /put refused ~ts/~ts: ~p", [Db, App, trim(Bad)]), {error, bad};
        Other -> unavailable(put, Other)
    end.

get(Db, App, Sha) ->
    case call(<<"/get">>, #{<<"db">> => Db, <<"app">> => App, <<"sha256">> => Sha}, ?TIMEOUT_MS) of
        {ok, 200, Html} ->
            %% 名(sha256)と中身を照らしてから使う(置き場の取り違え・壊れを通さない)
            case hex(crypto:hash(sha256, Html)) of
                Sha -> {ok, Html};
                _ -> logger:error("dleam screen deploy: the object ~ts/~ts/~ts does not match its name", [Db, App, Sha]), {error, unavailable}
            end;
        {ok, 404, _} -> {error, not_found};
        Other -> unavailable(get, Other)
    end.

%% delete(Db, undefined):database の全部(DB の消しの後)。delete(Db, {app, App}):App の全部(app_drop の後)。
%% delete(Db, {App, Shas}):その App の名指した sha256 の object だけ(版の消しの後。r2、柏木のゲート 2 P1-3 ── prefix ごとに消すと、
%% 同時に通った register の新しい版の object まで消える)
delete(Db, Which) ->
    Body = case Which of
               undefined -> #{<<"db">> => Db};
               {app, App} -> #{<<"db">> => Db, <<"app">> => App};
               {App, Shas} when is_list(Shas) -> #{<<"db">> => Db, <<"app">> => App, <<"sha256s">> => Shas}
           end,
    case call(<<"/delete">>, Body, ?TIMEOUT_MS) of
        {ok, 200, _} -> ok;
        Other -> unavailable(delete, Other)
    end.

unavailable(What, Why) ->
    logger:error("dleam screen deploy: ~p failed: ~p", [What, trim(Why)]),
    {error, unavailable}.

trim({ok, S, B}) when is_binary(B) -> {ok, S, binary:part(B, 0, min(300, byte_size(B)))};
trim(X) -> X.

hex(Bin) -> iolist_to_binary([io_lib:format("~2.16.0b", [B]) || <<B>> <= Bin]).
