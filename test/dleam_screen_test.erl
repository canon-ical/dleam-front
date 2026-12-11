%% 画面の口の単体試験(Postgres は要らない部分。台帳・登録・流しは test/ci/screen-front.sh が本物の台で通す)。
-module(dleam_screen_test).
-include_lib("eunit/include/eunit.hrl").

keyfile(Content, Mode) ->
    Dir = filename:join(os:getenv("TMPDIR", "."), "dleam_screen_test"),
    ok = filelib:ensure_path(Dir),
    Path = filename:join(Dir, "k" ++ integer_to_list(erlang:unique_integer([positive]))),
    ok = file:write_file(Path, Content),
    ok = file:change_mode(Path, Mode),
    Path.

b64(B) -> base64:encode(B).

%% ---------------------------------------------------------------- 暗号

crypt_roundtrip_and_aad_test() ->
    K = crypto:strong_rand_bytes(32),
    ok = dleam_crypt:load(keyfile(<<"k1 ", (b64(K))/binary, "\n">>, 8#600)),
    {ok, <<"k1">>} = dleam_crypt:current_kid(),
    {ok, Kid, Nonce, Ct} = dleam_crypt:encrypt(<<"shop">>, <<"shop__r1">>, <<"s3cret">>),
    ?assertEqual({ok, <<"s3cret">>}, dleam_crypt:decrypt(<<"shop">>, <<"shop__r1">>, Kid, {Nonce, Ct})),
    %% 行の取り違え(別の role・別の database)では復号できない(aad)
    ?assertEqual({error, bad_ciphertext}, dleam_crypt:decrypt(<<"shop">>, <<"shop__r2">>, Kid, {Nonce, Ct})),
    ?assertEqual({error, bad_ciphertext}, dleam_crypt:decrypt(<<"other">>, <<"shop__r1">>, Kid, {Nonce, Ct})),
    %% 暗号文を 1 byte 替えても通らない(GCM の tag)
    <<First, Rest/binary>> = Ct,
    ?assertEqual({error, bad_ciphertext}, dleam_crypt:decrypt(<<"shop">>, <<"shop__r1">>, Kid, {Nonce, <<(First bxor 1), Rest/binary>>})),
    %% 平文が暗号文に現れない
    ?assertEqual(nomatch, binary:match(Ct, <<"s3cret">>)),
    ?assertEqual({error, unknown_kid}, dleam_crypt:decrypt(<<"shop">>, <<"shop__r1">>, <<"zz">>, {Nonce, Ct})).

crypt_rotation_keeps_old_keys_test() ->
    K1 = crypto:strong_rand_bytes(32), K2 = crypto:strong_rand_bytes(32),
    ok = dleam_crypt:load(keyfile(<<"old ", (b64(K1))/binary, "\n">>, 8#600)),
    {ok, Kid1, N1, C1} = dleam_crypt:encrypt(<<"d">>, <<"d">>, <<"pw">>),
    %% 先頭に新しい行を足す:新しい鍵で暗号にし、古い行でも復号できる
    ok = dleam_crypt:load(keyfile(<<"new ", (b64(K2))/binary, "\n# old\nold ", (b64(K1))/binary, "\n">>, 8#600)),
    ?assertEqual({ok, <<"new">>}, dleam_crypt:current_kid()),
    ?assertEqual({ok, <<"pw">>}, dleam_crypt:decrypt(<<"d">>, <<"d">>, Kid1, {N1, C1})),
    {ok, Kid2, _, _} = dleam_crypt:encrypt(<<"d">>, <<"d">>, <<"pw">>),
    ?assertEqual(<<"new">>, Kid2),
    %% 古い行を消せば古い暗号文は復号できない(rekey の後に消す)
    ok = dleam_crypt:load(keyfile(<<"new ", (b64(K2))/binary, "\n">>, 8#600)),
    ?assertEqual({error, unknown_kid}, dleam_crypt:decrypt(<<"d">>, <<"d">>, Kid1, {N1, C1})).

crypt_refuses_bad_key_files_test() ->
    K = crypto:strong_rand_bytes(32),
    ?assertEqual({error, insecure_mode}, dleam_crypt:load(keyfile(<<"k ", (b64(K))/binary>>, 8#644))),
    ?assertEqual({error, insecure_mode}, dleam_crypt:load(keyfile(<<"k ", (b64(K))/binary>>, 8#640))),
    ?assertEqual({error, bad_key_size}, dleam_crypt:load(keyfile(<<"k ", (b64(<<"short">>))/binary>>, 8#600))),
    ?assertEqual({error, empty}, dleam_crypt:load(keyfile(<<"# nothing\n">>, 8#600))),
    ?assertEqual({error, duplicate_kid}, dleam_crypt:load(keyfile(<<"k ", (b64(K))/binary, "\nk ", (b64(K))/binary, "\n">>, 8#600))),
    ?assertEqual({error, enoent}, dleam_crypt:load("/nonexistent/dleam-ledger.key")).

%% ---------------------------------------------------------------- 署名

keypair() ->
    {Pub, Priv} = crypto:generate_key(eddsa, ed25519),
    {Pub, Priv}.

sig_purpose_and_keys_test() ->
    {WPub, WPriv} = keypair(),
    {CPub, CPriv} = keypair(),
    {OtherPub, _} = keypair(),
    ok = dleam_screen_sig:configure(#{worker_keys => [{<<"w1">>, WPub}, {<<"w2">>, OtherPub}], company_keys => [{<<"c1">>, CPub}]}),
    Body = <<"{\"db\":\"a\"}">>,
    S = fun(Priv, Purpose, Kid) -> <<Kid/binary, ".", (dleam_screen_sig:sign(Priv, Purpose, Body))/binary>> end,
    ?assertEqual(ok, dleam_screen_sig:verify(worker_keys, <<"screen-run">>, {S(WPriv, <<"screen-run">>, <<"w1">>), Body})),
    %% 公開鍵を 2 本並べて回す:kid で引く
    ?assertEqual({error, bad_signature}, dleam_screen_sig:verify(worker_keys, <<"screen-run">>, {S(WPriv, <<"screen-run">>, <<"w2">>), Body})),
    ?assertEqual({error, unknown_kid}, dleam_screen_sig:verify(worker_keys, <<"screen-run">>, {S(WPriv, <<"screen-run">>, <<"w3">>), Body})),
    %% 用途を取り違えた署名・鍵の組を取り違えた署名は通らない
    ?assertEqual({error, bad_signature}, dleam_screen_sig:verify(worker_keys, <<"screen-admin">>, {S(WPriv, <<"screen-run">>, <<"w1">>), Body})),
    ?assertEqual({error, unknown_kid}, dleam_screen_sig:verify(company_keys, <<"screen-admin">>, {S(WPriv, <<"screen-admin">>, <<"w1">>), Body})),
    ?assertEqual(ok, dleam_screen_sig:verify(company_keys, <<"screen-admin">>, {S(CPriv, <<"screen-admin">>, <<"c1">>), Body})),
    %% 本文を 1 文字替えれば通らない
    ?assertEqual({error, bad_signature}, dleam_screen_sig:verify(worker_keys, <<"screen-run">>, {S(WPriv, <<"screen-run">>, <<"w1">>), <<"{\"db\":\"b\"}">>})),
    ?assertEqual({error, bad_signature}, dleam_screen_sig:verify(worker_keys, <<"screen-run">>, {<<"garbage">>, Body})),
    ?assertEqual({error, bad_signature}, dleam_screen_sig:verify(worker_keys, <<"screen-run">>, {<<>>, Body})).

%% 読みの口(screen-meta)の署名:run の鍵の組とは別で、用途も別。run の署名で読めず、meta の署名で流せない(便 worker)
sig_meta_is_separate_test() ->
    {RPub, RPriv} = keypair(),
    {MPub, MPriv} = keypair(),
    ok = dleam_screen_sig:configure(#{worker_keys => [{<<"w1">>, RPub}], worker_meta_keys => [{<<"m1">>, MPub}], company_keys => []}),
    Body = <<"{\"op\":\"screen\"}">>,
    S = fun(Priv, Purpose, Kid) -> <<Kid/binary, ".", (dleam_screen_sig:sign(Priv, Purpose, Body))/binary>> end,
    ?assertEqual(ok, dleam_screen_sig:verify(worker_meta_keys, <<"screen-meta">>, {S(MPriv, <<"screen-meta">>, <<"m1">>), Body})),
    %% run の鍵で署名した meta・meta の鍵で署名した run は通らない(鍵の組が別)
    ?assertEqual({error, unknown_kid}, dleam_screen_sig:verify(worker_meta_keys, <<"screen-meta">>, {S(RPriv, <<"screen-meta">>, <<"w1">>), Body})),
    ?assertEqual({error, unknown_kid}, dleam_screen_sig:verify(worker_keys, <<"screen-run">>, {S(MPriv, <<"screen-run">>, <<"m1">>), Body})),
    %% 同じ鍵でも用途を取り違えた署名は通らない
    ?assertEqual({error, bad_signature}, dleam_screen_sig:verify(worker_meta_keys, <<"screen-meta">>, {S(MPriv, <<"screen-run">>, <<"m1">>), Body})),
    %% meta の鍵を 1 本も持たない前段は、何を送られても読ませない
    ok = dleam_screen_sig:configure(#{worker_keys => [{<<"w1">>, RPub}], company_keys => []}),
    ?assertEqual({error, bad_signature}, dleam_screen_sig:verify(worker_meta_keys, <<"screen-meta">>, {S(MPriv, <<"screen-meta">>, <<"m1">>), Body})).

sig_exp_window_test() ->
    Now = 1000000,
    ?assertEqual(ok, dleam_screen_sig:check_exp(Now + 60, Now)),
    ?assertEqual(ok, dleam_screen_sig:check_exp(Now + 90, Now)),
    ?assertEqual({error, expired}, dleam_screen_sig:check_exp(Now, Now)),
    ?assertEqual({error, expired}, dleam_screen_sig:check_exp(Now - 5, Now)),
    ?assertEqual({error, exp_too_far}, dleam_screen_sig:check_exp(Now + 91, Now)),
    ?assertEqual({error, bad_exp}, dleam_screen_sig:check_exp(<<"x">>, Now)),
    ?assertEqual({error, bad_exp}, dleam_screen_sig:check_exp(undefined, Now)).

%% 署名つきの要求の再送:同じ request_id は 1 度だけ
sig_replay_test() ->
    ok = dleam_screen_sig:configure(#{worker_keys => [], company_keys => []}),
    Id = <<"rq-", (integer_to_binary(erlang:unique_integer([positive])))/binary>>,
    Now = erlang:system_time(second),
    ?assert(dleam_screen_sig:first_use(Id, Now + 60, Now)),
    ?assertNot(dleam_screen_sig:first_use(Id, Now + 60, Now)),
    ?assert(dleam_screen_sig:first_use(<<Id/binary, "x">>, Now + 60, Now)).

%% 検査の process の同時数の上限(超えたら busy。終われば戻る)
check_concurrency_cap_test_() ->
    Bin = filename:join([os:getenv("DLEAM_CHECK_BIN", "../app/check/target/release/dleam-app-check")]),
    case filelib:is_regular(Bin) of
        %% 黙って 0 本にしない(契約 2026-12-02_01 の鷹野の知らせ:binary が無い台で gleam test の数が 2 本減ったまま通った)。
        %% 落とす。run.sh は gleam-test の前に screen-check-build を流す
        false -> [fun() -> erlang:error({dleam_app_check_missing, iolist_to_binary(Bin), <<"app/check で cargo build --release --bin dleam-app-check するか、DLEAM_CHECK_BIN で渡す">>}) end];
        true ->
            [fun() ->
                 Dir = filename:join(os:getenv("TMPDIR", "."), "dleam_screen_check_cap"),
                 %% 上限は 4。1 秒かかる script を検査の代わりにして 6 本同時に走らせる
                 ok = filelib:ensure_path(Dir),
                 Slow = filename:join(Dir, "slow.sh"),
                 ok = file:write_file(Slow, "#!/bin/sh
sleep 1
echo '{}'
"),
                 ok = file:change_mode(Slow, 8#755),
                 ok = dleam_screen_check:configure(#{bin => Slow, work_dir => Dir}),
                 Req = <<"1">>,
                 Self = self(),
                 Pids = [spawn(fun() -> Self ! {done, self(), dleam_screen_check:run(Req)} end) || _ <- lists:seq(1, 6)],
                 Results = [receive {done, P, R} -> R after 30000 -> timeout end || P <- Pids],
                 ?assert(lists:member({error, busy}, Results)),
                 %% 終われば、また走らせられる(数が戻っている)
                 ?assertNotEqual({error, busy}, dleam_screen_check:run(Req)),
                 ok = dleam_screen_check:configure(#{bin => Bin, work_dir => Dir})
             end]
    end.

%% ---------------------------------------------------------------- 接続文字列・role の名

parse_conn_test() ->
    ?assertEqual({ok, <<"shop__r1">>, <<"p@ss">>, <<"shop">>}, dleam_screen_http:parse_conn(<<"postgres://shop__r1:p%40ss@x/shop">>)),
    ?assertEqual({ok, <<"shop">>, <<"pw">>, <<"shop">>}, dleam_screen_http:parse_conn(<<"postgresql://shop:pw@h:5432/shop?sslmode=require">>)),
    ?assertEqual(error, dleam_screen_http:parse_conn(<<"http://shop:pw@x/shop">>)),
    ?assertEqual(error, dleam_screen_http:parse_conn(<<"postgres://shop@x/shop">>)),
    ?assertEqual(error, dleam_screen_http:parse_conn(<<"postgres://shop:@x/shop">>)),
    %% 制御文字(NUL)を含む名は断る(/sql と同じ縛り)
    ?assertEqual(error, dleam_screen_http:parse_conn(<<"postgres://shop%00:pw@x/shop">>)),
    ?assertEqual(error, dleam_screen_http:parse_conn(<<"postgres://shop:pw@x/sh%0Aop">>)),
    ?assertEqual(error, dleam_screen_http:parse_conn(<<"garbage">>)).

role_name_test() ->
    ?assertEqual({ok, <<"shop__r1">>}, dleam_idp_path:role_name(<<"shop">>, <<"r1">>)),
    ?assertEqual({ok, <<"shop__r1">>}, dleam_idp_path:role_name(<<"shop">>, <<"shop__r1">>)),
    %% 別の database の role の名は通らない
    ?assertEqual(error, dleam_idp_path:role_name(<<"shop">>, <<"other__r1">>)),
    ?assertEqual(error, dleam_idp_path:role_name(<<"shop">>, <<"R1">>)),
    ?assertEqual(error, dleam_idp_path:role_name(<<"shop">>, <<"r_1">>)),
    ?assertEqual(error, dleam_idp_path:role_name(<<"shop">>, <<"shop__">>)),
    %% 長すぎる label・大文字・下線は断る(<database>__<label> の label は ^[a-z][a-z0-9]{0,15}$)
    ?assertEqual(error, dleam_idp_path:role_name(<<"shop">>, <<"abcdefghijklmnopq">>)).

%% 画面の role にできるのは持ち主の role と台帳にある発行した role だけ。DDL の口・出口・予約名・台帳に無い名は denied
role_class_test() ->
    ok = dleam_ddl:start(#{role_prefix => <<"dleam_ddl_">>, deadline_ms => 90000, base_deadline_ms => 11000,
                           statement_timeout_ms => 85000, concurrency => 1, ddl_target => #{}}),
    Issued = fun(Set) -> fun() -> Set end end,
    C = fun(Db, Role, Set) -> dleam_idp_path:role_class(Db, Role, Issued(Set)) end,
    ?assertEqual(owner, C(<<"shop">>, <<"shop">>, false)),
    ?assertEqual(issued, C(<<"shop">>, <<"shop__r1">>, true)),
    ?assertEqual(denied, C(<<"shop">>, <<"shop__r1">>, false)),
    ?assertEqual(denied, C(<<"shop">>, <<"dleam_ddl_shop">>, true)),
    ?assertEqual(denied, C(<<"shop">>, <<"shop_exit">>, true)),
    ?assertEqual(denied, C(<<"shop">>, <<"postgres">>, true)),
    ?assertEqual(denied, C(<<"dleam_meter">>, <<"dleam_meter">>, true)),
    ?assertEqual(ledger_error, C(<<"shop">>, <<"shop__r1">>, {error, x})).

%% ---------------------------------------------------------------- 印の値と引数の数

stmt(N, Marks) -> #{nparams => N, marks => Marks}.
%% H1a:印 @screen の値は App の名(ctx の鍵は app)
ctx() -> #{visitor => #{id => <<"a_42">>, name => <<"Ann">>, kind => <<"account">>}, app => <<"orders">>}.

stage_params_test() ->
    Marks = [#{<<"name">> => <<"screen">>, <<"param">> => 3}, #{<<"name">> => <<"visitor">>, <<"param">> => 2}],
    ?assertEqual([{some, <<"x">>}, {some, <<"a_42">>}, {some, <<"orders">>}],
                 dleam_screen:stage_params([<<"x">>], stmt(1, Marks), ctx())),
    ?assertEqual([none, {some, <<"7">>}], dleam_screen:stage_params([null, 7], stmt(2, []), ctx())),
    %% 引数の数が違えば 400(多くても少なくても。訪問者は印の値を送れない)
    ?assertThrow({http, 400, _}, dleam_screen:stage_params([<<"x">>, <<"extra">>], stmt(1, Marks), ctx())),
    ?assertThrow({http, 400, _}, dleam_screen:stage_params([], stmt(1, Marks), ctx())),
    %% 値の型:object・配列は断る
    ?assertThrow({http, 400, _}, dleam_screen:stage_params([#{<<"a">> => 1}], stmt(1, []), ctx())),
    ?assertThrow({http, 400, _}, dleam_screen:stage_params([[1]], stmt(1, []), ctx())),
    %% 登録の印の番号が N + 1 から並んでいなければ 500(検査の保証が破れている)
    ?assertThrow({http, 500, _}, dleam_screen:stage_params([<<"x">>], stmt(1, [#{<<"name">> => <<"visitor">>, <<"param">> => 5}]), ctx())).

%% 登録の時の権限の引き(PG には流さない):文の種類と読み書きの別から要る権限
privilege_need_test() ->
    ?assertEqual([<<"SELECT">>], dleam_screen:privilege_need(<<"select">>, <<"read">>)),
    ?assertEqual([<<"INSERT">>], dleam_screen:privilege_need(<<"insert">>, <<"write">>)),
    ?assertEqual([<<"SELECT">>, <<"UPDATE">>], dleam_screen:privilege_need(<<"update">>, <<"read_write">>)),
    ?assertEqual([<<"SELECT">>, <<"DELETE">>], dleam_screen:privilege_need(<<"delete">>, <<"read_write">>)),
    %% WITH の中で書く SELECT(kind = select、write の表がある)は INSERT・UPDATE・DELETE のどれか
    ?assertEqual([<<"any_write">>], dleam_screen:privilege_need(<<"select">>, <<"write">>)).

%% ---------------------------------------------------------------- 設定

config_test() ->
    {Pub, _} = keypair(),
    P = base64:encode(Pub, #{mode => urlsafe, padding => false}),
    Good = #{<<"ledger">> => #{<<"user">> => <<"u">>, <<"password">> => <<"p">>, <<"database">> => <<"dleam_ledger">>},
             <<"screen">> => #{<<"worker_keys">> => [#{<<"kid">> => <<"w1">>, <<"pub">> => P}],
                               <<"company_keys">> => [#{<<"kid">> => <<"c1">>, <<"pub">> => P}],
                               <<"issuers">> => [#{<<"iss">> => <<"https://console.dleam.io">>, <<"jwks">> => <<"https://console.dleam.io/jwks">>}]}},
    {ok, Conf} = dleam_screen:parse_config(Good),
    ?assertEqual([{<<"w1">>, Pub}], maps:get(worker_keys, Conf)),
    ?assertEqual([], maps:get(worker_meta_keys, Conf)),
    WithMeta = Good#{<<"screen">> := (maps:get(<<"screen">>, Good))#{<<"worker_meta_keys">> => [#{<<"kid">> => <<"m1">>, <<"pub">> => P}]}},
    {ok, Conf2} = dleam_screen:parse_config(WithMeta),
    ?assertEqual([{<<"m1">>, Pub}], maps:get(worker_meta_keys, Conf2)),
    BadMeta = Good#{<<"screen">> := (maps:get(<<"screen">>, Good))#{<<"worker_meta_keys">> => [#{<<"kid">> => <<"m1">>, <<"pub">> => <<"AAAA">>}]}},
    ?assertMatch({error, _}, dleam_screen:parse_config(BadMeta)),
    ?assertEqual([{<<"https://console.dleam.io">>, <<"https://console.dleam.io/jwks">>}], maps:get(issuers, Conf)),
    ?assertEqual(disabled, dleam_screen:parse_config(maps:remove(<<"ledger">>, Good))),
    %% ledger はあるのに screen が無い・Worker の公開鍵が無い・公開鍵が 32 byte でない:起動しない(黙って署名なしにならない)
    ?assertMatch({error, _}, dleam_screen:parse_config(maps:remove(<<"screen">>, Good))),
    NoWorker = Good#{<<"screen">> := (maps:get(<<"screen">>, Good))#{<<"worker_keys">> := []}},
    ?assertMatch({error, _}, dleam_screen:parse_config(NoWorker)),
    Short = Good#{<<"screen">> := (maps:get(<<"screen">>, Good))#{<<"worker_keys">> := [#{<<"kid">> => <<"w">>, <<"pub">> => <<"AAAA">>}]}},
    ?assertMatch({error, _}, dleam_screen:parse_config(Short)).

%% ---------------------------------------------------------------- 検査の process(外の実行ファイル)

check_runner_test_() ->
    Bin = filename:join([os:getenv("DLEAM_CHECK_BIN", "../app/check/target/release/dleam-app-check")]),
    case filelib:is_regular(Bin) of
        %% 黙って 0 本にしない(契約 2026-12-02_01 の鷹野の知らせ:binary が無い台で gleam test の数が 2 本減ったまま通った)。
        %% 落とす。run.sh は gleam-test の前に screen-check-build を流す
        false -> [fun() -> erlang:error({dleam_app_check_missing, iolist_to_binary(Bin), <<"app/check で cargo build --release --bin dleam-app-check するか、DLEAM_CHECK_BIN で渡す">>}) end];
        true ->
            [fun() ->
                 Dir = filename:join(os:getenv("TMPDIR", "."), "dleam_screen_check_test"),
                 ok = dleam_screen_check:configure(#{bin => Bin, work_dir => Dir}),
                 Req = json:encode(#{<<"screens">> => [#{<<"name">> => <<"a">>,
                                                          <<"html">> => <<"<script type=\"application/sql\" id=\"x\">select $1::text, @visitor</script>">>}]}),
                 {ok, #{<<"ok">> := true, <<"screens">> := [#{<<"statements">> := [S]}]}} = dleam_screen_check:run(iolist_to_binary(Req)),
                 %% 登録するのは検査の body(印は $2::text に書き替わっている)
                 ?assertEqual(<<"select $1::text, $2::text">>, maps:get(<<"body">>, S)),
                 ?assertEqual(1, maps:get(<<"args">>, S)),
                 %% 作業の file は残らない
                 ?assertEqual({ok, []}, file:list_dir(Dir)),
                 %% 検査の誤りは ok = false の結果(走れなかったのではない)
                 Bad = json:encode(#{<<"screens">> => [#{<<"name">> => <<"a">>,
                                                          <<"html">> => <<"<script type=\"application/sql\" id=\"x\">select set_config('a','b',true)</script>">>}]}),
                 {ok, #{<<"ok">> := false}} = dleam_screen_check:run(iolist_to_binary(Bad)),
                 %% 読めない要求は exit 2 の bad_request の JSON
                 {ok, #{<<"ok">> := false}} = dleam_screen_check:run(<<"not json">>)
             end]
    end.


%% ---------------------------------------------------------------- 当社の署名の口の dbs(keys2 便 P1-1・P1-2)

route_setup(Rows) ->
    dleam_route:setup_tables(),
    persistent_term:put(dleam_route_on, true),
    persistent_term:put(dleam_route_conf, #{cluster => <<"c1">>, clusters => #{<<"c2">> => <<"https://c2/sql">>},
                                            id_domain => <<"dleam.io">>, retry_after_s => 30, stale_retry_after_s => 5,
                                            ping_ms => 30000, poll_ms => 60000}),
    ets:insert(dleam_route_tab, {'$version', -1}),
    ets:delete(dleam_route_tab, '$generation'),
    ets:insert(dleam_route_tab, {'$confirmed', erlang:system_time(millisecond)}),
    dleam_route:apply_diff(#{<<"version">> => 0, <<"full">> => true, <<"tenants">> => []}),
    applied = dleam_route:apply_diff(#{<<"version">> => 1, <<"tenants">> =>
        [#{<<"database">> => Db, <<"role">> => Db, <<"owner">> => Owner, <<"state">> => State, <<"tenant_id">> => <<"id_", Db/binary>>,
           <<"fence">> => Fence} || {Db, Owner, State, Fence} <- [route_row(R) || R <- Rows]]}).

route_row({Db, Owner, State}) -> {Db, Owner, State, null};
%% 柵の行(DO の行の `fence` の形のまま。時刻は route/src/index.js の toISOString の字)。To = null は消しの柵(console の db_delete)、名は移しの柵
route_row({Db, Owner, fenced, To}) ->
    {Db, Owner, <<"fenced">>, #{<<"id">> => <<"F_", Db/binary>>, <<"to">> => To, <<"set_at">> => <<"2026-11-28T03:40:00.000Z">>,
                                <<"drained_at">> => <<"2026-11-28T03:40:00.100Z">>, <<"drained_by">> => Owner}}.

route_teardown() -> persistent_term:put(dleam_route_on, false).

each_db_writes_only_own_cluster_test() ->
    route_setup([{<<"mine">>, <<"c1">>, <<"owned">>}, {<<"theirs">>, <<"c2">>, <<"owned">>}]),
    try
        Self = self(),
        Write = fun(Db) -> Self ! {wrote, Db}, {ok, 1} end,
        %% 他のクラスタの database は書かずに other_cluster で返す。応答の dbs に全部の database の結果が並ぶ(順は要求の順)
        {409, Body} = dleam_screen:each_db([<<"theirs">>, <<"mine">>, <<"unlisted">>], http, Write),
        ?assertEqual(<<"other_cluster">>, maps:get(error, Body)),
        ?assertEqual([#{db => <<"theirs">>, error => <<"other_cluster">>}, #{db => <<"mine">>, changed => 1},
                      #{db => <<"unlisted">>, changed => 1}], maps:get(dbs, Body)),
        receive {wrote, <<"theirs">>} -> error(wrote_other_cluster) after 0 -> ok end,
        receive {wrote, <<"mine">>} -> ok after 0 -> error(not_written) end,
        %% 表に無い database は今のクラスタの物
        receive {wrote, <<"unlisted">>} -> ok after 0 -> error(not_written) end,
        %% 全部この台の物なら 200
        ?assertMatch({200, #{ok := true, dbs := [#{db := <<"mine">>, changed := 1}]}}, dleam_screen:each_db([<<"mine">>], http, Write))
    after route_teardown() end.

%% 便 Td:消しの柵(`fence.to` が null)の下で、当社の署名の drop は書けて 200。同じ柵の下の suspend・resume(http)と、移しの柵の下の drop は
%% 今のまま締め切り(8 秒)まで待って 503 moving。書く関数は柵の下で呼ばれない
each_db_drop_under_release_fence_test_() ->
    {timeout, 60, fun each_db_drop_under_release_fence/0}.

each_db_drop_under_release_fence() ->
    route_setup([{<<"gone">>, <<"c1">>, fenced, null}, {<<"mv">>, <<"c1">>, fenced, <<"c2">>}]),
    try
        Self = self(),
        Write = fun(Db) -> Self ! {td_wrote, Db}, {ok, 1} end,
        ?assertEqual({200, #{ok => true, dbs => [#{db => <<"gone">>, changed => 1}]}},
                     dleam_screen:each_db([<<"gone">>], drop, Write)),
        receive {td_wrote, <<"gone">>} -> ok after 0 -> error(not_written) end,
        %% 消しの柵の下でも drop 以外の書きは待って moving
        {503, B1} = dleam_screen:each_db([<<"gone">>], http, Write),
        ?assertEqual([#{db => <<"gone">>, error => <<"moving">>}], maps:get(dbs, B1)),
        %% 移しの柵の下の drop は moving(書かない)
        {503, B2} = dleam_screen:each_db([<<"mv">>], drop, Write),
        ?assertEqual(<<"moving">>, maps:get(error, B2)),
        receive {td_wrote, W} -> error({wrote_under_fence, W}) after 0 -> ok end
    after route_teardown() end.

%% 同じことを当社の署名の口(/screen/admin の op drop)で見る。台帳の Postgres は無いので、柵を越えた drop は台帳で落ちて 503 unavailable、
%% 柵で止められた drop は 503 moving(この違いで drop が柵を越えたかを見分ける)。消しの柵の下の suspend・resume も中の門(each_db)で
%% 待って moving(`dbs` の先頭が柵の無い database なら外の門は越えるので、中の門の種が http であることをここで見る)
admin_drop_under_release_fence_test_() ->
    {timeout, 90, fun admin_drop_under_release_fence/0}.

admin_drop_under_release_fence() ->
    route_setup([{<<"gone">>, <<"c1">>, fenced, null}, {<<"mv">>, <<"c1">>, fenced, <<"c2">>}]),
    {CPub, CPriv} = keypair(),
    ok = dleam_screen_sig:configure(#{worker_keys => [], company_keys => [{<<"c1">>, CPub}]}),
    WasLedger = persistent_term:get(dleam_ledger_on, false),
    persistent_term:put(dleam_ledger_on, true),
    try
        Drop = fun(Db, Rid) ->
                       Body = iolist_to_binary(json:encode(#{<<"op">> => <<"drop">>, <<"dbs">> => [Db], <<"request_id">> => Rid,
                                                             <<"exp">> => erlang:system_time(second) + 60})),
                       dleam_screen:admin_signed(Body, <<"c1.", (dleam_screen_sig:sign(CPriv, <<"screen-admin">>, Body))/binary>>)
               end,
        {503, B1} = Drop(<<"gone">>, <<"td_release_1">>),
        ?assertEqual([#{db => <<"gone">>, error => <<"unavailable">>}], maps:get(dbs, B1)),
        {503, B2} = Drop(<<"mv">>, <<"td_move_1">>),
        ?assertEqual([#{db => <<"mv">>, error => <<"moving">>}], maps:get(dbs, B2)),
        Signed = fun(Op, Db, Rid) ->
                         Body = iolist_to_binary(json:encode(#{<<"op">> => Op, <<"reason">> => <<"plan">>, <<"dbs">> => [Db],
                                                               <<"request_id">> => Rid, <<"exp">> => erlang:system_time(second) + 60})),
                         dleam_screen:admin_signed(Body, <<"c1.", (dleam_screen_sig:sign(CPriv, <<"screen-admin">>, Body))/binary>>)
                 end,
        {503, B3} = Signed(<<"suspend">>, <<"gone">>, <<"td_release_suspend_1">>),
        ?assertEqual([#{db => <<"gone">>, error => <<"moving">>}], maps:get(dbs, B3)),
        {503, B4} = Signed(<<"resume">>, <<"gone">>, <<"td_release_resume_1">>),
        ?assertEqual([#{db => <<"gone">>, error => <<"moving">>}], maps:get(dbs, B4))
    after
        persistent_term:put(dleam_ledger_on, WasLedger),
        route_teardown()
    end.

%% 前段の口(/screen/admin、dleam_screen_http:serve/4)から:外側の経路の門も drop だけを消しの柵の下で通す。台帳の Postgres は無いので、
%% 中へ届いた drop は dbs に unavailable が並ぶ。門で止められた要求は締め切り(11 秒)の後に 503 で `the tenant is being moved…`(dbs は無い)
http_admin_drop_under_release_fence_test_() ->
    {timeout, 90, fun http_admin_drop_under_release_fence/0}.

http_admin_drop_under_release_fence() ->
    route_setup([{<<"gone">>, <<"c1">>, fenced, null}, {<<"mv">>, <<"c1">>, fenced, <<"c2">>}]),
    {CPub, CPriv} = keypair(),
    ok = dleam_screen_sig:configure(#{worker_keys => [], company_keys => [{<<"c1">>, CPub}]}),
    Was = [{K, persistent_term:get(K, undefined)} || K <- [dleam_ledger_on, dleam_screen_on, dleam_nodes]],
    persistent_term:put(dleam_ledger_on, true),
    persistent_term:put(dleam_screen_on, true),
    persistent_term:put(dleam_nodes, #{self => <<"n1">>, fronts => #{}}),
    Made = ets:whereis(dleam_route) =:= undefined andalso (ets:new(dleam_route, [named_table, public, set]) =/= x),
    WasDecision = ets:lookup(dleam_route, decision),
    ets:insert(dleam_route, {decision, {primary, <<"n1">>}}),
    try
        Post = fun(Op, Db, Rid) ->
                       Body = iolist_to_binary(json:encode(#{<<"op">> => Op, <<"dbs">> => [Db], <<"request_id">> => Rid,
                                                             <<"exp">> => erlang:system_time(second) + 60})),
                       Sig = <<"c1.", (dleam_screen_sig:sign(CPriv, <<"screen-admin">>, Body))/binary>>,
                       {St, _, Out} = dleam_screen_http:serve(<<"/screen/admin">>, [{<<"dleam-sig">>, Sig}], Body,
                                                              #{internal => false, relay => false, self => <<"n1">>,
                                                                request_id => <<"00000000000000000000000000000000">>}),
                       {St, json:decode(Out)}
               end,
        Moved = <<"the tenant is being moved to another cluster">>,
        %% 消しの柵:drop は門を越えて台帳まで届く
        {503, D1} = Post(<<"drop">>, <<"gone">>, <<"td_http_drop_1">>),
        ?assertEqual([#{<<"db">> => <<"gone">>, <<"error">> => <<"unavailable">>}], maps:get(<<"dbs">>, D1)),
        %% 消しの柵の下の suspend は門で待って止まる
        {503, D2} = Post(<<"suspend">>, <<"gone">>, <<"td_http_suspend_1">>),
        ?assertEqual(Moved, maps:get(<<"message">>, D2)),
        ?assertNot(maps:is_key(<<"dbs">>, D2)),
        %% 移しの柵の下の drop は門で待って止まる
        {503, D3} = Post(<<"drop">>, <<"mv">>, <<"td_http_drop_2">>),
        ?assertEqual(Moved, maps:get(<<"message">>, D3))
    after
        [case V of undefined -> persistent_term:erase(K); _ -> persistent_term:put(K, V) end || {K, V} <- Was],
        case Made of
            true -> ets:delete(dleam_route);
            false -> ets:delete(dleam_route, decision), ets:insert(dleam_route, WasDecision)
        end,
        route_teardown()
    end.

each_db_error_order_test() ->
    route_setup([{<<"mine">>, <<"c1">>, <<"owned">>}, {<<"theirs">>, <<"c2">>, <<"owned">>}]),
    try
        Fun = fun(<<"mine">>) -> {ok, 1};
                 (<<"moving">>) -> {error, {forbidden, moving}};
                 (<<"alive">>) -> {error, {pg, <<"55006">>, <<"database alive still exists; drop it first">>}};
                 (<<"down">>) -> {error, ledger_down}
              end,
        %% まだ残っている database は 409 database_exists(台帳は消えていない)
        {409, B1} = dleam_screen:each_db([<<"mine">>, <<"alive">>], http, Fun),
        ?assertEqual(<<"database_exists">>, maps:get(error, B1)),
        ?assertEqual([#{db => <<"mine">>, changed => 1}, #{db => <<"alive">>, error => <<"database_exists">>}], maps:get(dbs, B1)),
        %% 窓の中・台帳が書けないのは 503(打ち直す)で、他の誤りより先に出る
        {503, B2} = dleam_screen:each_db([<<"alive">>, <<"theirs">>, <<"moving">>], http, Fun),
        ?assertEqual(<<"moving">>, maps:get(error, B2)),
        ?assertEqual([<<"database_exists">>, <<"other_cluster">>, <<"moving">>], [maps:get(error, E) || E <- maps:get(dbs, B2)]),
        {503, B3} = dleam_screen:each_db([<<"down">>, <<"theirs">>], http, Fun),
        ?assertEqual(<<"unavailable">>, maps:get(error, B3))
    after route_teardown() end.
