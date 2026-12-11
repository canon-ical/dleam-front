%% Worker と当社の署名(Ed25519)を確かめる(契約 2026-11-20_03 front 便)。
%%
%% 署名の形:header `Dleam-Sig: <kid>.<base64url の署名 64 byte>`。署名する物は `<用途> "\n" <要求の本文そのまま>`。
%%   用途 `screen-run`(Worker が /screen に付ける)・`screen-admin`(当社が /screen/admin の外しに付ける)。**用途を署名の中に入れる**ので、
%%   Worker の鍵で作った署名は外しに使えず、外しの署名は /screen に使えない(別の鍵の組でもある)。
%% 公開鍵は設定の screen.worker_keys / screen.company_keys に `[{kid, pub(base64url の 32 byte)}]` で**並べて**持つ。kid で引き、
%%   どれか 1 本で通れば通る。回し方:新しい鍵を足して前段を起こし直す(か reload/1)→ 署名する側を新しい kid に切り替える → 古い鍵を消す。
%% 期限:本文の `exp`(unix 秒)が今より後で、今 + 90 秒より前(Worker は exp = 今 + 60 で出す。時計のずれの 30 秒を足す)。
-module(dleam_screen_sig).
-export([configure/1, verify/3, check_exp/2, sign/3, key_count/1, first_use/3]).
-define(REPLAY, dleam_screen_replay).

%% Conf = #{worker_keys => [{Kid, Pub}], company_keys => [{Kid, Pub}]}
configure(Conf) ->
    persistent_term:put(?MODULE, Conf),
    case ets:whereis(?REPLAY) of
        undefined -> ets:new(?REPLAY, [named_table, public, set, {write_concurrency, true}]);
        _ -> ok
    end,
    ok.

%% 署名つきの要求は、同じ request_id を期限(exp)の間に 2 度受けない(盗聴・再送で INSERT などを繰り返させない)。
%% -> true(初めて)| false(再送)。期限を過ぎた id は溜まったら捨てる(溜まりすぎたら全部捨てる。捨てても期限は exp が見る)
first_use(Id, Exp, NowSec) when is_binary(Id), is_integer(Exp) ->
    Size = ets:info(?REPLAY, size),
    Size > 20000 andalso ets:select_delete(?REPLAY, [{{'_', '$1'}, [{'<', '$1', NowSec}], [true]}]),
    ets:info(?REPLAY, size) > 100000 andalso ets:delete_all_objects(?REPLAY),
    ets:insert_new(?REPLAY, {Id, Exp}).

key_count(Set) -> length(maps:get(Set, persistent_term:get(?MODULE, #{}), [])).

%% Set = worker_keys | company_keys、Purpose = <<"screen-run">> | <<"screen-admin">>。ok | {error, Reason}
verify(Set, Purpose, {Header, Body}) when is_binary(Header), is_binary(Body) ->
    Keys = maps:get(Set, persistent_term:get(?MODULE, #{}), []),
    case binary:split(Header, <<".">>) of
        [Kid, Sig64] when Keys =/= [] ->
            case lists:keyfind(Kid, 1, Keys) of
                {Kid, Pub} ->
                    case decode(Sig64) of
                        {ok, Sig} when byte_size(Sig) =:= 64 ->
                            Msg = <<Purpose/binary, "\n", Body/binary>>,
                            try crypto:verify(eddsa, none, Msg, Sig, [Pub, ed25519]) of
                                true -> ok;
                                false -> {error, bad_signature}
                            catch _:_ -> {error, bad_signature}
                            end;
                        _ -> {error, bad_signature}
                    end;
                false -> {error, unknown_kid}
            end;
        _ -> {error, bad_signature}
    end;
verify(_, _, _) -> {error, bad_signature}.

%% exp:本文の整数(秒)。ok | {error, expired | exp_too_far | bad_exp}
check_exp(Exp, NowSec) when is_integer(Exp) ->
    if Exp =< NowSec -> {error, expired};
       Exp > NowSec + 90 -> {error, exp_too_far};
       true -> ok
    end;
check_exp(_, _) -> {error, bad_exp}.

%% 試し用:秘密鍵で署名の header を作る
sign(Priv, Purpose, Body) ->
    Sig = crypto:sign(eddsa, none, <<Purpose/binary, "\n", Body/binary>>, [Priv, ed25519]),
    base64:encode(Sig, #{mode => urlsafe, padding => false}).

decode(B64) ->
    try {ok, base64:decode(B64, #{mode => urlsafe, padding => false})}
    catch _:_ -> error
    end.
