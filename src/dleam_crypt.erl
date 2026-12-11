%% 預かった鍵(password)の暗号(契約 2026-11-20_03 front 便)。
%%
%% - AES-256-GCM。nonce は 12 byte の乱数、aad は `<database>|<role>`(行の取り違えで復号が通らない)。kid はどの鍵で暗号にしたか。
%% - 暗号の鍵は前段の台の file(既定 /etc/dleam-front/ledger.key、mode 600。DB には置かない)。1 行 1 本、`<kid> <base64 の 32 byte>`。
%%   **1 行目が今の鍵(暗号にする)、全部の行が復号に使える。**回し方:先頭に新しい行を足す → 前段を起こし直す(か reload/0)→
%%   rekey_all で全部の行を新しい鍵で暗号にし直す → 古い行を消す。file が 600 でない・読めない・鍵が 32 byte でなければ前段の /screen は起きない。
%% - 鍵の値は log・応答・例外に出さない(例外は理由の atom だけ)。
-module(dleam_crypt).
-export([load/1, reload/0, current_kid/0, kids/0, encrypt/3, decrypt/4]).

-include_lib("kernel/include/file.hrl").
-define(KEY, {?MODULE, keys}).

%% -> ok | {error, Reason}。Path の file を読み、persistent_term に置く
load(Path) ->
    case file:read_file_info(Path) of
        {ok, #file_info{mode = Mode, type = regular}} ->
            case Mode band 8#077 of
                0 -> read(Path);
                _ -> {error, insecure_mode}
            end;
        {ok, _} -> {error, not_regular};
        {error, Reason} -> {error, Reason}
    end.

reload() ->
    case persistent_term:get({?MODULE, path}, undefined) of
        undefined -> {error, not_loaded};
        Path -> load(Path)
    end.

read(Path) ->
    case file:read_file(Path) of
        {ok, Bin} ->
            Lines = [string:trim(L) || L <- binary:split(Bin, <<"\n">>, [global]), string:trim(L) =/= <<>>,
                                       binary:first(string:trim(L)) =/= $#],
            case parse(Lines, []) of
                {ok, [_ | _] = Keys} ->
                    case length(lists:usort([K || {K, _} <- Keys])) =:= length(Keys) of
                        true ->
                            persistent_term:put({?MODULE, path}, Path),
                            persistent_term:put(?KEY, Keys),
                            ok;
                        false -> {error, duplicate_kid}
                    end;
                {ok, []} -> {error, empty};
                {error, _} = E -> E
            end;
        {error, Reason} -> {error, Reason}
    end.

parse([], Acc) -> {ok, lists:reverse(Acc)};
parse([Line | Rest], Acc) ->
    case binary:split(Line, [<<" ">>, <<"\t">>], [global, trim_all]) of
        [Kid, B64] ->
            case re:run(Kid, <<"^[A-Za-z0-9_-]{1,32}$">>, [{capture, none}]) of
                match ->
                    try base64:decode(B64) of
                        Key when byte_size(Key) =:= 32 -> parse(Rest, [{Kid, Key} | Acc]);
                        _ -> {error, bad_key_size}
                    catch _:_ -> {error, bad_base64}
                    end;
                nomatch -> {error, bad_kid}
            end;
        _ -> {error, bad_line}
    end.

keys() -> persistent_term:get(?KEY, []).

current_kid() ->
    case keys() of
        [{Kid, _} | _] -> {ok, Kid};
        [] -> {error, not_loaded}
    end.

kids() -> [K || {K, _} <- keys()].

%% -> {ok, Kid, Nonce, Ciphertext(tag を後ろに付けた)} | {error, not_loaded}
encrypt(Database, Role, Plain) when is_binary(Plain) ->
    case keys() of
        [{Kid, Key} | _] ->
            Nonce = crypto:strong_rand_bytes(12),
            {Ct, Tag} = crypto:crypto_one_time_aead(aes_256_gcm, Key, Nonce, Plain, aad(Database, Role), 16, true),
            {ok, Kid, Nonce, <<Ct/binary, Tag/binary>>};
        [] -> {error, not_loaded}
    end.

%% -> {ok, Plain} | {error, unknown_kid | bad_ciphertext}
decrypt(Database, Role, Kid, {Nonce, Ciphertext}) when byte_size(Ciphertext) >= 16 ->
    case lists:keyfind(Kid, 1, keys()) of
        {Kid, Key} ->
            Len = byte_size(Ciphertext) - 16,
            <<Ct:Len/binary, Tag:16/binary>> = Ciphertext,
            case crypto:crypto_one_time_aead(aes_256_gcm, Key, Nonce, Ct, aad(Database, Role), Tag, false) of
                error -> {error, bad_ciphertext};
                Plain when is_binary(Plain) -> {ok, Plain}
            end;
        false -> {error, unknown_kid}
    end;
decrypt(_, _, _, _) -> {error, bad_ciphertext}.

aad(Database, Role) -> <<Database/binary, $|, Role/binary>>.
