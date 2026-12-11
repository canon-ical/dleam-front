%% 便 Q16(契約 2026-12-10_02):SCRAM の派生鍵を接続を越えて覚える(前段の PBKDF2 1.5 ms を、同じ role の次の認証から省く)。
%% - 覚えるのは PG が pg_authid に置くのと同じ段の派生鍵 ClientKey・ServerKey だけ(SaltedPassword も平文の password も覚えない)。
%%   1 つの (database, role) に 1 行。行は塩・回数と一緒に持ち、R11 の塩・回数と合う時だけ使う(合わなければ捨てる ── password が回された)
%% - 鍵を使ってよいかは client の password で決める:行に password の照合値(台の塩 dleam_pool_salt で引いた HMAC-SHA256。
%%   dleam_pool の passed_hash と同じ作り)を持ち、合う時だけ使う。照合値を持たずに (database, role, 塩, 回数) だけで引くと、
%%   どの password でも核の SCRAM が通る(覚えた ClientKey で証明を作るので、核は client の password を見ない)
%% - 捨てる:寿命(?TTL_MS、5 分)・覚えた鍵で開けて核が断った時(password が回された・偽の交わし)・forget_role(dleam_pool)・
%%   塩か回数が R11 と違う時。上限(?MAX 行)に満ちたら期限切れを払い、それでも満ちていれば全部捨てる(覚えが無い = PBKDF2 を回す側)
%% - 表が無い(registry が居ない)間は覚えない・引かない
-module(dleam_scram_cache).
-export([init/0, get/5, get/6, put/6, put/7, drop/2, drop/3, size/0]).

-define(TAB, dleam_scram_keys).
-define(TTL_MS, 300000).
%% 台の DB の数(テナントの database × アプリの role 2 つ程度)に見合う上限
-define(MAX, 4096).

%% registry(dleam_pool)の init が作る(registry が持つ。registry が落ちれば覚えも消える)。在れば空にする
init() ->
    case ets:whereis(?TAB) of
        undefined -> ets:new(?TAB, [named_table, public, set, {read_concurrency, true}]);
        _ -> ets:delete_all_objects(?TAB)
    end,
    ok.

%% {ok, {ClientKey, ServerKey}} | miss
get(Db, Role, Salt, Iter, Password) ->
    get(Db, Role, Salt, Iter, Password, now_ms()).

get(Db, Role, Salt, Iter, Password, Now) ->
    try ets:lookup(?TAB, {Db, Role}) of
        [{_, Salt, Iter, Check, Keys, At}] when Now - At < ?TTL_MS ->
            case crypto:hash_equals(Check, check(Password)) of
                true -> {ok, Keys};
                false -> miss
            end;
        [_] ->
            %% 寿命切れ、または塩・回数が違う(password が回された)
            ets:delete(?TAB, {Db, Role}),
            miss;
        [] ->
            miss
    catch error:badarg -> miss
    end.

put(Db, Role, Salt, Iter, Password, Keys) ->
    put(Db, Role, Salt, Iter, Password, Keys, now_ms()).

put(Db, Role, Salt, Iter, Password, {CK, SK} = Keys, Now) when is_binary(CK), is_binary(SK) ->
    try
        case ets:info(?TAB, size) >= ?MAX of
            true ->
                ets:select_delete(?TAB, [{{'_', '_', '_', '_', '_', '$1'}, [{'=<', '$1', Now - ?TTL_MS}], [true]}]),
                ets:info(?TAB, size) >= ?MAX andalso ets:delete_all_objects(?TAB);
            false -> ok
        end,
        ets:insert(?TAB, {{Db, Role}, Salt, Iter, check(Password), Keys, Now}),
        ok
    catch error:badarg -> ok
    end.

%% forget_role・覚えた鍵で開けて断られた時
drop(Db, Role) ->
    _ = (catch ets:delete(?TAB, {Db, Role})),
    ok.

%% 覚えた鍵(Keys)で開けて断られた時:その鍵の行だけを捨てる(間に別の session が新しい鍵で置き直していれば残す)
drop(Db, Role, Keys) ->
    _ = (catch ets:match_delete(?TAB, {{Db, Role}, '_', '_', '_', Keys, '_'})),
    ok.

size() ->
    try ets:info(?TAB, size) of
        N when is_integer(N) -> N;
        _ -> 0
    catch error:badarg -> 0
    end.

check(Password) ->
    crypto:mac(hmac, sha256, persistent_term:get(dleam_pool_salt), Password).

now_ms() ->
    erlang:monotonic_time(millisecond).
