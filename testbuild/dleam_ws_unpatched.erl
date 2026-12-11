%% 試験の build だけに入れる module:対話の口(dleam_ws)の「patch(dleam-synccommit)が効いている台か」の確かめを外す。
%% 素の PGDG の台の CI で対話の e2e を走らせるため(設計 06「鷹野の裁き」)。
%%
%% 本番の build(`gleam export erlang-shipment`)には入らない:この file は gleam が読まない front/testbuild/ に置く
%% (front/src/ と front/test/ の .erl は gleam が shipment に入れる)。front/test/ci/run.sh が shipment の写し
%% (build/erlang-shipment-ws-test)にだけ erlc で足す。設定の値で外す道は無い。
%% run.sh の段 ws-prod-guard が、本番の shipment にこの module が無いことと、本番の shipment が素の PG で口を閉じる(0A000)
%% ことを確かめる
-module(dleam_ws_unpatched).
-export([allowed/0, ddl_allowed/0, auth_delay/0]).

allowed() ->
    logger:warning("dleam: TEST BUILD: the dleam-synccommit patch check of the interactive interface is bypassed"),
    true.

%% 便 C2:DDL の role(HTTP の DDL の口と TCP の session)を、PG の中の WAL の速さの上限が無い素の PG の台でも開く(前段の WAL の守りは
%% 掛かったまま)。素の台の CI で 3 本目の枠・COPY・pg_dump を試すため。本番の shipment には入らない(ws-prod-guard が見る)
ddl_allowed() ->
    logger:warning("dleam: TEST BUILD: the DDL role is allowed without the in-database WAL rate limit"),
    true.

%% 便 C4 の試し 6:認証(backend を開く前)を env DLEAM_TEST_AUTH_DELAY_MS の ms だけ遅らせる(認証の前の枠を長く持たせる)。
%% 無ければ何もしない
auth_delay() ->
    case os:getenv("DLEAM_TEST_AUTH_DELAY_MS") of
        false -> ok;
        V -> timer:sleep(list_to_integer(V))
    end.
