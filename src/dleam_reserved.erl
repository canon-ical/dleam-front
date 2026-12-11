%% 予約名:Dleam 自身の database と role には、公開の口(HTTP の /sql と対話の /v2)から届かない(便 dleam-front-reserved)。
%%
%% 記録の書き手(dleam_meter)・採取(dleam_sampler)・見張りの password を知る人が、公開の口から計量や台の統計を
%% 読めないようにする。pg_hba.conf には替えず、前段の判定だけ。**認証の前**に断る(password の合否と関わらず、Postgres へは
%% 1 本も繋がない)。判定はここの 1 か所で、HTTP の口(dleam/server.gleam)と対話の口(dleam_ws)が同じ関数を呼ぶ。
%%
%% - database:`postgres`・`template0`・`template1`、接頭辞 `dleam_`・`pg_`・`autoctl`・`pgautofailover`
%% - role:`postgres`、接頭辞 `dleam_`・`pg_`・`autoctl`・`pgautofailover`。
%%   **ただし、予約でない database の DDL の口の role(`<role_prefix><database>`、dleam_ddl:is_role/2)は断らない**
%%   (HTTP の口はこの role を使う。対話の口は別に 0A000 で断る ── dleam_ws)
%%
%% 照合は percent-decode の後の名(startup の packet の名も同じ)。大文字小文字は畳んで比べる(ASCII だけ。Postgres の
%% downcase_identifier も ASCII だけ畳む)。テナントの名は infra/tenant-provision.sh が `^[a-z][a-z0-9_]{0,40}$` で縛るので、
%% 大文字を含む名は正しいテナントに無く、`Dleam_meter` や `POSTGRES` を畳んで断っても正しい組は断らない。
%%
%% 出口の role(`<database>_exit`、X-1 が作る論理の流しの受け手の role)は普通の接続(HTTP の /sql・/v2・TCP の口の
%% SQL の session)で断る(sql_refusal/2、便 dleam-x1c-front-exit)。他の database の出口の role も含め、名が `_exit` で
%% 終わる role を database に依らず断る(exit_role/2。r2)。出口の role で開けるのは TCP の口の
%% replication = database の session だけ(dleam_ws:replication_refusal/4)。L-7c が walsender の SQL を読むだけに
%% したので、出口の role が普通の backend に繋がらないことを前段で事実にする
-module(dleam_reserved).
-export([refusal/2, sql_refusal/2, exit_role/2, database/1, role/1]).

-define(PREFIXES, [<<"dleam_">>, <<"pg_">>, <<"autoctl">>, <<"pgautofailover">>]).
-define(DATABASES, [<<"postgres">>, <<"template0">>, <<"template1">>]).
-define(ROLES, [<<"postgres">>]).

%% 断る理由(client に返す文言)。断らなければ <<>>。Database と Role は bytes(percent-decode の後)
-spec refusal(binary(), binary()) -> binary().
refusal(Database, Role) ->
    case database(Database) of
        true -> <<"dleam: the database name is reserved and cannot be used over this interface">>;
        false ->
            case role(Role) andalso not dleam_ddl:is_role(Database, Role) of
                true -> <<"dleam: the role name is reserved and cannot be used over this interface">>;
                false -> <<>>
            end
    end.

%% 普通の SQL の session(replication でない)を断る理由。予約名を先に見て、次に出口の role
-spec sql_refusal(binary(), binary()) -> binary().
sql_refusal(Database, Role) ->
    case refusal(Database, Role) of
        <<>> ->
            case exit_role(Database, Role) of
                true -> <<"dleam: the exit role is for logical replication only">>;
                false -> <<>>
            end;
        Why -> Why
    end.

%% 出口の role:名が `_exit` で終わる role は、繋ぐ database に依らず出口の role と見る(他の database の出口の role
%% `d2_exit` で d1 に繋ぐ形も断る。d1 の所有 role が `GRANT CONNECT ON DATABASE d1 TO d2_exit` を打てば PG の CONNECT は
%% 通るので、前段の名で塞ぐ。柏木 gate2 r1 P1-1、鷹野の決め)。除くのは 2 つ:
%% - role = database(`x_exit` という名の古いテナントの所有 role で、自分の database に繋ぐ形)
%% - その database の DDL の口の role(`dleam_ddl_x_exit`、dleam_ddl:is_role/2)
%% X-1a の払い出しが `_exit` で終わるテナントの名を断るので、今後 `_exit` で終わる role は出口の role だけになる
exit_role(Database, Role) when is_binary(Database), is_binary(Role) ->
    Folded = fold(Role),
    byte_size(Folded) >= 5 andalso binary:longest_common_suffix([Folded, <<"_exit">>]) =:= 5 andalso
        Folded =/= fold(Database) andalso not dleam_ddl:is_role(Database, Role).

database(Name) when is_binary(Name) ->
    reserved(fold(Name), ?DATABASES).

%% DDL の口の role の除外は refusal/2(database を見る側)
role(Name) when is_binary(Name) ->
    reserved(fold(Name), ?ROLES).

reserved(Folded, Exact) ->
    lists:member(Folded, Exact) orelse
        lists:any(fun(P) -> binary:longest_common_prefix([Folded, P]) =:= byte_size(P) end, ?PREFIXES).

%% ASCII の大文字だけ小文字に(multibyte の byte には触れない)
fold(Bin) -> << <<(lower(C))>> || <<C>> <= Bin >>.

lower(C) when C >= $A, C =< $Z -> C + 32;
lower(C) -> C.
