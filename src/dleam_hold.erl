%% 貸さない session(契約 2026-12-01_09 の便 C2、設計 D0 v0 の 4 節):DDL の role の TCP の session と出口(replication)。
%%
%% - **DDL の role の TCP の session** は認証の backend を session の間ずっと持つ(取引をまたぐ。池から借りない・返さない)。
%%   dleam_ws の lease を `hold` にして、借りる・返すの道を素通りさせる。往復の確かめ(commit の後の同期の受け手の確かめ)は
%%   今のまま掛ける。COPY を通す(CopyOut の CopyData は client へ流し、DataRow の byte の上限は掛けない。CopyIn は client の
%%   CopyData・CopyDone・CopyFail を通す)。尾の状態の断り(session の advisory lock・WITH HOLD・LISTEN・PREPARE の数)は
%%   掛けない(接続を他へ渡さないので崩れない)
%% - 時間の上限は DDL の口の値:startup の statement_timeout は `ddl.statement_timeout_ms`(85 秒)、取引の締め切りは
%%   `ddl.tcp_tx_deadline_ms`(既定 30 分、鷹野の決め 12-01 の 4)。session の conf をこの値に替える(締め切りの FATAL 57014 の
%%   文も同じ値を出す)
%% - 沈黙の上限も DDL の口の値:取引の中の沈黙 `ddl.tcp_idle_in_tx_ms`(既定 60 秒)、取引の外の沈黙 `ddl.tcp_session_idle_ms`
%%   (既定 10 分)。アプリの 5 秒・60 秒のままだと psql で手で BEGIN して黙ると閉じる。3 本目を塞ぎ続けないよう session の
%%   沈黙は残す(鷹野の決め 12-01 22:4x)。startup の idle_in_transaction_session_timeout もこの値 + 1 秒で敷く
%% - startup に `_dleam.hold=1` を入れる(DDL の TCP と出口と LISTEN の聞き役)。核はこの項のある session の上限を `WBX_HOLD_SESSION_LIMIT_S`
%%   にする(K1)。client は送れない(dleam_ws の ALLOWED が 08P01 で断る)
%% - startup に `_dleam.lane` を入れる(便 D2b):DDL の TCP は `ddl`、出口は `exit`(startup_extra/1)
%% - 3 本目の枠(dleam_third):DDL の TCP は ddl、出口は exit で取る
%% - DDL の role は PG の中の速さの上限が効いている database(unguarded)だけで開く(HTTP の DDL の口と同じ)。
%%   核の台(session の `engine = core`)では核がテナントごとの WAL の帯域をホストで掛けている(dleam-core `host/QUOTA.md` の
%%   `wal`・`burst`、walrate.rs)ので、PG の中の上限と同じ役を核が持つと見て開く(便 CXr2、鷹野の決め 12-01)。素の PG の台
%%   (`engine = pg`)は今のまま `dleam.wal_rate` を見る。試験の build(front/testbuild/dleam_ws_unpatched)だけ、素の PG の台で
%%   開ける(前段の WAL の守りは掛かったまま)
-module(dleam_hold).
-export([ddl_conf/1, open_mode/1, startup_extra/1, epgsql_app_name/1, third_kind/1, checks/2, keep/1, test_ddl_allowed/0]).

%% DDL の TCP の session の conf(前段の時間の上限を DDL の口の値に)
ddl_conf(Conf) ->
    case persistent_term:get(dleam_ddl_conf, undefined) of
        #{} = D ->
            Conf#{statement_timeout_ms := maps:get(statement_timeout_ms, D, maps:get(statement_timeout_ms, Conf)),
                  tx_deadline_ms := maps:get(tcp_tx_deadline_ms, D, 1800000),
                  idle_in_tx_ms := maps:get(tcp_idle_in_tx_ms, D, 60000),
                  session_idle_ms := maps:get(tcp_session_idle_ms, D, 600000)};
        _ ->
            Conf#{tx_deadline_ms := 1800000, idle_in_tx_ms := 60000, session_idle_ms := 600000}
    end.

%% backend を開く形:true(replication)| ddl(DDL の TCP)| listen(LISTEN の聞き役、dleam_listen が渡す)|
%% false(取引の間だけ借りる session)
open_mode(#{repl := true}) -> true;
open_mode(#{ddl_tcp := true}) -> ddl;
open_mode(_) -> false.

%% startup に足す項。`_dleam.lane`(便 D2b、設計 39 `ddl-route.v0.md` の (2) の /v2・TCP の 7・8):DDL の role の TCP の session は
%% `ddl`(核は文の種類で列・上限を決める。E2 は出ない)、出口の 3 本目の枠の walsender の接続(replication の session は出口の role だけ)は
%% `exit`(核は SQL の COPY TO STDOUT を一括にする)。role でなく、前段が開く接続の種類で付ける。client は送れない(ALLOWED と options の 08P01)
startup_extra(true) -> [<<"_dleam.hold">>, 0, <<"1">>, 0, <<"_dleam.lane">>, 0, <<"exit">>, 0];
startup_extra(ddl) -> [<<"_dleam.hold">>, 0, <<"1">>, 0, <<"_dleam.lane">>, 0, <<"ddl">>, 0];
%% LISTEN の聞き役の接続(便 C3・CX、鷹野の決め 12-01 22:4x の (2)):核の session の上限を延ばす
%% /v2・TCP の session が取引の間借りる DDL の接続(便 D2b):`_dleam.lane=ddl`(貸す接続なので `_dleam.hold` は付けない)
startup_extra(lane_ddl) -> [<<"_dleam.lane">>, 0, <<"ddl">>, 0];
startup_extra(listen) -> [<<"_dleam.hold">>, 0, <<"1">>, 0];
startup_extra(_) -> [].

%% epgsql で開く前段の内の接続(見張り・書き込みの見張り・台帳。便 C5、設計 D1 4.2 の 3)の startup に `_dleam.hold=1` を足す。
%% epgsql は startup の任意の項目を持たないので、application_name の値の後ろに項目を足す(dleam_ffi・dleam_meter と同じ形)
epgsql_app_name(Name) -> [Name, 0, "_dleam.hold", 0, "1"].

third_kind(#{repl := true}) -> exit;
third_kind(#{ddl_tcp := true}) -> ddl;
third_kind(_) -> none.

%% session を開くときの確かめの後に:DDL の TCP は unguarded の database と核の台だけ。engine は session を開いた時の値
%% (dleam_ws の state の `engine`)。Mode は替えない(核の台の前段の WAL の守りは dleam_guard が core で何もしない)
checks(#{ddl_tcp := true} = St, {ok, Mode}) when Mode =/= unguarded ->
    case maps:get(engine, St, pg) =:= core orelse test_ddl_allowed() of
        true -> {ok, Mode};
        false -> {fatal, <<"0A000">>, <<"dleam: the DDL role is not available on this node "
                                        "(the in-database WAL rate limit is not in effect)">>}
    end;
checks(_, Result) ->
    Result.

%% 認証の backend を session が持ち続ける(池へ入れない)
keep(#{be := Sock} = St) ->
    ok = inet:setopts(Sock, [{active, once}]),
    %% 認証の 1 本を session の間持つ:台の予算の数えは替えず、conn_sample の auth から外す(便 CY、柏木 C4 ゲート 2 の P1-7)
    dleam_pool:auth_held(),
    St#{lease := hold, conn := undefined, be_armed := true, head_todo := false, conn_preps := #{}, pq := [],
        bbuf := <<>>}.

test_ddl_allowed() ->
    case code:ensure_loaded(dleam_ws_unpatched) of
        {module, M} -> erlang:function_exported(M, ddl_allowed, 0) andalso M:ddl_allowed();
        _ -> false
    end.
