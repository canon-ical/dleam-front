%% 前段が持ち続ける接続(台帳 dleam_ledger・計量 dleam_meter の書き手・DU の上限の読み dleam_du_cap・見張り dleam_probe)が、
%% 相手に閉じられていたかの見分け(便 Tx)。
%%
%% 核(wbxcore)は session の壁時計の上限(`WBX_SESSION_LIMIT_S`、既定 120 秒)を越えた session を、次に客の字を読んだ時に trap して閉じる
%% (host/src/main.rs の epoch の刻み:受けの待ちの間は刻みが走らず、字が届いて guest へ戻った所で上限を見る)。閉じるのは文を読む前で、
%% 閉じた session の取引は巻き戻る。前段から見ると、長く持った接続に送った最初の文が sock_closed で返る(labcore の 11-27 の log:
%% 台帳・計量・見張りの接続が約 121 秒ごと)。前段は、相手が閉じた接続に送って落ちた時だけ、繋ぎ直して 1 度だけ打ち直す
%% (打ち直してよいかはそれぞれの呼び手が決める:読み・送る前・COMMIT の前)。
-module(dleam_pgconn).
-export([gone/2, closed/1]).

%% 接続 Conn で Reason の誤りが出た時、接続が相手に閉じられていた(socket が閉じた・接続のプロセスが居ない)か
gone(Conn, Reason) ->
    closed(Reason) orelse (is_pid(Conn) andalso not is_process_alive(Conn)).

%% epgsql が閉じた socket で返す・投げる形:{error, sock_closed}、送りの {error, closed}(epgsql_sock の command_exec の badmatch)、
%% gen_server:call の exit({sock_closed, {gen_server, call, _}})、{sock_error, _}。入れ子の中も見る
closed(sock_closed) -> true;
closed(closed) -> true;
closed({sock_error, _}) -> true;
closed(T) when is_tuple(T) -> lists:any(fun closed/1, tuple_to_list(T));
closed([H | T]) -> closed(H) orelse closed(T);
closed(_) -> false.
