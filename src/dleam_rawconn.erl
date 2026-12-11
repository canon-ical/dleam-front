%% 生の接続(TCP・/v2 の session が借りる核の接続)1 本を持つ小さなプロセス(契約 2026-12-01_09 の設計 1.1 節、便 C1)。
%%
%% - プール(dleam_pool)が貸す時に起こして link する(epgsql の接続と同じ扱い。プールは 'EXIT' でその 1 本を外す)
%% - 借り手(dleam_ws の session)が新しく開いた socket は、返す時に give/3 でこのプロセスへ渡す
%% - 遊んでいる間は socket を {active, once} で持ち、核が閉じた(57P05・切断)か何か届いたら閉じて終わる
%%   (遊んでいる接続に届くのは FATAL か切断だけ。LISTEN は C1 では通さず、返す時の DISCARD ALL が UNLISTEN * も流す)
%% - 貸す時は take/2 で借り手へ controlling_process で socket を渡す(このプロセスは生きたまま、返るのを待つ)
%% - プールの閉じは epgsql の接続と同じ cast(stop・cancel。epgsql:close/1・epgsql_sock:cancel/1)で受ける
%% - **閉じは核が閉じるのを見てから終わる**(便 C9、設計 D2 1.5・6 節 C9 の 3):`X` を送り shutdown(write) して、核が閉じる
%%   (recv が closed)のを limits.drain_ms(既定 10 秒)まで待ってから終わる。池は接続のプロセスが終わった 'EXIT' で台の予算 N を
%%   1 本返すので、核が席を持つ間は N に残る。待つのはこのプロセス自身で、池の gen_server と registry は塞がない
%% - 借り手が閉じる時(finish・壊れた返し)は retire/4 で socket ごとこのプロセスへ渡し、同じ待ちをさせる(往復中なら先に CancelRequest)
%% - **往復中の閉じ(retire の Cancel = true)は時間の上限なしで待つ**(便 SW2、契約 2026-12-04_01):核(SW1 の後)は CancelRequest でも
%%   session の終わりでも同期の待ちを解かない。drain_ms で諦めて閉じると、核の session は待ち続けたまま台の予算 N から外れ、
%%   前段は数えの外で次の接続を開く(種の送り直しが行の lock で待つ session を積み上げて 53300)。そこで `X` を送るだけで
%%   shutdown(write) はせず(核に半ば閉じを見せない)、核が往復に答え(ReadyForQuery)、`X` を読んで閉じるまで受け続ける(drain_inflight/1)
-module(dleam_rawconn).
-export([start_link/0, give/3, take/2, info/1, retire/4]).
%% 閉じの待ち(dleam_ws の認証の backend の閉じも同じ物を使う)
-export([drain/1, drain_async/1, drain_ms/0, drain_inflight/1, drain_inflight_eof/1]).

-define(CANCEL_REQ, 80877102).

start_link() ->
    {ok, proc_lib:spawn_link(fun() -> loop(#{sock => undefined, owner => undefined}) end)}.

%% 借り手が開いた(または使った)socket を渡す。Info = #{be_pid, be_key, born}。渡し終えたら ok
give(Conn, Sock, Info) ->
    case gen_tcp:controlling_process(Sock, Conn) of
        ok ->
            Ref = erlang:monitor(process, Conn),
            Conn ! {give, self(), Ref, Sock, Info},
            receive
                {Ref, ok} -> erlang:demonitor(Ref, [flush]), ok;
                {'DOWN', Ref, process, _, _} -> error
            after 1000 -> erlang:demonitor(Ref, [flush]), error
            end;
        _ -> error
    end.

%% 借り手が持つ socket を閉じる。このプロセスへ渡して、閉じの待ち(drain/1)をこのプロセスにさせる(借り手は待たずに先へ進む)。
%% Cancel = true なら往復中:先に CancelRequest を送り、待ちは上限なしの drain_inflight/1(便 SW2)。渡せなければ error(呼び手が自分で drain/1 する)。
%% 渡した後に池から届く閉じ(stop)は、待ちが済んで終わるまで読まない
retire(Conn, Sock, Info, Cancel) ->
    case gen_tcp:controlling_process(Sock, Conn) of
        ok -> Conn ! {retire, Sock, Info, Cancel}, ok;
        _ -> error
    end.

%% 遊んでいた socket を借り手(To)へ渡す。{ok, Sock, Info} | error(閉じていた・socket が無い)
take(Conn, To) ->
    Ref = erlang:monitor(process, Conn),
    Conn ! {take, self(), Ref, To},
    receive
        {Ref, {ok, Sock, Info}} -> erlang:demonitor(Ref, [flush]), {ok, Sock, Info};
        {Ref, error} -> erlang:demonitor(Ref, [flush]), error;
        {'DOWN', Ref, process, _, _} -> error
    after 1000 -> erlang:demonitor(Ref, [flush]), error
    end.

%% 試験用:持っている backend の情報
info(Conn) ->
    Ref = erlang:monitor(process, Conn),
    Conn ! {info, self(), Ref},
    receive
        {Ref, I} -> erlang:demonitor(Ref, [flush]), I;
        {'DOWN', Ref, process, _, _} -> undefined
    after 1000 -> erlang:demonitor(Ref, [flush]), undefined
    end.

loop(St) ->
    receive Msg -> handle(Msg, St) end.

handle({give, From, Ref, Sock, Info}, St) ->
    %% 遊ぶ間は active once:核が閉じれば tcp_closed、FATAL が届けば tcp で知る
    case inet:setopts(Sock, [{active, once}]) of
        ok -> From ! {Ref, ok}, loop(St#{sock := Sock, info => Info, owner := undefined});
        _ -> From ! {Ref, ok}, close(Sock), exit(normal)
    end;
handle({take, From, Ref, To}, #{sock := Sock} = St) when Sock =/= undefined ->
    _ = inet:setopts(Sock, [{active, false}]),
    %% active once の 1 回分が既に届いていれば、遊ぶ間に核が何か送った(FATAL・切断)。使わない
    receive
        {tcp, Sock, _} -> From ! {Ref, error}, close(Sock), exit(normal);
        {tcp_closed, Sock} -> From ! {Ref, error}, exit(normal);
        {tcp_error, Sock, _} -> From ! {Ref, error}, close(Sock), exit(normal)
    after 0 ->
        case gen_tcp:controlling_process(Sock, To) of
            ok -> From ! {Ref, {ok, Sock, maps:get(info, St)}}, loop(St#{sock := undefined, owner := To});
            _ -> From ! {Ref, error}, close(Sock), exit(normal)
        end
    end;
handle({retire, Sock, Info, Cancel}, _St) ->
    case {Cancel, Info} of
        {true, #{be_pid := Pid, be_key := Key}} when Pid =/= 0 -> cancel(Pid, Key);
        _ -> ok
    end,
    %% 往復中(Cancel)は核が答えて閉じるまで上限なしで待つ(便 SW2)。それ以外(遊んでいた・取引の中で客を待っていた)は核が
    %% すぐ `X` を読むので今の drain(drain_ms の上限つき)
    case Cancel of
        true -> drain_inflight(Sock);
        false -> drain(Sock)
    end,
    exit(normal);
handle({take, From, Ref, _}, St) ->
    From ! {Ref, error},
    loop(St);
handle({info, From, Ref}, St) ->
    From ! {Ref, maps:get(info, St, undefined)},
    loop(St);
handle({tcp, Sock, _}, #{sock := Sock}) ->
    %% 遊んでいる接続に核が何か送った(遊ぶ接続の閉じの FATAL 57P05 など)。この 1 本を閉じる
    close(Sock), exit(normal);
handle({tcp_closed, Sock}, #{sock := Sock}) -> exit(normal);
handle({tcp_error, Sock, _}, #{sock := Sock}) -> close(Sock), exit(normal);
handle({'$gen_cast', stop}, #{sock := Sock}) ->
    %% プールが閉じる(epgsql:close/1 と同じ cast)。貸している間に来たら socket は借り手が持つ ── 借り手が閉じる
    Sock =/= undefined andalso close(Sock),
    test_close_delay(),
    exit(normal);
handle({'$gen_cast', cancel}, #{info := #{be_pid := Pid, be_key := Key}} = St) ->
    %% 借り手が返さずに死んだ時の cancel(epgsql_sock:cancel/1 と同じ cast)
    cancel(Pid, Key),
    loop(St);
handle({'$gen_cast', cancel}, St) ->
    loop(St);
handle({'$gen_call', From, _}, St) ->
    gen_server:reply(From, {error, raw}),
    loop(St);
handle(_, St) ->
    loop(St).

%% 試しだけ(便 C4 の試し 2・3・7):池が閉じた接続のプロセスが終わるのを遅らせ、池が畳む・追い出しを待つ順を作る。
%% 値は試しが前段の node へ rpc で persistent_term に置く(設定の値には無い。既定 0 で何もしない)
test_close_delay() ->
    case persistent_term:get(dleam_test_rawconn_close_ms, 0) of
        0 -> ok;
        Ms -> timer:sleep(Ms)
    end.

close(Sock) ->
    drain(Sock).

%% 核の接続を閉じる:`X`(Terminate)を送り shutdown(write) し、核が閉じる(recv が closed)のを drain_ms まで待ってから閉じる。
%% closed | timeout。届いた byte は読み捨てる(往復の残り・FATAL)。待ちの上限を越えた時は notice を 1 行(核が詰まっている印)
drain(Sock) ->
    Ms = drain_ms(),
    catch gen_tcp:send(Sock, <<$X, 4:32>>),
    catch gen_tcp:shutdown(Sock, write),
    _ = (catch inet:setopts(Sock, [{active, false}])),
    R = drain_wait(Sock, erlang:monotonic_time(millisecond) + Ms),
    catch gen_tcp:close(Sock),
    R =:= timeout andalso logger:notice("dleam: the core did not close a connection within drain_ms (~b ms); closed it", [Ms]),
    R.

%% 往復の途中の核の接続を閉じる(便 SW2):`X`(Terminate)を送り、核が閉じる(recv が closed)まで**時間の上限なしで**受け続ける。
%% 届いた byte(往復の残り・ReadyForQuery・FATAL)は読み捨てる。核は往復の文(COMMIT の同期の待ちを含む)を終えてから `X` を読む。
%% shutdown(write) はしない:核に客の半ば閉じを見せず、核が答えるまで socket を開けたままにする。待つ間、呼び手(接続のプロセス)は
%% 生きている ── 池は接続のプロセスが終わった 'EXIT' で台の予算 N を返すので、核が答えるまで N に数わる。closed
drain_inflight(Sock) ->
    catch gen_tcp:send(Sock, <<$X, 4:32>>),
    _ = (catch inet:setopts(Sock, [{active, false}])),
    R = drain_inflight_wait(Sock),
    catch gen_tcp:close(Sock),
    R.

%% 使い回しの無い口(DDL の role の TCP の session が自分で持つ認証の backend、dleam_ws の finish)の往復中の閉じ(便 SW2 r2、ゲート 2 の P1-2):
%% `X` の後に shutdown(write) で EOF も渡し(SW2 の前と同じ)、核が閉じるまで上限なしで受ける。使い回しの無い口は byte をそのまま
%% backend へ渡すので、backend が `X` を終わりとして読まない形になっても EOF で終わる(PG 18 は Sync を待つ間も `X` で終わることを
%% 試しで見た。EOF はその外の形への備え)。核の同期の待ちの間 guest は socket を読まないので、EOF は待ちが終わった後に見える ──
%% 答えるまで数えに残す形は drain_inflight/1 と同じ。closed
drain_inflight_eof(Sock) ->
    catch gen_tcp:send(Sock, <<$X, 4:32>>),
    catch gen_tcp:shutdown(Sock, write),
    _ = (catch inet:setopts(Sock, [{active, false}])),
    R = drain_inflight_wait(Sock),
    catch gen_tcp:close(Sock),
    R.

drain_inflight_wait(Sock) ->
    receive
        {tcp_closed, Sock} -> closed;
        {tcp_error, Sock, _} -> closed;
        {tcp, Sock, _} -> drain_inflight_wait(Sock)
    after 0 ->
        case gen_tcp:recv(Sock, 0) of
            {ok, _} -> drain_inflight_wait(Sock);
            {error, _} -> closed
        end
    end.

%% 接続のプロセスを持たない socket(聞き役の開きで開けなかった物)の閉じを、待ちだけをする小さなプロセスにさせる(呼び手は待たない)。
%% 渡せなければ呼び手が自分で待つ
drain_async(Sock) ->
    Pid = proc_lib:spawn(fun() -> receive {drain, S} -> drain(S) after 5000 -> ok end end),
    case gen_tcp:controlling_process(Sock, Pid) of
        ok -> Pid ! {drain, Sock}, ok;
        _ -> exit(Pid, kill), drain(Sock)
    end.

drain_wait(Sock, Deadline) ->
    receive
        {tcp_closed, Sock} -> closed;
        {tcp_error, Sock, _} -> closed;
        {tcp, Sock, _} -> drain_wait(Sock, Deadline)
    after 0 ->
        Left = Deadline - erlang:monotonic_time(millisecond),
        case Left > 0 andalso gen_tcp:recv(Sock, 0, Left) of
            false -> timeout;
            {ok, _} -> drain_wait(Sock, Deadline);
            {error, timeout} -> timeout;
            {error, _} -> closed
        end
    end.

%% 閉じの待ちの上限(limits.drain_ms。dleam_ffi が persistent_term に置く。起こす前の試しは既定)
drain_ms() ->
    persistent_term:get(dleam_drain_ms, 10000).

cancel(Pid, Key) ->
    #{host := Host} = Target = persistent_term:get(dleam_pg_target),
    case gen_tcp:connect(Host, maps:get(port, Target, 5432), [binary, {active, false}], 2000) of
        {ok, S} -> gen_tcp:send(S, <<16:32, ?CANCEL_REQ:32, Pid:32, Key:32>>), gen_tcp:close(S);
        _ -> ok
    end.
