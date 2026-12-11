%% 対話の取引の口(`GET /v2` の WebSocket、Neon の serverless driver の Pool / Client と同じ口)の session。
%% 設計は tech `_drafts/dleam/06-interactive-tx.v0.md`。1 session = 1 プロセス = 自分の台の backend 1 本(使い回さない)。
%%
%% - transport に依らない:client の byte は {ws_in, Bin}(mist の WebSocket のプロセスから)か、内向きの口の TCP
%%   ({tcp, Sock, Bin})で来る。WebSocket の message の境と Postgres の message の境は一致しない(coalesceWrites で
%%   1 つの frame に複数、1 つの message が複数の frame)ので、byte を連ねてから型と長さで切る
%% - SQL は読まない。client の message は型だけ見て通すか断る。backend の message は CommandComplete の tag・
%%   ReadyForQuery の状態・ErrorResponse・NoticeResponse・DataRow の byte・Copy の始まりだけ見る
%% - 認証:startup の後に AuthenticationCleartextPassword を返し、受けた password で自分の台の Postgres に SCRAM。
%%   前段は秘密を持たない
%% - 往復の終わりの確かめ:idle に戻る往復では最後の CommandComplete から ReadyForQuery までを留め、確かめの問いを
%%   同じ backend に流し、通れば送る。通らなければ FATAL 08007 で閉じる(client は成功を受け取らない)
%% - 同時実行の枠は取引で数える(dleam_pool の「接続を伴わない貸し出し」、HTTP の口と同じ枠)。遊んでいる session は数えない
%% - 書ける primary でない台に着いた session は、startup を受けた時点で primary の台の内向きの口(nodes[].ws_peer)へ
%%   byte ごと回し、以後は継ぐだけ(記録は meter.session の client の側の列だけ)
%% - 持ち主が他のクラスタのテナントの session(/v2・TCP の口)は、startup を受けた時点で持ち主のクラスタの前段の mTLS の口へ
%%   1 行目の印(DLEAM-XR1、dleam_route:session_line/4)付きで byte ごと継ぐ。受ける側(start_routed)は回した側の写しの版に
%%   追いついてから持ち主を引き、持ち主でなければ回し返さない(57P01)。継ぐのはクラスタの間 1 段・中 1 段まで(便 x-relay)
%% - 計量:1 取引 = meter.request 1 行(interface = ws)、session = meter.session 1 行(dleam_meter)
%% - TCP の口(dleam_pgwire、便 dleam-f1-front-tcp):TLS を解いた byte({ssl, Sock, Bin})を同じ session で受ける。
%%   この口だけ startup の replication = database を出口の role(名が `_exit` で終わる)に許し、認証の後は byte を
%%   継ぐだけにする(phase = pass。往復の確かめ・取引の枠・DataRow の上限を掛けない。記録は meter.session の 1 行)
-module(dleam_ws).
-export([start_ws/3, start_peer/6, start_routed/7, serve_tcp/3, client_in/2, client_text/1, client_closed/1, client_sent/2, switched/0,
         switched/1]).
%% 試験用(dleam_ws_test)
-export([split_messages/2, parse_startup/1, patch_ok/1, error_response/3, frames/2, needs_check/1, cap_options/2, backend_idle_in_tx_ms/1,
         replication_refusal/4, msg_scan/3, note_stats/2, tx_cpu/2, session_cpu/1,
         core_close/2, may_have_committed/1, session_check_query/2, adopt_query/2]).
%% 試験用(dleam_conn_c1_test。便 C1)
-export([next_message_ready/1, single_prepare/1, merge_gucs/2, state_verdict/2, scram_final/3, salted/3, scram_keys/4]).
%% 試験用(dleam_q16_test。便 Q16)
-export([settings_pipelined/3, auth_mark_cpu/0]).
%% LISTEN の聞き役と配り(dleam_listen。便 C3)
-export([open_backend/5, open_backend_keep/6, out/2, fatal/3, limit_fatal/4, error_fields/1, session_checks/1]).
%% 便 SW2 r2:DDL の role の TCP の session の backend の閉じ(試しが素の PG で確かめる)
-export([close_own_backend/2]).
%% 便 P6:寿命の来る前の裏の開き直し(試しが直に呼ぶ)
-export([reopen_in_background/2, reopen_run/5]).
%% 試験用(dleam_rt_test。便 P5r)
-export([parse_rt/1, rt_delta/2, rt_sync_verdict/2, rt_keep_match/2, inject/3]).

-include("dleam_ctx.hrl").

-define(PROTO_3, 196608).
-define(SSL_REQ, 80877103).
-define(GSS_REQ, 80877104).
-define(CANCEL_REQ, 80877102).
%% 前段の止めの間に始まった session が client の最初の byte を待つ猶予(stop_first_byte/1。便 E1 r2)
-define(STOP_GRACE_MS, 2000).
%% 核の往復の印(便 P5r、設計 light-first v1 3 節):opt-in の startup の項と、核が ReadyForQuery の直前に送る ParameterStatus の名
-define(RT_OPT, <<"_dleam.rt">>).
-define(RT_NAME, <<"dleam.rt">>).

%% ---------------------------------------------------------------- 入口

%% mist の WebSocket のプロセス(on_init)から。Subject は Gleam の Subject({subject, Owner, Tag})。
%% session のプロセスを起こして返す。session は Owner に {Tag, {to_client, Bin}} と {Tag, close} を送る。
%% Host は upgrade の要求の Host(host の id を照らす。dleam_route:host_refusal/3)
start_ws({subject, Owner, Tag}, PeerIp, Host) ->
    Conf = conf(),
    spawn_opt(fun() ->
                  Mon = erlang:monitor(process, Owner),
                  session(#{transport => {ws, Owner, Tag}, owner_mon => Mon, client_ip => PeerIp, iface => ws,
                            id => new_id(), forwarded_from => undefined, host => Host}, Conf)
              end,
              [link, {max_heap_size, #{size => heap_words(Conf), kill => true, error_logger => true}}]).

%% 内向きの口(dleam_ws_reg の受け手)から:他の台が回してきた session。Sock はこのプロセスへ渡してから active にする。
%% Host は回した台が受けた Host のうち照らす分(dleam_route:peer_host/1。無ければ <<>>)。Iface は client が着いた口
%% (ws | tcp。1 行目の `DLEAM-WS1` / `DLEAM-PG1`)
start_peer(Sock, Id, From, Rest, Host, Iface) ->
    Conf = conf(),
    Pid = spawn_opt(fun() ->
                        receive {dleam_ws_sock, Sock} -> ok after 5000 -> exit(normal) end,
                        %% 1 行目の後ろに続いて届いていた byte は、socket を active にする前に自分へ積む(順を保つ)
                        Rest =/= <<>> andalso (self() ! {tcp, Sock, Rest}),
                        %% active once(読む速さを session が決める)と送りの締め切り(回した側が読まなければ閉じる。r2 P1-2)
                        ok = inet:setopts(Sock, [{active, once} | send_timeout_opts()]),
                        session(#{transport => {tcp, Sock}, owner_mon => undefined, client_ip => <<"peer">>,
                                  iface => Iface, id => Id, forwarded_from => From, host => Host}, Conf)
                    end,
                    [{max_heap_size, #{size => heap_words(Conf), kill => true, error_logger => true}}]),
    ok = gen_tcp:controlling_process(Sock, Pid),
    Pid ! {dleam_ws_sock, Sock},
    Pid.

%% 他のクラスタの前段が継いできた session(dleam_route の mTLS の口が 1 行目 `DLEAM-XR1` を読んだ後。便 x-relay)。
%% Sock は TLS の socket(passive)。From は回したクラスタ、Version は回した側の写しの版(route で追いつく)。
%% client の byte は回した前段が startup から全部継ぐので、ここからは着いた口(Iface)の session と同じに扱う
start_routed(Sock, Id, From, Version, Rest, Host, Iface) ->
    Conf = conf(),
    Pid = spawn_opt(fun() ->
                        receive {dleam_ws_sock, Sock} -> ok after 5000 -> exit(normal) end,
                        Rest =/= <<>> andalso (self() ! {ssl, Sock, Rest}),
                        ok = ssl:setopts(Sock, [{active, once} | send_timeout_opts()]),
                        session(#{transport => {ssl, Sock}, owner_mon => undefined, client_ip => <<"cluster">>,
                                  iface => Iface, id => Id, forwarded_from => undefined,
                                  routed => #{from => From, version => Version}, host => Host}, Conf)
                    end,
                    [{max_heap_size, #{size => heap_words(Conf), kill => true, error_logger => true}}]),
    ok = ssl:controlling_process(Sock, Pid),
    Pid ! {dleam_ws_sock, Sock},
    Pid.

%% TCP の口(dleam_pgwire)から:接続のプロセスがそのまま session になる(戻らない)。Transport は TLS を解いた
%% {ssl, Sock}、または TLS の無い CancelRequest だけの {tcp, Sock}(Initial にその packet)。Sock は passive のまま渡す
serve_tcp(Transport, ClientIp, Initial) ->
    Conf = conf(),
    process_flag(max_heap_size, #{size => heap_words(Conf), kill => true, error_logger => true}),
    case Transport of
        {ssl, S} -> ok = ssl:setopts(S, [{active, once}]);
        {tcp, S} -> Initial =/= <<>> andalso (self() ! {tcp, S, Initial}), ok = inet:setopts(S, [{active, once}])
    end,
    session(#{transport => Transport, owner_mon => undefined, client_ip => ClientIp, iface => tcp,
              id => new_id(), forwarded_from => undefined, host => <<>>}, Conf).

client_in(Session, Bin) -> Session ! {ws_in, Bin}, nil.
client_text(Session) -> Session ! ws_text, nil.
client_closed(Session) -> Session ! ws_closed, nil.
%% mist の WebSocket のプロセスが frame を socket に書き終えた(送った byte の背圧。柏木 P1-1)
client_sent(Session, Bytes) -> Session ! {ws_sent, Bytes}, nil.

%% 見張りの判定が替わった(dleam_probe)。Kind = other:書ける primary が他の台へ移った(新しい判定が Primary(Other))。
%% この台の session を全部閉じる(往復中は 08007、ほかは 57P01)。Kind = held:NoPrimary と Primary(Self) の行き来。核の接続を
%% 持っている session(借りている・DDL の TCP・出口)だけを今のとおり閉じ、遊ぶ session は残す(便 C5、設計 D1 4.2 の 1)。
%% 遊ぶ session の次の往復は、借りる時に判定を見る(lease_conn/1)
switched() ->
    switched(other).

switched(Kind) when Kind =:= other; Kind =:= held ->
    [P ! {dleam_ws_switched, Kind} || P <- dleam_ws_reg:sessions()],
    ok.

conf() -> persistent_term:get(dleam_ws_conf).

heap_words(#{max_heap_bytes := B}) -> B div erlang:system_info(wordsize).

new_id() -> binary:encode_hex(crypto:strong_rand_bytes(16), lowercase).

%% ---------------------------------------------------------------- session

session(St0, Conf) ->
    process_flag(trap_exit, true),
    St = St0#{conf => Conf, phase => startup, cbuf => <<>>, bytes_in => 0, bytes_out => 0,
              at_us => erlang:system_time(microsecond), t0 => now_us(), authed => false,
              transactions => 0, round_trips => 0, tx => $I, rt => undefined, txm => undefined,
              slot => undefined, timers => #{}, discard => false, be => undefined, bbuf => <<>>,
              bmode => idle, stats_prev => {0, 0, 0}, cpu_prev => 0, tx_cpu => 0,
              %% この session の Postgres が核か素か(経路表のクラスタの行の engine、dleam_engine。session の間は同じ値で通す)。
              %% 核の台は /proc を読まず、CPU は統計の問いの 4 列目(cpu_last = 最後に読めた backend の累計)から取る(便 C10f)
              engine => dleam_engine:get(), cpu_last => undefined, close_reason => undefined,
              database => undefined, role => undefined, relay => undefined, relayed_in => 0, relayed_out => 0,
              unacked => 0, paused => false, repl => false, be_armed => true,
              %% 取引の間だけ借りる核の接続(便 C1):lease = dleam_pool の貸し出し | undefined(遊ぶ session は持たない)。
              %% settings = startup の項目の SET、gucs = 尾で写した session の GUC、preps = 名前付きの文(拡張の問いの
              %% Parse の byte)、sqlpreps = SQL の PREPARE の文、conn_preps = 今借りている接続で Parse 済みの名、
              %% pq = 送った Parse ごとに ParseComplete を捨てるか(差し込んだ物)、head = 往復の頭の応答の残りの Z の数
              lease => undefined, conn => undefined, settings => [], gucs => [], preps => #{}, sqlpreps => [],
              conn_preps => #{}, pq => [], head => 0, head_todo => false, be_pid => 0, be_key => 0,
              %% 便 D2b(設計 39 `ddl-route.v0.md` の (2) の /v2・TCP):lane = 借りている接続の種類(dml | ddl | undefined)、
              %% want_lane = 今の往復が借りる先(往復の頭の語)、rec = DML の接続で始めた取引の往復の覚え(client の byte と応答の hash・長さ)、
              %% aborted = 移しの照らしが揃わず前段が持つ取引の誤りの状態(false | true | skip。ROLLBACK・COMMIT まで 25P02)
              lane => undefined, want_lane => dml, rec => undefined, aborted => false, ab => #{},
              %% 便 P5r(設計 light-first v1 3・5 節):借りた接続の核の往復の印。rt_ok = この借りの間、印が seq +1 で続いている
              %% (false = legacy:今の問いを全部送る)、rt_last = 最後に受けた印、rt_pend = 最後の Z の後に印を受けたか、
              %% rt_mark = 取引の差の起点の印、rt_dref = 尾で比べる状態の digest、rt_dhead = 頭の後の digest、
              %% own_in = 借りた接続が DISCARD ALL なしで返された時の持ち物(5b)、head_list = この借りの頭で入れた物
              rt_ok => false, rt_last => undefined, rt_pend => false, rt_mark => undefined, rt_dref => undefined,
              rt_dhead => undefined, own_in => undefined, head_list => undefined, cq => []},
    case dleam_signal:stopping() of
        true -> stop_first_byte(St#{preauth => false});
        false -> session_admit(St, Conf)
    end.

session_admit(St, Conf) ->
    case preauth_slot(St, Conf) of
        ok ->
            loop(set_timer(auth, maps:get(auth_ms, Conf), St#{preauth => true}));
        full ->
            %% 認証の前の session が台の上限に当たり、queue_wait_ms 待っても空かなかった(か待ちの列が埋まっていた)。
            %% startup を読まずに閉じる
            St1 = fatal(St#{preauth => false}, <<"53300">>, <<"too many connections waiting for authentication">>),
            finish(St1)
    end.

%% 前段の止めの間に始まった session と、止めの合図の時に client がまだ何も送っていない session(便 E1 r2、柏木 ゲート 2 P0-1):
%% client の最初の byte(startup)を待ってから FATAL 57P01 を送って閉じる。Postgres が startup を読んでから shutting down の
%% FATAL を返すのと、入口の Worker(dleam-edge)が最初の message を待ってから FATAL 57P03 を送るのと同じ順。client の startup を
%% 読む前に閉じると、後から届いた startup で TCP が RST になり、client が FATAL を読む前に切れうる。TCP の口は TLS の後の
%% startup が帳簿の合図より先に mailbox に届きうるので、始まりで止めの間かを見る(合図の順に頼らない)。来なければ STOP_GRACE_MS で
%% 同じ FATAL を送って閉じる(止めを認証の締め切りまで延ばさない)。client が先に閉じたら今の道で閉じる
stop_first_byte(St) ->
    receive
        {ws_in, _} -> stop_fatal(St);
        {ssl, _, _} -> stop_fatal(St);
        {tcp, _, _} -> stop_fatal(St);
        ws_closed = M -> handle(M, St);
        {'DOWN', _, process, _, _} = M -> handle(M, St)
    after ?STOP_GRACE_MS ->
        stop_fatal(St)
    end.

stop_fatal(St) ->
    finish(fatal(St, <<"57P01">>, <<"terminating connection due to administrator command">>)).

%% 認証の前の session の枠(台ごと。設計 D1 4.1 の 4):上限は前段のメモリの線から引いた数(limits.ws_preauth_sessions)。
%% 満ちていれば即断らず、認証の後の上限と同じく queue_wait_ms の間来た順に待つ(待ちの列の長さは ws_node_waiters まで)。
%% 核の負荷の頭打ちは台の予算 N(認証の backend も数える、dleam_pool:auth_take/1)が持つ。ok | full
preauth_slot(St, Conf) ->
    Info = #{id => maps:get(id, St), at_us => maps:get(at_us, St), forwarded_from => maps:get(forwarded_from, St, undefined)},
    Keys = [{preauth, maps:get(preauth_sessions, Conf), maps:get(node_waiters, Conf)}],
    case dleam_ws_reg:acquire_session(Keys, maps:get(session_wait_ms, Conf), Info) of
        ok -> ok;
        full -> full;
        %% 待ちの間に前段の止めの合図(dleam_ws_reg:stop_sessions/1)が来たら、待ちを捨てて 57P01 で閉じる(止めを待たせない。
        %% 便 E1 r2)。合図は自分へ送り直し、loop の handle が閉じる
        {wait, Ref} ->
            receive
                {dleam_ws_slot, Ref, R} -> R;
                {dleam_ws_switched, stop} = Stop -> self() ! Stop, ok
            end
    end.

%% ws でない transport の backend(active once)は、loop に戻った時点で次を 1 回分だけ読む。ここに戻るのは届いた byte を
%% 処理し終え、client への送り(gen_tcp:send・ssl:send。client が読まなければ送りの締め切りまで戻らない)が済んだ後
%% なので、client が読まない間は backend から読まず、TCP の背圧で Postgres の送りが止まる(r2 P0-1。ws の口は backlog)
loop(#{be_armed := false, phase := ready, be := Be} = St) when is_port(Be) ->
    _ = inet:setopts(Be, [{active, once}]),
    loop(St#{be_armed := true});
loop(St) ->
    receive Msg -> handle(Msg, St) end.

handle({ws_in, Bin}, St) -> client_bytes(Bin, St);
%% TCP の口の client の socket は active once(読む速さを session が決める。継ぐだけの session で mailbox を溜めない)
handle({ssl, Sock, Bin}, #{transport := {ssl, Sock}} = St) ->
    _ = ssl:setopts(Sock, [{active, once}]),
    client_bytes(Bin, St);
handle({tcp, Sock, Bin}, #{transport := {tcp, Sock}} = St) ->
    _ = inet:setopts(Sock, [{active, once}]),
    client_bytes(Bin, St);
handle({tcp, Sock, Bin}, #{be := Sock, phase := pass} = St) ->
    %% 継ぐだけの session(replication):中身は見ずに client へ。送り終えてから次を読む。message の切れ目だけ追い、
    %% ReadyForQuery で終われば流していない間の沈黙の時計を掛ける(repl_idle)
    St1 = repl_backend_scan(Bin, out(St, Bin)),
    _ = inet:setopts(Sock, [{active, once}]),
    loop(St1);
%% ws でない transport の backend は active once:次は loop に戻ったとき(client へ送り終えた後)に読む(r2 P0-1)
handle({tcp, Sock, Bin}, #{be := Sock, transport := {ws, _, _}} = St) -> backend_bytes(Bin, St);
handle({tcp, Sock, Bin}, #{be := Sock} = St) -> backend_bytes(Bin, St#{be_armed := false});
handle({tcp, Sock, Bin}, #{relay := Sock} = St) -> relay_bytes(Sock, Bin, St);
%% クラスタの間で継いだ session(持ち主のクラスタの mTLS の口、便 x-relay)
handle({ssl, Sock, Bin}, #{relay := Sock} = St) -> relay_bytes(Sock, Bin, St);
handle({ws_sent, N}, St) -> loop(acked(N, St));
%% client への送りが失敗した(送りの締め切り・client が閉じた。out が印を付けて自分へ送る)
handle(dleam_ws_send_failed, St) -> finish(St);
handle(ws_text, St) ->
    %% Neon の proxy と同じく text の frame は断って閉じる
    finish(fatal(St, <<"08P01">>, <<"unexpected text message on the WebSocket">>));
handle(ws_closed, St) -> finish(St#{close_reason := client_reason(St)});
handle({'DOWN', Mon, process, _, _}, #{owner_mon := Mon} = St) -> finish(St#{close_reason := client_reason(St)});
handle({tcp_closed, Sock}, #{transport := {tcp, Sock}} = St) -> finish(St#{close_reason := client_reason(St)});
handle({tcp_error, Sock, _}, #{transport := {tcp, Sock}} = St) -> finish(St#{close_reason := client_reason(St)});
handle({ssl_closed, Sock}, #{transport := {ssl, Sock}} = St) -> finish(St#{close_reason := client_reason(St)});
handle({ssl_error, Sock, _}, #{transport := {ssl, Sock}} = St) -> finish(St#{close_reason := client_reason(St)});
handle({tcp_closed, Sock}, #{be := Sock, bmode := drain} = St) -> drain_gave_up(St#{be := undefined});
handle({tcp_error, Sock, _}, #{be := Sock, bmode := drain} = St) -> drain_gave_up(St#{be := undefined});
handle({tcp_closed, Sock}, #{be := Sock} = St) -> backend_lost(St);
handle({tcp_error, Sock, _}, #{be := Sock} = St) -> backend_lost(St);
handle({tcp_closed, Sock}, #{relay := Sock} = St) -> relay_closed(closed, St);
handle({tcp_error, Sock, Reason}, #{relay := Sock} = St) -> relay_closed(Reason, St);
handle({ssl_closed, Sock}, #{relay := Sock} = St) -> relay_closed(closed, St);
handle({ssl_error, Sock, Reason}, #{relay := Sock} = St) -> relay_closed(Reason, St);
handle({timeout, Ref, Name}, #{timers := T} = St) ->
    case T of
        #{Name := Ref} -> timer_fired(Name, St#{timers := maps:remove(Name, T)});
        _ -> loop(St)
    end;
handle(dleam_ws_cancel, St) ->
    %% 利用者の CancelRequest(上限に数えない)
    send_cancel(St),
    loop(St);
handle(dleam_ws_wal_limit, #{bmode := drain} = St) ->
    %% 上限で切った後、往復の終わりと統計を受けている(便 f0 r3)。もう cancel を送った
    loop(St);
handle(dleam_ws_wal_limit, #{rt := #{}, bmode := wrap_end} = St) ->
    %% 移した暗黙の取引の前段の COMMIT・ROLLBACK を待っている(client の文は済んだ。便 D2b)。確かめと同じく止めない
    loop(St);
handle(dleam_ws_wal_limit, #{rt := #{}, bmode := check} = St) ->
    %% 確かめの問いを流している(commit は済んだ)。見張りは文の走っている間だけ止めるので、ここへは行き違いで来る
    loop(St);
handle(dleam_ws_wal_limit, #{rt := #{} = Rt} = St) ->
    %% 見張りが 1 取引の WAL の上限で止めた(dleam_guard の check_limit)。締め切りと同じ道(柏木 P1-4)
    limit_cancel(wal_bytes, Rt, St);
handle(dleam_ws_wal_limit, #{txm := #{}} = St) ->
    %% 往復が済んだ後に届いた(取引はまだ開いていて、client を待っている)。backend は何も走らせていない
    finish(cancel_fatal(wal_bytes, St));
handle(dleam_ws_wal_limit, St) -> loop(St);
%% 前段の止め(SIGTERM、dleam_ws_reg:stop_sessions/1。便 E1):往復が走っている session は commit の手前か後か分からないので 08007。
%% 回した session(relay)は往復の状態を回した先が持ち、ここからは分からないので 08007。ほかは 57P01(Postgres の smart/fast
%% shutdown と同じ文)
handle({dleam_ws_switched, stop}, #{phase := startup, bytes_in := 0} = St) ->
    %% client がまだ何も送っていない(上がった直後・待ちの列):最初の byte を待ってから閉じる(stop_first_byte/1)
    stop_first_byte(St);
handle({dleam_ws_switched, stop}, #{phase := ready, rt := #{}} = St) ->
    finish(fatal(St, <<"08007">>, <<"terminating connection due to administrator command during the round trip; "
                                    "it may have been committed">>));
handle({dleam_ws_switched, stop}, #{phase := relay} = St) ->
    finish(fatal(St, <<"08007">>, <<"terminating connection due to administrator command; "
                                    "a relayed round trip may have been committed">>));
handle({dleam_ws_switched, stop}, St) ->
    finish(fatal(St, <<"57P01">>, <<"terminating connection due to administrator command">>));
handle({dleam_ws_switched, _}, #{phase := ready, rt := #{}} = St) ->
    %% 往復が走っている(commit の返事か確かめを待っている)session:commit の手前か後か分からないので 08007
    finish(fatal(St, <<"08007">>, <<"the writable primary changed during the round trip; "
                                    "it may be committed locally but is not confirmed on the standby">>));
handle({dleam_ws_switched, held}, #{phase := ready, lease := undefined} = St) ->
    %% NoPrimary と Primary(Self) の行き来で、核の接続を持たない(遊ぶ)session は閉じない(便 C5)
    loop(St);
handle({dleam_ws_switched, _}, #{phase := Phase} = St) when Phase =:= ready; Phase =:= pass ->
    finish(fatal(St, <<"57P01">>, <<"terminating connection because the writable primary changed">>));
handle({dleam_ws_switched, _}, St) -> loop(St);
%% 経路表の柵(dleam_route の drainer が 10ms ごとに送る)。取引の外の session は 57P01 で閉じ、取引の中・往復の間は
%% 終わるのを待つ。締め切り(route.fence_cancel_ms)を超えると dleam_ws_fence_kill で取引の中でも閉じる
%% (backend が閉じ、開いていた取引は巻き戻る)。回した session(relay)は回した先の台の drainer が閉じる
handle(dleam_ws_fenced, #{phase := relay} = St) -> loop(St);
handle(dleam_ws_fenced, #{phase := ready, rt := #{}} = St) -> loop(St);
handle(dleam_ws_fenced, #{phase := ready, tx := Tx} = St) when Tx =/= $I -> loop(St);
handle(dleam_ws_fenced, St) ->
    finish(fatal(St, <<"57P01">>, <<"terminating connection because the tenant is being moved to another cluster">>));
handle(dleam_ws_fence_kill, #{phase := relay} = St) -> loop(St);
handle(dleam_ws_fence_kill, #{phase := ready, rt := #{}} = St) ->
    finish(fatal(St, <<"08007">>, <<"the tenant was fenced for a move during the round trip; "
                                    "it may be committed locally but is not confirmed on the standby">>));
handle(dleam_ws_fence_kill, St) ->
    finish(fatal(St, <<"57P01">>, <<"terminating connection because the tenant is being moved to another cluster">>));
handle({dleam_ws_slot, Ref, Result}, #{session_wait := Ref} = St) -> session_waited(Result, St);
%% LISTEN の聞き役からの通知・読まない客の印、聞き役を失った(便 C3、dleam_listen)
handle({dleam_listen, M}, St) -> listen_step(dleam_listen:session_msg(M, St));
handle({'DOWN', Ref, process, _, _}, #{listen := #{mon := Ref}} = St) -> listen_step(dleam_listen:session_msg(lost, St));
handle({'EXIT', _, _}, St) -> loop(St);
handle(_, St) -> loop(St).

client_reason(_) -> <<"client">>.

listen_step({loop, St}) -> loop(St);
listen_step({finish, St}) -> finish(St).

relay_bytes(Sock, Bin, St) ->
    St1 = out(St#{relayed_out := maps:get(relayed_out, St) + byte_size(Bin)}, Bin),
    rearm_relay(Sock, St1),
    loop(St1).

%% 回した socket は ws の口では active true(背圧は backlog)、TCP の口では active once(client へ送り終えてから次を読む)
rearm_relay(Sock, #{transport := {ws, _, _}}) -> _ = Sock, ok;
rearm_relay(Sock, _) -> _ = sock_setopts(Sock, [{active, once}]), ok.

%% 回した socket はクラスタの中なら gen_tcp、クラスタの間なら ssl(便 x-relay)
sock_send(Sock, Data) when is_port(Sock) -> gen_tcp:send(Sock, Data);
sock_send(Sock, Data) -> ssl:send(Sock, Data).

sock_setopts(Sock, Opts) when is_port(Sock) -> inet:setopts(Sock, Opts);
sock_setopts(Sock, Opts) -> ssl:setopts(Sock, Opts).

sock_close(Sock) when is_port(Sock) -> gen_tcp:close(Sock);
sock_close(Sock) -> ssl:close(Sock).

%% 回した先(primary の台の内向きの口)が閉じた。1 byte も返さずに閉じたのは、回された側が session を起こせなかった
%% (内向きの口が 1 行目を断った・session のプロセスが起きる前に落ちた)ということなので、log に残し、
%% meter.session の close_reason を relay_no_reply にする(回された側の行は出来ない。r4)
relay_closed(_, #{close_reason := <<"cancel">>} = St) ->
    finish(St);
relay_closed(Why, #{relayed_out := 0, forwarded_to := Name, relayed_in := In} = St) ->
    %% 文字列にしてから渡す(書式と引数の組のままだと Gleam の log の書式が組のまま出す)
    logger:warning(lists:flatten(io_lib:format("dleam: ws relay ~s to ~s closed by the peer before any reply "
                                               "(~p, ~b bytes relayed)", [maps:get(id, St), Name, Why, In]))),
    finish(St#{close_reason := <<"relay_no_reply">>});
relay_closed(_, St) ->
    finish(St#{close_reason := <<"relay">>}).

%% ---------------------------------------------------------------- client の byte

client_bytes(Bin, #{phase := relay, relay := Sock} = St) ->
    case sock_send(Sock, Bin) of
        ok -> loop(St#{relayed_in := maps:get(relayed_in, St) + byte_size(Bin)});
        {error, Why} -> relay_closed(Why, St)
    end;
client_bytes(Bin, #{phase := pass, be := Sock, bytes_in := In} = St) ->
    %% 継ぐだけの session(replication):CopyBoth の CopyData も型を見ずに backend へ
    _ = gen_tcp:send(Sock, Bin),
    loop(repl_client_scan(Bin, St#{bytes_in := In + byte_size(Bin)}));
%% 沈黙の時計(session_idle・idle_in_tx)は byte が届いても止めない。往復が始まったとき(start_rt)に止める ──
%% message の途中で黙る client と、枠で断られた往復の後の session も時計で閉じる(柏木 P2-1)
client_bytes(Bin, #{cbuf := Buf, bytes_in := In} = St) ->
    client_step(St#{cbuf := <<Buf/binary, Bin/binary>>, bytes_in := In + byte_size(Bin)}).

client_step(#{phase := startup, cbuf := Buf} = St) ->
    case Buf of
        <<Len:32, Rest/binary>> when Len < 8; Len > 10240 ->
            _ = Rest,
            finish(fatal(St, <<"08P01">>, <<"invalid length of startup packet">>));
        <<Len:32, _/binary>> when byte_size(Buf) >= Len ->
            <<_:32, Body:(Len - 4)/binary, Rest/binary>> = Buf,
            startup_packet(Body, St#{cbuf := Rest}, Buf);
        _ ->
            loop(St)
    end;
client_step(#{phase := password, cbuf := Buf} = St) ->
    case Buf of
        <<$p, Len:32, _/binary>> when Len > 1028; Len < 4 ->
            finish(fatal(St, <<"08P01">>, <<"invalid password packet size">>));
        <<$p, Len:32, Rest/binary>> when byte_size(Rest) >= Len - 4 ->
            <<Body:(Len - 4)/binary, Rest2/binary>> = Rest,
            Password = hd(binary:split(Body, <<0>>)),
            authenticate(host_checked(Password, St), St#{cbuf := Rest2});
        <<$p, _/binary>> ->
            loop(St);
        <<>> ->
            loop(St);
        _ ->
            finish(fatal(St, <<"08P01">>, <<"expected password response">>))
    end;
client_step(#{phase := ready} = St) ->
    client_messages(St);
client_step(#{phase := pass, cbuf := Buf, be := Sock} = St) ->
    %% 認証の間に届いていた byte(startup の後ろに重ねた最初の命令)を渡してから継ぐ
    Buf =/= <<>> andalso gen_tcp:send(Sock, Buf),
    loop(repl_client_scan(Buf, St#{cbuf := <<>>}));
client_step(#{phase := session_wait, cbuf := Buf, conf := #{max_request_bytes := Max}} = St)
  when byte_size(Buf) > Max ->
    %% session の空きを待つ間は message を backend へ渡せないので、溜める byte を 1 message の上限で切る
    finish(limit_fatal(St, <<"54000">>, <<"request_bytes">>, request_too_large(Max)));
client_step(St) ->
    loop(St).

%% Raw は startup の packet を含む、まだ backend にも peer にも渡していない client の byte の全部(回すときに使う)
startup_packet(<<?SSL_REQ:32>>, St, _Raw) ->
    %% forceDisablePgSSL = false のときだけ来る。暗号は wss が持つので断る
    client_step(out_raw(St, <<"N">>));
startup_packet(<<?GSS_REQ:32>>, St, _Raw) ->
    client_step(out_raw(St, <<"N">>));
startup_packet(<<?CANCEL_REQ:32, Pid:32, Key:32>>, St, Raw) ->
    %% 別の WebSocket で来る cancel。pid の上位の byte が台の番号。他の台の session なら peer へ回す
    case dleam_ws_reg:node_of_pid(Pid) of
        self ->
            dleam_ws_reg:cancel(Pid, Key),
            finish(St#{close_reason := <<"cancel">>, preauth_release => true});
        {peer, Name} ->
            %% 回された側は cancel を渡して何も返さずに閉じる(relay_closed はこれを relay_no_reply にしない)
            relay_to(Name, Raw, St#{close_reason := <<"cancel">>});
        unknown ->
            finish(St#{close_reason := <<"cancel">>})
    end;
startup_packet(<<?PROTO_3:32, Params/binary>>, St, Raw) ->
    case parse_startup(Params) of
        {ok, P} ->
            #{<<"user">> := Role} = P,
            Db = maps:get(<<"database">>, P, Role),
            case {valid_name(Db), valid_name(Role)} of
                {true, true} ->
                    %% replication は予約名より先に見る(物理の接続は role に依らず 08P01)
                    Repl = case maps:find(<<"replication">>, P) of
                               {ok, V} -> replication_refusal(maps:get(iface, St), V, Role, Db);
                               error -> undefined
                           end,
                    %% 予約名(Dleam 自身の database・role)は R 3 の前に 28000(認証の前。Postgres へは繋がない)。
                    %% DDL の口の role は dleam_reserved が除くので、下の 0A000 の道に残る(予約の database は 28000 が先)。
                    %% 普通の SQL の session では出口の role(`<database>_exit`)も 28000(便 dleam-x1c-front-exit)
                    Reserved = case Repl of
                                   undefined -> dleam_reserved:sql_refusal(Db, Role);
                                   _ -> dleam_reserved:refusal(Db, Role)
                               end,
                    case {Reserved, dleam_ddl:is_role(Db, Role)} of
                        _ when Repl =/= undefined, Repl =/= <<>> ->
                            finish(fatal(St, <<"08P01">>, Repl));
                        {Why, _} when Why =/= <<>> ->
                            finish(fatal(St, <<"28000">>, Why));
                        _ when Repl =:= <<>> ->
                            route(St#{params => P, database := Db, role := Role, repl := true}, Raw);
                        {_, true} when map_get(iface, St) =:= tcp ->
                            %% DDL の role の TCP の session(便 C2、dleam_hold):貸さずに session の間持つ。時間の上限は DDL の口の値
                            route(St#{params => P, database := Db, role := Role, ddl_tcp => true,
                                      conf := dleam_hold:ddl_conf(maps:get(conf, St))}, Raw);
                        {_, true} ->
                            %% DDL の口の role は /v2 に繋がせない(設計 06 の鷹野の裁き 5、柏木 P1-8a。TCP の口は上の節で通す、便 C2)
                            finish(fatal(St, <<"0A000">>, <<"dleam: the DDL role cannot connect to the interactive "
                                                            "interface (/v2); use the HTTP interface">>));
                        {_, false} ->
                            %% Free の 1 日の DU の上限(limits 便、dleam_du_cap):Postgres へ繋ぐ前に断る
                            case dleam_du_cap:over(Db) of
                                true -> finish(fatal(St, <<"53400">>, dleam_du_cap:message()));
                                false -> route(St#{params => P, database := Db, role := Role}, Raw)
                            end
                    end;
                _ -> finish(fatal(St, <<"08P01">>, <<"invalid database or role name">>))
            end;
        {error, Message} ->
            finish(fatal(St, <<"08P01">>, Message))
    end;
startup_packet(<<Major:16, Minor:16, _/binary>>, St, _Raw) ->
    finish(fatal(St, <<"08P01">>, iolist_to_binary(io_lib:format("unsupported frontend protocol ~b.~b", [Major, Minor]))));
startup_packet(_, St, _Raw) ->
    finish(fatal(St, <<"08P01">>, <<"invalid startup packet">>)).

%% startup の replication(設計 08「出ていく:認証は出口専用の role で…」)。通すのは TCP の口の `database`(論理)を
%% 繋ぐ database の出口の role(`<database>_exit`)で名乗る接続だけで、<<>> を返す。物理(true・on・yes・1)とその他の
%% 値、出口でない role、他の database の出口の role、ws の口は断る理由を返す(呼び手が FATAL 08P01)。出口の role は
%% X-1 が `<テナント>_exit` で作る。database と組で見るので、CONNECT が 1 か所緩んでも他テナントの出口の role では
%% 繋がらない(r2 P1-3)。PG の側(L-7)も superuser でない REPLICATION を自分の database の論理の slot に絞るので、
%% これは重ねの守り
replication_refusal(tcp, <<"database">>, Role, Db) ->
    case Db =/= <<>> andalso Role =:= <<Db/binary, "_exit">> of
        true -> <<>>;
        false -> <<"dleam: logical replication connections are allowed only for the database's exit role "
                   "(<database>_exit)">>
    end;
replication_refusal(tcp, _, _, _) ->
    <<"dleam: only logical replication (replication=database) is supported">>;
replication_refusal(ws, _, _, _) ->
    <<"dleam: replication connections are not supported over the interactive interface (/v2); "
      "use the PostgreSQL port">>.

%% 受ける startup の項目は名を決めて受け、ほかは 08P01 で断る(黙って捨てると options の search_path が効かないまま書く)。
%% replication の値は startup_packet が replication_refusal で見る
-define(ALLOWED, [<<"user">>, <<"database">>, <<"client_encoding">>, <<"application_name">>, <<"statement_timeout">>,
                  <<"lock_timeout">>, <<"idle_in_transaction_session_timeout">>, <<"options">>, <<"replication">>]).

parse_startup(Bin) ->
    Parts = binary:split(Bin, <<0>>, [global]),
    case pairs(Parts, #{}) of
        {ok, P} ->
            case [K || K <- maps:keys(P), not lists:member(K, ?ALLOWED)] of
                [Bad | _] -> {error, <<"unsupported startup parameter: ", (clean(Bad))/binary>>};
                [] ->
                    %% options の `-c _dleam.…`(`_dleam.lane`・`_dleam.hold`)も前段だけが付ける項:client が送れば 08P01(便 D2b)
                    Reserved = [K || {K, _} <- options(maps:get(<<"options">>, P, <<>>)), reserved_option(K)],
                    case P of
                        _ when Reserved =/= [] ->
                            {error, <<"unsupported startup parameter: ", (clean(hd(Reserved)))/binary>>};
                        #{<<"user">> := U} when U =/= <<>> ->
                            case maps:get(<<"client_encoding">>, P, <<"UTF8">>) of
                                E when E =:= <<"UTF8">>; E =:= <<"utf8">>; E =:= <<"UTF-8">>; E =:= <<"'utf-8'">> ->
                                    {ok, P};
                                _ -> {error, <<"client_encoding must be UTF8">>}
                            end;
                        _ -> {error, <<"no PostgreSQL user name specified in startup packet">>}
                    end
            end;
        error ->
            {error, <<"invalid startup packet layout">>}
    end.

%% 前段だけが付ける startup の項(`_dleam.lane`・`_dleam.hold` ほか `_dleam.` の頭)。大文字小文字は Postgres の GUC の名と同じく区別しない
reserved_option(K) ->
    case string:lowercase(K) of
        <<"_dleam.", _/binary>> -> true;
        _ -> false
    end.

pairs([<<>> | _], Acc) -> {ok, Acc};
pairs([K, V | Rest], Acc) -> pairs(Rest, Acc#{K => V});
pairs(_, _) -> error.

valid_name(<<>>) -> false;
valid_name(Name) when byte_size(Name) > 63 -> false;
valid_name(Name) -> not lists:any(fun(B) -> B < 16#20 orelse B =:= 16#7f end, binary_to_list(Name)).

clean(Bin) -> << <<(case B >= 16#20 andalso B < 16#7f of true -> B; false -> $? end)>> || <<B>> <= binary:part(Bin, 0, min(64, byte_size(Bin))) >>.

%% ---------------------------------------------------------------- 書ける primary を引く・回す

route(#{conf := Conf, database := Db} = St, Raw) ->
    Deadline = now_ms() + maps:get(deadline_ms, Conf),
    %% 他のクラスタから継がれてきた session は、/sql と同じく回した側の写しの版に追いついてから持ち主を引く(最大 1 秒)
    Routed = maps:get(routed, St, undefined),
    case Routed of
        #{version := V} -> dleam_route:ensure_version(V, Deadline);
        undefined -> nil
    end,
    %% 経路表(dleam_route):柵の間は締め切りまで待たせ、持ち主が他のクラスタなら持ち主のクラスタの前段へ継ぐ(便 x-relay)。
    %% 継ぐのはクラスタの間で 1 段・クラスタの中で 1 段まで:他のクラスタから継がれてきた session と、クラスタの中で
    %% 回されてきた session は、持ち主でなければ回し返さず 57P01(移しの途中。driver の Pool は繋ぎ直す)
    case dleam_route:ws_admit(Db, Deadline) of
        local -> route_node(St, Raw, Deadline);
        {moved, Owner, Url, Version} when Routed =:= undefined ->
            case maps:get(forwarded_from, St) of
                undefined -> relay_cluster(Owner, Url, Version, Raw, St);
                _ -> finish(fatal(St, <<"57P01">>, <<"dleam: forwarded to a node whose cluster does not own the tenant "
                                                     "(the tenant has moved to cluster ", Owner/binary, ")">>))
            end;
        {moved, Owner, _, _} ->
            finish(fatal(St, <<"57P01">>, <<"dleam: routed to a cluster that does not own the tenant (the route table "
                                             "is changing; owner ", Owner/binary, "); not sent back">>));
        {unavailable, Reason} ->
            finish(fatal(St, <<"57P03">>, <<"dleam: database unavailable: ", Reason/binary>>))
    end.

%% 持ち主のクラスタの前段の mTLS の口へ、1 行目の印(dleam_route:session_line/4)と startup からの byte を継ぎ、以後は
%% byte を両方向に継ぐだけにする(クラスタの中の relay_to と同じ phase relay。記録は meter.session の client の側の列)
relay_cluster(Owner, Url, Version, Raw, #{id := Id, cbuf := Rest} = St) ->
    case dleam_route:connect_cluster(Url) of
        {ok, Sock} ->
            Line = dleam_route:session_line(Id, Version, maps:get(iface, St),
                                            dleam_route:peer_host(maps:get(host, St, <<>>))),
            Pending = binary:part(Raw, 0, byte_size(Raw) - byte_size(Rest)),
            case ssl:send(Sock, [Line, Pending, Rest]) of
                ok ->
                    St1 = cancel_timer(auth, St),
                    release_preauth(St1),
                    %% ws の口は active true(背圧は backlog)、TCP の口は active once(rearm_relay と同じ)
                    Active = case maps:get(transport, St1) of {ws, _, _} -> true; _ -> once end,
                    ok = ssl:setopts(Sock, [{active, Active}]),
                    loop(St1#{phase := relay, relay := Sock, cbuf := <<>>, preauth := false, forwarded_to => Url,
                              relayed_in := byte_size(Raw)});
                {error, Why} ->
                    catch ssl:close(Sock),
                    cluster_unreachable(Owner, Why, St)
            end;
        {error, Why} ->
            cluster_unreachable(Owner, Why, St)
    end.

cluster_unreachable(Owner, Why, St) ->
    logger:warning(lists:flatten(io_lib:format("dleam: session relay to cluster ~s failed: ~p", [Owner, Why]))),
    finish(fatal(St, <<"57P03">>, <<"dleam: database unavailable: the front of the tenant's cluster ", Owner/binary,
                                    " is unreachable">>)).

route_node(#{forwarded_from := From} = St, Raw, Deadline) ->
    case {dleam_probe:route(Deadline), From} of
        {local, _} ->
            password_request(St);
        {{forward, _}, undefined} ->
            {primary, Name} = dleam_probe:decision(),
            relay_to(Name, Raw, St);
        {{forward, _}, _} ->
            %% 回されてきた先も primary でない(切り替えの最中)。回し返さない
            finish(fatal(St, <<"57P01">>, <<"forwarded to a node that is not the writable primary">>));
        {{unavailable, Reason}, _} ->
            finish(fatal(St, <<"57P03">>, <<"dleam: database unavailable: ", Reason/binary>>))
    end.

%% 認証を求める(R 3)。replication の session は、この台(書ける primary)の walsender の席を使うので、ここで台ごとの
%% 鍵 repl_node(limits.repl_node_sessions)を取る ── 認証の前から数え、session のプロセスが終われば返る
%% (dleam_ws_reg の monitor)。超えた接続は password を待たずに 53300(Postgres へは繋がない)。password を持たない
%% 相手が replication の startup を回し続けても、pgaf の standby の walreceiver の席を残す(便 dleam-x1c-front-exit r2)
password_request(#{repl := true, conf := Conf} = St) ->
    case dleam_ws_reg:acquire(repl_node, maps:get(repl_node_sessions, Conf)) of
        ok ->
            client_step(out(St#{phase := password}, auth_request(3)));
        full ->
            finish(fatal(St, <<"53300">>, <<"dleam: too many replication connections already on this node "
                                            "(limits.repl_node_sessions)">>))
    end;
password_request(St) ->
    client_step(out(St#{phase := password}, auth_request(3))).

relay_to(Name, Raw, #{id := Id, cbuf := Rest} = St) ->
    case dleam_ws_reg:connect_peer(Name) of
        {ok, Sock} ->
            Self = persistent_term:get(dleam_ws_self),
            %% host の id は照らす台(回した先の書ける primary)へ運ぶ。照らす形の host でなければ今の 3 項目の行
            %% 1 行目の名は client が着いた口(DLEAM-WS1 = ws、DLEAM-PG1 = TCP の口。回された側が replication を見分ける)
            Magic = case maps:get(iface, St) of tcp -> <<"DLEAM-PG1">>; ws -> <<"DLEAM-WS1">> end,
            Line = case dleam_route:peer_host(maps:get(host, St, <<>>)) of
                       <<>> -> <<Magic/binary, " ", Id/binary, " ", Self/binary, "\n">>;
                       Host -> <<Magic/binary, " ", Id/binary, " ", Self/binary, " ", Host/binary, "\n">>
                   end,
            Pending = binary:part(Raw, 0, byte_size(Raw) - byte_size(Rest)),
            ok = gen_tcp:send(Sock, [Line, Pending, Rest]),
            St1 = cancel_timer(auth, St),
            release_preauth(St1),
            rearm_relay(Sock, St1),
            loop(St1#{phase := relay, relay := Sock, cbuf := <<>>, preauth := false, forwarded_to => Name,
                      relayed_in := byte_size(Raw)});
        {error, Reason} ->
            logger:warning("dleam: ws relay to ~s failed: ~p", [Name, Reason]),
            finish(fatal(St, <<"57P03">>, <<"dleam: database unavailable: the writable primary's front is unreachable">>))
    end.

%% ---------------------------------------------------------------- 認証と backend

%% host の id(`<id>.<route.id_domain>`)が database に対応しなければ、SCRAM で必ず落ちる password に替える。HTTP の口
%% (dleam/server の refuse_host)と同じ規則で、password 違いと同じ所(書ける primary の台)・同じ道(backend の SCRAM)を
%% 通るので、応答(FATAL 28P01)・記録・時間が password 違いと同じになる(id があるかを確かめる口を作らない)
host_checked(Password, #{host := Host, database := Db}) ->
    case dleam_route:host_refusal(Host, <<>>, Db) of
        true -> dleam_route:refusal_password();
        false -> Password
    end.

authenticate(Password, #{conf := Conf, repl := Repl} = St0) ->
    T0 = now_us(),
    test_auth_delay(),
    %% 認証の backend も台の予算 N に数える(設計 D1 4.1 の 3):開く前に 1 本取る。満ちていれば一番長く遊ぶ接続を閉じさせ、
    %% ws_auth_ms の内で空きを待つ。replication の session(walsender)は max_connections でなく max_wal_senders を使うので数えない
    case Repl orelse dleam_pool:auth_take(maps:get(auth_ms, Conf)) of
        full ->
            finish(fatal(St0, <<"53300">>, <<"dleam: too many connections to the database are being opened on this node; "
                                             "try again">>));
        _ ->
            authenticate_open(Password, T0, St0)
    end.

authenticate_open(Password, T0, #{database := Db, role := Role, conf := Conf, repl := Repl} = St0) ->
    %% 開けなかった時は socket も受け取り、client に答えて閉じた後に、核が閉じるのを待ってから N の 1 本を返す(finish の drain_after。
    %% 便 C9:待つ間 client の答えを遅らせない)
    case open_backend_keep(Db, Role, Password, Conf, dleam_hold:open_mode(St0)) of
        {ok, Sock, BePid, BeKey, Params, Mat} ->
            %% startup の Z の印(池へ入れる時の起点。便 P5r):以後の同期の問いの印で置き直す(rt_sync_seen/1)
            rt_auth_put(maps:get(?RT_NAME, Params, undefined)),
            %% 上限の空きを待った session は backend を 2 度開く(connect_us は 2 度の和)。
            %% 鍵(便 Q16 から ClientKey・ServerKey)は fun に包んで session の間だけ持つ(log に中身が出ない。session の終わりで捨てる)
            St = St0#{be := Sock, be_pid => BePid, be_key => BeKey, key => fun() -> Mat end,
                      be_params => Params,
                      epoch => dleam_pool:role_epoch(Db, Role),
                      connect_us => maps:get(connect_us, St0, 0) + now_us() - T0},
            case dleam_hold:checks(St, session_checks(St)) of
                {ok, Mode} ->
                    %% password は待った後に開き直すときだけ使う。log に中身が出ないよう fun に包む
                    %% DU の起点を認証で取るのは backend を session の間持つ DDL の role の TCP の session だけ(unguarded = PG の中の
                    %% WAL の上限が効いている database も取引を数える。柏木 f0 gate2)。取引の間だけ借りる session(便 C1 の道)は
                    %% 借りる時の頭が force flush 付きで起点を取り直すので、認証では流さない(便 C9、設計 D2 2.4。認証の問いを 2 つに)。
                    %% その session の CPU の起点は 0 から、認証の分は adopt_backend の backend_cpu で取る
                    St1 = case Repl of
                              true -> St;
                              false when is_map_key(ddl_tcp, St) -> St#{stats_prev := stats_baseline(Sock, maps:get(engine, St))};
                              false -> St#{stats_prev := undefined}
                          end,
                    admitted(Params, St1#{guarded => Mode =/= unguarded, password => fun() -> Password end});
                {fatal, Code, Message} ->
                    %% 核が閉じるまで台の予算 N の 1 本を持つ(finish が client を閉じた後に待ち、返す。便 C9)
                    finish(fatal(St#{be := undefined, drain_after => Sock}, Code, Message))
            end;
        {error, {pg, Fields}, Sock} ->
            %% Postgres の FATAL をそのまま(28P01 の password の誤り、3D000 の無い database など)
            St = St0#{close_reason := maps:get($C, Fields, <<"XX000">>), drain_after => Sock},
            finish(out(St, error_response(<<"FATAL">>, maps:get($C, Fields, <<"XX000">>),
                                          maps:get($M, Fields, <<"authentication failed">>))));
        {error, Reason, Sock} ->
            %% 認証の締め切り・拒み:捨てた backend が核に残る間は N の 1 本を持つ(finish が client を閉じた後に待つ。便 C9 の試し 6)
            open_failed(Reason, St0#{drain_after => Sock});
        {error, Reason} ->
            open_failed(Reason, St0)
    end.

open_failed(Reason, St0) ->
    logger:warning("dleam: ws backend open failed: ~p", [Reason]),
    %% 締め切り・接続の拒み(核が混んでいる)では全部のプールを捨てない(便 C5、設計 D1 4.2 の 2)
    dleam_probe:open_failed(iolist_to_binary(io_lib:format("ws: backend open failed: ~0p", [Reason])), Reason),
    finish(fatal(St0, <<"57P03">>, <<"dleam: database unavailable: could not connect to the database">>)).

%% 取引の DU の起点(便 f0):backend を開いた分(startup・確かめの問い)のページを最初の取引に付けない。対話の口は
%% session ごとに新しい backend なので、毎 session 当たる「冷えた接続」の分はうちの作りのせいで、客に払わせない
%% (unit.v0「冷えた接続の分は顧客に払わせない形にする」)。1 つ目の問いが統計の問いを 1 度流して catalog を温め、
%% 終わりで統計を書き切らせる(force)。2 つ目の問いで読んだ値が起点。読めなければ undefined(最初の取引のページと
%% WAL は数えない ── 多く取る向きに倒さない)
stats_baseline(Sock, Engine) ->
    case sync_query(Sock, dleam_pg_text:warm_stats_query(Engine)) of
        {ok, _} ->
            case sync_query(Sock, dleam_pg_text:wal_stats_query(Engine)) of
                {ok, [Cells]} -> stats_cells(Cells);
                _ -> undefined
            end;
        _ ->
            undefined
    end.

%% 統計の問いの 1 行(cells/1 の 3 つの binary)を {WAL, FPI, ページ} に
stats_cells([W, F, P]) when is_binary(W), is_binary(F), is_binary(P) ->
    try {binary_to_integer(W), binary_to_integer(F), binary_to_integer(P)}
    catch error:badarg -> undefined
    end;
%% 核の台の 4 列(4 つ目は backend の CPU。NULL なら undefined ── /proc へは落とさない)
stats_cells([W, F, P, C]) when is_binary(W), is_binary(F), is_binary(P) ->
    try {binary_to_integer(W), binary_to_integer(F), binary_to_integer(P),
         case C of null -> undefined; _ -> binary_to_integer(C) end}
    catch error:badarg -> undefined
    end;
stats_cells(_) ->
    undefined.

%% session を開くときの確かめ:書ける primary に繋がったか、patch(dleam-synccommit)が効いている台か。
%% 役の口(dleam_role、便 P1b)が答えれば SQL の問いを流さない:P の CPU が詰まっても、確かめが backend の取り合いと
%% statement_timeout(受けの 5 秒より長い)に並ばない。印と patch は前に SQL の確かめで読んだ値。覚えていなければ SQL の確かめ
session_checks(#{repl := Repl} = St) ->
    Db = maps:get(database, St, undefined),
    case dleam_role:ask() of
        writable when Repl ->
            {ok, unguarded};
        %% 継ぐだけの session(replication)は、書きを受ける primary に着いたことだけを見る(SQL の確かめの replication の項と同じく
        %% 同期の受け手を問わない):同期の受け手の無い single・wait_primary でも通す
        unsynced when Repl ->
            {ok, unguarded};
        writable ->
            %% 覚えた値の期限が来ていれば、この session は覚えた値のまま開け、背景で SQL の確かめを 1 本流して入れ替える(便 P1d)
            case dleam_role:lookup(Db, fun() -> refresh_check(St) end) of
                {Mode, Patch} -> patch_checked(Patch, Mode);
                undefined -> sql_session_checks(St)
            end;
        not_writable ->
            dleam_role:forget(),
            dleam_probe:probe_now(),
            {fatal, <<"57P03">>, <<"dleam: database unavailable: connected node is not a writable primary">>};
        %% 同期の受け手の無い primary の普通の session:SQL の確かめで synchronous_standby_names が空なのと同じく 57P03
        unsynced ->
            dleam_role:forget(),
            dleam_probe:probe_now(),
            {fatal, <<"57P03">>, <<"dleam: database unavailable: connected node is not a writable primary">>};
        no_answer ->
            dleam_role:forget(),
            sql_session_checks(St);
        none ->
            sql_session_checks(St)
    end.

%% 背景の確かめ(便 P1d、dleam_role の期限):この session の鍵で新しい backend を 1 本開け、確かめの 1 行を読んで閉じる
%% (session の backend とは別。客の文の列に並ばない)。開けない・問いが誤りなら {error, _}(dleam_role が覚えた値を捨てる)。
%% 開く 1 本は台の予算 N から待たずに取る(便 Q3、監査 B-P0-1):空きが無ければ開かず {error, busy}。閉じは核が閉じるのを見てから
%% (便 C9 の drain)予算を返す。呼び手は dleam_role の確かめのプロセスで、切られて('DOWN')も registry が 1 本を返す
refresh_check(#{role := Role, conf := Conf, key := Key} = St) ->
    case dleam_pool:auth_take(0) of
        ok ->
            try refresh_open(maps:get(database, St), Role, {key, Key()}, Conf)
            after dleam_pool:auth_give()
            end;
        full ->
            {error, busy}
    end.

refresh_open(Db, Role, Cred, Conf) ->
    case open_backend_keep(Db, Role, Cred, Conf, false) of
        {ok, Sock, _, _, _, _} ->
            try sync_query(Sock, dleam_exec:refresh_query()) of
                {ok, [Row]} -> {ok, [case C of null -> undefined; _ -> C end || C <- Row]};
                {ok, _} -> {error, no_row};
                {error, _} = E -> E
            after
                dleam_rawconn:drain(Sock)
            end;
        {error, Reason, Sock} ->
            dleam_rawconn:drain(Sock),
            {error, Reason};
        {error, _} = E ->
            E
    end.

%% PG の中の WAL の速さの上限が効いている database は、HTTP の口と同じく前段の WAL の守りを掛けない
patch_checked(PatchOk, Mode) ->
    case PatchOk orelse unpatched_allowed() of
        true -> {ok, Mode};
        false ->
            {fatal, <<"0A000">>,
             <<"dleam: the interactive interface (/v2) is not available on this node: "
               "the Postgres build lacks the dleam-synccommit patch or "
               "dleam.protect_synchronous_commit is off">>}
    end.

%% SQL の確かめ(1 つの問いで)。問いの形は session_check_query/2(便 Q11r):startup の ParameterStatus が読みだけでも受けの間でもなく、
%% 台の patch を覚えていれば pg_settings を引かない軽い形
sql_session_checks(#{be := Sock, repl := Repl} = St) ->
    Known = dleam_role:known_patch(),
    {Shape, Q} = session_check_query(maps:get(be_params, St, #{}), Known),
    %% 確かめの問いは statement_timeout を外して流す(便 Q4):startup の statement_timeout(アプリの値、既定 10 秒)は客の文の上限で、
    %% 前段の確かめに掛けると核が混んだ時に 57014 で切られ、客の断りになる(12-10 21:31 に確かめの問いの statement timeout 242)。
    %% replication の session は startup に statement_timeout を入れないので外さない
    Run = case Repl of
              true -> sync_query(Sock, Q);
              false -> sync_query_untimed(Sock, Q)
          end,
    case Run of
        {ok, [[<<"false">>, _, _, _, _]]} when Repl ->
            %% 継ぐだけの session(replication)は、書ける primary に着いたこと(recovery でも柵の中でもない)だけを見て、
            %% 同期の受け手と patch(dleam-synccommit)を問わない。walsender は普通の SQL も受け、テナントが自分の表に
            %% 書きを GRANT すれば出口の role で書ける(前段は byte を読まないので、往復の確かめ・取引の枠・時間の上限の
            %% 外)。塞ぐのは PG の側:絞った session(DleamReplRestricted)の walsender の SQL を read-only にする(L-7 の
            %% 続き)と、X-1 が出口の role に敷く temp_file_limit。TCP の口を本番で開ける前に済ませる(柏木 gate2 r1
            %% P1-1、鷹野の裁定。docs/f1-front-tcp/results.md の r2)
            {ok, unguarded};
        {ok, [[<<"false">>, Names, Protect, Patchset, Rate]]} ->
            case string:trim(Names) of
                <<>> ->
                    dleam_probe:probe_now(),
                    {fatal, <<"57P03">>, <<"dleam: database unavailable: connected node is not a writable primary">>};
                _ ->
                    Mode = dleam_ddl:parse_mode(bin_or_undefined(Patchset), bin_or_undefined(Rate)),
                    dleam_role:remember_mode(maps:get(database, St, undefined), Mode),
                    %% 軽い形は patch を問わない(覚えた値を使う。覚えた時刻は置き直さない ── 期限の確かめは今まで通り full の問い)
                    PatchOk = case Shape of
                                  full -> dleam_role:remember_patch(patch_ok(Protect)), patch_ok(Protect);
                                  light -> Known
                              end,
                    patch_checked(PatchOk, Mode)
            end;
        {ok, _} ->
            dleam_probe:probe_now(),
            {fatal, <<"57P03">>, <<"dleam: database unavailable: connected node is not a writable primary">>};
        %% 確かめの問い自体が DB の誤りで返った(負荷の下の 57014 など):primary でないとは分からないので、その誤りのまま返す
        %% (切り替えの類 57P03 `writable check failed` にしない。便 P1、T12 r3 の F13)。DB に届かない側(08・57P01..03・53300)の字と、
        %% 誤りの形が無い失敗(socket が閉じた・答えが来ない)だけが今まで通りの 57P03
        {error, #{$C := Code} = Fields} ->
            case dleam_exec:unavailable_code(Code) of
                true -> {fatal, <<"57P03">>, <<"dleam: database unavailable: writable check failed">>};
                false -> {fatal, Code, maps:get($M, Fields, <<"writable check failed">>)}
            end;
        {error, _} ->
            {fatal, <<"57P03">>, <<"dleam: database unavailable: writable check failed">>}
    end.

%% 新しい接続の確かめの問いの形(便 Q11r)。列は 5 つで並びは同じ(書けない・同期の受け手の名・patch・印 2 つ)。
%% - full:今までの問い(dleam_exec:writable_query/0 の pg_settings の柵 + patch の pg_settings + 印)
%% - light:pg_settings を引かない。核に strace を付けた Q11 の 1 本で、冷えた catcache の pg_settings の view の走査が前段↔核の段の最大
%%   (64 ms / 54 ms の段の約 6 割)。使うのは次の 3 つが揃った時だけ:
%%   1. startup の ParameterStatus の default_transaction_read_only が off:full の柵の項(setting = on かつ source = configuration file)は
%%      この session の値が on の時だけ真で、off なら偽と決まる。on の時(柵か、テナントの ALTER DATABASE/ROLE の既定か)は full で
%%      source を読み分ける(ゲート 2 r1 の P1-2 の区別はそのまま)
%%   2. startup の in_hot_standby が on でない(on なら受けの間。full で問う。核は常に off を返し、受けの再生の間は startup で断る)
%%   3. 台の patch(dleam.protect_synchronous_commit が postmaster の context で on)を覚えている(dleam_role、台で 1 つ。前段が起きて
%%      最初の full の問いで覚える。期限の確かめは role の背景の確かめ ── 軽い形は覚えた時刻を置き直さない)
%%   pg_is_in_recovery() と listen_addresses = '' と synchronous_standby_names は軽い形でも問う(関数と current_setting で、view を引かない)。
%%   startup の値と問いの間に柵が立つ窓は、full の問いが答えるまでの窓と同じ桁(数 ms)。柵の後の書きは素の PG では 25006 で断られ、
%%   取引の尾が 25006 を見て書けるかを問い直す(send_check)。核の柵(host の fence)は WAL の挿しで断る(nodewal の admit、
%%   session を落とす)ので pg_settings にも出ない ── 核の台では full の柵の項はもとから何も見ていない
session_check_query(Params, KnownPatch) ->
    Light = maps:get(<<"default_transaction_read_only">>, Params, undefined) =:= <<"off">>
        andalso maps:get(<<"in_hot_standby">>, Params, undefined) =:= <<"off">>
        andalso is_boolean(KnownPatch),
    case Light of
        true ->
            {light, [<<"select (pg_catalog.pg_is_in_recovery() "
                       "or pg_catalog.texteq(pg_catalog.btrim(pg_catalog.current_setting('listen_addresses')), ''))::text, "
                       "pg_catalog.current_setting('synchronous_standby_names'), null::text, ">>,
                     dleam_ddl:mode_columns()]};
        false ->
            {full, [dleam_exec:writable_query(),
                    <<", (select setting from pg_catalog.pg_settings "
                      "where pg_catalog.texteq(name, 'dleam.protect_synchronous_commit') "
                      "and pg_catalog.texteq(context, 'postmaster')), ">>,
                    dleam_ddl:mode_columns()]}
    end.

%% patch(dleam-synccommit)の GUC が postmaster の context で在り、on。素の PG と patch の無い build では、テナントが
%% `ALTER ROLE … SET dleam.protect_synchronous_commit = on` で placeholder を置いても pg_settings に行が出ない
%% (current_setting は on に見えるので使わない。鷹野 2026-10-22、素の PG 18.6 で確かめた)。dleam_patchset は
%% `dleam<REV>-<12 桁>` のまま(名を並べない)
patch_ok(<<"on">>) -> true;
patch_ok(_) -> false.

bin_or_undefined(V) when is_binary(V) -> V;
bin_or_undefined(_) -> undefined.

%% 確かめを外す道は試験の build だけ:front/testbuild/ の module を試験の shipment にだけ入れる
%% (本番の build・設定には無く、設定の値で外す道は作らない)
unpatched_allowed() ->
    case code:ensure_loaded(dleam_ws_unpatched) of
        {module, M} -> M:allowed();
        _ -> false
    end.

%% 試験の build だけ:認証を遅らせる(便 C4 の試し 6。front/testbuild/dleam_ws_unpatched の auth_delay/0 が env を読む)。
%% 本番の build には module が無い。毎回 code path を探さないよう、有るかを 1 度だけ見て persistent_term に置く
test_auth_delay() ->
    case persistent_term:get(dleam_ws_test_hooks, undefined) of
        undefined ->
            Has = code:ensure_loaded(dleam_ws_unpatched) =:= {module, dleam_ws_unpatched}
                andalso erlang:function_exported(dleam_ws_unpatched, auth_delay, 0),
            persistent_term:put(dleam_ws_test_hooks, Has),
            test_auth_delay();
        true -> dleam_ws_unpatched:auth_delay();
        false -> ok
    end.

%% 空きを待った後に backend を開き直した(上限は待ちの終わりに取ってある)
admitted(Params, #{session_wait := granted} = St) ->
    open_session(Params, St);
admitted(Params, #{conf := Conf, database := Db} = St0) ->
    St1 = cancel_timer(auth, St0),
    release_preauth(St1),
    St2 = St1#{preauth := false},
    %% session の上限は認証が通った後に数える(テナントごと・台ごと)。テナントは database で数える ── Postgres の
    %% CONNECTION LIMIT は database ごとで、role を替えても同じ枠を使う(柏木 P1-7)。
    %% 上限に当たれば、取引の枠の待ちと同じ時間だけ来た順に空きを待つ。待つ間は backend を閉じ(Postgres の
    %% CONNECTION LIMIT の内に収める)、数えない。空けば同じ password で開き直す。過ぎれば 53300。
    %% 待ちの列の長さもテナントごと・台ごとに上限があり、列が埋まっていれば待たずに 53300
    %% replication の session(出口の role)と DDL の role の TCP の session は 3 本目の枠(dleam_third。便 C2)だけで数え、
    %% 空かなければ同じ時間だけ来た順に待つ。出口は limits.repl_sessions_per_tenant(既定 2 = apply 1 と初期の写し 1)本まで。
    %% テナントのアプリの枠と台の枠には数えない ── walsender は Postgres の max_connections でなく
    %% max_wal_senders を使い、台の枠(max_connections からの逆算)の外(便 dleam-x1c-front-exit)
    Keys = case dleam_hold:third_kind(St0) of
               none -> session;
               _ -> third
           end,
    Keys1 = case Keys of
               third -> third;
               _ ->
                   %% 台の上限(node_sessions)は BEAM のメモリの線から引いた値(設計 6.2 節。台全体の 11 を外した)。
                   %% session は核の接続を持たないので、台の上限は核の席でなく前段のメモリで決まる
                   [{{tenant, Db}, maps:get(tenant_sessions, Conf), maps:get(tenant_waiters, Conf)},
                    {node, maps:get(node_sessions, Conf), maps:get(node_waiters, Conf)}]
           end,
    Info = #{id => maps:get(id, St2), at_us => maps:get(at_us, St2), forwarded_from => maps:get(forwarded_from, St2)},
    case not map_get(repl, St2) andalso over_mem_line(Conf) of
        true ->
            finish(fatal(close_backend_later(St2), <<"53300">>, <<"dleam: the front is at its memory line">>));
        false ->
            admitted_keys(Params, Keys1, Info, St2)
    end.

%% 前段の BEAM のメモリが線(limits.front_mem_line_mb)を越えていれば、新しい session を入れない
over_mem_line(#{front_mem_line_bytes := Line}) when is_integer(Line), Line > 0 ->
    erlang:memory(total) > Line;
over_mem_line(_) ->
    false.

%% 3 本目の枠(便 C2):空かなければ session の待ちと同じ形で backend を閉じて待つ。過ぎれば 53300
admitted_keys(Params, third, _Info, #{conf := Conf, database := Db} = St2) ->
    %% 便 D2b(設計 39 の (5)):DDL の role の TCP の session はテナントの DDL の接続の数 {ddl, Db}(/sql・/v2・TCP の DDL の接続と同じ 1 本、
    %% 出口と別)で数える。出口は 3 本目の枠 Db(出口だけ 2 本)
    Kind = dleam_hold:third_kind(St2),
    Key = case Kind of
              ddl -> dleam_third:ddl_conn_key(Db);
              _ -> Db
          end,
    case dleam_third:acquire(Key, Kind, maps:get(session_wait_ms, Conf)) of
        ok ->
            open_session(Params, St2);
        {wait, Ref} ->
            St3 = close_backend(St2),
            client_step(St3#{phase := session_wait, session_wait => Ref, wait_t0 => now_us(), third => true});
        full ->
            finish(fatal(St2, <<"53300">>, dleam_third:refusal()))
    end;
admitted_keys(Params, Keys, Info, #{conf := Conf} = St2) ->
    case dleam_ws_reg:acquire_session(Keys, maps:get(session_wait_ms, Conf), Info) of
        ok ->
            open_session(Params, St2);
        {wait, Ref} ->
            St3 = close_backend(St2),
            %% 待つ間に届いた client の byte(pipelineConnect で重ねた最初の問いなど)は cbuf に溜める。
            %% 溜める上限は 1 message の上限と同じ(client_step の session_wait)
            client_step(St3#{phase := session_wait, session_wait => Ref, wait_t0 => now_us()});
        full when map_get(repl, St2) ->
            finish(fatal(St2, <<"53300">>, <<"dleam: too many replication connections already for this tenant "
                                               "(limits.repl_sessions_per_tenant)">>));
        full ->
            finish(fatal(St2, <<"53300">>, <<"sorry, too many clients already for this tenant or node">>))
    end.

%% 待ちの終わり(dleam_ws_reg の grant か待ちの上限)
session_waited(ok, #{password := Password} = St) ->
    authenticate(Password(), St#{session_wait := granted, queue_us => queue_us(St)});
session_waited(full, #{third := true} = St) ->
    finish(fatal(St#{queue_us => queue_us(St)}, <<"53300">>, dleam_third:refusal()));
session_waited(full, St) ->
    finish(fatal(St#{queue_us => queue_us(St)},
                 <<"53300">>, <<"sorry, too many clients already for this tenant or node">>)).

%% 待った時間:待ちの終わりで決めた値。待ちの途中で閉じた session(client が閉じた・溜めた byte の上限)は今まで
queue_us(#{queue_us := Q}) -> Q;
queue_us(#{wait_t0 := T0}) -> now_us() - T0;
queue_us(_) -> undefined.

%% 待つ前に backend を閉じる。認証の分の backend の CPU は session の記録に足す(record_session)
close_backend(#{be := Sock, be_pid := BePid} = St) ->
    Cpu = backend_cpu(St, Sock, BePid),
    %% 核が閉じるのを見てから(上限 limits.drain_ms)、認証の backend の予算の 1 本を返す(待った後に開き直す時に取り直す。便 C9)
    dleam_rawconn:drain(Sock),
    dleam_pool:auth_give(),
    St#{be := undefined, be_pid := 0, cpu_closed => maps:get(cpu_closed, St, 0) + Cpu}.

%% session を閉じる前に backend を手放す:CPU を読み、socket は finish が client を閉じた後に待って閉じ、N の 1 本を返す(便 C9)
close_backend_later(#{be := Sock, be_pid := BePid} = St) ->
    Cpu = backend_cpu(St, Sock, BePid),
    St#{be := undefined, be_pid := 0, drain_after => Sock, cpu_closed => maps:get(cpu_closed, St, 0) + Cpu}.

%% 閉じる前の backend の CPU(ns。読めなければ 0)。素の台は /proc/<pid>/schedstat、核の台は backend 自身に問う
%% (OS の pid を持たない。/proc を読まない、便 C10f)
backend_cpu(#{engine := core}, Sock, _BePid) ->
    case sync_query(Sock, <<"select pg_catalog.current_setting('dleam.backend_cpu_ns', true)::bigint">>) of
        {ok, [[V]]} when is_binary(V) -> try binary_to_integer(V) catch error:badarg -> 0 end;
        _ -> 0
    end;
backend_cpu(_, _Sock, BePid) ->
    case dleam_cpu:read(BePid) of {ok, Ns, _} -> Ns; error -> 0 end.

open_session(Params, #{conf := Conf, database := Db, role := Role, repl := Repl} = St) ->
    St2 = maps:remove(password, St),
    %% 便 Q16:池へ入れる session(取引の間だけ借りる道)は、設定の SET と池へ入れる前の問いを 1 度に送る(settings_pipelined/3)
    Adopt = not Repl andalso not is_map_key(ddl_tcp, St2),
    case client_settings(St2, Adopt) of
        {ok, Extra, Sets, Pre} ->
            {MyPid, MyKey} = dleam_ws_reg:register_session(maps:get(id, St2), maps:get(at_us, St2), Db, Role),
            %% 核の往復の印(便 P5r)は前段のための物で、client へは渡さない(sync_status も Extra に入れない)
            Ps = maps:remove(?RT_NAME, maps:merge(Params, Extra)),
            Status = [param_status(K, V) || {K, V} <- maps:to_list(Ps)],
            %% 核の台:起点の統計の問い(stats_baseline)が読んだ backend の CPU(読めなければ 0)
            Cpu = case St2 of
                      #{engine := core, stats_prev := {_, _, _, C}} when is_integer(C) -> C;
                      #{engine := core} -> 0;
                      _ -> case dleam_cpu:read(maps:get(be_pid, St2)) of {ok, Ns, _} -> Ns; error -> 0 end
                  end,
            St3 = out(St2#{authed := true, phase := ready, my_pid => MyPid, my_key => MyKey,
                           cpu_prev := Cpu, cpu_last := Cpu},
                      [auth_request(0), Status, <<$K, 12:32, MyPid:32, MyKey:32>>, <<$Z, 5:32, $I>>]),
            case Repl of
                true ->
                    %% replication:以後は byte を継ぐだけ。沈黙の時計も掛けない(walreceiver の keepalive の間は
                    %% wal_sender_timeout が見る)。backend は active once(client へ送り終えてから次を読む)
                    %% 流していない間(backend が ReadyForQuery を返し、client が次の message を送り切らない間)だけ
                    %% 沈黙の時計 repl_idle(limits.repl_idle_ms)を掛ける。START_REPLICATION の前・命令の間で止まった
                    %% client(台は生きていて keepalive に kernel が返事をする形)も枠を返す(便 dleam-x1c-front-exit r2)
                    ok = inet:setopts(maps:get(be, St3), [{active, once}]),
                    St4 = set_timer(repl_idle, maps:get(repl_idle_ms, Conf),
                                    St3#{phase := pass, bscan => {0, <<>>, $Z}, cscan => {0, <<>>, 0}}),
                    client_step(St4);
                false when is_map_key(ddl_tcp, St3) ->
                    %% DDL の role の TCP の session(便 C2):認証の backend を session の間持つ(dleam_hold)
                    client_step(set_timer(session_idle, maps:get(session_idle_ms, Conf),
                                          dleam_hold:keep(St3#{settings => Sets})));
                false ->
                    %% 取引の間だけ借りる(契約 2026-12-01_09 の便 C1):認証で開いた backend は session が持たず、
                    %% テナントの池へ遊ぶ接続として入れる(DISCARD ALL は流さない。startup の項目を SET した時だけ戻す ──
                    %% adopt_backend、便 C9)。startup の項目の SET は session が覚え、借りるたびに往復の頭で入れ直す(設計 2 節)
                    St4 = set_timer(session_idle, maps:get(session_idle_ms, Conf),
                                    adopt_backend(St3#{settings => Sets}, Pre)),
                    client_step(St4)
            end;
        {error, Fields} ->
            finish(out(St2#{close_reason := maps:get($C, Fields, <<"22023">>)},
                       error_response(<<"FATAL">>, maps:get($C, Fields, <<"22023">>),
                                      maps:get($M, Fields, <<"invalid startup parameter">>))))
    end.

%% client の startup の項目を SET で入れる(応答は client に見せない)。statement_timeout と
%% idle_in_transaction_session_timeout は前段の値より長くしない。options の endpoint= は読み捨てる。
%% replication の session は丸めない(初期の写しの COPY は長く走る。前段の時間の上限は掛けない)
client_settings(#{params := P, conf := Conf, be := Sock, repl := Repl} = St, Adopt) ->
    Cap = fun(Name, _Max) when Repl ->
                  [{Name, V} || {ok, V} <- [maps:find(Name, P)]];
             (Name, Max) ->
              case maps:find(Name, P) of
                  {ok, V} -> [{Name, cap_ms(V, Max)}];
                  error -> []
              end
          end,
    Caps = case Repl of
               true -> #{};
               false -> #{<<"statement_timeout">> => maps:get(statement_timeout_ms, Conf),
                          <<"idle_in_transaction_session_timeout">> => maps:get(idle_in_tx_ms, Conf) + 1000}
           end,
    Opts = cap_options(maps:get(<<"options">>, P, <<>>), Caps),
    Sets = Cap(<<"statement_timeout">>, maps:get(statement_timeout_ms, Conf))
        ++ Cap(<<"idle_in_transaction_session_timeout">>, maps:get(idle_in_tx_ms, Conf) + 1000)
        ++ [{K, V} || K <- [<<"lock_timeout">>, <<"application_name">>], {ok, V} <- [maps:find(K, P)]]
        ++ Opts,
    case Sets of
        [] -> {ok, #{}, [], none};
        _ ->
            Sql = iolist_to_binary([[<<"select pg_catalog.set_config(">>, lit(K), <<", ">>, lit(V), <<", false);">>]
                                    || {K, V} <- Sets]),
            case Adopt andalso maps:get(engine, St, pg) =:= core of
                true ->
                    settings_pipelined(Sock, Sql, Sets);
                false ->
                    case sync_simple(Sock, Sql) of
                        {ok, Ps} -> {ok, Ps, Sets, none};
                        Error -> Error
                    end
            end
    end.

%% 便 Q16:核の台で池へ入れる session の、設定の SET(1 つ目)と池へ入れる前の問い(2 つ目)を 2 つの simple Query で 1 度に送る
%% (往復 2 → 1)。2 つは別々の暗黙の取引で、送る順・流れる順・2 つの問いの中身は Q11r の 2 往復と同じ(1 つの Query に並べると、
%% ParameterStatus が Z の前に 1 度だけ・戻しの後の値で来るので client へ渡す値が消える。そのため並べない)。
%% - client へ渡す ParameterStatus は 1 つ目の物だけ(2 つ目の戻しの分は捨てる。Q11r で戻しの ParameterStatus を捨てていたのと同じ)
%% - 1 つ目が誤り:今どおり client へ FATAL(2 つ目の戻しは閉じる backend に流れるだけ)
%% - CPU:1 つ目の Z の印(戻しの CPU は付けない ── Q11r の「CPU の文が先」と同じ向き)。印が無い核は 2 つ目を CPU の文と戻しにする(Q11r の形)
%% 戻り:{ok, Ps, Sets, {Cpu, Reset}}(Pre は adopt_backend/2 が使う)| {error, Fields}
-define(RESET_SQL, <<"SET SESSION AUTHORIZATION DEFAULT; RESET ROLE; RESET ALL">>).
settings_pipelined(Sock, Sql, Sets) ->
    Mark = auth_mark_cpu(),
    Tail = case Mark of
               {ok, _} -> ?RESET_SQL;
               none -> adopt_query(core, true)
           end,
    ok = gen_tcp:send(Sock, [query_msg(Sql), query_msg(Tail)]),
    {First, Rest} = sync_status_rest(Sock, <<>>, #{}, ok),
    %% 1 つ目の Z の印(sync_status_rest が rt_sync_seen で置き直した物)
    Cpu1 = auth_mark_cpu(),
    Second = sync_rows_rest(Sock, Rest, [], ok),
    case First of
        {ok, Ps} ->
            Pre = case {Cpu1, Second} of
                      {_, {error, _} = E} -> {0, E};
                      {{ok, C}, {ok, _}} when Mark =/= none -> {C, {ok, #{}}};
                      {_, {ok, [[V] | _]}} when is_binary(V), Mark =:= none ->
                          {try binary_to_integer(V) catch error:badarg -> 0 end, {ok, #{}}};
                      {_, {ok, _}} -> {0, {ok, #{}}}
                  end,
            {ok, Ps, Sets, Pre};
        Error ->
            Error
    end.

query_msg(Sql) ->
    B = iolist_to_binary([Sql, 0]),
    [$Q, <<(byte_size(B) + 4):32>>, B].

%% 認証の backend の今の印の CPU(便 P5r の印。startup の Z か、その後の同期の問いの Z で置き直した物)。印が続いていなければ none
auth_mark_cpu() ->
    case get(dleam_rt_auth) of
        #{cpu := C} when is_integer(C) -> {ok, C};
        _ -> none
    end.

%% 便 Q6:backend の startup の idle_in_transaction_session_timeout(前段が client の沈黙を数える `idle_in_tx_ms` の後ろの守り)。
%% 核の数えは backend が ReadyForQuery を書いてから次の message を読むまでの壁時計で、前段の中継と核の席の待ちも入る。
%% 12-10 13:48:23Z の tyotn9hbytj(隣 150 本の張りの最中)は席の待ちが 7.9 秒まで伸び(journal の seat0_us=7922807)、+1 秒の守り(6 秒)が
%% client の次の文が届いているのに取引の途中で 25P03 を出し、pgbench 4 本が 08007 で落ちた。client の沈黙の上限は前段の timer
%% (idle_in_tx)がそのまま掛けるので、守りは席の待ちに当たらない幅(+60 秒)に。壊しは下の 60000 を前の 1000 へ替えた src
%% (dleam_ws_test の backend_idle_margin_outlasts_seat_waits_test が落ちる)
-define(BACKEND_IDLE_IN_TX_MARGIN_MS, 60000).
backend_idle_in_tx_ms(Conf) ->
    maps:get(idle_in_tx_ms, Conf) + ?BACKEND_IDLE_IN_TX_MARGIN_MS.

%% 池へ入れる前の問い(便 Q11r):核の台は backend の CPU(backend_cpu/3 と同じ問い)、client の startup の項目を SET した時は戻し。
%% 両方なら 1 つの simple Query に並べる(暗黙の取引 1 つ。戻しの文は取引の中でも流せる)。CPU の文が先なので、戻しの文の CPU は
%% この session に付かない(少なく取る向き)。none は問いが要らない(素の台で SET していない)
adopt_query(core, true) ->
    <<"select pg_catalog.current_setting('dleam.backend_cpu_ns', true)::bigint; ", ?RESET_SQL/binary>>;
adopt_query(core, false) ->
    <<"select pg_catalog.current_setting('dleam.backend_cpu_ns', true)::bigint">>;
adopt_query(_, true) ->
    ?RESET_SQL;
adopt_query(_, false) ->
    none.

%% options の `-c name=value` も、startup の項目と同じ値に丸める(柏木 P2-2)
cap_options(Options, Caps) ->
    [case maps:find(K, Caps) of
         {ok, Max} -> {K, cap_ms(V, Max)};
         error -> {K, V}
     end || {K, V} <- options(Options)].

cap_ms(V, Max) ->
    case catch binary_to_integer(string:trim(V)) of
        N when is_integer(N), N > 0, N =< Max -> integer_to_binary(N);
        N when is_integer(N), N > 0 -> integer_to_binary(Max);
        %% 0(無制限)や単位付きの値は前段の値に丸める
        _ -> integer_to_binary(Max)
    end.

%% options の `-c name=value` と `--name=value`。endpoint=(Neon の SNI の代わり)は捨てる
options(<<>>) -> [];
options(Opts) ->
    Words = [W || W <- binary:split(Opts, [<<" ">>, <<"\t">>], [global, trim_all])],
    opt_words(Words, []).

opt_words([], Acc) -> lists:reverse(Acc);
opt_words([<<"-c">>, KV | Rest], Acc) -> opt_words(Rest, kv(KV, Acc));
opt_words([<<"-c", KV/binary>> | Rest], Acc) -> opt_words(Rest, kv(KV, Acc));
opt_words([<<"--", KV/binary>> | Rest], Acc) -> opt_words(Rest, kv(KV, Acc));
opt_words([<<"endpoint=", _/binary>> | Rest], Acc) -> opt_words(Rest, Acc);
opt_words([_ | Rest], Acc) -> opt_words(Rest, Acc).

kv(KV, Acc) ->
    case binary:split(KV, <<"=">>) of
        [<<"endpoint">>, _] -> Acc;
        [K, V] -> [{binary:replace(K, <<"-">>, <<"_">>, [global]), V} | Acc];
        _ -> Acc
    end.

lit(V) -> [$', binary:replace(V, <<"'">>, <<"''">>, [global]), $'].

%% Cred = {password, P}(認証の時)| {key, Mat}(取引の間だけ借りる新しい接続。session が覚えた鍵、設計 9 節の 1)。
%% {ok, Sock, BePid, BeKey, Params, Mat}:Mat は SCRAM の ClientKey・ServerKey(role・塩・回数ごと。便 Q16)か md5 の内側の hash。
%% password そのものは返さない(前段は session の間この鍵だけを持つ。鷹野の決め 12-01 の 1)
%% 呼ぶのは聞き役の開き(dleam_listen:open/1)。開けなかった socket(認証の締め切り・拒み)は閉じの待ちだけをするプロセスへ渡し、
%% 呼び手は待たずに返す(client への答えを drain の分遅らせない。聞き役の開きは開き終えて adopt するまで N に数えない。便 C9r2)
open_backend(Db, Role, Cred, Conf, Repl) ->
    case open_backend_keep(Db, Role, Cred, Conf, Repl) of
        {error, Reason, Sock} ->
            dleam_rawconn:drain_async(Sock),
            {error, Reason};
        R -> R
    end.

%% open_backend/5 と同じ。開けなかった時(TCP は繋がった)は socket も返す:{error, Reason, Sock}(呼び手が待って閉じる)
%%
%% 核が「今は受けられない」と FATAL で断った時(53300 = 核の席が埋まっている・片付けの間、57P03 = 核が起き上がる最中・止まる最中。
%% 便 K2b、契約 2026-12-03_02 の核の持ち越し #7)は、client に返さず待って開け直す。T4 の足しで client に 53300 149・57P03 13 が出た
%% 根は、前段が自分の数を返した直後の入れ違いと核の起こし直しの間の開けを、そのまま client の断りにしていたこと。
%% 待つ間も呼び手が持つ台の予算 N の 1 本のまま(数えは足さない)なので、開けの同時の数は N を越えない。待つのは
%% `open_retry_ms`(Conf になければ 8,000)まで、間は 50 ms から倍にして 1 秒まで。replication の session(walsender)は
%% 席の話が違う(max_wal_senders)ので待たない。過ぎたら最後の断りをそのまま返す
-define(OPEN_RETRY_MS, 8000).
%% 28P01 を 1 回だけ繋ぎ直す前の間(ms)。戻し・写しが済む間を取る(S2 の渡す物「1 秒置いて」)
-define(AUTH_RETRY_MS, 1000).
%% 開けの答えの待ち(便 Q4、契約 2026-12-10_02、役員 12-10「箱を待つ間に接続を断らず待たせる」):開け 1 回の認証の答え(auth_loop)と、
%% 開けた backend への同期の問い(書き込み可否の確かめ sync_rows・startup の項目の SET sync_status・統計の問い・backend_cpu・確かめ直し・池へ入れる前の RESET)の答えを待つ長さ。
%% 前は auth_ms(5 秒)と 5,000 の固定で、核が CPU で混んで答えが遅れると(M の台で 599 DB が各 1 本の全速、12-10 21:31 の tyotn9hbytj)、
%% 核は断っていないのに前段が待ちを切って client へ断りを返していた(`could not connect to the database` 398・`writable check failed` 205・
%% `connection lost while applying startup parameters` 50。同じ 2 分の核の log に 53300 も帳簿の断りも 0)。核が答えるまで待つ:遅さは connect_us に出る。
%% 上限は核が止まった時の守りで、答えを待つ間も台の予算 N の 1 本は呼び手が持つ(数えは足さない)。Conf の `open_wait_ms` で置き換えるのは認証の答えの待ち(open_wait_ms/1)だけで、
%% 同期の問いの答えは 1 message ごとにこの固定値(sync_rows・sync_status は Conf を持たない)
-define(OPEN_WAIT_MS, 60000).
open_wait_ms(Conf) -> maps:get(open_wait_ms, Conf, max(?OPEN_WAIT_MS, maps:get(auth_ms, Conf, 0))).
open_backend_keep(Db, Role, Cred, Conf, Repl) ->
    open_backend_keep(Db, Role, Cred, Conf, Repl, false).

%% Reopen = true は取引の前に池の接続を開く道(lease_conn_lane の新しい接続)だけが渡す(便 P2)。核が答えずに閉じた(closed)開けを、
%% 同じ窓(Deadline)の内で 1 度だけ開け直す。池の接続は寿命(pool.max_age_ms)ごとに開き直すので、核の CPU が詰まって核が受けきれない時に
%% 客の session が `could not connect to the database`(57P03)で落ちていた。開けは客の取引の前(client へ何も返していない)なので、
%% 打ち直しても何も二重にならない。2 度目の closed は今どおり返す。取引の途中・開けた後の失敗はこの関数の外なので打ち直さない
open_backend_keep(Db, Role, Password, Conf, Repl, Reopen) when is_binary(Password) ->
    open_backend_keep(Db, Role, {password, Password}, Conf, Repl, Reopen);
open_backend_keep(Db, Role, Cred, Conf, true, _Reopen) ->
    open_backend_once(Db, Role, Cred, Conf, true);
open_backend_keep(Db, Role, Cred, Conf, Repl, Reopen) ->
    Deadline = open_clock(Conf) + maps:get(open_retry_ms, Conf, ?OPEN_RETRY_MS) * 1000,
    Closed = case Reopen of true -> unused; _ -> off end,
    open_backend_retry(Db, Role, Cred, Conf, Repl, Deadline, 0, false, Closed).

%% 開け直しは 1 つの道・1 つの窓(Deadline)で数える(便 S2d)。53300・57P03・econnrefused の待ちと、28P01 の 1 回だけの繋ぎ直しは
%% 同じ loop の中の別の理由で、窓は共有する(28P01 の間が窓の外に出るなら繋ぎ直さずその断りを返す)。2 つが別々に回って窓が
%% 足し算になることも、1 つの開けの中で 28P01 の繋ぎ直しが 2 回起きることも無い(Auth = その 1 回を使ったか)。
%%
%% 28P01 の繋ぎ直し(核の持ち越し S2、役員 12-03「推しのとおりで」):在る DB・在る role の「戻し中・戻せなかった・写しが無い・接続の前の表・
%% 像の写し」を核は**無い DB と同じ偽の SCRAM の交わし**に落とし、28P01 で返す(在る DB と無い DB を断りの種類で見分けさせない)。
%% 偽の交わしの R11 の塩は role の本物の塩でなく `mock_salt(db, user)`(dleam-core host/src/authmock.rs の step)なので、断られた開けの
%% R11 から作った鍵は通った時の鍵と必ず違う。そこで「前に通った鍵か」は**客の手元の鍵**(cred_key/1:{password, P} なら P、
%% {key, Mat} なら session が覚えた本物の塩の鍵)で引く(便 S2dr2、柏木 S2d ゲート 2 の P0-1)。
%% 引くのは、核へ鍵を使った答えを送った後の 28P01(SCRAM の client-final・md5 の答えの後。Sent =/= none)と、覚えた鍵の塩・回数が
%% R11 と合わず答えを送れなかった時(Sent = stale)。前に通った鍵なら 1 回だけ間(Conf の `auth_retry_ms`、なければ 1 秒)を置いて
%% 繋ぎ直し、2 回目の断りはそのまま返す(閉じたまま = XX001 の理由は通らないので 1 回で終える)。
%% 前に通っていない鍵(初めての客・password の誤り・回された後の新しい password)は繋ぎ直さず返す ── 核を叩き直す総当たりの
%% 手助けにしない。R10 の前の 28P01(鍵を使っていない)も繋ぎ直さない。
%% stale:前段は偽の塩と password の回しを見分けられない。回した時は forget_role が記録を捨てるので繋ぎ直さず「password が回された」を
%% 返す(今どおり)。記録が生きていれば偽の交わしと見て繋ぎ直しに載せ、返す時も「回された」と言わず核の 28P01 の言い方にする
%% (知らせが届かなかった回しだけ 1 回多く叩く。1 回で止まる)
open_backend_retry(Db, Role, Cred, Conf, Repl, Deadline, N, Auth, Closed) ->
    case open_backend_try(Db, Role, Cred, Conf, Repl) of
        {error, {pg, #{$C := Code}}, Sock, _Sent} = Refused when Code =:= <<"53300">>; Code =:= <<"57P03">> ->
            retry_open(Refused, Code, Sock, min(1000, 50 bsl min(N, 5)), Db, Role, Cred, Conf, Repl, Deadline, N + 1, Auth, Closed);
        {error, {pg, #{$C := <<"28P01">>}}, Sock, Sent} = Refused0 when Sent =/= none ->
            case dleam_pool:passed_known(Db, Role, cred_key(Cred)) of
                true ->
                    Refused = as_core_refusal(Refused0, Role),
                    case Auth of
                        false ->
                            retry_open(Refused, <<"28P01 on a key that passed before">>, Sock, maps:get(auth_retry_ms, Conf, ?AUTH_RETRY_MS),
                                       Db, Role, Cred, Conf, Repl, Deadline, N, true, Closed);
                        true ->
                            open_refused(Refused)
                    end;
                false ->
                    open_refused(Refused0)
            end;
        %% 核の process が起き上がる最中(socket が無い)も同じ
        {error, econnrefused} = Refused ->
            retry_open(Refused, <<"econnrefused">>, none, min(1000, 50 bsl min(N, 5)), Db, Role, Cred, Conf, Repl, Deadline, N + 1, Auth, Closed);
        %% 核が答えずに閉じた(便 P2)。取引の前の池の接続の開け(Closed = unused)だけ、窓の内で 1 度だけ開け直す
        {error, closed, Sock, _Sent} = Refused when Closed =:= unused ->
            retry_open(Refused, <<"closed">>, Sock, 50, Db, Role, Cred, Conf, Repl, Deadline, N, Auth, used);
        R -> open_refused(R)
    end.

%% open_backend_try/5 の返し(pg の断りに付く Sent)を open_backend/5 の形に戻す
open_refused({error, Reason, Sock, _Sent}) -> {error, Reason, Sock};
open_refused(R) -> R.

%% 「前に通った鍵か」の記録と照合の鍵:客の手元の鍵(R11 に依らない。便 S2dr2)。password そのものは dleam_pool が台の塩で hash して持つ
cred_key({password, Password}) -> {password, Password};
cred_key({key, Mat}) -> Mat.

%% 前に通った鍵の stale(覚えた鍵の塩・回数が R11 と違う)は、偽の交わしの断り(核の戻し中など)と見て「password が回された」と言わない。
%% 核の偽の交わしの終わりと同じ言い方(dleam-core host/src/authmock.rs の auth_failed_bytes)にする
as_core_refusal({error, {pg, _}, Sock, stale}, Role) ->
    {error, {pg, #{$S => <<"FATAL">>, $V => <<"FATAL">>, $C => <<"28P01">>,
                   $M => iolist_to_binary([<<"password authentication failed for user \"">>, Role, <<"\"">>])}}, Sock, stale};
as_core_refusal(Refused, _Role) -> Refused.

retry_open(Refused, Why, Sock, Wait, Db, Role, Cred, Conf, Repl, Deadline, N, Auth, Closed) ->
    case open_clock(Conf) + Wait * 1000 < Deadline of
        true ->
            %% 断られた socket は核が閉じるまで待って閉じる(呼び手を待たせない)。待つ間も N の 1 本は呼び手が持つ
            Sock =/= none andalso dleam_rawconn:drain_async(Sock),
            logger:info("dleam: the core refused a new connection (~ts); retrying in ~b ms", [Why, Wait]),
            timer:sleep(Wait),
            open_backend_retry(Db, Role, Cred, Conf, Repl, Deadline, N, Auth, Closed);
        false ->
            open_refused(Refused)
    end.

%% 開け直しの窓の時計(µs)。試しは Conf の `open_retry_clock`(fun() -> µs)で差し替え、窓の終わりを試しの側から知らせる
%% (便 K2br2。窓の長さを台の速さから外す)。運用の Conf には無いので monotonic のまま
open_clock(#{open_retry_clock := Clock}) -> Clock();
open_clock(_) -> now_us().

open_backend_once(Db, Role, Cred, Conf, Repl) ->
    open_refused(open_backend_try(Db, Role, Cred, Conf, Repl)).

%% 開けた時は通った鍵を覚える(dleam_pool:passed_put/3):客の手元の鍵(cred_key/1)と、この開けの鍵 Mat(session が覚えて、借りる接続・
%% 聞き役を {key, Mat} で開く。それらの照合の鍵になる)。pg の断り・その他の断りの 4 つ目は Sent:核へ鍵を使った答えを送った後なら
%% その開けの鍵(none でない)、覚えた鍵が R11 と合わず答えを送れなかったなら stale、送る前なら none
open_backend_try(Db, Role, Cred, Conf, Repl) ->
    #{host := Host} = Target = persistent_term:get(dleam_pg_target),
    Port = maps:get(port, Target, 5432),
    Timeout = maps:get(auth_ms, Conf),
    case gen_tcp:connect(Host, Port, [binary, {active, false}, {packet, raw}, {nodelay, true}], Timeout) of
        {ok, Sock} ->
            %% replication の session は論理の walsender(replication = database)で開き、前段の時間の上限を敷かない
            Limits = case Repl of
                         true -> [kvz(<<"replication">>, <<"database">>)];
                         _ -> [kvz(<<"statement_timeout">>, integer_to_binary(maps:get(statement_timeout_ms, Conf))),
                                   kvz(<<"synchronous_commit">>, <<"on">>),
                                   kvz(<<"max_parallel_workers_per_gather">>,
                                       integer_to_binary(maps:get(max_parallel, Conf))),
                                   kvz(<<"idle_in_transaction_session_timeout">>,
                                       integer_to_binary(backend_idle_in_tx_ms(Conf)))]
                     end,
            Startup = [kvz(<<"user">>, Role), kvz(<<"database">>, Db), kvz(<<"application_name">>, <<"dleam-front">>),
                       Limits, dleam_hold:startup_extra(Repl), rt_opt_in(Repl), kvz(<<"client_encoding">>, <<"UTF8">>), 0],
            Body = iolist_to_binary([<<?PROTO_3:32>>, Startup]),
            ok = gen_tcp:send(Sock, [<<(byte_size(Body) + 4):32>>, Body]),
            case auth_loop(Sock, {Db, Role}, Cred, <<>>, #{}, undefined, open_wait_ms(Conf)) of
                {ok, BePid, BeKey, Params} ->
                    Mat = maps:get('$mat', Params, none),
                    _ = [ok = dleam_pool:passed_put(Db, Role, K) || K <- lists:usort([cred_key(Cred), Mat])],
                    {ok, Sock, BePid, BeKey, maps:remove('$mat', Params), Mat};
                {error, Reason, Sent} ->
                    {error, Reason, Sock, Sent};
                {error, Reason} ->
                    {error, Reason, Sock, none}
            end;
        {error, Reason} ->
            {error, Reason}
    end.

kvz(K, V) -> [K, 0, V, 0].

%% 核の往復の印の opt-in(便 P5r、設計 light-first v1 3.1):engine = core の DML の池の接続(取引の前の開け・P6 の裏の開き)と、
%% 池へ入る認証の backend(Mode = false)だけ。DDL の接続(lane_ddl)・hold(ddl)・出口(true)・聞き役(listen)には付けない
rt_opt_in(false) ->
    case dleam_engine:get() of
        core -> kvz(?RT_OPT, <<"1">>);
        _ -> []
    end;
rt_opt_in(_) ->
    [].

auth_loop(Sock, Who, Cred, Buf, Params, Key, Timeout) ->
    case recv_msg(Sock, Buf, Timeout) of
        {ok, $R, <<0:32>>, Rest} ->
            auth_loop(Sock, Who, Cred, Rest, Params, Key, Timeout);
        {ok, $R, <<3:32>>, Rest} ->
            case Cred of
                {password, Password} ->
                    send_msg(Sock, $p, [Password, 0]),
                    auth_loop(Sock, Who, Cred, Rest, Params, Key, Timeout);
                _ ->
                    %% 平文の password を求める台には、覚えた鍵では繋げない(前段は password を持たない)
                    {error, {pg, #{$C => <<"28000">>,
                                   $M => <<"dleam: cleartext password authentication cannot be used for pooled connections">>}}}
            end;
        {ok, $R, <<5:32, Salt:4/binary>>, Rest} ->
            Inner = case Cred of
                        {password, Password} -> binary:encode_hex(crypto:hash(md5, [Password, element(2, Who)]), lowercase);
                        {key, {md5, I}} -> I;
                        _ -> <<>>
                    end,
            Outer = binary:encode_hex(crypto:hash(md5, [Inner, Salt]), lowercase),
            send_msg(Sock, $p, [<<"md5">>, Outer, 0]),
            auth_loop(Sock, Who, Cred, Rest, Params#{'$mat' => {md5, Inner}}, Key, Timeout);
        {ok, $R, <<10:32, _Mechs/binary>>, Rest} ->
            Nonce = epgsql_scram:get_nonce(16),
            First = iolist_to_binary(epgsql_scram:get_client_first(<<>>, Nonce)),
            send_msg(Sock, $p, [<<"SCRAM-SHA-256">>, 0, <<(byte_size(First)):32>>, First]),
            auth_loop(Sock, Who, Cred, Rest, Params, {scram, Nonce}, Timeout);
        {ok, $R, <<11:32, ServerFirst/binary>>, Rest} ->
            {scram, Nonce} = Key,
            Parts = epgsql_scram:parse_server_first(ServerFirst, Nonce),
            Salt = proplists:get_value(salt, Parts),
            Iter = proplists:get_value(i, Parts),
            %% 便 Q16:鍵は ClientKey・ServerKey(scram_keys/4)。password の開けは、覚えた鍵が在り password の照合値が合えば PBKDF2 を回さない
            case scram_keys(Cred, Who, Salt, Iter) of
                {ok, Keys, Note} ->
                    {Final, ServerSig} = scram_final_keys(Parts, Nonce, Keys),
                    send_msg(Sock, $p, Final),
                    auth_loop(Sock, Who, Cred, Rest, Params#{'$mat' => {scram, Salt, Iter, Keys}, '$keys' => Note},
                              {scram_final, ServerSig}, Timeout);
                stale ->
                    %% 塩か回数が替わった:password が回された(ALTER ROLE … PASSWORD)。覚えた鍵では通らない(試し 14)。
                    %% 核の偽の交わし(戻し中など)の R11 も塩が違うので、前に通った鍵なら open_backend_retry が繋ぎ直しに載せる(便 S2dr2)
                    {error, {pg, #{$C => <<"28P01">>,
                                   $M => <<"password authentication failed: the role's password was changed; "
                                           "reconnect with the new password">>}}, stale}
            end;
        {ok, $R, <<12:32, ServerFinal/binary>>, Rest} ->
            {scram_final, ServerSig} = Key,
            case epgsql_scram:parse_server_final(ServerFinal) of
                {ok, ServerSig} -> auth_loop(Sock, Who, Cred, Rest, Params, undefined, Timeout);
                _ -> keys_refused(Who, Params), {error, scram_server_signature}
            end;
        {ok, $R, Other, _} ->
            {error, {unsupported_auth, Other}};
        {ok, $S, Body, Rest} ->
            [K, V | _] = binary:split(Body, <<0>>, [global]),
            auth_loop(Sock, Who, Cred, Rest, Params#{K => V}, Key, Timeout);
        {ok, $K, <<Pid:32, BKey:32>>, Rest} ->
            auth_loop(Sock, Who, Cred, Rest, Params, {key, Pid, BKey}, Timeout);
        {ok, $Z, _, <<>>} ->
            {key, Pid, BKey} = Key,
            keys_passed(Who, Params),
            {ok, Pid, BKey, maps:remove('$keys', Params)};
        {ok, $E, Body, _} ->
            %% 断りに、鍵を使った答えを核へ送ったか(送った後ならこの開けの鍵、前なら none)を付ける。28P01 の繋ぎ直しは送った後の
            %% 断りだけを、客の手元の鍵で「前に通った鍵か」引く(便 S2dr2。この鍵そのものは照合に使わない ── 偽の交わしの R11 は偽の塩)
            keys_refused(Who, Params),
            {error, {pg, error_fields(Body)}, maps:get('$mat', Params, none)};
        {ok, $N, _, Rest} ->
            auth_loop(Sock, Who, Cred, Rest, Params, Key, Timeout);
        {ok, Type, _, _} ->
            {error, {unexpected, Type}};
        {error, Reason} ->
            {error, Reason}
    end.

%% password からは SCRAM の SaltedPassword を PBKDF2 で回す。覚えた鍵(便 Q16 から ClientKey・ServerKey の組)は同じ塩・回数の時だけそのまま返す
%% PBKDF2 は crypto の NIF(crypto:pbkdf2_hmac/5)で回す(便 Q9、契約 2026-12-10_02)。epgsql_scram:hi/3 は同じ値を HMAC 1 回ずつの
%% Erlang の loop(4096 回)で作る。P の台で compile 済みの物を別の erl で(台が空いた時に)測ると hi は p50 8.9 ms、NIF は p50 1.4 ms
%% ── client の strace で password を送ってから AuthenticationOk が返るまでの 15.7 ms のうちの分。NIF は dirty CPU の scheduler で回り、
%% 前段の scheduler を塞がない。値は同じ(試し salted_matches_epgsql_hi_test)
salted({password, Password}, Salt, Iter) ->
    {ok, crypto:pbkdf2_hmac(sha256, epgsql_sasl_prep_profile:validate(Password), Salt, Iter, 32)};
salted({key, {scram, Salt, Iter, Salted}}, Salt, Iter) ->
    {ok, Salted};
salted(_, _, _) ->
    stale.

%% 便 Q16:SCRAM の鍵(ClientKey・ServerKey)。{ok, Keys, Note}:Note は開けの終わりで覚えに書く物(put)・断られたら捨てる物(hit)・none。
%% 覚えた鍵の開け({key, {scram, 塩, 回数, Keys}}、session が覚えた鍵で池の接続を開く)は覚えを引かない
scram_keys({password, Password} = Cred, {Db, Role}, Salt, Iter) ->
    case dleam_scram_cache:get(Db, Role, Salt, Iter, Password) of
        {ok, Keys} ->
            {ok, Keys, {hit, Keys}};
        miss ->
            {ok, Salted} = salted(Cred, Salt, Iter),
            Keys = scram_keys(Salted),
            {ok, Keys, {put, Salt, Iter, Password, Keys}}
    end;
scram_keys(Cred, _Who, Salt, Iter) ->
    case salted(Cred, Salt, Iter) of
        {ok, {CK, SK} = Keys} when is_binary(CK), is_binary(SK) -> {ok, Keys, none};
        _ -> stale
    end.

%% SaltedPassword から ClientKey・ServerKey(RFC 5802。PG の pg_authid の StoredKey は H(ClientKey))
scram_keys(Salted) ->
    {epgsql_scram:hmac(Salted, "Client Key"), epgsql_scram:hmac(Salted, "Server Key")}.

%% 開けが通った(Z):PBKDF2 を回した鍵を覚える。断られた:覚えた鍵で開けた時はその鍵を捨てる(password が回された・核の偽の交わし)
keys_passed({Db, Role}, #{'$keys' := {put, Salt, Iter, Password, Keys}}) ->
    dleam_scram_cache:put(Db, Role, Salt, Iter, Password, Keys);
keys_passed(_, _) ->
    ok.

keys_refused({Db, Role}, #{'$keys' := {hit, Keys}}) ->
    dleam_scram_cache:drop(Db, Role, Keys);
keys_refused(_, _) ->
    ok.

%% epgsql_scram:get_client_final/4 と同じ計算を SaltedPassword から(password を持たずに)
scram_final(SrvFirst, ClientNonce, Salted) ->
    scram_final_keys(SrvFirst, ClientNonce, scram_keys(Salted)).

%% 同じ計算を ClientKey・ServerKey から(便 Q16)
scram_final_keys(SrvFirst, ClientNonce, {ClientKey, ServerKey}) ->
    ChannelBinding = <<"c=biws">>,
    Nonce = [<<"r=">>, proplists:get_value(nonce, SrvFirst)],
    StoredKey = epgsql_scram:h(ClientKey),
    ClientFirstBare = [<<"n=">>, <<>>, <<",r=">>, ClientNonce],
    ServerFirst = proplists:get_value(raw, SrvFirst),
    WithoutProof = [ChannelBinding, ",", Nonce],
    AuthMessage = [ClientFirstBare, ",", ServerFirst, ",", WithoutProof],
    ClientSignature = epgsql_scram:hmac(StoredKey, AuthMessage),
    ClientProof = epgsql_scram:bin_xor(ClientKey, ClientSignature),
    {[WithoutProof, ",p=", base64:encode(ClientProof)], epgsql_scram:hmac(ServerKey, AuthMessage)}.

recv_msg(Sock, Buf, Timeout) ->
    case Buf of
        <<Type, Len:32, Rest/binary>> when byte_size(Rest) >= Len - 4 ->
            <<Body:(Len - 4)/binary, Rest2/binary>> = Rest,
            {ok, Type, Body, Rest2};
        _ ->
            case gen_tcp:recv(Sock, 0, Timeout) of
                {ok, More} -> recv_msg(Sock, <<Buf/binary, More/binary>>, Timeout);
                {error, Reason} -> {error, Reason}
            end
    end.

send_msg(Sock, Type, Body) ->
    B = iolist_to_binary(Body),
    ok = gen_tcp:send(Sock, [Type, <<(byte_size(B) + 4):32>>, B]).

%% 開いたばかりの backend(passive)に simple query を、この問いの間だけ statement_timeout を外して流す(便 Q4)。1 つの simple Query に
%% 2 つの文を並べ(暗黙の取引 1 つ)、1 つ目の set_config(…, true) で取引の間だけ 0 にする(取引の尾の state_query と同じ作り)。
%% 1 つ目の文の行(set_config の答え 1 行)を落として、2 つ目の文の行を返す
sync_query_untimed(Sock, Sql) ->
    case sync_query(Sock, [<<"select pg_catalog.set_config('statement_timeout', '0', true); ">>, Sql]) of
        {ok, [_ | Rows]} -> {ok, Rows};
        Other -> Other
    end.

%% 開いたばかりの backend(passive)に simple query を 1 つ流し、DataRow の行を返す
sync_query(Sock, Sql) ->
    send_msg(Sock, $Q, [Sql, 0]),
    sync_rows(Sock, <<>>, [], ok).

sync_rows(Sock, Buf, Rows, Err) ->
    case recv_msg(Sock, Buf, ?OPEN_WAIT_MS) of
        {ok, $S, <<"dleam.rt", 0, V/binary>>, Rest} -> rt_sync_seen(V), sync_rows(Sock, Rest, Rows, Err);
        {ok, $D, <<_:16, Cells/binary>>, Rest} -> sync_rows(Sock, Rest, [cells(Cells) | Rows], Err);
        {ok, $E, Body, Rest} -> sync_rows(Sock, Rest, Rows, {error, error_fields(Body)});
        {ok, $Z, _, _} when Err =:= ok -> {ok, lists:reverse(Rows)};
        {ok, $Z, _, _} -> Err;
        {ok, _, _, Rest} -> sync_rows(Sock, Rest, Rows, Err);
        {error, Reason} -> {error, Reason}
    end.

%% 応答を見せない SET。ParameterStatus(application_name など)は集めて client へ渡す
sync_simple(Sock, Sql) ->
    send_msg(Sock, $Q, [Sql, 0]),
    sync_status(Sock, <<>>, #{}, ok).

%% 便 Q16:pipeline で送った問いの 1 つ目の応答を読み、Z の後ろの byte(2 つ目の応答の頭)を返す
sync_status_rest(Sock, Buf, Ps, Err) ->
    case recv_msg(Sock, Buf, ?OPEN_WAIT_MS) of
        {ok, $S, <<"dleam.rt", 0, V/binary>>, Rest} ->
            rt_sync_seen(V),
            sync_status_rest(Sock, Rest, Ps, Err);
        {ok, $S, Body, Rest} ->
            [K, V | _] = binary:split(Body, <<0>>, [global]),
            sync_status_rest(Sock, Rest, Ps#{K => V}, Err);
        {ok, $E, Body, Rest} -> sync_status_rest(Sock, Rest, Ps, {error, error_fields(Body)});
        {ok, $Z, _, Rest} when Err =:= ok -> {{ok, Ps}, Rest};
        {ok, $Z, _, Rest} -> {Err, Rest};
        {ok, _, _, Rest} -> sync_status_rest(Sock, Rest, Ps, Err);
        {error, _} -> {{error, #{$C => <<"08006">>, $M => <<"connection lost while applying startup parameters">>}}, <<>>}
    end.

%% pipeline の 2 つ目:sync_rows と同じ読み(前の応答の後ろの byte から)
sync_rows_rest(Sock, Buf, Rows, Err) ->
    sync_rows(Sock, Buf, Rows, Err).

sync_status(Sock, Buf, Ps, Err) ->
    case recv_msg(Sock, Buf, ?OPEN_WAIT_MS) of
        {ok, $S, <<"dleam.rt", 0, V/binary>>, Rest} ->
            %% 核の往復の印(便 P5r):client へ渡す ParameterStatus に入れない
            rt_sync_seen(V),
            sync_status(Sock, Rest, Ps, Err);
        {ok, $S, Body, Rest} ->
            [K, V | _] = binary:split(Body, <<0>>, [global]),
            sync_status(Sock, Rest, Ps#{K => V}, Err);
        {ok, $E, Body, Rest} -> sync_status(Sock, Rest, Ps, {error, error_fields(Body)});
        {ok, $Z, _, _} when Err =:= ok -> {ok, Ps};
        {ok, $Z, _, _} -> Err;
        {ok, _, _, Rest} -> sync_status(Sock, Rest, Ps, Err);
        {error, _} -> {error, #{$C => <<"08006">>, $M => <<"connection lost while applying startup parameters">>}}
    end.

cells(<<>>) -> [];
cells(<<-1:32/signed, Rest/binary>>) -> [null | cells(Rest)];
cells(<<Len:32/signed, V:Len/binary, Rest/binary>>) -> [V | cells(Rest)].

param_status(K, V) ->
    B = <<K/binary, 0, V/binary, 0>>,
    <<$S, (byte_size(B) + 4):32, B/binary>>.

auth_request(N) -> <<$R, 8:32, N:32>>.

%% ---------------------------------------------------------------- client の message(ready)

%% client の message を型と長さで切って通す。往復の終わり(Q か Sync)を backend に渡したら、その往復の
%% ReadyForQuery を client に送るまで次の message を渡さない(往復の終わりの確かめを、client の次の問いより前に流すため)
client_messages(#{rt := #{sent_end := true}, cbuf := Buf, conf := #{max_request_bytes := Max}} = St) ->
    case byte_size(Buf) > Max of
        true -> finish(limit_fatal(St, <<"54000">>, <<"request_bytes">>, request_too_large(Max)));
        false -> loop(St)
    end;
client_messages(#{bmode := Mode} = St) when Mode =/= idle, Mode =/= rt ->
    loop(St);
client_messages(#{cbuf := Buf, conf := #{max_request_bytes := Max}} = St) ->
    case Buf of
        <<_Type, Len:32, _/binary>> when Len - 4 > Max ->
            %% 本文を読む前に断る
            finish(limit_fatal(St, <<"54000">>, <<"request_bytes">>, request_too_large(Max)));
        <<_Type, Len:32, _/binary>> when Len < 4 ->
            finish(fatal(St, <<"08P01">>, <<"invalid message length">>));
        <<Type, Len:32, Rest/binary>> when byte_size(Rest) >= Len - 4 ->
            <<Body:(Len - 4)/binary, Rest2/binary>> = Rest,
            Whole = binary:part(Buf, 0, Len + 1),
            client_message(Type, Body, Whole, St#{cbuf := Rest2});
        _ ->
            loop(St)
    end.

request_too_large(Max) ->
    iolist_to_binary(["dleam: message exceeded ", integer_to_binary(Max), " bytes"]).

client_message($X, _, _, St) ->
    %% Terminate
    finish(St#{close_reason := client_reason(St)});
client_message($F, _, _, St) ->
    finish(fatal(St, <<"0A000">>, <<"the fastpath function call protocol is not supported">>));
client_message(T, _, Whole, #{rt := #{copy_in := true} = Rt, be := Sock} = St) when T =:= $d; T =:= $c; T =:= $f ->
    %% DDL の role の TCP の session の COPY FROM STDIN(便 C2):CopyData・CopyDone・CopyFail を backend へ
    ok = gen_tcp:send(Sock, Whole),
    Done = T =/= $d,
    client_messages(St#{rt := Rt#{copy_in := not Done, sent_end := Done orelse maps:get(sent_end, Rt),
                                  req_bytes := maps:get(req_bytes, Rt) + byte_size(Whole)}});
client_message(T, _, _, #{lease := hold} = St) when T =:= $d; T =:= $c; T =:= $f ->
    %% 貸さない session(便 C2・CX、柏木 C2 ゲート 2 の P1-1):COPY FROM STDIN の途中で backend が誤りを返した後に client が
    %% 送り続けた CopyData・CopyDone・CopyFail は、素の PG と同じく捨てて session を続ける(libpq は誤りに気づくまで送る)
    client_messages(St);
client_message(T, _, _, St) when T =:= $d; T =:= $c; T =:= $f ->
    finish(fatal(St, <<"0A000">>, <<"COPY is not supported over the interactive interface">>));
client_message($E, Body, Whole, St) ->
    case binary:split(Body, <<0>>) of
        [_Portal, <<MaxRows:32/signed, _/binary>>] when MaxRows > 0 ->
            %% 行数を限った Execute(pg-cursor・streamQuery)は往復の区切りに乗らない。backend に送る前に閉じる
            finish(fatal(St, <<"0A000">>, <<"Execute with a row limit (portal suspension) is not supported over the "
                                            "interactive interface">>));
        _ ->
            forward_client($E, Whole, St)
    end;
client_message(T, _, Whole, St) when T =:= $Q; T =:= $P; T =:= $B; T =:= $D; T =:= $C; T =:= $H; T =:= $S ->
    forward_client(T, Whole, St);
client_message(_, _, _, St) ->
    finish(fatal(St, <<"08P01">>, <<"invalid frontend message type">>)).

forward_client(Type, Whole, #{rt := undefined, aborted := Ab} = St) when Ab =/= false ->
    %% 移しの照らしが揃わなかった取引(便 D2b):接続を借りず、前段が ROLLBACK・COMMIT まで 25P02 を返す
    aborted_message(Type, Whole, St);
forward_client(Type, Whole, #{rt := undefined, discard := false} = St) ->
    %% 往復の頭の語で借りる先を決める(便 D2b):確かな DDL が 1 つでもあれば DDL の接続、ほかは DML の池
    Want = case maps:get(lease, St) of
               hold -> dml;
               _ -> case round_trip_has_ddl(Type, Whole, St) of true -> ddl; false -> dml end
           end,
    case begin_round_trip(St#{want_lane := Want}) of
        {ok, #{lane := dml, tx := $T} = St1} when Want =:= ddl ->
            %% DML の接続で始めた取引に確かな DDL の往復が来た:DML の接続へは送らず、取引を頭から DDL の接続へ移す
            move_start(St1, {pending, Type, Whole});
        {ok, St1} -> forward_client(Type, Whole, St1);
        {refused, St1} -> forward_client(Type, Whole, St1);
        {fatal, St1} -> finish(St1)
    end;
forward_client(Type, _Whole, #{discard := {Code, Message}} = St) ->
    %% 枠を取れなかった往復:Sync か Query まで捨て、ERROR と ReadyForQuery を返す(取引は始まっていない)
    case Type of
        T when T =:= $Q; T =:= $S ->
            St1 = out(St#{discard := false}, [error_response(<<"ERROR">>, Code, Message), <<$Z, 5:32, $I>>]),
            client_messages(set_timer(session_idle, maps:get(session_idle_ms, maps:get(conf, St1)), St1));
        _ ->
            client_messages(St)
    end;
forward_client(Type, Whole0, #{be := Sock} = St0) ->
    %% 新しく借りた接続:client の最初の message の前に往復の頭(作り直しと統計の起点)を重ねる。
    %% 名前付きの文はこの接続で未だ Parse していなければ覚えた Parse を差し込む(設計 1.3・2 節)
    {Head, St00} = head_packets(St0),
    {Whole, #{rt := Rt} = St} = track_client(Type, Whole0, note_client(Whole0, St00)),
    ok = gen_tcp:send(Sock, [Head, Whole]),
    End = Type =:= $Q orelse Type =:= $S,
    %% 数えるのは client が送った byte(差し込んだ Parse は数えない。Whole は差し込んだ時 iolist)
    Rt1 = Rt#{sent_end := End, req_bytes := maps:get(req_bytes, Rt) + byte_size(Whole0),
              ran := maps:get(ran, Rt) orelse Type =:= $E orelse Type =:= $Q},
    client_messages(St#{rt := Rt1, bmode := rt}).

%% 往復の始まり。session が idle(取引の外)なら、ここで取引を始め、同時実行の枠を取る(HTTP の口と同じ枠)
begin_round_trip(#{tx := $I, database := Db} = St) ->
    %% Free の 1 日の DU の上限(limits 便、dleam_du_cap):張った session でも、上限に届いた後の取引は始めない(取引の外の往復は
    %% throttled と同じく捨てて ErrorResponse 53400。記録は authed = false で DU に数えない)
    case dleam_du_cap:over(Db) of
        true ->
            record_refused(St, <<"limit">>, 1, <<"53400">>),
            {refused, St#{discard := {<<"53400">>, dleam_du_cap:message()}}};
        false ->
            begin_round_trip_slot(St)
    end;
begin_round_trip(St) ->
    {ok, start_rt(St)}.

begin_round_trip_slot(#{database := Db} = St00) ->
    T0 = now_us(),
    %% 前の往復から持ち越した接続(pipeline)が、この取引の借りる先と違えば返して借り直す(便 D2b)
    St = case St00 of
             #{lease := L, lane := Lane, want_lane := Want} when L =/= undefined, L =/= hold, Lane =/= Want ->
                 release_lease(St00);
             _ -> St00
         end,
    case lease_conn(St) of
        {ok, St0} ->
            Lease = maps:get(lease, St0),
            Queue = max(1, now_us() - T0),
            Guarded = maps:get(guarded, St0),
            case not Guarded orelse dleam_guard:admit(Db) of
                Admit when Admit =:= true; Admit =:= {ok, nil} ->
                    Ctx = atomics:new(?S_COUNT, []),
                    put(dleam_phase, Ctx),
                    %% 見張りは取引の始まりから終わりまで 1 つ(往復ごとに起こし直すと、1 取引の WAL の上限が往復ごとに
                    %% 0 から数え直しになる。柏木 P1-3)。cancel は文が走っている間(phase = running)だけ
                    dleam_guard:watch(maps:get(be_pid, St0), {dleam_ws, self()}, Db, Guarded),
                    St1 = St0#{slot := {lease, Lease},
                               txm := (new_txm(St0, Queue, Ctx))#{lane => maps:get(lane, St0)},
                               transactions := maps:get(transactions, St0) + 1,
                               %% DML の接続で始める取引は往復を覚える(取引の途中の DDL で DDL の接続へ移すため。便 D2b)
                               rec := case maps:get(lane, St0) of
                                          dml -> #{rts => [], bytes => 0, over => false};
                                          _ -> undefined
                                      end},
                    St2 = set_timer(deadline, tx_deadline_ms(St1), St1),
                    {ok, start_rt(St2)};
                {error, RetryAfter} ->
                    St0r = release_lease(St0),
                    record_refused(St0r, <<"throttled">>, Queue),
                    {refused, St0r#{discard := {<<"53000">>,
                                               iolist_to_binary(["dleam: tenant generated too much WAL recently; retry after ",
                                                                 integer_to_binary(RetryAfter), " s"])}}}
            end;
        {error, busy} ->
            record_refused(St, <<"busy">>, max(1, now_us() - T0)),
            %% 往復の頭の DDL で DDL の接続 {ddl, Db} が空かなかった時は、取引の途中の移しと同じ文言(SPEC 5 節。柏木 gate2 P2)
            Busy = case maps:get(want_lane, St) of
                       ddl -> element(2, lease_refusal(busy));
                       _ -> <<"dleam: tenant is busy (concurrency limit reached)">>
                   end,
            {refused, St#{discard := {<<"53000">>, Busy}}};
        {error, pool_down} ->
            {refused, St#{discard := {<<"53000">>, <<"dleam: tenant is busy (pool is down)">>}}};
        {error, {unavailable, Reason}} ->
            %% 書ける primary が queue_wait_ms の内に戻らなかった(便 C5)。取引は始まっていない。session は残す。
            %% busy・limit・throttled と同じ形で計量に残す(result unavailable・57P03、queue_us は判定を待った時間。柏木 C5 ゲート 2 の P1-2)
            record_refused(St, <<"unavailable">>, max(1, now_us() - T0), <<"57P03">>),
            {refused, St#{discard := {<<"57P03">>, <<"dleam: database unavailable: ", Reason/binary>>}}};
        {fatal, St1} ->
            {fatal, St1}
    end.

start_rt(#{tx := Tx} = St0) ->
    set_phase(running),
    St = maps:without([implicit_wrap, wrap_end], cancel_timer(session_idle, cancel_timer(idle_in_tx, St0))),
    Txm = maps:get(txm, St),
    St#{rt := #{start_tx => Tx, t0 => now_us(), sent_end => false, req_bytes => 0, held => [],
                hold_all => false, commit => false, may_commit => false, ccs => 0, last_tag => <<>>,
                sync_warning => false,
                read_only_error => false, datarow_bytes => 0, sent_bytes => 0, lost_code => undefined,
                cancel_hit => false, ran => false,
                stmt_t0 => now_us(), stmt_bytes => 0, stmt_rows => 0, stmt_dr => 0, began => false,
                %% 便 D2b:この往復の client の message(逆順)と、client へ送る応答の hash・長さ(DML の接続の取引の覚え)
                cin => [], rh => crypto:hash_init(sha256), rn => 0},
        txm := Txm#{round_trips := maps:get(round_trips, Txm) + 1,
                    idle_us := maps:get(idle_us, Txm) + idle_since(Txm)},
        round_trips := maps:get(round_trips, St) + 1}.

idle_since(#{idle_from := undefined}) -> 0;
idle_since(#{idle_from := T}) -> max(0, now_us() - T).

%% ---------------------------------------------------------------- 核の接続を借りる・返す(契約 2026-12-01_09、便 C1)
%%
%% 往復の最初の client の message で、接続を持っていなければテナントの池 {Db, app} から借りる。I に戻った往復の
%% ReadyForQuery を client へ送り終え、cbuf に次の完全な message が無ければ、DISCARD ALL で白紙に戻して返す。
%% 取引の中(T・E)・Sync の前は持ち続ける(設計 1.2 節)

%% {ok, St} | {error, busy | pool_down | {unavailable, Reason}} | {fatal, St}
lease_conn(#{lease := L} = St) when L =/= undefined ->
    {ok, St};
lease_conn(#{conf := Conf} = St) ->
    %% 借りる時に見張りの判定を見る(便 C5、設計 D1 4.2 の 1):遊ぶ session は判定の替わりで閉じないので、書ける primary の
    %% 確かめ(認証の時の確かめ)をこの見で代える。Primary(Self) でなければ queue_wait_ms(route/1 と同じ)まで待ち、
    %% 戻らなければこの往復を ERROR 57P03 で断る(session は残す)。Primary(Other) なら FATAL 57P01
    case lease_gate(now_ms() + maps:get(session_wait_ms, Conf)) of
        local ->
            lease_conn(St, 3);
        {forward, _} ->
            {fatal, fatal(St, <<"57P01">>, <<"terminating connection because the writable primary changed">>)};
        {unavailable, Reason} ->
            {error, {unavailable, Reason}}
    end.

%% 判定が Primary(Self) と見た後に、まだ借りていない間に届いていた判定の替わりの知らせを読み捨てる(待つ間に NoPrimary → Primary(Self)
%% と戻った知らせを、借りた後の往復で受けて 08007 にしない)。読み捨てた時は判定を見直す(読み捨てる前に NoPrimary へ替わった
%% 分を見落とさない)。Primary(Other) への替わりの知らせが在れば、今の判定に関わらず 57P01(全部閉じる替わりを越えて借りない)。
%% 見直しの後に届いた知らせは残り、借りた後に受けて今のとおり閉じる
lease_gate(Deadline) ->
    case dleam_probe:route(Deadline) of
        local ->
            case pending_switch(none) of
                none -> local;
                held -> lease_gate(Deadline);
                other -> {forward, other}
            end;
        Other ->
            Other
    end.

pending_switch(Seen) ->
    receive
        {dleam_ws_switched, other} -> pending_switch(other);
        {dleam_ws_switched, held} -> pending_switch(case Seen of other -> other; _ -> held end)
    after 0 -> Seen
    end.

lease_conn(#{want_lane := ddl, database := Db, conf := Conf} = St, Tries) ->
    %% DDL の接続(便 D2b):テナントに 1 本の枠 {ddl, Db}(/sql の DDL の接続と同じ数。出口と同時に持てる)を取ってから池 {Db, ddl} で借りる
    Key = dleam_third:ddl_conn_key(Db),
    case dleam_third:acquire_sync(Key, conn, maps:get(session_wait_ms, Conf)) of
        ok ->
            case lease_conn_lane(St, Tries, ddl) of
                {ok, _} = Ok -> Ok;
                Other -> dleam_third:release(Key), Other
            end;
        busy ->
            {error, busy}
    end;
lease_conn(St, Tries) ->
    lease_conn_lane(St, Tries, dml).

lease_conn_lane(#{database := Db, role := Role, conf := Conf0} = St, Tries, Lane) ->
    %% DDL の接続は statement_timeout を DDL の値(ddl.statement_timeout_ms)にし、startup に `_dleam.lane=ddl`(便 D2b)
    {Conf, Mode} = case Lane of
                       ddl -> {lane_conf(Conf0), lane_ddl};
                       dml -> {Conf0, false}
                   end,
    %% 便 P5r-b:持ち主が自分の接続(DISCARD ALL なしで返した物)を池が先に渡す
    case dleam_pool:checkout_raw(Db, Role, maps:get(epoch, St, 0), Lane, maps:get(id, St)) of
        {ok, Conn, Lease, reuse} ->
            case dleam_rawconn:take(Conn, self()) of
                {ok, Sock, #{be_pid := BePid, be_key := BeKey} = Info} ->
                    {ok, leased(Sock, BePid, BeKey, Conn, Lease, Info, St#{lane := Lane})};
                error when Tries > 1 ->
                    %% 遊ぶ間に核が閉じた(57P05・切断)接続に当たった:その 1 本を外して借り直す
                    dleam_pool:checkin(Lease, broken, none),
                    lease_conn_lane(St, Tries - 1, Lane);
                error ->
                    dleam_pool:checkin(Lease, broken, none),
                    {error, pool_down}
            end;
        {ok, Conn, Lease, new} ->
            Key = maps:get(key, St),
            %% 開けなかった socket(TCP は繋がった。認証の締め切り・拒み)は接続のプロセスへ渡して待たせる(retire。client への答えを
            %% drain の分遅らせない。N の 1 本は接続のプロセスの 'EXIT' で池が返すので、核が閉じるまで残る。便 C9r2、ゲート 2 の P1-1)
            Opened = case open_backend_keep(Db, Role, {key, Key()}, Conf, Mode, true) of
                         {error, Reason0, Sock0} ->
                             retire_be(Conn, Sock0, #{be_pid => 0, be_key => 0}, false),
                             {error, Reason0};
                         Opened0 -> Opened0
                     end,
            case Opened of
                {ok, Sock, BePid, BeKey, Params, _Mat} ->
                    %% 新しく開いた接続の起点は startup の Z の印(便 P5r)
                    {ok, leased(Sock, BePid, BeKey, Conn, Lease, #{rt => parse_rt(maps:get(?RT_NAME, Params, undefined))},
                                St#{lane := Lane})};
                {error, {pg, Fields}} ->
                    %% 28P01(password が回された。試し 14)・3D000 など。Postgres の FATAL をそのまま返して閉じる
                    dleam_pool:checkin(Lease, broken, none),
                    Code = maps:get($C, Fields, <<"XX000">>),
                    {fatal, out(St#{close_reason := Code},
                                error_response(<<"FATAL">>, Code, maps:get($M, Fields, <<"authentication failed">>)))};
                {error, Reason} ->
                    dleam_pool:checkin(Lease, broken, none),
                    logger:warning("dleam: ws pooled backend open failed: ~p", [Reason]),
                    {fatal, fatal(St, <<"57P03">>, <<"dleam: database unavailable: could not connect to the database">>)}
            end;
        {error, _} = Error ->
            Error
    end.

leased(Sock, BePid, BeKey, Conn, Lease, Info, #{engine := Engine} = St) ->
    %% ws の口は active true(背圧は backlog。client が読まずに止めている間は false のまま)、ws でない transport は
    %% active once(client へ送り終えてから次を読む。r2 P0-1 ── 借りた接続も同じ)
    Active = case maps:get(transport, St) of
                 {ws, _, _} -> not maps:get(paused, St);
                 _ -> once
             end,
    ok = inet:setopts(Sock, [{active, Active}]),
    %% CPU の起点:素の台は借りた backend の /proc、核の台は頭の統計の 4 列目(head_done)
    Cpu = case Engine of
              core -> maps:get(cpu_prev, St);
              _ -> case dleam_cpu:read(BePid) of {ok, Ns, _} -> Ns; error -> 0 end
          end,
    %% 通知の pid の書き替え(聞き役の在るテナントだけ。便 C3)
    dleam_listen:note_lease(maps:get(database, St), BePid, maps:get(my_pid, St, 0)),
    %% 核の往復の印の起点(便 P5r):池が持たせた最後の印(返した時の Z、開いた時の startup の Z)。無い・読めない接続は
    %% この借りの間 legacy(今の問いを全部送る、設計 3.4)。持ち物(own)は DISCARD ALL なしで返された接続だけ(5b)
    Rt0 = case maps:get(rt, Info, undefined) of #{} = M -> M; _ -> undefined end,
    St#{be := Sock, be_pid := BePid, be_key := BeKey, conn := Conn, lease := Lease, be_armed := true,
        lease_at => now_us(), head_todo := true, conn_preps := #{}, pq := [], cq := [], bbuf := <<>>,
        stats_prev := undefined, cpu_prev := Cpu, cpu_last := Cpu,
        rt_ok := Rt0 =/= undefined, rt_last := Rt0, rt_pend := false, rt_mark := undefined, rt_dref := undefined,
        rt_dhead := undefined, own_in := maps:get(own, Info, undefined), head_list := undefined}.

%% 認証で開いた backend を池へ入れる(枠に空きがある時だけ。無ければ閉じる)。CPU は認証の分として session に。
%% DISCARD ALL は流さない(便 C9、設計 D2 2.4):前段の決まった startup で開き、流したのは読むだけの確かめの問いと backend_cpu
%% だけ。借りる時の頭が force flush 付きで統計の起点を取り直すので、認証の問いの統計は次の客の DU に乗らない。
%% client の startup の項目を SET で入れた時(client_settings)だけ、startup の値に戻す(他の session が借りる)。戻し方は DISCARD ALL の
%% 頭と同じ:SET SESSION AUTHORIZATION DEFAULT(session_authorization と role を戻す。PG の guc.c は session_authorization の
%% RESET に role の RESET を連れる)と RESET ALL。role・session_authorization は GUC_NO_RESET_ALL で RESET ALL では戻らない
%% (`options=-c role=X` の backend を別の session が X のまま借りる。便 C9r2、柏木 C9 ゲート 2 の P0-1)。RESET ROLE も明に流す
%% 便 Q11r:核の台の CPU の問いと戻しを 1 つの simple Query に並べる(往復を 2 → 1。adopt_query/2)
%% 便 Q16:Pre = {Cpu, Reset} は設定の SET と一緒に送った問いの結果(settings_pipelined/3)。none なら、ここで問う。
%% 核の台で SET していない session は、印(startup か確かめの問いの Z の印)の CPU を使い、CPU の問いを流さない(往復 1 → 0。
%% 印は核が Z の直前に送る累計で、取引の CPU(rt_du/2)と同じ数え)。印が無い核は今どおり問う
adopt_backend(St, {Cpu, Reset}) ->
    adopt_backend_with(St, Cpu, Reset);
adopt_backend(#{be := Sock, be_pid := BePid} = St, none) ->
    Engine = maps:get(engine, St, pg),
    Settings = maps:get(settings, St, []) =/= [],
    Mark = case {Engine, Settings} of
               {core, false} -> auth_mark_cpu();
               _ -> none
           end,
    {Cpu, Reset} = case adopt_query(Engine, Settings) of
                       _ when Mark =/= none ->
                           {ok, C} = Mark,
                           {C, {ok, #{}}};
                       none ->
                           {backend_cpu(St, Sock, BePid), {ok, #{}}};
                       Q when Engine =:= core ->
                           case sync_query(Sock, Q) of
                               {ok, [[V] | _]} when is_binary(V) ->
                                   {try binary_to_integer(V) catch error:badarg -> 0 end, {ok, #{}}};
                               {ok, _} -> {0, {ok, #{}}};
                               {error, _} = E -> {0, E}
                           end;
                       Q ->
                           {backend_cpu(St, Sock, BePid), sync_simple(Sock, Q)}
                   end,
    adopt_backend_with(St, Cpu, Reset).

adopt_backend_with(#{be := Sock, be_pid := BePid, database := Db, role := Role} = St, Cpu, Reset) ->
    St1 = St#{be := undefined, be_pid := 0, be_key := 0, cpu_closed => maps:get(cpu_closed, St, 0) + Cpu},
    %% 認証の backend の予算の 1 本は、池に入れば池の接続の 1 本に回り(adopt_raw。数えを足さない)、入らなければ閉じて返す
    %% (閉じる時は核が閉じるのを見てから返す。便 C9)
    case Reset of
        {ok, _} ->
            case dleam_pool:adopt_raw(Db, Role, maps:get(epoch, St, 0)) of
                {ok, Conn, Lease, new} ->
                    %% 最後の同期の問いの Z の印を起点として持たせる(便 P5r。読めなければ undefined:次の借りは legacy)
                    case dleam_rawconn:give(Conn, Sock, #{be_pid => BePid, be_key => maps:get(be_key, St),
                                                          born => now_ms(), rt => rt_auth_take()}) of
                        ok -> dleam_pool:checkin(Lease, clean, none);
                        error -> dleam_rawconn:drain(Sock), dleam_pool:checkin(Lease, broken, none)
                    end;
                _ ->
                    dleam_rawconn:drain(Sock),
                    dleam_pool:auth_give()
            end;
        _ ->
            dleam_rawconn:drain(Sock),
            dleam_pool:auth_give()
    end,
    St1.

%% 便 P6:寿命の来る前の接続の開き直しを客の要求の外で済ませる。池は貸した時に「この接続は寿命 - 余白を越えた」と知らせる
%% (dleam_pool:reopen_due/1。call を足さない)。その接続を返した後、この session が持つ鍵(Key)で新しい接続を裏のプロセスで開き、
%% 開けたら池が古い接続と入れ替える。客の返事は待たせない(返した後に起こすだけ)。寿命は 90 秒で、余白(既定 30 秒)の間に
%% 開けなければ古い接続は寿命まで使われ、越えたら今までどおり借りる時に開き直す。DDL の接続の池は遊ばせないので対象外。
%% 起こしたプロセスを返す(試しが終わりを待つ)。起こさなければ none
reopen_in_background(Lease, #{lane := dml, database := Db, role := Role, conf := Conf, key := Key}) ->
    case dleam_pool:reopen_due(Lease) of
        true -> {started, spawn(fun() -> reopen_run(Lease, Db, Role, Conf, Key) end)};
        false -> none
    end;
reopen_in_background(_, _) ->
    none.

%% 裏のプロセスの本体(試しが直に呼ぶ)。池が入れ替えを認めた時だけ、取引の前の池の開けと同じ道(open_backend_keep の Reopen)で開く。
%% 開けた socket は新しい接続のプロセスへ渡し、池に入れ替えさせる。開けなかった時は新しい接続を池に閉じさせ、古い接続は使い続ける。
%% 返り:swapped | stale(池が捨てた)| failed | skipped(池が認めなかった)
reopen_run(Lease, Db, Role, Conf, Key) ->
    case dleam_pool:reopen_begin(Lease) of
        {ok, New, NewLease} ->
            Opened = try open_backend_keep(Db, Role, {key, Key()}, Conf, false, true)
                     catch Class:Reason -> {error, {Class, Reason}}
                     end,
            case Opened of
                {ok, Sock, BePid, BeKey, Params, _Mat} ->
                    %% 新しい接続は持ち物が空(便 P5r-b)。起点は startup の Z の印
                    case dleam_rawconn:give(New, Sock, #{be_pid => BePid, be_key => BeKey, born => now_ms(),
                                                         rt => parse_rt(maps:get(?RT_NAME, Params, undefined))}) of
                        ok ->
                            case dleam_pool:reopen_done(NewLease) of
                                ok -> swapped;
                                _ -> stale
                            end;
                        error ->
                            dleam_rawconn:drain(Sock),
                            dleam_pool:reopen_failed(NewLease),
                            failed
                    end;
                Failed ->
                    %% 開けなかった socket(TCP は繋がった。断り・締め切り)は新しい接続のプロセスへ渡して閉じを待たせる(lease_conn_lane と同じ)
                    case Failed of
                        {error, _, Sock0} -> retire_be(New, Sock0, #{be_pid => 0, be_key => 0}, false);
                        _ -> ok
                    end,
                    logger:info("dleam: background reopen of a pooled backend failed: ~p; keeping the old one", [element(2, Failed)]),
                    dleam_pool:reopen_failed(NewLease),
                    failed
            end;
        no ->
            skipped
    end.

%% 借りた接続を返す:DISCARD ALL(返す時の後始末、設計 3 節)の Z を受けてから池へ。1 秒で返らなければ閉じる
release_lease(St) ->
    release_lease(St, discard).

%% How = keep:取引を閉じて I に戻った往復の終わり(deliver)だけが渡す。同じ session がもう一度借りる時のために、
%% 状態が頭の後のまま(最後の Z の印の digest = 頭の後の digest)なら DISCARD ALL を送らず、持ち物を付けて池へ返す
%% (便 P5r-b、設計 light-first v1 5b)。他の道(断り・移し・借り直し)は必ず DISCARD ALL
release_lease(#{lease := undefined} = St, _How) ->
    St;
release_lease(#{lease := hold} = St, _How) ->
    St;
release_lease(#{be := Sock, lease := Lease, conn := Conn} = St, How) ->
    T0 = now_us(),
    _ = inet:setopts(Sock, [{active, false}]),
    Buf = flush_backend(Sock, maps:get(bbuf, St)),
    Own = case How =:= keep andalso Buf =:= <<>> of
              true -> rt_own(St);
              false -> undefined
          end,
    {State, Rt} = case Own of
                      #{} -> {clean, maps:get(rt_last, St)};
                      undefined ->
                          case gen_tcp:send(Sock, [$Q, <<16:32>>, <<"DISCARD ALL">>, 0]) of
                              ok -> discard_wait(Sock, Buf, maps:get(rt_last, St));
                              _ -> {broken, undefined}
                          end
                  end,
    Info0 = #{be_pid => maps:get(be_pid, St), be_key => maps:get(be_key, St), rt => Rt},
    Info = case Own of #{} -> Info0#{own => Own}; undefined -> Info0 end,
    case State =:= clean andalso dleam_rawconn:give(Conn, Sock, Info) of
        ok ->
            %% 持ち物を付けた接続は、持ち主の session を池に覚えさせる(次の借りで先に渡す)
            dleam_pool:checkin_raw(Lease, case Own of #{} -> maps:get(id, St); undefined -> none end),
            _ = reopen_in_background(Lease, St);
        _ ->
            %% 壊れた返し:socket ごと接続のプロセスへ渡し、核が閉じるのを待たせる(後始末が返らなかった = 往復中なので先に
            %% CancelRequest。N の 1 本はその接続のプロセスの 'EXIT' で返る。便 C9)
            retire_be(Conn, Sock, Info, State =/= clean),
            dleam_pool:checkin(Lease, broken, none)
    end,
    Now = now_us(),
    St1 = record_pending(St, Now - maps:get(lease_at, St, Now), Now - T0),
    %% DDL の接続の枠 {ddl, Db} は接続と一緒に返す(便 D2b)
    _ = maps:get(lane, St) =:= ddl andalso dleam_third:release(dleam_third:ddl_conn_key(maps:get(database, St))),
    St1#{be := undefined, be_pid := 0, be_key := 0, conn := undefined, lease := undefined, bbuf := <<>>,
         head := 0, head_todo := false, conn_preps := #{}, pq := [], cq := [], lease_at => undefined, lane := undefined,
         rt_ok := false, rt_last := undefined, rt_pend := false, rt_mark := undefined, rt_dref := undefined,
         rt_dhead := undefined, own_in := undefined, head_list := undefined}.

%% 取引の行は取引の終わり(finish_tx)ですぐ書き、借りの時間は返した時に足す(便 C1r3、柏木 C1r2 ゲート 2 の P1-4。返すまで
%% プロセスに留めると、その間に落ちた取引の行が抜ける)。足す先は、核の接続を返した往復の取引の行(lease_row)。返さずに次の
%% 取引を流した(pipeline)時は、前の行は借りの時間なし(NULL)のまま。借りたまま閉じた行は閉じるまでの時間だけ。
%% 足しは dleam_meter の leg ws_lease(meter.request への UPDATE。行の INSERT と同じ書き手が後から流す)
record_pending(St, LeaseUs, ReturnUs) ->
    case maps:get(lease_row, St, undefined) of
        undefined -> St;
        Id ->
            _ = is_integer(LeaseUs) andalso
                dleam_meter:record(#{leg => ws_lease, id => Id, at_us => erlang:system_time(microsecond),
                                     authed => true, stmt_rows => [],
                                     lease_us => LeaseUs, return_us => ReturnUs}),
            St#{lease_row => undefined}
    end.

%% active once の 1 回分で既に届いていた byte を拾う
flush_backend(Sock, Buf) ->
    receive {tcp, Sock, Bin} -> flush_backend(Sock, <<Buf/binary, Bin/binary>>)
    after 0 -> Buf
    end.

%% {clean | broken, 池へ持たせる印}。DISCARD ALL の Z の印(便 P5r)を拾い、client へは渡さない。印は前の印の seq +1 の時だけ
%% 持たせる(取りこぼした時は undefined:次の借りは legacy)
discard_wait(Sock, Buf, Last) ->
    case recv_msg(Sock, Buf, 1000) of
        {ok, $Z, _, <<>>} -> {clean, rt_after(Last)};
        {ok, $Z, _, _} -> {broken, undefined};
        {ok, $S, <<"dleam.rt", 0, V/binary>>, Rest} -> discard_wait(Sock, Rest, rt_next(Last, parse_rt(V)));
        {ok, $E, _, Rest} -> discard_wait_err(Sock, Rest);
        {ok, _, _, Rest} -> discard_wait(Sock, Rest, Last);
        {error, _} -> {broken, undefined}
    end.

discard_wait_err(Sock, Buf) ->
    case discard_wait(Sock, Buf, undefined) of _ -> {broken, undefined} end.

%% DISCARD ALL の Z の印:前の印の続き(seq +1)なら {next, 印}
rt_next(#{seq := S0}, #{seq := S} = M) when S =:= S0 + 1 -> {next, M};
rt_next(_, _) -> undefined.

rt_after({next, M}) -> M;
rt_after(_) -> undefined.

%% 往復の終わりで返してよいか:cbuf に次の完全な message が無い(続けて打つ client・pipeline は持ったまま次の往復へ)
next_message_ready(<<_Type, Len:32, Rest/binary>>) when Len >= 4 -> byte_size(Rest) >= Len - 4;
next_message_ready(_) -> false.

%% ---------------------------------------------------------------- 接続の種類と取引の途中の移し(便 D2b)
%%
%% 設計 39 `ddl-route.v0.md` の (2) の /v2・TCP の 1〜6 と (3) の「場面ごとに何が起きるか」。
%% - 借りる先:取引の外で往復が始まる時、その往復の頭の語(simple Query は `;` で分けた各文の頭、拡張の問いは Parse の SQL、名前付きの
%%   文の Bind は session が覚えた Parse の SQL)に確かな DDL が 1 つでもあれば DDL の接続、ほかは DML の池。DDL の接続を借りた取引は
%%   終わりまで DDL の接続
%% - 覚え:DML の接続で始めた取引は、往復ごとに client の byte と、client へ送る応答の byte の hash と長さを覚える(client の byte は
%%   max_request_bytes まで。越えたら覚えを止める)。今の往復の、送った前の部分も同じに覚える
%% - 移し:DML の接続の取引に確かな DDL の往復が来た(DML の接続へは送らない)か、核が E2 を返した(見落とした DDL・普段の口の COPY)時、
%%   DML の接続を ROLLBACK して返し、DDL の接続を借り、覚えた往復を頭から流して応答を照らす(client へは送らない)。全部揃えば今の往復を
%%   続け、揃わない・覚えを止めた時は DDL の接続を ROLLBACK して返し、client へ E2 と ReadyForQuery `E`。以後 ROLLBACK・COMMIT まで
%%   前段が 25P02 を返す(接続を借りない)
%% - 照らす応答:client へ送る message(NoticeResponse・NotificationResponse・差し込んだ Parse の ParseComplete・往復の頭の応答を除く)

%% DDL の接続の取引の締め切り(ddl.deadline_ms)。DML の接続は session の値(移しの分も DDL の接続の締め切りの内)
tx_deadline_ms(#{lane := ddl, conf := Conf}) ->
    case persistent_term:get(dleam_ddl_conf, undefined) of
        #{deadline_ms := D} -> D;
        _ -> maps:get(tx_deadline_ms, Conf)
    end;
tx_deadline_ms(#{conf := Conf}) ->
    maps:get(tx_deadline_ms, Conf).

%% DDL の接続を開く時の conf:statement_timeout だけ DDL の値(取引の中・session の沈黙はアプリの値のまま)
lane_conf(Conf) ->
    case persistent_term:get(dleam_ddl_conf, undefined) of
        #{statement_timeout_ms := T} -> Conf#{statement_timeout_ms := T};
        _ -> Conf
    end.

%% 往復の頭の語:今の message と、cbuf に届いている続きの完全な message(往復の終わり Q・Sync・Flush まで)に確かな DDL があるか
round_trip_has_ddl(Type, Whole, #{cbuf := Buf, preps := Preps}) ->
    msg_has_ddl(Type, Whole, Preps) orelse
        (not lists:member(Type, [$Q, $S, $H]) andalso rest_has_ddl(Buf, Preps)).

rest_has_ddl(<<T, Len:32, Rest/binary>> = Buf, Preps) when Len >= 4, byte_size(Rest) >= Len - 4 ->
    Whole = binary:part(Buf, 0, Len + 1),
    <<_:(Len - 4)/binary, Rest2/binary>> = Rest,
    msg_has_ddl(T, Whole, Preps) orelse (not lists:member(T, [$Q, $S, $H]) andalso rest_has_ddl(Rest2, Preps));
rest_has_ddl(_, _) ->
    false.

msg_has_ddl($Q, <<$Q, _:32, Body/binary>>, _) ->
    dleam_sqlkind:has_ddl(hd(binary:split(Body, <<0>>)));
msg_has_ddl($P, <<$P, _:32, Body/binary>>, _) ->
    parse_has_ddl(Body);
msg_has_ddl($B, <<$B, _:32, Body/binary>>, Preps) ->
    case binary:split(Body, <<0>>) of
        [_Portal, Rest] ->
            Name = hd(binary:split(Rest, <<0>>)),
            case maps:find(Name, Preps) of
                {ok, <<$P, _:32, PBody/binary>>} -> parse_has_ddl(PBody);
                _ -> false
            end;
        _ -> false
    end;
msg_has_ddl(_, _, _) ->
    false.

parse_has_ddl(Body) ->
    case binary:split(Body, <<0>>) of
        [_Name, Rest] -> dleam_sqlkind:has_ddl(hd(binary:split(Rest, <<0>>)));
        _ -> false
    end.

%% 覚え:DML の接続の取引の往復の client の message
note_client(Whole, #{lane := dml, rec := #{}, rt := #{cin := Cin} = Rt} = St) ->
    St#{rt := Rt#{cin := [Whole | Cin]}};
note_client(_, St) ->
    St.

%% 覚え:client へ送る応答の hash と長さ。NoticeResponse と差し込んだ Parse の ParseComplete は数えない(照らしの外)
rt_hash($N, _, St) -> St;
rt_hash($1, _, #{pq := [true | _]} = St) -> St;
%% 差し込んだ Close の CloseComplete も数えない(便 P5r-b)
rt_hash($3, _, #{cq := [true | _]} = St) -> St;
rt_hash(_, Whole, #{lane := dml, rec := #{}, rt := #{rh := H, rn := N} = Rt} = St) ->
    St#{rt := Rt#{rh := crypto:hash_update(H, Whole), rn := N + byte_size(Whole)}};
rt_hash(_, _, St) ->
    St.

%% 往復の終わり(deliver):取引が続けば(T・E)往復を覚えに足す。取引の外で始まり COMMIT・CALL・DO を見て T で終わった往復(1 つの問いで
%% commit してから BEGIN)は流し直せないので、覚えを止める。client の byte が max_request_bytes を越えても止める。I に戻れば捨てる
note_round_trip($I, St) ->
    St#{rec := undefined};
note_round_trip(_, #{lane := dml, rec := #{over := false, rts := Rts, bytes := B} = Rec, rt := Rt,
                     conf := #{max_request_bytes := Max}} = St) ->
    Msgs = lists:reverse(maps:get(cin, Rt)),
    B1 = B + iolist_size(Msgs),
    Committed = maps:get(start_tx, Rt) =:= $I andalso (maps:get(commit, Rt) orelse maps:get(may_commit, Rt)),
    case B1 > Max orelse Committed of
        true -> St#{rec := Rec#{over := true, rts := []}};
        false -> St#{rec := Rec#{rts := [{Msgs, crypto:hash_final(maps:get(rh, Rt)), maps:get(rn, Rt)} | Rts], bytes := B1}}
    end;
note_round_trip(_, St) ->
    St.

pg_error_of(Body) ->
    F = error_fields(Body),
    case maps:get($V, F, maps:get($S, F, <<>>)) of
        <<"ERROR">> -> {pg_error, maps:get($M, F, <<>>), maps:get($C, F, <<>>)};
        _ -> none
    end.

%% DML の接続の核の E2 を受けた:client へは送らない。今の往復の送った前の部分(client の message と応答の hash・長さ)を控え、
%% DML の接続の ReadyForQuery を待ってから移す。client がまだ往復の終わりを送っていなければ、前段が Sync を足す(誤りの後の取引は
%% 何も commit しない)。取引の外で始まった往復で COMMIT・CALL・DO を見た後の E2 は、流し直すと commit を重ねうるので移さない
e2_caught(Whole, #{rt := Rt, be := Sock} = St) ->
    Cin = lists:reverse(maps:get(cin, Rt)),
    Committed = maps:get(start_tx, Rt) =:= $I andalso (maps:get(commit, Rt) orelse maps:get(may_commit, Rt)),
    Partial = case Committed of
                  true -> {unsafe, Cin};
                  false -> {partial, Cin, crypto:hash_final(maps:get(rh, Rt)), maps:get(rn, Rt)}
              end,
    _ = maps:get(sent_end, Rt) orelse gen_tcp:send(Sock, <<$S, 4:32>>),
    backend_step(St#{bmode := e2wait, e2_partial => Partial, e2_msg => Whole}).

%% 移しの始め。Current = {pending, Type, Whole}(前段が頭の語で見た往復。まだ送っていない)| {partial, Msgs, Hash, Len}(核の E2。
%% 送った前の部分)| {unsafe, Msgs}(流し直せない)
%%
%% 照らしが済むまで DDL の接続で commit させない(柏木 gate2 P0-1、鷹野の決め)。今の往復の照らす長さが 0 でない時は、今の往復の
%% client の message を丸ごと DDL の接続へ送ってから応答を照らすので、送った物は照らしの結果を待たずに最後まで走る:
%% - 暗黙の取引(DML の接続が E2 の後に ReadyForQuery I を返した)は、DDL の接続で前段の `BEGIN` を先に置いて流し、往復の終わりの
%%   ReadyForQuery で前段が COMMIT(誤りなら ROLLBACK)を送り、client へは素の暗黙の取引と同じ I を返す(implicit_wrap)
%% - 今の往復に取引を閉じる文(COMMIT・END・COMMIT AND CHAIN・PREPARE TRANSACTION・ROLLBACK・ABORT。暗黙の取引では BEGIN・START・
%%   SAVEPOINT・RELEASE・ROLLBACK TO も)があれば移さず、ROLLBACK して E2(25001)を返す(流し直さない)
move_start(St0, Current) ->
    Implicit = maps:get(e2_status, St0, $E) =:= $I,
    Closes = case Current of
                 {partial, Msgs, _, Len} when Len > 0 -> round_trip_closes_tx(Msgs, Implicit, maps:get(preps, St0));
                 _ -> false
             end,
    case {maps:get(rec, St0), Current} of
        {_, {unsafe, _}} ->
            fail_move(settle(St0), Current, e2);
        _ when Closes ->
            fail_move(settle(St0), Current, e2);
        {#{over := false, rts := Rts}, _} ->
            St1 = settle(St0),
            case lease_ddl(St1) of
                {ok, St2} -> replay_begin(St2, lists:reverse(Rts), Current, Implicit);
                {error, Why} -> fail_move(St1, Current, lease_refusal(Why));
                {fatal, St2} -> finish(St2)
            end;
        _ ->
            fail_move(settle(St0), Current, e2)
    end.

lease_refusal(busy) -> {<<"53000">>, <<"dleam: tenant is busy (the DDL connection is in use)">>};
lease_refusal(pool_down) -> {<<"53000">>, <<"dleam: tenant is busy (pool is down)">>};
lease_refusal({unavailable, Reason}) -> {<<"57P03">>, <<"dleam: database unavailable: ", Reason/binary>>}.

%% 借りている接続の取引を ROLLBACK して池へ返す(錠を離すため、DDL の接続を借りる前に返す)。見張りも外す
settle(#{lease := L, be := Sock} = St) when L =/= undefined, L =/= hold, is_port(Sock) ->
    _ = inet:setopts(Sock, [{active, false}]),
    Buf = flush_backend(Sock, maps:get(bbuf, St)),
    {State, Rt} = case gen_tcp:send(Sock, [$Q, <<13:32>>, <<"ROLLBACK">>, 0]) of
                      ok -> discard_wait(Sock, Buf, maps:get(rt_last, St));
                      _ -> {broken, undefined}
                  end,
    dleam_guard:unwatch(maps:get(be_pid, St), maps:get(database, St), undefined, maps:get(guarded, St)),
    %% ROLLBACK が返らなかった接続は、release_lease の DISCARD ALL も返らず壊れた返しになる(池へ戻さない)
    _ = State,
    %% ROLLBACK の Z の印を次の DISCARD ALL の印の前の印に(便 P5r。続かなければ池は起点を持たない)
    release_lease(St#{bbuf := <<>>, rec := undefined, rt_last := Rt});
settle(St) ->
    St#{rec := undefined}.

%% DDL の接続を借り、見張りと取引の締め切り(DDL の接続の値。取引の始まりから数える)を掛け直す
lease_ddl(#{database := Db} = St0) ->
    case lease_conn(St0#{want_lane := ddl}) of
        {ok, St} ->
            dleam_guard:watch(maps:get(be_pid, St), {dleam_ws, self()}, Db, maps:get(guarded, St)),
            Txm = maps:get(txm, St),
            Elapsed = (now_us() - maps:get(t0, Txm)) div 1000,
            St1 = St#{slot := {lease, maps:get(lease, St)}, txm := Txm#{lane => ddl}},
            {ok, set_timer(deadline, max(0, tx_deadline_ms(St1) - Elapsed), cancel_timer(deadline, St1))};
        Other ->
            Other
    end.

%% 今の往復の client の message(Q の各文・Parse の SQL・名前付きの文の Bind は覚えた Parse の SQL)に取引を閉じる文があるか
round_trip_closes_tx(Msgs, Implicit, Preps) ->
    lists:any(fun(W) -> lists:any(fun(S) -> closes_tx(S, Implicit) end, msg_statements(W, Preps)) end, Msgs).

msg_statements(<<$Q, _:32, Body/binary>>, _) ->
    dleam_sqlkind:split(hd(binary:split(Body, <<0>>)));
msg_statements(<<$P, _:32, Body/binary>>, _) ->
    parse_sql(Body);
msg_statements(<<$B, _:32, Body/binary>>, Preps) ->
    case binary:split(Body, <<0>>) of
        [_Portal, Rest] ->
            case maps:find(hd(binary:split(Rest, <<0>>)), Preps) of
                {ok, <<$P, _:32, PBody/binary>>} -> parse_sql(PBody);
                _ -> []
            end;
        _ -> []
    end;
msg_statements(_, _) ->
    [].

parse_sql(Body) ->
    case binary:split(Body, <<0>>) of
        [_Name, Rest] -> [hd(binary:split(Rest, <<0>>))];
        _ -> []
    end.

closes_tx(Stmt, Implicit) ->
    case dleam_sqlkind:head_words(Stmt, 2) of
        [W | _] when W =:= <<"commit">>; W =:= <<"end">>; W =:= <<"abort">> -> true;
        [<<"rollback">>, <<"to">>] -> Implicit;
        [<<"rollback">> | _] -> true;
        [<<"prepare">>, <<"transaction">>] -> true;
        [W | _] when W =:= <<"begin">>; W =:= <<"start">>; W =:= <<"savepoint">>; W =:= <<"release">> -> Implicit;
        _ -> false
    end.

%% 覚えた往復を頭から DDL の接続へ流す(1 往復ずつ、ReadyForQuery を受けてから次)。暗黙の取引の今の往復を照らす時は、前段の
%% BEGIN を先に置く(wrap_begin。応答は照らさずに捨てる)
replay_begin(#{be := Sock} = St0, Rts, Current, Implicit) ->
    {Head, St} = head_packets(St0),
    Items = [{full, Msgs, H, L} || {Msgs, H, L} <- Rts]
        ++ case Current of
               {partial, Msgs, H, L} when Implicit, L > 0 -> [wrap_begin, {prefix, Msgs, H, L}];
               {partial, Msgs, H, L} -> [{prefix, Msgs, H, L}];
               _ -> []
           end,
    case Items of
        [] ->
            ok = gen_tcp:send(Sock, Head),
            replay_done(St#{bmode := rt}, Current);
        [First | Rest] ->
            {Out, St1} = replay_send(First, St),
            ok = gen_tcp:send(Sock, [Head, Out]),
            replay_next(St1#{bmode := replay, replay => #{cur => First, todo => Rest, h => crypto:hash_init(sha256),
                                                          n => 0, then => Current}})
    end.

replay_send(wrap_begin, St) ->
    {[$Q, <<10:32>>, <<"BEGIN">>, 0], St};
replay_send({_, Msgs, _, _}, St) ->
    lists:foldl(fun(<<T, _/binary>> = W, {Acc, S}) ->
                        {Out, S1} = track_client(T, W, S),
                        {[Acc, Out], S1}
                end, {[], St}, Msgs).

%% 照らす長さが 0 の今の往復(核が E2 を最初の応答として返した):送ったら直ぐに今の往復へ戻る
replay_next(#{replay := #{cur := {prefix, _, _, 0}}} = St) ->
    replay_switch(St);
replay_next(St) ->
    backend_step(St).

replay_message(Type, Body, _Whole, #{replay := #{cur := wrap_begin} = R} = St) ->
    %% 前段の BEGIN の応答(CommandComplete BEGIN・ReadyForQuery T)は照らさずに捨て、T を受けたら今の往復を送る
    case Type of
        $Z when Body =:= <<$T>> -> replay_item_done(St#{implicit_wrap => true});
        $Z -> fail_move(St, maps:get(then, R), e2);
        _ -> backend_step(St)
    end;
replay_message($N, _, _, St) ->
    backend_step(St);
replay_message($1, _, _, #{pq := [true | Q]} = St) ->
    backend_step(St#{pq := Q});
replay_message(Type, Body, Whole, #{replay := #{cur := Cur, h := H, n := N} = R} = St0) ->
    St = case {Type, maps:get(pq, St0)} of
             {$1, [false | Q]} -> St0#{pq := Q};
             {$Z, _} -> St0#{pq := []};
             _ -> St0
         end,
    Fatal = Type =:= $E andalso pg_error_of(Body) =:= none,
    N1 = N + byte_size(Whole),
    H1 = crypto:hash_update(H, Whole),
    case Cur of
        _ when Fatal ->
            fail_move(St, maps:get(then, R), e2);
        {full, _, EH, EL} when N1 > EL ->
            _ = EH, fail_move(St, maps:get(then, R), e2);
        {full, _, EH, EL} when Type =:= $Z ->
            case N1 =:= EL andalso crypto:hash_final(H1) =:= EH of
                true -> replay_item_done(St);
                false -> fail_move(St, maps:get(then, R), e2)
            end;
        {full, _, _, _} ->
            backend_step(St#{replay := R#{h := H1, n := N1}});
        {prefix, _, EH, EL} when N1 > EL; Type =:= $Z, N1 < EL ->
            _ = EH, fail_move(St, maps:get(then, R), e2);
        {prefix, _, EH, EL} when N1 =:= EL ->
            case crypto:hash_final(H1) =:= EH of
                true -> replay_switch(St);
                false -> fail_move(St, maps:get(then, R), e2)
            end;
        {prefix, _, _, _} ->
            backend_step(St#{replay := R#{h := H1, n := N1}})
    end.

replay_item_done(#{replay := #{todo := [], then := Then}} = St) ->
    replay_done(maps:remove(replay, St#{bmode := rt}), Then);
replay_item_done(#{be := Sock, replay := #{todo := [Next | Rest]} = R} = St) ->
    {Out, St1} = replay_send(Next, St),
    ok = gen_tcp:send(Sock, Out),
    replay_next(St1#{replay := R#{cur := Next, todo := Rest, h := crypto:hash_init(sha256), n := 0}}).

%% 今の往復の送った前の部分まで揃った:以後の DDL の接続の応答は今の往復の続きとして client へ送る
replay_switch(St) ->
    backend_step(maps:without([e2_msg, e2_partial, e2_status, replay], St#{bmode := rt})).

%% 覚えた往復が全部揃った。前段が頭の語で見た往復なら、それを DDL の接続へ送って続ける
replay_done(St, {pending, Type, Whole}) ->
    forward_client(Type, Whole, St);
replay_done(St, _) ->
    replay_switch(St).

%% 移せない・揃わない:借りている接続を ROLLBACK して返し、client へ E2(か借りの断り)と、往復の終わりで ReadyForQuery `E`。
%% 以後は前段が取引の誤りの状態を持つ(aborted_message)。記録は result = limit・limit_hit = ddl_after_data(取引の終わりで書く)。
%% DDL の接続を借りられなかった時(53000・57P03)は上限でなく枠の待ち切れなので busy・unavailable(柏木 gate2 P2。/sql の 503 busy と同じ分け)
fail_move(St0, Current, Why) ->
    #{rt := Rt} = St = settle(maps:without([replay, implicit_wrap], St0)),
    Err = case Why of
              e2 -> case maps:get(e2_msg, St, undefined) of
                        undefined -> front_e2(Current);
                        Msg -> Msg
                    end;
              {Code, Message} -> error_response(<<"ERROR">>, Code, Message)
          end,
    Code1 = case Why of e2 -> <<"25001">>; {C, _} -> C end,
    AbortRec = case Why of
                   e2 -> {<<"limit">>, <<"ddl_after_data">>};
                   {<<"57P03">>, _} -> {<<"unavailable">>, <<>>};
                   {_, _} -> {<<"busy">>, <<>>}
               end,
    %% 今の往復の、前の部分で留めていた応答(CommandComplete など)は client へ送ってから誤り
    Held = lists:reverse(maps:get(held, Rt)),
    End = case Current of
              {pending, T, _} -> T =:= $Q orelse T =:= $S;
              _ -> maps:get(sent_end, Rt)
          end,
    St1 = out(St#{rt := Rt#{held := []}}, [Held, Err]),
    Txm = maps:get(txm, St1),
    Txm1 = Txm#{exec_us := maps:get(exec_us, Txm) + max(0, now_us() - maps:get(t0, Rt)),
                response_bytes := maps:get(response_bytes, Txm) + maps:get(sent_bytes, Rt) + iolist_size([Held, Err]),
                request_bytes := maps:get(request_bytes, Txm) + maps:get(req_bytes, Rt),
                first_error := case maps:get(first_error, Txm) of undefined -> Code1; F -> F end,
                interactive := true, idle_from := now_us(), limit_code => Code1},
    set_phase(done),
    %% 暗黙の取引(取引の外で始まり BEGIN の無い往復。DML の接続が E2 の後に ReadyForQuery I を返した)は、素の PG と同じく
    %% ReadyForQuery I で閉じ、誤りの状態を持たない(client は取引の外にいるつもりなので 25P02 を返さない。柏木 gate2 P2)
    Implicit = maps:get(e2_status, St, $E) =:= $I,
    St2 = maps:without([e2_msg, e2_partial, e2_status] ++ [limit_hit || element(2, AbortRec) =:= <<>>],
                       St1#{rt := undefined, bmode := idle, tx := $E, txm := Txm1, ab := #{},
                            limit_hit => element(2, AbortRec), abort_rec => AbortRec, ab_implicit => Implicit,
                            aborted := case End of true -> true; false -> skip end}),
    case {End, Implicit} of
        {true, true} ->
            aborted_end(out(St2, <<$Z, 5:32, $I>>));
        {true, false} ->
            client_messages(set_timer(idle_in_tx, maps:get(idle_in_tx_ms, maps:get(conf, St2)), out(St2, <<$Z, 5:32, $E>>)));
        {false, _} ->
            client_messages(set_timer(idle_in_tx, maps:get(idle_in_tx_ms, maps:get(conf, St2)), St2))
    end.

%% 前段が頭の語で見た DDL を移せなかった時の E2(核の E2 と同じ文言。DETAIL の括弧は頭の語)
front_e2(Current) ->
    Tag = case Current of
              {pending, T, W} -> ddl_tag(T, W);
              _ -> <<"DDL">>
          end,
    Body = <<$S, "ERROR", 0, $V, "ERROR", 0, $C, "25001", 0,
             $M, "DDL cannot join a transaction that started on the data connection", 0,
             $D, "This transaction ran data statements before ", Tag/binary,
             ", and their results could not be repeated on the DDL connection.", 0,
             $H, "Retry the transaction, or put the DDL statement before the data statements.", 0, 0>>,
    <<$E, (byte_size(Body) + 4):32, Body/binary>>.

ddl_tag($Q, <<$Q, _:32, Body/binary>>) ->
    Sqls = dleam_sqlkind:split(hd(binary:split(Body, <<0>>))),
    case [S || S <- Sqls, dleam_sqlkind:kind(S) =:= ddl] of
        [S | _] -> sql_tag(S);
        [] -> <<"DDL">>
    end;
ddl_tag($P, <<$P, _:32, Body/binary>>) ->
    case binary:split(Body, <<0>>) of
        [_, Rest] -> sql_tag(hd(binary:split(Rest, <<0>>)));
        _ -> <<"DDL">>
    end;
ddl_tag(_, _) ->
    <<"DDL">>.

%% 頭の語(CREATE・ALTER・DROP は次の語まで。COMMENT は核の command tag も COMMENT なので 1 語)を大文字で
sql_tag(Sql) ->
    case dleam_sqlkind:head_word(Sql) of
        W when is_binary(W) ->
            Up = string:uppercase(W),
            case lists:member(W, [<<"create">>, <<"alter">>, <<"drop">>]) of
                true ->
                    case re:run(Sql, <<"(?i)", W/binary, "\\s+([a-z_]+)">>, [{capture, all_but_first, binary}]) of
                        {match, [Next]} -> <<Up/binary, " ", (string:uppercase(Next))/binary>>;
                        _ -> Up
                    end;
                false -> Up
            end;
        _ -> <<"DDL">>
    end.

%% 前段が持つ取引の誤りの状態(接続を借りない)。ROLLBACK・COMMIT(ABORT・END)には ROLLBACK を返して取引を閉じ、ほかの往復には 25P02。
%% 拡張の問いの誤りの後は Sync まで捨てる(Postgres と同じ)。aborted = skip は今の往復の終わり(Sync)まで捨ててから ReadyForQuery `E`
aborted_message($S, _, #{aborted := skip, ab_implicit := true} = St) ->
    %% 暗黙の取引:Sync まで捨てて ReadyForQuery I で閉じる(柏木 gate2 P2)
    aborted_end(out(St, <<$Z, 5:32, $I>>));
aborted_message($S, _, #{aborted := skip} = St) ->
    client_messages(out(St#{aborted := true}, <<$Z, 5:32, $E>>));
aborted_message(_, _, #{aborted := skip} = St) ->
    client_messages(St);
aborted_message($S, _, #{ab := Ab} = St) ->
    case maps:get(skip, Ab, false) =:= false andalso maps:get(ended, Ab, false) of
        true -> aborted_end(out(St, <<$Z, 5:32, $I>>));
        false -> client_messages(out(St#{ab := #{}}, <<$Z, 5:32, $E>>))
    end;
aborted_message(_, _, #{ab := #{skip := true}} = St) ->
    client_messages(St);
aborted_message($Q, <<$Q, _:32, Body/binary>>, St) ->
    case ends_tx(hd(binary:split(Body, <<0>>))) of
        true -> aborted_end(out(St, [<<$C, 13:32, "ROLLBACK", 0>>, <<$Z, 5:32, $I>>]));
        false -> client_messages(out(St, [in_failed_tx(), <<$Z, 5:32, $E>>]))
    end;
aborted_message($P, <<$P, _:32, Body/binary>>, #{ab := Ab} = St) ->
    [Name, Rest] = binary:split(Body, <<0>>),
    case ends_tx(hd(binary:split(Rest, <<0>>))) of
        true -> client_messages(out(St#{ab := Ab#{Name => rollback}}, <<$1, 4:32>>));
        false -> aborted_skip(St)
    end;
aborted_message($B, <<$B, _:32, Body/binary>>, #{ab := Ab} = St) ->
    [_Portal, Rest] = binary:split(Body, <<0>>),
    case maps:get(hd(binary:split(Rest, <<0>>)), Ab, none) of
        rollback -> client_messages(out(St#{ab := Ab#{bound => true}}, <<$2, 4:32>>));
        _ -> aborted_skip(St)
    end;
aborted_message($D, <<$D, _:32, $S, _/binary>>, St) ->
    client_messages(out(St, [<<$t, 6:32, 0:16>>, <<$n, 4:32>>]));
aborted_message($D, _, St) ->
    client_messages(out(St, <<$n, 4:32>>));
aborted_message($E, _, #{ab := Ab} = St) ->
    case maps:get(bound, Ab, false) of
        true -> client_messages(out(St#{ab := Ab#{ended => true}}, <<$C, 13:32, "ROLLBACK", 0>>));
        false -> aborted_skip(St)
    end;
aborted_message($C, _, St) ->
    client_messages(out(St, <<$3, 4:32>>));
aborted_message(_, _, St) ->
    client_messages(St).

aborted_skip(#{ab := Ab} = St) ->
    client_messages(out(St#{ab := Ab#{skip => true}}, in_failed_tx())).

in_failed_tx() ->
    error_response(<<"ERROR">>, <<"25P02">>,
                   <<"current transaction is aborted, commands ignored until end of transaction block">>).

%% 取引を閉じる語(ROLLBACK・ABORT・COMMIT・END。`ROLLBACK TO` は閉じない)
ends_tx(Sql) ->
    case dleam_sqlkind:split(Sql) of
        [First | _] ->
            Words = [string:lowercase(W) || W <- re:split(First, <<"[\\s;]+">>, [{return, binary}, trim]), W =/= <<>>],
            case Words of
                [W | Rest] when W =:= <<"rollback">>; W =:= <<"abort">> ->
                    not lists:member(<<"to">>, lists:sublist(Rest, 2));
                [W | _] when W =:= <<"commit">>; W =:= <<"end">> -> true;
                _ -> false
            end;
        [] -> false
    end.

%% 取引を閉じた:記録の行(result = limit・limit_hit = ddl_after_data)を書き、session の沈黙の時計へ
aborted_end(#{txm := Txm, conf := Conf} = St) ->
    {Result, Hit} = maps:get(abort_rec, St, {<<"limit">>, <<"ddl_after_data">>}),
    St1 = finish_tx(cancel_timer(idle_in_tx, cancel_timer(deadline, St)), {Result, maps:get(limit_code, Txm, <<"25001">>)},
                    <<>>, Hit),
    client_messages(set_timer(session_idle, maps:get(session_idle_ms, Conf),
                              maps:without([limit_hit, abort_rec, ab_implicit],
                                           St1#{txm := undefined, slot := undefined, tx := $I, aborted := false, ab := #{}}))).

%% ---------------------------------------------------------------- 往復の頭(新しく借りた時だけ)
%% 1. 作り直し:startup の項目と尾で写した session の GUC を set_config で入れ、統計を温めて書き切らせる
%% 2. SQL の PREPARE を流し直す(1 つずつ別の問い。消えた表を指す文の誤りで他を止めない)
%% 3. 統計の起点(wal_stats_query)
%% 応答は全部捨てる(Z の数で数える)。起点は 3 の DataRow
head_packets(#{head_todo := true, engine := Engine} = St) ->
    %% DDL の接続の取引は statement_timeout を DDL の値(startup の ddl.statement_timeout_ms)のまま流す(便 D2b、設計 (2) の /v2・TCP の 6。
    %% client の statement_timeout は DML の接続へ返った次の取引から効く)
    Gucs = [{K, V} || {K, V} <- merge_gucs(maps:get(settings, St), maps:get(gucs, St)),
                      not (maps:get(lane, St) =:= ddl andalso K =:= <<"statement_timeout">>)],
    List = head_list(Gucs, St),
    case rt_keep_match(maps:get(own_in, St), St#{head_list := List}) of
        true ->
            %% 同じ session が DISCARD ALL なしで返した接続で、入れる物も同じ(便 P5r-b):頭は送らない。Parse の帳簿を起こす
            Own = maps:get(own_in, St),
            {[], rt_head_base(St#{head_todo := false, head_list := List, conn_preps := maps:get(preps, Own),
                                  rt_dhead := maps:get(dhead, Own)})};
        false ->
            %% 持ち物の付いた接続を別の session(または入れる物の違う同じ session)が借りた:頭の先に DISCARD ALL を置く(5b の守り)
            Discard = [<<"DISCARD ALL">> || maps:get(own_in, St) =/= undefined],
            Sets = iolist_to_binary([[<<"select pg_catalog.set_config(">>, lit(K), <<", ">>, lit(V), <<", false);">>]
                                     || {K, V} <- Gucs]),
            %% LISTEN の下塗り(聞いている session だけ。便 C3、dleam_listen:base_coat/1)
            Coat = <<Sets/binary, (dleam_listen:base_coat(St))/binary>>,
            Rt = maps:get(rt_ok, St),
            %% 印の来る接続(便 P5r-a):統計の起点の問い(warm_stats・wal_stats)は送らない。起点は頭の最後の Z の印
            Q1 = case Rt of
                     true -> [Coat || Coat =/= <<>>];
                     false -> [<<Coat/binary, (dleam_pg_text:warm_stats_query(Engine))/binary>>]
                 end,
            Qs = Discard ++ Q1 ++ [P || P <- maps:get(sqlpreps, St)]
                ++ [dleam_pg_text:wal_stats_query(Engine) || not Rt],
            %% 誤りで session を閉じる頭の問い:DISCARD ALL と作り直し(先頭の head_fatal 本)。後ろの PREPARE の誤りは捨てる
            St1 = St#{head_todo := false, head_list := List, head := length(Qs), head_n => length(Qs),
                      head_fatal => length(Discard) + length(Q1), head_last => undefined, head_err => undefined},
            case Qs of
                [] -> {[], rt_head_base(St1)};
                _ -> {[[$Q, <<(byte_size(Q) + 5):32>>, Q, 0] || Q <- Qs], St1}
            end
    end;
head_packets(St) ->
    {[], St}.

%% startup の項目(先)に session の GUC(後)を重ねる。同じ名は後ろが勝つ
merge_gucs(Settings, Gucs) ->
    Names = [K || {K, _} <- Gucs],
    [{K, V} || {K, V} <- Settings, not lists:member(K, Names)] ++ Gucs.

head_message($Z, _, #{head := H} = St) ->
    St1 = St#{head := H - 1},
    case H - 1 of
        0 -> head_done(St1);
        _ -> backend_step(St1)
    end;
head_message($D, <<_:16, Cells/binary>>, St) ->
    backend_step(St#{head_last := cells(Cells)});
head_message($E, Body, #{head := H, head_n := N, head_fatal := K} = St) ->
    Fields = error_fields(Body),
    case maps:get($V, Fields, maps:get($S, Fields, <<>>)) of
        S when S =:= <<"FATAL">>; S =:= <<"PANIC">> ->
            %% 借りた直後に核が閉じた(遊ぶ接続の閉じの入れ違い)。client の文はまだ何も済んでいない
            Code = maps:get($C, Fields, <<"XX000">>),
            finish(fatal(St, Code, maps:get($M, Fields, <<"the connection to the database was closed">>)));
        _ when N - H < K ->
            %% 先頭(DISCARD ALL・作り直しの SET)の誤り:session の状態を戻せない
            backend_step(St#{head_err := Fields});
        _ ->
            %% PREPARE の流し直しの誤り(指す表が消えた等):その文は在らず、client の EXECUTE が 26000 で知る
            backend_step(St)
    end;
head_message(_, _, St) ->
    backend_step(St).

head_done(#{head_err := Fields} = St) when is_map(Fields) ->
    finish(fatal(St, <<"XX000">>, <<"dleam: could not restore the session state on the pooled connection: ",
                                   (maps:get($M, Fields, <<>>))/binary>>));
head_done(#{rt_ok := true} = St) ->
    %% 印の来る接続(便 P5r-a):起点は頭の最後の Z の印。統計は読んでいない
    backend_step(rt_head_base(St));
head_done(#{head_last := Cells, txm := Txm} = St) ->
    Prev = case Cells of undefined -> undefined; _ -> stats_cells(Cells) end,
    St1 = St#{stats_prev := Prev},
    St2 = case {maps:get(engine, St), Prev} of
              {core, {_, _, _, C}} when is_integer(C) ->
                  T = case Txm of #{} -> Txm#{cpu0 := C}; _ -> Txm end,
                  St1#{cpu_prev := C, cpu_last := C, txm := T};
              _ -> St1
          end,
    backend_step(St2).

%% ---------------------------------------------------------------- 名前付きの文の差し込み(設計 2 節)
%% session が名 → Parse の byte を覚え、今の接続で未だ Parse していない名に Bind・Describe(S)が来たら、その前に覚えた
%% Parse を差し込む。差し込んだ Parse の ParseComplete は捨てる(pq に送った Parse の順で印を積み、Z で空にする)
track_client($P, Whole, St) ->
    <<$P, _:32, Body/binary>> = Whole,
    [Name | _] = binary:split(Body, <<0>>),
    #{preps := P, conn_preps := C, pq := Q} = St,
    {Whole, St#{preps := P#{Name => Whole}, conn_preps := C#{Name => true}, pq := Q ++ [false]}};
track_client($B, Whole, St) ->
    <<$B, _:32, Body/binary>> = Whole,
    [_Portal, Rest] = binary:split(Body, <<0>>),
    [Name | _] = binary:split(Rest, <<0>>),
    inject(Name, Whole, St);
track_client($D, <<$D, _:32, $S, Body/binary>> = Whole, St) ->
    [Name | _] = binary:split(Body, <<0>>),
    inject(Name, Whole, St);
track_client($C, <<$C, _:32, $S, Body/binary>> = Whole, #{preps := P, conn_preps := C, cq := CQ} = St) ->
    [Name | _] = binary:split(Body, <<0>>),
    {Whole, St#{preps := maps:remove(Name, P), conn_preps := maps:remove(Name, C), cq := CQ ++ [false]}};
track_client($C, Whole, #{cq := CQ} = St) ->
    %% portal の Close も CloseComplete を返す(client の物。便 P5r-b の cq の順)
    {Whole, St#{cq := CQ ++ [false]}};
track_client($Q, Whole, #{preps := P, conn_preps := C} = St) ->
    %% simple Query は名の無い文を消す(Postgres と同じ)
    {Whole, St#{preps := maps:remove(<<>>, P), conn_preps := maps:remove(<<>>, C)}};
track_client(_, Whole, St) ->
    {Whole, St}.

%% conn_preps の値:true = この借りで Parse した(session の Parse の byte と同じ)、binary = 帳簿から起こした名の Parse の byte の
%% hash(便 P5r-b。同じ session が DISCARD ALL なしで返した接続)。hash が今の Parse と違えば Close('S', 名) + Parse を差し込み、
%% CloseComplete(cq)と ParseComplete(pq)を捨てる
inject(Name, Whole, #{preps := P, conn_preps := C, pq := Q} = St) ->
    case {P, C} of
        {#{Name := _}, #{Name := true}} -> {Whole, St};
        {#{Name := Parse}, #{Name := H}} ->
            case prep_hash(Parse) of
                H -> {Whole, St#{conn_preps := C#{Name => true}}};
                _ -> {[close_statement(Name), Parse, Whole],
                      St#{conn_preps := C#{Name => true}, pq := Q ++ [true], cq := maps:get(cq, St) ++ [true]}}
            end;
        {#{Name := Parse}, _} -> {[Parse, Whole], St#{conn_preps := C#{Name => true}, pq := Q ++ [true]}};
        _ -> {Whole, St}
    end.

prep_hash(Parse) -> crypto:hash(sha256, Parse).

close_statement(Name) ->
    <<$C, (byte_size(Name) + 6):32, $S, Name/binary, 0>>.

%% ---------------------------------------------------------------- 往復の尾の状態の問い(設計 1.3・2 節)
%% 素の PG では 1 列目を pg_settings の source = 'session' で取る(placeholder の `SET app.x` は出ない)。核の台(engine = core)
%% では K1 の読みだけの GUC `dleam.session_gucs`(源が session の GUC を placeholder 込みで [["名","値"], …] の json、
%% GUC_NO_RESET の 4 つは出さない。核の host/FRONT.md)を読む(便 CX、鷹野の決め 12-01 22:4x の 4)。どちらも
%% statement_timeout は 2 つ目の文で外す(核の GUC は set_config(…, true) の値も源 session で出すので、decode_state で外す)
%%
%% 尾の問いは自分の締め切り(?STATE_QUERY_TIMEOUT_MS)で流す(便 C1r3、柏木 C1r2 ゲート 2 の P1-3):客が session の
%% statement_timeout を短くしても、尾の問いが切られて断りの検査が抜けないように。1 つの simple Query に 2 つの文を並べ
%% (暗黙の取引 1 つ)、1 つ目の文で客の statement_timeout の値と source を読んでから、set_config(…, true) でこの取引の
%% 間だけ締め切りを替える(PG 13 から statement_timeout は文ごとに張り直すので、2 つ目の文は新しい値で走る)。
%% 1 つ目の文は客の締め切りの下で走るが、pg_settings を 1 行読むだけ。2 つ目の文の GUC の写しは statement_timeout を
%% 外し(set_config の値が session の source で見えるため)、1 つ目の文で読んだ客の値を足す(state_verdict)
-define(STATE_QUERY_TIMEOUT_MS, 3000).

state_query(Engine) ->
    <<"select s.setting, s.source, pg_catalog.set_config('statement_timeout', '",
      (integer_to_binary(?STATE_QUERY_TIMEOUT_MS))/binary, "', true) "
      "from pg_catalog.pg_settings s where pg_catalog.texteq(s.name, 'statement_timeout'); "
      "select ", (gucs_column(Engine))/binary, ", "
      "(select pg_catalog.count(*) from pg_catalog.pg_locks where pg_catalog.texteq(locktype, 'advisory') "
      "and pid OPERATOR(pg_catalog.=) pg_catalog.pg_backend_pid()), "
      "(select pg_catalog.count(*) from pg_catalog.pg_cursors where is_holdable), "
      "(select pg_catalog.count(*) from pg_catalog.pg_class where relpersistence OPERATOR(pg_catalog.=) 't' "
      "and relnamespace OPERATOR(pg_catalog.=) pg_catalog.pg_my_temp_schema()), "
      "(select coalesce(pg_catalog.json_agg(c)::text, '[]') from pg_catalog.pg_listening_channels() c), "
      "(select coalesce(pg_catalog.json_agg(statement)::text, '[]') from pg_catalog.pg_prepared_statements "
      "where from_sql)">>.

gucs_column(core) ->
    <<"pg_catalog.current_setting('dleam.session_gucs')">>;
gucs_column(_) ->
    <<"(select coalesce(pg_catalog.json_agg(pg_catalog.json_build_array(name, setting))::text, '[]') "
      "from pg_catalog.pg_settings where pg_catalog.texteq(source, 'session') "
      "and not pg_catalog.texteq(name, 'statement_timeout'))">>.

-define(MAX_SQL_PREPARED, 16).

%% 尾の答え(1 つ目の文の 1 行と 2 つ目の文の 1 行)を読む。{ok, St} | {fatal, Code, Message}(commit の後なので ERROR に
%% できず FATAL で閉じる。鷹野の決め 6)
state_verdict(_, #{lease := hold} = St) ->
    %% 貸さない session(便 C2):接続を他へ渡さないので断りも写しも要らない
    {ok, St};
state_verdict([[StSetting, StSource, _], [Gucs, Adv, Hold, _Temp, Listen, Preps]], St)
  when is_binary(StSetting), is_binary(Gucs), is_binary(Preps) ->
    case {decode_state(Gucs, Preps), dleam_listen:decode(Listen)} of
        {_, error} ->
            state_unknown(<<"the answer could not be decoded">>);
        {error, _} ->
            state_unknown(<<"the answer could not be decoded">>);
        {{GucList0, PrepList}, {ok, Chans}} ->
            GucList = case StSource of
                          <<"session">> -> GucList0 ++ [{<<"statement_timeout">>, StSetting}];
                          _ -> GucList0 ++ kept_statement_timeout(St)
                      end,
            Enc = proplists:get_value(<<"client_encoding">>, GucList, <<"UTF8">>),
            if
                Adv =/= <<"0">> ->
                    {fatal, <<"0A000">>, <<"dleam: session-level advisory locks are not supported on pooled connections; "
                                           "use pg_advisory_xact_lock, or connect with the DDL role over TCP">>};
                Hold =/= <<"0">> ->
                    {fatal, <<"0A000">>, <<"dleam: cursors WITH HOLD do not survive the end of a transaction on pooled "
                                           "connections">>};
                length(PrepList) > ?MAX_SQL_PREPARED ->
                    {fatal, <<"0A000">>, <<"dleam: more than 16 SQL-level prepared statements are not supported on pooled "
                                           "connections; use protocol-level prepared statements">>};
                Enc =/= <<"UTF8">>, Enc =/= <<"UNICODE">> ->
                    {fatal, <<"0A000">>, <<"dleam: client_encoding other than UTF8 is not supported">>};
                true ->
                    case lists:all(fun single_prepare/1, PrepList) of
                        true ->
                            %% LISTEN の集まりは dleam_listen:tail/1 が置き直す(便 C3)
                            {ok, St#{gucs := GucList, sqlpreps := PrepList, listen_seen => Chans}};
                        false ->
                            %% Postgres は PREPARE を含む問いの全文を覚える。流し直すと同じ問いの他の文まで走るので断る
                            {fatal, <<"0A000">>, <<"dleam: SQL-level PREPARE sent together with other statements in one "
                                                   "query is not supported on pooled connections; send PREPARE on its own">>}
                    end
            end
    end;
state_verdict(Other, _St) ->
    %% 尾の状態の問いが答えなかった(誤り・締め切り・行が無い):断りの検査(advisory lock・WITH HOLD・LISTEN・PREPARE)も
    %% GUC の写しもできないので、session を FATAL で閉じる(fail-closed。便 C1r3、柏木 C1r2 ゲート 2 の P1-3)。
    %% 閉じるので log は session あたり 1 行
    state_unknown(iolist_to_binary(io_lib:format("~0p", [Other]))).

%% DDL の接続の取引の尾(便 D2b、柏木 gate2 P2):往復の頭は DDL の接続へ client の statement_timeout を入れない(85 秒のまま流す)ので、
%% この取引で client が SET しなければ源は startup で、上の写しから落ちる。前の取引までの session の SET の値を持ち越し、DML の接続へ
%% 返った次の取引で効かせる(head_packets の「client の statement_timeout は DML の接続へ返った次の取引から効く」)
kept_statement_timeout(#{lane := ddl, gucs := Gucs}) ->
    [KV || {<<"statement_timeout">>, _} = KV <- Gucs];
kept_statement_timeout(_) ->
    [].

state_unknown(Why) ->
    logger:warning("dleam: ws: the session state query did not answer (~ts); closing the session", [Why]),
    {fatal, <<"XX000">>, <<"dleam: could not check the session state after the transaction; the session is closed "
                           "(the transaction itself completed)">>}.

decode_state(Gucs, Preps) ->
    try {[{K, V} || [K, V] <- json:decode(Gucs), is_binary(K), is_binary(V), K =/= <<"statement_timeout">>],
         [P || P <- json:decode(Preps), is_binary(P)]}
    catch _:_ -> error
    end.

%% 流し直してよい PREPARE の全文:PREPARE で始まり、末尾のほかに `;` が無い(文字列の中の `;` も断る側に倒す)
single_prepare(Text) ->
    T = string:trim(Text, both, [$\s, $\t, $\n, $\r, $;]),
    case string:prefix(string:lowercase(T), <<"prepare">>) of
        nomatch -> false;
        _ -> binary:match(T, <<";">>) =:= nomatch
    end.

%% 尾の答えを読み、LISTEN の集まりが替わっていれば聞き役へ知らせる(便 C3)
tail_verdict(State, St) ->
    case state_verdict(State, St) of
        {ok, St1} -> dleam_listen:tail(St1);
        Other -> Other
    end.

%% 断り:取引は済んだので、留めた往復の終わりを捨て、接続を白紙に戻して返してから FATAL で閉じる
%% (DISCARD ALL が session の advisory lock を放すので、client が FATAL を受けた時には他の session が取れる)
state_refuse(Code, Message, St) ->
    St1 = release_lease(drop_held(St)),
    finish(fatal(St1, Code, Message)).


%% ---------------------------------------------------------------- backend の message

backend_bytes(Bin, #{bbuf := Buf} = St) ->
    backend_step(St#{bbuf := <<Buf/binary, Bin/binary>>}).

backend_step(#{bbuf := Buf} = St) ->
    case Buf of
        <<Type, Len:32, Rest/binary>> when byte_size(Rest) >= Len - 4 ->
            <<Body:(Len - 4)/binary, Rest2/binary>> = Rest,
            Whole = binary:part(Buf, 0, Len + 1),
            backend_message(Type, Body, Whole, St#{bbuf := Rest2});
        _ ->
            loop(St)
    end.

%% 核の往復の印(便 P5r、設計 light-first v1 3・5a):どの段(頭・往復・idle・確かめ・drain・前段の COMMIT・e2wait・移し)でも
%% いちばん前で拾って捨てる。client の byte にも、移しの照らしの hash(rt_hash)にも入れない
backend_message($S, <<"dleam.rt", 0, V/binary>>, _Whole, St) ->
    backend_step(rt_note(V, St));
%% Z ごとに、その直前に印が届いたかを見る(届かなければ、この借りの間 legacy。設計 3.4)
backend_message($Z, Body, Whole, #{rt_ok := true, rt_pend := Pend} = St) ->
    backend_dispatch($Z, Body, Whole, St#{rt_ok := Pend, rt_pend := false});
backend_message($Z, Body, Whole, St) ->
    backend_dispatch($Z, Body, Whole, St#{rt_pend := false});
backend_message(Type, Body, Whole, St) ->
    backend_dispatch(Type, Body, Whole, St).

%% 新しく借りた接続の往復の頭の応答(作り直し・統計の起点)は全部捨てる
backend_dispatch(Type, Body, _Whole, #{head := H} = St) when H > 0 ->
    head_message(Type, Body, St);
%% 借りた接続に届いた通知は捨てる。配りは聞き役(dleam_listen)だけが持つ(便 C3)
backend_dispatch($A, _Body, _Whole, St) ->
    backend_step(St);
%% 往復の外(idle)で届くのは ParameterStatus・NoticeResponse と、backend の終わりの FATAL
backend_dispatch($E, Body, Whole, #{bmode := idle} = St) ->
    Fields = error_fields(Body),
    St1 = out(St, Whole),
    case maps:get($V, Fields, maps:get($S, Fields, <<>>)) of
        S when S =:= <<"FATAL">>; S =:= <<"PANIC">> -> finish(St1#{close_reason := maps:get($C, Fields, <<"XX000">>)});
        _ -> backend_step(St1)
    end;
backend_dispatch(_, _, Whole, #{bmode := idle} = St) ->
    backend_step(out(St, Whole));
backend_dispatch(Type, Body, _Whole, #{bmode := check} = St) ->
    check_message(Type, Body, St);
backend_dispatch(Type, Body, _Whole, #{bmode := drain} = St) ->
    drain_message(Type, Body, St);
backend_dispatch($E, Body, Whole, #{bmode := rt, lane := dml} = St) ->
    %% DML の接続の核の E2(接続違い。見落とした DDL・普段の口の COPY):client へ送らず、取引を DDL の接続へ移す(便 D2b)
    case dleam_exec:is_ddl_join(pg_error_of(Body)) of
        true -> e2_caught(Whole, St);
        false -> rt_message($E, Body, Whole, rt_hash($E, Whole, St))
    end;
backend_dispatch($Z, <<Status>>, _Whole, #{bmode := rt, implicit_wrap := true, be := Sock} = St) when Status =/= $I ->
    %% 移した暗黙の取引の往復の終わり(照らしは済んだ):前段が置いた BEGIN を閉じる。T なら COMMIT、誤り(E)なら ROLLBACK。
    %% その応答を受けてから client へ ReadyForQuery I(柏木 gate2 P0-1)
    Sql = case Status of $T -> <<"COMMIT">>; _ -> <<"ROLLBACK">> end,
    ok = gen_tcp:send(Sock, [$Q, <<(byte_size(Sql) + 5):32>>, Sql, 0]),
    backend_step(St#{bmode := wrap_end, wrap_end => {Sql, false}});
backend_dispatch($Z, Body, Whole, #{bmode := rt, implicit_wrap := true} = St) ->
    %% client の文が往復の中で取引を閉じた(照らしの後に届いた拡張の問いの COMMIT など):前段の閉じは要らない
    backend_dispatch($Z, Body, Whole, maps:remove(implicit_wrap, St));
backend_dispatch(Type, Body, Whole, #{bmode := rt} = St) ->
    rt_message(Type, Body, Whole, rt_hash(Type, Whole, St));
backend_dispatch(Type, Body, Whole, #{bmode := wrap_end} = St) ->
    wrap_end_message(Type, Body, Whole, St);
backend_dispatch(Type, Body, _Whole, #{bmode := e2wait} = St) ->
    %% E2 の後の DML の接続の ReadyForQuery まで捨てる。来たら移す。その状態(I = 暗黙の取引、E = BEGIN の取引)を移せない時の返しに使う
    case Type of
        $Z -> move_start(St#{bmode := idle, pq := [], e2_status => binary:first(Body)}, maps:get(e2_partial, St));
        _ -> backend_step(St)
    end;
backend_dispatch(Type, Body, Whole, #{bmode := replay} = St) ->
    replay_message(Type, Body, Whole, St).

%% 前段の COMMIT・ROLLBACK の応答:CommandComplete は client へ送らず(文に数えない)、誤り(COMMIT の失敗)と NoticeResponse は
%% client へ。ReadyForQuery で往復を I で閉じる。COMMIT が通れば commit した往復として確かめへ(needs_check)
wrap_end_message($C, _Body, _Whole, #{wrap_end := {Sql, _}} = St) ->
    backend_step(St#{wrap_end := {Sql, true}});
wrap_end_message($Z, _Body, _Whole, #{wrap_end := {Sql, Done}, rt := Rt} = St) ->
    Rt1 = case Sql =:= <<"COMMIT">> andalso Done of
              true -> Rt#{commit := true, may_commit := true};
              false -> Rt
          end,
    rt_message($Z, <<$I>>, <<$Z, 5:32, $I>>, maps:without([implicit_wrap, wrap_end], St#{bmode := rt, rt := Rt1}));
wrap_end_message(Type, Body, Whole, St) ->
    rt_message(Type, Body, Whole, St).

rt_message($C, Body, Whole, St0) ->
    Tag = hd(binary:split(Body, <<0>>)),
    Commit = is_commit(Tag),
    MayCommit = Commit orelse may_commit(Tag),
    St1 = stmt_done(Tag, true, release_held(St0)),
    #{rt := Rt} = St1,
    St2 = St1#{rt := Rt#{ccs := maps:get(ccs, Rt) + 1, last_tag := Tag,
                         commit := maps:get(commit, Rt) orelse Commit,
                         may_commit := maps:get(may_commit, Rt) orelse MayCommit,
                         hold_all := maps:get(hold_all, Rt) orelse MayCommit,
                         began := maps:get(began, Rt) orelse Tag =:= <<"BEGIN">>}},
    backend_step(hold(Whole, St2));
rt_message($Z, <<Status>>, Whole, St) ->
    %% 拡張の問いの途中の誤りの後、Postgres は Sync まで捨てる(差し込んだ Parse の ParseComplete も来ない)
    end_round_trip(Status, hold(Whole, St#{pq := [], cq := []}));
rt_message($3, _Body, _Whole, #{cq := [true | Q]} = St) ->
    %% 差し込んだ Close の CloseComplete(便 P5r-b):client は送っていないので捨てる
    backend_step(St#{cq := Q});
rt_message($3, _Body, Whole, #{cq := [false | Q]} = St) ->
    pass(Whole, St#{cq := Q});
rt_message($1, _Body, Whole, #{pq := [true | Q]} = St) ->
    %% 差し込んだ Parse の ParseComplete:client は送っていないので捨てる
    _ = Whole,
    backend_step(St#{pq := Q});
rt_message($1, _Body, Whole, #{pq := [false | Q]} = St) ->
    pass(Whole, St#{pq := Q});
rt_message($E, Body, Whole, St0) ->
    Fields = error_fields(Body),
    Code = maps:get($C, Fields, <<"XX000">>),
    Severity = maps:get($V, Fields, maps:get($S, Fields, <<>>)),
    #{rt := Rt, txm := Txm} = St1 = stmt_done(Code, false, St0),
    Txm1 = case maps:get(first_error, Txm) of undefined -> Txm#{first_error := Code}; _ -> Txm end,
    St2 = St1#{txm := Txm1, rt := Rt#{read_only_error := maps:get(read_only_error, Rt) orelse Code =:= <<"25006">>}},
    case Severity of
        <<"FATAL">> ->
            case core_close(Code, Fields) andalso not may_have_committed(map_get(rt, St2)) of
                true ->
                    %% 核のメモリの断り・見張りの切り(53200、見張りの文の 57P01)・遊ぶ接続の閉じ(57P05)・DDL のための終わらせ
                    %% (53000、X8)で、この往復は何も commit していない(M6a):FATAL を client の session へそのまま返して閉じる
                    %% (client の driver が繋ぎ直す)。distrust は呼ばない(1 テナントの重さ・DDL で台の全部のプールを捨てない)。
                    %% 留めていた CommandComplete を先に送る
                    finish((send_now(Whole, St2))#{close_reason := Code});
                false ->
                    %% backend が閉じる。commit の手前か後か分からなければ 08007
                    backend_lost(St2, {Code, Fields})
            end;
        S when S =:= <<"FATAL">>; S =:= <<"PANIC">> ->
            %% backend が閉じる。commit の手前か後か分からなければ 08007
            backend_lost(St2);
        _ when Code =:= <<"57014">>, map_get(cancel_hit, map_get(rt, St2)) =/= false ->
            %% 前段の cancel(締め切り・WAL の上限)で文が止まった。同じ往復で前に COMMIT・CALL・DO を見ていれば、
            %% 止まったのはその後ろの文で、commit は済んでいる(柏木 P1-5)
            case map_get(may_commit, map_get(rt, St2)) of
                true -> finish(fatal(St2, <<"08007">>, committed_then_canceled(map_get(cancel_hit, map_get(rt, St2)))));
                %% 文が止まった:backend を閉じずに往復の終わりまで受け、切るまでの統計を読んでから上限で閉じる(便 f0 r3)
                false -> start_drain(cancel_limit(map_get(cancel_hit, map_get(rt, St2)), St2), St2)
            end;
        _ ->
            pass(Whole, St2)
    end;
rt_message($N, Body, Whole, #{rt := Rt} = St) ->
    Fields = error_fields(Body),
    Warn = maps:get($V, Fields, maps:get($S, Fields, <<>>)) =:= <<"WARNING">>
        andalso binary:match(maps:get($M, Fields, <<>>), <<"synchronous replication">>) =/= nomatch,
    pass(Whole, St#{rt := Rt#{sync_warning := maps:get(sync_warning, Rt) orelse Warn}});
rt_message($D, _Body, Whole, #{rt := Rt, conf := #{max_response_bytes := Max}} = St) ->
    N = byte_size(Whole) - 5,
    Bytes = maps:get(datarow_bytes, Rt) + N,
    St1 = St#{rt := Rt#{datarow_bytes := Bytes, stmt_rows := maps:get(stmt_rows, Rt) + 1,
                        stmt_dr := maps:get(stmt_dr, Rt) + N}},
    case Bytes > Max of
        true ->
            send_cancel(St1),
            Limit = {<<"54000">>, <<"response_bytes">>,
                     iolist_to_binary(["dleam: response exceeded ", integer_to_binary(Max),
                                       " bytes of DataRow in one round trip"])},
            case map_get(sent_end, map_get(rt, St1)) of
                %% client が往復の終わり(Sync・Query)を送った:cancel の後も backend を閉じずに往復の終わりまで受け
                %% (この行から先は client へ送らない)、切るまでの統計を読んでから上限で閉じる(便 f0 r3)
                true -> start_drain(Limit, St1);
                %% まだ送っていない:backend は文の誤りの後 Sync まで黙る。前段が Sync を足すと、cancel と競って文が
                %% 済んでいた場合に暗黙の取引を commit しうるので足さない。統計は読まずに閉じる(DU は最小の 1)
                false -> finish(limit_fatal(St1, element(1, Limit), element(2, Limit), element(3, Limit)))
            end;
        false ->
            pass(Whole, St1)
    end;
rt_message($G, _Body, Whole, #{rt := Rt} = St) when map_get(lease, St) =:= hold; map_get(lane, St) =:= ddl ->
    %% DDL の role の TCP の session と DDL の接続(便 D2b:普段の口の COPY は E2 で DDL の接続へ移る)の COPY FROM STDIN(便 C2):
    %% 以後の client の CopyData を通す
    St1 = send_now(Whole, St#{rt := Rt#{copy_in => true, sent_end := false}}),
    _ = maps:get(bbuf, St1) =:= <<>> orelse (self() ! {tcp, maps:get(be, St1), <<>>}),
    client_messages(St1);
rt_message($H, _Body, Whole, St) when map_get(lease, St) =:= hold; map_get(lane, St) =:= ddl ->
    %% COPY TO STDOUT(便 C2):CopyData は DataRow の byte の上限を掛けずに流す(backend は active once のまま)
    pass(Whole, St);
rt_message(T, _Body, _Whole, St) when T =:= $G; T =:= $H; T =:= $W ->
    %% COPY:FATAL で閉じる(取引は backend を閉じて流れる)
    finish(fatal(St, <<"0A000">>, <<"COPY is not supported over the interactive interface">>));
rt_message(_, _Body, Whole, St) ->
    pass(Whole, St).

%% COMMIT の後ろは ReadyForQuery まで全部留める。それ以外は留めていた CommandComplete を先に送ってから送る
pass(Whole, #{rt := #{hold_all := true}} = St) -> backend_step(hold(Whole, St));
pass(Whole, St) -> backend_step(send_now(Whole, St)).

%% held は逆順に積む(++ で末尾に足すと、留めた message の数の 2 乗になる。柏木 P1-6)
hold(Whole, #{rt := Rt} = St) -> St#{rt := Rt#{held := [Whole | maps:get(held, Rt)]}}.

release_held(#{rt := #{hold_all := true}} = St) -> St;
release_held(#{rt := #{held := []}} = St) -> St;
release_held(#{rt := #{held := Held} = Rt} = St) ->
    count_sent(iolist_size(Held), out(St#{rt := Rt#{held := []}}, lists:reverse(Held))).

send_now(Whole, St) -> count_sent(byte_size(Whole), out(release_held(St), Whole)).

count_sent(N, #{rt := #{} = Rt} = St) ->
    St#{rt := Rt#{sent_bytes := maps:get(sent_bytes, Rt) + N, stmt_bytes := maps:get(stmt_bytes, Rt) + N}};
count_sent(_, St) -> St.

is_commit(<<"COMMIT", _/binary>>) -> true;
is_commit(_) -> false.

%% procedure と DO の中の COMMIT(取引の外で呼ばれたとき)。tag からは中で commit したかは分からないので、commit しうる印に
%% する(柏木 P0)。取引の中で呼ばれた CALL・DO は commit できないが、確かめを 1 回足すだけで壊さない
may_commit(<<"CALL">>) -> true;
may_commit(<<"DO">>) -> true;
may_commit(_) -> false.

%% 文 1 つ分の計量(meter.statement)
stmt_done(TagOrCode, Ok, #{rt := Rt, txm := Txm} = St) ->
    Ix = maps:get(nstmts, Txm),
    Command = case Ok of
                  true -> hd(binary:split(TagOrCode, <<" ">>));
                  false -> <<"ERROR">>
              end,
    S = #{ix => Ix, command => Command, ok => Ok, rows => maps:get(stmt_rows, Rt),
          bytes => maps:get(stmt_dr, Rt), json_bytes => maps:get(stmt_bytes, Rt),
          us => max(0, now_us() - maps:get(stmt_t0, Rt))},
    St#{txm := Txm#{stmts := [S | maps:get(stmts, Txm)], nstmts := Ix + 1},
        rt := Rt#{stmt_t0 := now_us(), stmt_bytes := 0, stmt_rows := 0, stmt_dr := 0}}.

%% ---------------------------------------------------------------- 核の往復の印(便 P5r、設計 light-first v1 3・5a・5b)
%% opt-in(startup の `_dleam.rt=1`、rt_opt_in/1)した接続に、核は ReadyForQuery の直前に毎回ちょうど 1 本 ParameterStatus `dleam.rt` を送る。
%% 値は `1,<seq>,<state>,<wal_records>,<wal_bytes>,<wal_fpi>,<pages>,<cpu_ns>,<sync>`(累計は接続の初めから。前段は 2 つの Z の差だけ使う)。
%% - 拾う:backend の message のいちばん前(backend_message/4)と同期の読み(sync_rows・sync_status・discard_wait)。client へも rt_hash へも入れない
%% - 続き:借りの間、Z ごとに印が届き seq が +1 で続く間だけ印で決める(rt_ok)。印が無い・版が違う・seq が飛んだら、その借りの間は
%%   今の問いを全部送る(legacy、設計 3.4)。印の来ない核(古い版)は池が起点の印を持たないので初めから legacy
%% - 起点:池の接続は返した時の最後の印(開いた接続は startup の Z の印)を持つ。頭に入れ直す物があれば頭の最後の Z の印(rt_head_base/1)
%% - 尾(rt_tail/1):取引の wal_records の差 > 0 で commit を確かめる往復は、印の sync で同期を見る(今の Q1 と同じ 08007)。Q1・統計の問いは
%%   送らない。25006 を見た往復は書ける primary の問い、状態の digest が rt_dref と違えば状態の問いだけ。DU・CPU は印の差(rt_du/2)

%% #{seq, state, wr, wb, fpi, pages, cpu, sync} | bad(読めない・版が違う)| undefined(無い)
parse_rt(V) when is_binary(V) ->
    [T | _] = binary:split(V, <<0>>),
    case binary:split(T, <<",">>, [global]) of
        [<<"1">>, Seq, State, Wr, Wb, Fpi, Pages, Cpu, Sync] ->
            case byte_size(State) =:= 16 andalso hex16(State) andalso lists:member(Sync, [<<"00">>, <<"01">>, <<"10">>, <<"11">>])
                andalso lists:all(fun decimal/1, [Seq, Wr, Wb, Fpi, Pages, Cpu]) of
                true ->
                    [Q, A, B, F, P, C] = [binary_to_integer(X) || X <- [Seq, Wr, Wb, Fpi, Pages, Cpu]],
                    #{seq => Q, state => State, wr => A, wb => B, fpi => F, pages => P, cpu => C, sync => Sync};
                false ->
                    bad
            end;
        _ ->
            bad
    end;
parse_rt(_) ->
    undefined.

hex16(B) -> lists:all(fun(X) -> (X >= $0 andalso X =< $9) orelse (X >= $a andalso X =< $f) end, binary_to_list(B)).

decimal(<<>>) -> false;
decimal(B) when byte_size(B) > 20 -> false;
decimal(B) -> lists:all(fun(X) -> X >= $0 andalso X =< $9 end, binary_to_list(B)).

%% 往復の間に受けた印:前の印の seq +1 でなければ、この借りの間 legacy
rt_note(V, #{rt_ok := Ok, rt_last := Last} = St) ->
    case parse_rt(V) of
        #{seq := S} = M ->
            Cont = case Last of #{seq := S0} -> S =:= S0 + 1; _ -> false end,
            St#{rt_ok := Ok andalso Cont, rt_last := M, rt_pend := true};
        _ ->
            St#{rt_ok := false, rt_last := undefined, rt_pend := true}
    end.

%% 認証の backend(池へ入れる。session のプロセスの中だけで使う):startup の Z の印から、同期の問いの印で置き直す
rt_auth_put(V) ->
    put(dleam_rt_auth, case parse_rt(V) of #{} = M -> M; _ -> bad end).

rt_sync_seen(V) ->
    case get(dleam_rt_auth) of
        undefined -> ok;
        Prev ->
            New = case {Prev, parse_rt(V)} of
                      {#{seq := S0}, #{seq := S} = M} when S =:= S0 + 1 -> M;
                      _ -> bad
                  end,
            put(dleam_rt_auth, New)
    end.

rt_auth_take() ->
    case erase(dleam_rt_auth) of #{} = M -> M; _ -> undefined end.

%% 印で決めてよいか:この借りの印が続き、起点が在る
rt_live(#{rt_ok := true, rt_last := #{}, rt_mark := #{}}) -> true;
rt_live(_) -> false.

%% 起点 B から M までの累計の差。減った欄が在れば bad
rt_delta(#{wr := Wr0, wb := Wb0, fpi := F0, pages := P0, cpu := C0}, #{wr := Wr, wb := Wb, fpi := F, pages := P, cpu := C})
  when Wr >= Wr0, Wb >= Wb0, F >= F0, P >= P0, C >= C0 ->
    #{wr => Wr - Wr0, wb => Wb - Wb0, fpi => F - F0, pages => P - P0, cpu => C - C0};
rt_delta(_, _) ->
    bad.

%% 頭の終わり(または頭を送らなかった借り):今の印を取引の差の起点に、digest を尾で比べる起点に
rt_head_base(#{rt_ok := true, rt_last := #{state := D, cpu := C} = M} = St) ->
    Txm = case maps:get(txm, St) of #{} = T -> T#{cpu0 := C}; T -> T end,
    St#{rt_mark := M, rt_dref := D, rt_dhead := case maps:get(rt_dhead, St) of undefined -> D; H -> H end,
        cpu_prev := C, cpu_last := C, txm := Txm};
rt_head_base(St) ->
    St.

%% 尾の状態の問いの Z の印で、比べる digest と差の起点を置き直す(状態の問いの中の set_config(…, true) は取引の終わりで戻るので
%% digest は替わらない。問いの分の頁・CPU は次の取引に付けない)
rt_resync(#{rt_ok := true, rt_last := #{state := D, cpu := C} = M} = St) ->
    St#{rt_dref := D, rt_mark := M, cpu_last := C};
rt_resync(St) ->
    St.

%% 取引の DU と CPU を、起点(rt_mark)から End までの印の差で置く。起点は End へ進める
rt_du(End, #{rt_mark := B, txm := Txm} = St) ->
    case rt_delta(B, End) of
        #{pages := P, wb := W, fpi := F} ->
            St#{rt_mark := End, stats_prev := undefined, cpu_last := maps:get(cpu, End),
                txm := Txm#{pages := P, wal_bytes := W, wal_fpi := F, cpu0 := maps:get(cpu, B), cpu_end => maps:get(cpu, End)}};
        bad ->
            St
    end.

%% 同期の確かめ(今の Q1 の判定と同じ 08007):ok | {unknown, Reason} | {distrust, Reason}
rt_sync_verdict(_, #{sync_warning := true}) ->
    {unknown, <<"the commit's wait for the synchronous standby was canceled; "
                "it is committed locally but may not be on the standby">>};
rt_sync_verdict(<<$0, _>>, _) ->
    {distrust, <<"synchronous_standby_names is empty after the commit; "
                 "it is committed locally but may not be on the standby">>};
rt_sync_verdict(<<_, $0>>, _) ->
    {unknown, <<"synchronous_commit was lowered in this session; the commit may not be on the standby">>};
rt_sync_verdict(<<"11">>, _) ->
    ok;
rt_sync_verdict(_, _) ->
    {unknown, <<"could not confirm synchronous_standby_names after the commit">>}.

%% idle に戻った往復の尾を印で決める
rt_tail(#{rt := Rt, rt_last := M, rt_mark := B} = St0) ->
    case rt_delta(B, M) of
        bad ->
            legacy_end($I, St0#{rt_ok := false});
        #{wr := Wr} ->
            St = rt_du(M, St0),
            %% commit しえた往復 = WAL の record を挿し、tag からも commit が無いと言えない(締め切りの 08007 もこれで決める)
            Wrote = Wr > 0 andalso needs_check(Rt),
            Sync = case Wrote of
                       true -> rt_sync_verdict(maps:get(sync, M), Rt);
                       false -> ok
                   end,
            case Sync of
                {distrust, Reason} ->
                    dleam_probe:distrust(<<"ws: synchronous_standby_names is empty after the commit">>),
                    finish(fatal(St, <<"08007">>, Reason));
                {unknown, Reason} ->
                    finish(fatal(St, <<"08007">>, Reason));
                ok ->
                    W = maps:get(read_only_error, Rt),
                    S = maps:get(state, M) =/= maps:get(rt_dref, St),
                    case W orelse S of
                        false -> deliver($I, St);
                        true -> send_check(St, {rt, W, S, Wrote})
                    end
            end
    end.

%% 頭に入れる物(DISCARD ALL なしで返す接続の持ち物と比べる):GUC の列・SQL の PREPARE・LISTEN の下塗り
head_list(Gucs, St) ->
    {Gucs, maps:get(sqlpreps, St), dleam_listen:base_coat(St)}.

%% 返す時(deliver の I):DISCARD ALL なしで返してよければ持ち物、だめなら undefined。印が続き、DML の接続で、最後の Z の digest が
%% 頭の後の digest と同じで、LISTEN していない(遊ぶ接続に通知が届くと接続のプロセスが閉じる)時だけ
rt_own(#{rt_ok := true, lane := dml, rt_last := #{state := D}, rt_dhead := D, head_list := {_, _, <<>>} = L,
         id := Id, conn_preps := C, preps := P}) ->
    Reg = maps:fold(fun(Name, true, Acc) when is_map_key(Name, P) -> Acc#{Name => prep_hash(maps:get(Name, P))};
                       (Name, H, Acc) when is_binary(H) -> Acc#{Name => H};
                       (_, _, Acc) -> Acc
                    end, #{}, C),
    #{owner => Id, list => L, dhead => D, preps => Reg};
rt_own(_) ->
    undefined.

%% 借りた接続の持ち物で頭を省いてよいか:持ち主が自分、入れる物が同じ、digest が返した時のまま、帳簿の名が全部この session の
%% 名前付きの文に在る(在らない名は client から見えてはいけない文なので、DISCARD ALL で消す)
rt_keep_match(#{owner := O, list := L, dhead := D, preps := Reg},
              #{rt_ok := true, rt_last := #{state := D}, id := O, head_list := L, preps := Preps}) ->
    lists:all(fun(N) -> is_map_key(N, Preps) end, maps:keys(Reg));
rt_keep_match(_, _) ->
    false.

%% ---------------------------------------------------------------- 往復の終わり

end_round_trip(Status, #{rt := Rt} = St) ->
    #{commit := Commit} = Rt,
    case Commit andalso Status =/= $I of
        true ->
            %% COMMIT AND CHAIN・1 つの問いで commit してから BEGIN:確かめの問いが client の次の取引の中で走るので確かめられない
            finish(fatal(St, <<"08007">>, <<"dleam: a commit followed by a new transaction in the same round trip "
                                            "(COMMIT AND CHAIN) cannot be confirmed on the standby; "
                                            "it is committed locally but may not be on the standby">>));
        false when Status =:= $I ->
            %% 印の続いている借り(便 P5r-a):印の差で尾を決める。続いていなければ今のとおり(legacy)
            case rt_live(St) of
                true -> rt_tail(St);
                false -> legacy_end(Status, St)
            end;
        false ->
            legacy_end(Status, St)
    end.

legacy_end(Status, #{rt := Rt} = St) ->
    case Status =:= $I andalso needs_check(Rt) of
        true -> send_check(St, full);
        %% 確かめの要らない取引の終わりも、DU の元(ページ・WAL)は読む(便 f0)。ただし client が Execute も
        %% Query も送らなかった往復(Parse・Describe・Sync だけ)は読まない:統計の問いは simple Query で、名の
        %% 無い文を消す(lib/pq の引数つきの問いは Parse("")+Sync の後に Bind("")+Execute+Sync。柏木 f0 gate2)。
        %% その往復の parse の分のページは次の取引の差に入る(同じ session)
        false when Status =:= $I, map_get(ran, Rt) -> send_check(St, stats);
        false ->
            maps:get(read_only_error, Rt) andalso dleam_probe:probe_now(),
            deliver(Status, St)
    end.

%% idle に戻った往復で確かめを飛ばしてよいのは、何も commit していないと tag から言えるときだけ(柏木 P0):
%% - COMMIT・CALL・DO の tag を見た往復は、最後の tag に関わらず確かめる(`begin; insert; commit; rollback` の最後の
%%   ROLLBACK は「取引が無い」の WARNING で済み、前の commit を戻さない)
%% - 壊れた取引(E)から始まった往復は、ROLLBACK 1 つだけのとき飛ばす(`rollback; insert` の INSERT は取引の外で commit する)
%% - それ以外の往復は、CommandComplete が無いか、最後が ROLLBACK のとき飛ばす(その ROLLBACK がそこまでを戻す)
needs_check(#{may_commit := true}) -> true;
needs_check(#{ccs := 0}) -> false;
needs_check(#{start_tx := $E, ccs := 1, last_tag := <<"ROLLBACK">>}) -> false;
needs_check(#{start_tx := $E}) -> true;
needs_check(#{last_tag := <<"ROLLBACK">>}) -> false;
needs_check(_) -> true.

%% 確かめの問い(HTTP の口の COMMIT の後と同じ 2 つ)を 1 回の送信で並べる。25006 を見た往復では書ける primary かも問う。
%% Mode = stats:確かめの要らない取引の終わり(読みだけ・ROLLBACK)。統計を書き切らせて読むだけ(便 f0。DU の元)
%% Mode = {rt, Writable, State, Wrote}:印で決めた尾(便 P5r-a)。25006 を見た往復の書ける primary の問いと、状態が替わった往復の
%% 状態の問いだけ(同期は印の sync で見た。統計の問いは送らない)。Wrote = 取引が WAL の record を挿し、tag から commit が無いと言えない(締め切りの扱い。false なら
%% commit は無いので、締め切りは client を待つ間と同じ。読みだけの取引の hint の FPI や ROLLBACK の WAL で 08007 にしない)
send_check(#{be := Sock, engine := Engine} = St, {rt, W, S, _Wrote} = Mode) ->
    Qs = [dleam_exec:writable_query() || W] ++ [state_query(Engine) || S],
    set_phase(committing),
    ok = gen_tcp:send(Sock, [[$Q, <<(byte_size(Q) + 5):32>>, Q, 0] || Q <- Qs]),
    backend_step(St#{bmode := check, conn_preps := maps:remove(<<>>, maps:get(conn_preps, St)),
                     check => #{want => length(Qs), got => 0, rows => [], cur => [], err => [], mode => Mode}});
send_check(#{be := Sock, rt := Rt, engine := Engine} = St, Mode) ->
    Q1 = case Mode of
             full -> <<"select pg_catalog.current_setting('synchronous_standby_names'), "
                       "pg_catalog.current_setting('synchronous_commit'), pg_catalog.pg_stat_force_next_flush()">>;
             stats -> <<"select pg_catalog.pg_stat_force_next_flush()">>
         end,
    Q2 = dleam_pg_text:wal_stats_query(Engine),
    Qs = [Q1, Q2] ++ case Mode =:= full andalso maps:get(read_only_error, Rt) of
                         true -> [dleam_exec:writable_query()];
                         false -> []
                     end
        %% 尾の状態の問い(便 C1、設計 1.3 節):session の GUC・advisory lock・WITH HOLD・一時表・LISTEN・SQL の PREPARE
        ++ [state_query(Engine)],
    set_phase(committing),
    ok = gen_tcp:send(Sock, [[$Q, <<(byte_size(Q) + 5):32>>, Q, 0] || Q <- Qs]),
    %% 尾の simple Query は名の無い文を消す(次の Bind("") は差し込みで通す)
    backend_step(St#{bmode := check, conn_preps := maps:remove(<<>>, maps:get(conn_preps, St)),
                     check => #{want => length(Qs), got => 0, rows => [], cur => [], err => [], mode => Mode}}).

check_message($D, <<_:16, Cells/binary>>, #{check := C} = St) ->
    backend_step(St#{check := C#{cur := [cells(Cells) | maps:get(cur, C)]}});
check_message($E, Body, #{check := C} = St) ->
    Fields = error_fields(Body),
    Code = maps:get($C, Fields, <<"XX000">>),
    case maps:get($V, Fields, maps:get($S, Fields, <<>>)) =:= <<"FATAL">> andalso core_close(Code, Fields) of
        %% 確かめの間に核のメモリの切り・遊ぶ接続の閉じで backend が閉じる(M6a):commit は済んだかもしれないので 08007、distrust は呼ばない
        true -> backend_lost(St, {Code, Fields});
        false -> backend_step(St#{check := C#{err := [{maps:get(got, C), Fields} | maps:get(err, C)]}})
    end;
check_message($N, Body, #{rt := Rt} = St) ->
    Fields = error_fields(Body),
    Warn = binary:match(maps:get($M, Fields, <<>>), <<"synchronous replication">>) =/= nomatch,
    backend_step(St#{rt := Rt#{sync_warning := maps:get(sync_warning, Rt) orelse Warn}});
check_message($Z, _, #{check := #{got := Got, want := Want, rows := Rows, cur := Cur} = C} = St) ->
    C1 = C#{got := Got + 1, rows := Rows ++ [lists:reverse(Cur)], cur := []},
    case Got + 1 of
        Want -> checked(St#{check := C1});
        _ -> backend_step(St#{check := C1})
    end;
check_message(_, _, St) ->
    backend_step(St).

%% 印で決めた尾(便 P5r-a)の答え:書ける primary の問い(W)の後に状態の問い(S)
checked(#{check := #{mode := {rt, W, S, _}, rows := Rows}} = St) ->
    {WRows, SRows} = lists:split(case W of true -> 1; false -> 0 end, Rows),
    St1 = St#{bmode := rt},
    Writable = case WRows of
                   [] -> true;
                   [[[<<"false">>, N]]] when N =/= <<>> -> true;
                   _ -> false
               end,
    case {Writable, S, SRows} of
        {false, _, _} ->
            dleam_probe:probe_now(),
            finish(fatal(St1, <<"57P01">>, <<"terminating connection because the node is no longer a writable primary">>));
        {true, false, _} ->
            deliver($I, St1);
        {true, true, [State]} ->
            case tail_verdict(State, St1) of
                {ok, St2} -> deliver($I, rt_resync(St2));
                {fatal, Code, Message} -> state_refuse(Code, Message, St1)
            end
    end;
%% 尾の状態の答え(最後の問い)を外してから、今の確かめ(同期・統計・書ける primary)を読む
checked(#{check := #{rows := Rows0} = C} = St) when not is_map_key(state, C) ->
    {Rows, [State]} = lists:split(length(Rows0) - 1, Rows0),
    checked(St#{check := C#{rows := Rows, state => State}});
checked(#{check := #{mode := stats, rows := Rows, state := State}} = St) ->
    St1 = (note_stats(Rows, St))#{bmode := rt},
    case tail_verdict(State, St1) of
        {ok, St2} -> deliver($I, St2);
        {fatal, Code, Message} -> state_refuse(Code, Message, St1)
    end;
checked(#{check := #{rows := Rows, err := Errs, state := State}, rt := Rt} = St) ->
    FirstErr = [E || {0, E} <- Errs],
    Verdict =
        case {FirstErr, Rows} of
            {[_ | _], _} -> {unknown, <<"could not confirm synchronous_standby_names after the commit">>};
            _ when map_get(sync_warning, Rt) ->
                {unknown, <<"the commit's wait for the synchronous standby was canceled; "
                            "it is committed locally but may not be on the standby">>};
            {[], [[[Names, SyncCommit, _]] | _]} ->
                case {string:trim(Names), lists:member(SyncCommit, [<<"on">>, <<"remote_apply">>])} of
                    {<<>>, _} ->
                        dleam_probe:distrust(<<"ws: synchronous_standby_names is empty after the commit">>),
                        {unknown, <<"synchronous_standby_names is empty after the commit; "
                                    "it is committed locally but may not be on the standby">>};
                    {_, false} ->
                        {unknown, <<"synchronous_commit was lowered in this session (", SyncCommit/binary,
                                    "); the commit may not be on the standby">>};
                    _ -> ok
                end;
            _ -> {unknown, <<"could not confirm synchronous_standby_names after the commit">>}
        end,
    St1 = note_stats(Rows, St),
    Writable = case Rows of
                   [_, _, [[<<"false">>, N]]] when N =/= <<>> -> true;
                   [_, _, _] -> false;
                   _ -> true
               end,
    case Verdict of
        {unknown, Reason} ->
            finish(fatal(St1#{bmode := rt}, <<"08007">>, Reason));
        ok when not Writable ->
            dleam_probe:probe_now(),
            finish(fatal(St1#{bmode := rt}, <<"57P01">>, <<"terminating connection because the node is no longer "
                                                         "a writable primary">>));
        ok ->
            case tail_verdict(State, St1#{bmode := rt}) of
                {ok, St2} -> deliver($I, St2);
                {fatal, Code, Message} -> state_refuse(Code, Message, St1#{bmode := rt})
            end
    end.

%% 取引の終わりの統計(確かめの 2 つ目の問い)と起点の差を、取引の WAL・FPI の件数・ページに置く。読めなかった・起点が
%% 無い・減ったときは 3 つとも置かず(DU は最小の側)、起点も捨てる(次の取引も数えない。誤った起点で他の取引の分を
%% 足すより、少なく数える)
note_stats(Rows, #{stats_prev := Prev, txm := Txm} = St) ->
    Now = case Rows of
              [_, [Cells] | _] -> stats_cells(Cells);
              _ -> undefined
          end,
    %% 核の台:取引の終わりの統計の 4 列目が、この取引の終わりの backend の CPU(cpu_end。finish_tx が差を取る)
    CpuEnd = case Now of {_, _, _, C} -> C; _ -> undefined end,
    St1 = case is_integer(CpuEnd) of
              true -> St#{cpu_last := CpuEnd};
              false -> St
          end,
    case dleam_pg_text:stats_delta(Prev, Now) of
        #{pages := undefined} ->
            St1#{stats_prev := Now, txm := Txm#{cpu_end => CpuEnd}};
        #{wal_bytes := W, wal_fpi := F, pages := P} ->
            St1#{stats_prev := Now, txm := Txm#{wal_bytes := W, wal_fpi := F, pages := P, cpu_end => CpuEnd}}
    end.

%% 留めていたものを送り、往復を閉じる。取引が閉じたら(I)枠を返して記録する
deliver(Status, #{rt := Rt0, conf := Conf} = St00) ->
    #{rt := Rt} = St0 = note_round_trip(Status, St00#{rt := Rt0}),
    Held = maps:get(held, Rt),
    St1 = count_sent(iolist_size(Held), out(St0#{rt := Rt#{held := []}}, lists:reverse(Held))),
    #{rt := Rt1, txm := Txm} = St1,
    set_phase(done),
    Status =:= $I andalso dleam_guard:unwatch(maps:get(be_pid, St1), maps:get(database, St1), undefined,
                                              maps:get(guarded, St1)),
    Exec = maps:get(exec_us, Txm) + max(0, now_us() - maps:get(t0, Rt1)),
    Txm1 = Txm#{exec_us := Exec, response_bytes := maps:get(response_bytes, Txm) + maps:get(sent_bytes, Rt1),
                datarow_bytes := maps:get(datarow_bytes, Txm) + maps:get(datarow_bytes, Rt1),
                request_bytes := maps:get(request_bytes, Txm) + maps:get(req_bytes, Rt1),
                interactive := maps:get(interactive, Txm) orelse maps:get(began, Rt1) orelse Status =/= $I,
                idle_from := now_us()},
    St2 = cancel_timer(deadline_grace, St1#{rt := undefined, bmode := idle, tx := Status, txm := Txm1}),
    St3 = case Status of
              $I ->
                  St = finish_tx(cancel_timer(deadline, St2), tx_result(Txm1), <<>>, <<>>),
                  set_timer(session_idle, maps:get(session_idle_ms, Conf), St#{txm := undefined, slot := undefined});
              _ ->
                  set_timer(idle_in_tx, maps:get(idle_in_tx_ms, Conf), St2)
          end,
    %% 締め切りの cancel と競って往復が済んだ:済んだ往復の結果は送ったが、cancel を送った backend は使わない
    %% (遅れて届いた cancel が次の文を止めないように)。取引がまだ開いていれば上限の行になる
    case {maps:get(cancel_hit, Rt1), Status} of
        {false, _} -> ok;
        {Hit, $I} ->
            %% 取引は済んだ(結果は送った)。cancel を送った backend は使わないので session だけ閉じる
            finish(limit_fatal(St3, cancel_code(Hit), atom_to_binary(Hit),
                               <<"terminating connection: the transaction completed while the front was canceling it "
                                 "(transaction deadline or WAL limit); the canceled backend is not reused">>));
        {Hit, _} -> finish(cancel_fatal(Hit, St3))
    end,
    %% I に戻り、cbuf に次の完全な message が無ければ核の接続を返す(便 C1、設計 1.2 節)。次が届いていれば
    %% (pipeline・続けて打つ client)持ったまま次の往復に使う ── 後始末も作り直しも要らない
    St4 = case Status =:= $I andalso not next_message_ready(maps:get(cbuf, St3)) of
              true -> release_lease(St3, keep);
              false -> St3
          end,
    %% I に戻ったら、往復の間に聞き役から届いて溜めた通知を送る(便 C3。取引の間には割り込まない)
    St5 = case dleam_listen:flush(St4) of
              {loop, S5} -> S5;
              {finish, S5} -> finish(S5)
          end,
    %% 往復の間に溜まった client の message と backend の通知を続けて処理する
    case maps:get(bbuf, St5) of
        <<>> -> client_messages(St5);
        _ -> self() ! {tcp, maps:get(be, St5), <<>>}, client_messages(St5)
    end.

tx_result(#{first_error := undefined}) -> {<<"ok">>, <<>>};
tx_result(#{first_error := Code}) -> {<<"pg_error">>, Code}.

%% ---------------------------------------------------------------- 時間の上限

timer_fired(auth, St) ->
    finish(fatal(St, <<"08006">>, <<"canceling authentication due to timeout">>));
timer_fired(session_idle, St) ->
    finish(fatal(St, <<"57P05">>, <<"terminating connection due to idle-session timeout">>));
timer_fired(repl_idle, St) ->
    finish(fatal(St, <<"57P05">>, <<"terminating connection due to idle replication session timeout "
                                    "(limits.repl_idle_ms)">>));
timer_fired(idle_in_tx, St) ->
    finish(limit_fatal(St, <<"25P03">>, <<"idle_in_transaction">>,
                       <<"terminating connection due to idle-in-transaction timeout">>));
timer_fired(deadline, #{bmode := check, check := #{mode := M}} = St) when M =:= stats; element(4, M) =:= false ->
    %% 確かめの要らない取引の終わりに統計を読んでいる間、または印で決めた尾で commit の無い往復の問いを待つ間(便 P5r)。
    %% commit は無い。締め切りは client を待つ間と同じ扱い
    finish(deadline_fatal(St));
timer_fired(deadline, #{bmode := check} = St) ->
    finish(fatal(St, <<"08007">>, <<"the commit did not return before the transaction deadline (waiting for the "
                                    "synchronous standby); it may be committed locally but is not confirmed on the standby">>));
timer_fired(deadline, #{bmode := wrap_end, wrap_end := {<<"COMMIT">>, _}} = St) ->
    %% 移した暗黙の取引の前段の COMMIT が返らない(同期の受け手を待っている):commit の手前か後か分からない(便 D2b)
    finish(fatal(St, <<"08007">>, <<"the commit did not return before the transaction deadline (waiting for the "
                                    "synchronous standby); it may be committed locally but is not confirmed on the standby">>));
timer_fired(deadline, #{rt := #{} = Rt, bmode := rt} = St) ->
    limit_cancel(deadline, Rt, St);
timer_fired(deadline, St) ->
    %% 取引の中で client が黙っている間に締め切りが来た(commit はまだ)
    finish(deadline_fatal(St));
timer_fired(drain, St) ->
    %% 上限で切った後、往復の終わりと統計を上限の時間の内に受け切れなかった(backend が止まった・網が切れた):統計は読まずに閉じる
    drain_gave_up(St);
timer_fired(deadline_grace, St) ->
    finish(fatal(St, <<"08007">>, <<"the round trip was canceled (transaction deadline or WAL limit) and did not "
                                    "stop; it may be committed locally but is not confirmed on the standby">>));
timer_fired(_, St) ->
    loop(St).

%% 往復の途中で前段が止める(締め切り・1 取引の WAL の上限)。SQL を読まないので、文が走っているのか、commit が同期の
%% 受け手を待っているのか分からない。
%% - 同じ往復で COMMIT・CALL・DO を見た:commit は済んでいる → 08007
%% - client がまだ往復の終わり(Sync)を送っていない:backend は client の続きを待っている → 上限(57014 / 54000)
%% - それ以外:cancel を送って返事を待つ ── ERROR 57014 なら文が止まった(commit していない)ので上限、同期の待ちが
%%   解かれた WARNING なら往復の終わりの確かめが 08007 にする。deadline_grace の内に返事が無ければ 08007。
%%   cancel と競って往復が済めば、結果を送ってから上限で閉じる(cancel を送った backend は使い回さない)
limit_cancel(Hit, #{may_commit := true}, St) ->
    send_cancel(St),
    finish(fatal(St, <<"08007">>, committed_then_canceled(Hit)));
limit_cancel(Hit, #{sent_end := false}, St) ->
    send_cancel(St),
    finish(cancel_fatal(Hit, St));
limit_cancel(Hit, Rt, St) ->
    send_cancel(St),
    loop(set_timer(deadline_grace, 1000, St#{rt := Rt#{cancel_hit := Hit}})).

committed_then_canceled(deadline) ->
    <<"the commit did not return before the transaction deadline; "
      "it may be committed locally but is not confirmed on the standby">>;
committed_then_canceled(wal_bytes) ->
    <<"the round trip exceeded the WAL limit after a commit; "
      "it may be committed locally but is not confirmed on the standby">>.

cancel_code(deadline) -> <<"57014">>;
cancel_code(wal_bytes) -> <<"54000">>.

cancel_fatal(deadline, St) -> deadline_fatal(St);
cancel_fatal(wal_bytes, St) -> wal_fatal(St).

%% cancel_fatal と同じ上限の {Code, Hit, Message}(drain の後に閉じる)
cancel_limit(deadline, St) ->
    {<<"57014">>, <<"deadline">>,
     iolist_to_binary(["canceling transaction due to transaction deadline (",
                       integer_to_binary(tx_deadline_ms(St)), " ms)"])};
cancel_limit(wal_bytes, #{conf := Conf}) ->
    {<<"54000">>, <<"wal_bytes">>,
     iolist_to_binary(["dleam: transaction generated more than ", integer_to_binary(maps:get(max_wal_bytes, Conf)),
                       " bytes of WAL; the transaction was rolled back"])}.

%% ---------------------------------------------------------------- 上限で切った往復の終わりを受ける(便 f0 r3、鷹野の裁定 A)
%% 締め切り・WAL の上限の cancel で文が止まった往復と、応答の上限で cancel した往復は、backend を閉じずに往復の終わり
%% (ReadyForQuery)まで受け(client へは何も送らない)、取引の終わりと同じ統計の問い(dleam_pg_text の wal_stats_query、
%% 取引が開いていれば ROLLBACK の後)を流して、切るまでのページと WAL を取引の記録に置いてから上限で閉じる。
%% 応答(FATAL)の DETAIL に `du=<DU>` を書く。上限の時間(?DRAIN_MS)の内に受け切れなければ統計なしで閉じる(DU は最小の 1、DETAIL なし)
-define(DRAIN_MS, 1000).

start_drain({Code, Hit, Message}, St0) ->
    St = cancel_timer(deadline_grace, cancel_timer(deadline, St0)),
    backend_step(set_timer(drain, ?DRAIN_MS,
                           St#{bmode := drain, drain => #{limit => {Code, Hit, Message}, want => undefined, got => 0,
                                                          last => undefined}})).

%% 往復の終わりまで(want = undefined)は全部捨てる。終わったら統計の問いを送り、その結果を数える
drain_message($Z, <<Status>>, #{drain := #{want := undefined} = D, be := Sock} = St) ->
    %% 印の続いている借り(便 P5r-a):往復の終わりの Z の印で DU を数え、統計の問い(force flush を含む)は送らない
    Rt = rt_live(St),
    Qs = [<<"ROLLBACK">> || Status =/= $I]
        ++ case Rt of
               true -> [];
               false -> [<<"select pg_catalog.pg_stat_force_next_flush()">>,
                         dleam_pg_text:wal_stats_query(maps:get(engine, St))]
           end,
    D1 = case Rt of true -> D#{rt_end => maps:get(rt_last, St)}; false -> D end,
    case {Qs, gen_tcp:send(Sock, [[$Q, <<(byte_size(Q) + 5):32>>, Q, 0] || Q <- Qs])} of
        {[], _} -> drained(St#{drain := D1#{want := 0}});
        {_, ok} -> backend_step(St#{drain := D1#{want := length(Qs)}});
        _ -> drain_gave_up(St)
    end;
drain_message($D, <<_:16, Cells/binary>>, #{drain := #{want := W} = D} = St) when W =/= undefined ->
    backend_step(St#{drain := D#{last := cells(Cells)}});
drain_message($Z, _, #{drain := #{want := W, got := G} = D} = St) when W =/= undefined ->
    case G + 1 of
        W -> drained(St#{drain := D#{got := W}});
        _ -> backend_step(St#{drain := D#{got := G + 1}})
    end;
drain_message(_, _, St) ->
    backend_step(St).

%% 統計を読めた:取引の終わりと同じく起点との差を取引の記録に置き、DETAIL に DU を書いて閉じる
drained(#{drain := #{limit := {Code, Hit, Message}, last := Last} = D} = St0) ->
    St = cancel_timer(drain, St0),
    St1 = case D of
              #{rt_end := #{} = End} -> rt_du(End, St);
              _ -> note_stats([[], [Last]], St)
          end,
    case maps:get(txm, St1) of
        #{pages := P, wal_bytes := W, wal_fpi := F} when is_integer(P) ->
            finish(limit_fatal(St1, Code, Hit, Message, <<"du=", (integer_to_binary(dleam_meter:du(P, W, F)))/binary>>));
        _ ->
            finish(limit_fatal(St1, Code, Hit, Message))
    end.

drain_gave_up(#{drain := #{limit := {Code, Hit, Message}}} = St) ->
    finish(limit_fatal(cancel_timer(drain, St), Code, Hit, Message)).

wal_fatal(#{conf := Conf} = St) ->
    limit_fatal(St, <<"54000">>, <<"wal_bytes">>,
                iolist_to_binary(["dleam: transaction generated more than ",
                                  integer_to_binary(maps:get(max_wal_bytes, Conf)),
                                  " bytes of WAL; the transaction was rolled back"])).

deadline_fatal(St) ->
    limit_fatal(St, <<"57014">>, <<"deadline">>,
                iolist_to_binary(["canceling transaction due to transaction deadline (",
                                  integer_to_binary(tx_deadline_ms(St)), " ms)"])).

%% replication の session の message の切れ目(型 1 byte + 長さ 4 byte の枠。中身は見ない)。backend の側は
%% ReadyForQuery を受け切って次の message が始まっていなければ流していない間 ── 沈黙の時計を掛け直す。client の側は
%% message を 1 つ送り切れば backend が動く ── 時計を止める(送りかけで止まった client は時計が見る)
repl_backend_scan(Bin, #{bscan := S0, conf := Conf} = St) ->
    case msg_scan(Bin, S0, 0) of
        {{0, <<>>, $Z} = S, N} when N > 0 -> set_timer(repl_idle, maps:get(repl_idle_ms, Conf), St#{bscan := S});
        {S, _} -> St#{bscan := S}
    end.

repl_client_scan(<<>>, St) -> St;
repl_client_scan(Bin, #{cscan := S0} = St) ->
    case msg_scan(Bin, S0, 0) of
        {S, 0} -> St#{cscan := S};
        {S, _} -> cancel_timer(repl_idle, St#{cscan := S})
    end.

%% {本文の残り, 読みかけの頭(5 byte 未満), 最後に頭を読んだ message の型} と、読み切った message の数
msg_scan(<<>>, S, N) -> {S, N};
msg_scan(Bin, {Skip, <<>>, Last}, N) when Skip > 0 ->
    case Bin of
        <<_:Skip/binary, Rest/binary>> -> msg_scan(Rest, {0, <<>>, Last}, N + 1);
        _ -> {{Skip - byte_size(Bin), <<>>, Last}, N}
    end;
msg_scan(Bin, {0, Head, Last}, N) ->
    Need = 5 - byte_size(Head),
    case Bin of
        <<More:Need/binary, Rest/binary>> ->
            <<T, Len:32>> = <<Head/binary, More/binary>>,
            case Len - 4 of
                Body when Body =< 0 -> msg_scan(Rest, {0, <<>>, T}, N + 1);
                Body -> msg_scan(Rest, {Body, <<>>, T}, N)
            end;
        _ -> {{0, <<Head/binary, Bin/binary>>, Last}, N}
    end.

set_timer(Name, Ms, #{timers := T} = St) ->
    St1 = cancel_timer(Name, St),
    _ = T,
    St1#{timers := (maps:get(timers, St1))#{Name => erlang:start_timer(Ms, self(), Name)}}.

cancel_timer(Name, #{timers := T} = St) ->
    case maps:take(Name, T) of
        {Ref, T1} -> erlang:cancel_timer(Ref), St#{timers := T1};
        error -> St
    end.

%% backend に Postgres の cancel を送る(別の接続で)。借りていなければ何もしない(便 C1、設計 2.1 節)
send_cancel(#{be := undefined}) -> ok;
send_cancel(#{be_pid := 0}) -> ok;
send_cancel(#{be_pid := Pid, be_key := Key}) ->
    #{host := Host} = Target = persistent_term:get(dleam_pg_target),
    spawn(fun() ->
              case gen_tcp:connect(Host, maps:get(port, Target, 5432), [binary, {active, false}, {nodelay, true}], 2000) of
                  {ok, S} -> gen_tcp:send(S, <<16:32, ?CANCEL_REQ:32, Pid:32, Key:32>>), gen_tcp:close(S);
                  _ -> ok
              end
          end);
send_cancel(_) -> ok.

%% ---------------------------------------------------------------- 終わり方

backend_lost(St) ->
    backend_lost(St, closed).

%% Why:backend の FATAL の {code, 項目(error_fields/1)} | closed(socket が閉じた)。核のメモリの断り・切り・遊ぶ接続の閉じ・DDL のための
%% 終わらせ(core_close/2、X8)は、commit しえた往復でも 08007 で閉じるだけで distrust を呼ばない(M6a)。見張りの文の 57P01 は DETAIL で見分けるので項目ごと渡す。
%% それ以外は今まで通り全部のプールを捨てる
backend_lost(#{rt := #{}} = St, Why) ->
    %% 往復の途中:SQL を読まないので、client の message が COMMIT(か取引の外の文)で、その返事を待っていたのかを
    %% 見分けられない。見張りの判定が替わったとき(dleam_ws_switched)と同じく 08007(柏木 P1-5)。
    %% 遊んでいる session と、取引の中で client を待っている session は 57P01
    case Why of
        {Code, Fields} -> core_close(Code, Fields) orelse dleam_probe:distrust(<<"ws: backend FATAL ", Code/binary>>);
        _ -> dleam_probe:distrust(<<"ws: the backend connection was lost during a round trip">>)
    end,
    finish(fatal(St#{be := undefined}, <<"08007">>, <<"the connection to the database was lost during the round "
                                                     "trip; it may be committed locally but is not confirmed on "
                                                     "the standby">>));
backend_lost(St, _) ->
    finish(fatal(St#{be := undefined}, <<"57P01">>, <<"terminating connection because the connection to the database "
                                                     "was lost">>)).

%% 核のメモリの断り・見張りの切り(53200、見張りの DETAIL の付いた 57P01)・遊ぶ接続の閉じ(57P05)・DDL のための終わらせ
%% (53000、dleam_exec:ddl_evict/2、X8)の FATAL か(dleam_exec:fatal_kind/1 と同じ分け)。
%% Fields は ErrorResponse の項目(error_fields/1)
core_close(<<"53200">>, _) -> true;
core_close(<<"57P05">>, _) -> true;
core_close(<<"53000">>, Fields) -> dleam_exec:ddl_evict(<<"53000">>, maps:get($M, Fields, <<>>));
core_close(<<"57P01">>, Fields) -> binary:match(maps:get($D, Fields, <<>>), dleam_exec:mem_kill_detail()) =/= nomatch;
core_close(_, _) -> false.

%% この往復が何かを commit しえたか:COMMIT の tag・CALL・DO を見た、同期の待ちが解かれた WARNING を見た、取引の外で始まり BEGIN の
%% 無い往復で文が済んだ(暗黙の取引は往復の終わりの Sync・Query の後に commit する。FATAL がその commit の後に来うる)
may_have_committed(#{commit := C, may_commit := M, sync_warning := W, start_tx := Tx, began := B, ccs := N}) ->
    C orelse M orelse W orelse (Tx =:= $I andalso not B andalso N > 0).

fatal(St, Code, Message) ->
    St1 = drop_held(St),
    out(St1#{close_reason := Code, fatal => {Code, Message}}, error_response(<<"FATAL">>, Code, Message)).

limit_fatal(St, Code, Hit, Message) ->
    fatal(St#{limit_hit => Hit}, Code, Message).

%% 上限で切った往復の FATAL に DETAIL(`du=<DU>`、便 f0 r3)を 1 つ足す。他の欄は limit_fatal/4 と同じ
limit_fatal(St0, Code, Hit, Message, Detail) ->
    St1 = drop_held(St0#{limit_hit => Hit}),
    out(St1#{close_reason := Code, fatal => {Code, Message}}, error_response(<<"FATAL">>, Code, Message, Detail)).

drop_held(#{rt := #{} = Rt} = St) -> St#{rt := Rt#{held := []}};
drop_held(St) -> St.

%% session を閉じる:取引の記録、session の記録、backend と client の接続、枠
finish(#{conf := _} = St0) ->
    St1 = case maps:get(txm, St0) of
              undefined -> St0;
              Txm -> finish_tx(St0, abort_result(St0, Txm), maps:get(close_reason, St0), maps:get(limit_hit, St0, <<>>))
          end,
    %% 借りたまま閉じる取引の行(留めていた分):閉じるまでの時間を lease_us に。後始末はしないので return_us は NULL
    _ = case maps:get(lease, St1, undefined) of
            undefined -> record_pending(St1, undefined, undefined);
            _ -> record_pending(St1, now_us() - maps:get(lease_at, St1, now_us()), undefined)
        end,
    %% session の記録は backend を閉じる前に(backend の CPU を /proc から読む)
    record_session(St1),
    %% 核の接続の閉じ(便 C9、設計 D2 1.5):核が閉じるのを見てから台の予算 N の 1 本を返す
    %% - 借りた接続(取引の中・往復の途中・断り・判定の替わり):socket ごと接続のプロセス(dleam_rawconn)へ渡し、待ちはそちら
    %%   (往復中なら先に CancelRequest)。N の 1 本はその 'EXIT' で池が返す。池には戻さない
    %% - 認証の backend を持ったまま(DDL の role の TCP の session・認証の途中の断り):client を閉じた後に session が自分で待ち、
    %%   その後に返す(auth_give)
    %% - replication の session(walsender。N に数えない)は今のまま閉じる
    %% 往復の途中(締め切り・WAL の上限・柵・計量の見張りの cancel、客の切断)の閉じは、核が往復に答えて閉じるまで時間の上限なしで
    %% 待つ(便 SW2:核は cancel で同期の待ちを解かない。dleam_rawconn:drain_inflight/1)。客への答え(08007・57014 など)は今のまま先に返す
    SelfDrain = case maps:get(be, St1) of
                    undefined -> none;
                    Sock ->
                        case maps:get(lease, St1, undefined) of
                            L when L =/= undefined, L =/= hold ->
                                retire_be(maps:get(conn, St1), Sock,
                                          #{be_pid => maps:get(be_pid, St1), be_key => maps:get(be_key, St1)},
                                          maps:get(rt, St1, undefined) =/= undefined),
                                none;
                            _ when map_get(repl, St1) ->
                                catch gen_tcp:send(Sock, <<$X, 4:32>>), catch gen_tcp:close(Sock),
                                none;
                            _ ->
                                InFlight = maps:get(rt, St1, undefined) =/= undefined,
                                InFlight andalso send_cancel(St1),
                                {Sock, InFlight}
                        end
                end,
    case maps:get(lease, St1, undefined) of
        undefined -> ok;
        hold -> ok;
        Lease -> dleam_pool:checkin(Lease, broken, none)
    end,
    case maps:get(relay, St1) of
        undefined -> ok;
        R -> catch sock_close(R)
    end,
    close_client(St1),
    case SelfDrain of
        none -> ok;
        {Own, Mid} -> close_own_backend(Own, Mid)
    end,
    %% 認証で開けなかった・確かめで断った backend(authenticate_open・close_backend_later):client を閉じた後に待つ
    case maps:get(drain_after, St1, undefined) of
        undefined -> ok;
        After -> dleam_rawconn:drain(After)
    end,
    %% 認証の backend の予算の 1 本を持ったまま閉じる(認証の確かめで断った・DDL の role の TCP の session が持っていた)
    dleam_pool:auth_give(),
    exit(normal).

%% session が自分で持つ認証の backend(DDL の role の TCP の session、`lease = hold`。使い回しの無い口)を閉じる。取り消しは呼び手が先に送る。
%% 往復中は `X` と shutdown(write) の EOF を渡し(SW2 の前と同じ)、核が閉じるまで上限なしで待つ(便 SW2 r2、ゲート 2 の P1-2:
%% 使い回しの無い口は byte をそのまま backend へ渡すので、`X` を終わりとして読まない形でも EOF で終わらせる)。往復中でなければ今の drain
close_own_backend(Sock, true) -> dleam_rawconn:drain_inflight_eof(Sock);
close_own_backend(Sock, false) -> dleam_rawconn:drain(Sock).

%% 借りた核の接続を閉じる:socket を接続のプロセスへ渡し、核が閉じるのを待たせる(Cancel = 往復中)。渡せなければ自分で待つ
retire_be(Conn, Sock, Info, Cancel) when is_pid(Conn) ->
    case dleam_rawconn:retire(Conn, Sock, Info, Cancel) of
        ok -> ok;
        error -> retire_self(Sock, Info, Cancel)
    end;
retire_be(_, Sock, Info, Cancel) ->
    retire_self(Sock, Info, Cancel).

retire_self(Sock, Info, Cancel) ->
    Cancel andalso send_cancel(Info#{be => Sock}),
    dleam_rawconn:drain(Sock).

abort_result(St, _Txm) ->
    case maps:get(close_reason, St) of
        <<"08007">> -> {<<"unavailable">>, <<"08007">>};
        <<"57P01">> -> {<<"unavailable">>, <<"57P01">>};
        <<"57P03">> -> {<<"unavailable">>, <<"57P03">>};
        Code when is_binary(Code), Code =/= <<"client">> ->
            case maps:get(limit_hit, St, <<>>) of
                <<>> -> {<<"abandoned">>, Code};
                _ -> {<<"limit">>, Code}
            end;
        _ -> {<<"abandoned">>, <<>>}
    end.

close_client(#{transport := {ws, Owner, Tag}}) -> Owner ! {Tag, close};
close_client(#{transport := {tcp, Sock}}) -> catch gen_tcp:close(Sock);
close_client(#{transport := {ssl, Sock}}) -> catch ssl:close(Sock).

release_preauth(#{preauth := true}) -> dleam_ws_reg:release(preauth);
release_preauth(_) -> ok.

set_phase(P) -> dleam_exec:set_phase(get(dleam_phase), P).

%% ---------------------------------------------------------------- 送る

out(#{send_failed := true} = St, _Data) -> St;
out(St, Data) ->
    case iolist_size(Data) of
        0 -> St;
        N ->
            case send_client(St, iolist_to_binary(Data)) of
                ok -> backlog(N, St#{bytes_out := maps:get(bytes_out, St) + N});
                error -> send_failed(St)
            end
    end.

%% client への送りが失敗した(TCP の口と内向きの口の送りの締め切り tcp.send_timeout_ms、または client が閉じた。
%% r2 P1-2)。以後は送らず、loop に戻った所で閉じる(処理の途中で閉じず、取引の枠と記録を finish の今の道で返す)
send_failed(#{close_reason := Reason} = St) ->
    self() ! dleam_ws_send_failed,
    St#{send_failed => true, close_reason := case Reason of undefined -> <<"client_send">>; _ -> Reason end}.

out_raw(St, Bin) -> out(St, Bin).

%% 背圧(柏木 P1-1):WebSocket へ渡して、mist のプロセスがまだ socket に書けていない byte(client が読まないと
%% 溜まる)が backlog_bytes を超えたら、backend(回した session は peer)の socket を active false にして読むのを止める。
%% 止めている間は TCP の背圧で Postgres の送りが止まる。半分まで減ったら読み直す。締め切りの時計は止めない
backlog(N, #{transport := {ws, _, _}, unacked := U0, conf := Conf} = St) ->
    U = U0 + N,
    case U > maps:get(backlog_bytes, Conf) andalso not maps:get(paused, St) of
        true -> sources(false, St), St#{unacked := U, paused := true};
        false -> St#{unacked := U}
    end;
backlog(_, St) ->
    St.

acked(N, #{unacked := U0, conf := Conf, phase := Phase} = St) ->
    U = max(0, U0 - N),
    case maps:get(paused, St) andalso U =< maps:get(backlog_bytes, Conf) div 2 of
        true when Phase =:= ready; Phase =:= relay -> sources(true, St), St#{unacked := U, paused := false};
        _ -> St#{unacked := U}
    end.

sources(Active, St) ->
    [catch inet:setopts(S, [{active, Active}]) || K <- [be, relay], S <- [maps:get(K, St, undefined)], is_port(S)],
    %% クラスタの間で継いだ socket(ssl、便 x-relay)
    [catch ssl:setopts(S, [{active, Active}]) || S <- [maps:get(relay, St, undefined)], is_tuple(S)],
    ok.

send_client(#{transport := {ws, Owner, Tag}, conf := #{frame_bytes := Max}}, Bin) ->
    [Owner ! {Tag, {to_client, F}} || F <- frames(Bin, Max)],
    ok;
send_client(#{transport := {tcp, Sock}}, Bin) ->
    case catch gen_tcp:send(Sock, Bin) of ok -> ok; _ -> error end;
send_client(#{transport := {ssl, Sock}}, Bin) ->
    case catch ssl:send(Sock, Bin) of ok -> ok; _ -> error end.

%% TCP の口(dleam_pgwire が tcp.send_timeout_ms を置く)と内向きの口の送りの締め切り。client が読まない session は
%% ここで送りが失敗して閉じる(柵・57P01・時計を受け取れないまま枠と fd を持ち続けない。r2 P1-2)
send_timeout_opts() ->
    [{send_timeout, persistent_term:get(dleam_tcp_send_timeout_ms, 120000)}, {send_timeout_close, true}].

%% 送る frame は frame_bytes(1MiB)以下に割る
frames(Bin, Max) when byte_size(Bin) =< Max -> [Bin];
frames(Bin, Max) ->
    <<F:Max/binary, Rest/binary>> = Bin,
    [F | frames(Rest, Max)].

error_response(Severity, Code, Message) ->
    Body = <<$S, Severity/binary, 0, $V, Severity/binary, 0, $C, Code/binary, 0, $M, Message/binary, 0, 0>>,
    <<$E, (byte_size(Body) + 4):32, Body/binary>>.

error_response(Severity, Code, Message, Detail) ->
    Body = <<$S, Severity/binary, 0, $V, Severity/binary, 0, $C, Code/binary, 0, $M, Message/binary, 0,
             $D, Detail/binary, 0, 0>>,
    <<$E, (byte_size(Body) + 4):32, Body/binary>>.

error_fields(Body) ->
    maps:from_list([{T, V} || <<T, V/binary>> <- binary:split(Body, <<0>>, [global, trim_all])]).

%% 試験用:byte の流れを message に切る(残りも返す)
split_messages(Buf, Acc) ->
    case Buf of
        <<Type, Len:32, Rest/binary>> when Len >= 4, byte_size(Rest) >= Len - 4 ->
            <<Body:(Len - 4)/binary, Rest2/binary>> = Rest,
            split_messages(Rest2, [{Type, Body} | Acc]);
        _ -> {lists:reverse(Acc), Buf}
    end.

%% ---------------------------------------------------------------- 計量

new_txm(St, Queue, Ctx) ->
    #{id => new_id(), at_us => erlang:system_time(microsecond), t0 => now_us(), queue_us => Queue, ctx => Ctx,
      round_trips => 0, idle_us => 0, idle_from => undefined, exec_us => 0, response_bytes => 0,
      datarow_bytes => 0, request_bytes => 0, wal_bytes => 0, wal_fpi => undefined, pages => undefined,
      stmts => [], nstmts => 0, first_error => undefined,
      interactive => false, cpu0 => maps:get(cpu_prev, St)}.

finish_tx(#{txm := Txm} = St, {Result, Sqlstate0}, _CloseReason, LimitHit) ->
    Sqlstate = case Sqlstate0 of <<>> -> <<>>; _ -> Sqlstate0 end,
    %% 取引の枠は借りた核の接続そのもの(便 C1)。返すのは deliver(I に戻り、次の message が無い時)か finish
    {Cpu, Src} = tx_cpu(St, Txm),
    Kind = case maps:get(interactive, Txm) orelse maps:get(round_trips, Txm) > 1 of
               true -> <<"interactive">>;
               false -> <<"autocommit">>
           end,
    Stmts = lists:reverse(maps:get(stmts, Txm)),
    Row = #{leg => ws, id => maps:get(id, Txm), at_us => maps:get(at_us, Txm),
            forwarded_from => maps:get(forwarded_from, St), authed => true, tenant => true,
            database => maps:get(database, St), role => maps:get(role, St), kind => Kind,
            statements => length(Stmts), statements_done => length([S || #{ok := true} = S <- Stmts]),
            status => 0, result => Result, sqlstate => Sqlstate,
            limit_hit => case Result of <<"limit">> -> LimitHit; _ -> <<>> end,
            queue_us => maps:get(queue_us, Txm), connect_us => undefined, exec_us => maps:get(exec_us, Txm),
            total_us => max(1, now_us() - maps:get(t0, Txm)), new_conn => false, cpu_ns => Cpu, cpu_src => Src,
            request_bytes => maps:get(request_bytes, Txm), rows => lists:sum([R || #{rows := R} <- Stmts]),
            datarow_bytes => maps:get(datarow_bytes, Txm), response_bytes => maps:get(response_bytes, Txm),
            heap_bytes => heap_bytes(), write_bytes => undefined,
            %% WAL・FPI・ページは取引の終わりの統計が読めたときだけ(便 f0。読めない取引は NULL、DU は最小の側)
            wal_bytes => case maps:get(pages, Txm) of undefined -> undefined; _ -> maps:get(wal_bytes, Txm) end,
            wal_fpi => maps:get(wal_fpi, Txm), pages => maps:get(pages, Txm),
            interface => <<"ws">>, session_id => maps:get(id, St), round_trips => maps:get(round_trips, Txm),
            idle_us => maps:get(idle_us, Txm), stmt_rows => Stmts,
            %% 取引が流れた接続の種類(便 D2b。DML の接続から移した取引は ddl)
            lane => case maps:get(lane, Txm, undefined) of
                        ddl -> <<"ddl">>;
                        dml -> <<"dml">>;
                        _ -> undefined
                    end},
    %% 行は今書く。借りている間の行は、返した時に借りの時間を足す(record_pending)
    dleam_meter:record(Row),
    St0 = case maps:get(lease, St, undefined) of
              undefined -> St;
              hold -> St;
              _ -> St#{lease_row => maps:get(id, Txm)}
          end,
    erase(dleam_phase),
    St0#{cpu_prev := case Cpu of undefined -> maps:get(cpu_prev, St); _ -> maps:get(cpu0, Txm) + Cpu end,
        tx_cpu := maps:get(tx_cpu, St) + case Cpu of undefined -> 0; _ -> Cpu end}.

%% 取引の CPU(finish_tx):{ns | undefined, schedstat | stat | none}。素の台は取引の終わりに backend の /proc/<pid>/schedstat を読み、
%% 起点(cpu0)との差。核の台は /proc を読まない(backend は OS の pid を持たない):取引の終わりの統計の問い(note_stats)が
%% 読めた 4 列目だけ(読めない取引は NULL)。記録の cpu_source は schedstat(ns の分解能。CHECK の値が足りる)(便 C10f)
tx_cpu(#{engine := core}, Txm) ->
    case maps:get(cpu_end, Txm, undefined) of
        CE when is_integer(CE) -> {max(0, CE - maps:get(cpu0, Txm)), schedstat};
        _ -> {undefined, none}
    end;
tx_cpu(St, Txm) ->
    case dleam_cpu:read(maps:get(be_pid, St, 0)) of
        {ok, Ns, S} -> {max(0, Ns - maps:get(cpu0, Txm)), S};
        error -> {undefined, none}
    end.

%% session の取引の外の CPU(開いた分と取引の間。取引の分は meter.request の行):backend の累計から取引の分を引く。
%% 素の台は /proc、核の台は最後に読めた累計(cpu_last)
session_cpu(St) ->
    case maps:get(be_pid, St, 0) of
        0 -> undefined;
        Pid ->
            case maps:get(engine, St) of
                core ->
                    case maps:get(cpu_last, St) of
                        L when is_integer(L) -> max(0, L - maps:get(tx_cpu, St));
                        _ -> undefined
                    end;
                pg ->
                    case dleam_cpu:read(Pid) of {ok, Ns, _} -> max(0, Ns - maps:get(tx_cpu, St)); error -> undefined end
            end
    end.

%% 枠の待ちで断った往復(busy)・速さの枠で断った往復(throttled)は、HTTP の口と同じく authed = false でテナントを残す
record_refused(St, Result, Queue) ->
    record_refused(St, Result, Queue, <<"53000">>).

record_refused(St, Result, Queue, Sqlstate) ->
    Row = #{leg => ws, id => new_id(), at_us => erlang:system_time(microsecond),
            forwarded_from => maps:get(forwarded_from, St), authed => false, tenant => true,
            database => maps:get(database, St), role => maps:get(role, St), kind => <<"autocommit">>,
            statements => 0, statements_done => 0, status => 0, result => Result, sqlstate => Sqlstate,
            limit_hit => case Result of <<"limit">> -> <<"daily_units">>; _ -> <<>> end,
            queue_us => Queue, connect_us => undefined, exec_us => undefined, total_us => Queue,
            new_conn => false, cpu_ns => undefined, cpu_src => none, request_bytes => 0, rows => 0,
            datarow_bytes => 0, response_bytes => 0, heap_bytes => undefined, write_bytes => undefined,
            wal_bytes => undefined, interface => <<"ws">>, session_id => maps:get(id, St), round_trips => 1,
            idle_us => 0, stmt_rows => []},
    dleam_meter:record(Row).

heap_bytes() ->
    {total_heap_size, W} = process_info(self(), total_heap_size),
    W * erlang:system_info(wordsize).

record_session(#{phase := relay} = St) ->
    %% 回した側:client の側の列だけ(取引の行は回された側だけが書く)
    dleam_meter:record(#{leg => ws_session_client, id => maps:get(id, St), at_us => maps:get(at_us, St),
                         authed => false, forwarded_to => maps:get(forwarded_to, St),
                         client_closed_at_us => erlang:system_time(microsecond),
                         relayed_in => maps:get(relayed_in, St), relayed_out => maps:get(relayed_out, St),
                         close_reason => case maps:get(close_reason, St) of undefined -> <<"client">>; R -> R end,
                         stmt_rows => []});
record_session(St) ->
    %% 取引の間だけ借りる形では、session の backend の CPU は認証の分だけ(遊ぶ接続へ入れた時・待つ前に閉じた時に足す。
    %% 設計 2.1 節)。取引の分は meter.request の行
    Cpu = case maps:get(cpu_closed, St, 0) of
              0 -> undefined;
              C -> C
          end,
    {reductions, Red} = process_info(self(), reductions),
    dleam_meter:record(#{leg => ws_session, id => maps:get(id, St), at_us => maps:get(at_us, St),
                         closed_at_us => erlang:system_time(microsecond),
                         forwarded_from => maps:get(forwarded_from, St), authed => maps:get(authed, St),
                         database => case maps:get(authed, St) of true -> maps:get(database, St); false -> undefined end,
                         role => case maps:get(authed, St) of true -> maps:get(role, St); false -> undefined end,
                         connect_us => maps:get(connect_us, St, undefined), queue_us => queue_us(St),
                         backend_cpu_ns => Cpu,
                         bytes_in => maps:get(bytes_in, St), bytes_out => maps:get(bytes_out, St),
                         transactions => maps:get(transactions, St), round_trips => maps:get(round_trips, St),
                         close_reason => case maps:get(close_reason, St) of undefined -> <<"client">>; R -> R end,
                         limit_hit => maps:get(limit_hit, St, <<>>), reductions => Red, stmt_rows => []}).

now_us() -> erlang:monotonic_time(microsecond).
now_ms() -> erlang:monotonic_time(millisecond).
