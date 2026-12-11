%% Gleam から呼ぶ橋:起動・経路・転送・クエリのプロセス。
-module(dleam_ffi).
-export([start_peer_profile/1, getenv/1, halt/1, read_file/1, start_backend/8, route/2, forward/4, now_ms/0, spawn_limited/3, is_peer/1,
         ddl_extra_ms/1, mem_total_mb/0, fd_report/2]).
%% 試験用
-export([fd_line/5]).

%% 台の MemTotal(MB。/proc/meminfo)。読めなければ 0(config の前段のメモリの線の既定 = これの 1/8。便 C4)
mem_total_mb() ->
    %% procfs の file は大きさ 0 に見えるので、read_file でなく開いて読む
    Read = fun() ->
               case file:open("/proc/meminfo", [read, raw, binary]) of
                   {ok, F} -> try file:read(F, 65536) after file:close(F) end;
                   E -> E
               end
           end,
    case Read() of
        {ok, Bin} ->
            case re:run(Bin, <<"^MemTotal:\\s+([0-9]+) kB">>, [multiline, {capture, all_but_first, binary}]) of
                {match, [Kb]} -> binary_to_integer(Kb) div 1024;
                _ -> 0
            end;
        _ -> 0
    end.

%% 起きる時に 1 行:fd の soft の上限と port の表の大きさ。ws_node_sessions + pretls_connections + core_conns + 256 が
%% soft を越える設定なら warning(前段の unit の LimitNOFILE が既定の soft 1024 のままだと、足しで emfile → distrust の嵐に
%% なった。契約 2026-12-01_09 の T3・設計 D2 の 5 節、便 C8)。pretls_connections は TCP の口が開いていなければ 0
%% (dleam_pgwire:start の後に呼ぶ)。gleam の logging の整形は format の引数を解かないので、文字列にしてから渡す
fd_report(WsNode, CoreConns) ->
    PreTls = persistent_term:get(dleam_pgwire_pretls, 0),
    {Level, Line} = fd_line(fd_soft_limit(), erlang:system_info(port_limit), WsNode, PreTls, CoreConns),
    logger:log(Level, Line),
    nil.

fd_line(Soft, PortLimit, WsNode, PreTls, CoreConns) ->
    Need = WsNode + PreTls + CoreConns + 256,
    Base = io_lib:format("dleam front: open files soft limit ~ts, port_limit ~b; ws_node_sessions ~b + "
                         "pretls_connections ~b + core_conns ~b + 256 = ~b",
                         [case is_integer(Soft) of true -> integer_to_list(Soft); false -> atom_to_list(Soft) end,
                          PortLimit, WsNode, PreTls, CoreConns, Need]),
    case is_integer(Soft) andalso Need > Soft of
        true -> {warning, unicode:characters_to_binary([Base, " exceeds the soft limit "
                                                        "(raise LimitNOFILE of dleam-front.service)"])};
        false -> {notice, unicode:characters_to_binary(Base)}
    end.

%% fd の soft の上限(/proc/self/limits の Max open files)。数か unlimited、読めなければ unknown(どちらも warning は出さない)
fd_soft_limit() ->
    case file:open("/proc/self/limits", [read, raw, binary]) of
        {ok, F} ->
            R = try file:read(F, 65536) after file:close(F) end,
            case R of
                {ok, Bin} ->
                    case re:run(Bin, <<"^Max open files\\s+([0-9]+|unlimited)\\s">>,
                                [multiline, {capture, all_but_first, binary}]) of
                        {match, [<<"unlimited">>]} -> unlimited;
                        {match, [N]} -> binary_to_integer(N);
                        _ -> unknown
                    end;
                _ -> unknown
            end;
        _ -> unknown
    end.

getenv(Name) ->
    case os:getenv(binary_to_list(Name)) of
        false -> <<>>;
        Value -> unicode:characters_to_binary(Value)
    end.

halt(Code) -> erlang:halt(Code).

%% DDL の接続で流れる要求(確かな DDL を 1 文でも含む。便 D2a、文の種類で選ぶ)の締め切りを、DML の接続より延ばす ms。
%% Sqls は要求の文の SQL(Gleam の String = binary)の列。DDL を含まなければ 0
ddl_extra_ms(Sqls) when is_list(Sqls) ->
    case lists:any(fun dleam_sqlkind:has_ddl/1, Sqls) of
        true -> dleam_ddl:deadline_extra_ms(ddl);
        false -> 0
    end.

read_file(Path) ->
    case file:read_file(Path) of
        {ok, Bin} -> {ok, Bin};
        {error, Reason} -> {error, iolist_to_binary(io_lib:format("~s: ~p", [Path, Reason]))}
    end.

%% Gleam の dleam/config の値を受け、プール・接続先・見張りを起こす
start_backend(Self, Nodes, {probe_conf, PUser, PPass, PDb, Interval, StallMs}, Monitor,
              {pool_conf, Size, WaitMs, IdleMs, AuthTtlMs, MaxAgeMs},
              {limits, DeadlineMs, StatementTimeoutMs, MaxRequestBytes, MaxResponseBytes, MaxHeapBytes,
               _Concurrency, QueueWaitMs, MaxParallel, MaxWal, WriteCheckMs, TenantRate, TenantBurst, ShareBy,
               TxDeadlineMs, IdleInTxMs, WsAuthMs, WsTenant, WsNode, WsPreauth, WsFrame, SessionIdleMs,
               WsTenantWaiters, WsNodeWaiters, ReplSessions, ReplNodeSessions, ReplIdleMs,
               FrontMemLineMb, _SessionBytes, CoreConns, NotifyBacklog, DrainMs},
              Meter,
              {ddl_conf, DdlPrefix, DdlDeadlineMs, DdlStatementTimeoutMs, DdlConcurrency, DdlTcpTxDeadlineMs,
               DdlTcpIdleInTxMs, DdlTcpSessionIdleMs}) ->
    {ok, _} = application:ensure_all_started([inets, epgsql]),
    [{node_conf, _, SelfPg, _, _, _}] = [N || {node_conf, Name, _, _, _, _} = N <- Nodes, Name =:= Self],
    %% 記録の表に前段が書く列が揃っているか(DDL を流す前に前段を入れ替えると、記録の batch が 42703 で溜め直され続け、
    %% HTTP の口の meter.request まで書けなくなる。便 dleam-ws-session-wait r2)。揃っていなければ起きない
    case Meter of
        none -> ok;
        {some, {meter_conf, CUser, CPass, CDb, _, _, _, _, _}} ->
            Pgs = [pg(SelfPg) | [pg(Pg) || {node_conf, Name, Pg, _, _, _} <- Nodes, Name =/= Self]],
            case dleam_meter:check_schema(Pgs, #{user => CUser, password => CPass, database => CDb}) of
                ok ->
                    ok;
                {unreachable, Why} ->
                    logger:warning("dleam meter: could not check the columns of the meter tables at start (~p); "
                                   "starting anyway", [Why]);
                {missing, Cols} ->
                    io:format(standard_error, "dleam-front: the meter database lacks columns the front writes: ~ts "
                              "(apply infra/meter/dleam_meter.sql before starting this front)~n",
                              [lists:join(", ", Cols)]),
                    erlang:halt(1)
            end
    end,
    %% 転送の口:他の台の前段はその台の IP から回してくる。その IP から来た要求だけが dleam-* の header を持ち込める。
    %% 自分が回すときは自分の IP から出る(相手の台が見分ける)
    persistent_term:put(dleam_peer_ips, [Ip || {node_conf, Name, _, Front, PeerIp, _} <- Nodes, Name =/= Self,
                                               {ok, Ip} <- [peer_ip(Front, PeerIp)]]),
    %% 回し専用の httpc の profile dleam_peer の接続にだけ掛ける(要求ごとに渡すと持続の接続が使われない)。
    %% 既定の profile には掛けない:既定の profile は置く側の Worker(dleam_screen_deploy)・IdP の JWKS(dleam_idp_token)など
    %% 外の宛先にも使われ、peer の番地(labcore は 127.0.0.1、本番は WireGuard の 10.99.0.x)から外へは出られない(便 Tcj)
    start_peer_profile(case [Ip || {node_conf, Name, _, Front, PeerIp, _} <- Nodes, Name =:= Self,
                                   {ok, Ip} <- [peer_ip(Front, PeerIp)]] of
                           [Source] -> {some, Source};
                           [] -> none
                       end),
    persistent_term:put(dleam_front_names, maps:from_list([{Front, Name} || {node_conf, Name, _, Front, _, _} <- Nodes])),
    %% statement_timeout・synchronous_commit = on・max_parallel_workers_per_gather は接続の startup で入れる
    %% (role・database の既定より強く、DISCARD ALL の RESET もこの値に戻る)。テナントが role の既定で同期を外しても、
    %% 前段の接続には効かない(接続中に SET するのは別。同期は COMMIT の前の確かめが塞ぐ)。
    %% epgsql は startup の任意の項目を持たないので、application_name の後ろに項目を足して送る。
    %% temp_file_limit は SUSET で startup からは入れられない ── role ごとに infra/tenant-provision.sh が敷く
    %% Extra:startup に足す項(DDL の接続は `_dleam.lane=ddl`。前段だけが付ける。核は DML の接続に DDL が来たら E2 で断る、便 D2a)
    Startup = fun(TimeoutMs, Extra) ->
                      (pg(SelfPg))#{application_name =>
                                        ["dleam-front", 0, "statement_timeout", 0,
                                         integer_to_list(TimeoutMs), 0,
                                         "synchronous_commit", 0, "on", 0,
                                         "max_parallel_workers_per_gather", 0, integer_to_list(MaxParallel)] ++ Extra}
              end,
    persistent_term:put(dleam_pg_target, Startup(StatementTimeoutMs, [])),
    %% DDL の口(dleam_ddl):アプリの role と同じ startup で statement_timeout だけ長い。
    %% DDL の role は PG の中の速さの上限が効いている database だけで使える(dleam_exec)
    ok = dleam_ddl:start(#{role_prefix => DdlPrefix, deadline_ms => DdlDeadlineMs, base_deadline_ms => DeadlineMs,
                           statement_timeout_ms => DdlStatementTimeoutMs, concurrency => DdlConcurrency,
                           tcp_tx_deadline_ms => DdlTcpTxDeadlineMs, tcp_idle_in_tx_ms => DdlTcpIdleInTxMs,
                           tcp_session_idle_ms => DdlTcpSessionIdleMs,
                           ddl_target => Startup(DdlStatementTimeoutMs, dleam_ddl:lane_startup())}),
    persistent_term:put(dleam_max_response_bytes, MaxResponseBytes),
    persistent_term:put(dleam_max_heap_bytes, MaxHeapBytes),
    persistent_term:put(dleam_node_pgs, maps:from_list([{Name, pg(Pg)} || {node_conf, Name, Pg, _, _, _} <- Nodes])),
    %% 前段が核の接続を閉じる時に核が閉じるのを待つ上限(dleam_rawconn:drain/1。便 C9)
    persistent_term:put(dleam_drain_ms, DrainMs),
    %% core_conns:台の核の接続の予算 N(全部の池の接続。満ちたら一番長く遊んでいる 1 本を閉じる。契約 2026-12-01_09 の設計 6.2 節)
    {ok, _} = dleam_pool:start_registry(#{size => Size, wait_ms => WaitMs, idle_ms => IdleMs,
                                          auth_ttl_ms => AuthTtlMs, max_age_ms => MaxAgeMs, core_conns => CoreConns}),
    %% role を回した・取り消した知らせ(infra/tenant-role.sh が forget_dir に置く)を読んで、その role の印とプールの接続を捨てる
    {ok, _} = dleam_forget:start(),
    {ok, _} = dleam_probe:start(#{
        self => Self,
        nodes => [(pg(Pg))#{name => Name, front => Front} || {node_conf, Name, Pg, Front, _, _} <- Nodes],
        probe => #{user => binary_to_list(PUser), password => PPass,
                   database => binary_to_list(PDb)},
        interval_ms => Interval,
        stall_ms => StallMs,
        monitor => case Monitor of
                       none -> none;
                       {some, {monitor_conf, MPg, MUser, MPass, MDb, Sql}} ->
                           #{host := H, port := P} = pg(MPg),
                           #{host => H, port => P, user => binary_to_list(MUser),
                             password => MPass, database => binary_to_list(MDb), sql => Sql}
                   end}),
    %% 台の WAL の見張り(dleam_guard)。読む先は自分の台の Postgres(要求を実行するのは自分が primary のときだけ)
    case MaxWal > 0 orelse TenantRate > 0 of
        true ->
            {ok, _} = dleam_guard:start(#{target => pg(SelfPg), user => binary_to_list(PUser), password => PPass,
                                          database => binary_to_list(PDb), interval_ms => max(10, WriteCheckMs),
                                          max_bytes => MaxWal, rate => TenantRate, burst => TenantBurst,
                                          share_by => case ShareBy of <<"user_cpu">> -> user_cpu; _ -> cpu end});
        false -> ok
    end,
    %% 対話の口(dleam_ws):上限は limits(session の沈黙の既定は pool.idle_ms と同じ 60 秒)
    persistent_term:put(dleam_ws_conf, #{deadline_ms => DeadlineMs, statement_timeout_ms => StatementTimeoutMs,
                                         max_request_bytes => MaxRequestBytes, max_response_bytes => MaxResponseBytes,
                                         max_heap_bytes => MaxHeapBytes, max_parallel => MaxParallel,
                                         max_wal_bytes => MaxWal, tx_deadline_ms => TxDeadlineMs,
                                         idle_in_tx_ms => IdleInTxMs, auth_ms => WsAuthMs, session_idle_ms => SessionIdleMs,
                                         tenant_sessions => WsTenant, node_sessions => WsNode,
                                         %% 前段のメモリの線(越えていれば新しい session を 53300。設計 6.2 節)
                                         front_mem_line_bytes => FrontMemLineMb * 1048576,
                                         %% session の上限に当たった session が空きを待つ時間(取引の枠の待ちと同じ値)
                                         session_wait_ms => QueueWaitMs,
                                         %% 空きを待つ session の数の上限(テナントごと・台ごと。超えたら待たずに 53300)
                                         tenant_waiters => WsTenantWaiters, node_waiters => WsNodeWaiters,
                                         %% replication の session(TCP の口の出口の role)のテナントごとの上限(別の枠)
                                         repl_sessions => ReplSessions,
                                         %% 台ごとの replication の session の上限(認証の前から数える)と、流していない
                                         %% 間の沈黙の上限
                                         repl_node_sessions => ReplNodeSessions, repl_idle_ms => ReplIdleMs,
                                         preauth_sessions => WsPreauth, frame_bytes => WsFrame,
                                         %% WebSocket へ送って client がまだ読んでいない byte の上限(超えたら backend から
                                         %% 読むのを止める。dleam_ws の backlog)
                                         backlog_bytes => 4 * WsFrame,
                                         %% 読まない客の通知の溜まりの上限(便 C3、dleam_listen)
                                         notify_backlog_bytes => NotifyBacklog}),
    %% 3 本目の枠(DDL・dump・出口。便 C2)
    {ok, _} = dleam_third:start(),
    %% LISTEN の聞き役の登録(テナントごとの聞き役を起こす。便 C3)
    _ = dleam_listen:start(),
    {ok, _} = dleam_ws_reg:start(#{self => Self,
                                   nodes => [#{name => Name, ws_peer => case WsPeer of {some, WsPort} -> WsPort; none -> none end,
                                               peer_ip => peer_ip(Front, PeerIp)}
                                             || {node_conf, Name, _, Front, PeerIp, WsPeer} <- Nodes]}),
    %% メモリの中身を StateDirectory の memory.txt に書く読むだけの口(便 Q19f。STATE_DIRECTORY が無ければ何もしない)
    _ = dleam_memdump:start(),
    case Meter of
        none -> ok;
        {some, {meter_conf, WUser, WPass, WDb, FlushMs, FlushRows, MaxBuffer, Spool, WriteTimeoutMs}} ->
            {ok, _} = dleam_meter:start(#{user => WUser, password => WPass, database => WDb, flush_ms => FlushMs,
                                          flush_rows => FlushRows, max_buffer_rows => MaxBuffer,
                                          spool_path => Spool, write_timeout_ms => WriteTimeoutMs}, Self),
            %% Free の 1 日の DU の上限(limits 便):上限に届いた DB の組を計量の DB から読む(自分の台が先)
            {ok, _} = dleam_du_cap:start([pg(SelfPg) | [pg(Pg) || {node_conf, Name, Pg, _, _, _} <- Nodes, Name =/= Self]],
                                         #{user => WUser, password => WPass, database => WDb}),
            %% SIGTERM で溜めた記録を flush してから止まる
            dleam_signal:install()
    end,
    nil.

%% 台の IP:設定の peer_ip、無ければ front の URL の host(IP で書いてあるときだけ)
peer_ip(_Front, {some, Ip}) ->
    inet:parse_address(binary_to_list(Ip));
peer_ip(Front, none) ->
    case uri_string:parse(Front) of
        #{host := Host} -> inet:parse_address(unicode:characters_to_list(Host));
        _ -> {error, einval}
    end.

%% 台どうしの回し(forward/4)専用の httpc の profile。source の番地はこの profile にだけ掛ける
-define(PEER_PROFILE, dleam_peer).

start_peer_profile(Source) ->
    {ok, _} = application:ensure_all_started(inets),
    case inets:start(httpc, [{profile, ?PEER_PROFILE}]) of
        {ok, _} -> ok;
        {error, {already_started, _}} -> ok
    end,
    case Source of
        {some, Ip} -> ok = httpc:set_options([{socket_opts, [{ip, Ip}]}], ?PEER_PROFILE);
        none -> ok
    end.

%% 要求が他の台の前段から来たか(mist の接続の相手の IP の文字列)
is_peer(IpText) ->
    case inet:parse_address(binary_to_list(IpText)) of
        {ok, Ip} -> lists:member(Ip, persistent_term:get(dleam_peer_ips, []));
        _ -> false
    end.

pg({tcp, Host, Port}) ->
    #{host => binary_to_list(Host), port => Port};
pg({socket, Path}) ->
    %% Unix socket。epgsql の既定の tcp_opts は nodelay を含み AF_UNIX に効かないので、無害な 1 つで置き換える
    %% (active / packet / mode は epgsql が足す)
    #{host => {local, binary_to_list(Path)}, port => 0, tcp_opts => [{send_timeout, infinity}]}.

%% local | {forward, Url} | {unavailable, Reason}
route(DeadlineAt, Wait) ->
    case Wait of
        true -> dleam_probe:route(DeadlineAt);
        false -> dleam_probe:route(now_ms())
    end.

now_ms() -> erlang:monotonic_time(millisecond).

%% 他の台の前段へ要求を丸ごと回す。{ok, {Status, Headers, Body}} | {error, Reason}
forward(Url, Headers, Body, TimeoutMs) ->
    Hs = [{binary_to_list(K), binary_to_list(V)} || {K, V} <- Headers],
    Request = {binary_to_list(Url), Hs, "application/json", Body},
    %% autoretry 0:httpc は既定で 503 + Retry-After を受けると、その秒数(60)だけ待って 1 回送り直す。
    %% 回した先の 503 はそのまま返す(待てば締め切りを使い切り、「届かない」の 503 にすり替わる)
    case httpc:request(post, Request, [{timeout, max(1, TimeoutMs)}, {connect_timeout, 1000}, {autoretry, 0}],
                       [{body_format, binary}], ?PEER_PROFILE) of
        {ok, {{_, Status, _}, RHeaders, RBody}} ->
            {ok, {Status, [{list_to_binary(K), list_to_binary(V)} || {K, V} <- RHeaders], RBody}};
        {error, Reason} ->
            {error, iolist_to_binary(io_lib:format("~p", [Reason]))}
    end.

spawn_limited(Fun, TimeoutMs, MaxHeapBytes) ->
    dleam_exec:spawn_limited(Fun, TimeoutMs, MaxHeapBytes div erlang:system_info(wordsize)).
