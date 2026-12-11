%% primary の見分け。A・B の Postgres に直に聞き、判定は dleam/route.gleam の表で行う。
%%
%% - 台ごとに見張りのプロセスを 1 つ置き、`interval_ms`(1 秒)ごとに見張りの接続で
%%   `pg_is_in_recovery()` と `synchronous_standby_names` を問う。結果は時刻付きで束ね役へ送る
%% - 束ね役は台ごとの最新の観測から判定し、ets に置く。観測が 3 周期より古ければ届かない台とみなす。ただし見張りの問いが
%%   往復中(問いを送って答えを待っている)の間は、問いを送ってから `stall_ms`(設定の probe.stall_ms、既定 15 秒)までは古いと
%%   見ず、最後の観測のまま置く(便 C7、契約 2026-12-01_09 の設計 D2 3.4:核の CPU の席を待って答えが 3 秒を越えて遅れ、判定が
%%   NoPrimary へ揺れた)。答えが無いまま `stall_ms` を越えたら届かない台(問いが返らないまま固まった台は、ここで落ちる)。
%%   繋げない・切れた(TCP の閉じ)は見張りがすぐ届かないと知らせ、猶予を待たない
%% - 見張りの往復の時間を台ごとに数える(stats/0 の p50・p99・最大・1 秒を越えた数)。1 秒を越えた答えは notice の 1 行
%% - 2 台とも recovery でなければ monitor を引く(dleam/route.gleam が要ると言ったときだけ)
%% - 判定が替わった時:書ける primary が他の台へ移った(新しい判定が Primary(Other))・他の台から移ってきた(前の判定が
%%   Primary(Other))時は、プールを捨て、対話の口の session を全部閉じ、LISTEN の聞き役を止める。NoPrimary と Primary(Self) の
%%   行き来では、核の接続を持っている session だけを閉じ、プール・遊ぶ session・聞き役は残す(便 C5、設計 D1 4.2 の 1。遊ぶ
%%   session の次の往復は借りる時に判定を見る ── dleam_ws:lease_conn/1)。monitor でも裁けなければ #通知 へ出す(この便では log の 1 行)
%% - 見張りの接続は startup に `_dleam.hold=1`(核が WBX_SESSION_LIMIT_S で切らない。便 C5、設計 D1 4.2 の 3)
-module(dleam_probe).
-behaviour(gen_server).
-export([start/1, route/1, distrust/0, distrust/1, open_failed/2, probe_now/0, decision/0, stats/0]).
%% 単体試験が見る(dleam_probe_c7_test:往復中の猶予・往復の時間の数え・試しの遅らせの問い)
-export([seen_state/6, record_rtt/2, rtt_stats/1, percentile/2, probe_query/1]).
%% 単体試験が見る(dleam_probe_c5_test)
-export([switch_kind/3, crowded/1]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2]).
%% 単体試験が見る(test/dleam_standby_hold_test.erl:書けない自分の台の接続を持ち続けないこと)
-export([observe/4]).

-define(TABLE, dleam_route).
%% 往復中の問いを古いと見ない上限の既定(ms。設定の probe.stall_ms)
-define(STALL_MS, 15000).
%% この ms を越えた答えは notice の 1 行と stats/0 の slow に数える
-define(SLOW_MS, 1000).
%% p50・p99 を取る窓(台ごとに最後の答えの数。1 秒ごとなら約 17 分)
-define(RTT_WINDOW, 1024).

%% Conf = #{self, nodes => [#{name, host, port, front}], probe => #{user, password, database},
%%          interval_ms, stall_ms(無ければ 15000), monitor => none | #{host, port, user, password, database, sql}}
start(Conf) ->
    ets:new(?TABLE, [named_table, public, {read_concurrency, true}]),
    ets:insert(?TABLE, {decision, {no_primary, <<"starting">>, false}}),
    gen_server:start_link({local, ?MODULE}, ?MODULE, Conf, []).

decision() ->
    [{decision, D}] = ets:lookup(?TABLE, decision),
    D.

%% 見張りの往復の時間(便 C7):#{台の名 => #{answers, p50_ms, p99_ms, max_ms, slow, window}}。answers・max_ms・slow は起きてからの
%% 全部の答え、p50_ms・p99_ms は最後の window 個(最大 1024)。答えがまだ無い台は p50_ms・p99_ms・max_ms が undefined
stats() ->
    gen_server:call(?MODULE, stats, 5000).

%% 締め切り(monotonic の ms)まで書ける primary を待つ。
%% local | {forward, Url} | {unavailable, Reason}
route(DeadlineAt) ->
    #{self := Self, fronts := Fronts} = persistent_term:get(dleam_nodes),
    case decision() of
        {primary, Self} ->
            local;
        {primary, Other} ->
            {forward, maps:get(Other, Fronts)};
        {no_primary, Reason, _} ->
            case erlang:monotonic_time(millisecond) of
                Now when Now >= DeadlineAt ->
                    {unavailable, Reason};
                Now ->
                    receive after min(50, DeadlineAt - Now) -> ok end,
                    route(DeadlineAt)
            end
    end.

%% 実行中に standby の兆し(25006・57P01・切断)を見たとき:プールを捨て、見張りを即座に回す。
%% 全テナントのプールを捨てるので、捨てた理由を log に 1 行出す(M6a:核のメモリの断り・切り・遊ぶ接続の閉じでは呼ばない。
%% 台の試しは前段の log にこの行が無いことで見る ── front/test/ci/mem-core-box.sh)
distrust() ->
    distrust(<<"unspecified">>).

distrust(Why) ->
    logger:warning("dleam: distrust: flushing every pool (~ts)", [why(Why)]),
    dleam_pool:flush_all(),
    probe_now().

why(Why) when is_binary(Why) -> Why;
why(Why) -> io_lib:format("~0p", [Why]).

%% backend を開けなかった(認証の backend・HTTP の口の新しい接続)。理由が締め切り・接続の拒み(核が混んでいる)なら、全部の
%% プールは捨てず見張りを即座に回すだけ(便 C5、設計 D1 4.2 の 2:開けないたびに全テナントのプールを捨てると、開き直しが
%% 核へ集まる)。それ以外の理由は今のとおり distrust/1
open_failed(Why, Reason) ->
    case crowded(Reason) of
        true ->
            logger:notice("dleam: backend open failed (~ts); probing without flushing the pools", [why(Why)]),
            probe_now();
        false ->
            distrust(Why)
    end.

%% 締め切り・接続の拒み。gen_tcp・epgsql の {error, R} の R か、epgsql の connect の exit の理由
crowded(timeout) -> true;
crowded(etimedout) -> true;
crowded(econnrefused) -> true;
crowded({timeout, _}) -> true;
crowded(_) -> false.

%% 判定の替わりの種類(便 C5):other = 書ける primary が他の台へ移った・他の台から移ってきた(全部閉じる・プールを捨てる)、
%% held = NoPrimary と Primary(Self) の行き来(核の接続を持っている session だけを閉じる)
switch_kind(_Previous, {primary, Other}, Self) when Other =/= Self -> other;
switch_kind({primary, Other}, _Decision, Self) when Other =/= Self -> other;
switch_kind(_, _, _) -> held.

%% 見張りを即座に回すだけ(プールは捨てない)。判定が替われば decide/1 が捨てる
probe_now() ->
    gen_server:cast(?MODULE, probe_now).

init(#{self := Self, nodes := Nodes, interval_ms := Interval} = Conf) ->
    persistent_term:put(dleam_nodes, #{self => Self,
                                       fronts => maps:from_list([{N, F} || #{name := N, front := F} <- Nodes])}),
    Me = self(),
    Probers = [{Name, spawn_link(fun() ->
                                     %% 見張りの接続が落ちても、見張り自身は落ちない
                                     process_flag(trap_exit, true),
                                     prober(Me, Node, maps:get(probe, Conf), Interval, undefined)
                                 end)}
               || #{name := Name} = Node <- Nodes],
    erlang:send_after(Interval, self(), tick),
    {ok, #{conf => Conf, probers => Probers, seen => #{}, probing => #{}, rtt => #{}, notified => false}}.

handle_call(stats, _From, #{rtt := Rtt} = St) ->
    {reply, maps:map(fun(_, R) -> rtt_stats(R) end, Rtt), St};
handle_call(_, _From, St) ->
    {reply, ok, St}.

handle_cast(probe_now, #{probers := Probers} = St) ->
    [P ! probe_now || {_, P} <- Probers],
    {noreply, St}.

%% 見張りが問いを送った(往復中。答え・失敗の {observed, ...} で外す)
handle_info({probing, Name, At}, #{probing := Probing} = St) ->
    {noreply, St#{probing := Probing#{Name => At}}};
handle_info({observed, Name, State, RttMs}, #{seen := Seen, probing := Probing, rtt := Rtt} = St) ->
    Rtt1 = case RttMs of
               undefined -> Rtt;
               _ ->
                   %% 文字にしてから渡す(logging の formatter は形と引数の組を展開しない)
                   RttMs > ?SLOW_MS andalso logger:notice(io_lib:format("dleam: probe slow ~b ms (~ts)", [RttMs, Name])),
                   Rtt#{Name => record_rtt(maps:get(Name, Rtt, undefined), RttMs)}
           end,
    {noreply, decide(St#{seen := Seen#{Name => {State, now_ms()}}, probing := maps:remove(Name, Probing),
                         rtt := Rtt1})};
handle_info(tick, #{conf := #{interval_ms := Interval}} = St) ->
    erlang:send_after(Interval, self(), tick),
    {noreply, decide(St)};
handle_info(_, St) ->
    {noreply, St}.

decide(#{conf := #{self := Self, nodes := Nodes, interval_ms := Interval} = Conf, seen := Seen,
         probing := Probing} = St) ->
    Now = now_ms(),
    Stall = maps:get(stall_ms, Conf, ?STALL_MS),
    %% 試しだけ(便 C5 の試し 1〜4):前段の node へ rpc で persistent_term に置いた偽の観測で台の観測を差し替える
    %% (#{Name => unreachable | {reachable, InRecovery, Names}}。設定の値には無い。既定 #{} で何もしない)
    Fake = persistent_term:get(dleam_test_probe_fake, #{}),
    Observations = [{observation, Name,
                     case {maps:find(Name, Fake), maps:get(Name, Seen, none)} of
                         {{ok, F}, _} -> F;
                         {error, {State, At}} ->
                             seen_state(State, At, maps:get(Name, Probing, undefined), Now, Interval, Stall);
                         _ -> unreachable
                     end} || #{name := Name} <- Nodes],
    Monitor = case 'dleam@route':needs_monitor(Observations) of
                  true -> ask_monitor(maps:get(monitor, Conf, none));
                  false -> not_asked
              end,
    Decision = 'dleam@route':decide(Observations, Monitor),
    Previous = decision(),
    case Decision of
        Previous -> ok;
        _ ->
            logger:notice("dleam: route ~p -> ~p (~p)", [Previous, Decision, Observations]),
            ets:insert(?TABLE, {decision, Decision}),
            case switch_kind(Previous, Decision, Self) of
                other ->
                    dleam_pool:flush_all(),
                    %% 対話の口の session も全部閉じる(判定が替わった時点だけ。distrust/0 では閉じない)
                    catch dleam_ws:switched(other),
                    %% LISTEN の聞き役も全部止める(古い primary への接続を持ったまま繋ぎ直した客を入れない。便 CX、柏木 C3 ゲート 2 の P1-1)
                    catch dleam_listen:switched();
                held ->
                    %% NoPrimary と Primary(Self) の行き来(見張りの観測の古さ・同期の受け手の外れ):同じ台の Postgres のまま。
                    %% 借りている session だけを閉じる。プールの遊ぶ接続・聞き役は残す(次に借りる時に判定を見る。便 C5)
                    catch dleam_ws:switched(held)
            end
    end,
    notify(Decision, St).

%% 台の最後の観測 {State, At} を今 Now の判定に使う形(便 C7、設計 D2 3.4 の 1)。3 周期より新しければそのまま。古くても、
%% 見張りの問いが往復中(ProbingAt に送った)で、送ってから Stall ms を越えていなければ最後の観測のまま(核が席を待って答えが遅れても
%% 判定を揺らさない)。往復中でない・Stall を越えた時は届かない台。繋げない・切れたは見張りが unreachable を観測として送るので、
%% ここの猶予に掛からない
seen_state(State, At, _ProbingAt, Now, Interval, _Stall) when Now - At =< 3 * Interval ->
    State;
seen_state(State, _At, ProbingAt, Now, _Interval, Stall) when is_integer(ProbingAt), Now - ProbingAt =< Stall ->
    State;
seen_state(_State, _At, _ProbingAt, _Now, _Interval, _Stall) ->
    unreachable.

%% 往復の時間の数え(台ごと):#{answers, max, slow, window => queue, len}
record_rtt(undefined, Ms) ->
    record_rtt(#{answers => 0, max => 0, slow => 0, window => queue:new(), len => 0}, Ms);
record_rtt(#{answers := N, max := Max, slow := Slow, window := Q, len := Len} = R, Ms) ->
    {Q1, Len1} = case Len >= ?RTT_WINDOW of
                     true -> {queue:in(Ms, queue:drop(Q)), Len};
                     false -> {queue:in(Ms, Q), Len + 1}
                 end,
    R#{answers := N + 1, max := max(Max, Ms), slow := Slow + case Ms > ?SLOW_MS of true -> 1; false -> 0 end,
       window := Q1, len := Len1}.

rtt_stats(#{answers := N, max := Max, slow := Slow, window := Q, len := Len}) ->
    Sorted = lists:sort(queue:to_list(Q)),
    #{answers => N, p50_ms => percentile(Sorted, 50), p99_ms => percentile(Sorted, 99),
      max_ms => case N of 0 -> undefined; _ -> Max end, slow => Slow, window => Len}.

%% 並べた値の P 分位(最近順位:ceil(P/100 × 個数) 番目)
percentile([], _P) ->
    undefined;
percentile(Sorted, P) ->
    Len = length(Sorted),
    lists:nth(max(1, min(Len, ceil(P * Len / 100))), Sorted).

%% #通知 の stub:裁けない食い違いに入った時点で 1 回だけ log に出す
notify({no_primary, Reason, true}, #{notified := false} = St) ->
    logger:error("dleam notify: ~s", [Reason]),
    St#{notified := true};
notify({no_primary, _, true}, St) ->
    St;
notify(_, St) ->
    St#{notified := false}.

%% monitor に goal state が primary の台を問う。SQL は設定で受け、1 列目を台の名とする。
%% {monitor_says, [Name]} | monitor_unreachable
ask_monitor(none) ->
    monitor_unreachable;
ask_monitor(#{host := Host, port := Port, user := User, password := Password,
              database := Database, sql := Sql}) ->
    Parent = self(),
    Tag = make_ref(),
    {Pid, Mon} = spawn_monitor(fun() ->
        Result = case epgsql:connect(Host, User, Password,
                                     #{port => Port, database => Database, timeout => 1000,
                                       codecs => []}) of
                     {ok, C} ->
                         R = epgsql:squery(C, Sql),
                         epgsql:close(C),
                         R;
                     Error -> Error
                 end,
        Parent ! {Tag, Result}
    end),
    receive
        {Tag, {ok, _, Rows}} ->
            erlang:demonitor(Mon, [flush]),
            {monitor_says, [element(1, R) || R <- Rows]};
        {Tag, _} ->
            erlang:demonitor(Mon, [flush]),
            monitor_unreachable;
        {'DOWN', Mon, process, Pid, _} ->
            monitor_unreachable
    after 2000 ->
        exit(Pid, kill),
        monitor_unreachable
    end.

%% 台 1 つの見張り。接続は持ち続け、失敗したら次の周期で張り直す
prober(Parent, #{name := Name} = Node, Probe, Interval, Conn) ->
    %% 往復中の知らせ(便 C7):問いの答えを待つ間、束ね役はこの時刻から stall_ms までは最後の観測を古いと見ない
    Parent ! {probing, Name, now_ms()},
    {State, Conn1} = observe(Node, Probe, Interval, Conn),
    %% 往復の時間は答えが来た問いだけ(observe_held が process の辞書に置く。失敗した周期は無い)
    Parent ! {observed, Name, State, erase(dleam_probe_rtt)},
    %% 問いが読んだ予算は観測の形を替えずに process の辞書で受ける(この周期に読めなければ無い)
    Budget = erase(dleam_probe_budget),
    Name =:= maps:get(self, persistent_term:get(dleam_nodes)) andalso apply_budget(Budget, Conn1),
    wait(now_ms() + Interval),
    prober(Parent, Node, Probe, Interval, Conn1).

%% 見張りの問い:書けるかの 2 列(dleam_exec:writable_query/0)の後ろに核の dleam.front_conn_budget を足し、1 往復で読む
%% (便 CY、柏木 C4 ゲート 2 の P1-5。前は tick ごとに別の squery で 1 往復足していた)。素の PG では GUC が無く NULL。
%% 試しだけ(便 C7 の試し 1〜4):前段の node へ rpc で persistent_term に置いた ms(#{台の名 => Ms}、既定 #{} で何もしない)だけ、
%% その台への問いを核の中で pg_sleep で遅らせる(答えの形は替えない)
probe_query(Name) ->
    Q = <<(dleam_exec:writable_query())/binary, ", pg_catalog.current_setting('dleam.front_conn_budget', true)">>,
    case persistent_term:get(dleam_test_probe_sleep_ms, #{}) of
        #{Name := Ms} when is_integer(Ms), Ms > 0 ->
            <<"with dleam_test_sleep as materialized (select pg_catalog.pg_sleep(",
              (integer_to_binary(Ms div 1000))/binary, ".", (iolist_to_binary(io_lib:format("~3..0b", [Ms rem 1000])))/binary,
              ")) ", Q/binary, " from dleam_test_sleep">>;
        _ ->
            Q
    end.

%% 前段の核の接続の予算 N(便 C4、設計 D1 4.1 の 2):自分の台の見張りの問いで読んだ核の dleam.front_conn_budget で、前段の池の
%% 上限(dleam_pool:set_budget/1)を替える。GUC が無い・空・数でなければ limits.core_conns。問いが失敗した周期は替えない(次の周期で
%% 読む)。接続が無い周期(書けない自分の台・届かない)も替えない(前の read_budget/1 と同じ)
apply_budget({budget, Budget}, Conn) when Conn =/= undefined ->
    N = case Budget of
            V when is_binary(V) -> try binary_to_integer(string:trim(V)) catch error:_ -> undefined end;
            _ -> undefined
        end,
    dleam_pool:set_budget(case N of I when is_integer(I), I > 0 -> I; _ -> undefined end);
apply_budget(_, _) ->
    ok.

%% 次の周期か probe_now まで待つ。落ちた接続の EXIT は読み捨てる
wait(Until) ->
    receive
        probe_now -> flush_probe_now();
        {'EXIT', _, _} -> wait(Until)
    after max(0, Until - now_ms()) -> ok
    end.

flush_probe_now() ->
    receive probe_now -> flush_probe_now() after 0 -> ok end.

observe(Node, Probe, Interval, undefined) ->
    #{host := Host, port := Port} = Node,
    #{user := User, password := Password, database := Database} = Probe,
    %% startup の `_dleam.hold=1`(便 C5、設計 D1 4.2 の 3):核はこの項のある session を WBX_SESSION_LIMIT_S で切らない
    %% (WBX_HOLD_SESSION_LIMIT_S)。application_name は今と同じ空
    Opts = maps:merge(#{port => Port, database => Database, timeout => max(500, Interval),
                        codecs => [], application_name => dleam_hold:epgsql_app_name("")},
                      maps:with([tcp_opts], Node)),
    try epgsql:connect(Host, User, Password, Opts) of
        {ok, C} ->
            %% 自分の台の核への見張りの接続は台の予算 N に数える(便 CY、設計 D1 4.1)
            dleam_pool:internal_open(C, Node),
            %% 繋いだばかりの接続が落ちたなら打ち直さない(届かない台)
            case observe_held(Node, C) of
                {gone, _} -> {unreachable, undefined};
                Observed -> Observed
            end;
        {error, _} -> {unreachable, undefined}
    catch _:_ -> {unreachable, undefined}
    end;
observe(Node, Probe, Interval, Conn) ->
    case observe_held(Node, Conn) of
        {gone, _} ->
            %% 持っていた接続が相手に閉じられていた(核の session の上限で閉じられた接続に送った、dleam_pgconn。便 Tx):
            %% 台が落ちたとは限らない。同じ周期で繋ぎ直して 1 度だけ問い直し、繋げなければ届かない台
            observe(Node, Probe, Interval, undefined);
        Observed ->
            Observed
    end.

observe_held(Node, Conn) ->
    T0 = now_ms(),
    try epgsql:squery(Conn, probe_query(maps:get(name, Node, undefined))) of
        {ok, _, [{InRecovery, Names, Budget}]} ->
            put(dleam_probe_budget, {budget, Budget}),
            put(dleam_probe_rtt, now_ms() - T0),
            %% 書けない = recovery・柵・socket だけの server(dleam_exec:writable_query/0)
            Unwritable = InRecovery =:= <<"true">>,
            %% 自分の台の Postgres(socket)が書けない間は、見張りの接続を持ち続けない。pg_auto_failover は落ちた旧 primary を
            %% pg_rewind の前に crash recovery のため `postgres -h ''`(socket だけ)で起こし、済んだら **smart shutdown**
            %% (SIGTERM)で止める。smart shutdown は残った接続が全部切れるまで終わらず、1 本残ると何分も止まる(S1-16b の lab で 551 秒・900 秒超)。
            %% この Postgres は crash recovery が済むと recovery でなくなる(書ける、S1-13b)ので、recovery だけを見ると握る
            %% (M1 の lab で 418〜900 秒超)。socket だけの server は書けない側に数えて、同じく切る。
            %% 1 周期ごとに繋いで問い、書けないと分かったらすぐ切る ── 接続が開いている時間は問い 1 回分だけで、その間に smart shutdown が来ても
            %% すぐ終わる。TCP の相手の台は持ち続ける(crash recovery の Postgres は TCP を開けず、pgaf はそちらを fast で止める)
            case Unwritable andalso is_local_socket(Node) of
                true -> catch epgsql:close(Conn), {{reachable, Unwritable, Names}, undefined};
                false -> {{reachable, Unwritable, Names}, Conn}
            end;
        Other ->
            held_failed(Conn, Other)
    catch _:Reason ->
        held_failed(Conn, Reason)
    end.

%% 閉じられていたかは接続を閉じる前に見る(閉じた後は接続のプロセスが居ない)
held_failed(Conn, Reason) ->
    Gone = dleam_pgconn:gone(Conn, Reason),
    catch epgsql:close(Conn),
    case Gone of
        true -> {gone, Reason};
        false -> {unreachable, undefined}
    end.

%% 自分の台の Postgres を socket で見る台か(dleam_ffi の pg/1 が {local, Path} にする)
is_local_socket(#{host := {local, _}}) -> true;
is_local_socket(_) -> false.

now_ms() -> erlang:monotonic_time(millisecond).
