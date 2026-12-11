%% 便 P6(契約 2026-12-10_02):前段の池の接続の寿命の来る前の裏の開き直し(Postgres は要らない)。
%%
%% 池の接続には寿命(pool.max_age_ms、既定 90 秒)がある。寿命の来た接続を客が借りる時に開き直すと、台が混んだ時は開き直しが
%% 秒の単位で遅れ、2 秒に 1 本の客の約 45 本に 1 本がそれを払う(p99)。そこで、使い回している接続が 寿命 - 余白 に入ったら、
%% 返した後に鍵を持つ session が裏のプロセスで新しい接続を開き、開けたら池が古い接続と入れ替える(dleam_ws:reopen_in_background/2、
%% dleam_pool:reopen_begin/1・reopen_done/1・reopen_failed/1)。
%%
%% 合否は性質で見る(便 K2br2 と同じ):時間の線・sleep の後の assert を置かない。池の時計は persistent_term の dleam_pool_clock で止め、
%% 試しが進める。裏のプロセスの終わりは monitor の 'DOWN' で待つ(待ちの上限は eunit の {timeout, _} だけ)。核の見せかけは
%% dleam_open_retry_test と同じ形(Unix socket。開けに来た数を数える)
-module(dleam_pool_reopen_test).
-include_lib("eunit/include/eunit.hrl").

-define(ROLE, <<"role">>).
-define(MAX_AGE, 100000).
-define(MARGIN, 30000).
%% 時期に入る歳 = max(寿命 - 余白, 寿命の半分)= 70000
-define(RIPE, 70000).
-define(HOLD, 5000).
-define(NO_LINE_MS, 3600000).

%% ---------------------------------------------------------------- 時計と核の見せかけ

%% 時計の起点は本物の BEAM の単調時刻と同じく負(erlang:monotonic_time(millisecond) は台が立った時に約 -576460751878)。
%% 0 から数えると「0 を起点にした印」(止めている間の既定など)が本番で効かないことを見落とす(柏木 P6 ゲート 2 の P2)
-define(CLOCK_BASE, -576460751878).
clock_new() ->
    Tab = ets:new(pool_reopen_clock, [public, set]),
    ets:insert(Tab, {now, ?CLOCK_BASE}),
    persistent_term:put(dleam_pool_clock, fun() -> ets:lookup_element(Tab, now, 2) end),
    Tab.
%% Ms は起点からの ms
clock_set(Tab, Ms) -> ets:insert(Tab, {now, ?CLOCK_BASE + Ms}).

%% 開けの窓の時計(µs)は止めたまま(窓は終わらない)
conf() ->
    #{auth_ms => ?NO_LINE_MS, statement_timeout_ms => 1000, max_parallel => 0, idle_in_tx_ms => 1000,
      open_retry_ms => 8000, open_retry_clock => fun() -> 0 end, auth_retry_ms => 1}.

%% Script :: fun(AttemptNo) -> ok | close。核に来た数(att)を数える
core_start(Script) ->
    Path = "/tmp/dleam-pool-reopen-" ++ os:getpid() ++ "-" ++ integer_to_list(erlang:unique_integer([positive])) ++ ".sock",
    _ = file:delete(Path),
    Tab = ets:new(pool_reopen_core, [public, set]),
    ets:insert(Tab, {att, 0}),
    Parent = self(),
    Pid = spawn(fun() ->
        {ok, L} = gen_tcp:listen(0, [{ifaddr, {local, Path}}, binary, {active, false}, {packet, raw}]),
        Parent ! {core_up, self()},
        core_accept(L, Script, Tab)
    end),
    receive {core_up, Pid} -> ok end,
    persistent_term:put(dleam_pg_target, #{host => {local, Path}, port => 0}),
    #{path => Path, tab => Tab, pid => Pid}.

core_stop(#{path := Path, pid := Pid}) ->
    exit(Pid, kill),
    persistent_term:erase(dleam_pg_target),
    file:delete(Path).

core_accept(L, Script, Tab) ->
    {ok, C} = gen_tcp:accept(L),
    No = ets:update_counter(Tab, att, 1),
    What = Script(No),
    H = spawn(fun() -> receive {go, S} -> core_conn(S, What) end end),
    ok = gen_tcp:controlling_process(C, H),
    H ! {go, C},
    core_accept(L, Script, Tab).

core_conn(S, What) ->
    {ok, <<Len:32>>} = gen_tcp:recv(S, 4, infinity),
    {ok, _Startup} = gen_tcp:recv(S, Len - 4, infinity),
    case What of
        %% startup を読んだ後、答えずに閉じる核(便 P2 の closed)
        close -> gen_tcp:close(S);
        %% AuthenticationOk、BackendKeyData(be_pid 7・be_key 9)、ReadyForQuery。client が閉じるまで開けておく
        ok ->
            Param = fun(K, V) -> Body = <<K/binary, 0, V/binary, 0>>, <<$S, (byte_size(Body) + 4):32, Body/binary>> end,
            ok = gen_tcp:send(S, [<<$R, 8:32, 0:32>>, Param(<<"integer_datetimes">>, <<"on">>),
                                  Param(<<"server_version">>, <<"18.0">>), Param(<<"client_encoding">>, <<"UTF8">>),
                                  <<$K, 12:32, 7:32, 9:32>>, <<$Z, 5:32, $I>>]),
            _ = gen_tcp:recv(S, 0, infinity),
            gen_tcp:close(S)
    end.

attempts(#{tab := Tab}) -> ets:lookup_element(Tab, att, 2).

%% ---------------------------------------------------------------- 池・session の見せかけ

registry() ->
    case whereis(dleam_pool_registry) of
        undefined ->
            {ok, _} = dleam_pool:start_registry(#{size => 2, wait_ms => 200, idle_ms => 3600000,
                                                  auth_ttl_ms => 60000, max_age_ms => 60000}),
            ok;
        _ -> ok
    end.

uniq(Name) -> iolist_to_binary([Name, integer_to_binary(erlang:unique_integer([positive]))]).

%% Extra:池の設定(size・余白など)。池は最初の借りで立つので、試しごとに新しい database を使う。終わりに設定・時計・予算を戻す
with_pool(Extra, Fun) ->
    registry(),
    Old = persistent_term:get(dleam_pool_conf),
    OldBudget = dleam_pool:budget(),
    persistent_term:put(dleam_pool_conf, maps:merge(Old#{size := 2, max_age_ms := ?MAX_AGE, reopen_margin_ms => ?MARGIN,
                                                         reopen_hold_ms => ?HOLD}, Extra)),
    Start = dleam_pool:conns(),
    Clock = clock_new(),
    try Fun(uniq(<<"p6_db_">>), Clock)
    after
        persistent_term:erase(dleam_pool_clock),
        persistent_term:put(dleam_pool_conf, Old),
        dleam_pool:set_budget(OldBudget),
        %% この試しの接続を閉じ切ってから次へ(次の試しの台の予算の数えに残さない)
        dleam_pool:flush_all(),
        wait_conns_le(Start)
    end.

with_core(Script, Fun) ->
    Core = core_start(Script),
    try Fun(Core) after core_stop(Core) end.

st(Db) ->
    #{lane => dml, database => Db, role => ?ROLE, conf => conf(), key => fun() -> {md5, <<"mat">>} end}.

%% session の最初の借りと同じ:新しい接続を借り、核へ開き(取引の前の池の開け = Reopen)、socket を渡して返す
first_conn(Db) ->
    {ok, Conn, Lease, new} = dleam_pool:checkout_raw(Db, ?ROLE, 0),
    {ok, Sock, 7, 9, _, _} = dleam_ws:open_backend_keep(Db, ?ROLE, {key, {md5, <<"mat">>}}, conf(), false, true),
    ok = dleam_rawconn:give(Conn, Sock, #{be_pid => 7, be_key => 9}),
    dleam_pool:checkin(Lease, clean, none),
    Conn.

%% 1 回の取引:借りて(使い回し)、返す。返した後の裏の開き直しの起こしは返り(none | {started, Pid})
use(Db) ->
    {ok, Conn, Lease, reuse} = dleam_pool:checkout_raw(Db, ?ROLE, 0),
    {ok, Sock, Info} = dleam_rawconn:take(Conn, self()),
    ok = dleam_rawconn:give(Conn, Sock, Info),
    dleam_pool:checkin(Lease, clean, none),
    {Conn, Lease}.

%% 借りたら「新しい接続を開いた」(new)か「使い回した」(reuse)かと、その接続
borrow(Db) ->
    {ok, Conn, Lease, Kind} = dleam_pool:checkout_raw(Db, ?ROLE, 0),
    {Kind, Conn, Lease}.

await_down(Pid) ->
    Mon = erlang:monitor(process, Pid),
    receive {'DOWN', Mon, process, Pid, _} -> ok after ?NO_LINE_MS -> error(still_alive) end.

%% 裏のプロセスを起こして終わるまで待つ(試しが sleep の後に見ない)
trigger(Lease, Db) ->
    case dleam_ws:reopen_in_background(Lease, st(Db)) of
        {started, Pid} -> await_down(Pid), started;
        none -> none
    end.

idle_of(Db) ->
    [{_, Pool}] = ets:lookup(dleam_pools, {Db, app}),
    gen_server:call(Pool, stats).

%% ---------------------------------------------------------------- 試し

%% p6a:寿命の手前(時期の前)は何も起こさない。時期に入った接続を返した後、裏で新しい接続を 1 本開いて入れ替える。
%% 客の次の借りは新しい接続を使い回す(借りで開かない)。古い接続は閉じる。核に来たのは最初の 1 本と裏の 1 本の 2
p6_a_reopens_in_the_background_before_the_lifetime_ends_test_() ->
    {timeout, 60, fun() -> with_core(fun(_) -> ok end, fun(Core) -> with_pool(#{}, fun(Db, Clock) ->
        C1 = first_conn(Db),
        1 = attempts(Core),
        %% 時期の前:返しても裏の開きは起こさない
        clock_set(Clock, ?RIPE - 1),
        {C1, L0} = use(Db),
        ?assertNot(dleam_pool:reopen_due(L0)),
        ?assertEqual(none, trigger(L0, Db)),
        ?assertEqual(1, attempts(Core)),
        %% 時期に入った接続:返した後に起こし、新しい接続に入れ替わる
        clock_set(Clock, ?RIPE),
        {C1, L1} = use(Db),
        ?assert(dleam_pool:reopen_due(L1)),
        MonOld = erlang:monitor(process, C1),
        ?assertEqual(started, trigger(L1, Db)),
        ?assertEqual(2, attempts(Core)),
        receive {'DOWN', MonOld, process, C1, _} -> ok after ?NO_LINE_MS -> error(old_not_closed) end,
        ?assertEqual(#{idle => 1, busy => 0, waiting => 0}, idle_of(Db)),
        %% 客の借り:新しい接続を使い回す。核に来ない(借りる時に開かない)。時期は歳の数え直しで、すぐにはまた来ない
        {reuse, C2, L2} = borrow(Db),
        ?assertNotEqual(C1, C2),
        ?assertNot(dleam_pool:reopen_due(L2)),
        ?assertEqual(2, attempts(Core)),
        dleam_pool:checkin(L2, clean, none)
    end) end) end}.

%% p6b:裏の開きが失敗(核が答えずに閉じる。便 P2 の 1 度のやり直しも閉じる)したら、新しい接続は捨て、古い接続は寿命まで使い続ける。
%% 開けなかった後は池が reopen_hold_ms の間裏の開きをしない。止めた間が過ぎればまた試す。寿命を越えたら今の形(借りる時に開き直す)
p6_b_a_failed_background_open_keeps_the_old_connection_until_its_lifetime_test_() ->
    {timeout, 60, fun() -> with_core(fun(1) -> ok; (_) -> close end, fun(Core) -> with_pool(#{}, fun(Db, Clock) ->
        C1 = first_conn(Db),
        clock_set(Clock, ?RIPE),
        {C1, L1} = use(Db),
        ?assert(dleam_pool:reopen_due(L1)),
        ?assertEqual(started, trigger(L1, Db)),
        %% 核に来たのは 最初の 1 + 裏の開き 2(closed の 1 度のやり直し)
        ?assertEqual(3, attempts(Core)),
        ?assert(is_process_alive(C1)),
        ?assertEqual(#{idle => 1, busy => 0, waiting => 0}, idle_of(Db)),
        %% 止めた間:古い接続は使い回し、裏の開きは起こさない(詰まった核を叩き直さない)
        clock_set(Clock, ?RIPE + ?HOLD - 1),
        {C1, L2} = use(Db),
        ?assertNot(dleam_pool:reopen_due(L2)),
        ?assertEqual(none, trigger(L2, Db)),
        ?assertEqual(3, attempts(Core)),
        %% 止めた間が過ぎたらまた時期:もう一度試す(ここも失敗)
        clock_set(Clock, ?RIPE + ?HOLD),
        {C1, L3} = use(Db),
        ?assert(dleam_pool:reopen_due(L3)),
        ?assertEqual(started, trigger(L3, Db)),
        ?assertEqual(5, attempts(Core)),
        %% 寿命の手前まで古い接続を使い回す
        clock_set(Clock, ?MAX_AGE - 1),
        {reuse, C1, L4} = borrow(Db),
        dleam_pool:checkin(L4, clean, none),
        %% 寿命を越えたら今の形:古い接続は閉じ、借りる時に新しい接続を開く
        clock_set(Clock, ?MAX_AGE),
        MonOld = erlang:monitor(process, C1),
        {new, C3, L5} = borrow(Db),
        ?assertNotEqual(C1, C3),
        receive {'DOWN', MonOld, process, C1, _} -> ok after ?NO_LINE_MS -> error(old_not_closed) end,
        dleam_pool:checkin(L5, broken, none)
    end) end) end}.

%% p6c1:database の枠(size)に空きが無ければ(新旧 2 本を持てない)裏の開きはしない。古い接続は使い続ける
p6_c_no_background_open_when_the_database_slots_are_full_test_() ->
    {timeout, 60, fun() -> with_core(fun(_) -> ok end, fun(Core) -> with_pool(#{size => 1}, fun(Db, Clock) ->
        C1 = first_conn(Db),
        clock_set(Clock, ?RIPE),
        {C1, L1} = use(Db),
        ?assert(dleam_pool:reopen_due(L1)),
        ?assertEqual(started, trigger(L1, Db)),
        ?assertEqual(1, attempts(Core)),
        ?assert(is_process_alive(C1)),
        {reuse, C1, L2} = borrow(Db),
        dleam_pool:checkin(L2, clean, none)
    end) end) end}.

%% p6c2:台の予算 N に満ちていれば裏の開きはしない(他の遊ぶ接続を閉じさせてまで開かない)。予算に空きができればできる
p6_c_no_background_open_when_the_host_budget_is_full_test_() ->
    {timeout, 60, fun() -> with_core(fun(_) -> ok end, fun(Core) -> with_pool(#{}, fun(Db, Clock) ->
        C1 = first_conn(Db),
        clock_set(Clock, ?RIPE),
        {C1, L1} = use(Db),
        %% 予算 = 今の数え(1 本も足せない)
        Full = dleam_pool:conns(),
        dleam_pool:set_budget(Full),
        ?assertEqual(started, trigger(L1, Db)),
        ?assertEqual(1, attempts(Core)),
        ?assert(is_process_alive(C1)),
        ?assertEqual(Full, dleam_pool:conns()),
        %% 他の遊ぶ接続を閉じさせてまでは開かない(同じ池の古い接続も、他の池の物も)
        ?assertEqual(#{idle => 1, busy => 0, waiting => 0}, idle_of(Db)),
        %% 空きができれば入れ替える
        dleam_pool:set_budget(Full + 1),
        {C1, L2} = use(Db),
        ?assertEqual(started, trigger(L2, Db)),
        ?assertEqual(2, attempts(Core))
    end) end) end}.

%% p6d:寿命を越えた接続は客に貸さない(裏の開きが間に合わなかった・起こされなかった接続も)。借りた客に新しい接続を開かせ、
%% 古い接続は閉じる
p6_d_a_connection_past_its_lifetime_is_not_lent_test_() ->
    {timeout, 60, fun() -> with_core(fun(_) -> ok end, fun(_Core) -> with_pool(#{}, fun(Db, Clock) ->
        C1 = first_conn(Db),
        clock_set(Clock, ?MAX_AGE),
        MonOld = erlang:monitor(process, C1),
        {new, C2, L} = borrow(Db),
        ?assertNotEqual(C1, C2),
        receive {'DOWN', MonOld, process, C1, _} -> ok after ?NO_LINE_MS -> error(old_not_closed) end,
        dleam_pool:checkin(L, broken, none)
    end) end) end}.

%% p6e:入れ替えの間に古い接続が借りられたら、古い接続は取引の終わりまで使われ、返ってきた時に遊ばせず閉じる
%% (新しい接続が遊んでいる。新旧 2 本のまま、遊ぶ接続は 1 本)
p6_e_a_lent_old_connection_is_closed_when_it_comes_back_test_() ->
    {timeout, 60, fun() -> with_core(fun(_) -> ok end, fun(_Core) -> with_pool(#{}, fun(Db, Clock) ->
        C1 = first_conn(Db),
        clock_set(Clock, ?RIPE),
        {C1, L1} = use(Db),
        {ok, New, NewLease} = dleam_pool:reopen_begin(L1),
        %% 入れ替えの最中に別の取引が古い接続を借りた
        {reuse, C1, L2} = borrow(Db),
        {ok, Sock, 7, 9, _, _} = dleam_ws:open_backend_keep(Db, ?ROLE, {key, {md5, <<"mat">>}}, conf(), false, true),
        ok = dleam_rawconn:give(New, Sock, #{be_pid => 7, be_key => 9}),
        ?assertEqual(ok, dleam_pool:reopen_done(NewLease)),
        ?assertEqual(#{idle => 1, busy => 1, waiting => 0}, idle_of(Db)),
        ?assert(is_process_alive(C1)),
        %% 返ってきたら閉じる
        MonOld = erlang:monitor(process, C1),
        dleam_pool:checkin(L2, clean, none),
        receive {'DOWN', MonOld, process, C1, _} -> ok after ?NO_LINE_MS -> error(old_not_closed) end,
        ?assertEqual(#{idle => 1, busy => 0, waiting => 0}, idle_of(Db)),
        {reuse, New, L3} = borrow(Db),
        dleam_pool:checkin(L3, clean, none)
    end) end) end}.

%% p6f:裏で開いている呼び手が落ちたら、新しい接続は閉じ(台の数えに残さない)、古い接続はそのまま。池は開き直しを止める
p6_f_a_dead_opener_leaves_no_connection_behind_test_() ->
    {timeout, 60, fun() -> with_core(fun(_) -> ok end, fun(_Core) -> with_pool(#{}, fun(Db, Clock) ->
        C1 = first_conn(Db),
        Before = dleam_pool:conns(),
        clock_set(Clock, ?RIPE),
        {C1, L1} = use(Db),
        Me = self(),
        Opener = spawn(fun() ->
            {ok, New, _} = dleam_pool:reopen_begin(L1),
            Me ! {began, New},
            receive stop -> ok end
        end),
        New = receive {began, N} -> N after ?NO_LINE_MS -> error(no_begin) end,
        ?assertEqual(Before + 1, dleam_pool:conns()),
        MonNew = erlang:monitor(process, New),
        exit(Opener, kill),
        receive {'DOWN', MonNew, process, New, _} -> ok after ?NO_LINE_MS -> error(new_not_closed) end,
        ?assert(wait_conns(Before)),
        ?assert(is_process_alive(C1)),
        ?assertEqual(#{idle => 1, busy => 0, waiting => 0}, idle_of(Db)),
        %% 池は止めている
        {C1, L2} = use(Db),
        ?assertNot(dleam_pool:reopen_due(L2))
    end) end) end}.

%% 数えが戻るのを待つ(接続のプロセスの終わりの 'EXIT' で戻る。待ちは eunit の timeout が守る)
wait_conns(N) ->
    case dleam_pool:conns() of
        N -> true;
        _ -> receive after 10 -> ok end, wait_conns(N)
    end.

wait_conns_le(N) ->
    case dleam_pool:conns() =< N of
        true -> true;
        false -> receive after 10 -> ok end, wait_conns_le(N)
    end.
