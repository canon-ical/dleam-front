%% 核の台(engine = core)の CPU の読み(便 C10f。Postgres は要らない。核のリポ host/FRONT.md の 5 と「経路表」)。
%% 縛るのは:
%%  1. 核か素かは経路表のクラスタの行の engine で選ぶ(自分のクラスタの行。無ければ pg)。backend の列の NULL では選ばない
%%  2. 素の台の統計の問いは今の 3 列のまま、`dleam.backend_cpu_ns` を読まない(素の PG ではテナントが SET できる placeholder)。
%%     核の台は 4 列目 `current_setting('dleam.backend_cpu_ns', true)::bigint`
%%  3. 核の台の CPU は統計の 4 列目の差から来る(新しい接続は 0 から、温まった接続は前の要求の終わりから)
%%  4. 核の台では /proc を一切読まない(dleam_cpu:read・read_user が 1 回も呼ばれない)。素の台では今のまま /proc を読む
%%     (対照:同じ数え方で素の台は 1 回以上読む)
-module(dleam_engine_test).
-include_lib("eunit/include/eunit.hrl").
-include_lib("epgsql/include/epgsql.hrl").
-include("dleam_ctx.hrl").

%% ---------------------------------------------------------------- /proc を読んだ回数を数える

%% Fun を流す間、dleam_cpu の全部の関数の呼びを数える(全 process。試験の間だけ)
reads(Fun) ->
    {module, dleam_cpu} = code:ensure_loaded(dleam_cpu),
    Self = self(),
    Tracer = spawn(fun() -> count(0, Self) end),
    erlang:trace_pattern({dleam_cpu, '_', '_'}, true, [global]),
    erlang:trace(all, true, [call, {tracer, Tracer}]),
    try
        Fun()
    after
        erlang:trace(all, false, [call]),
        erlang:trace_pattern({dleam_cpu, '_', '_'}, false, [global])
    end,
    Tracer ! {done, self()},
    receive {count, N} -> N after 2000 -> erlang:error(no_count) end.

count(N, Owner) ->
    receive
        {trace, _, call, {dleam_cpu, F, _}} when F =:= read; F =:= read_user -> count(N + 1, Owner);
        {trace, _, call, _} -> count(N, Owner);
        {done, From} -> From ! {count, N}, Owner ! {counted, N}
    end.

with_engine(Engine, Fun) ->
    Was = dleam_engine:get(),
    dleam_engine:set(Engine),
    try Fun() after dleam_engine:set(Was) end.

%% 自分の OS pid(/proc/<pid>/schedstat が読める。核の台の backend の番号が同じ番号の別の process に当たる形の代役)
os_pid() -> list_to_integer(os:getpid()).

%% ---------------------------------------------------------------- 1. 経路表の engine

route_setup(Over) ->
    dleam_route:setup_tables(),
    persistent_term:put(dleam_route_on, true),
    persistent_term:put(dleam_route_conf, maps:merge(#{cluster => <<"c1">>, clusters => #{}, id_domain => <<"dleam.io">>,
                                                       retry_after_s => 30, stale_retry_after_s => 5, ping_ms => 30000,
                                                       poll_ms => 60000}, Over)),
    ets:insert(dleam_route_tab, {'$version', -1}),
    ets:delete(dleam_route_tab, '$generation'),
    ets:delete(dleam_route_tab, '$clusters'),
    ets:insert(dleam_route_tab, {'$confirmed', erlang:system_time(millisecond)}).

diff(V, Clusters) ->
    #{<<"version">> => V, <<"full">> => true, <<"tenants">> => [], <<"clusters">> => Clusters}.

engine_comes_from_the_cluster_row_test() ->
    with_engine(pg, fun() ->
        route_setup(#{}),
        %% 自分のクラスタの行に engine = core → core
        applied = dleam_route:apply_diff(diff(1, [#{<<"name">> => <<"c1">>, <<"region">> => <<"nrt">>, <<"front_url">> => null,
                                                    <<"engine">> => <<"core">>}])),
        ?assertEqual(core, dleam_engine:get()),
        %% 他のクラスタの行の engine は自分の台に効かない
        applied = dleam_route:apply_diff(diff(2, [#{<<"name">> => <<"c1">>, <<"engine">> => <<"core">>},
                                                    #{<<"name">> => <<"c2">>, <<"engine">> => <<"pg">>}])),
        ?assertEqual(core, dleam_engine:get()),
        %% 自分の行に engine が無ければ設定の値のまま(pg で上書きしない。設定が pg なら pg、core なら core)
        applied = dleam_route:apply_diff(diff(3, [#{<<"name">> => <<"c1">>}, #{<<"name">> => <<"c2">>, <<"engine">> => <<"core">>}])),
        ?assertEqual(pg, dleam_engine:get()),
        %% 分からない値は pg
        applied = dleam_route:apply_diff(diff(4, [#{<<"name">> => <<"c1">>, <<"engine">> => <<"core">>}])),
        applied = dleam_route:apply_diff(diff(5, [#{<<"name">> => <<"c1">>, <<"engine">> => <<"mongo">>}])),
        ?assertEqual(pg, dleam_engine:get()),
        %% 自分の行がまだ届いていなければ替えない(設定の engine のまま)
        dleam_engine:set(core),
        applied = dleam_route:apply_diff(diff(6, [#{<<"name">> => <<"c2">>, <<"engine">> => <<"pg">>}])),
        ?assertEqual(core, dleam_engine:get()),
        ok
    end).

%% 設定が core で、自分の行に engine が無い(核のクラスタを engine 無しで足した)とき、核のまま ── /proc を 0 回しか読まない
%% (便 C10f r2、柏木 ゲート 2 P1-2)
config_core_survives_a_row_without_engine_test() ->
    Was = dleam_engine:conf(),
    try
        dleam_engine:set_conf(core),
        route_setup(#{}),
        N = reads(fun() ->
            %% engine の項が無い行・null の行は設定のまま
            applied = dleam_route:apply_diff(diff(1, [#{<<"name">> => <<"c1">>, <<"region">> => <<"nrt">>}])),
            ?assertEqual(core, dleam_engine:get()),
            applied = dleam_route:apply_diff(diff(2, [#{<<"name">> => <<"c1">>, <<"engine">> => null}])),
            ?assertEqual(core, dleam_engine:get()),
            %% その台の meter は /proc を読まない(核の台の近似の経路)
            Ctx = ctx(),
            atomics:put(Ctx, ?S_PID, os_pid()),
            atomics:put(Ctx, ?S_AUTHED, 1),
            Req = #{id => <<"i">>, at_us => 1, t0 => erlang:monotonic_time(microsecond), forwarded_from => undefined,
                    forwarded_to => undefined, peer_authed => false, request_bytes => 5, database => <<"db">>, role => <<"r">>,
                    kind => <<"single">>, statements => 1, ctx => Ctx, stmts => []},
            ?assertEqual(undefined, maps:get(cpu_ns, meter_row(Req)))
        end),
        ?assertEqual(0, N),
        %% 行に engine = pg が在れば行が勝つ。その行が engine を落とせば設定に戻る
        applied = dleam_route:apply_diff(diff(3, [#{<<"name">> => <<"c1">>, <<"engine">> => <<"pg">>}])),
        ?assertEqual(pg, dleam_engine:get()),
        applied = dleam_route:apply_diff(diff(4, [#{<<"name">> => <<"c1">>}])),
        ?assertEqual(core, dleam_engine:get()),
        %% 設定が pg なら行に無いとき pg
        dleam_engine:set_conf(pg),
        applied = dleam_route:apply_diff(diff(5, [#{<<"name">> => <<"c1">>, <<"engine">> => <<"core">>}])),
        ?assertEqual(core, dleam_engine:get()),
        applied = dleam_route:apply_diff(diff(6, [#{<<"name">> => <<"c1">>}])),
        ?assertEqual(pg, dleam_engine:get())
    after
        dleam_engine:set_conf(Was)
    end.

engine_default_is_pg_test() ->
    ?assertEqual(pg, dleam_engine:parse(null)),
    ?assertEqual(pg, dleam_engine:parse(<<"pg">>)),
    ?assertEqual(core, dleam_engine:parse(<<"core">>)).

%% ---------------------------------------------------------------- 2. 統計の問い

has(Bin, Sub) -> binary:match(Bin, Sub) =/= nomatch.

pg_query_never_reads_the_placeholder_test() ->
    %% 素の台の問いは今のまま:dleam.backend_cpu_ns も 4 つ目の列も無い
    Q = dleam_pg_text:wal_stats_query(pg),
    ?assertNot(has(Q, <<"backend_cpu_ns">>)),
    ?assertNot(has(dleam_pg_text:warm_stats_query(pg), <<"backend_cpu_ns">>)),
    ?assertEqual(<<>>, dleam_engine:cpu_column(pg)),
    %% 引数なしは今の台の engine に従う
    with_engine(pg, fun() -> ?assertEqual(Q, dleam_pg_text:wal_stats_query()) end).

core_query_adds_the_cpu_column_test() ->
    Q = dleam_pg_text:wal_stats_query(core),
    ?assert(has(Q, <<"pg_catalog.current_setting('dleam.backend_cpu_ns', true)::bigint">>)),
    %% 3 列の問いの 3 つ目(ページ)の後ろに足す(列の順は 4 つ目)
    ?assert(has(Q, <<"::bigint, pg_catalog.current_setting('dleam.backend_cpu_ns', true)::bigint from">>)),
    ?assert(has(dleam_pg_text:warm_stats_query(core), <<"backend_cpu_ns">>)),
    with_engine(core, fun() -> ?assertEqual(Q, dleam_pg_text:wal_stats_query()) end).

cell(null) -> <<-1:32/signed>>;
cell(V) -> B = integer_to_binary(V), <<(byte_size(B)):32, B/binary>>.

row3(W, F, P) -> <<3:16, (cell(W))/binary, (cell(F))/binary, (cell(P))/binary>>.
row4(W, F, P, C) -> <<4:16, (cell(W))/binary, (cell(F))/binary, (cell(P))/binary, (cell(C))/binary>>.

stats_rows_test() ->
    ?assertEqual({1, 2, 3}, dleam_pg_text:stats_row(row3(1, 2, 3))),
    ?assertEqual({1, 2, 3, 400}, dleam_pg_text:stats_row(row4(1, 2, 3, 400))),
    %% CPU が NULL(列が読めない)なら undefined。/proc へは落とさない
    ?assertEqual({1, 2, 3, undefined}, dleam_pg_text:stats_row(row4(1, 2, 3, null))),
    ?assertEqual(undefined, dleam_pg_text:stats_row(row4(1, null, 3, 4))),
    %% 差
    ?assertEqual(#{wal_bytes => 10, wal_fpi => 1, pages => 5}, dleam_pg_text:stats_delta({0, 0, 0}, {10, 1, 5})),
    ?assertEqual(#{wal_bytes => 10, wal_fpi => 1, pages => 5, cpu_before => 100, cpu_after => 900},
                 dleam_pg_text:stats_delta({0, 0, 0, 100}, {10, 1, 5, 900})),
    %% 統計が減った(消された)でも CPU の絶対値は返す
    ?assertEqual(#{wal_bytes => undefined, wal_fpi => undefined, pages => undefined, cpu_before => 100, cpu_after => 900},
                 dleam_pg_text:stats_delta({5, 0, 0, 100}, {1, 0, 0, 900})),
    ?assertEqual(#{wal_bytes => undefined, wal_fpi => undefined, pages => undefined, cpu_before => undefined, cpu_after => 900},
                 dleam_pg_text:stats_delta(undefined, {1, 0, 0, 900})).

%% ---------------------------------------------------------------- 3・4. HTTP の口(dleam_pg_text・dleam_exec)

ctx() -> atomics:new(?S_COUNT, []).

step(Type, Payload, St) ->
    case dleam_pg_text:handle_message(Type, Payload, sock, St) of
        {noaction, sock, St1} -> St1;
        {finish, Result, done, sock} -> {finished, Result}
    end.

steps([], St) -> St;
steps([{T, P} | Rest], St) -> steps(Rest, step(T, P, St)).

%% 1 要求の pipeline:頭の統計の問い(起点なし)→ BEGIN → 文 → COMMIT・確かめ・DISCARD → 終わりの統計の問い
pipeline(Engine, Before, After, Ctx, OsPid) ->
    St0 = dleam_pg_text:init(#{statements => [{<<"select 1">>, []}], 'begin' => <<"BEGIN">>, ref => make_ref(),
                               reply_to => self(), phase => Ctx, os_pid => OsPid, engine => Engine,
                               wal_stats => {true, undefined}}),
    Row = fun(undefined) -> []; (R) -> [{$T, <<>>}, {$D, R}, {$C, <<"SELECT 1", 0>>}] end,
    Msgs = Row(Before) ++ [{$Z, <<$I>>}]
        ++ [{$1, <<>>}, {$2, <<>>}, {$C, <<"BEGIN", 0>>},
            {$1, <<>>}, {$2, <<>>}, {$T, <<0:16>>}, {$D, <<1:16, 1:32, "1">>}, {$C, <<"SELECT 1", 0>>}, {$Z, <<$T>>},
            {$C, <<"COMMIT", 0>>}, {$Z, <<$I>>},
            {$T, <<>>}, {$D, <<2:16, 0:32, 0:32>>}, {$C, <<"SELECT 1", 0>>}, {$Z, <<$I>>},
            {$C, <<"DISCARD ALL", 0>>}, {$Z, <<$I>>}]
        ++ Row(After),
    {finished, {ok, Result}} = step($Z, <<$I>>, steps(Msgs, St0)),
    Result.

core_pipeline_takes_cpu_from_the_column_test() ->
    Ctx = ctx(),
    N = reads(fun() ->
        Result = pipeline(core, row4(100, 1, 10, 5000), row4(180, 2, 50, 9000), Ctx, os_pid()),
        ?assertMatch(#{wal_bytes := 80, wal_fpi := 1, pages := 40, cpu_before := 5000, cpu_after := 9000}, Result)
    end),
    ?assertEqual(0, N).

pg_pipeline_has_no_cpu_column_test() ->
    Result = pipeline(pg, row3(100, 1, 10), row3(180, 2, 50), ctx(), os_pid()),
    ?assertMatch(#{wal_bytes := 80, wal_fpi := 1, pages := 40}, Result),
    ?assertNot(maps:is_key(cpu_before, Result)),
    ?assertNot(maps:is_key(cpu_after, Result)).

%% 応答の上限で止めたとき、素の台は止める前の CPU を /proc から読み、核の台は読まない(対照)
overflow_pipeline(Engine, Ctx) ->
    Ref = make_ref(),
    St0 = dleam_pg_text:init(#{statements => [{<<"select big">>, []}], 'begin' => <<"BEGIN">>, ref => Ref,
                               reply_to => self(), phase => Ctx, max_bytes => 5, os_pid => os_pid(), engine => Engine,
                               wal_stats => {true, case Engine of core -> {0, 0, 0, 10}; pg -> {0, 0, 0} end}}),
    atomics:put(Ctx, ?S_PHASE, 1),
    St1 = steps([{$1, <<>>}, {$2, <<>>}, {$C, <<"BEGIN", 0>>}, {$1, <<>>}, {$2, <<>>}, {$T, <<0:16>>}], St0),
    step($D, <<1:16, 20:32, "01234567890123456789">>, St1).

overflow_reads_proc_only_on_a_plain_pg_test() ->
    Core = reads(fun() -> overflow_pipeline(core, ctx()) end),
    ?assertEqual(0, Core),
    Plain = reads(fun() -> overflow_pipeline(pg, ctx()) end),
    ?assert(Plain >= 1).

%% dleam_exec:core_cpu/3 ── 新しい接続は 0 から、温まった接続は前の要求の終わりの値から
core_cpu_test() ->
    Ctx = ctx(),
    put(dleam_phase, Ctx),
    try
        N = reads(fun() ->
            %% 新しい接続:起点は 0(開いた分も入れる)
            true = dleam_exec:core_cpu({new, 0}, {true, undefined}, {ok, #{cpu_before => 50, cpu_after => 9000}}),
            ?assertEqual(0, atomics:get(Ctx, ?S_CPU_BEFORE)),
            ?assertEqual(9000, atomics:get(Ctx, ?S_CPU_AFTER)),
            %% 温まった接続:起点は覚えていた前の終わりの値(4 つ目)
            atomics:put(Ctx, ?S_CPU_AFTER, 0),
            true = dleam_exec:core_cpu(reuse, {true, {1, 1, 1, 7000}}, {ok, #{cpu_before => 50, cpu_after => 9000}}),
            ?assertEqual(7000, atomics:get(Ctx, ?S_CPU_BEFORE)),
            ?assertEqual(9000, atomics:get(Ctx, ?S_CPU_AFTER)),
            %% 覚えていなければ頭の問いの値
            true = dleam_exec:core_cpu(reuse, {true, undefined}, {ok, #{cpu_before => 50, cpu_after => 9000}}),
            ?assertEqual(50, atomics:get(Ctx, ?S_CPU_BEFORE)),
            %% 終わりが読めなければ何も書かない(0 のまま = 計らなかった。/proc へは落とさない)
            atomics:put(Ctx, ?S_CPU_AFTER, 0),
            false = dleam_exec:core_cpu(reuse, {true, {1, 1, 1, 7000}}, {ok, #{cpu_after => undefined}}),
            false = dleam_exec:core_cpu({new, 0}, {true, undefined}, {exit, boom}),
            ?assertEqual(0, atomics:get(Ctx, ?S_CPU_AFTER)),
            %% 値が減った(別の backend の累計を起点にした)ときも書かない
            false = dleam_exec:core_cpu(reuse, {true, {1, 1, 1, 9500}}, {ok, #{cpu_after => 9000}}),
            ?assertEqual(0, atomics:get(Ctx, ?S_CPU_AFTER))
        end),
        ?assertEqual(0, N)
    after
        erase(dleam_phase)
    end.

%% 温まった接続:要求の間にその接続で流れた分(ROLLBACK・DISCARD ALL・確かめの sync)の CPU は次の要求に付かない
%% (便 C10f r2、柏木 ゲート 2 P1-1)。核の台は終わりの値を起点に覚えず、次の要求の頭の問いで読み直す。素の台は今のまま
warm_origin_is_reread_on_a_core_node_test() ->
    Ctx = ctx(),
    put(dleam_phase, Ctx),
    OsPid = os_pid() + 1000000,
    Table = dleam_guard_last_wal,
    Owner = case ets:whereis(Table) of
                undefined -> spawn(fun() -> ets:new(Table, [named_table, public]), receive stop -> ok end end);
                _ -> undefined
            end,
    timer:sleep(20),
    try
        %% 要求 1 は CPU 5000 で終わる(終わりの統計の 4 列目)
        Outcome = {ok, #{wal_after => {200, 2, 60, 5000}, cpu_before => 100, cpu_after => 5000}},
        %% 核の台:覚えない → 次の要求(温まった接続)の起点は頭の問いで読む(未定)
        dleam_exec:remember_base(core, OsPid, Outcome),
        ?assertEqual(undefined, dleam_guard:last_wal(OsPid)),
        ?assertEqual({true, undefined}, dleam_exec:stats_base(conn, reuse, OsPid, core)),
        %% 間に ROLLBACK・DISCARD ALL で 5000 → 7000。要求 2 は頭の問いが 7000、終わりが 9000:付くのは 2000(4000 でない)
        Result = pipeline(core, row4(100, 1, 10, 7000), row4(180, 2, 50, 9000), Ctx, OsPid),
        ?assertMatch(#{cpu_before := 7000, cpu_after := 9000}, Result),
        true = dleam_exec:core_cpu(reuse, {true, undefined}, {ok, Result}),
        ?assertEqual(7000, atomics:get(Ctx, ?S_CPU_BEFORE)),
        ?assertEqual(9000, atomics:get(Ctx, ?S_CPU_AFTER)),
        %% 対照:素の台は終わりの値を覚える(WAL の見張りの起点。今のまま)
        dleam_exec:remember_base(pg, OsPid, Outcome),
        ?assertEqual({200, 2, 60, 5000}, dleam_guard:last_wal(OsPid)),
        %% 覚えた後に核に替わって覚え直したら忘れる
        dleam_exec:remember_base(core, OsPid, Outcome),
        ?assertEqual(undefined, dleam_guard:last_wal(OsPid))
    after
        ets:delete(Table, OsPid),
        Owner =/= undefined andalso (Owner ! stop),
        erase(dleam_phase)
    end.

%% ---------------------------------------------------------------- WAL の配り(dleam_guard)は核の台では止める

guard_does_not_read_proc_on_a_core_node_test() ->
    persistent_term:put(dleam_guard_on, true),
    Ctx = ctx(),
    put(dleam_phase, Ctx),
    try
        Core = reads(fun() ->
            with_engine(core, fun() ->
                ok = dleam_guard:watch(os_pid(), self(), <<"db">>),
                ok = dleam_guard:unwatch(os_pid(), <<"db">>, 100)
            end)
        end),
        ?assertEqual(0, Core),
        %% 対照:素の台は watch・unwatch のたびに CPU を読む
        Plain = reads(fun() ->
            with_engine(pg, fun() ->
                ok = dleam_guard:watch(os_pid(), self(), <<"db">>),
                ok = dleam_guard:unwatch(os_pid(), <<"db">>, 100)
            end)
        end),
        ?assert(Plain >= 2)
    after
        erase(dleam_phase),
        persistent_term:erase(dleam_guard_on)
    end.

%% ---------------------------------------------------------------- 対話の口(dleam_ws)

ws_st(Engine) ->
    #{engine => Engine, be_pid => os_pid(), cpu_last => undefined, tx_cpu => 0, stats_prev => {0, 0, 0, 1000},
      txm => #{cpu0 => 1000, wal_bytes => 0, wal_fpi => undefined, pages => undefined}}.

ws_core_cpu_comes_from_the_stats_column_test() ->
    N = reads(fun() ->
        %% 取引の終わりの統計の問い(確かめの 2 つ目の問いの行)の 4 列目が CPU の終わり
        Rows = [[], [[<<"130">>, <<"2">>, <<"60">>, <<"6000">>]]],
        St = dleam_ws:note_stats(Rows, ws_st(core)),
        #{txm := Txm} = St,
        ?assertEqual({5000, schedstat}, dleam_ws:tx_cpu(St, Txm)),
        ?assertMatch(#{cpu_last := 6000, stats_prev := {130, 2, 60, 6000}}, St),
        ?assertMatch(#{wal_bytes := 130, wal_fpi := 2, pages := 60}, Txm),
        %% session の取引の外の分:最後の累計から取引の分を引く
        ?assertEqual(6000 - 4000, dleam_ws:session_cpu(St#{tx_cpu := 4000})),
        %% CPU が読めなかった取引は NULL(/proc へは落とさない)
        Bad = dleam_ws:note_stats([[], [[<<"130">>, <<"2">>, <<"60">>, null]]], ws_st(core)),
        #{txm := BadTxm} = Bad,
        ?assertEqual({undefined, none}, dleam_ws:tx_cpu(Bad, BadTxm)),
        %% 統計の問い自体が読めなかった取引も
        None = dleam_ws:note_stats([], ws_st(core)),
        #{txm := NoneTxm} = None,
        ?assertEqual({undefined, none}, dleam_ws:tx_cpu(None, NoneTxm)),
        ?assertEqual(undefined, dleam_ws:session_cpu(ws_st(core)))
    end),
    ?assertEqual(0, N).

ws_plain_pg_reads_proc_test() ->
    St = (ws_st(pg))#{stats_prev := {0, 0, 0}},
    N = reads(fun() ->
        {Cpu, Src} = dleam_ws:tx_cpu(St, #{cpu0 => 0}),
        ?assert(is_integer(Cpu)),
        ?assert(lists:member(Src, [schedstat, stat])),
        ?assert(is_integer(dleam_ws:session_cpu(St)))
    end),
    ?assert(N >= 2).

%% ---------------------------------------------------------------- 計量の kill した要求の近似

meter_build_does_not_read_proc_for_a_core_request_test() ->
    Ctx = ctx(),
    atomics:put(Ctx, ?S_PID, os_pid()),
    atomics:put(Ctx, ?S_AUTHED, 1),
    Req = #{id => <<"i">>, at_us => 1, t0 => erlang:monotonic_time(microsecond), forwarded_from => undefined,
            forwarded_to => undefined, peer_authed => false, request_bytes => 5, database => <<"db">>, role => <<"r">>,
            kind => <<"single">>, statements => 1, ctx => Ctx, stmts => []},
    Plain = reads(fun() -> meter_row(Req) end),
    %% 素の台で kill された要求(CPU の終わりが 0):今の値で近似する
    ?assert(Plain >= 1),
    atomics:put(Ctx, ?S_CPU_SRC, ?CPU_SRC_CORE),
    Row = meter_row(Req),
    N = reads(fun() -> meter_row(Req) end),
    ?assertEqual(0, N),
    ?assertEqual(undefined, maps:get(cpu_ns, Row)),
    %% 核の台の読めた値は記録の cpu_source = schedstat(CHECK の値が足りる)
    atomics:put(Ctx, ?S_CPU_BEFORE, 1000),
    atomics:put(Ctx, ?S_CPU_AFTER, 4000),
    Row2 = meter_row(Req),
    ?assertEqual(3000, maps:get(cpu_ns, Row2)),
    ?assertEqual(schedstat, maps:get(cpu_src, Row2)).

%% 核の台で dleam_exec:run/9 の前に終わった要求(S_PID は立ったが、CPU の出どころの印はまだ 0:DDL の口の断り・確かめの問いの
%% 失敗・その間の締め切りの kill)も /proc を読まず、CPU は NULL(柏木 C10f ゲート 2)
meter_build_does_not_read_proc_before_run_on_a_core_node_test() ->
    Ctx = ctx(),
    atomics:put(Ctx, ?S_PID, os_pid()),
    atomics:put(Ctx, ?S_AUTHED, 1),
    Req = #{id => <<"i">>, at_us => 1, t0 => erlang:monotonic_time(microsecond), forwarded_from => undefined,
            forwarded_to => undefined, peer_authed => false, request_bytes => 5, database => <<"db">>, role => <<"r">>,
            kind => <<"single">>, statements => 1, ctx => Ctx, stmts => []},
    with_engine(core, fun() ->
        N = reads(fun() -> meter_row(Req) end),
        ?assertEqual(0, N),
        ?assertEqual(undefined, maps:get(cpu_ns, meter_row(Req)))
    end).

meter_row(Req) ->
    put(dleam_req, Req),
    persistent_term:put(dleam_meter_enabled, true),
    Self = self(),
    Writer = spawn(fun() -> receive {'$gen_cast', {record, Row}} -> Self ! {row, Row} end end),
    register(dleam_meter, Writer),
    try
        dleam_meter:finish(500, <<"error">>, <<>>, <<>>, 5, []),
        receive {row, Row} -> Row after 1000 -> erlang:error(no_row) end
    after
        persistent_term:erase(dleam_meter_enabled),
        catch unregister(dleam_meter)
    end.
