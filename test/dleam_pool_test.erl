%% プールの単体試験(Postgres は要らない:接続のプロセスは開くだけで繋がない)。
-module(dleam_pool_test).
-include_lib("eunit/include/eunit.hrl").

registry() ->
    case whereis(dleam_pool_registry) of
        undefined ->
            {ok, _} = dleam_pool:start_registry(#{size => 1, wait_ms => 200, idle_ms => 60000,
                                                  auth_ttl_ms => 60000, max_age_ms => 60000}),
            ok;
        _ -> ok
    end.

pool_of(Key) ->
    case ets:lookup(dleam_pools, Key) of
        [{_, Pid}] -> Pid;
        [] -> none
    end.

%% monitor は畳む引き金の前に張る(後に張ると、先に終わったプロセスの DOWN の理由は noproc になる)
wait_down(Mon, Pid) ->
    receive {'DOWN', Mon, process, Pid, Reason} -> Reason after 2000 -> timeout end.

%% 認証が通らなかった database のプールは、返した時点で畳まれ、ETS の行も消える(P1-2)
unverified_pool_is_retired_test() ->
    registry(),
    Key = {<<"no_db">>, app},
    {ok, _Conn, Lease, {new, _}} = dleam_pool:checkout(<<"no_db">>, <<"no_role">>, <<"wrong">>),
    Pid = pool_of(Key),
    ?assert(is_pid(Pid)),
    Mon = erlang:monitor(process, Pid),
    dleam_pool:checkin(Lease, broken, none),
    ?assertEqual(normal, wait_down(Mon, Pid)),
    ?assertEqual(none, pool_of(Key)),
    %% 同じ鍵で来れば新しいプールが立つ
    {ok, _, Lease2, {new, _}} = dleam_pool:checkout(<<"no_db">>, <<"no_role">>, <<"wrong">>),
    Pid2 = pool_of(Key),
    ?assert(is_pid(Pid2) andalso Pid2 =/= Pid),
    Mon2 = erlang:monitor(process, Pid2),
    dleam_pool:checkin(Lease2, broken, none),
    ?assertEqual(normal, wait_down(Mon2, Pid2)),
    ?assertEqual(none, pool_of(Key)).

%% 借り手が SCRAM の途中で死んでも(締め切りの kill)、認証の通っていないプールは残らない
unverified_pool_is_retired_when_borrower_dies_test() ->
    registry(),
    Key = {<<"no_db">>, app},
    Self = self(),
    Borrower = spawn(fun() ->
                         {ok, _, _, {new, _}} = dleam_pool:checkout(<<"no_db">>, <<"killed">>, <<"x">>),
                         Self ! checked_out,
                         receive stop -> ok end
                     end),
    receive checked_out -> ok after 2000 -> error(no_checkout) end,
    Pid = pool_of(Key),
    Mon = erlang:monitor(process, Pid),
    %% monitor の信号がプールに届いてから借り手を殺す。erlang の信号の順は送り手と受け手の組ごとにしか決まらず、
    %% 借り手の DOWN が monitor の信号より先にプールで捌かれると、畳んだ後に届いた monitor は noproc になる。
    %% is_process_alive/1 は、それより前に送った信号が届いた後の生死を返す(借り手が生きている間にプールが生きていた印にもなる)
    ?assert(is_process_alive(Pid)),
    ?assert(is_process_alive(Borrower)),
    exit(Borrower, kill),
    ?assertEqual(normal, wait_down(Mon, Pid)),
    ?assertEqual(none, pool_of(Key)).

%% 認証の通ったプールは、接続を返した後も残る
verified_pool_stays_test() ->
    registry(),
    Key = {<<"db">>, app},
    {ok, _, Lease, {new, Hash}} = dleam_pool:checkout(<<"db">>, <<"tenant">>, <<"pass">>),
    Pid = pool_of(Key),
    dleam_pool:checkin(Lease, clean, Hash),
    ?assertEqual(#{idle => 1, busy => 0, waiting => 0}, gen_server:call(Pid, stats)),
    ?assertEqual(Pid, pool_of(Key)),
    %% 同じ password なら遊んでいる接続をそのまま貸す
    {ok, _, Lease2, reuse} = dleam_pool:checkout(<<"db">>, <<"tenant">>, <<"pass">>),
    dleam_pool:checkin(Lease2, clean, none),
    ?assert(is_process_alive(Pid)).

%% ---- role をまたぐ枠(database ごとに 1 つ。契約 2026-11-20_03 roles 便)

%% 試しごとにプールの大きさを替える(プールは起きるときに conf を読む。試しごとに別の database の名で)
with_size(Size, Fun) ->
    registry(),
    Old = persistent_term:get(dleam_pool_conf),
    persistent_term:put(dleam_pool_conf, Old#{size := Size}),
    try Fun() after persistent_term:put(dleam_pool_conf, Old) end.

%% 持ち主の role と発行した role は同じ database の 1 つのプール(枠を分け合う)
roles_share_one_pool_test() ->
    with_size(1, fun() ->
        Db = <<"share_db">>,
        {ok, _, L1, {new, H1}} = dleam_pool:checkout(Db, <<"share_db">>, <<"p1">>),
        ?assertEqual({Db, app}, dleam_pool:pool_key(Db, <<"share_db__ro">>)),
        ?assertEqual(dleam_pool:pool_key(Db, <<"share_db">>), dleam_pool:pool_key(Db, <<"share_db__ro">>)),
        %% 枠は database に 1(size 1):別の role の要求は待って busy
        ?assertEqual({error, busy}, dleam_pool:checkout(Db, <<"share_db__ro">>, <<"p2">>)),
        ?assertEqual({error, busy}, dleam_pool:checkout_slot(Db, <<"share_db__rw">>)),
        dleam_pool:checkin(L1, clean, H1),
        %% 返せば別の role が取れる。遊んでいる接続(持ち主の)は閉じてから開く:接続は role をまたいで size 本のまま
        {ok, _, L2, {new, H2}} = dleam_pool:checkout(Db, <<"share_db__ro">>, <<"p2">>),
        Pid = pool_of({Db, app}),
        ?assertEqual(#{idle => 0, busy => 1, waiting => 0}, gen_server:call(Pid, stats)),
        dleam_pool:checkin(L2, clean, H2),
        ?assertEqual(#{idle => 1, busy => 0, waiting => 0}, gen_server:call(Pid, stats)),
        %% 持ち主の role に戻ると、遊んでいる接続は ro の物なので使わず(照合も別)、新しい接続で SCRAM
        {ok, _, L3, {new, _}} = dleam_pool:checkout(Db, <<"share_db">>, <<"p1">>),
        ?assertEqual(#{idle => 0, busy => 1, waiting => 0}, gen_server:call(Pid, stats)),
        dleam_pool:checkin(L3, broken, none)
    end).

%% 同じ role・同じ password なら遊んでいる接続を使う。別の role の印は使えない(role と password の組で覚える)
verified_mark_is_per_role_test() ->
    with_size(2, fun() ->
        Db = <<"mark_db">>,
        {ok, _, La, {new, Ha}} = dleam_pool:checkout(Db, <<"mark_db">>, <<"same">>),
        {ok, _, Lb, {new, Hb}} = dleam_pool:checkout(Db, <<"mark_db__ro">>, <<"same">>),
        dleam_pool:checkin(La, clean, Ha), dleam_pool:checkin(Lb, clean, Hb),
        Pid = pool_of({Db, app}),
        ?assertEqual(#{idle => 2, busy => 0, waiting => 0}, gen_server:call(Pid, stats)),
        {ok, _, L1, reuse} = dleam_pool:checkout(Db, <<"mark_db__ro">>, <<"same">>),
        {ok, _, L2, reuse} = dleam_pool:checkout(Db, <<"mark_db">>, <<"same">>),
        dleam_pool:checkin(L1, clean, none), dleam_pool:checkin(L2, clean, none),
        %% 接続の数は role が 2 つでも size(2)を超えない:3 つ目の role が来れば遊んでいる 1 本を閉じて開く
        {ok, _, L3, {new, _}} = dleam_pool:checkout(Db, <<"mark_db__rw">>, <<"same">>),
        ?assertEqual(#{idle => 1, busy => 1, waiting => 0}, gen_server:call(Pid, stats)),
        dleam_pool:checkin(L3, broken, none)
    end).

%% 遊んでいる接続を閉じて別の role の接続を開く時は、閉じた接続のプロセスが終わるのを待ってから新しい接続を貸す
%% (ゲート 2 roles の P1-3:閉じる cast を待たずに開くと、古い backend が PG の側で抜ける前に新しい backend が数えられ、
%% database の接続が一瞬 size + 1 本になる)。閉じた接続は、新しい接続を貸した時点で終わっている
closed_idle_connection_is_gone_before_the_next_one_is_lent_test() ->
    with_size(1, fun() ->
        Db = <<"cw_db">>,
        {ok, Old, L1, {new, H1}} = dleam_pool:checkout(Db, <<"cw_db">>, <<"p1">>),
        dleam_pool:checkin(L1, clean, H1),
        {ok, _, L2, {new, _}} = dleam_pool:checkout(Db, <<"cw_db__ro">>, <<"p2">>),
        ?assertNot(is_process_alive(Old)),
        dleam_pool:checkin(L2, broken, none)
    end).

%% 閉じるのが遅い接続(プロセスが止まっている)は、500 ms まで待ってから貸す(待たずに貸す build は、この間に新しい接続を開く)
%% 便 C4(設計 D1 4.1 の 5):閉じ終えるのを待つのは池でなく借り手。閉じた接続のプロセスが終わるまで新しい接続を貸さず
%% (database の数は size のまま)、その間も池は答える(stats が返る)。終われば待っていた借り手に貸す
close_of_a_slow_connection_is_awaited_test() ->
    registry(),
    Old0 = persistent_term:get(dleam_pool_conf),
    persistent_term:put(dleam_pool_conf, Old0#{size := 1, wait_ms := 5000}),
    try
        Db = <<"cws_db">>,
        {ok, Old, L1, {new, H1}} = dleam_pool:checkout(Db, <<"cws_db">>, <<"p1">>),
        dleam_pool:checkin(L1, clean, H1),
        true = erlang:suspend_process(Old),
        Self = self(),
        spawn(fun() -> Self ! {got, dleam_pool:checkout(Db, <<"cws_db__ro">>, <<"p2">>)} end),
        Pid = pool_of({Db, app}),
        %% 借り手は待ち手に並び、池は答える(閉じた接続はまだ終わっていない)
        ?assert(until(fun() -> maps:get(waiting, gen_server:call(Pid, stats, 1000)) =:= 1 end, 100)),
        ?assert(is_process_alive(Old)),
        receive {got, Early} -> ?assertEqual(not_yet, Early) after 0 -> ok end,
        erlang:resume_process(Old),
        receive
            {got, {ok, _, L2, {new, _}}} ->
                ?assertNot(is_process_alive(Old)),
                dleam_pool:checkin(L2, broken, none)
        after 3000 -> ?assert(false)
        end
    after
        persistent_term:put(dleam_pool_conf, Old0)
    end.

until(F, N) ->
    case F() of
        true -> true;
        false when N > 0 -> receive after 20 -> ok end, until(F, N - 1);
        false -> false
    end.

%% DDL の口の role は別のプール(枠は dleam_ddl の concurrency)。アプリの側の枠を使わない
ddl_role_has_its_own_pool_test() ->
    with_size(1, fun() ->
        ok = dleam_ddl:start(#{role_prefix => <<"dleam_ddl_">>, deadline_ms => 1000, base_deadline_ms => 1000,
                               statement_timeout_ms => 1000, concurrency => 1, ddl_target => #{}}),
        Db = <<"ddl_db">>,
        {ok, _, L1, {new, H1}} = dleam_pool:checkout(Db, <<"ddl_db">>, <<"app">>),
        ?assertEqual({Db, <<"dleam_ddl_ddl_db">>}, dleam_pool:pool_key(Db, <<"dleam_ddl_ddl_db">>)),
        {ok, _, L2, {new, H2}} = dleam_pool:checkout(Db, <<"dleam_ddl_ddl_db">>, <<"ddl">>),
        ?assertNotEqual(pool_of({Db, app}), pool_of({Db, <<"dleam_ddl_ddl_db">>})),
        dleam_pool:checkin(L1, clean, H1), dleam_pool:checkin(L2, clean, H2)
    end).

%% forget_role:その role の印と遊んでいる接続を捨てる。ほかの role の物は残る。借り出し中の接続は返ってきた時に閉じる
forget_role_test() ->
    with_size(2, fun() ->
        Db = <<"forget_db">>,
        {ok, _, La, {new, Ha}} = dleam_pool:checkout(Db, <<"forget_db">>, <<"pa">>),
        {ok, _, Lb, {new, Hb}} = dleam_pool:checkout(Db, <<"forget_db__ro">>, <<"pb">>),
        dleam_pool:checkin(La, clean, Ha), dleam_pool:checkin(Lb, clean, Hb),
        Pid = pool_of({Db, app}),
        ok = dleam_pool:forget_role(Db, <<"forget_db__ro">>),
        ?assertEqual(#{idle => 1, busy => 0, waiting => 0}, gen_server:call(Pid, stats)),
        %% ro は同じ password でも新しい接続(印が無い)。持ち主の接続と印は残っている
        {ok, _, Lc, {new, Hc}} = dleam_pool:checkout(Db, <<"forget_db__ro">>, <<"pb">>),
        {ok, _, Ld, reuse} = dleam_pool:checkout(Db, <<"forget_db">>, <<"pa">>),
        dleam_pool:checkin(Ld, clean, none),
        %% 借り出し中に forget:返ってきた接続は閉じ、印は書かない(回す前の password で開いた物)
        ok = dleam_pool:forget_role(Db, <<"forget_db__ro">>),
        _ = gen_server:call(Pid, stats),
        dleam_pool:checkin(Lc, clean, Hc),
        ?assertEqual(#{idle => 1, busy => 0, waiting => 0}, gen_server:call(Pid, stats)),
        {ok, _, Le, {new, _}} = dleam_pool:checkout(Db, <<"forget_db__ro">>, <<"pb">>),
        dleam_pool:checkin(Le, broken, none),
        %% プールの無い (database, role) の forget は何もしない
        ok = dleam_pool:forget_role(<<"no_pool_db">>, <<"x">>)
    end).

%% 知らせの file(dleam_forget):database と role の 2 行を読んで forget_role を呼び、file を消す。形の違う file も消す
forget_notice_files_test() ->
    with_size(2, fun() ->
        Db = <<"notice_db">>,
        {ok, _, La, {new, Ha}} = dleam_pool:checkout(Db, <<"notice_db__ro">>, <<"pb">>),
        dleam_pool:checkin(La, clean, Ha),
        Pid = pool_of({Db, app}),
        ?assertEqual(#{idle => 1, busy => 0, waiting => 0}, gen_server:call(Pid, stats)),
        Dir = filename:join("build", "dleam-forget-test-" ++ integer_to_list(erlang:unique_integer([positive]))),
        ok = filelib:ensure_path(Dir),
        ok = file:write_file(filename:join(Dir, "a.1"), <<"notice_db\nnotice_db__ro\n">>),
        ok = file:write_file(filename:join(Dir, "bad.1"), <<"Not A Name\nx\n">>),
        ok = file:write_file(filename:join(Dir, "half.tmp"), <<"notice_db\nnotice_db__ro\n">>),
        Mon = erlang:monitor(process, Pid),
        ?assertEqual(2, dleam_forget:scan(Dir)),
        %% その role の印と接続を全部捨てた database のプールは、何も無くなったので畳まれる
        ?assertEqual(normal, wait_down(Mon, Pid)),
        ?assertEqual(none, pool_of({Db, app})),
        ?assertEqual({ok, ["half.tmp"]}, file:list_dir(Dir)),
        ok = file:delete(filename:join(Dir, "half.tmp")), ok = file:del_dir(Dir)
    end).

%% ---- 接続の寿命(pool.max_age_ms。便 Txr2)
%% 核は session を壁時計の上限(WBX_SESSION_LIMIT_S)で切る。前段は寿命を越えた接続を使い回さず、閉じて新しい接続を開く。
%% 寿命は時計を待たずに、寿命 0(開いた瞬間に越えている)と寿命 1 時間(試しの間は越えない)で見分ける

with_max_age(MaxAge, Fun) ->
    registry(),
    Old = persistent_term:get(dleam_pool_conf),
    persistent_term:put(dleam_pool_conf, Old#{max_age_ms := MaxAge, size := 1}),
    try Fun() after persistent_term:put(dleam_pool_conf, Old) end.

%% 寿命を越えた接続は使い回さない:同じ password でも新しい接続で、古い接続は閉じる(接続の数は size 1 のまま)
aged_conn_is_not_reused_test() ->
    with_max_age(0, fun() ->
        Db = <<"age_old_db">>,
        {ok, C1, L1, {new, H1}} = dleam_pool:checkout(Db, <<"age_old_db">>, <<"p">>),
        Mon = erlang:monitor(process, C1),
        dleam_pool:checkin(L1, clean, H1),
        {ok, C2, L2, Kind} = dleam_pool:checkout(Db, <<"age_old_db">>, <<"p">>),
        ?assertMatch({new, _}, Kind),
        ?assert(C2 =/= C1),
        ?assertNotEqual(timeout, wait_down(Mon, C1)),
        ?assertEqual(#{idle => 0, busy => 1, waiting => 0}, gen_server:call(pool_of({Db, app}), stats)),
        dleam_pool:checkin(L2, broken, none)
    end).

%% 寿命の内の接続は今まで通り使い回す(同じ接続のプロセス)
young_conn_is_reused_test() ->
    with_max_age(3600000, fun() ->
        Db = <<"age_young_db">>,
        {ok, C1, L1, {new, H1}} = dleam_pool:checkout(Db, <<"age_young_db">>, <<"p">>),
        dleam_pool:checkin(L1, clean, H1),
        {ok, C2, L2, reuse} = dleam_pool:checkout(Db, <<"age_young_db">>, <<"p">>),
        ?assertEqual(C1, C2),
        ?assert(is_process_alive(C1)),
        dleam_pool:checkin(L2, clean, none)
    end).

%% 寿命で閉じるのは自分のプールの接続だけ:他のテナントのプールの遊んでいる接続と印は残り、そのまま使い回せる
aged_drop_keeps_other_tenants_test() ->
    Other = <<"age_other_db">>,
    {Co, Ho} = with_max_age(3600000, fun() ->
        {ok, C, L, {new, H}} = dleam_pool:checkout(Other, <<"age_other_db">>, <<"q">>),
        dleam_pool:checkin(L, clean, H),
        {C, H}
    end),
    OtherPid = pool_of({Other, app}),
    ?assertEqual(#{idle => 1, busy => 0, waiting => 0}, gen_server:call(OtherPid, stats)),
    with_max_age(0, fun() ->
        Db = <<"age_mine_db">>,
        {ok, C1, L1, {new, H1}} = dleam_pool:checkout(Db, <<"age_mine_db">>, <<"p">>),
        Mon = erlang:monitor(process, C1),
        dleam_pool:checkin(L1, clean, H1),
        {ok, _, L2, {new, _}} = dleam_pool:checkout(Db, <<"age_mine_db">>, <<"p">>),
        ?assertNotEqual(timeout, wait_down(Mon, C1)),
        dleam_pool:checkin(L2, broken, none)
    end),
    ?assertEqual(#{idle => 1, busy => 0, waiting => 0}, gen_server:call(OtherPid, stats)),
    ?assert(is_process_alive(Co)),
    {ok, Co2, Lo, reuse} = dleam_pool:checkout(Other, <<"age_other_db">>, <<"q">>),
    ?assertEqual(Co, Co2),
    _ = Ho,
    dleam_pool:checkin(Lo, clean, none).

%% --- 便 C4r2:認証の 1 本の待ち手の列(P1-2)・池の閉じの守り(P1-4)・池が落ちた時の漏れ(P1-6) ---

%% 台の予算を「今の数え + Extra」にして F を流す(終われば limits.core_conns の既定に戻す)
with_budget(Extra, F) ->
    registry(),
    %% 前の試験の遊ぶ接続を捨てる(残っていると registry が待ち手のために閉じさせ、数えが減って待ち手に渡る)。
    %% 数えは閉じた接続の 'EXIT' で減るので、落ち着くまで待つ
    dleam_pool:flush_all(),
    ?assert(until(fun() -> ets:info(dleam_pool_idle, size) =:= 0 end, 100)),
    settle(dleam_pool:conns(), 20),
    dleam_pool:set_budget(dleam_pool:conns() + Extra),
    try F() after dleam_pool:set_budget(undefined) end.

settle(_, 0) -> ok;
settle(Last, N) ->
    receive after 50 -> ok end,
    case dleam_pool:conns() of
        Last -> ok;
        Now -> settle(Now, N - 1)
    end.

%% 認証の 1 本を取って持つ session の代わり。give で返す
holder(WaitMs) ->
    Self = self(),
    Pid = spawn(fun() ->
                    R = dleam_pool:auth_take(WaitMs),
                    Self ! {took, self(), R},
                    receive give -> dleam_pool:auth_give(), Self ! {gave, self()} end,
                    receive stop -> ok end
                end),
    Pid.

took(Pid) ->
    receive {took, Pid, R} -> R after 3000 -> timeout end.

give(Pid) ->
    Pid ! give,
    receive {gave, Pid} -> ok after 1000 -> timeout end.

auth_queue() ->
    gen_server:call(dleam_pool_registry, auth_queue).

%% 締め切りが渡す前に来た:待ち手は full で列から抜け、後で空いた 1 本は列に残った誰にも渡らない(列も待ち手の数も 0)
auth_wait_expires_before_handing_test() ->
    with_budget(1, fun() ->
        Base = dleam_pool:conns(),
        P1 = holder(5000),
        ok = took(P1),
        P2 = holder(100),
        ?assert(until(fun() -> dleam_pool:auth_waiting() =:= 1 end, 100)),
        sys:suspend(dleam_pool_registry),
        receive after 200 -> ok end,          % P2 の締め切りの知らせが先に届く
        P1 ! give,                            % その後に 1 本が返る
        sys:resume(dleam_pool_registry),
        ?assertEqual(full, took(P2)),
        receive {gave, P1} -> ok after 1000 -> ?assert(false) end,
        ?assertEqual(#{queued => 0, waiters => 0, evicting => 0, holders => 0}, auth_queue()),
        ?assertEqual(0, dleam_pool:auth_waiting()),
        ?assertEqual(Base, dleam_pool:conns()),
        %% 空いた 1 本はすぐ取れる
        P3 = holder(0),
        ?assertEqual(ok, took(P3)),
        ok = give(P3),
        %% auth_give は cast(非同期)で、gave はその直後に届く。registry の call を 1 つ挟んでから数えを読む(holder の cast は gave より先に
        %% registry の mailbox に入っているので、この call の前に処理される)。挟まないと 1 本が残って見える(H7:binbox で dleam_pool_test だけを
        %% 40 回流して 4 回落ちた揺れ。H4r2 のゲートの P1-4 の「1 回だけの 1 failures」。上の 361 行は直前の auth_queue() で揺れない)
        _ = auth_queue(),
        ?assertEqual(Base, dleam_pool:conns())
    end).

%% 締め切りが渡した直後に来た:待ち手は ok で 1 本を持ち、後から来た締め切りの知らせは捨てられる(列は 0、持つ印は残る)
auth_wait_expires_right_after_handing_test() ->
    with_budget(1, fun() ->
        Base = dleam_pool:conns(),
        P1 = holder(5000),
        ok = took(P1),
        P2 = holder(100),
        ?assert(until(fun() -> dleam_pool:auth_waiting() =:= 1 end, 100)),
        sys:suspend(dleam_pool_registry),
        P1 ! give,                            % 1 本が返る知らせが先に届き
        receive after 200 -> ok end,          % その後に P2 の締め切りの知らせが届く
        sys:resume(dleam_pool_registry),
        ?assertEqual(ok, took(P2)),
        receive {gave, P1} -> ok after 1000 -> ?assert(false) end,
        ?assertEqual(#{queued => 0, waiters => 0, evicting => 0, holders => 1}, auth_queue()),
        ?assertEqual(0, dleam_pool:auth_waiting()),
        ?assertEqual(Base + 1, dleam_pool:conns()),
        ok = give(P2),
        ?assertEqual(#{queued => 0, waiters => 0, evicting => 0, holders => 0}, auth_queue()),
        ?assertEqual(Base, dleam_pool:conns())
    end).

%% 来た順に渡す。列で待つ session が落ちたら列から外れ、1 本はその次に渡る。registry への call は待ち手 1 人に 1 回
auth_wait_is_fifo_and_dead_waiters_leave_test() ->
    with_budget(1, fun() ->
        Base = dleam_pool:conns(),
        Calls0 = dleam_pool:registry_calls(),
        P1 = holder(5000),
        ok = took(P1),
        Ws = [begin
                  P = holder(3000),
                  ?assert(until(fun() -> dleam_pool:auth_waiting() =:= K end, 100)),
                  P
              end || K <- lists:seq(1, 5)],
        [W1, W2, W3, W4, W5] = Ws,
        exit(W2, kill),
        ?assert(until(fun() -> dleam_pool:auth_waiting() =:= 4 end, 100)),
        ok = give(P1),
        ?assertEqual(ok, took(W1)),
        receive {took, Early, _} -> ?assertEqual(none, Early) after 100 -> ok end,
        ok = give(W1),
        ?assertEqual(ok, took(W3)),
        ok = give(W3),
        ?assertEqual(ok, took(W4)),
        ok = give(W4),
        ?assertEqual(ok, took(W5)),
        ok = give(W5),
        ?assertEqual(#{queued => 0, waiters => 0, evicting => 0, holders => 0}, auth_queue()),
        ?assertEqual(Base, dleam_pool:conns()),
        %% 6 人の auth_take(1 回ずつ)と auth_queue の 1 回のほかに registry への call は無い(poll しない)
        ?assertEqual(6 + 1, dleam_pool:registry_calls() - Calls0)
    end).

%% grant_new の道(遊ぶ接続が別の role の物):閉じ終えるまで次を閉じさせない。閉じを 150 ms 遅らせても、閉じ中は 1 本まで。
%% 池のプロセスが落ちたら(kill)、registry がその池の数を数えから引き、遊ぶ表の行も消える
grant_new_closes_one_at_a_time_and_a_dead_pool_returns_its_count_test() ->
    registry(),
    Old0 = persistent_term:get(dleam_pool_conf),
    persistent_term:put(dleam_pool_conf, Old0#{size := 2, wait_ms := 3000}),
    try
        Db = <<"guard_db">>,
        Base = dleam_pool:conns(),
        {ok, Ca, La, new} = dleam_pool:checkout_raw(Db, <<"guard_a">>, 0),
        {ok, Cb, Lb, new} = dleam_pool:checkout_raw(Db, <<"guard_a">>, 0),
        dleam_pool:checkin(La, clean, none),
        dleam_pool:checkin(Lb, clean, none),
        Pool = pool_of({Db, app}),
        ?assertEqual(#{idle => 2, busy => 0, waiting => 0}, gen_server:call(Pool, stats)),
        ?assertEqual(Base + 2, dleam_pool:conns()),
        persistent_term:put(dleam_test_rawconn_close_ms, 150),
        Self = self(),
        Sampler = spawn(fun() -> sample_closing(Pool, 0, Self) end),
        spawn(fun() -> Self ! {got, dleam_pool:checkout_raw(Db, <<"guard_b">>, 0)}, receive stop -> ok end end),
        {ok, Cn, _, new} = receive {got, G} -> G after 3000 -> timeout end,
        Sampler ! stop,
        Max = receive {max_closing, M} -> M after 1000 -> timeout end,
        ?assertEqual(1, Max),
        %% 閉じたのは 1 本だけ:もう 1 本の guard_a の接続は遊んだまま
        ?assertEqual(1, length([C || C <- [Ca, Cb], is_process_alive(C)])),
        ?assertEqual(#{idle => 1, busy => 1, waiting => 0}, gen_server:call(Pool, stats)),
        ?assertEqual(Base + 2, dleam_pool:conns()),
        persistent_term:put(dleam_test_rawconn_close_ms, 0),
        %% 池を kill:接続のプロセスは link で一緒に終わり、registry が池の 2 本を数えから引く
        Mon = erlang:monitor(process, Pool),
        exit(Pool, kill),
        ?assertEqual(killed, wait_down(Mon, Pool)),
        ?assert(until(fun() -> dleam_pool:conns() =:= Base end, 100)),
        ?assertNot(is_process_alive(Cn)),
        ?assertEqual([], ets:match_object(dleam_pool_idle, {'_', '_', Pool})),
        ?assertEqual([], ets:lookup(dleam_pool_born, Pool)),
        ?assertEqual(none, pool_of({Db, app}))
    after
        persistent_term:put(dleam_test_rawconn_close_ms, 0),
        persistent_term:put(dleam_pool_conf, Old0)
    end.

sample_closing(Pool, Max, To) ->
    M = try map_size(maps:get(closing, sys:get_state(Pool, 1000))) catch _:_ -> 0 end,
    receive stop -> To ! {max_closing, max(M, Max)}
    after 2 -> sample_closing(Pool, max(M, Max), To)
    end.

%% --- 便 CY:内の接続と DDL の role の TCP の持ち手を台の予算 N の数えに(設計 D1 4.1・3.3) ---

until_counts(F) -> until(fun() -> F(dleam_pool:counts()) end, 100).

%% 自分の台の核への内の接続は数えに足し(予算に空きが無くても)、接続が終わると戻る。他の台への接続は数えない。
%% conns() の増えと counts() の internal は同じ値
internal_connections_count_in_the_budget_test() ->
    %% 予算は「今の数え + 1」:内の接続 1 本で満ちる(set_budget/1 は 1 以上だけを受ける)
    with_budget(1, fun() ->
        Old = persistent_term:get(dleam_pg_target, undefined),
        persistent_term:put(dleam_pg_target, #{host => {local, "/tmp/cy-self"}, port => 0}),
        try
            Base = dleam_pool:conns(),
            #{internal := I0} = dleam_pool:counts(),
            Conn = spawn(fun() -> receive stop -> ok end end),
            Other = spawn(fun() -> receive stop -> ok end end),
            ok = dleam_pool:internal_open(Conn, #{host => {local, "/tmp/cy-self"}, port => 0}),
            ok = dleam_pool:internal_open(Other, #{host => "10.0.0.9", port => 5432}),
            %% 同じ接続を二度知らせても 1 本
            ok = dleam_pool:internal_open(Conn, #{host => {local, "/tmp/cy-self"}, port => 0}),
            ?assert(until_counts(fun(#{internal := I}) -> I =:= I0 + 1 end)),
            ?assertEqual(Base + 1, dleam_pool:conns()),
            %% 予算は内の接続 1 本で満ちたので、認証の 1 本は待たずに断られる ── 内の接続が N を使っている
            ?assertEqual(full, dleam_pool:auth_take(0)),
            Mon = erlang:monitor(process, Conn),
            Conn ! stop,
            receive {'DOWN', Mon, process, Conn, _} -> ok end,
            ?assert(until_counts(fun(#{internal := I}) -> I =:= I0 end)),
            ?assertEqual(Base, dleam_pool:conns()),
            Other ! stop
        after
            case Old of undefined -> persistent_term:erase(dleam_pg_target); _ -> persistent_term:put(dleam_pg_target, Old) end
        end
    end).

%% DDL の role の TCP の session(認証の 1 本を持ち続ける)は auth でなく ddl_tcp に数わり、conns() は替わらない。
%% 落ちれば数えも内訳も戻る
held_auth_is_not_auth_test() ->
    with_budget(2, fun() ->
        Base = dleam_pool:conns(),
        #{auth := A0, ddl_tcp := D0} = dleam_pool:counts(),
        Self = self(),
        P = spawn(fun() ->
                      ok = dleam_pool:auth_take(0),
                      Self ! {took, self(), ok},
                      receive hold -> dleam_pool:auth_held(), Self ! {held, self()} end,
                      receive stop -> ok end
                  end),
        ok = took(P),
        ?assert(until_counts(fun(#{auth := A, ddl_tcp := D}) -> A =:= A0 + 1 andalso D =:= D0 end)),
        P ! hold,
        receive {held, P} -> ok after 1000 -> ?assert(false) end,
        ?assert(until_counts(fun(#{auth := A, ddl_tcp := D}) -> A =:= A0 andalso D =:= D0 + 1 end)),
        ?assertEqual(Base + 1, dleam_pool:conns()),
        exit(P, kill),
        ?assert(until_counts(fun(#{auth := A, ddl_tcp := D}) -> A =:= A0 andalso D =:= D0 end)),
        ?assertEqual(Base, dleam_pool:conns())
    end).
