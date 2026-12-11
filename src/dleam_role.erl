%% 役の口(便 P1b、契約 2026-12-04_01):新しい接続の「書ける primary か」を、SQL の問い(客の文と同じ実行の道・statement_timeout・
%% backend の取り合い)でなく、台の keeper の状態の file(current_role・assigned_role。hand/node/gate.sh の門と同じ読み)で読む。
%% P の CPU が詰まっても、この読みは客の文の列に並ばない(T12 r3 の F13、P1 のゲート所見 P1-1:確かめの問いが詰まると /v2 の受けの
%% 5 秒・HTTP の締め切り 11 秒が 57014 より先に来て、切り替えの無い時に 57P03・503 が出た)。
%%
%% ask/0 の答え:
%%   writable     ── 今の役と目の役がどちらも書ける primary(同期の受け手を持つ役:primary・join_primary・apply_settings)
%%   unsynced     ── 読めて、どちらも書きを受ける primary の役だが、同期の受け手の無い役(single・wait_primary)が混じる。
%%                   HTTP と /v2 の普通の session は not_writable と同じく切り替えの類、/v2 の replication の session だけは通す
%%                   (SQL の確かめが replication では pg_is_in_recovery() だけを見て同期の受け手を問わないのと同じ線。柏木 P1b ゲート 2 P2)
%%   not_writable ── 読めて、上のどちらでもない(切り替えの類で返す)
%%   no_answer    ── 口を置いたが、file が無い・読めない(権限)・形が違う・?ASK_MS の内に返らない(今どおり SQL の確かめに戻る)
%%   none         ── 口を置いていない(設定 `role_file` が無い。今どおり SQL の確かめ)
%% single・wait_primary は書ける primary に数えない:同期の受け手が無く synchronous_standby_names が空で、SQL の確かめ
%% (dleam_exec:writable_query/0 の 2 列目が空なら書けない)と同じ線に揃える。
%%
%% SQL の確かめは書けるかの他に、database の印(dleam_patchset・dleam.wal_rate → guarded | unguarded)と台の patch
%% (dleam.protect_synchronous_commit、/v2 だけ)を同じ問いで読んでいた。役の口で問いを飛ばす時はそれを、前に SQL の確かめで読んだ
%% 値(remember_*、この前段の process の ETS)から引く。覚えていない database は今どおり SQL の確かめを通す(覚える)。
%%
%% 覚えた値には期限が付く(便 P1d、P1b のゲート所見 P1-1。設定 `role_ttl_ms`、既定 30 秒):印は database ごと、patch は台で 1 つ。
%% 期限が来た値も、客の開けは覚えた値のまま通す(待たせない)。同時に背景で SQL の確かめを 1 本流して入れ替える(同じ database に並べて
%% 2 本流さない。背景の確かめが詰まっていれば客の開けはそのまま覚えた値で通り、?BG_MS で切る)。背景の確かめが「書けない」か誤りを返せば、
%% 覚えた値を捨てる(次の開けは SQL の確かめに戻って覚え直す)。背景の確かめは PG の起動の印(pg_postmaster_start_time())も読み、
%% 前に覚えた印と替わっていれば(PG の起こし直し・build の入れ替え)他の database の値も捨てて、今読んだ値だけを入れる。
-module(dleam_role).

-export([set_source/1, ask/0, writable_state/1, primary_state/1,
         remember_mode/2, known_mode/1, remember_patch/1, known_patch/0, forget/0,
         set_ttl/1, set_clock/1, set_observer/1, lookup_mode/2, lookup/2, readers/0]).

-define(SRC, dleam_role_source).
-define(TAB, dleam_role_known).
-define(TTL, dleam_role_ttl).
-define(CLOCK, dleam_role_clock).
-define(OBSERVER, dleam_role_observer).
-define(ASK_MS, 500).
-define(MAX_KNOWN, 20000).
%% 覚えた値の期限の既定(設定 `role_ttl_ms` で替える。便 P1d)と、背景の確かめを待つ上限(詰まった確かめを切って次の期限に回す)
-define(DEFAULT_TTL_MS, 30000).
-define(BG_MS, 10000).

%% 設定ファイルの top の `role_file`(keeper の状態の file の path。無い・null なら口を置かない)。表は呼んだ側(main)が持つ
set_source(Path) when is_binary(Path), Path =/= <<>> ->
    persistent_term:put(?SRC, {keeper_state, Path}),
    table();
set_source(_) ->
    persistent_term:erase(?SRC),
    ok.

%% 期限(ms)。設定 `role_ttl_ms`:正の整数だけ。無い・null・不正は既定の 30 秒(落とさず既定へ)
set_ttl(Ms) when is_integer(Ms), Ms > 0 -> persistent_term:put(?TTL, Ms), ok;
set_ttl(_) -> persistent_term:put(?TTL, ?DEFAULT_TTL_MS), ok.

ttl() -> persistent_term:get(?TTL, ?DEFAULT_TTL_MS).

%% 試験の時計(ms を返す fun)。無ければ単調時計。null で戻す
set_clock(Fun) when is_function(Fun, 0) -> persistent_term:put(?CLOCK, Fun), ok;
set_clock(_) -> persistent_term:erase(?CLOCK), ok.

now_ms() ->
    case persistent_term:get(?CLOCK, undefined) of
        undefined -> erlang:monotonic_time(millisecond);
        Fun -> Fun()
    end.

%% 試験の観測の口(pid)。背景の確かめの始まり({dleam_role, refresh_started, Db}。呼んだ側の流れで送るので、開けが返る前に届く)と
%% 終わり({dleam_role, refreshed, Db, replaced | dropped | gave_up})を知らせる。無ければ何もしない
set_observer(Pid) when is_pid(Pid) -> persistent_term:put(?OBSERVER, Pid), ok;
set_observer(_) -> persistent_term:erase(?OBSERVER), ok.

notify(Msg) ->
    case persistent_term:get(?OBSERVER, undefined) of
        undefined -> ok;
        Pid -> Pid ! Msg, ok
    end.

table() ->
    case ets:info(?TAB) of
        undefined -> ets:new(?TAB, [named_table, public, set, {read_concurrency, true}]), ok;
        _ -> ok
    end.

ask() ->
    case persistent_term:get(?SRC, undefined) of
        undefined -> none;
        {keeper_state, Path} -> ask_file(Path)
    end.

%% 読みは別の process で、?ASK_MS の内に答えなければ no_answer(file system が詰まった時に開けを止めない)。
%% 読みは raw の file(file_server を通さない):通すと、詰まった読みが VM の他の file 操作も止める(FIFO や止まった mount で試した形、便 P1d)。
%% 詰まった読みは切らない(dirty I/O の thread は呼び手から切れない)。代わりに、読みの始まりを覚えて(この前段の ETS)、?ASK_MS を
%% 越えて終わらない読みが残っている間は新しい読みを起こさない(詰まりのたびに thread を 1 本ずつ失わない。終われば自分で消える)
ask_file(Path) ->
    case read_stuck() of
        true -> no_answer;
        false -> ask_read(Path)
    end.

ask_read(Path) ->
    Ref = make_ref(),
    {Pid, MRef} = spawn_monitor(fun() ->
        reading(true),
        Answer = read_state(Path),
        reading(false),
        exit({Ref, Answer})
    end),
    receive
        {'DOWN', MRef, process, Pid, {Ref, Answer}} -> Answer;
        {'DOWN', MRef, process, Pid, _} -> no_answer
    after ?ASK_MS ->
        erlang:demonitor(MRef, [flush]),
        no_answer
    end.

reading(true) ->
    try ets:insert(?TAB, {{read, self()}, started, erlang:monotonic_time(millisecond)}) catch error:badarg -> ok end, ok;
reading(false) ->
    try ets:delete(?TAB, {read, self()}) catch error:badarg -> ok end, ok.

%% 今流れている(終わっていない)役の file の読みの数(試験用)
readers() ->
    try ets:select_count(?TAB, [{{{read, '_'}, started, '_'}, [], [true]}]) catch error:badarg -> 0 end.

%% ?ASK_MS を越えて終わらない読みが残っているか
read_stuck() ->
    Limit = erlang:monotonic_time(millisecond) - ?ASK_MS,
    try ets:select_count(?TAB, [{{{read, '_'}, started, '$1'}, [{'=<', '$1', Limit}], [true]}]) > 0
    catch error:badarg -> false
    end.

read_state(Path) ->
    try
        {ok, Fd} = file:open(Path, [read, raw, binary]),
        {ok, Bin} = try file:read(Fd, 65536) after file:close(Fd) end,
        #{<<"current_role">> := Cur, <<"assigned_role">> := Asg} = json:decode(Bin),
        true = is_binary(Cur) andalso is_binary(Asg),
        case {writable_state(Cur) andalso writable_state(Asg), primary_state(Cur) andalso primary_state(Asg)} of
            {true, _} -> writable;
            {false, true} -> unsynced;
            {false, false} -> not_writable
        end
    catch _:_ -> no_answer
    end.

%% keeper の役(pgautofailover.replication_state の綴り)のうち、同期の受け手を持って書ける primary
writable_state(<<"primary">>) -> true;
writable_state(<<"join_primary">>) -> true;
writable_state(<<"apply_settings">>) -> true;
writable_state(_) -> false.

%% 書きを受ける primary の役(核の keeper の fsm の is_writable_primary、hand/node/gate.sh の ACTIVE と同じ組)。同期の受け手の無い
%% single・wait_primary を足す。/v2 の replication の session の線
primary_state(<<"single">>) -> true;
primary_state(<<"wait_primary">>) -> true;
primary_state(State) -> writable_state(State).

%% ---------------------------------------------------------------- SQL の確かめで読んだ値

remember_mode(Database, Mode) when is_binary(Database), (Mode =:= guarded orelse Mode =:= unguarded) ->
    put_known({mode, Database}, Mode);
remember_mode(_, _) ->
    ok.

%% guarded | unguarded | undefined(覚えていない)。期限は見ない・背景の確かめも起こさない(試験と覚え直しの確認用)
known_mode(Database) -> get_known({mode, Database}).

%% /v2 の patch の確かめ(dleam_ws:patch_ok/1 の値、true | false)
remember_patch(Ok) when is_boolean(Ok) -> put_known(patch, Ok).
known_patch() -> get_known(patch).

%% 役の口が「書けない」「答えない」と言った時に捨てる(切り替えの後の台の値を前の台の値で引かない)。背景の確かめの席は残す
forget() ->
    try
        ets:match_delete(?TAB, {{mode, '_'}, '_', '_'}),
        ets:match_delete(?TAB, {patch, '_', '_'}),
        ets:match_delete(?TAB, {start, '_', '_'})
    catch error:badarg -> ok
    end,
    ok.

%% 値を引く(HTTP の口):覚えた印。期限が来ていれば背景の確かめを 1 本起こし、覚えた値はそのまま返す(客の開けを待たせない)。
%% Refresh :: fun(() -> {ok, [Cell]} | {error, _}) ── 新しい接続で refresh_query(dleam_exec)を流した 1 行。覚えていなければ undefined
lookup_mode(Database, Refresh) ->
    Mode = known_mode(Database),
    Mode =/= undefined andalso due(Database, false) andalso start_refresh(Database, Refresh),
    Mode.

%% 同(/v2):印と patch。どちらかを覚えていなければ undefined(SQL の確かめを通す)
lookup(Database, Refresh) ->
    Mode = known_mode(Database),
    Patch = known_patch(),
    case Mode =/= undefined andalso is_boolean(Patch) of
        true ->
            due(Database, true) andalso start_refresh(Database, Refresh),
            {Mode, Patch};
        false ->
            undefined
    end.

%% 期限が来たか:印(WantPatch なら patch も)の覚えた時から ttl() を越えた
due(Database, WantPatch) ->
    Now = now_ms(),
    Ttl = ttl(),
    old({mode, Database}, Now, Ttl) orelse (WantPatch andalso old(patch, Now, Ttl)).

old(Key, Now, Ttl) ->
    try ets:lookup(?TAB, Key) of
        [{_, _, At}] -> Now - At >= Ttl;
        [] -> false
    catch error:badarg -> false
    end.

%% 背景の確かめを 1 本だけ起こす(同じ database で流れていれば何もしない)。起こしたら true(and の鎖の値は使わない)
start_refresh(Database, Refresh) ->
    try ets:insert_new(?TAB, {{refreshing, Database}, started, now_ms()}) of
        true ->
            notify({dleam_role, refresh_started, Database}),
            _ = spawn(fun() -> run_refresh(Database, Refresh) end),
            true;
        false ->
            false
    catch error:badarg -> false
    end.

%% 確かめは別の process で、?BG_MS の内に返らなければ切る(覚えた値は残す)。答えは apply_refresh へ
run_refresh(Database, Refresh) ->
    Ref = make_ref(),
    {Pid, MRef} = spawn_monitor(fun() -> exit({Ref, try Refresh() catch _:_ -> {error, crashed} end}) end),
    Outcome =
        receive
            {'DOWN', MRef, process, Pid, {Ref, Result}} -> apply_refresh(Database, Result);
            {'DOWN', MRef, process, Pid, _} -> apply_refresh(Database, {error, crashed})
        after ?BG_MS ->
            exit(Pid, kill),
            erlang:demonitor(MRef, [flush]),
            gave_up
        end,
    try ets:delete(?TAB, {refreshing, Database}) catch error:badarg -> ok end,
    notify({dleam_role, refreshed, Database, Outcome}),
    ok.

%% 確かめの 1 行([Recovery, Names, Protect, Patchset, Rate, Start]、dleam_exec:refresh_query/0)。書けて(recovery でなく、同期の受け手の名が
%% ある)読めれば覚えた値を入れ替える。書けない・誤りなら、覚えた値(この database の印と patch)を捨てる
apply_refresh(Database, {ok, [<<"false">>, Names, Protect, Patchset, Rate, Start]}) when is_binary(Names) ->
    case string:trim(Names) of
        <<>> -> drop(Database);
        _ ->
            %% PG の起動の印が前と替われば、他の database の値も捨てる(今読んだ値だけを入れる)
            Before = get_known(start),
            is_binary(Start) andalso Before =/= undefined andalso Before =/= Start andalso forget(),
            is_binary(Start) andalso put_known(start, Start),
            put_known({mode, Database}, dleam_ddl:parse_mode(bin(Patchset), bin(Rate))),
            %% patch の行が無い(素の PG・patch の無い build では pg_settings に行が出ず NULL)は false:SQL の確かめ(dleam_ws:patch_ok/1)と
            %% 同じ読み。NULL を「分からない」として覚えた true を残すと、起動の印を覚える前に patch の無い build へ入れ替わった台で true が残り続ける
            put_known(patch, Protect =:= <<"on">>),
            replaced
    end;
apply_refresh(Database, _) ->
    drop(Database).

drop(Database) ->
    try ets:delete(?TAB, {mode, Database}), ets:delete(?TAB, patch) catch error:badarg -> ok end,
    dropped.

bin(V) when is_binary(V) -> V;
bin(_) -> undefined.

put_known(Key, Value) ->
    try
        ets:info(?TAB, size) >= ?MAX_KNOWN andalso forget(),
        ets:insert(?TAB, {Key, Value, now_ms()})
    catch error:badarg -> ok
    end,
    ok.

get_known(Key) ->
    try ets:lookup(?TAB, Key) of
        [{_, V, _}] -> V;
        [] -> undefined
    catch error:badarg -> undefined
    end.
