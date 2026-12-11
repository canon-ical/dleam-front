%% 便 K2b(契約 2026-12-03_02、核の持ち越し #7):核が新しい接続を FATAL 53300・57P03 で断った時、前段は client に返さず、
%% 台の予算 N の 1 本を持ったまま待って開け直す(dleam_ws:open_backend/5)。Postgres は要らない:核の代わりに、
%% 指定した数だけ FATAL で断ってから通す Unix socket の見せかけを立てる。壊した build で落ちることは test/ci/k2b-mutants.sh
%%
%% 合否は性質で見る(便 K2br2、役員 12-03「台が遅いと落ちるテストはテストがカス」):時間・回数の「N 以内」を合否に使わない。
%% 開け直しの窓は Conf の open_retry_clock で試しの時計に差し替える ── 1〜5 は止まった時計(窓は終わらない)、3 は核の見せかけが
%% 決めた断りの時に時計を窓の外へ進める。待ちの上限は eunit の {timeout, _}(止まった時の守り)だけ
-module(dleam_open_retry_test).
-include_lib("eunit/include/eunit.hrl").

-define(WINDOW_MS, 8000).
%% 待ちの上限を合否に使わない待ち(auth_take の待ちと、開け 1 回の connect・認証の答えの待ち = Conf の auth_ms)。止まった時の守りは
%% eunit の timeout。erlang:send_after の上限の内
-define(NO_LINE_MS, 3600000).

%% Clock :: fun() -> µs(開け直しの窓の時計)。auth_ms は開け 1 回の connect と認証の答えの待ち(dleam_ws:open_backend_once)で、
%% 台が遅い時に見せかけの答えの前に切れないよう線を置かない(便 K2br2 のゲート 2)
%% auth_retry_ms:28P01 を繋ぎ直す前の間。合否の線ではなく、試しを速く流すために短くする(便 S2d)
conf(Clock) ->
    #{auth_ms => ?NO_LINE_MS, statement_timeout_ms => 1000, max_parallel => 0, idle_in_tx_ms => 1000,
      open_retry_ms => ?WINDOW_MS, open_retry_clock => Clock, auth_retry_ms => 1}.

%% 試しの時計:進めるまで止まっている(µs)
clock_new() ->
    Tab = ets:new(open_retry_clock, [public, set]),
    ets:insert(Tab, {now, 0}),
    Tab.
clock_fun(Tab) -> fun() -> ets:lookup_element(Tab, now, 2) end.
%% 窓の外へ:開けの始まりの時計(0)+ 窓を越えた時刻
clock_past_window(Tab) -> ets:insert(Tab, {now, (?WINDOW_MS + 1) * 1000}).
frozen() -> clock_fun(clock_new()).

%% ---------------------------------------------------------------- 核の見せかけ

%% Script :: fun(AttemptNo) -> ok | {fatal, Code}。開けの最中(来てから答えるまで)の接続の数(Cur)の最大(Max)と来た数(Att)を数える。
%% 開いた後の接続の閉じは数えない(client の閉じが見せかけに届くまでの遅れで数がずれる。本物の核の +7 も同じ形の遅れ)
core_start(Script) -> core_start(Script, unix).

%% Transport :: unix | tcp。tcp は 127.0.0.1 の口(前段 → 核の本物の形。nodelay は AF_UNIX に効かないので、その試しだけ使う)
core_start(Script, Transport) ->
    %% 別の VM(壊しの流し)と重ならないよう OS の pid を入れ、前の流しの残りは消してから開ける
    Path = "/tmp/dleam-open-retry-" ++ os:getpid() ++ "-" ++ integer_to_list(erlang:unique_integer([positive])) ++ ".sock",
    _ = file:delete(Path),
    Tab = ets:new(open_retry_core, [public, set]),
    %% seed:核の node の種(本物は pg_control の mock nonce、dleam-core host/src/front.rs の MOCK_NONCE)。偽の交わしの塩の素
    ets:insert(Tab, [{att, 0}, {cur, 0}, {max, 0}, {seed, crypto:strong_rand_bytes(32)}]),
    Parent = self(),
    Pid = spawn(fun() ->
        {ok, L} = case Transport of
                      unix -> gen_tcp:listen(0, [{ifaddr, {local, Path}}, binary, {active, false}, {packet, raw}]);
                      tcp -> gen_tcp:listen(0, [{ip, {127, 0, 0, 1}}, binary, {active, false}, {packet, raw}])
                  end,
        Parent ! {core_up, self(), L},
        core_accept(L, Script, Tab)
    end),
    Target = receive
                 {core_up, Pid, _} when Transport =:= unix -> #{host => {local, Path}, port => 0};
                 {core_up, Pid, L} -> {ok, {_, Port}} = inet:sockname(L), #{host => {127, 0, 0, 1}, port => Port}
             end,
    persistent_term:put(dleam_pg_target, Target),
    #{path => Path, tab => Tab, pid => Pid}.

core_stop(#{path := Path, pid := Pid}) ->
    exit(Pid, kill),
    persistent_term:erase(dleam_pg_target),
    file:delete(Path).

core_accept(L, Script, Tab) ->
    {ok, C} = gen_tcp:accept(L),
    No = ets:update_counter(Tab, att, 1),
    Cur = ets:update_counter(Tab, cur, 1),
    ets:update_element(Tab, max, {2, max(Cur, ets:lookup_element(Tab, max, 2))}),
    What = Script(No),
    H = spawn(fun() -> receive {go, S} -> core_conn(S, No, What, Tab) end end),
    ok = gen_tcp:controlling_process(C, H),
    H ! {go, C},
    core_accept(L, Script, Tab).

core_conn(S, No, What, Tab) ->
    {ok, <<Len:32>>} = gen_tcp:recv(S, 4, infinity),
    {ok, Startup} = gen_tcp:recv(S, Len - 4, infinity),
    #{<<"user">> := User, <<"database">> := Db} = startup_params(Startup),
    %% 開けに少し時間がかかる核(重なれば Cur が上がる)。合否の前の待ちではなく、開けを重ねるための模し(5 の max_open が見る物)
    timer:sleep(20),
    case What of
        {scram, CorePw} ->
            %% SCRAM の見せかけ(便 S2d):R10 → client-first → R11(role の verifier の塩)→ client-final の proof を本当に照らし、
            %% 合えば R12・認証 ok、合わなければ核の 28P01(password の誤り)
            case scram_server(S, CorePw) of
                ok -> core_serve_ok(S, Tab);
                refuse -> core_auth_failed(S, User, Tab)
            end;
        mock ->
            %% 核の偽の交わし(便 S2dr2):在る DB・在る role の「戻し中・戻せなかった・写しが無い・接続の前の表・像の写し」を、核は
            %% 無い DB と同じ偽の SCRAM に落とす。R11 の塩は verifier と関係の無い mock_salt(db, user)で、proof は照らさず 28P01
            mock_exchange(S, User, Db, ets:lookup_element(Tab, seed, 2), Tab);
        {fatal, Code} ->
            core_refuse(S, Code, No, Tab);
        {check, Reply} ->
            core_serve_check(S, Reply, Tab);
        %% 便 P2:startup を読んだ後、答えずに閉じる核(CPU が詰まって受けきれない・session の上限で切る。client の recv は closed)
        close ->
            ets:update_counter(Tab, cur, -1),
            gen_tcp:close(S);
        %% 便 P2:認証を通して開けた後で閉じる核(取引の途中で切られる形。client の開けは済んでいる)
        ok_then_close ->
            core_serve_ok_closing(S, Tab);
        %% 便 Q4:CPU が詰まって認証の答えが遅れる核(断らない)。Ms 待ってから通す
        {slow_ok, Ms} ->
            timer:sleep(Ms),
            core_serve_ok(S, Tab);
        ok ->
            core_serve_ok(S, Tab)
    end.

%% 何度目の断りかを本文に入れる(3:最後の断りをそのまま返したかを見る)
core_refuse(S, Code, No, Tab) ->
    Msg = iolist_to_binary(["the core says no #", integer_to_list(No)]),
    Body = <<"SFATAL", 0, "VFATAL", 0, "C", Code/binary, 0, "M", Msg/binary, 0, 0>>,
    %% 開けの最中の数は答えを送る前に下げる(送った後に下げると、client が次の開けを始めた後に下がって、数が N を越えて見える競りが出る)
    ets:update_counter(Tab, cur, -1),
    ok = gen_tcp:send(S, <<$E, (byte_size(Body) + 4):32, Body/binary>>),
    gen_tcp:close(S).

%% AuthenticationOk、BackendKeyData、ReadyForQuery。client が閉じるまで開けておく
%% epgsql(HTTP の口)は ParameterStatus の integer_datetimes と server_version を読む
core_serve_ok(S, Tab) ->
    Param = fun(K, V) -> Body = <<K/binary, 0, V/binary, 0>>, <<$S, (byte_size(Body) + 4):32, Body/binary>> end,
    ets:update_counter(Tab, cur, -1),
    ok = gen_tcp:send(S, [<<$R, 8:32, 0:32>>, Param(<<"integer_datetimes">>, <<"on">>),
                          Param(<<"server_version">>, <<"18.0">>), Param(<<"client_encoding">>, <<"UTF8">>),
                          <<$K, 12:32, 7:32, 9:32>>, <<$Z, 5:32, $I>>]),
    _ = gen_tcp:recv(S, 0, infinity),
    gen_tcp:close(S).

core_serve_ok_closing(S, Tab) ->
    ets:update_counter(Tab, cur, -1),
    ok = gen_tcp:send(S, [<<$R, 8:32, 0:32>>, <<$K, 12:32, 7:32, 9:32>>, <<$Z, 5:32, $I>>]),
    gen_tcp:close(S).

%% 便 P1(T12 r3 の F13):認証は通し、開けの後の「書ける primary か」の確かめの問い(simple Query)に決めた答えを返す核。
%% Reply = {error, Code}(ErrorResponse + ReadyForQuery。負荷の下の 57014 など)| {row, [Cell]}(1 行。Cell は binary か null)。
%% 以後の Query にも同じ答えを返し、client が閉じるまで開けておく
core_serve_check(S, Reply, Tab) ->
    Param = fun(K, V) -> Body = <<K/binary, 0, V/binary, 0>>, <<$S, (byte_size(Body) + 4):32, Body/binary>> end,
    ets:update_counter(Tab, cur, -1),
    ok = gen_tcp:send(S, [<<$R, 8:32, 0:32>>, Param(<<"integer_datetimes">>, <<"on">>),
                          Param(<<"server_version">>, <<"18.0">>), Param(<<"client_encoding">>, <<"UTF8">>),
                          <<$K, 12:32, 7:32, 9:32>>, <<$Z, 5:32, $I>>]),
    core_check_loop(S, Reply).

core_check_loop(S, Reply) ->
    case gen_tcp:recv(S, 5, infinity) of
        {ok, <<Type, Len:32>>} ->
            %% 本文の無い message(Sync)は recv(S, 0) で待たない(0 は「来ている分を全部」で、次の message まで返らない)
            case case Len - 4 of 0 -> {ok, <<>>}; N -> gen_tcp:recv(S, N, infinity) end of
                %% 便 P1b:詰まった確かめの形。確かめの問い(pg_is_in_recovery を含む)には答えず(P の CPU が詰まり、客の文と同じ列に
                %% 並んで返らない)、来たことを試しへ知らせる。それ以外の問い(客の文)には ClientCells の 1 行で答える
                {ok, Body} when Type =:= $Q, element(1, Reply) =:= stall_check ->
                    {stall_check, Notify, ClientCells} = Reply,
                    case binary:match(Body, <<"pg_is_in_recovery">>) of
                        nomatch -> ok = gen_tcp:send(S, check_reply({row, ClientCells}));
                        _ -> Notify ! {check_seen, self()}
                    end,
                    core_check_loop(S, Reply);
                %% 便 P1d:問いの中身で答えを決める核。F(Body) -> {row, Cells} | {error, Code} | stall(答えない)。F は核の接続の process で
                %% 動き、途中で待つこともできる(背景の確かめを客の開けの後まで止める)
                {ok, Body} when Type =:= $Q, element(1, Reply) =:= dyn ->
                    {dyn, F} = Reply,
                    case F(Body) of
                        stall -> ok;
                        R -> ok = gen_tcp:send(S, check_reply(Body, R))
                    end,
                    core_check_loop(S, Reply);
                {ok, Body} when Type =:= $Q ->
                    ok = gen_tcp:send(S, check_reply(Body, Reply)),
                    core_check_loop(S, Reply);
                %% Sync(with_conn が客の Fun の後に打つ)には ReadyForQuery
                {ok, _Body} when Type =:= $S ->
                    ok = gen_tcp:send(S, <<$Z, 5:32, $I>>),
                    core_check_loop(S, Reply);
                {ok, _Body} ->
                    core_check_loop(S, Reply);
                {error, _} -> gen_tcp:close(S)
            end;
        {error, _} -> gen_tcp:close(S)
    end.

%% 便 Q4:前段は確かめの問いの頭に `select pg_catalog.set_config('statement_timeout', '0', true); ` を付けて 2 文で流す
%% (dleam_ws:sync_query_untimed/2)。本物の PG と同じく、1 文目の答え(1 行)を 2 文目の答えの前に返す
check_reply(Body, Reply) ->
    Prefix = <<"select pg_catalog.set_config('statement_timeout', '0', true); ">>,
    case binary:longest_common_prefix([Body, Prefix]) =:= byte_size(Prefix) of
        true -> [lists:droplast(check_reply({row, [<<"0">>]})), check_reply(Reply)];
        false -> check_reply(Reply)
    end.

check_reply({error, Code}) ->
    F = fun(K, V) -> <<K, V/binary, 0>> end,
    Body = iolist_to_binary([F($S, <<"ERROR">>), F($V, <<"ERROR">>), F($C, Code),
                             F($M, <<"canceling statement due to statement timeout">>), 0]),
    [<<$E, (byte_size(Body) + 4):32, Body/binary>>, <<$Z, 5:32, $I>>];
check_reply({row, Cells}) ->
    Col = fun(N) -> iolist_to_binary([<<"c", (integer_to_binary(N))/binary>>, 0, <<0:32, 0:16, 25:32, -1:16/signed, -1:32/signed, 0:16>>]) end,
    Desc = iolist_to_binary([<<(length(Cells)):16>> | [Col(N) || N <- lists:seq(1, length(Cells))]]),
    Cell = fun(null) -> <<-1:32/signed>>; (V) -> <<(byte_size(V)):32, V/binary>> end,
    Row = iolist_to_binary([<<(length(Cells)):16>> | [Cell(C) || C <- Cells]]),
    [<<$T, (byte_size(Desc) + 4):32, Desc/binary>>, <<$D, (byte_size(Row) + 4):32, Row/binary>>,
     <<$C, 13:32, "SELECT 1", 0>>, <<$Z, 5:32, $I>>].

%% SCRAM-SHA-256 の核の側。塩は role の verifier の塩(本物は ALTER ROLE … PASSWORD・infra/ops-provision.sh の os.urandom(16) で
%% 無作為。ここでは password から決まる固定の値 ── role ごとに回すまで固定、という性質だけを写す)。前段が通った鍵として覚える物。
%% -> ok | refuse
scram_server(S, CorePw) ->
    send_msg(S, $R, [<<10:32>>, <<"SCRAM-SHA-256">>, 0, 0]),
    {ok, $p, Init} = recv_msg(S),
    {ClientFirstBare, ClientNonce} = client_first(Init),
    Salt = verifier_salt(CorePw),
    Iter = 4096,
    ServerNonce = <<ClientNonce/binary, "srv">>,
    ServerFirst = iolist_to_binary(["r=", ServerNonce, ",s=", base64:encode(Salt), ",i=", integer_to_list(Iter)]),
    send_msg(S, $R, [<<11:32>>, ServerFirst]),
    {ok, $p, Final} = recv_msg(S),
    [WithoutProof, Proof64] = binary:split(Final, <<",p=">>),
    Salted = epgsql_scram:hi(epgsql_sasl_prep_profile:validate(CorePw), Salt, Iter),
    ClientKey = epgsql_scram:hmac(Salted, "Client Key"),
    StoredKey = epgsql_scram:h(ClientKey),
    AuthMessage = [ClientFirstBare, ",", ServerFirst, ",", WithoutProof],
    Expected = epgsql_scram:bin_xor(ClientKey, epgsql_scram:hmac(StoredKey, AuthMessage)),
    ServerSig = epgsql_scram:hmac(epgsql_scram:hmac(Salted, "Server Key"), AuthMessage),
    case base64:decode(Proof64) =:= Expected of
        false -> refuse;
        true ->
            send_msg(S, $R, [<<12:32>>, "v=", base64:encode(ServerSig)]),
            ok
    end.

verifier_salt(CorePw) -> crypto:hash(md5, ["s2d-verifier-salt", CorePw]).

client_first(Init) ->
    [<<"SCRAM-SHA-256">>, <<_Len:32, First/binary>>] = binary:split(Init, <<0>>),
    <<"n,,", ClientFirstBare/binary>> = First,
    [_, ClientNonce] = binary:split(ClientFirstBare, <<",r=">>),
    {ClientFirstBare, ClientNonce}.

%% 核の偽の交わし。写した源は dleam-core の host/src/authmock.rs(branch impl/sec-s2r2、HEAD b132f5a2。柏木の S2d ゲートが読んだ
%% f5185a1a とこの file は差が無い。S2 r1 の c77dc049 も同じ形):
%%   - R10 は r10_bytes(347 行。`SCRAM-SHA-256\0\0`。在る DB も無い DB も同じ byte)
%%   - R11 は step(446・450 行)の `r=<client nonce><server nonce>,s=<b64 mock_salt(db, user)>,i=4096`(server nonce は b64 の
%%     rand 18 byte、ITERATIONS = 4096 は 26 行)。mock_salt(53 行)は素の scram_mock_salt と同じ sha256(user || db_nonce(db))[..16]、
%%     db_nonce(db)(44 行)= sha256(node の種 || db)
%%   - client-final は proof を照らさず(read_final 329 行は c= の値・proof の形〈b64 で 32 byte〉・nonce を見るが、proof の値は照らさない)、
%%     終わりは auth_failed_bytes(64 行):S・V = FATAL、C = 28P01、M = `password authentication failed for user "<user>"`、F = auth.c、
%%     L = 313、R = auth_failed
%%   - 交わしの途中で client が去れば(EOF)何も返さず閉じる。SASL でない message(前段の drain が送る X)には step(425 行)が
%%     08P01 `expected SASL response, got message type 88`(auth-sasl.c 96、site 185 行)を書いて閉じる。前段は drain で読み捨てるので、
%%     見せかけはどちらも何も返さず閉じる
%%   - 最初の答え(R11)の前の床(exchange_from の floor::wait)は写さない(合否に時間を使わない)
%% 柏木 S2dr2 ゲート 2 で dleam-core impl/sec-s2r2 eb60d949 まで見た:authmock.rs は b132f5a2 から差が無い(後の link.rs・floor.rs の
%% 直しは席と期限の起点で、R11 の形は同じ)。
%% 断りを決める所は main.rs の restore_gate・recovery.gate・standby_gate → authmock::refuse_as_unknown(469 行)→ exchange_from、
%% 遅い断り(接続の前の表・像の写し)は link.rs の Link::refuse_as_unknown → 同じ exchange_from
mock_exchange(S, User, Db, Seed, Tab) ->
    send_msg(S, $R, [<<10:32>>, <<"SCRAM-SHA-256">>, 0, 0]),
    {ok, $p, Init} = recv_msg(S),
    {_Bare, ClientNonce} = client_first(Init),
    ServerFirst = iolist_to_binary(["r=", ClientNonce, base64:encode(crypto:strong_rand_bytes(18)),
                                    ",s=", base64:encode(mock_salt(Seed, Db, User)), ",i=4096"]),
    send_msg(S, $R, [<<11:32>>, ServerFirst]),
    case catch recv_msg(S) of
        {ok, $p, _Final} ->
            core_auth_failed(S, User, Tab);
        _ ->
            %% 前段が答えずに閉じた(覚えた鍵の塩が合わない。drain の X か EOF)。本物の核は X に 08P01 を書いてから閉じるが
            %% (上の注)、前段は読み捨てるので何も返さず閉じる
            ets:update_counter(Tab, cur, -1),
            gen_tcp:close(S)
    end.

%% authmock.rs の mock_salt / db_nonce
mock_salt(Seed, Db, User) ->
    <<Salt:16/binary, _/binary>> = crypto:hash(sha256, [User, crypto:hash(sha256, [Seed, Db])]),
    Salt.

%% 核の 28P01(authmock.rs の auth_failed_bytes。ゲストの ClientAuthentication の失敗と byte で同じ)
core_auth_failed(S, User, Tab) ->
    F = fun(K, V) -> <<K, V/binary, 0>> end,
    Body = iolist_to_binary([F($S, <<"FATAL">>), F($V, <<"FATAL">>), F($C, <<"28P01">>),
                             F($M, iolist_to_binary(["password authentication failed for user \"", User, "\""])),
                             F($F, <<"auth.c">>), F($L, <<"313">>), F($R, <<"auth_failed">>), 0]),
    ets:update_counter(Tab, cur, -1),
    ok = gen_tcp:send(S, <<$E, (byte_size(Body) + 4):32, Body/binary>>),
    gen_tcp:close(S).

startup_params(<<_Proto:32, Rest/binary>>) ->
    startup_kv(binary:split(Rest, <<0>>, [global]), #{}).
startup_kv([K, V | T], M) when K =/= <<>> -> startup_kv(T, M#{K => V});
startup_kv(_, M) -> M.

recv_msg(S) ->
    {ok, <<Type, Len:32>>} = gen_tcp:recv(S, 5, infinity),
    {ok, Body} = gen_tcp:recv(S, Len - 4, infinity),
    {ok, Type, Body}.

send_msg(S, Type, Body) ->
    B = iolist_to_binary(Body),
    ok = gen_tcp:send(S, [Type, <<(byte_size(B) + 4):32>>, B]).

attempts(#{tab := Tab}) -> ets:lookup_element(Tab, att, 2).
max_open(#{tab := Tab}) -> ets:lookup_element(Tab, max, 2).

with_core(Script, Fun) -> with_core(Script, unix, Fun).
with_core(Script, Transport, Fun) ->
    Core = core_start(Script, Transport),
    try Fun(Core) after core_stop(Core) end.

fail_first(N, Code) ->
    fun(No) when No =< N -> {fatal, Code}; (_) -> ok end.

open(Clock) ->
    dleam_ws:open_backend(<<"db">>, <<"role">>, <<"pw">>, conf(Clock), false).

registry() ->
    case whereis(dleam_pool_registry) of
        undefined ->
            {ok, _} = dleam_pool:start_registry(#{size => 1, wait_ms => 200, idle_ms => 60000,
                                                  auth_ttl_ms => 60000, max_age_ms => 60000}),
            ok;
        _ -> ok
    end.

%% ---------------------------------------------------------------- 試し

%% 1:核が起き上がる最中(57P03)の断りは、client に返さず待って繋ぎ直す。窓は終わらない(止まった時計)ので、
%% 断り 3 回の後の 4 回目で通る
retries_57p03_until_the_core_is_up_test_() ->
    {timeout, 60, fun() -> with_core(fail_first(3, <<"57P03">>), fun(Core) ->
        ?assertMatch({ok, _Sock, 7, 9, _Params, _Mat}, open(frozen())),
        ?assertEqual(4, attempts(Core))
    end) end}.

%% Q4(契約 2026-12-10_02、役員 12-10「箱を待つ間に接続を断らず待たせる」):核が断らずに答えを遅らせた時(CPU が混んで席の待ち)、
%% 前段は開け 1 回の待ち(auth_ms)で切らず、答えが来るまで待って通す。auth_ms を 100 にし、核の見せかけは 300 ms 遅れて通す ──
%% 認証の答えの待ちを auth_ms で切る build(Q4 の前)は {error, timeout} を返して落ちる。合否は「通ったか」だけ(時間を線にしない)
slow_core_answer_is_waited_not_refused_test_() ->
    {timeout, 60, fun() -> with_core(fun(_) -> {slow_ok, 300} end, fun(Core) ->
        Conf = (conf(frozen()))#{auth_ms => 100},
        ?assertMatch({ok, _Sock, 7, 9, _Params, _Mat}, dleam_ws:open_backend(<<"db">>, <<"role">>, <<"pw">>, Conf, false)),
        ?assertEqual(1, attempts(Core))
    end) end}.

%% Q5(契約 2026-12-10_02、役員 12-10「88ms は遅い」):前段 → 核の接続は nodelay = true。Erlang の gen_tcp の既定は false で、
%% 核の宛先が TCP の時、小さい要求(Parse/Bind/Sync)が遅延 ACK(40 ms)と Nagle の噛み合いで 40 ms 刻みに遅れうる。
%% 自台の核の Unix socket(配備の既定)には Nagle が無く nodelay は無視される(getopts は [])ので、この試しは tcp の核で見る。
%% open_backend の socket を inet:getopts で見る ── nodelay を足さない build は false で落ちる(合否は設定の値で、時間を線にしない)
open_backend_socket_is_nodelay_test_() ->
    {timeout, 60, fun() -> with_core(fun(_) -> ok end, tcp, fun(_Core) ->
        {ok, Sock, 7, 9, _Params, _Mat} = open(frozen()),
        ?assertEqual({ok, [{nodelay, true}]}, inet:getopts(Sock, [nodelay]))
    end) end}.

%% 2:核の席が埋まっている(53300)の断りも同じ
retries_53300_until_a_seat_frees_test_() ->
    {timeout, 60, fun() -> with_core(fail_first(2, <<"53300">>), fun(Core) ->
        ?assertMatch({ok, _Sock, 7, 9, _Params, _Mat}, open(frozen())),
        ?assertEqual(3, attempts(Core))
    end) end}.

%% 3:待つのは窓(open_retry_ms)の内だけ。窓を過ぎたら最後の断り(57P03)をそのまま返し、もう開けない(無限に待たない)。
%% 窓の終わりは試しが知らせる:核の見せかけは 3 度目の断りを受けた時に時計を窓の外へ進め、4 度目からは通す。
%% 窓を見ずに開け直す build は 4 度目で通って {ok, ..} になり、開け直さない build は 1 度目の断りを返す ── どちらも台の速さに依らず落ちる
gives_up_after_the_window_test_() ->
    {timeout, 60, fun() ->
        Clock = clock_new(),
        Script = fun(3) -> clock_past_window(Clock), {fatal, <<"57P03">>};
                    (No) when No < 3 -> {fatal, <<"57P03">>};
                    (_) -> ok end,
        with_core(Script, fun(Core) ->
            ?assertMatch({error, {pg, #{$C := <<"57P03">>, $M := <<"the core says no #3">>}}}, open(clock_fun(Clock))),
            ?assertEqual(3, attempts(Core))
        end)
    end}.

%% 4:password の誤りなど、核が「今は受けられない」でない断りは待たずに 1 度で返す。2 度目からは通す見せかけなので、
%% 開け直す build は {ok, ..} になる
does_not_retry_other_refusals_test_() ->
    {timeout, 60, fun() -> with_core(fail_first(1, <<"28P01">>), fun(Core) ->
        ?assertMatch({error, {pg, #{$C := <<"28P01">>}}}, open(frozen())),
        ?assertEqual(1, attempts(Core))
    end) end}.

%% 5:台の予算 N の 1 本を取った session が待って開け直すので、核に同時に開く接続は N を越えない。
%% session 12 本・予算 N = 3、核は最初の 15 回を 57P03 で断る。窓は終わらない(止まった時計)ので全部が最後は通り、
%% 核に来たのは断り 15 と通し 12 のちょうど 27。核の同時の接続の最大は N 以下(台の予算の性質)
concurrent_opens_stay_within_the_budget_test_() ->
    {timeout, 120, fun() ->
        registry(),
        N = 3,
        Old = dleam_pool:budget(),
        dleam_pool:set_budget(dleam_pool:conns() + N),
        try with_core(fail_first(15, <<"57P03">>), fun(Core) ->
            Self = self(),
            Pids = [spawn_link(fun() ->
                        ok = dleam_pool:auth_take(?NO_LINE_MS),
                        R = open(frozen()),
                        case R of {ok, Sock, _, _, _, _} -> gen_tcp:close(Sock); _ -> ok end,
                        dleam_pool:auth_give(),
                        Self ! {done, self(), R}
                    end) || _ <- lists:seq(1, 12)],
            Rs = [receive {done, P, R} -> R end || P <- Pids],
            ?assertEqual(12, length([ok || {ok, _, _, _, _, _} <- Rs])),
            ?assert(max_open(Core) =< N),
            ?assertEqual(15 + 12, attempts(Core))
        end)
        after dleam_pool:set_budget(Old)
        end
    end}.

%% 6:HTTP の口(dleam_exec)も、新しい接続が 57P03 で断られたら間を置いて借り直す(53300 は前から)。核の見せかけは最初の 3 回を断り、
%% 4 回目は繋がるが確かめの問いで閉じる(Postgres の代わりなので)。打ち直しが無ければ来た数は 1。dleam_exec の打ち直しは
%% 回数(CONN_RETRIES = 6)で数え、時計を見ないので、来た数 4 は台の速さに依らない
http_retries_57p03_on_a_new_connection_test_() ->
    {timeout, 60, fun() ->
        registry(),
        {ok, _} = application:ensure_all_started(epgsql),
        with_core(fail_first(3, <<"57P03">>), fun(Core) ->
            R = dleam_exec:execute(<<"db_k2b">>, <<"role_k2b">>, <<"pw">>, [{<<"select 1">>, []}], none),
            ?assertMatch({error, {unavailable, <<"writable check failed">>}}, R),
            ?assertEqual(4, attempts(Core))
        end)
    end}.

%% ---------------------------------------------------------------- 便 P1:書ける確かめの誤りを「切り替え中」に畳まない
%%
%% T12 r3 の F13:書ける primary かの確かめの問いが負荷の下で 57014(statement timeout)など DB の誤りで返ると、前段は
%% 切り替えの類(HTTP の 503 `writable check failed`、/v2 の FATAL 57P03)で返し、切り替えの無い時に切り替えの類が出た。
%% 直しは、primary でないと分からない誤りはその誤りのまま返す。切り替えの類は、確かめが答えて「書けない」と分かった時と、
%% DB に届かない側の誤り(08・57P01..03・53300)・socket の断の時だけ。核は見せかけ(確かめの問いに決めた答えを返す)。
%% 時間・回数は合否に使わない(答えの形だけを見る)

-define(NOT_PRIMARY_HTTP, [<<"true">>, <<"sync1">>, null, null]).
-define(NOT_PRIMARY_WS, [<<"true">>, <<"sync1">>, null, null, null]).

http_check(Reply) ->
    registry(),
    {ok, _} = application:ensure_all_started(epgsql),
    with_core(fun(_) -> {check, Reply} end, fun(_Core) ->
        dleam_exec:execute(<<"db_p1">>, <<"role_p1">>, <<"pw">>, [{<<"select 1">>, []}], none)
    end).

ws_check(Reply) ->
    with_core(fun(_) -> {check, Reply} end, fun(_Core) ->
        {ok, Sock, _, _, _, _} = open(frozen()),
        try dleam_ws:session_checks(#{be => Sock, repl => false}) after gen_tcp:close(Sock) end
    end).

%% HTTP:確かめが 57014 で返れば、客は 57014(400 の Postgres の誤り)を受ける。unavailable(503)でも `writable check failed` でもない
http_check_57014_is_returned_as_57014_test_() ->
    {timeout, 60, fun() ->
        R = http_check({error, <<"57014">>}),
        ?assertMatch({error, {postgres, _}}, R),
        {error, {postgres, PgError}} = R,
        ?assertEqual(<<"57014">>, element(3, PgError))
    end}.

%% HTTP:primary でないと答えれば今どおり切り替えの類(unavailable)
http_check_not_primary_is_unavailable_test_() ->
    {timeout, 60, fun() ->
        ?assertMatch({error, {unavailable, <<"connected node is not a writable primary">>}}, http_check({row, ?NOT_PRIMARY_HTTP}))
    end}.

%% HTTP:DB に届かない側の誤り(57P01 = 管理者による停止)も今どおり unavailable(確かめが失敗した)
http_check_unreachable_code_is_unavailable_test_() ->
    {timeout, 60, fun() ->
        ?assertMatch({error, {unavailable, <<"writable check failed">>}}, http_check({error, <<"57P01">>}))
    end}.

%% 鍵の確かめの口(with_conn。dleam_screen・dleam_idp_sql):確かめが 57014 で返っても {postgres, _} にしない。呼び手は
%% {postgres, _} を「鍵が Postgres に断られた」(401 bad_key)と読むので、今まで通り unavailable(503)。便 P1 の追従(柏木 ゲート 2 P2)
with_conn_check_57014_is_unavailable_test_() ->
    {timeout, 60, fun() ->
        registry(),
        {ok, _} = application:ensure_all_started(epgsql),
        R = with_core(fun(_) -> {check, {error, <<"57014">>}} end, fun(_Core) ->
            dleam_exec:with_conn(<<"db_p1w">>, <<"role_p1w">>, <<"pw">>, fun(_) -> ok end)
        end),
        ?assertEqual({error, {unavailable, <<"writable check failed">>}}, R)
    end}.

%% /v2:確かめが 57014 で返れば、FATAL の code はその 57014(57P03 でも `writable check failed` でもない)
ws_check_57014_is_returned_as_57014_test_() ->
    {timeout, 60, fun() ->
        R = ws_check({error, <<"57014">>}),
        ?assertMatch({fatal, <<"57014">>, _}, R),
        {fatal, _, Message} = R,
        ?assertEqual(nomatch, binary:match(Message, <<"writable check failed">>))
    end}.

%% /v2:primary でないと答えれば今どおり 57P03 `connected node is not a writable primary`
ws_check_not_primary_is_57p03_test_() ->
    {timeout, 60, fun() ->
        ?assertEqual({fatal, <<"57P03">>, <<"dleam: database unavailable: connected node is not a writable primary">>},
                     ws_check({row, ?NOT_PRIMARY_WS}))
    end}.

%% /v2:DB に届かない側の誤り(57P01)は今どおり 57P03 `writable check failed`
ws_check_unreachable_code_is_57p03_test_() ->
    {timeout, 60, fun() ->
        ?assertEqual({fatal, <<"57P03">>, <<"dleam: database unavailable: writable check failed">>},
                     ws_check({error, <<"57P01">>}))
    end}.

%% ---------------------------------------------------------------- 便 P1b:書ける確かめを役の口で読む
%%
%% P1 のゲート所見 P1-1:確かめの問いは客の文と同じ実行の道(statement_timeout・backend の取り合い)に並ぶので、P の CPU が詰まると
%% /v2 の受けの 5 秒・HTTP の締め切り 11 秒が 57014 より先に来て、切り替えの無い時に 57P03・503 が出た。直しは、台の keeper の状態の
%% file(dleam_role、hand/node/gate.sh の門と同じ読み)が答えれば SQL の問いを流さない。印(dleam_patchset・dleam.wal_rate)と /v2 の
%% patch は前に SQL の確かめで読んだ値。核の見せかけは 1 度目の開けで確かめに「書ける」と答え(印を覚えさせる)、2 度目からは確かめの
%% 問いに答えない(詰まった形)。確かめの問いが核に届いたら試しへ知らせが来る ── 結果より先にその知らせが来れば、詰まった確かめに
%% 並んだ(落ちる)。合否は答えの形と「確かめが届いたか」だけで見る。時間の線は使わない(止まった時の守りは eunit の timeout)

-define(WRITABLE_HTTP, [<<"false">>, <<"sync1">>, null, null]).
-define(WRITABLE_WS, [<<"false">>, <<"sync1">>, <<"on">>, null, null]).
-define(CLIENT_ROW, [<<"client">>]).

%% keeper の状態の file(current_role・assigned_role。本物は keeper が rename で置く JSON。他の項目は読まない)
role_file(Cur, Asg) ->
    Path = "/tmp/dleam-role-" ++ os:getpid() ++ "-" ++ integer_to_list(erlang:unique_integer([positive])) ++ ".json",
    ok = file:write_file(Path, ["{\"node_id\": 1, \"current_role\": \"", Cur, "\", \"assigned_role\": \"", Asg, "\"}"]),
    Path.

with_role(Path, Fun) ->
    dleam_role:set_source(list_to_binary(Path)),
    dleam_role:forget(),
    try Fun() after dleam_role:set_source(null), dleam_role:forget(), file:delete(Path) end.

%% 1 度目は確かめに Writable で答える核、2 度目からは確かめに答えない核
stalls_after_first(Writable) ->
    Self = self(),
    fun(1) -> {check, {row, Writable}}; (_) -> {check, {stall_check, Self, ?CLIENT_ROW}} end.

%% Fun を別の process で流し、結果か「確かめが詰まった核に届いた」知らせの先に来た方
race(Fun) ->
    Self = self(),
    Ref = make_ref(),
    Pid = spawn(fun() -> Self ! {Ref, Fun()} end),
    receive
        {Ref, R} -> {result, R};
        {check_seen, _} -> exit(Pid, kill), check_sent_to_a_stalled_core
    end.

client_query(Sock) ->
    Q = <<"select 'client'">>,
    ok = gen_tcp:send(Sock, [$Q, <<(byte_size(Q) + 5):32>>, Q, 0]),
    read_rows(Sock, []).

read_rows(Sock, Acc) ->
    {ok, <<Type, Len:32>>} = gen_tcp:recv(Sock, 5, 30000),
    {ok, Body} = case Len - 4 of 0 -> {ok, <<>>}; N -> gen_tcp:recv(Sock, N, 30000) end,
    case Type of
        $D -> <<1:16, L:32, V:L/binary>> = Body, read_rows(Sock, [V | Acc]);
        $Z -> lists:reverse(Acc);
        _ -> read_rows(Sock, Acc)
    end.

http_client(Db) ->
    dleam_exec:with_conn(Db, <<"role_p1b">>, <<"pw">>, fun(C) -> epgsql:squery(C, "select 'client'") end).

%% HTTP:役の口が「書ける」なら、2 度目の新しい接続は確かめの問いを流さず、客の文が通る(57P03・503 `writable check failed` を受けない)
http_role_writable_skips_a_stalled_check_test_() ->
    {timeout, 60, fun() ->
        registry(),
        {ok, _} = application:ensure_all_started(epgsql),
        with_role(role_file("primary", "primary"), fun() ->
            with_core(stalls_after_first(?WRITABLE_HTTP), fun(Core) ->
                %% 1 度目:確かめが答える(印を覚える)。核は客の文にも確かめの行を返すので、客の文の行は見ない
                ?assertMatch({ok, _, _}, http_client(<<"db_p1b_h">>)),
                R = race(fun() -> http_client(<<"db_p1b_h">>) end),
                ?assertMatch({result, {ok, [_], [{<<"client">>}]}}, R),
                ?assertEqual(2, attempts(Core))
            end)
        end)
    end}.

%% HTTP:役の口が「書けない」(目の役が primary でない)なら、確かめの問いが「書ける」と答える核でも切り替えの類(unavailable)
http_role_not_writable_is_unavailable_test_() ->
    {timeout, 60, fun() ->
        registry(),
        {ok, _} = application:ensure_all_started(epgsql),
        with_role(role_file("primary", "draining"), fun() ->
            with_core(fun(_) -> {check, {row, ?WRITABLE_HTTP}} end, fun(_Core) ->
                ?assertEqual({error, {unavailable, <<"connected node is not a writable primary">>}}, http_client(<<"db_p1b_n">>))
            end)
        end)
    end}.

%% HTTP:役の口を置いたが file が無い(答えない)なら、今どおり SQL の確かめ(詰まった核では答えが来ないので、確かめが核に届く)
http_role_no_answer_falls_back_to_the_sql_check_test_() ->
    {timeout, 60, fun() ->
        registry(),
        {ok, _} = application:ensure_all_started(epgsql),
        Missing = role_file("primary", "primary"),
        ok = file:delete(Missing),
        with_role(Missing, fun() ->
            with_core(stalls_after_first(?WRITABLE_HTTP), fun(_Core) ->
                ?assertMatch({ok, _, _}, http_client(<<"db_p1b_m">>)),
                ?assertEqual(check_sent_to_a_stalled_core, race(fun() -> http_client(<<"db_p1b_m">>) end))
            end)
        end)
    end}.

ws_open_check(Db) ->
    {ok, Sock, _, _, _, _} = open(frozen()),
    {dleam_ws:session_checks(ws_state(Sock, Db)), Sock}.

%% session の状態(背景の確かめ dleam_ws:refresh_check/1 が使う role・conf・鍵も持つ。conf の時計は ETS を持たない fun:背景の確かめは
%% 試しの process が終わった後も動くので、試しの process が持つ表を引かせない)
ws_state(Sock, Db) ->
    #{be => Sock, repl => false, database => Db, role => <<"role">>, conf => conf(fun() -> 0 end), key => fun() -> none end}.

%% /v2:役の口が「書ける」なら、2 度目の session は確かめの問いを流さず {ok, 印} で開き、続く客の文の答えが来る
ws_role_writable_skips_a_stalled_check_test_() ->
    {timeout, 60, fun() ->
        with_role(role_file("primary", "primary"), fun() ->
            with_core(stalls_after_first(?WRITABLE_WS), fun(_Core) ->
                {R1, S1} = ws_open_check(<<"db_p1b_w">>),
                gen_tcp:close(S1),
                ?assertEqual({ok, guarded}, R1),
                R = race(fun() ->
                    {R2, S2} = ws_open_check(<<"db_p1b_w">>),
                    try {R2, client_query(S2)} after gen_tcp:close(S2) end
                end),
                ?assertEqual({result, {{ok, guarded}, [<<"client">>]}}, R)
            end)
        end)
    end}.

%% /v2:役の口が「書けない」なら 57P03 `connected node is not a writable primary`(確かめの問いは「書ける」と答える核でも)
ws_role_not_writable_is_57p03_test_() ->
    {timeout, 60, fun() ->
        with_role(role_file("demote_timeout", "demoted"), fun() ->
            with_core(fun(_) -> {check, {row, ?WRITABLE_WS}} end, fun(_Core) ->
                {R, S} = ws_open_check(<<"db_p1b_wn">>),
                gen_tcp:close(S),
                ?assertEqual({fatal, <<"57P03">>, <<"dleam: database unavailable: connected node is not a writable primary">>}, R)
            end)
        end)
    end}.

%% 役の読み:同期の受け手を持つ primary の役だけが「書ける」。single・wait_primary(synchronous_standby_names が空)は SQL の確かめと同じく書けない
role_states_test() ->
    ?assert(dleam_role:writable_state(<<"primary">>)),
    ?assert(dleam_role:writable_state(<<"join_primary">>)),
    ?assert(dleam_role:writable_state(<<"apply_settings">>)),
    [?assertNot(dleam_role:writable_state(S)) || S <- [<<"single">>, <<"wait_primary">>, <<"draining">>, <<"demoted">>,
                                                        <<"secondary">>, <<"init">>, <<"unknown">>]].

%% 柏木 P1b ゲート 2 P2:SQL の確かめは replication の session では pg_is_in_recovery() だけを見て同期の受け手を問わない(single・
%% wait_primary でも通す)。役の口も同じ線:同期の受け手の無い primary の役は unsynced と答え、replication の session だけ通し、
%% HTTP と /v2 の普通の session は切り替えの類。役の file の読みの表(今の役・目の役の組 → 答え)
role_answers_test() ->
    Ask = fun(Cur, Asg) -> with_role(role_file(Cur, Asg), fun dleam_role:ask/0) end,
    ?assertEqual(writable, Ask("primary", "primary")),
    ?assertEqual(writable, Ask("join_primary", "apply_settings")),
    ?assertEqual(unsynced, Ask("wait_primary", "wait_primary")),
    ?assertEqual(unsynced, Ask("single", "single")),
    ?assertEqual(unsynced, Ask("primary", "wait_primary")),
    ?assertEqual(not_writable, Ask("wait_primary", "draining")),
    ?assertEqual(not_writable, Ask("secondary", "secondary")),
    ?assertEqual(not_writable, Ask("init", "single")).

%% 同期の受け手の無い primary の役(wait_primary):replication の session は確かめの問いを流さず {ok, unguarded}(確かめが詰まった核でも
%% 開く)。/v2 の普通の session と HTTP は、確かめの問いが「書ける」と答える核でも切り替えの類
role_unsynced_passes_replication_only_test_() ->
    {timeout, 60, fun() ->
        registry(),
        {ok, _} = application:ensure_all_started(epgsql),
        Self = self(),
        with_role(role_file("wait_primary", "wait_primary"), fun() ->
            with_core(fun(_) -> {check, {stall_check, Self, ?CLIENT_ROW}} end, fun(_Core) ->
                R = race(fun() ->
                    {ok, S, _, _, _, _} = open(frozen()),
                    try dleam_ws:session_checks(#{be => S, repl => true, database => <<"db_p1b_u">>}) after gen_tcp:close(S) end
                end),
                ?assertEqual({result, {ok, unguarded}}, R)
            end),
            with_core(fun(_) -> {check, {row, ?WRITABLE_WS}} end, fun(_Core) ->
                {R, S} = ws_open_check(<<"db_p1b_u">>),
                gen_tcp:close(S),
                ?assertEqual({fatal, <<"57P03">>, <<"dleam: database unavailable: connected node is not a writable primary">>}, R)
            end),
            with_core(fun(_) -> {check, {row, ?WRITABLE_HTTP}} end, fun(_Core) ->
                ?assertEqual({error, {unavailable, <<"connected node is not a writable primary">>}}, http_client(<<"db_p1b_u">>))
            end)
        end)
    end}.

%% ---------------------------------------------------------------- 便 P1d:覚えた印・patch の期限、役の口の時間切れ
%%
%% P1b のゲート所見 P1-1:役の口が「書ける」と答えると、印(dleam.wal_rate)と patch の確かめは前に SQL の確かめで読んだ値のまま、
%% SQL の確かめが走らない限り更新されなかった。直しは dleam_role の期限:期限が来た値も客の開けは覚えた値のまま通し、背景で SQL の確かめ
%% (dleam_exec:refresh_query/0。PG の起動の印も読む)を 1 本流して入れ替える。
%% 試しは偽の核と偽の時計で見る(期限は試しの時計を進めて越す。決まった秒を寝ない)。観測の口(dleam_role:set_observer/1)が、背景の確かめの始まり
%% ({dleam_role, refresh_started, Db}、開けが返る前に届く)と終わり({dleam_role, refreshed, Db, replaced | dropped | gave_up})を試しへ知らせる。
%% 核の見せかけは、開けの確かめの問いに「書ける」と答え、背景の確かめの問い(pg_postmaster_start_time を含む)には Cfg の gate で答える:
%%   hold = 試しが release を送るまで返さない(客の開けが背景の結果を待たないことを、結果より先に開けが返ることで見る)| pass | stall(答えない)
%%   | {error, Code} | not_writable。返す値(rate・start・protect)も Cfg で替える

-define(P1D_GUARD_MS, 20000).

p1d_cfg() ->
    Cfg = ets:new(p1d_cfg, [public, set]),
    ets:insert(Cfg, [{gate, pass}, {rate, null}, {start, <<"t1">>}, {protect, <<"on">>}, {refresh_n, 0}, {sql_n, 0}]),
    Cfg.

p1d_core(Cfg) ->
    Self = self(),
    Get = fun(K) -> ets:lookup_element(Cfg, K, 2) end,
    F = fun(Body) ->
        case binary:match(Body, <<"pg_postmaster_start_time">>) of
            nomatch ->
                %% 開けの確かめ(HTTP は 4 列、/v2 は patch の列が入って 5 列)と客の文
                ets:update_counter(Cfg, sql_n, 1),
                case binary:match(Body, <<"dleam.protect_synchronous_commit">>) of
                    nomatch -> {row, [<<"false">>, <<"sync1">>, <<"dleam">>, Get(rate)]};
                    _ -> {row, [<<"false">>, <<"sync1">>, Get(protect), <<"dleam">>, Get(rate)]}
                end;
            _ ->
                ets:update_counter(Cfg, refresh_n, 1),
                Self ! {refresh_query, self()},
                case Get(gate) of
                    hold -> receive release -> ok end, {row, p1d_refresh_row(Get)};
                    pass -> {row, p1d_refresh_row(Get)};
                    stall -> stall;
                    not_writable -> {row, [<<"true">>, <<"sync1">>, Get(protect), <<"dleam">>, Get(rate), Get(start)]};
                    {error, Code} -> {error, Code}
                end
        end
    end,
    fun(_) -> {check, {dyn, F}} end.

p1d_refresh_row(Get) ->
    [<<"false">>, <<"sync1">>, Get(protect), <<"dleam">>, Get(rate), Get(start)].

%% 期限を 1000 ms、時計を試しの物にして、役の口(primary・primary)と観測の口を置く。Fun(Cfg, Advance)。Advance() で期限の分だけ時計を進める
with_ttl(Fun) ->
    registry(),
    {ok, _} = application:ensure_all_started(epgsql),
    Clock = ets:new(p1d_clock, [public, set]),
    ets:insert(Clock, {now, 0}),
    dleam_role:set_clock(fun() -> ets:lookup_element(Clock, now, 2) end),
    dleam_role:set_ttl(1000),
    dleam_role:set_observer(self()),
    flush_p1d(),
    Advance = fun() -> ets:update_counter(Clock, now, 1000) end,
    try
        with_role(role_file("primary", "primary"), fun() ->
            Cfg = p1d_cfg(),
            with_core(p1d_core(Cfg), fun(_Core) -> Fun(Cfg, Advance) end)
        end)
    after
        dleam_role:set_clock(none), dleam_role:set_ttl(null), dleam_role:set_observer(none), flush_p1d()
    end.

flush_p1d() ->
    receive {dleam_role, _, _} -> flush_p1d(); {dleam_role, _, _, _} -> flush_p1d(); {refresh_query, _} -> flush_p1d()
    after 0 -> ok end.

%% Fun を別の process で流し、結果が guard の内に返らなければ did_not_return(返らない = 背景の確かめを待っている)
returns(Fun) ->
    Self = self(),
    Ref = make_ref(),
    Pid = spawn(fun() -> Self ! {Ref, Fun()} end),
    receive {Ref, R} -> {returned, R}
    after ?P1D_GUARD_MS -> exit(Pid, kill), did_not_return end.

%% 背景の確かめの始まり・終わり・核に届いた問い:来るまで待つ(来なければ none。guard は止まった時の守りで、合否の線でない)
got_started(Db) -> receive {dleam_role, refresh_started, Db} -> started after ?P1D_GUARD_MS -> none end.
got_refreshed(Db) -> receive {dleam_role, refreshed, Db, Outcome} -> Outcome after ?P1D_GUARD_MS -> none end.
got_query() -> receive {refresh_query, Pid} -> Pid after ?P1D_GUARD_MS -> none end.
%% 来ていない(開けが返った時点で届いているはずの知らせが無い)
no_started(Db) -> receive {dleam_role, refresh_started, Db} -> started after 0 -> none end.
%% 開けが返った時点で、背景の確かめの終わりの知らせがまだ無い(hold・stall の核は背景の問いに答えないので、終わりが開けより先に来るのは
%% 開けが背景の確かめを待った時だけ ── ?BG_MS で切られても gave_up が開けより先に来る。guard の時間切れ(did_not_return)は ?BG_MS より
%% 長いので、待つ壊しはこの知らせの順で落とす)
no_refreshed(Db) -> receive {dleam_role, refreshed, Db, Outcome} -> Outcome after 0 -> none end.

%% (a)(HTTP の口)期限の前は背景の確かめを流さない。期限の後は背景で 1 本だけ流れ、客の開けはその結果を待たない(核は背景の問いを
%% 試しが release するまで返さないので、開けが返った時に終わりの知らせが無いことで見る)。結果は入れ替わり、同じ database の確かめは重ならない
http_ttl_refreshes_in_the_background_without_making_the_open_wait_test_() ->
    {timeout, 120, fun() -> with_ttl(fun(Cfg, Advance) ->
        Db = <<"db_p1d_h">>,
        %% 1 度目:覚えていないので SQL の確かめで読んで覚える(背景の確かめは流れない)
        ?assertMatch({ok, _, _}, http_client(Db)),
        %% 期限の前の開け:覚えた値で通す、背景の確かめは始まらない
        ?assertMatch({returned, {ok, _, _}}, returns(fun() -> http_client(Db) end)),
        ?assertEqual(none, no_started(Db)),
        ?assertEqual(0, ets:lookup_element(Cfg, refresh_n, 2)),
        %% 期限の後の開け:背景の確かめが 1 本始まるが、開けは返る(核はまだ背景の問いに答えない)
        ets:insert(Cfg, {gate, hold}),
        Advance(),
        ?assertMatch({returned, {ok, _, _}}, returns(fun() -> http_client(Db) end)),
        ?assertEqual(none, no_refreshed(Db)),
        ?assertEqual(started, got_started(Db)),
        %% 背景の確かめの途中でもう 1 度開く:同じ database に 2 本目は流れない
        ?assertMatch({returned, {ok, _, _}}, returns(fun() -> http_client(Db) end)),
        ?assertEqual(none, no_refreshed(Db)),
        ?assertEqual(none, no_started(Db)),
        Pid = got_query(),
        ?assert(is_pid(Pid)),
        Pid ! release,
        ?assertEqual(replaced, got_refreshed(Db)),
        ?assertEqual(1, ets:lookup_element(Cfg, refresh_n, 2))
    end) end}.

%% (b)(/v2)wal_rate を 0 から 0 より大へ替えると、期限の後の背景の確かめで guarded から unguarded へ替わる。期限の開けは覚えた値(guarded)のまま、
%% 入れ替わった後の開けは unguarded。入れ替わった後は期限の前なので、確かめはもう流れない
ws_ttl_replaces_the_mode_after_the_expiry_test_() ->
    {timeout, 120, fun() -> with_ttl(fun(Cfg, Advance) ->
        Db = <<"db_p1d_m">>,
        Open = fun() -> {R, S} = ws_open_check(Db), gen_tcp:close(S), R end,
        ?assertEqual({ok, guarded}, Open()),
        ets:insert(Cfg, [{rate, <<"1MB">>}, {gate, pass}]),
        %% 期限の前:替わらない
        ?assertEqual({returned, {ok, guarded}}, returns(Open)),
        ?assertEqual(none, no_started(Db)),
        Advance(),
        ?assertEqual({returned, {ok, guarded}}, returns(Open)),
        ?assertEqual(started, got_started(Db)),
        ?assertEqual(replaced, got_refreshed(Db)),
        ?assertEqual({returned, {ok, unguarded}}, returns(Open)),
        ?assertEqual(none, no_started(Db)),
        ?assertEqual(1, ets:lookup_element(Cfg, refresh_n, 2))
    end) end}.

%% (c)背景の確かめが詰まっても、客の開けは覚えた値で通る。詰まっている間は 2 本目を流さない
ws_ttl_a_stalled_refresh_does_not_stop_the_opens_test_() ->
    {timeout, 120, fun() -> with_ttl(fun(Cfg, Advance) ->
        Db = <<"db_p1d_s">>,
        Open = fun() -> {R, S} = ws_open_check(Db), gen_tcp:close(S), R end,
        ?assertEqual({ok, guarded}, Open()),
        ets:insert(Cfg, [{gate, stall}, {rate, <<"1MB">>}]),
        Advance(),
        ?assertEqual({returned, {ok, guarded}}, returns(Open)),
        ?assertEqual(none, no_refreshed(Db)),
        ?assertEqual(started, got_started(Db)),
        ?assert(is_pid(got_query())),
        %% 詰まったままの間に何度開いても、覚えた値で通り、背景の確かめは増えない
        ?assertEqual({returned, {ok, guarded}}, returns(Open)),
        ?assertEqual({returned, {ok, guarded}}, returns(Open)),
        ?assertEqual(none, no_refreshed(Db)),
        ?assertEqual(none, no_started(Db)),
        ?assertEqual(1, ets:lookup_element(Cfg, refresh_n, 2))
    end) end}.

%% (e)背景の確かめが「書けない」「誤り」を返したら覚えた値を捨てる。次の開けは SQL の確かめに戻って覚え直す
ws_ttl_a_refresh_that_fails_drops_the_values_test_() ->
    {timeout, 120, fun() -> with_ttl(fun(Cfg, Advance) ->
        Db = <<"db_p1d_e">>,
        Open = fun() -> {R, S} = ws_open_check(Db), gen_tcp:close(S), R end,
        ?assertEqual({ok, guarded}, Open()),
        lists:foreach(fun(Gate) ->
            ets:insert(Cfg, {gate, Gate}),
            Advance(),
            ?assertEqual({returned, {ok, guarded}}, returns(Open)),
            ?assertEqual(dropped, got_refreshed(Db)),
            ?assertEqual(undefined, dleam_role:known_mode(Db)),
            ?assertEqual(undefined, dleam_role:known_patch()),
            %% 次の開けは SQL の確かめ(核の開けの確かめの数が 1 つ増える)で覚え直す
            N0 = ets:lookup_element(Cfg, sql_n, 2),
            ?assertEqual({ok, guarded}, Open()),
            ?assertEqual(N0 + 1, ets:lookup_element(Cfg, sql_n, 2)),
            ?assertEqual(guarded, dleam_role:known_mode(Db))
        end, [not_writable, {error, <<"57014">>}])
    end) end}.

%% (d)PG の起動の印が替わると、他の database の値(まだ期限の前でも)を捨て、patch を読み直す。印が同じなら他の database の値は残る
ws_ttl_a_changed_start_mark_drops_the_other_values_test_() ->
    {timeout, 120, fun() -> with_ttl(fun(Cfg, Advance) ->
        A = <<"db_p1d_a">>,
        B = <<"db_p1d_b">>,
        Open = fun(Db) -> {R, S} = ws_open_check(Db), gen_tcp:close(S), R end,
        ?assertEqual({ok, guarded}, Open(A)),
        ?assertEqual({ok, guarded}, Open(B)),
        %% 1 度目の背景の確かめ:起動の印 t1 を覚える(他の database の値は残る)
        Advance(),
        ?assertEqual({returned, {ok, guarded}}, returns(fun() -> Open(A) end)),
        ?assertEqual(replaced, got_refreshed(A)),
        ?assertEqual(guarded, dleam_role:known_mode(B)),
        %% PG が起こし直された:起動の印が t2、build の入れ替えで patch が外れた
        ets:insert(Cfg, [{start, <<"t2">>}, {protect, <<"off">>}]),
        Advance(),
        ?assertEqual({returned, {ok, guarded}}, returns(fun() -> Open(A) end)),
        ?assertEqual(replaced, got_refreshed(A)),
        ?assertEqual(undefined, dleam_role:known_mode(B)),
        ?assertEqual(false, dleam_role:known_patch()),
        ?assertEqual(guarded, dleam_role:known_mode(A)),
        %% 起動の印が同じなら、他の database の値は残る(B は覚え直す。patch は戻す)
        ets:insert(Cfg, {protect, <<"on">>}),
        ?assertEqual({ok, guarded}, Open(B)),
        Advance(),
        ?assertEqual({returned, {ok, guarded}}, returns(fun() -> Open(A) end)),
        ?assertEqual(replaced, got_refreshed(A)),
        ?assertEqual(guarded, dleam_role:known_mode(B))
    end) end}.

%% (d')patch の無い build(pg_settings に dleam.protect_synchronous_commit の行が無く NULL)へ入れ替わったのを、起動の印をまだ覚えていない
%% 背景の確かめ(SQL の確かめで覚えた後の 1 本目)が読んでも、覚えた patch の true を残さない(SQL の確かめの patch_ok/1 と同じく false)。
%% 次の /v2 の開けは 0A000(patch の無い台で口を閉じる)
ws_ttl_a_refresh_without_the_patch_row_drops_the_patch_test_() ->
    {timeout, 120, fun() -> with_ttl(fun(Cfg, Advance) ->
        Db = <<"db_p1d_n">>,
        Open = fun() -> {R, S} = ws_open_check(Db), gen_tcp:close(S), R end,
        ?assertEqual({ok, guarded}, Open()),
        ?assertEqual(true, dleam_role:known_patch()),
        ets:insert(Cfg, {protect, null}),
        Advance(),
        ?assertEqual({returned, {ok, guarded}}, returns(Open)),
        ?assertEqual(replaced, got_refreshed(Db)),
        ?assertEqual(false, dleam_role:known_patch()),
        ?assertMatch({returned, {fatal, <<"0A000">>, _}}, returns(Open))
    end) end}.

%% 設定 `role_ttl_ms`:正の整数だけ。無い・null・0・文字は既定の 30 秒
role_ttl_conf_test() ->
    Ttl = fun(V) -> dleam_role:set_ttl(V), persistent_term:get(dleam_role_ttl) end,
    try
        ?assertEqual(30000, Ttl(null)),
        ?assertEqual(5, Ttl(5)),
        ?assertEqual(30000, Ttl(0)),
        ?assertEqual(30000, Ttl(<<"5">>)),
        ?assertEqual(30000, Ttl(-1))
    after dleam_role:set_ttl(null) end.

%% (g)便 Q3(監査 B-P0-1):背景の確かめの接続は台の予算 N から待たずに取る(dleam_pool:auth_take(0))。予算が満ちていれば核へ繋がず
%% (背景の問いは核に届かない)、誤りと同じく覚えた値を捨てる。直す前は予算の外で核へ繋ぎ、問いが届いて入れ替わった(replaced)。
%% /v2 は開けから背景の確かめまで通しで見る(ws_open_check は試しが直に開くので予算を通らない)。HTTP の口は池の接続の開けが予算を
%% 通るので、背景の確かめ(dleam_exec:refresh_check/3)を別の process で直に呼ぶ
ttl_refresh_does_not_open_past_a_full_budget_test_() ->
    {timeout, 120, fun() -> with_ttl(fun(Cfg, Advance) ->
        Db = <<"db_q3_w">>,
        Open = fun() -> {R, S} = ws_open_check(Db), gen_tcp:close(S), R end,
        %% 前の試しの背景の確かめ(核が止まって誤りで終わると patch を捨てる)が終わってから覚える
        ?assert(no_refresh_running(1000)),
        with_full_budget(fun() ->
            ?assertEqual({ok, guarded}, Open()),
            Advance(),
            ?assertEqual({returned, {ok, guarded}}, returns(Open)),
            ?assertEqual(started, got_started(Db)),
            ?assertEqual(dropped, got_refreshed(Db)),
            ?assertEqual({returned, {error, busy}},
                         returns(fun() -> dleam_exec:refresh_check(<<"db_q3_h">>, <<"role_p1b">>, <<"pw">>) end)),
            ?assertEqual(0, ets:lookup_element(Cfg, refresh_n, 2))
        end),
        %% 予算が空けば背景の確かめは今どおり繋ぐ(覚え直した後、期限の後に入れ替わる)
        ?assertEqual({ok, guarded}, Open()),
        Advance(),
        ?assertEqual({returned, {ok, guarded}}, returns(Open)),
        ?assertEqual(replaced, got_refreshed(Db)),
        ?assertMatch({returned, {ok, [_ | _]}},
                     returns(fun() -> dleam_exec:refresh_check(<<"db_q3_h">>, <<"role_p1b">>, <<"pw">>) end)),
        ?assertEqual(2, ets:lookup_element(Cfg, refresh_n, 2))
    end) end}.

%% 流れている背景の確かめ(dleam_role の {refreshing, Db} の行。答えを入れ終えてから消える)が無くなるまで待つ(20 ms ごと、N 回まで)
no_refresh_running(N) ->
    case ets:match(dleam_role_known, {{refreshing, '_'}, '_', '_'}) of
        [] -> true;
        _ when N > 0 -> receive after 20 -> ok end, no_refresh_running(N - 1);
        _ -> false
    end.

%% 予算を 1 にして、試しの持ち手が認証の 1 本を取る(列で待つ:前の試しの接続が閉じ終えて数えが 0 になってから取る)。持ち手が持つ間は
%% 数えが 1 を下回らないので、他の接続の閉じで空きが出ない。取れたか・満ちたかは別の process で見る(試しの process は前の試しで 1 本を
%% 持っていることがあり、持ち手には auth_take が ok を返す)
with_full_budget(Fun) ->
    dleam_pool:set_budget(1),
    Holder = take_in_another(hold, 10000),
    try
        ?assertEqual(ok, element(2, Holder)),
        ?assertEqual(full, element(2, take_in_another(give_back, 0))),
        Fun()
    after
        Pid = element(1, Holder),
        Mon = erlang:monitor(process, Pid),
        exit(Pid, kill),
        receive {'DOWN', Mon, process, Pid, _} -> ok end,
        dleam_pool:set_budget(undefined)
    end.

take_in_another(Then, WaitMs) ->
    Self = self(),
    Pid = spawn(fun() ->
        Took = dleam_pool:auth_take(WaitMs),
        Self ! {q3_took, self(), Took},
        case Then of hold -> receive stop -> ok end; give_back -> ok end
    end),
    receive {q3_took, Pid, Took} -> {Pid, Took} end.

%% 役の口の 0.5 秒の時間切れ(P1b のゲート所見 P1-3):file の読みが返らない形(FIFO。読む側の open が書く側を待つ)なら no_answer で、
%% SQL の確かめに戻る(詰まった核では確かめが核に届く)。時間切れが無いと ask/0 が返らない(guard の内に返らなければ did_not_return で落ちる)
role_ask_times_out_on_a_file_that_does_not_answer_test_() ->
    {timeout, 120, fun() ->
        registry(),
        {ok, _} = application:ensure_all_started(epgsql),
        Self = self(),
        Fifo = "/tmp/dleam-role-fifo-" ++ os:getpid() ++ "-" ++ integer_to_list(erlang:unique_integer([positive])),
        _ = os:cmd("mkfifo " ++ Fifo),
        try
            dleam_role:set_source(list_to_binary(Fifo)),
            dleam_role:forget(),
            ?assertEqual({returned, no_answer}, returns(fun dleam_role:ask/0)),
            ?assertEqual(1, dleam_role:readers()),
            %% 詰まった読みが残っている間は新しい読みを起こさない(2 度目の ask も no_answer、詰まった読みは 1 本のまま)
            ?assertEqual({returned, no_answer}, returns(fun dleam_role:ask/0)),
            ?assertEqual(1, dleam_role:readers()),
            with_core(fun(_) -> {check, {stall_check, Self, ?CLIENT_ROW}} end, fun(_Core) ->
                ?assertEqual(check_sent_to_a_stalled_core, race(fun() -> http_client(<<"db_p1d_f">>) end))
            end)
        after
            dleam_role:set_source(null),
            dleam_role:forget(),
            %% 読む側の open で止まった process(切った後も file の thread は止まっている)を、書く側を開けて放す
            [spawn(fun() -> case file:open(Fifo, [write, raw]) of {ok, F} -> file:close(F); _ -> ok end end) || _ <- [1, 2, 3]],
            file:delete(Fifo)
        end
    end}.

%% ---------------------------------------------------------------- 便 S2d・S2dr2:28P01 を 1 回だけ繋ぎ直す
%%
%% 核は在る DB・在る role の「戻し中・戻せなかった・写しが無い・接続の前の表・像の写し」を、無い DB と同じ偽の SCRAM の交わしに
%% 落として 28P01 で断る(S2・S2r2)。偽の交わしの R11 の塩は verifier と関係の無い mock_salt(db, user)(見せかけの mock、源は
%% mock_exchange の注)。前段は、客の手元の鍵(password、または session が覚えた鍵)が前に同じ (database, role) で通った物の時だけ
%% 1 回繋ぎ直し、2 回目はそのまま返す。
%% 合否は数えの性質(核への試みの数が 1 か 2 か)と返った断りの形で見る。時間の線・sleep の後の 1 回の確かめは使わない(繋ぎ直しの間は
%% Conf の auth_retry_ms = 1 ms で、待ちが終わってから open が返る)。Script の No は核に来た順:1 が前に通る開け、2 以降が試しの開け。
%% 試しごとに別の database 名(通った鍵の記録は台で 1 つの表なので、他の試しの記録と混ざらない)

-define(ROLE, <<"role">>).
-define(CORE_28P01, <<"password authentication failed for user \"role\"">>).
-define(CHANGED, <<"password authentication failed: the role's password was changed; reconnect with the new password">>).

pw_ok() -> {scram, <<"pw1">>}.
mock() -> mock.

open_as(Db, Pw, Clock) ->
    dleam_ws:open_backend(Db, ?ROLE, Pw, conf(Clock), false).

%% 開けて閉じる(通った鍵の記録を作る)。session が覚える鍵(Mat)を返す
pass_once(Db, Pw) ->
    {ok, Sock, _, _, _, Mat} = open_as(Db, Pw, frozen()),
    gen_tcp:close(Sock),
    Mat.

%% 試しの本体:No 1 = 前に通る開け、2 以降は Script。返すのは {2 回目以降の開けの結果, その開けで核に来た数}
second_open(Db, Pw1, Pw2, Script, Clock) ->
    registry(),
    with_core(Script, fun(Core) ->
        _ = pass_once(Db, Pw1),
        1 = attempts(Core),
        R = open_as(Db, Pw2, Clock),
        close_ok(R),
        {R, attempts(Core) - 1}
    end).

%% 覚えた鍵の道(取引の間だけ借りる新しい接続 = Repl false、聞き役の開き = listen):password で 1 回通し、session が覚えた鍵
%% {key, Mat} で開く。Before は開く前にすること(forget_role など)
key_open(Db, Repl, Script, Before) ->
    registry(),
    with_core(Script, fun(Core) ->
        Mat = pass_once(Db, <<"pw1">>),
        1 = attempts(Core),
        Before(),
        R = dleam_ws:open_backend(Db, ?ROLE, {key, Mat}, conf(frozen()), Repl),
        close_ok(R),
        {R, attempts(Core) - 1}
    end).

close_ok({ok, Sock, _, _, _, _}) -> gen_tcp:close(Sock);
close_ok(_) -> ok.

script(Seq) ->
    fun(No) -> lists:nth(min(No, length(Seq)), Seq) end.

%% 0:見せかけの偽の交わしの形が本物の核と同じこと(R11 の塩は mock_salt(db, user)で verifier の塩でない、回数 4096、
%% proof を照らさず核の 28P01 の field で終わる)。見せかけを verifier の塩に戻す壊し(s2d-double-verifier-salt)はここで落ちる
s2d_0_the_double_refuses_like_the_core_test_() ->
    {timeout, 60, fun() ->
        with_core(script([mock()]), fun(#{path := Path, tab := Tab}) ->
            {ok, S} = gen_tcp:connect({local, Path}, 0, [binary, {active, false}, {packet, raw}]),
            Body = iolist_to_binary([<<196608:32>>, "user", 0, "role", 0, "database", 0, "s2d_0", 0, 0]),
            ok = gen_tcp:send(S, [<<(byte_size(Body) + 4):32>>, Body]),
            {ok, $R, <<10:32, "SCRAM-SHA-256", 0, 0>>} = recv_msg(S),
            First = <<"n,,n=,r=abcdefghijkl">>,
            send_msg(S, $p, [<<"SCRAM-SHA-256">>, 0, <<(byte_size(First)):32>>, First]),
            {ok, $R, <<11:32, ServerFirst/binary>>} = recv_msg(S),
            [<<"r=", Nonce/binary>>, <<"s=", Salt64/binary>>, <<"i=4096">>] = binary:split(ServerFirst, <<",">>, [global]),
            <<"abcdefghijkl", _SrvNonce/binary>> = Nonce,
            Salt = base64:decode(Salt64),
            ?assertEqual(mock_salt(ets:lookup_element(Tab, seed, 2), <<"s2d_0">>, <<"role">>), Salt),
            ?assertNotEqual(verifier_salt(<<"pw1">>), Salt),
            send_msg(S, $p, [<<"c=biws,r=">>, Nonce, <<",p=AAAA">>]),
            {ok, $E, Err} = recv_msg(S),
            ?assertEqual([<<"SFATAL">>, <<"VFATAL">>, <<"C28P01">>, <<"M", (?CORE_28P01)/binary>>,
                          <<"Fauth.c">>, <<"L313">>, <<"Rauth_failed">>, <<>>, <<>>],
                         binary:split(Err, <<0>>, [global])),
            gen_tcp:close(S)
        end)
    end}.

%% a:前に通った (db, role) で核が 1 回だけ偽の交わしで断ると、1 回繋ぎ直して通る(核への試みは 2)
s2d_a_retries_once_on_a_key_that_passed_before_test_() ->
    {timeout, 60, fun() ->
        {R, Att} = second_open(<<"s2d_a">>, <<"pw1">>, <<"pw1">>, script([pw_ok(), mock(), pw_ok()]), frozen()),
        ?assertMatch({ok, _Sock, 7, 9, _Params, _Mat}, R),
        ?assertEqual(2, Att)
    end}.

%% b:2 回続けて偽の交わしで断られたら客に核の 28P01。繋ぎ直しは 1 回だけ(核への試みは 2)。3 回目からは通す見せかけ
s2d_b_returns_the_second_28p01_and_retries_only_once_test_() ->
    {timeout, 60, fun() ->
        {R, Att} = second_open(<<"s2d_b">>, <<"pw1">>, <<"pw1">>,
                               script([pw_ok(), mock(), mock(), pw_ok()]), frozen()),
        ?assertMatch({error, {pg, #{$C := <<"28P01">>, $M := ?CORE_28P01}}}, R),
        ?assertEqual(2, Att)
    end}.

%% c:前に通っていない (db, role) の 28P01 は繋ぎ直さない(核への試みは 1)。2 回目からは通す見せかけ
s2d_c_does_not_retry_a_key_that_never_passed_test_() ->
    {timeout, 60, fun() ->
        registry(),
        with_core(script([mock(), pw_ok()]), fun(Core) ->
            R = open_as(<<"s2d_c">>, <<"pw1">>, frozen()),
            ?assertMatch({error, {pg, #{$C := <<"28P01">>}}}, R),
            ?assertEqual(1, attempts(Core))
        end)
    end}.

%% c2:password の誤りは、同じ (db, role) で別の password が前に通っていても、偽の交わしの断り(核は proof を照らさない)で
%% 繋ぎ直さない。客の鍵が前に通った物でないので総当たりの手助けにならない(核への試みは 1)
s2d_c2_does_not_retry_a_wrong_password_test_() ->
    {timeout, 60, fun() ->
        {R, Att} = second_open(<<"s2d_c2">>, <<"pw1">>, <<"wrong">>, script([pw_ok(), mock(), pw_ok()]), frozen()),
        ?assertMatch({error, {pg, #{$C := <<"28P01">>}}}, R),
        ?assertEqual(1, Att)
    end}.

%% c3:password の誤りを核が proof で照らした 28P01(verifier の塩の交わし)も繋ぎ直さない
s2d_c3_does_not_retry_a_wrong_password_on_the_real_salt_test_() ->
    {timeout, 60, fun() ->
        {R, Att} = second_open(<<"s2d_c3">>, <<"pw1">>, <<"wrong">>, script([pw_ok(), pw_ok()]), frozen()),
        ?assertMatch({error, {pg, #{$C := <<"28P01">>}}}, R),
        ?assertEqual(1, Att)
    end}.

%% d1:password を替えた客(新しい password は前に通っていない)の偽の交わしの断りは、古い password の記録があっても繋ぎ直さない
%% (核への試みは 1)。2 回目からは新しい password で通す見せかけ
s2d_d1_does_not_retry_after_the_password_changed_test_() ->
    {timeout, 60, fun() ->
        {R, Att} = second_open(<<"s2d_d1">>, <<"pw1">>, <<"pw2">>, script([pw_ok(), mock(), {scram, <<"pw2">>}]), frozen()),
        ?assertMatch({error, {pg, #{$C := <<"28P01">>}}}, R),
        ?assertEqual(1, Att)
    end}.

%% d2:password を回した知らせ(forget_role)の後は、古い password の偽の交わしの断りを繋ぎ直さない(記録を捨てる)
s2d_d2_forget_role_drops_the_record_test_() ->
    {timeout, 60, fun() ->
        registry(),
        with_core(script([pw_ok(), mock(), pw_ok()]), fun(Core) ->
            _ = pass_once(<<"s2d_d2">>, <<"pw1">>),
            ok = dleam_pool:forget_role(<<"s2d_d2">>, ?ROLE),
            R = open_as(<<"s2d_d2">>, <<"pw1">>, frozen()),
            ?assertMatch({error, {pg, #{$C := <<"28P01">>}}}, R),
            ?assertEqual(2, attempts(Core))
        end)
    end}.

%% g:R10 の前(startup の直後)の 28P01 は鍵を使っていないので繋ぎ直さない
s2d_g_does_not_retry_a_28p01_before_scram_test_() ->
    {timeout, 60, fun() ->
        {R, Att} = second_open(<<"s2d_g">>, <<"pw1">>, <<"pw1">>, script([pw_ok(), {fatal, <<"28P01">>}, pw_ok()]), frozen()),
        ?assertMatch({error, {pg, #{$C := <<"28P01">>}}}, R),
        ?assertEqual(1, Att)
    end}.

%% e:K2b の 53300・57P03 の待ちと 1 つの窓・1 つの道で数える。偽の交わしの断りの繋ぎ直し(1 回)→ 57P03 の待ち(開け直す)→
%% 偽の交わしの断りは、28P01 の繋ぎ直しを使い終えているので返す(核への試みは 3)。別々に回って繋ぎ直しが 2 回起きる build は 4 回目で通る
s2d_e_shares_one_loop_with_the_busy_retry_test_() ->
    {timeout, 60, fun() ->
        {R, Att} = second_open(<<"s2d_e">>, <<"pw1">>, <<"pw1">>,
                               script([pw_ok(), mock(), {fatal, <<"57P03">>}, mock(), pw_ok()]), frozen()),
        ?assertMatch({error, {pg, #{$C := <<"28P01">>, $M := ?CORE_28P01}}}, R),
        ?assertEqual(3, Att)
    end}.

%% e2:逆の順(57P03 の待ちの後の偽の交わしの断り)も 1 回繋ぎ直して通る(核への試みは 3:57P03・偽の交わし・通し)
s2d_e2_retries_28p01_after_a_busy_retry_test_() ->
    {timeout, 60, fun() ->
        {R, Att} = second_open(<<"s2d_e2">>, <<"pw1">>, <<"pw1">>,
                               script([pw_ok(), {fatal, <<"57P03">>}, mock(), pw_ok()]), frozen()),
        ?assertMatch({ok, _Sock, 7, 9, _Params, _Mat}, R),
        ?assertEqual(3, Att)
    end}.

%% f:窓(open_retry_ms)は 28P01 の繋ぎ直しも縛る(待ちの上限が 2 つに分かれない)。断りを受けた時に窓が終わっていれば繋ぎ直さない
%% (核は偽の交わしを始める時に試しの時計を窓の外へ進める。核への試みは 1。窓を見ない build は 2 回目で通る)
s2d_f_the_window_also_bounds_the_28p01_retry_test_() ->
    {timeout, 60, fun() ->
        Tab = clock_new(),
        registry(),
        Script = fun(1) -> pw_ok();
                    (2) -> clock_past_window(Tab), mock();
                    (_) -> pw_ok() end,
        with_core(Script, fun(Core) ->
            _ = pass_once(<<"s2d_f">>, <<"pw1">>),
            R = open_as(<<"s2d_f">>, <<"pw1">>, clock_fun(Tab)),
            ?assertMatch({error, {pg, #{$C := <<"28P01">>}}}, R),
            ?assertEqual(1, attempts(Core) - 1)
        end)
    end}.

%% k1:覚えた鍵の道(取引の間だけ借りる新しい接続)。偽の交わしの R11 は塩が鍵と違うが、前に通った鍵なので「password が回された」と
%% 言わず 1 回繋ぎ直して通る(核への試みは 2)
s2d_k1_a_lent_connection_retries_a_mock_refusal_test_() ->
    {timeout, 60, fun() ->
        {R, Att} = key_open(<<"s2d_k1">>, false, script([pw_ok(), mock(), pw_ok()]), fun() -> ok end),
        ?assertMatch({ok, _Sock, 7, 9, _Params, _Mat}, R),
        ?assertEqual(2, Att)
    end}.

%% k2:覚えた鍵の道(聞き役の開き、dleam_listen:open/1 と同じ呼び方)も同じ
s2d_k2_a_listener_retries_a_mock_refusal_test_() ->
    {timeout, 60, fun() ->
        {R, Att} = key_open(<<"s2d_k2">>, listen, script([pw_ok(), mock(), pw_ok()]), fun() -> ok end),
        ?assertMatch({ok, _Sock, 7, 9, _Params, _Mat}, R),
        ?assertEqual(2, Att)
    end}.

%% k3:覚えた鍵の道で 2 回続けて偽の交わしなら、繋ぎ直しは 1 回(核への試みは 2)で、返すのは核の 28P01 の言い方
%% (「password が回された」と言わない)
s2d_k3_a_lent_connection_does_not_say_the_password_changed_test_() ->
    {timeout, 60, fun() ->
        {R, Att} = key_open(<<"s2d_k3">>, false, script([pw_ok(), mock(), mock(), pw_ok()]), fun() -> ok end),
        ?assertMatch({error, {pg, #{$C := <<"28P01">>, $M := ?CORE_28P01}}}, R),
        ?assertEqual(2, Att)
    end}.

%% k4:password を回した知らせ(forget_role)の後の覚えた鍵は、塩が合わなければ今どおり「password が回された」を返し、繋ぎ直さない
%% (核への試みは 1)
s2d_k4_a_forgotten_key_says_the_password_changed_test_() ->
    {timeout, 60, fun() ->
        {R, Att} = key_open(<<"s2d_k4">>, false, script([pw_ok(), mock(), pw_ok()]),
                            fun() -> ok = dleam_pool:forget_role(<<"s2d_k4">>, ?ROLE) end),
        ?assertMatch({error, {pg, #{$C := <<"28P01">>, $M := ?CHANGED}}}, R),
        ?assertEqual(1, Att)
    end}.

%% ---------------------------------------------------------------- 便 P2:取引の前の池の接続の開けが closed で落ちたら 1 度だけ開け直す
%%
%% 12-10 06:00Z、予算 161 の内 150 本の pgbench の 16 本が `FATAL 57P03 could not connect to the database` で落ちた(前段の journal は
%% `ws pooled backend open failed: closed`)。核が受けきれず、startup の後に答えずに閉じた開けを、前段は即 57P03 にしていた。
%% 開けは client の取引の前なので 1 度だけ(開け直しの窓の内で)開け直し、2 度目の closed は今どおり返す。
%% 池の接続の開け(lease_conn_lane)だけが Reopen = true を渡す。時計は止めたまま(窓は終わらない)で、数えるのは核に来た回数だけ

closed_first(N) -> fun(No) when No =< N -> close; (_) -> ok end.

reopen_pw(Clock) ->
    dleam_ws:open_backend_keep(<<"db">>, <<"role">>, <<"pw">>, conf(Clock), false, true).

%% p2a:1 度目が closed、2 度目が通る → 客は落ちない(核に来たのは 2)
p2_a_a_closed_open_is_retried_once_test_() ->
    {timeout, 60, fun() -> with_core(closed_first(1), fun(Core) ->
        ?assertMatch({ok, _Sock, 7, 9, _Params, _Mat}, reopen_pw(frozen())),
        ?assertEqual(2, attempts(Core))
    end) end}.

%% p2b:2 度とも closed → 開け直しは 1 度で、2 度目の closed をそのまま返す(呼び手が 57P03 にする)。核に来たのは 2(3 度目は無い)
p2_b_two_closed_opens_are_returned_test_() ->
    {timeout, 60, fun() -> with_core(closed_first(99), fun(Core) ->
        ?assertMatch({error, closed, _Sock}, reopen_pw(frozen())),
        ?assertEqual(2, attempts(Core))
    end) end}.

%% p2c1:開け直しの窓の外なら、1 度目の closed をそのまま返す(窓の外へは出ない)。窓の終わりは試しが知らせる(核の見せかけが 1 度目の
%% closed を返す時に時計を窓の外へ進める)
p2_c_no_retry_outside_the_window_test_() ->
    {timeout, 60, fun() ->
        Clock = clock_new(),
        Script = fun(1) -> clock_past_window(Clock), close; (_) -> ok end,
        with_core(Script, fun(Core) ->
            ?assertMatch({error, closed, _Sock}, reopen_pw(clock_fun(Clock))),
            ?assertEqual(1, attempts(Core))
        end)
    end}.

%% p2c2:池の接続の開けでない道(認証の開き・聞き役の開き。Reopen = false)は closed を開け直さない(今までの形)
p2_c_other_open_paths_do_not_retry_closed_test_() ->
    {timeout, 60, fun() -> with_core(closed_first(1), fun(Core) ->
        ?assertMatch({error, closed}, open(frozen())),
        ?assertEqual(1, attempts(Core))
    end) end}.

%% p2c3:開けた後(取引の途中)に核が閉じても、開けは繰り返さない。開けは済んで返り、その後の closed は client の socket の読みに出る
%% (呼び手の取引の失敗で、開け直しの道は通らない)。核に来たのは 1 のまま
p2_c_a_close_after_the_open_is_not_reopened_test_() ->
    {timeout, 60, fun() -> with_core(fun(_) -> ok_then_close end, fun(Core) ->
        {ok, Sock, 7, 9, _Params, _Mat} = reopen_pw(frozen()),
        ?assertEqual({error, closed}, gen_tcp:recv(Sock, 0, ?NO_LINE_MS)),
        ?assertEqual(1, attempts(Core))
    end) end}.
