%% 便 x-relay:/v2・TCP の口の session のクラスタの間の継ぎ(dleam_route の mTLS の口の 1 行目の印)の単体試験。
%% 本物の 2 クラスタ(c1・c2)で /v2 と TCP を流す確かめは CI の段 route(test/compat/route.mjs の x-relay)。
%% 壊した build で落ちることは test/ci/xrelay-mutants.sh。
-module(dleam_xrelay_test).
-include_lib("eunit/include/eunit.hrl").
-export([log/2]).

%% logger の handler(listener の試し):dleam route の warning を試しのプロセスへ
log(#{msg := Msg}, #{config := #{to := To}}) ->
    Text = case Msg of
               {string, S} -> unicode:characters_to_binary(S);
               {report, R} -> iolist_to_binary(io_lib:format("~p", [R]));
               {F, A} -> iolist_to_binary(io_lib:format(F, A))
           end,
    To ! {logged, Text}.

refused() ->
    receive {logged, T} ->
            case re:run(T, <<"routed session from .* refused: (.*)">>, [{capture, all_but_first, binary}, unicode]) of
                {match, [Why]} -> Why;
                nomatch -> refused()
            end
    after 3000 -> none
    end.

-define(ID, <<"0123456789abcdef0123456789abcdef">>).

setup(Over) ->
    dleam_route:setup_tables(),
    persistent_term:put(dleam_route_on, true),
    persistent_term:put(dleam_route_conf,
                        maps:merge(#{cluster => <<"c2">>, clusters => #{}, id_domain => <<"dleam.io">>,
                                     retry_after_s => 30, stale_retry_after_s => 5, ping_ms => 30000, poll_ms => 60000,
                                     tls => []}, Over)),
    ets:delete(dleam_route_tab, '$tls').

%% ---------------------------------------------------------------- 1 行目の形

parse_test() ->
    ?assertEqual({ok, #{id => ?ID, from => <<"c1">>, version => 42, iface => ws, host => <<>>}},
                 dleam_route:parse_session_line(<<"DLEAM-XR1 ", ?ID/binary, " c1 42 ws">>)),
    ?assertEqual({ok, #{id => ?ID, from => <<"c1">>, version => 0, iface => tcp, host => <<"abc.dleam.io">>}},
                 dleam_route:parse_session_line(<<"DLEAM-XR1 ", ?ID/binary, " c1 0 pg abc.dleam.io">>)).

%% 印の版が違う(この前段の知らない形)・形の崩れた行は断る
refuse_test() ->
    Bad = [<<"DLEAM-XR2 ", ?ID/binary, " c1 42 ws">>,
           <<"DLEAM-XR0 ", ?ID/binary, " c1 42 ws">>,
           <<"DLEAM-WS1 ", ?ID/binary, " c1">>,
           <<"DLEAM-XR1 short c1 42 ws">>,
           <<"DLEAM-XR1 ", ?ID/binary, " c1 -1 ws">>,
           <<"DLEAM-XR1 ", ?ID/binary, " c1 x ws">>,
           <<"DLEAM-XR1 ", ?ID/binary, " c1 42 http">>,
           <<"DLEAM-XR1 ", ?ID/binary, " c1 42">>,
           <<"DLEAM-XR1 ", ?ID/binary, " c1 42 ws h extra">>,
           <<"DLEAM-XR1 ", ?ID/binary, "  42 ws">>,
           <<"DLEAM-XR1 ", ?ID/binary, " ", (binary:copy(<<"c">>, 65))/binary, " 42 ws">>],
    [?assertMatch({error, _}, dleam_route:parse_session_line(L)) || L <- Bad],
    {error, Why} = dleam_route:parse_session_line(<<"DLEAM-XR2 ", ?ID/binary, " c1 42 ws">>),
    ?assertMatch({match, _}, re:run(Why, <<"unknown session mark DLEAM-XR2">>)).

%% 回す側の 1 行目は受ける側が読める形(自分のクラスタの名と写しの版を載せる)
line_round_trip_test() ->
    setup(#{cluster => <<"c1">>}),
    L1 = dleam_route:session_line(?ID, 7, ws, <<>>),
    ?assertEqual(<<"DLEAM-XR1 ", ?ID/binary, " c1 7 ws\n">>, L1),
    ?assertEqual({ok, #{id => ?ID, from => <<"c1">>, version => 7, iface => ws, host => <<>>}},
                 dleam_route:parse_session_line(binary:part(L1, 0, byte_size(L1) - 1))),
    L2 = dleam_route:session_line(?ID, 9, tcp, <<"abc.dleam.io">>),
    ?assertEqual({ok, #{id => ?ID, from => <<"c1">>, version => 9, iface => tcp, host => <<"abc.dleam.io">>}},
                 dleam_route:parse_session_line(binary:part(L2, 0, byte_size(L2) - 1))).

%% ---------------------------------------------------------------- 最初の byte で HTTP と分ける

recv_of(Chunks) ->
    Ref = make_ref(),
    put(Ref, Chunks),
    fun(_Timeout) ->
            case get(Ref) of
                [C | Rest] -> put(Ref, Rest), {ok, C};
                [] -> {error, closed}
            end
    end.

first_bytes_test() ->
    Line = <<"DLEAM-XR1 ", ?ID/binary, " c1 3 ws">>,
    %% 印の行(割れて届いても)と、その後ろの byte
    ?assertEqual({session, Line, <<"startup">>}, dleam_route:first_bytes(recv_of([<<Line/binary, "\nstartup">>]))),
    ?assertEqual({session, Line, <<>>}, dleam_route:first_bytes(recv_of([<<"DL">>, <<"EAM-XR1 ", ?ID/binary>>, <<" c1 3 ws\n">>]))),
    %% HTTP の要求はそのまま(DELETE は D で印と始まりを分け合う)
    ?assertEqual({http, <<"POST /sql HTTP/1.1\r\n">>}, dleam_route:first_bytes(recv_of([<<"POST /sql HTTP/1.1\r\n">>]))),
    ?assertEqual({http, <<"DELETE / HTTP/1.1\r\n">>}, dleam_route:first_bytes(recv_of([<<"D">>, <<"ELETE / HTTP/1.1\r\n">>]))),
    %% 印の無い Postgres の startup は HTTP の側へ(session は起きない)
    Startup = <<0, 0, 0, 8, 0, 3, 0, 0>>,
    ?assertEqual({http, Startup}, dleam_route:first_bytes(recv_of([Startup]))),
    %% 長すぎる 1 行目・1 行目の前に閉じた接続は断る
    ?assertMatch({error, _}, dleam_route:first_bytes(recv_of([<<"DLEAM-", (binary:copy(<<"x">>, 500))/binary>>]))),
    ?assertMatch({error, _}, dleam_route:first_bytes(recv_of([<<"DLEAM-XR1 ", (binary:copy(<<"x">>, 500))/binary, "\n">>]))),
    ?assertMatch({error, _}, dleam_route:first_bytes(recv_of([<<"DLEAM-XR1 abc">>]))),
    ?assertMatch({error, _}, dleam_route:first_bytes(recv_of([]))).

%% ---------------------------------------------------------------- mTLS の口(本物の listener)

certs() ->
    Dir = string:trim(os:cmd("mktemp -d")),
    Sh = fun(C) -> os:cmd("cd " ++ Dir ++ " && " ++ C ++ " 2>/dev/null") end,
    Sh("openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -days 1 -subj /CN=ca -keyout ca.key -out ca.pem"),
    [Sh("openssl req -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -subj /CN=" ++ Cn ++
        " -keyout " ++ Cn ++ ".key -out " ++ Cn ++ ".csr && printf 'subjectAltName=IP:127.0.0.1\n"
        "extendedKeyUsage=serverAuth,clientAuth\n' > x.ext && openssl x509 -req -in " ++ Cn ++
        ".csr -CA ca.pem -CAkey ca.key -CAcreateserial -days 1 -extfile x.ext -out " ++ Cn ++ ".pem") || Cn <- ["c1", "c2"]],
    Sh("openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -days 1 -subj /CN=stranger "
       "-addext subjectAltName=IP:127.0.0.1 -keyout stranger.key -out stranger.pem"),
    Dir.

files(Dir, Cn) ->
    [{certfile, Dir ++ "/" ++ Cn ++ ".pem"}, {keyfile, Dir ++ "/" ++ Cn ++ ".key"}, {cacertfile, Dir ++ "/ca.pem"}].

free_port() ->
    {ok, S} = gen_tcp:listen(0, [{ip, {127, 0, 0, 1}}]),
    {ok, P} = inet:port(S),
    gen_tcp:close(S),
    P.

%% 偽の前段の HTTP の口:受けた byte を試しのプロセスへ
fake_front(Test) ->
    {ok, L} = gen_tcp:listen(0, [binary, {ip, {127, 0, 0, 1}}, {active, false}, {reuseaddr, true}]),
    {ok, Port} = inet:port(L),
    Pid = spawn(fun Loop() ->
                        case gen_tcp:accept(L) of
                            {ok, C} ->
                                spawn(fun() -> fwd(Test, C) end) ! go,
                                Loop();
                            _ -> ok
                        end
                end),
    ok = gen_tcp:controlling_process(L, Pid),
    {L, Port}.

fwd(Test, C) ->
    receive go -> ok end,
    case gen_tcp:recv(C, 0, 5000) of
        {ok, B} -> Test ! {front_got, B}, fwd2(Test, C);
        _ -> ok
    end.
fwd2(Test, C) ->
    case gen_tcp:recv(C, 0, 5000) of
        {ok, B} -> Test ! {front_got, B}, fwd2(Test, C);
        _ -> ok
    end.

%% 送って、相手が閉じるまで(または何か返るまで)受ける
send_recv(Sock, Bin) ->
    ok = ssl:send(Sock, Bin),
    R = ssl:recv(Sock, 0, 5000),
    ssl:close(Sock),
    R.

front_got() ->
    receive {front_got, B} -> B after 3000 -> nothing end.

listener_test_() ->
    {timeout, 60, fun listener/0}.

listener() ->
    {ok, _} = application:ensure_all_started(ssl),
    Dir = certs(),
    {FL, FPort} = fake_front(self()),
    Port = free_port(),
    setup(#{tls => files(Dir, "c2"), inbound => #{<<"port">> => Port, <<"host">> => <<"127.0.0.1">>},
            relay_to => {"127.0.0.1", FPort}, relay_ip => {127, 0, 0, 1}}),
    Conf = persistent_term:get(dleam_route_conf),
    ok = dleam_route:start_listener(Conf),
    ok = logger:add_handler(xrelay_test, ?MODULE, #{level => warning, config => #{to => self()}}),
    Url = iolist_to_binary(["https://127.0.0.1:", integer_to_list(Port), "/sql"]),
    %% c1 の証明書で繋ぐ(connect_cluster は自分の route.tls を出す)
    Client = fun(Cn) -> persistent_term:put(dleam_route_conf, Conf#{tls => files(Dir, Cn)}),
                        ets:delete(dleam_route_tab, '$tls'),
                        R = dleam_route:connect_cluster(Url),
                        persistent_term:put(dleam_route_conf, Conf),
                        ets:delete(dleam_route_tab, '$tls'),
                        R
             end,
    %% 1. HTTP の要求(印の無い接続)は前段の口へ byte のまま継ぐ
    {ok, H} = Client("c1"),
    ok = ssl:send(H, <<"POST /sql HTTP/1.1\r\nhost: x\r\n\r\n">>),
    ?assertEqual(<<"POST /sql HTTP/1.1\r\nhost: x\r\n\r\n">>, front_got()),
    ssl:close(H),
    %% 2. 印の無い Postgres の startup も HTTP の側へ行く(session として受けない)
    {ok, P} = Client("c1"),
    Startup = <<0, 0, 0, 8, 0, 3, 0, 0>>,
    ok = ssl:send(P, Startup),
    ?assertEqual(Startup, front_got()),
    ssl:close(P),
    %% 3. 印の版が違う・自分のクラスタから来た・形の崩れた 1 行目は、何も返さずに閉じ、前段の口へも継がない
    %%    (断った理由は log に残る)
    [begin
         {ok, S} = Client("c1"),
         ?assertEqual({error, closed}, send_recv(S, <<L/binary, "\n", Startup/binary>>)),
         ?assertMatch({match, _}, re:run(refused(), Why)),
         ?assertEqual(nothing, front_got())
     end || {L, Why} <- [{<<"DLEAM-XR2 ", ?ID/binary, " c1 1 ws">>, <<"unknown session mark DLEAM-XR2">>},
                         {<<"DLEAM-XR1 ", ?ID/binary, " c2 1 ws">>, <<"from this cluster itself">>},
                         {<<"DLEAM-XR1 ", ?ID/binary, " c1 one ws">>, <<"malformed route version">>}]],
    %% 4. CA の外の証明書は TLS で断る(受ける側)。回す側も CA の外の相手には繋がない
    ?assertMatch({error, _}, case Client("stranger") of
                                 {ok, S4} -> send_recv(S4, <<"POST /sql HTTP/1.1\r\n\r\n">>);
                                 E -> E
                             end),
    ?assertEqual(nothing, front_got()),
    Port2 = free_port(),
    {ok, SL} = ssl:listen(Port2, [binary, {ip, {127, 0, 0, 1}}, {active, false}, {reuseaddr, true},
                                  {certfile, Dir ++ "/stranger.pem"}, {keyfile, Dir ++ "/stranger.key"}]),
    spawn(fun() -> case ssl:transport_accept(SL) of {ok, T} -> ssl:handshake(T, 5000); _ -> ok end end),
    ?assertMatch({error, _}, dleam_route:connect_cluster(iolist_to_binary(["https://127.0.0.1:", integer_to_list(Port2), "/sql"]))),
    ssl:close(SL),
    %% 5. 名(IP の SAN)の違う相手には繋がない(CA の内の証明書でも)
    ?assertMatch({error, _}, dleam_route:connect_cluster(iolist_to_binary(["https://localhost:", integer_to_list(Port), "/sql"]))),
    logger:remove_handler(xrelay_test),
    gen_tcp:close(FL),
    os:cmd("rm -rf " ++ Dir),
    ets:delete(dleam_route_tab, '$tls').
