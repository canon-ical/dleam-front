%% 便 C1(契約 2026-12-09_07):客の TCP の口(dleam_pgwire)の TLS の前の同時接続の上限と listen の backlog を設定から読む。
%% 手(hand/node/core.sh front)は両方を台の核の接続の上限(WBX_MAX_CONNECTIONS、M は 648)と同じに置く ── 切り替えの後に全テナントが
%% 一度に繋ぎ直す形を口が受ける。ここでは上限を N(小さく置く。600 本の実機の確かめは K1)にした口に、TLS を張る前の接続を N 本同時に開き、
%% - 全部が TLS の前の数え(dleam_ws_reg の pretls)に入り、口に閉じられない
%% - その後に全部が SSLRequest から TLS を張れる
%% - listen の backlog が設定の値(ss の LISTEN の Send-Q)
%% を見る。待つのは「N 本の全部が数えに入るか閉じられるまで」の形だけ(時間・本数の線を置かない)。N は既定の 64 より多く、既定の backlog 128 と
%% 違う値にする:直す前の設定(pretls_connections・backlog の無い tcp の節)では N - 64 本が何も返されずに閉じられ、backlog は 128 のまま。
%% Postgres は要らない。TLS を張った後の session(dleam_ws:serve_tcp)はこの試験の外(設定を持たないので落ちる。log は口を止めるまで黙らせる)
-module(dleam_pgwire_c1_test).
-include_lib("eunit/include/eunit.hrl").

-define(N, 100).
-define(SSL_REQ, 80877103).
%% 手が書く tcp の節の 2 つの値(核の接続の上限と同じ値)
-define(LIMITS, #{<<"pretls_connections">> => ?N, <<"backlog">> => ?N}).

%% 上限を N にした口に TLS の前の接続を N 本同時に開くと、全部が数えに入って閉じられず、全部が TLS を張れる
pretls_limit_from_config_test_() ->
    {timeout, 300, fun() -> run(?LIMITS, fun pretls/2) end}.

%% listen の backlog が設定の値
backlog_from_config_test_() ->
    {timeout, 60, fun() -> run(?LIMITS, fun(Port, _) -> ?assertEqual(integer_to_list(?N), backlog(Port)) end) end}.

run(Extra, Check) ->
    {ok, _} = application:ensure_all_started(ssl),
    Dir = tmp_dir(),
    {Cert, Key} = cert(Dir),
    Port = free_port(),
    Tcp = maps:merge(#{<<"host">> => <<"127.0.0.1">>, <<"port">> => Port, <<"cert">> => Cert, <<"key">> => Key}, Extra),
    Conf = filename:join(Dir, "front.json"),
    ok = file:write_file(Conf, iolist_to_binary(json:encode(#{<<"tcp">> => Tcp}))),
    reg(),
    %% TLS を張るまでの締め切り(認証の締め切り)は試験の間に来ない値
    persistent_term:put(dleam_ws_conf, #{auth_ms => 3600000}),
    #{level := Level} = logger:get_primary_config(),
    try
        nil = dleam_pgwire:start(list_to_binary(Conf)),
        %% TLS を張った後の session(dleam_ws:serve_tcp)は試験の設定に無い項で落ちる。その log を口を止めるまで黙らせる
        logger:set_primary_config(level, none),
        Check(Port, Dir)
    after
        stop(Port),
        logger:set_primary_config(level, Level),
        os:cmd("rm -rf " ++ Dir)
    end.

pretls(Port, _Dir) ->
    Base = maps:get(pretls, dleam_ws_reg:counts(), 0),
    Socks = [connect(Port) || _ <- lists:seq(1, ?N)],
    %% N 本の全部が、口の TLS の前の数えに入るか、口に閉じられるまで待つ
    Closed = settle(Socks, Base, []),
    ?assertEqual([], Closed),
    ?assertEqual(?N, maps:get(pretls, dleam_ws_reg:counts(), 0) - Base),
    %% 全部が SSLRequest から TLS を張れる
    Tls = [tls(S) || S <- Socks],
    ?assertEqual([], [R || R <- Tls, R =/= ok]).

connect(Port) ->
    {ok, S} = gen_tcp:connect({127, 0, 0, 1}, Port, [binary, {active, once}]),
    S.

%% 閉じられた接続は {tcp_closed, S} で届く。数え(pretls)に入った本数 + 閉じられた本数 = N になるまで待つ
settle(Socks, Base, Closed) ->
    Held = maps:get(pretls, dleam_ws_reg:counts(), 0) - Base,
    case Held + length(Closed) >= length(Socks) of
        true -> Closed;
        false ->
            receive
                {tcp_closed, S} -> settle(Socks, Base, [S | Closed]);
                {tcp, S, _} -> settle(Socks, Base, [{unexpected_bytes, S} | Closed])
            after 20 -> settle(Socks, Base, Closed)
            end
    end.

tls(S) ->
    ok = inet:setopts(S, [{active, false}]),
    case gen_tcp:send(S, <<8:32, ?SSL_REQ:32>>) of
        ok ->
            case gen_tcp:recv(S, 1) of
                {ok, <<"S">>} ->
                    case ssl:connect(S, [{verify, verify_none}, {alpn_advertised_protocols, [<<"postgresql">>]}]) of
                        {ok, T} -> ssl:close(T), ok;
                        E -> {tls, E}
                    end;
                E -> {ssl_request, E}
            end;
        E -> {send, E}
    end.

%% listen の socket の backlog(ss の LISTEN の行の Send-Q)
backlog(Port) ->
    Out = os:cmd("ss -Hltn 'sport = :" ++ integer_to_list(Port) ++ "'"),
    case string:lexemes(Out, " \n") of
        ["LISTEN", _RecvQ, SendQ | _] -> SendQ;
        _ -> {ss, Out}
    end.

%% 口の見張り(dleam_pgwire:keep)を kill で止める(listen の socket が閉じた形で止めると前段ごと halt する)
stop(Port) ->
    [exit(Owner, kill) || P <- erlang:ports(), {name, "tcp_inet"} =:= erlang:port_info(P, name),
                          {ok, Port} =:= inet:port(P),
                          {connected, Owner} <- [erlang:port_info(P, connected)],
                          Owner =/= self()],
    ok.

reg() ->
    case whereis(dleam_ws_reg) of
        undefined -> {ok, _} = dleam_ws_reg:start(#{self => <<"c1">>, nodes => []}), ok;
        _ -> ok
    end.

free_port() ->
    {ok, L} = gen_tcp:listen(0, [{ip, {127, 0, 0, 1}}]),
    {ok, P} = inet:port(L),
    gen_tcp:close(L),
    P.

tmp_dir() ->
    D = string:trim(os:cmd("mktemp -d")),
    true = filelib:is_dir(D),
    D.

cert(Dir) ->
    C = filename:join(Dir, "cert.pem"), K = filename:join(Dir, "key.pem"),
    _ = os:cmd("openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -subj /CN=c1.test -days 1 -keyout "
               ++ K ++ " -out " ++ C ++ " 2>&1"),
    true = filelib:is_regular(C) andalso filelib:is_regular(K),
    {list_to_binary(C), list_to_binary(K)}.
