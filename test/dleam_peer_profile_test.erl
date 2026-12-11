%% 台どうしの回しの source の番地(便 Tcj)。peer の番地を 127.0.0.2 にした時:
%%   - 回し(dleam_ffi:forward)の接続の source はその番地(相手の台が dleam_peer_ips で見分ける)
%%   - 既定の httpc の profile で外へ出る接続(置く側の Worker・IdP の JWKS)には source が掛かっていない(127.0.0.1 のまま)
%% 手元の偽の HTTP(127.0.0.1 の port)に繋ぎ、受けた側の peername で見る。cwd は front/(gleam test と同じ)。
%% 壊した build(既定の profile に掛け戻す)で落ちることは test/ci/peer-profile-mutants.sh。
-module(dleam_peer_profile_test).
-include_lib("eunit/include/eunit.hrl").

-define(SOURCE, {127, 0, 0, 2}).

%% 偽の HTTP:1 接続を受け、相手の番地を Parent へ送り、200 を返す
serve(Parent) ->
    {ok, L} = gen_tcp:listen(0, [binary, {ip, {127, 0, 0, 1}}, {active, false}, {reuseaddr, true}]),
    {ok, Port} = inet:port(L),
    Pid = spawn_link(fun() -> accept_loop(L, Parent) end),
    ok = gen_tcp:controlling_process(L, Pid),
    {Port, Pid}.

accept_loop(L, Parent) ->
    case gen_tcp:accept(L, 5000) of
        {ok, S} ->
            {ok, {Ip, _}} = inet:peername(S),
            Parent ! {peer, Ip},
            _ = recv_request(S, <<>>),
            gen_tcp:send(S, <<"HTTP/1.1 200 OK\r\ncontent-length: 2\r\nconnection: close\r\n\r\nok">>),
            gen_tcp:close(S),
            accept_loop(L, Parent);
        {error, _} ->
            gen_tcp:close(L)
    end.

recv_request(S, Acc) ->
    case binary:match(Acc, <<"\r\n\r\n">>) of
        nomatch ->
            case gen_tcp:recv(S, 0, 2000) of
                {ok, D} -> recv_request(S, <<Acc/binary, D/binary>>);
                {error, _} -> Acc
            end;
        _ -> Acc
    end.

source_of(Fun) ->
    {Port, Pid} = serve(self()),
    Url = "http://127.0.0.1:" ++ integer_to_list(Port) ++ "/x",
    try
        {ok, {{_, 200, _}, _, _}} = Fun(Url),
        receive {peer, Ip} -> Ip after 3000 -> timeout end
    after
        unlink(Pid), exit(Pid, kill)
    end.

forward_url(Url) ->
    case dleam_ffi:forward(list_to_binary(Url), [{<<"dleam-forwarded">>, <<"1">>}], <<"{}">>, 3000) of
        {ok, {Status, H, B}} -> {ok, {{x, Status, x}, H, B}};
        Other -> Other
    end.

default_get(Url) ->
    httpc:request(get, {Url, []}, [{timeout, 3000}, {connect_timeout, 1000}], [{body_format, binary}]).

source_test_() ->
    {setup,
     fun() ->
             {ok, _} = application:ensure_all_started(inets),
             ok = dleam_ffi:start_peer_profile({some, ?SOURCE})
     end,
     fun(_) -> ok end,
     [{"回しの接続の source は peer の番地", fun() -> ?assertEqual(?SOURCE, source_of(fun forward_url/1)) end},
      %% 偽の HTTP は 1 本ごとに閉じ、port も替わるので、持続の接続の使い回しは見ていない(2 本の新しい接続を見る)
      {"回しの接続は 2 本目も同じ source", fun() ->
           ?assertEqual(?SOURCE, source_of(fun forward_url/1)),
           ?assertEqual(?SOURCE, source_of(fun forward_url/1)) end},
      {"既定の profile で外へ出る接続に source が掛かっていない", fun() ->
           ?assertEqual({127, 0, 0, 1}, source_of(fun default_get/1)) end},
      {"既定の profile の socket_opts に ip が無い", fun() ->
           {ok, Opts} = httpc:get_options([socket_opts], default),
           ?assertEqual(false, lists:keymember(ip, 1, proplists:get_value(socket_opts, Opts, []))) end}]}.

%% 自分の台に peer の番地が無い(台 1 つで front の host が名前)時も、起こしが ok で通る(source を掛けない枝)。
%% 掛かっていないことは見ていない(dleam_peer は VM に 1 つで、source_test_ が掛けた source が残りうる)
no_source_test() ->
    {ok, _} = application:ensure_all_started(inets),
    ok = dleam_ffi:start_peer_profile(none),
    ok.
