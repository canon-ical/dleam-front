%% 前段が置く側の Worker を叩く要求(便 Tgt)。Accept を明示して送る(httpc は既定で Accept を送らず、Cloudflare の Web Analytics が
%% text/html の応答へ script を差し込む元になった)。
%% 手元の偽の HTTP(127.0.0.1 の port)に繋ぐ。偽の Worker は Cloudflare を真似る:Accept の無い要求には、中身の </body> の前へ script を差し込んで返す。
%% 前段の sha256 の照らしは緩めていない(差し込まれた中身は sha256 が合わず {error, unavailable})。cwd は front/(gleam test と同じ)。
%% 壊した build(Accept を外す)で落ちることは test/ci/screen-deploy-mutants.sh。
-module(dleam_screen_deploy_test).
-include_lib("eunit/include/eunit.hrl").

-define(HTML, <<"<!doctype html><title>x</title><p>one</p></body></html>">>).
-define(BEACON, <<"<script defer src=\"https://static.cloudflareinsights.com/beacon.min.js\"></script>">>).

%% 偽の Worker:1 要求を受け、受けた header を Parent へ送って返す。Accept の無い要求の応答には beacon を差し込む
serve(Parent) ->
    {ok, L} = gen_tcp:listen(0, [binary, {ip, {127, 0, 0, 1}}, {active, false}, {reuseaddr, true}]),
    {ok, Port} = inet:port(L),
    Pid = spawn_link(fun() -> accept_loop(L, Parent) end),
    ok = gen_tcp:controlling_process(L, Pid),
    {Port, Pid}.

accept_loop(L, Parent) ->
    case gen_tcp:accept(L, 5000) of
        {ok, S} ->
            Req = recv_request(S, <<>>),
            Headers = [string:lowercase(N) || <<N/binary>> <- header_names(Req)],
            Parent ! {headers, Headers, Req},
            Body = case lists:member(<<"accept">>, Headers) of
                       true -> ?HTML;
                       false -> binary:replace(?HTML, <<"</body>">>, <<(?BEACON)/binary, "</body>">>)
                   end,
            gen_tcp:send(S, [<<"HTTP/1.1 200 OK\r\ncontent-type: application/octet-stream\r\ncontent-length: ">>,
                             integer_to_binary(byte_size(Body)), <<"\r\nconnection: close\r\n\r\n">>, Body]),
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
        {Pos, _} ->
            %% 本文(Content-Length 分)も読み切ってから返す
            Head = binary:part(Acc, 0, Pos),
            Len = case re:run(Head, <<"(?i)content-length:\\s*(\\d+)">>, [{capture, [1], binary}]) of
                      {match, [N]} -> binary_to_integer(N);
                      nomatch -> 0
                  end,
            Have = byte_size(Acc) - Pos - 4,
            case Have >= Len of
                true -> Acc;
                false ->
                    case gen_tcp:recv(S, 0, 2000) of
                        {ok, D} -> recv_request(S, <<Acc/binary, D/binary>>);
                        {error, _} -> Acc
                    end
            end
    end.

header_names(Req) ->
    [Line | Rest] = binary:split(Req, <<"\r\n">>, [global]),
    _ = Line,
    [N || H <- Rest, [N, _] <- [binary:split(H, <<":">>)]].

sha(Bin) -> iolist_to_binary([io_lib:format("~2.16.0b", [B]) || <<B>> <= crypto:hash(sha256, Bin)]).

with_worker(Fun) ->
    {ok, _} = application:ensure_all_started(inets),
    {Port, Pid} = serve(self()),
    ok = dleam_screen_deploy:configure(#{url => list_to_binary("http://127.0.0.1:" ++ integer_to_list(Port) ++ "/"),
                                         token => <<"tok">>}),
    try Fun()
    after
        dleam_screen_deploy:configure(undefined),
        unlink(Pid), exit(Pid, kill)
    end.

received() -> receive {headers, H, Req} -> {H, Req} after 3000 -> timeout end.

%% 前段は Accept を付けて送る(置く側が byte を返す口 /get も、JSON の口も)
get_sends_accept_test() ->
    with_worker(fun() ->
        ?assertEqual({ok, ?HTML}, dleam_screen_deploy:get(<<"order_acme">>, <<"a">>, sha(?HTML))),
        {Headers, Req} = received(),
        ?assert(lists:member(<<"accept">>, Headers)),
        ?assertMatch({match, _}, re:run(Req, <<"(?i)\r\naccept:[ \\t]*[^ \\t\r\n]">>)),
        ?assert(lists:member(<<"authorization">>, Headers))
    end).

put_sends_accept_test() ->
    with_worker(fun() ->
        _ = dleam_screen_deploy:put(<<"order_acme">>, <<"a">>, sha(?HTML), ?HTML),
        {Headers, _} = received(),
        ?assert(lists:member(<<"accept">>, Headers))
    end).

%% sha256 の照らしは残る:偽の Worker が名と違う中身を返せば(Accept を付けても)通さない
mismatch_still_refused_test() ->
    with_worker(fun() ->
        ?assertEqual({error, unavailable}, dleam_screen_deploy:get(<<"order_acme">>, <<"a">>, sha(<<"other">>))),
        _ = received()
    end).
