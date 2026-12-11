#!/usr/bin/env escript
%% 段 tcp の keepalive(便 dleam-x1c-front-exit r2 P1-2):前段の TCP の口の socket の項目(dleam_pgwire:keepalive_opts/1)で
%% 開いた口に繋ぎ、client の側が黙って消えた形(FIN も RST も来ない)で、前段の側の socket が etimedout で閉じることを見る。
%% 同じ台の client を SIGSTOP しても kernel が probe に返事をするので、黙って消える形は unprivileged の network
%% namespace(unshare -Urn)の中で lo を落として作る(iptables を使わない)。tcp.sh が呼ぶ:
%%
%%   unshare -Urn sh -c 'ip link set lo up && escript keepalive_netns.escript <ebin>'
%%
%% user namespace を作れない台(tcp.sh が unshare -Urn true で見る)では netns の外で `escript keepalive_netns.escript <ebin> defaults`
%% として、既定の値が socket に付く項だけを流す(lo を落とす項は流さない)。
%%
%% 出力は 1 行 1 確かめ(`ok   …` / `FAIL …`)
main([Ebin, "defaults"]) ->
    true = code:add_patha(Ebin),
    defaults(),
    halt(0);
main([Ebin]) ->
    true = code:add_patha(Ebin),
    defaults(),
    %% 短い値(1・1・2)で、lo を落とした後(client の台が消えた形)に前段の側が etimedout で閉じる
    {_L, A, _C} = pair(dleam_pgwire:keepalive_opts(#{<<"keepalive_idle_s">> => 1, <<"keepalive_interval_s">> => 1,
                                                     <<"keepalive_count">> => 2})),
    [] = os:cmd("ip link set lo down"),
    T0 = erlang:monotonic_time(millisecond),
    R = gen_tcp:recv(A, 0, 20000),
    Took = erlang:monotonic_time(millisecond) - T0,
    report(R =:= {error, etimedout} andalso Took < 6000,
           "client が黙って消えた socket は keepalive で etimedout(idle 1 秒 + 1 秒 × 2 回)", {R, Took}),
    halt(0).

%% 既定の値(60・10・6)が accept した socket に付く
defaults() ->
    {L0, A0, _} = pair(dleam_pgwire:keepalive_opts(#{})),
    Got = [inet:getopts(A0, [keepalive]) | [inet:getopts(A0, [{raw, 6, N, 4}]) || N <- [4, 5, 6]]],
    Want = [{ok, [{keepalive, true}]} | [{ok, [{raw, 6, N, <<V:32/native>>}]} || {N, V} <- [{4, 60}, {5, 10}, {6, 6}]]],
    report(Got =:= Want, "keepalive の既定(idle 60 秒・間 10 秒・6 回)が accept した socket に付く", Got),
    gen_tcp:close(A0), gen_tcp:close(L0).

pair(Opts) ->
    {ok, L} = gen_tcp:listen(0, [binary, {active, false}, {ip, {127, 0, 0, 1}}, {reuseaddr, true} | Opts]),
    {ok, P} = inet:port(L),
    {ok, C} = gen_tcp:connect({127, 0, 0, 1}, P, [binary, {active, false}]),
    {ok, A} = gen_tcp:accept(L, 5000),
    {L, A, C}.

report(true, Name, _) -> io:format("ok   ~ts~n", [Name]);
report(false, Name, Detail) -> io:format("FAIL ~ts (~0p)~n", [Name, Detail]).
