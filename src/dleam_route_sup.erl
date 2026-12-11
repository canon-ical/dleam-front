%% 経路表の写しの gen_server(dleam_route)の supervisor(便 dleam-r1b、柏木 P1-7)。落ちたら起こし直す。
%% 起き直した gen_server が `dleam notify:` を出し、写しを引き直し、柵の drainer を起こし直す(返事は DO が重ねて受ける)
-module(dleam_route_sup).
-behaviour(supervisor).
-export([init/1]).

init(Conf) ->
    {ok, {#{strategy => one_for_one, intensity => 5, period => 10},
          [#{id => dleam_route, start => {dleam_route, start_link, [Conf]}, restart => permanent,
             shutdown => 2000, type => worker, modules => [dleam_route]}]}}.
