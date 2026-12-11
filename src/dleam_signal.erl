%% SIGTERM の受け方を替える:計量の記録(dleam_meter)の溜めた分を flush してから init:stop() で止まる。
%% 既定の erl_signal_handler は SIGTERM ですぐ init:stop() を呼び、溜めた記録が数えられずに消える(柏木 ゲート 2 r1 P1-4)。
%% 止めの FATAL(便 E1):flush の前に、この台の /v2 と TCP の口の session を全部閉じる(往復中は 08007、ほかは 57P01。
%% dleam_ws_reg:stop_sessions/1)。閉じるのを待つのは全部が閉じるまでで、上限は STOP_WAIT_MS(unit の TimeoutStopSec の
%% 既定 90 秒の内に、flush の FLUSH_MS と合わせて収まる)。止めの間(stopping/0 が true)の HTTP の要求は前段の 503
%% (unavailable)で断り、/v2 の上がりは 101 で受けて session の始まりに 57P01 で閉じる(dleam/server.gleam の handler。便 E1 r2)。
%% SIGUSR1・SIGQUIT は既定と同じに扱う。
-module(dleam_signal).
-behaviour(gen_event).
-export([install/0, stopping/0]).
-export([init/1, handle_event/2, handle_call/2, handle_info/2, terminate/2]).

-define(FLUSH_MS, 4000).
-define(STOP_WAIT_MS, 30000).
-define(STOPPING, dleam_front_stopping).

%% 止めの間か(SIGTERM を受けた後)
stopping() ->
    persistent_term:get(?STOPPING, false).

install() ->
    ok = gen_event:swap_handler(erl_signal_server, {erl_signal_handler, []}, {?MODULE, []}).

init(_) ->
    {ok, #{stopping => false}}.

handle_event(sigterm, #{stopping := false} = St) ->
    spawn(fun() ->
              persistent_term:put(?STOPPING, true),
              catch dleam_ws_reg:stop_sessions(?STOP_WAIT_MS),
              catch dleam_meter:shutdown(?FLUSH_MS),
              init:stop()
          end),
    {ok, St#{stopping := true}};
handle_event(sigterm, St) ->
    {ok, St};
handle_event(sigusr1, St) ->
    erlang:halt("Received SIGUSR1"),
    {ok, St};
handle_event(sigquit, St) ->
    erlang:halt(),
    {ok, St};
handle_event(_, St) ->
    {ok, St}.

handle_call(_, St) ->
    {ok, ok, St}.

handle_info(_, St) ->
    {ok, St}.

terminate(_, _) ->
    ok.
