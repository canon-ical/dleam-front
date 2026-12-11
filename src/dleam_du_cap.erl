%% Free の 1 日の DU の上限(契約 2026-11-20_06 limits 便、keiei canon/business.md のプランの表:Free は 1 日 1 万 DU)。
%%
%% プランを前段へ届ける道は計量の DB(dleam_meter、前段が記録を書く同じ database)。働き手の台本(infra/console-lib.sh の plan_apply_db)が
%% Free の DB に meter.du_cap の行を置き、有料に上げると消す。この gen_server は `poll_ms`(既定 10 秒、env DLEAM_DU_CAP_POLL_MS)ごとに
%% view meter.du_over(UTC の今日の authed の要求の units の和が上限以上の DB。meter.daily と同じ日・同じ式)を読み、その DB の名の組を
%% persistent_term に置く(組が替わった時だけ書く)。要求の道(/sql・/idp/sql・/v2)は over/1 を見て、429 daily_unit_limit で断る。
%%
%% - 読む台は計量の書き手と同じ順(自分の台 → 他の台)。standby の dleam_meter も読める(hot standby)。どこも読めない間は前の組を保つ
%%   (読めない間に上限を外さない。新しく上限に届いた DB は読めるようになるまで通る)
%% - 遅れ:記録の flush(1 秒)+ 読みの周期(10 秒)。その間に通った要求の分だけ 1 万を超えうる(断るのは次の要求から)
%% - 断った要求は認証の前に返すので、記録は authed = false で DU に数えない。上限に届いた DB の名は、認証の無い要求にも同じ 429 で見える
%%   (DB の名と「今日の上限に届いた」ことだけ。数は返さない)
-module(dleam_du_cap).
-behaviour(gen_server).
-export([start/2, over/1, refusal/0, message/0, set/1]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2]).
%% 試しが見る(test/dleam_tx_conn_test.erl:閉じられた接続の問い直し、便 Tx)
-export([poll/1]).

-define(KEY, dleam_du_over).
-define(DEFAULT_POLL_MS, 10000).
-define(QUERY, "SELECT tenant FROM meter.du_over").

%% Pgs = 台の接続先(dleam_ffi:pg/1 の形、自分の台が先)、Conf = #{user, password, database}(計量の書き手の role)
start(Pgs, Conf) ->
    PollMs = case os:getenv("DLEAM_DU_CAP_POLL_MS") of
                 false -> ?DEFAULT_POLL_MS;
                 V -> try max(100, list_to_integer(V)) catch _:_ -> ?DEFAULT_POLL_MS end
             end,
    gen_server:start_link({local, ?MODULE}, ?MODULE, {Pgs, Conf, PollMs}, []).

%% その DB が今日の上限に届いているか(要求の道から。設定に meter の節が無い前段は常に false)
over(Db) when is_binary(Db) ->
    maps:is_key(Db, persistent_term:get(?KEY, #{}));
over(_) ->
    false.

%% 断りの符号と文(HTTP の本文・pgwire の ErrorResponse で同じ字)
refusal() -> <<"daily_unit_limit">>.

message() ->
    <<"dleam: this database has used the 10,000 DU a day of the Free plan; requests resume at 00:00 UTC, "
      "or upgrade the plan to lift the limit (daily_unit_limit)">>.

%% 試験用:組を直に置く
set(Dbs) ->
    persistent_term:put(?KEY, maps:from_keys(Dbs, true)),
    ok.

%% ---------------------------------------------------------------- gen_server

init({Pgs, Conf, PollMs}) ->
    %% epgsql の接続は呼び手に link する。計量の DB の backend が切られて接続が落ちても、この読み手(と、start_link した前段)を
    %% 道連れにしない(dleam_meter の書き手と同じ)。落ちた接続は次の周期の squery の失敗で張り直す
    process_flag(trap_exit, true),
    self() ! poll,
    {ok, #{pgs => [Pg#{name => {du_cap, I}} || {I, Pg} <- lists:enumerate(Pgs)], conf => Conf, poll_ms => PollMs,
           conn => undefined, conn_name => undefined, failing => false}}.

handle_call(_, _From, S) -> {reply, ok, S}.
handle_cast(_, S) -> {noreply, S}.

handle_info(poll, #{poll_ms := PollMs} = S0) ->
    S = poll(S0),
    erlang:send_after(PollMs, self(), poll),
    {noreply, S};
handle_info({'EXIT', C, _}, #{conn := C} = S) ->
    {noreply, S#{conn => undefined, conn_name => undefined}};
handle_info(_, S) ->
    {noreply, S}.

poll(#{pgs := Pgs} = S) ->
    poll(Pgs, S, none).

poll([], #{failing := Failing} = S, Why) ->
    %% どの台も読めない:前の組を保つ。続けて落ちる間は 1 回だけ知らせる
    Failing orelse logger:warning("dleam du_cap: could not read meter.du_over on any node (~p); keeping the last set", [Why]),
    S#{failing => true};
poll([Pg | Rest], #{conf := Conf, conn := Conn, conn_name := Name} = S, _) ->
    case dleam_meter:ensure_conn(Conn, Name, Pg, Conf) of
        {ok, C} ->
            case catch epgsql:squery(C, ?QUERY) of
                {ok, _, Rows} ->
                    New = maps:from_keys([T || {T} <- Rows, is_binary(T)], true),
                    persistent_term:get(?KEY, #{}) =:= New orelse persistent_term:put(?KEY, New),
                    S#{conn => C, conn_name => maps:get(name, Pg), failing => false};
                Other ->
                    %% 持っていた接続が相手に閉じられていた(核の session の上限、dleam_pgconn。便 Tx):同じ台へ繋ぎ直して 1 度だけ問い直す。
                    %% 閉じられていたかは接続を閉じる前に見る
                    Gone = is_pid(Conn) andalso Name =:= maps:get(name, Pg) andalso dleam_pgconn:gone(C, Other),
                    catch epgsql:close(C),
                    S1 = S#{conn => undefined, conn_name => undefined},
                    case Gone of
                        true -> poll([Pg | Rest], S1, Other);
                        false -> poll(Rest, S1, Other)
                    end
            end;
        {error, Reason} ->
            poll(Rest, S#{conn => undefined, conn_name => undefined}, Reason)
    end.
