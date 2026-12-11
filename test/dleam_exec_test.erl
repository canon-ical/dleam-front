%% 同期の待ちが前段の締め切りを越えたとき、前段が 200 を返さないことの単体試験(Postgres は要らない。便 S1-16)。
%% 実機の 503(B と W を両方落とし、COMMIT が戻らない)は pgaf/drill-local.sh の型 both-down が、
%% HTTP の口の通しは test/compat/primary.mjs が見る。ここで縛るのは前段の 2 つの線:
%%  1. 締め切りは statement_timeout では切れない同期の待ちを外から kill し、COMMIT の段(committing)で kill したと読む
%%     (dleam/server.gleam の TimedOut(Committing) が 503 にする)
%%  2. PG が待ちを cancel されて「already committed locally」の WARNING 付きの成功で返しても、成功にしない
-module(dleam_exec_test).
-include_lib("eunit/include/eunit.hrl").
-include_lib("epgsql/include/epgsql.hrl").

%% COMMIT の返事を待っている(同期の待ち)クエリのプロセスは、statement_timeout の 3 秒を越えても返らない。
%% 前段は締め切りで kill して、段が committing だったと返す
deadline_while_waiting_for_the_standby_test() ->
    Started = erlang:monotonic_time(millisecond),
    Result = dleam_exec:spawn_limited(
               fun() ->
                       dleam_exec:set_phase(get(dleam_phase), committing),
                       %% 同期の受け手が戻らない:COMMIT の返事は来ない
                       receive never -> ok after 60000 -> ok end
               end, 300, 1000000),
    Took = erlang:monotonic_time(millisecond) - Started,
    ?assertEqual({timed_out, committing}, Result),
    ?assert(Took < 5000).

%% 文を流している間の締め切りは running(400 の線。committing と混ぜない)
deadline_while_running_is_not_committing_test() ->
    ?assertEqual({timed_out, running},
                 dleam_exec:spawn_limited(
                   fun() ->
                           dleam_exec:set_phase(get(dleam_phase), running),
                           receive never -> ok after 60000 -> ok end
                   end, 200, 1000000)).

%% 締め切りの前に返れば finished(同期の受け手が戻ったときの 200)
returns_before_the_deadline_test() ->
    ?assertEqual({finished, done},
                 dleam_exec:spawn_limited(fun() -> done end, 2000, 1000000)).

cancel_warning() ->
    #error{severity = warning, code = <<"01000">>,
           message = <<"canceling wait for synchronous replication due to user request">>,
           extra = [{detail, <<"The transaction has already committed locally, but might not have been replicated to the standby.">>}]}.

%% 待ちが cancel で解かれた(psql の WARNING)成功は、同期の受け手が名前に残っていても 503 の側(unknown)
cancelled_wait_is_not_a_success_test() ->
    Names = #{sync_names => {ok, <<"ANY 1 (pgautofailover_standby_2, pgautofailover_standby_3)">>}},
    ?assertMatch({unknown, _}, dleam_exec:committed_safely(Names, [cancel_warning()])),
    %% 他の WARNING は成功のまま
    Other = #error{severity = warning, code = <<"01000">>, message = <<"there is no transaction in progress">>},
    ?assertEqual(ok, dleam_exec:committed_safely(Names, [Other])).

%% 名前を確かめられない COMMIT も成功にしない(空の名前 = pg_autoctl が wait_primary で同期を外した後は、
%% dleam_probe を起こす経路なので test/compat/primary.mjs の 2a が見る)
unconfirmed_sync_names_is_not_a_success_test() ->
    ?assertMatch({unknown, _}, dleam_exec:committed_safely(#{sync_names => error}, [])),
    ?assertEqual(ok, dleam_exec:committed_safely(#{sync_names => {ok, <<"ANY 1 (a, b)">>}}, [])).
