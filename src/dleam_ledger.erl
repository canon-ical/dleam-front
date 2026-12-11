%% 当社の台帳の database(dleam_ledger)への口(契約 2026-11-20_03 front 便)。
%%
%% - 前段は書ける primary の台でだけ台帳を引く・書く(/screen* の要求は primary の台へ回る。dleam_screen_http)ので、繋ぎ先は自分の台の
%%   Postgres(dleam_ffi が置く dleam_pg_target、Unix socket)。role は dleam_front_ledger(infra/ledger-provision.sh)。
%% - 接続は 1 本を gen_server が持ち、呼びを順に流す(引いた行は dleam_screen が ETS に写す。ここは写しの外れた時と書き)。
%%   落ちたら次の呼びで繋ぎ直す。接続の startup で statement_timeout 5 秒・application_name = dleam-front-ledger。
%% - 持っていた接続が相手に閉じられていた(核の session の上限で閉じられた接続に送った、dleam_pgconn。便 Tx)時は、繋ぎ直して 1 度だけ
%%   打ち直す。打ち直すのは q(引きだけ)と、tx の COMMIT を送る前に落ちた時(閉じた session の取引は巻き戻っている)。COMMIT の答えが
%%   返らずに落ちた tx は、通ったか分からないので打ち直さず誤りを返す。繋いだばかりの接続が落ちた時も打ち直さない
%% - q/2:1 文。tx/1:Fun(Conn) の中で epgsql:equery を打つ。BEGIN〜COMMIT で包み、{error, _} か例外で ROLLBACK。
%%   戻り値は {ok, 値} | {error, 理由}。台帳の書きは同期の受け手を待つ(synchronous_commit は台の既定のまま = on。2 か所に在ってから通す)。
-module(dleam_ledger).
-include_lib("epgsql/include/epgsql.hrl").
-behaviour(gen_server).
-export([start/1, enabled/0, q/2, tx/1, ping/0, must/1]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2]).

-define(CALL_MS, 8000).

%% Conf = #{user, password, database}(設定の ledger の節)
start(Conf) ->
    persistent_term:put(dleam_ledger_on, true),
    gen_server:start_link({local, ?MODULE}, ?MODULE, Conf, []).

enabled() -> persistent_term:get(dleam_ledger_on, false).

%% -> {ok, Columns, Rows} | {ok, Count} | {ok, Count, Columns, Rows} | {error, Reason}
q(Sql, Params) ->
    call({q, Sql, Params}).

tx(Fun) when is_function(Fun, 1) ->
    call({tx, Fun}).

ping() ->
    case q(<<"select 1">>, []) of
        {ok, _, [{1}]} -> ok;
        Other -> {error, Other}
    end.

%% tx の Fun の中で、epgsql:equery の結果が誤りなら取引を巻き戻す(throw)。ok の値はそのまま返す
must({error, #error{code = Code, message = Message}}) -> throw({pg_error, Code, Message});
must({error, Reason}) ->
    %% 閉じた接続(便 Tx):取引は巻き戻っている。run/2 が接続の落ちとして扱う(打ち直してよい)
    dleam_pgconn:closed(Reason) andalso throw({pg_gone, Reason}),
    throw({pg_error, <<"XX000">>, iolist_to_binary(io_lib:format("~p", [Reason]))});
must(Ok) -> Ok.

call(Msg) ->
    try gen_server:call(?MODULE, Msg, ?CALL_MS)
    catch exit:{timeout, _} -> {error, ledger_timeout};
          exit:_ -> {error, ledger_down}
    end.

init(Conf) ->
    process_flag(trap_exit, true),
    {ok, #{conf => Conf, conn => undefined}}.

handle_call(Msg, _From, St) ->
    {Reply, St1} = call(Msg, St),
    {reply, Reply, St1}.

%% 持っていた接続(Held)が閉じられていたら、繋ぎ直して 1 度だけ打ち直す(便 Tx)。打ち直しは繋いだばかりの接続で走るので、
%% それがまた落ちても打ち直さない(Held が undefined)
call(Msg, #{conn := Held} = St) ->
    case ensure(St) of
        {ok, #{conn := C} = St1} ->
            case run(C, Msg) of
                {Reply, false} -> {Reply, St1};
                {Reply, Broken} ->
                    catch epgsql:close(C),
                    St2 = St1#{conn := undefined},
                    case Broken =:= gone andalso Held =:= C of
                        true ->
                            logger:notice("dleam ledger: the held connection was closed by the server; reconnecting once"),
                            call(Msg, St2);
                        false -> {Reply, St2}
                    end
            end;
        {error, Reason} ->
            {{error, {ledger_connect, Reason}}, St}
    end.

handle_cast(_, St) -> {noreply, St}.

handle_info({'EXIT', C, _}, #{conn := C} = St) -> {noreply, St#{conn := undefined}};
handle_info(_, St) -> {noreply, St}.

ensure(#{conn := C} = St) when is_pid(C) -> {ok, St};
ensure(#{conf := #{user := User, password := Pass, database := Db}} = St) ->
    Target = maps:without([application_name], persistent_term:get(dleam_pg_target)),
    %% startup の `_dleam.hold=1`(核が WBX_SESSION_LIMIT_S で切らない。便 C5、設計 D1 4.2 の 3)
    Opts = Target#{database => binary_to_list(Db), timeout => 2000,
                   application_name => dleam_hold:epgsql_app_name("dleam-front-ledger")},
    #{host := Host} = Target,
    try epgsql:connect(Host, binary_to_list(User), Pass, Opts) of
        {ok, C} ->
            %% 台の予算 N に数える(便 CY、設計 D1 4.1)
            dleam_pool:internal_open(C, Target),
            case epgsql:squery(C, "SET statement_timeout = 5000") of
                {ok, _, _} -> {ok, St#{conn := C}};
                Other -> catch epgsql:close(C), {error, Other}
            end;
        {error, Reason} -> {error, Reason}
    catch _:Reason -> {error, Reason}
    end.

%% -> {Reply, false | true | gone}。true = 接続を捨てる、gone = 接続が閉じられていた・打ち直してよい(呼びは通っていない)
run(C, {q, Sql, Params}) ->
    %% q は引きだけ(dleam_screen_db の select)。閉じた接続で落ちたなら打ち直してよい
    try epgsql:equery(C, Sql, Params) of
        {ok, N} when is_integer(N) -> {{ok, N}, false};
        {ok, Cols, Rows} -> {{ok, Cols, Rows}, false};
        {ok, N, Cols, Rows} -> {{ok, N, Cols, Rows}, false};
        {error, #error{} = E} -> {{error, {pg, E#error.code, E#error.message}}, false};
        {error, Reason} -> {{error, Reason}, broken(C, Reason)}
    catch Class:Reason -> {{error, {Class, Reason}}, broken(C, Reason)}
    end;
run(C, {tx, Fun}) ->
    %% COMMIT を送る前の落ちは打ち直してよい(閉じた session の取引は巻き戻る)。COMMIT は try の外で送る
    Body = try
        case epgsql:squery(C, "BEGIN") of
            {ok, [], []} -> ok;
            Bad -> throw({begin_failed, Bad})
        end,
        case Fun(C) of
            {error, _} = Err -> rollback(C), {done, {Err, false}};
            Value -> {commit, Value}
        end
    catch
        throw:{pg_error, Code2, Msg2} -> rollback(C), {done, {{error, {pg, Code2, Msg2}}, false}};
        throw:{pg_gone, Why} -> {done, {{error, {pg_gone, Why}}, gone}};
        %% 取引の中の呼びが「通さない」と決めた(dleam_screen_db:register の Auth)。理由を返し、接続は使い続ける
        throw:{forbidden, _} = Forbidden -> rollback(C), {done, {{error, Forbidden}, false}};
        Class:Reason -> rollback(C), {done, {{error, {Class, Reason}}, broken(C, Reason)}}
    end,
    case Body of
        {done, R} -> R;
        {commit, V} ->
            try epgsql:squery(C, "COMMIT") of
                {ok, [], []} -> {{ok, V}, false};
                {error, #error{code = Code, message = M}} -> {{error, {pg, Code, M}}, true};
                Other -> {{error, {commit_failed, Other}}, true}
            catch Class2:Reason2 -> {{error, {commit_failed, {Class2, Reason2}}}, true}
            end
    end.

broken(C, Reason) ->
    case dleam_pgconn:gone(C, Reason) of
        true -> gone;
        false -> true
    end.

rollback(C) -> catch epgsql:squery(C, "ROLLBACK").

