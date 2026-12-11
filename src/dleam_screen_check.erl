%% 検査の部品 dleam-app-check(app/check、Rust)を外の process として呼ぶ(契約 2026-11-20_03 front 便)。
%%
%% - 要求の JSON を作業用の dir の file に書き(mode 600、乱数の名、終わったら消す)、`sh -c 'exec "$0" < "$1"'` で stdin に繋いで走らせる
%%   (Erlang の port は stdin だけを閉じられないので file を使う)。stdout の JSON 1 つを受ける。上限:出力 32MB、時間 20 秒(超えたら kill)。
%% - 登録するのは **この結果の body だけ**(ゲート 2 の失敗例:前段で本文を組み直さない)。ここは結果を map にして返すだけで、本文を触らない。
%% - 戻り値:{ok, ResultMap} | {error, Reason}(走れなかった・時間・出力が読めない。検査の誤りは ResultMap の ok = false)
-module(dleam_screen_check).
-export([run/1, configure/1]).

-define(MAX_OUT, 33554432).
-define(TIMEOUT_MS, 20000).
-define(MAX_CONCURRENT, 4).

%% Conf = #{bin := Path, work_dir := Dir}(どちらも文字列)
configure(Conf) ->
    persistent_term:put(?MODULE, Conf#{running => atomics:new(1, [])}),
    ok.

run(RequestJson) when is_binary(RequestJson) ->
    #{bin := Bin, work_dir := Dir, running := Running} = persistent_term:get(?MODULE),
    %% 検査の process は同時に ?MAX_CONCURRENT 本まで(置く要求が前段の CPU とメモリを食い潰さない)。超えたら {error, busy}
    case atomics:add_get(Running, 1, 1) of
        N when N > ?MAX_CONCURRENT -> atomics:sub(Running, 1, 1), {error, busy};
        _ -> try run_one(Bin, Dir, RequestJson) after atomics:sub(Running, 1, 1) end
    end.

run_one(Bin, Dir, RequestJson) ->
    _ = filelib:ensure_path(Dir),
    File = filename:join(Dir, "req-" ++ hex(crypto:strong_rand_bytes(12)) ++ ".json"),
    try
        ok = file:write_file(File, RequestJson, [raw]),
        ok = file:change_mode(File, 8#600),
        exec(Bin, File)
    catch Class:Reason -> {error, {Class, Reason}}
    after file:delete(File)
    end.

exec(Bin, File) ->
    Sh = os:find_executable("sh"),
    Port = erlang:open_port({spawn_executable, Sh},
                            [binary, exit_status, use_stdio, stderr_to_stdout,
                             {args, ["-c", "exec \"$0\" < \"$1\"", Bin, File]}]),
    collect(Port, [], 0, erlang:monotonic_time(millisecond) + ?TIMEOUT_MS).

collect(Port, Acc, Size, Deadline) ->
    Left = max(0, Deadline - erlang:monotonic_time(millisecond)),
    receive
        {Port, {data, D}} ->
            Size1 = Size + byte_size(D),
            case Size1 > ?MAX_OUT of
                true -> kill(Port), {error, output_too_large};
                false -> collect(Port, [D | Acc], Size1, Deadline)
            end;
        {Port, {exit_status, Status}} ->
            Out = iolist_to_binary(lists:reverse(Acc)),
            case Status of
                S when S =:= 0; S =:= 2 -> parse(Out);
                _ -> {error, {check_exit, Status}}
            end
    after Left ->
        kill(Port),
        {error, check_timeout}
    end.

kill(Port) ->
    case erlang:port_info(Port, os_pid) of
        {os_pid, Pid} -> _ = os:cmd("kill -9 " ++ integer_to_list(Pid) ++ " 2>/dev/null");
        _ -> ok
    end,
    catch port_close(Port),
    ok.

parse(Out) ->
    try json:decode(Out) of
        #{} = M -> {ok, M};
        _ -> {error, bad_output}
    catch _:_ -> {error, bad_output}
    end.

hex(Bin) -> lists:flatten([io_lib:format("~2.16.0b", [B]) || <<B>> <= Bin]).
