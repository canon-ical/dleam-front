%% backend の CPU 時間を /proc から読む(要求ごとの CPU は、この値の前後の差)。
%%
%% - /proc/<pid>/schedstat の 1 列目:その task が CPU で走った時間(ns)。前段の OS ユーザーから postgres の
%%   /proc が読めること(hidepid でないこと)が前提。読めなければ
%% - /proc/<pid>/stat の utime + stime(clock tick = 10ms 刻み)に落とす。それも読めなければ error
-module(dleam_cpu).
-export([read/1, read_user/1, ticks_to_ns/1]).

%% {ok, Ns, schedstat | stat} | error
read(OsPid) when is_integer(OsPid), OsPid > 0 ->
    Path = "/proc/" ++ integer_to_list(OsPid),
    case file:read_file(Path ++ "/schedstat") of
        {ok, Bin} ->
            case binary:split(Bin, [<<" ">>, <<"\n">>], [global, trim_all]) of
                [Run | _] ->
                    try {ok, binary_to_integer(Run), schedstat}
                    catch error:badarg -> read_stat(Path)
                    end;
                _ -> read_stat(Path)
            end;
        {error, _} ->
            read_stat(Path)
    end;
read(_) ->
    error.

%% user の CPU だけ(/proc/<pid>/stat の utime、10ms 刻み)。{ok, Ns} | error。WAL の見張りが配る比の選択肢
%% (sys の CPU には、COMMIT が他の接続の WAL を write() した分が入る。dleam_guard)
read_user(OsPid) when is_integer(OsPid), OsPid > 0 ->
    case stat_fields("/proc/" ++ integer_to_list(OsPid)) of
        {ok, Fields} ->
            try {ok, ticks_to_ns(binary_to_integer(lists:nth(12, Fields)))}
            catch _:_ -> error
            end;
        error -> error
    end;
read_user(_) ->
    error.

read_stat(Path) ->
    case stat_fields(Path) of
        {ok, Fields} ->
            %% Rest の 1 番目が state(全体の 3 番目)なので utime は 12 番目、stime は 13 番目
            try
                Utime = binary_to_integer(lists:nth(12, Fields)),
                Stime = binary_to_integer(lists:nth(13, Fields)),
                {ok, ticks_to_ns(Utime + Stime), stat}
            catch _:_ -> error
            end;
        error -> error
    end.

%% "pid (comm) state ppid ..." の state から後ろ
stat_fields(Path) ->
    case file:read_file(Path ++ "/stat") of
        {ok, Bin} ->
            %% "pid (comm) state ppid ..." ── comm に空白や括弧が入りうるので最後の ')' の後から数える
            case binary:matches(Bin, <<")">>) of
                [] -> error;
                Matches ->
                    {Pos, _} = lists:last(Matches),
                    Rest = binary:part(Bin, Pos + 1, byte_size(Bin) - Pos - 1),
                    {ok, binary:split(Rest, [<<" ">>, <<"\n">>], [global, trim_all])}
            end;
        {error, _} ->
            error
    end.

%% CLK_TCK は Linux では 100
ticks_to_ns(Ticks) -> Ticks * 10000000.
