%% 便 Q19f:前段のメモリの中身を StateDirectory の memory.txt に書く読むだけの口(dleam_memdump)
-module(dleam_memdump_test).
-include_lib("eunit/include/eunit.hrl").

lines() ->
    string:split(unicode:characters_to_list(dleam_memdump:render()), "\n", all).

%% erlang:memory の全項と、allocator ごとの carrier・block の行、プロセスの組と ETS の行が出る
render_has_the_parts_test() ->
    L = lines(),
    Has = fun(Prefix) -> lists:any(fun(X) -> lists:prefix(Prefix, X) end, L) end,
    [?assert(Has("memory " ++ atom_to_list(K) ++ " ")) || {K, _} <- erlang:memory()],
    ?assert(Has("alloc eheap_alloc mbcs_carriers ")),
    ?assert(Has("alloc binary_alloc mbcs_carriers ")),
    ?assert(Has("procs ")),
    ?assert(Has("pools ")),
    ?assert(Has("pgroup ")),
    ?assert(Has("ets ")),
    %% carrier の大きさは 0 でない(形を読み違えると 0 になる)、block は carrier を越えない
    [Line] = [X || X <- L, lists:prefix("alloc eheap_alloc ", X)],
    ["alloc", "eheap_alloc", "mbcs_carriers", MC, "mbcs_blocks", MB | _] = string:split(Line, " ", all),
    ?assert(list_to_integer(MC) > 0),
    ?assert(list_to_integer(MB) > 0),
    ?assert(list_to_integer(MB) =< list_to_integer(MC)).

%% STATE_DIRECTORY があれば memory.txt を書く。無ければ起きない
start_writes_the_file_test() ->
    Dir = filename:join("build", "memdump-test-" ++ integer_to_list(erlang:unique_integer([positive]))),
    ok = filelib:ensure_path(Dir),
    os:unsetenv("STATE_DIRECTORY"),
    ?assertEqual(ignore, dleam_memdump:start()),
    os:putenv("STATE_DIRECTORY", Dir),
    os:putenv("DLEAM_FRONT_MEMDUMP_MS", "3600000"),
    try
        {ok, Pid} = dleam_memdump:start(),
        Path = filename:join(Dir, "memory.txt"),
        ok = wait_file(Path, 200),
        {ok, Bin} = file:read_file(Path),
        ?assertMatch({match, _}, re:run(Bin, "^memory total [0-9]+$", [multiline])),
        exit(Pid, kill)
    after
        os:unsetenv("STATE_DIRECTORY"), os:unsetenv("DLEAM_FRONT_MEMDUMP_MS")
    end.

wait_file(_, 0) -> error(no_file);
wait_file(Path, N) ->
    case filelib:is_regular(Path) of
        true -> ok;
        false -> receive after 10 -> wait_file(Path, N - 1) end
    end.
