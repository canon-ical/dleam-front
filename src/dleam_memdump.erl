%% 前段の BEAM のメモリの中身を読むだけの口(便 Q19f)。前段は distribution 無しで起動するので erlang:memory を外から取れない。
%% 代わりに一定の間(既定 60 秒、env DLEAM_FRONT_MEMDUMP_MS。0 で止める)ごとに、systemd の StateDirectory
%% (env STATE_DIRECTORY、unit の StateDirectory=dleam-front → /var/lib/dleam-front)の memory.txt を書き直す(tmp に書いて rename)。
%% STATE_DIRECTORY が無ければ何もしない(試し・手で起こした前段)。
%%
%% 中身(1 行 1 項、`項 値…`):
%% - memory <種類> <byte>                 erlang:memory/0 の全部
%% - alloc <allocator> mbcs_carriers <byte> mbcs_blocks <byte> sbcs_carriers <byte> sbcs_blocks <byte>
%%                                        allocator ごとに全 instance を足した carrier の大きさと、その中で使っている block の大きさ。
%%                                        carriers − blocks が carrier に残った空き(返せていない分)
%% - procs <数> / pools <数>               プロセスの数・dleam_pool の池の数(DB ごとの持ち物の目安)
%% - pgroup <byte> <数> <名>               プロセスを登録名か最初の関数でまとめ、memory の大きい順に 20 組
%% - ets <byte> <行の数> <名>               ETS の表を memory の大きい順に 20 本
%% 秘密・テナントの名は出さない(表とプロセスの名は module と atom だけ)。
-module(dleam_memdump).
-export([start/0, render/0]).

-define(OUT, "memory.txt").
-define(TOP, 20).

start() ->
    Ms = case os:getenv("DLEAM_FRONT_MEMDUMP_MS") of
             false -> 60000;
             S -> try list_to_integer(S) catch error:badarg -> 60000 end
         end,
    case os:getenv("STATE_DIRECTORY") of
        Dir when is_list(Dir), Dir =/= "", Ms > 0 ->
            %% STATE_DIRECTORY は複数の dir を ':' で並べうる。先頭を使う
            [First | _] = string:split(Dir, ":"),
            Pid = spawn(fun() -> loop(First, Ms) end),
            {ok, Pid};
        _ ->
            ignore
    end.

loop(Dir, Ms) ->
    _ = (catch write(Dir)),
    receive after Ms -> loop(Dir, Ms) end.

write(Dir) ->
    Path = filename:join(Dir, ?OUT),
    Tmp = Path ++ ".tmp",
    ok = file:write_file(Tmp, render()),
    ok = file:rename(Tmp, Path).

render() ->
    Mem = [io_lib:format("memory ~s ~b~n", [K, V]) || {K, V} <- erlang:memory()],
    Alloc = [alloc_line(A) || A <- erlang:system_info(alloc_util_allocators)],
    Procs = erlang:processes(),
    Pools = case ets:info(dleam_pools, size) of undefined -> 0; N -> N end,
    Groups = top([{B, {C, Name}} || {Name, {B, C}} <- maps:to_list(lists:foldl(fun group/2, #{}, Procs))]),
    Ets = top([{memory_bytes(ets:info(T, memory)), {ets:info(T, size), ets_name(T)}} || T <- ets:all(),
                                                                                         ets:info(T, memory) =/= undefined]),
    [io_lib:format("at ~b~n", [erlang:system_time(second)]),
     Mem, Alloc,
     io_lib:format("procs ~b~npools ~b~n", [length(Procs), Pools]),
     [io_lib:format("pgroup ~b ~b ~s~n", [B, C, Name]) || {B, {C, Name}} <- Groups],
     [io_lib:format("ets ~b ~b ~s~n", [B, Rows, Name]) || {B, {Rows, Name}} <- Ets]].

top(L) ->
    lists:sublist(lists:reverse(lists:keysort(1, L)), ?TOP).

memory_bytes(Words) when is_integer(Words) -> Words * erlang:system_info(wordsize);
memory_bytes(_) -> 0.

ets_name(T) ->
    case ets:info(T, name) of
        N when is_atom(N) -> atom_to_list(N);
        _ -> "?"
    end.

%% 登録名があればそれ、無ければ proc_lib の最初の関数(gen_server なら module)
group(P, Acc) ->
    case erlang:process_info(P, [memory, registered_name]) of
        [{memory, M}, {registered_name, Reg}] ->
            Name = case Reg of
                       [] -> mfa_name(first_call(P));
                       _ -> atom_to_list(Reg)
                   end,
            {B, C} = maps:get(Name, Acc, {0, 0}),
            maps:put(Name, {B + M, C + 1}, Acc);
        _ ->
            Acc
    end.

%% proc_lib で起こしたプロセスは '$initial_call'(gen_server なら module:init/1)。proc_lib を通らない spawn は
%% translate_initial_call が一律 proc_lib:init_p/5 を返し別々のプロセスが 1 組に混ざるので、erlang の initial_call を使う
first_call(P) ->
    case proc_lib:translate_initial_call(P) of
        {proc_lib, init_p, 5} = MFA ->
            case erlang:process_info(P, initial_call) of
                {initial_call, Init} -> Init;
                _ -> MFA
            end;
        MFA -> MFA
    end.

mfa_name({M, F, A}) -> io_lib:format("~s:~s/~b", [M, F, A]);
mfa_name(_) -> "?".

%% allocator の全 instance の carrier と block の大きさ(OTP の版で形が違うので、見つかる形だけ足す)
alloc_line(A) ->
    Insts = case erlang:system_info({allocator, A}) of
                L when is_list(L) -> L;
                _ -> []
            end,
    {MC, MB, SC, SB} = lists:foldl(fun(I, Acc) -> inst(I, Acc) end, {0, 0, 0, 0}, Insts),
    io_lib:format("alloc ~s mbcs_carriers ~b mbcs_blocks ~b sbcs_carriers ~b sbcs_blocks ~b~n", [A, MC, MB, SC, SB]).

inst({instance, _, Props}, {MC, MB, SC, SB}) when is_list(Props) ->
    {C1, B1} = cs(proplists:get_value(mbcs, Props, [])),
    {C2, B2} = cs(proplists:get_value(sbcs, Props, [])),
    {MC + C1, MB + B1, SC + C2, SB + B2};
inst(_, Acc) ->
    Acc.

cs(Props) when is_list(Props) ->
    Carriers = case lists:keyfind(carriers_size, 1, Props) of
                   T when is_tuple(T), tuple_size(T) >= 2 -> element(2, T);
                   _ -> 0
               end,
    Blocks = case lists:keyfind(blocks_size, 1, Props) of
                 T2 when is_tuple(T2), tuple_size(T2) >= 2 -> element(2, T2);
                 _ ->
                     %% OTP 23 から:{blocks, [{Type, [{count, …}, {size, Cur, …}]}]}
                     case lists:keyfind(blocks, 1, Props) of
                         {blocks, L} when is_list(L) ->
                             lists:sum([case lists:keyfind(size, 1, P) of
                                            S when is_tuple(S), tuple_size(S) >= 2 -> element(2, S);
                                            _ -> 0
                                        end || {_, P} <- L, is_list(P)]);
                         _ -> 0
                     end
             end,
    {Carriers, Blocks};
cs(_) ->
    {0, 0}.
