%% 回した・取り消した role の password の印とプールの接続を捨てる知らせ(契約 2026-11-20_03 roles 便)。
%%
%% infra/tenant-role.sh の rotate・delete・forget が、前段の forget_dir(既定 /var/lib/dleam-front/forget。env DLEAM_FRONT_FORGET_DIR で替える)
%% に `<role>.<時刻>` の file を置く(1 行目 database、2 行目 role)。ここが 1 秒おきに dir を見て、読めた file の (database, role) を
%% dleam_pool:forget_role/2 に渡し、file を消す。前段の台(A・B)ごとに置く要がある(台の間の知らせは無い。台本が流した台の dir にだけ置く)。
%% dir は前段が起動時に作る(作れなければ何もしない)。名前が .tmp で終わる file(書きかけ)は読まない。
%% dir は前段ごとに 1 つ(同じ dir を 2 つの前段が読むと、片方が知らせを消してもう片方に届かない。台ごとに別の台なら自然にそうなる)。
%% 読めない・形の違う file は捨てる(知らせは強い物でなく、無くても印は auth_ttl_ms で切れる)。
-module(dleam_forget).
-behaviour(gen_server).
-export([start/0, start/1, default_dir/0, scan/1]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2]).

-define(PERIOD_MS, 1000).
-define(MAX_FILES, 200).

default_dir() ->
    case os:getenv("DLEAM_FRONT_FORGET_DIR") of
        false -> "/var/lib/dleam-front/forget";
        Dir -> Dir
    end.

start() -> start(default_dir()).
start(Dir) -> gen_server:start_link({local, ?MODULE}, ?MODULE, Dir, []).

init(Dir) ->
    _ = filelib:ensure_path(Dir),
    erlang:send_after(?PERIOD_MS, self(), scan),
    {ok, Dir}.

handle_call(_, _, Dir) -> {reply, ok, Dir}.
handle_cast(_, Dir) -> {noreply, Dir}.

handle_info(scan, Dir) ->
    _ = (catch scan(Dir)),
    erlang:send_after(?PERIOD_MS, self(), scan),
    {noreply, Dir};
handle_info(_, Dir) ->
    {noreply, Dir}.

%% dir の知らせを 1 周読む。読んだ数を返す(単体試験が呼ぶ)
scan(Dir) ->
    case file:list_dir(Dir) of
        {ok, Names} ->
            Files = [N || N <- lists:sublist(lists:sort(Names), ?MAX_FILES), not lists:suffix(".tmp", N)],
            lists:foldl(fun(N, Acc) -> Acc + one(filename:join(Dir, N)) end, 0, Files);
        {error, _} ->
            0
    end.

one(Path) ->
    case file:read_file(Path) of
        {ok, Bin} when byte_size(Bin) < 512 ->
            case binary:split(Bin, <<"\n">>, [global, trim]) of
                [Db, Role | _] when Db =/= <<>>, Role =/= <<>> ->
                    case clean(Db) andalso clean(Role) of
                        true -> dleam_pool:forget_role(Db, Role);
                        false -> ok
                    end;
                _ -> ok
            end,
            _ = file:delete(Path),
            1;
        {ok, _} ->
            _ = file:delete(Path), 0;
        {error, _} ->
            0
    end.

%% 名は [a-z0-9_] だけ(払い出しの形)。NUL・制御文字・長い名は取らない
clean(Bin) -> byte_size(Bin) =< 100 andalso lists:all(fun(C) -> (C >= $a andalso C =< $z) orelse (C >= $0 andalso C =< $9) orelse C =:= $_ end, binary_to_list(Bin)).
