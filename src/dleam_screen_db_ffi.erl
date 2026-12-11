%% dleam_screen_db(Gleam)の橋。1 関数 = 1 呼びの薄い包み(ets・epgsql・dleam_ledger の戻りの形を Gleam の型に寄せるだけ)。
-module(dleam_screen_db_ffi).
-export([identity/1, tab_exists/0, tab_new/0, tab_lookup/1, tab_insert/1, tab_size/0, tab_clear/0, tab_forget/1,
         first/1, q/2, rows/3, count/3, returning/3, exec/3]).

-define(TAB, dleam_screen_cache).

identity(X) -> X.

tab_exists() -> ets:whereis(?TAB) =/= undefined.

tab_new() -> ets:new(?TAB, [named_table, public, set, {read_concurrency, true}]), nil.

tab_lookup(Key) -> ets:lookup(?TAB, Key).

tab_insert(Row) -> ets:insert(?TAB, Row), nil.

tab_size() -> ets:info(?TAB, size).

tab_clear() -> ets:delete_all_objects(?TAB), nil.

tab_forget(Db) ->
    catch ets:match_delete(?TAB, {{Db, '_'}, '_', '_'}),
    nil.

%% dleam_ledger:q の {ok, Cols, Rows} を {ok, Rows} に(誤りはそのまま)
q(Sql, Params) ->
    case dleam_ledger:q(Sql, Params) of
        {ok, _, Rows} -> {ok, Rows};
        {error, _} = E -> E
    end.

%% 取引の中の epgsql:equery(誤りなら must が throw)。返る形ごとに 1 本
rows(C, Sql, Params) ->
    {ok, _, Rows} = dleam_ledger:must(epgsql:equery(C, Sql, Params)),
    Rows.

count(C, Sql, Params) ->
    {ok, N} = dleam_ledger:must(epgsql:equery(C, Sql, Params)),
    N.

returning(C, Sql, Params) ->
    {ok, N, _, Rows} = dleam_ledger:must(epgsql:equery(C, Sql, Params)),
    {N, Rows}.

exec(C, Sql, Params) ->
    dleam_ledger:must(epgsql:equery(C, Sql, Params)),
    nil.

%% 1 列の行 {X} の X
first(Row) -> element(1, Row).
