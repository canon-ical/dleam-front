%% IdP の SQL の口の上限の設定の節(idp_sql)と、tables・cost の本文の byte の切り(remote2 便)。DO も Postgres も要らない。
-module(dleam_idp_sql_test).
-include_lib("eunit/include/eunit.hrl").

col(N) -> #{name => <<"c", (integer_to_binary(N))/binary>>, type => <<"text">>, read => true, write => false}.
table(N, Cols) ->
    #{schema => <<"public">>, name => <<"t", (integer_to_binary(N))/binary>>, kind => <<"table">>,
      columns => [col(I) || I <- lists:seq(1, Cols)], read => true, write => false}.
json_size(X) -> iolist_size(json:encode(X)).

conf_default_test() ->
    ?assertEqual({ok, dleam_idp_sql:defaults()}, dleam_idp_sql:parse_conf(null)),
    ?assertMatch(#{max_rows := 500, max_result_bytes := 32768, max_sql_bytes := 65536, max_params := 64,
                   max_param_bytes := 65536, max_tables := 200, max_shapes := 20}, dleam_idp_sql:defaults()).

conf_override_test() ->
    {ok, C} = dleam_idp_sql:parse_conf(#{<<"max_rows">> => 100, <<"max_result_bytes">> => 4096}),
    ?assertMatch(#{max_rows := 100, max_result_bytes := 4096, max_tables := 200}, C).

conf_bad_value_test() ->
    %% 範囲の外・整数でない・知らないキーは悪かったキーの名を返す(起動を止める)
    ?assertEqual({error, <<"max_rows">>}, dleam_idp_sql:parse_conf(#{<<"max_rows">> => 0})),
    ?assertEqual({error, <<"max_result_bytes">>}, dleam_idp_sql:parse_conf(#{<<"max_result_bytes">> => 65536})),
    ?assertEqual({error, <<"max_params">>}, dleam_idp_sql:parse_conf(#{<<"max_params">> => <<"64">>})),
    ?assertEqual({error, <<"max_tables">>}, dleam_idp_sql:parse_conf(#{<<"max_tables">> => 1.5})),
    ?assertEqual({error, <<"max_row">>}, dleam_idp_sql:parse_conf(#{<<"max_row">> => 10})),
    ?assertMatch({error, _}, dleam_idp_sql:parse_conf([1])).

cut_items_fits_test() ->
    Tables = [table(N, 3) || N <- lists:seq(1, 5)],
    ?assertEqual({Tables, null}, dleam_idp_sql:cut_items(Tables, 32768, fun(T, _) -> T end)).

cut_items_bytes_test() ->
    %% 全部は入らない:入る分だけを順に返し、reason bytes と返した数。返りの JSON は上限の中
    Tables = [table(N, 20) || N <- lists:seq(1, 40)],
    {Kept, Trunc} = dleam_idp_sql:cut_items(Tables, 8192, fun(T, _) -> T end),
    ?assertMatch(#{reason := <<"bytes">>, returned := _}, Trunc),
    #{returned := N} = Trunc,
    ?assertEqual(N, length(Kept)),
    ?assert(N > 0 andalso N < 40),
    ?assertEqual(lists:sublist(Tables, N), Kept),
    ?assert(json_size(Kept) =< 8192).

cut_items_first_too_large_test() ->
    %% 1 つ目の表だけで上限を超える(列が千本):列を頭から入るだけに切り、row_too_large・1
    Tables = [table(1, 1000), table(2, 3)],
    {[Kept], Trunc} = dleam_idp_sql:cut_items(Tables, 8192, fun dleam_idp_sql:cut_items_trim_columns/2),
    ?assertEqual(#{reason => <<"row_too_large">>, returned => 1}, Trunc),
    ?assert(length(maps:get(columns, Kept)) > 0),
    ?assert(length(maps:get(columns, Kept)) < 1000),
    ?assert(json_size([Kept]) =< 8192).

shape(N, QueryBytes) ->
    #{queryid => integer_to_binary(N), query => binary:copy(<<"x">>, QueryBytes), calls => 1, du => 1.0, du_per_call => 1.0,
      pages_per_call => 1.0, rows_per_call => 1, mean_ms => 1.0, signals => []}.

cut_shapes_test() ->
    Shapes = [shape(N, 3000) || N <- lists:seq(1, 20)],
    {Kept, Trunc} = dleam_idp_sql:cut_items(Shapes, 32768, fun(S, _) -> S end),
    ?assertMatch(#{reason := <<"bytes">>}, Trunc),
    ?assert(length(Kept) < 20),
    ?assert(json_size(Kept) =< 32768).

cut_shape_first_too_large_test() ->
    %% 1 つ目の文の形だけで上限を超える:query の字を頭から入るだけに切り、row_too_large・1。返りの JSON は上限の中。
    %% 結合文字の長い列(書記素では 1 字)・制御文字(escape で 6 byte)・4 byte の字でも上限を守る(ゲート 2 の P2)
    Zalgo = unicode:characters_to_binary([$a | lists:duplicate(20000, 16#0301)]),
    Ctrl = binary:copy(<<1>>, 20000),
    Astral = unicode:characters_to_binary(lists:duplicate(20000, 16#1F600)),
    lists:foreach(
      fun(Q) ->
              Shape = (shape(1, 0))#{query => Q},
              {[Kept], Trunc} = dleam_idp_sql:cut_items([Shape, shape(2, 10)], 8192, fun dleam_idp_sql:cut_items_trim_query/2),
              ?assertEqual(#{reason => <<"row_too_large">>, returned => 1}, Trunc),
              #{query := K} = Kept,
              ?assert(byte_size(K) > 0),
              ?assertEqual(K, binary:part(Q, 0, byte_size(K))),
              ?assert(is_binary(unicode:characters_to_binary(K))),
              ?assert(json_size([Kept]) =< 8192)
      end, [Zalgo, Ctrl, Astral]).

start_reads_the_section_test() ->
    %% 設定のファイルの idp_sql の節が効く(無ければ既定、範囲の外は起動を止める)
    Dir = filename:join(["build", "idp_sql_test"]),
    ok = filelib:ensure_path(Dir),
    Write = fun(Name, Json) -> P = filename:join(Dir, Name), ok = file:write_file(P, Json), P end,
    try
        nil = dleam_idp_sql:start(Write("none.json", <<"{}">>)),
        ?assertEqual(500, maps:get(max_rows, persistent_term:get(dleam_idp_sql_conf))),
        nil = dleam_idp_sql:start(Write("set.json", <<"{\"idp_sql\": {\"max_rows\": 50, \"max_params\": 8}}">>)),
        ?assertMatch(#{max_rows := 50, max_params := 8, max_result_bytes := 32768}, persistent_term:get(dleam_idp_sql_conf)),
        ?assertError({bad_idp_sql_config, <<"max_rows">>},
                     dleam_idp_sql:start(Write("bad.json", <<"{\"idp_sql\": {\"max_rows\": 0}}">>)))
    after
        persistent_term:erase(dleam_idp_sql_conf)
    end.
