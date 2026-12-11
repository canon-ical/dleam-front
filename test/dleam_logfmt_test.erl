%% 便 K2b(契約 2026-12-03_02、核の持ち越し #8):前段の log の formatter が `{形, 引数}` を展開する(dleam_logfmt)。
%% 壊した build で落ちることは test/ci/k2b-mutants.sh
-module(dleam_logfmt_test).
-include_lib("eunit/include/eunit.hrl").

line(Msg) ->
    unicode:characters_to_binary(dleam_logfmt:format(#{level => warning, msg => Msg, meta => #{}}, #{colored => false})).

%% `logger:warning("... ~p", [X])` の形は展開されて 1 行になる(logging_ffi の formatter は {形, 引数} のまま出していた)
format_and_args_are_expanded_test() ->
    ?assertEqual(<<"WARN dleam: ws relay to b failed: timeout\n"/utf8>>,
                 line({"dleam: ws relay to ~s failed: ~p", ["b", timeout]})),
    %% ~ts・日本語・binary の形
    ?assertEqual(<<"WARN 開けない: 台 a (3 本)\n"/utf8>>, line({<<"開けない: ~ts (~b 本)"/utf8>>, ["台 a", 3]})).

%% 形と引数が合わない呼びでも落とさない(formatter が落ちると行が消える)
bad_args_do_not_crash_test() ->
    Out = line({"one ~p two ~p", [only_one]}),
    ?assertMatch({_, _}, binary:match(Out, <<"only_one">>)),
    ?assertMatch({_, _}, binary:match(Out, <<"WARN">>)).

%% 文字列・report は今の整形のまま(色なしの level の印と本文)
string_and_report_are_unchanged_test() ->
    ?assertEqual(<<"WARN already a string\n">>, line({string, "already a string"})),
    ?assertEqual(<<"WARN a=1\n">>, line({report, #{a => 1}})).

%% 入れ方:default handler の formatter が dleam_logfmt になり、colored の設定を引き継ぐ
install_swaps_the_default_handler_formatter_test() ->
    {ok, #{formatter := Old}} = logger:get_handler_config(default),
    try
        ok = logger:update_handler_config(default, formatter, {logging_ffi, #{colored => false}}),
        nil = dleam_logfmt:install(),
        ?assertMatch({ok, #{formatter := {dleam_logfmt, #{colored := false}}}}, logger:get_handler_config(default))
    after
        logger:update_handler_config(default, formatter, Old)
    end.
