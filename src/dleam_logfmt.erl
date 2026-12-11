%% 前段の log の formatter(便 K2b、契約 2026-12-03_02 の核の持ち越し #8)。
%%
%% gleam の `logging` の formatter(logging_ffi:format/2)は、Erlang の logger の `{Format, Args}`(`logger:warning("... ~p", [X])`)を
%% 展開せず、`{"...", [X]}` の形のまま 1 行に出す。前段の Erlang の呼びは 100 か所を越えて `{Format, Args}` を使うので、
%% 運用で journal の行から理由が読めず引けなかった(C7 の gate)。
%%
%% この formatter は `{Format, Args}` を io_lib:format で展開してから、残りは logging_ffi:format/2 に任せる(level の印・色・
%% `{report, _}` の形は今のまま)。dleam_front:main が logging.configure/0 の後に install/0 を呼ぶ。
-module(dleam_logfmt).
-export([install/0, format/2]).

%% default handler の formatter を替える。logging.configure/0 が入れた設定(colored)は引き継ぐ
install() ->
    {ok, #{formatter := {_, Conf}}} = logger:get_handler_config(default),
    ok = logger:update_handler_config(default, formatter, {?MODULE, maybe_map(Conf)}),
    %% 起きる時に 1 行。{形, 引数} の形で出すので、この行が展開されて journal に在れば、formatter が入っている印になる
    %% (CI の run.sh の k2b-log の段が前段の log でこの行を探す)
    logger:info("dleam front: the log formatter expands {format, args} (~ts)", [?MODULE]),
    nil.

maybe_map(Conf) when is_map(Conf) -> Conf;
maybe_map(_) -> #{colored => false}.

format(#{msg := {Format, Args}} = Event, Conf) when is_list(Args), (is_list(Format) orelse is_binary(Format)) ->
    logging_ffi:format(Event#{msg := {string, expand(Format, Args)}}, Conf);
format(Event, Conf) ->
    logging_ffi:format(Event, Conf).

%% 展開に失敗した(形と引数が合わない)呼びも落とさず、形と引数をそのまま出す
expand(Format, Args) ->
    try io_lib:format(chars(Format), Args)
    catch _:_ -> io_lib:format("~tp ~tp", [Format, Args])
    end.

%% 形が binary なら code point の list に(io_lib:format は binary の形を latin1 の byte 列と読む)
chars(Format) when is_binary(Format) -> unicode:characters_to_list(Format);
chars(Format) -> Format.
