%% dleam_ddl の薄い FFI(1 関数 = 1 呼び)。try/catch は Gleam で書けないのでここだけ。
-module(dleam_ddl_ffi).
-export([catch_badarg/1]).

%% F を呼び、badarg(ETS の表が無いとき)なら {error, nil}
catch_badarg(F) ->
    try {ok, F()} catch error:badarg -> {error, nil} end.
