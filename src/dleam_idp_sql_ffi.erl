%% dleam_idp_sql の薄い FFI:throw / try / catch の包みだけ(判定・分岐は dleam_idp_sql.gleam)
-module(dleam_idp_sql_ffi).
-export([throw_reply/2, run/1, to_int/1, to_float/1]).

%% throw({reply, Status, Map})
throw_reply(Status, Map) ->
    throw({reply, Status, Map}).

%% try {done, F()} catch throw:{reply, S, M} -> {replied, S, M}; Class:Reason -> {crashed, Class, Reason}
run(F) ->
    try {done, F()}
    catch throw:{reply, S, M} -> {replied, S, M};
          Class:Reason -> {crashed, Class, Reason}
    end.

%% try {ok, binary_to_integer(B)} catch _:_ -> {error, nil}
to_int(B) ->
    try {ok, binary_to_integer(B)} catch _:_ -> {error, nil} end.

%% try {ok, binary_to_float(B)} catch _:_ -> {error, nil}
to_float(B) ->
    try {ok, binary_to_float(B)} catch _:_ -> {error, nil} end.
