%% dleam_pool の玄関。中身は src/dleam_pool_core.gleam(Gleam は同じ名前の関数を引数の数違いで持てないので、
%% checkout/3・4・5 と checkout_raw/3・4・5 の元の名前と引数の数をここで出す。ほかは委譲だけ。説明は dleam_pool_core の頭の注)
-module(dleam_pool).
-behaviour(gen_server).
-export([start_registry/1, checkout/3, checkout/4, checkout/5, checkin/3, checkout_slot/2, checkin_slot/1, flush_all/0, forget_role/2, pool_key/2, lane_key/2, password_hash/1, stats/0]).
-export([checkout_raw/3, checkout_raw/4, checkout_raw/5, checkin_raw/2, adopt_raw/3, role_epoch/2, conns/0]).
-export([reopen_due/1, reopen_begin/1, reopen_done/1, reopen_failed/1]).
-export([budget/0, set_budget/1, auth_take/1, auth_give/0]).
-export([registry_calls/0, auth_waiting/0]).
-export([internal_open/2, auth_held/0, counts/0, is_self_target/1]).
-export([passed_put/3, passed_known/3]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2]).

-define(C, dleam_pool_core).

start_registry(C) -> ?C:start_registry(C).
checkout(D, R, P) -> ?C:checkout3(D, R, P).
checkout(D, R, P, W) -> ?C:checkout4(D, R, P, W).
checkout(D, R, P, W, L) -> ?C:checkout5(D, R, P, W, L).
checkin(L, S, V) -> ?C:checkin(L, S, V).
checkout_slot(D, R) -> ?C:checkout_slot(D, R).
checkin_slot(L) -> ?C:checkin_slot(L).
flush_all() -> ?C:flush_all().
forget_role(D, R) when is_binary(D), is_binary(R) -> ?C:forget_role(D, R).
pool_key(D, R) -> ?C:pool_key(D, R).
lane_key(D, L) -> ?C:lane_key(D, L).
password_hash(P) -> ?C:password_hash(P).
stats() -> ?C:stats().
checkout_raw(D, R, E) -> ?C:checkout_raw3(D, R, E).
checkout_raw(D, R, E, L) -> ?C:checkout_raw4(D, R, E, L).
checkout_raw(D, R, E, L, O) -> ?C:checkout_raw5(D, R, E, L, O).
checkin_raw(L, O) -> ?C:checkin_raw(L, O).
adopt_raw(D, R, E) -> ?C:adopt_raw(D, R, E).
role_epoch(D, R) -> ?C:role_epoch(D, R).
conns() -> ?C:conns().
reopen_due(L) -> ?C:reopen_due(L).
reopen_begin(L) -> ?C:reopen_begin(L).
reopen_done(L) -> ?C:reopen_done(L).
reopen_failed(L) -> ?C:reopen_failed(L).
budget() -> ?C:budget().
set_budget(N) -> ?C:set_budget(N).
auth_take(W) -> ?C:auth_take(W).
auth_give() -> ?C:auth_give().
registry_calls() -> ?C:registry_calls().
auth_waiting() -> ?C:auth_waiting().
internal_open(C, T) -> ?C:internal_open(C, T).
auth_held() -> ?C:auth_held().
counts() -> ?C:counts().
is_self_target(T) -> ?C:is_self_target(T).
passed_put(D, R, M) -> ?C:passed_put(D, R, M).
passed_known(D, R, M) -> ?C:passed_known(D, R, M).
init(A) -> ?C:init(A).
handle_call(Q, F, S) -> ?C:handle_call(Q, F, S).
handle_cast(Q, S) -> ?C:handle_cast(Q, S).
handle_info(M, S) -> ?C:handle_info(M, S).
