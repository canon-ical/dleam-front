%% 玄関:中身は dleam_exec_core(Gleam)。元の export を全部出して委譲するだけ。
%% Gleam は同名で引数の数の違う関数を持てないので、execute/5 だけここで Opts = #{} を渡す。
-module(dleam_exec).
-export([execute/5, execute/6, spawn_limited/3, set_phase/2, writable_query/0, refresh_query/0, with_conn/4, unavailable_code/1]).
-export([committed_safely/2, core_cpu/3, remember_base/3, stats_base/4]).
-export([lane_of/1, is_ddl_join/1, ddl_join_marker/0]).
-export([fatal_kind/1, fatal_outcome/2, closed_before_reply/2, mem_kill_detail/0, ddl_evict/2]).
-export([refresh_check/3]).

execute(D, R, P, S, B) -> dleam_exec_core:execute(D, R, P, S, B, #{}).
execute(D, R, P, S, B, O) -> dleam_exec_core:execute(D, R, P, S, B, O).
spawn_limited(F, T, M) -> dleam_exec_core:spawn_limited(F, T, M).
set_phase(Ref, P) -> dleam_exec_core:set_phase(Ref, P).
writable_query() -> dleam_exec_core:writable_query().
refresh_query() -> dleam_exec_core:refresh_query().
with_conn(D, R, P, F) -> dleam_exec_core:with_conn(D, R, P, F).
unavailable_code(C) -> dleam_exec_core:unavailable_code(C).
committed_safely(R, N) -> dleam_exec_core:committed_safely(R, N).
core_cpu(K, B, O) -> dleam_exec_core:core_cpu(K, B, O).
remember_base(E, P, O) -> dleam_exec_core:remember_base(E, P, O).
stats_base(C, K, P, E) -> dleam_exec_core:stats_base(C, K, P, E).
lane_of(S) -> dleam_exec_core:lane_of(S).
is_ddl_join(E) -> dleam_exec_core:is_ddl_join(E).
ddl_join_marker() -> dleam_exec_core:ddl_join_marker().
fatal_kind(E) -> dleam_exec_core:fatal_kind(E).
fatal_outcome(E, I) -> dleam_exec_core:fatal_outcome(E, I).
closed_before_reply(O, S) -> dleam_exec_core:closed_before_reply(O, S).
mem_kill_detail() -> dleam_exec_core:mem_kill_detail().
ddl_evict(C, M) -> dleam_exec_core:ddl_evict(C, M).
refresh_check(D, R, P) -> dleam_exec_core:refresh_check(D, R, P).
