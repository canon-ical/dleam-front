%% この台の Postgres が核(core)か素の PG(pg)か(便 C10f、核のリポ host/FRONT.md の 5 と「経路表」)。
%%
%% 核か素かは経路表のクラスタの行の `engine`("pg" 既定 | "core")で選ぶ。**backend の列が NULL かどうかで選ばない**:
%% 素の PG では `dleam.` の頭を予約する library が無く、`dleam.backend_cpu_ns` はどの role も SET できる placeholder に
%% なる(テナントが自分の CPU を 0 に見せられる)。核では PGC_INTERNAL で SET を断る。
%%
%% 核の台の backend は OS の pid を持たない(pg_backend_pid() はノードで一意の数で、同じ番号の別の OS の process が居る)。
%% 核の台では /proc を一切読まず、CPU は backend 自身に `current_setting('dleam.backend_cpu_ns', true)::bigint` で問う。
%%
%% 値の出どころ(便 C10f r2):経路表の押し出しで届いた自分のクラスタの行に `engine` が在ればそれ(dleam_route)。
%% **行に無ければ(行が無い、`engine` が無い・null)設定ファイル(DLEAM_FRONT_CONFIG)の top の `engine` のまま**
%% (pg で上書きしない)。設定にも無ければ pg。
-module(dleam_engine).
-export([get/0, set/1, set_conf/1, conf/0, parse/1, cpu_column/1]).

-define(KEY, dleam_engine).
-define(CONF, dleam_engine_conf).

%% pg | core
get() -> persistent_term:get(?KEY, pg).

set(core) -> persistent_term:put(?KEY, core);
set(pg) -> persistent_term:put(?KEY, pg).

%% 設定ファイルの top の値(起動で 1 回)。今の値もこれにする。行に `engine` が無い時の戻り先
set_conf(E) ->
    persistent_term:put(?CONF, E),
    set(E).

conf() -> persistent_term:get(?CONF, pg).

%% 設定・経路表の値(<<"pg">> | <<"core">> | null | 無し)。分からない値は pg(今の振る舞い)
parse(<<"core">>) -> core;
parse(_) -> pg.

%% 統計の問いに足す列。素の台では足さない(dleam.backend_cpu_ns を読まない)
cpu_column(core) -> <<", pg_catalog.current_setting('dleam.backend_cpu_ns', true)::bigint">>;
cpu_column(pg) -> <<>>.
