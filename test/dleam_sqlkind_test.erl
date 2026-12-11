%% 文の頭の語の読みと文の区切りの単体試験(便 D2a の試し 1、Postgres は要らない)。
%% 壊した build で落ちることは test/ci/ddl-route-mutants.sh。
-module(dleam_sqlkind_test).
-include_lib("eunit/include/eunit.hrl").

k(Sql) -> dleam_sqlkind:kind(iolist_to_binary(Sql)).

%% ---------------------------------------------------------------- 頭の語

%% 空白・`--`・入れ子の `/* */`・大文字小文字・先頭の `(`
head_skips_blank_and_comments_test_() ->
    [?_assertEqual(ddl, k("create table a()")),
     ?_assertEqual(ddl, k("CREATE TABLE a()")),
     ?_assertEqual(ddl, k("  \n\t CrEaTe index i on a(x)")),
     ?_assertEqual(ddl, k("-- note; create\ncreate table a()")),
     ?_assertEqual(ddl, k("/* x */ create table a()")),
     %% 入れ子:内側の `*/` で外側が閉じない
     ?_assertEqual(ddl, k("/* a /* b */ select 1 */ alter table a add c int")),
     ?_assertEqual(dml, k("/* a /* b */ create */ select 1")),
     ?_assertEqual(dml, k("-- create\n-- drop\nselect 1")),
     ?_assertEqual(dml, k("(select 1)")),
     ?_assertEqual(dml, k("  ( select 1 ) union (select 2)")),
     ?_assertEqual(empty, k("   ")),
     ?_assertEqual(empty, k("-- only a comment")),
     ?_assertEqual(empty, k("/* only */"))].

%% 確かな DDL の語
sure_ddl_words_test_() ->
    [?_assertEqual(ddl, k([W, " x"])) || W <- ["create", "alter", "comment", "grant", "revoke", "security", "refresh",
                                               "cluster", "reindex", "vacuum", "analyze", "import", "reassign"]].

%% 確かな DML・読みの語と、どちらでもない語
sure_dml_and_other_words_test_() ->
    Dml = [?_assertEqual(dml, k([W, " x"])) || W <- ["select", "with", "values", "table", "insert", "update", "delete",
                                                     "merge", "truncate", "copy", "declare", "fetch", "move"]],
    Other = [?_assertEqual(other, k([W, " x"])) || W <- ["begin", "start", "commit", "end", "rollback", "abort",
                                                         "savepoint", "release", "set", "reset", "show", "lock",
                                                         "discard", "listen", "unlisten", "notify", "prepare",
                                                         "deallocate", "close"]],
    Dml ++ Other.

%% CTE は DML(WITH … INSERT も)
cte_is_dml_test_() ->
    [?_assertEqual(dml, k("with x as (select 1) select * from x")),
     ?_assertEqual(dml, k("WITH x AS (SELECT 1) INSERT INTO t SELECT * FROM x"))].

%% CREATE TEMP・TEMPORARY は DML(一時の表は DDL の分けから外す)。ほかの CREATE は DDL
create_temp_is_dml_test_() ->
    [?_assertEqual(dml, k("create temp table t(a int)")),
     ?_assertEqual(dml, k("CREATE TEMPORARY TABLE t(a int)")),
     ?_assertEqual(dml, k("create global temp table t(a int)")),
     ?_assertEqual(dml, k("create local temporary table t(a int)")),
     ?_assertEqual(dml, k("create or replace temp view v as select 1")),
     ?_assertEqual(dml, k("create /* c */ temp -- c\n table t()")),
     ?_assertEqual(ddl, k("create table temp(a int)")),
     ?_assertEqual(ddl, k("create table t_temp(a int)")),
     ?_assertEqual(ddl, k("create unlogged table t(a int)")),
     ?_assertEqual(ddl, k("create or replace function f() returns int language sql as 'select 1'")),
     ?_assertEqual(ddl, k("create temporary_x")),
     ?_assertEqual(ddl, k("create"))].

%% 確かでない語は核に任せる(DDL と読まない)
unsure_words_are_left_to_the_core_test_() ->
    [?_assertEqual(unsure, k("drop table a")),
     ?_assertEqual(unsure, k("drop index concurrently i")),
     ?_assertEqual(unsure, k("do $$ begin create type t as enum ('a'); end $$")),
     ?_assertEqual(unsure, k("call p()")),
     ?_assertEqual(unsure, k("execute s")),
     ?_assertEqual(unsure, k("explain analyze select 1")),
     ?_assertEqual(unsure, k("explain (analyze) create table a()")),
     %% `SELECT … INTO` は前段では DML(頭の語 SELECT)。核が DDL と決めれば E2 で流し直す
     ?_assertEqual(dml, k("select * into t2 from t")),
     ?_assertEqual(unsure, k("load 'x'")),
     ?_assertEqual(unsure, k("*"))].

%% 語の途中・つなぎの字(`createx`・`create_`)は別の語
word_boundary_test_() ->
    [?_assertEqual(unsure, k("createx table a()")),
     ?_assertEqual(unsure, k("create_x")),
     ?_assertEqual(unsure, k("selectx 1")),
     ?_assertEqual(ddl, k("create(table)"))].

%% 引用・comment の中の語は頭の語でない
quoted_words_are_not_heads_test_() ->
    [?_assertEqual(dml, k("select 'create table a()'")),
     ?_assertEqual(dml, k("select \"alter\" from t")),
     ?_assertEqual(unsure, k("'create'"))].

%% ---------------------------------------------------------------- 文の区切り

split(Sql) -> dleam_sqlkind:split(iolist_to_binary(Sql)).

split_basic_test_() ->
    [?_assertEqual([<<"select 1">>, <<" select 2">>], split("select 1; select 2")),
     ?_assertEqual([<<"select 1">>, <<" select 2">>], split("select 1; select 2;")),
     ?_assertEqual([<<"select 1">>], split(";;select 1;; ;")),
     ?_assertEqual([], split("")),
     ?_assertEqual([], split("  ; -- c\n ; /* c */ ")),
     ?_assertEqual([<<"begin">>, <<" create table a()">>, <<" commit">>], split("begin; create table a(); commit"))].

%% 引用・comment の中の `;`
split_does_not_cut_inside_quotes_and_comments_test_() ->
    [%% 単引用と '' の二重
     ?_assertEqual([<<"select 'a;b'">>], split("select 'a;b'")),
     ?_assertEqual([<<"select 'it''s; ok'">>], split("select 'it''s; ok'")),
     %% 標準の文字列では `\` は逃げでない(`'\'` で閉じる)
     ?_assertEqual([<<"select '\\'">>, <<" select 2">>], split("select '\\'; select 2")),
     %% E'…' では `\'` が逃げ
     ?_assertEqual([<<"select E'\\'; x'">>], split("select E'\\'; x'")),
     ?_assertEqual([<<"select e'a\\\\'">>, <<" select 2">>], split("select e'a\\\\'; select 2")),
     %% 二重引用の名と "" の二重
     ?_assertEqual([<<"select \"a;b\" from t">>], split("select \"a;b\" from t")),
     ?_assertEqual([<<"select \"a\"\";b\"">>], split("select \"a\"\";b\"")),
     %% ドル引用
     ?_assertEqual([<<"do $$ begin a; b; end $$">>], split("do $$ begin a; b; end $$")),
     ?_assertEqual([<<"do $a$ x; $$ y; $a$">>], split("do $a$ x; $$ y; $a$")),
     ?_assertEqual([<<"do $tag$ ; $tag$">>, <<" select 2">>], split("do $tag$ ; $tag$; select 2")),
     %% `$1` は引数でドル引用でない。`a$b` の `$` は語の中
     ?_assertEqual([<<"select $1">>, <<" select $2">>], split("select $1; select $2")),
     ?_assertEqual([<<"select a$b">>, <<" select 2">>], split("select a$b; select 2")),
     %% comment
     ?_assertEqual([<<"select 1 -- a; b\n">>, <<" select 2">>], split("select 1 -- a; b\n; select 2")),
     ?_assertEqual([<<"select /* a; /* b; */ c; */ 1">>], split("select /* a; /* b; */ c; */ 1")),
     %% 閉じていない引用・comment は末尾まで
     ?_assertEqual([<<"select 'a; b">>], split("select 'a; b")),
     ?_assertEqual([<<"select 1 /* a; b">>], split("select 1 /* a; b"))].

%% 種類の並び(空の文は除く)
statement_kinds_test_() ->
    [?_assertEqual([other, dml, ddl, other], dleam_sqlkind:statement_kinds(<<"begin; insert into t values (1); create index i on t(a); commit">>)),
     ?_assertEqual([dml], dleam_sqlkind:statement_kinds(<<"select 'create table x();'">>)),
     ?_assertEqual([], dleam_sqlkind:statement_kinds(<<" ; ;">>)),
     ?_assert(dleam_sqlkind:has_ddl(<<"select 1; alter table a add c int">>)),
     ?_assertNot(dleam_sqlkind:has_ddl(<<"select 1; drop table a">>)),
     ?_assertNot(dleam_sqlkind:has_ddl(<<"select '; create table a()'">>))].

%% ---------------------------------------------------------------- 性質:どの区切りも引用・comment の内に落ちない

%% 区切りを含んでも 1 つの塊として閉じる字の列(`;` が入っている物を多く)
atoms() ->
    [<<"select">>, <<"1">>, <<"x$y">>, <<"$1">>, <<"foo">>, <<"(">>, <<")">>, <<",">>,
     <<"'a;b'">>, <<"'it''s;'">>, <<"''">>, <<"'\\'">>, <<"E'\\';'">>, <<"e'a\\\\;'">>, <<"E'x''y;'">>,
     <<"\"na;me\"">>, <<"\"a\"\";b\"">>, <<"\"\"">>,
     <<"$$ ; $$">>, <<"$$;$$">>, <<"$a$ ; $$ ; $a$">>, <<"$tag$ x;y $tag$">>, <<"$_t1$ ; $_t1$">>,
     <<"-- ; ' \n">>, <<"-- \" $$ ;\n">>, <<"/* ; */">>, <<"/* ; /* ; */ ; */">>, <<"/* ' ; */">>].

%% 文を 1 つ作る:atoms の並び(間は空白)。先頭の語を持たせる
gen_statement(Rand) ->
    N = 1 + (Rand rem 6),
    As = atoms(),
    Picks = [lists:nth(1 + ((Rand * (I + 7) + I * 31) rem length(As)), As) || I <- lists:seq(1, N)],
    iolist_to_binary(lists:join(<<" ">>, [<<"select">> | Picks])).

split_boundaries_are_never_inside_quotes_property_test() ->
    rand:seed(exsss, {1, 2, 3}),
    lists:foreach(
      fun(_) ->
              Count = 1 + rand:uniform(5),
              Stmts = [gen_statement(rand:uniform(1000000)) || _ <- lists:seq(1, Count)],
              Sql = iolist_to_binary(lists:join(<<";">>, Stmts)),
              ?assertEqual(Stmts, dleam_sqlkind:split(Sql))
      end, lists:seq(1, 1000)).

%% 同じ文を末尾の `;` ありなしで分けても同じ
split_trailing_semicolon_property_test() ->
    rand:seed(exsss, {4, 5, 6}),
    lists:foreach(
      fun(_) ->
              Stmts = [gen_statement(rand:uniform(1000000)) || _ <- lists:seq(1, 1 + rand:uniform(3))],
              A = iolist_to_binary(lists:join(<<";">>, Stmts)),
              B = <<A/binary, ";">>,
              ?assertEqual(dleam_sqlkind:split(A), dleam_sqlkind:split(B))
      end, lists:seq(1, 300)).
