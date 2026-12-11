%% 要求ごとの atomics(クエリのプロセスと epgsql の接続のプロセスが書き、handler が kill の後にも読む)の slot。
%% dleam_exec:spawn_limited/3 が作る。値は全部整数(us・ns・byte・個数)。
-define(S_PHASE, 1).         % 0 waiting | 1 running | 2 committing | 3 done(締め切りで kill したとき、どこに居たか。
                             % 3 は返事を全部受けた後。WAL の見張りは 1 の間だけ cancel を送る)
-define(S_AUTHED, 2).        % 1 = SCRAM が通った(または照合済みの password の印で温まった接続を借りた)
-define(S_QUEUE_US, 3).      % 同時実行の枠の待ち(プールの checkout)
-define(S_CONNECT_US, 4).    % 新しい接続を開いた分(SCRAM + 書ける primary の確かめ)
-define(S_EXEC_US, 5).       % 文を送ってから最後の返事まで
-define(S_ROWS, 6).          % 受けた DataRow の数
-define(S_BYTES, 7).         % 受けた DataRow の byte
-define(S_STMTS_DONE, 8).    % CommandComplete まで届いた文の数
-define(S_NEW_CONN, 9).      % 1 = 新しい接続を開いた
-define(S_PID, 10).          % backend の OS pid
-define(S_CPU_BEFORE, 11).   % 借りた時点の backend の CPU(ns)。新しい接続は 0(開いた分も入れる)
-define(S_CPU_AFTER, 12).    % 返事を受けた後の backend の CPU(ns)。0 = 読めていない
-define(S_CPU_SRC, 13).      % 1 schedstat | 2 stat | 3 核の台(統計の問いの 4 列目 dleam.backend_cpu_ns、/proc を読まない。記録の cpu_source は schedstat、ns の分解能で CHECK の値が足りる)
-define(CPU_SRC_CORE, 3).
-define(S_HEAP, 14).         % クエリのプロセスの total_heap_size(byte)
-define(S_WRITE, 15).        % backend が disk へ書いた byte(/proc/<pid>/io の write_bytes の差)+ 1。0 = 数えていない(dleam_guard が書く。記録だけ)
-define(S_WAL_HIT, 16).      % 1 = 1 要求に配った WAL が上限を超え、dleam_guard が cancel を送った
-define(S_WAL, 17).          % この要求が出した WAL の byte + 1(接続の backend の統計の前後の差。dleam_exec が書く)。0 = 数えていない
-define(S_WAL_ALLOC, 18).    % この要求に配った台の WAL の byte + 1(1 要求の上限を切るためだけ。dleam_guard が書く)。0 = 配っていない
-define(S_FPI, 19).          % この要求の WAL の FPI の件数 + 1(S_WAL と同じ問いの差。dleam_exec が書く)。0 = 数えていない
-define(S_PAGES, 20).        % この要求が触ったページ(shared buffer の hit + read)+ 1(同じ問いの差)。0 = 数えていない
-define(S_END, 21).          % 1 = 接続のプロセス(dleam_pg_text)が pipeline の終わり(最後の ReadyForQuery)まで受けた。統計の差は
                             % S_WAL・S_FPI・S_PAGES に書き終えている(読めた分だけ)。上限で切った要求は、プールと handler がこれを上限つきで待つ(便 f0 r3)
-define(S_LEASE_US, 22).     % 核の接続を借りてから池へ返す(checkin)までの us + 1。0 = 借りていない(便 C1。dleam_exec が書く)
-define(S_RETURN_US, 23).    % 返す時の後始末(取引が残った時の ROLLBACK + DISCARD ALL)の us + 1。pipeline の終わりで済んだ要求は 1(= 0 us)
-define(S_LANE, 24).         % この要求が流れた接続の種類:1 dml | 2 ddl。0 = 決めていない(便 D2a。E2 の流し直しは ddl に上書きする。dleam_exec が書く)
-define(S_COUNT, 24).
