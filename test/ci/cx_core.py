"""便 CX(契約 2026-12-01_09):本物の核(dleam-core の staging、K1・K3 入り)の前の前段で見る 3 つ。cx-core-box.sh が台で
`python3 -I` で呼ぶ。出力は 1 行 1 確かめ(`ok   …` / `FAIL …`)と `note`。待ちは全部「条件が成るまで」か、核の session の上限
(WBX_SESSION_LIMIT_S、既定 120 秒)を越える時間を数える形(sleep の後の assert で前提を作らない)。

  cx_core.py hold <tcp> <db> <ddl_role> <ddl_pw> <secs>        (a) DDL の role の TCP の session が核の 120 秒を越えて生き、
                                                                    取引も 120 秒をまたぐ(_dleam.hold=1)
  cx_core.py listen <tcp> <db> <role> <pw> <secs> <notify_cmd> <pid_cmd>  (b) 聞き役が 120 秒を越えて生き、通知が届き続ける
  cx_core.py gucs <tcp> <http> <db> <role> <pw> <gone_cmd>      (c) 借りて返す形で dleam.session_gucs の写しが効く(TCP と /v2)
  cx_core.py refused <tcp> <db> <ddl_role> <ddl_pw> <role> <pw>  (p) engine = pg の前段(本番の build)では DDL の role の TCP の
                                                                    session が 0A000 で断られ、アプリの role は開く(便 CXr2)
"""
import os
import subprocess
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from tcp_wire import login, query, read_msg, fields, report  # noqa: E402
import tcp_wire  # noqa: E402


def run(s, sql):
    """simple Query を 1 つ流し、(行, ErrorResponse か None, 閉じたか, 届いた通知 [(channel, payload)]) を返す"""
    query(s, sql)
    rows, err, notes = [], None, []
    while True:
        try:
            t, body = read_msg(s)
        except Exception as x:  # noqa: BLE001
            return rows, err or {'M': f'closed: {x}'}, True, notes
        if t == b'D':
            n = int.from_bytes(body[:2], 'big')
            off, row = 2, []
            for _ in range(n):
                ln = int.from_bytes(body[off:off + 4], 'big', signed=True)
                off += 4
                if ln < 0:
                    row.append(None)
                else:
                    row.append(body[off:off + ln].decode())
                    off += ln
            rows.append(row)
        elif t == b'A':
            ch, payload = body[4:].split(b'\0')[:2]
            notes.append((ch.decode(), payload.decode()))
        elif t == b'E':
            err = fields(body)
            if err.get('S') == 'FATAL' or err.get('V') == 'FATAL':
                return rows, err, True, notes
        elif t == b'Z':
            return rows, err, False, notes


def sh(cmd):
    return subprocess.run(cmd, shell=True, capture_output=True, text=True, timeout=60).stdout.strip()


def note(name, v):
    print(f'  note {name}: {v}', flush=True)


def hold(tcp, db, role, pw, secs):
    """(a) DDL の role の TCP の session:核の session の上限(120 秒)を越えて生き、取引も 120 秒をまたぐ"""
    r, e = login(tcp, role, pw, db)
    report(r is not None, '(a1) DDL の role の TCP の session が核の前の前段で開く', e)
    if not r:
        return
    s = r[0]
    rows, err, closed, _ = run(s, 'select pg_catalog.pg_backend_pid()')
    pid0 = rows[0][0] if rows else None
    t0 = time.time()
    # 取引を 120 秒をまたいで開いたまま、取引の中の沈黙(60 秒)より短い間で文を流す
    rows, err, closed, _ = run(s, 'begin; create table if not exists cx_hold(id int); insert into cx_hold values (1)')
    report(err is None and not closed, '(a2) 取引を始める', err)
    ok_all, last = True, None
    while time.time() - t0 < secs:
        time.sleep(min(40, max(0.0, secs - (time.time() - t0)) + 0.1))
        rows, err, closed, _ = run(s, 'insert into cx_hold values (2); select pg_catalog.pg_backend_pid()')
        last = (round(time.time() - t0), rows, err, closed)
        if err is not None or closed or not rows or rows[0][0] != pid0:
            ok_all = False
            break
    report(ok_all, f'(a3) 取引の中で {secs} 秒(核の session の上限 120 秒を越える)文が通り、核の backend は同じ({pid0})', last)
    rows, err, closed, _ = run(s, 'commit')
    report(err is None and not closed, f'(a4) {round(time.time() - t0)} 秒の取引の commit が通る', err)
    rows, err, closed, _ = run(s, 'select count(*), pg_catalog.pg_backend_pid() from cx_hold')
    report(err is None and not closed and rows and rows[0][1] == pid0,
           f'(a5) commit の後も同じ session で次の文が通る(経った秒 {round(time.time() - t0)})', (rows, err))
    run(s, 'drop table cx_hold')
    s.close()


def listen(tcp, db, role, pw, secs, notify_cmd, pid_cmd):
    """(b) 聞き役(_dleam.hold=1 で開く)が核の 120 秒を越えて生き、通知が届き続ける"""
    r, e = login(tcp, role, pw, db)
    report(r is not None, '(b1) アプリの role の TCP の session が開く', e)
    if not r:
        return
    s = r[0]
    rows, err, closed, _ = run(s, 'listen cx')
    report(err is None and not closed, '(b2) LISTEN が通る', err)
    lpid0 = sh(pid_cmd)
    note('(b-) 聞き役の核の pid', lpid0)
    t0, sent, got, ok_all, last = time.time(), 0, [], True, None
    while time.time() - t0 < secs:
        time.sleep(20)
        sent += 1
        sh(notify_cmd.replace('@N@', str(sent)))
        # session の沈黙(60 秒)より短い間で往復(取引の外で届いた通知は往復の答えの前に並ぶ)
        rows, err, closed, notes = run(s, 'select 1')
        got += [p for c, p in notes if c == 'cx']
        last = (round(time.time() - t0), sent, len(got), err, closed)
        if err is not None or closed:
            ok_all = False
            break
    # 最後の通知が届くまで(条件が成るまで、上限 10 秒)
    end = time.time() + 10
    while ok_all and len(got) < sent and time.time() < end:
        rows, err, closed, notes = run(s, 'select 1')
        got += [p for c, p in notes if c == 'cx']
        if err is not None or closed:
            ok_all = False
    lpid1 = sh(pid_cmd)
    report(ok_all and got == [str(i) for i in range(1, sent + 1)],
           f'(b3) {round(time.time() - t0)} 秒(核の session の上限 120 秒を越える)聞き続け、{sent} 通が順に全部届く', (last, got))
    report(lpid0 != '' and lpid0 == lpid1, f'(b4) 聞き役の核の backend は同じ({lpid0} → {lpid1})', None)
    s.close()


def gucs(tcp, http, db, role, pw, gone_cmd):
    """(c) /v2・TCP の session が SET した値(placeholder の app.x を含む)が、次に借りた別の核の接続で効く"""
    for via, port in (('tcp', tcp), ('ws', http)):
        r, e = login(port, role, pw, db, via=via)
        report(r is not None, f'(c1-{via}) session が開く', e)
        if not r:
            continue
        s = r[0]
        rows, err, closed, _ = run(s, "set app.cx = 'hello'; set work_mem = '7MB'; set statement_timeout = '7s'")
        report(err is None and not closed, f'(c2-{via}) SET app.cx・work_mem・statement_timeout が通る', err)
        rows, err, closed, _ = run(s, 'select pg_catalog.pg_backend_pid(), (select backend_start from pg_catalog.pg_stat_activity '
                                      'where pid OPERATOR(pg_catalog.=) pg_catalog.pg_backend_pid())')
        pid0, start0 = (rows[0][0], rows[0][1]) if rows else (None, None)
        # 前段の池が遊ぶ接続を閉じる(pool.idle_ms)まで待つ(条件:pid0 の backend が核から消えた)
        end = time.time() + 30
        while time.time() < end and pid0 in sh(gone_cmd).split():
            time.sleep(0.2)
        gone = pid0 not in sh(gone_cmd).split()
        report(gone, f'(c3-{via}) 前の取引の核の接続({pid0})が池から閉じられた', sh(gone_cmd))
        rows, err, closed, _ = run(s, "select pg_catalog.pg_backend_pid(), pg_catalog.current_setting('app.cx', true), "
                                      "pg_catalog.current_setting('work_mem'), pg_catalog.current_setting('statement_timeout'), "
                                      "(select backend_start from pg_catalog.pg_stat_activity "
                                      "where pid OPERATOR(pg_catalog.=) pg_catalog.pg_backend_pid())")
        # 核は pid の番号を使い回すので、別の接続かどうかは (c3)(前の接続が核から消えた)で見る。backend_start は記録だけ
        note(f'(c-{via}) 前の接続 pid {pid0}・始まり {start0}、借り直した接続の答え', (rows, err))
        report(gone and err is None and rows and rows[0][1:4] == ['hello', '7MB', '7s'],
               f'(c4-{via}) 前の接続が閉じた後に借りた核の接続で app.cx・work_mem・statement_timeout が写されている', (rows, err))
        rows, err, closed, _ = run(s, "begin; set local app.cx = 'local'; select pg_catalog.current_setting('app.cx'); commit")
        rows, err, closed, _ = run(s, "select pg_catalog.current_setting('app.cx', true)")
        report(err is None and rows and rows[0][0] == 'hello', f'(c5-{via}) SET LOCAL は取引の外へ写らない', (rows, err))
        s.close()


def refused(tcp, db, ddl_role, ddl_pw, role, pw):
    """(p) engine = pg の前段:dleam.wal_rate の無い database で DDL の role の TCP の session は 0A000、アプリの role は開く"""
    r, e = login(tcp, ddl_role, ddl_pw, db)
    if r:
        r[0].close()
    report(r is None and e and e.get('C') == '0A000' and 'DDL role is not available' in e.get('M', ''),
           '(p1) engine = pg の前段で DDL の role の TCP の session は 0A000(the DDL role is not available)', e)
    r, e = login(tcp, role, pw, db)
    ok = r is not None
    if ok:
        rows, err, closed, _ = run(r[0], 'select 1')
        ok = err is None and rows == [['1']]
        r[0].close()
    report(ok, '(p2) 同じ前段でアプリの role の TCP の session は開いて文が通る(断りは DDL の role だけ)', e)


if __name__ == '__main__':
    cmd = sys.argv[1]
    if cmd == 'hold':
        hold(int(sys.argv[2]), sys.argv[3], sys.argv[4], sys.argv[5], int(sys.argv[6]))
    elif cmd == 'listen':
        listen(int(sys.argv[2]), sys.argv[3], sys.argv[4], sys.argv[5], int(sys.argv[6]), sys.argv[7], sys.argv[8])
    elif cmd == 'gucs':
        gucs(int(sys.argv[2]), int(sys.argv[3]), sys.argv[4], sys.argv[5], sys.argv[6], sys.argv[7])
    elif cmd == 'refused':
        refused(int(sys.argv[2]), sys.argv[3], sys.argv[4], sys.argv[5], sys.argv[6], sys.argv[7])
    sys.exit(1 if tcp_wire.fails else 0)
