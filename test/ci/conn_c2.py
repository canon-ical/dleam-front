"""段 conn-c2(契約 2026-12-01_09 の便 C2):3 本目の枠(DDL・dump・出口)と DDL の role の TCP の session。conn_c2.sh が
`python3 -I` で呼ぶ。出力は 1 行 1 確かめ(`ok   …` / `FAIL …`)。待ちは全部「条件が成るまで」(上限は成らなかった時に落とすため)。

  conn_c2.py third <tcp_a> <tcp_b> <http> <cluster.sh>   試し 1・2(両方の順)
  conn_c2.py hold <tcp_a> <http>                         試し 6(client の _dleam.hold は 08P01、前段は DDL の TCP にだけ付ける)
  conn_c2.py deadline <tcp_a> <inside_s> <deadline_ms>   試し 5(締め切りの内の長い取引は通り、越えれば 57014)
  conn_c2.py sync <tcp_a> <cluster.sh>                   試し 7(DDL の session の commit も、受け手を空にすると 08007)
  conn_c2.py idle <tcp_a> <in_tx_ms> <idle_ms>            試し 10(DDL の TCP の沈黙の上限は DDL の値。便 CX)
  conn_c2.py listen <tcp_a> <cluster.sh> <front-a.pid>   試し 9(TCP の口の読まない LISTEN の客。便 CX、C3 ゲート 2 の P1-7)
"""
import os
import subprocess
import sys
import threading
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from tcp_wire import login, query, read_msg, fields, http_sql, report, rss_mb  # noqa: E402
import tcp_wire  # noqa: E402

DDL = ('dleam_ddl_d1', 'ddl-pass')
EXIT = ('d1_exit', 'exit-pass')
REFUSAL = 'DDL/dump/exit'


def sql_a(cluster, sql, db='postgres'):
    return subprocess.run([cluster, 'sql', 'a', sql], env={**os.environ, 'DB': db}, capture_output=True,
                          text=True, timeout=30).stdout.strip()


def until(seconds, fn):
    """fn() が真になるまで(上限 seconds)。最後の値を返す"""
    end = time.time() + seconds
    v = fn()
    while not v and time.time() < end:
        time.sleep(0.1)
        v = fn()
    return v


def run(s, sql):
    """simple Query を 1 つ流し、(行, ErrorResponse の fields か None, FATAL か) を返す"""
    query(s, sql)
    rows, err = [], None
    while True:
        try:
            t, body = read_msg(s)
        except Exception as x:  # noqa: BLE001
            return rows, err or {'M': f'closed: {x}'}, True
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
        elif t == b'E':
            err = fields(body)
            if err.get('S') == 'FATAL' or err.get('V') == 'FATAL':
                return rows, err, True
        elif t == b'Z':
            return rows, err, False


def code(e):
    return e.get('C') if isinstance(e, dict) else None


def ddl_login(port):
    return login(port, *DDL)


def exit_login(port):
    return login(port, *EXIT, replication='database')


def http_ddl(http, sql=None):
    """/sql の DDL を含む要求(便 D2a:/sql は文の種類で接続を選ぶ。DDL の role の select は DML の接続へ行くので、DDL の文を送る)。
    sql は文の list(1 要求 = 1 取引)"""
    import json
    import urllib.request
    qs = sql or ['create table if not exists c2_ddl_probe(id int)']
    req = urllib.request.Request(f'http://127.0.0.1:{http}/sql', method='POST',
                                 data=json.dumps({'queries': [{'query': q, 'params': []} for q in qs]}).encode(),
                                 headers={'Neon-Connection-String': f'postgresql://{DDL[0]}:{DDL[1]}@127.0.0.1/d1',
                                          'Neon-Raw-Text-Output': 'true', 'Content-Type': 'application/json'})
    try:
        with urllib.request.urlopen(req, timeout=120) as r:
            return r.status, json.loads(r.read() or b'{}')
    except urllib.error.HTTPError as x:
        return x.code, json.loads(x.read() or b'{}')


def refused(res):
    """断られるはずの login:開いてしまったら閉じて(次の試しへ持ち越さない)、誤りの fields を返す"""
    r, e = res
    if r:
        r[0].close()
    return e


def busy(st):
    status, body = st
    return status == 503 and 'busy' in str(body)


def third(tcp_a, tcp_b, http, cluster):
    """便 D2b(設計 39 の (5)):テナントの DDL の接続は 1 本 {ddl, Db}(DDL の role の TCP の session・/sql の DDL を含む取引・/v2・TCP の
    DDL の接続の取引が取り合う)。出口は 3 本目の枠 Db で 2 本まで、DDL の接続と別に数える(同時に持てる)"""
    # ---- 1a. TCP の DDL が先
    r, e = ddl_login(tcp_a)
    report(e is None, '1a. DDL の role の TCP の session が開く', e)
    if not r:
        return
    s = r[0]
    rows, err, _ = run(s, "select current_user, session_user")
    report(err is None and rows and rows[0][1] == DDL[0], '1a. DDL の role の TCP の session で SQL が通る', (rows, err))
    # 便 CY(柏木 C4 ゲート 2 の P1-7・C6 の P1-3):DDL の role の TCP の session は認証の 1 本を持ち続けるが、conn_sample では
    # auth に数えず third に数える(third は DDL の接続と出口の持ち手の数)。開いた後の行で見る
    t_open = sql_a(cluster, 'select now()')
    row = until(30, lambda: sql_a(cluster, f"select auth || ' ' || third || ' ' || internal from meter.conn_sample "
                                           f"where node = 'a' and at > '{t_open}' order by at limit 1", 'dleam_meter'))
    a_t_i = [int(x) for x in row.split()] if row else None
    report(a_t_i is not None and a_t_i[0] == 0 and a_t_i[1] >= 1 and a_t_i[2] >= 1,
           '1a. 開いている間の conn_sample は auth 0・third ≥ 1・internal ≥ 1(DDL の TCP は auth に入らない)', row)
    for port in (tcp_a, tcp_b):
        e2 = refused(ddl_login(port))
        report(code(e2) == '53300' and REFUSAL in e2.get('M', ''),
               f'1a. 開いている間、2 本目の DDL の TCP の session は待って 53300(port {port})', e2)
    st = http_ddl(http)
    report(busy(st), '1a. 開いている間、/sql の DDL を含む要求は DDL の接続を待って busy(503)', st)
    st = http_ddl(http, ['select 1 as one'])
    report(st[0] == 200, '1a. 開いている間も /sql の DML だけの要求(DDL の role)は DML の接続で通る', st)
    ex, ee = exit_login(tcp_a)
    report(ex is not None, '1a. 開いている間も出口の session は開く(DDL の接続と出口は別に数える)', ee)
    if ex:
        ex[0].close()
    s.close()
    st = until(10, lambda: (lambda x: x if x[0] == 200 else None)(http_ddl(http)))
    report(st is not None, '1a. 閉じれば /sql の DDL を含む要求が通る', st)
    r2 = until(10, lambda: ddl_login(tcp_a)[0])
    report(r2 is not None, '1a. 閉じれば次の DDL の TCP の session が開く')
    if r2:
        r2[0].close()

    # ---- 1b. /sql の DDL が先(DDL を含む取引を pg_sleep で長く持たせ、走っているのを台 a で見てから)
    res = {}
    th = threading.Thread(target=lambda: res.update(st=http_ddl(http, ['create table if not exists c2_ddl_probe(id int)',
                                                                       'select pg_sleep(60)'])))
    th.start()
    seen = until(15, lambda: sql_a(cluster, "select count(*) from pg_stat_activity where usename = 'dleam_ddl_d1' "
                                            "and query like '%pg_sleep(60)%' and state = 'active'") == '1')
    report(seen, '1b. /sql の DDL を含む取引が走っている')
    e3 = refused(ddl_login(tcp_a))
    report(code(e3) == '53300' and REFUSAL in e3.get('M', ''),
           '1b. /sql の DDL を含む取引が走っている間、DDL の TCP の session は待って 53300', e3)
    r4, e4 = exit_login(tcp_a)
    report(r4 is not None, '1b. /sql の DDL を含む取引が走っている間も出口の session は開く', e4)
    if r4:
        r4[0].close()
    sql_a(cluster, "select pg_cancel_backend(pid) from pg_stat_activity where usename = 'dleam_ddl_d1' "
                   "and query like '%pg_sleep(60)%'")
    th.join(30)
    r5 = until(10, lambda: ddl_login(tcp_a)[0])
    report(r5 is not None, '1b. /sql の取引が終われば DDL の TCP の session が開く', res.get('st'))
    if r5:
        r5[0].close()

    # ---- 2a. 出口が先:2 本まで、3 本目は 53300。出口の間も DDL(TCP・/sql)は通る
    held = []
    for i in range(2):
        port = tcp_b if i == 1 else tcp_a
        r, e = until(10, lambda p=port: (lambda x: x if x[0] else None)(exit_login(p))) or (None, 'timeout')
        report(r is not None, f'2a. 出口の {i + 1} 本目が開く(port {port})', e)
        if r:
            held.append(r[0])
    e = refused(exit_login(tcp_a))
    report(code(e) == '53300' and REFUSAL in e.get('M', ''), '2a. 出口の 3 本目は 53300', e)
    r, e = ddl_login(tcp_a)
    report(r is not None, '2a. 出口が 2 本繋がっている間も DDL の TCP の session は開く', e)
    if r:
        r[0].close()
    st = until(10, lambda: (lambda x: x if x[0] == 200 else None)(http_ddl(http)))
    report(st is not None, '2a. 出口が 2 本繋がっている間も /sql の DDL を含む要求は通る', st)
    held.pop().close()
    r = until(10, lambda: (lambda x: x if x[0] else None)(exit_login(tcp_a)))
    report(r is not None, '2a. 出口が 1 本閉じれば次の出口が開く')
    if r:
        held.append(r[0][0])
    for x in held:
        x.close()

    # ---- 2b. DDL が先:DDL の session の間も出口は 2 本まで開く
    r = until(10, lambda: ddl_login(tcp_a)[0])
    if r:
        exits = []
        for i in range(2):
            x, e = until(10, lambda: (lambda y: y if y[0] else None)(exit_login(tcp_a))) or (None, 'timeout')
            report(x is not None, f'2b. DDL の session の間も出口の {i + 1} 本目が開く', e)
            if x:
                exits.append(x[0])
        e = refused(exit_login(tcp_a))
        report(code(e) == '53300' and REFUSAL in e.get('M', ''), '2b. DDL の session の間も出口の 3 本目は 53300', e)
        for x in exits:
            x.close()
        r[0].close()
    else:
        report(False, '2b. DDL の session が開く')


def hold(tcp_a, http):
    for user, pw in (DDL, ('d1', 'd1-pass')):
        _, e = login(tcp_a, user, pw, **{'_dleam.hold': '1'})
        report(code(e) == '08P01' and '_dleam.hold' in e.get('M', ''), f'6. client が startup に _dleam.hold を送れば 08P01({user})', e)
    _, e = login(http, 'd1', 'd1-pass', via='ws', **{'_dleam.hold': '1'})
    report(code(e) == '08P01', '6. /v2 でも 08P01', e)
    # 前段が付けた _dleam.hold は素の PG では placeholder として見える(核は外してゲストへ渡さない、K1)
    r, e = ddl_login(tcp_a)
    if r:
        rows, err, _ = run(r[0], "select current_setting('_dleam.hold', true), current_setting('statement_timeout')")
        report(err is None and rows and rows[0] == ['1', '85s'],
               '6. DDL の TCP の session の backend は _dleam.hold=1・statement_timeout 85s で開く', (rows, err))
        r[0].close()
    else:
        report(False, '6. DDL の TCP の session が開く', e)
    r, e = login(tcp_a, 'd1', 'd1-pass')
    if r:
        rows, err, _ = run(r[0], "select coalesce(current_setting('_dleam.hold', true), '')")
        report(err is None and rows and rows[0] == [''], '6. アプリの role の借りた接続には _dleam.hold が無い', (rows, err))
        r[0].close()
    else:
        report(False, '6. アプリの role の TCP の session が開く', e)


def deadline(tcp_a, inside_s, deadline_ms):
    r, e = ddl_login(tcp_a)
    if not r:
        report(False, '5. DDL の TCP の session が開く', e)
        return
    s = r[0]
    s.settimeout(deadline_ms / 1000 * 3 + 30)  # tcp_wire の読みの締め切り(短い)より長く待つ
    rows, err, fatal = run(s, f"begin; select pg_sleep({inside_s}); select 1; commit")
    report(err is None and not fatal,
           f'5. アプリの取引の締め切り(11 秒)を越える {inside_s} 秒の取引が DDL の TCP の締め切り({deadline_ms} ms)の内で通る', err)
    rows, err, fatal = run(s, f"begin; select pg_sleep({deadline_ms / 1000 * 3})")
    report(code(err) == '57014' and fatal and str(deadline_ms) in err.get('M', ''),
           '5. 締め切りを越える取引は FATAL 57014(締め切りの値は DDL の TCP の値)', err)
    s.close()


def sync(tcp_a, cluster):
    r, e = ddl_login(tcp_a)
    if not r:
        report(False, '7. DDL の TCP の session が開く', e)
        return
    s = r[0]
    rows, err, _ = run(s, "create table if not exists c2_sync(id int); insert into c2_sync values (1)")
    report(err is None, '7. 受け手がいる間は DDL の session の commit が通る', err)
    before = sql_a(cluster, "show synchronous_standby_names")
    try:
        sql_a(cluster, "alter system set synchronous_standby_names = ''")
        sql_a(cluster, "select pg_reload_conf()")
        until(10, lambda: sql_a(cluster, "show synchronous_standby_names") == '')
        rows, err, fatal = run(s, "insert into c2_sync values (2)")
        report(code(err) == '08007' and fatal, '7. 受け手を空にすると DDL の session の commit も FATAL 08007', err)
    finally:
        sql_a(cluster, "alter system set synchronous_standby_names = '" + before.replace("'", "''") + "'")
        sql_a(cluster, "select pg_reload_conf()")
        until(10, lambda: sql_a(cluster, "show synchronous_standby_names") == before)
    s.close()


def listen_unread(tcp_a, cluster, pidfile):
    """便 CX(柏木 C3 ゲート 2 の P1-7):TCP の口(TLS)の読まない客。A は LISTEN big の後に読まない。C は同じ channel を読み続ける。
    台の superuser で約 80MB の通知を流す間、C は全部を受け、A だけが閉じられる(54000、または送りの締め切りの切り)。
    前段の RSS の伸びは通知の総量より十分小さい"""
    (A, _), e = login(tcp_a, 'd1', 'd1-pass')
    (C, _), e2 = login(tcp_a, 'd1', 'd1-pass')
    for s in (A, C):
        _, err, _ = run(s, 'listen big')
        report(err is None, 'listen: TCP の口で LISTEN が通る', err)
    r0 = rss_mb([pidfile])[0]
    peak = [r0]
    got = {'n': 0, 'after': False, 'err': None}

    def reader():
        C.settimeout(60)
        while True:
            try:
                t, body = read_msg(C)
            except Exception as x:  # noqa: BLE001
                got['err'] = f'closed: {x}'
                return
            if t == b'A':
                ch, payload = body[4:].split(b'\0')[:2]
                if ch == b'big':
                    if payload == b'after':
                        got['after'] = True
                        return
                    got['n'] += 1
            elif t == b'E':
                got['err'] = fields(body)
                return
    th = threading.Thread(target=reader, daemon=True)
    th.start()
    per, rounds, sent = 500, 20, 0
    for _ in range(rounds):
        sql_a(cluster, "select count(pg_notify('big', g || ':' || (select string_agg(md5(random()::text || g || i), '') "
                       f"from generate_series(1, 246) i))) from generate_series({sent + 1}, {sent + per}) g", 'd1')
        sent += per
        until(30, lambda: got['n'] >= sent or got['err'])
        peak.append(rss_mb([pidfile])[0])
        if got['err']:
            break
    sql_a(cluster, "select pg_notify('big', 'after')", 'd1')
    th.join(30)
    report(got['n'] == sent and got['after'] and got['err'] is None,
           f'listen: 読んでいる C は {sent} 通を全部受け、閉じられない', (got['n'], got['after'], got['err']))
    # A を読み直す:溜まっていた分の後ろに FATAL 54000(または送りの締め切りで閉じた socket)
    A.settimeout(60)
    n_a, err_a, closed = 0, None, False
    while True:
        try:
            t, body = read_msg(A)
        except Exception:  # noqa: BLE001
            closed = True
            break
        if t == b'A':
            n_a += 1
        elif t == b'E':
            err_a = fields(body)
    print(f'     測り:送った {sent} 通、A が閉じられるまでに受けた {n_a} 通、前段 a の RSS {r0:.0f} MB → 山 {max(peak):.0f} MB',
          flush=True)
    report(closed and n_a < sent and (err_a is None or code(err_a) == '54000'),
           'listen: 読まない A だけが閉じられる(54000 か送りの締め切り)', (closed, n_a, err_a))
    grew = max(peak) - r0
    report(grew < 60, f'listen: 読まない客の間の前段の RSS の伸びは 60 MB 未満(通知の総量 約 {sent * 8 // 1000} MB)', f'grew {grew:.0f} MB')
    C.close()


def idle(tcp_a, in_tx_ms, idle_ms):
    """便 CX(鷹野の決め 12-01 22:4x):DDL の role の TCP の session の沈黙の上限は ddl.tcp_idle_in_tx_ms・tcp_session_idle_ms。
    この段は取引の中 in_tx_ms(アプリの 5 秒より長く)・取引の外 idle_ms(アプリの 60 秒より短く)に置き、どちらも DDL の値で
    閉じることを、FATAL が届くまで待って(条件)、届いた時刻で見る"""
    for what, sql, want, ms in (('取引の中', 'begin', '25P03', in_tx_ms), ('取引の外', 'select 1', '57P05', idle_ms)):
        r, e = ddl_login(tcp_a)
        if not r:
            report(False, f'10. DDL の TCP の session が開く({what})', e)
            continue
        s = r[0]
        rows, err, fatal = run(s, sql)
        t0 = time.time()
        s.settimeout(ms / 1000 * 3 + 10)
        err = None
        try:
            while True:
                t, body = read_msg(s)
                if t == b'E':
                    err = fields(body)
                    break
        except Exception as x:  # noqa: BLE001
            err = {'M': f'closed: {x}'}
        el = time.time() - t0
        report(code(err) == want and ms / 1000 - 0.5 <= el <= ms / 1000 + 5,
               f'10. DDL の TCP の session の{what}の沈黙は DDL の値({ms} ms)で {want}(閉じるまで {el:.1f} 秒)', err)
        s.close()


if __name__ == '__main__':
    cmd = sys.argv[1]
    if cmd == 'third':
        third(int(sys.argv[2]), int(sys.argv[3]), int(sys.argv[4]), sys.argv[5])
    elif cmd == 'hold':
        hold(int(sys.argv[2]), int(sys.argv[3]))
    elif cmd == 'deadline':
        deadline(int(sys.argv[2]), float(sys.argv[3]), int(sys.argv[4]))
    elif cmd == 'sync':
        sync(int(sys.argv[2]), sys.argv[3])
    elif cmd == 'idle':
        idle(int(sys.argv[2]), int(sys.argv[3]), int(sys.argv[4]))
    elif cmd == 'listen':
        listen_unread(int(sys.argv[2]), sys.argv[3], sys.argv[4])
    sys.exit(1 if tcp_wire.fails else 0)
