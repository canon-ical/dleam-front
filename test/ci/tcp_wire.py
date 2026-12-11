"""段 tcp の生の wire の確かめ(便 dleam-f1-front-tcp r2)。tcp.sh が `python3 -I` で呼ぶ。

libpq は接続の失敗の SQLSTATE を出さないので、ErrorResponse の `C` を直に見る形と、libpq では作れない形
(読まない client・SSLRequest に平文を重ねる・ALPN の無い direct・TLS の上の CancelRequest)をここで流す。
出力は 1 行 1 確かめ(`ok   …` / `FAIL …`)。tcp.sh が FAIL を数える。

  tcp_wire.py checks <port>                     TLS の前の断り・replication の値の揺れ・database と role の組・cancel
  tcp_wire.py unread <port> <limit_mb> <pidfile...>
                                                読まない client の間の前段の RSS(pidfile は cluster.sh の
                                                front-<a|b>.pid = setsid の session id)。伸びが limit_mb 未満
  tcp_wire.py stuck <port> <seconds> <cluster.sh>
                                                読まない client の session を、前段が送りの締め切り(tcp.send_timeout_ms)
                                                で閉じる(client が socket を開けたまま、台 a の backend が居なくなる)
  tcp_wire.py exit_sql <tcp_port> <http_port>   出口の role(d1_exit)の普通の接続(TCP の口の SQL・/v2・HTTP の /sql)は
                                                認証の前に 28000(便 dleam-x1c-front-exit)
  tcp_wire.py exit_cap <tcp_a> <tcp_b> <http_port> <limit>
                                                replication の session の別の枠:出口の role の limit 本が開いている間に
                                                所有 role の /v2 の session が待たずに開き、limit + 1 本目は待たずに 53300
  tcp_wire.py exit_node <tcp_a> <tcp_b> <limit>   台ごとの replication の上限(limits.repl_node_sessions、r2 P1-3):password を
                                                送らない replication の startup が limit 本ある間、limit + 1 本目は認証の
                                                前に 53300(前段 a・b の口)。1 本閉じれば次は認証まで進む
  tcp_wire.py exit_idle <tcp_a> <idle_s> <cluster.sh>
                                                流していない replication の session の沈黙(limits.repl_idle_ms、r2 P1-2):
                                                SIGSTOP した client 3 本(認証の後・命令の後・message の送りかけ)が
                                                idle_s の後に閉じ、枠と walsender を返す。流している session は残る
  tcp_wire.py keepalive <tcp_a> <idle_s>        前段の TCP の口の client の socket に keepalive の時計(ss -o)
  tcp_wire.py hold <port> <auth|cmd|partial|stream> <application_name>
                                                (exit_idle の子)出口の role の replication の session を開いて眠る
  tcp_wire.py exit_unread <copy|stream> <port> <seconds> <cluster.sh>
                                                読まない出口の client(初期の写しの COPY・流し)を前段が送りの締め切りで
                                                閉じ、台 a の walsender が pg_stat_replication から消える
"""
import base64
import json
import os
import socket
import ssl
import struct
import subprocess
import sys
import signal
import time
import urllib.error
import urllib.request

HOST = '127.0.0.1'
fails = 0


def report(ok, name, detail=''):
    global fails
    if ok:
        print(f'ok   {name}', flush=True)
    else:
        fails += 1
        print(f'FAIL {name}' + (f' ({detail})' if detail else ''), flush=True)


def startup(params):
    """params は dict か (key, value) の list(同じ項を 2 度置く形)"""
    items = params.items() if isinstance(params, dict) else params
    body = struct.pack('!I', 196608) + b''.join(k.encode() + b'\0' + v.encode() + b'\0' for k, v in items) + b'\0'
    return struct.pack('!I', len(body) + 4) + body


def ctx(alpn=True):
    c = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    c.check_hostname = False
    c.verify_mode = ssl.CERT_NONE
    if alpn:
        c.set_alpn_protocols(['postgresql'])
    return c


def plain(port):
    s = socket.create_connection((HOST, port), timeout=10)
    s.settimeout(10)
    return s


def tls(port, alpn=True):
    """SSLRequest → `S` → TLS"""
    s = plain(port)
    s.sendall(struct.pack('!II', 8, 80877103))
    if s.recv(1) != b'S':
        raise RuntimeError('no S')
    t = ctx(alpn).wrap_socket(s)
    t.settimeout(10)
    return t


def read_exact(s, n):
    buf = b''
    while len(buf) < n:
        b = s.recv(n - len(buf))
        if not b:
            raise EOFError
        buf += b
    return buf


def read_msg(s):
    t = read_exact(s, 1)
    (n,) = struct.unpack('!I', read_exact(s, 4))
    return t, read_exact(s, n - 4)


def fields(body):
    return {p[:1].decode(): p[1:].decode(errors='replace') for p in body.split(b'\0') if p}


def first_error(s):
    """ErrorResponse が来るまで読む。来れば fields、来なければ None"""
    try:
        while True:
            t, body = read_msg(s)
            if t == b'E':
                return fields(body)
    except (EOFError, OSError):
        return None


class WS:
    """/v2 の WebSocket(平文の HTTP の口)。socket と同じ sendall / recv / close で Postgres の message を運ぶ"""

    def __init__(self, port):
        s = plain(port)
        key = base64.b64encode(os.urandom(16)).decode()
        s.sendall((f'GET /v2 HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n'
                   f'Sec-WebSocket-Key: {key}\r\nSec-WebSocket-Version: 13\r\n\r\n').encode())
        head = b''
        while b'\r\n\r\n' not in head:
            b = s.recv(1)
            if not b:
                raise EOFError
            head += b
        if b' 101 ' not in head.split(b'\r\n', 1)[0]:
            raise RuntimeError(head[:200])
        self.s, self.buf = s, b''

    def sendall(self, data):
        mask = os.urandom(4)
        n = len(data)
        if n < 126:
            hdr = bytes([0x82, 0x80 | n])
        elif n < 65536:
            hdr = bytes([0x82, 0x80 | 126]) + struct.pack('!H', n)
        else:
            hdr = bytes([0x82, 0x80 | 127]) + struct.pack('!Q', n)
        self.s.sendall(hdr + mask + bytes(b ^ mask[i % 4] for i, b in enumerate(data)))

    def recv(self, n):
        while not self.buf:
            try:
                h = read_exact(self.s, 2)
            except (EOFError, OSError):
                return b''
            ln = h[1] & 0x7f
            if ln == 126:
                (ln,) = struct.unpack('!H', read_exact(self.s, 2))
            elif ln == 127:
                (ln,) = struct.unpack('!Q', read_exact(self.s, 8))
            payload = read_exact(self.s, ln)
            op = h[0] & 0x0f
            if op == 8:
                return b''
            if op in (0, 1, 2):
                self.buf += payload
        out, self.buf = self.buf[:n], self.buf[n:]
        return out

    def close(self):
        self.s.close()


def login(port, user, password, db='d1', via='tls', **extra):
    """TLS(via='ws' なら /v2)で startup と password。((s, (pid, key)), None) か (None, ErrorResponse の fields)"""
    s = WS(port) if via == 'ws' else tls(port)
    s.sendall(startup({'user': user, 'database': db, **extra}))
    key = None
    while True:
        t, body = read_msg(s)
        if t == b'R':
            (n,) = struct.unpack('!I', body[:4])
            if n == 3:
                pw = password.encode() + b'\0'
                s.sendall(b'p' + struct.pack('!I', len(pw) + 4) + pw)
        elif t == b'K':
            key = struct.unpack('!II', body[:8])
        elif t == b'E':
            s.close()
            return None, fields(body)
        elif t == b'Z':
            return (s, key), None


def query(s, sql):
    q = sql.encode() + b'\0'
    s.sendall(b'Q' + struct.pack('!I', len(q) + 4) + q)


def checks(port):
    # ---- TLS の前の断り(code で)
    s = plain(port)
    s.sendall(startup({'user': 'd1', 'database': 'd1'}))
    e = first_error(s)
    report(e is not None and e.get('C') == '28000', 'TLS の無い startup は ErrorResponse C=28000', e)
    s.close()

    s = plain(port)
    s.sendall(struct.pack('!II', 8, 80877104))
    n = s.recv(1)
    s.sendall(struct.pack('!II', 8, 80877104))
    e = first_error(s)
    report(n == b'N' and e is not None and e.get('C') == '08P01', '2 度目の GSSENCRequest は C=08P01', (n, e))
    s.close()

    # ---- SSLRequest に平文の startup を重ねる(CVE-2021-23214 の型):重ねた byte は TLS の record として読まれ、
    # 平文の認証の要求(R)も ErrorResponse(E)も返らない
    s = plain(port)
    s.sendall(struct.pack('!II', 8, 80877103) + startup({'user': 'd1', 'database': 'd1'}))
    first = s.recv(1)
    rest = b''
    try:
        while True:
            b = s.recv(4096)
            if not b:
                break
            rest += b
    except OSError:
        pass
    report(first == b'S' and rest[:1] not in (b'R', b'E'), 'SSLRequest に重ねた平文の startup は平文として読まれない',
           (first, rest[:16]))
    s.close()

    # ---- ALPN の無い direct の TLS:認証の要求まで進まない
    got = b''
    try:
        t = ctx(alpn=False).wrap_socket(plain(port))
        t.settimeout(10)
        t.sendall(startup({'user': 'd1', 'database': 'd1'}))
        got = t.recv(1)
    except (OSError, ssl.SSLError):
        pass
    report(got == b'', 'ALPN の無い direct の TLS は認証の要求まで進まない', got)

    # ---- replication の値の揺れ(出口の role):全部 C=08P01
    for v in ['Database', 'DATABASE', ' database', 'database ', 't', 'ON', 'tru', '']:
        _, e = login(port, 'd1_exit', 'exit-pass', replication=v)
        report(e is not None and e.get('C') == '08P01' and 'only logical' in e.get('M', ''),
               f'replication={v!r} は C=08P01', e)
    _, e = login(port, 'd1_exit', 'exit-pass', replication='database')
    report(e is None, "replication='database' は出口の role で通る", e)

    # ---- 出口の role と database の組(P1-3):d1_exit で d2(CONNECT はある)の replication は前段が断る
    _, e = login(port, 'd1_exit', 'exit-pass', db='d2', replication='database')
    report(e is not None and e.get('C') == '08P01' and 'exit role' in e.get('M', ''),
           'd1_exit で database d2 の replication は C=08P01', e)
    _, e = login(port, 'd2_exit', 'exit2-pass', db='d1', replication='database')
    report(e is not None and e.get('C') == '08P01', 'd2_exit で database d1 の replication は C=08P01', e)

    # ---- TCP の口の CancelRequest(TLS 無し・TLS あり)
    for how in ['plain', 'tls']:
        (s, key), e = login(port, 'd1', 'd1-pass')
        query(s, 'select pg_sleep(20)')
        time.sleep(1)
        packet = struct.pack('!IIII', 16, 80877102, key[0], key[1])
        c = plain(port) if how == 'plain' else tls(port)
        c.sendall(packet)
        t0 = time.time()
        e = first_error(s)
        report(e is not None and e.get('C') == '57014' and time.time() - t0 < 10,
               f'TCP の口の CancelRequest({how})で走っている文が 57014', e)
        c.close()
        s.close()


def rss_mb(pidfiles):
    """前段ごとの BEAM の RSS(setsid の session の中で一番大きいもの)"""
    out = []
    for f in pidfiles:
        sid = open(f).read().strip()
        r = subprocess.run(['ps', '-o', 'rss=', '--sid', sid], capture_output=True, text=True).stdout.split()
        out.append(max(int(x) for x in r) / 1024 if r else 0)
    return out


def unread(port, limit_mb, pidfiles):
    names = [f.rsplit('/', 1)[-1].removesuffix('.pid') for f in pidfiles]
    r0 = rss_mb(pidfiles)
    (s, _), e = login(port, 'd1', 'd1-pass')
    # 約 2GB の応答。client は読まない(TLS の socket の受けの窓が埋まれば、前段の送りが止まる)
    query(s, "select repeat('x', 1000) from generate_series(1, 2000000)")
    peak = list(r0)
    for _ in range(24):
        time.sleep(0.5)
        now = rss_mb(pidfiles)
        peak = [max(a, b) for a, b in zip(peak, now)]
        if any(p - a > 600 for p, a in zip(peak, r0)):
            break  # 直す前の前段で母艦のメモリを食い尽くさないよう、ここで止める
    s.close()
    time.sleep(1)
    for n, a, p in zip(names, r0, peak):
        print(f'     {n} RSS {a:.0f} MB → peak {p:.0f} MB while the client does not read (port {port})', flush=True)
    grew = max(p - a for p, a in zip(peak, r0))
    report(grew < limit_mb, f'読まない client の間の前段の RSS の伸びは {limit_mb} MB 未満(port {port})',
           f'grew {grew:.0f} MB')


def stuck(port, seconds, cluster):
    name = f'dleam-stuck-{port}'
    (s, _), e = login(port, 'd1', 'd1-pass', application_name=name)
    query(s, "select repeat('x', 1000) from generate_series(1, 2000000)")
    time.sleep(seconds)
    # client はまだ読まず、socket も開けたまま。前段が送りの締め切りで session を閉じていれば、台の backend も居ない
    # (締め切りが無ければ、前段は送りで止まったまま backend を持ち続ける)
    sql = f"select count(*) from pg_stat_activity where application_name = '{name}'"
    n = subprocess.run([cluster, 'sql', 'a', sql], capture_output=True, text=True).stdout.strip()
    report(n == '0', f'読まない client の session は送りの締め切りで閉じる(port {port}、{seconds} 秒、client は開けたまま)',
           f'backends {n!r}')
    s.close()


def pre_auth_error(s):
    """startup だけ送った後の最初の message。認証の要求(R)より前の ErrorResponse なら fields、それ以外は ('R' など, …)"""
    try:
        t, body = read_msg(s)
    except (EOFError, OSError) as x:
        return ('closed', repr(x))
    return fields(body) if t == b'E' else (t, body[:16])


def http_sql(port, user, password, db='d1', conn=None):
    req = urllib.request.Request(f'http://127.0.0.1:{port}/sql', method='POST',
                                 data=json.dumps({'query': 'select 1 as one', 'params': []}).encode(),
                                 headers={'Neon-Connection-String': conn or f'postgresql://{user}:{password}@127.0.0.1/{db}',
                                          'Neon-Raw-Text-Output': 'true', 'Content-Type': 'application/json'})
    try:
        with urllib.request.urlopen(req, timeout=15) as r:
            return r.status, json.loads(r.read() or b'{}')
    except urllib.error.HTTPError as x:
        return x.code, json.loads(x.read() or b'{}')


def exit_sql(tcp, http):
    want = 'exit role is for logical replication only'
    # TCP の口の SQL の session:startup だけで 28000(password を求めない)。password を続けて送る形でも 28000
    s = tls(tcp)
    s.sendall(startup({'user': 'd1_exit', 'database': 'd1'}))
    e = pre_auth_error(s)
    report(isinstance(e, dict) and e.get('C') == '28000' and want in e.get('M', ''),
           'TCP の口:出口の role の SQL の session は認証の前に C=28000', e)
    s.close()
    _, e = login(tcp, 'd1_exit', 'exit-pass')
    report(e is not None and e.get('C') == '28000', 'TCP の口:出口の role の SQL の session(正しい password)は C=28000', e)
    _, e = login(tcp, 'D1_EXIT', 'exit-pass')
    report(e is not None and e.get('C') == '28000', 'TCP の口:出口の role の大文字の変種も C=28000', e)
    # /v2
    s = WS(http)
    s.sendall(startup({'user': 'd1_exit', 'database': 'd1'}))
    e = pre_auth_error(s)
    report(isinstance(e, dict) and e.get('C') == '28000' and want in e.get('M', ''),
           '/v2:出口の role の session は認証の前に C=28000', e)
    s.close()
    _, e = login(http, 'd1_exit', 'exit-pass', via='ws')
    report(e is not None and e.get('C') == '28000', '/v2:出口の role の session(正しい password)は C=28000', e)
    # HTTP の /sql
    st, body = http_sql(http, 'd1_exit', 'exit-pass')
    report(st == 400 and body.get('code') == '28000' and want in body.get('message', ''),
           'HTTP の /sql:出口の role は 400 / 28000', (st, body))
    # 対照:所有 role は 3 つの口とも通る
    (s, _), e = login(tcp, 'd1', 'd1-pass')
    report(e is None, 'TCP の口:所有 role の SQL の session は通る', e)
    s.close()
    r, e = login(http, 'd1', 'd1-pass', via='ws')
    report(e is None, '/v2:所有 role の session は通る', e)
    if r:
        r[0].close()
    st, body = http_sql(http, 'd1', 'd1-pass')
    report(st == 200 and len(body.get('rows', [])) == 1, 'HTTP の /sql:所有 role は通る', (st, body))
    exit_sql_other(tcp, http, want)
    exit_sql_bypass(tcp, http, want)


def exit_cap(tcp_a, tcp_b, http, limit):
    held = []
    # 回された session(standby の台の前段 b の口)も primary の台の前段 a が数える
    for i in range(limit):
        port = tcp_b if i == limit - 1 else tcp_a
        r, e = login(port, 'd1_exit', 'exit-pass', replication='database', application_name=f'dleam-x1c-cap-{i}')
        report(e is None, f'出口の role の replication の {i + 1} 本目が開く(port {port})', e)
        if r:
            held.append(r[0])
    # replication の session が枠(limit)まで開いている間に、所有 role の /v2 の session がテナントの枠(3)まで待たずに開く
    t0 = time.time()
    ws_held, errs = [], []
    for _ in range(3):
        r, e = login(http, 'd1', 'd1-pass', via='ws')
        if r:
            ws_held.append(r[0])
        else:
            errs.append(e)
    took = time.time() - t0
    report(len(ws_held) == 3 and took < 1.5,
           f'replication の {limit} 本が開いている間に所有 role の /v2 の session 3 本が待たずに開く', (errs, f'{took:.1f} s'))
    for port in (tcp_a, tcp_b):
        t0 = time.time()
        r, e = login(port, 'd1_exit', 'exit-pass', replication='database')
        took = time.time() - t0
        # 便 C2:出口は 3 本目の枠(dleam_third)。空きを queue_wait_ms 待ってから 53300
        report(e is not None and e.get('C') == '53300' and 'DDL/dump/exit' in e.get('M', ''),
               f'replication の {limit + 1} 本目は C=53300(3 本目の枠、port {port})', (e, f'{took:.1f} s'))
        if r:
            r[0].close()
    # 1 本閉じれば枠が返る
    held.pop().close()
    e = None
    for _ in range(25):
        time.sleep(0.2)
        r, e = login(tcp_a, 'd1_exit', 'exit-pass', replication='database')
        if r:
            held.append(r[0])
            break
    report(e is None, '1 本閉じれば replication の次の 1 本が開く', e)
    for s in held + ws_held:
        s.close()


def is_28000(e, want):
    return isinstance(e, dict) and e.get('C') == '28000' and want in e.get('M', '')


def exit_sql_other(tcp, http, want):
    """他の database の出口の role(r2 P1-1、鷹野の決め):台は d2_exit に d1 の CONNECT を、d1_exit に d2 の CONNECT を
    渡してある(所有 role が GRANT した形)ので、PG は通す。前段が名で断る"""
    for role, pw, db in (('d2_exit', 'exit2-pass', 'd1'), ('d1_exit', 'exit-pass', 'd2')):
        s = tls(tcp)
        s.sendall(startup({'user': role, 'database': db}))
        e = pre_auth_error(s)
        s.close()
        report(is_28000(e, want), f'TCP の口:他の database の出口の role({role} で {db})は認証の前に C=28000', e)
        _, e = login(tcp, role, pw, db=db)
        report(is_28000(e, want), f'TCP の口:{role} で {db}(正しい password)も C=28000', e)
        _, e = login(http, role, pw, db=db, via='ws')
        report(is_28000(e, want), f'/v2:{role} で {db}(正しい password)は C=28000', e)
        st, body = http_sql(http, role, pw, db=db)
        report(st == 400 and body.get('code') == '28000' and want in body.get('message', ''),
               f'HTTP の /sql:{role} で {db} は 400 / 28000', (st, body))


def exit_sql_bypass(tcp, http, want):
    """断りのすり抜けの形(r2 P1-4)。replication の値の揺れは普通の session に落ちない(前段は項が在れば replication と
    して見て、論理でなければ 08P01)。二重の項は後の項が勝つ(PG と同じ向き)"""
    pw = 'exit-pass'
    for v in ('', '0', 'false', 'off'):
        _, e = login(tcp, 'd1_exit', pw, replication=v)
        report(e is not None and e.get('C') == '08P01', f'TCP の口:出口の role の replication={v!r} は C=08P01', e)
        _, e = login(http, 'd1_exit', pw, via='ws', replication=v)
        report(e is not None and e.get('C') == '08P01', f'/v2:出口の role の replication={v!r} は C=08P01', e)
    # 二重:database → false は後の false が勝って 08P01
    s = tls(tcp)
    s.sendall(startup([('user', 'd1_exit'), ('database', 'd1'), ('replication', 'database'), ('replication', 'false')]))
    e = pre_auth_error(s)
    s.close()
    report(isinstance(e, dict) and e.get('C') == '08P01', 'TCP の口:replication を二重(database → false)は C=08P01', e)
    # 二重:false → database は replication の session(walsender。IDENTIFY_SYSTEM が行を返す)
    s = tls(tcp)
    s.sendall(startup([('user', 'd1_exit'), ('database', 'd1'), ('replication', 'false'), ('replication', 'database'),
                       ('application_name', 'dleam-x1c-dup')]))
    e, ident = None, None
    try:
        while True:
            t, body = read_msg(s)
            if t == b'R' and struct.unpack('!I', body[:4])[0] == 3:
                p = pw.encode() + b'\0'
                s.sendall(b'p' + struct.pack('!I', len(p) + 4) + p)
            elif t == b'E':
                e = fields(body)
                break
            elif t == b'Z' and ident is None:
                query(s, 'IDENTIFY_SYSTEM')
                ident = 'sent'
            elif t == b'D':
                ident = 'row'
            elif t == b'Z':
                break
    except (EOFError, OSError) as x:
        e = repr(x)
    s.close()
    report(e is None and ident == 'row', 'TCP の口:replication を二重(false → database)は replication の session', (e, ident))
    # 二重の user・database:後の項で判定する
    s = tls(tcp)
    s.sendall(startup([('user', 'd1'), ('user', 'd1_exit'), ('database', 'd1')]))
    e = pre_auth_error(s)
    s.close()
    report(is_28000(e, want), 'TCP の口:user を二重(d1 → d1_exit)は C=28000', e)
    s = tls(tcp)
    s.sendall(startup([('user', 'd2_exit'), ('database', 'd2'), ('database', 'd1')]))
    e = pre_auth_error(s)
    s.close()
    report(is_28000(e, want), 'TCP の口:database を二重(d2 → d1)で d2_exit は C=28000', e)
    # HTTP の接続文字列の percent-encode と query の項
    for name, conn in (('role の %5F', f'postgresql://d1%5Fexit:{pw}@127.0.0.1/d1'),
                       ('role を全部 percent-encode', f'postgresql://%64%31%5F%65%78%69%74:{pw}@127.0.0.1/d1'),
                       ('他の database の出口の role の %5f と database の %64',
                        'postgresql://d2%5fexit:exit2-pass@127.0.0.1/%641'),
                       ('?replication=database', f'postgresql://d1_exit:{pw}@127.0.0.1/d1?replication=database'),
                       ('?options=-c%20replication%3Ddatabase',
                        f'postgresql://d1_exit:{pw}@127.0.0.1/d1?options=-c%20replication%3Ddatabase')):
        st, body = http_sql(http, None, None, conn=conn)
        report(st == 400 and body.get('code') == '28000' and want in body.get('message', ''),
               f'HTTP の /sql:{name} は 400 / 28000', (st, body))


def exit_node(tcp_a, tcp_b, limit):
    """password を送らない replication の startup で台の席を数える(r2 P1-3)。出口の role の名の形なら role が在るかに
    依らず前段は認証を求める(R 3)ので、相手は password を持たなくてよい"""
    held = []
    for i in range(limit):
        port = tcp_b if i == limit - 1 else tcp_a
        role, db = (('d1_exit', 'd1'), ('d2_exit', 'd2'), ('nobody_exit', 'nobody'))[i % 3]
        s = tls(port)
        s.sendall(startup({'user': role, 'database': db, 'replication': 'database'}))
        e = pre_auth_error(s)
        ok = isinstance(e, tuple) and e[0] == b'R' and struct.unpack('!I', e[1][:4])[0] == 3
        report(ok, f'replication の startup の {i + 1} 本目は認証まで進む({role} / {db}、port {port})', e)
        held.append(s)
    for port in (tcp_a, tcp_b):
        t0 = time.time()
        s = tls(port)
        s.sendall(startup({'user': 'd1_exit', 'database': 'd1', 'replication': 'database'}))
        e = pre_auth_error(s)
        took = time.time() - t0
        s.close()
        report(isinstance(e, dict) and e.get('C') == '53300' and 'repl_node_sessions' in e.get('M', '') and took < 1.5,
               f'replication の {limit + 1} 本目は認証の前に C=53300(port {port})', (e, f'{took:.1f} s'))
    # 普通の SQL の session は台の replication の枠に数えない
    r, e = login(tcp_a, 'd1', 'd1-pass')
    report(e is None, '台の replication の枠が埋まっている間も所有 role の SQL の session は開く', e)
    if r:
        r[0].close()
    held.pop(0).close()
    e = None
    for _ in range(25):
        time.sleep(0.2)
        s = tls(tcp_a)
        s.sendall(startup({'user': 'd1_exit', 'database': 'd1', 'replication': 'database'}))
        e = pre_auth_error(s)
        s.close()
        if isinstance(e, tuple) and e[0] == b'R':
            break
    report(isinstance(e, tuple) and e[0] == b'R', '1 本閉じれば次の replication の startup は認証まで進む', e)
    for s in held:
        s.close()


def hold(port, mode, name):
    """exit_idle の子。出口の role の replication の session を開いて ready を出し、眠る(親が SIGSTOP する)"""
    r, e = login(port, 'd1_exit', 'exit-pass', replication='database', application_name=name)
    s = r[0] if r else None
    if e is not None:
        pass
    elif mode == 'cmd':
        query(s, 'IDENTIFY_SYSTEM')
        e = until_ready(s)
    elif mode == 'partial':
        s.sendall(b'Q\0\0')  # message の頭の 3 byte だけ
    elif mode == 'stream':
        slot = name.replace('-', '_')
        query(s, f'CREATE_REPLICATION_SLOT "{slot}" TEMPORARY LOGICAL pgoutput')
        e = until_ready(s)
        query(s, f"START_REPLICATION SLOT \"{slot}\" LOGICAL 0/0 (proto_version '4', publication_names 'p')")
        e = e or until_ready(s)
    print('ready' if e is None else f'error {e}', flush=True)
    time.sleep(600)


def backends(cluster, prefix):
    sql = f"select count(*) from pg_stat_activity where application_name like '{prefix}%'"
    return subprocess.run([cluster, 'sql', 'a', sql], capture_output=True, text=True).stdout.strip()


def exit_idle(tcp, idle_s, cluster):
    me = os.path.abspath(__file__)
    kids = []

    def spawn(mode, name):
        p = subprocess.Popen([sys.executable, '-I', me, 'hold', str(tcp), mode, name], stdout=subprocess.PIPE, text=True)
        kids.append(p)
        return p, p.stdout.readline().strip()

    try:
        t0 = time.time()
        for mode in ('auth', 'cmd', 'partial'):
            p, line = spawn(mode, f'dleam-x1c-idle-{mode}')
            report(line == 'ready', f'流していない replication の session を開く({mode})', line)
            os.kill(p.pid, signal.SIGSTOP)
        n = backends(cluster, 'dleam-x1c-idle-')
        report(n == '3', '止めた client の walsender が 3 本', n)
        _, e = login(tcp, 'd1_exit', 'exit-pass', replication='database')
        report(e is not None and e.get('C') == '53300', '止めた client が枠(3)を握る間、4 本目は C=53300', e)
        time.sleep(max(0, idle_s + 3 - (time.time() - t0)))
        n = backends(cluster, 'dleam-x1c-idle-')
        report(n == '0', f'止めた client(認証の後・命令の後・送りかけ)は沈黙 {idle_s} 秒の後に閉じ、walsender が残らない', n)
        # 前段の session のプロセスが終わるまで(backend を閉じた後に、止めた client の TLS を閉じる)待つ
        t1 = time.time()
        for _ in range(50):
            r, e = login(tcp, 'd1_exit', 'exit-pass', replication='database')
            if r:
                r[0].close()
                break
            time.sleep(0.2)
        report(e is None, '止めた client の枠が返り、次の replication の session が開く', (e, f'{time.time() - t1:.1f} s'))
        print(f'note 枠が返るまで {time.time() - t1:.1f} 秒(walsender が 0 本になった後から)', flush=True)
        # 流している session は沈黙の時計の外(止めても wal_sender_timeout までは残る)
        p, line = spawn('stream', 'dleam-x1c-idle-stream')
        os.kill(p.pid, signal.SIGSTOP)
        time.sleep(idle_s + 3)
        n = backends(cluster, 'dleam-x1c-idle-stream')
        report(line == 'ready' and n == '1', f'流している session は止めても沈黙 {idle_s} 秒では閉じない', (line, n))
    finally:
        for p in kids:
            p.kill()
            p.wait()


def keepalive(tcp, idle_s):
    """前段の TCP の口が accept した socket に keepalive の時計(ss の timer:(keepalive,…))。値は tcp.keepalive_idle_s"""
    (s, _), e = login(tcp, 'd1_exit', 'exit-pass', replication='database')
    time.sleep(0.5)
    out = subprocess.run(['ss', '-tnoH', 'state', 'established', f'( sport = :{tcp} )'],
                         capture_output=True, text=True).stdout
    secs = []
    for part in out.split('timer:(keepalive,')[1:]:
        v = part.split(',')[0]
        if v.endswith('ms'):
            secs.append(float(v[:-2]) / 1000)
        elif v.endswith('sec'):
            secs.append(float(v[:-3]))
    report(e is None and secs and max(secs) <= idle_s,
           f'TCP の口の client の socket に keepalive(idle {idle_s} 秒)', out.strip()[:300])
    s.close()


def walsenders(cluster, name):
    sql = (f"select (select count(*) from pg_stat_replication where application_name = '{name}') || '|' || "
           f"(select count(*) from pg_stat_activity where backend_type = 'walsender' and application_name = '{name}')")
    return subprocess.run([cluster, 'sql', 'a', sql], capture_output=True, text=True).stdout.strip()


def until_ready(s):
    """ReadyForQuery か CopyBothResponse まで読む。ErrorResponse なら fields"""
    while True:
        t, body = read_msg(s)
        if t == b'E':
            return fields(body)
        if t in (b'Z', b'W'):
            return None


def exit_unread(mode, port, seconds, cluster):
    name = f'dleam-x1c-unread-{mode}-{port}'
    (s, _), e = login(port, 'd1_exit', 'exit-pass', replication='database', application_name=name)
    if mode == 'copy':
        # 初期の写し(tablesync の COPY … TO STDOUT と同じ形)。client は読まない
        query(s, 'COPY public.big TO STDOUT')
        time.sleep(1)
        before = walsenders(cluster, name)
    else:
        slot = f'x1c_unread_{port}'
        query(s, f'CREATE_REPLICATION_SLOT "{slot}" TEMPORARY LOGICAL pgoutput')
        e = until_ready(s)
        query(s, f"START_REPLICATION SLOT \"{slot}\" LOGICAL 0/0 (proto_version '4', publication_names 'pbig')")
        e = e or until_ready(s)
        before = walsenders(cluster, name)
        # 流しの間に WAL を出す(約 100MB。client は読まない)
        subprocess.run([cluster, 'sql', 'a', "insert into big select i, repeat('y', 1000) from generate_series(1, 100000) i"],
                       env={**os.environ, 'DB': 'd1'}, capture_output=True)
    time.sleep(seconds)
    # client は読まず、socket も開けたまま。前段が送りの締め切りで閉じれば台の walsender も居ない(wal_sender_timeout の
    # 既定 60 秒より前に見る)
    after = walsenders(cluster, name)
    report(e is None and before == '1|1' and after == '0|0',
           f'読まない出口の client({mode})は送りの締め切りで閉じ、walsender が残らない(port {port}、{seconds} 秒)',
           f'error {e}, walsenders before {before!r} after {after!r}')
    s.close()


if __name__ == '__main__':
    cmd = sys.argv[1]
    if cmd == 'exit_unread':
        exit_unread(sys.argv[2], int(sys.argv[3]), float(sys.argv[4]), sys.argv[5])
        sys.exit(1 if fails else 0)
    if cmd == 'hold':
        hold(int(sys.argv[2]), sys.argv[3], sys.argv[4])
        sys.exit(0)
    port = int(sys.argv[2])
    if cmd == 'checks':
        checks(port)
    elif cmd == 'unread':
        unread(port, float(sys.argv[3]), sys.argv[4:])
    elif cmd == 'stuck':
        stuck(port, float(sys.argv[3]), sys.argv[4])
    elif cmd == 'exit_sql':
        exit_sql(port, int(sys.argv[3]))
    elif cmd == 'exit_cap':
        exit_cap(port, int(sys.argv[3]), int(sys.argv[4]), int(sys.argv[5]))
    elif cmd == 'exit_node':
        exit_node(port, int(sys.argv[3]), int(sys.argv[4]))
    elif cmd == 'exit_idle':
        exit_idle(port, float(sys.argv[3]), sys.argv[4])
    elif cmd == 'keepalive':
        keepalive(port, float(sys.argv[3]))
    sys.exit(1 if fails else 0)
