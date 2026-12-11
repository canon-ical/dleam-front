"""便 CZ(契約 2026-12-01_09):C9 の「1 本の認証で核に流れる問いが 2 つ以下」を本物の核の上で見る。cx-core-box.sh の段 q が
台で `python3 -I` で呼ぶ。核の log は文を出さない(素の台の ws_c9.mjs は log_statement = all の a.log を読む)ので、前段と核の
間に wire の中継を 1 つ挟み、前段が核へ送った Query('Q')・Parse('P')を接続ごとに記録して数える。

  cz_core.py proxy <listen_port> <upstream_port> <log>      中継(前段 → 核)。接続ごとに startup の user・database と
                                                            Q・P の字を 1 行ずつ記録。SSLRequest・GSSENCRequest が来たら
                                                            核の答えを返し、'S'・'G' なら以後は数えずに中継だけ
  cz_core.py authq <tcp> <db> <role> <pw> <n> <log>         TCP の口で n 本の session を順に開き、各々が印の文を 1 つ流して
                                                            閉じる。中継の記録で、その role・database の核の接続ごとに、借りる
                                                            時の頭(pg_stat_force_next_flush)か印の文より前の問い(= 認証の問い)を
                                                            数え、全部 2 つ以下で stats_baseline(pg_stat_get_backend_wal)・
                                                            DISCARD ALL が無いことを見る
"""
import os
import socket
import struct
import sys
import threading
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))


def proxy(listen_port, upstream_port, log):
    lk = threading.Lock()
    out = open(log, 'a', buffering=1)
    seq = [0]

    def w(cid, kind, text):
        with lk:
            out.write(f'{time.time():.3f}\t{cid}\t{kind}\t{text}\n')

    def pump_up(cid, c, u):
        """前段 → 核。startup と typed message を読み、Q・P を記録して送る"""
        buf = b''
        parse = True

        def need(n):
            nonlocal buf
            while len(buf) < n:
                d = c.recv(65536)
                if not d:
                    raise EOFError
                buf += d
        try:
            # startup の前の要求(SSLRequest・GSSENCRequest)と startup
            while True:
                need(8)
                (ln, code) = struct.unpack('!II', buf[:8])
                need(ln)
                msg, buf = buf[:ln], buf[ln:]
                u.sendall(msg)
                if code in (80877103, 80877104):  # SSLRequest・GSSENCRequest:核の 1 byte の答えは pump_down が返す
                    ans = u.recv(1)
                    c.sendall(ans)
                    if ans in (b'S', b'G'):
                        w(cid, 'opaque', 'encrypted')
                        parse = False
                        break
                    continue
                if code == 80877102:  # CancelRequest
                    w(cid, 'cancel', '')
                    break
                kv = msg[8:].split(b'\0')
                p = {kv[i].decode(): kv[i + 1].decode() for i in range(0, len(kv) - 1, 2) if kv[i]}
                w(cid, 'startup', f"user={p.get('user', '')} database={p.get('database', '')} app={p.get('application_name', '')}")
                break
            threading.Thread(target=pump_raw, args=(u, c), daemon=True).start()
            while True:
                if not parse:
                    d = c.recv(65536)
                    if not d:
                        break
                    u.sendall(d)
                    continue
                need(5)
                t = buf[:1]
                (ln,) = struct.unpack('!I', buf[1:5])
                need(1 + ln)
                msg, buf = buf[:1 + ln], buf[1 + ln:]
                if t == b'Q':
                    w(cid, 'Q', msg[5:].split(b'\0')[0].decode(errors='replace').replace('\n', ' ').replace('\t', ' '))
                elif t == b'P':
                    body = msg[5:]
                    name_end = body.index(b'\0')
                    w(cid, 'P', body[name_end + 1:].split(b'\0')[0].decode(errors='replace').replace('\n', ' ').replace('\t', ' '))
                elif t == b'X':
                    w(cid, 'X', '')
                u.sendall(msg)
        except (EOFError, OSError):
            pass
        finally:
            w(cid, 'end', '')
            for s in (c, u):
                try:
                    s.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass

    def pump_raw(a, b):
        try:
            while True:
                d = a.recv(65536)
                if not d:
                    break
                b.sendall(d)
        except OSError:
            pass
        for s in (a, b):
            try:
                s.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass

    ls = socket.socket()
    ls.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    ls.bind(('127.0.0.1', listen_port))
    ls.listen(512)
    while True:
        c, _ = ls.accept()
        seq[0] += 1
        try:
            u = socket.create_connection(('127.0.0.1', upstream_port))
        except OSError as x:
            w(seq[0], 'refused', str(x))
            c.close()
            continue
        threading.Thread(target=pump_up, args=(seq[0], c, u), daemon=True).start()


def read_log(log):
    conns = {}
    for line in open(log, encoding='utf-8', errors='replace'):
        parts = line.rstrip('\n').split('\t', 3)
        if len(parts) < 4:
            continue
        _, cid, kind, text = parts
        conns.setdefault(cid, []).append((kind, text))
    return conns


def authq(tcp, db, role, pw, n, log):
    from tcp_wire import login, query, read_msg, report
    start_size = os.path.getsize(log) if os.path.exists(log) else 0
    marks = []
    for i in range(n):
        r, e = login(tcp, role, pw, db)
        report(r is not None, f'(q1-{i}) session {i} が開く', e)
        if not r:
            continue
        s = r[0]
        mark = f"cz-q-mark-{i}-{os.getpid()}"
        marks.append(mark)
        query(s, f"select '{mark}' as k")
        err = None
        while True:
            t, body = read_msg(s)
            if t == b'E':
                err = body
            if t == b'Z':
                break
        report(err is None, f'(q2-{i}) 印の文が通る', err)
        s.close()
        time.sleep(0.5)
    time.sleep(2)
    # この呼びの分だけ(前の段の記録は読まない)
    with open(log, encoding='utf-8', errors='replace') as f:
        f.seek(start_size)
        tail = f.read()
    tmp = log + '.authq'
    open(tmp, 'w').write(tail)
    conns = read_log(tmp)
    mine = {cid: ev for cid, ev in conns.items()
            if any(k == 'startup' and f'user={role} ' in t + ' ' and f'database={db} ' in t + ' ' for k, t in ev)}
    counts = []
    bad = []
    for cid, ev in sorted(mine.items(), key=lambda x: int(x[0])):
        qs = [t for k, t in ev if k in ('Q', 'P')]
        cut = len(qs)
        for j, t in enumerate(qs):
            if 'pg_stat_force_next_flush' in t or any(m in t for m in marks):
                cut = j
                break
        auth = qs[:cut]
        counts.append(len(auth))
        print(f'  note (q-) 核の接続 {cid}:認証の問い {len(auth)} 個 {[a[:70] for a in auth]}、その後 {len(qs) - cut} 個', flush=True)
        if any('DISCARD ALL' in a.upper() or 'pg_stat_get_backend_wal' in a for a in auth):
            bad.append(cid)
    opaque = sum(1 for ev in mine.values() if any(k == 'opaque' for k, _ in ev))
    report(len(mine) >= n and opaque == 0, f'(q3) 中継で {role}・{db} の核の接続が {n} 本以上見えて、平文(Q・P が読める)',
           f'{len(mine)} 本、暗号 {opaque}')
    report(bool(counts) and max(counts) <= 2, '(q4) 1 本の認証で核に流れる問いが 2 つ以下(借りる時の頭・客の文より前)', counts)
    report(not bad, '(q5) 認証の問いに stats_baseline(pg_stat_get_backend_wal)も DISCARD ALL も無い', bad)
    leased = [cid for cid, ev in mine.items() if any(any(m in t for m in marks) for k, t in ev if k in ('Q', 'P'))]
    print(f'  note (q-) 印の文を流した核の接続 {leased}', flush=True)


if __name__ == '__main__':
    cmd = sys.argv[1]
    if cmd == 'proxy':
        proxy(int(sys.argv[2]), int(sys.argv[3]), sys.argv[4])
    elif cmd == 'authq':
        authq(int(sys.argv[2]), sys.argv[3], sys.argv[4], sys.argv[5], int(sys.argv[6]), sys.argv[7])
