"""段 ddl-route-v2(契約 2026-12-04_01 r3 の便 D2b、設計 39 `ddl-route.v0.md` の (9)「D2b の試験」と D2a の柏木 P1-1)。
ddl_route_v2.sh が `python3 -I` で呼ぶ。出力は 1 行 1 確かめ(`ok   …` / `FAIL …`)。

核の代わり(素の PG の台。ddl_route_v2.sh が tenant の database に置く):
- 「接続違い」(E2、25001、設計 (3) の文言):event trigger `ddl_command_start` が、startup の `_dleam.lane` が `ddl` でない接続の DDL
  (DO の中の DDL も)を実行の前に断る。普段の口の COPY の E2 は、COPY の列の既定に置いた immutable の関数(COPY FROM は
  CopyInResponse の前に既定を畳む)と、COPY の問いの WHERE の同じ関数(計画の時に畳む)で、CopyIn・CopyOutResponse の前に断る。
  断った回数は sequence `dleam_stub.e2_calls`(取り消しで戻らない)で数える
- 1 文の WAL の上限(53400)の文言:表 `limited` の BEFORE INSERT の trigger
合否は性質で見る(通ったか・断られたか・番号・行の数・数えの差)。時間は状態で作る(DDL の取引は開いたまま持ち、待ちは
pg_stat_activity の wait_event で見る)。

  ddl_route_v2.py <tcp_a> <http_a> <cluster.sh> [<名の正規表現>]
"""
import json
import os
import re
import struct
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from tcp_wire import login, fields, report  # noqa: E402
import tcp_wire  # noqa: E402

DB = 'd2b_a'
APP = ('d2b_a', 'app-pass')
DDL = ('dleam_ddl_d2b_a', 'ddl-pass')
EXIT = ('d2b_a_exit', 'exit-pass')
E2_MESSAGE = 'DDL cannot join a transaction that started on the data connection'
WAL_MESSAGE = 'statement WAL size exceeds "dleam.statement_wal_limit" (4000000 bytes)'

TCP, HTTP, CLUSTER = int(sys.argv[1]), int(sys.argv[2]), sys.argv[3]
ONLY = re.compile(sys.argv[4] if len(sys.argv) > 4 else '.')


def sql_a(sql, db=DB):
    return subprocess.run([CLUSTER, 'sql', 'a', sql], env={**os.environ, 'DB': db}, capture_output=True,
                          text=True, timeout=60).stdout.strip()


def until(seconds, fn):
    end = time.time() + seconds
    v = fn()
    while not v and time.time() < end:
        time.sleep(0.1)
        v = fn()
    return v


def msg(t, body=b''):
    return t + struct.pack('!I', len(body) + 4) + body


def Q(sql):
    return msg(b'Q', sql.encode() + b'\0')


def P(name, sql):
    return msg(b'P', name.encode() + b'\0' + sql.encode() + b'\0' + b'\0\0')


def B(name, portal=''):
    return msg(b'B', portal.encode() + b'\0' + name.encode() + b'\0' + b'\0\0' + b'\0\0' + b'\0\0')


def E(portal=''):
    return msg(b'E', portal.encode() + b'\0' + b'\0\0\0\0')


SYNC = msg(b'S')


def ext(sql, name=''):
    """拡張の問い 1 つ(Parse・Bind・Describe(portal)・Execute・Sync。node-postgres の引数つきの問いの形)"""
    return P(name, sql) + B(name) + msg(b'D', b'P\0') + E() + SYNC


class Rt:
    """往復 1 つの応答"""

    def __init__(self, msgs):
        self.msgs = msgs
        self.tags = [b.split(b'\0')[0].decode() for t, b in msgs if t == b'C']
        self.errors = [fields(b) for t, b in msgs if t == b'E']
        self.status = next((b.decode() for t, b in reversed(msgs) if t == b'Z'), None)
        self.rows = []
        for t, b in msgs:
            if t == b'D':
                n = int.from_bytes(b[:2], 'big')
                off, row = 2, []
                for _ in range(n):
                    ln = int.from_bytes(b[off:off + 4], 'big', signed=True)
                    off += 4
                    row.append(None if ln < 0 else b[off:off + ln].decode())
                    off += max(0, ln)
                self.rows.append(row)

    def code(self):
        return self.errors[0].get('C') if self.errors else None

    def __repr__(self):
        return f'Rt(tags={self.tags}, errors={[(e.get("C"), e.get("M")) for e in self.errors]}, rows={self.rows[:3]}, Z={self.status})'


def rt(s, data):
    """送って ReadyForQuery まで読む(FATAL・切断なら Z 無し)"""
    s.sendall(data)
    out = []
    while True:
        try:
            t, body = tcp_wire.read_msg(s)
        except Exception as x:  # noqa: BLE001
            out.append((b'E', b'SFATAL\0CXX000\0M' + str(x).encode() + b'\0\0'))
            return Rt(out)
        out.append((t, body))
        if t == b'Z':
            return Rt(out)
        if t == b'E' and fields(body).get('S') == 'FATAL':
            return Rt(out)


def app(via='tls', **extra):
    r, e = login(HTTP if via == 'ws' else TCP, *APP, db=DB, via=via, **extra)
    if not r:
        raise RuntimeError(f'login: {e}')
    return r[0]


def e2_calls():
    return int(sql_a("select last_value from dleam_stub.e2_calls") or 0)


def exists(rel):
    return sql_a(f"select to_regclass('{rel}') is not null") == 't'


def meter(where):
    return sql_a(f"select count(*) from meter.request where database = '{DB}' and interface = 'ws' and {where}",
                 'dleam_meter')


def now_a():
    return sql_a('select now()')


def want(name):
    return ONLY.search(name) is not None


def clean(s):
    try:
        s.close()
    except Exception:  # noqa: BLE001
        pass


# ---------------------------------------------------------------- 1. ORM の移しの形
def t1(via):
    name = f'1[{via}]'
    t0, c0 = now_a(), e2_calls()
    s = app(via)
    try:
        tbl = f'm1_{via}'
        r1 = rt(s, Q('BEGIN'))
        r2 = rt(s, Q(f'CREATE TABLE {tbl}(id int)'))
        r3 = rt(s, ext(f"INSERT INTO schema_migrations VALUES ('{tbl}')"))
        r4 = rt(s, Q('COMMIT'))
        ok = (r1.tags == ['BEGIN'] and r1.status == 'T' and r2.tags == ['CREATE TABLE'] and r2.status == 'T'
              and r3.tags == ['INSERT 0 1'] and r4.tags == ['COMMIT'] and r4.status == 'I'
              and not (r1.errors or r2.errors or r3.errors or r4.errors))
        report(ok, f'{name}. BEGIN → CREATE TABLE → INSERT(拡張の問い)→ COMMIT が通り、client は E2 を見ない', (r1, r2, r3, r4))
        report(exists(tbl) and sql_a(f"select count(*) from schema_migrations where v = '{tbl}'") == '1',
               f'{name}. 表と移しの表の行が在る(1 行)')
        report(e2_calls() == c0, f'{name}. DML の接続へ CREATE TABLE が送られていない(試しの口の E2 の数えが替わらない)',
               (c0, e2_calls()))
        got = until(30, lambda: meter(f"at > '{t0}' and lane = 'ddl' and statements = 4 and result = 'ok'") == '1')
        report(got, f'{name}. 取引の記録の lane = ddl', sql_a(
            f"select result, lane, statements, round_trips from meter.request where database = '{DB}' and at > '{t0}'",
            'dleam_meter'))
    finally:
        clean(s)


# ---------------------------------------------------------------- 2. DO の頭
def t2():
    c0 = e2_calls()
    s = app()
    try:
        r1 = rt(s, Q('BEGIN'))
        r2 = rt(s, Q("DO $$ BEGIN CREATE TYPE e2_mood AS ENUM ('a', 'b'); "
                     "EXCEPTION WHEN duplicate_object THEN NULL; END $$"))
        r3 = rt(s, Q('COMMIT'))
        report(r2.tags == ['DO'] and not r2.errors and r3.tags == ['COMMIT'] and r3.status == 'I',
               '2. BEGIN → DO $$ … CREATE TYPE … $$ → COMMIT が通る(client は 25001 を受けない)', (r1, r2, r3))
        report(sql_a("select count(*) from pg_type where typname = 'e2_mood'") == '1', '2. 型が在る')
        report(e2_calls() == c0 + 1, '2. 試しの口が DML の接続で E2 を返し(1 回)、前段が DDL の接続へ移した', (c0, e2_calls()))
        r4 = rt(s, Q("DO $$ BEGIN CREATE TABLE e2_do_out(id int); END $$"))
        report(r4.tags == ['DO'] and not r4.errors and r4.status == 'I' and exists('e2_do_out'),
               '2. 取引の外の DO の CREATE も通る', r4)
    finally:
        clean(s)


# ---------------------------------------------------------------- 3. DML の応答の後の DDL(両方の順)
def t3():
    sql_a("update lk set v = 0")
    s = app()
    try:
        r1 = rt(s, Q('BEGIN'))
        r2 = rt(s, ext('UPDATE lk SET v = v + 1 WHERE v = 0'))
        r3 = rt(s, Q('CREATE TABLE k3a(id int)'))
        r4 = rt(s, Q('COMMIT'))
        report(r2.tags == ['UPDATE 1'] and r3.tags == ['CREATE TABLE'] and not r3.errors and r4.tags == ['COMMIT'],
               '3. knex の形:BEGIN → UPDATE lk(UPDATE 1 を受ける)→ CREATE TABLE → COMMIT が通る', (r1, r2, r3, r4))
        report(sql_a('select v from lk') == '1' and exists('k3a'), '3. lk の v は 1 で 1 回だけ替わり、表が在る',
               sql_a('select v from lk'))
        sql_a("update lk set v = 0")
        r1 = rt(s, Q('BEGIN'))
        r2 = rt(s, Q('CREATE TABLE k3b(id int)'))
        r3 = rt(s, ext('UPDATE lk SET v = v + 1 WHERE v = 0'))
        r4 = rt(s, Q('COMMIT'))
        report(r2.tags == ['CREATE TABLE'] and r3.tags == ['UPDATE 1'] and r4.tags == ['COMMIT']
               and sql_a('select v from lk') == '1' and exists('k3b'),
               '3. 逆の順(BEGIN → CREATE TABLE → UPDATE → COMMIT)も通る', (r2, r3, r4))
        # DDL の取引の中の DML に上限の文言(試しの口の 53400)。どちらの順も client が 53400 を受ける
        for order in ('dml-first', 'ddl-first'):
            rt(s, Q('BEGIN'))
            if order == 'dml-first':
                a = rt(s, Q('INSERT INTO limited VALUES (1)'))
                rt(s, Q(f'CREATE TABLE k3_{order.replace("-", "_")}(id int)'))
            else:
                rt(s, Q(f'CREATE TABLE k3_{order.replace("-", "_")}(id int)'))
                a = rt(s, Q('INSERT INTO limited VALUES (1)'))
            rt(s, Q('ROLLBACK'))
            report(a.code() == '53400' and WAL_MESSAGE in a.errors[0].get('M', ''),
                   f'3. 試しの口の 1 文の WAL の上限は {order} の順でも client へ 53400', a)
    finally:
        clean(s)


# ---------------------------------------------------------------- 4. 照らしが揃わない
def t4():
    s = app()
    others = []
    try:
        rt(s, Q('BEGIN'))
        rt(s, Q('SELECT now()'))
        r = rt(s, Q('CREATE TABLE k4(id int)'))
        e = r.errors[0] if r.errors else {}
        report(r.code() == '25001' and e.get('M') == E2_MESSAGE and r.status == 'E'
               and 'CREATE TABLE' in e.get('D', '') and e.get('H', '').startswith('Retry the transaction'),
               '4. BEGIN → SELECT now() → CREATE TABLE は E2(25001、設計 (3) の文言)と ReadyForQuery E', r)
        # E の間、この session は DML の接続も DDL の接続も持たない:別の session の DDL の取引(DDL の接続はテナントに 1 本)が通り、
        # DML の 2 本も別の session が待たずに使える
        o1, o2, o3 = app(), app(), app()
        others += [o1, o2, o3]
        d = rt(o1, Q('BEGIN; CREATE TABLE k4_other(id int)'))
        m1 = rt(o2, Q('BEGIN; SELECT 1'))
        m2 = rt(o3, Q('BEGIN; SELECT 2'))
        report(not d.errors and not m1.errors and not m2.errors,
               '4. E の間、別の session の DDL の取引と DML の 2 本が待たずに通る(E の session は接続を借りていない)', (d, m1, m2))
        for o in (o1, o2, o3):
            rt(o, Q('ROLLBACK'))
        r2 = rt(s, Q('SELECT 1'))
        report(r2.code() == '25P02' and r2.status == 'E', '4. 続く SELECT 1 は 25P02', r2)
        r2b = rt(s, ext('SELECT 2'))
        report(r2b.code() == '25P02' and r2b.status == 'E', '4. 拡張の問いも 25P02(Sync まで捨てて E)', r2b)
        r3 = rt(s, Q('ROLLBACK'))
        report(r3.tags == ['ROLLBACK'] and r3.status == 'I' and not r3.errors, '4. ROLLBACK は ROLLBACK と I', r3)
        report(not exists('k4'), '4. 表 k4 は無い')
        r4 = rt(s, Q('BEGIN; SELECT 7; COMMIT'))
        report(r4.rows == [['7']] and r4.status == 'I' and not r4.errors, '4. 次の取引が同じ session で通る', r4)
        # COMMIT でも閉じる(ROLLBACK を返す)
        rt(s, Q('BEGIN'))
        rt(s, Q('SELECT clock_timestamp()'))
        rt(s, Q('CREATE TABLE k4b(id int)'))
        r5 = rt(s, Q('COMMIT'))
        report(r5.tags == ['ROLLBACK'] and r5.status == 'I', '4. E の後の COMMIT は ROLLBACK と I', r5)
        # 暗黙の取引(取引の外の 1 Query。頭の語で見えない DDL が E2 になり、照らしが揃わない):素の PG と同じく ReadyForQuery I で、
        # 続く文は 25P02 にならない(柏木 gate2 P2)。流し直した往復の残りは commit されない(k4i が無い。柏木 gate2 P0-1)
        r6 = rt(s, Q("SELECT now(); DO $$ BEGIN CREATE TABLE k4i(id int); END $$"))
        r7 = rt(s, Q('SELECT 1'))
        report(r6.code() == '25001' and r6.status == 'I' and r7.rows == [['1']] and not r7.errors and not exists('k4i'),
               '4. 取引の外の SELECT now(); DO … CREATE … は 25001 と I、表 k4i は無く、続く SELECT 1 は通る(誤りの状態を持たない)',
               (r6, r7))
    finally:
        for o in others:
            clean(o)
        clean(s)


# ---------------------------------------------------------------- 4. 照らしが済むまで DDL の接続で commit させない(柏木 gate2 P0-1)
def b6_rows(x):
    return sql_a(f'select count(*) from b6 where x = {x}')


def do_create(tbl):
    return f'DO $$ BEGIN CREATE TABLE {tbl}(id int); END $$'


def t4c():
    """今の往復を丸ごと DDL の接続へ送ってから照らす形(柏木の探り 3 の形)。25001 を返したなら b6 の行も表も無い、
    照らしが揃えば移して通り、行も表も在る(client は前段の BEGIN・COMMIT を見ない)"""
    sql_a('delete from b6 where x between 400 and 499')

    def pipeline(first, x, tbl):
        return (P('', first) + B('') + E() + P('', f'INSERT INTO b6 VALUES ({x})') + B('') + E()
                + P('', do_create(tbl)) + B('') + E() + SYNC)

    # 照らしが揃わない(SELECT now() の値が替わる)
    cases = [
        ('a', 'BEGIN の無い 1 Query', None, lambda x, t: Q(f'SELECT now(); INSERT INTO b6 VALUES ({x}); {do_create(t)}'), 'I'),
        ('b', 'BEGIN の後の 1 Query の後ろに COMMIT', 'BEGIN',
         lambda x, t: Q(f'SELECT now(); INSERT INTO b6 VALUES ({x}); {do_create(t)}; COMMIT'), 'E'),
        ('c', '拡張の問いの pipeline(Sync 1 つ、BEGIN 無し)', None, lambda x, t: pipeline('SELECT now()', x, t), 'I'),
        ('d', 'BEGIN の無い 1 Query の後ろに COMMIT', None,
         lambda x, t: Q(f'SELECT now(); INSERT INTO b6 VALUES ({x}); {do_create(t)}; COMMIT'), 'I'),
    ]
    for i, (k, label, pre, data, z) in enumerate(cases):
        x, tbl = 401 + i, f'k4c_{k}'
        s = app()
        try:
            if pre:
                rt(s, Q(pre))
            r = rt(s, data(x, tbl))
            after = rt(s, Q('ROLLBACK')) if z == 'E' else None
            nxt = rt(s, Q('SELECT 1'))
            report(r.code() == '25001' and r.status == z and b6_rows(x) == '0' and not exists(tbl)
                   and nxt.rows == [['1']] and (after is None or after.tags == ['ROLLBACK']),
                   f'4. {k}. {label}で照らしが揃わない:25001 と {z}、b6 の行も表も無く、session は続く',
                   (r, after, nxt, b6_rows(x), exists(tbl)))
        finally:
            clean(s)

    # 照らしが揃う同じ形(now() を外す):移して通り、行も表も在る。client へは自分の文の応答だけ(前段の BEGIN・COMMIT の tag は見えない)
    ok_cases = [
        ('a', 'BEGIN の無い 1 Query', lambda x, t: Q(f'SELECT 1; INSERT INTO b6 VALUES ({x}); {do_create(t)}')),
        ('c', '拡張の問いの pipeline', lambda x, t: pipeline('SELECT 1', x, t)),
    ]
    for i, (k, label, data) in enumerate(ok_cases):
        x, tbl = 411 + i, f'k4c_ok_{k}'
        s = app()
        try:
            c0 = e2_calls()
            r = rt(s, data(x, tbl))
            nxt = rt(s, Q('SELECT 1'))
            report(r.tags == ['SELECT 1', 'INSERT 0 1', 'DO'] and not r.errors and r.status == 'I'
                   and b6_rows(x) == '1' and exists(tbl) and e2_calls() == c0 + 1 and nxt.rows == [['1']],
                   f'4. {k}. {label}で照らしが揃う:移して通り(I)、b6 の行は 1 つで表が在る', (r, nxt, b6_rows(x), exists(tbl)))
        finally:
            clean(s)
    # b の形で照らしが揃っても、今の往復に COMMIT があれば移さない(鷹野の決めの案 2:流し直さない)
    s = app()
    try:
        rt(s, Q('BEGIN'))
        r = rt(s, Q(f'SELECT 1; INSERT INTO b6 VALUES (413); {do_create("k4c_ok_b")}; COMMIT'))
        r2 = rt(s, Q('ROLLBACK'))
        report(r.code() == '25001' and r.status == 'E' and r2.tags == ['ROLLBACK'] and b6_rows(413) == '0'
               and not exists('k4c_ok_b'),
               '4. b. BEGIN の後の 1 Query の後ろに COMMIT は照らしが揃っても移さない:25001 と E、行も表も無い', (r, r2))
    finally:
        clean(s)

    # 移した暗黙の取引の終わりの誤り:client の文の誤り(前段は ROLLBACK)と、前段の COMMIT の誤り(遅らせた一意の違反)。
    # どちらも素の PG の暗黙の取引と同じく誤りと I で、何も残らない
    sql_a('drop table if exists dfr; create table dfr(x int unique deferrable initially deferred); alter table dfr owner to d2b_a')
    s = app()
    try:
        r = rt(s, Q(f'SELECT 1; INSERT INTO b6 VALUES (421); {do_create("k4c_err")}; SELECT 1/0'))
        r2 = rt(s, Q(f'SELECT 1; INSERT INTO dfr VALUES (1), (1); {do_create("k4c_dfr")}'))
        nxt = rt(s, Q('SELECT 1'))
        report(r.code() == '22012' and r.status == 'I' and b6_rows(421) == '0' and not exists('k4c_err'),
               '4. 移した暗黙の取引の後ろの文の誤り:22012 と I、行も表も無い', r)
        report(r2.code() == '23505' and r2.status == 'I' and r2.tags == ['SELECT 1', 'INSERT 0 2', 'DO']
               and sql_a('select count(*) from dfr') == '0' and not exists('k4c_dfr') and nxt.rows == [['1']],
               '4. 移した暗黙の取引の COMMIT の誤り(遅らせた一意):23505 と I、行も表も無く session は続く', (r2, nxt))
    finally:
        clean(s)


# ---------------------------------------------------------------- 5. 覚えの上を越えた
def t5(max_req):
    s = app()
    try:
        rt(s, Q('BEGIN'))
        big = 'x' * (max_req // 2 + 1000)
        a = rt(s, Q(f"SELECT length('{big}')"))
        b = rt(s, Q(f"SELECT length('{big}')"))
        r = rt(s, Q('CREATE TABLE k5(id int)'))
        report(not a.errors and not b.errors and r.code() == '25001' and r.status == 'E',
               '5. 覚える byte が max_request_bytes を越えた取引の DDL は client へ E2', (a.tags, b.tags, r))
        r2 = rt(s, Q('ROLLBACK'))
        r3 = rt(s, Q('SELECT 1'))
        report(r2.tags == ['ROLLBACK'] and r3.rows == [['1']], '5. session は続く', (r2, r3))
    finally:
        clean(s)


# ---------------------------------------------------------------- 6. 今の往復の前の部分
def t6():
    sql_a('delete from b6')
    c0 = e2_calls()
    s = app()
    try:
        r = rt(s, Q("INSERT INTO b6 VALUES (1); DO $$ BEGIN CREATE TABLE k6(id int); END $$"))
        report(r.tags == ['INSERT 0 1', 'DO'] and not r.errors and r.status == 'I',
               '6. 1 Query の INSERT; DO … CREATE … は照らして揃い、client は INSERT の応答を 1 度だけ受けて DO が続く', r)
        report(sql_a('select count(*) from b6') == '1' and exists('k6') and e2_calls() == c0 + 1,
               '6. b6 の行は 1 つ(二重に入らない)、表が在り、E2 は 1 回', (sql_a('select count(*) from b6'), c0, e2_calls()))
    finally:
        clean(s)


# ---------------------------------------------------------------- 7. DDL の接続の取引の時計
def t7():
    s = app(statement_timeout='4000')
    try:
        r0 = rt(s, Q("SELECT current_setting('statement_timeout')"))
        rt(s, Q('BEGIN'))
        rt(s, Q('CREATE TABLE k7a(id int)'))
        r1 = rt(s, Q("SELECT current_setting('statement_timeout')"))
        rt(s, Q('COMMIT'))
        r2 = rt(s, Q("SELECT current_setting('statement_timeout')"))
        rt(s, Q('BEGIN'))
        rt(s, Q('SELECT 1'))
        rt(s, Q('CREATE TABLE k7b(id int)'))
        r3 = rt(s, Q("SELECT current_setting('statement_timeout')"))
        rt(s, Q('COMMIT'))
        r4 = rt(s, Q("SELECT current_setting('statement_timeout')"))
        report(r0.rows == [['4s']] and r1.rows == [['85s']] and r2.rows == [['4s']] and r3.rows == [['85s']]
               and r4.rows == [['4s']],
               '7. DDL の接続の取引(頭から・途中で移した)の statement_timeout は ddl.statement_timeout_ms、返した後はアプリの値',
               (r0.rows, r1.rows, r2.rows, r3.rows, r4.rows))
        # session の SET の値(源 session)も、DDL の接続の取引(頭から・途中で移した)を挟んで残る(柏木 gate2 P2)
        rt(s, Q("SET statement_timeout = '3s'"))
        rt(s, Q('BEGIN'))
        rt(s, Q('CREATE TABLE k7d(id int)'))
        s1 = rt(s, Q("SELECT current_setting('statement_timeout')"))
        rt(s, Q('COMMIT'))
        s2 = rt(s, Q("SELECT current_setting('statement_timeout')"))
        rt(s, Q('BEGIN'))
        rt(s, Q('SELECT 1'))
        rt(s, Q('CREATE TABLE k7e(id int)'))
        rt(s, Q('COMMIT'))
        s3 = rt(s, Q("SELECT current_setting('statement_timeout')"))
        report(s1.rows == [['85s']] and s2.rows == [['3s']] and s3.rows == [['3s']],
               '7. session の SET statement_timeout は DDL の接続の取引の中は 85 秒、返した後は SET の値のまま',
               (s1.rows, s2.rows, s3.rows))
    finally:
        clean(s)


def lock_holder(sock, port_a, key):
    """advisory lock の key を持つ psql(超ユーザー)。stdin に unlock を書けば放す"""
    h = subprocess.Popen(['/usr/lib/postgresql/18/bin/psql', '-X', '-q', '-h', sock, '-p', str(port_a), '-d', DB],
                         stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
                         env={**{k: v for k, v in os.environ.items() if k != 'LD_LIBRARY_PATH'},
                              'PGUSER': 'postgres', 'PGPASSWORD': 'postgres'})
    h.stdin.write(f"select pg_advisory_lock({key}); select 'held';\n")
    h.stdin.flush()
    return h


def lock_release(h, key):
    try:
        h.stdin.write(f"select pg_advisory_unlock({key});\n\\q\n")
        h.stdin.flush()
        h.wait(30)
    except Exception:  # noqa: BLE001
        h.kill()


def lock_waiters(key):
    return sql_a("select count(*) from pg_locks where locktype = 'advisory' and objid = %d and not granted" % key)


# 7b. DDL の接続の取引の時計:DDL の接続へ移した取引が lock を待つ間に、後から始めた DML の取引(同じ lock を待つ)が DML の取引の
# 締め切りで切られる。その時、先に始めた DDL の取引はまだ切られていない(lock を待ち続ける)。lock を放せば DDL の取引は通る
def t7b(sock, port_a):
    key = 4243
    h = lock_holder(sock, port_a, key)
    d = m = None
    try:
        report(until(10, lambda: sql_a("select count(*) from pg_locks where locktype = 'advisory' and objid = %d "
                                       "and granted" % key) == '1'), '7b. 試しが lock を持つ')
        d, m = app(), app()
        d.settimeout(120)
        m.settimeout(120)
        r1, r2 = rt(d, Q('BEGIN')), rt(d, Q('CREATE TABLE k7c(id int)'))
        d.sendall(Q(f'SELECT pg_advisory_xact_lock({key})'))
        report(not r1.errors and not r2.errors and until(20, lambda: lock_waiters(key) == '1'),
               '7b. DDL の接続へ移した取引が lock を待つ', (r1, r2))
        rt(m, Q('BEGIN'))
        rt(m, Q('SET LOCAL statement_timeout = 0'))
        mr = rt(m, Q(f'SELECT pg_advisory_xact_lock({key})'))
        cut = mr.status is None and any(e.get('C') == '57014' for e in mr.errors)
        report(cut and lock_waiters(key) == '1',
               '7b. 後から始めた DML の取引は DML の取引の締め切りで切られ、その時 DDL の接続の取引はまだ lock を待っている',
               (mr, lock_waiters(key)))
    finally:
        lock_release(h, key)
    try:
        if d is not None:
            dr = Rt([])
            msgs = []
            while True:
                t, body = tcp_wire.read_msg(d)
                msgs.append((t, body))
                if t == b'Z' or (t == b'E' and fields(body).get('S') == 'FATAL'):
                    break
            dr = Rt(msgs)
            c = rt(d, Q('COMMIT'))
            report(not dr.errors and dr.status == 'T' and c.tags == ['COMMIT'] and exists('k7c'),
                   '7b. lock を放せば DDL の接続の取引は通る(COMMIT)', (dr, c))
    except Exception as x:  # noqa: BLE001
        report(False, '7b. lock を放せば DDL の接続の取引は通る(COMMIT)', repr(x))
    finally:
        for x in (d, m):
            if x is not None:
                clean(x)


# ---------------------------------------------------------------- 8. DDL の role の TCP
def t8():
    r, e = login(TCP, *DDL, db=DB)
    if r:
        x = rt(r[0], Q("SELECT current_setting('_dleam.lane', true), current_setting('_dleam.hold', true)"))
        y = rt(r[0], Q('CREATE TABLE k8(id int)'))
        report(x.rows == [['ddl', '1']] and not y.errors, '8. DDL の role の TCP の session の startup に _dleam.lane=ddl(DDL が通る)',
               (x, y))
        clean(r[0])
    else:
        report(False, '8. DDL の role の TCP の session が開く', e)
    for how, extra in (('startup', {'_dleam.lane': 'ddl'}), ('options', {'options': '-c _dleam.lane=ddl'})):
        for who in (APP, DDL):
            _, e = login(TCP, *who, db=DB, **extra)
            report(isinstance(e, dict) and e.get('C') == '08P01' and '_dleam.lane' in e.get('M', ''),
                   f'8. client が {how} で _dleam.lane を送れば 08P01({who[0]})', e)
    _, e = login(HTTP, *APP, db=DB, via='ws', options='-c _dleam.lane=ddl')
    report(isinstance(e, dict) and e.get('C') == '08P01', '8. /v2 の options の _dleam.lane も 08P01', e)


# ---------------------------------------------------------------- 9. DML の 2 本
def t9():
    h, a1, a2 = app(), app(), app()
    try:
        d = rt(h, Q('BEGIN'))
        d2 = rt(h, Q('CREATE TABLE k9(id int)'))
        ok_hold = not d.errors and not d2.errors and d2.status == 'T'
        m1 = rt(a1, Q('BEGIN; SELECT 1'))
        m2 = rt(a2, Q('BEGIN; SELECT 2'))
        report(ok_hold and not m1.errors and not m2.errors and m1.status == 'T' and m2.status == 'T',
               '9. DDL の取引を開いたまま、同じテナントの DML の取引 2 本が待たずに通る(busy でない)', (d2, m1, m2))
        for x in (a1, a2, h):
            rt(x, Q('ROLLBACK'))
    finally:
        for x in (h, a1, a2):
            clean(x)


# 9b. テナントの DDL の接続は 1 本(設計 39 の (5)):DDL の role の TCP の session が開いている間、/v2・TCP の取引の DDL の接続への移しは
# 待ち切れで 53000(tenant is busy)。出口の session は DDL と別に数えるので開く。DDL の role の session を閉じれば移しは通る
def ddl_tx_try(tbl):
    s = app()
    try:
        rt(s, Q('BEGIN'))
        r = rt(s, Q(f'CREATE TABLE {tbl}(id int)'))
        rt(s, Q('ROLLBACK'))
        return r
    finally:
        clean(s)


def t9b():
    r, e = login(TCP, *DDL, db=DB)
    if not r:
        report(False, '9b. DDL の role の TCP の session が開く', e)
        return
    held = r[0]
    try:
        t0 = now_a()
        x = ddl_tx_try('k9b')
        report(x.code() == '53000' and 'DDL connection is in use' in str(x), '9b. DDL の role の TCP の session が開いている間、'
               '/v2・TCP の取引の DDL の接続への移しは 53000(テナントの DDL の接続は 1 本)', x)
        # 往復の頭の DDL(取引の外の CREATE TABLE)も同じ文言で、取引を始めずに返る(SPEC 5 節。柏木 gate2 P2)
        s = app()
        try:
            h = rt(s, Q('CREATE TABLE k9c(id int)'))
        finally:
            clean(s)
        report(h.code() == '53000' and 'DDL connection is in use' in str(h) and h.status == 'I',
               '9b. その間、往復の頭の DDL も 53000(the DDL connection is in use)で、取引は始まらない', h)
        # 取引の外の DO … CREATE(頭の語で見えない。核の E2 で移す)も、移せなければ 53000 と I で、続く文は 25P02 にならない
        s = app()
        try:
            h2 = rt(s, Q('DO $$ BEGIN CREATE TABLE k9d(id int); END $$'))
            h3 = rt(s, Q('SELECT 1'))
        finally:
            clean(s)
        report(h2.code() == '53000' and h2.status == 'I' and h3.rows == [['1']] and not h3.errors,
               '9b. その間、取引の外の DO … CREATE も 53000 と I、続く SELECT 1 は通る', (h2, h3))
        # 移しの借りの断りの記録は busy(上限の ddl_after_data でない。柏木 gate2 P2)
        busy_row = until(30, lambda: meter(f"at > '{t0}' and result = 'busy' and sqlstate = '53000' "
                                           f"and limit_hit is null and round_trips >= 2") == '1')
        report(busy_row and meter(f"at > '{t0}' and limit_hit = 'ddl_after_data'") == '0',
               '9b. 移しで DDL の接続を借りられなかった取引の記録は result = busy・limit_hit なし', sql_a(
                   f"select result, sqlstate, limit_hit, lane, round_trips from meter.request where database = '{DB}' "
                   f"and at > '{t0}'", 'dleam_meter'))
        ex, ee = login(TCP, *EXIT, db=DB, replication='database')
        report(bool(ex), '9b. その間も出口の session は開く(DDL の接続と出口は別に数える)', ee)
        if ex:
            clean(ex[0])
    finally:
        clean(held)
    got = {}
    report(until(20, lambda: got.update(r=ddl_tx_try('k9b')) or got['r'].tags == ['CREATE TABLE']),
           '9b. DDL の role の session を閉じれば移しは通る', got.get('r'))


# ---------------------------------------------------------------- 10. 普段の口の COPY の移し
def copy_in(s, sql, lines):
    s.sendall(Q(sql))
    out = []
    while True:
        t, body = tcp_wire.read_msg(s)
        out.append((t, body))
        if t == b'G':
            data = ''.join(f'{x}\n' for x in lines).encode()
            s.sendall(msg(b'd', data) + msg(b'c'))
        elif t == b'Z':
            return Rt(out)


def t10():
    sql_a('delete from ct')
    t0, c0 = now_a(), e2_calls()
    s = app()
    try:
        r1 = rt(s, Q('BEGIN'))
        r2 = copy_in(s, 'COPY ct(x) FROM STDIN', range(1, 101))
        r3 = rt(s, Q('COMMIT'))
        report(r2.tags == ['COPY 100'] and not r2.errors and r3.tags == ['COMMIT'],
               '10. BEGIN → COPY ct FROM STDIN(100 行)→ COMMIT が通る', (r1, r2, r3))
        report(sql_a('select count(*), count(distinct x) from ct') == '100|100', '10. 行は 100(二重に入らない)',
               sql_a('select count(*), count(distinct x) from ct'))
        report(e2_calls() == c0 + 1, '10. 試しの口が COPY に E2 を返した後に前段が DDL の接続へ移した', (c0, e2_calls()))
        got = until(30, lambda: meter(f"at > '{t0}' and lane = 'ddl' and result = 'ok' and round_trips = 3") == '1')
        report(got, '10. 取引の記録の lane = ddl')
        c1 = e2_calls()
        rt(s, Q('BEGIN'))
        a = rt(s, Q('SELECT 1'))
        s.sendall(Q('COPY (SELECT x FROM ct WHERE dleam_stub.copy_guard() = 0 ORDER BY x) TO STDOUT'))
        out = []
        while True:
            t, body = tcp_wire.read_msg(s)
            out.append((t, body))
            if t == b'Z':
                break
        data = b''.join(b for t, b in out if t == b'd')
        tags = [b.split(b'\0')[0].decode() for t, b in out if t == b'C']
        rt(s, Q('COMMIT'))
        report(a.rows == [['1']] and tags == ['COPY 100'] and data.split(b'\n')[:2] == [b'1', b'2']
               and e2_calls() == c1 + 1,
               '10. BEGIN → SELECT 1 → COPY (…) TO STDOUT も照らして揃い通る', (a, tags, data[:20], c1, e2_calls()))
    finally:
        clean(s)


# ---------------------------------------------------------------- 11. 出口の接続の印
def t11():
    r, e = login(TCP, *EXIT, db=DB, replication='database')
    if r:
        x = rt(r[0], Q("SELECT current_setting('_dleam.lane', true)"))
        report(x.rows == [['exit']], '11. 出口の枠の walsender の接続の startup に _dleam.lane=exit', x)
        clean(r[0])
    else:
        report(False, '11. 出口の session が開く', e)
    s = app()
    x = rt(s, Q("SELECT current_setting('_dleam.lane', true)"))
    report(x.rows == [[None]], '11. 出口でない接続(DML の接続)には載らない', x)
    clean(s)
    _, e = login(TCP, *EXIT, db=DB, replication='database', **{'_dleam.lane': 'exit'})
    report(isinstance(e, dict) and e.get('C') == '08P01', '11. client が _dleam.lane=exit を送れば 08P01', e)


# ---------------------------------------------------------------- P1-1:/sql の流し直しは DDL の接続の時計
def post(sql, timeout=200):
    payload = {'queries': [{'query': q, 'params': []} for q in sql]} if isinstance(sql, list) else {'query': sql, 'params': []}
    req = urllib.request.Request(f'http://127.0.0.1:{HTTP}/sql', method='POST',
                                 data=json.dumps(payload).encode(),
                                 headers={'Neon-Connection-String': f'postgresql://{APP[0]}:{APP[1]}@127.0.0.1/{DB}',
                                          'Neon-Raw-Text-Output': 'true', 'Content-Type': 'application/json'})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status, json.loads(r.read() or b'{}')
    except urllib.error.HTTPError as x:
        return x.code, json.loads(x.read() or b'{}')


def p1(sock, port_a):
    """流し直した要求を advisory lock で止め、同じ締め切り(DML の接続の deadline_ms)の後から出した DML の要求が締め切りで
    切られる(= 流し直した要求の DML の締め切りも過ぎた)のを見てから lock を放す。流し直した要求は 200"""
    holder = subprocess.Popen(['/usr/lib/postgresql/18/bin/psql', '-X', '-q', '-h', sock, '-p', str(port_a), '-d', DB], stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
                              env={**{k: v for k, v in os.environ.items() if k != 'LD_LIBRARY_PATH'},
                                   'PGUSER': 'postgres', 'PGPASSWORD': 'postgres'})
    res = {}
    try:
        holder.stdin.write("select pg_advisory_lock(4242); select 'held';\n")
        holder.stdin.flush()
        report(until(10, lambda: sql_a("select count(*) from pg_locks where locktype = 'advisory' and objid = 4242 "
                                       "and granted") == '1'), 'P1-1. 試しが lock を持つ')
        th = threading.Thread(target=lambda: res.update(main=post(
            "DO $$ BEGIN CREATE TABLE p1_rerun(id int); PERFORM pg_advisory_xact_lock(4242); END $$")))
        th.start()
        waiting = until(20, lambda: sql_a("select count(*) from pg_stat_activity where wait_event = 'advisory' "
                                          "and query like '%p1_rerun%' and state = 'active'") == '1')
        report(waiting, 'P1-1. 流し直した要求(DDL の接続)が lock を待っている')
        # 締め切りの見え:流し直した要求より後に出した DML の要求(同じ lock を待つ。statement_timeout は外して前段の要求の締め切りで
        # 切らせる)が、前段の締め切りで切られる
        probe = post(["set local statement_timeout = 0", "select pg_advisory_xact_lock(4242)"])
        report(probe[0] == 400 and 'request deadline' in str(probe[1]) and th.is_alive(),
               'P1-1. 後から出した DML の要求は DML の締め切りで切られ、その時点で流し直した要求はまだ切られていない', probe)
    finally:
        holder.stdin.write("select pg_advisory_unlock(4242);\n\\q\n")
        holder.stdin.flush()
        holder.wait(30)
        th.join(120)
    main = res.get('main')
    report(main is not None and main[0] == 200 and exists('p1_rerun'),
           'P1-1. /sql の [DO … CREATE …] は E2 の流し直しが DML の締め切りを越えても切られず 200', main)


def main():
    max_req = int(os.environ.get('D2B_MAX_REQUEST_BYTES', '1048576'))
    steps = [('t1-tls', lambda: t1('tls')), ('t1-ws', lambda: t1('ws')), ('t2', t2), ('t3', t3), ('t4', t4), ('t4c', t4c),
             ('t5', lambda: t5(max_req)), ('t6', t6), ('t7', t7), ('t7b', lambda: t7b(os.environ['D2B_SOCK'], int(os.environ['D2B_PORT_A']))), ('t8', t8), ('t9', t9), ('t9b', t9b), ('t10', t10), ('t11', t11),
             ('p1', lambda: p1(os.environ['D2B_SOCK'], int(os.environ['D2B_PORT_A'])))]
    for name, fn in steps:
        if not want(name):
            continue
        try:
            fn()
        except Exception as x:  # noqa: BLE001
            report(False, f'{name}: 例外', repr(x))
    sys.exit(1 if tcp_wire.fails else 0)


if __name__ == '__main__':
    main()
