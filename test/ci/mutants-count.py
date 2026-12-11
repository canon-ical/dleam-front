#!/usr/bin/env python3
# 壊しの表(front/test/ci/*-mutants.sh)の当たりを数える(契約 2026-12-03_02 K1 #3、C11 の持ち越し)。
#
#   mutants-count.py static                   全部の表を build せずに数える(元の字が src に 1 回ずつ当たるか、狙いの試しが表にあるか)。数秒
#   mutants-count.py parse <script名> <log>   台本を流した出力(<log>)の結果の行を数える(KILLED / MISSED / BROKEN / WRONG)。表と突き合わせ、
#                                             結果の行が無い壊しは BROKEN(流れなかった)
#
# どちらも最後に「<script>: N 件 KILLED a / MISSED b / BROKEN c / WRONG d」の行を出し、MISSED・BROKEN・WRONG が 1 件でもあれば rc 1。
# 表の形と結果の言葉は front/test/ci/mutants-lib.sh の頭と README の「壊しの表」。
# 数える言葉:
#   KILLED  狙いの試しで落ちた   MISSED  壊しても通った   BROKEN  壊せていない(元の字が 1 回でない・build が通らない・狙いが表に無い・結果が出ていない)
#   WRONG   狙いと違う試しで落ちた
import glob, os, re, subprocess, sys

front = os.path.normpath(os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', '..'))
infra = os.path.normpath(os.path.join(front, '..', 'infra'))
ci = os.path.join(front, 'test', 'ci')


def read(p):
    with open(p, encoding='utf-8') as f:
        return f.read()


def bash_arrays(script):
    """台本の `mutants=( … )` と `recrypt_mutants=( … )` を bash に評価させて要素の列を返す(`$SET` のような頭の 1 行の変数も効かせる)"""
    s = read(script)
    pre = ''.join(m.group(0) for m in re.finditer(r"^[A-Z_]+=(?:'[^']*'|\"[^\"]*\")[ \t]*\n", s, re.M))
    out = []
    for nm in ('mutants', 'recrypt_mutants'):
        m = re.search(r'^' + nm + r'=\(\n(.*?)^\)', s, re.S | re.M)
        if not m:
            continue
        r = subprocess.run(['bash', '-c', pre + nm + '=(\n' + m.group(1) + '\n); printf "%s\\0" "${' + nm + '[@]}"'],
                           capture_output=True, check=True)
        out += [x.decode() for x in r.stdout.split(b'\0') if x]
    return out


def targets_of(script):
    """eunit の module を丸ごと流す台本の `declare -A target=([名]='正規表現' …)`"""
    s = read(script)
    m = re.search(r'^declare -A target=\(\n(.*?)^\)', s, re.S | re.M)
    if not m:
        return None
    return dict(re.findall(r"^\s*\[([A-Za-z0-9_.-]+)\]='([^']*)'", m.group(1), re.M))


# 狙いが「その台本が流す段」で決まる台本(落ちた段が狙いの段)
STAGE_TARGET = {'idp-sql': '段(idp-sql)', 'c2': '段(conn_c2.sh third)', 'xrelay-route': '段(route)'}


def table(script):
    """台本の壊しの一覧 → [(名, [(ファイル, 元の字)…], 狙い or None)]。狙い None は「表に無い」。段で決まる台本は '段'"""
    base = os.path.basename(script)
    key = base[:-len('-mutants.sh')]
    rows = []
    s = read(script)
    if key == 'du':
        blk = s[s.index('declare -A mut=('):]
        blk = blk[:blk.index('\n)\n')]
        for m in re.finditer(r"^\s*\[(M\d+)\]='", blk, re.M):
            rows.append((m.group(1), [], 'du.mjs'))
        return rows
    if key == 'engine':
        for m in re.finditer(r'^mutant (\S+) (\S+) ', s, re.M):
            rows.append((m.group(1), [(os.path.join(front, 'src', m.group(2) + '.erl'), None)], 'dleam_engine_test'))
        return rows
    tg = targets_of(script)
    for it in bash_arrays(script):
        parts = it.split('@@')
        name = parts[0]
        if key == 'move-front':
            p = infra + ('/ledger-recrypt.escript' if name.startswith('recrypt-') else '/tenant-move.sh')
            trip = [(p, parts[1])]
            target = '段(tenant-role.sh)'
        elif key == 'screen-front':
            rest = parts[1:]
            trip = [(os.path.normpath(front + '/src/' + rest[i]), rest[i + 1]) for i in range(0, len(rest) - 1, 3)]
            target = '段(screen-front / gleam test)'
        elif key in STAGE_TARGET:
            assert len(parts) >= 4, (script, name, len(parts))
            trip = [(front + '/src/' + parts[1], parts[2])]
            target = STAGE_TARGET[key]
        else:
            assert len(parts) in (4, 5), (script, name, len(parts))
            trip = [(front + '/src/' + parts[1], parts[2])]
            if tg is not None:
                target = tg.get(name)            # eunit の項の名(表の外)
            elif len(parts) == 5:
                target = parts[4] or None        # 試しの番号(その試しだけを流す)
            else:
                target = None
        rows.append((name, trip, target))
    return rows


def scripts():
    only = os.environ.get('MUTANTS_ONLY')            # 台本の名の正規表現(mutants-count-test.sh が使う)
    return [s for s in sorted(glob.glob(os.path.join(ci, '*-mutants.sh')))
            if not only or re.search(only, os.path.basename(s)[:-len('-mutants.sh')])]


def static():
    total = {'KILLED': 0, 'BROKEN': 0}
    rc = 0
    for sc in scripts():
        base = os.path.basename(sc)
        rows = table(sc)
        bad = []
        seen = set()
        for name, trip, target in rows:
            if name in seen:
                bad.append((name, '名が 2 回ある'))
            seen.add(name)
            for p, frm in trip:
                if frm is None:
                    if not os.path.isfile(p):
                        bad.append((name, '%s が無い' % os.path.basename(p)))
                    continue
                if not os.path.isfile(p):
                    bad.append((name, '%s が無い' % os.path.basename(p)))
                    continue
                c = read(p).count(frm)
                if c != 1:
                    bad.append((name, '元の字が %s に %d 回(1 回でない。NOMATCH):%s' % (os.path.basename(p), c, frm[:60].strip())))
            if not target:
                bad.append((name, '狙いの試しが表に無い'))
            elif target not in ('du.mjs',):
                try:
                    re.compile(target)
                except re.error as e:
                    bad.append((name, '狙いの正規表現が不正:%s' % e))
        n = len(rows)
        for name, why in bad:
            print('BROKEN %s %s :: %s' % (base[:-len('-mutants.sh')], name, why))
        print('%s: %d 件 KILLED/未流し %d / BROKEN %d(静的:元の字・狙いの表だけ。流して落ちるかは run)' % (base, n, n - len({b[0] for b in bad}), len({b[0] for b in bad})))
        total['BROKEN'] += len({b[0] for b in bad})
        total['KILLED'] += n - len({b[0] for b in bad})
        if bad:
            rc = 1
    print('mutants-count static: 表 %d 件のうち BROKEN %d' % (total['KILLED'] + total['BROKEN'], total['BROKEN']))
    return rc


STD = re.compile(r'^\s*(KILLED|MISSED|BROKEN|WRONG|NOMATCH|BUILD_FAIL|ERLC_FAIL|caught|SKIPPED)\s+(\S+)(.*)$')


def parse(script_name, log):
    sc = os.path.join(ci, script_name + '-mutants.sh')
    rows = table(sc)
    names = [r[0] for r in rows]
    res = {}
    stop = None
    for line in read(log).splitlines():
        line = line.rstrip()
        if re.match(r'^(STOP|FAIL 今の木|M\d+: (sed が|build が))', line):
            m = re.match(r'^(M\d+): (sed が|build が)(.*)$', line)
            if m:
                res[m.group(1)] = 'BROKEN'
            else:
                stop = line[:160]
            continue
        m = re.match(r'^(M\d+): rc=(\d+)', line)               # du
        if m:
            res[m.group(1)] = 'KILLED' if m.group(2) != '0' else 'MISSED'
            continue
        m = re.match(r'^ok   (\S+) ── 落ちた', line)            # engine
        if m:
            res[m.group(1)] = 'KILLED'
            continue
        m = re.match(r'^FAIL (\S+) ── (.*)$', line)
        if m and m.group(1) in names:
            res[m.group(1)] = 'MISSED' if '壊したのに' in m.group(2) else 'BROKEN'
            continue
        m = STD.match(line)
        if not m:
            continue
        word, name, rest = m.groups()
        if name not in names:
            continue
        st = {'caught': 'KILLED', 'NOMATCH': 'BROKEN', 'BUILD_FAIL': 'BROKEN', 'ERLC_FAIL': 'BROKEN', 'SKIPPED': 'BROKEN'}.get(word, word)
        if st == 'KILLED' and re.search(r'BUILD_FAIL|ERLC_FAIL', rest):
            st = 'BROKEN'                                          # 古い台本は build が通らない壊しも KILLED と書いた
        if st == 'KILLED' and re.search(r'狙い=ok', rest) is None and script_name in EUNIT_TARGETED:
            st = 'BROKEN'                                          # 狙いの判定を通っていない KILLED(旧い形の行)は数えない
        res[name] = st
    count = {'KILLED': 0, 'MISSED': 0, 'BROKEN': 0, 'WRONG': 0}
    rc = 0
    for n in names:
        st = res.get(n)
        if st is None:
            print('BROKEN %s %s :: 結果の行が無い(流れなかった)' % (script_name, n)); st = 'BROKEN'
        elif st != 'KILLED':
            print('%s %s %s' % (st, script_name, n))
        count[st] += 1
    if stop:
        print('BROKEN %s :: 台本が止まった(%s)' % (script_name, stop)); rc = 1
    print('%s: %d 件 KILLED %d / MISSED %d / BROKEN %d / WRONG %d' % (script_name, len(names), count['KILLED'], count['MISSED'], count['BROKEN'], count['WRONG']))
    return 1 if (rc or count['MISSED'] or count['BROKEN'] or count['WRONG']) else 0


EUNIT_TARGETED = {os.path.basename(s)[:-len('-mutants.sh')] for s in scripts() if 'mut_judge' in read(s)}

if __name__ == '__main__':
    if len(sys.argv) >= 2 and sys.argv[1] == 'static':
        sys.exit(static())
    if len(sys.argv) == 4 and sys.argv[1] == 'parse':
        sys.exit(parse(sys.argv[2], sys.argv[3]))
    print(__doc__)
    sys.exit(2)
