#!/usr/bin/env bash
# 台の CPU の内訳の採取(infra/sampler/dleam-sample.py)を CI の台で通す。cluster.sh up の直後の状態から始める。
#
#   sampler.sh      env: DLEAM_PORT_A / DLEAM_PORT_B、DLEAM_FRONT_A
#
# 1. 前段に負荷をかけながら a(primary)と b(standby)を 2 秒ごとに 4 回採り、a に書く(書き先の候補の先頭は standby の b ──
#    読み取り専用の台を飛ばして a に書けること)
# 2. unit:別の cgroup(systemd-run --user --scope)で 1 コア分を回し続ける script の usage_usec の差が、周期の 1 コア分に近い
# 3. postgres:tenant-backend(index_db)・meter-write・background・exited-backends(居なくなった backend の取りこぼし)・
#    b の wal-apply が出る。新しい backend の CPU は 0 から数える
# 4. 書き先が止まった間は行をメモリに溜め、上限を超えた分を捨てて、戻った最初の書き込みで meter.gap(source = sampler)に件数を残す
# 5. 分類は role で決める:テナントが application_name = 'dleam-meter' にしても、その CPU は tenant-backend に数える
# 6. 溜めた行が引数の長さの上限(1 引数 128KB)を超えても書ける(SQL は stdin)。psql の時間切れは例外にならない
# 7. 1 時間の段(テナントの容量と表・索引の統計)と日次の view は sampler-daily.sh(最後に呼ぶ)
set -euo pipefail
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# 試しの台の port(61000〜65535 の内。ports.sh)
. "$here/ports.sh"
front_dir=$(cd "$here/../.." && pwd)
sampler=$front_dir/../infra/sampler/dleam-sample.py
cluster=$here/cluster.sh
port_a=$DLEAM_PORT_A
port_b=$DLEAM_PORT_B
front_a=$DLEAM_FRONT_A
sock=$("$cluster" sock)
ci=${DLEAM_CI_DIR:-$front_dir/.ci}
export PGPASSWORD=postgres

q() { psql -X -q -At -h "$sock" -p "$port_a" -U postgres -d dleam_meter -c "$1"; }
fail() { echo "FAIL sampler: $*" >&2; exit 1; }
conn() { echo "host=$sock port=$1 dbname=dleam_meter user=$2 password=$3"; }

q "truncate meter.cpu_sample, meter.gap" >/dev/null

# 負荷:前段に温かい文を流し続ける(tenant-backend と meter-write を動かす)+ 別の cgroup で 1 コア分回す
load() {
  local end=$((SECONDS + 9))
  while ((SECONDS < end)); do
    curl -s -o /dev/null -XPOST "localhost:$front_a/sql" -H 'Neon-Connection-String: postgres://t_index:index-pass@x/index_db' \
      -H 'Neon-Raw-Text-Output: true' -d '{"query":"select sum(x) from (select generate_series(1,300000) x) s"}'
  done
}
load &
load_pid=$!
unit_dir=
if command -v systemd-run >/dev/null && systemd-run --user --scope --quiet --unit=dleam-sample-test true 2>/dev/null; then
  systemd-run --user --scope --quiet --unit=dleam-sample-busy timeout 9 python3 -c 'while True: pass' &
  busy_pid=$!
  for _ in $(seq 1 30); do
    unit_dir=$(ls -d /sys/fs/cgroup/user.slice/user-"$(id -u)".slice/user@"$(id -u)".service/app.slice/dleam-sample-busy.scope 2>/dev/null || true)
    [[ -n $unit_dir ]] && break
    sleep 0.1
  done
fi
sleep 1.5

units=()
[[ -n $unit_dir ]] && units=(--unit "busy=$unit_dir")
a_inst="a,$(conn "$port_a" postgres postgres)"
b_inst="b,$(conn "$port_b" postgres postgres)"
targets=(--target "$(conn "$port_b" dleam_sampler sampler)" --target "$(conn "$port_a" dleam_sampler sampler)")
python3 "$sampler" --node a --storage-interval 0 --interval 2 --ticks 4 "${units[@]}" --instance "$a_inst" "${targets[@]}" 2> "$ci/sampler-a.log" &
pa=$!
python3 "$sampler" --node b --storage-interval 0 --interval 2 --ticks 4 --instance "$b_inst" "${targets[@]}" 2> "$ci/sampler-b.log" &
pb=$!
wait "$pa" "$pb" || fail "sampler が失敗した($ci/sampler-a.log)"
wait "$load_pid" 2>/dev/null || true
[[ -n ${busy_pid:-} ]] && wait "$busy_pid" 2>/dev/null || true

# 1 周期目は基準を採るだけなので 3 周期分
n=$(q "select count(distinct at) from meter.cpu_sample where node = 'a'")
[[ $n == 3 ]] || fail "a の周期が 3 でなく $n"
echo "ok   3 周期分が primary に入った(書き先の先頭の standby は飛ばした: $(grep -c 'write to target 0 failed' "$ci/sampler-a.log") 回)"
grep -q 'write to target 0 failed' "$ci/sampler-a.log" || fail "standby の b に書こうとして失敗する経路を通っていない"

if [[ -n $unit_dir ]]; then
  us=$(q "select round(avg(cpu_us)) from meter.cpu_sample where node = 'a' and scope = 'unit' and component = 'busy'")
  # 2 秒周期で 1 コア回し続ければ 2,000,000us 前後(timeout 9 秒の内)
  (( us > 1500000 && us < 2600000 )) || fail "unit busy の周期あたりの CPU が $us us"
  echo "ok   unit(別の cgroup で 1 コアを回す script)の周期あたりの CPU = $us us(2 秒周期)"
else
  echo "skip unit の確かめ(systemd-run --user が使えない)"
fi

tb=$(q "select coalesce(sum(cpu_us), 0) from meter.cpu_sample where node = 'a' and scope = 'postgres' and component = 'tenant-backend' and tenant = 'index_db'")
(( tb > 200000 )) || fail "tenant-backend(index_db)の CPU が $tb us"
echo "ok   tenant-backend(index_db)= $tb us"
for c in meter-write background exited-backends; do
  v=$(q "select count(*) from meter.cpu_sample where node = 'a' and scope = 'postgres' and component = '$c'")
  (( v >= 1 )) || fail "component $c の行が無い"
done
echo "ok   meter-write・background・exited-backends の行がある"
wa=$(q "select coalesce(sum(cpu_us), 0) from meter.cpu_sample where node = 'b' and scope = 'postgres' and component = 'wal-apply'")
v=$(q "select count(*) from meter.cpu_sample where node = 'b' and scope = 'postgres' and component = 'wal-apply'")
(( v >= 3 )) || fail "standby の wal-apply の行が $v"
echo "ok   standby b の wal-apply = $wa us($v 周期)"
ws=$(q "select count(*) from meter.cpu_sample where node = 'a' and scope = 'postgres' and component = 'wal-send'")
(( ws >= 1 )) || fail "primary の wal-send の行が無い"

# 4. 書き先が止まる
q "truncate meter.cpu_sample, meter.gap" >/dev/null
(sleep 2.5; psql -X -q -h "$sock" -p "$port_a" -U postgres -d postgres -c "alter role dleam_sampler nologin" >/dev/null
 sleep 4; psql -X -q -h "$sock" -p "$port_a" -U postgres -d postgres -c "alter role dleam_sampler login" >/dev/null) &
flap=$!
python3 "$sampler" --node a --storage-interval 0 --interval 1 --ticks 10 --max-buffer 12 --instance "$a_inst" \
  --target "$(conn "$port_a" dleam_sampler sampler)" 2> "$ci/sampler-gap.log" || fail "sampler(止まる試験)が失敗"
wait "$flap"
g=$(q "select coalesce(sum(lost_rows), 0) from meter.gap where source = 'sampler' and kind = 'cpu_sample' and reason = 'buffer_full'")
(( g > 0 )) || fail "捨てた件数が meter.gap に無い"
echo "ok   書き先が止まった間にメモリの上限を超えた分は捨て、meter.gap に $g 行と残した"
# 5. テナントが application_name を名乗っても meter-write に数えない
q "truncate meter.cpu_sample" >/dev/null
PGAPPNAME=dleam-meter PGPASSWORD=index-pass psql -X -q -h "$sock" -p "$port_a" -U t_index -d index_db \
  -c "set application_name = 'dleam-meter'" \
  -c "do \$\$ declare t timestamptz := clock_timestamp(); x bigint := 0;
      begin while clock_timestamp() < t + interval '4 s' loop x := x + 1; end loop; end \$\$" > "$ci/sampler-spoof-psql.log" 2>&1 &
spoof=$!
python3 "$sampler" --node a --storage-interval 0 --interval 1.5 --ticks 3 --instance "$a_inst" \
  --target "$(conn "$port_a" dleam_sampler sampler)" 2> "$ci/sampler-spoof.log" || fail "sampler(名乗りの試験)が失敗"
wait "$spoof" || true
mw=$(q "select coalesce(sum(cpu_us), 0) from meter.cpu_sample where node = 'a' and component = 'meter-write'")
tb=$(q "select coalesce(sum(cpu_us), 0) from meter.cpu_sample where node = 'a' and component = 'tenant-backend' and tenant = 'index_db'")
(( tb > 1000000 && mw < 300000 )) || fail "application_name を名乗ったテナントの CPU:tenant-backend $tb us、meter-write $mw us"
echo "ok   application_name = dleam-meter を名乗ったテナントの CPU は tenant-backend に数えた($tb us、meter-write $mw us)"

# 6. 溜めた行が多くても stdin で書け、時間切れでも落ちない
q "truncate meter.cpu_sample" >/dev/null
out=$(python3 - "$sampler" "$(conn "$port_a" dleam_sampler sampler)" <<'PY'
import importlib.util, sys, time
spec = importlib.util.spec_from_file_location("sample", sys.argv[1]); m = importlib.util.module_from_spec(spec); spec.loader.exec_module(m)
a = m.parse_args(["--node", "stdin-test", "--target", sys.argv[2], "--max-buffer", "100000"])
s = m.Sampler(a)
now = time.time()
rows = [(now - i, "postgres", f"c{i}", "tenant_with_a_long_name_" * 3, i, 10000) for i in range(3000)]
ok = s.flush(rows)
t = m.psql(sys.argv[2], "select pg_sleep(3)", timeout=1)
print(ok, len(s.buffer), t.returncode, t.stderr)
PY
)
[[ $out == "True 0 -1 psql timed out after 1 s" ]] || fail "stdin・時間切れの試験: $out"
n=$(q "select count(*) from meter.cpu_sample where node = 'stdin-test'")
[[ $n == 3000 ]] || fail "3000 行のうち $n 行"
echo "ok   3000 行(SQL $(( 3000 * 110 / 1024 ))KB 余り)を stdin で書けた。psql の時間切れは失敗として返った"
"$here/sampler-daily.sh"
echo "sampler: all passed"
