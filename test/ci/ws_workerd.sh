#!/usr/bin/env bash
# workerd(wrangler dev)の Worker から、対話の口(/v2)へ Kysely の取引を 1 本流す(設計 06「6-2」の workerd の 1 本)。
#   env:FRONT_A(前段の port)、DLEAM_WRANGLER(wrangler の path。無ければ npx の手元の wrangler を探す)、
#        DLEAM_WS_WORKERD_PORT(ports.sh、+1 は inspector)。wrangler が無ければ skip と出す(黙って通さない)
set -euo pipefail
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# 試しの台の port(61000〜65535 の内。ports.sh)
. "$here/ports.sh"
dir=$here/../compat/workerd
port=$DLEAM_WS_WORKERD_PORT
front=${FRONT_A:-$DLEAM_FRONT_A}
wrangler=${DLEAM_WRANGLER:-}
if [[ -z $wrangler ]]; then
  for c in "$here/../compat/node_modules/.bin/wrangler" "$HOME/yumemism-os/worker/node_modules/.bin/wrangler"; do
    [[ -x $c ]] && { wrangler=$c; break; }
  done
fi
if [[ -z $wrangler ]]; then echo "skip: wrangler not found (set DLEAM_WRANGLER)"; exit 0; fi
log=$(mktemp)
cd "$dir"
# 前景の 1 つの command の中で起こし、問いを流し、止める。wrangler は子に workerd を起こすので、自分の process group
# で起こして group ごと止める(wrangler だけ止めると workerd が port を握ったまま残る)
setsid "$wrangler" dev --local --ip 127.0.0.1 --port "$port" --inspector-port $((port + 1)) \
  --var "TENANT_URL:postgresql://t_ws:ws-pass@127.0.0.1:$front/ws_db" > "$log" 2>&1 &
pid=$!
trap 'kill -- -$pid 2>/dev/null || true; wait $pid 2>/dev/null || true; rm -f "$log"' EXIT
for _ in $(seq 1 150); do
  curl -s -o /dev/null "http://127.0.0.1:$port/" && break
  kill -0 $pid 2>/dev/null || { cat "$log"; exit 1; }
  sleep 0.2
done
body=$(curl -s "http://127.0.0.1:$port/")
echo "$body"
"$wrangler" --version | tail -n 1 | sed 's/^/wrangler /'
[[ $body == *'"ok":true'* ]] || { tail -n 40 "$log"; exit 1; }
echo "workerd transaction ok"
