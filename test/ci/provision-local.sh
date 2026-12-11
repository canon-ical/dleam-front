#!/usr/bin/env bash
# infra/tenant-provision.sh を、root も /etc/dleam も要らない形で手元の cluster に流す(CI 用)。
# infra/ の script の写しを、lib.sh の手元の形(DLEAM_INFRA_LOCAL=1:root も runuser も使わず、PG の bin・socket の dir を
# 環境変数で指す)で流し、台の固定の値(port・/etc/dleam)だけを sed で替えるので、払い出しの SQL と password の扱いは本物のまま。
#
#   provision-local.sh <socket dir> <port> <pg bin dir> <state dir> <name> [tenant-provision.sh の引数...]
# 接続情報は <state dir>/tenants/<name>.env と <name>.ddl.env。superuser は postgres(password postgres)。
set -euo pipefail
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
infra=$(cd "$here/../../../infra" && pwd)
sockdir=${1:?}; port=${2:?}; pgbin=${3:?}; state=${4:?}; shift 4
work=$state/infra
rm -rf "$work"; mkdir -p "$work" "$state"
cp "$infra/hosts.env" "$infra/lib.sh" "$infra/extensions.env" "$infra/extschema.sh" "$infra/tenant-provision.sh" "$infra/screen-key.sh" \
  "$infra/tenant-cost.sh" "$infra/du.env" "$work/"
mkdir -p "$work/cost"; cp "$infra/cost/tenant-cost.sql" "$work/cost/"
sed -i -e "s|^DATA_PORT=.*|DATA_PORT=$port|" "$work/hosts.env"
sed -i -e "s|^DLEAM_DIR=.*|DLEAM_DIR=$state|" "$work/lib.sh"
sed -i -e 's|install -d -m 700 -o root -g root|install -d -m 700|' "$work/tenant-provision.sh"
grep -qx "DLEAM_DIR=$state" "$work/lib.sh" || { echo "lib.sh の置き換えが効いていない" >&2; exit 1; }
DLEAM_INFRA_LOCAL=1 DLEAM_LOCAL_PG_BIN=$pgbin DLEAM_LOCAL_HOME=$state DLEAM_LOCAL_SOCK=$sockdir DLEAM_LOCAL_PORT=$port PGUSER=postgres PGPASSWORD=postgres \
  exec bash "$work/tenant-provision.sh" "$@"
