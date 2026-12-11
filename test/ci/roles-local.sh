#!/usr/bin/env bash
# infra/tenant-role.sh・infra/ledger-provision.sh を、root も /etc/dleam も要らない形で手元の cluster に流す(CI と infra/test 用。
# provision-local.sh と同じ形:infra/ の写しを lib.sh の手元の形(DLEAM_INFRA_LOCAL=1)で流し、台の固定の値だけを sed で替える)。
#
#   roles-local.sh <socket dir> <port> <pg bin dir> <state dir> <tenant-role|ledger-provision> [引数...]
# env ROLE_SH_SRC:tenant-role.sh の代わりに流す写し(守りを外した形で試しが落ちることを見るため)。superuser は postgres(password postgres)。
# 前段が見る forget の dir は <state dir>/forget(あれば。無ければ WARN)。
set -euo pipefail
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
infra=$(cd "$here/../../../infra" && pwd)
sockdir=${1:?}; port=${2:?}; pgbin=${3:?}; state=${4:?}; what=${5:?}; shift 5
work=$state/infra-roles
mkdir -p "$work/ledger" "$state"
cp "$infra/hosts.env" "$infra/lib.sh" "$infra/ledger-provision.sh" "$infra/screen-key.sh" "$work/"
cp "$infra/ledger/dleam_ledger.sql" "$infra/ledger/dleam_ledger_reader.sql" "$work/ledger/"
cp "${ROLE_SH_SRC:-$infra/tenant-role.sh}" "$work/tenant-role.sh"
sed -i -e "s|^DATA_PORT=.*|DATA_PORT=$port|" "$work/hosts.env"
sed -i -e "s|^DLEAM_DIR=.*|DLEAM_DIR=$state|" "$work/lib.sh"
grep -qx "DLEAM_DIR=$state" "$work/lib.sh" || { echo "lib.sh の置き換えが効いていない" >&2; exit 1; }
case $what in tenant-role|ledger-provision) ;; *) echo "知らない script: $what" >&2; exit 2;; esac
DLEAM_FORGET_DIR=${DLEAM_FORGET_DIR:-$state/forget} \
DLEAM_INFRA_LOCAL=1 DLEAM_LOCAL_PG_BIN=$pgbin DLEAM_LOCAL_HOME=$state DLEAM_LOCAL_SOCK=$sockdir DLEAM_LOCAL_PORT=$port PGUSER=postgres PGPASSWORD=postgres \
  exec bash "$work/$what.sh" "$@"
