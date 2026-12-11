# 前段の CI の試しの台の port を 1 か所で決める(source して使う。run.sh と各段の script が読む)。
#
# 全部 DLEAM_CI_PORT_BASE(既定 61800)からの差で決め、61000〜65535 の内に置く。母艦の ephemeral の範囲
# (/proc/sys/net/ipv4/ip_local_port_range = 32768〜60999)の中に置くと、他の process の出の source port と当たって
# cluster-up・route が could not create listen socket・Eaddrinuse で落ちる(庵野の切り分け、tech
# _contract/2026-11-19_02/deploy/front-ci.md)。
#
#   手元(母艦の yumemism):DLEAM_CI_PORT_BASE=61800 → 61811〜61899
#   全段 CI(runner):      .forgejo/workflows/front.yml の env: で 63800 → 63811〜63899(手元と並べて走らせても当たらない)
#   pg の CI は pg/ci/run.sh の DLEAM_PG_PORT_BASE(手元 62600 → 62601〜63211、runner 64600 → 64601〜65211)
#
# 個々の変数を env で渡せばそれが先に効く(runner の unit の Environment= の DLEAM_PORT_A 等は front.yml の env: が上書きする)。
#
#   base+11〜13  DLEAM_PORT_A / _B / _W        台 a・b・w
#   base+21・22  DLEAM_FRONT_A / _B            前段 a・b(HTTP・/v2)
#   base+31・32  DLEAM_WS_PEER_A / _B          前段の内向きの口(127.0.0.2・127.0.0.3 で受ける)
#   base+37      段 screen-front の JWKS(IdP の代わりの python の http.server。screen-front.sh)
#   base+35      SMOKE_PORT                    yumemi-bench の smoke の workerd
#   base+41〜43  DLEAM_TCP_A / _B / _SUB       前段の TCP の口と、段 tcp の subscriber の台
#   base+50〜64  DLEAM_ROUTE_PORT_BASE         段 route の c2 の台・前段・ws_peer・mTLS・DO(+inspector)・TCP の口(route.sh)
#   base+71・72  DLEAM_WS_WORKERD_PORT         段 ws-workerd の wrangler dev(+1 は inspector)
#   base+81・82  DLEAM_DDL_PORT_D / _S         段 ddl の Dleam の build の台(dleam-cluster.sh)
#   base+91      DLEAM_DDL_FRONT               段 ddl の Dleam の台の前段
#   base+95・96  DLEAM_TEST_STREAMS_PORT       guard-streams.sh(CI の段ではない。+1 も使う)
#   base+97・98  DLEAM_ROLES_PORT / _2         段 roles-script(infra/test/tenant-role.sh)の台 1・2(role の発行の台本と移しの試し。使い捨てのクラスタ)
#   base+99      DLEAM_ROLES_ROUTE_PORT        同じ試しの経路表の代わり(infra/test/tenant-role-route-stub.py)
#
# node の試し(test/compat/*.mjs・test/limits/*.mjs)の直書きの既定は base 61800 の値(run.sh から流すときは env で渡る)。
_dleam_pb=${DLEAM_CI_PORT_BASE:-61800}
if (( _dleam_pb < 61000 || _dleam_pb + 99 > 65535 )); then
  echo "DLEAM_CI_PORT_BASE=$_dleam_pb は 61000〜65436 の外(ephemeral の範囲 32768〜60999 を避ける)" >&2
  return 1 2>/dev/null || exit 1
fi
export DLEAM_CI_PORT_BASE=$_dleam_pb
export DLEAM_PORT_A=${DLEAM_PORT_A:-$((_dleam_pb + 11))}
export DLEAM_PORT_B=${DLEAM_PORT_B:-$((_dleam_pb + 12))}
export DLEAM_PORT_W=${DLEAM_PORT_W:-$((_dleam_pb + 13))}
export DLEAM_FRONT_A=${DLEAM_FRONT_A:-$((_dleam_pb + 21))}
export DLEAM_FRONT_B=${DLEAM_FRONT_B:-$((_dleam_pb + 22))}
export DLEAM_WS_PEER_A=${DLEAM_WS_PEER_A:-$((_dleam_pb + 31))}
export DLEAM_WS_PEER_B=${DLEAM_WS_PEER_B:-$((_dleam_pb + 32))}
export SMOKE_PORT=${SMOKE_PORT:-$((_dleam_pb + 35))}
export DLEAM_TCP_A=${DLEAM_TCP_A:-$((_dleam_pb + 41))}
export DLEAM_TCP_B=${DLEAM_TCP_B:-$((_dleam_pb + 42))}
export DLEAM_TCP_SUB=${DLEAM_TCP_SUB:-$((_dleam_pb + 43))}
export DLEAM_ROUTE_PORT_BASE=${DLEAM_ROUTE_PORT_BASE:-$((_dleam_pb + 50))}
export DLEAM_WS_WORKERD_PORT=${DLEAM_WS_WORKERD_PORT:-$((_dleam_pb + 71))}
export DLEAM_DDL_PORT_D=${DLEAM_DDL_PORT_D:-$((_dleam_pb + 81))}
export DLEAM_DDL_PORT_S=${DLEAM_DDL_PORT_S:-$((_dleam_pb + 82))}
export DLEAM_DDL_FRONT=${DLEAM_DDL_FRONT:-$((_dleam_pb + 91))}
export DLEAM_TEST_STREAMS_PORT=${DLEAM_TEST_STREAMS_PORT:-$((_dleam_pb + 95))}
export DLEAM_ROLES_PORT=${DLEAM_ROLES_PORT:-$((_dleam_pb + 97))}
export DLEAM_ROLES_PORT_2=${DLEAM_ROLES_PORT_2:-$((_dleam_pb + 98))}
export DLEAM_ROLES_ROUTE_PORT=${DLEAM_ROLES_ROUTE_PORT:-$((_dleam_pb + 99))}
unset _dleam_pb
