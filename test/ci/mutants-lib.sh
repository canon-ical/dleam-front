# shellcheck shell=bash
# 壊しの台本(*-mutants.sh)の共通の部品(source して使う)。契約 2026-12-03_02 K1 #3。
#
# 壊しの表の形(README の「壊しの表」):`名@@ファイル@@元の字@@替えの字@@狙いの試し`。狙いの試しは、その壊しが落とすはずの試しの名
#   - eunit の module を丸ごと流す台本(pool-age・peer-profile・tx-conn・xrelay・screen-deploy・mem-close):表の外の `declare -A target=([名]='試しの名の正規表現')`
#     (eunit の項の名。`|` で並べる)。落ちた項の名が 1 つでも狙いに入れば KILLED、入らなければ WRONG
#   - 狙いの試しだけを流す台本(c4・c5・c7・c9・conn-c1・listen-c3・meter-c6):表の 5 つ目が試しの番号(流すのがその試しだけなので、落ちれば狙いで落ちた)
#   - 段を流す台本(idp-sql・c2・xrelay-route・move-front・screen-front):狙いは台本の段(落ちた段が狙いの段。mutants-count.py の STAGE_TARGET と README)
# 結果の行(mutants-count.sh が数える):
#   KILLED <名> :: …    狙いの試しで落ちた(壊しを捉えている)
#   MISSED <名> :: …    壊しても通った(守りの試しが捉えていない)
#   BROKEN <名> :: …    壊せていない(元の字が src に 1 回でない = NOMATCH、build が通らない = BUILD_FAIL、狙いが表に無い)
#   WRONG  <名> :: …    狙いと違う試しで落ちた(壊しでなく別の所で落ちている、または狙いの表が古い)

# mut_failed_tests <log> <module>:eunit の verbose の log から落ちた(*failed* か *timed out*)試しの名(一意、空白区切り)。
# *failed* は試しの始まりの行(`  <module>[:行]: <名>...`。generator の項は `<module>:行: <名>...` の名が関数名でなく項の題)の後に、間に試しの出力を挟んで来るので、最後に始まった試しの名を拾う
mut_failed_tests() {
  awk -v mod="$2" 'index($0, "  " mod) == 1 { cur = ""; if (match($0, /: -?[A-Za-z0-9_]+(\/|\.\.\.)/)) { cur = substr($0, RSTART + 2, RLENGTH - 2); sub(/(\/|\.\.\.)$/, "", cur); sub(/^-/, "", cur) } }
    /\*failed\*|\*timed out\*/ { if (cur != "") print cur }' "$1" | sort -u | tr '\n' ' '
}

# mut_judge <名> <eunit の結果の行(rc=… か BUILD_FAIL・ERLC_FAIL)> <落ちた項(空白区切り)> <狙い(正規表現)> → 結果の行を出す。KILLED 以外は return 1
mut_judge() {
  local name=$1 r=$2 f=$3 tg=$4
  case $r in
    BUILD_FAIL*|ERLC_FAIL*) echo "BROKEN $name :: build が通らない($r)"; return 1;;
    rc=0*) echo "MISSED $name :: $r"; return 1;;
  esac
  if [ -z "$tg" ]; then echo "BROKEN $name :: 狙いの試しが表に無い($r :: 落ちた項 $f)"; return 1; fi
  if grep -qE "^($tg)\$" <<<"$(tr ' ' '\n' <<<"$f")"; then echo "KILLED $name :: $r :: 狙い=ok :: 落ちた項 $f"; return 0; fi
  echo "WRONG $name :: 狙いの試しで落ちていない(狙い:$tg、落ちた項:${f:-無し} ── $r)"; return 1
}
