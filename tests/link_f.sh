#!/bin/sh
# No fallback to the host network. All rules vanish on namespace exit.
set -eu
exec unshare --user --map-root-user --net sh -ec '
  export XTABLES_LOCKFILE=/tmp/scalp-f-$$.lock
  ip link set lo up
  iptables -A OUTPUT -o lo -p tcp -m statistic --mode nth --every 100 --packet 99 -j DROP
  trap "iptables -nvxL OUTPUT" EXIT
  python3 -u -m tests.link_f
'
