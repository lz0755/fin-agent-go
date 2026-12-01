#!/bin/sh
set -eu
. ./scripts/replay-db.sh
if [ "$#" -ge 2 ] && [ "$1" = --events ]; then
    events=$2
    shift 2
    python3 scripts/go-tests.py --events "$events" -tags=integration "$@" ./integration
    if [ "$#" -gt 0 ]; then exit 0; fi
elif [ "$#" -gt 0 ]; then
    python3 scripts/go-tests.py -tags=integration "$@" ./integration
    exit 0
else
    python3 scripts/go-tests.py -tags=integration ./integration
fi
python3 scripts/restart-probe.py "$root" "$tmpdir"
