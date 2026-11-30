#!/bin/sh
set -eu
. ./scripts/replay-db.sh
if [ "$#" -eq 2 ] && [ "$1" = --events ]; then
    python3 scripts/go-tests.py --events "$2" -tags=integration ./integration
elif [ "$#" -gt 0 ]; then
    python3 scripts/go-tests.py -tags=integration "$@" ./integration
    exit 0
else
    python3 scripts/go-tests.py -tags=integration ./integration
fi
python3 scripts/restart-probe.py "$root" "$tmpdir"
