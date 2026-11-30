#!/bin/sh
set -eu
. ./scripts/replay-db.sh
if [ "$#" -gt 0 ]; then
    python3 scripts/go-tests.py -tags=integration "$@" ./integration
    exit 0
fi
python3 scripts/go-tests.py -tags=integration ./integration
python3 scripts/restart-probe.py "$root" "$tmpdir"
