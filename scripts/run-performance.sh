#!/bin/sh
set -eu
mkdir -p bin/performance-runs
out=$(mktemp -d bin/performance-runs/run-XXXXXXXX)
echo "performance_results=$out"
status=0
sh scripts/test-offline.sh --events "$out/go-test.jsonl" -run '^Test(AgentComparison(Pairs|Risk)|Performance(Orders|ComputeBurst|PendingCleanup)|ComputeResourceA18|ComputeLifecycleA17(TimeoutAndCancel|Quarantine))$' || status=$?
python3 -I -B scripts/performance.py "$out/go-test.jsonl" --output "$out" || status=1
exit "$status"
