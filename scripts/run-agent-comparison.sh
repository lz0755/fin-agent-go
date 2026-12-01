#!/bin/sh
set -eu
mkdir -p bin/comparison-runs
out=$(mktemp -d bin/comparison-runs/run-XXXXXXXX)
echo "comparison_results=$out"
status=0
sh scripts/test-offline.sh --events "$out/go-test.jsonl" -run '^TestAgentComparison' || status=$?
python3 -I -B scripts/agent-comparison.py "$out/go-test.jsonl" --output "$out" || status=1
exit "$status"
