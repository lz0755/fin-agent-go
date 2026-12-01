#!/bin/sh
set -eu
python3 -I -B scripts/research-corpus.py
mkdir -p bin/corpus-runs
out=$(mktemp -d bin/corpus-runs/run-XXXXXXXX)
echo "corpus_results=$out"
status=0
sh scripts/test-offline.sh --events "$out/go-test.jsonl" -run '^TestResearchCorpus' || status=$?
if [ -f "$out/go-test.jsonl" ]; then
    python3 -I -B scripts/research-corpus.py --report "$out/go-test.jsonl" > "$out/report.json" || status=1
else
    echo "Go test event file missing: $out/go-test.jsonl" >&2
    exit 1
fi
exit "$status"
