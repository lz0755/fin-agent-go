#!/usr/bin/env python3
"""Print a repeatable summary and fail if the gate ran zero tests or skipped tests."""
from contextlib import nullcontext
import json
import subprocess
import sys

args = sys.argv[1:]
raw = nullcontext(None)
if args[:1] == ["--events"]:
    raw = open(args[1], "x", encoding="utf-8")
    args = args[2:]
cmd = ["go", "test", "-mod=readonly", "-count=1", "-json", *args]
top = set()
sub = set()
skipped = []
with raw as events, subprocess.Popen(cmd, stdout=subprocess.PIPE, text=True) as process:
    for line in process.stdout:
        if events is not None:
            events.write(line)
        event = json.loads(line)
        test = event.get("Test")
        pair = (event["Package"], test) if test else None
        if event["Action"] == "pass" and test:
            (sub if "/" in test else top).add(pair)
        if event["Action"] == "skip" and test:
            skipped.append(pair)
        if event["Action"] in {"output", "build-output"}:
            print(event["Output"], end="")
    status = process.wait()
print(f"top_level_pass={len(top)} subtest_pass={len(sub)} skipped={len(skipped)}")
sys.exit(status or int(not top or bool(skipped)))
