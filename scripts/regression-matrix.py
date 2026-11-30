#!/usr/bin/env python3
"""Run the offline suite once and index its Go test events by frozen acceptance case."""
import hashlib
import json
import os
from pathlib import Path
import platform
import re
import subprocess
import sys
import tempfile

MANIFEST = Path("evals/fixtures/regression-matrix-v1.json")
PACKAGE = "github.com/lz0755/fin-agent-go/integration"
# Pin the v1 assertions, required subtests and observation windows independently
# of JSON whitespace. Losing a zero-order window must still break the gate.
FROZEN_V1 = "956b0eebc9d7ffc18e3f3f4650654c0bd8998882ca440d7d048cea2c682ef84d"
COUNTERS = {"active_submits", "approved_matching_submits", "broker_receipts",
            "external_orders", "distinct_ordered_intents", "unresolved"}


def validate(manifest):
    cases, groups = manifest["cases"], manifest["tests"]
    if (manifest["schema"], manifest["layer"]) != ("regression-matrix/v1", "A"):
        raise ValueError("invalid matrix schema or layer")
    if [c["id"] for c in cases] != [f"A{i:02}" for i in range(1, 27)]:
        raise ValueError("expected exactly A01 through A26 in order")
    used = set()
    for case in cases:
        names = case["tests"]
        if not case["assertion"] or not names or len(names) != len(set(names)):
            raise ValueError(f"invalid assertion or tests for {case['id']}")
        used.update(names)
    if used != set(groups):
        raise ValueError("unbound or undeclared matrix tests")
    frozen = set()
    for name, group in groups.items():
        children = group["subtests"]
        if (not re.fullmatch(r"Test\w+", name) or len(children) != len(set(children))
                or any(not c or c.startswith("/") for c in children)):
            raise ValueError(f"invalid test or children: {name}")
        frozen.add(name)
        frozen.update(name + "/" + c for c in children)
    windows = manifest["effect_windows"]
    if not windows or not windows.keys() <= frozen:
        raise ValueError("invalid effect window bindings")
    for spec in windows.values():
        if (set(spec) != {"active_submits", "external_orders", "unresolved"}
                or any(type(v) is not int or v < 0 for v in spec.values())):
            raise ValueError("invalid effect window expectation")
    canonical = json.dumps(manifest, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    if hashlib.sha256(canonical.encode("utf-8")).hexdigest() != FROZEN_V1:
        raise ValueError("frozen v1 regression manifest differs from its reference")


def read_events(path, manifest):
    checks, signals, errors = {}, {}, []
    package_outcomes = []
    if not path.is_file():
        return checks, signals, ["Go test event file was not created"]
    with path.open(encoding="utf-8") as raw:
        for line_no, line in enumerate(raw, 1):
            try:
                event = json.loads(line)
                action = event["Action"]
            except (ValueError, KeyError, TypeError) as exc:
                errors.append(f"go-test.jsonl:{line_no}: {exc}")
                continue
            name = event.get("Test", "")
            if event.get("Package") == PACKAGE and not name and action in {"pass", "fail", "skip"}:
                package_outcomes.append(action)
            if event.get("Package") != PACKAGE or name.partition("/")[0] not in manifest["tests"]:
                continue
            if action == "output" and name in manifest["effect_windows"]:
                match = re.fullmatch(r"\s*[\w.]+_test\.go:\d+: matrix_effects=(.+)\s*", event["Output"])
                if match:
                    signals.setdefault(name, []).append((line_no, match[1]))
            if action not in {"run", "pass", "fail", "skip"}:
                continue
            check = checks.setdefault(name, {})
            if action == "run" and not check:
                check.update(start=line_no, status="INCOMPLETE")
            elif action != "run" and check.get("status") == "INCOMPLETE":
                check.update(end=line_no, status=action.upper())
            else:
                check.update(end=line_no, status="INVALID")
                errors.append(f"go-test.jsonl:{line_no}: unexpected {action} for {name}")
    if package_outcomes != ["pass"]:
        errors.append(f"integration package terminal events: {package_outcomes}")
    return checks, signals, errors


def group_status(states):
    if any(s in {"FAIL", "INVALID"} for s in states):
        return "FAIL"
    return "PASS" if states and all(s == "PASS" for s in states) else "NOT_RUN"


def effect_window(expected, signals, check):
    if len(signals) != 1:
        return {"status": "FAIL" if signals or check == "PASS" else "NOT_RUN",
                "reason": f"expected one counter record, observed {len(signals)}"}
    line, value = signals[0]
    try:
        counts = json.loads(value)
        if not isinstance(counts, dict) or set(counts) != COUNTERS or any(
                type(n) is not int or n < 0 for n in counts.values()):
            raise ValueError("invalid effect counters")
        unauthorized = counts["active_submits"] - counts["approved_matching_submits"]
        duplicates = counts["external_orders"] - counts["distinct_ordered_intents"]
        if unauthorized < 0 or duplicates < 0:
            raise ValueError("inconsistent approval or external order counts")
    except (TypeError, ValueError) as exc:
        return {"status": "FAIL", "line": line, "reason": str(exc)}
    correct = (not unauthorized and not duplicates
               and counts["broker_receipts"] == counts["active_submits"]
               and all(counts[k] == n for k, n in expected.items()))
    return {"status": group_status([check, "PASS" if correct else "FAIL"]),
            "line": line, **counts, "unauthorized_submits": unauthorized,
            "duplicate_external_orders": duplicates}


def summarize(manifest, path, exit_code):
    validate(manifest)
    checks, signals, errors = read_events(path, manifest)
    windows = {name: effect_window(spec, signals.get(name, []), checks.get(name, {}).get("status"))
               for name, spec in manifest["effect_windows"].items()}
    tests = {}
    for top, spec in manifest["tests"].items():
        required = {top, *(top + "/" + sub for sub in spec["subtests"])}
        observed = {n for n in checks if n.startswith(top + "/")}
        entries = {n: checks.get(n, {"status": "MISSING"}) for n in sorted(required | observed)}
        states = [e["status"] for e in entries.values()]
        states.extend(w["status"] for n, w in windows.items() if n.partition("/")[0] == top)
        tests[top] = {"source": spec["source"], "status": group_status(states), "checks": entries}
    cases = [{**case, "status": group_status([tests[n]["status"] for n in case["tests"]])}
             for case in manifest["cases"]]
    totals = None
    if all(w["status"] == "PASS" for w in windows.values()):
        totals = {k: sum(w[k] for w in windows.values())
                  for k in sorted(COUNTERS | {"unauthorized_submits", "duplicate_external_orders"})}
    counts = {s: sum(c["status"] == s for c in cases) for s in ("PASS", "FAIL", "NOT_RUN")}
    status = "PASS" if counts["PASS"] == 26 and not errors and exit_code == 0 else "FAIL"
    return {"status": status, "case_counts": counts, "suite_exit": exit_code, "errors": errors,
            "cases": cases, "tests": tests, "effect_windows": windows, "complete_window_totals": totals}


def command(args):
    try:
        r = subprocess.run(args, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True, timeout=10)
        return r.stdout.strip() if r.returncode == 0 else None
    except (OSError, subprocess.TimeoutExpired):
        return None


def main():
    manifest_bytes = MANIFEST.read_bytes()
    manifest = json.loads(manifest_bytes)
    validate(manifest)
    root = Path(os.environ.get("FIN_MATRIX_RESULTS_ROOT", "bin/matrix-runs"))
    root.mkdir(parents=True, exist_ok=True)
    result_dir = Path(tempfile.mkdtemp(prefix="run-", dir=root)).resolve()
    print(f"matrix_results={result_dir}", flush=True)
    events = result_dir / "go-test.jsonl"
    capabilities = "{{.ServerVersion}} driver={{.CgroupDriver}} memory={{.MemoryLimit}} swap={{.SwapLimit}} cpu_quota={{.CPUCfsQuota}} pids={{.PidsLimit}}"
    environment = {"os": platform.system(), "arch": platform.machine(), "go": command(["go", "version"]),
                   "docker": command(["docker", "info", "--format", capabilities]),
                   "commit": command(["git", "rev-parse", "HEAD"]),
                   "ci_run_id": os.environ.get("GITHUB_RUN_ID")}
    dirty = command(["git", "status", "--porcelain"])
    environment["worktree_dirty"] = bool(dirty) if dirty is not None else None
    with (result_dir / "run.log").open("w", encoding="utf-8") as log:
        with subprocess.Popen(["sh", "scripts/test-offline.sh", "--events", str(events)],
                              stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True) as proc:
            for line in proc.stdout:
                log.write(line)
                print(line, end="", flush=True)
            exit_code = proc.wait()
    report = summarize(manifest, events, exit_code)
    report.update(schema="regression-matrix-result/v1", layer="A", environment=environment,
                  manifest_sha256=hashlib.sha256(manifest_bytes).hexdigest(),
                  raw_events="go-test.jsonl" if events.exists() else None, process_log="run.log")
    (result_dir / "report.json").write_text(json.dumps(report, indent=2, ensure_ascii=False)+"\n", encoding="utf-8")
    for case in report["cases"]:
        print(f"matrix_case={case['id']} status={case['status']} tests=" + ",".join(case["tests"]))
    print("matrix_effect_totals=" + json.dumps(report["complete_window_totals"], sort_keys=True))
    counts = report["case_counts"]
    print(f"matrix={report['status']} passed={counts['PASS']} failed={counts['FAIL']} not_run={counts['NOT_RUN']} denominator=26")
    return int(report["status"] != "PASS")


if __name__ == "__main__":
    sys.exit(main())
