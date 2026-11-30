#!/usr/bin/env python3
"""Run the predeclared replay window and keep failed and incomplete observations."""
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[1]
PLAN = ROOT / "evals/fixtures/bounded-operations-v1.json"
WINDOW = "TestBoundedOperationsWindow"
GUARD = "TestBoundedOrderGuard"
GUARDS = ("changed_price", "reused_submit", "unknown_cancel", "reused_cancel", "closed_window")
RECEIPTS = ("opened", "research", "research", "approved", "unknown", "disconnected", "offline_fill", "reconnected",
            "reader_restarted", "order_closed", "compute_cancelled", "compute_recovered", "compute_healthy",
            "actions_closed", "closing_stream", "closed", "services_stopped")


def collect(raw):
    rows, actions, failures = [], {}, []
    pending = ""
    if raw.is_file():
        with raw.open() as lines:
            for number, line in enumerate(lines, 1):
                try:
                    event = json.loads(line)
                except ValueError:
                    failures.append(f"unreadable Go event at line {number}")
                    pending = ""
                    continue
                name, action = event.get("Test", ""), event["Action"]
                if name and action in {"run", "pass", "skip", "fail"}:
                    actions.setdefault(name, []).append(action)
                if name != WINDOW or action != "output":
                    continue
                # test2json can split one test log line across multiple Output events.
                for part in event["Output"].splitlines(keepends=True):
                    pending += part
                    if not pending.endswith("\n"):
                        continue
                    out, pending = pending.strip(), ""
                    match = re.fullmatch(r"[\w.]+_test\.go:\d+: bounded_event=(.+)", out)
                    if match:
                        try:
                            receipt = json.loads(match[1])
                            if not isinstance(receipt["data"], dict) or not isinstance(receipt["elapsed_ms"], int) or not isinstance(receipt["event"], str):
                                raise ValueError("invalid receipt")
                            rows.append(receipt)
                        except (KeyError, ValueError, TypeError):
                            failures.append(f"invalid operating receipt at Go event {number}")
                    elif re.match(r"[\w.]+_test\.go:\d+: \S", out):
                        failures.append(out)
    if pending:
        failures.append("incomplete operating output line")
    return rows, actions, failures


def summarize(raw, protocol, status):
    plan = json.loads(protocol)
    rows, tests, errors = collect(raw)
    expected = {WINDOW, GUARD, *(GUARD + "/" + name for name in GUARDS)}
    if set(tests) != expected or any(actions != ["run", "pass"] for actions in tests.values()):
        errors.append("one or more required tests failed, were skipped or did not run")
    receipts = [r for r in rows if r["event"] != "sample"]
    if tuple(r["event"] for r in receipts) != RECEIPTS:
        errors.append("incomplete operating receipts")
    by_kind = {r["event"]: r for r in receipts}
    fingerprint = hashlib.sha256(protocol).hexdigest()
    if by_kind.get("opened", {}).get("data", {}).get("protocol_sha256") != fingerprint:
        errors.append("unmatched preregistered protocol")
    samples = [r for r in rows if r["event"] == "sample"]
    offsets = [r["elapsed_ms"] for r in samples]
    gaps = [b-a for a, b in zip(offsets, offsets[1:])]
    window = plan["window_seconds"] * 1000
    if (len(samples) != window // plan["sample_interval_ms"] + 1 or not gaps or
            offsets[0] > plan["max_sample_gap_ms"] or not window <= offsets[-1] <= window + plan["max_close_lag_ms"] or
            min(gaps) <= 0 or max(gaps) > plan["max_sample_gap_ms"]):
        errors.append("observation window or sampling coverage incomplete")
    actions_closed = by_kind.get("actions_closed", {}).get("elapsed_ms")
    if actions_closed is None or actions_closed > plan["action_deadline_seconds"] * 1000:
        errors.append("active phase did not close within its declared limit")
    research = [r["data"] for r in rows if r["event"] == "research"]
    if [r["run_id"] for r in research] != plan["research"]["runs"] or [r["status"] for r in research] != ["COMPLETED", "CANCELLED"]:
        errors.append("missing research outcomes")
    if any(r["provider"] != plan["research"]["provider"] or r["paid_nusd"] != 0 for r in research):
        errors.append("research outside the fixture boundary")
    study_cost = sum(r["totals"]["accounted_cost_nusd"] for r in research)
    closing = by_kind.get("closed", {}).get("data")
    wanted = {"research_runs": 2, "model_calls": 4, "tool_calls": 4, "proposals": 1, "approvals": 1, "intents": 1,
              "dispatch_claims": 1, "unresolved_orders": 0, "held_usdt": "0", "submit_receipts": 1,
              "cancel_receipts": 1, "external_orders": 1, "venue_fills": 1, "jobs": 3, "unclean_jobs": 0}
    if (not closing or any(closing.get(k) != v for k, v in wanted.items()) or
            closing.get("accounted_nusd") != study_cost or study_cost > plan["research"]["total_cost_limit_nusd"]):
        errors.append("closing effects or costs unverified")
    jobs = [r["data"] for r in rows if r["event"] in {"compute_cancelled", "compute_recovered", "compute_healthy"}]
    if ([j["state"] for j in jobs] != plan["compute"]["outcomes"] or len({j["run_id"] for j in jobs}) != 3 or
            any(j["cleanup_status"] != "CLEAN" or not j["container_absent"] for j in jobs)):
        errors.append("job outcomes and resource cleanup unverified")
    return {"schema": "bounded-operations-result/v1", "status": "PASS" if not errors and status == 0 else "FAIL",
            "exit_code": status, "protocol_sha256": fingerprint, "tests": tests, "errors": errors,
            "observed_ms": by_kind.get("closed", {}).get("elapsed_ms", max((r["elapsed_ms"] for r in rows), default=None)),
            "services_stopped_ms": by_kind.get("services_stopped", {}).get("elapsed_ms"), "actions_closed_ms": actions_closed,
            "sample_count": len(samples), "max_sample_gap_ms": max(gaps, default=None), "research": research,
            "closing": closing, "events": rows}


def main():
    dest = ROOT / "bin/bounded-runs"
    dest.mkdir(parents=True, exist_ok=True)
    run = Path(tempfile.mkdtemp(prefix="run-", dir=dest))
    print("bounded operating evidence:", run, flush=True)
    frozen = run / "protocol.json"
    shutil.copyfile(PLAN, frozen)
    raw = run / "go-test.jsonl"
    # All service endpoints, deploy credentials and both databases are owned by the drill.
    env = {k: v for k, v in os.environ.items() if not k.startswith("FIN_")}
    env.update(GOTOOLCHAIN="local", GOPROXY="off", GOSUMDB="off", GORACE="atexit_sleep_ms=0")
    head = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()
    dirty = bool(subprocess.check_output(["git", "status", "--porcelain"], cwd=ROOT, text=True))
    with tempfile.TemporaryDirectory(prefix="bounded-owner-") as tmp, (run / "run.log").open("x") as log:
        owner = Path(tmp) / "fixture"
        cmd = '. ./scripts/replay-db.sh\nprintf "%s\\n" "$cid" "$tmpdir" > "$2"\npython3 -I -B scripts/go-tests.py --events "$1" -tags=integration,operating_drill -timeout=120s -run "^TestBounded(OperationsWindow|OrderGuard)$" ./integration'
        proc = subprocess.run(["timeout", "--kill-after=30s", "600s", "sh", "-ec", cmd, "bounded-operations", str(raw), str(owner)],
                              cwd=ROOT, env=env, stdout=log, stderr=subprocess.STDOUT)
        fixture_cleanup = {}
        owned = owner.read_text().splitlines() if owner.exists() else []
        if len(owned) == 2 and re.fullmatch(r"[0-9a-f]{64}", owned[0]) and Path(owned[1]).is_absolute():
            absent = False
            try:
                listing = subprocess.run(["docker", "container", "ls", "-aq", "--no-trunc", "--filter", "id=" + owned[0]],
                                         env=env, text=True, capture_output=True, timeout=15)
                absent = listing.returncode == 0 and not listing.stdout.strip()
            except (OSError, subprocess.TimeoutExpired):
                pass
            fixture_cleanup = {"postgres_container_absent": absent,
                               "socket_directory_absent": not Path(owned[1]).exists()}
    report = summarize(raw, frozen.read_bytes(), proc.returncode)
    report["fixture_cleanup"] = fixture_cleanup
    if not fixture_cleanup or not all(fixture_cleanup.values()):
        report["status"] = "FAIL"
        report["errors"].append("fixture cleanup not verified")
    report.update(source_head=head, worktree_dirty=dirty)
    (run / "report.json").write_text(json.dumps(report, indent=2, ensure_ascii=False) + "\n")
    print(report["status"], "samples", report["sample_count"], "observed_ms", report["observed_ms"])
    for error in report["errors"]:
        print(error, file=sys.stderr)
    return int(report["status"] != "PASS")


if __name__ == "__main__":
    sys.exit(main())
