#!/usr/bin/env python3
"""Rebuild two committed source trees and drill a replay deployment using prepared inputs."""
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[1]
PREVIOUS = "03da2b108506e00d5a49540ddb8d36d5e3bd7341"
IMAGES = ("indicator", "fixed-indicators", "contract-isolation", "contract-invalid", "lifecycle-fixture", "resource-fixture")
PROGRAMS = ("fin-agent", "capability", "fin-research-worker", "compute-executor", "replay-demo")
UPGRADE = "TestInstalledUpgradeAndSameVersionRestore"
OTHER = ("TestReplayRestoreKilledBeforeFreeze", "TestReplayRestoreMissingAndDamagedSnapshots",
         "TestReplayRestoreRejectsOtherTargetsAndCorruptDump", "TestReplayRestoreUpgradeFrom013",
         "TestMigrationLockAndDrift", "TestResearchApprovalSessionAndLegacy")
REPLAY_DB = '. ./scripts/replay-db.sh\n'


def output(args, cwd, env):
    return subprocess.check_output(args, cwd=cwd, env=env, text=True, timeout=120).strip()


def digest(path):
    with path.open("rb") as reader:
        return hashlib.file_digest(reader, "sha256").hexdigest()


def export(rev, dest, env):
    commit = output(["git", "rev-parse", "--verify", rev + "^{commit}"], ROOT, env)
    tree = output(["git", "rev-parse", commit + "^{tree}"], ROOT, env)
    dest.mkdir()
    tar = dest.with_suffix(".tar")
    subprocess.run(["git", "archive", "-o", tar, commit], cwd=ROOT, env=env, check=True)
    subprocess.run(["tar", "-xf", tar, "-C", dest], env=env, check=True)
    tar.unlink()
    return {"commit": commit, "tree": tree}


def build(src, programs, env, log):
    commands = [["go", "mod", "verify"],
                ["npm", "--prefix", "web", "ci", "--offline", "--ignore-scripts", "--no-audit", "--no-fund"]]
    if programs == PROGRAMS:
        commands.append(["make", "build"])
    else:
        (src / "bin").mkdir()
        commands.extend([["make", "web-build"], ["go", "build", "-mod=readonly", "-o", "bin/",
                                                 *["./cmd/" + p for p in programs]]])
    for args in commands:
        print("+", *args, file=log, flush=True)
        subprocess.run(args, cwd=src, env=env, stdout=log, stderr=subprocess.STDOUT, check=True, timeout=1200)
    return {name: digest(src / name) for name in ["web/assets/console.js", *["bin/" + p for p in programs]]}


def install_images(src, env):
    images = {}
    for name in IMAGES:
        filename = name + ".iid"
        image = (ROOT / "bin" / filename).read_text().strip()
        if not re.fullmatch(r"sha256:[0-9a-f]{64}", image) or output(
                ["docker", "image", "inspect", "-f", "{{.Id}}", image], src, env) != image:
            raise ValueError("invalid prepared image " + name)
        (src / "bin" / filename).write_text(image + "\n")
        images[name] = image
    makefile = (src / "Makefile").read_text()
    pg = next(line.split(" = ", 1)[1] for line in makefile.splitlines() if line.startswith("PG_IMAGE = "))
    if not re.fullmatch(r"postgres:[^@\s]+@sha256:[0-9a-f]{64}", pg):
        raise ValueError("PostgreSQL digest missing")
    images[pg] = output(["docker", "image", "inspect", "-f", "{{.Id}}", pg], src, env)
    return images


def boot(src, env, dest):
    with (dest / "startup.log").open("x") as log:
        smoke = subprocess.run(["timeout", "--kill-after=30s", "240s", "sh", "-ec", REPLAY_DB + 'python3 -I -B scripts/restart-probe.py "$root" "$tmpdir"'],
                               cwd=src, env=env, text=True, stdout=subprocess.PIPE, stderr=log)
        log.write(smoke.stdout)
    smoke.check_returncode()
    return json.loads(smoke.stdout.splitlines()[-1])


def regression(src, env, dest):
    matrix = json.loads((src / "evals/fixtures/regression-matrix-v1.json").read_text())
    groups = {case["id"]: case["tests"] for case in matrix["cases"] if case["id"] in {"A20", "A25"}}
    if set(groups) != {"A20", "A25"} or not all(groups.values()):
        raise ValueError("incomplete frozen recovery cases")
    groups["upgrade"] = [UPGRADE]
    groups["recovery_faults_and_legacy"] = list(OTHER)
    names = sorted({name for tests in groups.values() for name in tests})
    pattern = "^(" + "|".join(map(re.escape, names)) + ")$"
    raw = dest / "go-test.jsonl"
    with (dest / "regression.log").open("x") as log:
        result = subprocess.run(["timeout", "--kill-after=30s", "900s", "sh", "-ec", REPLAY_DB +
                                 'python3 -I -B scripts/go-tests.py --events "$1" -tags=integration,install_drill -run "$2" ./integration',
                                 "install-recovery", raw, pattern], cwd=src, env=env, stdout=log,
                                stderr=subprocess.STDOUT)
    states = {name: [] for name in names}
    upgrade = None
    skipped = []
    if raw.exists():
        with raw.open() as events:
            for line in events:
                event = json.loads(line)
                test = event.get("Test")
                action = event["Action"]
                if action == "skip" and test:
                    skipped.append(test)
                if test in states and action in {"run", "pass", "fail", "skip"}:
                    states[test].append(action)
                if test == UPGRADE and action == "output" and "install_recovery={" in event["Output"]:
                    upgrade = json.loads(event["Output"].split("install_recovery=", 1)[1])
    checks = {group: all(states[name] == ["run", "pass"] for name in tests) for group, tests in groups.items()}
    return {"status": "PASS" if result.returncode == 0 and all(checks.values()) and not skipped and upgrade else "FAIL",
            "exit_code": result.returncode, "groups": checks, "events_by_test": states, "skipped": skipped,
            "upgrade_receipt": upgrade}


def main():
    runs = ROOT / "bin/install-recovery-runs"
    runs.mkdir(parents=True, exist_ok=True)
    dest = Path(tempfile.mkdtemp(prefix="run-", dir=runs))
    print("install recovery evidence:", dest, flush=True)
    env = {k: v for k, v in os.environ.items() if not k.startswith("FIN_")}
    env.update(GOTOOLCHAIN="local", GOPROXY="off", GOSUMDB="off", GOWORK="off", npm_config_offline="true")
    report = {"format": "install-recovery/v1", "status": "FAIL", "layer": "A",
              "build": {"status": "NOT_RUN"}, "startup": {"status": "NOT_RUN"}, "regression": {"status": "NOT_RUN"}}
    step = "build"
    try:
        with tempfile.TemporaryDirectory(prefix="fin-install-") as tmp:
            current, previous = Path(tmp) / "current", Path(tmp) / "previous"
            env["GOCACHE"] = str(Path(tmp) / "build-cache")
            report["current"] = export("HEAD", current, env)
            report["previous"] = export(PREVIOUS, previous, env)
            report["tools"] = {name: output(args, ROOT, env) for name, args in {
                "go": ["go", "env", "GOVERSION"], "node": ["node", "--version"], "npm": ["npm", "--version"],
                "docker": ["docker", "version", "-f", "{{.Server.Version}}"],
                "cgroup_driver": ["docker", "info", "-f", "{{.CgroupDriver}}"]}.items()}
            if not re.fullmatch(r"go1\.27\.\d+", report["tools"]["go"]):
                raise ValueError("Go 1.27.x required")
            with (dest / "build.log").open("x") as log:
                old = build(previous, ("fin-agent", "capability"), env, log)
                new = build(current, PROGRAMS, env, log)
            images = install_images(current, env)
            report["build"] = {"status": "PASS", "current_sha256": new, "previous_sha256": old, "images": images}
            env["FIN_DRILL_PREVIOUS_BIN"] = str(previous / "bin")
            step = "startup"
            try:
                report["startup"] = {"status": "PASS", "receipt": boot(current, env, dest)}
            except (OSError, ValueError, subprocess.SubprocessError) as err:
                report["startup"] = {"status": "FAIL", "error": str(err)}
            step = "regression"
            report[step] = regression(current, env, dest)
            if all(report[key]["status"] == "PASS" for key in ("build", "startup", "regression")):
                report["status"] = "PASS"
    except (OSError, ValueError, KeyError, StopIteration, subprocess.SubprocessError) as err:
        report[step] = {"status": "FAIL", "error": str(err)}
    (dest / "report.json").write_text(json.dumps(report, indent=2, ensure_ascii=False) + "\n")
    print(" ".join(key + "=" + report[key]["status"] for key in ("build", "startup", "regression")), flush=True)
    for key in ("build", "startup", "regression"):
        if "error" in report[key]:
            print(report[key]["error"], file=sys.stderr)
    return 0 if report["status"] == "PASS" else 1


if __name__ == "__main__":
    sys.exit(main())
