#!/usr/bin/env python3
"""Build the pinned application, test the extracted kit, and publish only verified bytes locally."""
import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import runpy
import shutil
import stat
import subprocess
import sys
import tempfile
from zipfile import ZIP_DEFLATED, ZipFile, ZipInfo

ROOT = Path(__file__).resolve().parents[1]
VERIFY = runpy.run_path(str(ROOT / "scripts/candidate_evidence.py"))
INSTALL = runpy.run_path(str(ROOT / "scripts/install-recovery.py"))
RELEASE = VERIFY["RELEASE"]
ARCHIVE = "fin-agent-go-offline-v1-linux-amd64"
DEMO = "^Test(ReplayConsoleControlledDemo|ControlledDemoA22|ControlledDemoOpeningBaseline)$"
PUBLIC = ("README.md", "GATES.md", "manifest.json", "source.bundle", "source-files.sha256", "snapshots.json",
          "work-packages.tsv", "ci-merge.commit.b64")
digest = VERIFY["digest"]
require = VERIFY["require"]


def environment():
    env = {key: value for key, value in os.environ.items() if not key.startswith("FIN_")}
    # A browser path selects a local executable and carries no account configuration.
    if "FIN_CHROMIUM_PATH" in os.environ:
        env["FIN_CHROMIUM_PATH"] = os.environ["FIN_CHROMIUM_PATH"]
    env.update(GOTOOLCHAIN="local", GOPROXY="off", GOSUMDB="off", GOWORK="off", CGO_ENABLED="0", GOOS="linux",
               GOARCH="amd64", GOAMD64="v1", GOFLAGS="-trimpath -buildvcs=false -ldflags=-s -p=4", npm_config_offline="true")
    return env


def write_json(path, obj):
    path.write_text(json.dumps(obj, indent=2, ensure_ascii=False) + "\n")


def make_archive(tmp, src, manifest, env, dest):
    tools = {name: INSTALL["output"](command, src, env) for name, command in {
        "go": ["go", "env", "GOVERSION"], "node": ["node", "--version"], "npm": ["npm", "--version"]}.items()}
    require(tools["go"] == manifest["versions"]["go_toolchain"] and tools["node"].startswith("v24."),
            "building this edition requires Go 1.27.4 and Node 24")
    with (dest / "build.log").open("x") as log:
        built = INSTALL["build"](src, INSTALL["PROGRAMS"], env, log)
    info = {"source": manifest["source"]["commit"], "tree": manifest["source"]["tree"], "tools": tools,
            "build_options": {k: env[k] for k in ("GOOS", "GOARCH", "GOAMD64", "CGO_ENABLED", "GOFLAGS")},
            "payload_sha256": built}
    write_json(tmp / "build.json", info)
    files = {name: RELEASE / name for name in PUBLIC}
    for item in manifest["qualification"]["artifacts"]:
        files[item["file"]] = RELEASE / item["file"]
    files.update({name: src / name for name in built})
    files["build.json"] = tmp / "build.json"
    sums = tmp / "SHA256SUMS"
    sums.write_text("".join(f"{digest(files[key])}  {key}\n" for key in sorted(files)))
    files["SHA256SUMS"] = sums
    path = tmp / (ARCHIVE + ".zip")
    # Fixed ZIP headers make rebuilds with the same inputs and tools directly comparable.
    with ZipFile(path, "x") as output:
        for name, source in sorted(files.items()):
            entry = ZipInfo(ARCHIVE + "/" + name)
            entry.create_system = 3
            entry.external_attr = (stat.S_IFREG | (0o755 if name.startswith("bin/") else 0o644)) << 16
            entry.compress_type = ZIP_DEFLATED
            with source.open("rb") as reader, output.open(entry, "w") as writer:
                shutil.copyfileobj(reader, writer)
    return path, built


def install_kit(path, tmp, manifest, binaries, env):
    subprocess.run(["unzip", "-q", path, "-d", tmp], check=True, env=env)
    kit = tmp / ARCHIVE
    subprocess.run(["sha256sum", "--quiet", "-c", "SHA256SUMS"], check=True, cwd=kit, env=env)
    src = kit / "source"
    VERIFY["checkout"](kit, src, manifest["source"])
    for name, expected in binaries.items():
        target = src / name
        target.parent.mkdir(exist_ok=True, parents=True)
        shutil.copy2(kit / name, target)
        require(digest(target) == expected, "different installed payload: " + name)
        if name.startswith("bin/"):
            require(os.access(target, os.X_OK), "lost executable mode: " + name)
    return src


def browser_demo(src, dest, env):
    images = INSTALL["install_images"](src, env)
    raw = dest / "demo-go-test.jsonl"
    with (dest / "demo.log").open("x") as log:
        subprocess.run(["npm", "--prefix", "web", "ci", "--offline", "--ignore-scripts", "--no-audit", "--no-fund"],
                       cwd=src, env=env, stdout=log, stderr=subprocess.STDOUT, check=True, timeout=180)
        subprocess.run(["sh", "scripts/test-offline.sh", "--events", raw, "-run", DEMO],
                       cwd=src, env=env, stdout=log, stderr=subprocess.STDOUT, check=True, timeout=400)
    events = [json.loads(line) for line in raw.read_bytes().splitlines()]
    expected = {"TestReplayConsoleControlledDemo", "TestReplayConsoleControlledDemo/approve",
                "TestReplayConsoleControlledDemo/reject", "TestControlledDemoA22", "TestControlledDemoA22/intel",
                "TestControlledDemoA22/counter", "TestControlledDemoOpeningBaseline"}
    passed = {e["Test"] for e in events if e.get("Test") and e["Action"] == "pass"}
    require(passed == expected and VERIFY["test_counts"](raw.read_bytes()) == (3, 4), "demo tests incomplete")
    receipts = {}
    for case, tag in (("approve", "approved_cancelled"), ("reject", "rejected")):
        name = "TestReplayConsoleControlledDemo/" + case
        output = "".join(r.get("Output", "") for r in events if r.get("Test") == name)
        line = next(line for line in output.splitlines() if "demo=" + tag + " " in line)
        fields = dict(field.split("=", 1) for field in line.split() if "=" in field)
        receipts[case] = {key: fields[key] for key in ("demo", "broker_submits", "external_orders", "remaining_holds")}
        if case == "approve":
            receipts[case].update({key: fields[key] for key in ("cancel_receipts", "status", "released", "fills")})
    return {"status": "PASS", "top_level_pass": 3, "subtest_pass": 4, "skipped": 0, "paths": receipts, "images": images}


def main():
    args = argparse.ArgumentParser()
    args.add_argument("--demo", action="store_true", help="also exercise the installed research and trading demo")
    with_demo = args.parse_args().demo
    runs = ROOT / "bin/offline-candidate-runs"
    runs.mkdir(parents=True, exist_ok=True)
    dest = Path(tempfile.mkdtemp(prefix="run-", dir=runs))
    print("Candidate evidence:", dest, flush=True)
    env = environment()
    result = {"format": "offline-package-run/v1", "status": "FAIL", "scope": "browser" if with_demo else "startup",
              "started_utc": datetime.now(timezone.utc).isoformat(), "startup": {"status": "NOT_RUN"},
              "browser_demo": {"status": "NOT_RUN"}}
    step = "verification"
    try:
        with tempfile.TemporaryDirectory(dir=dest, prefix=".building-") as current:
            tmp = Path(current)
            src = tmp / "build"
            manifest = VERIFY["verify"](RELEASE, src)
            result["source"] = manifest["source"]["commit"]
            step = "build"
            archive, payload = make_archive(tmp, src, manifest, env, dest)
            step = "installation"
            installed = install_kit(archive, tmp, manifest, payload, env)
            step = "startup"
            result["startup"] = {"status": "PASS", "receipt": INSTALL["boot"](installed, env, dest)}
            if with_demo:
                step = "browser_demo"
                result[step] = browser_demo(installed, dest, env)
            step = "integrity"
            require(all(digest(installed / n) == value for n, value in payload.items()), "installed payload changed")
            result["payload_sha256"] = payload
            result["archive_sha256"] = digest(archive)
            result["archive_bytes"] = archive.stat().st_size
            os.replace(archive, dest / archive.name)
            result["status"] = "PASS"
    except (ValueError, OSError, KeyError, StopIteration, subprocess.SubprocessError) as error:
        result["failed_step"] = step
        result["error"] = str(error)
        if step in ("startup", "browser_demo"):
            result[step] = {"status": "FAIL"}
    result["finished_utc"] = datetime.now(timezone.utc).isoformat()
    write_json(dest / "result.json", result)
    print(result["status"], result.get("archive_sha256") or result.get("error"))
    return int(result["status"] != "PASS")


if __name__ == "__main__":
    sys.exit(main())
