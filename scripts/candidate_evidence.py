#!/usr/bin/env python3
"""Verify the frozen replay source, task index and native CI artifacts without a network."""
import base64
import csv
import hashlib
import json
from pathlib import Path
import re
import subprocess
import sys
import tempfile
from zipfile import ZipFile

RELEASE = Path(__file__).resolve().parents[1] / "releases/offline-v1"
ARTIFACTS = {"offline-regression-matrix", "offline-install-recovery", "offline-performance-race",
             "offline-bounded-operations", "offline-bounded-operations-race"}


def require(ok, message):
    if not ok:
        raise ValueError(message)


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def git(src, *args):
    return subprocess.check_output(["git", *args], cwd=src).decode().strip()


def checkout(release, src, source):
    bundle = release / "source.bundle"
    require(digest(bundle) == source["bundle_sha256"], "source bundle SHA-256 differs")
    subprocess.run(["git", "clone", "--quiet", "--branch", source["branch_in_bundle"], bundle, src], check=True)
    git(src, "fsck", "--full", "--no-dangling")
    require(git(src, "rev-parse", "HEAD") == source["commit"] and
            git(src, "rev-parse", "HEAD^{tree}") == source["tree"], "source revision differs")
    require(int(git(src, "rev-list", "--count", "HEAD")) == source["reachable_commits"], "source history differs")
    old = source["upgrade_from"]
    git(src, "merge-base", "--is-ancestor", old["commit"], "HEAD")
    require(git(src, "rev-parse", old["commit"] + "^{tree}") == old["tree"], "historical upgrade source differs")
    paths = sorted(subprocess.check_output(["git", "ls-files", "-z"], cwd=src).decode().split("\0")[:-1])
    inventory = release / "source-files.sha256"
    expected = "".join(f"{digest(src / path)}  {path}\n" for path in paths)
    require(len(paths) == source["tracked_files"] and digest(inventory) == source["inventory_sha256"]
            and inventory.read_text() == expected, "incomplete source file inventory")


def scope(binding):
    return {"symbol": binding["symbol"], "as_of": binding["as_of"], "epoch": binding["account_epoch"],
            "datasets": [b["dataset_id"] for b in binding["bars"]],
            "news": [n["snapshot_id"] for n in binding["news"]]}


def check_indexes(release, src, manifest):
    for name in ("work-packages.tsv", "snapshots.json"):
        require(digest(release / name) == manifest["inventory"][name], "different " + name)
    indexes = json.loads((release / "snapshots.json").read_text())
    default = json.loads((src / "deploy/research-replay.json").read_text())
    corpus = json.loads((src / "evals/fixtures/research-corpus-v1/manifest.json").read_text())
    require(indexes["default"] == scope(default) and len(indexes["research"]) == len(corpus["snapshots"]) == 24,
            "incomplete snapshot catalog")
    require(indexes["corpus_provenance"] == {k: corpus[k] for k in ("origin", "time_grade")}, "snapshot origin differs")
    for row, case in zip(indexes["research"], corpus["snapshots"], strict=True):
        fixture = f"evals/fixtures/research-corpus-v1/{case['split']}/{case['id']}.json"
        require(row == {"id": case["id"], "event": case["event_id"], "split": case["split"], "fixture": fixture,
                        "fixture_sha256": case["fixture_sha256"], **scope(case["scope"])}
                and digest(src / fixture) == row["fixture_sha256"], "snapshot differs: " + case["id"])
    planned = re.findall(r"^\| (M[0-7]-T\d\d) \| ([^|]+) \|", (src / "docs/project-plan.md").read_text(), re.M)
    with (release / "work-packages.tsv").open() as f:
        tasks = list(csv.DictReader(f, delimiter="\t"))
    require(len(tasks) == 34 and [(t["id"], t["title"]) for t in tasks] == planned, "planned task inventory differs")
    board = (src / "docs/milestones.md").read_text()
    states = dict(re.findall(r"^\| \[(M[0-7]-T\d\d) [^|]+?\) \| (DONE|BLOCKED) \|", board, re.M))
    states["M7-T04"] = "BLOCKED"
    for task in tasks:
        require(task["offline"] == "PASS" and task["task_status"] == states[task["id"]], "task decision differs")
        for label in ("task_record", "verification"):
            ref = task[label]
            if task["id"] == "M7-T04":
                require(ref == "GATES.md" and (release / ref).is_file(), "missing final decision")
            else:
                require(ref.startswith("source/docs/") and (src / ref.removeprefix("source/")).is_file(),
                        "task evidence missing: " + task["id"])
    with (src / "evals/reviews/research-corpus-v1.csv").open() as f:
        reviews = list(csv.DictReader(f))
    decision = manifest["decision"]
    require(len(reviews) == 24 and all(r["status"] == "PENDING" and not r["reviewer"] and not r["reviewed_at_utc"]
                                      for r in reviews), "independent review ledger differs")
    require(decision == {"offline_engineering": "PASS", "full_project_gate": "BLOCKED", "public_release_eligible": False,
                         "external_model": "BLOCKED", "external_news": "BLOCKED", "testnet": "BLOCKED",
                         "independent_reviews": {"signed": 0, "total": 24}}, "unsupported release decision")
    sql = sorted(p.name for p in (src / "migrations").glob("*.sql"))
    require(sql == manifest["versions"]["migrations"] and [int(n[:3]) for n in sql] == list(range(1, 26)),
            "migration inventory differs")


def check_versions(src, versions):
    mod = (src / "go.mod").read_text()
    require("go " + versions["go_module"] in mod.splitlines() and
            "toolchain " + versions["go_toolchain"] in mod.splitlines(), "Go toolchain differs")
    libraries = {"github.com/cloudwego/eino", "github.com/cloudwego/eino-ext/components/model/openai",
                 "github.com/jackc/pgx/v5", "github.com/shopspring/decimal", "github.com/modelcontextprotocol/go-sdk"}
    require(set(versions["go_libraries"]) == libraries, "incomplete Go dependency inventory")
    for name, ver in versions["go_libraries"].items():
        require(f"{name} {ver}" in {line.strip() for line in mod.splitlines()}, "Go dependency differs: " + name)
    wheels = dict(re.findall(r"^([\w-]+)==([^\s]+)", (src / "sandbox-image/requirements.lock").read_text(), re.M))
    require(versions["python_wheels"] == wheels and
            versions["python_base"] == (src / "sandbox-image/Dockerfile").read_text().split()[1], "Python lock differs")
    require("PG_IMAGE = " + versions["postgres"] in (src / "Makefile").read_text().splitlines()
            and versions["postgres"] in (src / "deploy/compose.yaml").read_text(), "PostgreSQL pin differs")
    model = versions["model_replay"]
    prompts = "\n".join((src / name).read_text() for name in model["prompt_sources"])
    identifiers = [model["model"], model["provider"], model["dual_prompt"], *model["single_prompts"]]
    require(all('"' + key + '"' in prompts for key in identifiers) and (src / model["prices"]).is_file()
            and (src / model["budget"]).is_file(), "model input differs")


def member(z, name):
    paths = [p for p in z.namelist() if p.rsplit("/", 1)[-1] == name]
    require(len(paths) == 1, "missing or ambiguous artifact member: " + name)
    return z.read(paths[0])


def test_counts(raw):
    passed = set()
    for line in raw.splitlines():
        event = json.loads(line)
        name, action = event.get("Test"), event["Action"]
        require(action != "fail" and not (name and action == "skip"), "failed or skipped Go test")
        if name and action == "pass":
            passed.add((event["Package"], name))
    top = sum("/" not in name for _, name in passed)
    return top, len(passed) - top


def check_report(name, archive, manifest):
    qual = manifest["qualification"]
    source = manifest["source"]
    raw = member(archive, "go-test.jsonl")
    sha = hashlib.sha256(raw).hexdigest()
    if name == "offline-performance-race":
        perf = json.loads(member(archive, "performance.json"))
        require(perf["status"] == "PASS" and perf["raw_sha256"] == sha and perf["job_summary"]["all"]["n"] == 121,
                "race performance evidence incomplete")
        return
    report = json.loads(member(archive, "report.json"))
    require(report["status"] == "PASS", "failed archived report: " + name)
    if name == "offline-regression-matrix":
        env = report["environment"]
        require(env["commit"] == qual["tested_merge"] and env["ci_run_id"] == str(qual["run_id"])
                and not env["worktree_dirty"] and test_counts(raw) == (213, 436), "matrix source or tests differ")
        require([c["id"] for c in report["cases"] if c["status"] == "PASS"] == [f"A{i:02d}" for i in range(1, 27)]
                and report["case_counts"] == {"PASS": 26, "FAIL": 0, "NOT_RUN": 0}, "incomplete A01-A26")
        totals = report["complete_window_totals"]
        require(totals["unauthorized_submits"] == totals["duplicate_external_orders"] == 0 and totals["unresolved"] == 1,
                "unexpected matrix order effects")
        sections = {}
        for filename, key in (("research-corpus.json", "input_log_sha256"), ("agent-comparison.json", "raw_sha256"),
                              ("performance.json", "raw_sha256")):
            section = json.loads(member(archive, filename))
            require(section["status"] == "PASS" and section[key] == sha, "report not bound to the raw matrix: " + filename)
            sections[filename] = section
        corpus = sections["research-corpus.json"]
        comparison = sections["agent-comparison.json"]
        perf = sections["performance.json"]
        require((corpus["passed"], corpus["failed"], corpus["not_run"]) == (54, 0, 0) and
                (comparison["validated_pairs"], comparison["measured_arms"], comparison["validated_controls"]) == (48, 96, 24)
                and comparison["external_model_calls"] == 0, "incomplete frozen research results")
        require(len(perf["orders"]) == 15 and len(perf["research_runs"]) == 96 and perf["job_summary"]["all"]["n"] == 121,
                "incomplete performance results")
    elif name == "offline-install-recovery":
        require(report["current"] == {"commit": source["commit"], "tree": source["tree"]}
                and report["previous"] == source["upgrade_from"] and report["tools"] == manifest["versions"]["ci_tools"]
                and report["build"]["images"] == manifest["versions"]["ci_local_image_ids"], "installation source differs")
        require(all(report[k]["status"] == "PASS" for k in ("build", "startup", "regression"))
                and test_counts(raw) == (11, 0), "installation evidence incomplete")
    else:
        revision = qual["tested_merge"] if name.endswith("-race") else source["commit"]
        require(report["source_head"] == revision and not report["worktree_dirty"] and test_counts(raw) == (2, 5)
                and report["sample_count"] == 31 and report["fixture_cleanup"] ==
                {"postgres_container_absent": True, "socket_directory_absent": True}, "operating window incomplete")
        require(report["closing"]["unresolved_orders"] == report["closing"]["unclean_jobs"] == 0
                and report["closing"]["held_usdt"] == "0", "unverified closing effects")


def verify(release, src):
    manifest = json.loads((release / "manifest.json").read_text())
    require(manifest["format"] == "fin-agent-go-offline-candidate/v1", "unknown archive format")
    source = manifest["source"]
    checkout(release, src, source)
    check_indexes(release, src, manifest)
    check_versions(src, manifest["versions"])
    qual = manifest["qualification"]
    require(qual["conclusion"] == "success" and qual["head"] == source["commit"] and qual["tested_tree"] == source["tree"],
            "qualification revision differs")
    encoded = (release / "ci-merge.commit.b64").read_bytes()
    merge = base64.b64decode(b"".join(encoded.splitlines()), validate=True)
    object_id = hashlib.sha1(b"commit " + str(len(merge)).encode() + b"\0" + merge).hexdigest()
    headers = merge.split(b"\n\n", 1)[0].splitlines()
    require(object_id == qual["tested_merge"] and hashlib.sha256(encoded).hexdigest() == manifest["inventory"]["ci-merge.commit.b64"]
            and headers[0] == ("tree " + source["tree"]).encode() and ("parent " + source["commit"]).encode() in headers,
            "tested merge is not bound to the application tree")
    entries = qual["artifacts"]
    expected = {"evidence/" + n + ".zip" for n in ARTIFACTS}
    require(len(entries) == len(expected) and {e["file"] for e in entries} == expected, "incomplete CI artifact set")
    for entry in entries:
        path = release / entry["file"]
        require(path.stat().st_size == entry["bytes"] and digest(path) == entry["sha256"], "artifact differs: " + path.name)
        with ZipFile(path) as archive:
            require(archive.testzip() is None, "invalid artifact: " + path.name)
            check_report(path.stem, archive, manifest)
    return manifest


if __name__ == "__main__":
    try:
        with tempfile.TemporaryDirectory() as tmp:
            result = verify(RELEASE, Path(tmp) / "source")
        print("PASS", result["source"]["commit"], "34 planned packages, A01-A26, 5 archived CI artifacts, full gate BLOCKED")
    except (ValueError, OSError, KeyError, subprocess.SubprocessError) as error:
        sys.exit(str(error))
