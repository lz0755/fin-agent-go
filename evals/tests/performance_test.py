#!/usr/bin/env python3
from pathlib import Path
import json
import runpy
import tempfile
import unittest
from zipfile import ZipFile

M = runpy.run_path(str(Path(__file__).resolve().parents[2] / "scripts/performance.py"))
P = M["protocol"]()


class PerformanceReport(unittest.TestCase):
    def test_right_censoring_and_submit_matching(self):
        c = P["orders"][-1]
        m = dict(case=c["name"], repeat=1, client_order_id="f1", observed_from="2026-01-01T00:00:00Z",
                 first_state="SUBMISSION_UNKNOWN", first_us=4000, unknown_us=4000, ack_us=None, terminal_us=None,
                 closed_us=4005000, outcome=c["outcome"], intent_state="SUBMISSION_UNKNOWN", external_state="",
                 reserved="60.06", active_submits=1, approved_matching_submits=1, broker_receipts=1, external_orders=1,
                 fills=0, unresolved=1, lookups=2, oldest_unknown_ms=3998)
        self.assertIsNone(M["check_order"](m,P,c)["unknown_resolution_us"])
        for change in ({"closed_us":3999000}, {"terminal_us":200000}, {"approved_matching_submits":0}, {"reserved":"0"},
                       {"external_orders":2}, {"unresolved":0}, {"ack_us":10000}):
            with self.subTest(change=change), self.assertRaises(ValueError):
                M["check_order"](m|change,P,c)

    def test_queued_cancel_has_no_runtime_or_memory_sample(self):
        now = "2026-01-01T00:00:"
        j = dict(run_id="a"*32,dataset_id="b"*64,image_digest="sha256:"+"c"*64,job_id="cancel",
                 created_at=now+"00Z",finished_at=now+"01Z",cleanup_at=now+"02Z",
                 state="CANCELLED",error="JOB_CANCELLED",cleanup_attempts=1,cleanup_failures=0,cleanup_status="CLEAN",container_absent=True)
        raw = dict(label="a17/queued_cancel",job=j,remaining_containers=0,input_present=False)
        a = M["check_job"](raw)
        self.assertEqual((a["queue_us"],a["queue_until_cancel_us"],a["run_us"]),(None,1000000,None))
        self.assertEqual(M["job_group"]([a])["memory_peak_bytes"], dict(measured=0,missing=1,max_bytes=None))
        for change in ({"started_at":now+"00Z"}, {"memory_peak_bytes":0}, {"cleanup_status":"QUARANTINED"}):
            with self.subTest(change=change), self.assertRaises(ValueError):
                M["check_job"](raw|{"job":j|change})

    def test_shipped_ci_and_development_evidence(self):
        archive = M["ROOT"] / "evals/results/performance-v1.zip"
        with ZipFile(archive) as bundle, tempfile.TemporaryDirectory() as target:
            path = Path(target) / "go-test.jsonl"
            for prefix, status, job_count in (("", "PASS", 121), ("rootless/", "FAIL", 0)):
                path.write_bytes(bundle.read(prefix+"go-test.jsonl"))
                rebuilt = M["build"](path)
                original = bundle.read(prefix+"performance.json")
                self.assertEqual((json.dumps(rebuilt, indent=2, ensure_ascii=False)+"\n").encode(), original)
                self.assertEqual(M["markdown"](rebuilt).encode(), bundle.read(prefix+"performance.md"))
                self.assertEqual((rebuilt["status"], rebuilt["job_summary"]["all"]["n"], len(rebuilt["orders"])), (status, job_count, 15))
            source = json.loads(bundle.read("source.json"))
            self.assertEqual(source["raw_sha256"], json.loads(bundle.read("performance.json"))["raw_sha256"])
            before = [json.loads(line) for line in bundle.read("before-fix/burst-go-test.jsonl").splitlines()]
            self.assertTrue(any(e["Action"] == "fail" for e in before))
            self.assertTrue(any("JOB_RECOVERY_PENDING" in e.get("Output","") for e in before))

    def test_fragment_binding_duplicate_and_missing_events(self):
        key, name = "burst-1","TestPerformanceComputeBurst"
        def event(action, output=""):
            return json.dumps(dict(Action=action,Package=M["PACKAGE"],Test=name,Output=output))+"\n"
        statement = '  performance_compute_test.go:80: performance_job={"label":"burst-1"}\n'
        with tempfile.TemporaryDirectory() as target:
            f=Path(target)/"events"
            f.write_text(event("run")+event("output",statement[:48])+event("output",statement[48:])+event("output",statement)+event("pass"))
            _, rows, errors = M["read_events"](f,{key:("job",name)})
            self.assertEqual(rows[key]["lines"],[2,3])
            self.assertTrue(any("duplicate" in e for e in errors))
            f.write_text("")
            r=M["build"](f)
            self.assertEqual((r["status"],r["counts"]["NOT_RUN"],r["research_runs"]),("FAIL",137,[]))
            self.assertEqual(M["latency"]([]),{"n":0,"p50":None,"p90":None})


if __name__ == "__main__":
    unittest.main()
