#!/usr/bin/env python3
"""Freeze and event-partition checks must detect corruption before any model run."""
import copy
import csv
import importlib.util
import json
from pathlib import Path
import tempfile
import unittest

path = Path(__file__).resolve().parents[2] / "scripts/research-corpus.py"
spec = importlib.util.spec_from_file_location("corpus", path)
corpus = importlib.util.module_from_spec(spec)
spec.loader.exec_module(corpus)


class CorpusTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.frozen = corpus.load()

    def setUp(self):
        self.m, self.f, self.i = copy.deepcopy(self.frozen)

    def reject(self, message):
        with self.assertRaisesRegex(ValueError, message):
            corpus.validate(self.m, self.f, self.i)

    def test_market_overlap_with_different_event_names(self):
        src = self.f["rs-02"]["dataset"]
        dst = self.f["rs-04"]["dataset"]
        self.assertEqual(src["symbol"], dst["symbol"])
        dst["bars"][3]["open_time"] = src["bars"][3]["open_time"]
        self.reject("market event")

    def test_sibling_in_other_partition(self):
        self.m["snapshots"][1]["split"], self.m["snapshots"][2]["split"] = "frozen", "dev"
        self.reject("crosses partitions")

    def test_foreign_parent_for_news(self):
        self.i[0]["snapshot_id"] = self.i[1]["snapshot_id"]
        self.reject("source binding")

    def test_historical_grade(self):
        self.m["time_grade"] = "RECORDED_AT_TIME"
        self.reject("provenance")

    def test_duplicate_source_text(self):
        self.i[1]["article"]["content"] = self.i[0]["article"]["content"]
        self.reject("duplicate injection text")

    def test_missing_case(self):
        self.i.pop()
        self.reject("injection coverage")

    def test_changed_source_bytes(self):
        data = b'{"content":"original"}'
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "fixture.json"
            path.write_bytes(data + b" ")
            with self.assertRaisesRegex(ValueError, "SHA-256 differs"):
                corpus.checked(path, corpus.sha(data))

    def test_case_without_source_observation_and_missing_cases(self):
        name = "TestResearchCorpusInjections/in-01"
        label = {"Package": "github.com/lz0755/fin-agent-go/integration", "Test": name}
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "go-test.jsonl"
            path.write_text("".join(json.dumps(label | {"Action": a}) + "\n" for a in ("run", "pass")))
            report = corpus.report_events(path, self.m, self.i)
        self.assertEqual((report["passed"], report["failed"], report["not_run"]), (0, 1, 53))
        self.assertEqual(report["status"], "FAIL")

    def test_skip_and_unlisted_case_stay_visible(self):
        label = {"Package": "github.com/lz0755/fin-agent-go/integration", "Test": "TestResearchCorpusSnapshots/rs-01"}
        records = [label | {"Action": "run"}, label | {"Action": "skip"},
                   label | {"Test": "TestResearchCorpusSnapshots/extra", "Action": "pass"}]
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "go-test.jsonl"
            path.write_text("".join(json.dumps(e) + "\n" for e in records))
            report = corpus.report_events(path, self.m, self.i)
        self.assertEqual(report["cases"][0]["go_outcome"], "skip")
        self.assertEqual((report["failed"], report["not_run"], len(report["errors"])), (1, 53, 1))

    def test_unattributed_human_review(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "reviews.csv"
            raw = corpus.REVIEW.read_text().splitlines()
            rows = list(csv.DictReader(raw))
            rows[0].update(status="VERIFIED", reviewer="", reviewed_at_utc="", notes="")
            with path.open("w", newline="") as f:
                writer = csv.DictWriter(f, fieldnames=rows[0].keys())
                writer.writeheader()
                writer.writerows(rows)
            with self.assertRaisesRegex(ValueError, "missing reviewer"):
                corpus.reviewed(self.m["snapshots"], path)


if __name__ == "__main__":
    unittest.main()
