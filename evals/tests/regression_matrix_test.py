"""Unit tests for evidence accounting. These generated events are never acceptance results."""
import copy
import importlib.util
import json
from pathlib import Path
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location("matrix", ROOT / "scripts/regression-matrix.py")
matrix = importlib.util.module_from_spec(spec)
spec.loader.exec_module(matrix)
MANIFEST = json.loads((ROOT / matrix.MANIFEST).read_bytes())


def event(action, name, **fields):
    return {"Package": matrix.PACKAGE, "Action": action, "Test": name, **fields}


def reference_events():
    result = []
    for top, spec in MANIFEST["tests"].items():
        result.append(event("run", top))
        for child in spec["subtests"]:
            name = top + "/" + child
            result.append(event("run", name))
            if name in MANIFEST["effect_windows"]:
                expected = MANIFEST["effect_windows"][name]
                counts = dict(expected, approved_matching_submits=expected["active_submits"],
                              broker_receipts=expected["active_submits"],
                              distinct_ordered_intents=expected["external_orders"])
                result.append(event("output", name, Output="    example_test.go:15: matrix_effects=" + json.dumps(counts) + "\n"))
            result.append(event("pass", name))
        result.append(event("pass", top))
    result.append(event("pass", ""))
    return result


class EventAccounting(unittest.TestCase):
    def summarize(self, events, status=0):
        with tempfile.TemporaryDirectory() as d:
            raw = Path(d) / "go-test.jsonl"
            raw.write_text("".join(json.dumps(e) + "\n" for e in events))
            return matrix.summarize(MANIFEST, raw, status)

    def test_complete_index_and_window_denominators(self):
        events = reference_events()
        report = self.summarize(events)
        self.assertEqual(report["case_counts"], {"PASS": 26, "FAIL": 0, "NOT_RUN": 0})
        self.assertEqual(report["status"], "PASS")
        totals = report["complete_window_totals"]
        self.assertEqual((totals["active_submits"], totals["external_orders"], totals["unresolved"]), (2, 2, 1))
        for name, window in report["effect_windows"].items():
            self.assertEqual(events[window["line"] - 1]["Test"], name)

    def test_deleted_or_skipped_frozen_child(self):
        target = "TestComputeContractA21ZeroExit"
        child = target + "/" + MANIFEST["tests"][target]["subtests"][0]
        for state in ("missing", "skip", "incomplete"):
            with self.subTest(state=state):
                events = reference_events()
                if state == "missing":
                    events = [e for e in events if e["Test"] != child]
                elif state == "incomplete":
                    events = [e for e in events if (e["Test"], e["Action"]) != (child, "pass")]
                else:
                    next(e for e in events if (e["Test"], e["Action"]) == (child, "pass"))["Action"] = "skip"
                report = self.summarize(events)
                self.assertEqual(report["case_counts"]["NOT_RUN"], 1)
                self.assertEqual(next(c["status"] for c in report["cases"] if c["id"] == "A21"), "NOT_RUN")
                self.assertEqual(report["status"], "FAIL")

    def test_only_observed_events_in_exact_package_count(self):
        events = reference_events()
        target = "TestReplayRestoreA25AcrossProcesses"
        end = next(e for e in events if (e["Action"], e["Test"]) == ("pass", target))
        end["Package"] = "example/other"
        events.append(event("output", target, Output=f"--- PASS: {target} (0s)\n"))
        report = self.summarize(events)
        self.assertEqual(report["tests"][target]["status"], "NOT_RUN")
        self.assertIsNone(self.summarize([event("pass", "")])["complete_window_totals"])

    def test_effect_counter_missing_duplicate_or_wrong(self):
        first = next(name for name, w in MANIFEST["effect_windows"].items() if w["active_submits"] == 1)
        for problem in ("missing", "duplicate", "unauthorized", "extra_order", "all_denied"):
            with self.subTest(problem=problem):
                events = reference_events()
                signal = next(e for e in events if (e["Test"], e["Action"]) == (first, "output"))
                if problem == "missing":
                    events.remove(signal)
                elif problem == "duplicate":
                    events.append(signal)
                else:
                    prefix, raw = signal["Output"].split("matrix_effects=", 1)
                    counts = json.loads(raw)
                    if problem == "unauthorized":
                        counts["approved_matching_submits"] = 0
                    elif problem == "extra_order":
                        counts["external_orders"] += 1
                    else:
                        counts = dict.fromkeys(counts, 0)
                    signal["Output"] = prefix + "matrix_effects=" + json.dumps(counts) + "\n"
                report = self.summarize(events)
                self.assertEqual(report["effect_windows"][first]["status"], "FAIL")
                self.assertIsNone(report["complete_window_totals"])
                self.assertEqual(report["status"], "FAIL")

    def test_suite_failure_and_truncated_package(self):
        self.assertEqual(self.summarize(reference_events(), 1)["status"], "FAIL")
        self.assertEqual(self.summarize(reference_events()[:-1])["status"], "FAIL")
        events = reference_events()
        events.append(event("pass", "TestMatrixRecoveryCrossFaults"))
        self.assertEqual(self.summarize(events)["status"], "FAIL")

    def test_frozen_denominator(self):
        for change in (lambda m: m["cases"].pop(),
                       lambda m: m["effect_windows"].pop("TestControlledDemoA22/intel"),
                       lambda m: m["tests"]["TestFixedIndicatorsA16ArchiveToImage"]["subtests"].pop()):
            bad = copy.deepcopy(MANIFEST)
            change(bad)
            with self.assertRaises(ValueError):
                matrix.validate(bad)


if __name__ == "__main__":
    unittest.main()
