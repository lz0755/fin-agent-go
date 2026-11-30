"""Exercise raw Go event framing and incomplete window accounting."""
import importlib.util
import json
from pathlib import Path
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location("bounded_operations", ROOT / "scripts/bounded-operations.py")
ops = importlib.util.module_from_spec(spec)
spec.loader.exec_module(ops)


class OperatingEvents(unittest.TestCase):
    def test_split_receipt_and_interleaved_other_test(self):
        receipt = {"event": "order_closed", "elapsed_ms": 6500, "data": {"proof": "v" * 1350}}
        line = "    bounded_orders_test.go:22: bounded_event=" + json.dumps(receipt) + "\n"
        with tempfile.TemporaryDirectory() as tmp:
            raw = Path(tmp) / "raw.jsonl"
            chunks = [(ops.WINDOW, line[:1024]), (ops.GUARD, "separate log\n"), (ops.WINDOW, line[1024:])]
            raw.write_text("".join(json.dumps({"Test": name, "Action": "output", "Output": text}) + "\n"
                                   for name, text in chunks))
            rows, _, errors = ops.collect(raw)
            self.assertEqual(rows, [receipt])
            self.assertEqual(errors, [])
            summary = ops.summarize(raw, ops.PLAN.read_bytes(), 0)
            self.assertEqual(summary["status"], "FAIL")
            self.assertIsNone(summary["closing"])

    def test_truncated_go_or_test_output(self):
        with tempfile.TemporaryDirectory() as tmp:
            raw = Path(tmp) / "raw.jsonl"
            raw.write_text(json.dumps({"Test": ops.WINDOW, "Action": "output", "Output": "partial"}) + "\n")
            self.assertIn("incomplete operating output line", ops.collect(raw)[2])
            raw.write_text('{"Action"')
            self.assertTrue(ops.collect(raw)[2])
            self.assertEqual(ops.summarize(raw, ops.PLAN.read_bytes(), 0)["status"], "FAIL")


if __name__ == "__main__":
    unittest.main()
