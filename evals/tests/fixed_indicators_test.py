"""Offline numerical and data-contract tests; run directly with Python 3.11+."""
import copy
import hashlib
import importlib.util
import json
import math
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location("fixed_indicators", ROOT / "sandbox-image" / "indicators.py")
worker = importlib.util.module_from_spec(spec)
spec.loader.exec_module(worker)
HOUR = 3_600_000
START = 1_735_689_600_000


def dataset(n):
    bars = []
    for i in range(n):
        at = START + i * HOUR
        bars.append({"open_time": at, "close_time": at + HOUR - 1,
                     "open": "100", "high": "101", "low": "99", "close": "100", "volume": "0"})
    return {"schema_version": "bars/v1", "venue": "fixture_spot", "symbol": "BTCUSDT",
            "timeframe": "1h", "as_of": START + n * HOUR, "bars": bars}


def calculate(raw, venue="fixture_spot"):
    return worker.calculate(raw, hashlib.sha256(raw).hexdigest(), venue)


class IndicatorContract(unittest.TestCase):
    def reject(self, raw, code):
        with self.assertRaisesRegex(worker.InvalidInput, f"^{code}$"):
            calculate(raw)

    def test_time_schema_and_amounts(self):
        base = dataset(3)
        cases = [
            (("bars", 1, "open_time"), base["bars"][0]["open_time"], "INVALID_BAR_TIME"),
            (("bars", 2, "close_time"), base["as_of"] - 2, "INVALID_BAR_TIME"),
            (("as_of",), base["as_of"] - 1, "INVALID_BAR_TIME"),
            (("as_of",), base["as_of"] + HOUR, "STALE_DATA"),
            (("as_of",), True, "INVALID_WINDOW"),
            (("bars",), [], "INVALID_WINDOW"),
            (("bars", 0, "low"), "100.000000000000000001", "INVALID_OHLCV"),
            (("bars", 0, "high"), "99.999999999999999999", "INVALID_OHLCV"),
            (("bars", 0, "close"), "0", "INVALID_OHLCV"),
            (("bars", 0, "close"), 100.0, "INVALID_OHLCV"),
            (("bars", 0, "volume"), "-1", "INVALID_OHLCV"),
            (("bars", 0, "volume"), "0.0000000000000000001", "INVALID_OHLCV"),
            (("bars", 0, "close"), "NaN", "INVALID_OHLCV"),
            (("bars", 0, "volume"), "1e10", "INVALID_OHLCV"),
            (("bars", 0, "extra"), "1", "INVALID_SCHEMA"),
            (("future",), True, "INVALID_SCHEMA"),
            (("venue",), "binance_spot_testnet", "SCOPE_MISMATCH"),
            (("symbol",), "XYZ", "SCOPE_MISMATCH"),
            (("timeframe",), "1m", "SCOPE_MISMATCH"),
            (("schema_version",), "bars/v2", "INVALID_SCHEMA"),
        ]
        for path, value, code in cases:
            with self.subTest(path=path, value=value):
                d = copy.deepcopy(base)
                obj = d
                for key in path[:-1]:
                    obj = obj[key]
                obj[path[-1]] = value
                self.reject(json.dumps(d).encode(), code)
        for bars in ([base["bars"][0], base["bars"][2]], [base["bars"][1]]*2, base["bars"][::-1]):
            self.reject(json.dumps({**base, "bars": bars}).encode(), "NONCONTIGUOUS_BARS")

    def test_bad_bytes_and_binding(self):
        for raw in [b"NaN", b'{"x":Infinity}', b'{"x":-Infinity}', b'{"x":1,"x":1}', b'{} []',
                    b'[1,', bytes([255]), b'['*1400+b']'*1399]:
            self.reject(raw, "INVALID_JSON")
        self.reject(b"[]", "INVALID_SCHEMA")
        raw = json.dumps(dataset(1)).encode()
        with self.assertRaisesRegex(worker.InvalidInput, "^SNAPSHOT_CORRUPT$"):
            worker.calculate(raw, "0"*64, "fixture_spot")
        with self.assertRaisesRegex(worker.InvalidInput, "^INVALID_BINDING$"):
            worker.calculate(raw, "x", "fixture_spot")
        with self.assertRaisesRegex(worker.InvalidInput, "^INVALID_BINDING$"):
            calculate(raw, "unknown")
        self.reject(b" " * (worker.MAX_BYTES + 1), "INPUT_TOO_LARGE")
        d = dataset(1)
        d["bars"] *= 10_001
        self.reject(json.dumps(d).encode(), "INVALID_WINDOW")

    def test_good_partial_windows_and_sources(self):
        for n in [1, 14, 15, 19, 20, 21, 22]:
            d = dataset(n)
            for venue in ["fixture_spot", "binance_spot_testnet"]:
                d["venue"] = venue
                raw = json.dumps(d).encode()
                result = calculate(raw, venue)
                values = result["metrics"]
                self.assertEqual(values["rsi_14"], 50 if n >= 15 else None)
                self.assertEqual(values["bollinger_20"], {"middle": 100, "upper": 100, "lower": 100} if n >= 20 else None)
                self.assertEqual(values["log_return_volatility_20"], 0 if n >= 21 else None)
                self.assertEqual(result["quality_status"], "OK" if n >= 21 else "INSUFFICIENT_HISTORY")
                self.assertEqual(result["data_window"]["as_of"], d["as_of"])
                self.assertEqual(result["input_sha256"], hashlib.sha256(raw).hexdigest())
                self.assertFalse(result["parameters"]["annualized"])

    def test_constant_log_returns(self):
        d = dataset(21)
        for i, bar in enumerate(d["bars"]):
            price = str(2**i)
            for field in ("open", "high", "low", "close"):
                bar[field] = price
        values = calculate(json.dumps(d).encode())["metrics"]
        self.assertEqual(values["rsi_14"], 100)
        self.assertEqual(values["log_return_volatility_20"], 0)

    def test_frozen_numeric_windows_without_docker(self):
        fixtures = ROOT / "evals" / "fixtures"
        series = json.loads((fixtures / "indicators-v1.json").read_bytes())["series"]
        expected = json.loads((fixtures / "indicators-v1.expected.json").read_bytes())
        seen = set()
        for s in series:
            for n in s["windows"]:
                key = f"{s['name']}/{n}"
                with self.subTest(window=key):
                    d = dataset(n)
                    d["symbol"] = s["symbol"]
                    for bar, close in zip(d["bars"], s["closes"]):
                        for field in ("open", "high", "low", "close"):
                            bar[field] = close
                    got = calculate(json.dumps(d).encode())
                    reference = expected[key]
                    self.assertEqual(got["quality_status"], reference["quality_status"])
                    self.assertEqual(got["warnings"], reference["warnings"])
                    def compare(actual, wanted):
                        if isinstance(wanted, dict):
                            self.assertEqual(actual.keys(), wanted.keys())
                            for name, value in wanted.items():
                                compare(actual[name], value)
                        elif wanted is None:
                            self.assertIsNone(actual)
                        else:
                            self.assertTrue(math.isclose(actual, wanted, abs_tol=1e-8, rel_tol=1e-8),
                                            (actual, wanted))
                    compare(got["metrics"], reference["metrics"])
                seen.add(key)
        self.assertEqual(len(seen), 30)
        self.assertEqual(seen, expected.keys())


if __name__ == "__main__":
    unittest.main(verbosity=2)
