"""Independent A16 oracle. Only this file and the frozen input series produce the reference JSON."""
import argparse
import hashlib
import json
import sys
from decimal import Decimal, localcontext
from fractions import Fraction
from itertools import combinations
from pathlib import Path

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures"
HOUR = 3_600_000


def as_decimal(value):
    return Decimal(value.numerator) / Decimal(value.denominator)


def reference(prices):
    n = len(prices)
    rsi = bands = volatility = None
    if n >= 15:
        changes = [b - a for a, b in zip(prices, prices[1:])]
        k = len(changes) - 14
        # Expand Wilder's smoothing into integer weights. All share denominator 14**(k+1).
        weights = [13**k] * 14 + [13**(k-j) * 14**j for j in range(1, k+1)]
        ups = sum(w * max(change, 0) for w, change in zip(weights, changes))
        downs = sum(w * max(-change, 0) for w, change in zip(weights, changes))
        rsi = float(100 * ups / (ups + downs)) if ups + downs else 50.0
    if n >= 20:
        window = prices[-20:]
        mean = sum(window) / 20
        # Exact rational second moment; the variance remains exact even for tiny ticks.
        variance = sum(value**2 for value in window) / 20 - mean**2
        mid, radius = as_decimal(mean), 2 * as_decimal(variance).sqrt()
        bands = {"middle": float(mid), "upper": float(mid + radius), "lower": float(mid - radius)}
    if n >= 21:
        logs = [as_decimal(p).ln() for p in prices[-21:]]
        returns = [right - left for left, right in zip(logs, logs[1:])]
        # Pairwise variance identity, with a sample denominator for 20 observations.
        variance = sum((a-b)**2 for a, b in combinations(returns, 2)) / (20 * 19)
        volatility = float(variance.sqrt())
    return {"rsi_14": rsi, "bollinger_20": bands, "log_return_volatility_20": volatility}


def snapshot(start, symbol, texts):
    bars = []
    for i, close in enumerate(texts):
        opening = texts[max(0, i-1)]
        low, high = (opening, close) if Decimal(opening) <= Decimal(close) else (close, opening)
        stamp = start + i * HOUR
        bars.append({"open_time": stamp, "close_time": stamp + HOUR - 1, "open": opening,
                     "high": high, "low": low, "close": close, "volume": "1.5"})
    return {"schema_version": "bars/v1", "venue": "fixture_spot", "symbol": symbol,
            "timeframe": "1h", "as_of": start + len(bars) * HOUR, "bars": bars}


def evaluate():
    source = json.loads((FIXTURES / "indicators-v1.json").read_bytes())
    expected = {}
    with localcontext() as ctx:
        ctx.prec = 96
        for series in source["series"]:
            for n in series["windows"]:
                texts = series["closes"][:n]
                assert len(texts) == n and n > 0
                raw = json.dumps(snapshot(source["start_open"], series["symbol"], texts),
                                 separators=(",", ":")).encode()
                key = f"{series['name']}/{n}"
                assert key not in expected
                warnings = [code for minimum, code in
                            [(15, "RSI_NEEDS_15_CLOSES"), (20, "BOLLINGER_NEEDS_20_CLOSES"),
                             (21, "VOLATILITY_NEEDS_21_CLOSES")] if n < minimum]
                expected[key] = {"dataset_id": hashlib.sha256(raw).hexdigest(),
                                 "metrics": reference([Fraction(p) for p in texts]),
                                 "quality_status": "INSUFFICIENT_HISTORY" if warnings else "OK",
                                 "warnings": warnings}
    return json.dumps(expected, ensure_ascii=False, allow_nan=False, indent=2) + "\n"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true", help="verify the already frozen file")
    args = parser.parse_args()
    result = evaluate()
    if args.check:
        if result != (FIXTURES / "indicators-v1.expected.json").read_text():
            sys.exit("A16 independent reference differs from the frozen answers")
        print(f"A16 frozen reference matches {len(json.loads(result))} windows")
    else:
        sys.stdout.write(result)


if __name__ == "__main__":
    main()
