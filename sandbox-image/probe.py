"""M0 fixed Bollinger-band capability sample. Input is a single JSON array."""
import json
import sys

import numpy as np
import pandas as pd
import pyarrow as pa


def main():
    raw = sys.stdin.buffer.read(65537)
    if len(raw) > 65536:
        raise ValueError("input too large")
    prices = json.loads(raw)
    if not isinstance(prices, list) or not 20 <= len(prices) <= 1000:
        raise ValueError("expected 20 to 1000 closing prices")
    if any(type(x) not in (int, float) for x in prices):
        raise ValueError("expected numeric prices")
    series = pd.Series(pa.array(prices, type=pa.float64()).to_numpy())
    if not np.isfinite(series).all() or (series <= 0).any():
        raise ValueError("invalid closing price")
    window = series.tail(20)
    mid, std = float(window.mean()), float(window.std(ddof=0))
    print(json.dumps({"tool_version": "bollinger-probe/v1", "rows": len(prices),
                      "mean": mid, "upper": mid + 2 * std, "lower": mid - 2 * std},
                     allow_nan=False))


if __name__ == "__main__":
    try:
        main()
    except (ValueError, OverflowError, TypeError):
        sys.exit("invalid indicator input")
