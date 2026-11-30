"""Calculate fixed indicators over one verified bars/v1 archive snapshot."""
import hashlib
import json
import re
import sys
from decimal import Decimal, localcontext
from pathlib import Path

TOOL_VERSION = "fixed-indicators/v1"
INPUT = Path("/input/bars.json")
MAX_BYTES = 16 * 1024 * 1024
MAX_ROWS = 10_000
HOUR = 3_600_000
VENUES = {"fixture_spot", "binance_spot_testnet"}
AMOUNT = re.compile(r"(?:0|[1-9][0-9]{0,19})(?:\.[0-9]{1,18})?")
DIGEST = re.compile(r"[0-9a-f]{64}")
DATA_FIELDS = {"schema_version", "venue", "symbol", "timeframe", "as_of", "bars"}
BAR_FIELDS = {"open_time", "close_time", "open", "high", "low", "close", "volume"}
RSI_PERIOD = 14
BAND_PERIOD = 20
VOL_PERIOD = 20


class InvalidInput(ValueError):
    """A bounded machine-readable reason for an unusable input."""


def unique_keys(pairs):
    obj = dict(pairs)
    if len(obj) != len(pairs):
        raise InvalidInput("INVALID_JSON")
    return obj


def invalid_constant(_):
    raise InvalidInput("INVALID_JSON")


def amount(value, *, allow_zero=False):
    if not isinstance(value, str) or not AMOUNT.fullmatch(value):
        raise InvalidInput("INVALID_OHLCV")
    number = Decimal(value)
    if not allow_zero and number == 0:
        raise InvalidInput("INVALID_OHLCV")
    return number


def timestamp(value):
    return type(value) is int and 0 < value < 253_402_300_800_000


def validated_closes(data, venue):
    if not isinstance(data, dict) or data.keys() != DATA_FIELDS or data["schema_version"] != "bars/v1":
        raise InvalidInput("INVALID_SCHEMA")
    if data["venue"] != venue or data["symbol"] not in ("BTCUSDT", "ETHUSDT") or data["timeframe"] != "1h":
        raise InvalidInput("SCOPE_MISMATCH")
    cutoff, bars = data["as_of"], data["bars"]
    if not timestamp(cutoff) or not isinstance(bars, list) or not 1 <= len(bars) <= MAX_ROWS:
        raise InvalidInput("INVALID_WINDOW")
    closes = []
    previous_open = None
    for bar in bars:
        if not isinstance(bar, dict) or bar.keys() != BAR_FIELDS:
            raise InvalidInput("INVALID_SCHEMA")
        start, end = bar["open_time"], bar["close_time"]
        if (not timestamp(start) or not timestamp(end) or start % HOUR or
                end != start + HOUR - 1 or end >= cutoff):
            raise InvalidInput("INVALID_BAR_TIME")
        if previous_open is not None and start != previous_open + HOUR:
            raise InvalidInput("NONCONTIGUOUS_BARS")
        opening, high, low, close = (amount(bar[k]) for k in ("open", "high", "low", "close"))
        amount(bar["volume"], allow_zero=True)
        if low > min(opening, close) or high < max(opening, close):
            raise InvalidInput("INVALID_OHLCV")
        closes.append(close)
        previous_open = start
    if cutoff - bars[-1]["close_time"] > HOUR:
        raise InvalidInput("STALE_DATA")
    return closes


def wilder_rsi(closes):
    gains = losses = Decimal(0)
    for i in range(1, len(closes)):
        change = closes[i] - closes[i - 1]
        up, down = max(change, 0), max(-change, 0)
        if i <= RSI_PERIOD:
            gains += up
            losses += down
            if i == RSI_PERIOD:
                gains /= RSI_PERIOD
                losses /= RSI_PERIOD
        else:
            gains = ((RSI_PERIOD - 1) * gains + up) / RSI_PERIOD
            losses = ((RSI_PERIOD - 1) * losses + down) / RSI_PERIOD
    if gains == losses == 0:
        return 50.0
    return float(100 * gains / (gains + losses))


def mean_and_stddev(values, ddof):
    # Center before summing: exactly constant returns have exactly zero dispersion.
    origin = values[0]
    offsets = [value - origin for value in values]
    mean_offset = sum(offsets) / len(values)
    variance = sum((offset - mean_offset) ** 2 for offset in offsets) / (len(values) - ddof)
    return origin + mean_offset, variance.sqrt()


def metrics(closes):
    result = {"rsi_14": None, "bollinger_20": None, "log_return_volatility_20": None}
    warnings = []
    # bars/v1 permits 20 integer and 18 fractional digits. Subtract before any float conversion.
    with localcontext() as ctx:
        ctx.prec = 80
        if len(closes) > RSI_PERIOD:
            result["rsi_14"] = wilder_rsi(closes)
        else:
            warnings.append("RSI_NEEDS_15_CLOSES")
        if len(closes) >= BAND_PERIOD:
            mid, std = mean_and_stddev(closes[-BAND_PERIOD:], 0)
            result["bollinger_20"] = {"middle": float(mid), "upper": float(mid + 2 * std),
                                      "lower": float(mid - 2 * std)}
        else:
            warnings.append("BOLLINGER_NEEDS_20_CLOSES")
        if len(closes) > VOL_PERIOD:
            window = closes[-(VOL_PERIOD + 1):]
            returns = [(b / a).ln() for a, b in zip(window, window[1:])]
            _, std = mean_and_stddev(returns, 1)
            result["log_return_volatility_20"] = float(std)
        else:
            warnings.append("VOLATILITY_NEEDS_21_CLOSES")
    return result, warnings


def calculate(raw, dataset_id, venue):
    if len(raw) > MAX_BYTES:
        raise InvalidInput("INPUT_TOO_LARGE")
    if not DIGEST.fullmatch(dataset_id) or venue not in VENUES:
        raise InvalidInput("INVALID_BINDING")
    actual = hashlib.sha256(raw).hexdigest()
    if actual != dataset_id:
        raise InvalidInput("SNAPSHOT_CORRUPT")
    try:
        data = json.loads(raw.decode("utf-8"), object_pairs_hook=unique_keys,
                          parse_constant=invalid_constant)
    except (ValueError, RecursionError) as err:
        raise InvalidInput("INVALID_JSON") from err
    return result_for(data, dataset_id, actual, venue)


def result_for(data, dataset_id, actual, venue):
    closes = validated_closes(data, venue)
    values, warnings = metrics(closes)
    return {"dataset_id": dataset_id, "input_sha256": actual, "tool_version": TOOL_VERSION,
            "parameters": {"rsi_period": RSI_PERIOD, "bollinger_period": BAND_PERIOD,
                           "bollinger_multiplier": 2, "bollinger_ddof": 0,
                           "volatility_period": VOL_PERIOD, "volatility_ddof": 1, "annualized": False},
            "data_window": {"venue": venue, "symbol": data["symbol"], "timeframe": data["timeframe"],
                            "as_of": data["as_of"], "first_open_time": data["bars"][0]["open_time"],
                            "last_close_time": data["bars"][-1]["close_time"], "row_count": len(closes)},
            "metrics": values, "quality_status": "INSUFFICIENT_HISTORY" if warnings else "OK",
            "warnings": warnings}


def from_parquet(raw, dataset_id, venue, input_hash):
    import pyarrow as pa
    import pyarrow.parquet as pq

    if len(raw) > MAX_BYTES:
        raise InvalidInput("INPUT_TOO_LARGE")
    actual = hashlib.sha256(raw).hexdigest()
    if actual != input_hash:
        raise InvalidInput("SNAPSHOT_CORRUPT")
    names = ["venue", "symbol", "timeframe", "open_time", "close_time", "open", "high", "low", "close", "volume"]
    source = pq.ParquetFile(pa.BufferReader(raw), pre_buffer=False, thrift_string_size_limit=MAX_BYTES,
                            thrift_container_size_limit=10000)
    footer, schema = source.metadata, source.schema_arrow
    if footer.num_columns != len(names) or schema.names != names or not 1 <= footer.num_rows <= MAX_ROWS:
        raise InvalidInput("INVALID_SCHEMA")
    if any(f.nullable or f.type != (pa.int64() if f.name.endswith("_time") else pa.string()) for f in schema):
        raise InvalidInput("INVALID_SCHEMA")
    if not 1 <= footer.num_row_groups <= footer.num_rows or sum(
            footer.row_group(i).total_byte_size for i in range(footer.num_row_groups)) > MAX_BYTES:
        raise InvalidInput("INVALID_WINDOW")
    m = json.loads((schema.metadata or {}).get(b"fin.dataset", b"null"), object_pairs_hook=unique_keys)
    if (not isinstance(m, dict) or set(m) != {"format", "dataset_id", "venue", "symbol", "timeframe", "as_of", "rows"}
            or m["format"] != "bars-parquet/v1" or m["dataset_id"] != dataset_id or m["venue"] != venue
            or type(m["rows"]) is not int or m["rows"] != footer.num_rows):
        raise InvalidInput("INVALID_BINDING")
    bars = []
    for batch in source.iter_batches(batch_size=256, use_threads=False):
        for row in batch.to_pylist():
            if any(row.pop(k) != m[k] for k in ("venue", "symbol", "timeframe")):
                raise InvalidInput("SCOPE_MISMATCH")
            bars.append(row)
    if len(bars) != m["rows"]:
        raise InvalidInput("INVALID_WINDOW")
    data = {"schema_version": "bars/v1", "venue": venue, "symbol": m["symbol"], "timeframe": m["timeframe"],
            "as_of": m["as_of"], "bars": bars}
    return result_for(data, dataset_id, actual, venue)


def read_result(args):
    if (len(args) not in (2, 3) or not DIGEST.fullmatch(args[0]) or args[1] not in VENUES
            or (len(args) == 3 and not DIGEST.fullmatch(args[2]))):
        raise InvalidInput("INVALID_BINDING")
    path = Path("/input/bars.parquet") if len(args) == 3 else INPUT
    try:
        with path.open("rb") as source:
            raw = source.read(MAX_BYTES + 1)
    except FileNotFoundError as err:
        raise InvalidInput("SNAPSHOT_MISSING") from err
    except OSError as err:
        raise InvalidInput("INPUT_UNREADABLE") from err
    return from_parquet(raw, *args) if len(args) == 3 else calculate(raw, *args)


def main(args):
    print(json.dumps(read_result(args), allow_nan=False, separators=(",", ":")))


if __name__ == "__main__":
    try:
        main(sys.argv[1:])
    except InvalidInput as err:
        print(json.dumps({"error": str(err)}), file=sys.stderr)
        sys.exit(1)
