"""Bounded test-only jobs used to observe cancellation and worker death."""
import json
import sys
import time

sys.path.insert(0, "/app")
import indicators

result = indicators.read_result(sys.argv[1:])
rows = result["data_window"]["row_count"]
if rows in (21, 22, 23):
    time.sleep(120)
elif rows == 20:
    time.sleep(3)
print(json.dumps(result, allow_nan=False))
