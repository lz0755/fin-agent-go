"""Finite numerical acceptance cases, installed only in the resource test image."""
import json
from pathlib import Path
import sys
import time

sys.path.insert(0, "/app")
import indicators


def verify_memory_boundary():
    root = Path("/sys/fs/cgroup")
    if (root / "memory.max").is_file():
        limit = (root / "memory.max").read_text().strip()
        swap = (root / "memory.swap.max").read_text().strip()
        return limit == str(1 << 30) and swap == "0"
    memory = root / "memory"
    limit = (memory / "memory.limit_in_bytes").read_text().strip()
    combined = (memory / "memory.memsw.limit_in_bytes").read_text().strip()
    return limit == combined == str(1 << 30)


def fixture():
    result = indicators.read_result(sys.argv[1:])
    rows = result["data_window"]["row_count"]
    if rows == 19:
        return 137
    if rows == 20:
        print("{")
    elif rows in (21, 22):
        stream, chunks = (sys.stdout.buffer, 80) if rows == 21 else (sys.stderr.buffer, 24)
        for _ in range(chunks):
            stream.write(b"." * 4096)
            stream.flush()
        time.sleep(4)
    elif rows == 23:
        if not verify_memory_boundary():
            return 78
        # Hold a finite set of ordinary numerical buffers within this single
        # verified 1 GiB container. Allow a concurrent healthy job to finish.
        time.sleep(2)
        blocks = []
        for _ in range(64):
            blocks.append(bytearray(b"1") * (16 << 20))
            time.sleep(0.075)
        return 79  # cgroup did not enforce the expected boundary
    else:
        print(json.dumps(result, allow_nan=False))
    return 0


if __name__ == "__main__":
    sys.exit(fixture())
