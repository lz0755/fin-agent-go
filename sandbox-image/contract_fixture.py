"""Fixed integration fixtures installed only in two test images."""
import json
import os
import sys
import time
from pathlib import Path

sys.path.insert(0, "/app")
import indicators


def isolation():
    status = dict(line.split(":", 1) for line in Path("/proc/self/status").read_text().splitlines() if ":" in line)
    assert os.getuid() == os.getgid() == 65532
    assert int(status["CapEff"], 16) == 0 and int(status["NoNewPrivs"]) == 1 and int(status["Seccomp"]) == 2
    assert sorted(p.name for p in Path("/input").iterdir()) == ["bars.parquet"]
    assert not Path("/var/run/docker.sock").exists() and "FIN_CONTRACT_CANARY" not in os.environ
    assert "FIN_DATABASE_URL" not in os.environ and not list(Path("/tmp").glob("fin-contract-canary-*"))
    assert {p.name for p in Path("/sys/class/net").iterdir()} == {"lo"}
    assert os.statvfs("/").f_flag & os.ST_RDONLY and os.statvfs("/input/bars.parquet").f_flag & os.ST_RDONLY
    tmp = os.statvfs("/tmp")
    assert tmp.f_blocks * tmp.f_frsize == 128 * 1024 * 1024
    cgroup = Path("/sys/fs/cgroup")
    if (cgroup / "cgroup.controllers").is_file():
        quota, period = (cgroup / "cpu.max").read_text().split()
        assert int(quota) == int(period) and int((cgroup / "memory.max").read_text()) == 1 << 30
        assert int((cgroup / "memory.swap.max").read_text()) == 0 and int((cgroup / "pids.max").read_text()) == 64
    else:
        cpu = cgroup / "cpu"
        assert int((cpu / "cpu.cfs_quota_us").read_text()) == int((cpu / "cpu.cfs_period_us").read_text())
        assert int((cgroup / "memory/memory.limit_in_bytes").read_text()) == 1 << 30
        assert int((cgroup / "memory/memory.memsw.limit_in_bytes").read_text()) == 1 << 30
        assert int((cgroup / "pids/pids.max").read_text()) == 64
    # Keep the two real containers alive while the host inspects their separate bind mounts.
    time.sleep(6)


def main(mode, args):
    result = indicators.read_result(args)
    if mode == "isolation":
        isolation()
        print(json.dumps(result, allow_nan=False))
        return
    assert mode == "invalid"
    rows = result["data_window"]["row_count"]
    if rows == 21:
        print('{"dataset_id":')
    elif rows == 22:
        result["metrics"]["rsi_14"] = float("nan")
        print(json.dumps(result))
    elif rows == 23:
        result["metrics"]["rsi_14"] = "placeholder"
        print(json.dumps(result).replace('"placeholder"', "1e999"))
    elif rows == 24:
        result["input_sha256"] = result["dataset_id"]
        print(json.dumps(result, allow_nan=False))
    else:
        raise AssertionError("unexpected fixture window")


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2:])
