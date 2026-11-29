#!/usr/bin/env python3
"""Use new application processes for the checkpoint resume and the account restart."""
import json
import os
import secrets
import socket
import time
import urllib.error
import urllib.request
from pathlib import Path
import subprocess
import sys

root, tmp = map(Path, sys.argv[1:])
config = json.loads((root / "deploy/replay.json").read_text())
config["snapshot_dir"] = str(tmp / "archive")
cfg = tmp / "config.json"
cfg.write_text(json.dumps(config))
base = [root / "bin/fin-agent", "-config", cfg]
cap = root / "bin/capability"


def run(*args):
    result = subprocess.run(args, capture_output=True, text=True, timeout=25)
    if result.returncode:
        raise RuntimeError(result.stderr)
    return json.loads(result.stdout) if result.stdout else None


run(*base, "migrate")
interrupted = run(cap, "start")
assert interrupted["status"] == "INTERRUPTED"
resumed = run(cap, "resume", interrupted["checkpoint"], interrupted["interrupt"])
assert resumed["status"] == "RESUMED" and resumed["checkpoint"] == interrupted["checkpoint"]
assert resumed["report"] == "fixture-quote-1|counter:BTCUSDT"
fixture = root / "evals/fixtures/replay-v1.json"
ids = run(*base, "import-fixture", fixture)
a = run(*base, "account")
assert a["valuation"]["managed_nav"] == a["baseline"]["nav"] == "35000"
second = json.loads(fixture.read_text())
second["as_of"] += 1000
second["dataset"]["as_of"] = second["account"]["observed_at"] = second["as_of"]
second["account"]["quotes"][0].update(bid="58999", ask="59001", source_time=second["as_of"], received_at=second["as_of"])
f2 = tmp / "second.json"
f2.write_text(json.dumps(second))
run(*base, "import-fixture", f2)
b = run(*base, "account")
assert a["account_epoch"] == b["account_epoch"] and a["baseline"] == b["baseline"]
assert b["pnl_since_baseline"] == "-500" and b["portfolio_version"] == a["portfolio_version"]
assert b["valuation"]["outside_scope"][0]["asset"] == "BNB"
# Exercise the actual server and graceful shutdown on the imported database.
with socket.socket() as sock:
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
config["listen"] = f"127.0.0.1:{port}"
cfg.write_text(json.dumps(config))
token = secrets.token_hex(32)
origin = f"http://127.0.0.1:{port}"
opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
service = subprocess.Popen([*base, "serve"], env={**os.environ, "FIN_API_TOKEN": token},
                           stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True)
try:
    deadline = time.monotonic() + 5
    while True:
        try:
            with opener.open(origin+"/healthz", timeout=.5) as res:
                assert json.load(res)["mode"] == "replay"
            break
        except urllib.error.URLError:
            if service.poll() is not None or time.monotonic() >= deadline:
                raise RuntimeError("API did not start")
            time.sleep(.05)
    for path in ["/api/account", "/api/datasets/"+ids["dataset_id"], "/api/evidence/"+ids["news_id"]]:
        req = urllib.request.Request(origin+path, headers={"Authorization": "Bearer "+token})
        with opener.open(req, timeout=2) as res:
            data = json.load(res)
            assert res.status == 200 and res.headers["X-Request-ID"]
        if path == "/api/account":
            assert data["baseline"] == b["baseline"] and data["pnl_since_baseline"] == "-500"
finally:
    service.terminate()
    try:
        _, logs = service.communicate(timeout=7)
    except subprocess.TimeoutExpired:
        service.kill()
        service.wait()
        raise
assert service.returncode == 0 and token not in logs
print(json.dumps({"http_reads": 3, "checkpoint": resumed["status"], "report": resumed["report"], **ids,
                  "epoch": b["account_epoch"], "baseline": b["baseline"]["nav"],
                  "nav_after_restart": b["valuation"]["managed_nav"], "pnl": b["pnl_since_baseline"]}))
