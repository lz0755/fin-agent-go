"""Negative controls for the formatter and the demo supervisor (Linux)."""

import json
import os
from pathlib import Path
import shutil
import signal
import socket
import subprocess
import tempfile
import time
import unittest
from urllib.request import ProxyHandler, build_opener

ROOT = Path(__file__).resolve().parents[2]


class ReviewChecks(unittest.TestCase):
    def test_retention_pins(self):
        frozen = json.loads((ROOT / "releases/offline-v1/snapshots.json").read_text())
        policy = json.loads((ROOT / "deploy/replay-retention.json").read_text())
        self.assertEqual(policy["days"], 30)
        self.assertEqual(policy["development_ids"], [])
        for case in [frozen["default"], *frozen["research"]]:
            self.assertTrue(set(case["datasets"] + case["news"]) <= set(policy["protected_ids"]))

    def test_fmt(self):
        make = shutil.which("make")
        self.assertIsNotNone(make)
        with tempfile.TemporaryDirectory() as tmp:
            for command in (None, "echo failed >&2; exit 2", "echo bad.go", "exit 0"):
                with self.subTest(command=command):
                    if command:
                        tool = Path(tmp) / "gofmt"
                        tool.write_text("#!/bin/sh\n" + command + "\n")
                        tool.chmod(0o700)
                    result = subprocess.run([make, "fmt-check"], cwd=ROOT, env={"PATH": tmp},
                                            capture_output=True, text=True, timeout=10)
                    self.assertEqual(result.returncode == 0, command == "exit 0", result)
                    if command and "failed" in command:
                        self.assertIn("failed", result.stderr)
                    if command and "bad.go" in command:
                        self.assertIn("bad.go", result.stdout)

    def test_demo_supervisor(self):
        # Exercise the unmodified launcher, real PostgreSQL, venue socket,
        # sender and HTTP process. The shim only records the sender PID.
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            for name in ("scripts", "deploy", "internal"):
                (root / name).symlink_to(ROOT / name)
            (root / "bin").mkdir()
            (root / "bin/fin-agent").symlink_to(ROOT / "bin/fin-agent")
            (root / "bin/demo").symlink_to(ROOT / "bin/replay-demo")
            shim = root / "bin/replay-demo"
            shim.write_text('#!/bin/sh\necho $$ > sender.pid\nexec bin/demo "$@"\n')
            shim.chmod(0o700)
            with socket.socket() as sock:
                sock.bind(("127.0.0.1", 0))
                address = sock.getsockname()
            url = "http://%s:%d/console/" % address
            local = build_opener(ProxyHandler({}))
            env = dict(os.environ, FIN_DEMO_LISTEN="%s:%d" % address)
            with subprocess.Popen(["sh", "scripts/demo-console.sh"], cwd=root, env=env,
                                  stdout=subprocess.DEVNULL, stderr=subprocess.PIPE,
                                  text=True, start_new_session=True) as demo:
                try:
                    deadline = time.monotonic() + 75
                    while True:
                        if demo.poll() is not None:
                            self.fail(demo.stderr.read())
                        try:
                            with local.open(url, timeout=1) as response:
                                self.assertEqual(response.status, 200)
                            break
                        except OSError:
                            self.assertLess(time.monotonic(), deadline)
                            time.sleep(0.1)
                    os.kill(int((root / "sender.pid").read_text()), signal.SIGKILL)
                    _, diag = demo.communicate(timeout=20)
                    self.assertGreater(demo.returncode, 0)
                    self.assertIn("正在关闭操作台", diag)
                    with socket.socket() as sock:
                        self.assertNotEqual(sock.connect_ex(address), 0)
                finally:
                    if demo.poll() is None:
                        os.killpg(demo.pid, signal.SIGTERM)
                        demo.wait(timeout=20)


if __name__ == "__main__":
    unittest.main(verbosity=2)
