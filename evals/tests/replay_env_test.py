"""Check that a fresh checkout and repeat initialization use one private replay identity."""
import os
from pathlib import Path
import shutil
import stat
import subprocess
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[2]
INIT = [sys.executable, "-I", "-B", str(ROOT / "scripts/init-replay-env.py")]


class ReplayEnvironmentTest(unittest.TestCase):
    def test_racing_initializers_and_shell_reloads(self):
        with tempfile.TemporaryDirectory() as root:
            directory = Path(root)
            shutil.copyfile(ROOT / ".env.example", directory / ".env.example")
            children = [subprocess.Popen(INIT, cwd=root, stdout=subprocess.PIPE, stderr=subprocess.STDOUT) for _ in range(2)]
            logs = [child.communicate(timeout=10)[0] for child in children]
            self.assertEqual(sorted(child.returncode for child in children), [0, 1])
            saved = directory / ".env"
            self.assertEqual(stat.S_IMODE(saved.stat().st_mode), 0o600)
            self.assertEqual({p.name for p in directory.iterdir()}, {".env", ".env.example"})
            fields = dict(line.split("=", 1) for line in saved.read_text().splitlines() if line.startswith("FIN_"))
            password, token = fields["FIN_DB_PASSWORD"], fields["FIN_API_TOKEN"]
            for secret in (password, token):
                self.assertRegex(secret, r"^[0-9a-f]{64}$")
                self.assertNotIn(secret.encode(), b"".join(logs))
            self.assertNotEqual(password, token)
            for port in ("", "55432"):
                env = {"PATH": os.defpath, "FIN_DB_PORT": port}
                load = 'set -a; . ./.env; set +a; exec "$@"'
                check = ('test "$FIN_DATABASE_URL" = "postgres://finagent:$FIN_DB_PASSWORD@127.0.0.1:$1/finagent?sslmode=disable" '
                         '&& test "${#FIN_API_TOKEN}" -eq 64')
                subprocess.run(["sh", "-ec", load, "sh", "sh", "-ec", check, "sh", port or "5432"],
                               cwd=root, env=env, check=True)

    def test_existing_or_incomplete_configuration(self):
        with tempfile.TemporaryDirectory() as root:
            directory = Path(root)
            example = directory / ".env.example"
            saved = directory / ".env"
            example.write_text("FIN_DB_PASSWORD=\n")
            self.assertNotEqual(subprocess.run(INIT, cwd=root, capture_output=True).returncode, 0)
            self.assertFalse(saved.exists())
            shutil.copyfile(ROOT / ".env.example", example)
            saved.write_text("existing deployment\n")
            self.assertNotEqual(subprocess.run(INIT, cwd=root, capture_output=True).returncode, 0)
            self.assertEqual(saved.read_text(), "existing deployment\n")


if __name__ == "__main__":
    unittest.main()
