"""A complete-looking archive must still reject missing inputs, cases and unearned approvals."""
import base64
import io
import json
from pathlib import Path
import runpy
import shutil
import tempfile
import unittest
from zipfile import ZipFile

ROOT = Path(__file__).resolve().parents[2]
EVIDENCE = runpy.run_path(str(ROOT / "scripts/candidate_evidence.py"))
RELEASE = EVIDENCE["RELEASE"]


class OfflineCandidateTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.directory = Path(tmp.name)
        self.release = self.directory / "edition"
        self.release.mkdir()
        for name in ("manifest.json", "source.bundle", "source-files.sha256", "snapshots.json", "work-packages.tsv",
                     "ci-merge.commit.b64", "GATES.md"):
            shutil.copyfile(RELEASE / name, self.release / name)
        (self.release / "evidence").symlink_to(RELEASE / "evidence", target_is_directory=True)
        self.manifest = json.loads((self.release / "manifest.json").read_text())

    def reject(self, reason):
        (self.release / "manifest.json").write_text(json.dumps(self.manifest))
        with self.assertRaisesRegex(ValueError, reason):
            EVIDENCE["verify"](self.release, self.directory / "checkout")

    def test_missing_source_entry_with_recomputed_checksum(self):
        inventory = self.release / "source-files.sha256"
        inventory.write_text("".join(inventory.read_text().splitlines(keepends=True)[1:]))
        self.manifest["source"]["inventory_sha256"] = EVIDENCE["digest"](inventory)
        self.reject("incomplete source file inventory")

    def test_missing_research_snapshot_with_recomputed_checksum(self):
        catalog = self.release / "snapshots.json"
        rows = json.loads(catalog.read_text())
        rows["research"].pop()
        catalog.write_text(json.dumps(rows))
        self.manifest["inventory"]["snapshots.json"] = EVIDENCE["digest"](catalog)
        self.reject("incomplete snapshot catalog")

    def test_unearned_full_project_approval(self):
        self.manifest["decision"]["public_release_eligible"] = True
        self.reject("unsupported release decision")

    def test_other_merge_tree(self):
        path = self.release / "ci-merge.commit.b64"
        raw = base64.decodebytes(path.read_bytes()).replace(self.manifest["source"]["tree"].encode(), b"0" * 40, 1)
        path.write_bytes(base64.encodebytes(raw))
        self.manifest["inventory"]["ci-merge.commit.b64"] = EVIDENCE["digest"](path)
        self.reject("tested merge is not bound")

    def test_missing_ci_artifact(self):
        self.manifest["qualification"]["artifacts"].pop()
        self.reject("incomplete CI artifact set")

    def test_missing_case_and_skipped_test_in_native_events(self):
        with ZipFile(RELEASE / "evidence/offline-regression-matrix.zip") as archive:
            report = json.loads(EVIDENCE["member"](archive, "report.json"))
            raw = EVIDENCE["member"](archive, "go-test.jsonl")
        report["cases"].pop()
        buf = io.BytesIO()
        with ZipFile(buf, "w") as changed:
            changed.writestr("run/report.json", json.dumps(report))
            changed.writestr("run/go-test.jsonl", raw)
        with ZipFile(buf) as changed, self.assertRaisesRegex(ValueError, "incomplete A01-A26"):
            EVIDENCE["check_report"]("offline-regression-matrix", changed, self.manifest)
        with self.assertRaisesRegex(ValueError, "skipped Go test"):
            EVIDENCE["test_counts"](raw + b'{"Action":"skip","Package":"integration","Test":"TestAbsent"}\n')


if __name__ == "__main__":
    unittest.main()
