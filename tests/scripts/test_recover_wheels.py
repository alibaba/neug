"""Partial PyPI recovery must preserve the verified release artifacts."""

import hashlib
import json
import tempfile
import unittest
import zipfile
from pathlib import Path

from scripts.recover_wheels import inspect_wheels


class RecoveryChecks(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.plan = {
            "platforms": [
                "linux-x86_64",
                "linux-arm64",
                "osx-arm64",
                "windows-x86_64",
                "windows-arm64",
            ],
            "python_versions": ["3.8", "3.9", "3.10", "3.11", "3.12", "3.13", "3.14"],
        }
        self.manifest = self.root / "reuse-manifest-123" / "plan.json"
        self.manifest.parent.mkdir()
        self.manifest.write_text(json.dumps(self.plan))
        self.wheels = []
        for platform in self.plan["platforms"]:
            artifact = "macos-arm64" if platform == "osx-arm64" else platform
            folder = self.root / f"wheels-{artifact}-123"
            folder.mkdir()
            wheel = folder / f"neug-0.4.0-cp312-cp312-{platform}.whl"
            with zipfile.ZipFile(wheel, "w") as archive:
                archive.writestr(
                    "neug-0.4.0.dist-info/METADATA", "Name: neug\nVersion: 0.4.0\n"
                )
            self.wheels.append(wheel)

    def published(self):
        return {p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in self.wheels}

    def test_partial_upload_returns_only_missing_originals(self):
        published = self.published()
        del published[self.wheels[-1].name]
        _, wheels, missing = inspect_wheels(self.root, "0.4.0", published)
        self.assertEqual(len(wheels), 5)
        self.assertEqual(missing, [self.wheels[-1]])

    def test_complete_identical_release_needs_no_upload(self):
        self.assertEqual(inspect_wheels(self.root, "0.4.0", self.published())[2], [])

    def test_published_hash_mismatch_is_fatal(self):
        published = self.published()
        published[self.wheels[0].name] = "0" * 64
        with self.assertRaisesRegex(ValueError, "hash differs"):
            inspect_wheels(self.root, "0.4.0", published)

    def test_absent_platform_artifact_is_fatal(self):
        self.wheels[0].unlink()
        with self.assertRaisesRegex(ValueError, "Missing wheel artifact"):
            inspect_wheels(self.root, "0.4.0", {})

    def test_partial_python_plan_is_fatal(self):
        self.plan["python_versions"] = ["3.12"]
        self.manifest.write_text(json.dumps(self.plan))
        with self.assertRaisesRegex(ValueError, "full Python"):
            inspect_wheels(self.root, "0.4.0", {})

    def test_unexpected_version_is_fatal(self):
        with self.assertRaisesRegex(ValueError, "Unexpected wheel version"):
            inspect_wheels(self.root, "0.4.1", {})


if __name__ == "__main__":
    unittest.main()
