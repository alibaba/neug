"""The installer and the extension publisher must agree on versioned paths."""

import hashlib
import tempfile
import unittest
import zipfile
from pathlib import Path
from unittest.mock import patch

from scripts import ci_plan
from scripts import publish_extensions_from_wheel as publisher


class ExtensionVersionTests(unittest.TestCase):
    def test_wheel_and_linux_variants_keep_the_logical_name(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            wheel = root / "fixture.whl"
            packages = root / "extension-packages-linux-x86_64-test"
            suffix = publisher.EXTENSION_SUFFIX
            with zipfile.ZipFile(wheel, "w") as archive:
                archive.writestr("extension/fts/libfts.neug_extension", b"legacy")
                archive.writestr("extension/fts/libfts-abi2.neug_extension", b"tagged")
                archive.writestr("extension/v0.9.0/fts/libfts.neug_extension", b"older")
            with self.assertRaises(FileNotFoundError):
                publisher.extract_extensions(
                    wheel, ["fts"], "linux_x86_64", packages, "v1.0.0"
                )

            with zipfile.ZipFile(wheel, "a") as archive:
                archive.writestr(f"extension/v1.0.0/fts/libfts{suffix}", b"current")
            files = publisher.extract_extensions(
                wheel, ["fts"], "linux_x86_64", packages, "v1.0.0"
            )
            self.assertEqual(files["fts"][0].read_bytes(), b"current")
            node = packages / f"libfts-cxx11abi{suffix}"
            node.write_bytes(b"node")
            node.with_suffix(node.suffix + ".sha256").write_text(
                hashlib.sha256(b"node").hexdigest()
            )
            (packages / "libfts-abi2.neug_extension").write_bytes(b"legacy")
            matrix = [{"platform": "linux-x86_64", "oss_platform": "linux_x86_64"}]
            with patch.object(publisher, "upload_artifacts") as upload:
                publisher.publish_from_artifacts(root, matrix, "1.0.0")
            self.assertEqual(upload.call_count, 2)
            self.assertEqual(
                {call.args[0]["fts"][0].name for call in upload.call_args_list},
                {f"libfts{suffix}", f"libfts-cxx11abi{suffix}"},
            )

    def test_repository_is_separate_from_previous_untagged_downloads(self):
        for version in ("v1.0.0", "1.0.0"):
            for filename in ("libfts.neug_extension", "libfts-cxx11abi.neug_extension"):
                self.assertEqual(
                    publisher.oss_object_name(version, "linux_x86_64", "fts", filename),
                    f"neug/extensions/v1.0.0/linux_x86_64/extension/fts/{filename}",
                )

    def test_complete_release_matrix_is_checked_before_any_upload(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            matrix = ci_plan.resolve()["matrix"]
            suffix = publisher.EXTENSION_SUFFIX
            for row in matrix:
                platform = row["platform"]
                packages = root / f"extension-packages-{platform}-test"
                packages.mkdir()
                variants = ["", "-cxx11abi"] if platform.startswith("linux-") else [""]
                for name in row["extensions"].split(";"):
                    for variant in variants:
                        path = packages / f"lib{name}{variant}{suffix}"
                        path.write_bytes(b"binary")
                        path.with_suffix(path.suffix + ".sha256").write_text(
                            hashlib.sha256(b"binary").hexdigest() + "\n"
                        )

            arm = root / "extension-packages-linux-arm64-test"
            fts = arm / f"libfts-cxx11abi{suffix}"
            legacy = arm / "libfts-cxx11abi-abi2.neug_extension"
            with patch.object(publisher, "upload_artifacts") as upload:
                fts.rename(legacy)
                with self.assertRaisesRegex(RuntimeError, "linux-arm64.*cxx11abi.*fts"):
                    publisher.publish_from_artifacts(root, matrix, "1.0.0")
                upload.assert_not_called()

                legacy.rename(fts)
                checksum = fts.with_suffix(fts.suffix + ".sha256")
                checksum.unlink()
                with self.assertRaisesRegex(RuntimeError, "Missing checksum"):
                    publisher.publish_from_artifacts(root, matrix, "1.0.0")
                upload.assert_not_called()

                checksum.write_text(hashlib.sha256(b"binary").hexdigest())
                fts.write_bytes(b"wrong build")
                with self.assertRaisesRegex(RuntimeError, "Checksum mismatch"):
                    publisher.publish_from_artifacts(root, matrix, "1.0.0")
                upload.assert_not_called()

                fts.write_bytes(b"binary")
                publisher.publish_from_artifacts(root, matrix, "1.0.0")
                self.assertCountEqual(
                    [call.args[2] for call in upload.call_args_list],
                    [row["oss_platform"] for row in matrix]
                    + [
                        row["oss_platform"]
                        for row in matrix
                        if row["platform"].startswith("linux-")
                    ],
                )
