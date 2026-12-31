"""The installer and the extension publisher must agree on ABI-tagged names."""

import tempfile
import unittest
import zipfile
from pathlib import Path
from unittest.mock import patch

from scripts import publish_extensions_from_wheel as publisher


class ExtensionABITests(unittest.TestCase):
    def test_wheel_and_linux_variants_keep_the_logical_name(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            wheel = root / "fixture.whl"
            packages = root / "extension-packages-linux-x86_64-test"
            suffix = publisher.EXTENSION_SUFFIX
            with zipfile.ZipFile(wheel, "w") as archive:
                archive.writestr("extension/fts/libfts.neug_extension", b"legacy")
            with self.assertRaises(FileNotFoundError):
                publisher.extract_extensions(wheel, ["fts"], "linux_x86_64", packages)

            with zipfile.ZipFile(wheel, "a") as archive:
                archive.writestr(f"extension/fts/libfts{suffix}", b"current")
            files = publisher.extract_extensions(
                wheel, ["fts"], "linux_x86_64", packages
            )
            self.assertEqual(files["fts"][0].read_bytes(), b"current")
            (packages / f"libfts-cxx11abi{suffix}").write_bytes(b"node")
            (packages / "libfts.neug_extension").write_bytes(b"legacy")
            matrix = [{"platform": "linux-x86_64", "oss_platform": "linux_x86_64"}]
            with patch.object(publisher, "upload_artifacts") as upload:
                publisher.publish_from_artifacts(root, matrix, "1.0.0")
            self.assertEqual(upload.call_count, 2)
            self.assertEqual(
                {call.args[0]["fts"][0].name for call in upload.call_args_list},
                {f"libfts{suffix}", f"libfts-cxx11abi{suffix}"},
            )
