"""Check mobile release contents, including ARM64 device vs simulator swaps."""

import json
import struct
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from scripts import package_mobile as mobile


class MobilePackageTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.native = self.root / "native"
        self.version = (mobile.ROOT / "NEUG_VERSION").read_text().strip()
        self.archive = self.root / f"neug-dart-sdk-{self.version}-mobile.tar.gz"
        for target, name in mobile.TARGETS.items():
            path = self.native / target / name
            path.parent.mkdir(parents=True)
            if target.startswith("ios"):
                platform = 2 if target.endswith("device") else 7
                header = struct.pack("<8I", 0xFEEDFACF, 0x0100000C, 0, 6, 1, 24, 0, 0)
                data = header + struct.pack("<6I", 0x32, 24, platform, 0, 0, 0)
            else:
                machine = 183 if target.endswith("arm64") else 62
                data = b"\x7fELF\x02\x01".ljust(16, b"\0") + struct.pack(
                    "<HH", 3, machine
                )
            path.write_bytes(data.ljust(64, b"\0"))
            path.with_name("libraries.json").write_text(json.dumps([name]))

    def test_round_trip_and_release_checks(self):
        mobile.build(self.archive, self.native, self.version)
        root = mobile.extract_package(self.archive, self.root / "unpacked")
        mobile.validate(root, self.version)
        self.assertFalse((root / "LICENSE").is_symlink())
        with self.assertRaisesRegex(ValueError, "release commit"):
            mobile.validate(root, self.version, "other-commit")
        (root / "lib/neug.dart").write_text("changed")
        with self.assertRaisesRegex(ValueError, "checksum mismatch"):
            mobile.validate(root, self.version)
        with patch(
            "sys.argv", ["package_mobile", "verify", "--directory", str(self.root)]
        ):
            Path(str(self.archive) + ".sha256").write_text("wrong")
            with self.assertRaisesRegex(ValueError, "archive checksum"):
                mobile.main()

    def test_swapped_or_missing_library(self):
        simulator = self.native / "ios_arm64_simulator/libneug.dylib"
        device = self.native / "ios_arm64_device/libneug.dylib"
        simulator.write_bytes(device.read_bytes())
        with self.assertRaisesRegex(ValueError, "ios_arm64_simulator"):
            mobile.build(self.archive, self.native, self.version)
        self.assertFalse(self.archive.exists())
        simulator.unlink()
        with self.assertRaises(FileNotFoundError):
            mobile.build(self.archive, self.native, self.version)
