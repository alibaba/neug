"""Check how the full SDK resolves and bundles native dependencies."""

import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from scripts import package_full_sdk


class FullSDKPackagingTests(unittest.TestCase):
    def test_extension_resolves_dependency_already_bundled_from_core(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            runtime = root / "sdk"
            runtime.mkdir()
            core = runtime / "libneug.so"
            extension = runtime / "libparquet.neug_extension"
            mimalloc = root / "libmimalloc.so.2"
            mimalloc.write_bytes(b"allocator")
            bundled = runtime / "neug.libs" / mimalloc.name

            def ldd(command, *, text, env):
                if command == ["ldd", core]:
                    return f"{mimalloc.name} => {mimalloc} (0x1234)"
                self.assertEqual(command, ["ldd", extension])
                self.assertIn(
                    str(bundled.parent), env["LD_LIBRARY_PATH"].split(os.pathsep)
                )
                self.assertTrue(bundled.is_file())
                return f"{mimalloc.name} => {bundled} (0x1234)"

            with (
                patch.object(
                    package_full_sdk.subprocess, "check_output", side_effect=ldd
                ),
                patch.object(package_full_sdk.subprocess, "run") as patch_rpath,
            ):
                package_full_sdk.bundle_linux(
                    runtime, [core, extension], root / "build"
                )

            self.assertEqual(bundled.read_bytes(), mimalloc.read_bytes())
            self.assertEqual(patch_rpath.call_count, 3)
            patch_rpath.assert_any_call(
                [
                    "patchelf",
                    "--set-rpath",
                    "$ORIGIN/../../..:$ORIGIN/../../../neug.libs:$ORIGIN",
                    extension,
                ],
                check=True,
            )
