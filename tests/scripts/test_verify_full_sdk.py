"""Full SDK consumer isolation and portable dependency checks."""

import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from scripts import verify_full_sdk as verify


class FullSDKChecks(unittest.TestCase):
    def test_environment_cannot_supply_developer_libraries_or_extensions(self):
        with patch.dict(
            os.environ,
            {
                "DYLD_LIBRARY_PATH": "/developer/lib",
                "LD_LIBRARY_PATH": "/developer/lib",
                "CMAKE_PREFIX_PATH": "/developer",
                "NEUG_EXTENSION_HOME_PYENV": "/developer/extensions",
                "CPATH": "/developer/include",
                "CFLAGS": "-I/developer/include",
            },
        ):
            env = verify.clean_environment()
            for key in (
                "DYLD_LIBRARY_PATH",
                "LD_LIBRARY_PATH",
                "CMAKE_PREFIX_PATH",
                "NEUG_EXTENSION_HOME_PYENV",
                "CPATH",
                "CFLAGS",
            ):
                self.assertNotIn(key, env)

    def test_linux_missing_external_and_nonportable_dependencies(self):
        root = Path("/sdk").resolve()
        binary = root / "lib/libneug.so"
        for output in (
            "libcrypto.so => not found",
            "libcrypto.so => /opt/producer/libcrypto.so (0x1234)",
        ):
            with self.subTest(output=output), patch.object(
                verify.package, "run", return_value=output
            ), self.assertRaises(RuntimeError):
                verify.check_dependencies(binary, root, "Linux", {})
        with patch.object(
            verify.package,
            "run",
            side_effect=[
                "libc.so.6 => /lib/libc.so.6 (0x1234)",
                "(RUNPATH) Library runpath: [/opt/producer/lib]",
            ],
        ), self.assertRaisesRegex(RuntimeError, "Nonportable runtime path"):
            verify.check_dependencies(binary, root, "Linux", {})
        with patch.object(
            verify.package,
            "run",
            side_effect=[
                "libcrypto.so => /sdk/lib/neug.libs/libcrypto.so (0x1234)",
                "(RUNPATH) Library runpath: [$ORIGIN/neug.libs]",
            ],
        ):
            verify.check_dependencies(binary, root, "Linux", {})

    def test_macos_rejects_build_dependencies_and_rpaths(self):
        root = Path("/sdk")
        binary = root / "lib/libneug.dylib"
        for dependency, rpaths in (
            ("/opt/homebrew/lib/libcrypto.dylib", []),
            ("@rpath/libcrypto.dylib", ["/opt/producer/lib"]),
        ):
            with self.subTest(dependency=dependency, rpaths=rpaths), patch.object(
                verify.package,
                "run",
                side_effect=[
                    f"{binary}:\n\t{dependency} (compatibility version 1.0.0)",
                    f"{binary}:",
                ],
            ), patch.object(
                verify.package, "rpaths", return_value=rpaths
            ), self.assertRaises(
                RuntimeError
            ):
                verify.check_dependencies(binary, root, "Darwin", {})

    def test_macos_distinguishes_library_id_from_a_load_command(self):
        root = Path("/sdk")
        binary = root / "lib/libssl.dylib"
        install_id = "/opt/homebrew/lib/libssl.dylib"
        own_id = f"\t{install_id} (compatibility version 3.0.0)\n"
        for dependency in ("@loader_path/libcrypto.dylib", install_id):
            with self.subTest(dependency=dependency), patch.object(
                verify.package,
                "run",
                side_effect=[
                    f"{binary}:\n{own_id}\t{dependency} (compatibility version 3.0.0)",
                    f"{binary}:\n{install_id}",
                ],
            ), patch.object(verify.package, "rpaths", return_value=[]):
                if dependency == install_id:
                    with self.assertRaisesRegex(RuntimeError, "Nonportable dependency"):
                        verify.check_dependencies(binary, root, "Darwin", {})
                else:
                    verify.check_dependencies(binary, root, "Darwin", {})

    def test_windows_rejects_unbundled_dll_and_accepts_system_or_packaged_dll(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            system = root / "Windows"
            (system / "System32").mkdir(parents=True)
            (system / "System32/KERNEL32.dll").touch()
            (root / "libcrypto.dll").touch()
            env = {"SystemRoot": str(system)}
            for dependency, accepted in (
                ("missing.dll", False),
                ("libcrypto.dll", True),
                ("KERNEL32.dll", True),
                ("api-ms-win-core-test.dll", True),
            ):
                with self.subTest(dependency=dependency), patch.object(
                    verify.package, "run", return_value=f"    {dependency}\n"
                ):
                    if accepted:
                        verify.check_dependencies(
                            root / "neug.dll", root, "Windows", env
                        )
                    else:
                        with self.assertRaisesRegex(RuntimeError, "Unbundled DLL"):
                            verify.check_dependencies(
                                root / "neug.dll", root, "Windows", env
                            )


if __name__ == "__main__":
    unittest.main()
