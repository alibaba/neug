"""Release boundaries: only complete, matching assets may be published or reused."""

import fnmatch
import hashlib
import io
import json
import shutil
import tarfile
import tempfile
import unittest
import urllib.error
from pathlib import Path
from unittest.mock import patch

from scripts import package_c_api as package
from scripts import release_c_api as release
from scripts import resolve_reuse


class ReleaseChecks(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.assets = self.root / "assets"
        self.assets.mkdir()
        self.platforms = list(release.PLATFORMS)
        self.commit = "a" * 40
        for platform in self.platforms:
            self.make_archive(platform)

    def make_archive(
        self,
        platform_id,
        *,
        archive_variant="lite",
        archive_extensions=None,
        **overrides,
    ):
        platform = platform_id
        name = release.asset_names("v1.2.3", [platform], archive_variant)[0]
        files = {
            p: b"test payload" for p in package.payload(release.PLATFORMS[platform])
        }
        extensions = ["gds"] if archive_variant == "full" else []
        if archive_extensions is not None:
            extensions = archive_extensions
        if archive_variant == "full":
            files["proto/error.proto"] = b"test protocol"
            files["NOTICE.txt"] = b"test notice"
            runtime = "bin" if release.PLATFORMS[platform] == "Windows" else "lib"
            for extension in extensions:
                files[
                    f"{runtime}/extension/{extension}/lib{extension}.neug_extension"
                ] = b"test extension"
        metadata = {
            "version": "1.2.3",
            "platform": platform,
            "variant": archive_variant,
            "extensions": extensions,
            "source_commit": self.commit,
            "source_has_local_changes": False,
            "files": {p: hashlib.sha256(data).hexdigest() for p, data in files.items()},
        }
        metadata.update(overrides)
        files["manifest.json"] = json.dumps(metadata).encode()
        archive = self.assets / name
        with tarfile.open(archive, "w:gz") as tar:
            for path, data in files.items():
                info = tarfile.TarInfo("package/" + path)
                info.size = len(data)
                tar.addfile(info, io.BytesIO(data))
        archive.with_name(name + ".sha256").write_text(
            package.sha256(archive) + "  " + name
        )

    def test_complete_set_and_metadata_rejections(self):
        files = release.validate_packages(
            self.assets, "v1.2.3", self.platforms, self.commit
        )
        self.assertEqual(len(files), len(self.platforms) * 2)
        for field, value in (
            ("version", "9.9.9"),
            ("platform", "linux-arm64"),
            ("variant", "full"),
            ("source_commit", "b" * 40),
            ("source_has_local_changes", True),
            ("files", {"../../escape": "0" * 64}),
        ):
            with self.subTest(field=field):
                self.make_archive("linux-x86_64", **{field: value})
                with self.assertRaises(RuntimeError):
                    release.validate_packages(
                        self.assets, "v1.2.3", self.platforms, self.commit
                    )
        self.make_archive("linux-x86_64")
        files[0].write_bytes(b"corrupt archive")
        with self.assertRaisesRegex(RuntimeError, "SHA256 mismatch"):
            release.validate_packages(self.assets, "1.2.3", self.platforms, self.commit)
        files[0].unlink()
        with self.assertRaisesRegex(RuntimeError, "Unexpected release files"):
            release.validate_packages(self.assets, "1.2.3", self.platforms, self.commit)

    def test_full_sdk_release_pattern_excludes_verification_reports(self):
        github = package.ROOT / ".github"
        pattern = next(
            line.strip().removeprefix("pattern: ")
            for line in (github / "workflows/release.yml").read_text().splitlines()
            if line.strip().startswith("pattern: full-sdk-")
        ).split("${{", 1)[0]
        archive_name = next(
            line.strip().removeprefix("name: ")
            for line in (github / "actions/package-full-sdk/action.yml")
            .read_text()
            .splitlines()
            if line.strip().startswith("name: full-sdk-")
        )
        report_name = next(
            line.strip().removeprefix("name: ")
            for line in (github / "workflows/verify-artifacts.yml")
            .read_text()
            .splitlines()
            if line.strip().startswith("name: ")
            and "full-sdk" in line
            and "verification" in line
        )
        for run_id in ("123", "456"):  # Current run and reused dry-run.
            for platform in self.platforms:
                with self.subTest(platform=platform, run_id=run_id):
                    binary = archive_name.replace("${{ inputs.platform }}", platform)
                    report = report_name.replace("${{ matrix.platform }}", platform)
                    self.assertTrue(
                        fnmatch.fnmatchcase(
                            binary.replace("${{ github.run_id }}", run_id),
                            pattern + run_id,
                        )
                    )
                    self.assertFalse(
                        fnmatch.fnmatchcase(
                            report.replace("${{ github.run_id }}", run_id),
                            pattern + run_id,
                        )
                    )

    def test_full_sdk_requires_the_protocol_and_declared_extensions(self):
        shutil.rmtree(self.assets)
        self.assets.mkdir()
        platform = "linux-x86_64"
        self.make_archive(platform, archive_variant="full")
        release.validate_packages(
            self.assets, "v1.2.3", [platform], self.commit, "full"
        )
        self.make_archive(platform, archive_variant="full", extensions=["httpfs"])
        with self.assertRaisesRegex(RuntimeError, "Incomplete full C API package"):
            release.validate_packages(
                self.assets, "v1.2.3", [platform], self.commit, "full"
            )

    def test_publish_rejects_bad_package_before_any_network_call(self):
        self.make_archive("osx-arm64", source_has_local_changes=True)
        with patch.object(release, "gh") as gh:
            with self.assertRaises(RuntimeError):
                release.publish(
                    self.assets, "owner/repo", "v1.2.3", self.platforms, self.commit
                )
            gh.assert_not_called()

    def test_full_sdk_checks_independent_extension_plan_on_every_platform(self):
        shutil.rmtree(self.assets)
        self.assets.mkdir()
        expected = {p: ["gds", "httpfs"] for p in self.platforms}
        for platform in self.platforms:
            self.make_archive(
                platform, archive_variant="full", archive_extensions=expected[platform]
            )
        release.validate_packages(
            self.assets, "v1.2.3", self.platforms, self.commit, "full", expected
        )
        for platform in self.platforms:
            for extensions in ([], ["gds"], ["gds", "httpfs", "fts"], ["gds", "gds"]):
                with self.subTest(platform=platform, extensions=extensions):
                    # The payload and all checksums agree with the wrong manifest.
                    self.make_archive(
                        platform,
                        archive_variant="full",
                        archive_extensions=extensions,
                    )
                    with self.assertRaisesRegex(RuntimeError, "extension set mismatch"):
                        release.validate_packages(
                            self.assets,
                            "v1.2.3",
                            self.platforms,
                            self.commit,
                            "full",
                            expected,
                        )
            self.make_archive(
                platform, archive_variant="full", archive_extensions=expected[platform]
            )

    def test_full_sdk_publish_requires_complete_plan_before_network_calls(self):
        with patch.object(release, "gh") as gh:
            for expected in (None, {}, {"linux-x86_64": ["gds"]}):
                with self.subTest(expected=expected):
                    with self.assertRaisesRegex(RuntimeError, "every platform"):
                        release.publish(
                            self.assets,
                            "owner/repo",
                            "v1.2.3",
                            self.platforms,
                            self.commit,
                            "full",
                            expected,
                        )
            gh.assert_not_called()

    def test_full_sdk_cli_passes_per_platform_extensions_from_plan(self):
        plan = {
            "matrix": [
                {"platform": "linux-x86_64", "extensions": "gds;httpfs"},
                {"platform": "windows-arm64", "extensions": ""},
            ]
        }
        argv = [
            "release_c_api.py",
            "publish",
            "--repo",
            "owner/repo",
            "--version",
            "v1.2.3",
            "--platforms",
            "linux-x86_64,windows-arm64",
            "--directory",
            str(self.assets),
            "--commit",
            self.commit,
            "--variant",
            "full",
            "--plan",
            json.dumps(plan),
        ]
        with patch("sys.argv", argv), patch.object(release, "publish") as publish:
            release.main()
            self.assertEqual(
                publish.call_args.args[-1],
                {"linux-x86_64": ["gds", "httpfs"], "windows-arm64": []},
            )

    def test_publish_retry_skips_identical_assets_and_refuses_replacement(self):
        name = release.asset_names("1.2.3", self.platforms)[0]
        corrupt = False

        def gh(*args):
            if args[1] == "view":
                return json.dumps({"isDraft": False, "assets": [{"name": name}]})
            if args[1] == "download":
                target = Path(args[args.index("--dir") + 1]) / name
                shutil.copyfile(self.assets / name, target)
                if corrupt:
                    target.write_bytes(b"different published bytes")
            return ""

        with patch.object(release, "gh", side_effect=gh) as command:
            release.publish(
                self.assets, "owner/repo", "v1.2.3", self.platforms, self.commit
            )
            upload = command.call_args.args
            self.assertEqual(upload[:3], ("release", "upload", "v1.2.3"))
            self.assertNotIn(str(self.assets / name), upload)
            self.assertNotIn("--clobber", upload)
            command.reset_mock()
            corrupt = True
            with self.assertRaisesRegex(RuntimeError, "refusing to overwrite"):
                release.publish(
                    self.assets, "owner/repo", "v1.2.3", self.platforms, self.commit
                )
            self.assertFalse(any(c.args[1] == "upload" for c in command.call_args_list))

    def test_download_public_assets_and_validate_checksum(self):
        assets = [
            {"name": p.name, "browser_download_url": "https://example.test/" + p.name}
            for p in self.assets.iterdir()
        ]
        metadata = {"tag_name": "v1.2.3", "assets": assets}

        def response(url, **kwargs):
            return io.BytesIO((self.assets / url.rsplit("/", 1)[-1]).read_bytes())

        with patch.object(release, "public_release", return_value=metadata):
            with patch.object(release.urllib.request, "urlopen", side_effect=response):
                dest = self.root / "downloaded"
                release.download(dest, "owner/repo", "1.2.3", self.platforms)
                self.assertEqual(
                    set(p.name for p in dest.iterdir()),
                    set(p.name for p in self.assets.iterdir()),
                )
                archive = next(self.assets.glob("*.tar.gz"))
                archive.write_bytes(b"bad download")
                with self.assertRaisesRegex(RuntimeError, "SHA256 mismatch"):
                    release.download(
                        self.root / "corrupt", "owner/repo", "1.2.3", self.platforms
                    )
            metadata["assets"] = []
            with self.assertRaisesRegex(RuntimeError, "missing C API assets"):
                release.download(
                    self.root / "missing", "owner/repo", "1.2.3", self.platforms
                )

    def test_public_release_version_fallback(self):
        error = urllib.error.HTTPError("url", 404, "Not Found", {}, None)
        with patch.object(
            release.urllib.request,
            "urlopen",
            side_effect=[error, io.BytesIO(b'{"tag_name":"v1.2.3"}')],
        ) as request:
            self.assertEqual(
                release.public_release("owner/repo", "1.2.3")["tag_name"], "v1.2.3"
            )
            self.assertTrue(request.call_args.args[0].endswith("/tags/v1.2.3"))

    def test_reuse_requires_c_api_packages_not_just_logs(self):
        names = ["java-publication-123"]
        for platform in self.platforms:
            names.extend(
                [
                    resolve_reuse.wheel_prefix(platform) + "123",
                    f"full-sdk-{platform}-123",
                    f"extension-packages-{platform}-123",
                    f"c-api-build-logs-{platform}-123",
                ]
            )
        self.assertFalse(resolve_reuse.is_complete(names, self.platforms, True))
        names.extend(
            f"extension-packages-{p}-cxx11abi-123"
            for p in self.platforms
            if p.startswith("linux-")
        )
        self.assertTrue(resolve_reuse.is_complete(names, self.platforms, True))
        self.assertFalse(
            resolve_reuse.is_complete(names, self.platforms, True, self.platforms)
        )
        names.extend(f"c-api-{platform}-123" for platform in self.platforms)
        self.assertTrue(
            resolve_reuse.is_complete(names, self.platforms, True, self.platforms)
        )


if __name__ == "__main__":
    unittest.main()
