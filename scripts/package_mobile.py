"""Assemble, validate and publish the NeuG Flutter SDK with four native builds."""

import argparse
import json
import re
import struct
import subprocess
import tarfile
import tempfile
from pathlib import Path

if __package__:
    from .package_c_api import ROOT, extract_package, sha256
    from .release_c_api import publish_files, version_number
else:
    from package_c_api import ROOT, extract_package, sha256
    from release_c_api import publish_files, version_number

SDK = ROOT / "dart-sdk"
SDK_REVISION = (ROOT / ".github/dart-sdk-revision").read_text().strip()
TARGETS = {
    "android_arm64": "libneug.so",
    "android_x64": "libneug.so",
    "ios_arm64_device": "libneug.dylib",
    "ios_arm64_simulator": "libneug.dylib",
}


def check_sdk_checkout():
    git = ["git", "-C", str(SDK)]
    if not (SDK / ".git").exists():
        raise ValueError("Check out neug-ai/neug-dart in dart-sdk/ first")
    if (
        subprocess.check_output(git + ["rev-parse", "HEAD"], text=True).strip()
        != SDK_REVISION
    ):
        raise ValueError("Dart SDK checkout does not match .github/dart-sdk-revision")
    if subprocess.check_output(git + ["status", "--porcelain"]):
        raise ValueError("Dart SDK checkout has uncommitted changes")


def check_library(target, path):
    with path.open("rb") as stream:
        header = stream.read(32)
        if len(header) != 32:
            raise ValueError(f"Truncated native library: {path}")
        if target.startswith("android"):
            machine = 183 if target == "android_arm64" else 62
            if header[:6] == b"\x7fELF\x02\x01" and struct.unpack_from(
                "<HH", header, 16
            ) == (3, machine):
                return
        else:
            magic, cpu, _, filetype, commands = struct.unpack_from("<5I", header)
            if (magic, cpu, filetype) != (0xFEEDFACF, 0x0100000C, 6):
                raise ValueError(f"Expected an ARM64 Mach-O dynamic library: {path}")
            # LC_BUILD_VERSION distinguishes an iPhone library from a simulator build.
            for _ in range(commands):
                cmd, size = struct.unpack("<II", stream.read(8))
                if size < 8:
                    break
                if cmd == 0x32:
                    platform = struct.unpack("<I", stream.read(4))[0]
                    if platform == (2 if target.endswith("device") else 7):
                        return
                    break
                stream.seek(size - 8, 1)
    raise ValueError(f"Unexpected native library for {target}: {path}")


def payload(native):
    files = {
        "pubspec.yaml": SDK / "pubspec.yaml",
        "LICENSE": ROOT / "LICENSE",
        "NOTICE.txt": ROOT / "NOTICE.txt",
        "README.md": SDK / "README.md",
        "example/create_mobile_demo.sh": SDK / "example/create_mobile_demo.sh",
        "example/mobile_smoke.dart": SDK / "example/mobile_smoke.dart",
    }
    for directory in ("hook", "lib"):
        for path in (SDK / directory).rglob("*.dart"):
            files[path.relative_to(SDK).as_posix()] = path
    for target, name in TARGETS.items():
        for filename in (name, "libraries.json"):
            files[f"native/{target}/{filename}"] = native / target / filename
    return files


def validate(root, version, commit=None):
    metadata = json.loads((root / "manifest.json").read_text())
    if metadata["version"] != version or not re.search(
        rf"^version: {re.escape(version)}$", (root / "pubspec.yaml").read_text(), re.M
    ):
        raise ValueError("Mobile SDK version mismatch")
    if metadata.get("dart_sdk_commit") != SDK_REVISION:
        raise ValueError("Mobile archive uses a different Dart SDK revision")
    if commit and (metadata["commit"] != commit or metadata["dirty"]):
        raise ValueError("Mobile SDK does not match the clean release commit")
    sources = payload(root / "native")
    names = set(sources)
    actual = {p.relative_to(root).as_posix() for p in root.rglob("*") if p.is_file()}
    if actual != names | {"manifest.json"} or set(metadata["files"]) != names:
        raise ValueError("Unexpected mobile SDK files")
    for name, digest in metadata["files"].items():
        if sha256(root / name) != digest or (
            not name.startswith("native/") and sha256(sources[name]) != digest
        ):
            raise ValueError(f"File checksum mismatch: {name}")
    for target, name in TARGETS.items():
        directory = root / "native" / target
        if json.loads((directory / "libraries.json").read_text()) != [name]:
            raise ValueError(f"Invalid library list for {target}")
        check_library(target, directory / name)


def build(archive, native, version):
    check_sdk_checkout()
    files = payload(native)
    git = ["git", "-C", str(ROOT)]
    metadata = {
        "version": version,
        "dart_sdk_commit": SDK_REVISION,
        "commit": subprocess.check_output(
            git + ["rev-parse", "HEAD"], text=True
        ).strip(),
        "dirty": bool(subprocess.check_output(git + ["status", "--porcelain"])),
        "files": {name: sha256(path) for name, path in files.items()},
    }
    archive.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=archive.parent) as tmp:
        manifest = Path(tmp) / "manifest.json"
        manifest.write_text(json.dumps(metadata, indent=2) + "\n")
        files["manifest.json"] = manifest
        output = Path(tmp) / archive.name
        with tarfile.open(output, "w:gz", compresslevel=6) as tar:
            for name, path in sorted(files.items()):
                tar.add(path, arcname=f"{archive.name[:-7]}/{name}", recursive=False)
        validate(extract_package(output, Path(tmp) / "check"), version)
        checksum = Path(str(output) + ".sha256")
        checksum.write_text(f"{sha256(output)}  {archive.name}\n")
        output.replace(archive)
        checksum.replace(str(archive) + ".sha256")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=["build", "verify", "publish"])
    parser.add_argument("--directory", type=Path, default=ROOT / "build/mobile-dist")
    parser.add_argument("--native", type=Path, default=SDK / "native")
    parser.add_argument("--extract-to", type=Path)
    parser.add_argument("--tag")
    parser.add_argument("--commit")
    parser.add_argument("--repo")
    args = parser.parse_args()
    version = version_number((ROOT / "NEUG_VERSION").read_text().strip())
    archive = args.directory / f"neug-dart-sdk-{version}-mobile.tar.gz"
    if args.command == "build":
        build(archive, args.native, version)
    else:
        checksum = Path(str(archive) + ".sha256")
        if checksum.read_text().split() != [sha256(archive), archive.name]:
            raise ValueError("Mobile archive checksum mismatch")
        destination = args.extract_to
        if destination:
            destination.parent.mkdir(parents=True, exist_ok=True)
            if destination.exists() and any(destination.iterdir()):
                raise ValueError("Extraction directory must be empty")
        with tempfile.TemporaryDirectory(
            dir=destination.parent if destination else None
        ) as tmp:
            staging = Path(tmp) / "unpacked"
            root = extract_package(archive, staging)
            if root.name != archive.name[:-7]:
                raise ValueError("Unexpected mobile SDK directory")
            check_sdk_checkout()
            validate(root, version, args.commit)
            if destination:
                staging.replace(destination)
        if args.command == "publish":
            if (
                not args.repo
                or not args.commit
                or version_number(args.tag or "") != version
            ):
                parser.error("publish requires --repo, --commit and the matching --tag")
            publish_files([archive, checksum], args.repo, args.tag)
    print(archive)


if __name__ == "__main__":
    main()
