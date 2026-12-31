#!/usr/bin/env python3
"""Package the full C SDK from an existing portable core build."""

import argparse
import json
import os
import platform as host
import re
import shutil
import subprocess
import tarfile
import tempfile
from pathlib import Path

try:
    from .package_c_api import LIBRARIES, sha256
    from .release_c_api import PLATFORMS, asset_names, validate_packages
except ImportError:
    from package_c_api import LIBRARIES, sha256
    from release_c_api import PLATFORMS, asset_names, validate_packages

SYSTEM_LIBRARIES = re.compile(
    r"^(?:libneug\.so|linux-vdso\.so.*|ld-linux.*\.so.*|"
    r"lib(?:c|m|pthread|dl|rt|gcc_s|stdc\+\+|util|resolv|nsl)\.so.*)$"
)


def bundle_linux(runtime, binaries, build_library_dir):
    dependencies = runtime / "neug.libs"
    dependencies.mkdir()
    env = dict(os.environ)
    # libneug's build RPATH can find libraries such as mimalloc that an
    # extension links to directly. Make those copies discoverable to later scans.
    search_paths = (
        str(dependencies),
        str(build_library_dir),
        env.get("LD_LIBRARY_PATH"),
    )
    env["LD_LIBRARY_PATH"] = os.pathsep.join(filter(None, search_paths))
    for binary in binaries:
        output = subprocess.check_output(["ldd", binary], text=True, env=env)
        for line in output.splitlines():
            if match := re.match(r"\s*(\S+) => (.+) \(0x[0-9a-f]+\)", line):
                soname, source = match.groups()
                if not SYSTEM_LIBRARIES.fullmatch(soname):
                    destination = dependencies / soname
                    if Path(source).resolve() != destination.resolve():
                        shutil.copy2(source, destination)
            elif "=> not found" in line:
                raise RuntimeError(f"Unresolved dependency for {binary.name}: {line}")
    subprocess.run(
        ["patchelf", "--set-rpath", "$ORIGIN:$ORIGIN/neug.libs", binaries[0]],
        check=True,
    )
    for binary in dependencies.iterdir():
        subprocess.run(["patchelf", "--set-rpath", "$ORIGIN", binary], check=True)
    for binary in binaries[1:]:
        subprocess.run(
            [
                "patchelf",
                "--set-rpath",
                "$ORIGIN/../..:$ORIGIN/../../neug.libs:$ORIGIN",
                binary,
            ],
            check=True,
        )


def package_sdk(source, build, directory, platform, extensions, commit):
    system = PLATFORMS[platform]
    version = (source / "NEUG_VERSION").read_text().strip()
    extension_abi = int((source / "NEUG_EXTENSION_ABI").read_text().strip())
    suffix = f"-abi{extension_abi}.neug_extension"
    name, checksum = asset_names(version, [platform], "full")
    directory.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory() as temporary:
        stage = Path(temporary) / name.removesuffix(".tar.gz")
        runtime = stage / ("bin" if system == "Windows" else "lib")
        runtime.mkdir(parents=True)
        libraries = dict.fromkeys(LIBRARIES[system])
        headers = (
            "include/neug/c/neug.h",
            "proto/error.proto",
            "LICENSE",
            "NOTICE.txt",
        )
        for relpath in (*libraries, *headers):
            destination = stage / relpath
            destination.parent.mkdir(parents=True, exist_ok=True)
            origin = (
                source / relpath
                if relpath in headers
                else build / "src" / destination.name
            )
            shutil.copy2(origin, destination)
        extension_files = []
        for name_without_prefix in extensions:
            if not re.fullmatch(r"[a-z][a-z0-9_]*", name_without_prefix):
                raise ValueError(f"Invalid extension name: {name_without_prefix}")
            filename = f"lib{name_without_prefix}{suffix}"
            relpath = Path("extension") / name_without_prefix / filename
            destination = runtime / relpath
            destination.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(build / relpath, destination)
            extension_files.append(destination)

        if system == "Linux":
            library = runtime / "libneug.so"
            symbols = subprocess.check_output(
                ["readelf", "--dyn-syms", "--wide", library], text=True
            )
            if (
                extensions
                and "_ZNK4neug12StorageIndex14ModuleTypeNameB5cxx11Ev" not in symbols
            ):
                raise RuntimeError("Full Linux SDK requires the Node.js extension ABI")
            bundle_linux(runtime, [library, *extension_files], build / "src")
            if extension_files:
                extension_packages = directory.parent / "sdk-extension-packages"
                extension_packages.mkdir(exist_ok=True)
                for extension in extension_files:
                    output = extension_packages / extension.name.replace(
                        suffix, f"-cxx11abi{suffix}"
                    )
                    shutil.copy2(extension, output)
                    output.with_suffix(output.suffix + ".sha256").write_text(
                        sha256(output) + "\n"
                    )
        elif system == "Darwin":
            subprocess.run(
                ["delocate-path", "--sanitize-rpaths", "-L", "neug/.dylibs", runtime],
                check=True,
            )

        files = {
            path.relative_to(stage).as_posix(): sha256(path)
            for path in sorted(stage.rglob("*"))
            if path.is_file()
        }
        header = (stage / "include/neug/c/neug.h").read_text()
        metadata = {
            "version": version,
            "platform": platform,
            "variant": "full",
            "c_api_version": int(
                re.search(r"#define NEUG_C_API_VERSION (\d+)", header)[1]
            ),
            "source_commit": commit,
            "source_has_local_changes": False,
            "extensions": extensions,
            "extension_abi": extension_abi,
            "files": files,
        }
        (stage / "manifest.json").write_text(json.dumps(metadata, indent=2) + "\n")
        archive = directory / name
        with tarfile.open(archive, "w:gz", compresslevel=3) as tar:
            tar.add(stage, arcname=stage.name)
        (directory / checksum).write_text(f"{sha256(archive)}  {name}\n")
    validate_packages(
        directory, version, [platform], commit, "full", {platform: extensions}
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--platform", required=True, choices=PLATFORMS)
    parser.add_argument("--extensions", required=True)
    parser.add_argument("--build-dir", type=Path, default=Path("build"))
    parser.add_argument("--output-dir", type=Path, default=Path("full-sdk"))
    args = parser.parse_args()
    source = Path(__file__).resolve().parents[1]
    commit = subprocess.check_output(
        ["git", "rev-parse", "HEAD"], cwd=source, text=True
    )
    if host.system() != PLATFORMS[args.platform]:
        parser.error("the release platform must match the build host")
    changed_files = subprocess.check_output(
        ["git", "diff", "--name-only", "--ignore-submodules=all", "HEAD"],
        cwd=source,
        text=True,
    )
    if changed_files:
        parser.error(f"the SDK build modified tracked source files:\n{changed_files}")
    package_sdk(
        source,
        args.build_dir.resolve(),
        args.output_dir.resolve(),
        args.platform,
        args.extensions.split(";") if args.extensions else [],
        commit.strip(),
    )


if __name__ == "__main__":
    main()
