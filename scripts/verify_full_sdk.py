#!/usr/bin/env python3
"""Consume a downloaded full SDK without the producer's build environment."""

import argparse
import json
import os
import platform
import re
from pathlib import Path

try:
    from . import package_c_api as package
    from .release_c_api import validate_packages
except ImportError:
    import package_c_api as package
    from release_c_api import validate_packages


def clean_environment():
    env = os.environ.copy()
    for key in list(env):
        if key.startswith(("DYLD_", "NEUG_", "CMAKE_")) or key in {
            "LD_LIBRARY_PATH",
            "LD_PRELOAD",
            "LIBRARY_PATH",
            "CPATH",
            "C_INCLUDE_PATH",
            "CPLUS_INCLUDE_PATH",
            "CC",
            "CXX",
            "CFLAGS",
            "CXXFLAGS",
            "CPPFLAGS",
            "LDFLAGS",
            "SDKROOT",
        }:
            del env[key]
    return env


def check_dependencies(binary, root, system, env):
    """Reject missing dependencies and references to producer installations."""
    if system == "Linux":
        output = package.run(["ldd", str(binary)], env=env)
        if "not found" in output:
            raise RuntimeError(f"Unresolved dependency: {binary}\n{output}")
        paths = re.findall(r"(?:=>\s+|^\s*)(/\S+)\s+\(", output, re.M)
        for name in paths:
            path = Path(name).resolve()
            if not path.is_relative_to(root) and not name.startswith(
                ("/lib/", "/lib64/", "/usr/lib/", "/usr/lib64/")
            ):
                raise RuntimeError(f"Dependency outside SDK/system: {name}")
        dynamic = package.run(["readelf", "-d", str(binary)], env=env)
        for paths in re.findall(r"\((?:RPATH|RUNPATH)\).*?\[(.*?)\]", dynamic):
            if any(not p.startswith("$ORIGIN") for p in paths.split(":")):
                raise RuntimeError(f"Nonportable runtime path in {binary}: {paths}")
    elif system == "Darwin":
        output = package.run(["otool", "-L", str(binary)], env=env)
        dependencies = [
            line.strip().split(" (compatibility version", 1)[0]
            for line in output.splitlines()[1:]
        ]
        # otool -L includes LC_ID_DYLIB before the load commands. A copied
        # dependency can retain its original ID after its callers are repaired.
        install_ids = package.run(["otool", "-D", str(binary)], env=env).splitlines()[
            1:
        ]
        if install_ids and dependencies[:1] == install_ids[:1]:
            dependencies = dependencies[1:]
        for name in dependencies:
            if not name.startswith(
                ("@loader_path/", "@rpath/", "/usr/lib/", "/System/Library/")
            ):
                raise RuntimeError(f"Nonportable dependency in {binary}: {name}")
        for path in package.rpaths(binary):
            if not path.startswith(("@loader_path", "@executable_path")):
                raise RuntimeError(f"Nonportable runtime path in {binary}: {path}")
    else:
        output = package.run(
            ["dumpbin", "/nologo", "/dependents", str(binary)], env=env
        )
        for name in re.findall(r"^\s+([\w.-]+\.dll)\s*$", output, re.M | re.I):
            system_root = Path(env.get("SystemRoot") or env["SYSTEMROOT"])
            if not (
                any(p.name.lower() == name.lower() for p in root.rglob("*.dll"))
                or (system_root / "System32" / name).is_file()
                or name.lower().startswith(("api-ms-win-", "ext-ms-win-"))
            ):
                raise RuntimeError(f"Unbundled DLL dependency in {binary}: {name}")
    return output


def verify(directory, platform_id, extensions, work):
    system = platform.system()
    if platform_id != package.platform_name(system, package.host_arch()):
        raise RuntimeError("SDK does not match the verification host")
    (archive,) = directory.glob("*.tar.gz")
    # Read the version only to locate the package contract; the source commit and
    # release metadata are checked separately before upload by release_c_api.
    root = package.extract_package(archive, work / "unpacked").resolve()
    metadata = json.loads((root / "manifest.json").read_text())
    validate_packages(
        directory,
        metadata["version"],
        [platform_id],
        variant="full",
        expected_extensions={platform_id: extensions},
    )
    if any(not re.fullmatch(r"[a-z][a-z0-9_]*", name) for name in extensions):
        raise RuntimeError("Invalid planned extension name")
    env = clean_environment()
    runtime_name, link_name = package.LIBRARIES[system]
    runtime = (root / runtime_name).parent
    dependencies = {}
    for binary in runtime.rglob("*"):
        if binary.is_file() and (
            ".so" in binary.suffixes
            or binary.suffix in {".dylib", ".dll", ".neug_extension"}
        ):
            dependencies[str(binary.relative_to(root))] = check_dependencies(
                binary, root, system, env
            )
    build = work / "consumer"
    package.run(
        [
            "cmake",
            "-S",
            str(package.ROOT / "examples/c"),
            "-B",
            str(build),
            "-DNEUG_VERIFY_FULL_SDK=ON",
            "-DCMAKE_BUILD_TYPE=Release",
            "-DNEUG_INCLUDE_DIR=" + str(root / "include"),
            "-DNEUG_LIBRARY=" + str(root / link_name),
        ]
        + (["-G", "Ninja"] if system == "Windows" else []),
        env=env,
    )
    package.run(
        ["cmake", "--build", str(build), "--config", "Release", "--parallel", "1"],
        env=env,
    )
    runtime_env = dict(env, NEUG_EXTENSION_HOME_PYENV=str(runtime))
    if system == "Windows":
        windows = Path(env.get("SystemRoot") or env["SYSTEMROOT"])
        runtime_env["PATH"] = os.pathsep.join(
            map(str, [runtime, windows / "System32", windows])
        )
    suffix = ".exe" if system == "Windows" else ""
    package.run([str(build / ("neug_c_example" + suffix))], cwd=work, env=runtime_env)
    output = package.run(
        [str(build / ("verify_full_sdk" + suffix)), *extensions],
        cwd=work,
        env=runtime_env,
    )
    for name in extensions:
        if f"Loaded {name}" not in output.splitlines():
            raise RuntimeError(f"Extension was not loaded: {name}")
    (work / "verification.json").write_text(
        json.dumps(
            {
                "platform": platform_id,
                "extensions": extensions,
                "dependencies": dependencies,
                "consumer_output": output,
            },
            indent=2,
        )
        + "\n"
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--directory", required=True, type=Path)
    parser.add_argument("--platform", required=True)
    parser.add_argument("--extensions", required=True)
    parser.add_argument("--work-dir", type=Path, default=Path("build/full-sdk-verify"))
    args = parser.parse_args()
    args.work_dir.mkdir(parents=True, exist_ok=False)
    verify(
        args.directory.resolve(),
        args.platform,
        args.extensions.split(";") if args.extensions else [],
        args.work_dir.resolve(),
    )


if __name__ == "__main__":
    main()
