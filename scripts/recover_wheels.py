#!/usr/bin/env python3
"""Stage missing wheels from an existing release's verified dry-run artifacts."""

import argparse
import hashlib
import json
import os
import re
import shutil
import urllib.request
import zipfile
from email.parser import BytesParser
from pathlib import Path


def inspect_wheels(root, version, published):
    manifests = list(root.glob("reuse-manifest-*/plan.json"))
    if len(manifests) != 1:
        raise ValueError("Expected exactly one original dry-run plan")
    plan = json.loads(manifests[0].read_text())
    if set(plan["python_versions"]) != {
        "3.8",
        "3.9",
        "3.10",
        "3.11",
        "3.12",
        "3.13",
        "3.14",
    }:
        raise ValueError("Expected the full Python dry-run matrix")
    if set(plan["platforms"]) != {
        "linux-x86_64",
        "linux-arm64",
        "osx-arm64",
        "windows-x86_64",
        "windows-arm64",
    }:
        raise ValueError("Expected the full platform dry-run matrix")
    wheels = []
    for platform in plan["platforms"]:
        artifact_platform = "macos-arm64" if platform == "osx-arm64" else platform
        matches = list(root.glob(f"wheels-{artifact_platform}-*/*.whl"))
        if not matches:
            raise ValueError(f"Missing wheel artifact for {platform}")
        wheels.extend(matches)
    if len({p.name for p in wheels}) != len(wheels):
        raise ValueError("Duplicate wheel filenames in source artifacts")
    missing = []
    for wheel in sorted(wheels):
        if not wheel.name.startswith(f"neug-{version}-"):
            raise ValueError(f"Unexpected wheel version: {wheel.name}")
        with zipfile.ZipFile(wheel) as archive:
            names = [n for n in archive.namelist() if n.endswith(".dist-info/METADATA")]
            if len(names) != 1:
                raise ValueError(f"Invalid metadata: {wheel.name}")
            metadata = BytesParser().parsebytes(archive.read(names[0]))
        if metadata["Name"] != "neug" or metadata["Version"] != version:
            raise ValueError(f"Unexpected wheel metadata: {wheel.name}")
        digest = hashlib.sha256(wheel.read_bytes()).hexdigest()
        if wheel.name in published:
            if published[wheel.name] != digest:
                raise ValueError(f"Published wheel hash differs: {wheel.name}")
        else:
            missing.append(wheel)
    return plan, wheels, missing


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("artifacts", type=Path)
    parser.add_argument("version")
    parser.add_argument("--output", type=Path)
    parser.add_argument("--require-complete", action="store_true")
    args = parser.parse_args()
    version = args.version.removeprefix("v")
    if not re.fullmatch(r"\d+\.\d+\.\d+", version):
        parser.error("Expected an X.Y.Z release version")
    with urllib.request.urlopen(
        f"https://pypi.org/pypi/neug/{version}/json", timeout=30
    ) as reply:
        data = json.load(reply)
    published = {f["filename"]: f["digests"]["sha256"] for f in data["urls"]}
    plan, wheels, missing = inspect_wheels(args.artifacts, version, published)
    print(
        f"{len(wheels) - len(missing)}/{len(wheels)} verified original wheels published"
    )
    for wheel in missing:
        print(f"Missing: {wheel.name}")
    if args.require_complete and missing:
        raise SystemExit("Publication is incomplete; verification was not started")
    if args.output:
        args.output.mkdir(exist_ok=False)
        for wheel in missing:
            shutil.copyfile(wheel, args.output / wheel.name)
    if os.environ.get("GITHUB_OUTPUT"):
        with open(os.environ["GITHUB_OUTPUT"], "a") as output:
            output.write(f"plan={json.dumps(plan)}\n")


if __name__ == "__main__":
    main()
