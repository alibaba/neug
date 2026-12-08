"""Check NeuG macro isolation against configured compile commands."""

import argparse
import json
import shlex
from pathlib import Path


def cmake_bool(value):
    value = value.upper()
    return value not in (
        "",
        "0",
        "OFF",
        "NO",
        "FALSE",
        "N",
        "IGNORE",
        "NOTFOUND",
    ) and not value.endswith("-NOTFOUND")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("build_dir", type=Path)
    args = parser.parse_args()
    build_dir = args.build_dir.resolve()
    cache = {}
    for line in (build_dir / "CMakeCache.txt").read_text().splitlines():
        if "=" in line and not line.startswith(("//", "#")):
            key, value = line.split("=", 1)
            cache[key.split(":", 1)[0]] = value
    source_dir = Path(cache["CMAKE_HOME_DIRECTORY"]).resolve()
    version = (source_dir / "NEUG_VERSION").read_text().strip()
    expected = {
        "NEUG_VERSION": f'"{version}"',
        "NEUG_CMAKE_VERSION": f'"{cache["CMAKE_PROJECT_VERSION"]}"',
    }
    for option, macro in (
        ("WITH_MIMALLOC", "NEUG_WITH_MIMALLOC"),
        ("BUILD_TEST", "NEUG_BUILD_TEST"),
    ):
        if cmake_bool(cache[option]):
            expected[macro] = ""
    protocols = cache["ENABLE_PROTOCOLS"].lower()
    if not cmake_bool(protocols):
        protocols = "http"
    if any(p in ("http", "all") for p in protocols.split(";")):
        expected["ENABLE_HTTP_PROTOCOL"] = ""

    macros = {
        "NEUG_VERSION",
        "NEUG_CMAKE_VERSION",
        "NEUG_WITH_MIMALLOC",
        "NEUG_BUILD_TEST",
        "ENABLE_HTTP_PROTOCOL",
    }
    own_count = third_party_count = parquet_impl_count = 0
    extension_dir = source_dir / "extension"
    parquet_impl_dir = extension_dir / "parquet" / "src" / "carquet"
    for entry in json.loads((build_dir / "compile_commands.json").read_text()):
        source = (Path(entry["directory"]) / entry["file"]).resolve()
        words = entry.get("arguments") or shlex.split(entry["command"])
        definitions = {}
        for word in words:
            if word.startswith(("-D", "/D")):
                name, _, value = word[2:].partition("=")
                if name in macros:
                    definitions[name] = value
        if (
            source_dir / "third_party" in source.parents
            or build_dir / "third_party" in source.parents
            or build_dir / "_deps" in source.parents
        ):
            assert not definitions, f"Macro leak in {source}: {definitions}"
            third_party_count += 1
        elif any(
            root / directory in source.parents
            for root in (source_dir, build_dir)
            for directory in (
                "src",
                "tools/python_bind",
                "tools/utils",
                "tests/main",
                "bin",
                "examples",
            )
        ) or (
            extension_dir in source.parents
            and source.relative_to(extension_dir).parts[1:2] == ("src",)
        ):
            assert definitions == expected, (
                f"Inconsistent NeuG macros for {source}: "
                f"expected {expected}, got {definitions}"
            )
            own_count += 1
            if parquet_impl_dir in source.parents:
                parquet_impl_count += 1
    assert own_count and third_party_count, "Missing command coverage"
    if "parquet" in cache.get("BUILD_EXTENSIONS", "").split(";"):
        assert parquet_impl_count, "Missing Parquet implementation commands"
    print(f"Checked NeuG={own_count}, third-party={third_party_count}")


if __name__ == "__main__":
    main()
