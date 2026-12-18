#!/usr/bin/env python3
# Copyright 2020 Alibaba Group Holding Limited.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Compare scan, RANGE, TEXT and both indexes on the same synthetic paths.

PYTHONPATH=tools/python_bind python scripts/benchmark_text_index.py --output /tmp/text.csv
"""

import argparse
import csv
import operator
import random
import tempfile
import time
from pathlib import Path

from benchmark_dynamic_prefix import timed
from neug.database import Database


def make_paths(rows):
    # Shuffle the match positions without changing the set of paths.
    paths = []
    for i in range(rows):
        group = i % 10000
        if group < 10:
            topic = "abcd"
        elif group < 20:
            topic = "abcXbcd"  # Both trigrams match, the substring does not.
        elif group < 120:
            topic = "数据集"
        else:
            topic = "archive"
        if group == 0:
            ext = "zip"
        elif group <= 100:
            ext = "pdf"
        else:
            ext = "txt"
        paths.append(f"t{i % 100:02d}/docs/{topic}/{i:08d}/file-{i:08d}.{ext}")
    random.Random(1295).shuffle(paths)
    return paths


def probes(paths):
    yield "=", paths[0], operator.eq
    yield "IN", [paths[0], paths[1], paths[0]], lambda s, keys: s in keys
    yield "STARTS WITH", "t42/", str.startswith
    for suffix in [".zip", ".pdf", ".txt"]:
        yield "ENDS WITH", suffix, str.endswith
    for term in ["abcd", "数据集", "ab", "/docs/"]:
        yield "CONTAINS", term, str.__contains__


def measure(conn, mode, op, value, expected, args):
    base = f"MATCH (n:Doc) WHERE n.uri {op} $value"
    params = {"value": value}
    actual = list(conn.execute(base + " RETURN n.id ORDER BY n.id", parameters=params))
    if actual != expected:
        raise AssertionError((mode, op, value, len(actual), len(expected)))

    query = base + " RETURN count(n)"
    plan = conn.execute("EXPLAIN " + query, parameters=params)
    list(plan)
    profile = plan.get_profile_text()
    ordered = op in ("=", "IN", "STARTS WITH")
    if ordered and mode in ("range", "both"):
        route = "Range"
    elif mode in ("text", "both"):
        route = "Text"
    else:
        route = "Scan"
    for kind in ("Range", "Text"):
        if (kind + "IndexScanOpr" in profile) != (route == kind):
            raise AssertionError((mode, op, value, profile))

    def count():
        if list(conn.execute(query, parameters=params)) != [[len(expected)]]:
            raise AssertionError((mode, op, value))

    return dict(
        mode=mode,
        predicate=op,
        value=value,
        matches=len(expected),
        planned=route,
        **timed(count, args.warmups, args.runs),
    )


def benchmark(root, args):
    paths = make_paths(args.rows)
    source = root / "data.csv"
    with source.open("w", encoding="utf-8", newline="") as out:
        writer = csv.writer(out)
        writer.writerow(["id", "uri"])
        writer.writerows(enumerate(paths))

    results = []
    for mode in ["scan", "range", "text", "both"]:
        db = Database(
            str(root / mode), mode="w", max_thread_num=1, checkpoint_on_close=False
        )
        conn = db.connect()
        try:
            conn.execute("CREATE NODE TABLE Doc(id INT64, uri STRING, PRIMARY KEY(id))")
            conn.execute(f"COPY Doc FROM '{source}' (HEADER = true, DELIM = ',')")
            build_ms = 0
            for kind in ("range", "text"):
                if mode in (kind, "both"):
                    ddl = f"CREATE INDEX doc_{kind} ON Doc USING {kind.upper()} (uri)"
                    start = time.perf_counter_ns()
                    conn.execute(ddl)
                    build_ms += (time.perf_counter_ns() - start) / 1e6
            for op, value, matches in probes(paths):
                expected = [[i] for i, path in enumerate(paths) if matches(path, value)]
                row = measure(conn, mode, op, value, expected, args)
                row.update(
                    rows=args.rows,
                    warmups=args.warmups,
                    runs=args.runs,
                    build_ms=build_ms,
                )
                results.append(row)
                print(mode, op, value, len(expected), row["median_ms"], flush=True)
        finally:
            conn.close()
            db.close()
    return results


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rows", type=int, default=100000)
    parser.add_argument("--warmups", type=int, default=5)
    parser.add_argument("--runs", type=int, default=31)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if args.rows < 2 or args.warmups < 0 or args.runs < 2:
        parser.error("rows and runs must be >= 2, warmups must be nonnegative")
    with tempfile.TemporaryDirectory(prefix="neug-text-") as tmp:
        results = benchmark(Path(tmp), args)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with args.output.open("w", encoding="utf-8", newline="") as out:
        writer = csv.DictWriter(out, fieldnames=results[0], lineterminator="\n")
        writer.writeheader()
        writer.writerows(results)


if __name__ == "__main__":
    main()
