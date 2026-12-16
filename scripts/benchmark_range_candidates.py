"""Reproduce #1305 with identical result sets and explicit fallback controls.

Run with the source checkout's Python binding on PYTHONPATH. Timings are
diagnostic, not assertions: every query validates its complete sorted ID set.
"""

import argparse
import csv
import json
import math
import statistics
import sys
import tempfile
import time
from pathlib import Path

from neug.database import Database


def measure(conn, predicate, expected, indexed, args, metadata):
    query = f"MATCH (n:Person) WHERE {predicate}"
    assert list(conn.execute(query + " RETURN n.id ORDER BY n.id")) == expected
    plan = conn.execute("EXPLAIN " + query + " RETURN count(n)")
    list(plan)
    assert ("RangeIndexScanOpr" in plan.get_profile_text()) == indexed
    print(f"Timing {metadata}: {predicate}", file=sys.stderr, flush=True)
    samples = []
    for iteration in range(args.warmups + args.runs):
        start = time.perf_counter_ns()
        count = list(conn.execute(query + " RETURN count(n)"))
        elapsed = (time.perf_counter_ns() - start) / 1e6
        assert count == [[len(expected)]]
        if iteration >= args.warmups:
            samples.append(elapsed)
    quartiles = (
        statistics.quantiles(samples, n=4, method="inclusive")
        if len(samples) > 1
        else [samples[0]] * 3
    )
    row = dict(
        **metadata,
        predicate=predicate,
        rows=args.rows,
        matches=len(expected),
        selectivity_pct=100 * len(expected) / args.rows,
        runs=args.runs,
        warmups=args.warmups,
        median_ms=statistics.median(samples),
        p25_ms=quartiles[0],
        p75_ms=quartiles[2],
    )
    print(json.dumps(row), flush=True)
    return row


def benchmark(root, match_count, args):
    root.mkdir()
    source = root / "data.csv"
    cutoff = 5000 if match_count is None else args.rows - match_count
    # A coprime stride gives unique ranks and scatters matching VIDs without a
    # random seed. Exactly match_count rows satisfy all four sweep predicates.
    stride = 7919
    while math.gcd(stride, args.rows) != 1:
        stride += 2
    expected = []
    with source.open("w", newline="") as output:
        writer = csv.writer(output)
        writer.writerow(["id", "age", "bucket"])
        for i in range(args.rows):
            age = i % 10000 if match_count is None else (i * stride) % args.rows
            bucket = int(age >= cutoff)
            writer.writerow((i, age, bucket))
            if bucket:
                expected.append([i])
    predicates = {
        "equal": "n.bucket = 1",
        "in": "n.bucket IN [1]",
        "duplicate_in": "n.bucket IN [1, 1]",
        "range": f"n.age >= {cutoff}",
    }
    if args.predicate:
        predicates = {args.predicate: predicates[args.predicate]}
    results = []
    for mode, threshold in [
        ("scan", None),
        ("default", "default"),
        ("index", args.rows * 2),
        ("fallback", 0),
    ]:
        if args.mode and mode not in args.mode:
            continue
        db = Database(
            str(root / mode), mode="w", max_thread_num=1, checkpoint_on_close=False
        )
        conn = db.connect()
        conn.execute(
            "CREATE NODE TABLE Person(id INT64, age INT64, "
            "bucket INT64, PRIMARY KEY(id))"
        )
        conn.execute(f"COPY Person FROM '{source}' (HEADER = true, DELIM = ',')")
        if threshold is not None:
            for prop in ["age", "bucket"]:
                options = (
                    ""
                    if threshold == "default"
                    else f" WITH (scan_threshold = {threshold})"
                )
                conn.execute(
                    f"CREATE INDEX person_{prop} ON Person USING RANGE ({prop})"
                    + options
                )
        for case, predicate in predicates.items():
            metadata = dict(
                workload="half" if match_count is None else "scattered_unique",
                mode=mode,
                case=case,
                scan_threshold=threshold,
            )
            results.append(
                measure(
                    conn, predicate, expected, threshold is not None, args, metadata
                )
            )
        conn.close()
        db.close()
    return results


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rows", type=int, default=200000)
    parser.add_argument("--runs", type=int, default=31)
    parser.add_argument("--warmups", type=int, default=5)
    parser.add_argument(
        "--mode", choices=["scan", "default", "index", "fallback"], action="append"
    )
    parser.add_argument("--predicate", choices=["equal", "in", "duplicate_in", "range"])
    parser.add_argument(
        "--sweep",
        action="store_true",
        help="Measure scattered unique ranks at multiple selectivities",
    )
    parser.add_argument(
        "--matches",
        type=int,
        action="append",
        help="Exact match count for --sweep; repeat for multiple counts",
    )
    args = parser.parse_args()
    if args.rows <= 0 or args.runs <= 0 or args.warmups < 0:
        parser.error("rows/runs must be positive and warmups nonnegative")
    if args.matches and not args.sweep:
        parser.error("--matches requires --sweep")
    counts = [None]
    if args.sweep:
        counts = args.matches or [
            n
            for n in [1, 20, 200, 2000, 5000, 9999, 10000, 10001, 20000, 50000, 100000]
            if n <= args.rows
        ]
        if any(n <= 0 or n > args.rows for n in counts):
            parser.error("match counts must be between 1 and rows")
    with tempfile.TemporaryDirectory(prefix="neug-range-bench-") as temp:
        for count in dict.fromkeys(counts):
            benchmark(Path(temp) / str(count), count, args)


if __name__ == "__main__":
    main()
