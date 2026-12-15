"""Reproduce #1305 with identical result sets and explicit fallback controls.

Run with the source checkout's Python binding on PYTHONPATH. Timings are
diagnostic, not assertions: every query validates its complete sorted ID set.
"""

import argparse
import csv
import json
import statistics
import sys
import tempfile
import time
from pathlib import Path

from neug.database import Database


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rows", type=int, default=200000)
    parser.add_argument("--runs", type=int, default=31)
    parser.add_argument("--warmups", type=int, default=5)
    parser.add_argument(
        "--mode", choices=["scan", "index", "fallback"], action="append"
    )
    parser.add_argument("--predicate", choices=["equal", "in", "duplicate_in", "range"])
    args = parser.parse_args()
    if args.rows <= 0 or args.runs <= 0 or args.warmups < 0:
        parser.error("rows/runs must be positive and warmups nonnegative")
    predicates = {
        "equal": "n.bucket = 1",
        "in": "n.bucket IN [1]",
        "duplicate_in": "n.bucket IN [1, 1]",
        "range": "n.age >= 5000",
    }
    if args.predicate:
        predicates = {args.predicate: predicates[args.predicate]}
    expected = [[i] for i in range(args.rows) if i % 10000 >= 5000]
    results = []
    with tempfile.TemporaryDirectory(prefix="neug-range-bench-") as temp:
        root = Path(temp)
        source = root / "data.csv"
        with source.open("w", newline="") as output:
            writer = csv.writer(output)
            writer.writerow(["id", "age", "bucket"])
            writer.writerows(
                (i, i % 10000, int(i % 10000 >= 5000)) for i in range(args.rows)
            )
        for mode, threshold in [
            ("scan", None),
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
                    conn.execute(
                        f"CREATE INDEX person_{prop} ON Person "
                        f"USING RANGE ({prop}) "
                        f"WITH (scan_threshold = {threshold})"
                    )
            for predicate in predicates.values():
                query = f"MATCH (n:Person) WHERE {predicate}"
                assert (
                    list(conn.execute(query + " RETURN n.id ORDER BY n.id")) == expected
                )
                plan = conn.execute("EXPLAIN " + query + " RETURN count(n)")
                list(plan)
                assert ("RangeIndexScanOpr" in plan.get_profile_text()) == (
                    threshold is not None
                )
                print(f"Timing {mode}: {predicate}", file=sys.stderr, flush=True)
                samples = []
                for iteration in range(args.warmups + args.runs):
                    start = time.perf_counter_ns()
                    count = list(conn.execute(query + " RETURN count(n)"))
                    elapsed = (time.perf_counter_ns() - start) / 1e6
                    assert count == [[len(expected)]]
                    if iteration >= args.warmups:
                        samples.append(elapsed)
                row = dict(
                    mode=mode,
                    predicate=predicate,
                    matches=len(expected),
                    median_ms=statistics.median(samples),
                )
                results.append(row)
                print(json.dumps(row), flush=True)
            conn.close()
            db.close()
    return results


if __name__ == "__main__":
    main()
