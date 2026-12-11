"""Reproduce Issue #1291 predicates with scan_threshold variants.

Run against a source build: PYTHONPATH=tools/python_bind python this_file.py
Prints median milliseconds, with result counts checked in every timed query.
The issue reports predicates but no data generator or RETURN clause; this uses
200,000 deterministic rows (age = id % 10000) and RETURN count(n).
"""

import argparse
import json
import statistics
import tempfile
import time
from pathlib import Path

from neug.database import Database


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rows", type=int, default=200_000)
    parser.add_argument("--repeats", type=int, default=31)
    args = parser.parse_args()
    predicates = [
        "n.age = 5000",
        "n.age >= 9500",
        "n.age >= 5000",
        "n.age >= 1000",
        "n.age >= 0",
        "n.age IN [5000, 5001, 5000]",
        "n.age >= 9500 AND n.age < 9510",
    ]
    with tempfile.TemporaryDirectory(prefix="neug-range-bench-") as directory:
        root = Path(directory)
        csv = root / "person.csv"
        csv.write_text(
            "id|age\n" + "".join(f"{i}|{i % 10000}\n" for i in range(args.rows))
        )
        db = Database(
            str(root / "db"), mode="w", max_thread_num=1, checkpoint_on_close=False
        )
        conn = db.connect()
        conn.execute("CREATE NODE TABLE Person(id INT64, age INT64, PRIMARY KEY(id))")
        conn.execute(f"COPY Person FROM '{csv}' (DELIM='|', HEADER=true)")
        counts = {}
        results = {}
        variants = {
            "scan": None,
            "unbounded_index": args.rows * 2,
            "default_10000": "default",
            "threshold_4096": 4096,
            "threshold_0": 0,
        }
        for name, threshold in variants.items():
            if threshold is not None:
                options = (
                    ""
                    if threshold == "default"
                    else (f" WITH (scan_threshold = {threshold})")
                )
                conn.execute(
                    "CREATE INDEX person_age ON Person USING RANGE (age)" + options
                )
            measurements = {}
            for predicate in predicates:
                query = f"MATCH (n:Person) WHERE {predicate} RETURN count(n)"
                value = list(conn.execute(query))
                if predicate not in counts:
                    counts[predicate] = value
                assert value == counts[predicate], (name, predicate, value)
                for _ in range(5):
                    assert list(conn.execute(query)) == value
                samples = []
                for _ in range(args.repeats):
                    start = time.perf_counter_ns()
                    rows = list(conn.execute(query))
                    samples.append((time.perf_counter_ns() - start) / 1e6)
                    assert rows == value
                measurements[predicate] = round(statistics.median(samples), 4)
            results[name] = measurements
            if threshold is not None:
                conn.execute("DROP INDEX person_age")
        conn.close()
        db.close()
    print(
        json.dumps(
            {
                "rows": args.rows,
                "repeats": args.repeats,
                "counts": counts,
                "median_ms": results,
            },
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
