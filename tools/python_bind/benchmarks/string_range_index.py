"""Reproducible URI scalar / filtered squared-L2 benchmark (no extensions).

Run with the checkout's Python binding, e.g. from tools/python_bind:
    PYTHONPATH=. python benchmarks/string_range_index.py --rows 100000
RSS is process-wide, not isolated ART allocation accounting.
"""

import argparse
import json
import os
import resource
import statistics
import subprocess
import sys
import tempfile
import time
from pathlib import Path

from neug.database import Database


def median_ms(action, repeats):
    action()  # Warm up compilation / caches; fully consume results in action.
    samples = []
    for _ in range(repeats):
        start = time.perf_counter()
        action()
        samples.append((time.perf_counter() - start) * 1000)
    return statistics.median(samples)


def peak_rss_bytes():
    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return rss if sys.platform == "darwin" else rss * 1024


def current_rss_bytes():
    return (
        int(subprocess.check_output(["ps", "-o", "rss=", "-p", str(os.getpid())]))
        * 1024
    )


def run(rows, repeats):
    with tempfile.TemporaryDirectory(prefix="neug-uri-bench-") as directory:
        root = Path(directory)
        csv = root / "docs.csv"
        with csv.open("w") as output:
            output.write("id|uri|embedding\n")
            for i in range(rows):
                vector = ",".join(str((i + j) % 31 / 31.0) for j in range(16))
                output.write(
                    f"{i}|/root/{i % 1000:04d}/file-{i // 1000:06d}|[{vector}]\n"
                )
        db = Database(str(root / "db"), mode="w")
        conn = db.connect()
        conn.execute(
            "CREATE NODE TABLE Doc(id INT64, uri STRING, embedding FLOAT[16], PRIMARY KEY(id))"
        )
        conn.execute(
            f"COPY Doc FROM (LOAD FROM '{csv.as_posix()}' (delim='|', header=true) "
            "RETURN CAST(id, 'INT64') AS id, uri, CAST(embedding, 'FLOAT[16]') AS embedding)"
        )
        distance = " + ".join(
            f"(n.embedding[{j}] - 0.5) * (n.embedding[{j}] - 0.5)" for j in range(16)
        )
        queries = {
            "equality": "MATCH (n:Doc) WHERE n.uri = '/root/0001/file-000000' RETURN n.id",
            "range_selective": (
                "MATCH (n:Doc) WHERE n.uri >= '/root/0001/' AND n.uri < '/root/0002/' "
                "RETURN n.id ORDER BY n.id"
            ),
            "range_broad": "MATCH (n:Doc) WHERE n.uri >= '/root/' RETURN count(n)",
            "prefix_selective": "MATCH (n:Doc) WHERE n.uri STARTS WITH '/root/0001/' RETURN n.id ORDER BY n.id",
            "filtered_vector_top10": (
                "MATCH (n:Doc) WHERE n.uri STARTS WITH '/root/0001/' "
                f"RETURN n.id, {distance} AS score ORDER BY score, n.id LIMIT 10"
            ),
        }

        def execute(text):
            return list(conn.execute(text))

        def update():
            execute("MATCH (n:Doc) WHERE n.id = 0 SET n.uri = '/updated'")
            execute("MATCH (n:Doc) WHERE n.id = 0 SET n.uri = '/root/0000/file-000000'")

        expected = {name: execute(text) for name, text in queries.items()}
        scan = {
            name: median_ms(lambda text=text: execute(text), repeats)
            for name, text in queries.items()
        }
        scan_update = median_ms(update, repeats)
        rss_before = current_rss_bytes()
        start = time.perf_counter()
        execute("CREATE INDEX doc_uri ON Doc USING RANGE (uri)")
        build_ms = (time.perf_counter() - start) * 1000
        rss_after = current_rss_bytes()
        indexed = {
            name: median_ms(lambda text=text: execute(text), repeats)
            for name, text in queries.items()
        }
        for name, text in queries.items():
            assert execute(text) == expected[name], name
            plan = conn.execute("EXPLAIN " + text)
            list(plan)
            assert "RangeIndexScanOpr" in plan.get_profile_text(), name
        indexed_update = median_ms(update, repeats)
        conn.close()
        db.close()
        report = {
            "rows": rows,
            "dimensions": 16,
            "repeats": repeats,
            "build_ms": build_ms,
            "process_rss_before_bytes": rss_before,
            "process_rss_after_bytes": rss_after,
            "process_peak_rss_bytes": peak_rss_bytes(),
            "update_pair_ms": {"scan": scan_update, "indexed": indexed_update},
            "queries": {
                name: {
                    "scan_ms": scan[name],
                    "index_ms": indexed[name],
                    "speedup": scan[name] / indexed[name],
                }
                for name in queries
            },
        }
        print(json.dumps(report, indent=2))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rows", type=int, default=100000)
    parser.add_argument("--repeats", type=int, default=15)
    args = parser.parse_args()
    if args.rows < 2 or args.repeats < 1:
        parser.error("--rows must be >= 2 and --repeats must be >= 1")
    run(args.rows, args.repeats)
