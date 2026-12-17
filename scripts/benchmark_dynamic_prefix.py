"""Compare parameter prefix RANGE access with scans on identical URI data.

Run each --mode/--length combination in a fresh process for RSS measurements.
Results are diagnostic; every access path validates full IDs and timed results.
"""

import argparse
import csv
import json
import math
import os
import statistics
import subprocess
import tempfile
import time
from pathlib import Path

from neug.database import Database


def rss():
    return (
        int(subprocess.check_output(["ps", "-o", "rss=", "-p", str(os.getpid())]))
        * 1024
    )


def timed(call, warmups, runs):
    samples = []
    for iteration in range(warmups + runs):
        start = time.perf_counter_ns()
        call()
        if iteration >= warmups:
            samples.append((time.perf_counter_ns() - start) / 1e6)
    quartiles = statistics.quantiles(samples, n=4, method="inclusive")
    return {
        "median_ms": statistics.median(samples),
        "p25_ms": quartiles[0],
        "p75_ms": quartiles[2],
    }


def benchmark(root, args):
    source = root / "data.csv"
    paths = []
    stem = "https://example.org/team/"
    with source.open("w", newline="") as output:
        writer = csv.writer(output)
        writer.writerow(["id", "uri", "x", "y", "z", "w"])
        for key in range(args.rows):
            rank = (key * 7919) % args.rows
            path = (stem + f"{rank:06d}/file-{key}.json").ljust(args.length, "x")
            paths.append(path)
            writer.writerow([key, path, key % 11, key % 13, key % 17, key % 19])
    db = Database(
        str(root / "db"), mode="w", max_thread_num=1, checkpoint_on_close=False
    )
    conn = db.connect()
    conn.execute(
        f"CREATE NODE TABLE Doc(id INT64, uri VARCHAR({max(256, args.length)}), x DOUBLE, y DOUBLE, "
        "z DOUBLE, w DOUBLE, PRIMARY KEY(id))"
    )
    conn.execute(f"COPY Doc FROM '{source}' (HEADER = true, DELIM = ',')")
    before = rss()
    build_ms = 0.0
    if args.mode != "scan":
        option = {
            "default": "",
            "index": f" WITH (scan_threshold = {args.rows * 2})",
            "fallback": " WITH (scan_threshold = 0)",
        }[args.mode]
        start = time.perf_counter_ns()
        conn.execute("CREATE INDEX doc_uri ON Doc USING RANGE (uri)" + option)
        build_ms = (time.perf_counter_ns() - start) / 1e6
    after = rss()
    metadata = {
        "mode": args.mode,
        "rows": args.rows,
        "uri_length": args.length,
        "runs": args.runs,
        "warmups": args.warmups,
        "index_build_ms": build_ms,
        "rss_before_bytes": before,
        "rss_after_bytes": after,
        "rss_delta_bytes": after - before,
    }
    results = []
    probes = [
        stem + "000000/",
        stem + "00000",
        stem + "0000",
        stem + "000",
        stem + "00",
        stem + "0",
        "https",
        "",
        "missing",
        "h",
        paths[0][:-1],
    ]
    for prefix in probes:
        expected = [[key] for key, path in enumerate(paths) if path.startswith(prefix)]
        for form in ["parameter", "literal"]:
            predicate = (
                "n.uri STARTS WITH $prefix"
                if form == "parameter"
                else f"n.uri STARTS WITH '{prefix}'"
            )
            parameters = {"prefix": prefix} if form == "parameter" else None
            base = f"MATCH (n:Doc) WHERE {predicate}"
            actual = list(
                conn.execute(base + " RETURN n.id ORDER BY n.id", parameters=parameters)
            )
            assert actual == expected, (
                args.mode,
                args.length,
                form,
                len(prefix),
                len(actual),
                len(expected),
                actual[:10],
                expected[:10],
            )
            plan = conn.execute(
                "EXPLAIN " + base + " RETURN count(n)", parameters=parameters
            )
            list(plan)
            indexed = "RangeIndexScanOpr" in plan.get_profile_text()
            assert indexed == (
                args.mode != "scan" and (form == "parameter" or bool(prefix))
            )

            def count():
                assert list(
                    conn.execute(base + " RETURN count(n)", parameters=parameters)
                ) == [[len(expected)]]

            row = dict(
                metadata,
                form=form,
                prefix=prefix,
                workload="count",
                matches=len(expected),
                indexed_plan=indexed,
                **timed(count, args.warmups, args.runs),
            )
            results.append(row)
            # Exact squared-L2 over four stored numeric components: no HNSW.
            if form == "parameter" and prefix in [stem + "0000", stem + "00", "https"]:
                distance = (
                    "((n.x-1)*(n.x-1)+(n.y-2)*(n.y-2)+(n.z-3)*(n.z-3)+(n.w-4)*(n.w-4))"
                )
                vector_query = (
                    base + f" RETURN n.id, {distance} AS d ORDER BY d, n.id LIMIT 10"
                )
                expected_vector = sorted(
                    [
                        [
                            key[0],
                            sum(
                                (key[0] % modulus - target) ** 2
                                for modulus, target in [
                                    (11, 1),
                                    (13, 2),
                                    (17, 3),
                                    (19, 4),
                                ]
                            ),
                        ]
                        for key in expected
                    ],
                    key=lambda item: (item[1], item[0]),
                )[:10]

                def vector():
                    assert (
                        list(conn.execute(vector_query, parameters=parameters))
                        == expected_vector
                    )

                results.append(
                    dict(
                        metadata,
                        form=form,
                        prefix=prefix,
                        workload="exact_l2_top10",
                        matches=len(expected),
                        indexed_plan=indexed,
                        **timed(vector, args.warmups, args.runs),
                    )
                )
    original = paths[0]

    def update_pair():
        for value in ["https://changed.example/file", original]:
            conn.execute(
                "MATCH (n:Doc) WHERE n.id = 0 SET n.uri = $uri",
                parameters={"uri": value},
            )

    results.append(
        dict(
            metadata,
            form="parameter",
            prefix="",
            workload="update_restore",
            matches=1,
            indexed_plan=False,
            **timed(update_pair, args.warmups, args.runs),
        )
    )
    assert list(conn.execute("MATCH (n:Doc) WHERE n.id = 0 RETURN n.uri")) == [
        [original]
    ]

    def insert_delete_pair():
        conn.execute(
            "CREATE (:Doc {id: $id, uri: $uri, x: 1.0, y: 2.0, z: 3.0, w: 4.0})",
            parameters={"id": args.rows, "uri": original},
        )
        conn.execute(
            "MATCH (n:Doc) WHERE n.id = $id DELETE n", parameters={"id": args.rows}
        )

    results.append(
        dict(
            metadata,
            form="parameter",
            prefix="",
            workload="insert_delete",
            matches=1,
            indexed_plan=False,
            **timed(insert_delete_pair, args.warmups, args.runs),
        )
    )
    assert list(conn.execute("MATCH (n:Doc) RETURN count(n)")) == [[args.rows]]
    conn.close()
    db.close()
    return results


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rows", type=int, default=200000)
    parser.add_argument("--length", type=int, default=128)
    parser.add_argument(
        "--mode", choices=["scan", "default", "index", "fallback"], required=True
    )
    parser.add_argument("--runs", type=int, default=31)
    parser.add_argument("--warmups", type=int, default=5)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if (
        args.rows <= 0
        or math.gcd(args.rows, 7919) != 1
        or args.runs < 2
        or args.warmups < 0
    ):
        parser.error(
            "rows must be positive/coprime to 7919; runs >= 2 and warmups >= 0"
        )
    with tempfile.TemporaryDirectory(prefix="neug-prefix-") as root:
        results = benchmark(Path(root), args)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(results, indent=2) + "\n")
    print(f"Validated {len(results)} measurements: {args.output}")


if __name__ == "__main__":
    main()
