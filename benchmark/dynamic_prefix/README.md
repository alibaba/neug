# Dynamic prefix RANGE benchmark

`STARTS WITH $prefix` now derives its ordered bounds at execution time, reusing
the existing RANGE index. The original case-sensitive predicate remains a
residual filter. Empty/invalid-UTF-8 prefixes and searches over the candidate
budget scan instead; NULL prefixes produce no matches. Parameter values are
never captured in the query-text-cached plan.

## Method

Run each configuration in a fresh process with the source-built Python binding:

```sh
for length in 64 256 1024; do
  for mode in scan default index fallback; do
    PYTHONPATH=tools/python_bind python scripts/benchmark_dynamic_prefix.py \
      --length "$length" --mode "$mode" \
      --output "/tmp/prefix-${length}-${mode}.json"
  done
done
```

The default dataset has 200,000 nodes. Deterministically permuted numeric URI
components scatter matching VIDs. URI lengths are controlled at 64, 256, and
1,024 bytes. Prefixes match 0, 1, 10, 100, 1,000, 10,000, 100,000, or all rows;
short, empty, and near-full-URI prefixes are included. The column is explicitly
`VARCHAR(max(256, length))`, since plain `STRING` truncates values at 256 bytes.
These are synthetic warm-cache data,
not a trace of an application workload.

Modes use identical data: `scan` has no index, `default` creates RANGE without
options (10,000-candidate budget), `index` sets a budget above the row count,
and `fallback` sets it to zero. Both parameter and literal predicates are timed.
Literal predicates provide an existing optimized-path control. A planned
`RangeIndexScanOpr` can still execute a full scan when its budget is exceeded.

Every query first verifies the complete sorted ID set against Python's
`str.startswith` and checks EXPLAIN. Every timed count is checked. The exact
squared-L2 top-10 workload filters first, computes distances over four stored
numeric components, and checks IDs/distances against a Python oracle. It
does not use HNSW or a vector extension. Five warmups precede 31 measured runs;
report medians and the inclusive 25th/75th percentiles in milliseconds.

Loading, index creation, and Python oracle construction are excluded from
query timing. Separate measurements record index construction time, process
RSS immediately before/after construction, update-and-restore pairs, and
insert-and-delete pairs. RSS includes allocator retention and temporary build
allocations; it is not isolated ART memory. Write timings include transaction
and binding overhead. The change adds no persistent index structures, so
these measurements describe the existing RANGE maintenance cost rather than
a new prefix-specific write/memory cost.

The no-index baseline is measured using the same changed runtime; it is not
a separate build of the previous revision. Forced-index broad queries show
the cost that default fallback avoids. Results do not establish a general
index/scan crossover or justify changing the default budget.

## Results

Measured 2026-12-16 on Apple M6, macOS 27.0, Apple Clang 21, Release/Ninja,
Python 3.12.14, one database thread. Runtime revision: `aa20afbe`; the later
`14c64ae1` commit changes only tests and benchmark diagnostics/column width.
The 64/256-byte runs used `STRING`, equivalent to the explicit `VARCHAR(256)`
in the final harness; the 1,024-byte runs use `VARCHAR(1024)`.

Parameter count queries, median milliseconds:

| URI bytes | Matches | No index | Default RANGE | Scan / RANGE |
| ---: | ---: | ---: | ---: | ---: |
| 64 | 1 | 9.3663 | 0.0036 | 2614.10x |
| 64 | 100 | 9.5670 | 0.0190 | 503.53x |
| 64 | 10,000 | 9.9856 | 1.5408 | 6.48x |
| 64 | 100,000 | 10.0267 | 11.0689 | 0.91x |
| 64 | 200,000 | 10.6816 | 11.7437 | 0.91x |
| 256 | 1 | 11.9667 | 0.0037 | 3227.27x |
| 256 | 100 | 12.1168 | 0.0456 | 265.82x |
| 256 | 10,000 | 12.3985 | 4.0659 | 3.05x |
| 256 | 100,000 | 12.9765 | 15.5147 | 0.84x |
| 256 | 200,000 | 13.3806 | 15.9913 | 0.84x |
| 1,024 | 1 | 13.7339 | 0.0055 | 2478.14x |
| 1,024 | 100 | 13.3545 | 0.1390 | 96.10x |
| 1,024 | 10,000 | 13.5859 | 14.2064 | 0.96x |
| 1,024 | 100,000 | 14.0302 | 27.6158 | 0.51x |
| 1,024 | 200,000 | 14.7335 | 28.0485 | 0.53x |

The single-match patterns use 32-byte prefixes; long-prefix controls use
63/255/1,023 bytes and are included in the data. Selective queries benefit,
but the default budget does not guarantee a benefit: with 1,024-byte keys,
10,000 matches did not improve on a scan, and broad matches took about twice
as long because probing precedes fallback. Budget zero skips that large probe;
the full forced-index and forced-fallback controls are included in the data.
No threshold or cost-model change is part of this PR.

All-rows parameter controls, median milliseconds:

| URI bytes | No index | Default | Forced index | Budget zero |
| ---: | ---: | ---: | ---: | ---: |
| 64 | 10.6816 | 11.7437 | 31.3287 | 11.0973 |
| 256 | 13.3806 | 15.9913 | 82.1713 | 12.8817 |
| 1,024 | 14.7335 | 28.0485 | 276.6008 | 14.9498 |

The parameter path tracks the existing literal path: at 100/10,000 matches,
256-byte URI medians are 0.0456/4.0659 ms for parameters versus
0.0453/4.0303 ms for literals. These controls establish reuse of the access
path, not a speedup over literal prefix queries.

Exact squared-L2 top-10, median milliseconds:

| URI bytes | Matches | No index | Default RANGE |
| ---: | ---: | ---: | ---: |
| 64 | 100 | 9.4642 | 0.0466 |
| 64 | 10,000 | 11.9283 | 3.7083 |
| 64 | 200,000 | 56.4263 | 59.5941 |
| 256 | 100 | 11.9630 | 0.0728 |
| 256 | 10,000 | 14.4330 | 6.4001 |
| 256 | 200,000 | 58.8688 | 61.0281 |
| 1,024 | 100 | 13.7554 | 0.1690 |
| 1,024 | 10,000 | 16.0639 | 16.4906 |
| 1,024 | 200,000 | 60.7998 | 73.8015 |

Existing RANGE construction/maintenance costs (no-index → default RANGE):

| URI bytes | Index build (ms) | RSS increase (MiB) | Update/restore pair (ms) | Insert/delete pair (ms) |
| ---: | ---: | ---: | ---: | ---: |
| 64 | 83.08 | 94.36 | 2.904 → 5.420 | 99.745 → 142.234 |
| 256 | 168.89 | 234.88 | 9.736 → 22.571 | 249.846 → 404.590 |
| 1,024 | 428.26 | 816.39 | 60.674 → 125.804 | 812.059 → 1485.097 |

Large keys have substantial index memory and write costs. These costs already
belong to RANGE; enabling runtime prefix lookup creates no extra persistent
tree or postings structure. Neither the RSS deltas nor these transaction
timings isolate the index's intrinsic allocation/write costs.

[All 324 measurements with quartiles](measurements.csv) include both predicate
forms, all four modes, short/empty/long prefixes, vector filtering, and writes.
Every configuration completed its result checks. `long_uri_prefix` in the CSV
identifies `paths[0][:-1]`; its byte length is recorded separately.

Validation: the final Python RANGE/query/embedded-transaction run passed with
347 tests, seven existing skips, and three HTTP-only tests deselected because
the local profile disables the server. The RANGE suite contains 39 cases,
including parameter rebinding, UTF-8 boundary carry, zero/one bytes, NULL,
empty prefixes, residual predicates, threshold boundaries, rollback,
checkpoint/WAL reopen, index drop, and wide VARCHAR properties. CTest's
`range_index_test` and `execution_test` passed with `TEST_PATH` set to the
checkout's `tests` directory. The fixed Release rebuild reported no work.
No new end-to-end concurrent reader test was added; the existing storage COW
and visibility tests remain in place. Remote CI is reported separately in the PR.
