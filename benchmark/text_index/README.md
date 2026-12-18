# TEXT index benchmark

From the repository root, use a Python interpreter matching the built
`neug_py_bind` module. Run each size in a fresh process.

```sh
for rows in 10000 100000; do
  PYTHONPATH=tools/python_bind python scripts/benchmark_text_index.py \
    --rows "$rows" --output "/tmp/text-$rows.csv"
done
```

The [measurements](measurements.csv) combine both runs on revision
`cde287de` (Apple M3 Pro, macOS 14.4.1, Release, Python 3.14.6). The script
loads the same shuffled paths into four separate databases in sequence.
Each uses one database thread and the default index settings. The baseline
has no secondary index on the path. The other modes build RANGE, TEXT, or
both on that column.

For every parameterized predicate the script checks the complete sorted ID
list against Python string operations and checks the operator in `EXPLAIN`.
It then measures `RETURN count(n)` through the Python binding, checking the
count on every execution. Five warmups precede 31 timed runs. The CSV reports
the median and inclusive quartiles in milliseconds. `build_ms` is a single
measurement per database repeated on its query rows. It includes both DDL
statements for the combined mode and excludes CSV loading.

The workload deliberately includes cases where an index may do extra work.

- For each path containing `abcd`, another contains `abcXbcd`. Both pass the
  trigram intersection. Only the first passes the original predicate.
- `数据集` is three Unicode code points. `ab` is shorter than the default
  trigram size and requires a scan.
- `.zip` matches 0.01% of paths, `.pdf` matches 1%, and `.txt` matches 98.99%.
  All paths contain `/docs/`. A planned TEXT operator can fall back to a
  scan once a lookup exceeds the 10,000-posting budget.
- Equality and IN probe complete paths with common trigrams. IN includes
  one duplicate key.

These warm-cache results describe synthetic paths. Query timings exclude
index construction, and operator names describe the plan only. Re-run on
representative data before extrapolating speedups or tuning the budget.
