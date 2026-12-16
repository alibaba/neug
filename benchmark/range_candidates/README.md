# RANGE candidate selectivity measurements (#1305)

These measurements supplement PR #1306's original 50%-match control with actual
default-index settings and a selectivity sweep. They measure the effect of the
candidate collector; they do not establish a production-wide speedup.

## Method

- Runtime baseline: `2ee1a0ff` (already includes constant-IN reuse from #1304).
  Optimized runtime: `8ad6e981`. The same expanded Python harness ran on both;
  only the five candidate-collection production files were switched and rebuilt
  between measurements in the same checkout/build directory.
- macOS arm64 / Apple M6, Apple Clang 21, Release, Python 3.12.14,
  one database thread; measured on 2026-12-16.
- 200,000 rows: `age=(id*7919)%200000`, `bucket=(age>=200000-K)`.
  The coprime permutation scatters matching VIDs; the range crosses K distinct
  keys, while equality and both IN predicates search one distinct key.
- For each K, `bucket=1`, `bucket IN [1]`, `bucket IN [1,1]` and
  `age>=200000-K` return exactly the same complete sorted ID set.
- Four modes: no index (`scan`); index DDL with **no WITH clause** (`default`,
  whose current implementation limit is 10,000 candidates); threshold 400,000
  (`index`, prevents fallback); threshold 0 (`fallback`, immediate fallback).
- Median of 31 count-query executions after five warmups, milliseconds. Each
  configuration validates its complete ID set and every count, including warmups.
  EXPLAIN asserts the expected presence/absence of `RangeIndexScanOpr`.
  Runtime fallback is inferred from the known budget and exact raw cardinality
  in these fresh graphs; EXPLAIN alone does not expose a runtime fallback counter.
- [selectivity.csv](selectivity.csv) contains all 352 measurements (176 per
  revision), with medians and interquartile bounds. These are within-run
  variability estimates, not confidence intervals across independent experiments.

Reproduce with a Release source-built Python binding from the repository root:

```sh
PYTHONPATH=tools/python_bind python scripts/benchmark_range_candidates.py --sweep
# Recheck the default threshold boundary only:
PYTHONPATH=tools/python_bind python scripts/benchmark_range_candidates.py \
  --sweep --matches 10000 --matches 10001 --mode default --predicate range
```

The original repeated-key, 50%-match workload remains available without `--sweep`.
Its key distribution differs from this sweep; compare revisions within a workload.

## Actual default configuration

Milliseconds, baseline → optimized. No threshold override is supplied.

| Matches (fraction) | Equality | IN | Duplicate IN | Range |
| --- | ---: | ---: | ---: | ---: |
| 1 (0.0005%) | 0.0025 → 0.0025 | 0.0027 → 0.0027 | 0.0028 → 0.0028 | 0.0028 → 0.0030 |
| 20 (0.01%) | 0.0041 → 0.0036 | 0.0043 → 0.0038 | 0.0044 → 0.0039 | 0.0040 → 0.0036 |
| 200 (0.1%) | 0.0153 → 0.0092 | 0.0156 → 0.0095 | 0.0145 → 0.0097 | 0.0156 → 0.0102 |
| 2,000 (1%) | 0.1258 → 0.0670 | 0.1363 → 0.0695 | 0.1365 → 0.0692 | 0.1432 → 0.0792 |
| 5,000 (2.5%) | 0.3336 → 0.1507 | 0.3308 → 0.1579 | 0.3355 → 0.1584 | 0.3536 → 0.1981 |
| 9,999 (4.9995%) | 0.7571 → 0.3467 | 0.7288 → 0.3169 | 0.7581 → 0.3514 | 0.8295 → 0.4045 |
| 10,000 (5%) | 0.7690 → 0.3219 | 0.7477 → 0.3266 | 0.7313 → 0.3512 | 0.7901 → 0.3884 |
| 10,001 (5.0005%) | 2.1384 → 2.0434 | 2.4589 → 2.3848 | 2.8048 → 2.7894 | 2.5555 → 2.5070 |
| 20,000 (10%) | 2.3838 → 2.1126 | 2.7045 → 2.3900 | 3.0545 → 2.7075 | 2.6416 → 2.5762 |
| 50,000 (25%) | 2.4487 → 2.2946 | 2.7669 → 2.6277 | 3.0334 → 2.9231 | 2.7722 → 2.7271 |
| 100,000 (50%) | 2.6965 → 2.5774 | 3.0020 → 2.8591 | 3.1622 → 3.0545 | 2.9425 → 2.8691 |

## Scan/index crossover controls

Optimized medians, milliseconds. Full before/after controls for every predicate
and cardinality are in the CSV.

| Matches | Predicate | Scan | Default | Index without fallback | Immediate fallback |
| ---: | --- | ---: | ---: | ---: | ---: |
| 5,000 | equal | 1.9426 | 0.1507 | 0.1515 | 1.9395 |
| 5,000 | range | 2.3074 | 0.1981 | 0.1862 | 2.3125 |
| 10,000 | equal | 1.9753 | 0.3219 | 0.3352 | 1.9371 |
| 10,000 | range | 2.3517 | 0.3884 | 0.4139 | 2.2889 |
| 10,001 | equal | 1.9997 | 2.0434 | 0.3187 | 1.9703 |
| 10,001 | range | 2.3442 | 2.5070 | 0.3762 | 2.3271 |
| 20,000 | equal | 2.0353 | 2.1126 | 0.8415 | 2.0400 |
| 20,000 | range | 2.3923 | 2.5762 | 0.9854 | 2.4632 |
| 50,000 | equal | 2.2440 | 2.2946 | 1.6792 | 2.2033 |
| 50,000 | range | 2.5674 | 2.7271 | 2.8794 | 2.5487 |
| 100,000 | equal | 2.5182 | 2.5774 | 3.4680 | 2.4846 |
| 100,000 | range | 2.7561 | 2.8691 | 5.8055 | 2.8247 |

## What the results support

- At 2,000–10,000 matches (1–5%), actual default execution has clear collector
  improvements: roughly 44–58% lower median latency across these predicates.
  For example, equality at 10,000 matches falls from 0.7690 to 0.3219 ms;
  the same-result range falls from 0.7901 to 0.3884 ms. Absolute savings remain
  below half a millisecond in this dataset. At 1–20 matches, differences are tiny.
- Above 10,000 matches, default execution falls back and the full-scan cost
  dominates. Observed default changes are only about 0.5–12%; some range IQRs
  overlap and scan controls themselves drift by several percent. These small
  differences do not establish a robust general improvement for scan-heavy queries.
- The threshold cliff remains: 10,001 matches take 2.0434 ms by default for
  equality versus 0.3187 ms without fallback; range takes 2.5070 versus 0.3762 ms.
  A one-row increase from 10,000 therefore causes about a sixfold default-latency
  jump in this workload. The collector optimization does not fix path selection.
- Forced-index equality crosses from faster to slower than scan between the
  tested 10% and 25% points on the baseline, and between 25% and 50% after the
  change. For range, the sampled crossover is between 10% and 25% on both
  revisions. These are brackets, not calibrated crossover thresholds.
- At 50% matches the optimized forced index is still slower than scan:
  equality 3.4680 versus 2.5182 ms; range 5.8055 versus 2.7561 ms.
  The earlier forced-index speedup must not be presented as a comparable default
  query speedup. Any cost-based selection work needs separate design and data.

This sweep covers warm, read-only, narrow integer columns in one synthetic
layout. Wider data, cold storage, stale IDs, writes, service concurrency and
other distributions can change the crossover. Existing correctness regressions
cover visibility and stale IDs separately; this benchmark adds no production change.
