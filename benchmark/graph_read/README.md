# Mixed Cypher and projected graph reads

Use this standalone C++20 driver with a Release Lite library. It calls the
public C API on separate connections to one embedded read-only database.
Each run has a point lookup client, a one-hop count client and a filtered
aggregate client. Add two graph readers to see how their work affects
ordinary query latency. This benchmark measures the native API. Use the
[neug-rust benchmark](https://github.com/neug-ai/neug-rust/tree/main/benches)
to compare Rust algorithms with petgraph.

## Build and run

From the repository root, set `LIB` to the directory containing the library.
Use an empty working directory for the database. The preparation step
creates `graph-read-fixture` and refuses to reuse an existing directory.
Keep the same fixture for both runs.

```sh
LIB="$PWD/build/src"
WORK=$(mktemp -d)
for mode in spans windows; do
  flag=""
  if [ "$mode" = windows ]; then flag=-DNEUG_BENCH_WINDOWS; fi
  c++ -O3 -std=c++20 -pthread $flag -Iinclude benchmark/graph_read/mixed.cc \
    -L"$LIB" -lneug -Wl,-rpath,"$LIB" -o "$WORK/$mode"
done
cd "$WORK"
./spans prepare
for mode in spans windows; do
  "./$mode" 0 4200 0
  "./$mode" 2 4200 12
  "./$mode" 2 4200 0
done
```

The arguments are the number of graph readers, the duration in milliseconds
and the requested number of graph reads per second **per reader**. Zero Hz
means unthrottled. The three Cypher clients are always unthrottled. For a
cross-revision comparison, link or load the spans executable against the
baseline and the windows executable against the candidate. The spans build
requires `neug_graph_open_row` and does not import the new window symbols.
For a control, the same spans executable also works against the candidate.

## Workload and checks

The fixture contains 120,000 nodes and 1.2 million directed edges. From
each selected source, five edges lead to rejected endpoints and four of the
remaining five pass the cost predicate. Each graph callback reads the same
12,000 source rows 11 times, verifying 48,000 neighbors and their ID sum on
**every pass**. Every Cypher result is checked against its expected value.

Workers warm up before starting together. Each outputs one JSON object.
Workers 0, 1 and 2 run point, one-hop and aggregate queries respectively.
Higher worker indices are graph readers. Reported throughput uses completed
operations within the common interval. Latencies include operation and
result checks, excluding pacing sleeps. Compare per-worker throughput,
P50 and P99 across alternating fresh processes. Check achieved graph rates
before interpreting a paced run. Tail latency at saturation can change when
a faster reader completes more work. This workload does not measure network
or writer contention.
