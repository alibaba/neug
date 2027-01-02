/** Copyright 2026 Alibaba Group Holding Limited. Licensed under Apache-2.0. */
// Standalone embedded benchmark. Build once per API as described in README.md.
#include <algorithm>
#include <bit>
#include <charconv>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <latch>
#include <string>
#include <thread>
#include <vector>

#include "neug/c/neug.h"

namespace {
using Clock = std::chrono::steady_clock;
constexpr int kNodes = 120000;
constexpr int kQueries = 3;
constexpr int kPasses = 11;

neug_string_view Text(const char* s) { return {s, std::strlen(s)}; }

void Check(bool ok, int line, neug_error* error) {
  if (ok)
    return;
  const auto msg =
      error ? neug_error_message(error) : Text("unexpected result");
  std::fprintf(stderr, "mixed.cc line %d: %.*s\n", line, int(msg.size),
               msg.data);
  std::abort();
}
#define CHECK_CALL(call) Check((call) == NEUG_OK, __LINE__, error)
#define VERIFY(condition) Check((condition), __LINE__, nullptr)

void Prepare(neug_connection* conn) {
  std::ofstream nodes("nodes.csv"), edges("edges.csv");
  nodes << "id,keep\n";
  edges << "src,dst,cost\n";
  for (int i = 0; i < kNodes; ++i) {
    nodes << i << ',' << (i % 10 == 0 ? "true" : "false") << '\n';
    for (int k = 1; k <= 5; ++k) {
      // Alternate rejected and potentially accepted endpoints. Four of
      // the five edges to selected vertices pass the cost predicate.
      edges << i << ',' << (i + k) % kNodes << ",1\n";
      edges << i << ',' << (i + 10 * k) % kNodes << ',' << k << '\n';
    }
  }
  nodes.close();
  edges.close();
  VERIFY(nodes && edges);
  neug_error* error = nullptr;
  for (auto q : {"CREATE NODE TABLE N(id INT64, keep BOOL, PRIMARY KEY(id))",
                 "CREATE REL TABLE LINK(FROM N TO N, cost INT64)",
                 "COPY N FROM 'nodes.csv' (header=true, delim=',')",
                 "COPY LINK FROM 'edges.csv' (header=true, delim=',')",
                 "CALL project_graph('pick', {'N':'n.keep'}, "
                 "{'[N,LINK,N]':'r.cost <= 4'})"}) {
    neug_result* result = nullptr;
    CHECK_CALL(neug_query(conn, Text(q), {}, &result, &error));
    neug_result_destroy(&result);
  }
}

void Query(neug_connection* conn, int worker, int id) {
  static constexpr const char* sql[] = {
      "MATCH (n:N {id:$id}) RETURN n.id",
      "MATCH (n:N {id:$id})-[:LINK]->(m:N) RETURN count(m)",
      "MATCH (n:N) WHERE n.keep RETURN count(n)"};
  char params[32];
  std::snprintf(params, sizeof(params), "{\"id\":%d}", id);
  const int expected[] = {id, 10, kNodes / 10};
  neug_error* error = nullptr;
  neug_result* result = nullptr;
  CHECK_CALL(neug_query(conn, Text(sql[worker]),
                        Text(worker == 2 ? "{}" : params), &result, &error));
  neug_value_view cell{};
  int64_t value;
  CHECK_CALL(neug_result_get_value(result, 0, 0, &cell, &error));
  CHECK_CALL(neug_value_get_int64(&cell, &value, &error));
  VERIFY(value == expected[worker]);
  neug_result_destroy(&result);
}

neug_status Scan(const neug_graph_view* graph, void*, neug_error** out) {
  for (int pass = 0; pass < kPasses; ++pass) {
    uint64_t sum = 0;
    size_t count = 0;
    for (int root = 0; root < kNodes; root += 10) {
      neug_edge_cursor cursor;
      auto consume = [&](const neug_neighbor_span& span, size_t slot) {
        uint32_t local;
        std::memcpy(&local, span.data + slot * span.stride, sizeof(local));
        sum += span.id_prefix | local;
        ++count;
      };
#ifdef NEUG_BENCH_WINDOWS
      neug_neighbor_window window;
      auto status = neug_graph_open_neighbor_window(graph, root, NEUG_OUTGOING,
                                                    &window, &cursor, out);
      for (;;) {
        if (status != NEUG_OK)
          return status;
        for (size_t i = 0; i < window.first.count; ++i)
          consume(window.first, i);
        for (auto bits = window.tail_mask; bits; bits &= bits - 1)
          consume(window.first, window.first.count + std::countr_zero(bits));
        if (window.state != NEUG_WINDOW_MORE)
          break;
        status = neug_graph_neighbors_next_window(&cursor, &window, out);
      }
#else
      neug_edge_span row;
      uint8_t complete;
      auto status = neug_graph_open_row(graph, root, NEUG_OUTGOING, &row,
                                        &cursor, &complete, out);
      if (status != NEUG_OK)
        return status;
      auto span = row.neighbors;
      do {
        if (!complete) {
          status = neug_graph_neighbors_next_span(&cursor, &span, out);
          if (status != NEUG_OK)
            return status;
        }
        for (size_t i = 0; i < span.count; ++i)
          consume(span, i);
      } while (!complete && span.count);
#endif
    }
    // Each selected ID occurs once for each of four circular shifts.
    constexpr uint64_t n = kNodes / 10;
    VERIFY(count == 4 * n && sum == 4 * 10 * n * (n - 1) / 2);
  }
  return NEUG_OK;
}

int Parse(const char* s, int maximum) {
  auto end = s + std::strlen(s);
  int value = 0;
  auto parsed = std::from_chars(s, end, value);
  VERIFY(parsed.ec == std::errc{} && parsed.ptr == end && value >= 0 &&
         value <= maximum);
  return value;
}
}  // namespace

int main(int argc, char** argv) {
  const bool prepare = argc == 2 && std::strcmp(argv[1], "prepare") == 0;
  if (!prepare && argc != 4) {
    std::fprintf(stderr,
                 "Usage: %s prepare | READERS MILLISECONDS HZ_PER_READER\n",
                 argv[0]);
    return 2;
  }
  const int readers = prepare ? 0 : Parse(argv[1], 32);
  const int ms = prepare ? 0 : Parse(argv[2], 60000);
  const int hz = prepare ? 0 : Parse(argv[3], 1000000);
  VERIFY(prepare || ms > 0);
  if (prepare)
    VERIFY(std::filesystem::create_directory("graph-read-fixture"));
  std::filesystem::current_path("graph-read-fixture");
  neug_error* error = nullptr;
  neug_database* db = nullptr;
  CHECK_CALL(neug_init_logging(0, &error));
  neug_db_options options;
  neug_db_options_init(&options);
  options.path = Text("db");
  options.read_only = !prepare;
  CHECK_CALL(neug_db_open(&options, &db, &error));
  const int n = prepare ? 1 : kQueries + readers;
  std::vector<neug_connection*> conns(n);
  for (auto& conn : conns)
    CHECK_CALL(neug_db_connect(db, &conn, &error));
  if (prepare) {
    Prepare(conns.front());
  } else {
    std::latch ready(n), go(1);
    Clock::time_point start, finish;
    std::vector<std::vector<double>> times(n);
    std::vector<std::thread> workers;
    for (int i = 0; i < n; ++i) {
      workers.emplace_back([&, i] {
        neug_error* error = nullptr;
        auto run = [&](uint64_t seq) {
          if (i < kQueries)
            Query(conns[i], i, (seq * 179) % kNodes);
          else
            CHECK_CALL(neug_connection_read_graph(conns[i], Text("pick"), {},
                                                  Text("cost"), Scan, nullptr,
                                                  &error));
        };
        auto& samples = times[i];
        samples.reserve(i < kQueries ? ms * 500 : ms);
        for (int j = 0; j < (i < kQueries ? 100 : 1); ++j)
          run(j);
        ready.count_down();
        go.wait();
        for (uint64_t seq = 0;; ++seq) {
          if (i >= kQueries && hz) {
            auto target =
                start +
                std::chrono::microseconds(
                    (seq * 1000000 + (i - kQueries) * 1000000 / readers) / hz);
            if (target >= finish)
              break;
            std::this_thread::sleep_until(target);
          }
          auto t = Clock::now();
          if (t >= finish)
            break;
          run(seq);
          auto end = Clock::now();
          if (end <= finish)
            samples.push_back(
                std::chrono::duration<double, std::micro>(end - t).count());
        }
      });
    }
    ready.wait();
    start = Clock::now();
    finish = start + std::chrono::milliseconds(ms);
    go.count_down();
    for (auto& worker : workers)
      worker.join();
    for (int i = 0; i < n; ++i) {
      auto& v = times[i];
      VERIFY(!v.empty());
      std::sort(v.begin(), v.end());
      std::printf(
          "{\"worker\":%d,\"count\":%zu,\"qps\":%.3f,\"p50_us\":%.3f,\"p99_"
          "us\":%.3f}\n",
          i, v.size(), 1000.0 * v.size() / ms, v[v.size() / 2],
          v[v.size() * 99 / 100]);
    }
  }
  for (auto& c : conns)
    CHECK_CALL(neug_connection_destroy(&c, &error));
  CHECK_CALL(neug_db_close(db, &error));
  CHECK_CALL(neug_db_destroy(&db, &error));
}
