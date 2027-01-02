/** Copyright 2026 Alibaba Group Holding Limited. Licensed under Apache-2.0. */
#include <algorithm>
#include <bit>
#include <cstring>
#include <memory>
#include <thread>
#include <vector>

#include "../../src/c_api/c_api_internal.h"
#include "neug/common/extension_scope.h"
#include "neug/compiler/binder/expression/literal_expression.h"
#include "neug/compiler/extension/extension_api.h"
#include "neug/compiler/extension/extension_manager.h"
#include "neug/compiler/function/neug_scalar_function.h"
#include "neug/compiler/function/rewrite_function.h"
#include "neug/compiler/function/scalar_function.h"
#include "neug/main/execution_slot.h"
#include "neug/storages/graph/property_graph.h"
#include "neug/transaction/mvcc_insert_transaction.h"
#include "neug/transaction/wal/dummy_wal_writer.h"
#include "test_helpers.h"

namespace {

// Compare pointer identity, order and IDs for every visible record, including
// masked tails. The reference uses only public single-span APIs.
void CheckBorrowed(const neug_graph_view* g, int64_t root, uint8_t dir,
                   const std::vector<int64_t>& expected) {
  neug_error* error = nullptr;
  neug_edge_cursor ref{};
  C_OK(neug_graph_edges(g, root, dir, &ref, &error));
  neug_neighbor_span old{};
  size_t pos = 0, i = 0;
  neug_neighbor_window b{};
  neug_edge_cursor c{};
  C_OK(neug_graph_open_neighbor_window(g, root, dir, &b, &c, &error));
  auto check = [&](size_t j) {
    if (pos == old.count) {
      C_OK(neug_graph_neighbors_next_span(&ref, &old, &error));
      ASSERT_GT(old.count, 0u);
      pos = 0;
    }
    ASSERT_LT(i, expected.size());
    const auto* ptr = b.first.data + j * b.first.stride;
    ASSERT_EQ(ptr, old.data + pos * old.stride);
    uint32_t local;
    std::memcpy(&local, ptr, sizeof local);
    ASSERT_EQ(static_cast<int64_t>(local | b.first.id_prefix), expected.at(i));
    ++pos;
    ++i;
  };
  for (size_t iter = 0;; ++iter) {
    ASSERT_LE(iter, expected.size() + 1);
    ASSERT_LE(b.state, NEUG_WINDOW_COMPLETE_ROW);
    if (b.tail_mask) {
      ASSERT_NE(b.first.count, 0u);
      ASSERT_LE(b.first.count + std::bit_width(b.tail_mask), 64u);
    }
    for (size_t j = 0; j < b.first.count; ++j)
      check(j);
    for (uint64_t bits = b.tail_mask; bits; bits &= bits - 1)
      check(b.first.count + std::countr_zero(bits));
    if (b.state != NEUG_WINDOW_MORE)
      break;
    C_OK(neug_graph_neighbors_next_window(&c, &b, &error));
    ASSERT_TRUE(b.state != NEUG_WINDOW_MORE || b.first.count);
  }
  EXPECT_EQ(i, expected.size());
  EXPECT_EQ(pos, old.count);
  C_OK(neug_graph_neighbors_next_span(&ref, &old, &error));
  EXPECT_EQ(old.count, 0u);
}

// Cypher DDL creates both CSR directions, and numeric columns normalize NULL
// to a default. Use a private graph clone for these storage-level inputs.
// Restore the fixture's original view before the clone goes out of scope.
class ScopedGraphView {
 public:
  ScopedGraphView(neug_database* db, neug::PropertyGraph& graph)
      : pin_(db->impl->graph_snapshot_store()), view_(graph) {
    swap(pin_.get().mutable_view(), view_);
  }

  ~ScopedGraphView() { swap(pin_.get().mutable_view(), view_); }

 private:
  neug::SnapshotGuard pin_;
  neug::GraphView view_;
};

neug_status UnexpectedRead(const neug_graph_view*, void*, neug_error**) {
  ADD_FAILURE() << "Unexpected graph callback";
  return NEUG_OK;
}

struct Walk {
  int64_t root;
  uint8_t direction;
  std::vector<int64_t> nodes, neighbors;
  std::vector<neug_graph_edge> edges;
  std::vector<size_t> runs;
  std::vector<int64_t> bundled_weights;
  size_t bundled_runs = 0;
  uint8_t complete = 0;

  Walk(int64_t id, uint8_t dir) : root(id), direction(dir) {}

  void Check(const neug_graph_view* graph, Walk* interleaved = nullptr) {
    neug_error* error = nullptr;
    neug_node_cursor vertices{};
    C_OK(neug_graph_nodes(graph, &vertices, &error));
    uint8_t present;
    for (;;) {
      int64_t node;
      C_OK(neug_graph_nodes_next(&vertices, &node, &present, &error));
      if (!present)
        break;
      nodes.push_back(node);
    }
    C_OK(neug_graph_nodes(graph, &vertices, &error));
    size_t seen = 0;
    for (;;) {
      int64_t first;
      size_t count;
      C_OK(neug_graph_nodes_next_range(&vertices, &first, &count, &error));
      if (!count)
        break;
      ASSERT_LE(count, nodes.size() - seen);
      for (size_t i = 0; i < count; ++i)
        EXPECT_EQ(first + static_cast<int64_t>(i), nodes[seen++]);
    }
    EXPECT_EQ(seen, nodes.size());

    neug_edge_cursor cursor{};
    C_OK(neug_graph_edges(graph, root, direction, &cursor, &error));
    auto spans = cursor;
    for (;;) {
      neug_graph_edge edge{};
      C_OK(neug_graph_edges_next(&cursor, &edge, &present, &error));
      if (!present)
        break;
      edges.push_back(edge);
    }
    for (;;) {
      neug_neighbor_span span{};
      C_OK(neug_graph_neighbors_next_span(&spans, &span, &error));
      if (!span.count)
        break;
      ASSERT_NE(span.data, nullptr);
      ASSERT_GE(span.stride, sizeof(uint32_t));
      runs.push_back(span.count);
      for (size_t i = 0; i < span.count; ++i) {
        uint32_t local;
        std::memcpy(&local, span.data + i * span.stride, sizeof(local));
        neighbors.push_back(static_cast<int64_t>(span.id_prefix | local));
      }
    }
    ASSERT_EQ(edges.size(), neighbors.size());
    CheckBorrowed(graph, root, direction, neighbors);
    neug_edge_cursor weighted{};
    neug_edge_span span{};
    C_OK(neug_graph_open_row(graph, root, direction, &span, &weighted,
                             &complete, &error));
    EXPECT_EQ(span.neighbors.count, complete ? edges.size() : 0u);
    if (interleaved) {
      ASSERT_EQ(complete, 1);
      // Keep the borrowed span across another traversal, then decode it
      // directly without reopening this row.
      interleaved->Check(graph);
    }
    size_t index = 0;
    for (;;) {
      if (!complete) {
        C_OK(neug_graph_edges_next_span(&weighted, &span, &error));
      }
      const auto& ids = span.neighbors;
      if (!ids.count)
        break;
      if (span.weights) {
        ASSERT_EQ(span.weight_type, NEUG_TYPE_INT64);
        ASSERT_NE(ids.data, nullptr);
        ++bundled_runs;
      } else {
        ASSERT_EQ(span.weight_type, NEUG_TYPE_DOUBLE);
      }
      for (size_t i = 0; i < ids.count; ++i, ++index) {
        ASSERT_LT(index, edges.size());
        uint32_t local;
        std::memcpy(&local, ids.data + i * ids.stride, sizeof(local));
        EXPECT_EQ(static_cast<int64_t>(ids.id_prefix | local),
                  neighbors[index]);
        EXPECT_EQ(span.relationship_type, edges[index].relationship_type);
        double value = span.constant_weight;
        if (span.weights) {
          int64_t cost;
          std::memcpy(&cost, span.weights + i * ids.stride, sizeof(cost));
          bundled_weights.push_back(cost);
          value = static_cast<double>(cost);
        }
        EXPECT_EQ(value, edges[index].weight);
      }
      if (complete)
        break;
    }
    EXPECT_EQ(index, edges.size());
    for (size_t i = 0; i < edges.size(); ++i) {
      EXPECT_EQ(edges[i].source,
                direction == NEUG_INCOMING ? neighbors[i] : root);
      EXPECT_EQ(edges[i].target,
                direction == NEUG_INCOMING ? root : neighbors[i]);
    }
  }

  static neug_status Read(const neug_graph_view* graph, void* data,
                          neug_error**) {
    static_cast<Walk*>(data)->Check(graph);
    return NEUG_OK;
  }
};

TEST_F(CApiTest, GraphReadBindsPredicatesAndSplitsRuns) {
  Contacts();
  Query("CREATE (:Person {id:3, name:'Chris', age:17});");
  Query(
      "MATCH (a:Person {id:1}), (b:Person {id:2}), (c:Person {id:3}) "
      "CREATE (a)-[:KNOWS {since:2010}]->(b), "
      "(a)-[:KNOWS {since:9007199254740993}]->(b), "
      "(a)-[:KNOWS {since:2025}]->(c);");
  // 2^53 + 1 cannot round-trip through the scalar cursor's double.
  const std::vector<int64_t> exact{2024, 9007199254740993LL};
  const auto params = R"({"year":2020})";
  Query(
      "CALL project_graph('adults', {'Person':'n.age >= 18'}, "
      "{'[Person,KNOWS,Person]':'r.since >= $year'});",
      params);
  Query("MATCH (n:Person) RETURN id(n) ORDER BY n.id;");
  auto a = Integer(Cell()), b = Integer(Cell(1));
  Walk out(a, NEUG_OUTGOING);
  C_OK(neug_connection_read_graph(connection, S("adults"), S(params),
                                  S("since"), Walk::Read, &out, &error));
  EXPECT_EQ(out.nodes, (std::vector<int64_t>{a, b}));
  EXPECT_EQ(out.neighbors, (std::vector<int64_t>{b, b}));
  EXPECT_EQ(out.runs, (std::vector<size_t>{1, 1}));
  EXPECT_FALSE(out.complete);
  ASSERT_EQ(out.edges.size(), 2u);
  EXPECT_EQ(out.edges[0].weight, 2024);
  EXPECT_EQ(out.bundled_weights, exact);
  EXPECT_EQ(out.edges[0].relationship_type, out.edges[1].relationship_type);

  Walk in(b, NEUG_INCOMING);
  C_OK(neug_connection_read_graph(connection, S("adults"), S(params),
                                  S("since"), Walk::Read, &in, &error));
  EXPECT_EQ(in.neighbors, (std::vector<int64_t>{a, a}));
  ASSERT_EQ(in.edges.size(), 2u);
  EXPECT_EQ(in.bundled_weights, exact);

  Query("MATCH (:Person)-[r:KNOWS]->(:Person) WHERE r.since=2010 DELETE r;");
  Walk after(a, NEUG_OUTGOING);
  C_OK(neug_connection_read_graph(connection, S("adults"),
                                  S(R"({"year":2000})"), {}, Walk::Read, &after,
                                  &error));
  EXPECT_EQ(after.neighbors, (std::vector<int64_t>{b, b}));
  ASSERT_EQ(after.edges.size(), 2u);
  EXPECT_EQ(after.edges.front().weight, 1.0);
}

TEST_F(CApiTest, GraphReadAndCypherShareBothCachesWithoutNameCollisions) {
  Contacts();
  Query(
      "CALL project_graph('RETURN 1', {'Person':'n.age >= 18'}, "
      "{'[Person,KNOWS,Person]':'r.since >= 2000'})");
  options.read_only = 1;
  ASSERT_NO_FATAL_FAILURE(Reopen());
  Query("RETURN 1");
  ASSERT_EQ(Integer(Cell()), 1);

  auto read = [&](neug_connection* conn, bool expect_miss) {
    bool missed = false;
    neug::SetQueryCacheMissHookForTest([&](uint64_t) { missed = true; });
    auto check_scope = [](const neug_graph_view*, void* data,
                          neug_error**) -> neug_status {
      auto* scope = neug::ExtensionScope::current();
      EXPECT_NE(scope, nullptr);
      if (scope)
        EXPECT_EQ(&scope->metadata, data);
      return NEUG_OK;
    };
    // Let the probe scope expire so the callback must establish its own.
    auto* previous = neug::ExtensionScope::current();
    auto* owner = &db->impl->extension_manager().EnterScope().metadata;
    auto status = neug_connection_read_graph(conn, S("RETURN 1"), {}, {},
                                             check_scope, owner, &error);
    neug::SetQueryCacheMissHookForTest({});
    C_OK(status);
    EXPECT_EQ(neug::ExtensionScope::current(), previous);
    EXPECT_EQ(missed, expect_miss);
  };
  ASSERT_NO_FATAL_FAILURE(read(connection, true));
  ASSERT_NO_FATAL_FAILURE(read(connection, false));
  neug_connection* other = nullptr;
  C_OK(neug_db_connect(db, &other, &error));
  read(other, false);  // This connection has an empty L1.
  C_OK(neug_connection_destroy(&other, &error));
  Query("RETURN 1");
  EXPECT_EQ(Integer(Cell()), 1);
}

struct GraphReadFlag {
  static constexpr const char* name = "GRAPH_READ_FLAG";
  static inline bool enabled = true;

  static void operation(int64_t, bool& result) { result = enabled; }

  static neug::function::function_set getFunctionSet() {
    using neug::DataTypeId;
    using neug::function::ScalarFunction;
    neug::function::function_set functions;
    functions.emplace_back(std::make_unique<ScalarFunction>(
        name, std::vector<DataTypeId>{DataTypeId::kInt64}, DataTypeId::kBoolean,
        ScalarFunction::UnaryExecFunction<int64_t, bool, GraphReadFlag>));
    return functions;
  }
};

TEST_F(CApiTest, GraphReadReevaluatesFoldedFunctionsOnEveryRead) {
  Contacts();
  {
    auto scope = db->impl->extension_manager().EnterScope();
    neug::extension::ExtensionAPI::registerFunction<GraphReadFlag>(
        neug::catalog::CatalogEntryType::SCALAR_FUNCTION_ENTRY);
  }
  Query("MATCH (n:Person) RETURN id(n) ORDER BY n.id");
  const auto alice = Integer(Cell()), bob = Integer(Cell(1));
  Query(
      "CALL project_graph('nodes', {'Person':'n.age >= 30 OR "
      "GRAPH_READ_FLAG(0)'}, ['[Person,KNOWS,Person]'])");
  Query(
      "CALL project_graph('edges', ['Person'], "
      "{'[Person,KNOWS,Person]':'GRAPH_READ_FLAG(0)'})");

  // Change only the flag between reads, without touching the graph or catalog.
  auto read = [&](const char* name, bool enabled, std::vector<int64_t> nodes,
                  std::vector<int64_t> neighbors) {
    SCOPED_TRACE(name);
    GraphReadFlag::enabled = enabled;
    Walk walk(bob, NEUG_INCOMING);
    C_OK(neug_connection_read_graph(connection, S(name), {}, {}, Walk::Read,
                                    &walk, &error));
    EXPECT_EQ(walk.nodes, nodes);
    EXPECT_EQ(walk.neighbors, neighbors);
  };
  read("nodes", true, {alice, bob}, {alice});
  read("nodes", false, {bob}, {});
  read("edges", true, {alice, bob}, {alice});
  read("edges", false, {alice, bob}, {});
}

struct GraphReadRewriteFlag {
  static constexpr const char* name = "GRAPH_READ_REWRITE_FLAG";
  static inline bool enabled = true;

  static neug::function::function_set getFunctionSet() {
    neug::function::function_set functions;
    functions.emplace_back(std::make_unique<neug::function::RewriteFunction>(
        name, std::vector<neug::DataTypeId>{neug::DataTypeId::kInt64},
        [](const neug::function::RewriteFunctionBindInput&) {
          // Return a literal directly, without invoking constant folding.
          return std::make_shared<neug::binder::LiteralExpression>(
              neug::Value::BOOLEAN(enabled), name);
        }));
    return functions;
  }
};

void ExpectGraphHasNodes(neug_connection* connection, const char* projection,
                         bool expected) {
  neug_error* error = nullptr;
  auto first_node = [](const neug_graph_view* graph, void* data,
                       neug_error** err) {
    neug_node_cursor cursor{};
    auto status = neug_graph_nodes(graph, &cursor, err);
    if (status != NEUG_OK)
      return status;
    int64_t node;
    return neug_graph_nodes_next(&cursor, &node, static_cast<uint8_t*>(data),
                                 err);
  };
  uint8_t present = !expected;
  C_OK(neug_connection_read_graph(connection, S(projection), {}, {}, first_node,
                                  &present, &error));
  EXPECT_EQ(present, expected);
}

TEST_F(CApiTest, GraphReadRebindsExtensionRewritesOnEveryRead) {
  Contacts();
  {
    auto scope = db->impl->extension_manager().EnterScope();
    neug::extension::ExtensionAPI::registerFunction<GraphReadRewriteFlag>(
        neug::catalog::CatalogEntryType::REWRITE_FUNCTION_ENTRY);
  }
  Query(
      "CALL project_graph('people', {'Person':'GRAPH_READ_REWRITE_FLAG(0)'}, "
      "['[Person,KNOWS,Person]'])");
  for (bool enabled : {true, false}) {
    GraphReadRewriteFlag::enabled = enabled;
    ExpectGraphHasNodes(connection, "people", enabled);
  }
}

struct GraphReadTypeProbe {
  static constexpr const char* name = "GRAPH_READ_IS_INT64";
  static inline neug::DataTypeId param_type = neug::DataTypeId::kInt64;

  static neug::function::function_set getFunctionSet() {
    using neug::DataTypeId;
    auto function = std::make_unique<neug::function::NeugScalarFunction>(
        name, std::vector<DataTypeId>{DataTypeId::kInt64}, DataTypeId::kBoolean,
        [](const std::vector<neug::Value>& args) {
          return neug::Value::BOOLEAN(args.at(0).type().id() ==
                                      DataTypeId::kInt64);
        });
    function->bindFunc = [](const neug::function::ScalarBindFuncInput&) {
      return std::make_unique<neug::function::FunctionBindData>(
          std::vector<neug::DataType>{param_type}, DataTypeId::kBoolean);
    };
    neug::function::function_set functions;
    functions.emplace_back(std::move(function));
    return functions;
  }
};

TEST_F(CApiTest, GraphReadRebindsCustomScalarArgumentTypesOnEveryRead) {
  Contacts();
  {
    auto scope = db->impl->extension_manager().EnterScope();
    neug::extension::ExtensionAPI::registerFunction<GraphReadTypeProbe>(
        neug::catalog::CatalogEntryType::SCALAR_FUNCTION_ENTRY);
  }
  GraphReadTypeProbe::param_type = neug::DataTypeId::kInt64;
  Query(
      "CALL project_graph('people', {'Person':'GRAPH_READ_IS_INT64(n.age)'}, "
      "['[Person,KNOWS,Person]'])");
  ExpectGraphHasNodes(connection, "people", true);
  // Only the binder reads this setting. Execution inspects the actual argument.
  GraphReadTypeProbe::param_type = neug::DataTypeId::kDouble;
  ExpectGraphHasNodes(connection, "people", false);
}

TEST_F(CApiTest, GraphReadTracksCommittedDataAndSchemaAcrossRollbacks) {
  Contacts();
  Query("MATCH (n:Person {id:1}) RETURN id(n)");
  const auto root = Integer(Cell());
  Query(
      "CALL project_graph('social', ['Person'], "
      "{'[Person,KNOWS,Person]':'r.since >= $year'})",
      R"({"year":2020})");
  auto read = [&](const char* params, std::vector<int64_t> expected) {
    Walk walk(root, NEUG_OUTGOING);
    C_OK(neug_connection_read_graph(connection, S("social"), S(params),
                                    S("since"), Walk::Read, &walk, &error));
    EXPECT_EQ(walk.bundled_weights, expected);
  };
  const auto params = R"({"year":2020})";
  read(params, {2024});
  read(R"({"year":2025})", {});
  const auto update = "MATCH (:Person)-[r:KNOWS]->(:Person) SET r.since=2010";
  C_OK(neug_connection_begin(connection, 0, &error));
  Query(update);
  C_OK(neug_connection_rollback(connection, &error));
  read(params, {2024});
  C_OK(neug_connection_begin(connection, 0, &error));
  Query(update);
  C_OK(neug_connection_commit(connection, &error));
  read(params, {});
  read(R"({"year":2000})", {2010});
  C_OK(neug_connection_begin(connection, 0, &error));
  Query("ALTER TABLE KNOWS RENAME since TO started");
  C_OK(neug_connection_rollback(connection, &error));
  read(R"({"year":2000})", {2010});

  // The predicate must be rebound even if its text did not change.
  Query("ALTER TABLE KNOWS RENAME since TO started");
  EXPECT_NE(neug_connection_read_graph(connection, S("social"), S(params), {},
                                       UnexpectedRead, nullptr, nullptr),
            NEUG_OK);
  Query("ALTER TABLE KNOWS RENAME started TO since");
  read(R"({"year":2000})", {2010});
}

TEST_F(CApiTest, SharedProjectionKeepsParametersAndWeightsLocalToEachRead) {
  Contacts();
  Query(
      "CALL project_graph('social', ['Person'], "
      "{'[Person,KNOWS,Person]':'r.since >= $year'})",
      R"({"year":2020})");
  options.read_only = 1;
  ASSERT_NO_FATAL_FAILURE(Reopen());
  Query("MATCH (n:Person {id:1}) RETURN id(n)");
  const auto root = Integer(Cell());
  neug_connection* other = nullptr;
  C_OK(neug_db_connect(db, &other, &error));

  auto reader = [root](neug_connection* conn, bool weighted) {
    neug_error* error = nullptr;
    for (int i = 0; i < 32; ++i) {
      const bool include = (i % 2 == 0) == weighted;
      auto params = S(include ? R"({"year":2024})" : R"({"year":2025})");
      Walk walk(root, NEUG_OUTGOING);
      C_OK(neug_connection_read_graph(conn, S("social"), params,
                                      S(weighted ? "since" : ""), Walk::Read,
                                      &walk, &error));
      ASSERT_EQ(walk.edges.size(), include ? 1u : 0u);
      if (include)
        EXPECT_EQ(walk.edges[0].weight, weighted ? 2024.0 : 1.0);
    }
  };
  std::thread concurrent(reader, other, false);
  reader(connection, true);
  concurrent.join();
  C_OK(neug_connection_destroy(&other, &error));
}

TEST_F(CApiTest, GraphReadPlanDoesNotSurviveDropAndRecreate) {
  Contacts();
  Query("MATCH (n:Person {id:1}) RETURN id(n)");
  const auto root = Integer(Cell());
  Query("CALL project_graph('social', ['Person'], ['[Person,KNOWS,Person]'])");
  Walk before(root, NEUG_OUTGOING);
  C_OK(neug_connection_read_graph(connection, {"social-suffix", 6}, {}, {},
                                  Walk::Read, &before, &error));
  ASSERT_EQ(before.edges.size(), 1u);
  Query("CALL drop_projected_graph('social')");
  ::testing::internal::CaptureStderr();
  EXPECT_EQ(neug_connection_read_graph(connection, S("social"), {}, {},
                                       UnexpectedRead, nullptr, &error),
            NEUG_ERROR_INVALID_ARGUMENT);
  const auto logs = ::testing::internal::GetCapturedStderr();
  const auto message = "Projected graph 'social' does not exist.";
  EXPECT_EQ(Str(neug_error_message(error)), message);
  EXPECT_EQ(logs.find(message), std::string::npos) << logs;
  neug_error_destroy(&error);
  Query(
      "CALL project_graph('social', ['Person'], "
      "{'[Person,KNOWS,Person]':'r.since < 2000'})");
  Walk after(root, NEUG_OUTGOING);
  C_OK(neug_connection_read_graph(connection, S("social"), {}, {}, Walk::Read,
                                  &after, &error));
  EXPECT_TRUE(after.edges.empty());
}

TEST_F(CApiTest, CachedProjectionAndCypherRespectPrivateSchemaChanges) {
  Contacts();
  Query("MATCH (n:Person {id:1}) RETURN id(n)");
  const auto root = Integer(Cell());
  const auto name = S("social");
  Query("CALL project_graph('social', ['Person'], ['[Person,KNOWS,Person]'])");
  const auto original = "MATCH (:Person)-[r:KNOWS]->(:Person) RETURN r.since";
  const auto renamed = "MATCH (:Person)-[r:KNOWS]->(:Person) RETURN r.started";
  auto check = [&](const char* query, const char* weight) {
    ASSERT_NO_FATAL_FAILURE(Query(query));
    ASSERT_EQ(Integer(Cell()), 2024);
    Walk walk(root, NEUG_OUTGOING);
    C_OK(neug_connection_read_graph(connection, name, {}, S(weight), Walk::Read,
                                    &walk, &error));
    ASSERT_EQ(walk.edges.size(), 1u);
    EXPECT_EQ(walk.edges.front().weight, 2024);
  };
  auto rename = [&] {
    C_OK(neug_connection_begin(connection, 0, &error));
    ASSERT_NO_FATAL_FAILURE(Query("ALTER TABLE KNOWS RENAME since TO started"));
    // Only the private query plan can see the new column before commit.
    ASSERT_NO_FATAL_FAILURE(Query(renamed));
    ASSERT_EQ(Integer(Cell()), 2024);
    EXPECT_EQ(neug_connection_read_graph(connection, name, {}, S("started"),
                                         UnexpectedRead, nullptr, nullptr),
              NEUG_ERROR_ILLEGAL_STATE);
  };
  ASSERT_NO_FATAL_FAILURE(check(original, "since"));
  ASSERT_NO_FATAL_FAILURE(rename());
  C_OK(neug_connection_rollback(connection, &error));
  QueryError(S(renamed));
  ASSERT_NO_FATAL_FAILURE(check(original, "since"));
  ASSERT_NO_FATAL_FAILURE(rename());
  C_OK(neug_connection_commit(connection, &error));
  QueryError(S(original));
  EXPECT_EQ(neug_connection_read_graph(connection, name, {}, S("since"),
                                       UnexpectedRead, nullptr, nullptr),
            NEUG_ERROR_TYPE);
  ASSERT_NO_FATAL_FAILURE(check(renamed, "started"));
}

TEST_F(CApiTest, CachedProjectionRecoversAfterBindingErrorsAndNameReuse) {
  Contacts();
  Query("MATCH (n:Person {id:1}) RETURN id(n)");
  const auto root = Integer(Cell());
  const auto name = S("social");
  Query(
      "CALL project_graph('social', ['Person'], "
      "{'[Person,KNOWS,Person]':'r.since >= $year'})",
      R"({"year":2020})");
  auto read = [&](const char* params, size_t expected) {
    Walk walk(root, NEUG_OUTGOING);
    C_OK(neug_connection_read_graph(connection, name, S(params), S("since"),
                                    Walk::Read, &walk, &error));
    EXPECT_EQ(walk.edges.size(), expected);
  };
  ASSERT_NO_FATAL_FAILURE(read(R"({"year":2020})", 1));
  EXPECT_NE(neug_connection_read_graph(connection, name, {}, {}, UnexpectedRead,
                                       nullptr, nullptr),
            NEUG_OK);
  EXPECT_EQ(neug_connection_read_graph(connection, name, S(R"({"year":2020})"),
                                       S("missing"), UnexpectedRead, nullptr,
                                       nullptr),
            NEUG_ERROR_TYPE);
  ASSERT_NO_FATAL_FAILURE(read(R"({"year":2025})", 0));
  Query("CALL drop_projected_graph('social')");
  Query(
      "CALL project_graph('social', ['Person'], "
      "{'[Person,KNOWS,Person]':'r.since < $cutoff'})",
      R"({"cutoff":2025})");
  EXPECT_NE(neug_connection_read_graph(connection, name, S(R"({"year":2020})"),
                                       {}, UnexpectedRead, nullptr, nullptr),
            NEUG_OK);
  ASSERT_NO_FATAL_FAILURE(read(R"({"cutoff":2025})", 1));
  ASSERT_NO_FATAL_FAILURE(read(R"({"cutoff":2020})", 0));
}

TEST_F(CApiTest, GraphReadCachesPredicateResultsOnlyWithinOneRead) {
  Contacts();
  Query(
      "CREATE REL TABLE LINK(FROM Person TO Person, cost INT64, tag STRING);");
  Query(
      "MATCH (a:Person {id:1}), (b:Person {id:2}) "
      "CREATE (a)-[:LINK {cost:1, tag:'a'}]->(b), "
      "(a)-[:LINK {cost:2, tag:'b'}]->(b);");
  Query(
      "CALL project_graph('links', {'Person':'n.age >= 20'}, "
      "{'[Person,LINK,Person]':'r.cost <= $limit'});",
      R"({"limit":1})");
  Query("MATCH (n:Person) RETURN id(n) ORDER BY n.id;");
  struct CountingColumn : neug::LongColumn {
    mutable size_t reads = 0;
    neug::Value get_any(size_t i) const override {
      ++reads;
      return neug::Value::CreateValue<int64_t>(i + 1);
    }
  };
  auto graph = db->impl->graph().Clone();
  const auto person = graph->schema().get_vertex_label_id("Person");
  const auto link = graph->schema().get_edge_label_id("LINK");
  auto* table = graph->get_edge_table(person, person, link).table();
  auto column = std::make_unique<CountingColumn>();
  auto* cost = column.get();
  table->SetColumn(table->get_column_id_by_name("cost"), std::move(column));
  ScopedGraphView view(db, *graph);
  struct ReadState {
    int64_t a, b;
    size_t expected;
  } state{Integer(Cell()), Integer(Cell(1)), 1};
  auto read = [](const neug_graph_view* g, void* data, neug_error**) {
    const auto& state = *static_cast<ReadState*>(data);
    for (int i = 0; i < 3; ++i) {
      Walk out(state.a, NEUG_OUTGOING), in(state.b, NEUG_INCOMING);
      out.Check(g);
      in.Check(g);
      EXPECT_EQ(out.nodes, (std::vector<int64_t>{state.a, state.b}));
      EXPECT_EQ(out.neighbors, std::vector<int64_t>(state.expected, state.b));
      EXPECT_EQ(in.neighbors, std::vector<int64_t>(state.expected, state.a));
    }
    return static_cast<neug_status>(NEUG_OK);
  };
  C_OK(neug_connection_read_graph(connection, S("links"), S(R"({"limit":1})"),
                                  {}, read, &state, &error));
  // Two parallel records in each direction, each evaluated on the first
  // scan and when populating the cache. Later cursors reuse both results.
  EXPECT_EQ(cost->reads, 8u);
  state.expected = 2;
  cost->reads = 0;
  C_OK(neug_connection_read_graph(connection, S("links"), S(R"({"limit":2})"),
                                  {}, read, &state, &error));
  EXPECT_EQ(cost->reads, 8u);
}

TEST_F(CApiTest, GraphReadRepeatedEdgeFiltersAcrossGapsAndWordBoundaries) {
  Contacts();
  // Separate statements make physical order independent of how a single
  // CREATE with several parallel edges is planned.
  for (int i = 1; i <= 160; ++i) {
    Query(
        "MATCH (a:Person {id:1}), (b:Person {id:2}) "
        "CREATE (a)-[:KNOWS {since:$value}]->(b)",
        ("{\"value\":" + std::to_string(i) + "}").c_str());
  }
  Query("MATCH ()-[e:KNOWS]->() WHERE e.since=146 DELETE e");
  Query(
      "CALL project_graph('recent', ['Person'], "
      "{'[Person,KNOWS,Person]':'r.since >= $year'})",
      R"({"year":1})");
  Query("MATCH (p:Person) RETURN id(p) ORDER BY p.id");
  struct State {
    int64_t source, target;
    std::vector<int64_t> expected;
    int year = 0;
    void Check(const neug_graph_view* g, uint8_t dir) {
      const int64_t root = dir == NEUG_OUTGOING ? source : target;
      neug_edge_cursor partial{};
      neug_error* error = nullptr;
      for (int pass = 0; pass < 2; ++pass) {
        C_OK(neug_graph_edges(g, root, dir, &partial, &error));
        neug_graph_edge edge{};
        uint8_t present;
        C_OK(neug_graph_edges_next(&partial, &edge, &present, &error));
        ASSERT_TRUE(present);
        EXPECT_EQ(edge.weight, expected.front());
      }
      // The prefix is now known, but the rest of the row is not. Walk checks
      // scalar, neighbor and weighted cursors against one another.
      for (int pass = 0; pass < 2; ++pass) {
        Walk walk(root, dir);
        walk.Check(g);
        EXPECT_FALSE(walk.complete);
        EXPECT_EQ(walk.bundled_weights, expected);
        if (year == 60)
          EXPECT_EQ(walk.runs, (std::vector<size_t>{1, 86, 14}));
      }
      // A suspended cursor must survive other scans filling the same pages.
      auto copy = partial;
      for (size_t i = 1; i < expected.size(); ++i) {
        neug_graph_edge edge{};
        uint8_t present;
        C_OK(neug_graph_edges_next(&copy, &edge, &present, &error));
        ASSERT_TRUE(present);
        EXPECT_EQ(edge.weight, expected[i]);
      }
    }
  } state{Integer(Cell()), Integer(Cell(1)), {}};
  auto read = [](const neug_graph_view* g, void* data, neug_error**) {
    auto& state = *static_cast<State*>(data);
    state.Check(g, NEUG_OUTGOING);
    state.Check(g, NEUG_INCOMING);
    return static_cast<neug_status>(NEUG_OK);
  };
  // A run starting at 60 crosses a word boundary. With 2024 the next
  // entire word is rejected, followed by a gap in the final word.
  for (int year : {1, 60, 72, 2024}) {
    state.year = year;
    state.expected = {2024};
    for (int i = year; i <= 160; ++i) {
      if (i != 146)
        state.expected.push_back(i);
    }
    const std::string params = "{\"year\":" + std::to_string(year) + "}";
    C_OK(neug_connection_read_graph(connection, S("recent"), S(params),
                                    S("since"), read, &state, &error));
  }
}

// Keep the allocator backing the writer's new CSR buffers alive until the
// database has closed. Only the WAL sink is stubbed.
class GraphInsertTest : public CApiTest {
 protected:
  struct Link {
    int64_t from, to, since;
  };

  void Insert(const std::vector<Link>& links) {
    neug::DummyWalWriter wal;
    auto& vm = db->impl->GetVersionManagerForTest();
    neug::MvccInsertTransaction tx(
        neug::SnapshotGuard(db->impl->graph_snapshot_store()), alloc, wal, vm,
        vm.acquire_insert_timestamp());
    const auto& schema = db->impl->graph().schema();
    auto v = schema.get_vertex_label_id("Person");
    auto e = schema.get_edge_label_id("KNOWS");
    for (const auto& link : links) {
      neug::vid_t src, dst;
      ASSERT_TRUE(tx.GetVertexIndex(v, neug::Value::INT64(link.from), src));
      ASSERT_TRUE(tx.GetVertexIndex(v, neug::Value::INT64(link.to), dst));
      const void* prop = nullptr;
      ASSERT_TRUE(
          tx.AddEdge(v, src, v, dst, e, {neug::Value::INT64(link.since)}, prop)
              .ok());
    }
    ASSERT_TRUE(tx.Commit());
  }

  template <class F>
  void Read(F fn) {
    auto read = [](const neug_graph_view* graph, void* data, neug_error**) {
      (*static_cast<F*>(data))(graph);
      return static_cast<neug_status>(NEUG_OK);
    };
    C_OK(neug_connection_read_graph(connection, S("pick"), {}, S("since"), read,
                                    &fn, &error));
  }

 private:
  neug::Allocator alloc{neug::MemoryLevel::kInMemory, ""};
};

TEST_F(GraphInsertTest, CachedEdgeSpansSurviveConcurrentCommit) {
  Contacts();
  Query(
      "CALL project_graph('pick', ['Person'], "
      "{'[Person,KNOWS,Person]':'r.since > 0'})");
  Query("MATCH (p:Person {id:1}) RETURN id(p)");
  const auto src = Integer(Cell());
  std::vector<int64_t> expected{2024};  // Contacts creates the first edge.
  std::vector<Link> initial, added;
  for (int i = 1; i <= 136; ++i) {
    initial.push_back({1, 2, i % 2 ? -i : i});
    if (i % 2 == 0)
      expected.push_back(i);
  }
  ASSERT_NO_FATAL_FAILURE(Insert(initial));
  for (int i = 0; i < 130; ++i)
    added.push_back({1, 2, 3000 + i});

  auto check = [&](const neug_graph_view* graph) {
    Walk walk(src, NEUG_OUTGOING);
    walk.Check(graph);
    EXPECT_EQ(walk.bundled_weights, expected);
  };
  Read([&](const neug_graph_view* graph) {
    // Walk scans the row with separate cursors, filling the predicate cache.
    ASSERT_NO_FATAL_FAILURE(check(graph));
    neug_edge_cursor cursor{};
    C_OK(neug_graph_edges(graph, src, NEUG_OUTGOING, &cursor, &error));
    // Every other edge is rejected, so each span contains one distinct
    // weight. Pause mid-word and resume the same cursor after publication.
    neug_edge_span span{};
    for (size_t i = 0; i < expected.size(); ++i) {
      if (i == expected.size() / 2) {
        std::thread writer([&] { Insert(added); });
        writer.join();
        ASSERT_FALSE(HasFatalFailure());
      }
      C_OK(neug_graph_edges_next_span(&cursor, &span, &error));
      ASSERT_EQ(span.neighbors.count, 1u);
      ASSERT_EQ(span.weight_type, NEUG_TYPE_INT64);
      ASSERT_NE(span.weights, nullptr);
      int64_t weight;
      std::memcpy(&weight, span.weights, sizeof(weight));
      EXPECT_EQ(weight, expected[i]) << "edge " << i;
    }
    C_OK(neug_graph_edges_next_span(&cursor, &span, &error));
    EXPECT_EQ(span.neighbors.count, 0u);
    check(graph);
  });
  ASSERT_FALSE(HasFatalFailure());
  for (const auto& link : added)
    expected.push_back(link.since);
  Read(check);
}

TEST_F(CApiTest, GraphReadInterleavesCachedEdgePredicatesAndCursors) {
  Contacts();
  Query("CREATE REL TABLE LINK(FROM Person TO Person, cost INT32)");
  for (int cost : {1, 2, 0, 3, 0, 4}) {
    const auto query =
        "MATCH (a:Person {id:1}), (b:Person {id:2}) "
        "CREATE (a)-[:LINK {cost:" +
        std::to_string(cost) + "}]->(b)";
    Query(query.c_str());
  }
  Query(
      "CALL project_graph('links', ['Person'], "
      "{'[Person,LINK,Person]':'r.cost > 0'})");
  Query("MATCH (a:Person {id:1}) RETURN id(a)");
  struct State {
    int64_t source;
    void Check(const neug_graph_view* g) {
      neug_error* error = nullptr;
      for (int pass = 0; pass < 4; ++pass) {
        neug_edge_cursor cur{};
        C_OK(neug_graph_edges(g, source, NEUG_OUTGOING, &cur, &error));
        neug_graph_edge edge{};
        uint8_t present;
        C_OK(neug_graph_edges_next(&cur, &edge, &present, &error));
        ASSERT_TRUE(present);
        EXPECT_EQ(edge.weight, 1);
        auto copy = cur;
        neug_neighbor_span span{};
        C_OK(neug_graph_neighbors_next_span(&cur, &span, &error));
        EXPECT_EQ(span.count, 1u);
        neug_edge_span weighted{};
        C_OK(neug_graph_edges_next_span(&cur, &weighted, &error));
        ASSERT_EQ(weighted.neighbors.count, 1u);
        ASSERT_EQ(weighted.weight_type, NEUG_TYPE_INT32);
        ASSERT_NE(weighted.weights, nullptr);
        int32_t cost;
        std::memcpy(&cost, weighted.weights, sizeof(cost));
        EXPECT_EQ(cost, 3);
        C_OK(neug_graph_edges_next(&cur, &edge, &present, &error));
        ASSERT_TRUE(present);
        EXPECT_EQ(edge.weight, 4);
        C_OK(neug_graph_edges_next(&cur, &edge, &present, &error));
        EXPECT_FALSE(present);
        C_OK(neug_graph_edges_next(&copy, &edge, &present, &error));
        ASSERT_TRUE(present);
        EXPECT_EQ(edge.weight, 2);
      }
    }
  } state{Integer(Cell())};
  auto read = [](const neug_graph_view* g, void* data, neug_error**) {
    static_cast<State*>(data)->Check(g);
    return static_cast<neug_status>(NEUG_OK);
  };
  C_OK(neug_connection_read_graph(connection, S("links"), {}, S("cost"), read,
                                  &state, &error));
}

TEST_F(CApiTest, GraphReadRepeatedFilteredNeighborsInBothDirections) {
  Contacts();
  Query("CREATE (:Person {id:3, name:'Chris', age:17})");
  Query("CREATE REL TABLE LINK(FROM Person TO Person, cost INT64)");
  // Interleave accepted and rejected endpoints across two bitmap words.
  for (int i = 1; i <= 130; ++i) {
    Query(
        "MATCH (a:Person {id:1}), (b:Person {id:$other}) "
        "CREATE (a)-[:LINK {cost:$cost}]->(b), "
        "(b)-[:LINK {cost:$cost}]->(a)",
        ("{\"other\":" + std::to_string(i % 3 == 0 ? 3 : 2) +
         ",\"cost\":" + std::to_string(i) + "}")
            .c_str());
  }
  Query("MATCH ()-[e:LINK]->() WHERE e.cost = 100 DELETE e");
  Query(
      "CALL project_graph('both', {'Person':'n.age >= $age'}, "
      "{'[Person,LINK,Person]':'r.cost >= $minimum'})",
      R"({"age":18,"minimum":4})");
  Query(
      "CALL project_graph('vertices', {'Person':'n.age >= $age'}, "
      "['[Person,LINK,Person]'])",
      R"({"age":18})");
  Query("MATCH (p:Person) RETURN id(p) ORDER BY p.id");
  struct State {
    int64_t root, adult, child;
    std::vector<int64_t> endpoints, weights;
    void Check(const neug_graph_view* g) {
      for (int pass = 0; pass < 3; ++pass) {
        for (auto dir : {NEUG_OUTGOING, NEUG_INCOMING}) {
          Walk walk(root, dir);
          walk.Check(g);
          EXPECT_EQ(walk.neighbors, endpoints);
          EXPECT_EQ(walk.bundled_weights, weights);
          EXPECT_FALSE(walk.complete);
        }
      }
    }
  } state{Integer(Cell()), Integer(Cell(1)), Integer(Cell(2)), {}, {}};
  auto read = [](const neug_graph_view* g, void* data, neug_error**) {
    static_cast<State*>(data)->Check(g);
    return static_cast<neug_status>(NEUG_OK);
  };
  for (int age : {18, 17}) {
    for (int minimum : {1, 4, 70}) {
      state.endpoints.clear();
      state.weights.clear();
      for (int i = minimum; i <= 130; ++i) {
        if (i == 100 || (i % 3 == 0 && age > 17))
          continue;
        state.endpoints.push_back(i % 3 == 0 ? state.child : state.adult);
        state.weights.push_back(i);
      }
      auto params = "{\"age\":" + std::to_string(age);
      if (minimum > 1)
        params += ",\"minimum\":" + std::to_string(minimum);
      params += "}";
      C_OK(neug_connection_read_graph(
          connection, S(minimum == 1 ? "vertices" : "both"), S(params),
          S("cost"), read, &state, &error));
    }
  }
}

struct GraphReadEndpoint {
  static constexpr const char* name = "GRAPH_READ_ENDPOINT";
  static inline bool enabled = true;
  static neug::function::function_set getFunctionSet() {
    using neug::DataTypeId;
    neug::function::function_set functions;
    functions.emplace_back(std::make_unique<neug::function::NeugScalarFunction>(
        name, std::vector<DataTypeId>{DataTypeId::kInt64}, DataTypeId::kBoolean,
        [](const std::vector<neug::Value>& args) {
          // Alice (the root) always matches. Bob can change between scans.
          return neug::Value::BOOLEAN(args.at(0).GetValue<int64_t>() == 25 ||
                                      enabled);
        }));
    return functions;
  }
};

TEST_F(CApiTest, GraphReadDoesNotFreezeVolatileEndpointInEdgeMask) {
  Contacts();
  {
    auto scope = db->impl->extension_manager().EnterScope();
    neug::extension::ExtensionAPI::registerFunction<GraphReadEndpoint>(
        neug::catalog::CatalogEntryType::SCALAR_FUNCTION_ENTRY);
  }
  Query(
      "CALL project_graph('live', "
      "{'Person':'GRAPH_READ_ENDPOINT(n.age)'}, "
      "{'[Person,KNOWS,Person]':'r.since > 2000'})");
  Query("MATCH (p:Person {id:1}) RETURN id(p)");
  struct State {
    int64_t root;
    void Check(const neug_graph_view* g) {
      for (bool enabled : {true, true, true, false, true, false}) {
        GraphReadEndpoint::enabled = enabled;
        Walk walk(root, NEUG_OUTGOING);
        walk.Check(g);
        EXPECT_EQ(walk.neighbors.size(), enabled ? 1u : 0u);
      }
      GraphReadEndpoint::enabled = true;
    }
  } state{Integer(Cell())};
  auto read = [](const neug_graph_view* g, void* data, neug_error**) {
    static_cast<State*>(data)->Check(g);
    return static_cast<neug_status>(NEUG_OK);
  };
  C_OK(neug_connection_read_graph(connection, S("live"), {}, S("since"), read,
                                  &state, &error));
}

TEST_F(CApiTest, GraphReadSharesVertexMembershipAcrossCursorRoles) {
  Contacts();
  Query(
      "CALL project_graph('people', {'Person':'n.age >= $age'}, "
      "{'[Person,KNOWS,Person]':''});",
      R"({"age":30})");
  Query("MATCH (n:Person) RETURN id(n) ORDER BY n.id;");
  struct State {
    int64_t alice, bob;
    bool include_alice;
  } state{Integer(Cell()), Integer(Cell(1)), false};
  auto read = [](const neug_graph_view* graph, void* data, neug_error** err) {
    const auto& s = *static_cast<State*>(data);
    // Visit Alice as a neighbor before any node scan, then as a root.
    neug_edge_cursor incoming{};
    auto status = neug_graph_edges(graph, s.bob, NEUG_INCOMING, &incoming, err);
    if (status != NEUG_OK)
      return status;
    neug_neighbor_span span{};
    status = neug_graph_neighbors_next_span(&incoming, &span, err);
    if (status != NEUG_OK)
      return status;
    EXPECT_EQ(span.count, s.include_alice ? 1u : 0u);
    neug_edge_cursor outgoing{};
    neug_edge_span row{};
    uint8_t complete = 0;
    EXPECT_EQ(neug_graph_open_row(graph, s.alice, NEUG_OUTGOING, &row,
                                  &outgoing, &complete, nullptr),
              s.include_alice ? NEUG_OK : NEUG_ERROR_INDEX);
    Walk walk(s.bob, NEUG_INCOMING);
    walk.Check(graph);
    if (s.include_alice) {
      EXPECT_EQ(walk.nodes, (std::vector<int64_t>{s.alice, s.bob}));
      EXPECT_EQ(walk.neighbors, (std::vector<int64_t>{s.alice}));
    } else {
      EXPECT_EQ(walk.nodes, (std::vector<int64_t>{s.bob}));
      EXPECT_TRUE(walk.neighbors.empty());
    }
    return status;
  };
  C_OK(neug_connection_read_graph(connection, S("people"), S(R"({"age":30})"),
                                  {}, read, &state, &error));
  state.include_alice = true;
  C_OK(neug_connection_read_graph(connection, S("people"), S(R"({"age":25})"),
                                  {}, read, &state, &error));
}

TEST_F(CApiTest, GraphReadHandlesMultipleLabelsAndNewCommits) {
  Contacts();
  Query("CREATE NODE TABLE Doc(id INT64, PRIMARY KEY(id));");
  Query("CREATE REL TABLE WROTE(FROM Person TO Doc);");
  Query("CREATE (:Doc {id:1});");
  Query(
      "CALL project_graph('docs', ['Person','Doc'], "
      "{'[Person,WROTE,Doc]':''});");
  Query("MATCH (a:Person {id:1}), (d:Doc) RETURN id(a),id(d);");
  auto a = Integer(Cell()), d = Integer(Cell(0, 1));
  ASSERT_NE(a, d);
  Walk empty(a, NEUG_OUTGOING);
  C_OK(neug_connection_read_graph(connection, S("docs"), {}, {}, Walk::Read,
                                  &empty, &error));
  EXPECT_EQ(empty.nodes.size(), 3u);
  EXPECT_TRUE(empty.edges.empty());
  EXPECT_TRUE(empty.complete);
  Query(
      "MATCH (a:Person {id:1}), (d:Doc) CREATE (a)-[:WROTE]->(d), "
      "(a)-[:WROTE]->(d);");
  Walk out(a, NEUG_OUTGOING);
  C_OK(neug_connection_read_graph(connection, S("docs"), {}, {}, Walk::Read,
                                  &out, &error));
  EXPECT_EQ(out.neighbors, (std::vector<int64_t>{d, d}));
  EXPECT_EQ(out.runs, (std::vector<size_t>{2}));
  EXPECT_TRUE(out.complete);
  Walk in(d, NEUG_INCOMING);
  C_OK(neug_connection_read_graph(connection, S("docs"), {}, {}, Walk::Read,
                                  &in, &error));
  EXPECT_EQ(in.neighbors, (std::vector<int64_t>{a, a}));
  EXPECT_TRUE(in.complete);

  // A property cast uses the extension path and is conservatively treated
  // as volatile. Reusing a complete row would bypass the root predicate.
  Query(
      "CALL project_graph('writers', {'Person':\"CAST(n.age, 'DOUBLE') > 0.0\","
      "'Doc':''}, "
      "{'[Person,WROTE,Doc]':''});");
  Walk filtered(a, NEUG_OUTGOING);
  C_OK(neug_connection_read_graph(connection, S("writers"), {}, {}, Walk::Read,
                                  &filtered, &error));
  EXPECT_FALSE(filtered.complete);
  EXPECT_EQ(filtered.neighbors, out.neighbors);
  Walk isolated(a, NEUG_INCOMING);
  C_OK(neug_connection_read_graph(connection, S("writers"), {}, {}, Walk::Read,
                                  &isolated, &error));
  EXPECT_FALSE(isolated.complete);
  EXPECT_TRUE(isolated.neighbors.empty());
}

TEST_F(CApiTest, GraphReadResumesPartiallyEvaluatedVertexMasks) {
  Contacts();
  for (int base = 3; base < 147; base += 16) {
    std::string insert = "CREATE ";
    for (int i = base; i < base + 16; ++i) {
      if (i != base)
        insert += ", ";
      insert += "(:Person {id:" + std::to_string(i) + ", age:10})";
    }
    Query(insert.c_str());
  }
  Query("CREATE (:Person {id:151, age:40});");
  Query(
      "CALL project_graph('adults', {'Person':'n.age >= 18'}, "
      "{'[Person,KNOWS,Person]':''});");
  Query("MATCH (n:Person) WHERE n.age >= 18 RETURN id(n) ORDER BY n.id;");
  std::vector<int64_t> expected{Integer(Cell()), Integer(Cell(1)),
                                Integer(Cell(2))};
  auto read = [](const neug_graph_view* g, void* data, neug_error** err) {
    auto& ids = *static_cast<std::vector<int64_t>*>(data);
    neug_node_cursor cursor{};
    auto status = neug_graph_nodes(g, &cursor, err);
    if (status != NEUG_OK)
      return status;
    int64_t node;
    uint8_t present;
    status = neug_graph_nodes_next(&cursor, &node, &present, err);
    if (status != NEUG_OK)
      return status;
    EXPECT_EQ(node, ids.front());
    for (int i = 0; i < 3; ++i) {
      Walk walk(ids.front(), NEUG_OUTGOING);
      walk.Check(g);
      EXPECT_EQ(walk.nodes, ids);
    }
    status = neug_graph_nodes_next(&cursor, &node, &present, err);
    if (status == NEUG_OK) {
      EXPECT_EQ(present, 1);
      EXPECT_EQ(node, ids[1]);
    }
    return status;
  };
  C_OK(neug_connection_read_graph(connection, S("adults"), {}, {}, read,
                                  &expected, &error));
  Query("MATCH (n:Person {id:2}) SET n.age = 12;");
  expected.erase(expected.begin() + 1);
  C_OK(neug_connection_read_graph(connection, S("adults"), {}, {}, read,
                                  &expected, &error));
}

TEST_F(CApiTest, GraphReadReturnsCompleteNativeWeightRows) {
  Contacts();
  Query(
      "MATCH (a:Person {id:1}), (b:Person {id:2}) "
      "CREATE (a)-[:KNOWS {since:9007199254740993}]->(b);");
  Query(
      "CALL project_graph('links', ['Person'], {'[Person,KNOWS,Person]':''});");
  Query("MATCH (n:Person) RETURN id(n) ORDER BY n.id;");
  Walk rows[] = {{Integer(Cell()), NEUG_OUTGOING},
                 {Integer(Cell(1)), NEUG_INCOMING}};
  auto read = [](const neug_graph_view* graph, void* data,
                 neug_error**) -> neug_status {
    auto* walks = static_cast<Walk*>(data);
    walks[0].Check(graph, &walks[1]);
    return NEUG_OK;
  };
  C_OK(neug_connection_read_graph(connection, S("links"), {}, S("since"), read,
                                  rows, &error));
  // The second weight cannot round-trip through double.
  const std::vector<int64_t> exact{2024, 9007199254740993LL};
  for (const auto& row : rows) {
    EXPECT_EQ(row.complete, 1);
    EXPECT_EQ(row.bundled_runs, 1u);
    EXPECT_EQ(row.bundled_weights, exact);
  }
}

TEST_F(CApiTest, GraphReadReopensRowsAfterGrowthAndDeletion) {
  Contacts();
  Query(
      "CALL project_graph('links', ['Person'], {'[Person,KNOWS,Person]':''});");
  Query("MATCH (n:Person {id:1}) RETURN id(n);");
  const auto root = Integer(Cell());
  auto check = [&](size_t expected) {
    Walk walk(root, NEUG_OUTGOING);
    C_OK(neug_connection_read_graph(connection, S("links"), {}, S("since"),
                                    Walk::Read, &walk, &error));
    Query("MATCH (:Person {id:1})-[r:KNOWS]->(:Person) RETURN count(r);");
    EXPECT_EQ(Integer(Cell()), static_cast<int64_t>(expected));
    EXPECT_EQ(walk.neighbors.size(), expected);
    EXPECT_EQ(walk.bundled_weights.size(), expected);
    if (walk.runs.size() > 1) {
      EXPECT_FALSE(walk.complete);
    }
    if (expected > 1) {
      EXPECT_LT(walk.bundled_runs, expected);
    }
  };
  check(1);
  for (int base = 0; base < 256; base += 32) {
    std::string insert = "MATCH (a:Person {id:1}), (b:Person {id:2}) CREATE ";
    for (int i = 1; i <= 32; ++i) {
      if (i > 1)
        insert += ", ";
      insert += "(a)-[:KNOWS {since:" + std::to_string(base + i) + "}]->(b)";
    }
    Query(insert.c_str());
  }
  check(257);
  Query(
      "MATCH (:Person)-[r:KNOWS]->(:Person) "
      "WHERE r.since >= 65 AND r.since <= 192 DELETE r;");
  check(129);
}

TEST_F(CApiTest, GraphReadInterleavesNodeRangesAndSingleIdsAcrossHoles) {
  Contacts();
  Query("CREATE (:Person {id:3});");
  Query("CREATE (:Person {id:4});");
  Query("CREATE (:Person {id:5});");
  Query("MATCH (n:Person {id:3}) DELETE n;");
  Query(
      "CALL project_graph('links', ['Person'], {'[Person,KNOWS,Person]':''});");
  Query("MATCH (n:Person) RETURN id(n);");
  std::vector<int64_t> ids;
  for (size_t i = 0; i < 4; ++i)
    ids.push_back(Integer(Cell(i)));
  std::sort(ids.begin(), ids.end());
  auto read = [](const neug_graph_view* g, void* data, neug_error** err) {
    const auto& expected = *static_cast<std::vector<int64_t>*>(data);
    neug_node_cursor cursor{};
    auto status = neug_graph_nodes(g, &cursor, err);
    if (status != NEUG_OK)
      return status;
    size_t count = 0;
    int64_t first = 0;
    status = neug_graph_nodes_next_range(&cursor, &first, &count, err);
    if (status != NEUG_OK)
      return status;
    EXPECT_EQ(count, 2u);
    EXPECT_EQ(first, expected[0]);
    uint8_t present = 0;
    status = neug_graph_nodes_next(&cursor, &first, &present, err);
    if (status != NEUG_OK)
      return status;
    EXPECT_TRUE(present);
    EXPECT_EQ(first, expected[2]);
    status = neug_graph_nodes_next_range(&cursor, &first, &count, err);
    if (status != NEUG_OK)
      return status;
    EXPECT_EQ(count, 1u);
    EXPECT_EQ(first, expected[3]);
    status = neug_graph_nodes_next(&cursor, &first, &present, err);
    EXPECT_FALSE(present);
    return status;
  };
  C_OK(neug_connection_read_graph(connection, S("links"), {}, {}, read, &ids,
                                  &error));
}

TEST_F(CApiTest, GraphReadChecksWeightTypeBeforeCallbackAndNullOnRead) {
  Contacts();
  Query(
      "CREATE REL TABLE LINK(FROM Person TO Person, cost INT64, tag STRING);");
  Query(
      "MATCH (a:Person {id:1}), (b:Person {id:2}) "
      "CREATE (a)-[:LINK {cost:1, tag:'x'}]->(b), "
      "(a)-[:LINK {cost:2, tag:'y'}]->(b);");
  Query(
      "CALL project_graph('links', ['Person'], {'[Person,LINK,Person]':''});");
  Query("MATCH (n:Person {id:1}) RETURN id(n);");
  struct ReadState {
    int64_t root;
    bool called = false;
  } state{Integer(Cell())};
  EXPECT_EQ(neug_connection_read_graph(connection, S("links"), {}, S("tag"),
                                       UnexpectedRead, nullptr, &error),
            NEUG_ERROR_TYPE);
  ASSERT_NE(error, nullptr);
  neug_error_destroy(&error);

  struct NullWeightColumn : neug::LongColumn {
    neug::Value get_any(size_t index) const override {
      if (index == 0)
        return neug::Value::CreateValue<int64_t>(1);
      return neug::Value(neug::DataType::INT64);
    }
  };
  auto graph = db->impl->graph().Clone();
  const auto person = graph->schema().get_vertex_label_id("Person");
  const auto link = graph->schema().get_edge_label_id("LINK");
  auto* table = graph->get_edge_table(person, person, link).table();
  table->SetColumn(table->get_column_id_by_name("cost"),
                   std::make_unique<NullWeightColumn>());
  ScopedGraphView view(db, *graph);
  auto read = [](const neug_graph_view* g, void* data,
                 neug_error** err) -> neug_status {
    auto& state = *static_cast<ReadState*>(data);
    state.called = true;
    neug_edge_cursor cursor{};
    neug_edge_span span{};
    uint8_t complete = 1;
    auto status = neug_graph_open_row(g, state.root, NEUG_OUTGOING, &span,
                                      &cursor, &complete, err);
    EXPECT_FALSE(complete);
    EXPECT_EQ(span.neighbors.count, 0u);
    EXPECT_EQ(status, NEUG_OK);
    if (status != NEUG_OK)
      return status;
    status = neug_graph_edges_next_span(&cursor, &span, err);
    if (status != NEUG_OK)
      return status;
    EXPECT_EQ(span.neighbors.count, 1u);
    EXPECT_EQ(span.constant_weight, 1.0);
    EXPECT_EQ(span.weight_type, NEUG_TYPE_DOUBLE);
    // Reuse the same output. The failed read must clear every field and
    // leave the cursor on the NULL weight for a scalar retry.
    EXPECT_EQ(neug_graph_edges_next_span(&cursor, &span, nullptr),
              NEUG_ERROR_TYPE);
    EXPECT_EQ(span.neighbors.data, nullptr);
    EXPECT_EQ(span.neighbors.count, 0u);
    EXPECT_EQ(span.neighbors.stride, 0u);
    EXPECT_EQ(span.neighbors.id_prefix, 0u);
    EXPECT_EQ(span.weights, nullptr);
    EXPECT_EQ(span.constant_weight, 0.0);
    EXPECT_EQ(span.weight_type, NEUG_TYPE_NULL);
    EXPECT_EQ(span.relationship_type, 0u);
    neug_graph_edge edge{};
    uint8_t present = 1;
    status = neug_graph_edges_next(&cursor, &edge, &present, err);
    EXPECT_EQ(status, NEUG_ERROR_TYPE);
    EXPECT_EQ(present, 0);
    return status;
  };
  EXPECT_EQ(neug_connection_read_graph(connection, S("links"), {}, S("cost"),
                                       read, &state, &error),
            NEUG_ERROR_TYPE);
  EXPECT_TRUE(state.called);
  EXPECT_NE(error, nullptr);
}

TEST_F(CApiTest, GraphReadRequiresBothCsrDirections) {
  Contacts();
  Query("CREATE NODE TABLE Org(id INT64, PRIMARY KEY(id));");
  Query("MATCH (n:Person {id:1}) RETURN id(n);");
  const auto root = Integer(Cell());
  Query(
      "CALL project_graph('social', ['Person'], "
      "{'[Person,KNOWS,Person]':''});");
  auto graph = db->impl->graph().Clone();
  auto& schema = graph->mutable_schema();
  // CreateEdgeType installs a real EmptyCsr for the absent direction.
  auto addEdge = [&](const char* name, neug::EdgeStrategy out,
                     neug::EdgeStrategy in) {
    auto config = neug::CreateEdgeTypeParamBuilder()
                      .SrcLabel("Person")
                      .DstLabel("Org")
                      .EdgeLabel(name)
                      .OEEdgeStrategy(out)
                      .IEEdgeStrategy(in)
                      .Build();
    return graph->CreateEdgeType(config).ok();
  };
  using neug::EdgeStrategy;
  ASSERT_TRUE(
      addEdge("WORKS_AT", EdgeStrategy::kMultiple, EdgeStrategy::kNone));
  ASSERT_TRUE(addEdge("JOINS", EdgeStrategy::kNone, EdgeStrategy::kMultiple));
  ASSERT_TRUE(addEdge("KNOWS", EdgeStrategy::kMultiple, EdgeStrategy::kNone));

  auto project = [&](const char* name, const char* src, const char* rel,
                     const char* dst) {
    neug::ProjectedGraphEntry entry;
    entry.vertexInfos = {{"Person", ""}, {"Org", ""}};
    entry.edgeInfos = {{src, rel, dst, ""}};
    return schema.AddGraphEntry(name, entry).ok();
  };
  ASSERT_TRUE(project("out_only", "Person", "WORKS_AT", "Org"));
  ASSERT_TRUE(project("in_only", "Person", "JOINS", "Org"));
  // Ungrouped relationships resolve by name even when stored endpoints
  // differ. A name-triplet precheck would miss the absent CSR here.
  ASSERT_TRUE(project("reversed_out", "Org", "WORKS_AT", "Person"));
  ASSERT_TRUE(project("reversed_in", "Org", "JOINS", "Person"));
  ASSERT_TRUE(project("grouped", "Person", "KNOWS", "Org"));

  ScopedGraphView view(db, *graph);
  for (const auto* name :
       {"out_only", "in_only", "reversed_out", "reversed_in", "grouped"}) {
    SCOPED_TRACE(name);
    EXPECT_EQ(neug_connection_read_graph(connection, S(name), {}, {},
                                         UnexpectedRead, nullptr, &error),
              NEUG_ERROR_NOT_SUPPORTED)
        << Str(neug_error_message(error));
    ASSERT_NE(error, nullptr);
    EXPECT_EQ(Str(neug_error_message(error)),
              "Graph traversal requires both CSR directions");
    neug_error_destroy(&error);
  }
  // The other KNOWS child is bidirectional and must remain readable.
  Walk walk(root, NEUG_OUTGOING);
  C_OK(neug_connection_read_graph(connection, S("social"), {}, {}, Walk::Read,
                                  &walk, &error));
  EXPECT_EQ(walk.edges.size(), 1u);
}

TEST_F(CApiTest, GraphReadPropagatesCustomStatusAndReleasesConnection) {
  Contacts();
  Query(
      "CALL project_graph('social', ['Person'], "
      "{'[Person,KNOWS,Person]':''});");
  constexpr neug_status stopped = 12345;
  auto stop = [](const neug_graph_view*, void*, neug_error**) -> neug_status {
    return stopped;
  };
  EXPECT_EQ(neug_connection_read_graph(connection, S("social"), {}, {}, stop,
                                       nullptr, &error),
            stopped);
  EXPECT_GT(neug_error_message(error).size, 0u);
  neug_error_destroy(&error);
  Query("CREATE (:Person {id:3, name:'Chris', age:18});");
  Query("MATCH (n:Person) RETURN count(n);");
  EXPECT_EQ(Integer(Cell()), 3);
}

TEST_F(CApiTest, GraphReadRejectsInvalidInputsAndReentry) {
  Contacts();
  Query(
      "CALL project_graph('social', ['Person'], "
      "{'[Person,KNOWS,Person]':''});");
  auto never = UnexpectedRead;
  EXPECT_EQ(neug_connection_read_graph(connection, {nullptr, 1}, {}, {}, never,
                                       nullptr, nullptr),
            NEUG_ERROR_INVALID_ARGUMENT);
  EXPECT_EQ(neug_connection_read_graph(connection, {"social\0x", 8}, {}, {},
                                       never, nullptr, nullptr),
            NEUG_ERROR_INVALID_ARGUMENT);
  auto name = S("social");
  EXPECT_NE(neug_connection_read_graph(connection, S("missing"), {}, {}, never,
                                       nullptr, nullptr),
            NEUG_OK);
  EXPECT_EQ(neug_connection_read_graph(connection, name, {}, S("missing"),
                                       never, nullptr, nullptr),
            NEUG_ERROR_TYPE);
  EXPECT_EQ(neug_connection_read_graph(connection, name, S("[]"), {}, never,
                                       nullptr, nullptr),
            NEUG_ERROR_INVALID_ARGUMENT);
  EXPECT_EQ(neug_connection_read_graph(connection, name, {}, {}, nullptr,
                                       nullptr, nullptr),
            NEUG_ERROR_INVALID_ARGUMENT);
  C_OK(neug_connection_begin(connection, 1, &error));
  EXPECT_EQ(neug_connection_read_graph(connection, name, {}, {}, never, nullptr,
                                       nullptr),
            NEUG_ERROR_ILLEGAL_STATE);
  C_OK(neug_connection_rollback(connection, &error));

  auto fail = [](const neug_graph_view* graph, void* data,
                 neug_error** err) -> neug_status {
    auto* conn = static_cast<neug_connection*>(data);
    neug_result* result = nullptr;
    EXPECT_EQ(neug_query(conn, S("RETURN 1"), {}, &result, nullptr),
              NEUG_ERROR_ILLEGAL_STATE);
    EXPECT_EQ(neug_connection_destroy(&conn, nullptr),
              NEUG_ERROR_ILLEGAL_STATE);
    neug_edge_cursor cursor{};
    neug_neighbor_span span{};
    EXPECT_EQ(neug_graph_neighbors_next_span(&cursor, &span, nullptr),
              NEUG_ERROR_INVALID_ARGUMENT);
    neug_edge_span weighted{};
    EXPECT_EQ(neug_graph_edges_next_span(&cursor, &weighted, nullptr),
              NEUG_ERROR_INVALID_ARGUMENT);
    EXPECT_EQ(neug_graph_edges(graph, 0, 2, &cursor, nullptr),
              NEUG_ERROR_INVALID_ARGUMENT);
    neug_neighbor_window window{};
    window.tail_mask = 1;
    EXPECT_EQ(
        neug_graph_open_neighbor_window(graph, 0, 2, &window, &cursor, nullptr),
        NEUG_ERROR_INVALID_ARGUMENT);
    EXPECT_EQ(window.tail_mask, 0u);
    EXPECT_EQ(neug_graph_open_neighbor_window(graph, -1, NEUG_OUTGOING, &window,
                                              &cursor, nullptr),
              NEUG_ERROR_INDEX);
    EXPECT_EQ(neug_graph_neighbors_next_window(&cursor, &window, nullptr),
              NEUG_ERROR_INVALID_ARGUMENT);
    EXPECT_EQ(neug_graph_neighbors_next_window(nullptr, &window, nullptr),
              NEUG_ERROR_INVALID_ARGUMENT);
    uint8_t complete = 1;
    EXPECT_EQ(neug_graph_open_row(graph, 0, 2, &weighted, &cursor, &complete,
                                  nullptr),
              NEUG_ERROR_INVALID_ARGUMENT);
    EXPECT_FALSE(complete);
    EXPECT_EQ(neug_graph_open_row(graph, -1, NEUG_OUTGOING, &weighted, &cursor,
                                  &complete, nullptr),
              NEUG_ERROR_INDEX);
    int64_t first;
    size_t count;
    EXPECT_EQ(neug_graph_nodes_next_range(nullptr, &first, &count, nullptr),
              NEUG_ERROR_INVALID_ARGUMENT);
    return neug_graph_edges(graph, -1, NEUG_OUTGOING, &cursor, err);
  };
  EXPECT_EQ(neug_connection_read_graph(connection, name, {}, {}, fail,
                                       connection, &error),
            NEUG_ERROR_INDEX);
  EXPECT_NE(Str(neug_error_message(error)).find("projection"),
            std::string::npos);
  neug_error_destroy(&error);
  Query("CREATE (:Person {id:4, age:20, name:'Dan'});");
  C_OK(neug_db_close(db, &error));
  EXPECT_EQ(neug_connection_read_graph(connection, name, {}, {}, never, nullptr,
                                       nullptr),
            NEUG_ERROR_CONNECTION_CLOSED);
}

// Vertex filtering avoids edge-page alignment effects. Leave slot 63
// unselected so the run at 62 cannot continue across the word boundary.
// Both a scalar read on a copy and a refill must then start at slot 65.
TEST_F(CApiTest, GraphReadWindowAdvancesAcrossMaskedTail) {
  Contacts();
  Query("CREATE (:Person {id:3, name:'Chris', age:17})");
  for (int i = 1; i <= 66; ++i) {
    Query(
        "MATCH (a:Person {id:1}), (b:Person {id:$other}) "
        "CREATE (a)-[:KNOWS {since:$value}]->(b)",
        ("{\"other\":" + std::to_string(i == 62 || i == 65 ? 2 : 3) +
         ",\"value\":" + std::to_string(i) + "}")
            .c_str());
  }
  Query(
      "CALL project_graph('pick',{'Person':'n.age >= "
      "20'},['[Person,KNOWS,Person]'])");
  Query("MATCH (p:Person) RETURN id(p) ORDER BY p.id");
  int64_t ids[] = {Integer(Cell()), Integer(Cell(1))};
  auto read = [](const neug_graph_view* g, void* data, neug_error** err) {
    auto* ids = static_cast<int64_t*>(data);
    const auto dst = ids[1];
    CheckBorrowed(g, ids[0], NEUG_OUTGOING, {dst, dst, dst});
    neug_edge_cursor cursor{};
    neug_neighbor_window w{};
    auto status = neug_graph_open_neighbor_window(g, ids[0], NEUG_OUTGOING, &w,
                                                  &cursor, err);
    if (status != NEUG_OK)
      return status;
    EXPECT_EQ(w.state, NEUG_WINDOW_MORE);
    EXPECT_EQ(w.first.count, 1u);
    EXPECT_EQ(w.tail_mask, uint64_t{1} << 61);
    auto copy = cursor;
    neug_graph_edge edge{};
    uint8_t present;
    status = neug_graph_edges_next(&copy, &edge, &present, err);
    if (status != NEUG_OK)
      return status;
    EXPECT_TRUE(present);
    EXPECT_EQ(edge.weight, 65);
    status = neug_graph_neighbors_next_window(&cursor, &w, err);
    if (status != NEUG_OK)
      return status;
    EXPECT_EQ(w.first.count, 1u);
    EXPECT_EQ(w.tail_mask, 0u);
    EXPECT_EQ(w.state, NEUG_WINDOW_END);
    return status;
  };
  C_OK(neug_connection_read_graph(connection, S("pick"), {}, S("since"), read,
                                  ids, &error));
}

struct ParallelRow {
  int64_t src, dst;
  size_t count;
  uint8_t direction;

  void Check(const neug_graph_view* graph) const {
    auto start = direction == NEUG_INCOMING ? dst : src;
    auto other = direction == NEUG_INCOMING ? src : dst;
    // Check the first scan, the cache fill and a fully known row.
    for (int pass = 0; pass < 3; ++pass) {
      CheckBorrowed(graph, start, direction,
                    std::vector<int64_t>(count, other));
    }
  }

  static neug_status Read(const neug_graph_view* g, void* p, neug_error**) {
    static_cast<ParallelRow*>(p)->Check(g);
    return NEUG_OK;
  }
};
TEST_F(CApiTest, GraphReadWindowsRespectDeletionAndRollback) {
  Contacts();
  Query("MATCH (p:Person) RETURN id(p) ORDER BY p.id");
  ParallelRow state{Integer(Cell()), Integer(Cell(1)), 1, NEUG_OUTGOING};
  Query(
      "CALL project_graph('pick',{'Person':'n.age >= "
      "20'},{'[Person,KNOWS,Person]':'r.since >= 0'})");
  auto check = [&] {
    for (auto d : {NEUG_OUTGOING, NEUG_INCOMING}) {
      state.direction = d;
      C_OK(neug_connection_read_graph(connection, S("pick"), {}, S("since"),
                                      ParallelRow::Read, &state, &error));
    }
  };
  for (int i = 1; i <= 69; ++i) {
    const int w = (i % 4 == 1) ? -i : i;
    Query(("MATCH (a:Person {id:1}), (b:Person {id:2}) CREATE (a)-[:KNOWS "
           "{since:" +
           std::to_string(w) + "}]->(b)")
              .c_str());
    if (w >= 0)
      ++state.count;
    if (i == 9 || i == 62 || i == 63 || i == 64 || i == 69)
      check();
  }
  C_OK(neug_connection_begin(connection, 0, &error));
  Query("MATCH ()-[e:KNOWS]->() WHERE e.since=6 DELETE e");
  C_OK(neug_connection_rollback(connection, &error));
  check();
  Query("MATCH ()-[e:KNOWS]->() WHERE e.since=6 DELETE e");
  --state.count;
  check();
}
// The writer owns new CSR buffers. Keep the allocator alive through DB
// shutdown.
class WindowInsertTest : public CApiTest,
                         public ::testing::WithParamInterface<bool> {
 protected:
  neug::Allocator alloc{neug::MemoryLevel::kInMemory, ""};
};
TEST_P(WindowInsertTest, BorrowedWindowSurvivesConcurrentCommit) {
  Contacts();
  for (int i = 1; i <= 136; ++i) {
    auto cost = (!GetParam() && i % 2) ? -i : i;
    Query(("MATCH (a:Person {id:1}), (b:Person {id:2}) CREATE (a)-[:KNOWS "
           "{since:" +
           std::to_string(cost) + "}]->(b)")
              .c_str());
  }
  if (GetParam())
    Query(
        "CALL project_graph('pick',{'Person':'n.age >= "
        "20'},['[Person,KNOWS,Person]'])");
  else
    Query(
        "CALL project_graph('pick',{'Person':'n.age >= "
        "20'},{'[Person,KNOWS,Person]':'r.since >= 0'})");
  Query("MATCH (p:Person) RETURN id(p) ORDER BY p.id");
  struct Context {
    ParallelRow state;
    neug_database* db;
    neug::Allocator* alloc;
  };
  Context ctx{{Integer(Cell()), Integer(Cell(1)), GetParam() ? 137u : 69u,
               NEUG_OUTGOING},
              db,
              &alloc};
  auto read = [](const neug_graph_view* g, void* p, neug_error** err) {
    auto& c = *static_cast<Context*>(p);
    c.state.Check(g);
    neug_edge_cursor before{};
    neug_neighbor_window batch{};
    auto st = neug_graph_open_neighbor_window(g, c.state.src, NEUG_OUTGOING,
                                              &batch, &before, err);
    if (st != NEUG_OK)
      return st;
    // A page boundary can require a scalar refill. In either case hold
    // borrowed bytes and a live cursor across the commit.
    if (!batch.first.count && batch.state == NEUG_WINDOW_MORE) {
      st = neug_graph_neighbors_next_window(&before, &batch, err);
      if (st != NEUG_OK)
        return st;
    }
    EXPECT_GT(batch.first.count, 0u);
    EXPECT_NE(batch.state, NEUG_WINDOW_COMPLETE_ROW);
    // Real insert and version manager. Separate test-only WAL sink and
    // allocator.
    bool committed = false;
    std::thread writer([&] {
      neug::DummyWalWriter wal;
      auto& vm = c.db->impl->GetVersionManagerForTest();
      auto ts = vm.acquire_insert_timestamp();
      neug::MvccInsertTransaction tx(
          neug::SnapshotGuard(c.db->impl->graph_snapshot_store()), *c.alloc,
          wal, vm, ts);
      const void* prop = nullptr;
      const auto& schema = c.db->impl->graph().schema();
      auto v = schema.get_vertex_label_id("Person");
      auto e = schema.get_edge_label_id("KNOWS");
      neug::vid_t src, dst;
      ASSERT_TRUE(tx.GetVertexIndex(v, neug::Value::INT64(1), src));
      ASSERT_TRUE(tx.GetVertexIndex(v, neug::Value::INT64(2), dst));
      for (int i = 0; i < 130; ++i)
        ASSERT_TRUE(
            tx.AddEdge(v, src, v, dst, e, {neug::Value::INT64(2026)}, prop)
                .ok());
      committed = tx.Commit();
    });
    writer.join();
    EXPECT_TRUE(committed);
    size_t total = 0;
    for (size_t step = 0; step <= c.state.count + 1; ++step) {
      auto check = [&](size_t offset) {
        uint32_t id;
        std::memcpy(&id, batch.first.data + offset * batch.first.stride,
                    sizeof(id));
        EXPECT_EQ(static_cast<int64_t>(batch.first.id_prefix | id),
                  c.state.dst);
        ++total;
      };
      for (size_t j = 0; j < batch.first.count; ++j)
        check(j);
      for (auto bits = batch.tail_mask; bits; bits &= bits - 1)
        check(batch.first.count + std::countr_zero(bits));
      if (batch.state != NEUG_WINDOW_MORE)
        break;
      st = neug_graph_neighbors_next_window(&before, &batch, err);
      if (st != NEUG_OK)
        return st;
    }
    EXPECT_EQ(total, c.state.count);
    EXPECT_EQ(batch.state, NEUG_WINDOW_END);
    c.state.Check(g);
    return static_cast<neug_status>(NEUG_OK);
  };
  C_OK(neug_connection_read_graph(connection, S("pick"), {}, S("since"), read,
                                  &ctx, &error));
  ctx.state.count += 130;
  C_OK(neug_connection_read_graph(connection, S("pick"), {}, S("since"),
                                  ParallelRow::Read, &ctx.state, &error));
}
INSTANTIATE_TEST_SUITE_P(VertexFilters, WindowInsertTest, ::testing::Bool());

TEST_F(CApiTest, GraphReadWindowsAcrossWordBoundariesAndParameters) {
  Contacts();
  Query(
      "CALL project_graph('pick', ['Person'], "
      "{'[Person,KNOWS,Person]':'r.since >= $year'})",
      R"({"year":2020})");
  Query("MATCH (p:Person) RETURN id(p) ORDER BY p.id");
  ParallelRow state{Integer(Cell()), Integer(Cell(1)), 1, NEUG_OUTGOING};
  for (int i = 2; i <= 129; ++i) {
    Query(
        "MATCH (a:Person {id:1}), (b:Person {id:2}) CREATE (a)-[:KNOWS "
        "{since:2024}]->(b)");
    if (i != 63 && i != 64 && i != 65 && i != 128 && i != 129)
      continue;
    for (auto d : {NEUG_OUTGOING, NEUG_INCOMING}) {
      state.direction = d;
      for (auto year : {2024, 2025, 2023}) {
        state.count = year > 2024 ? 0 : i;
        const auto params =
            std::string("{\"year\":") + std::to_string(year) + "}";
        C_OK(neug_connection_read_graph(connection, S("pick"),
                                        S(params.c_str()), S("since"),
                                        ParallelRow::Read, &state, &error));
      }
    }
  }
}

struct ReadLazyEdge {
  static constexpr const char* name = "READ_LAZY_EDGE";
  static inline int calls = 0;
  static inline bool keep = false;
  static neug::function::function_set getFunctionSet() {
    using neug::DataTypeId;
    neug::function::function_set functions;
    functions.emplace_back(std::make_unique<neug::function::NeugScalarFunction>(
        name, std::vector<DataTypeId>{DataTypeId::kInt64}, DataTypeId::kBoolean,
        [](const std::vector<neug::Value>&) {
          ++calls;
          return neug::Value::BOOLEAN(keep);
        }));
    return functions;
  }
};

TEST_F(CApiTest, WindowOpenNeverRunsAnEdgeUdf) {
  Contacts();
  {
    auto scope = db->impl->extension_manager().EnterScope();
    neug::extension::ExtensionAPI::registerFunction<ReadLazyEdge>(
        neug::catalog::CatalogEntryType::SCALAR_FUNCTION_ENTRY);
  }
  Query(
      "CALL project_graph('toggle', ['Person'], "
      "{'[Person,KNOWS,Person]':'READ_LAZY_EDGE(r.since)'})");
  Query("MATCH (p:Person {id:1}) RETURN id(p)");
  int64_t id = Integer(Cell());
  auto read = [](const neug_graph_view* g, void* p, neug_error** err) {
    const auto root = *static_cast<int64_t*>(p);
    ReadLazyEdge::calls = 0;
    int n = 0;
    for (bool keep : {true, false, true, true, false}) {
      neug_edge_cursor c{};
      neug_neighbor_window b{};
      for (int i = 0; i < 2; ++i) {
        ReadLazyEdge::keep = !keep;
        auto result = neug_graph_open_neighbor_window(g, root, NEUG_OUTGOING,
                                                      &b, &c, err);
        if (result != NEUG_OK)
          return result;
        EXPECT_EQ(ReadLazyEdge::calls, n);
        EXPECT_EQ(b.first.count, 0u);
        EXPECT_EQ(b.state, NEUG_WINDOW_MORE);
      }
      ReadLazyEdge::keep = keep;
      auto result = neug_graph_neighbors_next_window(&c, &b, err);
      if (result != NEUG_OK)
        return result;
      EXPECT_EQ(ReadLazyEdge::calls, ++n);
      EXPECT_EQ(b.first.count, keep ? 1u : 0u);
      EXPECT_EQ(b.state, NEUG_WINDOW_END);
    }
    return static_cast<neug_status>(NEUG_OK);
  };
  C_OK(neug_connection_read_graph(connection, S("toggle"), {}, S("since"), read,
                                  &id, &error));
}
}  // namespace
