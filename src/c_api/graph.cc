/** Copyright 2026 Alibaba Group Holding Limited. Licensed under Apache-2.0. */
#include "c_api_internal.h"

#include <algorithm>
#include <array>
#include <cstring>
#include <optional>
#include <type_traits>
#include <vector>

#include "neug/common/types/graph_types.h"
#include "neug/compiler/planner/gopt_planner.h"
#include "neug/execution/execute/plan_parser.h"
#include "neug/execution/expression/predicates.h"
#include "neug/main/execution_slot.h"
#include "neug/storages/graph/graph_interface.h"

namespace neug::capi {

// The connection owns the execution slot. As in a GDS call, acquire one
// transaction for the whole algorithm, including projection binding.
class GraphRead {
 public:
  explicit GraphRead(neug_connection& connection) : connection_(connection) {
    connection_.reading_graph = true;
  }

  ~GraphRead() { connection_.reading_graph = false; }

  SnapshotReadTransaction Begin() const {
    return connection_.impl->execution_slot_->BeginSnapshotReadTransaction();
  }

 private:
  neug_connection& connection_;
};

// Multiple entries for one label or triplet are alternatives. A record
// matching multiple predicates must still be yielded just once.
struct Filter {
  bool all = false;
  std::vector<execution::GeneralPred> predicates;

  void Add(const ::common::Expression& expression, execution::VarType kind,
           const StorageReadInterface& storage,
           const execution::ParamsMap& params) {
    if (expression.operators().empty()) {
      all = true;
      return;
    }
    auto parsed = execution::parse_expression(expression, {}, kind);
    predicates.emplace_back(parsed->bind(&storage, params));
  }

  template <typename... Args>
  bool Matches(Args... args) const {
    return all || std::any_of(predicates.begin(), predicates.end(),
                              [&](const auto& pred) { return pred(args...); });
  }
};

struct Relation;
struct Nodes {
  label_t label;
  VertexSet vertices;
  Filter filter;
  std::vector<const Relation*> outgoing;
  std::vector<const Relation*> incoming;

  bool Contains(vid_t v) const {
    return vertices.valid(v) && filter.Matches(label, v);
  }
};

neug_type WeightType(DataTypeId type) {
  switch (type) {
  case DataTypeId::kInt32:
    return NEUG_TYPE_INT32;
  case DataTypeId::kUInt32:
    return NEUG_TYPE_UINT32;
  case DataTypeId::kInt64:
    return NEUG_TYPE_INT64;
  case DataTypeId::kUInt64:
    return NEUG_TYPE_UINT64;
  case DataTypeId::kFloat:
    return NEUG_TYPE_FLOAT;
  case DataTypeId::kDouble:
    return NEUG_TYPE_DOUBLE;
  default:
    throw Error(NEUG_ERROR_TYPE, "Expected a numeric edge weight");
  }
}

struct Relation {
  LabelTriplet triplet;
  const Nodes* source;
  const Nodes* target;
  CsrView outgoing;
  CsrView incoming;
  Filter filter;
  std::optional<EdgeDataAccessor> weight;
  neug_type weight_type;

  double Weight(const NbrIterator& it) const {
    if (!weight)
      return 1.0;
    const auto value = weight->get_data(it);
    Require(!value.IsNull(), "Edge weight is NULL", NEUG_ERROR_TYPE);
    switch (weight->data_type()) {
#define READ_WEIGHT(id, type) \
  case DataTypeId::id:        \
    return static_cast<double>(value.GetValue<type>());
      FOR_EACH_NUMERIC_DATA_TYPE(READ_WEIGHT)
#undef READ_WEIGHT
    default:
      throw Error(NEUG_ERROR_TYPE, "Expected a numeric edge weight");
    }
  }
};

}  // namespace neug::capi

using namespace neug;
using namespace neug::capi;

struct neug_graph_view {
  std::array<std::unique_ptr<Nodes>, 256> nodes;
  std::map<uint32_t, Relation> relations;

  neug_graph_view(const StorageReadInterface& storage, const Schema& schema,
                  const physical::Subgraph& projection,
                  const execution::ParamsMap& params,
                  const std::string& weight) {
    static_assert(sizeof(label_t) == 1);
    for (const auto& v : projection.vertex_entries()) {
      auto label = static_cast<label_t>(v.label_id());
      auto& node = nodes[label];
      if (!node) {
        node = std::make_unique<Nodes>(
            Nodes{label, storage.GetVertexSet(label), {}, {}, {}});
      }
      node->filter.Add(v.predicate(), execution::VarType::kVertex, storage,
                       params);
    }
    for (const auto& e : projection.edge_entries()) {
      LabelTriplet triplet(e.src_label_id(), e.dst_label_id(),
                           e.edge_label_id());
      auto src = triplet.src_label, dst = triplet.dst_label,
           rel = triplet.edge_label;
      auto key = generate_edge_label_id(src, dst, rel);
      auto found = relations.find(key);
      if (found == relations.end()) {
        auto table = schema.get_edge_schema(src, dst, rel);
        Require(table && nodes[src] && nodes[dst],
                "Invalid projection endpoints");
        std::optional<EdgeDataAccessor> accessor;
        if (!weight.empty()) {
          Require(table->has_property(weight),
                  "Edge weight property is missing", NEUG_ERROR_TYPE);
          accessor.emplace(storage.GetEdgeDataAccessor(src, dst, rel, weight));
        }
        found =
            relations
                .emplace(
                    key,
                    Relation{triplet,
                             nodes[src].get(),
                             nodes[dst].get(),
                             storage.GetGenericOutgoingGraphView(src, dst, rel),
                             storage.GetGenericIncomingGraphView(dst, src, rel),
                             {},
                             accessor,
                             accessor ? WeightType(accessor->data_type())
                                      : NEUG_TYPE_DOUBLE})
                .first;
        nodes[src]->outgoing.push_back(&found->second);
        nodes[dst]->incoming.push_back(&found->second);
      }
      found->second.filter.Add(e.predicate(), execution::VarType::kEdge,
                               storage, params);
    }
  }
};

namespace {

void CheckDirections(const EdgeSchema& edge) {
  Require(edge.oe_strategy != EdgeStrategy::kNone &&
              edge.ie_strategy != EdgeStrategy::kNone,
          "Graph traversal requires both CSR directions",
          NEUG_ERROR_NOT_SUPPORTED);
}

// Copy the cursor, never the row. The public C storage requires no C++
// construction, heap allocation or aliasing of a foreign struct.
struct EdgeCursor {
  const Nodes* root;
  vid_t id;
  bool incoming;
  size_t next;
  const Relation* relation;
  NbrIterator it;

  static EdgeCursor Load(const neug_edge_cursor* cursor) {
    static_assert(std::is_trivially_copyable_v<EdgeCursor>);
    static_assert(sizeof(EdgeCursor) <= sizeof(neug_edge_cursor));
    Require(cursor, "Edge cursor is NULL");
    EdgeCursor state;
    std::memcpy(&state, cursor, sizeof(state));
    Require(state.root, "Uninitialized edge cursor");
    return state;
  }

  void Save(neug_edge_cursor* cursor) const {
    std::memcpy(cursor, this, sizeof(*this));
  }

  const Nodes& Neighbors() const {
    return incoming ? *relation->source : *relation->target;
  }

  bool Matches() const {
    const vid_t neighbor = *it;
    return Neighbors().Contains(neighbor) &&
           relation->filter.Matches(relation->triplet, incoming ? neighbor : id,
                                    incoming ? id : neighbor,
                                    it.get_data_ptr());
  }

  bool Seek() {
    const auto& rules = incoming ? root->incoming : root->outgoing;
    for (;;) {
      while (it.cur != it.end) {
        if (Matches())
          return true;
        ++it;
      }
      if (next == rules.size())
        return false;
      relation = rules[next++];
      const auto& view = incoming ? relation->incoming : relation->outgoing;
      it = view.get_edges(id).begin();
    }
  }

  // Seek has already validated the first entry. NbrIterator can skip
  // tombstones and newer records. Stop at gaps, filters or row boundaries.
  neug_neighbor_span TakeRun(bool single = false) {
    static_assert(std::is_same_v<vid_t, uint32_t>);
    const auto* first = static_cast<const unsigned char*>(it.cur);
    const auto stride = static_cast<size_t>(it.cfg.stride);
    size_t count = 0;
    for (;;) {
      ++count;
      ++it;
      if (single || it.cur == it.end || it.cur != first + count * stride)
        break;
      if (!Matches()) {
        ++it;
        break;
      }
    }
    return {
        first, count, stride,
        static_cast<uint64_t>(encode_unique_vertex_id(Neighbors().label, 0))};
  }
};

}  // namespace

neug_status neug_connection_read_graph(neug_connection* connection,
                                       neug_string_view projection,
                                       neug_string_view parameters_json,
                                       neug_string_view weight_property,
                                       neug_graph_read_callback callback,
                                       void* user_data, neug_error** error) {
  neug_status result = NEUG_OK;
  const auto status = Guard(error, [&] {
    auto& impl = ConnectionImpl(connection);
    Require(!impl.HasActiveTransaction(),
            "Graph read requires an idle connection", NEUG_ERROR_ILLEGAL_STATE);
    Require(callback, "Graph callback is NULL");
    const auto name = Text(projection, false);
    Require(!name.empty(), "Projection name is empty");
    const auto weight = Text(weight_property, false);
    rapidjson::Document json(rapidjson::kObjectType);
    if (parameters_json.size) {
      ParseJson(json, parameters_json);
      Require(json.IsObject(), "Projection parameters must be a JSON object");
    }

    GraphRead read(*connection);
    auto tx = read.Begin();
    const auto& schema = tx.schema();
    auto entry = schema.GetGraphEntry(name);
    if (!entry)
      CheckStatus(entry.error());
    auto planner = std::dynamic_pointer_cast<GOptPlanner>(
        connection->database->GetPlanner());
    Require(planner != nullptr, "Graph reads require the GOpt planner",
            NEUG_ERROR_NOT_SUPPORTED);
    auto subgraph = planner->compileProjectedGraph(
        **entry, schema, tx.statistic(), CheckDirections);
    auto params = execution::parseJsonParameters(
        execution::PlanParser::parse_params_type(subgraph), json);
    if (!params)
      CheckStatus(params.error());
    {
      StorageReadInterface storage(tx.view(), tx.timestamp());
      const neug_graph_view graph(storage, schema, subgraph, *params, weight);
      result = callback(&graph, user_data, error);
    }
    if (result != NEUG_OK) {
      if (error && !*error)
        Report(result, "Graph read callback failed", error);
      return;
    }
    if (error && *error) {
      result = NEUG_ERROR_INVALID_ARGUMENT;
      return;
    }
    Require(tx.Commit(), "Graph read commit failed", NEUG_ERROR_TRANSACTION);
  });
  return status == NEUG_OK ? result : status;
}

neug_status neug_graph_nodes(const neug_graph_view* graph,
                             neug_node_cursor* output, neug_error** error) {
  return Guard(error, [&] {
    auto& cursor = Output(output);
    Require(graph, "Graph is NULL");
    cursor._graph = graph;
  });
}

neug_status neug_graph_nodes_next(neug_node_cursor* cursor, int64_t* output,
                                  uint8_t* has_value, neug_error** error) {
  return Guard(error, [&] {
    auto& value = Output(output);
    auto& present = Output(has_value);
    Require(cursor && cursor->_graph, "Invalid node cursor");
    const auto& nodes = cursor->_graph->nodes;
    while (cursor->_label < nodes.size()) {
      const auto& rule = nodes[cursor->_label];
      while (rule && cursor->_next < rule->vertices.size()) {
        const auto id = cursor->_next++;
        if (rule->Contains(id)) {
          value = encode_unique_vertex_id(rule->label, id);
          present = 1;
          return;
        }
      }
      ++cursor->_label;
      cursor->_next = 0;
    }
  });
}

neug_status neug_graph_edges(const neug_graph_view* graph, int64_t node,
                             uint8_t direction, neug_edge_cursor* output,
                             neug_error** error) {
  return Guard(error, [&] {
    auto& cursor = Output(output);
    Require(graph && direction <= NEUG_INCOMING, "Invalid graph or direction");
    const auto [label, id] = decode_unique_vertex_id(node);
    const auto& root = graph->nodes[label];
    Require(encode_unique_vertex_id(label, id) == node && root &&
                root->Contains(id),
            "Node is outside the projection", NEUG_ERROR_INDEX);
    EdgeCursor{root.get(), id, direction == NEUG_INCOMING, 0, nullptr, {}}.Save(
        &cursor);
  });
}

neug_status neug_graph_edges_next(neug_edge_cursor* cursor,
                                  neug_graph_edge* output, uint8_t* has_value,
                                  neug_error** error) {
  return Guard(error, [&] {
    auto& edge = Output(output);
    auto& present = Output(has_value);
    auto state = EdgeCursor::Load(cursor);
    if (state.Seek()) {
      const auto root = encode_unique_vertex_id(state.root->label, state.id);
      const auto other =
          encode_unique_vertex_id(state.Neighbors().label, *state.it);
      edge = {state.incoming ? other : root, state.incoming ? root : other,
              state.relation->triplet.edge_label,
              state.relation->Weight(state.it)};
      ++state.it;
      present = 1;
    }
    state.Save(cursor);
  });
}

neug_status neug_graph_neighbors_next_span(neug_edge_cursor* cursor,
                                           neug_neighbor_span* output,
                                           neug_error** error) {
  return Guard(error, [&] {
    auto& span = Output(output);
    auto state = EdgeCursor::Load(cursor);
    if (state.Seek())
      span = state.TakeRun();
    state.Save(cursor);
  });
}

neug_status neug_graph_edges_next_span(neug_edge_cursor* cursor,
                                       neug_edge_span* output,
                                       neug_error** error) {
  return Guard(error, [&] {
    auto& span = Output(output);
    auto state = EdgeCursor::Load(cursor);
    if (state.Seek()) {
      const auto& relation = *state.relation;
      span.relationship_type = relation.triplet.edge_label;
      if (relation.weight && relation.weight->is_bundled()) {
        span.weight_type = relation.weight_type;
        span.weights =
            static_cast<const unsigned char*>(state.it.get_data_ptr());
        span.neighbors = state.TakeRun();
      } else {
        // Detached column indices need not be contiguous. Resolve only this
        // entry so a later NULL cannot fail an earlier successful read.
        span.weight_type = NEUG_TYPE_DOUBLE;
        span.constant_weight = relation.Weight(state.it);
        span.neighbors = state.TakeRun(relation.weight.has_value());
      }
    }
    state.Save(cursor);
  });
}
