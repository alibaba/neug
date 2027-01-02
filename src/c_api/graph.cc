/** Copyright 2026 Alibaba Group Holding Limited. Licensed under Apache-2.0. */
#include "c_api_internal.h"

#include <algorithm>
#include <array>
#include <bit>
#include <cstring>
#include <limits>
#include <optional>
#include <string_view>
#include <type_traits>
#include <unordered_map>
#include <vector>

#include "neug/common/types/graph_types.h"
#include "neug/compiler/extension/extension_manager.h"
#include "neug/execution/execute/query_plan.h"
#include "neug/execution/expression/predicates.h"
#include "neug/main/execution_slot.h"
#include "neug/storages/graph/graph_interface.h"
#include "neug/utils/platform.h"

namespace neug::capi {

// The connection owns the execution slot. As in a GDS call, acquire one
// transaction for the whole algorithm, including projection binding.
class GraphRead {
 public:
  explicit GraphRead(neug_connection& connection) : connection_(connection) {
    connection_.reading_graph = true;
  }

  ~GraphRead() { connection_.reading_graph = false; }

  ExecutionSlot& slot() const { return *connection_.impl->execution_slot_; }

 private:
  neug_connection& connection_;
};

// Pages belong to one synchronous read. Cache only successful evaluations,
// including negative results. Never retain an edge, its payload or a cursor.
constexpr size_t kSlots = 16384;
using Mask = std::array<uint64_t, kSlots / 64>;

struct PredicatePage {
  Mask known{};
  Mask accepted{};

  std::optional<bool> Lookup(uintptr_t key) const {
    const auto word = key % kSlots / 64;
    const auto bit = uint64_t{1} << (key % 64);
    if (!(known[word] & bit))
      return std::nullopt;
    return (accepted[word] & bit) != 0;
  }

  void Store(uintptr_t key, bool result) {
    const auto word = key % kSlots / 64;
    const auto bit = uint64_t{1} << (key % 64);
    if (result)
      accepted[word] |= bit;
    known[word] |= bit;
  }
};

// Bound bitmap payload across all filters in the read. Fall back to direct
// evaluation when the budget is exhausted.
struct CacheBudget {
  size_t pages = (8 * 1024 * 1024) / sizeof(PredicatePage);
};

// Two sparse levels cover the u32 local ID space. Looking up a high ID
// must not allocate a directory proportional to that ID.
template <typename Page>
struct VertexPages {
  static constexpr size_t kFanout = 512;
  static_assert(uint64_t{kFanout} * kFanout * kSlots >
                std::numeric_limits<vid_t>::max());
  static_assert(sizeof(Page) == sizeof(PredicatePage));
  using Directory = std::array<std::unique_ptr<Page>, kFanout>;
  CacheBudget& budget;
  std::vector<std::unique_ptr<Directory>> directories;

  explicit VertexPages(CacheBudget& budget) : budget(budget) {}

  Page* Find(vid_t id) const {
    const auto index = id / kSlots;
    const auto group = index / kFanout;
    if (group >= directories.size() || !directories[group])
      return nullptr;
    return (*directories[group])[index % kFanout].get();
  }

  Page* Get(vid_t id) {
    const auto index = id / kSlots;
    const auto group = index / kFanout;
    if (group >= directories.size()) {
      if (!budget.pages)
        return nullptr;
      directories.resize(group + 1);
    }
    auto& directory = directories[group];
    if (!directory) {
      if (!budget.pages)
        return nullptr;
      directory = std::make_unique<Directory>();
    }
    auto& page = (*directory)[index % kFanout];
    if (!page && budget.pages) {
      page = std::make_unique<Page>();
      --budget.pages;
    }
    return page.get();
  }
};

struct EdgeCache {
  struct RowVisits {
    Mask outgoing{};
    Mask incoming{};
  };
  VertexPages<RowVisits> visited;
  std::unordered_map<uintptr_t, PredicatePage> pages;
  uintptr_t last_block = 0;
  PredicatePage* last = nullptr;

  explicit EdgeCache(CacheBudget& budget) : visited(budget) {}

  // Only memoize edges on a repeated row scan, so one-shot queries don't
  // allocate the more expensive edge masks.
  bool Repeated(vid_t id, bool incoming) {
    auto* page = visited.Get(id);
    if (!page)
      return false;
    auto& word = (incoming ? page->incoming : page->outgoing)[id % kSlots / 64];
    const auto bit = uint64_t{1} << (id % 64);
    const bool repeated = (word & bit) != 0;
    word |= bit;
    return repeated;
  }

  // Opening a cursor must not mark a row visited or allocate cache pages.
  bool CanProbe(vid_t id, bool incoming) const {
    const auto* page = last ? visited.Find(id) : nullptr;
    if (!page)
      return false;
    const auto& mask = incoming ? page->incoming : page->outgoing;
    return mask[id % kSlots / 64] & (uint64_t{1} << (id % 64));
  }

  PredicatePage* Resolve(uintptr_t block, bool create = true) {
    if (last && block == last_block)
      return last;
    auto found = pages.find(block);
    if (found == pages.end()) {
      if (!create || !visited.budget.pages)
        return nullptr;
      found = pages.try_emplace(block).first;
      --visited.budget.pages;
    }
    last_block = block;
    last = &found->second;
    return last;
  }

  // Each direction of a relation has one fixed layout. Adjacent records
  // map to adjacent bits even when the stride is not a power of two.
  static uintptr_t Key(const NbrIterator& it, bool incoming) {
    const auto slot = reinterpret_cast<uintptr_t>(it.cur) /
                      static_cast<size_t>(it.cfg.stride);
    // Every record holds at least a vid_t, leaving the high bit free.
    constexpr auto direction = uintptr_t{1}
                               << (std::numeric_limits<uintptr_t>::digits - 1);
    return incoming ? slot | direction : slot;
  }

  bool Window(const NbrIterator& it, bool incoming, size_t count,
              uint64_t& bits) {
    if (!last || !count || count > 64)
      return false;
    const auto key = Key(it, incoming);
    const auto block = key / kSlots;
    const auto offset = key % kSlots;
    if (offset + count > kSlots)
      return false;
    const auto* page = Resolve(block, false);
    if (!page)
      return false;
    const auto word = offset / 64;
    const auto shift = offset % 64;
    auto extract = [&](const Mask& mask) {
      uint64_t value = mask[word] >> shift;
      if (shift + count > 64)
        value |= mask[word + 1] << (64 - shift);
      return value;
    };
    const auto required = ~uint64_t{0} >> (64 - count);
    if ((extract(page->known) & required) != required)
      return false;
    bits = extract(page->accepted) & required;
    return true;
  }

  template <class Eval>
  bool Test(const NbrIterator& it, bool incoming, Eval eval) {
    // Every visible record remains borrowed for the callback, as for spans.
    // Parallel edges have distinct slots. Relocated rows use fresh keys.
    const auto key = Key(it, incoming);
    const auto block = key / kSlots;
    auto* page = Resolve(block);
    if (!page)
      return eval();
    if (auto hit = page->Lookup(key))
      return *hit;
    const bool result = eval();
    page->Store(key, result);
    return result;
  }
};

// Multiple entries for one label or triplet are alternatives. A record
// matching multiple predicates must still be yielded just once.
struct Filter {
  bool all = false;
  bool stable = true;
  std::vector<execution::GeneralPred> predicates;

  void Add(const ::common::Expression& expression, execution::VarType kind,
           const StorageReadInterface& storage,
           const execution::ParamsMap& params) {
    if (expression.operators().empty()) {
      all = true;
      return;
    }
    // Whitelist operators over snapshot data and fixed read parameters.
    // Scalar functions, UDFs and nested expressions can be volatile.
    for (const auto& op : expression.operators()) {
      switch (op.item_case()) {
      case ::common::ExprOpr::kVar:
      case ::common::ExprOpr::kConst:
      case ::common::ExprOpr::kParam:
      case ::common::ExprOpr::kLogical:
      case ::common::ExprOpr::kArith:
      case ::common::ExprOpr::kBrace:
        break;
      default:
        stable = false;
      }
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
  std::unique_ptr<VertexPages<PredicatePage>> cache;
  const uint64_t prefix =
      static_cast<uint64_t>(encode_unique_vertex_id(label, 0));

  // Skip only records with an already evaluated false predicate. Unknown
  // positions must still be visited in order, including after an early exit.
  size_t NextCandidate(vid_t v) const {
    if (!cache)
      return v;
    auto* page = cache->Find(v);
    if (!page)
      return v;
    const auto word = v % kSlots / 64;
    const auto rejected = page->known[word] & ~page->accepted[word];
    return size_t{v} + std::countr_one(rejected >> (v % 64));
  }

  bool Contains(vid_t v) const {
    // A vertex has the same projection membership when enumerated, used
    // as a row root, or encountered as the endpoint of any relation.
    return vertices.valid(v) && (filter.all || MatchesFilter(v));
  }

  NEUG_ALWAYS_INLINE bool MatchesFilter(vid_t v) const {
    auto* page = cache ? cache->Find(v) : nullptr;
    if (page) {
      if (auto hit = page->Lookup(v))
        return *hit;
    }
    return Evaluate(v, page);
  }

  bool Evaluate(vid_t v, PredicatePage* page) const {
    const bool result = filter.Matches(label, v);
    if (!page && cache)
      page = cache->Get(v);
    if (page)
      page->Store(v, result);
    return result;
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
  std::unique_ptr<EdgeCache> cache;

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
  CacheBudget budget;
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
            Nodes{label, storage.GetVertexSet(label), {}, {}, {}, {}});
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
                                      : NEUG_TYPE_DOUBLE,
                             {}})
                .first;
        nodes[src]->outgoing.push_back(&found->second);
        nodes[dst]->incoming.push_back(&found->second);
      }
      found->second.filter.Add(e.predicate(), execution::VarType::kEdge,
                               storage, params);
    }
    for (auto& node : nodes) {
      if (node && !node->filter.all && node->filter.stable)
        node->cache = std::make_unique<VertexPages<PredicatePage>>(budget);
    }
    for (auto& entry : relations) {
      auto& r = entry.second;
      if (!r.filter.all && r.filter.stable)
        r.cache = std::make_unique<EdgeCache>(budget);
    }
  }
};

namespace {

// Copy the cursor, never the row. The public C storage requires no C++
// construction, heap allocation or aliasing of a foreign struct.
struct EdgeCursor {
  const Nodes* root;
  vid_t id;
  bool incoming;
  enum class Mode : uint8_t { Direct, Cached, Batch };
  Mode mode = Mode::Direct;
  uint8_t remaining = 0;
  size_t next = 0;
  const Relation* relation = nullptr;
  NbrIterator it{};
  // Bit zero refers to it.cur. A zero mask has no pending matches.
  uint64_t selected = 0;

  // Keep the cursor in registers on the complete-row path. Only the
  // fallback needs to materialize it in the caller's storage.
  static NEUG_ALWAYS_INLINE EdgeCursor Open(const neug_graph_view* graph,
                                            int64_t node, uint8_t direction) {
    Require(graph && direction <= NEUG_INCOMING, "Invalid graph or direction");
    const auto [label, id] = decode_unique_vertex_id(node);
    const auto& root = graph->nodes[label];
    Require(root && (root->prefix | id) == static_cast<uint64_t>(node) &&
                root->Contains(id),
            "Node is outside the projection", NEUG_ERROR_INDEX);
    return {root.get(), id, direction == NEUG_INCOMING};
  }

  // Borrow only a physically contiguous sequence from the read snapshot.
  // Advancing the storage iterator skips invisible records, including holes
  // just after the last requested edge. The caller can fall back on any gap.
  static NEUG_ALWAYS_INLINE size_t ContiguousCount(NbrIterator probe,
                                                   const Nodes& other,
                                                   const void* end) {
    const auto stride = static_cast<size_t>(probe.cfg.stride);
    const auto* first = static_cast<const char*>(probe.cur);
    size_t count = 0;
    do {
      if (!other.vertices.valid(*probe))
        return 0;
      ++probe;
      ++count;
      if (probe.cur != first + count * stride)
        return 0;
    } while (probe.cur != end);
    return count;
  }

  // Never advance this cursor on a miss. A degree can include tombstones
  // and newer inserts even in a database reopened from a checkpoint.
  NEUG_ALWAYS_INLINE bool WholeRow(neug_edge_span& span) const {
    // Reopening a complete row must not require re-evaluating a volatile
    // root predicate, even for a label with no incident relations.
    if (!root->filter.all && !root->filter.stable)
      return false;
    const auto& rules = incoming ? root->incoming : root->outgoing;
    if (rules.empty())
      return true;
    if (rules.size() != 1)
      return false;
    const auto& rule = *rules.front();
    const auto& other = incoming ? *rule.source : *rule.target;
    if (!rule.filter.all || !other.filter.all ||
        (rule.weight && !rule.weight->is_bundled()))
      return false;
    const auto& view = incoming ? rule.incoming : rule.outgoing;
    const auto row = view.get_edges(id);
    if (row.empty())
      return true;
    auto current = row.begin();
    if (current.cur != row.start_ptr)
      return false;
    const auto* first = static_cast<const unsigned char*>(row.start_ptr);
    const auto stride = static_cast<size_t>(row.cfg.stride);
    const size_t count = ContiguousCount(current, other, current.end);
    if (!count)
      return false;
    span.neighbors = {first, count, stride, other.prefix};
    span.relationship_type = rule.triplet.edge_label;
    span.weight_type = rule.weight_type;
    if (rule.weight)
      span.weights = first + row.cfg.data_offset;
    else
      span.constant_weight = 1.0;
    return true;
  }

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

  NEUG_ALWAYS_INLINE bool Matches() const {
    const auto& other = Neighbors();
    const auto neighbor = *it;
    if (mode == Mode::Direct)
      return other.Contains(neighbor) &&
             (relation->filter.all || MatchesEdge(neighbor));
    return MatchesCached(other, neighbor);
  }

  bool MatchesEdge(vid_t neighbor) const {
    return relation->filter.Matches(relation->triplet, incoming ? neighbor : id,
                                    incoming ? id : neighbor,
                                    it.get_data_ptr());
  }

  bool MatchesCached(const Nodes& other, vid_t neighbor) const {
    // Never put visibility or volatile vertex results in an edge page.
    // Keys distinguish direction, so a stable endpoint predicate can share
    // the same bit as the stable edge predicate.
    if (!other.filter.stable)
      return other.Contains(neighbor) &&
             relation->cache->Test(it, incoming,
                                   [&] { return MatchesEdge(neighbor); });
    return other.vertices.valid(neighbor) &&
           relation->cache->Test(it, incoming, [&] {
             return (other.filter.all || other.MatchesFilter(neighbor)) &&
                    MatchesEdge(neighbor);
           });
  }

  // The endpoints need not have consecutive IDs. Gather only known vertex
  // bits into this cursor, without allocating a row or an edge page.
  bool VertexWindow(size_t width, uint64_t& bits) const {
    const auto& other = Neighbors();
    auto probe = it;
    bits = 0;
    for (size_t i = 0; i < width; ++i) {
      const auto v = *probe;
      if (!other.vertices.valid(v))
        return false;
      const auto* page = other.cache->Find(v);
      if (!page)
        return false;
      const auto hit = page->Lookup(v);
      if (!hit)
        return false;
      bits |= static_cast<uint64_t>(*hit) << i;
      const auto* prev = static_cast<const char*>(probe.cur);
      ++probe;
      if (probe.cur != prev + it.cfg.stride)
        return false;
    }
    return true;
  }

  // Only batch fully evaluated, stable predicates.
  // Never evaluate a new predicate or read a weight ahead of the caller.
  bool SelectWindow() {
    const auto stride = static_cast<size_t>(it.cfg.stride);
    const size_t size =
        (static_cast<const char*>(it.end) - static_cast<const char*>(it.cur)) /
        stride;
    size_t width = std::min<size_t>(size, 64);
    uint64_t bits;
    if (relation->filter.all) {
      if (!VertexWindow(width, bits))
        return false;
    } else if (!relation->cache->Window(it, incoming, width, bits))
      return false;

    // Keep a run that crosses the word boundary together. Let the next
    // window start with its first edge. A full word falls back to TakeRun.
    if (size > width) {
      width -= std::countl_one(bits);
      if (!width)
        return false;
      if (width < 64)
        bits &= (uint64_t{1} << width) - 1;
    }
    // The cache only proves predicate results. Recheck MVCC and endpoints
    // through the same iterator as the scalar path before borrowing any run.
    const auto* end = static_cast<const char*>(it.cur) + width * stride;
    if (!relation->filter.all && !ContiguousCount(it, Neighbors(), end))
      return false;
    remaining = static_cast<uint8_t>(width);
    Position(bits);
    return true;
  }

  void Position(uint64_t bits) {
    const unsigned skip = bits ? std::countr_zero(bits) : remaining;
    it.cur = static_cast<const char*>(it.cur) + skip * it.cfg.stride;
    remaining -= skip;
    selected = bits ? bits >> skip : 0;
  }

  void Advance() {
    if (selected)
      Position(selected & (selected - 1));
    else
      ++it;
  }

  bool Seek() {
    if (selected)
      return true;
    const auto& rules = incoming ? root->incoming : root->outgoing;
    for (;;) {
      while (mode == Mode::Batch && it.cur != it.end) {
        if (!SelectWindow()) {
          // Do not retry the same incomplete word for each span on a miss.
          mode = relation->cache ? Mode::Cached : Mode::Direct;
          break;
        }
        if (selected)
          return true;
      }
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
      mode = Mode::Direct;
      if (it.cur == it.end)
        continue;
      if (relation->filter.all && Neighbors().cache)
        mode = Mode::Batch;
      else if (relation->cache && relation->cache->Repeated(id, incoming))
        mode = Neighbors().filter.stable ? Mode::Batch : Mode::Cached;
    }
  }

  // Seek has already validated the first entry. NbrIterator can skip
  // tombstones and newer records. Stop at gaps, filters or row boundaries.
  neug_neighbor_span TakeRun(bool single = false) {
    static_assert(std::is_same_v<vid_t, uint32_t>);
    const auto* first = static_cast<const unsigned char*>(it.cur);
    const auto stride = static_cast<size_t>(it.cfg.stride);
    size_t count = 0;
    if (selected) {
      count = single ? 1 : std::countr_one(selected);
      Position(count == 64 ? 0 : selected & (~uint64_t{0} << count));
      return {first, count, stride, Neighbors().prefix};
    }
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
    return {first, count, stride, Neighbors().prefix};
  }
};

void PublishWindow(EdgeCursor& state, neug_edge_cursor* cursor,
                   neug_neighbor_window& out, bool found) {
  if (found) {
    const uint64_t before = state.selected;
    out.first = state.TakeRun();
    if (state.selected) {
      // TakeRun left a second run, so first.count is strictly below 64.
      out.tail_mask = before >> out.first.count;
      // Remaining runs now belong to the caller. Skip the entire mask
      // in the native cursor so a subsequent scalar read cannot repeat them.
      state.Position(0);
    }
  }
  const auto& rules =
      state.incoming ? state.root->incoming : state.root->outgoing;
  if (state.it.cur == state.it.end && state.next == rules.size())
    out.state = NEUG_WINDOW_END;
  else
    state.Save(cursor);
}

void OpenPartial(EdgeCursor& state, neug_edge_cursor* cursor,
                 neug_neighbor_window& out) {
  const auto& rules =
      state.incoming ? state.root->incoming : state.root->outgoing;
  if (rules.size() != 1) {
    state.Save(cursor);
    return;
  }
  state.relation = rules.front();
  const auto& rule = *state.relation;
  const auto& other = state.Neighbors();
  // A visit bit only permits a probe. SelectWindow still validates each
  // position and endpoint, and never evaluates a missing predicate.
  const bool probe = rule.filter.all
                         ? other.cache != nullptr
                         : rule.cache && other.filter.stable &&
                               rule.cache->CanProbe(state.id, state.incoming);
  if (!probe) {
    state.Save(cursor);
    return;
  }
  const auto& view = state.incoming ? rule.incoming : rule.outgoing;
  state.it = view.get_edges(state.id).begin();
  state.next = 1;
  if (state.it.cur == state.it.end) {
    out.state = NEUG_WINDOW_END;
    return;
  }
  state.mode = EdgeCursor::Mode::Batch;
  if (state.SelectWindow()) {
    PublishWindow(state, cursor, out, state.selected != 0);
    return;
  }
  // A miss did not consume a record. Resume the same iterator with exactly
  // the mode Seek would choose on its first miss. Never probe it twice.
  state.mode = rule.cache ? EdgeCursor::Mode::Cached : EdgeCursor::Mode::Direct;
  state.Save(cursor);
}

size_t NextNodes(neug_node_cursor* cursor, int64_t& value, bool batch) {
  Require(cursor && cursor->_graph, "Invalid node cursor");
  const auto& nodes = cursor->_graph->nodes;
  while (cursor->_label < nodes.size()) {
    const auto& rule = nodes[cursor->_label];
    while (rule && cursor->_next < rule->vertices.size()) {
      const auto candidate = rule->NextCandidate(cursor->_next);
      if (candidate >= rule->vertices.size())
        break;
      const auto id = static_cast<vid_t>(candidate);
      cursor->_next = id + 1;
      if (rule->Contains(id)) {
        value = static_cast<int64_t>(rule->prefix | id);
        // Never evaluate a later predicate before the caller asks for it.
        // Limit lookahead to one vertex page for partial scans.
        if (batch && rule->filter.all) {
          while (cursor->_next < rule->vertices.size() &&
                 cursor->_next - id < kSlots &&
                 rule->vertices.valid(cursor->_next))
            ++cursor->_next;
        }
        return cursor->_next - id;
      }
    }
    ++cursor->_label;
    cursor->_next = 0;
  }
  return 0;
}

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
    const auto name = TextView(projection, false);
    Require(!name.empty(), "Projection name is empty");
    const auto weight = Text(weight_property, false);
    rapidjson::Document json(rapidjson::kObjectType);
    if (parameters_json.size) {
      ParseJson(json, parameters_json);
      Require(json.IsObject(), "Projection parameters must be a JSON object");
    }

    GraphRead read(*connection);
    auto tx = read.slot().BeginSnapshotReadTransaction();
    auto scope = connection->database->extension_manager().EnterScope();
    auto plan = read.slot().PrepareGraphRead(tx, name);
    if (!plan)
      CheckStatus(plan.error());
    auto params = execution::parseJsonParameters((*plan)->params_type, json);
    if (!params)
      CheckStatus(params.error());
    {
      StorageReadInterface storage(tx.view(), tx.timestamp());
      const neug_graph_view graph(storage, tx.schema(), (*plan)->subgraph,
                                  *params, weight);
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
    present = NextNodes(cursor, value, false) != 0;
  });
}

neug_status neug_graph_nodes_next_range(neug_node_cursor* cursor,
                                        int64_t* first, size_t* count,
                                        neug_error** error) {
  return Guard(error, [&] {
    auto& value = Output(first);
    auto& length = Output(count);
    length = NextNodes(cursor, value, true);
  });
}

neug_status neug_graph_edges(const neug_graph_view* graph, int64_t node,
                             uint8_t direction, neug_edge_cursor* output,
                             neug_error** error) {
  return Guard(error, [&] {
    auto& cursor = Output(output);
    EdgeCursor::Open(graph, node, direction).Save(&cursor);
  });
}

neug_status neug_graph_open_row(const neug_graph_view* graph, int64_t node,
                                uint8_t direction, neug_edge_span* output,
                                neug_edge_cursor* cursor, uint8_t* complete,
                                neug_error** error) {
  const auto status = Guard(error, [&] {
    auto& span = Output(output);
    auto& done = Output(complete);
    Require(cursor, "Edge cursor is NULL");
    const auto state = EdgeCursor::Open(graph, node, direction);
    if (state.WholeRow(span))
      done = 1;
    else
      state.Save(cursor);
  });
  if (status != NEUG_OK && cursor)
    *cursor = {};
  return status;
}

neug_status neug_graph_open_neighbor_window(const neug_graph_view* graph,
                                            int64_t node, uint8_t direction,
                                            neug_neighbor_window* out,
                                            neug_edge_cursor* cursor,
                                            neug_error** error) {
  const auto status = Guard(error, [&] {
    Require(cursor, "Edge cursor is NULL");
    auto& result = Output(out);
    auto state = EdgeCursor::Open(graph, node, direction);
    neug_edge_span whole{};
    if (state.WholeRow(whole)) {
      result.first = whole.neighbors;
      result.state = NEUG_WINDOW_COMPLETE_ROW;
      return;
    }
    OpenPartial(state, cursor, result);
  });
  if (status != NEUG_OK && cursor)
    *cursor = {};
  return status;
}

neug_status neug_graph_neighbors_next_window(neug_edge_cursor* cursor,
                                             neug_neighbor_window* out,
                                             neug_error** error) {
  return Guard(error, [&] {
    auto& result = Output(out);
    auto state = EdgeCursor::Load(cursor);
    const bool found = state.Seek();
    PublishWindow(state, cursor, result, found);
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
      state.Advance();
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
    auto& result = Output(output);
    auto state = EdgeCursor::Load(cursor);
    if (state.Seek()) {
      // Publish only after weight decoding and all predicates succeed.
      neug_edge_span span{};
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
      result = span;
    }
    state.Save(cursor);
  });
}
