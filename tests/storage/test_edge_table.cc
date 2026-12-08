/** Copyright 2020 Alibaba Group Holding Limited.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * 	http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
#include <gtest/gtest.h>
#include <filesystem>
#include <stdexcept>
#include <string_view>
#include <thread>
#include <utility>
#ifdef _WIN32
#include <process.h>
#define getpid _getpid
#endif

#include "neug/common/types/value.h"
#include "neug/execution/execute/ops/batch/batch_update_utils.h"
#include "neug/storages/allocators.h"
#include "neug/storages/checkpoint_manager.h"
#include "neug/storages/csr/csr_view_utils.h"
#include "neug/storages/csr/mutable_csr.h"
#include "neug/storages/graph/edge_table.h"
#include "neug/storages/graph/graph_view.h"
#include "neug/storages/loader/loader_utils.h"
#include "neug/storages/module_descriptor.h"
#include "unittest/utils.h"

namespace neug {
namespace test {

class EdgeTableTest : public ::testing::Test {
 protected:
  void SetUp() override {
    temp_dir_ =
        std::filesystem::temp_directory_path() /
        ("edge_table_" + std::to_string(::getpid()) + "_" + GetTestName());
    if (std::filesystem::exists(temp_dir_)) {
      std::filesystem::remove_all(temp_dir_);
    }
    if (std::filesystem::exists(allocator_dir_)) {
      std::filesystem::remove_all(allocator_dir_);
    }
    std::filesystem::create_directories(temp_dir_);

    schema_.AddVertexLabel("person", {}, {},
                           {std::make_tuple(neug::DataTypeId::kInt64, "id", 0)},

                           static_cast<size_t>(1) << 32, "person vertex label");
    schema_.AddVertexLabel(
        "comment", {}, {}, {std::make_tuple(neug::DataTypeId::kInt64, "id", 0)},
        static_cast<size_t>(1) << 32, "comment vertex label");
    schema_.AddEdgeLabel(
        "person", "comment", "create0", {}, {}, neug::EdgeStrategy::kMultiple,
        neug::EdgeStrategy::kMultiple, true, true, std::nullopt,
        "person creates comment edge without properties");
    schema_.AddEdgeLabel(
        "person", "comment", "create1", {neug::DataTypeId::kInt32}, {"data"},
        neug::EdgeStrategy::kMultiple, neug::EdgeStrategy::kMultiple, true,
        true, std::nullopt, "person creates comment edge");
    schema_.AddEdgeLabel(
        "person", "comment", "create2", {neug::DataTypeId::kVarchar}, {"data"},
        neug::EdgeStrategy::kMultiple, neug::EdgeStrategy::kMultiple, true,
        true, std::nullopt, "person creates comment edge");
    schema_.AddEdgeLabel("person", "comment", "create3",
                         {neug::DataTypeId::kVarchar, neug::DataTypeId::kInt32},
                         {"data0", "data1"}, neug::EdgeStrategy::kMultiple,
                         neug::EdgeStrategy::kMultiple, true, true,
                         std::nullopt,
                         "person creates comment edge with two properties");
    src_label_ = schema_.get_vertex_label_id("person");
    dst_label_ = schema_.get_vertex_label_id("comment");
    edge_label_empty_ = schema_.get_edge_label_id("create0");
    edge_label_int_ = schema_.get_edge_label_id("create1");
    edge_label_str_ = schema_.get_edge_label_id("create2");
    edge_label_str_int_ = schema_.get_edge_label_id("create3");
    allocator_dir_ =
        (std::filesystem::temp_directory_path() /
         ("edge_table_test_allocator_" + std::to_string(::getpid()) + "_"))
            .string();
    ws.Open(temp_dir_.string());
  }
  void TearDown() override {
    if (std::filesystem::exists(temp_dir_)) {
      std::filesystem::remove_all(temp_dir_);
    }
    if (std::filesystem::exists(allocator_dir_)) {
      std::filesystem::remove_all(allocator_dir_);
    }
  }

  neug::CheckpointManager& workspace() { return ws; }

  void build_indexer(neug::LFIndexer<neug::vid_t>& indexer, neug::vid_t num,
                     neug::Checkpoint& ckp) {
    indexer.Close();
    OpenIndexerLegacy(indexer, ckp, neug::DataType(DataTypeId::kInt64),
                      neug::CheckpointManifest(), MemoryLevel::kInMemory);
    indexer.reserve(num);
    for (neug::vid_t i = 0; i < num; ++i) {
      indexer.insert(neug::Value::INT64(i), i);
    }
  }

  void InitIndexers(neug::Checkpoint& ckp, neug::vid_t src_num,
                    neug::vid_t dst_num) {
    build_indexer(src_indexer, src_num, ckp);
    build_indexer(dst_indexer, dst_num, ckp);
  }

  void ConstructEdgeTable(neug::label_t src_label, neug::label_t dst_label,
                          neug::label_t edge_label) {
    edge_table = std::make_unique<neug::EdgeTable>(
        schema_.get_edge_schema(src_label, dst_label, edge_label));
  }

  void OpenEdgeTable(std::shared_ptr<neug::Checkpoint> ckp,
                     const neug::CheckpointManifest& meta,
                     MemoryLevel mem_level) {
    OpenEdgeTableLegacy(*edge_table, ckp, meta, mem_level);
  }

  void OpenEdgeTableInMemory(std::shared_ptr<neug::Checkpoint> ckp,
                             const neug::CheckpointManifest& meta,
                             size_t src_v_cap, size_t dst_v_cap) {
    OpenEdgeTableLegacy(*edge_table, ckp, meta, MemoryLevel::kInMemory);
    edge_table->EnsureCapacity(src_v_cap, dst_v_cap);
  }

  void BatchInsert(std::vector<std::shared_ptr<neug::DataChunk>>&& chunks) {
    auto supplier = std::make_shared<GeneratedChunkSupplier>(std::move(chunks));
    edge_table->BatchAddEdges(src_indexer, dst_indexer, supplier);
  }

  size_t ExpectedBatchInsertCapacity(size_t inserted_edge_num) const {
    if (inserted_edge_num == 0) {
      return 0;
    }
    return inserted_edge_num < 4096
               ? 4096
               : inserted_edge_num + inserted_edge_num / 5 +
                     (inserted_edge_num % 5 != 0);
  }

  void ExpectBundledStats(size_t expected_size) const {
    ASSERT_NE(edge_table, nullptr);
    EXPECT_EQ(edge_table->PropTableSize(), 0);
    EXPECT_EQ(edge_table->Capacity(), neug::CsrBase::INFINITE_CAPACITY);
  }

  void ExpectUnbundledStats(size_t expected_size,
                            size_t expected_capacity) const {
    ASSERT_NE(edge_table, nullptr);
    EXPECT_EQ(edge_table->PropTableSize(), expected_size);
    EXPECT_EQ(edge_table->Capacity(), expected_capacity);
  }

  void OutputOutgoingEndpoints(std::vector<int64_t>& srcs,
                               std::vector<int64_t>& dsts,
                               neug::timestamp_t ts) {
    auto view = edge_table->get_outgoing_view(ts);
    neug::vid_t vnum = src_indexer.size();
    for (neug::vid_t i = 0; i < vnum; ++i) {
      auto es = view.get_edges(i);
      int64_t src_oid = src_indexer.get_key(i).GetValue<int64_t>();
      for (auto it = es.begin(); it != es.end(); ++it) {
        int64_t dst_oid =
            dst_indexer.get_key(it.get_vertex()).GetValue<int64_t>();
        srcs.push_back(src_oid);
        dsts.push_back(dst_oid);
      }
    }
  }

  void OutputIncomingEndpoints(std::vector<int64_t>& srcs,
                               std::vector<int64_t>& dsts,
                               neug::timestamp_t ts) {
    auto view = edge_table->get_incoming_view(ts);
    neug::vid_t vnum = dst_indexer.size();
    for (neug::vid_t i = 0; i < vnum; ++i) {
      auto es = view.get_edges(i);
      int64_t dst_oid = dst_indexer.get_key(i).GetValue<int64_t>();
      for (auto it = es.begin(); it != es.end(); ++it) {
        int64_t src_oid =
            src_indexer.get_key(it.get_vertex()).GetValue<int64_t>();
        srcs.push_back(src_oid);
        dsts.push_back(dst_oid);
      }
    }
  }

  template <typename T>
  void OutputOutgoingEdgeData(std::vector<T>& data, neug::timestamp_t ts,
                              int prop_id) {
    auto ed_accessor = edge_table->get_edge_data_accessor(prop_id);
    auto view = edge_table->get_outgoing_view(ts);
    neug::vid_t vnum = src_indexer.size();
    for (neug::vid_t i = 0; i < vnum; ++i) {
      auto es = view.get_edges(i);
      for (auto it = es.begin(); it != es.end(); ++it) {
        data.push_back(ed_accessor.get_typed_data<T>(it));
      }
    }
  }

  template <typename T>
  void OutputIncomingEdgeData(std::vector<T>& data, neug::timestamp_t ts,
                              int prop_id) {
    auto ed_accessor = edge_table->get_edge_data_accessor(prop_id);
    auto view = edge_table->get_incoming_view(ts);
    neug::vid_t vnum = dst_indexer.size();
    for (neug::vid_t i = 0; i < vnum; ++i) {
      auto es = view.get_edges(i);
      for (auto it = es.begin(); it != es.end(); ++it) {
        data.push_back(ed_accessor.get_typed_data<T>(it));
      }
    }
  }

  neug::vid_t GetSrcLid(const neug::Value& src_oid) {
    neug::vid_t src_lid;
    if (!src_indexer.get_index(src_oid, src_lid)) {
      LOG(FATAL) << "Cannot find src oid " << src_oid.to_string();
    }
    return src_lid;
  }

  neug::vid_t GetDstLid(const neug::Value& dst_oid) {
    neug::vid_t dst_lid;
    if (!dst_indexer.get_index(dst_oid, dst_lid)) {
      LOG(FATAL) << "Cannot find dst oid " << dst_oid.to_string();
    }
    return dst_lid;
  }

  std::unique_ptr<neug::EdgeTable> edge_table = nullptr;
  neug::LFIndexer<neug::vid_t> src_indexer;
  neug::LFIndexer<neug::vid_t> dst_indexer;
  neug::Schema schema_;
  neug::label_t src_label_, dst_label_, edge_label_empty_, edge_label_int_,
      edge_label_str_, edge_label_str_int_;
  std::string allocator_dir_;

 private:
  std::filesystem::path temp_dir_;
  neug::CheckpointManager ws;
  std::string GetTestName() const {
    const testing::TestInfo* const test_info =
        testing::UnitTest::GetInstance()->current_test_info();
    return std::string(test_info->name());
  }
};

// Observe both directions without a production counter or timing assertion.
class CountingIntCsr : public MutableCsr<int32_t> {
 public:
  void compact() override {
    ++compact_calls;
    if (std::exchange(fail_next_compaction, false)) {
      throw std::runtime_error("injected compaction failure");
    }
    MutableCsr<int32_t>::compact();
  }
  void batch_sort_by_edge_data(timestamp_t ts) override {
    ++sort_calls;
    MutableCsr<int32_t>::batch_sort_by_edge_data(ts);
  }
  int compact_calls = 0;
  int sort_calls = 0;
  bool fail_next_compaction = false;
};

TEST_F(EdgeTableTest, CopySkipsBothCsrsButSortAndOrdinaryWritesCompact) {
  auto ckp = make_checkpoint(workspace());
  InitIndexers(*ckp, 4, 4);
  ConstructEdgeTable(src_label_, dst_label_, edge_label_int_);
  edge_table->Init(ckp, MemoryLevel::kInMemory);
  auto out = std::make_unique<CountingIntCsr>();
  auto in = std::make_unique<CountingIntCsr>();
  auto* oe = out.get();
  auto* ie = in.get();
  out->Open(*ckp, ModuleDescriptor(), MemoryLevel::kInMemory);
  in->Open(*ckp, ModuleDescriptor(), MemoryLevel::kInMemory);
  edge_table->SetOutCsr(std::move(out));
  edge_table->SetInCsr(std::move(in));
  edge_table->EnsureCapacity(4, 4);
  // Injected modules have unknown provenance and must first be normalized.
  edge_table->Compact(std::nullopt);
  oe->compact_calls = ie->compact_calls = 0;
  auto chunks = convert_to_data_chunks(
      {split_column_to_chunks(std::vector<int64_t>{0, 0}, 1),
       split_column_to_chunks(std::vector<int64_t>{1, 2}, 1),
       split_column_to_chunks(std::vector<int32_t>{30, 10}, 1)});
  BatchInsert(std::move(chunks));
  edge_table->Compact(std::nullopt);
  EXPECT_EQ(oe->compact_calls, 0);
  EXPECT_EQ(ie->compact_calls, 0);
  edge_table->Compact(std::string("data"));
  EXPECT_EQ(oe->compact_calls, 1);
  EXPECT_EQ(ie->compact_calls, 1);
  EXPECT_EQ(oe->sort_calls, 1);
  EXPECT_EQ(ie->sort_calls, 1);
  auto edges = edge_table->get_outgoing_view(0).get_edges(0);
  EXPECT_EQ(edge_table->get_edge_data_accessor(0).get_typed_data<int32_t>(
                edges.begin()),
            10);

  Allocator alloc(MemoryLevel::kInMemory, allocator_dir_);
  auto check_compaction = [&](int calls) {
    edge_table->Compact(std::nullopt);
    EXPECT_EQ(oe->compact_calls, calls);
    EXPECT_EQ(ie->compact_calls, calls);
    edge_table->Compact(std::nullopt);
    EXPECT_EQ(oe->compact_calls, calls);
    EXPECT_EQ(ie->compact_calls, calls);
  };
  edge_table->AddEdge(1, 2, {Value::INT32(40)}, 5, alloc, true);
  // A later timestamp-zero append cannot erase an inherited ordinary write.
  edge_table->BatchAddEdges({3}, {0}, {{Value::INT32(99)}});
  check_compaction(2);
  EXPECT_EQ(
      edge_table->get_outgoing_view(0).get_edges(1).begin().get_timestamp(), 0);
  EdgeTableView view(*edge_table);
  view.AddEdge(2, 3, {Value::INT32(50)}, 6, alloc, true);
  check_compaction(3);
  edge_table->UpdateEdgeProperty(1, 2, 0, 1, 0, Value::INT32(60), 7);
  check_compaction(4);
  edge_table->DeleteEdge(2, 3, 0, 0, 8);
  check_compaction(5);
  edge_table->BatchDeleteEdges(std::vector<vid_t>{1}, std::vector<vid_t>{2});
  check_compaction(6);
  edge_table->BatchDeleteEdges(std::vector<std::pair<vid_t, int32_t>>{{0, 0}},
                               std::vector<std::pair<vid_t, int32_t>>{{2, 0}});
  check_compaction(7);
  edge_table->BatchDeleteVertices({0, 3}, {});
  check_compaction(8);
  EXPECT_EQ(edge_table->EdgeNum(), 0);
  edge_table->AddEdge(3, 1, {Value::INT32(70)}, 9, alloc, true);
  check_compaction(9);
  edge_table->DeleteVertex(true, 3, 10);
  check_compaction(10);
  EXPECT_EQ(edge_table->EdgeNum(), 0);
  edge_table->AddEdge(0, 1, {Value::INT32(80)}, 11, alloc, true);
  ie->fail_next_compaction = true;
  EXPECT_THROW(edge_table->Compact(std::nullopt), std::runtime_error);
  EXPECT_EQ(oe->compact_calls, 11);
  EXPECT_EQ(ie->compact_calls, 11);
  // Failure after the outgoing scan must not clear the pending incoming scan.
  check_compaction(12);
  EXPECT_EQ(
      edge_table->get_incoming_view(0).get_edges(1).begin().get_timestamp(), 0);
}

TEST_F(EdgeTableTest, NormalizationStateSurvivesCloneMoveSwapAndModuleReuse) {
  auto ckp = make_checkpoint(workspace());
  auto es = schema_.get_edge_schema(src_label_, dst_label_, edge_label_int_);
  const auto key = EdgeTable::ScalarKey("person", "create1", "comment",
                                        "csr_needs_compaction");
  auto expect_state = [&](const EdgeTable& table, bool expected) {
    CheckpointManifest next(20), previous(10);
    table.ReuseCheckpointModules(*ckp, next, previous);
    EXPECT_EQ(next.GetScalarAs<bool>(key), std::optional<bool>(expected));
  };
  EdgeTable clean(es);
  clean.Init(ckp, MemoryLevel::kInMemory);
  clean.EnsureCapacity(2, 2);
  clean.BatchAddEdges({0}, {1}, {{Value::INT32(10)}});
  expect_state(clean, false);
  auto dirty = clean.Clone();
  dirty.DetachOutCsr();
  dirty.DetachInCsr();
  Allocator alloc(MemoryLevel::kInMemory, allocator_dir_);
  dirty.AddEdge(1, 0, {Value::INT32(20)}, 5, alloc, true);
  expect_state(clean, false);
  expect_state(dirty, true);
  auto clone = dirty.Clone();
  expect_state(clone, true);
  EdgeTable moved(std::move(clone));
  expect_state(moved, true);
  EdgeTable assigned(es);
  assigned = std::move(moved);
  expect_state(assigned, true);
  clean.Swap(assigned);
  expect_state(clean, true);
  expect_state(assigned, false);
}

TEST_F(EdgeTableTest,
       NormalizationStatePersistsAndLegacyFallbackIsConservative) {
  for (auto label : {edge_label_int_, edge_label_str_int_}) {
    for (bool dirty : {false, true}) {
      SCOPED_TRACE(label);
      SCOPED_TRACE(dirty);
      auto ckp = make_checkpoint(workspace());
      auto es = schema_.get_edge_schema(src_label_, dst_label_, label);
      EdgeTable table(es);
      table.Init(ckp, MemoryLevel::kInMemory);
      table.EnsureCapacity(2, 2, 10);
      std::vector<Value> data =
          label == edge_label_int_
              ? std::vector<Value>{Value::INT32(10)}
              : std::vector<Value>{Value::STRING("a"), Value::INT32(10)};
      table.BatchAddEdges({0}, {1}, {data});
      Allocator alloc(MemoryLevel::kInMemory, allocator_dir_);
      if (dirty) {
        table.AddEdge(1, 0, data, 5, alloc, true);
      }
      CheckpointManifest manifest(10);
      ModuleBroker store;
      table.DisassembleTo(store, manifest, *ckp);
      store.Dump(*ckp, manifest);
      manifest.Save(ckp->manifest_path());
      CheckpointManifest loaded;
      loaded.Load(ckp->manifest_path());
      const auto key =
          EdgeTable::ScalarKey(es->src_label_name, es->edge_label_name,
                               es->dst_label_name, "csr_needs_compaction");
      EXPECT_EQ(loaded.GetScalarAs<bool>(key), std::optional<bool>(dirty));
      auto check_reopen = [&](const CheckpointManifest& input,
                              bool expected_dirty) {
        ModuleBroker opened;
        opened.Open(*ckp, input, MemoryLevel::kInMemory);
        auto reopened =
            EdgeTable::OpenFrom(ckp, es, opened, input, MemoryLevel::kInMemory);
        CheckpointManifest reused(20);
        reopened.ReuseCheckpointModules(*ckp, reused, input);
        EXPECT_EQ(reused.GetScalarAs<bool>(key),
                  std::optional<bool>(expected_dirty));
        EXPECT_TRUE(reused.HasModule(EdgeTable::KeyOutCsr(
            es->src_label_name, es->edge_label_name, es->dst_label_name)));
        reopened.DetachOutCsr();
        reopened.DetachInCsr();
        reopened.Compact(std::nullopt);
        CheckpointManifest normalized;
        reopened.ReuseCheckpointModules(*ckp, normalized, reused);
        EXPECT_EQ(normalized.GetScalarAs<bool>(key),
                  std::optional<bool>(false));
        EXPECT_EQ(reopened.EdgeNum(), dirty ? 2 : 1);
        if (dirty) {
          EXPECT_EQ(reopened.get_outgoing_view(0)
                        .get_edges(1)
                        .begin()
                        .get_timestamp(),
                    0);
        }
      };
      check_reopen(loaded, dirty);
      // Recreate an older manifest that lacks the optional state scalar.
      for (uint64_t base : {0, 10}) {
        CheckpointManifest legacy(base);
        for (const auto& [module_key, desc] : loaded.Modules()) {
          legacy.SetModule(module_key, desc);
        }
        legacy.SetScalar(
            EdgeTable::ScalarKey(es->src_label_name, es->edge_label_name,
                                 es->dst_label_name, "capacity"),
            "10");
        legacy.SetScalar(
            EdgeTable::ScalarKey(es->src_label_name, es->edge_label_name,
                                 es->dst_label_name, "table_idx"),
            dirty ? "2" : "1");
        // Only a zero generation AND zero base can infer clean legacy data;
        // exercise that initial-checkpoint fallback only with batch data.
        if (base != 0 || ckp->id() != 0 || !dirty) {
          check_reopen(legacy, base != 0 || ckp->id() != 0);
        }
      }
    }
  }
}

TEST_F(EdgeTableTest, LegacyGenerationWithoutBaseTimestampStillCompacts) {
  auto staging = workspace().CreateStaging();
  CheckpointManifest empty;
  empty.SetSchema(Schema());
  staging.checkpoint()->SetManifest(std::move(empty));
  staging.Publish();
  auto ckp = make_checkpoint(workspace());
  ASSERT_NE(ckp->id(), 0);
  auto es = schema_.get_edge_schema(src_label_, dst_label_, edge_label_int_);
  EdgeTable table(es);
  table.Init(ckp, MemoryLevel::kInMemory);
  table.EnsureCapacity(2, 2);
  Allocator alloc(MemoryLevel::kInMemory, allocator_dir_);
  table.AddEdge(0, 1, {Value::INT32(10)}, 5, alloc, true);
  ModuleBroker store;
  CheckpointManifest dumped;
  table.DisassembleTo(store, dumped, *ckp);
  store.Dump(*ckp, dumped);
  // v1 migration retains the generation but supplies no base timestamp.
  CheckpointManifest legacy;
  for (const auto& [key, desc] : dumped.Modules()) {
    legacy.SetModule(key, desc);
  }
  ModuleBroker opened;
  opened.Open(*ckp, legacy, MemoryLevel::kInMemory);
  auto reopened =
      EdgeTable::OpenFrom(ckp, es, opened, legacy, MemoryLevel::kInMemory);
  CheckpointManifest reused;
  reopened.ReuseCheckpointModules(*ckp, reused, legacy);
  EXPECT_EQ(reused.GetScalarAs<bool>(EdgeTable::ScalarKey(
                "person", "create1", "comment", "csr_needs_compaction")),
            std::optional<bool>(true));
  reopened.DetachOutCsr();
  reopened.DetachInCsr();
  reopened.Compact(std::nullopt);
  EXPECT_EQ(reopened.get_outgoing_view(0).get_edges(0).begin().get_timestamp(),
            0);
  EXPECT_EQ(reopened.get_incoming_view(0).get_edges(1).begin().get_timestamp(),
            0);
}

TEST_F(EdgeTableTest, EdgeNumUsesStoredDirection) {
  auto ckp = make_checkpoint(workspace());
  InitIndexers(*ckp, 2, 2);
  const std::vector<int64_t> sources{0, 1};
  const std::vector<int64_t> destinations{1, 0};
  for (const auto& [outgoing, incoming] :
       {std::pair{EdgeStrategy::kNone, EdgeStrategy::kMultiple},
        std::pair{EdgeStrategy::kMultiple, EdgeStrategy::kNone},
        std::pair{EdgeStrategy::kMultiple, EdgeStrategy::kMultiple}}) {
    SCOPED_TRACE(static_cast<int>(outgoing));
    SCOPED_TRACE(static_cast<int>(incoming));
    auto schema = std::make_shared<EdgeSchema>(
        *schema_.get_edge_schema(src_label_, dst_label_, edge_label_empty_));
    schema->oe_strategy = outgoing;
    schema->ie_strategy = incoming;
    EdgeTable table(schema);
    table.Init(ckp, MemoryLevel::kInMemory);
    EXPECT_EQ(table.EdgeNum(), 0);
    auto chunks =
        convert_to_data_chunks({split_column_to_chunks(sources, 1),
                                split_column_to_chunks(destinations, 1)});
    table.BatchAddEdges(
        src_indexer, dst_indexer,
        std::make_shared<GeneratedChunkSupplier>(std::move(chunks)));
    EXPECT_EQ(table.EdgeNum(), 2);
    auto dumped = make_checkpoint(workspace());
    auto manifest = DumpEdgeTableLegacy(table, *dumped);
    EdgeTable reopened(schema);
    OpenEdgeTableLegacy(reopened, dumped, manifest, MemoryLevel::kInMemory);
    EXPECT_EQ(reopened.EdgeNum(), 2);
    auto view = outgoing == EdgeStrategy::kNone ? reopened.get_incoming_view(0)
                                                : reopened.get_outgoing_view(0);
    auto neighbors = view.get_edges(0);
    auto neighbor = neighbors.begin();
    ASSERT_TRUE(neighbor != neighbors.end());
    EXPECT_EQ(neighbor.get_vertex(), 1);
    ++neighbor;
    EXPECT_TRUE(neighbor == neighbors.end());
  }
}

TEST_F(EdgeTableTest, DeleteCleansHalfEdgeWithoutDeletingOccupiedSingleSlot) {
  auto ckp = make_checkpoint(workspace());
  auto schema = std::make_shared<EdgeSchema>(
      *schema_.get_edge_schema(src_label_, dst_label_, edge_label_int_));
  schema->oe_strategy = EdgeStrategy::kSingle;
  schema->ie_strategy = EdgeStrategy::kMultiple;
  EdgeTable table(schema);
  table.Init(ckp, MemoryLevel::kInMemory);
  table.EnsureCapacity(4, 4);
  Allocator alloc(MemoryLevel::kInMemory, "");
  EdgeTableView view(table);
  EdgeInsertOffsets original, partial;
  view.AddEdge(0, 1, {Value::INT32(10)}, 1, alloc, false, &original);
  // Incoming is appended first; outgoing rejects its occupied single slot.
  EXPECT_THROW(
      view.AddEdge(0, 2, {Value::INT32(20)}, 2, alloc, false, &partial),
      std::exception);
  EXPECT_GE(partial.incoming, 0);
  EXPECT_EQ(partial.outgoing, INVALID_EDGE_OFFSET);
  auto pending = table.get_incoming_view(2).get_edges(2);
  ASSERT_TRUE(pending.begin() != pending.end());
  table.DeleteEdge(0, 2, partial.outgoing, partial.incoming, 2);
  table.DeleteEdge(0, 2, partial.outgoing, partial.incoming, MAX_TIMESTAMP);
  auto removed = table.get_incoming_view(2).get_edges(2);
  EXPECT_TRUE(removed.begin() == removed.end());
  auto preserved = table.get_outgoing_view(2).get_edges(0);
  ASSERT_TRUE(preserved.begin() != preserved.end());
  EXPECT_EQ(preserved.begin().get_vertex(), 1);
  EXPECT_EQ(preserved.begin().get_timestamp(), 1);
  EXPECT_EQ(table.EdgeNum(), 1u);

  // Reuse becomes possible only after deleting the original single slot.
  table.DeleteEdge(0, 1, original.outgoing, original.incoming, 1);
  table.AddEdge(0, 2, {Value::INT32(30)}, 3, alloc, false);
  table.DeleteEdge(0, 2, INVALID_EDGE_OFFSET, INVALID_EDGE_OFFSET, 3);
  EXPECT_THROW(table.DeleteEdge(0, 2, 1, INVALID_EDGE_OFFSET, 3),
               std::exception);
  EXPECT_THROW(table.DeleteEdge(0, 2, -2, INVALID_EDGE_OFFSET, 3),
               std::exception);
  EXPECT_EQ(table.EdgeNum(), 1u);
  auto replacement = table.get_outgoing_view(3).get_edges(0);
  ASSERT_TRUE(replacement.begin() != replacement.end());
  EXPECT_EQ(replacement.begin().get_timestamp(), 3);
}

TEST_F(EdgeTableTest, DeleteParallelEdgesSupportsSingleDirectionStorage) {
  auto ckp = make_checkpoint(workspace());
  Allocator alloc(MemoryLevel::kInMemory, "");
  for (const auto& [outgoing, incoming] :
       {std::pair{EdgeStrategy::kNone, EdgeStrategy::kMultiple},
        std::pair{EdgeStrategy::kMultiple, EdgeStrategy::kNone},
        std::pair{EdgeStrategy::kMultiple, EdgeStrategy::kMultiple}}) {
    auto schema = std::make_shared<EdgeSchema>(
        *schema_.get_edge_schema(src_label_, dst_label_, edge_label_empty_));
    schema->oe_strategy = outgoing;
    schema->ie_strategy = incoming;
    EdgeTable table(schema);
    table.Init(ckp, MemoryLevel::kInMemory);
    table.EnsureCapacity(4, 4);
    EdgeTableView view(table);
    table.AddEdge(0, 1, {}, 1, alloc, false);
    std::vector<EdgeInsertOffsets> offsets(20);
    for (auto& position : offsets) {
      view.AddEdge(0, 1, {}, 2, alloc, false, &position);
      EXPECT_EQ(position.incoming >= 0, incoming != EdgeStrategy::kNone);
      EXPECT_EQ(position.outgoing >= 0, outgoing != EdgeStrategy::kNone);
    }
    table.AddEdge(0, 1, {}, 3, alloc, false);
    table.DeleteEdge(0, 1, offsets.front().outgoing, offsets.front().incoming,
                     2);
    EXPECT_EQ(table.EdgeNum(),
              21u);  // Only this position, not all parallel edges.
    for (const auto& position : offsets) {
      table.DeleteEdge(0, 1, position.outgoing, position.incoming, 2);
      table.DeleteEdge(0, 1, position.outgoing, position.incoming,
                       MAX_TIMESTAMP);
    }
    EXPECT_EQ(table.EdgeNum(), 2u);
    auto csr = outgoing == EdgeStrategy::kNone ? table.get_incoming_view(3)
                                               : table.get_outgoing_view(3);
    auto edges = csr.get_edges(outgoing == EdgeStrategy::kNone ? 1 : 0);
    size_t count = 0;
    for (auto it = edges.begin(); it != edges.end(); ++it) {
      EXPECT_NE(it.get_timestamp(), 2u);
      ++count;
    }
    EXPECT_EQ(count, 2u);
  }
}

TEST_F(EdgeTableTest, DeleteSerializesWithConcurrentAdjacencyGrowth) {
  auto ckp = make_checkpoint(workspace());
  EdgeTable table(
      schema_.get_edge_schema(src_label_, dst_label_, edge_label_empty_));
  table.Init(ckp, MemoryLevel::kInMemory);
  table.EnsureCapacity(4, 4);
  Allocator first_alloc(MemoryLevel::kInMemory, "");
  Allocator second_alloc(MemoryLevel::kInMemory, "");
  EdgeTableView view(table);
  std::vector<EdgeInsertOffsets> offsets(20);
  for (auto& position : offsets) {
    view.AddEdge(0, 1, {}, 1, first_alloc, false, &position);
  }
  std::thread inserter([&] {
    for (int i = 0; i < 1000; ++i) {
      table.AddEdge(0, 1, {}, 2, second_alloc, false);
    }
  });
  for (int i = 0; i < 100; ++i) {
    for (const auto& position : offsets) {
      table.DeleteEdge(0, 1, position.outgoing, position.incoming, 1);
    }
  }
  inserter.join();
  EXPECT_EQ(table.EdgeNum(), 1000u);
  for (bool incoming : {false, true}) {
    auto csr =
        incoming ? table.get_incoming_view(2) : table.get_outgoing_view(2);
    auto edges = csr.get_edges(incoming ? 1 : 0);
    size_t count = 0;
    for (auto it = edges.begin(); it != edges.end(); ++it) {
      EXPECT_EQ(it.get_timestamp(), 2u);
      ++count;
    }
    EXPECT_EQ(count, 1000u);
  }
}

TEST_F(EdgeTableTest, TestBundledInt32) {
  auto ckp = make_checkpoint(workspace());
  int64_t src_num = 1000;
  int64_t dst_num = 1000;
  size_t edge_num = 20000;

  auto src_list = generate_random_vertices<int64_t>(src_num, edge_num);
  auto dst_list = generate_random_vertices<int64_t>(dst_num, edge_num);

  auto data_list = generate_random_data<int>(edge_num);

  auto src_arrs = split_column_to_chunks(src_list, 10);
  auto dst_arrs = split_column_to_chunks(dst_list, 10);
  auto data_arrs = split_column_to_chunks(data_list, 10);

  auto batches = convert_to_data_chunks({src_arrs, dst_arrs, data_arrs});

  this->InitIndexers(*ckp, src_num, dst_num);
  this->ConstructEdgeTable(src_label_, dst_label_, edge_label_int_);
  this->OpenEdgeTable(ckp, neug::CheckpointManifest(),
                      neug::MemoryLevel::kSyncToFile);
  this->ExpectBundledStats(0);
  this->BatchInsert(std::move(batches));
  this->ExpectBundledStats(edge_num);

  std::vector<std::tuple<int64_t, int64_t, int>> input;
  for (size_t i = 0; i < edge_num; ++i) {
    input.emplace_back(src_list[i], dst_list[i], data_list[i]);
  }
  std::sort(input.begin(), input.end());
  {
    std::vector<int64_t> srcs, dsts;
    this->OutputOutgoingEndpoints(srcs, dsts, 0);
    ASSERT_EQ(srcs.size(), edge_num);
    ASSERT_EQ(dsts.size(), edge_num);
    std::vector<int> datas;
    this->OutputOutgoingEdgeData<int>(datas, 0, 0);
    ASSERT_EQ(datas.size(), edge_num);
    std::vector<std::tuple<int64_t, int64_t, int>> output;
    for (size_t i = 0; i < edge_num; ++i) {
      output.emplace_back(srcs[i], dsts[i], datas[i]);
    }
    std::sort(output.begin(), output.end());
    for (size_t i = 0; i < edge_num; ++i) {
      EXPECT_EQ(std::get<0>(input[i]), std::get<0>(output[i]));
      EXPECT_EQ(std::get<1>(input[i]), std::get<1>(output[i]));
      EXPECT_EQ(std::get<2>(input[i]), std::get<2>(output[i]));
    }
  }
  {
    std::vector<int64_t> srcs, dsts;
    this->OutputIncomingEndpoints(srcs, dsts, 0);
    ASSERT_EQ(srcs.size(), edge_num);
    ASSERT_EQ(dsts.size(), edge_num);
    std::vector<int> datas;
    this->OutputIncomingEdgeData<int>(datas, 0, 0);
    ASSERT_EQ(datas.size(), edge_num);
    std::vector<std::tuple<int64_t, int64_t, int>> output;
    for (size_t i = 0; i < edge_num; ++i) {
      output.emplace_back(srcs[i], dsts[i], datas[i]);
    }
    std::sort(output.begin(), output.end());
    for (size_t i = 0; i < edge_num; ++i) {
      EXPECT_EQ(std::get<0>(input[i]), std::get<0>(output[i]));
      EXPECT_EQ(std::get<1>(input[i]), std::get<1>(output[i]));
      EXPECT_EQ(std::get<2>(input[i]), std::get<2>(output[i]));
    }
  }
}

TEST_F(EdgeTableTest, TestSeperatedString) {
  auto ckp = make_checkpoint(workspace());

  int64_t src_num = 1000;
  int64_t dst_num = 1000;
  size_t edge_num = 20000;

  auto src_list = generate_random_vertices<int64_t>(src_num, edge_num);
  auto dst_list = generate_random_vertices<int64_t>(dst_num, edge_num);

  auto data_list = generate_random_data<std::string>(edge_num);

  auto src_arrs = split_column_to_chunks(src_list, 10);
  auto dst_arrs = split_column_to_chunks(dst_list, 10);
  auto data_arrs = split_column_to_chunks(data_list, 10);

  auto batches = convert_to_data_chunks({src_arrs, dst_arrs, data_arrs});

  this->InitIndexers(*ckp, src_num, dst_num);
  this->ConstructEdgeTable(src_label_, dst_label_, edge_label_str_);
  this->OpenEdgeTable(ckp, neug::CheckpointManifest(),
                      neug::MemoryLevel::kSyncToFile);
  this->ExpectUnbundledStats(0, 0);
  this->BatchInsert(std::move(batches));
  this->ExpectUnbundledStats(edge_num, ExpectedBatchInsertCapacity(edge_num));

  std::vector<std::tuple<int64_t, int64_t, std::string>> input;
  for (size_t i = 0; i < edge_num; ++i) {
    input.emplace_back(src_list[i], dst_list[i], data_list[i]);
  }
  std::sort(input.begin(), input.end());
  {
    std::vector<int64_t> srcs, dsts;
    this->OutputOutgoingEndpoints(srcs, dsts, 0);
    ASSERT_EQ(srcs.size(), edge_num);
    ASSERT_EQ(dsts.size(), edge_num);
    std::vector<std::string_view> datas;
    this->OutputOutgoingEdgeData<std::string_view>(datas, 0, 0);
    ASSERT_EQ(datas.size(), edge_num);
    std::vector<std::tuple<int64_t, int64_t, std::string_view>> output;
    for (size_t i = 0; i < edge_num; ++i) {
      output.emplace_back(srcs[i], dsts[i], datas[i]);
    }
    std::sort(output.begin(), output.end());
    for (size_t i = 0; i < edge_num; ++i) {
      EXPECT_EQ(std::get<0>(input[i]), std::get<0>(output[i]));
      EXPECT_EQ(std::get<1>(input[i]), std::get<1>(output[i]));
      EXPECT_EQ(std::get<2>(input[i]), std::get<2>(output[i]));
    }
  }
  {
    std::vector<int64_t> srcs, dsts;
    this->OutputIncomingEndpoints(srcs, dsts, 0);
    ASSERT_EQ(srcs.size(), edge_num);
    ASSERT_EQ(dsts.size(), edge_num);
    std::vector<std::string_view> datas;
    this->OutputIncomingEdgeData<std::string_view>(datas, 0, 0);
    ASSERT_EQ(datas.size(), edge_num);
    std::vector<std::tuple<int64_t, int64_t, std::string_view>> output;
    for (size_t i = 0; i < edge_num; ++i) {
      output.emplace_back(srcs[i], dsts[i], datas[i]);
    }
    std::sort(output.begin(), output.end());
    for (size_t i = 0; i < edge_num; ++i) {
      EXPECT_EQ(std::get<0>(input[i]), std::get<0>(output[i]));
      EXPECT_EQ(std::get<1>(input[i]), std::get<1>(output[i]));
      EXPECT_EQ(std::get<2>(input[i]), std::get<2>(output[i]));
    }
  }
}

TEST_F(EdgeTableTest, TestSeperatedIntString) {
  auto ckp = make_checkpoint(workspace());

  int64_t src_num = 1000;
  int64_t dst_num = 1000;
  size_t edge_num = 20000;

  auto src_list = generate_random_vertices<int64_t>(src_num, edge_num);
  auto dst_list = generate_random_vertices<int64_t>(dst_num, edge_num);

  auto data_list0 = generate_random_data<std::string>(edge_num);
  auto data_list1 = generate_random_data<int>(edge_num);

  auto src_arrs = split_column_to_chunks(src_list, 10);
  auto dst_arrs = split_column_to_chunks(dst_list, 10);
  auto data_arrs0 = split_column_to_chunks(data_list0, 10);
  auto data_arrs1 = split_column_to_chunks(data_list1, 10);

  auto batches =
      convert_to_data_chunks({src_arrs, dst_arrs, data_arrs0, data_arrs1});

  this->InitIndexers(*ckp, src_num, dst_num);
  this->ConstructEdgeTable(src_label_, dst_label_, edge_label_str_int_);
  this->OpenEdgeTable(ckp, neug::CheckpointManifest(),
                      neug::MemoryLevel::kSyncToFile);
  this->ExpectUnbundledStats(0, 0);
  this->BatchInsert(std::move(batches));
  this->ExpectUnbundledStats(edge_num, ExpectedBatchInsertCapacity(edge_num));

  std::vector<std::tuple<int64_t, int64_t, std::string, int>> input;
  for (size_t i = 0; i < edge_num; ++i) {
    input.emplace_back(src_list[i], dst_list[i], data_list0[i], data_list1[i]);
  }
  std::sort(input.begin(), input.end());
  {
    std::vector<int64_t> srcs, dsts;
    this->OutputOutgoingEndpoints(srcs, dsts, 0);
    ASSERT_EQ(srcs.size(), edge_num);
    ASSERT_EQ(dsts.size(), edge_num);
    std::vector<std::string_view> data0;
    std::vector<int> data1;
    this->OutputOutgoingEdgeData<std::string_view>(data0, 0, 0);
    ASSERT_EQ(data0.size(), edge_num);
    this->OutputOutgoingEdgeData<int>(data1, 0, 1);
    ASSERT_EQ(data1.size(), edge_num);
    std::vector<std::tuple<int64_t, int64_t, std::string_view, int>> output;
    for (size_t i = 0; i < edge_num; ++i) {
      output.emplace_back(srcs[i], dsts[i], data0[i], data1[i]);
    }
    std::sort(output.begin(), output.end());
    for (size_t i = 0; i < edge_num; ++i) {
      EXPECT_EQ(std::get<0>(input[i]), std::get<0>(output[i]));
      EXPECT_EQ(std::get<1>(input[i]), std::get<1>(output[i]));
      EXPECT_EQ(std::get<2>(input[i]), std::get<2>(output[i]));
      EXPECT_EQ(std::get<3>(input[i]), std::get<3>(output[i]));
    }
  }
  {
    std::vector<int64_t> srcs, dsts;
    this->OutputIncomingEndpoints(srcs, dsts, 0);
    ASSERT_EQ(srcs.size(), edge_num);
    ASSERT_EQ(dsts.size(), edge_num);
    std::vector<std::string_view> data0;
    this->OutputIncomingEdgeData<std::string_view>(data0, 0, 0);
    ASSERT_EQ(data0.size(), edge_num);
    std::vector<int> data1;
    this->OutputIncomingEdgeData<int>(data1, 0, 1);
    ASSERT_EQ(data1.size(), edge_num);
    std::vector<std::tuple<int64_t, int64_t, std::string_view, int>> output;
    for (size_t i = 0; i < edge_num; ++i) {
      output.emplace_back(srcs[i], dsts[i], data0[i], data1[i]);
    }
    std::sort(output.begin(), output.end());
    for (size_t i = 0; i < edge_num; ++i) {
      EXPECT_EQ(std::get<0>(input[i]), std::get<0>(output[i]));
      EXPECT_EQ(std::get<1>(input[i]), std::get<1>(output[i]));
      EXPECT_EQ(std::get<2>(input[i]), std::get<2>(output[i]));
      EXPECT_EQ(std::get<3>(input[i]), std::get<3>(output[i]));
    }
  }

  auto desc = DumpEdgeTableLegacy(*this->edge_table, *ckp);
  this->edge_table.reset();

  this->ConstructEdgeTable(src_label_, dst_label_, edge_label_str_int_);
  this->OpenEdgeTable(ckp, desc, MemoryLevel::kSyncToFile);
  this->ExpectUnbundledStats(edge_num, ExpectedBatchInsertCapacity(edge_num));
  {
    std::vector<int64_t> srcs, dsts;
    this->OutputOutgoingEndpoints(srcs, dsts, 0);
    ASSERT_EQ(srcs.size(), edge_num);
    ASSERT_EQ(dsts.size(), edge_num);
    std::vector<std::string_view> data0;
    std::vector<int> data1;
    this->OutputOutgoingEdgeData<std::string_view>(data0, 0, 0);
    ASSERT_EQ(data0.size(), edge_num);
    this->OutputOutgoingEdgeData<int>(data1, 0, 1);
    ASSERT_EQ(data1.size(), edge_num);
    std::vector<std::tuple<int64_t, int64_t, std::string_view, int>> output;
    for (size_t i = 0; i < edge_num; ++i) {
      output.emplace_back(srcs[i], dsts[i], data0[i], data1[i]);
    }
    std::sort(output.begin(), output.end());
    for (size_t i = 0; i < edge_num; ++i) {
      EXPECT_EQ(std::get<0>(input[i]), std::get<0>(output[i]));
      EXPECT_EQ(std::get<1>(input[i]), std::get<1>(output[i]));
      EXPECT_EQ(std::get<2>(input[i]), std::get<2>(output[i]));
      EXPECT_EQ(std::get<3>(input[i]), std::get<3>(output[i]));
    }
  }
  {
    std::vector<int64_t> srcs, dsts;
    this->OutputIncomingEndpoints(srcs, dsts, 0);
    ASSERT_EQ(srcs.size(), edge_num);
    ASSERT_EQ(dsts.size(), edge_num);
    std::vector<std::string_view> data0;
    this->OutputIncomingEdgeData<std::string_view>(data0, 0, 0);
    ASSERT_EQ(data0.size(), edge_num);
    std::vector<int> data1;
    this->OutputIncomingEdgeData<int>(data1, 0, 1);
    ASSERT_EQ(data1.size(), edge_num);
    std::vector<std::tuple<int64_t, int64_t, std::string_view, int>> output;
    for (size_t i = 0; i < edge_num; ++i) {
      output.emplace_back(srcs[i], dsts[i], data0[i], data1[i]);
    }
    std::sort(output.begin(), output.end());
    for (size_t i = 0; i < edge_num; ++i) {
      EXPECT_EQ(std::get<0>(input[i]), std::get<0>(output[i]));
      EXPECT_EQ(std::get<1>(input[i]), std::get<1>(output[i]));
      EXPECT_EQ(std::get<2>(input[i]), std::get<2>(output[i]));
      EXPECT_EQ(std::get<3>(input[i]), std::get<3>(output[i]));
    }
  }
}

TEST_F(EdgeTableTest, TestCountEdgeNum) {
  auto ckp = make_checkpoint(workspace());

  int64_t src_num = 1000;
  int64_t dst_num = 1000;
  size_t edge_num = 20000;

  auto src_list = generate_random_vertices<int64_t>(src_num, edge_num);
  auto dst_list = generate_random_vertices<int64_t>(dst_num, edge_num);

  auto data_list = generate_random_data<int>(edge_num);

  auto src_arrs = split_column_to_chunks(src_list, 10);
  auto dst_arrs = split_column_to_chunks(dst_list, 10);
  auto data_arrs = split_column_to_chunks(data_list, 10);

  auto batches = convert_to_data_chunks({src_arrs, dst_arrs, data_arrs});

  this->InitIndexers(*ckp, src_num, dst_num);
  this->ConstructEdgeTable(src_label_, dst_label_, edge_label_int_);
  this->OpenEdgeTable(ckp, neug::CheckpointManifest(),
                      neug::MemoryLevel::kSyncToFile);
  this->BatchInsert(std::move(batches));

  EXPECT_EQ(this->edge_table->EdgeNum(), edge_num);
  this->ExpectBundledStats(edge_num);
}

TEST_F(EdgeTableTest, TestDeleteEdge) {
  auto ckp = make_checkpoint(workspace());

  int64_t src_num = 100;
  int64_t dst_num = 100;
  size_t edge_num = 1000;

  // auto src_list = generate_random_vertices<int64_t>(src_num, edge_num);
  // auto dst_list = generate_random_vertices<int64_t>(dst_num, edge_num);
  std::vector<int64_t> src_list, dst_list;
  for (size_t i = 0; i < edge_num; ++i) {
    src_list.push_back(i % src_num);
    dst_list.push_back((i + 1 + (i / dst_num)) % dst_num);
  }

  auto data_list = generate_random_data<int>(edge_num);

  auto src_arrs = split_column_to_chunks(src_list, 10);
  auto dst_arrs = split_column_to_chunks(dst_list, 10);
  auto data_arrs = split_column_to_chunks(data_list, 10);

  auto batches = convert_to_data_chunks({src_arrs, dst_arrs, data_arrs});

  this->InitIndexers(*ckp, src_num, dst_num);
  this->ConstructEdgeTable(src_label_, dst_label_, edge_label_int_);
  this->OpenEdgeTable(ckp, neug::CheckpointManifest(),
                      neug::MemoryLevel::kSyncToFile);
  this->BatchInsert(std::move(batches));
  this->ExpectBundledStats(edge_num);
  auto oe_view = this->edge_table->get_outgoing_view(neug::MAX_TIMESTAMP);
  auto ie_view = this->edge_table->get_incoming_view(neug::MAX_TIMESTAMP);
  neug::Allocator delete_alloc(neug::MemoryLevel::kInMemory, allocator_dir_);

  size_t delete_count = 0;
  for (size_t i = 0; i < edge_num; ++i) {
    if (i % 10 == 0) {
      neug::vid_t src_lid = GetSrcLid(neug::Value::INT64(src_list[i]));
      neug::vid_t dst_lid = GetDstLid(neug::Value::INT64(dst_list[i]));
      auto es = oe_view.get_edges(src_lid);
      auto is = ie_view.get_edges(dst_lid);
      for (auto it = es.begin(); it != es.end(); ++it) {
        if (it.get_vertex() == dst_lid) {
          auto another_offset = neug::fuzzy_search_offset_from_nbr_list(
              is, src_lid, it.get_data_ptr(), DataTypeId::kInt32);
          auto oe_offset = (reinterpret_cast<const char*>(it.get_nbr_ptr()) -
                            reinterpret_cast<const char*>(es.start_ptr)) /
                           es.cfg.stride;
          this->edge_table->DeleteEdge(src_lid, dst_lid, oe_offset,
                                       another_offset, neug::MAX_TIMESTAMP);
          delete_count++;
        }
      }
    }
  }

  std::vector<int64_t> srcs, dsts;
  this->OutputOutgoingEndpoints(srcs, dsts, neug::MAX_TIMESTAMP);
  ASSERT_EQ(srcs.size(), edge_num - delete_count);
  ASSERT_EQ(dsts.size(), edge_num - delete_count);
  this->ExpectBundledStats(edge_num - delete_count);

  // Test delete edge with soft delete, and revert.
  size_t soft_delete_todo = std::max(100, (int32_t) srcs.size() / 10);
  std::vector<std::tuple<vid_t, vid_t, int32_t, int32_t>> soft_deleted_edges;
  for (neug::vid_t src_lid = 0; src_lid < this->src_indexer.size() &&
                                soft_deleted_edges.size() < soft_delete_todo;
       ++src_lid) {
    auto es = oe_view.get_edges(src_lid);
    for (auto it = es.begin(); it != es.end(); ++it) {
      auto dst_lid = it.get_vertex();
      auto is = ie_view.get_edges(dst_lid);
      auto another_offset = neug::fuzzy_search_offset_from_nbr_list(
          is, src_lid, it.get_data_ptr(), DataTypeId::kInt32);
      auto oe_offset = (reinterpret_cast<const char*>(it.get_nbr_ptr()) -
                        reinterpret_cast<const char*>(es.start_ptr)) /
                       es.cfg.stride;
      this->edge_table->DeleteEdge(src_lid, dst_lid, oe_offset, another_offset,
                                   neug::MAX_TIMESTAMP);
      soft_deleted_edges.emplace_back(src_lid, dst_lid, oe_offset,
                                      another_offset);
      break;
    }
  }

  {
    std::vector<int64_t> tmp_srcs, tmp_dsts;
    this->OutputOutgoingEndpoints(tmp_srcs, tmp_dsts, neug::MAX_TIMESTAMP);
    ASSERT_EQ(tmp_srcs.size(),
              edge_num - delete_count - soft_deleted_edges.size());
    ASSERT_EQ(tmp_dsts.size(),
              edge_num - delete_count - soft_deleted_edges.size());
    this->ExpectBundledStats(edge_num - delete_count -
                             soft_deleted_edges.size());
  }
}

TEST_F(EdgeTableTest, TestBatchAddEdgesBundled) {
  auto ckp = make_checkpoint(workspace());
  int64_t src_num = 100;
  int64_t dst_num = 100;
  size_t edge_num = 1000;

  auto src_list = generate_random_vertices<int64_t>(src_num, edge_num);
  auto dst_list = generate_random_vertices<int64_t>(dst_num, edge_num);
  auto data_list = generate_random_data<int>(edge_num);
  auto src_arrs = split_column_to_chunks(src_list, 10);
  auto dst_arrs = split_column_to_chunks(dst_list, 10);
  auto data_arrs = split_column_to_chunks(data_list, 10);
  auto batches = convert_to_data_chunks({src_arrs, dst_arrs, data_arrs});

  this->InitIndexers(*ckp, src_num, dst_num);
  this->ConstructEdgeTable(src_label_, dst_label_, edge_label_int_);
  this->OpenEdgeTableInMemory(ckp, neug::CheckpointManifest(), src_num,
                              dst_num);
  this->ExpectBundledStats(0);
  this->BatchInsert(std::move(batches));
  EXPECT_EQ(this->edge_table->EdgeNum(), edge_num);
  this->ExpectBundledStats(edge_num);

  // Generate more edges
  int64_t more_edge_num = 50;
  auto more_src_list = generate_random_vertices<neug::vid_t>(
      this->src_indexer.size(), more_edge_num);
  auto more_dst_list = generate_random_vertices<neug::vid_t>(
      this->dst_indexer.size(), more_edge_num);
  auto more_data_list = generate_random_data<int>(more_edge_num);
  std::vector<std::vector<neug::Value>> edge_data;
  for (size_t i = 0; i < more_edge_num; ++i) {
    edge_data.push_back({neug::Value::INT32(more_data_list[i])});
  }

  // Insert more edges

  this->edge_table->BatchAddEdges(more_src_list, more_dst_list, edge_data);
  this->ExpectBundledStats(edge_num + more_edge_num);
  std::vector<int64_t> srcs, dsts;
  this->OutputOutgoingEndpoints(srcs, dsts, neug::MAX_TIMESTAMP);
  ASSERT_EQ(srcs.size(), edge_num + more_edge_num);
  ASSERT_EQ(dsts.size(), edge_num + more_edge_num);
}

TEST_F(EdgeTableTest, TestBatchAddEdgesUnbundled) {
  auto ckp = make_checkpoint(workspace());
  int64_t src_num = 100;
  int64_t dst_num = 100;
  size_t edge_num = 5001;

  auto src_list = generate_random_vertices<int64_t>(src_num, edge_num);
  auto dst_list = generate_random_vertices<int64_t>(dst_num, edge_num);
  auto data0_list = generate_random_data<std::string>(edge_num);
  auto data1_list = generate_random_data<int>(edge_num);
  auto src_arrs = split_column_to_chunks(src_list, 10);
  auto dst_arrs = split_column_to_chunks(dst_list, 10);
  auto data0_arrs = split_column_to_chunks(data0_list, 10);
  auto data1_arrs = split_column_to_chunks(data1_list, 10);
  auto batches =
      convert_to_data_chunks({src_arrs, dst_arrs, data0_arrs, data1_arrs});
  this->InitIndexers(*ckp, src_num, dst_num);
  this->ConstructEdgeTable(src_label_, dst_label_, edge_label_str_int_);
  this->OpenEdgeTableInMemory(ckp, neug::CheckpointManifest(), src_num,
                              dst_num);
  this->ExpectUnbundledStats(0, 0);
  this->BatchInsert(std::move(batches));
  EXPECT_EQ(this->edge_table->EdgeNum(), edge_num);
  this->ExpectUnbundledStats(edge_num, ExpectedBatchInsertCapacity(edge_num));

  // Generate more edges
  int64_t more_edge_num = 50;
  auto more_src_list = generate_random_vertices<neug::vid_t>(
      this->src_indexer.size(), more_edge_num);
  auto more_dst_list = generate_random_vertices<neug::vid_t>(
      this->dst_indexer.size(), more_edge_num);
  auto more_data_list0 = generate_random_data<std::string>(more_edge_num);
  auto more_data_list1 = generate_random_data<int>(more_edge_num);
  std::vector<std::vector<neug::Value>> edge_data;
  for (size_t i = 0; i < more_edge_num; ++i) {
    edge_data.push_back({neug::Value::STRING(more_data_list0[i]),
                         neug::Value::INT32(more_data_list1[i])});
  }

  // Insert more edges

  this->edge_table->BatchAddEdges(more_src_list, more_dst_list, edge_data);
  this->ExpectUnbundledStats(
      edge_num + more_edge_num,
      ExpectedBatchInsertCapacity(edge_num + more_edge_num));
  std::vector<int64_t> srcs, dsts;
  this->OutputOutgoingEndpoints(srcs, dsts, neug::MAX_TIMESTAMP);
  ASSERT_EQ(srcs.size(), edge_num + more_edge_num);
  ASSERT_EQ(dsts.size(), edge_num + more_edge_num);
}

TEST_F(EdgeTableTest, SupplierBatchInsertKeepsMinimumGrowthHeadroom) {
  auto ckp = make_checkpoint(workspace());
  constexpr int64_t vertex_num = 100;
  this->InitIndexers(*ckp, vertex_num, vertex_num);
  this->ConstructEdgeTable(src_label_, dst_label_, edge_label_str_int_);
  this->OpenEdgeTableInMemory(ckp, neug::CheckpointManifest(), vertex_num,
                              vertex_num);

  auto generate_batches = [&](size_t edge_num) {
    auto src_list = generate_random_vertices<int64_t>(vertex_num, edge_num);
    auto dst_list = generate_random_vertices<int64_t>(vertex_num, edge_num);
    auto string_data = generate_random_data<std::string>(edge_num);
    auto int_data = generate_random_data<int>(edge_num);
    return convert_to_data_chunks({split_column_to_chunks(src_list, 10),
                                   split_column_to_chunks(dst_list, 10),
                                   split_column_to_chunks(string_data, 10),
                                   split_column_to_chunks(int_data, 10)});
  };

  constexpr size_t first_batch_size = 5001;
  constexpr size_t second_batch_size = 50;
  this->BatchInsert(generate_batches(first_batch_size));
  this->ExpectUnbundledStats(first_batch_size,
                             ExpectedBatchInsertCapacity(first_batch_size));

  this->BatchInsert(generate_batches(second_batch_size));
  const size_t total_size = first_batch_size + second_batch_size;
  this->ExpectUnbundledStats(total_size,
                             ExpectedBatchInsertCapacity(total_size));
}

TEST_F(EdgeTableTest, TestAddEdgeAndDelete) {
  // Test add with AddEdge()
  auto ckp = make_checkpoint(workspace());
  int64_t src_num = 10;
  int64_t dst_num = 10;
  int64_t edge_num = 100;
  this->InitIndexers(*ckp, src_num, dst_num);
  this->ConstructEdgeTable(src_label_, dst_label_, edge_label_int_);
  this->OpenEdgeTableInMemory(ckp, neug::CheckpointManifest(), src_num,
                              dst_num);
  std::vector<neug::vid_t> src_lids, dst_lids;
  std::vector<int64_t> src_oids =
      generate_random_vertices<int64_t>(src_num, edge_num);
  std::vector<int64_t> dst_oids =
      generate_random_vertices<int64_t>(dst_num, edge_num);
  for (auto src_oid : src_oids) {
    neug::vid_t src_lid =
        this->src_indexer.insert(neug::Value::INT64(src_oid), true);
    src_lids.push_back(src_lid);
  }
  for (auto dst_oid : dst_oids) {
    neug::vid_t dst_lid =
        this->dst_indexer.insert(neug::Value::INT64(dst_oid), true);
    dst_lids.push_back(dst_lid);
  }
  this->edge_table->EnsureCapacity(this->src_indexer.size(),
                                   this->dst_indexer.size());
  this->ExpectBundledStats(0);
  std::vector<std::vector<neug::Value>> edge_data;
  for (size_t i = 0; i < src_lids.size(); ++i) {
    edge_data.push_back({neug::Value::INT32(static_cast<int>(i))});
  }

  neug::Allocator allocator(neug::MemoryLevel::kInMemory, allocator_dir_);

  size_t edge_count = 0;
  for (size_t i = 0; i < src_lids.size(); ++i) {
    this->edge_table->AddEdge(src_lids[i], dst_lids[i], edge_data[i], 0,
                              allocator, false);
    edge_count++;
  }
  EXPECT_EQ(edge_count, src_lids.size());
  this->ExpectBundledStats(edge_num);
  std::vector<int64_t> srcs, dsts;
  this->OutputOutgoingEndpoints(srcs, dsts, neug::MAX_TIMESTAMP);
  ASSERT_EQ(srcs.size(), edge_num);
  ASSERT_EQ(dsts.size(), edge_num);

  auto oe_view = this->edge_table->get_outgoing_view(neug::MAX_TIMESTAMP);
  auto ie_view = this->edge_table->get_incoming_view(neug::MAX_TIMESTAMP);
  std::vector<std::tuple<vid_t, vid_t, int32_t, int32_t>> edges_to_delete;
  for (neug::vid_t vid = 0; vid < this->src_indexer.size(); ++vid) {
    auto es = oe_view.get_edges(vid);
    for (auto it = es.begin(); it != es.end(); ++it) {
      if (it.get_vertex() % 2 == 0) {
        auto oe_offset = (reinterpret_cast<const char*>(it.get_nbr_ptr()) -
                          reinterpret_cast<const char*>(es.start_ptr)) /
                         es.cfg.stride;
        auto is = ie_view.get_edges(it.get_vertex());
        auto another_offset = neug::fuzzy_search_offset_from_nbr_list(
            is, vid, it.get_data_ptr(), DataTypeId::kInt32);
        edges_to_delete.emplace_back(
            std::make_tuple(vid, it.get_vertex(), oe_offset, another_offset));
        EXPECT_NE(oe_offset, std::numeric_limits<int32_t>::max());
        EXPECT_NE(another_offset, std::numeric_limits<int32_t>::max());
        this->edge_table->DeleteEdge(vid, it.get_vertex(), oe_offset,
                                     another_offset, neug::MAX_TIMESTAMP);
      }
    }
  }

  srcs.clear();
  dsts.clear();
  this->OutputOutgoingEndpoints(srcs, dsts, neug::MAX_TIMESTAMP);
  ASSERT_EQ(srcs.size(), edge_num - edges_to_delete.size());
  ASSERT_EQ(dsts.size(), edge_num - edges_to_delete.size());
  this->ExpectBundledStats(edge_num - edges_to_delete.size());
  srcs.clear();
  dsts.clear();
  this->OutputIncomingEndpoints(srcs, dsts, neug::MAX_TIMESTAMP);
  ASSERT_EQ(srcs.size(), edge_num - edges_to_delete.size());
  ASSERT_EQ(dsts.size(), edge_num - edges_to_delete.size());

  // Test Delete multiple same edges with different timestamp.
  for (timestamp_t ts = 1; ts < 10; ++ts) {
    this->edge_table->AddEdge(0, 1, edge_data[0], ts, allocator, false);
  }
  this->ExpectBundledStats(edge_num + 9);
  std::vector<
      std::pair<std::tuple<vid_t, vid_t, int32_t, int32_t>, timestamp_t>>
      multi_edges_to_delete;
  oe_view = this->edge_table->get_outgoing_view(neug::MAX_TIMESTAMP);
  ie_view = this->edge_table->get_incoming_view(neug::MAX_TIMESTAMP);
  auto oes = oe_view.get_edges(0);
  auto ies = ie_view.get_edges(1);
  for (auto it = ies.begin(); it != ies.end(); ++it) {
    if (it.get_vertex() == 0 && it.get_timestamp() % 2 == 1) {
      auto ie_offset = (reinterpret_cast<const char*>(it.get_nbr_ptr()) -
                        reinterpret_cast<const char*>(ies.start_ptr)) /
                       ies.cfg.stride;
      auto oe_offset = neug::fuzzy_search_offset_from_nbr_list(
          oes, 1, it.get_data_ptr(), DataTypeId::kInt32);
      EXPECT_NE(oe_offset, std::numeric_limits<int32_t>::max());
      EXPECT_NE(ie_offset, std::numeric_limits<int32_t>::max());
      multi_edges_to_delete.emplace_back(
          std::make_tuple(0, 1, oe_offset, ie_offset), it.get_timestamp());
      this->edge_table->DeleteEdge(0, 1, oe_offset, ie_offset,
                                   it.get_timestamp());
    }
  }
  auto view_after_delete =
      this->edge_table->get_incoming_view(neug::MAX_TIMESTAMP);
  auto es_after_delete = view_after_delete.get_edges(1);
  for (auto it = es_after_delete.begin(); it != es_after_delete.end(); ++it) {
    EXPECT_FALSE(it.get_vertex() == 0 && it.get_timestamp() % 2 == 1);
  }
  this->ExpectBundledStats(edge_num + 9 - multi_edges_to_delete.size());
}

TEST_F(EdgeTableTest, TestAddEdgeDeleteUnbundled) {
  // Test add with AddEdge()
  auto ckp = make_checkpoint(workspace());
  int64_t src_num = 10;
  int64_t dst_num = 10;
  int64_t edge_num = 100;
  this->InitIndexers(*ckp, src_num, dst_num);
  this->ConstructEdgeTable(src_label_, dst_label_, edge_label_str_int_);
  this->OpenEdgeTableInMemory(ckp, neug::CheckpointManifest(), src_num,
                              dst_num);
  std::vector<neug::vid_t> src_lids, dst_lids;
  std::vector<int64_t> src_oids =
      generate_random_vertices<int64_t>(src_num, edge_num);
  std::vector<int64_t> dst_oids =
      generate_random_vertices<int64_t>(dst_num, edge_num);
  for (auto src_oid : src_oids) {
    neug::vid_t src_lid =
        this->src_indexer.insert(neug::Value::INT64(src_oid), true);
    src_lids.push_back(src_lid);
  }
  for (auto dst_oid : dst_oids) {
    neug::vid_t dst_lid =
        this->dst_indexer.insert(neug::Value::INT64(dst_oid), true);
    dst_lids.push_back(dst_lid);
  }
  this->edge_table->EnsureCapacity(this->src_indexer.size(),
                                   this->dst_indexer.size());
  this->ExpectUnbundledStats(0, 0);
  std::vector<std::vector<neug::Value>> edge_data;
  for (size_t i = 0; i < src_lids.size(); ++i) {
    edge_data.push_back({neug::Value::STRING("edge_data"),
                         neug::Value::INT32(static_cast<int>(i))});
  }

  neug::Allocator allocator(neug::MemoryLevel::kInMemory, allocator_dir_);

  size_t edge_count = 0;
  this->edge_table->EnsureCapacity(edge_data.size());
  this->ExpectUnbundledStats(0, 4096);
  for (size_t i = 0; i < src_lids.size(); ++i) {
    this->edge_table->AddEdge(src_lids[i], dst_lids[i], edge_data[i], 0,
                              allocator, false);
    edge_count++;
  }
  EXPECT_EQ(edge_count, src_lids.size());
  this->ExpectUnbundledStats(edge_num, 4096);
  std::vector<int64_t> srcs, dsts;
  this->OutputOutgoingEndpoints(srcs, dsts, neug::MAX_TIMESTAMP);
  ASSERT_EQ(srcs.size(), edge_num);
  ASSERT_EQ(dsts.size(), edge_num);

  auto oe_view = this->edge_table->get_outgoing_view(neug::MAX_TIMESTAMP);
  auto ie_view = this->edge_table->get_incoming_view(neug::MAX_TIMESTAMP);
  std::vector<size_t> deleted_edge_indices;
  size_t cur_index = 0;
  for (size_t i = 0; i < src_lids.size(); ++i) {
    auto es = oe_view.get_edges(src_lids[i]);
    for (auto it = es.begin(); it != es.end(); ++it) {
      if (it.get_vertex() == dst_lids[i] && (cur_index % 10 == 0)) {
        auto is = ie_view.get_edges(dst_lids[i]);
        auto oe_offset = (reinterpret_cast<const char*>(it.get_nbr_ptr()) -
                          reinterpret_cast<const char*>(es.start_ptr)) /
                         es.cfg.stride;
        auto another_offset = neug::fuzzy_search_offset_from_nbr_list(
            is, src_lids[i], it.get_data_ptr(), DataTypeId::kUInt64);
        this->edge_table->DeleteEdge(src_lids[i], dst_lids[i], oe_offset,
                                     another_offset, neug::MAX_TIMESTAMP);
        deleted_edge_indices.push_back(cur_index);
      }
      cur_index++;
    }
  }
  std::vector<int64_t> srcs_after_delete, dsts_after_delete;
  this->OutputOutgoingEndpoints(srcs_after_delete, dsts_after_delete,
                                neug::MAX_TIMESTAMP);
  ASSERT_EQ(srcs_after_delete.size(), edge_num - deleted_edge_indices.size());
  ASSERT_EQ(dsts_after_delete.size(), edge_num - deleted_edge_indices.size());
  this->ExpectUnbundledStats(edge_num, 4096);
  for (size_t i = 0, j = 0; i < edge_num; ++i) {
    if (j < deleted_edge_indices.size() && i == deleted_edge_indices[j]) {
      j++;
      continue;
    }
    EXPECT_EQ(srcs[i], srcs_after_delete[i - j]);
    EXPECT_EQ(dsts[i], dsts_after_delete[i - j]);
  }
}

TEST_F(EdgeTableTest, TestEdgeTableCompaction) {
  auto ckp = make_checkpoint(workspace());
  int64_t src_num = 100;
  int64_t dst_num = 100;
  int64_t edge_num = 1000;
  this->InitIndexers(*ckp, src_num, dst_num);
  this->ConstructEdgeTable(src_label_, dst_label_, edge_label_int_);
  this->OpenEdgeTableInMemory(ckp, neug::CheckpointManifest(), src_num,
                              dst_num);
  std::vector<neug::vid_t> src_lids, dst_lids;
  std::vector<int64_t> src_oids =
      generate_random_vertices<int64_t>(src_num, edge_num);
  std::vector<int64_t> dst_oids =
      generate_random_vertices<int64_t>(dst_num, edge_num);
  for (auto src_oid : src_oids) {
    neug::vid_t src_lid =
        this->src_indexer.insert(neug::Value::INT64(src_oid), true);
    src_lids.push_back(src_lid);
  }
  for (auto dst_oid : dst_oids) {
    neug::vid_t dst_lid =
        this->dst_indexer.insert(neug::Value::INT64(dst_oid), true);
    dst_lids.push_back(dst_lid);
  }
  this->edge_table->EnsureCapacity(this->src_indexer.size(),
                                   this->dst_indexer.size());
  this->ExpectBundledStats(0);
  std::vector<std::vector<neug::Value>> edge_data;
  for (size_t i = 0; i < src_lids.size(); ++i) {
    edge_data.push_back({neug::Value::INT32(static_cast<int>(i))});
  }

  neug::Allocator allocator(neug::MemoryLevel::kInMemory, allocator_dir_);
  for (size_t i = 0; i < src_lids.size(); ++i) {
    this->edge_table->AddEdge(src_lids[i], dst_lids[i], edge_data[i], 0,
                              allocator, false);
  }
  this->ExpectBundledStats(edge_num);
  auto oe_view = this->edge_table->get_outgoing_view(neug::MAX_TIMESTAMP);
  auto ie_view = this->edge_table->get_incoming_view(neug::MAX_TIMESTAMP);
  size_t delete_count = 0;
  std::vector<std::tuple<neug::vid_t, neug::vid_t, int32_t, int32_t>>
      edges_to_delete;
  for (size_t i = 0; i < src_lids.size(); i += 3) {
    auto oe_edges = oe_view.get_edges(src_lids[i]);
    auto ie_edges = ie_view.get_edges(dst_lids[i]);
    for (auto it = oe_edges.begin(); it != oe_edges.end(); ++it) {
      auto oe_offset = (reinterpret_cast<const char*>(it.get_nbr_ptr()) -
                        reinterpret_cast<const char*>(oe_edges.start_ptr)) /
                       oe_edges.cfg.stride;
      auto ie_offset = neug::fuzzy_search_offset_from_nbr_list(
          ie_edges, src_lids[i], it.get_data_ptr(), DataTypeId::kInt32);
      if (ie_offset == std::numeric_limits<int32_t>::max()) {
        FAIL() << "Cannot find reverse edge!";
      }
      edges_to_delete.emplace_back(
          std::make_tuple(src_lids[i], dst_lids[i], oe_offset, ie_offset));
      this->edge_table->DeleteEdge(src_lids[i], dst_lids[i], oe_offset,
                                   ie_offset, 0);
      delete_count++;
    }
  }
  this->ExpectBundledStats(edge_num - delete_count);
  this->edge_table->Compact(std::nullopt);
  this->ExpectBundledStats(edge_num - delete_count);
  size_t edge_count = 0;
  for (size_t i = 0; i < dst_lids.size(); ++i) {
    auto edges = ie_view.get_edges(dst_lids[i]);
    for (auto it = edges.begin(); it != edges.end(); ++it) {
      edge_count++;
    }
  }
  EXPECT_EQ(edge_count, edge_num - delete_count);
}

TEST_F(EdgeTableTest, TestUpdateEdgeData) {
  auto ckp = make_checkpoint(workspace());
  int64_t src_num = 10;
  int64_t dst_num = 10;
  int64_t edge_num = 100;
  this->InitIndexers(*ckp, src_num, dst_num);
  this->ConstructEdgeTable(src_label_, dst_label_, edge_label_str_int_);
  this->OpenEdgeTableInMemory(ckp, neug::CheckpointManifest(), src_num,
                              dst_num);
  std::vector<neug::vid_t> src_lids, dst_lids;
  std::vector<int64_t> src_oids =
      generate_random_vertices<int64_t>(src_num, edge_num);
  std::vector<int64_t> dst_oids =
      generate_random_vertices<int64_t>(dst_num, edge_num);
  for (auto src_oid : src_oids) {
    neug::vid_t src_lid =
        this->src_indexer.insert(neug::Value::INT64(src_oid), true);
    src_lids.push_back(src_lid);
  }
  for (auto dst_oid : dst_oids) {
    neug::vid_t dst_lid =
        this->dst_indexer.insert(neug::Value::INT64(dst_oid), true);
    dst_lids.push_back(dst_lid);
  }
  this->edge_table->EnsureCapacity(this->src_indexer.size(),
                                   this->dst_indexer.size());
  this->ExpectUnbundledStats(0, 0);
  std::vector<std::vector<neug::Value>> edge_data;
  for (size_t i = 0; i < src_lids.size(); ++i) {
    edge_data.push_back({neug::Value::STRING("old_data"),
                         neug::Value::INT32(static_cast<int>(0))});
  }

  this->edge_table->EnsureCapacity(edge_data.size());
  this->ExpectUnbundledStats(0, 4096);
  neug::Allocator allocator(neug::MemoryLevel::kInMemory, allocator_dir_);
  for (size_t i = 0; i < src_lids.size(); ++i) {
    this->edge_table->AddEdge(src_lids[i], dst_lids[i], edge_data[i], 0,
                              allocator, false);
  }
  this->ExpectUnbundledStats(edge_num, 4096);
  std::vector<neug::Value> new_data = {
      neug::Value::STRING(std::string("new_data")),
      neug::Value::INT32(static_cast<int>(1))};
  auto oe_view = this->edge_table->get_outgoing_view(neug::MAX_TIMESTAMP);
  auto ie_view = this->edge_table->get_incoming_view(neug::MAX_TIMESTAMP);
  auto ed_accessor_0 = this->edge_table->get_edge_data_accessor(0);
  auto ed_accessor_1 = this->edge_table->get_edge_data_accessor(1);
  for (size_t i = 0; i < src_lids.size(); ++i) {
    auto oe_edges = oe_view.get_edges(src_lids[i]);
    auto ie_edges = ie_view.get_edges(dst_lids[i]);
    for (auto it = oe_edges.begin(); it != oe_edges.end(); ++it) {
      assert(reinterpret_cast<const uint64_t*>(it.get_data_ptr()) != nullptr);
      auto another_offset = neug::fuzzy_search_offset_from_nbr_list(
          ie_edges, src_lids[i], it.get_data_ptr(), DataTypeId::kUInt64);
      auto another_iter = ie_edges.begin();
      another_iter += another_offset;
      if (another_iter.get_nbr_ptr() == nullptr) {
        FAIL() << "Cannot find reverse edge!";
      }
      ed_accessor_0.set_data(it, new_data[0], 0);
      ed_accessor_1.set_data(it, new_data[1], 0);
    }
  }
  for (size_t i = 0; i < src_lids.size(); ++i) {
    auto oe_edges = oe_view.get_edges(src_lids[i]);
    for (auto it = oe_edges.begin(); it != oe_edges.end(); ++it) {
      auto str_data = ed_accessor_0.get_data(it);
      auto int_data = ed_accessor_1.get_data(it);
      CHECK_EQ(int_data.GetValue<int32_t>(), 1);
      CHECK_EQ(str_data.GetValue<std::string>(),
               new_data[0].GetValue<std::string>());
    }
  }
}

TEST_F(EdgeTableTest, TestUpdateEdgePropertyAfterDeletion) {
  // Regression test for issue #922: updating a freshly inserted edge whose
  // source vertex already has a deleted (tombstoned) outgoing edge must
  // resolve the raw adjacency-list slot offset, not a visible-edge ordinal.
  auto ckp = make_checkpoint(workspace());
  int64_t src_num = 2;
  int64_t dst_num = 2;
  this->InitIndexers(*ckp, src_num, dst_num);
  this->ConstructEdgeTable(src_label_, dst_label_, edge_label_str_int_);
  this->OpenEdgeTableInMemory(ckp, neug::CheckpointManifest(), src_num,
                              dst_num);
  this->edge_table->EnsureCapacity(this->src_indexer.size(),
                                   this->dst_indexer.size());
  this->ExpectUnbundledStats(0, 0);
  this->edge_table->EnsureCapacity(8);
  neug::Allocator allocator(neug::MemoryLevel::kInMemory, allocator_dir_);

  const neug::vid_t src = 0;
  const neug::vid_t dst = 1;
  // Edge e1 occupies raw slot 0; deleting it leaves a tombstone there.
  auto e1 = this->edge_table->AddEdge(
      src, dst, {neug::Value::STRING("e1"), neug::Value::INT32(1)}, 1,
      allocator, false);
  EXPECT_EQ(e1.first, 0);
  this->edge_table->DeleteEdge(src, dst, 0, 0, 2);

  // Edge e2 lands at raw slot 1, right after the tombstone.
  auto e2 = this->edge_table->AddEdge(
      src, dst, {neug::Value::STRING("e2"), neug::Value::INT32(2)}, 3,
      allocator, false);
  EXPECT_EQ(e2.first, 1);

  // Updating through the raw slot offset must succeed. Previously this threw
  // "invalid oe offset": `iter += 1` skipped the tombstone at slot 0, landed
  // on slot 2 (past the end) and failed the end() check.
  this->edge_table->UpdateEdgeProperty(src, dst, e2.first, 0, 0,
                                       neug::Value::STRING("updated"), 3);
  this->edge_table->UpdateEdgeProperty(src, dst, e2.first, 0, 1,
                                       neug::Value::INT32(42), 3);

  // Only e2 remains visible, with the updated properties.
  std::vector<int64_t> srcs, dsts;
  this->OutputOutgoingEndpoints(srcs, dsts, 3);
  ASSERT_EQ(srcs.size(), 1);
  ASSERT_EQ(dsts.size(), 1);

  auto oe_view = this->edge_table->get_outgoing_view(3);
  auto es = oe_view.get_edges(src);
  auto accessor0 = this->edge_table->get_edge_data_accessor(0);
  auto accessor1 = this->edge_table->get_edge_data_accessor(1);
  int visible = 0;
  for (auto it = es.begin(); it != es.end(); ++it) {
    ++visible;
    EXPECT_EQ(accessor0.get_data(it).GetValue<std::string>(), "updated");
    EXPECT_EQ(accessor1.get_data(it).GetValue<int32_t>(), 42);
  }
  EXPECT_EQ(visible, 1);
}

TEST_F(EdgeTableTest, TestUpdateEdgePropertyAfterDeletionBundled) {
  // Bundled counterpart of the issue #922 regression: the update also
  // resolves the incoming-side offset, so both CSR sides must be updated.
  auto ckp = make_checkpoint(workspace());
  int64_t src_num = 2;
  int64_t dst_num = 2;
  this->InitIndexers(*ckp, src_num, dst_num);
  this->ConstructEdgeTable(src_label_, dst_label_, edge_label_int_);
  this->OpenEdgeTableInMemory(ckp, neug::CheckpointManifest(), src_num,
                              dst_num);
  this->edge_table->EnsureCapacity(this->src_indexer.size(),
                                   this->dst_indexer.size());
  this->ExpectBundledStats(0);
  neug::Allocator allocator(neug::MemoryLevel::kInMemory, allocator_dir_);

  const neug::vid_t src = 0;
  const neug::vid_t dst = 1;
  auto e1 = this->edge_table->AddEdge(src, dst, {neug::Value::INT32(1)}, 1,
                                      allocator, false);
  EXPECT_EQ(e1.first, 0);

  // Resolve both offsets of e1, then delete it.
  auto oe_view = this->edge_table->get_outgoing_view(neug::MAX_TIMESTAMP);
  auto ie_view = this->edge_table->get_incoming_view(neug::MAX_TIMESTAMP);
  auto oes = oe_view.get_edges(src);
  auto ies = ie_view.get_edges(dst);
  int32_t e1_oe = INVALID_EDGE_OFFSET;
  int32_t e1_ie = INVALID_EDGE_OFFSET;
  for (auto it = oes.begin(); it != oes.end(); ++it) {
    if (it.get_timestamp() == 1) {
      e1_oe = static_cast<int32_t>(
          (reinterpret_cast<const char*>(it.get_nbr_ptr()) -
           reinterpret_cast<const char*>(oes.start_ptr)) /
          oes.cfg.stride);
      e1_ie = neug::fuzzy_search_offset_from_nbr_list(
          ies, src, it.get_data_ptr(), DataTypeId::kInt32);
    }
  }
  ASSERT_GE(e1_oe, 0);
  ASSERT_GE(e1_ie, 0);
  this->edge_table->DeleteEdge(src, dst, e1_oe, e1_ie, 2);

  // e2 lands at raw slot 1 on both sides.
  auto e2 = this->edge_table->AddEdge(src, dst, {neug::Value::INT32(7)}, 3,
                                      allocator, false);
  EXPECT_EQ(e2.first, 1);

  // Resolve e2's incoming offset the same way the execution layer does.
  auto ies3 = this->edge_table->get_incoming_view(3).get_edges(dst);
  auto e2_ie = neug::fuzzy_search_offset_from_nbr_list(ies3, src, e2.second,
                                                       DataTypeId::kInt32);
  ASSERT_NE(e2_ie, std::numeric_limits<int32_t>::max());

  this->edge_table->UpdateEdgeProperty(src, dst, e2.first, e2_ie, 0,
                                       neug::Value::INT32(99), 3);

  // Both sides see exactly e2 with the updated data.
  auto oes3 = this->edge_table->get_outgoing_view(3).get_edges(src);
  int visible = 0;
  for (auto it = oes3.begin(); it != oes3.end(); ++it) {
    ++visible;
    EXPECT_EQ(*reinterpret_cast<const int32_t*>(it.get_data_ptr()), 99);
  }
  EXPECT_EQ(visible, 1);
  visible = 0;
  for (auto it = ies3.begin(); it != ies3.end(); ++it) {
    ++visible;
    EXPECT_EQ(*reinterpret_cast<const int32_t*>(it.get_data_ptr()), 99);
  }
  EXPECT_EQ(visible, 1);
}

TEST_F(EdgeTableTest, TestAddPropertiesTransitionFromEmptyToBundledUnbundled) {
  auto ckp = make_checkpoint(workspace());
  this->InitIndexers(*ckp, 4, 4);
  this->ConstructEdgeTable(src_label_, dst_label_, edge_label_empty_);
  this->OpenEdgeTableInMemory(ckp, neug::CheckpointManifest(), 4, 4);
  this->ExpectBundledStats(0);

  std::vector<std::pair<int64_t, int64_t>> endpoints = {{0, 1}, {1, 2}, {2, 3}};
  std::vector<int64_t> src_list, dst_list;
  for (const auto& [src_oid, dst_oid] : endpoints) {
    src_list.emplace_back(src_oid);
    dst_list.emplace_back(dst_oid);
  }
  auto src_arrs = split_column_to_chunks(src_list, src_list.size());
  auto dst_arrs = split_column_to_chunks(dst_list, dst_list.size());
  auto batches = convert_to_data_chunks({src_arrs, dst_arrs});
  this->BatchInsert(std::move(batches));
  this->ExpectBundledStats(endpoints.size());

  schema_.AddEdgeProperties("person", "comment", "create0", {"weight"},
                            {neug::DataTypeId::kInt32},
                            {neug::Value::INT32(7)});
  this->edge_table->SetEdgeSchema(
      schema_.get_edge_schema(src_label_, dst_label_, edge_label_empty_));
  this->edge_table->AddProperties(*ckp, {"weight"}, {neug::DataTypeId::kInt32},
                                  {neug::Value::INT32(7)});
  this->ExpectBundledStats(endpoints.size());

  std::vector<int64_t> srcs, dsts;
  this->OutputOutgoingEndpoints(srcs, dsts, neug::MAX_TIMESTAMP);
  ASSERT_EQ(srcs.size(), endpoints.size());
  std::vector<int> weights;
  this->OutputOutgoingEdgeData<int>(weights, neug::MAX_TIMESTAMP, 0);
  ASSERT_EQ(weights.size(), endpoints.size());
  for (auto weight : weights) {
    EXPECT_EQ(weight, 7);
  }

  schema_.AddEdgeProperties("person", "comment", "create0", {"tag"},
                            {neug::DataTypeId::kVarchar},
                            {neug::Value::STRING(std::string("new-tag"))});
  this->edge_table->SetEdgeSchema(
      schema_.get_edge_schema(src_label_, dst_label_, edge_label_empty_));
  this->edge_table->AddProperties(
      *ckp, {"tag"}, {neug::DataTypeId::kVarchar},
      {neug::Value::STRING(std::string("new-tag"))});
  this->ExpectUnbundledStats(endpoints.size(), 4096);

  std::vector<int> weights_after;
  std::vector<std::string_view> tags;
  this->OutputOutgoingEdgeData<int>(weights_after, neug::MAX_TIMESTAMP, 0);
  this->OutputOutgoingEdgeData<std::string_view>(tags, neug::MAX_TIMESTAMP, 1);
  ASSERT_EQ(weights_after.size(), endpoints.size());
  ASSERT_EQ(tags.size(), endpoints.size());
  for (size_t i = 0; i < endpoints.size(); ++i) {
    EXPECT_EQ(weights_after[i], 7);
    EXPECT_EQ(tags[i], "new-tag");
  }
}

TEST_F(EdgeTableTest, TestAddStringPropertyTransitionFromEmptyToUnbundled) {
  auto ckp = make_checkpoint(workspace());
  this->InitIndexers(*ckp, 4, 4);
  this->ConstructEdgeTable(src_label_, dst_label_, edge_label_empty_);
  this->OpenEdgeTableInMemory(ckp, neug::CheckpointManifest(), 4, 4);
  this->ExpectBundledStats(0);

  std::vector<int64_t> src_list = {0, 1, 2};
  std::vector<int64_t> dst_list = {1, 2, 3};
  auto src_arrs = split_column_to_chunks(src_list, src_list.size());
  auto dst_arrs = split_column_to_chunks(dst_list, dst_list.size());
  auto batches = convert_to_data_chunks({src_arrs, dst_arrs});
  this->BatchInsert(std::move(batches));
  this->ExpectBundledStats(src_list.size());

  this->edge_table->SetEdgeSchema(
      schema_.get_edge_schema(src_label_, dst_label_, edge_label_empty_));
  schema_.get_edge_schema(src_label_, dst_label_, edge_label_empty_)
      ->add_properties({"tag"}, {neug::DataTypeId::kVarchar},
                       {neug::Value::STRING(std::string("seed"))});
  this->edge_table->AddProperties(*ckp, {"tag"}, {neug::DataTypeId::kVarchar},
                                  {neug::Value::STRING(std::string("seed"))});
  schema_.get_edge_schema(src_label_, dst_label_, edge_label_empty_)
      ->add_properties({"desc"}, {neug::DataTypeId::kVarchar},
                       {neug::Value::STRING(std::string("unknown"))});
  this->edge_table->AddProperties(
      *ckp, {"desc"}, {neug::DataTypeId::kVarchar},
      {neug::Value::STRING(std::string("unknown"))});
  this->ExpectUnbundledStats(src_list.size(), 4096);

  std::vector<std::string_view> tags, descs;
  this->OutputOutgoingEdgeData<std::string_view>(tags, neug::MAX_TIMESTAMP, 0);
  this->OutputIncomingEdgeData<std::string_view>(descs, neug::MAX_TIMESTAMP, 1);
  ASSERT_EQ(tags.size(), src_list.size());
  for (auto tag : tags) {
    EXPECT_EQ(tag, "seed");
  }
  ASSERT_EQ(descs.size(), dst_list.size());
  for (auto desc : descs) {
    EXPECT_EQ(desc, "unknown");
  }
}

TEST_F(EdgeTableTest,
       TestDeletePropertiesTransitionFromUnbundledToBundledEmpty) {
  auto ckp = make_checkpoint(workspace());
  this->InitIndexers(*ckp, 4, 4);
  this->ConstructEdgeTable(src_label_, dst_label_, edge_label_str_int_);
  this->OpenEdgeTableInMemory(ckp, neug::CheckpointManifest(), 4, 4);
  this->edge_table->EnsureCapacity(this->src_indexer.size(),
                                   this->dst_indexer.size(), 100);
  this->ExpectUnbundledStats(0, 4096);

  std::vector<std::tuple<int64_t, int64_t, std::string, int>> input = {
      {0, 1, "a", 11}, {1, 2, "b", 22}, {2, 3, "c", 33}};
  neug::Allocator allocator(neug::MemoryLevel::kInMemory, allocator_dir_);
  for (const auto& [src_oid, dst_oid, data0, data1] : input) {
    auto src_lid = this->GetSrcLid(neug::Value::INT64(src_oid));
    auto dst_lid = this->GetDstLid(neug::Value::INT64(dst_oid));
    this->edge_table->AddEdge(
        src_lid, dst_lid,
        {neug::Value::STRING(std::string(data0)), neug::Value::INT32(data1)}, 0,
        allocator, false);
  }
  this->ExpectUnbundledStats(input.size(), 4096);

  this->edge_table->DeleteProperties(*ckp, {"data1"});
  schema_.DeleteEdgeProperties("person", "comment", "create3", {"data1"});
  this->edge_table->SetEdgeSchema(
      schema_.get_edge_schema(src_label_, dst_label_, edge_label_str_int_));
  this->ExpectUnbundledStats(input.size(), 4096);

  std::vector<int64_t> srcs, dsts;
  this->OutputOutgoingEndpoints(srcs, dsts, neug::MAX_TIMESTAMP);
  std::vector<std::string_view> remaining_prop;
  this->OutputOutgoingEdgeData<std::string_view>(remaining_prop,
                                                 neug::MAX_TIMESTAMP, 0);
  ASSERT_EQ(srcs.size(), input.size());
  ASSERT_EQ(remaining_prop.size(), input.size());
  std::vector<std::tuple<int64_t, int64_t, std::string>> output;
  for (size_t i = 0; i < srcs.size(); ++i) {
    output.emplace_back(srcs[i], dsts[i], std::string(remaining_prop[i]));
  }
  std::sort(output.begin(), output.end());
  std::vector<std::tuple<int64_t, int64_t, std::string>> expected;
  for (const auto& [src_oid, dst_oid, data0, data1] : input) {
    expected.emplace_back(src_oid, dst_oid, data0);
  }
  std::sort(expected.begin(), expected.end());
  EXPECT_EQ(output, expected);

  this->edge_table->DeleteProperties(*ckp, {"data0"});
  schema_.DeleteEdgeProperties("person", "comment", "create3", {"data0"});
  this->edge_table->SetEdgeSchema(
      schema_.get_edge_schema(src_label_, dst_label_, edge_label_str_int_));
  this->ExpectBundledStats(input.size());

  srcs.clear();
  dsts.clear();
  this->OutputOutgoingEndpoints(srcs, dsts, neug::MAX_TIMESTAMP);
  ASSERT_EQ(srcs.size(), input.size());
  ASSERT_EQ(dsts.size(), input.size());

  {
    auto src_lid = this->GetSrcLid(neug::Value::INT64(3));
    auto dst_lid = this->GetDstLid(neug::Value::INT64(0));
    this->edge_table->AddEdge(src_lid, dst_lid, {}, 0, allocator, false);
  }
  this->ExpectBundledStats(input.size() + 1);
  srcs.clear();
  dsts.clear();
  this->OutputOutgoingEndpoints(srcs, dsts, neug::MAX_TIMESTAMP);
  ASSERT_EQ(srcs.size(), input.size() + 1);
  ASSERT_EQ(dsts.size(), input.size() + 1);
}

TEST_F(EdgeTableTest, TestDeletePropertiesTransitionFromUnbundledToBundled) {
  auto ckp = make_checkpoint(workspace());
  this->InitIndexers(*ckp, 4, 4);
  this->ConstructEdgeTable(src_label_, dst_label_, edge_label_str_int_);
  this->OpenEdgeTableInMemory(ckp, neug::CheckpointManifest(), 4, 4);
  this->edge_table->EnsureCapacity(this->src_indexer.size(),
                                   this->dst_indexer.size(), 100);
  this->ExpectUnbundledStats(0, 4096);

  std::vector<std::tuple<int64_t, int64_t, std::string, int>> input = {
      {0, 1, "a", 11}, {1, 2, "b", 22}, {2, 3, "c", 33}};
  neug::Allocator allocator(neug::MemoryLevel::kInMemory, allocator_dir_);
  for (const auto& [src_oid, dst_oid, data0, data1] : input) {
    auto src_lid = this->GetSrcLid(neug::Value::INT64(src_oid));
    auto dst_lid = this->GetDstLid(neug::Value::INT64(dst_oid));
    this->edge_table->AddEdge(
        src_lid, dst_lid,
        {neug::Value::STRING(data0), neug::Value::INT32(data1)}, 0, allocator,
        false);
  }
  this->ExpectUnbundledStats(input.size(), 4096);

  this->edge_table->DeleteProperties(*ckp, {"data0"});
  schema_.DeleteEdgeProperties("person", "comment", "create3", {"data0"});
  this->edge_table->SetEdgeSchema(
      schema_.get_edge_schema(src_label_, dst_label_, edge_label_str_int_));

  std::vector<int64_t> srcs, dsts;
  this->OutputOutgoingEndpoints(srcs, dsts, neug::MAX_TIMESTAMP);
  std::vector<int> remaining_prop;
  this->OutputOutgoingEdgeData<int>(remaining_prop, neug::MAX_TIMESTAMP, 0);
  ASSERT_EQ(srcs.size(), input.size());
  ASSERT_EQ(remaining_prop.size(), input.size());
  std::vector<std::tuple<int64_t, int64_t, int>> output;
  for (size_t i = 0; i < srcs.size(); ++i) {
    output.emplace_back(srcs[i], dsts[i], remaining_prop[i]);
  }
  std::sort(output.begin(), output.end());
  std::vector<std::tuple<int64_t, int64_t, int>> expected;
  for (const auto& [src_oid, dst_oid, data0, data1] : input) {
    expected.emplace_back(src_oid, dst_oid, data1);
  }
  std::sort(expected.begin(), expected.end());
  EXPECT_EQ(output, expected);

  srcs.clear();
  dsts.clear();
  this->OutputOutgoingEndpoints(srcs, dsts, neug::MAX_TIMESTAMP);
  ASSERT_EQ(srcs.size(), input.size());
  ASSERT_EQ(dsts.size(), input.size());

  this->ExpectBundledStats(input.size());
  {
    auto src_lid = this->GetSrcLid(neug::Value::INT64(3));
    auto dst_lid = this->GetDstLid(neug::Value::INT64(0));
    this->edge_table->AddEdge(src_lid, dst_lid, {neug::Value::INT32(44)}, 0,
                              allocator, false);
  }
  this->ExpectBundledStats(input.size() + 1);
}

TEST_F(EdgeTableTest, TestAddAndDeletePropertiesStayUnbundled) {
  auto ckp = make_checkpoint(workspace());
  this->InitIndexers(*ckp, 4, 4);
  this->ConstructEdgeTable(src_label_, dst_label_, edge_label_str_int_);
  this->OpenEdgeTableInMemory(ckp, neug::CheckpointManifest(), 4, 4);
  this->edge_table->EnsureCapacity(this->src_indexer.size(),
                                   this->dst_indexer.size(), 100);
  this->ExpectUnbundledStats(0, 4096);

  std::vector<std::tuple<int64_t, int64_t, std::string, int>> input = {
      {0, 1, "a", 11}, {1, 2, "b", 22}, {2, 3, "c", 33}};
  neug::Allocator allocator(neug::MemoryLevel::kInMemory, allocator_dir_);
  for (const auto& [src_oid, dst_oid, data0, data1] : input) {
    auto src_lid = this->GetSrcLid(neug::Value::INT64(src_oid));
    auto dst_lid = this->GetDstLid(neug::Value::INT64(dst_oid));
    this->edge_table->AddEdge(
        src_lid, dst_lid,
        {neug::Value::STRING(std::string(data0)), neug::Value::INT32(data1)}, 0,
        allocator, false);
  }
  this->ExpectUnbundledStats(input.size(), 4096);

  schema_.AddEdgeProperties("person", "comment", "create3", {"score"},
                            {neug::DataTypeId::kInt32},
                            {neug::Value::INT32(99)});
  this->edge_table->SetEdgeSchema(
      schema_.get_edge_schema(src_label_, dst_label_, edge_label_str_int_));
  this->edge_table->AddProperties(*ckp, {"score"}, {neug::DataTypeId::kInt32},
                                  {neug::Value::INT32(99)});
  this->ExpectUnbundledStats(input.size(), 4096);

  std::vector<int> score;
  this->OutputOutgoingEdgeData<int>(score, neug::MAX_TIMESTAMP, 2);
  ASSERT_EQ(score.size(), input.size());
  for (auto value : score) {
    EXPECT_EQ(value, 99);
  }

  this->edge_table->DeleteProperties(*ckp, {"score"});
  schema_.DeleteEdgeProperties("person", "comment", "create3", {"score"});
  this->edge_table->SetEdgeSchema(
      schema_.get_edge_schema(src_label_, dst_label_, edge_label_str_int_));
  this->ExpectUnbundledStats(input.size(), 4096);

  std::vector<std::string_view> data0_after;
  std::vector<int> data1_after;
  this->OutputOutgoingEdgeData<std::string_view>(data0_after,
                                                 neug::MAX_TIMESTAMP, 0);
  this->OutputOutgoingEdgeData<int>(data1_after, neug::MAX_TIMESTAMP, 1);
  ASSERT_EQ(data0_after.size(), input.size());
  ASSERT_EQ(data1_after.size(), input.size());
  std::vector<std::tuple<int64_t, int64_t, std::string, int>> output;
  std::vector<int64_t> srcs, dsts;
  this->OutputOutgoingEndpoints(srcs, dsts, neug::MAX_TIMESTAMP);
  for (size_t i = 0; i < srcs.size(); ++i) {
    output.emplace_back(srcs[i], dsts[i], std::string(data0_after[i]),
                        data1_after[i]);
  }
  std::sort(output.begin(), output.end());
  std::sort(input.begin(), input.end());
  EXPECT_EQ(output, input);
}

using Datatypes =
    ::testing::Types<int32_t, uint32_t, int64_t, uint64_t, float, double,
                     neug::Date, neug::DateTime, neug::Interval>;

template <typename T>
class EdgeTableToolsTest : public ::testing::Test {};
TYPED_TEST_SUITE(EdgeTableToolsTest, Datatypes);

TYPED_TEST(EdgeTableToolsTest, TestBatchAddEdges) {
  using EdType = TypeParam;
  const char* var = std::getenv("TEST_PATH");
  std::string test_path = var ? var : "/workspaces/neug/tests";
  std::string resource_path = test_path + "/storage/resources";
  std::shared_ptr<EdgeSchema> edge_schema = std::make_shared<EdgeSchema>();
  edge_schema->ie_mutable = true;
  edge_schema->oe_mutable = true;
  edge_schema->ie_strategy = EdgeStrategy::kMultiple;
  edge_schema->oe_strategy = EdgeStrategy::kMultiple;
  std::vector<std::string> property_name = {"test_property"};

  std::string file_path;
  std::vector<DataType> column_types = {DataTypeId::kUInt32,
                                        DataTypeId::kUInt32};
  std::unordered_map<std::string, std::string> csv_options;
  csv_options.insert({"HEADER", "FALSE"});
  std::vector<std::shared_ptr<IDataChunkSupplier>> suppliers;
  if constexpr (std::is_same_v<EdType, int32_t>) {
    file_path = resource_path + "/edges_i32.csv";
    std::vector<DataType> property_type = {DataTypeId::kInt32};
    column_types.emplace_back(DataTypeId::kInt32);
    edge_schema->add_properties(property_name, property_type);
    suppliers = execution::ops::create_csv_chunk_suppliers(
        file_path, column_types, csv_options);
  } else if constexpr (std::is_same_v<EdType, int64_t>) {
    file_path = resource_path + "/edges_i64.csv";
    std::vector<DataType> property_type = {DataTypeId::kInt64};
    column_types.emplace_back(DataTypeId::kInt64);
    edge_schema->add_properties(property_name, property_type);
    suppliers = execution::ops::create_csv_chunk_suppliers(
        file_path, column_types, csv_options);
  } else if constexpr (std::is_same_v<EdType, uint32_t>) {
    file_path = resource_path + "/edges_u32.csv";
    std::vector<DataType> property_type = {DataTypeId::kUInt32};
    column_types.emplace_back(DataTypeId::kUInt32);
    edge_schema->add_properties(property_name, property_type);
    suppliers = execution::ops::create_csv_chunk_suppliers(
        file_path, column_types, csv_options);
  } else if constexpr (std::is_same_v<EdType, uint64_t>) {
    file_path = resource_path + "/edges_u64.csv";
    std::vector<DataType> property_type = {DataTypeId::kUInt64};
    column_types.emplace_back(DataTypeId::kUInt64);
    edge_schema->add_properties(property_name, property_type);
    suppliers = execution::ops::create_csv_chunk_suppliers(
        file_path, column_types, csv_options);
  } else if constexpr (std::is_same_v<EdType, float>) {
    file_path = resource_path + "/edges_float.csv";
    std::vector<DataType> property_type = {DataTypeId::kFloat};
    column_types.emplace_back(DataTypeId::kFloat);
    edge_schema->add_properties(property_name, property_type);
    suppliers = execution::ops::create_csv_chunk_suppliers(
        file_path, column_types, csv_options);
  } else if constexpr (std::is_same_v<EdType, double>) {
    file_path = resource_path + "/edges_double.csv";
    std::vector<DataType> property_type = {DataTypeId::kDouble};
    column_types.emplace_back(DataTypeId::kDouble);
    edge_schema->add_properties(property_name, property_type);
    suppliers = execution::ops::create_csv_chunk_suppliers(
        file_path, column_types, csv_options);
  } else if constexpr (std::is_same_v<EdType, Date>) {
    file_path = resource_path + "/edges_date.csv";
    std::vector<DataType> property_type = {DataTypeId::kDate};
    column_types.emplace_back(DataTypeId::kDate);
    edge_schema->add_properties(property_name, property_type);
    suppliers = execution::ops::create_csv_chunk_suppliers(
        file_path, column_types, csv_options);
  } else if constexpr (std::is_same_v<EdType, DateTime>) {
    file_path = resource_path + "/edges_datetime.csv";
    std::vector<DataType> property_type = {DataTypeId::kTimestampMs};
    column_types.emplace_back(DataTypeId::kTimestampMs);
    edge_schema->add_properties(property_name, property_type);
    suppliers = execution::ops::create_csv_chunk_suppliers(
        file_path, column_types, csv_options);
  } else if constexpr (std::is_same_v<EdType, Interval>) {
    file_path = resource_path + "/edges_interval.csv";
    std::vector<DataType> property_type = {DataTypeId::kInterval};
    column_types.emplace_back(DataTypeId::kInterval);
    edge_schema->add_properties(property_name, property_type);
    suppliers = execution::ops::create_csv_chunk_suppliers(
        file_path, column_types, csv_options);
  } else {
    FAIL();
  }
  EXPECT_EQ(suppliers.size(), 1);

  CheckpointManager temp_ws;
  temp_ws.Open("/tmp");
  auto temp_ckp = make_checkpoint(temp_ws);

  LFIndexer<vid_t> indexer;
  OpenIndexerLegacy(indexer, *temp_ckp,
                    neug::DataType(neug::DataTypeId::kUInt32),
                    neug::CheckpointManifest(), MemoryLevel::kInMemory);
  indexer.reserve(10);
  for (uint32_t i = 0; i < 10; i++) {
    auto oid = neug::Value::UINT32(i);
    indexer.insert(oid, false);
  }

  EdgeTable e_table = EdgeTable(edge_schema);
  OpenEdgeTableLegacy(e_table, temp_ckp, neug::CheckpointManifest(),
                      MemoryLevel::kInMemory);
  e_table.BatchAddEdges(indexer, indexer, suppliers[0]);
  EXPECT_EQ(e_table.EdgeNum(), 10);
  EXPECT_EQ(e_table.PropTableSize(), 0);
  EXPECT_EQ(e_table.Capacity(), neug::CsrBase::INFINITE_CAPACITY);

  std::vector<std::string> new_property_name = {"new_property"};
  std::vector<DataType> new_property_type = {DataTypeId::kInt32};
  edge_schema->add_properties(new_property_name, new_property_type);
  e_table.AddProperties(*temp_ckp, new_property_name, new_property_type);
  EXPECT_EQ(e_table.PropertyNum(), 2);
  EXPECT_EQ(e_table.PropTableSize(), 10);
}

TYPED_TEST(EdgeTableToolsTest, TestAddProperties) {
  using EdType = TypeParam;
  const char* var = std::getenv("TEST_PATH");
  std::string test_path = var ? var : "/workspaces/neug/tests";
  std::string resource_path = test_path + "/storage/resources";
  std::shared_ptr<EdgeSchema> edge_schema = std::make_shared<EdgeSchema>();
  edge_schema->ie_mutable = true;
  edge_schema->oe_mutable = true;
  edge_schema->ie_strategy = EdgeStrategy::kMultiple;
  edge_schema->oe_strategy = EdgeStrategy::kMultiple;

  std::string file_path = resource_path + "/edges_empty.csv";
  std::vector<DataType> column_types = {DataTypeId::kUInt32,
                                        DataTypeId::kUInt32};
  std::unordered_map<std::string, std::string> csv_options;
  csv_options.insert({"HEADER", "FALSE"});
  std::vector<std::shared_ptr<IDataChunkSupplier>> suppliers;
  suppliers = execution::ops::create_csv_chunk_suppliers(
      file_path, column_types, csv_options);
  EXPECT_EQ(suppliers.size(), 1);

  CheckpointManager temp_ws;
  temp_ws.Open("/tmp");
  auto temp_ckp = make_checkpoint(temp_ws);

  LFIndexer<vid_t> indexer;
  OpenIndexerLegacy(indexer, *temp_ckp,
                    neug::DataType(neug::DataTypeId::kUInt32),
                    neug::CheckpointManifest(), MemoryLevel::kInMemory);
  indexer.reserve(10);
  for (uint32_t i = 0; i < 10; i++) {
    auto oid = neug::Value::UINT32(i);
    indexer.insert(oid, false);
  }

  std::vector<std::string> new_property_name = {"new_property"};
  std::vector<DataType> new_property_type;
  EdgeTable e_table = EdgeTable(edge_schema);
  OpenEdgeTableLegacy(e_table, temp_ckp, neug::CheckpointManifest(),
                      MemoryLevel::kInMemory);
  e_table.BatchAddEdges(indexer, indexer, suppliers[0]);
  EXPECT_EQ(e_table.EdgeNum(), 10);
  EXPECT_EQ(e_table.PropTableSize(), 0);
  EXPECT_EQ(e_table.Capacity(), neug::CsrBase::INFINITE_CAPACITY);
  if constexpr (std::is_same_v<EdType, int32_t>) {
    new_property_type = {DataTypeId::kInt32};
  } else if constexpr (std::is_same_v<EdType, int64_t>) {
    new_property_type = {DataTypeId::kInt64};
  } else if constexpr (std::is_same_v<EdType, uint32_t>) {
    new_property_type = {DataTypeId::kUInt32};
  } else if constexpr (std::is_same_v<EdType, uint64_t>) {
    new_property_type = {DataTypeId::kUInt64};
  } else if constexpr (std::is_same_v<EdType, float>) {
    new_property_type = {DataTypeId::kFloat};
  } else if constexpr (std::is_same_v<EdType, double>) {
    new_property_type = {DataTypeId::kDouble};
  } else if constexpr (std::is_same_v<EdType, Date>) {
    new_property_type = {DataTypeId::kDate};
  } else if constexpr (std::is_same_v<EdType, DateTime>) {
    new_property_type = {DataTypeId::kTimestampMs};
  } else if constexpr (std::is_same_v<EdType, Interval>) {
    new_property_type = {DataTypeId::kInterval};
  } else {
    FAIL();
  }

  edge_schema->add_properties(new_property_name, new_property_type);
  e_table.AddProperties(*temp_ckp, new_property_name, new_property_type);
  EXPECT_EQ(e_table.PropTableSize(), 0);
  EXPECT_EQ(e_table.Capacity(), neug::CsrBase::INFINITE_CAPACITY);
}

}  // namespace test
}  // namespace neug
