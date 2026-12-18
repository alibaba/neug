/** Copyright 2020 Alibaba Group Holding Limited.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#include <gtest/gtest.h>

#include <algorithm>
#include <chrono>
#include <filesystem>
#include <memory>

#include "neug/storages/graph/vertex_table.h"
#include "neug/storages/index/index_query_params.h"
#include "neug/storages/index/range_index.h"
#include "neug/storages/index/text_index.h"
#include "unittest/utils.h"

namespace neug {
namespace {

size_t RuntimeFileCount(const Checkpoint& checkpoint) {
  size_t count = 0;
  for (const auto& entry : std::filesystem::recursive_directory_iterator(
           checkpoint.runtime_dir())) {
    count += entry.is_regular_file();
  }
  return count;
}

class RangeIndexTest : public ::testing::Test {
 protected:
  void SetUp() override {
    temp_dir_ =
        std::filesystem::temp_directory_path() /
        ("neug_range_index_" +
         std::to_string(
             std::chrono::steady_clock::now().time_since_epoch().count()));
    manager_.Open(temp_dir_.string());
    checkpoint_ = make_checkpoint(manager_);
  }

  void TearDown() override {
    checkpoint_.reset();
    manager_.Close();
    std::filesystem::remove_all(temp_dir_);
  }

  std::filesystem::path temp_dir_;
  CheckpointManager manager_;
  std::shared_ptr<Checkpoint> checkpoint_;
};

TEST_F(RangeIndexTest, DetachMigratesBuffersAndReleasesSourceAllocator) {
  RangeIndex index;
  auto meta = std::make_unique<IndexMeta>();
  meta->name = "person_age";
  meta->type = RangeIndex::type_name();
  meta->schema.columns.push_back({"age", Value::INT64(0).type()});
  ASSERT_TRUE(
      index.Init(std::move(meta), std::make_unique<DefaultIndexIDAccessor>())
          .ok());
  index.Open(*checkpoint_, ModuleDescriptor{}, MemoryLevel::kSyncToFile);
  index.Resize(8, 8);
  ASSERT_TRUE(index.Upsert(0, IndexValue{0, Value::INT64(25)}).ok());
  ASSERT_TRUE(index.Upsert(1, IndexValue{0, Value::INT64(30)}).ok());
  ASSERT_GT(RuntimeFileCount(*checkpoint_), 0);

  CheckpointManager target_manager;
  target_manager.Open((temp_dir_ / "target").string());
  auto target = make_checkpoint(target_manager);
  std::weak_ptr<CheckpointFileManager> source_allocator =
      checkpoint_->runtime_allocator();

  // Queries alone cannot detect a missing ART Detach: its shared_ptr keeps
  // the old allocator alive. Moving to memory must release its runtime files.
  index.Detach(*target, MemoryLevel::kInMemory);
  EXPECT_EQ(RuntimeFileCount(*checkpoint_), 0);
  EXPECT_EQ(RuntimeFileCount(*target), 0);
  checkpoint_.reset();
  manager_.Close();
  EXPECT_TRUE(source_allocator.expired());

  // Moving back to files must allocate in the target workspace and preserve
  // both existing entries and subsequent writes.
  index.Detach(*target, MemoryLevel::kSyncToFile);
  EXPECT_GT(RuntimeFileCount(*target), 0);
  ASSERT_TRUE(index.Upsert(2, IndexValue{0, Value::INT64(35)}).ok());
  for (vid_t vid = 0; vid < 3; ++vid) {
    SingleQueryParams query;
    query.values = {Value::INT64(25 + 5 * vid)};
    auto matches = index.Search(query);
    ASSERT_TRUE(matches) << matches.error().ToString();
    ASSERT_EQ(matches->size(), 1);
    EXPECT_EQ(matches->front().vid, vid);
  }
}

TEST_F(RangeIndexTest, StringCandidatesExcludeUpdatedAndDeletedEntries) {
  RangeIndex index;
  auto meta = std::make_unique<IndexMeta>();
  meta->name = "doc_uri";
  meta->type = RangeIndex::type_name();
  meta->schema.columns.push_back({"uri", Value::STRING("").type()});
  ASSERT_TRUE(
      index.Init(std::move(meta), std::make_unique<DefaultIndexIDAccessor>())
          .ok());
  index.Open(*checkpoint_, ModuleDescriptor{}, MemoryLevel::kInMemory);
  index.Resize(16, 32);
  const std::vector<std::string> values = {"",
                                           "/path/a",
                                           "/path/a/file",
                                           "/path/a/file",
                                           "/path/b",
                                           std::string("/path/a\0file", 12),
                                           std::string("/path/a\1file", 12)};
  for (vid_t vid = 0; vid < values.size(); ++vid) {
    ASSERT_TRUE(
        index.Upsert(vid, IndexValue{0, Value::STRING(values[vid])}).ok());
  }
  RangeQueryParams range;
  range.lower = Value::STRING("/path/a");
  range.upper = Value::STRING("/path/b");
  range.include_upper = false;
  const auto check_matches = [](RangeIndex& target,
                                const IndexQueryParams& params,
                                const std::vector<vid_t>& expected) {
    auto matches = target.Search(params);
    ASSERT_TRUE(matches);
    std::vector<vid_t> actual;
    for (const auto& match : *matches) {
      actual.push_back(match.vid);
    }
    std::sort(actual.begin(), actual.end());
    EXPECT_EQ(actual, expected);
  };
  check_matches(index, range, {1, 2, 3, 5, 6});
  auto snapshot_module = index.Clone();
  auto& snapshot = static_cast<RangeIndex&>(*snapshot_module);
  index.Detach(*checkpoint_, MemoryLevel::kInMemory);
  ASSERT_TRUE(index.Upsert(1, IndexValue{0, Value::STRING("/moved")}).ok());
  ASSERT_TRUE(index.Delete(2).ok());
  check_matches(index, range, {3, 5, 6});
  check_matches(snapshot, range, {1, 2, 3, 5, 6});
  SingleQueryParams exact;
  exact.values = {Value::STRING("/path/a/file")};
  auto rows = index.Search(exact);
  ASSERT_TRUE(rows);
  ASSERT_EQ(rows->size(), 1);
  EXPECT_EQ(rows->front().vid, 3);
  VertexTimestamp visibility;
  visibility.Open(*checkpoint_, ModuleDescriptor{}, MemoryLevel::kInMemory);
  visibility.Init(0, 16);
  visibility.InsertVertex(3, 1);
  visibility.InsertVertex(5, 2);
  visibility.InsertVertex(6, 3);
  range.vertex_set = std::make_shared<VertexSet>(16, visibility, 2);
  check_matches(index, range, {3, 5});
  range.vertex_set.reset();
  exact.values = {Value::STRING(std::string("/path/a\0file", 12))};
  check_matches(index, exact, {5});
  range.lower.reset();
  range.upper.reset();
  check_matches(index, range, {0, 1, 3, 4, 5, 6});
  exact.values = {Value::INT64(1)};
  EXPECT_FALSE(index.Search(exact));
}

TEST_F(RangeIndexTest, ThresholdDiscardsPartialResultsAndSharesInBudget) {
  RangeIndex index;
  auto meta = std::make_unique<IndexMeta>();
  meta->name = "person_age";
  meta->type = RangeIndex::type_name();
  meta->schema.columns.push_back({"age", Value::INT64(0).type()});
  meta->options["scan_threshold"] = "3";
  ASSERT_TRUE(
      index.Init(std::move(meta), std::make_unique<DefaultIndexIDAccessor>())
          .ok());
  index.Open(*checkpoint_, ModuleDescriptor{}, MemoryLevel::kInMemory);
  index.Resize(8, 8);
  for (vid_t vid = 0; vid < 6; ++vid) {
    ASSERT_TRUE(index.Upsert(vid, {0, Value::INT64(vid / 3)}).ok());
  }
  SingleQueryParams point;
  point.values = {Value::INT64(0)};
  auto exact = index.Search(point);
  ASSERT_TRUE(exact);
  EXPECT_EQ(exact->size(), 3);
  point.budget = 2;
  auto point_over = index.Search(point);
  ASSERT_FALSE(point_over);
  EXPECT_EQ(point_over.error().error_code(), StatusCode::ERR_NOT_FOUND);
  point.budget = 3;
  EXPECT_TRUE(index.Search(point));
  point.budget = 0;
  EXPECT_FALSE(index.Search(point));
  RangeQueryParams limited;
  limited.lower = Value::INT64(0);
  limited.upper = Value::INT64(0);
  limited.budget = 2;
  auto over = index.Search(limited);
  ASSERT_FALSE(over);
  EXPECT_EQ(over.error().error_code(), StatusCode::ERR_NOT_FOUND);
  point.values = {Value::INT64(10)};
  auto empty = index.Search(point);
  ASSERT_TRUE(empty);
  EXPECT_TRUE(empty->empty());

  RangeQueryParams range;
  range.lower = Value::INT64(0);
  range.upper = Value::INT64(1);
  auto broad = index.Search(range);
  ASSERT_FALSE(broad);
  EXPECT_EQ(broad.error().error_code(), StatusCode::ERR_NOT_FOUND);
  range.include_upper = false;
  auto bounded = index.Search(range);
  ASSERT_TRUE(bounded);
  EXPECT_EQ(bounded->size(), 3);
  range.lower.reset();
  auto upper = index.Search(range);
  ASSERT_TRUE(upper);
  EXPECT_EQ(upper->size(), 3);
  range.upper.reset();
  EXPECT_FALSE(index.Search(range));
}

TEST_F(RangeIndexTest, InvisibleCandidatesConsumeSharedInBudget) {
  RangeIndex index;
  auto meta = std::make_unique<IndexMeta>();
  meta->name = "person_age";
  meta->type = RangeIndex::type_name();
  meta->schema.columns.push_back({"age", Value::INT64(0).type()});
  meta->options["scan_threshold"] = "3";
  ASSERT_TRUE(
      index.Init(std::move(meta), std::make_unique<DefaultIndexIDAccessor>())
          .ok());
  index.Open(*checkpoint_, ModuleDescriptor{}, MemoryLevel::kInMemory);
  index.Resize(8, 8);
  VertexTimestamp visibility;
  visibility.Open(*checkpoint_, ModuleDescriptor{}, MemoryLevel::kInMemory);
  visibility.Init(0, 8);
  for (vid_t vid = 0; vid < 6; ++vid) {
    ASSERT_TRUE(index.Upsert(vid, {0, Value::INT64(vid / 3)}).ok());
    visibility.InsertVertex(vid, 2);
  }
  SingleQueryParams point;
  point.vertex_set = std::make_shared<VertexSet>(8, visibility, 1);
  point.budget = 3;
  point.values = {Value::INT64(0), Value::INT64(0)};
  auto invisible = index.Search(point);
  ASSERT_TRUE(invisible);
  EXPECT_TRUE(invisible->empty());
  point.budget = 2;
  auto limited = index.Search(point);
  ASSERT_FALSE(limited);
  EXPECT_EQ(limited.error().error_code(), StatusCode::ERR_NOT_FOUND);
  point.budget = 100;
  point.values.push_back(Value::INT64(1));
  auto over = index.Search(point);
  ASSERT_FALSE(over);
  EXPECT_EQ(over.error().error_code(), StatusCode::ERR_NOT_FOUND);
  // The budget is query input; a new Search starts with the full budget.
  point.values = {Value::INT64(10)};
  auto empty = index.Search(point);
  ASSERT_TRUE(empty);
  EXPECT_TRUE(empty->empty());
  point.budget = 0;
  EXPECT_TRUE(index.Search(point));
  point.values = {Value::INT64(0)};
  EXPECT_FALSE(index.Search(point));
  point.values.clear();
  auto no_keys = index.Search(point);
  ASSERT_TRUE(no_keys);
  EXPECT_TRUE(no_keys->empty());
}

TEST_F(RangeIndexTest,
       DefaultThresholdAllows10000AndRejects10001RawCandidates) {
  RangeIndex index;
  auto meta = std::make_unique<IndexMeta>();
  meta->name = "person_age";
  meta->type = RangeIndex::type_name();
  meta->schema.columns.push_back({"age", Value::INT64(0).type()});
  ASSERT_TRUE(
      index.Init(std::move(meta), std::make_unique<DefaultIndexIDAccessor>())
          .ok());
  index.Open(*checkpoint_, ModuleDescriptor{}, MemoryLevel::kInMemory);
  index.Resize(10001, 10001);
  for (vid_t vid = 0; vid < 10000; ++vid) {
    ASSERT_TRUE(index.Upsert(vid, {0, Value::INT64(0)}).ok());
  }
  SingleQueryParams point;
  point.values = {Value::INT64(0)};
  auto exact = index.Search(point);
  ASSERT_TRUE(exact);
  EXPECT_EQ(exact->size(), 10000);
  ASSERT_TRUE(index.Upsert(10000, {0, Value::INT64(0)}).ok());
  auto over = index.Search(point);
  ASSERT_FALSE(over);
  EXPECT_EQ(over.error().error_code(), StatusCode::ERR_NOT_FOUND);
}

using TextIndexTest = RangeIndexTest;

TEST_F(TextIndexTest, MalformedUtf8RemainsACandidateWithoutMatchingGrams) {
  TextIndex index;
  auto meta = std::make_unique<IndexMeta>();
  meta->name = "doc_text";
  meta->type = TextIndex::type_name();
  meta->schema.columns.push_back({"uri", Value::STRING("").type()});
  ASSERT_TRUE(
      index.Init(std::move(meta), std::make_unique<DefaultIndexIDAccessor>())
          .ok());
  index.Open(*checkpoint_, ModuleDescriptor{}, MemoryLevel::kInMemory);
  index.Resize(8, 8);

  const auto check_candidates = [](TextIndex& target,
                                   const std::string& pattern, size_t count) {
    TextPatternParams query;
    query.pattern = Value::STRING(pattern);
    auto matches = target.Search(query);
    ASSERT_TRUE(matches) << matches.error().ToString();
    ASSERT_EQ(matches->size(), count);
    if (count) {
      EXPECT_EQ(matches->front().vid, 0);
    }
  };

  // Malformed values produce no ordinary grams. Even with empty "abc" and
  // "bcd" postings, CONTAINS 'abcd' must still find the matching suffix.
  const auto malformed = Value::STRING(std::string("\xff") + "abcd");
  ASSERT_TRUE(index.Upsert(0, {0, malformed}).ok());
  check_candidates(index, "abcd", 1);
  // The reserved posting also yields candidates for unrelated patterns.
  // The executor applies the original predicate to reject these rows.
  check_candidates(index, "xyz", 1);

  ASSERT_TRUE(index.Upsert(0, {0, Value::STRING("valid")}).ok());
  check_candidates(index, "abcd", 0);
  ASSERT_TRUE(index.Upsert(0, {0, malformed}).ok());
  check_candidates(index, "abcd", 1);

  auto staging = manager_.CreateStaging();
  CheckpointManifest manifest;
  manifest.SetSchema(Schema());
  index.Dump(*staging.checkpoint(), manifest, "doc_text");
  staging.checkpoint()->SetManifest(std::move(manifest));
  auto published = staging.Publish();
  const auto* descriptor = published->manifest().FindModule("doc_text");
  ASSERT_NE(descriptor, nullptr);
  TextIndex restored;
  restored.Open(*published, *descriptor, MemoryLevel::kInMemory);
  check_candidates(restored, "abcd", 1);

  // Dump consumes the original ID mapping, so continue on the reopened index.
  ASSERT_TRUE(restored.Delete(0).ok());
  check_candidates(restored, "abcd", 0);
}

}  // namespace
}  // namespace neug
