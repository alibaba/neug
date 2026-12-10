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

#include <chrono>
#include <filesystem>
#include <memory>

#include "neug/storages/index/range_index.h"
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
    query.value = Value::INT64(25 + 5 * vid);
    auto matches = index.Search(query);
    ASSERT_TRUE(matches) << matches.error().ToString();
    ASSERT_EQ(matches->size(), 1);
    EXPECT_EQ(matches->front().vid, vid);
  }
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
  point.value = Value::INT64(0);
  auto exact = index.Search(point);
  ASSERT_TRUE(exact);
  EXPECT_EQ(exact->size(), 3);
  point.collected_count = 1;
  auto over = index.Search(point);
  ASSERT_FALSE(over);
  EXPECT_EQ(over.error().error_code(), StatusCode::ERR_NOT_FOUND);
  point.value = Value::INT64(10);
  point.collected_count = 3;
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

}  // namespace
}  // namespace neug
