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

#include <barrier>
#include <memory>
#include <string>
#include <thread>

#include "neug/execution/execute/query_cache.h"
#include "neug/execution/execute/query_plan.h"
#include "neug/main/neug_db.h"

namespace neug::execution {
namespace {

std::shared_ptr<PreparedQuery> MakePlan() {
  return std::make_shared<PreparedQuery>(
      Pipeline{}, ParamsMetaMap{}, MetaDatas{}, physical::ExecutionFlag{});
}

TEST(QueryCacheTest, PrivateCompilationBypassesBothCacheLevels) {
  NeugDB db;
  ASSERT_TRUE(db.Open(NeugDBConfig(":memory:", 1)));
  auto conn = db.Connect();
  ASSERT_TRUE(conn->Query(
      "CREATE NODE TABLE Person(id INT64, age INT64, PRIMARY KEY(id));"));
  const auto cache = db.GetQueryCache();
  const auto generation =
      SnapshotGuard(db.graph_snapshot_store()).get().planning_generation();
  const std::string original = "MATCH (p:Person) RETURN p.age;";
  const std::string renamed = "MATCH (p:Person) RETURN p.years;";
  ASSERT_TRUE(conn->Query(original));
  auto shared = cache->Lookup(generation, original);
  ASSERT_NE(shared, nullptr);

  ASSERT_TRUE(conn->BeginTransaction(TransactionMode::kReadWrite).ok());
  ASSERT_TRUE(conn->Query("ALTER TABLE Person RENAME age TO years;"));
  ASSERT_TRUE(conn->Query(renamed));
  EXPECT_EQ(cache->Lookup(generation, renamed), nullptr);
  // The writer must ignore the plan already warm in both caches.
  EXPECT_FALSE(conn->Query(original));
  ASSERT_TRUE(conn->Rollback().ok());

  // A leaked local plan would incorrectly accept the uncommitted name.
  EXPECT_FALSE(conn->Query(renamed));
  EXPECT_EQ(cache->Lookup(generation, renamed), nullptr);
  EXPECT_TRUE(conn->Query(original));
  EXPECT_EQ(cache->Lookup(generation, original), shared);
}

TEST(QueryCacheTest, LateCompilerCannotRepublishBeforeLoadPlans) {
  auto global = std::make_shared<GlobalQueryCache>();
  LocalQueryCache late(global), current(global);
  // A reader of graph 7 can see the new rules while a compilation for
  // graph 8 with the old rules is still running.
  const PlanGeneration before(8, 0), after(7, 1);
  const std::string query = "RETURN 1";
  auto graph = std::make_shared<PreparedGraphRead>();
  late.InsertOrGet(before, query, MakePlan());
  late.InsertOrGet(before, "roads", graph);
  EXPECT_FALSE(current.Lookup(after, query));
  EXPECT_FALSE(current.Lookup<PreparedGraphRead>(after, "roads"));
  auto fresh = current.InsertOrGet(after, query, MakePlan());
  auto fresh_graph = current.InsertOrGet(after, "roads",
                                         std::make_shared<PreparedGraphRead>());
  late.InsertOrGet(before, query, MakePlan());
  late.InsertOrGet(before, "roads", graph);
  EXPECT_EQ(late.Lookup(after, query), fresh);
  EXPECT_EQ(late.Lookup<PreparedGraphRead>(after, "roads"), fresh_graph);
}

TEST(QueryCacheTest, ConcurrentWriteBacksAdoptTheSamePlanInBothSlots) {
  auto global = std::make_shared<GlobalQueryCache>();
  LocalQueryCache first(global), second(global);
  const std::string query = "RETURN 1";
  auto left = MakePlan();
  auto right = MakePlan();
  std::shared_ptr<PreparedQuery> first_result;
  std::barrier both_missed(2);
  std::thread worker([&] {
    EXPECT_EQ(first.Lookup(7, query), nullptr);
    both_missed.arrive_and_wait();
    first_result = first.InsertOrGet(7, query, left);
  });
  EXPECT_EQ(second.Lookup(7, query), nullptr);
  both_missed.arrive_and_wait();
  auto second_result = second.InsertOrGet(7, query, right);
  worker.join();

  ASSERT_TRUE(first_result == left || first_result == right);
  EXPECT_EQ(first_result, second_result);
  EXPECT_EQ(global->Lookup(7, query), first_result);

  // Evict the winner from L2 so these reads can only hit the two L1s.
  global->InsertOrGet(8, query, MakePlan());
  EXPECT_EQ(first.Lookup(7, query), first_result);
  EXPECT_EQ(second.Lookup(7, query), first_result);
}

TEST(QueryCacheTest, BothCachesOwnBorrowedProjectionNames) {
  auto global = std::make_shared<GlobalQueryCache>();
  LocalQueryCache first(global), second(global);
  auto plan = std::make_shared<PreparedGraphRead>();
  const std::string name(128, 'a');
  std::string buffer = name;
  ASSERT_EQ(first.InsertOrGet(7, buffer, plan), plan);
  buffer.front() = 'b';
  ASSERT_EQ(second.Lookup<PreparedGraphRead>(7, name), plan);
  EXPECT_EQ(second.Lookup<PreparedGraphRead>(7, buffer), nullptr);

  // After L2 advances, both slots must still own their original names.
  global->InsertOrGet(8, name, MakePlan());
  EXPECT_EQ(first.Lookup<PreparedGraphRead>(7, name), plan);
  EXPECT_EQ(second.Lookup<PreparedGraphRead>(7, name), plan);
}

TEST(QueryCacheTest, OldCompileCannotRepopulateAfterLazyGenerationAdvance) {
  auto global = std::make_shared<GlobalQueryCache>();
  LocalQueryCache pinned(global), current(global);
  const std::string query = "RETURN 1";
  auto older = MakePlan();
  auto newer = MakePlan();
  auto old_graph = std::make_shared<PreparedGraphRead>();
  auto new_graph = std::make_shared<PreparedGraphRead>();
  std::barrier phase(2);
  std::thread worker([&] {
    EXPECT_EQ(pinned.Lookup(7, query), nullptr);
    EXPECT_EQ(pinned.Lookup<PreparedGraphRead>(7, query), nullptr);
    phase.arrive_and_wait();  // The old reader has missed.
    phase.arrive_and_wait();  // The new reader has published.
    EXPECT_EQ(pinned.InsertOrGet(7, query, older), older);
    EXPECT_EQ(pinned.InsertOrGet(7, query, old_graph), old_graph);
  });
  phase.arrive_and_wait();
  EXPECT_EQ(current.InsertOrGet(8, query, newer), newer);
  EXPECT_EQ(current.InsertOrGet(8, query, new_graph), new_graph);
  phase.arrive_and_wait();
  worker.join();

  EXPECT_EQ(pinned.Lookup(7, query), older);
  EXPECT_EQ(pinned.Lookup<PreparedGraphRead>(7, query), old_graph);
  EXPECT_EQ(global->Lookup<PreparedGraphRead>(7, query), nullptr);
  EXPECT_EQ(global->Lookup<PreparedGraphRead>(8, query), new_graph);
  EXPECT_EQ(global->Lookup(7, query), nullptr);
  EXPECT_EQ(global->Lookup(8, query), newer);
  EXPECT_EQ(pinned.Lookup(8, query), newer);
  EXPECT_EQ(pinned.Lookup<PreparedGraphRead>(8, query), new_graph);
}

TEST(QueryCacheTest,
     PlanningGenerationSeparatesLocalCachesWithoutInvalidatingPinnedReaders) {
  auto global = std::make_shared<GlobalQueryCache>();
  LocalQueryCache pinned(global), current(global);
  const std::string query = "RETURN 1";
  auto original = MakePlan();
  auto refreshed = MakePlan();
  EXPECT_EQ(current.InsertOrGet(7, query, original), original);
  EXPECT_EQ(pinned.Lookup(7, query), original);

  // A lookup alone must not evict the old generation if compilation fails.
  EXPECT_EQ(current.Lookup(8, query), nullptr);
  EXPECT_EQ(global->Lookup(7, query), original);
  EXPECT_EQ(current.InsertOrGet(8, query, refreshed), refreshed);
  EXPECT_EQ(current.Lookup(8, query), refreshed);
  EXPECT_EQ(global->Lookup(7, query), nullptr);
  EXPECT_EQ(pinned.Lookup(7, query), original);
  EXPECT_EQ(pinned.Lookup(8, query), refreshed);
}

}  // namespace
}  // namespace neug::execution
