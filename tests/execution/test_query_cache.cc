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

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <memory>
#include <mutex>
#include <string>
#include <string_view>
#include <thread>
#include <utility>

#include "neug/execution/execute/query_cache.h"
#include "neug/storages/graph/property_graph.h"

namespace neug::execution {
namespace {

class BlockingPlanner final : public IGraphPlanner {
 public:
  std::string type() const override { return "blocking"; }

  result<physical::Subgraph> compileProjectedGraph(
      const std::string& name, const GraphStats& stats) const override {
    ++projection_compiles;
    if (name == kBlockedQuery && stats.planning_generation() == 0) {
      BlockCompile();
    }
    physical::Subgraph graph;
    graph.add_vertex_entries()->set_label_id(stats.planning_generation());
    return graph;
  }

  uint64_t functionCatalogVersion() const override {
    return function_version.load();
  }

  std::atomic<uint64_t> function_version{0};
  mutable std::atomic<int> projection_compiles{0};

  result<std::pair<physical::PhysicalPlan, std::string>> compilePlan(
      const std::string& query, const Schema*, const GraphStats&) override {
    total_compile_count_.fetch_add(1);
    if (query == kBlockedQuery) {
      blocked_compile_count_.fetch_add(1);
      BlockCompile();
    }
    physical::PhysicalPlan plan;
    plan.mutable_flag()->set_read(true);
    return std::make_pair(std::move(plan), std::string{});
  }

  QueryAnalysis analyzeQuery(const std::string&) const override {
    return QueryAnalysis{AccessMode::kRead, ExplainMode::kNone,
                         QueryKind::kRegular};
  }

  bool WaitUntilBlockedCompileStarts() {
    std::unique_lock<std::mutex> lock(mutex_);
    return cv_.wait_for(lock, std::chrono::seconds(5),
                        [this]() { return blocked_compile_started_; });
  }

  void ReleaseBlockedCompile() {
    {
      std::lock_guard<std::mutex> lock(mutex_);
      release_blocked_compile_ = true;
    }
    cv_.notify_all();
  }

  int total_compile_count() const { return total_compile_count_.load(); }
  int blocked_compile_count() const { return blocked_compile_count_.load(); }

  static constexpr const char* kBlockedQuery = "blocked-query";

 private:
  std::atomic<int> total_compile_count_{0};
  std::atomic<int> blocked_compile_count_{0};
  void BlockCompile() const {
    std::unique_lock<std::mutex> lock(mutex_);
    blocked_compile_started_ = true;
    cv_.notify_all();
    // A regression that holds the cache lock during planning must fail
    // the test instead of blocking the entire suite.
    EXPECT_TRUE(cv_.wait_for(lock, std::chrono::seconds(10),
                             [this]() { return release_blocked_compile_; }));
  }

  mutable std::mutex mutex_;
  mutable std::condition_variable cv_;
  mutable bool blocked_compile_started_{false};
  bool release_blocked_compile_{false};
};

class QueryCacheTest : public ::testing::Test {
 protected:
  QueryCacheTest()
      : view_(graph_), old_stats_(view_, 0), new_stats_(view_, 1) {}

  PropertyGraph graph_;
  GraphView view_;
  GraphStats old_stats_;
  GraphStats new_stats_;
};

TEST_F(QueryCacheTest, GraphReadsAndQueriesShareGenerationsButNotKeys) {
  auto planner = std::make_shared<BlockingPlanner>();
  auto global = std::make_shared<GlobalQueryCache>(planner);
  LocalQueryCache first(global), second(global);
  const std::string text = "RETURN 1";
  constexpr auto graph = PlanKind::kGraphRead;
  auto query = first.Get(old_stats_, text);
  auto projection = first.Get(old_stats_, text, graph);
  ASSERT_TRUE(query);
  ASSERT_TRUE(projection);
  EXPECT_TRUE(std::holds_alternative<Pipeline>((*query)->plan));
  EXPECT_TRUE(std::holds_alternative<physical::Subgraph>((*projection)->plan));
  EXPECT_EQ(first.Get(old_stats_, text, graph).value(), *projection);
  EXPECT_EQ(second.Get(old_stats_, text, graph).value(), *projection);
  EXPECT_EQ(second.Get(old_stats_, text).value(), *query);
  EXPECT_EQ(planner->projection_compiles.load(), 1);

  auto next = second.Get(new_stats_, text, graph);
  ASSERT_TRUE(next);
  EXPECT_NE(*next, *projection);
  EXPECT_NE(second.Get(new_stats_, text).value(), *query);
  EXPECT_EQ(planner->total_compile_count(), 2);
  EXPECT_EQ(planner->projection_compiles.load(), 2);

  // A pinned old slot keeps its plan. A cold old reader may compile but
  // cannot replace the new global entry, even with identical text.
  EXPECT_EQ(first.Get(old_stats_, text, graph).value(), *projection);
  LocalQueryCache late(global);
  auto old = late.Get(old_stats_, text, graph);
  ASSERT_TRUE(old);
  EXPECT_EQ(
      std::get<physical::Subgraph>((*old)->plan).vertex_entries(0).label_id(),
      0);
  EXPECT_EQ(
      std::get<physical::Subgraph>((*next)->plan).vertex_entries(0).label_id(),
      1);
  EXPECT_EQ(late.Get(new_stats_, text, graph).value(), *next);
  EXPECT_EQ(planner->projection_compiles.load(), 3);
}

TEST_F(QueryCacheTest, BothCachesOwnKeysFromBorrowedProjectionNames) {
  auto planner = std::make_shared<BlockingPlanner>();
  auto global = std::make_shared<GlobalQueryCache>(planner);
  LocalQueryCache first(global), second(global);
  constexpr auto graph = PlanKind::kGraphRead;
  const std::string name(80, 'x');
  auto buffer = name + "trailing data";
  auto plan = first.Get(old_stats_,
                        std::string_view(buffer.data(), name.size()), graph);
  ASSERT_TRUE(plan);
  buffer[0] = 'y';
  EXPECT_EQ(first.Get(old_stats_, name, graph).value(), *plan);
  EXPECT_EQ(second.Get(old_stats_, name, graph).value(), *plan);
  EXPECT_EQ(planner->projection_compiles.load(), 1);
}

TEST_F(QueryCacheTest, LateCompileCannotRollBackFunctionVersion) {
  auto planner = std::make_shared<BlockingPlanner>();
  auto global = std::make_shared<GlobalQueryCache>(planner);
  LocalQueryCache first(global), second(global);
  constexpr auto graph = PlanKind::kGraphRead;
  auto old = first.Get(old_stats_, "roads", graph);
  ASSERT_TRUE(old);
  std::thread reader([&] {
    EXPECT_TRUE(first.Get(old_stats_, BlockingPlanner::kBlockedQuery, graph));
  });
  const bool started = planner->WaitUntilBlockedCompileStarts();
  ++planner->function_version;
  auto fresh = second.Get(old_stats_, "roads", graph);
  planner->ReleaseBlockedCompile();
  reader.join();

  ASSERT_TRUE(started);
  ASSERT_TRUE(fresh);
  EXPECT_NE(*old, *fresh);
  EXPECT_EQ(first.Get(old_stats_, "roads", graph).value(), *fresh);
  LocalQueryCache cold(global);
  EXPECT_EQ(cold.Get(old_stats_, "roads", graph).value(), *fresh);
  EXPECT_EQ(planner->projection_compiles.load(), 3);
}

TEST_F(QueryCacheTest, LateProjectionCannotReplaceNewProjectionOrQuery) {
  auto planner = std::make_shared<BlockingPlanner>();
  auto global = std::make_shared<GlobalQueryCache>(planner);
  LocalQueryCache pinned(global), current(global);
  constexpr auto graph = PlanKind::kGraphRead;
  const std::string name = BlockingPlanner::kBlockedQuery;
  std::shared_ptr<CacheValue> old;
  std::thread reader([&] {
    auto plan = pinned.Get(old_stats_, name, graph);
    if (plan)
      old = *plan;
  });
  const bool started = planner->WaitUntilBlockedCompileStarts();
  // Publish both kinds while the old snapshot is still compiling.
  auto query = current.Get(new_stats_, "RETURN 1");
  auto fresh = current.Get(new_stats_, name, graph);
  planner->ReleaseBlockedCompile();
  reader.join();

  ASSERT_TRUE(started);
  ASSERT_NE(old, nullptr);
  ASSERT_TRUE(query);
  ASSERT_TRUE(fresh);
  EXPECT_EQ(
      std::get<physical::Subgraph>(old->plan).vertex_entries(0).label_id(), 0);
  EXPECT_EQ(
      std::get<physical::Subgraph>((*fresh)->plan).vertex_entries(0).label_id(),
      1);
  EXPECT_EQ(pinned.Get(old_stats_, name, graph).value(), old);
  LocalQueryCache cold(global);
  EXPECT_EQ(cold.Get(new_stats_, name, graph).value(), *fresh);
  EXPECT_EQ(cold.Get(new_stats_, "RETURN 1").value(), *query);
  EXPECT_EQ(pinned.Get(new_stats_, name, graph).value(), *fresh);
  EXPECT_EQ(planner->projection_compiles.load(), 2);
  EXPECT_EQ(planner->total_compile_count(), 1);
}

TEST_F(QueryCacheTest, MixedPlansExpireOnlyWhenTheirLastSlotAdvances) {
  auto planner = std::make_shared<BlockingPlanner>();
  auto global = std::make_shared<GlobalQueryCache>(planner);
  LocalQueryCache pinned(global), writer(global);
  constexpr auto graph = PlanKind::kGraphRead;
  const std::string key = "RETURN 0";
  std::weak_ptr<CacheValue> query = pinned.Get(old_stats_, key).value();
  std::weak_ptr<CacheValue> projection =
      pinned.Get(old_stats_, key, graph).value();
  // Force map growth with identical text in both namespaces.
  constexpr int count = 256;
  for (int i = 0; i < count; ++i) {
    auto text = "RETURN " + std::to_string(i);
    ASSERT_TRUE(writer.Get(old_stats_, text, graph));
    ASSERT_TRUE(writer.Get(old_stats_, text));
  }
  LocalQueryCache cold(global);
  EXPECT_EQ(cold.Get(old_stats_, key).value(), query.lock());
  EXPECT_EQ(cold.Get(old_stats_, key, graph).value(), projection.lock());
  EXPECT_EQ(planner->total_compile_count(), count);
  EXPECT_EQ(planner->projection_compiles.load(), count);

  ASSERT_TRUE(writer.Get(new_stats_, key, graph));
  ASSERT_TRUE(cold.Get(new_stats_, key));
  EXPECT_FALSE(query.expired());
  EXPECT_FALSE(projection.expired());
  ASSERT_TRUE(pinned.Get(new_stats_, key));
  EXPECT_TRUE(query.expired());
  EXPECT_TRUE(projection.expired());
  EXPECT_EQ(planner->total_compile_count(), count + 1);
  EXPECT_EQ(planner->projection_compiles.load(), count + 1);
}

TEST_F(QueryCacheTest, OldCompileCannotRepopulateAfterLazyGenerationAdvance) {
  auto planner = std::make_shared<BlockingPlanner>();
  auto cache = std::make_shared<GlobalQueryCache>(planner);

  std::shared_ptr<CacheValue> blocked_value;
  std::thread blocked_compile([&]() {
    auto result = cache->Get(old_stats_, BlockingPlanner::kBlockedQuery);
    if (result) {
      blocked_value = result.value();
    }
  });

  const bool compile_started = planner->WaitUntilBlockedCompileStarts();
  auto current_value = cache->Get(new_stats_, "current-query");
  planner->ReleaseBlockedCompile();
  blocked_compile.join();

  ASSERT_TRUE(compile_started);
  ASSERT_TRUE(current_value) << current_value.error().ToString();
  ASSERT_NE(blocked_value, nullptr);
  EXPECT_EQ(planner->total_compile_count(), 2);

  auto current_value_again = cache->Get(new_stats_, "current-query");
  ASSERT_TRUE(current_value_again) << current_value_again.error().ToString();
  EXPECT_EQ(current_value.value().get(), current_value_again.value().get());
  EXPECT_EQ(planner->total_compile_count(), 2);

  auto old_value_again = cache->Get(old_stats_, BlockingPlanner::kBlockedQuery);
  ASSERT_TRUE(old_value_again) << old_value_again.error().ToString();
  EXPECT_NE(blocked_value.get(), old_value_again.value().get());
  EXPECT_EQ(planner->blocked_compile_count(), 2);
}

TEST_F(QueryCacheTest,
       PlanningGenerationSeparatesLocalCachesWithoutInvalidatingPinnedReaders) {
  auto planner = std::make_shared<BlockingPlanner>();
  auto global_cache = std::make_shared<GlobalQueryCache>(planner);
  LocalQueryCache first_local(global_cache);
  LocalQueryCache second_local(global_cache);

  auto first_value = first_local.Get(old_stats_, "stable-query");
  ASSERT_TRUE(first_value) << first_value.error().ToString();
  auto shared_value = second_local.Get(old_stats_, "stable-query");
  ASSERT_TRUE(shared_value) << shared_value.error().ToString();
  EXPECT_EQ(first_value.value().get(), shared_value.value().get());
  EXPECT_EQ(planner->total_compile_count(), 1);

  auto refreshed_value = second_local.Get(new_stats_, "stable-query");
  ASSERT_TRUE(refreshed_value) << refreshed_value.error().ToString();
  EXPECT_NE(shared_value.value().get(), refreshed_value.value().get());
  EXPECT_EQ(planner->total_compile_count(), 2);

  auto refreshed_value_again = second_local.Get(new_stats_, "stable-query");
  ASSERT_TRUE(refreshed_value_again)
      << refreshed_value_again.error().ToString();
  EXPECT_EQ(refreshed_value.value().get(), refreshed_value_again.value().get());
  EXPECT_EQ(planner->total_compile_count(), 2);

  // The first slot may still execute against its pinned old snapshot. A
  // planning-generation advance must not evict that slot's valid local plan.
  auto old_snapshot_value = first_local.Get(old_stats_, "stable-query");
  ASSERT_TRUE(old_snapshot_value) << old_snapshot_value.error().ToString();
  EXPECT_EQ(first_value.value().get(), old_snapshot_value.value().get());
  EXPECT_EQ(planner->total_compile_count(), 2);
}

}  // namespace
}  // namespace neug::execution
