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
#pragma once

#include <cstdint>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <string>
#include <unordered_map>

#include "neug/execution/execute/query_plan.h"
#include "neug/storages/graph/graph_stats.h"

namespace neug {
namespace execution {

using CacheValue = PreparedQuery;

// L2 belongs to one database. Compile misses without holding the cache lock.
// Only results from the newest observed generation may populate this map.
class GlobalQueryCache {
 public:
  GlobalQueryCache(std::shared_ptr<IGraphPlanner> planner)
      : planner_(planner), planning_generation_(0) {}

  result<std::shared_ptr<CacheValue>> Get(const GraphStats& stats,
                                          const std::string& query) {
    const auto planning_generation = stats.planning_generation();
    {
      std::shared_lock<std::shared_mutex> read_lock(mutex_);
      if (planning_generation == planning_generation_) {
        auto iter = cache_.find(query);
        if (iter != cache_.end()) {
          return iter->second;
        }
      }
    }

    GS_AUTO(cache_value, CompileQuery(*planner_, stats, query));

    std::unique_lock<std::shared_mutex> write_lock(mutex_);
    if (planning_generation < planning_generation_) {
      return cache_value;
    }
    // The request's GraphStats carries the planning generation of its pinned
    // snapshot.
    // Advance monotonically so an older pinned snapshot can never roll the
    // global cache back after a newer generation has been observed.
    if (planning_generation > planning_generation_) {
      planning_generation_ = planning_generation;
      cache_.clear();
    }
    return cache_.emplace(query, cache_value).first->second;
  }

 private:
  std::shared_ptr<IGraphPlanner> planner_;
  uint64_t planning_generation_;
  std::unordered_map<std::string, std::shared_ptr<CacheValue>> cache_;
  mutable std::shared_mutex mutex_;
};

// L1 belongs to an exclusively leased execution slot. It follows the current
// reader, which may still hold a snapshot older than the database cache.
class LocalQueryCache {
 public:
  LocalQueryCache(std::shared_ptr<GlobalQueryCache> global_cache)
      : global_cache_(global_cache) {}
  ~LocalQueryCache() = default;
  result<std::shared_ptr<CacheValue>> Get(const GraphStats& stats,
                                          const std::string& query) {
    const auto planning_generation = stats.planning_generation();
    // An ExecutionSlot is leased exclusively, so its local cache only needs
    // plans for one planning generation. Keeping the generation outside the
    // map avoids adding it to every query key.
    if (planning_generation_ != planning_generation) {
      cache_.clear();
      planning_generation_ = planning_generation;
    }
    auto iter = cache_.find(query);
    if (iter != cache_.end()) {
      return iter->second;
    }
    GS_AUTO(cache_value_res, global_cache_->Get(stats, query));
    cache_.emplace(query, cache_value_res);
    return cache_value_res;
  }

 private:
  std::shared_ptr<GlobalQueryCache> global_cache_;
  uint64_t planning_generation_{0};
  std::unordered_map<std::string, std::shared_ptr<CacheValue>> cache_;
};
}  // namespace execution
}  // namespace neug
