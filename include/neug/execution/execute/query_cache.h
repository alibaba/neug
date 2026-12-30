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
#include <utility>

namespace neug::execution {

struct PreparedQuery;
using CacheValue = PreparedQuery;

// L2 is shared by the slots of one database. A miss never changes its
// generation: compilation can fail or finish after a newer plan is published.
class GlobalQueryCache {
 public:
  std::shared_ptr<CacheValue> Lookup(uint64_t generation,
                                     const std::string& query) const {
    std::shared_lock lock(mutex_);
    if (generation != planning_generation_) {
      return nullptr;
    }
    auto it = cache_.find(query);
    return it == cache_.end() ? nullptr : it->second;
  }

  // Return the plan the caller should use. Concurrent misses for the same
  // generation and query must all adopt the first plan inserted into L2.
  std::shared_ptr<CacheValue> InsertOrGet(
      uint64_t generation, const std::string& query,
      std::shared_ptr<CacheValue> candidate) {
    std::unique_lock lock(mutex_);
    if (generation < planning_generation_) {
      // A pinned reader may keep this plan in its L1 only.
      return candidate;
    }
    if (generation > planning_generation_) {
      planning_generation_ = generation;
      cache_.clear();
    }
    return cache_.try_emplace(query, std::move(candidate)).first->second;
  }

 private:
  uint64_t planning_generation_{0};
  std::unordered_map<std::string, std::shared_ptr<CacheValue>> cache_;
  mutable std::shared_mutex mutex_;
};

// L1 belongs to an exclusively leased slot and follows its current view.
// Both L2 hits and successful write-backs populate L1 with the returned plan.
class LocalQueryCache {
 public:
  explicit LocalQueryCache(std::shared_ptr<GlobalQueryCache> global_cache)
      : global_cache_(std::move(global_cache)) {}

  std::shared_ptr<CacheValue> Lookup(uint64_t generation,
                                     const std::string& query) {
    SetGeneration(generation);
    auto it = cache_.find(query);
    if (it != cache_.end()) {
      return it->second;
    }
    auto plan = global_cache_->Lookup(generation, query);
    if (plan) {
      cache_.emplace(query, plan);
    }
    return plan;
  }

  std::shared_ptr<CacheValue> InsertOrGet(
      uint64_t generation, const std::string& query,
      std::shared_ptr<CacheValue> candidate) {
    SetGeneration(generation);
    auto plan =
        global_cache_->InsertOrGet(generation, query, std::move(candidate));
    cache_.insert_or_assign(query, plan);
    return plan;
  }

 private:
  void SetGeneration(uint64_t generation) {
    if (planning_generation_ != generation) {
      cache_.clear();
      planning_generation_ = generation;
    }
  }

  std::shared_ptr<GlobalQueryCache> global_cache_;
  uint64_t planning_generation_{0};
  std::unordered_map<std::string, std::shared_ptr<CacheValue>> cache_;
};

}  // namespace neug::execution
