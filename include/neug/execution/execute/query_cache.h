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

#include <compare>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <string>
#include <string_view>
#include <type_traits>
#include <unordered_map>
#include <utility>
#include <variant>

namespace neug::execution {

struct PreparedQuery;
struct PreparedGraphRead;
using CacheValue = std::variant<std::shared_ptr<PreparedQuery>,
                                std::shared_ptr<PreparedGraphRead>>;

// A projection can be named "RETURN 1". Use the plan type to select its
// namespace so callers cannot pair a query key with a graph plan.
struct CacheKey {
  enum class Kind : uint8_t { kQuery, kGraphRead };
  Kind kind;
  std::string text;

  struct View {
    Kind kind;
    std::string_view text;
  };

  template <typename Plan>
  static View For(std::string_view text) {
    return {
        std::is_same_v<Plan, PreparedQuery> ? Kind::kQuery : Kind::kGraphRead,
        text};
  }

  // Lookups borrow text. Only the keys stored in L1 and L2 own it.
  explicit CacheKey(View key) : kind(key.kind), text(key.text) {}
  operator View() const noexcept { return {kind, text}; }

  struct Hash {
    using is_transparent = void;
    size_t operator()(View key) const noexcept {
      return std::hash<std::string_view>{}(key.text) ^
             static_cast<size_t>(key.kind);
    }
  };
  struct Equal {
    using is_transparent = void;
    bool operator()(View a, View b) const noexcept {
      return a.kind == b.kind && a.text == b.text;
    }
  };
};

using PlanCacheMap =
    std::unordered_map<CacheKey, CacheValue, CacheKey::Hash, CacheKey::Equal>;

// LOAD is database-wide, independent of graph snapshots. A reader pinned
// before DDL can use new rules, but must never publish an older rule set.
struct PlanGeneration {
  uint64_t extensions;
  uint64_t graph;

  PlanGeneration(uint64_t graph, uint64_t extensions = 0)
      : extensions(extensions), graph(graph) {}
  auto operator<=>(const PlanGeneration&) const = default;
};

// L2 is shared by the slots of one database. A miss never changes its
// generation: compilation can fail or finish after a newer plan is published.
class GlobalQueryCache {
 public:
  template <typename Plan = PreparedQuery>
  std::shared_ptr<Plan> Lookup(PlanGeneration generation,
                               std::string_view text) const {
    std::shared_lock lock(mutex_);
    if (generation != planning_generation_) {
      return nullptr;
    }
    auto key = CacheKey::For<Plan>(text);
    auto it = cache_.find(key);
    return it == cache_.end() ? nullptr
                              : std::get<std::shared_ptr<Plan>>(it->second);
  }

  // Return the plan the caller should use. Concurrent misses for the same
  // generation and query must all adopt the first plan inserted into L2.
  template <typename Plan>
  std::shared_ptr<Plan> InsertOrGet(PlanGeneration generation,
                                    std::string_view text,
                                    std::shared_ptr<Plan> candidate) {
    std::unique_lock lock(mutex_);
    if (generation < planning_generation_) {
      // A pinned reader may keep this plan in its L1 only.
      return candidate;
    }
    if (generation > planning_generation_) {
      planning_generation_ = generation;
      cache_.clear();
    }
    auto it = cache_
                  .try_emplace(CacheKey(CacheKey::For<Plan>(text)),
                               std::move(candidate))
                  .first;
    return std::get<std::shared_ptr<Plan>>(it->second);
  }

 private:
  PlanGeneration planning_generation_{0};
  PlanCacheMap cache_;
  mutable std::shared_mutex mutex_;
};

// L1 belongs to an exclusively leased slot and follows its current view.
// Both L2 hits and successful write-backs populate L1 with the returned plan.
class LocalQueryCache {
 public:
  explicit LocalQueryCache(std::shared_ptr<GlobalQueryCache> global_cache)
      : global_cache_(std::move(global_cache)) {}

  template <typename Plan = PreparedQuery>
  std::shared_ptr<Plan> Lookup(PlanGeneration generation,
                               std::string_view text) {
    SetGeneration(generation);
    auto key = CacheKey::For<Plan>(text);
    auto it = cache_.find(key);
    if (it != cache_.end()) {
      return std::get<std::shared_ptr<Plan>>(it->second);
    }
    auto plan = global_cache_->Lookup<Plan>(generation, text);
    if (plan) {
      cache_.emplace(CacheKey(key), plan);
    }
    return plan;
  }

  template <typename Plan>
  std::shared_ptr<Plan> InsertOrGet(PlanGeneration generation,
                                    std::string_view text,
                                    std::shared_ptr<Plan> candidate) {
    SetGeneration(generation);
    auto plan =
        global_cache_->InsertOrGet(generation, text, std::move(candidate));
    cache_.insert_or_assign(CacheKey(CacheKey::For<Plan>(text)), plan);
    return plan;
  }

 private:
  void SetGeneration(PlanGeneration generation) {
    if (planning_generation_ != generation) {
      cache_.clear();
      planning_generation_ = generation;
    }
  }

  std::shared_ptr<GlobalQueryCache> global_cache_;
  PlanGeneration planning_generation_{0};
  PlanCacheMap cache_;
};

}  // namespace neug::execution
