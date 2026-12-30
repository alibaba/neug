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
#include <functional>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <string>
#include <string_view>
#include <unordered_map>
#include <variant>

#include "neug/compiler/planner/graph_planner.h"
#include "neug/execution/common/params_map.h"
#include "neug/execution/execute/pipeline.h"
#include "neug/execution/execute/plan_parser.h"
#include "neug/generated/proto/response/response.pb.h"
#include "neug/storages/graph/graph_stats.h"
#include "neug/utils/access_mode.h"

namespace neug {
namespace execution {

enum class PlanKind : uint8_t { kQuery, kGraphRead };

// Both cache levels own their keys. Borrow the caller's string on hits, even
// for long Cypher queries. A projection name can itself be valid Cypher.
struct CacheKey {
  PlanKind kind;
  std::string text;

  struct View {
    PlanKind kind;
    std::string_view text;
  };
  operator View() const { return {kind, text}; }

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

struct CacheValue {
  std::variant<Pipeline, physical::Subgraph> plan;
  ParamsMetaMap params_type;
  neug::MetaDatas result_schema;
  physical::ExecutionFlag flags;

  CacheValue(Pipeline pipeline, ParamsMetaMap params_type,
             const neug::MetaDatas& result_schema,
             physical::ExecutionFlag flags)
      : plan(std::move(pipeline)),
        params_type(std::move(params_type)),
        result_schema(result_schema),
        flags(flags) {}

  CacheValue(physical::Subgraph projection, ParamsMetaMap params_type)
      : plan(std::move(projection)), params_type(std::move(params_type)) {}
};

using PlanCacheMap = std::unordered_map<CacheKey, std::shared_ptr<CacheValue>,
                                        CacheKey::Hash, CacheKey::Equal>;

// Both plan kinds can bind functions. Keep the two independent versions on
// each cache, not on every key.
struct PlanCacheGeneration {
  uint64_t snapshot = 0;
  uint64_t functions = 0;
  bool operator==(const PlanCacheGeneration&) const = default;
};

/**
 * @brief A global query cache to store compiled physical plans for queries for
 * a NeugDB instance. It can be shared across multiple ExecutionSlot instances,
 * is not exactly global, since there could be multiple NeugDB instances in a
 * single process.
 *
 * The methods are all thread-safe.
 */
class GlobalQueryCache {
 public:
  GlobalQueryCache(std::shared_ptr<IGraphPlanner> planner)
      : planner_(planner) {}

  PlanCacheGeneration generation(const GraphStats& stats) const {
    return {stats.planning_generation(), planner_->functionCatalogVersion()};
  }

  result<std::shared_ptr<CacheValue>> Get(const GraphStats& stats,
                                          std::string_view text,
                                          PlanKind kind = PlanKind::kQuery) {
    const auto current = generation(stats);
    {
      std::shared_lock<std::shared_mutex> read_lock(mutex_);
      if (current == generation_) {
        auto iter = cache_.find(CacheKey::View{kind, text});
        if (iter != cache_.end()) {
          return iter->second;
        }
      }
    }

    CacheKey key{kind, std::string(text)};
    auto compiled = CompileUncached(stats, key.text, kind);
    if (!compiled) {
      RETURN_ERROR(compiled.error());
    }

    std::unique_lock<std::shared_mutex> write_lock(mutex_);
    // Late compiles must never roll back either generation, even if the
    // other one advanced while compiling.
    if (current.snapshot < generation_.snapshot ||
        current.functions < generation_.functions) {
      return compiled;
    }
    if (current != generation_) {
      generation_ = current;
      cache_.clear();
    }
    return cache_.emplace(std::move(key), std::move(*compiled)).first->second;
  }

  // Compile against a private graph view without reading or populating the
  // shared cache. Explicit write transactions use this after a successful
  // schema, bulk, or transient mutation changes their planning inputs.
  result<std::shared_ptr<CacheValue>> CompileUncached(
      const GraphStats& stats, const std::string& query,
      PlanKind kind = PlanKind::kQuery) {
    if (kind == PlanKind::kGraphRead) {
      auto projection = planner_->compileProjectedGraph(query, stats);
      if (!projection) {
        RETURN_ERROR(projection.error());
      }
      auto params_type = PlanParser::parse_params_type(*projection);
      return std::make_shared<CacheValue>(std::move(*projection),
                                          std::move(params_type));
    }
    const auto& schema = stats.schema();
    GS_AUTO(plan_result, planner_->compilePlan(query, &schema, stats));
    ContextMeta ctx_meta;
    GS_AUTO(pipeline_result_pair, PlanParser::get().parse_execute_pipeline(
                                      schema, ctx_meta, plan_result.first));
    auto pipeline_result = std::move(pipeline_result_pair.first);

    const auto& rt_names = parse_result_schema_column_names(plan_result.second);

    neug::MetaDatas sch;
    for (size_t i = 0; i < rt_names.size(); ++i) {
      const auto& rt_name = rt_names[i];
      sch.add_name(rt_name);
    }

    auto params_type =
        execution::PlanParser::parse_params_type(plan_result.first);
    return std::make_shared<CacheValue>(std::move(pipeline_result),
                                        std::move(params_type), sch,
                                        plan_result.first.flag());
  }

 private:
  std::shared_ptr<IGraphPlanner> planner_;
  PlanCacheGeneration generation_;
  PlanCacheMap cache_;
  mutable std::shared_mutex mutex_;
};

/**
 * One local query cache for each ExecutionSlot.
 */
class LocalQueryCache {
 public:
  LocalQueryCache(std::shared_ptr<GlobalQueryCache> global_cache)
      : global_cache_(global_cache) {}
  ~LocalQueryCache() = default;
  result<std::shared_ptr<CacheValue>> Get(const GraphStats& stats,
                                          std::string_view text,
                                          PlanKind kind = PlanKind::kQuery) {
    const auto current = global_cache_->generation(stats);
    // An ExecutionSlot is leased exclusively.
    if (current != generation_) {
      cache_.clear();
      generation_ = current;
    }
    auto iter = cache_.find(CacheKey::View{kind, text});
    if (iter != cache_.end()) {
      return iter->second;
    }
    auto value = global_cache_->Get(stats, text, kind);
    if (value) {
      cache_.emplace(CacheKey{kind, std::string(text)}, *value);
    }
    return value;
  }

  result<std::shared_ptr<CacheValue>> CompileUncached(
      const GraphStats& stats, const std::string& query) {
    return global_cache_->CompileUncached(stats, query);
  }

 private:
  std::shared_ptr<GlobalQueryCache> global_cache_;
  PlanCacheGeneration generation_;
  PlanCacheMap cache_;
};
}  // namespace execution
}  // namespace neug
