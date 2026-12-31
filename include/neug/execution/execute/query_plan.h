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

#include <memory>
#include <string>
#include <utility>

#include "neug/execution/common/params_map.h"
#include "neug/execution/execute/pipeline.h"
#include "neug/generated/proto/plan/physical.pb.h"
#include "neug/generated/proto/response/response.pb.h"
#include "neug/utils/api.h"
#include "neug/utils/result.h"

namespace neug {
class IGraphPlanner;
class GraphStats;

namespace execution {

// Graph views, bound predicates, weights and parameters belong to one read.
struct PreparedGraphRead {
  const physical::Subgraph subgraph;
  const ParamsMetaMap params_type;
};

struct PreparedQuery {
  Pipeline pipeline;
  ParamsMetaMap params_type;
  neug::MetaDatas result_schema;
  physical::ExecutionFlag flags;

  PreparedQuery(Pipeline pipeline, ParamsMetaMap params_type,
                const neug::MetaDatas& result_schema,
                physical::ExecutionFlag flags)
      : pipeline(std::move(pipeline)),
        params_type(std::move(params_type)),
        result_schema(result_schema),
        flags(flags) {}
};

// Build against the caller's pinned view. ExecutionSlot decides whether
// to submit the resulting plan to the cache.
NEUG_API result<std::shared_ptr<PreparedQuery>> CompileQuery(
    IGraphPlanner& planner, const GraphStats& stats, const std::string& query);

}  // namespace execution
}  // namespace neug
