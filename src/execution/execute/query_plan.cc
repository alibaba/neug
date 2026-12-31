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

#include "neug/execution/execute/query_plan.h"

#include "neug/compiler/planner/graph_planner.h"
#include "neug/execution/execute/plan_parser.h"
#include "neug/storages/graph/graph_stats.h"
#include "neug/utils/pb_utils.h"

namespace neug::execution {

result<std::shared_ptr<PreparedQuery>> CompileQuery(IGraphPlanner& planner,
                                                    const GraphStats& stats,
                                                    const std::string& query) {
  const auto& schema = stats.schema();
  GS_AUTO(plan_result, planner.compilePlan(query, &schema, stats));
  ContextMeta ctx_meta;
  GS_AUTO(pipeline_result_pair, PlanParser::get().parse_execute_pipeline(
                                    schema, ctx_meta, plan_result.first));

  MetaDatas result_schema;
  for (const auto& name :
       parse_result_schema_column_names(plan_result.second)) {
    result_schema.add_name(name);
  }

  return std::make_shared<PreparedQuery>(
      std::move(pipeline_result_pair.first),
      PlanParser::parse_params_type(plan_result.first), result_schema,
      plan_result.first.flag());
}

}  // namespace neug::execution
