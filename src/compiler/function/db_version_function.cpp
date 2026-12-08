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

#include "neug/compiler/function/db_version_function.h"

#include "neug/common/columns/value_columns.h"
#include "neug/compiler/function/neug_call_function.h"
#include "neug/execution/common/context.h"
#include "neug/storages/checkpoint_manifest.h"
#include "neug/version.h"

namespace neug::function {

function_set DbVersionFunction::getFunctionSet() {
  auto function = std::make_unique<NeugCallFunction>(
      name, call_input_types{},
      call_output_columns{
          {"engine_version", common::DataType(common::DataTypeId::kVarchar)},
          {"max_data_version", common::DataType(common::DataTypeId::kInt64)}});

  function->bindFunc = [](const Schema&, const execution::ContextMeta&,
                          const ::physical::PhysicalPlan&, int) {
    return std::make_unique<CallFuncInputBase>();
  };
  function->execFunc = [](const CallFuncInputBase&, IStorageInterface&) {
    ValueColumnBuilder<std::string> engine_version;
    engine_version.push_back_opt(NEUG_VERSION_STRING);
    ValueColumnBuilder<int64_t> max_data_version;
    max_data_version.push_back_opt(CheckpointManifest::kFormatVersion);

    DataChunk chunk;
    chunk.set(0, engine_version.finish());
    chunk.set(1, max_data_version.finish());
    execution::Context ctx;
    ctx.append_chunk(std::move(chunk));
    ctx.tag_ids = {0, 1};
    return ctx;
  };

  function_set functions;
  functions.push_back(std::move(function));
  return functions;
}

}  // namespace neug::function
