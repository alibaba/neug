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

#pragma once

#include "neug/compiler/function/neug_call_function.h"

namespace neug {
namespace gds {

// Extension-local inputs share immutable predicate expressions with the cached
// template, while parameter values belong only to the per-invocation copy.
// Use the existing virtual hook without changing any exported core class
// layout.
template <typename Input>
struct GDSInput : public function::CallFuncInputBase {
  execution::ParamsMap params;

  std::unique_ptr<function::CallFuncInputBase> bindParams(
      const execution::ParamsMap& parameters) const override {
    if (parameters.empty()) {
      return nullptr;
    }
    auto bound = std::make_unique<Input>(static_cast<const Input&>(*this));
    bound->params = parameters;
    return bound;
  }
};

}  // namespace gds
}  // namespace neug
