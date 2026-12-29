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

#include "neug/execution/common/params_map.h"

namespace neug::gds {

// Predicate runners borrow parameters through synchronous compute/sink calls.
// Their default must outlive the runner rather than bind a temporary empty map.
inline const execution::ParamsMap& empty_gds_params() {
  static const execution::ParamsMap params;
  return params;
}

}  // namespace neug::gds
