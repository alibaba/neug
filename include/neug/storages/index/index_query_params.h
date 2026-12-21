/**
 * Copyright 2020 Alibaba Group Holding Limited.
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

#include <limits>
#include <optional>
#include <vector>

#include "neug/storages/index/storage_index.h"

namespace neug {

struct SingleQueryParams final : IndexQueryParams {
  // Equality keys for a point lookup or IN; distinct keys share one budget.
  std::vector<Value> values;
  size_t budget = std::numeric_limits<size_t>::max();
};

struct RangeQueryParams final : IndexQueryParams {
  std::optional<Value> lower;
  bool include_lower = true;
  std::optional<Value> upper;
  bool include_upper = true;
  size_t budget = std::numeric_limits<size_t>::max();
};

struct TextPatternParams final : IndexQueryParams {
  Value pattern;
};

}  // namespace neug
