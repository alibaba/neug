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

#include "glog/logging.h"

#include "neug/generated/proto/response/response.pb.h"
#include "neug/utils/api.h"

namespace neug {

// Throws std::domain_error if a value cannot be represented in Bolt JSON.
NEUG_API std::string results_to_bolt_response(
    const neug::QueryResponse& table,
    const std::vector<std::string>& column_names);

}  // namespace neug
