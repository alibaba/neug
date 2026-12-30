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

#include "neug/utils/api.h"

namespace neug::main {
class MetadataManager;

// The extension ABI has no context argument. Bind it to the pinned snapshot
// only for the duration of a synchronous call, restoring nested callers.
class NEUG_API MetadataScope {
 public:
  explicit MetadataScope(MetadataManager* manager);
  ~MetadataScope();
  MetadataScope(const MetadataScope&) = delete;
  MetadataScope& operator=(const MetadataScope&) = delete;

  static MetadataManager* current();

 private:
  MetadataManager* previous_;
};
}  // namespace neug::main
