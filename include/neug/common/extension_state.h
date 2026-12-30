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

namespace neug {
class ModuleFactory;

// The graph carries an extension snapshot through ordinary COW publication.
// Storage only consumes its module factories. The owner of the snapshot
// decides which additional registrations to retain and how to build them.
class NEUG_API ExtensionState {
 public:
  virtual ~ExtensionState() = default;
  virtual ModuleFactory& modules() const = 0;
};

// The extension ABI has no context argument. Bind it to the pinned snapshot
// only for the duration of a synchronous call, restoring nested callers.
class NEUG_API ExtensionScope {
 public:
  explicit ExtensionScope(ExtensionState* state);
  ~ExtensionScope();
  ExtensionScope(const ExtensionScope&) = delete;
  ExtensionScope& operator=(const ExtensionScope&) = delete;

  static ExtensionState* current();

 private:
  ExtensionState* previous_;
};
}  // namespace neug
