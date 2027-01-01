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
namespace main {
class MetadataManager;
}

// Legacy extension entry points take no database argument. Restore the
// caller's registries after nested work. Both registries belong to the open
// database.
class NEUG_API ExtensionScope final {
 public:
  explicit ExtensionScope(main::MetadataManager& owner);
  ~ExtensionScope();
  ExtensionScope(const ExtensionScope&) = delete;
  ExtensionScope& operator=(const ExtensionScope&) = delete;

  static ExtensionScope* current();
  main::MetadataManager& metadata;
  ModuleFactory& modules;

 private:
  static void set(ExtensionScope* scope);
  ExtensionScope* previous_;
};
}  // namespace neug
