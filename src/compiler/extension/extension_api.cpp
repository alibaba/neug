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

#include "neug/compiler/extension/extension_api.h"

namespace neug {
namespace extension {

void ExtensionAPI::registerExtension(const ExtensionInfo& info) {
  auto* owner = main::MetadataRegistry::getMetadata();
  std::lock_guard<std::mutex> lock(owner->extensions_mutex);
  owner->extensions[info.name] = info;
}

std::unordered_map<std::string, ExtensionInfo>
ExtensionAPI::getLoadedExtensionsSnapshot() {
  auto* owner = main::MetadataRegistry::getMetadata();
  std::lock_guard<std::mutex> lock(owner->extensions_mutex);
  return owner->extensions;
}

}  // namespace extension
}  // namespace neug
