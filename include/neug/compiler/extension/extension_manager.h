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

/**
 * This file is originally from the Kùzu project
 * (https://github.com/kuzudb/kuzu) Licensed under the MIT License. Modified by
 * Zhou Xiaoli in 2025 to support Neug-specific features.
 */

#pragma once

#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>

#include "neug/utils/result.h"

namespace neug {

struct NeugDBConfig;
namespace main {
class MetadataManager;
}

struct ExtensionEntry {
  const char* name;
  const char* extensionName;
};

class ExtensionManager {
 public:
  using InitFunc = void (*)();
  using Metadata = std::shared_ptr<main::MetadataManager>;

#ifdef NEUG_BUILD_TEST
  void RegisterTestExtension(const std::string& name,
                             std::function<void()> init) {
    std::lock_guard<std::mutex> lock(mutex_);
    test_initializers_[name] = std::move(init);
  }
#endif

  /// Load installed extensions when enabled, logging failures without throwing.
  void Open(const NeugDBConfig& config, Metadata& bootstrap);

  Status InstallExtension(const std::string& name,
                          const std::string& repository = {});
  // Returns a sealed candidate. The caller publishes it with the graph.
  result<Metadata> LoadExtension(const std::string& name, const Metadata& base);
  Status UninstallExtension(const std::string& name);

 private:
  Status Initialize(const std::string& canonical_name,
                    main::MetadataManager& staged);

  static std::string NormalizeExtensionName(std::string name);

  std::mutex mutex_;
#ifdef NEUG_BUILD_TEST
  std::unordered_map<std::string, std::function<void()>> test_initializers_;
#endif
};

}  // namespace neug
