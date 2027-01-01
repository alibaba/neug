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

#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>

#include "neug/compiler/storage/buffer_manager/memory_manager.h"
#include "neug/storages/module/module_factory.h"
#include "neug/utils/api.h"
#include "neug/utils/io/vfs/file_system.h"

namespace neug {
namespace catalog {
class CatalogRegistry;
}

namespace extension {
struct ExtensionInfo {
  std::string name;
  std::string description;
};
}  // namespace extension

namespace main {

// Registrations and shared services for one open database. Schemas and
// graph statistics are supplied separately for each compilation.
class NEUG_API MetadataManager {
 public:
  ModuleFactory modules;
  std::mutex extensions_mutex;
  std::unordered_map<std::string, extension::ExtensionInfo> extensions;

  MetadataManager(const MetadataManager&) = delete;
  MetadataManager& operator=(const MetadataManager&) = delete;
  MetadataManager();
  virtual ~MetadataManager();

  catalog::CatalogRegistry& getCatalogRegistry() { return *registry; }
  const catalog::CatalogRegistry& getCatalogRegistry() const {
    return *registry;
  }

  neug::fsys::FileSystemRegistry* getVFS() const { return vfs.get(); }

  storage::MemoryManager* getMemoryManager() const {
    return memoryManager.get();
  }

 private:
  std::unique_ptr<catalog::CatalogRegistry> registry;
  std::unique_ptr<storage::MemoryManager> memoryManager;
  std::unique_ptr<neug::fsys::FileSystemRegistry> vfs;
};

}  // namespace main
}  // namespace neug
