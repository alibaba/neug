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

#include <yaml-cpp/node/node.h>
#include <filesystem>
#include <memory>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include "kuzu_fwd.h"
#include "neug/common/extension_state.h"
#include "neug/compiler/main/option_config.h"
#include "neug/compiler/storage/buffer_manager/memory_manager.h"
#include "neug/storages/graph/graph_entry.h"
#include "neug/storages/graph/graph_stats.h"
#include "neug/utils/api.h"
#include "neug/utils/io/vfs/file_system.h"

namespace neug {
class ModuleFactory;
namespace extension {
/**
 * @brief Basic information for an extension.
 *
 * ExtensionInfo describes the metadata of an extension.
 * @field name        Unique name of the extension.
 * @field description Brief description of the extension's functionality.
 */
struct ExtensionInfo {
  std::string name;
  std::string description;
};

}  // namespace extension
namespace common {
class FileSystem;
}  // namespace common

namespace catalog {
class CatalogEntry;
}

class GraphStats;
class Schema;

namespace function {
struct Function;
}

namespace extension {
struct ExtensionUtils;
}  // namespace extension

namespace storage {
class StorageExtension;
}  // namespace storage

namespace main {
struct ExtensionOption;
class DatabaseManager;
class ClientContext;

// A published graph owns sealed runtime registrations. Query clones share
// them and add schema/statistics for the pinned view.
class NEUG_API MetadataManager : public ExtensionState {
  friend class EmbeddedShell;
  friend class ClientContext;
  friend class Connection;
  friend class StorageDriver;
  friend class testing::BaseGraphTest;
  friend class testing::PrivateGraphTest;
  friend class transaction::TransactionContext;
  friend struct extension::ExtensionUtils;

 public:
  MetadataManager(const MetadataManager&) = delete;
  MetadataManager& operator=(const MetadataManager&) = delete;
  MetadataManager();
  ~MetadataManager() override;

  catalog::Catalog* getCatalog() { return catalog.get(); }

  neug::fsys::FileSystemRegistry* getVFS() const { return vfs.get(); }

  std::unique_ptr<MetadataManager> clone(const Schema* schema,
                                         const GraphStats& stats) const;

  std::shared_ptr<GraphStats> getGraphStats() const;

  // A query clone shares sealed registrations. Only LOAD forks the maps.
  std::shared_ptr<MetadataManager> forkForLoad() const;
  void seal();
  ModuleFactory& modules() const override { return *registrations_->modules; }
  bool loaded(const std::string& name) const {
    return registrations_->names.contains(name);
  }
  void markLoaded(const std::string& name);
  void retainLibrary(std::shared_ptr<void> library);
  void registerExtension(const extension::ExtensionInfo& info);
  const auto& extensions() const { return registrations_->info; }

 private:
  struct Registrations {
    // Registered callbacks and their destructors may live in these libraries.
    // Release the libraries last, including on a failed Init.
    std::vector<std::shared_ptr<void>> libraries;
    std::unordered_map<std::string, extension::ExtensionInfo> info;
    std::unordered_set<std::string> names;
    std::shared_ptr<ModuleFactory> modules;
  };
  MetadataManager(std::unique_ptr<catalog::Catalog> catalog,
                  GraphStats statsManager,
                  std::shared_ptr<storage::MemoryManager> memoryManager,
                  std::shared_ptr<neug::fsys::FileSystemRegistry> vfs,
                  std::shared_ptr<Registrations> registrations);

  std::shared_ptr<Registrations> registrations_;
  std::unique_ptr<catalog::Catalog> catalog;
  GraphStats statsManager;
  std::shared_ptr<storage::MemoryManager> memoryManager;
  std::shared_ptr<neug::fsys::FileSystemRegistry> vfs;
};

}  // namespace main
}  // namespace neug
