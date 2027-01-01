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

#include <memory>
#include <utility>

#include "neug/compiler/catalog/catalog.h"
#include "neug/compiler/main/metadata_manager.h"
#include "neug/storages/graph/graph_stats.h"

namespace neug::main {

// One compilation borrows its database services and the caller's pinned
// GraphView. Only the local catalog view is bound to this schema.
class CompilationContext {
 public:
  CompilationContext(MetadataManager& database, GraphStats stats)
      : catalog_(database.getCatalog()->clone(&stats.schema())),
        stats_(std::move(stats)),
        memory_manager_(*database.getMemoryManager()) {}

  catalog::Catalog& getCatalog() { return *catalog_; }
  const catalog::Catalog& getCatalog() const { return *catalog_; }
  const GraphStats& getGraphStats() const { return stats_; }
  storage::MemoryManager& getMemoryManager() const { return memory_manager_; }

 private:
  std::unique_ptr<catalog::Catalog> catalog_;
  GraphStats stats_;
  storage::MemoryManager& memory_manager_;
};

}  // namespace neug::main
