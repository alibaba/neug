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

#include <string>
#include <vector>

#include "neug/compiler/catalog/catalog_registry.h"
#include "neug/storages/graph/schema.h"

namespace neug::catalog {

// Lookup interface for a single compilation. The database registry and
// the caller's pinned schema must both outlive the view.
class NEUG_API Catalog final {
 public:
  Catalog(const CatalogRegistry& registry, const Schema& schema)
      : registry_(registry), schema_(schema) {}
  Catalog(const CatalogRegistry&, const Schema&&) = delete;
  Catalog(const CatalogRegistry&&, const Schema&) = delete;

  // ----------------------------- Tables ----------------------------

  // Check if table entry exists.
  bool containsTable(const std::string& tableName,
                     bool useInternal = true) const;
  bool containsTable(common::table_id_t tableID, bool useInternal = true) const;
  // Get table entry with name.
  SchemaEntry* getTableCatalogEntry(const std::string& tableName,
                                    bool useInternal = true) const;
  // Get table entry with id.
  const SchemaEntry* getTableCatalogEntry(common::table_id_t tableID) const;
  // Get all node table entries.
  std::vector<VertexSchema*> getNodeTableEntries(bool useInternal = true) const;
  // Get all rel table entries.
  std::vector<EdgeSchema*> getRelTableEntries(bool useInternal = true) const;
  // Get all table entries.
  std::vector<SchemaEntry*> getTableEntries(bool useInternal = true) const;

  // ------------------------- Projected graphs -------------------------

  bool hasGraphEntry(const std::string& name) const;
  result<const ProjectedGraphEntry*> getGraphEntry(
      const std::string& name) const;
  std::vector<std::string> getGraphEntryNames() const;

  // ----------------------------- Rel groups ----------------------------

  // Check if rel group entry exists.
  bool containsRelGroup(const std::string& name) const;
  // Get rel group entry with name.
  std::vector<EdgeSchema*> getRelGroupEntry(const std::string& name) const;

  // Database registrations. Keep registration and removal off the view.
  bool containsType(const std::string& name) const {
    return registry_.containsType(name);
  }
  common::DataType getType(const std::string& name) const {
    return registry_.getType(name);
  }
  bool containsFunction(const std::string& name,
                        bool useInternal = false) const {
    return registry_.containsFunction(name, useInternal);
  }
  CatalogEntry* getFunctionEntry(const std::string& name,
                                 bool useInternal = false) const {
    return registry_.getFunctionEntry(name, useInternal);
  }
  const function::Function* getFunctionWithSignature(
      const std::string& signatureName) const {
    return registry_.getFunctionWithSignature(signatureName);
  }
  std::vector<FunctionCatalogEntry*> getFunctionEntries() const {
    return registry_.getFunctionEntries();
  }
  bool containsRule(const std::string& name) const {
    return registry_.containsRule(name);
  }
  std::vector<RuleCatalogEntry*> getRuleEntries() const {
    return registry_.getRuleEntries();
  }

 private:
  const CatalogRegistry& registry_;
  const Schema& schema_;
};

// Keep the Catalog spelling used by native binding and optimizer callbacks.
using CatalogView = Catalog;

}  // namespace neug::catalog
