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

#include "neug/compiler/catalog/catalog.h"

#include <algorithm>
#include <limits>
#include <tuple>

#include "neug/compiler/common/string_format.h"
#include "neug/compiler/common/string_utils.h"
#include "neug/utils/exception/exception.h"

using namespace neug::common;

namespace neug {
namespace catalog {

namespace {
std::string getChildRelTableName(const EdgeSchema& edgeSchema) {
  return edgeSchema.edge_label_name + "_" + edgeSchema.src_label_name + "_" +
         edgeSchema.dst_label_name;
}

bool nameEquals(std::string_view lhs, std::string_view rhs) {
  return common::StringUtils::caseInsensitiveEquals(lhs, rhs);
}
}  // namespace

bool Catalog::hasGraphEntry(const std::string& name) const {
  return schema_.HasGraphEntry(name);
}

result<const ProjectedGraphEntry*> Catalog::getGraphEntry(
    const std::string& name) const {
  return schema_.GetGraphEntry(name);
}

std::vector<std::string> Catalog::getGraphEntryNames() const {
  return schema_.GetGraphEntryNames();
}

bool Catalog::containsTable(const std::string& tableName,
                            bool useInternal) const {
  for (auto& entry : schema_.get_all_vertex_schemas()) {
    if (entry != nullptr &&
        schema_.is_vertex_label_valid(entry->get_entry_id()) &&
        nameEquals(entry->label_name, tableName)) {
      return true;
    }
  }
  for (auto& [_, edgeSchema] : schema_.get_all_edge_schemas()) {
    if (!schema_.is_vertex_label_valid(edgeSchema->getSrcTableID()) ||
        !schema_.is_vertex_label_valid(edgeSchema->getDstTableID())) {
      continue;
    }
    if (nameEquals(edgeSchema->edge_label_name, tableName) ||
        nameEquals(getChildRelTableName(*edgeSchema), tableName)) {
      return true;
    }
  }
  return false;
}

bool Catalog::containsTable(table_id_t tableID, bool useInternal) const {
  if (tableID <= std::numeric_limits<label_t>::max() &&
      schema_.is_vertex_label_valid(static_cast<label_t>(tableID))) {
    return true;
  }
  for (auto& [_, edgeSchema] : schema_.get_all_edge_schemas()) {
    if (edgeSchema->get_entry_id() == tableID ||
        edgeSchema->getLabelId() == tableID) {
      return true;
    }
  }
  return false;
}

const SchemaEntry* Catalog::getTableCatalogEntry(table_id_t tableID) const {
  if (tableID <= std::numeric_limits<label_t>::max() &&
      schema_.is_vertex_label_valid(static_cast<label_t>(tableID))) {
    return schema_.get_vertex_schema(static_cast<label_t>(tableID)).get();
  }
  const EdgeSchema* labelMatch = nullptr;
  for (auto& [_, edgeSchema] : schema_.get_all_edge_schemas()) {
    if (edgeSchema->get_entry_id() == tableID) {
      return edgeSchema.get();
    }
    if (edgeSchema->getLabelId() == tableID) {
      if (labelMatch != nullptr) {
        THROW_SCHEMA_MISMATCH(
            stringFormat("Edge label id {} maps to multiple edge schemas.",
                         std::to_string(tableID)));
      }
      labelMatch = edgeSchema.get();
    }
  }
  if (labelMatch != nullptr) {
    return labelMatch;
  }
  THROW_SCHEMA_MISMATCH(stringFormat(
      "Cannot find table catalog entry with id {}.", std::to_string(tableID)));
}

SchemaEntry* Catalog::getTableCatalogEntry(const std::string& tableName,
                                           bool useInternal) const {
  VertexSchema* vertexResult = nullptr;
  for (auto& entry : schema_.get_all_vertex_schemas()) {
    if (entry == nullptr ||
        !schema_.is_vertex_label_valid(entry->get_entry_id()) ||
        !nameEquals(entry->label_name, tableName)) {
      continue;
    }
    if (vertexResult != nullptr) {
      THROW_SCHEMA_MISMATCH(stringFormat(
          "{} maps to multiple vertex labels in catalog.", tableName));
    }
    vertexResult = entry.get();
  }
  if (vertexResult != nullptr) {
    return vertexResult;
  }
  EdgeSchema* result = nullptr;
  for (auto& [_, edgeSchema] : schema_.get_all_edge_schemas()) {
    if (!schema_.is_vertex_label_valid(edgeSchema->getSrcTableID()) ||
        !schema_.is_vertex_label_valid(edgeSchema->getDstTableID())) {
      continue;
    }
    if (!nameEquals(edgeSchema->edge_label_name, tableName) &&
        !nameEquals(getChildRelTableName(*edgeSchema), tableName)) {
      continue;
    }
    if (result != nullptr) {
      THROW_SCHEMA_MISMATCH(stringFormat(
          "{} has multiple source/destination pairs in catalog.", tableName));
    }
    result = edgeSchema.get();
  }
  if (result == nullptr) {
    THROW_SCHEMA_MISMATCH(
        stringFormat("{} does not exist in catalog.", tableName));
  }
  return result;
}

std::vector<VertexSchema*> Catalog::getNodeTableEntries(
    bool useInternal) const {
  std::vector<VertexSchema*> result;
  for (auto& entry : schema_.get_all_vertex_schemas()) {
    if (entry != nullptr &&
        schema_.is_vertex_label_valid(entry->get_entry_id())) {
      result.push_back(entry.get());
    }
  }
  return result;
}

std::vector<EdgeSchema*> Catalog::getRelTableEntries(bool useInternal) const {
  std::vector<EdgeSchema*> result;
  for (auto& [_, entry] : schema_.get_all_edge_schemas()) {
    if (!schema_.is_vertex_label_valid(entry->getSrcTableID()) ||
        !schema_.is_vertex_label_valid(entry->getDstTableID())) {
      continue;
    }
    result.push_back(entry.get());
  }
  std::sort(result.begin(), result.end(), [](const auto* lhs, const auto* rhs) {
    return std::tie(lhs->edge_label_id, lhs->src_label_id, lhs->dst_label_id,
                    lhs->entry_id) < std::tie(rhs->edge_label_id,
                                              rhs->src_label_id,
                                              rhs->dst_label_id, rhs->entry_id);
  });
  return result;
}

std::vector<SchemaEntry*> Catalog::getTableEntries(bool useInternal) const {
  std::vector<SchemaEntry*> result;
  for (auto* entry : getNodeTableEntries(useInternal)) {
    result.push_back(entry);
  }
  for (auto* entry : getRelTableEntries(useInternal)) {
    result.push_back(entry);
  }
  return result;
}

bool Catalog::containsRelGroup(const std::string& name) const {
  common::idx_t count = 0;
  for (auto& [_, edgeSchema] : schema_.get_all_edge_schemas()) {
    if (!schema_.is_vertex_label_valid(edgeSchema->getSrcTableID()) ||
        !schema_.is_vertex_label_valid(edgeSchema->getDstTableID())) {
      continue;
    }
    if (nameEquals(edgeSchema->edge_label_name, name)) {
      ++count;
    }
  }
  return count > 1;
}

std::vector<EdgeSchema*> Catalog::getRelGroupEntry(
    const std::string& name) const {
  std::vector<EdgeSchema*> result;
  for (auto& [_, edgeSchema] : schema_.get_all_edge_schemas()) {
    if (!schema_.is_vertex_label_valid(edgeSchema->getSrcTableID()) ||
        !schema_.is_vertex_label_valid(edgeSchema->getDstTableID())) {
      continue;
    }
    if (nameEquals(edgeSchema->edge_label_name, name)) {
      result.push_back(edgeSchema.get());
    }
  }
  std::sort(result.begin(), result.end(), [](const auto* lhs, const auto* rhs) {
    return std::tie(lhs->edge_label_id, lhs->src_label_id, lhs->dst_label_id,
                    lhs->entry_id) < std::tie(rhs->edge_label_id,
                                              rhs->src_label_id,
                                              rhs->dst_label_id, rhs->entry_id);
  });
  if (result.empty()) {
    THROW_SCHEMA_MISMATCH(
        stringFormat("Cannot find rel group entry {}.", name));
  }
  return result;
}

}  // namespace catalog
}  // namespace neug
