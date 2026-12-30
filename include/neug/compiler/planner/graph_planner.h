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

#include <optional>
#include <string>
#include <vector>

#include "neug/compiler/extension/extension_action.h"
#include "neug/generated/proto/plan/physical.pb.h"
#include "neug/storages/graph/graph_stats.h"
#include "neug/storages/graph/schema.h"
#include "neug/utils/access_mode.h"
#include "neug/utils/result.h"

namespace neug {

enum class ExplainMode {
  kNone,
  kExplain,
  kProfile,
};

enum class QueryKind {
  kRegular,
  kAdmin,
};

enum class AdminType : uint8_t {
  kCheckpoint,
  kInstallExtension,
  kLoadExtension,
  kUninstallExtension,
};

struct ExtensionAdminInfo {
  extension::ExtensionAction action;
  std::string name;
  std::string repository;
};

struct AdminRequest {
  AdminType type;
  std::optional<ExtensionAdminInfo> extension;
};

struct QueryAnalysis {
  AccessMode access_mode = AccessMode::kRead;
  ExplainMode explain_mode = ExplainMode::kNone;
  QueryKind kind = QueryKind::kRegular;
  std::optional<AdminRequest> admin;

  bool isAdmin() const {
    return kind == QueryKind::kAdmin && admin.has_value();
  }
  bool checkpoint() const {
    return isAdmin() && admin->type == AdminType::kCheckpoint;
  }
};

/**
 * @brief Graph planner interface. Receive the cypher query, and generate the
 * executable plan.
 */
class IGraphPlanner {
 public:
  IGraphPlanner() {}

  virtual std::string type() const = 0;

  virtual ~IGraphPlanner() = default;

  /**
   * @brief Generate the executable plan.
   * @param query The cypher query.
   * @return The executable plan.
   */
  virtual result<std::pair<physical::PhysicalPlan, std::string>> compilePlan(
      const std::string& query, const Schema* schema,
      const GraphStats& stats) = 0;

  // Function bindings can change independently of the pinned graph snapshot.
  virtual uint64_t functionCatalogVersion() const { return 0; }

  // Compile a named projection against the same pinned snapshot as the cache
  // lookup. Planners without graph traversal support can still handle Cypher.
  virtual result<physical::Subgraph> compileProjectedGraph(
      const std::string&, const GraphStats&) const {
    RETURN_ERROR(Status(StatusCode::ERR_NOT_SUPPORTED,
                        "Graph reads require the GOpt planner"));
  }

  // Classifies schema-independent query properties without compiling a plan.
  // Access-mode inference cannot distinguish insert from general update
  // statements because that requires operator-combination analysis.
  virtual QueryAnalysis analyzeQuery(const std::string& query) const = 0;
};

}  // namespace neug
