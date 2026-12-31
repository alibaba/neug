// this class will inheritate from graph_planner.h. and it implement the
// function of compilePlan by using the GDatabase, just like the behaviors in
// GOpt.Query test
#pragma once

#include <memory>
#include <string>

#include "neug/compiler/common/case_insensitive_map.h"
#include "neug/compiler/main/client_context.h"
#include "neug/compiler/main/metadata_manager.h"
#include "neug/compiler/main/metadata_registry.h"
#include "neug/compiler/planner/graph_planner.h"
#include "neug/storages/graph/schema.h"

namespace neug {

/**
 * @brief GOptPlanner is an implementation of IGraphPlanner that uses the GOpt
 * optimization framework to compile Cypher queries into executable physical
 * plans.
 * @note GOptPlanner is not thread-safe. Concurrent access to its methods
 * should be synchronized externally.
 * compilePlan: need read-lock.
 */
class GOptPlanner : public neug::IGraphPlanner {
 public:
  main::MetadataManager& metadata() const override { return *database; }

  inline std::string type() const override { return "gopt"; }

  virtual result<std::pair<physical::PhysicalPlan, std::string>> compilePlan(
      const std::string& query, const Schema* schema,
      const GraphStats& stats) override;

  QueryAnalysis analyzeQuery(const std::string& query) const override;

  physical::Subgraph compileProjectedGraph(
      const ProjectedGraphEntry& entry, const Schema& schema,
      const GraphStats& stats, void (*validateEdge)(const EdgeSchema&)) const;

  // A folded or rewritten function can make a predicate specific to this read.
  physical::Subgraph compileProjectedGraph(
      const ProjectedGraphEntry& entry, const Schema& schema,
      const GraphStats& stats, void (*validateEdge)(const EdgeSchema&),
      bool& cacheable) const;

 private:
  std::unique_ptr<main::MetadataManager> database =
      std::make_unique<main::MetadataManager>();

  // return string pattern of update operators
  const common::case_insensitve_set_t& getUpdateOpTokens() const;
  const common::case_insensitve_set_t& getSchemaOpTokens() const;
};

}  // namespace neug
