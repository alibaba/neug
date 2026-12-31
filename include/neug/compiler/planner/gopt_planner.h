#pragma once

#include <memory>
#include <string>

#include "neug/compiler/common/case_insensitive_map.h"
#include "neug/compiler/planner/graph_planner.h"
#include "neug/storages/graph/schema.h"

namespace neug {
namespace main {
class MetadataManager;
}

/**
 * @brief GOptPlanner is an implementation of IGraphPlanner that uses the GOpt
 * optimization framework to compile Cypher queries into executable physical
 * plans.
 * Each compilation uses a local catalog view of the caller's graph.
 */
class GOptPlanner : public neug::IGraphPlanner {
 public:
  GOptPlanner();
  explicit GOptPlanner(std::shared_ptr<main::MetadataManager> metadata);

  inline std::string type() const override { return "gopt"; }

  result<std::pair<physical::PhysicalPlan, std::string>> compilePlan(
      const std::string& query, const GraphStats& stats) override;

  QueryAnalysis analyzeQuery(const std::string& query) const override;

  result<physical::Subgraph> compileProjectedGraph(
      const std::string& name, const GraphStats& stats,
      void (*validateEdge)(const EdgeSchema&)) const;

  // Binding callbacks and constant folding can make predicates read-specific.
  result<physical::Subgraph> compileProjectedGraph(
      const std::string& name, const GraphStats& stats,
      void (*validateEdge)(const EdgeSchema&), bool& cacheable) const;

 private:
  std::shared_ptr<main::MetadataManager> metadata_;

  // return string pattern of update operators
  const common::case_insensitve_set_t& getUpdateOpTokens() const;
  const common::case_insensitve_set_t& getSchemaOpTokens() const;
};

}  // namespace neug
