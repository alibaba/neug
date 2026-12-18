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

#include "neug/compiler/optimizer/filter_push_down_optimizer.h"
#include <string>
#include <unordered_map>
#include <vector>

#include "neug/compiler/binder/expression/literal_expression.h"
#include "neug/compiler/binder/expression/property_expression.h"
#include "neug/compiler/binder/expression/scalar_function_expression.h"
#include "neug/compiler/common/enums/expression_type.h"
#include "neug/compiler/common/types/types.h"
#include "neug/compiler/function/list/functions/list_function_utils.h"
#include "neug/compiler/function/list/vector_list_functions.h"
#include "neug/compiler/function/string/vector_string_functions.h"
#include "neug/compiler/main/client_context.h"
#include "neug/compiler/planner/operator/extend/logical_extend.h"
#include "neug/compiler/planner/operator/logical_filter.h"
#include "neug/compiler/planner/operator/logical_hash_join.h"
#include "neug/compiler/planner/operator/logical_table_function_call.h"
#include "neug/compiler/planner/operator/scan/logical_scan_node_table.h"
#include "neug/storages/graph/graph_stats.h"
#include "neug/storages/index/storage_index.h"

using namespace neug::binder;
using namespace neug::common;
using namespace neug::planner;
using namespace neug::storage;

namespace neug {
namespace optimizer {

void FilterPushDownOptimizer::rewrite(LogicalPlan* plan) {
  visitOperator(plan->getLastOperator());
}

std::shared_ptr<LogicalOperator> FilterPushDownOptimizer::visitOperator(
    const std::shared_ptr<LogicalOperator>& op) {
  switch (op->getOperatorType()) {
  case LogicalOperatorType::FILTER: {
    return visitFilterReplace(op);
  }
  case LogicalOperatorType::CROSS_PRODUCT: {
    return visitCrossProductReplace(op);
  }
  case LogicalOperatorType::EXTEND: {
    return visitExtendReplace(op);
  }
  case LogicalOperatorType::SCAN_NODE_TABLE: {
    return visitScanNodeTableReplace(op);
  }
  case LogicalOperatorType::TABLE_FUNCTION_CALL: {
    return visitTableFunctionCallReplace(op);
  }
  default: {
    return visitChildren(op);
  }
  }
}

std::shared_ptr<LogicalOperator> FilterPushDownOptimizer::visitChildren(
    const std::shared_ptr<LogicalOperator>& op) {
  for (auto i = 0u; i < op->getNumChildren(); ++i) {
    auto optimizer = FilterPushDownOptimizer(context);
    op->setChild(i, optimizer.visitOperator(op->getChild(i)));
  }
  op->computeFlatSchema();
  return finishPushDown(op);
}

std::shared_ptr<LogicalOperator> FilterPushDownOptimizer::visitFilterReplace(
    const std::shared_ptr<LogicalOperator>& op) {
  auto& filter = op->constCast<LogicalFilter>();
  auto predicate = filter.getPredicate();
  if (predicate->expressionType == ExpressionType::LITERAL) {
    auto& literalExpr = predicate->constCast<LiteralExpression>();
    if (literalExpr.isNull() || !literalExpr.getValue().GetValue<bool>()) {
      // Keep the filter so parent operators still execute on its empty result.
      return visitChildren(op);
    }
  } else {
    predicateSet.addPredicate(predicate);
  }
  return visitOperator(filter.getChild(0));
}

std::shared_ptr<LogicalOperator>
FilterPushDownOptimizer::visitCrossProductReplace(
    const std::shared_ptr<LogicalOperator>& op) {
  auto remainingPSet = PredicateSet();
  auto probePSet = PredicateSet();
  auto buildPSet = PredicateSet();
  for (auto& p : predicateSet.getAllPredicates()) {
    auto inProbe = op->getChild(0)->getSchema()->evaluable(*p);
    auto inBuild = op->getChild(1)->getSchema()->evaluable(*p);
    if (inProbe && !inBuild) {
      probePSet.addPredicate(p);
    } else if (!inProbe && inBuild) {
      buildPSet.addPredicate(p);
    } else {
      remainingPSet.addPredicate(p);
    }
  }
  NEUG_ASSERT(op->getNumChildren() == 2);
  auto probeOptimizer = FilterPushDownOptimizer(context, std::move(probePSet));
  op->setChild(0, probeOptimizer.visitOperator(op->getChild(0)));
  auto buildOptimizer = FilterPushDownOptimizer(context, std::move(buildPSet));
  op->setChild(1, buildOptimizer.visitOperator(op->getChild(1)));

  auto probeSchema = op->getChild(0)->getSchema();
  auto buildSchema = op->getChild(1)->getSchema();
  expression_vector predicates;
  std::vector<join_condition_t> joinConditions;
  for (auto& predicate : remainingPSet.equalityPredicates) {
    auto left = predicate->getChild(0);
    auto right = predicate->getChild(1);
    if (probeSchema->isExpressionInScope(*left) &&
        buildSchema->isExpressionInScope(*right)) {
      joinConditions.emplace_back(left, right);
    } else if (probeSchema->isExpressionInScope(*right) &&
               buildSchema->isExpressionInScope(*left)) {
      joinConditions.emplace_back(right, left);
    } else {
      predicates.push_back(predicate);
    }
  }
  if (joinConditions.empty()) {
    // `remainingPSet` is the residual predicate set that must stay above this
    // cross product; child-local predicates have already been pushed down into
    // the probe/build children and must not be reintroduced here.
    predicateSet = std::move(remainingPSet);
    return finishPushDown(op);
  }
  auto hashJoin = std::make_shared<LogicalHashJoin>(
      joinConditions, JoinType::INNER, nullptr /* mark */, op->getChild(0),
      op->getChild(1), 0 /* cardinality */);
  hashJoin->getSIPInfoUnsafe().position = SemiMaskPosition::PROHIBIT;
  hashJoin->computeFlatSchema();
  predicates.insert(predicates.end(),
                    remainingPSet.nonEqualityPredicates.begin(),
                    remainingPSet.nonEqualityPredicates.end());
  if (predicates.empty()) {
    return hashJoin;
  }
  return appendFilters(predicates, hashJoin);
}

static bool isConstantExpression(const std::shared_ptr<Expression> expression) {
  switch (expression->expressionType) {
  case ExpressionType::LITERAL:
  case ExpressionType::PARAMETER: {
    return true;
  }
  case ExpressionType::FUNCTION: {
    auto& func = expression->constCast<ScalarFunctionExpression>();
    if (func.getFunction().name == "CAST") {
      return isConstantExpression(func.getChild(0));
    }
    // A list may remain unfolded to preserve an element's runtime semantics
    // (for example DATETIME -> DATE). It is still a valid index bound when
    // every element is independent of the scanned row.
    if (func.getFunction().name == function::ListCreationFunction::name) {
      for (const auto& child : func.getChildren()) {
        if (!isConstantExpression(child)) {
          return false;
        }
      }
      return true;
    }
    return false;
  }
  default:
    return false;
  }
}

static bool isNodePrimaryKey(const Expression& expression,
                             const Expression& nodeID,
                             const std::vector<common::table_id_t>& tableIDs);

static bool tryRewriteNodePKIn(PredicateSet& predicates,
                               LogicalScanNodeTable& scan) {
  for (auto i = 0u; i < predicates.nonEqualityPredicates.size(); ++i) {
    auto candidate = predicates.nonEqualityPredicates[i];
    // Condition 1: The predicate must be a binary scalar function.
    if (candidate->expressionType != ExpressionType::FUNCTION ||
        candidate->getNumChildren() != 2) {
      continue;
    }

    // Condition 2: The function must be LIST_CONTAINS and its second argument
    // must be the primary key of the current node scan.
    auto& scalarFunction = candidate->constCast<ScalarFunctionExpression>();
    if (scalarFunction.getFunction().name !=
            function::ListContainsFunction::name ||
        !isNodePrimaryKey(*candidate->getChild(1), *scan.getNodeID(),
                          scan.getTableIDs())) {
      continue;
    }

    // Condition 3: The collection must be a direct List/Array literal or
    // dynamic parameter. Computed and upstream expressions fall back.
    auto collection = candidate->getChild(0);
    if (!function::ListFunctionUtils::isListLike(collection->getDataType()) ||
        (!ExpressionUtil::isLiteralLike(*collection) &&
         collection->expressionType != ExpressionType::PARAMETER)) {
      continue;
    }

    auto elementType =
        function::ListFunctionUtils::getElementType(collection->getDataType())
            .id();
    if (elementType != DataTypeId::kInt32 &&
        elementType != DataTypeId::kInt64 &&
        elementType != DataTypeId::kUInt32 &&
        elementType != DataTypeId::kUInt64 &&
        elementType != DataTypeId::kVarchar) {
      continue;
    }

    scan.setScanType(LogicalScanNodeTableType::PRIMARY_KEY_SCAN);
    scan.setExtraInfo(std::make_unique<PrimaryKeyScanInfo>(
        collection, ::common::Logical::WITHIN));
    scan.computeFlatSchema();
    predicates.nonEqualityPredicates.erase(
        predicates.nonEqualityPredicates.begin() + i);
    return true;
  }
  return false;
}

// Extract n.age from a lossless CAST(n.age, 'INT64') added by the binder.
static const PropertyExpression* getIndexProperty(const Expression& expr) {
  if (expr.expressionType == ExpressionType::PROPERTY) {
    return &expr.constCast<PropertyExpression>();
  }
  if (expr.expressionType != ExpressionType::FUNCTION ||
      expr.constCast<ScalarFunctionExpression>().getFunction().name != "CAST" ||
      expr.getNumChildren() == 0 ||
      expr.getChild(0)->expressionType != ExpressionType::PROPERTY) {
    return nullptr;
  }
  const auto& property = expr.getChild(0)->constCast<PropertyExpression>();
  const auto source = property.getDataType().id();
  const auto target = expr.getDataType().id();
  if ((source == DataTypeId::kInt32 && target == DataTypeId::kInt64) ||
      (source == DataTypeId::kUInt32 &&
       (target == DataTypeId::kInt64 || target == DataTypeId::kUInt64))) {
    return &property;
  }
  return nullptr;
}

static std::unordered_map<std::string, const StorageIndex*> findIndex(
    const GraphStats& stats, label_t label, const std::string& variable,
    const PropertyExpression& property) {
  if (!property.isSingleLabel() || property.getVariableName() != variable ||
      property.getSingleTableID() != label) {
    return {};
  }
  const auto indexes =
      stats.GetIndexesContainingProperty(label, property.getPropertyName());
  if (!indexes) {
    return {};
  }
  std::unordered_map<std::string, const StorageIndex*> result;
  for (const auto* index : *indexes) {
    result.try_emplace(index->GetMeta().type, index);
  }
  return result;
}

static std::unique_ptr<PropertyIndexScanInfo> makePropertyIndexScanInfo(
    const StorageIndex& index) {
  const auto& meta = index.GetMeta();
  const auto scanType = meta.type == "text"
                            ? LogicalScanNodeTableType::TEXT_INDEX_SCAN
                            : LogicalScanNodeTableType::RANGE_INDEX_SCAN;
  return std::make_unique<PropertyIndexScanInfo>(scanType, meta.name);
}

static bool rewritePropertyIndexScan(
    LogicalScanNodeTable& scan, std::unique_ptr<PropertyIndexScanInfo> info) {
  if (!info) {
    return false;
  }
  scan.setScanType(info->scanType);
  scan.setExtraInfo(std::move(info));
  return true;
}

static bool tryRewriteEqual(const GraphStats& stats, label_t label,
                            const PredicateSet& predicates,
                            LogicalScanNodeTable& scan) {
  const auto variable = scan.getAliasName();
  for (const auto& predicate : predicates.equalityPredicates) {
    auto left = predicate->getChild(0);
    auto right = predicate->getChild(1);
    const bool leftIsConstant = isConstantExpression(left);
    if (!leftIsConstant && !isConstantExpression(right)) {
      continue;
    }
    const auto* property = getIndexProperty(*(leftIsConstant ? right : left));
    if (!property) {
      continue;
    }
    const auto indexes = findIndex(stats, label, variable, *property);
    constexpr const char* priority[] = {"range", "text"};
    for (const auto* type : priority) {
      if (auto it = indexes.find(type); it != indexes.end()) {
        auto info = makePropertyIndexScanInfo(*it->second);
        info->predicates.push_back(predicate);
        return rewritePropertyIndexScan(scan, std::move(info));
      }
    }
  }
  return false;
}

static bool tryRewriteIn(const GraphStats& stats, label_t label,
                         const PredicateSet& predicates,
                         LogicalScanNodeTable& scan) {
  const auto variable = scan.getAliasName();
  for (const auto& predicate : predicates.nonEqualityPredicates) {
    if (predicate->expressionType != ExpressionType::FUNCTION ||
        predicate->getNumChildren() != 2 ||
        predicate->constCast<ScalarFunctionExpression>().getFunction().name !=
            function::ListContainsFunction::name) {
      continue;
    }
    const auto* property = getIndexProperty(*predicate->getChild(1));
    auto collection = predicate->getChild(0);
    if (!property || !(isConstantExpression(collection) ||
                       ExpressionUtil::isLiteralLike(*collection))) {
      continue;
    }
    const auto indexes = findIndex(stats, label, variable, *property);
    constexpr const char* priority[] = {"range", "text"};
    for (const auto* type : priority) {
      if (auto it = indexes.find(type); it != indexes.end()) {
        auto info = makePropertyIndexScanInfo(*it->second);
        info->predicates.push_back(predicate);
        return rewritePropertyIndexScan(scan, std::move(info));
      }
    }
  }
  return false;
}

static bool tryRewriteRangeCompare(const GraphStats& stats, label_t label,
                                   const PredicateSet& predicates,
                                   LogicalScanNodeTable& scan) {
  const auto variable = scan.getAliasName();
  const Expression* selectedProperty = nullptr;
  std::unique_ptr<PropertyIndexScanInfo> info;
  for (const auto& predicate : predicates.nonEqualityPredicates) {
    const auto type = predicate->expressionType;
    if (!ExpressionTypeUtil::isComparison(type) ||
        type == ExpressionType::NOT_EQUALS) {
      continue;
    }
    auto left = predicate->getChild(0);
    auto right = predicate->getChild(1);
    const bool leftIsConstant = isConstantExpression(left);
    if (!leftIsConstant && !isConstantExpression(right)) {
      continue;
    }
    const auto* property = getIndexProperty(*(leftIsConstant ? right : left));
    if (!property) {
      continue;
    }
    if (!selectedProperty) {
      const auto indexes = findIndex(stats, label, variable, *property);
      const auto range = indexes.find("range");
      if (range == indexes.end()) {
        continue;
      }
      selectedProperty = property;
      info = makePropertyIndexScanInfo(*range->second);
    } else if (*property != *selectedProperty) {
      continue;
    }
    info->predicates.push_back(predicate);
  }
  return rewritePropertyIndexScan(scan, std::move(info));
}

static bool tryRewriteStartsWith(const GraphStats& stats, label_t label,
                                 const PredicateSet& predicates,
                                 LogicalScanNodeTable& scan) {
  const auto variable = scan.getAliasName();
  for (const auto& predicate : predicates.nonEqualityPredicates) {
    if (predicate->expressionType != ExpressionType::FUNCTION ||
        predicate->getNumChildren() != 2 ||
        predicate->constCast<ScalarFunctionExpression>().getFunction().name !=
            function::StartsWithFunction::name) {
      continue;
    }
    const auto* property = getIndexProperty(*predicate->getChild(0));
    const auto prefix = predicate->getChild(1);
    if (!property || !isConstantExpression(prefix) ||
        prefix->getDataType().id() != DataTypeId::kVarchar) {
      continue;
    }
    const auto indexes = findIndex(stats, label, variable, *property);
    constexpr const char* priority[] = {"range", "text"};
    for (const auto* type : priority) {
      if (auto it = indexes.find(type); it != indexes.end()) {
        auto info = makePropertyIndexScanInfo(*it->second);
        info->predicates.push_back(predicate);
        return rewritePropertyIndexScan(scan, std::move(info));
      }
    }
  }
  return false;
}

static bool tryRewriteEndsWith(const GraphStats& stats, label_t label,
                               const PredicateSet& predicates,
                               LogicalScanNodeTable& scan) {
  const auto variable = scan.getAliasName();
  for (const auto& predicate : predicates.nonEqualityPredicates) {
    if (predicate->expressionType != ExpressionType::FUNCTION ||
        predicate->getNumChildren() != 2 ||
        predicate->constCast<ScalarFunctionExpression>().getFunction().name !=
            function::EndsWithFunction::name) {
      continue;
    }
    const auto* property = getIndexProperty(*predicate->getChild(0));
    const auto pattern = predicate->getChild(1);
    if (!property || !isConstantExpression(pattern) ||
        pattern->getDataType().id() != DataTypeId::kVarchar) {
      continue;
    }
    const auto indexes = findIndex(stats, label, variable, *property);
    constexpr const char* priority[] = {"text"};
    for (const auto* type : priority) {
      if (auto it = indexes.find(type); it != indexes.end()) {
        auto info = makePropertyIndexScanInfo(*it->second);
        info->predicates.push_back(predicate);
        return rewritePropertyIndexScan(scan, std::move(info));
      }
    }
  }
  return false;
}

static bool tryRewriteContains(const GraphStats& stats, label_t label,
                               const PredicateSet& predicates,
                               LogicalScanNodeTable& scan) {
  const auto variable = scan.getAliasName();
  for (const auto& predicate : predicates.nonEqualityPredicates) {
    if (predicate->expressionType != ExpressionType::FUNCTION ||
        predicate->getNumChildren() != 2 ||
        predicate->constCast<ScalarFunctionExpression>().getFunction().name !=
            function::ContainsFunction::name) {
      continue;
    }
    const auto* property = getIndexProperty(*predicate->getChild(0));
    const auto pattern = predicate->getChild(1);
    if (!property || !isConstantExpression(pattern) ||
        pattern->getDataType().id() != DataTypeId::kVarchar) {
      continue;
    }
    const auto indexes = findIndex(stats, label, variable, *property);
    constexpr const char* priority[] = {"text"};
    for (const auto* type : priority) {
      if (auto it = indexes.find(type); it != indexes.end()) {
        auto info = makePropertyIndexScanInfo(*it->second);
        info->predicates.push_back(predicate);
        return rewritePropertyIndexScan(scan, std::move(info));
      }
    }
  }
  return false;
}

static bool tryRewritePropertyIndex(main::ClientContext& context,
                                    const PredicateSet& predicates,
                                    LogicalScanNodeTable& scan) {
  const auto tableIDs = scan.getTableIDs();
  if (tableIDs.size() != 1 || !context.getMetadataManager()) {
    return false;
  }
  const auto stats = context.getGraphStats();
  if (!stats) {
    return false;
  }
  // Split conjunctions only for index selection at the scan. Predicates above
  // projections may refer to a materialized AND expression through its alias.
  PredicateSet scanPredicates;
  scanPredicates.equalityPredicates = predicates.equalityPredicates;
  for (const auto& predicate : predicates.nonEqualityPredicates) {
    for (auto& conjunct : predicate->splitOnAND()) {
      scanPredicates.addPredicate(std::move(conjunct));
    }
  }
  const auto tableID = tableIDs.front();
  return tryRewriteEqual(*stats, tableID, scanPredicates, scan) ||
         tryRewriteIn(*stats, tableID, scanPredicates, scan) ||
         tryRewriteRangeCompare(*stats, tableID, scanPredicates, scan) ||
         tryRewriteStartsWith(*stats, tableID, scanPredicates, scan) ||
         tryRewriteEndsWith(*stats, tableID, scanPredicates, scan) ||
         tryRewriteContains(*stats, tableID, scanPredicates, scan);
}

std::shared_ptr<LogicalOperator>
FilterPushDownOptimizer::visitScanNodeTableReplace(
    const std::shared_ptr<LogicalOperator>& op) {
  auto& scan = op->cast<LogicalScanNodeTable>();
  auto nodeID = scan.getNodeID();
  auto tableIDs = scan.getTableIDs();
  std::shared_ptr<Expression> primaryKeyEqualityComparison = nullptr;
  primaryKeyEqualityComparison =
      predicateSet.popNodePKEqualityComparison(*nodeID, tableIDs);
  if (primaryKeyEqualityComparison != nullptr) {
    auto rhs = primaryKeyEqualityComparison->getChild(1);
    if (isConstantExpression(rhs)) {
      auto extraInfo =
          std::make_unique<PrimaryKeyScanInfo>(rhs, ::common::Logical::EQ);
      scan.setScanType(LogicalScanNodeTableType::PRIMARY_KEY_SCAN);
      scan.setExtraInfo(std::move(extraInfo));
      scan.computeFlatSchema();
    } else {
      predicateSet.addPredicate(primaryKeyEqualityComparison);
    }
  } else {
    tryRewriteNodePKIn(predicateSet, scan);
  }
  if (!predicateSet.isEmpty() &&
      scan.getScanType() == LogicalScanNodeTableType::SCAN) {
    tryRewritePropertyIndex(*context, predicateSet, scan);
  }
  return finishPushDown(op);
}

std::shared_ptr<LogicalOperator>
FilterPushDownOptimizer::visitTableFunctionCallReplace(
    const std::shared_ptr<LogicalOperator>& op) {
  return op;
}

std::shared_ptr<LogicalOperator> FilterPushDownOptimizer::visitExtendReplace(
    const std::shared_ptr<LogicalOperator>& op) {
  if (op->ptrCast<BaseLogicalExtend>()->isRecursive() ||
      !context->getClientConfig()->enableZoneMap) {
    return visitChildren(op);
  }
  auto& extend = op->cast<LogicalExtend>();
  return visitChildren(op);
}

std::shared_ptr<LogicalOperator> FilterPushDownOptimizer::finishPushDown(
    std::shared_ptr<LogicalOperator> op) {
  if (predicateSet.isEmpty()) {
    return op;
  }
  auto predicates = predicateSet.getAllPredicates();
  auto root = appendFilters(predicates, op);
  predicateSet.clear();
  return root;
}

std::shared_ptr<LogicalOperator> FilterPushDownOptimizer::appendScanNodeTable(
    std::shared_ptr<binder::Expression> nodeID,
    std::vector<common::table_id_t> nodeTableIDs,
    binder::expression_vector properties,
    std::shared_ptr<planner::LogicalOperator> child) {
  if (properties.empty()) {
    return child;
  }
  auto printInfo = std::make_unique<OPPrintInfo>();
  auto scanNodeTable = std::make_shared<LogicalScanNodeTable>(
      std::move(nodeID), std::move(nodeTableIDs), std::move(properties));
  scanNodeTable->computeFlatSchema();
  return scanNodeTable;
}

std::shared_ptr<LogicalOperator> FilterPushDownOptimizer::appendFilters(
    const expression_vector& predicates,
    std::shared_ptr<LogicalOperator> child) {
  if (predicates.empty()) {
    return child;
  }
  auto root = child;
  for (auto& p : predicates) {
    root = appendFilter(p, root);
  }
  return root;
}

std::shared_ptr<LogicalOperator> FilterPushDownOptimizer::appendFilter(
    std::shared_ptr<Expression> predicate,
    std::shared_ptr<LogicalOperator> child) {
  auto printInfo = std::make_unique<OPPrintInfo>();
  auto filter =
      std::make_shared<LogicalFilter>(std::move(predicate), std::move(child));
  filter->computeFlatSchema();
  return filter;
}

void PredicateSet::addPredicate(std::shared_ptr<Expression> predicate) {
  if (predicate->expressionType == ExpressionType::EQUALS) {
    equalityPredicates.push_back(std::move(predicate));
  } else {
    nonEqualityPredicates.push_back(std::move(predicate));
  }
}

static bool isNodePrimaryKey(const Expression& expression,
                             const Expression& nodeID,
                             const std::vector<common::table_id_t>& tableIDs) {
  if (expression.expressionType != ExpressionType::PROPERTY) {
    return false;
  }
  auto& property = expression.constCast<PropertyExpression>();
  if (property.getVariableName() !=
      nodeID.constCast<PropertyExpression>().getVariableName()) {
    return false;
  }
  if (tableIDs.empty())
    return false;
  for (auto tableID : tableIDs) {
    if (!property.isPrimaryKey(tableID)) {
      return false;
    }
  }
  return true;
}

std::shared_ptr<Expression> PredicateSet::popNodePKEqualityComparison(
    const Expression& nodeID, const std::vector<common::table_id_t>& tableIDs) {
  auto resultPredicateIdx = INVALID_IDX;
  for (auto i = 0u; i < equalityPredicates.size(); ++i) {
    auto predicate = equalityPredicates[i];
    if (isNodePrimaryKey(*predicate->getChild(0), nodeID, tableIDs)) {
      resultPredicateIdx = i;
      break;
    } else if (isNodePrimaryKey(*predicate->getChild(1), nodeID, tableIDs)) {
      auto leftChild = predicate->getChild(0);
      auto rightChild = predicate->getChild(1);
      predicate->setChild(1, leftChild);
      predicate->setChild(0, rightChild);
      resultPredicateIdx = i;
      break;
    }
  }
  if (resultPredicateIdx != INVALID_IDX) {
    auto result = equalityPredicates[resultPredicateIdx];
    equalityPredicates.erase(equalityPredicates.begin() + resultPredicateIdx);
    return result;
  }
  return nullptr;
}

expression_vector PredicateSet::getAllPredicates() {
  expression_vector result;
  result.insert(result.end(), equalityPredicates.begin(),
                equalityPredicates.end());
  result.insert(result.end(), nonEqualityPredicates.begin(),
                nonEqualityPredicates.end());
  return result;
}

}  // namespace optimizer
}  // namespace neug
