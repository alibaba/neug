/** Copyright 2020 Alibaba Group Holding Limited.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

#include "neug/compiler/planner/gopt_planner.h"

#include <algorithm>
#include <cctype>

#include <yaml-cpp/node/emit.h>

#include "neug/compiler/common/case_insensitive_map.h"
#include "neug/compiler/common/string_utils.h"
#include "neug/compiler/function/gds/gds_graph.h"
#include "neug/compiler/gopt/g_catalog.h"
#include "neug/compiler/gopt/g_expr_converter.h"
#include "neug/compiler/gopt/g_physical_convertor.h"
#include "neug/compiler/gopt/g_result_schema.h"
#include "neug/utils/exception/exception.h"

namespace neug {

result<physical::Subgraph> GOptPlanner::compileProjectedGraph(
    const std::string& name, const GraphStats& stats) const {
  const auto& schema = stats.schema();
  auto entry = schema.GetGraphEntry(name);
  if (!entry) {
    RETURN_ERROR(entry.error());
  }
  ExtensionScope scope(stats.extensions() ? stats.extensions().get()
                                          : database.get());
  auto* metadata = main::MetadataRegistry::getMetadata();
  auto query_database = metadata->clone(&schema, stats);
  main::ClientContext context(query_database.get());
  auto bound = graph::GDSFunction::bindGraphEntry(
      context, **entry, [](const EdgeSchema& edge) {
        if (edge.oe_strategy == EdgeStrategy::kNone ||
            edge.ie_strategy == EdgeStrategy::kNone) {
          THROW_NOT_SUPPORTED_EXCEPTION(
              "Graph traversal requires both CSR directions");
        }
      });
  gopt::GExprConverter converter(std::make_shared<gopt::GAliasManager>());
  physical::Subgraph subgraph;
  converter.convertSubgraph(bound, subgraph);
  return subgraph;
}

result<std::pair<physical::PhysicalPlan, std::string>> GOptPlanner::compilePlan(
    const std::string& query, const Schema* schema, const GraphStats& stats) {
  VLOG(1) << "[GOptPlanner] compilePlan called with query: " << query;
  // read access to the planner

  if (schema == nullptr) {
    RETURN_ERROR(Status(StatusCode::ERR_INVALID_SCHEMA, "Schema is null"));
  }

  ExtensionScope scope(stats.extensions() ? stats.extensions().get()
                                          : database.get());
  auto* metadata = main::MetadataRegistry::getMetadata();
  auto queryDatabase = metadata->clone(schema, stats);
  main::ClientContext queryContext(queryDatabase.get());

  if (queryDatabase->getCatalog() == nullptr) {
    RETURN_ERROR(
        Status(StatusCode::ERR_INVALID_SCHEMA, "Catalog is not initialized"));
  }

  try {
    // Prepare and compile query
    auto statement = queryContext.prepare(query);

    VLOG(1) << "Logical Plan: " << std::endl
            << statement->logicalPlan->toString() << std::endl;

    if (statement->logicalPlan->emptyResult(
            statement->logicalPlan->getLastOperator())) {
      // If the logical plan results in an empty result,
      // return an empty physical plan.
      return std::make_pair(physical::PhysicalPlan(), std::string(""));
    }

    auto aliasManager =
        std::make_shared<neug::gopt::GAliasManager>(*statement->logicalPlan);
    neug::gopt::GPhysicalConvertor converter(aliasManager, queryDatabase.get());
    auto physicalPlan = converter.convert(*statement->logicalPlan, false);

    VLOG(10) << "got plan: " << physicalPlan->DebugString();

    // set result schema
    auto resultYaml = gopt::GResultSchema::infer(
        *statement->logicalPlan, aliasManager, queryDatabase->getCatalog());
    return std::make_pair(std::move(*physicalPlan), YAML::Dump(resultYaml));
  } catch (const neug::exception::InvalidArgumentException& e) {
    // return Status(StatusCode::ERR_INVALID_ARGUMENT, e.what());
    RETURN_ERROR(Status(StatusCode::ERR_INVALID_ARGUMENT, e.what()));
  } catch (const neug::exception::BinderException& e) {
    RETURN_ERROR(Status(StatusCode::ERR_COMPILATION, e.what()));
  } catch (const neug::exception::CatalogException& e) {
    RETURN_ERROR(Status(StatusCode::ERR_INVALID_SCHEMA, e.what()));
  } catch (const neug::exception::ConversionException& e) {
    RETURN_ERROR(Status(StatusCode::ERR_TYPE_CONVERSION, e.what()));
  } catch (const neug::exception::InternalException& e) {
    RETURN_ERROR(Status(StatusCode::ERR_INTERNAL_ERROR, e.what()));
  } catch (const neug::exception::NotImplementedException& e) {
    RETURN_ERROR(Status(StatusCode::ERR_NOT_IMPLEMENTED, e.what()));
  } catch (const neug::exception::NotSupportedException& e) {
    RETURN_ERROR(Status(StatusCode::ERR_NOT_SUPPORTED, e.what()));
  } catch (const neug::exception::RuntimeError& e) {
    RETURN_ERROR(Status(StatusCode::ERR_INTERNAL_ERROR, e.what()));
  } catch (const neug::exception::TransactionManagerException& e) {
    RETURN_ERROR(Status(StatusCode::ERR_INTERNAL_ERROR, e.what()));
  } catch (const neug::exception::OverflowException& e) {
    RETURN_ERROR(Status(StatusCode::ERR_TYPE_OVERFLOW, e.what()));
  } catch (const neug::exception::SchemaMismatchException& e) {
    RETURN_ERROR(Status(StatusCode::ERR_SCHEMA_MISMATCH, e.what()));
  } catch (const neug::exception::Exception& e) {
    RETURN_ERROR(Status(StatusCode::ERR_COMPILATION, e.what()));
  } catch (const std::exception& e) {
    RETURN_ERROR(Status(StatusCode::ERR_COMPILATION, e.what()));
  } catch (...) {
    RETURN_ERROR(Status(StatusCode::ERR_UNKNOWN,
                        "Unknown error during plan "
                        "compilation"));
  }
}

namespace {

bool isTokenEnd(char ch) {
  return common::StringUtils::isSpace(ch) || ch == ';' || ch == '{' ||
         ch == '(';
}

void skipWhitespace(std::string_view query, size_t& offset) {
  while (offset < query.size() && common::StringUtils::isSpace(query[offset])) {
    ++offset;
  }
}

void skipQuotedToken(std::string_view query, size_t& offset) {
  const auto quote = query[offset++];
  while (offset < query.size()) {
    if (quote != '`' && query[offset] == '\\') {
      offset += std::min<size_t>(2, query.size() - offset);
      continue;
    }
    if (query[offset++] == quote) {
      return;
    }
  }
}

std::string maskComments(std::string_view query) {
  std::string result{query};
  size_t offset = 0;
  while (offset < query.size()) {
    if (query[offset] == '\'' || query[offset] == '"' || query[offset] == '`') {
      skipQuotedToken(query, offset);
      continue;
    }
    if (offset + 1 >= query.size() || query[offset] != '/') {
      ++offset;
      continue;
    }
    if (query[offset + 1] == '/') {
      result[offset++] = ' ';
      result[offset++] = ' ';
      while (offset < query.size() && query[offset] != '\n' &&
             query[offset] != '\r') {
        result[offset++] = ' ';
      }
      continue;
    }
    if (query[offset + 1] == '*') {
      const auto comment_end = query.find("*/", offset + 2);
      if (comment_end == std::string_view::npos) {
        // Keep malformed comments intact so prefix analysis cannot turn an
        // invalid query into a valid administrative statement. The parser
        // will report the syntax error later.
        break;
      }
      std::fill(result.begin() + offset, result.begin() + comment_end + 2, ' ');
      offset = comment_end + 2;
      continue;
    }
    ++offset;
  }
  return result;
}

std::string_view nextKeyword(std::string_view query, size_t& offset) {
  skipWhitespace(query, offset);
  const auto begin = offset;
  while (offset < query.size() &&
         std::isalpha(static_cast<unsigned char>(query[offset]))) {
    ++offset;
  }
  return query.substr(begin, offset - begin);
}

bool isKeyword(std::string_view token, std::string_view keyword) {
  return common::StringUtils::caseInsensitiveEquals(token, keyword);
}

bool isStatementEnd(std::string_view query, size_t offset) {
  skipWhitespace(query, offset);
  if (offset < query.size() && query[offset] == ';') {
    ++offset;
    skipWhitespace(query, offset);
  }
  return offset == query.size();
}

bool nextAdminValue(std::string_view query, size_t& offset,
                    std::string& value) {
  skipWhitespace(query, offset);
  if (offset >= query.size())
    return false;
  const char quote = query[offset];
  if (quote == '\'' || quote == '"' || quote == '`') {
    ++offset;
    while (offset < query.size()) {
      if (query[offset] == quote) {
        if (offset + 1 < query.size() && query[offset + 1] == quote) {
          value.push_back(quote);
          offset += 2;
          continue;
        }
        ++offset;
        return true;
      }
      value.push_back(query[offset++]);
    }
    return false;
  }
  const auto begin = offset;
  while (offset < query.size() &&
         !common::StringUtils::isSpace(query[offset]) && query[offset] != ';') {
    ++offset;
  }
  value.assign(query.substr(begin, offset - begin));
  return !value.empty();
}

void analyzeQueryPrefix(std::string_view query, QueryAnalysis& analysis) {
  size_t offset = 0;
  auto statement = nextKeyword(query, offset);
  if (isKeyword(statement, "EXPLAIN")) {
    analysis.explain_mode = ExplainMode::kExplain;
    statement = nextKeyword(query, offset);
    if (isKeyword(statement, "LOGICAL")) {
      statement = nextKeyword(query, offset);
    }
  } else if (isKeyword(statement, "PROFILE")) {
    analysis.explain_mode = ExplainMode::kProfile;
    statement = nextKeyword(query, offset);
  }

  if (isKeyword(statement, "CHECKPOINT") && isStatementEnd(query, offset)) {
    analysis.kind = QueryKind::kAdmin;
    analysis.admin = AdminRequest{AdminType::kCheckpoint, std::nullopt};
    return;
  }
  if (analysis.explain_mode != ExplainMode::kNone) {
    return;
  }

  extension::ExtensionAction action;
  AdminType type;
  if (isKeyword(statement, "INSTALL")) {
    action = extension::ExtensionAction::INSTALL;
    type = AdminType::kInstallExtension;
  } else if (isKeyword(statement, "LOAD")) {
    action = extension::ExtensionAction::LOAD;
    type = AdminType::kLoadExtension;
  } else if (isKeyword(statement, "UNINSTALL")) {
    action = extension::ExtensionAction::UNINSTALL;
    type = AdminType::kUninstallExtension;
  } else {
    return;
  }

  auto token = nextKeyword(query, offset);
  if (isKeyword(token, "EXTENSION")) {
    if (action == extension::ExtensionAction::INSTALL)
      return;
  } else {
    offset -= token.size();
  }
  ExtensionAdminInfo info{action, {}, {}};
  if (!nextAdminValue(query, offset, info.name))
    return;
  common::StringUtils::toLower(info.name);
  if (action == extension::ExtensionAction::INSTALL) {
    const auto from = nextKeyword(query, offset);
    if (!from.empty()) {
      if (!isKeyword(from, "FROM") ||
          !nextAdminValue(query, offset, info.repository))
        return;
    }
  }
  if (isStatementEnd(query, offset)) {
    analysis.kind = QueryKind::kAdmin;
    analysis.admin = AdminRequest{type, std::move(info)};
  }
}

}  // namespace

QueryAnalysis GOptPlanner::analyzeQuery(const std::string& query) const {
  QueryAnalysis analysis;
  std::string masked_query;
  std::string_view query_to_analyze = query;
  if (query.find('/') != std::string::npos) {
    masked_query = maskComments(query);
    query_to_analyze = masked_query;
  }
  analyzeQueryPrefix(query_to_analyze, analysis);
  if (analysis.isAdmin()) {
    analysis.access_mode = AccessMode::kUpdate;
    return analysis;
  }

  size_t i = 0;
  const size_t n = query_to_analyze.size();

  while (i < n) {
    while (i < n && isTokenEnd(query_to_analyze[i]))
      ++i;
    if (i >= n)
      break;

    if (query_to_analyze[i] == '\'' || query_to_analyze[i] == '"' ||
        query_to_analyze[i] == '`') {
      skipQuotedToken(query_to_analyze, i);
      continue;
    }

    // mark the start pos of current token
    size_t token_start = i;
    bool invalid_token = false;

    // scan the token until a non-alphabetic character or an end character
    while (i < n) {
      char c = query_to_analyze[i];
      if (std::isalpha(static_cast<unsigned char>(c))) {
        ++i;
      } else if (isTokenEnd(c)) {
        break;
      } else {
        invalid_token = true;  // non-alphabetic character found, we need to
                               // skip the current token
        break;
      }
    }

    // if the token is invalid, skip to the next valid token
    if (invalid_token) {
      while (i < n && !isTokenEnd(query_to_analyze[i])) {
        if (query_to_analyze[i] == '\'' || query_to_analyze[i] == '"' ||
            query_to_analyze[i] == '`') {
          skipQuotedToken(query_to_analyze, i);
        } else {
          ++i;
        }
      }
      if (i < n) {
        ++i;
      }
      continue;
    }

    std::string token(query_to_analyze.data() + token_start, i - token_start);

    if (getSchemaOpTokens().contains(token)) {
      analysis.access_mode = AccessMode::kSchema;
      return analysis;
    }

    if (getUpdateOpTokens().contains(token)) {
      analysis.access_mode = AccessMode::kUpdate;
      return analysis;
    }

    ++i;
  }

  return analysis;
}

const common::case_insensitve_set_t& GOptPlanner::getUpdateOpTokens() const {
  static common::case_insensitve_set_t updateOps = {
      "set",     "copy",      "checkpoint", "load",
      "install", "uninstall", "call",       "merge"};
  return updateOps;
}

const common::case_insensitve_set_t& GOptPlanner::getSchemaOpTokens() const {
  static common::case_insensitve_set_t schemaOps = {"create", "delete", "drop",
                                                    "alter", "rename"};
  return schemaOps;
}
}  // namespace neug
