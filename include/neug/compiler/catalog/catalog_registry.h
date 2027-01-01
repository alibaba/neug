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

#include <functional>
#include <memory>
#include <string>
#include <vector>

#include "neug/compiler/catalog/catalog_entry/function_catalog_entry.h"
#include "neug/compiler/catalog/catalog_set.h"
#include "neug/compiler/function/function.h"
#include "neug/utils/api.h"

namespace neug {
class ExtensionRegistration;
namespace optimizer {
class LogicalRule;
}

namespace catalog {
class RuleCatalogEntry;

// One schema-independent registry per database. LOAD stages additions in a
// private registry and publishes them into these sets at commit.
class NEUG_API CatalogRegistry final {
  friend class ::neug::ExtensionRegistration;

 public:
  CatalogRegistry();
  CatalogRegistry(const CatalogRegistry&) = delete;
  CatalogRegistry& operator=(const CatalogRegistry&) = delete;

  bool containsType(const std::string& name) const;
  common::DataType getType(const std::string& name) const;
  void createType(std::string name, common::DataType type);

  bool containsFunction(const std::string& name,
                        bool useInternal = false) const;
  CatalogEntry* getFunctionEntry(const std::string& name,
                                 bool useInternal = false) const;
  std::vector<FunctionCatalogEntry*> getFunctionEntries() const;
  void addFunction(CatalogEntryType entryType, std::string name,
                   function::function_set functionSet, bool isInternal = false);
  void addFunctionWithSignature(CatalogEntryType entryType, std::string name,
                                function::function_set functionSet,
                                bool isInternal = false);
  function::Function* getFunctionWithSignature(
      const std::string& signatureName) const;
  void dropFunction(const std::string& name);

  bool containsRule(const std::string& name) const;
  void addRule(
      std::string name,
      std::function<std::unique_ptr<optimizer::LogicalRule>()> ruleFactory);
  std::vector<RuleCatalogEntry*> getRuleEntries() const;

 private:
  CatalogSet functions;
  CatalogSet internalFunctions{true};
  CatalogSet types;
  CatalogSet rules;
};

}  // namespace catalog
}  // namespace neug
