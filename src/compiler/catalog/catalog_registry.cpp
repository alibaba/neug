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

#include "neug/compiler/catalog/catalog_registry.h"

#include <utility>

#include "neug/compiler/catalog/catalog_entry/rule_catalog_entry.h"
#include "neug/compiler/catalog/catalog_entry/type_catalog_entry.h"
#include "neug/compiler/common/string_format.h"
#include "neug/compiler/function/function_collection.h"
#include "neug/compiler/function/function_signature_util.h"
#include "neug/utils/exception/exception.h"

using namespace neug::common;

namespace neug {
namespace catalog {

CatalogRegistry::CatalogRegistry() {
  auto functionCollection = function::FunctionCollection::getFunctions();

  for (auto i = 0u; functionCollection[i].name != nullptr; ++i) {
    auto& f = functionCollection[i];
    auto functionSet = f.getFunctionSetFunc();
    addFunctionWithSignature(f.catalogEntryType, f.name, std::move(functionSet),
                             false);
  }
}

void CatalogRegistry::addFunctionWithSignature(
    CatalogEntryType entryType, std::string name,
    function::function_set functionSet, bool isInternal) {
  for (auto& func : functionSet) {
    func->computeSignature();
  }
  addFunction(entryType, std::move(name), std::move(functionSet), isInternal);
}

function::Function* CatalogRegistry::getFunctionWithSignature(
    const std::string& signatureName) const {
  auto funcName =
      function::FunctionSignatureUtil::getFunctionName(signatureName);
  auto entry = getFunctionEntry(funcName);
  if (!entry) {
    THROW_CATALOG_EXCEPTION("cannot find function entry with name " + funcName);
  }
  auto funcEntry = entry->ptrCast<catalog::FunctionCatalogEntry>();
  auto& functionSet = funcEntry->getFunctionSet();
  for (auto& func : functionSet) {
    if (func->signatureName == signatureName) {
      return func.get();
    }
  }
  THROW_CATALOG_EXCEPTION("cannot find function with signature name " +
                          signatureName);
}

void CatalogRegistry::createType(std::string name, DataType type) {
  if (types.containsEntry(name)) {
    return;
  }
  auto entry =
      std::make_unique<TypeCatalogEntry>(std::move(name), std::move(type));
  types.createEntry(std::move(entry));
}

static std::string getTypeDoesNotExistMessage(std::string_view entryName) {
  std::string message = stringFormat(
      "{} is neither an internal type nor a user defined type.", entryName);
  return message;
}

DataType CatalogRegistry::getType(const std::string& name) const {
  if (!types.containsEntry(name)) {
    THROW_CATALOG_EXCEPTION(getTypeDoesNotExistMessage(name));
  }
  return types.getEntry(name)
      ->constCast<TypeCatalogEntry>()
      .getLogicalType()
      .copy();
}

bool CatalogRegistry::containsType(const std::string& typeName) const {
  return types.containsEntry(typeName);
}

bool CatalogRegistry::containsFunction(const std::string& name,
                                       bool useInternal) const {
  auto hasEntry = functions.containsEntry(name);
  if (!hasEntry && useInternal) {
    return internalFunctions.containsEntry(name);
  }
  return hasEntry;
}

void CatalogRegistry::addFunction(CatalogEntryType entryType, std::string name,
                                  function::function_set functionSet,
                                  bool isInternal) {
  auto& catalogSet = isInternal ? internalFunctions : functions;
  if (catalogSet.containsEntry(name)) {
    THROW_CATALOG_EXCEPTION(stringFormat("function {} already exists.", name));
  }
  catalogSet.createEntry(std::make_unique<FunctionCatalogEntry>(
      entryType, std::move(name), std::move(functionSet)));
}

static std::string getFunctionDoesNotExistMessage(std::string_view entryName) {
  std::string message = stringFormat("function {} does not exist.", entryName);
  return message;
}

void CatalogRegistry::dropFunction(const std::string& name) {
  if (!containsFunction(name)) {
    THROW_CATALOG_EXCEPTION(stringFormat("function {} doesn't exist.", name));
  }
  auto entry = getFunctionEntry(name);
  functions.dropEntry(name, entry->getOID());
}

CatalogEntry* CatalogRegistry::getFunctionEntry(const std::string& name,
                                                bool useInternal) const {
  CatalogEntry* result = nullptr;
  if (!functions.containsEntry(name)) {
    if (!useInternal) {
      THROW_CATALOG_EXCEPTION(getFunctionDoesNotExistMessage(name));
    }
    result = internalFunctions.getEntry(name);
  } else {
    result = functions.getEntry(name);
  }
  return result;
}

std::vector<FunctionCatalogEntry*> CatalogRegistry::getFunctionEntries() const {
  std::vector<FunctionCatalogEntry*> result;
  for (auto& [_, entry] : functions.getEntries()) {
    result.push_back(entry->ptrCast<FunctionCatalogEntry>());
  }
  return result;
}

bool CatalogRegistry::containsRule(const std::string& name) const {
  return rules.containsEntry(name);
}

void CatalogRegistry::addRule(std::string name,
                              RuleCatalogEntry::RuleFactory ruleFactory) {
  rules.createEntry(std::make_unique<RuleCatalogEntry>(std::move(name),
                                                       std::move(ruleFactory)));
}

std::vector<RuleCatalogEntry*> CatalogRegistry::getRuleEntries() const {
  std::vector<RuleCatalogEntry*> result;
  for (auto& [_, entry] : rules.getEntries()) {
    result.push_back(entry->ptrCast<RuleCatalogEntry>());
  }
  return result;
}

}  // namespace catalog
}  // namespace neug
