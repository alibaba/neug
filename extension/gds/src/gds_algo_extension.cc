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

#include <string>

#include "gds_algo_function_collection.h"
#include "gds_extension.h"
#include "neug/compiler/extension/extension_api.h"
#include "neug/utils/api.h"
#include "neug/utils/exception/exception.h"

void neug::gds::RegisterExtension() {
  try {
    // Register GDS CALL table functions.
    neug::extension::ExtensionAPI::registerFunction<neug::gds::CDLPFunction>(
        neug::catalog::CatalogEntryType::TABLE_FUNCTION_ENTRY);
    neug::extension::ExtensionAPI::registerFunction<neug::gds::BFSFunction>(
        neug::catalog::CatalogEntryType::TABLE_FUNCTION_ENTRY);
    neug::extension::ExtensionAPI::registerFunction<neug::gds::KCoreFunction>(
        neug::catalog::CatalogEntryType::TABLE_FUNCTION_ENTRY);
    neug::extension::ExtensionAPI::registerFunction<neug::gds::LCCFunction>(
        neug::catalog::CatalogEntryType::TABLE_FUNCTION_ENTRY);
    neug::extension::ExtensionAPI::registerFunction<
        neug::gds::PageRankFunction>(
        neug::catalog::CatalogEntryType::TABLE_FUNCTION_ENTRY);
    neug::extension::ExtensionAPI::registerFunction<neug::gds::SSSPFunction>(
        neug::catalog::CatalogEntryType::TABLE_FUNCTION_ENTRY);
    neug::extension::ExtensionAPI::registerFunction<neug::gds::WCCFunction>(
        neug::catalog::CatalogEntryType::TABLE_FUNCTION_ENTRY);
    neug::extension::ExtensionAPI::registerFunction<neug::gds::LouvainFunction>(
        neug::catalog::CatalogEntryType::TABLE_FUNCTION_ENTRY);
    neug::extension::ExtensionAPI::registerFunction<neug::gds::LeidenFunction>(
        neug::catalog::CatalogEntryType::TABLE_FUNCTION_ENTRY);

    neug::extension::ExtensionAPI::registerExtension(
        neug::extension::ExtensionInfo{
            "gds", "Provides functions to run GDS algorithms."});
  } catch (const std::exception& e) {
    THROW_EXCEPTION_WITH_FILE_LINE("[gds extension] registration failed: " +
                                   std::string(e.what()));
  } catch (...) {
    THROW_EXCEPTION_WITH_FILE_LINE(
        "[gds extension] registration failed: unknown exception");
  }
}

#ifndef NEUG_STATIC_EXTENSION
extern "C" {

NEUG_EXTENSION_API void Init() { neug::gds::RegisterExtension(); }

NEUG_EXTENSION_API const char* Name() { return "GDS"; }

}  // extern "C"
#endif
