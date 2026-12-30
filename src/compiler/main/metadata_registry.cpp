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

#include "neug/compiler/main/metadata_registry.h"

#if defined(BUILD_HTTP_SERVER) && !defined(_WIN32)
#include <bthread/bthread.h>
#endif
#include "neug/compiler/gopt/g_catalog.h"
#include "neug/compiler/main/metadata_manager.h"
#include "neug/utils/exception/exception.h"

namespace neug {
namespace main {

namespace {
#if defined(BUILD_HTTP_SERVER) && !defined(_WIN32)
// A service request can resume on another pthread after a yield.
bthread_key_t metadataKey() {
  static const auto key = [] {
    bthread_key_t key;
    CHECK_EQ(bthread_key_create(&key, nullptr), 0);
    return key;
  }();
  return key;
}
#endif

thread_local MetadataManager* nativeMetadata = nullptr;

void setCurrent(MetadataManager* manager) {
#if defined(BUILD_HTTP_SERVER) && !defined(_WIN32)
  if (bthread_self()) {
    CHECK_EQ(bthread_setspecific(metadataKey(), manager), 0);
    return;
  }
#endif
  nativeMetadata = manager;
}
}  // namespace

MetadataManager* MetadataScope::current() {
#if defined(BUILD_HTTP_SERVER) && !defined(_WIN32)
  if (bthread_self()) {
    return static_cast<MetadataManager*>(bthread_getspecific(metadataKey()));
  }
#endif
  return nativeMetadata;
}

MetadataScope::MetadataScope(MetadataManager* manager) : previous_(current()) {
  setCurrent(manager);
}

MetadataScope::~MetadataScope() { setCurrent(previous_); }

MetadataManager* MetadataRegistry::getMetadata() {
  auto* metadataManager = MetadataScope::current();
  if (!metadataManager) {
    THROW_INVALID_ARGUMENT_EXCEPTION("Metadata manager is not set");
  }
  return metadataManager;
}

catalog::GCatalog* MetadataRegistry::getCatalog() {
  auto metadataManager = MetadataRegistry::getMetadata();
  auto catalog =
      dynamic_cast<catalog::GCatalog*>(metadataManager->getCatalog());
  if (!catalog) {
    THROW_INVALID_ARGUMENT_EXCEPTION("Catalog is not set");
  }
  return catalog;
}

neug::fsys::FileSystemRegistry* MetadataRegistry::getVFS() {
  auto metadataManager = MetadataRegistry::getMetadata();
  auto vfs = metadataManager->getVFS();
  if (!vfs) {
    THROW_INVALID_ARGUMENT_EXCEPTION("Virtual file system is not set");
  }
  return vfs;
}
}  // namespace main
}  // namespace neug
