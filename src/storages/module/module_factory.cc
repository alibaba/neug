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

#include "neug/storages/module/module_factory.h"

#include <mutex>

#include "neug/common/extension_scope.h"

#if defined(BUILD_HTTP_SERVER) && !defined(_WIN32)
#include <bthread/bthread.h>
#include <glog/logging.h>
#endif

namespace neug {
namespace {
thread_local ExtensionScope* thread_scope = nullptr;

#if defined(BUILD_HTTP_SERVER) && !defined(_WIN32)
// A BRPC request can resume on another pthread.
bthread_key_t extensionKey() {
  static const auto key = [] {
    bthread_key_t result;
    CHECK_EQ(bthread_key_create(&result, nullptr), 0);
    return result;
  }();
  return key;
}
#endif
}  // namespace

ExtensionScope* ExtensionScope::current() {
#if defined(BUILD_HTTP_SERVER) && !defined(_WIN32)
  if (bthread_self()) {
    return static_cast<ExtensionScope*>(bthread_getspecific(extensionKey()));
  }
#endif
  return thread_scope;
}

void ExtensionScope::set(ExtensionScope* scope) {
#if defined(BUILD_HTTP_SERVER) && !defined(_WIN32)
  if (bthread_self()) {
    CHECK_EQ(bthread_setspecific(extensionKey(), scope), 0);
    return;
  }
#endif
  thread_scope = scope;
}

ExtensionScope::~ExtensionScope() { set(previous_); }

ModuleFactory& ModuleFactory::instance() {
  auto* scope = ExtensionScope::current();
  return scope ? scope->modules : builtins();
}

ModuleFactory& ModuleFactory::builtins() {
  static ModuleFactory factory;
  return factory;
}

bool ModuleFactory::Register(const std::string& module_type, Creator creator) {
  std::unique_lock lock(mutex_);
  creators_[module_type] = std::move(creator);
  return true;
}

std::unique_ptr<Module> ModuleFactory::Create(
    const std::string& module_type) const {
  Creator creator;
  {
    std::shared_lock lock(mutex_);
    auto it = creators_.find(module_type);
    if (it != creators_.end()) {
      creator = it->second;
    }
  }
  if (creator) {
    return creator();
  }
  // Core modules register during static initialization.
  return this == &builtins() ? nullptr : builtins().Create(module_type);
}

}  // namespace neug
