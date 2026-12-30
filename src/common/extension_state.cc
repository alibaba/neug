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

#include "neug/common/extension_state.h"

#if defined(BUILD_HTTP_SERVER) && !defined(_WIN32)
#include <bthread/bthread.h>
#include <glog/logging.h>
#endif

namespace neug {
namespace {
#if defined(BUILD_HTTP_SERVER) && !defined(_WIN32)
// A service request can resume on another pthread after a yield.
bthread_key_t extensionKey() {
  static const auto key = [] {
    bthread_key_t key;
    CHECK_EQ(bthread_key_create(&key, nullptr), 0);
    return key;
  }();
  return key;
}
#endif

thread_local ExtensionState* activeExtensions = nullptr;

void setCurrent(ExtensionState* state) {
#if defined(BUILD_HTTP_SERVER) && !defined(_WIN32)
  if (bthread_self()) {
    CHECK_EQ(bthread_setspecific(extensionKey(), state), 0);
    return;
  }
#endif
  activeExtensions = state;
}
}  // namespace

ExtensionState* ExtensionScope::current() {
#if defined(BUILD_HTTP_SERVER) && !defined(_WIN32)
  if (bthread_self()) {
    return static_cast<ExtensionState*>(bthread_getspecific(extensionKey()));
  }
#endif
  return activeExtensions;
}

ExtensionScope::ExtensionScope(ExtensionState* state) : previous_(current()) {
  setCurrent(state);
}

ExtensionScope::~ExtensionScope() { setCurrent(previous_); }

}  // namespace neug
