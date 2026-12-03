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

#include <napi.h>

#include <cstdio>
#include <cstdlib>
#include <mutex>
#include <string_view>

#include "c_api.h"
#include "node_connection.h"
#include "node_database.h"
#include "node_query_request.h"
#include "node_query_result.h"

static Napi::Object InitAll(Napi::Env env, Napi::Object exports) {
  static std::once_flag logging_once;
  std::call_once(logging_once, [env] {
    const char* debug = std::getenv("DEBUG");
    const std::string_view mode = debug ? debug : "";
    const bool verbose = mode == "1" || mode == "true" || mode == "ON";
    if (debug && !verbose) {
      std::fprintf(stderr,
                   "Invalid DEBUG value: %s. Expected '1', 'true', or 'ON'.\n",
                   debug);
    }
    neug::CError error;
    error.Check(env, neug_init_logging(verbose, error.Out()));
  });

  env.SetInstanceData(new neug::AddonData());
  neug::NodeDatabase::Init(env, exports);
  neug::NodeConnection::Init(env, exports);
  neug::NodeQueryResult::Init(env, exports);
  neug::NodeQueryRequest::Init(env, exports);

  return exports;
}

NODE_API_MODULE(neug_node_bind, InitAll)
