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

#ifndef TOOLS_NODEJS_BIND_SRC_NODE_QUERY_RESULT_H_
#define TOOLS_NODEJS_BIND_SRC_NODE_QUERY_RESULT_H_

#include <napi.h>

#include <string>

#include "c_api.h"

namespace neug {

class NodeQueryResult : public Napi::ObjectWrap<NodeQueryResult> {
 public:
  static Napi::Object Init(Napi::Env env, Napi::Object exports);
  static Napi::Object NewInstance(Napi::Env env, ResultHandle result,
                                  neug_status status = NEUG_OK,
                                  std::string message = {});

  NodeQueryResult(const Napi::CallbackInfo& info);

 private:
  uint64_t RowCount(Napi::Env env) const;
  Napi::Array RowAt(Napi::Env env, uint64_t row) const;
  Napi::Value HasNext(const Napi::CallbackInfo& info);
  Napi::Value GetNext(const Napi::CallbackInfo& info);
  Napi::Value GetAt(const Napi::CallbackInfo& info);
  Napi::Value Length(const Napi::CallbackInfo& info);
  Napi::Value ColumnNames(const Napi::CallbackInfo& info);
  Napi::Value StatusCode(const Napi::CallbackInfo& info);
  Napi::Value StatusMessage(const Napi::CallbackInfo& info);
  Napi::Value GetBoltResponse(const Napi::CallbackInfo& info);
  Napi::Value Close(const Napi::CallbackInfo& info);
  Napi::Value GetProfileMetrics(const Napi::CallbackInfo& info);
  static Napi::Value FromString(const Napi::CallbackInfo& info);

  uint64_t index_{0};
  neug_status status_{NEUG_OK};
  std::string message_;
  ResultHandle result_;
};

}  // namespace neug

#endif  // TOOLS_NODEJS_BIND_SRC_NODE_QUERY_RESULT_H_
