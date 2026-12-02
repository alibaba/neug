/** Copyright 2026 Alibaba Group Holding Limited.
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

#pragma once

#include <napi.h>

#include <memory>
#include <string>
#include <string_view>

#include <neug/c/neug.h>

namespace neug {

inline neug_string_view View(std::string_view text) {
  return {text.data(), text.size()};
}

inline Napi::String JsString(Napi::Env env, neug_string_view text) {
  return Napi::String::New(env, text.data ? text.data : "", text.size);
}

template <typename T, void (*Destroy)(T**)>
struct CDeleter {
  void operator()(T* handle) const { Destroy(&handle); }
};

using ResultHandle =
    std::unique_ptr<neug_result, CDeleter<neug_result, neug_result_destroy>>;
using StringHandle =
    std::unique_ptr<neug_string, CDeleter<neug_string, neug_string_destroy>>;

class CError {
 public:
  CError() = default;
  CError(const CError&) = delete;
  CError& operator=(const CError&) = delete;
  ~CError() {
    if (error_) {
      neug_error_destroy(&error_);
    }
  }

  neug_error** Out() { return &error_; }
  neug_string_view MessageView() const { return neug_error_message(error_); }

  std::string Message(neug_status status) const {
    if (error_) {
      const auto message = MessageView();
      return {message.data, message.size};
    }
    return status == NEUG_OK ? "" : "NeuG error " + std::to_string(status);
  }

  void Check(Napi::Env env, neug_status status) const {
    if (status != NEUG_OK) {
      throw Napi::Error::New(env, Message(status));
    }
  }

 private:
  neug_error* error_{nullptr};
};

template <typename T, typename Function, typename... Args>
T ReadC(Napi::Env env, Function function, Args... args) {
  T value{};
  CError error;
  error.Check(env, function(args..., &value, error.Out()));
  return value;
}

template <typename Function, typename... Args>
Napi::String ReadString(Napi::Env env, Function function, Args... args) {
  StringHandle value(ReadC<neug_string*>(env, function, args...));
  return JsString(env, neug_string_data(value.get()));
}

}  // namespace neug
