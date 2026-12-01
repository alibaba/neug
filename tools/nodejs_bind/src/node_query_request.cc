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

#include "node_query_request.h"

#include <cmath>
#include <string>

namespace neug {

namespace {

// Use JS's JSON string escaping, but keep NeuG's parameter conversion rules:
// Date uses toISOString, undefined becomes null, and integral Numbers inside
// the int64 range are written without rounding through a decimal double.
class ParameterJson {
 public:
  explicit ParameterJson(Napi::Env env, bool allow_nonfinite = false)
      : json_(env.Global().Get("JSON").As<Napi::Object>()),
        stringify_(json_.Get("stringify").As<Napi::Function>()),
        allow_nonfinite_(allow_nonfinite) {}

  std::string Object(Napi::Value value) {
    std::string output;
    if (value.IsObject()) {
      AppendObject(output, value.As<Napi::Object>(), 0);
    } else {
      output = "{}";
    }
    return output;
  }

  std::string Encode(Napi::Value value) {
    if (value.IsString()) {
      value =
          Napi::String::New(value.Env(), value.As<Napi::String>().Utf8Value());
    }
    return stringify_.Call(json_, {value}).As<Napi::String>().Utf8Value();
  }

 private:
  void AppendObject(std::string& output, Napi::Object object, unsigned depth) {
    output += '{';
    auto keys = object.GetPropertyNames();
    const auto length = keys.Length();
    for (uint32_t i = 0; i < length; ++i) {
      if (i != 0) {
        output += ',';
      }
      auto key = keys.Get(i).As<Napi::String>();
      output += Encode(key);
      output += ':';
      Append(output, object.Get(key), depth + 1);
    }
    output += '}';
  }

  void Append(std::string& output, Napi::Value value, unsigned depth) {
    if (depth > 64) {
      throw Napi::TypeError::New(value.Env(), "Parameter nesting exceeds 64");
    }
    if (value.IsNull() || value.IsUndefined()) {
      output += "null";
    } else if (value.IsBoolean() || value.IsString()) {
      output += Encode(value);
    } else if (value.IsNumber()) {
      const double number = value.As<Napi::Number>().DoubleValue();
      if (number >= -0x1p63 && number < 0x1p63 &&
          std::trunc(number) == number) {
        output += std::to_string(static_cast<int64_t>(number));
      } else if (!std::isfinite(number)) {
        if (!allow_nonfinite_) {
          throw Napi::TypeError::New(value.Env(),
                                     "Query parameter must be finite");
        }
        output += std::isnan(number) ? "NaN"
                  : number < 0       ? "-Infinity"
                                     : "Infinity";
      } else {
        auto text = Encode(value);
        output += text;
        if (text.find_first_of(".eE") == std::string::npos) {
          output += ".0";
        }
      }
    } else if (value.IsArray()) {
      auto array = value.As<Napi::Array>();
      output += '[';
      const auto length = array.Length();
      for (uint32_t i = 0; i < length; ++i) {
        if (i != 0) {
          output += ',';
        }
        Append(output, array.Get(i), depth + 1);
      }
      output += ']';
    } else if (value.IsDate()) {
      auto date = value.As<Napi::Object>();
      auto to_iso = date.Get("toISOString").As<Napi::Function>();
      output += Encode(to_iso.Call(date, {}).As<Napi::String>());
    } else if (value.IsObject()) {
      AppendObject(output, value.As<Napi::Object>(), depth);
    } else {
      throw Napi::TypeError::New(
          value.Env(), "Unsupported parameter type for serialization.");
    }
  }

  Napi::Object json_;
  Napi::Function stringify_;
  const bool allow_nonfinite_;
};

}  // namespace

std::string SerializeParameters(Napi::Value parameters) {
  return ParameterJson(parameters.Env(), true).Object(parameters);
}

Napi::Object NodeQueryRequest::Init(Napi::Env env, Napi::Object exports) {
  Napi::Function func = DefineClass(
      env, "NodeQueryRequest",
      {
          StaticMethod("serializeRequest", &NodeQueryRequest::SerializeRequest),
      });
  exports.Set("NodeQueryRequest", func);
  return exports;
}

NodeQueryRequest::NodeQueryRequest(const Napi::CallbackInfo& info)
    : Napi::ObjectWrap<NodeQueryRequest>(info) {}

Napi::Value NodeQueryRequest::SerializeRequest(const Napi::CallbackInfo& info) {
  auto env = info.Env();
  if (!info[0].IsString()) {
    throw Napi::TypeError::New(env, "Query string required");
  }

  ParameterJson json(env);
  const auto mode =
      info[1].IsString() ? info[1] : Napi::String::New(env, "update");
  return Napi::String::New(env, "{\"query\":" + json.Encode(info[0]) +
                                    ",\"access_mode\":" + json.Encode(mode) +
                                    ",\"parameters\":" + json.Object(info[2]) +
                                    "}");
}

}  // namespace neug
