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

#include "node_query_result.h"

#include <utility>

#include "node_database.h"

namespace neug {

Napi::Object NodeQueryResult::Init(Napi::Env env, Napi::Object exports) {
  Napi::Function func = DefineClass(
      env, "NodeQueryResult",
      {
          InstanceMethod("hasNext", &NodeQueryResult::HasNext),
          InstanceMethod("getNext", &NodeQueryResult::GetNext),
          InstanceMethod("getAt", &NodeQueryResult::GetAt),
          InstanceMethod("length", &NodeQueryResult::Length),
          InstanceMethod("columnNames", &NodeQueryResult::ColumnNames),
          InstanceMethod("statusCode", &NodeQueryResult::StatusCode),
          InstanceMethod("statusMessage", &NodeQueryResult::StatusMessage),
          InstanceMethod("getBoltResponse", &NodeQueryResult::GetBoltResponse),
          InstanceMethod("close", &NodeQueryResult::Close),
          InstanceMethod("getProfileMetrics",
                         &NodeQueryResult::GetProfileMetrics),
          StaticMethod("fromString", &NodeQueryResult::FromString),
      });
  env.GetInstanceData<AddonData>()->query_result_constructor =
      Napi::Persistent(func);
  exports.Set("NodeQueryResult", func);
  return exports;
}

NodeQueryResult::NodeQueryResult(const Napi::CallbackInfo& info)
    : Napi::ObjectWrap<NodeQueryResult>(info) {}

Napi::Object NodeQueryResult::NewInstance(Napi::Env env, ResultHandle result,
                                          neug_status status,
                                          std::string message) {
  auto obj = env.GetInstanceData<AddonData>()->query_result_constructor.New({});
  auto* wrapped = Napi::ObjectWrap<NodeQueryResult>::Unwrap(obj);
  wrapped->result_ = std::move(result);
  wrapped->status_ = status;
  wrapped->message_ = std::move(message);
  return obj;
}

namespace {

Napi::Value ParseJson(Napi::Env env, Napi::String text) {
  auto json = env.Global().Get("JSON").As<Napi::Object>();
  return json.Get("parse").As<Napi::Function>().Call(json, {text});
}

Napi::Value ToJs(Napi::Env env, const neug_value_view& value) {
  if (ReadC<uint8_t>(env, neug_value_is_null, &value)) {
    return env.Null();
  }
  switch (ReadC<neug_type>(env, neug_value_type, &value)) {
  case NEUG_TYPE_BOOL:
    return Napi::Boolean::New(env,
                              ReadC<uint8_t>(env, neug_value_get_bool, &value));
  case NEUG_TYPE_INT32:
  case NEUG_TYPE_UINT32:
  case NEUG_TYPE_FLOAT:
  case NEUG_TYPE_DOUBLE:
    return Napi::Number::New(env,
                             ReadC<double>(env, neug_value_get_double, &value));
  case NEUG_TYPE_INT64:
    return Napi::BigInt::New(env,
                             ReadC<int64_t>(env, neug_value_get_int64, &value));
  case NEUG_TYPE_UINT64:
    return Napi::BigInt::New(
        env, ReadC<uint64_t>(env, neug_value_get_uint64, &value));
  case NEUG_TYPE_STRING:
  case NEUG_TYPE_INTERVAL:
    return JsString(
        env, ReadC<neug_string_view>(env, neug_value_get_string, &value));
  case NEUG_TYPE_DATE:
    return ReadString(env, neug_value_format_date, &value);
  case NEUG_TYPE_TIMESTAMP:
    return Napi::Date::New(env, static_cast<double>(ReadC<int64_t>(
                                    env, neug_value_get_int64, &value)));
  case NEUG_TYPE_LIST:
  case NEUG_TYPE_STRUCT:
  case NEUG_TYPE_TUPLE: {
    const auto size = ReadC<uint64_t>(env, neug_value_size, &value);
    auto array = Napi::Array::New(env, size);
    for (uint32_t i = 0; i < size; ++i) {
      array.Set(i, ToJs(env, ReadC<neug_value_view>(env, neug_value_child,
                                                    &value, i)));
    }
    return array;
  }
  case NEUG_TYPE_NODE:
  case NEUG_TYPE_RELATIONSHIP:
  case NEUG_TYPE_PATH: {
    auto text = JsString(
        env, ReadC<neug_string_view>(env, neug_value_get_graph_json, &value));
    try {
      return ParseJson(env, text);
    } catch (const Napi::Error&) { return text; }
  }
  default:
    return env.Null();
  }
}

}  // namespace

uint64_t NodeQueryResult::RowCount(Napi::Env env) const {
  return result_ ? ReadC<uint64_t>(env, neug_result_row_count, result_.get())
                 : 0;
}

Napi::Array NodeQueryResult::RowAt(Napi::Env env, uint64_t row) const {
  const auto count =
      ReadC<uint64_t>(env, neug_result_column_count, result_.get());
  auto array = Napi::Array::New(env, count);
  for (uint32_t column = 0; column < count; ++column) {
    const auto value = ReadC<neug_value_view>(env, neug_result_get_value,
                                              result_.get(), row, column);
    array.Set(column, ToJs(env, value));
  }
  return array;
}

Napi::Value NodeQueryResult::HasNext(const Napi::CallbackInfo& info) {
  auto env = info.Env();
  return Napi::Boolean::New(env, index_ < RowCount(env));
}

Napi::Value NodeQueryResult::GetNext(const Napi::CallbackInfo& info) {
  auto env = info.Env();
  if (index_ >= RowCount(env)) {
    throw Napi::Error::New(env, "No more results");
  }
  auto row = RowAt(env, index_);
  ++index_;
  return row;
}

Napi::Value NodeQueryResult::GetAt(const Napi::CallbackInfo& info) {
  auto env = info.Env();
  if (info.Length() < 1) {
    throw Napi::TypeError::New(env, "Index argument required");
  }
  auto index = static_cast<int64_t>(info[0].As<Napi::Number>().Int32Value());
  const auto count = RowCount(env);
  if (index < 0) {
    index += static_cast<int64_t>(count);
  }
  if (index < 0 || static_cast<uint64_t>(index) >= count) {
    throw Napi::RangeError::New(env, "Index out of range");
  }
  return RowAt(env, index);
}

Napi::Value NodeQueryResult::Length(const Napi::CallbackInfo& info) {
  auto env = info.Env();
  return Napi::Number::New(env, RowCount(env));
}

Napi::Value NodeQueryResult::ColumnNames(const Napi::CallbackInfo& info) {
  auto env = info.Env();
  auto names = Napi::Array::New(env);
  if (result_) {
    // EXPLAIN has schema names even when the result has no data columns.
    for (uint32_t i = 0;; ++i) {
      neug_string_view name{};
      CError error;
      const auto status =
          neug_result_column_name(result_.get(), i, &name, error.Out());
      if (status == NEUG_ERROR_INDEX) {
        break;
      }
      error.Check(env, status);
      names.Set(i, JsString(env, name));
    }
  }
  return names;
}

Napi::Value NodeQueryResult::StatusCode(const Napi::CallbackInfo& info) {
  return Napi::Number::New(info.Env(), status_);
}

Napi::Value NodeQueryResult::StatusMessage(const Napi::CallbackInfo& info) {
  return Napi::String::New(info.Env(), message_);
}

Napi::Value NodeQueryResult::GetBoltResponse(const Napi::CallbackInfo& info) {
  auto env = info.Env();
  if (result_) {
    return ReadString(env, neug_result_get_bolt_response, result_.get());
  }
  const ResultHandle empty(
      ReadC<neug_result*>(env, neug_result_from_bytes, neug_string_view{}));
  return ReadString(env, neug_result_get_bolt_response, empty.get());
}

Napi::Value NodeQueryResult::Close(const Napi::CallbackInfo& info) {
  result_.reset();
  return info.Env().Undefined();
}

Napi::Value NodeQueryResult::GetProfileMetrics(const Napi::CallbackInfo& info) {
  auto env = info.Env();
  if (!result_) {
    return Napi::Object::New(env);
  }
  return ParseJson(
      env, ReadString(env, neug_result_get_profile_metrics, result_.get()));
}

Napi::Value NodeQueryResult::FromString(const Napi::CallbackInfo& info) {
  auto env = info.Env();
  neug_result* result = nullptr;
  if (info[0].IsBuffer()) {
    const auto buffer = info[0].As<Napi::Buffer<char>>();
    result =
        ReadC<neug_result*>(env, neug_result_from_bytes,
                            neug_string_view{buffer.Data(), buffer.Length()});
  } else if (info[0].IsString()) {
    const auto text = info[0].As<Napi::String>().Utf8Value();
    result = ReadC<neug_result*>(env, neug_result_from_bytes, View(text));
  } else {
    throw Napi::TypeError::New(env, "String or Buffer argument required");
  }
  return NewInstance(env, ResultHandle(result));
}

}  // namespace neug
