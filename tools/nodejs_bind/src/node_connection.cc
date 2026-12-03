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

#include "node_connection.h"

#include <memory>
#include <string>

#include "node_database.h"
#include "node_query_request.h"
#include "node_query_result.h"

namespace neug {

namespace {

template <typename Function, typename... Args>
Napi::Object TransactionStatus(Napi::Env env, DatabaseState* state,
                               neug_connection* conn, Function operation,
                               Args... args) {
  neug_status status = NEUG_ERROR_CONNECTION_CLOSED;
  CError error;
  if (conn) {
    std::shared_lock lock(state->lifecycle);
    status = operation(conn, args..., error.Out());
  }
  auto result = Napi::Object::New(env);
  result.Set("code", status);
  result.Set("message", status == NEUG_ERROR_CONNECTION_CLOSED
                            ? "Connection is closed."
                            : error.Message(status));
  return result;
}

}  // namespace

Napi::Object NodeConnection::Init(Napi::Env env, Napi::Object exports) {
  Napi::Function func = DefineClass(
      env, "NodeConnection",
      {
          InstanceMethod("execute", &NodeConnection::Execute),
          InstanceMethod("beginTransaction", &NodeConnection::BeginTransaction),
          InstanceMethod("commit", &NodeConnection::Commit),
          InstanceMethod("rollback", &NodeConnection::Rollback),
          InstanceMethod("hasActiveTransaction",
                         &NodeConnection::HasActiveTransaction),
          InstanceMethod("getSchema", &NodeConnection::GetSchema),
          InstanceMethod("close", &NodeConnection::Close),
      });
  env.GetInstanceData<AddonData>()->connection_constructor =
      Napi::Persistent(func);
  exports.Set("NodeConnection", func);
  return exports;
}

NodeConnection::NodeConnection(const Napi::CallbackInfo& info)
    : Napi::ObjectWrap<NodeConnection>(info) {}

NodeConnection::~NodeConnection() {
  if (conn_) {
    std::shared_lock lock(state_->lifecycle);
    neug_connection_destroy(&conn_, nullptr);
  }
}

Napi::Object NodeConnection::NewInstance(Napi::Env env,
                                         std::shared_ptr<DatabaseState> state) {
  Napi::Object obj =
      env.GetInstanceData<AddonData>()->connection_constructor.New({});
  NodeConnection* wrapped = Napi::ObjectWrap<NodeConnection>::Unwrap(obj);
  wrapped->state_ = std::move(state);
  std::shared_lock lock(wrapped->state_->lifecycle);
  CError error;
  error.Check(env, neug_db_connect(wrapped->state_->database, &wrapped->conn_,
                                   error.Out()));
  return obj;
}

Napi::Value NodeConnection::Execute(const Napi::CallbackInfo& info) {
  Napi::Env env = info.Env();

  if (info.Length() < 1 || !info[0].IsString()) {
    Napi::TypeError::New(env, "Query string required")
        .ThrowAsJavaScriptException();
    return env.Null();
  }

  std::string query_string = info[0].As<Napi::String>().Utf8Value();
  std::string access_mode = "";
  if (info.Length() >= 2 && info[1].IsString()) {
    access_mode = info[1].As<Napi::String>().Utf8Value();
  }

  const auto params_json = SerializeParameters(info[2]);

  if (!conn_) {
    return NodeQueryResult::NewInstance(env, {}, NEUG_ERROR_CONNECTION_CLOSED,
                                        "Connection is closed.");
  }
  neug_result* result = nullptr;
  CError error;
  neug_status status;
  {
    std::shared_lock lock(state_->lifecycle);
    status = neug_query_with_mode(conn_, View(query_string), View(access_mode),
                                  View(params_json), &result, error.Out());
  }
  return NodeQueryResult::NewInstance(env, ResultHandle(result), status,
                                      error.Message(status));
}

Napi::Value NodeConnection::BeginTransaction(const Napi::CallbackInfo& info) {
  Napi::Env env = info.Env();
  if (info.Length() > 1 || (info.Length() == 1 && !info[0].IsBoolean())) {
    Napi::TypeError::New(env, "readOnly must be a boolean")
        .ThrowAsJavaScriptException();
    return env.Null();
  }

  const bool read_only =
      info.Length() == 1 && info[0].As<Napi::Boolean>().Value();
  return TransactionStatus(env, state_.get(), conn_, neug_connection_begin,
                           read_only);
}

Napi::Value NodeConnection::Commit(const Napi::CallbackInfo& info) {
  return TransactionStatus(info.Env(), state_.get(), conn_,
                           neug_connection_commit);
}

Napi::Value NodeConnection::Rollback(const Napi::CallbackInfo& info) {
  return TransactionStatus(info.Env(), state_.get(), conn_,
                           neug_connection_rollback);
}

Napi::Value NodeConnection::HasActiveTransaction(
    const Napi::CallbackInfo& info) {
  auto env = info.Env();
  if (!conn_) {
    return Napi::Boolean::New(env, false);
  }
  std::shared_lock lock(state_->lifecycle);
  uint8_t active = 0;
  CError error;
  const auto status =
      neug_connection_has_transaction(conn_, &active, error.Out());
  if (status != NEUG_ERROR_CONNECTION_CLOSED) {
    error.Check(env, status);
  }
  return Napi::Boolean::New(env, active);
}

Napi::Value NodeConnection::GetSchema(const Napi::CallbackInfo& info) {
  Napi::Env env = info.Env();
  if (!conn_) {
    throw Napi::Error::New(env, "Connection is closed.");
  }
  std::shared_lock lock(state_->lifecycle);
  return ReadString(env, neug_connection_get_schema, conn_);
}

Napi::Value NodeConnection::Close(const Napi::CallbackInfo& info) {
  if (conn_) {
    std::shared_lock lock(state_->lifecycle);
    CError error;
    error.Check(info.Env(), neug_connection_destroy(&conn_, error.Out()));
  }
  state_.reset();
  return info.Env().Undefined();
}

}  // namespace neug
