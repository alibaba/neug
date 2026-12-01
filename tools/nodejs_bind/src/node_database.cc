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

#include "node_database.h"

#include <cstdio>
#include <exception>
#include <mutex>
#include <random>
#include <sstream>
#include <stdexcept>
#include <string>
#include <thread>
#include <unordered_map>

namespace neug {

namespace {

struct DatabaseRegistry {
  std::mutex mutex;
  std::unordered_map<std::string, std::weak_ptr<DatabaseState>> databases;
};

DatabaseRegistry& GetDatabaseRegistry() {
  static DatabaseRegistry registry;
  return registry;
}

void LogDatabaseCleanupFailure(const char* action, neug_status status,
                               const CError& error) {
  const auto message = error.MessageView();
  std::fprintf(stderr, "Failed to %s shared database (%d): %.*s\n", action,
               static_cast<int>(status), static_cast<int>(message.size),
               message.data ? message.data : "");
}

uint8_t ParseBufferStrategy(Napi::Env env, const std::string& level) {
  if (level == "InMemory" || level == "inmemory" || level == "in_memory" ||
      level == "M_FULL") {
    return NEUG_BUFFER_IN_MEMORY;
  }
  if (level == "SyncToFile" || level == "synctofile" ||
      level == "sync_to_file" || level == "M_LAZY") {
    return NEUG_BUFFER_SYNC_TO_FILE;
  }
  if (level == "HugePagePreferred" || level == "hugepagepreferred" ||
      level == "huge_page_preferred" || level == "M_HUGE") {
    return NEUG_BUFFER_HUGE_PAGE_PREFERRED;
  }
  throw Napi::Error::New(
      env, "Invalid memory level: " + level +
               ". Error code: " + std::to_string(NEUG_ERROR_INVALID_ARGUMENT));
}

}  // namespace

DatabaseState::DatabaseState(std::string path, std::string mode,
                             int32_t max_threads, bool wal_sync_full)
    : path(std::move(path)),
      mode(std::move(mode)),
      max_threads(max_threads),
      wal_sync_full(wal_sync_full) {}

DatabaseState::~DatabaseState() {
  // No other Worker can access the state once the last owner releases it.
  if (database) {
    CError error;
    const auto close_status = neug_db_close(database, error.Out());
    if (close_status != NEUG_OK) {
      LogDatabaseCleanupFailure("close", close_status, error);
      if (!IsClosed()) {
        // The last owner cannot retry the checkpoint from JS. Close the
        // database and let the next open recover committed WAL records.
        CError fallback_error;
        const auto fallback_status =
            neug_db_close_without_checkpoint(database, fallback_error.Out());
        if (fallback_status != NEUG_OK) {
          LogDatabaseCleanupFailure("close without a checkpoint",
                                    fallback_status, fallback_error);
        }
      }
    }
    CError destroy_error;
    const auto destroy_status = neug_db_destroy(&database, destroy_error.Out());
    if (destroy_status != NEUG_OK) {
      LogDatabaseCleanupFailure("destroy", destroy_status, destroy_error);
      std::terminate();
    }
  }
  RevokeHandle();
}

bool DatabaseState::IsClosed() const {
  uint8_t closed = 0;
  return neug_db_is_closed(database, &closed, nullptr) != NEUG_OK || closed;
}

std::shared_ptr<DatabaseState> DatabaseState::Attach(
    const std::string& handle) {
  std::shared_ptr<DatabaseState> state;
  {
    auto& registry = GetDatabaseRegistry();
    std::lock_guard<std::mutex> lock(registry.mutex);
    auto it = registry.databases.find(handle);
    if (it != registry.databases.end()) {
      state = it->second.lock();
    }
  }
  if (state) {
    std::shared_lock lock(state->lifecycle);
    if (!state->IsClosed()) {
      return state;
    }
  }
  throw std::invalid_argument("Invalid or closed database handle");
}

std::string DatabaseState::Share() {
  std::shared_lock lifecycle_lock(lifecycle);
  auto& registry = GetDatabaseRegistry();
  std::lock_guard<std::mutex> lock(registry.mutex);
  if (IsClosed()) {
    throw std::runtime_error("Database is closed.");
  }
  if (handle_.empty()) {
    std::random_device random;
    do {
      std::ostringstream token;
      token << std::hex;
      for (int i = 0; i < 4; ++i) {
        token << random() << '-';
      }
      handle_ = token.str();
    } while (registry.databases.count(handle_));
    registry.databases.emplace(handle_, shared_from_this());
  }
  return handle_;
}

void DatabaseState::RevokeHandle() {
  auto& registry = GetDatabaseRegistry();
  std::lock_guard<std::mutex> lock(registry.mutex);
  if (!handle_.empty()) {
    registry.databases.erase(handle_);
    handle_.clear();
  }
}

void DatabaseState::Close(Napi::Env env) {
  std::unique_lock lock(lifecycle);
  CError error;
  const auto status = neug_db_close(database, error.Out());
  if (status == NEUG_OK || IsClosed()) {
    RevokeHandle();
  }
  error.Check(env, status);
}

Napi::Object NodeDatabase::Init(Napi::Env env, Napi::Object exports) {
  Napi::Function func =
      DefineClass(env, "NodeDatabase",
                  {
                      InstanceMethod("connect", &NodeDatabase::Connect),
                      InstanceMethod("close", &NodeDatabase::Close),
                      InstanceMethod("share", &NodeDatabase::Share),
                      InstanceMethod("getOptions", &NodeDatabase::GetOptions),
                      StaticMethod("cpuCount", &NodeDatabase::GetCpuCount),
                  });
  exports.Set("NodeDatabase", func);
  return exports;
}

NodeDatabase::NodeDatabase(const Napi::CallbackInfo& info)
    : Napi::ObjectWrap<NodeDatabase>(info) {
  Napi::Env env = info.Env();

  if (info.Length() == 1 && info[0].IsString()) {
    try {
      state_ = DatabaseState::Attach(info[0].As<Napi::String>().Utf8Value());
    } catch (const std::exception& e) {
      Napi::Error::New(env, e.what()).ThrowAsJavaScriptException();
    }
    return;
  }

  if (info.Length() < 1 || !info[0].IsObject()) {
    Napi::TypeError::New(env, "Options object required")
        .ThrowAsJavaScriptException();
    return;
  }

  Napi::Object opts = info[0].As<Napi::Object>();

  // Parse options
  std::string database_path = "";
  if (opts.Has("databasePath") && opts.Get("databasePath").IsString()) {
    database_path = opts.Get("databasePath").As<Napi::String>().Utf8Value();
  }

  int32_t max_thread_num = 0;
  if (opts.Has("maxThreadNum") && opts.Get("maxThreadNum").IsNumber()) {
    max_thread_num = opts.Get("maxThreadNum").As<Napi::Number>().Int32Value();
  }

  std::string mode = "r";
  if (opts.Has("mode") && opts.Get("mode").IsString()) {
    mode = opts.Get("mode").As<Napi::String>().Utf8Value();
  }

  std::string planner = "gopt";
  if (opts.Has("planner") && opts.Get("planner").IsString()) {
    planner = opts.Get("planner").As<Napi::String>().Utf8Value();
  }

  bool checkpoint_on_close = true;
  if (opts.Has("checkpointOnClose") &&
      opts.Get("checkpointOnClose").IsBoolean()) {
    checkpoint_on_close =
        opts.Get("checkpointOnClose").As<Napi::Boolean>().Value();
  }

  std::string buffer_strategy = "M_FULL";
  if (opts.Has("bufferStrategy") && opts.Get("bufferStrategy").IsString()) {
    buffer_strategy = opts.Get("bufferStrategy").As<Napi::String>().Utf8Value();
  }

  std::string wal_sync_mode = "STANDARD";
  if (opts.Has("walSyncMode")) {
    if (!opts.Get("walSyncMode").IsString()) {
      Napi::TypeError::New(env, "walSyncMode must be a string")
          .ThrowAsJavaScriptException();
      return;
    }
    wal_sync_mode = opts.Get("walSyncMode").As<Napi::String>().Utf8Value();
  }

  bool auto_load_extension = false;
  if (opts.Has("autoLoadExtension")) {
    if (!opts.Get("autoLoadExtension").IsBoolean()) {
      Napi::TypeError::New(env, "autoLoadExtension must be a boolean")
          .ThrowAsJavaScriptException();
      return;
    }
    auto_load_extension =
        opts.Get("autoLoadExtension").As<Napi::Boolean>().Value();
  }

  // Parse mode
  bool read_only;
  if (mode == "read" || mode == "r" || mode == "read-only" ||
      mode == "read_only") {
    read_only = true;
  } else if (mode == "read_write" || mode == "rw" || mode == "w" ||
             mode == "wr" || mode == "write" || mode == "readwrite" ||
             mode == "read-write") {
    read_only = false;
  } else {
    Napi::Error::New(env, "Invalid mode: " + mode).ThrowAsJavaScriptException();
    return;
  }

  for (char& c : wal_sync_mode) {
    if (c >= 'a' && c <= 'z') {
      c -= 'a' - 'A';
    }
  }
  if (wal_sync_mode != "STANDARD" && wal_sync_mode != "FULL") {
    throw Napi::Error::New(env, "wal_sync_mode must be STANDARD or FULL");
  }

  neug_db_config config;
  neug_db_config_init(&config);
  config.path = View(database_path);
  config.planner = View(planner);
  config.max_thread_num = max_thread_num;
  config.read_only = read_only;
  config.checkpoint_on_close = checkpoint_on_close;
  config.auto_load_extension = auto_load_extension;
  config.wal_sync_full = wal_sync_mode == "FULL";
  config.buffer_strategy = ParseBufferStrategy(env, buffer_strategy);
  auto state = std::make_shared<DatabaseState>(
      database_path, mode, max_thread_num, config.wal_sync_full);
  CError error;
  error.Check(env,
              neug_db_open_with_config(&config, &state->database, error.Out()));
  state_ = std::move(state);
  owner_ = true;
}

NodeDatabase::~NodeDatabase() = default;

Napi::Value NodeDatabase::Connect(const Napi::CallbackInfo& info) {
  Napi::Env env = info.Env();
  if (!state_) {
    Napi::Error::New(env, "Database is not initialized.")
        .ThrowAsJavaScriptException();
    return env.Null();
  }
  return NodeConnection::NewInstance(env, state_);
}

Napi::Value NodeDatabase::Close(const Napi::CallbackInfo& info) {
  if (state_ && owner_) {
    state_->Close(info.Env());
  }
  state_.reset();
  return info.Env().Undefined();
}

Napi::Value NodeDatabase::Share(const Napi::CallbackInfo& info) {
  try {
    if (!state_) {
      throw std::runtime_error("Database is closed.");
    }
    return Napi::String::New(info.Env(), state_->Share());
  } catch (const std::exception& e) {
    Napi::Error::New(info.Env(), e.what()).ThrowAsJavaScriptException();
    return info.Env().Undefined();
  }
}

Napi::Value NodeDatabase::GetOptions(const Napi::CallbackInfo& info) {
  if (!state_) {
    Napi::Error::New(info.Env(), "Database is closed.")
        .ThrowAsJavaScriptException();
    return info.Env().Undefined();
  }
  auto options = Napi::Object::New(info.Env());
  options.Set("databasePath", state_->path);
  options.Set("mode", state_->mode);
  options.Set("maxThreadNum", state_->max_threads);
  options.Set("walSyncMode", state_->wal_sync_full ? "FULL" : "STANDARD");
  return options;
}

Napi::Value NodeDatabase::GetCpuCount(const Napi::CallbackInfo& info) {
  unsigned int n = std::thread::hardware_concurrency();
  if (n < 1) {
    n = 1;
  }
  return Napi::Number::New(info.Env(), static_cast<int32_t>(n));
}

}  // namespace neug
