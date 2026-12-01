/** Copyright 2026 Alibaba Group Holding Limited. Licensed under Apache-2.0. */
#include "c_api_internal.h"

#include <glog/logging.h>

#include "neug/version.h"

using namespace neug::capi;

namespace {
void OpenDatabase(const neug_db_config& options, neug_database** out_db);
}

const char* neug_version(void) { return NEUG_VERSION_STRING; }

neug_status neug_init_logging(uint8_t verbose, neug_error** error) {
  return Guard(error, [&] {
    Require(verbose <= 1, "verbose must be 0 or 1");
    static std::once_flag initialized;
    std::call_once(initialized, [verbose] {
      if (!google::IsGoogleLoggingInitialized()) {
        google::InitGoogleLogging("neug");
        FLAGS_minloglevel = verbose ? 0 : 2;
        FLAGS_logtostderr = verbose;
      }
    });
  });
}

void neug_db_options_init(neug_db_options* options) {
  if (options) {
    *options = {};
    options->struct_size = sizeof(*options);
  }
}

neug_status neug_db_open(const neug_db_options* options, neug_database** out_db,
                         neug_error** error) {
  return Guard(error, [&] {
    NewOutput(out_db);
    Require(options && options->struct_size >= sizeof(neug_db_options),
            "Initialize database options with neug_db_options_init");
    neug_db_config config;
    neug_db_config_init(&config);
    config.path = options->path;
    config.read_only = options->read_only;
    OpenDatabase(config, out_db);
  });
}

void neug_db_config_init(neug_db_config* config) {
  if (config) {
    *config = {};
    config->struct_size = sizeof(*config);
    config->max_thread_num = 1;
    config->checkpoint_on_close = 1;
  }
}

namespace {

void OpenDatabase(const neug_db_config& options, neug_database** out_db) {
  Require(options.read_only <= 1, "read_only must be 0 or 1");
  Require(options.checkpoint_on_close <= 1,
          "checkpoint_on_close must be 0 or 1");
  Require(options.auto_load_extension <= 1,
          "auto_load_extension must be 0 or 1");
  Require(options.wal_sync_full <= 1, "wal_sync_full must be 0 or 1");
  Require(options.max_thread_num >= 0, "max_thread_num must be nonnegative");
  Require(options.buffer_strategy <= NEUG_BUFFER_HUGE_PAGE_PREFERRED,
          "Invalid buffer strategy");
  neug::NeugDBConfig config(Text(options.path, false), options.max_thread_num);
  if (options.planner.size) {
    config.planner_kind = Text(options.planner, false);
  }
  config.mode =
      options.read_only ? neug::DBMode::READ_ONLY : neug::DBMode::READ_WRITE;
  constexpr neug::MemoryLevel levels[] = {
      neug::MemoryLevel::kInMemory, neug::MemoryLevel::kSyncToFile,
      neug::MemoryLevel::kHugePagePreferred};
  config.memory_level = levels[options.buffer_strategy];
  config.checkpoint_on_close = options.checkpoint_on_close;
  config.auto_load_extension = options.auto_load_extension;
  config.wal_sync_mode = options.wal_sync_full ? neug::WalSyncMode::FULL
                                               : neug::WalSyncMode::STANDARD;
  auto db = std::make_unique<neug_database>();
  db->impl = std::make_shared<neug::NeugDB>();
  Require(db->impl->Open(config), "Database open failed", NEUG_ERROR_INTERNAL);
  *out_db = db.release();
}

}  // namespace

neug_status neug_db_open_with_config(const neug_db_config* options,
                                     neug_database** out_db,
                                     neug_error** error) {
  return Guard(error, [&] {
    NewOutput(out_db);
    Require(options && options->struct_size >= sizeof(neug_db_config),
            "Initialize database configuration with neug_db_config_init");
    OpenDatabase(*options, out_db);
  });
}

neug_status neug_db_is_closed(const neug_database* db, uint8_t* output,
                              neug_error** error) {
  return Guard(error, [&] {
    auto& out = Output(output);
    Require(db && db->impl, "Database is NULL");
    out = db->impl->IsClosed();
  });
}
neug_status neug_db_close(neug_database* db, neug_error** error) {
  return Guard(error, [&] {
    Require(db && db->impl, "Database is NULL");
    db->impl->Close();
  });
}

neug_status neug_db_close_without_checkpoint(neug_database* db,
                                             neug_error** error) {
  return Guard(error, [&] {
    Require(db && db->impl, "Database is NULL");
    db->impl->CloseWithoutCheckpoint();
  });
}

neug_status neug_db_destroy(neug_database** db, neug_error** error) {
  return Guard(error, [&] {
    Require(db != nullptr, "Database pointer is NULL");
    if (*db) {
      Require((*db)->impl->IsClosed(),
              "Close the database before destroying it",
              NEUG_ERROR_ILLEGAL_STATE);
      delete *db;
      *db = nullptr;
    }
  });
}
