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

#ifndef _WIN32
#include <unistd.h>
#else
#include <process.h>
#define getpid _getpid
#endif

#include <atomic>
#include <filesystem>
#include <string>
#include <thread>

#include <gtest/gtest.h>

#include "neug/main/connection.h"
#include "neug/main/neug_db.h"
#include "neug/storages/checkpoint_manifest.h"
#include "neug/utils/exception/exception.h"
#include "neug/utils/io/file/file_utils.h"
#include "neug/version.h"

namespace neug {
namespace test {

TEST(ExecutionSlotCoreTest, ReportsDbVersionOnNewDatabase) {
  NeugDB db;
  ASSERT_TRUE(db.Open(NeugDBConfig(":memory:", 1)));
  auto connection = db.Connect();
  auto result = connection->Query("CALL DB_VERSION() RETURN *;");
  ASSERT_TRUE(result) << result.error().ToString();
  ASSERT_EQ(result->length(), 1u);
  ASSERT_EQ(result->result_schema().name_size(), 2);
  EXPECT_EQ(result->GetString("engine_version"), NEUG_VERSION_STRING);
  EXPECT_EQ(result->GetInt64("max_data_version"),
            CheckpointManifest::kFormatVersion);
}

TEST(ExecutionSlotCoreTest, PreservesTemporalDefaultsAndFoldedCasts) {
  NeugDB db;
  ASSERT_TRUE(db.Open(NeugDBConfig(":memory:", 1)));
  auto connection = db.Connect();

  auto schema = connection->Query(
      "CREATE NODE TABLE Event(id INT64 PRIMARY KEY, "
      "at TIMESTAMP DEFAULT TIMESTAMP('1969-12-31 23:59:59.123'));");
  ASSERT_TRUE(schema) << schema.error().ToString();
  auto insert = connection->Query("CREATE (:Event {id: 1});");
  ASSERT_TRUE(insert) << insert.error().ToString();

  auto result = connection->Query(
      "MATCH (event:Event) RETURN event.at AS stored, "
      "CAST('1969-12-31 23:59:59.123', 'TIMESTAMP') AS folded, "
      "CAST(CAST('-1 second 3 milliseconds', 'INTERVAL'), 'INT64') AS delta, "
      "18446744073709551615 AS upper;");
  ASSERT_TRUE(result) << result.error().ToString();
  ASSERT_EQ(result->length(), 1u);
  EXPECT_EQ(result->GetInt64("stored"), -877);
  EXPECT_EQ(result->GetInt64("folded"), -877);
  EXPECT_EQ(result->GetInt64("delta"), -997);
  EXPECT_EQ(result->GetUInt64("upper"), UINT64_MAX);

  auto overflow = connection->Query("RETURN 18446744073709551616;");
  ASSERT_FALSE(overflow);
  EXPECT_NE(overflow.error().ToString().find("Integer literal out of range"),
            std::string::npos);
}

TEST(ExecutionSlotCoreTest, SupportsDatetimeSchemaConstructorAndCasts) {
  NeugDB db;
  ASSERT_TRUE(db.Open(NeugDBConfig(":memory:", 1)));
  auto connection = db.Connect();

  auto schema = connection->Query(
      "CREATE NODE TABLE Event(id INT64 PRIMARY KEY, raw STRING, "
      "at DATETIME DEFAULT DATETIME('1969-12-31 23:59:59.123'));");
  ASSERT_TRUE(schema) << schema.error().ToString();
  auto insert = connection->Query(
      "CREATE (:Event {id: 1, raw: '1969-12-31 23:59:59.123'});");
  ASSERT_TRUE(insert) << insert.error().ToString();

  auto result = connection->Query(
      "MATCH (event:Event) RETURN event.at AS stored, "
      "datetime(event.raw) AS constructed, "
      "CAST(event.raw, 'DATETIME') AS converted, "
      "CAST('1969-12-31 23:59:59.123', 'datetime') AS folded, "
      "DATETIME('1969-12-31 23:59:59.123') AS literal, "
      "TIMESTAMP('1969-12-31 23:59:59.123') AS compatible;");
  ASSERT_TRUE(result) << result.error().ToString();
  ASSERT_EQ(result->length(), 1u);
  for (const auto& name : {"stored", "constructed", "converted", "folded",
                           "literal", "compatible"}) {
    SCOPED_TRACE(name);
    EXPECT_EQ(result->GetInt64(name), -877);
  }
  auto defaultInsert = connection->Query("CREATE (:Event {id: 2});");
  ASSERT_TRUE(defaultInsert) << defaultInsert.error().ToString();
  // Omitted STRING properties use the system default '', not NULL.
  auto defaultResult = connection->Query(
      "MATCH (event:Event) WHERE event.id = 2 RETURN event.raw AS raw;");
  ASSERT_TRUE(defaultResult) << defaultResult.error().ToString();
  ASSERT_EQ(defaultResult->length(), 1u);
  EXPECT_EQ(defaultResult->GetString("raw"), "");
  EXPECT_FALSE(connection->Query(
      "MATCH (event:Event) WHERE event.id = 2 RETURN DATETIME(event.raw);"));
  EXPECT_FALSE(
      connection->Query("MATCH (event:Event) WHERE event.id = 2 "
                        "RETURN CAST(event.raw, 'DATETIME');"));
  // An unmatched OPTIONAL MATCH supplies an actual runtime NULL.
  auto nullResult = connection->Query(
      "OPTIONAL MATCH (event:Event) WHERE event.id = 3 "
      "RETURN DATETIME(event.raw) IS NULL AS missing;");
  ASSERT_TRUE(nullResult) << nullResult.error().ToString();
  ASSERT_EQ(nullResult->length(), 1u);
  EXPECT_TRUE(nullResult->GetBool("missing"));
  EXPECT_FALSE(connection->Query("RETURN DATETIME('invalid');"));
  EXPECT_FALSE(connection->Query("RETURN CAST('invalid', 'DATETIME');"));
}

TEST(ExecutionSlotCoreTest, TemporalEmptyStringsAndNulls) {
  NeugDB db;
  ASSERT_TRUE(db.Open(NeugDBConfig(":memory:", 1)));
  auto connection = db.Connect();
  ASSERT_TRUE(connection->Query(
      "CREATE NODE TABLE Event(id INT64 PRIMARY KEY, raw STRING);"));
  ASSERT_TRUE(connection->Query("CREATE (:Event {id: 1});"));

  for (const auto* type : {"DATE", "DATETIME", "TIMESTAMP", "INTERVAL"}) {
    SCOPED_TRACE(type);
    const auto constructor = std::string(type);
    auto literalNull =
        connection->Query("RETURN " + constructor +
                          "(NULL) IS NULL AS constructed, "
                          "CAST(NULL, '" +
                          constructor + "') IS NULL AS converted;");
    ASSERT_TRUE(literalNull) << literalNull.error().ToString();
    ASSERT_EQ(literalNull->length(), 1u);
    EXPECT_TRUE(literalNull->GetBool("constructed"));
    EXPECT_TRUE(literalNull->GetBool("converted"));

    auto runtimeNull = connection->Query(
        "OPTIONAL MATCH (event:Event) WHERE event.id = 2 RETURN " +
        constructor + "(event.raw) IS NULL AS constructed, CAST(event.raw, '" +
        constructor + "') IS NULL AS converted;");
    ASSERT_TRUE(runtimeNull) << runtimeNull.error().ToString();
    ASSERT_EQ(runtimeNull->length(), 1u);
    EXPECT_TRUE(runtimeNull->GetBool("constructed"));
    EXPECT_TRUE(runtimeNull->GetBool("converted"));

    EXPECT_FALSE(connection->Query("RETURN " + constructor + "('');"));
    EXPECT_FALSE(connection->Query("RETURN CAST('', '" + constructor + "');"));
    EXPECT_FALSE(connection->Query("MATCH (event:Event) RETURN " + constructor +
                                   "(event.raw);"));
    EXPECT_FALSE(connection->Query(
        "MATCH (event:Event) RETURN CAST(event.raw, '" + constructor + "');"));
  }
}

TEST(ExecutionSlotCoreTest, FoldsDatetimeArithmeticInMilliseconds) {
  NeugDB db;
  ASSERT_TRUE(db.Open(NeugDBConfig(":memory:", 1)));
  auto connection = db.Connect();
  ASSERT_TRUE(connection->Query(
      "CREATE NODE TABLE Event(id INT64 PRIMARY KEY, at DATETIME);"));
  ASSERT_TRUE(connection->Query(
      "CREATE (:Event {id: 1, at: DATETIME('2024-01-31 23:59:59.123')});"));
  auto result = connection->Query(
      "MATCH (event:Event) RETURN "
      "DATETIME('2024-01-31 23:59:59.123') + CAST('1 second', 'INTERVAL') AS "
      "folded, "
      "event.at + CAST('1 second', 'INTERVAL') AS runtime, "
      "CAST('1 second', 'INTERVAL') + DATETIME('2024-01-31 23:59:59.123') AS "
      "reverse, "
      "DATETIME('2024-01-31 23:59:59.123') - CAST('1 second', 'INTERVAL') AS "
      "back, "
      "CAST(DATETIME('2024-02-01 00:00:00.123') - "
      "DATETIME('2024-01-31 23:59:59.123'), 'INT64') AS delta, "
      "DATETIME('2024-01-31 23:59:59.123') + CAST('1 month', 'INTERVAL') AS "
      "month, "
      "event.at + CAST('1 month', 'INTERVAL') AS runtime_month, "
      "DATETIME('1969-12-31 12:00:00') + CAST('1 month', 'INTERVAL') AS "
      "before_epoch;");
  ASSERT_TRUE(result) << result.error().ToString();
  EXPECT_EQ(result->GetInt64("folded"),
            DateTime("2024-02-01 00:00:00.123").milli_second);
  EXPECT_EQ(result->GetInt64("folded"), result->GetInt64("runtime"));
  EXPECT_EQ(result->GetInt64("folded"), result->GetInt64("reverse"));
  EXPECT_EQ(result->GetInt64("back"),
            DateTime("2024-01-31 23:59:58.123").milli_second);
  EXPECT_EQ(result->GetInt64("delta"), 1000);
  EXPECT_EQ(result->GetInt64("month"),
            DateTime("2024-02-29 23:59:59.123").milli_second);
  EXPECT_EQ(result->GetInt64("month"), result->GetInt64("runtime_month"));
  EXPECT_EQ(result->GetInt64("before_epoch"),
            DateTime("1970-01-31 12:00:00").milli_second);
}

TEST(ExecutionSlotCoreTest, SharesDatetimeParsingAcrossEvaluationPaths) {
  NeugDB db;
  ASSERT_TRUE(db.Open(NeugDBConfig(":memory:", 1)));
  auto connection = db.Connect();
  ASSERT_TRUE(connection->Query(
      "CREATE NODE TABLE Event(id INT64 PRIMARY KEY, raw STRING, "
      "at DATETIME DEFAULT DATETIME('2024-01-01 08:00:00+08:00'));"));
  ASSERT_TRUE(connection->Query(
      "CREATE (:Event {id: 1, raw: '2024-01-01 08:00:00+08:00'});"));
  auto result = connection->Query(
      "MATCH (event:Event) RETURN event.at AS stored, DATETIME(event.raw) AS "
      "runtime, "
      "DATETIME('2024-01-01 08:00:00+08:00') AS folded, "
      "CAST(event.raw, 'DATETIME') AS runtime_cast, "
      "CAST('2024-01-01 08:00:00+08:00', 'DATETIME') AS folded_cast;");
  ASSERT_TRUE(result) << result.error().ToString();
  for (const auto* name :
       {"stored", "runtime", "folded", "runtime_cast", "folded_cast"}) {
    EXPECT_EQ(result->GetInt64(name),
              DateTime("2024-01-01 00:00:00").milli_second);
  }
  EXPECT_FALSE(
      connection->Query("RETURN DATETIME('2024-01-01 08:00:00junk');"));
  EXPECT_FALSE(
      connection->Query("RETURN CAST('2024-01-01 08:00:00junk', 'DATETIME');"));
  ASSERT_TRUE(connection->Query(
      "MATCH (event:Event) SET event.raw = '2024-01-01 08:00:00junk';"));
  EXPECT_FALSE(
      connection->Query("MATCH (event:Event) RETURN DATETIME(event.raw);"));
  EXPECT_FALSE(connection->Query(
      "MATCH (event:Event) RETURN CAST(event.raw, 'DATETIME');"));
  EXPECT_FALSE(connection->Query(
      "CREATE NODE TABLE Invalid(id INT64 PRIMARY KEY, "
      "at DATETIME DEFAULT DATETIME('2024-01-01 08:00:00junk'));"));
}

TEST(ExecutionSlotCoreTest, PreservesIntervalColonTimesAndRejectsEmptyInput) {
  NeugDB db;
  ASSERT_TRUE(db.Open(NeugDBConfig(":memory:", 1)));
  auto connection = db.Connect();
  ASSERT_TRUE(connection->Query(
      "CREATE NODE TABLE Event(id INT64 PRIMARY KEY, raw STRING);"));
  ASSERT_TRUE(connection->Query("CREATE (:Event {id: 1, raw: '12:34:56'});"));
  auto result = connection->Query(
      "MATCH (event:Event) RETURN CAST(CAST('12:34:56', 'INTERVAL'), 'INT64') "
      "AS folded, "
      "CAST(CAST(event.raw, 'INTERVAL'), 'INT64') AS runtime;");
  ASSERT_TRUE(result) << result.error().ToString();
  EXPECT_EQ(result->GetInt64("folded"), 45296000);
  EXPECT_EQ(result->GetInt64("runtime"), 45296000);
  EXPECT_FALSE(connection->Query("RETURN CAST('', 'INTERVAL');"));
  EXPECT_FALSE(connection->Query("RETURN INTERVAL('');"));
  ASSERT_TRUE(connection->Query("MATCH (event:Event) SET event.raw = '';"));
  EXPECT_FALSE(connection->Query(
      "MATCH (event:Event) RETURN CAST(event.raw, 'INTERVAL');"));
}

TEST(ExecutionSlotCoreTest, RejectsNegativeIntegerLiteralOverflow) {
  NeugDB db;
  ASSERT_TRUE(db.Open(NeugDBConfig(":memory:", 1)));
  auto connection = db.Connect();
  auto minimum = connection->Query("RETURN -9223372036854775808 AS minimum;");
  ASSERT_TRUE(minimum) << minimum.error().ToString();
  EXPECT_EQ(minimum->GetInt64("minimum"), INT64_MIN);

  for (const auto& query : {
           "RETURN -9223372036854775809;",
           "RETURN -18446744073709551615;",
           "RETURN CAST(CAST(-9223372036854775809, 'FLOAT'), 'INT64');",
           "RETURN CAST(CAST(-9223372036854775809, 'DOUBLE'), 'INT64');",
       }) {
    SCOPED_TRACE(query);
    auto result = connection->Query(query);
    ASSERT_FALSE(result);
    EXPECT_NE(result.error().ToString().find("Integer literal out of range: -"),
              std::string::npos);
  }
}

TEST(ExecutionSlotCoreTest, FoldsNestedCastsWithInt64Children) {
  NeugDB db;
  ASSERT_TRUE(db.Open(NeugDBConfig(":memory:", 1)));
  auto connection = db.Connect();
  auto result = connection->Query(
      "RETURN CAST(CAST([1, 2, 3], 'INT32[3]'), 'INT64[]'), "
      "CAST(['1', '2', '3'], 'INT64[3]');");
  ASSERT_TRUE(result) << result.error().ToString();
  const auto& response = result->response();
  ASSERT_EQ(response.row_count(), 1);
  ASSERT_EQ(response.arrays_size(), 2);
  for (const auto& column : response.arrays()) {
    ASSERT_TRUE(column.has_list_array());
    const auto& values = column.list_array().elements().int64_array().values();
    ASSERT_EQ(values.size(), 3);
    EXPECT_EQ(values[0], 1);
    EXPECT_EQ(values[1], 2);
    EXPECT_EQ(values[2], 3);
  }
}

TEST(ExecutionSlotCoreTest, ExecutesWithoutServerRuntime) {
  const auto db_dir =
      std::filesystem::temp_directory_path() /
      ("neug_core_execution_slot_test_" + std::to_string(::getpid()));
  std::filesystem::remove_all(db_dir);

  NeugDBConfig config(db_dir.string(), 1);
  config.checkpoint_on_close = false;
  config.memory_level = MemoryLevel::kInMemory;

  NeugDB db;
  ASSERT_TRUE(db.Open(config));
  auto connection = db.Connect();
  auto create_table = connection->Query(
      "CREATE NODE TABLE person(id INT64, PRIMARY KEY(id));", "schema");
  ASSERT_TRUE(create_table) << create_table.error().ToString();

  auto result = connection->Query("MATCH (n:person) RETURN count(n);", "read");
  ASSERT_TRUE(result) << result.error().ToString();

  std::atomic<bool> resumed_on_another_thread{false};
  std::thread resumed_worker([&]() {
    resumed_on_another_thread.store(
        connection->Query("MATCH (n:person) RETURN count(n);", "read")
            .has_value());
  });
  resumed_worker.join();
  EXPECT_TRUE(resumed_on_another_thread.load());

  db.Close();
  std::filesystem::remove_all(db_dir);
}

TEST(ExecutionSlotCoreTest, WalCreationFailureRollsBackAndAllowsRetry) {
  NeugDBConfig config(":memory:", 1);
  config.checkpoint_on_close = false;
  NeugDB db;
  ASSERT_TRUE(db.Open(config));
  auto connection = db.Connect();
  const std::filesystem::path wal_dir = db.graph().checkpoint().wal_dir();
  ASSERT_TRUE(std::filesystem::is_empty(wal_dir));
  ASSERT_TRUE(std::filesystem::remove(wal_dir));

  const std::string query =
      "CREATE NODE TABLE person(id INT64, PRIMARY KEY(id));";
  auto failed = connection->Query(query);
  ASSERT_FALSE(failed);
  EXPECT_NE(failed.error().ToString().find(
                "WAL append failed before writing AP commit"),
            std::string::npos);
  EXPECT_FALSE(db.schema().is_vertex_label_valid("person"));
  EXPECT_FALSE(std::filesystem::exists(wal_dir));

  ASSERT_TRUE(std::filesystem::create_directory(wal_dir));
  ASSERT_TRUE(file_utils::fsync_directory(wal_dir.parent_path().string()));
  auto retry = connection->Query(query);
  ASSERT_TRUE(retry) << retry.error().ToString();
  EXPECT_TRUE(db.schema().is_vertex_label_valid("person"));
  EXPECT_FALSE(std::filesystem::is_empty(wal_dir));
}

TEST(NeugDBLifecycleTest, SupportsRepeatedCloseAndReopen) {
  const auto db_dir =
      std::filesystem::temp_directory_path() /
      ("neug_reopen_lifecycle_test_" + std::to_string(::getpid()));
  std::filesystem::remove_all(db_dir);

  NeugDBConfig config(db_dir.string(), 1);
  config.checkpoint_on_close = false;

  NeugDB db;
  ASSERT_TRUE(db.Open(config));
  EXPECT_THROW(db.Open(config), exception::RuntimeError);
  db.Close();
  EXPECT_NO_THROW(db.Close());
  ASSERT_TRUE(db.Open(config));
  db.Close();

  std::filesystem::remove_all(db_dir);
}

TEST(NeugDBLifecycleTest, FailedOpenCanBeRetried) {
  const auto db_dir =
      std::filesystem::temp_directory_path() /
      ("neug_failed_open_retry_test_" + std::to_string(::getpid()));
  std::filesystem::remove_all(db_dir);

  NeugDBConfig invalid_config(db_dir.string(), 1);
  invalid_config.checkpoint_on_close = false;
  invalid_config.planner_kind = "invalid";

  NeugDB db;
  EXPECT_THROW(db.Open(invalid_config), exception::InvalidArgumentException);

  auto valid_config = invalid_config;
  valid_config.planner_kind = "gopt";
  ASSERT_TRUE(db.Open(valid_config));
  db.Close();

  std::filesystem::remove_all(db_dir);
}

TEST(NeugDBLifecycleTest, FailedInMemoryOpenRemovesWorkspaceImmediately) {
  NeugDBConfig invalid_config(":memory:", 1);
  invalid_config.checkpoint_on_close = false;
  invalid_config.planner_kind = "invalid";

  NeugDB db;
  for (int attempt = 0; attempt < 2; ++attempt) {
    EXPECT_THROW(db.Open(invalid_config), exception::InvalidArgumentException);
    EXPECT_FALSE(std::filesystem::exists(db.config().data_dir));
  }

  NeugDBConfig valid_config(":memory:", 1);
  valid_config.checkpoint_on_close = false;
  ASSERT_TRUE(db.Open(valid_config));
  EXPECT_TRUE(std::filesystem::is_directory(db.config().data_dir));
  db.Close();
}

TEST(NeugDBLifecycleTest, InMemoryWorkspaceIsRemovedOnClose) {
  NeugDBConfig config(":memory:", 1);
  config.checkpoint_on_close = false;

  NeugDB db;
  for (int attempt = 0; attempt < 2; ++attempt) {
    ASSERT_TRUE(db.Open(config));
    const auto workspace = std::filesystem::path(db.config().data_dir);
    ASSERT_TRUE(std::filesystem::is_directory(workspace));
    db.Close();
    EXPECT_FALSE(std::filesystem::exists(workspace));
  }
}

TEST(NeugDBLifecycleTest,
     InvalidPersistentOpenAfterMemoryClosePreservesDirectory) {
  NeugDBConfig memory_config(":memory:", 1);
  memory_config.checkpoint_on_close = false;

  NeugDB db;
  ASSERT_TRUE(db.Open(memory_config));
  db.Close();

  const auto persistent_workspace =
      std::filesystem::temp_directory_path() /
      ("neug_invalid_open_after_memory_test_" + std::to_string(::getpid()));
  std::filesystem::remove_all(persistent_workspace);
  std::filesystem::create_directories(persistent_workspace);

  NeugDBConfig invalid_config(persistent_workspace.string(), -1);
  EXPECT_THROW(db.Open(invalid_config), exception::InvalidArgumentException);
  EXPECT_TRUE(std::filesystem::is_directory(persistent_workspace));

  std::filesystem::remove_all(persistent_workspace);
}

TEST(NeugDBLifecycleTest, ClosedInMemoryPathCanBeReusedByAnotherDatabase) {
  std::filesystem::path workspace;
  NeugDB reopened_db;
  {
    NeugDBConfig memory_config(":memory:", 1);
    memory_config.checkpoint_on_close = false;

    NeugDB memory_db;
    ASSERT_TRUE(memory_db.Open(memory_config));
    workspace = memory_db.config().data_dir;
    memory_db.Close();
    ASSERT_FALSE(std::filesystem::exists(workspace));

    NeugDBConfig reopened_config(workspace.string(), 1);
    reopened_config.checkpoint_on_close = false;
    ASSERT_TRUE(reopened_db.Open(reopened_config));
    ASSERT_TRUE(std::filesystem::is_directory(workspace));
  }

  EXPECT_TRUE(std::filesystem::is_directory(workspace));
  reopened_db.Close();
  std::filesystem::remove_all(workspace);
}

TEST(NeugDBLifecycleTest, ConcurrentInMemoryDatabasesUseDistinctWorkspaces) {
  NeugDBConfig config(":memory:", 1);
  config.checkpoint_on_close = false;

  NeugDB first_db;
  NeugDB second_db;
  ASSERT_TRUE(first_db.Open(config));
  ASSERT_TRUE(second_db.Open(config));

  const auto first_workspace =
      std::filesystem::path(first_db.config().data_dir);
  const auto second_workspace =
      std::filesystem::path(second_db.config().data_dir);
  EXPECT_NE(first_workspace, second_workspace);
  EXPECT_TRUE(std::filesystem::is_directory(first_workspace));
  EXPECT_TRUE(std::filesystem::is_directory(second_workspace));

  first_db.Close();
  EXPECT_FALSE(std::filesystem::exists(first_workspace));
  EXPECT_TRUE(std::filesystem::is_directory(second_workspace));

  second_db.Close();
  EXPECT_FALSE(std::filesystem::exists(second_workspace));
}

}  // namespace test
}  // namespace neug
