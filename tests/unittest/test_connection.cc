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
#include <signal.h>
#include <sys/wait.h>
#include <unistd.h>

#include <poll.h>
#endif

#include <atomic>
#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <string>
#include <thread>
#include <vector>

#include <gtest/gtest.h>

#include "../storage/test_index_common.h"
#include "neug/compiler/extension/extension_api.h"
#include "neug/compiler/extension/extension_manager.h"
#include "neug/compiler/function/neug_call_function.h"
#include "neug/compiler/function/neug_scalar_function.h"
#include "neug/compiler/main/metadata_registry.h"
#include "neug/compiler/planner/graph_planner.h"
#include "neug/main/connection.h"
#include "neug/main/file_lock.h"
#include "neug/main/neug_db.h"
#include "neug/storages/graph/graph_interface.h"
#include "neug/storages/index/storage_index_manager.h"
#include "neug/storages/module/module_factory.h"
#include "neug/transaction/wal/local_wal_parser.h"
#include "neug/utils/exception/exception.h"
#include "unittest/utils.h"

namespace neug {

namespace test {
namespace {

class PrepareForServingTestFunction : public function::NeugCallFunction {
 public:
  PrepareForServingTestFunction()
      : NeugCallFunction(
            "PREPARE_FOR_SERVING_TEST_EXTENSION", function::call_input_types{},
            {{"name", ::neug::DataType(::neug::DataTypeId::kVarchar)}}) {}
};

struct PrepareForServingTestFunctionSet {
  static constexpr const char* name = "PREPARE_FOR_SERVING_TEST_EXTENSION";
  static function::function_set getFunctionSet() {
    function::function_set function_set;
    function_set.emplace_back(
        std::make_unique<PrepareForServingTestFunction>());
    return function_set;
  }
};

template <int Version>
void RegisterDatabaseProbe(NeugDB& db) {
  auto scope = db.extension_manager().EnterScope();
  extension::ExtensionAPI::registerExtension(
      {"db_probe", std::to_string(Version)});
  function::function_set overloads;
  overloads.emplace_back(std::make_unique<function::NeugScalarFunction>(
      "db_probe", std::vector<DataTypeId>{DataTypeId::kInt64},
      DataTypeId::kInt64, [](const std::vector<Value>&) {
        // Test both the bound implementation and the callback's runtime lookup.
        auto info = extension::ExtensionAPI::getLoadedExtensionsSnapshot();
        return Value::INT64(
            info.at("db_probe").description == std::to_string(Version) ? Version
                                                                       : -1);
      }));
  main::MetadataRegistry::getCatalog()->addFunctionWithSignature(
      catalog::CatalogEntryType::SCALAR_FUNCTION_ENTRY, "db_probe",
      std::move(overloads));
}

bool HasPrepareForServingTestFunction() {
  return main::MetadataRegistry::getCatalog()->containsFunction(
      PrepareForServingTestFunctionSet::name, false);
}

}  // namespace

TEST(DatabaseExtensions, IdenticalQueriesStayWithTheirDatabase) {
  NeugDB first;
  ASSERT_TRUE(first.Open(NeugDBConfig(":memory:", 1)));
  auto a = first.Connect();
  load_modern_graph(a);
  RegisterDatabaseProbe<1>(first);
  auto check = [](auto& conn, int limit, int expected) {
    auto result =
        conn->Query("MATCH (n:person) RETURN db_probe(n.id) AS v LIMIT " +
                    std::to_string(limit));
    ASSERT_TRUE(result) << result.error().ToString();
    EXPECT_EQ(result->GetInt64("v"), expected);
  };
  check(a, 1, 1);
  {
    NeugDB second;
    ASSERT_TRUE(second.Open(NeugDBConfig(":memory:", 1)));
    auto b = second.Connect();
    load_modern_graph(b);
    RegisterDatabaseProbe<2>(second);
    check(b, 1, 2);
    check(a, 1, 1);  // Cached pipeline.
    check(a, 2, 1);  // Fresh compilation while the second database is open.
    check(b, 2, 2);
    b->Close();
    second.Close();
  }
  check(a, 1, 1);
  check(a, 3, 1);
  a->Close();
}

TEST(DatabaseExtensions, RetainedPlannerKeepsOriginalRegistryAcrossReopen) {
  NeugDB db;
  NeugDBConfig config(":memory:", 1);
  config.auto_load_extension = false;
  ASSERT_TRUE(db.Open(config));
  RegisterDatabaseProbe<1>(db);
  auto retained = db.GetPlanner();
  db.Close();
  ASSERT_TRUE(db.Open(config));
  auto conn = db.Connect();
  ASSERT_TRUE(
      conn->Query("CREATE NODE TABLE person(id INT64, PRIMARY KEY(id));"));
  conn->Close();

  auto scope = db.extension_manager().EnterScope();
  auto* current = main::MetadataRegistry::getMetadata();
  EXPECT_EQ(
      extension::ExtensionAPI::getLoadedExtensionsSnapshot().count("db_probe"),
      0u);
  // Both planners see the same live graph. Only the retained one should
  // resolve the function registered before Close().
  SnapshotGuard snapshot(db.graph_snapshot_store());
  GraphStats stats(snapshot.get().view(), snapshot.get().planning_generation());
  const std::string query = "MATCH (n:person) RETURN db_probe(n.id) AS v;";
  auto plan = retained->compilePlan(query, stats);
  ASSERT_TRUE(plan) << plan.error().ToString();
  EXPECT_EQ(main::MetadataRegistry::getMetadata(), current);
  EXPECT_FALSE(db.GetPlanner()->compilePlan(query, stats));
  EXPECT_EQ(main::MetadataRegistry::getMetadata(), current);
}

TEST(DatabaseExtensions, LoadedExtensionSnapshotSurvivesScopeAndRegistration) {
  using extension::ExtensionAPI;
  auto snapshot = [] {
    main::MetadataManager owner;
    ExtensionScope scope(owner);
    ExtensionAPI::registerExtension({"first", "before"});
    auto result = ExtensionAPI::getLoadedExtensionsSnapshot();
    ExtensionAPI::registerExtension({"first", "after"});
    EXPECT_EQ(
        ExtensionAPI::getLoadedExtensionsSnapshot().at("first").description,
        "after");
    return result;
  }();
  EXPECT_EQ(snapshot.at("first").description, "before");
}

TEST(DatabaseExtensions, NestedScopesRestoreModuleFactories) {
  struct OuterIndex : ExampleIndex {};
  struct InnerIndex : ExampleIndex {};
  NeugDB outer, inner;
  ASSERT_TRUE(outer.Open(NeugDBConfig(":memory:", 1)));
  ASSERT_TRUE(inner.Open(NeugDBConfig(":memory:", 1)));
  auto scope = outer.extension_manager().EnterScope();
  auto* original = main::MetadataRegistry::getMetadata();
  ASSERT_TRUE(ModuleFactory::instance().Register(
      "same_name", [] { return std::make_unique<OuterIndex>(); }));
  {
    auto nested = inner.extension_manager().EnterScope();
    EXPECT_EQ(ModuleFactory::instance().Create("same_name"), nullptr);
    ASSERT_TRUE(ModuleFactory::instance().Register(
        "same_name", [] { return std::make_unique<InnerIndex>(); }));
    auto index = ModuleFactory::instance().Create("same_name");
    EXPECT_NE(dynamic_cast<InnerIndex*>(index.get()), nullptr);
    EXPECT_NE(main::MetadataRegistry::getMetadata(), original);
  }
  auto index = ModuleFactory::instance().Create("same_name");
  EXPECT_NE(dynamic_cast<OuterIndex*>(index.get()), nullptr);
  EXPECT_EQ(main::MetadataRegistry::getMetadata(), original);
}

class ConnectionTest : public ::testing::Test {
 protected:
  static constexpr const char* DB_DIR = "/tmp/connection_test";

  static void SetUpTestSuite() {
    ModuleFactory::instance().Register(
        kExampleIndexType, [] { return std::make_unique<ExampleIndex>(); });
  }

  void SetUp() override {
    if (std::filesystem::exists(DB_DIR)) {
      std::filesystem::remove_all(DB_DIR);
    }
    std::filesystem::create_directories(DB_DIR);

    std::unique_ptr<neug::NeugDB> db_ = std::make_unique<neug::NeugDB>();
    neug::NeugDBConfig config;
    config.data_dir = DB_DIR;
    config.checkpoint_on_close = true;
    db_->Open(config);
    auto conn = db_->Connect();

    load_modern_graph(conn);
    LOG(INFO) << "[Setup] Modern graph loaded.";
    conn->Close();
    db_->Close();
    db_.reset();
  }
  void TearDown() override {
    if (std::filesystem::exists(DB_DIR)) {
      std::filesystem::remove_all(DB_DIR);
    }
  }

  void InitParameterizedQueryData(std::shared_ptr<Connection> conn) {
    EXPECT_TRUE(conn->Query(
        "CREATE NODE TABLE PERSON2 (id INT64, id2 INT64, name STRING, "
        "emails STRING, PRIMARY KEY(id));"));
    EXPECT_TRUE(
        conn->Query("CREATE REL TABLE atomic_knows(FROM PERSON2 TO PERSON2, "
                    "since INT64);"));

    EXPECT_TRUE(
        conn->Query("CREATE (u: PERSON2 { id: 1, id2: 1, name: 'Alice', "
                    "emails: 'alice@example.com' });"));
    EXPECT_TRUE(
        conn->Query("CREATE (u: PERSON2 { id: 2, id2: 1, name: 'Bob', "
                    "emails: 'bob@example.com;bobby@hotmail.com' });"));
  }
};

TEST_F(ConnectionTest, TestReadWriteConnection) {
  NeugDB db;
  NeugDBConfig config;
  config.data_dir = DB_DIR;
  config.mode = DBMode::READ_WRITE;
  db.Open(config);

  auto conn1 = db.Connect();
  EXPECT_NE(conn1, nullptr);

  EXPECT_THROW({ auto conn2 = db.Connect(); },
               neug::exception::TxStateConflictException);
}

TEST_F(ConnectionTest, RepeatedCloseDoesNotWarn) {
  NeugDB db;
  NeugDBConfig config;
  config.data_dir = DB_DIR;
  db.Open(config);
  auto conn = db.Connect();

  ::testing::internal::CaptureStderr();
  conn->Close();
  conn->Close();
  const std::string logs = ::testing::internal::GetCapturedStderr();

  EXPECT_EQ(logs.find("Connection is already closed."), std::string::npos)
      << logs;
}

TEST_F(ConnectionTest, ExplicitReadWriteTransactionCommitsAcrossQueries) {
  NeugDB db;
  NeugDBConfig config;
  config.data_dir = DB_DIR;
  config.mode = DBMode::READ_WRITE;
  db.Open(config);

  auto conn = db.Connect();
  const std::string read_your_writes_query =
      "MATCH (n:person {id: 100001, age: 43}) RETURN n.name;";
  auto before_transaction = conn->Query(read_your_writes_query, "read");
  ASSERT_TRUE(before_transaction) << before_transaction.error().ToString();
  EXPECT_EQ(before_transaction.value().response().row_count(), 0);

  ASSERT_TRUE(conn->BeginTransaction(TransactionMode::kReadWrite).ok());
  EXPECT_TRUE(conn->HasActiveTransaction());
  EXPECT_FALSE(conn->BeginTransaction(TransactionMode::kReadOnly).ok());
  ASSERT_TRUE(conn->Query(
      "CREATE (:person {id: 100001, name: 'explicit-commit', age: 42});"));
  ASSERT_TRUE(
      conn->Query("MATCH (n:person {id: 100001}) SET n.age = 43;", "update"));
  ASSERT_TRUE(conn->Query(
      "CREATE (:person {id: 100003, name: 'explicit-delete', age: 44});"));
  ASSERT_TRUE(conn->Query("MATCH (n:person {id: 100003}) DELETE n;", "update"));

  auto in_transaction = conn->Query(read_your_writes_query, "read");
  ASSERT_TRUE(in_transaction) << in_transaction.error().ToString();
  EXPECT_EQ(in_transaction.value().response().row_count(), 1);
  auto deleted_in_transaction =
      conn->Query("MATCH (n:person {id: 100003}) RETURN n.name;", "read");
  ASSERT_TRUE(deleted_in_transaction)
      << deleted_in_transaction.error().ToString();
  EXPECT_EQ(deleted_in_transaction.value().response().row_count(), 0);

  ASSERT_TRUE(conn->Commit().ok());
  EXPECT_FALSE(conn->HasActiveTransaction());
  EXPECT_FALSE(conn->Commit().ok());
  auto committed = conn->Query(
      "MATCH (n:person {id: 100001, age: 43}) RETURN n.name;", "read");
  ASSERT_TRUE(committed) << committed.error().ToString();
  EXPECT_EQ(committed.value().response().row_count(), 1);
  auto deleted_after_commit =
      conn->Query("MATCH (n:person {id: 100003}) RETURN n.name;", "read");
  ASSERT_TRUE(deleted_after_commit) << deleted_after_commit.error().ToString();
  EXPECT_EQ(deleted_after_commit.value().response().row_count(), 0);
  EXPECT_EQ(in_transaction.value().response().row_count(), 1)
      << "QueryResult must remain usable after Commit().";

  ASSERT_TRUE(conn->BeginTransaction(TransactionMode::kReadWrite).ok());
  ASSERT_TRUE(conn->Query(
      "CREATE (:person {id: 100005, name: 'close-rollback', age: 46});"));
  conn->Close();
  auto reopened_connection = db.Connect();
  auto closed_rollback = reopened_connection->Query(
      "MATCH (n:person {id: 100005}) RETURN n.name;", "read");
  ASSERT_TRUE(closed_rollback) << closed_rollback.error().ToString();
  EXPECT_EQ(closed_rollback.value().response().row_count(), 0);
}

TEST_F(ConnectionTest, ExplicitReadWriteTransactionReplaysSingleWalCommit) {
  NeugDBConfig config;
  config.data_dir = DB_DIR;
  config.mode = DBMode::READ_WRITE;
  config.checkpoint_on_close = false;

  std::string wal_dir;
  size_t update_wal_count_before = 0;
  {
    NeugDB db;
    ASSERT_TRUE(db.Open(config));
    wal_dir = db.graph().checkpoint().wal_dir();
    {
      LocalWalParser parser_before(wal_dir);
      update_wal_count_before = parser_before.get_update_wals().size();
    }

    auto conn = db.Connect();
    ASSERT_TRUE(conn->BeginTransaction(TransactionMode::kReadWrite).ok());
    ASSERT_TRUE(conn->Query(
        "CREATE (:person {id: 100006, name: 'wal-replay', age: 47});"));
    ASSERT_TRUE(
        conn->Query("MATCH (n:person {id: 1}) SET n.age = 501;", "update"));
    ASSERT_TRUE(conn->Commit().ok());
    db.Close();
  }

  LocalWalParser parser_after(wal_dir);
  EXPECT_EQ(parser_after.get_update_wals().size(), update_wal_count_before + 1)
      << "One explicit transaction must append exactly one update WAL unit.";

  {
    NeugDB db;
    ASSERT_TRUE(db.Open(config));
    auto conn = db.Connect();
    auto replayed =
        conn->Query("MATCH (n:person {id: 100006}) RETURN n.name;", "read");
    ASSERT_TRUE(replayed) << replayed.error().ToString();
    EXPECT_EQ(replayed.value().response().row_count(), 1);

    auto updated = conn->Query(
        "MATCH (n:person {id: 1, age: 501}) RETURN n.name;", "read");
    ASSERT_TRUE(updated) << updated.error().ToString();
    EXPECT_EQ(updated.value().response().row_count(), 1);
  }
}

TEST_F(ConnectionTest, ExplicitTransactionFailureRequiresRollback) {
  NeugDB db;
  NeugDBConfig config;
  config.data_dir = DB_DIR;
  config.mode = DBMode::READ_WRITE;
  db.Open(config);

  auto conn = db.Connect();
  ASSERT_TRUE(conn->BeginTransaction(TransactionMode::kReadWrite).ok());
  ASSERT_TRUE(conn->Query(
      "CREATE (:person {id: 100002, name: 'explicit-abort', age: 43});"));

  auto failed = conn->Query("MATCH (n:missing) RETURN n;", "read");
  ASSERT_FALSE(failed);
  EXPECT_TRUE(conn->HasActiveTransaction());
  EXPECT_FALSE(conn->Query("MATCH (n:person) RETURN count(n);", "read"));
  EXPECT_FALSE(conn->Commit());

  ASSERT_TRUE(conn->Rollback().ok());
  EXPECT_FALSE(conn->HasActiveTransaction());
  auto rolled_back =
      conn->Query("MATCH (n:person {id: 100002}) RETURN n.name;", "read");
  ASSERT_TRUE(rolled_back) << rolled_back.error().ToString();
  EXPECT_EQ(rolled_back.value().response().row_count(), 0);

  ASSERT_TRUE(conn->BeginTransaction(TransactionMode::kReadWrite).ok());
  EXPECT_THROW(
      {
        static_cast<void>(
            conn->Query("MATCH (n:person) RETURN count(n);", "invalid"));
      },
      neug::exception::InvalidArgumentException);
  EXPECT_TRUE(conn->HasActiveTransaction());
  EXPECT_EQ(conn->Commit().error_code(), StatusCode::ERR_TX_STATE_CONFLICT);
  ASSERT_TRUE(conn->Rollback().ok());
}

TEST_F(ConnectionTest, ExplicitTransactionCoversTerminalStateTransitions) {
  NeugDB db;
  NeugDBConfig config;
  config.data_dir = DB_DIR;
  config.mode = DBMode::READ_WRITE;
  ASSERT_TRUE(db.Open(config));

  auto conn = db.Connect();
  auto idle_commit = conn->Commit();
  EXPECT_EQ(idle_commit.error_code(), StatusCode::ERR_TX_STATE_CONFLICT);
  auto idle_rollback = conn->Rollback();
  EXPECT_EQ(idle_rollback.error_code(), StatusCode::ERR_TX_STATE_CONFLICT);

  ASSERT_TRUE(conn->BeginTransaction(TransactionMode::kReadOnly).ok());
  ASSERT_TRUE(conn->Query("MATCH (n:person) RETURN count(n);", "read"));
  ASSERT_TRUE(conn->Commit().ok());
  EXPECT_FALSE(conn->HasActiveTransaction());

  ASSERT_TRUE(conn->BeginTransaction(TransactionMode::kReadWrite).ok());
  ASSERT_TRUE(conn->Commit().ok()) << "Empty read-write commits release the "
                                   << "exclusive owner.";
  EXPECT_FALSE(conn->HasActiveTransaction());

  ASSERT_TRUE(conn->BeginTransaction(TransactionMode::kReadWrite).ok());
  ASSERT_FALSE(conn->Query("MATCH (n:missing) RETURN n;", "read"));
  EXPECT_TRUE(conn->HasActiveTransaction());
  EXPECT_THROW({ static_cast<void>(conn->GetSchema()); },
               neug::exception::TxStateConflictException);
  EXPECT_EQ(conn->BeginTransaction(TransactionMode::kReadOnly).error_code(),
            StatusCode::ERR_TX_STATE_CONFLICT);
  EXPECT_EQ(conn->Commit().error_code(), StatusCode::ERR_TX_STATE_CONFLICT);

  conn->Close();
  EXPECT_FALSE(conn->HasActiveTransaction());
  auto reopened = db.Connect();
  ASSERT_TRUE(reopened->Query("MATCH (n:person) RETURN count(n);", "read"));
}

TEST_F(ConnectionTest, ExplicitTransactionRestrictsReadOnlyAndPrivateSchema) {
  NeugDB db;
  NeugDBConfig config;
  config.data_dir = DB_DIR;
  config.mode = DBMode::READ_WRITE;
  db.Open(config);

  auto conn = db.Connect();
  ASSERT_TRUE(conn->BeginTransaction(TransactionMode::kReadOnly).ok());
  const auto read_only_schema = conn->GetSchema();
  ASSERT_FALSE(read_only_schema.empty());
  ASSERT_TRUE(conn->Query("MATCH (n:person) RETURN count(n);", "read"));
  ASSERT_TRUE(conn->Query("/* SET */ MATCH (n:person) RETURN count(n);"))
      << "A comment must not make an inferred read query transaction-fatal.";
  auto write_in_read_only =
      conn->Query("CREATE (:person {id: 100004, name: 'read-only', age: 45});");
  ASSERT_FALSE(write_in_read_only);
  EXPECT_EQ(write_in_read_only.error().error_code(),
            StatusCode::ERR_TX_STATE_CONFLICT);
  ASSERT_TRUE(conn->Rollback().ok());

  ASSERT_TRUE(conn->BeginTransaction(TransactionMode::kReadOnly).ok());
  auto explicit_write_mode =
      conn->Query("MATCH (n:person) RETURN count(n);", "update");
  ASSERT_FALSE(explicit_write_mode);
  EXPECT_EQ(explicit_write_mode.error().error_code(),
            StatusCode::ERR_TX_STATE_CONFLICT);
  EXPECT_EQ(conn->Commit().error_code(), StatusCode::ERR_TX_STATE_CONFLICT);
  ASSERT_TRUE(conn->Rollback().ok());

  ASSERT_TRUE(conn->BeginTransaction(TransactionMode::kReadOnly).ok());
  auto procedure_in_read_only = conn->Query(
      "CALL project_graph('explicit_txn', ['person'], "
      "{'[person, knows, person]': ''});",
      "read");
  ASSERT_FALSE(procedure_in_read_only);
  EXPECT_EQ(procedure_in_read_only.error().error_code(),
            StatusCode::ERR_NOT_SUPPORTED);
  EXPECT_NE(procedure_in_read_only.error().ToString().find("Procedure calls"),
            std::string::npos);
  ASSERT_TRUE(conn->Rollback().ok());

  ASSERT_TRUE(conn->BeginTransaction(TransactionMode::kReadWrite).ok());
  ASSERT_TRUE(conn->Query(
      "CREATE NODE TABLE W5TxNode (id INT64, PRIMARY KEY(id));", "schema"));
  EXPECT_NE(conn->GetSchema().find("W5TxNode"), std::string::npos);
  ASSERT_TRUE(conn->Query("MATCH (n:W5TxNode) RETURN count(n);", "read"));
  ASSERT_TRUE(conn->Rollback().ok());
  EXPECT_EQ(conn->GetSchema().find("W5TxNode"), std::string::npos);
  auto cached_private_plan =
      conn->Query("MATCH (n:W5TxNode) RETURN count(n);", "read");
  EXPECT_FALSE(cached_private_plan)
      << "A private-schema plan must not leak into the shared query cache.";

  ASSERT_TRUE(conn->BeginTransaction(TransactionMode::kReadWrite).ok());
  ASSERT_TRUE(conn->Query(
      "CREATE NODE TABLE W5CommittedNode (id INT64, PRIMARY KEY(id));",
      "schema"));
  ASSERT_TRUE(
      conn->Query("MATCH (n:W5CommittedNode) RETURN count(n);", "read"));
  ASSERT_TRUE(conn->Commit().ok());
  EXPECT_NE(conn->GetSchema().find("W5CommittedNode"), std::string::npos);
  ASSERT_TRUE(
      conn->Query("MATCH (n:W5CommittedNode) RETURN count(n);", "read"));

  const auto read_only_copy =
      std::filesystem::path(DB_DIR) / "explicit-read-only-copy.csv";
  {
    std::ofstream out(read_only_copy);
    out << "id|name|age\n100010|read-only-copy|30\n";
  }
  ASSERT_TRUE(conn->BeginTransaction(TransactionMode::kReadOnly).ok());
  auto copy =
      conn->Query("COPY person FROM \"" + read_only_copy.string() + "\";");
  ASSERT_FALSE(copy);
  EXPECT_EQ(copy.error().error_code(), StatusCode::ERR_TX_STATE_CONFLICT);
  ASSERT_TRUE(conn->Rollback().ok());

  ASSERT_TRUE(conn->BeginTransaction(TransactionMode::kReadWrite).ok());
  auto checkpoint = conn->Query("CHECKPOINT;");
  ASSERT_FALSE(checkpoint);
  EXPECT_EQ(checkpoint.error().error_code(), StatusCode::ERR_NOT_SUPPORTED);
  ASSERT_TRUE(conn->Rollback().ok());
}

TEST_F(ConnectionTest, ExplicitTransactionAllowsExplainWithoutMutation) {
  NeugDB db;
  NeugDBConfig config;
  config.data_dir = DB_DIR;
  config.mode = DBMode::READ_WRITE;
  ASSERT_TRUE(db.Open(config));

  auto conn = db.Connect();
  ASSERT_TRUE(conn->BeginTransaction(TransactionMode::kReadOnly).ok());
  auto explain_schema = conn->Query(
      "EXPLAIN CREATE NODE TABLE explicit_explain_probe("
      "id INT64, PRIMARY KEY(id));",
      "schema");
  ASSERT_TRUE(explain_schema) << explain_schema.error().ToString();
  EXPECT_TRUE(conn->HasActiveTransaction());
  ASSERT_TRUE(conn->Rollback().ok());

  ASSERT_TRUE(conn->BeginTransaction(TransactionMode::kReadWrite).ok());
  auto explain_checkpoint = conn->Query("EXPLAIN CHECKPOINT;", "update");
  ASSERT_TRUE(explain_checkpoint) << explain_checkpoint.error().ToString();
  EXPECT_TRUE(conn->HasActiveTransaction());
  ASSERT_TRUE(conn->Rollback().ok());
}

TEST_F(ConnectionTest, ExplicitTransactionCommitsAndRollsBackIndexDDL) {
  NeugDB db;
  NeugDBConfig config;
  config.data_dir = DB_DIR;
  config.mode = DBMode::READ_WRITE;
  ASSERT_TRUE(db.Open(config));

  auto conn = db.Connect();
  ASSERT_TRUE(conn->Query(
      "CREATE NODE TABLE ExplicitIndexNode (id INT64, age INT32, PRIMARY "
      "KEY(id));",
      "schema"));

  ASSERT_TRUE(conn->BeginTransaction(TransactionMode::kReadWrite).ok());
  ASSERT_TRUE(conn->Query(
      "CREATE INDEX explicit_transaction_index ON ExplicitIndexNode USING "
      "example (age);",
      "schema"));
  ASSERT_TRUE(conn->Commit().ok());
  EXPECT_TRUE(
      db.graph().index_manager().GetIndexByName("explicit_transaction_index"));

  ASSERT_TRUE(conn->BeginTransaction(TransactionMode::kReadWrite).ok());
  ASSERT_TRUE(conn->Query("DROP INDEX explicit_transaction_index;", "schema"));
  ASSERT_TRUE(conn->Rollback().ok());
  EXPECT_TRUE(
      db.graph().index_manager().GetIndexByName("explicit_transaction_index"));

  ASSERT_TRUE(conn->BeginTransaction(TransactionMode::kReadWrite).ok());
  ASSERT_TRUE(conn->Query("DROP INDEX explicit_transaction_index;", "schema"));
  ASSERT_TRUE(conn->Commit().ok());
  auto dropped =
      db.graph().index_manager().GetIndexByName("explicit_transaction_index");
  EXPECT_FALSE(dropped);
  EXPECT_EQ(dropped.error().error_code(), StatusCode::ERR_NOT_FOUND);
}

TEST_F(ConnectionTest,
       ExplicitTransactionRejectsUnsupportedOperationsAndBecomesRollbackOnly) {
  struct UnsupportedCase {
    const char* name;
    std::string query;
    const char* access_mode;
  };
  const std::vector<UnsupportedCase> cases{
      {"procedure call",
       "CALL project_graph('explicit_txn', ['person'], "
       "{'[person, knows, person]': ''});",
       "update"},
      {"checkpoint", "CHECKPOINT;", "update"},
  };

  NeugDB db;
  NeugDBConfig config;
  config.data_dir = DB_DIR;
  config.mode = DBMode::READ_WRITE;
  ASSERT_TRUE(db.Open(config));
  auto conn = db.Connect();

  for (const auto& unsupported : cases) {
    SCOPED_TRACE(unsupported.name);
    ASSERT_TRUE(conn->BeginTransaction(TransactionMode::kReadWrite).ok());
    auto result = conn->Query(unsupported.query, unsupported.access_mode);
    ASSERT_FALSE(result);
    EXPECT_EQ(result.error().error_code(), StatusCode::ERR_NOT_SUPPORTED)
        << result.error().ToString();
    EXPECT_TRUE(conn->HasActiveTransaction());
    EXPECT_EQ(conn->Commit().error_code(), StatusCode::ERR_TX_STATE_CONFLICT);
    EXPECT_THROW({ static_cast<void>(conn->GetSchema()); },
                 neug::exception::TxStateConflictException);
    ASSERT_TRUE(conn->Rollback().ok());
  }
}

TEST_F(ConnectionTest, ExplicitTransactionSupportsLoadFromAndCopyTo) {
  const auto input =
      std::filesystem::path(DB_DIR) / "explicit-external-input.csv";
  const auto read_only_export =
      std::filesystem::path(DB_DIR) / "explicit-read-only-export.csv";
  const auto private_export =
      std::filesystem::path(DB_DIR) / "explicit-private-export.csv";
  {
    std::ofstream out(input);
    out << "id,name\n7001,Alice\n7002,Bob\n";
  }

  NeugDB db;
  NeugDBConfig config;
  config.data_dir = DB_DIR;
  config.mode = DBMode::READ_WRITE;
  config.checkpoint_on_close = false;
  ASSERT_TRUE(db.Open(config));
  auto conn = db.Connect();

  ASSERT_TRUE(conn->BeginTransaction(TransactionMode::kReadOnly).ok());
  auto loaded = conn->Query("LOAD FROM '" + input.string() +
                                "' (HEADER=true, DELIMITER=',') "
                                "RETURN id, name ORDER BY id;",
                            "read");
  ASSERT_TRUE(loaded) << loaded.error().ToString();
  EXPECT_EQ(loaded.value().response().row_count(), 2);
  auto exported = conn->Query(
      "COPY (MATCH (n:person {id: 1}) RETURN n.id AS id, n.name AS name) "
      "TO '" +
          read_only_export.string() + "' (HEADER=true, DELIMITER=',');",
      "read");
  ASSERT_TRUE(exported) << exported.error().ToString();
  ASSERT_TRUE(conn->Commit().ok());
  EXPECT_TRUE(std::filesystem::exists(read_only_export));

  ASSERT_TRUE(conn->BeginTransaction(TransactionMode::kReadWrite).ok());
  ASSERT_TRUE(conn->Query(
      "CREATE (:person {id: 7003, name: 'private-export', age: 37});",
      "insert"));
  auto private_view_export = conn->Query(
      "COPY (MATCH (n:person {id: 7003}) RETURN n.id AS id, n.name AS name) "
      "TO '" +
          private_export.string() + "' (HEADER=true, DELIMITER=',');",
      "read");
  ASSERT_TRUE(private_view_export) << private_view_export.error().ToString();
  ASSERT_TRUE(conn->Rollback().ok());

  auto rolled_back =
      conn->Query("MATCH (n:person {id: 7003}) RETURN n.id;", "read");
  ASSERT_TRUE(rolled_back) << rolled_back.error().ToString();
  EXPECT_EQ(rolled_back.value().response().row_count(), 0);
  ASSERT_TRUE(std::filesystem::exists(private_export));
  std::ifstream exported_file(private_export);
  const std::string exported_text(
      (std::istreambuf_iterator<char>(exported_file)),
      std::istreambuf_iterator<char>());
  EXPECT_NE(exported_text.find("7003"), std::string::npos)
      << "COPY TO observes the transaction view, while its external output "
         "is not rolled back with graph changes.";
}

TEST_F(ConnectionTest, ExplicitTransactionSupportsLoadFromDml) {
  const auto create_input =
      std::filesystem::path(DB_DIR) / "explicit-load-create.csv";
  const auto merge_input =
      std::filesystem::path(DB_DIR) / "explicit-load-merge.csv";
  const auto delete_input =
      std::filesystem::path(DB_DIR) / "explicit-load-delete.csv";
  const auto failing_input =
      std::filesystem::path(DB_DIR) / "explicit-load-failing.csv";
  const auto bulk_input =
      std::filesystem::path(DB_DIR) / "explicit-load-mixed-copy.csv";
  const auto mixed_load_input =
      std::filesystem::path(DB_DIR) / "explicit-load-mixed-dml.csv";
  {
    std::ofstream out(create_input);
    out << "id,name,age\n7101,Alice,31\n7102,Bob,32\n";
  }
  {
    std::ofstream out(merge_input);
    out << "id,name,age\n7102,Bobby,33\n7103,Carol,34\n";
  }
  {
    std::ofstream out(delete_input);
    out << "id\n7101\n";
  }
  {
    std::ofstream out(failing_input);
    out << "id,name,age\n7104,BeforeFailure,35\n1,Duplicate,29\n";
  }
  {
    std::ofstream out(bulk_input);
    out << "id,name\n1,bulk\n";
  }
  {
    std::ofstream out(mixed_load_input);
    out << "id,name\n2,load\n";
  }

  NeugDB db;
  NeugDBConfig config;
  config.data_dir = DB_DIR;
  config.mode = DBMode::READ_WRITE;
  config.checkpoint_on_close = false;
  ASSERT_TRUE(db.Open(config));
  auto conn = db.Connect();

  const auto load_create = "LOAD FROM '" + create_input.string() +
                           "' (HEADER=true, DELIMITER=',') "
                           "CREATE (:person {id: id, name: name, age: age});";

  ASSERT_TRUE(conn->BeginTransaction(TransactionMode::kReadOnly).ok());
  auto read_only_write = conn->Query(load_create);
  ASSERT_FALSE(read_only_write);
  EXPECT_EQ(read_only_write.error().error_code(),
            StatusCode::ERR_TX_STATE_CONFLICT);
  ASSERT_TRUE(conn->Rollback().ok());

  ASSERT_TRUE(conn->BeginTransaction(TransactionMode::kReadWrite).ok());
  auto created = conn->Query(load_create, "insert");
  ASSERT_TRUE(created) << created.error().ToString();
  auto private_rows = conn->Query(
      "MATCH (n:person) WHERE n.id >= 7101 AND n.id <= 7102 RETURN n.id;",
      "read");
  ASSERT_TRUE(private_rows) << private_rows.error().ToString();
  EXPECT_EQ(private_rows.value().response().row_count(), 2);
  ASSERT_TRUE(conn->Rollback().ok());
  auto rolled_back = conn->Query(
      "MATCH (n:person) WHERE n.id >= 7101 AND n.id <= 7102 RETURN n.id;",
      "read");
  ASSERT_TRUE(rolled_back) << rolled_back.error().ToString();
  EXPECT_EQ(rolled_back.value().response().row_count(), 0);

  ASSERT_TRUE(conn->BeginTransaction(TransactionMode::kReadWrite).ok());
  ASSERT_TRUE(conn->Query(load_create, "insert"));
  ASSERT_TRUE(conn->Commit().ok());

  ASSERT_TRUE(conn->BeginTransaction(TransactionMode::kReadWrite).ok());
  auto merged = conn->Query(
      "LOAD FROM '" + merge_input.string() +
          "' (HEADER=true, DELIMITER=',') "
          "MERGE (n:person {id: id}) SET n.name = name, n.age = age;",
      "update");
  ASSERT_TRUE(merged) << merged.error().ToString();
  ASSERT_TRUE(conn->Commit().ok());
  auto merged_rows = conn->Query(
      "MATCH (n:person) WHERE n.id >= 7101 AND n.id <= 7103 "
      "RETURN n.id, n.name, n.age ORDER BY n.id;",
      "read");
  ASSERT_TRUE(merged_rows) << merged_rows.error().ToString();
  EXPECT_EQ(merged_rows.value().response().row_count(), 3);

  const auto load_set = "LOAD FROM '" + merge_input.string() +
                        "' (HEADER=true, DELIMITER=',') "
                        "MATCH (n:person {id: id}) SET n.age = age + 10;";
  ASSERT_TRUE(conn->BeginTransaction(TransactionMode::kReadWrite).ok());
  auto updated = conn->Query(load_set, "update");
  ASSERT_TRUE(updated) << updated.error().ToString();
  auto private_update =
      conn->Query("MATCH (n:person {id: 7102, age: 43}) RETURN n.id;", "read");
  ASSERT_TRUE(private_update) << private_update.error().ToString();
  EXPECT_EQ(private_update.value().response().row_count(), 1);
  ASSERT_TRUE(conn->Rollback().ok());
  auto rollback_update = conn->Query(
      "MATCH (n:person {id: 7102, name: 'Bobby', age: 33}) RETURN n.id;",
      "read");
  ASSERT_TRUE(rollback_update) << rollback_update.error().ToString();
  EXPECT_EQ(rollback_update.value().response().row_count(), 1);
  ASSERT_TRUE(conn->BeginTransaction(TransactionMode::kReadWrite).ok());
  ASSERT_TRUE(conn->Query(load_set, "update"));
  ASSERT_TRUE(conn->Commit().ok());

  ASSERT_TRUE(conn->BeginTransaction(TransactionMode::kReadWrite).ok());
  auto deleted = conn->Query("LOAD FROM '" + delete_input.string() +
                                 "' (HEADER=true, DELIMITER=',') "
                                 "MATCH (n:person {id: id}) DELETE n;",
                             "update");
  ASSERT_TRUE(deleted) << deleted.error().ToString();
  ASSERT_TRUE(conn->Commit().ok());
  auto deleted_row =
      conn->Query("MATCH (n:person {id: 7101}) RETURN n.id;", "read");
  ASSERT_TRUE(deleted_row) << deleted_row.error().ToString();
  EXPECT_EQ(deleted_row.value().response().row_count(), 0);

  // A later input-row failure keeps all earlier row mutations private and
  // makes the transaction rollback-only.
  ASSERT_TRUE(conn->BeginTransaction(TransactionMode::kReadWrite).ok());
  auto failed =
      conn->Query("LOAD FROM '" + failing_input.string() +
                      "' (HEADER=true, DELIMITER=',') "
                      "CREATE (:person {id: id, name: name, age: age});",
                  "insert");
  ASSERT_FALSE(failed);
  EXPECT_EQ(conn->Commit().error_code(), StatusCode::ERR_TX_STATE_CONFLICT);
  ASSERT_TRUE(conn->Rollback().ok());
  auto partial_row =
      conn->Query("MATCH (n:person {id: 7104}) RETURN n.id;", "read");
  ASSERT_TRUE(partial_row) << partial_row.error().ToString();
  EXPECT_EQ(partial_row.value().response().row_count(), 0);

  // LOAD-driven logical DML can share the final persistent-COPY checkpoint.
  ASSERT_TRUE(conn->Query(
      "CREATE NODE TABLE ExplicitLoadMixed(id INT64, name STRING, PRIMARY "
      "KEY(id));",
      "schema"));
  const auto checkpoint_before = db.graph().checkpoint().id();
  ASSERT_TRUE(conn->BeginTransaction(TransactionMode::kReadWrite).ok());
  ASSERT_TRUE(conn->Query("COPY ExplicitLoadMixed FROM '" +
                          bulk_input.string() +
                          "' (HEADER=true, DELIMITER=',');"));
  auto mixed =
      conn->Query("LOAD FROM '" + mixed_load_input.string() +
                      "' (HEADER=true, DELIMITER=',') "
                      "CREATE (:ExplicitLoadMixed {id: id, name: name});",
                  "insert");
  ASSERT_TRUE(mixed) << mixed.error().ToString();
  ASSERT_TRUE(conn->Commit().ok());
  EXPECT_EQ(db.graph().checkpoint().id(), checkpoint_before + 1);
  auto mixed_rows = conn->Query(
      "MATCH (n:ExplicitLoadMixed) RETURN n.id ORDER BY n.id;", "read");
  ASSERT_TRUE(mixed_rows) << mixed_rows.error().ToString();
  EXPECT_EQ(mixed_rows.value().response().row_count(), 2);

  // Verify committed and rolled-back LOAD mutations after cold reopen.
  conn->Close();
  db.Close();
  ASSERT_TRUE(db.Open(config));
  conn = db.Connect();
  auto durable_update = conn->Query(
      "MATCH (n:person {id: 7102, name: 'Bobby', age: 43}) RETURN n.id;",
      "read");
  ASSERT_TRUE(durable_update) << durable_update.error().ToString();
  EXPECT_EQ(durable_update.value().response().row_count(), 1);
  auto durable_rows = conn->Query(
      "MATCH (n:person) WHERE n.id >= 7101 AND n.id <= 7104 RETURN n.id;",
      "read");
  ASSERT_TRUE(durable_rows) << durable_rows.error().ToString();
  EXPECT_EQ(durable_rows.value().response().row_count(), 2);
  mixed_rows = conn->Query("MATCH (n:ExplicitLoadMixed) RETURN n.id;", "read");
  ASSERT_TRUE(mixed_rows) << mixed_rows.error().ToString();
  EXPECT_EQ(mixed_rows.value().response().row_count(), 2);
}

TEST_F(ConnectionTest, ExplicitTransactionRejectsGraphMutatingCopyTo) {
  const auto export_path =
      std::filesystem::path(DB_DIR) / "explicit-mutating-export.csv";

  NeugDB db;
  NeugDBConfig config;
  config.data_dir = DB_DIR;
  config.mode = DBMode::READ_WRITE;
  ASSERT_TRUE(db.Open(config));
  auto conn = db.Connect();

  ASSERT_TRUE(conn->BeginTransaction(TransactionMode::kReadWrite).ok());
  auto mutating_export = conn->Query(
      "COPY (MATCH (n:person {id: 1}) SET n.age = 999 RETURN n.id) TO '" +
          export_path.string() + "';",
      "update");
  ASSERT_FALSE(mutating_export);
  EXPECT_EQ(mutating_export.error().error_code(),
            StatusCode::ERR_NOT_SUPPORTED);
  ASSERT_TRUE(conn->Rollback().ok());
  EXPECT_FALSE(std::filesystem::exists(export_path));
}

TEST_F(ConnectionTest, ExplicitTransactionSupportsCopyTemp) {
  const auto input = std::filesystem::path(DB_DIR) / "explicit-copy-temp.csv";
  const auto empty_input =
      std::filesystem::path(DB_DIR) / "explicit-copy-temp-empty.csv";
  const auto append_input =
      std::filesystem::path(DB_DIR) / "explicit-copy-temp-append.csv";
  {
    std::ofstream out(input);
    out << "id,name\n7201,Alice\n7202,Bob\n";
  }
  {
    std::ofstream out(append_input);
    out << "id,name\n7204,Dave\n";
  }
  {
    std::ofstream out(empty_input);
    out << "id,name,age\n";
  }

  NeugDB db;
  NeugDBConfig config;
  config.data_dir = DB_DIR;
  config.mode = DBMode::READ_WRITE;
  config.checkpoint_on_close = false;
  ASSERT_TRUE(db.Open(config));
  auto conn = db.Connect();
  const auto checkpoint_before = db.graph().checkpoint().id();
  const auto wal_dir = db.graph().checkpoint().wal_dir();
  LocalWalParser parser_before(wal_dir);
  const auto wal_count_before = parser_before.get_update_wals().size();

  ASSERT_TRUE(conn->BeginTransaction(TransactionMode::kReadOnly).ok());
  auto read_only_copy =
      conn->Query("COPY TEMP ExplicitTempReadOnly FROM '" + input.string() +
                  "' (HEADER=true, DELIMITER=',');");
  ASSERT_FALSE(read_only_copy);
  EXPECT_EQ(read_only_copy.error().error_code(),
            StatusCode::ERR_TX_STATE_CONFLICT);
  ASSERT_TRUE(conn->Rollback().ok());

  ASSERT_TRUE(conn->BeginTransaction(TransactionMode::kReadWrite).ok());
  auto copied = conn->Query("COPY TEMP ExplicitTempRollback FROM '" +
                            input.string() + "' (HEADER=true, DELIMITER=',');");
  ASSERT_TRUE(copied) << copied.error().ToString();
  ASSERT_TRUE(conn->Query(
      "CREATE (:ExplicitTempRollback {id: 7203, name: 'Carol'});", "insert"));
  auto private_rows = conn->Query(
      "MATCH (n:ExplicitTempRollback) RETURN n.id ORDER BY n.id;", "read");
  ASSERT_TRUE(private_rows) << private_rows.error().ToString();
  EXPECT_EQ(private_rows.value().response().row_count(), 3);
  ASSERT_TRUE(conn->Rollback().ok());
  EXPECT_EQ(conn->GetSchema().find("ExplicitTempRollback"), std::string::npos);

  ASSERT_TRUE(conn->BeginTransaction(TransactionMode::kReadWrite).ok());
  copied = conn->Query("COPY TEMP ExplicitTempCommitted FROM '" +
                       input.string() + "' (HEADER=true, DELIMITER=',');");
  ASSERT_TRUE(copied) << copied.error().ToString();
  ASSERT_TRUE(conn->Query(
      "CREATE (:ExplicitTempCommitted {id: 7203, name: 'Carol'});", "insert"));
  // Empty COPY into an existing persistent table does not change durability.
  ASSERT_TRUE(conn->Query("COPY person FROM '" + empty_input.string() +
                          "' (HEADER=true, DELIMITER=',');"));
  ASSERT_TRUE(conn->Commit().ok());
  EXPECT_EQ(db.graph().checkpoint().id(), checkpoint_before);
  LocalWalParser parser_after(wal_dir);
  EXPECT_EQ(parser_after.get_update_wals().size(), wal_count_before);
  auto committed_rows = conn->Query(
      "MATCH (n:ExplicitTempCommitted) RETURN n.id ORDER BY n.id;", "read");
  ASSERT_TRUE(committed_rows) << committed_rows.error().ToString();
  EXPECT_EQ(committed_rows.value().response().row_count(), 3);

  ASSERT_TRUE(conn->BeginTransaction(TransactionMode::kReadWrite).ok());
  auto loaded_into_temp =
      conn->Query("LOAD FROM '" + append_input.string() +
                      "' (HEADER=true, DELIMITER=',') "
                      "CREATE (:ExplicitTempCommitted {id: id, name: name});",
                  "insert");
  ASSERT_TRUE(loaded_into_temp) << loaded_into_temp.error().ToString();
  ASSERT_TRUE(conn->Commit().ok());
  EXPECT_EQ(db.graph().checkpoint().id(), checkpoint_before);
  LocalWalParser parser_after_load(wal_dir);
  EXPECT_EQ(parser_after_load.get_update_wals().size(), wal_count_before);
  committed_rows = conn->Query(
      "MATCH (n:ExplicitTempCommitted) RETURN n.id ORDER BY n.id;", "read");
  ASSERT_TRUE(committed_rows) << committed_rows.error().ToString();
  EXPECT_EQ(committed_rows.value().response().row_count(), 4);

  ASSERT_TRUE(conn->BeginTransaction(TransactionMode::kReadWrite).ok());
  ASSERT_TRUE(conn->Query(
      "CREATE (:person {id: 7204, name: 'durable-before-temp', age: 34});",
      "insert"));
  auto temp_after_durable =
      conn->Query("COPY TEMP ExplicitTempAfterDurable FROM '" + input.string() +
                  "' (HEADER=true, DELIMITER=',');");
  ASSERT_TRUE(temp_after_durable) << temp_after_durable.error().ToString();
  ASSERT_TRUE(conn->Rollback().ok());

  ASSERT_TRUE(conn->BeginTransaction(TransactionMode::kReadWrite).ok());
  copied = conn->Query("COPY TEMP ExplicitTempBeforeDurable FROM '" +
                       input.string() + "' (HEADER=true, DELIMITER=',');");
  ASSERT_TRUE(copied) << copied.error().ToString();
  auto durable_after_temp = conn->Query(
      "CREATE (:person {id: 7205, name: 'durable-after-temp', age: 35});",
      "insert");
  ASSERT_TRUE(durable_after_temp) << durable_after_temp.error().ToString();
  ASSERT_TRUE(conn->Rollback().ok());

  auto durable_rows = conn->Query(
      "MATCH (n:person) WHERE n.id IN [7204, 7205] RETURN n.id;", "read");
  ASSERT_TRUE(durable_rows) << durable_rows.error().ToString();
  EXPECT_EQ(durable_rows.value().response().row_count(), 0);

  conn->Close();
  auto reopened_connection = db.Connect();
  EXPECT_EQ(reopened_connection->GetSchema().find("ExplicitTempCommitted"),
            std::string::npos);
}

TEST_F(ConnectionTest, ExplicitTransactionMixesCopyTempWithWalWrites) {
  const auto people = std::filesystem::path(DB_DIR) / "temp-wal-people.csv";
  const auto empty_people =
      std::filesystem::path(DB_DIR) / "temp-wal-empty.csv";
  const auto edges = std::filesystem::path(DB_DIR) / "temp-wal-edges.csv";
  {
    std::ofstream out(people);
    out << "id,name,age\n7301,Alice,31\n7302,Bob,32\n";
  }
  {
    std::ofstream out(empty_people);
    out << "id,name,age\n";
  }
  {
    std::ofstream out(edges);
    out << "from,to\n7301,7302\n";
  }

  NeugDB db;
  NeugDBConfig config;
  config.data_dir = DB_DIR;
  config.mode = DBMode::READ_WRITE;
  config.checkpoint_on_close = false;
  ASSERT_TRUE(db.Open(config));
  auto conn = db.Connect();
  const auto checkpoint_before = db.graph().checkpoint().id();
  const auto wal_dir = db.graph().checkpoint().wal_dir();
  const auto wal_count_before =
      LocalWalParser(wal_dir).get_update_wals().size();

  for (int i = 0; i < 2; ++i) {
    SCOPED_TRACE(i);
    const auto suffix = std::to_string(i);
    const auto stage = "TempWalStage" + suffix;
    const auto target = "TempWalPerson" + suffix;
    const auto temp_edge = "TempWalEdge" + suffix;
    const auto persistent_edge = "TempWalKnows" + suffix;
    const auto index_name = "temp_wal_index" + suffix;
    const auto copy_temp = "COPY TEMP " + stage + " FROM '" + people.string() +
                           "' (HEADER=true, DELIMITER=',');";
    ASSERT_TRUE(conn->BeginTransaction(TransactionMode::kReadWrite).ok());
    if (i == 0) {
      ASSERT_TRUE(conn->Query(copy_temp));
    }
    ASSERT_TRUE(
        conn->Query("CREATE NODE TABLE " + target +
                        "(id INT64, name STRING, age INT32, PRIMARY KEY(id));",
                    "schema"));
    if (i == 1) {
      ASSERT_TRUE(conn->Query(copy_temp));
    }
    auto imported = conn->Query("MATCH (n:" + stage + ") CREATE (:" + target +
                                    " {id: n.id, name: n.name, "
                                    "age: CAST(n.age, 'INT32')});",
                                "update");
    ASSERT_TRUE(imported) << imported.error().ToString();
    ASSERT_TRUE(conn->Query("MATCH (n:" + target + ") SET n.age = n.age + 1;",
                            "update"));
    ASSERT_TRUE(conn->Query("MATCH (n:" + stage + ") SET n.name = 'temp-only';",
                            "update"));
    ASSERT_TRUE(conn->Query("COPY TEMP " + temp_edge + " FROM '" +
                            edges.string() + "' (FROM='" + target + "', TO='" +
                            target + "', HEADER=true, DELIMITER=',');"));
    ASSERT_TRUE(conn->Query("CREATE REL TABLE " + persistent_edge + "(FROM " +
                                target + " TO " + target + ");",
                            "schema"));
    ASSERT_TRUE(conn->Query(
        "MATCH (a:" + target + " {id: 7301}), (b:" + target +
            " {id: 7302}) CREATE (a)-[:" + persistent_edge + "]->(b);",
        "update"));
    ASSERT_TRUE(conn->Query("CREATE INDEX " + index_name + " ON " + target +
                                " USING example (age);",
                            "schema"));
    // A successful empty persistent COPY must leave this on the WAL path.
    ASSERT_TRUE(conn->Query("COPY " + target + " FROM '" +
                            empty_people.string() +
                            "' (HEADER=true, DELIMITER=',');"));
    EXPECT_FALSE(db.schema().is_vertex_label_valid(target));
    auto private_rows =
        conn->Query("MATCH (n:" + target + ") RETURN n.id;", "read");
    ASSERT_TRUE(private_rows) << private_rows.error().ToString();
    EXPECT_EQ(private_rows.value().response().row_count(), 2);

    ASSERT_TRUE(conn->Commit().ok());
    EXPECT_EQ(db.graph().checkpoint().id(), checkpoint_before);
    EXPECT_EQ(LocalWalParser(wal_dir).get_update_wals().size(),
              wal_count_before + i + 1);
    auto temp_rows = conn->Query(
        "MATCH (n:" + stage + " {name: 'temp-only'}) RETURN n.id;", "read");
    ASSERT_TRUE(temp_rows) << temp_rows.error().ToString();
    EXPECT_EQ(temp_rows.value().response().row_count(), 2);
    auto temp_edges = conn->Query("MATCH (:" + target + ")-[e:" + temp_edge +
                                      "]->(:" + target + ") RETURN e;",
                                  "read");
    ASSERT_TRUE(temp_edges) << temp_edges.error().ToString();
    EXPECT_EQ(temp_edges.value().response().row_count(), 1);
  }

  // A failed mixed transaction appends no WAL and publishes neither half.
  ASSERT_TRUE(conn->BeginTransaction(TransactionMode::kReadWrite).ok());
  ASSERT_TRUE(conn->Query("COPY TEMP TempWalFailed FROM '" + people.string() +
                          "' (HEADER=true, DELIMITER=',');"));
  ASSERT_TRUE(conn->Query(
      "CREATE (:person {id: 7390, name: 'before-failure', age: 30});",
      "insert"));
  auto failed = conn->Query(
      "CREATE (:person {id: 1, name: 'duplicate', age: 30});", "insert");
  ASSERT_FALSE(failed);
  EXPECT_EQ(conn->Commit().error_code(), StatusCode::ERR_TX_STATE_CONFLICT);
  ASSERT_TRUE(conn->Rollback().ok());
  EXPECT_FALSE(db.schema().is_vertex_label_valid("TempWalFailed"));
  auto partial_row =
      conn->Query("MATCH (n:person {id: 7390}) RETURN n.id;", "read");
  ASSERT_TRUE(partial_row) << partial_row.error().ToString();
  EXPECT_EQ(partial_row.value().response().row_count(), 0);
  EXPECT_EQ(LocalWalParser(wal_dir).get_update_wals().size(),
            wal_count_before + 2);

  conn->Close();
  EXPECT_FALSE(db.schema().is_vertex_label_valid("TempWalStage0"));
  EXPECT_FALSE(db.schema().is_edge_label_valid("TempWalEdge0"));
  EXPECT_TRUE(db.schema().is_vertex_label_valid("TempWalPerson0"));
  EXPECT_EQ(LocalWalParser(wal_dir).get_update_wals().size(),
            wal_count_before + 2);
  db.Close();
  ASSERT_TRUE(db.Open(config));
  conn = db.Connect();
  for (int i = 0; i < 2; ++i) {
    const auto suffix = std::to_string(i);
    const auto target = "TempWalPerson" + suffix;
    EXPECT_FALSE(db.schema().is_vertex_label_valid("TempWalStage" + suffix));
    EXPECT_FALSE(db.schema().is_edge_label_valid("TempWalEdge" + suffix));
    auto row =
        conn->Query("MATCH (n:" + target +
                        " {id: 7301, name: 'Alice', age: 32}) RETURN n.id;",
                    "read");
    ASSERT_TRUE(row) << row.error().ToString();
    EXPECT_EQ(row.value().response().row_count(), 1);
    auto recovered_edges =
        conn->Query("MATCH (:" + target + ")-[e:TempWalKnows" + suffix +
                        "]->(:" + target + ") RETURN e;",
                    "read");
    ASSERT_TRUE(recovered_edges) << recovered_edges.error().ToString();
    EXPECT_EQ(recovered_edges.value().response().row_count(), 1);
    auto index =
        db.graph().index_manager().GetIndexByName("temp_wal_index" + suffix);
    ASSERT_TRUE(index);
    EXPECT_EQ(index.value()->GetMeta().schema.label_id,
              db.schema().get_vertex_label_id(target));
  }
}

TEST_F(ConnectionTest, ExplicitTransactionMixesCopyTempWithPersistentCopy) {
  const auto people = std::filesystem::path(DB_DIR) / "temp-bulk-people.csv";
  const auto edges = std::filesystem::path(DB_DIR) / "temp-bulk-edges.csv";
  {
    std::ofstream out(people);
    out << "id,name,age\n7401,Alice,31\n7402,Bob,32\n";
  }
  {
    std::ofstream out(edges);
    out << "from,to\n7401,7402\n";
  }

  NeugDB db;
  NeugDBConfig config;
  config.data_dir = DB_DIR;
  config.mode = DBMode::READ_WRITE;
  config.checkpoint_on_close = false;
  ASSERT_TRUE(db.Open(config));
  auto conn = db.Connect();
  const auto checkpoint_before = db.graph().checkpoint().id();

  for (int i = 0; i < 2; ++i) {
    SCOPED_TRACE(i);
    const auto suffix = std::to_string(i);
    const auto stage = "TempBulkStage" + suffix;
    const auto target = "TempBulkPerson" + suffix;
    const auto temp_edge = "TempBulkEdge" + suffix;
    const auto persistent_edge = "TempBulkKnows" + suffix;
    const auto index_name = "temp_bulk_index" + suffix;
    const auto copy_temp = "COPY TEMP " + stage + " FROM '" + people.string() +
                           "' (HEADER=true, DELIMITER=',');";
    ASSERT_TRUE(conn->BeginTransaction(TransactionMode::kReadWrite).ok());
    if (i == 0) {
      ASSERT_TRUE(conn->Query(copy_temp));
    }
    ASSERT_TRUE(
        conn->Query("CREATE NODE TABLE " + target +
                        "(id INT64, name STRING, age INT32, PRIMARY KEY(id));",
                    "schema"));
    ASSERT_TRUE(conn->Query("COPY " + target + " FROM '" + people.string() +
                            "' (HEADER=true, DELIMITER=',');"));
    if (i == 1) {
      ASSERT_TRUE(conn->Query(copy_temp));
    }
    ASSERT_TRUE(conn->Query("COPY TEMP " + temp_edge + " FROM '" +
                            edges.string() + "' (FROM='" + target + "', TO='" +
                            target + "', HEADER=true, DELIMITER=',');"));
    ASSERT_TRUE(conn->Query("CREATE REL TABLE " + persistent_edge + "(FROM " +
                                target + " TO " + target + ");",
                            "schema"));
    ASSERT_TRUE(conn->Query("COPY " + persistent_edge + " FROM '" +
                            edges.string() + "' (FROM='" + target + "', TO='" +
                            target + "', HEADER=true, DELIMITER=',');"));
    ASSERT_TRUE(conn->Query(
        "MATCH (n:" + target + " {id: 7401}) SET n.name = 'persist-only';",
        "update"));
    ASSERT_TRUE(conn->Query("MATCH (n:" + stage + ") SET n.age = n.age + 10;",
                            "update"));
    ASSERT_TRUE(conn->Query("CREATE INDEX " + index_name + " ON " + target +
                                " USING example (age);",
                            "schema"));
    EXPECT_EQ(db.graph().checkpoint().id(), checkpoint_before + i);
    EXPECT_FALSE(db.schema().is_vertex_label_valid(target));

    ASSERT_TRUE(conn->Commit().ok());
    EXPECT_EQ(db.graph().checkpoint().id(), checkpoint_before + i + 1);
    const auto& persisted_schema =
        db.graph().checkpoint().manifest().GetSchema();
    EXPECT_FALSE(persisted_schema.is_vertex_label_valid(stage));
    EXPECT_FALSE(persisted_schema.is_edge_label_valid(temp_edge));
    EXPECT_TRUE(persisted_schema.is_vertex_label_valid(target));
    auto temp_rows =
        conn->Query("MATCH (n:" + stage + " {age: 41}) RETURN n.id;", "read");
    ASSERT_TRUE(temp_rows) << temp_rows.error().ToString();
    EXPECT_EQ(temp_rows.value().response().row_count(), 1);
    auto temp_edges = conn->Query("MATCH (:" + target + ")-[e:" + temp_edge +
                                      "]->(:" + target + ") RETURN e;",
                                  "read");
    ASSERT_TRUE(temp_edges) << temp_edges.error().ToString();
    EXPECT_EQ(temp_edges.value().response().row_count(), 1);
    auto index = db.graph().index_manager().GetIndexByName(index_name);
    ASSERT_TRUE(index);
    EXPECT_EQ(index.value()->GetMeta().schema.label_id,
              db.schema().get_vertex_label_id(target));
  }

  for (bool fail_statement : {false, true}) {
    SCOPED_TRACE(fail_statement);
    ASSERT_TRUE(conn->BeginTransaction(TransactionMode::kReadWrite).ok());
    ASSERT_TRUE(conn->Query("COPY TEMP TempBulkRollbackStage FROM '" +
                            people.string() +
                            "' (HEADER=true, DELIMITER=',');"));
    ASSERT_TRUE(conn->Query(
        "CREATE NODE TABLE TempBulkRollbackPerson(id INT64, name STRING, "
        "age INT64, PRIMARY KEY(id));",
        "schema"));
    ASSERT_TRUE(conn->Query("COPY TempBulkRollbackPerson FROM '" +
                            people.string() +
                            "' (HEADER=true, DELIMITER=',');"));
    if (fail_statement) {
      auto failed = conn->Query(
          "CREATE (:person {id: 1, name: 'duplicate', age: 30});", "insert");
      ASSERT_FALSE(failed);
      EXPECT_EQ(conn->Commit().error_code(), StatusCode::ERR_TX_STATE_CONFLICT);
    }
    ASSERT_TRUE(conn->Rollback().ok());
    EXPECT_EQ(db.graph().checkpoint().id(), checkpoint_before + 2);
    EXPECT_FALSE(db.schema().is_vertex_label_valid("TempBulkRollbackStage"));
    EXPECT_FALSE(db.schema().is_vertex_label_valid("TempBulkRollbackPerson"));
  }

  // Dropping the only persistent COPY target keeps the checkpoint requirement
  // but must not discard the temporary graph published by that commit.
  ASSERT_TRUE(conn->BeginTransaction(TransactionMode::kReadWrite).ok());
  ASSERT_TRUE(conn->Query("COPY TEMP TempBulkAfterDropStage FROM '" +
                          people.string() + "' (HEADER=true, DELIMITER=',');"));
  ASSERT_TRUE(conn->Query("COPY TempBulkDropped FROM '" + people.string() +
                          "' (HEADER=true, DELIMITER=',');"));
  ASSERT_TRUE(conn->Query("DROP TABLE TempBulkDropped;", "schema"));
  ASSERT_TRUE(conn->Commit().ok());
  EXPECT_EQ(db.graph().checkpoint().id(), checkpoint_before + 3);
  EXPECT_FALSE(db.schema().is_vertex_label_valid("TempBulkDropped"));
  EXPECT_FALSE(
      db.graph().checkpoint().manifest().GetSchema().is_vertex_label_valid(
          "TempBulkAfterDropStage"));
  auto kept_stage =
      conn->Query("MATCH (n:TempBulkAfterDropStage) RETURN n.id;", "read");
  ASSERT_TRUE(kept_stage) << kept_stage.error().ToString();
  EXPECT_EQ(kept_stage.value().response().row_count(), 2);

  // DROP a persistent endpoint also removes its temporary edge, without
  // logging the temporary schema. Replay must accept the persistent DDL alone.
  ASSERT_TRUE(conn->BeginTransaction(TransactionMode::kReadWrite).ok());
  ASSERT_TRUE(conn->Query(
      "CREATE NODE TABLE TempCascadeEndpoint(id INT64, PRIMARY KEY(id));",
      "schema"));
  ASSERT_TRUE(
      conn->Query("CREATE (:TempCascadeEndpoint {id: 7401}), "
                  "(:TempCascadeEndpoint {id: 7402});",
                  "insert"));
  ASSERT_TRUE(
      conn->Query("COPY TEMP TempCascadeEdge FROM '" + edges.string() +
                  "' (FROM='TempCascadeEndpoint', TO='TempCascadeEndpoint', "
                  "HEADER=true, DELIMITER=',');"));
  ASSERT_TRUE(conn->Query("DROP TABLE TempCascadeEndpoint;", "schema"));
  ASSERT_TRUE(conn->Query(
      "MATCH (n:TempBulkPerson1 {id: 7401}) SET n.age = 99;", "update"));
  ASSERT_TRUE(conn->Commit().ok());
  EXPECT_FALSE(db.schema().is_edge_label_valid("TempCascadeEdge"));
  EXPECT_EQ(db.graph().checkpoint().id(), checkpoint_before + 3);

  conn->Close();
  EXPECT_FALSE(db.schema().is_vertex_label_valid("TempBulkStage0"));
  EXPECT_FALSE(db.schema().is_edge_label_valid("TempBulkEdge0"));
  EXPECT_TRUE(db.schema().is_vertex_label_valid("TempBulkPerson0"));
  EXPECT_TRUE(db.schema().is_edge_label_valid("TempBulkKnows0"));
  db.Close();
  ASSERT_TRUE(db.Open(config));
  conn = db.Connect();
  EXPECT_FALSE(db.schema().is_vertex_label_valid("TempBulkAfterDropStage"));
  EXPECT_FALSE(db.schema().is_vertex_label_valid("TempBulkDropped"));
  EXPECT_FALSE(db.schema().is_vertex_label_valid("TempCascadeEndpoint"));
  EXPECT_FALSE(db.schema().is_edge_label_valid("TempCascadeEdge"));
  for (int i = 0; i < 2; ++i) {
    SCOPED_TRACE(i);
    const auto suffix = std::to_string(i);
    const auto target = "TempBulkPerson" + suffix;
    EXPECT_FALSE(db.schema().is_vertex_label_valid("TempBulkStage" + suffix));
    EXPECT_FALSE(db.schema().is_edge_label_valid("TempBulkEdge" + suffix));
    auto row = conn->Query(
        "MATCH (n:" + target + " {id: 7401, name: 'persist-only', age: " +
            std::to_string(i == 0 ? 31 : 99) + "}) RETURN n.id;",
        "read");
    ASSERT_TRUE(row) << row.error().ToString();
    EXPECT_EQ(row.value().response().row_count(), 1);
    auto recovered_edges =
        conn->Query("MATCH (:" + target + ")-[e:TempBulkKnows" + suffix +
                        "]->(:" + target + ") RETURN e;",
                    "read");
    ASSERT_TRUE(recovered_edges) << recovered_edges.error().ToString();
    EXPECT_EQ(recovered_edges.value().response().row_count(), 1);
    auto index =
        db.graph().index_manager().GetIndexByName("temp_bulk_index" + suffix);
    ASSERT_TRUE(index);
    EXPECT_EQ(index.value()->GetMeta().schema.label_id,
              db.schema().get_vertex_label_id(target));
  }
}

TEST_F(ConnectionTest,
       ExplicitTransactionCommitsMultipleCopiesWithOneCheckpoint) {
  const auto people_a =
      std::filesystem::path(DB_DIR) / "explicit-copy-people-a.csv";
  const auto people_b =
      std::filesystem::path(DB_DIR) / "explicit-copy-people-b.csv";
  {
    std::ofstream out(people_a);
    out << "id,name\n1,Alice\n";
  }
  {
    std::ofstream out(people_b);
    out << "id,name\n2,Bob\n";
  }

  NeugDBConfig config;
  config.data_dir = DB_DIR;
  config.mode = DBMode::READ_WRITE;
  config.checkpoint_on_close = false;
  {
    NeugDB db;
    ASSERT_TRUE(db.Open(config));
    auto conn = db.Connect();
    ASSERT_TRUE(conn->Query(
        "CREATE NODE TABLE ExplicitCopyPerson(id INT64, name STRING, PRIMARY "
        "KEY(id));",
        "schema"));
    const auto checkpoint_before = db.graph().checkpoint().id();

    ASSERT_TRUE(conn->BeginTransaction(TransactionMode::kReadWrite).ok());
    auto first =
        conn->Query("COPY ExplicitCopyPerson FROM '" + people_a.string() +
                    "' (HEADER=true, DELIMITER=',');");
    ASSERT_TRUE(first) << first.error().ToString();
    auto first_visible = conn->Query(
        "MATCH (n:ExplicitCopyPerson) RETURN n.id ORDER BY n.id;", "read");
    ASSERT_TRUE(first_visible) << first_visible.error().ToString();
    EXPECT_EQ(first_visible.value().response().row_count(), 1);

    // EXPLAIN retains the underlying plan's write flags but must not execute
    // it or invalidate a transaction that already contains COPY changes.
    const std::vector<std::string> explanations{
        "EXPLAIN CREATE (:ExplicitCopyPerson {id: 3, name: 'NotInserted'});",
        "EXPLAIN CREATE NODE TABLE CopyExplainOnly(id INT64, PRIMARY KEY(id));",
        "EXPLAIN COPY ExplicitCopyPerson FROM '" + people_b.string() +
            "' (HEADER=true, DELIMITER=',');",
        "EXPLAIN CHECKPOINT;"};
    for (const auto& query : explanations) {
      auto explained = conn->Query(query);
      ASSERT_TRUE(explained) << explained.error().ToString();
    }
    auto after_explain =
        conn->Query("MATCH (n:ExplicitCopyPerson) RETURN n.id;");
    ASSERT_TRUE(after_explain) << after_explain.error().ToString();
    EXPECT_EQ(after_explain.value().response().row_count(), 1);
    EXPECT_EQ(conn->GetSchema().find("CopyExplainOnly"), std::string::npos);

    auto second =
        conn->Query("PROFILE COPY ExplicitCopyPerson FROM '" +
                    people_b.string() + "' (HEADER=true, DELIMITER=',');");
    ASSERT_TRUE(second) << second.error().ToString();
    EXPECT_EQ(db.graph().checkpoint().id(), checkpoint_before)
        << "COPY statements must not publish before transaction commit.";

    ASSERT_TRUE(conn->Commit().ok());
    EXPECT_FALSE(conn->HasActiveTransaction());
    EXPECT_EQ(db.graph().checkpoint().id(), checkpoint_before + 1);
    auto rows = conn->Query(
        "MATCH (n:ExplicitCopyPerson) RETURN n.id ORDER BY n.id;", "read");
    ASSERT_TRUE(rows) << rows.error().ToString();
    EXPECT_EQ(rows.value().response().row_count(), 2);
    conn->Close();
    db.Close();
  }

  {
    NeugDB db;
    ASSERT_TRUE(db.Open(config));
    auto conn = db.Connect();
    auto rows = conn->Query(
        "MATCH (n:ExplicitCopyPerson) RETURN n.id ORDER BY n.id;", "read");
    ASSERT_TRUE(rows) << rows.error().ToString();
    EXPECT_EQ(rows.value().response().row_count(), 2);
  }
}

TEST_F(ConnectionTest, ExplicitTransactionCopiesVerticesBeforeEdges) {
  const auto people = std::filesystem::path(DB_DIR) / "explicit-copy-nodes.csv";
  const auto knows = std::filesystem::path(DB_DIR) / "explicit-copy-edges.csv";
  {
    std::ofstream out(people);
    out << "id\n1\n2\n";
  }
  {
    std::ofstream out(knows);
    out << "from,to\n1,2\n";
  }

  NeugDB db;
  NeugDBConfig config;
  config.data_dir = DB_DIR;
  config.mode = DBMode::READ_WRITE;
  config.checkpoint_on_close = false;
  ASSERT_TRUE(db.Open(config));
  auto conn = db.Connect();
  ASSERT_TRUE(conn->Query(
      "CREATE NODE TABLE ExplicitCopyNode(id INT64, PRIMARY KEY(id));",
      "schema"));
  ASSERT_TRUE(
      conn->Query("CREATE REL TABLE ExplicitCopyKnows(FROM ExplicitCopyNode TO "
                  "ExplicitCopyNode);",
                  "schema"));

  const auto checkpoint_before = db.graph().checkpoint().id();
  ASSERT_TRUE(conn->BeginTransaction(TransactionMode::kReadWrite).ok());
  auto nodes = conn->Query("COPY ExplicitCopyNode FROM '" + people.string() +
                           "' (HEADER=true, DELIMITER=',');");
  ASSERT_TRUE(nodes) << nodes.error().ToString();
  auto edges = conn->Query(
      "COPY ExplicitCopyKnows FROM '" + knows.string() +
      "' (FROM='ExplicitCopyNode', TO='ExplicitCopyNode', HEADER=true, "
      "DELIMITER=',');");
  ASSERT_TRUE(edges) << edges.error().ToString();
  ASSERT_TRUE(conn->Commit().ok());
  EXPECT_EQ(db.graph().checkpoint().id(), checkpoint_before + 1);

  auto rows = conn->Query(
      "MATCH (a:ExplicitCopyNode)-[:ExplicitCopyKnows]->"
      "(b:ExplicitCopyNode) RETURN a.id, b.id;",
      "read");
  ASSERT_TRUE(rows) << rows.error().ToString();
  EXPECT_EQ(rows.value().response().row_count(), 1);
}

TEST_F(ConnectionTest, ExplicitTransactionSkipsCheckpointForNoOpEdgeCopy) {
  const auto vertices =
      std::filesystem::path(DB_DIR) / "explicit-copy-noop-edge-vertices.csv";
  const auto empty_edges =
      std::filesystem::path(DB_DIR) / "explicit-copy-noop-edge-empty.csv";
  const auto dangling_edges =
      std::filesystem::path(DB_DIR) / "explicit-copy-noop-edge-dangling.csv";
  const auto valid_edges =
      std::filesystem::path(DB_DIR) / "explicit-copy-noop-edge-valid.csv";
  {
    std::ofstream out(vertices);
    out << "id\n1\n2\n";
  }
  {
    std::ofstream out(empty_edges);
    out << "from,to\n";
  }
  {
    std::ofstream out(dangling_edges);
    out << "from,to\n3,4\n";
  }
  {
    std::ofstream out(valid_edges);
    out << "from,to\n1,2\n";
  }

  NeugDB db;
  NeugDBConfig config;
  config.data_dir = DB_DIR;
  config.mode = DBMode::READ_WRITE;
  config.checkpoint_on_close = false;
  ASSERT_TRUE(db.Open(config));
  auto conn = db.Connect();
  ASSERT_TRUE(conn->Query(
      "CREATE NODE TABLE ExplicitCopyNoopEdgeNode(id INT64, PRIMARY KEY(id));",
      "schema"));
  ASSERT_TRUE(conn->Query(
      "CREATE REL TABLE ExplicitCopyNoopEdge(FROM ExplicitCopyNoopEdgeNode TO "
      "ExplicitCopyNoopEdgeNode);",
      "schema"));
  ASSERT_TRUE(conn->Query("COPY ExplicitCopyNoopEdgeNode FROM '" +
                          vertices.string() +
                          "' (HEADER=true, DELIMITER=',');"));
  const auto checkpoint_before = db.graph().checkpoint().id();

  for (const auto& edges : {empty_edges, dangling_edges}) {
    ASSERT_TRUE(conn->BeginTransaction(TransactionMode::kReadWrite).ok());
    ASSERT_TRUE(conn->Query(
        "COPY ExplicitCopyNoopEdge FROM '" + edges.string() +
        "' (FROM='ExplicitCopyNoopEdgeNode', TO='ExplicitCopyNoopEdgeNode', "
        "HEADER=true, DELIMITER=',');"));
    ASSERT_TRUE(conn->Commit().ok());
    EXPECT_EQ(db.graph().checkpoint().id(), checkpoint_before);
  }

  auto no_op_rows = conn->Query(
      "MATCH (:ExplicitCopyNoopEdgeNode)-[r:ExplicitCopyNoopEdge]->"
      "(:ExplicitCopyNoopEdgeNode) RETURN r;",
      "read");
  ASSERT_TRUE(no_op_rows) << no_op_rows.error().ToString();
  EXPECT_EQ(no_op_rows.value().response().row_count(), 0);

  ASSERT_TRUE(conn->BeginTransaction(TransactionMode::kReadWrite).ok());
  ASSERT_TRUE(conn->Query(
      "COPY ExplicitCopyNoopEdge FROM '" + valid_edges.string() +
      "' (FROM='ExplicitCopyNoopEdgeNode', TO='ExplicitCopyNoopEdgeNode', "
      "HEADER=true, DELIMITER=',');"));
  ASSERT_TRUE(conn->Commit().ok());
  EXPECT_EQ(db.graph().checkpoint().id(), checkpoint_before + 1);

  auto valid_rows = conn->Query(
      "MATCH (:ExplicitCopyNoopEdgeNode)-[r:ExplicitCopyNoopEdge]->"
      "(:ExplicitCopyNoopEdgeNode) RETURN r;",
      "read");
  ASSERT_TRUE(valid_rows) << valid_rows.error().ToString();
  EXPECT_EQ(valid_rows.value().response().row_count(), 1);
}

TEST_F(ConnectionTest, ExplicitTransactionMixesPersistentCopyWithDmlAndDdl) {
  const auto people = std::filesystem::path(DB_DIR) / "explicit-copy-mixed.csv";
  const auto empty_people =
      std::filesystem::path(DB_DIR) / "explicit-copy-mixed-empty.csv";
  const auto created_people =
      std::filesystem::path(DB_DIR) / "explicit-copy-created-table.csv";
  const auto rollback_people =
      std::filesystem::path(DB_DIR) / "explicit-copy-mixed-rollback.csv";
  {
    std::ofstream out(people);
    out << "id,age\n1,30\n";
  }
  {
    std::ofstream out(empty_people);
    out << "id,age\n";
  }
  {
    std::ofstream out(created_people);
    out << "id\n10\n";
  }
  {
    std::ofstream out(rollback_people);
    out << "id,age\n5,50\n";
  }

  NeugDBConfig config;
  config.data_dir = DB_DIR;
  config.mode = DBMode::READ_WRITE;
  config.checkpoint_on_close = false;
  {
    NeugDB db;
    ASSERT_TRUE(db.Open(config));
    auto conn = db.Connect();
    ASSERT_TRUE(conn->Query(
        "CREATE NODE TABLE ExplicitCopyMixed(id INT64, age INT32, PRIMARY "
        "KEY(id));",
        "schema"));
    const auto checkpoint_before = db.graph().checkpoint().id();

    ASSERT_TRUE(conn->BeginTransaction(TransactionMode::kReadWrite).ok());
    ASSERT_TRUE(
        conn->Query("CREATE (:ExplicitCopyMixed {id: 2, age: 20});", "insert"));
    ASSERT_TRUE(
        conn->Query("CREATE NODE TABLE ExplicitCreatedBeforeCopy(id INT64, "
                    "PRIMARY KEY(id));",
                    "schema"));
    ASSERT_TRUE(conn->Query("COPY ExplicitCopyMixed FROM '" + people.string() +
                            "' (HEADER=true, DELIMITER=',');"));
    ASSERT_TRUE(conn->Query("COPY ExplicitCreatedBeforeCopy FROM '" +
                            created_people.string() +
                            "' (HEADER=true, DELIMITER=',');"));
    ASSERT_TRUE(conn->Query(
        "MATCH (n:ExplicitCopyMixed {id: 1}) SET n.age = 31;", "update"));
    ASSERT_TRUE(
        conn->Query("CREATE (:ExplicitCopyMixed {id: 3, age: 40});", "insert"));
    ASSERT_TRUE(conn->Query(
        "CREATE INDEX explicit_mixed_index ON ExplicitCopyMixed USING example "
        "(age);",
        "schema"));
    ASSERT_TRUE(
        conn->Query("CREATE NODE TABLE ExplicitCreatedAfterCopy(id INT64, "
                    "PRIMARY KEY(id));",
                    "schema"));
    EXPECT_EQ(db.graph().checkpoint().id(), checkpoint_before)
        << "Mixed writes must remain private until transaction commit.";
    auto private_rows = conn->Query(
        "MATCH (n:ExplicitCopyMixed) RETURN n.id ORDER BY n.id;", "read");
    ASSERT_TRUE(private_rows) << private_rows.error().ToString();
    EXPECT_EQ(private_rows.value().response().row_count(), 3);

    ASSERT_TRUE(conn->Commit().ok());
    const auto mixed_checkpoint = db.graph().checkpoint().id();
    EXPECT_EQ(mixed_checkpoint, checkpoint_before + 1);
    EXPECT_TRUE(
        db.graph().index_manager().GetIndexByName("explicit_mixed_index"));

    // An empty COPY does not force a checkpoint. Ordinary DML in the same
    // transaction remains durable through the normal logical-WAL path.
    ASSERT_TRUE(conn->BeginTransaction(TransactionMode::kReadWrite).ok());
    ASSERT_TRUE(conn->Query("COPY ExplicitCopyMixed FROM '" +
                            empty_people.string() +
                            "' (HEADER=true, DELIMITER=',');"));
    ASSERT_TRUE(
        conn->Query("CREATE (:ExplicitCopyMixed {id: 4, age: 41});", "insert"));
    ASSERT_TRUE(conn->Commit().ok());
    EXPECT_EQ(db.graph().checkpoint().id(), mixed_checkpoint);

    // Rollback discards both the logical mutations and the copied rows.
    ASSERT_TRUE(conn->BeginTransaction(TransactionMode::kReadWrite).ok());
    ASSERT_TRUE(conn->Query(
        "CREATE NODE TABLE ExplicitMixedRollback(id INT64, PRIMARY KEY(id));",
        "schema"));
    ASSERT_TRUE(conn->Query("COPY ExplicitCopyMixed FROM '" +
                            rollback_people.string() +
                            "' (HEADER=true, DELIMITER=',');"));
    ASSERT_TRUE(
        conn->Query("CREATE (:ExplicitCopyMixed {id: 6, age: 60});", "insert"));
    ASSERT_TRUE(conn->Rollback().ok());
    EXPECT_EQ(db.graph().checkpoint().id(), mixed_checkpoint);
    EXPECT_EQ(conn->GetSchema().find("ExplicitMixedRollback"),
              std::string::npos);

    conn->Close();
    db.Close();
  }

  {
    NeugDB db;
    ASSERT_TRUE(db.Open(config));
    auto conn = db.Connect();
    auto rows = conn->Query(
        "MATCH (n:ExplicitCopyMixed) RETURN n.id ORDER BY n.id;", "read");
    ASSERT_TRUE(rows) << rows.error().ToString();
    EXPECT_EQ(rows.value().response().row_count(), 4);
    auto updated = conn->Query(
        "MATCH (n:ExplicitCopyMixed {age: 31}) RETURN n.id;", "read");
    ASSERT_TRUE(updated) << updated.error().ToString();
    EXPECT_EQ(updated.value().response().row_count(), 1);
    auto copied_created =
        conn->Query("MATCH (n:ExplicitCreatedBeforeCopy) RETURN n.id;", "read");
    ASSERT_TRUE(copied_created) << copied_created.error().ToString();
    EXPECT_EQ(copied_created.value().response().row_count(), 1);
    EXPECT_NE(conn->GetSchema().find("ExplicitCreatedAfterCopy"),
              std::string::npos);
    EXPECT_EQ(conn->GetSchema().find("ExplicitMixedRollback"),
              std::string::npos);
    EXPECT_TRUE(
        db.graph().index_manager().GetIndexByName("explicit_mixed_index"));
  }
}

TEST_F(ConnectionTest, ExplicitTransactionDropsCopiedTargets) {
  const auto vertices =
      std::filesystem::path(DB_DIR) / "explicit-copy-drop-vertices.csv";
  const auto empty_vertices =
      std::filesystem::path(DB_DIR) / "explicit-copy-drop-empty.csv";
  const auto edges =
      std::filesystem::path(DB_DIR) / "explicit-copy-drop-edges.csv";
  const auto inferred =
      std::filesystem::path(DB_DIR) / "explicit-copy-drop-inferred.csv";
  {
    std::ofstream out(vertices);
    out << "id\n1\n2\n";
  }
  {
    std::ofstream out(empty_vertices);
    out << "id\n";
  }
  {
    std::ofstream out(edges);
    out << "from,to\n1,2\n";
  }
  {
    std::ofstream out(inferred);
    out << "7|inferred\n";
  }

  NeugDBConfig config;
  config.data_dir = DB_DIR;
  config.mode = DBMode::READ_WRITE;
  config.checkpoint_on_close = false;
  {
    NeugDB db;
    ASSERT_TRUE(db.Open(config));
    auto conn = db.Connect();

    ASSERT_TRUE(conn->Query(
        "CREATE NODE TABLE ExplicitCopyDropNode(id INT64, PRIMARY KEY(id));",
        "schema"));
    ASSERT_TRUE(conn->Query(
        "CREATE NODE TABLE ExplicitCopyKeepNode(id INT64, PRIMARY KEY(id));",
        "schema"));
    auto checkpoint_before = db.graph().checkpoint().id();
    ASSERT_TRUE(conn->BeginTransaction(TransactionMode::kReadWrite).ok());
    ASSERT_TRUE(conn->Query("COPY ExplicitCopyDropNode FROM '" +
                            vertices.string() +
                            "' (HEADER=true, DELIMITER=',');"));
    ASSERT_TRUE(conn->Query("COPY ExplicitCopyKeepNode FROM '" +
                            vertices.string() +
                            "' (HEADER=true, DELIMITER=',');"));
    ASSERT_TRUE(conn->Query("DROP TABLE ExplicitCopyDropNode;", "schema"));
    ASSERT_TRUE(conn->Commit().ok());
    EXPECT_EQ(db.graph().checkpoint().id(), checkpoint_before + 1);
    EXPECT_EQ(conn->GetSchema().find("ExplicitCopyDropNode"),
              std::string::npos);
    auto kept =
        conn->Query("MATCH (n:ExplicitCopyKeepNode) RETURN n.id;", "read");
    ASSERT_TRUE(kept) << kept.error().ToString();
    EXPECT_EQ(kept.value().response().row_count(), 2);

    ASSERT_TRUE(conn->Query(
        "CREATE NODE TABLE ExplicitCopyEdgeNode(id INT64, PRIMARY KEY(id));",
        "schema"));
    ASSERT_TRUE(conn->Query(
        "CREATE REL TABLE ExplicitCopyDropEdge(FROM ExplicitCopyEdgeNode TO "
        "ExplicitCopyEdgeNode);",
        "schema"));
    ASSERT_TRUE(conn->Query("COPY ExplicitCopyEdgeNode FROM '" +
                            vertices.string() +
                            "' (HEADER=true, DELIMITER=',');"));

    checkpoint_before = db.graph().checkpoint().id();
    ASSERT_TRUE(conn->BeginTransaction(TransactionMode::kReadWrite).ok());
    ASSERT_TRUE(
        conn->Query("COPY ExplicitCopyDropEdge FROM '" + edges.string() +
                    "' (FROM='ExplicitCopyEdgeNode', "
                    "TO='ExplicitCopyEdgeNode', HEADER=true, DELIMITER=',');"));
    ASSERT_TRUE(conn->Query("DROP TABLE ExplicitCopyDropEdge;", "schema"));
    ASSERT_TRUE(conn->Commit().ok());
    EXPECT_EQ(db.graph().checkpoint().id(), checkpoint_before + 1);
    EXPECT_NE(conn->GetSchema().find("ExplicitCopyEdgeNode"),
              std::string::npos);
    EXPECT_FALSE(
        conn->Query("MATCH (:ExplicitCopyEdgeNode)-[r:ExplicitCopyDropEdge]->"
                    "(:ExplicitCopyEdgeNode) RETURN r;",
                    "read"));

    ASSERT_TRUE(
        conn->Query("CREATE NODE TABLE ExplicitCopyEndpointNode(id INT64, "
                    "PRIMARY KEY(id));",
                    "schema"));
    ASSERT_TRUE(
        conn->Query("CREATE REL TABLE ExplicitCopyEndpointEdge(FROM "
                    "ExplicitCopyEndpointNode TO ExplicitCopyEndpointNode);",
                    "schema"));
    ASSERT_TRUE(conn->Query("COPY ExplicitCopyEndpointNode FROM '" +
                            vertices.string() +
                            "' (HEADER=true, DELIMITER=',');"));
    checkpoint_before = db.graph().checkpoint().id();
    ASSERT_TRUE(conn->BeginTransaction(TransactionMode::kReadWrite).ok());
    ASSERT_TRUE(conn->Query("COPY ExplicitCopyEndpointEdge FROM '" +
                            edges.string() +
                            "' (FROM='ExplicitCopyEndpointNode', "
                            "TO='ExplicitCopyEndpointNode', HEADER=true, "
                            "DELIMITER=',');"));
    ASSERT_TRUE(conn->Query("DROP TABLE ExplicitCopyEndpointNode;", "schema"));
    ASSERT_TRUE(conn->Commit().ok());
    EXPECT_EQ(db.graph().checkpoint().id(), checkpoint_before + 1);
    EXPECT_EQ(conn->GetSchema().find("ExplicitCopyEndpointNode"),
              std::string::npos);
    EXPECT_FALSE(conn->Query(
        "MATCH (:ExplicitCopyEndpointNode)-[r:ExplicitCopyEndpointEdge]->"
        "(:ExplicitCopyEndpointNode) RETURN r;",
        "read"));

    // COPY-created schema has no CREATE redo, so dropping it must keep the
    // checkpoint requirement even though no finalization target survives.
    checkpoint_before = db.graph().checkpoint().id();
    ASSERT_TRUE(conn->BeginTransaction(TransactionMode::kReadWrite).ok());
    ASSERT_TRUE(conn->Query("COPY ExplicitInferredDrop FROM '" +
                            inferred.string() + "';"));
    ASSERT_TRUE(conn->Query("DROP TABLE ExplicitInferredDrop;", "schema"));
    ASSERT_TRUE(conn->Commit().ok());
    EXPECT_EQ(db.graph().checkpoint().id(), checkpoint_before + 1);
    EXPECT_EQ(conn->GetSchema().find("ExplicitInferredDrop"),
              std::string::npos);

    // A dropped target may be recreated and registered by a later COPY.
    ASSERT_TRUE(conn->Query(
        "CREATE NODE TABLE ExplicitCopyRecreated(id INT64, PRIMARY KEY(id));",
        "schema"));
    checkpoint_before = db.graph().checkpoint().id();
    ASSERT_TRUE(conn->BeginTransaction(TransactionMode::kReadWrite).ok());
    ASSERT_TRUE(conn->Query("COPY ExplicitCopyRecreated FROM '" +
                            vertices.string() +
                            "' (HEADER=true, DELIMITER=',');"));
    ASSERT_TRUE(conn->Query("DROP TABLE ExplicitCopyRecreated;", "schema"));
    ASSERT_TRUE(conn->Query(
        "CREATE NODE TABLE ExplicitCopyRecreated(id INT64, PRIMARY KEY(id));",
        "schema"));
    ASSERT_TRUE(conn->Query("COPY ExplicitCopyRecreated FROM '" +
                            vertices.string() +
                            "' (HEADER=true, DELIMITER=',');"));
    ASSERT_TRUE(conn->Commit().ok());
    EXPECT_EQ(db.graph().checkpoint().id(), checkpoint_before + 1);
    auto recreated =
        conn->Query("MATCH (n:ExplicitCopyRecreated) RETURN n.id;", "read");
    ASSERT_TRUE(recreated) << recreated.error().ToString();
    EXPECT_EQ(recreated.value().response().row_count(), 2);

    // Empty COPY adds no checkpoint-only mutation; DROP remains a WAL commit.
    ASSERT_TRUE(conn->Query(
        "CREATE NODE TABLE ExplicitEmptyCopyDrop(id INT64, PRIMARY KEY(id));",
        "schema"));
    checkpoint_before = db.graph().checkpoint().id();
    ASSERT_TRUE(conn->BeginTransaction(TransactionMode::kReadWrite).ok());
    ASSERT_TRUE(conn->Query("COPY ExplicitEmptyCopyDrop FROM '" +
                            empty_vertices.string() +
                            "' (HEADER=true, DELIMITER=',');"));
    ASSERT_TRUE(conn->Query("DROP TABLE ExplicitEmptyCopyDrop;", "schema"));
    ASSERT_TRUE(conn->Commit().ok());
    EXPECT_EQ(db.graph().checkpoint().id(), checkpoint_before);

    ASSERT_TRUE(
        conn->Query("CREATE NODE TABLE ExplicitCopyDropRollback(id INT64, "
                    "PRIMARY KEY(id));",
                    "schema"));
    ASSERT_TRUE(conn->BeginTransaction(TransactionMode::kReadWrite).ok());
    ASSERT_TRUE(conn->Query("COPY ExplicitCopyDropRollback FROM '" +
                            vertices.string() +
                            "' (HEADER=true, DELIMITER=',');"));
    ASSERT_TRUE(conn->Query("DROP TABLE ExplicitCopyDropRollback;", "schema"));
    ASSERT_TRUE(conn->Rollback().ok());
    auto rolled_back =
        conn->Query("MATCH (n:ExplicitCopyDropRollback) RETURN n.id;", "read");
    ASSERT_TRUE(rolled_back) << rolled_back.error().ToString();
    EXPECT_EQ(rolled_back.value().response().row_count(), 0);

    conn->Close();
    db.Close();
  }

  {
    NeugDB db;
    ASSERT_TRUE(db.Open(config));
    auto conn = db.Connect();
    EXPECT_EQ(conn->GetSchema().find("ExplicitCopyDropNode"),
              std::string::npos);
    EXPECT_NE(conn->GetSchema().find("ExplicitCopyEdgeNode"),
              std::string::npos);
    EXPECT_FALSE(
        conn->Query("MATCH (:ExplicitCopyEdgeNode)-[r:ExplicitCopyDropEdge]->"
                    "(:ExplicitCopyEdgeNode) RETURN r;",
                    "read"));
    EXPECT_EQ(conn->GetSchema().find("ExplicitCopyEndpointNode"),
              std::string::npos);
    EXPECT_EQ(conn->GetSchema().find("ExplicitInferredDrop"),
              std::string::npos);
    EXPECT_EQ(conn->GetSchema().find("ExplicitEmptyCopyDrop"),
              std::string::npos);
    auto kept =
        conn->Query("MATCH (n:ExplicitCopyKeepNode) RETURN n.id;", "read");
    ASSERT_TRUE(kept) << kept.error().ToString();
    EXPECT_EQ(kept.value().response().row_count(), 2);
    auto recreated =
        conn->Query("MATCH (n:ExplicitCopyRecreated) RETURN n.id;", "read");
    ASSERT_TRUE(recreated) << recreated.error().ToString();
    EXPECT_EQ(recreated.value().response().row_count(), 2);
    auto rolled_back =
        conn->Query("MATCH (n:ExplicitCopyDropRollback) RETURN n.id;", "read");
    ASSERT_TRUE(rolled_back) << rolled_back.error().ToString();
    EXPECT_EQ(rolled_back.value().response().row_count(), 0);
  }
}

TEST_F(ConnectionTest, TestReadOnlyConnections) {
  NeugDB db;
  NeugDBConfig config;
  config.data_dir = DB_DIR;
  config.mode = DBMode::READ_ONLY;
  db.Open(config);

  std::vector<std::shared_ptr<Connection>> connections;
  const int num_connections = 5;
  for (int i = 0; i < num_connections; ++i) {
    auto conn = db.Connect();
    EXPECT_NE(conn, nullptr);
    connections.emplace_back(conn);
  }
  // Run DDL query on read-only database should fail
  auto res = connections[0]->Query(
      "CREATE NODE TABLE test_node (id INT64 PRIMARY KEY, name STRING);");
  EXPECT_FALSE(res);
  auto res2 = connections[0]->Query("MATCH(n) return count(n);");
  EXPECT_TRUE(res2);
  // A read-only plan must still be rejected when the caller requests a
  // write transaction mode.
  auto res_read_as_update =
      connections[0]->Query("MATCH(n) return count(n);", "update");
  EXPECT_FALSE(res_read_as_update);
  auto res3 =
      connections[0]->Query("MATCH(n) where n.id = 1 SET n.name = 'Alice';");
  EXPECT_FALSE(res3);

  auto begin_write =
      connections[0]->BeginTransaction(TransactionMode::kReadWrite);
  EXPECT_EQ(begin_write.error_code(), StatusCode::ERR_INVALID_ARGUMENT);
}

TEST_F(ConnectionTest, ReadOnlyConnectionsExecuteConcurrently) {
  NeugDB db;
  NeugDBConfig config;
  config.data_dir = DB_DIR;
  config.mode = DBMode::READ_ONLY;
  db.Open(config);

  constexpr int kConnectionCount = 5;
  constexpr int kQueriesPerConnection = 20;
  std::vector<std::shared_ptr<Connection>> connections;
  for (int i = 0; i < kConnectionCount; ++i) {
    connections.emplace_back(db.Connect());
  }

  std::atomic<int> successful_queries{0};
  std::vector<std::thread> workers;
  for (const auto& connection : connections) {
    workers.emplace_back([connection, &successful_queries]() {
      for (int query_id = 0; query_id < kQueriesPerConnection; ++query_id) {
        if (connection->Query("MATCH (n) RETURN count(n);", "read")) {
          successful_queries.fetch_add(1, std::memory_order_relaxed);
        }
      }
    });
  }
  for (auto& worker : workers) {
    worker.join();
  }

  EXPECT_EQ(successful_queries.load(),
            kConnectionCount * kQueriesPerConnection);
}

#ifndef _WIN32
TEST(ConnectionReadOnlyTest, MultipleProcessesShareDatabase) {
  const auto db_dir =
      std::filesystem::temp_directory_path() /
      ("neug_read_only_process_test_" + std::to_string(::getpid()));
  std::filesystem::remove_all(db_dir);

  NeugDBConfig write_config(db_dir.string(), 1);
  write_config.checkpoint_on_close = true;
  write_config.memory_level = MemoryLevel::kInMemory;
  {
    NeugDB db;
    ASSERT_TRUE(db.Open(write_config));
    auto connection = db.Connect();
    ASSERT_TRUE(connection->Query(
        "CREATE NODE TABLE person(id INT64, PRIMARY KEY(id));", "schema"));
    connection->Close();
    db.Close();
  }

  const auto allocator_marker = db_dir / "runtime" / "read_only_marker";
  ASSERT_TRUE(std::filesystem::is_directory(allocator_marker.parent_path()));
  {
    std::ofstream marker(allocator_marker);
    ASSERT_TRUE(marker.is_open());
    marker << "preserve across read-only opens";
  }
  ASSERT_TRUE(std::filesystem::exists(allocator_marker));

  NeugDBConfig parent_read_config(db_dir.string(), 1);
  parent_read_config.mode = DBMode::READ_ONLY;
  parent_read_config.memory_level = MemoryLevel::kSyncToFile;
  NeugDB parent_reader;
  ASSERT_TRUE(parent_reader.Open(parent_read_config));

  int ready_pipe[2];
  int release_pipe[2];
  ASSERT_EQ(::pipe(ready_pipe), 0);
  ASSERT_EQ(::pipe(release_pipe), 0);

  const auto child = [&]() -> pid_t {
    const pid_t pid = ::fork();
    if (pid != 0) {
      return pid;
    }
    ::close(ready_pipe[0]);
    ::close(release_pipe[1]);
    NeugDBConfig read_config(db_dir.string(), 1);
    read_config.mode = DBMode::READ_ONLY;
    read_config.memory_level = MemoryLevel::kSyncToFile;
    char status = '0';
    NeugDB db;
    try {
      const bool opened = db.Open(read_config);
      auto connection = db.Connect();
      const bool queried =
          connection->Query("MATCH (n:person) RETURN count(n);", "read")
              .has_value();
      status = opened && queried ? '1' : '0';
    } catch (...) {}
    (void) ::write(ready_pipe[1], &status, 1);
    char release = 0;
    (void) ::read(release_pipe[0], &release, 1);
    if (status == '1') {
      db.Close();
    }
    ::_exit(status == '1' ? 0 : 1);
  };

  const auto read_status = [&]() {
    pollfd fd{ready_pipe[0], POLLIN, 0};
    char status = '0';
    if (::poll(&fd, 1, 5000) == 1 && ::read(ready_pipe[0], &status, 1) == 1) {
      return status;
    }
    return '0';
  };

  // Fully open the first reader before starting the second. This ensures the
  // second Checkpoint::Open sees the first process's active runtime files and
  // exercises the cross-process orphan-cleanup race deterministically.
  const pid_t first = child();
  EXPECT_GT(first, 0);
  const char first_ready = read_status();
  EXPECT_EQ(first_ready, '1');

  std::vector<std::filesystem::path> first_runtime_files;
  const auto runtime_dir = db_dir / "runtime";
  for (const auto& epoch : std::filesystem::directory_iterator(runtime_dir)) {
    if (!epoch.is_directory() ||
        !epoch.path().filename().string().starts_with("open-")) {
      continue;
    }
    for (const auto& entry :
         std::filesystem::recursive_directory_iterator(epoch.path())) {
      if (entry.is_regular_file()) {
        first_runtime_files.emplace_back(entry.path());
      }
    }
  }
  EXPECT_FALSE(first_runtime_files.empty());

  const pid_t second = child();
  EXPECT_GT(second, 0);
  ::close(ready_pipe[1]);
  ::close(release_pipe[0]);
  const char second_ready = read_status();
  EXPECT_EQ(second_ready, '1');
  for (const auto& path : first_runtime_files) {
    EXPECT_TRUE(std::filesystem::exists(path));
  }
  EXPECT_TRUE(std::filesystem::exists(allocator_marker));

  // The children were forked while this reader was open. After releasing the
  // parent's lock, their independently reacquired locks must still exclude a
  // writer.
  parent_reader.Close();
  std::string lock_error;
  FileLock writer(db_dir.string());
  EXPECT_FALSE(writer.lock(lock_error, DBMode::READ_WRITE));

  ::close(release_pipe[1]);
  const auto wait_for_child = [](pid_t child_pid) {
    int status = 0;
    for (int attempt = 0; attempt < 50; ++attempt) {
      const auto result = ::waitpid(child_pid, &status, WNOHANG);
      if (result == child_pid || result == -1) {
        return status;
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }
    (void) ::kill(child_pid, SIGKILL);
    (void) ::waitpid(child_pid, &status, 0);
    return status;
  };
  const int first_status = wait_for_child(first);
  const int second_status = wait_for_child(second);
  EXPECT_TRUE(WIFEXITED(first_status));
  EXPECT_EQ(WEXITSTATUS(first_status), 0);
  EXPECT_TRUE(WIFEXITED(second_status));
  EXPECT_EQ(WEXITSTATUS(second_status), 0);
  for (const auto& path : first_runtime_files) {
    EXPECT_FALSE(std::filesystem::exists(path));
  }
  EXPECT_TRUE(std::filesystem::exists(allocator_marker));
  ASSERT_TRUE(writer.lock(lock_error, DBMode::READ_WRITE)) << lock_error;
  writer.unlock();

  ::close(ready_pipe[0]);
  std::filesystem::remove_all(db_dir);
}
#endif

// weakly_canonical normalizes the data directory before locking, so opening
// the same database through a symlink resolves to the same lock-table entry.
#ifndef _WIN32
TEST(ConnectionReadOnlyTest, SymlinkedDirectoryResolvesToSameLockEntry) {
  const auto db_dir =
      std::filesystem::temp_directory_path() /
      ("neug_symlink_lock_db_test_" + std::to_string(::getpid()));
  const auto link_dir =
      std::filesystem::temp_directory_path() /
      ("neug_symlink_lock_link_test_" + std::to_string(::getpid()));
  std::filesystem::remove_all(db_dir);
  std::filesystem::remove_all(link_dir);

  NeugDBConfig write_config(db_dir.string(), 1);
  write_config.checkpoint_on_close = true;
  write_config.memory_level = MemoryLevel::kInMemory;
  {
    NeugDB db;
    ASSERT_TRUE(db.Open(write_config));
    auto connection = db.Connect();
    ASSERT_TRUE(connection->Query(
        "CREATE NODE TABLE person(id INT64, PRIMARY KEY(id));", "schema"));
    connection->Close();
    db.Close();
  }

  std::filesystem::create_directory_symlink(db_dir, link_dir);

  // A writer opened through the real path conflicts with a read-only open
  // through the symlink.
  {
    NeugDB writer;
    ASSERT_TRUE(writer.Open(write_config));

    NeugDBConfig symlink_read_config(link_dir.string(), 1);
    symlink_read_config.mode = DBMode::READ_ONLY;
    symlink_read_config.memory_level = MemoryLevel::kSyncToFile;
    NeugDB symlink_reader;
    EXPECT_THROW(symlink_reader.Open(symlink_read_config),
                 neug::exception::DatabaseLockedException);

    writer.Close();
  }

  // Read-only opens through the real path and the symlink share the lock
  // entry and coexist.
  {
    NeugDBConfig read_config(db_dir.string(), 1);
    read_config.mode = DBMode::READ_ONLY;
    read_config.memory_level = MemoryLevel::kSyncToFile;
    NeugDB first_reader;
    ASSERT_TRUE(first_reader.Open(read_config));

    NeugDBConfig symlink_read_config(link_dir.string(), 1);
    symlink_read_config.mode = DBMode::READ_ONLY;
    symlink_read_config.memory_level = MemoryLevel::kSyncToFile;
    NeugDB second_reader;
    ASSERT_TRUE(second_reader.Open(symlink_read_config));

    auto connection = second_reader.Connect();
    ASSERT_NE(connection, nullptr);
    EXPECT_TRUE(connection->Query("MATCH (n:person) RETURN count(n);", "read"));
    connection->Close();
    second_reader.Close();
    first_reader.Close();
  }

  std::filesystem::remove_all(link_dir);
  std::filesystem::remove_all(db_dir);
}
#endif

// Two processes opening the same database read-only at the same time must
// both succeed: they race on the fcntl lock and on the O_EXCL runtime-file
// reservation, and the retries must converge instead of failing.
#ifndef _WIN32
TEST(ConnectionReadOnlyTest, ConcurrentProcessesOpenDatabaseSimultaneously) {
  const auto db_dir =
      std::filesystem::temp_directory_path() /
      ("neug_concurrent_open_test_" + std::to_string(::getpid()));
  std::filesystem::remove_all(db_dir);

  NeugDBConfig write_config(db_dir.string(), 1);
  write_config.checkpoint_on_close = true;
  write_config.memory_level = MemoryLevel::kInMemory;
  {
    NeugDB db;
    ASSERT_TRUE(db.Open(write_config));
    auto connection = db.Connect();
    ASSERT_TRUE(connection->Query(
        "CREATE NODE TABLE person(id INT64, PRIMARY KEY(id));", "schema"));
    connection->Close();
    db.Close();
  }

  int start_pipe[2];
  ASSERT_EQ(::pipe(start_pipe), 0);

  pid_t children[2];
  for (auto& child_pid : children) {
    const pid_t pid = ::fork();
    ASSERT_GE(pid, 0);
    if (pid == 0) {
      ::close(start_pipe[1]);
      char token = 0;
      // Block until the parent closes the write end, releasing every child
      // at the same moment to start the open race.
      while (::read(start_pipe[0], &token, 1) == -1 && errno == EINTR) {}
      ::close(start_pipe[0]);

      char status = '0';
      try {
        NeugDBConfig read_config(db_dir.string(), 1);
        read_config.mode = DBMode::READ_ONLY;
        read_config.memory_level = MemoryLevel::kSyncToFile;
        NeugDB db;
        const bool opened = db.Open(read_config);
        auto connection = db.Connect();
        const bool queried =
            connection->Query("MATCH (n:person) RETURN count(n);", "read")
                .has_value();
        status = opened && queried ? '1' : '0';
        db.Close();
      } catch (...) {}
      ::_exit(status == '1' ? 0 : 1);
    }
    child_pid = pid;
  }
  ::close(start_pipe[0]);
  // Let both children block on the pipe, then release them simultaneously.
  std::this_thread::sleep_for(std::chrono::milliseconds(100));
  ::close(start_pipe[1]);

  for (const auto child_pid : children) {
    int status = 0;
    ASSERT_EQ(::waitpid(child_pid, &status, 0), child_pid);
    EXPECT_TRUE(WIFEXITED(status));
    EXPECT_EQ(WEXITSTATUS(status), 0);
  }
  std::filesystem::remove_all(db_dir);
}
#endif

// Explicit access_mode=read: read-only CALL is allowed, mutating CALL is not.
TEST_F(ConnectionTest, TestExplicitReadAccessModeForCall) {
  NeugDB db;
  NeugDBConfig config;
  config.data_dir = DB_DIR;
  config.mode = DBMode::READ_WRITE;
  db.Open(config);

  auto conn = db.Connect();
  ASSERT_NE(conn, nullptr);

  auto show_res = conn->Query("CALL SHOW_LOADED_EXTENSIONS();", "read");
  ASSERT_TRUE(show_res) << show_res.error().ToString();

  auto project_res = conn->Query(
      "CALL project_graph('g', ['person'], {'[person, knows, person]': ''});",
      "read");
  ASSERT_FALSE(project_res);
  EXPECT_NE(project_res.error().ToString().find(
                "Write queries are not supported in read-only mode"),
            std::string::npos)
      << project_res.error().ToString();
}

// Regression test for the P2 review (Major-1): the embedded (AP) path
// intentionally retains legacy compatibility — an explicit
// access_mode="insert" query whose plan also reads (MATCH) must still
// execute. The insert-only restriction applies only to the TP path
// (ExecuteTransactionalRequest); see
// NeugDBServiceTest.InsertModeRejectsMixedPlanWithoutSideEffects.
TEST_F(ConnectionTest, ExplicitInsertAccessModeAllowsMixedPlan) {
  NeugDB db;
  NeugDBConfig config;
  config.data_dir = DB_DIR;
  config.mode = DBMode::READ_WRITE;
  db.Open(config);

  auto conn = db.Connect();
  ASSERT_NE(conn, nullptr);

  // MATCH on a non-primary-key property forces a graph scan, so the plan is
  // genuinely read + CREATE — not the atomic key-lookup insert that the
  // analyzer classifies as insert-only. A regression re-introducing the
  // insert-only check into the shared prepareQuery would reject this.
  auto res = conn->Query(
      "MATCH (a:person {name: 'vadas'}), (b:person {name: 'josh'}) "
      "CREATE (a)-[:knows {weight: 7.5}]->(b);",
      "insert");
  ASSERT_TRUE(res) << res.error().ToString();

  auto check = conn->Query(
      "MATCH (a:person {id: 2})-[e:knows]->(b:person {id: 4}) "
      "RETURN e.weight;",
      "read");
  ASSERT_TRUE(check) << check.error().ToString();
  EXPECT_EQ(check.value().response().row_count(), 1);
}

TEST(ConnectionStandaloneTest, PrepareForServingPreservesLoadedExtensions) {
  constexpr const char* db_dir = "/tmp/prepare_for_serving_test";
  std::filesystem::remove_all(db_dir);

  NeugDB db;
  NeugDBConfig config;
  config.data_dir = db_dir;
  config.mode = DBMode::READ_WRITE;
  config.checkpoint_on_close = false;
  db.Open(config);

  auto planner = db.GetPlanner();
  {
    auto scope = db.extension_manager().EnterScope();
    extension::ExtensionAPI::registerFunction<PrepareForServingTestFunctionSet>(
        catalog::CatalogEntryType::TABLE_FUNCTION_ENTRY);
    ASSERT_TRUE(HasPrepareForServingTestFunction());
    ModuleFactory::instance().Register(
        "serving_probe", [] { return std::make_unique<ExampleIndex>(); });
  }

  db.PrepareForServing();
  EXPECT_EQ(planner, db.GetPlanner());
  {
    auto scope = db.extension_manager().EnterScope();
    EXPECT_TRUE(HasPrepareForServingTestFunction());
    EXPECT_NE(ModuleFactory::instance().Create("serving_probe"), nullptr);
  }

  db.Close();
  std::filesystem::remove_all(db_dir);
}

// Test Parameterized Query
TEST_F(ConnectionTest, TestParameterizedQuery) {
  NeugDB db;
  NeugDBConfig config;
  config.data_dir = DB_DIR;
  config.mode = DBMode::READ_WRITE;

  db.Open(config);

  auto conn = db.Connect();
  EXPECT_NE(conn, nullptr);

  InitParameterizedQueryData(conn);

  rapidjson::Document parameters(rapidjson::kObjectType);
  parameters.AddMember("person_id", 1, parameters.GetAllocator());
  parameters.AddMember("increment", 5, parameters.GetAllocator());
  auto res = conn->Query(
      "MATCH (n:PERSON2 {id: $person_id}) SET n.id2 = n.id2 + "
      "$increment;",
      "update", parameters);
  ASSERT_TRUE(res) << res.error().ToString();
  LOG(INFO) << res.value().ToString();

  ASSERT_TRUE(
      conn->Query("MATCH (a:PERSON2 {id: 1}), (b:PERSON2 {id: 2}) "
                  "CREATE (a)-[:atomic_knows {since: 1}]->(b);",
                  "insert"));
  rapidjson::Document edge_parameters(rapidjson::kObjectType);
  edge_parameters.AddMember("increment", 2, edge_parameters.GetAllocator());
  res = conn->Query(
      "MATCH (:PERSON2)-[e:atomic_knows]->(:PERSON2) "
      "SET e.since = e.since + $increment;",
      "update", edge_parameters);
  ASSERT_TRUE(res) << res.error().ToString();

  rapidjson::Document invalid_parameters(rapidjson::kArrayType);
  res =
      conn->Query("MATCH (n:PERSON2) RETURN n.id;", "read", invalid_parameters);
  ASSERT_FALSE(res);
  EXPECT_EQ(res.error().error_code(), StatusCode::ERR_INVALID_ARGUMENT);
}

TEST_F(ConnectionTest, StructEdgeBindingIgnoresUnrelatedPropertyTypes) {
  NeugDB db;
  NeugDBConfig config;
  config.data_dir = DB_DIR;
  config.mode = DBMode::READ_WRITE;
  db.Open(config);
  auto conn = db.Connect();
  for (const auto& statement :
       {"CREATE NODE TABLE StructEndpoint(id INT64, PRIMARY KEY(id));",
        "CREATE REL TABLE StructTarget(FROM StructEndpoint TO StructEndpoint, "
        "payload STRUCT(inner STRUCT(y INT64)));",
        "CREATE REL TABLE StructOther(FROM StructEndpoint TO StructEndpoint, "
        "payload STRUCT(inner STRUCT(z INT64)));",
        "CREATE REL TABLE StructScalar(FROM StructEndpoint TO StructEndpoint, "
        "payload INT64);",
        "CREATE (:StructEndpoint {id: 1}), (:StructEndpoint {id: 2});",
        "MATCH (a:StructEndpoint {id: 1}), (b:StructEndpoint {id: 2}) "
        "CREATE (a)-[:StructTarget {payload: CAST({inner: {y: 11}}, "
        "'STRUCT(inner STRUCT(y INT64))')}]->(b);"}) {
    auto result = conn->Query(statement);
    ASSERT_TRUE(result) << statement << ": " << result.error().ToString();
  }

  auto result = conn->Query(
      "MATCH (:StructEndpoint)-[e:StructTarget]->(:StructEndpoint) "
      "RETURN e.payload.inner.y;",
      "read");
  ASSERT_TRUE(result) << result.error().ToString();
  ASSERT_EQ(result.value().response().row_count(), 1);
  EXPECT_EQ(result.value().response().arrays(0).int64_array().values(0), 11);
}

TEST_F(ConnectionTest, TestConnectionQueryResult) {
  NeugDB db;
  NeugDBConfig config;
  config.data_dir = DB_DIR;
  config.mode = DBMode::READ_ONLY;
  db.Open(config);

  auto conn = db.Connect();
  EXPECT_NE(conn, nullptr);

  auto res = conn->Query("MATCH (n:person) RETURN n.id ORDER BY n.id;");
  EXPECT_TRUE(res);
  const auto& res_value = res.value();
  std::vector<int64_t> ids;
  auto table = res_value.response();
  auto id_column = table.arrays(0).int64_array();
  for (int64_t i = 0; i < id_column.values_size(); ++i) {
    ids.push_back(id_column.values(i));
  }
  EXPECT_EQ(ids.size(), 4);
  std::vector<int64_t> expected_ids = {1, 2, 4, 6};
  EXPECT_EQ(ids, expected_ids);
}

TEST_F(ConnectionTest,
       ApMutationCheckpointRoundTripRotatesWalAndUsesBaselineTimestamp) {
  NeugDBConfig config;
  config.data_dir = DB_DIR;
  config.mode = DBMode::READ_WRITE;
  config.checkpoint_on_close = false;

  {
    NeugDB db;
    db.Open(config);
    auto connection = db.Connect();
    ASSERT_TRUE(connection->Query(
        "CREATE (:person {id: 10001, name: 'ap-timestamp', age: 1});"));
    ASSERT_TRUE(
        connection->Query("MATCH (a:person {id: 10001}), (b:person {id: 1}) "
                          "CREATE (a)-[:knows {weight: 9.0}]->(b);"));
    ASSERT_TRUE(connection->Query("CHECKPOINT;"));
    ASSERT_TRUE(connection->Query(
        "CREATE (:person {id: 10002, name: 'ap-after-checkpoint', age: 2});"));
    db.Close();
  }

  {
    NeugDB reopened;
    reopened.Open(config);
    auto connection = reopened.Connect();
    auto result = connection->Query(
        "MATCH (a:person {id: 10001})-[e:knows]->(b:person {id: 1}) "
        "RETURN e.weight;",
        "read");
    ASSERT_TRUE(result) << result.error().ToString();
    EXPECT_EQ(result.value().response().row_count(), 1);

    auto post_checkpoint_result = connection->Query(
        "MATCH (n:person {id: 10002}) RETURN n.name;", "read");
    ASSERT_TRUE(post_checkpoint_result)
        << post_checkpoint_result.error().ToString();
    EXPECT_EQ(post_checkpoint_result.value().response().row_count(), 1);

    // Explicit AP CHECKPOINT dumps/reopens without advancing a durable WAL
    // timeline. Both vertex and edge mutations must therefore remain visible
    // from the baseline timestamp restored on process restart.
    SnapshotGuard snapshot(reopened.graph_snapshot_store());
    StorageReadInterface storage(snapshot.get().view(), 0);
    const auto person_label = storage.schema().get_vertex_label_id("person");
    vid_t vertex_id = 0;
    EXPECT_TRUE(
        storage.GetVertexIndex(person_label, Value::INT64(10001), vertex_id));
  }
}

}  // namespace test

}  // namespace neug
