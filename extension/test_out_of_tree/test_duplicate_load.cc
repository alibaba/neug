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

#include <dlfcn.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <functional>
#include <future>
#include <stdexcept>
#include <string>

#include <gtest/gtest.h>

#include "neug/compiler/extension/extension_api.h"
#include "neug/compiler/extension/extension_manager.h"
#include "neug/compiler/optimizer/logical_rule.h"
#include "neug/execution/execute/query_cache.h"
#include "neug/main/execution_slot.h"
#include "neug/main/neug_db.h"
#include "test_helpers.h"

namespace {

using GetInitCountFunc = uint64_t (*)();

TEST(ExtensionLoad, DuplicateQueryInitializesExtensionOnce) {
  ASSERT_EQ(
      setenv("NEUG_EXTENSION_HOME_PYENV", TEST_OUT_OF_TREE_EXTENSION_HOME, 1),
      0);

  const auto db_path = std::filesystem::temp_directory_path() /
                       "neug_duplicate_extension_load_test";
  std::filesystem::remove_all(db_path);

  neug::NeugDB db;
  ASSERT_TRUE(db.Open(db_path.string()));
  auto conn = db.Connect();
  ASSERT_NE(conn, nullptr);

  void* handle = dlopen(TEST_OUT_OF_TREE_EXTENSION_PATH, RTLD_NOW | RTLD_LOCAL);
  ASSERT_NE(handle, nullptr) << dlerror();
  dlerror();
  auto get_init_count =
      reinterpret_cast<GetInitCountFunc>(dlsym(handle, "GetInitCount"));
  const char* symbol_error = dlerror();
  ASSERT_EQ(symbol_error, nullptr)
      << "Failed to resolve GetInitCount: " << symbol_error;
  ASSERT_NE(get_init_count, nullptr);
  const auto before = get_init_count();

  auto first_load = conn->Query("LOAD test_out_of_tree;");
  ASSERT_TRUE(first_load.has_value()) << first_load.error().ToString();

  auto duplicate_load = conn->Query("LOAD test_out_of_tree;");
  ASSERT_TRUE(duplicate_load.has_value()) << duplicate_load.error().ToString();

  EXPECT_EQ(get_init_count(), before + 1);
  dlclose(handle);

  conn.reset();
  db.Close();
  std::filesystem::remove_all(db_path);
}

// Keep the test library mapped even if Init throws. This also allows the
// test to control the exact point between registration and successful LOAD.
class ExtensionPublication : public ::testing::Test {
 protected:
  using SetHook = void (*)(void (*)());
  inline static std::function<void()> hook;
  void* handle = nullptr;
  SetHook set_hook = nullptr;
  neug::NeugDB db;
  std::shared_ptr<neug::Connection> conn;

  void SetUp() override {
    ASSERT_EQ(
        setenv("NEUG_EXTENSION_HOME_PYENV", TEST_OUT_OF_TREE_EXTENSION_HOME, 1),
        0);
    handle = dlopen(TEST_OUT_OF_TREE_EXTENSION_PATH, RTLD_NOW | RTLD_LOCAL);
    ASSERT_NE(handle, nullptr) << dlerror();
    set_hook = reinterpret_cast<SetHook>(dlsym(handle, "SetInitHook"));
    ASSERT_NE(set_hook, nullptr);
    set_hook([] {
      if (hook)
        hook();
    });
    neug::NeugDBConfig config(":memory:", 2);
    config.auto_load_extension = false;
    ASSERT_TRUE(db.Open(config));
    conn = db.Connect();
    ASSERT_TRUE(
        conn->Query("CREATE NODE TABLE person(id INT64, PRIMARY KEY(id));"));
  }

  void TearDown() override {
    if (set_hook)
      set_hook(nullptr);
    hook = {};
    conn.reset();
    db.Close();
    if (handle)
      dlclose(handle);
  }

  void checkVisible(bool expected) {
    auto scope = db.extension_manager().EnterScope();
    EXPECT_EQ(neug::main::MetadataRegistry::getCatalog()->containsFunction(
                  "TEST_ECHO_PARAM"),
              expected);
    EXPECT_EQ(
        neug::extension::ExtensionAPI::getLoadedExtensionsSnapshot().contains(
            "test_out_of_tree"),
        expected);
    EXPECT_EQ(
        conn->Query("CALL TEST_ECHO_PARAM('probe') RETURN value;").has_value(),
        expected);
  }
};

TEST_F(ExtensionPublication, FailedInitLeavesNoRegistrationsAndCanRetry) {
  auto scope = db.extension_manager().EnterScope();
  auto* catalog = neug::main::MetadataRegistry::getCatalog();
  const std::string query = "MATCH (n:person) RETURN n.id;";
  auto graph = db.graph_snapshot_store().CurrentPlanningGeneration();
  ASSERT_TRUE(conn->Query(query));
  auto plan = db.GetQueryCache()->Lookup(graph, query);
  ASSERT_NE(plan, nullptr);
  hook = [] {
    neug::main::MetadataRegistry::getCatalog()->createType(
        "probe_type", neug::common::DataType(neug::common::DataTypeId::kInt64));
    neug::extension::ExtensionAPI::registerFileSystem(
        "probe", [](const auto&) { return nullptr; });
    throw std::runtime_error("injected Init failure");
  };
  auto load = conn->Query("LOAD test_out_of_tree;");
  ASSERT_FALSE(load);
  EXPECT_NE(load.error().ToString().find("injected Init failure"),
            std::string::npos);
  EXPECT_FALSE(db.extension_manager().IsLoaded("test_out_of_tree"));
  checkVisible(false);
  EXPECT_FALSE(catalog->containsType("probe_type"));
  neug::reader::FileSchema file;
  file.protocol = "probe";
  EXPECT_THROW(neug::main::MetadataRegistry::getVFS()->Provide(file),
               std::exception);
  ASSERT_TRUE(conn->Query(query));
  EXPECT_EQ(db.GetQueryCache()->Lookup(graph, query), plan);
  hook = {};
  ASSERT_TRUE(conn->Query("LOAD test_out_of_tree;"));
  checkVisible(true);
}

TEST_F(ExtensionPublication, CannotRemoveAnExistingFunction) {
  auto scope = db.extension_manager().EnterScope();
  auto* catalog = neug::main::MetadataRegistry::getCatalog();
  ASSERT_TRUE(catalog->containsFunction("count"));
  auto* original = catalog->getFunctionEntry("count");
  hook = [] {
    neug::main::MetadataRegistry::getCatalog()->dropFunction("count");
  };
  auto load = conn->Query("LOAD test_out_of_tree;");
  ASSERT_FALSE(load);
  EXPECT_NE(load.error().ToString().find("cannot remove or replace"),
            std::string::npos)
      << load.error().ToString();
  checkVisible(false);
  EXPECT_EQ(catalog->getFunctionEntry("count"), original);
  hook = {};
  ASSERT_TRUE(conn->Query("LOAD test_out_of_tree;"));
  EXPECT_EQ(catalog->getFunctionEntry("count"), original);
}

TEST_F(ExtensionPublication, OtherReaderCannotSeeUnfinishedInit) {
  std::promise<void> registered;
  std::promise<void> resume;
  auto gate = resume.get_future().share();
  hook = [&] {
    registered.set_value();
    if (gate.wait_for(std::chrono::seconds(15)) != std::future_status::ready)
      throw std::runtime_error("timed out waiting for test reader");
  };
  auto load = std::async(std::launch::async, [&] {
    return db.extension_manager().LoadExtension("test_out_of_tree");
  });
  auto status = registered.get_future().wait_for(std::chrono::seconds(10));
  EXPECT_EQ(status, std::future_status::ready);
  if (status == std::future_status::ready)
    checkVisible(false);
  resume.set_value();
  ASSERT_TRUE(load.get());
  checkVisible(true);
}

struct CountingRule : public neug::optimizer::LogicalRule {
  inline static std::atomic<int> calls{0};
  static constexpr const char* name = "test_load_count";
  void rewrite(neug::main::ClientContext*,
               neug::planner::LogicalPlan*) override {
    ++calls;
  }
};

TEST_F(ExtensionPublication, RuleOnlyLoadInvalidatesLocalAndSharedPlans) {
  const std::string local = "MATCH (n:person) RETURN n.id;";
  const std::string shared = "MATCH (n:person) RETURN n.id AS shared_id;";
  ASSERT_TRUE(conn->Query(local));
  ASSERT_TRUE(conn->Query(shared));
  auto graph = db.graph_snapshot_store().CurrentPlanningGeneration();
  ASSERT_NE(db.GetQueryCache()->Lookup(graph, shared), nullptr);
  hook = [] {
    neug::extension::ExtensionAPI::registerRule<CountingRule>(
        neug::catalog::CatalogEntryType::RULE_ENTRY);
  };
  ASSERT_TRUE(conn->Query("LOAD test_out_of_tree;"));
  CountingRule::calls = 0;
  ASSERT_TRUE(conn->Query(local));
  EXPECT_GT(CountingRule::calls.load(), 0) << "old L1 plan reused";
  ASSERT_TRUE(conn->Query("LOAD test_out_of_tree;"));
  CountingRule::calls = 0;
  ASSERT_TRUE(conn->Query(local));
  EXPECT_EQ(CountingRule::calls.load(), 0) << "duplicate LOAD flushed L1";
  conn->Close();
  conn = db.Connect();
  CountingRule::calls = 0;
  ASSERT_TRUE(conn->Query(shared));
  EXPECT_GT(CountingRule::calls.load(), 0) << "old L2 plan reused";
  CountingRule::calls = 0;
  ASSERT_TRUE(conn->Query("MATCH (n:person) RETURN n.id AS uncached;"));
  EXPECT_GT(CountingRule::calls.load(), 0) << "control query must run the rule";
}

TEST_F(CApiTest, ProjectedGraphPlanIsRecompiledAfterLoad) {
  ASSERT_EQ(
      setenv("NEUG_EXTENSION_HOME_PYENV", TEST_OUT_OF_TREE_EXTENSION_HOME, 1),
      0);
  Contacts();
  Query(
      "CALL project_graph('contacts', {'Person':'n.age >= 18'}, "
      "{'[Person,KNOWS,Person]':'r.since >= 2000'})");
  auto read = [&](bool expect_miss) {
    bool missed = false;
    neug::SetQueryCacheMissHookForTest([&](uint64_t) { missed = true; });
    auto status = neug_connection_read_graph(
        connection, S("contacts"), {}, {},
        [](const neug_graph_view*, void*, neug_error**) -> neug_status {
          return NEUG_OK;
        },
        nullptr, &error);
    neug::SetQueryCacheMissHookForTest({});
    C_OK(status);
    EXPECT_EQ(missed, expect_miss);
  };
  read(true);
  read(false);
  Query("LOAD test_out_of_tree;");
  read(true);
  read(false);
  Query("LOAD test_out_of_tree;");
  read(false);
}

}  // namespace
