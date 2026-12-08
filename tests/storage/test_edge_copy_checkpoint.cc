/** Copyright 2020 Alibaba Group Holding Limited.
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

#include <gtest/gtest.h>
#include <filesystem>
#include <fstream>
#include <memory>
#include <optional>
#include <string>
#include <vector>
#ifdef _WIN32
#include <process.h>
#define getpid _getpid
#else
#include <unistd.h>
#endif

#include "column_assertions.h"
#include "neug/main/connection.h"
#include "neug/main/neug_db.h"
#include "neug/storages/graph/edge_table.h"
#include "neug/storages/graph/property_graph.h"

namespace neug::test {

class EdgeCopyCheckpointTest : public ::testing::TestWithParam<bool> {
 protected:
  void SetUp() override {
    dir_ = std::filesystem::temp_directory_path() /
           (std::string("edge_copy_checkpoint_") + std::to_string(::getpid()) +
            (GetParam() ? "_multi" : "_single"));
    std::filesystem::remove_all(dir_);
    std::filesystem::create_directories(dir_);
    config_.data_dir = (dir_ / "db").string();
    config_.checkpoint_on_close = false;
    config_.checkpoint_on_recovery = false;
    ASSERT_TRUE(db_.Open(config_));
    conn_ = db_.Connect();
  }
  void TearDown() override {
    if (conn_) {
      conn_->Close();
    }
    db_.Close();
    std::filesystem::remove_all(dir_);
  }
  void Query(const std::string& query) {
    auto result = conn_->Query(query);
    ASSERT_TRUE(result) << query << ": " << result.error().ToString();
  }
  void Copy(const std::string& table, const std::string& file,
            const std::string& data) {
    auto path = dir_ / file;
    std::ofstream(path) << data;
    Query("COPY " + table + " FROM '" + path.generic_string() +
          "' (header = false)");
  }
  void Reopen() {
    conn_->Close();
    db_.Close();
    ASSERT_TRUE(db_.Open(config_));
    conn_ = db_.Connect();
  }
  void ExpectState(bool dirty) {
    CheckpointManifest manifest;
    manifest.Load(db_.graph().checkpoint().manifest_path());
    auto key = EdgeTable::ScalarKey("person", "knows", "person",
                                    "csr_needs_compaction");
    EXPECT_EQ(manifest.GetScalarAs<bool>(key), std::optional<bool>(dirty));
  }
  void ExpectRows(bool appended) {
    auto result =
        conn_->Query(std::string("MATCH (a:person)-[e:knows]->(b:person) "
                                 "RETURN a.id, b.id, e.weight") +
                     (GetParam() ? ", e.note" : "") + " ORDER BY a.id, b.id");
    ASSERT_TRUE(result) << result.error().ToString();
    const auto& response = result.value().response();
    ASSERT_EQ(response.row_count(), appended ? 4 : 3);
    AssertInt64Column(response, 0,
                      appended ? std::vector<int64_t>{1, 1, 3, 4}
                               : std::vector<int64_t>{1, 3, 4});
    AssertInt64Column(response, 1,
                      appended ? std::vector<int64_t>{2, 3, 4, 1}
                               : std::vector<int64_t>{2, 4, 1});
    AssertInt64Column(response, 2,
                      appended ? std::vector<int64_t>{75, 200, 80, 90}
                               : std::vector<int64_t>{75, 80, 90});
    if (GetParam()) {
      AssertStringColumn(response, 3,
                         appended ? std::vector<std::string>{"a", "e", "c", "d"}
                                  : std::vector<std::string>{"a", "c", "d"});
    }
    auto reverse = conn_->Query(
        "MATCH (b:person)<-[e:knows]-(a:person) RETURN sum(e.weight)");
    ASSERT_TRUE(reverse) << reverse.error().ToString();
    AssertInt64Column(reverse.value().response(), 0, {appended ? 445 : 245});
  }
  void ExpectInitialRows() {
    auto result =
        conn_->Query(std::string("MATCH (a:person)-[e:knows]->(b:person) "
                                 "RETURN a.id, b.id, e.weight") +
                     (GetParam() ? ", e.note" : "") + " ORDER BY a.id, b.id");
    ASSERT_TRUE(result) << result.error().ToString();
    const auto& response = result.value().response();
    ASSERT_EQ(response.row_count(), 3);
    AssertInt64Column(response, 0, {1, 2, 3});
    AssertInt64Column(response, 1, {2, 3, 4});
    AssertInt64Column(response, 2, {50, 100, 80});
    if (GetParam()) {
      AssertStringColumn(response, 3, {"a", "b", "c"});
    }
  }
  std::filesystem::path dir_;
  NeugDBConfig config_;
  NeugDB db_;
  std::shared_ptr<Connection> conn_;
};

TEST_P(EdgeCopyCheckpointTest, DirectCsvCopyWithInheritedMutationsAndReopen) {
  Query("CREATE NODE TABLE person(id INT64, PRIMARY KEY(id))");
  Query(std::string(
            "CREATE REL TABLE knows(FROM person TO person, weight INT64") +
        (GetParam() ? ", note STRING)" : ")"));
  Copy("person", "people.csv", "1\n2\n3\n4\n");
  Copy("knows", "edges.csv",
       GetParam() ? "1|2|50|a\n2|3|100|b\n3|4|80|c\n"
                  : "1|2|50\n2|3|100\n3|4|80\n");
  ExpectState(false);
  ExpectInitialRows();
  Reopen();
  ExpectState(false);
  ExpectInitialRows();
  Query("MATCH (:person {id:1})-[e:knows]->(:person {id:2}) SET e.weight=75");
  Query("MATCH (:person {id:2})-[e:knows]->(:person {id:3}) DELETE e");
  Query(std::string("MATCH (a:person {id:4}), (b:person {id:1}) "
                    "CREATE (a)-[:knows {weight:90") +
        (GetParam() ? ", note:'d'" : "") + "}]->(b)");
  ExpectRows(false);

  // COPY to another table persists ordinary edge mutations without finalizing
  // this edge table. The next COPY reuses its modules and scalar unchanged.
  Query("CREATE NODE TABLE other(id INT64, PRIMARY KEY(id))");
  Copy("other", "other1.csv", "1\n");
  ExpectState(true);
  Copy("other", "other2.csv", "2\n");
  ExpectState(true);
  Reopen();
  ExpectState(true);
  ExpectRows(false);

  // Finalizing a timestamp-zero append must still remove inherited tombstones
  // and normalize inherited ordinary writes in both CSR directions.
  Copy("knows", "append.csv", GetParam() ? "1|3|200|e\n" : "1|3|200\n");
  ExpectState(false);
  ExpectRows(true);
  Reopen();
  ExpectState(false);
  ExpectRows(true);
}

INSTANTIATE_TEST_SUITE_P(BundledAndUnbundled, EdgeCopyCheckpointTest,
                         ::testing::Values(false, true));

}  // namespace neug::test
