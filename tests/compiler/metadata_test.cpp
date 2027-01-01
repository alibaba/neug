/**
 * Copyright 2020 Alibaba Group Holding Limited.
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

#include <barrier>
#include <future>
#include <memory>
#include <type_traits>
#include <utility>

#include "gopt_test.h"
#include "neug/compiler/main/option_config.h"
#include "neug/compiler/planner/operator/logical_get_v.h"
#include "neug/compiler/planner/operator/scan/logical_scan_node_table.h"
#include "neug/storages/graph/graph_stats.h"
#include "neug/utils/exception/exception.h"

namespace neug {
namespace gopt {

namespace {
// Check each method separately so even one accidental mutator on a
// compilation view fails the build.
template <class T>
constexpr bool hasRegistrationAPI() {
  return requires { &T::createType; }
  || requires { &T::addFunction; }
  || requires { &T::dropFunction; }
  || requires { &T::addFunctionWithSignature; }
  || requires { &T::addRule; };
}

template <class T>
constexpr bool hasSchemaAPI() {
  return requires(T & c) { c.containsTable("person"); }
  || requires(T & c) { c.hasGraphEntry("people"); };
}

static_assert(hasRegistrationAPI<catalog::CatalogRegistry>());
static_assert(!hasRegistrationAPI<catalog::CatalogView>());
static_assert(hasSchemaAPI<catalog::CatalogView>());
static_assert(!hasSchemaAPI<catalog::CatalogRegistry>());
static_assert(!std::is_copy_constructible_v<catalog::CatalogRegistry>);
static_assert(!std::is_default_constructible_v<catalog::CatalogView>);
static_assert(std::is_trivially_copyable_v<catalog::CatalogView>);
}  // namespace

class MetaDataTest : public GOptTest {
 public:
  std::string schemaData = getGOptResource("schema/ldbc_schema.yaml");
  std::string statsData = getGOptResource("stats/ldbc_0.1_statistics.json");

  common::cardinality_t getTableCard(main::ClientContext* ctx,
                                     const std::string& tableName) {
    auto catalog = ctx->getCatalog();
    auto tableEntry = catalog->getTableCatalogEntry(tableName);
    return ctx->getGraphStats().getTableCardinality(tableEntry);
  }
};

TEST_F(MetaDataTest, CatalogViewResolvesRelationshipGroups) {
  auto schemaResult = Schema::LoadFromYamlNode(YAML::Load(schemaData));
  ASSERT_TRUE(schemaResult) << schemaResult.error().ToString();
  auto schema = std::move(schemaResult).value();
  catalog::CatalogView view(database->getCatalogRegistry(), schema);
  auto entry = view.getTableCatalogEntry("KNOWS");
  auto knowsEntry = static_cast<EdgeSchema*>(entry);
  ASSERT_EQ("KNOWS", knowsEntry->edge_label_name);
  ASSERT_EQ(8, knowsEntry->getLabelId());
  ASSERT_EQ(1, knowsEntry->getSrcTableID());
  ASSERT_EQ(1, knowsEntry->getDstTableID());
  auto groupEntry = view.getRelGroupEntry("HASCREATOR");
  ASSERT_EQ(2, groupEntry.size());
  std::vector<
      std::tuple<common::table_id_t, common::table_id_t, common::table_id_t>>
      expected = {
          {2, 0, 1},  // COMMENT -> PERSON
          {3, 0, 1}   // POST -> PERSON
      };
  for (auto hasCreatorEntry : groupEntry) {
    auto triplet = std::make_tuple(hasCreatorEntry->getSrcTableID(),
                                   hasCreatorEntry->getLabelId(),
                                   hasCreatorEntry->getDstTableID());
    auto it = std::find(expected.begin(), expected.end(), triplet);
    ASSERT_TRUE(it != expected.end())
        << "Unexpected triplet: {" << std::get<0>(triplet) << ", "
        << std::get<1>(triplet) << ", " << std::get<2>(triplet) << "}";
  }
}

TEST_F(MetaDataTest, GStorageManager) {
  auto schemaResult = Schema::LoadFromYamlNode(YAML::Load(schemaData));
  ASSERT_TRUE(schemaResult) << schemaResult.error().ToString();
  auto schema = std::move(schemaResult).value();
  main::CompilationContext compilation(*database, GraphStats(schema, ""));
  main::ClientContext ctx(compilation);
  auto& catalog = *ctx.getCatalog();
  const auto& storageManager = ctx.getGraphStats();
  auto entry = catalog.getTableCatalogEntry("KNOWS");
  ASSERT_EQ(storageManager.getTableCardinality(entry), 1);
  auto entry2 = catalog.getTableCatalogEntry("COMMENT");
  ASSERT_EQ(storageManager.getTableCardinality(entry2), 1);
  auto entry3 = catalog.getTableCatalogEntry("HASCREATOR_COMMENT_PERSON");
  ASSERT_EQ(storageManager.getTableCardinality(entry3), 1);
}

TEST_F(MetaDataTest, EdgeTableIdDoesNotTruncateToVertexLabel) {
  auto schema = Schema::LoadFromYamlNode(
      YAML::Load(getGOptResource("schema/modern_schema.yaml")));
  ASSERT_TRUE(schema) << schema.error().ToString();
  GraphStats stats(*schema, getGOptResource("stats/modern_stats.json"));

  // The created edge (257) and the software vertex (1) share a low byte.
  EXPECT_EQ(stats.getTable(1), 3u);
  EXPECT_EQ(stats.getTable(257, SchemaEntryType::REL), 4u);
  EXPECT_EQ(stats.getTable(257), 4u);
}

TEST_F(MetaDataTest, ExtensionAccessorsBorrowTheCompilationServices) {
  auto schema = Schema::LoadFromYamlNode(
      YAML::Load(getGOptResource("schema/modern_schema.yaml")));
  ASSERT_TRUE(schema) << schema.error().ToString();
  main::CompilationContext compilation(*database, GraphStats(*schema, ""));
  main::ClientContext client(compilation);
  const auto& catalog = std::as_const(compilation).getCatalog();
  EXPECT_EQ(client.getCatalog(), &catalog);
  EXPECT_EQ(client.getMemoryManager(), &compilation.getMemoryManager());
  EXPECT_EQ(client.getMemoryManager(), database->getMemoryManager());

  // Both the extension API and the compiler must resolve the pinned schema.
  planner::LogicalScanNodeTable scan(nullptr, {0}, {});
  auto from_extension = scan.getNodeType(client.getCatalog());
  auto from_compiler = scan.getNodeType(catalog);
  ASSERT_EQ(from_compiler->nodeTables.size(), 1u);
  EXPECT_EQ(from_compiler->nodeTables.front(),
            catalog.getTableCatalogEntry("person"));
  EXPECT_EQ(from_extension->nodeTables, from_compiler->nodeTables);

  scan.setExtraInfo(std::make_unique<planner::PrimaryKeyScanInfo>(
      nullptr, ::common::Logical::EQ));
  const auto key = scan.getPrimaryKey(catalog);
  const auto extension_key = scan.getPrimaryKey(client.getCatalog());
  ASSERT_TRUE(key);
  ASSERT_TRUE(extension_key);
  EXPECT_EQ(key->key, "id");
  EXPECT_EQ(extension_key->key, key->key);
}

TEST(CatalogCompatibilityTest, EmptyScansDoNotRequireACatalog) {
  planner::LogicalScanNodeTable scan(nullptr, {}, {});
  planner::LogicalGetV get_v(nullptr, {}, {}, planner::GetVOpt::ITSELF, nullptr,
                             nullptr, nullptr);
  EXPECT_TRUE(scan.getNodeType(nullptr)->nodeTables.empty());
  EXPECT_TRUE(get_v.getNodeType(nullptr)->nodeTables.empty());
  EXPECT_FALSE(scan.getPrimaryKey(nullptr));
}

TEST_F(MetaDataTest, BindingResolvesExactOverloadsInItsOwnRegistry) {
  main::ClientContext client(getCompilation());
  const auto& view = *client.getCatalog();
  static_assert(std::is_same_v<decltype(view.getFunctionWithSignature("ABS()")),
                               const function::Function*>);
  const auto& overloads = database->getCatalogRegistry()
                              .getFunctionEntry("ABS")
                              ->constCast<catalog::FunctionCatalogEntry>()
                              .getFunctionSet();
  ASSERT_GT(overloads.size(), 1u);

  // A nested extension scope must not redirect an existing binding callback.
  main::MetadataManager other;
  ExtensionScope nested(other);
  for (const auto& overload : overloads) {
    EXPECT_EQ(view.getFunctionWithSignature(overload->signatureName),
              overload.get());
  }
  EXPECT_THROW(view.getFunctionWithSignature("ABS()"),
               exception::CatalogException);
}

TEST_F(MetaDataTest, RegistrationVisibilityFollowsTheDatabase) {
  main::MetadataManager other;
  Schema schema;
  main::CompilationContext first(*database, GraphStats(schema, ""));
  main::CompilationContext second(other, GraphStats(schema, ""));
  database->getCatalogRegistry().createType(
      "local_type", common::DataType(common::DataTypeId::kInt64));
  EXPECT_TRUE(first.getCatalog().containsType("local_type"));
  EXPECT_FALSE(second.getCatalog().containsType("local_type"));
  EXPECT_NE(first.getCatalog().getFunctionEntry("count"),
            second.getCatalog().getFunctionEntry("count"));
}

TEST_F(MetaDataTest, ConcurrentCompilationsResolveTheirOwnProjectedGraph) {
  auto before = Schema::LoadFromYamlNode(
      YAML::Load(getGOptResource("schema/modern_schema.yaml")));
  auto after = Schema::LoadFromYamlNode(
      YAML::Load(getGOptResource("schema/modern_schema_v2.yaml")));
  ASSERT_TRUE(before);
  ASSERT_TRUE(after);
  ProjectedGraphEntry original, updated;
  original.vertexInfos.push_back({"person", ""});
  updated.vertexInfos.push_back({"person_v2", ""});
  ASSERT_TRUE(before->AddGraphEntry("people", original).ok());
  ASSERT_TRUE(after->AddGraphEntry("people", updated).ok());

  const auto* count = database->getCatalogRegistry().getFunctionEntry("count");
  std::barrier ready(2);
  const std::string updatedStats =
      R"({"vertex_type_statistics":[{"type_name":"person","count":42}]})";
  auto check = [&](const Schema& schema, bool newer) {
    ExtensionScope local(*database);
    main::CompilationContext context(
        *database, GraphStats(schema, newer ? updatedStats : ""));
    main::ClientContext client(context);
    ready.arrive_and_wait();
    const auto& view = *client.getCatalog();
    EXPECT_EQ(view.getFunctionEntry("count"), count);
    EXPECT_EQ(view.containsTable("person_v2"), newer);
    EXPECT_EQ(getTableCard(&client, "person"), newer ? 42 : 1);
    auto graph = view.getGraphEntry("people");
    ASSERT_TRUE(graph);
    EXPECT_EQ(**graph, newer ? updated : original);
  };
  auto older = std::async(std::launch::async, [&] { check(*before, false); });
  check(*after, true);
  older.get();
}

TEST_F(MetaDataTest, CompilationViewsKeepIndependentSchemasAndStatistics) {
  auto before = Schema::LoadFromYamlNode(
      YAML::Load(getGOptResource("schema/modern_schema.yaml")));
  auto after = Schema::LoadFromYamlNode(
      YAML::Load(getGOptResource("schema/modern_schema_v2.yaml")));
  ASSERT_TRUE(before);
  ASSERT_TRUE(after);
  main::CompilationContext first(*database, GraphStats(*before, ""));
  main::ClientContext a(first);
  auto* person = a.getCatalog()->getTableCatalogEntry("person");
  ASSERT_NE(person, nullptr);
  EXPECT_EQ(getTableCard(&a, "person"), 1);
  EXPECT_EQ(getTableCard(&a, "software"), 1);
  EXPECT_EQ(getTableCard(&a, "created"), 1);
  EXPECT_EQ(getTableCard(&a, "knows"), 1);

  // Vertex and edge entry IDs overlap. Neither a different table nor a
  // different compilation should inherit the count for person.
  main::CompilationContext second(
      *database,
      GraphStats(
          *after,
          R"({"vertex_type_statistics":[{"type_name":"person","count":42}]})"));
  main::ClientContext b(second);
  EXPECT_EQ(getTableCard(&b, "person"), 42);
  EXPECT_EQ(getTableCard(&b, "person_v2"), 1);
  EXPECT_EQ(getTableCard(&b, "knows"), 1);
  EXPECT_EQ(getTableCard(&b, "knows_v2_person_person"), 1);
  EXPECT_EQ(getTableCard(&b, "knows_v2_person_person_v2"), 1);
  EXPECT_NE(a.getCatalog(), b.getCatalog());
  auto* count = database->getCatalogRegistry().getFunctionEntry("count");
  EXPECT_EQ(a.getCatalog()->getFunctionEntry("count"), count);
  EXPECT_EQ(b.getCatalog()->getFunctionEntry("count"), count);
  EXPECT_EQ(a.getMemoryManager(), b.getMemoryManager());
  EXPECT_EQ(a.getCatalog()->getTableCatalogEntry("person"), person);
  EXPECT_EQ(getTableCard(&a, "person"), 1);
}

}  // namespace gopt
}  // namespace neug
