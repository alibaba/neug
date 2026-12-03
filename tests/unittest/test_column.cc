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

#include <gtest/gtest.h>
#include <atomic>
#include <chrono>
#include <cmath>
#include <cstring>
#include <filesystem>
#include <future>
#include <map>
#include <memory>
#include <thread>

#include "neug/common/columns/edge_columns.h"
#include "neug/common/types/value.h"
#include "neug/compiler/common/type_utils.h"
#include "neug/compiler/common/vector/value_vector.h"
#include "neug/compiler/function/cast/vector_cast_functions.h"
#include "neug/compiler/gopt/g_type_converter.h"
#include "neug/storages/checkpoint.h"
#include "neug/storages/checkpoint_manager.h"
#include "neug/utils/exception/exception.h"
#include "neug/utils/pb_utils.h"
#include "neug/utils/property/array_column.h"
#include "neug/utils/property/column.h"
#include "neug/utils/property/list_property_column.h"
#include "neug/utils/property/struct_property_column.h"
#include "neug/utils/property/types.h"
#include "neug/utils/property/vec_column.h"
#include "neug/utils/serialization/in_archive.h"
#include "neug/utils/serialization/out_archive.h"
#include "neug/utils/yaml_utils.h"
#include "unittest/utils.h"

namespace neug {
namespace test {

namespace {

// Test data for int32 column
static const std::vector<int32_t> kInt32TestData = {10, 20, 30, 40, 50};

// Test data for string column
static const std::vector<std::string_view> kStringTestData = {
    "hello", "world", "test", "cow", "verify"};

struct ColumnCowSignature {
  size_t element_num{0};
  int64_t value_sum{0};
  size_t first_element_size{0};
};

// Build signature for int32 column
ColumnCowSignature build_column_signature(const TypedColumn<int32_t>& col) {
  ColumnCowSignature sig;
  sig.element_num = col.size();
  for (size_t i = 0; i < col.size(); ++i) {
    sig.value_sum += col.get_view(i);
  }
  if (col.size() > 0) {
    sig.first_element_size = sizeof(int32_t);
  }
  return sig;
}

// Build signature for string column
ColumnCowSignature build_column_signature(
    const TypedColumn<std::string_view>& col) {
  ColumnCowSignature sig;
  sig.element_num = col.size();
  for (size_t i = 0; i < col.size(); ++i) {
    auto view = col.get_view(i);
    // Sum the first character code of each string for verification
    if (!view.empty()) {
      sig.value_sum += static_cast<int32_t>(view[0]);
    }
  }
  if (col.size() > 0) {
    sig.first_element_size = col.get_view(0).size();
  }
  return sig;
}

void expect_signature_eq(const ColumnCowSignature& lhs,
                         const ColumnCowSignature& rhs) {
  EXPECT_EQ(lhs.element_num, rhs.element_num);
  EXPECT_EQ(lhs.value_sum, rhs.value_sum);
  EXPECT_EQ(lhs.first_element_size, rhs.first_element_size);
}

// Regression test for #1100: a DataType built from a bare DataTypeId (e.g. a
// function parameter type placeholder such as PROPERTIES's LIST argument) has
// no ExtraTypeInfo. ToString() must degrade gracefully instead of
// dereferencing a null type_info_, which previously segfaulted the process
// while rendering the "supported inputs" binder error for single-argument
// properties(n).
TEST(DataTypeToStringTest, BareNestedTypeWithoutExtraInfoDoesNotCrash) {
  EXPECT_EQ(DataType(DataTypeId::kList).ToString(), "LIST");
  EXPECT_EQ(DataType(DataTypeId::kArray).ToString(), "ARRAY");
  EXPECT_EQ(DataType(DataTypeId::kMap).ToString(), "MAP");
  EXPECT_EQ(DataType(DataTypeId::kStruct).ToString(), "STRUCT");
  // Sanity check: fully-specified nested types still render their children.
  EXPECT_EQ(DataType::List(DataType::INT32).ToString(), "LIST<INT32>");
}

#ifndef NDEBUG
TEST(ArrayValueTest, ConstructorValidatesPayloadShapeInDebug) {
  auto array_type = DataType::Array(DataType::INT32, 2);

  auto build_invalid_array_wrong_size = [&array_type]() {
    std::vector<Value> values;
    values.emplace_back(Value::INT32(1));
    auto value = Value::ARRAY(array_type, std::move(values));
    (void) value;
  };

  auto build_invalid_array_wrong_type = [&array_type]() {
    std::vector<Value> values;
    values.emplace_back(Value::INT32(1));
    values.emplace_back(Value::INT64(2));
    auto value = Value::ARRAY(array_type, std::move(values));
    (void) value;
  };

  EXPECT_THROW(build_invalid_array_wrong_size(),
               exception::InvalidArgumentException);
  EXPECT_THROW(build_invalid_array_wrong_type(),
               exception::InvalidArgumentException);
}
#endif

// Apply mutations to int32 column
void apply_column_mutations(TypedColumn<int32_t>& col) {
  if (col.size() > 0) {
    col.set_value(0, 999);  // Modify first element
    if (col.size() > 1) {
      col.set_value(1, 888);  // Modify second element
    }
  }
}

// Apply mutations to string column
void apply_column_mutations(TypedColumn<std::string_view>& col) {
  if (col.size() > 0) {
    col.set_value(0, "mutated");  // Modify first element
    if (col.size() > 1) {
      col.set_value(1, "changed");  // Modify second element
    }
  }
}

template <typename ELEMENT_T, MemoryLevel OPEN_LEVEL,
          MemoryLevel MATERIALIZE_LEVEL>
struct ColumnMaterializeLevelCase {
  using ElementType = ELEMENT_T;
  static constexpr MemoryLevel kOpenLevel = OPEN_LEVEL;
  static constexpr MemoryLevel kMaterializeLevel = MATERIALIZE_LEVEL;
};

using Int32Cases = ::testing::Types<
    ColumnMaterializeLevelCase<int32_t, MemoryLevel::kInMemory,
                               MemoryLevel::kInMemory>,
    ColumnMaterializeLevelCase<int32_t, MemoryLevel::kInMemory,
                               MemoryLevel::kHugePagePreferred>,
    ColumnMaterializeLevelCase<int32_t, MemoryLevel::kInMemory,
                               MemoryLevel::kSyncToFile>,
    ColumnMaterializeLevelCase<int32_t, MemoryLevel::kHugePagePreferred,
                               MemoryLevel::kInMemory>,
    ColumnMaterializeLevelCase<int32_t, MemoryLevel::kHugePagePreferred,
                               MemoryLevel::kHugePagePreferred>,
    ColumnMaterializeLevelCase<int32_t, MemoryLevel::kHugePagePreferred,
                               MemoryLevel::kSyncToFile>,
    ColumnMaterializeLevelCase<int32_t, MemoryLevel::kSyncToFile,
                               MemoryLevel::kInMemory>,
    ColumnMaterializeLevelCase<int32_t, MemoryLevel::kSyncToFile,
                               MemoryLevel::kHugePagePreferred>,
    ColumnMaterializeLevelCase<int32_t, MemoryLevel::kSyncToFile,
                               MemoryLevel::kSyncToFile>>;

using StringCases = ::testing::Types<
    ColumnMaterializeLevelCase<std::string_view, MemoryLevel::kInMemory,
                               MemoryLevel::kInMemory>,
    ColumnMaterializeLevelCase<std::string_view, MemoryLevel::kInMemory,
                               MemoryLevel::kHugePagePreferred>,
    ColumnMaterializeLevelCase<std::string_view, MemoryLevel::kInMemory,
                               MemoryLevel::kSyncToFile>,
    ColumnMaterializeLevelCase<std::string_view,
                               MemoryLevel::kHugePagePreferred,
                               MemoryLevel::kInMemory>,
    ColumnMaterializeLevelCase<std::string_view,
                               MemoryLevel::kHugePagePreferred,
                               MemoryLevel::kHugePagePreferred>,
    ColumnMaterializeLevelCase<std::string_view,
                               MemoryLevel::kHugePagePreferred,
                               MemoryLevel::kSyncToFile>,
    ColumnMaterializeLevelCase<std::string_view, MemoryLevel::kSyncToFile,
                               MemoryLevel::kInMemory>,
    ColumnMaterializeLevelCase<std::string_view, MemoryLevel::kSyncToFile,
                               MemoryLevel::kHugePagePreferred>,
    ColumnMaterializeLevelCase<std::string_view, MemoryLevel::kSyncToFile,
                               MemoryLevel::kSyncToFile>>;

template <typename CASE_T>
class TypedColumnInt32CowTest : public ::testing::Test {
 protected:
  void SetUp() override {
    temp_dir_ =
        std::filesystem::temp_directory_path() /
        ("typed_column_int32_cow_" +
         std::to_string(
             std::chrono::steady_clock::now().time_since_epoch().count()) +
         "_" + GetTestName());
    if (std::filesystem::exists(temp_dir_)) {
      std::filesystem::remove_all(temp_dir_);
    }
    std::filesystem::create_directories(temp_dir_);
    checkpoint_mgr_.Open(temp_dir_.string());
  }

  void TearDown() override {
    if (std::filesystem::exists(temp_dir_)) {
      std::filesystem::remove_all(temp_dir_);
    }
  }

  std::shared_ptr<Checkpoint> create_checkpoint() {
    return make_checkpoint(checkpoint_mgr_);
  }

 private:
  std::string GetTestName() const {
    const testing::TestInfo* const test_info =
        testing::UnitTest::GetInstance()->current_test_info();
    return std::string(test_info->name());
  }

 protected:
  CheckpointManager checkpoint_mgr_;
  std::filesystem::path temp_dir_;
};

TYPED_TEST_SUITE(TypedColumnInt32CowTest, Int32Cases);

TYPED_TEST(TypedColumnInt32CowTest, ResizeCloneWithoutDetach) {
  auto ckp = this->create_checkpoint();
  TypedColumn<int32_t> original;
  original.Open(*ckp, ModuleDescriptor(), TypeParam::kOpenLevel);
  original.resize(4, Value::INT32(42));
  const auto* original_data = original.data();
  auto module = original.Clone();
  auto* clone = static_cast<TypedColumn<int32_t>*>(module.get());
  clone->resize(4);
  EXPECT_EQ(clone->data(), original_data);
  clone->resize(32, Value::INT32(7));
  EXPECT_EQ(original.size(), 4);
  EXPECT_EQ(original.data(), original_data);
  EXPECT_NE(clone->data(), original_data);
  clone->set_value(0, 99);
  EXPECT_EQ(original.get_view(0), 42);
  EXPECT_EQ(clone->get_view(31), 7);
}

TYPED_TEST(TypedColumnInt32CowTest, CowIsolationAndDumpOpenMatrix) {
  TypedColumn<int32_t> original;
  auto base_ckp = this->create_checkpoint();
  original.Open(*base_ckp, ModuleDescriptor(), TypeParam::kOpenLevel);
  original.resize(kInt32TestData.size());
  for (size_t i = 0; i < kInt32TestData.size(); ++i) {
    original.set_value(i, kInt32TestData[i]);
  }

  auto original_before = build_column_signature(original);

  auto cow_module = original.Clone();
  auto* cow = dynamic_cast<TypedColumn<int32_t>*>(cow_module.get());
  ASSERT_NE(cow, nullptr);
  // Detach detaches IDataContainer so writes to cow don't affect
  // original.
  cow->Detach(*base_ckp, TypeParam::kMaterializeLevel);

  apply_column_mutations(*cow);
  auto cow_after = build_column_signature(*cow);

  auto original_after_cow_mutation = build_column_signature(original);
  expect_signature_eq(original_after_cow_mutation, original_before);

  apply_column_mutations(original);
  auto original_after_self_mutation = build_column_signature(original);
  EXPECT_NE(original_after_self_mutation.value_sum, original_before.value_sum);

  auto cow_after_original_mutation = build_column_signature(*cow);
  expect_signature_eq(cow_after_original_mutation, cow_after);

  auto dump_ckp = this->create_checkpoint();
  auto cow_desc = dump_module_descriptor(*cow, *dump_ckp, "int32_column");
  TypedColumn<int32_t> reopened;
  reopened.Open(*dump_ckp, cow_desc, MemoryLevel::kInMemory);
  auto reopened_sig = build_column_signature(reopened);
  expect_signature_eq(reopened_sig, cow_after);
}

template <typename CASE_T>
class TypedColumnStringCowTest : public ::testing::Test {
 protected:
  void SetUp() override {
    temp_dir_ =
        std::filesystem::temp_directory_path() /
        ("typed_column_string_cow_" +
         std::to_string(
             std::chrono::steady_clock::now().time_since_epoch().count()) +
         "_" + GetTestName());
    if (std::filesystem::exists(temp_dir_)) {
      std::filesystem::remove_all(temp_dir_);
    }
    std::filesystem::create_directories(temp_dir_);
    checkpoint_mgr_.Open(temp_dir_.string());
  }

  void TearDown() override {
    if (std::filesystem::exists(temp_dir_)) {
      std::filesystem::remove_all(temp_dir_);
    }
  }

  std::shared_ptr<Checkpoint> create_checkpoint() {
    return make_checkpoint(checkpoint_mgr_);
  }

 private:
  std::string GetTestName() const {
    const testing::TestInfo* const test_info =
        testing::UnitTest::GetInstance()->current_test_info();
    return std::string(test_info->name());
  }

 protected:
  CheckpointManager checkpoint_mgr_;
  std::filesystem::path temp_dir_;
};

TYPED_TEST_SUITE(TypedColumnStringCowTest, StringCases);

TYPED_TEST(TypedColumnStringCowTest, ResizeAfterMove) {
  auto ckp = this->create_checkpoint();
  StringColumn original;
  original.Open(*ckp, ModuleDescriptor(), TypeParam::kOpenLevel);
  original.resize(4, size_t{1024});
  original.set_value(0, "before move");
  StringColumn moved(std::move(original));
  EXPECT_EQ(moved.get_view(0), "before move");
  ASSERT_NO_THROW(moved.resize(32, size_t{4096}));
  moved.set_value(31, "after move");
  EXPECT_EQ(moved.size(), 32);
  EXPECT_EQ(moved.get_view(0), "before move");
  EXPECT_EQ(moved.get_view(31), "after move");
  EXPECT_GE(moved.available_space(), 4096 - std::string("after move").size());
}

TYPED_TEST(TypedColumnStringCowTest, ResizeCloneWithoutDetach) {
  auto ckp = this->create_checkpoint();
  StringColumn original;
  original.Open(*ckp, ModuleDescriptor(), TypeParam::kOpenLevel);
  original.resize(4, size_t{1024});
  original.set_value(0, "original");
  const auto old_available = original.available_space();
  const auto* old_bytes = original.get_view(0).data();
  auto module = original.Clone();
  auto* clone = static_cast<StringColumn*>(module.get());
  clone->resize(32, size_t{0});
  EXPECT_EQ(clone->get_view(0).data(),
            old_bytes);  // No payload copy for row-only growth.
  EXPECT_EQ(original.size(), 4);
  SetResizeFailureCountdownForTest(
      1);  // Item allocation succeeds, byte allocation fails.
  EXPECT_THROW(clone->resize(64, size_t{4096}), std::bad_alloc);
  SetResizeFailureCountdownForTest(-1);
  EXPECT_EQ(clone->size(), 32);
  EXPECT_EQ(clone->get_view(0), "original");
  clone->resize(64, size_t{4096});
  EXPECT_EQ(original.available_space(), old_available);
  EXPECT_EQ(original.get_view(0).data(), old_bytes);
  EXPECT_NE(clone->get_view(0).data(), old_bytes);
  EXPECT_EQ(clone->get_view(0), "original");
}

TYPED_TEST(TypedColumnStringCowTest, CowIsolationAndDumpOpenMatrix) {
  TypedColumn<std::string_view> original;
  auto base_ckp = this->create_checkpoint();
  original.Open(*base_ckp, ModuleDescriptor(), TypeParam::kOpenLevel);
  original.resize(kStringTestData.size());
  for (size_t i = 0; i < kStringTestData.size(); ++i) {
    original.set_value(i, kStringTestData[i]);
  }

  auto original_before = build_column_signature(original);

  auto cow_module = original.Clone();
  auto* cow = dynamic_cast<TypedColumn<std::string_view>*>(cow_module.get());
  ASSERT_NE(cow, nullptr);
  // Detach detaches IDataContainer so writes to cow don't affect
  // original.
  cow->Detach(*base_ckp, TypeParam::kMaterializeLevel);

  apply_column_mutations(*cow);
  auto cow_after = build_column_signature(*cow);

  auto original_after_cow_mutation = build_column_signature(original);
  expect_signature_eq(original_after_cow_mutation, original_before);

  apply_column_mutations(original);
  auto original_after_self_mutation = build_column_signature(original);
  EXPECT_NE(original_after_self_mutation.value_sum, original_before.value_sum);

  auto cow_after_original_mutation = build_column_signature(*cow);
  expect_signature_eq(cow_after_original_mutation, cow_after);

  auto dump_ckp = this->create_checkpoint();
  auto cow_desc = dump_module_descriptor(*cow, *dump_ckp, "string_column");
  TypedColumn<std::string_view> reopened;
  reopened.Open(*dump_ckp, cow_desc, MemoryLevel::kInMemory);
  auto reopened_sig = build_column_signature(reopened);
  expect_signature_eq(reopened_sig, cow_after);
}

TEST(StringColumnTest, CopyItemDoesNotAppendPayload) {
  auto temp_dir =
      std::filesystem::temp_directory_path() /
      ("string_column_copy_item_" +
       std::to_string(
           std::chrono::steady_clock::now().time_since_epoch().count()));
  std::filesystem::remove_all(temp_dir);
  std::filesystem::create_directories(temp_dir);
  CheckpointManager checkpoint_mgr;
  checkpoint_mgr.Open(temp_dir.string());
  auto ckp = make_checkpoint(checkpoint_mgr);

  StringColumn column;
  column.Open(*ckp, ModuleDescriptor{}, MemoryLevel::kInMemory);
  column.resize(3);
  column.set_value(0, "dead");
  column.set_value(1, "keep-one");
  column.set_value(2, "keep-two");

  auto available_space = column.available_space();
  column.copy_item(0, 1);
  column.copy_item(1, 2);
  column.shrink_items(2);
  EXPECT_EQ(column.available_space(), available_space);
  EXPECT_EQ(column.size(), 2);
  EXPECT_EQ(column.get_view(0), "keep-one");
  EXPECT_EQ(column.get_view(1), "keep-two");

  std::filesystem::remove_all(temp_dir);
}

TEST(ArrayColumnTest, SetAnyRequiresArrayValue) {
  auto temp_dir =
      std::filesystem::temp_directory_path() /
      ("array_column_set_any_" +
       std::to_string(
           std::chrono::steady_clock::now().time_since_epoch().count()));
  if (std::filesystem::exists(temp_dir)) {
    std::filesystem::remove_all(temp_dir);
  }
  std::filesystem::create_directories(temp_dir);

  CheckpointManager checkpoint_mgr;
  checkpoint_mgr.Open(temp_dir.string());
  auto ckp = make_checkpoint(checkpoint_mgr);

  auto array_type = DataType::Array(DataType::INT32, 2);
  ArrayColumn column(array_type);
  column.Open(*ckp, ModuleDescriptor(), MemoryLevel::kInMemory);
  column.resize(1);

  std::vector<Value> list_values = {Value::INT32(1), Value::INT32(2)};
  auto list_value = Value::LIST(DataType::INT32, std::move(list_values));
  EXPECT_THROW({ column.set_any(0, list_value, true); },
               exception::InvalidArgumentException);

  std::vector<Value> array_values = {Value::INT32(3), Value::INT32(4)};
  auto array_value = Value::ARRAY(array_type, std::move(array_values));
  EXPECT_NO_THROW({ column.set_any(0, array_value, true); });

  auto stored = column.get_any(0);
  ASSERT_EQ(stored.type(), array_type);
  const auto& stored_values = ArrayValue::GetChildren(stored);
  ASSERT_EQ(stored_values.size(), 2);
  EXPECT_EQ(stored_values[0].GetValue<int32_t>(), 3);
  EXPECT_EQ(stored_values[1].GetValue<int32_t>(), 4);

  std::filesystem::remove_all(temp_dir);
}

TEST(ListPropertyColumnTest, RecursiveLifecycle) {
  auto temp_dir =
      std::filesystem::temp_directory_path() /
      ("list_property_column_recursive_" +
       std::to_string(
           std::chrono::steady_clock::now().time_since_epoch().count()));
  std::filesystem::remove_all(temp_dir);
  std::filesystem::create_directories(temp_dir);
  CheckpointManager checkpoint_mgr;
  checkpoint_mgr.Open(temp_dir.string());
  auto ckp = make_checkpoint(checkpoint_mgr);

  auto string_list_type = DataType::List(DataType::VARCHAR);
  auto pair_type = DataType::Array(string_list_type, 2);
  auto outer_type = DataType::List(pair_type);
  auto strings = [&](std::initializer_list<const char*> values) {
    std::vector<Value> children;
    for (auto value : values) {
      children.push_back(Value::STRING(value));
    }
    return Value::LIST(DataType::VARCHAR, std::move(children));
  };
  auto pair = [&](Value lhs, Value rhs) {
    std::vector<Value> children;
    children.push_back(std::move(lhs));
    children.push_back(std::move(rhs));
    return Value::ARRAY(pair_type, std::move(children));
  };
  auto outer = [&](std::vector<Value> values) {
    return Value::LIST(pair_type, std::move(values));
  };

  ListPropertyColumn column(outer_type);
  column.Open(*ckp, ModuleDescriptor{}, MemoryLevel::kInMemory);
  column.resize(2);
  auto initial = outer({pair(strings({"a"}), strings({})),
                        pair(strings({"b", "c"}), strings({"d"}))});
  column.set_any(0, initial, true);
  column.set_any(1, outer({}), true);
  EXPECT_EQ(column.get_any(0), initial);
  EXPECT_EQ(ListValue::GetChildren(column.get_any(1)).size(), 0);

  auto clone_module = column.Clone();
  auto* clone = dynamic_cast<ListPropertyColumn*>(clone_module.get());
  ASSERT_NE(clone, nullptr);
  clone->Detach(*ckp, MemoryLevel::kInMemory);
  auto clone_value = outer({pair(strings({"x", "y"}), strings({"z"}))});
  clone->set_any(0, clone_value, true);
  EXPECT_EQ(column.get_any(0), initial);
  EXPECT_EQ(clone->get_any(0), clone_value);

  auto final_value = outer({pair(strings({}), strings({"last"}))});
  clone->set_any(0, final_value, true);
  CheckpointManifest manifest;
  clone->Dump(*ckp, manifest, "list");
  ListPropertyColumn reopened;
  reopened.Open(*ckp, manifest, *manifest.FindModule("list"),
                MemoryLevel::kInMemory);
  EXPECT_EQ(reopened.list_type(), outer_type);
  EXPECT_EQ(reopened.get_any(0), final_value);
  EXPECT_EQ(ListValue::GetChildren(reopened.get_any(1)).size(), 0);

  std::filesystem::remove_all(temp_dir);
}

TEST(ListPropertyColumnTest, ConcurrentAppendUsesDisjointRanges) {
  auto temp_dir =
      std::filesystem::temp_directory_path() /
      ("list_cas_" +
       std::to_string(
           std::chrono::steady_clock::now().time_since_epoch().count()));
  std::filesystem::create_directories(temp_dir);
  CheckpointManager manager;
  manager.Open(temp_dir.string());
  auto ckp = make_checkpoint(manager);
  ListPropertyColumn column(DataType::List(DataType::INT64));
  column.Open(*ckp, ModuleDescriptor{}, MemoryLevel::kInMemory);
  constexpr size_t rows = 4096;
  column.resize(rows + 1);
  // Leave spare element capacity via the existing exclusive update path.
  column.set_any(0,
                 Value::LIST(DataType::INT64,
                             std::vector<Value>(rows * 4, Value::INT64(-1))),
                 true);
  column.set_any(0, Value::LIST(DataType::INT64, {Value::INT64(-1)}), true);
  auto payload = [](size_t row) {
    return Value::LIST(DataType::INT64,
                       {Value::INT64(row), Value::INT64(row + 10000),
                        Value::INT64(row + 20000)});
  };
  std::atomic<int> ready{0};
  std::vector<std::future<void>> workers;
  for (size_t worker = 0; worker < 4; ++worker) {
    workers.push_back(std::async(std::launch::async, [&, worker] {
      ready.fetch_add(1);
      while (ready.load() != 4)
        std::this_thread::yield();
      for (size_t row = worker + 1; row <= rows; row += 4)
        column.set_any(row, payload(row), false);
    }));
  }
  for (auto& worker : workers)
    worker.get();
  for (size_t row = 1; row <= rows; ++row) {
    ASSERT_EQ(column.get_any(row), payload(row)) << "row=" << row;
  }
  std::filesystem::remove_all(temp_dir);
}

TEST(ListPropertyColumnTest, FailedReservationDoesNotConsumeCapacity) {
  auto temp_dir =
      std::filesystem::temp_directory_path() /
      ("list_cas_capacity_" +
       std::to_string(
           std::chrono::steady_clock::now().time_since_epoch().count()));
  std::filesystem::create_directories(temp_dir);
  CheckpointManager manager;
  manager.Open(temp_dir.string());
  auto ckp = make_checkpoint(manager);
  ListPropertyColumn column(DataType::List(DataType::INT64));
  column.Open(*ckp, ModuleDescriptor{}, MemoryLevel::kInMemory);
  column.resize(3);
  auto three = Value::LIST(DataType::INT64,
                           {Value::INT64(1), Value::INT64(2), Value::INT64(3)});
  auto two = Value::LIST(DataType::INT64, {Value::INT64(4), Value::INT64(5)});
  column.set_any(0, three, true);  // tail=3, capacity=3
  column.set_any(0, Value::LIST(DataType::INT64, {Value::INT64(9)}),
                 true);  // tail=4, capacity=6
  EXPECT_THROW(column.set_any(1, three, false), std::exception);
  EXPECT_THROW(column.set_any(1, three, false), std::exception);
  EXPECT_TRUE(ListValue::GetChildren(column.get_any(1)).empty());
  EXPECT_NO_THROW(column.set_any(1, two, false));
  EXPECT_EQ(column.get_any(1), two);
  EXPECT_THROW(column.set_any(2, two, false), std::exception);
  std::filesystem::remove_all(temp_dir);
}

TEST(ListPropertyColumnTest, DumpCompactsByPhysicalOffset) {
  auto temp_dir =
      std::filesystem::temp_directory_path() /
      ("list_property_column_in_place_compaction_" +
       std::to_string(
           std::chrono::steady_clock::now().time_since_epoch().count()));
  std::filesystem::remove_all(temp_dir);
  std::filesystem::create_directories(temp_dir);
  CheckpointManager checkpoint_mgr;
  checkpoint_mgr.Open(temp_dir.string());
  auto ckp = make_checkpoint(checkpoint_mgr);

  auto list_type = DataType::List(DataType::INT32);
  auto list = [](std::initializer_list<int32_t> values) {
    std::vector<Value> children;
    for (auto value : values) {
      children.push_back(Value::INT32(value));
    }
    return Value::LIST(DataType::INT32, std::move(children));
  };

  ListPropertyColumn column(list_type);
  column.Open(*ckp, ModuleDescriptor{}, MemoryLevel::kInMemory);
  column.resize(3);
  column.set_any(0, list({10}), true);
  column.set_any(1, list({20, 21}), true);
  column.set_any(0, list({30, 31, 32}), true);

  CheckpointManifest manifest;
  column.Dump(*ckp, manifest, "list");

  ListPropertyColumn reopened;
  reopened.Open(*ckp, manifest, *manifest.FindModule("list"),
                MemoryLevel::kInMemory);
  EXPECT_EQ(reopened.get_any(0), list({30, 31, 32}));
  EXPECT_EQ(reopened.get_any(1), list({20, 21}));
  EXPECT_TRUE(ListValue::GetChildren(reopened.get_any(2)).empty());

  std::filesystem::remove_all(temp_dir);
}

TEST(ListPropertyColumnTest, ResizeDefaultAndTypeContract) {
  auto temp_dir =
      std::filesystem::temp_directory_path() /
      ("list_property_column_resize_" +
       std::to_string(
           std::chrono::steady_clock::now().time_since_epoch().count()));
  std::filesystem::remove_all(temp_dir);
  std::filesystem::create_directories(temp_dir);
  CheckpointManager checkpoint_mgr;
  checkpoint_mgr.Open(temp_dir.string());
  auto ckp = make_checkpoint(checkpoint_mgr);

  auto list_type = DataType::List(DataType::INT32);
  auto list = [](std::initializer_list<int32_t> values) {
    std::vector<Value> children;
    for (auto value : values) {
      children.push_back(Value::INT32(value));
    }
    return Value::LIST(DataType::INT32, std::move(children));
  };

  ListPropertyColumn column(list_type);
  column.Open(*ckp, ModuleDescriptor{}, MemoryLevel::kInMemory);
  column.resize(3);
  for (size_t i = 0; i < column.size(); ++i) {
    EXPECT_TRUE(ListValue::GetChildren(column.get_any(i)).empty());
  }

  column.set_any(0, list({1, 2}), true);
  column.set_any(0, list({3, 4}), false);
  EXPECT_EQ(column.get_any(0), list({3, 4}));
  column.set_any(0, list({5}), true);
  EXPECT_EQ(column.get_any(0), list({5}));
  column.set_any(0, list({}), true);
  EXPECT_TRUE(ListValue::GetChildren(column.get_any(0)).empty());
  column.set_any(1, list({6}), false);
  EXPECT_EQ(column.get_any(1), list({6}));
  column.set_any(1, Value(list_type), true);
  EXPECT_TRUE(ListValue::GetChildren(column.get_any(1)).empty());
  EXPECT_THROW(column.set_any(2, list({7}), false),
               exception::StorageException);

  column.resize(1);
  column.resize(3);
  EXPECT_TRUE(ListValue::GetChildren(column.get_any(1)).empty());
  EXPECT_TRUE(ListValue::GetChildren(column.get_any(2)).empty());

  EXPECT_THROW(
      column.set_any(0, Value::LIST(DataType::INT64, {Value::INT64(1)}), true),
      exception::InvalidArgumentException);
  EXPECT_THROW(
      column.set_any(0, Value::LIST(DataType::INT32, {Value::INT64(1)}), true),
      exception::InvalidArgumentException);

  std::filesystem::remove_all(temp_dir);
}

TEST(ListPropertyColumnTest, ExceedsMaxListLength) {
  auto temp_dir =
      std::filesystem::temp_directory_path() /
      ("list_property_column_maxlen_" +
       std::to_string(
           std::chrono::steady_clock::now().time_since_epoch().count()));
  std::filesystem::remove_all(temp_dir);
  std::filesystem::create_directories(temp_dir);
  CheckpointManager checkpoint_mgr;
  checkpoint_mgr.Open(temp_dir.string());
  auto ckp = make_checkpoint(checkpoint_mgr);

  auto list_type = DataType::List(DataType::INT32);
  ListPropertyColumn column(list_type);
  column.Open(*ckp, ModuleDescriptor{}, MemoryLevel::kInMemory);
  column.resize(1);

  // 65535 elements (max for 16-bit length) should succeed
  {
    std::vector<Value> children;
    children.reserve(65535);
    for (int32_t i = 0; i < 65535; ++i) {
      children.push_back(Value::INT32(i));
    }
    column.set_any(0, Value::LIST(DataType::INT32, std::move(children)), true);
    EXPECT_EQ(ListValue::GetChildren(column.get_any(0)).size(), 65535);
  }

  // 65536 elements exceeds 16-bit length field — must throw
  {
    std::vector<Value> children;
    children.reserve(65536);
    for (int32_t i = 0; i < 65536; ++i) {
      children.push_back(Value::INT32(i));
    }
    EXPECT_THROW(
        column.set_any(0, Value::LIST(DataType::INT32, std::move(children)),
                       true),
        exception::RuntimeError);
  }

  std::filesystem::remove_all(temp_dir);
}

TEST(StructPropertyColumnTest, SetGetNullAndContracts) {
  auto temp_dir =
      std::filesystem::temp_directory_path() /
      ("struct_property_column_basic_" +
       std::to_string(
           std::chrono::steady_clock::now().time_since_epoch().count()));
  std::filesystem::remove_all(temp_dir);
  std::filesystem::create_directories(temp_dir);
  CheckpointManager checkpoint_mgr;
  checkpoint_mgr.Open(temp_dir.string());
  auto ckp = make_checkpoint(checkpoint_mgr);

  auto struct_type = DataType::Struct(
      {"name", "age", "score"},
      {DataType::Varchar(64), DataType::INT32, DataType::DOUBLE});
  auto person = [&](const std::string& name, int32_t age, double score) {
    std::vector<Value> children;
    children.push_back(Value::STRING(name));
    children.push_back(Value::INT32(age));
    children.push_back(Value::DOUBLE(score));
    return Value::STRUCT(struct_type, std::move(children));
  };

  StructPropertyColumn column(struct_type);
  column.Open(*ckp, ModuleDescriptor{}, MemoryLevel::kInMemory);
  column.resize(3);

  // Fresh rows read back as per-field defaults.
  EXPECT_EQ(column.get_any(0), person("", 0, 0.0));

  column.set_any(0, person("alice", 30, 0.5), false);
  EXPECT_EQ(column.get_any(0), person("alice", 30, 0.5));

  // A null struct value is normalized to all-field defaults on write.
  column.set_any(1, Value(struct_type), false);
  EXPECT_EQ(column.get_any(1), person("", 0, 0.0));

  // A null field is normalized to that field's default by the child column.
  {
    std::vector<Value> children;
    children.push_back(Value::STRING("bob"));
    children.push_back(Value(DataType::INT32));
    children.push_back(Value::DOUBLE(1.5));
    column.set_any(1, Value::STRUCT(struct_type, std::move(children)), false);
    EXPECT_EQ(column.get_any(1), person("bob", 0, 1.5));
  }

  // Type contract: values of a non-struct or mismatched struct type are
  // rejected.
  EXPECT_THROW(column.set_any(2, Value::INT32(1), true),
               exception::InvalidArgumentException);
  auto other_type = DataType::Struct({"name", "age"},
                                     {DataType::Varchar(64), DataType::INT64});
  std::vector<Value> bad_children;
  bad_children.push_back(Value::STRING("x"));
  bad_children.push_back(Value::INT64(1));
  EXPECT_THROW(column.set_any(
                   2, Value::STRUCT(other_type, std::move(bad_children)), true),
               exception::InvalidArgumentException);

  // insert_safe is forwarded to the field columns: the varchar(64) field
  // buffer (3 rows * 64 bytes) cannot fit a fourth 60-byte string without
  // resizing.
  std::string wide(60, 'w');
  column.set_any(0, person(wide, 1, 0.0), false);
  column.set_any(1, person(wide, 2, 0.0), false);
  column.set_any(2, person(wide, 3, 0.0), false);
  EXPECT_THROW(column.set_any(2, person(wide, 4, 0.0), false),
               exception::StorageException);
  column.set_any(2, person(wide, 4, 0.0), true);
  EXPECT_EQ(column.get_any(2), person(wide, 4, 0.0));

  std::filesystem::remove_all(temp_dir);
}

TEST(StructPropertyColumnTest, NestedListAndLifecycle) {
  auto temp_dir =
      std::filesystem::temp_directory_path() /
      ("struct_property_column_nested_" +
       std::to_string(
           std::chrono::steady_clock::now().time_since_epoch().count()));
  std::filesystem::remove_all(temp_dir);
  std::filesystem::create_directories(temp_dir);
  CheckpointManager checkpoint_mgr;
  checkpoint_mgr.Open(temp_dir.string());
  auto ckp = make_checkpoint(checkpoint_mgr);

  // Nested struct, and LIST<STRUCT> field (ListPropertyColumn whose element
  // column is a StructPropertyColumn).
  auto address_type =
      DataType::Struct({"city", "zip"}, {DataType::VARCHAR, DataType::INT32});
  auto person_type = DataType::Struct(
      {"name", "address", "history"},
      {DataType::VARCHAR, address_type, DataType::List(address_type)});
  auto address = [&](const char* city, int32_t zip) {
    std::vector<Value> children;
    children.push_back(Value::STRING(city));
    children.push_back(Value::INT32(zip));
    return Value::STRUCT(address_type, std::move(children));
  };
  auto person = [&](const char* name, Value addr, std::vector<Value> history) {
    std::vector<Value> children;
    children.push_back(Value::STRING(name));
    children.push_back(std::move(addr));
    children.push_back(Value::LIST(address_type, std::move(history)));
    return Value::STRUCT(person_type, std::move(children));
  };

  StructPropertyColumn column(person_type);
  column.Open(*ckp, ModuleDescriptor{}, MemoryLevel::kInMemory);
  column.resize(2);
  auto v0 = person("alice", address("hz", 1000),
                   {address("sh", 2000), address("bj", 3000)});
  column.set_any(0, v0, true);
  column.set_any(1, person("bob", address("gz", 4000), {}), true);
  EXPECT_EQ(column.get_any(0), v0);
  EXPECT_EQ(column.get_any(1), person("bob", address("gz", 4000), {}));

  // COW clone shares storage until Detach; mutations stay private.
  auto clone_module = column.Clone();
  auto* clone = dynamic_cast<StructPropertyColumn*>(clone_module.get());
  ASSERT_NE(clone, nullptr);
  clone->Detach(*ckp, MemoryLevel::kInMemory);
  auto v1 = person("carol", address("sz", 5000), {address("hz", 1000)});
  clone->set_any(0, v1, true);
  EXPECT_EQ(column.get_any(0), v0);
  EXPECT_EQ(clone->get_any(0), v1);

  // Dump/Open round-trip preserves the type (including field names) and all
  // nested values.
  CheckpointManifest manifest;
  clone->Dump(*ckp, manifest, "struct");
  const auto* struct_desc = manifest.FindModule("struct");
  ASSERT_NE(struct_desc, nullptr);
  EXPECT_EQ(struct_desc->get_ref("field_0"), "struct/field_0");
  EXPECT_EQ(struct_desc->get_ref("field_1"), "struct/field_1");
  EXPECT_FALSE(struct_desc->get_ref("name").has_value());
  StructPropertyColumn reopened;
  reopened.Open(*ckp, manifest, *struct_desc, MemoryLevel::kInMemory);
  EXPECT_EQ(reopened.struct_type(), person_type);
  EXPECT_EQ(reopened.size(), 2);
  EXPECT_EQ(reopened.get_any(0), v1);
  EXPECT_EQ(reopened.get_any(1), person("bob", address("gz", 4000), {}));

  std::filesystem::remove_all(temp_dir);
}

TEST(StructPropertyColumnTest, ResizeWithDefault) {
  auto temp_dir =
      std::filesystem::temp_directory_path() /
      ("struct_property_column_resize_" +
       std::to_string(
           std::chrono::steady_clock::now().time_since_epoch().count()));
  std::filesystem::remove_all(temp_dir);
  std::filesystem::create_directories(temp_dir);
  CheckpointManager checkpoint_mgr;
  checkpoint_mgr.Open(temp_dir.string());
  auto ckp = make_checkpoint(checkpoint_mgr);

  auto struct_type =
      DataType::Struct({"name", "age"}, {DataType::VARCHAR, DataType::INT32});
  StructPropertyColumn column(struct_type);
  column.Open(*ckp, ModuleDescriptor{}, MemoryLevel::kInMemory);
  column.resize(1);

  std::vector<Value> default_children;
  default_children.push_back(Value::STRING("d"));
  default_children.push_back(Value::INT32(9));
  auto default_value = Value::STRUCT(struct_type, std::move(default_children));
  column.resize(3, default_value);
  EXPECT_EQ(column.size(), 3);
  EXPECT_EQ(column.get_any(1), default_value);
  EXPECT_EQ(column.get_any(2), default_value);

  // A null default falls back to per-field defaults.
  column.resize(4, Value(struct_type));
  std::vector<Value> zero_children;
  zero_children.push_back(Value::STRING(""));
  zero_children.push_back(Value::INT32(0));
  EXPECT_EQ(column.get_any(3),
            Value::STRUCT(struct_type, std::move(zero_children)));

  // Shrinking keeps existing rows (row 0 still holds fresh defaults, as it
  // was never written); a mismatched default type is rejected.
  column.resize(1);
  EXPECT_EQ(column.size(), 1);
  std::vector<Value> fresh_children;
  fresh_children.push_back(Value::STRING(""));
  fresh_children.push_back(Value::INT32(0));
  EXPECT_EQ(column.get_any(0),
            Value::STRUCT(struct_type, std::move(fresh_children)));
  EXPECT_THROW(column.resize(5, Value::INT32(1)),
               exception::InvalidArgumentException);

  std::filesystem::remove_all(temp_dir);
}

TEST(StructPropertyColumnTest, RefColumnFieldAccess) {
  auto temp_dir =
      std::filesystem::temp_directory_path() /
      ("struct_property_column_ref_" +
       std::to_string(
           std::chrono::steady_clock::now().time_since_epoch().count()));
  std::filesystem::remove_all(temp_dir);
  std::filesystem::create_directories(temp_dir);
  CheckpointManager checkpoint_mgr;
  checkpoint_mgr.Open(temp_dir.string());
  auto ckp = make_checkpoint(checkpoint_mgr);

  auto address_type =
      DataType::Struct({"city", "zip"}, {DataType::VARCHAR, DataType::INT32});
  auto person_type =
      DataType::Struct({"name", "address"}, {DataType::VARCHAR, address_type});

  StructPropertyColumn column(person_type);
  column.Open(*ckp, ModuleDescriptor{}, MemoryLevel::kInMemory);
  column.resize(1);
  std::vector<Value> addr_children;
  addr_children.push_back(Value::STRING("hz"));
  addr_children.push_back(Value::INT32(1000));
  std::vector<Value> person_children;
  person_children.push_back(Value::STRING("alice"));
  person_children.push_back(
      Value::STRUCT(address_type, std::move(addr_children)));
  column.set_any(0, Value::STRUCT(person_type, std::move(person_children)),
                 false);

  auto ref = CreateRefColumn(column);
  ASSERT_EQ(ref->type(), DataTypeId::kStruct);
  auto* struct_ref = dynamic_cast<StructPropertyRefColumn*>(ref.get());
  ASSERT_NE(struct_ref, nullptr);
  EXPECT_EQ(struct_ref->get_any(0), column.get_any(0));

  // Field-level access binds the child ref column directly, recursively for
  // nested structs.
  const auto& addr_ref =
      struct_ref->field_ref(struct_ref->field_idx("address"));
  auto* nested = dynamic_cast<const StructPropertyRefColumn*>(&addr_ref);
  ASSERT_NE(nested, nullptr);
  EXPECT_EQ(nested->field_ref(nested->field_idx("zip"))
                .get_any(0)
                .GetValue<int32_t>(),
            1000);
  EXPECT_EQ(struct_ref->field_ref(struct_ref->field_idx("name"))
                .get_any(0)
                .GetValue<std::string>(),
            "alice");

  std::filesystem::remove_all(temp_dir);
}

TEST(StructPropertyColumnTest, TypeRejectsInvalidNamedFields) {
  EXPECT_THROW(DataType::Struct({"x", "x"}, {DataType::INT32, DataType::INT64}),
               exception::RuntimeError);
  EXPECT_THROW(DataType::Struct({"x"}, {DataType::INT32, DataType::INT64}),
               exception::RuntimeError);
  EXPECT_NO_THROW(
      DataType::Struct({"", ""}, {DataType::INT32, DataType::VARCHAR}));
}

TEST(StructPropertyColumnTest, FromFieldsPreservesNamedAndPositionalNames) {
  auto named =
      StructType::FromFields({"x", "y"}, {DataType::INT64, DataType::VARCHAR});
  EXPECT_EQ(StructType::GetFieldNames(named),
            (std::vector<std::string>{"x", "y"}));
  auto positional =
      StructType::FromFields({"", ""}, {DataType::INT64, DataType::DOUBLE});
  EXPECT_EQ(StructType::GetFieldNames(positional),
            (std::vector<std::string>{"", ""}));
  auto unnamed =
      StructType::FromFields({}, {DataType::INT64, DataType::DOUBLE});
  EXPECT_TRUE(StructType::GetFieldNames(unnamed).empty());
  EXPECT_EQ(unnamed, DataType::Struct({DataType::INT64, DataType::DOUBLE}));
}

TEST(StructPropertyColumnTest, ProtoRoundTripPreservesTupleAndStructTypes) {
  const auto unnamed = DataType::Struct({DataType::INT64, DataType::VARCHAR});
  const auto blank =
      DataType::Struct({"", ""}, {DataType::INT64, DataType::VARCHAR});
  const auto named =
      DataType::Struct({"x", "text"}, {DataType::INT64, DataType::VARCHAR});
  const auto nested_tuple = DataType::Struct({named, unnamed, blank});
  const auto nested_struct =
      DataType::Struct({"named", "tuple", "blank"}, {named, unnamed, blank});
  gopt::GPhysicalTypeConverter encoder;
  gopt::GLogicalTypeConverter decoder;
  for (const auto& type :
       {unnamed, blank, named, nested_tuple, nested_struct}) {
    auto encoded = encoder.convertLogicalType(type);
    ASSERT_TRUE(encoded->has_data_type());
    // Include protobuf serialization, not just in-memory conversion.
    ::common::DataType wire;
    ASSERT_TRUE(wire.ParseFromString(encoded->data_type().SerializeAsString()));
    EXPECT_EQ(wire.tuple().component_types_size(),
              StructType::GetNumFields(type));
    EXPECT_EQ(wire.tuple().field_names_size(),
              StructType::GetFieldNames(type).size());
    EXPECT_EQ(decoder.convertDataType(wire), type);
    EXPECT_EQ(parse_from_data_type(wire), type);
    // DDL property conversion uses the same tuple/struct interpretation.
    google::protobuf::RepeatedPtrField<physical::PropertyDef> properties;
    auto* property = properties.Add();
    property->set_name("value");
    property->mutable_type()->CopyFrom(wire);
    auto defaults = property_defs_to_value(properties);
    ASSERT_TRUE(defaults) << defaults.error().ToString();
    ASSERT_EQ(defaults.value().size(), 1);
    EXPECT_EQ(defaults.value()[0].second.type(), type);
    // Check the reverse bridge too: runtime -> compiler -> runtime.
    auto reencoded = encoder.convertLogicalType(parse_from_data_type(wire));
    EXPECT_EQ(decoder.convertDataType(reencoded->data_type()), type);
  }

  auto invalid = encoder.convertLogicalType(named)->data_type();
  invalid.mutable_tuple()->set_field_names(1, "");
  EXPECT_THROW(decoder.convertDataType(invalid), exception::RuntimeError);
  EXPECT_THROW(parse_from_data_type(invalid), exception::RuntimeError);
  invalid.mutable_tuple()->clear_field_names();
  invalid.mutable_tuple()->add_field_names("");
  EXPECT_THROW(decoder.convertDataType(invalid), exception::RuntimeError);
  EXPECT_THROW(parse_from_data_type(invalid), exception::RuntimeError);
}

TEST(StructPropertyColumnTest, PositionalCompilerOperationsKeepChildTypes) {
  const auto narrow = DataType::Struct({DataType::INT32, DataType::INT64});
  const auto wide = DataType::Struct({DataType::INT64, DataType::INT64});
  const auto short_tuple = DataType::Struct({DataType::INT64});
  EXPECT_TRUE(function::CastFunction::hasImplicitCast(narrow, wide));
  EXPECT_FALSE(function::CastFunction::hasImplicitCast(wide, short_tuple));
  EXPECT_FALSE(function::CastFunction::hasImplicitCast(short_tuple, wide));

  DataType combined;
  ASSERT_TRUE(
      common::LogicalTypeUtils::tryGetMaxLogicalType(narrow, wide, combined));
  EXPECT_EQ(combined, wide);
  EXPECT_TRUE(StructType::GetFieldNames(combined).empty());
  EXPECT_FALSE(common::LogicalTypeUtils::tryGetMaxLogicalType(wide, short_tuple,
                                                              combined));
  EXPECT_EQ(common::LogicalTypeUtils::combineTypes(narrow, wide), wide);
  const auto blank_narrow =
      DataType::Struct({"", ""}, {DataType::INT32, DataType::INT64});
  const auto blank_wide =
      DataType::Struct({"", ""}, {DataType::INT64, DataType::INT64});
  ASSERT_TRUE(common::LogicalTypeUtils::tryGetMaxLogicalType(
      blank_narrow, blank_wide, combined));
  EXPECT_EQ(combined, blank_wide);

  const auto with_unknown =
      DataType::Struct({DataType(DataTypeId::kUnknown), DataType::INT64});
  const auto purged =
      common::LogicalTypeUtils::purgeAny(with_unknown, DataType::INT32);
  EXPECT_EQ(purged, narrow);

  common::ValueVector vector(narrow);
  common::StructVector::getFieldVector(&vector, 0)->setValue<int32_t>(0, 7);
  common::StructVector::getFieldVector(&vector, 1)->setValue<int64_t>(0, 9);
  EXPECT_EQ(common::TypeUtils::toString(common::struct_entry_t{0}, &vector),
            "[7, 9]");
  EXPECT_EQ(vector.getAsValue(0),
            Value::STRUCT(narrow, {Value::INT32(7), Value::INT64(9)}));
}

TEST(CompilerValueVectorTest, RoundTripsSharedValues) {
  const auto array_type = DataType::Array(DataType::INT32, 2);
  const auto type = DataType::Struct(
      {"label", "values", "at", "reference"},
      {DataType::Varchar(30), array_type, DataType::TIMESTAMP_MS,
       DataType(DataTypeId::kInternalId)});
  const auto value = Value::STRUCT(
      type,
      {Value::VARCHAR("event", 30),
       Value::ARRAY(array_type, {Value(DataType::INT32), Value::INT32(7)}),
       Value::TIMESTAMPMS(DateTime(-877)), Value::INTERNAL_ID({12, 3})});
  common::ValueVector vector(type);
  vector.copyFromValue(1, value);
  EXPECT_EQ(vector.getAsValue(1), value);
  vector.copyFromValue(1, Value(type));
  EXPECT_TRUE(vector.getAsValue(1).IsNull());
  EXPECT_EQ(vector.getAsValue(1).type(), type);
}

TEST(StructPropertyColumnTest, ConstructionAndDecodeRejectMixedNames) {
  // Reject mixtures even when they do not happen to collide today. Python
  // uses f<i> for blank fields, while Parquet uses field_<i>.
  for (const auto& names : std::vector<std::vector<std::string>>{
           {"x", ""}, {"f1", ""}, {"", "field_0"}}) {
    EXPECT_THROW(DataType::Struct(names, {DataType::INT64, DataType::DOUBLE}),
                 exception::RuntimeError);
    EXPECT_THROW(
        StructType::FromFields(names, {DataType::INT64, DataType::DOUBLE}),
        exception::RuntimeError);
  }
}

TEST(StructPropertyColumnTest, YamlPreservesNamesAndRejectsMixedNames) {
  const auto named =
      DataType::Struct({"x", "y"}, {DataType::INT64, DataType::DOUBLE});
  const auto positional =
      DataType::Struct({"", ""}, {DataType::INT64, DataType::DOUBLE});
  const auto unnamed = DataType::Struct({DataType::INT64, DataType::DOUBLE});
  const auto nested = DataType::Struct({"named", "tuple", "blank"},
                                       {named, unnamed, positional});
  for (const auto& type : {named, positional, unnamed, nested}) {
    DataType decoded;
    const auto encoded = YAML::convert<DataType>::encode(type);
    ASSERT_TRUE(YAML::convert<DataType>::decode(encoded, decoded));
    EXPECT_EQ(decoded, type);
    const auto schema_encoded = property_type_to_yaml(type);
    ASSERT_TRUE(YAML::convert<DataType>::decode(schema_encoded, decoded));
    EXPECT_EQ(decoded, type);
  }
  auto mixed = YAML::convert<DataType>::encode(named);
  mixed["struct"]["fields"][1]["name"] = "";
  DataType decoded;
  EXPECT_THROW(YAML::convert<DataType>::decode(mixed, decoded),
               exception::RuntimeError);
  auto partially_unnamed = YAML::convert<DataType>::encode(unnamed);
  partially_unnamed["struct"]["fields"][0]["name"] = "x";
  EXPECT_FALSE(YAML::convert<DataType>::decode(partially_unnamed, decoded));
}

TEST(StructPropertyColumnTest, FactoryRejectsEmptyStruct) {
  auto empty_struct =
      DataType::Struct(std::vector<std::string>{}, std::vector<DataType>{});
  EXPECT_THROW(CreateColumn(empty_struct), exception::NotSupportedException);
}

TEST(StructPropertyColumnTest, DataTypeArchiveRoundTripPreservesNames) {
  // Named struct: field names survive the archive round trip.
  auto named =
      DataType::Struct({"x", "y"}, {DataType::INT64, DataType::VARCHAR});
  // Unnamed struct (positional tuple): must stay unnamed after the round
  // trip; synthesizing field_<i> names on read would break type equality.
  auto unnamed = DataType::Struct({DataType::INT64, DataType::DOUBLE});

  auto positional =
      DataType::Struct({"", ""}, {DataType::INT64, DataType::DOUBLE});
  auto nested = DataType::Struct({"named", "tuple", "blank"},
                                 {named, unnamed, positional});
  for (const auto& type : {named, unnamed, positional, nested}) {
    InArchive in;
    in << type;
    OutArchive out;
    out.Allocate(in.GetSize());
    std::memcpy(out.GetBuffer(), in.GetBuffer(), in.GetSize());
    DataType parsed;
    out >> parsed;
    EXPECT_EQ(parsed, type);
    EXPECT_EQ(StructType::GetFieldNames(parsed),
              StructType::GetFieldNames(type));
  }
}

TEST(VecColumnTest, IndexAccessorIndependentCapacityAndNoImplicitGrowth) {
  const auto dir =
      std::filesystem::temp_directory_path() /
      ("accessor_capacity_" +
       std::to_string(
           std::chrono::steady_clock::now().time_since_epoch().count()));
  std::filesystem::create_directories(dir);
  {
    CheckpointManager manager;
    manager.Open(dir.string());
    auto ckp = make_checkpoint(manager);
    DefaultIndexIDAccessor accessor;
    accessor.Open(*ckp, ModuleDescriptor{}, MemoryLevel::kInMemory);
    accessor.Resize(2, 1);
    EXPECT_EQ(accessor.UpsertVID(0, false), 0);
    EXPECT_THROW(accessor.UpsertVID(1, false), exception::StorageException);
    EXPECT_EQ(accessor.GetNextIndexID(), 1);
    EXPECT_EQ(accessor.GetIndexIDByVID(1), INVALID_INDEX_ID);
    accessor.Resize(2, 3);
    EXPECT_EQ(accessor.VertexCapacity(), 2);
    EXPECT_EQ(accessor.UpsertVID(1, false), 1);
    EXPECT_THROW(accessor.UpsertVID(2, false), exception::StorageException);
    EXPECT_EQ(accessor.GetNextIndexID(), 2);
    accessor.Resize(3, 3);
    EXPECT_EQ(accessor.IndexCapacity(), 3);
    EXPECT_EQ(accessor.UpsertVID(2, false), 2);
    EXPECT_EQ(accessor.GetVisibleLimit(), 3);
    auto capacity_clone = accessor.Clone();
    auto* grown = static_cast<IndexIDAccessor*>(capacity_clone.get());
    // Reverse-only growth must not allocate or fork the forward container.
    SetResizeFailureCountdownForTest(0);
    EXPECT_NO_THROW(grown->Resize(3, 5));
    EXPECT_EQ(grown->VertexCapacity(), 3);
    EXPECT_EQ(grown->IndexCapacity(), 5);
    EXPECT_EQ(accessor.IndexCapacity(), 3);
    EXPECT_THROW(grown->Resize(5, 7), std::bad_alloc);
    SetResizeFailureCountdownForTest(-1);
    EXPECT_EQ(grown->VertexCapacity(), 3);
    EXPECT_EQ(grown->IndexCapacity(), 5);
    grown->Resize(5, 5);
    EXPECT_EQ(grown->VertexCapacity(), 5);
    EXPECT_EQ(grown->IndexCapacity(), 5);
    EXPECT_EQ(accessor.VertexCapacity(), 3);
    EXPECT_EQ(grown->GetIndexIDByVID(0), 0);
    EXPECT_EQ(grown->GetIndexIDByVID(4), INVALID_INDEX_ID);
    EXPECT_EQ(grown->GetVIDByIndexID(4), INVALID_VID);
    EXPECT_EQ(grown->GetVisibleLimit(), 3);
    auto clone = accessor.Clone();
    auto* detached = static_cast<IndexIDAccessor*>(clone.get());
    detached->Detach(*ckp, MemoryLevel::kInMemory);
    detached->UpsertVID(0, true);
    EXPECT_EQ(accessor.GetIndexIDByVID(0), 0);
    EXPECT_EQ(accessor.GetVisibleLimit(), 3);
    EXPECT_EQ(detached->GetVisibleLimit(), 4);
    EXPECT_EQ(accessor.GetNextIndexID(), 4);
    EXPECT_TRUE(accessor.DeleteVID(1).ok());
    EXPECT_EQ(accessor.GetVIDByIndexID(1), INVALID_VID);
    EXPECT_EQ(accessor.GetVisibleLimit(), 3);
  }
  std::filesystem::remove_all(dir);
}

TEST(VecColumnTest, ConcurrentReservedAppendAndRead) {
  const auto dir =
      std::filesystem::temp_directory_path() /
      ("vec_concurrent_" +
       std::to_string(
           std::chrono::steady_clock::now().time_since_epoch().count()));
  std::filesystem::create_directories(dir);
  {
    CheckpointManager manager;
    manager.Open(dir.string());
    auto ckp = make_checkpoint(manager);
    constexpr size_t count = 4096;
    auto type = DataType::Array(DataType::FLOAT, 2);
    auto accessor = std::make_unique<DefaultIndexIDAccessor>();
    accessor->Open(*ckp, ModuleDescriptor{}, MemoryLevel::kInMemory);
    accessor->Resize(count, count);
    auto buffer = ckp->CreateRuntimeContainer(count * 2 * sizeof(float),
                                              MemoryLevel::kInMemory);
    VecColumn column(std::move(buffer), std::move(accessor), type, count,
                     Value::ARRAY(type, {Value::FLOAT(0), Value::FLOAT(0)}),
                     *ckp, MemoryLevel::kInMemory);
    std::unique_ptr<std::atomic<bool>[]> ready(new std::atomic<bool>[count] {});
    std::atomic<bool> start{false};
    std::vector<std::thread> writers;
    for (size_t worker = 0; worker < 4; ++worker) {
      writers.emplace_back([&, worker] {
        while (!start.load())
          std::this_thread::yield();
        for (size_t vid = worker; vid < count; vid += 4) {
          column.set_any(vid,
                         Value::ARRAY(type, {Value::FLOAT(float(vid)),
                                             Value::FLOAT(float(vid + 1))}),
                         false);
          ready[vid].store(true, std::memory_order_release);
        }
      });
    }
    auto reader = std::async(std::launch::async, [&] {
      start.store(true);
      for (size_t vid = 0; vid < count; ++vid) {
        while (!ready[vid].load(std::memory_order_acquire))
          std::this_thread::yield();
        const auto id = column.get_offset_accessor()->GetIndexIDByVID(vid);
        EXPECT_LT(id, count);
        EXPECT_EQ(column.get_offset_accessor()->GetVIDByIndexID(id), vid);
        auto value = column.get_any(vid);
        EXPECT_EQ(ArrayValue::GetChildren(value)[0].GetValue<float>(),
                  float(vid));
        EXPECT_EQ(ArrayValue::GetChildren(value)[1].GetValue<float>(),
                  float(vid + 1));
      }
    });
    for (auto& writer : writers)
      writer.join();
    reader.get();
    EXPECT_EQ(column.get_offset_accessor()->GetNextIndexID(), count);
    auto clone = column.Clone();
    auto* detached = dynamic_cast<VecColumn*>(clone.get());
    detached->Detach(*ckp, MemoryLevel::kInMemory);
    ASSERT_TRUE(detached->get_offset_accessor()->DeleteVID(0).ok());
    EXPECT_NE(column.get_offset_accessor()->GetIndexIDByVID(0),
              INVALID_INDEX_ID);
    EXPECT_EQ(detached->get_offset_accessor()->GetIndexIDByVID(0),
              INVALID_INDEX_ID);
  }
  std::filesystem::remove_all(dir);
}

TEST(VecColumnTest, AccessResizeCloneAndDumpOpen) {
  auto temp_dir =
      std::filesystem::temp_directory_path() /
      ("vec_column_" +
       std::to_string(
           std::chrono::steady_clock::now().time_since_epoch().count()));
  std::filesystem::remove_all(temp_dir);
  std::filesystem::create_directories(temp_dir);

  CheckpointManager checkpoint_mgr;
  checkpoint_mgr.Open(temp_dir.string());
  auto ckp = make_checkpoint(checkpoint_mgr);
  DefaultIndexIDAccessor backing_accessor;
  backing_accessor.Open(*ckp, ModuleDescriptor{}, MemoryLevel::kInMemory);
  VecColumnBackedIndexIDAccessor backed_accessor(backing_accessor);
  EXPECT_THROW(backed_accessor.UpsertVID(0), exception::RuntimeError);
  auto allocated_index_id = backing_accessor.UpsertVID(0);
  EXPECT_EQ(backed_accessor.UpsertVID(0), allocated_index_id);

  constexpr uint64_t dimension = 2;
  auto array_type = DataType::Array(DataType::FLOAT, dimension);
  auto make_array = [&](float first, float second) {
    return Value::ARRAY(array_type,
                        {Value::FLOAT(first), Value::FLOAT(second)});
  };
  auto default_value = make_array(0.0f, 0.0f);
  auto buffer = ckp->CreateRuntimeContainer(2 * dimension * sizeof(float),
                                            MemoryLevel::kInMemory);
  auto accessor = std::make_unique<DefaultIndexIDAccessor>();
  accessor->Open(*ckp, ModuleDescriptor{}, MemoryLevel::kInMemory);
  VecColumn column(std::move(buffer), std::move(accessor), array_type, 2,
                   default_value, *ckp, MemoryLevel::kInMemory);

  column.set_any(0, make_array(1.0f, 2.0f), true);
  column.set_any(1, make_array(3.0f, 4.0f), true);
  EXPECT_FALSE(column.SampleIsL2Normalized());
  EXPECT_THROW(column.set_any(2, make_array(5.0f, 6.0f), false),
               exception::StorageException);
  EXPECT_EQ(column.get_offset_accessor()->GetIndexIDByVID(2), INVALID_INDEX_ID);

  // Leave an invalidated zero vector in the backing buffer. Normalization must
  // visit only the current index ID for each active vertex.
  column.set_any(0, make_array(0.0f, 0.0f), true);
  column.set_any(0, make_array(1.0f, 2.0f), true);
  ASSERT_TRUE(column.EnsureL2Normalized().ok());
  EXPECT_TRUE(column.is_l2_normalized());
  EXPECT_NEAR(ArrayValue::GetChildren(column.get_any(0))[0].GetValue<float>(),
              1.0f / std::sqrt(5.0f), 1e-6f);
  EXPECT_NEAR(ArrayValue::GetChildren(column.get_any(1))[1].GetValue<float>(),
              0.8f, 1e-6f);
  EXPECT_TRUE(column.is_l2_normalized());

  const void* buffer_before_shrink = column.get_buffer_ptr();
  const auto size_before_shrink = column.size();
  column.resize(1);
  EXPECT_EQ(column.size(), size_before_shrink);
  EXPECT_EQ(column.get_buffer_ptr(), buffer_before_shrink);

  auto clone_module = column.Clone();
  auto* clone = dynamic_cast<VecColumn*>(clone_module.get());
  ASSERT_NE(clone, nullptr);
  const void* old_buffer = clone->get_buffer_ptr();
  column.resize(5000);
  EXPECT_NE(column.get_buffer_ptr(), old_buffer);
  EXPECT_EQ(clone->get_buffer_ptr(), old_buffer);
  auto cloned_first_value = clone->get_any(0);
  auto cloned_second_value = clone->get_any(1);
  const auto& cloned_first = ArrayValue::GetChildren(cloned_first_value);
  const auto& cloned_second = ArrayValue::GetChildren(cloned_second_value);
  ASSERT_EQ(cloned_first.size(), dimension);
  ASSERT_EQ(cloned_second.size(), dimension);
  EXPECT_TRUE(clone->is_l2_normalized());
  EXPECT_NEAR(cloned_first[0].GetValue<float>(), 1.0f / std::sqrt(5.0f), 1e-6f);
  EXPECT_NEAR(cloned_first[1].GetValue<float>(), 2.0f / std::sqrt(5.0f), 1e-6f);
  EXPECT_NEAR(cloned_second[0].GetValue<float>(), 0.6f, 1e-6f);
  EXPECT_NEAR(cloned_second[1].GetValue<float>(), 0.8f, 1e-6f);

  column.set_any(4096, make_array(5.0f, 6.0f), true);
  EXPECT_NEAR(
      ArrayValue::GetChildren(column.get_any(4096))[0].GetValue<float>(),
      5.0f / std::sqrt(61.0f), 1e-6f);

  auto* column_accessor = column.get_offset_accessor();
  auto old_index_id = column_accessor->GetIndexIDByVID(0);
  column.set_any(0, make_array(7.0f, 8.0f), false);
  auto new_index_id = column_accessor->GetIndexIDByVID(0);
  EXPECT_NE(new_index_id, old_index_id);
  EXPECT_EQ(column_accessor->GetVIDByIndexID(old_index_id), INVALID_VID);
  EXPECT_EQ(column_accessor->GetVIDByIndexID(new_index_id), 0);
  EXPECT_NEAR(ArrayValue::GetChildren(column.get_any(0))[1].GetValue<float>(),
              8.0f / std::sqrt(113.0f), 1e-6f);

  CheckpointManifest manifest;
  column.Dump(*ckp, manifest, "vec");
  auto manifest_path = temp_dir / "vec_manifest.json";
  manifest.Save(manifest_path.string());
  CheckpointManifest loaded_manifest;
  loaded_manifest.Load(manifest_path.string());
  VecColumn reopened;
  reopened.Open(*ckp, loaded_manifest, *loaded_manifest.FindModule("vec"),
                MemoryLevel::kInMemory);
  EXPECT_TRUE(reopened.is_l2_normalized());
  EXPECT_NEAR(
      ArrayValue::GetChildren(reopened.get_any(4096))[1].GetValue<float>(),
      6.0f / std::sqrt(61.0f), 1e-6f);
  EXPECT_THROW(reopened.set_any(0, Value(DataType::SQLNULL), true),
               exception::InvalidArgumentException);

  auto int_array_type = DataType::Array(DataType::INT32, dimension);
  auto int_default =
      Value::ARRAY(int_array_type, {Value::INT32(0), Value::INT32(0)});
  auto int_buffer = ckp->CreateRuntimeContainer(dimension * sizeof(int32_t),
                                                MemoryLevel::kInMemory);
  auto int_accessor = std::make_unique<DefaultIndexIDAccessor>();
  int_accessor->Open(*ckp, ModuleDescriptor{}, MemoryLevel::kInMemory);
  VecColumn int_column(std::move(int_buffer), std::move(int_accessor),
                       int_array_type, 1, int_default, *ckp,
                       MemoryLevel::kInMemory);
  CheckpointManifest invalid_manifest;
  int_column.Dump(*ckp, invalid_manifest, "invalid_normalized_vec");
  auto* invalid_desc =
      invalid_manifest.FindMutableModule("invalid_normalized_vec");
  ASSERT_NE(invalid_desc, nullptr);
  invalid_desc->set("vector_representation", "l2_normalized");
  VecColumn invalid_reopened;
  EXPECT_THROW(invalid_reopened.Open(*ckp, invalid_manifest, *invalid_desc,
                                     MemoryLevel::kInMemory),
               exception::InvalidArgumentException);

  std::filesystem::remove_all(temp_dir);
}

}  // namespace

}  // namespace test
}  // namespace neug
