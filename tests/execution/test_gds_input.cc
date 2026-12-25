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

#include "neug/compiler/function/gds/gds_algo_function.h"
#include "utils/gds_input.h"

namespace neug::gds {
namespace {

// Old extension binaries allocate this exported class using the base layout.
static_assert(sizeof(function::GDSAlgoFunction) ==
              sizeof(function::NeugCallFunction));

struct TestInput : GDSInput<TestInput> {
  std::shared_ptr<const int> predicate = std::make_shared<const int>(42);
};

TEST(GDSInputTest, EachInvocationOwnsParametersAndSharesOnlyImmutableState) {
  const TestInput cached;
  auto first = cached.bindParams({{"threshold", Value::INT64(10)}});
  auto second = cached.bindParams({{"threshold", Value::INT64(20)}});
  auto& first_input = dynamic_cast<TestInput&>(*first);
  const auto& second_input = dynamic_cast<const TestInput&>(*second);
  EXPECT_TRUE(cached.params.empty());
  EXPECT_EQ(first_input.params.at("threshold").GetValue<int64_t>(), 10);
  EXPECT_EQ(second_input.params.at("threshold").GetValue<int64_t>(), 20);
  EXPECT_EQ(first_input.predicate, cached.predicate);
  EXPECT_EQ(second_input.predicate, cached.predicate);
  first_input.params["threshold"] = Value::INT64(30);
  EXPECT_EQ(second_input.params.at("threshold").GetValue<int64_t>(), 20);
  EXPECT_TRUE(cached.params.empty());
}

}  // namespace
}  // namespace neug::gds
