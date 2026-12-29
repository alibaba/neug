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

#include <future>
#include <type_traits>
#include <utility>

#include "impl/bfs_pred_impl.h"
#include "impl/cdlp_pred_impl.h"
#include "impl/kcore_pred_impl.h"
#include "impl/lcc_pred_impl.h"
#include "impl/page_rank_pred_impl.h"
#include "impl/sssp_pred_impl.h"
#include "impl/wcc_pred_impl.h"
#include "neug/compiler/function/gds/gds_algo_function.h"
#include "utils/gds_input.h"
#include "utils/path_utils.h"

namespace neug::gds {
namespace {

// Old extension binaries allocate this exported class using the base layout.
static_assert(sizeof(function::GDSAlgoFunction) ==
              sizeof(function::NeugCallFunction));

// All borrowing runners accept their stable empty default and either lvalue
// qualification, but reject mutable and const temporaries at compile time.
template <typename Runner, typename... Args>
constexpr bool accepts_only_persistent_params =
    std::is_constructible_v<Runner, Args...>&& std::is_constructible_v<
        Runner, Args..., execution::ParamsMap&>&&
        std::is_constructible_v<Runner, Args..., const execution::ParamsMap&> &&
    !std::is_constructible_v<Runner, Args..., execution::ParamsMap&&> &&
    !std::is_constructible_v<Runner, Args..., const execution::ParamsMap&&> &&
    !requires {
  Runner(std::declval<Args>()..., {});
};

using GraphRef = const StorageReadInterface&;
using Predicate = execution::ExprBase*;
static_assert(accepts_only_persistent_params<PageRankPred, GraphRef, label_t,
                                             label_t, double, int, int, bool,
                                             Predicate, Predicate>);
static_assert(
    accepts_only_persistent_params<BFSPred, GraphRef, label_t, label_t, vid_t,
                                   bool, int, Predicate, Predicate, bool>);
static_assert(accepts_only_persistent_params<
              SSSPPred, GraphRef, label_t, label_t, vid_t, bool,
              const std::string&, int, Predicate, Predicate, bool>);
static_assert(accepts_only_persistent_params<CDLPPred, GraphRef, label_t,
                                             const LabelTriplet&, int, int,
                                             Predicate, Predicate>);
static_assert(
    accepts_only_persistent_params<KCorePred, GraphRef, label_t, label_t,
                                   int32_t, int32_t, Predicate, Predicate>);
static_assert(
    accepts_only_persistent_params<LCCPred, GraphRef, label_t, label_t, bool,
                                   int, Predicate, Predicate>);
static_assert(accepts_only_persistent_params<
              WCCPred, GraphRef, label_t, label_t, int, Predicate, Predicate>);
static_assert(std::is_constructible_v<BFSPred, GraphRef, label_t, label_t,
                                      vid_t, bool, int, Predicate, Predicate>);
static_assert(
    std::is_constructible_v<SSSPPred, GraphRef, label_t, label_t, vid_t, bool,
                            const std::string&, int, Predicate, Predicate>);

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

TEST(GDSInputTest, EmptyParametersReuseTheImmutableTemplate) {
  const TestInput cached;
  EXPECT_EQ(cached.bindParams({}), nullptr);
  EXPECT_TRUE(cached.params.empty());
  EXPECT_EQ(*cached.predicate, 42);
}

TEST(GDSInputTest, ConcurrentInvocationsDoNotShareParameterValues) {
  const TestInput cached;
  auto bind = [&](int64_t value) {
    for (int i = 0; i < 100; ++i) {
      auto bound = cached.bindParams({{"threshold", Value::INT64(value)}});
      const auto& input = dynamic_cast<const TestInput&>(*bound);
      EXPECT_EQ(input.params.at("threshold").GetValue<int64_t>(), value);
    }
  };
  auto first = std::async(std::launch::async, bind, 10);
  auto second = std::async(std::launch::async, bind, 20);
  first.get();
  second.get();
  EXPECT_TRUE(cached.params.empty());
}

TEST(GDSPathTest, PreservesSelectedIncomingEdgesIncludingZeroWeight) {
  double heavy = 10.0;
  double zero = 0.0;
  std::vector<PathPredecessor> predecessors{{0, Direction::kOut, nullptr},
                                            {0, Direction::kIn, &heavy},
                                            {1, Direction::kIn, &zero}};
  const auto path = build_path_from_predecessors(2, 0, predecessors, 0, 0);
  ASSERT_EQ(path.length(), 2);
  const auto nodes = path.nodes();
  ASSERT_EQ(nodes.size(), 3);
  EXPECT_EQ(nodes[0].vid_, 0);
  EXPECT_EQ(nodes[1].vid_, 1);
  EXPECT_EQ(nodes[2].vid_, 2);
  const auto edges = path.relationships();
  ASSERT_EQ(edges.size(), 2);
  EXPECT_EQ(edges[0].dir, Direction::kIn);
  EXPECT_EQ(edges[0].src, 1);
  EXPECT_EQ(edges[0].dst, 0);
  EXPECT_EQ(edges[0].prop, &heavy);
  EXPECT_EQ(edges[1].dir, Direction::kIn);
  EXPECT_EQ(edges[1].prop, &zero);
  predecessors[1].data = nullptr;
  EXPECT_EQ(build_path_from_predecessors(1, 0, predecessors, 0, 0)
                .relationships()[0]
                .prop,
            nullptr);
}

TEST(GDSPathTest, RejectsInvalidPredecessorCycles) {
  const std::vector<PathPredecessor> predecessors{{0, Direction::kOut, nullptr},
                                                  {2, Direction::kIn, nullptr},
                                                  {1, Direction::kIn, nullptr}};
  EXPECT_THROW(build_path_from_predecessors(2, 0, predecessors, 0, 0),
               std::exception);
}

}  // namespace
}  // namespace neug::gds
