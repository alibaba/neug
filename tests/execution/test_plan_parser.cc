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

#include <algorithm>
#include <chrono>
#include <iostream>
#include <string>
#include <vector>

#include "neug/execution/execute/plan_parser.h"
#include "neug/generated/proto/plan/physical.pb.h"
#include "neug/utils/exception/exception.h"

namespace neug::execution {
namespace {

::common::Expression parameter(const std::string& name,
                               ::common::PrimitiveType type) {
  ::common::Expression expression;
  auto* param = expression.add_operators()->mutable_param();
  param->set_name(name);
  param->mutable_data_type()->mutable_data_type()->set_primitive_type(type);
  return expression;
}

TEST(PlanParserTest, CollectsNestedParametersInSourceAndProjection) {
  ::common::Expression expression;
  auto* tuple = expression.add_operators()->mutable_to_tuple();
  auto* array = tuple->add_fields()->add_operators()->mutable_to_array();
  auto* list = array->add_fields()->add_operators()->mutable_to_list();
  auto* scalar = list->add_fields()->add_operators()->mutable_scalar_func();
  auto* cases = scalar->add_parameters()->add_operators()->mutable_case_();
  auto* when = cases->add_when_then_expressions();
  *when->mutable_when_expression() = parameter("enabled", ::common::DT_BOOL);
  *when->mutable_then_result_expression() =
      parameter("first", ::common::DT_SIGNED_INT64);
  *cases->mutable_else_result_expression() =
      parameter("last", ::common::DT_SIGNED_INT64);
  auto* udf = tuple->add_fields()->add_operators()->mutable_udf_func();
  *udf->add_parameters() = parameter("weight", ::common::DT_DOUBLE);
  *udf->add_parameters() = parameter("first", ::common::DT_SIGNED_INT64);

  const ParamsMetaMap expected{{"enabled", DataType::BOOLEAN},
                               {"first", DataType::INT64},
                               {"last", DataType::INT64},
                               {"weight", DataType::DOUBLE}};
  for (const bool source : {true, false}) {
    SCOPED_TRACE(source ? "source" : "projection");
    physical::PhysicalPlan plan;
    auto* op = plan.add_plan()->mutable_opr();
    if (source) {
      *op->mutable_source()->mutable_skip_rows() = expression;
    } else {
      *op->mutable_project()->add_mappings()->mutable_expr() = expression;
    }
    const auto original = plan.SerializeAsString();
    EXPECT_EQ(PlanParser::parse_params_type(plan), expected);
    EXPECT_EQ(plan.SerializeAsString(), original);
  }
}

TEST(PlanParserTest, CollectsGDSProjectionPredicateParameters) {
  physical::PhysicalPlan plan;
  auto* subgraph =
      plan.add_plan()->mutable_opr()->mutable_gds_algo()->mutable_sub_graph();
  *subgraph->add_vertex_entries()->mutable_predicate() =
      parameter("min_age", ::common::DT_SIGNED_INT64);
  subgraph->add_vertex_entries();  // Unfiltered label.
  *subgraph->add_edge_entries()->mutable_predicate() =
      parameter("min_weight", ::common::DT_DOUBLE);
  *subgraph->add_edge_entries()->mutable_predicate() =
      parameter("min_age", ::common::DT_SIGNED_INT64);
  const ParamsMetaMap expected{{"min_age", DataType::INT64},
                               {"min_weight", DataType::DOUBLE}};
  const auto original = plan.SerializeAsString();
  EXPECT_EQ(PlanParser::parse_params_type(plan), expected);
  EXPECT_EQ(plan.SerializeAsString(), original);
}

TEST(PlanParserTest, RejectsConflictingGDSProjectionParameterTypes) {
  for (const bool reverse : {false, true}) {
    physical::PhysicalPlan plan;
    auto* subgraph =
        plan.add_plan()->mutable_opr()->mutable_gds_algo()->mutable_sub_graph();
    *subgraph->add_vertex_entries()->mutable_predicate() = parameter(
        "x", reverse ? ::common::DT_DOUBLE : ::common::DT_SIGNED_INT64);
    auto* nested = subgraph->add_edge_entries()
                       ->mutable_predicate()
                       ->add_operators()
                       ->mutable_scalar_func();
    *nested->add_parameters() = parameter(
        "x", reverse ? ::common::DT_SIGNED_INT64 : ::common::DT_DOUBLE);
    try {
      PlanParser::parse_params_type(plan);
      FAIL() << "Conflicting predicate parameter types must be rejected";
    } catch (const exception::InvalidArgumentException& error) {
      const std::string message = error.what();
      EXPECT_NE(message.find("$x"), std::string::npos);
      EXPECT_NE(message.find("INT64"), std::string::npos);
      EXPECT_NE(message.find("DOUBLE"), std::string::npos);
    }
    EXPECT_THROW(PlanParser::parse_params_type(*subgraph),
                 exception::InvalidArgumentException);
  }
}

TEST(PlanParserTest, ChecksGDSTypesAcrossTheWholePlanRegardlessOfOrder) {
  for (const std::string layout : {"flat", "join", "union", "intersect"}) {
    for (const bool gds_first : {false, true}) {
      for (const bool procedure : {false, true}) {
        SCOPED_TRACE(layout);
        SCOPED_TRACE(gds_first);
        SCOPED_TRACE(procedure);
        physical::PhysicalPlan plan;
        auto* first = &plan;
        auto* second = &plan;
        if (layout == "join") {
          auto* join = plan.add_plan()->mutable_opr()->mutable_join();
          first = join->mutable_left_plan();
          second = join->mutable_right_plan();
        } else if (layout == "union") {
          auto* branches = plan.add_plan()->mutable_opr()->mutable_union_();
          first = branches->add_sub_plans();
          second = branches->add_sub_plans();
        } else if (layout == "intersect") {
          auto* branches = plan.add_plan()->mutable_opr()->mutable_intersect();
          first = branches->add_sub_plans();
          second = branches->add_sub_plans();
        }
        auto add_gds = [](physical::PhysicalPlan& branch) {
          *branch.add_plan()
               ->mutable_opr()
               ->mutable_gds_algo()
               ->mutable_sub_graph()
               ->add_vertex_entries()
               ->mutable_predicate() =
              parameter("x", ::common::DT_SIGNED_INT64);
        };
        auto add_other = [procedure](physical::PhysicalPlan& branch) {
          auto* op = branch.add_plan()->mutable_opr();
          const auto expression = parameter("x", ::common::DT_DOUBLE);
          if (procedure) {
            *op->mutable_procedure_call()
                 ->mutable_query()
                 ->add_arguments()
                 ->mutable_param() = expression.operators(0).param();
          } else {
            *op->mutable_project()->add_mappings()->mutable_expr() = expression;
          }
        };
        if (gds_first) {
          add_gds(*first);
          add_other(*second);
        } else {
          add_other(*first);
          add_gds(*second);
        }
        try {
          PlanParser::parse_params_type(plan);
          FAIL() << "GDS parameter conflicts must not depend on plan order";
        } catch (const exception::InvalidArgumentException& error) {
          const std::string message = error.what();
          EXPECT_NE(message.find("$x"), std::string::npos);
          EXPECT_NE(message.find("INT64"), std::string::npos);
          EXPECT_NE(message.find("DOUBLE"), std::string::npos);
        }
      }
    }
  }
}

TEST(PlanParserTest, PreservesOrdinaryParametersAndSameTypeGDSReuse) {
  physical::PhysicalPlan plan;
  for (const auto type : {::common::DT_SIGNED_INT64, ::common::DT_DOUBLE}) {
    *plan.add_plan()
         ->mutable_opr()
         ->mutable_project()
         ->add_mappings()
         ->mutable_expr() = parameter("ordinary", type);
  }
  *plan.add_plan()
       ->mutable_opr()
       ->mutable_gds_algo()
       ->mutable_sub_graph()
       ->add_vertex_entries()
       ->mutable_predicate() = parameter("x", ::common::DT_SIGNED_INT64);
  *plan.add_plan()
       ->mutable_opr()
       ->mutable_project()
       ->add_mappings()
       ->mutable_expr() = parameter("x", ::common::DT_SIGNED_INT64);
  const ParamsMetaMap expected{{"ordinary", DataType::INT64},
                               {"x", DataType::INT64}};
  EXPECT_EQ(PlanParser::parse_params_type(plan), expected);
}

// Run explicitly with --gtest_also_run_disabled_tests and this test's filter.
// Timing is diagnostic, never a CI assertion. The reference implements the
// previous first-seen behavior for the flat parameter-only projection fixture.
TEST(PlanParserTest, DISABLED_BenchmarkRepeatedParameterCollection) {
  for (const int count : {16, 256, 2048}) {
    physical::PhysicalPlan plan;
    auto* project = plan.add_plan()->mutable_opr()->mutable_project();
    for (int i = 0; i < count; ++i) {
      *project->add_mappings()->mutable_expr() =
          parameter("x", ::common::DT_SIGNED_INT64);
    }
    auto reference = [&] {
      ParamsMetaMap types;
      for (const auto& mapping : project->mappings()) {
        for (const auto& op : mapping.expr().operators()) {
          if (op.has_param() && !types.contains(op.param().name())) {
            types.emplace(op.param().name(),
                          parse_from_ir_data_type(op.param().data_type()));
          }
        }
      }
      return types;
    };
    EXPECT_EQ(PlanParser::parse_params_type(plan), reference());
    auto measure = [](auto collect) {
      std::vector<double> samples;
      volatile size_t checksum = 0;
      for (int round = 0; round < 7; ++round) {
        auto start = std::chrono::steady_clock::now();
        for (int i = 0; i < 500; ++i) {
          checksum = checksum + collect().size();
        }
        auto elapsed = std::chrono::duration<double, std::micro>(
            std::chrono::steady_clock::now() - start);
        samples.push_back(elapsed.count() / 500);
      }
      EXPECT_EQ(checksum, 3500);
      std::sort(samples.begin(), samples.end());
      return samples[samples.size() / 2];
    };
    const double current_us =
        measure([&] { return PlanParser::parse_params_type(plan); });
    const double reference_us = measure(reference);
    std::cout << "PARAM_COLLECTION_BENCH refs=" << count
              << " current_us=" << current_us
              << " first_seen_reference_us=" << reference_us << std::endl;
  }
}

TEST(PlanParserTest, CollectsIntervalParametersAndDeduplicatesNames) {
  physical::PhysicalPlan plan;
  auto* predicate =
      plan.add_plan()->mutable_opr()->mutable_source()->mutable_skip_rows();
  *predicate = parameter("count", ::common::DT_SIGNED_INT32);
  auto* interval = predicate->add_operators()->mutable_time_interval();
  *interval->mutable_param() =
      parameter("days", ::common::DT_SIGNED_INT64).operators(0).param();
  interval = predicate->add_operators()->mutable_time_interval();
  *interval->mutable_param() =
      parameter("days", ::common::DT_SIGNED_INT64).operators(0).param();

  const ParamsMetaMap expected{{"count", DataType::INT32},
                               {"days", DataType::INT64}};
  EXPECT_EQ(PlanParser::parse_params_type(plan), expected);
}

}  // namespace
}  // namespace neug::execution
