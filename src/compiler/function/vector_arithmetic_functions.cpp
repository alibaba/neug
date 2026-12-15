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

/**
 * This file is originally from the Kùzu project
 * (https://github.com/kuzudb/kuzu) Licensed under the MIT License. Modified by
 * Zhou Xiaoli in 2025 to support Neug-specific features.
 */

#include "neug/compiler/function/arithmetic/vector_arithmetic_functions.h"

#include "neug/compiler/common/type_utils.h"
#include "neug/compiler/common/types/date_t.h"
#include "neug/compiler/common/types/int128_t.h"
#include "neug/compiler/common/types/interval_t.h"
#include "neug/compiler/common/types/timestamp_t.h"
#include "neug/compiler/function/arithmetic/abs.h"
#include "neug/compiler/function/arithmetic/add.h"
#include "neug/compiler/function/arithmetic/arithmetic_functions.h"
#include "neug/compiler/function/arithmetic/divide.h"
#include "neug/compiler/function/arithmetic/modulo.h"
#include "neug/compiler/function/arithmetic/multiply.h"
#include "neug/compiler/function/arithmetic/negate.h"
#include "neug/compiler/function/arithmetic/subtract.h"
#include "neug/compiler/function/list/functions/list_concat_function.h"
#include "neug/compiler/function/list/vector_list_functions.h"
#include "neug/compiler/function/scalar_function.h"
#include "neug/compiler/function/string/vector_string_functions.h"
#include "neug/utils/exception/exception.h"
#include "neug/utils/property/types.h"

using namespace neug::common;

namespace neug {
namespace function {

namespace {

Interval engineInterval(const compiler_impl::interval_t& input) {
  Interval result;
  result.months = input.months;
  result.days = input.days;
  result.micros = input.micros;
  return result;
}

struct AddTimestampMillis {
  static void operation(const compiler_impl::timestamp_ms_t& left,
                        const compiler_impl::interval_t& right,
                        compiler_impl::timestamp_ms_t& result) {
    result.value = (DateTime(left.value) + engineInterval(right)).milli_second;
  }

  static void operation(const compiler_impl::interval_t& left,
                        const compiler_impl::timestamp_ms_t& right,
                        compiler_impl::timestamp_ms_t& result) {
    operation(right, left, result);
  }
};

struct SubtractDates {
  static void operation(const compiler_impl::date_t& left,
                        const compiler_impl::date_t& right,
                        compiler_impl::interval_t& result) {
    result = {0, static_cast<int32_t>(left - right), 0};
  }
};

struct SubtractTimestampMillis {
  static void operation(const compiler_impl::timestamp_ms_t& left,
                        const compiler_impl::interval_t& right,
                        compiler_impl::timestamp_ms_t& result) {
    result.value = (DateTime(left.value) - engineInterval(right)).milli_second;
  }

  static void operation(const compiler_impl::timestamp_ms_t& left,
                        const compiler_impl::timestamp_ms_t& right,
                        compiler_impl::interval_t& result) {
    const auto interval = DateTime(left.value) - DateTime(right.value);
    result = {interval.months, interval.days, interval.micros};
  }
};

}  // namespace

template <typename FUNC>
static std::unique_ptr<ScalarFunction> getUnaryFunction(
    std::string name, DataTypeId operandTypeID) {
  function::scalar_func_exec_t execFunc;
  common::TypeUtils::visit(
      DataType(operandTypeID),
      [&]<NumericTypes T>(T) {
        execFunc = ScalarFunction::UnaryExecFunction<T, T, FUNC>;
      },
      [](auto) { NEUG_UNREACHABLE; });
  return std::make_unique<ScalarFunction>(
      std::move(name), std::vector<DataTypeId>{operandTypeID}, operandTypeID,
      execFunc);
}

template <typename FUNC, typename OPERAND_TYPE,
          typename RETURN_TYPE = OPERAND_TYPE>
static std::unique_ptr<ScalarFunction> getUnaryFunction(
    std::string name, DataTypeId operandTypeID, DataTypeId resultTypeID) {
  return std::make_unique<ScalarFunction>(
      std::move(name), std::vector<DataTypeId>{operandTypeID}, resultTypeID,
      ScalarFunction::UnaryExecFunction<OPERAND_TYPE, RETURN_TYPE, FUNC>);
}

template <typename FUNC>
static std::unique_ptr<ScalarFunction> getBinaryFunction(
    std::string name, common::DataTypeId operandTypeID) {
  function::scalar_func_exec_t execFunc;
  common::TypeUtils::visit(
      common::DataType(operandTypeID),
      [&]<common::NumericTypes T>(T) {
        execFunc = ScalarFunction::BinaryExecFunction<T, T, T, FUNC>;
      },
      [](auto) { NEUG_UNREACHABLE; });
  return std::make_unique<ScalarFunction>(
      std::move(name),
      std::vector<common::DataTypeId>{operandTypeID, operandTypeID},
      operandTypeID, execFunc);
}

template <typename FUNC, typename OPERAND_TYPE,
          typename RETURN_TYPE = OPERAND_TYPE>
static std::unique_ptr<ScalarFunction> getBinaryFunction(
    std::string name, DataTypeId operandTypeID, DataTypeId resultTypeID) {
  return std::make_unique<ScalarFunction>(
      std::move(name), std::vector<DataTypeId>{operandTypeID, operandTypeID},
      resultTypeID,
      ScalarFunction::BinaryExecFunction<OPERAND_TYPE, OPERAND_TYPE,
                                         RETURN_TYPE, FUNC>);
}

function_set AddFunction::getFunctionSet() {
  function_set result;
  for (auto typeID : LogicalTypeUtils::getNumericalDataTypeIds()) {
    result.push_back(getBinaryFunction<Add>(name, typeID));
  }

  // list + list -> list
  auto func = std::make_unique<ScalarFunction>(
      name, std::vector<DataTypeId>{DataTypeId::kList, DataTypeId::kList},
      DataTypeId::kList,
      ScalarFunction::BinaryExecListStructFunction<list_entry_t, list_entry_t,
                                                   list_entry_t, ListConcat>);
  // interval + interval → interval
  result.push_back(getBinaryFunction<Add, compiler_impl::interval_t,
                                     compiler_impl::interval_t>(
      name, DataTypeId::kInterval, DataTypeId::kInterval));
  // date + int → date
  result.push_back(make_unique<ScalarFunction>(
      name, std::vector<DataTypeId>{DataTypeId::kDate, DataTypeId::kInt64},
      DataTypeId::kDate,
      ScalarFunction::BinaryExecFunction<compiler_impl::date_t, int64_t,
                                         compiler_impl::date_t, Add>));
  // int + date → date
  result.push_back(make_unique<ScalarFunction>(
      name, std::vector<DataTypeId>{DataTypeId::kInt64, DataTypeId::kDate},
      DataTypeId::kDate,
      ScalarFunction::BinaryExecFunction<int64_t, compiler_impl::date_t,
                                         compiler_impl::date_t, Add>));
  // date + interval → date
  result.push_back(make_unique<ScalarFunction>(
      name, std::vector<DataTypeId>{DataTypeId::kDate, DataTypeId::kInterval},
      DataTypeId::kDate,
      ScalarFunction::BinaryExecFunction<compiler_impl::date_t,
                                         compiler_impl::interval_t,
                                         compiler_impl::date_t, Add>));
  // interval + date → date
  result.push_back(make_unique<ScalarFunction>(
      name, std::vector<DataTypeId>{DataTypeId::kInterval, DataTypeId::kDate},
      DataTypeId::kDate,
      ScalarFunction::BinaryExecFunction<compiler_impl::interval_t,
                                         compiler_impl::date_t,
                                         compiler_impl::date_t, Add>));
  // timestamp + interval → timestamp
  result.push_back(make_unique<ScalarFunction>(
      name,
      std::vector<DataTypeId>{DataTypeId::kTimestampMs, DataTypeId::kInterval},
      DataTypeId::kTimestampMs,
      ScalarFunction::BinaryExecFunction<
          compiler_impl::timestamp_ms_t, compiler_impl::interval_t,
          compiler_impl::timestamp_ms_t, AddTimestampMillis>));
  // interval + timestamp → timestamp
  result.push_back(make_unique<ScalarFunction>(
      name,
      std::vector<DataTypeId>{DataTypeId::kInterval, DataTypeId::kTimestampMs},
      DataTypeId::kTimestampMs,
      ScalarFunction::BinaryExecFunction<
          compiler_impl::interval_t, compiler_impl::timestamp_ms_t,
          compiler_impl::timestamp_ms_t, AddTimestampMillis>));
  return result;
}

function_set SubtractFunction::getFunctionSet() {
  function_set result;
  for (auto typeID : LogicalTypeUtils::getNumericalDataTypeIds()) {
    result.push_back(getBinaryFunction<Subtract>(name, typeID));
  }
  // date - date → interval
  result.push_back(getBinaryFunction<SubtractDates, compiler_impl::date_t,
                                     compiler_impl::interval_t>(
      name, DataTypeId::kDate, DataTypeId::kInterval));
  // date - integer → date
  result.push_back(make_unique<ScalarFunction>(
      name, std::vector<DataTypeId>{DataTypeId::kDate, DataTypeId::kInt64},
      DataTypeId::kDate,
      ScalarFunction::BinaryExecFunction<compiler_impl::date_t, int64_t,
                                         compiler_impl::date_t, Subtract>));
  // date - interval → date
  result.push_back(make_unique<ScalarFunction>(
      name, std::vector<DataTypeId>{DataTypeId::kDate, DataTypeId::kInterval},
      DataTypeId::kDate,
      ScalarFunction::BinaryExecFunction<compiler_impl::date_t,
                                         compiler_impl::interval_t,
                                         compiler_impl::date_t, Subtract>));
  // timestamp - timestamp → interval
  result.push_back(
      getBinaryFunction<SubtractTimestampMillis, compiler_impl::timestamp_ms_t,
                        compiler_impl::interval_t>(
          name, DataTypeId::kTimestampMs, DataTypeId::kInterval));
  // timestamp - interval → timestamp
  result.push_back(make_unique<ScalarFunction>(
      name,
      std::vector<DataTypeId>{DataTypeId::kTimestampMs, DataTypeId::kInterval},
      DataTypeId::kTimestampMs,
      ScalarFunction::BinaryExecFunction<
          compiler_impl::timestamp_ms_t, compiler_impl::interval_t,
          compiler_impl::timestamp_ms_t, SubtractTimestampMillis>));
  // interval - interval → interval
  result.push_back(getBinaryFunction<Subtract, compiler_impl::interval_t,
                                     compiler_impl::interval_t>(
      name, DataTypeId::kInterval, DataTypeId::kInterval));
  return result;
}

function_set MultiplyFunction::getFunctionSet() {
  function_set result;
  for (auto typeID : LogicalTypeUtils::getNumericalDataTypeIds()) {
    result.push_back(getBinaryFunction<Multiply>(name, typeID));
  }
  return result;
}

function_set DivideFunction::getFunctionSet() {
  function_set result;
  for (auto typeID : LogicalTypeUtils::getNumericalDataTypeIds()) {
    result.push_back(getBinaryFunction<Divide>(name, typeID));
  }
  // interval / int → interval
  result.push_back(make_unique<ScalarFunction>(
      name, std::vector<DataTypeId>{DataTypeId::kInterval, DataTypeId::kInt64},
      DataTypeId::kInterval,
      ScalarFunction::BinaryExecFunction<compiler_impl::interval_t, int64_t,
                                         compiler_impl::interval_t, Divide>));
  return result;
}

function_set ModuloFunction::getFunctionSet() {
  function_set result;
  for (auto typeID : LogicalTypeUtils::getNumericalDataTypeIds()) {
    result.push_back(getBinaryFunction<Modulo>(name, typeID));
  }
  return result;
}

function_set PowerFunction::getFunctionSet() {
  function_set result;
  // double ^ double -> double
  result.push_back(getBinaryFunction<Power, double>(name, DataTypeId::kDouble,
                                                    DataTypeId::kDouble));
  return result;
}

function_set AbsFunction::getFunctionSet() {
  function_set result;
  for (auto& typeID : LogicalTypeUtils::getNumericalDataTypeIds()) {
    result.push_back(getUnaryFunction<Abs>(name, typeID));
  }
  return result;
}

function_set NegateFunction::getFunctionSet() {
  function_set result;
  for (auto& typeID : LogicalTypeUtils::getNumericalDataTypeIds()) {
    result.push_back(getUnaryFunction<Negate>(name, typeID));
  }
  return result;
}

}  // namespace function
}  // namespace neug
