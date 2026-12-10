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

#include "neug/compiler/function/cast/vector_cast_functions.h"
#include <utility>
#include <vector>

#include "neug/common/types/value.h"
#include "neug/compiler/binder/expression/expression_util.h"
#include "neug/compiler/binder/expression/literal_expression.h"
#include "neug/compiler/binder/expression/scalar_function_expression.h"
#include "neug/compiler/catalog/catalog.h"
#include "neug/compiler/common/types/types.h"
#include "neug/compiler/function/built_in_function_utils.h"
#include "neug/compiler/function/cast/functions/cast_array.h"
#include "neug/compiler/function/cast/functions/cast_from_string_functions.h"
#include "neug/compiler/function/cast/functions/cast_functions.h"
#include "neug/compiler/function/list/vector_list_functions.h"
#include "neug/compiler/function/neug_scalar_function.h"
#include "neug/compiler/function/scalar_function.h"
#include "neug/compiler/main/client_context.h"
#include "neug/utils/exception/exception.h"

using namespace neug::common;
using namespace neug::binder;

namespace neug {
namespace function {

struct CastChildFunctionExecutor {
  template <typename OPERAND_TYPE, typename RESULT_TYPE, typename FUNC,
            typename OP_WRAPPER>
  static void executeSwitch(common::ValueVector& operand,
                            common::SelectionVector*,
                            common::ValueVector& result,
                            common::SelectionVector*, void* dataPtr) {
    auto numOfEntries =
        reinterpret_cast<CastFunctionBindData*>(dataPtr)->numOfEntries;
    for (auto i = 0u; i < numOfEntries; i++) {
      result.setNull(i, operand.isNull(i));
      if (!result.isNull(i)) {
        OP_WRAPPER::template operation<OPERAND_TYPE, RESULT_TYPE, FUNC>(
            (void*) (&operand), i, (void*) (&result), i, dataPtr);
      }
    }
  }
};

static void validateStructCast(const DataType& inputType,
                               const DataType& resultType) {
  auto errorMsg = stringFormat("Unsupported casting function from {} to {}.",
                               inputType.ToString(), resultType.ToString());
  if (inputType.id() != DataTypeId::kStruct ||
      resultType.id() != DataTypeId::kStruct ||
      StructType::GetNumFields(inputType) !=
          StructType::GetNumFields(resultType) ||
      StructType::GetFieldNames(inputType) !=
          StructType::GetFieldNames(resultType)) {
    THROW_CONVERSION_EXCEPTION(errorMsg);
  }
}

static void resolveNestedVector(std::shared_ptr<ValueVector> inputVector,
                                ValueVector* resultVector,
                                uint64_t numOfEntries,
                                CastFunctionBindData* dataPtr) {
  const auto* inputType = &inputVector->dataType;
  const auto* resultType = &resultVector->dataType;
  while (true) {
    if ((getPhysicalType(inputType->id()) == PhysicalTypeID::LIST ||
         getPhysicalType(inputType->id()) == PhysicalTypeID::ARRAY) &&
        (getPhysicalType(resultType->id()) == PhysicalTypeID::LIST ||
         getPhysicalType(resultType->id()) == PhysicalTypeID::ARRAY)) {
      // copy data and nullmask from input
      memcpy(resultVector->getData(), inputVector->getData(),
             numOfEntries * resultVector->getNumBytesPerValue());
      resultVector->setNullFromBits(inputVector->getNullMask().getData(), 0, 0,
                                    numOfEntries);

      numOfEntries = ListVector::getDataVectorSize(inputVector.get());
      ListVector::resizeDataVector(resultVector, numOfEntries);

      inputVector = ListVector::getSharedDataVector(inputVector.get());
      resultVector = ListVector::getDataVector(resultVector);
      inputType = &inputVector->dataType;
      resultType = &resultVector->dataType;
    } else if (inputType->id() == DataTypeId::kStruct &&
               getPhysicalType(resultType->id()) == PhysicalTypeID::STRUCT) {
      validateStructCast(*inputType, *resultType);

      // copy data and nullmask from input
      memcpy(resultVector->getData(), inputVector->getData(),
             numOfEntries * resultVector->getNumBytesPerValue());
      resultVector->setNullFromBits(inputVector->getNullMask().getData(), 0, 0,
                                    numOfEntries);

      auto inputFieldVectors = StructVector::getFieldVectors(inputVector.get());
      auto resultFieldVectors = StructVector::getFieldVectors(resultVector);
      for (auto i = 0u; i < inputFieldVectors.size(); i++) {
        resolveNestedVector(inputFieldVectors[i], resultFieldVectors[i].get(),
                            numOfEntries, dataPtr);
      }
      return;
    } else {
      break;
    }
  }

  // non-nested types
  if (inputType->id() != resultType->id()) {
    auto func = CastFunction::bindCastFunction<CastChildFunctionExecutor>(
                    "CAST", *inputType, *resultType)
                    ->execFunc;
    std::vector<std::shared_ptr<ValueVector>> childParams{inputVector};
    dataPtr->numOfEntries = numOfEntries;
    func(childParams, SelectionVector::fromValueVectors(childParams),
         *resultVector, resultVector->getSelVectorPtr(), (void*) dataPtr);
  } else {
    for (auto i = 0u; i < numOfEntries; i++) {
      resultVector->copyFromVectorData(i, inputVector.get(), i);
    }
  }
}

static void nestedTypesCastExecFunction(
    const std::vector<std::shared_ptr<common::ValueVector>>& params,
    const std::vector<common::SelectionVector*>& paramSelVectors,
    common::ValueVector& result, common::SelectionVector* resultSelVector,
    void*) {
  NEUG_ASSERT(params.size() == 1);
  result.resetAuxiliaryBuffer();
  const auto& inputVector = params[0];
  const auto* inputVectorSelVector = paramSelVectors[0];

  // Check whether any fixed-size array entries need runtime length validation.
  if (CastArrayHelper::requiresArrayEntryValidation(inputVector->dataType,
                                                    result.dataType)) {
    for (auto i = 0u; i < inputVectorSelVector->getSelSize(); i++) {
      auto pos = (*inputVectorSelVector)[i];
      CastArrayHelper::validateArrayEntries(inputVector.get(), result.dataType,
                                            pos);
    }
  };

  auto& selVector = *inputVectorSelVector;
  auto bindData = CastFunctionBindData(result.dataType.copy());
  auto numOfEntries = selVector[selVector.getSelSize() - 1] + 1;
  resolveNestedVector(inputVector, &result, numOfEntries, &bindData);
  if (inputVector->state->isFlat()) {
    resultSelVector->setToFiltered();
    (*resultSelVector)[0] = (*inputVectorSelVector)[0];
  }
}

static bool hasImplicitCastList(const DataType& srcType,
                                const DataType& dstType) {
  return CastFunction::hasImplicitCast(::ListType::GetChildType(srcType),
                                       ::ListType::GetChildType(dstType));
}

static bool hasImplicitCastArray(const DataType& srcType,
                                 const DataType& dstType) {
  if (ArrayType::GetNumElements(srcType) !=
      ArrayType::GetNumElements(dstType)) {
    return false;
  }
  return CastFunction::hasImplicitCast(ArrayType::GetChildType(srcType),
                                       ArrayType::GetChildType(dstType));
}

static bool hasImplicitCastStruct(const DataType& srcType,
                                  const DataType& dstType) {
  const auto& srcFieldNames = StructType::GetFieldNames(srcType);
  const auto& dstFieldNames = StructType::GetFieldNames(dstType);
  const auto& srcFieldTypes = StructType::GetChildTypes(srcType);
  const auto& dstFieldTypes = StructType::GetChildTypes(dstType);
  if (srcFieldTypes.size() != dstFieldTypes.size() ||
      srcFieldNames != dstFieldNames) {
    return false;
  }
  for (auto i = 0u; i < srcFieldTypes.size(); i++) {
    if (!CastFunction::hasImplicitCast(srcFieldTypes[i], dstFieldTypes[i])) {
      return false;
    }
  }
  return true;
}

static bool hasImplicitCastMap(const DataType& srcType,
                               const DataType& dstType) {
  const auto& srcKeyType = MapType::GetKeyType(srcType);
  const auto& srcValueType = MapType::GetValueType(srcType);
  const auto& dstKeyType = MapType::GetKeyType(dstType);
  const auto& dstValueType = MapType::GetValueType(dstType);
  return CastFunction::hasImplicitCast(srcKeyType, dstKeyType) &&
         CastFunction::hasImplicitCast(srcValueType, dstValueType);
}

bool CastFunction::hasImplicitCast(const DataType& srcType,
                                   const DataType& dstType) {
  if (LogicalTypeUtils::isNested(srcType) &&
      LogicalTypeUtils::isNested(dstType)) {
    if (srcType.id() != dstType.id()) {
      return false;
    }
    switch (srcType.id()) {
    case DataTypeId::kList:
      return hasImplicitCastList(srcType, dstType);
    case DataTypeId::kArray:
      return hasImplicitCastArray(srcType, dstType);
    case DataTypeId::kStruct:
      return hasImplicitCastStruct(srcType, dstType);
    case DataTypeId::kMap:
      return hasImplicitCastMap(srcType, dstType);
    default:
      // LCOV_EXCL_START
      NEUG_UNREACHABLE;
      // LCOV_EXCL_END
    }
  }
  if (BuiltInFunctionsUtils::getCastCost(srcType.id(), dstType.id()) !=
      UNDEFINED_CAST_COST) {
    return true;
  }
  // TODO(Jiamin): there are still other special cases
  // We allow cast between any numerical types
  if (LogicalTypeUtils::isNumerical(srcType) &&
      LogicalTypeUtils::isNumerical(dstType)) {
    return true;
  }
  return false;
}

template <typename EXECUTOR = UnaryFunctionExecutor>
static std::unique_ptr<ScalarFunction> bindCastFromStringFunction(
    const std::string& functionName, const DataType& targetType) {
  scalar_func_exec_t execFunc;
  switch (targetType.id()) {
  case DataTypeId::kDate: {
    execFunc = ScalarFunction::UnaryCastStringExecFunction<
        neug_string_t, compiler_impl::date_t, CastString, EXECUTOR>;
  } break;
  case DataTypeId::kTimestampMs: {
    execFunc = ScalarFunction::UnaryCastStringExecFunction<
        neug_string_t, compiler_impl::timestamp_ms_t, CastString, EXECUTOR>;
  } break;
  case DataTypeId::kInterval: {
    execFunc = ScalarFunction::UnaryCastStringExecFunction<
        neug_string_t, compiler_impl::interval_t, CastString, EXECUTOR>;
  } break;
  case DataTypeId::kVarchar: {
    execFunc =
        ScalarFunction::UnaryCastExecFunction<neug_string_t, neug_string_t,
                                              CastToString, EXECUTOR>;
  } break;
  case DataTypeId::kBoolean: {
    execFunc =
        ScalarFunction::UnaryCastStringExecFunction<neug_string_t, bool,
                                                    CastString, EXECUTOR>;
  } break;
  case DataTypeId::kDouble: {
    execFunc =
        ScalarFunction::UnaryCastStringExecFunction<neug_string_t, double,
                                                    CastString, EXECUTOR>;
  } break;
  case DataTypeId::kFloat: {
    execFunc =
        ScalarFunction::UnaryCastStringExecFunction<neug_string_t, float,
                                                    CastString, EXECUTOR>;
  } break;
  case DataTypeId::kInt64: {
    execFunc =
        ScalarFunction::UnaryCastStringExecFunction<neug_string_t, int64_t,
                                                    CastString, EXECUTOR>;
  } break;
  case DataTypeId::kInt32: {
    execFunc =
        ScalarFunction::UnaryCastStringExecFunction<neug_string_t, int32_t,
                                                    CastString, EXECUTOR>;
  } break;
  case DataTypeId::kInt16: {
    execFunc =
        ScalarFunction::UnaryCastStringExecFunction<neug_string_t, int16_t,
                                                    CastString, EXECUTOR>;
  } break;
  case DataTypeId::kInt8: {
    execFunc =
        ScalarFunction::UnaryCastStringExecFunction<neug_string_t, int8_t,
                                                    CastString, EXECUTOR>;
  } break;
  case DataTypeId::kUInt64: {
    execFunc =
        ScalarFunction::UnaryCastStringExecFunction<neug_string_t, uint64_t,
                                                    CastString, EXECUTOR>;
  } break;
  case DataTypeId::kUInt32: {
    execFunc =
        ScalarFunction::UnaryCastStringExecFunction<neug_string_t, uint32_t,
                                                    CastString, EXECUTOR>;
  } break;
  case DataTypeId::kUInt16: {
    execFunc =
        ScalarFunction::UnaryCastStringExecFunction<neug_string_t, uint16_t,
                                                    CastString, EXECUTOR>;
  } break;
  case DataTypeId::kUInt8: {
    execFunc =
        ScalarFunction::UnaryCastStringExecFunction<neug_string_t, uint8_t,
                                                    CastString, EXECUTOR>;
  } break;
  case DataTypeId::kArray:
  case DataTypeId::kList: {
    execFunc =
        ScalarFunction::UnaryCastStringExecFunction<neug_string_t, list_entry_t,
                                                    CastString, EXECUTOR>;
  } break;
  case DataTypeId::kMap: {
    execFunc =
        ScalarFunction::UnaryCastStringExecFunction<neug_string_t, map_entry_t,
                                                    CastString, EXECUTOR>;
  } break;
  case DataTypeId::kStruct: {
    execFunc = ScalarFunction::UnaryCastStringExecFunction<
        neug_string_t, struct_entry_t, CastString, EXECUTOR>;
  } break;
  default:
    THROW_CONVERSION_EXCEPTION(
        stringFormat("Unsupported casting function from STRING to {}.",
                     targetType.ToString()));
  }
  return std::make_unique<ScalarFunction>(
      functionName, std::vector<DataTypeId>{DataTypeId::kVarchar},
      targetType.id(), execFunc);
}

template <typename EXECUTOR = UnaryFunctionExecutor>
static std::unique_ptr<ScalarFunction> bindCastToStringFunction(
    const std::string& functionName, const DataType& sourceType) {
  scalar_func_exec_t func;
  switch (sourceType.id()) {
  case DataTypeId::kBoolean: {
    func = ScalarFunction::UnaryCastExecFunction<bool, neug_string_t,
                                                 CastToString, EXECUTOR>;
  } break;
  case DataTypeId::kInt64: {
    func = ScalarFunction::UnaryCastExecFunction<int64_t, neug_string_t,
                                                 CastToString, EXECUTOR>;
  } break;
  case DataTypeId::kInt32: {
    func = ScalarFunction::UnaryCastExecFunction<int32_t, neug_string_t,
                                                 CastToString, EXECUTOR>;
  } break;
  case DataTypeId::kInt16: {
    func = ScalarFunction::UnaryCastExecFunction<int16_t, neug_string_t,
                                                 CastToString, EXECUTOR>;
  } break;
  case DataTypeId::kInt8: {
    func = ScalarFunction::UnaryCastExecFunction<int8_t, neug_string_t,
                                                 CastToString, EXECUTOR>;
  } break;
  case DataTypeId::kUInt64: {
    func = ScalarFunction::UnaryCastExecFunction<uint64_t, neug_string_t,
                                                 CastToString, EXECUTOR>;
  } break;
  case DataTypeId::kUInt32: {
    func = ScalarFunction::UnaryCastExecFunction<uint32_t, neug_string_t,
                                                 CastToString, EXECUTOR>;
  } break;
  case DataTypeId::kUInt16: {
    func = ScalarFunction::UnaryCastExecFunction<uint16_t, neug_string_t,
                                                 CastToString, EXECUTOR>;
  } break;
  case DataTypeId::kUInt8: {
    func = ScalarFunction::UnaryCastExecFunction<uint8_t, neug_string_t,
                                                 CastToString, EXECUTOR>;
  } break;
  case DataTypeId::kDouble: {
    func = ScalarFunction::UnaryCastExecFunction<double, neug_string_t,
                                                 CastToString, EXECUTOR>;
  } break;
  case DataTypeId::kFloat: {
    func = ScalarFunction::UnaryCastExecFunction<float, neug_string_t,
                                                 CastToString, EXECUTOR>;
  } break;
  case DataTypeId::kDate: {
    func = ScalarFunction::UnaryCastExecFunction<
        compiler_impl::date_t, neug_string_t, CastToString, EXECUTOR>;
  } break;
  case DataTypeId::kTimestampMs: {
    func = ScalarFunction::UnaryCastExecFunction<
        compiler_impl::timestamp_ms_t, neug_string_t, CastToString, EXECUTOR>;
  } break;
  case DataTypeId::kInterval: {
    func = ScalarFunction::UnaryCastExecFunction<
        compiler_impl::interval_t, neug_string_t, CastToString, EXECUTOR>;
  } break;
  case DataTypeId::kInternalId: {
    func = ScalarFunction::UnaryCastExecFunction<internalID_t, neug_string_t,
                                                 CastToString, EXECUTOR>;
  } break;
  case DataTypeId::kArray:
  case DataTypeId::kList: {
    func = ScalarFunction::UnaryCastExecFunction<list_entry_t, neug_string_t,
                                                 CastToString, EXECUTOR>;
  } break;
  case DataTypeId::kMap: {
    func = ScalarFunction::UnaryCastExecFunction<map_entry_t, neug_string_t,
                                                 CastToString, EXECUTOR>;
  } break;
  case DataTypeId::kVertex: {
    func = ScalarFunction::UnaryCastExecFunction<struct_entry_t, neug_string_t,
                                                 CastNodeToString, EXECUTOR>;
  } break;
  case DataTypeId::kEdge: {
    func = ScalarFunction::UnaryCastExecFunction<struct_entry_t, neug_string_t,
                                                 CastRelToString, EXECUTOR>;
  } break;
  case DataTypeId::kPath:
  case DataTypeId::kStruct: {
    func = ScalarFunction::UnaryCastExecFunction<struct_entry_t, neug_string_t,
                                                 CastToString, EXECUTOR>;
  } break;
  default:
    NEUG_UNREACHABLE;
  }
  return std::make_unique<ScalarFunction>(
      functionName, std::vector<DataTypeId>{sourceType.id()},
      DataTypeId::kVarchar, func);
}

template <typename DST_TYPE, typename OP,
          typename EXECUTOR = UnaryFunctionExecutor>
static std::unique_ptr<ScalarFunction> bindCastToNumericFunction(
    const std::string& functionName, const DataType& sourceType,
    const DataType& targetType) {
  scalar_func_exec_t func;
  switch (sourceType.id()) {
  case DataTypeId::kInt8: {
    func = ScalarFunction::UnaryExecFunction<int8_t, DST_TYPE, OP, EXECUTOR>;
  } break;
  case DataTypeId::kInt16: {
    func = ScalarFunction::UnaryExecFunction<int16_t, DST_TYPE, OP, EXECUTOR>;
  } break;
  case DataTypeId::kInt32: {
    func = ScalarFunction::UnaryExecFunction<int32_t, DST_TYPE, OP, EXECUTOR>;
  } break;
  case DataTypeId::kInt64: {
    func = ScalarFunction::UnaryExecFunction<int64_t, DST_TYPE, OP, EXECUTOR>;
  } break;
  case DataTypeId::kUInt8: {
    func = ScalarFunction::UnaryExecFunction<uint8_t, DST_TYPE, OP, EXECUTOR>;
  } break;
  case DataTypeId::kUInt16: {
    func = ScalarFunction::UnaryExecFunction<uint16_t, DST_TYPE, OP, EXECUTOR>;
  } break;
  case DataTypeId::kUInt32: {
    func = ScalarFunction::UnaryExecFunction<uint32_t, DST_TYPE, OP, EXECUTOR>;
  } break;
  case DataTypeId::kUInt64: {
    func = ScalarFunction::UnaryExecFunction<uint64_t, DST_TYPE, OP, EXECUTOR>;
  } break;
  case DataTypeId::kFloat: {
    func = ScalarFunction::UnaryExecFunction<float, DST_TYPE, OP, EXECUTOR>;
  } break;
  case DataTypeId::kDouble: {
    func = ScalarFunction::UnaryExecFunction<double, DST_TYPE, OP, EXECUTOR>;
  } break;
  default:
    THROW_CONVERSION_EXCEPTION(
        stringFormat("Unsupported casting function from {} to {}.",
                     sourceType.ToString(), targetType.ToString()));
  }
  return std::make_unique<ScalarFunction>(
      functionName, std::vector<DataTypeId>{sourceType.id()}, targetType.id(),
      func);
}

static std::unique_ptr<ScalarFunction> bindCastBetweenNested(
    const std::string& functionName, const DataType& sourceType,
    const DataType& targetType) {
  switch (sourceType.id()) {
  case DataTypeId::kList:
  case DataTypeId::kMap:
  case DataTypeId::kStruct:
  case DataTypeId::kUnknown:
  case DataTypeId::kArray: {
    // todo: compile time checking of nested types
    if (CastArrayHelper::checkCompatibleNestedTypes(sourceType.id(),
                                                    targetType.id())) {
      return std::make_unique<ScalarFunction>(
          functionName, std::vector<DataTypeId>{sourceType.id()},
          targetType.id(), nestedTypesCastExecFunction);
    }
    [[fallthrough]];
  }
  default:
    THROW_CONVERSION_EXCEPTION(
        stringFormat("Unsupported casting function from {} to {}.",
                     LogicalTypeUtils::toString(sourceType.id()),
                     LogicalTypeUtils::toString(targetType.id())));
  }
}

template <typename EXECUTOR = UnaryFunctionExecutor, typename DST_TYPE>
static std::unique_ptr<ScalarFunction> bindCastToDateFunction(
    const std::string& functionName, const DataType& sourceType,
    const DataType& dstType) {
  scalar_func_exec_t func;
  switch (sourceType.id()) {
  case DataTypeId::kTimestampMs:
    func = ScalarFunction::UnaryExecFunction<compiler_impl::timestamp_ms_t,
                                             DST_TYPE, CastToDate, EXECUTOR>;
    break;
  // LCOV_EXCL_START
  default:
    THROW_CONVERSION_EXCEPTION(
        stringFormat("Unsupported casting function from {} to {}.",
                     sourceType.ToString(), dstType.ToString()));
    // LCOV_EXCL_END
  }
  return std::make_unique<ScalarFunction>(
      functionName, std::vector<DataTypeId>{sourceType.id()}, DataTypeId::kDate,
      func);
}

template <typename EXECUTOR = UnaryFunctionExecutor, typename DST_TYPE>
static std::unique_ptr<ScalarFunction> bindCastToTimestampFunction(
    const std::string& functionName, const DataType& sourceType,
    const DataType& dstType) {
  scalar_func_exec_t func;
  switch (sourceType.id()) {
  case DataTypeId::kDate: {
    func = ScalarFunction::UnaryExecFunction<compiler_impl::date_t, DST_TYPE,
                                             CastDateToTimestamp, EXECUTOR>;
  } break;
  case DataTypeId::kTimestampMs: {
    func = ScalarFunction::UnaryExecFunction<compiler_impl::timestamp_ms_t,
                                             DST_TYPE, CastBetweenTimestamp,
                                             EXECUTOR>;
  } break;
  default:
    THROW_CONVERSION_EXCEPTION(
        stringFormat("Unsupported casting function from {} to {}.",
                     sourceType.ToString(), dstType.ToString()));
  }
  return std::make_unique<ScalarFunction>(
      functionName, std::vector<DataTypeId>{sourceType.id()},
      DataTypeId::kTimestampMs, func);
}

template <CastExecutor EXECUTOR>
std::unique_ptr<ScalarFunction> CastFunction::bindCastFunction(
    const std::string& functionName, const DataType& sourceType,
    const DataType& targetType) {
  auto sourceTypeID = sourceType.id();
  auto targetTypeID = targetType.id();
  if (sourceTypeID == DataTypeId::kVarchar) {
    return bindCastFromStringFunction<EXECUTOR>(functionName, targetType);
  }
  switch (targetTypeID) {
  case DataTypeId::kVarchar: {
    return bindCastToStringFunction<EXECUTOR>(functionName, sourceType);
  }
  case DataTypeId::kDouble: {
    return bindCastToNumericFunction<double, CastToDouble, EXECUTOR>(
        functionName, sourceType, targetType);
  }
  case DataTypeId::kFloat: {
    return bindCastToNumericFunction<float, CastToFloat, EXECUTOR>(
        functionName, sourceType, targetType);
  }
  case DataTypeId::kInt64: {
    return bindCastToNumericFunction<int64_t, CastToInt64, EXECUTOR>(
        functionName, sourceType, targetType);
  }
  case DataTypeId::kInt32: {
    return bindCastToNumericFunction<int32_t, CastToInt32, EXECUTOR>(
        functionName, sourceType, targetType);
  }
  case DataTypeId::kInt16: {
    return bindCastToNumericFunction<int16_t, CastToInt16, EXECUTOR>(
        functionName, sourceType, targetType);
  }
  case DataTypeId::kInt8: {
    return bindCastToNumericFunction<int8_t, CastToInt8, EXECUTOR>(
        functionName, sourceType, targetType);
  }
  case DataTypeId::kUInt64: {
    return bindCastToNumericFunction<uint64_t, CastToUInt64, EXECUTOR>(
        functionName, sourceType, targetType);
  }
  case DataTypeId::kUInt32: {
    return bindCastToNumericFunction<uint32_t, CastToUInt32, EXECUTOR>(
        functionName, sourceType, targetType);
  }
  case DataTypeId::kUInt16: {
    return bindCastToNumericFunction<uint16_t, CastToUInt16, EXECUTOR>(
        functionName, sourceType, targetType);
  }
  case DataTypeId::kUInt8: {
    return bindCastToNumericFunction<uint8_t, CastToUInt8, EXECUTOR>(
        functionName, sourceType, targetType);
  }
  case DataTypeId::kDate: {
    return bindCastToDateFunction<EXECUTOR, compiler_impl::date_t>(
        functionName, sourceType, targetType);
  }
  case DataTypeId::kTimestampMs: {
    return bindCastToTimestampFunction<EXECUTOR, compiler_impl::timestamp_ms_t>(
        functionName, sourceType, targetType);
  }
  case DataTypeId::kList:
  case DataTypeId::kArray:
  case DataTypeId::kMap:
  case DataTypeId::kStruct: {
    return bindCastBetweenNested(functionName, sourceType, targetType);
  }
  default: {
    THROW_CONVERSION_EXCEPTION(
        stringFormat("Unsupported casting function from {} to {}.",
                     sourceType.ToString(), targetType.ToString()));
  }
  }
}

function_set CastToDateFunction::getFunctionSet() {
  function_set result;
  auto func = std::make_unique<NeugScalarFunction>(
      name, std::vector<DataTypeId>{DataTypeId::kVarchar}, DataTypeId::kDate,
      [](const std::vector<Value>& args) {
        return args[0].IsNull() ? Value(DataType::DATE)
                                : performCast<Date>(args[0]);
      });
  func->execFunc = CastFunction::bindCastFunction(name, DataType::Varchar(),
                                                  DataType(DataTypeId::kDate))
                       ->execFunc;
  result.push_back(std::move(func));
  return result;
}

function_set CastToTimestampFunction::getFunctionSet() {
  function_set result;
  auto func = std::make_unique<NeugScalarFunction>(
      name, std::vector<DataTypeId>{DataTypeId::kVarchar},
      DataTypeId::kTimestampMs, [](const std::vector<Value>& args) {
        return args[0].IsNull() ? Value(DataType::TIMESTAMP_MS)
                                : performCast<DateTime>(args[0]);
      });
  func->execFunc = CastFunction::bindCastFunction(name, DataType::Varchar(),
                                                  DataType::TIMESTAMP_MS)
                       ->execFunc;
  result.push_back(std::move(func));
  return result;
}

function_set DateTimeFunction::getFunctionSet() {
  function_set result;
  auto func = std::make_unique<NeugScalarFunction>(
      name, std::vector<DataTypeId>{DataTypeId::kVarchar},
      DataTypeId::kTimestampMs, [](const std::vector<Value>& args) {
        return args[0].IsNull() ? Value(DataType::TIMESTAMP_MS)
                                : performCast<DateTime>(args[0]);
      });
  // Reuse timestamp folding; dynamic strings convert in the execution engine.
  func->execFunc = CastFunction::bindCastFunction(name, DataType::Varchar(),
                                                  DataType::TIMESTAMP_MS)
                       ->execFunc;
  result.push_back(std::move(func));
  return result;
}

function_set CastToIntervalFunction::getFunctionSet() {
  function_set result;
  result.push_back(CastFunction::bindCastFunction(
      name, DataType::Varchar(), DataType(DataTypeId::kInterval)));
  return result;
}

static std::unique_ptr<FunctionBindData> castBindFunc(
    ScalarBindFuncInput input) {
  NEUG_ASSERT(input.arguments.size() == 2);
  // Bind target type.
  if (input.arguments[1]->expressionType != ExpressionType::LITERAL) {
    THROW_BINDER_EXCEPTION(
        stringFormat("Second parameter of CAST function must be a literal."));
  }
  auto literalExpr = input.arguments[1]->constPtrCast<LiteralExpression>();
  auto targetTypeStr = literalExpr->getValue().GetValue<std::string>();
  auto func = input.definition->ptrCast<ScalarFunction>();
  auto targetType = convertFromString(targetTypeStr, input.context);
  // For STRUCT type, we will need to check its field name in later stage
  // Otherwise, there will be bug for: RETURN cast({'a': 12, 'b': 12} AS
  // struct(c int64, d int64)); being allowed.
  if (targetType == input.arguments[0]->getDataType() &&
      targetType.id() != DataTypeId::kStruct) {  // No need to cast.
    return nullptr;
  }
  if (input.arguments[0]->expressionType == ExpressionType::FUNCTION) {
    auto source = input.arguments[0]->ptrCast<ScalarFunctionExpression>();
    if (source->getFunction().name == ListCreationFunction::name &&
        source->getNumChildren() == 0) {
      if (targetType.id() == DataTypeId::kArray) {
        THROW_CONVERSION_EXCEPTION("ARRAY value length mismatch for type " +
                                   targetType.ToString());
      }
      if (targetType.id() == DataTypeId::kList) {
        source->dataType = targetType.copy();
        source->getBindData()->resultType = targetType.copy();
        return nullptr;
      }
    }
  }
  if (ExpressionUtil::canCastStatically(*input.arguments[0], targetType) &&
      targetType.id() != DataTypeId::kStruct) {
    input.arguments[0]->cast(targetType);
    return nullptr;
  }
  try {
    func->execFunc = CastFunction::bindCastFunction(
                         "CAST_TO_" + targetTypeStr,
                         input.arguments[0]->getDataType(), targetType)
                         ->execFunc;
  } catch (...) {}
  auto bindData =
      std::make_unique<function::CastFunctionBindData>(targetType.copy());
  auto inputTypes = ExpressionUtil::getDataTypes(input.arguments);
  bindData->paramTypes = std::move(inputTypes);
  return bindData;
}

static Value castValue(const Value& input, const DataType& targetType) {
  if (input.IsNull()) {
    return Value(targetType);
  }
  if (input.type() == targetType) {
    return input;
  }
  if (targetType.id() == DataTypeId::kList ||
      targetType.id() == DataTypeId::kArray) {
    const std::vector<Value>* sourceChildren = nullptr;
    if (input.type().id() == DataTypeId::kList) {
      sourceChildren = &ListValue::GetChildren(input);
    } else if (input.type().id() == DataTypeId::kArray) {
      sourceChildren = &ArrayValue::GetChildren(input);
    } else {
      THROW_CONVERSION_EXCEPTION("Unsupported casting function from " +
                                 input.type().ToString() + " to " +
                                 targetType.ToString());
    }
    if (targetType.id() == DataTypeId::kArray &&
        sourceChildren->size() != ArrayType::GetNumElements(targetType)) {
      THROW_CONVERSION_EXCEPTION("ARRAY value length mismatch for type " +
                                 targetType.ToString());
    }
    const auto& childType = targetType.id() == DataTypeId::kList
                                ? ListType::GetChildType(targetType)
                                : ArrayType::GetChildType(targetType);
    std::vector<Value> children;
    children.reserve(sourceChildren->size());
    for (const auto& child : *sourceChildren) {
      children.push_back(castValue(child, childType));
    }
    if (targetType.id() == DataTypeId::kList) {
      return Value::LIST(childType, std::move(children));
    }
    return Value::ARRAY(targetType, std::move(children));
  }
  if (targetType.id() == DataTypeId::kStruct) {
    validateStructCast(input.type(), targetType);
    const auto& sourceChildren = StructValue::GetChildren(input);
    const auto& targetChildTypes = StructType::GetChildTypes(targetType);
    std::vector<Value> children;
    children.reserve(sourceChildren.size());
    for (size_t i = 0; i < sourceChildren.size(); ++i) {
      children.push_back(castValue(sourceChildren[i], targetChildTypes[i]));
    }
    return Value::STRUCT(targetType, std::move(children));
  }
  switch (targetType.id()) {
  case DataTypeId::kInt64:
    return performCast<int64_t>(input);
  case DataTypeId::kInt32:
    return performCast<int32_t>(input);
  case DataTypeId::kFloat:
    return performCast<float>(input);
  case DataTypeId::kDouble:
    return performCast<double>(input);
  case DataTypeId::kVarchar:
    return performCastToString(input);
  case DataTypeId::kDate:
    return performCast<date_t>(input);
  case DataTypeId::kTimestampMs:
    return performCast<timestamp_ms_t>(input);
  case DataTypeId::kInterval:
    if (input.type().id() == DataTypeId::kVarchar) {
      return Value::INTERVAL(Interval(std::string(StringValue::Get(input))));
    }
    THROW_CONVERSION_EXCEPTION(
        "Only string type is supported for casting to Interval.");
  case DataTypeId::kUInt32:
    return performCast<uint32_t>(input);
  case DataTypeId::kUInt64:
    return performCast<uint64_t>(input);
  default:
    THROW_RUNTIME_ERROR(std::string("Unsupported target type for CAST: ") +
                        targetType.ToString());
  }
}

static neug::Value castFunc(const std::vector<neug::Value>& args) {
  if (args.size() != 2) {
    THROW_RUNTIME_ERROR("CAST(VAL, TYPE): expect exactly 2 argument, got " +
                        std::to_string(args.size()));
  }
  auto type = StringValue::Get(args[1]);
  auto targetType = common::convertFromString(std::string(type), nullptr);
  return castValue(args[0], targetType);
}

function_set CastAnyFunction::getFunctionSet() {
  function_set result;
  // todo(engine): support cast execution function in NeugScalarFunction
  auto func = std::make_unique<NeugScalarFunction>(
      name, std::vector<DataTypeId>{DataTypeId::kUnknown, DataTypeId::kVarchar},
      DataTypeId::kUnknown, std::move(castFunc));
  func->bindFunc = castBindFunc;
  result.push_back(std::move(func));
  return result;
}

}  // namespace function
}  // namespace neug
