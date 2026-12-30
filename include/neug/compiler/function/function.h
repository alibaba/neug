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

#pragma once

#include "neug/compiler/binder/expression/expression.h"

#include "neug/compiler/common/types/types.h"
#include "neug/compiler/function/function_signature_util.h"
#include "neug/utils/api.h"

namespace neug {

namespace main {
class ClientContext;
}

namespace function {

struct NEUG_API FunctionBindData {
  std::vector<common::DataType> paramTypes;
  common::DataType resultType;
  // TODO: the following two fields should be moved to FunctionLocalState.
  main::ClientContext* clientContext;
  int64_t count;

  explicit FunctionBindData(common::DataType dataType)
      : resultType{std::move(dataType)}, clientContext{nullptr}, count{1} {}
  FunctionBindData(std::vector<common::DataType> paramTypes,
                   common::DataType resultType)
      : paramTypes{std::move(paramTypes)},
        resultType{std::move(resultType)},
        clientContext{nullptr},
        count{1} {}
  DELETE_COPY_AND_MOVE(FunctionBindData);
  virtual ~FunctionBindData() = default;

  static std::unique_ptr<FunctionBindData> getSimpleBindData(
      const binder::expression_vector& params,
      const common::DataType& resultType);

  template <class TARGET>
  TARGET& cast() {
    return common::neug_dynamic_cast<TARGET&>(*this);
  }

  virtual std::unique_ptr<FunctionBindData> copy() const {
    return std::make_unique<FunctionBindData>(paramTypes, resultType.copy());
  }
};

struct Function;
using function_set = std::vector<std::unique_ptr<Function>>;
// Const ownership of a unique_ptr alone still allows mutation of its pointee.
// Only the registration path receives mutable definitions.
using registered_function_set = std::vector<std::unique_ptr<const Function>>;

struct ScalarBindFuncInput {
  const binder::expression_vector& arguments;
  Function* definition;
  main::ClientContext* context;
  std::vector<std::string> optionalArguments;

  ScalarBindFuncInput(const binder::expression_vector& arguments,
                      Function* definition, main::ClientContext* context,
                      std::vector<std::string> optionalArguments)
      : arguments{arguments},
        definition{definition},
        context{context},
        optionalArguments{std::move(optionalArguments)} {}
};

using scalar_bind_func = std::function<std::unique_ptr<FunctionBindData>(
    const ScalarBindFuncInput& bindInput)>;

struct NEUG_API Function {
  std::string name;
  std::vector<common::DataType> parameterTypes;
  std::string signatureName;
  // Currently we only one variable-length function which is list creation. The
  // expectation is that all parameters must have the same type as
  // parameterTypes[0]. For variable length function. A
  bool isVarLength = false;
  bool isListLambda = false;
  bool isReadOnly = true;

  Function() : isVarLength{false}, isListLambda{false}, isReadOnly{true} {};
  Function(std::string name, std::vector<common::DataType> parameterTypes)
      : name{std::move(name)},
        parameterTypes{std::move(parameterTypes)},
        isVarLength{false},
        isListLambda{false} {}
  Function(std::string name, std::vector<common::DataTypeId> parameterTypeIDs)
      : name{std::move(name)}, isVarLength{false}, isListLambda{false} {
    parameterTypes.reserve(parameterTypeIDs.size());
    for (auto id : parameterTypeIDs) {
      parameterTypes.emplace_back(id);
    }
  }
  Function(const Function&) = default;

  virtual ~Function() = default;

  virtual std::string signatureToString() const {
    return common::LogicalTypeUtils::toString(parameterTypes);
  }

  void computeSignature() {
    this->signatureName = FunctionSignatureUtil::getSignatureName(
        this->name, this->parameterTypes);
  }

  template <class TARGET>
  const TARGET* constPtrCast() const {
    return common::neug_dynamic_cast<const TARGET*>(this);
  }
  template <class TARGET>
  TARGET* ptrCast() {
    return common::neug_dynamic_cast<TARGET*>(this);
  }
};

struct ScalarOrAggregateFunction : Function {
  common::DataTypeId returnTypeID = common::DataTypeId::kUnknown;
  scalar_bind_func bindFunc = nullptr;

  ScalarOrAggregateFunction() : Function{} {}
  ScalarOrAggregateFunction(std::string name,
                            std::vector<common::DataType> parameterTypes,
                            common::DataTypeId returnTypeID)
      : Function{std::move(name), std::move(parameterTypes)},
        returnTypeID{returnTypeID} {}
  ScalarOrAggregateFunction(std::string name,
                            std::vector<common::DataType> parameterTypes,
                            common::DataTypeId returnTypeID,
                            scalar_bind_func bindFunc)
      : Function{std::move(name), std::move(parameterTypes)},
        returnTypeID{returnTypeID},
        bindFunc{std::move(bindFunc)} {}
  ScalarOrAggregateFunction(std::string name,
                            std::vector<common::DataTypeId> parameterTypeIDs,
                            common::DataTypeId returnTypeID)
      : Function{std::move(name), std::move(parameterTypeIDs)},
        returnTypeID{returnTypeID} {}
  ScalarOrAggregateFunction(std::string name,
                            std::vector<common::DataTypeId> parameterTypeIDs,
                            common::DataTypeId returnTypeID,
                            scalar_bind_func bindFunc)
      : Function{std::move(name), std::move(parameterTypeIDs)},
        returnTypeID{returnTypeID},
        bindFunc{std::move(bindFunc)} {}

  std::string signatureToString() const override {
    auto result = Function::signatureToString();
    result += " -> " + common::LogicalTypeUtils::toString(returnTypeID);
    return result;
  }
};

}  // namespace function
}  // namespace neug
