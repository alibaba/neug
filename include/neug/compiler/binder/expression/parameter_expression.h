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

#include "expression.h"
#include "neug/common/types/value.h"
#include "neug/compiler/common/types/data_type_alias.h"

namespace neug {
namespace binder {

class NEUG_API ParameterExpression final : public Expression {
  static constexpr common::ExpressionType expressionType =
      common::ExpressionType::PARAMETER;

 public:
  explicit ParameterExpression(const std::string& parameterName,
                               ::neug::Value value)
      : Expression{expressionType, value.type().copy(),
                   createUniqueName(parameterName)},
        parameterName(parameterName),
        value{std::move(value)} {}

  void cast(const common::DataType& type) override;

  ::neug::Value getValue() const { return value; }

  std::string getName() const { return parameterName; }

  std::unique_ptr<Expression> copy() const override {
    return std::make_unique<ParameterExpression>(parameterName, value);
  }

 private:
  std::string toStringInternal() const override { return "$" + parameterName; }
  static std::string createUniqueName(const std::string& input) {
    return "$" + input;
  }

 private:
  std::string parameterName;
  ::neug::Value value;
};

}  // namespace binder
}  // namespace neug
