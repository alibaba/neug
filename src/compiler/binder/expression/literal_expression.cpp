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

#include "neug/compiler/binder/expression/literal_expression.h"

#include <algorithm>

#include "neug/utils/exception/exception.h"

using namespace neug::common;

namespace neug {
namespace binder {

namespace {

Value retypeLiteral(const Value& value, const DataType& type) {
  if (value.type() == type) {
    return value;
  }
  if (value.IsNull()) {
    return Value(type);
  }
  std::vector<Value> children;
  const auto& source = NestedValue::GetChildren(value);
  children.reserve(source.size());
  if (type.id() == DataTypeId::kMap) {
    const auto& key_type = MapType::GetKeyType(type);
    const auto& value_type = MapType::GetValueType(type);
    for (const auto& entry : source) {
      const auto& fields = StructValue::GetChildren(entry);
      auto entry_type = StructType::FromFields(
          StructType::GetFieldNames(entry.type()), {key_type, value_type});
      children.push_back(
          Value::STRUCT(entry_type, {retypeLiteral(fields[0], key_type),
                                     retypeLiteral(fields[1], value_type)}));
    }
    return Value::MAP(type, std::move(children));
  }
  const auto& child_type = type.id() == DataTypeId::kArray
                               ? ArrayType::GetChildType(type)
                               : ListType::GetChildType(type);
  for (const auto& child : source) {
    children.push_back(retypeLiteral(child, child_type));
  }
  if (type.id() == DataTypeId::kArray) {
    return Value::ARRAY(type, std::move(children));
  }
  return Value::LIST(child_type, std::move(children));
}

}  // namespace

bool LiteralExpression::CanRetype(const Value& value) {
  if (value.IsNull()) {
    return true;
  }
  switch (value.type().id()) {
  case DataTypeId::kList:
  case DataTypeId::kArray: {
    const auto& children = NestedValue::GetChildren(value);
    return children.empty() ||
           std::any_of(children.begin(), children.end(), CanRetype);
  }
  case DataTypeId::kMap: {
    const auto& entries = NestedValue::GetChildren(value);
    return entries.empty() ||
           std::any_of(entries.begin(), entries.end(), [](const Value& entry) {
             const auto& fields = StructValue::GetChildren(entry);
             return CanRetype(fields[0]) || CanRetype(fields[1]);
           });
  }
  default:
    return false;
  }
}

void LiteralExpression::cast(const DataType& type) {
  if (!CanRetype(value)) {
    THROW_BINDER_EXCEPTION(stringFormat(
        "Cannot change literal expression data type from {} to {}.",
        dataType.ToString(), type.ToString()));
  }
  value = retypeLiteral(value, type);
  dataType = type.copy();
}

}  // namespace binder
}  // namespace neug
