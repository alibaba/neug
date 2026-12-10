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

/**
 * This file is originally from the DuckDB project
 * (https://github.com/duckdb/duckdb) Licensed under the MIT License. Modified
 * by Liu Lexiao in 2026 to support Neug-specific features.
 */

#include "neug/common/types/value.h"
#include "neug/utils/encoder.h"
#include "neug/utils/exception/exception.h"
#include "neug/utils/serialization/in_archive.h"
#include "neug/utils/serialization/out_archive.h"

namespace neug {
enum class ExtraValueInfoType : uint8_t {
  INVALID_TYPE_INFO = 0,
  STRING_VALUE_INFO = 1,
  NESTED_VALUE_INFO = 2,
  PATH_VALUE_INFO = 3,
};

struct ExtraValueInfo {
  explicit ExtraValueInfo(ExtraValueInfoType type) : type(type) {}
  virtual ~ExtraValueInfo() {}
  ExtraValueInfoType type;

 public:
  bool Equals(ExtraValueInfo* other_p) const {
    if (!other_p) {
      return false;
    }
    if (type != other_p->type) {
      return false;
    }
    return EqualsInternal(other_p);
  }

  template <class T>
  T& Get() {
    if (type != T::TYPE) {
      throw std::runtime_error("ExtraValueInfo type mismatch");
    }
    return (T&) *this;
  }

 protected:
  virtual bool EqualsInternal(ExtraValueInfo* other_p) const { return true; }
};

struct StringValueInfo : public ExtraValueInfo {
  static constexpr const ExtraValueInfoType TYPE =
      ExtraValueInfoType::STRING_VALUE_INFO;

 public:
  explicit StringValueInfo(const std::string& str_p)
      : ExtraValueInfo(TYPE), str(str_p) {}

  const std::string& GetString() const { return str; }

 protected:
  bool EqualsInternal(ExtraValueInfo* other_p) const override {
    return other_p->Get<StringValueInfo>().str == str;
  }

  std::string str;
};

struct NestedValueInfo : public ExtraValueInfo {
  static constexpr const ExtraValueInfoType TYPE =
      ExtraValueInfoType::NESTED_VALUE_INFO;

 public:
  NestedValueInfo() : ExtraValueInfo(ExtraValueInfoType::NESTED_VALUE_INFO) {}
  explicit NestedValueInfo(std::vector<Value> values_p)
      : ExtraValueInfo(ExtraValueInfoType::NESTED_VALUE_INFO),
        values(std::move(values_p)) {}

  const std::vector<Value>& GetValues() { return values; }

 protected:
  bool EqualsInternal(ExtraValueInfo* other_p) const override {
    return other_p->Get<NestedValueInfo>().values == values;
  }

  std::vector<Value> values;
};

struct PathValueInfo : public ExtraValueInfo {
  static constexpr const ExtraValueInfoType TYPE =
      ExtraValueInfoType::PATH_VALUE_INFO;

 public:
  explicit PathValueInfo(Path path_p)
      : ExtraValueInfo(TYPE), path(std::move(path_p)) {}
  const Path& GetPath() const { return path; }

 protected:
  bool EqualsInternal(ExtraValueInfo* other_p) const override {
    return other_p->Get<PathValueInfo>().path == path;
  }
  Path path;
};

#ifndef NDEBUG
namespace {

void validate_array_children(const DataType& array_type,
                             const std::vector<Value>& values) {
  if (array_type.id() != DataTypeId::kArray) {
    THROW_INVALID_ARGUMENT_EXCEPTION(
        "Value::ARRAY expects an ARRAY type, got " + array_type.ToString());
  }

  auto expected_size = ArrayType::GetNumElements(array_type);
  if (values.size() != expected_size) {
    THROW_INVALID_ARGUMENT_EXCEPTION("ARRAY value length mismatch: expected " +
                                     std::to_string(expected_size) + ", got " +
                                     std::to_string(values.size()));
  }

  const auto& child_type = ArrayType::GetChildType(array_type);
  for (size_t i = 0; i < values.size(); ++i) {
    const auto& child = values[i];
    if (child.type() != child_type) {
      THROW_INVALID_ARGUMENT_EXCEPTION("ARRAY child type mismatch at index " +
                                       std::to_string(i) + ": expected " +
                                       child_type.ToString() + ", got " +
                                       child.type().ToString());
    }
    if (!child.IsNull() && child_type.id() == DataTypeId::kArray) {
      validate_array_children(child_type, ArrayValue::GetChildren(child));
    }
  }
}

}  // namespace
#endif

Value::Value(DataType type) : type_(std::move(type)), is_null_(true) {}

Value::Value(const Value& other)
    : type_(other.type_),
      is_null_(other.is_null_),
      value_(other.value_),
      value_info_(other.value_info_) {}

Value::Value(Value&& other) noexcept
    : type_(std::move(other.type_)),
      is_null_(other.is_null_),
      value_(other.value_),
      value_info_(std::move(other.value_info_)) {}

Value& Value::operator=(const Value& other) {
  if (this == &other) {
    return *this;
  }
  type_ = other.type_;
  is_null_ = other.is_null_;
  value_ = other.value_;
  value_info_ = other.value_info_;
  return *this;
}

Value& Value::operator=(Value&& other) noexcept {
  type_ = std::move(other.type_);
  is_null_ = other.is_null_;
  value_ = other.value_;
  value_info_ = std::move(other.value_info_);
  return *this;
}

Value Value::BOOLEAN(bool value) {
  Value result(DataType::BOOLEAN);
  result.value_.boolean = value;
  result.is_null_ = false;
  return result;
}

Value Value::INT32(int32_t value) {
  Value result(DataType::INT32);
  result.value_.integer = value;
  result.is_null_ = false;
  return result;
}

Value Value::INT64(int64_t value) {
  Value result(DataType::INT64);
  result.value_.bigint = value;
  result.is_null_ = false;
  return result;
}

Value Value::UINT32(uint32_t value) {
  Value result(DataType::UINT32);
  result.value_.uinteger = value;
  result.is_null_ = false;
  return result;
}

Value Value::UINT64(uint64_t value) {
  Value result(DataType::UINT64);
  result.value_.ubigint = value;
  result.is_null_ = false;
  return result;
}

Value Value::DATE(date_t date) {
  Value result(DataType::DATE);
  result.value_.date = date;
  result.is_null_ = false;
  return result;
}

Value Value::TIMESTAMPMS(timestamp_ms_t timestamp) {
  Value result(DataType::TIMESTAMP_MS);
  result.value_.timestamp_ms = timestamp;
  result.is_null_ = false;
  return result;
}

Value Value::INTERVAL(interval_t interval) {
  Value result(DataType::INTERVAL);
  result.value_.interval = interval;
  result.is_null_ = false;
  return result;
}

Value Value::FLOAT(float value) {
  Value result(DataType::FLOAT);
  result.value_.float_ = value;
  result.is_null_ = false;
  return result;
}

Value Value::DOUBLE(double value) {
  Value result(DataType::DOUBLE);
  result.value_.double_ = value;
  result.is_null_ = false;
  return result;
}

Value Value::LIST(const DataType& child_type, std::vector<Value>&& values) {
  Value result(DataType::List(child_type));
  result.value_info_ = std::make_shared<NestedValueInfo>(std::move(values));
  result.is_null_ = false;
  return result;
}

Value Value::LIST(std::vector<Value>&& values) {
  if (values.empty()) {
    throw std::runtime_error("Cannot create LIST Value with empty values");
  }
  const auto& type = values[0].type();
  return Value::LIST(type, std::move(values));
}

Value Value::ARRAY(const DataType& array_type, std::vector<Value>&& values) {
#ifndef NDEBUG
  validate_array_children(array_type, values);
#endif
  Value result(array_type);
  result.value_info_ = std::make_shared<NestedValueInfo>(std::move(values));
  result.is_null_ = false;
  return result;
}

Value Value::MAP(const DataType& map_type, std::vector<Value>&& entries) {
  assert(map_type.id() == DataTypeId::kMap);
  Value result(map_type);
  result.value_info_ = std::make_shared<NestedValueInfo>(std::move(entries));
  result.is_null_ = false;
  return result;
}

Value Value::STRUCT(const DataType& type, std::vector<Value>&& struct_values) {
  Value result(type);
  result.value_info_ =
      std::make_shared<NestedValueInfo>(std::move(struct_values));
  result.is_null_ = false;
  return result;
}

Value Value::STRUCT(std::vector<Value>&& values) {
  std::vector<DataType> child_types;
  for (const auto& val : values) {
    child_types.push_back(val.type());
  }
  DataType struct_type = DataType::Struct(child_types);
  return Value::STRUCT(struct_type, std::move(values));
}

Value Value::STRING(const std::string& str) {
  Value result(DataType::VARCHAR);
  result.value_info_ = std::make_shared<StringValueInfo>(str);
  result.is_null_ = false;
  return result;
}

Value Value::VARCHAR(const std::string& str, uint16_t max_length) {
  Value result(DataType::Varchar(max_length));
  result.value_info_ = std::make_shared<StringValueInfo>(str);
  result.is_null_ = false;
  return result;
}

Value Value::VERTEX(const vertex_t& vertex) {
  Value result(DataType::VERTEX);
  result.value_.vertex = vertex;
  result.is_null_ = false;
  return result;
}

Value Value::EDGE(const edge_t& edge) {
  Value result(DataType::EDGE);
  result.value_.edge = edge;
  result.is_null_ = false;
  return result;
}

Value Value::PATH(const Path& path) {
  Value result(DataType::PATH);
  result.value_info_ = std::make_shared<PathValueInfo>(path);
  result.is_null_ = false;
  return result;
}

Value Value::INTERNAL_ID(internalID_t id) {
  Value result(DataTypeId::kInternalId);
  result.value_.internal_id = id;
  result.is_null_ = false;
  return result;
}

const std::string& StringValue::Get(const Value& value) {
  if (value.IsNull()) {
    throw std::runtime_error("Cannot get string of null StringValue");
  }
  assert(value.type().id() == DataTypeId::kVarchar);
  return value.value_info_->Get<StringValueInfo>().GetString();
}

const std::vector<Value>& NestedValue::GetChildren(const Value& value) {
  if (value.IsNull()) {
    throw std::runtime_error("Cannot get children of a NULL value");
  }
  return value.value_info_->Get<NestedValueInfo>().GetValues();
}

const std::vector<Value>& ListValue::GetChildren(const Value& value) {
  assert(value.type().id() == DataTypeId::kList);
  return NestedValue::GetChildren(value);
}

const std::vector<Value>& ArrayValue::GetChildren(const Value& value) {
  assert(value.type().id() == DataTypeId::kArray);
  return NestedValue::GetChildren(value);
}

uint64_t ArrayValue::GetSize(const Value& value) {
  assert(value.type().id() == DataTypeId::kArray);
  return ArrayType::GetNumElements(value.type());
}

const std::vector<Value>& StructValue::GetChildren(const Value& value) {
  assert(value.type().id() == DataTypeId::kStruct);
  return NestedValue::GetChildren(value);
}

const Path& PathValue::Get(const Value& value) {
  if (value.IsNull()) {
    throw std::runtime_error("Cannot get path of null PathValue");
  }
  assert(value.type().id() == DataTypeId::kPath);
  return value.value_info_->Get<PathValueInfo>().GetPath();
}

void Value::ValidateType(DataTypeId type) const {
  if (type_.id() != type) {
    THROW_BINDER_EXCEPTION(to_string() + " has data type " + type_.ToString() +
                           " but " + DataType(type).ToString() +
                           " was expected.");
  }
}

bool Value::operator==(const Value& other) const {
  if (type_ != other.type_ || is_null_ != other.is_null_) {
    return false;
  }
  if (is_null_) {
    return true;
  }
  switch (type_.id()) {
  case DataTypeId::kList:
  case DataTypeId::kArray:
  case DataTypeId::kStruct:
  case DataTypeId::kMap:
    return NestedValue::GetChildren(*this) == NestedValue::GetChildren(other);
  default:
    return ApplyComparisonOp<EqOp>(*this, other);
  }
}

bool Value::operator<(const Value& other) const {
  if (type_ != other.type_) {
    return false;
  }
  if (is_null_ || other.is_null_) {
    return false;
  }
  return ApplyComparisonOp<LtOp>(*this, other);
}
//===--------------------------------------------------------------------===//
// CreateValue
//===--------------------------------------------------------------------===//
template <>
Value Value::CreateValue(bool value) {
  return Value::BOOLEAN(value);
}

#define SMALL_INT_VALUE(cpp_type, type_id, field) \
  template <>                                     \
  Value Value::CreateValue(cpp_type value) {      \
    Value result(DataTypeId::type_id);            \
    result.value_.field = value;                  \
    result.is_null_ = false;                      \
    return result;                                \
  }                                               \
  template <>                                     \
  cpp_type Value::GetValue() const {              \
    return value_.field;                          \
  }
SMALL_INT_VALUE(int8_t, kInt8, tinyint)
SMALL_INT_VALUE(int16_t, kInt16, smallint)
SMALL_INT_VALUE(uint8_t, kUInt8, utinyint)
SMALL_INT_VALUE(uint16_t, kUInt16, usmallint)
#undef SMALL_INT_VALUE

template <>
Value Value::CreateValue(int32_t value) {
  return Value::INT32(value);
}

template <>
Value Value::CreateValue(int64_t value) {
  return Value::INT64(value);
}

template <>
Value Value::CreateValue(uint32_t value) {
  return Value::UINT32(value);
}

template <>
Value Value::CreateValue(uint64_t value) {
  return Value::UINT64(value);
}

template <>
Value Value::CreateValue(date_t value) {
  return Value::DATE(value);
}

template <>
Value Value::CreateValue(timestamp_ms_t value) {
  return Value::TIMESTAMPMS(value);
}

template <>
Value Value::CreateValue(const char* value) {
  return Value::STRING(std::string(value));
}

template <>
Value Value::CreateValue(
    std::string value) {  // NOLINT: required for templating
  return Value::STRING(value);
}

template <>
Value Value::CreateValue(std::string_view value) {
  return Value::STRING(std::string(value));
}

template <>
Value Value::CreateValue(float value) {
  return Value::FLOAT(value);
}

template <>
Value Value::CreateValue(double value) {
  return Value::DOUBLE(value);
}

template <>
Value Value::CreateValue(interval_t value) {
  return Value::INTERVAL(value);
}

template <>
Value Value::CreateValue(vertex_t value) {
  return Value::VERTEX(value);
}

template <>
Value Value::CreateValue(edge_t value) {
  return Value::EDGE(value);
}

template <>
Value Value::CreateValue(Value value) {
  return value;
}

template <>
bool Value::GetValue() const {
  return value_.boolean;
}

template <>
int32_t Value::GetValue() const {
  return value_.integer;
}

template <>
int64_t Value::GetValue() const {
  return value_.bigint;
}

template <>
uint32_t Value::GetValue() const {
  return value_.uinteger;
}

template <>
uint64_t Value::GetValue() const {
  return value_.ubigint;
}

template <>
std::string Value::GetValue() const {
  return StringValue::Get(*this);
}

template <>
std::string_view Value::GetValue() const {
  return StringValue::Get(*this);
}

template <>
EmptyType Value::GetValue() const {
  return EmptyType();
}

template <>
float Value::GetValue() const {
  return value_.float_;
}

template <>
double Value::GetValue() const {
  return value_.double_;
}

template <>
date_t Value::GetValue() const {
  return value_.date;
}

template <>
timestamp_ms_t Value::GetValue() const {
  return value_.timestamp_ms;
}

template <>
interval_t Value::GetValue() const {
  return value_.interval;
}

template <>
vertex_t Value::GetValue() const {
  return value_.vertex;
}

template <>
edge_t Value::GetValue() const {
  return value_.edge;
}

template <>
internalID_t Value::GetValue() const {
  return value_.internal_id;
}

template <>
Value Value::GetValue() const {
  return Value(*this);
}

Value Value::operator+(const Value& rhs) const {
  if (IsNull() || rhs.IsNull()) {
    return Value(type_);
  }
  if (rhs.type().id() == DataTypeId::kInterval) {
    if (type_.id() == DataTypeId::kDate) {
      date_t date = this->GetValue<date_t>();
      interval_t interval = rhs.GetValue<interval_t>();
      return Value::DATE(date + interval);
    } else if (type_.id() == DataTypeId::kTimestampMs) {
      timestamp_ms_t timestamp = this->GetValue<timestamp_ms_t>();
      interval_t interval = rhs.GetValue<interval_t>();
      return Value::TIMESTAMPMS(timestamp + interval);
    } else {
      throw std::runtime_error(
          "Invalid types for Date/Timestamp + Interval operation");
    }
  }
  if (type_.id() == DataTypeId::kInterval) {
    if (rhs.type().id() == DataTypeId::kDate) {
      date_t date = rhs.GetValue<date_t>();
      interval_t interval = this->GetValue<interval_t>();
      return Value::DATE(date + interval);
    } else if (rhs.type().id() == DataTypeId::kTimestampMs) {
      timestamp_ms_t timestamp = rhs.GetValue<timestamp_ms_t>();
      interval_t interval = this->GetValue<interval_t>();
      return Value::TIMESTAMPMS(timestamp + interval);
    } else {
      throw std::runtime_error(
          "Invalid types for Interval + Date/Timestamp operation");
    }
  }
  return ApplyArithmeticOp<AddOp>(*this, rhs);
}

Value Value::operator-(const Value& rhs) const {
  if (IsNull() || rhs.IsNull()) {
    return Value(type_);
  }
  if (rhs.type().id() == DataTypeId::kInterval) {
    if (type_.id() == DataTypeId::kDate) {
      date_t date = this->GetValue<date_t>();
      interval_t interval = rhs.GetValue<interval_t>();
      return Value::DATE(date - interval);
    } else if (type_.id() == DataTypeId::kTimestampMs) {
      timestamp_ms_t timestamp = this->GetValue<timestamp_ms_t>();
      interval_t interval = rhs.GetValue<interval_t>();
      return Value::TIMESTAMPMS(timestamp - interval);
    } else {
      throw std::runtime_error(
          "Invalid types for Date/Timestamp - Interval operation");
    }
  }
  if (type_.id() == DataTypeId::kDate && rhs.type().id() == DataTypeId::kDate) {
    date_t left_date = this->GetValue<date_t>();
    date_t right_date = rhs.GetValue<date_t>();
    interval_t interval = left_date - right_date;
    return Value::INTERVAL(interval);
  }

  if (type_.id() == DataTypeId::kTimestampMs &&
      rhs.type().id() == DataTypeId::kTimestampMs) {
    timestamp_ms_t left_timestamp = this->GetValue<timestamp_ms_t>();
    timestamp_ms_t right_timestamp = rhs.GetValue<timestamp_ms_t>();
    interval_t interval = left_timestamp - right_timestamp;
    return Value::INTERVAL(interval);
  }
  return ApplyArithmeticOp<SubOp>(*this, rhs);
}

Value Value::operator*(const Value& rhs) const {
  if (IsNull() || rhs.IsNull()) {
    return Value(type_);
  }
  return ApplyArithmeticOp<MulOp>(*this, rhs);
}

Value Value::operator/(const Value& rhs) const {
  if (IsNull() || rhs.IsNull()) {
    return Value(type_);
  }
  return ApplyArithmeticOp<DivOp>(*this, rhs);
}

Value Value::operator%(const Value& rhs) const {
  if (IsNull() || rhs.IsNull()) {
    return Value(type_);
  }
  return ApplyArithmeticOp<ModOp>(*this, rhs);
}

std::string Value::to_string() const {
  if (IsNull()) {
    return "NULL";
  }
  switch (type_.id()) {
  case DataTypeId::kBoolean:
    return GetValue<bool>() ? "True" : "False";
  case DataTypeId::kInt8:
    return std::to_string(GetValue<int8_t>());
  case DataTypeId::kInt16:
    return std::to_string(GetValue<int16_t>());
  case DataTypeId::kUInt8:
    return std::to_string(GetValue<uint8_t>());
  case DataTypeId::kUInt16:
    return std::to_string(GetValue<uint16_t>());
  case DataTypeId::kInternalId: {
    const auto id = GetValue<internalID_t>();
    return std::to_string(id.tableID) + ":" + std::to_string(id.offset);
  }
  case DataTypeId::kMap: {
    std::string result = "{";
    for (const auto& entry : NestedValue::GetChildren(*this)) {
      if (result.size() > 1) {
        result += ", ";
      }
      const auto& pair = StructValue::GetChildren(entry);
      result += pair[0].to_string() + "=" + pair[1].to_string();
    }
    return result + "}";
  }
  default:
    break;
  }
  if (type_.id() == DataTypeId::kList) {
    const auto& children = ListValue::GetChildren(*this);
    std::string result = "[";
    for (size_t i = 0; i < children.size(); ++i) {
      result += children[i].to_string();
      if (i != children.size() - 1) {
        result += ", ";
      }
    }
    return result + "]";
  } else if (type_.id() == DataTypeId::kArray) {
    const auto& children = ArrayValue::GetChildren(*this);
    std::string result = "[";
    for (size_t i = 0; i < children.size(); ++i) {
      result += children[i].to_string();
      if (i != children.size() - 1) {
        result += ", ";
      }
    }
    return result + "]";
  } else if (type_.id() == DataTypeId::kStruct) {
    const auto& children = StructValue::GetChildren(*this);
    std::string result = "(";
    for (size_t i = 0; i < children.size(); ++i) {
      result += children[i].to_string();
      if (i != children.size() - 1) {
        result += ", ";
      }
    }
    return result + ")";
  } else if (type_.id() == DataTypeId::kVertex) {
    const auto& vertex = this->GetValue<vertex_t>();
    return vertex.to_string();
  } else if (type_.id() == DataTypeId::kEdge) {
    const auto& edge = this->GetValue<edge_t>();
    return edge.to_string();
  }
  return StringValue::Get(performCastToString(*this));
}

Value Value::FromJson(const rapidjson::Value& json_value,
                      const DataType& type) {
  if (json_value.IsNull()) {
    return Value(type);
  }
  switch (type.id()) {
  case DataTypeId::kUnknown: {
    return Value(type);
  }
  case DataTypeId::kBoolean: {
    // If the value is 1/0, treat it as boolean
    if (json_value.IsInt()) {
      return Value::BOOLEAN(json_value.GetInt() != 0);
    }
    if (!json_value.IsBool()) {
      THROW_INVALID_ARGUMENT_EXCEPTION("Expected a boolean or int32 value");
    }
    return Value::BOOLEAN(json_value.GetBool());
  }
  case DataTypeId::kDate: {
    if (json_value.IsInt64()) {
      return Value::DATE(Date(json_value.GetInt64()));
    } else if (json_value.IsString()) {
      return Value::DATE(Date(json_value.GetString()));
    } else {
      THROW_INVALID_ARGUMENT_EXCEPTION(
          "Expected an (u)int/string for Date type");
    }
  }
  case DataTypeId::kDouble: {
    if (!json_value.IsNumber()) {
      THROW_INVALID_ARGUMENT_EXCEPTION("Expected a numeric value");
    }
    return Value::DOUBLE(json_value.GetDouble());
  }
  case DataTypeId::kFloat: {
    if (!json_value.IsNumber()) {
      THROW_INVALID_ARGUMENT_EXCEPTION("Expected a numeric value");
    }
    return Value::FLOAT(json_value.GetFloat());
  }
  case DataTypeId::kInt32: {
    if (!json_value.IsInt()) {
      THROW_INVALID_ARGUMENT_EXCEPTION("Expected an int32 value");
    }
    return Value::INT32(json_value.GetInt());
  }
  case DataTypeId::kInt64: {
    if (!json_value.IsInt64()) {
      THROW_INVALID_ARGUMENT_EXCEPTION("Expected an int64 value");
    }
    return Value::INT64(json_value.GetInt64());
  }
  case DataTypeId::kUInt32: {
    if (!json_value.IsUint()) {
      THROW_INVALID_ARGUMENT_EXCEPTION("Expected a uint32 value");
    }
    return Value::UINT32(json_value.GetUint());
  }
  case DataTypeId::kUInt64: {
    if (!json_value.IsUint64()) {
      THROW_INVALID_ARGUMENT_EXCEPTION("Expected a uint64 value");
    }
    return Value::UINT64(json_value.GetUint64());
  }
  case DataTypeId::kVarchar: {
    if (!json_value.IsString()) {
      THROW_INVALID_ARGUMENT_EXCEPTION("Expected a string value");
    }
    return Value::STRING(
        std::string(json_value.GetString(), json_value.GetStringLength()));
  }
  case DataTypeId::kTimestampMs: {
    if (json_value.IsInt64()) {
      return Value::TIMESTAMPMS(timestamp_ms_t(json_value.GetInt64()));
    } else if (json_value.IsString()) {
      return Value::TIMESTAMPMS(timestamp_ms_t(json_value.GetString()));
    } else {
      THROW_INVALID_ARGUMENT_EXCEPTION(
          "Expected an (u)int64/string for TimestampMs type");
    }
  }
  case DataTypeId::kInterval: {
    if (!json_value.IsString()) {
      THROW_INVALID_ARGUMENT_EXCEPTION("Expected a string for Interval type");
    }
    return Value::INTERVAL(Interval(
        std::string(json_value.GetString(), json_value.GetStringLength())));
  }
  case DataTypeId::kList: {
    std::vector<Value> values;
    if (!json_value.IsArray()) {
      THROW_INVALID_ARGUMENT_EXCEPTION("Expected an array for LIST type");
    }
    const auto list = json_value.GetArray();
    auto child_type = ListType::GetChildType(type);
    for (auto item = list.begin(); item != list.end(); ++item) {
      values.emplace_back(FromJson(*item, child_type));
    }
    return Value::LIST(child_type, std::move(values));
  }
  case DataTypeId::kArray: {
    std::vector<Value> values;
    if (!json_value.IsArray()) {
      THROW_INVALID_ARGUMENT_EXCEPTION("Expected an array for ARRAY type");
    }
    const auto arr = json_value.GetArray();
    const auto expected_size = ArrayType::GetNumElements(type);
    if (arr.Size() != expected_size) {
      THROW_INVALID_ARGUMENT_EXCEPTION(
          "ARRAY value length mismatch: expected " +
          std::to_string(expected_size) + ", got " +
          std::to_string(arr.Size()));
    }
    auto child_type = ArrayType::GetChildType(type);
    for (auto item = arr.begin(); item != arr.end(); ++item) {
      values.emplace_back(FromJson(*item, child_type));
    }
    return Value::ARRAY(type, std::move(values));
  }
  default:
    THROW_NOT_IMPLEMENTED_EXCEPTION(
        "Deserialization for parameter type " +
        std::to_string(static_cast<int>(type.id())) + " is not supported.");
  }
}

Value Value::FromJson(const std::string& json_str, const DataType& type) {
  rapidjson::Document document;
  document.Parse(json_str.c_str());
  if (document.HasParseError()) {
    THROW_INVALID_ARGUMENT_EXCEPTION("Failed to parse JSON string: " +
                                     json_str);
  }
  return Value::FromJson(document, type);
}

rapidjson::Value Value::ToJson(const Value& value,
                               rapidjson::Document::AllocatorType& allocator) {
  if (value.IsNull()) {
    return rapidjson::Value(rapidjson::kNullType);
  }
  auto type_id = value.type().id();
  switch (type_id) {
  case DataTypeId::kBoolean: {
    return rapidjson::Value(value.GetValue<bool>());
  }
  case DataTypeId::kVarchar: {
    const auto& str = StringValue::Get(value);
    return rapidjson::Value(str.data(), str.size(), allocator);
  }
#define TYPE_DISPATCHER(type_enum, cpp_type)                \
  case DataTypeId::type_enum: {                             \
    return rapidjson::Value(                                \
        static_cast<cpp_type>(value.GetValue<cpp_type>())); \
  }
    FOR_EACH_NUMERIC_DATA_TYPE(TYPE_DISPATCHER)
#undef TYPE_DISPATCHER
  case DataTypeId::kList: {
    rapidjson::Value list_doc(rapidjson::kArrayType);
    const auto& list = ListValue::GetChildren(value);
    for (size_t i = 0; i < list.size(); ++i) {
      list_doc.PushBack(ToJson(list[i], allocator), allocator);
    }
    return list_doc;
  }
  case DataTypeId::kArray: {
    rapidjson::Value array_doc(rapidjson::kArrayType);
    const auto& elements = ArrayValue::GetChildren(value);
    for (size_t i = 0; i < elements.size(); ++i) {
      array_doc.PushBack(ToJson(elements[i], allocator), allocator);
    }
    return array_doc;
  }
  case DataTypeId::kStruct: {
    const auto& children = StructValue::GetChildren(value);
    const auto& names = StructType::GetFieldNames(value.type());
    // A positional tuple has no names (or an all-blank name vector) and must
    // remain distinguishable from a named struct in JSON.
    if (names.empty() || names.front().empty()) {
      rapidjson::Value tuple(rapidjson::kArrayType);
      for (const auto& child : children) {
        tuple.PushBack(ToJson(child, allocator), allocator);
      }
      return tuple;
    }
    rapidjson::Value object(rapidjson::kObjectType);
    for (size_t i = 0; i < children.size(); ++i) {
      object.AddMember(
          rapidjson::Value(names[i].data(), names[i].size(), allocator),
          ToJson(children[i], allocator), allocator);
    }
    return object;
  }
  case DataTypeId::kDate: {
    return rapidjson::Value(value.GetValue<date_t>().to_string().c_str(),
                            allocator);
  }
  case DataTypeId::kTimestampMs: {
    return rapidjson::Value(
        value.GetValue<timestamp_ms_t>().to_string().c_str(), allocator);
  }
  case DataTypeId::kInterval: {
    return rapidjson::Value(value.GetValue<interval_t>().to_string().c_str(),
                            allocator);
  }
  default: {
    THROW_NOT_IMPLEMENTED_EXCEPTION("Serialization for parameter type " +
                                    std::to_string(static_cast<int>(type_id)) +
                                    " is not supported.");
    return rapidjson::Value();  // unreachable
  }
  }
  return rapidjson::Value();  // unreachable
}

void encode_value(const Value& val, Encoder& encoder) {
  const auto& type = val.type();
  if (val.IsNull()) {
    encoder.put_int(-1);
    return;
  }
  if (type.id() == DataTypeId::kInt64) {
    encoder.put_long(val.GetValue<int64_t>());
  } else if (type.id() == DataTypeId::kVarchar) {
    encoder.put_string_view(StringValue::Get(val));
  } else if (type.id() == DataTypeId::kInt32) {
    encoder.put_int(val.GetValue<int32_t>());
  } else if (type.id() == DataTypeId::kUInt32) {
    encoder.put_int(val.GetValue<uint32_t>());
  } else if (type.id() == DataTypeId::kUInt64) {
    encoder.put_long(val.GetValue<uint64_t>());
  } else if (type.id() == DataTypeId::kVertex) {
    const auto& v = val.GetValue<vertex_t>();
    encoder.put_byte(v.label_);
    encoder.put_int(v.vid_);
  } else if (type.id() == DataTypeId::kEdge) {
    const auto& [label, src, dst, prop, dir] = val.GetValue<edge_t>();

    encoder.put_byte(label.src_label);
    encoder.put_byte(label.dst_label);
    encoder.put_byte(label.edge_label);
    encoder.put_int(src);
    encoder.put_int(dst);
    encoder.put_byte(dir == Direction::kOut ? 1 : 0);

  } else if (type.id() == DataTypeId::kBoolean) {
    encoder.put_byte(val.IsTrue() ? 1 : 0);
  } else if (type.id() == DataTypeId::kList) {
    const auto& vals = ListValue::GetChildren(val);
    encoder.put_int(vals.size());

    for (const auto& v : vals) {
      encode_value(v, encoder);
    }
  } else if (type.id() == DataTypeId::kArray) {
    const auto& vals = ArrayValue::GetChildren(val);
    for (const auto& v : vals) {
      encode_value(v, encoder);
    }
  } else if (type.id() == DataTypeId::kStruct) {
    const auto& vals = StructValue::GetChildren(val);
    encoder.put_int(vals.size());
    for (const auto& v : vals) {
      encode_value(v, encoder);
    }
  } else if (type.id() == DataTypeId::kFloat) {
    encoder.put_float(val.GetValue<float>());
  } else if (type.id() == DataTypeId::kDouble) {
    encoder.put_double(val.GetValue<double>());
  } else if (type.id() == DataTypeId::kPath) {
    Path p = PathValue::Get(val);
    encoder.put_int(p.length() + 1);
    auto nodes = p.nodes();
    for (size_t i = 0; i < nodes.size(); ++i) {
      encoder.put_byte(nodes[i].label_);
      encoder.put_int(nodes[i].vid_);
    }
  } else if (type.id() == DataTypeId::kTimestampMs) {
    encoder.put_long(val.GetValue<timestamp_ms_t>().milli_second);
  } else if (type.id() == DataTypeId::kDate) {
    encoder.put_long(val.GetValue<date_t>().to_timestamp());
  } else if (type.id() == DataTypeId::kInterval) {
    encoder.put_long(val.GetValue<interval_t>().to_mill_seconds());
  } else {
    THROW_RUNTIME_ERROR("RTAny::encode_sig not support for " +
                        std::to_string(static_cast<int>(type.id())));
  }
}

Value performCastToString(const Value& input) {
  std::string ret{};
  switch (input.type().id()) {
#define TYPE_DISPATCHER(enum_val, type)           \
  case DataTypeId::enum_val: {                    \
    ret = std::to_string(input.GetValue<type>()); \
    break;                                        \
  }
    FOR_EACH_NUMERIC_DATA_TYPE(TYPE_DISPATCHER)
#undef TYPE_DISPATCHER
  case DataTypeId::kVarchar: {
    ret = StringValue::Get(input);
    break;
  }
  case DataTypeId::kTimestampMs: {
    ret = input.GetValue<timestamp_ms_t>().to_string();
    break;
  }
  case DataTypeId::kDate: {
    ret = input.GetValue<date_t>().to_string();
    break;
  }
  case DataTypeId::kInterval: {
    ret = input.GetValue<interval_t>().to_string();
    break;
  }
  default: {
    THROW_CONVERSION_EXCEPTION("Unsupported type for casting to string.");
  }
  }
  return Value::STRING(ret);
}

InArchive& operator<<(InArchive& in_archive, const Value& value) {
  auto type_id = value.type().id();
  if (value.IsNull()) {
    in_archive << DataTypeId::kEmpty;
  } else if (type_id == DataTypeId::kBoolean) {
    in_archive << type_id << value.GetValue<bool>();
  } else if (type_id == DataTypeId::kInt32) {
    in_archive << type_id << value.GetValue<int32_t>();
  } else if (type_id == DataTypeId::kUInt32) {
    in_archive << type_id << value.GetValue<uint32_t>();
  } else if (type_id == DataTypeId::kInt64) {
    in_archive << type_id << value.GetValue<int64_t>();
  } else if (type_id == DataTypeId::kUInt64) {
    in_archive << type_id << value.GetValue<uint64_t>();
  } else if (type_id == DataTypeId::kFloat) {
    in_archive << type_id << value.GetValue<float>();
  } else if (type_id == DataTypeId::kDouble) {
    in_archive << type_id << value.GetValue<double>();
  } else if (type_id == DataTypeId::kVarchar) {
    in_archive << type_id << StringValue::Get(value);
  } else if (type_id == DataTypeId::kDate) {
    in_archive << type_id << value.GetValue<date_t>().to_u32();
  } else if (type_id == DataTypeId::kTimestampMs) {
    in_archive << type_id << value.GetValue<timestamp_ms_t>().milli_second;
  } else if (type_id == DataTypeId::kInterval) {
    auto interval = value.GetValue<interval_t>();
    in_archive << type_id << interval.months << interval.days
               << interval.micros;
  } else if (type_id == DataTypeId::kList || type_id == DataTypeId::kArray ||
             type_id == DataTypeId::kStruct) {
    in_archive << type_id << value.type();
    const auto& children = (type_id == DataTypeId::kList)
                               ? ListValue::GetChildren(value)
                               : (type_id == DataTypeId::kArray)
                                     ? ArrayValue::GetChildren(value)
                                     : StructValue::GetChildren(value);
    in_archive << static_cast<uint32_t>(children.size());
    for (const auto& child : children) {
      in_archive << child;
    }
  } else {
    THROW_NOT_SUPPORTED_EXCEPTION(
        std::string("Value serialization not supported for type: ") +
        std::to_string(static_cast<int>(type_id)));
  }
  return in_archive;
}

OutArchive& operator>>(OutArchive& out_archive, Value& value) {
  DataTypeId type_id;
  out_archive >> type_id;
  if (type_id == DataTypeId::kEmpty) {
    value = Value();
  } else if (type_id == DataTypeId::kBoolean) {
    bool tmp;
    out_archive >> tmp;
    value = Value::BOOLEAN(tmp);
  } else if (type_id == DataTypeId::kInt32) {
    int32_t tmp;
    out_archive >> tmp;
    value = Value::INT32(tmp);
  } else if (type_id == DataTypeId::kUInt32) {
    uint32_t tmp;
    out_archive >> tmp;
    value = Value::UINT32(tmp);
  } else if (type_id == DataTypeId::kInt64) {
    int64_t tmp;
    out_archive >> tmp;
    value = Value::INT64(tmp);
  } else if (type_id == DataTypeId::kUInt64) {
    uint64_t tmp;
    out_archive >> tmp;
    value = Value::UINT64(tmp);
  } else if (type_id == DataTypeId::kFloat) {
    float tmp;
    out_archive >> tmp;
    value = Value::FLOAT(tmp);
  } else if (type_id == DataTypeId::kDouble) {
    double tmp;
    out_archive >> tmp;
    value = Value::DOUBLE(tmp);
  } else if (type_id == DataTypeId::kVarchar) {
    std::string_view tmp;
    out_archive >> tmp;
    value = Value::STRING(std::string(tmp));
  } else if (type_id == DataTypeId::kDate) {
    uint32_t date_val;
    out_archive >> date_val;
    Date d;
    d.from_u32(date_val);
    value = Value::DATE(d);
  } else if (type_id == DataTypeId::kTimestampMs) {
    int64_t dt_val;
    out_archive >> dt_val;
    value = Value::TIMESTAMPMS(DateTime(dt_val));
  } else if (type_id == DataTypeId::kInterval) {
    Interval interval;
    out_archive >> interval.months >> interval.days >> interval.micros;
    value = Value::INTERVAL(interval);
  } else if (type_id == DataTypeId::kList || type_id == DataTypeId::kArray ||
             type_id == DataTypeId::kStruct) {
    DataType dt;
    out_archive >> dt;
    uint32_t num_children;
    out_archive >> num_children;
    std::vector<Value> children;
    children.reserve(num_children);
    for (uint32_t i = 0; i < num_children; ++i) {
      Value child;
      out_archive >> child;
      children.push_back(std::move(child));
    }
    if (type_id == DataTypeId::kList) {
      value = Value::LIST(ListType::GetChildType(dt), std::move(children));
    } else if (type_id == DataTypeId::kArray) {
      value = Value::ARRAY(dt, std::move(children));
    } else {
      value = Value::STRUCT(dt, std::move(children));
    }
  } else {
    THROW_NOT_SUPPORTED_EXCEPTION(
        std::string("Value deserialization not supported for type: ") +
        std::to_string(static_cast<int>(type_id)));
  }
  return out_archive;
}

}  // namespace neug
