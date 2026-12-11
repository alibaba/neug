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

#include "neug/compiler/common/vector/value_vector.h"

#include <numeric>

#include "neug/common/types/value.h"
#include "neug/compiler/common/null_buffer.h"
#include "neug/compiler/common/system_config.h"
#include "neug/compiler/common/types/date_t.h"
#include "neug/compiler/common/types/int128_t.h"
#include "neug/compiler/common/types/neug_list.h"
#include "neug/compiler/common/types/timestamp_t.h"
#include "neug/compiler/common/vector/auxiliary_buffer.h"
#include "neug/utils/api.h"
#include "neug/utils/exception/exception.h"

namespace neug {
namespace common {

ValueVector::ValueVector(DataType dataType,
                         storage::MemoryManager* memoryManager,
                         std::shared_ptr<DataChunkState> dataChunkState)
    : dataType{std::move(dataType)}, nullMask{DEFAULT_VECTOR_CAPACITY} {
  if (this->dataType.id() == DataTypeId::kUnknown) {
    // LCOV_EXCL_START
    // Alternatively we can assign a default type here but I don't think it's a
    // good practice.
    THROW_RUNTIME_ERROR(
        "Trying to a create a vector with ANY type. This should not happen. "
        "Data type is expected to be resolved during binding.");
    // LCOV_EXCL_STOP
  }
  numBytesPerValue = getDataTypeSize(this->dataType);
  initializeValueBuffer();
  auxiliaryBuffer =
      AuxiliaryBufferFactory::getAuxiliaryBuffer(this->dataType, memoryManager);
  if (dataChunkState) {
    setState(dataChunkState);
  }
}

void ValueVector::setState(const std::shared_ptr<DataChunkState>& state_) {
  this->state = state_;
  if (getPhysicalType(dataType.id()) == PhysicalTypeID::STRUCT) {
    auto childrenVectors = StructVector::getFieldVectors(this);
    for (auto& childVector : childrenVectors) {
      childVector->setState(state_);
    }
  }
}

uint32_t ValueVector::countNonNull() const {
  if (hasNoNullsGuarantee()) {
    return state->getSelVector().getSelSize();
  } else if (state->getSelVector().isUnfiltered() &&
             state->getSelVector().getSelSize() == DEFAULT_VECTOR_CAPACITY) {
    return DEFAULT_VECTOR_CAPACITY - nullMask.countNulls();
  } else {
    uint32_t count = 0;
    forEachNonNull([&](auto) { count++; });
    return count;
  }
}

bool ValueVector::discardNull(ValueVector& vector) {
  if (vector.hasNoNullsGuarantee()) {
    return true;
  } else {
    auto selectedPos = 0u;
    if (vector.state->getSelVector().isUnfiltered()) {
      auto buffer = vector.state->getSelVectorUnsafe().getMutableBuffer();
      for (auto i = 0u; i < vector.state->getSelVector().getSelSize(); i++) {
        buffer[selectedPos] = i;
        selectedPos += !vector.isNull(i);
      }
      vector.state->getSelVectorUnsafe().setToFiltered();
    } else {
      for (auto i = 0u; i < vector.state->getSelVector().getSelSize(); i++) {
        auto pos = vector.state->getSelVector()[i];
        vector.state->getSelVectorUnsafe()[i] = pos;
        selectedPos += !vector.isNull(pos);
      }
    }
    vector.state->getSelVectorUnsafe().setSelSize(selectedPos);
    return selectedPos > 0;
  }
}

bool ValueVector::setNullFromBits(const uint64_t* srcNullEntries,
                                  uint64_t srcOffset, uint64_t dstOffset,
                                  uint64_t numBitsToCopy, bool invert) {
  return nullMask.copyFromNullBits(srcNullEntries, srcOffset, dstOffset,
                                   numBitsToCopy, invert);
}

template <typename T>
void ValueVector::setValue(uint32_t pos, T val) {
  ((T*) valueBuffer.get())[pos] = val;
}

void ValueVector::copyFromRowData(uint32_t pos, const uint8_t* rowData) {
  switch (getPhysicalType(dataType.id())) {
  case PhysicalTypeID::STRUCT: {
    StructVector::copyFromRowData(this, pos, rowData);
  } break;
  case PhysicalTypeID::ARRAY:
  case PhysicalTypeID::LIST: {
    ListVector::copyFromRowData(this, pos, rowData);
  } break;
  case PhysicalTypeID::STRING: {
    StringVector::addString(this, pos, *(neug_string_t*) rowData);
  } break;
  default: {
    auto dataTypeSize = LogicalTypeUtils::getRowLayoutSize(dataType);
    memcpy(getData() + pos * dataTypeSize, rowData, dataTypeSize);
  }
  }
}

void ValueVector::copyToRowData(uint32_t pos, uint8_t* rowData,
                                InMemOverflowBuffer* rowOverflowBuffer) const {
  switch (getPhysicalType(dataType.id())) {
  case PhysicalTypeID::STRUCT: {
    StructVector::copyToRowData(this, pos, rowData, rowOverflowBuffer);
  } break;
  case PhysicalTypeID::ARRAY:
  case PhysicalTypeID::LIST: {
    ListVector::copyToRowData(this, pos, rowData, rowOverflowBuffer);
  } break;
  case PhysicalTypeID::STRING: {
    StringVector::copyToRowData(this, pos, rowData, rowOverflowBuffer);
  } break;
  default: {
    auto dataTypeSize = LogicalTypeUtils::getRowLayoutSize(dataType);
    memcpy(rowData, getData() + pos * dataTypeSize, dataTypeSize);
  }
  }
}

void ValueVector::copyFromVectorData(uint8_t* dstData,
                                     const ValueVector* srcVector,
                                     const uint8_t* srcVectorData) {
  NEUG_ASSERT(getPhysicalType(srcVector->dataType.id()) ==
              getPhysicalType(dataType.id()));
  switch (getPhysicalType(srcVector->dataType.id())) {
  case PhysicalTypeID::STRUCT: {
    StructVector::copyFromVectorData(this, dstData, srcVector, srcVectorData);
  } break;
  case PhysicalTypeID::ARRAY:
  case PhysicalTypeID::LIST: {
    ListVector::copyFromVectorData(this, dstData, srcVector, srcVectorData);
  } break;
  case PhysicalTypeID::STRING: {
    StringVector::addString(this, *(neug_string_t*) dstData,
                            *(neug_string_t*) srcVectorData);
  } break;
  default: {
    memcpy(dstData, srcVectorData, srcVector->getNumBytesPerValue());
  }
  }
}

void ValueVector::copyFromVectorData(uint64_t dstPos,
                                     const ValueVector* srcVector,
                                     uint64_t srcPos) {
  setNull(dstPos, srcVector->isNull(srcPos));
  if (!isNull(dstPos)) {
    copyFromVectorData(
        getData() + dstPos * getNumBytesPerValue(), srcVector,
        srcVector->getData() + srcPos * srcVector->getNumBytesPerValue());
  }
}

void ValueVector::copyFromValue(uint64_t pos, const Value& value) {
  setNull(pos, value.IsNull());
  if (value.IsNull()) {
    return;
  }
  switch (dataType.id()) {
#define COPY_SCALAR(id, type)                     \
  case DataTypeId::id:                            \
    getValue<type>(pos) = value.GetValue<type>(); \
    return;
    FOR_EACH_DATA_TYPE_PRIMITIVE(COPY_SCALAR)
    COPY_SCALAR(kInt8, int8_t)
    COPY_SCALAR(kInt16, int16_t)
    COPY_SCALAR(kUInt8, uint8_t)
    COPY_SCALAR(kUInt16, uint16_t)
    COPY_SCALAR(kInternalId, internalID_t)
#undef COPY_SCALAR
  case DataTypeId::kDate: {
    const auto date = value.GetValue<Date>();
    getValue<compiler_impl::date_t>(pos) =
        compiler_impl::Date::fromDate(date.year(), date.month(), date.day());
    return;
  }
  case DataTypeId::kTimestampMs:
    getValue<compiler_impl::timestamp_ms_t>(pos) =
        compiler_impl::timestamp_ms_t{value.GetValue<DateTime>().milli_second};
    return;
  case DataTypeId::kInterval: {
    const auto interval = value.GetValue<neug::Interval>();
    getValue<compiler_impl::interval_t>(pos) = compiler_impl::interval_t{
        interval.months, interval.days, interval.micros};
    return;
  }
  case DataTypeId::kVarchar: {
    const auto& string = StringValue::Get(value);
    StringVector::addString(this, getValue<neug_string_t>(pos), string.data(),
                            string.size());
    return;
  }
  case DataTypeId::kList:
  case DataTypeId::kArray:
  case DataTypeId::kMap: {
    const auto& children = NestedValue::GetChildren(value);
    const auto entry = ListVector::addList(this, children.size());
    getValue<list_entry_t>(pos) = entry;
    auto* child_vector = ListVector::getDataVector(this);
    for (size_t i = 0; i < children.size(); ++i) {
      child_vector->copyFromValue(entry.offset + i, children[i]);
    }
    return;
  }
  case DataTypeId::kStruct: {
    const auto& children = StructValue::GetChildren(value);
    const auto& fields = StructVector::getFieldVectors(this);
    for (size_t i = 0; i < fields.size(); ++i) {
      fields[i]->copyFromValue(pos, children[i]);
    }
    return;
  }
  default:
    THROW_NOT_SUPPORTED_EXCEPTION("Cannot write scalar to vector of type " +
                                  dataType.ToString());
  }
}

Value ValueVector::getAsValue(uint64_t pos) const {
  if (isNull(pos)) {
    return Value(dataType);
  }
  switch (dataType.id()) {
#define READ_SCALAR(id, type) \
  case DataTypeId::id:        \
    return Value::CreateValue(getValue<type>(pos));
    FOR_EACH_DATA_TYPE_PRIMITIVE(READ_SCALAR)
    READ_SCALAR(kInt8, int8_t)
    READ_SCALAR(kInt16, int16_t)
    READ_SCALAR(kUInt8, uint8_t)
    READ_SCALAR(kUInt16, uint16_t)
#undef READ_SCALAR
  case DataTypeId::kInternalId:
    return Value::INTERNAL_ID(getValue<internalID_t>(pos));
  case DataTypeId::kDate: {
    // Convert calendar components directly: system_clock can have a narrower
    // range than DATE (for example, nanosecond clocks overflow after 2262).
    int32_t year, month, day;
    compiler_impl::Date::convert(getValue<compiler_impl::date_t>(pos), year,
                                 month, day);
    Date result;
    result.value.internal = {0, static_cast<uint32_t>(day),
                             static_cast<uint32_t>(month),
                             static_cast<uint32_t>(year)};
    return Value::DATE(result);
  }
  case DataTypeId::kTimestampMs:
    return Value::TIMESTAMPMS(
        DateTime(getValue<compiler_impl::timestamp_ms_t>(pos).value));
  case DataTypeId::kInterval: {
    const auto& interval = getValue<compiler_impl::interval_t>(pos);
    neug::Interval result;
    result.months = interval.months;
    result.days = interval.days;
    result.micros = interval.micros;
    return Value::INTERVAL(result);
  }
  case DataTypeId::kVarchar:
    return Value::VARCHAR(
        getValue<neug_string_t>(pos).getAsString(),
        dataType.getExtraTypeInfo()
            ? dataType.getExtraTypeInfo()->Cast<StringTypeInfo>().max_length
            : STRING_DEFAULT_MAX_LENGTH);
  case DataTypeId::kList:
  case DataTypeId::kArray:
  case DataTypeId::kMap: {
    const auto* child_vector = ListVector::getDataVector(this);
    const auto& entry = getValue<list_entry_t>(pos);
    std::vector<Value> children;
    children.reserve(entry.size);
    for (size_t i = 0; i < entry.size; ++i) {
      children.push_back(child_vector->getAsValue(entry.offset + i));
    }
    if (dataType.id() == DataTypeId::kArray) {
      return Value::ARRAY(dataType, std::move(children));
    }
    if (dataType.id() == DataTypeId::kMap) {
      return Value::MAP(dataType, std::move(children));
    }
    return Value::LIST(ListType::GetChildType(dataType), std::move(children));
  }
  case DataTypeId::kStruct: {
    const auto& entry = getValue<struct_entry_t>(pos);
    const auto& fields = StructVector::getFieldVectors(this);
    std::vector<Value> children;
    children.reserve(fields.size());
    for (const auto& field : fields) {
      children.push_back(field->getAsValue(entry.pos));
    }
    return Value::STRUCT(dataType, std::move(children));
  }
  default:
    THROW_NOT_SUPPORTED_EXCEPTION("Cannot read scalar from vector of type " +
                                  dataType.ToString());
  }
}

void ValueVector::resetAuxiliaryBuffer() {
  switch (getPhysicalType(dataType.id())) {
  case PhysicalTypeID::STRING: {
    neug_dynamic_cast<StringAuxiliaryBuffer*>(auxiliaryBuffer.get())
        ->resetOverflowBuffer();
    return;
  }
  case PhysicalTypeID::ARRAY:
  case PhysicalTypeID::LIST: {
    auto listAuxiliaryBuffer =
        neug_dynamic_cast<ListAuxiliaryBuffer*>(auxiliaryBuffer.get());
    listAuxiliaryBuffer->resetSize();
    listAuxiliaryBuffer->getDataVector()->resetAuxiliaryBuffer();
    return;
  }
  case PhysicalTypeID::STRUCT: {
    auto structAuxiliaryBuffer =
        neug_dynamic_cast<StructAuxiliaryBuffer*>(auxiliaryBuffer.get());
    for (auto& vector : structAuxiliaryBuffer->getFieldVectors()) {
      vector->resetAuxiliaryBuffer();
    }
    return;
  }
  default:
    return;
  }
}

uint32_t ValueVector::getDataTypeSize(const DataType& type) {
  switch (getPhysicalType(type.id())) {
  case PhysicalTypeID::STRING: {
    return sizeof(neug_string_t);
  }
  case PhysicalTypeID::STRUCT: {
    return sizeof(struct_entry_t);
  }
  case PhysicalTypeID::ARRAY:
  case PhysicalTypeID::LIST: {
    return sizeof(list_entry_t);
  }
  default: {
    return PhysicalTypeUtils::getFixedTypeSize(getPhysicalType(type.id()));
  }
  }
}

void ValueVector::initializeValueBuffer() {
  valueBuffer =
      std::make_unique<uint8_t[]>(numBytesPerValue * DEFAULT_VECTOR_CAPACITY);
  if (getPhysicalType(dataType.id()) == PhysicalTypeID::STRUCT) {
    // For struct valueVectors, each struct_entry_t stores its current position
    // in the valueVector.
    std::iota(reinterpret_cast<int64_t*>(getData()),
              reinterpret_cast<int64_t*>(
                  getData() + getNumBytesPerValue() * DEFAULT_VECTOR_CAPACITY),
              0);
  }
}

template NEUG_API void ValueVector::setValue<nodeID_t>(uint32_t pos,
                                                       nodeID_t val);
template NEUG_API void ValueVector::setValue<bool>(uint32_t pos, bool val);
template NEUG_API void ValueVector::setValue<int64_t>(uint32_t pos,
                                                      int64_t val);
template NEUG_API void ValueVector::setValue<int32_t>(uint32_t pos,
                                                      int32_t val);
template NEUG_API void ValueVector::setValue<int16_t>(uint32_t pos,
                                                      int16_t val);
template NEUG_API void ValueVector::setValue<int8_t>(uint32_t pos, int8_t val);
template NEUG_API void ValueVector::setValue<uint64_t>(uint32_t pos,
                                                       uint64_t val);
template NEUG_API void ValueVector::setValue<uint32_t>(uint32_t pos,
                                                       uint32_t val);
template NEUG_API void ValueVector::setValue<uint16_t>(uint32_t pos,
                                                       uint16_t val);
template NEUG_API void ValueVector::setValue<uint8_t>(uint32_t pos,
                                                      uint8_t val);
template NEUG_API void ValueVector::setValue<int128_t>(uint32_t pos,
                                                       int128_t val);
template NEUG_API void ValueVector::setValue<double>(uint32_t pos, double val);
template NEUG_API void ValueVector::setValue<float>(uint32_t pos, float val);
template NEUG_API void ValueVector::setValue<compiler_impl::date_t>(
    uint32_t pos, compiler_impl::date_t val);
template NEUG_API void ValueVector::setValue<compiler_impl::timestamp_t>(
    uint32_t pos, compiler_impl::timestamp_t val);
template NEUG_API void ValueVector::setValue<compiler_impl::timestamp_ms_t>(
    uint32_t pos, compiler_impl::timestamp_ms_t val);
template NEUG_API void ValueVector::setValue<compiler_impl::interval_t>(
    uint32_t pos, compiler_impl::interval_t val);
template NEUG_API void ValueVector::setValue<list_entry_t>(uint32_t pos,
                                                           list_entry_t val);

template <>
void ValueVector::setValue(uint32_t pos, neug_string_t val) {
  StringVector::addString(this, pos, val);
}
template <>
void ValueVector::setValue(uint32_t pos, std::string val) {
  StringVector::addString(this, pos, val.data(), val.length());
}
template <>
void ValueVector::setValue(uint32_t pos, std::string_view val) {
  StringVector::addString(this, pos, val.data(), val.length());
}

void ValueVector::setNull(uint32_t pos, bool isNull) {
  nullMask.setNull(pos, isNull);
}

void StringVector::addString(ValueVector* vector, uint32_t vectorPos,
                             neug_string_t& srcStr) {
  NEUG_ASSERT(getPhysicalType(vector->dataType.id()) == PhysicalTypeID::STRING);
  auto stringBuffer =
      neug_dynamic_cast<StringAuxiliaryBuffer*>(vector->auxiliaryBuffer.get());
  auto& dstStr = vector->getValue<neug_string_t>(vectorPos);
  if (neug_string_t::isShortString(srcStr.len)) {
    dstStr.setShortString(srcStr);
  } else {
    dstStr.overflowPtr =
        reinterpret_cast<uint64_t>(stringBuffer->allocateOverflow(srcStr.len));
    dstStr.setLongString(srcStr);
  }
}

void StringVector::addString(ValueVector* vector, uint32_t vectorPos,
                             const char* srcStr, uint64_t length) {
  NEUG_ASSERT(getPhysicalType(vector->dataType.id()) == PhysicalTypeID::STRING);
  auto stringBuffer =
      neug_dynamic_cast<StringAuxiliaryBuffer*>(vector->auxiliaryBuffer.get());
  auto& dstStr = vector->getValue<neug_string_t>(vectorPos);
  if (neug_string_t::isShortString(length)) {
    dstStr.setShortString(srcStr, length);
  } else {
    dstStr.overflowPtr =
        reinterpret_cast<uint64_t>(stringBuffer->allocateOverflow(length));
    dstStr.setLongString(srcStr, length);
  }
}

void StringVector::addString(ValueVector* vector, uint32_t vectorPos,
                             const std::string& srcStr) {
  addString(vector, vectorPos, srcStr.data(), srcStr.length());
}

neug_string_t& StringVector::reserveString(ValueVector* vector,
                                           uint32_t vectorPos,
                                           uint64_t length) {
  NEUG_ASSERT(getPhysicalType(vector->dataType.id()) == PhysicalTypeID::STRING);
  auto stringBuffer =
      neug_dynamic_cast<StringAuxiliaryBuffer*>(vector->auxiliaryBuffer.get());
  auto& dstStr = vector->getValue<neug_string_t>(vectorPos);
  dstStr.len = length;
  if (!neug_string_t::isShortString(length)) {
    dstStr.overflowPtr =
        reinterpret_cast<uint64_t>(stringBuffer->allocateOverflow(length));
  }
  return dstStr;
}

void StringVector::reserveString(ValueVector* vector, neug_string_t& dstStr,
                                 uint64_t length) {
  NEUG_ASSERT(getPhysicalType(vector->dataType.id()) == PhysicalTypeID::STRING);
  auto stringBuffer =
      neug_dynamic_cast<StringAuxiliaryBuffer*>(vector->auxiliaryBuffer.get());
  dstStr.len = length;
  if (!neug_string_t::isShortString(length)) {
    dstStr.overflowPtr =
        reinterpret_cast<uint64_t>(stringBuffer->allocateOverflow(length));
  }
}

void StringVector::addString(ValueVector* vector, neug_string_t& dstStr,
                             neug_string_t& srcStr) {
  NEUG_ASSERT(getPhysicalType(vector->dataType.id()) == PhysicalTypeID::STRING);
  auto stringBuffer =
      neug_dynamic_cast<StringAuxiliaryBuffer*>(vector->auxiliaryBuffer.get());
  if (neug_string_t::isShortString(srcStr.len)) {
    dstStr.setShortString(srcStr);
  } else {
    dstStr.overflowPtr =
        reinterpret_cast<uint64_t>(stringBuffer->allocateOverflow(srcStr.len));
    dstStr.setLongString(srcStr);
  }
}

void StringVector::addString(ValueVector* vector, neug_string_t& dstStr,
                             const char* srcStr, uint64_t length) {
  NEUG_ASSERT(getPhysicalType(vector->dataType.id()) == PhysicalTypeID::STRING);
  // Enforce the system-wide VARCHAR upper bound at the vector layer so a single
  // overflow allocation can't be driven to arbitrary size by a malformed input.
  constexpr size_t maxStringLen = 4096;
  if (length > maxStringLen) {
    THROW_EXCEPTION_WITH_FILE_LINE(
        "StringVector::addString: length " + std::to_string(length) +
        " exceeds maximum allowed " + std::to_string(maxStringLen));
  }
  auto stringBuffer =
      neug_dynamic_cast<StringAuxiliaryBuffer*>(vector->auxiliaryBuffer.get());
  if (neug_string_t::isShortString(length)) {
    dstStr.setShortString(srcStr, length);
  } else {
    dstStr.overflowPtr =
        reinterpret_cast<uint64_t>(stringBuffer->allocateOverflow(length));
    dstStr.setLongString(srcStr, length);
  }
}

void StringVector::addString(neug::common::ValueVector* vector,
                             neug_string_t& dstStr, const std::string& srcStr) {
  addString(vector, dstStr, srcStr.data(), srcStr.length());
}

void StringVector::copyToRowData(const ValueVector* vector, uint32_t pos,
                                 uint8_t* rowData,
                                 InMemOverflowBuffer* rowOverflowBuffer) {
  auto& srcStr = vector->getValue<neug_string_t>(pos);
  auto& dstStr = *(neug_string_t*) rowData;
  if (neug_string_t::isShortString(srcStr.len)) {
    dstStr.setShortString(srcStr);
  } else {
    dstStr.overflowPtr = reinterpret_cast<uint64_t>(
        rowOverflowBuffer->allocateSpace(srcStr.len));
    dstStr.setLongString(srcStr);
  }
}

void ListVector::copyListEntryAndBufferMetaData(
    ValueVector& vector, const SelectionVector& selVector,
    const ValueVector& other, const SelectionVector& otherSelVector) {
  NEUG_ASSERT(selVector.getSelSize() == otherSelVector.getSelSize());
  // Copy list entries
  for (auto i = 0u; i < otherSelVector.getSelSize(); ++i) {
    auto pos = selVector[i];
    auto otherPos = otherSelVector[i];
    vector.setNull(pos, other.isNull(pos));
    if (!other.isNull(otherPos)) {
      vector.setValue(pos, other.getValue<list_entry_t>(otherPos));
    }
  }
  // Copy buffer metadata
  auto& buffer = getAuxBufferUnsafe(vector);
  auto& otherBuffer = getAuxBuffer(other);
  buffer.capacity = otherBuffer.capacity;
  buffer.size = otherBuffer.size;
}

void ListVector::copyFromRowData(ValueVector* vector, uint32_t pos,
                                 const uint8_t* rowData) {
  NEUG_ASSERT(validateType(*vector));
  auto& srcKuList = *(neug_list_t*) rowData;
  auto srcNullBytes = reinterpret_cast<uint8_t*>(srcKuList.overflowPtr);
  auto srcListValues =
      srcNullBytes + NullBuffer::getNumBytesForNullValues(srcKuList.size);
  auto dstListEntry = addList(vector, srcKuList.size);
  vector->setValue<list_entry_t>(pos, dstListEntry);
  auto resultDataVector = getDataVector(vector);
  auto rowLayoutSize =
      LogicalTypeUtils::getRowLayoutSize(resultDataVector->dataType);
  for (auto i = 0u; i < srcKuList.size; i++) {
    auto dstListValuePos = dstListEntry.offset + i;
    if (NullBuffer::isNull(srcNullBytes, i)) {
      resultDataVector->setNull(dstListValuePos, true);
    } else {
      resultDataVector->setNull(dstListValuePos, false);
      resultDataVector->copyFromRowData(dstListValuePos, srcListValues);
    }
    srcListValues += rowLayoutSize;
  }
}

void ListVector::copyToRowData(const ValueVector* vector, uint32_t pos,
                               uint8_t* rowData,
                               InMemOverflowBuffer* rowOverflowBuffer) {
  auto& srcListEntry = vector->getValue<list_entry_t>(pos);
  auto srcListDataVector = ListVector::getDataVector(vector);
  auto& dstListEntry = *(neug_list_t*) rowData;
  dstListEntry.size = srcListEntry.size;
  auto nullBytesSize = NullBuffer::getNumBytesForNullValues(dstListEntry.size);
  auto dataRowLayoutSize =
      LogicalTypeUtils::getRowLayoutSize(srcListDataVector->dataType);
  auto dstListOverflowSize =
      dataRowLayoutSize * dstListEntry.size + nullBytesSize;
  auto dstListOverflow = rowOverflowBuffer->allocateSpace(dstListOverflowSize);
  dstListEntry.overflowPtr = reinterpret_cast<uint64_t>(dstListOverflow);
  NullBuffer::initNullBytes(dstListOverflow, dstListEntry.size);
  auto dstListValues = dstListOverflow + nullBytesSize;
  for (auto i = 0u; i < srcListEntry.size; i++) {
    if (srcListDataVector->isNull(srcListEntry.offset + i)) {
      NullBuffer::setNull(dstListOverflow, i);
    } else {
      srcListDataVector->copyToRowData(srcListEntry.offset + i, dstListValues,
                                       rowOverflowBuffer);
    }
    dstListValues += dataRowLayoutSize;
  }
}

void ListVector::copyFromVectorData(ValueVector* dstVector, uint8_t* dstData,
                                    const ValueVector* srcVector,
                                    const uint8_t* srcData) {
  auto& srcListEntry = *(list_entry_t*) (srcData);
  auto& dstListEntry = *(list_entry_t*) (dstData);
  dstListEntry = addList(dstVector, srcListEntry.size);
  auto srcDataVector = getDataVector(srcVector);
  auto srcPos = srcListEntry.offset;
  auto dstDataVector = getDataVector(dstVector);
  auto dstPos = dstListEntry.offset;
  for (auto i = 0u; i < srcListEntry.size; i++) {
    dstDataVector->copyFromVectorData(dstPos++, srcDataVector, srcPos++);
  }
}

void ListVector::appendDataVector(ValueVector* dstVector,
                                  ValueVector* srcDataVector,
                                  uint64_t numValuesToAppend) {
  auto offset = getDataVectorSize(dstVector);
  resizeDataVector(dstVector, offset + numValuesToAppend);
  auto dstDataVector = getDataVector(dstVector);
  for (auto i = 0u; i < numValuesToAppend; i++) {
    dstDataVector->copyFromVectorData(offset + i, srcDataVector, i);
  }
}

void ListVector::sliceDataVector(ValueVector* vectorToSlice, uint64_t offset,
                                 uint64_t numValues) {
  if (offset == 0) {
    return;
  }
  for (auto i = 0u; i < numValues - offset; i++) {
    vectorToSlice->copyFromVectorData(i, vectorToSlice, i + offset);
  }
}

void StructVector::copyFromRowData(ValueVector* vector, uint32_t pos,
                                   const uint8_t* rowData) {
  NEUG_ASSERT(getPhysicalType(vector->dataType.id()) == PhysicalTypeID::STRUCT);
  auto& structFields = getFieldVectors(vector);
  auto structNullBytes = rowData;
  auto structValues = structNullBytes +
                      NullBuffer::getNumBytesForNullValues(structFields.size());
  for (auto i = 0u; i < structFields.size(); i++) {
    auto structField = structFields[i];
    if (NullBuffer::isNull(structNullBytes, i)) {
      structField->setNull(pos, true /* isNull */);
    } else {
      structField->setNull(pos, false /* isNull */);
      structField->copyFromRowData(pos, structValues);
    }
    structValues += LogicalTypeUtils::getRowLayoutSize(structField->dataType);
  }
}

void StructVector::copyToRowData(const ValueVector* vector, uint32_t pos,
                                 uint8_t* rowData,
                                 InMemOverflowBuffer* rowOverflowBuffer) {
  // The storage structure of STRUCT type in factorizedTable is:
  // [NULLBYTES, FIELD1, FIELD2, ...]
  auto& structFields = StructVector::getFieldVectors(vector);
  NullBuffer::initNullBytes(rowData, structFields.size());
  auto structNullBytes = rowData;
  auto structValues = structNullBytes +
                      NullBuffer::getNumBytesForNullValues(structFields.size());
  for (auto i = 0u; i < structFields.size(); i++) {
    auto structField = structFields[i];
    if (structField->isNull(pos)) {
      NullBuffer::setNull(structNullBytes, i);
    } else {
      structField->copyToRowData(pos, structValues, rowOverflowBuffer);
    }
    structValues += LogicalTypeUtils::getRowLayoutSize(structField->dataType);
  }
}

void StructVector::copyFromVectorData(ValueVector* dstVector,
                                      const uint8_t* dstData,
                                      const ValueVector* srcVector,
                                      const uint8_t* srcData) {
  auto& srcPos = (*(struct_entry_t*) srcData).pos;
  auto& dstPos = (*(struct_entry_t*) dstData).pos;
  auto& srcFieldVectors = getFieldVectors(srcVector);
  auto& dstFieldVectors = getFieldVectors(dstVector);
  for (auto i = 0u; i < srcFieldVectors.size(); i++) {
    auto srcFieldVector = srcFieldVectors[i];
    auto dstFieldVector = dstFieldVectors[i];
    dstFieldVector->copyFromVectorData(dstPos, srcFieldVector.get(), srcPos);
  }
}

}  // namespace common
}  // namespace neug
