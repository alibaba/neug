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

#include "neug/compiler/binder/binder.h"

#include <optional>

#include "neug/compiler/binder/ddl/bound_alter.h"
#include "neug/compiler/binder/ddl/bound_create_index.h"
#include "neug/compiler/binder/ddl/bound_create_sequence.h"
#include "neug/compiler/binder/ddl/bound_create_table.h"
#include "neug/compiler/binder/ddl/bound_create_type.h"
#include "neug/compiler/binder/ddl/bound_drop.h"
#include "neug/compiler/binder/ddl/bound_drop_index.h"
#include "neug/compiler/binder/ddl/bound_property_definition.h"
#include "neug/compiler/binder/expression/node_expression.h"
#include "neug/compiler/binder/expression_visitor.h"
#include "neug/compiler/catalog/catalog.h"
#include "neug/compiler/catalog/catalog_entry/rel_group_catalog_entry.h"
#include "neug/compiler/catalog/catalog_entry/rel_table_catalog_entry.h"
#include "neug/compiler/common/enums/extend_direction_util.h"
#include "neug/compiler/common/string_format.h"
#include "neug/compiler/common/string_utils.h"
#include "neug/compiler/common/system_config.h"
#include "neug/compiler/common/types/types.h"
#include "neug/compiler/function/cast/functions/cast_from_string_functions.h"
#include "neug/compiler/function/list/vector_list_functions.h"
#include "neug/compiler/function/sequence/sequence_functions.h"
#include "neug/compiler/main/client_context.h"
#include "neug/compiler/parser/ddl/alter.h"
#include "neug/compiler/parser/ddl/create_index.h"
#include "neug/compiler/parser/ddl/create_sequence.h"
#include "neug/compiler/parser/ddl/create_table.h"
#include "neug/compiler/parser/ddl/create_table_info.h"
#include "neug/compiler/parser/ddl/create_type.h"
#include "neug/compiler/parser/ddl/drop.h"
#include "neug/compiler/parser/ddl/drop_index.h"
#include "neug/compiler/parser/expression/parsed_function_expression.h"
#include "neug/compiler/parser/expression/parsed_literal_expression.h"
#include "neug/utils/exception/exception.h"
#include "neug/utils/exception/message.h"
#include "neug/utils/property/default_value.h"

using namespace neug::common;
using namespace neug::parser;
using namespace neug::catalog;

namespace neug {
namespace binder {

static std::optional<::neug::Value> tryConvertTemporalDefault(
    const ParsedExpression* parsedDefault, const DataType& type) {
  auto functionExpr =
      dynamic_cast<const ParsedFunctionExpression*>(parsedDefault);
  if (functionExpr == nullptr || functionExpr->getNumChildren() != 1) {
    return std::nullopt;
  }
  auto literalExpr =
      dynamic_cast<const ParsedLiteralExpression*>(functionExpr->getChild(0));
  if (literalExpr == nullptr) {
    return std::nullopt;
  }
  auto literal = literalExpr->getValue();
  if (literal.IsNull() || literal.type().id() != DataTypeId::kVarchar) {
    return std::nullopt;
  }
  const auto literalString = literal.GetValue<std::string>();
  const auto functionName = functionExpr->getNormalizedFunctionName();
  switch (type.id()) {
  case DataTypeId::kDate:
    if (functionName == "DATE") {
      return ::neug::Value::DATE(::neug::Date(literalString));
    }
    break;
  case DataTypeId::kTimestampMs:
    if (functionName == "TIMESTAMP" || functionName == "DATETIME") {
      return ::neug::Value::TIMESTAMPMS(::neug::DateTime(literalString));
    }
    break;
  case DataTypeId::kInterval:
    if (functionName == "INTERVAL") {
      return ::neug::Value::INTERVAL(::neug::Interval(literalString));
    }
    break;
  default:
    break;
  }
  return std::nullopt;
}

static void validatePropertyName(
    const std::vector<BoundPropertyDefinition>& definitions) {
  case_insensitve_set_t nameSet;
  for (auto& definition : definitions) {
    if (nameSet.contains(definition.getName())) {
      THROW_BINDER_EXCEPTION(stringFormat(
          "Duplicated column name: {}, column name must be unique.",
          definition.getName()));
    }
    if (Binder::reservedInColumnName(definition.getName())) {
      THROW_BINDER_EXCEPTION(stringFormat("{} is a reserved property name.",
                                          definition.getName()));
    }
    nameSet.insert(definition.getName());
  }
}

static void validateStaticArrayDefaultSize(const Expression& expression,
                                           const DataType& targetType,
                                           const std::string& tableName,
                                           const std::string& propertyName) {
  if (targetType.id() != DataTypeId::kArray) {
    return;
  }
  const auto resultSize =
      function::RepeatFunction::tryGetResultSize(expression);
  if (resultSize.has_value() &&
      *resultSize != ArrayType::GetNumElements(targetType)) {
    THROW_BINDER_EXCEPTION(stringFormat(
        "ARRAY value length mismatch for default value of {}.{}: expected {}, "
        "got {}.",
        tableName, propertyName, ArrayType::GetNumElements(targetType),
        *resultSize));
  }
}

std::vector<BoundPropertyDefinition> Binder::bindPropertyDefinitions(
    const std::vector<ParsedPropertyDefinition>& parsedDefinitions,
    const std::string& tableName) {
  std::vector<BoundPropertyDefinition> definitions;
  for (auto& def : parsedDefinitions) {
    auto type = convertFromString(def.getType(), clientContext);
    std::shared_ptr<Expression> boundDefault;
    if (def.defaultExpr != nullptr) {
      auto directDefault =
          tryConvertTemporalDefault(def.defaultExpr.get(), type);
      if (directDefault.has_value()) {
        boundDefault = expressionBinder.createLiteralExpression(*directDefault);
      } else {
        auto defaultExpr = resolvePropertyDefault(def.defaultExpr.get(), type,
                                                  tableName, def.getName());
        boundDefault = expressionBinder.bindExpression(*defaultExpr);
        validateStaticArrayDefaultSize(*boundDefault, type, tableName,
                                       def.getName());
        if (type.id() == DataTypeId::kArray &&
            boundDefault->dataType.id() == DataTypeId::kArray &&
            ArrayType::GetNumElements(boundDefault->dataType) !=
                ArrayType::GetNumElements(type)) {
          THROW_BINDER_EXCEPTION(stringFormat(
              "ARRAY value length mismatch for default value of {}.{}: "
              "expected {}, got {}.",
              tableName, def.getName(), ArrayType::GetNumElements(type),
              ArrayType::GetNumElements(boundDefault->dataType)));
        } else {
          if (boundDefault->dataType != type) {
            // LIST-to-ARRAY is an explicit cast in regular expressions. A
            // property default, however, already has a declared target type,
            // so preserve the expression and perform that cast in the engine.
            // This is required for non-foldable functions such as REPEAT.
            boundDefault =
                type.id() == DataTypeId::kArray &&
                        boundDefault->dataType.id() == DataTypeId::kList
                    ? expressionBinder.forceCast(boundDefault, type)
                    : expressionBinder.implicitCast(boundDefault, type);
          }
          if (ConstantExpressionVisitor::needFold(*boundDefault)) {
            boundDefault = expressionBinder.foldExpression(boundDefault);
          }
        }
      }
    }
    auto columnDefinition = ColumnDefinition(def.getName(), std::move(type));
    definitions.emplace_back(std::move(columnDefinition),
                             std::move(boundDefault));
  }
  validatePropertyName(definitions);
  return definitions;
}

std::unique_ptr<parser::ParsedExpression> Binder::resolvePropertyDefault(
    ParsedExpression* parsedDefault, const common::DataType& type,
    const std::string& tableName, const std::string& propertyName) {
  if (parsedDefault == nullptr) {  // No default provided.
    // set system default value if query default value is not set
    return std::make_unique<ParsedLiteralExpression>(get_default_value(type),
                                                     "NULL");
  } else {
    return parsedDefault->copy();
  }
}

static void validatePrimaryKey(
    const std::string& pkColName,
    const std::vector<BoundPropertyDefinition>& definitions) {
  uint32_t primaryKeyIdx = UINT32_MAX;
  for (auto i = 0u; i < definitions.size(); i++) {
    if (definitions[i].getName() == pkColName) {
      primaryKeyIdx = i;
    }
  }
  if (primaryKeyIdx == UINT32_MAX) {
    THROW_BINDER_EXCEPTION(
        "Primary key " + pkColName +
        " does not match any of the predefined node properties.");
  }
  if (definitions[primaryKeyIdx].hasDefaultValue()) {
    THROW_BINDER_EXCEPTION("Primary key " + pkColName +
                           " cannot have an explicit default value.");
  }
  const auto& pkType = definitions[primaryKeyIdx].getType();
  if (!pkType.isInternalType()) {
    THROW_BINDER_EXCEPTION(ExceptionMessage::invalidPKType(pkType.ToString()));
  }
  switch (getPhysicalType(pkType.id())) {
  case PhysicalTypeID::UINT8:
  case PhysicalTypeID::UINT16:
  case PhysicalTypeID::UINT32:
  case PhysicalTypeID::UINT64:
  case PhysicalTypeID::INT8:
  case PhysicalTypeID::INT16:
  case PhysicalTypeID::INT32:
  case PhysicalTypeID::INT64:
  case PhysicalTypeID::INT128:
  case PhysicalTypeID::STRING:
  case PhysicalTypeID::FLOAT:
  case PhysicalTypeID::DOUBLE:
    break;
  default:
    THROW_BINDER_EXCEPTION(ExceptionMessage::invalidPKType(pkType.ToString()));
  }
}

void Binder::validateNoIndexOnProperty(const std::string& tableName,
                                       const std::string& propertyName) const {}

BoundCreateTableInfo Binder::bindCreateTableInfo(const CreateTableInfo* info) {
  switch (info->type) {
  case CatalogEntryType::NODE_TABLE_ENTRY: {
    return bindCreateNodeTableInfo(info);
  }
  case CatalogEntryType::REL_TABLE_ENTRY: {
    return bindCreateRelTableInfo(info);
  }
  case CatalogEntryType::REL_GROUP_ENTRY: {
    return bindCreateRelTableGroupInfo(info);
  }
  default: {
    NEUG_UNREACHABLE;
  }
  }
}

BoundCreateTableInfo Binder::bindCreateNodeTableInfo(
    const CreateTableInfo* info) {
  auto propertyDefinitions =
      bindPropertyDefinitions(info->propertyDefinitions, info->tableName);
  auto& extraInfo = info->extraInfo->constCast<ExtraCreateNodeTableInfo>();
  validatePrimaryKey(extraInfo.pKName, propertyDefinitions);
  auto boundExtraInfo = std::make_unique<BoundExtraCreateNodeTableInfo>(
      extraInfo.pKName, std::move(propertyDefinitions));
  return BoundCreateTableInfo(
      CatalogEntryType::NODE_TABLE_ENTRY, info->tableName, info->onConflict,
      std::move(boundExtraInfo), clientContext->useInternalCatalogEntry());
}

void Binder::validateNodeTableType(SchemaEntry* entry) {
  if (entry->get_entry_type() != SchemaEntryType::NODE) {
    THROW_BINDER_EXCEPTION(
        stringFormat("{} is not of type NODE.", entry->get_label()));
  }
}

void Binder::validateTableExistence(const main::ClientContext& context,
                                    const std::string& tableName) {
  if (!context.getCatalog()->containsTable(tableName)) {
    THROW_BINDER_EXCEPTION(stringFormat("Table {} does not exist.", tableName));
  }
}

void Binder::validateColumnExistence(SchemaEntry* entry,
                                     const std::string& columnName) {
  if (!entry->contains_property(columnName)) {
    THROW_BINDER_EXCEPTION(stringFormat("Column {} does not exist in table {}.",
                                        columnName, entry->get_label()));
  }
}

static ExtendDirection getStorageDirection(
    const case_insensitive_map_t<::neug::Value>& options) {
  if (options.contains(TableOptionConstants::REL_STORAGE_DIRECTION_OPTION)) {
    return ExtendDirectionUtil::fromString(
        options.at(TableOptionConstants::REL_STORAGE_DIRECTION_OPTION)
            .to_string());
  }
  return DEFAULT_EXTEND_DIRECTION;
}

BoundCreateTableInfo Binder::bindCreateRelTableInfo(
    const CreateTableInfo* info) {
  auto& extraInfo = info->extraInfo->constCast<ExtraCreateRelTableInfo>();
  return bindCreateRelTableInfo(info, extraInfo.options);
}

BoundCreateTableInfo Binder::bindCreateRelTableInfo(
    const CreateTableInfo* info, const options_t& parsedOptions) {
  std::vector<BoundPropertyDefinition> propertyDefinitions;
  propertyDefinitions.emplace_back(
      ColumnDefinition(InternalKeyword::ID, DataType(DataTypeId::kInternalId)),
      nullptr);
  for (auto& definition :
       bindPropertyDefinitions(info->propertyDefinitions, info->tableName)) {
    propertyDefinitions.push_back(definition.copy());
  }
  auto& extraInfo = info->extraInfo->constCast<ExtraCreateRelTableInfo>();
  auto srcMultiplicity =
      RelMultiplicityUtils::getFwd(extraInfo.relMultiplicity);
  auto dstMultiplicity =
      RelMultiplicityUtils::getBwd(extraInfo.relMultiplicity);
  auto srcEntry = bindNodeTableEntry(extraInfo.srcTableName);
  validateNodeTableType(srcEntry);
  auto dstEntry = bindNodeTableEntry(extraInfo.dstTableName);
  validateNodeTableType(dstEntry);
  auto boundOptions = bindParsingOptions(parsedOptions);
  auto storageDirection = getStorageDirection(boundOptions);
  auto boundExtraInfo = std::make_unique<BoundExtraCreateRelTableInfo>(
      srcMultiplicity, dstMultiplicity, storageDirection,
      srcEntry->get_entry_id(), dstEntry->get_entry_id(),
      std::move(propertyDefinitions));
  boundExtraInfo->options = std::move(boundOptions);
  return BoundCreateTableInfo(
      CatalogEntryType::REL_TABLE_ENTRY, info->tableName, info->onConflict,
      std::move(boundExtraInfo), clientContext->useInternalCatalogEntry());
}

static void validateUniqueFromToPairs(
    const std::vector<std::pair<std::string, std::string>>& pairs) {
  std::unordered_set<std::string> set;
  for (auto [from, to] : pairs) {
    auto key = from + to;
    if (set.contains(key)) {
      THROW_BINDER_EXCEPTION(
          stringFormat("Found duplicate FROM-TO {}-{} pairs.", from, to));
    }
    set.insert(key);
  }
}

BoundCreateTableInfo Binder::bindCreateRelTableGroupInfo(
    const CreateTableInfo* info) {
  auto relGroupName = info->tableName;
  auto& extraInfo = info->extraInfo->constCast<ExtraCreateRelTableGroupInfo>();
  auto relMultiplicity = extraInfo.relMultiplicity;
  std::vector<BoundCreateTableInfo> boundCreateRelTableInfos;
  auto relCreateInfo = std::make_unique<CreateTableInfo>(
      CatalogEntryType::REL_TABLE_ENTRY, "", info->onConflict);
  relCreateInfo->propertyDefinitions = copyVector(info->propertyDefinitions);
  validateUniqueFromToPairs(extraInfo.srcDstTablePairs);
  for (auto& [srcTableName, dstTableName] : extraInfo.srcDstTablePairs) {
    relCreateInfo->tableName = RelGroupCatalogEntry::getChildTableName(
        relGroupName, srcTableName, dstTableName);
    relCreateInfo->extraInfo = std::make_unique<ExtraCreateRelTableInfo>(
        relMultiplicity, srcTableName, dstTableName, options_t{});
    auto boundInfo =
        bindCreateRelTableInfo(relCreateInfo.get(), extraInfo.options);
    boundInfo.hasParent = true;
    boundCreateRelTableInfos.push_back(std::move(boundInfo));
  }
  auto boundExtraInfo = std::make_unique<BoundExtraCreateRelTableGroupInfo>(
      std::move(boundCreateRelTableInfos));
  return BoundCreateTableInfo(
      CatalogEntryType::REL_GROUP_ENTRY, info->tableName, info->onConflict,
      std::move(boundExtraInfo), clientContext->useInternalCatalogEntry());
}

std::unique_ptr<BoundStatement> Binder::bindCreateTable(
    const Statement& statement) {
  auto createTable = statement.constPtrCast<CreateTable>();
  auto boundCreateInfo = bindCreateTableInfo(createTable->getInfo());
  return std::make_unique<BoundCreateTable>(std::move(boundCreateInfo));
}

std::unique_ptr<BoundStatement> Binder::bindCreateType(
    const Statement& statement) const {
  auto createType = statement.constPtrCast<CreateType>();
  auto name = createType->getName();
  DataType type = convertFromString(createType->getDataType(), clientContext);
  if (clientContext->getCatalog()->containsType(name)) {
    THROW_BINDER_EXCEPTION(stringFormat("Duplicated type name: {}.", name));
  }
  return std::make_unique<BoundCreateType>(std::move(name), std::move(type));
}

std::unique_ptr<BoundStatement> Binder::bindCreateSequence(
    const Statement& statement) const {
  auto& createSequence = statement.constCast<CreateSequence>();
  auto info = createSequence.getInfo();
  auto sequenceName = info.sequenceName;
  int64_t startWith = 0;
  int64_t increment = 0;
  int64_t minValue = 0;
  int64_t maxValue = 0;
  auto literal = neug_string_t{info.increment.c_str(), info.increment.length()};
  if (!function::CastString::tryCast(literal, increment)) {
    THROW_BINDER_EXCEPTION(
        "Out of bounds: SEQUENCE accepts integers within INT64.");
  }
  if (increment == 0) {
    THROW_BINDER_EXCEPTION("INCREMENT must be non-zero.");
  }

  if (info.minValue == "") {
    minValue = increment > 0 ? 1 : std::numeric_limits<int64_t>::min();
  } else {
    literal = neug_string_t{info.minValue.c_str(), info.minValue.length()};
    if (!function::CastString::tryCast(literal, minValue)) {
      THROW_BINDER_EXCEPTION(
          "Out of bounds: SEQUENCE accepts integers within INT64.");
    }
  }
  if (info.maxValue == "") {
    maxValue = increment > 0 ? std::numeric_limits<int64_t>::max() : -1;
  } else {
    literal = neug_string_t{info.maxValue.c_str(), info.maxValue.length()};
    if (!function::CastString::tryCast(literal, maxValue)) {
      THROW_BINDER_EXCEPTION(
          "Out of bounds: SEQUENCE accepts integers within INT64.");
    }
  }
  if (info.startWith == "") {
    startWith = increment > 0 ? minValue : maxValue;
  } else {
    literal = neug_string_t{info.startWith.c_str(), info.startWith.length()};
    if (!function::CastString::tryCast(literal, startWith)) {
      THROW_BINDER_EXCEPTION(
          "Out of bounds: SEQUENCE accepts integers within INT64.");
    }
  }

  if (maxValue < minValue) {
    THROW_BINDER_EXCEPTION(
        "SEQUENCE MAXVALUE should be greater than or equal to MINVALUE.");
  }
  if (startWith < minValue || startWith > maxValue) {
    THROW_BINDER_EXCEPTION(
        "SEQUENCE START value should be between MINVALUE and MAXVALUE.");
  }

  auto boundInfo = BoundCreateSequenceInfo(
      sequenceName, startWith, increment, minValue, maxValue, info.cycle,
      info.onConflict, false /* isInternal */);
  return std::make_unique<BoundCreateSequence>(std::move(boundInfo));
}

std::unique_ptr<BoundStatement> Binder::bindCreateIndex(
    const Statement& statement) {
  auto& createIndex = statement.constCast<CreateIndex>();
  const auto& parsedInfo = createIndex.getInfo();

  // 1. Validate table exists in catalog
  validateTableExistence(*clientContext, parsedInfo.tableName);

  // 2. Get table entry and validate that it is a node table.
  auto* tableEntry =
      clientContext->getCatalog()->getTableCatalogEntry(parsedInfo.tableName);
  if (tableEntry->get_entry_type() != SchemaEntryType::NODE) {
    THROW_BINDER_EXCEPTION(
        "Index can only be created on node tables, but " +
        parsedInfo.tableName + " is of type " +
        SchemaEntryTypeUtils::toString(tableEntry->get_entry_type()) + ".");
  }

  // 3. Create NodeExpression pattern
  auto pattern = std::make_shared<NodeExpression>(
      DataType(DataTypeId::kVertex), parsedInfo.tableName, parsedInfo.tableName,
      std::vector<SchemaEntry*>{tableEntry});

  // 4. Validate the properties and resolve their types.
  common::case_insensitve_set_t property_names;
  std::vector<common::DataType> property_types;
  property_types.reserve(parsedInfo.propertyNames.size());
  for (const auto& property_name : parsedInfo.propertyNames) {
    if (!property_names.insert(property_name).second) {
      THROW_BINDER_EXCEPTION("Duplicate index property: " + property_name);
    }
    validateColumnExistence(tableEntry, property_name);
    property_types.push_back(
        tableEntry->get_property(property_name).getType().copy());
  }

  // 5. Build BoundCreateIndexInfo with lowercase index type
  std::string indexType = parsedInfo.indexType;
  common::StringUtils::toLower(indexType);

  BoundCreateIndexInfo boundInfo;
  boundInfo.indexName = parsedInfo.indexName;
  boundInfo.pattern = std::move(pattern);
  boundInfo.propertyNames = parsedInfo.propertyNames;
  boundInfo.propertyTypes = std::move(property_types);
  boundInfo.indexType = std::move(indexType);
  boundInfo.options = parsedInfo.options;
  boundInfo.ifNotExists = parsedInfo.ifNotExists;

  return std::make_unique<BoundCreateIndex>(std::move(boundInfo));
}

std::unique_ptr<BoundStatement> Binder::bindDropIndex(
    const Statement& statement) {
  const auto& dropIndex = statement.constCast<DropIndex>();
  return std::make_unique<BoundDropIndex>(dropIndex.getIndexName(),
                                          dropIndex.getIfExists());
}

std::unique_ptr<BoundStatement> Binder::bindDrop(const Statement& statement) {
  auto& drop = statement.constCast<Drop>();
  return std::make_unique<BoundDrop>(drop.getDropInfo());
}

std::unique_ptr<BoundStatement> Binder::bindAlter(const Statement& statement) {
  auto& alter = statement.constCast<Alter>();
  switch (alter.getInfo()->type) {
  case AlterType::RENAME: {
    return bindRenameTable(statement);
  }
  case AlterType::ADD_PROPERTY: {
    return bindAddProperty(statement);
  }
  case AlterType::DROP_PROPERTY: {
    return bindDropProperty(statement);
  }
  case AlterType::RENAME_PROPERTY: {
    return bindRenameProperty(statement);
  }
  case AlterType::COMMENT: {
    return bindCommentOn(statement);
  }
  default: {
    NEUG_UNREACHABLE;
  }
  }
}

std::unique_ptr<BoundStatement> Binder::bindRenameTable(
    const Statement& statement) const {
  auto& alter = statement.constCast<Alter>();
  auto info = alter.getInfo();
  auto extraInfo =
      neug_dynamic_cast<ExtraRenameTableInfo*>(info->extraInfo.get());
  auto tableName = info->tableName;
  auto newName = extraInfo->newName;
  auto boundExtraInfo = std::make_unique<BoundExtraRenameTableInfo>(newName);
  auto boundInfo = BoundAlterInfo(AlterType::RENAME, tableName,
                                  std::move(boundExtraInfo), info->onConflict);
  return std::make_unique<BoundAlter>(std::move(boundInfo));
}

std::unique_ptr<BoundStatement> Binder::bindAddProperty(
    const Statement& statement) {
  auto& alter = statement.constCast<Alter>();
  auto info = alter.getInfo();
  auto extraInfo = info->extraInfo->ptrCast<ExtraAddPropertyInfo>();
  auto tableName = info->tableName;
  auto propertyName = extraInfo->propertyName;
  auto type = convertFromString(extraInfo->dataType, clientContext);
  auto columnDefinition = ColumnDefinition(propertyName, type.copy());
  std::shared_ptr<Expression> boundDefault;
  if (extraInfo->defaultValue != nullptr) {
    auto defaultExpr = resolvePropertyDefault(extraInfo->defaultValue.get(),
                                              type, tableName, propertyName);
    boundDefault = expressionBinder.bindExpression(*defaultExpr);
    validateStaticArrayDefaultSize(*boundDefault, type, tableName,
                                   propertyName);
    boundDefault =
        type.id() == DataTypeId::kArray &&
                boundDefault->dataType.id() == DataTypeId::kList
            ? expressionBinder.forceCast(boundDefault, type)
            : expressionBinder.implicitCastIfNecessary(boundDefault, type);
    if (ConstantExpressionVisitor::needFold(*boundDefault)) {
      boundDefault = expressionBinder.foldExpression(boundDefault);
    }
  }
  auto propertyDefinition = BoundPropertyDefinition(std::move(columnDefinition),
                                                    std::move(boundDefault));
  auto boundExtraInfo =
      std::make_unique<BoundExtraAddPropertyInfo>(propertyDefinition);
  auto boundInfo = BoundAlterInfo(AlterType::ADD_PROPERTY, tableName,
                                  std::move(boundExtraInfo), info->onConflict);
  return std::make_unique<BoundAlter>(std::move(boundInfo));
}

std::unique_ptr<BoundStatement> Binder::bindDropProperty(
    const Statement& statement) const {
  auto& alter = statement.constCast<Alter>();
  auto info = alter.getInfo();
  auto extraInfo = info->extraInfo->constPtrCast<ExtraDropPropertyInfo>();
  auto tableName = info->tableName;
  auto propertyName = extraInfo->propertyName;
  validateNoIndexOnProperty(tableName, propertyName);
  auto boundExtraInfo =
      std::make_unique<BoundExtraDropPropertyInfo>(propertyName);
  auto boundInfo = BoundAlterInfo(AlterType::DROP_PROPERTY, tableName,
                                  std::move(boundExtraInfo), info->onConflict);
  return std::make_unique<BoundAlter>(std::move(boundInfo));
}

std::unique_ptr<BoundStatement> Binder::bindRenameProperty(
    const Statement& statement) const {
  auto& alter = statement.constCast<Alter>();
  auto info = alter.getInfo();
  auto extraInfo = info->extraInfo->constPtrCast<ExtraRenamePropertyInfo>();
  auto tableName = info->tableName;
  auto propertyName = extraInfo->propertyName;
  auto newName = extraInfo->newName;
  auto boundExtraInfo =
      std::make_unique<BoundExtraRenamePropertyInfo>(newName, propertyName);
  auto boundInfo = BoundAlterInfo(AlterType::RENAME_PROPERTY, tableName,
                                  std::move(boundExtraInfo), info->onConflict);
  return std::make_unique<BoundAlter>(std::move(boundInfo));
}

std::unique_ptr<BoundStatement> Binder::bindCommentOn(
    const Statement& statement) const {
  auto& alter = statement.constCast<Alter>();
  auto info = alter.getInfo();
  auto extraInfo = info->extraInfo->constPtrCast<ExtraCommentInfo>();
  auto tableName = info->tableName;
  auto comment = extraInfo->comment;
  auto boundExtraInfo = std::make_unique<BoundExtraCommentInfo>(comment);
  auto boundInfo = BoundAlterInfo(AlterType::COMMENT, tableName,
                                  std::move(boundExtraInfo), info->onConflict);
  return std::make_unique<BoundAlter>(std::move(boundInfo));
}

}  // namespace binder
}  // namespace neug
