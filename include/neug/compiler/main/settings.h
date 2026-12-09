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

#include "neug/common/types/value.h"
#include "neug/compiler/common/types/data_type_alias.h"
#include "neug/compiler/main/client_context.h"
#include "neug/compiler/main/option_config.h"

namespace neug {
namespace main {

struct ThreadsSetting {
  static constexpr auto name = "threads";
  static constexpr auto inputType = common::DataTypeId::kUInt64;
  static void setContext(ClientContext* context,
                         const ::neug::Value& parameter) {
    parameter.ValidateType(inputType);
    context->getClientConfigUnsafe()->numThreads =
        parameter.GetValue<uint64_t>();
  }
  static ::neug::Value getSetting(const ClientContext* context) {
    return ::neug::Value::CreateValue(context->getClientConfig()->numThreads);
  }
};

struct WarningLimitSetting {
  static constexpr auto name = "warning_limit";
  static constexpr auto inputType = common::DataTypeId::kUInt64;
  static void setContext(ClientContext* context,
                         const ::neug::Value& parameter) {
    parameter.ValidateType(inputType);
    context->getClientConfigUnsafe()->warningLimit =
        parameter.GetValue<uint64_t>();
  }
  static ::neug::Value getSetting(const ClientContext* context) {
    return ::neug::Value::CreateValue(context->getClientConfig()->warningLimit);
  }
};

struct TimeoutSetting {
  static constexpr auto name = "timeout";
  static constexpr auto inputType = common::DataTypeId::kUInt64;
  static void setContext(ClientContext* context,
                         const ::neug::Value& parameter) {
    parameter.ValidateType(inputType);
    context->getClientConfigUnsafe()->timeoutInMS =
        parameter.GetValue<uint64_t>();
  }
  static ::neug::Value getSetting(const ClientContext* context) {
    return ::neug::Value::CreateValue(context->getClientConfig()->timeoutInMS);
  }
};

struct ProgressBarSetting {
  static constexpr auto name = "progress_bar";
  static constexpr auto inputType = common::DataTypeId::kBoolean;
  static void setContext(ClientContext* context,
                         const ::neug::Value& parameter) {}
  static ::neug::Value getSetting(const ClientContext* context) {
    return ::neug::Value::CreateValue(
        context->getClientConfig()->enableProgressBar);
  }
};

struct VarLengthExtendMaxDepthSetting {
  static constexpr auto name = "var_length_extend_max_depth";
  static constexpr auto inputType = common::DataTypeId::kInt64;
  static void setContext(ClientContext* context,
                         const ::neug::Value& parameter) {
    parameter.ValidateType(inputType);
    context->getClientConfigUnsafe()->varLengthMaxDepth =
        parameter.GetValue<int64_t>();
  }
  static ::neug::Value getSetting(const ClientContext* context) {
    return ::neug::Value::CreateValue(
        context->getClientConfig()->varLengthMaxDepth);
  }
};

struct SparseFrontierThresholdSetting {
  static constexpr auto name = "sparse_frontier_threshold";
  static constexpr auto inputType = common::DataTypeId::kInt64;
  static void setContext(ClientContext* context,
                         const ::neug::Value& parameter) {
    parameter.ValidateType(inputType);
    context->getClientConfigUnsafe()->sparseFrontierThreshold =
        parameter.GetValue<int64_t>();
  }
  static ::neug::Value getSetting(const ClientContext* context) {
    return ::neug::Value::CreateValue(
        context->getClientConfig()->sparseFrontierThreshold);
  }
};

struct EnableSemiMaskSetting {
  static constexpr auto name = "enable_semi_mask";
  static constexpr auto inputType = common::DataTypeId::kBoolean;
  static void setContext(ClientContext* context,
                         const ::neug::Value& parameter) {
    parameter.ValidateType(inputType);
    context->getClientConfigUnsafe()->enableSemiMask =
        parameter.GetValue<bool>();
  }
  static ::neug::Value getSetting(const ClientContext* context) {
    return ::neug::Value::CreateValue(
        context->getClientConfig()->enableSemiMask);
  }
};

struct DisableMapKeyCheck {
  static constexpr auto name = "disable_map_key_check";
  static constexpr auto inputType = common::DataTypeId::kBoolean;
  static void setContext(ClientContext* context,
                         const ::neug::Value& parameter) {
    parameter.ValidateType(inputType);
    context->getClientConfigUnsafe()->disableMapKeyCheck =
        parameter.GetValue<bool>();
  }
  static ::neug::Value getSetting(const ClientContext* context) {
    return ::neug::Value::CreateValue(
        context->getClientConfig()->disableMapKeyCheck);
  }
};

struct EnableZoneMapSetting {
  static constexpr auto name = "enable_zone_map";
  static constexpr auto inputType = common::DataTypeId::kBoolean;
  static void setContext(ClientContext* context,
                         const ::neug::Value& parameter) {
    parameter.ValidateType(inputType);
    context->getClientConfigUnsafe()->enableZoneMap =
        parameter.GetValue<bool>();
  }
  static ::neug::Value getSetting(const ClientContext* context) {
    return ::neug::Value::CreateValue(
        context->getClientConfig()->enableZoneMap);
  }
};

struct HomeDirectorySetting {
  static constexpr auto name = "home_directory";
  static constexpr auto inputType = common::DataTypeId::kVarchar;
  static void setContext(ClientContext* context,
                         const ::neug::Value& parameter) {
    parameter.ValidateType(inputType);
    context->getClientConfigUnsafe()->homeDirectory =
        parameter.GetValue<std::string>();
  }
  static ::neug::Value getSetting(const ClientContext* context) {
    return ::neug::Value::CreateValue(
        context->getClientConfig()->homeDirectory);
  }
};

struct FileSearchPathSetting {
  static constexpr auto name = "file_search_path";
  static constexpr auto inputType = common::DataTypeId::kVarchar;
  static void setContext(ClientContext* context,
                         const ::neug::Value& parameter) {
    parameter.ValidateType(inputType);
    context->getClientConfigUnsafe()->fileSearchPath =
        parameter.GetValue<std::string>();
  }
  static ::neug::Value getSetting(const ClientContext* context) {
    return ::neug::Value::CreateValue(
        context->getClientConfig()->fileSearchPath);
  }
};

struct RecursivePatternSemanticSetting {
  static constexpr auto name = "recursive_pattern_semantic";
  static constexpr auto inputType = common::DataTypeId::kVarchar;
  static void setContext(ClientContext* context,
                         const ::neug::Value& parameter) {
    parameter.ValidateType(inputType);
    const auto input = parameter.GetValue<std::string>();
    context->getClientConfigUnsafe()->recursivePatternSemantic =
        common::PathSemanticUtils::fromString(input);
  }
  static ::neug::Value getSetting(const ClientContext* context) {
    const auto result = common::PathSemanticUtils::toString(
        context->getClientConfig()->recursivePatternSemantic);
    return ::neug::Value::CreateValue(result);
  }
};

struct RecursivePatternFactorSetting {
  static constexpr auto name = "recursive_pattern_factor";
  static constexpr auto inputType = common::DataTypeId::kInt64;
  static void setContext(ClientContext* context,
                         const ::neug::Value& parameter) {
    parameter.ValidateType(inputType);
    context->getClientConfigUnsafe()->recursivePatternCardinalityScaleFactor =
        parameter.GetValue<std::int64_t>();
  }
  static ::neug::Value getSetting(const ClientContext* context) {
    return ::neug::Value::CreateValue(
        context->getClientConfig()->recursivePatternCardinalityScaleFactor);
  }
};

struct EnableMVCCSetting {
  static constexpr auto name = "debug_enable_multi_writes";
  static constexpr auto inputType = common::DataTypeId::kBoolean;
  static void setContext(ClientContext* context,
                         const ::neug::Value& parameter) {}
  static ::neug::Value getSetting(const ClientContext* context) {
    return ::neug::Value::BOOLEAN(false);
  }
};

struct CheckpointThresholdSetting {
  static constexpr auto name = "checkpoint_threshold";
  static constexpr auto inputType = common::DataTypeId::kInt64;
  static void setContext(ClientContext* context,
                         const ::neug::Value& parameter) {}
  static ::neug::Value getSetting(const ClientContext* context) {
    return ::neug::Value::CreateValue(0);
  }
};

struct AutoCheckpointSetting {
  static constexpr auto name = "auto_checkpoint";
  static constexpr auto inputType = common::DataTypeId::kBoolean;
  static void setContext(ClientContext* context,
                         const ::neug::Value& parameter) {}
  static ::neug::Value getSetting(const ClientContext* context) {
    return ::neug::Value::BOOLEAN(false);
  }
};

struct ForceCheckpointClosingDBSetting {
  static constexpr auto name = "force_checkpoint_on_close";
  static constexpr auto inputType = common::DataTypeId::kBoolean;
  static void setContext(ClientContext* context,
                         const ::neug::Value& parameter) {}
  static ::neug::Value getSetting(const ClientContext* context) {
    return ::neug::Value::BOOLEAN(false);
  }
};

struct SpillToDiskSetting {
  static constexpr auto name = "spill_to_disk";
  static constexpr auto inputType = common::DataTypeId::kBoolean;
  static void setContext(ClientContext* context,
                         const ::neug::Value& parameter);
  static ::neug::Value getSetting(const ClientContext* context) {
    return ::neug::Value::BOOLEAN(false);
  }
};

struct EnableOptimizerSetting {
  static constexpr auto name = "enable_plan_optimizer";
  static constexpr auto inputType = common::DataTypeId::kBoolean;
  static void setContext(ClientContext* context,
                         const ::neug::Value& parameter) {
    parameter.ValidateType(inputType);
    context->getClientConfigUnsafe()->enablePlanOptimizer =
        parameter.GetValue<bool>();
  }
  static ::neug::Value getSetting(const ClientContext* context) {
    return ::neug::Value::CreateValue(
        context->getClientConfig()->enablePlanOptimizer);
  }
};

struct EnableInternalCatalogSetting {
  static constexpr auto name = "enable_internal_catalog";
  static constexpr auto inputType = common::DataTypeId::kBoolean;
  static void setContext(ClientContext* context,
                         const ::neug::Value& parameter) {
    parameter.ValidateType(inputType);
    context->getClientConfigUnsafe()->enableInternalCatalog =
        parameter.GetValue<bool>();
  }
  static ::neug::Value getSetting(const ClientContext* context) {
    return ::neug::Value::CreateValue(
        context->getClientConfig()->enableInternalCatalog);
  }
};

}  // namespace main
}  // namespace neug
