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

#include "neug/execution/execute/ops/retrieve/scan.h"

#include <algorithm>
#include <optional>
#include <unordered_set>
#include <utility>

#include "neug/common/columns/value_columns.h"
#include "neug/common/columns/vertex_columns.h"
#include "neug/execution/common/operators/retrieve/scan.h"
#include "neug/execution/execute/ops/retrieve/scan_utils.h"
#include "neug/execution/expression/predicates.h"
#include "neug/execution/utils/params.h"
#include "neug/storages/index/index_query_params.h"
#include "neug/storages/index/range_index.h"
#include "neug/utils/property/types.h"
#include "utf8proc_wrapper.h"

namespace neug {
namespace execution {
class OprTimer;

namespace ops {

static std::vector<Value> deduplicate_ids(std::vector<Value> values) {
  auto hash = [](const Value& value) {
    switch (value.type().id()) {
    case DataTypeId::kInt32:
      return std::hash<int32_t>{}(value.GetValue<int32_t>());
    case DataTypeId::kInt64:
      return std::hash<int64_t>{}(value.GetValue<int64_t>());
    case DataTypeId::kUInt32:
      return std::hash<uint32_t>{}(value.GetValue<uint32_t>());
    case DataTypeId::kUInt64:
      return std::hash<uint64_t>{}(value.GetValue<uint64_t>());
    case DataTypeId::kVarchar:
      return std::hash<std::string>{}(StringValue::Get(value));
    default:
      return size_t{0};
    }
  };
  std::unordered_set<Value, decltype(hash)> seen(0, hash);
  seen.reserve(values.size());
  std::vector<Value> result;
  result.reserve(values.size());
  for (auto& value : values) {
    if (!value.IsNull() && seen.insert(value).second) {
      result.emplace_back(std::move(value));
    }
  }
  return result;
}

class FilterOidsGPredOpr : public IOperator {
 public:
  FilterOidsGPredOpr(ScanParams params,
                     const algebra::IndexPredicate_Triplet& oids,
                     std::unique_ptr<neug::execution::ExprBase>&& pred)
      : params_(params), oids_(oids), pred_(std::move(pred)) {}

  neug::result<neug::execution::Context> Eval(
      IStorageInterface& graph, const ParamsMap& params,
      neug::execution::Context&& ctx,
      neug::execution::OprTimer* timer) override {
    ctx = Context();
    ctx.append_chunk(DataChunk());
    const auto& rhs_op = oids_.expression().operators(0);
    if ((rhs_op.has_const_() && rhs_op.const_().has_none()) ||
        (rhs_op.has_param() && params.at(rhs_op.param().name()).IsNull())) {
      static const std::vector<Value> no_oids;
      auto empty_chunk = Scan::filter_oids(std::move(ctx.chunk(0)), graph,
                                           params_, DummyPred(), no_oids);
      if (!empty_chunk) {
        return tl::make_unexpected(empty_chunk.error());
      }
      ctx.chunk(0) = std::move(*empty_chunk);
      return ctx;
    }
    std::vector<Value> oid_values = ScanUtils::parse_ids(oids_, params);
    if (oids_.cmp() == ::common::Logical::WITHIN) {
      oid_values = deduplicate_ids(std::move(oid_values));
    }

    if (pred_ == nullptr) {
      if (params_.tables.size() == 1 && oid_values.size() == 1) {
        return ctx.apply_chunks(
            [&](ContextChunk&& chunk) -> neug::result<ContextChunk> {
              return Scan::find_vertex_with_oid(std::move(chunk), graph,
                                                params_.tables[0],
                                                oid_values[0], params_.alias);
            });
      }
      return ctx.apply_chunks(
          [&](ContextChunk&& chunk) -> neug::result<ContextChunk> {
            return Scan::filter_oids(std::move(chunk), graph, params_,
                                     DummyPred(), oid_values);
          });
    } else {
      auto pred = pred_->bind(&graph, params);
      GeneralPred predicate_wrapper(std::move(pred));
      return ctx.apply_chunks(
          [&](ContextChunk&& chunk) -> neug::result<ContextChunk> {
            return Scan::filter_oids(std::move(chunk), graph, params_,
                                     predicate_wrapper, oid_values);
          });
    }
  }

  std::string get_operator_name() const override {
    return "FilterOidsGPredOpr";
  }

 private:
  ScanParams params_;
  algebra::IndexPredicate_Triplet oids_;
  std::unique_ptr<neug::execution::ExprBase> pred_;
};

class ScanWithSPredOpr : public IOperator {
 public:
  ScanWithSPredOpr(const ScanParams& scan_params,
                   const SpecialPredicateConfig& config)
      : scan_params_(scan_params), config_(config) {}

  std::string get_operator_name() const override { return "ScanWithSPredOpr"; }

  neug::result<neug::execution::Context> Eval(
      IStorageInterface& graph, const ParamsMap& params,
      neug::execution::Context&& ctx,
      neug::execution::OprTimer* timer) override {
    ctx = Context();
    ctx.append_chunk(DataChunk());

    return ctx.apply_chunks(
        [&](ContextChunk&& chunk) -> neug::result<ContextChunk> {
          return Scan::scan_vertex_with_special_vertex_predicate(
              std::move(chunk), graph, scan_params_, config_, params);
        });
  }

 private:
  ScanParams scan_params_;
  SpecialPredicateConfig config_;
};

class ScanWithGPredOpr : public IOperator {
 public:
  ScanWithGPredOpr(const ScanParams& scan_params,
                   std::unique_ptr<neug::execution::ExprBase> pred)
      : scan_params_(scan_params), pred_(std::move(pred)) {}
  neug::result<neug::execution::Context> Eval(
      IStorageInterface& graph, const ParamsMap& params,
      neug::execution::Context&& ctx,
      neug::execution::OprTimer* timer) override {
    ctx = Context();
    ctx.append_chunk(DataChunk());
    if (pred_ == nullptr) {
      return ctx.apply_chunks(
          [&](ContextChunk&& chunk) -> neug::result<ContextChunk> {
            return Scan::scan_vertex(std::move(chunk), graph, scan_params_,
                                     DummyPred());
          });
    } else {
      auto pred = pred_->bind(&graph, params);
      GeneralPred pred_wrapper(std::move(pred));
      return ctx.apply_chunks(
          [&](ContextChunk&& chunk) -> neug::result<ContextChunk> {
            return Scan::scan_vertex(std::move(chunk), graph, scan_params_,
                                     pred_wrapper);
          });
    }
  }
  std::string get_operator_name() const override { return "ScanWithGPredOpr"; }

 private:
  ScanParams scan_params_;
  std::unique_ptr<neug::execution::ExprBase> pred_;
};

class PropertyIndexScanOpr : public IOperator {
  using PropertyIndexScan = physical::Scan::PropertyIndexScan;

 public:
  PropertyIndexScanOpr(const Schema& schema, ScanParams params,
                       const PropertyIndexScan& index,
                       std::unique_ptr<ExprBase> pred,
                       std::optional<SpecialPredicateConfig> fallback_config)
      : params_(std::move(params)),
        index_name_(index.index_name()),
        index_type_(index.index_type()),
        pred_(std::move(pred)),
        fallback_config_(std::move(fallback_config)) {
    const auto& predicates = index.predicates();
    const auto& first = predicates.Get(0);
    // RANGE only accepts STARTS WITH here. TEXT accepts all three patterns.
    if (first.operators_size() == 1 && first.operators(0).has_scalar_func()) {
      const auto& pattern = first.operators(0).scalar_func().parameters(1);
      pattern_ = parse_expression(pattern, ContextMeta{}, VarType::kRecord);
      return;
    }
    if (index_type_ == PropertyIndexScan::RANGE) {
      key_type_ = GetKeyType(schema, params_.tables.front(), first);
    }
    predicates_.reserve(predicates.size());
    for (const auto& expression : predicates) {
      predicates_.push_back(PreparePredicate(expression));
    }
  }

  result<Context> Eval(IStorageInterface& graph, const ParamsMap& params,
                       Context&& ctx, OprTimer* timer) override {
    const auto& reader = dynamic_cast<const StorageReadInterface&>(graph);
    const auto label = params_.tables.front();
    auto pred = pred_ ? pred_->bind(&graph, params) : nullptr;
    GeneralPred filter(std::move(pred));
    auto matches = Search(reader, params);

    ctx = Context();
    ctx.append_chunk(DataChunk());
    if (!matches) {
      if (matches.error().error_code() != StatusCode::ERR_NOT_FOUND) {
        return tl::unexpected(matches.error());
      }
      if (fallback_config_) {
        return ctx.apply_chunks([&](ContextChunk&& chunk) {
          return Scan::scan_vertex_with_special_vertex_predicate(
              std::move(chunk), graph, params_, *fallback_config_, params);
        });
      }
      return ctx.apply_chunks([&](ContextChunk&& chunk) {
        return Scan::scan_vertex(std::move(chunk), graph, params_,
                                 [&](label_t candidate_label, vid_t vid) {
                                   return !pred_ ||
                                          filter(candidate_label, vid);
                                 });
      });
    }

    MSVertexColumnBuilder builder(label);
    builder.start_label(label);
    for (const auto& row : *matches) {
      const auto vid = row.vid;
      if (!pred_ || filter(label, vid)) {
        builder.push_back_opt(vid);
      }
    }
    ctx.chunk(0).set(params_.alias, builder.finish());
    return ctx;
  }

  std::string get_operator_name() const override {
    return index_type_ == PropertyIndexScan::TEXT ? "TextIndexScanOpr"
                                                  : "RangeIndexScanOpr";
  }

 private:
  struct IndexPredicate {
    ::common::Logical compare;
    bool property_on_left;
    std::unique_ptr<ExprBase> value;
  };

  static bool PropertyOnLeft(const ::common::Expression& predicate) {
    const auto& left = predicate.operators(0);
    return predicate.operators(1).logical() == ::common::WITHIN ||
           left.has_var() ||
           (left.has_scalar_func() &&
            left.scalar_func().parameters(0).operators(0).has_var());
  }

  static IndexPredicate PreparePredicate(
      const ::common::Expression& predicate) {
    const auto compare = predicate.operators(1).logical();
    const bool property_on_left = PropertyOnLeft(predicate);
    ::common::Expression bound_expr;
    *bound_expr.add_operators() = predicate.operators(property_on_left ? 2 : 0);
    return {compare, property_on_left,
            parse_expression(bound_expr, ContextMeta{}, VarType::kRecord)};
  }

  static result<Value> EvalBound(const IndexPredicate& predicate,
                                 const ParamsMap& params) {
    auto bound = predicate.value->bind(nullptr, params);
    if (!bound) {
      RETURN_STATUS_ERROR(StatusCode::ERR_NOT_FOUND,
                          "RANGE index bound is not available");
    }
    return bound->Cast<RecordExprBase>().eval_record(DataChunk{}, 0);
  }

  static DataTypeId GetKeyType(const Schema& schema, label_t label,
                               const ::common::Expression& predicate) {
    const auto& operand =
        predicate.operators(PropertyOnLeft(predicate) ? 0 : 2);
    const auto& property =
        operand.has_var()
            ? operand.var()
            : operand.scalar_func().parameters(0).operators(0).var();
    return schema.get_vertex_schema(label)
        ->get_property(property.property().key().name())
        .getType()
        .id();
  }

  result<std::optional<Value>> SafeCastValue(const Value& value) const {
    if (value.type().id() == key_type_) {
      return std::optional<Value>{value};
    }

    std::optional<int64_t> signed_value;
    std::optional<uint64_t> unsigned_value;
    switch (value.type().id()) {
    case DataTypeId::kInt32:
      signed_value = value.GetValue<int32_t>();
      break;
    case DataTypeId::kInt64:
      signed_value = value.GetValue<int64_t>();
      break;
    case DataTypeId::kUInt32:
      unsigned_value = value.GetValue<uint32_t>();
      break;
    case DataTypeId::kUInt64:
      unsigned_value = value.GetValue<uint64_t>();
      break;
    default:
      RETURN_STATUS_ERROR(StatusCode::ERR_NOT_FOUND,
                          "RANGE index cannot use this comparison type");
    }

    const auto cast_in_range = [&](auto target) -> std::optional<Value> {
      using Key = decltype(target);
      if (signed_value && std::in_range<Key>(*signed_value)) {
        return Value::CreateValue(static_cast<Key>(*signed_value));
      }
      if (unsigned_value && std::in_range<Key>(*unsigned_value)) {
        return Value::CreateValue(static_cast<Key>(*unsigned_value));
      }
      return std::nullopt;
    };
    switch (key_type_) {
    case DataTypeId::kInt32:
      return cast_in_range(int32_t{});
    case DataTypeId::kInt64:
      return cast_in_range(int64_t{});
    case DataTypeId::kUInt32:
      return cast_in_range(uint32_t{});
    case DataTypeId::kUInt64:
      return cast_in_range(uint64_t{});
    default:
      RETURN_STATUS_ERROR(StatusCode::ERR_NOT_FOUND,
                          "RANGE index cannot use this key type");
    }
  }

  result<std::vector<SearchResult>> Search(const StorageReadInterface& reader,
                                           const ParamsMap& params) const {
    std::vector<SearchResult> matches;
    auto collect = [&](IndexQueryParams& query) {
      auto rows = reader.IndexSearch(index_name_, query);
      if (!rows) {
        return rows.error();
      }
      // Each predicate issues one search (including all IN keys). Reuse its
      // result buffer instead of allocating a second ordered set of VIDs.
      matches = std::move(*rows);
      const auto by_vid = [](const auto& a, const auto& b) {
        return a.vid < b.vid;
      };
      if (!std::is_sorted(matches.begin(), matches.end(), by_vid)) {
        std::sort(matches.begin(), matches.end(), by_vid);
      }
      matches.erase(std::unique(matches.begin(), matches.end(),
                                [](const auto& a, const auto& b) {
                                  return a.vid == b.vid;
                                }),
                    matches.end());
      return Status::OK();
    };

    if (pattern_) {
      auto bound = pattern_->bind(nullptr, params);
      if (!bound) {
        RETURN_STATUS_ERROR(StatusCode::ERR_NOT_FOUND,
                            "Index pattern unavailable");
      }
      auto value = bound->Cast<RecordExprBase>().eval_record(DataChunk{}, 0);
      if (value.IsNull()) {
        return matches;
      }
      if (index_type_ == PropertyIndexScan::TEXT) {
        TextPatternParams query;
        query.pattern = std::move(value);
        RETURN_STATUS_ERROR_IF_NOT_OK(collect(query));
        return matches;
      }
      if (value.type().id() != DataTypeId::kVarchar) {
        RETURN_STATUS_ERROR(StatusCode::ERR_NOT_FOUND,
                            "RANGE prefix is not a string");
      }
      const auto& text = StringValue::Get(value);
      if (text.empty() ||
          !utf8proc::Utf8Proc::isValid(text.data(), text.size())) {
        RETURN_STATUS_ERROR(StatusCode::ERR_NOT_FOUND,
                            "RANGE prefix requires a scan");
      }
      RangeQueryParams range;
      range.lower = std::move(value);
      if (auto upper = utf8proc::Utf8Proc::findNextLegalUtf8(
              StringValue::Get(*range.lower))) {
        range.upper = Value::STRING(*upper);
        range.include_upper = false;
      }
      RETURN_STATUS_ERROR_IF_NOT_OK(collect(range));
      return matches;
    }
    const auto& first = predicates_.front();
    if (first.compare == ::common::EQ) {
      GS_AUTO(value, EvalBound(first, params));
      if (!RangeIndex::IsOrdered(value)) {
        return matches;
      }
      GS_AUTO(key, SafeCastValue(value));
      if (!key) {
        return matches;
      }
      SingleQueryParams point;
      point.values.push_back(std::move(*key));
      RETURN_STATUS_ERROR_IF_NOT_OK(collect(point));
      return matches;
    }

    if (first.compare == ::common::WITHIN) {
      GS_AUTO(value, EvalBound(first, params));
      if (value.IsNull()) {
        return matches;
      }
      const auto& items = value.type().id() == DataTypeId::kArray
                              ? ArrayValue::GetChildren(value)
                              : ListValue::GetChildren(value);
      SingleQueryParams point;
      for (const auto& item : items) {
        if (!RangeIndex::IsOrdered(item)) {
          continue;
        }
        GS_AUTO(key, SafeCastValue(item));
        if (key) {
          point.values.push_back(std::move(*key));
        }
      }
      RETURN_STATUS_ERROR_IF_NOT_OK(collect(point));
      return matches;
    }

    RangeQueryParams range;
    for (const auto& predicate : predicates_) {
      GS_AUTO(value, EvalBound(predicate, params));
      if (!RangeIndex::IsOrdered(value)) {
        return matches;
      }
      const auto compare = predicate.compare;
      const bool lower = (compare == ::common::GT || compare == ::common::GE) ==
                         predicate.property_on_left;
      const bool inclusive = compare == ::common::GE || compare == ::common::LE;
      GS_AUTO(key, SafeCastValue(value));
      if (!key) {
        const bool below_domain = (value.type().id() == DataTypeId::kInt32 &&
                                   value.GetValue<int32_t>() < 0) ||
                                  (value.type().id() == DataTypeId::kInt64 &&
                                   value.GetValue<int64_t>() < 0);
        if (lower != below_domain) {
          return matches;
        }
        continue;
      }
      auto& limit = lower ? range.lower : range.upper;
      auto& include = lower ? range.include_lower : range.include_upper;
      if (!limit || (lower ? *limit < *key : *key < *limit)) {
        limit = std::move(*key);
        include = inclusive;
      } else if (*key == *limit) {
        include = include && inclusive;
      }
    }
    RETURN_STATUS_ERROR_IF_NOT_OK(collect(range));
    return matches;
  }

  ScanParams params_;
  std::string index_name_;
  DataTypeId key_type_ = DataTypeId::kVarchar;
  PropertyIndexScan::IndexType index_type_;
  std::unique_ptr<ExprBase> pattern_;
  std::vector<IndexPredicate> predicates_;
  std::unique_ptr<ExprBase> pred_;
  std::optional<SpecialPredicateConfig> fallback_config_;
};

neug::result<OpBuildResultT> ScanOprBuilder::Build(
    const neug::Schema& schema, const ContextMeta& ctx_meta,
    const physical::PhysicalPlan& plan, int op_idx) {
  ContextMeta ret_meta;
  int alias = -1;
  if (plan.plan(op_idx).opr().scan().has_alias()) {
    alias = plan.plan(op_idx).opr().scan().alias().value();
  }
  ret_meta.set(alias, DataType::VERTEX);
  const auto& scan_opr = plan.plan(op_idx).opr().scan();
  if (scan_opr.scan_opt() != physical::Scan::VERTEX) {
    LOG(ERROR) << "Currently only support scan vertex";
    return std::make_pair(nullptr, ret_meta);
  }
  if (!scan_opr.has_params()) {
    LOG(ERROR) << "Scan operator should have params";
    return std::make_pair(nullptr, ret_meta);
  }

  ScanParams scan_params;
  scan_params.alias = scan_opr.has_alias() ? scan_opr.alias().value() : -1;

  for (const auto& table : scan_opr.params().tables()) {
    scan_params.tables.emplace_back(table.id());
  }

  if (const auto& index = scan_opr.property_index();
      !index.index_name().empty() && !index.predicates().empty()) {
    std::optional<SpecialPredicateConfig> fallback_config;
    SpecialPredicateConfig config;
    if (scan_opr.params().has_predicate() &&
        is_special_vertex_predicate(schema, scan_params.tables,
                                    scan_opr.params().predicate(), config)) {
      fallback_config = std::move(config);
    }
    auto pred = scan_opr.params().has_predicate()
                    ? parse_expression(scan_opr.params().predicate(), ctx_meta,
                                       VarType::kVertex)
                    : nullptr;
    return std::make_pair(std::make_unique<PropertyIndexScanOpr>(
                              schema, std::move(scan_params), index,
                              std::move(pred), std::move(fallback_config)),
                          ret_meta);
  }

  if (scan_opr.has_idx_predicate()) {
    if (!ScanUtils::check_idx_predicate(scan_opr)) {
      LOG(ERROR) << "Index predicate is not supported"
                 << scan_opr.DebugString();
      return std::make_pair(nullptr, ret_meta);
    }

    // without predicate
    std::unique_ptr<ExprBase> pred = nullptr;
    if (scan_opr.params().has_predicate()) {
      pred = parse_expression(scan_opr.params().predicate(), ctx_meta,
                              VarType::kVertex);
    }

    const algebra::IndexPredicate_Triplet& idxs =
        scan_opr.idx_predicate().or_predicates(0).predicates(0);
    return std::make_pair(std::make_unique<FilterOidsGPredOpr>(
                              scan_params, idxs, std::move(pred)),
                          ret_meta);

  } else {
    if (scan_opr.params().has_predicate()) {
      SpecialPredicateConfig config;
      if (is_special_vertex_predicate(schema, scan_params.tables,
                                      scan_opr.params().predicate(), config)) {
        return std::make_pair(
            std::make_unique<ScanWithSPredOpr>(scan_params, config), ret_meta);
      }
    }
    std::unique_ptr<ExprBase> pred = nullptr;
    if (scan_opr.params().has_predicate()) {
      pred = parse_expression(scan_opr.params().predicate(), ctx_meta,
                              VarType::kVertex);
    }
    return std::make_pair(
        std::make_unique<ScanWithGPredOpr>(scan_params, std::move(pred)),
        ret_meta);
  }
}

class DummySourceOpr : public IOperator {
 public:
  DummySourceOpr() {}

  neug::result<neug::execution::Context> Eval(
      IStorageInterface& graph_interface, const ParamsMap& params,
      neug::execution::Context&& ctx,
      neug::execution::OprTimer* timer) override {
    Context out;
    ContextChunk chunk;
    ValueColumnBuilder<int32_t> builder;
    builder.push_back_opt(0);
    chunk.set(-1, builder.finish());
    out.append_chunk(std::move(chunk));
    return out;
  }

  std::string get_operator_name() const override { return "DummySourceOpr"; }
};  // namespace ops

neug::result<OpBuildResultT> DummySourceOprBuilder::Build(
    const neug::Schema& schema, const ContextMeta& ctx_meta,
    const physical::PhysicalPlan& plan, int op_idx) {
  return std::make_pair(std::make_unique<DummySourceOpr>(), ctx_meta);
}
}  // namespace ops
}  // namespace execution
}  // namespace neug
