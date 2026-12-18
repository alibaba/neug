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

#include "neug/storages/index/range_index.h"

#include <algorithm>
#include <charconv>
#include <cmath>
#include <set>

#include "neug/storages/checkpoint.h"
#include "neug/storages/checkpoint_manifest.h"
#include "neug/storages/graph/vertex_table.h"
#include "neug/storages/index/art_tree/art.h"
#include "neug/storages/index/index_query_params.h"
#include "neug/storages/module/module_factory.h"

namespace neug {

namespace {
constexpr char kRangeAccessorRef[] = "accessor";
}

bool RangeIndex::SupportsType(DataTypeId type) {
  switch (type) {
#define RANGE_NUMERIC_CASE(type_id, cpp_type) case DataTypeId::type_id:
    FOR_EACH_NUMERIC_DATA_TYPE(RANGE_NUMERIC_CASE)
#undef RANGE_NUMERIC_CASE
  case DataTypeId::kVarchar:
  case DataTypeId::kDate:
  case DataTypeId::kTimestampMs:
    return true;
  default:
    return false;
  }
}

bool RangeIndex::IsOrdered(const Value& value) {
  if (value.IsNull()) {
    return false;
  }
  if (value.type().id() == DataTypeId::kFloat) {
    return !std::isnan(value.GetValue<float>());
  }
  if (value.type().id() == DataTypeId::kDouble) {
    return !std::isnan(value.GetValue<double>());
  }
  return true;
}

Status RangeIndex::Init(std::unique_ptr<IndexMeta> meta,
                        std::unique_ptr<IndexIDAccessor> accessor) {
  if (!meta || meta->schema.columns.size() != 1 ||
      !SupportsType(meta->schema.columns.front().property_type.id())) {
    return Status(
        StatusCode::ERR_INVALID_ARGUMENT,
        "RANGE index requires one numeric, STRING, DATE, or DATETIME property");
  }
  for (const auto& [key, value] : meta->options) {
    size_t threshold = 0;
    const auto [end, error] =
        std::from_chars(value.data(), value.data() + value.size(), threshold);
    if (meta->options.find("scan_threshold") == meta->options.end() ||
        meta->options.size() != 1 || error != std::errc{} ||
        end != value.data() + value.size() || threshold == SIZE_MAX) {
      return Status(StatusCode::ERR_INVALID_ARGUMENT,
                    "RANGE index only supports scan_threshold: an unsigned "
                    "row count smaller than SIZE_MAX");
    }
  }
  return StorageIndex::Init(std::move(meta), std::move(accessor));
}

void RangeIndex::Open(Checkpoint& ckp, const ModuleDescriptor& descriptor,
                      MemoryLevel level) {
  Open(ckp, ckp.manifest(), descriptor, level);
}

void RangeIndex::Open(Checkpoint& ckp, const CheckpointManifest& manifest,
                      const ModuleDescriptor& descriptor, MemoryLevel level) {
  StorageIndex::Open(ckp, descriptor, level);
  if (auto accessor_ref = descriptor.get_ref(kRangeAccessorRef)) {
    const auto* accessor_descriptor = manifest.FindModule(*accessor_ref);
    if (!accessor_descriptor) {
      THROW_RUNTIME_ERROR("RANGE index ID accessor descriptor is missing");
    }
    index_id_accessor_ = std::make_unique<DefaultIndexIDAccessor>();
    index_id_accessor_->Open(ckp, *accessor_descriptor, level);
    tree_ = art::ArtTree::Load(descriptor, ckp, level);
  } else {
    if (!index_id_accessor_) {
      THROW_RUNTIME_ERROR("RANGE index ID accessor descriptor is missing");
    }
    index_id_accessor_->Open(ckp, ModuleDescriptor{}, level);
    tree_ = std::make_shared<art::ArtTree>(ckp, level);
  }
}

void RangeIndex::Dump(Checkpoint& ckp, CheckpointManifest& manifest,
                      const std::string& key) {
  ModuleDescriptor descriptor;
  tree_->Save(ckp, descriptor);
  descriptor.module_type = type_name();
  descriptor.set("index_meta", meta_->ToJsonString());
  const auto accessor_key = "range_accessor_" + meta_->name;
  index_id_accessor_->Dump(ckp, manifest, accessor_key);
  manifest.FindMutableModule(accessor_key)->mark_as_referenced_module();
  descriptor.set_ref(kRangeAccessorRef, accessor_key);
  manifest.SetModule(key, std::move(descriptor));
}

void RangeIndex::Detach(Checkpoint& ckp, MemoryLevel level) {
  index_id_accessor_->Detach(ckp, level);
  tree_->Detach(ckp, level);
}

std::unique_ptr<Module> RangeIndex::Clone() const {
  auto clone = std::make_unique<RangeIndex>();
  clone->meta_ = std::make_unique<IndexMeta>(*meta_);
  clone->index_id_accessor_.reset(
      static_cast<IndexIDAccessor*>(index_id_accessor_->Clone().release()));
  clone->tree_ = tree_;
  clone->column_ = column_;
  return clone;
}

Status RangeIndex::Rebind(const IndexBindContext& context) {
  if (context.columns.size() != 1 || !context.columns.front()) {
    return Status::InternalError("RANGE index requires one bound column");
  }
  column_ = context.columns.front();
  return Status::OK();
}

Status RangeIndex::BulkBuild(const VertexSet& vertices) {
  std::vector<std::pair<Value, vid_t>> entries;
  for (auto vid : vertices) {
    auto value = column_->get_any(vid);
    if (IsOrdered(value)) {
      entries.emplace_back(std::move(value), vid);
    }
  }
  std::sort(
      entries.begin(), entries.end(),
      [](const auto& lhs, const auto& rhs) { return lhs.first < rhs.first; });
  std::vector<Value> values;
  std::vector<index_id_t> ids;
  values.reserve(entries.size());
  ids.reserve(entries.size());
  for (auto& [value, vid] : entries) {
    values.push_back(std::move(value));
    ids.push_back(index_id_accessor_->UpsertVID(vid));
  }
  if (tree_->Build(values, ids) != art::ARTConflictType::NO_CONFLICT) {
    return Status::InternalError("Failed to bulk build RANGE index");
  }
  return Status::OK();
}

Status RangeIndex::Upsert(vid_t vid, const IndexValue& new_value) {
  if (new_value.column_id != 0) {
    return Status(StatusCode::ERR_INVALID_ARGUMENT,
                  "RANGE index column id is out of range");
  }
  const auto& value = new_value.value;
  if (!IsOrdered(value)) {
    return Delete(vid);
  }
  if (value.type() != meta_->schema.columns.front().property_type) {
    return Status(StatusCode::ERR_INVALID_ARGUMENT,
                  "RANGE index value type mismatch");
  }
  auto index_id = index_id_accessor_->UpsertVID(vid);
  return AppendImpl(index_id, IndexValues{value});
}

Status RangeIndex::AppendImpl(index_id_t index_id, const IndexValues& values) {
  const auto& value = values.front();
  if (!IsOrdered(value)) {
    return Delete(index_id_accessor_->GetVIDByIndexID(index_id));
  }
  tree_->Insert(value, index_id);
  return Status::OK();
}

result<std::vector<SearchCandidate>> RangeIndex::SearchImpl(
    const IndexQueryParams& params) {
  const auto& type = meta_->schema.columns.front().property_type;
  const auto option = meta_->options.find("scan_threshold");
  const size_t threshold =
      option == meta_->options.end() ? 10000 : std::stoull(option->second);
  const auto* single = dynamic_cast<const SingleQueryParams*>(&params);
  const auto* range = dynamic_cast<const RangeQueryParams*>(&params);
  if (!single && !range) {
    RETURN_STATUS_ERROR(StatusCode::ERR_INVALID_ARGUMENT,
                        "Unsupported RANGE index query parameters");
  }
  size_t remaining =
      std::min(threshold, single ? single->budget : range->budget);
  std::vector<SearchCandidate> candidates;
  const auto collect = [&](const std::optional<Value>& lower,
                           const std::optional<Value>& upper,
                           bool include_lower, bool include_upper) -> Status {
    for (const auto* bound : {&lower, &upper}) {
      if (*bound && !IsOrdered(**bound)) {
        return Status::OK();
      }
      if (*bound && (**bound).type() != type) {
        return Status(StatusCode::ERR_INVALID_ARGUMENT,
                      "RANGE index bound type mismatch");
      }
    }
    // ART reports incomplete traversal explicitly; never use partial results.
    auto ids =
        tree_->Range(lower, upper, include_lower, include_upper, remaining);
    if (!ids) {
      return Status(StatusCode::ERR_NOT_FOUND,
                    "RANGE index scan_threshold exceeded");
    }
    // Consume the shared raw candidate budget before visibility filtering.
    remaining -= ids->size();
    for (auto id : *ids) {
      if (!params.vertex_set ||
          params.vertex_set->valid(index_id_accessor_->GetVIDByIndexID(id))) {
        candidates.push_back({id});
      }
    }
    return Status::OK();
  };
  if (single) {
    std::set<Value> seen;
    for (const auto& key : single->values) {
      if (!IsOrdered(key)) {
        continue;
      }
      if (key.type() != type) {
        RETURN_STATUS_ERROR(StatusCode::ERR_INVALID_ARGUMENT,
                            "RANGE index query value type mismatch");
      }
      if (seen.insert(key).second) {
        RETURN_STATUS_ERROR_IF_NOT_OK(collect(key, key, true, true));
      }
    }
  } else {
    RETURN_STATUS_ERROR_IF_NOT_OK(collect(range->lower, range->upper,
                                          range->include_lower,
                                          range->include_upper));
  }
  return candidates;
}

NEUG_REGISTER_MODULE(RangeIndex);

}  // namespace neug
