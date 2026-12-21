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

#include "neug/storages/index/text_index.h"

#include <algorithm>
#include <charconv>
#include <iterator>
#include <string_view>
#include <unordered_set>

#include "neug/storages/checkpoint.h"
#include "neug/storages/checkpoint_manifest.h"
#include "neug/storages/graph/vertex_table.h"
#include "neug/storages/index/art_tree/art.h"
#include "neug/storages/index/index_query_params.h"
#include "neug/storages/index/tokenizer/ngram_tokenizer.h"
#include "neug/storages/module/module_factory.h"

namespace neug {

namespace {
constexpr char kTextAccessorRef[] = "accessor";

// No valid Unicode gram can collide with this posting. Including it in
// every lookup preserves byte-wise matches in malformed stored strings.
constexpr std::string_view kInvalidUtf8 = "\xff";

std::unordered_set<std::string_view> TextTerms(
    std::string_view text, const tokenizer::NGramTokenizer& tokenizer,
    bool pattern) {
  std::unordered_set<std::string_view> terms;
  const bool valid = tokenizer.Tokenize(
      text, [&](std::string_view term, size_t, size_t) { terms.insert(term); });
  // Only indexed values and equality keys can use a whole short term.
  // An empty pattern term set tells the caller to scan instead.
  if (terms.empty() && !pattern) {
    terms.insert(valid ? text : kInvalidUtf8);
  }
  return terms;
}
}  // namespace

Status TextIndex::Init(std::unique_ptr<IndexMeta> meta,
                       std::unique_ptr<IndexIDAccessor> accessor) {
  if (!meta || meta->schema.columns.size() != 1 ||
      meta->schema.columns.front().property_type.id() != DataTypeId::kVarchar) {
    return Status(StatusCode::ERR_INVALID_ARGUMENT,
                  "TEXT index requires one STRING property");
  }
  for (const auto& [key, value] : meta->options) {
    size_t number = 0;
    const auto [end, error] =
        std::from_chars(value.data(), value.data() + value.size(), number);
    const common::CaseInsensitiveStringEquality equal;
    if (error != std::errc{} || end != value.data() + value.size() ||
        !((equal(key, "ngram_size") && number > 0) ||
          (equal(key, "scan_threshold") && number < SIZE_MAX))) {
      return Status(StatusCode::ERR_INVALID_ARGUMENT,
                    "TEXT supports positive ngram_size and unsigned "
                    "scan_threshold below SIZE_MAX");
    }
  }
  return StorageIndex::Init(std::move(meta), std::move(accessor));
}

bool TextIndex::SupportsPattern(const std::string& pattern) const {
  return tokenizer_.HasToken(pattern);
}

void TextIndex::Open(Checkpoint& ckp, const ModuleDescriptor& descriptor,
                     MemoryLevel level) {
  Open(ckp, ckp.manifest(), descriptor, level);
}

void TextIndex::Open(Checkpoint& ckp, const CheckpointManifest& manifest,
                     const ModuleDescriptor& descriptor, MemoryLevel level) {
  StorageIndex::Open(ckp, descriptor, level);
  if (!meta_) {
    THROW_RUNTIME_ERROR("TEXT index metadata is missing");
  }
  const auto it = meta_->options.find("ngram_size");
  tokenizer_ = tokenizer::NGramTokenizer(
      it == meta_->options.end() ? kDefaultNGramSize : std::stoull(it->second));
  if (auto accessor_ref = descriptor.get_ref(kTextAccessorRef)) {
    const auto* accessor_descriptor = manifest.FindModule(*accessor_ref);
    if (!accessor_descriptor) {
      THROW_RUNTIME_ERROR("TEXT index ID accessor descriptor is missing");
    }
    index_id_accessor_ = std::make_unique<DefaultIndexIDAccessor>();
    index_id_accessor_->Open(ckp, *accessor_descriptor, level);
    tree_ = art::ArtTree::Load(descriptor, ckp, level);
  } else {
    if (!index_id_accessor_) {
      THROW_RUNTIME_ERROR("TEXT index ID accessor descriptor is missing");
    }
    index_id_accessor_->Open(ckp, ModuleDescriptor{}, level);
    tree_ = std::make_shared<art::ArtTree>(ckp, level);
  }
}

void TextIndex::Dump(Checkpoint& ckp, CheckpointManifest& manifest,
                     const std::string& key) {
  ModuleDescriptor descriptor;
  tree_->Save(ckp, descriptor);
  descriptor.module_type = type_name();
  descriptor.set("index_meta", meta_->ToJsonString());
  const auto accessor_key = "text_accessor_" + meta_->name;
  index_id_accessor_->Dump(ckp, manifest, accessor_key);
  manifest.FindMutableModule(accessor_key)->mark_as_referenced_module();
  descriptor.set_ref(kTextAccessorRef, accessor_key);
  manifest.SetModule(key, std::move(descriptor));
}

void TextIndex::Detach(Checkpoint& ckp, MemoryLevel level) {
  index_id_accessor_->Detach(ckp, level);
  tree_->Detach(ckp, level);
}

std::unique_ptr<Module> TextIndex::Clone() const {
  auto clone = std::make_unique<TextIndex>();
  clone->meta_ = std::make_unique<IndexMeta>(*meta_);
  clone->tokenizer_ = tokenizer_;
  clone->index_id_accessor_.reset(
      static_cast<IndexIDAccessor*>(index_id_accessor_->Clone().release()));
  clone->tree_ = tree_;
  clone->column_ = column_;
  return clone;
}

Status TextIndex::Rebind(const IndexBindContext& context) {
  if (context.columns.size() != 1 || !context.columns.front()) {
    return Status::InternalError("TEXT index requires one bound column");
  }
  column_ = context.columns.front();
  return Status::OK();
}

Status TextIndex::BulkBuild(const VertexSet& vertices) {
  for (auto vid : vertices) {
    auto value = column_->get_any(vid);
    if (!value.IsNull()) {
      auto status =
          AppendImpl(index_id_accessor_->UpsertVID(vid), IndexValues{value});
      if (!status.ok()) {
        return status;
      }
    }
  }
  return Status::OK();
}

Status TextIndex::Upsert(vid_t vid, const IndexValue& new_value) {
  if (new_value.column_id != 0) {
    return Status(StatusCode::ERR_INVALID_ARGUMENT,
                  "TEXT index column id is out of range");
  }
  const auto& value = new_value.value;
  if (value.IsNull()) {
    return Delete(vid);
  }
  if (value.type() != meta_->schema.columns.front().property_type) {
    return Status(StatusCode::ERR_INVALID_ARGUMENT,
                  "TEXT index value type mismatch");
  }
  return StorageIndex::Upsert(vid, IndexValues{value});
}

Status TextIndex::AppendImpl(index_id_t id, const IndexValues& values) {
  const auto& text = StringValue::Get(values.front());
  auto terms = TextTerms(text, tokenizer_, false);
  std::vector<Value> keys;
  keys.reserve(terms.size());
  for (auto term : terms) {
    keys.push_back(Value::STRING(std::string(term)));
  }
  std::vector<index_id_t> ids(keys.size(), id);
  if (tree_->Insert(keys, ids) != keys.size()) {
    return Status::InternalError("Failed to insert TEXT postings");
  }
  return Status::OK();
}

result<std::vector<SearchCandidate>> TextIndex::SearchImpl(
    const IndexQueryParams& params) {
  const auto* point = dynamic_cast<const SingleQueryParams*>(&params);
  const auto* pattern = dynamic_cast<const TextPatternParams*>(&params);
  if (!point && !pattern) {
    RETURN_STATUS_ERROR(StatusCode::ERR_INVALID_ARGUMENT,
                        "Unsupported TEXT index query parameters");
  }
  const auto option = meta_->options.find("scan_threshold");
  size_t remaining =
      option == meta_->options.end() ? 10000 : std::stoull(option->second);
  if (point) {
    remaining = std::min(remaining, point->budget);
  }
  const auto lookup = [&](std::string_view term) {
    auto key = Value::STRING(std::string(term));
    auto ids = tree_->Range(key, key, true, true, remaining);
    if (ids) {
      remaining -= ids->size();
    }
    return ids;
  };

  std::unordered_set<index_id_t> candidates;
  std::unordered_set<std::string_view> seen;
  const auto collect = [&](const Value& value) -> Status {
    if (value.IsNull()) {
      return Status::OK();
    }
    if (value.type().id() != DataTypeId::kVarchar) {
      return Status(StatusCode::ERR_NOT_FOUND, "TEXT requires a string");
    }
    const auto& text = StringValue::Get(value);
    if (!seen.insert(text).second) {
      return Status::OK();
    }
    auto terms = TextTerms(text, tokenizer_, pattern != nullptr);
    if (terms.empty()) {
      return Status(StatusCode::ERR_NOT_FOUND, "TEXT pattern requires a scan");
    }
    std::vector<index_id_t> matches;
    bool first = true;
    for (auto term : terms) {
      auto ids = lookup(term);
      if (!ids) {
        return Status(StatusCode::ERR_NOT_FOUND,
                      "TEXT scan_threshold exceeded");
      }
      if (first) {
        matches = std::move(*ids);
        first = false;
      } else {
        // ART point lookups return distinct IDs in ascending order.
        std::vector<index_id_t> common;
        std::set_intersection(matches.begin(), matches.end(), ids->begin(),
                              ids->end(), std::back_inserter(common));
        matches.swap(common);
      }
      if (matches.empty()) {
        break;
      }
    }
    candidates.insert(matches.begin(), matches.end());
    return Status::OK();
  };
  if (point) {
    for (const auto& value : point->values) {
      RETURN_STATUS_ERROR_IF_NOT_OK(collect(value));
    }
  } else {
    RETURN_STATUS_ERROR_IF_NOT_OK(collect(pattern->pattern));
  }
  if (!seen.empty()) {
    auto invalid = lookup(kInvalidUtf8);
    if (!invalid) {
      RETURN_STATUS_ERROR(StatusCode::ERR_NOT_FOUND,
                          "TEXT scan_threshold exceeded");
    }
    candidates.insert(invalid->begin(), invalid->end());
  }
  std::vector<SearchCandidate> result;
  for (auto id : candidates) {
    auto vid = index_id_accessor_->GetVIDByIndexID(id);
    if (vid != INVALID_VID &&
        (!params.vertex_set || params.vertex_set->valid(vid))) {
      result.push_back({id});
    }
  }
  return result;
}

NEUG_REGISTER_MODULE(TextIndex);

}  // namespace neug
