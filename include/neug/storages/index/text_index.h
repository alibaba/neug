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

#pragma once

#include "neug/storages/index/storage_index.h"
#include "neug/storages/index/tokenizer/ngram_tokenizer.h"

namespace neug {

namespace art {
class ArtTree;
}

class NEUG_API TextIndex final : public StorageIndex {
 public:
  static std::string type_name() { return "text_index"; }
  bool SupportsPattern(const std::string& pattern) const;

  Status Init(std::unique_ptr<IndexMeta> meta,
              std::unique_ptr<IndexIDAccessor> accessor) override;
  void Open(Checkpoint& ckp, const ModuleDescriptor& descriptor,
            MemoryLevel level) override;
  void Open(Checkpoint& ckp, const CheckpointManifest& manifest,
            const ModuleDescriptor& descriptor, MemoryLevel level) override;
  void Dump(Checkpoint& ckp, CheckpointManifest& manifest,
            const std::string& key) override;
  void Detach(Checkpoint& ckp, MemoryLevel level) override;
  std::unique_ptr<Module> Clone() const override;
  Status Rebind(const IndexBindContext& context) override;
  Status BulkBuild(const VertexSet& vertices) override;
  Status Upsert(vid_t vid, const IndexValue& new_value) override;

 protected:
  Status AppendImpl(index_id_t index_id, const IndexValues& values) override;
  result<std::vector<SearchCandidate>> SearchImpl(
      const IndexQueryParams& params) override;

 private:
  static constexpr size_t kDefaultNGramSize = 3;
  tokenizer::NGramTokenizer tokenizer_{kDefaultNGramSize};
  std::shared_ptr<art::ArtTree> tree_;
  const ColumnBase* column_ = nullptr;
};

}  // namespace neug
