#pragma once

#include "neug/storages/index/storage_index.h"

namespace neug {

namespace art {
class ArtTree;
}

struct SingleQueryParams final : IndexQueryParams {
  Value value;
};

struct PrefixQueryParams final : IndexQueryParams {
  Value prefix;
};

struct RangeQueryParams final : IndexQueryParams {
  std::optional<Value> lower;
  bool include_lower = true;
  std::optional<Value> upper;
  bool include_upper = true;
};

class NEUG_API RangeIndex final : public StorageIndex {
 public:
  static std::string type_name() { return "range_index"; }
  static bool SupportsType(DataTypeId type);
  static bool IsOrdered(const Value& value);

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

  // Exact candidate count for cost-model consumers. Supply vertex_set for
  // snapshot visibility, as for Search. Visits matching entries (including
  // tombstones), rather than providing a constant-time estimate.
  result<size_t> CandidateCount(const IndexQueryParams& params);

 protected:
  Status AppendImpl(index_id_t index_id, const IndexValues& values) override;
  result<std::vector<SearchCandidate>> SearchImpl(
      const IndexQueryParams& params) override;

 private:
  std::shared_ptr<art::ArtTree> tree_;
  const ColumnBase* column_ = nullptr;
};

}  // namespace neug
