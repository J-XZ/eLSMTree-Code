#ifndef STORAGE_LEVELDB_DB_L0_BLOOM_H_
#define STORAGE_LEVELDB_DB_L0_BLOOM_H_

#include <array>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <set>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include "bloom.h"
#include "distributed_env_util/const_value.h"
#include "leveldb/comparator.h"
#include "leveldb/slice.h"

class L0BloomBitmapPb;
class L0BloomPb;

namespace leveldb {

inline constexpr size_t kMaxL0BloomSpans = 64;
inline constexpr size_t kMaxSingleL0BloomBytes = 512 * 1024;
inline constexpr size_t kMaxWireL0BloomBytesPerEdit = 1024 * 1024;

class L0BloomBitmap {
 public:
  L0BloomBitmap(const L0BloomBitmap&) = delete;
  L0BloomBitmap& operator=(const L0BloomBitmap&) = delete;
  ~L0BloomBitmap();

  static std::shared_ptr<const L0BloomBitmap> FromRawBloom(bloom* raw);
  static std::shared_ptr<const L0BloomBitmap> BuildFromKeys(
      const std::vector<std::string>& user_keys,
      double fpr = config::kL0BloomDefaultFpr);
  bool MayContain(const Slice& user_key) const;
  size_t WireBytesUpperBound() const;
  bool ToPb(L0BloomBitmapPb* pb, size_t* budget_remaining = nullptr) const;
  static std::shared_ptr<const L0BloomBitmap> FromPb(const L0BloomBitmapPb& pb);

 private:
  L0BloomBitmap() = default;

  mutable bloom filter_{};
};

struct L0BloomSpan {
  std::string min_user_key;
  std::string max_user_key;
  std::shared_ptr<const L0BloomBitmap> bitmap;
  uint64_t source_file_number = 0;
};

struct L0BloomHolder {
  using SourceBloomResolver =
      std::function<std::shared_ptr<const L0BloomHolder>(uint64_t)>;

  L0BloomHolder(const L0BloomHolder&) = delete;
  L0BloomHolder& operator=(const L0BloomHolder&) = delete;

  static std::shared_ptr<const L0BloomHolder> FromBitmap(
      std::shared_ptr<const L0BloomBitmap> bitmap);
  static std::shared_ptr<const L0BloomHolder> FromRawBloom(bloom* raw);
  static std::shared_ptr<const L0BloomHolder> FromKeys(
      const std::vector<std::string>& user_keys,
      double fpr = config::kL0BloomDefaultFpr);
  static std::shared_ptr<const L0BloomHolder> FromSpans(
      std::vector<L0BloomSpan> spans, const Comparator* user_cmp);

  void AppendLeafSpansForRange(const Slice& min_uk, const Slice& max_uk,
                               uint64_t fallback_source_file_number,
                               const Comparator* user_cmp,
                               std::vector<L0BloomSpan>* out) const;
  bool MayContain(const Slice& user_key, const Comparator* user_cmp) const;
  bool ToPb(L0BloomPb* pb, size_t* budget_remaining = nullptr) const;
  static std::shared_ptr<const L0BloomHolder> FromPb(
      const L0BloomPb& pb, const Comparator* user_cmp,
      const SourceBloomResolver& resolver = nullptr);

 private:
  L0BloomHolder() = default;

  std::shared_ptr<const L0BloomBitmap> whole_bitmap_;
  std::vector<L0BloomSpan> spans_;
  std::vector<size_t> prefix_max_span_;
};

struct L0OutputBlockBloomInput {
  Slice min_user_key;
  Slice max_user_key;
  uint64_t source_file_number = 0;
  std::shared_ptr<const L0BloomHolder> source_bloom;
  std::shared_ptr<const L0BloomBitmap> rewritten_bloom;
};

std::shared_ptr<const L0BloomHolder> BuildL0OutputBloom(
    const std::vector<L0OutputBlockBloomInput>& blocks,
    const Comparator* user_cmp);

class L0BloomRegistry {
 public:
  void Put(uint64_t file_number, std::shared_ptr<const L0BloomHolder> holder);
  std::shared_ptr<const L0BloomHolder> Get(uint64_t file_number) const;
  void EraseBatch(const std::set<uint64_t>& file_numbers);
  void PruneToLive(const std::unordered_set<uint64_t>& live_l0_files);

 private:
  struct Shard {
    mutable std::mutex mu;
    std::unordered_map<uint64_t, std::shared_ptr<const L0BloomHolder>> map;
  };

  std::array<Shard, 64> shards_;
};

}  // namespace leveldb

#endif
