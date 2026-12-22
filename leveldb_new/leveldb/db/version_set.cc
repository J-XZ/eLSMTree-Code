// Copyright (c) 2011 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.

#include "db/version_set.h"

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <cmath>

#include "db/compaction_schedule.h"
#include "db/compaction_reservation.h"
#include "db/db_impl.h"
#include "db/dbformat.h"
#include <cassert>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <gsl/util>

#include "db/filename.h"
#include "db/log_reader.h"
#include "db/log_writer.h"
#include "db/memtable.h"
#include "db/table_cache.h"
#include "leveldb/cache.h"
#include "leveldb/env.h"
#include "leveldb/iterator.h"
#include "leveldb/options.h"
#include "leveldb/table_builder.h"
#include "table/merger.h"
#include "table/two_level_iterator.h"
#include "bloom.h"
#include "distributed_env_util/const_value.h"
#include "distributed_env_util/rpc_setup.h"
#include "thread_safe_printx.h"
#include "xzxz.pb.h"
#include "xzxz_grpc_client.h"
#include "util/coding.h"
#include "util/logging.h"
#include <mutex>
#include <sstream>
#include <string>
#include <tuple>
#include <unordered_map>
#include <unordered_set>
#include <vector>

std::atomic<bool> not_compact_mode{false};

namespace leveldb {

Status DecodeIndexEntryDataBlockOffsets(Slice value, uint64_t pool_block_limit,
                                        std::vector<uint64_t>* offsets) {
  uint32_t block_count;
  const Slice count_encoding = value;
  if (!GetVarint32(&value, &block_count) || block_count == 0 ||
      block_count > value.size() / 2 ||
      (count_encoding.size() - value.size() == 5 &&
       static_cast<uint8_t>(count_encoding[4]) > 15)) {
    return Status::Corruption("invalid data block count in SST index");
  }
  for (uint32_t i = 0; i < block_count; ++i) {
    uint64_t offset;
    const Slice offset_encoding = value;
    if (!GetVarint64(&value, &offset) ||
        (offset_encoding.size() - value.size() == 10 &&
         static_cast<uint8_t>(offset_encoding[9]) > 1) ||
        (pool_block_limit > 0 && offset >= pool_block_limit)) {
      return Status::Corruption("invalid data block offset in SST index");
    }
    uint32_t size;
    const Slice size_encoding = value;
    if (!GetVarint32(&value, &size) || size == 0 ||
        size > spdk_env::kBytesPreDataBlock ||
        (size_encoding.size() - value.size() == 5 &&
         static_cast<uint8_t>(size_encoding[4]) > 15)) {
      return Status::Corruption("invalid data block size in SST index");
    }
    offsets->push_back(offset);
  }
  if (!value.empty()) {
    const Slice key_encoding = value;
    Slice min_key;
    if (!GetLengthPrefixedSlice(&value, &min_key) || !value.empty() ||
        (key_encoding.size() - min_key.size() == 5 &&
         static_cast<uint8_t>(key_encoding[4]) > 15)) {
      return Status::Corruption("invalid minimum key in SST index");
    }
  }
  return Status::OK();
}

Status CollectFileDataBlockOffsets(TableCache* table_cache,
                                   uint64_t file_number, uint64_t file_size,
                                   int storage_slot, uint64_t pool_block_limit,
                                   std::vector<uint64_t>* offsets,
                                   uint64_t* resolved_file_size) {
  Status s;
  std::unique_ptr<Iterator> index(table_cache->NewIndexBlockIterator(
      file_number, file_size, &s, storage_slot, resolved_file_size));
  if (!s.ok()) return s;
  if (!index) return Status::Corruption("missing SST index iterator");
  for (index->SeekToFirst(); index->Valid(); index->Next()) {
    s = DecodeIndexEntryDataBlockOffsets(index->value(), pool_block_limit,
                                         offsets);
    if (!s.ok()) return s;
  }
  return index->status();
}

static void MergeSourceTableCompletion(SourceTableCompletion* dst,
                                       const SourceTableCompletion& src) {
  dst->source_acked = dst->source_acked || src.source_acked;
  dst->required_holders.insert(src.required_holders.begin(),
                               src.required_holders.end());
  dst->retired_holders.insert(src.retired_holders.begin(),
                              src.retired_holders.end());
  for (const auto& [slot, state] : src.slot_obligations) {
    auto& current = dst->slot_obligations[slot];
    current = std::max(current, state);
  }
}

static void ApplySourceTableCompletions(
    const VersionEdit& edit,
    std::map<SourceTableKey, SourceTableCompletion>* completions) {
  for (const auto& [key, completion] : edit.SourceTableCompletions()) {
    auto [it, inserted] = completions->try_emplace(key, completion);
    if (!inserted) MergeSourceTableCompletion(&it->second, completion);
  }
  for (const auto& key : edit.PrunedSourceTableCompletions()) {
    completions->erase(key);
  }
}

inline std::string GetCurrentTimeString() {
  using namespace std::chrono;
  auto now = system_clock::now();
  auto ms = duration_cast<milliseconds>(now.time_since_epoch()) % 1000;

  std::time_t t = system_clock::to_time_t(now);
  std::tm tm;
  localtime_r(&t, &tm);

  std::ostringstream oss;
  oss << std::put_time(&tm, "%Y-%m-%d %H:%M:%S");
  oss << '.' << std::setw(3) << std::setfill('0') << ms.count();
  return oss.str();
}

void TableCacheUnrefEntry(void* arg1, void* arg2) {
  Cache* cache = reinterpret_cast<Cache*>(arg1);
  Cache::Handle* h = reinterpret_cast<Cache::Handle*>(arg2);
  cache->Release(h);
}

using std::string;

static size_t TargetFileSize(const Options* options) {
  return options->max_file_size;
}

// Maximum bytes of overlaps in grandparent (i.e., level+2) before we
// stop building a single file in a level->level+1 compaction.
static int64_t MaxGrandParentOverlapBytes(const Options* options) {
  return 10 * TargetFileSize(options);
}

// Maximum number of bytes in all compacted files.  We avoid expanding
// the lower level file set of a compaction if it would make the
// total compaction cover more than this many bytes.
static int64_t ExpandedCompactionByteSizeLimit(const Options* options) {
  return 25 * TargetFileSize(options);
}

static double MaxBytesForLevel(const Options* options, int level) {
  // SST index bytes only; data-block size is not recorded in file_size.
  (void)options;
  return static_cast<double>(LevelMaxBytes(level));
}

static uint64_t MaxFileSizeForLevel(const Options* options, int level) {
  // We could vary per level to reduce number of files?
  return TargetFileSize(options);
}

static int64_t TotalFileSize(const std::vector<FileMetaData*>& files) {
  int64_t sum = 0;
  for (auto* file : files) {
    sum += static_cast<int64_t>(file->file_size);
  }
  return sum;
}

Version::~Version() {
  assert(refs_ == 0);
  if (prev_ != this) {
    prev_->next_ = next_;
    next_->prev_ = prev_;
    if (vset_->on_version_destroyed_) vset_->on_version_destroyed_();
  }

  // Drop references to files
  for (auto& file : files_) {
    for (auto* f : file) {
      assert(f->refs > 0);
      f->refs--;
      if (f->refs <= 0) {
        delete f;
      }
    }
  }
}

int FindFile(const InternalKeyComparator& icmp,
             const std::vector<FileMetaData*>& files, const Slice& key) {
  uint32_t left = 0;
  uint32_t right = files.size();
  while (left < right) {
    uint32_t mid = (left + right) / 2;
    const FileMetaData* f = files[mid];
    if (!f->largest.Usable()) {
      right = mid;
      continue;
    }
    if (icmp.InternalKeyComparator::Compare(f->largest.Encode(), key) < 0) {
      // Key at "mid.largest" is < "target".  Therefore all
      // files at or before "mid" are uninteresting.
      left = mid + 1;
    } else {
      // Key at "mid.largest" is >= "target".  Therefore all files
      // after "mid" are uninteresting.
      right = mid;
    }
  }
  return right;
}

static bool AfterFile(const Comparator* ucmp, const Slice* user_key,
                      const FileMetaData* f) {
  // null user_key occurs before all keys and is therefore never after *f
  if (user_key == nullptr || !FileMetaDataKeysValid(f)) {
    return false;
  }
  return ucmp->Compare(*user_key, f->largest.user_key()) > 0;
}

static bool BeforeFile(const Comparator* ucmp, const Slice* user_key,
                       const FileMetaData* f) {
  // null user_key occurs after all keys and is therefore never before *f
  if (user_key == nullptr || !FileMetaDataKeysValid(f)) {
    return false;
  }
  return ucmp->Compare(*user_key, f->smallest.user_key()) < 0;
}

bool SomeFileOverlapsRange(const InternalKeyComparator& icmp,
                           bool disjoint_sorted_files,
                           const std::vector<FileMetaData*>& files,
                           const Slice* smallest_user_key,
                           const Slice* largest_user_key) {
  const Comparator* ucmp = icmp.user_comparator();
  if (!disjoint_sorted_files) {
    // Need to check against all files
    for (size_t i = 0; i < files.size(); i++) {
      const FileMetaData* f = files[i];
      if (!FileMetaDataKeysValid(f)) {
        continue;
      }
      if (AfterFile(ucmp, smallest_user_key, f) ||
          BeforeFile(ucmp, largest_user_key, f)) {
        // No overlap
      } else {
        return true;  // Overlap
      }
    }
    return false;
  }

  // Binary search over file list
  uint32_t index = 0;
  if (smallest_user_key != nullptr) {
    // Find the earliest possible internal key for smallest_user_key
    InternalKey small_key(*smallest_user_key, kMaxSequenceNumber,
                          kValueTypeForSeek);
    index = FindFile(icmp, files, small_key.Encode());
  }

  if (index >= files.size()) {
    // beginning of range is after all files, so no overlap.
    return false;
  }
  if (!FileMetaDataKeysValid(files[index])) {
    return false;
  }

  return !BeforeFile(ucmp, largest_user_key, files[index]);
}

// An internal iterator.  For a given version/level pair, yields
// information about the files in the level.  For a given entry, key()
// is the largest key that occurs in the file, and value() is an
// 16-byte value containing the file number and file size, both
// encoded using EncodeFixed64.
class Version::LevelFileNumIterator : public Iterator {
 public:
  LevelFileNumIterator(const InternalKeyComparator& icmp,
                       const std::vector<FileMetaData*>* flist)
      : icmp_(icmp), flist_(flist), index_(flist->size()) {  // Marks as invalid
  }
  bool Valid() const override { return index_ < flist_->size(); }
  void Seek(const Slice& target) override {
    index_ = FindFile(icmp_, *flist_, target);
  }
  void SeekToFirst() override { index_ = 0; }
  void SeekToLast() override {
    index_ = flist_->empty() ? 0 : flist_->size() - 1;
  }
  void Next() override {
    assert(Valid());
    index_++;
  }
  void Prev() override {
    assert(Valid());
    if (index_ == 0) {
      index_ = flist_->size();  // Marks as invalid
    } else {
      index_--;
    }
  }
  Slice key() const override {
    assert(Valid());
    return (*flist_)[index_]->largest.Encode();
  }
  Slice value() override {
    assert(Valid());
    EncodeFixed64(value_buf_, (*flist_)[index_]->number);
    EncodeFixed64(value_buf_ + 8, (*flist_)[index_]->file_size);
    return Slice(value_buf_, sizeof(value_buf_));
  }
  Status status() const override { return Status::OK(); }

 private:
  const InternalKeyComparator icmp_;
  const std::vector<FileMetaData*>* const flist_;
  uint32_t index_;

  // Backing store for value().  Holds the file number and size.
  mutable char value_buf_[16];
};

static Iterator* GetFileIterator(void* arg, const ReadOptions& options,
                                 const Slice& file_value) {
  TableCache* cache = reinterpret_cast<TableCache*>(arg);
  if (file_value.size() != 16) {
    return NewErrorIterator(
        Status::Corruption("FileReader invoked with unexpected value"));
  } else {
    return cache->NewIterator(options, DecodeFixed64(file_value.data()),
                              DecodeFixed64(file_value.data() + 8));
  }
}

Iterator* Version::NewConcatenatingIterator(
    const ReadOptions& options, const std::vector<FileMetaData*>& files,
    const InternalKeyComparator& comparator) const {
  return NewTwoLevelIterator(new LevelFileNumIterator(comparator, &files),
                             &GetFileIterator, vset_->table_cache_, options,
                             vset_->owner_, vset_->spdk_env_, -1, &comparator);
}

void Version::AddIterators(const ReadOptions& options,
                           std::vector<Iterator*>* iters,
                           const InternalKeyComparator* comparator) {
  if (!comparator) comparator = &vset_->icmp_;
  for (const L0Run& run : l0_runs_) {
    if (run.files.size() == 1) {
      const auto* file = run.files.front();
      iters->push_back(vset_->table_cache_->NewIterator(
          options, file->number, file->file_size, nullptr, vset_->spdk_env_));
    } else {
      iters->push_back(
          NewConcatenatingIterator(options, run.files, *comparator));
    }
  }

  // For levels > 0, we can use a concatenating iterator that sequentially
  // walks through the non-overlapping files in the level, opening them
  // lazily.
  for (int level = 1; level < config::kNumLevels; level++) {
    if (!files_[level].empty()) {
      iters->push_back(
          NewConcatenatingIterator(options, files_[level], *comparator));
    }
  }
}

// Callback from TableCache::Get()
namespace {
enum SaverState {
  kNotFound,
  kFound,
  kDeleted,
  kCorrupt,
};
struct ExactSaver {
  SaverState state;
  const Comparator* ucmp;
  Slice user_key;
  std::optional<Version::GetMatch>* best;
  std::string* best_value;
};
}  // namespace
static void SaveExactValue(void* arg, const Slice& ikey, const Slice& value) {
  ExactSaver* saver = reinterpret_cast<ExactSaver*>(arg);
  ParsedInternalKey parsed_key;
  if (!ParseInternalKey(ikey, &parsed_key)) {
    saver->state = kCorrupt;
  } else if (saver->ucmp->Compare(parsed_key.user_key, saver->user_key) == 0) {
    saver->state = parsed_key.type == kTypeValue ? kFound : kDeleted;
    const Version::GetMatch candidate{parsed_key.sequence, parsed_key.type};
    if (!saver->best->has_value() ||
        candidate.sequence > saver->best->value().sequence ||
        (candidate.sequence == saver->best->value().sequence &&
         candidate.type > saver->best->value().type)) {
      *saver->best = candidate;
      if (saver->state == kFound) {
        saver->best_value->assign(value.data(), value.size());
      } else {
        saver->best_value->clear();
      }
    }
  }
}

bool Version::MayContainKey(const Slice& user_key, FileMetaData* file) const {
  auto holder =
      std::atomic_load_explicit(&file->bloom_for_L0, std::memory_order_acquire);
  if (!holder) {
    holder = vset_->LookupL0Bloom(file->number);
    if (holder) {
      std::atomic_store_explicit(&file->bloom_for_L0, holder,
                                 std::memory_order_release);
    }
  }
  return !holder ||
         holder->MayContain(user_key, vset_->icmp_.user_comparator());
}

void Version::ForEachOverlapping(Slice user_key, Slice internal_key, void* arg,
                                 bool (*func)(void*, int, FileMetaData*,
                                              bool)) {
  const Comparator* ucmp = vset_->icmp_.user_comparator();

  for (const L0Run& run : l0_runs_) {
    FileMetaData* file;
    if (run.files.size() == 1) {
      file = run.files.front();
      if (ucmp->Compare(user_key, file->smallest.user_key()) < 0 ||
          ucmp->Compare(user_key, file->largest.user_key()) > 0) {
        continue;
      }
    } else {
      const size_t index = FindFile(vset_->icmp_, run.files, internal_key);
      if (index == run.files.size()) continue;
      file = run.files[index];
      if (ucmp->Compare(user_key, file->smallest.user_key()) < 0) continue;
    }
    if (!(*func)(arg, 0, file, true)) return;
  }

  // Search other levels.
  for (int level = 1; level < config::kNumLevels; level++) {
    size_t num_files = files_[level].size();
    if (num_files == 0) continue;

    // Binary search to find earliest index whose largest key >= internal_key.
    uint32_t index = FindFile(vset_->icmp_, files_[level], internal_key);
    if (index < num_files) {
      FileMetaData* f = files_[level][index];
      if (!FileMetaDataKeysValid(f)) {
        continue;
      }
      if (ucmp->Compare(user_key, f->smallest.user_key()) < 0) {
        // All of "f" is past any data for user_key
      } else {
        if (!(*func)(arg, level, f, false)) {
          return;
        }
      }
    }
  }
}

thread_local thread_safe_print::ThreadLocalLogBuilder tb{""};

Status Version::Get(const ReadOptions& options, const LookupKey& key,
                    std::string* value) {
  std::optional<GetMatch> match;
  std::string candidate;
  const Status status = GetLatest(options, key, &candidate, &match);
  if (!status.ok()) return status;
  if (!match || match->type == kTypeDeletion) return Status::NotFound(Slice());
  *value = std::move(candidate);
  return Status::OK();
}

Status Version::GetLatest(const ReadOptions& options, const LookupKey& key,
                          std::string* value, std::optional<GetMatch>* match) {
  if (match == nullptr) {
    return Status::InvalidArgument("GetLatest requires a match output");
  }
  match->reset();

  struct State {
    ExactSaver saver;
    const ReadOptions* options;
    Slice internal_key;
    VersionSet* vset;
    const Version* version;
    Status status;
    std::optional<GetMatch> best;
    std::string best_value;

    static bool Match(void* arg, int level, FileMetaData* file, bool is_l0) {
      State* state = reinterpret_cast<State*>(arg);
      if (!is_l0 && state->best.has_value()) {
        return false;
      }
      if (is_l0 &&
          !state->version->MayContainKey(state->saver.user_key, file)) {
        return true;
      }

      state->saver.state = kNotFound;
      state->status = state->vset->table_cache_->Get(
          *state->options, file->number, file->file_size, state->internal_key,
          &state->saver, SaveExactValue);
#ifdef GET_DETAIL_LEVEL_HIT_STAT
      s_debug << level << " ";
#endif
      if (!state->status.ok()) return false;

      if (state->saver.state == kCorrupt) {
        state->status =
            Status::Corruption("corrupted key for ", state->saver.user_key);
        return false;
      }
      return is_l0 || !state->best.has_value();
    }
  };

  State state{};
  state.saver.state = kNotFound;
  state.saver.ucmp = vset_->icmp_.user_comparator();
  state.saver.user_key = key.user_key();
  state.saver.best = &state.best;
  state.saver.best_value = &state.best_value;
  state.options = &options;
  state.internal_key = key.internal_key();
  state.vset = vset_;
  state.version = this;

  ForEachOverlapping(state.saver.user_key, state.internal_key, &state,
                     &State::Match);
  if (!state.status.ok()) return state.status;
  *match = state.best;
  *value = std::move(state.best_value);
  return Status::OK();
}

void Version::Ref() { ++refs_; }

void Version::Unref() {
  assert(this != &vset_->dummy_versions_);
  assert(refs_ >= 1);
  --refs_;
  if (refs_ == 0) {
    // Scheme A: steal the handle and enqueue a mutex-free RPC. Calling
    // ReleaseRemoteVersion here would gRPC while AppendVersion/Get hold
    // mutex_, and main may be waiting on this node's report handler.
    RpcObjectHandle pin = remote_version;
    remote_version = RpcObjectHandle{};
    DBImpl* const owner = vset_->owner_;
    delete this;
    if (!pin.empty() && owner != nullptr) {
      owner->EnqueueRemotePinRelease(pin);
    }
  }
}

bool Version::OverlapInLevel(int level, const Slice* smallest_user_key,
                             const Slice* largest_user_key) {
  return SomeFileOverlapsRange(vset_->icmp_, (level > 0), files_[level],
                               smallest_user_key, largest_user_key);
}

int Version::PickLevelForMemTableOutput(const Slice& smallest_user_key,
                                        const Slice& largest_user_key) {
  int level = 0;
  if (!OverlapInLevel(0, &smallest_user_key, &largest_user_key)) {
    // Push to next level if there is no overlap in next level,
    // and the #bytes overlapping in the level after that are limited.
    InternalKey start(smallest_user_key, kMaxSequenceNumber, kValueTypeForSeek);
    InternalKey limit(largest_user_key, 0, static_cast<ValueType>(0));
    std::vector<FileMetaData*> overlaps;
    while (level < config::kMaxMemCompactLevel) {
      if (OverlapInLevel(level + 1, &smallest_user_key, &largest_user_key)) {
        break;
      }
      if (level + 2 < config::kNumLevels) {
        // Check that file does not overlap too many grandparent bytes.
        GetOverlappingInputs(level + 2, &start, &limit, &overlaps);
        const int64_t sum = TotalFileSize(overlaps);
        if (sum > MaxGrandParentOverlapBytes(vset_->options_)) {
          break;
        }
      }
      level++;
    }
  }
  return level;
}

// Store in "*inputs" all files in "level" that overlap [begin,end]
void Version::GetOverlappingInputs(int level, const InternalKey* begin,
                                   const InternalKey* end,
                                   std::vector<FileMetaData*>* inputs) {
  assert(level >= 0);
  assert(level < config::kNumLevels);
  inputs->clear();
  Slice user_begin, user_end;
  if (begin != nullptr) {
    user_begin = begin->user_key();
  }
  if (end != nullptr) {
    user_end = end->user_key();
  }
  const Comparator* user_cmp = vset_->icmp_.user_comparator();
  for (size_t i = 0; i < files_[level].size();) {
    FileMetaData* f = files_[level][i++];
    if (!FileMetaDataKeysValid(f)) {
      continue;
    }
    const Slice file_start = f->smallest.user_key();
    const Slice file_limit = f->largest.user_key();
    if (begin != nullptr && user_cmp->Compare(file_limit, user_begin) < 0) {
      // "f" is completely before specified range; skip it
    } else if (end != nullptr && user_cmp->Compare(file_start, user_end) > 0) {
      // "f" is completely after specified range; skip it
    } else {
      inputs->push_back(f);
      if (level == 0) {
        // Level-0 files may overlap each other.  So check if the newly
        // added file has expanded the range.  If so, restart search.
        if (begin != nullptr && user_cmp->Compare(file_start, user_begin) < 0) {
          user_begin = file_start;
          inputs->clear();
          i = 0;
        } else if (end != nullptr &&
                   user_cmp->Compare(file_limit, user_end) > 0) {
          user_end = file_limit;
          inputs->clear();
          i = 0;
        }
      }
    }
  }
}

std::string Version::DebugString() const {
  std::string r;
  for (int level = 0; level < config::kNumLevels; level++) {
    r.append("level" + std::to_string(level) + ": ");
    const std::vector<FileMetaData*>& files = files_[level];
    r.append(std::to_string(files.size()) + "\n");
  }
  return r;
}

// A helper class so we can efficiently apply a whole sequence
// of edits to a particular state without creating intermediate
// Versions that contain full copies of the intermediate state.
namespace {

std::vector<L0Run> BuildL0Runs(const InternalKeyComparator& icmp,
                               const std::vector<FileMetaData*>& files) {
  std::unordered_map<uint64_t, std::vector<FileMetaData*>> groups;
  for (FileMetaData* file : files) {
    if (FileMetaDataKeysValid(file)) {
      groups[file->EffectiveL0RunId()].push_back(file);
    }
  }

  std::vector<L0Run> runs;
  runs.reserve(groups.size());
  for (auto& [id, group] : groups) {
    std::sort(group.begin(), group.end(), [&](const auto* a, const auto* b) {
      const int cmp = icmp.Compare(a->smallest, b->smallest);
      return cmp != 0 ? cmp < 0 : a->number < b->number;
    });
    for (size_t i = 0; i < group.size(); ++i) {
      FileMetaData* file = group[i];
      if (i == 0 || icmp.Compare(runs.back().files.back()->largest,
                                 file->smallest) >= 0) {
        runs.push_back({id,
                        file->l0_tier,
                        file->EffectiveL0OrderMin(),
                        file->EffectiveL0OrderMax(),
                        {file}});
        continue;
      }
      L0Run& run = runs.back();
      run.files.push_back(file);
      run.tier = std::max(run.tier, file->l0_tier);
      run.order_min = std::min(run.order_min, file->EffectiveL0OrderMin());
      run.order_max = std::max(run.order_max, file->EffectiveL0OrderMax());
    }
  }
  return runs;
}

}  // namespace

class VersionSet::Builder {
 private:
  // Helper to sort by v->files_[file_number].smallest
  struct BySmallestKey {
    const InternalKeyComparator* internal_comparator;

    bool operator()(FileMetaData* f1, FileMetaData* f2) const {
      int r = internal_comparator->Compare(f1->smallest, f2->smallest);
      if (r != 0) {
        return (r < 0);
      } else {
        // Break ties by file number
        return (f1->number < f2->number);
      }
    }
  };

  using FileSet = std::set<FileMetaData*, BySmallestKey>;

  struct LevelState {
    std::set<uint64_t> deleted_files;
    FileSet* added_files;
  };

  VersionSet* vset_;
  Version* base_;
  LevelState levels_[config::kNumLevels];

 public:
  // Initialize a builder with the files from *base and other info from *vset
  Builder(VersionSet* vset, Version* base) : vset_(vset), base_(base) {
    base_->Ref();
    BySmallestKey cmp;
    cmp.internal_comparator = &vset_->icmp_;
    for (auto& level : levels_) {
      level.added_files = new FileSet(cmp);
    }
  }

  ~Builder() {
    for (auto& level : levels_) {
      const FileSet* added = level.added_files;
      std::vector<FileMetaData*> to_unref;
      to_unref.reserve(added->size());
      for (auto* it : *added) {
        to_unref.push_back(it);
      }
      delete added;
      for (auto* f : to_unref) {
        f->refs--;
        if (f->refs <= 0) {
          delete f;
        }
      }
    }
    base_->Unref();
  }

  // Apply all of the edits in *edit to the current state.
  void Apply(const VersionEdit* edit, uint64_t* next_l0_order) {
    // Delete files
    for (const auto& deleted_file_set_kvp : edit->deleted_files_) {
      const int level = deleted_file_set_kvp.first;
      const uint64_t number = deleted_file_set_kvp.second;
      levels_[level].deleted_files.insert(number);
    }

    // Add new files
    for (const auto& new_file : edit->new_files_) {
      const int level = new_file.first;
      auto* f = new FileMetaData(new_file.second);
      if (level == 0 && f->EffectiveL0OrderMax() >= *next_l0_order) {
        *next_l0_order = f->EffectiveL0OrderMax() + 1;
      }

      f->refs = 1;

      // We arrange to automatically compact this file after
      // a certain number of seeks.  Let's assume:
      //   (1) One seek costs 10ms
      //   (2) Writing or reading 1MB costs 10ms (100MB/s)
      //   (3) A compaction of 1MB does 25MB of IO:
      //         1MB read from this level
      //         10-12MB read from next level (boundaries may be misaligned)
      //         10-12MB written to next level
      // This implies that 25 seeks cost the same as the compaction
      // of 1MB of data.  I.e., one seek costs approximately the
      // same as the compaction of 40KB of data.  We are a little
      // conservative and allow approximately one seek for every 16KB
      // of data before triggering a compaction.
      f->allowed_seeks = static_cast<int>((f->file_size / 16384U));

      if (f->allowed_seeks < 100) f->allowed_seeks = 100;

      levels_[level].deleted_files.erase(f->number);
      levels_[level].added_files->insert(f);
    }
  }

  // Save the current state in *v.
  void SaveTo(Version* v) {
    BySmallestKey cmp;
    cmp.internal_comparator = &vset_->icmp_;
    for (int level = 0; level < config::kNumLevels; level++) {
      // Merge the set of added files with the set of pre-existing files.
      // Drop any deleted files.  Store the result in *v.
      const std::vector<FileMetaData*>& base_files = base_->files_[level];
      std::vector<FileMetaData*>::const_iterator base_iter = base_files.begin();
      std::vector<FileMetaData*>::const_iterator base_end = base_files.end();
      const FileSet* added_files = levels_[level].added_files;
      v->files_[level].reserve(base_files.size() + added_files->size());
      for (const auto& added_file : *added_files) {
        // Add all smaller files listed in base_
        for (std::vector<FileMetaData*>::const_iterator bpos =
                 std::upper_bound(base_iter, base_end, added_file, cmp);
             base_iter != bpos; ++base_iter) {
          MaybeAddFile(v, level, *base_iter);
        }

        if (level == 0 && !added_file->bloom_for_L0) {
          added_file->bloom_for_L0 = vset_->LookupL0Bloom(added_file->number);
        }
        MaybeAddFile(v, level, added_file);
      }

      // Add remaining base files
      for (; base_iter != base_end; ++base_iter) {
        MaybeAddFile(v, level, *base_iter);
      }

#ifndef NDEBUG
      // Make sure there is no overlap in levels > 0
      if (level > 0) {
        for (uint32_t i = 1; i < v->files_[level].size(); i++) {
          const InternalKey& prev_end = v->files_[level][i - 1]->largest;
          const InternalKey& this_begin = v->files_[level][i]->smallest;
          if (vset_->icmp_.Compare(prev_end, this_begin) >= 0) {
            std::fprintf(stderr, "overlapping ranges in same level %s vs. %s\n",
                         prev_end.DebugString().c_str(),
                         this_begin.DebugString().c_str());
            std::abort();
          }
        }
      }
#endif
    }
    v->l0_runs_ = BuildL0Runs(vset_->icmp_, v->files_[0]);
    std::stable_sort(v->l0_runs_.begin(), v->l0_runs_.end(),
                     [](const L0Run& a, const L0Run& b) {
                       return std::tie(a.order_max, a.run_id) >
                              std::tie(b.order_max, b.run_id);
                     });
  }

  void MaybeAddFile(Version* v, int level, FileMetaData* f) {
    if (levels_[level].deleted_files.count(f->number) > 0) {
      // File is deleted: do nothing
    } else {
      std::vector<FileMetaData*>* files = &v->files_[level];
      if (level > 0 && !files->empty()) {
        // Must not overlap
        assert(vset_->icmp_.Compare((*files)[files->size() - 1]->largest,
                                    f->smallest) < 0);
      }
      f->refs++;
      files->push_back(f);
    }
  }
};

VersionSet::VersionSet(const string& dbname, const Options* options,
                       TableCache* table_cache,
                       const InternalKeyComparator* cmp, DBImpl* owner)
    : env_(options->env),
      env_posix_(options->env_posix),
      spdk_env_(options->spdk_env),
      owner_(owner),
      dbname_(dbname),
      options_(options),
      table_cache_(table_cache),
      icmp_(*cmp),
      next_file_number_(2),
      manifest_file_number_(0),  // Filled by Recover()
      last_sequence_(0),
      log_number_(0),
      descriptor_file_(nullptr),
      descriptor_log_(nullptr),
      dummy_versions_(this),
      current_(nullptr) {
  AppendVersion(new Version(this));
}

VersionSet::~VersionSet() {
  ClearManifestBatch();
  current_->Unref();
  assert(dummy_versions_.next_ == &dummy_versions_);
  delete descriptor_log_;
  delete descriptor_file_;
}

void VersionSet::LinkVersion(Version* v) {
  assert(v->prev_ == v && v->next_ == v);
  v->prev_ = dummy_versions_.prev_;
  v->next_ = &dummy_versions_;
  v->prev_->next_ = v;
  v->next_->prev_ = v;
}

void VersionSet::AppendVersion(Version* v) {
  BumpReservationGeneration();
  // Make "v" current
  assert(v != current_);
  const bool replacing_current = current_ != nullptr;
  if (replacing_current) {
    current_->Unref();
  }
  current_ = v;
  const auto& meta = v->GcMeta();
  if (gc_boundary_ &&
      (meta.pool_incarnation != last_installed_gc_meta_.pool_incarnation ||
       meta.slot_id != last_installed_gc_meta_.slot_id)) {
    gc_boundary_.reset();
  }
  last_installed_gc_meta_ = meta;
  v->Ref();

  LinkVersion(v);
  if (owner_ != nullptr && replacing_current) {
    owner_->mutex_.AssertHeld();
    if (options_->type == kMain) {
      owner_->ha_primary_l0_count_.store(v->NumFiles(0),
                                         std::memory_order_relaxed);
      owner_->ha_l1plus_compaction_score_.store(L1PlusCompactionScore(),
                                                std::memory_order_relaxed);
    }
    owner_->InstallSuperVersionLocked(v);
  }
}

uint64_t VersionSet::MinLiveVersionGcSeqLocked(uint64_t pool_incarnation,
                                               int32_t slot_id) const {
  std::optional<uint64_t> min_seq;
  for (const Version* v = dummy_versions_.next_; v != &dummy_versions_;
       v = v->next_) {
    const auto& meta = v->GcMeta();
    if (meta.pool_incarnation == pool_incarnation && meta.slot_id == slot_id) {
      min_seq = std::min(min_seq.value_or(meta.vt_seq), meta.vt_seq);
    }
  }
  if (min_seq) return *min_seq;
  return last_installed_gc_meta_.pool_incarnation == pool_incarnation &&
                 last_installed_gc_meta_.slot_id == slot_id
             ? last_installed_gc_meta_.vt_seq
             : 0;
}

bool VersionSet::IsNoopEdit(const VersionEdit& edit) {
  return edit.new_files_.empty() && edit.deleted_files_.empty() &&
         !edit.has_log_number_ && !edit.has_last_sequence_ &&
         !edit.has_next_file_number_ && !edit.has_comparator_ &&
         !edit.replica_epoch_ && edit.remote_version.empty() &&
         edit.owner_max_installed_sequences_.empty() &&
         edit.installed_compaction_attempts_.empty() &&
         edit.pruned_compaction_attempts_.empty() &&
         edit.client_log_numbers_.empty() && !edit.gc_boundary_ &&
         edit.gc_meta.pool_incarnation == 0 && edit.gc_meta.vt_seq == 0 &&
         edit.source_table_completions_.empty() &&
         edit.pruned_source_table_completions_.empty();
}

VersionGcMeta VersionSet::GcMetaForEdit(const VersionEdit& edit) const {
  const auto& previous = LastInstalledGcMeta();
  if (IsNoopEdit(edit)) return previous;

  VersionGcMeta meta = edit.gc_meta;
  const uint64_t boundary_seq =
      edit.gc_boundary_ ? edit.gc_boundary_->gc_vt_seq : 0;
  if (boundary_seq > 0 || (meta.pool_incarnation == 0 && meta.vt_seq == 0)) {
    const int32_t slot = options_->which_copy;
    const uint64_t pool =
        spdk_env_ == nullptr ? 1 : spdk_env_->GetPoolIncarnation(slot);
    meta = {pool, slot, boundary_seq};
  }
  if (previous.pool_incarnation == meta.pool_incarnation &&
      previous.slot_id == meta.slot_id) {
    meta.vt_seq = std::max(meta.vt_seq, previous.vt_seq);
  }
  return meta;
}

uint64_t VersionSet::EffectiveClientLogNumber(uint64_t client) const {
  const auto floor = [client](const auto& logs) {
    auto it = logs.find(client);
    return it == logs.end() ? uint64_t{0} : it->second;
  };
  return std::max(floor(log_number_of_each_client_),
                  floor(pending_metadata_.client_log_numbers_));
}

Status VersionSet::LogAndApply(VersionEdit* edit, port::Mutex* mu, bool sync,
                               const VersionGcMeta* prepared_gc_meta,
                               bool* did_sync) {
  if (did_sync) *did_sync = false;
  if (IsNoopEdit(*edit)) return {};
  const bool rotate_manifest = type == kMain && owner_ != nullptr && sync &&
                               !source_table_completions_.empty() &&
                               owner_->pending_sync_gc_vts_.empty() &&
                               manifest_edit_bytes_ >= TargetFileSize(options_);
  const bool new_manifest = descriptor_log_ == nullptr || rotate_manifest;
  const uint64_t manifest_number =
      rotate_manifest ? NewFileNumber() : manifest_file_number_;
  if (rotate_manifest && manifest_number == 0) {
    RollbackManifestBatch();
    return Status::IOError("cannot allocate MANIFEST number");
  }
  if (edit->has_log_number_ && !is_replica_slot) {
    const uint64_t floor = EffectiveLogNumber();
    assert(edit->log_number_ >= floor);
    edit->SetLogNumber(std::max(edit->log_number_, floor));
    // WAL numbers come from the 4096-wide lease cache, not next_file_number_++.
    // AllocateFileNumber raises this watermark to the grant limit before
    // returning, so a freshly issued log number is strictly below it.
    assert(edit->log_number_ < next_file_number_);
  } else {
    edit->SetLogNumber(EffectiveLogNumber());
  }

  edit->SetNextFile(next_file_number_);
  edit->SetLastSequence(LastSequence());

  auto* v = new Version(this);
  v->SetGcMeta(prepared_gc_meta != nullptr ? *prepared_gc_meta
                                           : GcMetaForEdit(*edit));
  {
    Builder builder(this, LatestStagedVersion());
    builder.Apply(edit, &next_l0_order_);
    builder.SaveTo(v);

    v->remote_version = edit->remote_version;
    if (type == kMain) {
      assert(v->remote_version.empty());
    }
    // Scheme A: follower versions carry the per-(follower, edit) pin.
    // LogAndApply failure deletes v without Unref so the handle stays
    // with the caller / RPC resend (same H_i). Do not Release here.
  }
  const bool score_owner =
      (type == kMain || type == kClient) && !is_replica_slot;
  const ScoreInputs score_inputs =
      score_owner ? CaptureScoreInputs() : ScoreInputs{};
  const uint64_t snap_res_gen = reservation_generation_;
  Status s;
  std::vector<SourceTableKey> snapshot_prunes;
  std::set<SourceTableKey> completion_progress;
  std::set<VersionEdit::Attempt> original_prunes;
  size_t record_bytes = 0;

  if (type == kMain || is_replica_slot) {
    Env* storage = spdk_env_ ? spdk_env_ : env_posix_;
    std::unique_ptr<WritableFile> new_file;
    std::unique_ptr<log::Writer> new_log;
    if (new_manifest) {
      const auto path = DescriptorFileNameEasy(dbname_, manifest_number);
      thread_safe_print::ThreadSafePrintLine(
          "new_manifest=", path, " which_copy=", options_->which_copy);
      WritableFile* file = nullptr;
      s = spdk_env_ ? storage->NewWritableFileWithEasyFileName(
                          path, &file, config::kInitManifestFileSizeMb, true)
                    : storage->NewWritableFile(
                          DescriptorFileName(dbname_, manifest_number), &file);
      if (s.ok()) {
        new_file.reset(file);
        new_log = std::make_unique<log::Writer>(new_file.get());
        s = WriteSnapshot(new_log.get(), &snapshot_prunes);
      }
    }

    if (type == kMain) {
      if (!edit->manifest_edit_id_)
        edit->manifest_edit_id_ = latest_installed_edit_id_;
      edit->next_l0_order_ = next_l0_order_;
      if (sync || new_manifest) {
        original_prunes = edit->pruned_compaction_attempts_;
        edit->pruned_compaction_attempts_.merge(settled_attempts_);
      }
    }
    if (sync || new_manifest)
      completion_progress.swap(dirty_source_table_completions_);
    for (const auto& key : completion_progress) {
      if (edit->PrunedSourceTableCompletions().contains(key) ||
          pending_metadata_.PrunedSourceTableCompletions().contains(key) ||
          std::binary_search(snapshot_prunes.begin(), snapshot_prunes.end(),
                             key))
        continue;
      const auto latest = source_table_completions_.find(key);
      if (latest == source_table_completions_.end()) continue;
      auto [it, inserted] =
          edit->source_table_completions_.try_emplace(key, latest->second);
      if (!inserted) MergeSourceTableCompletion(&it->second, latest->second);
      const auto& pending = pending_metadata_.source_table_completions_;
      if (auto staged = pending.find(key); staged != pending.end())
        MergeSourceTableCompletion(&it->second, staged->second);
    }

    // Unlock during expensive MANIFEST log write
    {
      mu->Unlock();
      FinalizeWithInputs(v, score_inputs);

      // Write new record to MANIFEST log
      if (s.ok()) {
        std::string record;
        edit->EncodeTo(&record);
        record_bytes = record.size();
        auto* descriptor_log = new_manifest ? new_log.get() : descriptor_log_;
        auto* descriptor_file =
            new_manifest ? new_file.get() : descriptor_file_;
        s = descriptor_log->AddRecord(record);
        if (s.ok() && (sync || new_manifest)) {
          s = descriptor_file->Sync();
        }
        if (!s.ok()) {
          Log(options_->info_log, "MANIFEST write: %s\n", s.ToString().c_str());
        }
      }

      if (s.ok() && new_manifest) {
        s = PublishCurrentFile(storage, dbname_, manifest_generation_,
                               manifest_number, &current_version_);
      }

      mu->Lock();
    }
    if (s.ok()) {
      if (new_manifest) {
        new_log.reset(std::exchange(descriptor_log_, new_log.release()));
        new_file.reset(std::exchange(descriptor_file_, new_file.release()));
        manifest_file_number_ = manifest_number;
        manifest_edit_bytes_ = 0;
      }
      manifest_edit_bytes_ += record_bytes;
    }
  } else if (score_owner) {
    mu->Unlock();
    FinalizeWithInputs(v, score_inputs);
    mu->Lock();
  } else {
    FinalizeWithInputs(v, score_inputs);
  }

  // Install even if the scoring inputs changed after the edit was written.
  if (s.ok()) {
    if (score_owner && reservation_generation_ != snap_res_gen) Finalize(v);
    const bool synced =
        (type == kMain || is_replica_slot) && (sync || new_manifest);
    if (did_sync) *did_sync = synced;
    if (type == kMain) latest_installed_edit_id_ = edit->manifest_edit_id_;
    for (const auto& [level, number] : edit->deleted_files_) {
      if (level != 0) continue;
      staged_l0_bloom_adds_.erase(number);
      staged_l0_bloom_deletes_.insert(number);
    }
    for (const auto& [level, file] : edit->new_files_) {
      if (level != 0) continue;
      staged_l0_bloom_deletes_.erase(file.number);
      if (file.bloom_for_L0)
        staged_l0_bloom_adds_[file.number] = file.bloom_for_L0;
    }
    if (type == kMain && !synced) {
      v->Ref();
      staged_versions_.push_back(v);
      staged_manifest_bytes_ += record_bytes;
      auto& pending = pending_metadata_;
      pending.SetLogNumber(std::max(EffectiveLogNumber(), edit->log_number_));
      for (auto [client, floor] : edit->client_log_numbers_)
        pending.SetClientLogNumber(
            client, std::max(EffectiveClientLogNumber(client), floor));
      if (edit->gc_boundary_) pending.gc_boundary_ = edit->gc_boundary_;
      for (auto [owner, seq] : edit->owner_max_installed_sequences_) {
        auto& high = pending.owner_max_installed_sequences_[owner];
        high = std::max(high, seq);
      }
      for (auto id : edit->installed_compaction_attempts_) {
        pending.installed_compaction_attempts_.insert(id);
        pending.pruned_compaction_attempts_.erase(id);
      }
      for (auto id : edit->pruned_compaction_attempts_) {
        pending.installed_compaction_attempts_.erase(id);
        pending.pruned_compaction_attempts_.insert(id);
      }
      ApplySourceTableCompletions(*edit, &pending.source_table_completions_);
      for (const auto& [key, completion] : edit->source_table_completions_)
        pending.pruned_source_table_completions_.erase(key);
      for (const auto& key : edit->pruned_source_table_completions_)
        pending.PruneSourceTableCompletion(key);
    } else {
      for (const auto& key : snapshot_prunes)
        source_table_completions_.erase(key);
      AdvanceDurableVersion(v);
      ApplyManifestMetadata(*edit);
    }
  } else {
    if (type == kMain && (sync || new_manifest)) {
      for (auto id : original_prunes)
        edit->pruned_compaction_attempts_.erase(id);
      settled_attempts_.merge(edit->pruned_compaction_attempts_);
      edit->pruned_compaction_attempts_.swap(original_prunes);
    }
    dirty_source_table_completions_.merge(completion_progress);
    RollbackManifestBatch();
    delete v;
    thread_safe_print::ThreadSafePrintLineToStdErr("LogAndApply failed:",
                                                   s.ToString());
  }

  return s;
}

void VersionSet::ApplyManifestMetadata(const VersionEdit& edit) {
  log_number_ = std::max(log_number_, edit.log_number_);
  if (edit.replica_epoch_) {
    replica_outbox_epoch_ = edit.replica_epoch_;
    replica_watermark_ = edit.replica_watermark_;
  }
  if (edit.gc_boundary_ && edit.gc_boundary_->gc_vt_seq == current_->GcVtSeq())
    gc_boundary_ = edit.gc_boundary_;
  ApplySourceTableCompletions(edit, &source_table_completions_);
  for (auto [client, number] : edit.client_log_numbers_) {
    auto& floor = log_number_of_each_client_[client];
    floor = std::max(floor, number);
  }
  for (auto [owner, seq] : edit.owner_max_installed_sequences_) {
    auto& high = owner_max_installed_sequences_[owner];
    high = std::max(high, seq);
  }
  installed_compaction_attempts_.insert(
      edit.installed_compaction_attempts_.begin(),
      edit.installed_compaction_attempts_.end());
  for (auto id : edit.pruned_compaction_attempts_)
    installed_compaction_attempts_.erase(id);
}

void VersionSet::AdvanceDurableVersion(Version* synced) {
  if (!synced && staged_versions_.empty()) return;
  Version* last = synced ? synced : staged_versions_.back();
  for (auto* v : staged_versions_) {
    if (v != last) LinkVersion(v);
  }
  AppendVersion(last);
  durable_edit_id_ = latest_installed_edit_id_;
  l0_bloom_registry_.EraseBatch(staged_l0_bloom_deletes_);
  for (auto& [number, holder] : staged_l0_bloom_adds_)
    RegisterL0Bloom(number, std::move(holder));
  if (!staged_versions_.empty()) ApplyManifestMetadata(pending_metadata_);
  ClearManifestBatch();
}

void VersionSet::ClearManifestBatch() {
  for (auto* v : staged_versions_) v->Unref();
  staged_versions_.clear();
  staged_l0_bloom_adds_.clear();
  staged_l0_bloom_deletes_.clear();
  pending_metadata_.Clear();
  staged_manifest_bytes_ = 0;
}

void VersionSet::RollbackManifestBatch() {
  ClearManifestBatch();
  latest_installed_edit_id_ = durable_edit_id_;
}

Status VersionSet::SyncDescriptor(port::Mutex* mu) {
  if (descriptor_file_ == nullptr) {
    return Status::IOError("MANIFEST file not open");
  }
  mu->Unlock();
  Status s = descriptor_file_->Sync();
  mu->Lock();
  if (s.ok())
    AdvanceDurableVersion();
  else
    RollbackManifestBatch();
  return s;
}

Status VersionSet::ReserveTakeoverManifest(uint64_t floor) {
  if (floor < next_file_number_ || floor == UINT64_MAX || descriptor_log_)
    return Status::Corruption("invalid takeover MANIFEST number");
  manifest_file_number_ = floor;
  next_file_number_ = floor + 1;
  return Status::OK();
}

Status VersionSet::NewDB(uint64_t manifest_number, uint64_t generation) {
  VersionEdit new_db;
  new_db.next_l0_order_ = 1;
  new_db.SetComparatorName(icmp_.user_comparator()->Name());
  new_db.SetLogNumber(0);
  new_db.SetNextFile(manifest_number + 1);
  new_db.SetLastSequence(0);

  const auto manifest = spdk_env_
                            ? DescriptorFileNameEasy(dbname_, manifest_number)
                            : DescriptorFileName(dbname_, manifest_number);
  WritableFile* file = nullptr;
  Status s = spdk_env_
                 ? spdk_env_->NewWritableFileWithEasyFileName(
                       manifest, &file, config::kInitManifestFileSizeMb, true)
                 : env_posix_->NewWritableFile(manifest, &file);
  if (!s.ok()) {
    return s;
  }
  {
    log::Writer log(file);
    std::string record;
    new_db.EncodeTo(&record);
    s = log.AddRecord(record);
    if (s.ok()) {
      s = file->Sync();
    }
    if (s.ok()) {
      s = file->Close();
    }
  }
  delete file;
  Env* storage = spdk_env_ ? spdk_env_ : env_posix_;
  if (!s.ok()) {
    if (!storage->GetZookeeperClient()) storage->RemoveFile(manifest);
    return s;
  }
  int32_t version = -1;
  return PublishCurrentFile(storage, dbname_, generation, manifest_number,
                            &version);
}

Status VersionSet::Recover(bool* save_manifest, bool takeover,
                           uint64_t generation) {
  recovered_gc_attempt_ids_.clear();
  struct LogReporter : public log::Reader::Reporter {
    Status* status;
    void Corruption(size_t bytes, const Status& s) override {
      if (this->status->ok()) *this->status = s;
    }
  };
  Status s;
  if (type == kMain || is_replica_slot) {
    Env* storage = spdk_env_ ? spdk_env_ : env_;
    std::string current;
    s = ReadCurrentFile(storage, dbname_, generation, &current,
                        &current_version_);
    if (!s.ok()) return s;
    manifest_generation_ = generation;
    std::string dscname = dbname_ + "/" + current;
    SequentialFile* file = nullptr;
    s = storage->NewSequentialFile(dscname, &file);
    if (!s.ok()) {
      thread_safe_print::ThreadSafePrintLineToStdErr(
          "NewSequentialFile failed:", s.ToString());
      if (s.IsNotFound()) {
        return Status::Corruption("CURRENT points to a non-existent file",
                                  s.ToString());
      }
      return s;
    }

    bool have_log_number = false;
    bool have_next_file = false;
    bool have_last_sequence = false;
    uint64_t next_file = 0;
    uint64_t last_sequence = 0;
    uint64_t log_number = 0;
    uint64_t replica_outbox_epoch = 0;
    uint64_t replica_watermark = 0;
    uint64_t next_l0_order = next_l0_order_;
    uint64_t recovered_manifest_edit_id = 0;
    std::map<uint32_t, uint64_t> owner_sequences;
    std::set<VersionEdit::Attempt> attempts;
    std::map<uint64_t, uint64_t> client_logs;
    std::optional<GcVersionBoundary> gc_boundary;
    std::map<SourceTableKey, SourceTableCompletion> completions;
    Builder builder(this, current_);
    int read_records = 0;

    {
      std::unique_ptr<SequentialFile> manifest(file);
      LogReporter reporter;
      reporter.status = &s;
      log::Reader reader(manifest.get(), &reporter, true, 0);
      Slice record;
      std::string scratch;
      while (reader.ReadRecord(&record, &scratch) && s.ok()) {
        ++read_records;
        VersionEdit edit;
        s = edit.DecodeFrom(record);
        if (!s.ok()) break;
        if (edit.has_comparator_ &&
            edit.comparator_ != icmp_.user_comparator()->Name()) {
          s = Status::InvalidArgument(
              edit.comparator_ + " does not match existing comparator ",
              icmp_.user_comparator()->Name());
          break;
        }

        builder.Apply(&edit, &next_l0_order);
        next_l0_order = std::max(next_l0_order, edit.next_l0_order_);
        if (edit.next_l0_order_ || edit.manifest_edit_id_) {
          recovered_manifest_edit_id = edit.manifest_edit_id_;
        }
        for (auto [owner, seq] : edit.owner_max_installed_sequences_) {
          auto& high = owner_sequences[owner];
          high = std::max(high, seq);
        }
        attempts.merge(edit.installed_compaction_attempts_);
        for (auto id : edit.pruned_compaction_attempts_) attempts.erase(id);
        for (const auto& [client, number] : edit.client_log_numbers_) {
          auto& floor = client_logs[client];
          floor = std::max(floor, number);
        }
        if (edit.has_log_number_) {
          log_number = std::max(log_number, edit.log_number_);
          have_log_number = true;
        }
        if (edit.has_next_file_number_) {
          next_file = edit.next_file_number_;
          have_next_file = true;
        }
        if (edit.has_last_sequence_) {
          last_sequence = edit.last_sequence_;
          have_last_sequence = true;
        }
        if (edit.replica_epoch_ != 0) {
          replica_outbox_epoch = edit.replica_epoch_;
          replica_watermark = edit.replica_watermark_;
        }
        if (edit.gc_boundary_ && edit.gc_boundary_->gc_attempt_id) {
          recovered_gc_attempt_ids_.insert(edit.gc_boundary_->gc_attempt_id);
        }
        if (edit.gc_boundary_ &&
            (!gc_boundary ||
             edit.gc_boundary_->gc_vt_seq >= gc_boundary->gc_vt_seq)) {
          gc_boundary = edit.gc_boundary_;
        }
        ApplySourceTableCompletions(edit, &completions);
      }
    }

    if (s.ok()) {
      if (!have_next_file) {
        s = Status::Corruption("no meta-nextfile entry in descriptor");
      } else if (!have_log_number) {
        s = Status::Corruption("no meta-lognumber entry in descriptor");
      } else if (!have_last_sequence) {
        s = Status::Corruption("no last-sequence-number entry in descriptor");
      }
    }
    if (!s.ok()) {
      const std::string error = s.ToString();
      thread_safe_print::ThreadSafePrintLineToStdErr(
          "Error recovering version set with " + std::to_string(read_records) +
          " records: " + error);
      Log(options_->info_log,
          "Error recovering version set with %d records: %s", read_records,
          error.c_str());
      return s;
    }

    if (storage->GetZookeeperClient() && (takeover || is_replica_slot)) {
      s = NextManifestNumber(storage, dbname_, &next_file);
      if (!s.ok()) return s;
    }
    if (next_file == UINT64_MAX || !next_file || log_number == UINT64_MAX)
      return Status::Corruption("MANIFEST file number exhausted");
    std::unique_ptr<Version> v(new Version(this));
    builder.SaveTo(v.get());
    const int storage_slot = options_->which_copy;
    if (!takeover) {
      const uint64_t pool_block_limit =
          storage->GetDataBlockCount(storage_slot);
      std::vector<uint64_t> used_blocks;
      for (const auto& level : v->files_) {
        for (auto* f : level) {
          s = CollectFileDataBlockOffsets(table_cache_, f->number, 0,
                                          storage_slot, pool_block_limit,
                                          &used_blocks, &f->file_size);
          if (!s.ok()) return s;
        }
      }

      s = storage->ReportDataBlockUsed(used_blocks);
      if (!s.ok()) return s;
    }

    v->SetGcMeta({storage->GetPoolIncarnation(storage_slot), storage_slot,
                  gc_boundary ? gc_boundary->gc_vt_seq : 0});
    Finalize(v.get());
    AppendVersion(v.release());
    manifest_file_number_ = next_file;
    next_file_number_ = next_file + 1;
    MarkFileNumberUsed(log_number);
    next_l0_order_ = next_l0_order;
    durable_edit_id_ = latest_installed_edit_id_ = recovered_manifest_edit_id;
    owner_max_installed_sequences_ = std::move(owner_sequences);
    installed_compaction_attempts_ = std::move(attempts);
    SetLastSequence(last_sequence);
    log_number_ = log_number;
    log_number_of_each_client_ = std::move(client_logs);
    replica_outbox_epoch_ = replica_outbox_epoch;
    replica_watermark_ = replica_watermark;
    gc_boundary_ = gc_boundary;
    source_table_completions_ = std::move(completions);
    if (takeover || storage->GetZookeeperClient() ||
        !ReuseManifest(dscname, current))
      *save_manifest = true;
  }
  if (type == kClient && !is_replica_slot) {
    FileSetAndMeta current_file_set;

    RecoverVersionArg arg;
    if (owner_ != nullptr) {
      const ProcessIdentity requester = owner_->LocalProcessIdentity();
      if (requester.boot_inc != 0) {
        spdk_env::EncodeProcessIdentity(requester, arg.mutable_requester());
      }
    }
    RecoverVersionReply reply;
    const auto call =
        XZ_GRPC_SYNC_CALL(owner_->grpc_to_db_manager_node, RecoverVersion, arg);
    if (!call->GetStatus()->ok()) {
      return Status::IOError(call->GetStatus()->error_message());
    }
    call->GetReplyMove(reply);
    if (!reply.replica_mem_error().empty()) {
      return Status::IOError("RecoverVersion", reply.replica_mem_error());
    }
    RecoverVersionReply2FileSetAndMeta(reply, &current_file_set);

    assert(current_file_set.fileset.size() == config::kNumLevels);
    Builder builder(this, current_);
    VersionEdit edit;
    for (int i = 0; i < config::kNumLevels; i++) {
      for (auto& file : current_file_set.fileset[i]) {
        if (i == 0) NoteL0OrderUsed(file.EffectiveL0OrderMax());
        edit.AddFile(i, file);
      }
    }
    SetLastSequence(current_file_set.last_sequence);
    latest_recovered_edit_id_ = current_file_set.latest_edit_id;
    recovered_authority_epoch_ = current_file_set.authority_epoch;
    recovered_copy_edit_id_ = current_file_set.copy_latest_edit_id;
    recovered_membership_.membership_epoch = current_file_set.membership_epoch;
    recovered_membership_.main_node_id = current_file_set.main_node_id;
    recovered_membership_.ordered_compute_node_ids =
        current_file_set.ordered_compute_node_ids;
    recovered_membership_.capability_digest =
        current_file_set.capability_digest;
    builder.Apply(&edit, &next_l0_order_);
    Version* v = new Version(this);
    builder.SaveTo(v);
    v->remote_version = current_file_set.remote_version;
    v->SetGcMeta(current_file_set.gc_meta);
    Finalize(v);
    AppendVersion(v);
  }
  return s;
}

bool VersionSet::ReuseManifest(const std::string& dscname,
                               const std::string& dscbase) {
  if (!options_->reuse_logs) {
    return false;
  }
  FileType manifest_type;
  uint64_t manifest_number;
  uint64_t manifest_size;
  if (!ParseFileName(dscbase, &manifest_number, &manifest_type) ||
      manifest_type != kDescriptorFile ||
      !env_->GetFileSize(dscname, &manifest_size).ok() ||
      // Make new compacted MANIFEST if old one is too big
      manifest_size >= TargetFileSize(options_)) {
    return false;
  }

  assert(descriptor_file_ == nullptr);
  assert(descriptor_log_ == nullptr);
  Status r = env_->NewAppendableFile(dscname, &descriptor_file_);
  if (!r.ok()) {
    Log(options_->info_log, "Reuse MANIFEST: %s\n", r.ToString().c_str());
    assert(descriptor_file_ == nullptr);
    return false;
  }

  Log(options_->info_log, "Reusing MANIFEST %s\n", dscname.c_str());
  descriptor_log_ = new log::Writer(descriptor_file_, manifest_size);
  manifest_file_number_ = manifest_number;
  manifest_edit_bytes_ = manifest_size;
  return true;
}

void VersionSet::MarkFileNumberUsed(uint64_t number) {
  if (next_file_number_ <= number) {
    next_file_number_ = number + 1;
  }
}

bool VersionSet::FileIsReserved(uint64_t file_number) const {
  if (reservation_table_ != nullptr &&
      reservation_table_->ContainsFile(file_number)) {
    return true;
  }
  return remote_reserved_files_.find(file_number) !=
         remote_reserved_files_.end();
}

void VersionSet::SnapshotReservedFiles(
    std::unordered_set<uint64_t>* out) const {
  std::vector<uint64_t> local;
  CopyReservedFiles(&local);
  out->clear();
  out->reserve(local.size() + remote_reserved_files_.size());
  out->insert(local.begin(), local.end());
  out->insert(remote_reserved_files_.begin(), remote_reserved_files_.end());
}

bool VersionSet::ShardIsBlocked(int level, uint32_t shard) const {
  if (level < 0 || level >= config::kNumLevels || shard >= kPlannerShardCount) {
    return true;
  }
  return pick_blocked_shard_gen_[level][shard] == reservation_generation_;
}

void VersionSet::BlockShard(int level, uint32_t shard) {
  if (level < 0 || level >= config::kNumLevels || shard >= kPlannerShardCount) {
    return;
  }
  pick_blocked_shard_gen_[level][shard] = reservation_generation_;
}

void VersionSet::CopyReservedFiles(std::vector<uint64_t>* out) const {
  if (reservation_table_ != nullptr) {
    reservation_table_->CopyReservedFiles(out);
  } else {
    out->clear();
  }
}

void VersionSet::ApplyReservedFileSnapshot(
    const ReserveCompactionReply& reply) {
  remote_reserved_files_.clear();
  for (int i = 0; i < reply.reserved_files_size(); ++i) {
    remote_reserved_files_.insert(reply.reserved_files(i));
  }
  remote_reserved_intervals_.clear();
  // User keys are small. A huge proto length is garbage and must not
  // reach std::string::assign (Release crash: basic_string::_M_create).
  static constexpr size_t kMaxReservedKeyBytes = 1 << 16;
  const int n = reply.reserved_intervals_size();
  if (n < 0 || n > 1024) {
    return;
  }
  remote_reserved_intervals_.reserve(static_cast<size_t>(n));
  for (int i = 0; i < n; ++i) {
    const auto& src = reply.reserved_intervals(i);
    if (src.lo().size() > kMaxReservedKeyBytes ||
        src.hi().size() > kMaxReservedKeyBytes) {
      continue;
    }
    ClosedInterval interval;
    interval.level = src.level();
    interval.lo = src.lo();
    interval.hi = src.hi();
    interval.is_read = src.is_read();
    interval.is_l0_intra = src.is_l0_intra();
    remote_reserved_intervals_.push_back(std::move(interval));
  }
}

bool VersionSet::RemoteIntervalConflicts(
    const ClosedInterval& interval,
    const std::vector<ClosedInterval>& reservations) const {
  if (interval.level < 0) {
    return false;
  }
  const Comparator* cmp = icmp_.user_comparator();
  for (const ClosedInterval& existing : reservations) {
    if (existing.level < 0 || existing.level != interval.level) {
      continue;
    }
    if ((existing.is_read && interval.is_read) ||
        (interval.level == 0 && existing.is_l0_intra && interval.is_l0_intra)) {
      continue;
    }
    if (UserKeyIntervalsOverlap(cmp, Slice(existing.lo), Slice(existing.hi),
                                Slice(interval.lo), Slice(interval.hi))) {
      return true;
    }
  }
  return false;
}

bool VersionSet::RequestConflictsRemote(const ReserveRequest& req) const {
  return RemoteIntervalConflicts(req.source_write,
                                 remote_reserved_intervals_) ||
         RemoteIntervalConflicts(req.output_write,
                                 remote_reserved_intervals_) ||
         RemoteIntervalConflicts(req.grandparent_read,
                                 remote_reserved_intervals_);
}

void VersionSet::CollectAvailableOwnedSeeds(
    Version* v, int level, std::vector<CompactionSeed>* available) {
  available->clear();

  std::unordered_set<uint64_t> reserved_files;
  SnapshotReservedFiles(&reserved_files);

  // L1+: one file is one seed. Score/filter from FileMetaData in place so
  // Pick/Finalize does not allocate min_user_key / largest_encoded for
  // unowned, blocked, or reserved files (the common case on a large level).
  if (level >= 1) {
    for (FileMetaData* f : v->files_[level]) {
      if (!FileMetaDataKeysValid(f)) {
        continue;
      }
      const Slice uk = f->smallest.user_key();
      const uint32_t shard = ShardId(level, uk);
      if (!ThisProcessOwnsShard(shard)) {
        continue;
      }
      const bool blocked = ShardIsBlocked(level, shard);
      const bool reserved = reserved_files.count(f->number) != 0;
      if (blocked || reserved) {
        continue;
      }
      CompactionSeed seed;
      seed.level = level;
      seed.shard_id = shard;
      seed.min_user_key.assign(uk.data(), uk.size());
      const Slice enc = f->largest.Encode();
      seed.largest_encoded.assign(enc.data(), enc.size());
      seed.files = {f};
      available->push_back(std::move(seed));
    }
    return;
  }

  std::vector<CompactionSeed> seeds;
  EnumerateSeeds(level, v->files_[level], icmp_.user_comparator(), &seeds);
  for (CompactionSeed& seed : seeds) {
    if (!ThisProcessOwnsL0Seed(seed)) {
      continue;
    }
    if (ShardIsBlocked(level, seed.shard_id)) {
      continue;
    }
    bool reserved = false;
    for (const FileMetaData* f : seed.files) {
      if (reserved_files.count(f->number) != 0) {
        reserved = true;
        break;
      }
    }
    if (!reserved) {
      available->push_back(std::move(seed));
    }
  }
}

double VersionSet::LevelScore(const Version* v, int level) const {
  if (level == 0) {
    return static_cast<double>(v->files_[0].size()) /
           static_cast<double>(config::L0CompactionTrigger());
  }
  const double score = static_cast<double>(TotalFileSize(v->files_[level])) /
                       MaxBytesForLevel(options_, level);
  if (level < config::DrainLevelsBelow() && !v->files_[level].empty()) {
    return std::max(score, 1.0 + static_cast<double>(v->files_[level].size()));
  }
  return score;
}

double VersionSet::GlobalCompactionScore() const {
  double best = -1;
  for (int level = 0; level < config::kNumLevels - 1; level++) {
    const double score = LevelScore(current_, level);
    if (score > best) {
      best = score;
    }
  }
  return best;
}

double VersionSet::L1PlusCompactionScore() const {
  double best = 0.0;
  for (int level = 1; level < config::kNumLevels - 1; ++level) {
    best = std::max(best, LevelScore(current_, level));
  }
  return best;
}

VersionSet::ScoreInputs VersionSet::CaptureScoreInputs() const {
  if (reservation_table_ == nullptr) {
    thread_safe_print::ThreadSafePrintLineToStdErr(
        "compaction reservation table is not configured");
    std::abort();
  }
  ScoreInputs inputs;
  SnapshotReservedFiles(&inputs.reserved_files);
  inputs.is_main = (type == kMain);
  const bool trace = owner_ != nullptr && owner_->enable_compaction_trace_;
  if (trace) {
    inputs.generation = reservation_generation_;
    inputs.self = self_node_id_.load(std::memory_order_relaxed);
    inputs.has_l0_reservation = reservation_table_->HasAnyL0Reservation();
  }
  inputs.owners = std::max<size_t>(1, participating_owners_.size());
  for (uint32_t shard = 0; shard < kPlannerShardCount; ++shard) {
    inputs.blocked_l0.set(shard, ShardIsBlocked(0, shard));
    if (!ThisProcessOwnsShard(shard)) continue;
    inputs.owned.set(shard);
    for (int level = 1; level < config::kNumLevels - 1; ++level) {
      inputs.available[level].set(shard, !ShardIsBlocked(level, shard));
    }
  }
  return inputs;
}

double VersionSet::OwnedUnreservedScore(Version* v, int level,
                                        const ScoreInputs& inputs) {
  uint64_t available_bytes = 0;
  int available_files = 0;
  if (level == 0) {
    std::vector<CompactionSeed> seeds;
    EnumerateSeeds(0, v->files_[0], icmp_.user_comparator(), &seeds);
    for (const CompactionSeed& seed : seeds) {
      if (!inputs.OwnsL0Seed(seed) || inputs.blocked_l0[seed.shard_id]) {
        continue;
      }
      bool reserved = false;
      for (const FileMetaData* f : seed.files) {
        if (inputs.reserved_files.count(f->number) != 0) {
          reserved = true;
          break;
        }
      }
      if (reserved) {
        continue;
      }
      available_files += static_cast<int>(seed.files.size());
    }
    // L0 stalls writes process-wide. If this owner has an unreserved
    // component, score against the global file count so three owners
    // cannot each sit on trigger-1 files. No owned files → 0, so this
    // process does not busy-loop while another owner drains L0.
    if (available_files == 0) {
      return 0.0;
    }
    return LevelScore(v, 0);
  }

  // L1+: scoring only needs shard / reserved / bytes. Building CompactionSeed
  // strings for every file held DBImpl::mutex_ for tens of seconds on 2c
  // ingest (gdb: leveldb_bg in OwnedUnreservedScore, PutGroup blocked).
  for (FileMetaData* f : v->files_[level]) {
    if (!FileMetaDataKeysValid(f)) {
      continue;
    }
    const uint32_t shard = ShardId(level, f->smallest.user_key());
    if (!inputs.available[level][shard]) {
      continue;
    }
    if (inputs.reserved_files.count(f->number) != 0) {
      continue;
    }
    available_bytes += f->file_size;
    ++available_files;
  }
  // Fair share of MaxBytes: N owners each compact until their unreserved
  // bytes are ~MaxBytes/N, so the level lands near one MaxBytes instead
  // of N×MaxBytes. Scoring owned bytes against the full MaxBytes (or
  // against the global level score whenever any seed exists) either
  // leaves the tree too fat or over-compacts during load and hurts
  // subsequent YCSB-C reads.
  const double score =
      static_cast<double>(available_bytes) /
      (MaxBytesForLevel(options_, level) / static_cast<double>(inputs.owners));
  if (level < config::DrainLevelsBelow() && available_files > 0) {
    return std::max(score, 1.0);
  }
  return score;
}

void VersionSet::Finalize(Version* v) {
  const bool score_owner =
      (type == kMain || type == kClient) && !is_replica_slot;
  FinalizeWithInputs(v, score_owner ? CaptureScoreInputs() : ScoreInputs{});
}

void VersionSet::FinalizeWithInputs(Version* v,
                                    const ScoreInputs& score_inputs) {
  if ((type == kMain || type == kClient) && !is_replica_slot) {
    // Precomputed best level for next compaction
    int best_level = -1;
    double best_score = -1;
    double traced_l0_score = 0;

    // #define GET_LSM_SHAPE

    for (int level = 0; level < config::kNumLevels - 1; level++) {
      double score = 0;
      const uint64_t level_bytes =
          static_cast<uint64_t>(TotalFileSize(v->files_[level]));
      const LevelDebt debt = ComputeLevelDebt(
          level, static_cast<int>(v->files_[level].size()), level_bytes);
      v->debt_bytes_[level] = debt.extra_bytes;
      v->debt_files_[level] = debt.extra_files;

      // L0: global trigger if this owner has a seed. L1+: owned bytes vs
      // MaxBytes/owner_count. Interval conflict still gates overlapping work.
      score = OwnedUnreservedScore(v, level, score_inputs);

      if (level == 0) {
        traced_l0_score = score;
      }
      if (score > best_score) {
        best_level = level;
        best_score = score;
      }
    }

    v->compaction_level_ = best_level;
    v->compaction_score_ = best_score;

    if (owner_ != nullptr && owner_->enable_compaction_trace_) {
      int owned_l0_files = 0;
      int owned_l0_comp = 0;
      int unres_owned_l0_comp = 0;
      int blocked_l0 = 0;
      std::vector<CompactionSeed> l0_seeds;
      EnumerateSeeds(0, v->files_[0], icmp_.user_comparator(), &l0_seeds);
      const uint32_t self = score_inputs.self;
      for (const CompactionSeed& seed : l0_seeds) {
        if (!score_inputs.OwnsL0Seed(seed)) {
          continue;
        }
        ++owned_l0_comp;
        owned_l0_files += static_cast<int>(seed.files.size());
        if (score_inputs.blocked_l0[seed.shard_id]) {
          blocked_l0 = 1;
        }
        bool reserved = false;
        for (const FileMetaData* f : seed.files) {
          if (score_inputs.reserved_files.count(f->number) != 0) {
            reserved = true;
            break;
          }
        }
        if (!reserved) {
          ++unres_owned_l0_comp;
        }
      }
      char score_line[768];
      std::snprintf(
          score_line, sizeof(score_line),
          "elsm_score self=%u l0=%d l0_owned=%d l0_comp=%d l0_unres_comp=%d "
          "has_l0_rsv=%d blocked_l0=%d score0=%.3f best=%d best_score=%.3f "
          "gen=%llu slow=%llu stop=%llu immwait=%llu immus=%llu rsv=%llu "
          "rsvus=%llu cmt=%llu cmtus=%llu bgf=%llu bgfus=%llu bge=%llu "
          "bgeus=%llu bgc=%llu bgcus=%llu pick=%llu pickus=%llu setup=%llu "
          "setupus=%llu flb=%llu flbus=%llu flbmax=%llu",
          self, static_cast<int>(v->files_[0].size()), owned_l0_files,
          owned_l0_comp, unres_owned_l0_comp,
          score_inputs.has_l0_reservation ? 1 : 0, blocked_l0, traced_l0_score,
          best_level, best_score,
          static_cast<unsigned long long>(score_inputs.generation),
          static_cast<unsigned long long>(
              owner_->elsm_l0_slowdown_count_.load(std::memory_order_relaxed)),
          static_cast<unsigned long long>(
              owner_->elsm_l0_stop_wait_count_.load(std::memory_order_relaxed)),
          static_cast<unsigned long long>(
              owner_->elsm_imm_wait_count_.load(std::memory_order_relaxed)),
          static_cast<unsigned long long>(
              owner_->elsm_imm_wait_micros_.load(std::memory_order_relaxed)),
          static_cast<unsigned long long>(
              owner_->elsm_reserve_rpc_count_.load(std::memory_order_relaxed)),
          static_cast<unsigned long long>(
              owner_->elsm_reserve_rpc_micros_.load(std::memory_order_relaxed)),
          static_cast<unsigned long long>(
              owner_->elsm_commit_rpc_count_.load(std::memory_order_relaxed)),
          static_cast<unsigned long long>(
              owner_->elsm_commit_rpc_micros_.load(std::memory_order_relaxed)),
          static_cast<unsigned long long>(
              owner_->elsm_bg_flush_count_.load(std::memory_order_relaxed)),
          static_cast<unsigned long long>(
              owner_->elsm_bg_flush_micros_.load(std::memory_order_relaxed)),
          static_cast<unsigned long long>(
              owner_->elsm_bg_edit_count_.load(std::memory_order_relaxed)),
          static_cast<unsigned long long>(
              owner_->elsm_bg_edit_micros_.load(std::memory_order_relaxed)),
          static_cast<unsigned long long>(
              owner_->elsm_bg_compact_count_.load(std::memory_order_relaxed)),
          static_cast<unsigned long long>(
              owner_->elsm_bg_compact_micros_.load(std::memory_order_relaxed)),
          static_cast<unsigned long long>(
              owner_->elsm_pick_count_.load(std::memory_order_relaxed)),
          static_cast<unsigned long long>(
              owner_->elsm_pick_micros_.load(std::memory_order_relaxed)),
          static_cast<unsigned long long>(
              owner_->elsm_setup_count_.load(std::memory_order_relaxed)),
          static_cast<unsigned long long>(
              owner_->elsm_setup_micros_.load(std::memory_order_relaxed)),
          static_cast<unsigned long long>(
              owner_->elsm_flush_body_count_.load(std::memory_order_relaxed)),
          static_cast<unsigned long long>(
              owner_->elsm_flush_body_micros_.load(std::memory_order_relaxed)),
          static_cast<unsigned long long>(
              owner_->elsm_flush_body_max_micros_.load(
                  std::memory_order_relaxed)));
      std::lock_guard<std::mutex> lock(trace_mu_);
      if (score_line != last_elsm_score_) {
        last_elsm_score_ = score_line;
        thread_safe_print::ThreadSafePrintLineToStdErr(score_line);
      }
      char pick_line[320];
      std::snprintf(
          pick_line, sizeof(pick_line),
          "elsm_pick ok=%llu rsvf=%llu ovfile=%llu ovint=%llu noown=%llu "
          "shnull=%llu stale=%llu sclow=%llu allrsv=%llu",
          static_cast<unsigned long long>(
              owner_->elsm_pick_ok_.load(std::memory_order_relaxed)),
          static_cast<unsigned long long>(
              owner_->elsm_pick_reserve_fail_.load(std::memory_order_relaxed)),
          static_cast<unsigned long long>(
              owner_->elsm_pick_overlap_reserved_.load(
                  std::memory_order_relaxed)),
          static_cast<unsigned long long>(
              owner_->elsm_pick_overlap_interval_.load(
                  std::memory_order_relaxed)),
          static_cast<unsigned long long>(
              owner_->elsm_pick_no_owned_.load(std::memory_order_relaxed)),
          static_cast<unsigned long long>(
              owner_->elsm_pick_shard_null_.load(std::memory_order_relaxed)),
          static_cast<unsigned long long>(
              owner_->elsm_pick_stale_mirror_.load(std::memory_order_relaxed)),
          static_cast<unsigned long long>(
              owner_->elsm_pick_score_low_.load(std::memory_order_relaxed)),
          static_cast<unsigned long long>(
              owner_->elsm_pick_all_reserved_.load(std::memory_order_relaxed)));
      if (pick_line != last_elsm_pick_) {
        last_elsm_pick_ = pick_line;
        thread_safe_print::ThreadSafePrintLineToStdErr(pick_line);
      }
    }

#ifdef GET_LSM_SHAPE
    std::stringstream ss;
    for (const auto& file : v->files_) {
      auto level_file_cnt = file.size();
      ss << level_file_cnt << " ";
    }
    thread_safe_print::ThreadSafePrintLine("global_shape:", ss.str(), "L",
                                           best_level, "S", best_score,
                                           GetCurrentTimeString());
#endif

  } else {
    // Copy nodes neither score nor plan; their mirror is the replica
    // MANIFEST only.
    v->compaction_score_ = 0;
  }

#ifdef PRINT_MIRROR_DIGEST
  // Idle-time version fingerprint (P1-01 module 5): with no reservation in
  // flight and no compaction pressure, main and secondaries hold identical
  // mirrors, so the per-level file counts must agree. Version-level cost
  // only -- printed at most once per distinct fingerprint, never per key.
  if ((type == kMain || type == kClient) && !is_replica_slot &&
      reservation_table_->ReservedJobCount() == 0 &&
      v->compaction_score_ < 1.0) {
    char digest_line[160];
    std::snprintf(digest_line, sizeof(digest_line),
                  "mirror_digest files=%d,%d,%d,%d,%d,%d,%d score=%.6f",
                  static_cast<int>(v->files_[0].size()),
                  static_cast<int>(v->files_[1].size()),
                  static_cast<int>(v->files_[2].size()),
                  static_cast<int>(v->files_[3].size()),
                  static_cast<int>(v->files_[4].size()),
                  static_cast<int>(v->files_[5].size()),
                  static_cast<int>(v->files_[6].size()), v->compaction_score_);
    std::lock_guard<std::mutex> lock(trace_mu_);
    if (digest_line != last_mirror_digest_) {
      last_mirror_digest_ = digest_line;
      thread_safe_print::ThreadSafePrintLine(digest_line);
    }
  }
#endif
}

void VersionSet::AcknowledgeSourceTables(ProcessIdentity source,
                                         uint64_t acked_mem_seq,
                                         VersionEdit* edit) const {
  if (acked_mem_seq == 0) return;
  const SourceTableKey first{source.physical_node_id, source.boot_inc, 0};
  const SourceTableKey last{source.physical_node_id, source.boot_inc,
                            acked_mem_seq};
  for (const auto* entries : {&source_table_completions_,
                              &pending_metadata_.source_table_completions_}) {
    const auto end = entries->upper_bound(last);
    for (auto it = entries->lower_bound(first); it != end; ++it) {
      if (it->second.source_acked ||
          pending_metadata_.PrunedSourceTableCompletions().contains(it->first))
        continue;
      auto [dst, inserted] =
          edit->source_table_completions_.try_emplace(it->first, it->second);
      if (!inserted) MergeSourceTableCompletion(&dst->second, it->second);
      dst->second.source_acked = true;
    }
  }
}

bool VersionSet::SettleSourceTableSlot(const SourceTableKey& key, int slot,
                                       SlotAddL0ObligationState state) {
  const auto entry = source_table_completions_.find(key);
  if (entry == source_table_completions_.end()) return false;
  auto& slots = entry->second.slot_obligations;
  const auto obligation = slots.find(slot);
  if (obligation == slots.end() ||
      obligation->second != SlotAddL0ObligationState::kPending)
    return false;
  obligation->second = state;
  dirty_source_table_completions_.insert(key);
  return std::none_of(slots.begin(), slots.end(), [](const auto& entry) {
    return entry.second == SlotAddL0ObligationState::kPending;
  });
}

void VersionSet::RecordSourceTableHolderRetirement(const SourceTableKey& key,
                                                   ProcessIdentity holder) {
  const auto entry = source_table_completions_.find(key);
  if (entry != source_table_completions_.end() &&
      entry->second.required_holders.contains(holder) &&
      entry->second.retired_holders.insert(holder).second) {
    dirty_source_table_completions_.insert(key);
  }
}

bool VersionSet::IsSourceTableCompletionPrunable(
    const SourceTableCompletion& completion) const {
  if (source_table_harvest_in_progress_) return false;
  if (!completion.source_acked &&
      (!surviving_completion_holders_ ||
       surviving_completion_holders_->contains(
           {completion.key.source_node_id, completion.key.source_boot_inc}))) {
    return false;
  }
  for (const auto& [slot, state] : completion.slot_obligations) {
    if (state != SlotAddL0ObligationState::kDurable &&
        state != SlotAddL0ObligationState::kSuperseded) {
      return false;
    }
  }
  for (const auto& holder : completion.required_holders) {
    if ((!surviving_completion_holders_ ||
         surviving_completion_holders_->count(holder) != 0) &&
        completion.retired_holders.count(holder) == 0) {
      return false;
    }
  }
  return true;
}

void VersionSet::PruneRetiredSourceTableCompletions() {
  std::erase_if(source_table_completions_, [this](const auto& entry) {
    return IsSourceTableCompletionPrunable(entry.second);
  });
}

Status VersionSet::WriteSnapshot(log::Writer* log,
                                 std::vector<SourceTableKey>* pruned) {
  // TODO: Break up into multiple records to reduce memory usage on recovery?

  // Save metadata
  VersionEdit edit;
  edit.SetComparatorName(icmp_.user_comparator()->Name());
  if (type == kMain) {
    edit.manifest_edit_id_ = durable_edit_id_;
    edit.next_l0_order_ = next_l0_order_;
    edit.owner_max_installed_sequences_ = owner_max_installed_sequences_;
    edit.installed_compaction_attempts_ = installed_compaction_attempts_;
  }
  edit.client_log_numbers_ = log_number_of_each_client_;
  edit.SetReplicaWatermark(replica_outbox_epoch_, replica_watermark_);
  edit.gc_boundary_ = gc_boundary_;
  for (const auto& [key, completion] : source_table_completions_) {
    if (!IsSourceTableCompletionPrunable(completion)) {
      edit.SetSourceTableCompletion(completion);
    } else if (pruned != nullptr) {
      pruned->push_back(key);
    }
  }

  // Compaction scheduling cursors no longer live in the MANIFEST snapshot;
  // they persist through the job ledger instead (S4).

  // Save files
  for (int level = 0; level < config::kNumLevels; level++) {
    const std::vector<FileMetaData*>& files =
        LatestStagedVersion()->files_[level];
    for (size_t i = 0; i < files.size(); i++) {
      const FileMetaData* f = files[i];
      edit.AddFile(level, *f);
    }
  }

  std::string record;
  edit.EncodeTo(&record);
  Status s = log->AddRecord(record);
  if (s.ok() && !staged_versions_.empty()) {
    // The snapshot already contains the staged files. Carry their metadata
    // into the new descriptor before the covering edit and CURRENT switch.
    pending_metadata_.manifest_edit_id_ = latest_installed_edit_id_;
    pending_metadata_.next_l0_order_ = next_l0_order_;
    record.clear();
    pending_metadata_.EncodeTo(&record);
    s = log->AddRecord(record);
  }
  return s;
}

int VersionSet::NumLevelRuns(int level) const {
  return level == 0 ? current_->l0_runs_.size() : NumLevelFiles(level);
}

void VersionSet::NoteL0OrderUsed(uint64_t order) {
  if (order >= next_l0_order_) next_l0_order_ = order + 1;
}

void VersionSet::StampL0File(FileMetaData* file) {
  if (file->l0_run_id == 0) file->l0_run_id = file->number;
  if (file->l0_order_min == 0 || file->l0_order_max == 0) {
    file->l0_order_min = file->l0_order_max = AllocateL0Order();
  }
}

int VersionSet::NumLevelFiles(int level) const {
  assert(level >= 0);
  assert(level < config::kNumLevels);
  return current_->files_[level].size();
}

const char* VersionSet::LevelSummary(LevelSummaryStorage* scratch) const {
  // Update code if kNumLevels changes
  static_assert(config::kNumLevels == 7, "");
  std::snprintf(
      scratch->buffer, sizeof(scratch->buffer), "files[ %d %d %d %d %d %d %d ]",
      int(current_->files_[0].size()), int(current_->files_[1].size()),
      int(current_->files_[2].size()), int(current_->files_[3].size()),
      int(current_->files_[4].size()), int(current_->files_[5].size()),
      int(current_->files_[6].size()));
  return scratch->buffer;
}

uint64_t VersionSet::ApproximateOffsetOf(Version* v, const InternalKey& ikey) {
  uint64_t result = 0;
  for (int level = 0; level < config::kNumLevels; level++) {
    const std::vector<FileMetaData*>& files = v->files_[level];
    for (size_t i = 0; i < files.size(); i++) {
      if (icmp_.Compare(files[i]->largest, ikey) <= 0) {
        // Entire file is before "ikey", so just add the file size
        result += files[i]->file_size;
      } else if (icmp_.Compare(files[i]->smallest, ikey) > 0) {
        // Entire file is after "ikey", so ignore
        if (level > 0) {
          // Files other than level 0 are sorted by meta->smallest, so
          // no further files in this level will contain data for
          // "ikey".
          break;
        }
      } else {
        // "ikey" falls in the range for this table.  Add the
        // approximate offset of "ikey" within the table.
        Table* tableptr;
        Iterator* iter = table_cache_->NewIterator(
            ReadOptions(), files[i]->number, files[i]->file_size, &tableptr,
            spdk_env_);
        if (tableptr != nullptr) {
          result += tableptr->ApproximateOffsetOf(ikey.Encode());
        }
        delete iter;
      }
    }
  }
  return result;
}

void VersionSet::AddLiveFiles(std::set<uint64_t>* live) {
  for (Version* v = dummy_versions_.next_; v != &dummy_versions_;
       v = v->next_) {
    AddLiveFilesFromVersion(v, live);
  }
}

void VersionSet::SnapshotVersionsLocked(std::vector<Version*>* out) {
  for (Version* v = dummy_versions_.next_; v != &dummy_versions_;
       v = v->next_) {
    v->Ref();
    out->push_back(v);
  }
}

void VersionSet::AddLiveFilesFromVersion(const Version* v,
                                         std::set<uint64_t>* live) {
  for (const auto& files : v->files_) {
    for (const auto* file : files) {
      live->insert(file->number);
    }
  }
}

void VersionSet::AddLiveFilesFromVersions(const std::vector<Version*>& versions,
                                          std::set<uint64_t>* live) {
  for (const Version* v : versions) {
    AddLiveFilesFromVersion(v, live);
  }
}

void VersionSet::AddLiveFilesExcludingLocked(
    const std::unordered_set<const Version*>& seen, std::set<uint64_t>* live) {
  for (Version* v = dummy_versions_.next_; v != &dummy_versions_;
       v = v->next_) {
    if (!seen.contains(v)) {
      AddLiveFilesFromVersion(v, live);
    }
  }
}

FileSetAndMeta VersionSet::GetAllFilesMeta(DBImpl* version_registry_owner) {
  FileSetAndMeta ret;
  Version* const version = DurableVersion();
  ret.latest_edit_id = durable_edit_id_;
  ret.last_sequence = LastSequence();
  ret.gc_meta = version->GcMeta();
  ret.fileset.resize(config::kNumLevels);
  version->Ref();
  for (int level = 0; level < config::kNumLevels; ++level) {
    const std::vector<FileMetaData*>& files = version->files_[level];  // NOLINT
    for (auto* file : files) {
      auto& copy = ret.fileset[level].emplace_back();
      copy.refs = file->refs;
      copy.allowed_seeks = file->allowed_seeks;
      copy.number = file->number;
      copy.file_size = file->file_size;
      copy.smallest = file->smallest;
      copy.largest = file->largest;
      copy.l0_run_id = file->l0_run_id;
      copy.l0_tier = file->l0_tier;
      copy.l0_order_min = file->l0_order_min;
      copy.l0_order_max = file->l0_order_max;
      copy.bloom_for_L0 = std::atomic_load_explicit(&file->bloom_for_L0,
                                                    std::memory_order_acquire);
    }
  }
  DBImpl* registry_owner =
      version_registry_owner == nullptr ? owner_ : version_registry_owner;
  if (registry_owner == nullptr) {
    version->Unref();
    ret.remote_version = RpcObjectHandle{};
    return ret;
  }
  ret.remote_version =
      registry_owner->rpc_objects_.Register(version, RpcObjectKind::kVersion);
  return ret;
}

void VersionSet::AttachL0BloomIfMissing(
    uint64_t number, const std::shared_ptr<const L0BloomHolder>& holder) {
  if (!holder) return;
  for (auto* file : current_->files_[0]) {
    if (file->number != number) continue;
    auto installed = std::atomic_load_explicit(&file->bloom_for_L0,
                                               std::memory_order_acquire);
    if (!installed) {
      std::atomic_store_explicit(&file->bloom_for_L0, holder,
                                 std::memory_order_release);
      installed = holder;
    }
    RegisterL0Bloom(number, std::move(installed));
    break;
  }
}

void VersionSet::InstallFailoverFileset(const FileSetAndMeta& meta) {
  RollbackManifestBatch();
  std::unordered_map<uint64_t, std::shared_ptr<const L0BloomHolder>> prior_l0;
  prior_l0.reserve(current_->files_[0].size());
  for (const auto* file : current_->files_[0]) {
    auto holder = std::atomic_load_explicit(&file->bloom_for_L0,
                                            std::memory_order_acquire);
    if (holder) prior_l0.emplace(file->number, std::move(holder));
  }
  Builder builder(this, new Version(this));
  VersionEdit edit;
  const int nlevels = static_cast<int>(meta.fileset.size());
  for (int i = 0; i < config::kNumLevels && i < nlevels; i++) {
    for (const auto& file : meta.fileset[i]) {
      edit.AddFile(i, file);
      if (i == 0) {
        NoteL0OrderUsed(file.EffectiveL0OrderMax());
        auto& holder = edit.new_files_.back().second.bloom_for_L0;
        const auto prior = prior_l0.find(file.number);
        if (!holder && prior != prior_l0.end()) holder = prior->second;
      }
    }
  }
  SetLastSequence(meta.last_sequence);
  builder.Apply(&edit, &next_l0_order_);
  Version* v = new Version(this);
  builder.SaveTo(v);
  v->remote_version = RpcObjectHandle{};
  v->SetGcMeta(meta.gc_meta);
  std::unordered_set<uint64_t> live_l0;
  live_l0.reserve(v->files_[0].size());
  for (auto* file : v->files_[0]) {
    live_l0.insert(file->number);
    RegisterL0Bloom(file->number, file->bloom_for_L0);
  }
  l0_bloom_registry_.PruneToLive(live_l0);
  // AppendVersion bumps reservation_generation_ and clears the remote
  // reserved snapshot. Finalize must run after that, otherwise
  // OwnedUnreservedScore still sees the dead-slot jobs and writes
  // compaction_score_=0 into the live Version.
  AppendVersion(v);
  Finalize(current_);
}

Status VersionSet::ReservePromotionManifest(Env* target, uint64_t generation,
                                            uint64_t floor) {
  std::string manifest;
  int32_t version = -1;
  auto s = ReadCurrentFile(target, dbname_, generation, &manifest, &version);
  if (!s.ok()) return s;
  floor = std::max(next_file_number_, floor);
  s = NextManifestNumber(target, dbname_, &floor);
  if (!s.ok()) return s;
  if (floor >= UINT64_MAX - 1)
    return Status::Corruption("promotion file numbers exhausted");
  LeakDescriptorHandles();
  manifest_generation_ = generation;
  current_version_ = version;
  return ReserveTakeoverManifest(floor);
}

Status VersionSet::PersistPromotion(VersionEdit* edit, port::Mutex* mu) {
  if (descriptor_log_ || !manifest_file_number_ ||
      log_number_ >= next_file_number_)
    return Status::Corruption("invalid promotion MANIFEST reservation");
  edit->SetLogNumber(log_number_);
  const auto meta = current_->GcMeta();
  if (meta.vt_seq) edit->SetGcVersionBoundary({meta.vt_seq, 0, 0});
  bool did_sync = false;
  auto s = LogAndApply(edit, mu, true, &meta, &did_sync);
  if (s.ok() && !did_sync)
    return Status::IOError("promotion MANIFEST not synced");
  return s;
}

void VersionSet::LeakDescriptorHandles() {
  descriptor_log_ = nullptr;
  descriptor_file_ = nullptr;
  manifest_edit_bytes_ = 0;
}

void VersionSet::EvictCurrentSst() {
  if (table_cache_ == nullptr || current_ == nullptr) {
    return;
  }
  for (int level = 0; level < config::kNumLevels; ++level) {
    for (FileMetaData* f : current_->files_[level]) {
      table_cache_->Evict(f->number);
    }
  }
}

uint64_t VersionSet::MaxFileNumber() const {
  uint64_t max_n = 0;
  if (current_ == nullptr) {
    return 0;
  }
  for (int level = 0; level < config::kNumLevels; ++level) {
    for (FileMetaData* f : current_->files_[level]) {
      if (f->number > max_n) {
        max_n = f->number;
      }
    }
  }
  return max_n;
}

Status VersionSet::CollectDataBlocksUsed(
    const std::vector<std::vector<FileMetaData>>& fileset,
    std::vector<uint64_t>* used_blocks) {
  if (spdk_env_ == nullptr || table_cache_ == nullptr ||
      used_blocks == nullptr) {
    return Status::OK();
  }
  used_blocks->clear();
  const int storage_slot = options_->which_copy;
  const uint64_t pool_block_limit = spdk_env_->GetDataBlockCount(storage_slot);
  for (const auto& l : fileset) {
    for (const auto& f : l) {
      RandomAccessFile* raf = nullptr;
      Status s = spdk_env_->NewRandomAccessFile(
          TableFileName(dbname_, f.number), &raf, storage_slot);
      if (!s.ok()) {
        return s;
      }
      uint64_t file_size = f.file_size;
      if (file_size == 0) {
        file_size = raf->GetSize();
      }
      delete raf;

      s = CollectFileDataBlockOffsets(table_cache_, f.number, file_size,
                                      storage_slot, pool_block_limit,
                                      used_blocks);
      if (!s.ok()) return s;
    }
  }
  return Status::OK();
}

Status VersionSet::ReportDataBlocksUsed(
    const std::vector<uint64_t>& used_blocks) {
  if (spdk_env_ == nullptr) {
    return Status::OK();
  }
  return spdk_env_->ReportDataBlockUsed(used_blocks);
}

Status VersionSet::ReportCurrentDataBlocksUsed() {
  if (spdk_env_ == nullptr || table_cache_ == nullptr || current_ == nullptr) {
    return Status::OK();
  }
  std::vector<std::vector<FileMetaData>> fileset(config::kNumLevels);
  for (int level = 0; level < config::kNumLevels; ++level) {
    fileset[level].reserve(current_->files_[level].size());
    for (FileMetaData* f : current_->files_[level]) {
      fileset[level].push_back(*f);
    }
  }
  std::vector<uint64_t> used_blocks;
  Status s = CollectDataBlocksUsed(fileset, &used_blocks);
  if (!s.ok()) {
    return s;
  }
  return ReportDataBlocksUsed(used_blocks);
}

int64_t VersionSet::NumLevelBytes(int level) const {
  assert(level >= 0);
  assert(level < config::kNumLevels);
  return TotalFileSize(current_->files_[level]);
}

int64_t VersionSet::MaxNextLevelOverlappingBytes() {
  int64_t result = 0;
  std::vector<FileMetaData*> overlaps;
  for (int level = 1; level < config::kNumLevels - 1; level++) {
    for (size_t i = 0; i < current_->files_[level].size(); i++) {
      const FileMetaData* f = current_->files_[level][i];
      current_->GetOverlappingInputs(level + 1, &f->smallest, &f->largest,
                                     &overlaps);
      const int64_t sum = TotalFileSize(overlaps);
      if (sum > result) {
        result = sum;
      }
    }
  }
  return result;
}

// Stores the minimal range that covers all entries in inputs in
// *smallest, *largest.
// REQUIRES: inputs is not empty
bool VersionSet::GetRange(const std::vector<FileMetaData*>& inputs,
                          InternalKey* smallest, InternalKey* largest) {
  smallest->Clear();
  largest->Clear();
  if (inputs.empty()) {
    return true;
  }
  bool started = false;
  for (size_t i = 0; i < inputs.size(); i++) {
    FileMetaData* f = inputs[i];
    if (!FileMetaDataKeysValid(f)) {
      thread_safe_print::ThreadSafePrintLineToAllert(
          "GetRange: FileMetaData smallest/largest storage is corrupt");
      smallest->Clear();
      largest->Clear();
      return false;
    }
    if (!started) {
      *smallest = f->smallest;
      *largest = f->largest;
      started = true;
    } else {
      if (icmp_.Compare(f->smallest, *smallest) < 0) {
        *smallest = f->smallest;
      }
      if (icmp_.Compare(f->largest, *largest) > 0) {
        *largest = f->largest;
      }
    }
  }
  return started;
}

// Stores the minimal range that covers all entries in inputs1 and inputs2
// in *smallest, *largest.
// REQUIRES: inputs is not empty
bool VersionSet::GetRange2(const std::vector<FileMetaData*>& inputs1,
                           const std::vector<FileMetaData*>& inputs2,
                           InternalKey* smallest, InternalKey* largest) {
  std::vector<FileMetaData*> all = inputs1;
  all.insert(all.end(), inputs2.begin(), inputs2.end());
  return GetRange(all, smallest, largest);
}

Iterator* VersionSet::MakeInputIterator(Compaction* c) {
  ReadOptions options;
  options.verify_checksums = options_->paranoid_checks;
  options.fill_cache = false;

  std::vector<Iterator*> list;
  auto add_concatenating = [&](const std::vector<FileMetaData*>& files) {
    list.push_back(NewTwoLevelIterator(
        new Version::LevelFileNumIterator(icmp_, &files), &GetFileIterator,
        table_cache_, options, owner_, spdk_env_, -1, &icmp_));
  };
  if (c->level() == 0) {
    for (const auto& run : c->l0_input_runs_) {
      if (run.size() == 1) {
        const auto* file = run.front();
        list.push_back(table_cache_->NewIterator(
            options, file->number, file->file_size, nullptr, spdk_env_));
      } else {
        add_concatenating(run);
      }
    }
  } else if (!c->inputs_[0].empty()) {
    add_concatenating(c->inputs_[0]);
  }
  if (!c->inputs_[1].empty()) add_concatenating(c->inputs_[1]);
  return NewMergingIterator(&icmp_, list.data(), list.size());
}

class VersionSet::PickCompactionLock {
 public:
  using Clock = std::chrono::steady_clock;

  PickCompactionLock(port::Mutex* mutex, bool trace)
      : mutex_(mutex),
        trace_(trace),
        started_(trace ? Clock::now() : Clock::time_point{}) {}

  void Unlock() NO_THREAD_SAFETY_ANALYSIS {
    if (mutex_ == nullptr) return;
    if (trace_) unlocked_at_ = Clock::now();
    mutex_->Unlock();
  }

  void Lock() NO_THREAD_SAFETY_ANALYSIS {
    if (mutex_ == nullptr) return;
    mutex_->Lock();
    if (trace_) unlocked_ += Clock::now() - unlocked_at_;
  }

  Clock::duration* UnlockedDuration() { return trace_ ? &unlocked_ : nullptr; }

  uint64_t HeldMicros() const {
    return std::chrono::duration_cast<std::chrono::microseconds>(
               Clock::now() - started_ - unlocked_)
        .count();
  }

 private:
  port::Mutex* const mutex_;
  const bool trace_;
  const Clock::time_point started_;
  Clock::time_point unlocked_at_;
  Clock::duration unlocked_{};
};

NO_THREAD_SAFETY_ANALYSIS Compaction* VersionSet::PickCompaction() {
  return PickCompaction(owner_ != nullptr ? &owner_->mutex_ : nullptr);
}

NO_THREAD_SAFETY_ANALYSIS Compaction* VersionSet::PickCompaction(
    port::Mutex* mutex) {
  const bool trace = owner_ != nullptr && owner_->enable_compaction_trace_;
  PickCompactionLock lock(mutex, trace);
  const auto record_lock_hold = gsl::finally([&] {
    if (trace) {
      owner_->mutex_.AssertHeld();
      owner_->elsm_pick_lock_hold_micros_ += lock.HeldMicros();
      ++owner_->elsm_pick_lock_hold_count_;
    }
  });
  if (reservation_table_ == nullptr) {
    thread_safe_print::ThreadSafePrintLineToStdErr(
        "compaction reservation table is not configured");
    std::abort();
  }
  if (!ThisProcessPlansCompactions()) {
    if (trace) {
      thread_safe_print::ThreadSafePrintLineToStdErr(
          "elsm_pick result=no_plan");
    }
    return nullptr;
  }
  if (owner_ != nullptr) {
    const char* reason = nullptr;
    if (owner_->ShouldSkipNewReservation(&reason)) {
      owner_->MaybeLogFailClosed(reason);
      return nullptr;
    }
    owner_->MaybeLogFailClosed(nullptr);
    if (owner_->ConsumeYieldNextPick()) {
      return nullptr;
    }
  }

  Version* v = current_;
  v->Ref();
  const CompactionPickSnapshot snapshot{
      v,
      owner_ != nullptr
          ? owner_->storage_failover_epoch_.load(std::memory_order_acquire)
          : 0,
      owner_ != nullptr ? owner_->storage_freeze_transition_id_.load(
                              std::memory_order_acquire)
                        : 0,
      owner_ != nullptr ? owner_->CurrentAuthorityEpoch() : 1,
      owner_ != nullptr ? owner_->CurrentMembershipEpoch() : 1};
  const auto score_inputs = CaptureScoreInputs();
  lock.Unlock();

  // One admission token may walk levels by OwnedUnreservedScore (L0 global
  // if this owner has a seed; L1+ fair-share of MaxBytes). A single failed
  // layer no longer burns the token.
  struct LevelCand {
    int level;
    double score;
  };
  std::vector<LevelCand> candidates;
  candidates.reserve(config::kNumLevels - 1);
  for (int level = 0; level < config::kNumLevels - 1; ++level) {
    const double score = OwnedUnreservedScore(v, level, score_inputs);
    if (score >= 1.0) {
      candidates.push_back({level, score});
    }
  }
  std::sort(candidates.begin(), candidates.end(),
            [](const LevelCand& a, const LevelCand& b) {
              if (a.score != b.score) {
                return a.score > b.score;
              }
              return a.level < b.level;
            });

  lock.Lock();

  Compaction* picked = nullptr;
  if (candidates.empty()) {
    if (owner_ != nullptr && owner_->enable_compaction_trace_) {
      owner_->elsm_pick_score_low_.fetch_add(1, std::memory_order_relaxed);
      thread_safe_print::ThreadSafePrintLineToStdErr(
          "elsm_pick result=score_low score=", v->compaction_score_,
          " level=", v->compaction_level_,
          " l0=", static_cast<int>(v->files_[0].size()));
    }
  } else {
    for (const LevelCand& cand : candidates) {
      const int level = cand.level;
      std::vector<CompactionSeed> available;
      CollectAvailableOwnedSeeds(v, level, &available);
      if (available.empty()) {
        if (owner_ != nullptr && owner_->enable_compaction_trace_) {
          owner_->elsm_pick_all_reserved_.fetch_add(1,
                                                    std::memory_order_relaxed);
          thread_safe_print::ThreadSafePrintLineToStdErr(
              "elsm_pick result=all_reserved level=", level,
              " score=", cand.score,
              " l0=", static_cast<int>(v->files_[0].size()));
        }
        continue;
      }
      bool stop_pick = false;
      Compaction* c =
          PickCompactionForShard(snapshot, level, available, lock, &stop_pick);
      if (c != nullptr) {
        picked = c;
        break;
      }
      if (stop_pick) {
        break;
      }
      if (owner_ != nullptr && owner_->enable_compaction_trace_) {
        owner_->elsm_pick_shard_null_.fetch_add(1, std::memory_order_relaxed);
        thread_safe_print::ThreadSafePrintLineToStdErr(
            "elsm_pick result=shard_null level=", level,
            " avail=", static_cast<int>(available.size()),
            " l0=", static_cast<int>(v->files_[0].size()));
      }
    }
    Finalize(current_);
  }

  v->Unref();
  return picked;
}

NO_THREAD_SAFETY_ANALYSIS Compaction* VersionSet::PickCompactionForShard(
    const CompactionPickSnapshot& snapshot, int level,
    const std::vector<CompactionSeed>& seeds, PickCompactionLock& lock,
    bool* stop_pick) {
  assert(!seeds.empty());
  Version* const v = snapshot.version;
  const bool trace = owner_ != nullptr && owner_->enable_compaction_trace_;

  // Rank shards by unreserved debt inside this level only: L0 counts files,
  // L1+ counts bytes. Biggest debt wins; ties take the smaller shard id via
  // the ascending scan.
  uint64_t shard_debt[kPlannerShardCount] = {};
  for (const CompactionSeed& seed : seeds) {
    if (level == 0 ? !ThisProcessOwnsL0Seed(seed)
                   : !ThisProcessOwnsShard(seed.shard_id)) {
      continue;
    }
    if (level == 0) {
      shard_debt[seed.shard_id] += seed.files.size();
    } else {
      uint64_t bytes = 0;
      for (const FileMetaData* f : seed.files) {
        bytes += static_cast<uint64_t>(f->file_size);
      }
      shard_debt[seed.shard_id] += bytes;
    }
  }
  std::vector<uint32_t> ranked;
  ranked.reserve(kPlannerShardCount);
  for (uint32_t candidate = 0; candidate < kPlannerShardCount; ++candidate) {
    if (shard_debt[candidate] == 0) {
      continue;
    }
    if (ShardIsBlocked(level, candidate)) {
      continue;
    }
    ranked.push_back(candidate);
  }
  std::sort(ranked.begin(), ranked.end(), [&](uint32_t a, uint32_t b) {
    if (shard_debt[a] != shard_debt[b]) {
      return shard_debt[a] > shard_debt[b];
    }
    return a < b;
  });
  if (ranked.empty()) {
    if (owner_ != nullptr && owner_->enable_compaction_trace_) {
      owner_->elsm_pick_no_owned_.fetch_add(1, std::memory_order_relaxed);
      thread_safe_print::ThreadSafePrintLineToStdErr(
          "elsm_pick result=no_owned level=", level,
          " seeds=", static_cast<int>(seeds.size()));
    }
    return nullptr;
  }

  // One admission token may walk every owned shard and every seed after
  // the cursor. A single reserve/overlap miss must not burn the token.
  for (uint32_t shard : ranked) {
    std::vector<CompactionSeed> shard_seeds;
    for (const CompactionSeed& seed : seeds) {
      if (seed.shard_id == shard &&
          (level == 0 ? ThisProcessOwnsL0Seed(seed)
                      : ThisProcessOwnsShard(seed.shard_id))) {
        shard_seeds.push_back(seed);
      }
    }
    std::sort(shard_seeds.begin(), shard_seeds.end(),
              [](const CompactionSeed& a, const CompactionSeed& b) {
                return a.largest_encoded < b.largest_encoded;
              });
    if (shard_seeds.empty()) {
      continue;
    }
    const int idx =
        PickSeedIndexAfterCursor(shard_seeds, shard_cursors_[shard]);
    if (idx < 0) {
      continue;
    }
    for (size_t n = 0; n < shard_seeds.size(); ++n) {
      const CompactionSeed& seed =
          shard_seeds[(static_cast<size_t>(idx) + n) % shard_seeds.size()];
      bool seed_reserved = false;
      for (const FileMetaData* f : seed.files) {
        if (FileIsReserved(f->number)) {
          seed_reserved = true;
          break;
        }
      }
      if (seed_reserved || seed.files.empty()) continue;
      bool keys_ok = true;
      for (const FileMetaData* f : seed.files) {
        if (!FileMetaDataKeysValid(f)) {
          keys_ok = false;
          break;
        }
      }
      if (!keys_ok) {
        thread_safe_print::ThreadSafePrintLineToAllert(
            "PickCompactionForShard: skip seed with corrupt FileMetaData keys");
        continue;
      }
      auto c = std::unique_ptr<Compaction>(
          new Compaction(options_, level, seed.is_l0_intra ? 0 : -1));
      c->output_l0_tier_ = seed.output_l0_tier;
      c->input_l0_order_min_ = seed.l0_order_min;
      c->input_l0_order_max_ = seed.l0_order_max;
      c->planner_shard_id_ = shard;
      c->inputs_[0] = seed.files;
      c->input_version_ = v;
      v->Ref();

      const auto remote_intervals = type == kMain
                                        ? std::vector<ClosedInterval>{}
                                        : remote_reserved_intervals_;
      lock.Unlock();
      ReserveRequest request;
      request.epoch = snapshot.authority_epoch;
      request.membership_epoch = snapshot.membership_epoch;
      request.shard_id = shard;
      request.owner_node_id = self_node_id_.load(std::memory_order_relaxed);
      request.source_level = level;
      request.is_l0_intra = c->is_l0_intra();
      request.output_write.level = -1;
      request.grandparent_read.level = -1;

      InternalKey smallest, largest;
      InternalKey source_upper;
      bool seed_conflict = false;
      const auto setup_start = trace ? std::chrono::steady_clock::now()
                                     : std::chrono::steady_clock::time_point{};
      bool valid = GetRange(c->inputs_[0], &smallest, &largest);
      if (valid) {
        const ClosedInterval seed_src{smallest.user_key().ToString(),
                                      largest.user_key().ToString(), level,
                                      false, request.is_l0_intra};
        seed_conflict =
            type == kMain ? reservation_table_->IntervalConflicts(seed_src)
                          : RemoteIntervalConflicts(seed_src, remote_intervals);
        if (!seed_conflict) {
          if (level == 0 && !request.is_l0_intra) {
            v->GetOverlappingInputs(0, &smallest, &largest, &c->inputs_[0]);
          }
          SetupOtherInputs(c.get(), /*advance_cursor=*/false);
          if (trace) {
            owner_->elsm_setup_count_.fetch_add(1, std::memory_order_relaxed);
            owner_->elsm_setup_micros_.fetch_add(
                std::chrono::duration_cast<std::chrono::microseconds>(
                    std::chrono::steady_clock::now() - setup_start)
                    .count(),
                std::memory_order_relaxed);
          }
          valid = GetRange(c->inputs_[0], &smallest, &source_upper);
        } else {
          valid = false;
        }
      }
      if (valid) {
        request.source_write = {smallest.user_key().ToString(),
                                source_upper.user_key().ToString(), level,
                                false, request.is_l0_intra};
        if (!c->inputs_[1].empty()) {
          valid = GetRange(c->inputs_[1], &smallest, &largest);
          if (valid) {
            request.output_write = {smallest.user_key().ToString(),
                                    largest.user_key().ToString(), level + 1,
                                    false};
          }
        }
        if (valid && !c->grandparents_.empty()) {
          valid = GetRange(c->grandparents_, &smallest, &largest);
          if (valid) {
            request.grandparent_read = {smallest.user_key().ToString(),
                                        largest.user_key().ToString(),
                                        level + 2, true};
          }
        }
        request.source_input_count =
            static_cast<uint32_t>(c->inputs_[0].size());
        request.input_files.reserve(c->inputs_[0].size() +
                                    c->inputs_[1].size());
        for (const auto& input : c->inputs_) {
          for (const FileMetaData* file : input) {
            request.input_files.push_back(file->number);
          }
        }
      }
      lock.Lock();
      if (source_upper.Usable()) {
        shard_cursors_[shard] = source_upper.Encode().ToString();
      }
      if (seed_conflict) {
        if (trace) {
          owner_->elsm_pick_overlap_interval_.fetch_add(
              1, std::memory_order_relaxed);
          thread_safe_print::ThreadSafePrintLineToStdErr(
              "elsm_pick result=overlap_interval level=", level,
              " shard=", shard);
        }
        continue;
      }
      if (!valid) continue;

      bool overlap_reserved = false;
      for (const auto& input : c->inputs_) {
        for (const FileMetaData* f : input) {
          if (FileIsReserved(f->number)) {
            overlap_reserved = true;
            break;
          }
        }
        if (overlap_reserved) {
          break;
        }
      }
      if (overlap_reserved) {
        if (trace) {
          owner_->elsm_pick_overlap_reserved_.fetch_add(
              1, std::memory_order_relaxed);
          thread_safe_print::ThreadSafePrintLineToStdErr(
              "elsm_pick result=overlap_reserved level=", level,
              " shard=", shard);
        }
        continue;
      }

      const bool interval_conflict =
          type == kMain
              ? reservation_table_->IntervalConflicts(request.source_write) ||
                    reservation_table_->IntervalConflicts(
                        request.output_write) ||
                    reservation_table_->IntervalConflicts(
                        request.grandparent_read)
              : RequestConflictsRemote(request);
      if (interval_conflict) {
        if (trace) {
          owner_->elsm_pick_overlap_interval_.fetch_add(
              1, std::memory_order_relaxed);
          thread_safe_print::ThreadSafePrintLineToStdErr(
              "elsm_pick result=overlap_interval level=", level,
              " shard=", shard);
        }
        continue;
      }
      if (owner_ == nullptr) {
        if (current_ == v || CompactionInputsAreLive(request))
          return c.release();
        continue;
      }

      Status reserve_status;
      bool stale_mirror = false;
      uint64_t reserve_us = 0;
      if (type == kMain) {
        const auto reserve_start = std::chrono::steady_clock::now();
        reserve_status = owner_->TryReserveCompactionLocked(
            &request, snapshot.storage_epoch, snapshot.storage_transition, v);
        if (reserve_status.ok()) {
          lock.Unlock();
          reserve_status = owner_->authority_->PersistReserve(request);
          lock.Lock();
          if (!reserve_status.ok()) {
            owner_->NotifyProtectionDrainLocked();
            if (!reserve_status.IsNotFound() &&
                !reserve_status.IsInvalidArgument()) {
              owner_->RecordBackgroundError(reserve_status);
            }
          }
        }
        reserve_us = static_cast<uint64_t>(
            std::chrono::duration_cast<std::chrono::microseconds>(
                std::chrono::steady_clock::now() - reserve_start)
                .count());
      } else {
        const Status state = owner_->CheckCompactionReservationState(
            request, snapshot.storage_epoch, snapshot.storage_transition);
        if (!state.ok()) {
          *stop_pick = true;
          return nullptr;
        }
        ReserveCompactionArg rpc_arg;
        rpc_arg.set_epoch(request.epoch);
        rpc_arg.set_membership_epoch(request.membership_epoch);
        rpc_arg.set_job_id(request.job_id);
        rpc_arg.set_attempt(request.attempt);
        rpc_arg.set_shard_id(request.shard_id);
        rpc_arg.set_owner_node_id(request.owner_node_id);
        rpc_arg.set_source_level(request.source_level);
        rpc_arg.set_is_l0_intra(request.is_l0_intra);
        rpc_arg.set_source_input_count(request.source_input_count);
        for (uint64_t file_number : request.input_files) {
          rpc_arg.add_input_files(file_number);
        }
        rpc_arg.set_source_lo(request.source_write.lo);
        rpc_arg.set_source_hi(request.source_write.hi);
        if (request.output_write.level >= 0) {
          rpc_arg.set_output_lo(request.output_write.lo);
          rpc_arg.set_output_hi(request.output_write.hi);
          rpc_arg.set_output_level(request.output_write.level);
        } else {
          rpc_arg.set_output_level(-1);
        }
        if (request.grandparent_read.level >= 0) {
          rpc_arg.set_grandparent_lo(request.grandparent_read.lo);
          rpc_arg.set_grandparent_hi(request.grandparent_read.hi);
          rpc_arg.set_grandparent_level(request.grandparent_read.level);
        } else {
          rpc_arg.set_grandparent_level(-1);
        }
        ReserveCompactionReply rpc_reply;
        lock.Unlock();
        const auto reserve_start = std::chrono::steady_clock::now();
        const auto call = XZ_GRPC_SYNC_CALL(owner_->grpc_to_db_manager_node,
                                            ReserveCompaction, rpc_arg);
        reserve_us = static_cast<uint64_t>(
            std::chrono::duration_cast<std::chrono::microseconds>(
                std::chrono::steady_clock::now() - reserve_start)
                .count());
        if (trace) {
          owner_->elsm_reserve_rpc_count_.fetch_add(1,
                                                    std::memory_order_relaxed);
          owner_->elsm_reserve_rpc_micros_.fetch_add(reserve_us,
                                                     std::memory_order_relaxed);
        }
        lock.Lock();
        if (!call->GetStatus()->ok()) {
          reserve_status = Status::IOError(call->GetStatus()->error_message());
        } else {
          call->GetReplyMove(rpc_reply);
          ApplyReservedFileSnapshot(rpc_reply);
          request.window = {rpc_reply.preserve_tombstones(),
                            rpc_reply.window_min_cutoff()};
          if (!rpc_reply.status().empty()) {
            stale_mirror = IsStaleMirrorReserveStatus(rpc_reply.status());
            if (IsStaleEpochStatus(rpc_reply.status())) {
              membership_confirmed_.store(false, std::memory_order_release);
              if (owner_ != nullptr) {
                owner_->elsm_stale_epoch_.fetch_add(1,
                                                    std::memory_order_relaxed);
              }
            }
            if (rpc_reply.status().find("Aborted:") != std::string::npos ||
                rpc_reply.status().find("fail closed") != std::string::npos) {
              reserve_status = Status::Aborted(rpc_reply.status());
            } else {
              reserve_status = Status::IOError(rpc_reply.status());
            }
          } else {
            request.job_id = rpc_reply.job_id();
            reserve_status = Status::OK();
          }
        }
      }
      if (!reserve_status.ok()) {
        if (reserve_status.IsAborted()) {
          *stop_pick = true;
          return nullptr;
        }
        if (trace) {
          if (stale_mirror) {
            owner_->elsm_pick_stale_mirror_.fetch_add(
                1, std::memory_order_relaxed);
            thread_safe_print::ThreadSafePrintLineToStdErr(
                "elsm_pick result=not_live level=", level, " shard=", shard);
          } else {
            owner_->elsm_pick_reserve_fail_.fetch_add(
                1, std::memory_order_relaxed);
            thread_safe_print::ThreadSafePrintLineToStdErr(
                "elsm_pick result=reserve_fail level=", level, " shard=", shard,
                " err=", reserve_status.ToString());
          }
        }
        if (stale_mirror) {
          // Same stale Version: more seeds only repeat not-live RPCs.
          if (current_ == v) BlockShard(level, shard);
          *stop_pick = true;
          return nullptr;
        }
        continue;
      }

      {
        bool all_live =
            snapshot.storage_epoch == owner_->storage_failover_epoch_.load(
                                          std::memory_order_acquire) &&
            snapshot.storage_transition ==
                owner_->storage_freeze_transition_id_.load(
                    std::memory_order_acquire) &&
            !owner_->storage_failover_frozen_.load(std::memory_order_acquire);
        if (all_live && current_ != c->input_version_) {
          std::unordered_set<uint64_t> remaining(request.input_files.begin(),
                                                 request.input_files.end());
          for (int which = 0; which < 2 && !remaining.empty(); ++which) {
            if (c->inputs_[which].empty()) continue;
            for (const auto* file : current_->files_[level + which]) {
              remaining.erase(file->number);
            }
          }
          all_live = remaining.empty();
        }
        if (!all_live) {
          if (trace) {
            owner_->elsm_pick_stale_mirror_.fetch_add(
                1, std::memory_order_relaxed);
            thread_safe_print::ThreadSafePrintLineToStdErr(
                "elsm_pick result=stale_mirror level=", level, " shard=", shard,
                " job=", request.job_id);
          }
          if (type == kMain) {
            const Status release = owner_->PersistCompactionReleaseLocked(
                request.job_id, request.attempt, false, kInvalidPlannerShard,
                Slice(), lock.UnlockedDuration());
            if (!release.ok() && !release.IsNotFound()) {
              owner_->RecordBackgroundError(release);
            }
          } else {
            const uint64_t authority_epoch =
                owner_->authority_epoch_.load(std::memory_order_acquire);
            const uint64_t membership_epoch = owner_->CurrentMembershipEpoch();
            lock.Unlock();
            owner_->SendAbortCompactionRpc(request.job_id, request.attempt,
                                           authority_epoch, membership_epoch);
            lock.Lock();
          }
          if (current_ == v) BlockShard(level, shard);
          *stop_pick = true;
          return nullptr;
        }
      }

      c->window_protection_ = request.window;
      c->reservation_job_id_ = request.job_id;
      c->reservation_attempt_ = request.attempt;
      c->auth_reserve_us_ = reserve_us;
      c->auth_wall_start_us_ = static_cast<uint64_t>(
          std::chrono::duration_cast<std::chrono::microseconds>(
              std::chrono::steady_clock::now().time_since_epoch())
              .count());
      if (trace) {
        owner_->elsm_pick_ok_.fetch_add(1, std::memory_order_relaxed);
        thread_safe_print::ThreadSafePrintLineToStdErr(
            "elsm_pick result=ok level=", level, " shard=", shard,
            " job=", request.job_id,
            " in0=", static_cast<int>(c->inputs_[0].size()),
            " in1=", static_cast<int>(c->inputs_[1].size()));
        thread_safe_print::ThreadSafePrintLineToStdErr(
            "elsm_job job_id=", request.job_id, " attempt=", request.attempt,
            " shard=", shard,
            " owner=", self_node_id_.load(std::memory_order_relaxed),
            " level=", level, " phase=reserve");
      }
      owner_->doing_compaction[level]->fetch_add(1);
      if (!c->is_l0_intra() && level + 1 < config::kNumLevels) {
        owner_->doing_compaction[level + 1]->fetch_add(1);
      }
      return c.release();
    }
    if (current_ == v) BlockShard(level, shard);
  }
  return nullptr;
}

// Module 7 (S5): shadow variant of the post-seed half of
// PickCompactionForShard. No Reserve, no cursor advance.
Compaction* VersionSet::BuildShadowCompaction(int level, uint32_t shard,
                                              const CompactionSeed& seed) {
  Compaction* c = new Compaction(options_, level, seed.is_l0_intra ? 0 : -1);
  c->planner_shard_id_ = shard;
  c->inputs_[0] = seed.files;
  c->input_version_ = current_;
  c->input_version_->Ref();

  if (level == 0 && !c->is_l0_intra()) {
    InternalKey smallest, largest;
    if (!GetRange(c->inputs_[0], &smallest, &largest)) {
      delete c;
      return nullptr;
    }
    current_->GetOverlappingInputs(0, &smallest, &largest, &c->inputs_[0]);
    assert(!c->inputs_[0].empty());
  }

  SetupOtherInputs(c, /*advance_cursor=*/false);
  return c;
}

// Finds the largest key in a vector of files. Returns true if files is not
// empty.
bool FindLargestKey(const InternalKeyComparator& icmp,
                    const std::vector<FileMetaData*>& files,
                    InternalKey* largest_key) {
  if (files.empty()) {
    return false;
  }
  bool started = false;
  for (size_t i = 0; i < files.size(); ++i) {
    FileMetaData* f = files[i];
    if (!FileMetaDataKeysValid(f)) {
      continue;
    }
    if (!started) {
      *largest_key = f->largest;
      started = true;
    } else if (icmp.Compare(f->largest, *largest_key) > 0) {
      *largest_key = f->largest;
    }
  }
  return started;
}

// Finds minimum file b2=(l2, u2) in level file for which l2 > u1 and
// user_key(l2) = user_key(u1)
FileMetaData* FindSmallestBoundaryFile(
    const InternalKeyComparator& icmp,
    const std::vector<FileMetaData*>& level_files,
    const InternalKey& largest_key) {
  const Comparator* user_cmp = icmp.user_comparator();
  FileMetaData* smallest_boundary_file = nullptr;
  for (size_t i = 0; i < level_files.size(); ++i) {
    FileMetaData* f = level_files[i];
    if (!FileMetaDataKeysValid(f)) {
      continue;
    }
    if (icmp.Compare(f->smallest, largest_key) > 0 &&
        user_cmp->Compare(f->smallest.user_key(), largest_key.user_key()) ==
            0) {
      if (smallest_boundary_file == nullptr ||
          icmp.Compare(f->smallest, smallest_boundary_file->smallest) < 0) {
        smallest_boundary_file = f;
      }
    }
  }
  return smallest_boundary_file;
}

// Extracts the largest file b1 from |compaction_files| and then searches for a
// b2 in |level_files| for which user_key(u1) = user_key(l2). If it finds such a
// file b2 (known as a boundary file) it adds it to |compaction_files| and then
// searches again using this new upper bound.
//
// If there are two blocks, b1=(l1, u1) and b2=(l2, u2) and
// user_key(u1) = user_key(l2), and if we compact b1 but not b2 then a
// subsequent get operation will yield an incorrect result because it will
// return the record from b2 in level i rather than from b1 because it searches
// level by level for records matching the supplied user key.
//
// parameters:
//   in     level_files:      List of files to search for boundary files.
//   in/out compaction_files: List of files to extend by adding boundary files.
void AddBoundaryInputs(const InternalKeyComparator& icmp,
                       const std::vector<FileMetaData*>& level_files,
                       std::vector<FileMetaData*>* compaction_files) {
  InternalKey largest_key;

  // Quick return if compaction_files is empty.
  if (!FindLargestKey(icmp, *compaction_files, &largest_key)) {
    return;
  }

  bool continue_searching = true;
  while (continue_searching) {
    FileMetaData* smallest_boundary_file =
        FindSmallestBoundaryFile(icmp, level_files, largest_key);

    // If a boundary file was found advance largest_key, otherwise we're done.
    if (smallest_boundary_file != NULL) {
      compaction_files->push_back(smallest_boundary_file);
      largest_key = smallest_boundary_file->largest;
    } else {
      continue_searching = false;
    }
  }
}

bool VersionSet::CompactionInputsAreLive(const ReserveRequest& req) const {
  const auto source_end = req.input_files.begin() + req.source_input_count;
  std::unordered_set<uint64_t> source(req.input_files.begin(), source_end);
  if (source.size() != req.source_input_count) return false;
  const auto* cmp = icmp_.user_comparator();
  const Slice lo(req.source_write.lo);
  const Slice hi(req.source_write.hi);
  const bool check_l0_overlap = req.source_level == 0 && !req.is_l0_intra;
  for (const FileMetaData* file : current_->files_[req.source_level]) {
    if (source.erase(file->number)) {
      if (!FileMetaDataKeysValid(file) ||
          cmp->Compare(file->smallest.user_key(), lo) < 0 ||
          cmp->Compare(file->largest.user_key(), hi) > 0) {
        return false;
      }
      if (source.empty() && !check_l0_overlap) break;
    } else if (check_l0_overlap && FileMetaDataKeysValid(file) &&
               UserKeyIntervalsOverlap(cmp, file->smallest.user_key(),
                                       file->largest.user_key(), lo, hi)) {
      return false;
    }
  }
  if (!source.empty()) return false;
  if (req.is_l0_intra) return source_end == req.input_files.end();

  const int output_level = req.source_level + 1;
  const InternalKey start(lo, kMaxSequenceNumber, kValueTypeForSeek);
  const InternalKey end(hi, 0, kTypeDeletion);
  std::vector<FileMetaData*> overlaps;
  current_->GetOverlappingInputs(output_level, &start, &end, &overlaps);
  AddBoundaryInputs(icmp_, current_->files_[output_level], &overlaps);
  if (overlaps.size() != req.input_files.size() - req.source_input_count) {
    return false;
  }
  std::unordered_set<uint64_t> output(source_end, req.input_files.end());
  for (const FileMetaData* file : overlaps) {
    if (!output.erase(file->number)) return false;
  }
  return output.empty();
}

void VersionSet::SetupOtherInputs(Compaction* c, bool advance_cursor) {
  const int level = c->level();
  Version* const v = c->input_version_;
  assert(v != nullptr);
  InternalKey smallest, largest;

  if (!c->is_l0_intra()) {
    AddBoundaryInputs(icmp_, v->files_[level], &c->inputs_[0]);
  }
  if (!GetRange(c->inputs_[0], &smallest, &largest)) return;

  if (!c->is_l0_intra()) {
    SetupNextLevelInputs(c, &smallest, &largest);
  }
  if (level == 0) {
    auto runs = BuildL0Runs(icmp_, c->inputs_[0]);
    std::stable_sort(runs.begin(), runs.end(),
                     [](const L0Run& a, const L0Run& b) {
                       return std::tie(a.order_min, a.run_id) <
                              std::tie(b.order_min, b.run_id);
                     });
    for (auto& run : runs) c->l0_input_runs_.push_back(std::move(run.files));
  }

  // Advance the shard cursor when picking the job, so failed jobs do not
  // repeatedly select the same key range.
  if (advance_cursor && c->planner_shard_id_ != kInvalidPlannerShard) {
    shard_cursors_[c->planner_shard_id_] = largest.Encode().ToString();
  }
}

void VersionSet::SetupNextLevelInputs(Compaction* c, InternalKey* smallest,
                                      InternalKey* largest) {
  const int level = c->level();
  Version* const v = c->input_version_;
  v->GetOverlappingInputs(level + 1, smallest, largest, &c->inputs_[1]);
  AddBoundaryInputs(icmp_, v->files_[level + 1], &c->inputs_[1]);

  // Get entire range covered by compaction
  InternalKey all_start, all_limit;
  if (!GetRange2(c->inputs_[0], c->inputs_[1], &all_start, &all_limit)) {
    return;
  }

  // See if we can grow the number of inputs in "level" without
  // changing the number of "level+1" files we pick up.
  if (!c->inputs_[1].empty()) {
    std::vector<FileMetaData*> expanded0;
    v->GetOverlappingInputs(level, &all_start, &all_limit, &expanded0);
    AddBoundaryInputs(icmp_, v->files_[level], &expanded0);
    const int64_t inputs1_size = TotalFileSize(c->inputs_[1]);
    const int64_t expanded0_size = TotalFileSize(expanded0);
    if (expanded0.size() > c->inputs_[0].size() &&
        inputs1_size + expanded0_size <
            ExpandedCompactionByteSizeLimit(options_)) {
      InternalKey new_start, new_limit;
      if (GetRange(expanded0, &new_start, &new_limit)) {
        std::vector<FileMetaData*> expanded1;
        v->GetOverlappingInputs(level + 1, &new_start, &new_limit, &expanded1);
        AddBoundaryInputs(icmp_, v->files_[level + 1], &expanded1);
        if (expanded1.size() == c->inputs_[1].size()) {
          *smallest = new_start;
          *largest = new_limit;
          c->inputs_[0] = expanded0;
          c->inputs_[1] = expanded1;
          if (!GetRange2(c->inputs_[0], c->inputs_[1], &all_start,
                         &all_limit)) {
            return;
          }
        }
      }
    }
  }

  // Compute the set of grandparent files that overlap this compaction
  // (parent == level+1; grandparent == level+2)
  if (level + 2 < config::kNumLevels) {
    v->GetOverlappingInputs(level + 2, &all_start, &all_limit,
                            &c->grandparents_);
  }
}

Compaction* VersionSet::CompactRange(int level, const InternalKey* begin,
                                     const InternalKey* end) {
  std::vector<FileMetaData*> inputs;
  current_->GetOverlappingInputs(level, begin, end, &inputs);
  if (inputs.empty()) {
    return nullptr;
  }

  // Avoid compacting too much in one shot in case the range is large.
  // But we cannot do this for level-0 since level-0 files can overlap
  // and we must not pick one file and drop another older file if the
  // two files overlap.
  if (level > 0) {
    const uint64_t limit = MaxFileSizeForLevel(options_, level);
    uint64_t total = 0;
    for (size_t i = 0; i < inputs.size(); i++) {
      uint64_t s = inputs[i]->file_size;
      total += s;
      if (total >= limit) {
        inputs.resize(i + 1);
        break;
      }
    }
  }

  Compaction* c = new Compaction(options_, level);
  c->input_version_ = current_;
  c->input_version_->Ref();
  c->inputs_[0] = inputs;
  SetupOtherInputs(c, /*advance_cursor=*/false);
  return c;
}

Compaction::Compaction(const Options* options, int level, int output_level)
    : level_(level),
      output_level_(output_level < 0 ? level + 1 : output_level),
      is_l0_intra_(level == 0 && output_level_ == 0),
      max_output_file_size_(MaxFileSizeForLevel(options, level)),
      input_version_(nullptr),
      grandparent_index_(0),
      seen_key_(false),
      overlapped_bytes_(0) {
  for (int i = 0; i < config::kNumLevels; i++) {
    level_ptrs_[i] = 0;
  }
}

Compaction::~Compaction() {
  if (input_version_ != nullptr) {
    input_version_->Unref();
  }
}

bool Compaction::IsTrivialMove() const {
  return false;
  const VersionSet* vset = input_version_->vset_;
  // Avoid a move if there is lots of overlapping grandparent data.
  // Otherwise, the move could create a parent file that will require
  // a very expensive merge later on.
  return (num_input_files(0) == 1 && num_input_files(1) == 0 &&
          TotalFileSize(grandparents_) <=
              MaxGrandParentOverlapBytes(vset->options_));
}

void Compaction::AddInputDeletions(VersionEdit* edit) {
  for (int which = 0; which < 2; which++) {
    for (size_t i = 0; i < inputs_[which].size(); i++) {
      edit->RemoveFile(level_ + which, inputs_[which][i]->number);
    }
  }
}

bool Compaction::IsBaseLevelForKey(const Slice& user_key) {
  // Maybe use binary search to find right entry instead of linear search?
  const Comparator* user_cmp = input_version_->vset_->icmp_.user_comparator();
  for (int lvl = level_ + 2; lvl < config::kNumLevels; lvl++) {
    const std::vector<FileMetaData*>& files = input_version_->files_[lvl];
    while (level_ptrs_[lvl] < files.size()) {
      FileMetaData* f = files[level_ptrs_[lvl]];
      if (user_cmp->Compare(user_key, f->largest.user_key()) <= 0) {
        // We've advanced far enough
        if (user_cmp->Compare(user_key, f->smallest.user_key()) >= 0) {
          // Key falls in this file's range, so definitely not base level
          return false;
        }
        break;
      }
      level_ptrs_[lvl]++;
    }
  }
  return true;
}

bool Compaction::ShouldStopBefore(const Slice& internal_key) {
  const VersionSet* vset = input_version_->vset_;
  // Scan to find earliest grandparent file that contains key.
  const InternalKeyComparator* icmp = &vset->icmp_;
  while (grandparent_index_ < grandparents_.size() &&
         icmp->Compare(internal_key,
                       grandparents_[grandparent_index_]->largest.Encode()) >
             0) {
    if (seen_key_) {
      overlapped_bytes_ += grandparents_[grandparent_index_]->file_size;
    }
    grandparent_index_++;
  }
  seen_key_ = true;

  if (overlapped_bytes_ > MaxGrandParentOverlapBytes(vset->options_)) {
    // Too much overlap for current output; start new output
    overlapped_bytes_ = 0;
    return true;
  } else {
    return false;
  }
}

void Compaction::ReleaseInputs() {
  if (input_version_ != nullptr) {
    input_version_->Unref();
    input_version_ = nullptr;
  }
}

uint64_t VersionSet::NewFileNumber(bool for_sstable) {
  // Module 6: all allocation goes through the Authority lease pipeline
  // (in-process on main, LeaseFileNumbers RPC elsewhere). The old local
  // counter bypass and the per-file number RPC are gone; the lease cache
  // refills only every kFileNumberLeaseCount numbers.
  return owner_->AllocateFileNumber(for_sstable);
}
}  // namespace leveldb
