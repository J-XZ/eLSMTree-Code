// Copyright (c) 2011 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.

#include "db/version_set.h"

#include <cstdlib>
#include <functional>
#include <future>
#include <gsl/util>
#include <map>
#include <thread>

#include "db/compaction_schedule.h"
#include "db/db_impl.h"
#include "db/db_iter.h"
#include "db/filename.h"
#include "db/memtable.h"
#include "db/table_cache.h"
#include "db/tombstone_gc.h"
#include "gtest/gtest.h"
#include "helpers/memenv/memenv.h"
#include "leveldb/table.h"
#include "table/block.h"
#include "table/block_builder.h"
#include "table/format.h"
#include "table/merger.h"
#include "util/coding.h"
#include "util/crc32c.h"
#include "util/logging.h"
#include "util/mutexlock.h"
#include "util/testutil.h"

namespace leveldb {

class FindFileTest : public testing::Test {
 public:
  FindFileTest() : disjoint_sorted_files_(true) {}

  ~FindFileTest() {
    for (int i = 0; i < files_.size(); i++) {
      delete files_[i];
    }
  }

  void Add(const char* smallest, const char* largest,
           SequenceNumber smallest_seq = 100,
           SequenceNumber largest_seq = 100) {
    FileMetaData* f = new FileMetaData;
    f->number = files_.size() + 1;
    f->smallest = InternalKey(smallest, smallest_seq, kTypeValue);
    f->largest = InternalKey(largest, largest_seq, kTypeValue);
    files_.push_back(f);
  }

  int Find(const char* key) {
    InternalKey target(key, 100, kTypeValue);
    InternalKeyComparator cmp(BytewiseComparator());
    return FindFile(cmp, files_, target.Encode());
  }

  void AddUninitialized() {
    FileMetaData* f = new FileMetaData;
    f->number = files_.size() + 1;
    files_.push_back(f);
  }

  bool Overlaps(const char* smallest, const char* largest) {
    InternalKeyComparator cmp(BytewiseComparator());
    Slice s(smallest != nullptr ? smallest : "");
    Slice l(largest != nullptr ? largest : "");
    return SomeFileOverlapsRange(cmp, disjoint_sorted_files_, files_,
                                 (smallest != nullptr ? &s : nullptr),
                                 (largest != nullptr ? &l : nullptr));
  }

  bool disjoint_sorted_files_;

 private:
  std::vector<FileMetaData*> files_;
};

TEST_F(FindFileTest, Empty) {
  ASSERT_EQ(0, Find("foo"));
  ASSERT_TRUE(!Overlaps("a", "z"));
  ASSERT_TRUE(!Overlaps(nullptr, "z"));
  ASSERT_TRUE(!Overlaps("a", nullptr));
  ASSERT_TRUE(!Overlaps(nullptr, nullptr));
}

TEST_F(FindFileTest, UnusableInternalKeysDoNotCrash) {
  AddUninitialized();
  ASSERT_EQ(0, Find("foo"));
  ASSERT_TRUE(!Overlaps("a", "z"));
  ASSERT_TRUE(!Overlaps(nullptr, "z"));
  ASSERT_TRUE(!FileMetaDataKeysValid(nullptr));
}

TEST_F(FindFileTest, Single) {
  Add("p", "q");
  ASSERT_EQ(0, Find("a"));
  ASSERT_EQ(0, Find("p"));
  ASSERT_EQ(0, Find("p1"));
  ASSERT_EQ(0, Find("q"));
  ASSERT_EQ(1, Find("q1"));
  ASSERT_EQ(1, Find("z"));

  ASSERT_TRUE(!Overlaps("a", "b"));
  ASSERT_TRUE(!Overlaps("z1", "z2"));
  ASSERT_TRUE(Overlaps("a", "p"));
  ASSERT_TRUE(Overlaps("a", "q"));
  ASSERT_TRUE(Overlaps("a", "z"));
  ASSERT_TRUE(Overlaps("p", "p1"));
  ASSERT_TRUE(Overlaps("p", "q"));
  ASSERT_TRUE(Overlaps("p", "z"));
  ASSERT_TRUE(Overlaps("p1", "p2"));
  ASSERT_TRUE(Overlaps("p1", "z"));
  ASSERT_TRUE(Overlaps("q", "q"));
  ASSERT_TRUE(Overlaps("q", "q1"));

  ASSERT_TRUE(!Overlaps(nullptr, "j"));
  ASSERT_TRUE(!Overlaps("r", nullptr));
  ASSERT_TRUE(Overlaps(nullptr, "p"));
  ASSERT_TRUE(Overlaps(nullptr, "p1"));
  ASSERT_TRUE(Overlaps("q", nullptr));
  ASSERT_TRUE(Overlaps(nullptr, nullptr));
}

TEST_F(FindFileTest, Multiple) {
  Add("150", "200");
  Add("200", "250");
  Add("300", "350");
  Add("400", "450");
  ASSERT_EQ(0, Find("100"));
  ASSERT_EQ(0, Find("150"));
  ASSERT_EQ(0, Find("151"));
  ASSERT_EQ(0, Find("199"));
  ASSERT_EQ(0, Find("200"));
  ASSERT_EQ(1, Find("201"));
  ASSERT_EQ(1, Find("249"));
  ASSERT_EQ(1, Find("250"));
  ASSERT_EQ(2, Find("251"));
  ASSERT_EQ(2, Find("299"));
  ASSERT_EQ(2, Find("300"));
  ASSERT_EQ(2, Find("349"));
  ASSERT_EQ(2, Find("350"));
  ASSERT_EQ(3, Find("351"));
  ASSERT_EQ(3, Find("400"));
  ASSERT_EQ(3, Find("450"));
  ASSERT_EQ(4, Find("451"));

  ASSERT_TRUE(!Overlaps("100", "149"));
  ASSERT_TRUE(!Overlaps("251", "299"));
  ASSERT_TRUE(!Overlaps("451", "500"));
  ASSERT_TRUE(!Overlaps("351", "399"));

  ASSERT_TRUE(Overlaps("100", "150"));
  ASSERT_TRUE(Overlaps("100", "200"));
  ASSERT_TRUE(Overlaps("100", "300"));
  ASSERT_TRUE(Overlaps("100", "400"));
  ASSERT_TRUE(Overlaps("100", "500"));
  ASSERT_TRUE(Overlaps("375", "400"));
  ASSERT_TRUE(Overlaps("450", "450"));
  ASSERT_TRUE(Overlaps("450", "500"));
}

TEST_F(FindFileTest, MultipleNullBoundaries) {
  Add("150", "200");
  Add("200", "250");
  Add("300", "350");
  Add("400", "450");
  ASSERT_TRUE(!Overlaps(nullptr, "149"));
  ASSERT_TRUE(!Overlaps("451", nullptr));
  ASSERT_TRUE(Overlaps(nullptr, nullptr));
  ASSERT_TRUE(Overlaps(nullptr, "150"));
  ASSERT_TRUE(Overlaps(nullptr, "199"));
  ASSERT_TRUE(Overlaps(nullptr, "200"));
  ASSERT_TRUE(Overlaps(nullptr, "201"));
  ASSERT_TRUE(Overlaps(nullptr, "400"));
  ASSERT_TRUE(Overlaps(nullptr, "800"));
  ASSERT_TRUE(Overlaps("100", nullptr));
  ASSERT_TRUE(Overlaps("200", nullptr));
  ASSERT_TRUE(Overlaps("449", nullptr));
  ASSERT_TRUE(Overlaps("450", nullptr));
}

TEST_F(FindFileTest, OverlapSequenceChecks) {
  Add("200", "200", 5000, 3000);
  ASSERT_TRUE(!Overlaps("199", "199"));
  ASSERT_TRUE(!Overlaps("201", "300"));
  ASSERT_TRUE(Overlaps("200", "200"));
  ASSERT_TRUE(Overlaps("190", "200"));
  ASSERT_TRUE(Overlaps("200", "210"));
}

TEST_F(FindFileTest, OverlappingFiles) {
  Add("150", "600");
  Add("400", "500");
  disjoint_sorted_files_ = false;
  ASSERT_TRUE(!Overlaps("100", "149"));
  ASSERT_TRUE(!Overlaps("601", "700"));
  ASSERT_TRUE(Overlaps("100", "150"));
  ASSERT_TRUE(Overlaps("100", "200"));
  ASSERT_TRUE(Overlaps("100", "300"));
  ASSERT_TRUE(Overlaps("100", "400"));
  ASSERT_TRUE(Overlaps("100", "500"));
  ASSERT_TRUE(Overlaps("375", "400"));
  ASSERT_TRUE(Overlaps("450", "450"));
  ASSERT_TRUE(Overlaps("450", "500"));
  ASSERT_TRUE(Overlaps("450", "700"));
  ASSERT_TRUE(Overlaps("600", "700"));
}

void AddBoundaryInputs(const InternalKeyComparator& icmp,
                       const std::vector<FileMetaData*>& level_files,
                       std::vector<FileMetaData*>* compaction_files);

class AddBoundaryInputsTest : public testing::Test {
 public:
  std::vector<FileMetaData*> level_files_;
  std::vector<FileMetaData*> compaction_files_;
  std::vector<FileMetaData*> all_files_;
  InternalKeyComparator icmp_;

  AddBoundaryInputsTest() : icmp_(BytewiseComparator()) {}

  ~AddBoundaryInputsTest() {
    for (size_t i = 0; i < all_files_.size(); ++i) {
      delete all_files_[i];
    }
    all_files_.clear();
  }

  FileMetaData* CreateFileMetaData(uint64_t number, InternalKey smallest,
                                   InternalKey largest) {
    FileMetaData* f = new FileMetaData();
    f->number = number;
    f->smallest = smallest;
    f->largest = largest;
    all_files_.push_back(f);
    return f;
  }
};

TEST_F(AddBoundaryInputsTest, TestEmptyFileSets) {
  AddBoundaryInputs(icmp_, level_files_, &compaction_files_);
  ASSERT_TRUE(compaction_files_.empty());
  ASSERT_TRUE(level_files_.empty());
}

TEST_F(AddBoundaryInputsTest, TestEmptyLevelFiles) {
  FileMetaData* f1 =
      CreateFileMetaData(1, InternalKey("100", 2, kTypeValue),
                         InternalKey(InternalKey("100", 1, kTypeValue)));
  compaction_files_.push_back(f1);

  AddBoundaryInputs(icmp_, level_files_, &compaction_files_);
  ASSERT_EQ(1, compaction_files_.size());
  ASSERT_EQ(f1, compaction_files_[0]);
  ASSERT_TRUE(level_files_.empty());
}

TEST_F(AddBoundaryInputsTest, TestEmptyCompactionFiles) {
  FileMetaData* f1 =
      CreateFileMetaData(1, InternalKey("100", 2, kTypeValue),
                         InternalKey(InternalKey("100", 1, kTypeValue)));
  level_files_.push_back(f1);

  AddBoundaryInputs(icmp_, level_files_, &compaction_files_);
  ASSERT_TRUE(compaction_files_.empty());
  ASSERT_EQ(1, level_files_.size());
  ASSERT_EQ(f1, level_files_[0]);
}

TEST_F(AddBoundaryInputsTest, TestNoBoundaryFiles) {
  FileMetaData* f1 =
      CreateFileMetaData(1, InternalKey("100", 2, kTypeValue),
                         InternalKey(InternalKey("100", 1, kTypeValue)));
  FileMetaData* f2 =
      CreateFileMetaData(1, InternalKey("200", 2, kTypeValue),
                         InternalKey(InternalKey("200", 1, kTypeValue)));
  FileMetaData* f3 =
      CreateFileMetaData(1, InternalKey("300", 2, kTypeValue),
                         InternalKey(InternalKey("300", 1, kTypeValue)));

  level_files_.push_back(f3);
  level_files_.push_back(f2);
  level_files_.push_back(f1);
  compaction_files_.push_back(f2);
  compaction_files_.push_back(f3);

  AddBoundaryInputs(icmp_, level_files_, &compaction_files_);
  ASSERT_EQ(2, compaction_files_.size());
}

TEST_F(AddBoundaryInputsTest, TestOneBoundaryFiles) {
  FileMetaData* f1 =
      CreateFileMetaData(1, InternalKey("100", 3, kTypeValue),
                         InternalKey(InternalKey("100", 2, kTypeValue)));
  FileMetaData* f2 =
      CreateFileMetaData(1, InternalKey("100", 1, kTypeValue),
                         InternalKey(InternalKey("200", 3, kTypeValue)));
  FileMetaData* f3 =
      CreateFileMetaData(1, InternalKey("300", 2, kTypeValue),
                         InternalKey(InternalKey("300", 1, kTypeValue)));

  level_files_.push_back(f3);
  level_files_.push_back(f2);
  level_files_.push_back(f1);
  compaction_files_.push_back(f1);

  AddBoundaryInputs(icmp_, level_files_, &compaction_files_);
  ASSERT_EQ(2, compaction_files_.size());
  ASSERT_EQ(f1, compaction_files_[0]);
  ASSERT_EQ(f2, compaction_files_[1]);
}

TEST_F(AddBoundaryInputsTest, TestTwoBoundaryFiles) {
  FileMetaData* f1 =
      CreateFileMetaData(1, InternalKey("100", 6, kTypeValue),
                         InternalKey(InternalKey("100", 5, kTypeValue)));
  FileMetaData* f2 =
      CreateFileMetaData(1, InternalKey("100", 2, kTypeValue),
                         InternalKey(InternalKey("300", 1, kTypeValue)));
  FileMetaData* f3 =
      CreateFileMetaData(1, InternalKey("100", 4, kTypeValue),
                         InternalKey(InternalKey("100", 3, kTypeValue)));

  level_files_.push_back(f2);
  level_files_.push_back(f3);
  level_files_.push_back(f1);
  compaction_files_.push_back(f1);

  AddBoundaryInputs(icmp_, level_files_, &compaction_files_);
  ASSERT_EQ(3, compaction_files_.size());
  ASSERT_EQ(f1, compaction_files_[0]);
  ASSERT_EQ(f3, compaction_files_[1]);
  ASSERT_EQ(f2, compaction_files_[2]);
}

TEST_F(AddBoundaryInputsTest, TestDisjoinFilePointers) {
  FileMetaData* f1 =
      CreateFileMetaData(1, InternalKey("100", 6, kTypeValue),
                         InternalKey(InternalKey("100", 5, kTypeValue)));
  FileMetaData* f2 =
      CreateFileMetaData(1, InternalKey("100", 6, kTypeValue),
                         InternalKey(InternalKey("100", 5, kTypeValue)));
  FileMetaData* f3 =
      CreateFileMetaData(1, InternalKey("100", 2, kTypeValue),
                         InternalKey(InternalKey("300", 1, kTypeValue)));
  FileMetaData* f4 =
      CreateFileMetaData(1, InternalKey("100", 4, kTypeValue),
                         InternalKey(InternalKey("100", 3, kTypeValue)));

  level_files_.push_back(f2);
  level_files_.push_back(f3);
  level_files_.push_back(f4);

  compaction_files_.push_back(f1);

  AddBoundaryInputs(icmp_, level_files_, &compaction_files_);
  ASSERT_EQ(3, compaction_files_.size());
  ASSERT_EQ(f1, compaction_files_[0]);
  ASSERT_EQ(f4, compaction_files_[1]);
  ASSERT_EQ(f3, compaction_files_[2]);
}

class VersionGetLatestTestEnv : public EnvWrapper {
 public:
  struct FileIo {
    int opens = 0;
    int reads = 0;
    int rdma_reads = 0;
  };

  VersionGetLatestTestEnv(Env* base, int slot)
      : EnvWrapper(Env::NewSlotBoundEnv(base, slot)),
        base_(base),
        slot_env_(target()) {}

  int GetWhichCopy() const override { return slot_env_->GetWhichCopy(); }
  Status NewRandomAccessFile(const std::string& f, RandomAccessFile** r,
                             int copy) override {
    FileIo& io = file_io_[f];
    ++io.opens;
    RandomAccessFile* base_file = nullptr;
    Status s = slot_env_->NewRandomAccessFile(f, &base_file, copy);
    if (s.ok()) *r = new RdmaRandomAccessFile(this, base_file, &io);
    return s;
  }

  FileIo GetFileIo(uint64_t number) const {
    const auto it = file_io_.find(TableFileName("/db", number));
    return it == file_io_.end() ? FileIo{} : it->second;
  }
  char* AllocateDmaBuffer(uint64_t size) override { return new char[size]; }
  void FreeDmaBuffer(char*& buffer) override {
    ++dma_frees;
    delete[] buffer;
    buffer = nullptr;
  }

  void RetireCommittedDataBlocks(std::vector<uint64_t>&, int,
                                 uint64_t) override {
    ++allocator_retire_calls;
  }

  int dma_frees = 0;
  int allocator_retire_calls = 0;

 private:
  class RdmaRandomAccessFile : public RandomAccessFile {
   public:
    RdmaRandomAccessFile(VersionGetLatestTestEnv* env, RandomAccessFile* base,
                         FileIo* io)
        : env_(env), base_(base), io_(io) {}
    ~RdmaRandomAccessFile() override { delete base_; }
    Status Read(uint64_t offset, size_t n, Slice* result,
                char* scratch) const override {
      ++io_->reads;
      return base_->Read(offset, n, result, scratch);
    }
    Status ReadToRdmaBuffer(uint64_t offset, size_t n, Slice* result,
                            char** buffer) override {
      ++io_->rdma_reads;
      *buffer = env_->AllocateDmaBuffer(n);
      Status s = base_->Read(offset, n, result, *buffer);
      if (s.ok()) *result = Slice(*buffer, result->size());
      return s;
    }
    uint64_t GetSize() override { return base_->GetSize(); }

   private:
    VersionGetLatestTestEnv* env_;
    RandomAccessFile* base_;
    FileIo* io_;
  };

  std::unique_ptr<Env> base_;
  std::unique_ptr<Env> slot_env_;
  std::map<std::string, FileIo> file_io_;
};

class VersionGetLatestBlockCache : public Cache {
 public:
  struct Entry {
    Entry(uint64_t offset, const Slice& bytes)
        : offset(offset), contents(bytes.ToString()) {
      BlockContents block_contents{Slice(contents), false, false};
      block.reset(new Block(block_contents));
    }
    uint64_t offset;
    std::string contents;
    std::unique_ptr<Block> block;
  };

  void AddBlock(uint64_t offset, const Slice& bytes) {
    entries_.emplace_back(new Entry(offset, bytes));
  }
  Handle* Insert(const Slice&, void*, size_t,
                 void (*)(const Slice&, void*)) override {
    return nullptr;
  }
  Handle* Lookup(const Slice& key) override {
    if (key.size() != 16) return nullptr;
    const uint64_t offset = DecodeFixed64(key.data() + 8);
    for (const auto& entry : entries_) {
      if (entry->offset == offset)
        return reinterpret_cast<Handle*>(entry.get());
    }
    return nullptr;
  }
  void Release(Handle*) override {}
  void* Value(Handle* handle) override {
    return reinterpret_cast<Entry*>(handle)->block.get();
  }
  void Erase(const Slice&) override {}
  void EraseIf(const std::function<bool(const Slice&)>&) override {
    ADD_FAILURE();
  }
  uint64_t NewId() override { return ++last_id_; }
  size_t TotalCharge() const override { return entries_.size(); }

 private:
  std::vector<std::unique_ptr<Entry>> entries_;
  uint64_t last_id_ = 0;
};

class VersionGetLatestTest : public testing::Test {
 protected:
  VersionGetLatestTest()
      : env_(new VersionGetLatestTestEnv(NewMemEnv(Env::Posix()), 1)),
        options_(),
        comparator_(BytewiseComparator()),
        internal_comparator_(BytewiseComparator()) {
    options_.env = env_;
    options_.env_posix = env_;
    options_.spdk_env = env_;
    options_.comparator = &internal_comparator_;
    block_cache_.reset(new VersionGetLatestBlockCache);
    options_.block_cache = block_cache_.get();
    EXPECT_LEVELDB_OK(env_->CreateDir("/db"));
    table_cache_.reset(new TableCache("/db", options_, 8, nullptr));
    versions_.reset(new VersionSet("/db", &options_, table_cache_.get(),
                                   &comparator_, nullptr));
    versions_->type = kClient;
    versions_->is_replica_slot = true;
  }

  ~VersionGetLatestTest() override {
    versions_.reset();
    table_cache_.reset();
    delete env_;
  }

  static std::shared_ptr<DBImpl::WriterContext> MakeWriter(
      uint64_t generation, VersionSet& versions, SequenceNumber floor) {
    auto writer = std::make_shared<DBImpl::WriterContext>(generation);
    MutexLock lock(&writer->admission_mu);
    writer->PublishSequenceFloor(versions, floor);
    EXPECT_EQ(floor, writer->last_assigned_sequence);
    EXPECT_EQ(floor, writer->last_visible_sequence.load());
    return writer;
  }

  void AppendBlock(WritableFile* file, const Slice& contents, uint64_t* offset,
                   BlockHandle* handle) {
    handle->set_offset(*offset);
    handle->set_size(contents.size());
    ASSERT_LEVELDB_OK(file->Append(contents));
    char trailer[kBlockTrailerSize];
    trailer[0] = kNoCompression;
    uint32_t crc = crc32c::Value(contents.data(), contents.size());
    crc = crc32c::Extend(crc, trailer, 1);
    EncodeFixed32(trailer + 1, crc32c::Mask(crc));
    ASSERT_LEVELDB_OK(file->Append(Slice(trailer, sizeof(trailer))));
    *offset += contents.size() + sizeof(trailer);
  }

  uint64_t WriteTable(uint64_t number, const InternalKey& key,
                      const std::string& value,
                      const InternalKey* last_key = nullptr) {
    BlockBuilder data(&options_);
    data.Add(key.Encode(), value);
    if (last_key != nullptr) data.Add(last_key->Encode(), value);
    Slice data_contents = data.Finish();
    block_cache_->AddBlock(number * 10, data_contents);

    std::string pool_handle;
    PutVarint32(&pool_handle, 1);
    PutVarint64(&pool_handle, number * 10);
    PutVarint32(&pool_handle, data_contents.size());
    PutLengthPrefixedSlice(&pool_handle, key.Encode());
    BlockBuilder index(&options_);
    index.Add(last_key != nullptr ? last_key->Encode() : key.Encode(),
              pool_handle);
    BlockBuilder metaindex(&options_);
    Slice index_contents = index.Finish();
    Slice metaindex_contents = metaindex.Finish();

    WritableFile* file = nullptr;
    Status status = env_->NewWritableFile(TableFileName("/db", number), &file);
    EXPECT_TRUE(status.ok()) << status.ToString();
    if (file == nullptr) return 0;
    uint64_t offset = 0;
    BlockHandle metaindex_handle;
    AppendBlock(file, metaindex_contents, &offset, &metaindex_handle);
    BlockHandle index_handle;
    AppendBlock(file, index_contents, &offset, &index_handle);
    Footer footer;
    footer.set_metaindex_handle(metaindex_handle);
    footer.set_index_handle(index_handle);
    std::string encoded_footer;
    footer.EncodeTo(&encoded_footer);
    status = file->Append(encoded_footer);
    EXPECT_TRUE(status.ok()) << status.ToString();
    status = file->Close();
    EXPECT_TRUE(status.ok()) << status.ToString();
    delete file;
    uint64_t file_size = 0;
    status = env_->GetFileSize(TableFileName("/db", number), &file_size);
    EXPECT_TRUE(status.ok()) << status.ToString();
    return file_size;
  }

  FileMetaData* InstallFile(int level, const FileMetaData& file) {
    auto snapshot = versions_->GetAllFilesMeta();
    snapshot.fileset[level].push_back(file);
    versions_->InstallFailoverFileset(snapshot);
    for (auto* installed : versions_->current()->files_[level]) {
      if (installed->number == file.number) return installed;
    }
    return nullptr;
  }

  FileMetaData* AddFile(int level, uint64_t number, SequenceNumber sequence,
                        ValueType type, const std::string& value,
                        uint64_t run_id = 0, uint32_t tier = 0,
                        uint64_t order_min = 0, uint64_t order_max = 0) {
    FileMetaData file;
    file.number = number;
    file.smallest = file.largest = InternalKey("key", sequence, type);
    file.file_size = WriteTable(number, file.smallest, value);
    file.l0_run_id = run_id;
    file.l0_tier = tier;
    file.l0_order_min = order_min;
    file.l0_order_max = order_max;
    if (level == 0) {
      file.bloom_for_L0 = L0BloomHolder::FromKeys({"key"});
      EXPECT_TRUE(file.bloom_for_L0);
    }
    return InstallFile(level, file);
  }

  void ExpectShortCircuit(int upper_level, ValueType type, uint64_t number) {
    const auto initial = versions_->GetAllFilesMeta();
    AddFile(upper_level, number, 10, type, type == kTypeValue ? "visible" : "");
    AddFile(upper_level + 1, number + 1, 8, kTypeValue, "older");
    AddFile(upper_level + 2, number + 2, 7, kTypeValue, "oldest");
    LookupKey lookup("key", 10);
    Version* version = versions_->current();
    std::string value;
    std::optional<Version::GetMatch> match;
    ASSERT_LEVELDB_OK(
        version->GetLatest(ReadOptions(), lookup, &value, &match));
    ASSERT_TRUE(match);
    EXPECT_EQ(10u, match->sequence);
    EXPECT_EQ(type, match->type);
    EXPECT_EQ(type == kTypeValue ? "visible" : "", value);
    table_cache_->Evict(number);
    value = "unchanged";
    const Status status = version->Get(ReadOptions(), lookup, &value);
    if (type == kTypeDeletion) {
      EXPECT_TRUE(status.IsNotFound()) << status.ToString();
      EXPECT_EQ("unchanged", value);
    } else {
      ASSERT_LEVELDB_OK(status);
      EXPECT_EQ("visible", value);
    }
    EXPECT_EQ(2, env_->GetFileIo(number).opens);
    for (uint64_t deeper : {number + 1, number + 2}) {
      const auto io = env_->GetFileIo(deeper);
      EXPECT_EQ(0, io.opens);
      EXPECT_EQ(0, io.reads);
      EXPECT_EQ(0, io.rdma_reads);
    }
    versions_->InstallFailoverFileset(initial);
  }

  VersionGetLatestTestEnv* env_;
  Options options_;
  InternalKeyComparator comparator_;
  InternalKeyComparator internal_comparator_;
  std::unique_ptr<VersionGetLatestBlockCache> block_cache_;
  std::unique_ptr<TableCache> table_cache_;
  std::unique_ptr<VersionSet> versions_;
};

static void CheckUpperLevelDrain(bool drain) {
  ASSERT_EQ(drain ? 3 : 0, config::DrainLevelsBelow());
  const int expected_trigger = drain ? 1 : 3;
  ASSERT_EQ(expected_trigger, config::L0CompactionTrigger());

  const Comparator* user_cmp = BytewiseComparator();
  const InternalKeyComparator cmp(user_cmp);
  const Options options;
  CompactionReservationTable reservations(user_cmp);
  VersionSet versions("/unused", &options, nullptr, &cmp, nullptr);
  versions.type = kMain;
  versions.participating_owners_ = {0};
  versions.self_node_id_.store(0);
  versions.SetReservationTable(&reservations);

  FileSetAndMeta empty;
  empty.fileset.resize(config::kNumLevels);
  versions.InstallFailoverFileset(empty);
  EXPECT_DOUBLE_EQ(0.0, versions.GlobalCompactionScore());
  EXPECT_DOUBLE_EQ(0.0, versions.L1PlusCompactionScore());
  EXPECT_DOUBLE_EQ(0.0, versions.current()->GetCompactionScore());

  auto snapshot = empty;
  FileMetaData file;
  file.smallest = file.largest = InternalKey("key", 1, kTypeValue);
  file.file_size = 1024;
  for (int count = 1; count <= expected_trigger; ++count) {
    file.number = 10 + count;
    snapshot.fileset[0].push_back(file);
    versions.InstallFailoverFileset(snapshot);
    EXPECT_DOUBLE_EQ(static_cast<double>(count) / expected_trigger,
                     versions.GlobalCompactionScore());
  }

  for (int level = 1; level <= 3; ++level) {
    SCOPED_TRACE(level);
    snapshot = empty;
    snapshot.fileset[level].push_back(file);
    versions.InstallFailoverFileset(snapshot);
    Version* current = versions.current();
    const double byte_score =
        static_cast<double>(file.file_size) / LevelMaxBytes(level);
    const bool drained_level = drain && level < 3;
    EXPECT_DOUBLE_EQ(drained_level ? 2.0 : byte_score,
                     versions.L1PlusCompactionScore());
    EXPECT_DOUBLE_EQ(drained_level ? 1.0 : byte_score,
                     current->GetCompactionScore());
    EXPECT_EQ(drained_level, versions.NeedsCompaction());
    EXPECT_EQ(drained_level ? file.file_size : 0, current->DebtBytes(level));
    EXPECT_EQ(drained_level ? 1 : 0, current->DebtFiles(level));
    if (drained_level) {
      ReserveRequest request;
      request.job_id = level;
      request.source_level = level;
      request.input_files = {file.number};
      request.source_write = {"key", "key", level};
      request.output_write.level = -1;
      request.grandparent_read.level = -1;
      ASSERT_LEVELDB_OK(reservations.TryReserve(request));
      versions.Finalize(current);
      EXPECT_DOUBLE_EQ(0.0, current->GetCompactionScore());
      ASSERT_LEVELDB_OK(
          reservations.Release(request.job_id, request.attempt, false));
    }
  }
}

TEST(VersionSetCompactionScoreTest, DrainsOnlyConfiguredUpperLevels) {
  testing::FLAGS_gtest_death_test_style = "threadsafe";
  ASSERT_EXIT(
      {
        if (setenv("ELSMTREE_DRAIN_LEVELS_BELOW", "3", 1) != 0) {
          std::_Exit(2);
        }
        CheckUpperLevelDrain(true);
        std::_Exit(testing::Test::HasFailure() ? 1 : 0);
      },
      testing::ExitedWithCode(0), "");
  ASSERT_EQ(0, unsetenv("ELSMTREE_DRAIN_LEVELS_BELOW"));
  CheckUpperLevelDrain(false);
}

TEST_F(VersionGetLatestTest, ValidatesPoolIndexEntryFraming) {
  std::string handles;
  PutVarint32(&handles, 1);
  PutVarint64(&handles, 4);
  PutVarint32(&handles, spdk_env::kBytesPreDataBlock);
  std::vector<uint64_t> offsets;
  ASSERT_LEVELDB_OK(DecodeIndexEntryDataBlockOffsets(handles, 5, &offsets));
  EXPECT_EQ(std::vector<uint64_t>{4}, offsets);

  std::string oversized_block;
  PutVarint32(&oversized_block, 1);
  PutVarint64(&oversized_block, 4);
  PutVarint32(&oversized_block, spdk_env::kBytesPreDataBlock + 1);
  const std::string invalid[] = {
      {},
      std::string(1, '\0'),
      "\xff\xff\xff\xff\x0f\x01\x01",
      std::string("\x01\x04\0", 3),
      "\x01\x80\x80\x80\x80\x80\x80\x80\x80\x80\x02\x01",
      oversized_block,
      handles + "\x02x",
      handles + "\x01xx",
  };
  for (size_t i = 0; i < std::size(invalid); ++i) {
    SCOPED_TRACE(i);
    offsets.clear();
    EXPECT_TRUE(DecodeIndexEntryDataBlockOffsets(invalid[i], 5, &offsets)
                    .IsCorruption());
  }
}

TEST_F(VersionGetLatestTest, L1PlusCompactionScoreUsesLargestSourceLevelScore) {
  auto snapshot = versions_->GetAllFilesMeta();
  FileMetaData file;
  file.smallest = file.largest = InternalKey("key", 1, kTypeValue);
  file.file_size = 1024;
  for (int i = 0; i < 3 * config::kL0CompactionTrigger; ++i) {
    file.number = 10 + i;
    snapshot.fileset[0].push_back(file);
  }
  versions_->InstallFailoverFileset(snapshot);
  EXPECT_DOUBLE_EQ(3.0, versions_->GlobalCompactionScore());
  EXPECT_DOUBLE_EQ(0.0, versions_->L1PlusCompactionScore());

  const int last_level = config::kNumLevels - 1;
  file.number = 100;
  file.file_size = LevelMaxBytes(1);
  snapshot.fileset[1].push_back(file);
  file.number = 101;
  file.file_size = 2 * LevelMaxBytes(last_level - 1);
  snapshot.fileset[last_level - 1].push_back(file);
  file.number = 102;
  file.file_size = 4 * LevelMaxBytes(last_level);
  snapshot.fileset[last_level].push_back(file);
  versions_->InstallFailoverFileset(snapshot);
  EXPECT_DOUBLE_EQ(2.0, versions_->L1PlusCompactionScore());
}

TEST_F(VersionGetLatestTest, L0BloomSurvivesMetadataAndVersionCopies) {
  auto* file = AddFile(0, 20, 7, kTypeValue, "value");
  auto snapshot = versions_->GetAllFilesMeta();
  ASSERT_EQ(1u, snapshot.fileset[0].size());
  FileMetaData copy = snapshot.fileset[0].front();
  ASSERT_TRUE(copy.bloom_for_L0);
  EXPECT_EQ(file->bloom_for_L0, copy.bloom_for_L0);
  snapshot = FileSetAndMeta{};
  versions_.reset();
  EXPECT_TRUE(copy.bloom_for_L0->MayContain("key", BytewiseComparator()));
}

TEST_F(VersionGetLatestTest, ColdFailoverInheritsAndPrunesL0Blooms) {
  const auto surviving_holder =
      AddFile(0, 20, 7, kTypeValue, "retained")->bloom_for_L0;
  const auto removed_holder =
      AddFile(0, 21, 8, kTypeDeletion, "")->bloom_for_L0;
  ASSERT_TRUE(surviving_holder);
  ASSERT_TRUE(removed_holder);
  EXPECT_EQ(surviving_holder, versions_->LookupL0Bloom(20));
  EXPECT_EQ(removed_holder, versions_->LookupL0Bloom(21));

  auto files = versions_->GetAllFilesMeta();
  auto& l0 = files.fileset[0];
  std::erase_if(l0, [](const auto& file) { return file.number == 21; });
  auto& untracked = l0.emplace_back(l0.front());
  untracked.number = 22;
  untracked.bloom_for_L0.reset();
  auto& cached = l0.emplace_back(l0.front());
  cached.number = 23;
  cached.bloom_for_L0.reset();
  const auto cached_holder = L0BloomHolder::FromKeys({"key"});
  versions_->RegisterL0Bloom(23, cached_holder);

  RecoverVersionReply reply;
  FileSetAndMeta2RecoverVersionReply(files, &reply);
  ASSERT_EQ(3, reply.file_meta_data_list_list(0).file_meta_data_list_size());
  for (const auto& file :
       reply.file_meta_data_list_list(0).file_meta_data_list()) {
    EXPECT_FALSE(file.has_l0_bloom());
  }

  FileSetAndMeta cold;
  RecoverVersionReply2FileSetAndMeta(reply, &cold);
  versions_->InstallFailoverFileset(cold);
  const auto installed = versions_->GetAllFilesMeta();
  ASSERT_EQ(3u, installed.fileset[0].size());
  for (const auto& file : installed.fileset[0]) {
    EXPECT_EQ(file.number == 20   ? surviving_holder
              : file.number == 23 ? cached_holder
                                  : nullptr,
              file.bloom_for_L0);
  }
  EXPECT_EQ(surviving_holder, versions_->LookupL0Bloom(20));
  EXPECT_FALSE(versions_->LookupL0Bloom(21));
  EXPECT_FALSE(versions_->LookupL0Bloom(22));
  EXPECT_EQ(cached_holder, versions_->LookupL0Bloom(23));
  EXPECT_TRUE(removed_holder->MayContain("key", BytewiseComparator()));
}

TEST_F(VersionGetLatestTest, ColdL0WithoutBloomOverridesCachedDeletion) {
  AddFile(0, 41, 8, kTypeDeletion, "");
  std::string value;
  const LookupKey lookup("key", 10);
  ASSERT_TRUE(
      versions_->current()->Get(ReadOptions(), lookup, &value).IsNotFound());

  // RecoverVersion omits Blooms. Only the surviving tombstone has a local one.
  auto files = versions_->GetAllFilesMeta();
  auto& recovered = files.fileset[0].emplace_back();
  recovered.number = 40;
  recovered.smallest = recovered.largest = InternalKey("key", 9, kTypeValue);
  recovered.file_size = WriteTable(40, recovered.smallest, "revision9");
  RecoverVersionReply reply;
  FileSetAndMeta2RecoverVersionReply(files, &reply);
  FileSetAndMeta promoted;
  RecoverVersionReply2FileSetAndMeta(reply, &promoted);
  versions_->EvictCurrentSst();
  versions_->InstallFailoverFileset(promoted);
  versions_->EvictCurrentSst();

  ASSERT_TRUE(versions_->LookupL0Bloom(41));
  ASSERT_FALSE(versions_->LookupL0Bloom(40));
  Version* version = versions_->current();
  std::vector<Iterator*> children;
  version->AddIterators(ReadOptions(), &children);
  auto* merged = NewMergingIterator(&internal_comparator_, children.data(),
                                    children.size());
  std::unique_ptr<Iterator> scan(
      NewDBIterator(BytewiseComparator(), merged, 10));
  scan->SeekToFirst();
  ASSERT_TRUE(scan->Valid()) << scan->status().ToString();
  ASSERT_EQ("key", scan->key().ToString());
  ASSERT_EQ("revision9", scan->value().ToString());
  ASSERT_LEVELDB_OK(version->Get(ReadOptions(), lookup, &value));
  EXPECT_EQ(scan->value().ToString(), value);
}

TEST_F(VersionGetLatestTest, UnlinkedVersionsWakeGcAndAdvanceLiveFloor) {
  port::Mutex mu;
  MutexLock lock(&mu);
  std::vector<uint64_t> wake_floors;
  versions_->SetVersionDestroyedCallback([&] {
    wake_floors.push_back(versions_->MinLiveVersionGcSeqLocked(1, 0));
  });
  auto unset_callback =
      gsl::finally([&] { versions_->SetVersionDestroyedCallback({}); });
  using Pin = std::unique_ptr<Version, void (*)(Version*)>;
  auto unref = +[](Version* version) { version->Unref(); };
  FileSetAndMeta files;
  files.gc_meta = {1, 0, 2};
  versions_->InstallFailoverFileset(files);
  versions_->current()->Ref();
  Pin oldest(versions_->current(), unref);

  files.gc_meta.vt_seq = 5;
  versions_->InstallFailoverFileset(files);
  versions_->current()->Ref();
  Pin middle(versions_->current(), unref);

  files.gc_meta.vt_seq = 8;
  versions_->InstallFailoverFileset(files);
  wake_floors.clear();
  middle.reset();
  oldest.reset();
  EXPECT_EQ((std::vector<uint64_t>{2, 8}), wake_floors);
  EXPECT_EQ(0, env_->allocator_retire_calls);
}

TEST_F(VersionGetLatestTest, ComparesSequencesInBothPointReadPaths) {
  AddFile(0, 20, 7, kTypeValue, "old");
  AddFile(0, 10, 8, kTypeValue, "newer despite lower file number");
  std::string value;
  std::optional<Version::GetMatch> match;
  LookupKey at_nine("key", 9);
  ASSERT_LEVELDB_OK(
      versions_->current()->GetLatest(ReadOptions(), at_nine, &value, &match));
  ASSERT_TRUE(match);
  EXPECT_EQ(8u, match->sequence);
  EXPECT_EQ(kTypeValue, match->type);
  EXPECT_EQ("newer despite lower file number", value);
  ASSERT_LEVELDB_OK(versions_->current()->Get(ReadOptions(), at_nine, &value));
  EXPECT_EQ("newer despite lower file number", value);

  AddFile(0, 5, 9, kTypeDeletion, "");

  ASSERT_LEVELDB_OK(
      versions_->current()->GetLatest(ReadOptions(), at_nine, &value, &match));
  ASSERT_TRUE(match.has_value());
  EXPECT_EQ(9, match->sequence);
  EXPECT_EQ(kTypeDeletion, match->type);
  EXPECT_TRUE(value.empty());

  LookupKey at_eight("key", 8);
  ASSERT_LEVELDB_OK(
      versions_->current()->GetLatest(ReadOptions(), at_eight, &value, &match));
  ASSERT_TRUE(match.has_value());
  EXPECT_EQ(8, match->sequence);
  EXPECT_EQ(kTypeValue, match->type);
  EXPECT_EQ("newer despite lower file number", value);

  LookupKey at_seven("key", 7);
  ASSERT_LEVELDB_OK(
      versions_->current()->GetLatest(ReadOptions(), at_seven, &value, &match));
  ASSERT_TRUE(match.has_value());
  EXPECT_EQ(7, match->sequence);
  EXPECT_EQ("old", value);

  value = "unchanged on deletion";
  EXPECT_TRUE(
      versions_->current()->Get(ReadOptions(), at_nine, &value).IsNotFound());
  EXPECT_EQ("unchanged on deletion", value);
  ASSERT_LEVELDB_OK(versions_->current()->Get(ReadOptions(), at_eight, &value));
  EXPECT_EQ("newer despite lower file number", value);
}

TEST_F(VersionGetLatestTest, HandoffRaisesReadCeilingWithNoNewWrites) {
  AddFile(0, 30, 90, kTypeValue, "handed off");
  versions_->SetLastSequence(10);
  ASSERT_EQ(10u, versions_->LastSequence());

  DBImpl::SuperVersion view;
  view.version = versions_->current();
  view.old.context = MakeWriter(0, *versions_, 10);
  view.next.context = MakeWriter(1, *versions_, 95);
  view.history_cutoff = 95;
  ASSERT_EQ(95u, versions_->LastSequence());

  std::optional<Version::GetMatch> match;
  std::string value;
  ASSERT_LEVELDB_OK(
      view.ReadLatest(ReadOptions(), "key", 10, false, true, &value, &match));
  EXPECT_FALSE(match.has_value());
  ASSERT_LEVELDB_OK(view.ReadLatest(ReadOptions(), "key",
                                    versions_->LastSequence(), false, true,
                                    &value, &match));
  ASSERT_TRUE(match);
  EXPECT_EQ(90u, match->sequence);
  EXPECT_EQ("handed off", value);
}

TEST_F(VersionGetLatestTest, HandoffFlushedDeletionBeatsOldMemtableValue) {
  AddFile(0, 30, 20, kTypeDeletion, "");
  DBImpl::SuperVersion view;
  view.version = versions_->current();
  view.old.context = MakeWriter(0, *versions_, 10);
  view.next.context = MakeWriter(1, *versions_, 20);
  view.history_cutoff = 15;

  auto* const mem = new MemTable(internal_comparator_);
  mem->Ref();
  const auto unref = gsl::finally([&] { mem->Unref(); });
  mem->Add(10, kTypeValue, "key", "old writer");
  mem->Add(11, kTypeValue, "key", "above the old writer visibility ceiling");
  view.old.mems.push_back(mem);

  std::optional<Version::GetMatch> match;
  std::string value;
  ASSERT_LEVELDB_OK(
      view.ReadLatest(ReadOptions(), "key", 20, false, true, &value, &match));
  ASSERT_TRUE(match);
  EXPECT_EQ(kTypeDeletion, match->type);
  EXPECT_EQ(20u, match->sequence);
  EXPECT_TRUE(value.empty());

  ASSERT_LEVELDB_OK(
      view.ReadLatest(ReadOptions(), "key", 20, true, true, &value, &match));
  ASSERT_TRUE(match);
  EXPECT_EQ(kTypeValue, match->type);
  EXPECT_EQ(10u, match->sequence);
  EXPECT_EQ("old writer", value);
}

TEST_F(VersionGetLatestTest,
       HandoffReadKeepsItsPinnedViewAcrossIntraL0Install) {
  constexpr SequenceNumber cutoff = 15;
  AddFile(0, 10, 10, kTypeValue, "historical");
  AddFile(0, 20, 20, kTypeDeletion, "");

  DBImpl::SuperVersion before;
  before.version = versions_->current();
  before.version->Ref();
  before.history_cutoff = cutoff;
  const auto unref = gsl::finally([&] { before.version->Unref(); });
  std::promise<void> captured;
  std::promise<void> installed;
  auto installation = installed.get_future();
  auto historical_read = std::async(std::launch::async, [&] {
    captured.set_value();
    installation.wait();
    std::optional<Version::GetMatch> match;
    std::string value;
    EXPECT_LEVELDB_OK(before.ReadLatest(ReadOptions(), "key", 20, true, true,
                                        &value, &match));
    EXPECT_TRUE(match);
    if (match) EXPECT_EQ(10u, match->sequence);
    return value;
  });
  bool released = false;
  const auto resume = gsl::finally([&] {
    if (!released) installed.set_value();
  });
  captured.get_future().wait();

  const InternalKey removed("key", 20, kTypeDeletion);
  const InternalKey historical("key", 10, kTypeValue);
  const std::vector<std::pair<Slice, Slice>> records{
      {removed.Encode(), ""}, {historical.Encode(), "historical"}};
  SubcompactionBoundState bounds;
  ASSERT_LEVELDB_OK(InitSubcompactionBounds("", "", &bounds));
  std::vector<std::pair<Slice, Slice>> retained;
  ASSERT_LEVELDB_OK(CompactSortedInternalKeys(
      records, bounds, 0, cutoff, internal_comparator_, &retained, nullptr));
  ASSERT_EQ(2u, retained.size());

  auto replacement = versions_->GetAllFilesMeta();
  FileMetaData output;
  output.number = 30;
  output.smallest = removed;
  output.largest = historical;
  output.file_size =
      WriteTable(output.number, removed, "historical", &historical);
  output.bloom_for_L0 = L0BloomHolder::FromKeys({"key"});
  replacement.fileset[0] = {output};
  versions_->InstallFailoverFileset(replacement);

  installed.set_value();
  released = true;
  EXPECT_EQ("historical", historical_read.get());

  DBImpl::SuperVersion after;
  after.version = versions_->current();
  after.history_cutoff = cutoff;
  std::optional<Version::GetMatch> match;
  std::string value;
  ASSERT_LEVELDB_OK(
      after.ReadLatest(ReadOptions(), "key", 20, true, true, &value, &match));
  ASSERT_TRUE(match);
  EXPECT_EQ(10u, match->sequence);
  EXPECT_EQ("historical", value);
  ASSERT_LEVELDB_OK(
      after.ReadLatest(ReadOptions(), "key", 20, false, false, &value, &match));
  ASSERT_TRUE(match);
  EXPECT_EQ(20u, match->sequence);
  EXPECT_EQ(kTypeDeletion, match->type);
  EXPECT_TRUE(value.empty());
}

TEST_F(VersionGetLatestTest, HandoffCoverageFollowsTheCapturedView) {
  AddFile(0, 30, 10, kTypeValue, "stale mirror");
  DBImpl::SuperVersion before_finish;
  before_finish.version = versions_->current();
  before_finish.version->Ref();
  const auto unref = gsl::finally([&] { before_finish.version->Unref(); });
  before_finish.shard = std::make_shared<ShardRoutingDelta>(
      ActiveRangeMap::Entry{1, 42, "a", "m", 5}.RoutingDelta());
  before_finish.history_shard = std::make_shared<ShardRoutingDelta>(
      ActiveRangeMap::Entry{1, 42, "l", "m", 4}.RoutingDelta());
  before_finish.history_cutoff = 15;

  const auto empty = FileSetAndMeta{};
  versions_->InstallFailoverFileset(empty);
  DBImpl::SuperVersion after_finish;
  after_finish.version = versions_->current();
  after_finish.shard = before_finish.shard;
  after_finish.covered_handoff_edit_id = 11;

  GetArg read_b;
  read_b.set_shard_epoch(5);
  read_b.set_check_handoff_coverage(true);
  read_b.set_return_internal_record(true);
  GetReply stale, finished;
  ASSERT_TRUE(after_finish.AdmitRead(read_b, "key", 42, &finished)->ok());
  ASSERT_TRUE(before_finish.AdmitRead(read_b, "key", 42, &stale)->ok());
  EXPECT_TRUE(finished.handoff_covered());
  EXPECT_FALSE(stale.handoff_covered());

  std::optional<Version::GetMatch> match;
  std::string value;
  ASSERT_LEVELDB_OK(before_finish.ReadLatest(ReadOptions(), "key", 20, false,
                                             stale.handoff_covered(), &value,
                                             &match));
  EXPECT_FALSE(match);

  DBImpl::SuperVersion owner_a;
  owner_a.version = after_finish.version;
  owner_a.history_shard = std::make_shared<ShardRoutingDelta>(
      ActiveRangeMap::Entry{0, 27, "a", "m", 3}.RoutingDelta());
  owner_a.history_cutoff = 15;
  GetArg history;
  history.set_read_mode(SHARD_READ_HISTORY);
  history.set_history_source_node_id(27);
  history.set_old_shard_epoch(3);
  history.set_cutoff_seq(15);
  GetReply historical;
  ASSERT_TRUE(owner_a.AdmitRead(history, "key", 27, &historical)->ok());
  ASSERT_LEVELDB_OK(owner_a.ReadLatest(ReadOptions(), "key", 20, true,
                                       historical.handoff_covered(), &value,
                                       &match));
  EXPECT_FALSE(match);
  EXPECT_TRUE(value.empty());

  owner_a.history_shard.reset();
  EXPECT_TRUE(
      owner_a.AdmitRead(history, "key", 27, &historical)->IsStaleShardEpoch());
  ASSERT_LEVELDB_OK(after_finish.ReadLatest(ReadOptions(), "key", 20, false,
                                            finished.handoff_covered(), &value,
                                            &match));
  EXPECT_FALSE(match);
}

TEST_F(VersionGetLatestTest, ShortCircuitsDeeperLevelsAfterL0Hit) {
  ExpectShortCircuit(0, kTypeValue, 20);
  ExpectShortCircuit(0, kTypeDeletion, 30);
}

TEST_F(VersionGetLatestTest, ShortCircuitsDeeperLevelsAfterL1Hit) {
  ExpectShortCircuit(1, kTypeValue, 20);
  ExpectShortCircuit(1, kTypeDeletion, 30);
}

TEST_F(VersionGetLatestTest, ScansDeeperLevelsWhenUpperMisses) {
  for (int level : {1, 3}) {
    FileMetaData file;
    file.number = 10 * level;
    file.smallest = InternalKey("a", 7, kTypeValue);
    file.largest = InternalKey("z", 7, kTypeValue);
    file.file_size =
        WriteTable(file.number, file.smallest, "neighbor", &file.largest);
    InstallFile(level, file);
  }
  AddFile(2, 20, 8, kTypeValue, "visible");
  LookupKey lookup("key", 10);
  Version* version = versions_->current();
  std::string value;
  std::optional<Version::GetMatch> match;
  ASSERT_LEVELDB_OK(version->GetLatest(ReadOptions(), lookup, &value, &match));
  ASSERT_TRUE(match);
  EXPECT_EQ(8u, match->sequence);
  EXPECT_EQ(kTypeValue, match->type);
  EXPECT_EQ("visible", value);
  table_cache_->Evict(10);
  table_cache_->Evict(20);
  value.clear();
  ASSERT_LEVELDB_OK(version->Get(ReadOptions(), lookup, &value));
  EXPECT_EQ("visible", value);
  for (uint64_t number : {10, 20}) {
    const auto io = env_->GetFileIo(number);
    EXPECT_EQ(2, io.opens);
    EXPECT_EQ(2, io.rdma_reads);
  }
  const auto deeper = env_->GetFileIo(30);
  EXPECT_EQ(0, deeper.opens);
  EXPECT_EQ(0, deeper.reads);
  EXPECT_EQ(0, deeper.rdma_reads);
}

TEST_F(VersionGetLatestTest, SingleReadTableOpenOnSmallSstable) {
  const uint64_t number = 20;
  const InternalKey key("key", 10, kTypeValue);
  const uint64_t size = WriteTable(number, key, "visible");
  const std::string name = TableFileName("/db", number);
  Options paranoid = options_;
  paranoid.paranoid_checks = true;
  RandomAccessFile* source = nullptr;
  ASSERT_LEVELDB_OK(env_->NewRandomAccessFile(name, &source, 1));
  std::unique_ptr<RandomAccessFile> file(source);
  Table* opened = nullptr;
  ASSERT_LEVELDB_OK(Table::Open(paranoid, file.get(), size, &opened));
  {
    std::unique_ptr<Table> table(opened);
    std::unique_ptr<Iterator> index(table->NewIteratorOfIndexBlock());
    index->SeekToFirst();
    ASSERT_TRUE(index->Valid()) << index->status().ToString();
    EXPECT_EQ(key.Encode(), index->key());
    index->Next();
    EXPECT_FALSE(index->Valid());
    ASSERT_LEVELDB_OK(index->status());
  }
  EXPECT_EQ(1, env_->GetFileIo(number).rdma_reads);
  EXPECT_EQ(0, env_->GetFileIo(number).reads);
  EXPECT_EQ(1, env_->dma_frees);

  Status truncated = Table::Open(paranoid, file.get(), size + 1, &opened);
  EXPECT_EQ("Corruption: truncated sstable read", truncated.ToString());
  EXPECT_EQ(nullptr, opened);
  EXPECT_EQ(2, env_->dma_frees);

  std::string contents;
  ASSERT_LEVELDB_OK(ReadFileToString(env_, name, &contents));
  ASSERT_GT(contents.size(), Footer::kEncodedLength);
  contents[contents.size() - Footer::kEncodedLength - 1] ^= 1;
  ASSERT_LEVELDB_OK(WriteStringToFile(env_, contents, name));
  ASSERT_LEVELDB_OK(env_->NewRandomAccessFile(name, &source, 1));
  file.reset(source);
  const Status checksum = Table::Open(paranoid, file.get(), size, &opened);
  EXPECT_EQ("Corruption: block checksum mismatch", checksum.ToString());
  EXPECT_EQ(nullptr, opened);
  EXPECT_EQ(3, env_->GetFileIo(number).rdma_reads);
  EXPECT_EQ(0, env_->GetFileIo(number).reads);
  EXPECT_EQ(3, env_->dma_frees);
}

TEST_F(VersionGetLatestTest, ReturnsEmptyMatchForMiss) {
  AddFile(0, 20, 7, kTypeValue, "present");
  std::string value = "stale";
  std::optional<Version::GetMatch> match;
  LookupKey lookup("missing", 100);
  ASSERT_LEVELDB_OK(
      versions_->current()->GetLatest(ReadOptions(), lookup, &value, &match));
  EXPECT_FALSE(match.has_value());
  EXPECT_TRUE(value.empty());

  value = "unchanged on miss";
  EXPECT_TRUE(
      versions_->current()->Get(ReadOptions(), lookup, &value).IsNotFound());
  EXPECT_EQ("unchanged on miss", value);
}

TEST_F(VersionGetLatestTest, SlotBoundReplicaVersionLeavesPrimaryEnvUntouched) {
  EXPECT_EQ(1, env_->GetWhichCopy());
  AddFile(0, 20, 7, kTypeValue, "replica-only");

  std::unique_ptr<Env> primary_env(
      new VersionGetLatestTestEnv(NewMemEnv(Env::Posix()), 0));
  EXPECT_EQ(0, primary_env->GetWhichCopy());
  EXPECT_TRUE(primary_env->FileExists(TableFileName("/db", 20)).IsNotFound());

  std::string value;
  std::optional<Version::GetMatch> match;
  LookupKey lookup("key", 7);
  ASSERT_LEVELDB_OK(
      versions_->current()->GetLatest(ReadOptions(), lookup, &value, &match));
  ASSERT_TRUE(match.has_value());
  EXPECT_EQ("replica-only", value);
}

TEST_F(VersionGetLatestTest, PropagatesIoErrorAfterCandidate) {
  AddFile(0, 20, 7, kTypeValue, "candidate");
  FileMetaData missing;
  missing.number = 10;
  missing.file_size = 100;
  missing.smallest = missing.largest = InternalKey("key", 8, kTypeValue);
  missing.bloom_for_L0 = L0BloomHolder::FromKeys({"key"});
  ASSERT_TRUE(missing.bloom_for_L0);
  InstallFile(0, missing);

  std::string value = "unchanged on error";
  std::optional<Version::GetMatch> match = Version::GetMatch{1, kTypeValue};
  LookupKey lookup("key", 8);
  Status status =
      versions_->current()->GetLatest(ReadOptions(), lookup, &value, &match);
  EXPECT_TRUE(status.IsIOError()) << status.ToString();
  EXPECT_FALSE(match.has_value());
  EXPECT_EQ("unchanged on error", value);
}

TEST_F(VersionGetLatestTest, SortedRunReadsAcrossSstAndSnapshotBoundaries) {
  AddFile(0, 31, 7, kTypeValue, "before", 30, 2, 4, 26);
  AddFile(0, 30, 9, kTypeDeletion, "", 30, 2, 4, 26);
  AddFile(0, 22, 10, kTypeValue, "after", 22, 0, 27, 27);
  auto snapshot = versions_->GetAllFilesMeta();
  RecoverVersionReply reply;
  FileSetAndMeta2RecoverVersionReply(snapshot, &reply);
  FileSetAndMeta decoded;
  RecoverVersionReply2FileSetAndMeta(reply, &decoded);
  versions_->InstallFailoverFileset(decoded);

  Version* version = versions_->current();
  ASSERT_EQ(3, versions_->NumLevelFiles(0));
  ASSERT_EQ(2, versions_->NumLevelRuns(0));
  ASSERT_EQ(22u, version->l0_runs_.front().run_id);
  const auto& run = version->l0_runs_.back();
  EXPECT_EQ(30u, run.run_id);
  EXPECT_EQ(2u, run.tier);
  EXPECT_EQ(4u, run.order_min);
  EXPECT_EQ(26u, run.order_max);
  ASSERT_EQ(2u, run.files.size());
  EXPECT_EQ(30u, run.files[0]->number);
  EXPECT_EQ(31u, run.files[1]->number);
  EXPECT_EQ(28u, versions_->AllocateL0Order());

  std::string value;
  std::optional<Version::GetMatch> match;
  ASSERT_LEVELDB_OK(
      version->GetLatest(ReadOptions(), LookupKey("key", 10), &value, &match));
  ASSERT_TRUE(match);
  EXPECT_EQ(10u, match->sequence);
  EXPECT_EQ("after", value);
  ASSERT_LEVELDB_OK(
      version->GetLatest(ReadOptions(), LookupKey("key", 9), &value, &match));
  ASSERT_TRUE(match);
  EXPECT_EQ(kTypeDeletion, match->type);
  EXPECT_TRUE(
      version->Get(ReadOptions(), LookupKey("key", 9), &value).IsNotFound());
  ASSERT_LEVELDB_OK(version->Get(ReadOptions(), LookupKey("key", 8), &value));
  EXPECT_EQ("before", value);

  std::vector<Iterator*> children;
  version->AddIterators(ReadOptions(), &children);
  ASSERT_EQ(2u, children.size());
  std::unique_ptr<Iterator> run_iterator(children.back());
  std::unique_ptr<Iterator> newer_iterator(children.front());
  run_iterator->SeekToFirst();
  ASSERT_TRUE(run_iterator->Valid()) << run_iterator->status().ToString();
  EXPECT_EQ(InternalKey("key", 9, kTypeDeletion).Encode(), run_iterator->key());
  run_iterator->Next();
  ASSERT_TRUE(run_iterator->Valid()) << run_iterator->status().ToString();
  EXPECT_EQ("before", run_iterator->value().ToString());
  run_iterator->Prev();
  ASSERT_TRUE(run_iterator->Valid()) << run_iterator->status().ToString();
  EXPECT_EQ(InternalKey("key", 9, kTypeDeletion).Encode(), run_iterator->key());
  const LookupKey lookup("key", 8);
  run_iterator->Seek(lookup.internal_key());
  ASSERT_TRUE(run_iterator->Valid()) << run_iterator->status().ToString();
  EXPECT_EQ("before", run_iterator->value().ToString());
}

namespace {

class ScoreTestComparator : public Comparator {
 public:
  int Compare(const Slice& a, const Slice& b) const override {
    if (a == Slice("b") && b == Slice("z") && on_score) on_score();
    return a.compare(b);
  }
  const char* Name() const override { return "ScoreTestComparator"; }
  void FindShortestSeparator(std::string*, const Slice&) const override {}
  void FindShortSuccessor(std::string*) const override {}

  std::function<void()> on_score;
};

}  // namespace

TEST(VersionSetL0SeedTest, MainOwnsLargeNonIntraSeeds) {
  const InternalKeyComparator cmp(BytewiseComparator());
  const Options options;
  VersionSet versions("/unused", &options, nullptr, &cmp, nullptr);
  versions.participating_owners_ = {0, 1};
  versions.self_node_id_.store(1);
  versions.type = kClient;

  CompactionSeed seed;
  while (seed.shard_id < kPlannerShardCount &&
         !versions.ThisProcessOwnsShard(seed.shard_id)) {
    ++seed.shard_id;
  }
  ASSERT_LT(seed.shard_id, kPlannerShardCount);

  std::array<FileMetaData, 16> files;
  for (FileMetaData& file : files) {
    seed.files.push_back(&file);
  }
  EXPECT_FALSE(versions.ThisProcessOwnsL0Seed(seed));
  seed.is_l0_intra = true;
  EXPECT_TRUE(versions.ThisProcessOwnsL0Seed(seed));
  seed.is_l0_intra = false;
  seed.files.resize(4);
  EXPECT_TRUE(versions.ThisProcessOwnsL0Seed(seed));

  versions.type = kMain;
  versions.self_node_id_.store(0);
  ASSERT_FALSE(versions.ThisProcessOwnsShard(seed.shard_id));
  EXPECT_FALSE(versions.ThisProcessOwnsL0Seed(seed));
  for (size_t i = seed.files.size(); i < files.size(); ++i) {
    seed.files.push_back(&files[i]);
  }
  EXPECT_TRUE(versions.ThisProcessOwnsL0Seed(seed));
  seed.is_l0_intra = true;
  EXPECT_FALSE(versions.ThisProcessOwnsL0Seed(seed));
}

TEST(VersionSetL0SeedTest, RetriesAfterReservationRelease) {
  const Comparator* user_cmp = BytewiseComparator();
  const InternalKeyComparator cmp(user_cmp);
  const Options options;
  CompactionReservationTable table(user_cmp);
  VersionSet versions("/unused", &options, nullptr, &cmp, nullptr);
  versions.type = kMain;
  versions.participating_owners_ = {0, 1, 2};
  versions.self_node_id_.store(0);
  versions.SetReservationTable(&table);

  FileSetAndMeta snapshot;
  snapshot.fileset.resize(config::kNumLevels);
  auto& l0 = snapshot.fileset[0];
  for (uint64_t i = 0; i < 32; ++i) {
    auto& file = l0.emplace_back();
    file.number = i + 1;
    file.file_size = 1024;
    file.smallest = file.largest =
        InternalKey("key" + std::to_string(100 + i), 1, kTypeValue);
    file.l0_run_id = 1;
    file.l0_tier = 1;
    file.l0_order_min = 1;
    file.l0_order_max = 32;
  }
  for (uint64_t number = 33; number <= 41; ++number) {
    auto& file = l0.emplace_back();
    file.number = number;
    file.file_size = 1024;
    file.smallest = InternalKey("key100", number, kTypeValue);
    file.largest = InternalKey("key131", number, kTypeValue);
    file.l0_run_id = number;
    file.l0_order_min = file.l0_order_max = number;
  }
  versions.InstallFailoverFileset(snapshot);

  Version* current = versions.current();
  ASSERT_EQ(41, versions.NumLevelFiles(0));
  ASSERT_EQ(10, versions.NumLevelRuns(0));
  std::vector<CompactionSeed> seeds;
  EnumerateSeeds(0, current->files_[0], user_cmp, &seeds);
  ASSERT_EQ(1u, seeds.size());
  ASSERT_FALSE(seeds[0].is_l0_intra);
  ASSERT_EQ(41u, seeds[0].files.size());
  EXPECT_TRUE(versions.ThisProcessOwnsL0Seed(seeds[0]));
  ASSERT_TRUE(versions.NeedsCompaction());

  versions.BlockShard(0, seeds[0].shard_id);
  versions.Finalize(current);
  EXPECT_TRUE(versions.HasDeferredCompactionRetry());
  EXPECT_FALSE(versions.NeedsCompaction());

  versions.BumpReservationGeneration();
  versions.Finalize(current);
  EXPECT_FALSE(versions.HasDeferredCompactionRetry());
  EXPECT_TRUE(versions.NeedsCompaction());
}

TEST(VersionSetLogAndApplyTest,
     ScoresOffMutexAndRecomputesAfterReservationChange) {
  ScoreTestComparator user_cmp;
  const InternalKeyComparator cmp(&user_cmp);
  const Options options;
  CompactionReservationTable table(&user_cmp);
  VersionSet versions("/unused", &options, nullptr, &cmp, nullptr);
  versions.type = kClient;
  versions.SetReservationTable(&table);
  versions.participating_owners_ = {0};
  versions.self_node_id_.store(0);

  VersionEdit edit;
  const InternalKey a("a", 1, kTypeValue);
  const InternalKey b("b", 1, kTypeValue);
  const InternalKey z("z", 1, kTypeValue);
  edit.AddFile(0, 10, 1024, a, z);
  edit.AddFile(0, 11, 1024, b, z);

  port::Mutex mu;
  bool observed_unlocked = false;
  user_cmp.on_score = [&] {
    if (observed_unlocked) return;
    std::thread reserve([&] {
      if (!mu.TryLock()) return;
      observed_unlocked = true;
      ReserveRequest req;
      req.job_id = 1;
      req.source_level = 0;
      req.input_files = {10, 11};
      req.source_write = {"a", "z", 0, false};
      req.output_write.level = -1;
      req.grandparent_read.level = -1;
      EXPECT_LEVELDB_OK(table.TryReserve(req));
      versions.BumpReservationGeneration();
      mu.Unlock();
    });
    reserve.join();
  };
  mu.Lock();
  const Status s = versions.LogAndApply(&edit, &mu);
  mu.Unlock();

  ASSERT_LEVELDB_OK(s);
  EXPECT_TRUE(observed_unlocked);
  EXPECT_EQ(2, versions.NumLevelFiles(0));
  EXPECT_EQ(0, versions.current()->GetCompactionScore());
}

TEST(VersionSetGcTest, RecoverFilesetRoundTrip) {
  FileSetAndMeta files;
  files.fileset.resize(config::kNumLevels);
  files.gc_meta = {(uint64_t{1} << 48) + 3, 7, (uint64_t{1} << 42) + 1};
  RecoverVersionReply reply;
  FileSetAndMeta2RecoverVersionReply(files, &reply);
  ASSERT_TRUE(reply.has_gc_meta());

  RecoverVersionReply parsed;
  ASSERT_TRUE(parsed.ParseFromString(reply.SerializeAsString()));
  FileSetAndMeta decoded;
  RecoverVersionReply2FileSetAndMeta(parsed, &decoded);
  EXPECT_EQ(config::kNumLevels, decoded.fileset.size());
  EXPECT_EQ(files.gc_meta, decoded.gc_meta);

  const InternalKeyComparator cmp(BytewiseComparator());
  const Options options;
  CompactionReservationTable reservations(cmp.user_comparator());
  VersionSet versions("/unused", &options, nullptr, &cmp, nullptr);
  versions.type = kClient;
  versions.SetReservationTable(&reservations);
  versions.InstallFailoverFileset(decoded);
  EXPECT_EQ(files.gc_meta, versions.current()->GcMeta());
  EXPECT_EQ(files.gc_meta, versions.LastInstalledGcMeta());
  EXPECT_EQ(files.gc_meta, versions.GetAllFilesMeta().gc_meta);
}

TEST(VersionSetGcTest, InheritsInstalledSequenceAndTracksPinnedVersions) {
  const InternalKeyComparator cmp(BytewiseComparator());
  Options options;
  options.which_copy = 2;
  CompactionReservationTable reservations(cmp.user_comparator());
  VersionSet versions("/unused", &options, nullptr, &cmp, nullptr);
  versions.type = kClient;
  versions.SetReservationTable(&reservations);
  port::Mutex mu;
  MutexLock lock(&mu);

  VersionEdit first;
  first.SetGcVersionBoundary({5, 0, 1});
  const VersionGcMeta five{1, 2, 5};
  const auto prepared = versions.GcMetaForEdit(first);
  EXPECT_EQ(five, prepared);
  ASSERT_LEVELDB_OK(versions.LogAndApply(&first, &mu, true, &prepared));
  EXPECT_EQ(five, versions.current()->GcMeta());
  versions.current()->Ref();
  std::unique_ptr<Version, void (*)(Version*)> pinned(
      versions.current(), [](Version* version) { version->Unref(); });

  VersionEdit flush;
  const InternalKey key("a", 1, kTypeValue);
  flush.AddFile(0, 10, 1024, key, key);
  EXPECT_EQ(five, versions.GcMetaForEdit(flush));
  ASSERT_LEVELDB_OK(versions.LogAndApply(&flush, &mu));
  EXPECT_EQ(five, versions.current()->GcMeta());

  VersionEdit next;
  next.SetGcVersionBoundary({8, 5, 2});
  ASSERT_LEVELDB_OK(versions.LogAndApply(&next, &mu));
  EXPECT_EQ(8u, versions.current()->GcVtSeq());
  EXPECT_EQ(5u, versions.MinLiveVersionGcSeqLocked(1, 2));
  pinned.reset();
  EXPECT_EQ(8u, versions.MinLiveVersionGcSeqLocked(1, 2));
  EXPECT_EQ(0u, versions.MinLiveVersionGcSeqLocked(1, 3));

  VersionEdit stale;
  stale.gc_meta = {1, 2, 3};
  ASSERT_LEVELDB_OK(versions.LogAndApply(&stale, &mu));
  EXPECT_EQ(8u, versions.current()->GcVtSeq());
  VersionEdit other_pool;
  other_pool.gc_meta = {2, 2, 1};
  ASSERT_LEVELDB_OK(versions.LogAndApply(&other_pool, &mu));
  EXPECT_EQ(other_pool.gc_meta, versions.LastInstalledGcMeta());
  EXPECT_FALSE(versions.GetGcVersionBoundary().has_value());
  EXPECT_EQ(1u, versions.MinLiveVersionGcSeqLocked(2, 2));
  EXPECT_EQ(0u, versions.MinLiveVersionGcSeqLocked(1, 2));
}

TEST(VersionSetGcTest, ReclaimsRetiredSuperVersionWhileIdle) {
  const InternalKeyComparator cmp(BytewiseComparator());
  Options options;
  CompactionReservationTable reservations(cmp.user_comparator());
  VersionSet versions("/unused", &options, nullptr, &cmp, nullptr);
  versions.type = kClient;
  versions.SetReservationTable(&reservations);
  port::Mutex mu;
  MutexLock lock(&mu);
  FileSetAndMeta files;
  files.gc_meta = {1, 2, 5};
  versions.InstallFailoverFileset(files);

  auto old = std::make_unique<DBImpl::SuperVersion>();
  old->version = versions.current();
  old->version->Ref();
  const auto* view = old.get();
  std::vector<std::unique_ptr<const DBImpl::SuperVersion>> retired;
  retired.push_back(std::move(old));
  files.gc_meta.vt_seq = 8;
  versions.InstallFailoverFileset(files);

  {
    view->readers.fetch_add(1);
    const DBImpl::SuperVersionRead reader(view);
    EXPECT_EQ(0u, DBImpl::SuperVersion::ReclaimRetiredLocked(retired));
    EXPECT_EQ(5u, versions.MinLiveVersionGcSeqLocked(1, 2));
  }
  EXPECT_EQ(1u, DBImpl::SuperVersion::ReclaimRetiredLocked(retired));
  EXPECT_TRUE(retired.empty());
  EXPECT_EQ(8u, versions.MinLiveVersionGcSeqLocked(1, 2));
}

}  // namespace leveldb
