#include "db/compaction_io_gate.h"
#include "db/db_impl.h"
#include "db/fault_env_test_util.h"
#include "db/filename.h"
#include "db/table_cache.h"
#include "distributed_env_impl/spdk_file.h"
#include "gtest/gtest.h"
#include "leveldb/env.h"
#include "leveldb/iterator.h"
#include "leveldb/options.h"
#include "leveldb/table_builder.h"
#include "util/testutil.h"

#include <string>
#include <vector>

namespace leveldb {
namespace {

class RecordingEnv : public EnvWrapper {
 public:
  explicit RecordingEnv(Env* target) : EnvWrapper(target) {}

  std::vector<spdk_env::BlockReturnExtent> deallocated;

  void ReturnDataBlockExtents(std::vector<spdk_env::BlockReturnExtent> extents,
                              int slot) override {
    EXPECT_EQ(slot, 2);
    deallocated.insert(deallocated.end(), extents.begin(), extents.end());
  }
};

TEST(CompactionAttemptResourcesTest, RetryOnlyFillsMissingSubcompactionSlots) {
  std::vector<char> filled{1, 0, 1, 0};
  std::vector<SubCompactionRet> results(4);
  results[0].allocated_extents.push_back({10, 2, {}});
  results[2].allocated_extents.push_back({30, 3, {}});
  std::vector<int> retried;
  const auto status = RetryMissingSubcompactions(
      &filled, &results, [&](int task, SubCompactionRet* ret) {
        retried.push_back(task);
        ret->ok = true;
        ret->allocated_extents.push_back(
            {static_cast<uint64_t>(task * 10 + 10), 1, {}});
        return Status::OK();
      });
  ASSERT_TRUE(status.ok()) << status.ToString();
  EXPECT_EQ(retried, (std::vector<int>{1, 3}));
  EXPECT_EQ(filled, (std::vector<char>{1, 1, 1, 1}));
  EXPECT_EQ(results[0].allocated_extents[0].count, 2u);
  EXPECT_EQ(results[1].allocated_extents[0].start, 20u);
  EXPECT_EQ(results[2].allocated_extents[0].count, 3u);
  EXPECT_EQ(results[3].allocated_extents[0].start, 40u);
}

TEST(CompactionAttemptResourcesTest,
     AbandonDrainsWithoutPublishingAndReclaimsExactObject) {
  struct Client {
    unsigned puts = 0;
    Status PutFileMeta(spdk_env::BlobfsDistributedFileMeta&) {
      ++puts;
      return Status::OK();
    }
    Status AppendToFileAsync(spdk_env::BlobfsDistributedFileMeta&, size_t,
                             const char*, my_signal::MySignal* signal) {
      signal->Notify();
      return Status::OK();
    }
    Status AppendFromDmaBufferToFileAsync(
        spdk_env::BlobfsDistributedFileMeta& meta, size_t size,
        const char* data, my_signal::MySignal* signal) {
      return AppendToFileAsync(meta, size, data, signal);
    }
  } client;
  class DeferredEnv : public EnvWrapper {
   public:
    DeferredEnv() : EnvWrapper(Env::Posix()) {}
    bool SupportsDeferredBlobPublish() const override { return true; }
    Status RemoveDeferredBlob(
        const spdk_env::BlobfsDistributedFileMeta& meta) override {
      removed.push_back(meta.GetFileName());
      return Status::OK();
    }
    Status RemoveFile(const std::string&) override {
      ADD_FAILURE() << "rollback used the file name";
      return Status::OK();
    }

    std::vector<std::string> removed;
  } env;
  spdk_env::BlobfsDistributedFileMeta meta;
  meta.SetFileName("001122.ldb");
  meta.SetWhichCopy(0);
  meta.SetStorageNodeName("Node4n1");
  meta.SetFileSize(4096);
  meta.SetClusterList({5});

  CompactionState compact(nullptr);
  compact.outputs.emplace_back();
  compact.current_output()->number = 1122;
  compact.outfile = new env_main::SpdkWritableFile(std::move(meta), &client);
  AbandonOpenCompactionOutput(&compact, &env);
  ReclaimCompactionOutputFiles(&env, "", compact.outputs);
  EXPECT_EQ(compact.outfile, nullptr);
  EXPECT_TRUE(compact.current_output()->deferred_reclaimed);
  EXPECT_EQ(client.puts, 0u);
  EXPECT_EQ(env.removed, (std::vector<std::string>{"001122.ldb"}));
}

class StubBuilder : public TableBuilder {
 public:
  StubBuilder(const Options& options, WritableFile* file, bool fail_add,
              bool fail_finish)
      : TableBuilder(options, file),
        fail_add_(fail_add),
        fail_finish_(fail_finish) {}

  void AddDataBlock(const std::vector<uint64_t>&, const std::vector<uint64_t>&,
                    const std::string&, const std::string&) override {
    if (fail_add_) {
      rep_->status = Status::IOError("injected add");
      return;
    }
    data_block_cnt_++;
  }

  int DataBlockCnt() override { return data_block_cnt_; }

  Status Finish(bool) override {
    rep_->closed = true;
    if (fail_finish_) {
      return Status::IOError("injected finish");
    }
    return Status::OK();
  }

 private:
  bool fail_add_;
  bool fail_finish_;
  int data_block_cnt_ = 0;
};

class CompactionIoGateTest : public testing::Test {
 public:
  CompactionIoGateTest() : env_(Env::Posix()), fault_env_(env_) {
    options_.copy_cnt = 0;
    options_.compression = kNoCompression;
    options_.env = &fault_env_;
    options_.spdk_env = env_;
  }

  void SetUp() override {
    ASSERT_LEVELDB_OK(env_->GetTestDirectory(&dbname_));
    dbname_ += "/compaction_io_gate_test";
    env_->CreateDir(dbname_);
  }

  void TearDown() override {
    std::vector<std::string> files;
    env_->GetChildren(dbname_, &files);
    for (const auto& f : files) {
      env_->RemoveFile(dbname_ + "/" + f);
    }
    env_->RemoveDir(dbname_);
  }

  static std::string IKey(const char* user) {
    std::string ikey(user);
    ikey.append(8, '\0');
    return ikey;
  }

  Env* env_;
  test::FaultEnv fault_env_;
  Options options_;
  std::string dbname_;
};

TEST_F(CompactionIoGateTest, FindTableFailureDoesNotYieldHandle) {
  TableCache cache(dbname_, options_, 16, nullptr);
  Cache::Handle* handle = nullptr;
  Status s = cache.FindTable(99, 128, &handle);
  EXPECT_FALSE(s.ok());
  EXPECT_EQ(handle, nullptr);

  Iterator* it = cache.NewIndexBlockIterator(99, 128, &s);
  EXPECT_FALSE(s.ok());
  EXPECT_EQ(it, nullptr);
}

TEST_F(CompactionIoGateTest, TableCacheDoesNotReuseIndexFromPreviousSlot) {
  class SlotFile : public RandomAccessFile {
   public:
    explicit SlotFile(RandomAccessFile* file) : file_(file) {}

    Status Read(uint64_t offset, size_t size, Slice* result,
                char* scratch) const override {
      return file_->Read(offset, size, result, scratch);
    }

    Status ReadToRdmaBuffer(uint64_t offset, size_t size, Slice* result,
                            char** buffer) override {
      *buffer = new char[size];
      return Read(offset, size, result, *buffer);
    }

   private:
    std::unique_ptr<RandomAccessFile> file_;
  };

  class SlotEnv : public EnvWrapper {
   public:
    explicit SlotEnv(Env* target) : EnvWrapper(target) {}

    int GetWhichCopy() const override { return slot; }

    Status NewRandomAccessFile(const std::string& name, RandomAccessFile** file,
                               int which_copy) override {
      const int copy = which_copy < 0 ? slot : which_copy;
      RandomAccessFile* backing = nullptr;
      Status status = target()->NewRandomAccessFile(name + std::to_string(copy),
                                                    &backing, -1);
      *file = status.ok() ? new SlotFile(backing) : nullptr;
      return status;
    }

    void FreeDmaBuffer(char*& buffer) override {
      delete[] buffer;
      buffer = nullptr;
    }

    int slot = 0;
  } slot_env(env_);
  options_.spdk_env = &slot_env;
  const uint64_t file_number = 99;
  uint64_t sizes[2];
  const char* keys[] = {"old", "new"};
  for (int slot = 0; slot < 2; ++slot) {
    WritableFile* file = nullptr;
    ASSERT_LEVELDB_OK(env_->NewWritableFile(
        TableFileName(dbname_, file_number) + std::to_string(slot), &file));
    std::unique_ptr<WritableFile> owned(file);
    TableBuilder builder(options_, file);
    builder.Add(keys[slot], "value");
    ASSERT_LEVELDB_OK(builder.Finish(true));
    sizes[slot] = builder.FileSize();
    ASSERT_LEVELDB_OK(file->Close());
  }

  TableCache cache(dbname_, options_, 16, nullptr);
  Status status;
  std::unique_ptr<Iterator> old_index(
      cache.NewIndexBlockIterator(file_number, sizes[0], &status));
  ASSERT_LEVELDB_OK(status);
  old_index->SeekToFirst();
  ASSERT_TRUE(old_index->Valid());

  cache.Evict(file_number);
  slot_env.slot = 1;
  std::unique_ptr<Iterator> late_index(
      cache.NewIndexBlockIterator(file_number, sizes[0], &status, 0));
  ASSERT_LEVELDB_OK(status);
  late_index->SeekToFirst();
  ASSERT_TRUE(late_index->Valid());
  EXPECT_EQ(old_index->key().ToString(), late_index->key().ToString());

  std::unique_ptr<Iterator> new_index(
      cache.NewIndexBlockIterator(file_number, sizes[1], &status));
  ASSERT_LEVELDB_OK(status);
  new_index->SeekToFirst();
  ASSERT_TRUE(new_index->Valid());
  EXPECT_NE(old_index->key().ToString(), new_index->key().ToString());
  cache.EvictSlot(0);
  ASSERT_LEVELDB_OK(
      env_->RemoveFile(TableFileName(dbname_, file_number) + "0"));
  ASSERT_LEVELDB_OK(
      env_->RemoveFile(TableFileName(dbname_, file_number) + "1"));
  Cache::Handle* handle = nullptr;
  EXPECT_FALSE(cache.FindTable(file_number, sizes[0], &handle, 0).ok());
  ASSERT_LEVELDB_OK(cache.FindTable(file_number, sizes[1], &handle, 1));
  cache.GetCache()->Release(handle);
}

TEST_F(CompactionIoGateTest, OpenCreateFailureDoesNotUseBuilder) {
  CompactionState compact(nullptr);
  DataBlockMeta block;
  block.min_internal_key = IKey("a");
  block.max_internal_key = IKey("b");
  std::vector<DataBlockMeta*> blocks{&block};

  auto open_fail = [](CompactionState*) {
    return Status::IOError("injected create");
  };
  auto finish_unused = [](CompactionState*, Iterator*) {
    ADD_FAILURE() << "finish must not run after open failure";
    return Status::OK();
  };

  Status s = WriteCompactionOutputTables(&compact, blocks, 64 * 1024 * 1024,
                                         4096, open_fail, finish_unused);
  EXPECT_FALSE(s.ok());
  EXPECT_EQ(compact.builder, nullptr);
  EXPECT_TRUE(compact.outputs.empty());
}

TEST_F(CompactionIoGateTest, AddDataBlockFailureStopsAndReclaims) {
  CompactionState compact(nullptr);
  DataBlockMeta block;
  block.offset = {1};
  block.size = {2};
  block.min_internal_key = IKey("a");
  block.max_internal_key = IKey("b");
  std::vector<DataBlockMeta*> blocks{&block};

  auto* self = this;
  auto open_stub = [self](CompactionState* c) {
    CompactionState::Output out;
    out.number = 3;
    out.file_size = 0;
    out.smallest.Clear();
    out.largest.Clear();
    c->outputs.push_back(out);
    Status s = self->fault_env_.NewWritableFile(
        TableFileName(self->dbname_, out.number), &c->outfile);
    if (!s.ok()) {
      return s;
    }
    c->builder = new StubBuilder(self->options_, c->outfile, true, false);
    return s;
  };
  auto finish_unused = [](CompactionState*, Iterator*) {
    ADD_FAILURE() << "finish must not run after AddDataBlock failure";
    return Status::OK();
  };

  Status s = WriteCompactionOutputTables(&compact, blocks, 64 * 1024 * 1024,
                                         4096, open_stub, finish_unused);
  EXPECT_FALSE(s.ok());
  AbandonOpenCompactionOutput(&compact);
  ReclaimCompactionOutputFiles(&fault_env_, dbname_, compact.outputs);
  EXPECT_TRUE(env_->FileExists(TableFileName(dbname_, 3)).IsNotFound());
}

TEST_F(CompactionIoGateTest, FinishFailureRemovesFile) {
  CompactionState compact(nullptr);
  DataBlockMeta block;
  block.offset = {1};
  block.size = {2};
  block.min_internal_key = IKey("a");
  block.max_internal_key = IKey("b");
  std::vector<DataBlockMeta*> blocks{&block};

  auto* self = this;
  auto open_stub = [self](CompactionState* c) {
    CompactionState::Output out;
    out.number = 4;
    out.file_size = 0;
    out.smallest.Clear();
    out.largest.Clear();
    c->outputs.push_back(out);
    Status s = self->fault_env_.NewWritableFile(
        TableFileName(self->dbname_, out.number), &c->outfile);
    if (!s.ok()) {
      return s;
    }
    c->builder = new StubBuilder(self->options_, c->outfile, false, true);
    return s;
  };
  auto finish = [self](CompactionState* c, Iterator* input) {
    return FinishCompactionOutputFileOnEnv(c, input, &self->fault_env_,
                                           self->dbname_);
  };

  Status s = WriteCompactionOutputTables(&compact, blocks, 64 * 1024 * 1024,
                                         4096, open_stub, finish);
  EXPECT_FALSE(s.ok());
  ReclaimCompactionOutputFiles(&fault_env_, dbname_, compact.outputs);
  EXPECT_TRUE(env_->FileExists(TableFileName(dbname_, 4)).IsNotFound());
}

TEST_F(CompactionIoGateTest, L0OutputSplitKeepsBloomCoverageForEachSst) {
  InternalKeyComparator icmp(BytewiseComparator());
  VersionSet versions(dbname_, &options_, nullptr, &icmp, nullptr);
  CompactionSeed seed;
  seed.is_l0_intra = true;
  std::unique_ptr<Compaction> compaction(
      versions.BuildShadowCompaction(0, 0, seed));
  ASSERT_TRUE(compaction->is_l0_intra());
  CompactionState compact(compaction.get());
  const auto rewritten = L0BloomBitmap::BuildFromKeys({"a", "c", "j", "l"});
  const auto reused = L0BloomHolder::FromKeys({"e", "g"});
  DataBlockMeta left, middle, right;
  left.min_internal_key = IKey("a");
  left.max_internal_key = IKey("c");
  left.rewritten_bloom = rewritten;
  middle.min_internal_key = IKey("e");
  middle.max_internal_key = IKey("g");
  middle.source_file_number = 20;
  middle.source_bloom = reused;
  right.min_internal_key = IKey("j");
  right.max_internal_key = IKey("l");
  right.rewritten_bloom = rewritten;

  const auto open = [&](CompactionState* c) {
    auto& output = c->outputs.emplace_back();
    output.number = 21 + c->outputs.size();
    Status s = fault_env_.NewWritableFile(TableFileName(dbname_, output.number),
                                          &c->outfile);
    if (s.ok()) {
      c->builder = new StubBuilder(options_, c->outfile, false, false);
    }
    return s;
  };
  const auto finish = [&](CompactionState* c, Iterator* input) {
    return FinishCompactionOutputFileOnEnv(c, input, &fault_env_, dbname_);
  };
  const Status status = WriteCompactionOutputTables(
      &compact, {&left, &middle, &right}, 8192, 4096, open, finish);
  if (!status.ok()) AbandonOpenCompactionOutput(&compact);
  ASSERT_LEVELDB_OK(status);
  ASSERT_EQ(2u, compact.outputs.size());
  const auto& first = compact.outputs[0];
  const auto& second = compact.outputs[1];
  ASSERT_TRUE(first.bloom_for_L0);
  ASSERT_TRUE(second.bloom_for_L0);
  const Comparator* user_cmp = icmp.user_comparator();
  EXPECT_EQ("a", first.smallest.user_key().ToString());
  EXPECT_EQ("g", first.largest.user_key().ToString());
  for (const auto* key : {"a", "c", "e", "g"}) {
    EXPECT_TRUE(first.bloom_for_L0->MayContain(key, user_cmp)) << key;
  }
  EXPECT_FALSE(first.bloom_for_L0->MayContain("j", user_cmp));
  EXPECT_EQ("j", second.smallest.user_key().ToString());
  EXPECT_EQ("l", second.largest.user_key().ToString());
  EXPECT_TRUE(second.bloom_for_L0->MayContain("j", user_cmp));
  EXPECT_TRUE(second.bloom_for_L0->MayContain("l", user_cmp));
  EXPECT_FALSE(second.bloom_for_L0->MayContain("e", user_cmp));
  EXPECT_FALSE(second.bloom_for_L0->MayContain("k", user_cmp));
}

TEST_F(CompactionIoGateTest, SyncFailureRemovesFile) {
  fault_env_.fail_sync = true;
  CompactionState compact(nullptr);
  CompactionState::Output out;
  out.number = 5;
  compact.outputs.push_back(out);
  ASSERT_LEVELDB_OK(fault_env_.NewWritableFile(
      TableFileName(dbname_, out.number), &compact.outfile));
  compact.builder = new TableBuilder(options_, compact.outfile);
  compact.builder->Add("k", "v");
  Status s =
      FinishCompactionOutputFileOnEnv(&compact, nullptr, &fault_env_, dbname_);
  EXPECT_FALSE(s.ok());
  EXPECT_TRUE(
      env_->FileExists(TableFileName(dbname_, out.number)).IsNotFound());
}

TEST(CompactionAttemptResourcesTest, ReclaimReturnsNewBlocksAndIsIdempotent) {
  Env* posix = Env::Posix();
  RecordingEnv env(posix);
  const spdk_env::BlockGrant grant{{7, 21}, 4, 8, 1};
  std::vector<spdk_env::BlockReturnExtent> new_blocks{{10, 4, grant}};

  ReclaimCompactionDataBlocks(&env, &new_blocks, 2);

  ASSERT_EQ(env.deallocated.size(), 1U);
  EXPECT_EQ(env.deallocated[0].start, 10U);
  EXPECT_EQ(env.deallocated[0].count, 4U);
  EXPECT_TRUE(env.deallocated[0].grant == grant);
  EXPECT_TRUE(new_blocks.empty());

  ReclaimCompactionDataBlocks(&env, &new_blocks, 2);
  EXPECT_EQ(env.deallocated.size(), 1U);
}

TEST(CompactionAttemptResourcesTest, ReclaimSkipsEmptyAndNull) {
  RecordingEnv env(Env::Posix());
  std::vector<spdk_env::BlockReturnExtent> empty;
  std::vector<spdk_env::BlockReturnExtent> kept{{7, 1, {}}};
  ReclaimCompactionDataBlocks(&env, &empty, 2);
  ReclaimCompactionDataBlocks(&env, nullptr, 2);
  ReclaimCompactionDataBlocks(nullptr, &kept, 2);
  EXPECT_TRUE(env.deallocated.empty());
  ASSERT_EQ(kept.size(), 1U);
  EXPECT_EQ(kept[0].start, 7U);
}

TEST(CompactionAttemptReplyTest, RoundTripPreservesReturnAuthorization) {
  SubCompactionRet result;
  const spdk_env::BlockGrant grant{{7, 21}, 4, 8, 3};
  result.allocated_extents.push_back({10, 4, grant});
  DoSubCompactionReply reply;
  SubCompactionRet2DoSubCompactionReply(result, &reply);
  SubCompactionRet decoded;
  DoSubCompactionReply2SubCompactionRet(reply, decoded);
  ASSERT_EQ(decoded.allocated_extents.size(), 1U);
  EXPECT_EQ(decoded.allocated_extents[0].start, 10U);
  EXPECT_EQ(decoded.allocated_extents[0].count, 4U);
  EXPECT_TRUE(decoded.allocated_extents[0].grant == grant);
}

TEST(CompactionAttemptReplyTest, FailedFlagRoundTrip) {
  SubCompactionRet failed;
  failed.ok = false;
  DoSubCompactionReply reply;
  SubCompactionRet2DoSubCompactionReply(failed, &reply);
  EXPECT_TRUE(reply.failed());

  SubCompactionRet parsed;
  DoSubCompactionReply2SubCompactionRet(reply, parsed);
  EXPECT_FALSE(parsed.ok);

  SubCompactionRet ok_ret;
  DoSubCompactionReply ok_reply;
  SubCompactionRet2DoSubCompactionReply(ok_ret, &ok_reply);
  EXPECT_FALSE(ok_reply.failed());
  SubCompactionRet parsed_ok;
  DoSubCompactionReply2SubCompactionRet(ok_reply, parsed_ok);
  EXPECT_TRUE(parsed_ok.ok);
}

TEST_F(CompactionIoGateTest, CloseFailureRemovesFile) {
  fault_env_.fail_close = true;
  CompactionState compact(nullptr);
  CompactionState::Output out;
  out.number = 6;
  compact.outputs.push_back(out);
  ASSERT_LEVELDB_OK(fault_env_.NewWritableFile(
      TableFileName(dbname_, out.number), &compact.outfile));
  compact.builder = new TableBuilder(options_, compact.outfile);
  compact.builder->Add("k", "v");
  Status s =
      FinishCompactionOutputFileOnEnv(&compact, nullptr, &fault_env_, dbname_);
  EXPECT_FALSE(s.ok());
  EXPECT_TRUE(
      env_->FileExists(TableFileName(dbname_, out.number)).IsNotFound());
}

}  // namespace
}  // namespace leveldb

int main(int argc, char* argv[]) {
  testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
