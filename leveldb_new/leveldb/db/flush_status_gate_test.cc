#include "db/builder.h"
#include "db/db_impl_internal.h"
#include "db/dbformat.h"
#include "db/fault_env_test_util.h"
#include "db/filename.h"
#include "db/memtable.h"
#include "db/replica_mem_recovery.h"
#include "db/version_edit.h"
#include "gtest/gtest.h"
#include "leveldb/env.h"
#include "leveldb/options.h"
#include "leveldb/table_builder_async.h"
#include "table/merger.h"
#include "util/testutil.h"

#include <chrono>
#include <future>
#include <gsl/gsl>
#include <set>
#include <stdexcept>
#include <string>

struct XzxzClientChannelTestPeer {
  static void Connect(leveldb::high_parallel_client_type& client,
                      grpc::Server& server) {
    const auto channel = server.InProcessChannel({});
    for (auto& stub : client.stub_list_)
      stub = XzxzServiceTest::NewStub(channel);
  }
};

namespace leveldb {
namespace {

std::string FlushTestDirectory() {
  std::string path;
  EXPECT_TRUE(Env::Posix()->GetTestDirectory(&path).ok());
  return path + "/flush_status_gate_test";
}

class FlushStatusGateTest : public testing::Test {
 public:
  FlushStatusGateTest()
      : icmp_(BytewiseComparator()), env_(Env::Posix()), fault_env_(env_) {
    options_.copy_cnt = 0;
    options_.compression = kNoCompression;
    options_.env = &fault_env_;
  }

  void SetUp() override {
    options_.type = kMain;
    options_.which_client = -1;
    options_.client_cnt = 0;
    options_.env_posix = &fault_env_;
    dbname_ = FlushTestDirectory();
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

  MemTable* NewMem(bool with_key) {
    auto* mem = new MemTable(icmp_);
    mem->Ref();
    if (with_key) {
      mem->Add(1, kTypeValue, "k", "v");
    }
    return mem;
  }

  InternalKeyComparator icmp_;
  Env* env_;
  test::FaultEnv fault_env_;
  Options options_;
  std::string dbname_;
};

TEST_F(FlushStatusGateTest, SplitPoolEmptyIteratorKeepsOkAndZeroSize) {
  MemTable* mem = NewMem(false);
  Iterator* it = mem->NewIterator();
  FileMetaData meta;
  meta.number = 7;
  Status s = BuildTableWithSplitDataBlockPool(dbname_, &fault_env_, options_,
                                              nullptr, it, &meta);
  EXPECT_TRUE(s.ok());
  EXPECT_EQ(meta.file_size, 0u);
  delete it;
  mem->Unref();
}

TEST_F(FlushStatusGateTest, SplitPoolCreateFailureDoesNotInstall) {
  fault_env_.fail_create = true;
  MemTable* mem = NewMem(true);
  Iterator* it = mem->NewIterator();
  FileMetaData meta;
  meta.number = 8;
  Status s = BuildTableWithSplitDataBlockPool(dbname_, &fault_env_, options_,
                                              nullptr, it, &meta);
  EXPECT_FALSE(s.ok());
  EXPECT_EQ(meta.file_size, 0u);
  EXPECT_TRUE(
      env_->FileExists(TableFileNameEasy(dbname_, meta.number)).IsNotFound());
  delete it;
  mem->Unref();
}

TEST_F(FlushStatusGateTest, LegacyBuildTableCreateFailureDoesNotInstall) {
  test::ErrorEnv error_env;
  error_env.writable_file_error_ = true;
  MemTable* mem = NewMem(true);
  Iterator* it = mem->NewIterator();
  FileMetaData meta;
  meta.number = 9;
  Status s = BuildTable(dbname_, &error_env, options_, nullptr, it, &meta);
  EXPECT_FALSE(s.ok());
  EXPECT_EQ(meta.file_size, 0u);
  delete it;
  mem->Unref();
}

TEST_F(FlushStatusGateTest, LegacyBuildTableSyncFailureRemovesFile) {
  fault_env_.fail_sync = true;
  MemTable* mem = NewMem(true);
  Iterator* it = mem->NewIterator();
  FileMetaData meta;
  meta.number = 10;
  Status s = BuildTable(dbname_, &fault_env_, options_, nullptr, it, &meta);
  EXPECT_FALSE(s.ok());
  EXPECT_TRUE(
      env_->FileExists(TableFileName(dbname_, meta.number)).IsNotFound());
  delete it;
  mem->Unref();
}

TEST_F(FlushStatusGateTest, LegacyBuildTableCloseFailureRemovesFile) {
  fault_env_.fail_close = true;
  MemTable* mem = NewMem(true);
  Iterator* it = mem->NewIterator();
  FileMetaData meta;
  meta.number = 11;
  Status s = BuildTable(dbname_, &fault_env_, options_, nullptr, it, &meta);
  EXPECT_FALSE(s.ok());
  EXPECT_TRUE(
      env_->FileExists(TableFileName(dbname_, meta.number)).IsNotFound());
  delete it;
  mem->Unref();
}

}  // namespace

DBImpl::DBImpl(const Options& options)
    : env_(options.env),
      env_posix_(options.env_posix),
      internal_filter_policy_(nullptr),
      options_(options),
      owns_info_log_(false),
      owns_cache_(false),
      dbname_(FlushTestDirectory()),
      table_cache_(nullptr),
      db_lock_(nullptr),
      internal_comparator_(options.comparator),
      max_imm_tables_(kDefaultMaxImmTables),
      memtable_prealloc_watermark_pct_(kDefaultMemtablePreallocWatermarkPct),
      shutting_down_(false),
      background_work_finished_signal_(&mutex_),
      storage_failover_cv_(&mutex_),
      writer_attempt_cv_(&mutex_),
      writer_resources_{{writer_context_, nullptr}},
      writer_admission_view_{{writer_context_, nullptr}},
      background_compaction_scheduled_cnt_(0),
      manual_compaction_(nullptr),
      versions_(new VersionSet(dbname_, &options_, nullptr,
                               &internal_comparator_, this)),
      reservation_table_(
          std::make_unique<CompactionReservationTable>(options.comparator)),
      type(options.type),
      rpc_objects_(1),
      thread_pool(type == kClient ? 1 : 0, nullptr, "flush"),
      sub_compaction_parallel_worker(0, nullptr, "subCom2"),
      spdk_env_(type == kClient ? options.env : nullptr) {
  versions_->type = type;
  versions_->SetReservationTable(reservation_table_.get());
  versions_->MarkFileNumberUsed(100);
  compute_node_ids_ = {0};
}

struct MemtableSwitchTestPeer {
  static void Admit(DBImpl& db,
                    const std::shared_ptr<DBImpl::WriterContext>& writer,
                    uint64_t token) EXCLUSIVE_LOCKS_REQUIRED(db.mutex_) {
    auto* imm = new MemTable(db.internal_comparator_);
    imm->Ref();
    writer->imms.push_back({.mem = imm, .next_log_number = token});
    writer->has_imm = true;
    writer->flushing = true;
    ASSERT_TRUE(writer->flush_tokens.Queue(token));
    ASSERT_TRUE(writer->flush_tokens.Start(token));
    ++db.bg_admission_.flush_running;
    ++db.background_compaction_scheduled_cnt_;
  }

  static void LocalFlush(DBImpl& db,
                         const std::shared_ptr<DBImpl::WriterContext>& writer,
                         uint64_t token, bool sealed)
      EXCLUSIVE_LOCKS_REQUIRED(db.mutex_) {
    Admit(db, writer, token);
    auto* imm = writer->FrontImm();
    imm->Ref();
    FileMetaData file;
    file.number = token;
    file.file_size = 1024;
    file.smallest = file.largest =
        InternalKey("key", sealed ? 1 : 2, sealed ? kTypeValue : kTypeDeletion);
    db.pending_outputs_.insert(token);
    auto* edit = new VersionEdit;
    edit->SetLogNumber(sealed ? 4 : 8);
    edit->AddFile(0, file);
    db.QueueLocalFlushLocked(new LazyAppendLogArg{
        .edit = edit,
        .compact_mem_table_callback_arg = new CompactMemTableCallbackArg{
            .context = writer,
            .origin_imm = imm,
            .pending_output = token,
            .should_handle = true,
            .worker_ref = true,
            .has_output = true,
            .sealed_for_shard_epoch = sealed ? 11u : 0u,
            .successor_first_wal = 6,
            .flush_token = token}});
  }

  enum class End { Install, Cancel, Invalidate, Unknown, Error, Close };

  static void DeferredLocal(Options& options, End end) {
    DBImpl db(options);
    auto next = std::make_shared<DBImpl::WriterContext>(7);
    {
      MutexLock lock(&db.mutex_);
      db.writer_resources_[1] = next;
      db.wal_retention_by_owner_[0] = {11, 0, 0};
      auto& barrier = db.flush_order_barriers_[7];
      barrier.pending_epochs = {{0, 11}};
      barrier.waiting_sources_by_receiver = {{0, {0}}};
      LocalFlush(db, next, 17, false);
      ASSERT_EQ(db.deferred_local_flushes_.size(), 1u);
      EXPECT_EQ(db.bg_admission_.flush_running, 1);
      EXPECT_EQ(db.background_compaction_scheduled_cnt_, 1);
      EXPECT_FALSE(db.HasPendingEdit());
      EXPECT_TRUE(db.pending_outputs_.contains(17));
      if (end == End::Install) {
        LocalFlush(db, db.writer_context_, 18, true);
        ASSERT_TRUE(db.ApplyAndLogPendingEdit());
        ASSERT_LEVELDB_OK(db.bg_error_);
        const auto meta = db.versions_->GetAllFilesMeta();
        ASSERT_EQ(meta.latest_edit_id, 2u);
        ASSERT_EQ(meta.fileset[0].size(), 2u);
        std::map<uint64_t, uint64_t> order;
        for (const auto& file : meta.fileset[0])
          order[file.number] = file.l0_order_min;
        EXPECT_LT(order.at(18), order.at(17));
        EXPECT_FALSE(db.ShouldDeferFlushInstallLocked(0, 7));
        EXPECT_TRUE(db.wal_retention_by_owner_.empty());
        EXPECT_TRUE(next->FlushDrained());
      } else if (end == End::Cancel) {
        db.DrainDeferredLocalFlushesLocked(7);
      } else if (end == End::Invalidate) {
        db.storage_failover_frozen_ = true;
        ++db.storage_failover_epoch_;
        db.InvalidateFlushTokensLocked();
        db.InvalidateFlushTokensLocked();
        EXPECT_TRUE(db.ShouldDeferFlushInstallLocked(0, 7));
      } else if (end == End::Unknown) {
        db.MarkHandoffSourceFlushedLocked(0, 11);
        ASSERT_TRUE(db.ApplyAndLogPendingEdit());
        EXPECT_TRUE(db.bg_error_.IsOutcomeUnknown());
      } else if (end == End::Error) {
        db.RecordBackgroundError(Status::IOError("injected"));
      }
      if (end != End::Close) {
        db.flush_order_barriers_.erase(7);
        db.DrainDeferredLocalFlushesLocked();
        EXPECT_EQ(next->HasImm(), end != End::Install);
        EXPECT_EQ(db.pending_outputs_.contains(17), end == End::Unknown);
        EXPECT_EQ(db.obsolete_file_candidates_.contains(
                      TableFileNameEasy(db.dbname_, 17)),
                  end != End::Install && end != End::Unknown);
      }
    }
    if (end == End::Close) EXPECT_TRUE(db.CloseExplicitly().IsAborted());
    MutexLock lock(&db.mutex_);
    EXPECT_TRUE(db.deferred_local_flushes_.empty());
    EXPECT_FALSE(db.HasPendingEdit());
    EXPECT_EQ(db.bg_admission_.flush_running, 0);
    EXPECT_EQ(db.background_compaction_scheduled_cnt_, 0);
    EXPECT_EQ(next->flush_tokens.running, 0u);
    EXPECT_FALSE(next->flushing.load());
    if (end == End::Close) EXPECT_FALSE(db.pending_outputs_.contains(17));
  }

  static void ReportBarrier(Options& options) {
    using namespace std::chrono_literals;
    DBImpl db(options);
    db.client_follower_node_ids_ = {31};
    db.follower_boot_incarnations_[31] = 12;
    ActiveRangeMap base;
    base.entries = {{0, 0, "", "m", 1, 1}, {1, 31, "m", "", 2, 12}};
    ActiveReshardWindow window;
    window.map = base;
    window.map.generation = 7;
    auto& entries = window.map.entries;
    entries[0].max_user_key_not_include = entries[1].min_user_key_include = "k";
    for (auto& e : entries) {
      e.writer_generation = 7;
      ++e.shard_epoch;
    }
    {
      MutexLock lock(&db.mutex_);
      db.RegisterFlushBarrierLocked(base, window);
      EXPECT_FALSE(db.ShouldDeferFlushInstallLocked(0, 6));
      EXPECT_TRUE(db.ShouldDeferFlushInstallLocked(0, 7));
      EXPECT_FALSE(db.ShouldDeferFlushInstallLocked(31, 0));
      db.MarkHandoffSourceFlushedLocked(31, 7);
      db.RestoreHandoffPinsLocked();
      EXPECT_EQ(db.wal_retention_by_owner_.at(31), (WalRetentionPin{3, 0, 0}));
      db.compute_node_ids_.push_back(31);
      db.pending_outputs_.insert(1);
    }
    ReportFlushArg request;
    request.set_which_client(0);
    request.set_source_boot_inc(12);
    auto call = [&](bool fence) {
      auto rpc = std::make_shared<XzGrpcDeferredCallState>();
      ReportFlushReply reply;
      std::promise<void> complete;
      rpc->finish = [&] { complete.set_value(); };
      rpc->MarkProcessReturned();
      db.DoReportFlush(request, &reply, XzGrpcDeferredCompletion(rpc),
                       std::chrono::system_clock::now() + (fence ? 20s : 1s));
      if (fence) {
        MutexLock lock(&db.mutex_);
        {
          std::lock_guard executor(db.executor_outputs_mu_);
          db.confirmed_compute_failures_[31] = {31, 12, 1};
        }
        db.background_work_finished_signal_.SignalAll();
      }
      EXPECT_EQ(complete.get_future().wait_for(3s), std::future_status::ready);
      return reply.status();
    };
    EXPECT_TRUE(call(false).starts_with("Invalid argument:"));
    request.set_writer_generation(0);
    request.set_sealed_for_shard_epoch(3);
    request.set_successor_first_wal(6);
    EXPECT_EQ(call(false), "");
    {
      MutexLock lock(&db.mutex_);
      EXPECT_TRUE(db.pending_outputs_.contains(1));
      EXPECT_EQ(db.versions_->DurableEditId(), 1u);
      db.RegisterFlushBarrierLocked(base, window);
      EXPECT_TRUE(db.ShouldDeferFlushInstallLocked(31, 8));
    }
    request.clear_sealed_for_shard_epoch();
    request.clear_successor_first_wal();
    request.set_writer_generation(7);
    EXPECT_EQ(call(false), DBImpl::kFlushBarrierRetry);
    EXPECT_EQ(call(true), Status::Aborted("flush source is fenced").ToString());
    EXPECT_TRUE(db.WaitForExecutorDrain({31, 12, 1}).ok());
    MutexLock lock(&db.mutex_);
    EXPECT_FALSE(db.HasPendingEdit());
    db.MarkHandoffSourceFlushedLocked(0, 2);
    EXPECT_FALSE(db.ShouldDeferFlushInstallLocked(31, 7));
    EXPECT_FALSE(db.ShouldDeferFlushInstallLocked(0, 7));
    db.flush_order_barriers_.erase(7);
  }

  static void SingleWorker(Options& options) {
    using namespace std::chrono_literals;
    struct Service final : XzxzServiceTest::Service {
      std::atomic<int> attempts{0};
      std::string original;
      std::promise<void> blocked;
      std::promise<void> old;
      grpc::Status ReportFlush(grpc::ServerContext* context,
                               const ReportFlushArg* request,
                               ReportFlushReply* reply) override {
        EXPECT_TRUE(request->has_writer_generation());
        EXPECT_LE(context->deadline(), std::chrono::system_clock::now() +
                                           kXzGrpcDefaultTimeout + 1s);
        if (request->log_number() == 9) {
          return {grpc::StatusCode::UNAVAILABLE, "lost flush reply"};
        }
        if (request->writer_generation() == 0) {
          EXPECT_EQ(request->sealed_for_shard_epoch(), 11u);
          old.set_value();
        } else if (++attempts == 1) {
          original = request->SerializeAsString();
          reply->set_status(DBImpl::kFlushBarrierRetry);
        } else {
          EXPECT_EQ(request->SerializeAsString(), original);
          blocked.set_value();
          EXPECT_EQ(old.get_future().wait_for(5s), std::future_status::ready);
        }
        return grpc::Status::OK;
      }
    } service;
    grpc::ServerBuilder builder;
    builder.RegisterService(&service);
    auto server = builder.BuildAndStart();
    ASSERT_NE(server, nullptr);
    high_parallel_client_type client("unix:/unused-flush-test");
    XzxzClientChannelTestPeer::Connect(client, *server);
    options.type = kClient;
    options.which_client = 0;
    DBImpl db(options);
    db.closed_ = true;
    const auto cleanup = gsl::finally([&] { db.ReleaseResourcesForClose(); });
    db.grpc_to_db_manager_node = &client;
    auto next = std::make_shared<DBImpl::WriterContext>(7);
    {
      MutexLock lock(&db.mutex_);
      db.writer_resources_[1] = next;
      db.file_number_cache_.Install({17, 20});
      Admit(db, next, 7);
      db.CompactMemTableWithWorkerThread(*next, 7);
    }
    ASSERT_EQ(service.blocked.get_future().wait_for(4s),
              std::future_status::ready);
    MutexLock lock(&db.mutex_);
    EXPECT_EQ(next->flush_tokens.running, 7u);
    EXPECT_TRUE(next->HasImm());
    EXPECT_FALSE(db.wait_main_.waiting);
    Admit(db, db.writer_context_, 8);
    db.writer_context_->imms.front().sealed_for_shard_epoch = 11;
    db.writer_context_->imms.front().sealed_successor_wal = 9;
    db.CompactMemTableWithWorkerThread(*db.writer_context_, 8);
    const auto wait_for_flushes =
        [&](auto timeout) EXCLUSIVE_LOCKS_REQUIRED(db.mutex_) {
          const auto deadline = std::chrono::steady_clock::now() + timeout;
          while (db.in_flight_imm_flushes_ &&
                 std::chrono::steady_clock::now() < deadline)
            db.background_work_finished_signal_.WaitUntil(deadline);
          return db.in_flight_imm_flushes_ == 0;
        };
    ASSERT_TRUE(wait_for_flushes(7s));
    EXPECT_EQ(service.attempts, 2);
    EXPECT_TRUE(db.writer_context_->FlushDrained());
    EXPECT_TRUE(next->FlushDrained());
    EXPECT_EQ(db.bg_admission_.flush_running, 0);
    EXPECT_EQ(db.background_compaction_scheduled_cnt_, 0);
    EXPECT_TRUE(db.pending_outputs_.empty());
    EXPECT_FALSE(db.wait_main_.waiting);
    EXPECT_TRUE(db.wait_main_.flushes.empty());
    EXPECT_TRUE(db.bg_error_.ok());

    Admit(db, next, 9);
    db.CompactMemTableWithWorkerThread(*next, 9);
    ASSERT_TRUE(wait_for_flushes(3s));
    EXPECT_TRUE(db.wait_main_.waiting);
    EXPECT_TRUE(db.wait_main_.flushes.contains(19));
    EXPECT_TRUE(db.pending_outputs_.contains(19));
    EXPECT_TRUE(next->HasImm());
    EXPECT_EQ(next->flush_tokens.running, 0u);
    EXPECT_EQ(db.bg_admission_.flush_running, 0);
    EXPECT_TRUE(db.bg_error_.ok());
  }

  class WalFile final : public WritableFile {
   public:
    explicit WalFile(int slot) { meta_.SetWhichCopy(slot); }
    Status Append(const Slice&) override { return Status::OK(); }
    Status Flush() override { return Status::OK(); }
    Status Sync() override { return Status::OK(); }
    Status Close() override {
      if (on_close) return on_close();
      return Status::OK();
    }
    spdk_env::BlobfsDistributedFileMeta* GetBlobMeta() override {
      return &meta_;
    }

    void Discard() override {
      if (on_discard) on_discard();
    }

    std::function<void()> on_discard;
    std::function<Status()> on_close;

   private:
    spdk_env::BlobfsDistributedFileMeta meta_;
  };

  static MemTable* NewTable(const InternalKeyComparator& comparator,
                            uint64_t seq, const char* value) {
    auto* table = new MemTable(comparator);
    table->Ref();
    table->Add(seq, kTypeValue, "key", value);
    return table;
  }

  static void InterruptedFlush(bool installed) {
    InternalKeyComparator comparator(BytewiseComparator());
    DBImpl::WriterContext context(1);
    auto* imm = NewTable(comparator, 1, "admitted");
    context.mem = imm;
    context.RotateMemTable(
        {.log_number = 2, .mem = NewTable(comparator, 2, "active")}, 0, 0);
    context.awaiting_flush_file = installed ? 0 : 17;
    const auto seq = imm->ReplicaSeqForWrite();
    std::set<uint64_t> outputs{17};
    VersionEditLight edit;
    edit.new_files_.emplace_back(0, FileMetaData{});
    edit.new_files_.front().second.number = 17;
    std::atomic<bool> frozen{false};
    DBImpl::WaitMainState state;
    state.Enter(frozen);
    ASSERT_FALSE(state.FinishFlush(17, seq, context.generation, edit, outputs));
    EXPECT_TRUE(outputs.contains(17));
    EXPECT_FALSE(state.SettleInstalledFlush(context, seq + 1, 17, outputs));
    EXPECT_FALSE(state.SettleInstalledFlush(context, seq, 18, outputs));
    EXPECT_TRUE(state.SettleInstalledFlush(context, seq, 17, outputs));
    EXPECT_FALSE(context.HasImm());
    EXPECT_EQ(context.awaiting_flush_file, 0u);
    EXPECT_TRUE(outputs.empty());
    EXPECT_TRUE(state.flushes.empty());
    Status status;
    std::string value;
    EXPECT_TRUE(context.mem->Get(LookupKey("key", 2), &value, &status));
    EXPECT_EQ(value, "active");
    context.mem->Unref();
  }

  static void EmptyFlush() {
    InternalKeyComparator comparator(BytewiseComparator());
    DBImpl::WaitMainState state;
    state.waiting = true;
    DBImpl::WriterContext context(6);
    auto* mem = new MemTable(comparator);
    mem->Ref();
    const auto seq = mem->ReplicaSeqForWrite();
    context.imms.push_back({.mem = mem, .sealed_for_shard_epoch = 9});
    std::set<uint64_t> outputs{17, 18};
    VersionEditLight empty;
    ASSERT_FALSE(state.FinishFlush(17, seq, 5, empty, outputs));
    EXPECT_FALSE(state.SettleInstalledFlush(context, seq, 0, outputs));
    ASSERT_FALSE(state.FinishFlush(18, seq, 6, empty, outputs));
    EXPECT_FALSE(state.SettleInstalledFlush(context, seq, 18, outputs));
    EXPECT_TRUE(state.SettleInstalledFlush(context, seq, 0, outputs));
    EXPECT_EQ(outputs, (std::set<uint64_t>{17}));
    EXPECT_TRUE(state.flushes.contains(17));
    EXPECT_FALSE(state.SettleInstalledFlush(context, seq, 0, outputs));
  }

  static void TakeoverCoverage(Options& options) {
    using namespace std::chrono_literals;
    DBImpl db(options);
    db.authority_ = std::make_unique<CompactionAuthority>(
        db.reservation_table_.get(), nullptr, nullptr);
    ActiveRangeMap base;
    base.entries = {{0, 0, "", "m", 1, 10}, {1, 31, "m", "", 2, 12}};
    ActiveReshardWindow window;
    auto& map = window.map;
    map = base;
    map.generation = 7;
    map.previous_generation_ceiling = 83;
    map.routing_commit_version = 4;
    map.entries[0].max_user_key_not_include =
        map.entries[1].min_user_key_include = "p";
    for (auto& entry : map.entries) {
      entry.writer_generation = 7;
      ++entry.shard_epoch;
    }
    map.BuildHandoffSources(base.entries);
    ASSERT_LEVELDB_OK(
        window.BuildRecord(base, {{0, {2, 0, 0}}, {31, {3, 0, 0}}}));
    db.PublishActiveRangeMap(std::make_shared<ActiveRangeMap>(map));
    db.writer_context_->shard =
        std::make_shared<ShardRoutingDelta>(map.entries[0].RoutingDelta());
    ASSERT_LEVELDB_OK(db.RestoreTakeoverWindows({{7, window.record}}, {}));
    ReserveRequest request;
    ASSERT_LEVELDB_OK(db.authority_->TryReserveInMemory(&request));
    EXPECT_TRUE(request.window.preserve_tombstones);
    EXPECT_EQ(request.window.window_min_cutoff, 0u);
    ASSERT_LEVELDB_OK(
        db.reservation_table_->Release(request.job_id, request.attempt, false));
    {
      MutexLock lock(&db.mutex_);
      db.InstallSuperVersionLocked(db.versions_->current());
      const auto view = db.SnapshotSuperVersion();
      ASSERT_TRUE(view->history_shard && view->shard);
      EXPECT_EQ(view->history_shard->shard_epoch(), 1u);
      EXPECT_EQ(view->history_cutoff, 83u);
      GetArg read;
      read.set_shard_epoch(2);
      read.set_read_mode(SHARD_READ_LATEST);
      read.set_check_handoff_coverage(true);
      GetReply reply;
      auto status = view->AdmitRead(read, "n", 0, &reply);
      ASSERT_TRUE(status && status->ok());
      EXPECT_FALSE(reply.handoff_covered());
      EXPECT_FALSE(db.ShouldDeferFlushInstallLocked(0, 6));
      db.MarkHandoffSourceFlushedLocked(0, 2);
      EXPECT_TRUE(db.ShouldDeferFlushInstallLocked(0, 7));
      db.storage_failover_frozen_ = true;
      ++db.storage_freeze_transition_id_;
      db.wal_retention_by_owner_[31] = {3, 0, 0};
      db.InvalidateWalRetentionPinsLocked();
      EXPECT_TRUE(db.wal_retention_by_owner_.empty());
      EXPECT_TRUE(db.ShouldDeferFlushInstallLocked(0, 7));
      RecoverVersionReply promotion;
      promotion.add_replica_mem_groups()->set_writer_generation(7);
      promotion.add_replica_mem_batches();
      VersionEdit edit;
      EXPECT_TRUE(db.BuildHarvestedReplicaMemL0(promotion, &edit).IsAborted());
      db.storage_failover_frozen_ = false;
      db.RestoreHandoffPinsLocked();
      EXPECT_EQ(db.wal_retention_by_owner_.at(31), (WalRetentionPin{3, 0, 1}));
      EXPECT_FALSE(db.wal_retention_by_owner_.contains(0));
    }
    std::promise<void> waiting;
    auto recovery = std::async(std::launch::async, [&] {
      MutexLock lock(&db.mutex_);
      waiting.set_value();
      return db.AwaitRecoveryGenerationLocked(0, 7, 0, 1);
    });
    waiting.get_future().wait();
    {
      MutexLock lock(&db.mutex_);
      EXPECT_EQ(recovery.wait_for(0s), std::future_status::timeout);
      db.compute_node_ids_ = {0, 31};
      db.client_follower_node_ids_ = {31};
    }
    const DBImpl::ConfirmedComputeFailure failure{31, 12, 1};
    EXPECT_TRUE(db.ConfirmComputeFailure(failure));
    const auto recovered =
        db.RecoverDeadComputeReplicaMem(failure, ReplicaMemHarvestMerger{});
    {
      MutexLock lock(&db.mutex_);
      EXPECT_TRUE(recovered.ok()) << recovered.ToString();
      EXPECT_EQ(db.versions_->DurableEditId(), 1u);
      EXPECT_FALSE(db.ShouldDeferFlushInstallLocked(0, 7));
      db.MarkHandoffSourceFlushedLocked(31, 3);
    }
    ASSERT_LEVELDB_OK(recovery.get());
    db.ReleaseGlobalReshardProtection(7);
    MutexLock lock(&db.mutex_);
    db.flush_order_barriers_.clear();
    db.wal_retention_by_owner_.clear();
  }

  static void RepeatedMainFence(Options& options) {
    DBImpl db(options);
    EXPECT_TRUE(db.ConfirmComputeFailure({31, 12, 3}, true));
    EXPECT_FALSE(db.ConfirmComputeFailure({31, 13, 4}));
    EXPECT_FALSE(db.ConfirmComputeFailure({31, 13, 3}, true));
    EXPECT_TRUE(db.ConfirmComputeFailure({31, 13, 4}, true));
    EXPECT_TRUE(db.ConfirmComputeFailure({31, 13, 4}, true));
    EXPECT_FALSE(db.ConfirmComputeFailure({31, 12, 5}, true));
    EXPECT_TRUE(db.IsExecutorFenced({31, 12}));
    EXPECT_TRUE(db.IsExecutorFenced({31, 13}));
    EXPECT_FALSE(DBImpl::ExecutorActivity(&db, {31, 12}).admitted());
    EXPECT_TRUE(DBImpl::ExecutorActivity(&db, {31, 14}).admitted());
  }

  static void FrozenSeal(Options& options) {
    using namespace std::chrono_literals;
    DBImpl db(options);
    DBImpl::WriterContext old(6);
    old.mem = NewTable(db.internal_comparator_, 9, "old");
    old.logfile_number = 42;
    auto* file = new WalFile(options.which_copy);
    old.logfile = file;
    old.log = new log::Writer(file);
    auto next = std::make_shared<DBImpl::WriterContext>(7);
    next->first_wal_number = 41;
    next->shard = std::make_shared<ShardRoutingDelta>(
        ShardRouteEntry{0, 0, "", "", 9}.RoutingDelta());
    {
      MutexLock admission(&old.admission_mu);
      old.prepared_successor = next;
      old.flush_after_publication = true;
    }
    std::promise<void> closing;
    file->on_close = [&] {
      MutexLock lock(&db.mutex_);
      db.storage_failover_frozen_ = true;
      closing.set_value();
      return Status::IOError("old slot detached");
    };
    std::promise<void> started;
    db.wait_main_.Enter(db.storage_failover_frozen_);
    auto worker = std::async(std::launch::async, [&] {
      MutexLock lock(&db.mutex_);
      started.set_value();
      return db.SealWriterWal(old);
    });
    started.get_future().wait();
    {
      MutexLock lock(&db.mutex_);
      EXPECT_EQ(worker.wait_for(0s), std::future_status::timeout);
      db.wait_main_.waiting = false;
      db.storage_failover_frozen_ = false;
      db.storage_failover_cv_.SignalAll();
    }
    EXPECT_EQ(closing.get_future().wait_for(2s), std::future_status::ready);
    {
      MutexLock lock(&db.mutex_);
      ++db.storage_failover_epoch_;
      db.storage_failover_frozen_ = false;
      db.storage_failover_cv_.SignalAll();
    }
    ASSERT_LEVELDB_OK(worker.get());
    EXPECT_EQ(old.sealed_for_generation, 7u);
    ASSERT_EQ(old.imms.size(), 1u);
    EXPECT_EQ(old.imms.front().sealed_successor_wal, 41u);
    EXPECT_EQ(old.imms.front().sealed_for_shard_epoch, 9u);
    old.RetireFrontImm();
    old.mem->Unref();
    MutexLock admission(&old.admission_mu);
    EXPECT_FALSE(old.flush_after_publication);
  }

  static void InterruptedLease() {
    DBImpl::WaitMainState state;
    FileNumberLeaseCache cache;
    std::atomic<bool> frozen{false};
    if (ClassifyMainReply(false, "") == MainReply::kWaitMain)
      state.Enter(frozen);
    EXPECT_TRUE(frozen.load());
    EXPECT_EQ(state.TakeFileNumber(cache), 0u);
    cache.Install({100, 200});
    EXPECT_EQ(state.TakeFileNumber(cache), 0u);
    EXPECT_EQ(cache.TakeOne(), 100u);
  }

  static void InterruptedCommit(bool rebound) {
    class RecordingEnv : public EnvWrapper {
     public:
      RecordingEnv() : EnvWrapper(Env::Posix()) {}
      Status RemoveFile(const std::string& file, uint64_t slot) override {
        EXPECT_EQ(slot, 0u);
        EXPECT_EQ(file, TableFileName("db", 23));
        ++removed;
        return Status::OK();
      }
      void ReturnDataBlockExtents(
          std::vector<spdk_env::BlockReturnExtent> extents, int slot) override {
        EXPECT_EQ(slot, 0);
        returned += extents.size();
      }
      int removed = 0;
      size_t returned = 0;
    } env;
    DBImpl::WaitMainState state;
    std::atomic<bool> frozen{false};
    std::map<int, DBImpl::SlotCopyState> slots;
    auto& slot = slots[0];
    slot.rebind_generation.store(7);
    DbCompactionState compact(nullptr);
    compact.storage_slot = 0;
    compact.slot_guard = DBImpl::SlotCompactionGuard(&slot);
    ASSERT_FALSE(state.HoldCompactionLocked({&compact, {}, nullptr}, slots));
    EXPECT_EQ(slot.active_compactions.load(), 1u);
    EXPECT_TRUE(state.commits.empty());

    compact.outputs.push_back({.number = 23});
    compact.new_data_extents.push_back({42, 1, {}});
    StagingHandle staging{.staging_name = "job-5", .attempt_id = 5};
    if (ClassifyMainReply(false, "") == MainReply::kWaitMain)
      state.Enter(frozen);
    ASSERT_TRUE(state.HoldCompactionLocked(
        {&compact, std::move(staging), nullptr}, slots));
    EXPECT_TRUE(frozen.load());
    EXPECT_EQ(slot.active_compactions.load(), 0u);
    EXPECT_TRUE(slot.WaitForSlotCompactionIdle(0, 0));
    ASSERT_EQ(state.commits.size(), 1u);
    EXPECT_EQ(state.commits.front().staging.staging_name, "job-5");
    EXPECT_EQ(state.commits.front().compact->outputs.front().number, 23u);

    if (rebound) slot.rebind_generation.fetch_add(1);
    port::Mutex mutex;
    state.SettleHeldCompactions(mutex, [&](DBImpl::PendingMainCommit& pending) {
      EXPECT_EQ(pending.compact, &compact);
      pending.ReclaimAbortedOutputs(slot, &env, "db");
    });
    EXPECT_TRUE(state.commits.empty());
    EXPECT_EQ(env.removed, rebound ? 0 : 1);
    EXPECT_EQ(env.returned, rebound ? 0u : 1u);
  }

  static void QueueOrder(const std::string& dbname, test::FaultEnv& env) {
    InternalKeyComparator comparator(BytewiseComparator());
    DBImpl::WriterContext context(7);
    context.mem = NewTable(comparator, 1, "oldest");
    context.logfile_number = 10;
    context.logfile = new WalFile(0);
    context.RotateMemTable({.log_number = 20,
                            .logfile = new WalFile(0),
                            .mem = NewTable(comparator, 2, "newer")},
                           0, 0);
    context.RotateMemTable({.log_number = 30,
                            .logfile = new WalFile(0),
                            .mem = NewTable(comparator, 3, "third")},
                           0, 0);
    context.RotateMemTable(
        {.log_number = 40, .mem = NewTable(comparator, 4, "active")}, 0, 0);
    ASSERT_EQ(context.imms.size(), DBImpl::kDefaultMaxImmTables);

    std::vector<MemTable*> tables;
    std::vector<Iterator*> children;
    context.ForEachMemTableNewestFirst([&](MemTable* table) {
      tables.push_back(table);
      children.push_back(table->NewIterator());
    });
    ASSERT_EQ(tables.size(), 4u);
    for (const auto& [seq, expected] : {std::pair{4u, "active"},
                                        {3u, "third"},
                                        {2u, "newer"},
                                        {1u, "oldest"}}) {
      std::string value;
      Status status;
      for (auto* table : tables) {
        if (table->Get(LookupKey("key", seq), &value, &status)) break;
      }
      EXPECT_LEVELDB_OK(status);
      EXPECT_EQ(value, expected);
    }
    {
      std::unique_ptr<Iterator> merged(
          NewMergingIterator(&comparator, children.data(), children.size()));
      merged->SeekToFirst();
      for (const auto* expected : {"active", "third", "newer", "oldest"}) {
        ASSERT_TRUE(merged->Valid());
        EXPECT_EQ(merged->value().ToString(), expected);
        merged->Next();
      }
      EXPECT_FALSE(merged->Valid());
    }

    Options options;
    options.env_posix = &env;
    VersionSet versions(dbname, &options, nullptr, &comparator, nullptr);
    versions.type = kMain;
    CompactionReservationTable reservations(BytewiseComparator());
    versions.SetReservationTable(&reservations);
    ASSERT_LEVELDB_OK(versions.ReserveTakeoverManifest(41));
    port::Mutex mu;
    auto install = [&](uint64_t token) {
      auto& tokens = context.flush_tokens;
      EXPECT_TRUE(tokens.Queue(token));
      EXPECT_TRUE(tokens.Start(token));
      auto& front = context.imms.front();
      if (front.old_logfile) {
        DBImpl::ImmFlushEntry wal{
            .old_logfile = std::exchange(front.old_logfile, nullptr)};
        EXPECT_LEVELDB_OK(wal.CloseOldWal(true));
        --front.wal_owner->pending_wal_closes;
      }
      VersionEdit edit;
      edit.SetLogNumber(front.next_log_number);
      MutexLock lock(&mu);
      const auto status = versions.LogAndApply(&edit, &mu);
      if (status.ok()) context.RetireFrontImm();
      EXPECT_TRUE(tokens.Finish(token));
      return status;
    };
    env.fail_sync = true;
    EXPECT_TRUE(install(1).IsIOError());
    EXPECT_EQ(versions.LogNumber(), 0u);
    ASSERT_EQ(context.imms.size(), 3u);
    EXPECT_EQ(context.FrontImm(), tables.back());
    EXPECT_EQ(context.pending_wal_closes, 2);
    EXPECT_EQ(context.imms.front().next_log_number, 20u);
    env.fail_sync = false;
    for (uint64_t floor : {20u, 30u, 40u}) {
      ASSERT_TRUE(context.has_imm.load(std::memory_order_acquire));
      ASSERT_LEVELDB_OK(install(floor));
      EXPECT_EQ(versions.LogNumber(), floor);
    }
    EXPECT_TRUE(context.FlushDrained());
    EXPECT_FALSE(context.has_imm.load(std::memory_order_acquire));
    context.mem->Unref();
  }

  struct WalEnv : EnvWrapper {
    explicit WalEnv(Options& options) : EnvWrapper(Env::Posix()) {
      options.env = this;
      options.type = kClient;
      options.which_client = 0;
      options.which_copy = 2;
    }

    Status NewWritableFileWithEasyFileName(const std::string& name,
                                           WritableFile** result, uint64_t mb,
                                           bool create_new,
                                           const ProcessIdentity*) override {
      EXPECT_TRUE(create_new);
      EXPECT_EQ(mb, config::kInitWalFileSizeMb);
      EXPECT_EQ(name, LogFileNameEasy("", 300 + created));
      ++created;
      if (on_create) on_create();
      auto* file = new WalFile(slot);
      file->on_discard = [this] { ++discarded; };
      file->on_close = [this, name] {
        EXPECT_TRUE(closed_files.insert(name).second);
        ++closed;
        return Status::OK();
      };
      *result = file;
      return Status::OK();
    }
    Status RemoveFile(const std::string& name, uint64_t copy) override {
      EXPECT_EQ(copy, slot);
      EXPECT_EQ(closed_files.erase(name), 1u);
      ++removed;
      return Status::OK();
    }
    std::function<void()> on_create;
    std::set<std::string> closed_files;
    int slot = 2;
    int created = 0, closed = 0, removed = 0, discarded = 0;
  };

  static void InitWalDb(DBImpl& db) {
    db.closed_ = true;
    MutexLock lock(&db.mutex_);
    db.file_number_cache_.Install({300, 310});
    db.writer_context_->shard = std::make_shared<ShardRoutingDelta>();
  }

  static bool PreallocDrained(DBImpl& db) {
    MutexLock lock(&db.mutex_);
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (db.in_flight_preallocs_ &&
           std::chrono::steady_clock::now() < deadline)
      db.background_work_finished_signal_.WaitUntil(deadline);
    return db.in_flight_preallocs_ == 0;
  }

  static void PrepareColdWal(Options& options) {
    WalEnv env(options);
    env.slot = 1;
    DBImpl db(options);
    InitWalDb(db);
    auto cleanup = gsl::finally([&] { db.ReleaseResourcesForClose(); });
    PrepareWriterGenerationArg request;
    request.set_target_generation(1);
    request.mutable_target()->set_shard_epoch(1);
    EXPECT_TRUE(db.PrepareWriterGeneration(request).IsIOError());
    EXPECT_EQ(env.removed, 1);
    env.slot = 2;
    ASSERT_LEVELDB_OK(db.PrepareWriterGeneration(request));
    ASSERT_LEVELDB_OK(db.PrepareWriterGeneration(request));
    {
      MutexLock lock(&db.mutex_);
      ASSERT_TRUE(db.writer_resources_[1]);
      EXPECT_EQ(db.writer_resources_[1]->first_wal_number, 301u);
      EXPECT_EQ(
          db.writer_resources_[1]->logfile->GetBlobMeta()->GetWhichClient(), 0);
    }
    CancelWriterGenerationArg cancel;
    cancel.set_target_generation(1);
    *cancel.mutable_target() = request.target();
    ASSERT_LEVELDB_OK(db.CancelPreparedWriterGeneration(cancel));
    ASSERT_LEVELDB_OK(db.CancelPreparedWriterGeneration(cancel));
    EXPECT_TRUE(db.PrepareWriterGeneration(request).IsInvalidArgument());
    EXPECT_EQ(env.created, 2);
    EXPECT_EQ(env.removed, 2);
    MutexLock lock(&db.mutex_);
    EXPECT_FALSE(db.writer_resources_[1]);
    EXPECT_EQ(db.prepared_writer_generation_, 0u);
  }

  static void DagPreheatReuse(Options& options) {
    WalEnv env(options);
    DBImpl db(options);
    InitWalDb(db);
    auto cleanup = gsl::finally([&] {
      db.ReleaseResourcesForClose();
      EXPECT_EQ(env.closed, 2);
      EXPECT_EQ(env.removed, 2);
    });
    PrepareWriterGenerationArg request;
    ASSERT_LEVELDB_OK(db.PrepareWriterGeneration(request));
    ASSERT_TRUE(PreallocDrained(db));
    ASSERT_LEVELDB_OK(db.PrepareWriterGeneration(request));
    DBImpl::PreparedMemTableSlot slot;
    {
      MutexLock lock(&db.mutex_);
      slot = db.dag_preheat_slot_;
      ASSERT_TRUE(slot.ready);
      EXPECT_FALSE(slot.in_flight);
      EXPECT_FALSE(db.writer_context_->prepared_slot.ready);
      EXPECT_FALSE(db.writer_resources_[1]);
      EXPECT_EQ(db.prepared_writer_generation_, 0u);
      EXPECT_EQ(db.writer_context_->shard->shard_epoch(), 0u);
      EXPECT_TRUE(db.wal_retention_by_owner_.empty());
    }
    request.set_target_generation(1);
    request.mutable_target()->set_shard_epoch(1);
    ASSERT_LEVELDB_OK(db.PrepareWriterGeneration(request));
    {
      MutexLock lock(&db.mutex_);
      ASSERT_TRUE(db.writer_resources_[1]);
      const auto& prepared = *db.writer_resources_[1];
      EXPECT_EQ(prepared.first_wal_number, 300u);
      EXPECT_EQ(prepared.logfile, slot.logfile);
      EXPECT_EQ(prepared.log, slot.log);
      EXPECT_EQ(prepared.mem, slot.mem);
      EXPECT_FALSE(db.dag_preheat_slot_.ready);
    }
    CancelWriterGenerationArg cancel;
    cancel.set_target_generation(1);
    *cancel.mutable_target() = request.target();
    ASSERT_LEVELDB_OK(db.CancelPreparedWriterGeneration(cancel));
    ASSERT_LEVELDB_OK(db.CancelPreparedWriterGeneration(cancel));
    EXPECT_EQ(env.created, 1);
    EXPECT_EQ(env.closed, 1);
    EXPECT_EQ(env.removed, 1);
    request.Clear();
    ASSERT_LEVELDB_OK(db.PrepareWriterGeneration(request));
    ASSERT_TRUE(PreallocDrained(db));
    {
      MutexLock lock(&db.mutex_);
      ASSERT_TRUE(db.dag_preheat_slot_.ready);
      EXPECT_EQ(db.dag_preheat_slot_.log_number, 301u);
    }
  }

  static void DagPreheatDiscard(Options& options) {
    using namespace std::chrono_literals;
    WalEnv env(options);
    std::promise<void> entered, resume;
    auto resumed = resume.get_future();
    DBImpl db(options);
    InitWalDb(db);
    auto cleanup = gsl::finally([&] { db.ReleaseResourcesForClose(); });
    PrepareWriterGenerationArg start, release;
    release.set_old_shard_epoch(1);
    ASSERT_LEVELDB_OK(db.PrepareWriterGeneration(start));
    ASSERT_TRUE(PreallocDrained(db));
    ASSERT_LEVELDB_OK(db.PrepareWriterGeneration(release));
    ASSERT_TRUE(PreallocDrained(db));
    EXPECT_EQ(env.removed, 1);

    env.on_create = [&] {
      if (env.created != 2) return;
      entered.set_value();
      EXPECT_EQ(resumed.wait_for(5s), std::future_status::ready);
    };
    ASSERT_LEVELDB_OK(db.PrepareWriterGeneration(start));
    ASSERT_EQ(entered.get_future().wait_for(5s), std::future_status::ready);
    ASSERT_LEVELDB_OK(db.PrepareWriterGeneration(release));
    ASSERT_LEVELDB_OK(db.PrepareWriterGeneration(start));
    resume.set_value();
    ASSERT_TRUE(PreallocDrained(db));
    EXPECT_EQ(env.created, 3);
    EXPECT_EQ(env.removed, 2);
    {
      MutexLock lock(&db.mutex_);
      ASSERT_TRUE(db.dag_preheat_slot_.ready);
      EXPECT_EQ(db.dag_preheat_slot_.log_number, 302u);
      ++db.storage_freeze_transition_id_;
    }
    ASSERT_LEVELDB_OK(db.PrepareWriterGeneration(release));
    ASSERT_TRUE(PreallocDrained(db));
    EXPECT_EQ(env.removed, 3);
    ASSERT_LEVELDB_OK(db.PrepareWriterGeneration(start));
    ASSERT_TRUE(PreallocDrained(db));
    db.SetStorageFrozenLocal(true, 1, false, -1);
    ASSERT_LEVELDB_OK(db.PrepareWriterGeneration(start));
    ASSERT_TRUE(PreallocDrained(db));
    EXPECT_EQ(env.created, 4);
    EXPECT_EQ(env.discarded, 1);
    EXPECT_EQ(env.closed, 3);
    EXPECT_EQ(env.removed, 3);
    MutexLock lock(&db.mutex_);
    EXPECT_FALSE(db.dag_preheat_slot_.ready);
    EXPECT_FALSE(db.dag_preheat_slot_.in_flight);
  }

  static void PrepareFromCurrentSlot(Options& options, bool near_full) {
    WalEnv env(options);
    InternalKeyComparator comparator(options.comparator);
    auto* mem = NewTable(comparator, 1, "old");
    const size_t usage = mem->ApproximateMemoryUsage();
    options.write_buffer_size = (usage * 100 + 84) / 85 + (near_full ? 0 : 2);
    DBImpl db(options);
    InitWalDb(db);
    auto cleanup = gsl::finally([&] {
      db.ReleaseResourcesForClose();
      EXPECT_EQ(env.removed, env.created);
    });
    {
      MutexLock lock(&db.mutex_);
      auto& current = *db.writer_context_;
      current.mem = mem;
      ASSERT_EQ(usage >= db.options_.write_buffer_size * 85 / 100, near_full);
      db.MaybeStartMemtablePreallocLocked(&current);
    }
    ASSERT_TRUE(PreallocDrained(db));
    {
      MutexLock lock(&db.mutex_);
      ASSERT_TRUE(db.writer_context_->prepared_slot.ready);
    }
    PrepareWriterGenerationArg request;
    request.set_target_generation(1);
    request.mutable_target()->set_shard_epoch(1);
    ASSERT_LEVELDB_OK(db.PrepareWriterGeneration(request));
    EXPECT_EQ(env.created, near_full ? 2 : 1);
    {
      MutexLock lock(&db.mutex_);
      EXPECT_EQ(db.writer_context_->prepared_slot.ready, near_full);
      ASSERT_TRUE(db.writer_resources_[1]);
      EXPECT_EQ(db.writer_resources_[1]->first_wal_number,
                near_full ? 301u : 300u);
    }
  }

  static void PreparedTagsAndNumbers() {
    InternalKeyComparator comparator(BytewiseComparator());
    Options options;
    VersionSet versions("/unused", &options, nullptr, &comparator, nullptr);
    DBImpl::WriterContext context(7);
    auto file = std::make_unique<WalFile>(1);
    context.prepared_slot = {
        .ready = true,
        .log_number = 40,
        .logfile = file.get(),
        .log = new log::Writer(file.get()),
        .mem = NewTable(comparator, 1, "prepared"),
        .slot = 1,
        .failover_epoch = 2,
        .freeze_transition_id = 3,
        .writer_generation = 7,
        .which_client = 4,
    };
    const auto& slot = context.prepared_slot;
    EXPECT_FALSE(slot.Matches(1, 2, 3, 8, 4));
    EXPECT_FALSE(slot.Matches(1, 3, 3, 7, 4));
    EXPECT_FALSE(slot.Matches(0, 2, 3, 7, 4));
    EXPECT_FALSE(slot.Matches(1, 2, 4, 7, 4));
    EXPECT_FALSE(slot.Matches(1, 2, 3, 7, 5));
    file->GetBlobMeta()->SetWhichCopy(0);
    EXPECT_FALSE(slot.Matches(1, 2, 3, 7, 4));
    file->GetBlobMeta()->SetWhichCopy(1);
    ASSERT_TRUE(slot.Matches(1, 2, 3, 7, 4));

    const auto next = std::exchange(context.prepared_slot, {});
    context.mem = NewTable(comparator, 1, "old");
    context.logfile_number = 30;
    context.RotateMemTable(next, 2, 1);
    EXPECT_EQ(context.logfile, file.get());
    EXPECT_EQ(context.log, next.log);
    EXPECT_EQ(context.mem, next.mem);
    EXPECT_EQ(context.imms.front().next_log_number, 40u);
    EXPECT_FALSE(context.prepared_slot.ready);
    context.RetireFrontImm();
    next.Discard(versions);
    EXPECT_EQ(versions.NextFileNumberForAuthority(), 41u);

    const DBImpl::PreparedMemTableSlot stale{
        .ready = true,
        .log_number = 35,
        .mem = NewTable(comparator, 1, "stale"),
    };
    EXPECT_FALSE(stale.Matches(1, 2, 3, 7, 4));
    stale.Discard(versions);
    EXPECT_EQ(versions.NextFileNumberForAuthority(), 41u);
  }

  static void PendingCloseFailure() {
    using namespace std::chrono_literals;
    port::Mutex mu;
    port::CondVar finished(&mu);
    DBImpl::WriterContext context(7);
    Status bg_error;
    context.pending_wal_closes = 1;
    const std::atomic<bool> shutdown{false};
    std::promise<void> closing, release, waiting;
    auto is_closing = closing.get_future();
    auto may_close = release.get_future();
    auto is_waiting = waiting.get_future();
    auto* file = new WalFile(0);
    file->on_close = [&] {
      closing.set_value();
      if (may_close.wait_for(3s) != std::future_status::ready) {
        return Status::IOError("close wait timed out");
      }
      return Status::IOError("injected WAL close");
    };
    auto worker = std::async(std::launch::async, [&] {
      const DBImpl::ImmFlushEntry entry{.old_logfile = file};
      auto status = entry.CloseOldWal(true);
      MutexLock lock(&mu);
      bg_error = status;
      --context.pending_wal_closes;
      finished.SignalAll();
    });
    auto waiter = std::async(std::launch::async, [&] {
      MutexLock lock(&mu);
      waiting.set_value();
      return context.WaitForFlush(finished, bg_error, shutdown);
    });
    EXPECT_EQ(is_closing.wait_for(2s), std::future_status::ready);
    EXPECT_EQ(is_waiting.wait_for(2s), std::future_status::ready);
    EXPECT_EQ(waiter.wait_for(0s), std::future_status::timeout);
    release.set_value();
    worker.get();
    EXPECT_EQ(waiter.wait_for(2s), std::future_status::ready);
    EXPECT_EQ(waiter.get().ToString(), "IO error: injected WAL close");
  }
};

TEST_F(FlushStatusGateTest,
       ReportRequiresGenerationRetriesBarrierAndExitsOnFence) {
  MemtableSwitchTestPeer::ReportBarrier(options_);
}

TEST_F(FlushStatusGateTest, SingleWorkerCanSealOldWhileNewReportWaits) {
  MemtableSwitchTestPeer::SingleWorker(options_);
}

TEST_F(FlushStatusGateTest, SealedPutInstallsBeforeDeferredDelete) {
  MemtableSwitchTestPeer::DeferredLocal(options_,
                                        MemtableSwitchTestPeer::End::Install);
}

TEST_F(FlushStatusGateTest, DeferredCancelInvalidationErrorAndClose) {
  using End = MemtableSwitchTestPeer::End;
  for (auto end : {End::Cancel, End::Invalidate, End::Error, End::Close}) {
    SCOPED_TRACE(static_cast<int>(end));
    MemtableSwitchTestPeer::DeferredLocal(options_, end);
  }
}

TEST_F(FlushStatusGateTest, UnknownManifestSyncKeepsDeferredOutputProtected) {
  fault_env_.fail_sync = true;
  MemtableSwitchTestPeer::DeferredLocal(options_,
                                        MemtableSwitchTestPeer::End::Unknown);
}

TEST(FlushStatusGate, FailedThreeSlotWriteReturnsOnlyRemovedAllocationsOnce) {
  struct FlushEnv : EnvWrapper {
    FlushEnv() : EnvWrapper(Env::Posix()) {}
    bool no_space = false;
    std::map<int, std::vector<uint64_t>> returned;
    void AllocateDataBlock(uint64_t count, std::vector<uint64_t>& blocks,
                           int slot) override {
      if (no_space && slot == 1) throw std::runtime_error("no space");
      for (uint64_t i = 0; i < count; ++i) blocks.push_back(100 * slot + i);
    }
    void WriteToDataBlockFromDmaBufferAsync(const std::vector<uint64_t>&,
                                            const char*,
                                            const std::vector<uint64_t>&,
                                            my_signal::MySignal* signal,
                                            int slot) override {
      if (slot == 1)
        signal->FailNotify();
      else
        signal->Notify();
    }
    std::vector<spdk_env::BlockReturnExtent> GetBlockReturnExtents(
        std::vector<uint64_t> blocks, int slot, uint64_t generation) override {
      std::vector<spdk_env::BlockReturnExtent> result;
      for (auto b : blocks)
        result.push_back({b, 1, {{5, 10}, 1, 2, generation}});
      return result;
    }
    void ReturnDataBlockExtents(
        std::vector<spdk_env::BlockReturnExtent> extents, int slot) override {
      for (auto e : extents) returned[slot].push_back(e.start);
    }
  } env;
  Options options;
  options.spdk_env = &env;
  options.compression = kNoCompression;
  MemtableSwitchTestPeer::WalFile primary(2);
  std::vector<std::unique_ptr<WritableFile>> copies;
  for (int slot : {0, 1})
    copies.emplace_back(new MemtableSwitchTestPeer::WalFile(slot));
  TableBuilderAsyncWithDataBlockPool builder(options, &primary, &copies);
  std::vector<BlockHandle> handles;
  std::vector<std::vector<BlockHandle>> replicas;
  std::string data(spdk_env::kBytesPreDataBlock + 1, 'a');
  builder.WriteRawBlockFromDmaBufferToDataBlockPool(data, kNoCompression,
                                                    handles, replicas);
  builder.WaitFinish();
  builder.Abandon();
  EXPECT_TRUE(
      builder.signal_for_data_block_write->GetSubSignalList()->at(2)->Failed());
  EXPECT_FALSE(builder.RollbackFlush(1, Status::IOError("unlink failed")).ok());
  EXPECT_TRUE(env.returned.empty());
  for (int slot : {0, 1, 2}) {
    ASSERT_TRUE(builder.RollbackFlush(slot, Status::OK()).ok());
    ASSERT_TRUE(builder.RollbackFlush(slot, Status::OK()).ok());
    const uint64_t base = 100 * slot;
    EXPECT_EQ(env.returned[slot], (std::vector<uint64_t>{base, base + 1}));
  }

  env.returned.clear();
  env.no_space = true;
  TableBuilderAsyncWithDataBlockPool partial(options, &primary, &copies);
  char buffer[4096];
  static_cast<BlockBuilderWithDmaBuffer*>(partial.rep_->data_block.get())
      ->SetExternalBuffer(buffer, sizeof(buffer));
  partial.Add("a", "value");
  EXPECT_TRUE(partial.Finish(true).IsIOError());
  for (int slot : {0, 1, 2})
    ASSERT_TRUE(partial.RollbackFlush(slot, Status::OK()).ok());
  EXPECT_EQ(env.returned,
            (std::map<int, std::vector<uint64_t>>{{0, {0}}, {2, {200}}}));
}

TEST_F(FlushStatusGateTest,
       TakeoverRestoresHistoryAndWaitsForRecoveryCoverage) {
  MemtableSwitchTestPeer::TakeoverCoverage(options_);
}

TEST_F(FlushStatusGateTest, TakeoverFencesEarlierMainIncarnations) {
  MemtableSwitchTestPeer::RepeatedMainFence(options_);
}

TEST_F(FlushStatusGateTest, FrozenSealResumesAfterMainAndStorageChange) {
  MemtableSwitchTestPeer::FrozenSeal(options_);
}

TEST(WaitMain, EmptySealedFlushMatchesSourceNotAllocatedFile) {
  MemtableSwitchTestPeer::EmptyFlush();
}

TEST(WaitMain, HoldsFlushBeforeAndAfterLocalInstall) {
  MemtableSwitchTestPeer::InterruptedFlush(false);
  MemtableSwitchTestPeer::InterruptedFlush(true);
}

TEST(WaitMain, LostLeasePausesEvenWithConcurrentRefill) {
  MemtableSwitchTestPeer::InterruptedLease();
}

TEST(WaitMain, DrainsSlotWhileHoldingCommitOutputsAndStaging) {
  MemtableSwitchTestPeer::InterruptedCommit(false);
}

TEST(WaitMain, SkipsOldOutputsAfterSlotRebind) {
  MemtableSwitchTestPeer::InterruptedCommit(true);
}

TEST_F(FlushStatusGateTest, ThreeImmsRetryOldestWalFloorAndReadNewestFirst) {
  MemtableSwitchTestPeer::QueueOrder(dbname_, fault_env_);
}

TEST_F(FlushStatusGateTest,
       DagPreheatPopulatesUnboundSlotAndPrepareReusesWithoutWalIo) {
  MemtableSwitchTestPeer::DagPreheatReuse(options_);
}

TEST_F(FlushStatusGateTest, DagPreheatReleaseAndFailoverDiscardUnusedWal) {
  MemtableSwitchTestPeer::DagPreheatDiscard(options_);
}

TEST_F(FlushStatusGateTest,
       PrepareReusesCurrentPreparedSlotBelowHighWatermarkAndSkipsNearFull) {
  MemtableSwitchTestPeer::PrepareFromCurrentSlot(options_, false);
  MemtableSwitchTestPeer::PrepareFromCurrentSlot(options_, true);
}

TEST_F(FlushStatusGateTest, ColdWalRejectsWrongSlotAndCancelsExactlyOnce) {
  MemtableSwitchTestPeer::PrepareColdWal(options_);
}

TEST(MemtableSwitch, ValidatesPreparedTagsAndKeepsFileNumbersMonotonic) {
  MemtableSwitchTestPeer::PreparedTagsAndNumbers();
}

TEST(MemtableSwitch, PendingWalCloseBlocksWaiterAndReturnsCloseFailure) {
  MemtableSwitchTestPeer::PendingCloseFailure();
}

}  // namespace leveldb

int main(int argc, char** argv) {
  testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
