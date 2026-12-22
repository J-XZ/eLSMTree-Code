#include <future>
#include <gsl/gsl>
#include "db/db_impl_internal.h"
#include "db/filename.h"
#include "db/log_writer.h"
#include "db/mem_replica_gc.h"
#include "db/table_cache.h"
#include "db/replica_mem_recovery.h"
#include "db/replica_placement.h"
#include "db/replica_slot_owner.h"
#include "db/version_set.h"
#include "distributed_env_util/blobfs_distributed_file.h"
#include "helpers/memenv/memenv.h"
#include "leveldb/table_builder_async.h"
#include "leveldb/write_batch.h"
#include "mytest/my_config.h"
#include "spdk/elsmtree_copy.h"
#include "table/block_builder.h"
#include "table/format.h"
#include "util/crc32c.h"
#include "util/mutexlock.h"

#include "gtest/gtest.h"

int main(int argc, char** argv) {
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}

namespace leveldb {

Status ResolveReopenSlots(const MainAuthorityRecord&, int, uint32_t, int*,
                          std::set<int>*);

TEST(ReplicaHaRecovery, RestoresDynamicReopenSlots) {
  MainAuthorityRecord record;
  record.current_primary_slot = 1;
  record.replica_config_epoch = 19;
  record.ordered_live_compute_nodes = {4, 5, 6};
  record.replica_slot_owners = {{2, 6}, {0, 5}};
  int primary = -1;
  std::set<int> owned{1};
  ASSERT_TRUE(ResolveReopenSlots(record, 2, 5, &primary, &owned).ok());
  EXPECT_EQ(primary, 1);
  EXPECT_EQ(owned, std::set<int>{0});
  ASSERT_TRUE(ResolveReopenSlots(record, 2, 4, &primary, &owned).ok());
  EXPECT_TRUE(owned.empty());
  record.replica_slot_owners[1].first = 1;
  EXPECT_FALSE(ResolveReopenSlots(record, 2, 5, &primary, &owned).ok());
}

TEST(ReplicaHaFailoverScaleTest, CountsInstalledFlushesAndCompactionOutputs) {
  ReplicaHaFailoverScale scale;
  EXPECT_EQ(0u, scale.Read().total());
  scale.RecordFlush(2);
  scale.RecordFlush(1);
  scale.SetStagedCompactionFiles(2);
  const auto before_batch = scale.Read();
  EXPECT_EQ(3u, before_batch.flush_files);
  EXPECT_EQ(2u, before_batch.pending_sync_files);
  EXPECT_EQ(5u, before_batch.total());
  scale.SetStagedCompactionFiles(4);
  EXPECT_EQ(7u, scale.Read().total());
  scale.Reset();
  const auto after_batch = scale.Read();
  EXPECT_EQ(0u, after_batch.flush_files);
  EXPECT_EQ(0u, after_batch.pending_sync_files);
  EXPECT_EQ(0u, after_batch.total());
}

TEST(ReplicaHaRecovery, AFailedCopyCommandFailsTheBatch) {
  for (bool fail_one_command : {false, true}) {
    my_signal::MySignal copied;
    copied.Notify();
    auto* first = copied.RegisterSubSignal();
    auto* second = copied.RegisterSubSignal();
    auto* third = copied.RegisterSubSignal();
    first->Notify();
    if (fail_one_command)
      second->FailNotify();
    else
      second->Notify();
    third->Notify();

    const auto status = WaitForReplicaBlockCopies(copied);
    if (fail_one_command) {
      EXPECT_TRUE(status.IsIOError());
    } else {
      EXPECT_TRUE(status.ok());
    }
  }
}

TEST(ReplicaHaRecovery, ReplacementRequiresACompleteDistinctPool) {
  using spdk_env::NormalizeSlotReplacementMembers;
  const std::vector<std::vector<std::string>> names{{"Node3n1", "Node4n1"},
                                                    {"Node5n1", "Node6n1"}};
  const std::map<std::string, std::string> ips{{"Node3n1", "10.10.1.4"},
                                               {"Node4n1", "10.10.1.5"},
                                               {"Node5n1", "10.10.1.6"},
                                               {"Node6n1", "10.10.1.7"}};
  const std::vector<spdk_env::SlotMemberReplace> requested{
      {"", "10.10.1.4", "10.10.1.8", "nqn3", "4420"},
      {"Node4n1", "10.10.1.5", "10.10.1.9", "nqn4", "4420"}};
  auto validate = [&](auto* members) {
    return NormalizeSlotReplacementMembers(0, members, names, ips, "10.10.1.");
  };

  auto complete = requested;
  ASSERT_TRUE(validate(&complete));
  EXPECT_EQ(complete[0].bdev_name, "Node3n1");
  EXPECT_EQ(complete[1].bdev_name, "Node4n1");
  auto retried_ips = ips;
  retried_ips.at("Node3n1") = "10.10.1.8";
  retried_ips.at("Node4n1") = "10.10.1.9";
  EXPECT_TRUE(NormalizeSlotReplacementMembers(0, &complete, names, retried_ips,
                                              "10.10.1."));

  auto short_list = requested;
  short_list.pop_back();
  EXPECT_FALSE(validate(&short_list));
  auto wrong_disk = requested;
  wrong_disk[1].bdev_name = "Node6n1";
  EXPECT_FALSE(validate(&wrong_disk));
  auto duplicate = requested;
  duplicate[1].new_ip = duplicate[0].new_ip;
  EXPECT_FALSE(validate(&duplicate));
  auto survivor_conflict = requested;
  survivor_conflict[1].new_ip = ips.at("Node6n1");
  EXPECT_FALSE(validate(&survivor_conflict));
  auto outside_prefix = requested;
  outside_prefix[1].new_ip = "10.10.2.9";
  EXPECT_FALSE(validate(&outside_prefix));
}

TEST(ReplicaHaRecovery, DerivesFailCtrlrTargetsFromStorageTopology) {
  using db_impl_detail::BuildFailCtrlrTargetsForDeadSlot;
  using db_impl_detail::StorageBdevToControllerName;
  EXPECT_EQ(StorageBdevToControllerName("Node8n10"), "Node8");
  EXPECT_EQ(StorageBdevToControllerName("controller"), "controller");
  EXPECT_EQ(StorageBdevToControllerName("Node8n1-extra"), "Node8n1-extra");

  const std::vector<std::vector<std::string>> names{
      {"a", "same_ip", "invalid", "outside"},
      {"Node8n10", "Node8n11", "Node2n1"},
      {"b", "c", "alias", "external", "unmapped"}};
  const std::map<std::string, std::string> ips{
      {"a", "10.10.1.10"},        {"same_ip", "10.10.1.9"},
      {"invalid", "10.0.0.256"},  {"outside", "172.32.0.1"},
      {"Node8n10", "10.10.1.9"},  {"Node8n11", "10.10.1.9"},
      {"Node2n1", "10.10.1.3"},   {"b", "172.16.1.2"},
      {"c", "192.168.1.4"},       {"alias", "10.10.1.10"},
      {"external", "203.0.113.4"}};
  constexpr int port = my_config::kCompiledStorageDrainPort;
  const auto targets = BuildFailCtrlrTargetsForDeadSlot(1, names, ips, port);
  std::set<std::pair<std::string, std::string>> endpoints;
  for (const auto& target : targets) {
    EXPECT_EQ(target.port, port);
    EXPECT_TRUE(endpoints.emplace(target.ip, target.ctrlr).second);
  }
  const std::set<std::pair<std::string, std::string>> expected{
      {"10.10.1.10", "Node2"},  {"10.10.1.10", "Node8"},
      {"172.16.1.2", "Node2"},  {"172.16.1.2", "Node8"},
      {"192.168.1.4", "Node2"}, {"192.168.1.4", "Node8"}};
  EXPECT_EQ(endpoints, expected);
  EXPECT_TRUE(BuildFailCtrlrTargetsForDeadSlot(-1, names, ips, port).empty());
  EXPECT_TRUE(BuildFailCtrlrTargetsForDeadSlot(3, names, ips, port).empty());
}

struct ReplicaSlotOwnerTestPeer {
  static void CheckObsoleteDeletes() {
    class Storage : public EnvWrapper {
     public:
      Storage() : EnvWrapper(Env::Posix()) {}
      Status GetChildren(const std::string&,
                         std::vector<std::string>*) override {
        return Status::IOError("scan");
      }
      Status RemoveFiles(const std::vector<std::string>& names,
                         std::vector<Status>* statuses) override {
        EXPECT_EQ(names, (std::vector<std::string>{"unit/000001.ldb",
                                                   "unit/000002.ldb",
                                                   "unit/000003.ldb"}));
        *statuses = {Status::OK(), Status::NotFound("gone"),
                     Status::IOError("busy")};
        return statuses->back();
      }
    };
    Options options;
    options.type = kClient;
    auto owner = MakeOwner(1, 2, std::make_unique<Storage>(), options);
    owner->opened_ = true;
    owner->last_swept_manifest_number_ = 1;
    owner->pending_obsolete_files_ = {"000001.ldb", "000002.ldb", "000003.ldb"};
    EXPECT_TRUE(owner->RemoveObsoleteFiles());
    EXPECT_EQ(owner->pending_obsolete_files_,
              std::set<std::string>{"000003.ldb"});
    EXPECT_EQ(owner->last_swept_manifest_number_, 1u);
  }

  static void ReplayBeforeLiveSync(std::unique_ptr<Env> env,
                                   const Options& options) {
    ReplicaSlotOwner owner(nullptr, 2, 4, std::move(env), options, "/replica",
                           1);
    ASSERT_TRUE(owner.OpenAndRecover(false).ok());
    RpcObjectRegistry objects(7);
    for (bool applying : {false, true}) {
      ReplicaSlotOwner::SyncTask task;
      auto& edit = task.edit;
      edit.epoch = 19;
      edit.prev_edit_id = owner.ordered_stream_->AppliedWatermark();
      edit.edit_id = edit.prev_edit_id + 1;
      ASSERT_EQ(owner.ordered_stream_->OnReceive(edit, true).action,
                VersionEditStream::Action::kEnqueue);
      {
        std::lock_guard lock(owner.worker_mu_);
        if (applying) {
          owner.applying_sync_ = &task;
        } else {
          owner.pending_sync_.emplace(edit.edit_id, task);
        }
      }

      CopySyncWait wait;
      wait.pending_slots.emplace(2, 4);
      const auto handle = objects.Register(&wait, RpcObjectKind::kCopySync);
      SyncVersionArg request;
      request.set_target_slot(2);
      request.set_owner_epoch(4);
      OrderedVersionEditToPb(edit, request.mutable_ordered_edit());
      RpcObjectHandleToPb(handle, request.mutable_copy_sync());
      SyncVersionReply reply;
      owner.HandleSyncVersion(request, &reply);
      EXPECT_EQ(reply.accepted_edit_id(), edit.edit_id);
      EXPECT_EQ(reply.applied_watermark(), edit.prev_edit_id);
      {
        std::lock_guard lock(owner.worker_mu_);
        if (!applying) {
          auto queued = owner.pending_sync_.extract(edit.edit_id);
          ASSERT_FALSE(queued.empty());
          task = std::move(queued.mapped());
        }
        owner.applying_sync_ = nullptr;
        EXPECT_TRUE(owner.pending_sync_.empty());
      }
      ASSERT_TRUE(owner.CopyAndApply(task).ok());
      ASSERT_TRUE(
          owner.ordered_stream_->AfterApplied(edit.edit_id, nullptr).ok());
      EXPECT_EQ(owner.versions_->ReplicaWatermark(), edit.edit_id);
      auto* completion = static_cast<CopySyncWait*>(
          objects.Lookup(task.copy_sync, RpcObjectKind::kCopySync));
      ASSERT_EQ(completion, &wait);
      EXPECT_FALSE(completion->CompleteSlot(2, 3, false));
      EXPECT_TRUE(completion->CompleteSlot(2, owner.owner_epoch(), false));
      EXPECT_TRUE(completion->pending_slots.empty());
      EXPECT_EQ(objects.Take(handle, RpcObjectKind::kCopySync), &wait);
    }
  }

  static void RetryOrphanedFiles() {
    Options options;
    options.type = kClient;
    auto owner =
        MakeOwner(1, 2, std::unique_ptr<Env>(NewMemEnv(Env::Posix())), options);
    auto& task = owner->pending_sync_[6];
    task.attempt_id = 1;
    task.executor_by_file = {{10, 5}, {11, 6}, {12, 7}};
    task.dispatch_complete = true;
    auto& publication = owner->publish_sm_;
    ASSERT_TRUE(publication.Begin(6, 2, 1, {10, 11, 12}));
    ReportReplicaFilesReadyArg ready;
    ready.set_target_slot(1);
    ready.set_owner_epoch(2);
    ready.set_edit_id(6);
    ready.set_attempt_id(1);
    ready.set_executor_node_id(5);
    auto* file = ready.add_results();
    file->set_file_number(10);
    file->set_file_size(4096);
    file->set_ok(true);
    ReportReplicaFilesReadyReply reply;
    owner->HandleReportReplicaFilesReady(ready, &reply);
    ASSERT_TRUE(reply.accepted());
    owner->RetryFailedExecutor(5);
    EXPECT_TRUE(task.retry_files.empty());
    owner->RetryFailedExecutor(6);
    ASSERT_EQ(task.retry_files, std::set<uint64_t>{11});
    EXPECT_FALSE(task.local_retry);
    ASSERT_TRUE(owner->BeginRetry(6, task));
    EXPECT_EQ(task.attempt_id, 2u);
    EXPECT_EQ(task.executor_by_file.at(12), 7u);
    EXPECT_FALSE(task.executor_by_file.contains(11));
    EXPECT_EQ(task.executor_by_file.at(10), 5u);
    ready.set_executor_node_id(7);
    file->set_file_number(12);
    reply.Clear();
    owner->HandleReportReplicaFilesReady(ready, &reply);
    ASSERT_TRUE(reply.accepted());
    EXPECT_TRUE(reply.discard_temp_file_numbers().empty());
    EXPECT_EQ(publication.ReadyFiles(6), (std::set<uint64_t>{10, 12}));
    EXPECT_EQ(publication.ReportFile(6, 2, 1, 11, true),
              ReplicaPublishStateMachine::Report::kRejected);
    task.executor_by_file.emplace(11, 5);
    ready.set_executor_node_id(5);
    ready.set_attempt_id(2);
    file->set_file_number(11);
    reply.Clear();
    owner->HandleReportReplicaFilesReady(ready, &reply);
    ASSERT_TRUE(reply.accepted());
    EXPECT_TRUE(publication.MarkInstalled(6));
  }

  static void ReuseCopyEditId(std::unique_ptr<Env> env,
                              const Options& options) {
    ReplicaSlotOwner owner(nullptr, 2, 4, std::move(env), options, "/replica",
                           1);
    ASSERT_TRUE(owner.OpenAndRecover(false).ok());
    auto adopt = [&](uint64_t epoch, uint64_t wm) {
      SyncVersionArg request;
      request.set_target_slot(2);
      request.set_owner_epoch(4);
      request.mutable_ordered_edit()->set_epoch(epoch);
      request.set_adopt_watermark(wm);
      SyncVersionReply reply;
      owner.HandleSyncVersion(request, &reply);
      return reply.accepted_edit_id();
    };
    ASSERT_EQ(adopt(19, 28), 28u);
    ASSERT_TRUE(owner.publish_sm_.Begin(29, 4, 1, {}));
    ASSERT_TRUE(owner.publish_sm_.MarkInstalled(29));
    ASSERT_EQ(adopt(19, 29), 29u);
    EXPECT_EQ(adopt(19, 1), 0u);
    EXPECT_FALSE(owner.publish_sm_.Begin(29, 4, 1, {}));

    ASSERT_EQ(adopt(20, 1), 1u);
    EXPECT_EQ(adopt(19, 30), 0u);
    OrderedVersionEdit edit;
    edit.epoch = 20;
    for (edit.edit_id = 2; edit.edit_id <= 29; ++edit.edit_id) {
      ASSERT_EQ(owner.ordered_stream_->OnReceive(edit, true).accepted_id,
                edit.edit_id);
      ASSERT_TRUE(owner.publish_sm_.Begin(edit.edit_id, 4, 1, {}));
      ASSERT_TRUE(owner.publish_sm_.MarkInstalled(edit.edit_id));
      ASSERT_TRUE(
          owner.ordered_stream_->AfterApplied(edit.edit_id, nullptr).ok());
    }
  }

  static void ResyncManifest(std::unique_ptr<Env> env, const Options& options,
                             const FileSetAndMeta& snapshot, bool& fail_sync) {
    ReplicaSlotOwner owner(nullptr, 2, 3, std::move(env), options, "/replica",
                           1);
    owner.frozen_ = true;
    owner.PausePublish(true);
    ASSERT_TRUE(owner.OpenAndRecover(false).ok());
    fail_sync = true;
    EXPECT_TRUE(owner.Resync(snapshot, 0).IsIOError());
    EXPECT_EQ(owner.ordered_stream_->Epoch(), 19u);
    EXPECT_EQ(owner.ordered_stream_->AppliedWatermark(), 23u);
    fail_sync = false;
  }

  static void InstallAndAdvance(std::unique_ptr<Env> env,
                                const Options& options,
                                const FileSetAndMeta& snapshot,
                                VersionEditOutbox& copy) {
    ReplicaSlotOwner owner(nullptr, 2, 4, std::move(env), options, "/replica",
                           1);
    owner.frozen_ = true;
    owner.PausePublish(true);
    ASSERT_TRUE(owner.OpenAndRecover(false).ok());
    ASSERT_TRUE(owner.Resync(snapshot, 0).ok());
    EXPECT_EQ(owner.ordered_stream_->Epoch(), 20u);
    EXPECT_EQ(owner.ordered_stream_->AppliedWatermark(), 27u);
    EXPECT_EQ(owner.versions_->NumLevelFiles(0), 0);
    EXPECT_EQ(owner.versions_->NumLevelFiles(1), 1);
    OrderedVersionEdit next;
    VersionEditLight move;
    move.deleted_files_.emplace(1, snapshot.fileset[1].front().number);
    move.new_files_.emplace_back(2, snapshot.fileset[1].front());
    ASSERT_TRUE(copy.Append(move, &next).ok());
    EXPECT_EQ(next.prev_edit_id, 27u);
    EXPECT_EQ(next.edit_id, 28u);
    EXPECT_EQ(owner.ordered_stream_->OnReceive(next, true).action,
              VersionEditStream::Action::kEnqueue);
    EXPECT_EQ(owner.ordered_stream_->AppliedWatermark(), 27u);
    owner.frozen_ = false;
    owner.PausePublish(false);
    ReplicaSlotOwner::SyncTask task;
    task.edit = next;
    ASSERT_TRUE(owner.CopyAndApply(task).ok());
    ASSERT_TRUE(owner.ordered_stream_->AfterApplied(28, nullptr).ok());
  }

  static std::unique_ptr<ReplicaSlotOwner> MakeOwner(
      int slot, uint64_t owner_epoch, std::unique_ptr<Env> env,
      const Options& options, const std::string& dbname = "unit") {
    return std::unique_ptr<ReplicaSlotOwner>(new ReplicaSlotOwner(
        nullptr, slot, owner_epoch, std::move(env), options, dbname, 0));
  }

  static void CheckPendingFlushWriters() {
    auto env = std::unique_ptr<Env>(NewMemEnv(Env::Posix()));
    ASSERT_TRUE(
        WriteStringToFile(env.get(), "", TableFileNameEasy("unit", 9)).ok());
    Options options;
    options.type = kClient;
    auto owner = MakeOwner(2, 1, std::move(env), options);
    owner->opened_ = true;
    owner->RegisterPendingOutput(8, {5, 17});
    owner->RegisterPendingOutput(9, {5, 18});
    std::set<uint64_t> blocks, retained;
    ASSERT_TRUE(
        owner->CollectProtectedBlocks(&blocks, {5, 17}, &retained).ok());
    EXPECT_EQ(retained, std::set<uint64_t>{9});
    EXPECT_FALSE(owner->pending_flushes_.contains(8));
    EXPECT_TRUE(owner->pending_flushes_.contains(9));
  }

  static void RetryWhileCopying(ReplicaSlotOwner& owner) {
    auto& task = owner.pending_sync_[6];
    task.attempt_id = 1;
    task.executor_by_file = {{10, 5}, {11, 6}};
    ASSERT_TRUE(owner.publish_sm_.Begin(6, 2, 1, {10, 11}));
    ReportReplicaFilesReadyArg failure;
    failure.set_target_slot(2);
    failure.set_owner_epoch(2);
    failure.set_edit_id(6);
    failure.set_attempt_id(1);
    failure.set_executor_node_id(5);
    failure.add_results()->set_file_number(10);
    ReportReplicaFilesReadyReply reply;
    owner.HandleReportReplicaFilesReady(failure, &reply);
    ASSERT_EQ(task.retry_files, std::set<uint64_t>{10});
    ASSERT_TRUE(task.local_retry);
    ASSERT_TRUE(owner.BeginRetry(6, task));
  }

  static void DrainAndRejectOldPublishes() {
    using namespace std::chrono_literals;
    class BlockingPublishEnv : public EnvWrapper {
     public:
      BlockingPublishEnv() : EnvWrapper(Env::Posix()) {}
      bool SupportsDeferredBlobPublish() const override { return true; }
      Status PublishFileMetasBatch(
          const std::vector<spdk_env::BlobfsDistributedFileMeta*>& metas)
          override {
        if (++calls == 1) {
          EXPECT_EQ(metas.size(), 2u);
          return Status::InvalidArgument("zk: node exists");
        }
        EXPECT_EQ(metas.size(), 1u);
        EXPECT_EQ(metas.front()->GetFileName(), "000010.ldb");
        started.set_value();
        if (release.get_future().wait_for(2s) != std::future_status::ready) {
          return Status::IOError("publish test timed out");
        }
        return Status::OK();
      }
      Status NewRandomAccessFile(const std::string& name,
                                 RandomAccessFile** file, int) override {
        if (name == "000010.ldb") return Status::NotFound(name);
        EXPECT_EQ(name, "000011.ldb");
        struct Published : RandomAccessFile {
          spdk_env::BlobfsDistributedFileMeta meta;
          uint64_t GetSize() override { return 4000; }
          const spdk_env::BlobfsDistributedFileMeta* GetBlobMeta()
              const override {
            return &meta;
          }
          Status Read(uint64_t, size_t n, Slice* result,
                      char* scratch) const override {
            EncodeFixed64(scratch + n - 8, kTableMagicNumber);
            *result = Slice(scratch, n);
            return Status::OK();
          }
        };
        auto* existing = new Published;
        existing->meta.SetStorageNodeName("Node4n1");
        existing->meta.SetFileSize(4096);
        existing->meta.SetCurrentUsedSize(4000);
        existing->meta.SetClusterList({9});
        *file = existing;
        return Status::OK();
      }
      int calls = 0;
      std::promise<void> started;
      std::promise<void> release;
    };
    auto env = std::make_unique<BlockingPublishEnv>();
    auto& publish = *env;
    Options owner_options;
    owner_options.type = kClient;
    ReplicaSlotOwner owner(nullptr, 1, 2, std::move(env), owner_options, "unit",
                           4);
    auto& task = owner.pending_sync_[6];
    task.attempt_id = 1;
    task.executor_by_file = {{10, 5}, {11, 5}};
    ASSERT_TRUE(owner.publish_sm_.Begin(6, 2, 1, {10, 11}));

    spdk_env::BlobfsDistributedFileMeta meta;
    meta.SetStorageNodeName("Node4n1");
    meta.SetFileSize(4096);
    meta.SetCurrentUsedSize(4000);
    meta.SetClusterList({8});
    const auto encoded = meta.EncodeMeta();
    ReportReplicaFilesReadyArg request;
    request.set_target_slot(1);
    request.set_owner_epoch(2);
    request.set_edit_id(6);
    request.set_attempt_id(1);
    request.set_executor_node_id(5);
    request.set_storage_generation(4);
    auto* file = request.add_results();
    file->set_file_number(10);
    file->set_file_size(4000);
    file->set_ok(true);
    file->set_encoded_meta(encoded.data(), encoded.size());
    file->set_pool_ready_version(8);
    *request.add_results() = *file;
    request.mutable_results(1)->set_file_number(11);

    ReportReplicaFilesReadyReply reply;
    auto inflight = std::async(std::launch::async, [&] {
      owner.HandleReportReplicaFilesReady(request, &reply);
    });
    ASSERT_EQ(publish.started.get_future().wait_for(1s),
              std::future_status::ready);
    auto paused =
        std::async(std::launch::async, [&] { owner.PausePublish(true); });
    bool admission_closed;
    {
      std::unique_lock lock(owner.worker_mu_);
      admission_closed = owner.worker_cv_.wait_for(
          lock, 1s, [&] { return owner.publish_paused_.load(); });
    }
    EXPECT_TRUE(admission_closed);
    EXPECT_EQ(paused.wait_for(0s), std::future_status::timeout);
    FileMetaData copy;
    EXPECT_TRUE(owner.CopyFile(&copy, 0, 1, 4).IsAborted());
    publish.release.set_value();
    inflight.get();
    paused.get();
    EXPECT_TRUE(reply.accepted());
    EXPECT_EQ(publish.calls, 2);
    EXPECT_TRUE(owner.publish_sm_.CanInstall(6));
    ASSERT_EQ(reply.discard_temp_file_numbers_size(), 1);
    EXPECT_EQ(reply.discard_temp_file_numbers(0), 11u);

    ReplicaSlotOwner replacement(nullptr, 1, 2,
                                 std::make_unique<BlockingPublishEnv>(),
                                 owner_options, "unit", 5);
    ReportReplicaFilesReadyReply stale;
    replacement.HandleReportReplicaFilesReady(request, &stale);
    EXPECT_FALSE(stale.accepted());
    EXPECT_FALSE(stale.error().empty());
    EXPECT_TRUE(replacement.CopyFile(&copy, 0, 1, 4).IsAborted());
  }
};

TEST(ReplicaHaRecovery, FailedDeletesAndScansRemainPending) {
  ReplicaSlotOwnerTestPeer::CheckObsoleteDeletes();
}

TEST(ReplicaHaRecovery, SurvivingOwnerRetriesMissingFilesFromFailedExecutor) {
  ReplicaSlotOwnerTestPeer::RetryOrphanedFiles();
}

TEST(ReplicaHaRecovery, OwnerDrainsReportsAndRejectsStaleSnapshotCopy) {
  ReplicaSlotOwnerTestPeer::DrainAndRejectOldPublishes();
}

struct SlotCopyTestPeer {
  using Sweep = DBImpl::ObsoleteDirectorySweep;
  using Grants = DBImpl::IsolatedGrants;
  static constexpr auto Settle = DBImpl::SettleUninstalledSsts;
  static constexpr auto PendingBlocks = DBImpl::CollectPendingOutputBlocks;
  static constexpr auto IsPinned = DBImpl::ObsoleteFileIsPinned;
  using TakeoverPins = DBImpl::TakeoverFilePins;
  using WaitMainState = DBImpl::WaitMainState;

  static bool KeepsTable(const TakeoverPins& pins, uint64_t number) {
    std::set<uint64_t> live;
    pins.AddLiveFiles(live);
    return DBImpl::ObsoleteFileIsPinned(kTableFile, number, -1, live, 0, 0, 0,
                                        {});
  }

  static void CheckBlocks(VersionSet& versions, Env* env, TableCache* cache,
                          const std::set<uint64_t>& expected) {
    std::vector<Version*> pinned;
    versions.SnapshotVersionsLocked(&pinned);
    std::set<uint64_t> files;
    std::map<int, std::set<uint64_t>> blocks;
    const auto status =
        DBImpl::CollectVersionBlocks(env, cache, 2, pinned, &files, &blocks);
    for (auto* version : pinned) version->Unref();
    ASSERT_TRUE(status.ok()) << status.ToString();
    EXPECT_EQ(expected, blocks[2]);
  }

  static void CheckStandbySettlement() {
    SettleSurvivingExecutorOutputsArg arg;
    DBImpl::FillTakeoverSettlement({}, {{75, 1}}, {{74, 2}, {75, 1}}, &arg);
    ASSERT_TRUE(arg.has_takeover());
    ASSERT_EQ(1, arg.takeover().aborted_attempts_size());
    EXPECT_EQ(74u, arg.takeover().aborted_attempts(0).job_id());
    EXPECT_EQ(2u, arg.takeover().aborted_attempts(0).attempt());

    RecoveredReservation pending;
    pending.req.job_id = 74;
    pending.req.attempt = 2;
    pending.state = ReservationState::kReserved;
    arg.Clear();
    DBImpl::FillTakeoverSettlement({pending}, {}, {{74, 2}}, &arg);
    EXPECT_EQ(1, arg.takeover().aborted_attempts_size());
  }

  static void SettleTakeoverReceipts(
      const std::set<CompactionAttempt>& installed) {
    class ReceiptEnv : public EnvWrapper {
     public:
      ReceiptEnv() : EnvWrapper(Env::Posix()) {}
      void ReturnDataBlockExtents(
          std::vector<spdk_env::BlockReturnExtent> extents, int slot) override {
        EXPECT_EQ(0, slot);
        for (const auto& extent : extents) returned.push_back(extent.start);
      }
      std::vector<uint64_t> returned;
    } env;
    DBImpl::SlotCopyState state;
    SettleSurvivingExecutorOutputsReply reply;
    const spdk_env::BlockGrant grant{{5, 23}, 17, 8, 1};
    SettleSurvivingExecutorOutputsArg arg;
    DBImpl::FillTakeoverSettlement({}, installed, {{74, 1}}, &arg);
    ASSERT_EQ(1, arg.takeover().aborted_attempts_size());
    std::set<CompactionAttempt> aborted;
    for (const auto& id : arg.takeover().aborted_attempts())
      aborted.emplace(id.job_id(), id.attempt());
    for (const auto [job, block] : {std::pair{73u, 2u}, {74u, 3u}}) {
      DBImpl::SubworkOutputReceipt receipt{0, 0, {{block, 1, grant}}};
      DBImpl::SettleSubworkOutput(&env, state, aborted, arg.has_takeover(),
                                  {job, 1}, receipt, &reply);
    }
    EXPECT_EQ((std::vector<uint64_t>{3}), env.returned);
  }

  static void ReclaimLateCopy() {
    class CopyEnv : public EnvWrapper {
     public:
      CopyEnv() : EnvWrapper(Env::Posix()) {}
      bool SupportsDeferredBlobPublish() const override { return true; }
      Status RemoveDeferredBlob(
          const spdk_env::BlobfsDistributedFileMeta& meta) override {
        EXPECT_EQ(meta.GetFileName(), "000010.ldb");
        removed = true;
        return Status::OK();
      }
      void ReturnDataBlockExtents(
          std::vector<spdk_env::BlockReturnExtent> extents, int slot) override {
        EXPECT_TRUE(removed);
        EXPECT_EQ(slot, 2);
        for (const auto& extent : extents) {
          EXPECT_EQ(extent.grant.id, 8u);
          for (uint64_t i = 0; i < extent.count; ++i) {
            EXPECT_EQ(outstanding.erase(extent.start + i), 1u);
          }
        }
      }
      bool removed = false;
      std::set<uint64_t> outstanding{20, 21, 25};
    };
    auto env = std::make_unique<CopyEnv>();
    auto& dest = *env;
    Options options;
    options.type = kClient;
    auto owner =
        ReplicaSlotOwnerTestPeer::MakeOwner(2, 2, std::move(env), options);
    ReplicaSlotOwnerTestPeer::RetryWhileCopying(*owner);

    spdk_env::BlobfsDistributedFileMeta meta;
    meta.SetFileName("000010.ldb");
    meta.SetWhichCopy(2);
    meta.SetStorageNodeName("Node4n1");
    meta.SetFileSize(4096);
    meta.SetCurrentUsedSize(4000);
    meta.SetClusterList({8});
    const auto encoded = meta.EncodeMeta();
    ReportReplicaFilesReadyArg late;
    late.set_target_slot(2);
    late.set_owner_epoch(2);
    late.set_edit_id(6);
    late.set_attempt_id(1);
    late.set_executor_node_id(5);
    auto* file = late.add_results();
    file->set_file_number(10);
    file->set_file_size(4000);
    file->set_ok(true);
    file->set_encoded_meta(encoded.data(), encoded.size());
    ReportReplicaFilesReadyReply reply;
    owner->HandleReportReplicaFilesReady(late, &reply);
    EXPECT_FALSE(reply.accepted());
    DBImpl::SlotCopyState state;
    const spdk_env::BlockGrant grant{{6, 23}, 8, 17, 1};
    std::vector<spdk_env::BlockReturnExtent> extents{{20, 2, grant},
                                                     {25, 1, grant}};
    ASSERT_EQ(reply.discard_temp_file_numbers_size(), 1);
    for (auto number : reply.discard_temp_file_numbers()) {
      ASSERT_EQ(number, 10u);
      ASSERT_TRUE(
          DBImpl::ReclaimReplicaSst(state, 2, 0, meta, extents, &dest).ok());
    }
    EXPECT_TRUE(dest.outstanding.empty());
    EXPECT_TRUE(extents.empty());
  }

  static void SettleExecutorOutputs() {
    class ReceiptEnv : public EnvWrapper {
     public:
      ReceiptEnv() : EnvWrapper(Env::Posix()) {}
      Status FileExists(const std::string& name) override {
        EXPECT_EQ(name, "000041.ldb");
        ++lookups;
        return status;
      }
      Status status;
      int lookups = 0;
      void ReturnDataBlockExtents(
          std::vector<spdk_env::BlockReturnExtent> extents, int slot) override {
        EXPECT_EQ(slot, 1);
        returned.insert(returned.end(), extents.begin(), extents.end());
      }
      std::vector<spdk_env::BlockReturnExtent> returned;
    } env;

    DBImpl::SlotCopyState state;
    const spdk_env::BlockGrant grant{{5, 23}, 17, 8, 1};
    const std::set<CompactionAttempt> committed{{101, 2}};
    SettleSurvivingExecutorOutputsReply reply;
    DBImpl::SubworkOutputReceipt installed{1, 0, {{20, 1, grant}}};
    DBImpl::SubworkOutputReceipt uncommitted{
        1, 0, {{21, 1, grant}, {25, 2, grant}}};
    DBImpl::SettleSubworkOutput(&env, state, committed, false, {101, 2},
                                installed, &reply);
    EXPECT_TRUE(env.returned.empty());
    DBImpl::SettleSubworkOutput(&env, state, committed, false, {101, 1},
                                uncommitted, &reply);
    EXPECT_TRUE(uncommitted.allocated_extents.empty());
    ASSERT_EQ(env.returned.size(), 2u);
    EXPECT_EQ(env.returned[0].start, 21u);
    EXPECT_EQ(env.returned[1].start, 25u);
    EXPECT_EQ(env.returned[1].grant, grant);

    DBImpl::SstCopyOutputKey key{1, 0, 3, 7, 1, 41};
    DBImpl::SstCopyOutputReceipt sst{{27, 1, grant}};
    EXPECT_TRUE(
        DBImpl::SettleSstCopyOutput(&env, state, key, true, sst, &reply).ok());
    EXPECT_EQ(env.lookups, 0);
    EXPECT_EQ(env.returned.size(), 2u);
    EXPECT_TRUE(
        DBImpl::SettleSstCopyOutput(&env, state, key, false, sst, &reply).ok());
    EXPECT_EQ(env.returned.size(), 2u);
    env.status = Status::IOError("unavailable");
    EXPECT_TRUE(
        DBImpl::SettleSstCopyOutput(&env, state, key, false, sst, &reply)
            .IsIOError());
    EXPECT_EQ(env.returned.size(), 2u);
    env.status = Status::NotFound("missing");
    EXPECT_TRUE(
        DBImpl::SettleSstCopyOutput(&env, state, key, false, sst, &reply).ok());
    ASSERT_EQ(env.returned.size(), 3u);
    EXPECT_EQ(env.returned.back().start, 27u);
    EXPECT_EQ(env.returned.back().grant, grant);
    EXPECT_EQ(reply.reclaimed_sst_copy_extents(), 1u);
    EXPECT_EQ(reply.reclaimed_subwork_extents(), 2u);
    EXPECT_EQ(reply.preserved_committed_receipts(), 3u);
  }

  static void DrainAndRejectOldCleanup() {
    using namespace std::chrono_literals;
    DBImpl::SlotCopyState state;
    auto active = std::make_unique<DBImpl::SlotActiveCopyGuard>(state);
    ASSERT_TRUE(active->acquired());
    auto paused = std::async(std::launch::async, [&] {
      return DBImpl::PauseAndDrainReplicaCopies(state, 2);
    });
    bool admission_closed;
    {
      std::unique_lock lock(state.copy_mu);
      admission_closed =
          state.copy_cv.wait_for(lock, 1s, [&] { return state.paused; });
    }
    EXPECT_TRUE(admission_closed);
    EXPECT_EQ(paused.wait_for(0s), std::future_status::timeout);
    EXPECT_FALSE(DBImpl::SlotActiveCopyGuard(state).acquired());
    active.reset();
    EXPECT_TRUE(paused.get());

    class ReturnRecordingEnv : public EnvWrapper {
     public:
      ReturnRecordingEnv() : EnvWrapper(Env::Posix()) {}
      void ReturnDataBlockExtents(
          std::vector<spdk_env::BlockReturnExtent> extents, int slot) override {
        ASSERT_EQ(extents.size(), 2u);
        EXPECT_EQ(extents[0].start, 0u);
        EXPECT_EQ(extents[1].start, 5999u);
        EXPECT_EQ(slot, 1);
        EXPECT_EQ(extents[0].grant.generation, 4u);
        EXPECT_EQ(extents[1].grant.generation, 4u);
        ++returns;
      }
      int returns = 0;
    } env;
    const spdk_env::BlockGrant grant{{7, 21}, 12, 42, 4};
    std::vector<spdk_env::BlockReturnExtent> extents{{0, 1, grant},
                                                     {5999, 1, grant}};
    std::unique_lock rebind(state.cleanup_mu);
    std::promise<void> started;
    auto stale = std::async(std::launch::async, [&] {
      started.set_value();
      DBImpl::DeallocateReplicaSstBlocks(state, 1, 0, extents, &env);
    });
    EXPECT_EQ(started.get_future().wait_for(1s), std::future_status::ready);
    state.rebind_generation.store(1);
    rebind.unlock();
    stale.get();
    EXPECT_EQ(env.returns, 0);
    DBImpl::DeallocateReplicaSstBlocks(state, 1, 1, extents, &env);
    EXPECT_EQ(env.returns, 1);
  }
};

TEST(ReplicaHaRecovery, RetryReclaimsLateDeferredCopy) {
  SlotCopyTestPeer::ReclaimLateCopy();
}

TEST(ReplicaHaRecovery, CopyDrainWaitsAndCleanupRejectsThePreviousGeneration) {
  SlotCopyTestPeer::DrainAndRejectOldCleanup();
}

TEST(ReplicaHaRecovery, SettlesExecutorReceiptsAgainstGenerationAndLiveFiles) {
  SlotCopyTestPeer::SettleExecutorOutputs();
}

namespace {

TEST(ReplicaHaRecovery, FailedDataBlockReadReleasesDmaBuffer) {
  class FailedReadEnv : public EnvWrapper {
   public:
    FailedReadEnv() : EnvWrapper(Env::Posix()) {}

    void AllocateDmaBufferAndReadFromDataBlockAsync(
        const std::vector<BlockHandle>&, char** buffer, uint64_t*,
        my_signal::MySignal* signal, int slot) override {
      EXPECT_EQ(slot, 1);
      *buffer = new char[64];
      allocated = *buffer;
      if (split_read) {
        signal->RegisterSubSignal()->FailNotify();
        auto* sibling = signal->RegisterSubSignal();
        sibling->RegisterWaitFn(
            [](void* complete) { *static_cast<bool*>(complete) = true; },
            &sibling_drained);
        sibling->Notify();
        signal->Notify();
      } else {
        signal->FailNotify();
      }
    }

    void FreeDmaBuffer(char*& buffer) override {
      EXPECT_EQ(buffer, allocated);
      EXPECT_EQ(sibling_drained, split_read);
      delete[] buffer;
      buffer = nullptr;
      allocated = nullptr;
      ++frees;
    }

    ~FailedReadEnv() override { delete[] allocated; }

    char* allocated = nullptr;
    bool split_read = false;
    bool sibling_drained = false;
    int frees = 0;
  };

  BlockHandle handle;
  handle.set_offset(0);
  handle.set_size(64);
  for (bool split : {false, true}) {
    SCOPED_TRACE(split);
    FailedReadEnv env;
    env.split_read = split;
    BlockContents contents;
    const Status s = AllocateDmaBufferAndReadBlockFromDataBlockPool(
        {handle}, &contents, &env, 1);
    EXPECT_EQ(s.ToString(),
              Status::IOError("SPDK data block read failed").ToString());
    EXPECT_TRUE(contents.data.empty());
    EXPECT_EQ(env.frees, 1);
  }
}

class FailoverReadTest : public testing::Test {
 protected:
  template <typename Read>
  Status ReadWithRetry(Read&& read) {
    return db_impl_detail::ReadWithStorageFailoverRetry(
        read, epoch_, frozen_, shutting_down_, mutex_, cv_);
  }

  port::Mutex mutex_;
  port::CondVar cv_{&mutex_};
  std::atomic<uint64_t> epoch_{1};
  std::atomic<bool> frozen_{false};
  std::atomic<bool> shutting_down_{false};
};

TEST_F(FailoverReadTest, InFlightErrorWaitsForPromotedVersion) {
  using namespace std::chrono_literals;
  std::promise<void> read_started;
  std::promise<void> finish_old_read;
  auto old_read_gate = finish_old_read.get_future();
  std::atomic<int> installed_version{1};
  int attempts = 0;
  auto pending = std::async(std::launch::async, [&] {
    return ReadWithRetry([&](uint64_t epoch, bool&) {
      if (++attempts == 1) {
        EXPECT_EQ(installed_version.load(), 1);
        read_started.set_value();
        EXPECT_EQ(old_read_gate.wait_for(2s), std::future_status::ready);
        return Status::IOError("old slot");
      }
      EXPECT_EQ(epoch, 2u);
      EXPECT_FALSE(frozen_.load());
      EXPECT_EQ(installed_version.load(), 2);
      return Status::OK();
    });
  });

  EXPECT_EQ(read_started.get_future().wait_for(2s), std::future_status::ready);
  {
    MutexLock lock(&mutex_);
    frozen_.store(true);
    epoch_.store(2);
  }
  finish_old_read.set_value();
  EXPECT_EQ(pending.wait_for(20ms), std::future_status::timeout);
  {
    MutexLock lock(&mutex_);
    installed_version.store(2);
    frozen_.store(false);
    cv_.SignalAll();
  }
  EXPECT_TRUE(pending.get().ok());
  EXPECT_EQ(attempts, 2);
}

TEST_F(FailoverReadTest, RetriesAfterEpochAlreadyAdvanced) {
  int attempts = 0;
  EXPECT_TRUE(ReadWithRetry([&](uint64_t epoch, bool&) {
                if (++attempts == 1) {
                  EXPECT_EQ(epoch, 1u);
                  epoch_.store(2);
                  return Status::IOError("old slot");
                }
                EXPECT_EQ(epoch, 2u);
                return Status::OK();
              }).ok());
  EXPECT_EQ(attempts, 2);
}

TEST_F(FailoverReadTest, RetriesWhenFreezeStartsDuringErrorGrace) {
  using namespace std::chrono_literals;
  std::promise<void> failed_read;
  int attempts = 0;
  auto pending = std::async(std::launch::async, [&] {
    return ReadWithRetry([&](uint64_t epoch, bool&) {
      if (++attempts == 1) {
        EXPECT_EQ(epoch, 1u);
        failed_read.set_value();
        return Status::IOError("old slot");
      }
      EXPECT_EQ(epoch, 2u);
      return Status::OK();
    });
  });

  EXPECT_EQ(failed_read.get_future().wait_for(2s), std::future_status::ready);
  EXPECT_EQ(pending.wait_for(20ms), std::future_status::timeout);
  {
    MutexLock lock(&mutex_);
    epoch_.store(2);
    cv_.SignalAll();
  }
  EXPECT_TRUE(pending.get().ok());
  EXPECT_EQ(attempts, 2);
}

TEST_F(FailoverReadTest, PreservesErrorWhenNoFailoverStarts) {
  int attempts = 0;
  const auto error = Status::IOError("unrelated I/O error");
  const Status result = ReadWithRetry([&](uint64_t, bool&) {
    ++attempts;
    return error;
  });
  EXPECT_EQ(result.ToString(), error.ToString());
  EXPECT_EQ(attempts, 1);
}

std::string Flight(uint64_t id, const std::string& key) {
  WriteBatch batch;
  batch.Put(key, "value");
  const auto contents = WriteBatchInternal::Contents(&batch);
  std::string frame;
  PutFixed64(&frame, id);
  PutFixed32(&frame, contents.size());
  frame.append(contents.data(), contents.size());
  return frame;
}

TEST(ReplicaHaRecovery, HarvestsAndDeduplicatesDispersedSources) {
  ReplicaMemHarvestMerger merger;
  std::set<std::string> expected;
  for (uint32_t node : {0u, 1u, 2u}) {
    const ReplicaMemHarvestMerger::GroupKey key{node, 3, 5, 19};
    const auto a = std::to_string(node) + "a";
    const auto b = std::to_string(node) + "b";
    expected.insert(a);
    expected.insert(b);
    const int s1 = ReplicaPlacement::MemTableReceiverIndex(node, 1, 3);
    const int s2 = ReplicaPlacement::MemTableReceiverIndex(node, 2, 3);
    ASSERT_TRUE(
        merger.Ingest(key, s1, 1, Flight(2, b) + Flight(1, a), 2, {7, 99})
            .ok());
    ASSERT_TRUE(merger.Ingest(key, s2, 2, Flight(1, a), 1, {7, 99}).ok());
    EXPECT_EQ(merger.DistinctHolders(key), 1u);
  }

  struct Keys : WriteBatch::Handler {
    std::multiset<std::string> values;
    void Put(const Slice& key, const Slice&) override {
      values.insert(key.ToString());
    }
    void Delete(const Slice&) override { ADD_FAILURE(); }
  } keys;
  for (const auto& [key, batches] : merger.groups()) {
    for (const auto& [id, batch] : batches) {
      WriteBatch decoded;
      WriteBatchInternal::SetContents(&decoded, batch.payload);
      ASSERT_TRUE(decoded.Iterate(&keys).ok());
    }
  }
  EXPECT_EQ(keys.values,
            (std::multiset<std::string>(expected.begin(), expected.end())));
}

TEST(ReplicaHaRecovery, OrdersGenerationsBeforePreparedTableNumbers) {
  using Key = ReplicaMemHarvestMerger::GroupKey;
  ReplicaMemHarvestMerger merger;
  const Key prepared{31, 3, 100, 11}, rotated{31, 3, 101, 11},
      source{42, 4, 110, 12};
  ASSERT_TRUE(merger
                  .Ingest(prepared, 7, 1, Flight(1, "new") + Flight(3, "tail"),
                          2, {8, 300})
                  .ok());
  ASSERT_TRUE(merger.Ingest(rotated, 7, 1, Flight(1, "old"), 1, {7, 301}).ok());
  ASSERT_TRUE(
      merger.Ingest(source, 7, 1, Flight(1, "source"), 1, {5, 299}).ok());
  EXPECT_EQ(merger.RecoveryOrder(),
            (std::vector<Key>{source, rotated, prepared}));
  EXPECT_EQ(merger.ContiguousPrefixEnd(prepared), 1u);
  EXPECT_FALSE(merger.CanAdvanceWatermark(prepared, 1, 3));
}

TEST(ReplicaHaRecovery, RequiresCompleteFlightRangeAndIndependentHolders) {
  ReplicaMemHarvestMerger merger;
  const ReplicaMemHarvestMerger::GroupKey key{2, 3, 5, 19};
  ASSERT_TRUE(
      merger.Ingest(key, 0, 1, Flight(1, "a") + Flight(3, "c"), 2, {7, 99})
          .ok());
  merger.RecordMissingHolder(key, 1, 2);
  EXPECT_FALSE(merger.CanAdvanceWatermark(key, 1, 3));
  ASSERT_TRUE(merger.Ingest(key, 2, 2, Flight(2, "b"), 1, {7, 99}).ok());
  EXPECT_FALSE(merger.HasBatchGap(key, 1, 3));
  EXPECT_FALSE(merger.CanAdvanceWatermark(key, 1, 3));
  merger.RecordRestoredHolder(key, 1, 2, 2);
  EXPECT_TRUE(merger.CanAdvanceWatermark(key, 1, 3));
  EXPECT_FALSE(merger.IsRedundancyRestored(key, 2));
  ASSERT_TRUE(merger.Ingest(key, 0, 1, Flight(2, "b"), 1, {7, 99}).ok());
  EXPECT_TRUE(merger.IsRedundancyRestored(key, 2));

  EXPECT_TRUE(merger.Ingest(key, 1, 1, Flight(2, "conflict"), 1, {7, 99})
                  .IsCorruption());
  EXPECT_TRUE(merger.Ingest(key, 1, 1, "bad", 1, {7, 99}).IsCorruption());
  std::string invalid = Flight(4, "d");
  invalid[24] = static_cast<char>(0xff);
  EXPECT_TRUE(merger.Ingest(key, 1, 1, invalid, 1, {7, 99}).IsCorruption());
}

TEST(ReplicaHaRecovery, TakeoverSeedsHealthyReceiverWithoutConsumingSource) {
  InternalKeyComparator cmp(BytewiseComparator());
  auto* healthy = new MemTable(cmp);
  healthy->Ref();
  auto release = gsl::finally([&] { healthy->Unref(); });
  healthy->Add(81, kTypeValue, "a", "old");
  healthy->Add(82, kTypeDeletion, "a", "");
  healthy->Add(85, kTypeValue, "b", "new");
  DBImpl::ReplicaMemRecoveryGroup group;
  ASSERT_TRUE(group.Seed(healthy).ok());
  const ReplicaMemHarvestMerger::GroupKey key{31, 6, 7, 11};
  for (uint32_t receiver : {19u, 23u}) {
    ReplicaMemHarvestMerger merger;
    ASSERT_TRUE(merger
                    .Ingest(key, receiver, 1, group.frames,
                            group.meta.batch_count(), {3, 42})
                    .ok());
    auto* copy = new MemTable(cmp);
    copy->Ref();
    auto drop = gsl::finally([&] { copy->Unref(); });
    uint64_t high = 0;
    ASSERT_TRUE(merger.ReplayPrefix(key, copy, &high).ok());
    EXPECT_EQ(high, 85u);
    std::unique_ptr<Iterator> original(healthy->NewIterator()),
        repaired(copy->NewIterator());
    int records = 0;
    for (original->SeekToFirst(), repaired->SeekToFirst(); original->Valid();
         original->Next(), repaired->Next()) {
      ASSERT_TRUE(repaired->Valid());
      EXPECT_EQ(original->key(), repaired->key());
      EXPECT_EQ(original->value(), repaired->value());
      ++records;
    }
    EXPECT_EQ(records, 3);
    EXPECT_FALSE(repaired->Valid());
  }
}

TEST(ReplicaHaRecovery, ReplaysContiguousPrefixWithOriginalTombstone) {
  const ReplicaMemHarvestMerger::GroupKey key{2, 3, 5, 19};
  const ReplicaMemHarvestMerger::Binding binding{7, 99};
  auto flight = [](uint64_t id, uint64_t sequence, const char* key,
                   bool deletion) {
    WriteBatch batch;
    if (deletion)
      batch.Delete(key);
    else
      batch.Put(key, "value");
    WriteBatchInternal::SetSequence(&batch, sequence);
    const Slice contents = WriteBatchInternal::Contents(&batch);
    std::string frame;
    PutFixed64(&frame, id);
    PutFixed32(&frame, contents.size());
    frame.append(contents.data(), contents.size());
    return frame;
  };
  ReplicaMemHarvestMerger merger;
  ASSERT_TRUE(
      merger.Ingest(key, 4, 1, flight(4, 98, "missing-tail", false), 1, binding)
          .ok());
  EXPECT_EQ(0u, merger.ContiguousPrefixEnd(key));
  ASSERT_TRUE(
      merger
          .Ingest(key, 3, 2,
                  flight(1, 83, "key", false) + flight(2, 91, "key", true), 2,
                  binding)
          .ok());
  ASSERT_EQ(2u, merger.ContiguousPrefixEnd(key));
  EXPECT_EQ(binding, merger.TableBinding(key));

  InternalKeyComparator comparator(BytewiseComparator());
  auto* mem = new MemTable(comparator);
  mem->Ref();
  {
    uint64_t sequence = 0;
    ASSERT_TRUE(merger.ReplayPrefix(key, mem, &sequence).ok());
    EXPECT_EQ(91u, sequence);
    ParsedInternalKey entry;
    std::unique_ptr<Iterator> iter(mem->NewIterator());
    iter->SeekToFirst();
    ASSERT_TRUE(iter->Valid());
    ASSERT_TRUE(ParseInternalKey(iter->key(), &entry));
    EXPECT_EQ(Slice("key"), entry.user_key);
    EXPECT_EQ(91u, entry.sequence);
    EXPECT_EQ(kTypeDeletion, entry.type);
    iter->Next();
    ASSERT_TRUE(iter->Valid());
    ASSERT_TRUE(ParseInternalKey(iter->key(), &entry));
    EXPECT_EQ(Slice("key"), entry.user_key);
    EXPECT_EQ(83u, entry.sequence);
    EXPECT_EQ(kTypeValue, entry.type);
    iter->Next();
    EXPECT_FALSE(iter->Valid());
  }
  mem->Unref();
}

}  // namespace

#ifdef REPLICA_MEM
DBImpl::DBImpl(const Options& options)
    : env_(options.env),
      env_posix_(options.env_posix),
      internal_filter_policy_(nullptr),
      options_(SanitizeOptions("/replica", &internal_comparator_,
                               &internal_filter_policy_, options)),
      owns_info_log_(true),
      owns_cache_(false),
      dbname_("/replica"),
      table_cache_(new TableCache(dbname_, options_, 16, this)),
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
      versions_(new VersionSet(dbname_, &options_, table_cache_,
                               &internal_comparator_, this)),
      reservation_table_(
          std::make_unique<CompactionReservationTable>(options.comparator)),
      type(kMain),
      rpc_objects_(1),
      thread_pool(options.sub_compaction_worker_cpu_cores.size(), nullptr,
                  "subCom1"),
      sub_compaction_parallel_worker(0, nullptr, "subCom2"),
      max_background_compaction_cnt(1),
      spdk_env_(options.spdk_env) {
  versions_->type = kMain;
  versions_->SetReservationTable(reservation_table_.get());
  compute_node_ids_.push_back(0);
  for (int i = 0; i < config::kNumLevels; ++i)
    doing_compaction.push_back(std::make_unique<std::atomic<int>>(0));
}

struct ReplicaMemRecoveryTestPeer {
  static std::unique_ptr<DBImpl> NewMain(Options& options) {
    options.type = kMain;
    options.which_client = -1;
    options.client_cnt = options.copy_cnt = options.db_rpc_server_port = 0;
    auto db = std::unique_ptr<DBImpl>(new DBImpl(options));
    MutexLock lock(&db->mutex_);
    auto* mem = new MemTable(db->internal_comparator_);
    mem->Ref();
    mem->Add(1, kTypeValue, "key", "visible");
    db->writer_context_->mem = mem;
    db->writer_context_->last_visible_sequence.store(1);
    bool save = false;
    EXPECT_TRUE(db->versions_->Recover(&save).ok());
    db->versions_->SetLastSequence(1);
    return db;
  }

  static void FailPending(DBImpl& db, const Status& error) {
    MutexLock lock(&db.mutex_);
    db.RecordBackgroundError(error);
  }

  static void DispatchFlush(DBImpl& db) {
    using namespace std::chrono_literals;
    MutexLock lock(&db.mutex_);
    auto* imm = new MemTable(db.internal_comparator_);
    imm->Ref();
    db.writer_context_->imms.push_back({.mem = imm, .next_log_number = 1});
    db.writer_context_->has_imm.store(true);
    db.file_number_cache_.Install({10, 20});
    db.MaybeScheduleCompaction();
    const auto deadline = std::chrono::steady_clock::now() + 3s;
    while (!db.HasPendingEdit() && std::chrono::steady_clock::now() < deadline)
      db.background_work_finished_signal_.WaitUntil(deadline);
    EXPECT_TRUE(db.HasPendingEdit());
    EXPECT_EQ(1, db.bg_admission_.flush_running);
    EXPECT_EQ(0, db.bg_admission_.edit_queued);
    EXPECT_EQ(0, db.bg_admission_.edit_running);
    EXPECT_EQ(1u, db.active_edit_appliers_);
    EXPECT_NE(0u, db.writer_context_->flush_tokens.running);
  }

  static void StartFlush(CompactMemTableCallbackArg& cb, MemTable* imm) {
    cb.context = std::make_shared<DBImpl::WriterContext>(1);
    cb.context->imms.push_back({.mem = imm});
    cb.origin_imm = imm;
    cb.worker_ref = cb.should_handle = true;
    cb.mem_seq = imm->ReplicaSeqForWrite();
    cb.flush_token = 17;
    ASSERT_TRUE(cb.context->flush_tokens.Queue(cb.flush_token));
    ASSERT_TRUE(cb.context->flush_tokens.Start(cb.flush_token));
    cb.context->flushing = true;
  }

  static void CheckTakeoverSlots(uint32_t main, bool published) {
    DBImpl::ExecutorPeers peers{{main, "replacement", 9000},
                                {8, "compute", 9001}};
    MainAuthorityRecord authority;
    authority.main_node_id = main;
    authority.replica_slot_owners = {{1, 7}, {2, 8}};
    CollectProtectedBlocksReply recovered;
    auto& epochs = *recovered.mutable_slot_owner_epochs();
    epochs[1] = 4;
    epochs[2] = 2;
    authority.has_pending_add_replica = true;
    authority.pending_add_replica_slot = 3;
    authority.pending_add_replica_stage = 1;
    AddReplicaArg add;
    add.set_stage(1);
    add.set_slot(3);
    add.set_copy_rpc_ip("compute");
    add.set_copy_rpc_port(9001);
    authority.pending_add_replica_target = add.SerializeAsString();
    if (published) {
      authority.replica_slot_owners.emplace_back(3, 7);
      epochs[3] = 8;
    }
    DBImpl::SlotOwners slots;
    std::optional<AddReplicaArg> pending;
    ASSERT_TRUE(DBImpl::PlanTakeoverSlots(authority, 7, "old", peers, recovered,
                                          slots, pending)
                    .ok());
    ASSERT_EQ(slots.size(), 3u);
    EXPECT_EQ(slots[0].owner_node_id, main);
    EXPECT_EQ(slots[0].owner_epoch, 5u);
    EXPECT_EQ(slots[1].owner_node_id, 8u);
    EXPECT_EQ(slots[1].owner_epoch, 2u);
    EXPECT_EQ(slots[2].owner_node_id, published ? main : 8u);
    EXPECT_EQ(slots[2].owner_epoch, published ? 9u : 1u);
    EXPECT_EQ(pending.has_value(), !published);
  }

  static void CheckBindingLifetime() {
    DBImpl::ReplicaMemBindings bindings;
    for (uint64_t seq = 1; seq <= 24; ++seq) {
      auto binding = std::make_shared<DBImpl::ReplicaMemBinding>();
      binding->source_boot_inc = 19;
      binding->config_epoch = 8;
      binding->writer_generation = 3;
      binding->wal_file_number = 100 + seq;
      bindings.Bind(seq, std::move(binding));
    }
    const auto pending = bindings.Find(1);
    ASSERT_NE(nullptr, pending);
    EXPECT_EQ(8u, pending->config_epoch);
    EXPECT_EQ(19u, pending->source_boot_inc);
    EXPECT_EQ(3u, pending->writer_generation);
    EXPECT_EQ(101u, pending->wal_file_number);
    bindings.Retire(1);
    EXPECT_EQ(nullptr, bindings.Find(1));
    EXPECT_NE(nullptr, bindings.Find(24));
    EXPECT_EQ(8u, pending->config_epoch);
  }

  static void CheckFlushEvidence() {
    using State = SlotAddL0ObligationState;
    const ProcessIdentity main{7, 41};
    const ProcessIdentity source{12, 52};
    const ProcessIdentity repaired_holder{4, 63};
    const std::vector<uint32_t> followers{4, 12};
    const DBImpl::SlotOwners owners{{.slot = 1}, {.slot = 3}};
    CompactMemTableCallbackArg callback{
        .pending_output = 2, .mem_seq = 9, .replica_config_epoch = 6};
    LazyAppendLogArg arg{.compact_mem_table_callback_arg = &callback,
                         .flush_source_boot_inc = source.boot_inc};
    for (const bool local : {false, true}) {
      callback.should_handle = local;
      const auto flush =
          DBImpl::InstalledSourceTableFlush(arg, main, followers);
      ASSERT_TRUE(flush);
      const auto expected_source = local ? main : source;
      const SourceTableKey key{expected_source.physical_node_id,
                               expected_source.boot_inc, 9};
      EXPECT_EQ(key, flush->key);
      EXPECT_EQ(local ? 0 : 2, flush->source_index);
      VersionEdit edit;
      FileMetaData file;
      file.number = 19;
      edit.AddFile(0, file);
      DBImpl::AddSourceTableCompletion(&edit, *flush, owners,
                                       {main, source, repaired_holder});
      const auto& completion = edit.SourceTableCompletions().at(key);
      EXPECT_EQ(19u, completion.output_file_number);
      EXPECT_EQ(6u, completion.replica_config_epoch);
      EXPECT_EQ(local, completion.source_acked);
      EXPECT_EQ(
          (std::set<ProcessIdentity>{local ? source : main, repaired_holder}),
          completion.required_holders);
      EXPECT_EQ((std::map<uint32_t, State>{{1, State::kPending},
                                           {3, State::kPending}}),
                completion.slot_obligations);
    }

    const SourceTableKey key{source.physical_node_id, source.boot_inc, 18};
    LazyAppendLogArg recovery{
        .compute_recovery_install = true,
        .recovery_flush = SourceTableFlush{key, 2, 11, true}};
    const auto flush =
        DBImpl::InstalledSourceTableFlush(recovery, main, followers);
    ASSERT_TRUE(flush);
    VersionEdit edit;
    FileMetaData file;
    file.number = 33;
    edit.AddFile(0, file);
    DBImpl::AddSourceTableCompletion(&edit, *flush, owners,
                                     {main, repaired_holder});
    const auto& completion = edit.SourceTableCompletions().at(key);
    EXPECT_EQ(33u, completion.output_file_number);
    EXPECT_EQ(11u, completion.replica_config_epoch);
    EXPECT_TRUE(completion.source_acked);
    EXPECT_EQ((std::set<ProcessIdentity>{main, repaired_holder}),
              completion.required_holders);
    EXPECT_EQ(
        (std::map<uint32_t, State>{{1, State::kPending}, {3, State::kPending}}),
        completion.slot_obligations);

    VersionEditLight light;
    light.new_files_ = edit.new_files_;
    const auto add = DBImpl::MakeAddL0Request(light, *flush, 2, 3, 4);
    EXPECT_EQ(2, add.from_which_node());
    EXPECT_EQ(18u, add.from_which_mem());
    EXPECT_EQ(11u, add.config_epoch());
    EXPECT_EQ(source.boot_inc, add.source_boot_inc());
  }

  static void CheckLateRetirement(VersionSet& versions) {
    using State = SlotAddL0ObligationState;
    constexpr int stride = 3;
    const SourceTableKey key{12, 52, 8};
    const ProcessIdentity repaired_holder{4, 63};
    std::mutex failure_mutex;
    DBImpl::ExecutorActivities activities;
    const std::map<uint32_t, DBImpl::ConfirmedComputeFailure> failures{
        {12, {12, 52, 1}}};
    DBImpl::ExecutorActivity fenced(failure_mutex, activities, failures,
                                    {12, 52});
    ASSERT_FALSE(fenced.admitted());

    decltype(DBImpl::tmp_mem_in_copy_node) shards(2 * stride);
    pthread_spinlock_t locks[2 * stride];
    for (auto& lock : locks) pthread_spin_init(&lock, 0);
    auto destroy = gsl::finally([&] {
      for (auto& lock : locks) pthread_spin_destroy(&lock);
    });
    ASSERT_NE(nullptr, shards[stride + 2][52].GroupForAppend(6, 8, 1));
    ASSERT_NE(nullptr, shards[stride + 2][53].GroupForAppend(6, 8, 1));
    RetireReplicaMemArg request;
    request.set_target_slot(DBImpl::kAllMemReplicaSlots);
    request.set_source_node_id(key.source_node_id);
    request.set_source_boot_inc(key.source_boot_inc);
    request.set_config_epoch(6);
    request.set_mem_seq(key.mem_seq);
    RetireReplicaMemReply reply;
    for (int attempt = 0; attempt < 2; ++attempt) {
      DBImpl::RetireLocalMemReplica(request, repaired_holder, {7, 12}, stride,
                                    shards, locks, &reply);
      ASSERT_TRUE(reply.retired());
      EXPECT_EQ(repaired_holder.physical_node_id, reply.holder_node_id());
      EXPECT_EQ(repaired_holder.boot_inc, reply.holder_boot_inc());
      EXPECT_TRUE(reply.status().empty());
      EXPECT_EQ(0u, shards[stride + 2][52].size());
      EXPECT_EQ(1u, shards[stride + 2][53].size());
      EXPECT_EQ(nullptr, shards[stride + 1][52].GroupForAppend(6, 8, 1));
      EXPECT_EQ(nullptr, shards[stride + 2][52].GroupForAppend(6, 8, 2));
    }

    versions.SetSurvivingCompletionHolders({repaired_holder});
    versions.RecordSourceTableHolderRetirement(key, {4, 62});
    EXPECT_TRUE(
        versions.SourceTableCompletions().at(key).retired_holders.empty());
    versions.RecordSourceTableHolderRetirement(
        key, {reply.holder_node_id(), reply.holder_boot_inc()});
    EXPECT_EQ((std::set<ProcessIdentity>{repaired_holder}),
              versions.SourceTableCompletions().at(key).retired_holders);
    EXPECT_FALSE(versions.SettleSourceTableSlot(key, 1, State::kDurable));
    versions.PruneRetiredSourceTableCompletions();
    EXPECT_TRUE(versions.SourceTableCompletions().contains(key));
    EXPECT_TRUE(versions.SettleSourceTableSlot(key, 2, State::kSuperseded));
    versions.SetSourceTableHarvestInProgress(true);
    versions.PruneRetiredSourceTableCompletions();
    EXPECT_TRUE(versions.SourceTableCompletions().contains(key));
    versions.SetSourceTableHarvestInProgress(false);
    versions.PruneRetiredSourceTableCompletions();
    EXPECT_FALSE(versions.SourceTableCompletions().contains(key));
  }
};

TEST(ReplicaHaRecovery,
     TakeoverPreservesPublishedSlotAndCompletesUnpublishedAddReplica) {
  ReplicaMemRecoveryTestPeer::CheckTakeoverSlots(7, false);
  ReplicaMemRecoveryTestPeer::CheckTakeoverSlots(11, true);
}

TEST(ReplicaHaRecovery, RetainsOldestBindingUntilFlushRetiresIt) {
  ReplicaMemRecoveryTestPeer::CheckBindingLifetime();
}

TEST(ReplicaHaRecovery, BuildsCompletionAndAddL0FromFlushSource) {
  ReplicaMemRecoveryTestPeer::CheckFlushEvidence();
}
#endif

namespace {

class CountingSstEnv : public EnvWrapper {
 public:
  explicit CountingSstEnv(Env* env) : EnvWrapper(env) {}

  Status NewRandomAccessFile(const std::string& name, RandomAccessFile** result,
                             int slot) override {
    class SizedFile : public RandomAccessFile {
     public:
      SizedFile(RandomAccessFile* file, uint64_t size)
          : file_(file), size_(size) {}
      uint64_t GetSize() override { return size_; }
      Status Read(uint64_t offset, size_t n, Slice* result,
                  char* scratch) const override {
        return file_->Read(offset, n, result, scratch);
      }
      Status ReadToRdmaBuffer(uint64_t offset, size_t n, Slice* result,
                              char** buffer) override {
        *buffer = new char[n];
        return Read(offset, n, result, *buffer);
      }

     private:
      std::unique_ptr<RandomAccessFile> file_;
      uint64_t size_;
    };

    opened.emplace_back(name, slot);
    *result = nullptr;
    uint64_t size = 0;
    Status s = target()->GetFileSize(name, &size);
    if (!s.ok()) return s;
    RandomAccessFile* file = nullptr;
    s = target()->NewRandomAccessFile(name, &file, slot);
    if (s.ok()) *result = new SizedFile(file, size);
    return s;
  }

  Status FileExists(const std::string& name) override {
    ++metadata_lookups;
    return target()->FileExists(name);
  }

  Status GetFileSize(const std::string& name, uint64_t* size) override {
    ++metadata_lookups;
    return target()->GetFileSize(name, size);
  }

  void FreeDmaBuffer(char*& buffer) override {
    delete[] buffer;
    buffer = nullptr;
  }

  std::vector<std::pair<std::string, int>> opened;
  int metadata_lookups = 0;
};

TEST(ReplicaHaRecovery, PublishedSstRequiresValidFooterAndMatchingSize) {
  std::unique_ptr<Env> mem(NewMemEnv(Env::Posix()));
  CountingSstEnv env(mem.get());
  const std::string name = "000042.ldb";
  std::string bytes(Footer::kEncodedLength, 'a');
  ASSERT_TRUE(WriteStringToFile(mem.get(), bytes, name).ok());
  EXPECT_FALSE(VerifyCompleteReplicaSst(&env, name, bytes.size()));
  PutFixed64(&bytes, kTableMagicNumber);
  ASSERT_TRUE(WriteStringToFile(mem.get(), bytes, name).ok());
  EXPECT_TRUE(VerifyCompleteReplicaSst(&env, name, bytes.size()));
  EXPECT_FALSE(VerifyCompleteReplicaSst(&env, name, bytes.size() + 1));
  EXPECT_EQ(env.metadata_lookups, 0);
}

TEST(ReplicaHaRecovery, TakeoverReplaysOnlyEditsAfterRecoveredWatermark) {
  VersionEditStream stream;
  stream.SetEpochAndWatermark(9, 12);
  OrderedVersionEdit replay;
  replay.epoch = 9;
  replay.prev_edit_id = 11;
  replay.edit_id = 12;
  EXPECT_EQ(stream.OnReceive(replay).action,
            VersionEditStream::Action::kDuplicate);
  EXPECT_EQ(stream.AppliedWatermark(), 12u);
  replay.prev_edit_id = 12;
  replay.edit_id = 13;
  EXPECT_EQ(stream.OnReceive(replay).action,
            VersionEditStream::Action::kEnqueue);
  ReplicaPublishStateMachine publication;
  ASSERT_TRUE(publication.Begin(13, 4, 1, {100}));
  EXPECT_EQ(publication.ReportFile(13, 3, 1, 100, true),
            ReplicaPublishStateMachine::Report::kRejected);
  EXPECT_FALSE(publication.CanInstall(13));
  EXPECT_EQ(publication.ReportFile(13, 4, 1, 100, true),
            ReplicaPublishStateMachine::Report::kAccepted);
  ASSERT_TRUE(publication.MarkInstalled(13));
  ASSERT_TRUE(stream.AfterApplied(13, nullptr).ok());
  EXPECT_EQ(stream.AppliedWatermark(), 13u);
}

class ManifestEnv : public CountingSstEnv {
 public:
  explicit ManifestEnv(Env* env) : CountingSstEnv(env) {}
  Status NewWritableFileWithEasyFileName(const std::string& file,
                                         WritableFile** result, uint64_t, bool,
                                         const ProcessIdentity*) override {
    Status s = NewWritableFile("/replica/" + file, result);
    if (s.ok() && simulate_crash) *result = new ManifestFile(*this, *result);
    return s;
  }
  Status ReportDataBlockUsed(const std::vector<uint64_t>& blocks) override {
    block_reports.push_back(blocks);
    return report_status;
  }
  uint64_t GetDataBlockCount(int slot) const override {
    block_count_slot = slot;
    return block_count;
  }
  Status RenameFile(const std::string& source,
                    const std::string& destination) override {
    if (reject_current && destination == CurrentFileName("/replica")) {
      return Status::IOError("CURRENT rename failed");
    }
    return EnvWrapper::RenameFile(source, destination);
  }

  Status report_status;
  std::vector<std::vector<uint64_t>> block_reports;
  uint64_t block_count = 0;
  mutable int block_count_slot = -1;
  bool reject_current = false;
  bool simulate_crash = false;
  bool fail_sync = false;
  std::function<void()> before_sync;
  int syncs = 0;

 private:
  // Discard volatile bytes on crash. Only Sync writes to the backing MemEnv.
  struct ManifestFile : WritableFile {
    ManifestFile(ManifestEnv& env, WritableFile* file) : env(env), file(file) {}
    Status Append(const Slice& data) override {
      buffer.append(data.data(), data.size());
      return {};
    }
    Status Flush() override { return {}; }
    Status Close() override { return file->Close(); }
    Status Sync() override {
      ++env.syncs;
      if (env.before_sync) env.before_sync();
      if (env.fail_sync) return Status::IOError("injected descriptor Sync");
      auto s = file->Append(buffer);
      buffer.clear();
      return s.ok() ? file->Sync() : s;
    }
    ManifestEnv& env;
    std::unique_ptr<WritableFile> file;
    std::string buffer;
  };
};

void InitializeReplicaManifest(ManifestEnv* env, const std::string& dbname,
                               const Comparator* comparator,
                               VersionEdit initial = {}, Slice extra = {}) {
  WritableFile* raw = nullptr;
  ASSERT_TRUE(env->NewWritableFile(DescriptorFileName(dbname, 1), &raw).ok());
  std::unique_ptr<WritableFile> manifest(raw);
  initial.SetComparatorName(comparator->Name());
  initial.SetLogNumber(0);
  uint64_t next_file = 2;
  for (const auto& entry : initial.new_files_) {
    next_file = std::max(next_file, entry.second.number + 1);
  }
  initial.SetNextFile(next_file);
  initial.SetLastSequence(0);
  std::string entry;
  initial.EncodeTo(&entry);
  log::Writer log(manifest.get());
  ASSERT_TRUE(log.AddRecord(entry).ok());
  if (!extra.empty()) {
    ASSERT_TRUE(log.AddRecord(extra).ok());
  }
  ASSERT_TRUE(manifest->Sync().ok());
  ASSERT_TRUE(manifest->Close().ok());
  ASSERT_TRUE(SetCurrentFile(env, dbname, 1).ok());
}

TEST(ReplicaHaRecovery, ReopensReplicaManifestWatermark) {
  std::unique_ptr<Env> mem(NewMemEnv(Env::Posix()));
  ManifestEnv env(mem.get());
  Options options;
  options.env = &env;
  options.env_posix = &env;
  options.spdk_env = &env;
  const std::string dbname = "/replica";
  ASSERT_NO_FATAL_FAILURE(
      InitializeReplicaManifest(&env, dbname, options.comparator));
  TableCache cache(dbname, options, 16, nullptr);
  InternalKeyComparator cmp(options.comparator);
  {
    VersionSet writer(dbname, &options, &cache, &cmp, nullptr);
    writer.type = kClient;
    writer.is_replica_slot = true;
    bool save_manifest = false;
    ASSERT_TRUE(writer.Recover(&save_manifest).ok());
    VersionEdit edit;
    edit.SetReplicaWatermark(9, 12);
    port::Mutex mu;
    MutexLock lock(&mu);
    ASSERT_TRUE(writer.LogAndApply(&edit, &mu).ok());
  }
  VersionSet reopened(dbname, &options, &cache, &cmp, nullptr);
  reopened.type = kClient;
  reopened.is_replica_slot = true;
  bool save_manifest = false;
  ASSERT_TRUE(reopened.Recover(&save_manifest).ok());
  EXPECT_EQ(reopened.ReplicaOutboxEpoch(), 9u);
  EXPECT_EQ(reopened.ReplicaWatermark(), 12u);
}

TEST(ReplicaHaRecovery, ReopensActiveSstOnceAndKeepsItsSlotIndexCached) {
  std::unique_ptr<Env> mem(NewMemEnv(Env::Posix()));
  ManifestEnv env(mem.get());
  Options options;
  options.env = &env;
  options.env_posix = &env;
  options.spdk_env = &env;
  options.compression = kNoCompression;
  options.which_copy = 2;
  const std::string dbname = "/replica";
  constexpr uint64_t file_number = 3;
  const std::string name = TableFileName(dbname, file_number);
  WritableFile* raw = nullptr;
  ASSERT_TRUE(mem->NewWritableFile(name, &raw).ok());
  std::unique_ptr<WritableFile> file(raw);
  TableBuilder builder(options, file.get());
  ASSERT_TRUE(builder.Finish(true).ok());
  ASSERT_TRUE(file->Close().ok());
  const uint64_t size = builder.FileSize();

  VersionEdit initial;
  const InternalKey key("a", 1, kTypeValue);
  initial.AddFile(0, file_number, size + 1, key, key);
  ASSERT_NO_FATAL_FAILURE(InitializeReplicaManifest(
      &env, dbname, options.comparator, std::move(initial)));
  TableCache cache(dbname, options, 16, nullptr);
  InternalKeyComparator cmp(options.comparator);
  VersionSet reopened(dbname, &options, &cache, &cmp, nullptr);
  reopened.type = kClient;
  reopened.is_replica_slot = true;
  bool save_manifest = false;
  ASSERT_TRUE(reopened.Recover(&save_manifest).ok());
  EXPECT_EQ(reopened.NumLevelBytes(0), size);
  using Opens = decltype(env.opened);
  EXPECT_EQ(env.opened, (Opens{{name, 2}}));
  EXPECT_EQ(env.block_reports, (std::vector<std::vector<uint64_t>>{{}}));

  Status status;
  uint64_t resolved = 0;
  std::unique_ptr<Iterator> index(
      cache.NewIndexBlockIterator(file_number, 0, &status, 2, &resolved));
  ASSERT_TRUE(status.ok());
  EXPECT_EQ(resolved, size);
  index->SeekToFirst();
  EXPECT_FALSE(index->Valid());
  EXPECT_TRUE(index->status().ok());
  EXPECT_EQ(env.opened, (Opens{{name, 2}}));
}

class ReplicaManifestRecoveryTest : public testing::Test {
 protected:
  static constexpr uint64_t kFileNumber = 3;
  static constexpr uint64_t kPoolBlockCount = 8;

  void SetUp() override {
    env_.block_count = kPoolBlockCount;
    options_.env = options_.env_posix = options_.spdk_env = &env_;
    options_.which_copy = 2;
    cache_ = std::make_unique<TableCache>(dbname_, options_, 16, nullptr);
    versions_ = NewVersionSet();
  }

  std::unique_ptr<VersionSet> NewVersionSet() {
    auto versions = std::make_unique<VersionSet>(
        dbname_, &options_, cache_.get(), &comparator_, nullptr);
    versions->type = kClient;
    versions->is_replica_slot = true;
    return versions;
  }

  void WriteManifestWithFile(bool corrupt = false) {
    VersionEdit initial;
    initial.AddFile(0, kFileNumber, 1, key_, key_);
    initial.SetGcVersionBoundary({12, 11, 105});
    initial.SetReplicaWatermark(19, 23);
    SourceTableCompletion completion;
    completion.key = {4, 20, 8};
    initial.SetSourceTableCompletion(completion);

    VersionEdit meta;
    meta.SetLogNumber(31);
    meta.SetClientLogNumber(4, 29);
    meta.SetLastSequence(37);
    std::string tail;
    meta.EncodeTo(&tail);
    if (corrupt) tail.push_back(static_cast<char>(0x80));
    ASSERT_NO_FATAL_FAILURE(InitializeReplicaManifest(
        &env_, dbname_, options_.comparator, std::move(initial), tail));
  }

  std::string IndexValue(uint64_t last_offset) const {
    std::string index_value;
    PutVarint32(&index_value, 2);
    PutVarint64(&index_value, 0);
    PutVarint32(&index_value, 1);
    PutVarint64(&index_value, last_offset);
    PutVarint32(&index_value, spdk_env::kBytesPreDataBlock);
    PutLengthPrefixedSlice(&index_value, key_.Encode());
    return index_value;
  }

  void WriteIndexFile(const Slice& value, uint64_t number = kFileNumber,
                      Slice largest = {}) {
    BlockBuilder index(&options_);
    index.Add(largest.empty() ? key_.Encode() : largest, value);
    std::string table = index.Finish().ToString();
    BlockHandle index_handle;
    index_handle.set_offset(0);
    index_handle.set_size(table.size());
    table.push_back(kNoCompression);
    PutFixed32(&table, crc32c::Mask(crc32c::Value(table.data(), table.size())));
    Footer footer;
    footer.set_metaindex_handle(index_handle);
    footer.set_index_handle(index_handle);
    std::string footer_encoding;
    footer.EncodeTo(&footer_encoding);
    table.append(footer_encoding);
    ASSERT_TRUE(
        WriteStringToFile(mem_.get(), table, TableFileName(dbname_, number))
            .ok());
    table_size_ = table.size();
  }

  void ExpectUnpublished(Version* before) {
    EXPECT_EQ(before, versions_->current());
    EXPECT_EQ(0, versions_->NumLevelFiles(0));
    EXPECT_EQ(0u, versions_->ManifestFileNumber());
    EXPECT_EQ(2u, versions_->NextFileNumberForAuthority());
    EXPECT_EQ(0u, versions_->LastSequence());
    EXPECT_EQ(0u, versions_->LogNumber());
    EXPECT_TRUE(versions_->log_number_of_each_client_.empty());
    EXPECT_EQ(0u, versions_->ReplicaOutboxEpoch());
    EXPECT_EQ(0u, versions_->ReplicaWatermark());
    EXPECT_FALSE(versions_->GetGcVersionBoundary());
    EXPECT_TRUE(versions_->SourceTableCompletions().empty());
    EXPECT_EQ(1u, versions_->AllocateL0Order());
    EXPECT_FALSE(save_manifest_);
  }

  const std::string dbname_ = "/replica";
  const InternalKey key_{"abc", 1, kTypeValue};
  std::unique_ptr<Env> mem_{NewMemEnv(Env::Posix())};
  ManifestEnv env_{mem_.get()};
  Options options_;
  const InternalKeyComparator comparator_{BytewiseComparator()};
  std::unique_ptr<TableCache> cache_;
  std::unique_ptr<VersionSet> versions_;
  uint64_t table_size_ = 0;
  bool save_manifest_ = false;
};

class MainEditApplyTest : public ReplicaManifestRecoveryTest {
 protected:
  void SetUp() override {
    ReplicaManifestRecoveryTest::SetUp();
    env_.simulate_crash = true;
    ASSERT_NO_FATAL_FAILURE(
        InitializeReplicaManifest(&env_, dbname_, options_.comparator));
  }

  void ExpectRecoveredPrefix(uint64_t sequence) {
    versions_->type = kMain;
    versions_->is_replica_slot = false;
    versions_->SetReservationTable(&reservations_);
    ASSERT_TRUE(versions_->Recover(&save_manifest_).ok());
    EXPECT_EQ(sequence, versions_->DurableEditId());
    EXPECT_EQ(sequence, versions_->OwnerMaxInstalledSequences().at(1));
  }

  void BlockFirstSync(DBImpl& db) {
    env_.before_sync = [this] {
      if (env_.syncs != 1) return;
      char name[16]{};
      EXPECT_EQ(0, pthread_getname_np(pthread_self(), name, sizeof(name)));
      EXPECT_STREQ("main_edit_apply", name);
      syncing_.Notify();
      EXPECT_TRUE(resume_.WaitForMs(10000));
    };
    db.EnqueuePendingEdit(new LazyAppendLogArg{.edit = Edit(1, 1)});
    {
      MutexLock lock(&db.mutex_);
      db.MaybeScheduleCompaction();
      EXPECT_EQ(0, db.background_compaction_scheduled_cnt_.load());
    }
    ASSERT_TRUE(syncing_.WaitForMs(3000));
  }

  static VersionEdit* Edit(uint32_t owner, uint64_t sequence) {
    auto* edit = new VersionEdit;
    edit->owner_max_installed_sequences_[owner] = sequence;
    return edit;
  }

  CompactionReservationTable reservations_{BytewiseComparator()};
  my_signal::MySignal syncing_;
  my_signal::MySignal resume_;
};

TEST_F(MainEditApplyTest, ConcurrentFifoAndWakeAfterDrain) {
  using namespace std::chrono_literals;
  std::array<int, 2> completed{};
  uint64_t next = 2;
  my_signal::MySignal drained;
  auto db = ReplicaMemRecoveryTestPeer::NewMain(options_);
  auto resume = gsl::finally([&] { resume_.Notify(); });
  ASSERT_NO_FATAL_FAILURE(BlockFirstSync(*db));
  auto submit = [&](int producer) {
    for (int i = 1; i <= 32; ++i) {
      auto* edit = Edit(2 + producer, i);
      db->EnqueuePendingEdit(new LazyAppendLogArg{
          .edit = edit,
          .apply_completion = [&, edit, producer, i](const Status& s) {
            EXPECT_TRUE(s.ok()) << s.ToString();
            EXPECT_EQ(i, ++completed[producer]);
            EXPECT_EQ(next++, edit->manifest_edit_id_);
            EXPECT_EQ(db->main_edit_apply_thread_.get_id(),
                      std::this_thread::get_id());
            if (next == 66) drained.Notify();
          }});
    }
  };
  std::thread a(submit, 0);
  std::thread b(submit, 1);
  std::string value;
  EXPECT_TRUE(db->Get(ReadOptions(), "key", &value).ok());
  EXPECT_EQ("visible", value);
  {
    MutexLock lock(&db->mutex_);
    EXPECT_EQ(nullptr, db->versions_->PickCompaction());
    EXPECT_EQ(0u, db->versions_->DurableEditId());
    EXPECT_EQ(0u, db->last_completed_client_edit_id_);
    EXPECT_TRUE(db->versions_->OwnerMaxInstalledSequences().empty());
  }
  a.join();
  b.join();
  resume_.Notify();
  ASSERT_TRUE(drained.WaitForMs(3000));
  EXPECT_EQ(32, completed[0]);
  EXPECT_EQ(32, completed[1]);
  {
    MutexLock lock(&db->mutex_);
    EXPECT_EQ(65u, db->versions_->DurableEditId());
    EXPECT_EQ(65u, db->last_completed_client_edit_id_);
  }
  auto done = std::make_shared<std::promise<Status>>();
  auto wake = done->get_future();
  db->EnqueuePendingEdit(new LazyAppendLogArg{
      .edit = Edit(1, 2),
      .apply_completion = [done](const Status& s) { done->set_value(s); }});
  ASSERT_EQ(std::future_status::ready, wake.wait_for(3s));
  EXPECT_TRUE(wake.get().ok());
  EXPECT_TRUE(db->CloseExplicitly().ok());
  EXPECT_FALSE(db->main_edit_apply_thread_.joinable());
  EXPECT_EQ(66u, db->last_completed_client_edit_id_);
}

TEST_F(MainEditApplyTest, FlushDispatchedWhileManifestSyncBlocked) {
  options_.sub_compaction_worker_cpu_cores.push_back(0);
  auto db = ReplicaMemRecoveryTestPeer::NewMain(options_);
  auto resume = gsl::finally([&] { resume_.Notify(); });
  ASSERT_NO_FATAL_FAILURE(BlockFirstSync(*db));
  std::string idle;
  ASSERT_TRUE(db->GetProperty("leveldb.compaction-idle", &idle));
  EXPECT_TRUE(idle.starts_with("scheduled=1 ")) << idle;
  EXPECT_NE(std::string::npos, idle.find("edit_r=1 pending_edit=0")) << idle;
  ReplicaMemRecoveryTestPeer::DispatchFlush(*db);
  resume_.Notify();
  EXPECT_TRUE(db->CloseExplicitly().ok());
  EXPECT_EQ(0, db->background_compaction_scheduled_cnt_.load());
  EXPECT_FALSE(db->HasPendingEdit());
  EXPECT_EQ(2u, db->last_completed_client_edit_id_);
}

TEST_F(MainEditApplyTest, CloseDrainsQueuedEditBeforeJoining) {
  using namespace std::chrono_literals;
  Status installed = Status::IOError("not installed");
  my_signal::MySignal done;
  auto db = ReplicaMemRecoveryTestPeer::NewMain(options_);
  ASSERT_NO_FATAL_FAILURE(BlockFirstSync(*db));
  db->EnqueuePendingEdit(new LazyAppendLogArg{
      .edit = Edit(1, 2), .signal = &done, .apply_status = &installed});
  auto close =
      std::async(std::launch::async, [&] { return db->CloseExplicitly(); });
  {
    std::unique_lock lock(db->main_edit_apply_mu_);
    EXPECT_TRUE(db->main_edit_apply_cv_.wait_for(
        lock, 3s, [&] { return db->main_edit_apply_exit_.load(); }));
  }
  EXPECT_EQ(std::future_status::timeout, close.wait_for(0s));
  resume_.Notify();
  EXPECT_TRUE(done.WaitForMs(3000));
  EXPECT_TRUE(close.get().ok());
  EXPECT_TRUE(installed.ok());
  EXPECT_FALSE(db->main_edit_apply_thread_.joinable());
  EXPECT_FALSE(db->HasPendingEdit());
  ASSERT_NO_FATAL_FAILURE(ExpectRecoveredPrefix(2));
}

TEST_F(MainEditApplyTest, BackgroundErrorWakesQueuedWaiters) {
  using namespace std::chrono_literals;
  std::array<std::promise<Status>, 2> completions;
  auto db = ReplicaMemRecoveryTestPeer::NewMain(options_);
  for (auto& completion : completions) {
    db->EnqueuePendingEdit(new LazyAppendLogArg{
        .edit = Edit(1, 1), .apply_completion = [&completion](const Status& s) {
          completion.set_value(s);
        }});
  }
  const auto failure = Status::IOError("injected background error");
  ReplicaMemRecoveryTestPeer::FailPending(*db, failure);
  for (auto& completion : completions) {
    auto result = completion.get_future();
    ASSERT_EQ(std::future_status::ready, result.wait_for(3s));
    EXPECT_EQ(failure.ToString(), result.get().ToString());
  }
  EXPECT_EQ(failure.ToString(), db->CloseExplicitly().ToString());
  EXPECT_FALSE(db->HasPendingEdit());
  EXPECT_EQ(0, env_.syncs);
}

TEST_F(MainEditApplyTest, FailedMixedBatchReleasesOnlyMatchingRunningFlush) {
  auto* imm = new MemTable(comparator_);
  imm->Ref();
  auto unref = gsl::finally([&] { imm->Unref(); });
  auto cb = std::make_unique<CompactMemTableCallbackArg>();
  ASSERT_NO_FATAL_FAILURE(ReplicaMemRecoveryTestPeer::StartFlush(*cb, imm));
  auto context = cb->context;
  env_.before_sync = [&] { env_.fail_sync = env_.syncs == 2; };
  my_signal::MySignal done;
  Status installed;
  auto db = ReplicaMemRecoveryTestPeer::NewMain(options_);
  {
    MutexLock lock(&db->mutex_);
    AdmissionNoteQueued(&db->bg_admission_, BgWorkKind::kFlush);
    AdmissionNoteStarted(&db->bg_admission_, BgWorkKind::kFlush);
    auto fail_stale = [&]() EXCLUSIVE_LOCKS_REQUIRED(db->mutex_) {
      imm->Ref();
      db->FailFlushLocked(cb.get());
      EXPECT_EQ(cb->flush_token, context->flush_tokens.running);
      EXPECT_EQ(1, AdmissionFlushInFlight(db->bg_admission_));
      cb->worker_ref = true;
    };
    ++cb->flush_epoch;
    fail_stale();
    --cb->flush_epoch;
    ++cb->mem_seq;
    fail_stale();
    --cb->mem_seq;
    imm->Ref();
    db->EnqueuePendingEdit(new LazyAppendLogArg{.edit = Edit(1, 1)});
    db->EnqueuePendingEdit(
        new LazyAppendLogArg{.edit = Edit(1, 2),
                             .compact_mem_table_callback_arg = cb.release(),
                             .signal = &done,
                             .apply_status = &installed});
    db->EnqueuePendingEdit(
        new LazyAppendLogArg{.edit = Edit(1, 3), .compaction_install = true});
    db->MaybeScheduleCompaction();
  }
  ASSERT_TRUE(done.WaitForMs(3000));
  EXPECT_FALSE(installed.ok());
  {
    MutexLock lock(&db->mutex_);
    EXPECT_EQ(1u, db->versions_->DurableEditId());
    EXPECT_EQ(1u, db->versions_->OwnerMaxInstalledSequences().at(1));
    EXPECT_EQ(0u, context->flush_tokens.running);
    EXPECT_FALSE(context->flushing.load());
    EXPECT_EQ(0, AdmissionFlushInFlight(db->bg_admission_));
    EXPECT_EQ(imm, context->FrontImm());
  }
  EXPECT_FALSE(db->CloseExplicitly().ok());
  ASSERT_NO_FATAL_FAILURE(ExpectRecoveredPrefix(1));
}

TEST_F(MainEditApplyTest,
       FailedCheckpointDrainsQueuedPinAndReleasesCompletedPin) {
  using namespace std::chrono_literals;
  auto db = ReplicaMemRecoveryTestPeer::NewMain(options_);
  auto resume = gsl::finally([&] { resume_.Notify(); });
  ASSERT_NO_FATAL_FAILURE(BlockFirstSync(*db));
  ActiveReshardWindow window;
  window.map.generation = 1;
  window.map.entries = {{0, 0, "", "", 9, ProcessBootInc(), {}, {}, 1}};
  std::shared_ptr<PendingEditControlCompletion> pin;
  ASSERT_TRUE(db->EnqueueWalRetentionPins(window.map, &pin).ok());
  EXPECT_FALSE(pin->WaitForEditDrain(0s).ok());
  const auto failure = Status::IOError("issued checkpoint failed");
  auto result = std::async(std::launch::async, [&] {
    return db->WaitForWalRetentionPins(window, *pin, failure);
  });
  const auto deadline = std::chrono::steady_clock::now() + 3s;
  while (!pin->cancelled.load() && std::chrono::steady_clock::now() < deadline)
    std::this_thread::yield();
  EXPECT_TRUE(pin->cancelled.load());
  EXPECT_EQ(result.wait_for(0s), std::future_status::timeout);
  resume_.Notify();
  ASSERT_EQ(result.wait_for(3s), std::future_status::ready);
  EXPECT_EQ(failure.ToString(), result.get().ToString());
  {
    MutexLock lock(&db->mutex_);
    EXPECT_EQ(db->last_completed_client_edit_id_, 1u);
    EXPECT_FALSE(db->HasOwnerWalRetentionLocked(0, 9));
  }

  window.map.entries.front().shard_epoch = 10;
  ASSERT_TRUE(db->EnqueueWalRetentionPins(window.map, &pin).ok());
  ASSERT_TRUE(pin->WaitForEditDrain(3s).ok());
  {
    MutexLock lock(&db->mutex_);
    EXPECT_TRUE(db->HasOwnerWalRetentionLocked(0, 10));
  }
  EXPECT_EQ(db->WaitForWalRetentionPins(window, *pin, failure).ToString(),
            failure.ToString());
  {
    MutexLock lock(&db->mutex_);
    EXPECT_FALSE(db->HasOwnerWalRetentionLocked(0, 10));
  }
  EXPECT_TRUE(db->CloseExplicitly().ok());
}

TEST_F(MainEditApplyTest, RechecksCompletedPinAfterCheckpoint) {
  using namespace std::chrono_literals;
  auto db = ReplicaMemRecoveryTestPeer::NewMain(options_);
  ActiveReshardWindow window;
  window.map.generation = 1;
  window.map.entries = {{0, 0, "", "", 9, ProcessBootInc(), {}, {}, 1}};
  std::shared_ptr<PendingEditControlCompletion> pin;
  ASSERT_TRUE(db->EnqueueWalRetentionPins(window.map, &pin).ok());
  ASSERT_TRUE(pin->WaitForEditDrain(3s).ok());
  EXPECT_TRUE(db->WaitForWalRetentionPins(window, *pin, Status::OK()).ok());
  ++db->storage_freeze_transition_id_;
  EXPECT_TRUE(
      db->WaitForWalRetentionPins(window, *pin, Status::OK()).IsAborted());
  EXPECT_TRUE(db->CloseExplicitly().ok());
}

TEST_F(MainEditApplyTest, FailedPinAfterIssuePreservesTakeoverHighWater) {
  using namespace std::chrono_literals;
  auto db = ReplicaMemRecoveryTestPeer::NewMain(options_);
  auto resume = gsl::finally([&] { resume_.Notify(); });
  ASSERT_NO_FATAL_FAILURE(BlockFirstSync(*db));
  ActiveRangeMap base;
  base.entries = {{0, 0, "", "", 8, ProcessBootInc()}};
  ReshardWindows windows;
  ReshardWindows::Window window;
  ASSERT_TRUE(windows.Register(base, base, base, 0, 1, &window).ok());
  std::shared_ptr<PendingEditControlCompletion> pin;
  ASSERT_TRUE(db->EnqueueWalRetentionPins(window->map, &pin).ok());
  RoutingCheckpointTracker issued;
  issued.entries = base.entries;
  windows.CaptureIssued(issued);
  EXPECT_FALSE(pin->WaitForEditDrain(0s).ok());
  ++db->storage_failover_epoch_;
  resume_.Notify();
  EXPECT_TRUE(
      db->WaitForWalRetentionPins(*window, *pin, Status::OK()).IsIOError());
  {
    MutexLock lock(&db->mutex_);
    EXPECT_FALSE(db->HasOwnerWalRetentionLocked(0, 9));
  }
  RoutingCheckpointTracker recovered;
  ASSERT_TRUE(recovered.Decode(issued.Encode()).ok());
  MainAuthorityRecord replacement{2, MainAuthorityState::kRecovering, 7, 20,
                                  "main"};
  ActiveRangeMap routing;
  WalRetentionByOwner pins;
  ASSERT_TRUE(AdjudicateWindows(recovered, {}, {0, ProcessBootInc()},
                                replacement, routing, pins)
                  .ok());
  EXPECT_TRUE(recovered.IsWindowCovered(window->map.generation));
  ReshardWindows after;
  after.Restore(recovered);
  ReshardWindows::Window next;
  ASSERT_TRUE(after.Register(routing, routing, routing, 0, 1, &next).ok());
  EXPECT_GT(next->map.generation, window->map.generation);
  EXPECT_GT(next->map.entries.front().shard_epoch,
            window->map.entries.front().shard_epoch);
  EXPECT_TRUE(db->CloseExplicitly().ok());
}

TEST_F(MainEditApplyTest, ControlBarrierCoversPrefixAndRechecksCancellation) {
  using namespace std::chrono_literals;
  auto control = std::make_shared<PendingEditControlCompletion>();
  auto cancelled = std::make_shared<PendingEditControlCompletion>();
  auto db = ReplicaMemRecoveryTestPeer::NewMain(options_);
  auto resume = gsl::finally([&] { resume_.Notify(); });
  env_.before_sync = [&] {
    if (env_.syncs == 2) EXPECT_FALSE(control->WaitForEditDrain(0s).ok());
    if (env_.syncs == 3) {
      cancelled->cancelled.store(true);
      syncing_.Notify();
      EXPECT_TRUE(resume_.WaitForMs(10000));
    }
  };
  {
    MutexLock lock(&db->mutex_);
    db->EnqueuePendingEdit(new LazyAppendLogArg{.edit = Edit(1, 1)});
    db->EnqueuePendingEdit(new LazyAppendLogArg{
        .edit = Edit(1, 2),
        .apply_completion = [control](const Status& status) {
          EXPECT_TRUE(status.ok());
          EXPECT_FALSE(control->WaitForEditDrain(0s).ok());
        }});
    db->EnqueuePendingEdit(new LazyAppendLogArg{
        .wal_retention_targets = {{0, 9}}, .control_completion = control});
    db->EnqueuePendingEdit(new LazyAppendLogArg{.edit = Edit(1, 3)});
    db->EnqueuePendingEdit(new LazyAppendLogArg{
        .wal_retention_targets = {{0, 10}}, .control_completion = cancelled});
    db->MaybeScheduleCompaction();
  }
  ASSERT_TRUE(syncing_.WaitForMs(3000));
  ASSERT_TRUE(control->WaitForEditDrain(0s).ok());
  {
    MutexLock lock(&db->mutex_);
    EXPECT_TRUE(db->HasOwnerWalRetentionLocked(0, 9));
    EXPECT_EQ(2u, db->last_completed_client_edit_id_);
    EXPECT_EQ(3u, db->ordered_outbox_->NextEditId());
  }
  ASSERT_NO_FATAL_FAILURE(ExpectRecoveredPrefix(2));
  resume_.Notify();
  EXPECT_EQ(
      Status::IOError("WAL retention control invalidated by storage failover")
          .ToString(),
      cancelled->WaitForEditDrain(3s).ToString());
  EXPECT_TRUE(db->CloseExplicitly().ok());
}

extern "C" void __real_spdk_dma_free(void*);
static thread_local std::set<void*> scan_buffers;

extern "C" void __wrap_spdk_dma_free(void* buffer) {
  if (scan_buffers.erase(buffer))
    delete[] static_cast<char*>(buffer);
  else
    __real_spdk_dma_free(buffer);
}

TEST_F(ReplicaManifestRecoveryTest, ScanLiveEntriesAcrossLevels) {
  struct ScanEnv : ManifestEnv {
    using ManifestEnv::ManifestEnv;
    std::map<uint64_t, std::string> blocks;
    int GetWhichCopy() const override { return 2; }
    void AllocateDmaBufferAndReadFromDataBlockAsync(
        const std::vector<BlockHandle>& handles, char** buffer, uint64_t* size,
        my_signal::MySignal* signal, int) override {
      const auto& block = blocks.at(handles.at(0).offset());
      *size = block.size();
      *buffer = new char[*size];
      scan_buffers.insert(*buffer);
      std::copy(block.begin(), block.end(), *buffer);
      signal->Notify();
    }
  };
  auto env = std::make_unique<ScanEnv>(mem_.get());
  options_.type = kClient;
  options_.comparator = &comparator_;
  VersionEdit initial;
  using Records = std::vector<std::pair<InternalKey, std::string>>;
  auto add_table = [&](int level, uint64_t number, const Records& records) {
    BlockBuilder block(&options_);
    for (const auto& [key, value] : records) block.Add(key.Encode(), value);
    auto& data = env->blocks[number];
    data = block.Finish().ToString();
    std::string index;
    PutVarint32(&index, 1);
    PutVarint64(&index, number);
    PutVarint32(&index, data.size());
    WriteIndexFile(index, number, records.back().first.Encode());
    initial.AddFile(level, number, table_size_, records.front().first,
                    records.back().first);
  };
  add_table(1, 3,
            {{{"a", 1, kTypeValue}, "one"},
             {{"b", 2, kTypeValue}, "old"},
             {{"c", 3, kTypeValue}, "hidden"},
             {{"d", 4, kTypeValue}, "four"}});
  add_table(0, 4,
            {{{"b", 5, kTypeValue}, "new"},
             {{"c", 6, kTypeDeletion}, ""},
             {{"e", 7, kTypeDeletion}, ""}});
  ASSERT_NO_FATAL_FAILURE(InitializeReplicaManifest(
      env.get(), dbname_, options_.comparator, std::move(initial)));
  auto owner = ReplicaSlotOwnerTestPeer::MakeOwner(2, 1, std::move(env),
                                                   options_, dbname_);
  const Status opened = owner->OpenAndRecover(false);
  ASSERT_TRUE(opened.ok()) << opened.ToString();
  using Rows = std::vector<std::pair<std::string, std::string>>;
  Rows rows;
  bool more;
  std::string next;
  ASSERT_TRUE(owner->ScanLiveEntries("a", true, 2, &rows, &more, &next).ok());
  EXPECT_EQ(rows, (Rows{{"a", "one"}, {"b", "new"}}));
  ASSERT_TRUE(more);
  ASSERT_EQ(next, "b");
  ASSERT_TRUE(owner->ScanLiveEntries(next, false, 1, &rows, &more, &next).ok());
  EXPECT_EQ(rows, (Rows{{"d", "four"}}));
  EXPECT_FALSE(more);
  EXPECT_TRUE(next.empty());
  ASSERT_TRUE(owner->ScanLiveEntries("d", false, 1, &rows, &more, &next).ok());
  EXPECT_TRUE(rows.empty());
  EXPECT_FALSE(more);
  EXPECT_TRUE(next.empty());
  EXPECT_TRUE(owner->ScanLiveEntries("", true, 0, &rows, &more, &next)
                  .IsInvalidArgument());
  EXPECT_TRUE(scan_buffers.empty());
}

TEST_F(ReplicaManifestRecoveryTest,
       TakeoverReturnsUninstalledFlushOnEverySlot) {
  struct FlushEnv : ManifestEnv {
    explicit FlushEnv(int slot)
        : ManifestEnv(NewMemEnv(Env::Posix())), storage(target()), slot(slot) {
      block_count = 10000;
    }
    std::vector<spdk_env::BlockReturnExtent> GetBlockReturnExtents(
        std::vector<uint64_t> blocks, int which, uint64_t generation) override {
      EXPECT_EQ(slot, which);
      if (!owns_blocks) return {};
      std::vector<spdk_env::BlockReturnExtent> extents;
      for (auto block : blocks)
        extents.push_back({block, 1, {{6, 21}, 1, 42, generation}});
      return extents;
    }
    void ReturnDataBlockExtents(
        std::vector<spdk_env::BlockReturnExtent> extents, int which) override {
      EXPECT_EQ(slot, which);
      EXPECT_TRUE(
          FileExists(TableFileName("/replica", kFileNumber)).IsNotFound());
      for (auto extent : extents) returned.push_back(extent.start);
    }
    Status RemoveFile(const std::string& name) override {
      if (fail_remove) return Status::IOError("flush unlink failed");
      return ManifestEnv::RemoveFile(name);
    }
    std::unique_ptr<Env> storage;
    int slot;
    bool owns_blocks = true;
    bool fail_remove = false;
    std::vector<uint64_t> returned;
  } primary(0), first(1), second(2);
  std::map<int, Env*> slots{{0, &primary}, {1, &first}, {2, &second}};
  const auto name = TableFileName(dbname_, kFileNumber);
  for (auto [slot, env] : slots) {
    std::string value;
    PutVarint32(&value, 829);
    for (int i = 0; i < 829; ++i) {
      PutVarint64(&value, 1000 * slot + (slot ? i : 2 * i));
      PutVarint32(&value, spdk_env::kBytesPreDataBlock);
    }
    WriteIndexFile(value);
    std::string table;
    ASSERT_TRUE(ReadFileToString(mem_.get(), name, &table).ok());
    ASSERT_TRUE(WriteStringToFile(env, table, name).ok());
  }

  auto discard = [&](const std::set<uint64_t>& protected_files, bool success) {
    SlotCopyTestPeer::WaitMainState state;
    std::atomic<bool> frozen{false};
    state.Enter(frozen);
    VersionEditLight edit;
    edit.new_files_.emplace_back(0, FileMetaData{});
    edit.new_files_.front().second.number = kFileNumber;
    std::set<uint64_t> pending{kFileNumber, 19};
    ASSERT_FALSE(state.FinishFlush(kFileNumber, 1, 0, edit, pending));
    port::Mutex mutex;
    MutexLock lock(&mutex);
    const auto status = state.DiscardUninstalledFlushes(
        *cache_, slots, protected_files, mutex, pending);
    EXPECT_EQ(status.ok(), success) << status.ToString();
    EXPECT_EQ(state.flushes.contains(kFileNumber), !success);
    EXPECT_EQ(pending.contains(kFileNumber), !success);
    EXPECT_TRUE(pending.contains(19));
    if (success) {
      ASSERT_TRUE(state
                      .DiscardUninstalledFlushes(
                          *cache_, slots, protected_files, mutex, pending)
                      .ok());
    }
  };

  // An installed or pinned file, or a missing grant on even the last slot,
  // must stop cleanup before the first unlink.
  discard({kFileNumber}, false);
  second.owns_blocks = false;
  discard({}, false);
  second.owns_blocks = true;
  primary.fail_remove = true;
  discard({}, false);
  primary.fail_remove = false;
  for (auto* env : {&primary, &first, &second}) {
    EXPECT_TRUE(env->FileExists(name).ok());
    EXPECT_TRUE(env->returned.empty());
  }

  discard({}, true);
  for (auto* env : {&primary, &first, &second}) {
    EXPECT_TRUE(env->FileExists(name).IsNotFound());
    EXPECT_EQ(env->returned.size(), 829u);
    for (size_t i = 0; i < env->returned.size(); ++i) {
      EXPECT_EQ(env->returned[i], 1000 * env->slot + (env->slot ? i : 2 * i));
    }
  }
}

TEST(ReplicaSlotOwner, DeadFlushDropsOnlyTheDrainedBootRegistration) {
  ReplicaSlotOwnerTestPeer::CheckPendingFlushWriters();
}

TEST_F(ReplicaManifestRecoveryTest,
       DeadFlushChecksEveryIndexBeforeUnlinkAndPreservesReuse) {
  std::unique_ptr<Env> a(NewMemEnv(Env::Posix())), b(NewMemEnv(Env::Posix()));
  ManifestEnv first(a.get()), second(b.get());
  first.block_count = second.block_count = kPoolBlockCount;
  std::map<int, Env*> slots{{0, &first}, {1, &second}, {2, &env_}};
  const auto name = TableFileName(dbname_, kFileNumber);
  const auto live = TableFileName(dbname_, kFileNumber + 1);
  SlotCopyTestPeer::Grants grants;
  std::map<int, std::set<uint64_t>> protected_blocks;
  for (const auto& [slot, env] : slots) {
    WriteIndexFile(IndexValue(4 + slot));
    std::string table;
    ASSERT_TRUE(ReadFileToString(mem_.get(), name, &table).ok());
    ASSERT_TRUE(WriteStringToFile(env, table, name).ok());
    WriteIndexFile(IndexValue(2), kFileNumber + 1);
    ASSERT_TRUE(ReadFileToString(mem_.get(), live, &table).ok());
    ASSERT_TRUE(WriteStringToFile(env, table, live).ok());
    grants[slot] = {11, {0, static_cast<uint64_t>(4 + slot)}};
    protected_blocks[slot] = {0, 2};
  }
  const auto settle = [&](bool takeover, bool current = true) {
    return SlotCopyTestPeer::Settle(
        *cache_, slots, {{kFileNumber, kFileNumber + 2}}, {kFileNumber + 1},
        protected_blocks, grants, takeover, [current] { return current; });
  };
  WriteIndexFile(IndexValue(kPoolBlockCount));
  EXPECT_TRUE(settle(false).IsCorruption());
  for (auto [slot, env] : slots) ASSERT_TRUE(env->FileExists(name).ok());
  WriteIndexFile(IndexValue(6));
  EXPECT_TRUE(settle(false, false).IsAborted());
  for (auto [slot, env] : slots) ASSERT_TRUE(env->FileExists(name).ok());
  ASSERT_TRUE(settle(false).ok());
  for (auto [slot, env] : slots) {
    EXPECT_TRUE(env->FileExists(name).IsNotFound());
    EXPECT_TRUE(env->FileExists(live).ok());
    EXPECT_EQ(grants.at(slot).second,
              (std::vector<uint64_t>{uint64_t(4 + slot)}));
  }
  const auto orphan = TableFileName(dbname_, kFileNumber + 2);
  WriteIndexFile(IndexValue(7), kFileNumber + 2);
  ASSERT_TRUE(settle(true).ok());
  EXPECT_TRUE(env_.FileExists(orphan).ok());
  grants[2].second.push_back(7);
  ASSERT_TRUE(settle(true).ok());
  EXPECT_TRUE(env_.FileExists(orphan).IsNotFound());
}

TEST_F(ReplicaManifestRecoveryTest, RevokedLeaseDropsOnlyAbandonedSst) {
  ASSERT_TRUE(WriteStringToFile(mem_.get(), "", "/lease-ledger").ok());
  CompactionLedger ledger(mem_.get(), "/lease-ledger");
  FileNumberIssuer issuer(kFileNumber);
  CompactionReservationTable reservations(BytewiseComparator());
  CompactionAuthority authority(&reservations, &ledger, &issuer);
  ASSERT_TRUE(authority.OpenLedgerForAppend().ok());
  const ProcessIdentity dead{5, 21};
  FileNumberRange lease;
  ASSERT_TRUE(authority.LeaseFileNumbers(1, 1, dead, &lease).ok());
  std::set<uint64_t> pending;
  InsertFileNumbersIntoPending(&pending, lease);
  const uint64_t abandoned = kFileNumber + 1;
  WriteIndexFile(IndexValue(5), abandoned);
  // BlobFS metadata uses a basename, while TableCache opens the full path.
  std::string contents;
  ASSERT_TRUE(
      ReadFileToString(mem_.get(), TableFileName(dbname_, abandoned), &contents)
          .ok());
  ASSERT_TRUE(WriteStringToFile(mem_.get(), contents,
                                TableFileNameEasy(dbname_, abandoned))
                  .ok());
  WriteIndexFile(IndexValue(2));
  WriteManifestWithFile();
  ASSERT_TRUE(versions_->Recover(&save_manifest_).ok());
  pending.erase(kFileNumber);
  std::set<uint64_t> live;
  VersionSet::AddLiveFilesFromVersion(versions_->current(), &live);
  SlotCopyTestPeer::Sweep sweep;
  sweep.MarkComplete(2);
  ASSERT_FALSE(sweep.Needed(2));
  std::map<int, std::set<uint64_t>> blocks;
  auto collect = [&] {
    blocks.clear();
    return SlotCopyTestPeer::PendingBlocks(mem_.get(), cache_.get(), dbname_, 2,
                                           kPoolBlockCount, pending, live,
                                           &blocks);
  };
  ASSERT_TRUE(collect().ok());
  EXPECT_EQ((std::set<uint64_t>{0, 5}), blocks[2]);

  authority.FenceOwner(dead.physical_node_id);
  const auto leases = authority.FileNumberLeasesFor(dead);
  authority.RevokeLeasesForProcess(dead);
  for (const auto& range : leases) EraseFileNumbersFromPending(&pending, range);
  ASSERT_TRUE(collect().ok());
  EXPECT_TRUE(blocks.empty());
  SlotCopyTestPeer::CheckBlocks(*versions_, &env_, cache_.get(), {0, 2});
  sweep = {};
  EXPECT_TRUE(sweep.Needed(2));
  live.insert(pending.begin(), pending.end());
  EXPECT_FALSE(
      SlotCopyTestPeer::IsPinned(kTableFile, abandoned, -1, live, 0, 0, 0, {}));
  EXPECT_TRUE(SlotCopyTestPeer::IsPinned(kTableFile, kFileNumber, -1, live, 0,
                                         0, 0, {}));
}

TEST_F(ReplicaManifestRecoveryTest,
       TakeoverReleasesOnlyAfterLastSurvivorUnpins) {
  WriteIndexFile(IndexValue(2));
  FileSetAndMeta before;
  before.fileset.resize(config::kNumLevels);
  FileMetaData file;
  file.number = kFileNumber;
  file.file_size = table_size_;
  file.smallest = file.largest = key_;
  before.fileset[1].push_back(file);
  versions_->InstallFailoverFileset(before);
  auto* old = versions_->current();
  old->Ref();

  FileSetAndMeta recovered;
  recovered.fileset.resize(config::kNumLevels);
  recovered.authority_epoch = 2;
  recovered.latest_edit_id = 17;
  VersionEditStream stream;
  ASSERT_TRUE(stream.InstallComputeSnapshot(*versions_, recovered).ok());

  using Pins = SlotCopyTestPeer::TakeoverPins;
  Pins pins;
  std::vector<CollectProtectedBlocksReply> replies(2);
  Pins::Collect(*versions_, {}, &replies[0]);
  replies[1] = replies[0];
  pins.Update(replies, true);
  EXPECT_TRUE(SlotCopyTestPeer::KeepsTable(pins, kFileNumber));
  SlotCopyTestPeer::CheckBlocks(*versions_, &env_, cache_.get(), {0, 2});

  old->Unref();
  Pins::Collect(*versions_, {}, &replies[0]);
  pins.Update(replies, false);
  EXPECT_TRUE(SlotCopyTestPeer::KeepsTable(pins, kFileNumber));
  replies[1].Clear();
  pins.Update(replies, false);
  EXPECT_FALSE(SlotCopyTestPeer::KeepsTable(pins, kFileNumber));
  ASSERT_TRUE(mem_->FileExists(TableFileName(dbname_, kFileNumber)).ok());
  SlotCopyTestPeer::CheckBlocks(*versions_, &env_, cache_.get(), {});
}

TEST_F(ReplicaManifestRecoveryTest, ReplayBeforeLiveSyncRetainsCompletion) {
  WriteIndexFile(IndexValue(2));
  WriteManifestWithFile();
  options_.type = kClient;
  ReplicaSlotOwnerTestPeer::ReplayBeforeLiveSync(
      std::make_unique<ManifestEnv>(mem_.get()), options_);
}

TEST_F(ReplicaManifestRecoveryTest, CopyPublicationIdsRestartWithStreamEpoch) {
  WriteIndexFile(IndexValue(2));
  WriteManifestWithFile();
  options_.type = kClient;
  ReplicaSlotOwnerTestPeer::ReuseCopyEditId(
      std::make_unique<ManifestEnv>(mem_.get()), options_);
}

TEST_F(ReplicaManifestRecoveryTest,
       StoragePromotionSupersedesInvalidatedComputeEdits) {
  options_.type = kClient;
  VersionEditOutbox outbox;
  outbox.StartNewEpoch(20, 58);
  auto file = [](uint64_t number) {
    FileMetaData f;
    f.number = number;
    f.file_size = 100;
    f.smallest = f.largest = InternalKey(std::to_string(number), 1, kTypeValue);
    return f;
  };
  VersionEditLight old;
  for (uint64_t n = 101; n <= 111; ++n) old.new_files_.emplace_back(2, file(n));
  OrderedVersionEdit invalidated, cached;
  ASSERT_TRUE(outbox.Append(old, &invalidated).ok());
  ASSERT_TRUE(outbox.Append({}, &cached).ok());

  FileSetAndMeta snapshot;
  snapshot.fileset.resize(config::kNumLevels);
  for (uint64_t n = 201; n <= 228; ++n) snapshot.fileset[2].push_back(file(n));
  snapshot.authority_epoch = outbox.Epoch();
  snapshot.latest_edit_id = outbox.NextEditId() - 1;
  snapshot.copy_latest_edit_id = 7;

  // Post-promotion compaction only removes inputs from the promoted set.
  VersionEditLight compact;
  for (uint64_t n = 201; n <= 211; ++n) {
    compact.deleted_files_.emplace(2, n);
    compact.new_files_.emplace_back(2, file(n + 100));
  }
  OrderedVersionEdit next;
  ASSERT_TRUE(outbox.Append(compact, &next).ok());
  port::Mutex mu;
  for (bool install_stream : {false, true}) {
    CompactionReservationTable reservations(comparator_.user_comparator());
    auto follower = NewVersionSet();
    follower->is_replica_slot = false;
    follower->SetReservationTable(&reservations);
    VersionEditStream stream;
    stream.SetEpochAndWatermark(outbox.Epoch(), 58);
    FollowerEditProgress progress(58);
    progress.Start();
    ASSERT_EQ(stream.OnReceive(invalidated).action,
              VersionEditStream::Action::kEnqueue);
    stream.OnApplyFailed(invalidated.edit_id);
    ASSERT_EQ(stream.OnReceive(cached).action,
              VersionEditStream::Action::kCached);
    auto apply = [&](const OrderedVersionEdit& edit) {
      ASSERT_EQ(stream.BeforeApply(edit.edit_id),
                VersionEditStream::Gate::kApply);
      VersionEdit delta;
      delta.deleted_files_ = edit.payload.deleted_files_;
      delta.new_files_ = edit.payload.new_files_;
      MutexLock lock(&mu);
      ASSERT_TRUE(follower->LogAndApply(&delta, &mu).ok());
      std::vector<OrderedVersionEdit> drained;
      ASSERT_TRUE(stream.AfterApplied(edit.edit_id, &drained).ok());
      if (edit.edit_id == invalidated.edit_id) {
        ASSERT_EQ(drained.size(), 1u);
        ASSERT_EQ(drained.front().edit_id, cached.edit_id);
        ASSERT_TRUE(stream.AfterApplied(cached.edit_id, nullptr).ok());
      } else {
        EXPECT_TRUE(drained.empty());
      }
    };
    if (install_stream) {
      stream.InstallStorageSnapshot(*follower, snapshot);
      progress.Ack(snapshot.latest_edit_id, snapshot.latest_edit_id);
      EXPECT_FALSE(progress.Finish());  // late pre-freeze response
      EXPECT_EQ(progress.next_edit_id_to_send(), next.edit_id);
      EXPECT_EQ(stream.CachedCount(), 0u);
      EXPECT_EQ(stream.OnReceive(invalidated).action,
                VersionEditStream::Action::kDuplicate);
      EXPECT_EQ(stream.BeforeApply(invalidated.edit_id),
                VersionEditStream::Gate::kStale);
    } else {
      follower->InstallFailoverFileset(snapshot);
      ASSERT_TRUE(progress.Finish());
      progress.Ack(58, invalidated.edit_id);
      ASSERT_EQ(progress.next_edit_id_to_send(), invalidated.edit_id);
      ASSERT_EQ(stream.OnReceive(invalidated).action,
                VersionEditStream::Action::kEnqueue);
      apply(invalidated);
    }
    ASSERT_EQ(stream.OnReceive(next).action,
              VersionEditStream::Action::kEnqueue);
    apply(next);
    EXPECT_EQ(stream.AppliedWatermark(), next.edit_id);
    std::set<uint64_t> actual, expected;
    const auto result = follower->GetAllFilesMeta();
    for (const auto& f : result.fileset[2]) actual.insert(f.number);
    for (uint64_t n = 212; n <= 228; ++n) expected.insert(n);
    for (uint64_t n = 301; n <= 311; ++n) expected.insert(n);
    if (install_stream) {
      EXPECT_EQ(actual, expected);
    } else {
      EXPECT_EQ(actual.size(), 39u);
      EXPECT_TRUE(actual.contains(101));
    }
  }
}

TEST_F(ReplicaManifestRecoveryTest,
       TakeoverInstallsIndependentComputeAndCopyPrefixes) {
  WriteIndexFile(IndexValue(2));
  WriteManifestWithFile();
  options_.type = kClient;
  FileSetAndMeta snapshot;
  snapshot.fileset.resize(config::kNumLevels);
  snapshot.authority_epoch = 20;
  snapshot.latest_edit_id = 61;
  snapshot.copy_latest_edit_id = 27;
  auto& file = snapshot.fileset[1].emplace_back();
  file.number = kFileNumber;
  file.file_size = table_size_;
  file.smallest = file.largest = key_;
  VersionEditOutbox compute, copy;
  compute.StartNewEpoch(20, snapshot.latest_edit_id);
  copy.StartNewEpoch(20, snapshot.copy_latest_edit_id);
  VersionEditStream stream;
  stream.SetEpochAndWatermark(19, 58);
  OrderedVersionEdit stale;
  stale.epoch = 19;
  stale.edit_id = 62;
  stale.payload.remote_version = {1, 4, 1};
  ASSERT_EQ(stream.OnReceive(stale).action, VersionEditStream::Action::kCached);
  auto* old = versions_->current();
  old->Ref();
  old->remote_version = {1, 3, 1};
  versions_->SetLastSequence(81);
  auto invalid = snapshot;
  invalid.fileset.pop_back();
  EXPECT_FALSE(stream.InstallComputeSnapshot(*versions_, invalid).ok());
  EXPECT_EQ(stream.AppliedWatermark(), 58u);
  EXPECT_EQ(versions_->current(), old);
  ASSERT_TRUE(stream.InstallComputeSnapshot(*versions_, snapshot).ok());
  EXPECT_TRUE(old->remote_version.empty());
  old->Unref();
  EXPECT_EQ(versions_->LastSequence(), 81u);
  EXPECT_EQ(versions_->NumLevelFiles(1), 1);
  EXPECT_EQ(stream.AppliedWatermark(), 61u);
  EXPECT_EQ(stream.CachedCount(), 0u);
  EXPECT_EQ(stream.OnReceive(stale).accepted_id, 0u);
  OrderedVersionEdit next;
  ASSERT_TRUE(compute.Append({}, &next).ok());
  EXPECT_EQ(next.prev_edit_id, 61u);
  EXPECT_EQ(next.edit_id, 62u);
  EXPECT_EQ(stream.OnReceive(next).action, VersionEditStream::Action::kEnqueue);
  EXPECT_EQ(stream.AppliedWatermark(), 61u);
  auto env = std::make_unique<ManifestEnv>(mem_.get());
  env->simulate_crash = true;
  auto& fail_sync = env->fail_sync;
  ASSERT_NO_FATAL_FAILURE(ReplicaSlotOwnerTestPeer::ResyncManifest(
      std::move(env), options_, snapshot, fail_sync));
  ASSERT_NO_FATAL_FAILURE(ReplicaSlotOwnerTestPeer::InstallAndAdvance(
      std::make_unique<ManifestEnv>(mem_.get()), options_, snapshot, copy));
  versions_ = NewVersionSet();
  ASSERT_TRUE(versions_->Recover(&save_manifest_).ok());
  EXPECT_EQ(versions_->ReplicaOutboxEpoch(), 20u);
  EXPECT_EQ(versions_->ReplicaWatermark(), 28u);
  EXPECT_EQ(versions_->NumLevelFiles(1), 0);
  EXPECT_EQ(versions_->NumLevelFiles(2), 1);
}

class ManifestCutpointTest : public ReplicaManifestRecoveryTest {
 protected:
  using Staged = DBImpl::StagedDurableEdit;

  void Reopen() {
    versions_ = NewVersionSet();
    versions_->type = kMain;
    versions_->is_replica_slot = false;
    versions_->SetReservationTable(&reservations_);
    ASSERT_TRUE(versions_->Recover(&save_manifest_).ok());
    ASSERT_TRUE(save_manifest_);
  }

  Status Apply(VersionEdit& edit, bool sync) {
    MutexLock lock(&mu_);
    did_sync_ = true;
    return versions_->LogAndApply(&edit, &mu_, sync, nullptr, &did_sync_);
  }

  void SetUp() override {
    ReplicaManifestRecoveryTest::SetUp();
    env_.simulate_crash = true;
    ASSERT_NO_FATAL_FAILURE(
        InitializeReplicaManifest(&env_, dbname_, options_.comparator));
    ASSERT_NO_FATAL_FAILURE(Reopen());
    VersionEdit first;
    first.manifest_edit_id_ = 1;
    first.owner_max_installed_sequences_[7] = 55;
    // Creation must sync even when the first install requested batching.
    ASSERT_TRUE(Apply(first, false).ok());
    ASSERT_TRUE(did_sync_);
    ASSERT_EQ(1, env_.syncs);
    outbox_.StartNewEpoch(9, 1);
  }

  VersionEdit FlushEdit() {
    VersionEdit edit;
    edit.manifest_edit_id_ = 2;
    edit.AddFile(0, kFileNumber, table_size_, key_, key_);
    versions_->StampL0File(&edit.new_files_.back().second);
    return edit;
  }

  VersionEdit AddFileEdit() {
    auto edit = FlushEdit();
    edit.installed_compaction_attempts_.emplace(73, 1);
    edit.SetGcVersionBoundary({6, 0, 9});
    return edit;
  }

  Status Publish(VersionEdit& edit) {
    LazyAppendLogArg arg{.edit = &edit};
    VersionEditLight payload{edit.deleted_files_, edit.new_files_};
    return DBImpl::StagedDurableEdit::Publish(
        {{&arg, versions_->current(), std::move(payload), {}, {}, 0}},
        *versions_, outbox_, obsolete_);
  }

  void ExpectPriorPrefix(VersionEdit& edit) {
    EXPECT_EQ(0, versions_->NumLevelFiles(0));
    EXPECT_EQ(1u, versions_->DurableEditId());
    EXPECT_TRUE(versions_->InstalledCompactionAttempts().empty());
    EXPECT_FALSE(versions_->GetGcVersionBoundary());
    EXPECT_TRUE(versions_->SourceTableCompletions().empty());
    EXPECT_EQ(55u, versions_->OwnerMaxInstalledSequences().at(7));
    const auto exported = versions_->GetAllFilesMeta();
    EXPECT_EQ(1u, exported.latest_edit_id);
    EXPECT_TRUE(exported.fileset[0].empty());
    EXPECT_EQ(0u, exported.gc_meta.vt_seq);
    EXPECT_FALSE(Publish(edit).ok());
    EXPECT_EQ(2u, outbox_.NextEditId());
    EXPECT_TRUE(obsolete_.empty());
  }

  CompactionReservationTable reservations_{BytewiseComparator()};
  VersionEditOutbox outbox_;
  std::deque<DBImpl::PendingObsoleteEdit> obsolete_;
  port::Mutex mu_;
  bool did_sync_ = false;
};

TEST_F(ReplicaManifestRecoveryTest, TakeoverRequiresCurrentAndManifest) {
  EXPECT_TRUE(env_.FileExists(CurrentFileName(dbname_)).IsNotFound());
  versions_->type = kMain;
  versions_->is_replica_slot = false;
  EXPECT_TRUE(versions_->Recover(&save_manifest_, true).IsIOError());
  ASSERT_TRUE(
      WriteStringToFile(&env_, "MANIFEST-000005\n", CurrentFileName(dbname_))
          .ok());
  EXPECT_TRUE(versions_->Recover(&save_manifest_, true).IsIOError());
  ASSERT_TRUE(
      WriteStringToFile(&env_, "000031.log\n", CurrentFileName(dbname_)).ok());
  EXPECT_TRUE(versions_->Recover(&save_manifest_, true).IsCorruption());
  EXPECT_TRUE(env_.block_reports.empty());
}

TEST_F(ManifestCutpointTest, ClosePersistsFollowerSequenceAfterLastFlush) {
  versions_->SetLastSequence(384741);
  VersionEdit flush;
  flush.owner_max_installed_sequences_[7] = 400000;
  ASSERT_TRUE(Apply(flush, true).ok());

  VersionEdit close;
  versions_->PrepareCloseEdit(400000, &close);
  ASSERT_TRUE(Apply(close, true).ok());
  EXPECT_TRUE(did_sync_);
  ASSERT_NO_FATAL_FAILURE(Reopen());
  EXPECT_EQ(400000u, versions_->OwnerMaxInstalledSequences().at(7));
  EXPECT_EQ(400000u, versions_->LastSequence());
}

TEST(ReplicaHaRecovery, StandbySettlesSubworkWithoutLocalLedger) {
  SlotCopyTestPeer::CheckStandbySettlement();
}

TEST_F(ManifestCutpointTest, TakeoverPreservesLiveOutputAfterAttemptPruning) {
  WriteIndexFile(IndexValue(2));
  auto edit = AddFileEdit();
  ASSERT_TRUE(Apply(edit, true).ok());
  VersionEdit prune;
  prune.manifest_edit_id_ = 3;
  prune.pruned_compaction_attempts_.emplace(73, 1);
  ASSERT_TRUE(Apply(prune, true).ok());
  ASSERT_NO_FATAL_FAILURE(Reopen());
  ASSERT_EQ(1, versions_->NumLevelFiles(0));
  ASSERT_TRUE(versions_->InstalledCompactionAttempts().empty());
  SlotCopyTestPeer::SettleTakeoverReceipts(
      versions_->InstalledCompactionAttempts());
}

TEST_F(ManifestCutpointTest,
       TakeoverRecoversDurablePrefixWithoutBlockResetOrWal) {
  WriteIndexFile(IndexValue(2));
  auto edit = AddFileEdit();
  edit.SetSourceTableCompletion({.key = {7, 42, 5},
                                 .output_file_number = kFileNumber,
                                 .replica_config_epoch = 8});
  ASSERT_TRUE(Apply(edit, true).ok());
  ASSERT_TRUE(
      WriteStringToFile(&env_, "unreadable WAL", LogFileName(dbname_, 99))
          .ok());
  env_.block_reports.clear();
  env_.opened.clear();
  versions_ = NewVersionSet();
  versions_->type = kMain;
  versions_->is_replica_slot = false;
  versions_->SetReservationTable(&reservations_);
  ASSERT_TRUE(versions_->Recover(&save_manifest_, true).ok());
  EXPECT_TRUE(env_.block_reports.empty());
  EXPECT_TRUE(env_.opened.empty());
  EXPECT_EQ(versions_->DurableEditId(), 2u);
  EXPECT_EQ(versions_->NumLevelFiles(0), 1);
  EXPECT_EQ(versions_->OwnerMaxInstalledSequences().at(7), 55u);
  EXPECT_TRUE(versions_->InstalledCompactionAttempts().contains({73, 1}));
  EXPECT_TRUE(versions_->GetGcVersionBoundary());
  EXPECT_TRUE(versions_->SourceTableCompletions().contains({7, 42, 5}));
  ASSERT_TRUE(versions_->ReserveTakeoverManifest(4097).ok());
  EXPECT_EQ(versions_->NextFileNumberForAuthority(), 4098u);
  VersionEdit wal;
  wal.SetLogNumber(4097 + 1);
  wal.SetClientLogNumber(0, 4012);
  versions_->MarkFileNumberUsed(4098);
  wal.manifest_edit_id_ = 3;
  ASSERT_TRUE(Apply(wal, true).ok());
  versions_ = NewVersionSet();
  versions_->type = kMain;
  versions_->is_replica_slot = false;
  versions_->SetReservationTable(&reservations_);
  ASSERT_TRUE(versions_->Recover(&save_manifest_, true).ok());
  ASSERT_NO_FATAL_FAILURE(Reopen());
  EXPECT_EQ(versions_->LogNumber(), 4098u);
  EXPECT_EQ(versions_->log_number_of_each_client_.at(0), 4012u);
  EXPECT_EQ(versions_->DurableEditId(), 3u);
  EXPECT_TRUE(versions_->SourceTableCompletions().contains({7, 42, 5}));
}

TEST_F(ManifestCutpointTest, RoundTripTrivialMoveRotationAndPrune) {
  WriteIndexFile(IndexValue(2));
  auto add = AddFileEdit();
  add.owner_max_installed_sequences_ = {{7, 42}, {9, 1ull << 40}};
  VersionEdit decoded;
  std::string bytes;
  add.EncodeTo(&bytes);
  ASSERT_TRUE(decoded.DecodeFrom(bytes).ok());
  EXPECT_EQ(add.manifest_edit_id_, decoded.manifest_edit_id_);
  EXPECT_EQ(add.installed_compaction_attempts_,
            decoded.installed_compaction_attempts_);
  EXPECT_EQ(add.owner_max_installed_sequences_,
            decoded.owner_max_installed_sequences_);
  decoded.Clear();
  EXPECT_TRUE(VersionSet::IsNoopEdit(decoded));
  ASSERT_TRUE(Apply(add, true).ok());
  const auto high = versions_->AllocateL0Order() + 1;
  VersionEdit move;
  move.manifest_edit_id_ = 3;
  move.RemoveFile(0, kFileNumber);
  move.AddFile(1, add.new_files_.front().second);
  move.installed_compaction_attempts_.emplace(74, 2);
  ASSERT_TRUE(Apply(move, true).ok());
  ASSERT_NO_FATAL_FAILURE(Reopen());
  VersionEdit rotate;
  rotate.manifest_edit_id_ = 4;
  rotate.SetClientLogNumber(3, 80);
  ASSERT_TRUE(Apply(rotate, true).ok());
  ASSERT_NO_FATAL_FAILURE(Reopen());
  EXPECT_EQ(4u, versions_->DurableEditId());
  EXPECT_EQ(1, versions_->NumLevelFiles(1));
  EXPECT_EQ(high, versions_->AllocateL0Order());
  EXPECT_EQ(55u, versions_->OwnerMaxInstalledSequences().at(7));
  EXPECT_EQ(1ull << 40, versions_->OwnerMaxInstalledSequences().at(9));
  EXPECT_EQ((std::set<VersionEdit::Attempt>{{73, 1}, {74, 2}}),
            versions_->InstalledCompactionAttempts());
  VersionEdit prune;
  prune.manifest_edit_id_ = 5;
  prune.pruned_compaction_attempts_.emplace(73, 1);
  ASSERT_TRUE(Apply(prune, true).ok());
  ASSERT_NO_FATAL_FAILURE(Reopen());
  EXPECT_EQ((std::set<VersionEdit::Attempt>{{74, 2}}),
            versions_->InstalledCompactionAttempts());
}

TEST_F(ManifestCutpointTest,
       MixedBatchInheritsWalAndPublishesBloomOnlyAfterSync) {
  WriteIndexFile(IndexValue(2));
  versions_->MarkFileNumberUsed(41);
  auto flush = FlushEdit();
  flush.SetLogNumber(41);
  const auto bloom = L0BloomHolder::FromKeys({"key"});
  ASSERT_NE(nullptr, bloom);
  flush.new_files_.front().second.bloom_for_L0 = bloom;
  auto* before = versions_->current();
  ASSERT_TRUE(Apply(flush, false).ok());
  ASSERT_FALSE(did_sync_);
  EXPECT_EQ(before, versions_->current());
  EXPECT_EQ(0u, versions_->LogNumber());
  EXPECT_EQ(41u, versions_->EffectiveLogNumber());
  EXPECT_EQ(nullptr, versions_->LookupL0Bloom(kFileNumber));
  VersionEdit compact;
  compact.manifest_edit_id_ = 3;
  compact.installed_compaction_attempts_.emplace(91, 1);
  ASSERT_TRUE(Apply(compact, true).ok());
  ASSERT_TRUE(did_sync_);
  EXPECT_EQ(2, env_.syncs);
  std::string actual, expected;
  compact.EncodeTo(&actual);
  compact.SetLogNumber(41);
  compact.EncodeTo(&expected);
  EXPECT_EQ(expected, actual);
  EXPECT_EQ(41u, versions_->LogNumber());
  EXPECT_EQ(1, versions_->NumLevelFiles(0));
  EXPECT_EQ(bloom, versions_->LookupL0Bloom(kFileNumber));
  ASSERT_NO_FATAL_FAILURE(Reopen());
  EXPECT_EQ(41u, versions_->LogNumber());
  EXPECT_EQ(1, versions_->NumLevelFiles(0));
  EXPECT_EQ(3u, versions_->DurableEditId());
}

TEST_F(ManifestCutpointTest, MixedBatchInstallsFollowerSequenceAndWalAtCover) {
  VersionEdit prior;
  prior.SetClientLogNumber(0, 11);
  ASSERT_TRUE(Apply(prior, true).ok());
  auto flush = FlushEdit();
  CompactMemTableCallbackArg cb{.pending_output = 1, .client_log_number = 22};
  LazyAppendLogArg arg{.edit = &flush,
                       .compact_mem_table_callback_arg = &cb,
                       .max_installed_sequence = 98};
  Staged first{.arg = &arg, .owner_id = 31, .owner = 1};
  OwnerSequenceHistory history;
  WalRetentionByOwner pins;
  ASSERT_TRUE(first.PrepareWal(*versions_, pins, 0).ok());
  flush.owner_max_installed_sequences_[31] = arg.max_installed_sequence;
  ASSERT_TRUE(
      Apply(flush, Staged::ShouldSync(arg, false, false, 1, 0, 0)).ok());
  ASSERT_FALSE(did_sync_);
  EXPECT_EQ(0u, history.TakeoverFloor(31, 0));
  EXPECT_EQ(11u, versions_->log_number_of_each_client_.at(0));
  EXPECT_EQ(22u, versions_->EffectiveClientLogNumber(0));
  first.version = versions_->LatestStagedVersion();
  first.version->Ref();
  auto release = gsl::finally([&] { first.version->Unref(); });
  VersionEdit compact;
  compact.manifest_edit_id_ = 3;
  compact.RemoveFile(0, kFileNumber);
  LazyAppendLogArg tail{.edit = &compact, .compaction_install = true};
  ASSERT_TRUE(
      Apply(compact, Staged::ShouldSync(tail, false, false, 0, 1,
                                        versions_->StagedManifestBytes()))
          .ok());
  ASSERT_TRUE(did_sync_);
  EXPECT_EQ(22u, versions_->log_number_of_each_client_.at(0));
  EXPECT_EQ(98u, versions_->OwnerMaxInstalledSequences().at(31));
  std::vector<std::pair<uint64_t, int64_t>> obsolete;
  const std::vector<Staged> batch{
      first, {.arg = &tail, .version = versions_->current()}};
  MutexLock lock(&mu_);
  ASSERT_TRUE(Staged::Publish(batch, *versions_, outbox_, obsolete_).ok());
  for (const auto& item : batch) {
    item.InstallWal(history, pins, [&](uint64_t number, int64_t client) {
      obsolete.emplace_back(number, client);
    });
  }
  EXPECT_EQ(98u, history.TakeoverFloor(31, 0));
  EXPECT_EQ((std::vector<std::pair<uint64_t, int64_t>>{{22, 0}, {11, 0}}),
            obsolete);
}

TEST(ReplicaHaRecovery, ManifestBatchSyncBoundaries) {
  using Staged = DBImpl::StagedDurableEdit;
  LazyAppendLogArg arg{.compaction_install = true};
  EXPECT_FALSE(Staged::ShouldSync(arg, false, false, 1, 14, 65535));
  EXPECT_TRUE(Staged::ShouldSync(arg, false, false, 1, 15, 65535));
  EXPECT_TRUE(Staged::ShouldSync(arg, false, false, 1, 14, 65536));
  EXPECT_TRUE(Staged::ShouldSync(arg, true, false, 1, 0, 0));
  EXPECT_TRUE(Staged::ShouldSync(arg, false, true, 1, 0, 0));
  EXPECT_TRUE(Staged::ShouldSync({.compute_recovery_install = true}, false,
                                 false, 1, 0, 0));
  EXPECT_TRUE(Staged::ShouldSync({.recovery_flush = SourceTableFlush{}}, false,
                                 false, 1, 0, 0));
}

TEST_F(ManifestCutpointTest,
       SealedFlushRequiresSuccessfulSyncBeforePinRelease) {
  versions_->MarkFileNumberUsed(70);
  OwnerSequenceHistory history;
  WalRetentionByOwner pins;
  for (bool fail : {false, true}) {
    const uint64_t epoch = fail ? 10 : 9;
    ASSERT_TRUE(PinWalRetention(pins, {{7, epoch}}, 4, 5).ok());
    VersionEdit edit;
    edit.manifest_edit_id_ = versions_->DurableEditId() + 1;
    CompactMemTableCallbackArg cb{.should_handle = true,
                                  .sealed_for_shard_epoch = epoch,
                                  .successor_first_wal = 60 + epoch,
                                  .flush_epoch = 4};
    LazyAppendLogArg arg{.edit = &edit, .compact_mem_table_callback_arg = &cb};
    Staged item{.arg = &arg, .owner_id = 7};
    ASSERT_TRUE(item.PrepareWal(*versions_, pins, 5).ok());
    const bool sync = Staged::ShouldSync(arg, false, false, 1, 0, 0);
    ASSERT_TRUE(sync);
    env_.fail_sync = fail;
    const Status status = Apply(edit, sync);
    EXPECT_TRUE(pins.contains(7));
    EXPECT_EQ(fail, status.IsIOError());
    EXPECT_EQ(!fail, did_sync_);
    if (status.ok()) {
      item.version = versions_->LatestStagedVersion();
      item.installed_main_wal = versions_->EffectiveLogNumber();
      ASSERT_TRUE(Staged::Publish({item}, *versions_, outbox_, obsolete_).ok());
      EXPECT_TRUE(item.InstallWal(history, pins, [](uint64_t, int64_t) {}));
    }
    EXPECT_EQ(fail, pins.contains(7));
    EXPECT_EQ(69u, versions_->LogNumber());
  }
}

TEST_F(ManifestCutpointTest, StagedAckMergesWithDirtySlotAndHolderProgress) {
  using Slot = SlotAddL0ObligationState;
  const SourceTableKey key{7, 44, 5};
  SourceTableCompletion completion{
      .key = key,
      .output_file_number = 11,
      .replica_config_epoch = 8,
      .slot_obligations = {{1, Slot::kPending}, {2, Slot::kPending}},
      .required_holders = {{8, 31}}};
  VersionEdit prior;
  prior.SetSourceTableCompletion(completion);
  ASSERT_TRUE(Apply(prior, true).ok());
  VersionEdit flush;
  flush.manifest_edit_id_ = 2;
  versions_->AcknowledgeSourceTables({7, 44}, 5, &flush);
  flush.SetSourceTableCompletion(
      {.key = {9, 45, 6}, .replica_config_epoch = 8});
  ASSERT_TRUE(Apply(flush, false).ok());
  EXPECT_FALSE(versions_->SourceTableCompletions().at(key).source_acked);
  EXPECT_FALSE(versions_->SettleSourceTableSlot(key, 1, Slot::kDurable));
  EXPECT_TRUE(versions_->SettleSourceTableSlot(key, 2, Slot::kSuperseded));
  versions_->RecordSourceTableHolderRetirement(key, {8, 31});
  VersionEdit compact;
  compact.manifest_edit_id_ = 3;
  compact.installed_compaction_attempts_.emplace(80, 1);
  compact.SetSourceTableCompletion(completion);
  versions_->AcknowledgeSourceTables({9, 45}, 6, &compact);
  ASSERT_TRUE(Apply(compact, true).ok());
  auto check = [&](const auto& entries) {
    const auto& merged = entries.at(key);
    EXPECT_TRUE(merged.source_acked);
    EXPECT_EQ(Slot::kDurable, merged.slot_obligations.at(1));
    EXPECT_EQ(Slot::kSuperseded, merged.slot_obligations.at(2));
    EXPECT_TRUE(merged.required_holders.contains({8, 31}));
    EXPECT_TRUE(merged.retired_holders.contains({8, 31}));
    EXPECT_TRUE(entries.at({9, 45, 6}).source_acked);
  };
  check(compact.SourceTableCompletions());
  check(versions_->SourceTableCompletions());
  ASSERT_NO_FATAL_FAILURE(Reopen());
  check(versions_->SourceTableCompletions());
}

TEST_F(ManifestCutpointTest, MixedBatchPinsWholePrefixBeforeAddL0Unlock) {
  outbox_.StartNewEpoch(10, 100);
  auto flush = FlushEdit();
  flush.manifest_edit_id_ = 101;
  flush.SetGcVersionBoundary({6, 0, 9});
  CompactMemTableCallbackArg cb;
  LazyAppendLogArg arg{.edit = &flush, .compact_mem_table_callback_arg = &cb};
  ASSERT_TRUE(Apply(flush, false).ok());
  Version* first = versions_->LatestStagedVersion();
  first->Ref();
  auto release = gsl::finally([&] { first->Unref(); });
  VersionEdit compact;
  compact.manifest_edit_id_ = 102;
  compact.RemoveFile(0, kFileNumber);
  compact.SetGcVersionBoundary({7, 6, 10});
  LazyAppendLogArg tail{.edit = &compact, .compaction_install = true};
  ASSERT_TRUE(Apply(compact, true).ok());
  Version* last = versions_->LatestStagedVersion();
  ASSERT_NE(first, last);
  ASSERT_EQ(1, first->NumFiles(0));
  ASSERT_EQ(0, last->NumFiles(0));
  const std::vector<Staged> batch{
      {&arg, first, {flush.deleted_files_, flush.new_files_}, {{1, 31}}, {}, 0},
      {&tail, last, {compact.deleted_files_, compact.new_files_}, {}, {}, 0}};
  RpcObjectRegistry registry(10);
  std::map<uint64_t, RpcObjectHandle> pins;
  uint64_t completed = 100, broadcast = 100;
  bool propagated = false, delivered = false;
  MutexLock lock(&mu_);
  ASSERT_TRUE(Staged::Publish(batch, *versions_, outbox_, obsolete_).ok());
  Staged::FinishPublishedLocked(
      &mu_, batch, completed, broadcast,
      [&](const Staged& item) {
        item.version->Ref();
        pins[item.arg->edit->manifest_edit_id_] =
            registry.Register(item.version, RpcObjectKind::kVersion);
      },
      [](const Staged&) {}, [&] { propagated = true; },
      [&](const Staged& item) EXCLUSIVE_LOCKS_REQUIRED(mu_) {
        mu_.Unlock();
        {
          MutexLock recover(&mu_);
          delivered = true;
          const auto snapshot = versions_->GetAllFilesMeta();
          EXPECT_TRUE(propagated);
          EXPECT_EQ(101u, item.arg->edit->manifest_edit_id_);
          EXPECT_EQ(102u, completed);
          EXPECT_EQ(completed, broadcast);
          EXPECT_EQ(completed, snapshot.latest_edit_id);
          EXPECT_TRUE(snapshot.fileset[0].empty());
          EXPECT_EQ(7u, snapshot.gc_meta.vt_seq);
          EXPECT_EQ(last, versions_->DurableVersion());
          EXPECT_EQ(103u, outbox_.NextEditId());
          EXPECT_EQ(first, registry.Lookup(pins[101], RpcObjectKind::kVersion));
          EXPECT_EQ(last, registry.Lookup(pins[102], RpcObjectKind::kVersion));
          EXPECT_EQ(
              6u, versions_->MinLiveVersionGcSeqLocked(1, options_.which_copy));
        }
        mu_.Lock();
      });
  EXPECT_TRUE(delivered);
  for (void* v : registry.TakeAll(RpcObjectKind::kVersion))
    static_cast<Version*>(v)->Unref();
}

TEST_F(ManifestCutpointTest, FailedSyncRollsBackWholeBatch) {
  auto add = AddFileEdit();
  SourceTableCompletion completion;
  completion.key = {7, 44, 5};
  add.SetSourceTableCompletion(completion);
  add.owner_max_installed_sequences_[7] = 88;
  ASSERT_TRUE(Apply(add, false).ok());
  EXPECT_FALSE(did_sync_);
  EXPECT_EQ(1, versions_->LatestStagedVersion()->NumFiles(0));
  EXPECT_GT(versions_->StagedManifestBytes(), 0u);
  ExpectPriorPrefix(add);
  env_.fail_sync = true;
  VersionEdit tail;
  tail.manifest_edit_id_ = 3;
  tail.installed_compaction_attempts_.emplace(74, 2);
  EXPECT_TRUE(Apply(tail, true).IsIOError());
  EXPECT_FALSE(did_sync_);
  EXPECT_EQ(versions_->current(), versions_->LatestStagedVersion());
  EXPECT_EQ(0u, versions_->StagedManifestBytes());
  ExpectPriorPrefix(add);
  ASSERT_NO_FATAL_FAILURE(Reopen());
  ExpectPriorPrefix(add);
}

TEST_F(ManifestCutpointTest, InstallFailoverFilesetRollsBackUncommittedBatch) {
  auto add = AddFileEdit();
  SourceTableCompletion completion;
  completion.key = {7, 44, 5};
  add.SetSourceTableCompletion(completion);
  add.owner_max_installed_sequences_[7] = 88;
  ASSERT_TRUE(Apply(add, false).ok());
  EXPECT_FALSE(did_sync_);
  EXPECT_EQ(1, versions_->LatestStagedVersion()->NumFiles(0));
  ExpectPriorPrefix(add);

  FileSetAndMeta promoted;
  promoted.fileset.resize(config::kNumLevels);
  promoted.last_sequence = 77;
  promoted.gc_meta = {1, 1, 9};
  versions_->InstallFailoverFileset(promoted);
  versions_->LeakDescriptorHandles();
  EXPECT_EQ(versions_->current(), versions_->LatestStagedVersion());
  EXPECT_EQ(0u, versions_->StagedManifestBytes());
  auto promoted_versions = std::move(versions_);
  ASSERT_NO_FATAL_FAILURE(Reopen());
  ExpectPriorPrefix(add);
  versions_ = std::move(promoted_versions);

  EXPECT_EQ(1u, versions_->DurableEditId());
  EXPECT_EQ(0, versions_->NumLevelFiles(0));
  EXPECT_EQ(77u, versions_->LastSequence());
  EXPECT_FALSE(versions_->InstalledCompactionAttempts().contains({73, 1}));
  EXPECT_FALSE(versions_->SourceTableCompletions().contains({7, 44, 5}));
  EXPECT_EQ(55u, versions_->OwnerMaxInstalledSequences().at(7));

  WriteIndexFile(IndexValue(2), kFileNumber + 10);
  VersionEdit harvest;
  FileMetaData harvested;
  harvested.number = kFileNumber + 10;
  harvested.file_size = table_size_;
  harvested.smallest = InternalKey("a", 77, kTypeValue);
  harvested.largest = InternalKey("z", 77, kTypeValue);
  versions_->StampL0File(&harvested);
  harvest.AddFile(0, harvested);
  ASSERT_TRUE(Apply(harvest, true).ok());
  EXPECT_TRUE(did_sync_);
  EXPECT_EQ(1u, harvest.manifest_edit_id_);
  EXPECT_EQ(1u, versions_->DurableEditId());
  EXPECT_EQ(1, versions_->NumLevelFiles(0));

  ASSERT_NO_FATAL_FAILURE(Reopen());
  EXPECT_EQ(1u, versions_->DurableEditId());
  ASSERT_EQ(1, versions_->NumLevelFiles(0));
  EXPECT_EQ(kFileNumber + 10, versions_->current()->files_[0].front()->number);
  EXPECT_FALSE(versions_->InstalledCompactionAttempts().contains({73, 1}));
  EXPECT_FALSE(versions_->SourceTableCompletions().contains({7, 44, 5}));
  EXPECT_EQ(55u, versions_->OwnerMaxInstalledSequences().at(7));
}

TEST_F(ManifestCutpointTest, SyncedBeforeBroadcastRecoversExactPrefix) {
  WriteIndexFile(IndexValue(2));
  auto add = AddFileEdit();
  ASSERT_TRUE(Apply(add, false).ok());
  {
    MutexLock lock(&mu_);
    ASSERT_TRUE(versions_->SyncDescriptor(&mu_).ok());
  }
  EXPECT_EQ(2u, versions_->DurableEditId());
  EXPECT_EQ(1, versions_->NumLevelFiles(0));
  EXPECT_EQ(versions_->current(), versions_->LatestStagedVersion());
  EXPECT_EQ(0u, versions_->StagedManifestBytes());
  EXPECT_EQ(0u, outbox_.PendingCount());
  VersionEdit later;
  later.manifest_edit_id_ = 3;
  later.RemoveFile(0, kFileNumber);
  ASSERT_TRUE(Apply(later, false).ok());
  EXPECT_EQ(1, versions_->NumLevelFiles(0));
  EXPECT_EQ(0, versions_->LatestStagedVersion()->NumFiles(0));
  ASSERT_NO_FATAL_FAILURE(Reopen());
  const auto exported = versions_->GetAllFilesMeta();
  EXPECT_EQ(2u, exported.latest_edit_id);
  ASSERT_EQ(1u, exported.fileset[0].size());
  EXPECT_EQ(kFileNumber, exported.fileset[0].front().number);
  EXPECT_EQ(6u, exported.gc_meta.vt_seq);
  EXPECT_TRUE(versions_->InstalledCompactionAttempts().contains({73, 1}));
  outbox_.StartNewEpoch(10, exported.latest_edit_id);
  EXPECT_EQ(3u, outbox_.NextEditId());
}

TEST_F(ManifestCutpointTest, CurrentRenameFailureKeepsPriorManifest) {
  ASSERT_NO_FATAL_FAILURE(Reopen());
  auto add = AddFileEdit();
  env_.reject_current = true;
  EXPECT_TRUE(Apply(add, false).IsIOError());
  EXPECT_EQ(2, env_.syncs);
  EXPECT_FALSE(did_sync_);
  ExpectPriorPrefix(add);
  ASSERT_NO_FATAL_FAILURE(Reopen());
  ExpectPriorPrefix(add);
}

TEST_F(ManifestCutpointTest, NoopDoesNotSyncOrConsumeIdAndCompactionsBatch) {
  auto add = AddFileEdit();
  ASSERT_TRUE(Apply(add, false).ok());
  VersionEdit noop;
  ASSERT_TRUE(Apply(noop, true).ok());
  EXPECT_FALSE(did_sync_);
  EXPECT_EQ(0u, noop.manifest_edit_id_);
  EXPECT_EQ(1, env_.syncs);
  ExpectPriorPrefix(add);
  VersionEdit tail;
  tail.manifest_edit_id_ = 3;
  tail.RemoveFile(0, kFileNumber);
  tail.installed_compaction_attempts_.emplace(74, 2);
  ASSERT_TRUE(Apply(tail, true).ok());
  EXPECT_TRUE(did_sync_);
  EXPECT_EQ(2, env_.syncs);
  EXPECT_EQ(3u, versions_->DurableEditId());
  LazyAppendLogArg first{.edit = &add}, last{.edit = &tail};
  const std::vector<DBImpl::StagedDurableEdit> batch{
      {&first, nullptr, {add.deleted_files_, add.new_files_}, {}, {}, 0},
      {&last, nullptr, {tail.deleted_files_, tail.new_files_}, {}, {}, 0}};
  ASSERT_TRUE(
      DBImpl::StagedDurableEdit::Publish(batch, *versions_, outbox_, obsolete_)
          .ok());
  std::vector<OrderedVersionEdit> edits;
  ASSERT_TRUE(outbox_.GetEdits(2, 3, &edits).ok());
  ASSERT_EQ(2u, edits.size());
  EXPECT_EQ(2u, edits[0].edit_id);
  EXPECT_EQ(3u, edits[1].edit_id);
  ASSERT_EQ(2u, obsolete_.size());
  EXPECT_EQ(std::vector<uint64_t>{kFileNumber},
            obsolete_.back().deleted_file_numbers);
}

TEST_F(ReplicaManifestRecoveryTest,
       DeduplicatesCompletedSourceAfterL0Compaction) {
  WriteIndexFile(IndexValue(2));
  WriteIndexFile(IndexValue(2), kFileNumber + 1);
  VersionEdit flushed;
  FileMetaData level0;
  level0.number = kFileNumber;
  level0.file_size = table_size_;
  level0.smallest = key_;
  level0.largest = key_;
  flushed.AddFile(0, level0);
  SourceTableCompletion completion;
  completion.key = {4, 20, 8};
  completion.output_file_number = kFileNumber;
  completion.replica_config_epoch = 5;
  completion.required_holders = {{6, 31}};
  completion.slot_obligations = {{2, SlotAddL0ObligationState::kPending}};
  flushed.SetSourceTableCompletion(completion);
  ASSERT_NO_FATAL_FAILURE(InitializeReplicaManifest(
      &env_, dbname_, options_.comparator, std::move(flushed)));
  ASSERT_TRUE(versions_->Recover(&save_manifest_).ok());
  ASSERT_EQ(1, versions_->NumLevelFiles(0));
  versions_->SetSurvivingCompletionHolders({{4, 20}, {6, 31}});
  EXPECT_TRUE(versions_->SettleSourceTableSlot(
      completion.key, 2, SlotAddL0ObligationState::kDurable));
  versions_->RecordSourceTableHolderRetirement(completion.key, {6, 31});

  VersionEdit compacted;
  compacted.RemoveFile(0, kFileNumber);
  auto output = level0;
  output.number = kFileNumber + 1;
  compacted.AddFile(1, output);
  {
    port::Mutex mu;
    MutexLock lock(&mu);
    ASSERT_TRUE(versions_->LogAndApply(&compacted, &mu).ok());
  }
  std::set<uint64_t> live;
  VersionSet::AddLiveFilesFromVersion(versions_->current(), &live);
  ASSERT_EQ((std::set<uint64_t>{output.number}), live);
  ASSERT_TRUE(env_.RemoveFile(TableFileName(dbname_, kFileNumber)).ok());
  auto snapshot_without_output = [&] {
    versions_.reset();
    versions_ = NewVersionSet();
    ASSERT_TRUE(versions_->Recover(&save_manifest_).ok());
    ASSERT_TRUE(save_manifest_);
    versions_->SetSurvivingCompletionHolders({{4, 20}, {6, 31}});
    VersionEdit snapshot;
    snapshot.SetGcVersionBoundary({10, 9, 7});
    port::Mutex mu;
    MutexLock lock(&mu);
    ASSERT_TRUE(versions_->LogAndApply(&snapshot, &mu).ok());
  };
  ASSERT_NO_FATAL_FAILURE(snapshot_without_output());
  versions_.reset();
  versions_ = NewVersionSet();
  ASSERT_TRUE(versions_->Recover(&save_manifest_).ok());
  EXPECT_EQ(0, versions_->NumLevelFiles(0));
  versions_->PruneRetiredSourceTableCompletions();

  ReplicaMemHarvestMerger merger;
  const ReplicaMemHarvestMerger::GroupKey key{4, 5, 8, 20};
  const ReplicaMemHarvestMerger::GroupKey new_boot{4, 5, 8, 21};
  ASSERT_TRUE(merger.Ingest(key, 6, 2, Flight(1, "old"), 1, {3, 34}).ok());
  ASSERT_TRUE(merger.Ingest(new_boot, 6, 2, Flight(1, "new"), 1, {3, 35}).ok());
  EXPECT_EQ(1u, merger.ContiguousPrefixEnd(key));
  EXPECT_TRUE(merger.IsCompleted(key, versions_->SourceTableCompletions()));
  EXPECT_FALSE(
      merger.IsCompleted(new_boot, versions_->SourceTableCompletions()));
  const auto& retained = versions_->SourceTableCompletions().at(completion.key);
  EXPECT_FALSE(retained.source_acked);
  EXPECT_EQ(SlotAddL0ObligationState::kDurable,
            retained.slot_obligations.at(2));
  EXPECT_EQ(retained.required_holders, retained.retired_holders);

  VersionEdit ack;
  versions_->AcknowledgeSourceTables({4, 21}, 8, &ack);
  versions_->AcknowledgeSourceTables({4, 20}, 7, &ack);
  EXPECT_TRUE(ack.SourceTableCompletions().empty());
  versions_->AcknowledgeSourceTables({4, 20}, 8, &ack);
  ASSERT_TRUE(ack.SourceTableCompletions().at(completion.key).source_acked);
  versions_->SetSurvivingCompletionHolders({{4, 20}, {6, 31}});
  {
    port::Mutex mu;
    MutexLock lock(&mu);
    ASSERT_TRUE(versions_->LogAndApply(&ack, &mu).ok());
  }
  ASSERT_NO_FATAL_FAILURE(snapshot_without_output());
  versions_.reset();
  versions_ = NewVersionSet();
  ASSERT_TRUE(versions_->Recover(&save_manifest_).ok());
  EXPECT_FALSE(merger.IsCompleted(key, versions_->SourceTableCompletions()));
}

#ifdef REPLICA_MEM
TEST_F(ReplicaManifestRecoveryTest,
       LateRetirementSettlesRepairedHolderForFencedSource) {
  using State = SlotAddL0ObligationState;
  SourceTableCompletion completion;
  completion.key = {12, 52, 8};
  completion.required_holders = {{4, 63}, {8, 70}};
  completion.slot_obligations = {{1, State::kPending}, {2, State::kPending}};
  VersionEdit initial;
  initial.SetSourceTableCompletion(completion);
  ASSERT_NO_FATAL_FAILURE(InitializeReplicaManifest(
      &env_, dbname_, options_.comparator, std::move(initial)));
  ASSERT_TRUE(versions_->Recover(&save_manifest_).ok());
  ReplicaMemRecoveryTestPeer::CheckLateRetirement(*versions_);
}
#endif

TEST_F(ReplicaManifestRecoveryTest, CorruptManifestDoesNotPublishOrScan) {
  ASSERT_NO_FATAL_FAILURE(WriteManifestWithFile(true));
  Version* before = versions_->current();
  EXPECT_TRUE(versions_->Recover(&save_manifest_).IsCorruption());
  ExpectUnpublished(before);
  EXPECT_TRUE(env_.opened.empty());
  EXPECT_TRUE(env_.block_reports.empty());
}

TEST_F(ReplicaManifestRecoveryTest, MissingSstDoesNotPublishOrReport) {
  ASSERT_NO_FATAL_FAILURE(WriteManifestWithFile());
  Version* before = versions_->current();
  EXPECT_FALSE(versions_->Recover(&save_manifest_).ok());
  ExpectUnpublished(before);
  EXPECT_TRUE(env_.block_reports.empty());
}

TEST_F(ReplicaManifestRecoveryTest, TruncatedOffsetDoesNotPublishOrReport) {
  ASSERT_NO_FATAL_FAILURE(WriteManifestWithFile());
  ASSERT_NO_FATAL_FAILURE(WriteIndexFile("\x01\x80\x80"));
  Version* before = versions_->current();
  const Status status = versions_->Recover(&save_manifest_);
  EXPECT_TRUE(status.IsCorruption()) << status.ToString();
  EXPECT_NE(std::string::npos,
            status.ToString().find("invalid data block offset in SST index"))
      << status.ToString();
  ExpectUnpublished(before);
  EXPECT_TRUE(env_.block_reports.empty());

  std::vector<std::vector<FileMetaData>> fileset(1);
  fileset[0].resize(1);
  fileset[0][0].number = kFileNumber;
  std::vector<uint64_t> offsets;
  EXPECT_EQ(status.ToString(),
            versions_->CollectDataBlocksUsed(fileset, &offsets).ToString());
}

TEST_F(ReplicaManifestRecoveryTest, OutOfPoolOffsetDoesNotPublishOrReport) {
  ASSERT_NO_FATAL_FAILURE(WriteManifestWithFile());
  ASSERT_NO_FATAL_FAILURE(WriteIndexFile(IndexValue(kPoolBlockCount)));
  Version* before = versions_->current();
  const Status status = versions_->Recover(&save_manifest_);
  EXPECT_TRUE(status.IsCorruption()) << status.ToString();
  EXPECT_NE(std::string::npos,
            status.ToString().find("invalid data block offset in SST index"))
      << status.ToString();
  ExpectUnpublished(before);
  EXPECT_TRUE(env_.block_reports.empty());
  EXPECT_EQ(2, env_.block_count_slot);

  std::vector<std::vector<FileMetaData>> fileset(1);
  fileset[0].resize(1);
  fileset[0][0].number = kFileNumber;
  std::vector<uint64_t> offsets;
  EXPECT_EQ(status.ToString(),
            versions_->CollectDataBlocksUsed(fileset, &offsets).ToString());
}

TEST_F(ReplicaManifestRecoveryTest, AllocatorRejectionDoesNotPublish) {
  ASSERT_NO_FATAL_FAILURE(WriteManifestWithFile());
  ASSERT_NO_FATAL_FAILURE(WriteIndexFile(IndexValue(7)));
  env_.report_status = Status::IOError("allocator generation mismatch");
  Version* before = versions_->current();
  EXPECT_EQ(env_.report_status.ToString(),
            versions_->Recover(&save_manifest_).ToString());
  ExpectUnpublished(before);
  EXPECT_EQ(env_.block_reports, (std::vector<std::vector<uint64_t>>{{0, 7}}));
}

TEST_F(ReplicaManifestRecoveryTest,
       PublishesAfterValidationAndAllocatorReport) {
  ASSERT_NO_FATAL_FAILURE(WriteManifestWithFile());
  ASSERT_NO_FATAL_FAILURE(WriteIndexFile(IndexValue(7)));
  auto status = versions_->Recover(&save_manifest_);
  ASSERT_TRUE(status.ok()) << status.ToString();
  EXPECT_EQ(env_.block_reports, (std::vector<std::vector<uint64_t>>{{0, 7}}));
  EXPECT_EQ(2, env_.block_count_slot);
  ASSERT_EQ(1, versions_->NumLevelFiles(0));
  EXPECT_EQ(table_size_, versions_->current()->files_[0][0]->file_size);
  EXPECT_EQ(37u, versions_->LastSequence());
  EXPECT_EQ(31u, versions_->LogNumber());
  EXPECT_EQ(32u, versions_->NextFileNumberForAuthority());
  EXPECT_EQ(29u, versions_->log_number_of_each_client_.at(4));
  EXPECT_EQ(19u, versions_->ReplicaOutboxEpoch());
  EXPECT_EQ(23u, versions_->ReplicaWatermark());
  ASSERT_TRUE(versions_->GetGcVersionBoundary());
  EXPECT_EQ(105u, versions_->GetGcVersionBoundary()->gc_attempt_id);
  EXPECT_EQ(1u, versions_->SourceTableCompletions().size());
}

class ManifestTakeoverZk final : public VersionBlockGcZk {
 public:
  using Priority = spdk_env::ZkRequestPriority;
  using Op = spdk_env::ZkMultiOp;

  Status EnsureParentPaths(const std::vector<std::string>& paths) override {
    for (const auto& path : paths) nodes.try_emplace(path);
    return Status::OK();
  }

  Status CreateNode(const std::string& path, const std::string& data, Priority,
                    int32_t* version) override {
    if (!nodes.try_emplace(path, Node{data, 0}).second) {
      return spdk_env::ZkStatusFromRc(ZNODEEXISTS);
    }
    if (version) *version = 0;
    return Status::OK();
  }

  Status GetNode(const std::string& path, std::string* data,
                 int32_t* version) override {
    const auto node = nodes.find(path);
    if (node == nodes.end()) return spdk_env::ZkStatusFromRc(ZNONODE);
    *data = node->second.data;
    if (version) *version = node->second.version;
    return Status::OK();
  }

  Status SetNode(const std::string& path, const std::string& data,
                 int32_t version, Priority, int32_t* result) override {
    std::string previous;
    int32_t actual;
    Status status = GetNode(path, &previous, &actual);
    if (!status.ok()) return status;
    if (version >= 0 && actual != version)
      return spdk_env::ZkStatusFromRc(ZBADVERSION);
    nodes.at(path) = {data, actual + 1};
    if (result) *result = actual + 1;
    return Status::OK();
  }

  Status DeleteNode(const std::string& path, int32_t version,
                    Priority) override {
    std::string data;
    int32_t actual;
    Status status = GetNode(path, &data, &actual);
    if (!status.ok()) return status;
    if (version >= 0 && actual != version)
      return spdk_env::ZkStatusFromRc(ZBADVERSION);
    nodes.erase(path);
    return Status::OK();
  }

  Status GetChildren(const std::string& path,
                     std::vector<std::string>* children, Priority) override {
    if (!nodes.contains(path)) return spdk_env::ZkStatusFromRc(ZNONODE);
    children->clear();
    const auto prefix = path + "/";
    for (auto it = nodes.lower_bound(prefix);
         it != nodes.end() && it->first.starts_with(prefix); ++it) {
      const std::string name = it->first.substr(prefix.size());
      if (name.find('/') == std::string::npos) children->push_back(name);
    }
    return Status::OK();
  }

  Status Multi(const std::vector<Op>& ops, Priority priority,
               std::vector<int32_t>*) override {
    const auto previous = nodes;
    for (const auto& op : ops) {
      Status status;
      switch (op.type) {
        case Op::kCreate:
          status = CreateNode(op.path, op.data, priority, nullptr);
          break;
        case Op::kSet:
          status = SetNode(op.path, op.data, op.version, priority, nullptr);
          break;
        case Op::kDelete:
          status = DeleteNode(op.path, op.version, priority);
          break;
        case Op::kCheck: {
          std::string data;
          int32_t version;
          status = GetNode(op.path, &data, &version);
          if (status.ok() && version != op.version) {
            status = spdk_env::ZkStatusFromRc(ZBADVERSION);
          }
          break;
        }
      }
      if (!status.ok()) {
        nodes = previous;
        return status;
      }
    }
    return Status::OK();
  }

 private:
  struct Node {
    std::string data;
    int32_t version = 0;
  };
  std::map<std::string, Node> nodes;
};

}  // namespace

struct StagedAddL0TestPeer {
  static void CheckProtection(VersionSet& versions, ManifestTakeoverZk& zk) {
    using Work = DBImpl::StagedAddL0Obligation;
    auto gc = std::make_shared<VersionBlockGcSlot>(&zk, 1, 1, 0);
    ASSERT_TRUE(gc->InitializeLayout().ok());
    auto* version = versions.current();
    const int initial_refs = version->refs_;
    std::deque<Work> queue;

    EXPECT_FALSE(Work::Delivered(grpc::Status::CANCELLED, 0, 4));
    EXPECT_FALSE(Work::Delivered(grpc::Status::OK, 0, 4));
    EXPECT_FALSE(Work::Delivered(grpc::Status::OK, 3, 4));
    EXPECT_TRUE(Work::Delivered(grpc::Status::OK, 4, 4));
    for (uint64_t number : {30, 31}) {
      const auto hold =
          VersionBlockGcSlot::CopyHoldName(2, 9, "staged-addl0", number, 1);
      ASSERT_TRUE(gc->AcquireOpHoldAtCurrentFloor(hold).ok());
      FileMetaData file;
      file.number = number;
      Work work{.from_which_node = 2,
                .from_which_mem = number - 29,
                .config_epoch = 7,
                .stream_epoch = 9,
                .bound_copy_edit_id = 11,
                .pinned_version = version,
                .gc_holds = {{gc, {hold}}},
                .target_slot = 2};
      work.vel.new_files_.emplace_back(0, std::move(file));
      Work::Stage(&queue, std::move(work));
    }
    ASSERT_EQ(queue.size(), 2u);
    EXPECT_EQ(queue.front().from_which_mem, 1u);
    EXPECT_EQ(queue.back().from_which_mem, 2u);
    EXPECT_EQ(version->refs_, initial_refs + 2);

    std::vector<Work> released;
    OrderedVersionEdit covering;
    covering.edit_id = 12;
    covering.payload.deleted_files_.emplace(0, 30);
    for (auto& work : queue) work.BindCoveringEdit(covering);
    Work::TakeSuperseded(&queue, 11, &released);
    EXPECT_TRUE(released.empty());
    EXPECT_EQ(queue.size(), 2u);

    Work::TakeSuperseded(&queue, 12, &released);
    ASSERT_EQ(released.size(), 1u);
    ASSERT_EQ(queue.size(), 1u);
    EXPECT_EQ(released.front().from_which_mem, 1u);
    EXPECT_EQ(SlotAddL0ObligationState::kSuperseded,
              released.front().covering_copy_state);
    EXPECT_EQ(queue.front().from_which_mem, 2u);
    EXPECT_FALSE(queue.front().SupersededBy(20));

    auto release = [&](Work& work) {
      ASSERT_EQ(work.gc_holds.size(), 1u);
      auto& [slot, names] = work.gc_holds.front();
      ASSERT_EQ(names.size(), 1u);
      std::string value;
      const auto path = slot->RootPath() + "/op_holds/" + names.front();
      EXPECT_TRUE(zk.GetNode(path, &value, nullptr).ok());
      EXPECT_TRUE(slot->ReleaseOpHoldsBatch(names).ok());
      EXPECT_TRUE(zk.GetNode(path, &value, nullptr).IsNotFound());
      work.pinned_version->Unref();
    };
    release(released.front());
    EXPECT_EQ(version->refs_, initial_refs + 1);
    released.clear();
    OrderedVersionEdit copied;
    copied.edit_id = 13;
    copied.payload.new_files_ = queue.front().vel.new_files_;
    queue.front().BindCoveringEdit(copied);
    Work::TakeSuperseded(&queue, 13, &released);
    ASSERT_EQ(1u, released.size());
    EXPECT_EQ(SlotAddL0ObligationState::kDurable,
              released.front().covering_copy_state);
    release(released.front());
    EXPECT_EQ(version->refs_, initial_refs);
  }
};

namespace {

TEST_F(ManifestCutpointTest, FailedCoverAbortsSealedVtAndFailsCommitWaiter) {
  ManifestTakeoverZk zk;
  auto gc =
      std::make_shared<VersionBlockGcSlot>(&zk, 1, 1, options_.which_copy);
  ASSERT_TRUE(gc->InitializeLayout().ok());
  ReserveRequest request;
  request.job_id = 73;
  request.input_files = {10};
  request.source_level = 1;
  request.source_write = {"a", "b", 1, false};
  request.output_write.level = request.grandparent_read.level = -1;
  ASSERT_TRUE(reservations_.TryReserve(request).ok());
  std::set<uint64_t> pending{kFileNumber};
  auto edit = AddFileEdit();
  LazyAppendLogArg arg{.edit = &edit, .gc_slot = gc};
  const auto name = VersionBlockGcSlot::StagingName(73, 1);
  ASSERT_TRUE(gc->StageRetiredBlocks(9, name, {1}, 8, &arg.gc_staging).ok());
  uint64_t seq = 0;
  ASSERT_TRUE(gc->SealPending(arg.gc_staging, &seq).ok());
  edit.SetGcVersionBoundary({seq, 0, 9});
  bool replied = false;
  arg.apply_completion = [&](const Status& status) {
    replied = true;
    if (status.ok()) {
      pending.erase(kFileNumber);
      EXPECT_TRUE(reservations_.Release(73, 1, true).ok());
    }
  };
  ASSERT_TRUE(Apply(edit, false).ok());
  DBImpl::StagedDurableEdit staged{&arg, versions_->current(), {}, {}, {}, seq};
  env_.fail_sync = true;
  Status cover;
  {
    MutexLock lock(&mu_);
    cover = versions_->SyncDescriptor(&mu_);
  }
  ASSERT_TRUE(cover.IsIOError());
  ASSERT_TRUE(staged.Complete(cover, versions_->DurableEditId()).ok());
  EXPECT_TRUE(replied);
  EXPECT_EQ(1u, pending.count(kFileNumber));
  EXPECT_EQ(1u, reservations_.ReservedJobCount());
  std::string data;
  EXPECT_TRUE(zk.GetNode(gc->RootPath() + "/staging/" + name, &data, nullptr)
                  .IsNotFound());
  ExpectPriorPrefix(edit);
}

TEST_F(ReplicaManifestRecoveryTest,
       StagedAddL0ProtectionSurvivesUnrelatedCopyAck) {
  ManifestTakeoverZk zk;
  StagedAddL0TestPeer::CheckProtection(*versions_, zk);
}

TEST_F(ReplicaManifestRecoveryTest, ReconcilesMultipleManifestAttempts) {
  VersionEdit first;
  first.SetGcVersionBoundary({1, 0, 101});
  VersionEdit second;
  second.SetGcVersionBoundary({2, 1, 103});
  std::string tail;
  second.EncodeTo(&tail);
  ASSERT_NO_FATAL_FAILURE(InitializeReplicaManifest(
      &env_, dbname_, options_.comparator, std::move(first), tail));
  ASSERT_TRUE(versions_->Recover(&save_manifest_).ok());
  EXPECT_EQ((std::set<uint64_t>{101, 103}), versions_->RecoveredGcAttemptIds());

  ManifestTakeoverZk zk;
  VersionBlockGcSlot gc(&zk, 1, 1, options_.which_copy);
  ASSERT_TRUE(gc.InitializeLayout().ok());
  for (uint64_t id : {101, 103, 105}) {
    StagingHandle staged;
    ASSERT_TRUE(gc.StageRetiredBlocks(id,
                                      VersionBlockGcSlot::StagingName(id, 1),
                                      {id - 100}, 8, &staged)
                    .ok());
    uint64_t seq = 0;
    ASSERT_TRUE(gc.SealPending(staged, &seq).ok());
    EXPECT_EQ((id - 99) / 2, seq);
  }
  const auto new_owner = VersionBlockGcSlot::SlotOwnerHolderName(3, 2);
  ASSERT_TRUE(gc.ReconcilePendingVtsOnTakeover(
                    versions_->RecoveredGcAttemptIds(), "", new_owner,
                    versions_->LastInstalledGcMeta().vt_seq)
                  .ok());
  std::vector<uint64_t> released;
  ASSERT_TRUE(
      gc.ReclaimOnce(
            {new_owner}, 8,
            [&](uint64_t, const std::vector<uint64_t>& blocks, uint32_t, bool) {
              released.insert(released.end(), blocks.begin(), blocks.end());
              return Status::OK();
            },
            3)
          .ok());
  EXPECT_EQ((std::vector<uint64_t>{1, 3}), released);
  const auto aborted =
      gc.RootPath() + "/staging/" + VersionBlockGcSlot::StagingName(105, 1);
  std::string metadata;
  EXPECT_TRUE(zk.GetNode(aborted, &metadata, nullptr).IsNotFound());
}

TEST_F(ReplicaManifestRecoveryTest, RotationPrunesOnlyRetiredCompletions) {
  using State = SlotAddL0ObligationState;
  const ProcessIdentity alive{7, 20};
  const ProcessIdentity dead{8, 21};
  const SourceTableKey pending{4, 10, 1};
  const SourceTableKey live_holder{4, 10, 2};
  const SourceTableKey unacknowledged{alive.physical_node_id, alive.boot_inc,
                                      3};
  const SourceTableKey all_retired{4, 10, 4};
  const SourceTableKey dead_holder{4, 10, 5};
  const SourceTableKey readded{4, 10, 6};
  const SourceTableKey explicitly_pruned{4, 10, 7};

  VersionEdit initial;
  initial.SetGcVersionBoundary({22, 19, 57});
  SourceTableCompletion completion;
  completion.output_file_number = 99;
  completion.source_acked = true;
  completion.required_holders = {alive, dead};
  completion.retired_holders = {alive, dead};
  completion.slot_obligations = {{0, State::kPending}, {2, State::kSuperseded}};
  completion.key = pending;
  initial.SetSourceTableCompletion(completion);
  completion.slot_obligations[0] = State::kDurable;
  completion.key = all_retired;
  initial.SetSourceTableCompletion(completion);
  completion.key = readded;
  initial.SetSourceTableCompletion(completion);
  completion.retired_holders = {{alive.physical_node_id, alive.boot_inc - 1},
                                dead};
  completion.key = live_holder;
  initial.SetSourceTableCompletion(completion);
  completion.retired_holders = {alive};
  completion.key = dead_holder;
  initial.SetSourceTableCompletion(completion);
  completion.key = explicitly_pruned;
  initial.SetSourceTableCompletion(completion);
  completion.key = unacknowledged;
  completion.source_acked = false;
  initial.SetSourceTableCompletion(completion);
  ASSERT_NO_FATAL_FAILURE(InitializeReplicaManifest(
      &env_, dbname_, options_.comparator, std::move(initial)));
  ASSERT_TRUE(versions_->Recover(&save_manifest_).ok());
  ASSERT_TRUE(save_manifest_);
  ASSERT_EQ(7u, versions_->SourceTableCompletions().size());
  versions_->SetSurvivingCompletionHolders({alive});
  {
    VersionEdit edit;
    completion.key = readded;
    completion.source_acked = true;
    completion.slot_obligations = {{2, State::kPending}};
    edit.SetSourceTableCompletion(completion);
    edit.PruneSourceTableCompletion(explicitly_pruned);
    port::Mutex mu;
    MutexLock lock(&mu);
    ASSERT_TRUE(versions_->LogAndApply(&edit, &mu).ok());
  }

  const auto check_retained = [&](const VersionSet& versions) {
    const auto& retained = versions.SourceTableCompletions();
    ASSERT_EQ(4u, retained.size());
    for (const auto& key : {pending, live_holder, unacknowledged, readded}) {
      EXPECT_EQ(1u, retained.count(key));
    }
    EXPECT_EQ(State::kPending, retained.at(pending).slot_obligations.at(0));
    EXPECT_EQ(State::kDurable, retained.at(live_holder).slot_obligations.at(0));
    EXPECT_FALSE(retained.at(unacknowledged).source_acked);
    EXPECT_EQ(State::kPending, retained.at(readded).slot_obligations.at(2));
    ASSERT_TRUE(versions.GetGcVersionBoundary());
    EXPECT_EQ(22u, versions.GetGcVersionBoundary()->gc_vt_seq);
    EXPECT_EQ(19u, versions.GetGcVersionBoundary()->gc_prev_vt_seq);
    EXPECT_EQ(57u, versions.GetGcVersionBoundary()->gc_attempt_id);
  };
  ASSERT_NO_FATAL_FAILURE(check_retained(*versions_));
  versions_.reset();
  versions_ = NewVersionSet();
  ASSERT_TRUE(versions_->Recover(&save_manifest_).ok());
  ASSERT_NO_FATAL_FAILURE(check_retained(*versions_));
  versions_->SetSurvivingCompletionHolders({});
  versions_->ClearSurvivingCompletionHolders();
  versions_->PruneRetiredSourceTableCompletions();
  ASSERT_NO_FATAL_FAILURE(check_retained(*versions_));
  versions_->SetSurvivingCompletionHolders({});
  versions_->PruneRetiredSourceTableCompletions();
  EXPECT_EQ(0u, versions_->SourceTableCompletions().count(live_holder));
  EXPECT_EQ(0u, versions_->SourceTableCompletions().count(unacknowledged));
  EXPECT_EQ(2u, versions_->SourceTableCompletions().size());
}

TEST_F(ReplicaManifestRecoveryTest, FailedRotationKeepsInMemoryCompletions) {
  SourceTableCompletion completion;
  completion.key = {4, 10, 1};
  VersionEdit initial;
  initial.SetSourceTableCompletion(completion);
  initial.SetGcVersionBoundary({3, 2, 1});
  ASSERT_NO_FATAL_FAILURE(InitializeReplicaManifest(
      &env_, dbname_, options_.comparator, std::move(initial)));
  ASSERT_TRUE(versions_->Recover(&save_manifest_).ok());
  ASSERT_TRUE(save_manifest_);
  env_.reject_current = true;
  VersionEdit edit;
  edit.PruneSourceTableCompletion(completion.key);
  completion.key.mem_seq = 2;
  edit.SetSourceTableCompletion(completion);
  edit.SetGcVersionBoundary({4, 3, 2});
  {
    port::Mutex mu;
    MutexLock lock(&mu);
    EXPECT_TRUE(versions_->LogAndApply(&edit, &mu).IsIOError());
  }
  ASSERT_EQ(1u, versions_->SourceTableCompletions().size());
  EXPECT_EQ(1u, versions_->SourceTableCompletions().count({4, 10, 1}));
  ASSERT_TRUE(versions_->GetGcVersionBoundary());
  EXPECT_EQ(3u, versions_->GetGcVersionBoundary()->gc_vt_seq);
  versions_.reset();
  versions_ = NewVersionSet();
  ASSERT_TRUE(versions_->Recover(&save_manifest_).ok());
  EXPECT_EQ(1u, versions_->SourceTableCompletions().count({4, 10, 1}));
}

TEST(ReplicaHaRecovery, AddL0IdempotencyAndTrivialMovePreservesLiveBlocks) {
  std::unique_ptr<Env> mem(NewMemEnv(Env::Posix()));
  ManifestEnv env(mem.get());
  Options options;
  options.env = &env;
  options.env_posix = &env;
  options.spdk_env = &env;
  const std::string dbname = "/replica";
  ASSERT_NO_FATAL_FAILURE(
      InitializeReplicaManifest(&env, dbname, options.comparator));
  TableCache cache(dbname, options, 16, nullptr);
  InternalKeyComparator cmp(options.comparator);
  VersionSet versions(dbname, &options, &cache, &cmp, nullptr);
  versions.type = kClient;
  versions.is_replica_slot = true;
  bool save_manifest = false;
  ASSERT_TRUE(versions.Recover(&save_manifest).ok());

  port::Mutex mu;
  {
    MutexLock lock(&mu);
    VersionEdit add_l0;
    add_l0.AddFile(0, 99, 1024, InternalKey("a", 1, kTypeValue),
                   InternalKey("b", 1, kTypeValue));
    add_l0.AddFile(0, 100, 2048, InternalKey("c", 2, kTypeValue),
                   InternalKey("d", 2, kTypeValue));
    ASSERT_TRUE(versions.LogAndApply(&add_l0, &mu).ok());
  }
  ASSERT_EQ(versions.NumLevelFiles(0), 2);
  EXPECT_EQ(versions.current()->files_[0][0]->number, 99u);
  EXPECT_EQ(versions.current()->files_[0][1]->number, 100u);

  VersionEdit trivial_move_and_delete;
  trivial_move_and_delete.RemoveFile(0, 99);
  trivial_move_and_delete.RemoveFile(0, 100);
  trivial_move_and_delete.AddFile(1, 100, 2048, InternalKey("c", 2, kTypeValue),
                                  InternalKey("d", 2, kTypeValue));
  EXPECT_EQ(ObsoleteDeletedFilesForBlockRetirement(trivial_move_and_delete),
            (std::vector<uint64_t>{99}));
  {
    MutexLock lock(&mu);
    ASSERT_TRUE(versions.LogAndApply(&trivial_move_and_delete, &mu).ok());
  }
  EXPECT_EQ(versions.NumLevelFiles(0), 0);
  ASSERT_EQ(versions.NumLevelFiles(1), 1);
  EXPECT_EQ(versions.current()->files_[1][0]->number, 100u);
}

TEST(ReplicaHaRecovery,
     CopyReplicaSstBatchFallbackCopiesFromSourceSlotWhenMissing) {
  class SlotCopyTestEnv : public EnvWrapper {
   public:
    SlotCopyTestEnv(Env* base, int expected_slot, std::string prefix,
                    std::string* from_node, std::string* to_node)
        : EnvWrapper(base),
          expected_slot_(expected_slot),
          prefix_(std::move(prefix)),
          from_node_(from_node),
          to_node_(to_node) {}

    Status FileExists(const std::string& fname) override {
      return EnvWrapper::FileExists(Qualify(fname));
    }
    Status GetFileSize(const std::string& fname, uint64_t* s) override {
      return EnvWrapper::GetFileSize(Qualify(fname), s);
    }
    Status RemoveFile(const std::string& fname) override {
      return EnvWrapper::RemoveFile(Qualify(fname));
    }
    Status NewRandomAccessFile(const std::string& fname,
                               RandomAccessFile** result,
                               int which_copy = -1) override {
      if (which_copy >= 0 && expected_slot_ >= 0 &&
          which_copy != expected_slot_) {
        return Status::NotFound(fname);
      }
      const auto q = Qualify(fname);
      uint64_t sz = 0;
      Status s = EnvWrapper::GetFileSize(q, &sz);
      if (!s.ok()) return s;
      RandomAccessFile* inner = nullptr;
      s = EnvWrapper::NewRandomAccessFile(q, &inner, which_copy);
      if (!s.ok()) return s;
      struct SizedRandomAccessFile : RandomAccessFile {
        std::unique_ptr<RandomAccessFile> f;
        uint64_t sz;
        SizedRandomAccessFile(RandomAccessFile* p, uint64_t n) : f(p), sz(n) {}
        Status Read(uint64_t offset, size_t n, Slice* r,
                    char* scratch) const override {
          return f->Read(offset, n, r, scratch);
        }
        Status ReadToRdmaBuffer(uint64_t offset, size_t n, Slice* r,
                                char** rdma_buffer) override {
          *rdma_buffer = new char[n];
          return f->Read(offset, n, r, *rdma_buffer);
        }
        uint64_t GetSize() override { return sz; }
      };
      *result = new SizedRandomAccessFile(inner, sz);
      return Status::OK();
    }
    Status NewWritableFileWithEasyFileName(
        const std::string& fname, WritableFile** result, uint64_t, bool = false,
        const ProcessIdentity* = nullptr) override {
      if (FileExists(fname).ok())
        return Status::InvalidArgument("zk: node exists");
      WritableFile* inner = nullptr;
      const Status s = EnvWrapper::NewWritableFile(Qualify(fname), &inner);
      if (!s.ok()) return s;
      struct AsyncWritableFile : WritableFile {
        std::unique_ptr<WritableFile> f;
        uint64_t bytes = 0;
        my_signal::MySignal sg;
        explicit AsyncWritableFile(WritableFile* p) : f(p) { sg.Notify(); }
        Status Append(const Slice& data) override {
          bytes += data.size();
          return f->Append(data);
        }
        Status AppendAsync(const Slice& data,
                           my_signal::MySignal* sig) override {
          auto status = Append(data);
          sig->Notify();
          return status;
        }
        Status AppendFromDmaBufferAsync(const Slice& data,
                                        my_signal::MySignal* sig) override {
          return AppendAsync(data, sig);
        }
        Status Close() override { return f->Close(); }
        Status Flush() override { return f->Flush(); }
        Status Sync() override { return f->Sync(); }
        my_signal::MySignal* RegisterSubSignal() override {
          return sg.RegisterSubSignal();
        }
        my_signal::MySignal* GetThisSignal() override { return &sg; }
        uint64_t GetSize() override { return bytes; }
      };
      *result = new AsyncWritableFile(inner);
      return Status::OK();
    }
    char* AllocateDmaBuffer(size_t size) override { return new char[size](); }
    void FreeDmaBuffer(char*& buf) override {
      delete[] buf;
      buf = nullptr;
    }
    void AllocateButNotDoCopyBetweenDataBlock(
        uint64_t which_block, uint64_t from_copy, uint64_t to_copy,
        uint64_t* ret_block, std::vector<std::string*>& from_nodes,
        std::vector<uint64_t>& from_lbas, std::vector<std::string*>& to_nodes,
        std::vector<uint64_t>& to_lbas, uint64_t* generation) override {
      if (generation != nullptr) *generation = 1;
      EXPECT_EQ(from_copy, 1u);
      EXPECT_EQ(to_copy, 0u);
      *ret_block = 4096 + next_dest_offset_++;
      from_nodes.push_back(from_node_);
      from_lbas.push_back(which_block);
      to_nodes.push_back(to_node_);
      to_lbas.push_back(*ret_block);
    }
    std::vector<spdk_env::BlockReturnExtent> GetBlockReturnExtents(
        std::vector<uint64_t> blocks, int slot, uint64_t generation) override {
      EXPECT_EQ(slot, 0);
      std::vector<spdk_env::BlockReturnExtent> extents;
      for (uint64_t block : blocks) {
        extents.push_back({block, 1, {{7, 21}, 1, 42, generation}});
      }
      return extents;
    }
    void CopyDataBlocksAsync(uint64_t source_slot, uint32_t source_storage_id,
                             const std::string& dest_storage_node,
                             const std::vector<elsmtree_copy_range>& ranges,
                             my_signal::MySignal* signal) override {
      EXPECT_EQ(source_slot, 1u);
      EXPECT_EQ(source_storage_id, 4u);
      EXPECT_EQ(dest_storage_node, *to_node_);
      copied_ranges += ranges.size();
      signal->Notify();
    }
    size_t copied_ranges = 0;

   private:
    std::string Qualify(const std::string& fname) const {
      if (!fname.empty() && fname[0] == '/') return fname;
      return prefix_ + fname;
    }
    int expected_slot_;
    std::string prefix_;
    std::string* from_node_;
    std::string* to_node_;
    uint64_t next_dest_offset_ = 0;
  };

  my_config::g_xz_config.Apply("kStorageNodeIpMap",
                               "Node3n1:10.10.1.4,Node4n1:10.10.1.5");
  std::unique_ptr<Env> mem(NewMemEnv(Env::Posix()));
  std::string from_node = "Node4n1";
  std::string to_node = "Node3n1";
  SlotCopyTestEnv source_env(mem.get(), 1, "/slot1/", &from_node, &to_node);
  SlotCopyTestEnv dest_env(mem.get(), 0, "/slot0/", &from_node, &to_node);

  Options options;
  options.compression = kNoCompression;
  options.env = &source_env;
  options.spdk_env = &source_env;
  const std::string dbname = "/db";
  const std::string src_table = TableFileNameEasy(dbname, 42);
  {
    WritableFile* raw = nullptr;
    ASSERT_TRUE(
        source_env.NewWritableFileWithEasyFileName(src_table, &raw, 0, true)
            .ok());
    std::unique_ptr<WritableFile> wf(raw);
    TableBuilderAsyncWithDataBlockPool builder(options, wf.get());
    builder.env = &source_env;
    builder.AddDataBlock({64}, {128},
                         InternalKey("a", 1, kTypeValue).Encode().ToString(),
                         InternalKey("b", 2, kTypeValue).Encode().ToString());
    ASSERT_TRUE(builder.Finish(false).ok());
    builder.WaitFinish();
    ASSERT_TRUE(builder.status().ok());
    ASSERT_TRUE(wf->Sync().ok());
    ASSERT_TRUE(wf->Close().ok());
  }

  uint64_t src_size = 0;
  ASSERT_TRUE(source_env.GetFileSize(src_table, &src_size).ok());
  EXPECT_TRUE(dest_env.FileExists(src_table).IsNotFound());

  FileMetaData meta;
  meta.number = 42;
  meta.file_size = src_size;
  std::vector<FileMetaData> files{meta};
  std::vector<std::vector<spdk_env::BlockReturnExtent>> blocks;
  ASSERT_TRUE(CopyReplicaSstBatch(&source_env, &dest_env, options, dbname, 0, 1,
                                  {1}, &files, &blocks)
                  .ok());
  const auto copied = dest_env.copied_ranges;
  EXPECT_GT(copied, 0u);
  const auto published_size = files.front().file_size;
  EXPECT_TRUE(VerifyCompleteReplicaSst(&dest_env, src_table, published_size));
  files.front().file_size = 0;
  ASSERT_TRUE(CopyReplicaSstBatch(&source_env, &dest_env, options, dbname, 0, 1,
                                  {1}, &files, &blocks)
                  .ok());
  EXPECT_EQ(files.front().file_size, published_size);
  EXPECT_EQ(dest_env.copied_ranges, copied);
  EXPECT_TRUE(blocks.front().empty());
}

TEST(ReplicaHaRecovery,
     AddReplicaWatermarkAdoptionAcceptsSubsequentOrderedEdits) {
  VersionEditStream stream;
  stream.SetEpochAndWatermark(12, 100);
  EXPECT_EQ(stream.AppliedWatermark(), 100u);

  OrderedVersionEdit old_edit;
  old_edit.epoch = 12;
  old_edit.prev_edit_id = 99;
  old_edit.edit_id = 100;
  EXPECT_EQ(stream.OnReceive(old_edit, true).action,
            VersionEditStream::Action::kDuplicate);

  OrderedVersionEdit future_edit;
  future_edit.epoch = 12;
  future_edit.prev_edit_id = 101;
  future_edit.edit_id = 102;
  EXPECT_EQ(stream.OnReceive(future_edit, true).action,
            VersionEditStream::Action::kDeferOwned);

  OrderedVersionEdit next_edit;
  next_edit.epoch = 12;
  next_edit.prev_edit_id = 100;
  next_edit.edit_id = 101;
  EXPECT_EQ(stream.OnReceive(next_edit, true).action,
            VersionEditStream::Action::kEnqueue);

  EXPECT_EQ(stream.BeforeApply(102), VersionEditStream::Gate::kDefer);
  EXPECT_EQ(stream.BeforeApply(101), VersionEditStream::Gate::kApply);
  ASSERT_TRUE(stream.AfterApplied(101, nullptr).ok());
  EXPECT_EQ(stream.BeforeApply(102), VersionEditStream::Gate::kApply);
  ASSERT_TRUE(stream.AfterApplied(102, nullptr).ok());
  EXPECT_EQ(stream.AppliedWatermark(), 102u);
}

}  // namespace
}  // namespace leveldb
