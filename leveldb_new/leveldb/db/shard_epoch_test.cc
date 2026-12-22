#include "db/db_impl_internal.h"
#include "db/shard_ranges.h"
#include "db/version_set.h"
#include "helpers/memenv/memenv.h"
#include "leveldb/write_batch.h"
#include "db/write_rpc_status.h"

#include "gtest/gtest.h"

    namespace leveldb {

  template <class Reply>
  static void ExpectStale(const Reply& reply,
                          const ShardRoutingDelta& current) {
    EXPECT_EQ(reply.code(), RPC_STALE_SHARD_EPOCH);
    EXPECT_TRUE(GetWriteRpcDbStatus(reply).IsStaleShardEpoch());
    ASSERT_TRUE(reply.has_routing_delta());
    EXPECT_EQ(reply.routing_delta().shard_epoch(), current.shard_epoch());
    EXPECT_EQ(reply.routing_delta().min_key_include(),
              current.min_key_include());
    EXPECT_EQ(reply.routing_delta().max_key_not_include(),
              current.max_key_not_include());
  }

  struct ShardEpochTestPeer {
    static void CheckInheritedSequenceFloor() NO_THREAD_SAFETY_ANALYSIS {
      Options options;
      InternalKeyComparator comparator(BytewiseComparator());
      VersionSet versions("/unused", &options, nullptr, &comparator, nullptr);
      DBImpl::WriterContext participant(2);
      DBImpl::WriterContext outside(1);
      participant.prepared_successor =
          std::make_shared<DBImpl::WriterContext>(3);
      participant.PublishSequenceFloor(versions, 90);
      participant.last_assigned_sequence = 0;
      uint64_t highest = 0;
      ASSERT_TRUE(participant.SealAdmission(3, &highest).ok());
      EXPECT_EQ(highest, 90u);
      auto& next = *participant.prepared_successor;
      next.PublishSequenceFloor(versions, highest);
      EXPECT_EQ(next.last_assigned_sequence, 90u);
      EXPECT_EQ(next.last_visible_sequence.load(), 90u);
      EXPECT_EQ(versions.LastSequence(), 90u);
      EXPECT_EQ(outside.last_assigned_sequence, 0u);
      EXPECT_EQ(outside.last_visible_sequence.load(), 0u);
      EXPECT_EQ(outside.inherited_sequence_floor, 0u);
      WriteBatch batch;
      batch.Put("key", "value");
      DBImpl::Writer write;
      ASSERT_TRUE(
          DBImpl::ReserveWriteSequenceLocked(next, &write, &batch).ok());
      EXPECT_EQ(write.sequence_start, 91u);
    }

    static void CheckSealedWrites() {
      DBImpl::WriterContext writer(4);
      writer.shard = std::make_shared<ShardRoutingDelta>(
          ShardRouteEntry{0, 31, "h", "m", 9}.RoutingDelta());
      {
        MutexLock lock(&writer.admission_mu);
        writer.sequence_initialized = true;
        writer.last_assigned_sequence = 17;
        writer.prepared_successor = std::make_shared<DBImpl::WriterContext>(5);
        writer.prepared_successor->shard = std::make_shared<ShardRoutingDelta>(
            ShardRouteEntry{0, 31, "j", "q", 11}.RoutingDelta());
      }
      uint64_t highest = 0;
      ASSERT_TRUE(writer.SealAdmission(5, &highest).ok());
      ASSERT_EQ(highest, 17u);
      std::unique_ptr<Env> env(NewMemEnv(Env::Posix()));
      ASSERT_TRUE(env->NewWritableFile("sealed.log", &writer.logfile).ok());
      std::unique_ptr<WritableFile> file(writer.logfile);
      log::Writer wal(file.get());
      writer.log = &wal;
      int completions = 0;
      auto submit = [&](const std::string& key, uint64_t epoch, bool remove,
                        auto* reply) {
        auto batch = std::make_unique<WriteBatch>();
        if (remove)
          batch->Delete(key);
        else
          batch->Put(key, "new");
        DBImpl::ShardWriteCompletion finish = [reply, &completions](
                                                  const Status& status,
                                                  const ShardRoutingDelta* d) {
          ++completions;
          SetShardRpcStatus(reply, status, d);
        };
        uint64_t generation = 0, target = 0;
        Status status;
        {
          MutexLock lock(&writer.admission_mu);
          status = DBImpl::EnqueueDispatchedWriteLocked(
              writer, std::move(batch), key, epoch, finish, generation, target);
        }
        if (status.ok()) return;
        const auto delta =
            PointRejectionDelta(*writer.shard, 31, generation, target);
        finish(status, &delta);
      };
      PutReply put, outside;
      DeleteReply remove, stale;
      submit("i", 9, false, &put);
      submit("k", 9, true, &remove);
      submit("m", 9, false, &outside);
      submit("k", 8, true, &stale);
      EXPECT_EQ(put.code(), RPC_SHARD_SEALING_NOT_APPLIED);
      EXPECT_EQ(remove.code(), RPC_SHARD_SEALING_NOT_APPLIED);
      EXPECT_EQ(put.routing_delta().SerializeAsString(),
                remove.routing_delta().SerializeAsString());
      EXPECT_EQ(put.routing_delta().target_generation(), 5u);
      EXPECT_EQ(put.routing_delta().target_shard_epoch(), 11u);
      EXPECT_EQ(put.routing_delta().shard_epoch(), 9u);
      EXPECT_EQ(put.routing_delta().min_key_include(), "h");
      EXPECT_EQ(put.routing_delta().max_key_not_include(), "m");
      EXPECT_EQ(put.routing_delta().responding_node_id(), 31u);
      EXPECT_EQ(put.routing_delta().responding_boot_inc(), ProcessBootInc());
      EXPECT_EQ(outside.code(), RPC_STALE_SHARD_EPOCH);
      EXPECT_EQ(stale.code(), RPC_STALE_SHARD_EPOCH);
      EXPECT_FALSE(stale.routing_delta().has_target_generation());
      EXPECT_FALSE(outside.routing_delta().has_target_shard_epoch());
      EXPECT_FALSE(writer.shard->has_responding_node_id());
      {
        MutexLock lock(&writer.admission_mu);
        EXPECT_FALSE(writer.prepared_successor->shard->has_target_generation());
        writer.prepared_successor.reset();
      }
      PutReply missing;
      submit("k", 9, false, &missing);
      EXPECT_EQ(missing.code(), RPC_UNAVAILABLE_VIEW);
      EXPECT_FALSE(missing.has_routing_delta());
      EXPECT_EQ(completions, 5);
      {
        MutexLock lock(&writer.admission_mu);
        EXPECT_TRUE(writer.queue.empty());
        EXPECT_EQ(writer.last_assigned_sequence, 17u);
        EXPECT_EQ(writer.last_visible_sequence.load(), 0u);
        writer.cutoff_sequence.reset();
      }
      uint64_t bytes = 0;
      ASSERT_TRUE(env->GetFileSize("sealed.log", &bytes).ok());
      EXPECT_EQ(bytes, 0u);
      PutReply below, retried;
      DeleteReply above, old;
      submit("g", 9, false, &below);
      submit("m", 9, true, &above);
      submit("i", 8, true, &old);
      ExpectStale(below, *writer.shard);
      ExpectStale(above, *writer.shard);
      ExpectStale(old, *writer.shard);
      EXPECT_EQ(completions, 8);
      submit("k", 9, false, &retried);
      EXPECT_EQ(completions, 8);
      std::unique_ptr<DBImpl::DispatchedWriter> completed;
      {
        MutexLock lock(&writer.admission_mu);
        ASSERT_EQ(writer.queue.size(), 1u);
        auto* head = writer.queue.front().writer;
        EXPECT_EQ(head->sequence_start, 18u);
        writer.active_head = head;
        completed =
            DBImpl::RetireWriteGroupLocked(writer, *head, head, Status::OK());
      }
      DBImpl::CompleteDispatchedWrites(std::move(completed));
      EXPECT_EQ(completions, 9);
      EXPECT_EQ(retried.code(), RPC_OK);
      EXPECT_FALSE(retried.has_routing_delta());
    }

    static void CheckWriterWalDrain() {
      DBImpl::WriterContext old(4);
      DBImpl::WriterContext next(5);
      DBImpl::PreparedMemTableSlot slot;
      for (uint64_t n = 1; n <= 8; ++n) {
        slot.log_number = n;
        next.last_visible_sequence.store(n * 10);
        next.RotateMemTable(slot, 17, 2);
        EXPECT_EQ(next.imms.back().max_sequence, n * 10);
        ASSERT_EQ(next.imms.back().wal_owner, &next);
        EXPECT_EQ(next.pending_wal_closes, n);
        EXPECT_TRUE(old.FlushDrained());
      }
      EXPECT_FALSE(next.FlushDrained());
      old.pending_wal_closes = 1;
      EXPECT_FALSE(old.FlushDrained());
      old.pending_wal_closes = 0;
      ASSERT_TRUE(old.flush_tokens.Queue(3));
      EXPECT_FALSE(old.FlushDrained());
      ASSERT_TRUE(old.flush_tokens.Start(3));
      EXPECT_FALSE(old.FlushDrained());
      ASSERT_TRUE(old.flush_tokens.Finish(3));
      EXPECT_TRUE(old.FlushDrained());
    }
  };

  namespace {
  using Entry = ActiveRangeMap::Entry;

  TEST(ShardEpochTest, FinishedTransferSurvivesDeathWithoutNewWrites) {
    ActiveRangeMap map{
        4, 97, {{2, 19, "", "g"}, {1, 31, "g", "q"}, {0, 7, "q", ""}}};
    const std::vector<Entry> previous{
        {2, 19, "", "g"}, {1, 31, "g", "m"}, {0, 7, "m", ""}};
    map.entries[1].writer_generation = map.entries[2].writer_generation = 4;
    map.BuildHandoffSources(previous, 1, 3);
    ASSERT_EQ(map.entries[1].handoff_sources.size(), 1u);
    EXPECT_EQ(map.entries[1].handoff_sources.front().source_node_id, 7u);
    OwnerSequenceHistory history;
    history.Publish(map);
    map.entries[1].handoff_sources.clear();
    EXPECT_EQ(history.TakeoverFloor(19, 0), 0u);
    auto takeover =
        map.BuildAfterNodeRemoval(31, 5, history.TakeoverFloor(31, 0));
    takeover.entries[0].writer_generation = 5;
    takeover.BuildHandoffSources(map.entries, 0, 1, 31);
    EXPECT_EQ(takeover.previous_generation_ceiling, 97u);
    ASSERT_EQ(FindRangeOwner(takeover.entries, "p")->physical_node_id, 19u);
    EXPECT_TRUE(takeover.entries[0].handoff_sources.empty());
    history.Publish(takeover);
    EXPECT_EQ(history.TakeoverFloor(19, 0), 97u);
    EXPECT_EQ(history.TakeoverFloor(31, 110), 110u);
  }

  TEST(ShardEpochTest, CompactedDeleteStillBoundsEmptyRecovery) {
    OwnerSequenceHistory history;
    ReportFlushArg report;
    report.set_max_installed_sequence(123);
    history.Install(
        31, {.max_installed_sequence = report.max_installed_sequence()});
    history.Install(31, {.max_installed_sequence = 82});
    history.Install(7, {.max_installed_sequence = 144});
    history.Install(0, {.compaction_install = true});
    EXPECT_EQ(history.TakeoverFloor(31, 0), 123u);
    EXPECT_EQ(history.TakeoverFloor(7, 0), 144u);
  }

  TEST(ShardEpochTest, EmptyPrefixRetiresUnusedGrantsInManifest) {
    const auto check = [](uint64_t previous, std::set<uint64_t> covered,
                          uint64_t expected) {
      VersionEdit actual, wanted;
      ASSERT_TRUE(
          RetireDeadWals(3, previous, {{90, 120}, {20, 40}}, covered, &actual)
              .ok());
      if (expected > previous) wanted.SetClientLogNumber(3, expected);
      EXPECT_EQ(VersionSet::IsNoopEdit(actual), expected == previous);
      std::string encoded, reference;
      actual.EncodeTo(&encoded);
      wanted.EncodeTo(&reference);
      EXPECT_EQ(encoded, reference);
    };
    check(10, {}, 120);
    check(130, {}, 130);
    check(10, {35, 150}, 151);
    VersionEdit overflow;
    EXPECT_TRUE(
        RetireDeadWals(3, 0, {}, {UINT64_MAX}, &overflow).IsCorruption());
  }

  TEST(ShardEpochTest, MissingOwnerRequiresVerifiedEmptyPrecreatedWal) {
    std::unique_ptr<Env> env(NewMemEnv(Env::Posix()));
    const std::string name = "000007.log";
    EXPECT_TRUE(CheckUnknownWalOwner(env.get(), name, -2).IsCorruption());
    ASSERT_TRUE(WriteStringToFile(env.get(), "", name).ok());
    EXPECT_TRUE(CheckUnknownWalOwner(env.get(), name, -2).ok());
    EXPECT_TRUE(CheckUnknownWalOwner(env.get(), name, -3).IsCorruption());
    ASSERT_TRUE(WriteStringToFile(env.get(), "record", name).ok());
    EXPECT_TRUE(CheckUnknownWalOwner(env.get(), name, -2).IsCorruption());
  }

  TEST(ShardEpochTest, SealIncludesInheritedFloorWithoutNewWrites) {
    ShardEpochTestPeer::CheckInheritedSequenceFloor();
  }

  TEST(ShardEpochTest, StaleAndOutOfRangeReadsReturnDelta) {
    DBImpl::SuperVersion view;
    view.shard = std::make_shared<ShardRoutingDelta>(
        Entry{2, 31, "h", "m", 9}.RoutingDelta());
    for (const auto& [key, epoch] : {std::pair{"g", 9}, {"m", 9}, {"i", 8}}) {
      GetArg point;
      point.set_shard_epoch(epoch);
      point.set_key(key);
      GetReply get;
      const auto status = view.AdmitRead(point, key, 31, &get);
      ASSERT_TRUE(status && status->IsStaleShardEpoch());
      ExpectStale(get, *view.shard);
      RegisterIteratorArg range;
      range.set_shard_epoch(epoch);
      range.set_min_key_include(key);
      range.set_max_key_not_include("m");
      auto result =
          AdmitShardRange(view.admission, view.shard.get(), epoch, range);
      ASSERT_TRUE(result && result->IsStaleShardEpoch());
      RegisterIteratorReply iterator;
      SetShardRpcStatus(&iterator, *result, view.shard.get());
      ExpectStale(iterator, *view.shard);
    }
  }

  TEST(ShardEpochTest,
       SealedWritesDoNotReserveQueueOrAppendBeforeExplicitRetry) {
    ShardEpochTestPeer::CheckSealedWrites();
  }

  TEST(ShardEpochTest,
       SealingRejectsLatestReadsButIteratorRechecksOnCancelAndPublish) {
    DBImpl::SuperVersion view;
    view.shard = std::make_shared<ShardRoutingDelta>(
        Entry{2, 31, "h", "m", 9}.RoutingDelta());
    view.admission = ShardAdmission::kSealing;
    view.sealing_target_generation = 5;
    view.sealing_target_shard_epoch = 11;
    GetArg point;
    point.set_key("j");
    point.set_shard_epoch(9);
    point.set_return_internal_record(true);
    point.set_check_handoff_coverage(true);
    GetReply get;
    const auto rejected = view.AdmitRead(point, point.key(), 31, &get);
    ASSERT_TRUE(rejected && rejected->IsStaleShardEpoch());
    ASSERT_EQ(get.code(), RPC_SHARD_SEALING_NOT_APPLIED);
    EXPECT_TRUE(get.value().empty());
    EXPECT_FALSE(get.has_internal_record());
    EXPECT_FALSE(get.handoff_covered());
    const auto& delta = get.routing_delta();
    EXPECT_EQ(delta.responding_node_id(), 31u);
    EXPECT_EQ(delta.responding_boot_inc(), ProcessBootInc());
    EXPECT_EQ(delta.target_generation(), 5u);
    EXPECT_EQ(delta.target_shard_epoch(), 11u);
    EXPECT_EQ(delta.shard_epoch(), 9u);
    EXPECT_EQ(delta.min_key_include(), "h");
    EXPECT_EQ(delta.max_key_not_include(), "m");
    for (bool wrong_epoch : {false, true}) {
      auto wrong = point;
      if (wrong_epoch)
        wrong.set_shard_epoch(11);
      else
        wrong.set_key("m");
      GetReply stale;
      const auto status = view.AdmitRead(wrong, wrong.key(), 31, &stale);
      ASSERT_TRUE(status && status->IsStaleShardEpoch());
      ExpectStale(stale, *view.shard);
      EXPECT_EQ(stale.routing_delta().responding_boot_inc(), ProcessBootInc());
      EXPECT_FALSE(stale.routing_delta().has_target_generation());
      EXPECT_FALSE(stale.routing_delta().has_target_shard_epoch());
    }

    RegisterIteratorArg range;
    range.set_min_key_include("j");
    range.set_max_key_not_include("m");
    range.set_shard_epoch(9);
    ASSERT_FALSE(AdmitShardRange(view.admission, view.shard.get(), 9, range));
    for (bool publish : {false, true}) {
      DBImpl::SuperVersion next;
      next.admission = ShardAdmission::kSealing;
      next.shard = view.shard;
      DeferredDbWaiters waiters;
      DeferredDbWaiters::Ready ready;
      RegisterIteratorReply iterator;
      waiters.Park({[&] { return WaitForShardOpen(next.admission); },
                    [&](const Status& status) {
                      ASSERT_TRUE(status.ok());
                      auto result =
                          AdmitShardRange(next.admission, next.shard.get(),
                                          range.shard_epoch(), range);
                      ASSERT_TRUE(result);
                      SetShardRpcStatus(&iterator, *result, next.shard.get());
                    }});
      waiters.TakeReady(Status::OK(), &ready);
      EXPECT_TRUE(ready.empty());
      if (publish) {
        next.shard = std::make_shared<ShardRoutingDelta>(
            Entry{2, 31, "j", "q", 11}.RoutingDelta());
      }
      next.admission = ShardAdmission::kOpen;
      waiters.TakeReady(Status::OK(), &ready);
      ASSERT_EQ(ready.size(), 1u);
      ready.front().first(ready.front().second);
      if (publish)
        ExpectStale(iterator, *next.shard);
      else
        EXPECT_EQ(iterator.code(), RPC_OK);
      point.set_shard_epoch(next.shard->shard_epoch());
      GetReply retry;
      const auto accepted = next.AdmitRead(point, point.key(), 31, &retry);
      ASSERT_TRUE(accepted && accepted->ok());
      EXPECT_TRUE(retry.handoff_covered());
    }
  }

  TEST(ShardEpochTest, SealedViewKeepsItsTargetAndPreservesOtherReadModes) {
    DBImpl::SuperVersion sealed;
    sealed.admission = ShardAdmission::kSealing;
    sealed.shard = std::make_shared<ShardRoutingDelta>();
    sealed.sealing_target_generation = 3;
    sealed.sealing_target_shard_epoch = 2;
    GetArg request;
    GetReply reply;
    request.set_snapshot_sequence_number(1);
    EXPECT_FALSE(sealed.AdmitRead(request, "key", 0, &reply));
    request.set_read_mode(SHARD_READ_SNAPSHOT);
    request.mutable_snapshot_handle();
    EXPECT_TRUE(sealed.AdmitRead(request, "key", 0, &reply)->ok());
    request.Clear();
    request.set_read_mode(SHARD_READ_HISTORY);
    EXPECT_TRUE(
        sealed.AdmitRead(request, "key", 0, &reply)->IsStaleShardEpoch());
    sealed.history_shard = sealed.shard;
    EXPECT_TRUE(sealed.AdmitRead(request, "key", 0, &reply)->ok());
    EXPECT_FALSE(reply.has_routing_delta());
    request.Clear();
    ASSERT_TRUE(
        sealed.AdmitRead(request, "key", 0, &reply)->IsStaleShardEpoch());
    EXPECT_EQ(reply.code(), RPC_SHARD_SEALING_NOT_APPLIED);
    EXPECT_TRUE(reply.routing_delta().has_responding_node_id());
    EXPECT_EQ(reply.routing_delta().target_generation(), 3u);
  }

  TEST(ShardEpochTest,
       PartialPublishConvergesFromCommittedBoundariesAndEpochs) {
    const ActiveRangeMap old{
        4,
        0,
        {{1, 31, "", "f", 3}, {0, 7, "f", "k", 8}, {2, 19, "k", "", 5}},
        12};
    ActiveRangeMap committed{
        6,
        60,
        {{1, 31, "", "j", 5}, {0, 7, "j", "p", 10}, {2, 19, "p", "", 6}},
        13};

    std::vector<NodeWrapper> all_nodes(3);
    for (const auto& entry : old.entries) {
      all_nodes[entry.node_index].UpdateRangeBounds(entry);
    }
    for (const auto& entry : committed.entries) {
      if (entry.physical_node_id != 19)
        all_nodes[entry.node_index].UpdateRangeBounds(entry);
    }
    EXPECT_EQ(all_nodes[1].min_user_key_include, "");
    EXPECT_EQ(all_nodes[1].max_user_key_not_include, "j");
    EXPECT_EQ(all_nodes[0].min_user_key_include, "j");
    EXPECT_EQ(all_nodes[0].max_user_key_not_include, "p");
    EXPECT_EQ(all_nodes[2].min_user_key_include, "k");

    auto cutover = committed.BuildAfterNodeRemoval(19, 7, 64);
    for (auto& entry : cutover.entries) {
      auto last = committed.FindNode(entry.physical_node_id)->shard_epoch;
      ASSERT_TRUE(AllocateShardEpoch(last, &last, &entry.shard_epoch));
    }
    ASSERT_EQ(cutover.entries.size(), 2u);
    const auto* owner = FindRangeOwner(cutover.entries, "h");
    ASSERT_NE(owner, nullptr);
    EXPECT_EQ(owner->physical_node_id, 31u);
    EXPECT_EQ(FindRangeOwner(cutover.entries, "j")->physical_node_id, 7u);
    EXPECT_EQ(FindRangeOwner(cutover.entries, "x")->physical_node_id, 7u);
    EXPECT_EQ(FindRangeOwner(committed.entries, "p")->physical_node_id, 19u);
    EXPECT_EQ(cutover.FindNode(31)->shard_epoch, 6u);
    EXPECT_EQ(cutover.FindNode(7)->shard_epoch, 11u);
    EXPECT_EQ(committed.FindNode(31)->shard_epoch, 5u);
    for (const auto& entry : cutover.entries) {
      all_nodes[entry.node_index].UpdateRangeBounds(entry);
    }
    EXPECT_EQ(all_nodes[0].min_user_key_include, "j");
    EXPECT_TRUE(all_nodes[0].max_user_key_not_include.empty());

    DBImpl::SuperVersion survivor;
    survivor.shard = std::make_shared<ShardRoutingDelta>(owner->RoutingDelta());
    ASSERT_TRUE(
        AdmitShardPoint(survivor.shard.get(), owner->shard_epoch, "h").ok());
    GetArg routed;
    routed.set_key("h");
    routed.set_shard_epoch(owner->shard_epoch);
    GetReply get;
    auto admitted = survivor.AdmitRead(routed, routed.key(), 31, &get);
    EXPECT_TRUE(admitted && admitted->ok());
  }

  TEST(ShardEpochTest, CancelConsumesAnEpochAndSamplerUsesShardEpoch) {
    uint64_t last = 5, cancelled = 0, next = 0;
    ASSERT_TRUE(AllocateShardEpoch(5, &last, &cancelled));
    ASSERT_TRUE(AllocateShardEpoch(5, &last, &next));
    EXPECT_EQ(cancelled, 6u);
    EXPECT_EQ(next, 7u);
    uint64_t different_owner_last = 2, different_owner_target = 0;
    ASSERT_TRUE(
        AllocateShardEpoch(2, &different_owner_last, &different_owner_target));
    EXPECT_EQ(different_owner_target, 3u);

    ActiveRangeMap map{10, 0, {{2, 19, "", "", 5}}, 13};
    reshard::Accumulator acc;
    reshard::Pools round;
    acc.Add(map, {"x", true, 1, 19, cancelled}, round);
    EXPECT_EQ(acc.total, 0u);
    acc.Add(map, {"x", true, 1, 19, 5}, round);
    EXPECT_EQ(acc.total, 1u);
    auto published = map;
    published.entries[0].shard_epoch = next;
    acc.Publish(&map, published);
    EXPECT_EQ(acc.total, 0u);
  }

  TEST(ShardEpochTest, WalRetentionIsIndependentForDisjointWindowsWithoutMain) {
    const uint32_t main_id = 7;
    WalRetentionByOwner pins;
    ASSERT_TRUE(PinWalRetention(pins, {{31, 4}, {19, 8}}, 4, 10).ok());
    ASSERT_TRUE(PinWalRetention(pins, {{21, 5}, {9, 4}}, 4, 10).ok());
    EXPECT_FALSE(pins.contains(main_id));
    EXPECT_TRUE(
        PinWalRetention(pins, {{10, 3}, {19, 9}}, 4, 10).IsInvalidArgument());
    EXPECT_FALSE(pins.contains(10));
    EXPECT_FALSE(ReleaseWalRetention(pins, 31, {3, 4, 10}));
    EXPECT_FALSE(ReleaseWalRetention(pins, 31, {4, 3, 10}));
    EXPECT_FALSE(ReleaseWalRetention(pins, 31, {4, 4, 9}));
    EXPECT_TRUE(ReleaseWalRetention(pins, 31, {4, 4, 10}));
    EXPECT_TRUE(ReleaseWalRetention(pins, 19, {8, 4, 10}));
    EXPECT_EQ(pins.size(), 2u);
    ASSERT_TRUE(PinWalRetention(pins, {{31, 5}}, 4, 10).ok());
    EXPECT_TRUE(ReleaseWalRetention(pins, 21, {5, 4, 10}));
    EXPECT_TRUE(ReleaseWalRetention(pins, 9, {4, 4, 10}));
    EXPECT_FALSE(ReleaseWalRetention(pins, 31, {4, 4, 10}));
    EXPECT_EQ(pins.size(), 1u);
    EXPECT_EQ(pins.at(31).target_epoch, 5u);
  }

  TEST(ShardEpochTest, PendingWalClosesOnNextDoNotBlockOld) {
    ShardEpochTestPeer::CheckWriterWalDrain();
  }

  }  // namespace
}  // namespace leveldb

int main(int argc, char** argv) {
  testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
