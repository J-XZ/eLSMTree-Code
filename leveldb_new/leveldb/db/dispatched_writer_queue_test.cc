#include "db/db_impl_internal.h"

#include <future>
#include <latch>
#include <thread>

#include "db/write_batch_internal.h"
#include "gtest/gtest.h"

namespace leveldb {

struct DispatchedWriterQueueTestPeer {
  using Writer = DBImpl::Writer;
  using Context = DBImpl::WriterContext;

  static void Enqueue(Context& context, int index,
                      std::function<void(const Status&)> complete) {
    auto batch = std::make_unique<WriteBatch>();
    if (index % 2 == 0) {
      batch->Put(std::to_string(index), "value");
    } else {
      batch->Delete(std::to_string(index));
    }
    DBImpl::ShardWriteCompletion finish = [complete = std::move(complete)](
                                              const Status& status,
                                              const ShardRoutingDelta*) {
      complete(status);
    };
    Status status;
    {
      MutexLock lock(&context.admission_mu);
      if (!context.shard) {
        auto shard = std::make_shared<ShardRoutingDelta>();
        shard->set_shard_epoch(context.generation);
        context.shard = std::move(shard);
      }
      uint64_t generation = 0, epoch = 0;
      status = DBImpl::EnqueueDispatchedWriteLocked(
          context, std::move(batch), std::to_string(index),
          context.shard->shard_epoch(), finish, generation, epoch);
      if (status.IsStaleShardEpoch()) {
        EXPECT_EQ(generation, 8u);
        EXPECT_EQ(epoch, 8u);
      }
    }
    if (!status.ok()) finish(status, nullptr);
  }

  static void CompletePrefix(Context& context, const Status& status,
                             int expected_records,
                             size_t remaining) NO_THREAD_SAFETY_ANALYSIS {
    context.admission_mu.Lock();
    auto& head = *context.queue.front().writer;
    context.active_head = &head;
    auto* last = &head;
    if (head.batch) {
      auto* group = DBImpl::BuildBatchGroup(context, &last);
      EXPECT_EQ(WriteBatchInternal::Count(group), expected_records);
      if (group == context.tmp_batch) group->Clear();
    } else {
      EXPECT_EQ(expected_records, 0);
    }
    auto completed =
        DBImpl::RetireWriteGroupLocked(context, head, last, status);
    EXPECT_EQ(context.queue.size(), remaining);
    context.admission_mu.Unlock();
    DBImpl::CompleteDispatchedWrites(std::move(completed));
  }

  static void CheckRecoveryIsolation() NO_THREAD_SAFETY_ANALYSIS {
    Context main(1), secondary(1);
    OwnerSequenceHistory history;
    auto complete = [](const Status& status) { EXPECT_TRUE(status.ok()); };
    for (auto* writer : {&main, &secondary}) {
      writer->sequence_initialized = true;
      Enqueue(*writer, 0, complete);
    }
    history.Install(
        7, {.max_installed_sequence = 300,
            .compute_recovery_install = true,
            .recovery_flush = SourceTableFlush{{19, 4, 2}, 1, 2, true}});
    EXPECT_EQ(history.TakeoverFloor(19, 0), 300u);
    EXPECT_EQ(history.TakeoverFloor(7, 0), 0u);
    for (auto* writer : {&main, &secondary}) {
      EXPECT_EQ(writer->last_visible_sequence.load(), 0u);
      EXPECT_EQ(writer->last_assigned_sequence, 1u);
      Enqueue(*writer, 1, complete);
      ASSERT_EQ(writer->queue.size(), 2u);
      EXPECT_EQ(writer->queue.back().writer->sequence_start, 2u);
      CompletePrefix(*writer, Status::OK(), 2, 0);
      EXPECT_EQ(writer->last_visible_sequence.load(), 2u);
    }
  }

  static void CheckMixedQueue() NO_THREAD_SAFETY_ANALYSIS {
    Context context(7);
    context.sequence_initialized = true;
    std::vector<int> completions;
    auto submit = [&](int index) {
      Enqueue(context, index, [&, index](const Status& status) {
        EXPECT_TRUE(status.ok());
        if (context.admission_mu.TryLock()) {
          EXPECT_EQ(context.active_head, nullptr);
          context.admission_mu.Unlock();
        } else {
          ADD_FAILURE() << "completion ran under the admission lock";
        }
        completions.push_back(index);
      });
    };

    for (int i = 0; i < 12; ++i) submit(i);
    Writer flush;
    {
      MutexLock lock(&context.admission_mu);
      context.queue.emplace_back(&flush);
      EXPECT_FALSE(context.queue.back().owned);
      EXPECT_EQ(context.last_assigned_sequence, 12u);
    }
    submit(12);
    Writer sync;
    WriteBatch local;
    local.Put("local", "value");
    sync.batch = &local;
    {
      MutexLock lock(&context.admission_mu);
      ASSERT_TRUE(
          DBImpl::ReserveWriteSequenceLocked(context, &sync, &local).ok());
      context.queue.emplace_back(&sync);
    }

    EXPECT_TRUE(completions.empty());
    CompletePrefix(context, Status::OK(), 12, 3);
    EXPECT_EQ(completions.size(), 12u);
    EXPECT_EQ(context.last_visible_sequence.load(std::memory_order_acquire),
              12u);
    CompletePrefix(context, Status::OK(), 0, 2);
    EXPECT_EQ(completions.size(), 12u);
    CompletePrefix(context, Status::OK(), 2, 0);
    EXPECT_TRUE(sync.done);
    EXPECT_TRUE(sync.status.ok());
    EXPECT_EQ(context.last_visible_sequence.load(std::memory_order_acquire),
              14u);
    EXPECT_EQ(completions,
              (std::vector<int>{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12}));
  }

  static void CheckCutoffAndShutdown() NO_THREAD_SAFETY_ANALYSIS {
    Context old(7);
    old.prepared_successor = std::make_shared<Context>(8);
    auto& next = *old.prepared_successor;
    next.shard = std::make_shared<ShardRoutingDelta>(
        ShardRouteEntry{0, 0, "", "", 8}.RoutingDelta());
    old.sequence_initialized = true;
    next.sequence_initialized = true;
    std::latch wal_started(1);
    std::latch finish_wal(1);
    const auto wal_error = Status::IOError("WAL append failed");
    std::atomic<int> completions{0};
    Enqueue(old, 0, [&](const Status& status) {
      EXPECT_EQ(status.ToString(), wal_error.ToString());
      EXPECT_EQ(old.last_visible_sequence.load(std::memory_order_acquire), 0u);
      if (old.admission_mu.TryLock()) {
        old.admission_mu.Unlock();
      } else {
        ADD_FAILURE() << "completion ran under the admission lock";
      }
      ++completions;
    });
    {
      MutexLock lock(&old.admission_mu);
      old.runner = std::thread([&] {
        old.admission_mu.Lock();
        auto& head = *old.queue.front().writer;
        old.active_head = &head;
        old.admission_mu.Unlock();
        wal_started.count_down();
        finish_wal.wait();
        old.admission_mu.Lock();
        EXPECT_EQ(head.sequence_start, 1u);
        auto completed =
            DBImpl::RetireWriteGroupLocked(old, head, &head, wal_error);
        old.admission_mu.Unlock();
        DBImpl::CompleteDispatchedWrites(std::move(completed));
      });
    }
    wal_started.wait();
    uint64_t highest = 0;
    EXPECT_TRUE(old.SealAdmission(9, &highest).IsInvalidArgument());
    EXPECT_TRUE(old.SealAdmission(8, &highest).ok());
    EXPECT_EQ(highest, 1u);
    EXPECT_TRUE(old.SealAdmission(8, &highest).ok());
    EXPECT_EQ(highest, 1u);
    Enqueue(old, 1, [](const Status& status) {
      EXPECT_TRUE(status.IsStaleShardEpoch());
    });
    {
      MutexLock lock(&next.admission_mu);
      next.last_assigned_sequence = 1;
      next.PublishVisibleSequence(1);
    }
    Enqueue(next, 2, [&](const Status& status) {
      EXPECT_TRUE(status.ok());
      ++completions;
    });
    CompletePrefix(next, Status::OK(), 1, 0);
    EXPECT_EQ(completions.load(), 1);

    auto stop = std::async(std::launch::async,
                           [&] { DBImpl::StopDispatchedWriteLane(old); });
    {
      MutexLock lock(&old.admission_mu);
      while (!old.admission_stopping) old.admission_cv.Wait();
      EXPECT_NE(old.active_head, nullptr);
    }
    Enqueue(old, 3, [](const Status& status) {
      EXPECT_TRUE(status.IsUnavailableView());
    });
    EXPECT_EQ(stop.wait_for(std::chrono::seconds(0)),
              std::future_status::timeout);
    finish_wal.count_down();
    stop.get();
    EXPECT_EQ(completions.load(), 2);
    EXPECT_TRUE(old.queue.empty());
    EXPECT_EQ(old.active_head, nullptr);
    EXPECT_EQ(old.last_visible_sequence.load(std::memory_order_acquire), 0u);
    EXPECT_EQ(next.last_visible_sequence.load(std::memory_order_acquire), 2u);
  }
};

TEST(DispatchedWriterQueueTest, RecoveryPreservesHealthyQueuedSequences) {
  DispatchedWriterQueueTestPeer::CheckRecoveryIsolation();
}

TEST(DispatchedWriterQueueTest, GroupsAsyncAndSyncWritesAcrossAFlushBarrier) {
  DispatchedWriterQueueTestPeer::CheckMixedQueue();
}

TEST(DispatchedWriterQueueTest, DrainsActiveOldWriterDuringShutdown) {
  DispatchedWriterQueueTestPeer::CheckCutoffAndShutdown();
}

}  // namespace leveldb

int main(int argc, char** argv) {
  testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
