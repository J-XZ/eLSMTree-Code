#include "db/version_edit_stream.h"

#include <deque>

#include "gtest/gtest.h"

namespace leveldb {

static OrderedVersionEdit MakeOrdered(uint64_t id, uint64_t epoch = 1) {
  OrderedVersionEdit e;
  e.epoch = epoch;
  e.edit_id = id;
  e.prev_edit_id = id == 0 ? 0 : id - 1;
  FileMetaData f;
  f.number = id + 1000;
  f.file_size = 1024;
  e.payload.new_files_.emplace_back(1, f);
  return e;
}

// Simulates the production pair: RPC handler classifies via OnReceive and
// enqueues; a single bg consumer gates through BeforeApply/AfterApplied.
class StreamModel {
 public:
  explicit StreamModel(VersionEditStream* s) : stream_(s) {}

  bool Handle(const OrderedVersionEdit& e, bool defer_only = false) {
    auto r = stream_->OnReceive(e, defer_only);
    if (r.action == VersionEditStream::Action::kEnqueue ||
        r.action == VersionEditStream::Action::kDeferOwned) {
      queue_.push_back(e);
    }
    return r.action != VersionEditStream::Action::kCacheFull;
  }

  void DrainAll() {
    // Rotate deferred heads to the back (mirrors the production bg
    // requeue); a full pass with zero progress stops the loop.
    for (bool progressed = true; progressed && !queue_.empty();) {
      progressed = false;
      size_t scanned = queue_.size();
      while (scanned-- > 0 && !queue_.empty()) {
        OrderedVersionEdit e = queue_.front();
        queue_.pop_front();
        if (stream_->BeforeApply(e.edit_id) !=
            VersionEditStream::Gate::kApply) {
          queue_.push_back(std::move(e));
          continue;
        }
        progressed = true;
        ApplyOne(e);
      }
    }
  }

  const std::vector<uint64_t>& applied() const { return applied_; }

  void ApplyOne(OrderedVersionEdit& e) {
    applied_.push_back(e.edit_id);
    std::vector<OrderedVersionEdit> drained;
    Status st = stream_->AfterApplied(e.edit_id, &drained);
    ASSERT_TRUE(st.ok());
    for (auto& d : drained) {
      applied_.push_back(d.edit_id);
      std::vector<OrderedVersionEdit> more;
      Status st2 = stream_->AfterApplied(d.edit_id, &more);
      ASSERT_TRUE(st2.ok());
      queue_.insert(queue_.end(), std::make_move_iterator(more.begin()),
                    std::make_move_iterator(more.end()));
    }
  }

 private:
  VersionEditStream* stream_;
  std::deque<OrderedVersionEdit> queue_;
  std::vector<uint64_t> applied_;
};

TEST(VersionEditStreamTest, StrictOrderApply) {
  VersionEditStream stream;
  StreamModel model(&stream);
  for (uint64_t i = 1; i <= 3; ++i) {
    ASSERT_TRUE(model.Handle(MakeOrdered(i)));
    model.DrainAll();
  }
  ASSERT_EQ(model.applied(), std::vector<uint64_t>({1, 2, 3}));
  ASSERT_EQ(stream.AppliedWatermark(), 3u);
  ASSERT_EQ(stream.CachedCount(), 0u);
}

TEST(VersionEditStreamTest, OutOfOrderCacheAndDrain) {
  VersionEditStream stream;
  StreamModel model(&stream);
  ASSERT_TRUE(model.Handle(MakeOrdered(3)));
  model.DrainAll();
  ASSERT_EQ(model.applied().size(), 0u);
  ASSERT_EQ(stream.CachedCount(), 1u);

  ASSERT_TRUE(model.Handle(MakeOrdered(1)));
  model.DrainAll();
  ASSERT_EQ(model.applied(), std::vector<uint64_t>({1}));
  ASSERT_EQ(stream.AppliedWatermark(), 1u);

  ASSERT_TRUE(model.Handle(MakeOrdered(2)));
  model.DrainAll();
  ASSERT_EQ(model.applied(), std::vector<uint64_t>({1, 2, 3}));
  ASSERT_EQ(stream.AppliedWatermark(), 3u);
  ASSERT_EQ(stream.CachedCount(), 0u);
}

TEST(VersionEditStreamTest, DuplicateDropped) {
  VersionEditStream stream;
  StreamModel model(&stream);
  ASSERT_TRUE(model.Handle(MakeOrdered(1)));
  model.DrainAll();
  ASSERT_TRUE(model.Handle(MakeOrdered(1)));
  model.DrainAll();
  ASSERT_EQ(model.applied().size(), 1u);
  ASSERT_EQ(stream.AppliedWatermark(), 1u);
}

TEST(VersionEditStreamTest, InflightRetryDoesNotDoubleEnqueue) {
  VersionEditStream stream;
  StreamModel model(&stream);
  ASSERT_TRUE(model.Handle(MakeOrdered(1)));
  ASSERT_TRUE(model.Handle(MakeOrdered(1)));
  model.DrainAll();
  ASSERT_EQ(model.applied(), std::vector<uint64_t>({1}));
}

TEST(VersionEditStreamTest, DeferOwnedKeepsOwnershipWithoutCache) {
  // copy-group mode: future ids are owned but not cached; the payload
  // stays with the caller's queue and the bg gate enforces order.
  VersionEditStream stream;
  StreamModel model(&stream);
  ASSERT_TRUE(model.Handle(MakeOrdered(3), /*defer_only=*/true));
  model.DrainAll();
  ASSERT_EQ(model.applied().size(), 0u);
  ASSERT_EQ(stream.CachedCount(), 0u);
  ASSERT_TRUE(model.Handle(MakeOrdered(1)));
  ASSERT_TRUE(model.Handle(MakeOrdered(2), /*defer_only=*/true));
  model.DrainAll();
  ASSERT_EQ(model.applied(), std::vector<uint64_t>({1, 2, 3}));
  ASSERT_EQ(stream.AppliedWatermark(), 3u);
}

TEST(VersionEditStreamTest, CacheBoundedBackpressureNotSilentGrowth) {
  VersionEditStream stream;
  StreamModel model(&stream);
  for (size_t i = 0; i < VersionEditStream::kMaxCache; ++i) {
    ASSERT_TRUE(model.Handle(MakeOrdered(2 + i)));
  }
  ASSERT_EQ(stream.CachedCount(), VersionEditStream::kMaxCache);
  ASSERT_FALSE(
      model.Handle(MakeOrdered(2 + VersionEditStream::kMaxCache + 10)));
  ASSERT_EQ(stream.CachedCount(), VersionEditStream::kMaxCache);
  ASSERT_TRUE(model.Handle(MakeOrdered(1)));
  model.DrainAll();
  ASSERT_EQ(stream.AppliedWatermark(),
            1 + VersionEditStream::kMaxCache - 1 + 1);
  ASSERT_EQ(stream.CachedCount(), 0u);
}

TEST(VersionEditStreamTest, EpochAdoptionResetsWatermark) {
  VersionEditStream stream;
  StreamModel model(&stream);
  for (uint64_t i = 1; i <= 2; ++i) {
    ASSERT_TRUE(model.Handle(MakeOrdered(i, 1)));
  }
  model.DrainAll();
  ASSERT_EQ(stream.Epoch(), 1u);
  ASSERT_EQ(stream.AppliedWatermark(), 2u);

  ASSERT_TRUE(model.Handle(MakeOrdered(3, 0)));  // stale epoch dropped
  ASSERT_EQ(stream.AppliedWatermark(), 2u);

  // newer epoch with a mid-stream id: adopt, reset, cache until repair
  ASSERT_TRUE(model.Handle(MakeOrdered(2, 2)));
  ASSERT_EQ(stream.Epoch(), 2u);
  ASSERT_EQ(stream.AppliedWatermark(), 0u);
  ASSERT_EQ(stream.CachedCount(), 1u);

  ASSERT_TRUE(model.Handle(MakeOrdered(1, 2)));
  model.DrainAll();
  ASSERT_EQ(stream.AppliedWatermark(), 2u);
  ASSERT_EQ(stream.CachedCount(), 0u);
}

TEST(VersionEditStreamTest, SetEpochAndWatermarkForJoin) {
  VersionEditStream stream;
  StreamModel warm(&stream);
  for (uint64_t i = 1; i <= 5; ++i) {
    ASSERT_TRUE(warm.Handle(MakeOrdered(i, 3)));
  }
  warm.DrainAll();
  ASSERT_EQ(stream.AppliedWatermark(), 5u);

  stream.SetEpochAndWatermark(7, 41);
  ASSERT_EQ(stream.Epoch(), 7u);
  ASSERT_EQ(stream.AppliedWatermark(), 41u);

  StreamModel model(&stream);
  ASSERT_TRUE(model.Handle(MakeOrdered(41, 7)));  // duplicate of wm
  ASSERT_TRUE(model.Handle(MakeOrdered(42, 7)));
  model.DrainAll();
  ASSERT_EQ(model.applied(), std::vector<uint64_t>({42}));
}

TEST(VersionEditStreamTest, EpochBumpReturnsDroppedCache) {
  VersionEditStream stream;
  OrderedVersionEdit cached = MakeOrdered(3, 1);
  cached.payload.remote_version = RpcObjectHandle{1, 9, 1};
  auto r1 = stream.OnReceive(cached);
  ASSERT_EQ(r1.action, VersionEditStream::Action::kCached);
  ASSERT_EQ(stream.CachedCount(), 1u);

  OrderedVersionEdit next = MakeOrdered(1, 2);
  next.payload.remote_version = RpcObjectHandle{2, 1, 1};
  auto r2 = stream.OnReceive(next);
  ASSERT_EQ(r2.action, VersionEditStream::Action::kEnqueue);
  ASSERT_EQ(r2.dropped_cache.size(), 1u);
  EXPECT_EQ(r2.dropped_cache[0].payload.remote_version.id, 9u);
  EXPECT_EQ(stream.CachedCount(), 0u);
}

TEST(VersionEditStreamTest, FreezeDropMustOnApplyFailedOrResendIsDuplicate) {
  VersionEditStream stream;
  OrderedVersionEdit e1 = MakeOrdered(1);
  ASSERT_EQ(stream.OnReceive(e1, /*defer_only=*/true).action,
            VersionEditStream::Action::kEnqueue);
  // Freeze drop without AfterApplied: pending_ still owns id 1.
  ASSERT_EQ(stream.OnReceive(e1, /*defer_only=*/true).action,
            VersionEditStream::Action::kDuplicate);
  ASSERT_EQ(stream.BeforeApply(2), VersionEditStream::Gate::kDefer);
  stream.OnApplyFailed(1);
  EXPECT_EQ(stream.AppliedWatermark(), 0u);
  ASSERT_EQ(stream.OnReceive(e1, /*defer_only=*/true).action,
            VersionEditStream::Action::kEnqueue);
  ASSERT_EQ(stream.BeforeApply(1), VersionEditStream::Gate::kApply);
  std::vector<OrderedVersionEdit> drained;
  ASSERT_TRUE(stream.AfterApplied(1, &drained).ok());
  ASSERT_EQ(stream.AppliedWatermark(), 1u);
  OrderedVersionEdit e2 = MakeOrdered(2);
  ASSERT_EQ(stream.OnReceive(e2, /*defer_only=*/true).action,
            VersionEditStream::Action::kEnqueue);
  ASSERT_EQ(stream.BeforeApply(2), VersionEditStream::Gate::kApply);
}

TEST(VersionEditStreamTest, NewEpochHighIdIsEnqueueAfterAdopt) {
  VersionEditStream stream;
  ASSERT_EQ(stream.OnReceive(MakeOrdered(11, 1), /*defer_only=*/true).action,
            VersionEditStream::Action::kDeferOwned);
  stream.SetEpochAndWatermark(2, 11);
  ASSERT_EQ(stream.Epoch(), 2u);
  ASSERT_EQ(stream.AppliedWatermark(), 11u);
  auto r = stream.OnReceive(MakeOrdered(12, 2), /*defer_only=*/true);
  ASSERT_EQ(r.action, VersionEditStream::Action::kEnqueue);
  ASSERT_EQ(stream.BeforeApply(12), VersionEditStream::Gate::kApply);
}

TEST(VersionEditStreamTest, LaterCopyEditCannotReplacePendingFirstEdit) {
  VersionEditStream stream;
  ASSERT_EQ(stream.OnReceive(MakeOrdered(1), true).action,
            VersionEditStream::Action::kEnqueue);
  ASSERT_EQ(stream.BeforeApply(1), VersionEditStream::Gate::kApply);
  EXPECT_EQ(stream.AppliedWatermark(), 0u);
  EXPECT_EQ(stream.OnReceive(MakeOrdered(2), true).action,
            VersionEditStream::Action::kDeferOwned);
  ASSERT_TRUE(stream.AfterApplied(1, nullptr).ok());
  ASSERT_EQ(stream.BeforeApply(2), VersionEditStream::Gate::kApply);
  ASSERT_TRUE(stream.AfterApplied(2, nullptr).ok());
  EXPECT_EQ(stream.AppliedWatermark(), 2u);
}

TEST(VersionEditStreamTest, SetEpochAndWatermarkReturnsDroppedCache) {
  VersionEditStream stream;
  OrderedVersionEdit cached = MakeOrdered(3, 1);
  cached.payload.remote_version = RpcObjectHandle{1, 4, 1};
  ASSERT_EQ(stream.OnReceive(cached).action,
            VersionEditStream::Action::kCached);
  std::vector<OrderedVersionEdit> dropped;
  stream.SetEpochAndWatermark(7, 41, &dropped);
  ASSERT_EQ(dropped.size(), 1u);
  EXPECT_EQ(dropped[0].payload.remote_version.id, 4u);
  EXPECT_EQ(stream.CachedCount(), 0u);
}

TEST(VersionEditStreamTest, DuplicateOfWatermarkPlusOneStaysPending) {
  VersionEditStream stream;
  OrderedVersionEdit e1 = MakeOrdered(1);
  ASSERT_EQ(stream.OnReceive(e1).action, VersionEditStream::Action::kEnqueue);
  auto dup = stream.OnReceive(e1);
  ASSERT_EQ(dup.action, VersionEditStream::Action::kDuplicate);
  ASSERT_EQ(dup.watermark, 0u);
  ASSERT_EQ(dup.accepted_id, 1u);
  EXPECT_TRUE(
      VersionEditStream::ShouldReenqueueOwnedPredecessor(1, dup.watermark));
  EXPECT_FALSE(
      VersionEditStream::ShouldReenqueueOwnedPredecessor(2, dup.watermark));
  EXPECT_FALSE(VersionEditStream::ShouldReenqueueOwnedPredecessor(0, 0));
  // pending_ still owns id 1: BeforeApply is kApply, not kStale.
  ASSERT_EQ(stream.BeforeApply(1), VersionEditStream::Gate::kApply);
}

}  // namespace leveldb

int main(int argc, char** argv) {
  testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
