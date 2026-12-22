#include "db/db_impl.h"
#include "db/tombstone_gc.h"
#include "db/version_set.h"
#include "db/write_rpc_status.h"
#include "gtest/gtest.h"
#include "util/mutexlock.h"

namespace leveldb {
using namespace std::chrono_literals;

TEST(SessionLease, LateTrafficCannotReopen) {
  SessionLeases leases;
  const SessionLeases::Time start{};
  ASSERT_TRUE(leases.Open(1, 10, start));
  ASSERT_TRUE(leases.Renew(1, start + 5ms));
  ASSERT_TRUE(leases.Open(2, 100, start));
  EXPECT_FALSE(leases.Renew(1, start + 15ms));
  std::vector<uint64_t> expired;
  EXPECT_EQ(leases.Sweep(start + 15ms, &expired), start + 100ms);
  EXPECT_EQ(expired, std::vector<uint64_t>{1});
  EXPECT_FALSE(leases.Close(1));
  EXPECT_FALSE(leases.Open(1, 30, start + 16ms));
  EXPECT_TRUE(leases.Close(2));
  EXPECT_FALSE(leases.Renew(2, start + 16ms));
  for (int i = 3; i < 4100; ++i) {
    ASSERT_TRUE(leases.Open(i, 1, start));
    ASSERT_TRUE(leases.Close(i));
  }
  EXPECT_FALSE(leases.Renew(1, start + 17ms));
  EXPECT_FALSE(leases.Close(1));
}

struct SessionLeaseTestPeer {
  static void Expire(bool scanning) {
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
    RpcObjectRegistry objects(42);
    SessionLeases leases;
    const SessionLeases::Time now{};
    ASSERT_TRUE(leases.Open(7, 10, now));
    SnapshotList snapshots;
    auto* other = snapshots.New(99);
    auto* pin = new DBImpl::OwnerSnapshotPin{7, 1, 2, snapshots.New(0)};
    objects.Register(pin, RpcObjectKind::kSnapshot, 7);
    const auto history = [&] {
      TombstoneGcState state;
      auto decide = [&](uint64_t sequence) {
        InternalKey key("k", sequence, kTypeValue);
        return DecideTombstoneGc(&state, {}, key.Encode(),
                                 {"k", sequence, kTypeValue},
                                 BytewiseComparator(), true, cmp, false,
                                 snapshots.oldest()->sequence_number());
      };
      EXPECT_EQ(KeyDecision::kKeep, decide(45));
      return decide(32);
    };
    EXPECT_EQ(history(), KeyDecision::kKeep);
    auto* registered = new DBImpl::ScanIterator;
    registered->session_id = 7;
    registered->iter.reset(NewEmptyIterator());
    versions.current()->Ref();
    registered->iter->RegisterCleanup(
        [](void* p, void*) { static_cast<Version*>(p)->Unref(); },
        versions.current(), nullptr);
    auto handle = objects.Register(registered, RpcObjectKind::kIterator, 7);
    files.gc_meta.vt_seq = 8;
    versions.InstallFailoverFileset(files);
    ASSERT_EQ(5u, versions.MinLiveVersionGcSeqLocked(1, 2));
    {
      DBImpl::ScanIterator page;
      if (scanning) {
        ASSERT_TRUE(
            objects.WithLive(handle, RpcObjectKind::kIterator, [&](void* slot) {
              page = std::move(*static_cast<DBImpl::ScanIterator*>(slot));
            }));
      }
      std::vector<uint64_t> expired;
      leases.Sweep(now + 10ms, &expired);
      ASSERT_EQ(expired, std::vector<uint64_t>{7});
      for (auto* cursor :
           objects.TakeBySession(expired.front(), RpcObjectKind::kIterator)) {
        delete static_cast<DBImpl::ScanIterator*>(cursor);
      }
      DBImpl::OwnerSnapshotPin::Reclaim(objects, snapshots, expired.front());
      EXPECT_EQ(history(), KeyDecision::kDrop);
      if (scanning) {
        EXPECT_EQ(5u, versions.MinLiveVersionGcSeqLocked(1, 2));
        ScanReply reply;
        reply.add_key_value_pair_list()->set_key("k");
        DBImpl::FinishScan(objects, handle, page, true,
                           leases.Active(7, now + 10ms), &reply);
        EXPECT_TRUE(GetWriteRpcDbStatus(reply).IsUnavailableView());
        EXPECT_FALSE(reply.has_more());
        EXPECT_EQ(reply.key_value_pair_list_size(), 0);
      }
    }
    EXPECT_EQ(8u, versions.MinLiveVersionGcSeqLocked(1, 2));
    EXPECT_EQ(nullptr, objects.Lookup(handle, RpcObjectKind::kIterator));
    snapshots.Delete(other);
  }
};

TEST(SessionLease, AbandonedPinsReleaseHistoryAndVersion) {
  SessionLeaseTestPeer::Expire(false);
}

TEST(SessionLease, ExpiryDuringPageDoesNotRestoreCursor) {
  SessionLeaseTestPeer::Expire(true);
}
}  // namespace leveldb

int main(int argc, char** argv) {
  testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
