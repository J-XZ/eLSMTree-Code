#include "distributed_env_util/xz_rpc_workers.h"
#include "gtest/gtest.h"
#include "table/two_level_iterator.h"

#include <memory>
#include <vector>

namespace spdk_env {
namespace {

struct CallbackCounts {
  int success = 0;
  int error = 0;
  ibv_wc_status status = IBV_WC_SUCCESS;

  static void Success(void* arg) {
    ++static_cast<CallbackCounts*>(arg)->success;
  }

  static void Error(void* arg, ibv_wc_status status) {
    auto* counts = static_cast<CallbackCounts*>(arg);
    ++counts->error;
    counts->status = status;
  }
};

template <typename Doorbell, typename Request>
void ExpectMovedRequestDispatch(Request request, CallbackCounts* counts) {
  std::vector<Request> requests;
  requests.emplace_back(std::move(request));
  requests.reserve(requests.capacity() + 1);

  uint64_t wr_id = 0;
  ibv_context context{};
  context.ops.post_send = [](ibv_qp* qp, ibv_send_wr* wr, ibv_send_wr**) {
    *static_cast<uint64_t*>(qp->qp_context) = wr->wr_id;
    return 0;
  };
  ibv_qp qp{};
  qp.context = &context;
  qp.qp_context = &wr_id;
  Doorbell doorbell;
  doorbell.AppendWork(requests.front());
  auto state = std::make_shared<XzQpState>();
  state->qp = &qp;
  doorbell.SendDoorbell(state);

  auto* req = static_cast<GenerageCompleteRequest*>(&requests.front());
  ASSERT_EQ(wr_id, reinterpret_cast<uint64_t>(req));
  HandleXzdkWcError(reinterpret_cast<GenerageCompleteRequest*>(wr_id),
                    IBV_WC_RETRY_EXC_ERR);
  EXPECT_EQ(counts->error, 1);
  EXPECT_EQ(counts->status, IBV_WC_RETRY_EXC_ERR);
  EXPECT_EQ(counts->success, 0);

  req->CallBack();
  EXPECT_EQ(counts->success, 1);
  EXPECT_EQ(counts->error, 1);
}

TEST(XzRpcErrorHandlingTest, WorkCompletionDispatchSurvivesMoves) {
  char buffer = 0;
  const XzDKClient::Memory memory(&buffer, sizeof(buffer), 0, nullptr);
  CallbackCounts read;
  ExpectMovedRequestDispatch<MultiXzIbvRdmaReadRequestWrap>(
      XzDKClient::BuildOneRdmaReadRequest(memory, 0, sizeof(buffer), 0,
                                          CallbackCounts::Success, &read,
                                          CallbackCounts::Error),
      &read);
  CallbackCounts send;
  ExpectMovedRequestDispatch<XzIbMultiSendRequestWrap>(
      XzDKClient::BuildOneSendRequest(memory, CallbackCounts::Success, &send,
                                      CallbackCounts::Error),
      &send);
  CallbackCounts write;
  ExpectMovedRequestDispatch<MultiXzIbvRdmaWriteRequestWrap>(
      XzDKClient::BuildOneRdmaWriteRequest(memory, 0, sizeof(buffer), 0,
                                           CallbackCounts::Success, &write,
                                           CallbackCounts::Error),
      &write);
}

TEST(XzRpcErrorHandlingTest, FailedReceiveIsSkippedAndCleanupOnlySendRuns) {
  CallbackCounts receive;
  XzIbReceiveRequestWrap request(XzIbMultiSgeWrap(1), CallbackCounts::Success,
                                 &receive);
  HandleXzdkWcError(nullptr, IBV_WC_WR_FLUSH_ERR);
  HandleXzdkWcError(&request, IBV_WC_WR_FLUSH_ERR);
  EXPECT_EQ(receive.success, 0);
  request.CallBack();
  EXPECT_EQ(receive.success, 1);

  CallbackCounts cleanup;
  XzIbvSendRequestWrap send(XzIbMultiSgeWrap(1), CallbackCounts::Success,
                            &cleanup);
  HandleXzdkWcError(&send, IBV_WC_WR_FLUSH_ERR);
  EXPECT_EQ(cleanup.success, 1);
}

using ReadRequestContext = ReadTaskContext::ReadRequestContext;

TEST(XzRpcErrorHandlingTest, SuccessfulReadAdvancesOnlyCompletedPrefix) {
  ReadRequestContext read(3);
  read.SetEachReadElemRemoteSignalAddr({11, 22, 33});
  read.CompleteSegments(2, 1, ReadRequestContext::kReadOk);
  int last = 0;
  int current = 0;
  read.ProcessReadRequest(&last, &current);
  EXPECT_EQ(last, -1);
  EXPECT_EQ(current, -1);
  EXPECT_FALSE(read.ReadyToRelease());

  read.CompleteSegments(0, 2, ReadRequestContext::kReadOk);
  read.ProcessReadRequest(&last, &current);
  EXPECT_EQ(last, -1);
  EXPECT_EQ(current, 2);
  EXPECT_TRUE(read.TakeFailedSignalAddrs().empty());
  EXPECT_TRUE(read.ReadyToRelease());
}

TEST(XzRpcErrorHandlingTest, FailedReadNotifiesSuffixOnceAndWaitsForAllIo) {
  ReadRequestContext read(5);
  read.SetEachReadElemRemoteSignalAddr({11, 22, 33, 44, 55});
  read.CompleteSegments(0, 1, ReadRequestContext::kReadOk);
  read.CompleteSegments(2, 2, ReadRequestContext::kReadFailed);
  int last = 0;
  int current = 0;
  read.ProcessReadRequest(&last, &current);
  EXPECT_EQ(last, -1);
  EXPECT_EQ(current, 0);
  EXPECT_EQ(read.TakeFailedSignalAddrs(),
            (std::vector<uint64_t>{22, 33, 44, 55}));
  EXPECT_FALSE(read.ReadyToRelease());

  read.CompleteSegments(1, 1, ReadRequestContext::kReadOk);
  read.ProcessReadRequest(&last, &current);
  EXPECT_EQ(last, 0);
  EXPECT_EQ(current, 0);
  EXPECT_TRUE(read.TakeFailedSignalAddrs().empty());
  EXPECT_FALSE(read.ReadyToRelease());

  read.CompleteSegments(4, 1, ReadRequestContext::kReadOk);
  EXPECT_TRUE(read.ReadyToRelease());
}

TEST(XzRpcErrorHandlingTest, FailedFirstSegmentPublishesNoPrefix) {
  ReadRequestContext read(2);
  read.SetEachReadElemRemoteSignalAddr({11, 22});
  read.CompleteSegments(0, 1, ReadRequestContext::kReadFailed);
  int last = 0;
  int current = 0;
  read.ProcessReadRequest(&last, &current);
  EXPECT_EQ(last, -1);
  EXPECT_EQ(current, -1);
  EXPECT_EQ(read.TakeFailedSignalAddrs(), (std::vector<uint64_t>{11, 22}));
  EXPECT_FALSE(read.ReadyToRelease());

  read.CompleteSegments(1, 1, ReadRequestContext::kReadOk);
  read.ProcessReadRequest(&last, &current);
  EXPECT_EQ(current, -1);
  EXPECT_TRUE(read.TakeFailedSignalAddrs().empty());
  EXPECT_TRUE(read.ReadyToRelease());
}

}  // namespace
}  // namespace spdk_env

namespace leveldb {
namespace {

class SingleEntryIterator : public Iterator {
 public:
  explicit SingleEntryIterator(Status end_status = Status::OK())
      : end_status_(std::move(end_status)) {}

  bool Valid() const override { return valid_; }
  void SeekToFirst() override { valid_ = true; }
  void SeekToLast() override { SeekToFirst(); }
  void Seek(const Slice&) override { SeekToFirst(); }
  void Next() override { valid_ = false; }
  void Prev() override { valid_ = false; }
  Slice key() const override { return "key"; }
  Slice value() override { return "value"; }
  Status status() const override { return valid_ ? Status::OK() : end_status_; }

 private:
  Status end_status_;
  bool valid_ = true;
};

Iterator* OpenFailingDataBlock(void* arg, const ReadOptions&, const Slice&) {
  return new SingleEntryIterator(*static_cast<const Status*>(arg));
}

TEST(XzRpcErrorHandlingTest, TwoLevelIteratorReportsDataBlockErrorAtEnd) {
  auto error = Status::Corruption("data block");
  std::unique_ptr<Iterator> iter(
      NewTwoLevelIterator(new SingleEntryIterator, OpenFailingDataBlock, &error,
                          ReadOptions{}, nullptr, nullptr, -1, nullptr));
  iter->SeekToFirst();
  ASSERT_TRUE(iter->Valid());
  iter->Next();
  EXPECT_FALSE(iter->Valid());
  EXPECT_EQ(iter->status().ToString(), error.ToString());
}

}  // namespace

class TwoLevelIteratorScanTest : public testing::Test {
 protected:
  void SetScanIterator(TwoLevelIterator& outer, Iterator* scan) {
    outer.ScanIt.reset(scan);
  }
};

TEST_F(TwoLevelIteratorScanTest, ReportsNestedScanErrorAtEnd) {
  auto error = Status::IOError("prefetch read failed");
  auto* scan =
      NewTwoLevelIterator(new SingleEntryIterator, OpenFailingDataBlock, &error,
                          ReadOptions{}, nullptr, nullptr, -1, nullptr);
  TwoLevelIterator outer(NewEmptyIterator(), nullptr, nullptr, ReadOptions{},
                         nullptr, nullptr, -1, nullptr);
  SetScanIterator(outer, scan);
  scan->SeekToFirst();
  ASSERT_TRUE(outer.Valid());
  outer.Next();
  EXPECT_FALSE(outer.Valid());
  EXPECT_EQ(outer.status().ToString(), error.ToString());
}

}  // namespace leveldb

int main(int argc, char** argv) {
  testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
