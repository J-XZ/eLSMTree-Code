#include "db/write_rpc_status.h"

#include "gtest/gtest.h"
#include "leveldb/status.h"
#include "xzxz.pb.h"

namespace leveldb {
namespace {

template <typename Reply>
void ExpectRoundTrip(const Status& original, RpcErrorCode code) {
  Reply reply;
  SetWriteRpcDbStatus(&reply, original);
  EXPECT_EQ(code, reply.code());
  EXPECT_EQ(original.message().ToString(), reply.message());

  Reply received;
  ASSERT_TRUE(received.ParseFromString(reply.SerializeAsString()));
  const Status decoded = GetWriteRpcDbStatus(received);
  EXPECT_EQ(original.ToString(), decoded.ToString());
  if (code == RPC_IO_ERROR) EXPECT_TRUE(decoded.IsIOError());
}

TEST(WriteRpcStatusTest, DefaultReplyDecodesAsOk) {
  EXPECT_TRUE(GetWriteRpcDbStatus(PutReply{}).ok());
  EXPECT_TRUE(GetWriteRpcDbStatus(DeleteReply{}).ok());
}

TEST(WriteRpcStatusTest, PreservesCodesAndDiagnosticMessages) {
  const std::pair<Status, RpcErrorCode> cases[] = {
      {Status::OK(), RPC_OK},
      {Status::StaleShardEpoch("epoch 5 is sealed"), RPC_STALE_SHARD_EPOCH},
      {Status::UnavailableView("writer is initializing"), RPC_UNAVAILABLE_VIEW},
      {Status::OutcomeUnknown("write failed", "reply lost"),
       RPC_OUTCOME_UNKNOWN},
      {Status::NotFound("key"), RPC_NOT_FOUND},
      {Status::InvalidArgument("empty batch"), RPC_INVALID_ARGUMENT},
      {Status::IOError("WAL", "append failed"), RPC_IO_ERROR},
      {Status::Aborted("cancelled"), RPC_ABORTED},
      {Status::Corruption(Slice("sst\0bytes", 9)), RPC_CORRUPTION},
      {Status::NotSupported("sync write"), RPC_NOT_SUPPORTED},
      {Status::NoSpace("WAL allocation"), RPC_NO_SPACE},
  };
  for (const auto& [status, code] : cases) {
    ExpectRoundTrip<PutReply>(status, code);
    ExpectRoundTrip<DeleteReply>(status, code);
  }
}

TEST(WriteRpcStatusTest, OnlyCompleteRejectionCanEncodeSealing) {
  ShardRoutingDelta shard;
  shard.set_min_key_include("a");
  shard.set_max_key_not_include("m");
  shard.set_responding_node_id(0);
  shard.set_responding_boot_inc(13);
  shard.set_target_generation(7);
  shard.set_target_shard_epoch(2);
  const auto rejected = Status::StaleShardEpoch("sealed");
  PutReply put;
  SetShardRpcStatus(&put, rejected, &shard);
  PutReply received;
  ASSERT_TRUE(received.ParseFromString(put.SerializeAsString()));
  EXPECT_EQ(received.code(), RPC_SHARD_SEALING_NOT_APPLIED);
  EXPECT_EQ(static_cast<int>(received.code()), 11);
  EXPECT_EQ(received.routing_delta().SerializeAsString(),
            shard.SerializeAsString());
  EXPECT_TRUE(GetWriteRpcDbStatus(received).IsOutcomeUnknown());
  received.clear_routing_delta();
  EXPECT_TRUE(GetWriteRpcDbStatus(received).IsOutcomeUnknown());

  for (const auto& status : {Status::OK(), Status::OutcomeUnknown("lost")}) {
    DeleteReply reply;
    SetShardRpcStatus(&reply, status, &shard);
    EXPECT_EQ(reply.code(), WriteRpcErrorCode(status));
    EXPECT_FALSE(reply.has_routing_delta());
  }
  for (int i = 0; i < 8; ++i) {
    auto invalid = shard;
    switch (i) {
      case 0:
        invalid.clear_responding_node_id();
        break;
      case 1:
        invalid.clear_responding_boot_inc();
        break;
      case 2:
        invalid.clear_target_generation();
        break;
      case 3:
        invalid.clear_target_shard_epoch();
        break;
      case 4:
        invalid.set_responding_boot_inc(0);
        break;
      case 5:
        invalid.set_target_generation(0);
        break;
      case 6:
        invalid.set_shard_epoch(2);
        break;
      case 7:
        invalid.set_max_key_not_include("a");
        break;
    }
    DeleteReply reply;
    SetShardRpcStatus(&reply, rejected, &invalid);
    EXPECT_EQ(reply.code(), RPC_OUTCOME_UNKNOWN) << i;
    EXPECT_FALSE(reply.has_routing_delta()) << i;
  }
}

TEST(WriteRpcStatusTest, UnknownCodeFailsClosedWithDiagnostic) {
  PutReply reply;
  reply.set_code(static_cast<RpcErrorCode>(77));
  reply.set_message("remote detail");
  const auto status = GetWriteRpcDbStatus(reply);
  EXPECT_TRUE(status.IsCorruption());
  EXPECT_EQ(status.message().ToString(),
            "unknown write RPC error code 77: remote detail");
}

}  // namespace
}  // namespace leveldb

int main(int argc, char** argv) {
  testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
