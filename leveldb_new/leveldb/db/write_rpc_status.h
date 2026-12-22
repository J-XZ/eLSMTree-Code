#ifndef STORAGE_LEVELDB_DB_WRITE_RPC_STATUS_H_
#define STORAGE_LEVELDB_DB_WRITE_RPC_STATUS_H_

#include "leveldb/status.h"
#include "xzxz.pb.h"

namespace leveldb {

inline RpcErrorCode WriteRpcErrorCode(const Status& status) {
  if (status.ok()) return RPC_OK;
  if (status.IsStaleShardEpoch()) return RPC_STALE_SHARD_EPOCH;
  if (status.IsUnavailableView()) return RPC_UNAVAILABLE_VIEW;
  if (status.IsOutcomeUnknown()) return RPC_OUTCOME_UNKNOWN;
  if (status.IsNotFound()) return RPC_NOT_FOUND;
  if (status.IsInvalidArgument()) return RPC_INVALID_ARGUMENT;
  if (status.IsAborted()) return RPC_ABORTED;
  if (status.IsCorruption()) return RPC_CORRUPTION;
  if (status.IsNotSupportedError()) return RPC_NOT_SUPPORTED;
  if (status.IsNoSpace()) return RPC_NO_SPACE;
  return RPC_IO_ERROR;
}

template <typename Reply>
void SetWriteRpcDbStatus(Reply* reply, const Status& status) {
  reply->set_code(WriteRpcErrorCode(status));
  if (status.ok()) {
    reply->clear_message();
    return;
  }
  const Slice message = status.message();
  reply->set_message(message.data(), message.size());
}

template <typename Reply>
void SetShardRpcStatus(Reply* reply, const Status& status,
                       const ShardRoutingDelta* shard) {
  SetWriteRpcDbStatus(reply, status);
  if (!status.IsStaleShardEpoch() || !shard) return;
  if (shard->has_target_generation() || shard->has_target_shard_epoch()) {
    if (!shard->has_responding_node_id() || !shard->has_responding_boot_inc() ||
        !shard->responding_boot_inc() || !shard->has_target_generation() ||
        !shard->target_generation() || !shard->has_target_shard_epoch() ||
        shard->target_shard_epoch() <= shard->shard_epoch() ||
        (!shard->max_key_not_include().empty() &&
         shard->min_key_include() >= shard->max_key_not_include())) {
      reply->set_code(RPC_OUTCOME_UNKNOWN);
      return;
    }
    reply->set_code(RPC_SHARD_SEALING_NOT_APPLIED);
  }
  *reply->mutable_routing_delta() = *shard;
}

template <typename Reply>
Status GetWriteRpcDbStatus(const Reply& reply) {
  const Slice message(reply.message());
  switch (reply.code()) {
    case RPC_OK:
      return Status::OK();
    case RPC_STALE_SHARD_EPOCH:
      return Status::StaleShardEpoch(message);
    case RPC_UNAVAILABLE_VIEW:
      return Status::UnavailableView(message);
    case RPC_SHARD_SEALING_NOT_APPLIED:
    case RPC_OUTCOME_UNKNOWN:
      return Status::OutcomeUnknown(message);
    case RPC_NOT_FOUND:
      return Status::NotFound(message);
    case RPC_INVALID_ARGUMENT:
      return Status::InvalidArgument(message);
    case RPC_IO_ERROR:
      return Status::IOError(message);
    case RPC_ABORTED:
      return Status::Aborted(message);
    case RPC_CORRUPTION:
      return Status::Corruption(message);
    case RPC_NOT_SUPPORTED:
      return Status::NotSupported(message);
    case RPC_NO_SPACE:
      return Status::NoSpace(message);
    default:
      return Status::Corruption(
          "unknown write RPC error code " + std::to_string(reply.code()),
          message);
  }
}

}  // namespace leveldb

#endif  // STORAGE_LEVELDB_DB_WRITE_RPC_STATUS_H_
