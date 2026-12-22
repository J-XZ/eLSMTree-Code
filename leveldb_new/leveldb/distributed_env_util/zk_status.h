#pragma once

#include <zookeeper/zookeeper.h>

#include "leveldb/status.h"

namespace spdk_env {

enum class ZkSessionState { kConnected, kSuspended, kExpired };

inline leveldb::Status ZkStatusFromRc(int rc) {
  switch (rc) {
    case ZOK:
      return leveldb::Status::OK();
    case ZNONODE:
      return leveldb::Status::NotFound("zk: no node");
    case ZNODEEXISTS:
      return leveldb::Status::InvalidArgument("zk: node exists");
    case ZBADVERSION:
      return leveldb::Status::Aborted("bad version");
    case ZNOTEMPTY:
      return leveldb::Status::InvalidArgument("zk: node not empty");
    case ZCONNECTIONLOSS:
    case ZOPERATIONTIMEOUT:
      return leveldb::Status::IOError("zk: connection lost or timed out");
    case ZSESSIONEXPIRED:
    case ZSESSIONMOVED:
      return leveldb::Status::IOError("zk: session expired");
    case ZINVALIDSTATE:
      return leveldb::Status::IOError("zk: invalid handle state");
    default:
      return leveldb::Status::IOError("zk: rc", zerror(rc));
  }
}

inline ZkSessionState ZkSessionStateFromZooState(int zoo_state) {
  if (zoo_state == ZOO_CONNECTED_STATE) return ZkSessionState::kConnected;
  if (zoo_state == ZOO_EXPIRED_SESSION_STATE ||
      zoo_state == ZOO_AUTH_FAILED_STATE) {
    return ZkSessionState::kExpired;
  }
  return ZkSessionState::kSuspended;
}

}  // namespace spdk_env
