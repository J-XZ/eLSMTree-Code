#pragma once

#include "db/cluster_join.h"
#include "xzxz.pb.h"

#include <cstdint>
#include <string>
#include <utility>

namespace spdk_env {

struct BlockGrant {
  leveldb::ProcessIdentity owner;
  uint64_t id = 0;
  uint64_t capability = 0;
  uint64_t generation = 0;

  bool operator==(const BlockGrant& other) const {
    return owner == other.owner && id == other.id &&
           capability == other.capability && generation == other.generation;
  }
};

struct BlockReturnExtent {
  uint64_t start;
  uint64_t count;
  BlockGrant grant;
};

inline leveldb::ProcessIdentity DecodeProcessIdentity(
    const ProcessIdentityPb& pb) {
  return {pb.physical_node_id(), pb.boot_inc()};
}

inline void EncodeProcessIdentity(leveldb::ProcessIdentity identity,
                                  ProcessIdentityPb* pb) {
  pb->set_physical_node_id(identity.physical_node_id);
  pb->set_boot_inc(identity.boot_inc);
}

inline BlockGrant DecodeBlockGrant(const BlockGrantPb& pb) {
  return {DecodeProcessIdentity(pb.owner()), pb.id(), pb.capability(),
          pb.allocator_generation()};
}

inline void EncodeBlockGrant(const BlockGrant& grant, BlockGrantPb* pb) {
  EncodeProcessIdentity(grant.owner, pb->mutable_owner());
  pb->set_id(grant.id);
  pb->set_capability(grant.capability);
  pb->set_allocator_generation(grant.generation);
}

inline BlockReturnExtent DecodeBlockReturnExtent(
    const BlockReturnExtentPb& pb) {
  return {pb.start(), pb.count(), DecodeBlockGrant(pb.grant())};
}

inline void EncodeBlockReturnExtent(const BlockReturnExtent& extent,
                                    BlockReturnExtentPb* pb) {
  pb->set_start(extent.start);
  pb->set_count(extent.count);
  EncodeBlockGrant(extent.grant, pb->mutable_grant());
}

}  // namespace spdk_env
