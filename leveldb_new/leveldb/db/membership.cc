#include "db/membership.h"

#include <algorithm>
#include <sstream>

#include "db/planner_shard.h"

namespace leveldb {

bool ClusterMembership::operator==(const ClusterMembership& o) const {
  return membership_epoch == o.membership_epoch &&
         main_node_id == o.main_node_id &&
         ordered_compute_node_ids == o.ordered_compute_node_ids &&
         capability_digest == o.capability_digest;
}

std::string ComputeCapabilityDigest(
    const std::vector<uint32_t>& ordered_compute_node_ids,
    uint32_t main_node_id, uint32_t shard_count, uint32_t owner_count) {
  std::string out;
  out.reserve(32 + 4 * ordered_compute_node_ids.size());
  out += "v1 nodes=";
  for (size_t i = 0; i < ordered_compute_node_ids.size(); ++i) {
    if (i != 0) {
      out.push_back(',');
    }
    out += std::to_string(ordered_compute_node_ids[i]);
  }
  out += " main=";
  out += std::to_string(main_node_id);
  out += " shards=";
  out += std::to_string(shard_count);
  out += " owners=";
  out += std::to_string(owner_count);
  return out;
}

Status BuildMembership(std::vector<uint32_t> compute_node_ids,
                       uint32_t main_node_id, uint32_t owner_count,
                       uint64_t membership_epoch, ClusterMembership* out) {
  if (out == nullptr) {
    return Status::InvalidArgument("null membership output");
  }
  if (compute_node_ids.empty()) {
    return Status::InvalidArgument("empty compute membership");
  }
  std::sort(compute_node_ids.begin(), compute_node_ids.end());
  for (size_t i = 1; i < compute_node_ids.size(); ++i) {
    if (compute_node_ids[i] == compute_node_ids[i - 1]) {
      return Status::InvalidArgument("duplicate compute node id");
    }
  }
  bool main_present = false;
  for (uint32_t nid : compute_node_ids) {
    if (nid == main_node_id) {
      main_present = true;
      break;
    }
  }
  if (!main_present) {
    return Status::InvalidArgument("main_node_id not in compute membership");
  }
  out->membership_epoch = membership_epoch;
  out->main_node_id = main_node_id;
  out->ordered_compute_node_ids = std::move(compute_node_ids);
  out->capability_digest =
      ComputeCapabilityDigest(out->ordered_compute_node_ids, main_node_id,
                              kPlannerShardCount, owner_count);
  return Status::OK();
}

}  // namespace leveldb
