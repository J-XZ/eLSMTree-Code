#include "distributed_env_util/blobfs_proxy_reconcile.h"

#include <algorithm>
#include <map>
#include <set>

namespace spdk_env {

ReconcileRepair DecideBlobfsRepair(const ReconcileFile& current,
                                   const ReconcileFile& physical) {
  if (current.name != physical.name || current.storage != physical.storage ||
      current.clusters.empty() || physical.clusters.empty() ||
      !std::equal(current.clusters.begin(),
                  current.clusters.begin() + std::min(current.clusters.size(),
                                                      physical.clusters.size()),
                  physical.clusters.begin())) {
    return ReconcileRepair::kConflict;
  }
  if (current.size >= physical.size &&
      current.clusters.size() >= physical.clusters.size()) {
    return ReconcileRepair::kKeep;
  }
  if (current.size <= physical.size &&
      current.clusters.size() <= physical.clusters.size()) {
    return ReconcileRepair::kUpdate;
  }
  return ReconcileRepair::kConflict;
}

ReconcileResult ReconcileBlobfsB(const std::vector<ReconcileFile>& zk,
                                 const std::vector<ReconcileFile>& blobfs,
                                 const std::set<WriterBoot>& drained,
                                 bool allow_quiesced_gc, bool pause_orphan_gc) {
  ReconcileResult out;
  out.orphan_gc_paused = pause_orphan_gc;
  auto fail = [pause_orphan_gc](const std::string& reason) {
    ReconcileResult result;
    result.orphan_gc_paused = pause_orphan_gc;
    result.fail_closed = true;
    result.reason = reason;
    return result;
  };

  std::map<std::string, const ReconcileFile*> physical;
  for (const auto& file : blobfs) {
    if (file.name.empty() || !physical.emplace(file.name, &file).second) {
      return fail("empty or duplicate BlobFS basename: " + file.name);
    }
  }

  std::set<std::string> referenced;
  for (const auto& entry : zk) {
    if (entry.name.empty() || entry.clusters.empty()) {
      return fail("incomplete ZK BlobFS metadata: " + entry.name);
    }
    const auto found = physical.find(entry.name);
    if (found == physical.end()) {
      return fail("ZK references a missing BlobFS object: " + entry.name);
    }
    const auto& file = *found->second;
    const auto action = DecideBlobfsRepair(entry, file);
    if (file.size < entry.size ||
        file.clusters.size() < entry.clusters.size() ||
        action == ReconcileRepair::kConflict) {
      return fail("BlobFS allocation disagrees with ZK: " + entry.name);
    }
    if (file.size > entry.size) {
      out.zk_set.push_back(file);
    }
    if (!referenced.insert(entry.name).second) {
      return fail("duplicate ZK BlobFS basename: " + entry.name);
    }
  }

  for (const auto& [name, file] : physical) {
    if (referenced.contains(name) || pause_orphan_gc) continue;
    if (allow_quiesced_gc) {
      out.blobfs_delete.push_back(name);
    } else if (file->writer.second && drained.contains(file->writer)) {
      out.online_reclaim.insert(file->writer);
    }
  }
  return out;
}

void ReconcileSnapshotOrphanFilter(const std::set<std::string>& referenced,
                                   bool has_undecodable,
                                   ReconcileResult* plan) {
  if (has_undecodable) {
    plan->online_reclaim.clear();
    plan->orphan_gc_paused = true;
    plan->blobfs_delete.clear();
    return;
  }
  std::erase_if(plan->blobfs_delete,
                [&](const auto& id) { return referenced.count(id); });
}

}  // namespace spdk_env
