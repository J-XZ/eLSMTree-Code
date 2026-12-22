#include "distributed_env_util/blobfs_subvolume.h"

#include "spdk/bdev.h"
#include "spdk/bdev_split.h"
#include "spdk/blobfs_bdev.h"
#include "spdk/thread.h"

#include <iterator>
#include <new>
#include <utility>

namespace spdk_env {
namespace {

constexpr size_t kMaxBlobfsSubvolumeName = 256;

bool PartName(const std::string& parent, uint32_t index, std::string* name,
              std::string* error) {
  char buffer[kMaxBlobfsSubvolumeName];
  const int rc =
      spdk_bdev_split_part_name(parent.c_str(), index, buffer, sizeof(buffer));
  if (rc != 0) {
    *error = "cannot build subvolume name for " + parent +
             ", index=" + std::to_string(index);
    return false;
  }
  *name = buffer;
  return true;
}

bool ParentMatchesLiveGeometry(const BlobfsLayoutMember& member,
                               std::string* error) {
  struct spdk_bdev* bdev = spdk_bdev_get_by_name(member.bdev.c_str());
  if (bdev == nullptr) {
    *error = "parent bdev not found: " + member.bdev;
    return false;
  }
  if (spdk_bdev_get_block_size(bdev) != member.block_len ||
      spdk_bdev_get_num_blocks(bdev) != member.block_count) {
    *error = "parent geometry changed: " + member.bdev;
    return false;
  }
  return true;
}

struct DetectState {
  std::vector<BlobfsSubvolume> subvolumes;
  BlobfsSubvolumeDetectCallback done;
  size_t index = 0;
};

void DetectNext(DetectState* state);

void DetectDone(void* arg, int fserrno) {
  auto* state = static_cast<DetectState*>(arg);
  if (fserrno != 0) {
    const auto& subvolume = state->subvolumes[state->index];
    const std::string error = "detect failed for " + subvolume.bdev +
                              ", fserrno=" + std::to_string(fserrno);
    auto done = std::move(state->done);
    delete state;
    done(fserrno, error);
    return;
  }
  ++state->index;
  DetectNext(state);
}

void DetectNext(DetectState* state) {
  if (state->index == state->subvolumes.size()) {
    auto done = std::move(state->done);
    delete state;
    done(0, {});
    return;
  }
  const auto& subvolume = state->subvolumes[state->index];
  spdk_blobfs_bdev_detect(subvolume.bdev.c_str(), DetectDone, state);
}

}  // namespace

bool ListBlobfsMemberSubvolumes(const BlobfsLayoutMember& member,
                                uint32_t partition_count,
                                std::vector<BlobfsSubvolume>* subvolumes,
                                std::string* error) {
  if (subvolumes == nullptr || partition_count == 0 ||
      member.part_blocks == 0) {
    if (error != nullptr) {
      *error = "invalid subvolume geometry";
    }
    return false;
  }
  subvolumes->clear();
  subvolumes->reserve(partition_count);
  for (uint32_t index = 0; index < partition_count; ++index) {
    BlobfsSubvolume subvolume;
    subvolume.parent = member.bdev;
    subvolume.index = index;
    subvolume.block_len = member.block_len;
    subvolume.offset_blocks = static_cast<uint64_t>(index) * member.part_blocks;
    subvolume.num_blocks = member.part_blocks;
    if (!PartName(member.bdev, index, &subvolume.bdev, error)) {
      subvolumes->clear();
      return false;
    }
    subvolumes->push_back(std::move(subvolume));
  }
  return true;
}

bool PrepareBlobfsParentSubvolumes(const BlobfsLayoutMember& member,
                                   uint32_t partition_count,
                                   std::vector<BlobfsSubvolume>* subvolumes,
                                   std::string* error) {
  if (!spdk_thread_is_app_thread(nullptr)) {
    if (error != nullptr) {
      *error = "PrepareBlobfsParentSubvolumes must run on the app thread";
    }
    return false;
  }
  if (!ParentMatchesLiveGeometry(member, error)) {
    return false;
  }
  std::vector<BlobfsSubvolume> subs;
  if (!ListBlobfsMemberSubvolumes(member, partition_count, &subs, error)) {
    return false;
  }
  const uint64_t part_bytes =
      member.part_blocks * static_cast<uint64_t>(member.block_len);
  if (part_bytes == 0 || part_bytes % ELSMTREE_BLOBFS_CLUSTER_BYTES != 0) {
    if (error != nullptr) {
      *error = "subvolume size is not cluster aligned for " + member.bdev;
    }
    return false;
  }

  size_t present = 0;
  for (const auto& subvolume : subs) {
    struct spdk_bdev* bdev = spdk_bdev_get_by_name(subvolume.bdev.c_str());
    if (bdev == nullptr) {
      continue;
    }
    if (spdk_bdev_get_block_size(bdev) != subvolume.block_len ||
        spdk_bdev_get_num_blocks(bdev) != subvolume.num_blocks) {
      if (error != nullptr) {
        *error = "subvolume geometry changed: " + subvolume.bdev;
      }
      return false;
    }
    ++present;
  }
  if (present != 0 && present != subs.size()) {
    if (error != nullptr) {
      *error = "partial subvolume view for " + member.bdev;
    }
    return false;
  }
  if (present == 0) {
    const uint64_t split_size_mb = part_bytes / ELSMTREE_BLOBFS_CLUSTER_BYTES;
    const int rc = spdk_bdev_split_create_parts(member.bdev.c_str(),
                                                partition_count, split_size_mb);
    if (rc != 0) {
      if (error != nullptr) {
        *error = "create subvolumes failed for " + member.bdev +
                 ", rc=" + std::to_string(rc);
      }
      return false;
    }
    for (const auto& subvolume : subs) {
      struct spdk_bdev* bdev = spdk_bdev_get_by_name(subvolume.bdev.c_str());
      if (bdev == nullptr ||
          spdk_bdev_get_block_size(bdev) != subvolume.block_len ||
          spdk_bdev_get_num_blocks(bdev) != subvolume.num_blocks) {
        if (error != nullptr) {
          *error = "created subvolume missing or mismatched: " + subvolume.bdev;
        }
        return false;
      }
    }
  }
  *subvolumes = std::move(subs);
  return true;
}

bool ListBlobfsSubvolumes(
    const BlobfsLayout& layout,
    const std::map<std::string, BlobfsParentGeometry>& present_geometry,
    std::vector<BlobfsSubvolume>* subvolumes, std::string* error) {
  if (subvolumes == nullptr) {
    if (error != nullptr) {
      *error = "subvolume output is null";
    }
    return false;
  }
  subvolumes->clear();
  if (!BlobfsLayoutMatchesGeometryV2(layout, present_geometry, error)) {
    return false;
  }

  for (const auto& pool : layout.pools) {
    for (const auto& member : pool.members) {
      if (present_geometry.find(member.bdev) == present_geometry.end()) {
        continue;
      }
      std::vector<BlobfsSubvolume> member_subvolumes;
      if (!ListBlobfsMemberSubvolumes(member, layout.partition_count,
                                      &member_subvolumes, error)) {
        subvolumes->clear();
        return false;
      }
      subvolumes->insert(subvolumes->end(),
                         std::make_move_iterator(member_subvolumes.begin()),
                         std::make_move_iterator(member_subvolumes.end()));
    }
  }
  return true;
}

bool PrepareBlobfsSubvolumes(
    const BlobfsLayout& layout,
    const std::map<std::string, BlobfsParentGeometry>& present_geometry,
    bool require_all_parents, std::vector<BlobfsSubvolume>* subvolumes,
    std::string* error) {
  if (!spdk_thread_is_app_thread(nullptr)) {
    if (error != nullptr) {
      *error = "PrepareBlobfsSubvolumes must run on the app thread";
    }
    return false;
  }
  if (subvolumes == nullptr) {
    if (error != nullptr) {
      *error = "subvolume output is null";
    }
    return false;
  }
  subvolumes->clear();
  if (!BlobfsLayoutMatchesGeometryV2(layout, present_geometry, error)) {
    return false;
  }

  size_t configured_parents = 0;
  for (const auto& pool : layout.pools) {
    configured_parents += pool.members.size();
  }
  if (require_all_parents && present_geometry.size() != configured_parents) {
    if (error != nullptr) {
      *error = "first publish requires every configured parent, present=" +
               std::to_string(present_geometry.size()) +
               " configured=" + std::to_string(configured_parents);
    }
    subvolumes->clear();
    return false;
  }

  for (const auto& pool : layout.pools) {
    for (const auto& member : pool.members) {
      if (present_geometry.find(member.bdev) == present_geometry.end()) {
        continue;
      }
      std::vector<BlobfsSubvolume> member_subvolumes;
      if (!PrepareBlobfsParentSubvolumes(member, layout.partition_count,
                                         &member_subvolumes, error)) {
        subvolumes->clear();
        return false;
      }
      subvolumes->insert(subvolumes->end(),
                         std::make_move_iterator(member_subvolumes.begin()),
                         std::make_move_iterator(member_subvolumes.end()));
    }
  }
  return true;
}

void DetectBlobfsSubvolumes(const std::vector<BlobfsSubvolume>& subvolumes,
                            BlobfsSubvolumeDetectCallback done) {
  if (!done) {
    return;
  }
  if (!spdk_thread_is_app_thread(nullptr)) {
    done(-EPERM, "DetectBlobfsSubvolumes must run on the app thread");
    return;
  }
  auto* state = new (std::nothrow) DetectState;
  if (state == nullptr) {
    done(-ENOMEM, "cannot allocate subvolume detect state");
    return;
  }
  state->subvolumes = subvolumes;
  state->done = std::move(done);
  DetectNext(state);
}

}  // namespace spdk_env
