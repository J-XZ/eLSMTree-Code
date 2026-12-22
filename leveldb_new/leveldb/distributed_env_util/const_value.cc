#include "distributed_env_util/const_value.h"

namespace spdk_env {

const std::string kZkRootNode = "/a";
const std::string kBlobfsFilesZkNode = "/b";
const std::string kLargeBinaryFilesZkNode = "/c";
const std::string kBlobfsProxyRootZkNode = "/blobfs_proxy";
const std::string kBlobfsProxyMembersZkNode = "/blobfs_proxy/members";
const std::string kBlobfsProxyOwnersZkNode = "/blobfs_proxy/owners";
const std::string kBlobfsProxyLastMountZkNode = "/blobfs_proxy/last_mount";
const std::string kBlobfsProxyPoolReadyZkNode = "/blobfs_proxy/pool_ready";
const std::string kBlobfsProxySlotReplaceZkNode = "/blobfs_proxy/slot_replace";
const std::string kBlobfsProxyLayoutZkNode = "/blobfs_proxy/layout";
const std::string kBlobfsProxyBlockAllocOwnerZkNode =
    "/blobfs_proxy/block_alloc_owner";
const std::string kBlobfsProxyBlockAllocEpochZkNode =
    "/blobfs_proxy/block_alloc_owner_epoch";
const std::string kBlobfsProxyBlockAllocReadyZkNode =
    "/blobfs_proxy/block_alloc_ready";
const std::string kBlockAllocStateRootZkNode = "/elsm_block_alloc";
const std::string kElsmMembersZkNode = "/elsm/cluster/members";
const std::string kLargeBinaryFileName = "L";

}  // namespace spdk_env