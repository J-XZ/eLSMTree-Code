#include "distributed_env_util/const_value.h"
#include "distributed_env_util/blobfs_distributed_file.h"
#include "distributed_env_util/blobfs_layout.h"
#include "distributed_env_util/blobfs_proxy_routing.h"
#include "distributed_env_util/calculate_byte_static.h"
#include "distributed_env_util/distributed_env_client.h"
#include "distributed_env_util/large_binary_file_manager.h"
#include "distributed_env_util/rpc_setup.h"
#include "mytest/my_config.h"
#include "thread_safe_printx.h"
#include "xzxz.pb.h"
#include "xzxz_grpc_client.h"
#include <algorithm>
#include <cassert>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstdlib>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <numeric>
#include <random>
#include <set>
#include <stdexcept>
#include <string>
#include <sys/types.h>
#include <thread>
#include <utility>
#include <vector>

namespace spdk_env {
namespace {
std::mutex& AllocatorRpcMutex(uint64_t slot) {
  static std::mutex mu;
  static std::map<uint64_t, std::mutex> slots;
  std::lock_guard lock(mu);
  return slots[slot];
}
}  // namespace

void LargeBinaryFileManager::Init(
    std::vector<Cluster>& all_clusters_, uint64_t& block_cnt_,
    const std::map<std::string, uint64_t>& each_node_cluster_cnt) {
  auto node_cnt = each_node_cluster_cnt.size();
  auto cluster_cnt = all_clusters_.size();

  std::vector<uint64_t> node_cluster_cnt_list;
  std::vector<uint64_t> each_node_cluster_begin;
  std::vector<uint64_t> each_node_cluster_left;

  node_cluster_cnt_list.reserve(node_cnt);
  for (const auto& [_, cnt] : each_node_cluster_cnt) {
    node_cluster_cnt_list.push_back(cnt);
  }
  each_node_cluster_begin.reserve(node_cnt);
  each_node_cluster_begin.push_back(0);
  for (int i = 1; i < node_cnt; ++i) {
    each_node_cluster_begin.push_back(each_node_cluster_begin[i - 1] +
                                      node_cluster_cnt_list[i - 1]);
  }
  each_node_cluster_left.reserve(node_cnt);
  for (int i = 0; i < node_cnt; ++i) {
    each_node_cluster_left.push_back(node_cluster_cnt_list[i]);
  }

  std::vector<Cluster> ordered_clusters;
  ordered_clusters.reserve(cluster_cnt);

  while (cluster_cnt > 0) {
    for (int i = 0; i < node_cnt; ++i) {
      if (each_node_cluster_left[i] > 0) {
        ordered_clusters.push_back(all_clusters_[each_node_cluster_begin[i] +
                                                 node_cluster_cnt_list[i] -
                                                 each_node_cluster_left[i]]);
        each_node_cluster_left[i]--;
        cluster_cnt--;
      }
    }
  }

  all_clusters_ = std::move(ordered_clusters);
  block_cnt_ = all_clusters_.size() * kDataBlocksPreCluster;

  thread_safe_print::ThreadSafePrintLine("x cluster order take space:",
                                         (double)all_clusters_.size() *
                                             sizeof(Cluster) /     // NOLINT
                                             (double)kBytesPerGB,  // NOLINT
                                         "GB for", block_cnt_, "blocks");
}

void LargeBinaryFileManager::AddCluster(const std::string* storage_name,
                                        uint64_t lba_offset,
                                        std::vector<Cluster>& clusters) {
  auto c = Cluster{lba_offset, storage_name};
  clusters.push_back(c);
}

thread_local std::mt19937 rng(std::random_device{}());
thread_local std::uniform_int_distribution<int> dist(0, RAND_MAX);

std::vector<uint64_t> LargeBinaryFileAllocatorServer::FindFreeBlocks(
    uint64_t count) const {
  std::vector<uint64_t> blocks;
  blocks.reserve(std::min(count, block_cnt));
  if (!segment_cnt) return blocks;
  const auto first = dist(rng) % segment_cnt;
  for (uint64_t i = 0; i < segment_cnt && blocks.size() < count; ++i) {
    const auto index = (first + i) % segment_cnt;
    const auto& segment = segmented_bitmap[index];
    if (segment.bitmap->all()) continue;
    for (uint64_t j = 0; j < segment.block_cnt && blocks.size() < count; ++j) {
      if (!segment.bitmap->test(j))
        blocks.push_back(index * kBlockCntPreSegment + j);
    }
  }
  return blocks;
}

void LargeBinaryFileAllocatorServer::ExportAllocatedRle(
    std::vector<uint64_t>* runs) const {
  runs->clear();
  for (uint64_t i = 0; i < segment_cnt; ++i) {
    const auto& segment = segmented_bitmap[i];
    if (segment.bitmap->none()) continue;
    for (uint64_t j = 0; j < segment.block_cnt; ++j) {
      if (!segment.bitmap->test(j)) continue;
      const auto block = i * kBlockCntPreSegment + j;
      if (!runs->empty() && (*runs)[runs->size() - 2] + runs->back() == block) {
        ++runs->back();
      } else {
        runs->insert(runs->end(), {block, 1});
      }
    }
  }
}

bool LargeBinaryFileAllocatorServer::LoadAllocatedRle(
    const std::vector<uint64_t>& runs) {
  for (auto& segment : segmented_bitmap) segment.bitmap->reset();
  if (runs.size() % 2) return false;
  uint64_t end = 0;
  for (size_t i = 0; i < runs.size(); i += 2) {
    if (runs[i] < end || runs[i] >= block_cnt || !runs[i + 1] ||
        runs[i + 1] > block_cnt - runs[i])
      return false;
    end = runs[i] + runs[i + 1];
  }
  for (size_t i = 0; i < runs.size(); i += 2) {
    for (auto b = runs[i]; b < runs[i] + runs[i + 1]; ++b)
      segmented_bitmap[b / kBlockCntPreSegment].bitmap->set(
          b % kBlockCntPreSegment);
  }
  return true;
}

LargeBinaryFileAllocatorServer::LargeBinaryFileAllocatorServer(
    uint64_t block_cnt)
    : block_cnt(block_cnt), segment_cnt(block_cnt / kBlockCntPreSegment) {
  if (block_cnt % kBlockCntPreSegment != 0) {
    segment_cnt++;
  }
  segmented_bitmap.resize(segment_cnt);
  uint64_t left_size = block_cnt;
  for (auto& s : segmented_bitmap) {
    s.block_cnt = std::min(left_size, (uint64_t)kBlockCntPreSegment);  // NOLINT
    left_size -= s.block_cnt;
  }
}

BlockBitmapView TryLoadBlockBitmapFromZk(
    uint64_t which_copy, ZookeeperClient* zk_client,
    const std::set<std::string>& intern_storage_names,
    const std::atomic<bool>* stopping) {
  const uint32_t partitions = my_config::g_xz_config.GetBlobfsPartitionCount();
  const std::string ready_root =
      kBlobfsProxyPoolReadyZkNode + "/" + std::to_string(which_copy);
  const auto replace_path = SlotReplaceZkPath(which_copy);
  const auto deadline =
      std::chrono::steady_clock::now() + std::chrono::seconds(60);
  for (;;) {
    if (stopping && (stopping->load() ||
                     zk_client->SessionState() != ZkSessionState::kConnected))
      return {};
    std::string record_data;
    auto status = zk_client->GetNodeDataSync(replace_path, &record_data);
    SlotReplaceRecord record;
    if (status.ok() && (!ParseSlotReplaceRecord(record_data, &record) ||
                        record.slot != which_copy)) {
      status =
          leveldb::Status::Corruption("invalid slot replacement", replace_path);
    }
    if (status.IsNotFound() || (status.ok() && record.state == "ready")) {
      uint32_t p = 0;
      for (; p < partitions; ++p) {
        std::string marker;
        status = zk_client->GetNodeDataSync(
            ready_root + "/" + std::to_string(p), &marker);
        if (!status.ok() ||
            !PoolReadyMatchesGeneration(marker, record.generation))
          break;
      }
      if (p == partitions) break;
    }
    if ((!status.ok() && !status.IsNotFound()) ||
        std::chrono::steady_clock::now() >= deadline) {
      thread_safe_print::ThreadSafePrintLineToStdErr(
          "large binary pool readiness failed: ", ready_root, " ",
          status.ok() || status.IsNotFound()
              ? "missing current generation markers"
              : status.ToString());
      return {};
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
  }

  BlockBitmapView view;
  const auto root = kLargeBinaryFilesZkNode + std::to_string(which_copy);
  std::vector<std::string> children_nodes;
  {
    leveldb::Status lst =
        zk_client->GetChildrenOfNodeSync(root, children_nodes);
    if (!lst.ok()) {
      thread_safe_print::ThreadSafePrintLineToStdErr(
          "LoadBlockBitmapFromZk list failed:", lst.ToString());
      return {};
    }
  }

  std::map<std::string, std::map<uint64_t, std::string>> all_large_binary_files;
  for (const auto& child_node : children_nodes) {
    auto path = root + "/" + child_node;
    const auto parsed = ParseLargeBinaryPath(path);
    if (!parsed) {
      thread_safe_print::ThreadSafePrintLineToStdErr(
          "invalid large binary name: ", child_node);
      return {};
    }
    all_large_binary_files[parsed->bdev][parsed->index] = std::move(path);
  }

  std::map<std::string, uint64_t> each_node_cluster_cnt;
  for (const auto& [storage_node, cnt_file_map] : all_large_binary_files) {
    auto it = intern_storage_names.find(storage_node);
    if (it == intern_storage_names.end()) {
      continue;
    }
    for (const auto& [cnt, file_name] : cnt_file_map) {
      BlobfsDistributedFileMeta file_meta;
      ZookeeperClient::PendingRequest pending;
      auto mst = zk_client->GetDataOfNodeAsync(file_name, &pending);
      if (mst.ok()) mst = ZookeeperClient::WaitForRequest(pending, &file_meta);
      if (!mst.ok()) {
        thread_safe_print::ThreadSafePrintLineToStdErr(
            "LoadBlockBitmapFromZk meta failed:", mst.ToString(),
            "file:", file_name);
        return {};
      }
      for (auto cluster : file_meta.GetClusterList()) {
        LargeBinaryFileManager::AddCluster(&(*it), cluster, view.all_clusters);
      }
      each_node_cluster_cnt[storage_node] += file_meta.GetClusterList().size();
    }
  }

  LargeBinaryFileManager::Init(view.all_clusters, view.block_cnt,
                               each_node_cluster_cnt);
  view.inited = true;
  return view;
}

BlockBitmapView LoadBlockBitmapFromZk(
    uint64_t which_copy, ZookeeperClient* zk_client,
    const std::set<std::string>& intern_storage_names) {
  auto view =
      TryLoadBlockBitmapFromZk(which_copy, zk_client, intern_storage_names);
  if (!view.inited) std::abort();
  return view;
}

void ForgetBlockGrantRange(std::map<uint64_t, BlockReturnExtent>& ledger,
                           uint64_t start, uint64_t count) {
  const uint64_t limit = start + count;
  auto it = ledger.upper_bound(start);
  if (it != ledger.begin()) --it;
  while (it != ledger.end() && it->first < limit) {
    const auto extent = it->second;
    const uint64_t extent_limit = extent.start + extent.count;
    if (extent_limit <= start) {
      ++it;
      continue;
    }

    it = ledger.erase(it);
    if (extent.start < start) {
      ledger.emplace_hint(
          it, extent.start,
          BlockReturnExtent{extent.start, start - extent.start, extent.grant});
    }
    if (extent_limit > limit) {
      ledger.emplace_hint(
          it, limit,
          BlockReturnExtent{limit, extent_limit - limit, extent.grant});
    }
  }
}

void RecordBlockGrantExtents(std::map<uint64_t, BlockReturnExtent>& ledger,
                             const std::vector<uint64_t>& sorted_blocks,
                             const BlockGrant& grant) {
  for (auto it = sorted_blocks.begin(); it != sorted_blocks.end();) {
    const uint64_t start = *it++;
    uint64_t count = 1;
    while (it != sorted_blocks.end() && *it == start + count) {
      ++it;
      ++count;
    }
    ForgetBlockGrantRange(ledger, start, count);
    ledger.emplace(start, BlockReturnExtent{start, count, grant});
  }
}

LargeBinaryFileAllocatorClient::LargeBinaryFileAllocatorClient(
    uint64_t which_copy, spdk_env::ZookeeperClient* zk_client_,
    const std::vector<std::string>& storage_node_names,
    DistributedEnvClient* env_client)
    : m_(new std::mutex{}),
      cv_(new std::condition_variable{}),
      env_client_(env_client),
      storage_nodes_(storage_node_names.begin(), storage_node_names.end()) {
  auto view = LoadBlockBitmapFromZk(which_copy, zk_client_, storage_nodes_);
  all_clusters_ = std::move(view.all_clusters);
  block_cnt_ = view.block_cnt;
  inited_ = view.inited;
  thread_safe_print::ThreadSafePrintLine(
      "client init large binary file for copy", which_copy);
}

LargeBinaryFileAllocatorClient::LargeBinaryFileAllocatorClient(
    ForTest, FetchBatchFn fetch, uint64_t low_watermark)
    : m_(new std::mutex{}),
      cv_(new std::condition_variable{}),
      refill_low_watermark_(low_watermark),
      fetch_batch_(std::move(fetch)),
      env_client_(nullptr) {}

LargeBinaryFileAllocatorClient::~LargeBinaryFileAllocatorClient() {
  if (return_worker_.joinable()) StopReturningBlocks();
}

std::vector<uint64_t> LargeBinaryFileAllocatorClient::FetchBatch(
    uint64_t which_copy, uint64_t* generation, uint64_t* incarnation,
    BlockGrant* grant) {
  const bool query_generation_only = grant == nullptr;
  std::lock_guard rpc(AllocatorRpcMutex(which_copy));
  if (env_client_ == nullptr) {
    if (!query_generation_only) return fetch_batch_(which_copy);
    if (query_gen_fn_) *generation = query_gen_fn_(which_copy);
    if (*generation == 0)
      throw std::runtime_error("Invalid allocator generation");
    return {};
  }

  MallocBlocksPbReply reply;
  MallocBlocksPbArg arg;
  arg.set_which_copy(which_copy);
  arg.set_query_generation_only(query_generation_only);
  EncodeProcessIdentity(env_client_->AllocatorIdentity(),
                        arg.mutable_requester());
  if (!query_generation_only) {
    arg.set_expected_generation(*generation);
    arg.set_expected_incarnation(*incarnation);
  }
  const auto status = env_client_->CallBlockAllocRpc(
      &XzxzServiceTest::Stub::MallocBlocksPb, arg, reply);
  if (!status.ok()) throw std::runtime_error(status.ToString());
  if (!query_generation_only && (*generation != reply.allocator_generation() ||
                                 *incarnation != reply.pool_incarnation()))
    throw std::runtime_error("allocator returned a different pool");
  if (!reply.status().empty() || reply.allocator_generation() == 0 ||
      reply.pool_incarnation() == 0) {
    throw std::runtime_error("Invalid allocator grant: " + reply.status());
  }
  *generation = reply.allocator_generation();
  if (grant != nullptr && !reply.blocks().empty()) {
    *grant = DecodeBlockGrant(reply.grant());
    if (grant->id == 0 || grant->owner != env_client_->AllocatorIdentity() ||
        grant->generation != *generation) {
      throw std::runtime_error("Invalid allocator grant identity");
    }
  }
  *incarnation = reply.pool_incarnation();
  return {reply.blocks().begin(), reply.blocks().end()};
}

void LargeBinaryFileAllocatorClient::RefillAndMerge(uint64_t which_copy) {
  std::vector<uint64_t> batch;
  uint64_t generation, incarnation;
  BlockGrant grant;
  {
    std::lock_guard<std::mutex> lg{*m_};
    generation = allocator_generation_;
    incarnation = pool_incarnation_;
  }
  try {
    batch = FetchBatch(which_copy, &generation, &incarnation, &grant);
  } catch (...) {
    std::lock_guard<std::mutex> lg{*m_};
    refill_in_flight_ = false;
    refill_failed_ = true;
    cv_->notify_all();
    throw;
  }

  std::lock_guard<std::mutex> lg{*m_};
  if (batch.empty() || generation != allocator_generation_ ||
      incarnation != pool_incarnation_) {
    refill_failed_ = true;
  } else {
    refill_failed_ = false;
    if (grant.id != 0) RecordBlockGrantExtents(local_grants_, batch, grant);
    MergeFreeBlocksLocked(batch);
  }
  refill_in_flight_ = false;
  cv_->notify_all();
}

bool LargeBinaryFileAllocatorClient::MaybeArmRefillLocked() {
  if (!stop_returns_ && !refill_in_flight_ &&
      local_free_blocks_.size() < refill_low_watermark_) {
    refill_in_flight_ = true;
    refill_failed_ = false;
    return true;
  }
  return false;
}

void LargeBinaryFileAllocatorClient::TestingSeedBlocks(
    std::vector<uint64_t> blocks) {
  std::lock_guard<std::mutex> lg{*m_};
  local_free_blocks_ = std::move(blocks);
  std::sort(local_free_blocks_.begin(), local_free_blocks_.end(),
            std::greater<>());
  cv_->notify_all();
}

size_t LargeBinaryFileAllocatorClient::TestingCachedBlockCount() {
  std::lock_guard<std::mutex> lg{*m_};
  return local_free_blocks_.size();
}

std::vector<uint64_t>
LargeBinaryFileAllocatorClient::TestingCopyCachedBlocks() {
  std::lock_guard<std::mutex> lg{*m_};
  return local_free_blocks_;
}

bool LargeBinaryFileAllocatorClient::TestingMutexUnowned() {
  std::unique_lock<std::mutex> lg{*m_, std::try_to_lock};
  return lg.owns_lock();
}

void LargeBinaryFileAllocatorClient::DropLocalFreeBlocks() {
  std::unique_lock<std::mutex> lg{*m_};
  cv_->wait(lg, [&] { return !refill_in_flight_; });
  local_free_blocks_.clear();
}

bool LargeBinaryFileAllocatorClient::VerifyContinuousWithServer(
    uint64_t which_copy, uint64_t* out_generation) {
  std::unique_lock<std::mutex> lg{*m_};
  cv_->wait(lg, [&] { return !refill_in_flight_; });
  const bool local_inited = inited_;
  const uint64_t local_block_cnt = block_cnt_;
  const uint64_t local_gen = allocator_generation_;
  lg.unlock();
  if (!local_inited || local_block_cnt == 0) return false;

  uint64_t server_gen = 0, incarnation = 1;
  try {
    FetchBatch(which_copy, &server_gen, &incarnation);
  } catch (...) {
    return false;
  }

  lg.lock();
  cv_->wait(lg, [&] { return !refill_in_flight_; });
  if (inited_ && block_cnt_ > 0 && allocator_generation_ == local_gen &&
      server_gen == local_gen && incarnation == pool_incarnation_) {
    if (out_generation != nullptr) *out_generation = server_gen;
    return true;
  }
  if (server_gen > allocator_generation_) {
    SetGenerationLocked(server_gen);
    pool_incarnation_ = incarnation;
    inited_ = false;
  }
  return false;
}

uint64_t LargeBinaryFileAllocatorClient::AllocateBlockSync(
    uint64_t which_copy) {
  auto blocks = AllocateGroupBlockSync(which_copy, 1);
  if (blocks.empty()) {
    throw std::runtime_error("No free blocks available");
  }
  return blocks.front();
}

// free is sorted descending. Returns up to `n` ids, preferring one
// consecutive increasing run with the smallest ids (the right end of free).
static std::vector<uint64_t> ExtractBlocksPreferConsecutive(
    std::vector<uint64_t>& free, uint64_t n) {
  std::vector<uint64_t> out;
  if (n == 0 || free.empty()) {
    return out;
  }
  out.reserve(n);
  while (out.size() < n && !free.empty()) {
    const uint64_t need = n - out.size();
    const int sz = static_cast<int>(free.size());
    int take_from = -1;
    int take_to = -1;
    uint64_t best_len = 0;
    int i = sz - 1;
    while (i >= 0) {
      int j = i;
      while (j > 0 && free[j - 1] == free[j] + 1) {
        --j;
      }
      const uint64_t len = static_cast<uint64_t>(i - j + 1);
      if (len >= need) {
        take_from = i - static_cast<int>(need) + 1;
        take_to = i;
        break;
      }
      if (len > best_len) {
        best_len = len;
        take_from = j;
        take_to = i;
      }
      i = j - 1;
    }
    if (take_from < 0) {
      break;
    }
    for (int k = take_to; k >= take_from; --k) {
      out.push_back(free[k]);
    }
    free.erase(free.begin() + take_from, free.begin() + take_to + 1);
  }
  return out;
}

std::vector<uint64_t> LargeBinaryFileAllocatorClient::AllocateGroupBlockSync(
    uint64_t which_copy, uint64_t block_cnt, uint64_t* out_generation) {
  if (block_cnt == 0) {
    return {};
  }

  std::vector<uint64_t> ret;
  ret.reserve(block_cnt);
  std::unique_lock<std::mutex> lg{*m_};

  const uint64_t generation = allocator_generation_;
  if (out_generation != nullptr) *out_generation = generation;
  while (ret.size() < block_cnt) {
    if (stop_returns_ || (env_client_ && !inited_) ||
        allocator_generation_ != generation) {
      throw std::runtime_error("Block allocator generation changed");
    }
    while (!local_free_blocks_.empty() && ret.size() < block_cnt) {
      auto more = ExtractBlocksPreferConsecutive(local_free_blocks_,
                                                 block_cnt - ret.size());
      if (more.empty()) {
        break;
      }
      ret.insert(ret.end(), more.begin(), more.end());
    }

    if (ret.size() >= block_cnt) {
      const bool i_refill = MaybeArmRefillLocked();
      lg.unlock();
      if (i_refill) {
        try {
          RefillAndMerge(which_copy);
        } catch (...) {
          // Prefetch failure must not fail an already-satisfied allocate.
        }
      }
      return ret;
    }

    if (refill_in_flight_) {
      cv_->wait(lg);
      if (refill_failed_ && local_free_blocks_.empty() && !refill_in_flight_) {
        if (generation == allocator_generation_ && !ret.empty())
          MergeFreeBlocksLocked(ret);
        throw std::runtime_error("No free blocks available");
      }
      continue;
    }

    refill_in_flight_ = true;
    refill_failed_ = false;
    lg.unlock();
    try {
      RefillAndMerge(which_copy);
    } catch (...) {
      lg.lock();
      if (generation == allocator_generation_ && !ret.empty())
        MergeFreeBlocksLocked(ret);
      throw;
    }
    lg.lock();
    if (local_free_blocks_.empty()) {
      if (generation == allocator_generation_ && !ret.empty())
        MergeFreeBlocksLocked(ret);
      throw std::runtime_error("No free blocks available");
    }
  }
  return ret;
}

void LargeBinaryFileAllocatorClient::TestingSetQueryGenerationFn(
    std::function<uint64_t(uint64_t)> fn) {
  query_gen_fn_ = std::move(fn);
}

leveldb::Status LargeBinaryFileAllocatorClient::ReportBlockUsed(
    const std::vector<uint64_t>& blocks, uint64_t which_copy) {
  if (env_client_ == nullptr) {
    return leveldb::Status::OK();
  }
  uint64_t generation, incarnation;
  {
    std::lock_guard<std::mutex> lock{*m_};
    generation = allocator_generation_;
    incarnation = pool_incarnation_;
  }

  std::lock_guard rpc(AllocatorRpcMutex(which_copy));
  size_t i = 0;
  do {
    ReportBlockUsedPbArg pb_arg;
    pb_arg.set_which_copy(which_copy);
    pb_arg.set_allocator_generation(generation);
    EncodeProcessIdentity(env_client_->AllocatorIdentity(),
                          pb_arg.mutable_reporter());
    for (size_t j = 0; j < 1000 && i < blocks.size(); ++j, ++i) {
      pb_arg.add_blocks(blocks[i]);
    }

    pb_arg.set_pool_incarnation(incarnation);
    ReportBlockUsedPbReply reply;
    auto status = env_client_->CallBlockAllocRpc(
        &XzxzServiceTest::Stub::ReportBlockUsedPb, pb_arg, reply);
    if (!status.ok()) return status;
    if (!reply.status().empty() || reply.allocator_generation() != generation) {
      return leveldb::Status::Aborted(
          "ReportBlockUsedPb generation " +
              std::to_string(reply.allocator_generation()),
          reply.status());
    }
  } while (i < blocks.size());
  return leveldb::Status::OK();
}

void LargeBinaryFileAllocatorClient::MergeFreeBlocksLocked(
    const std::vector<uint64_t>& blocks) {
  local_free_blocks_.insert(local_free_blocks_.end(), blocks.begin(),
                            blocks.end());
  std::sort(local_free_blocks_.begin(), local_free_blocks_.end(),
            std::greater<>());
  cv_->notify_all();
}

std::vector<BlockReturnExtent> LargeBinaryFileAllocatorClient::GetReturnExtents(
    std::vector<uint64_t> blocks, uint64_t generation) {
  std::sort(blocks.begin(), blocks.end());
  blocks.erase(std::unique(blocks.begin(), blocks.end()), blocks.end());
  std::vector<BlockReturnExtent> extents;
  std::lock_guard lock(*m_);
  if (generation != allocator_generation_) return extents;
  auto it = blocks.begin();
  while (it != blocks.end()) {
    const uint64_t start = *it++;
    const auto upper = local_grants_.upper_bound(start);
    if (upper == local_grants_.begin() ||
        start - std::prev(upper)->second.start >=
            std::prev(upper)->second.count) {
      return {};
    }
    const auto& owned = std::prev(upper)->second;
    uint64_t count = 1;
    while (it != blocks.end() && *it == start + count &&
           start + count < owned.start + owned.count) {
      ++count;
      ++it;
    }
    extents.push_back({start, count, owned.grant});
  }
  return extents;
}

void LargeBinaryFileAllocatorClient::RetireCommittedBlocks(
    std::vector<uint64_t>& blocks, uint64_t generation) {
  if (blocks.empty()) return;
  std::lock_guard lock(*m_);
  if (generation != allocator_generation_) return;
  auto& pending = pending_retirements_[generation];
  if (pending.empty()) {
    pending.swap(blocks);
  } else {
    pending.insert(pending.end(), blocks.begin(), blocks.end());
    blocks.clear();
  }
  cv_->notify_all();
}

void LargeBinaryFileAllocatorClient::QueueReturnExtents(
    std::vector<BlockReturnExtent> extents) {
  if (extents.empty()) return;
  std::lock_guard lock(*m_);
  std::erase_if(extents, [&](const auto& extent) {
    return extent.grant.generation != allocator_generation_;
  });
  if (extents.empty()) return;
  if (pending_returns_.empty()) {
    pending_returns_ = std::move(extents);
  } else {
    pending_returns_.insert(pending_returns_.end(), extents.begin(),
                            extents.end());
  }
  cv_->notify_all();
}

void LargeBinaryFileAllocatorClient::StopReturningBlocks() {
  {
    std::unique_lock lock(*m_);
    stop_returns_ = true;
    cv_->wait(lock, [&] { return !refill_in_flight_; });
  }
  cv_->notify_all();
  if (return_worker_.joinable()) return_worker_.join();
}

void LargeBinaryFileAllocatorClient::ReturnWorker(uint64_t slot) {
  using namespace std::chrono_literals;
  std::unique_lock lock(*m_);
  while (true) {
    cv_->wait(lock, [&] {
      return stop_returns_ || !pending_returns_.empty() ||
             !pending_retirements_.empty();
    });
    if (pending_returns_.empty() && pending_retirements_.empty()) {
      cv_->wait(lock, [&] { return !refill_in_flight_; });
      if (local_free_blocks_.empty() || (!env_client_ && !testing_return_))
        return;
      auto blocks = std::exchange(local_free_blocks_, {});
      const auto generation = allocator_generation_;
      lock.unlock();
      auto extents = GetReturnExtents(std::move(blocks), generation);
      lock.lock();
      if (extents.empty()) {
        thread_safe_print::ThreadSafePrintLineToStdErr(
            "allocator drain missing grants");
        return;
      }
      pending_returns_.insert(pending_returns_.end(), extents.begin(),
                              extents.end());
    }
    cv_->wait_for(lock, 2ms, [&] { return stop_returns_; });

    std::vector<BlockReturnExtent> returns;
    std::map<uint64_t, std::vector<uint64_t>> retirements;
    returns.swap(pending_returns_);
    retirements.swap(pending_retirements_);
    lock.unlock();

    for (size_t i = 0; i < returns.size(); i += kBlockCntEachTimeAllocate) {
      const auto count =
          std::min<size_t>(returns.size() - i, kBlockCntEachTimeAllocate);
      const auto first = returns.begin() + i;
      const auto last = first + count;
      const auto extent_blocks =
          std::accumulate(first, last, uint64_t{0},
                          [](uint64_t total, const BlockReturnExtent& extent) {
                            return total + extent.count;
                          });
      lock.lock();
      const bool recycle =
          !stop_returns_ &&
          returns[i].grant.generation == allocator_generation_ &&
          extent_blocks <= 2 * kBlockCntEachTimeAllocate -
                               std::min<size_t>(local_free_blocks_.size(),
                                                2 * kBlockCntEachTimeAllocate);
      lock.unlock();
      BlockGrant grant;
      const auto status =
          SendReturnExtents(slot, {first, last}, recycle, &grant);
      if (!status.ok()) {
        thread_safe_print::ThreadSafePrintLineToStdErr("ReturnBlocksPb: ",
                                                       status.ToString());
      } else if (grant.id != 0) {
        std::vector<uint64_t> blocks;
        blocks.reserve(extent_blocks);
        for (auto extent = first; extent != last; ++extent) {
          for (uint64_t n = 0; n < extent->count; ++n)
            blocks.push_back(extent->start + n);
        }
        std::sort(blocks.begin(), blocks.end());
        blocks.erase(std::unique(blocks.begin(), blocks.end()), blocks.end());
        lock.lock();
        if (grant.generation == allocator_generation_) {
          RecordBlockGrantExtents(local_grants_, blocks, grant);
          MergeFreeBlocksLocked(blocks);
        }
        lock.unlock();
      }
    }
    for (auto& [generation, blocks] : retirements) {
      std::sort(blocks.begin(), blocks.end());
      blocks.erase(std::unique(blocks.begin(), blocks.end()), blocks.end());
      for (size_t i = 0; i < blocks.size(); i += kBlockCntEachTimeAllocate) {
        const auto count =
            std::min<size_t>(blocks.size() - i, kBlockCntEachTimeAllocate);
        std::vector<uint64_t> batch(blocks.begin() + i,
                                    blocks.begin() + i + count);
        lock.lock();
        const bool recycle =
            !stop_returns_ && generation == allocator_generation_ &&
            local_free_blocks_.size() + count <= 2 * kBlockCntEachTimeAllocate;
        lock.unlock();

        BlockGrant grant;
        const auto status =
            SendCommittedRetirement(slot, generation, batch, recycle, &grant);
        if (!status.ok()) {
          thread_safe_print::ThreadSafePrintLineToStdErr(
              "RetireCommittedBlocksPb: ", status.ToString());
        } else if (recycle) {
          lock.lock();
          if (grant.generation == allocator_generation_) {
            RecordBlockGrantExtents(local_grants_, batch, grant);
            MergeFreeBlocksLocked(batch);
          }
          lock.unlock();
        }
      }
    }
    lock.lock();
  }
}

leveldb::Status LargeBinaryFileAllocatorClient::SendReturnExtents(
    uint64_t slot, const std::vector<BlockReturnExtent>& extents, bool recycle,
    BlockGrant* grant) {
  if (testing_return_) return testing_return_(extents, recycle, grant);
  if (!env_client_)
    return leveldb::Status::InvalidArgument("no allocator client");
  ReturnBlocksPbArg arg;
  arg.set_which_copy(slot);
  arg.set_recycle(recycle);
  EncodeProcessIdentity(env_client_->AllocatorIdentity(),
                        arg.mutable_returner());
  for (const auto& extent : extents) {
    EncodeBlockReturnExtent(extent, arg.add_extents());
  }
  ReturnBlocksPbReply reply;
  arg.set_pool_incarnation(PoolIncarnation());
  for (;;) {
    const auto status = env_client_->CallBlockAllocRpc(
        &XzxzServiceTest::Stub::ReturnBlocksPb, arg, reply);
    if (status.ok()) break;
    std::lock_guard lock(*m_);
    if (!status.IsIOError() || stop_returns_ ||
        allocator_generation_ != extents.front().grant.generation)
      return status;
  }
  if (recycle) {
    *grant = DecodeBlockGrant(reply.recycled_grant());
    if (grant->id == 0 || grant->owner != env_client_->AllocatorIdentity() ||
        grant->generation != extents.front().grant.generation) {
      return leveldb::Status::Corruption("invalid block return grant");
    }
  }
  return leveldb::Status::OK();
}

leveldb::Status LargeBinaryFileAllocatorClient::SendCommittedRetirement(
    uint64_t slot, uint64_t generation, const std::vector<uint64_t>& blocks,
    bool recycle, BlockGrant* grant) {
  if (!env_client_)
    return leveldb::Status::InvalidArgument("no allocator client");
  RetireCommittedBlocksPbArg arg;
  arg.set_which_copy(slot);
  arg.set_allocator_generation(generation);
  arg.set_recycle(recycle);
  EncodeProcessIdentity(env_client_->AllocatorIdentity(),
                        arg.mutable_retiree());
  arg.mutable_blocks()->Assign(blocks.begin(), blocks.end());
  RetireCommittedBlocksPbReply reply;
  arg.set_pool_incarnation(PoolIncarnation());
  for (;;) {
    const auto status = env_client_->CallBlockAllocRpc(
        &XzxzServiceTest::Stub::RetireCommittedBlocksPb, arg, reply);
    if (status.ok()) break;
    std::lock_guard lock(*m_);
    if (!status.IsIOError() || stop_returns_ ||
        allocator_generation_ != generation)
      return status;
  }
  if (recycle) {
    *grant = DecodeBlockGrant(reply.recycled_grant());
    if (grant->id == 0 || grant->owner != env_client_->AllocatorIdentity() ||
        grant->generation != generation) {
      return leveldb::Status::Corruption("invalid committed retirement grant");
    }
  }
  return leveldb::Status::OK();
}

leveldb::Status LargeBinaryFileAllocatorClient::ReleaseGcVersionBlocks(
    uint64_t slot, uint64_t pool_incarnation, uint64_t vt_seq,
    const std::vector<uint64_t>& blocks, uint32_t batch_index,
    bool is_final_batch) {
  ReleaseGcVersionBlocksPbArg arg;
  arg.set_which_copy(slot);
  arg.set_pool_incarnation(pool_incarnation);
  arg.set_vt_seq(vt_seq);
  arg.mutable_blocks()->Assign(blocks.begin(), blocks.end());
  arg.set_batch_index(batch_index);
  arg.set_is_final_batch(is_final_batch);
  ReleaseGcVersionBlocksPbReply reply;
  return env_client_->CallBlockAllocRpc(
      &XzxzServiceTest::Stub::ReleaseGcVersionBlocksPb, arg, reply);
}

void LargeBinaryFileAllocatorClient::GetBlockMeta(
    uint64_t block, std::string** storage_node_name, uint64_t* lba_offset) {
  const uint64_t idx = block / kDataBlocksPreCluster;
  if (!inited_ || idx >= all_clusters_.size() ||
      all_clusters_[idx].storage_node_name == nullptr) {
    thread_safe_print::ThreadSafePrintLineToStdErr(
        "GetBlockMeta oob block=", block, " clusters=", all_clusters_.size(),
        " inited=", inited_);
    std::abort();
  }
  const auto& c = all_clusters_[idx];
  const uint64_t which_block = block % kDataBlocksPreCluster;
  *storage_node_name = const_cast<std::string*>(c.storage_node_name);
  *lba_offset =
      c.start_lba + (which_block * kBytesPreDataBlock / kBytesPreLogicBlock);
}

void LargeBinaryFileAllocatorClient::SetGenerationLocked(uint64_t generation) {
  local_free_blocks_.clear();
  local_grants_.clear();
  pending_returns_.clear();
  pending_retirements_.clear();
  allocator_generation_ = generation;
  cv_->notify_all();
}

void LargeBinaryFileAllocatorClient::InitializeGeneration(uint64_t which_copy) {
  if (return_worker_.joinable()) return;
  uint64_t generation = 1, incarnation = 1;
  FetchBatch(which_copy, &generation, &incarnation);
  std::lock_guard lock{*m_};
  SetGenerationLocked(generation);
  pool_incarnation_ = incarnation;
  return_worker_ = std::thread([this, which_copy] {
    pthread_setname_np(pthread_self(), "block_return");
    ReturnWorker(which_copy);
  });
}

void LargeBinaryFileAllocatorClient::ReloadFromZk(uint64_t which_copy,
                                                  ZookeeperClient* zk_client) {
  if (!zk_client) {
    DropLocalFreeBlocks();
    return;
  }
  auto view = TryLoadBlockBitmapFromZk(which_copy, zk_client, storage_nodes_);
  if (!view.inited) throw std::runtime_error("allocator layout unavailable");
  uint64_t generation = 1, incarnation = 1;
  FetchBatch(which_copy, &generation, &incarnation);
  std::unique_lock lock(*m_);
  cv_->wait(lock, [&] { return !refill_in_flight_; });
  if (generation < allocator_generation_ || incarnation < pool_incarnation_)
    throw std::runtime_error("stale allocator layout");
  if (generation != allocator_generation_ || incarnation != pool_incarnation_)
    SetGenerationLocked(generation);
  pool_incarnation_ = incarnation;
  all_clusters_ = std::move(view.all_clusters);
  block_cnt_ = view.block_cnt;
  inited_ = view.inited;
  thread_safe_print::ThreadSafePrintLine(
      "client reload large binary file for copy", which_copy,
      " block_cnt=", block_cnt_);
}
}  // namespace spdk_env
