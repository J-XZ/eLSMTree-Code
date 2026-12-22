#pragma once

#include <cstdint>
#include <functional>
#include <string>
#include <vector>
#include "leveldb/export.h"

class ShardRoutingDelta;

namespace leveldb {
class Snapshot;

// Options that control read operations
struct LEVELDB_EXPORT ReadOptions {
  bool mem_only = false;
  // If true, all data read from underlying storage will be
  // verified against corresponding checksums.
  bool verify_checksums = false;

  // Should the data read for this iteration be cached in memory?
  // Callers may wish to set this field to false for bulk scans.
  bool fill_cache = true;

  // If "snapshot" is non-null, read as of the supplied snapshot
  // (which must belong to the DB that is being read and which must
  // not have been released).  If "snapshot" is null, use an implicit
  // snapshot of the state at the beginning of this read operation.
  const Snapshot* snapshot = nullptr;

  uint64_t snapshot_sequence_number = UINT64_MAX;
};

// Options that control write operations
struct LEVELDB_EXPORT WriteOptions {
  WriteOptions() = default;

  // If true, the write will be flushed from the operating system
  // buffer cache (by calling WritableFile::Sync()) before the write
  // is considered complete.  If this flag is true, writes will be
  // slower.
  //
  // If this flag is false, and the machine crashes, some recent
  // writes may be lost.  Note that if it is just the process that
  // crashes (i.e., the machine does not reboot), no writes will be
  // lost even if sync==false.
  //
  // In other words, a DB write with sync==false has similar
  // crash semantics as the "write()" system call.  A DB write
  // with sync==true has similar crash semantics to a "write()"
  // system call followed by "fsync()".
  bool sync = false;
};

struct HandoffSource {
  uint32_t source_node_id;
  uint64_t source_boot_inc;
  uint64_t old_shard_epoch;
  std::string min_key_include;
  std::string max_key_not_include;
  uint64_t cutoff_seq;
  int source_node_index;
};

struct ShardRouteEntry {
  int node_index;
  uint32_t physical_node_id;
  std::string min_user_key_include;
  std::string max_user_key_not_include;
  uint64_t shard_epoch = 0;
  uint64_t boot_inc = 0;
  std::string rpc_endpoint;
  std::vector<HandoffSource> handoff_sources;
  uint64_t writer_generation = 0;

  ShardRoutingDelta RoutingDelta() const;
};

class XzSnapshot {
 public:
  struct Owner {
    uint64_t sequence = 0;
    uint64_t handle_epoch = 0;
    uint64_t handle_id = 0;
    uint64_t handle_generation = 0;
  };

  XzSnapshot() = default;
  XzSnapshot(const XzSnapshot&) = delete;
  XzSnapshot& operator=(const XzSnapshot&) = delete;
  ~XzSnapshot() {
    if (release_pins) release_pins();
  }

  uint64_t session_id = 0;
  uint64_t membership_epoch = 0;
  uint64_t routing_commit_version = 0;
  std::vector<ShardRouteEntry> routes;
  std::vector<Owner> owners;
  std::function<void()> release_pins;
};

}  // namespace leveldb
