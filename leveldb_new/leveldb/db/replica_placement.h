#ifndef STORAGE_LEVELDB_DB_REPLICA_PLACEMENT_H_
#define STORAGE_LEVELDB_DB_REPLICA_PLACEMENT_H_

#include <cstdint>

namespace leveldb {
namespace ReplicaPlacement {

inline int MemTableReceiverIndex(int source_executor_idx, int slot,
                                 int executor_count) {
  if (executor_count <= 1 || slot < 0) return -1;
  if (executor_count == 2) {
    return (source_executor_idx + 1) % 2;
  }
  const int offset = slot == 0 ? 1 : slot;
  return (source_executor_idx + offset) % executor_count;
}

inline int SstExecutorIndex(uint64_t file_number, int slot,
                            int executor_count) {
  if (executor_count <= 0 || slot < 0) return -1;
  return static_cast<int>(
      (file_number + static_cast<uint64_t>(slot + executor_count - 1)) %
      static_cast<uint64_t>(executor_count));
}

}  // namespace ReplicaPlacement
}  // namespace leveldb

#endif  // STORAGE_LEVELDB_DB_REPLICA_PLACEMENT_H_
