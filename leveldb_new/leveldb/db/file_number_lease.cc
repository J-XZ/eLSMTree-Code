#include "db/file_number_lease.h"

#include <cassert>

namespace leveldb {

FileNumberRange FileNumberIssuer::Peek(uint32_t count) const {
  assert(count == kFileNumberLeaseCount);
  const uint64_t start = next();
  return FileNumberRange{start, start + count};
}

void FileNumberIssuer::CommitTake(const FileNumberRange& range) {
  assert(range.valid());
  RaiseToAtLeast(range.limit);
}

void FileNumberIssuer::RaiseToAtLeast(uint64_t next) {
  uint64_t current = next_.load(std::memory_order_relaxed);
  while (current < next &&
         !next_.compare_exchange_weak(current, next, std::memory_order_release,
                                      std::memory_order_relaxed)) {
  }
}

uint64_t FileNumberLeaseCache::TakeOne() {
  assert(!Empty());
  const uint64_t n = next_;
  ++next_;
  return n;
}

void InsertFileNumbersIntoPending(std::set<uint64_t>* pending,
                                  FileNumberRange range) {
  assert(pending != nullptr);
  if (!range.valid()) {
    return;
  }
  for (uint64_t n = range.start; n < range.limit; ++n) {
    pending->insert(n);
  }
}

}  // namespace leveldb
