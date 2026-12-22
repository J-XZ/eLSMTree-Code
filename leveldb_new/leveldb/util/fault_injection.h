#pragma once

#ifdef ELSM_FAULT_INJECTION
#include <cstdint>
#include <string_view>

namespace fault_injection {
struct BlobfsOperation {
  int64_t partition;
  int64_t slot;
  std::string_view file_name;
  bool is_delete;
};

void Point(std::string_view name, int64_t partition, int64_t slot,
           std::string_view detail);
}  // namespace fault_injection
extern "C" void* elsm_blobfs_swap_operation(void* operation);
extern "C" void elsm_blobfs_changelog_fault_hook(uint32_t op);
#define ELSM_FAULT_POINT(...) ::fault_injection::Point(__VA_ARGS__)
#else
#define ELSM_FAULT_POINT(...) ((void)0)
#endif
