#pragma once

#include <cstdint>

namespace spdk_env {
constexpr uint64_t kBytesPerKB = 1ULL << 10ULL;
constexpr uint64_t kBytesPerMB = 1ULL << 20ULL;
constexpr uint64_t kBytesPerGB = 1ULL << 30ULL;
constexpr uint64_t kBytesPerTB = 1ULL << 40ULL;
}  // namespace spdk_env