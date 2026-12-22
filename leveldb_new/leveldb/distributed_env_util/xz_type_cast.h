#pragma once

#include <cstdint>
#include <type_traits>
namespace spdk_env {

template <typename T>
inline uint64_t PtrToUint64(T* ptr) {
  static_assert(std::is_pointer_v<T*>, "Only pointers can be converted.");
  return static_cast<uint64_t>(reinterpret_cast<uintptr_t>(ptr));
}

template <typename T>
inline T* Uint64ToPtr(uint64_t val) {
  static_assert(std::is_pointer_v<T*>, "Target type must be pointer.");
  return reinterpret_cast<T*>(static_cast<uintptr_t>(val));
}
}  // namespace spdk_env