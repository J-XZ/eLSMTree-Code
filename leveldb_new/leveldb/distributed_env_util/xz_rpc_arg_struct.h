#pragma once

#include "xz_rpc.h"
#include <cstdint>
#include <cstring>
#include <rte_memcpy.h>

#define DEFINE_BUFFER_SERIALIZATION(TypeName)     \
  void FromBuffer(void* buffer) {                 \
    auto* other = static_cast<TypeName*>(buffer); \
    rte_memcpy(this, other, sizeof(TypeName));    \
  }                                               \
  void ToBuffer(void* buffer) const {             \
    auto* other = static_cast<TypeName*>(buffer); \
    rte_memcpy(other, this, sizeof(TypeName));    \
  }

#define DEFINE_STRUCT_WITH_SERIALIZATION(StructName, ...) \
  struct __attribute__((packed)) StructName {             \
    __VA_ARGS__                                           \
    DEFINE_BUFFER_SERIALIZATION(StructName)               \
  };

namespace spdk_env {

DEFINE_STRUCT_WITH_SERIALIZATION(ReadBlocksArg,
                                 XzRpcRequestKind kind{
                                     XzRpcRequestKind::kReadBlocks};
                                 int who_am_i{}; uint64_t block_cnt{};
                                 uint32_t lkey{}; uint64_t local_buffer_addr{};)

DEFINE_STRUCT_WITH_SERIALIZATION(WriteBlocksArg,
                                 XzRpcRequestKind kind{
                                     XzRpcRequestKind::kWriteBlocks};
                                 int who_am_i{}; uint64_t block_cnt{};)

DEFINE_STRUCT_WITH_SERIALIZATION(IoFailedArg,
                                 XzRpcRequestKind kind{
                                     XzRpcRequestKind::kIoFailed};
                                 uint64_t signal_cnt{};)

DEFINE_STRUCT_WITH_SERIALIZATION(
    ReadBlocksPrepareOkArg,
    XzRpcRequestKind kind{XzRpcRequestKind::kReadBlocksPrepareOk};
    uint64_t remote_buffer_addr{}; uint32_t remote_lkey{};  //
    uint64_t local_buffer_addr{}; uint32_t local_rkey{};    //
    uint64_t read_ok_block_cnt{};                           //
    uint64_t write_ok_block_cnt{};                          //
    uint64_t buffer_len{};                                  //
    uint64_t who_am_i{};)

}  // namespace spdk_env
