#include "distributed_env_util/nvmf_pool_manager.h"
#include "distributed_env_util/calculate_byte_static.h"
#include "spdk/bdev.h"
#include "spdk/bdev_module.h"
#include "thread_safe_printx.h"

namespace spdk_env {

void PrintBdevInfo() {
  auto* bdev = spdk_bdev_first();
  if (bdev == nullptr) {
    thread_safe_print::ThreadSafePrintLineToStdErr("no bdev registered");
  } else {
    while (bdev != nullptr) {
      thread_safe_print::ThreadSafePrintLine(
          "bdev:\n", "name:", bdev->name, "\n",
          "product_name:", bdev->product_name, "\n",
          "block_size:", bdev->blocklen, "\n", "block_count:", bdev->blockcnt,
          "\n", "total_bytes:", bdev->blockcnt * bdev->blocklen / kBytesPerMB,
          "MB\n", "write_cache:", bdev->write_cache, " \n ");
      bdev = spdk_bdev_next(bdev);
    }
  }
}

void GetBdevNameList(std::vector<std::string>& bdev_name_list) {
  auto* bdev = spdk_bdev_first();
  if (bdev == nullptr) {
    thread_safe_print::ThreadSafePrintLineToStdErr("no bdev registered");
  } else {
    while (bdev != nullptr) {
      bdev_name_list.emplace_back(bdev->name);
      bdev = spdk_bdev_next(bdev);
    }
  }
}
}  // namespace spdk_env