#pragma once

#include <string>
#include <vector>
namespace spdk_env {

void PrintBdevInfo();
void GetBdevNameList(std::vector<std::string>& bdev_name_list);

}  // namespace spdk_env