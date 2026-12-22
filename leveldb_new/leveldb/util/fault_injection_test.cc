#include "util/fault_injection.h"

#include <sys/wait.h>
#include <unistd.h>

#include <cstdlib>
#include <fstream>
#include <iostream>

int main() {
  char dir[] = "/tmp/elsm-fault-XXXXXX";
  if (!mkdtemp(dir)) return 1;
  std::string path = std::string(dir) + "/control", log = path + ".log";
  setenv("ELSM_FAULT_CONTROL_FILE", path.c_str(), 1);
  auto hit = [] { ELSM_FAULT_POINT("test", 3, 4, "example"); };
  hit();
  auto arm = [&](int target, const char* point = "test") {
    std::ofstream(path) << "point=" << point
                        << "\npartition=3\nslot=4\ntarget_hit=" << target
                        << "\nlog_file=" << log << "\n";
  };
  arm(10);
  hit();
  arm(2);
  ELSM_FAULT_POINT("other", 3, 4, "");
  ELSM_FAULT_POINT("test", 2, 4, "");
  ELSM_FAULT_POINT("test", 3, 5, "");
  hit();
  if (access(log.c_str(), F_OK) == 0) return 2;
  auto expect_trigger = [&](auto trigger, const std::string& expected) {
    auto child = fork();
    if (!child) {
      trigger();
      _exit(1);
    }
    int status;
    if (child < 0 || waitpid(child, &status, 0) != child ||
        !WIFEXITED(status) || WEXITSTATUS(status) != 137)
      return false;
    std::ifstream input(log);
    std::string line;
    if (!std::getline(input, line) ||
        line != "FAULT_TRIGGERED point=" + expected +
                    " partition=3 slot=4 pid=" + std::to_string(child) +
                    " detail=example")
      return false;
    std::cout << line << std::endl;
    return unlink(log.c_str()) == 0;
  };
  if (!expect_trigger(hit, "test hit=2")) return 3;
  for (bool deleting : {false, true}) {
    const char* point = deleting ? "blobfs_delete_log" : "blobfs_create_log";
    arm(1, point);
    const uint32_t op = deleting ? 2 : 1;
    fault_injection::BlobfsOperation operation{3, 4, "example", deleting};
    elsm_blobfs_changelog_fault_hook(op);
    elsm_blobfs_swap_operation(&operation);
    elsm_blobfs_changelog_fault_hook(3);
    elsm_blobfs_changelog_fault_hook(deleting ? 1 : 2);
    if (!expect_trigger([&] { elsm_blobfs_changelog_fault_hook(op); },
                        std::string(point) + " hit=1"))
      return 4;
    if (elsm_blobfs_swap_operation(nullptr) != &operation) return 5;
  }
  unlink(path.c_str());
  hit();
  rmdir(dir);
}
