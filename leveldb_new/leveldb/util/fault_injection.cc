#include "util/fault_injection.h"

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <atomic>
#include <cerrno>
#include <charconv>
#include <cstdlib>
#include <fstream>
#include <mutex>
#include <sstream>
#include <utility>

namespace fault_injection {
namespace {
struct Control {
  std::string point, log;
  int64_t partition = -1, slot = -1, target = 0;

  bool Parse(const std::string& text) {
    std::istringstream stream(text);
    std::string line;
    while (std::getline(stream, line)) {
      if (line.empty()) continue;
      auto pos = line.find('=');
      if (pos == std::string::npos) return false;
      auto key = line.substr(0, pos);
      auto value = line.substr(pos + 1);
      if (key == "point")
        point = value;
      else if (key == "log_file")
        log = value;
      else {
        int64_t n;
        auto end = value.data() + value.size();
        auto result = std::from_chars(value.data(), end, n);
        if (result.ec != std::errc{} || result.ptr != end || n < -1)
          return false;
        if (key == "partition")
          partition = n;
        else if (key == "slot")
          slot = n;
        else if (key == "target_hit")
          target = n;
        else
          return false;
      }
    }
    return target > 0 && !point.empty() && !log.empty();
  }
};

std::mutex mutex;
Control control;
std::atomic<int64_t> hits{0};

bool Match(std::string_view name, int64_t partition, int64_t slot) {
  static struct stat previous{};
  static std::string contents;
  const char* path = std::getenv("ELSM_FAULT_CONTROL_FILE");
  struct stat st{};
  if (!path || stat(path, &st) != 0) {
    previous = {};
    contents.clear();
    control = {};
    return false;
  }
  if (st.st_ino != previous.st_ino || st.st_size != previous.st_size ||
      st.st_mtim.tv_sec != previous.st_mtim.tv_sec ||
      st.st_mtim.tv_nsec != previous.st_mtim.tv_nsec) {
    std::ifstream file(path);
    std::string text((std::istreambuf_iterator<char>(file)), {});
    if (!file || text.size() != static_cast<size_t>(st.st_size)) return false;
    if (contents != text) {
      contents = text;
      control = {};
      if (!control.Parse(text)) control = {};
      hits = 0;
    }
    previous = st;
  }
  return control.target && name == control.point &&
         (control.partition == -1 || partition == control.partition) &&
         (control.slot == -1 || slot == control.slot);
}
}  // namespace

void Point(std::string_view name, int64_t partition, int64_t slot,
           std::string_view detail) {
  std::lock_guard lock(mutex);
  if (!Match(name, partition, slot) || ++hits != control.target) return;
  std::ostringstream out;
  out << "FAULT_TRIGGERED point=" << name << " hit=" << control.target
      << " partition=" << partition << " slot=" << slot << " pid=" << getpid()
      << " detail=" << detail << '\n';
  auto line = out.str();
  int fd = open(control.log.c_str(), O_WRONLY | O_CREAT | O_APPEND, 0600);
  if (fd < 0) _exit(136);
  for (size_t offset = 0; offset < line.size();) {
    auto n = write(fd, line.data() + offset, line.size() - offset);
    if (n < 0 && errno == EINTR) continue;
    if (n <= 0) _exit(136);
    offset += n;
  }
  while (fsync(fd) < 0)
    if (errno != EINTR) _exit(136);
  _exit(137);
}
}  // namespace fault_injection

#ifdef ELSM_FAULT_INJECTION
static thread_local fault_injection::BlobfsOperation* active_operation;

extern "C" void* elsm_blobfs_swap_operation(void* operation) {
  return std::exchange(
      active_operation,
      static_cast<fault_injection::BlobfsOperation*>(operation));
}

extern "C" void elsm_blobfs_changelog_fault_hook(uint32_t op) {
  if (!active_operation) return;
  const auto& [partition, slot, file_name, is_delete] = *active_operation;
  if (op == 1 && !is_delete) {
    ELSM_FAULT_POINT("blobfs_create_log", partition, slot, file_name);
  } else if (op == 2 && is_delete) {
    ELSM_FAULT_POINT("blobfs_delete_log", partition, slot, file_name);
  }
}
#endif
