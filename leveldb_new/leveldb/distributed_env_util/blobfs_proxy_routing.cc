#include "distributed_env_util/blobfs_proxy_routing.h"

#include <arpa/inet.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <charconv>
#include <limits>
#include <set>
#include <stdexcept>
#include <strings.h>
#include <utility>
#include <thread>

#include "thread_safe_printx.h"

#include "distributed_env_util/const_value.h"
#include "spdk/json.h"
#include "spdk/nvmf_spec.h"
#include "xzxz.pb.h"

namespace spdk_env {
namespace {

using Clock = std::chrono::steady_clock;
constexpr size_t kMaxDrainLine = SPDK_NVMF_NQN_MAX_LEN + sizeof("DRAIN \n") - 1;

std::string_view CtrlrNameWithoutNamespace(std::string_view name) {
  const auto pos = name.find_last_not_of("0123456789");
  if (pos != std::string_view::npos && pos > 0 && pos + 1 < name.size() &&
      name[pos] == 'n') {
    return name.substr(0, pos);
  }
  return name;
}

bool IsToken(std::string_view text) {
  return !text.empty() &&
         std::all_of(text.begin(), text.end(),
                     [](unsigned char c) { return c > ' ' && c < 127; });
}

bool ParseUint64(std::string_view text, uint64_t* value) {
  if (text.empty()) return false;
  const auto end = text.data() + text.size();
  const auto parsed = std::from_chars(text.data(), end, *value);
  return parsed.ec == std::errc{} && parsed.ptr == end;
}

bool WaitForSocket(int fd, short events, Clock::time_point deadline) {
  while (Clock::now() < deadline) {
    const auto left =
        std::chrono::ceil<std::chrono::milliseconds>(deadline - Clock::now());
    pollfd socket{fd, events, 0};
    const int ready = poll(&socket, 1, std::max<int64_t>(0, left.count()));
    if (ready > 0) return (socket.revents & (events | POLLERR | POLLHUP)) != 0;
    if (ready == 0 || errno != EINTR) return false;
  }
  return false;
}

StorageDrainResult ExchangeStorageDrain(const std::string& target_ip, int port,
                                        const std::string& hostnqn) {
  if (!IsStorageDrainHostNqn(hostnqn)) {
    return {StorageDrainStatus::kError, 0,
            "invalid drain endpoint or host NQN"};
  }
  std::string reply;
  StorageControlError error;
  if (!ExchangeStorageControlLine(target_ip, port, "DRAIN " + hostnqn + "\n",
                                  kStorageDrainIoTimeout, &reply, &error)) {
    switch (error) {
      case StorageControlError::kEndpoint:
        return {StorageDrainStatus::kError, 0,
                "invalid drain endpoint or host NQN"};
      case StorageControlError::kSocket:
        return {StorageDrainStatus::kError, 0, "socket failed"};
      case StorageControlError::kConnect:
        return {StorageDrainStatus::kError, 0, "connect failed"};
      default:
        return {StorageDrainStatus::kError, 0, "drain I/O failed"};
    }
  }
  uint64_t target_gen;
  if (reply.starts_with("OK ") &&
      ParseUint64(std::string_view(reply).substr(3), &target_gen) &&
      target_gen != 0) {
    return {StorageDrainStatus::kOk, target_gen, {}};
  }
  if (reply == "ERR timeout" || reply == "ERR busy") {
    return {StorageDrainStatus::kRetryable, 0, reply};
  }
  return {StorageDrainStatus::kError, 0, "drain rejected: " + reply};
}

constexpr uint64_t kBlobfsRouteHashSeed = 14695981039346656037ULL;

uint64_t RendezvousScore(uint32_t node_id, uint32_t partition) {
  uint64_t x = ((uint64_t{node_id} << 32) | partition) ^ kBlobfsRouteHashSeed;
  x += 0x9e3779b97f4a7c15ULL;
  x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9ULL;
  x = (x ^ (x >> 27)) * 0x94d049bb133111ebULL;
  return x ^ (x >> 31);
}

}  // namespace

std::string BuildComputeHostNqn(uint32_t node_id, uint64_t boot_inc) {
  return "nqn.2026-01.org.elsmtree:compute-node" + std::to_string(node_id) +
         "-" + std::to_string(boot_inc);
}

std::string ComputeFenceZkPath(uint32_t node_id, uint64_t boot_inc) {
  return "/elsm_compute_fence/cn_" + std::to_string(node_id) + "_" +
         std::to_string(boot_inc);
}

bool ParseComputeFenceZkPath(std::string_view path, uint32_t* node_id,
                             uint64_t* boot_inc) {
  constexpr std::string_view prefix = "/elsm_compute_fence/cn_";
  if (!path.starts_with(prefix)) return false;
  const auto ids = path.substr(prefix.size());
  const auto split = ids.find('_');
  uint64_t node = 0;
  if (split == ids.npos || !ParseUint64(ids.substr(0, split), &node) ||
      node > 255 || !ParseUint64(ids.substr(split + 1), boot_inc) ||
      *boot_inc == 0)
    return false;
  *node_id = static_cast<uint32_t>(node);
  return path == ComputeFenceZkPath(*node_id, *boot_inc);
}

std::string RewriteSpdkJsonWithHostNqn(const std::string& source_json,
                                       const std::string& hostnqn) {
  if (!IsStorageDrainHostNqn(hostnqn) ||
      hostnqn.find_first_of("\\\"") != hostnqn.npos) {
    throw std::invalid_argument("invalid compute host NQN");
  }
  auto input = source_json;
  constexpr auto comments = SPDK_JSON_PARSE_FLAG_ALLOW_COMMENTS;
  const auto count = spdk_json_parse(input.data(), input.size(), nullptr, 0,
                                     nullptr, comments);
  if (count <= 0) throw std::invalid_argument("invalid SPDK JSON");
  std::vector<spdk_json_val> original(count);
  std::vector<spdk_json_val> decoded(count);
  if (spdk_json_parse(input.data(), input.size(), original.data(), count,
                      nullptr, comments) != count ||
      spdk_json_parse(
          input.data(), input.size(), decoded.data(), count, nullptr,
          comments | SPDK_JSON_PARSE_FLAG_DECODE_IN_PLACE) != count) {
    throw std::invalid_argument("invalid SPDK JSON");
  }
  spdk_json_val* subsystems = nullptr;
  if (spdk_json_find_array(decoded.data(), "subsystems", nullptr,
                           &subsystems) != 0) {
    throw std::invalid_argument("missing SPDK subsystems");
  }

  std::string output;
  output.reserve(source_json.size());
  size_t copied = 0;
  for (auto* sub = spdk_json_array_first(subsystems); sub;
       sub = spdk_json_next(sub)) {
    spdk_json_val* calls = nullptr;
    if (spdk_json_find_array(sub, "config", nullptr, &calls) != 0) continue;
    for (auto* call = spdk_json_array_first(calls); call;
         call = spdk_json_next(call)) {
      spdk_json_val* method = nullptr;
      if (spdk_json_find_string(call, "method", nullptr, &method) != 0 ||
          !spdk_json_strequal(method, "bdev_nvme_attach_controller"))
        continue;
      spdk_json_val* params = nullptr;
      spdk_json_val* trtype = nullptr;
      if (spdk_json_find(call, "params", nullptr, &params,
                         SPDK_JSON_VAL_OBJECT_BEGIN) != 0 ||
          spdk_json_find_string(params, "trtype", nullptr, &trtype) != 0 ||
          trtype->len != 4 ||
          strncasecmp(static_cast<const char*>(trtype->start), "RDMA", 4) !=
              0) {
        continue;
      }
      spdk_json_val* host = nullptr;
      const int found =
          spdk_json_find_string(params, "hostnqn", nullptr, &host);
      if (found == 0) {
        const auto& token = original[host - decoded.data()];
        const auto offset =
            static_cast<const char*>(token.start) - input.data();
        output.append(source_json, copied, offset - copied);
        output.append(hostnqn);
        copied = offset + token.len;
      } else if (found == -ENOENT) {
        const auto* end = params + spdk_json_val_len(params) - 1;
        const auto offset = static_cast<const char*>(end->start) - input.data();
        output.append(source_json, copied, offset - copied);
        output.append(",\"hostnqn\":\"").append(hostnqn).append("\"");
        copied = offset;
      } else {
        throw std::invalid_argument("invalid SPDK hostnqn parameter");
      }
    }
  }
  output.append(source_json, copied, source_json.npos);
  return output;
}

std::string_view CanonicalBlobfsBasename(std::string_view file_name) {
  const auto slash = file_name.rfind('/');
  return slash == std::string_view::npos ? file_name
                                         : file_name.substr(slash + 1);
}

std::string BlobfsMetaNvmfTrsvcid(std::string_view data_trsvcid) {
  return data_trsvcid == "4420" ? "4421" : std::string(data_trsvcid);
}

uint32_t InitialPartitionForFile(std::string_view file_name,
                                 uint32_t partition_count) {
  const auto basename = CanonicalBlobfsBasename(file_name);
  if (partition_count == 0 || basename.starts_with("MANIFEST-")) return 0;
  uint64_t hash = kBlobfsRouteHashSeed;
  for (unsigned char c : basename) {
    hash ^= c;
    hash *= 1099511628211ULL;
  }
  return hash % partition_count;
}

std::string BlobfsPoolReadyZkPath(uint64_t slot, uint32_t partition) {
  return kBlobfsProxyPoolReadyZkNode + "/" + std::to_string(slot) + "/" +
         std::to_string(partition);
}

std::string BlobfsPartitionRootZkPath(uint64_t copy, uint32_t partition) {
  return kBlobfsFilesZkNode + std::to_string(copy) + "/p" +
         std::to_string(partition);
}

std::string BlobfsFileZkPath(uint64_t copy, std::string_view file_name,
                             uint32_t partition_count) {
  const auto basename = CanonicalBlobfsBasename(file_name);
  auto path = BlobfsPartitionRootZkPath(
      copy, InitialPartitionForFile(basename, partition_count));
  path += '/';
  path.append(basename);
  return path;
}

std::string FormatProxyMemberName(uint32_t node_id,
                                  std::string_view instance_id) {
  return std::to_string(node_id) + "-" + std::string(instance_id);
}

bool ParseProxyMemberName(std::string_view entry, ProxyMember* out) {
  const auto dash = entry.find('-');
  if (dash == std::string_view::npos || dash == 0 || dash + 1 == entry.size() ||
      entry.find('/') != std::string_view::npos) {
    return false;
  }
  uint32_t id;
  const auto end = entry.data() + dash;
  const auto parsed = std::from_chars(entry.data(), end, id);
  if (parsed.ec != std::errc{} || parsed.ptr != end) return false;
  *out = {id, std::string(entry.substr(dash + 1)), std::string(entry)};
  return true;
}

std::string BuildProxyHostNqn(const ProxyMember& member) {
  return "nqn.2016-06.io.spdk:proxy-" + member.entry_name;
}

std::string FormatLastMountRecord(const LastMountRecord& record) {
  std::string text = record.member_name + " " + record.hostnqn + " ";
  for (size_t i = 0; i < record.slot_gens.size(); ++i) {
    if (i != 0) text += ',';
    text += std::to_string(record.slot_gens[i]);
  }
  return text;
}

bool ParseLastMountRecord(std::string_view text, LastMountRecord* record) {
  const auto member_end = text.find(' ');
  if (member_end == std::string_view::npos) return false;
  const auto name = text.substr(0, member_end);
  text.remove_prefix(member_end + 1);
  const auto host_end = text.find(' ');
  if (host_end == std::string_view::npos) return false;
  const auto host = text.substr(0, host_end);
  text.remove_prefix(host_end + 1);
  ProxyMember member;
  if (!IsToken(name) || !ParseProxyMemberName(name, &member) ||
      !IsStorageDrainHostNqn(host) || host != BuildProxyHostNqn(member)) {
    return false;
  }
  LastMountRecord parsed{std::string(name), std::string(host), {}};
  for (;;) {
    const auto comma = text.find(',');
    uint64_t generation;
    if (!ParseUint64(text.substr(0, comma), &generation)) return false;
    parsed.slot_gens.push_back(generation);
    if (comma == std::string_view::npos) break;
    text.remove_prefix(comma + 1);
  }
  *record = std::move(parsed);
  return true;
}

namespace {

bool ValidSlotReplacementMembers(
    const std::vector<SlotMemberReplace>& members) {
  if (members.empty()) return false;
  std::set<std::string_view> names, old_ips, new_ips, nqns;
  const auto valid_field = [](std::string_view field) {
    return IsToken(field) &&
           field.find_first_of(",|") == std::string_view::npos;
  };
  for (const auto& member : members) {
    if (!valid_field(member.bdev_name) || !valid_field(member.old_ip) ||
        !valid_field(member.new_ip) || !valid_field(member.nqn) ||
        !valid_field(member.trsvcid) ||
        !names.insert(member.bdev_name).second ||
        !old_ips.insert(member.old_ip).second ||
        !new_ips.insert(member.new_ip).second ||
        !nqns.insert(member.nqn).second) {
      return false;
    }
  }
  return true;
}

}  // namespace

std::string SlotReplaceZkPath(uint64_t slot) {
  return kBlobfsProxySlotReplaceZkNode + "/" + std::to_string(slot);
}

std::string FormatSlotReplaceRecord(const SlotReplaceRecord& record) {
  std::string encoded = std::to_string(record.slot) + " " +
                        std::to_string(record.generation) + " " + record.state;
  char separator = ' ';
  for (const auto& member : record.members) {
    encoded += separator;
    encoded += member.bdev_name + "|" + member.old_ip + "|" + member.new_ip +
               "|" + member.nqn + "|" + member.trsvcid;
    separator = ',';
  }
  return encoded;
}

bool ParseSlotReplaceRecord(std::string_view text, SlotReplaceRecord* record) {
  std::string_view fields[3];
  for (auto& field : fields) {
    const auto separator = text.find(' ');
    if (separator == std::string_view::npos) return false;
    field = text.substr(0, separator);
    text.remove_prefix(separator + 1);
  }
  SlotReplaceRecord parsed;
  if (!ParseUint64(fields[0], &parsed.slot) ||
      !ParseUint64(fields[1], &parsed.generation) || parsed.generation == 0 ||
      (fields[2] != "rebuilding" && fields[2] != "ready")) {
    return false;
  }
  parsed.state = fields[2];
  for (;;) {
    const auto comma = text.find(',');
    auto member = text.substr(0, comma);
    std::string parts[5];
    for (size_t i = 0; i < 4; ++i) {
      const auto bar = member.find('|');
      if (bar == std::string_view::npos) return false;
      parts[i] = member.substr(0, bar);
      member.remove_prefix(bar + 1);
    }
    parts[4] = member;
    parsed.members.push_back({std::move(parts[0]), std::move(parts[1]),
                              std::move(parts[2]), std::move(parts[3]),
                              std::move(parts[4])});
    if (comma == std::string_view::npos) break;
    text.remove_prefix(comma + 1);
  }
  if (!ValidSlotReplacementMembers(parsed.members)) return false;
  *record = std::move(parsed);
  return true;
}

std::optional<uint64_t> SelectSlotReplacementGeneration(
    const SlotReplaceRecord& previous,
    const std::vector<SlotMemberReplace>& members) {
  if (previous.generation != 0 && previous.members == members) {
    return previous.generation;
  }
  if (previous.state == "rebuilding" ||
      previous.generation == std::numeric_limits<uint64_t>::max()) {
    return std::nullopt;
  }
  return previous.generation + 1;
}

std::vector<SlotMemberReplace> SlotReplacementMembers(
    const AddReplicaArg& arg) {
  std::vector<SlotMemberReplace> members;
  members.reserve(arg.members_size());
  for (const auto& member : arg.members()) {
    members.push_back({member.bdev_name(), member.old_storage_ip(),
                       member.new_storage_ip(), member.nqn(),
                       member.trsvcid()});
  }
  return members;
}

bool SlotReplacementMatchesNames(const std::vector<SlotMemberReplace>& members,
                                 const std::vector<std::string>& names) {
  return members.size() == names.size() &&
         ValidSlotReplacementMembers(members) &&
         std::all_of(members.begin(), members.end(), [&](const auto& member) {
           return std::find(names.begin(), names.end(), member.bdev_name) !=
                  names.end();
         });
}

bool SlotReplacementIpsMatchPrefix(
    const std::vector<SlotMemberReplace>& members, std::string_view ip_prefix) {
  const auto valid_ip = [&](const std::string& ip) {
    in_addr address{};
    return !ip_prefix.empty() && ip.starts_with(ip_prefix) &&
           inet_pton(AF_INET, ip.c_str(), &address) == 1;
  };
  return std::all_of(members.begin(), members.end(), [&](const auto& member) {
    return valid_ip(member.old_ip) && valid_ip(member.new_ip);
  });
}

bool NormalizeSlotReplacementMembers(
    size_t slot, std::vector<SlotMemberReplace>* members,
    const std::vector<std::vector<std::string>>& names,
    const std::map<std::string, std::string>& ips, std::string_view ip_prefix) {
  if (slot >= names.size() || members->size() != names[slot].size())
    return false;
  for (size_t i = 0; i < members->size(); ++i) {
    if ((*members)[i].bdev_name.empty())
      (*members)[i].bdev_name = names[slot][i];
  }
  if (!SlotReplacementMatchesNames(*members, names[slot]) ||
      !SlotReplacementIpsMatchPrefix(*members, ip_prefix)) {
    return false;
  }
  std::set<std::string_view> reserved_ips;
  for (size_t other = 0; other < names.size(); ++other) {
    if (names[other].size() != members->size()) return false;
    if (other == slot) continue;
    for (const auto& name : names[other]) {
      const auto it = ips.find(name);
      if (it != ips.end()) reserved_ips.insert(it->second);
    }
  }
  for (const auto& member : *members) {
    if (reserved_ips.contains(member.old_ip)) return false;
    const auto current = ips.find(member.bdev_name);
    if (current == ips.end() || (current->second != member.old_ip &&
                                 current->second != member.new_ip)) {
      return false;
    }
    reserved_ips.insert(member.old_ip);
  }
  return std::none_of(
      members->begin(), members->end(),
      [&](const auto& member) { return reserved_ips.contains(member.new_ip); });
}

std::vector<std::pair<std::string, std::string>> SlotReplacementIpUpdates(
    const std::vector<SlotMemberReplace>& members) {
  std::vector<std::pair<std::string, std::string>> updates;
  updates.reserve(members.size());
  for (const auto& member : members) {
    updates.emplace_back(member.bdev_name, member.new_ip);
  }
  return updates;
}

bool PoolReadyMatchesGeneration(std::string_view marker, uint64_t generation) {
  return marker == std::to_string(generation);
}

bool SlotPartitionNeedsRebuild(const SlotReplaceRecord& record,
                               std::string_view marker) {
  return record.state == "rebuilding" &&
         !PoolReadyMatchesGeneration(marker, record.generation);
}

bool IsPrivateIPv4(const std::string& ip) {
  in_addr address{};
  if (inet_pton(AF_INET, ip.c_str(), &address) != 1) return false;
  const auto host = ntohl(address.s_addr);
  return (host >> 24) == 10 || (host >> 20) == 0xac1 || (host >> 16) == 0xc0a8;
}

bool ExchangeStorageControlLine(const std::string& ip, int port,
                                std::string_view line,
                                std::chrono::milliseconds timeout,
                                std::string* reply,
                                StorageControlError* error) {
  reply->clear();
  sockaddr_in address{};
  address.sin_family = AF_INET;
  if (port <= 0 || port > 65535 ||
      inet_pton(AF_INET, ip.c_str(), &address.sin_addr) != 1) {
    *error = StorageControlError::kEndpoint;
    return false;
  }
  address.sin_port = htons(port);
  const int fd = socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC | SOCK_NONBLOCK, 0);
  if (fd < 0) {
    *error = StorageControlError::kSocket;
    return false;
  }

  const auto deadline = Clock::now() + timeout;
  bool connected = connect(fd, reinterpret_cast<const sockaddr*>(&address),
                           sizeof(address)) == 0;
  if (!connected && errno == EINPROGRESS &&
      WaitForSocket(fd, POLLOUT, deadline)) {
    int socket_error = 0;
    socklen_t length = sizeof(socket_error);
    connected =
        getsockopt(fd, SOL_SOCKET, SO_ERROR, &socket_error, &length) == 0 &&
        socket_error == 0;
  }
  const bool exchanged = connected &&
                         WriteStorageDrainLine(fd, deadline, line) &&
                         ReadStorageDrainLine(fd, deadline, reply);
  close(fd);
  *error = exchanged ? StorageControlError::kNone
                     : (connected ? StorageControlError::kIo
                                  : StorageControlError::kConnect);
  return exchanged;
}

void NotifyStorageRetireClient(const std::vector<std::string>& storage_ips,
                               int port, const std::string& compute_ip) {
  in_addr peer{};
  if (port <= 0 || port > 65535 ||
      inet_pton(AF_INET, compute_ip.c_str(), &peer) != 1)
    return;

  const std::set<std::string> targets(storage_ips.begin(), storage_ips.end());
  for (const auto& target : targets) {
    in_addr address{};
    if (inet_pton(AF_INET, target.c_str(), &address) != 1) continue;
    try {
      std::thread([target, port, compute_ip] {
        std::string reply;
        StorageControlError error;
        const bool exchanged = ExchangeStorageControlLine(
            target, port, "RETIRE_CLIENT " + compute_ip + "\n",
            kStorageDrainIoTimeout, &reply, &error);
        if (error == StorageControlError::kSocket) {
          thread_safe_print::ThreadSafePrintLineToStdErr(
              "RETIRE_CLIENT socket: ", target);
        } else if (!exchanged || reply != "OK") {
          thread_safe_print::ThreadSafePrintLineToStdErr(
              "RETIRE_CLIENT ", compute_ip, " to ", target, " failed: ", reply);
        }
      }).detach();
    } catch (const std::exception& e) {
      thread_safe_print::ThreadSafePrintLineToStdErr("RETIRE_CLIENT ", target,
                                                     ": ", e.what());
    }
  }
}

bool ParseComputeRetireRequest(std::string_view args, uint32_t* node_id,
                               uint64_t* boot_inc, std::string* compute_ip) {
  const auto first = args.find(' ');
  if (first == args.npos) return false;
  const auto second = args.find(' ', first + 1);
  uint64_t node;
  if (second == args.npos || !ParseUint64(args.substr(0, first), &node) ||
      node > 255 ||
      !ParseUint64(args.substr(first + 1, second - first - 1), boot_inc) ||
      *boot_inc == 0)
    return false;
  *compute_ip = args.substr(second + 1);
  if (!IsPrivateIPv4(*compute_ip)) return false;
  *node_id = static_cast<uint32_t>(node);
  return true;
}

bool RetireComputeOnStorageTarget(const std::string& target_ip, int port,
                                  uint32_t node_id, uint64_t boot_inc,
                                  const std::string& compute_ip,
                                  uint64_t* target_gen, std::string* error) {
  std::string reply;
  StorageControlError control_error;
  if (!ExchangeStorageControlLine(
          target_ip, port,
          "RETIRE_COMPUTE " + std::to_string(node_id) + " " +
              std::to_string(boot_inc) + " " + compute_ip + "\n",
          std::chrono::seconds(18), &reply, &control_error)) {
    *error = "RETIRE_COMPUTE I/O failed";
    return false;
  }
  if (!reply.starts_with("OK ") ||
      !ParseUint64(std::string_view(reply).substr(3), target_gen) ||
      *target_gen == 0) {
    *error = "RETIRE_COMPUTE rejected: " + reply;
    return false;
  }
  return true;
}

std::vector<std::string> CollectLocalStorageCtrlrNames(
    const std::map<std::string, std::string>& storage_ip_map,
    std::string_view local_ip) {
  std::vector<std::string> names;
  for (const auto& [name, storage_ip] : storage_ip_map) {
    if (storage_ip == local_ip)
      names.emplace_back(CtrlrNameWithoutNamespace(name));
  }
  return names;
}

bool IsAllowedRemoteFailCtrlrName(
    std::string_view name, const std::vector<std::string>& local_ctrlr_names) {
  constexpr std::string_view allowed =
      "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789_.-";
  if (name.empty() || name.size() > 64 ||
      name.find_first_not_of(allowed) != name.npos) {
    return false;
  }
  const auto ctrlr = CtrlrNameWithoutNamespace(name);
  return std::none_of(
      local_ctrlr_names.begin(), local_ctrlr_names.end(),
      [&](const auto& local) { return name == local || ctrlr == local; });
}

bool IsStorageDrainHostNqn(std::string_view hostnqn) {
  return hostnqn.size() <= SPDK_NVMF_NQN_MAX_LEN && IsToken(hostnqn);
}

bool ReadStorageDrainLine(int fd, Clock::time_point deadline,
                          std::string* line) {
  line->clear();
  while (WaitForSocket(fd, POLLIN, deadline)) {
    char buf[kMaxDrainLine + 1];
    const auto n = recv(fd, buf, sizeof(buf), MSG_DONTWAIT);
    if (n < 0 && (errno == EINTR || errno == EAGAIN)) continue;
    if (n <= 0) return false;
    const std::string_view chunk(buf, n);
    const auto newline = chunk.find('\n');
    if (line->size() + chunk.size() > kMaxDrainLine) return false;
    line->append(chunk.substr(0, newline));
    if (newline != std::string_view::npos) return newline + 1 == chunk.size();
  }
  return false;
}

bool WriteStorageDrainLine(int fd, Clock::time_point deadline,
                           std::string_view line) {
  while (!line.empty() && WaitForSocket(fd, POLLOUT, deadline)) {
    const auto n =
        send(fd, line.data(), line.size(), MSG_DONTWAIT | MSG_NOSIGNAL);
    if (n < 0 && (errno == EINTR || errno == EAGAIN)) continue;
    if (n <= 0) return false;
    line.remove_prefix(n);
  }
  return line.empty();
}

StorageDrainResult StorageDrainRequests::Request::WaitUntil(
    Clock::time_point deadline) {
  std::unique_lock lock(mu_);
  cv_.wait_until(lock, deadline, [this] { return done_; });
  return result_;
}

std::pair<std::shared_ptr<StorageDrainRequests::Request>, bool>
StorageDrainRequests::Join(const Key& key) {
  std::lock_guard lock(mu_);
  const auto existing = pending_.find(key);
  if (existing != pending_.end()) return {existing->second, false};
  auto request = std::make_shared<Request>();
  pending_.emplace(key, request);
  return {std::move(request), true};
}

void StorageDrainRequests::Complete(const Key& key, StorageDrainResult result) {
  std::lock_guard lock(mu_);
  const auto it = pending_.find(key);
  const auto request = it->second;
  {
    std::lock_guard request_lock(request->mu_);
    request->result_ = std::move(result);
    request->done_ = true;
  }
  pending_.erase(it);
  request->cv_.notify_all();
}

StorageDrainStatus StorageHostDrainClient::DrainHost(
    const std::string& target_ip, int port, const std::string& hostnqn,
    uint64_t* target_gen, std::string* error) {
  const StorageDrainRequests::Key key{hostnqn, target_ip};
  auto [request, first] = requests_.Join(key);
  if (first)
    requests_.Complete(key, ExchangeStorageDrain(target_ip, port, hostnqn));
  auto result = request->WaitUntil(Clock::now() + kStorageDrainIoTimeout);
  *target_gen = result.target_gen;
  *error = std::move(result.error);
  return result.status;
}

const std::string* ComputeFencePeer(
    const std::map<uint32_t, std::string>& peers, uint32_t node_id,
    uint64_t boot_inc) {
  const auto peer = peers.find(node_id);
  return boot_inc && peer != peers.end() ? &peer->second : nullptr;
}

std::map<uint32_t, std::string> BuildProxyIpMap(
    const std::vector<uint32_t>& ids, const std::vector<std::string>& ips) {
  std::map<uint32_t, std::string> result;
  for (size_t i = 0; i < ids.size(); ++i) result.emplace(ids[i], ips[i]);
  return result;
}

std::vector<ProxyMember> ParseProxyMembers(
    const std::vector<std::string>& entries,
    const std::map<uint32_t, std::string>& proxy_ips) {
  std::map<uint32_t, ProxyMember> by_id;
  for (const auto& entry : entries) {
    ProxyMember member;
    if (!ParseProxyMemberName(entry, &member) ||
        !proxy_ips.count(member.node_id)) {
      continue;
    }
    const auto it = by_id.find(member.node_id);
    if (it == by_id.end() || member.entry_name < it->second.entry_name) {
      by_id.insert_or_assign(member.node_id, std::move(member));
    }
  }
  std::vector<ProxyMember> members;
  for (auto& entry : by_id) members.push_back(std::move(entry.second));
  return members;
}

std::vector<uint32_t> ComputePartitionRoutes(
    uint32_t partition_count,
    const std::vector<uint32_t>& ordered_compute_node_ids,
    const std::vector<ProxyMember>& live_members) {
  if (ordered_compute_node_ids.empty() || live_members.empty()) return {};
  std::set<uint32_t> live;
  for (const auto& member : live_members) live.insert(member.node_id);
  std::vector<uint32_t> routes;
  routes.reserve(partition_count);
  for (uint32_t p = 0; p < partition_count; ++p) {
    const auto preferred =
        ordered_compute_node_ids[p % ordered_compute_node_ids.size()];
    if (live.count(preferred)) {
      routes.push_back(preferred);
      continue;
    }
    uint32_t best = *live.begin();
    uint64_t score = RendezvousScore(best, p);
    for (uint32_t id : live) {
      const uint64_t candidate = RendezvousScore(id, p);
      if (candidate > score || (candidate == score && id < best)) {
        best = id;
        score = candidate;
      }
    }
    routes.push_back(best);
  }
  return routes;
}

}  // namespace spdk_env
