#include "db/compaction_authority.h"
#include "db/filename.h"
#include "db/version_block_gc.h"
#include "distributed_env_util/blobfs_layout.h"
#include "distributed_env_util/blobfs_proxy_routing.h"
#include "distributed_env_util/const_value.h"
#include "distributed_env_util/large_binary_file_manager.h"
#include "mytest/my_config.h"
#include "util/coding.h"

#include <arpa/inet.h>
#include <grpcpp/grpcpp.h>
#include <algorithm>
#include <charconv>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <map>
#include <set>
#include <sstream>
#include <stdexcept>

namespace {
using namespace spdk_env;
using namespace std::chrono_literals;
using std::string;
using std::to_string;
using Clock = std::chrono::steady_clock;
namespace fs = std::filesystem;

void Require(bool ok, const string& detail) {
  if (!ok) throw std::runtime_error(detail);
}

uint64_t Number(std::string_view text) {
  uint64_t n = 0;
  auto end = text.data() + text.size();
  auto result = std::from_chars(text.data(), end, n);
  Require(result.ec == std::errc{} && result.ptr == end,
          "invalid number " + string(text));
  return n;
}

struct Reader {
  ZookeeperClient zk;

  explicit Reader(const string& host) : zk(host, 5000) {
    auto until = Clock::now() + 5s;
    while (zk.SessionState() != ZkSessionState::kConnected) {
      Require(Clock::now() < until, "ZooKeeper connection timeout");
      std::this_thread::sleep_for(20ms);
    }
  }

  string Read(const string& path) {
    string value;
    auto s = zk.GetNodeDataSync(path, &value);
    Require(s.ok(), path + " " + s.ToString());
    return value;
  }

  bool ReadOptional(const string& path, string* value) {
    auto s = zk.GetNodeDataSync(path, value);
    if (s.IsNotFound()) return false;
    Require(s.ok(), path + " " + s.ToString());
    return true;
  }

  std::vector<string> List(const string& path, bool optional = false) {
    std::vector<string> names;
    auto s = zk.GetChildrenOfNodeSync(path, names);
    Require(s.ok() || (optional && s.IsNotFound()), path + " " + s.ToString());
    return names;
  }
};

string Network(const string& host) {
  auto colon = host.find(':');
  Require(colon != string::npos, "expected private IPv4:port");
  auto ip = host.substr(0, colon);
  in_addr addr{};
  Require(inet_pton(AF_INET, ip.c_str(), &addr) == 1,
          "expected private IPv4:port");
  auto n = ntohl(addr.s_addr);
  Require((n >> 24) == 10 || (n >> 20) == 0xac1 || (n >> 16) == 0xc0a8,
          "expected experiment network");
  auto port = Number(host.substr(colon + 1));
  Require(port && port <= 65535, "invalid port");
  return ip.substr(0, ip.rfind('.') + 1);
}

string ZkNetwork(const string& hosts) {
  Require(!hosts.empty(), "expected private IPv4:port");
  string prefix;
  size_t pos = 0;
  while (true) {
    auto comma = hosts.find(',', pos);
    auto item = hosts.substr(pos, comma == string::npos ? comma : comma - pos);
    auto item_prefix = Network(item);
    if (prefix.empty()) {
      prefix = std::move(item_prefix);
    } else {
      Require(item_prefix == prefix,
              "mismatched ZooKeeper experiment networks");
    }
    if (comma == string::npos) break;
    pos = comma + 1;
  }
  return prefix;
}

void Quiesced(Reader& r, const string& host) {
  Require(r.List(kElsmMembersZkNode, true).empty(),
          "active /a/elsm/cluster/members");
  std::unique_ptr<zhandle_t, decltype(&zookeeper_close)> handle(
      zookeeper_init(
          host.c_str(), [](zhandle_t*, int, int, const char*, void*) {}, 5000,
          nullptr, nullptr, 0),
      zookeeper_close);
  Require(handle != nullptr, "ZooKeeper init");
  String_vector names{};
  int rc =
      zoo_get_children(handle.get(), kElsmMembersZkNode.c_str(), 0, &names);
  if (rc == ZNONODE) return;
  Require(rc == ZOK, zerror(rc));
  int count = names.count;
  deallocate_String_vector(&names);
  Require(!count, "active /elsm/cluster/members");
}

std::pair<string, uint64_t> Active(Reader& r, const string& prefix) {
  auto owner = r.Read(kBlobfsProxyBlockAllocOwnerZkNode);
  auto epoch = r.Read(kBlobfsProxyBlockAllocEpochZkNode);
  auto n = Number(epoch.substr(0, epoch.find('\n')));
  Require(n && epoch == to_string(n) + "\n" + owner &&
              r.Read(kBlobfsProxyBlockAllocReadyZkNode) ==
                  to_string(n) + "|" + owner,
          "allocator owner/epoch/ready mismatch");
  bool found = false;
  for (const auto& name : r.List(kBlobfsProxyMembersZkNode)) {
    ProxyMember member;
    Require(ParseProxyMemberName(name, &member) && member.node_id < 254, name);
    found |= owner == prefix + to_string(member.node_id + 1) + ":" +
                          to_string(my_config::kCompiledBlobfsProxyPort);
  }
  Require(found, "inactive allocator " + owner);
  return {owner, n};
}

using Partitions = std::set<uint32_t>;

Partitions ParsePartitions(const string& csv, uint32_t limit = UINT32_MAX) {
  Partitions parts;
  std::istringstream in(csv);
  Require(!csv.empty() && csv.back() != ',', "missing partition");
  for (string word; std::getline(in, word, ',');) {
    auto p = Number(word);
    Require(p < limit && parts.insert(p).second, "invalid partition " + word);
  }
  return parts;
}

void Logs(const string& dir, const Partitions& parts, uint32_t slots) {
  std::vector<fs::path> paths;
  for (const auto& file : fs::recursive_directory_iterator(dir)) {
    auto p = file.path();
    if (file.is_regular_file() &&
        p.filename().string().starts_with("metadata_daemon") &&
        (p.extension() == ".txt" || p.extension() == ".log"))
      paths.push_back(p);
  }
  std::sort(paths.begin(), paths.end(), [](const auto& a, const auto& b) {
    return fs::last_write_time(a) < fs::last_write_time(b);
  });
  std::map<uint32_t, bool> valid;
  for (const auto& path : paths) {
    std::ifstream input(path);
    std::set<string> audits;
    for (string line; std::getline(input, line);) {
      Require(line.find("AbortProxy") == string::npos &&
                  line.find("blobfs_proxy: ") == string::npos,
              path.string() + " " + line);
      if (line.starts_with("blobfs_audit_ok ")) audits.insert(line);
      auto pos = line.find("blobfs_reconcile ");
      if (pos == string::npos) continue;
      std::istringstream in(line.substr(pos));
      std::map<string, string> fields;
      for (string word; in >> word;) {
        auto eq = word.find('=');
        if (eq == string::npos) continue;
        string value = word.substr(eq + 1);
        if (value.empty()) in >> value;
        fields[word.substr(0, eq)] = value;
      }
      auto p = Number(fields["partition"]);
      Require(p < UINT32_MAX, "invalid partition in " + line);
      if (!parts.contains(p)) continue;
      valid[p] = fields["quiesced_gc"] == "1" &&
                 fields["orphan_gc_paused"] == "0" &&
                 fields["undecodable"] == "0";
      for (uint32_t slot = 0; slot < slots; ++slot)
        valid[p] &= audits.erase("blobfs_audit_ok " +
                                 BlobfsPartitionRootZkPath(slot, p)) == 1;
    }
    Require(input.eof(), path.string());
  }
  for (auto i : parts)
    Require(valid[i],
            "missing or failed reconciliation partition=" + to_string(i));
}

void Files(Reader& r, const BlobfsLayout& layout, const Partitions& selected,
           const string& output) {
  std::map<string, string> rows;
  auto members = r.List(kBlobfsProxyMembersZkNode);
  auto parts = layout.partition_count;
  for (uint32_t p = 0; p < parts; ++p) {
    if (!selected.contains(p)) continue;
    auto owner = r.Read(kBlobfsProxyOwnersZkNode + "/" + to_string(p));
    Require(std::find(members.begin(), members.end(), owner) != members.end(),
            "missing member " + owner);
  }
  size_t files = 0, large = 0;
  for (size_t slot = 0; slot < layout.pools.size(); ++slot) {
    string marker;
    uint64_t generation = 0;
    if (r.ReadOptional(SlotReplaceZkPath(slot), &marker)) {
      SlotReplaceRecord record;
      Require(ParseSlotReplaceRecord(marker, &record) && record.slot == slot &&
                  record.state == "ready",
              "invalid slot replacement " + to_string(slot));
      generation = record.generation;
    }
    const auto current = r.Read("/elsm/current/" + to_string(slot) + "/" +
                                to_string(generation));
    uint64_t number;
    leveldb::FileType kind;
    Require(leveldb::ParseFileName(current, &number, &kind) &&
                kind == leveldb::kDescriptorFile && number &&
                current == leveldb::DescriptorFileNameEasy("", number),
            "invalid CURRENT for slot " + to_string(slot));
    const auto manifest = r.Read(BlobfsFileZkPath(slot, current, parts));
    BlobfsDistributedFileMeta descriptor;
    Require(descriptor.DecodeFrom(manifest.data(), manifest.size()) &&
                descriptor.GetCurrentUsedSize() > 0,
            "invalid CURRENT target " + current);
    std::set<string> objects;
    std::map<string, std::set<uint64_t>> occupied;
    std::map<string, std::map<uint64_t, uint32_t>> pools;
    const auto& devices = layout.pools[slot].members;
    auto walk = [&](const string& root, bool big, uint32_t expected) {
      auto names = r.List(root);
      std::map<string, size_t> counts;
      std::vector<LargeBinaryPath> parsed;
      if (big) {
        parsed.reserve(names.size());
        for (const auto& name : names) {
          auto entry = ParseLargeBinaryPath(root + "/" + name);
          Require(entry.has_value(), name);
          ++counts[entry->bdev];
          parsed.push_back(std::move(*entry));
        }
        for (const auto& d : devices)
          Require(counts[d.bdev] && counts[d.bdev] % parts == 0,
                  "incomplete pool " + d.bdev);
      }
      for (size_t i = 0; i < names.size(); ++i) {
        const auto& name = names[i];
        if (big) {
          const auto count = counts.at(parsed[i].bdev) / parts;
          Require(count && parsed[i].index / count < parts, name);
          expected = parsed[i].index / count;
          if (!selected.contains(expected)) continue;
        }
        auto path = root + "/" + name;
        auto bytes = r.Read(path);
        BlobfsDistributedFileMeta meta;
        Require(meta.DecodeFrom(bytes.data(), bytes.size()),
                "undecodable " + path);
        auto& storage = meta.GetStorageNodeName();
        auto device =
            std::find_if(devices.begin(), devices.end(),
                         [&](const auto& d) { return d.bdev == storage; });
        Require(device != devices.end() &&
                    meta.GetCurrentUsedSize() <= meta.GetFileSize() &&
                    (meta.GetFileSize() - 1) / layout.cluster_bytes <
                        meta.GetClusterList().size(),
                "invalid mapping " + path);
        uint32_t part = parts;
        for (auto lba : meta.GetClusterList()) {
          uint32_t index;
          Require(
              occupied[storage].insert(lba).second &&
                  BlobfsPartitionFromParentLba(*device, parts, lba, &index) &&
                  (part == parts || part == index),
              "invalid LBA " + path);
          part = index;
        }
        const auto id =
            big ? kLargeBinaryFileName + to_string(parsed[i].index) : name;
        if (big) {
          Require(parsed[i].bdev == storage && name == storage + id, path);
          pools[storage][parsed[i].index] = part;
          ++large;
        } else {
          Require(!id.empty() && part == expected &&
                      InitialPartitionForFile(name, parts) == part &&
                      id.find('/') == string::npos && objects.insert(id).second,
                  "invalid or duplicate file " + path);
          ++files;
        }
        Require(part == expected &&
                    path.find_first_of("\t\r\n") == string::npos &&
                    (storage + id).find_first_of("\t\r\n/") == string::npos,
                "invalid placement " + path);
        std::ostringstream row;
        row << storage << '\t' << id << '\t' << meta.GetFileSize() << '\t'
            << meta.GetCurrentUsedSize() << '\t';
        const auto& clusters = meta.GetClusterList();
        for (size_t i = 0; i < clusters.size(); ++i)
          row << (i ? "," : "") << clusters[i];
        Require(rows.emplace(kZkRootNode + path, row.str()).second,
                "duplicate " + path);
      }
    };
    for (uint32_t p = 0; p < parts; ++p)
      if (selected.contains(p))
        walk(BlobfsPartitionRootZkPath(slot, p), false, p);
    walk(kLargeBinaryFilesZkNode + to_string(slot), true, parts);
    for (const auto& d : devices) {
      auto& entries = pools[d.bdev];
      auto n = selected.size();
      auto count = entries.size() / n;
      Require(count && entries.size() % n == 0, "incomplete pool " + d.bdev);
      for (const auto& [i, p] : entries)
        Require(i / count == p && selected.contains(p),
                "misplaced " + d.bdev + "L" + to_string(i));
    }
  }
  std::ofstream out(output);
  for (const auto& [path, row] : rows) out << path << '\t' << row << '\n';
  out.close();
  Require(out.good(), "cannot write " + output);
  std::cout << "FILES slots=" << layout.pools.size() << " partitions=" << parts
            << " files=" << files << " large=" << large << '\n';
}

auto ReadMetadata(const string& file, const Partitions& parts, uint32_t slots) {
  std::ifstream input(file);
  std::map<string, string> rows;
  std::map<string, std::set<uint64_t>> occupied;
  std::set<std::pair<uint64_t, string>> files;
  for (string line; std::getline(input, line);) {
    std::istringstream in(line);
    string path, storage, id, size, used, clusters;
    Require(std::getline(in, path, '\t') && std::getline(in, storage, '\t') &&
                std::getline(in, id, '\t') && std::getline(in, size, '\t') &&
                std::getline(in, used, '\t') && std::getline(in, clusters) &&
                !input.eof() && (rows.empty() || rows.rbegin()->first < path),
            "invalid or unsorted row in " + file + " " + path);
    if (path.starts_with(kZkRootNode + kLargeBinaryFilesZkNode)) {
      const auto parsed = ParseLargeBinaryPath(
          std::string_view(path).substr(kZkRootNode.size()));
      Require(parsed && parsed->slot < slots && parsed->bdev == storage &&
                  path == kZkRootNode + kLargeBinaryFilesZkNode +
                              to_string(parsed->slot) + "/" + storage + id &&
                  id == kLargeBinaryFileName + to_string(parsed->index),
              path);
    } else {
      const auto root = kZkRootNode + kBlobfsFilesZkNode;
      const auto slash = path.find('/', root.size());
      Require(path.starts_with(root) && slash != string::npos &&
                  Number(path.substr(root.size(), slash - root.size())) < slots,
              path);
      auto name = path.substr(slash + 1);
      auto end = name.find('/');
      Require(
          name.starts_with("p") && end != string::npos &&
              end + 1 < name.size() &&
              name.find('/', end + 1) == string::npos &&
              id == name.substr(end + 1) &&
              files
                  .emplace(
                      Number(path.substr(root.size(), slash - root.size())), id)
                  .second,
          path);
      auto part = Number(name.substr(1, end - 1));
      Require(part < UINT32_MAX && parts.contains(part),
              "unexpected partition " + path);
    }
    auto bytes = Number(size);
    Require(bytes && Number(used) <= bytes && !storage.empty() &&
                (storage + id).find_first_of(" /\r\n") == string::npos &&
                !clusters.empty() && clusters.back() != ',',
            "invalid mapping " + path);
    std::istringstream lbas(clusters);
    size_t count = 0;
    for (string lba; std::getline(lbas, lba, ','); ++count)
      Require(occupied[storage].insert(Number(lba)).second,
              "duplicate LBA " + path);
    Require((bytes - 1) / kBlobfsLayoutClusterBytes < count,
            "missing clusters " + path);
    rows.emplace(path, std::move(line));
  }
  Require(input.eof() && !input.bad(), "cannot read " + file);
  return rows;
}

void VerifyMetadata(const string& before, const string& after,
                    const string& expect, const string& target,
                    const Partitions& parts, uint32_t slots,
                    const string& logs) {
  auto left = ReadMetadata(before, parts, slots);
  auto right = ReadMetadata(after, parts, slots);
  if (expect == "added" || expect == "removed") {
    auto& larger = expect == "added" ? right : left;
    Require(target.starts_with(kZkRootNode + kBlobfsFilesZkNode) &&
                larger.erase(target) == 1,
            "missing target " + target);
  } else {
    Require(expect == "equal" && target.empty() && !left.empty(),
            "invalid equality check");
  }
  auto diff =
      std::mismatch(left.begin(), left.end(), right.begin(), right.end());
  if (diff.first != left.end() || diff.second != right.end())
    throw std::runtime_error(
        "unexpected metadata difference at " +
        (diff.first != left.end() ? diff.first->first : diff.second->first));
  Logs(logs, parts, slots);
  std::cout << "METADATA status=PASS expect=" << expect
            << " unchanged=" << left.size() << '\n';
}

void FileOp(const string& proxy, const string& op, uint64_t slot, uint64_t part,
            uint32_t parts, string name, const string& prefix, uint64_t bytes,
            bool allow_error) {
  Network(proxy);
  Require((op == "create" || op == "delete") && part < parts && slot < 64 &&
              bytes && bytes <= INT64_MAX && (name.empty() || prefix.empty()),
          "invalid file-op");
  if (name.empty()) {
    for (uint32_t i = 0; i < 1000000; ++i) {
      name = (prefix.empty() ? "t1" : prefix) + "_" + to_string(i) + ".sst";
      if (InitialPartitionForFile(name, parts) == part) break;
    }
  }
  Require(name.find_first_of("/ \t\r\n") == string::npos && name != "." &&
              name != ".." && InitialPartitionForFile(name, parts) == part,
          "invalid name or partition " + name);
  grpc::ChannelArguments args;
  args.SetInt(GRPC_ARG_ENABLE_RETRIES, 0);
  auto stub = XzxzServiceTest::NewStub(grpc::CreateCustomChannel(
      proxy, grpc::InsecureChannelCredentials(), args));
  grpc::ClientContext context;
  context.set_deadline(std::chrono::system_clock::now() + 30s);
  grpc::Status rpc;
  string status;
  if (op == "create") {
    CreateFilePbArg request;
    request.set_which_copy(slot);
    request.set_file_name(name);
    request.set_file_size_bytes(bytes);
    request.set_defer_zk(false);
    CreateFilePbReply reply;
    rpc = stub->CreateFilePb(&context, request, &reply);
    status = reply.status();
  } else {
    DeleteFilePbArg request;
    request.set_which_copy(slot);
    request.set_file_name(name);
    request.set_defer_zk(false);
    DeleteFilePbReply reply;
    rpc = stub->DeleteFilePb(&context, request, &reply);
    status = reply.status();
  }
  std::cout << "FILE_OP op=" << op << " name=" << name
            << " zk_path=" << kZkRootNode << BlobfsFileZkPath(slot, name, parts)
            << " rpc_ok=" << rpc.ok() << " status="
            << (rpc.ok() ? (status.empty() ? "OK" : status)
                         : rpc.error_message())
            << '\n';
  Require(rpc.ok() ? status.empty() : allow_error, "file RPC failed");
}

auto GcSlots(Reader& r, uint64_t db) {
  const string root = "/elsm_version_gc/";
  const auto base = root + "db_" + to_string(db);
  std::map<uint64_t, std::pair<uint64_t, string>> latest_slot_pool;
  for (auto& pool : r.List(base)) {
    Require(pool.starts_with("pool_"), pool);
    auto inc = Number(pool.substr(5));
    for (auto& slot : r.List(base + "/" + pool)) {
      Require(slot.starts_with("slot_"), slot);
      auto id = Number(slot.substr(5));
      auto path = base + "/" + pool + "/" + slot;
      auto it = latest_slot_pool.find(id);
      if (it == latest_slot_pool.end() || inc > it->second.first) {
        latest_slot_pool[id] = {inc, path};
      }
    }
  }
  return latest_slot_pool;
}

leveldb::GcSlotState GcState(Reader& r, const string& path) {
  using leveldb::DecodeFixed64;
  const auto data = r.Read(path + "/gc_state");
  Require(data.size() == 40, path);
  leveldb::GcSlotState state{
      DecodeFixed64(data.data()), DecodeFixed64(data.data() + 8),
      DecodeFixed64(data.data() + 16), DecodeFixed64(data.data() + 24),
      DecodeFixed64(data.data() + 32)};
  Require(state.applied_vt_seq <= state.admission_floor_vt_seq &&
              state.admission_floor_vt_seq <= state.scan_cursor_vt_seq &&
              state.scan_cursor_vt_seq <= state.alloc_hi_seq,
          "invalid GC state " + path);
  return state;
}

void DumpVt(Reader& r) {
  using leveldb::DecodeFixed64;
  auto db = Number(r.Read("/elsm_version_gc/db_incarnation"));
  const auto slots = GcSlots(r, db);
  Require(!slots.empty(), "missing GC slots");
  for (const auto& kv : slots) {
    const auto id = kv.first;
    const auto inc = kv.second.first;
    const auto& path = kv.second.second;
    Require(db && inc, path);
    const auto [version, scan, floor, applied, hi] = GcState(r, path);
    std::cout << "VT_SLOT db_inc=" << db << " pool_inc=" << inc
              << " slot=" << id << " scan_cursor=" << scan
              << " admission_floor=" << floor << " applied=" << applied
              << " alloc_hi=" << hi << '\n';
    auto dump_holds = [&](const string& dir, const char* label) {
      auto names = r.List(dir);
      std::sort(names.begin(), names.end());
      uint64_t count = 0;
      for (const auto& name : names) {
        string bytes;
        if (!r.ReadOptional(dir + "/" + name, &bytes)) continue;
        Require(bytes.size() == 8, name);
        std::cout << label << " slot=" << id << " name=" << name
                  << " floor=" << DecodeFixed64(bytes.data()) << '\n';
        ++count;
      }
      return count;
    };
    const auto holders = dump_holds(path + "/holders", "VT_HOLDER");
    const auto op_holds = dump_holds(path + "/op_holds", "VT_OP_HOLD");
    std::multimap<uint64_t, std::pair<uint8_t, uint64_t>> vts;
    for (const auto& vt : r.List(path + "/vts")) {
      string bytes;
      if (!r.ReadOptional(path + "/vts/" + vt, &bytes)) continue;
      Require(bytes.size() > 29 && uint8_t(bytes[28]) <= 2 &&
                  vt.starts_with("vt_") &&
                  DecodeFixed64(bytes.data()) == Number(vt.substr(3)),
              "invalid VT " + vt);
      vts.emplace(
          DecodeFixed64(bytes.data()),
          std::make_pair(uint8_t(bytes[28]), DecodeFixed64(bytes.data() + 20)));
    }
    constexpr const char* states[] = {"pending", "committed", "aborted"};
    for (const auto& [seq, record] : vts) {
      std::cout << "VT_ENTRY slot=" << id << " seq=" << seq
                << " state=" << states[record.first]
                << " blocks=" << record.second << '\n';
    }
    std::cout << "VT_SUMMARY slot=" << id << " holders=" << holders
              << " op_holds=" << op_holds << " vts=" << vts.size() << '\n';
  }
}

bool Sample(Reader& r, std::set<string>& slots) {
  using leveldb::DecodeFixed64;
  auto db = Number(r.Read("/elsm_version_gc/db_incarnation"));
  bool done = true;
  for (const auto& [id, entry] : GcSlots(r, db)) {
    const auto inc = entry.first;
    const auto& path = entry.second;
    slots.insert(path);
    Require(db && inc, path);
    const auto [version, scan, floor, applied, hi] = GcState(r, path);
    done &= scan == hi && applied == floor;
    auto holders = r.List(path + "/holders");
    uint64_t low = UINT64_MAX, pending = 0, live_holders = 0;
    for (auto& holder : holders) {
      string bytes;
      if (!r.ReadOptional(path + "/holders/" + holder, &bytes)) continue;
      Require(bytes.size() == 8, holder);
      low = std::min(low, DecodeFixed64(bytes.data()));
      ++live_holders;
    }
    for (auto& vt : r.List(path + "/vts")) {
      string bytes;
      if (!r.ReadOptional(path + "/vts/" + vt, &bytes)) continue;
      Require(bytes.size() > 29 && uint8_t(bytes[28]) <= 2 &&
                  vt.starts_with("vt_") &&
                  DecodeFixed64(bytes.data()) == Number(vt.substr(3)),
              "invalid VT " + vt);
      pending += bytes[28] == 0;
    }
    std::cout << "GC_SLOT db_inc=" << db << " pool_inc=" << inc
              << " slot=" << id << " scan_cursor=" << scan << " alloc_hi=" << hi
              << " applied=" << applied << " admission_floor=" << floor
              << " holders=" << live_holders
              << " min_holder=" << (live_holders == 0 ? 0 : low)
              << " pending_vts=" << pending << '\n';
  }
  Require(!slots.empty(), "missing GC slots");
  std::cout.flush();
  return done;
}

void Run(int argc, char** argv) {
  string cmd = argv[1];
  std::map<string, string> options;
  for (int i = 2; i < argc; ++i) {
    string key = argv[i];
    bool flag = key == "--wait-converged" || key == "--allow-rpc-error";
    Require((flag || i + 1 < argc) && !options.contains(key), key);
    options[key] = flag ? "1" : argv[++i];
  }
  auto take = [&](string key, string fallback = "") {
    auto entry = options.extract(key);
    return entry.empty() ? fallback : entry.mapped();
  };
  auto positive = [&](string key, string fallback) {
    auto n = Number(take(key, fallback));
    Require(n > 0 && n <= INT_MAX, key);
    return n;
  };
  if (cmd == "file-op") {
    auto proxy = take("--proxy"), op = take("--op");
    auto slot = Number(take("--slot")), part = Number(take("--partition"));
    auto parts = positive("--partitions", "");
    auto name = take("--name"), prefix = take("--name-prefix");
    auto bytes = Number(take("--size-bytes", "1048576"));
    bool allow = !take("--allow-rpc-error").empty();
    Require(options.empty(), "unknown file-op option");
    return FileOp(proxy, op, slot, part, parts, name, prefix, bytes, allow);
  }
  if (cmd == "metadata-verify") {
    auto before = take("--before"), after = take("--after"),
         expect = take("--expect");
    auto target = take("--target"), logs = take("--proxy-logs");
    auto parts = ParsePartitions(take("--only-partitions"));
    auto slots = positive("--copy-cnt", "");
    Require(slots <= 64 && options.empty() && !logs.empty(),
            "metadata-verify options");
    return VerifyMetadata(before, after, expect, target, parts, slots, logs);
  }
  auto host = take("--zk");
  auto prefix = ZkNetwork(host);
  if (cmd == "dump-vt") {
    Require(options.empty(), "unknown dump-vt option");
    Reader r(host);
    DumpVt(r);
    return;
  }
  if (cmd == "topology") {
    auto slots = positive("--copy-cnt", "3");
    Require(options.empty(), "unknown topology option");
    Reader r(host);
    leveldb::MainAuthorityRecord authority;
    int32_t version;
    auto status = r.zk.ReadMainAuthority(&authority, &version);
    Require(status.ok(), status.ToString());
    std::cout << "PRIMARY_SLOT=" << authority.current_primary_slot
              << " AUTHORITY_EPOCH=" << authority.authority_epoch
              << " REPLICA_CONFIG_EPOCH=" << authority.replica_config_epoch
              << '\n';
    for (auto [slot, node] : authority.replica_slot_owners)
      std::cout << "REPLICA_OWNER slot=" << slot << " node=" << node << '\n';
    for (uint64_t slot = 0; slot < slots; ++slot) {
      string data;
      status = r.zk.GetNodeDataSync(SlotReplaceZkPath(slot), &data);
      if (status.IsNotFound()) continue;
      SlotReplaceRecord record;
      Require(status.ok() && ParseSlotReplaceRecord(data, &record) &&
                  record.slot == slot,
              "invalid slot replacement " + to_string(slot) + " " +
                  status.ToString());
      std::cout << "SLOT_REPLACE slot=" << slot << " gen=" << record.generation
                << " members=";
      string separator;
      for (const auto& member : record.members) {
        std::cout << separator << member.bdev_name << ":" << member.new_ip;
        separator = ",";
      }
      std::cout << '\n';
    }
    return;
  }
  if (cmd == "gc") {
    bool wait = !take("--wait-converged").empty();
    auto timeout = std::chrono::seconds(positive("--timeout-sec", "60"));
    auto poll = std::chrono::milliseconds(positive("--poll-ms", "500"));
    auto required = positive("--stable-samples", "3");
    Require(options.empty(), "unknown gc option");
    Reader r(host);
    auto until = Clock::now() + timeout;
    uint64_t stable = 0;
    std::set<string> previous;
    do {
      std::set<string> slots;
      bool done = Sample(r, slots);
      if (!wait) return;
      if (slots != previous || !done) stable = 0;
      previous = std::move(slots);
      Require(Clock::now() < until, "GC timeout");
      if (done && ++stable >= required) return;
      std::this_thread::sleep_until(std::min(until, Clock::now() + poll));
    } while (Clock::now() < until);
    throw std::runtime_error("GC timeout");
  }
  Require(cmd == "metadata-snapshot", "unknown command");
  Reader r(host);
  BlobfsLayout layout;
  string error;
  bool ok =
      DecodeBlobfsLayoutV2(r.Read(kBlobfsProxyLayoutZkNode), &layout, &error);
  Require(ok && layout.partition_count && !layout.pools.empty(),
          "layout " + error);
  Require(positive("--copy-cnt", to_string(layout.pools.size())) ==
              layout.pools.size(),
          "slot count");
  auto active = Active(r, prefix);
  auto selected =
      ParsePartitions(take("--only-partitions"), layout.partition_count);
  auto out = take("--out");
  Require(positive("--partitions", "") == layout.partition_count &&
              !out.empty() && options.empty(),
          "metadata-snapshot options");
  Quiesced(r, host);
  Files(r, layout, selected, out);
  Quiesced(r, host);
  Require(Active(r, prefix) == active, "allocator changed");
}
}  // namespace

int main(int argc, char** argv) {
  if (argc < 2 || string(argv[argc - 1]) == "--help") {
    std::cout
        << "elsm_inspect topology --zk IP:PORT[,...] [--copy-cnt N]\n"
           "elsm_inspect metadata-snapshot --zk IP:PORT[,...] --copy-cnt N "
           "--partitions P --only-partitions CSV --out PATH\n"
           "elsm_inspect metadata-verify --before PATH --after PATH --expect "
           "equal|added|removed [--target ZK_PATH] --only-partitions CSV "
           "--copy-cnt N --proxy-logs DIR\n"
           "elsm_inspect file-op --op create|delete --proxy IP:PORT --slot S "
           "--partition P --partitions N [--name NAME | --name-prefix PREFIX] "
           "[--size-bytes BYTES] [--allow-rpc-error]\n"
           "elsm_inspect gc --zk IP:PORT[,...] [--wait-converged] "
           "[--timeout-sec S] [--poll-ms M] [--stable-samples K]\n"
           "elsm_inspect dump-vt --zk IP:PORT[,...]\n";
    return argc < 2 ? 2 : 0;
  }
  try {
    Run(argc, argv);
    return 0;
  } catch (const std::exception& e) {
    std::cerr << "FAIL " << e.what() << '\n';
    return 1;
  }
}
