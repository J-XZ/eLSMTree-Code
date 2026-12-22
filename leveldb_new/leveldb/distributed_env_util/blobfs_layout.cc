#include "distributed_env_util/blobfs_layout.h"
#include "distributed_env_util/const_value.h"

#include <cctype>
#include <cstdint>
#include <limits>
#include <set>
#include <string>
#include <utility>
#include <vector>

namespace spdk_env {
namespace {

constexpr size_t kMaxBlobfsLayoutPools = 64;
constexpr size_t kMaxBlobfsLayoutMembersPerPool = 256;
constexpr size_t kMaxBlobfsLayoutMembers = 1024;
constexpr size_t kMaxBlobfsLayoutBdevName = 128;

void SetError(std::string* error, const std::string& message) {
  if (error != nullptr) {
    *error = message;
  }
}

bool ValidBdevName(const std::string& name) {
  if (name.empty() || name.size() > kMaxBlobfsLayoutBdevName) {
    return false;
  }
  for (const char c : name) {
    const unsigned char u = static_cast<unsigned char>(c);
    if (std::isalnum(u) == 0 && c != '_' && c != '-' && c != '.' && c != ':') {
      return false;
    }
  }
  return true;
}

bool ParseU64(std::string_view text, uint64_t* out) {
  if (text.empty()) {
    return false;
  }
  if (text.size() > 1 && text[0] == '0') {
    return false;
  }
  uint64_t value = 0;
  for (const char c : text) {
    if (c < '0' || c > '9') {
      return false;
    }
    const uint64_t digit = static_cast<uint64_t>(c - '0');
    if (value > (std::numeric_limits<uint64_t>::max() - digit) / 10) {
      return false;
    }
    value = value * 10 + digit;
  }
  *out = value;
  return true;
}

bool ParseU32(const std::string& text, uint32_t* out) {
  uint64_t value = 0;
  if (!ParseU64(text, &value) || value > std::numeric_limits<uint32_t>::max()) {
    return false;
  }
  *out = static_cast<uint32_t>(value);
  return true;
}

bool ParseNamed(const std::string& token, const char* key, std::string* value) {
  const std::string prefix = std::string(key) + "=";
  if (token.compare(0, prefix.size(), prefix) != 0 ||
      token.size() == prefix.size()) {
    return false;
  }
  *value = token.substr(prefix.size());
  return true;
}

bool ParseNamedU64(const std::string& token, const char* key, uint64_t* value) {
  std::string text;
  return ParseNamed(token, key, &text) && ParseU64(text, value);
}

bool ParseNamedU32(const std::string& token, const char* key, uint32_t* value) {
  std::string text;
  return ParseNamed(token, key, &text) && ParseU32(text, value);
}

std::vector<std::string> SplitSpaces(const std::string& line) {
  std::vector<std::string> tokens;
  size_t begin = 0;
  while (begin < line.size()) {
    while (begin < line.size() && line[begin] == ' ') {
      ++begin;
    }
    size_t end = begin;
    while (end < line.size() && line[end] != ' ') {
      ++end;
    }
    if (end != begin) {
      tokens.push_back(line.substr(begin, end - begin));
    }
    begin = end;
  }
  return tokens;
}

bool ComputeMember(const BlobfsParentGeometry& geometry,
                   uint32_t partition_count, BlobfsLayoutMember* member,
                   std::string* error) {
  const char* message = nullptr;
  uint64_t part_blocks = 0;
  uint64_t tail_blocks = 0;

  if (elsmtree_blobfs_member_geometry(geometry.block_len, geometry.block_count,
                                      partition_count, &part_blocks,
                                      &tail_blocks, &message) != 0) {
    SetError(error, message);
    return false;
  }

  member->block_len = geometry.block_len;
  member->block_count = geometry.block_count;
  member->part_blocks = part_blocks;
  member->tail_blocks = tail_blocks;
  return true;
}

const BlobfsLayoutMember* FindMember(const BlobfsLayout& layout,
                                     const std::string& bdev) {
  for (const auto& pool : layout.pools) {
    for (const auto& member : pool.members) {
      if (member.bdev == bdev) {
        return &member;
      }
    }
  }
  return nullptr;
}

bool ValidateMember(const BlobfsLayoutMember& member, uint32_t partition_count,
                    std::string* error) {
  if (!ValidBdevName(member.bdev)) {
    SetError(error, "invalid bdev name");
    return false;
  }
  if (member.block_len == 0) {
    SetError(error, "block_len must be positive for " + member.bdev);
    return false;
  }
  if (kBlobfsLayoutClusterBytes % member.block_len != 0) {
    SetError(error,
             "cluster size is not a multiple of block_len for " + member.bdev);
    return false;
  }
  if (member.block_count == 0) {
    SetError(error, "block_count must be positive for " + member.bdev);
    return false;
  }
  if (member.block_count >
      std::numeric_limits<uint64_t>::max() / member.block_len) {
    SetError(error, "block_count * block_len overflows for " + member.bdev);
    return false;
  }
  if (member.part_blocks == 0) {
    SetError(error, "part_blocks must be positive for " + member.bdev);
    return false;
  }
  if (member.part_blocks > member.block_count / partition_count) {
    SetError(error, "partition exceeds parent block count for " + member.bdev);
    return false;
  }
  if (member.part_blocks >
      std::numeric_limits<uint64_t>::max() / member.block_len) {
    SetError(error, "part_blocks * block_len overflows for " + member.bdev);
    return false;
  }
  const uint64_t part_bytes = member.part_blocks * member.block_len;
  if (part_bytes < kBlobfsLayoutClusterBytes ||
      part_bytes % kBlobfsLayoutClusterBytes != 0) {
    SetError(error, "partition is not cluster aligned for " + member.bdev);
    return false;
  }
  const uint64_t expected_tail =
      member.block_count -
      static_cast<uint64_t>(partition_count) * member.part_blocks;
  if (member.tail_blocks != expected_tail) {
    SetError(error, "tail_blocks mismatch for " + member.bdev);
    return false;
  }
  if (member.tail_blocks >
      std::numeric_limits<uint64_t>::max() / member.block_len) {
    SetError(error, "tail_blocks * block_len overflows for " + member.bdev);
    return false;
  }
  const uint64_t partition_bytes =
      static_cast<uint64_t>(partition_count) * kBlobfsLayoutClusterBytes;
  if (member.tail_blocks * member.block_len >= partition_bytes) {
    SetError(error,
             "tail exceeds one aligned partition span for " + member.bdev);
    return false;
  }
  return true;
}

bool ValidateBlobfsLayoutV2(const BlobfsLayout& layout, std::string* error);

}  // namespace

std::optional<LargeBinaryPath> ParseLargeBinaryPath(std::string_view path) {
  if (!path.starts_with(kLargeBinaryFilesZkNode)) return std::nullopt;
  path.remove_prefix(kLargeBinaryFilesZkNode.size());
  const auto slash = path.find('/');
  const auto delimiter = path.rfind(kLargeBinaryFileName);
  LargeBinaryPath parsed;
  if (slash == path.npos || delimiter == path.npos || delimiter <= slash + 1 ||
      !ParseU64(path.substr(0, slash), &parsed.slot) ||
      !ParseU64(path.substr(delimiter + kLargeBinaryFileName.size()),
                &parsed.index)) {
    return std::nullopt;
  }
  parsed.bdev = path.substr(slash + 1, delimiter - slash - 1);
  if (!ValidBdevName(parsed.bdev)) return std::nullopt;
  return parsed;
}

bool BuildBlobfsLayoutV2(
    uint32_t partition_count,
    const std::vector<std::vector<std::string>>& groups,
    const std::map<std::string, BlobfsParentGeometry>& geometry,
    BlobfsLayout* out, std::string* error) {
  if (error != nullptr) {
    error->clear();
  }
  if (out == nullptr) {
    SetError(error, "layout output is null");
    return false;
  }
  if (partition_count == 0) {
    SetError(error, "partition_count must be positive");
    return false;
  }
  if (groups.empty()) {
    SetError(error, "storage pools are empty");
    return false;
  }
  if (groups.size() > kMaxBlobfsLayoutPools) {
    SetError(error, "too many storage pools");
    return false;
  }

  BlobfsLayout layout;
  layout.partition_count = partition_count;
  layout.cluster_bytes = kBlobfsLayoutClusterBytes;
  std::set<std::string> seen;
  size_t member_count = 0;

  for (const auto& group : groups) {
    if (group.empty()) {
      SetError(error, "storage pool is empty");
      return false;
    }
    if (group.size() > kMaxBlobfsLayoutMembersPerPool) {
      SetError(error, "too many members in one storage pool");
      return false;
    }
    BlobfsLayoutPool pool;
    for (const auto& name : group) {
      if (!ValidBdevName(name)) {
        SetError(error, "invalid bdev name: " + name);
        return false;
      }
      if (!seen.insert(name).second) {
        SetError(error, "bdev appears in more than one position: " + name);
        return false;
      }
      const auto it = geometry.find(name);
      if (it == geometry.end()) {
        SetError(error, "missing parent geometry for " + name);
        return false;
      }
      BlobfsLayoutMember member;
      member.bdev = name;
      std::string member_error;
      if (!ComputeMember(it->second, partition_count, &member, &member_error)) {
        SetError(error, name + ": " + member_error);
        return false;
      }
      pool.members.push_back(std::move(member));
      ++member_count;
      if (member_count > kMaxBlobfsLayoutMembers) {
        SetError(error, "too many storage members");
        return false;
      }
    }
    layout.pools.push_back(std::move(pool));
  }

  if (!ValidateBlobfsLayoutV2(layout, error)) {
    return false;
  }
  *out = std::move(layout);
  return true;
}

namespace {

bool ValidateBlobfsLayoutV2(const BlobfsLayout& layout, std::string* error) {
  if (layout.partition_count == 0) {
    SetError(error, "partition_count must be positive");
    return false;
  }
  if (layout.cluster_bytes != kBlobfsLayoutClusterBytes) {
    SetError(error, "unsupported cluster size " +
                        std::to_string(layout.cluster_bytes));
    return false;
  }
  if (layout.pools.empty() || layout.pools.size() > kMaxBlobfsLayoutPools) {
    SetError(error, "invalid storage pool count");
    return false;
  }

  std::set<std::string> seen;
  size_t member_count = 0;
  for (const auto& pool : layout.pools) {
    if (pool.members.empty() ||
        pool.members.size() > kMaxBlobfsLayoutMembersPerPool) {
      SetError(error, "invalid storage pool member count");
      return false;
    }
    for (const auto& member : pool.members) {
      if (!seen.insert(member.bdev).second) {
        SetError(error, "duplicate bdev in layout: " + member.bdev);
        return false;
      }
      if (!ValidateMember(member, layout.partition_count, error)) {
        return false;
      }
      ++member_count;
      if (member_count > kMaxBlobfsLayoutMembers) {
        SetError(error, "too many storage members");
        return false;
      }
    }
  }
  return true;
}

}  // namespace

bool BlobfsLayoutMatchesConfigV2(
    const BlobfsLayout& layout, uint32_t partition_count,
    const std::vector<std::vector<std::string>>& groups, std::string* error) {
  if (!ValidateBlobfsLayoutV2(layout, error)) {
    return false;
  }
  if (layout.partition_count != partition_count) {
    SetError(error, "layout partition_count " +
                        std::to_string(layout.partition_count) +
                        " != configured " + std::to_string(partition_count));
    return false;
  }
  if (layout.pools.size() != groups.size()) {
    SetError(error, "layout pool count " + std::to_string(layout.pools.size()) +
                        " != configured " + std::to_string(groups.size()));
    return false;
  }
  for (size_t i = 0; i < groups.size(); ++i) {
    if (layout.pools[i].members.size() != groups[i].size()) {
      SetError(error,
               "layout pool " + std::to_string(i) + " member count mismatch");
      return false;
    }
    for (size_t j = 0; j < groups[i].size(); ++j) {
      if (layout.pools[i].members[j].bdev != groups[i][j]) {
        SetError(error, "layout pool " + std::to_string(i) + " member " +
                            std::to_string(j) + " is " +
                            layout.pools[i].members[j].bdev + ", configured " +
                            groups[i][j]);
        return false;
      }
    }
  }
  return true;
}

bool BlobfsLayoutMatchesGeometryV2(
    const BlobfsLayout& layout,
    const std::map<std::string, BlobfsParentGeometry>& present_geometry,
    std::string* error) {
  if (!ValidateBlobfsLayoutV2(layout, error)) {
    return false;
  }
  for (const auto& [name, geometry] : present_geometry) {
    const BlobfsLayoutMember* member = FindMember(layout, name);
    if (member == nullptr) {
      SetError(error, "present bdev is not in layout: " + name);
      return false;
    }
    if (member->block_len != geometry.block_len ||
        member->block_count != geometry.block_count) {
      SetError(error, "parent geometry mismatch for " + name);
      return false;
    }
    BlobfsLayoutMember expected;
    expected.bdev = name;
    std::string member_error;
    if (!ComputeMember(geometry, layout.partition_count, &expected,
                       &member_error)) {
      SetError(error, name + ": " + member_error);
      return false;
    }
    if (member->part_blocks != expected.part_blocks ||
        member->tail_blocks != expected.tail_blocks) {
      SetError(error, "partition geometry mismatch for " + name);
      return false;
    }
  }
  return true;
}

bool EncodeBlobfsLayoutV2(const BlobfsLayout& layout, std::string* out,
                          std::string* error) {
  if (out == nullptr) {
    SetError(error, "layout output is null");
    return false;
  }
  if (!ValidateBlobfsLayoutV2(layout, error)) {
    return false;
  }
  std::string text;
  text += "version=2\n";
  text += "partition_count=" + std::to_string(layout.partition_count) + "\n";
  text += "cluster_bytes=" + std::to_string(layout.cluster_bytes) + "\n";
  text += "pool_count=" + std::to_string(layout.pools.size()) + "\n";
  for (size_t i = 0; i < layout.pools.size(); ++i) {
    const auto& pool = layout.pools[i];
    text += "pool=" + std::to_string(i) +
            " members=" + std::to_string(pool.members.size()) + "\n";
    for (const auto& member : pool.members) {
      text += "member=" + member.bdev +
              " block_len=" + std::to_string(member.block_len) +
              " block_count=" + std::to_string(member.block_count) +
              " part_blocks=" + std::to_string(member.part_blocks) +
              " tail_blocks=" + std::to_string(member.tail_blocks) + "\n";
    }
  }
  *out = std::move(text);
  return true;
}

bool DecodeBlobfsLayoutV2(const std::string& text, BlobfsLayout* out,
                          std::string* error) {
  if (error != nullptr) {
    error->clear();
  }
  if (out == nullptr) {
    SetError(error, "layout output is null");
    return false;
  }
  if (text.empty()) {
    SetError(error, "layout record is empty");
    return false;
  }

  std::vector<std::string> lines;
  size_t begin = 0;
  while (begin < text.size()) {
    const size_t end = text.find('\n', begin);
    if (end == std::string::npos) {
      lines.push_back(text.substr(begin));
      begin = text.size();
    } else {
      lines.push_back(text.substr(begin, end - begin));
      begin = end + 1;
    }
  }
  if (!lines.empty() && lines.back().empty()) {
    lines.pop_back();
  }

  size_t index = 0;
  auto next_line = [&](std::string* line) -> bool {
    if (index >= lines.size()) {
      SetError(error, "layout record is truncated");
      return false;
    }
    *line = lines[index++];
    return true;
  };

  BlobfsLayout layout;
  std::string line;
  std::string value;

  if (!next_line(&line) || line != "version=2") {
    SetError(error, "invalid layout header");
    return false;
  }
  if (!next_line(&line) || !ParseNamed(line, "partition_count", &value) ||
      !ParseU32(value, &layout.partition_count)) {
    SetError(error, "invalid partition_count line");
    return false;
  }
  if (!next_line(&line) || !ParseNamed(line, "cluster_bytes", &value) ||
      !ParseU32(value, &layout.cluster_bytes)) {
    SetError(error, "invalid cluster_bytes line");
    return false;
  }
  uint32_t pool_count = 0;
  if (!next_line(&line) || !ParseNamed(line, "pool_count", &value) ||
      !ParseU32(value, &pool_count)) {
    SetError(error, "invalid pool_count line");
    return false;
  }
  if (pool_count == 0 || pool_count > kMaxBlobfsLayoutPools) {
    SetError(error, "invalid pool_count");
    return false;
  }

  size_t member_count = 0;
  for (uint32_t pool_index = 0; pool_index < pool_count; ++pool_index) {
    if (!next_line(&line)) {
      return false;
    }
    const auto tokens = SplitSpaces(line);
    if (tokens.size() != 2) {
      SetError(error, "invalid pool line");
      return false;
    }
    uint32_t parsed_pool = 0;
    uint32_t parsed_members = 0;
    if (!ParseNamedU32(tokens[0], "pool", &parsed_pool) ||
        !ParseNamedU32(tokens[1], "members", &parsed_members) ||
        parsed_pool != pool_index || parsed_members == 0 ||
        parsed_members > kMaxBlobfsLayoutMembersPerPool) {
      SetError(error, "invalid pool header");
      return false;
    }
    BlobfsLayoutPool pool;
    for (uint32_t member_index = 0; member_index < parsed_members;
         ++member_index) {
      if (!next_line(&line)) {
        return false;
      }
      const auto member_tokens = SplitSpaces(line);
      if (member_tokens.size() != 5) {
        SetError(error, "invalid member line");
        return false;
      }
      BlobfsLayoutMember member;
      if (!ParseNamed(member_tokens[0], "member", &member.bdev) ||
          !ParseNamedU32(member_tokens[1], "block_len", &member.block_len) ||
          !ParseNamedU64(member_tokens[2], "block_count",
                         &member.block_count) ||
          !ParseNamedU64(member_tokens[3], "part_blocks",
                         &member.part_blocks) ||
          !ParseNamedU64(member_tokens[4], "tail_blocks",
                         &member.tail_blocks)) {
        SetError(error, "invalid member fields");
        return false;
      }
      pool.members.push_back(std::move(member));
      ++member_count;
      if (member_count > kMaxBlobfsLayoutMembers) {
        SetError(error, "too many storage members");
        return false;
      }
    }
    layout.pools.push_back(std::move(pool));
  }

  if (index != lines.size()) {
    SetError(error, "layout record has trailing data");
    return false;
  }
  if (!ValidateBlobfsLayoutV2(layout, error)) {
    return false;
  }
  *out = std::move(layout);
  return true;
}

bool BlobfsPartitionFromParentLba(const BlobfsLayoutMember& member,
                                  uint32_t partition_count, uint64_t parent_lba,
                                  uint32_t* partition) {
  if (partition == nullptr || partition_count == 0 || member.part_blocks == 0 ||
      member.block_len == 0 ||
      kBlobfsLayoutClusterBytes % member.block_len != 0 ||
      member.part_blocks > UINT64_MAX / partition_count) {
    return false;
  }
  const uint64_t lba_per_cluster = kBlobfsLayoutClusterBytes / member.block_len;
  if (lba_per_cluster > member.part_blocks ||
      parent_lba >= member.part_blocks * partition_count ||
      parent_lba % lba_per_cluster != 0) {
    return false;
  }
  const uint32_t index = static_cast<uint32_t>(parent_lba / member.part_blocks);
  if (index >= partition_count) {
    return false;
  }
  const uint64_t part_start = static_cast<uint64_t>(index) * member.part_blocks;
  if (parent_lba - part_start > member.part_blocks - lba_per_cluster) {
    return false;
  }
  *partition = index;
  return true;
}

}  // namespace spdk_env
