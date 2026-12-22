// Copyright (c) 2011 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.

#include "db/filename.h"

#include <algorithm>
#include <cassert>
#include <vector>

#include "distributed_env_util/blobfs_proxy_routing.h"
#include "distributed_env_util/const_value.h"
#include "distributed_env_util/zookeeper_client.h"

#include <cstdio>

#include "db/dbformat.h"
#include "leveldb/env.h"
#include "util/logging.h"

namespace leveldb {

// A utility routine: write "data" to the named file and Sync() it.
Status WriteStringToFileSync(Env* env, const Slice& data,
                             const std::string& fname);

static std::string MakeFileName(const std::string& dbname, uint64_t number,
                                const char* suffix) {
  char buf[100];
  std::snprintf(buf, sizeof(buf), "/%06llu.%s",
                static_cast<unsigned long long>(number), suffix);
  return dbname + buf;
}

static std::string MakeFileNameEasy(uint64_t number, const char* suffix) {
  char buf[100];
  std::snprintf(buf, sizeof(buf), "%06llu.%s",
                static_cast<unsigned long long>(number), suffix);
  return std::string(buf);
}

std::string LogFileName(const std::string& dbname, uint64_t number) {
  assert(number > 0);
  return MakeFileName(dbname, number, "log");
}

std::string LogFileNameEasy(const std::string& dbname, uint64_t number) {
  assert(number > 0);
  return MakeFileNameEasy(number, "log");
}

std::string TableFileName(const std::string& dbname, uint64_t number) {
  assert(number > 0);
  return MakeFileName(dbname, number, "ldb");
}

std::string TableFileNameEasy(const std::string& dbname, uint64_t number) {
  assert(number > 0);
  return MakeFileNameEasy(number, "ldb");
}

std::string DescriptorFileName(const std::string& dbname, uint64_t number) {
  assert(number > 0);
  char buf[100];
  std::snprintf(buf, sizeof(buf), "/MANIFEST-%06llu",
                static_cast<unsigned long long>(number));
  return dbname + buf;
}

std::string DescriptorFileNameEasy(const std::string& dbname, uint64_t number) {
  assert(number > 0);
  char buf[100];

  std::snprintf(buf, sizeof(buf), "MANIFEST-%06llu",
                static_cast<unsigned long long>(number));

  return std::string(buf);
}

std::string CurrentFileName(const std::string& dbname) {
  return dbname + "/CURRENT";
}

std::string LockFileName(const std::string& dbname) { return dbname + "/LOCK"; }

std::string TempFileName(const std::string& dbname, uint64_t number) {
  assert(number > 0);
  return MakeFileName(dbname, number, "dbtmp");
}

std::string InfoLogFileName(const std::string& dbname) {
  return dbname + "/LOG";
}

// Return the name of the old info log file for "dbname".
std::string OldInfoLogFileName(const std::string& dbname) {
  return dbname + "/LOG.old";
}

// Owned filenames have the form:
//    dbname/CURRENT
//    dbname/LOCK
//    dbname/LOG
//    dbname/LOG.old
//    dbname/MANIFEST-[0-9]+
//    dbname/[0-9]+.(log|sst|ldb)
bool ParseFileName(const std::string& filename, uint64_t* number,
                   FileType* type) {
  Slice rest(filename);
  if (rest == "CURRENT") {
    *number = 0;
    *type = kCurrentFile;
  } else if (rest == "LOCK") {
    *number = 0;
    *type = kDBLockFile;
  } else if (rest == "LOG" || rest == "LOG.old") {
    *number = 0;
    *type = kInfoLogFile;
  } else if (rest.starts_with("MANIFEST-")) {
    rest.remove_prefix(strlen("MANIFEST-"));
    uint64_t num;
    if (!ConsumeDecimalNumber(&rest, &num)) {
      return false;
    }
    if (!rest.empty()) {
      return false;
    }
    *type = kDescriptorFile;
    *number = num;
  } else {
    // Avoid strtoull() to keep filename format independent of the
    // current locale
    uint64_t num;
    if (!ConsumeDecimalNumber(&rest, &num)) {
      return false;
    }
    Slice suffix = rest;
    if (suffix == Slice(".log")) {
      *type = kLogFile;
    } else if (suffix == Slice(".ldb")) {
      *type = kTableFile;
    } else if (suffix == Slice(".dbtmp")) {
      *type = kTempFile;
    } else {
      return false;
    }
    *number = num;
  }
  return true;
}

static std::string CurrentPath(int slot, uint64_t generation) {
  return "/elsm/current/" + std::to_string(slot) + "/" +
         std::to_string(generation);
}

Status ReadCurrentFile(Env* env, const std::string& dbname, uint64_t generation,
                       std::string* manifest, int32_t* version) {
  manifest->clear();
  if (auto* zk = env->GetZookeeperClient()) {
    const int slot = env->GetWhichCopy();
    if (slot < 0) return Status::InvalidArgument("missing CURRENT slot");
    auto s = zk->GetNodeDataSyncWithStat(CurrentPath(slot, generation),
                                         manifest, version);
    if (!s.ok()) return s;
  } else {
    if (env->SupportsDeferredBlobPublish())
      return Status::IOError("missing ZooKeeper");
    auto s = ReadFileToString(env, CurrentFileName(dbname), manifest);
    if (!s.ok()) return s;
    if (manifest->empty() || manifest->back() != '\n')
      return Status::Corruption("CURRENT file does not end with newline");
    manifest->pop_back();
  }
  uint64_t number;
  FileType kind;
  if (!ParseFileName(*manifest, &number, &kind) || kind != kDescriptorFile ||
      !number || *manifest != DescriptorFileNameEasy(dbname, number))
    return Status::Corruption("invalid CURRENT MANIFEST pointer");
  return Status::OK();
}

Status PublishCurrentFile(Env* env, const std::string& dbname,
                          uint64_t generation, uint64_t number,
                          int32_t* version) {
  using spdk_env::ZkMultiOp;
  auto* zk = env->GetZookeeperClient();
  if (!zk) return SetCurrentFile(env, dbname, number);
  const int slot = env->GetWhichCopy();
  const auto identity = env->ComputeIdentity();
  if (slot < 0 || !identity.boot_inc || !number || *version == INT32_MAX)
    return Status::InvalidArgument("invalid CURRENT publication");
  const auto path = CurrentPath(slot, generation);
  const bool create = *version < 0;
  if (create) {
    auto s = zk->EnsureParentPaths(
        {spdk_env::kZkRootNode + path.substr(0, path.rfind('/'))});
    if (!s.ok()) return s;
  }
  const auto ready = spdk_env::BlobfsPoolReadyZkPath(slot, 0);
  std::string marker;
  int32_t ready_version;
  auto s = zk->GetNodeDataSyncWithStat(ready, &marker, &ready_version);
  if (!s.ok()) return s;
  if (!spdk_env::PoolReadyMatchesGeneration(marker, generation))
    return Status::Aborted("CURRENT storage generation changed");
  std::vector<ZkMultiOp> ops{{ZkMultiOp::kCheck, ready, ready_version, {}}};
  const auto replacement = spdk_env::SlotReplaceZkPath(slot);
  int32_t slot_version;
  s = zk->GetNodeDataSyncWithStat(replacement, &marker, &slot_version);
  if (!s.IsNotFound() || generation != 0) {
    if (!s.ok()) return s;
    spdk_env::SlotReplaceRecord record;
    if (!spdk_env::ParseSlotReplaceRecord(marker, &record) ||
        record.slot != slot || record.generation != generation ||
        record.state != "ready")
      return Status::Aborted("CURRENT slot is not ready");
    ops.push_back({ZkMultiOp::kCheck, replacement, slot_version, {}});
  }
  ops.push_back({create ? ZkMultiOp::kCreate : ZkMultiOp::kSet, path, *version,
                 DescriptorFileNameEasy(dbname, number)});
  std::vector<int32_t> versions;
  s = zk->FencedMultiSync(spdk_env::ComputeFenceZkPath(
                              identity.physical_node_id, identity.boot_inc),
                          std::move(ops), &versions);
  if (s.ok()) *version = versions.back();
  return s;
}

Status NextManifestNumber(Env* env, const std::string& dbname, uint64_t* next) {
  std::vector<std::string> names;
  auto s = env->GetChildren(dbname, &names);
  if (!s.ok()) return s;
  for (const auto& name : names) {
    uint64_t id;
    FileType kind;
    if (!ParseFileName(name, &id, &kind)) continue;
    if (id >= UINT64_MAX - 1)
      return Status::Corruption("file numbers exhausted");
    *next = std::max(*next, id + 1);
  }
  return Status::OK();
}

Status SetCurrentFile(Env* env, const std::string& dbname,
                      uint64_t descriptor_number) {
  if (env->GetZookeeperClient() || env->SupportsDeferredBlobPublish())
    return Status::NotSupported("physical CURRENT on distributed storage");
  auto manifest = DescriptorFileNameEasy(dbname, descriptor_number);
  manifest.push_back('\n');
  std::string tmp = TempFileName(dbname, descriptor_number);
  Status s = WriteStringToFileSync(env, manifest, tmp);
  if (s.ok()) {
    s = env->RenameFile(tmp, CurrentFileName(dbname));
  }
  if (!s.ok()) {
    env->RemoveFile(tmp);
  }
  return s;
}

}  // namespace leveldb
