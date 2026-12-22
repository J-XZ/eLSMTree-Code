#ifndef STORAGE_LEVELDB_DB_REPLICA_PUBLISH_STATE_H_
#define STORAGE_LEVELDB_DB_REPLICA_PUBLISH_STATE_H_

#include <cstdint>
#include <map>
#include <set>

namespace leveldb {

enum class EditPublishState {
  kRpcReceived = 0,
  kFileReady = 1,
  kVersionInstalled = 2
};

// Pure, deterministic coordinator for the file-readiness portion of ordered
// replica publication. The owner serializes calls while holding its worker
// lock.
class ReplicaPublishStateMachine {
 public:
  enum class Report { kAccepted, kDuplicate, kRejected, kFailed };

  bool Begin(uint64_t edit_id, uint64_t owner_epoch, uint64_t attempt_id,
             const std::set<uint64_t>& files) {
    if (edit_id == 0 || owner_epoch == 0 || attempt_id == 0 ||
        edits_.count(edit_id) != 0)
      return false;
    Edit e;
    e.owner_epoch = owner_epoch;
    e.attempt_id = attempt_id;
    for (auto file : files) e.attempts.emplace(file, attempt_id);
    if (files.empty()) e.state = EditPublishState::kFileReady;
    edits_.emplace(edit_id, std::move(e));
    return true;
  }

  Report ReportFile(uint64_t edit_id, uint64_t owner_epoch, uint64_t attempt_id,
                    uint64_t file_number, bool ok) {
    auto it = edits_.find(edit_id);
    if (it == edits_.end()) return Report::kRejected;
    Edit& e = it->second;
    if (!MatchesAttempt(edit_id, attempt_id, file_number) ||
        e.owner_epoch != owner_epoch)
      return Report::kRejected;
    if (e.failed) return Report::kFailed;
    if (e.ready.count(file_number) != 0) return Report::kDuplicate;
    if (e.state != EditPublishState::kRpcReceived) return Report::kRejected;
    if (!ok) {
      e.failed = true;
      return Report::kFailed;
    }
    e.ready.insert(file_number);
    if (e.ready.size() == e.attempts.size())
      e.state = EditPublishState::kFileReady;
    return Report::kAccepted;
  }

  bool MatchesAttempt(uint64_t edit_id, uint64_t attempt, uint64_t file) const {
    const auto it = edits_.find(edit_id);
    if (it == edits_.end()) return false;
    const auto current = it->second.attempts.find(file);
    return current != it->second.attempts.end() && current->second == attempt;
  }

  bool RetryAttempt(uint64_t edit_id, uint64_t owner_epoch,
                    uint64_t new_attempt_id, const std::set<uint64_t>& files) {
    auto it = edits_.find(edit_id);
    if (it == edits_.end()) return false;
    auto& edit = it->second;
    if (edit.owner_epoch != owner_epoch || new_attempt_id <= edit.attempt_id ||
        edit.state == EditPublishState::kVersionInstalled) {
      return false;
    }
    if (files.empty()) return false;
    for (auto file : files) {
      if (edit.ready.contains(file) || !edit.attempts.contains(file))
        return false;
    }
    for (auto file : files) edit.attempts.at(file) = new_attempt_id;
    edit.attempt_id = new_attempt_id;
    edit.failed = false;
    return true;
  }

  bool Abandon(uint64_t edit_id, uint64_t owner_epoch) {
    const auto it = edits_.find(edit_id);
    if (it == edits_.end() || it->second.owner_epoch != owner_epoch ||
        it->second.state == EditPublishState::kVersionInstalled) {
      return false;
    }
    edits_.erase(it);
    return true;
  }

  bool MarkInstalled(uint64_t edit_id) {
    auto it = edits_.find(edit_id);
    if (it == edits_.end() || it->second.failed ||
        it->second.state != EditPublishState::kFileReady)
      return false;
    it->second.state = EditPublishState::kVersionInstalled;
    return true;
  }
  bool CanInstall(uint64_t edit_id) const {
    auto it = edits_.find(edit_id);
    return it != edits_.end() && !it->second.failed &&
           it->second.state == EditPublishState::kFileReady;
  }
  EditPublishState State(uint64_t edit_id) const {
    auto it = edits_.find(edit_id);
    return it == edits_.end() ? EditPublishState::kRpcReceived
                              : it->second.state;
  }
  bool Failed(uint64_t edit_id) const {
    auto it = edits_.find(edit_id);
    return it != edits_.end() && it->second.failed;
  }
  const std::set<uint64_t>& ReadyFiles(uint64_t edit_id) const {
    static const std::set<uint64_t> empty;
    auto it = edits_.find(edit_id);
    return it == edits_.end() ? empty : it->second.ready;
  }

 private:
  struct Edit {
    uint64_t owner_epoch = 0;
    uint64_t attempt_id = 0;
    EditPublishState state = EditPublishState::kRpcReceived;
    bool failed = false;
    std::map<uint64_t, uint64_t> attempts;
    std::set<uint64_t> ready;
  };
  std::map<uint64_t, Edit> edits_;
};

}  // namespace leveldb
#endif
