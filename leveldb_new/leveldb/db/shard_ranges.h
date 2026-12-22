#pragma once

#include <algorithm>
#include <optional>
#include <unordered_map>
#include <string_view>
#include "leveldb/client_types.h"
#include "leveldb/status.h"

namespace leveldb {

inline const ShardRouteEntry* FindRangeOwner(
    const std::vector<ShardRouteEntry>& entries, const Slice& key) {
  const auto owner =
      std::upper_bound(entries.begin(), entries.end(), key,
                       [](const Slice& key, const ShardRouteEntry& entry) {
                         return entry.max_user_key_not_include.empty() ||
                                key.compare(entry.max_user_key_not_include) < 0;
                       });
  return owner == entries.end() ? nullptr : &*owner;
}

inline bool ValidShardRanges(const std::vector<ShardRouteEntry>& entries) {
  if (entries.empty() || !entries.front().min_user_key_include.empty() ||
      !entries.back().max_user_key_not_include.empty())
    return false;
  for (size_t i = 1; i < entries.size(); ++i) {
    const auto& previous = entries[i - 1];
    if (previous.max_user_key_not_include.empty() ||
        previous.min_user_key_include >= previous.max_user_key_not_include ||
        previous.max_user_key_not_include != entries[i].min_user_key_include) {
      return false;
    }
  }
  std::unordered_map<uint32_t, const ShardRouteEntry*> owners;
  for (const auto& entry : entries) {
    if (entry.node_index < 0 ||
        !owners.emplace(entry.physical_node_id, &entry).second) {
      return false;
    }
  }
  for (const auto& entry : entries) {
    std::string_view lower = entry.min_user_key_include;
    bool unbounded = false;
    for (const auto& source : entry.handoff_sources) {
      const auto owner = owners.find(source.source_node_id);
      if (unbounded || source.source_node_id == entry.physical_node_id ||
          owner == owners.end() ||
          owner->second->boot_inc != source.source_boot_inc ||
          owner->second->node_index != source.source_node_index ||
          source.min_key_include < lower ||
          (!source.max_key_not_include.empty() &&
           source.min_key_include >= source.max_key_not_include) ||
          (!entry.max_user_key_not_include.empty() &&
           (source.max_key_not_include.empty() ||
            source.max_key_not_include > entry.max_user_key_not_include)))
        return false;
      lower = source.max_key_not_include;
      unbounded = lower.empty();
    }
  }
  return true;
}

template <class Cursor, class View>
Status ScanOwnerRanges(const View& view,
                       const std::vector<ShardRouteEntry>& routes,
                       const XzSnapshot* snapshot, uint64_t ceiling,
                       const Slice& key, bool exclusive, int len,
                       std::vector<std::string>* keys,
                       std::vector<std::string>* values,
                       std::optional<std::string>* last_deleted,
                       std::optional<uint32_t>* failed) {
  const auto compare = [&](const Slice& a, const Slice& b) {
    return view.Compare(a, b);
  };
  const auto first = std::upper_bound(
      routes.begin(), routes.end(), key,
      [&](const Slice& start, const ShardRouteEntry& route) {
        return route.max_user_key_not_include.empty() ||
               compare(start, route.max_user_key_not_include) < 0;
      });
  for (auto route = first; route != routes.end() && len > 0; ++route) {
    const auto& owner = *route;
    const auto* pin =
        snapshot ? &snapshot->owners[route - routes.begin()] : nullptr;
    const auto scan = [&](const std::string& lower, const std::string& upper,
                          const HandoffSource* history) {
      if (len == 0 || (!upper.empty() && compare(key, upper) >= 0))
        return Status::OK();
      const int from_key = compare(key, lower);
      const Slice start = from_key < 0 ? Slice(lower) : key;
      const bool skip_start = exclusive && from_key >= 0;
      Cursor target(view.nodes[owner.node_index], view);
      Status status = target.Register(pin ? pin->sequence : ceiling, start,
                                      upper, skip_start, owner.shard_epoch,
                                      snapshot, pin, nullptr, failed);
      if (status.ok() && (!history || target.handoff_covered)) {
        while (len > 0 && target.HasIterator()) {
          status = target.ReadPage(len, failed);
          if (!status.ok()) break;
          if (target.page.key_value_pair_list_size() != 0)
            last_deleted->reset();
          for (auto& row : *target.page.mutable_key_value_pair_list()) {
            keys->emplace_back(std::move(*row.mutable_key()));
            values->emplace_back(std::move(*row.mutable_value()));
          }
          len -= target.page.key_value_pair_list_size();
        }
      } else if (status.ok()) {
        Cursor source(view.nodes[history->source_node_index], view);
        const XzSnapshot::Owner* source_pin = nullptr;
        if (snapshot) {
          const auto found =
              std::find_if(routes.begin(), routes.end(), [&](const auto& peer) {
                return peer.physical_node_id == history->source_node_id;
              });
          if (found == routes.end()) {
            status = Status::Corruption("missing snapshot scan source");
          } else {
            source_pin = &snapshot->owners[found - routes.begin()];
          }
        }
        const auto source_ceiling = std::min(
            history->cutoff_seq, source_pin ? source_pin->sequence : ceiling);
        if (status.ok()) {
          status = source.Register(source_ceiling, start, upper, skip_start, 0,
                                   snapshot, source_pin, history, failed);
        }
        target.ReadInternalRecords(history->cutoff_seq);
        source.ReadInternalRecords();
        while (len > 0 && status.ok()) {
          status = target.Refill(std::min(len, 1024), failed);
          if (status.ok()) status = source.Refill(std::min(len, 1024), failed);
          if (!status.ok()) break;
          auto* newer = target.Head();
          auto* older = source.Head();
          if (!newer && !older) break;
          const int order = !newer   ? 1
                            : !older ? -1
                                     : compare(newer->key(), older->key());
          auto* row = order <= 0 ? newer : older;
          if (order <= 0) ++target.index;
          if (order >= 0) ++source.index;
          if (!row->has_internal_record()) {
            status = Status::Corruption(
                "internal scan returned a row without sequence metadata");
            break;
          }
          if (row->internal_record().deleted()) {
            *last_deleted = std::move(*row->mutable_key());
          } else {
            keys->emplace_back(std::move(*row->mutable_key()));
            values->emplace_back(std::move(*row->mutable_value()));
            last_deleted->reset();
            --len;
          }
        }
        source.Release(&status, failed);
      }
      target.Release(&status, failed);
      return status;
    };

    const std::string* lower = &owner.min_user_key_include;
    for (const auto& source : owner.handoff_sources) {
      if (len == 0) break;
      if (*lower != source.min_key_include) {
        const auto status = scan(*lower, source.min_key_include, nullptr);
        if (!status.ok()) return status;
      }
      const auto status =
          scan(source.min_key_include, source.max_key_not_include, &source);
      if (!status.ok()) return status;
      lower = &source.max_key_not_include;
    }
    if (owner.handoff_sources.empty() ||
        *lower != owner.max_user_key_not_include) {
      const auto status = scan(*lower, owner.max_user_key_not_include, nullptr);
      if (!status.ok()) return status;
    }
  }
  return Status::OK();
}
}  // namespace leveldb
