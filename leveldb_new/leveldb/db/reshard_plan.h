#pragma once

#include <algorithm>
#include <boost/multiprecision/cpp_int.hpp>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <memory>
#include <mutex>
#include <set>
#include <string>
#include <thread>
#include <utility>
#include <vector>

namespace leveldb::reshard {

struct Sample {
  std::string key;
  bool write;
  uint64_t delay;
  uint32_t node;
  uint64_t epoch;
};
using Batch = std::vector<Sample>;

class Sender {
  struct Slot {
    std::mutex mu;
    Batch batch;
  };
  struct Queue {
    std::mutex mu;
    std::condition_variable changed;
    std::vector<std::shared_ptr<Slot>> slots;
    std::deque<Batch> ready;
    bool stopped = false;
  };
  struct Local {
    std::weak_ptr<Queue> owner;
    std::shared_ptr<Slot> slot;

    void Detach() {
      auto q = owner.lock();
      if (!q) return;
      std::lock_guard lock(q->mu);
      std::lock_guard guard(slot->mu);
      if (!slot->batch.empty()) q->ready.emplace_back().swap(slot->batch);
      std::erase(q->slots, slot);
      q->changed.notify_one();
    }
    ~Local() { Detach(); }
  };
  std::shared_ptr<Queue> queue_ = std::make_shared<Queue>();
  std::thread worker_;

 public:
  void Add(Sample sample) {
    thread_local Local local;
    if (local.owner.owner_before(queue_) || queue_.owner_before(local.owner)) {
      local.Detach();
      local.owner = queue_;
      local.slot = std::make_shared<Slot>();
      std::lock_guard lock(queue_->mu);
      queue_->slots.push_back(local.slot);
    }
    Batch full;
    {
      std::lock_guard lock(local.slot->mu);
      auto& batch = local.slot->batch;
      batch.push_back(std::move(sample));
      if (batch.size() < 32) return;
      full.swap(batch);
    }
    std::lock_guard lock(queue_->mu);
    queue_->ready.push_back(std::move(full));
    queue_->changed.notify_one();
  }

  template <class Send>
  void Start(Send send) {
    worker_ = std::thread([q = queue_, send] {
      using Clock = std::chrono::steady_clock;
      constexpr auto period = std::chrono::milliseconds(100);
      auto deadline = Clock::now() + period;
      for (;;) {
        std::unique_lock lock(q->mu);
        q->changed.wait_until(lock, deadline,
                              [&] { return q->stopped || !q->ready.empty(); });
        const bool done = q->stopped;
        if (done || Clock::now() >= deadline) {
          for (auto& slot : q->slots) {
            std::lock_guard guard(slot->mu);
            if (!slot->batch.empty()) q->ready.emplace_back().swap(slot->batch);
          }
          deadline = Clock::now() + period;
        }
        std::deque<Batch> batches;
        batches.swap(q->ready);
        lock.unlock();
        for (auto& batch : batches) send(std::move(batch));
        if (done) return;
      }
    });
  }

  void Stop() {
    if (!worker_.joinable()) return;
    {
      std::lock_guard lock(queue_->mu);
      queue_->stopped = true;
    }
    queue_->changed.notify_one();
    worker_.join();
  }
  ~Sender() { Stop(); }
};

using Pools = std::vector<Batch>;

struct Accumulator {
  Pools pools;
  size_t total = 0;

  void Reset() {
    pools.clear();
    total = 0;
  }

  template <class Map>
  void Publish(const Map* old, const Map& current) {
    Pools next(current.entries.size());
    total = 0;
    for (size_t i = 0; old && i < next.size(); ++i) {
      const auto& e = current.entries[i];
      const auto* prev = old->FindNode(e.physical_node_id);
      if (!prev || prev->shard_epoch != e.shard_epoch ||
          prev->boot_inc != e.boot_inc)
        continue;
      size_t j = prev - old->entries.data();
      if (j < pools.size()) next[i].swap(pools[j]);
      total += next[i].size();
    }
    pools.swap(next);
  }

  template <class Map>
  bool Add(const Map& map, Sample sample, Pools& round) {
    const auto* e = map.FindNode(sample.node);
    if (!e || e->shard_epoch != sample.epoch) return false;
    pools.resize(map.entries.size());
    auto& pool = pools[e - map.entries.data()];
    pool.push_back(std::move(sample));
    ++total;
    if (total < std::clamp<size_t>(50 * pools.size(), 1500, 5000)) return false;
    round.clear();
    round.swap(pools);
    total = 0;
    return true;
  }
};

template <class Map>
bool ValidatePlan(const Map& live, const Map& base, const Map& next,
                  size_t first, size_t last) {
  if (live.membership_epoch != base.membership_epoch ||
      next.membership_epoch != base.membership_epoch || last <= first ||
      last - first < 2 || last > base.entries.size() ||
      live.entries.size() != base.entries.size() ||
      next.entries.size() != base.entries.size())
    return false;
  bool changed = false;
  std::set<uint32_t> seen;
  for (size_t i = first; i < last; ++i) {
    const auto& a = base.entries[i];
    const auto& b = next.entries[i];
    const auto& current = live.entries[i];
    if (!a.boot_inc || !seen.insert(a.physical_node_id).second) return false;
    for (auto* e : {&b, &current}) {
      if (e->physical_node_id != a.physical_node_id ||
          e->boot_inc != a.boot_inc || e->shard_epoch != a.shard_epoch ||
          e->node_index != a.node_index)
        return false;
    }
    if (current.min_user_key_include != a.min_user_key_include ||
        current.max_user_key_not_include != a.max_user_key_not_include ||
        (i == first && b.min_user_key_include != a.min_user_key_include) ||
        (i + 1 == last &&
         b.max_user_key_not_include != a.max_user_key_not_include))
      return false;
    for (auto* map : {&base, &next}) {
      const auto& e = map->entries[i];
      const auto& lo = e.min_user_key_include;
      const auto& hi = e.max_user_key_not_include;
      if ((i && (lo.empty() ||
                 lo != map->entries[i - 1].max_user_key_not_include)) ||
          (i + 1 < map->entries.size() &&
           (hi.empty() || hi != map->entries[i + 1].min_user_key_include)) ||
          (!hi.empty() && lo >= hi))
        return false;
    }
    changed |= b.max_user_key_not_include != a.max_user_key_not_include;
  }
  return changed;
}

using Weight = unsigned __int128;
using Wide = boost::multiprecision::uint256_t;
using SignedWide = boost::multiprecision::int256_t;

inline Weight Cap(Batch& batch) {
  Weight weight = 0;
  for (bool write : {false, true}) {
    std::vector<uint64_t> delays;
    for (auto& s : batch)
      if (s.write == write) delays.push_back(s.delay);
    uint64_t cap = UINT64_MAX;
    if (delays.size() >= 20) {
      auto p = delays.begin() + delays.size() - delays.size() / 20 - 1;
      std::nth_element(delays.begin(), p, delays.end());
      cap = *p;
    }
    for (auto& s : batch) {
      if (s.write != write) continue;
      s.delay = std::min(cap, s.delay);
      weight += s.delay;
    }
  }
  return weight;
}

struct Bucket {
  std::string key;
  Weight weight;
};

inline std::vector<std::string> ComputeMinMaxCuts(
    const std::vector<Bucket>& buckets, size_t n, Weight total,
    Weight old_peak) {
  const size_t u = buckets.size();
  if (u < n) return {};
  Weight lo = 0, hi = total;
  for (const auto& b : buckets) lo = std::max(lo, b.weight);
  auto can_split = [&](Weight limit) {
    size_t segments = 1;
    Weight sum = 0;
    for (const auto& b : buckets) {
      if (sum + b.weight > limit) {
        if (++segments > n) return false;
        sum = 0;
      }
      sum += b.weight;
    }
    return true;
  };
  while (lo < hi) {
    const Weight mid = lo + (hi - lo) / 2;
    if (can_split(mid))
      hi = mid;
    else
      lo = mid + 1;
  }
  const Weight peak = lo;
  if (peak >= old_peak) return {};

  std::vector<size_t> min_segs(u + 1);
  Weight sum = 0;
  size_t right = u;
  for (size_t i = u; i-- > 0;) {
    sum += buckets[i].weight;
    while (sum > peak) sum -= buckets[--right].weight;
    min_segs[i] = 1 + min_segs[right];
  }
  std::vector<std::string> cuts;
  cuts.reserve(n - 1);
  size_t pos = 0;
  Weight rem = total;
  for (size_t m = n; m > 1; --m) {
    size_t best = pos;
    Weight seg = 0, chosen = 0;
    Wide distance = 0;
    for (size_t end = pos + 1; end <= u - (m - 1); ++end) {
      seg += buckets[end - 1].weight;
      if (seg > peak) break;
      if (min_segs[end] > m - 1) continue;
      const Wide scaled = Wide(seg) * m;
      const Wide delta = scaled > rem ? scaled - rem : rem - scaled;
      if (best == pos || delta < distance) {
        best = end;
        chosen = seg;
        distance = delta;
      }
      if (scaled >= rem) break;
    }
    cuts.push_back(buckets[best].key);
    pos = best;
    rem -= chosen;
  }
  return cuts;
}

struct WindowTask {
  size_t id, first, last;
  std::vector<std::string> cuts;
  std::vector<size_t> deps;
};

struct DagPlan {
  struct Node {
    uint32_t physical_node_id;
    int node_index;
    uint64_t boot_inc, shard_epoch;
    std::string min_user_key_include, max_user_key_not_include;
    bool updated = false;
  };
  uint64_t membership_epoch = 0;
  std::vector<Node> expected;
  std::vector<WindowTask> tasks;

  template <class Map>
  bool Matches(const Map& base, const WindowTask& task) const {
    if (base.membership_epoch != membership_epoch ||
        base.entries.size() != expected.size())
      return false;
    for (size_t i = 0; i < expected.size(); ++i) {
      const auto& a = expected[i];
      const auto& b = base.entries[i];
      if (a.physical_node_id != b.physical_node_id ||
          a.node_index != b.node_index || a.boot_inc != b.boot_inc)
        return false;
      if (i < task.first || i >= task.last) continue;
      if ((!a.updated && a.shard_epoch != b.shard_epoch) ||
          a.min_user_key_include != b.min_user_key_include ||
          a.max_user_key_not_include != b.max_user_key_not_include)
        return false;
    }
    return true;
  }

  template <class Entry>
  static void ApplyTask(const WindowTask& task, std::vector<Entry>& entries) {
    for (size_t i = task.first; i + 1 < task.last; ++i) {
      entries[i].max_user_key_not_include = task.cuts[i - task.first];
      entries[i + 1].min_user_key_include = task.cuts[i - task.first];
    }
  }

  void OnCompleted(size_t id) {
    const auto& task = tasks[id];
    ApplyTask(task, expected);
    for (size_t i = task.first; i < task.last; ++i) expected[i].updated = true;
  }
};

enum class TaskState { kPending, kRunning, kDone, kAborted };

class DagScheduler {
 public:
  explicit DagScheduler(const DagPlan& dag)
      : tasks_(dag.tasks), states_(tasks_.size(), TaskState::kPending) {}

  std::vector<size_t> NextReady() {
    std::vector<size_t> ready;
    for (const auto& task : tasks_) {
      if (states_[task.id] != TaskState::kPending ||
          !std::ranges::all_of(task.deps, [&](size_t id) {
            return states_[id] == TaskState::kDone;
          }))
        continue;
      auto it = running_slots_.lower_bound(task.first);
      if (it != running_slots_.end() && *it < task.last) continue;
      states_[task.id] = TaskState::kRunning;
      for (size_t i = task.first; i < task.last; ++i) running_slots_.insert(i);
      ready.push_back(task.id);
    }
    return ready;
  }

  void OnFinished(size_t id, bool completed) {
    const auto& task = tasks_[id];
    for (size_t i = task.first; i < task.last; ++i) running_slots_.erase(i);
    if (completed && !aborted_) {
      states_[id] = TaskState::kDone;
    } else {
      states_[id] = TaskState::kAborted;
      AbortPending();
    }
  }

  void AbortPending() {
    if (aborted_) return;
    aborted_ = true;
    std::ranges::replace(states_, TaskState::kPending, TaskState::kAborted);
  }

  bool Active() const {
    return HasRunning() ||
           std::ranges::find(states_, TaskState::kPending) != states_.end();
  }
  std::set<size_t> PendingIdleSlots() const {
    std::set<size_t> slots;
    for (const auto& task : tasks_) {
      if (states_[task.id] != TaskState::kPending) continue;
      for (size_t i = task.first; i < task.last; ++i) {
        if (!running_slots_.contains(i)) slots.insert(i);
      }
    }
    return slots;
  }
  bool HasRunning() const { return !running_slots_.empty(); }
  bool Aborted() const { return aborted_; }

 private:
  const std::vector<WindowTask>& tasks_;
  std::vector<TaskState> states_;
  std::set<size_t> running_slots_;
  bool aborted_ = false;
};

template <class Map>
DagPlan BuildDag(const Map& map, const std::vector<Weight>& loads, Weight total,
                 const std::vector<std::string>& cuts, size_t k) {
  const size_t n = loads.size();
  DagPlan dag;
  dag.membership_epoch = map.membership_epoch;
  dag.expected.reserve(n);
  for (const auto& e : map.entries) {
    dag.expected.push_back({e.physical_node_id, e.node_index, e.boot_inc,
                            e.shard_epoch, e.min_user_key_include,
                            e.max_user_key_not_include});
  }
  Weight prefix = 0;
  for (size_t first = 0; first + 1 < n; first += k - 1) {
    const size_t last = std::min(n, first + k);
    const SignedWide excess =
        SignedWide(n) * SignedWide(prefix + loads[first]) -
        SignedWide(first + 1) * SignedWide(total);
    bool changed = false;
    for (size_t i = first; i + 1 < last; ++i) {
      prefix += loads[i];
      if (cuts[i] != map.entries[i].max_user_key_not_include) changed = true;
    }
    if (!changed) continue;

    const size_t id = dag.tasks.size();
    dag.tasks.push_back(
        {id, first, last, {cuts.begin() + first, cuts.begin() + last - 1}, {}});
    if (!id || dag.tasks[id - 1].last != first + 1) continue;
    const auto& shared = map.entries[first];
    const bool forward = cuts[first] <= shared.min_user_key_include;
    const bool backward = cuts[first - 1] >= shared.max_user_key_not_include;
    if (!forward && !backward && excess == 0) continue;
    size_t from = id - 1, to = id;
    if (backward || (!forward && excess < 0)) std::swap(from, to);
    dag.tasks[to].deps.push_back(from);
  }
  return dag;
}

class Planner {
  struct DelayStreak {
    uint64_t round = 0, membership_epoch = 0;
    uint32_t hot = 0;
    int direction = 0;
    std::vector<uint64_t> shard_epochs;
    std::vector<uint32_t> nodes;
    std::vector<uint64_t> boots;
  } delay_streak_;

  template <class Map>
  bool ConfirmDelay(const Map& map, size_t primary, int direction,
                    uint64_t round) {
    DelayStreak current{round,
                        map.membership_epoch,
                        map.entries[primary].physical_node_id,
                        direction,
                        {},
                        {},
                        {}};
    for (const auto& e : map.entries) {
      current.shard_epochs.push_back(e.shard_epoch);
      current.nodes.push_back(e.physical_node_id);
      current.boots.push_back(e.boot_inc);
    }
    const auto& prev = delay_streak_;
    const bool confirmed =
        prev.round + 1 == round &&
        prev.membership_epoch == current.membership_epoch &&
        prev.hot == current.hot && prev.direction == current.direction &&
        prev.shard_epochs == current.shard_epochs &&
        prev.nodes == current.nodes && prev.boots == current.boots;
    delay_streak_ = std::move(current);
    return confirmed;
  }

  template <class Map>
  static DagPlan Partition(const Map& map, const Pools& pools, size_t k,
                           bool by_delay) {
    Weight read = 0, write = 0;
    size_t nr = 0, nw = 0;
    for (const auto& batch : pools) {
      for (const auto& s : batch) {
        (s.write ? write : read) += s.delay;
        ++(s.write ? nw : nr);
      }
    }
    auto score = [&](const Sample& s) -> Weight {
      if (by_delay) return s.delay;
      if (!read || !write) return 1;
      return s.write ? write * nr : read * nw;
    };
    std::vector<Weight> loads(pools.size());
    std::vector<const Sample*> sorted;
    sorted.reserve(nr + nw);
    Weight total = 0, old_peak = 0;
    for (size_t i = 0; i < pools.size(); ++i) {
      for (const auto& s : pools[i]) {
        if (s.key.empty()) continue;
        loads[i] += score(s);
        sorted.push_back(&s);
      }
      total += loads[i];
      old_peak = std::max(old_peak, loads[i]);
    }
    std::sort(sorted.begin(), sorted.end(),
              [](auto a, auto b) { return a->key < b->key; });
    std::vector<Bucket> buckets;
    for (const auto* s : sorted) {
      if (buckets.empty() || buckets.back().key != s->key)
        buckets.push_back({s->key, 0});
      buckets.back().weight += score(*s);
    }
    auto cuts = ComputeMinMaxCuts(buckets, loads.size(), total, old_peak);
    if (cuts.empty()) return {};
    return BuildDag(map, loads, total, cuts, k);
  }

 public:
  void ResetStreak() { delay_streak_ = {}; }

  template <class Map>
  DagPlan Build(const Map& map, Pools pools, size_t k, double alpha,
                uint64_t round) {
    const size_t n = pools.size();
    k = std::min(k, n);
    if (k < 2 || n != map.entries.size()) {
      ResetStreak();
      return {};
    }
    std::vector<Weight> w(n);
    std::vector<size_t> ops(n);
    Weight sum = 0;
    size_t count = 0, hot = n;
    for (size_t i = 0; i < n; ++i) {
      sum += w[i] = Cap(pools[i]);
      count += ops[i] = pools[i].size();
      if (ops[i] < 20) continue;
      if (hot == n || w[i] > w[hot] || (w[i] == w[hot] && ops[i] > ops[hot]))
        hot = i;
    }
    if (hot == n) {
      ResetStreak();
      return {};
    }
    const bool zero_delay = !sum;
    if (zero_delay) {
      sum = count;
      w.assign(ops.begin(), ops.end());
    }
    auto skew = [alpha](auto a, auto b) {
      return static_cast<long double>(a) >= alpha * static_cast<long double>(b);
    };
    const bool global = skew(static_cast<long double>(w[hot]) * n, sum);
    size_t li = n, lj = n;
    auto consider = [&](size_t i, size_t j) {
      if (!skew(w[i], w[j])) return;
      if (li != n) {
        const Wide left = Wide(w[i]) * w[lj], right = Wide(w[li]) * w[j];
        if (left < right || (left == right && ops[i] <= ops[li])) return;
      }
      li = i;
      lj = j;
    };
    for (size_t i = 0; i < n; ++i) {
      if (ops[i] < 20 || Wide(w[i]) * n < sum) continue;
      if (i) consider(i, i - 1);
      if (i + 1 < n) consider(i, i + 1);
    }
    const bool local = li != n;
    if (!global && !local) {
      ResetStreak();
      return {};
    }
    const bool by_delay =
        !zero_delay &&
        !(global && skew(static_cast<long double>(ops[hot]) * n, count)) &&
        !(local && skew(ops[li], ops[lj]));
    if (by_delay) {
      const size_t primary = global ? hot : li;
      const bool left =
          global ? hot && (hot + 1 == n || w[hot - 1] <= w[hot + 1]) : lj < li;
      if (!ConfirmDelay(map, primary, left ? -1 : 1, round)) return {};
    } else {
      ResetStreak();
    }
    return Partition(map, pools, k, by_delay);
  }
};
}  // namespace leveldb::reshard
