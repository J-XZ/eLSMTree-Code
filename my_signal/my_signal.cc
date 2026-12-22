#include "my_signal.h"
#include <cassert>
#include <chrono>
#include <memory>
#include <mutex>

namespace my_signal {

void MySignal::RegisgerClearFn(void (*fn)(void *arg), void *arg) {
  clear_fn_list_.emplace_back(new ClearFn{.fn = fn, .arg = arg});
}

MySignal::ClearFn::~ClearFn() {
  if (fn != nullptr) {
    fn(arg);
  }
}

MySignalGuard::~MySignalGuard() { s_.Wait(); }

void MySignal::RegisterWaitFn(void (*fn)(void *arg), void *arg) {
  wait_fn_list_.emplace_back(new ClearFn{.fn = fn, .arg = arg});
}

MySignal *MySignal::RegisterSubSignal() {
  sub_signal_list_.emplace_back(std::make_unique<MySignal>());
  return sub_signal_list_.back().get();
}

MySignal *MySignal::RegisterSubSignalLocked() {
  std::lock_guard<std::mutex> lock(m_);
  auto *child = RegisterSubSignal();
  if (failed_.load(std::memory_order_relaxed)) {
    child->FailNotify();
  }
  return child;
}

void MySignal::RegisterCleanupFn(void (*fn)(void *arg), void *arg) {
  cleanup_fn_list_.emplace_back(new ClearFn{.fn = fn, .arg = arg});
}

void MySignal::Wait() {  // NOLINT
  bool any_failed = failed_.load(std::memory_order_relaxed);
  if (any_failed) {
    for (auto &sub_signal : sub_signal_list_) {
      sub_signal->FailNotify();
    }
  }
  for (auto &sub_signal : sub_signal_list_) {
    sub_signal->Wait();
    if (sub_signal->Failed()) {
      any_failed = true;
    }
  }

  std::unique_lock<std::mutex> lock(m_);
  // waited_ makes a second Wait without a new Notify a no-op (guards).
  // Notify clears it so Wait+Notify can be a reusable token
  // (SpdkWritableFile::Sync, copy-sync). Read/write it only under m_.
  if (waited_) {
    const bool failed = any_failed || failed_.load(std::memory_order_relaxed);
    lock.unlock();
    if (failed) {
      AbandonCompletions();
    }
    cleanup_fn_list_.clear();
    return;
  }
  cv_.wait(lock, [this] {
    if (failed_.load(std::memory_order_relaxed)) {
      return true;
    }
    if (ready_) {
      ready_ = false;
      return true;
    }
    return false;
  });
  waited_    = true;
  any_failed = any_failed || failed_.load(std::memory_order_relaxed);
  lock.unlock();

  if (any_failed) {
    AbandonCompletions();
  } else {
    wait_fn_list_.clear();
  }
  cleanup_fn_list_.clear();
}

bool MySignal::WaitForMs(int timeout_ms) {
  bool any_failed = failed_.load(std::memory_order_relaxed);
  if (any_failed) {
    for (auto &sub_signal : sub_signal_list_) {
      sub_signal->FailNotify();
    }
  }
  const auto deadline =
    std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms < 0 ? 0 : timeout_ms);
  for (auto &sub_signal : sub_signal_list_) {
    const auto now = std::chrono::steady_clock::now();
    if (now >= deadline) {
      return false;
    }
    const int left_ms = static_cast<int>(
      std::chrono::duration_cast<std::chrono::milliseconds>(deadline - now).count()
    );
    if (!sub_signal->WaitForMs(left_ms)) {
      return false;
    }
    if (sub_signal->Failed()) {
      any_failed = true;
    }
  }

  std::unique_lock<std::mutex> lock(m_);
  if (waited_) {
    const bool failed = any_failed || failed_.load(std::memory_order_relaxed);
    lock.unlock();
    if (failed) {
      AbandonCompletions();
    }
    cleanup_fn_list_.clear();
    return true;
  }
  const bool woke = cv_.wait_until(lock, deadline, [this] {
    if (failed_.load(std::memory_order_relaxed)) {
      return true;
    }
    if (ready_) {
      ready_ = false;
      return true;
    }
    return false;
  });
  if (!woke) {
    return false;
  }
  waited_    = true;
  any_failed = any_failed || failed_.load(std::memory_order_relaxed);
  lock.unlock();

  if (any_failed) {
    AbandonCompletions();
  } else {
    wait_fn_list_.clear();
  }
  cleanup_fn_list_.clear();
  return true;
}

void MySignal::Notify() {
  std::lock_guard<std::mutex> lock(m_);
  if (failed_.load(std::memory_order_relaxed)) {
    return;
  }
  assert(!ready_);
  ready_  = true;
  waited_ = false;
  cv_.notify_all();
}

void MySignal::FailNotify() {
  // A waiter may destroy the signal as soon as Wait returns.
  std::lock_guard<std::mutex> lock(m_);
  const bool already = failed_.exchange(true, std::memory_order_relaxed);
  for (auto &sub_signal : sub_signal_list_) {
    sub_signal->FailNotify();
  }
  if (already) {
    cv_.notify_all();
    return;
  }
  if (waited_) {
    return;
  }
  ready_ = true;
  cv_.notify_all();
}

void MySignal::AbandonCompletions() {
  for (auto &fn : wait_fn_list_) {
    fn->fn = nullptr;
  }
  wait_fn_list_.clear();
  for (auto &fn : clear_fn_list_) {
    fn->fn = nullptr;
  }
  clear_fn_list_.clear();
}

}  // namespace my_signal
