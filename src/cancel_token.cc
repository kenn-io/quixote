// SPDX-License-Identifier: MIT
#include "cancel_token.h"

#include <algorithm>
#include <atomic>
#include <condition_variable>
#include <mutex>
#include <thread>
#include <utility>
#include <vector>

namespace quixote {
namespace detail {
static void RunCallback(const std::function<void()>& callback) noexcept {
  try { callback(); }
  catch (...) {}  // nobody here could handle it, and the token is cancelled all the same
}
struct CancelEntry {
  explicit CancelEntry(std::function<void()> value) : callback(std::move(value)) {}
  std::function<void()> callback;
  std::thread::id runner;  // while it runs
};
struct CancelState {
  bool IsCancelled() const noexcept {
    for (const CancelState* state = this; state;) {
      if (state->cancelled) return true;
      if (state->ended) return false;
      if (state->extra_outer && state->extra_outer->IsCancelled()) return true;
      state = state->outer.get();
    }
    return false;
  }
  bool HasAncestor(const CancelState* target) const noexcept {
    for (const CancelState* state = this; state; state = state->outer.get()) {
      if (state == target) return true;
      if (state->ended) return false;
      if (state->extra_outer && state->extra_outer->HasAncestor(target)) return true;
    }
    return false;
  }
  std::shared_ptr<const CancelState> outer;
  std::shared_ptr<const CancelState> extra_outer;
  std::atomic<bool> cancelled{false}, ended{false};
  std::mutex mutex;  // guards what follows and the runners
  std::condition_variable returned;
  std::vector<std::shared_ptr<CancelEntry>> waiting;
  std::shared_ptr<CancelState> next_to_tell;  // for the one that cancelled it, see CancelledTokens
};

CancelSource::CancelSource(const CancelToken& outer) : CancelSource(outer, CancelToken{}) {}

CancelSource::CancelSource(const CancelToken& outer, const CancelToken& extra) {
  token_.state_ = std::make_shared<CancelState>();
  if (outer.state_) {
    token_.state_->outer = outer.state_;
    if (extra.state_ && !outer.state_->HasAncestor(extra.state_.get()))
      token_.state_->extra_outer = extra.state_;
  } else {
    token_.state_->outer = extra.state_;
  }
}

void CancelSource::Cancel(CancelledTokens& to_tell) noexcept {
  auto& state = token_.state_;
  std::lock_guard lock(state->mutex);
  if (state->cancelled || state->ended) return;
  state->cancelled = true;
  state->next_to_tell = std::exchange(to_tell.first_, state);
}

void CancelSource::End(CancelledTokens& to_tell) noexcept {
  auto& state = token_.state_;
  std::lock_guard lock(state->mutex);
  if (state->cancelled || state->ended) return;
  state->ended = true;
  if ((state->outer && state->outer->IsCancelled()) ||
      (state->extra_outer && state->extra_outer->IsCancelled())) {
    state->cancelled = true;
    state->next_to_tell = std::exchange(to_tell.first_, state);
  }
}

void CancelSource::End() noexcept {
  CancelledTokens to_tell;
  End(to_tell);
  to_tell.Tell();
}

void CancelledTokens::Tell() noexcept {
  while (first_) {
    const auto state = std::move(first_);
    first_ = std::move(state->next_to_tell);
    for (;;) {
      std::shared_ptr<CancelEntry> entry;  // released without the lock
      {
        std::lock_guard lock(state->mutex);
        if (state->waiting.empty()) break;
        entry = std::move(state->waiting.back());
        state->waiting.pop_back();
        entry->runner = std::this_thread::get_id();
      }
      RunCallback(entry->callback);
      // What it owns goes away before anybody hears that it has returned.
      entry->callback = nullptr;
      {
        std::lock_guard lock(state->mutex);
        entry->runner = {};
      }
      state->returned.notify_all();
    }
  }
}
}  // namespace detail

bool CancelToken::cancelled() const noexcept { return state_ && state_->IsCancelled(); }

CancelCallback CancelToken::OnCancel(std::function<void()> callback) const {
  CancelCallback held;
  if (!state_ || !callback) return held;
  if (cancelled()) {  // needs no memory
    detail::RunCallback(callback);
    return held;
  }
  auto entry = std::make_shared<detail::CancelEntry>(std::move(callback));
  {
    std::lock_guard lock(state_->mutex);
    if (!state_->cancelled) {
      if (state_->ended) return held;
      state_->waiting.push_back(entry);
      held.state_ = state_;
      held.entry_ = std::move(entry);
      return held;
    }
  }
  detail::RunCallback(entry->callback);
  return held;
}

void CancelCallback::TakeBack() noexcept {
  if (!entry_) return;
  {
    std::unique_lock lock(state_->mutex);
    // A callback can destroy its own CancelCallback, and must not wait for itself.
    if (std::erase(state_->waiting, entry_) == 0 && entry_->runner != std::this_thread::get_id())
      state_->returned.wait(lock, [&] { return entry_->runner == std::thread::id{}; });
  }
  entry_.reset();
  state_.reset();
}

CancelCallback::~CancelCallback() { TakeBack(); }

CancelCallback& CancelCallback::operator=(CancelCallback&& other) noexcept {
  if (this == &other) return *this;
  TakeBack();
  state_ = std::move(other.state_);
  entry_ = std::move(other.entry_);
  return *this;
}

CancelSource::CancelSource() : state_(std::make_shared<detail::CancelState>()) {}

CancelToken CancelSource::token() const noexcept {
  CancelToken token;
  token.state_ = state_;
  return token;
}

bool CancelSource::cancelled() const noexcept { return state_ && state_->IsCancelled(); }

void CancelSource::Cancel() noexcept {
  if (!state_) return;
  detail::CancelledTokens to_tell;
  {
    std::lock_guard lock(state_->mutex);
    if (state_->cancelled || state_->ended) return;
    state_->cancelled = true;
    state_->next_to_tell = std::exchange(to_tell.first_, state_);
  }
  to_tell.Tell();
}
}  // namespace quixote
