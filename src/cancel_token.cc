// SPDX-License-Identifier: MIT
#include "cancel_token.h"

#include <algorithm>
#include <array>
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
  [[gnu::noinline]] static bool IsCancelledDag(const CancelState* start) noexcept {
    constexpr std::size_t kInline = 64;
    std::array<const CancelState*, kInline> visited_buf{};
    std::array<const CancelState*, kInline> stack_buf{};
    std::size_t visited_count = 0, stack_count = 0;
    std::vector<const CancelState*> visited_heap, stack_heap;
    bool use_heap = false;
    bool found = false;
    auto push = [&](const CancelState* node) noexcept {
      if (!node || found) return;
      if (!use_heap) {
        for (std::size_t i = 0; i < visited_count; ++i)
          if (visited_buf[i] == node) return;
        if (visited_count < kInline && stack_count < kInline) {
          visited_buf[visited_count++] = node;
          stack_buf[stack_count++] = node;
          return;
        }
        try {
          visited_heap.assign(visited_buf.begin(), visited_buf.begin() + visited_count);
          stack_heap.assign(stack_buf.begin(), stack_buf.begin() + stack_count);
          use_heap = true;
        } catch (...) {
          for (auto* s = node; s; s = s->ended ? nullptr : s->outer.get())
            if (s->cancelled) { found = true; return; }
          return;
        }
      }
      if (std::ranges::find(visited_heap, node) != visited_heap.end()) return;
      try {
        visited_heap.push_back(node);
        stack_heap.push_back(node);
      } catch (...) {
        for (auto* s = node; s; s = s->ended ? nullptr : s->outer.get())
          if (s->cancelled) { found = true; return; }
      }
    };
    push(start);
    while (!found && (use_heap ? !stack_heap.empty() : stack_count > 0)) {
      const CancelState* state = nullptr;
      if (use_heap) {
        state = stack_heap.back();
        stack_heap.pop_back();
      } else {
        state = stack_buf[--stack_count];
      }
      if (state->cancelled) return true;
      if (state->ended) continue;
      push(state->outer.get());
      push(state->extra_outer.get());
    }
    return found;
  }
  bool IsCancelled() const noexcept {
    for (auto* state = this; state; state = state->ended ? nullptr : state->outer.get()) {
      if (state->cancelled) return true;
      if (state->extra_outer && !state->ended) return IsCancelledDag(state);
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
    if (extra.state_ && extra.state_ != outer.state_) token_.state_->extra_outer = extra.state_;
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

void CancelSource::End() noexcept {
  std::lock_guard lock(token_.state_->mutex);
  if (token_.state_->IsCancelled()) return;
  token_.state_->ended = true;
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
