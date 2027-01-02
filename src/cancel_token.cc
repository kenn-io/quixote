// SPDX-License-Identifier: MIT
#include "cancel_token.h"
#include "stack_guard.h"

#include <algorithm>
#include <atomic>
#include <condition_variable>
#include <mutex>
#include <thread>
#include <unordered_set>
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
  static constexpr uint8_t kLive = 0;
  static constexpr uint8_t kEnding = 1;
  static constexpr uint8_t kEnded = 2;
  static constexpr uint8_t kCancelled = 3;

  uint8_t WaitEnding() const noexcept {
    std::lock_guard lock(mutex);
    return status.load(std::memory_order_acquire);
  }
  bool ConfirmNode() const noexcept {
    uint8_t s = status.load(std::memory_order_seq_cst);
    if (s == kEnding) s = WaitEnding();
    return s != kEnded;
  }
  // Confirm every node from `this` up to (excluding) `stop` in reverse order (child of `stop`
  // back to `this`) after `stop` was confirmed cancelled. Uses fixed stack storage so it stays
  // non-allocating and non-recursive even on deep chains.
  bool ConfirmFrom(const CancelState* stop) const noexcept {
    const CancelState* target = stop;
    while (target != this) {
      const CancelState* chunk[64];
      std::size_t n = 0;
      for (const CancelState* p = this; p != target; p = p->outer.get()) {
        chunk[n & 63] = p;
        ++n;
      }
      const std::size_t count = std::min<std::size_t>(n, 64);
      const std::size_t start = n - count;
      for (std::size_t i = count; i-- > 0;) {
        if (!chunk[(start + i) & 63]->ConfirmNode()) return false;
      }
      target = chunk[start & 63];
    }
    return true;
  }
  // Iterative post-order DAG traversal when any reachable node has two direct parents.
  // A node is memoized in `dead` only once it is kEnded or neither parent is cancelled,
  // avoiding exponential re-traversal on diamond DAGs and stack overflow on deep extra_outer
  // chains while preserving exact parent-to-child ConfirmNode() verification.
  bool IsCancelledDag() const noexcept {
    struct Frame {
      const CancelState* node;
      uint8_t step;
    };
    Frame inline_stack[64];
    std::vector<Frame> heap_stack;
    bool using_heap_stack = false;
    std::size_t depth = 0;
    const auto push = [&](Frame f) {
      if (!using_heap_stack && depth < 64) {
        inline_stack[depth++] = f;
      } else {
        if (!using_heap_stack) {
          heap_stack.assign(inline_stack, inline_stack + depth);
          using_heap_stack = true;
        }
        heap_stack.push_back(f);
        ++depth;
      }
    };
    const auto top = [&]() -> Frame& {
      return using_heap_stack ? heap_stack.back() : inline_stack[depth - 1];
    };
    const auto pop = [&] {
      if (using_heap_stack) heap_stack.pop_back();
      --depth;
    };

    const CancelState* inline_dead[32];
    std::size_t inline_dead_count = 0;
    std::unordered_set<const CancelState*> heap_dead;
    bool using_heap_dead = false;
    const auto is_dead = [&](const CancelState* p) {
      if (using_heap_dead) return heap_dead.contains(p);
      for (std::size_t i = 0; i < inline_dead_count; ++i)
        if (inline_dead[i] == p) return true;
      return false;
    };
    const auto mark_dead = [&](const CancelState* p) {
      if (!using_heap_dead && inline_dead_count < 32) {
        inline_dead[inline_dead_count++] = p;
      } else {
        if (!using_heap_dead) {
          heap_dead.insert(inline_dead, inline_dead + inline_dead_count);
          using_heap_dead = true;
        }
        heap_dead.insert(p);
      }
    };

    push({this, 0});
    bool result = false;
    while (depth > 0) {
      auto& frame = top();
      const CancelState* const node = frame.node;
      if (frame.step == 0) {
        if (is_dead(node)) {
          pop();
          result = false;
          continue;
        }
        uint8_t s = node->status.load(std::memory_order_seq_cst);
        if (s == kEnding) s = node->WaitEnding();
        if (s == kCancelled) {
          pop();
          result = true;
          continue;
        }
        if (s == kEnded) {
          mark_dead(node);
          pop();
          result = false;
          continue;
        }
        frame.step = 1;
        if (node->outer) {
          push({node->outer.get(), 0});
        } else {
          result = false;
        }
      } else if (frame.step == 1) {
        if (result) {
          if (node->ConfirmNode()) {
            pop();
            result = true;
          } else {
            mark_dead(node);
            pop();
            result = false;
          }
          continue;
        }
        frame.step = 2;
        if (node->extra_outer) {
          push({node->extra_outer.get(), 0});
        } else {
          result = false;
        }
      } else {
        if (result && node->ConfirmNode()) {
          pop();
          result = true;
        } else {
          mark_dead(node);
          pop();
          result = false;
        }
      }
    }
    return result;
  }
  bool IsCancelled() const noexcept {
    for (const CancelState* state = this; state; state = state->outer.get()) {
      uint8_t s = state->status.load(std::memory_order_seq_cst);
      if (s == kEnding) s = state->WaitEnding();
      if (s == kCancelled) return ConfirmFrom(state);
      if (s == kEnded) return false;
      if (state->extra_outer) return IsCancelledDag();
    }
    return false;
  }
  TreePtr<const CancelState> outer;
  TreePtr<const CancelState> extra_outer;
  std::atomic<uint8_t> status{kLive};
  mutable std::mutex mutex;  // guards status transitions, what follows, and the runners
  std::condition_variable returned;
  std::vector<std::shared_ptr<CancelEntry>> waiting;
  std::shared_ptr<CancelState> next_to_tell;  // for the one that cancelled it, see CancelledTokens
};

CancelSource::CancelSource(const CancelToken& outer) : CancelSource(outer, CancelToken{}) {}

CancelSource::CancelSource(const CancelToken& outer, const CancelToken& extra) {
  token_.state_ = std::make_shared<CancelState>();
  const auto status_of = [](const CancelToken& t) noexcept {
    return t.state_ ? t.state_->status.load(std::memory_order_acquire) : CancelState::kEnded;
  };
  const uint8_t s_outer = status_of(outer);
  const uint8_t s_extra = status_of(extra);
  if (s_outer == CancelState::kCancelled || s_extra == CancelState::kCancelled) {
    token_.state_->status.store(CancelState::kCancelled, std::memory_order_relaxed);
    return;
  }
  const std::shared_ptr<const CancelState> empty;
  const auto& a = s_outer == CancelState::kEnded ? empty : outer.state_;
  const auto& b = s_extra == CancelState::kEnded ? empty : extra.state_;
  if (a) {
    token_.state_->outer = a;
    if (b && b.get() != a.get()) token_.state_->extra_outer = b;
  } else {
    token_.state_->outer = b;
  }
}

void CancelSource::Cancel(CancelledTokens& to_tell) noexcept {
  auto& state = token_.state_;
  std::lock_guard lock(state->mutex);
  if (state->status.load(std::memory_order_relaxed) != CancelState::kLive) return;
  state->status.store(CancelState::kCancelled, std::memory_order_seq_cst);
  state->next_to_tell = std::exchange(to_tell.first_, state);
}

void CancelSource::End(CancelledTokens& to_tell) noexcept {
  auto& state = token_.state_;
  std::lock_guard lock(state->mutex);
  if (state->status.load(std::memory_order_relaxed) != CancelState::kLive) return;
  state->status.store(CancelState::kEnding, std::memory_order_seq_cst);
  if ((state->outer && state->outer->IsCancelled()) ||
      (state->extra_outer && state->extra_outer->IsCancelled())) {
    state->status.store(CancelState::kCancelled, std::memory_order_seq_cst);
    state->next_to_tell = std::exchange(to_tell.first_, state);
  } else {
    state->status.store(CancelState::kEnded, std::memory_order_seq_cst);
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
    const uint8_t status = state_->status.load(std::memory_order_relaxed);
    if (status == detail::CancelState::kLive) {
      state_->waiting.push_back(entry);
      held.state_ = state_;
      held.entry_ = std::move(entry);
      return held;
    }
    if (status == detail::CancelState::kEnded) return held;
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
    if (state_->status.load(std::memory_order_relaxed) != detail::CancelState::kLive) return;
    state_->status.store(detail::CancelState::kCancelled, std::memory_order_seq_cst);
    state_->next_to_tell = std::exchange(to_tell.first_, state_);
  }
  to_tell.Tell();
}
}  // namespace quixote
