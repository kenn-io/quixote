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
  enum class Phase : uint8_t { Open, Ending, Ended, Cancelled };

  static Phase WaitPhase(const CancelState* state) noexcept {
    auto p = state->phase.load(std::memory_order_seq_cst);
    while (p == Phase::Ending) {
      std::this_thread::yield();
      p = state->phase.load(std::memory_order_seq_cst);
    }
    return p;
  }

  // Confirms no node on the linear `outer` chain from `start` up to `witness` ended before
  // `witness` was observed cancelled. Restarts from any closer cancelled node on the chain.
  static bool VerifyLinear(const CancelState* start, const CancelState* witness) noexcept {
    while (witness != start) {
      const CancelState* closer = nullptr;
      for (const CancelState* s = start; s != witness; s = s->outer.get()) {
        const auto p = WaitPhase(s);
        if (p == Phase::Ended) return false;
        if (p == Phase::Cancelled) {
          closer = s;
          break;
        }
      }
      if (!closer) return true;
      witness = closer;
    }
    return true;
  }

  // Allocation-free, O(V)-time intrusive DFS fallback when a DAG has > 64 two-parent nodes and
  // heap allocation fails. Guards the intrusive traversal fields with `oom_mutex`, and never
  // blocks on `Phase::Ending` while holding it so concurrent End() calls cannot deadlock.
  [[gnu::noinline]] static bool SearchDagIntrusive(const CancelState* start) noexcept {
    static std::mutex oom_mutex;
    static uint64_t oom_epoch_counter = 0;
    for (;;) {
      const CancelState* wait_on = nullptr;
      bool retry = false;
      {
        std::lock_guard lock(oom_mutex);
        const uint64_t epoch = ++oom_epoch_counter;
        const CancelState* worklist = nullptr;

        auto verify_linear_nonblocking = [&](const CancelState* seg_start,
                                             const CancelState* witness) noexcept -> int {
          while (witness != seg_start) {
            const CancelState* closer = nullptr;
            for (const CancelState* s = seg_start; s != witness; s = s->outer.get()) {
              const auto p = s->phase.load(std::memory_order_seq_cst);
              if (p == Phase::Ending) {
                wait_on = s;
                return -1;
              }
              if (p == Phase::Ended) return 0;
              if (p == Phase::Cancelled) {
                closer = s;
                break;
              }
            }
            if (!closer) return 1;
            witness = closer;
          }
          return 1;
        };

        auto verify_ancestors = [&](const CancelState* parent) noexcept -> int {
          for (const CancelState* b = parent; b; b = b->oom_parent) {
            const auto p = b->phase.load(std::memory_order_seq_cst);
            if (p == Phase::Ending) {
              wait_on = b;
              return -1;
            }
            if (p == Phase::Ended) return 0;
            const int v = verify_linear_nonblocking(b->oom_head, b);
            if (v != 1) return v;
          }
          return 1;
        };

        // Returns 1 = cancelled, 0 = continue, -1 = retry (or wait_on set).
        auto push = [&](const CancelState* head, const CancelState* parent) noexcept -> int {
          const CancelState* branch = nullptr;
          for (const CancelState* s = head; s; s = s->outer.get()) {
            if (s->oom_epoch == epoch) return 0;
            const auto p = s->phase.load(std::memory_order_seq_cst);
            if (p == Phase::Ending) {
              wait_on = s;
              return -1;
            }
            if (p == Phase::Ended) return 0;
            if (p == Phase::Cancelled) {
              if (s != head) {
                const int v = verify_linear_nonblocking(head, s);
                if (v != 1) return -1;
              }
              const int a = verify_ancestors(parent);
              return a == 1 ? 1 : -1;
            }
            if (s->extra_outer) {
              branch = s;
              break;
            }
            s->oom_epoch = epoch;
          }
          if (!branch) return 0;
          branch->oom_epoch = epoch;
          branch->oom_head = head;
          branch->oom_parent = parent;
          branch->oom_next = worklist;
          worklist = branch;
          return 0;
        };

        const int first = push(start, nullptr);
        if (first == 1) return true;
        if (first == -1) {
          retry = true;
        } else {
          while (worklist) {
            const CancelState* cur = worklist;
            worklist = cur->oom_next;
            const int r1 = push(cur->outer.get(), cur);
            if (r1 == 1) return true;
            if (r1 == -1) {
              retry = true;
              break;
            }
            const int r2 = push(cur->extra_outer.get(), cur);
            if (r2 == 1) return true;
            if (r2 == -1) {
              retry = true;
              break;
            }
          }
        }
      }
      if (wait_on) {
        WaitPhase(wait_on);
        continue;
      }
      if (!retry) return false;
    }
  }

  [[gnu::noinline]] static bool IsCancelledDag(const CancelState* start) noexcept {
    constexpr std::size_t kInline = 64;
    constexpr std::size_t kNoParent = static_cast<std::size_t>(-1);
    struct Entry {
      const CancelState* head;    // Start of the single-parent segment leading to `branch`.
      const CancelState* branch;  // Two-parent node reached from `head` via `outer`.
      std::size_t parent;
    };
    for (;;) {
      std::array<Entry, kInline> visited_buf{};
      std::array<std::size_t, kInline> stack_buf{};
      std::size_t visited_count = 0, stack_count = 0;
      std::vector<Entry> visited_heap;
      std::vector<std::size_t> stack_heap;
      bool use_heap = false;
      bool retry = false;

      auto entry_at = [&](std::size_t idx) noexcept -> const Entry& {
        return use_heap ? visited_heap[idx] : visited_buf[idx];
      };
      auto verify_ancestors = [&](std::size_t parent_idx) noexcept -> bool {
        for (std::size_t idx = parent_idx; idx != kNoParent;) {
          const auto& e = entry_at(idx);
          if (WaitPhase(e.branch) == Phase::Ended) return false;
          if (!VerifyLinear(e.head, e.branch)) return false;
          idx = e.parent;
        }
        return true;
      };
      // Returns 1 = cancelled, 0 = continue, -1 = retry, -2 = OOM fallback.
      auto push = [&](const CancelState* head, std::size_t parent_idx) noexcept -> int {
        const CancelState* branch = nullptr;
        for (const CancelState* s = head; s; s = s->outer.get()) {
          const auto p = WaitPhase(s);
          if (p == Phase::Ended) return 0;
          if (p == Phase::Cancelled) {
            return (s == head || VerifyLinear(head, s)) && verify_ancestors(parent_idx) ? 1 : -1;
          }
          if (s->extra_outer) {
            branch = s;
            break;
          }
        }
        if (!branch) return 0;
        if (!use_heap) {
          for (std::size_t i = 0; i < visited_count; ++i)
            if (visited_buf[i].branch == branch) return 0;
          if (visited_count < kInline && stack_count < kInline) {
            const std::size_t idx = visited_count;
            visited_buf[visited_count++] = {head, branch, parent_idx};
            stack_buf[stack_count++] = idx;
            return 0;
          }
          try {
            visited_heap.assign(visited_buf.begin(), visited_buf.begin() + visited_count);
            stack_heap.assign(stack_buf.begin(), stack_buf.begin() + stack_count);
            use_heap = true;
          } catch (...) {
            return -2;
          }
        }
        for (const auto& e : visited_heap)
          if (e.branch == branch) return 0;
        try {
          const std::size_t idx = visited_heap.size();
          visited_heap.push_back({head, branch, parent_idx});
          stack_heap.push_back(idx);
          return 0;
        } catch (...) {
          return -2;
        }
      };

      const int first = push(start, kNoParent);
      if (first == 1) return true;
      if (first == -1) continue;
      if (first == -2) return SearchDagIntrusive(start);
      while (use_heap ? !stack_heap.empty() : stack_count > 0) {
        std::size_t idx = 0;
        if (use_heap) {
          idx = stack_heap.back();
          stack_heap.pop_back();
        } else {
          idx = stack_buf[--stack_count];
        }
        const CancelState* state = entry_at(idx).branch;
        const int r1 = push(state->outer.get(), idx);
        if (r1 == 1) return true;
        if (r1 == -1) {
          retry = true;
          break;
        }
        if (r1 == -2) return SearchDagIntrusive(start);
        const int r2 = push(state->extra_outer.get(), idx);
        if (r2 == 1) return true;
        if (r2 == -1) {
          retry = true;
          break;
        }
        if (r2 == -2) return SearchDagIntrusive(start);
      }
      if (!retry) return false;
    }
  }

  bool ParentsCancelled() const noexcept {
    return (outer && outer->IsCancelled()) || (extra_outer && extra_outer->IsCancelled());
  }

  bool IsCancelled() const noexcept {
    for (;;) {
      bool retry = false;
      for (const CancelState* state = this; state; state = state->outer.get()) {
        const auto p = WaitPhase(state);
        if (p == Phase::Cancelled) {
          if (state == this || VerifyLinear(this, state)) return true;
          retry = true;
          break;
        }
        if (p == Phase::Ended) return false;
        if (state->extra_outer) {
          if (!IsCancelledDag(state)) return false;
          if (state == this || VerifyLinear(this, state)) return true;
          retry = true;
          break;
        }
      }
      if (!retry) return false;
    }
  }

  std::shared_ptr<const CancelState> outer;
  std::shared_ptr<const CancelState> extra_outer;
  std::atomic<Phase> phase{Phase::Open};
  std::mutex mutex;  // guards what follows and the runners
  std::condition_variable returned;
  std::vector<std::shared_ptr<CancelEntry>> waiting;
  std::shared_ptr<CancelState> next_to_tell;  // for the one that cancelled it, see CancelledTokens
  // Guarded exclusively by SearchDagIntrusive's mutex; never touched on the normal path.
  mutable uint64_t oom_epoch = 0;
  mutable const CancelState* oom_next = nullptr;
  mutable const CancelState* oom_head = nullptr;
  mutable const CancelState* oom_parent = nullptr;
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
  if (state->phase.load(std::memory_order_relaxed) != CancelState::Phase::Open) return;
  state->phase.store(CancelState::Phase::Cancelled, std::memory_order_seq_cst);
  state->next_to_tell = std::exchange(to_tell.first_, state);
}

void CancelSource::End(CancelledTokens& to_tell) noexcept {
  auto& state = token_.state_;
  std::lock_guard lock(state->mutex);
  if (state->phase.load(std::memory_order_relaxed) != CancelState::Phase::Open) return;
  // Publish Ending before inspecting outer tokens so concurrent readers cannot observe a parent
  // cancellation and then see this token revert to uncancelled.
  state->phase.store(CancelState::Phase::Ending, std::memory_order_seq_cst);
  if (state->ParentsCancelled()) {
    state->phase.store(CancelState::Phase::Cancelled, std::memory_order_seq_cst);
    state->next_to_tell = std::exchange(to_tell.first_, state);
  } else {
    state->phase.store(CancelState::Phase::Ended, std::memory_order_seq_cst);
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
    const auto p = state_->phase.load(std::memory_order_relaxed);
    if (p == detail::CancelState::Phase::Open) {
      state_->waiting.push_back(entry);
      held.state_ = state_;
      held.entry_ = std::move(entry);
      return held;
    }
    if (p == detail::CancelState::Phase::Ended) return held;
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
    if (state_->phase.load(std::memory_order_relaxed) != detail::CancelState::Phase::Open) return;
    state_->phase.store(detail::CancelState::Phase::Cancelled, std::memory_order_seq_cst);
    state_->next_to_tell = std::exchange(to_tell.first_, state_);
  }
  to_tell.Tell();
}
}  // namespace quixote
