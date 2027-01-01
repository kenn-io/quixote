// SPDX-License-Identifier: MIT
#pragma once
#include <functional>
#include <memory>

#include "quixote/export.h"

namespace quixote {
namespace detail {
class CancelSource;
struct CancelEntry;
struct CancelState;
}  // namespace detail

// Holds a callback of CancelToken::OnCancel. Its destructor takes the callback back. If the callback runs on
// another thread at that moment, the destructor waits until it has returned. So do not destroy it under a lock
// that the callback takes.
class QUIXOTE_EXPORT CancelCallback {
 public:
  CancelCallback() = default;  // holds none
  ~CancelCallback();
  CancelCallback(CancelCallback&&) noexcept = default;
  CancelCallback& operator=(CancelCallback&& other) noexcept;

 private:
  friend class CancelToken;
  void TakeBack() noexcept;
  std::shared_ptr<detail::CancelState> state_;
  std::shared_ptr<detail::CancelEntry> entry_;
};

// Tells host code that nobody needs its answer any more. Copies belong together.
class QUIXOTE_EXPORT CancelToken {
 public:
  CancelToken() = default;  // never cancelled
  bool cancelled() const noexcept;
  // Calls `callback` once on cancel, usually on the thread that cancels, or right here if that was before.
  // Several callbacks run in no particular order. A callback and the destruction of what it owns must not wait,
  // close or destroy a stream or session, use the session, or take a lock that is held while the session is called.
  // An exception from it is dropped.
  [[nodiscard]] CancelCallback OnCancel(std::function<void()> callback) const;

 private:
  friend class CancelSource;
  friend class detail::CancelSource;
  std::shared_ptr<detail::CancelState> state_;
};

// EXPERIMENTAL: this class can still change.
// One-shot cancellation source. Copies share state; destroying a source does not cancel its token.
class QUIXOTE_EXPORT CancelSource {
 public:
  CancelSource();
  CancelSource(const CancelSource&) noexcept = default;
  CancelSource& operator=(const CancelSource&) noexcept = default;
  CancelSource(CancelSource&&) noexcept = default;
  CancelSource& operator=(CancelSource&&) noexcept = default;
  ~CancelSource() = default;
  // Returns the token that this source cancels, or a token that is never cancelled if moved-from.
  CancelToken token() const noexcept;
  bool cancelled() const noexcept;
  // Marks the token cancelled and runs registered callbacks synchronously on this thread. May be called
  // from any thread, including from a callback of a query, and returns without waiting for any cancelled
  // query to end. Later calls, and calls on a moved-from source, do nothing.
  void Cancel() noexcept;

 private:
  std::shared_ptr<detail::CancelState> state_;
};
}  // namespace quixote
