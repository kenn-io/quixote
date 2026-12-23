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
  // Several callbacks run in no particular order. A callback must not wait, use the session, or take a lock
  // that is held while the session is called. An exception from it is dropped.
  [[nodiscard]] CancelCallback OnCancel(std::function<void()> callback) const;

 private:
  friend class detail::CancelSource;
  std::shared_ptr<detail::CancelState> state_;
};
}  // namespace quixote
