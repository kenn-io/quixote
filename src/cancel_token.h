// SPDX-License-Identifier: MIT
#pragma once
#include <memory>

#include "quixote/cancel_token.h"

namespace quixote::detail {
// Throws the error of a statement that was cancelled. Needs no memory.
[[noreturn]] void ThrowCancelled();

// Tokens that are cancelled and whose callbacks have yet to run. It does not matter who else still has them.
class CancelledTokens {
 public:
  CancelledTokens() = default;
  CancelledTokens(const CancelledTokens&) = delete;
  CancelledTokens& operator=(const CancelledTokens&) = delete;
  // Runs the callbacks, each of them once, on this thread. They are code of the host, so hold no lock.
  void Tell() noexcept;

 private:
  friend class CancelSource;
  friend class ::quixote::CancelSource;
  std::shared_ptr<CancelState> first_;
};

// The side of a CancelToken that cancels it.
class CancelSource {
 public:
  CancelSource() : CancelSource(CancelToken{}) {}
  // The token also counts as cancelled as soon as `outer` (or `extra`) is. To run its callbacks then, cancel
  // this source in a callback of each parent.
  explicit CancelSource(const CancelToken& outer);
  CancelSource(const CancelToken& outer, const CancelToken& extra);
  static bool HasSource(const CancelToken& token) noexcept { return token.state_ != nullptr; }
  static bool SameSource(const CancelToken& a, const CancelToken& b) noexcept { return a.state_ == b.state_; }
  const CancelToken& token() const noexcept { return token_; }
  // From now on the token is cancelled. The first call adds it to `to_tell`. Does not allocate, and can be
  // called under a lock.
  void Cancel(CancelledTokens& to_tell) noexcept;
  // From now on the token stays as it is, whatever happens to `outer`. If an outer token was already
  // cancelled before this completed, the token becomes cancelled and is added to `to_tell`.
  void End(CancelledTokens& to_tell) noexcept;
  // Same as End(to_tell) followed by to_tell.Tell(); call with no lock held.
  void End() noexcept;

 private:
  CancelToken token_;
};
}  // namespace quixote::detail
