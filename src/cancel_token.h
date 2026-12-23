// SPDX-License-Identifier: MIT
#pragma once
#include <memory>

#include "quixote/cancel_token.h"

namespace quixote::detail {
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
  std::shared_ptr<CancelState> first_;
};

// The side of a CancelToken that cancels it.
class CancelSource {
 public:
  CancelSource();
  const CancelToken& token() const noexcept { return token_; }
  // From now on the token is cancelled. The first call adds it to `to_tell`. Does not allocate, and can be
  // called under a lock.
  void Cancel(CancelledTokens& to_tell) noexcept;

 private:
  CancelToken token_;
};
}  // namespace quixote::detail
