// SPDX-License-Identifier: MIT
#pragma once
#include <utility>

#include "quixote/cancel_token.h"

namespace quixote {
class Session;
namespace detail {
class ActiveStatement;
}

// What host code gets when it is asked for something while a statement is planned. It is valid during that
// call and cannot be copied. The token can.
class QUIXOTE_EXPORT BindContext {
 public:
  BindContext(const BindContext&) = delete;
  BindContext& operator=(const BindContext&) = delete;
  // The session that plans the statement. Make the answer from it, and do not keep the session yourself.
  const Session& session() const noexcept { return session_; }
  // Session::Cancel() and Session::Close() cancel it. The statement then fails, whatever the answer is. After the
  // statement has ended, a copy of the token does not change any more.
  const CancelToken& cancel() const noexcept { return cancel_; }

 private:
  friend class detail::ActiveStatement;
  BindContext(const Session& session, CancelToken cancel) : session_(session), cancel_(std::move(cancel)) {}
  const Session& session_;
  const CancelToken cancel_;
};
}  // namespace quixote
