// SPDX-License-Identifier: MIT
#include "active_statement.h"

#include "quixote/error.h"
#include "runtime.h"

namespace quixote::detail {
namespace {
thread_local const ActiveStatement* asking_host = nullptr;
}

void ActiveStatements::CancelLocked(const SessionState* session, CancelledTokens& to_tell) noexcept {
  for (auto* s = first_; s; s = s->next_)
    if (!session || s->session_ == session) s->cancel_.Cancel(to_tell);
}

ActiveStatement::ActiveStatement(const Session& session)
    : all_(RuntimeAccess::Statements(session)), session_(RuntimeAccess::State(session)),
      context_(session, cancel_.token()) {
  // The host asked for this statement to answer for another one, which can also be of another session.
  if (asking_host)
    with_outer_ = asking_host->context_.cancel().OnCancel([this] {
      CancelledTokens to_tell;
      cancel_.Cancel(to_tell);
      to_tell.Tell();
    });
  std::lock_guard lock(all_.mutex_);
  RuntimeAccess::CheckOpen(session);
  next_ = all_.first_;
  if (next_) next_->previous_ = this;
  all_.first_ = this;
  listed_ = true;
}

ActiveStatement::~ActiveStatement() { Leave(); }

void ActiveStatement::Leave() noexcept {
  std::lock_guard lock(all_.mutex_);
  if (!listed_) return;
  (previous_ ? previous_->next_ : all_.first_) = next_;
  if (next_) next_->previous_ = previous_;
  listed_ = false;
}

void ActiveStatement::Finish() {
  Leave();
  Check();
}

void ActiveStatement::Check() const {
  if (cancelled()) throw EngineError(ErrorCode::Cancelled, "statement was cancelled");
}

ActiveStatement::Asking::Asking(const ActiveStatement& statement) noexcept : previous_(asking_host) {
  asking_host = &statement;
}
ActiveStatement::Asking::~Asking() { asking_host = previous_; }
}  // namespace quixote::detail
