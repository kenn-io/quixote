// SPDX-License-Identifier: MIT
#include "active_statement.h"

#include "quixote/error.h"
#include "made_once.h"
#include "runtime.h"

namespace quixote::detail {
namespace {
thread_local const ActiveStatement* asking_host = nullptr;
thread_local const CancelToken* cancelled_with = nullptr;

// What a statement is a part of, if anything, and ends before: a script, or another statement for which the
// host runs it to find an answer, also on another session.
const ActiveStatement* Outer(const ActiveStatement* script) { return script ? script : asking_host; }

// What cancels a statement from outside of its session, or null.
const CancelToken* OuterToken(const ActiveStatement* script) {
  const auto* outer = Outer(script);
  return outer ? &outer->token() : cancelled_with;
}

// Copies share the text, so throwing one needs no memory. Never destroyed: a thread can plan until the end.
const EngineError& StatementCancelled() {
  return MadeOnce([] { return EngineError(ErrorCode::Cancelled, "statement was cancelled"); });
}
}

void ThrowCancelled() { throw EngineError(StatementCancelled()); }

CancelledWith::CancelledWith(const CancelToken* token) noexcept : previous_(std::exchange(cancelled_with, token)) {}
CancelledWith::~CancelledWith() { cancelled_with = previous_; }

void ActiveStatements::CancelLocked(const SessionState* session, CancelledTokens& to_tell) noexcept {
  for (auto* s = first_; s; s = s->next_)
    if (!session || s->session_ == session) s->cancel_.Cancel(to_tell);
}

ActiveStatement::ActiveStatement(const Session& session, const ActiveStatement* script, const CancelToken& extra)
    : all_(RuntimeAccess::Statements(session)), session_(RuntimeAccess::State(session)),
      cancel_(OuterToken(script) ? *OuterToken(script) : extra,
              OuterToken(script) ? extra : CancelToken{}),
      context_(session, cancel_.token()), asked_by_(asking_host) {
  // A thread that no longer exists can have held the lock below when the process forked.
  if (RuntimeAccess::IsForkedChild(session))
    throw EngineError(ErrorCode::Invalid, "runtime cannot be used after fork");
  (void)StatementCancelled();  // before it is needed
  // The token counts as cancelled as soon as either parent is. This is for its callbacks.
  const auto forward = [this] {
    CancelledTokens to_tell;
    cancel_.Cancel(to_tell);
    to_tell.Tell();
  };
  const auto* outer = OuterToken(script);
  if (outer && CancelSource::HasSource(*outer)) with_outer_ = outer->OnCancel(forward);
  if (CancelSource::HasSource(extra) && (!outer || !CancelSource::SameSource(*outer, extra)))
    with_extra_ = extra.OnCancel(forward);
  std::lock_guard lock(all_.mutex_);
  // Close() cancels the outer statement and closes the session in one step. The next statement of a script says
  // the first of these. A new execution on an already-closed session reports closure before its own token.
  if (outer && outer->cancelled()) ThrowCancelled();
  RuntimeAccess::CheckOpen(session);
  Check();
  next_ = all_.first_;
  if (next_) next_->previous_ = this;
  all_.first_ = this;
  listed_ = true;
}

ActiveStatement::~ActiveStatement() {
  Leave();
  // The host can have kept a callback for longer than this. If a parent token was cancelled and nobody has
  // told this one yet, nobody would after it is gone.
  with_extra_ = {};
  with_outer_ = {};
  if (!cancelled()) return;
  CancelledTokens to_tell;
  cancel_.Cancel(to_tell);
  to_tell.Tell();
}

void ActiveStatement::Leave() noexcept {
  if (!listed_) return;  // Only this thread changes it.
  if (RuntimeAccess::IsForkedChild(context_.session())) return;  // see the constructor
  std::lock_guard lock(all_.mutex_);
  (previous_ ? previous_->next_ : all_.first_) = next_;
  if (next_) next_->previous_ = previous_;
  listed_ = false;
  // Under the lock, so that nobody sees it cancelled and then not, unless the outer one is of another runtime.
  if (!cancelled()) cancel_.End();
}

void ActiveStatement::Finish() {
  Leave();
  Check();
}

StatementReads* ActiveStatement::Reads() const noexcept {
  for (const auto* statement = this; statement; statement = statement->asked_by_) {
    if (statement->session_ == session_ && statement->reads_) return statement->reads_;
    if (statement->reads_alone_) return nullptr;  // also one of another session
  }
  return nullptr;
}

void ActiveStatement::Check() const {
  if (cancelled()) ThrowCancelled();
}

ActiveStatement::Asking::Asking(const ActiveStatement* statement) noexcept : previous_(asking_host) {
  asking_host = statement;
}
ActiveStatement::Asking::~Asking() { asking_host = previous_; }
}  // namespace quixote::detail
