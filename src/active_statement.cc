// SPDX-License-Identifier: MIT
#include "active_statement.h"

#include "quixote/error.h"
#include "runtime.h"

namespace quixote::detail {
namespace {
thread_local const ActiveStatement* asking_host = nullptr;
}

void ActiveStatements::Cancel() noexcept {
  std::unique_lock lock(mutex_);
  // All of them first. One that starts while a callback runs is a later statement.
  for (auto* s = first_; s; s = s->next_) s->cancelled_ = true;
#ifdef __cpp_lib_jthread
  for (auto* s = first_; s;) {
    if (!s->cancelled_ || s->told_) {
      s = s->next_;
      continue;
    }
    s->told_ = true;
    auto stop = s->stop_;  // the statement can end meanwhile
    lock.unlock();
    stop.request_stop();
    lock.lock();
    s = first_;
  }
#endif
}

ActiveStatement::ActiveStatement(const Session& session) : all_(RuntimeAccess::Statements(session)), outer_(asking_host) {
#ifdef __cpp_lib_jthread
  if (outer_) from_outer_.emplace(outer_->stop_token(), Forward{stop_});
#endif
  std::lock_guard lock(all_.mutex_);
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
