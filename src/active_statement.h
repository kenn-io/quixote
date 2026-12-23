// SPDX-License-Identifier: MIT
#pragma once
#include <mutex>

#include "cancel_token.h"
#include "quixote/bind_context.h"

namespace quixote::detail {
class ActiveStatement;
struct SessionState;

// The SQL statements of a runtime that are planned or executed now.
class ActiveStatements {
 public:
  // Cancels the statements of `session`, or all of them if it is null. `also` runs in the same step. It
  // cancels the queries, and can close the session or the runtime, so that no statement starts any more.
  // What starts later is not affected. The caller tells the host after it has released its locks.
  template <class F>
  void Cancel(const SessionState* session, CancelledTokens& to_tell, F also) noexcept {
    std::lock_guard lock(mutex_);
    CancelLocked(session, to_tell);
    also();
  }

 private:
  friend class ActiveStatement;
  void CancelLocked(const SessionState* session, CancelledTokens& to_tell) noexcept;
  std::mutex mutex_;
  ActiveStatement* first_ = nullptr;
};

// One SQL statement, on the stack of the thread that runs it. While it is planned, the host can be asked
// for something, such as a table of its catalog, and can take long to answer. There is no query yet that
// Session::Cancel() could stop. It finds the statement instead.
class ActiveStatement {
 public:
  // Comes before the snapshot of the catalog that the statement reads. Throws if the session or the runtime
  // is closed.
  explicit ActiveStatement(const Session& session);
  ~ActiveStatement();
  ActiveStatement(const ActiveStatement&) = delete;
  ActiveStatement& operator=(const ActiveStatement&) = delete;

  bool cancelled() const noexcept { return context_.cancel().cancelled(); }
  void Check() const;  // throws if cancelled

  // Runs `ask(context)`, a call to the host, and returns its answer. If the statement is cancelled before or
  // meanwhile, it throws that, whatever the host returned or threw.
  template <class F>
  auto AskHost(F ask) const {
    Check();
    const Asking asking(*this);
    try {
      auto answer = ask(context_);
      Check();
      return answer;
    } catch (...) {
      Check();
      throw;
    }
  }

  // Runs all of a statement that only reads. Whether it was cancelled is decided at its end, also if that is
  // an error. One that writes decides it when it publishes instead.
  template <class F>
  static auto Read(const Session& session, F run) {
    ActiveStatement statement(session);
    try {
      auto result = run(statement);
      statement.Finish();
      return result;
    } catch (...) {
      statement.Finish();
      throw;
    }
  }

 private:
  friend class ActiveStatements;
  // While the host is asked on this thread. A statement that it plans to find its answer belongs to this one.
  class Asking {
   public:
    explicit Asking(const ActiveStatement& statement) noexcept;
    ~Asking();
    Asking(const Asking&) = delete;
    Asking& operator=(const Asking&) = delete;

   private:
    const ActiveStatement* previous_;
  };
  void Leave() noexcept;
  void Finish();  // ends the statement, or throws if it was cancelled before

  ActiveStatements& all_;
  const SessionState* const session_;
  ActiveStatement *previous_ = nullptr, *next_ = nullptr;
  bool listed_ = false;
  CancelSource cancel_;
  const BindContext context_;
  CancelCallback with_outer_;
};
}  // namespace quixote::detail
