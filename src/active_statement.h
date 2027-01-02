// SPDX-License-Identifier: MIT
#pragma once
#include <exception>
#include <mutex>
#include <utility>

#include "cancel_token.h"
#include "quixote/bind_context.h"
#include "place.h"
#include "stack_guard.h"

namespace quixote::detail {
class ActiveStatement;
struct SessionState;
struct StatementReads;

// The SQL statements of a runtime that are planned or executed now.
class ActiveStatements {
 public:
  // While this is held, no statement starts or ends.
  [[nodiscard]] std::unique_lock<std::mutex> Lock() noexcept { return std::unique_lock(mutex_); }
  // Cancels the statements of `session`, or all of them if it is null. Needs the lock.
  void CancelLocked(const SessionState* session, CancelledTokens& to_tell) noexcept;

 private:
  friend class ActiveStatement;
  std::mutex mutex_;
  ActiveStatement* first_ = nullptr;
};

// While it lives, a statement that this thread begins is cancelled together with `token`, which has to live as long. For a
// caller that can cancel what it does here alone, and not all that the session does. It says nothing about the queries that
// were planned meanwhile.
class CancelledWith {
 public:
  // With null, nothing outside cancels it.
  explicit CancelledWith(const CancelToken* token) noexcept;
  ~CancelledWith();
  CancelledWith(const CancelledWith&) = delete;
  CancelledWith& operator=(const CancelledWith&) = delete;

 private:
  const CancelToken* const previous_;
};

// One SQL statement, on the stack of the thread that runs it. While it is planned, the host can be asked
// for something, such as a table of its catalog, and can take long to answer. There is no query yet that
// Session::Cancel() could stop. It finds the statement instead.
class ActiveStatement {
 public:
  // Comes before the text is parsed and before the snapshot of the catalog that the statement reads. Throws if
  // the session or the runtime is closed. Each statement of a script is part of `script`.
  explicit ActiveStatement(const Session& session, const ActiveStatement* script = nullptr,
                           const CancelToken& extra = {});
  ~ActiveStatement();
  ActiveStatement(const ActiveStatement&) = delete;
  ActiveStatement& operator=(const ActiveStatement&) = delete;

  const Session& session() const noexcept { return context_.session(); }
  const CancelToken& token() const noexcept { return context_.cancel(); }
  bool cancelled() const noexcept { return token().cancelled(); }
  // Throws if cancelled. That needs no memory, which can be why somebody cancels.
  void Check() const;
  // Ends the statement, or throws if it was cancelled before.
  void Finish();

  // What this statement reads while it is planned, or the statement around it: one that the host plans to find an
  // answer, on the same thread and session, shares that. Null if neither is being planned.
  StatementReads* Reads() const noexcept;
  // From now on, this statement and those inside of it share nothing with a statement around it, also when it runs.
  void ReadAlone() const noexcept { reads_alone_ = true; }
  // Sets the first of these, and returns what it was.
  StatementReads* SetReads(StatementReads* reads) const noexcept { return std::exchange(reads_, reads); }

  // Runs `ask(context)`, a call to the host, and returns its answer. If the statement is cancelled before or
  // meanwhile, it throws that, whatever the host returned or threw.
  template <class F>
  auto AskHost(F ask) const {
    Check();
    const Asking asking(this);
    const TextScope none(nullptr);
    return WithCleanup([&] {
      auto answer = [&] {
        try { return ask(context_); }
        catch (...) {
          host_error_ = std::current_exception();
          throw;
        }
      }();
      Check();
      return answer;
    }, [&] { Check(); });
  }
  // Runs a call to the host that is no part of any statement on this thread, such as a commit. What the host plans inside
  // of it reads a moment of its own, and is not cancelled together with the statement that ends here.
  template <class F>
  static void OnItsOwn(F call) {
    const Asking asking(nullptr);
    const CancelledWith alone(nullptr);
    call();
  }
  // Throws what the host has thrown when it was asked, if it did. The planner can try something else after an error,
  // such as another type. It must not do that after an error of the host, which would be asked again.
  void CheckHost() const { if (host_error_) std::rethrow_exception(host_error_); }

  // Plans something as one statement. Whether it was cancelled is decided at its end, also if that is an error,
  // which can have come from the cancel.
  template <class F>
  static auto Plan(const Session& session, F plan) {
    ActiveStatement statement(session);
    return WithCleanup([&] {
      auto result = plan(statement);
      statement.Finish();
      return result;
    }, [&] { statement.Finish(); });
  }

 private:
  friend class ActiveStatements;
  // While the host is asked on this thread. A statement that it plans to find its answer belongs to this one, if any.
  class Asking {
   public:
    explicit Asking(const ActiveStatement* statement) noexcept;
    ~Asking();
    Asking(const Asking&) = delete;
    Asking& operator=(const Asking&) = delete;

   private:
    const ActiveStatement* previous_;
  };
  void Leave() noexcept;

  ActiveStatements& all_;
  const SessionState* const session_;
  ActiveStatement *previous_ = nullptr, *next_ = nullptr;
  bool listed_ = false;
  CancelSource cancel_;
  const BindContext context_;
  CancelCallback with_outer_;
  CancelCallback with_extra_;
  const ActiveStatement* const asked_by_;  // The statement whose question to the host this one helps to answer.
  mutable StatementReads* reads_ = nullptr;
  mutable bool reads_alone_ = false;
  mutable std::exception_ptr host_error_;
};
}  // namespace quixote::detail
