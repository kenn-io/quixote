// SPDX-License-Identifier: MIT
#pragma once
#include <atomic>
#include <mutex>
#include <optional>
#include <version>
#ifdef __cpp_lib_jthread
#include <stop_token>
#endif

namespace quixote {
class Session;
}
namespace quixote::detail {
class ActiveStatement;

// The SQL statements of a session that are planned or executed now.
class ActiveStatements {
 public:
  // Cancels the statements that are here when it is called, and tells the host. Callbacks of the host run
  // on this thread and without a lock. If two threads cancel at once, one of them can return while the
  // other still runs a callback, but every statement is cancelled by then.
  void Cancel() noexcept;

 private:
  friend class ActiveStatement;
  std::mutex mutex_;  // guards the list, and `told_` of its members
  ActiveStatement* first_ = nullptr;
};

// One SQL statement, on the stack of the thread that runs it. While it is planned, the host can be asked
// for something, such as a table of its catalog, and can take long to answer. There is no query yet that
// Cancel() could stop. It finds the statement instead.
class ActiveStatement {
 public:
  // Comes before the snapshot of the catalog that the statement reads. Session::Close() closes the catalog
  // and then cancels, so a statement either is found here or has no host to ask.
  explicit ActiveStatement(const Session& session);
  ~ActiveStatement();
  ActiveStatement(const ActiveStatement&) = delete;
  ActiveStatement& operator=(const ActiveStatement&) = delete;

  bool cancelled() const noexcept {
    for (auto* s = this; s; s = s->outer_)
      if (s->cancelled_) return true;
    return false;
  }
  void Check() const;  // throws if cancelled
  // Ends the statement, or throws if it was cancelled before.
  void Finish();

  // Runs a function of the host and returns its answer. If the statement is cancelled before or meanwhile,
  // it throws that, whatever the host returned or threw.
  template <class F>
  auto AskHost(F ask) const {
    Check();
    const Asking asking(*this);
    try {
      auto answer = ask();
      Check();
      return answer;
    } catch (...) {
      Check();
      throw;
    }
  }
#ifdef __cpp_lib_jthread
  // For the host, to hear about a cancel while it is asked.
  std::stop_token stop_token() const noexcept { return stop_.get_token(); }
#endif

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

  ActiveStatements& all_;
  const ActiveStatement* const outer_;
  ActiveStatement *previous_ = nullptr, *next_ = nullptr;
  bool listed_ = false;
  std::atomic<bool> cancelled_{false};
#ifdef __cpp_lib_jthread
  bool told_ = false;
  std::stop_source stop_;
  struct Forward {
    std::stop_source to;
    void operator()() noexcept { to.request_stop(); }
  };
  std::optional<std::stop_callback<Forward>> from_outer_;
#endif
};
}  // namespace quixote::detail
