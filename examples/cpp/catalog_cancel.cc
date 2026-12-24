// SPDX-License-Identifier: MIT
#include <quixote/error.h>
#include <quixote/sql.h>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <exception>
#include <iostream>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string_view>
#include <thread>

using namespace quixote;
using namespace std::chrono_literals;

// A request to a catalog server. This server never answers.
class Request {
 public:
  bool WaitForAnswer(std::chrono::seconds timeout) {
    std::unique_lock lock(mutex_);
    changed_.wait_for(lock, timeout, [&] { return answered_ || aborted_; });
    return answered_;
  }
  void Abort() {
    {
      std::lock_guard lock(mutex_);
      aborted_ = true;
    }
    changed_.notify_all();
  }

 private:
  std::mutex mutex_;
  std::condition_variable changed_;
  bool answered_ = false, aborted_ = false;
};

class RemoteCatalog : public Catalog {
 public:
  std::optional<Query> ResolveTable(const BindContext& context, std::string_view, std::string_view) override {
    Request request;
    // Ends the wait below if the statement is cancelled. After this line the callback cannot outlive the
    // request, because `on_cancel` is destroyed first.
    const auto on_cancel = context.cancel().OnCancel([&] { request.Abort(); });
    Announce();
    // After a cancel, the statement ends as cancelled whatever this throws.
    if (!request.WaitForAnswer(30s)) throw std::runtime_error("no answer from the catalog server");
    // With an answer, this would return a query of `context.session()`, for example from FromSource().
    return std::nullopt;
  }
  void Announce() {
    asked = true;
    asked.notify_all();
  }
  std::atomic<bool> asked{false};
};

int main() {
  Session session(Runtime::Make({2, 1, 64 * 1024 * 1024}), 16 * 1024 * 1024);
  const auto catalog = std::make_shared<RemoteCatalog>();
  session.RegisterCatalog("remote", catalog);

  // Stands for a user who presses Cancel while the statement waits for the server.
  std::thread user([&] {
    catalog->asked.wait(false);
    session.Cancel();
  });
  bool cancelled = false;
  try {
    (void)session.Sql("SELECT * FROM remote.public.orders");
    std::cerr << "expected a cancel\n";
  } catch (const EngineError& error) {
    cancelled = error.code() == ErrorCode::Cancelled;
    if (!cancelled) std::cerr << error.what() << '\n';
  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
  }
  // The statement can have failed before it asked the catalog. The thread must not wait for ever then.
  catalog->Announce();
  user.join();
  if (!cancelled) return 1;
  std::cout << "cancelled\n";
}
