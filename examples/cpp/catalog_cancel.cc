// SPDX-License-Identifier: MIT
#include <quixote/error.h>
#include <quixote/sql.h>
#include <chrono>
#include <condition_variable>
#include <iostream>
#include <latch>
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
    asked.count_down();
    if (!request.WaitForAnswer(30s)) throw std::runtime_error("no answer from the catalog server");
    // With an answer, this would return a query of `context.session()`, for example from FromSource().
    return std::nullopt;
  }
  std::latch asked{1};
};

int main() {
  Session session(Runtime::Make({2, 1, 64 * 1024 * 1024}), 16 * 1024 * 1024);
  const auto catalog = std::make_shared<RemoteCatalog>();
  session.RegisterCatalog("remote", catalog);

  // Stands for a user who presses Cancel while the statement waits for the server.
  std::thread user([&] {
    catalog->asked.wait();
    session.Cancel();
  });
  try {
    (void)session.Sql("SELECT * FROM remote.public.orders");
  } catch (const EngineError& error) {
    if (error.code() == ErrorCode::Cancelled) std::cout << "cancelled\n";
  }
  user.join();
}
