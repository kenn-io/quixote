// SPDX-License-Identifier: MIT
// The CancelToken that `open` of a table source and of a scalar function gets: it is cancelled once nobody
// needs the rows, also while `open` still runs, and not after the source or the function has ended.
#include <atomic>
#include <functional>
#include <iostream>
#include <latch>
#include <memory>
#include <mutex>
#include <optional>
#include <semaphore>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "array_fixture.h"
#include "check.h"
#include "quixote/error.h"
#include "quixote/query.h"
#include "quixote/sql.h"
#include "runtime_factory.h"

using namespace quixote;

namespace {
const Schema kNumbers{{{"n", Type::Int64, false, {}}}, {}};

struct Source : BatchSource {
  explicit Source(std::function<std::optional<Batch>(int)> next, std::function<void()> stop = [] {})
      : next(std::move(next)), stop(std::move(stop)) {}
  const Schema& schema() const override { return kNumbers; }
  std::optional<Batch> Next() override { return next(calls++); }
  void RequestCancel() noexcept override { stop(); }
  std::function<std::optional<Batch>(int)> next;
  std::function<void()> stop;
  int calls = 0;
};
struct Evaluator : FunctionEvaluator {
  explicit Evaluator(std::function<Batch(const Batch&)> evaluate, std::function<void()> stop = [] {})
      : evaluate(std::move(evaluate)), stop(std::move(stop)) {}
  Batch Evaluate(const Batch& arguments) override { return evaluate(arguments); }
  void RequestCancel() noexcept override { stop(); }
  std::function<Batch(const Batch&)> evaluate;
  std::function<void()> stop;
};
std::optional<Batch> OneRow(int call) {
  if (call) return {};
  return FixtureBatch(kNumbers, {{1}});
}
[[noreturn]] void Stop() { throw EngineError(ErrorCode::Cancelled, "stopped"); }

// Waits until the token is cancelled, as a client does that hands the token on. Hangs if nobody cancels it.
void WaitFor(const CancelToken& token) {
  std::latch told{1};
  const auto connection = token.OnCancel([&] { told.count_down(); });
  told.wait();
  CHECK(token.cancelled());
}

// A session with a table `one` of one row, a source `host_t` and a function `host_f`. The test says what
// they do when they open.
struct Fixture {
  std::shared_ptr<Runtime> runtime = MakeTestRuntime({4, 4, 256 << 20});
  Session session{runtime, 32 << 20};
  std::function<std::shared_ptr<BatchSource>(const CancelToken&)> source;
  std::function<std::shared_ptr<FunctionEvaluator>(const CancelToken&)> function;
  Fixture() {
    session.RegisterTable("one", Table::FromBatches(kNumbers, {FixtureBatch(kNumbers, {{1}})}));
    session.RegisterQuery("host_t", session.FromSource(kNumbers, [this](const ScanRequest& r) { return source(r.cancel); }));
    session.RegisterFunction("host_f", {.arguments = {Type::Int64}, .result = Type::Int64,
                                        .open = [this](const CallRequest& r) { return function(r.cancel); }});
  }
  void Idle() const {
    CHECK(runtime->stats().active_reserved_bytes == 0 && runtime->stats().working_live_bytes == 0);
  }
};
const char* const kBoth[] = {"SELECT n FROM host_t", "SELECT host_f(n) FROM one"};

template <class F>
ErrorCode Fails(F run) {
  try { run(); }
  catch (const EngineError& error) { return error.code(); }
  throw std::runtime_error("expected an error");
}

// `open` waits for a server that never answers. Before there was a token, only a timeout ended this.
void ACancelReachesARunningOpen() {
  for (const std::string sql : kBoth) {
    for (const bool closing : {false, true}) {
      Fixture f;
      std::latch opening{1};
      std::atomic<int> told{0};
      const auto wait = [&](const CancelToken& token) {
        CHECK(!token.cancelled());
        opening.count_down();
        WaitFor(token);
        ++told;
        Stop();
      };
      f.source = [&](const CancelToken& token) -> std::shared_ptr<BatchSource> { wait(token); return {}; };
      f.function = [&](const CancelToken& token) -> std::shared_ptr<FunctionEvaluator> { wait(token); return {}; };
      auto stream = f.session.Sql(sql).Stream();
      std::optional<ErrorCode> code;
      std::thread reader;
      if (closing) {
        opening.wait();
        stream.Close();
      } else {
        reader = std::thread([&] { code = Fails([&] { (void)stream.Next(); }); });
        opening.wait();
        f.session.Cancel();
        reader.join();
        CHECK(code == ErrorCode::Cancelled);
        stream.Close();
      }
      CHECK(told == 1);
      f.Idle();
    }
  }
}

// The query is over at once, but RequestCancel() finds neither a source nor an evaluator any more.
void AnOpenThatCancelsItselfIsTold() {
  for (const std::string sql : kBoth) {
    Fixture f;
    CancelToken kept;
    std::atomic<int> told{0};
    CancelCallback callback;
    const auto cancel = [&](const CancelToken& token) {
      kept = token;
      callback = token.OnCancel([&] { ++told; });
      f.session.Cancel();
    };
    f.source = [&](const CancelToken& token) { cancel(token); return std::make_shared<Source>(OneRow); };
    f.function = [&](const CancelToken& token) {
      cancel(token);
      return std::make_shared<Evaluator>([](const Batch& arguments) { return arguments; });
    };
    CHECK(Fails([&] { f.session.Sql(sql).Collect(); }) == ErrorCode::Cancelled);
    CHECK(kept.cancelled() && told == 1);
    f.Idle();
  }
}

// What the host has given the token to goes on otherwise, although the query is over.
void AFailureOfTheHostIsACancelToo() {
  for (const std::string sql : kBoth) {
    for (const bool opening : {true, false}) {
      Fixture f;
      std::atomic<int> told{0};
      CancelCallback callback;
      const auto open = [&](const CancelToken& token) {
        callback = token.OnCancel([&] { ++told; });
        if (opening) throw std::runtime_error("worker went away");
      };
      f.source = [&](const CancelToken& token) {
        open(token);
        return std::make_shared<Source>([](int) -> std::optional<Batch> { throw std::runtime_error("worker went away"); });
      };
      f.function = [&](const CancelToken& token) {
        open(token);
        return std::make_shared<Evaluator>([](const Batch&) -> Batch { throw std::runtime_error("worker went away"); });
      };
      std::string message;
      try { f.session.Sql(sql).Collect(); }
      catch (const std::runtime_error& error) { message = error.what(); }
      CHECK(message == "worker went away" && told == 1);
      f.Idle();
    }
  }
}

// Nobody cancels here. The first row is enough for the LIMIT, and by then the host works on the next ones.
void ALimitIsACancelToo() {
  for (const std::string from : {"host_t", "(SELECT host_f(n) AS n FROM endless)"}) {
    Fixture f;
    std::latch working{1};
    std::atomic<int> told{0};
    const auto more = [&](const CancelToken& token) {
      working.count_down();
      WaitFor(token);
      ++told;
      Stop();
    };
    f.source = [&](const CancelToken& token) {
      return std::make_shared<Source>([&, token](int call) {
        if (call) more(token);
        return OneRow(call);
      });
    };
    f.function = [&](const CancelToken& token) {
      return std::make_shared<Evaluator>([&, token, calls = 0](const Batch& arguments) mutable {
        if (calls++) more(token);
        return arguments;
      });
    };
    f.session.RegisterQuery("endless", f.session.FromSource(kNumbers, [](const ScanRequest&) {
      return std::make_shared<Source>([](int) { return OneRow(0); });
    }));
    // Holds the first row back until the host works on more. A real function must not wait like this.
    f.session.RegisterFunction("gate", {{Type::Int64}, Type::Int64, [&](const CallRequest&) {
      return std::make_shared<Evaluator>([&](const Batch& arguments) {
        working.wait();
        return arguments;
      });
    }});
    CHECK(f.session.Sql("SELECT * FROM (SELECT gate(n) AS n FROM " + from + ") WHERE n > 0 LIMIT 1").Collect().num_rows() == 1);
    CHECK(told == 1);
    f.Idle();
  }
}

// The table fails while the function still connects.
void AFailureElsewhereReachesARunningOpen() {
  Fixture f;
  std::latch opening{1};
  std::atomic<int> told{0};
  f.function = [&](const CancelToken& token) -> std::shared_ptr<FunctionEvaluator> {
    opening.count_down();
    WaitFor(token);
    ++told;
    Stop();
  };
  f.session.RegisterQuery("fails", f.session.FromSource(kNumbers, [&](const ScanRequest&) {
    return std::make_shared<Source>([&](int call) {
      if (!call) return OneRow(call);
      opening.wait();
      throw std::runtime_error("the table failed");
    });
  }));
  std::string message;
  try { f.session.Sql("SELECT host_f(n) FROM fails").Collect(); }
  catch (const std::runtime_error& error) { message = error.what(); }
  CHECK(message == "the table failed" && told == 1);
  f.Idle();
}

// Whoever watches only the token of a source or a function that is open hears it as well, and before
// RequestCancel().
void TheTokenComesBeforeRequestCancel() {
  for (const std::string sql : kBoth) {
    Fixture f;
    std::latch reading{1};
    std::atomic<int> requests{0};
    const auto stop = [&](const CancelToken& token) {
      return [&requests, token] { requests += token.cancelled() ? 1 : 100; };
    };
    f.source = [&](const CancelToken& token) {
      return std::make_shared<Source>([&, token](int) -> std::optional<Batch> {
        reading.count_down();
        WaitFor(token);
        Stop();
      }, stop(token));
    };
    f.function = [&](const CancelToken& token) {
      return std::make_shared<Evaluator>([&, token](const Batch&) -> Batch {
        reading.count_down();
        WaitFor(token);
        Stop();
      }, stop(token));
    };
    std::optional<ErrorCode> code;
    std::thread reader([&] { code = Fails([&] { f.session.Sql(sql).Collect(); }); });
    reading.wait();
    f.session.Cancel();
    reader.join();
    CHECK(code == ErrorCode::Cancelled && requests == 1);
    f.Idle();
  }
}

// A token belongs to one execution, and to the time in which its source or function is in use.
void NothingElseCancelsAToken() {
  for (const std::string sql : kBoth) {
    Fixture f;
    std::mutex mutex;
    std::vector<CancelToken> tokens;
    std::atomic<int> told{0};
    std::vector<CancelCallback> callbacks;
    const auto keep = [&](const CancelToken& token) {
      std::lock_guard lock(mutex);
      tokens.push_back(token);
      callbacks.push_back(token.OnCancel([&] { ++told; }));
    };
    // Both go away as soon as they have ended, which the test waits for.
    std::counting_semaphore<> gone{0};
    const auto going = [&] { return std::shared_ptr<void>(nullptr, [&](void*) { gone.release(); }); };
    f.source = [&](const CancelToken& token) {
      keep(token);
      return std::make_shared<Source>([end = going()](int call) { return OneRow(call); });
    };
    f.function = [&](const CancelToken& token) {
      keep(token);
      return std::make_shared<Evaluator>([end = going()](const Batch& arguments) { return arguments; });
    };
    const auto query = f.session.Sql(sql);
    CHECK(query.Collect().num_rows() == 1 && query.Collect().num_rows() == 1);
    CHECK(tokens.size() == 2);
    gone.acquire();
    gone.acquire();
    // The host's part of this query is over when the rest of it is cancelled.
    std::latch waiting{1};
    f.session.RegisterQuery("endless", f.session.FromSource(kNumbers, [&](const ScanRequest& request) {
      return std::make_shared<Source>([&, token = request.cancel](int) -> std::optional<Batch> {
        waiting.count_down();
        WaitFor(token);
        Stop();
      });
    }));
    std::optional<ErrorCode> code;
    std::thread reader([&] { code = Fails([&] { f.session.Sql(sql + " UNION ALL SELECT n FROM endless").Collect(); }); });
    waiting.wait();
    gone.acquire();
    f.session.Cancel();
    reader.join();
    CHECK(code == ErrorCode::Cancelled && tokens.size() == 3 && told == 0);
    for (const auto& token : tokens) CHECK(!token.cancelled());
    f.Idle();
  }
}

void ACancelOfOneExecutionLeavesTheOtherAlone() {
  for (const std::string sql : kBoth) {
    Fixture f;
    std::latch both{2}, closing{1}, release{1};
    std::atomic<int> cancelled{0};
    const auto wait = [&](const CancelToken& token) {
      const auto connection = token.OnCancel([&] {
        if (!cancelled++) closing.count_down();
      });
      both.count_down();
      release.wait();
      if (token.cancelled()) Stop();
    };
    f.source = [&](const CancelToken& token) { wait(token); return std::make_shared<Source>(OneRow); };
    f.function = [&](const CancelToken& token) {
      wait(token);
      return std::make_shared<Evaluator>([](const Batch& arguments) { return arguments; });
    };
    const auto query = f.session.Sql(sql);
    auto closed = query.Stream(), kept = query.Stream();
    both.wait();
    // Close() tells the token first and then waits for `open`.
    std::thread closer([&] { closed.Close(); });
    closing.wait();
    release.count_down();
    closer.join();
    const auto batch = kept.Next();
    CHECK(batch && batch->num_rows() == 1 && !kept.Next());
    CHECK(cancelled == 1);
    kept.Close();
    f.Idle();
  }
}
}  // namespace

int main() {
  const std::pair<const char*, void (*)()> tests[]{
      {"open", ACancelReachesARunningOpen},
      {"itself", AnOpenThatCancelsItselfIsTold},
      {"own failure", AFailureOfTheHostIsACancelToo},
      {"limit", ALimitIsACancelToo},
      {"failure", AFailureElsewhereReachesARunningOpen},
      {"order", TheTokenComesBeforeRequestCancel},
      {"nothing else", NothingElseCancelsAToken},
      {"one execution", ACancelOfOneExecutionLeavesTheOtherAlone},
  };
  int failed = 0;
  for (const auto& [name, test] : tests) {
    try { test(); }
    catch (const std::exception& error) {
      std::cerr << name << ": " << error.what() << '\n';
      ++failed;
    }
  }
  return failed;
}
