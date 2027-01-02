// SPDX-License-Identifier: MIT
#pragma once
#include <chrono>
#include <condition_variable>
#include <functional>
#include <memory>
#include <mutex>
#include <random>
#include <stdexcept>
#include <thread>
#include <vector>

#include "executor.h"
#include "join.h"
#include "pipeline.h"
#include "query.h"
#include "quixote/query.h"
#include "runtime.h"
#include "shared_subplan.h"

// The CPU and I/O threads of a runtime, for tests of who wakes whom. Tasks wait here until the test runs them, each one step of
// one context, in an order that a seed determines. If none is left and the query has not finished, a wake is missing.
// So a test needs no clock to find that out, and with one thread it can repeat it.
//
//   auto [runtime, order] = ChosenOrder::Make({5, 1, 256 << 20});
//   Session session(runtime, 128 << 20);
//   order->Seed(seed);
//   auto stream = session.Sql(sql).Stream();
//   CHECK(order->waiting() == 5);  // Over a single small table a query has only one context.
//   order->TakeAll(stream);  // Throws if the query stands still.
//
// A missing wake rarely ends in a query that stands still, since the next wake often comes for another reason. Until then,
// somebody only sleeps beside work, which costs time and stays unseen. A test finds that with this question: whenever all
// threads sleep, one more wake must find nothing to do. If you change who wakes whom, ask it for queries that come there:
//
//   for (uint64_t seed = 0; seed < 20; ++seed) {
//     order->Seed(seed);
//     CHECK(order->RunForASlowCaller(session, session.Sql(sql), 128 << 20) == rows);  // Throws if a wake was missing.
//   }
//
// All threads sleep often if the caller is slow, so this one takes rows only then. Check first that the test fails without the
// wake that you have in mind. If it does not, the queries do not come there: try small steps (ReadAheadSettings().step_rows),
// more threads that run steps, or little memory. A test with a pipeline of its own calls OneMoreWake() itself.
//
// Reads and writes of files are steps like all others. Calls of the application run on threads of their own. A query with
// such calls can still go on when no task is left here, so its test has to know when they have ended. If its calls never wait
// for anything, it can make them steps too, with Calls::AreSteps.
class ChosenOrder : public quixote::detail::Executor {
 public:
  enum class Calls { HaveThreads, AreSteps };
  explicit ChosenOrder(std::size_t contexts) : contexts_(contexts) {}

  // A runtime with this executor, which the runtime owns.
  static std::pair<std::shared_ptr<quixote::Runtime>, ChosenOrder*> Make(quixote::RuntimeOptions options, Calls calls = Calls::HaveThreads) {
    static thread_local ChosenOrder* made;
    std::unique_ptr<Executor> (*call_threads)() = quixote::detail::MakeWaitingThreads;
    if (calls == Calls::AreSteps)
      call_threads = []() -> std::unique_ptr<Executor> { return std::make_unique<Others>(*made, Kind::Call, SIZE_MAX); };
    // Small tables have to use all contexts and divide the build side of a join, as in MakeTestRuntime().
    quixote::detail::PartLimits().rows_per_part = 2;
    quixote::detail::RowsPerContext() = 1;
    auto runtime = quixote::detail::RuntimeAccess::Make(options, [](std::size_t contexts) -> std::unique_ptr<Executor> {
      auto executor = std::make_unique<ChosenOrder>(contexts);
      made = executor.get();
      return executor;
    }, call_threads, [](std::size_t threads) -> std::unique_ptr<Executor> {
      return std::make_unique<Others>(*made, Kind::Io, threads);
    });
    return {std::move(runtime), made};
  }

  void Seed(uint64_t seed) {
    std::lock_guard lock(mutex_);
    random_.seed(seed), stand_random_.seed(~seed), choices_ = 0;
  }
  // All tasks have the same chance, so no context gets far ahead of the others. With this, only one step in `odds` is drawn
  // like that, and between them the newest task runs. Some contexts wait for long then, as on a machine that is busy with
  // other work.
  void LetSomeWait(std::size_t odds) { odds_ = odds; }

  // Runs tasks, on as many threads, until none waits or runs.
  void RunAll(std::size_t threads = 1) {
    std::vector<std::thread> others;
    for (std::size_t i = 1; i < threads; ++i) others.emplace_back([this] { Work(); });
    Work();
    for (auto& other : others) other.join();
  }

  // Called by a step, which stands still meanwhile: runs the steps of the others until none of them can go on. Returns how many.
  std::size_t RunOthers() { return RunSteps(SIZE_MAX); }

  // Runs so many steps on this thread, or fewer if none is left. Returns how many.
  std::size_t RunSteps(std::size_t most) {
    std::size_t steps = 0;
    for (std::unique_lock lock(mutex_); steps < most && !tasks_.empty(); ++steps) {
      Choose(random_() % tasks_.size());
      auto task = std::move(tasks_.back());
      tasks_.pop_back();
      lock.unlock();
      task();
      task = {};
      lock.lock();
    }
    return steps;
  }

  // From now on a thread of its own runs the steps, one after the other, until the runtime ends. So a test can call what waits
  // for a query, such as Query::Collect(). The last one to hold the runtime must not be a step.
  void RunByItself(quixote::Runtime& runtime) {
    runs_ = std::thread([this, binding = quixote::detail::SessionBinding{{std::shared_ptr<void>(), &runtime}, {}}] {
      for (std::unique_lock lock(mutex_);;) {
        rests_ = tasks_.empty();
        changed_.notify_all();
        changed_.wait(lock, [&] { return closed_ || !tasks_.empty(); });
        rests_ = false;
        if (closed_) return;
        lock.unlock();
        // The first step of a query is there. Once all of them are, nothing but the seed says which comes first.
        while (quixote::detail::RuntimeAccess::HandsOverSteps(binding)) std::this_thread::yield();
        Work();
        lock.lock();
      }
    });
  }
  // Waits until that thread has nothing to do. A query can have its result before its last step has ended.
  void Rest() {
    std::unique_lock lock(mutex_);
    changed_.wait(lock, [&] { return rests_ && tasks_.empty(); });
  }

  // For stands_at_wakes.h. The order whose step runs on this thread, or nullptr.
  static ChosenOrder* Current() noexcept { return current_; }
  void StandAtWakes(std::size_t odds) {
    std::lock_guard lock(mutex_);
    stand_odds_ = odds;
  }
  // Whether the seed says that somebody stands still now.
  bool StandsNow() {
    std::lock_guard lock(mutex_);
    return stand_odds_ && stand_random_() % stand_odds_ == 0;
  }

  // Keeps back the reads and writes that steps hand over. So a test sees what the others do meanwhile.
  void HoldIo() {
    std::lock_guard lock(mutex_);
    holds_io_ = true;
  }
  // Lets those go that have been kept back so far, and returns how many. Those after them wait again.
  std::size_t LetIoGo() {
    std::lock_guard lock(mutex_);
    for (auto& task : held_) tasks_.push_back(std::move(task));
    changed_.notify_all();
    return std::exchange(held_, {}).size();
  }

  // Called when a step hands over a read or a write (false), and again when that begins (true). With one thread the step has
  // ended by then.
  std::function<void(bool)> on_io;

  // How many tasks wait. Before the first one has run, that is the number of contexts of the query that has begun.
  std::size_t waiting() {
    std::lock_guard lock(mutex_);
    return tasks_.size();
  }

  // A number that stands for which tasks have been chosen since Seed(), and among how many. The same seed gives the same one, if
  // the thread that waits for a result takes it after Rest().
  uint64_t choices() {
    std::lock_guard lock(mutex_);
    return choices_;
  }

  // How many tasks have begun so far.
  std::size_t steps() {
    std::lock_guard lock(mutex_);
    return steps_;
  }

  // Runs a query to its end, for which it needs no more news from outside.
  void RunToEnd(quixote::detail::QueryState& query, std::size_t threads = 1) {
    RunAll(threads);
    if (!query.WaitFor(std::chrono::milliseconds(0))) {
      query.Cancel();
      RunAll();
      throw std::runtime_error("the query stands still");
    }
    query.Wait();
  }

  // Called when all threads sleep. One more wake must find nothing to do: each context looks once and sleeps again. One that
  // finds something comes a second time.
  void OneMoreWake(quixote::detail::QueryState& query) {
    const auto before = steps();
    query.Wake();
    RunAll();
    if (steps() - before > contexts_) throw std::runtime_error("somebody slept beside work");
  }

  // Runs a query for a caller that takes rows only when all threads sleep, and calls OneMoreWake() each time. Returns how many
  // rows it had. `limit` is the memory of the query.
  uint64_t RunForASlowCaller(quixote::Session& session, const quixote::Query& query, uint64_t limit, std::size_t threads = 1) {
    using namespace quixote::detail;
    const auto output = std::make_shared<OutputState>();
    auto plan = PrepareQuery(QueryAccess::Data(query), output, false, contexts_, limit);
    const auto state = RuntimeAccess::Start(session, std::move(plan.invoke), limit, [output] { output->Fail(); }, contexts_);
    uint64_t rows = 0;
    try {
      for (bool ended = false; !ended;) {
        RunAll(threads);
        OneMoreWake(*state);
        // Nobody goes on before the output has been full.
        for (bool blocked = false; !blocked && !ended;) {
          std::lock_guard lock(output->mutex);
          const auto batch = output->TakeBatch(&blocked);
          if (batch) rows += batch->num_rows();
          ended = !batch;
        }
        if (!ended) state->WakeBusy(true);  // As ResultStream::Next does.
      }
    } catch (...) {
      state->Cancel();
      RunAll();
      throw;
    }
    RunToEnd(*state, threads);  // Throws if there are no more rows because the query has failed, or because all sleep before the end.
    return rows;
  }

  // Takes all batches of a result and returns how many rows they have.
  uint64_t TakeAll(quixote::ResultStream& stream, std::size_t threads = 1) {
    for (uint64_t rows = 0;;) {
      RunAll(threads);
      if (!stream.WaitFor(std::chrono::milliseconds(0))) {
        quixote::detail::QueryAccess::CancelHandle(stream)();
        RunAll();
        throw std::runtime_error("the query stands still");
      }
      const auto batch = stream.Next();
      if (!batch) {
        RunAll();
        return rows;
      }
      rows += batch->num_rows();
    }
  }

  bool Submit(std::function<void()> task) override { return Add(std::move(task), Kind::Cpu); }
  std::size_t capacity() const noexcept override { return contexts_; }
  std::size_t metadata_bytes() const noexcept override { return sizeof(*this); }
  bool IsWorker() const noexcept override { return works_ == Kind::Cpu; }
  void Drain() override { RunAll(); }
  void Close() override {
    RunAll();
    {
      std::lock_guard lock(mutex_);
      closed_ = true;
      changed_.notify_all();
    }
    if (runs_.joinable()) runs_.join();
  }

 private:
  enum class Kind { None, Cpu, Io, Call };
  // The runtime destroys it before the ChosenOrder.
  class Others : public quixote::detail::Executor {
   public:
    Others(ChosenOrder& order, Kind kind, std::size_t threads) : order_(order), kind_(kind), threads_(threads) {}
    bool Submit(std::function<void()> task) override { return order_.Add(std::move(task), kind_); }
    std::size_t capacity() const noexcept override { return threads_; }
    std::size_t metadata_bytes() const noexcept override { return sizeof(*this); }
    bool IsWorker() const noexcept override { return works_ == kind_; }
    void Drain() override { order_.RunAll(); }
    void Close() override { order_.RunAll(); }

   private:
    ChosenOrder& order_;
    const Kind kind_;
    const std::size_t threads_;
  };

  void Choose(std::size_t at) {
    choices_ = (choices_ * 1000003 + tasks_.size()) * 1000003 + at;
    std::swap(tasks_[at], tasks_.back());
  }

  bool Add(std::function<void()> task, Kind kind) {
    struct LetOthersLook {
      ~LetOthersLook() { if (!current_) std::this_thread::yield(); }  // Who runs the steps must not count on a fast caller.
    } const after;
    std::lock_guard lock(mutex_);
    if (closed_) return false;
    if (kind == Kind::Io && on_io) on_io(false);
    auto& tasks = kind == Kind::Io && holds_io_ ? held_ : tasks_;
    tasks.push_back([this, task = std::move(task), kind]() mutable {
      const auto worked = std::exchange(works_, kind);
      const auto current = std::exchange(current_, this);
      if (kind == Kind::Io && on_io) on_io(true);
      task();
      task = {};
      works_ = worked;
      current_ = current;
    });
    changed_.notify_one();
    return true;
  }

  void Work() {
    std::unique_lock lock(mutex_);
    for (;;) {
      changed_.wait(lock, [&] { return !tasks_.empty() || !running_; });
      if (tasks_.empty()) {
        changed_.notify_all();
        return;
      }
      Choose(random_() % odds_ ? tasks_.size() - 1 : random_() % tasks_.size());
      auto task = std::move(tasks_.back());
      tasks_.pop_back();
      ++running_;
      ++steps_;
      lock.unlock();
      task();
      task = {};
      lock.lock();
      --running_;
    }
  }

  static inline thread_local Kind works_ = Kind::None;
  static inline thread_local ChosenOrder* current_ = nullptr;
  const std::size_t contexts_;
  std::mutex mutex_;
  std::condition_variable changed_;
  std::vector<std::function<void()>> tasks_, held_;
  bool holds_io_ = false;
  std::size_t running_ = 0, steps_ = 0;
  uint64_t choices_ = 0;
  bool closed_ = false;
  std::mt19937_64 random_, stand_random_;
  std::size_t odds_ = 1, stand_odds_ = 0;
  std::thread runs_;
  bool rests_ = false;
};
