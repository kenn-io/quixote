// SPDX-License-Identifier: MIT
#include "array_fixture.h"
#include "batches_source.h"
#include "chosen_order.h"
#include "quixote/query.h"
#include "quixote/sql.h"
#include "give_way.h"
#include "runtime_factory.h"
#include "kernels_ext.h"
#include "pipeline.h"
#include "sort.h"
#include "test_platform.h"
#include "utf8.h"
#include "vendor/arrow/bit_util.h"
#include "window.h"
#include <algorithm>
#include <atomic>
#include <bit>
#include <cmath>
#include <condition_variable>
#include <cstdio>
#include <filesystem>
#include <functional>
#include <future>
#include <latch>
#include <map>
#include <mutex>
#include <numeric>
#include <random>
#include <string_view>
#include <thread>
#include <utility>

using namespace quixote;

void SortBatchesAndCompose(std::size_t workers) {
  auto runtime = MakeTestRuntime({workers, 1, 8 << 20});
  Session session(runtime, 4 << 20);
  const Schema schema{{{"key", Type::Int64, true, {}}, {"value", Type::Decimal128(20, 0), true, {}}}, {}};
  auto query = session.FromTable(Table::FromBatches(schema, {
      FixtureBatch(schema, {{2, {}, 1}, {3, 6, 4}}, 3, true),
      FixtureBatch(schema, {{1, 2, {}}, {5, 7, 8}}, 9, true)}))
      .Sort({{"key"}, {"value", true}});
  auto result = query.Collect();
  CHECK(Values(result) == (std::vector<Cell>{1, 1, 2, 2, {}, {}}));
  CHECK(Values(result, 1) == (std::vector<Cell>{5, 4, 7, 3, 8, 6}));
  CHECK(Values(query.Limit(2).Select({Col("value").Sum()}).Collect()) == (std::vector<Cell>{9}));
  CHECK(query.Explain().find("sort [key asc nulls last, value desc nulls last]") != std::string::npos);
  for (auto limit : {0, 3, 6, 7}) {
    auto top = query.Limit(limit).Collect();
    const auto expected = std::vector<Cell>{5, 4, 7, 3, 8, 6};
    CHECK(Values(top, 1) == std::vector<Cell>(expected.begin(), expected.begin() + std::min(limit, 6)));
  }
  auto stream = query.Stream();
  auto first = stream.Next();
  CHECK(first && first->num_rows() == 6);
  CHECK(!stream.Next());
  CHECK(runtime->stats().active_reserved_bytes == 0);
  CHECK(runtime->stats().working_live_bytes == 0);
}

void TopKSpansOutputBatches() {
  const Schema schema{{{"key", Type::Int64, true, {}}, {"ordinal", Type::Int64, false, {}}}, {}};
  std::vector<Cell> keys, ordinals, expected;
  for (int i = 0; i < 90000; ++i) {
    keys.push_back(i % 3 == 0 ? Cell{} : Cell{i % 3});
    ordinals.push_back(i);
  }
  for (auto key : {Cell{2}, Cell{1}, Cell{}})
    for (size_t i = 0; i < keys.size() && expected.size() < 65537; ++i)
      if (keys[i] == key) expected.push_back(ordinals[i]);
  auto runtime = MakeTestRuntime({4, 1, 32 << 20});
  Session session(runtime, 16 << 20);
  auto query = session.FromTable(Table::FromBatches(schema, {FixtureBatch(schema, {keys, ordinals})}));
  const auto result = query.Sort({{"key", true}}).Limit(expected.size()).Collect();
  CHECK(Values(result, 1) == expected);
}

void CloseSortedStream() {
  const Schema schema{{{"x", Type::Int64, true, {}}}, {}};
  std::vector<Cell> input;
  for (int i = 70000; i > 0; --i) input.push_back(i);
  auto runtime = MakeTestRuntime({1, 1, 16 << 20});
  Session session(runtime, 8 << 20);
  auto stream = session.FromTable(Table::FromBatches(schema, {FixtureBatch(schema, {input})}))
      .Sort({{"x"}}).Stream();
  auto first = stream.Next();
  CHECK(first && first->num_rows() == 32768);
  stream.Close();
  CHECK(runtime->stats().working_live_bytes == 0);
  CHECK(runtime->stats().active_reserved_bytes == 0);
  runtime->Close();
  const auto retained = Values(Table::FromBatches(schema, {*first}));
  CHECK(retained.front() == 1 && retained.back() == 32768);
}

class BlockingSource final : public BatchSource {
 public:
  const Schema& schema() const override { return schema_; }
  std::optional<Batch> Next() override {
    if (!sent_) { sent_ = true; return FixtureBatch(schema_, {{3, 1}}); }
    entered.count_down();
    release.wait();
    throw EngineError(ErrorCode::Cancelled, "source cancelled");
  }
  void RequestCancel() noexcept override { release.count_down(); }
  std::latch entered{1}, release{1};
 private:
  Schema schema_{{{"x", Type::Int64, false, {}}}, {}};
  bool sent_ = false;
};

void CancelAcceptedRead() {
  auto runtime = MakeTestRuntime({1, 1, 8 << 20});
  Session session(runtime, 4 << 20);
  auto source = std::make_shared<BlockingSource>();
  auto query = session.FromSource(source).Sort({{"x"}});
  auto result = std::async(std::launch::async, [&] {
    try { (void)query.Collect(); }
    catch (const EngineError& error) { return error.code() == ErrorCode::Cancelled; }
    return false;
  });
  source->entered.wait();
  session.Cancel();
  CHECK(result.get());
  CHECK(runtime->stats().working_live_bytes == 0);
  CHECK(runtime->stats().active_reserved_bytes == 0);
}

void CollectionHandoffIsFinal() {
  using namespace quixote::detail;
  const Schema schema{{{"x", Type::Int64, false, {}}}, {}};
  auto runtime = MakeTestRuntime({1, 1, 4 << 20});
  Session session(runtime, 1 << 20);
  auto channel = std::make_shared<OutputState>();
  channel->batch = FixtureBatch(schema, {{3, 1}});
  channel->finished = true;
  auto output = std::make_shared<OutputState>();
  auto plan = std::make_shared<BoundPlan>(BindSort(BindInput(schema), {{"x"}}));
  auto invoke = MakeSortPipeline(std::make_shared<Input>(schema, channel), plan, output, true);
  bool sealed = false;
  auto state = RuntimeAccess::Start(session, [&](QueryState& query, std::size_t index) {
    const auto result = invoke(query, index);
    if (!output->table) return result;
    CHECK(Values(*output->table) == (std::vector<Cell>{1, 3}));
    output->table.reset();
    // A wake can race the collector between taking the table and FinishOutput.
    CHECK(invoke(query, index) == InvokeResult::Waiting);
    sealed = !output->table;
    return InvokeResult::Finished;
  });
  state->Wait();
  CHECK(sealed);
}

namespace {
struct EofSubmission {
  std::atomic<bool> reject{false};
};
EofSubmission* eof_submission;
class EofExecutor final : public quixote::detail::Executor {
 public:
  explicit EofExecutor(std::size_t count) : pool_(MakeTestExecutor(count)) {}
  bool Submit(std::function<void()> task) override {
    if (eof_submission->reject.exchange(false)) return false;
    return pool_->Submit(std::move(task));
  }
  std::size_t capacity() const noexcept override { return pool_->capacity(); }
  std::size_t metadata_bytes() const noexcept override { return sizeof(*this) + pool_->metadata_bytes(); }
  bool IsWorker() const noexcept override { return pool_->IsWorker(); }
  void Drain() override { pool_->Drain(); }
  void Close() override { pool_->Close(); }
 private:
  std::unique_ptr<quixote::detail::Executor> pool_;
};
std::unique_ptr<quixote::detail::Executor> MakeEofExecutor(std::size_t count) {
  return std::make_unique<EofExecutor>(count);
}
}  // namespace

void EofWakeCanRunCancellationHook() {
  using namespace quixote::detail;
  EofSubmission submission;
  eof_submission = &submission;
  auto runtime = RuntimeAccess::Make({2, 1, 4 << 20}, MakeEofExecutor);
  Session session(runtime, 1 << 20);
  const Schema schema{{{"x", Type::Int64, false, {}}}, {}};
  auto channel = std::make_shared<OutputState>();
  channel->finished = true;
  auto output = std::make_shared<OutputState>();
  auto plan = std::make_shared<BoundPlan>(BindSort(BindInput(schema), {{"x"}}));
  auto invoke = MakeSortPipeline(std::make_shared<Input>(schema, channel), plan, output, false);
  std::thread::id worker;
  bool eof_hook = false, unlocked = false;
  auto query = RuntimeAccess::Start(RuntimeAccess::Bind(session), [&](QueryState& state, std::size_t index) {
    CHECK(index == 0);
    worker = std::this_thread::get_id();
    submission.reject = true;
    // Empty input reaches EOF without an earlier wake. The EOF wake readies
    // context one; its submission is rejected, and the end of this task runs the hook.
    InvokeResult result;
    do { result = invoke(state, index); } while (result == InvokeResult::Ready);
    return result;
  }, {}, [&] {
    eof_hook = output->finished && std::this_thread::get_id() == worker;
    std::thread probe([&] {
      std::unique_lock lock(output->mutex, std::try_to_lock);
      unlocked = lock.owns_lock();
    });
    probe.join();
    // Avoid wedging the failing test; Fail() would deadlock if the probe failed.
    if (unlocked) output->Fail();
  }, 2, {}, true);
  bool failed = false;
  try { query->Wait(); }
  catch (const EngineError& error) { failed = error.code() == ErrorCode::Internal; }
  CHECK(failed);
  CHECK(eof_hook);
  CHECK(unlocked);
  invoke = {};
  runtime->Close();
  CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
}

struct ScopedSortSteps {
  quixote::detail::SortStepRows saved;
  explicit ScopedSortSteps(quixote::detail::SortStepRows rows)
      : saved(std::exchange(quixote::detail::sort_step_rows, rows)) {}
  ~ScopedSortSteps() { quixote::detail::sort_step_rows = saved; }
};

void IndependentQueryRunsDuringSorting(bool cancel = false, std::size_t after_steps = 4,
                                       bool between_slices = false, bool long_ties = false) {
  using namespace quixote::detail;
  // Four radix slices, but a single output batch. Only ordering can give
  // context one work before the independent query cancels the sort. Long ties
  // are two runs of texts that differ after 700 bytes. One slice takes a whole
  // run, in hundreds of steps.
  ScopedSortSteps steps({.order = 20});
  auto runtime = MakeTestRuntime({1, 1, 64 << 20});
  Session large(runtime, 32 << 20), small(runtime, 1 << 20);
  const GiveWayAtOnce at_once;
  const Schema schema{{{"x", long_ties ? Type::Utf8 : Type::Int64, false, {}}}, {}};
  std::vector<Cell> values;
  for (int i = 10; i > 0; --i) values.push_back(257 * i);
  std::vector<std::string> texts;
  for (int i = 10; i > 0; --i) texts.push_back(std::string(1, "ab"[i % 2]) + std::string(700, 'x') + char('0' + i % 7));
  const auto text_budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 1 << 20);
  const std::array text_columns{MakeStrings(text_budget, texts.size(), 4, [&](std::size_t i) { return StringValue{texts[i]}; })};
  const auto batch = long_ties ? MakeBatch(text_budget, schema, texts.size(), text_columns) : FixtureBatch(schema, {values});
  auto channel = std::make_shared<OutputState>(), output = std::make_shared<OutputState>();
  auto plan = std::make_shared<BoundPlan>(BindSort(BindInput(schema), {{"x"}}));
  auto invoke = MakeSortPipeline(std::make_shared<Input>(schema, channel), plan, output, false,
                                 between_slices || long_ties ? 2 : 1);
  std::shared_ptr<QueryState> independent;
  std::size_t supplied = 0, sorting_steps = 0;
  uint64_t delivered = 0;
  std::string last_text;
  bool saw_output = false, ran_before_output = false;
  auto query = RuntimeAccess::Start(large, [&](QueryState& state, std::size_t index) {
    if (supplied < 8) {
      channel->batch = batch;
      channel->finished = ++supplied == 8;
    } else {
      ++sorting_steps;
    }
    const auto result = invoke(state, index);
    if (output->batch) {
      saw_output = true;
      delivered += output->batch->num_rows();
      for (uint64_t row = 0; long_ties && row < output->batch->num_rows(); ++row) {
        const std::string text(*StringAt(Columns(*output->batch)[0], row));
        CHECK(last_text <= text);
        last_text = text;
      }
      output->batch.reset();
    }
    // Admit a separate query after EOF. One CPU worker must rotate queries.
    // Drive a second context on this same worker. It first accepts work
    // when the sort publishes the first set of radix slices.
    if (!independent && (between_slices ? invoke(state, 1) == InvokeResult::Ready
                                        : sorting_steps == after_steps)) {
      independent = RuntimeAccess::Start(small, [&](QueryState&, std::size_t) {
        ran_before_output = !saw_output;
        if (cancel) large.Cancel();
        return InvokeResult::Finished;
      });
    }
    return result;
  });
  bool cancelled = false;
  try { query->Wait(); }
  catch (const EngineError& error) {
    CHECK(cancel && error.code() == ErrorCode::Cancelled);
    cancelled = true;
  }
  CHECK(cancelled == cancel);
  CHECK(independent);
  independent->Wait();
  invoke = {};
  CHECK(delivered == (cancel ? 0 : 8 * values.size()));
  CHECK(ran_before_output);
  CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
}

void SortStepsBoundComparisonsAndPreserveRows() {
  using namespace quixote::detail;
  auto ledger = std::make_shared<MemoryLedger>();
  auto budget = std::make_shared<QueryBudget>(ledger, 16 << 20);
  BudgetResource resource(budget);
  {
    RowOrder order(&resource);
    constexpr uint64_t count = 300003;
    order.rows.reserve(count);
    for (uint64_t i = 0; i < count; ++i) order.rows.push_back({0, i});
    const auto key = [](uint64_t row) { return row * 48271 % 1009; };
    std::size_t steps = 0;
    bool done;
    do {
      std::size_t comparisons = 0;
      done = order.Step([&](const SortRow& left, const SortRow& right) {
        ++comparisons;
        const auto a = key(left.row), b = key(right.row);
        return a < b || (a == b && left.row < right.row);
      });
      CHECK(comparisons <= 131072);
      CHECK(++steps < count);
    } while (!done);
    CHECK(steps > 1);
    std::vector<bool> seen(count);
    CHECK(order.rows.size() == count);
    for (std::size_t i = 0; i < order.rows.size(); ++i) {
      const auto row = order.rows[i].row;
      CHECK(row < count && !seen[row]);
      seen[row] = true;
      if (i) {
        const auto previous = order.rows[i - 1].row;
        CHECK(key(previous) < key(row) || (key(previous) == key(row) && previous < row));
      }
    }
  }
  CHECK(ledger->stats().working_live_bytes == 0);
}

// Finish slices in reverse order. Ties must still follow the source,
// including those that need another word to break them.
std::size_t FinishKeyOrder(quixote::detail::KeyOrder& order, std::pmr::vector<quixote::detail::SortRow>& rows,
                           std::size_t count, bool parallel, std::size_t* rounds = nullptr) {
  using Status = quixote::detail::KeyOrder::Status;
  std::size_t steps = 1;
  bool ran_slices = false;
  while (true) {
    const auto status = order.Step(rows, parallel);
    if (status == Status::Sorted) break;
    CHECK(status != Status::TooLarge);
    CHECK(++steps < 100 * count);
    if (status == Status::Parallel) {
      if (rounds) ++*rounds;
      CHECK(order.slices() > 1);
      for (std::size_t i = order.slices(); i-- > 0;)
        while (!order.RunSlice(i)) CHECK(++steps < 100 * count);
      ran_slices = true;
    }
  }
  CHECK(ran_slices == parallel);
  CHECK(rows.empty());
  CHECK(order.size() == count);
  return steps;
}

// Sorts shuffled batches of nullable integer, date and wide decimal keys in every
// direction and null placement, and checks each result against a stable
// comparison sort of the same rows. A small quantum makes every pass resume.
void KeyOrderMatchesStableComparisonSort() {
  using namespace quixote::detail;
  const Schema schema{{{"a", Type::Int64, true, {}}, {"d", Type::Date32, true, {}},
                       {"w", Type::Decimal128(30, 0), true, {}}}, {}};
  // Few distinct values in `a` leave long runs for the later keys; `w` is nearly unique.
  std::vector<Batch> batches;
  std::vector<std::vector<std::vector<Cell>>> cells;
  uint64_t state = 88172645463325252ULL;
  const auto next = [&] { state ^= state << 13; state ^= state >> 7; state ^= state << 17; return state; };
  for (std::size_t rows : {1, 0, 509, 129, 513, 65}) {
    std::vector<std::vector<Cell>> columns(3);
    for (std::size_t r = 0; r < rows; ++r) {
      columns[0].push_back(next() % 11 == 0 ? Cell{} : Cell{int64_t(next() % 7) - 3});
      columns[1].push_back(next() % 5 == 0 ? Cell{} : Cell{int64_t(next() % 300) - 150});
      columns[2].push_back(next() % 9 == 0 ? Cell{} : Cell{int64_t(next())});
    }
    batches.push_back(FixtureBatch(schema, columns, batches.size()));
    cells.push_back(std::move(columns));
  }
  // The source order is by batch number, not by position in `batches`.
  const std::vector<uint64_t> numbers{50, 10, 40, 0, 30, 20};
  struct Row { std::size_t batch; uint64_t row; };
  std::vector<Row> source;
  for (std::size_t batch : {3, 1, 5, 4, 2, 0})
    for (uint64_t r = 0; r < batches[batch].num_rows(); ++r) source.push_back({batch, r});
  auto ledger = std::make_shared<MemoryLedger>();
  auto budget = std::make_shared<QueryBudget>(ledger, 16 << 20);
  BudgetResource resource(budget);
  // One to three keys from each starting column, in every direction and null placement.
  for (unsigned variant = 0; variant < 9 * 64; ++variant) {
    std::vector<KeyOrder::Key> keys;
    const std::size_t first = variant % 3, count = 1 + variant / 3 % 3;
    const unsigned flags = variant / 9;
    // Skip duplicate cases that differ only in flags for absent keys.
    const unsigned mask = (1u << count) - 1;
    if (flags & ~(mask | (mask << 3))) continue;
    for (std::size_t k = 0; k < count; ++k) {
      const auto column = (first + k) % 3;
      keys.push_back({column, schema.fields[column].type, bool(flags >> k & 1), bool(flags >> (3 + k) & 1)});
    }
    auto expected = source;
    std::stable_sort(expected.begin(), expected.end(), [&](const Row& x, const Row& y) {
      for (const auto& key : keys) {
        const auto a = cells[x.batch][key.column][x.row], b = cells[y.batch][key.column][y.row];
        if (a.has_value() != b.has_value()) return key.nulls_first ? !a : !b;
        if (a && *a != *b) return key.descending ? *a > *b : *a < *b;
      }
      return false;
    });
    for (const auto& [quantum, parallel] : {std::pair{53u, false}, {53u, true}, {65536u, false}}) {
      std::pmr::vector<SortRow> rows(&resource);
      if (!parallel) {
        for (std::size_t b = 0; b < batches.size(); ++b)
          for (uint64_t r = 0; r < batches[b].num_rows(); ++r) rows.push_back({b, r});
      }
      CHECK(KeyOrder::Supports(keys));
      KeyOrder order(&resource, keys, batches, numbers, quantum);
      const auto steps = FinishKeyOrder(order, rows, expected.size(), parallel);
      CHECK((steps > 100) == (quantum == 53));
      for (std::size_t i = 0; i < order.size(); ++i)
        CHECK(order[i].batch == expected[i].batch && order[i].row == expected[i].row);
    }
  }
  CHECK(ledger->stats().working_live_bytes == 0);
}

// Four threads that do the same work at the same time, as often as asked. Starting threads for
// each round of a sort would take most of a test's time under a sanitizer. They wait for a
// condition and not at a std::barrier: that of libc++ sleeps for a while between two looks, and
// where short sleeps take milliseconds, thousands of rounds take longer than a test may.
class Workers {
 public:
  Workers() {
    for (auto& thread : threads_)
      thread = std::thread([this] {
        for (size_t seen = 0;; ++seen) {
          const std::function<void()>* work;
          {
            std::unique_lock lock(mutex_);
            start_.wait(lock, [&] { return round_ > seen; });
            work = work_;
          }
          if (!work) return;
          (*work)();
          std::lock_guard lock(mutex_);
          if (!--running_) done_.notify_one();
        }
      });
  }
  ~Workers() {
    Start(nullptr);
    for (auto& thread : threads_) thread.join();
  }
  void Run(const std::function<void()>& work) {
    Start(&work);
    std::unique_lock lock(mutex_);
    done_.wait(lock, [&] { return !running_; });
  }
 private:
  void Start(const std::function<void()>* work) {
    {
      std::lock_guard lock(mutex_);
      work_ = work;
      running_ = threads_.size();
      ++round_;
    }
    start_.notify_all();
  }
  std::mutex mutex_;
  std::condition_variable start_, done_;
  const std::function<void()>* work_ = nullptr;
  size_t round_ = 0, running_ = 0;
  std::array<std::thread, 4> threads_;
};

// Rows that tie on a word need another one. All runs that are longer than two
// slices go through the next rounds together, shorter ones are left to the slice
// they begin in. Slices run on several threads, as in a query, and none may touch a run of
// another one. The result is that of a stable comparison sort.
void TiedRunsAcrossSlices() {
  using namespace quixote::detail;
  // Column x is too wide to share a word. The narrow columns a and b share one, and so do c and d.
  const Schema schema{{{"t", Type::Utf8}, {"x", Type::Int64}, {"a", Type::Int64}, {"b", Type::Int64},
                       {"c", Type::Int64}, {"d", Type::Int64}}};
  std::mt19937_64 random(9);
  size_t repeated = 0, longest = 0, most_rounds = 0, paused = 0;
  Workers workers;
  for (int round = 0; round < 60; ++round) {
    // From more slices than a step visits to fewer than two quanta of rows.
    const size_t count = 2000 + random() % 1500, quantum = std::array{13, 31, 64, 100, 257, 1000, 1900}[random() % 7];
    // How many different strings there are, and what they have in common.
    const size_t kinds = std::array<size_t, 6>{1, 3, 12, 40, count / 2, 4 * count}[random() % 6];
    const std::string shared(std::array{0, 6, 7, 14, 15, 70}[random() % 6], 'p');
    const bool nulls = random() % 3 == 0, one_long_run = random() % 4 == 0;
    std::vector<StringValue> texts;
    std::vector<std::string> storage(count);
    std::array<std::vector<int64_t>, 5> numbers;
    for (auto& column : numbers) column.resize(count);
    const bool rising = random() % 2;
    for (size_t i = 0; i < count; ++i) {
      const auto kind = one_long_run && i % 8 ? 0 : random() % kinds;
      storage[i] = shared + std::string(kind % 3, '\0') + std::to_string(kind) + std::string(kind % 5 * 4, 'z');
      if (kind == 1) storage[i] = shared.substr(0, shared.size() / 7 * 7);
      texts.push_back(nulls && random() % 6 == 0 ? StringValue{} : StringValue{storage[i]});
      // Often already in order.
      numbers[0][i] = round % 2 ? int64_t(random()) : int64_t(i / 3) << 40;
      numbers[1][i] = int64_t(random() % 5) - 2;
      // Even, so that the lowest bits alone always look ordered.
      numbers[2][i] = 2 * (rising ? i / 9 : random() % 350);
      numbers[3][i] = random() % 8 == 0;
      numbers[4][i] = random() % 8 == 0;
    }
    auto ledger = std::make_shared<MemoryLedger>();
    auto budget = std::make_shared<QueryBudget>(ledger, 16 << 20);
    BudgetResource resource(budget);
    // Batches of different sizes that did not arrive in source order.
    std::vector<Batch> batches;
    std::vector<uint64_t> starts;
    for (size_t begin = 0; begin < count;) {
      const auto rows = std::min<size_t>(count - begin, 1 + random() % 900);
      std::vector<Column> columns{MakeStrings(budget, rows, 4, [&](size_t i) { return texts[begin + i]; })};
      for (const auto& column : numbers) {
        auto values = MutableBuffer::Allocate(budget, rows * 8);
        std::memcpy(values.data(), column.data() + begin, rows * 8);
        columns.emplace_back(std::move(values).Freeze());
      }
      batches.push_back(MakeBatch(budget, schema, rows, columns));
      starts.push_back(begin);
      begin += rows;
    }
    for (size_t i = batches.size(); i > 1; --i) {
      const auto other = random() % i;
      std::swap(batches[i - 1], batches[other]);
      std::swap(starts[i - 1], starts[other]);
    }
    const bool text_first = random() % 2, text_down = random() % 2, number_down = random() % 2, nulls_first = random() % 2;
    std::vector<KeyOrder::Key> keys{{0, Type::Utf8, text_down, nulls_first}};
    switch (random() % 5) {
      case 0: break;
      case 1: case 2: keys.insert(text_first ? keys.end() : keys.begin(), {1, Type::Int64, number_down, false}); break;
      default:
        keys.insert(keys.end(), {{2, Type::Int64, number_down, false}, {3, Type::Int64, false, false}});
        if (text_first) break;
        keys.insert(keys.begin(), {{4, Type::Int64, number_down, false}, {5, Type::Int64, false, false}});
    }
    std::vector<size_t> expected(count);
    std::iota(expected.begin(), expected.end(), size_t{0});
    std::stable_sort(expected.begin(), expected.end(), [&](size_t a, size_t b) {
      for (const auto& key : keys) {
        if (key.column) {
          const auto x = numbers[key.column - 1][a], y = numbers[key.column - 1][b];
          if (x != y) return key.descending ? x > y : x < y;
        } else if (texts[a].has_value() != texts[b].has_value()) {
          return nulls_first == !texts[a].has_value();
        } else if (texts[a] && *texts[a] != *texts[b]) {
          return text_down ? *texts[a] > *texts[b] : *texts[a] < *texts[b];
        }
      }
      return false;
    });
    std::pmr::vector<SortRow> rows(&resource);
    const auto live = ledger->stats().working_live_bytes;
    {
      KeyOrder order(&resource, keys, batches, starts, quantum);
      size_t rounds = 0;
      for (KeyOrder::Status status; (status = order.Step(rows, true)) != KeyOrder::Status::Sorted;) {
        if (status == KeyOrder::Status::Working) {
          paused += rounds > 0;
          continue;
        }
        CHECK(status == KeyOrder::Status::Parallel);
        CHECK(order.slices() > 1);
        ++rounds;
        std::atomic<size_t> next = 0, most = 0;
        workers.Run([&] {
          for (size_t slice; (slice = next++) < order.slices();) {
            size_t calls = 1;
            while (!order.RunSlice(slice)) ++calls;
            for (auto before = most.load(); before < calls && !most.compare_exchange_weak(before, calls);) {}
          }
        });
        repeated += most > 1;
        longest = std::max(longest, most.load());
      }
      CHECK(order.size() == count);
      for (size_t i = 0; i < count; ++i) CHECK(starts[order[i].batch] + order[i].row == expected[i]);
      // Each word takes up to 20 rounds: fill, two for each of eight digits, copy,
      // find and order the runs. How many runs there are makes no difference.
      const auto words = 5 + (shared.size() + 40) / 7;
      CHECK(rounds <= 20 * words);
      most_rounds = std::max(most_rounds, rounds);
    }
    CHECK(ledger->stats().working_live_bytes == live);
  }
  // Some slices need several calls. None orders much more than its own rows.
  CHECK(repeated > 15 && longest < 100 && most_rounds > 30 && paused > 150);
}

// A slice meets a long run of equal rows and has to go on: the rows after it tie as well, and
// only their last word orders them.
void EqualRowsBeforeOtherTies() {
  using namespace quixote::detail;
  const Schema schema{{{"t", Type::Utf8}}};
  std::vector<std::string> texts;
  for (char letter = 'a'; letter < 'm'; ++letter) {
    const std::string begin(7, letter);
    for (int i = 0; i < 100; ++i) texts.push_back(begin + "1111111x");
    for (int i = 0; i < 30; ++i) texts.push_back(begin + "2222222" + char('z' - i % 10));
  }
  std::vector<size_t> expected(texts.size());
  std::iota(expected.begin(), expected.end(), size_t{0});
  std::ranges::stable_sort(expected, [&](size_t a, size_t b) { return texts[a] < texts[b]; });
  auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 16 << 20);
  BudgetResource resource(budget);
  const std::vector<Column> columns{
      MakeStrings(budget, texts.size(), 4, [&](size_t i) { return StringValue{texts[i]}; })};
  const std::vector<Batch> batches{MakeBatch(budget, schema, texts.size(), columns)};
  const std::vector<uint64_t> starts{0};
  const std::vector<KeyOrder::Key> keys{{0, Type::Utf8, false, false}};
  for (const size_t quantum : {150, 400, 4000}) {
    for (const bool parallel : {false, true}) {
      std::pmr::vector<SortRow> rows(&resource);
      KeyOrder order(&resource, keys, batches, starts, quantum);
      for (KeyOrder::Status status; (status = order.Step(rows, parallel)) != KeyOrder::Status::Sorted;)
        for (std::size_t i = status == KeyOrder::Status::Parallel ? order.slices() : 0; i-- > 0;)
          while (!order.RunSlice(i)) {}
      CHECK(order.size() == texts.size());
      for (size_t i = 0; i < texts.size(); ++i) CHECK(order[i].row == expected[i]);
    }
  }
}

// Crossing zero changes the high bytes of every signed word. These values
// span three bytes after subtracting the minimum, with ties across slices.
void SignedKeysAcrossSlices() {
  using namespace quixote::detail;
  const Schema schema{{{"k", Type::Int64, false, {}}}, {}};
  std::vector<Cell> values;
  for (int i = 0; i < 23; ++i) values.insert(values.end(), {0, -1, 65535, -65536});
  auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 1 << 20);
  const auto input = FixtureBatch(schema, {values}, 3);
  std::array columns{Columns(input).front()};
  // A validity bitmap would pack the key with its null flag and subtract
  // the minimum before the parallel radix pass sees the signed values.
  columns.front().validity = {};
  const std::array batches{MakeBatch(budget, schema, input.num_rows(), columns)};
  const std::array<uint64_t, 1> numbers{0};
  const std::array keys{KeyOrder::Key{0, Type::Int64, true, false}};
  BudgetResource resource(budget);
  // More slices than the step budget forces the min/max reduction and
  // the prefix of each digit to resume mid-way.
  KeyOrder order(&resource, keys, batches, numbers, 7);
  std::pmr::vector<SortRow> rows(&resource);
  FinishKeyOrder(order, rows, values.size(), true);
  std::size_t next = 0;
  for (std::size_t first : {2, 0, 1, 3})
    for (std::size_t i = first; i < values.size(); i += 4) CHECK(order[next++].row == i);
}

void TextContinuationsAcrossSlices() {
  using namespace quixote::detail;
  const Schema schema{{{"k", Type::Utf8, false, {}}}, {}};
  auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 1 << 20);
  BudgetResource resource(budget);
  constexpr std::array<std::string_view, 4> words{"abcdefgzz", "abcdefg", "abcdefga", "abcdefgaa"};
  constexpr std::size_t count = 100;
  const std::array columns{MakeStrings(budget, count, 4, [&](std::size_t i) -> StringValue {
    return words[i % words.size()];
  })};
  const std::array batches{MakeBatch(budget, schema, count, columns)};
  const std::array<uint64_t, 1> numbers{0};
  const std::array keys{KeyOrder::Key{0, Type::Utf8, false, false}};
  KeyOrder order(&resource, keys, batches, numbers, 19);
  std::pmr::vector<SortRow> rows(&resource);
  FinishKeyOrder(order, rows, count, true);
  std::size_t next = 0;
  for (std::size_t first : {1, 2, 3, 0})
    for (std::size_t i = first; i < count; i += words.size()) CHECK(order[next++].row == i);
}

// Split a single batch across more slices than a step can prepare. Other
// slices cross several batches, including empty batches between equal keys.
void RadixSlicesResumeAcrossBatchBoundaries() {
  using namespace quixote::detail;
  const Schema schema{{{"k", Type::Int64, false, {}}}, {}};
  auto ledger = std::make_shared<MemoryLedger>();
  auto budget = std::make_shared<QueryBudget>(ledger, 1 << 20);
  BudgetResource resource(budget);
  std::vector<Batch> batches;
  for (std::size_t size : {1, 0, 2, 0, 70, 3, 0, 1})
    batches.push_back(FixtureBatch(schema, {std::vector<Cell>(size, Cell{int64_t{7}})}));
  const std::array<uint64_t, 8> numbers{7, 3, 4, 1, 0, 6, 5, 2};
  const std::array keys{KeyOrder::Key{0, Type::Int64, false, false}};
  KeyOrder order(&resource, keys, batches, numbers, 5);
  std::pmr::vector<SortRow> rows(&resource);
  FinishKeyOrder(order, rows, 77, true);
  std::size_t i = 0;
  for (std::size_t b : {4, 7, 2, 5, 0}) {
    for (uint64_t r = 0; r < batches[b].num_rows(); ++r) {
      const auto& entry = order[i++];
      CHECK(entry.batch == b && entry.row == r);
    }
  }
}

// Both packed key ranges expand in the tail of an unaligned input. The
// 64-bit values differ above the low 32 bits and the dates cross zero.
void DenseKeyRangesAcrossSteps() {
  using namespace quixote::detail;
  const Schema schema{{{"d", Type::Date32, false, {}}, {"x", Type::Int64, false, {}}}, {}};
  std::vector<Cell> days(71, 1), values(71, 0);
  days[68] = -10;
  values[69] = int64_t{1} << 40;
  values[70] = -(int64_t{1} << 40);
  const auto input = FixtureBatch(schema, {days, values}, 3, true);
  std::array columns{Columns(input)[0], Columns(input)[1]};
  for (auto& column : columns) column.validity = {};
  auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 1 << 20);
  const std::array batches{MakeBatch(budget, schema, days.size(), columns)};
  const std::array<uint64_t, 1> numbers{0};
  const std::array keys{KeyOrder::Key{0, Type::Date32, false, false}, KeyOrder::Key{1, Type::Int64, true, false}};
  BudgetResource resource(budget);
  for (bool parallel : {false, true}) {
    KeyOrder order(&resource, keys, batches, numbers, 17);
    std::pmr::vector<SortRow> rows(&resource);
    FinishKeyOrder(order, rows, days.size(), parallel);
    CHECK(order[0].row == 68 && order[1].row == 69 && order[order.size() - 1].row == 70);
    for (std::size_t i = 0; i < 68; ++i) CHECK(order[i + 2].row == i);
  }
}

// The 8-bit primary key starts at bit 17 above a descending key and
// its null flag. Break the order at a slice boundary or inside a slice.
void OrderedRadixSuffix() {
  using namespace quixote::detail;
  const Schema schema{{{"a", Type::Int64, false, {}}, {"b", Type::Int64, true, {}}}, {}};
  const std::array keys{KeyOrder::Key{0, Type::Int64, false, false}, KeyOrder::Key{1, Type::Int64, true, false}};
  auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 1 << 20);
  BudgetResource resource(budget);
  constexpr size_t count = 85, quantum = 7;
  for (size_t swap_at : {0, 14, 18}) {
    std::vector<Cell> a, b;
    std::vector<size_t> expected;
    for (size_t i = 0; i < count; ++i) {
      a.push_back(100 * (i / 4 % 3));
      b.push_back(i >= count - 2 ? Cell{} : Cell{-1025 * int64_t(i / 2)});
      expected.push_back(i);
    }
    if (swap_at) std::swap(b[swap_at - 1], b[swap_at]);
    const std::array batches{FixtureBatch(schema, {a, b}, 3, true)};
    const std::array<uint64_t, 1> numbers{0};
    for (bool single : {false, true}) {
      auto sorted = expected;
      std::stable_sort(sorted.begin(), sorted.end(), [&](size_t x, size_t y) {
        return !single && a[x] != a[y] ? a[x] < a[y] : b[x] > b[y];
      });
      KeyOrder order(&resource, std::span(keys).subspan(single ? 1 : 0), batches, numbers, quantum);
      std::pmr::vector<SortRow> rows(&resource);
      size_t rounds = 0;
      FinishKeyOrder(order, rows, count, true, &rounds);
      for (size_t i = 0; i < count; ++i) CHECK(order[i].row == sorted[i]);
      // Measure and fill, then count and scatter only if there is a primary key.
      if (!swap_at) CHECK(rounds == (single ? 2 : 4));
    }
  }
}

// Eleven row bits and two batch bits leave 51 for the keys, including
// both null flags. The exact fit must sort with room for only one wide
// index. Truncating a 65-bit entry would lose the first null flag.
void SortIndexAtWordBoundary() {
  using namespace quixote::detail;
  const Schema schema{{{"a", Type::Int64, true, {}}, {"b", Type::Int64, true, {}}}, {}};
  const std::array keys{KeyOrder::Key{0, Type::Int64, false, true}, KeyOrder::Key{1, Type::Int64, true, false}};
  const std::array<uint64_t, 3> numbers{20, 10, 0};
  for (int extra : {0, 1}) {
    const auto high = int64_t{1} << (45 + extra);
    std::vector<Cell> a, b;
    for (int64_t i = 0; i < 2048; ++i) {
      a.push_back(i % 7 ? Cell{i % 3 == 0 ? high : 0} : Cell{});
      b.push_back(i % 5 ? Cell{i % 8 - 4} : Cell{});
    }
    const auto batch = FixtureBatch(schema, {a, b}, 3, true);
    const std::array batches{batch, FixtureBatch(schema, {{}, {}}), batch};
    std::vector<SortRow> expected;
    for (size_t source : {2, 0})
      for (size_t i = 0; i < a.size(); ++i) expected.push_back({source, i});
    std::stable_sort(expected.begin(), expected.end(), [&](SortRow x, SortRow y) {
      return a[x.row] != a[y.row] ? a[x.row] < a[y.row] : b[x.row] > b[y.row];
    });
    auto ledger = std::make_shared<MemoryLedger>();
    auto budget = std::make_shared<QueryBudget>(ledger, (extra ? 160 : 96) << 10);
    BudgetResource resource(budget);
    {
      KeyOrder order(&resource, keys, batches, numbers, 997);
      std::pmr::vector<SortRow> rows(&resource);
      FinishKeyOrder(order, rows, expected.size(), true);
      for (size_t i = 0; i < expected.size(); ++i)
        CHECK(order[i].batch == expected[i].batch && order[i].row == expected[i].row);
    }
    CHECK(ledger->stats().working_live_bytes == 0);
  }
}

// A constant key needs no scatter. Its sorted index should be enough to
// return every row, even when a second copy cannot fit in the query budget.
void ConstantKeyFitsOneIndex() {
  using namespace quixote::detail;
  constexpr std::size_t count = 256;
  const Schema schema{{{"k", Type::Int64, false, {}}}, {}};
  const std::array batches{FixtureBatch(schema, {std::vector<Cell>(count, Cell{int64_t{7}})})};
  const std::array<uint64_t, 1> numbers{0};
  const std::array keys{KeyOrder::Key{0, Type::Int64, false, false}};
  auto ledger = std::make_shared<MemoryLedger>();
  auto budget = std::make_shared<QueryBudget>(ledger, count * sizeof(KeyOrder::Entry) + 512);
  BudgetResource resource(budget);
  for (bool parallel : {false, true}) {
    KeyOrder order(&resource, keys, batches, numbers, 31);
    std::pmr::vector<SortRow> rows(&resource);
    // Both compact buffers fit, but the histograms do not. Give the
    // space back to the serial sort, which needs just one wide index. The
    // slices have measured the nullable key by then, and do nothing else.
    size_t rounds = 0;
    FinishKeyOrder(order, rows, count, parallel, &rounds);
    CHECK(rounds == (parallel ? 1 : 0));
    for (std::size_t i = 0; i < count; ++i) CHECK(order[i].row == i);
  }
  CHECK(ledger->stats().working_live_bytes == 0);
}

// Batches of the given sizes in this source order, or in the reverse one, with
// one 64-bit column for each key. Without nulls a column has no validity bitmap.
struct KeyBatches {
  KeyBatches(std::span<const std::size_t> sizes, std::size_t columns, bool nulls, bool reverse, auto value) {
    using namespace quixote::detail;
    schema.fields.assign(columns, {"k", Type::Int64});
    auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 64 << 20);
    for (std::size_t b = 0; b < sizes.size(); ++b) {
      std::vector<std::vector<Cell>> cells(columns);
      for (std::size_t r = 0; r < sizes[b]; ++r, ++rows)
        for (std::size_t c = 0; c < columns; ++c) cells[c].push_back(value(rows, c));
      const auto batch = FixtureBatch(schema, cells);
      std::vector<Column> plain(Columns(batch).begin(), Columns(batch).end());
      if (!nulls)
        for (auto& column : plain) column.validity = {};
      batches.push_back(MakeBatch(budget, schema, sizes[b], plain));
      first.push_back(rows - sizes[b]);
      numbers.push_back(b / 2);  // Neighbors share a number. Then their position decides.
    }
    if (reverse) {
      for (auto& number : numbers) number = sizes.size() - number;
      std::vector<uint64_t> starts;
      rows = 0;
      for (std::size_t b = sizes.size(); b > 0;) {
        const auto pair = (b - 1) / 2 * 2;
        for (auto i = pair; i < b; ++i) first[i] = rows, rows += sizes[i];
        b = pair;
      }
    }
  }
  quixote::Schema schema;
  std::vector<quixote::Batch> batches;
  std::vector<uint64_t> numbers, first;  // Of each batch, its number and its first row in source order.
  std::size_t rows = 0;
};

// Slices need tables of their own. If those do not fit, the sort has to finish
// on one thread in the memory that a serial sort needs, wherever it fails.
void ParallelSortNeedsNoMoreThanTheSerialOne() {
  using namespace quixote::detail;
  const std::vector<std::size_t> ones(256, 1), many(1500, 1), few{100, 0, 300};
  for (const auto& sizes : {ones, many, few})
    for (const std::size_t columns : {1, 2})
      for (const bool nulls : {false, true})
        for (const bool reverse : {false, true})
          for (const std::size_t quantum : {1, 31}) {
            // Two columns this wide do not share a word, so rows that tie on the first go on to the second.
            const KeyBatches input(sizes, columns, nulls, reverse, [&](std::size_t row, std::size_t c) {
              return c ? int64_t(row * 37 % 101 - 50) << 56 >> (row % 2) : int64_t(row * 5 % 11 - 5) << 60;
            });
            std::vector<SortRow> expected;
            for (std::size_t b = 0; b < sizes.size(); ++b)
              for (uint64_t r = 0; r < sizes[b]; ++r) expected.push_back({b, r});
            const auto source = [&](const SortRow& e) { return input.first[e.batch] + e.row; };
            const auto word = [&](const SortRow& e, std::size_t c) {
              const auto& column = Columns(input.batches[e.batch])[c];
              int64_t value;
              std::memcpy(&value, column.values.data() + (column.offset + e.row) * 8, 8);
              return value;
            };
            std::sort(expected.begin(), expected.end(), [&](const SortRow& a, const SortRow& b) {
              for (std::size_t c = 0; c < columns; ++c)
                if (word(a, c) != word(b, c)) return word(a, c) < word(b, c);
              return source(a) < source(b);
            });
            std::vector<KeyOrder::Key> keys;
            for (std::size_t c = 0; c < columns; ++c) keys.push_back({c, Type::Int64, false, false});
            const auto sort = [&](std::size_t bytes, bool parallel) {
              auto ledger = std::make_shared<MemoryLedger>();
              auto budget = std::make_shared<QueryBudget>(ledger, bytes);
              BudgetResource resource(budget);
              bool sorted = true;
              try {
                KeyOrder order(&resource, keys, input.batches, input.numbers, quantum);
                std::pmr::vector<SortRow> rows(&resource);
                for (KeyOrder::Status status; (status = order.Step(rows, parallel)) != KeyOrder::Status::Sorted;)
                  if (status == KeyOrder::Status::Parallel)
                    for (std::size_t i = order.slices(); i-- > 0;)
                      while (!order.RunSlice(i)) {}
                CHECK(order.size() == input.rows);
                for (std::size_t i = 0; i < input.rows; ++i)
                  CHECK(order[i].batch == expected[i].batch && order[i].row == expected[i].row);
              } catch (const EngineError& error) {
                CHECK(error.code() == ErrorCode::ResourceLimit);
                sorted = false;
              }
              CHECK(ledger->stats().working_live_bytes == 0);
              return sorted;
            };
            std::size_t low = 0, high = 1 << 20;
            CHECK(sort(high, false));
            while (high - low > 8) {
              const auto middle = (low + high) / 2;
              (sort(middle, false) ? high : low) = middle;
            }
            // Whatever part of the tables fits, the sort works.
            for (const std::size_t more : {0, 200, 800, 3000, 9000, 20000, 60000}) CHECK(sort(high + more, true));
          }
}

// Empty batches lie before, between and after the others, some share a batch
// number, and the extremes of the keys lie in different batches. The keys fit
// in one word only if every slice finds them.
void SlicesMeasureAcrossUnevenBatches() {
  using namespace quixote::detail;
  const std::vector<std::size_t> sizes{0, 0, 3, 0, 0, 0, 211, 1, 0, 40, 0, 0};
  for (const bool nulls : {false, true})
    for (const bool reverse : {false, true})
      for (const std::size_t low_row : {0, 100, 254})
        for (const std::size_t quantum : {7, 64, 100}) {
          const auto value = [&](std::size_t row, std::size_t c) {
            const int64_t extreme = int64_t{1} << (c ? 14 : 24);
            return row == low_row ? -extreme : row == 254 - low_row ? extreme : int64_t(row * 7 % (c ? 11 : 5));
          };
          const KeyBatches input(sizes, 2, nulls, reverse, value);
          struct Row { int64_t a, b; std::size_t source; };
          std::vector<Row> expected;
          std::vector<std::size_t> order_of(input.rows);
          const std::array keys{KeyOrder::Key{0, Type::Int64, false, false}, KeyOrder::Key{1, Type::Int64, true, false}};
          std::size_t made = 0;
          for (std::size_t b = 0; b < sizes.size(); ++b)
            for (std::size_t r = 0; r < sizes[b]; ++r, ++made) expected.push_back({value(made, 0), value(made, 1), input.first[b] + r});
          std::ranges::sort(expected, [](const Row& x, const Row& y) {
            return std::tuple(x.a, -x.b, x.source) < std::tuple(y.a, -y.b, y.source);
          });
          auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 1 << 20);
          BudgetResource resource(budget);
          KeyOrder order(&resource, keys, input.batches, input.numbers, quantum);
          std::pmr::vector<SortRow> rows(&resource);
          FinishKeyOrder(order, rows, input.rows, true);
          CHECK(order.compact());
          for (std::size_t i = 0; i < input.rows; ++i) CHECK(input.first[order[i].batch] + order[i].row == expected[i].source);
        }
}

// One integer without nulls sorts in a wide index, which needs no range of the keys. Where that does not fit, a compact
// index of half the size does, if the position of a row and the range of the keys share a word.
void OneKeyNeedsHalfTheMemoryAtLeast() {
  using namespace quixote::detail;
  const std::vector<std::size_t> sizes{0, 7000, 1, 0, 9000};
  for (const bool descending : {false, true})
    for (const bool reverse : {false, true})
      for (const int64_t spread : {int64_t{1}, int64_t{1} << 50}) {
        const auto value = [&](std::size_t row, std::size_t) { return (int64_t(row * 7919 % 5000) - 2500) * spread; };
        const KeyBatches input(sizes, 1, false, reverse, value);
        std::vector<std::pair<int64_t, std::size_t>> expected;
        std::size_t made = 0;
        for (std::size_t b = 0; b < sizes.size(); ++b)
          for (std::size_t r = 0; r < sizes[b]; ++r, ++made)
            expected.emplace_back(descending ? -value(made, 0) : value(made, 0), input.first[b] + r);
        std::ranges::sort(expected);
        const std::array keys{KeyOrder::Key{0, Type::Int64, descending, false}};
        // Whether the index is compact, or nothing if the sort needs more memory. Slices take 4 KiB at most.
        const auto sort = [&](std::size_t bytes_per_row) -> std::optional<bool> {
          const auto ledger = std::make_shared<MemoryLedger>();
          auto budget = std::make_shared<QueryBudget>(ledger, bytes_per_row * input.rows + (32 << 10));
          std::optional<bool> compact;
          try {
            BudgetResource resource(budget);
            KeyOrder order(&resource, keys, input.batches, input.numbers, 2048);
            std::pmr::vector<SortRow> rows(&resource);
            FinishKeyOrder(order, rows, input.rows, true);
            for (std::size_t i = 0; i < input.rows; ++i)
              CHECK(input.first[order[i].batch] + order[i].row == expected[i].second);
            compact = order.compact();
          } catch (const EngineError& error) {
            CHECK(error.code() == ErrorCode::ResourceLimit);
          }
          CHECK(ledger->stats().working_live_bytes == 0);
          return compact;
        };
        CHECK(sort(2 * sizeof(SortRow)) == false);
        CHECK(sort(sizeof(SortRow)) == (spread == 1 ? std::optional(true) : std::nullopt));
      }
}

// Half a million tied pairs once queued one range each, which took a third
// more memory than the index and its scratch copy. The sort has to fit a
// budget with room for those two and little else.
void KeyOrderOrdersTiedRunsWithinTheIndexMemory() {
  using namespace quixote::detail;
  constexpr int64_t count = 1 << 16;
  const Schema schema{{{"pair", Type::Int64, false, {}}, {"x", Type::Int64, false, {}}}, {}};
  std::vector<std::vector<Cell>> columns(2);
  for (int64_t i = 0; i < count; ++i) {
    columns[0].push_back((count - 1 - i) / 2);
    columns[1].push_back((1 - i % 2) << 54);  // Keep the two keys in separate words.
  }
  const std::vector<Batch> batches{FixtureBatch(schema, columns)};
  const std::vector<uint64_t> numbers{0};
  const std::vector<KeyOrder::Key> keys{{0, Type::Int64, false, false}, {1, Type::Int64, false, false}};
  auto ledger = std::make_shared<MemoryLedger>();
  auto budget = std::make_shared<QueryBudget>(ledger, 2 * count * sizeof(SortRow) + 65536);
  BudgetResource resource(budget);
  {
    std::pmr::vector<SortRow> rows(&resource);
    // Two row buffers fit, but 64 separate histograms do not. The same
    // key order must finish with its serial passes and no input index,
    // after the slices have measured both keys.
    KeyOrder order(&resource, keys, batches, numbers, 1024);
    size_t rounds = 0;
    FinishKeyOrder(order, rows, count, true, &rounds);
    CHECK(rounds == 1);
    // The pairs descend through the source and so does x within each pair: the order is the source reversed.
    for (uint64_t i = 0; i < count; ++i) CHECK(order[i].row == count - 1 - i);
  }
  CHECK(ledger->stats().working_live_bytes == 0);
}

// One-row batches cost a step as much as rows do: looking them over and
// putting them in source order is spread over steps, never done in one.
void KeyOrderSpreadsBatchWorkOverSteps() {
  using namespace quixote::detail;
  constexpr std::size_t count = 3000, quantum = 100;
  const Schema schema{{{"x", Type::Int64, false, {}}}, {}};
  const auto one_row = FixtureBatch(schema, {{Cell{int64_t{7}}}});
  const std::vector<Batch> many(count, one_row);
  std::vector<Cell> values(count, Cell{int64_t{7}});
  const std::vector<Batch> one{FixtureBatch(schema, {values})};
  const std::vector<KeyOrder::Key> keys{{0, Type::Int64, false, false}};
  auto ledger = std::make_shared<MemoryLedger>();
  auto budget = std::make_shared<QueryBudget>(ledger, 16 << 20);
  BudgetResource resource(budget);
  // Every row ties, so the rows come out in source order. Returns the steps taken.
  const auto sort = [&](std::span<const Batch> batches, std::span<const uint64_t> numbers) {
    std::pmr::vector<SortRow> rows(&resource);
    for (std::size_t b = 0; b < batches.size(); ++b)
      for (uint64_t r = 0; r < batches[b].num_rows(); ++r) rows.push_back({b, r});
    KeyOrder order(&resource, keys, batches, numbers, quantum);
    std::size_t steps = 1;
    while (order.Step(rows) != KeyOrder::Status::Sorted) CHECK(++steps < 100 * count);
    CHECK(order.size() == count);
    if (batches.size() > 1) {
      for (std::size_t i = 0; i < count; ++i) CHECK(order[i].row == 0);
      for (std::size_t i = 1; i < count; ++i) CHECK(numbers[order[i - 1].batch] < numbers[order[i].batch]);
    }
    return steps;
  };
  std::vector<uint64_t> arrival(count), scattered(count);
  for (std::size_t i = 0; i < count; ++i) {
    arrival[i] = i;
    scattered[i] = i * 7919 % count * 65537;  // distinct numbers that differ in each of four bytes
  }
  const std::vector<uint64_t> single{0};
  const auto one_batch = sort(one, single);
  const auto in_order = sort(many, arrival);
  const auto out_of_order = sort(many, scattered);
  // A batch is visited twice, when it is looked over and when its rows are numbered.
  CHECK(in_order >= one_batch + 2 * (count - 1) / quantum);
  // Batches out of order are numbered, then counted and moved once for each byte of their numbers.
  CHECK(out_of_order >= in_order + 9 * count / quantum);
  CHECK(ledger->stats().working_live_bytes == 0);
}

// Copying sorted rows out keeps a table of each batch's column, which is
// scratch for a faster copy. Where a batch holds one row the table is three
// times an output column of integers. A query with room for the output and
// not for the table still gets its rows.
void SortedRowsCopyWithoutRoomForTheBatchTable() {
  using namespace quixote::detail;
  constexpr std::size_t count = 4096;
  const Schema schema{{{"x", Type::Int64, false, {}}}, {}};
  std::vector<Batch> batches;
  std::vector<SortRow> rows;
  for (std::size_t i = 0; i < count; ++i) {
    batches.push_back(FixtureBatch(schema, {{Cell{int64_t(i)}}}));
    rows.push_back({count - 1 - i, 0});
  }
  auto ledger = std::make_shared<MemoryLedger>();
  auto budget = std::make_shared<QueryBudget>(ledger, 2 * count * sizeof(int64_t));
  BudgetResource resource(budget);
  {
    const auto sorted = MaterializeRows(budget, &resource, schema, batches, rows);
    CHECK(sorted.num_rows() == count);
    const auto& column = Columns(sorted)[0];
    for (std::size_t i = 0; i < count; ++i) {
      int64_t value;
      std::memcpy(&value, column.values.data() + (column.offset + i) * 8, 8);
      CHECK(value == int64_t(count - 1 - i));
    }
  }
  CHECK(ledger->stats().working_live_bytes == 0);
}

void MergeWorkspaceUsesQueryBudget() {
  using namespace quixote::detail;
  auto ledger = std::make_shared<MemoryLedger>();
  auto budget = std::make_shared<QueryBudget>(ledger, 65536);
  BudgetResource resource(budget);
  bool exhausted = false;
  try {
    RowOrder order(&resource);
    order.rows.reserve(3000);
    for (uint64_t i = 0; i < 3000; ++i) order.rows.push_back({0, i});
    while (!order.Step([](const SortRow& a, const SortRow& b) { return a.row > b.row; })) {}
  } catch (const EngineError& error) { exhausted = error.code() == ErrorCode::ResourceLimit; }
  CHECK(exhausted);
  CHECK(ledger->stats().working_live_bytes == 0);
}

void WindowLargeLiteralDefaults() {
  auto runtime = MakeTestRuntime({1, 1, 8 << 20});
  Session session(runtime, 4 << 20);
  const Schema schema{{{"k", Type::Int64}}};
  auto input = session.FromTable(Table::FromBatches(schema, {FixtureBatch(schema, {{1}})}));
  const auto day = Lit(std::chrono::sys_days{std::chrono::days{-2}});
  for (const auto& [type, fallback] : {std::pair{Type::LargeUtf8(), LitUtf8("é")},
                                       std::pair{Type::LargeBinary(), LitBinary(std::string_view("\0x", 2))},
                                       std::pair{Type::Date64(), day}}) {
    auto value = type.is_date() ? Col("k") : type.is_text() ? LitUtf8("") : LitBinary("");
    auto q = input.Select({Col("k"), value.Cast(type).Alias("v")});
    auto w = q.Window({}, {{"k"}}, {Col("v").Lag(1, fallback).Alias("p"),
                                    Col("v").Lead(1, fallback).Alias("n")});
    auto table = w.Collect();
    CHECK(table.schema().fields[2].type == type && table.schema().fields[3].type == type);
    auto expected = type == Type::Date64() ? Lit(int64_t{-172800000}).Cast(type) : fallback;
    auto matches = w.Select({Col("p").Equal(expected).Alias("p"), Col("n").Equal(expected).Alias("n")}).Collect();
    CHECK(Values(matches, 0) == (std::vector<Cell>{1}));
    CHECK(Values(matches, 1) == (std::vector<Cell>{1}));
  }
}

void WindowPeersAcrossBatches() {
  auto runtime = MakeTestRuntime({1, 1, 8 << 20});
  Session session(runtime, 4 << 20);
  const Schema schema{{{"k", Type::Int64, true, {}}}, {}};
  auto query = session.FromTable(Table::FromBatches(schema, {
      FixtureBatch(schema, {{2, 1}}), FixtureBatch(schema, {{1, {}, 2}})}));
  auto result = query.Window({}, {{"k"}}, {Rank().Alias("r"), DenseRank().Alias("d"),
      RowNumber().Alias("n"), CountRows().Alias("count"), Col("k").Lag().Alias("prev")}).Collect();
  CHECK(Values(result, 1) == (std::vector<Cell>{1, 1, 3, 3, 5}));
  CHECK(Values(result, 2) == (std::vector<Cell>{1, 1, 2, 2, 3}));
  CHECK(Values(result, 3) == (std::vector<Cell>{1, 2, 3, 4, 5}));
  CHECK(Values(result, 4) == (std::vector<Cell>{2, 2, 4, 4, 5}));
  CHECK(Values(result, 5) == (std::vector<Cell>{{}, 1, 1, 2, 2}));
}

// The first two sort chunks end inside different partitions. A long final
// partition then covers two whole chunks before the short tail arrives.
void PartitionedWindowsAcrossSortChunks() {
  ScopedSortSteps steps({.output = 5});
  const Schema schema{{{"a", Type::Int64, false, {}}, {"k", Type::Int64, true, {}},
                       {"v", Type::Int64, false, {}}}, {}};
  std::vector<Cell> groups, keys, values, sums, previous, numbers;
  for (int64_t k : {1, 2, 3, 4, 5, 6}) {
    const int64_t n = k == 5 ? 17 : 4;
    for (int64_t i = 1; i <= n; ++i) {
      groups.push_back((k - 1) / 3);
      keys.push_back(k == 6 ? Cell{} : Cell{(k - 1) % 3});
      values.push_back(i);
      sums.push_back(n * (n + 1) / 2);
      previous.push_back(i == 1 ? Cell{} : Cell{i - 1});
      numbers.push_back(i);
    }
  }
  const auto input = Table::FromBatches(schema, {FixtureBatch(schema, {groups, keys, values}, 3, true)});
  // A query that can spill leaves more memory to its other operators before it takes this path.
  const auto spill_dir = MakeTestDirectory("quixote-partitioned-windows-spill");
  struct Case { bool spill; uint64_t limit; bool parallel; };
  for (const auto& [spill, limit, parallel] : {Case{false, 384 << 20, true}, Case{true, 1 << 30, true},
                                               Case{true, 384 << 20, false}})
  for (bool collect : {false, true}) {
    auto runtime = spill ? MakeTestRuntime({4, 1, limit, spill_dir}) : MakeTestRuntime({4, 1, limit});
    Session session(runtime, limit);
    auto query = session.FromSource(std::make_shared<BatchesSource>(input))
        .Window({"a", "k"}, {}, {Col("v").Sum().Alias("s"), Col("v").Lag().Alias("prev"),
                                  RowNumber().Alias("rn")});
    std::optional<QueryProfile> profile;
    auto result = collect ? query.Collect({.profile = true}) : [&] {
      auto stream = query.Stream({.profile = true});
      std::vector<Batch> batches;
      while (auto batch = stream.Next()) batches.push_back(std::move(*batch));
      profile = stream.profile();
      return Table::FromBatches(query.schema(), std::move(batches));
    }();
    if (collect) profile = result.profile();
    CHECK(Values(result, 0) == groups);
    CHECK(Values(result, 1) == keys);
    CHECK(Values(result, 2) == values);
    CHECK(Values(result, 3) == sums);
    CHECK(Values(result, 4) == previous);
    CHECK(Values(result, 5) == numbers);
    CHECK(profile && parallel == std::ranges::any_of(profile->spans, [](const TraceSpan& span) {
      return span.name == "Window.Partition";
    }));
    CHECK(runtime->stats().total_spilled_bytes == 0);
    CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
  }
  std::filesystem::remove_all(spill_dir);
}

// Drive two contexts on one worker. Finish the second range before allowing
// the first to emit, with a peer group straddling the input boundary.
void WindowRangesFinishOutOfOrder(bool cancel) {
  using namespace quixote::detail;
  ScopedSortSteps steps({.output = 5});
  auto runtime = MakeTestRuntime({1, 1, 256 << 20});
  Session session(runtime, 192 << 20);
  const Schema schema{{{"k", Type::Int64, true, {}}, {"v", Type::Int64, false, {}}}, {}};
  auto input = std::make_shared<OutputState>(), output = std::make_shared<OutputState>();
  input->internal_sink = true;
  input->max_buffered = 3;
  input->PushBatch(FixtureBatch(schema, {{0, 0, 1, 1, 1}, {1, 2, 1, 2, 2}}, 3, true));
  input->PushBatch(FixtureBatch(schema, {{1, 1, 2, 2, 2}, {2, 3, 1, 1, 2}}, 5, true));
  input->PushBatch(FixtureBatch(schema, {{2, {}, {}}, {3, 1, 2}}, 1, true));
  input->finished = true;
  input->Notify();
  // A distinct count needs the whole partition, so ranges end where partitions do.
  auto plan = BindWindow(BindInput(schema), {"k"}, {{"v"}},
      {Col("v").Sum().Alias("s"), Rank().Alias("r"), Col("v").Lead().Alias("next"), Col("v").CountDistinct().Alias("d")}).upstream;
  auto invoke = MakeWindowPipeline(std::make_shared<Input>(schema, input), plan, output, 2);
  std::vector<Batch> batches;
  bool second_ready = false;
  auto query = RuntimeAccess::Start(session, [&](QueryState& state, size_t) {
    if (!second_ready) {
      CHECK(invoke(state, 0) == InvokeResult::Ready);
      CHECK(invoke(state, 1) == InvokeResult::Ready);
      CHECK(input->Count() == 1);
      auto result = invoke(state, 1);
      CHECK(result == InvokeResult::Ready);
      while (result == InvokeResult::Ready) result = invoke(state, 1);
      CHECK(result == InvokeResult::Waiting);
      CHECK(!output->batch && !output->finished);
      second_ready = true;
      if (cancel) {
        session.Cancel();
        CHECK(invoke(state, 1) == InvokeResult::Cancelled);
        return InvokeResult::Cancelled;
      }
    }
    const auto later = invoke(state, 1);
    const auto earlier = invoke(state, 0);
    auto batch = output->TakeBatch();
    const bool published = batch.has_value();
    if (batch) batches.push_back(std::move(*batch));
    if (output->finished) return InvokeResult::Finished;
    CHECK(published || later == InvokeResult::Ready || earlier == InvokeResult::Ready);
    return InvokeResult::Ready;
  });
  bool cancelled = false;
  try { query->Wait(); }
  catch (const EngineError& e) {
    CHECK(cancel && e.code() == ErrorCode::Cancelled);
    cancelled = true;
  }
  CHECK(cancelled == cancel && second_ready);
  if (!cancel) {
    auto result = Table::FromBatches(plan->schema, std::move(batches));
    CHECK(Values(result, 2) == (std::vector<Cell>{1, 3, 1, 7, 7, 7, 10, 2, 2, 4, 7, 1, 3}));
    CHECK(Values(result, 3) == (std::vector<Cell>{1, 2, 1, 2, 2, 2, 5, 1, 1, 3, 4, 1, 2}));
    CHECK(Values(result, 4) == (std::vector<Cell>{2, {}, 2, 2, 2, 3, {}, 1, 2, 3, {}, 2, {}}));
  }
  invoke = {};
  CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
}

// A context that finishes a range takes the next one while an earlier range is still open. At
// most one range for each context is unpublished, however long the first stays open and however
// much input follows. All of them then leave in order.
void WindowContextGoesOnBeforeEarlierRanges() {
  using namespace quixote::detail;
  ScopedSortSteps steps({.output = 5});
  auto runtime = MakeTestRuntime({1, 1, 256 << 20});
  Session session(runtime, 192 << 20);
  const Schema schema{{{"k", Type::Int64, false, {}}, {"v", Type::Int64, false, {}}}, {}};
  auto input = std::make_shared<OutputState>(), output = std::make_shared<OutputState>();
  // Sixty rows in twelve batches. A partition has four rows, so most cross into the next batch.
  constexpr int64_t kRows = 60, kBatch = 5;
  input->internal_sink = true;
  input->max_buffered = kRows / kBatch;
  std::vector<Cell> values, previous, numbers;
  for (int64_t row = 0; row < kRows; row += kBatch) {
    std::vector<Cell> k, v;
    for (int64_t i = row; i < row + kBatch; ++i) {
      k.push_back(i / 4);
      v.push_back(i);
      previous.push_back(i % 4 ? Cell{i - 1} : Cell{});
      numbers.push_back(i % 4 + 1);
    }
    values.insert(values.end(), v.begin(), v.end());
    input->PushBatch(FixtureBatch(schema, {k, v}));
  }
  input->finished = true;
  input->Notify();
  auto plan = BindWindow(BindInput(schema), {"k"}, {{"v"}},
      {Col("v").Lag().Alias("prev"), RowNumber().Alias("n"), Col("v").CountDistinct().Alias("d")}).upstream;
  auto invoke = MakeWindowPipeline(std::make_shared<Input>(schema, input), plan, output, 3);
  std::vector<Batch> batches;
  bool started = false;
  size_t rounds = 0;
  auto query = RuntimeAccess::Start(session, [&](QueryState& state, size_t) {
    if (!std::exchange(started, true)) {
      CHECK(invoke(state, 0) == InvokeResult::Ready);
      for (size_t context : {1, 2, 1, 2}) while (invoke(state, context) == InvokeResult::Ready) {}
      CHECK(input->Count() == kRows / kBatch - 3 && !output->batch);
    }
    CHECK(++rounds < 100);
    for (size_t context : {2, 1, 0}) invoke(state, context);
    if (auto batch = output->TakeBatch()) batches.push_back(std::move(*batch));
    return output->finished && !output->batch ? InvokeResult::Finished : InvokeResult::Ready;
  });
  query->Wait();
  {
    const auto result = Table::FromBatches(plan->schema, std::move(batches));
    CHECK(Values(result, 1) == values);
    CHECK(Values(result, 2) == previous);
    CHECK(Values(result, 3) == numbers);
  }
  invoke = {};
  CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
}

// If the output needs no order, a range leaves as soon as it is done, whatever became of those before it. The output can
// be full in between. It ends after all ranges, not after the last one.
void WindowRangesLeaveInAnyOrder(bool partitioned, size_t room) {
  using namespace quixote::detail;
  ScopedSortSteps steps({.output = 5});
  auto runtime = MakeTestRuntime({1, 1, 256 << 20});
  Session session(runtime, 192 << 20);
  const Schema schema{{{"k", Type::Int64, false, {}}, {"v", Type::Int64, false, {}}}, {}};
  auto input = std::make_shared<OutputState>(), output = std::make_shared<OutputState>();
  constexpr int64_t kRows = 60, kBatch = 5;
  input->internal_sink = true;
  input->max_buffered = kRows / kBatch;
  output->ordered_output = false;
  output->max_buffered = room;
  for (int64_t row = 0; row < kRows; row += kBatch) {
    std::vector<Cell> k, v;
    for (int64_t i = row; i < row + kBatch; ++i) {
      k.push_back(i / 4);
      v.push_back(i);
    }
    input->PushBatch(FixtureBatch(schema, {k, v}));
  }
  input->finished = true;
  input->Notify();
  auto plan = BindWindow(BindInput(schema), partitioned ? std::vector<std::string>{"k"} : std::vector<std::string>{}, {{"v"}},
                         {Col("v").Lag().Alias("previous")}).upstream;
  auto invoke = MakeWindowPipeline(std::make_shared<Input>(schema, input), plan, output, 3);
  std::map<int64_t, Cell> previous;
  const auto take = [&] {
    while (auto batch = output->TakeBatch()) {
      const auto table = Table::FromBatches(plan->schema, {*batch});
      const auto values = Values(table, 1), results = Values(table, 2);
      for (size_t i = 0; i < values.size(); ++i) CHECK(previous.emplace(*values[i], results[i]).second);
    }
  };
  bool started = false;
  auto query = RuntimeAccess::Start(session, [&](QueryState& state, size_t) {
    if (!std::exchange(started, true)) {
      while (input->Count() == kRows / kBatch) CHECK(invoke(state, 0) == InvokeResult::Ready);
      for (size_t round = 0; round < 200; ++round) {
        for (size_t context : {1, 2}) invoke(state, context);
        take();
      }
      // Only the rows of the first range are missing. It has no more than one batch and the start of the next one.
      CHECK(input->Count() == 0 && !output->finished);
      CHECK(previous.size() >= kRows - 2 * kBatch && previous.size() < kRows && !previous.contains(0));
    }
    for (size_t round = 0; round < 200 && !output->finished; ++round) {
      for (size_t context : {0, 1, 2}) invoke(state, context);
      take();
    }
    CHECK(output->finished);
    return InvokeResult::Finished;
  });
  query->Wait();
  CHECK(previous.size() == kRows);
  for (const auto& [row, result] : previous) CHECK(result == (row % (partitioned ? 4 : kRows) ? Cell{row - 1} : Cell{}));
  invoke = {};
  CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
}

// Eight threads, ranges of five rows, and totals that pass from range to range. The grouping needs no order. So ranges
// finish far ahead of others that still wait for their totals.
void RunningTotalsBelowAGrouping() {
  using namespace quixote::detail;
  ScopedSortSteps steps({.output = 5});
  auto runtime = MakeTestRuntime({8, 1, 1 << 30});
  Session session(runtime, 1 << 30);
  const Schema schema{{{"one", Type::Int64, false, {}}, {"v", Type::Int64, false, {}}}, {}};
  constexpr int64_t kRows = 2000;
  std::vector<Batch> batches;
  for (int64_t row = 0; row < kRows; row += 50) {
    std::vector<Cell> v;
    for (int64_t i = row; i < row + 50; ++i) v.push_back(i);
    batches.push_back(FixtureBatch(schema, {std::vector<Cell>(50, 1), v}));
  }
  const auto input = Table::FromBatches(schema, std::move(batches));
  for (size_t round = 0; round < 20; ++round) {
    auto result = session.FromSource(std::make_shared<BatchesSource>(input))
        .Window({}, {{"v"}}, {Col("v").Sum().Alias("s"), DenseRank().Alias("r")})
        .GroupBy({Col("one")}, {Col("s").Sum(), Col("r").Sum(), Col("r").CountDistinct()}).Collect();
    CHECK(Values(result, 1) == (std::vector<Cell>{(kRows - 1) * kRows * (kRows + 1) / 6}));
    CHECK(Values(result, 2) == (std::vector<Cell>{kRows * (kRows + 1) / 2}));
    CHECK(Values(result, 3) == (std::vector<Cell>{kRows}));
  }
  CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
}

// Ranks, for the thread sanitizer. The first rows are equal, so they are one large range. Its context needs many steps to
// look at them. Meanwhile many other ranges finish, or wait if the rank needs a running total, as a dense one does.
void RanksBelowAGrouping(bool dense) {
  using namespace quixote::detail;
  ScopedSortSteps steps({.output = 5});
  // The estimate for the large range counts 32 MiB for five rows. With less than this only one range could be open.
  constexpr uint64_t kLimit = uint64_t{1} << 42;
  auto runtime = MakeTestRuntime({8, 1, kLimit});
  Session session(runtime, kLimit);
  const Schema schema{{{"one", Type::Int64, false, {}}, {"v", Type::Int64, false, {}}}, {}};
  constexpr int64_t kEqual = 5'000, kPairs = 500;
  std::vector<Cell> v(kEqual, 0);
  int64_t sum = kEqual;  // Of the ranks. The first group has rank 1.
  for (int64_t pair = 1; pair <= kPairs; ++pair) {
    v.insert(v.end(), 2, pair);
    sum += 2 * (dense ? pair + 1 : kEqual + 2 * pair - 1);
  }
  const auto rows = v.size();
  const auto input = Table::FromBatches(schema, {FixtureBatch(schema, {std::vector<Cell>(rows, 1), std::move(v)})});
  for (size_t round = 0; round < 20; ++round) {
    auto result = session.FromSource(std::make_shared<BatchesSource>(input))
        .Window({}, {{"v"}}, {(dense ? DenseRank() : Rank()).Alias("r"), Col("v").Lag().Alias("before")})
        .GroupBy({Col("one")}, {Col("r").Sum(), Col("r").CountDistinct(), Col("before").Count()}).Collect();
    CHECK(Values(result, 1) == (std::vector<Cell>{sum}));
    CHECK(Values(result, 2) == (std::vector<Cell>{1 + kPairs}));
    CHECK(Values(result, 3) == (std::vector<Cell>{int64_t(rows) - 1}));
  }
  CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
}

// A partition that fills several batches is a range too. The context that takes it leaves the input
// after it to the others. That does not hold for a function that can write a long string for every
// row: nobody knows what memory that needs, so its context takes all that follows.
void LargePartitionLeavesTheRestToOthers(bool repeats_text) {
  using namespace quixote::detail;
  ScopedSortSteps steps({.output = 5});
  auto runtime = MakeTestRuntime({1, 1, 256 << 20});
  Session session(runtime, 192 << 20);
  const Schema schema{{{"v", Type::Int64, false, {}}, {"k", Type::Utf8, false, {}}}, {}};
  auto storage = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 32 << 20);
  auto input = std::make_shared<OutputState>(), output = std::make_shared<OutputState>();
  // One partition of 12 rows and eight of 3 rows, in eight batches.
  constexpr size_t kRows = 36, kBatch = 5;
  const auto key = [](size_t row) { return std::string_view("abcdefghi").substr(row < 12 ? 0 : 1 + (row - 12) / 3, 1); };
  input->internal_sink = true;
  input->max_buffered = 8;
  std::vector<Cell> values, sums;
  for (size_t row = 0; row < kRows; ++row) {
    values.push_back(row);
    sums.push_back(row < 12 ? 66 : 3 * (row - row % 3) + 3);
  }
  for (size_t row = 0; row < kRows; row += kBatch) {
    const auto rows = std::min(kBatch, kRows - row);
    auto numbers = MutableBuffer::Allocate(storage, rows * sizeof(int64_t));
    for (size_t i = 0; i < rows; ++i) std::memcpy(numbers.data() + i * sizeof(int64_t), &*values[row + i], sizeof(int64_t));
    const std::vector<Column> columns{Column(std::move(numbers).Freeze()),
                                      MakeStrings(storage, rows, 4, [&](size_t i) { return StringValue(key(row + i)); })};
    input->PushBatch(MakeBatch(storage, schema, rows, columns));
  }
  input->finished = true;
  input->Notify();
  std::vector<Expr> functions{Col("v").Sum().Alias("sum")};
  if (repeats_text) functions.push_back(Col("k").Max().Alias("max"));
  auto plan = BindWindow(BindInput(schema), {"k"}, {}, functions).upstream;
  auto invoke = MakeWindowPipeline(std::make_shared<Input>(schema, input), plan, output, 3);
  std::vector<Batch> batches;
  bool started = false;
  size_t rounds = 0, rows = 0;
  auto query = RuntimeAccess::Start(session, [&](QueryState& state, size_t) {
    if (!std::exchange(started, true)) {
      // The end of the first partition is in the third batch.
      for (size_t batch = 0; batch < (repeats_text ? 2 : 3); ++batch) CHECK(invoke(state, 0) == InvokeResult::Ready);
      for (size_t context : {1, 2, 1, 2}) while (invoke(state, context) == InvokeResult::Ready) {}
      CHECK(input->Count() == (repeats_text ? 6 : 3) && !output->batch);
    }
    CHECK(++rounds < 200);
    for (size_t context : {2, 1, 0}) invoke(state, context);
    if (auto batch = output->TakeBatch()) {
      for (size_t r = 0; repeats_text && r < batch->num_rows(); ++r) CHECK(StringAt(Columns(*batch)[3], r) == key(rows + r));
      rows += batch->num_rows();
      batches.push_back(std::move(*batch));
    }
    return output->finished && !output->batch ? InvokeResult::Finished : InvokeResult::Ready;
  });
  query->Wait();
  {
    const auto result = Table::FromBatches(plan->schema, std::move(batches));
    CHECK(Values(result, 0) == values);
    CHECK(Values(result, 2) == sums);
  }
  invoke = {};
  CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
}

// Counting different values takes memory for each row of a partition. So a large partition is only a range if there
// is room for that, too. Otherwise its context takes all that follows, and the partitions come one after the other.
void LargePartitionNeedsRoomForItsFunctions(bool room) {
  using namespace quixote::detail;
  ScopedSortSteps steps({.output = 500});
  constexpr size_t kLimit = 192 << 20, kContexts = 3, kRows = 6000, kBatch = 500, kLarge = 4000;
  auto runtime = MakeTestRuntime({1, 1, kLimit});
  Session session(runtime, kLimit);
  const Schema schema{{{"k", Type::Int64, false, {}}, {"v", Type::Int64, false, {}}}, {}};
  auto input = std::make_shared<OutputState>(), output = std::make_shared<OutputState>();
  input->internal_sink = true;
  input->max_buffered = kRows / kBatch;
  std::vector<Cell> expected;
  for (size_t row = 0; row < kRows; row += kBatch) {
    std::vector<Cell> k, v;
    for (size_t i = row; i < row + kBatch; ++i) {
      k.push_back(i < kLarge ? 0 : i / 250);
      v.push_back(i % 100);
      expected.push_back(100);
    }
    input->PushBatch(FixtureBatch(schema, {k, v}));
  }
  input->finished = true;
  input->Notify();
  std::vector<Expr> functions;
  for (int f = 0; f < 10; ++f) functions.push_back(Col("v").CountDistinct().Alias("d" + std::to_string(f)));
  auto plan = BindWindow(BindInput(schema), {"k"}, {}, functions).upstream;
  auto invoke = MakeWindowPipeline(std::make_shared<Input>(schema, input), plan, output, kContexts);
  MutableBuffer ballast;
  std::vector<Batch> batches;
  bool started = false;
  size_t rounds = 0;
  auto query = RuntimeAccess::Start(session, [&](QueryState& state, size_t) {
    if (!std::exchange(started, true)) {
      CHECK(invoke(state, 0) == InvokeResult::Ready);
      // Each context has to have 32 MiB for a range of the usual size. The results and indexes of the large partition
      // are below 500 KiB, and the functions keep more than 1 MiB for it.
      const auto used = state.budget()->state()->Used();
      ballast = MutableBuffer::Allocate(state.budget(), kLimit - used - kContexts * (32 << 20) - (room ? 4 << 20 : 1 << 20));
      while (input->Count() > (kRows - kLarge) / kBatch - 1 && invoke(state, 0) == InvokeResult::Ready) {}
      for (size_t context : {1, 2, 1, 2}) while (invoke(state, context) == InvokeResult::Ready) {}
      CHECK((input->Count() < (kRows - kLarge) / kBatch - 1) == room);
      ballast = {};
    }
    CHECK(++rounds < 1000);
    for (size_t context : {2, 1, 0}) invoke(state, context);
    if (auto batch = output->TakeBatch()) batches.push_back(std::move(*batch));
    return output->finished && !output->batch ? InvokeResult::Finished : InvokeResult::Ready;
  });
  query->Wait();
  {
    const auto result = Table::FromBatches(plan->schema, std::move(batches));
    CHECK(Values(result, 2) == expected && Values(result, 11) == expected);
  }
  invoke = {};
  CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
}

// A window without partitions needs only the rows that its functions reach. So a range leaves as
// soon as those have arrived, whatever the size of the batches they come in.
void WindowRowsLeaveBeforeTheInputEnds() {
  using namespace quixote::detail;
  ScopedSortSteps steps({.output = 5});
  auto runtime = MakeTestRuntime({1, 1, 256 << 20});
  Session session(runtime, 192 << 20);
  const Schema schema{{{"v", Type::Int64, false, {}}}, {}};
  auto input = std::make_shared<OutputState>(), output = std::make_shared<OutputState>();
  input->max_buffered = 4;
  auto plan = BindWindow(BindInput(schema), {}, {{"v"}}, {Col("v").Lead(2).Alias("next"), RowNumber().Alias("n")}).upstream;
  auto invoke = MakeWindowPipeline(std::make_shared<Input>(schema, input), plan, output, 2);
  std::vector<Cell> values, next, numbers;
  auto query = RuntimeAccess::Start(session, [&](QueryState& state, size_t) {
    // Runs until both contexts wait, and reads what they published.
    const auto drain = [&] {
      for (size_t waiting = 0; waiting < 2;) {
        waiting = 0;
        for (size_t context : {0, 1}) waiting += invoke(state, context) != InvokeResult::Ready;
        while (auto batch = output->TakeBatch()) {
          const auto table = Table::FromBatches(plan->schema, {*batch});
          for (const auto& [column, all] : {std::pair{0, &values}, {1, &next}, {2, &numbers}})
            std::ranges::copy(Values(table, column), std::back_inserter(*all));
          waiting = 0;
        }
      }
    };
    input->PushBatch(FixtureBatch(schema, {{10, 11, 12, 13, 14, 15}}));
    drain();
    CHECK(values.empty());  // The last row of the range needs one more row.
    input->PushBatch(FixtureBatch(schema, {{16}}));
    drain();
    CHECK(values.size() == 5 && !output->finished);
    input->PushBatch(FixtureBatch(schema, {{17, 18, 19, 20, 21, 22, 23, 24, 25}}));
    drain();
    CHECK(values.size() == 10 && !output->finished);
    input->finished = true;
    for (size_t round = 0; round < 10 && !output->finished; ++round) drain();
    CHECK(output->finished);
    return InvokeResult::Finished;
  });
  query->Wait();
  CHECK(values == (std::vector<Cell>{10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25}));
  CHECK(next == (std::vector<Cell>{12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25, {}, {}}));
  CHECK(numbers == (std::vector<Cell>{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}));
  invoke = {};
  CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
}

// A running total needs what all earlier ranges add up to. While the first range is not added up,
// one context can add up all others that may be open. When the first total is there, any
// context can evaluate them.
void WindowTotalsWaitWithoutAContext() {
  using namespace quixote::detail;
  ScopedSortSteps steps({.output = 5});
  auto runtime = MakeTestRuntime({1, 1, 256 << 20});
  Session session(runtime, 192 << 20);
  const Schema schema{{{"v", Type::Int64, false, {}}}, {}};
  auto input = std::make_shared<OutputState>(), output = std::make_shared<OutputState>();
  constexpr int64_t kRows = 60, kBatch = 5;
  input->max_buffered = output->max_buffered = kRows / kBatch;
  std::vector<Cell> values, sums, ranks;
  for (int64_t row = 0; row < kRows; row += kBatch) {
    std::vector<Cell> v;
    for (int64_t i = row; i < row + kBatch; ++i) {
      v.push_back(i);
      sums.push_back(i * (i + 1) / 2);
      ranks.push_back(i + 1);
    }
    values.insert(values.end(), v.begin(), v.end());
    input->PushBatch(FixtureBatch(schema, {v}));
  }
  input->finished = true;
  auto plan = BindWindow(BindInput(schema), {}, {{"v"}}, {Col("v").Sum().Alias("s"), DenseRank().Alias("r")}).upstream;
  auto invoke = MakeWindowPipeline(std::make_shared<Input>(schema, input), plan, output, 3);
  std::vector<Batch> batches;
  auto query = RuntimeAccess::Start(session, [&](QueryState& state, size_t) {
    // A range is taken once the first row after it is there, which is in the next batch.
    for (size_t batch : {0, 1}) CHECK((void(batch), invoke(state, 0)) == InvokeResult::Ready);
    CHECK(input->Count() == 10);
    while (invoke(state, 1) == InvokeResult::Ready) {}
    CHECK(input->Count() == 8 && invoke(state, 2) != InvokeResult::Ready);
    CHECK(invoke(state, 0) == InvokeResult::Ready);
    while (invoke(state, 2) == InvokeResult::Ready) {}
    CHECK(input->Count() == 8 && !output->Count());  // Two ranges are done, but not the first.
    for (size_t round = 0; round < 100 && !output->finished; ++round)
      for (const size_t context : {0, 1, 2}) (void)invoke(state, context);
    CHECK(output->finished);
    while (auto batch = output->TakeBatch()) batches.push_back(std::move(*batch));
    return InvokeResult::Finished;
  });
  query->Wait();
  {
    const auto result = Table::FromBatches(plan->schema, std::move(batches));
    CHECK(Values(result, 0) == values);
    CHECK(Values(result, 1) == sums);
    CHECK(Values(result, 2) == ranks);
  }
  invoke = {};
  CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
}

// The results of a range normally leave together. While memory is short they leave one by one,
// and the range is not evaluated further until they have.
void WindowRowsLeaveOneByOneWhileMemoryIsShort() {
  using namespace quixote::detail;
  const Schema schema{{{"v", Type::Int64, false, {}}}, {}};
  for (const bool scarce : {false, true}) {
    ScopedSortSteps steps({.output = 10});
    auto runtime = MakeTestRuntime({1, 1, 256 << 20});
    Session session(runtime, scarce ? 40 << 20 : 192 << 20);
    auto input = std::make_shared<OutputState>(), output = std::make_shared<OutputState>();
    input->max_buffered = 6;
    output->max_buffered = 2;
    auto plan = BindWindow(BindInput(schema), {}, {{"v"}}, {Col("v").Lag().Alias("previous")}).upstream;
    auto invoke = MakeWindowPipeline(std::make_shared<Input>(schema, input), plan, output, 2);
    // A range of ten rows from five batches gives five results.
    for (const int64_t first : {0, 2, 4, 6, 8, 10}) input->PushBatch(FixtureBatch(schema, {{first, first + 1}}));
    input->finished = true;
    std::vector<Cell> values, previous;
    auto query = RuntimeAccess::Start(session, [&](QueryState& state, size_t) {
      const auto take = [&] {
        auto batch = output->TakeBatch();
        if (!batch) return false;
        const auto table = Table::FromBatches(plan->schema, {*batch});
        std::ranges::copy(Values(table, 0), std::back_inserter(values));
        std::ranges::copy(Values(table, 1), std::back_inserter(previous));
        return true;
      };
      while (!output->Count()) (void)invoke(state, 0);
      CHECK(take());
      CHECK(take() != scarce);
      if (scarce) {
        // Two more results fit the output. Then the range waits with the next one.
        while (invoke(state, 0) != InvokeResult::OutputBlocked) {}
        CHECK(invoke(state, 0) == InvokeResult::OutputBlocked && output->Count() == 2);
        // The other context has no range, but can publish what waits for room.
        CHECK(take() && output->Count() == 1);
        (void)invoke(state, 1);
        CHECK(output->Count() == 2);
      }
      for (size_t round = 0; round < 50 && !output->finished; ++round) {
        for (const size_t context : {0, 1}) (void)invoke(state, context);
        while (take()) {}
      }
      CHECK(output->finished);
      return InvokeResult::Finished;
    });
    query->Wait();
    CHECK(values == (std::vector<Cell>{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11}));
    CHECK(previous == (std::vector<Cell>{{}, 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10}));
    invoke = {};
    CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
  }
}

// A window on one thread fills its output in one call. The thread that made the call goes on with
// the first batch, and the others can only be woken for more if there are more.
void SerialWindowFillsItsOutput() {
  using namespace quixote::detail;
  const Schema schema{{{"v", Type::Int64, false, {}}}, {}};
  // Each function takes a step of its own for every batch.
  for (const auto& [functions, room] : std::vector<std::pair<size_t, size_t>>{{1, 1}, {1, 3}, {1, 100}, {3, 1}, {3, 3}, {3, 100}}) {
    auto runtime = MakeTestRuntime({1, 1, 16 << 20});
    Session session(runtime, 8 << 20);
    auto input = std::make_shared<OutputState>(), output = std::make_shared<OutputState>();
    output->max_buffered = room;
    input->max_buffered = 5;
    // Each input batch gives an output batch.
    for (int64_t b = 0; b < 5; ++b) input->PushBatch(FixtureBatch(schema, {{2 * b, 2 * b + 1}}));
    input->finished = true;
    std::vector<Expr> sums_of_all;
    for (size_t f = 0; f < functions; ++f) sums_of_all.push_back(Col("v").Sum().Alias("s" + std::to_string(f)));
    auto plan = BindWindow(BindInput(schema), {}, {}, sums_of_all).upstream;
    auto invoke = MakeWindowPipeline(std::make_shared<Input>(schema, input), plan, output, 4);
    std::vector<Cell> values, sums;
    auto query = RuntimeAccess::Start(session, [&, functions = functions, room = room](QueryState& state, size_t) {
      while (!output->Count()) CHECK(invoke(state, 0) != InvokeResult::OutputBlocked);
      CHECK(output->Count() == std::min<size_t>(room, 5));
      CHECK(output->finished == (room == 100));
      while (true) {
        while (auto batch = output->TakeBatch()) {
          const auto table = Table::FromBatches(plan->schema, {*batch});
          std::ranges::copy(Values(table, 0), std::back_inserter(values));
          for (size_t f = 0; f < functions; ++f) std::ranges::copy(Values(table, 1 + f), std::back_inserter(sums));
        }
        if (output->finished) return InvokeResult::Finished;
        (void)invoke(state, 0);
      }
    });
    query->Wait();
    CHECK(values == (std::vector<Cell>{0, 1, 2, 3, 4, 5, 6, 7, 8, 9}));
    CHECK(sums == std::vector<Cell>(10 * functions, 45));
    invoke = {};
    CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
  }
}

// A result can repeat one long string in every row. Batches of such results may not take the memory
// that a later one needs, however much room for batches the output has. The texts grow a lot from
// one group of equal keys to the next, and each group is a batch.
void SerialWindowLeavesMemoryForItsOutput(bool partitioned) {
  using namespace quixote::detail;
  const Schema schema{{{"k", Type::Int64, false, {}}, {"t", Type::Utf8, false, {}}}, {}};
  constexpr size_t kRows = 3;
  struct Case {
    std::vector<size_t> lengths;
    uint64_t limit;
    size_t first;  // How many batches one call makes at first.
  };
  for (const auto& [lengths, limit, first] : {Case{{20, 21, 22, 23, 24}, 10 << 20, 5}, Case{std::vector<size_t>(5, 1 << 20), 10 << 20, 1},
                                              Case{{1 << 10, 16 << 10, 256 << 10, 2400 << 10, 2401 << 10}, 14 << 20, 1}}) {
    auto storage = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 32 << 20);
    auto runtime = MakeTestRuntime({1, 1, 24 << 20});
    Session session(runtime, limit);
    auto input = std::make_shared<OutputState>(), output = std::make_shared<OutputState>();
    input->max_buffered = lengths.size();
    output->max_buffered = 100;
    for (size_t b = 0; b < lengths.size(); ++b) {
      auto keys = MutableBuffer::Allocate(storage, kRows * sizeof(int64_t));
      const auto key = static_cast<int64_t>(b);
      for (size_t r = 0; r < kRows; ++r) std::memcpy(keys.data() + r * sizeof(key), &key, sizeof(key));
      const std::string text(lengths[b], 'w');  // Longer texts of one letter are greater.
      const std::vector<Column> columns{Column(std::move(keys).Freeze()),
          MakeStrings(storage, kRows, 4, [&](size_t r) { return StringValue(r ? std::string_view("w") : std::string_view(text)); })};
      input->PushBatch(MakeBatch(storage, schema, kRows, columns));
    }
    input->finished = true;
    const std::vector<std::string> partitions(partitioned, "k");
    const std::vector<SortKey> order(!partitioned, SortKey{"k"});
    auto plan = BindWindow(BindInput(schema), partitions, order, {Col("t").Max().Alias("m")}).upstream;
    auto invoke = MakeWindowPipeline(std::make_shared<Input>(schema, input), plan, output, 4);
    size_t rows = 0;
    auto query = RuntimeAccess::Start(session, [&](QueryState& state, size_t) {
      while (!output->Count() && !output->finished) (void)invoke(state, 0);
      if (!rows && !partitioned) CHECK(output->Count() == first);
      while (auto batch = output->TakeBatch()) {
        for (size_t r = 0; r < batch->num_rows(); ++r, ++rows)
          CHECK(StringAt(Columns(*batch)[2], r)->size() == lengths[rows / kRows]);
      }
      return output->finished ? InvokeResult::Finished : InvokeResult::Ready;
    });
    query->Wait();
    CHECK(rows == kRows * lengths.size());
    invoke = {};
    CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
  }
}

// State for each context would exceed the budget. A few rows need none of it, with partitions or
// without.
void SmallWindowBudgetWithManyContexts() {
  using namespace quixote::detail;
  const Schema schema{{{"k", Type::Int64, false, {}}, {"v", Type::Int64, false, {}}}, {}};
  for (const bool partitioned : {true, false}) {
    auto runtime = MakeTestRuntime({1, 1, 8 << 20});
    Session session(runtime, 256 << 10);
    auto input = std::make_shared<OutputState>(), output = std::make_shared<OutputState>();
    input->batch = FixtureBatch(schema, {{1, 1, 2}, {3, 4, 5}});
    input->finished = true;
    std::vector<Expr> sums;
    for (int f = 0; f < 20; ++f) sums.push_back(Col("v").Sum().Alias("s" + std::to_string(f)));
    auto plan = BindWindow(BindInput(schema), partitioned ? std::vector<std::string>{"k"} : std::vector<std::string>{},
                           {{"v"}}, sums).upstream;
    auto invoke = MakeWindowPipeline(std::make_shared<Input>(schema, input), plan, output, 1024);
    std::vector<Batch> batches;
    auto query = RuntimeAccess::Start(session, [&](QueryState& state, size_t index) {
      const auto result = invoke(state, index);
      if (auto batch = output->TakeBatch()) batches.push_back(std::move(*batch));
      return output->finished ? InvokeResult::Finished : result;
    });
    query->Wait();
    const auto result = Table::FromBatches(plan->schema, std::move(batches));
    for (size_t f = 0; f < 20; ++f)
      CHECK(Values(result, 2 + f) == (partitioned ? std::vector<Cell>{3, 7, 5} : std::vector<Cell>{3, 7, 12}));
  }
}

void ShortQueryRunsDuringWindowReduction(bool ordered) {
  using namespace quixote::detail;
  const GiveWayAtOnce at_once;
  auto runtime = MakeTestRuntime({1, 1, 16 << 20});
  Session large(runtime, 8 << 20), small(runtime, 1 << 20);
  constexpr size_t rows = 32768;
  const Schema schema{{{"x", Type::Int64, false, {}}}, {}};
  std::vector<Cell> values(rows, 2);
  values.front() = 1;
  auto channel = std::make_shared<OutputState>(), output = std::make_shared<OutputState>();
  channel->batch = FixtureBatch(schema, {values});
  channel->finished = true;
  std::vector<SortKey> order;
  if (ordered) order.push_back({"x"});
  // Supply the same sorted input that the upstream sort would publish.
  auto plan = BindWindow(BindInput(schema), {}, order, {Col("x").Sum().Alias("s")}).upstream;
  auto invoke = MakeWindowPipeline(std::make_shared<Input>(schema, channel), plan, output);
  std::shared_ptr<QueryState> short_query;
  size_t reduction_steps = 0, first_batch_step = 0, delivered = 0;
  bool ran_before_first_batch = false;
  auto query = RuntimeAccess::Start(large, [&](QueryState& state, size_t index) {
    const bool reducing = !channel->batch;
    if (reducing) ++reduction_steps;
    auto result = invoke(state, index);
    if (output->batch) {
      if (!delivered) first_batch_step = reduction_steps;
      const auto& batch = *output->batch;
      const auto sums = Values(Table::FromBatches(batch.schema(), {batch}), 1);
      for (auto sum : sums) {
        CHECK(sum == (ordered && delivered == 0 ? 1 : 2 * rows - 1));
        ++delivered;
      }
      output->batch.reset();
    }
    // Admit work after two post-EOF steps, with a frame needing eight quanta.
    if (reduction_steps == 2) {
      short_query = RuntimeAccess::Start(small, [&](QueryState&, size_t) {
        ran_before_first_batch = delivered == 0;
        return InvokeResult::Finished;
      });
    }
    return output->finished ? InvokeResult::Finished : result;
  });
  query->Wait();
  CHECK(short_query);
  short_query->Wait();
  CHECK(ran_before_first_batch);
  CHECK(first_batch_step >= rows / 4096);
  CHECK(delivered == rows);
}

// The tests of large limits shrink the sizes at which the sort looks for a bound, so that some dozens of rows are enough:
// heaps for limits of up to 4, and a sample of 10 rows from four times as many as the limit.
constexpr quixote::detail::SortStepRows kSmallLimits{.output = 8, .heap = 4, .heaps = 4, .sample = 10, .cut = 4};

struct LimitedSort {
  quixote::Schema schema;
  std::vector<std::pair<uint64_t, quixote::Batch>> batches;  // With the place of their first row in the source.
  std::vector<quixote::SortKey> keys;
  uint64_t limit;
};

// Counts `cuts` with one context only.
quixote::Table SortWithLimit(const std::shared_ptr<quixote::Runtime>& runtime, const LimitedSort& sort, size_t contexts, size_t* cuts = nullptr) {
  using namespace quixote::detail;
  Session session(runtime, 192 << 20);
  auto channel = std::make_shared<OutputState>(), output = std::make_shared<OutputState>();
  channel->ordered_output = false;
  channel->internal_sink = true;
  channel->max_buffered = sort.batches.size() + 1;
  for (const auto& [ordinal, batch] : sort.batches) channel->PushBatch(batch, ordinal);
  channel->finished = true;
  channel->Notify();
  auto plan = std::make_shared<BoundPlan>(BindSort(BindInput(sort.schema), sort.keys));
  plan->row_limit = sort.limit;
  auto invoke = MakeSortPipeline(std::make_shared<Input>(sort.schema, channel), plan, output, true, contexts);
  auto query = RuntimeAccess::Start(session, [&](QueryState& state, size_t index) {
    const auto before = cuts ? channel->Count() : 0;
    const auto result = invoke(state, index);
    // A call that leaves the input alone, although there is some, looks for a bound or drops rows.
    if (before && channel->Count() == before) ++*cuts;
    std::lock_guard lock(output->mutex);
    if (!output->table) return result;
    state.Wake();
    return InvokeResult::Finished;
  }, {}, {}, contexts);
  query->Wait();
  return *output->table;
}

using MaybeValues = std::vector<std::optional<int64_t>>;

// The rows of a stable sort by these values, with nulls last or first.
std::vector<Cell> StableOrder(const MaybeValues& values, bool descending, bool nulls_first, size_t limit) {
  std::vector<int64_t> order(values.size());
  std::iota(order.begin(), order.end(), int64_t{0});
  std::ranges::stable_sort(order, [&](int64_t a, int64_t b) {
    if (!values[a] || !values[b]) return values[a].has_value() != values[b].has_value() && values[a].has_value() != nulls_first;
    return descending ? *values[a] > *values[b] : *values[a] < *values[b];
  });
  return {order.begin(), order.begin() + limit};
}

// Keys for the tests of limits, from numbers of at most 40 bits. `width` is that of the values of a decimal.
quixote::detail::Column LimitKeys(const std::shared_ptr<quixote::detail::QueryBudget>& storage, quixote::Type type,
                                  std::span<const std::optional<int64_t>> values, size_t width) {
  using namespace quixote::detail;
  if (type == Type::Utf8) {
    std::vector<std::string> texts;
    // All of the same length, so that they sort like the numbers.
    for (const auto value : values) texts.push_back(std::to_string((int64_t{1} << 50) + value.value_or(0)));
    return MakeStrings(storage, values.size(), 4, [&](size_t i) { return values[i] ? StringValue(texts[i]) : StringValue(); });
  }
  const bool nulls = !std::ranges::all_of(values, [](const auto& value) { return value.has_value(); });
  auto out = MutableBuffer::Allocate(storage, values.size() * width);
  auto valid = MutableBuffer::Allocate(storage, (values.size() + 7) / 8);
  std::memset(out.data(), 0, out.size());
  std::memset(valid.data(), 0, valid.size());
  // Under a null can be anything. Here it is the least or the greatest value, which would win if somebody looked at it.
  std::array<int64_t, 2> hidden{};
  for (const auto value : values) if (value) hidden = {*value, *value};
  for (const auto value : values) if (value) hidden = {std::min(hidden[0], *value), std::max(hidden[1], *value)};
  for (size_t i = 0; i < values.size(); ++i) {
    if (values[i]) valid.data()[i / 8] |= std::byte(1U << (i % 8));
    const Int128 number = values[i].value_or(hidden[i % 2]);
    const double real = double(values[i].value_or(hidden[i % 2])) / 2;
    // Little-endian, so these are the lowest bytes of a number.
    if (type == Type::Float64) std::memcpy(out.data() + i * width, &real, width);
    else std::memcpy(out.data() + i * width, &number, width);
  }
  const bool narrow = type.id() == TypeId::Decimal128 && width < 16;
  return Column(std::move(out).Freeze(), nulls ? std::move(valid).Freeze() : Buffer(), 0, uint8_t(narrow ? width : 0));
}

// A limit gives the rows of a stable sort. That is easy to get wrong for a limit that is too large for a heap: the sort
// guesses a bound from a sample, counts, and drops rows of batches that come later, in any order and with decimals of 4,
// 8 or 16 bytes. Hundreds of small inputs, always the same ones, meet these in many combinations.
void LimitsAreStableSorts() {
  using namespace quixote::detail;
  const Schema id_schema{{{"id", Type::Int64, false, {}}}, {}};
  auto storage = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 32 << 20);
  auto runtime = MakeTestRuntime({3, 1, 256 << 20});
  for (unsigned seed = 0; seed < 600; ++seed) {
    std::mt19937 random(seed);
    const auto pick = [&](auto... options) {
      const std::array all{int64_t(options)...};
      return all[random() % all.size()];
    };
    // In these, only the place in the input decides. The batches arrive almost backwards, so new ones keep winning, and the
    // sort has to drop many that it has.
    const bool ties = seed % 8 == 0;
    ScopedSortSteps steps({.order = size_t(pick(12, 1000)), .output = 8, .heap = 4, .heaps = 4, .sample = size_t(ties ? 1000 : pick(10, 40, 1000)), .cut = 4});
    const auto type = std::array{Type(Type::Int64), Type(Type::Float64), Type::Decimal128(18, 0), Type::Decimal128(18, 0), Type(Type::Utf8)}[seed % 5];
    const Schema schema{{{"k", type, true, {}}, {"id", Type::Int64, false, {}}}, {}};
    const auto rows = ties ? 400 : pick(30, 400), most = ties ? 4 : pick(4, 400), distinct = ties ? 1 : pick(3, 40, 1000),
               trend = ties ? 0 : pick(-20, -1, 0, 0, 1), nulls = ties ? 0 : pick(0, 0, 10, 80);
    std::vector<std::pair<int64_t, int64_t>> parts;  // The first row of each batch, and how many it has.
    for (int64_t first = 0; first < rows; first += parts.back().second)
      parts.emplace_back(first, std::min<int64_t>(rows - first, 1 + random() % most));
    if (ties) {
      std::ranges::reverse(parts);
      for (size_t i = 1; i < parts.size(); i += 2) if (pick(0, 1)) std::swap(parts[i - 1], parts[i]);
    } else if (pick(0, 1)) {  // Otherwise they arrive in the order of the source.
      std::ranges::shuffle(parts, random);
    }
    std::vector<std::pair<uint64_t, Batch>> batches;
    MaybeValues values(rows);
    int64_t arrived = 0;
    for (const auto& [first, count] : parts) {
      const size_t width = type.id() == TypeId::Decimal128 ? pick(4, 8, 16) : 8;
      const auto scale = type.id() == TypeId::Decimal128 && width > 4 ? int64_t{1} << 32 : 1;
      std::vector<Cell> ids;
      for (auto row = first; row < first + count; ++row, ++arrived) {
        if (int64_t(random() % 100) >= nulls) values[row] = (int64_t(random() % distinct) - distinct / 2 + trend * arrived) * scale;
        ids.push_back(row);
      }
      const std::vector<Column> columns{LimitKeys(storage, type, std::span(values).subspan(first, count), width),
                                        Columns(FixtureBatch(id_schema, {ids}))[0]};
      batches.emplace_back(first, MakeSinkBatch(storage, schema, count, columns));
    }
    const bool descending = pick(0, 1), nulls_first = pick(0, 1), second_key = pick(0, 0, 1);
    const auto limit = std::min(rows, pick(2, 3, 5, 7, 20));
    LimitedSort sort{schema, batches, {{"k", descending, nulls_first}}, uint64_t(limit)};
    auto expected = StableOrder(values, descending, nulls_first, limit);
    if (second_key) {  // It puts equal rows into the opposite order.
      sort.keys.push_back({"id", true, false});
      expected = StableOrder({values.rbegin(), values.rend()}, descending, nulls_first, limit);
      for (auto& row : expected) row = rows - 1 - *row;
    }
    CHECK(Values(SortWithLimit(runtime, sort, pick(1, 1, 3)), 1) == expected);
  }
}

// A heap takes up to 2,048 rows in a step. If the last row of a batch is better than those it has, it begins at the end of
// the batch, and in each step with as many rows as it holds. No row may be left out where two of these pieces meet, and
// equal rows keep their order, whatever came first. So the batches have several steps, and the rows rise, fall or mislead.
void HeapsTakeLongBatchesFromEitherEnd() {
  using namespace quixote::detail;
  using Shape = int64_t (*)(int64_t row);
  constexpr int64_t kRows = 2600;  // Little more than one step.
  // From one of these rows to the next it is 120 to 135 rows.
  static constexpr auto rare = [](int64_t row) {
    int64_t at = 0;
    for (int64_t distance = 120; at < row % 2040; ++distance) at += distance;
    return at == row % 2040;
  };
  const std::array<Shape, 10> shapes{
      [](int64_t row) { return row; },
      [](int64_t row) { return kRows - row; },
      [](int64_t row) { return row / 200; },         // Each value many times, as days in a log.
      [](int64_t row) { return row % 900; },         // Rises again and again.
      [](int64_t) { return int64_t{7}; },
      [](int64_t row) { return row - (row % 2048 > 2040 ? 5000 : 0); },             // The last rows of a step mislead.
      [](int64_t row) { return row + (row % 32 == 0 || row % 32 == 31 ? 20'000 : 0); },  // Winners on both sides of each step.
      [](int64_t row) { return row * 7919 % kRows; },
      // Few rows win. The heap looks at 64 together, counted from the last winner, and the next is at each place among them.
      [](int64_t row) { return rare(row) ? 5000 + row : 5000; },
      [](int64_t row) { return rare(row) ? 5000 - row : 5000; },
  };
  // An odd number, so that each has NULLs in every second shape.
  const std::array<std::pair<Type, size_t>, 7> types{{{Type::Int64, 8}, {Type::Int16, 2}, {Type::Date32, 4}, {Type::Float64, 8},
                                                      {Type::Int32, 4}, {Type::Decimal128(38, 0), 16}, {Type::Utf8, 8}}};
  auto storage = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 32 << 20);
  auto runtime = MakeTestRuntime({3, 1, 256 << 20});
  std::mt19937 random(3);
  const auto pick = [&](auto... options) {
    const std::array all{int64_t(options)...};
    return all[random() % all.size()];
  };
  bool nulls = false;
  for (const auto shape : shapes) for (const auto& [type, width] : types) {
    nulls = !nulls;
    const Schema schema{{{"k", type, true, {}}, {"l", Type::Int64, false, {}}, {"id", Type::Int64, false, {}}}, {}};
    MaybeValues keys, second, ids;
    for (int64_t row = 0; row < kRows; ++row) {
      keys.push_back(nulls && random() % 100 == 0 ? std::nullopt : std::optional(shape(row)));
      second.push_back(row * 7919 % 13);
      ids.push_back(row);
    }
    const auto rows = pick(kRows, 2100);  // Of a batch.
    std::vector<std::pair<uint64_t, Batch>> batches;
    for (int64_t first = 0; first < kRows; first += rows) {
      const auto count = std::min(rows, kRows - first);
      const auto part = [&](const MaybeValues& values) { return std::span(values).subspan(first, count); };
      batches.emplace_back(first, MakeSinkBatch(storage, schema, count, std::vector<Column>{
          LimitKeys(storage, type, part(keys), width), LimitKeys(storage, Type::Int64, part(second), 8), LimitKeys(storage, Type::Int64, part(ids), 8)}));
    }
    for (const auto& [descending, nulls_first] : {std::pair{false, false}, {true, true}, {true, false}}) {
      const bool two_keys = pick(0, 1);
      std::vector<SortKey> by{{"k", descending, nulls_first}};
      if (two_keys) by.push_back({"l", true, false});
      // First by the second key, so that this order stays among equal first keys.
      std::vector<int64_t> order(kRows);
      std::iota(order.begin(), order.end(), int64_t{0});
      if (two_keys) std::ranges::stable_sort(order, std::greater{}, [&](int64_t row) { return *second[row]; });
      std::ranges::stable_sort(order, [&](int64_t a, int64_t b) {
        if (!keys[a] || !keys[b]) return keys[a].has_value() != keys[b].has_value() && keys[a].has_value() != nulls_first;
        return descending ? *keys[a] > *keys[b] : *keys[a] < *keys[b];
      });
      for (const auto limit : {int64_t{1}, int64_t{10}, pick(600, 600, 600, 2048, 2049, kRows)})
        CHECK(Values(SortWithLimit(runtime, {schema, batches, by, uint64_t(limit)}, pick(1, 3)), 2) == std::vector<Cell>(order.begin(), order.begin() + limit));
    }
  }
}

// The sort leaves out the rows before the offset itself.
void OffsetsOfLongLimits() {
  constexpr int64_t kRows = 3000;
  const Schema schema{{{"k", Type::Int64, false, {}}, {"id", Type::Int64, false, {}}}, {}};
  std::vector<Cell> keys, ids;
  for (int64_t row = 0; row < kRows; ++row) {
    keys.push_back(row / 200);
    ids.push_back(row);
  }
  Session session(MakeTestRuntime({3, 1, 256 << 20}), 192 << 20);
  const auto table = session.FromTable(Table::FromBatches(schema, {FixtureBatch(schema, {keys, ids})}));
  for (const auto& [limit, offset] : {std::pair{2048, 0}, {2049, 0}, {2500, 0}, {10, 5}, {700, 2000}, {2000, 48}, {3001, 0}, {3001, 2000}, {5, 3000}}) {
    const auto end = std::min<int64_t>(kRows, int64_t{limit} + offset);
    auto expected = StableOrder(keys, true, true, end);
    expected.erase(expected.begin(), expected.begin() + offset);
    for (const size_t contexts : {1, 3})
      CHECK(Values(table.Sort({{"k", true, true}}).Limit(limit, offset).Collect({.max_contexts = contexts}), 1) == expected);
  }
}

// The projection makes a text of its own, which counts towards the memory limit, and hands on its rows in order. So the memory
// runs short in the middle of a batch, and equal rows end up in different files. A value made from numbers alone would be
// computed only after the sort.
void EqualRowsKeepTheirOrderInDifferentFiles() {
  constexpr int64_t kRows = 40'000;
  const auto folder = MakeTestDirectory("quixote-sort-equal-rows");
  {
    const auto runtime = MakeTestRuntime({1, 1, 64 << 20, folder});
    Session session(runtime, 32 << 20);
    std::vector<Cell> keys;
    for (int64_t row = 0; row < kRows; ++row) keys.push_back(row / 3000);
    session.RegisterTable("t", session.Sql("SELECT i // 3000 AS k, i AS id, 'a text of 16 byt' AS s FROM range(" + std::to_string(kRows) + ") r(i)").Collect());
    const auto rows = session.Sql("SELECT k, id, upper(s) AS s FROM t");
    for (const uint64_t limit : {2000, 5000}) {
      const auto expected = StableOrder(keys, true, true, limit);
      const auto spilled = runtime->stats().total_spilled_bytes;
      for (uint64_t kib = 1024; kib < 4096; kib += 256)
        CHECK(Values(rows.Sort({{"k", true, true}}).Limit(limit).Collect({.memory_limit = kib << 10}), 1) == expected);
      CHECK(runtime->stats().total_spilled_bytes > spilled);
    }
  }
  std::filesystem::remove_all(folder);
}

// The search for a bound looks at ten of 400 rows. Here those come before all others, so fewer rows than the limit come
// before the bound that they suggest. In two cases, one batch makes that hard to see. Either it stores its decimals in 4
// bytes, and none of them can be compared with the bound without losing its upper half. Or it only has nulls, which come
// last, but hide a number that would come first.
enum class Misleading { Integers, Decimals, Nulls };
void MisleadingSampleGivesNoBound(Misleading kind) {
  using namespace quixote::detail;
  const bool decimals = kind == Misleading::Decimals;
  auto sizes = kSmallLimits;
  sizes.cut = 40;
  ScopedSortSteps steps(sizes);
  auto storage = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 1 << 20);
  const Schema schema{{{"k", decimals ? Type::Decimal128(18, 0) : Type(Type::Int64), true, {}}, {"id", Type::Int64, false, {}}}, {}};
  const Schema id_schema{{{"id", Type::Int64, false, {}}}, {}};
  constexpr std::array<int64_t, 6> kBatches{0, 100, 200, 220, 400, 500};
  constexpr int64_t kSearched = 400;
  // Between two numbers there is room for one more. Those in 4 bytes are the only ones above zero.
  const auto narrow = [&](int64_t row) { return decimals && row >= 200 && row < 220; };
  const auto key = [&](int64_t number, bool narrow) { return narrow || !decimals ? number : (number - 4000) * (int64_t{1} << 32); };
  std::vector<int64_t> sample;
  for (uint64_t i = 0; i < sizes.sample; ++i) sample.push_back(int64_t(SampledRow(i, double(kSearched) / double(sizes.sample))));
  MaybeValues values;
  for (int64_t row = 0; row < kSearched; ++row) {
    values.push_back(key(2 * row + (std::ranges::find(sample, row) == sample.end() ? 2000 : 0), narrow(row)));
    if (kind == Misleading::Nulls && row >= 200 && row < 220) values.back().reset();
  }
  // The bound is the third row of the sample. One of the later rows, which come right after it, belongs to the result.
  std::ranges::sort(sample, {}, [&](int64_t row) { return values[size_t(row)].value_or(INT64_MAX); });
  CHECK(!narrow(sample[2]));
  for (int64_t row = kSearched; row < kBatches.back(); ++row) values.push_back(key(2 * sample[2] + 1, false));
  std::vector<std::pair<uint64_t, Batch>> batches;
  for (size_t b = 0; b + 1 < kBatches.size(); ++b) {
    const auto first = kBatches[b], count = kBatches[b + 1] - first;
    std::vector<Cell> ids;
    for (auto row = first; row < first + count; ++row) ids.push_back(row);
    const std::vector<Column> columns{LimitKeys(storage, schema.fields[0].type, std::span(values).subspan(first, count), narrow(first) ? 4 : 8),
                                      Columns(FixtureBatch(id_schema, {ids}))[0]};
    batches.emplace_back(first, MakeSinkBatch(storage, schema, count, columns));
  }
  CHECK(Values(SortWithLimit(MakeTestRuntime({1, 1, 256 << 20}), {schema, batches, {{"k"}}, 9}, 1), 1) == StableOrder(values, false, false, 9));
}

// The sort picks the rows of a batch that pass the bound 1,024 at a time. The best rows are at the end of the second batch, and
// the only nulls just before them.
void WinnersFarIntoABatch(bool nulls) {
  using namespace quixote::detail;
  auto sizes = kSmallLimits;
  sizes.sample = 1000;
  ScopedSortSteps steps(sizes);
  auto storage = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 1 << 20);
  const Schema schema{{{"k", Type::Int64, true, {}}, {"id", Type::Int64, false, {}}}, {}};
  constexpr int64_t kBatch = 1100;
  std::vector<std::pair<uint64_t, Batch>> batches;
  for (int64_t first : {int64_t{0}, kBatch}) {
    MaybeValues keys, ids;
    for (int64_t row = first; row < first + kBatch; ++row) {
      keys.push_back(row < 2 * kBatch - 5 ? 10 + row * 7 % kBatch : 2 * kBatch - row);
      if (nulls && row >= 2 * kBatch - 15 && row < 2 * kBatch - 5) keys.back().reset();
      ids.push_back(row);
    }
    const std::vector<Column> columns{LimitKeys(storage, Type::Int64, keys, 8), LimitKeys(storage, Type::Int64, ids, 8)};
    batches.emplace_back(first, MakeSinkBatch(storage, schema, kBatch, columns));
  }
  CHECK(Values(SortWithLimit(MakeTestRuntime({1, 1, 256 << 20}), {schema, batches, {{"k"}}, 5}, 1), 1) ==
        (std::vector<Cell>{2199, 2198, 2197, 2196, 2195}));
}

// The rows `keys` with their place, and a second key that is always the same.
quixote::Batch EqualSecondKeys(const std::shared_ptr<quixote::detail::QueryBudget>& storage, const quixote::Schema& schema,
                               int64_t first, const MaybeValues& keys) {
  using namespace quixote::detail;
  MaybeValues ids(keys.size()), equal(keys.size(), 3);
  for (size_t i = 0; i < ids.size(); ++i) ids[i] = first + int64_t(i);
  const std::vector<Column> columns{LimitKeys(storage, Type::Int64, keys, 8), LimitKeys(storage, Type::Int64, ids, 8),
                                    LimitKeys(storage, Type::Int64, equal, 8)};
  return MakeSinkBatch(storage, schema, keys.size(), columns);
}

// Of the rows whose keys are equal to those of the bound, the ones before it in the input belong to the result.
void TiesOfTheBound(bool two_keys) {
  using namespace quixote::detail;
  auto sizes = kSmallLimits;
  sizes.cut = 40;
  auto storage = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 1 << 20);
  const Schema schema{{{"k", Type::Int64, true, {}}, {"id", Type::Int64, false, {}}, {"equal", Type::Int64, false, {}}}, {}};
  std::vector<SortKey> keys{{"k", false, true}};
  if (two_keys) keys.push_back({"equal"});
  auto runtime = MakeTestRuntime({1, 1, 256 << 20});
  {
    // The bound among 400 rows is the sixth row of the sample. Two rows are less. Twenty are equal and come before it, and
    // twenty more after it.
    ScopedSortSteps steps(sizes);
    const auto sampled = [&](uint64_t i) { return SampledRow(i, 400.0 / double(sizes.sample)); };
    MaybeValues values(400, 9);
    for (size_t row = 0; row < 20; ++row) values[100 + row] = values[300 + row] = 2;
    for (uint64_t i = 0; i < sizes.sample; ++i) values[sampled(i)] = i < 2 ? 1 : i == 5 ? 2 : 9;
    const auto expected = StableOrder(values, false, true, 9);
    CHECK(Values(SortWithLimit(runtime, {schema, {{0, EqualSecondKeys(storage, schema, 0, values)}}, keys, 9}, 1), 1) == expected);
  }
  {
    // Here all are equal, so a row of the second batch only belongs to the result if it is null. It hides the same number.
    sizes.sample = 1000;
    sizes.cut = 4;
    ScopedSortSteps steps(sizes);
    MaybeValues first(200, 7), second = first;
    second[50] = second[70] = std::nullopt;
    CHECK(Values(SortWithLimit(runtime, {schema, {{0, EqualSecondKeys(storage, schema, 0, first)},
                                                  {200, EqualSecondKeys(storage, schema, 200, second)}}, keys, 5}, 1), 1) ==
          (std::vector<Cell>{250, 270, 0, 1, 2}));
  }
}

// A key can repeat at any distance. The sample must see all its values, also if it looks at one row for each repetition.
void SampleDoesNotFollowRepeatingKeys() {
  using namespace quixote::detail;
  for (uint64_t period = 2; period <= 64; ++period) {
    std::vector<size_t> seen(period);
    for (uint64_t i = 0; i < 64 * period; ++i) {
      const auto row = SampledRow(i, double(period));
      CHECK(row / period == i);  // Still one of every so many rows.
      ++seen[row % period];
    }
    CHECK(std::ranges::min(seen) >= 32 && std::ranges::max(seen) <= 104);
  }
}

// The sort looks for a bound at 20, 40, 80 and 160 rows. The last time it drops all but about a dozen, and the input ends
// there. All keys are equal, so only the places of these rows say which of them come first. Their batches did not arrive in
// that order.
void RowsKeepTheirPlacesInACut() {
  using namespace quixote::detail;
  auto sizes = kSmallLimits;
  sizes.sample = 1000;
  ScopedSortSteps steps(sizes);
  const Schema schema{{{"k", Type::Int64, false, {}}, {"id", Type::Int64, false, {}}}, {}};
  std::vector<std::pair<uint64_t, Batch>> batches;
  const auto arrive = [&](int64_t row) { batches.emplace_back(row, FixtureBatch(schema, {{7, 7}, {row, row + 1}})); };
  for (int64_t row = 158; row >= 16; row -= 2) arrive(row);
  for (const int64_t row : {4, 12, 0, 8, 6, 2, 14, 10}) arrive(row);
  CHECK(Values(SortWithLimit(MakeTestRuntime({1, 1, 256 << 20}), {schema, batches, {{"k"}}, 5}, 1), 1) == (std::vector<Cell>{0, 1, 2, 3, 4}));
}

// The search for a bound works on a few batches at a time.
void LargeLimitWorksInSteps() {
  using namespace quixote::detail;
  auto sizes = kSmallLimits;
  sizes.order = 12;
  ScopedSortSteps steps(sizes);
  const Schema schema{{{"k", Type::Int64, false, {}}, {"id", Type::Int64, false, {}}}, {}};
  std::vector<std::pair<uint64_t, Batch>> batches;
  // The values fall in pairs. So all rows win when they come, and the first of two equal ones goes first.
  constexpr int64_t kRows = 320, kBatch = 5;
  MaybeValues values;
  for (int64_t row = 0; row < kRows; row += kBatch) {
    std::vector<Cell> k, id;
    for (int64_t i = row; i < row + kBatch; ++i) {
      values.push_back((kRows - 1 - i) / 2);
      k.push_back(values.back());
      id.push_back(i);
    }
    batches.emplace_back(row, FixtureBatch(schema, {k, id}));
  }
  size_t cuts = 0;
  CHECK(Values(SortWithLimit(MakeTestRuntime({1, 1, 256 << 20}), {schema, batches, {{"k"}}, 9}, 1, &cuts), 1) == StableOrder(values, false, false, 9));
  // A step looks at three batches at most, and the first search alone has eight.
  CHECK(cuts >= 12);
}

// Every wake-up readies all contexts of a query. So a sort that empties a full queue wakes the
// producers that wait there once, when half of it is free, and nobody for the other batches. The second context stands
// for them. The order of the steps is chosen here, since a thread of the plain pool would go on with the first context
// until the end, and the second one would never have a turn.
void SortWakesProducersOnceForHalfAQueue() {
  using namespace quixote::detail;
  // The engine has made this batch. The runtime wakes all when a step lets go of memory of the application, and a heap
  // lets go of a batch in each step.
  Session maker(MakeTestRuntime({1, 1, 16 << 20}), 8 << 20);
  const auto batch = FirstBatch(maker.Sql("SELECT x + 0 AS x FROM (VALUES (5::BIGINT), (1), (4), (2), (3)) AS t(x)").Collect());
  const auto& schema = batch.schema();
  // The queue is full at 8 batches, or at 20 rows, which are 4 batches. A top-K of 2 rows keeps a heap.
  struct Case { size_t batches; uint64_t max_rows; std::optional<uint64_t> limit; std::vector<bool> blocked; };
  for (const auto& c : {Case{8, 0, {}, {true, true, true, false, false, false, false, false}},
                        Case{4, 20, {}, {true, false, false, false}},
                        Case{8, 0, 2, {true, true, true, false, false, false, false, false}}}) {
    auto [runtime, order] = ChosenOrder::Make({2, 1, 256 << 20});
    Session session(runtime, 192 << 20);
    size_t most = 0;
    for (uint64_t seed = 0; seed < 20; ++seed) {
      order->Seed(seed);
      auto input = std::make_shared<OutputState>(), output = std::make_shared<OutputState>();
      input->internal_sink = true;
      input->max_buffered = 8;
      input->max_buffered_rows = c.max_rows;
      for (size_t i = 0; i < c.batches; ++i) input->PushBatch(batch);
      CHECK(input->Full());
      input->producer_blocked = true;
      auto plan = std::make_shared<BoundPlan>(BindSort(BindInput(schema), {{"x"}}));
      plan->row_limit = c.limit;
      auto invoke = MakeSortPipeline(std::make_shared<Input>(schema, input), plan, output, true);
      std::vector<bool> blocked;
      size_t visits = 0;
      bool done = false;
      auto query = RuntimeAccess::Start(session, [&](QueryState& state, size_t index) {
        if (done) return InvokeResult::Finished;
        if (index == 1) {
          ++visits;
          return InvokeResult::Waiting;
        }
        const auto before = input->Count();
        const auto result = invoke(state, 0);
        if (input->Count() < before) blocked.push_back(input->producer_blocked);
        if (input->Count()) return result;
        done = true;
        state.Wake();
        return InvokeResult::Finished;
      }, {}, {}, 2);
      order->RunToEnd(*query);
      CHECK(blocked == c.blocked);
      CHECK(visits <= 2);  // when the query starts, and for the free half
      most = std::max(most, visits);
    }
    CHECK(most == 2);
  }
}

// If there is no memory for a frame of rows, several heaps write one row alone. If there is none for the result, a sort hands on
// half of it, or goes to disk after all. Here everything but `room` bytes is taken during one step, each of them in turn. In a step
// that has such a way out the sort has to go on. In the others it can also say that it needs more memory, but no row is ever lost.
void SortsWithoutRoomForAFrame(size_t contexts, std::optional<uint64_t> limit, bool to_disk, bool collect) {
  using namespace quixote::detail;
  constexpr uint64_t kMemory = 16 << 20;  // With less, several contexts would not keep a heap each.
  constexpr int64_t kRows = 600, kBatch = 100;
  ScopedSortSteps steps({.little = 0});  // So few rows would stay in memory.
  const auto path = MakeTestDirectory("quixote-sort-room");
  const Schema schema{{{"k", Type::Int64, true, {}}, {"id", Type::Int64, false, {}}}, {}};
  MaybeValues values;
  std::vector<Batch> batches;
  for (int64_t row = 0; row < kRows; row += kBatch) {
    std::vector<Cell> k, id;
    for (int64_t i = row; i < row + kBatch; ++i) {
      values.push_back(i * 7919 % 211);  // Each value two or three times.
      k.push_back(values.back());
      id.push_back(i);
    }
    batches.push_back(FixtureBatch(schema, {k, id}));
  }
  const auto expected = StableOrder(values, false, false, limit.value_or(kRows));
  struct Outcome { size_t steps = 0, writes = SIZE_MAX, hands_on = SIZE_MAX; bool answers = false; };  // The first step that does so.
  // The seed determines the order of the steps, so all runs with one seed are the same up to the chosen step.
  const auto run = [&](uint64_t seed, size_t chosen, uint64_t room) {
    auto [runtime, order] = ChosenOrder::Make({contexts, 1, 4 * kMemory, path});
    Session session(runtime, kMemory);
    order->Seed(seed);
    auto input = std::make_shared<OutputState>(), output = std::make_shared<OutputState>();
    input->internal_sink = true;
    input->max_buffered = batches.size();
    for (const auto& batch : batches) input->PushBatch(batch);
    input->finished = true;
    auto plan = std::make_shared<BoundPlan>(BindSort(BindInput(schema), {{"k"}}));
    plan->row_limit = limit;
    auto invoke = MakeSortPipeline(std::make_shared<Input>(schema, input), plan, output, collect, contexts);
    Outcome outcome;
    std::vector<Cell> got;
    std::optional<MutableBuffer> half, rest;
    size_t step = 0, before = 0;  // This one, and the one before it of the first context, which writes and hands on.
    bool done = false;
    auto query = RuntimeAccess::Start(session, [&](QueryState& state, size_t index) {
      if (done) return InvokeResult::Finished;
      step = outcome.steps++;
      if (runtime->stats().total_spilled_bytes) outcome.writes = std::min(outcome.writes, before);
      // When the sort has taken half of its input, so much is gone that it goes to disk.
      if (to_disk && !half && input->Count() <= batches.size() / 2) half.emplace(MutableBuffer::Allocate(state.budget(), kMemory / 2));
      if (step == chosen) rest.emplace(MutableBuffer::Allocate(state.budget(), kMemory - state.budget()->state()->Used() - room));
      const auto result = invoke(state, index);
      rest.reset();
      if (std::unique_lock lock(output->mutex); output->batch) {
        const auto part = Values(Table::FromBatches(schema, {*std::exchange(output->batch, {})}), 1);
        lock.unlock();
        outcome.hands_on = std::min(outcome.hands_on, step);
        got.insert(got.end(), part.begin(), part.end());
        state.Wake();
        return InvokeResult::Ready;
      }
      if (output->table) outcome.hands_on = before;  // It has the table one step after its last rows.
      if (!index) before = step;
      if (!output->table && !output->finished) return result;
      done = true;
      half.reset();
      state.Wake();
      return InvokeResult::Finished;
    }, {}, {}, contexts);
    try {
      order->RunToEnd(*query);
      outcome.answers = true;
      CHECK((collect ? Values(*output->table, 1) : got) == expected);
    } catch (const EngineError& error) {
      CHECK(error.code() == ErrorCode::ResourceLimit);
      rest.reset();
      half.reset();
    }
    return outcome;
  };
  // One context has only one order.
  for (uint64_t seed = 0; seed < (contexts > 1 ? 3 : 1); ++seed) {
    const auto usual = run(seed, SIZE_MAX, 0);
    CHECK(usual.answers && (usual.writes != SIZE_MAX) == to_disk);
    for (const uint64_t room : {512, 2048})
      for (size_t chosen = 0; chosen < usual.steps; ++chosen) {
        const auto outcome = run(seed, chosen, room);
        // One row with all that belongs to its frame needs more than 512 bytes. One context has no way out when it writes.
        if (to_disk ? chosen == usual.writes && contexts > 1 && room == 2048 : chosen == usual.hands_on) CHECK(outcome.answers);
      }
  }
  CHECK(std::filesystem::remove(path));
}

// Producers that sleep before a full queue wake up again, wherever the consumer pauses: when it has
// taken some batches, but not half of them, and when the input itself pauses before its last ones.
// A lost wake-up leaves the query asleep, so this test would not end.
void ProducersWakeAfterEachPause(std::optional<uint64_t> limit, bool cancel) {
  using namespace quixote::detail;
  auto runtime = MakeTestRuntime({4, 1, 256 << 20});
  Session session(runtime, 192 << 20);
  const Schema schema{{{"x", Type::Int64, false, {}}}, {}};
  auto input = std::make_shared<OutputState>(), output = std::make_shared<OutputState>();
  constexpr size_t kBatches = 40, kLast = 3, kQueue = 8, kProducers = 3;
  input->internal_sink = true;
  input->max_buffered = kQueue;
  auto plan = std::make_shared<BoundPlan>(BindSort(BindInput(schema), {{"x"}}));
  plan->row_limit = limit;
  auto invoke = MakeSortPipeline(std::make_shared<Input>(schema, input), plan, output, true);
  // The mutex of the input protects `made`. The test moves the two limits.
  size_t made = 0;
  std::atomic<size_t> may_make{kBatches - kLast}, may_take{0};
  std::atomic<unsigned> blocked{0};
  std::atomic<size_t> paused{SIZE_MAX}, starved{0};
  std::atomic<bool> done{false};
  auto query = RuntimeAccess::Start(session, [&](QueryState& state, size_t index) {
    if (done) return InvokeResult::Finished;
    if (index) {
      {
        std::lock_guard lock(input->mutex);
        if (input->Full()) {
          blocked |= 1U << index;
          blocked.notify_all();
          return input->BlockProducer();
        }
        if (made == may_make) return InvokeResult::Waiting;
        input->PushBatch(FixtureBatch(schema, {{int64_t(kBatches - made), int64_t(made)}}));
        if (++made == kBatches) input->finished = true;
        input->Notify();
      }
      state.Wake();
      return InvokeResult::Ready;
    }
    may_take.wait(0);  // Holds its thread, so that it can go on without a wake-up for the producers.
    const auto taken = [&] {
      std::lock_guard lock(input->mutex);
      return made - input->Count();
    };
    if (const auto now = taken(); now == may_take) {
      paused = now;
      paused.notify_all();
      return InvokeResult::Waiting;
    }
    const auto result = invoke(state, 0);
    if (output->table) {
      done = true;
      state.Wake();
      return InvokeResult::Finished;
    }
    if (result == InvokeResult::Waiting && taken() == kBatches - kLast) {
      starved = 1;
      starved.notify_all();
    }
    return result;
  }, {}, {}, 1 + kProducers);
  for (unsigned seen = 0; (seen = blocked.load()) != ((1U << kProducers) - 1) << 1;) blocked.wait(seen);
  may_take = 3;
  may_take.notify_all();
  paused.wait(SIZE_MAX);
  if (cancel) {
    session.Cancel();
    bool cancelled = false;
    try { query->Wait(); }
    catch (const EngineError& error) { cancelled = error.code() == ErrorCode::Cancelled; }
    CHECK(cancelled);
  } else {
    may_take = SIZE_MAX;
    query->Wake();
    starved.wait(0);
    may_make = kBatches;
    query->Wake();
    query->Wait();
    std::vector<Cell> expected;
    for (size_t i = 0; i < kBatches; ++i) expected.insert(expected.end(), {int64_t(i), int64_t(kBatches - i)});
    std::ranges::sort(expected);
    if (limit) expected.resize(*limit);
    CHECK(Values(*output->table) == expected);
  }
}

void UnorderedOrdinalSortPreservesTies() {
  using namespace quixote::detail;
  auto runtime = MakeTestRuntime({2, 1, 32 << 20});
  Session session(runtime, 16 << 20);
  auto run = [&](const Schema& schema, std::shared_ptr<BoundPlan> plan,
                 const std::vector<std::pair<uint64_t, Batch>>& batches) {
    auto channel = std::make_shared<OutputState>();
    channel->ordered_output = false;
    channel->internal_sink = true;
    channel->max_buffered = batches.size() + 1;
    for (const auto& [ordinal, batch] : batches) channel->PushBatch(batch, ordinal);
    channel->finished = true;
    auto output = std::make_shared<OutputState>();
    auto invoke = MakeSortPipeline(std::make_shared<Input>(schema, channel), plan, output, true);
    auto query = RuntimeAccess::Start(session, [invoke = std::move(invoke), output](QueryState& state, size_t index) {
      const auto result = invoke(state, index);
      return output->table ? InvokeResult::Finished : result;
    });
    query->Wait();
    CHECK(output->table.has_value());
    return *output->table;
  };

  // 1. Heap-mode TopK: single key (fast scalar path) with value ties and NULL ties.
  // Push higher-ordinal batch BEFORE lower-ordinal batch; lower-ordinal rows must win ties.
  {
    const Schema schema{{{"k", Type::Int64, true, {}}, {"id", Type::Int64, false, {}}}, {}};
    std::vector<std::pair<uint64_t, Batch>> batches{
        {100, FixtureBatch(schema, {{10, {}, 10, 5}, {100, 101, 102, 103}})},
        {0,   FixtureBatch(schema, {{10, {}, 10, 5}, {0, 1, 2, 3}})},
        {50,  FixtureBatch(schema, {{10, {}, 10, 5}, {50, 51, 52, 53}})},
    };
    auto top_desc = std::make_shared<BoundPlan>(BindSort(BindInput(schema), {{"k", true, false}}));
    top_desc->row_limit = 4;
    CHECK(Values(run(schema, top_desc, batches), 1) == (std::vector<Cell>{0, 2, 50, 52}));

    auto top_nulls_first = std::make_shared<BoundPlan>(BindSort(BindInput(schema), {{"k", true, true}}));
    top_nulls_first->row_limit = 4;
    CHECK(Values(run(schema, top_nulls_first, batches), 1) == (std::vector<Cell>{1, 51, 101, 0}));

    auto top_offset = std::make_shared<BoundPlan>(BindSort(BindInput(schema), {{"k", true, true}}));
    top_offset->row_limit = 5;
    top_offset->row_offset = 2;
    CHECK(Values(run(schema, top_offset, batches), 1) == (std::vector<Cell>{101, 0, 2}));
  }

  // 2. Heap-mode TopK: multi-key (general Before path) with ties across out-of-order batches.
  {
    const Schema schema{{{"k1", Type::Int64, true, {}}, {"k2", Type::Int64, true, {}}, {"id", Type::Int64, false, {}}}, {}};
    std::vector<std::pair<uint64_t, Batch>> batches{
        {20, FixtureBatch(schema, {{1, 1}, {2, 2}, {20, 21}})},
        {0,  FixtureBatch(schema, {{1, 1}, {2, 2}, {0, 1}})},
        {10, FixtureBatch(schema, {{1, 1}, {2, 2}, {10, 11}})},
    };
    auto top = std::make_shared<BoundPlan>(BindSort(BindInput(schema), {{"k1"}, {"k2"}}));
    top->row_limit = 4;
    CHECK(Values(run(schema, top, batches), 2) == (std::vector<Cell>{0, 1, 10, 11}));
  }

  // 3. Dynamic heap promotion (limit > RowOrder::run_rows = 2048): exercises buffered_ordinals_.
  {
    const Schema schema{{{"k", Type::Int64, false, {}}, {"id", Type::Int64, false, {}}}, {}};
    std::vector<std::pair<uint64_t, Batch>> batches;
    for (int b = 4; b >= 0; --b) {
      std::vector<Cell> ks(1000, Cell{7}), ids;
      ids.reserve(1000);
      for (int i = 0; i < 1000; ++i) ids.push_back(b * 1000 + i);
      batches.emplace_back(static_cast<uint64_t>(b * 1000), FixtureBatch(schema, {ks, ids}));
    }
    auto top = std::make_shared<BoundPlan>(BindSort(BindInput(schema), {{"k"}}));
    top->row_limit = 2050;
    auto table = run(schema, top, batches);
    auto ids = Values(table, 1);
    CHECK(ids.size() == 2050);
    for (size_t i = 0; i < ids.size(); ++i) CHECK(ids[i] == Cell{static_cast<int64_t>(i)});
  }

  // 4. Full in-memory Sort: SortRanks (low-cardinality 2-key, > 32768 rows to span
  // multiple chunked rebuild tiles) with reversed batches.
  {
    const Schema schema{{{"k1", Type::Int64, false, {}}, {"k2", Type::Int64, false, {}}, {"id", Type::Int64, false, {}}}, {}};
    std::vector<std::pair<uint64_t, Batch>> batches;
    for (int b = 3; b >= 0; --b) {
      std::vector<Cell> k1s, k2s, ids;
      k1s.reserve(10000);
      k2s.reserve(10000);
      ids.reserve(10000);
      for (int i = 0; i < 10000; ++i) {
        const int64_t id = b * 10000 + i;
        k1s.push_back(id % 3);
        k2s.push_back(id % 2);
        ids.push_back(id);
      }
      batches.emplace_back(static_cast<uint64_t>(b * 10000), FixtureBatch(schema, {k1s, k2s, ids}));
    }
    auto plan = std::make_shared<BoundPlan>(BindSort(BindInput(schema), {{"k1"}, {"k2"}}));
    auto table = run(schema, plan, batches);
    auto k1 = Values(table, 0), k2 = Values(table, 1), id = Values(table, 2);
    CHECK(id.size() == 40000);
    for (size_t i = 1; i < id.size(); ++i) {
      if (k1[i] == k1[i - 1] && k2[i] == k2[i - 1]) {
        CHECK(*id[i - 1] < *id[i]);
      }
    }
  }
}

void UnorderedOrdinalSpillSortPreservesTies() {
  using namespace quixote::detail;
  const auto spill_dir = MakeTestDirectory("quixote-sort-ordinal-spill");
  {
    auto runtime = MakeTestRuntime({2, 1, 4 << 20, spill_dir});
    // Small budget forces multiple runs to spill to disk.
    Session session(runtime, 256 << 10);
    const Schema schema{{{"k", Type::Int64, false, {}}, {"id", Type::Int64, false, {}}}, {}};

    auto make_batches = [&] {
      std::vector<std::pair<uint64_t, Batch>> batches;
      // Push 6 batches of 2000 rows in reverse ordinal order.
      for (int b = 5; b >= 0; --b) {
        std::vector<Cell> ks, ids;
        ks.reserve(2000);
        ids.reserve(2000);
        for (int i = 0; i < 2000; ++i) {
          const int64_t id = b * 2000 + i;
          ks.push_back(id % 4);
          ids.push_back(id);
        }
        batches.emplace_back(static_cast<uint64_t>(b * 2000), FixtureBatch(schema, {ks, ids}));
      }
      return batches;
    };

    auto run_spill = [&](Session& run_session, std::optional<uint64_t> limit) {
      auto batches = make_batches();
      auto channel = std::make_shared<OutputState>();
      channel->ordered_output = false;
      channel->internal_sink = true;
      channel->max_buffered = batches.size() + 1;
      for (const auto& [ordinal, batch] : batches) channel->PushBatch(batch, ordinal);
      channel->finished = true;
      auto output = std::make_shared<OutputState>();
      auto plan = std::make_shared<BoundPlan>(BindSort(BindInput(schema), {{"k"}}));
      plan->row_limit = limit;
      auto invoke = MakeSortPipeline(std::make_shared<Input>(schema, channel), plan, output, true);
      auto query = RuntimeAccess::Start(run_session, [invoke = std::move(invoke), output](QueryState& state, size_t index) {
        const auto result = invoke(state, index);
        return output->table ? InvokeResult::Finished : result;
      });
      query->Wait();
      CHECK(output->table.has_value());
      return *output->table;
    };

    // Full spilled sort: ties within each key bucket must appear in strictly ascending id order.
    auto full = run_spill(session, std::nullopt);
    CHECK(runtime->stats().total_spilled_bytes > 0);
    auto fk = Values(full, 0), fid = Values(full, 1);
    CHECK(fid.size() == 12000);
    for (size_t i = 0; i < fid.size(); ++i) {
      const int64_t bucket = static_cast<int64_t>(i / 3000);
      const int64_t within = static_cast<int64_t>(i % 3000);
      CHECK(fk[i] == Cell{bucket});
      CHECK(fid[i] == Cell{within * 4 + bucket});
    }

    // Spilled TopK (heap mode, limit = 1000 under tight budget): ties must still
    // come from the earliest source ordinals across spilled runs.
    Session tight_session(runtime, 96 << 10);
    const auto spilled_before_top = runtime->stats().total_spilled_bytes;
    auto top = run_spill(tight_session, 1000);
    CHECK(runtime->stats().total_spilled_bytes > spilled_before_top);
    auto tk = Values(top, 0), tid = Values(top, 1);
    CHECK(tid.size() == 1000);
    for (size_t i = 0; i < tid.size(); ++i) {
      CHECK(tk[i] == Cell{0});
      CHECK(tid[i] == Cell{static_cast<int64_t>(i * 4)});
    }
  }
  std::filesystem::remove_all(spill_dir);
}

void ParallelTopKTests() {
  using namespace quixote::detail;
  auto runtime = MakeTestRuntime({4, 1, 64 << 20});
  Session session(runtime, 32 << 20);

  // Build 40 batches x 250 rows = 10,000 rows so every context processes enough
  // batches to trigger LocalTopKHeap::Compact() during both accumulation and merge.
  const Schema schema{
      {{"k1", Type::Int64, true, {}},
       {"k2", Type::Int64, true, {}},
       {"b", Type::Boolean, true, {}},
       {"id", Type::Int64, false, {}}},
      {}};
  std::vector<std::pair<uint64_t, Batch>> ordered_batches;
  std::vector<std::pair<uint64_t, Batch>> unordered_batches;
  constexpr size_t num_batches = 40;
  constexpr size_t batch_rows = 250;
  ordered_batches.reserve(num_batches);
  for (size_t b = 0; b < num_batches; ++b) {
    std::vector<Cell> k1s, k2s, bs, ids;
    k1s.reserve(batch_rows);
    k2s.reserve(batch_rows);
    bs.reserve(batch_rows);
    ids.reserve(batch_rows);
    for (size_t r = 0; r < batch_rows; ++r) {
      const int64_t id = static_cast<int64_t>(b * batch_rows + r);
      if (id % 13 == 0) k1s.push_back(std::nullopt);
      else k1s.push_back((id * 7) % 19 - 9);  // heavy value ties across every batch
      if (id % 17 == 0) k2s.push_back(std::nullopt);
      else k2s.push_back((id * 11) % 7 - 3);
      if (id % 23 == 0) bs.push_back(std::nullopt);
      else bs.push_back(id % 2);
      ids.push_back(id);
    }
    ordered_batches.emplace_back(static_cast<uint64_t>(b * batch_rows),
                                 FixtureBatch(schema, {k1s, k2s, bs, ids}));
  }
  // Reverse batch delivery order for unordered_input tests.
  unordered_batches.assign(ordered_batches.rbegin(), ordered_batches.rend());

  auto run_topk = [&](const std::vector<std::pair<uint64_t, Batch>>& input_batches,
                      bool unordered, std::vector<SortKey> keys, uint64_t limit,
                      uint64_t offset, size_t contexts, bool collect) {
    auto channel = std::make_shared<OutputState>();
    channel->ordered_output = !unordered;
    channel->internal_sink = true;
    channel->max_buffered = input_batches.size() + 1;
    for (const auto& [ord, batch] : input_batches) channel->PushBatch(batch, ord);
    channel->finished = true;
    channel->Notify();
    auto output = std::make_shared<OutputState>();
    auto plan = std::make_shared<BoundPlan>(BindSort(BindInput(schema), std::move(keys)));
    plan->row_limit = limit + offset;
    plan->row_offset = offset;
    auto invoke = MakeSortPipeline(std::make_shared<Input>(schema, channel), plan, output, collect, contexts);
    std::vector<Batch> streamed;
    std::mutex out_mutex;
    auto query = RuntimeAccess::Start(session, [invoke = std::move(invoke), output, collect, &streamed, &out_mutex](
                                                   QueryState& state, size_t index) {
      const auto res = invoke(state, index);
      if (output->sink_wake.exchange(false)) state.Wake();  // As the driver of a query does: context 0 takes the batches.
      if (collect) {
        bool ready = false;
        {
          std::lock_guard lock(output->mutex);
          ready = output->table.has_value();
        }
        if (ready) {
          if (index == 0) state.Wake();
          return InvokeResult::Finished;
        }
        return res;
      }
      if (index == 0) {
        std::optional<Batch> taken;
        {
          std::lock_guard lock(output->mutex);
          taken.swap(output->batch);
        }
        if (taken) {
          std::lock_guard slock(out_mutex);
          streamed.push_back(std::move(*taken));
          state.Wake();
        }
      }
      {
        std::lock_guard lock(output->mutex);
        if (!output->batch && output->finished) {
          if (index == 0) state.Wake();
          return InvokeResult::Finished;
        }
      }
      return res;
    }, std::nullopt, {}, contexts);
    query->Wait();
    if (collect) {
      CHECK(output->table.has_value());
      return *output->table;
    }
    return Table::FromBatches(schema, std::move(streamed));
  };

  auto assert_equiv = [&](std::vector<SortKey> keys, uint64_t limit, uint64_t offset) {
    for (bool unordered : {true, false}) {
      const auto& batches = unordered ? unordered_batches : ordered_batches;
      auto ref = run_topk(batches, unordered, keys, limit, offset, 1, true);
      for (bool collect : {true, false}) {
        auto actual = run_topk(batches, unordered, keys, limit, offset, 4, collect);
        CHECK(actual.num_rows() == ref.num_rows());
        for (size_t c = 0; c < schema.fields.size(); ++c)
          CHECK(Values(actual, c) == Values(ref, c));
      }
    }
  };

  // Single-key scalar (ties + nulls, DESC/ASC, NULLS FIRST/LAST, OFFSET)
  assert_equiv({{"k1", true, false}}, 25, 0);
  assert_equiv({{"k1", false, true}}, 30, 7);
  // Multi-key scalar-leading (exercises multi-key first-key screening + key-0 & null ties)
  assert_equiv({{"k1", true, false}, {"k2", false, true}}, 40, 5);
  assert_equiv({{"k1", false, true}, {"k2", true, false}, {"b", false, false}}, 50, 0);
  // Non-scalar primary key (exercises general BeforeRows comparator in parallel TopK)
  assert_equiv({{"b", true, false}, {"k1", false, true}}, 35, 3);
  // Offset past the end of a 500-row input (10 + 600 <= RowOrder::run_rows) -> 0 rows
  {
    std::vector<std::pair<uint64_t, Batch>> two_batches(ordered_batches.begin(), ordered_batches.begin() + 2);
    auto ref0 = run_topk(two_batches, false, {{"k1", true, false}}, 10, 600, 1, true);
    auto act0 = run_topk(two_batches, false, {{"k1", true, false}}, 10, 600, 4, true);
    auto act0_st = run_topk(two_batches, false, {{"k1", true, false}}, 10, 600, 4, false);
    CHECK(ref0.num_rows() == 0 && act0.num_rows() == 0 && act0_st.num_rows() == 0);
  }
  // Empty input (0 batches) and empty 0-row batches
  {
    std::vector<std::pair<uint64_t, Batch>> empty_batches;
    auto res0 = run_topk(empty_batches, true, {{"k1", true, false}}, 10, 0, 4, true);
    CHECK(res0.num_rows() == 0 && res0.schema() == schema);
    std::vector<std::pair<uint64_t, Batch>> zero_row_batches;
    zero_row_batches.emplace_back(0, FixtureBatch(schema, {{}, {}, {}, {}}));
    zero_row_batches.emplace_back(0, FixtureBatch(schema, {{}, {}, {}, {}}));
    auto res_z = run_topk(zero_row_batches, true, {{"k1", true, false}}, 10, 0, 4, false);
    CHECK(res_z.num_rows() == 0 && res_z.schema() == schema);
  }
  CHECK(runtime->stats().working_live_bytes == 0);
}

void ParallelTopKWideRowBudgetTests() {
  using namespace quixote::detail;

  const Schema str_schema{
      {{"k", Type::Int64, false, {}}, {"payload", Type::Utf8, false, {}}}, {}};

  auto make_borrowed_string_batch = [&](int64_t base_key, size_t rows, size_t str_bytes) {
    auto ledger = std::make_shared<MemoryLedger>();
    auto budget = std::make_shared<QueryBudget>(ledger, 1 << 20);
    auto keys = std::make_shared<std::vector<std::byte>>(rows * sizeof(int64_t));
    auto offsets = std::make_shared<std::vector<std::byte>>((rows + 1) * sizeof(int32_t));
    auto chars = std::make_shared<std::vector<std::byte>>(rows * str_bytes);
    int32_t off = 0;
    std::memcpy(offsets->data(), &off, sizeof(off));
    for (size_t r = 0; r < rows; ++r) {
      const int64_t key = base_key + static_cast<int64_t>(r);
      std::memcpy(keys->data() + r * sizeof(int64_t), &key, sizeof(key));
      const auto fill = static_cast<std::byte>('A' + static_cast<unsigned>(key % 26));
      std::memset(chars->data() + r * str_bytes, std::to_integer<int>(fill), str_bytes);
      // Stamp the exact key in the first 8 bytes so payload fidelity is verifiable.
      if (str_bytes >= sizeof(key)) std::memcpy(chars->data() + r * str_bytes, &key, sizeof(key));
      off += static_cast<int32_t>(str_bytes);
      std::memcpy(offsets->data() + (r + 1) * sizeof(int32_t), &off, sizeof(off));
    }
    std::vector<Column> cols{
        Column(Buffer::Import(ledger, keys, *keys)),
        Column(Buffer::Import(ledger, chars, *chars), {}, 0, 0,
               Buffer::Import(ledger, offsets, *offsets), 4),
    };
    return MakeBatch(budget, str_schema, rows, cols);
  };

  auto make_charged_string_batch = [&](const std::shared_ptr<QueryBudget>& budget,
                                       const std::vector<int64_t>& keys_in, size_t str_bytes) {
    const size_t rows = keys_in.size();
    auto keys = MutableBuffer::Allocate(budget, rows * sizeof(int64_t));
    auto offsets = MutableBuffer::Allocate(budget, (rows + 1) * sizeof(int32_t));
    auto chars = MutableBuffer::Allocate(budget, rows * str_bytes);
    int32_t off = 0;
    std::memcpy(offsets.data(), &off, sizeof(off));
    for (size_t r = 0; r < rows; ++r) {
      const int64_t key = keys_in[r];
      std::memcpy(keys.data() + r * sizeof(int64_t), &key, sizeof(key));
      const auto fill = static_cast<std::byte>('a' + static_cast<unsigned>(key % 26));
      std::memset(chars.data() + r * str_bytes, std::to_integer<int>(fill), str_bytes);
      if (str_bytes >= sizeof(key)) std::memcpy(chars.data() + r * str_bytes, &key, sizeof(key));
      off += static_cast<int32_t>(str_bytes);
      std::memcpy(offsets.data() + (r + 1) * sizeof(int32_t), &off, sizeof(off));
    }
    std::vector<Column> cols{
        Column(std::move(keys).Freeze()),
        Column(std::move(chars).Freeze(), {}, 0, 0, std::move(offsets).Freeze(), 4),
    };
    return MakeBatch(budget, str_schema, rows, cols);
  };

  auto check_string_results = [&](const Table& table, const std::vector<int64_t>& expected_keys,
                                  size_t expected_len) {
    CHECK(table.num_rows() == expected_keys.size());
    auto got_keys = Values(table, 0);
    CHECK(got_keys.size() == expected_keys.size());
    size_t idx = 0;
    for (const auto& batch : table.batches()) {
      const auto& col = Columns(batch)[1];
      const auto* offs = reinterpret_cast<const int32_t*>(col.offsets.data());
      for (uint64_t r = 0; r < batch.num_rows(); ++r) {
        CHECK(got_keys[idx] == Cell{expected_keys[idx]});
        const auto start = offs[col.offset + r];
        const auto end = offs[col.offset + r + 1];
        CHECK(static_cast<size_t>(end - start) == expected_len);
        int64_t stamped = 0;
        std::memcpy(&stamped, col.values.data() + start, sizeof(stamped));
        CHECK(stamped == expected_keys[idx]);
        ++idx;
      }
    }
  };

  // 1. Large externally owned (borrowed) strings: 40 batches x 2 rows x 1 MiB
  //    (80 MiB borrowed input, top-10 result = 10 MiB) under an 18 MiB budget.
  //    Must succeed for both spill_disabled (retaining borrowed refs in
  //    ParallelTopKState) and spill_enabled (preserving serial spillable path).
  {
    constexpr size_t kStrBytes = 1U << 20;
    constexpr size_t kBatches = 40;
    constexpr size_t kLimit = 10;
    std::vector<Batch> borrowed_batches;
    borrowed_batches.reserve(kBatches);
    for (size_t b = 0; b < kBatches; ++b) {
      borrowed_batches.push_back(make_borrowed_string_batch(static_cast<int64_t>(b * 2), 2, kStrBytes));
    }
    std::vector<int64_t> expected_desc;
    for (size_t i = 0; i < kLimit; ++i) expected_desc.push_back(static_cast<int64_t>(kBatches * 2 - 1 - i));

    const auto spill_dir = MakeTestDirectory("quixote-parallel-topk-borrowed-spill");
    for (bool with_spill : {false, true}) {
      auto runtime = with_spill
          ? MakeTestRuntime({4, 1, 32 << 20, spill_dir})
          : MakeTestRuntime({4, 1, 32 << 20});
      Session session(runtime, 18 << 20);
      for (bool collect : {true, false}) {
        auto channel = std::make_shared<OutputState>();
        channel->ordered_output = true;
        channel->internal_sink = true;
        channel->max_buffered = kBatches + 1;
        for (size_t b = 0; b < kBatches; ++b) channel->PushBatch(borrowed_batches[b], b * 2);
        channel->finished = true;
        channel->Notify();
        auto output = std::make_shared<OutputState>();
        auto plan = std::make_shared<BoundPlan>(BindSort(BindInput(str_schema), {{"k", true, false}}));
        plan->row_limit = kLimit;
        auto invoke = MakeSortPipeline(std::make_shared<Input>(str_schema, channel), plan, output, collect, 4);
        std::vector<Batch> streamed;
        std::mutex out_mutex;
        auto query = RuntimeAccess::Start(session,
            [invoke = std::move(invoke), output, collect, &streamed, &out_mutex](QueryState& state, size_t index) {
              const auto res = invoke(state, index);
              if (output->sink_wake.exchange(false)) state.Wake();  // As the driver of a query does: context 0 takes the batches.
              if (collect) {
                bool ready = false;
                {
                  std::lock_guard lock(output->mutex);
                  ready = output->table.has_value();
                }
                if (ready) {
                  if (index == 0) state.Wake();
                  return InvokeResult::Finished;
                }
                return res;
              }
              if (index == 0) {
                std::optional<Batch> taken;
                {
                  std::lock_guard lock(output->mutex);
                  taken.swap(output->batch);
                }
                if (taken) {
                  std::lock_guard slock(out_mutex);
                  streamed.push_back(std::move(*taken));
                  state.Wake();
                }
              }
              {
                std::lock_guard lock(output->mutex);
                if (!output->batch && output->finished) {
                  if (index == 0) state.Wake();
                  return InvokeResult::Finished;
                }
              }
              return res;
            }, std::nullopt, {}, 4);
        query->Wait();
        auto table = collect ? *output->table : Table::FromBatches(str_schema, std::move(streamed));
        check_string_results(table, expected_desc, kStrBytes);
      }
      CHECK(runtime->stats().working_live_bytes == 0);
    }
    std::filesystem::remove_all(spill_dir);
  }

  // 2. Repeated compaction of wide budget-charged rows whose final K rows fit
  //    the budget: 40 batches x 4 rows x 256 KiB (40 MiB total input, top-8
  //    result = 2 MiB) under a 6 MiB budget with 4 contexts. Every batch
  //    contributes a new winner so local heaps repeatedly compact and fold.
  {
    constexpr size_t kStrBytes = 256U << 10;
    constexpr size_t kBatches = 40;
    constexpr size_t kLimit = 8;
    auto runtime = MakeTestRuntime({4, 1, 16 << 20});
    Session session(runtime, 6 << 20);
    auto channel = std::make_shared<OutputState>();
    channel->ordered_output = true;
    channel->internal_sink = true;
    channel->max_buffered = 1;
    auto output = std::make_shared<OutputState>();
    auto plan = std::make_shared<BoundPlan>(BindSort(BindInput(str_schema), {{"k", true, false}}));
    plan->row_limit = kLimit;
    auto invoke = MakeSortPipeline(std::make_shared<Input>(str_schema, channel), plan, output, true, 4);
    std::atomic<size_t> produced{0};
    auto query = RuntimeAccess::Start(session,
        [invoke = std::move(invoke), channel, output, &produced, &make_charged_string_batch](
            QueryState& state, size_t index) {
          if (index == 0) {
            bool can_push = false;
            {
              std::lock_guard lock(channel->mutex);
              can_push = !channel->finished && !channel->Full();
            }
            if (can_push) {
              const size_t b = produced.load(std::memory_order_relaxed);
              if (b < kBatches) {
                const int64_t win = static_cast<int64_t>(1000 + b);
                auto batch = make_charged_string_batch(
                    state.budget(), {win, 1, 2, 3}, kStrBytes);
                produced.store(b + 1, std::memory_order_relaxed);
                {
                  std::lock_guard lock(channel->mutex);
                  channel->PushBatch(std::move(batch), b * 4);
                  if (b + 1 == kBatches) channel->finished = true;
                }
                channel->Notify();
                state.Wake();
              }
            }
          }
          const auto res = invoke(state, index);
          bool ready = false;
          {
            std::lock_guard lock(output->mutex);
            ready = output->table.has_value();
          }
          if (ready) {
            if (index == 0) state.Wake();
            return InvokeResult::Finished;
          }
          return res;
        }, std::nullopt, {}, 4);
    query->Wait();
    CHECK(output->table.has_value());
    std::vector<int64_t> expected;
    for (size_t i = 0; i < kLimit; ++i) expected.push_back(static_cast<int64_t>(1000 + kBatches - 1 - i));
    check_string_results(*output->table, expected, kStrBytes);
    output->table.reset();
    CHECK(runtime->stats().working_live_bytes == 0);
  }

  // 2b. Wide budget-charged rows with spilling enabled and collect=true under
  //     an 18 MiB budget (>= 16 MiB) with 4 contexts: MakeSortPipeline must
  //     preserve spill-capable serial SortState so wide inputs spill instead
  //     of failing with ResourceLimit.
  {
    const auto spill_dir = MakeTestDirectory("quixote-parallel-topk-wide-charged-spill");
    {
      constexpr size_t kStrBytes = 1U << 20;
      constexpr size_t kBatches = 20;
      constexpr size_t kLimit = 8;
      auto runtime = MakeTestRuntime({4, 1, 32 << 20, spill_dir});
      Session session(runtime, 18 << 20);
      auto channel = std::make_shared<OutputState>();
      channel->ordered_output = true;
      channel->internal_sink = true;
      channel->max_buffered = 1;
      auto output = std::make_shared<OutputState>();
      auto plan = std::make_shared<BoundPlan>(BindSort(BindInput(str_schema), {{"k", true, false}}));
      plan->row_limit = kLimit;
      auto invoke = MakeSortPipeline(std::make_shared<Input>(str_schema, channel), plan, output, true, 4);
      std::atomic<size_t> produced{0};
      auto query = RuntimeAccess::Start(session,
          [invoke = std::move(invoke), channel, output, &produced, &make_charged_string_batch](
              QueryState& state, size_t index) {
            if (index == 0) {
              bool can_push = false;
              {
                std::lock_guard lock(channel->mutex);
                can_push = !channel->finished && !channel->Full();
              }
              if (can_push) {
                const size_t b = produced.load(std::memory_order_relaxed);
                if (b < kBatches) {
                  const int64_t win = static_cast<int64_t>(2000 + b);
                  auto batch = make_charged_string_batch(
                      state.budget(), {win, 1, 2, 3}, kStrBytes);
                  produced.store(b + 1, std::memory_order_relaxed);
                  {
                    std::lock_guard lock(channel->mutex);
                    channel->PushBatch(std::move(batch), b * 4);
                    if (b + 1 == kBatches) channel->finished = true;
                  }
                  channel->Notify();
                  state.Wake();
                }
              }
            }
            const auto res = invoke(state, index);
            bool ready = false;
            {
              std::lock_guard lock(output->mutex);
              ready = output->table.has_value();
            }
            if (ready) {
              if (index == 0) state.Wake();
              return InvokeResult::Finished;
            }
            return res;
          }, std::nullopt, {}, 4);
      query->Wait();
      CHECK(output->table.has_value());
      CHECK(runtime->stats().total_spilled_bytes > 0);
      std::vector<int64_t> expected;
      for (size_t i = 0; i < kLimit; ++i) expected.push_back(static_cast<int64_t>(2000 + kBatches - 1 - i));
      check_string_results(*output->table, expected, kStrBytes);
      output->table.reset();
      CHECK(runtime->stats().working_live_bytes == 0);
    }
    std::filesystem::remove_all(spill_dir);
  }

  // 2c. Wide budget-charged rows with spilling enabled under a 64 MiB budget
  //     (entering ParallelTopKState with 4 contexts): both collect=true (36 MiB
  //     top-K output exceeding copy headroom) and collect=false (72 MiB top-K
  //     output exceeding the entire 64 MiB working budget) must transition at
  //     runtime to spill-capable SortState, spill to disk, and clean up.
  {
    const auto spill_dir = MakeTestDirectory("quixote-parallel-topk-64m-spill-transition");
    for (bool collect : {true, false}) {
      constexpr size_t kStrBytes = 1U << 20;
      constexpr size_t kBatches = 40;
      constexpr size_t kRowsPerBatch = 2;
      const size_t kLimit = collect ? 36 : 72;
      auto runtime = MakeTestRuntime({4, 2, 128 << 20, spill_dir});
      Session session(runtime, 64 << 20);
      auto channel = std::make_shared<OutputState>();
      channel->ordered_output = true;
      channel->internal_sink = true;
      channel->max_buffered = 1;
      auto output = std::make_shared<OutputState>();
      auto plan = std::make_shared<BoundPlan>(BindSort(BindInput(str_schema), {{"k", true, false}}));
      plan->row_limit = kLimit;
      auto invoke = MakeSortPipeline(std::make_shared<Input>(str_schema, channel), plan, output, collect, 4);
      std::atomic<size_t> produced{0};
      std::vector<int64_t> streamed_keys;
      std::mutex out_mutex;
      auto query = RuntimeAccess::Start(session,
          [invoke = std::move(invoke), channel, output, collect, &produced, &make_charged_string_batch,
           &streamed_keys, &out_mutex](QueryState& state, size_t index) {
            if (index == 0) {
              bool can_push = false;
              {
                std::lock_guard lock(channel->mutex);
                can_push = !channel->finished && !channel->Full();
              }
              if (can_push) {
                const size_t b = produced.load(std::memory_order_relaxed);
                if (b < kBatches) {
                  const int64_t k0 = static_cast<int64_t>(3000 + b * kRowsPerBatch);
                  const int64_t k1 = k0 + 1;
                  auto batch = make_charged_string_batch(state.budget(), {k0, k1}, kStrBytes);
                  produced.store(b + 1, std::memory_order_relaxed);
                  {
                    std::lock_guard lock(channel->mutex);
                    channel->PushBatch(std::move(batch), b * kRowsPerBatch);
                    if (b + 1 == kBatches) channel->finished = true;
                  }
                  channel->Notify();
                  state.Wake();
                }
              }
            }
            const auto res = invoke(state, index);
            if (output->sink_wake.exchange(false)) state.Wake();  // As the driver of a query does: context 0 takes the batches.
            if (collect) {
              bool ready = false;
              {
                std::lock_guard lock(output->mutex);
                ready = output->table.has_value();
              }
              if (ready) {
                if (index == 0) state.Wake();
                return InvokeResult::Finished;
              }
              return res;
            }
            if (index == 0) {
              std::optional<Batch> taken;
              {
                std::lock_guard lock(output->mutex);
                taken.swap(output->batch);
              }
              if (taken) {
                const auto& key_col = Columns(*taken)[0];
                const auto& str_col = Columns(*taken)[1];
                const auto* offs = reinterpret_cast<const int32_t*>(str_col.offsets.data());
                std::lock_guard slock(out_mutex);
                for (uint64_t r = 0; r < taken->num_rows(); ++r) {
                  int64_t key = 0;
                  std::memcpy(&key, key_col.values.data() + (key_col.offset + r) * sizeof(key), sizeof(key));
                  const auto start = offs[str_col.offset + r];
                  const auto end = offs[str_col.offset + r + 1];
                  CHECK(static_cast<size_t>(end - start) == kStrBytes);
                  int64_t stamped = 0;
                  std::memcpy(&stamped, str_col.values.data() + start, sizeof(stamped));
                  CHECK(stamped == key);
                  streamed_keys.push_back(key);
                }
                state.Wake();
              }
            }
            {
              std::lock_guard lock(output->mutex);
              if (!output->batch && output->finished) {
                if (index == 0) state.Wake();
                return InvokeResult::Finished;
              }
            }
            return res;
          }, std::nullopt, {}, 4);
      query->Wait();
      std::vector<int64_t> expected;
      expected.reserve(kLimit);
      for (size_t i = 0; i < kLimit; ++i) {
        expected.push_back(static_cast<int64_t>(3000 + kBatches * kRowsPerBatch - 1 - i));
      }
      if (collect) {
        CHECK(output->table.has_value());
        check_string_results(*output->table, expected, kStrBytes);
        output->table.reset();
      } else {
        CHECK(streamed_keys == expected);
      }
      const auto stats = runtime->stats();
      CHECK(stats.total_spilled_bytes > 0);
      CHECK(stats.spilled_bytes == 0);
      CHECK(stats.working_live_bytes == 0);
      CHECK(stats.active_reserved_bytes == 0);
    }
    std::filesystem::remove_all(spill_dir);
  }

  // 2d. Something else of the query takes half of its memory until the end. If a stage below says that it holds this, as a
  //     grouping does, a few small rows have no reason to go to disk, with a small limit or without one. If none does, as
  //     with a scan, they only stay with a limit, because more rows may come without one. Rows that take more than a third of the
  //     other half go to disk.
  struct Beside { bool small_limit, says_so; size_t text_bytes; bool spills; };
  for (const auto [small_limit, says_so, text_bytes, spills] : {Beside{true, true, 16, false}, {true, false, 16, false}, {true, false, 200 << 10, true},
           {false, true, 16, false}, {false, false, 16, true}, {false, true, 200 << 10, true}})
  for (const bool collect : {true, false}) {
    constexpr int64_t kBatches = 40;
    const auto spill_dir = MakeTestDirectory("quixote-parallel-topk-held");
    {
      auto runtime = MakeTestRuntime({4, 1, 128 << 20, spill_dir});
      Session session(runtime, 64 << 20);
      auto below = std::make_shared<OutputState>(), channel = std::make_shared<OutputState>();
      channel->ordered_output = true;
      channel->internal_sink = true;
      channel->max_buffered = kBatches + 1;
      channel->below[0] = below;
      auto output = std::make_shared<OutputState>();
      auto plan = std::make_shared<BoundPlan>(BindSort(BindInput(str_schema), {{"k", true, false}}));
      if (small_limit) plan->row_limit = 10;
      auto invoke = MakeSortPipeline(std::make_shared<Input>(str_schema, channel), plan, output, collect, 4);
      std::optional<Buffer> held;
      std::vector<int64_t> keys;
      auto query = RuntimeAccess::Start(session, [&, invoke = std::move(invoke)](QueryState& state, size_t index) {
        if (index == 0 && !held) {
          held = MutableBuffer::Allocate(state.budget(), 32 << 20).Freeze();
          if (says_so) below->Hold(std::make_shared<BudgetResource>(state.budget()), 32 << 20);
          std::lock_guard lock(channel->mutex);
          for (int64_t b = 0; b < kBatches; ++b)
            channel->PushBatch(make_charged_string_batch(state.budget(), {b, 100 + b}, text_bytes), uint64_t(b) * 2);
          channel->finished = true;
          channel->Notify();
          state.Wake();
        }
        const auto result = invoke(state, index);
        std::lock_guard lock(output->mutex);
        if (output->batch) {
          const auto& column = Columns(*output->batch)[0];
          const size_t rows = output->batch->num_rows(), before = keys.size();
          keys.resize(before + rows);
          std::memcpy(keys.data() + before, column.values.data() + column.offset * sizeof(int64_t), rows * sizeof(int64_t));
          output->batch.reset();
          state.Wake();
          return InvokeResult::Ready;
        }
        if (!output->table && !output->finished) return result;
        state.Wake();
        return InvokeResult::Finished;
      }, std::nullopt, {}, 4);
      query->Wait();
      held.reset();
      std::vector<int64_t> expected{139, 138, 137, 136, 135, 134, 133, 132, 131, 130};
      if (!small_limit)
        for (int64_t k = 129; k >= 0; --k) if (k >= 100 || k < kBatches) expected.push_back(k);
      if (collect) {
        CHECK(output->table.has_value());
        check_string_results(*output->table, expected, text_bytes);
        output->table.reset();
      } else {
        CHECK(keys == expected);
      }
      CHECK((runtime->stats().total_spilled_bytes > 0) == spills);
    }
    std::filesystem::remove_all(spill_dir);
  }

  // 3. Wide fixed-width schema (64 Int64 columns, ~576 B/row) with K = 1000
  //    (~576 KiB final result) under a 4 MiB budget with 8 contexts: MakeSortPipeline
  //    must account for actual schema row width instead of a fixed 128 B/row guess.
  {
    Schema wide_schema;
    for (int c = 0; c < 64; ++c) wide_schema.fields.push_back({"c" + std::to_string(c), Type::Int64, true, {}});
    auto runtime = MakeTestRuntime({8, 1, 16 << 20});
    Session session(runtime, 4 << 20);
    auto channel = std::make_shared<OutputState>();
    channel->ordered_output = true;
    channel->internal_sink = true;
    channel->max_buffered = 2;
    auto output = std::make_shared<OutputState>();
    auto plan = std::make_shared<BoundPlan>(BindSort(BindInput(wide_schema), {{"c0", true, false}}));
    plan->row_limit = 1000;
    auto invoke = MakeSortPipeline(std::make_shared<Input>(wide_schema, channel), plan, output, true, 8);
    constexpr size_t kBatches = 16;
    constexpr size_t kRows = 250;
    std::atomic<size_t> produced{0};
    auto query = RuntimeAccess::Start(session,
        [invoke = std::move(invoke), channel, output, &wide_schema, &produced](QueryState& state, size_t index) {
          if (index == 0) {
            bool can_push = false;
            {
              std::lock_guard lock(channel->mutex);
              can_push = !channel->finished && !channel->Full();
            }
            if (can_push) {
              const size_t b = produced.load(std::memory_order_relaxed);
              if (b < kBatches) {
                std::vector<Column> cols;
                cols.reserve(64);
                for (int c = 0; c < 64; ++c) {
                  auto buf = MutableBuffer::Allocate(state.budget(), kRows * sizeof(int64_t));
                  for (size_t r = 0; r < kRows; ++r) {
                    const int64_t v = static_cast<int64_t>(b * kRows + r) + c;
                    std::memcpy(buf.data() + r * sizeof(int64_t), &v, sizeof(v));
                  }
                  cols.emplace_back(std::move(buf).Freeze());
                }
                auto batch = MakeBatch(state.budget(), wide_schema, kRows, cols);
                produced.store(b + 1, std::memory_order_relaxed);
                {
                  std::lock_guard lock(channel->mutex);
                  channel->PushBatch(std::move(batch), b * kRows);
                  if (b + 1 == kBatches) channel->finished = true;
                }
                channel->Notify();
                state.Wake();
              }
            }
          }
          const auto res = invoke(state, index);
          bool ready = false;
          {
            std::lock_guard lock(output->mutex);
            ready = output->table.has_value();
          }
          if (ready) {
            if (index == 0) state.Wake();
            return InvokeResult::Finished;
          }
          return res;
        }, std::nullopt, {}, 8);
    query->Wait();
    CHECK(output->table.has_value());
    auto c0 = Values(*output->table, 0);
    auto c63 = Values(*output->table, 63);
    CHECK(c0.size() == 1000);
    CHECK(c0.front() == Cell{static_cast<int64_t>(kBatches * kRows - 1)});
    CHECK(c0.back() == Cell{static_cast<int64_t>(kBatches * kRows - 1000)});
    CHECK(c63.front() == Cell{static_cast<int64_t>(kBatches * kRows - 1 + 63)});
    output->table.reset();
    CHECK(runtime->stats().working_live_bytes == 0);
  }
}

void WindowStreamingPartitionsBoundedMemory() {
  using namespace quixote::detail;
  // 40 sorted batches x 2,000 rows = 80,000 rows (~42 MiB of string payloads):
  // - Partition 0 spans batches 0..3 (8,000 rows, multi-batch partition).
  // - Partitions 1..3,600 have 20 rows each across batches 4..39 (triggers multiple
  //   batch retirements and peers_/partitions_ compactions).
  // Under a 16 MiB query budget, retaining all batches until EOF would fail with
  // ResourceLimit; streaming completed partitions finishes cleanly and verifies
  // cross-batch LAG/LEAD, string MIN/MAX, and scalar aggregates.
  const Schema schema{{
      {"k", Type::Int64, false, {}},
      {"o", Type::Int64, false, {}},
      {"v", Type::Int64, true, {}},
      {"s", Type::Utf8, true, {}},
  }, {}};
  constexpr size_t kBatches = 40;
  constexpr size_t kPerBatch = 2000;
  constexpr size_t kTotal = kBatches * kPerBatch;

  auto row_info = [](size_t g) {
    struct Info {
      int64_t k, o;
      std::optional<int64_t> v;
      size_t part_start, part_len, pos_in_part;
    };
    if (g < 8000) {
      std::optional<int64_t> v = (g % 10 == 0) ? std::nullopt : std::optional<int64_t>(static_cast<int64_t>(g % 97) - 40);
      return Info{0, static_cast<int64_t>(g / 2), v, 0, 8000, g};
    }
    const size_t rel = g - 8000;
    const size_t p = 1 + rel / 20;
    const size_t pos = rel % 20;
    std::optional<int64_t> v = (pos == 5) ? std::nullopt : std::optional<int64_t>(static_cast<int64_t>(p * 3 + pos));
    return Info{static_cast<int64_t>(p), static_cast<int64_t>(pos / 2), v, 8000 + (p - 1) * 20, 20, pos};
  };
  auto make_str = [](size_t g) -> std::optional<std::string> {
    if (g % 13 == 0) return std::nullopt;
    std::string s(512, static_cast<char>('a' + (g % 23)));
    char tag[24];
    std::snprintf(tag, sizeof(tag), "%08zu", g);
    std::memcpy(s.data(), tag, 8);
    return s;
  };

  auto runtime = MakeTestRuntime({2, 1, 64 << 20});
  Session session(runtime, 16 << 20);
  auto channel = std::make_shared<OutputState>();
  channel->ordered_output = true;
  channel->internal_sink = true;
  channel->max_buffered = 2;

  auto win_plan = BindWindow(
      BindInput(schema), {"k"}, {{"o"}},
      {
          RowNumber().Alias("rn"),
          Rank().Alias("rk"),
          DenseRank().Alias("dr"),
          CountRows().Alias("cr"),
          Col("v").Sum().Alias("sv"),
          Col("v").Count().Alias("cv"),
          Col("s").Min().Alias("mins"),
          Col("s").Max().Alias("maxs"),
          Col("v").Lag(4097, Lit(int64_t{-1})).Alias("lagv"),
          Col("v").Lead(4097, Lit(int64_t{-2})).Alias("leadv"),
          Col("s").Lag(2, LitUtf8("def")).Alias("lags"),
          Col("s").Lead(2, LitUtf8("def")).Alias("leads"),
      }).upstream;
  auto output = std::make_shared<OutputState>();
  output->max_buffered = 2;
  auto invoke = MakeWindowPipeline(std::make_shared<Input>(schema, channel), win_plan, output);

  size_t next_batch = 0;
  size_t verified = 0;
  auto make_input_batch = [&](const std::shared_ptr<QueryBudget>& budget, size_t b) {
    auto kbuf = MutableBuffer::Allocate(budget, kPerBatch * sizeof(int64_t));
    auto obuf = MutableBuffer::Allocate(budget, kPerBatch * sizeof(int64_t));
    auto vbuf = MutableBuffer::Allocate(budget, kPerBatch * sizeof(int64_t));
    auto vval = MutableBuffer::Allocate(budget, (kPerBatch + 7) / 8);
    std::memset(vbuf.data(), 0, vbuf.size());
    std::memset(vval.data(), 0, vval.size());
    std::vector<std::optional<std::string>> strs(kPerBatch);
    for (size_t r = 0; r < kPerBatch; ++r) {
      const size_t g = b * kPerBatch + r;
      const auto info = row_info(g);
      std::memcpy(kbuf.data() + r * sizeof(int64_t), &info.k, sizeof(int64_t));
      std::memcpy(obuf.data() + r * sizeof(int64_t), &info.o, sizeof(int64_t));
      if (info.v) {
        vval.data()[r / 8] |= std::byte(1u << (r % 8));
        std::memcpy(vbuf.data() + r * sizeof(int64_t), &*info.v, sizeof(int64_t));
      }
      strs[r] = make_str(g);
    }
    auto scol = MakeStrings(budget, kPerBatch, 4, [&](size_t r) -> StringValue {
      return strs[r] ? StringValue(*strs[r]) : std::nullopt;
    });
    std::vector<Column> cols;
    cols.emplace_back(std::move(kbuf).Freeze());
    cols.emplace_back(std::move(obuf).Freeze());
    cols.emplace_back(std::move(vbuf).Freeze(), std::move(vval).Freeze());
    cols.push_back(std::move(scol));
    return MakeSinkBatch(budget, schema, kPerBatch, cols);
  };

  // Precompute expected prefix sums/counts/min/max within partitions for O(1) verification.
  std::vector<Int128> exp_sum(kTotal, 0);
  std::vector<int64_t> exp_cnt(kTotal, 0);
  std::vector<std::optional<std::string>> exp_min(kTotal), exp_max(kTotal);
  {
    size_t g = 0;
    while (g < kTotal) {
      const auto pinfo = row_info(g);
      Int128 running_sum = 0;
      int64_t running_cnt = 0;
      std::optional<std::string> rmin, rmax;
      for (size_t i = 0; i < pinfo.part_len; ) {
        const auto cur_o = row_info(pinfo.part_start + i).o;
        size_t j = i;
        while (j < pinfo.part_len && row_info(pinfo.part_start + j).o == cur_o) {
          const size_t idx = pinfo.part_start + j;
          if (auto v = row_info(idx).v) {
            running_sum += *v;
            ++running_cnt;
          }
          if (auto s = make_str(idx)) {
            if (!rmin || *s < *rmin) rmin = s;
            if (!rmax || *s > *rmax) rmax = s;
          }
          ++j;
        }
        for (size_t t = i; t < j; ++t) {
          exp_sum[pinfo.part_start + t] = running_sum;
          exp_cnt[pinfo.part_start + t] = running_cnt;
          exp_min[pinfo.part_start + t] = rmin;
          exp_max[pinfo.part_start + t] = rmax;
        }
        i = j;
      }
      g = pinfo.part_start + pinfo.part_len;
    }
  }

  auto drain_output = [&](QueryState& state) {
    while (true) {
      std::optional<Batch> out;
      bool wake_prod = false;
      {
        std::lock_guard lock(output->mutex);
        out = output->TakeBatch(&wake_prod);
      }
      if (wake_prod) state.Wake();
      if (!out) break;
      CHECK(out->num_rows() <= 4096);
      const auto cols = Columns(*out);
      for (uint64_t r = 0; r < out->num_rows(); ++r, ++verified) {
        const auto info = row_info(verified);
        const auto i64 = [&](size_t c) {
          int64_t x = 0;
          std::memcpy(&x, cols[c].values.data() + (cols[c].offset + r) * sizeof(int64_t), sizeof(int64_t));
          return x;
        };
        CHECK(i64(4) == static_cast<int64_t>(info.pos_in_part + 1));           // rn
        CHECK(i64(5) == static_cast<int64_t>((info.pos_in_part / 2) * 2 + 1)); // rk
        CHECK(i64(6) == static_cast<int64_t>(info.pos_in_part / 2 + 1));       // dr
        CHECK(i64(7) == static_cast<int64_t>(std::min(info.part_len, (info.pos_in_part / 2 + 1) * 2)));  // cr
        const bool sv_valid = !cols[8].validity.size() ||
            bits::GetBit(reinterpret_cast<const uint8_t*>(cols[8].validity.data()), cols[8].offset + r);
        CHECK(sv_valid == (exp_cnt[verified] > 0));
        if (sv_valid) CHECK(i64(8) == exp_sum[verified]);
        CHECK(i64(9) == exp_cnt[verified]);  // cv
        const auto got_min = StringAt(cols[10], r);
        const auto got_max = StringAt(cols[11], r);
        CHECK(got_min.has_value() == exp_min[verified].has_value());
        CHECK(got_max.has_value() == exp_max[verified].has_value());
        if (exp_min[verified]) CHECK(*got_min == *exp_min[verified]);
        if (exp_max[verified]) CHECK(*got_max == *exp_max[verified]);
        auto check_nav_v = [&](size_t c, bool is_lag, int64_t def) {
          const bool valid = !cols[c].validity.size() ||
              bits::GetBit(reinterpret_cast<const uint8_t*>(cols[c].validity.data()), cols[c].offset + r);
          if (is_lag ? info.pos_in_part < 4097 : (info.part_len - 1 - info.pos_in_part) < 4097) {
            CHECK(valid && i64(c) == def);
          } else {
            const size_t target = is_lag ? verified - 4097 : verified + 4097;
            const auto exp = row_info(target).v;
            CHECK(valid == exp.has_value());
            if (exp) CHECK(i64(c) == *exp);
          }
        };
        check_nav_v(12, true, -1);
        check_nav_v(13, false, -2);
        auto check_nav_s = [&](size_t c, bool is_lag) {
          const auto got = StringAt(cols[c], r);
          if (is_lag ? info.pos_in_part < 2 : (info.part_len - 1 - info.pos_in_part) < 2) {
            CHECK(got.has_value() && *got == "def");
          } else {
            const size_t target = is_lag ? verified - 2 : verified + 2;
            const auto exp = make_str(target);
            CHECK(got.has_value() == exp.has_value());
            if (exp) CHECK(*got == *exp);
          }
        };
        check_nav_s(14, true);
        check_nav_s(15, false);
      }
    }
  };

  auto query = RuntimeAccess::Start(session, [&](QueryState& state, size_t index) {
    bool can_push = false;
    {
      std::lock_guard lock(channel->mutex);
      can_push = !channel->Full();
    }
    if (can_push && next_batch < kBatches) {
      auto batch = make_input_batch(state.budget(), next_batch++);
      std::lock_guard lock(channel->mutex);
      channel->PushBatch(std::move(batch));
      if (next_batch == kBatches) channel->finished = true;
      channel->Notify();
    }
    const auto res = invoke(state, index);
    drain_output(state);
    bool done = false;
    {
      std::lock_guard lock(output->mutex);
      done = output->finished && !output->Count();
    }
    if (done) return InvokeResult::Finished;
    return InvokeResult::Ready;
  });
  query->Wait();
  CHECK(verified == kTotal);
  CHECK(runtime->stats().working_live_bytes == 0);
  CHECK(runtime->stats().active_reserved_bytes == 0);
}

// A scan can give the decimals of one row group in 4 bytes and those of the next one in 8. The least and
// the largest value so far must not lose digits when a batch with narrower ones follows.
void WindowExtremesAcrossDecimalWidths(size_t contexts, WindowFrame frame, std::vector<Cell> least, std::vector<Cell> most) {
  using namespace quixote::detail;
  const Schema schema{{{"d", Type::Decimal128(12, 3), true, {}}}, {}};
  constexpr int64_t large = 999'999'999'999;
  auto runtime = MakeTestRuntime({1, 1, 256 << 20});
  Session session(runtime, 192 << 20);
  auto input = std::make_shared<OutputState>(), output = std::make_shared<OutputState>();
  input->internal_sink = true;
  input->max_buffered = 5;
  auto ledger = std::make_shared<MemoryLedger>();
  auto budget = std::make_shared<QueryBudget>(ledger, 1 << 20);
  const auto push = [&]<class T>(std::vector<std::optional<T>> cells) {
    auto values = MutableBuffer::Allocate(budget, cells.size() * sizeof(T));
    auto valid = MutableBuffer::Allocate(budget, 1);
    valid.data()[0] = {};
    for (size_t i = 0; i < cells.size(); ++i) {
      const T value = cells[i].value_or(0);
      std::memcpy(values.data() + i * sizeof(T), &value, sizeof(T));
      if (cells[i]) valid.data()[0] |= std::byte(1u << i);
    }
    const std::array columns{Column{std::move(values).Freeze(), std::move(valid).Freeze(), 0, sizeof(T)}};
    input->PushBatch(MakeSinkBatch(budget, schema, cells.size(), columns));
  };
  push(std::vector<std::optional<int32_t>>{7, {}});
  push(std::vector<std::optional<int64_t>>{large});
  push(std::vector<std::optional<int32_t>>{{}, 1000, -2500});
  push(std::vector<std::optional<int64_t>>{-large});
  push(std::vector<std::optional<int32_t>>{3});
  input->finished = true;
  input->Notify();
  auto plan = BindWindow(BindInput(schema), {}, {}, {Col("d").Min().Alias("least"), Col("d").Max().Alias("most")}, frame).upstream;
  auto invoke = MakeWindowPipeline(std::make_shared<Input>(schema, input), plan, output, contexts);
  std::array<std::vector<Cell>, 2> results;
  RuntimeAccess::Start(session, [&](QueryState& state, size_t) {
    for (size_t i = 0; i < contexts; ++i) invoke(state, i);
    while (auto batch = output->TakeBatch())
      for (size_t c = 0; c < 2; ++c) {
        const auto& column = Columns(*batch)[c + 1];
        for (size_t row = 0; row < batch->num_rows(); ++row) {
          Int128 value;
          std::memcpy(&value, column.values.data() + (column.offset + row) * sizeof(value), sizeof(value));
          results[c].push_back(static_cast<int64_t>(value));
        }
      }
    return output->finished ? InvokeResult::Finished : InvokeResult::Ready;
  })->Wait();
  CHECK(results[0] == least);
  CHECK(results[1] == most);
}

void WindowTypedNarrowDecimalsAndEdgeValues() {
  using namespace quixote::detail;
  // Feed narrow 4-byte and 8-byte Decimal128 columns with non-zero offsets and nulls
  // directly into MakeWindowPipeline, exercising typed AccumulateFrame and Lag/Lead widening.
  const Schema schema{{
      {"k", Type::Int64, false, {}},
      {"d4", Type::Decimal128(9, 2), true, {}},
      {"d8", Type::Decimal128(15, 2), true, {}},
      {"u64", Type::UInt64, true, {}},
      {"f32", Type::Float32, true, {}},
  }, {}};
  auto runtime = MakeTestRuntime({1, 1, 32 << 20});
  Session session(runtime, 16 << 20);

  constexpr size_t kPad = 5;
  constexpr size_t kRows = 6;
  const int64_t ks[kRows] = {1, 1, 1, 2, 2, 3};
  const std::optional<int32_t> d4s[kRows] = {125, std::nullopt, -50, std::nullopt, std::nullopt, 999};
  const std::optional<int64_t> d8s[kRows] = {100000000000LL, -25000000000LL, std::nullopt, std::nullopt, std::nullopt, 42};
  const std::optional<uint64_t> u64s[kRows] = {UINT64_MAX - 10, 5, std::nullopt, 0, UINT64_MAX, std::nullopt};
  const float nan32 = std::numeric_limits<float>::quiet_NaN();
  const std::optional<float> f32s[kRows] = {-0.0f, 1.5f, nan32, std::nullopt, std::nullopt, -2.5f};

  auto make_padded_batch = [&](const std::shared_ptr<QueryBudget>& budget) {
    auto make_fixed = [&]<class T>(const std::optional<T>* vals, uint8_t width) -> Column {
      auto buf = MutableBuffer::Allocate(budget, (kPad + kRows) * sizeof(T));
      auto val = MutableBuffer::Allocate(budget, (kPad + kRows + 7) / 8);
      std::memset(buf.data(), 0, buf.size());
      std::memset(val.data(), 0, val.size());
      for (size_t i = 0; i < kRows; ++i) {
        if (!vals[i]) continue;
        const size_t idx = kPad + i;
        val.data()[idx / 8] |= std::byte(1u << (idx % 8));
        std::memcpy(buf.data() + idx * sizeof(T), &*vals[i], sizeof(T));
      }
      return {std::move(buf).Freeze(), std::move(val).Freeze(), kPad, width};
    };
    auto kbuf = MutableBuffer::Allocate(budget, (kPad + kRows) * sizeof(int64_t));
    std::memset(kbuf.data(), 0, kbuf.size());
    for (size_t i = 0; i < kRows; ++i)
      std::memcpy(kbuf.data() + (kPad + i) * sizeof(int64_t), &ks[i], sizeof(int64_t));

    std::vector<Column> cols{
        Column{std::move(kbuf).Freeze(), Buffer{}, kPad},
        make_fixed(d4s, 4),
        make_fixed(d8s, 8),
        make_fixed(u64s, 0),
        make_fixed(f32s, 0),
    };
    return MakeSinkBatch(budget, schema, kRows, cols);
  };

  auto channel = std::make_shared<OutputState>();
  auto win_plan = BindWindow(
      BindInput(schema), {"k"}, {},
      {
          Col("d4").Sum().Alias("sd4"),
          Col("d4").Min().Alias("mind4"),
          Col("d4").Max().Alias("maxd4"),
          Col("d4").Lag(1).Alias("lagd4"),
          Col("d8").Sum().Alias("sd8"),
          Col("d8").Lead(1).Alias("leadd8"),
          Col("u64").Sum().Alias("su64"),
          Col("u64").Min().Alias("minu64"),
          Col("u64").Max().Alias("maxu64"),
          Col("f32").Sum().Alias("sf32"),
          Col("f32").Min().Alias("minf32"),
          Col("f32").Max().Alias("maxf32"),
      }).upstream;
  auto output = std::make_shared<OutputState>();
  auto invoke = MakeWindowPipeline(std::make_shared<Input>(schema, channel), win_plan, output);
  std::vector<Batch> out_batches;
  bool seeded = false;
  auto query = RuntimeAccess::Start(session, [&](QueryState& state, size_t index) {
    if (!seeded) {
      seeded = true;
      // Allocate from the query's own budget and drop local setup references so
      // OwnSharedBuffers keeps the buffers in place with non-zero starting offsets.
      channel->batch = make_padded_batch(state.budget());
      channel->finished = true;
    }
    const auto res = invoke(state, index);
    if (output->batch) {
      out_batches.push_back(std::move(*output->batch));
      output->batch.reset();
    }
    return res;
  });
  query->Wait();
  size_t total_out_rows = 0;
  for (const auto& ob : out_batches) {
    const auto cols = Columns(ob);
    for (size_t c = 0; c < 5; ++c) CHECK(cols[c].offset == kPad + total_out_rows);
    CHECK(cols[1].value_width == 4 && cols[2].value_width == 8);
    total_out_rows += ob.num_rows();
  }
  CHECK(total_out_rows == kRows);
  auto locate = [&](size_t global_r) -> std::pair<std::span<const Column>, size_t> {
    size_t base = 0;
    for (const auto& ob : out_batches) {
      if (global_r < base + ob.num_rows()) return {Columns(ob), global_r - base};
      base += ob.num_rows();
    }
    CHECK(false);
    return {{}, 0};
  };
  auto is_valid = [&](size_t c, size_t r) {
    const auto [out_cols, lr] = locate(r);
    return !out_cols[c].validity.size() ||
        bits::GetBit(reinterpret_cast<const uint8_t*>(out_cols[c].validity.data()), out_cols[c].offset + lr);
  };
  auto dec128 = [&](size_t c, size_t r) {
    const auto [out_cols, lr] = locate(r);
    Int128 v = 0;
    std::memcpy(&v, out_cols[c].values.data() + (out_cols[c].offset + lr) * sizeof(Int128), sizeof(Int128));
    return v;
  };
  auto u64_at = [&](size_t c, size_t r) {
    const auto [out_cols, lr] = locate(r);
    uint64_t v = 0;
    std::memcpy(&v, out_cols[c].values.data() + (out_cols[c].offset + lr) * sizeof(uint64_t), sizeof(uint64_t));
    return v;
  };
  auto f32_at = [&](size_t c, size_t r) {
    const auto [out_cols, lr] = locate(r);
    float v = 0;
    std::memcpy(&v, out_cols[c].values.data() + (out_cols[c].offset + lr) * sizeof(float), sizeof(float));
    return v;
  };
  auto f64_at = [&](size_t c, size_t r) {
    const auto [out_cols, lr] = locate(r);
    double v = 0;
    std::memcpy(&v, out_cols[c].values.data() + (out_cols[c].offset + lr) * sizeof(double), sizeof(double));
    return v;
  };

  // Partition k=1 (rows 0..2): d4={125,null,-50}, d8={1e11,-2.5e10,null}, u64={UINT64_MAX-10,5,null}, f32={-0.0,1.5,NaN}
  for (size_t r = 0; r < 3; ++r) {
    CHECK(is_valid(5, r) && dec128(5, r) == 75);               // sd4
    CHECK(is_valid(6, r) && dec128(6, r) == -50);              // mind4
    CHECK(is_valid(7, r) && dec128(7, r) == 125);              // maxd4
    CHECK(is_valid(9, r) && dec128(9, r) == 75000000000LL);    // sd8
    CHECK(is_valid(11, r) && u64_at(11, r) == UINT64_MAX - 5);  // su64
    CHECK(is_valid(12, r) && u64_at(12, r) == 5);              // minu64
    CHECK(is_valid(13, r) && u64_at(13, r) == UINT64_MAX - 10);  // maxu64
    CHECK(is_valid(14, r) && std::isnan(f64_at(14, r)));       // sf32
    CHECK(is_valid(15, r) && f32_at(15, r) == 0.0f);           // minf32
    CHECK(is_valid(16, r) && std::isnan(f32_at(16, r)));       // maxf32
  }
  // lagd4 on k=1: [null, 125, null]
  CHECK(!is_valid(8, 0));
  CHECK(is_valid(8, 1) && dec128(8, 1) == 125);
  CHECK(!is_valid(8, 2));
  // leadd8 on k=1: [-25000000000, null, null]
  CHECK(is_valid(10, 0) && dec128(10, 0) == -25000000000LL);
  CHECK(!is_valid(10, 1) && !is_valid(10, 2));
  // Partition k=2 (rows 3..4): all-null d4/d8/f32, u64={0, UINT64_MAX}
  for (size_t r : {size_t{3}, size_t{4}}) {
    CHECK(!is_valid(5, r) && !is_valid(6, r) && !is_valid(7, r) && !is_valid(9, r));
    CHECK(is_valid(11, r) && u64_at(11, r) == UINT64_MAX);
    CHECK(is_valid(12, r) && u64_at(12, r) == 0);
    CHECK(is_valid(13, r) && u64_at(13, r) == UINT64_MAX);
    CHECK(!is_valid(14, r) && !is_valid(15, r) && !is_valid(16, r));
  }
  // Partition k=3 (row 5): single row d4=999, d8=42, u64=null, f32=-2.5
  CHECK(is_valid(5, 5) && dec128(5, 5) == 999);
  CHECK(is_valid(9, 5) && dec128(9, 5) == 42);
  CHECK(!is_valid(11, 5) && !is_valid(12, 5) && !is_valid(13, 5));
  CHECK(is_valid(14, 5) && f64_at(14, 5) == -2.5);
  CHECK(is_valid(15, 5) && f32_at(15, 5) == -2.5f);
  CHECK(is_valid(16, 5) && f32_at(16, 5) == -2.5f);
  out_batches.clear();
  CHECK(runtime->stats().working_live_bytes == 0);
  CHECK(runtime->stats().active_reserved_bytes == 0);
}

void WindowStreamingRetiresMidBatchPartitions() {
  using namespace quixote::detail;
  // Multi-batch partitions ending mid-batch (2,000-row batches, 15,000-row wide
  // partitions => ~7.7 MiB each) under a 12 MiB query budget that fits one
  // partition at a time but cannot hold two adjacent partitions together.
  const Schema schema{{
      {"k", Type::Int64, false, {}},
      {"v", Type::Int64, false, {}},
      {"s", Type::Utf8, false, {}},
  }, {}};
  constexpr size_t kBatchRows = 2000;
  constexpr size_t kPartRows = 15000;
  constexpr size_t kParts = 3;
  constexpr size_t kTotal = kPartRows * kParts;
  constexpr size_t kBatches = (kTotal + kBatchRows - 1) / kBatchRows;
  constexpr size_t kPayloadBytes = 512;

  auto make_payload = [&](size_t row) {
    const size_t part = row / kPartRows;
    const size_t pos = row % kPartRows;
    char head[32];
    const int n = std::snprintf(head, sizeof(head), "p%zu-%05zu-", part, pos);
    std::string out(head, static_cast<size_t>(n));
    out.append(kPayloadBytes - out.size(), static_cast<char>('a' + (part % 26)));
    return out;
  };
  auto make_input_batch = [&](const std::shared_ptr<QueryBudget>& budget, size_t b) {
    const size_t start = b * kBatchRows;
    const size_t rows = std::min(kBatchRows, kTotal - start);
    auto kbuf = MutableBuffer::Allocate(budget, rows * sizeof(int64_t));
    auto vbuf = MutableBuffer::Allocate(budget, rows * sizeof(int64_t));
    std::vector<std::string> payloads;
    payloads.reserve(rows);
    for (size_t i = 0; i < rows; ++i) {
      const size_t row = start + i;
      const int64_t k = static_cast<int64_t>(row / kPartRows);
      const int64_t v = static_cast<int64_t>((row % kPartRows) % 100);
      std::memcpy(kbuf.data() + i * sizeof(int64_t), &k, sizeof(int64_t));
      std::memcpy(vbuf.data() + i * sizeof(int64_t), &v, sizeof(int64_t));
      payloads.push_back(make_payload(row));
    }
    auto scol = MakeStrings(budget, rows, 4, [&](size_t i) -> StringValue { return payloads[i]; });
    std::vector<Column> cols{
        Column{std::move(kbuf).Freeze(), Buffer{}},
        Column{std::move(vbuf).Freeze(), Buffer{}},
        std::move(scol),
    };
    return MakeSinkBatch(budget, schema, rows, cols);
  };

  auto runtime = MakeTestRuntime({1, 1, 32 << 20});
  Session session(runtime, 12 << 20);
  auto channel = std::make_shared<OutputState>();
  auto output = std::make_shared<OutputState>();
  auto win_plan = BindWindow(
      BindInput(schema), {"k"}, {},
      {
          RowNumber().Alias("rn"),
          Col("v").Sum().Alias("sv"),
          Col("v").Lag(1, Lit(int64_t{-1})).Alias("lagv"),
          Col("s").Min().Alias("mins"),
      }).upstream;
  auto invoke = MakeWindowPipeline(std::make_shared<Input>(schema, channel), win_plan, output);

  const Int128 expected_part_sum = static_cast<Int128>(kPartRows / 100) * (100 * 99 / 2);
  size_t next_batch = 0;
  size_t verified = 0;
  bool saw_partial_slice = false;
  auto query = RuntimeAccess::Start(session, [&](QueryState& state, size_t index) {
    if (!channel->batch && next_batch < kBatches) {
      channel->batch = make_input_batch(state.budget(), next_batch++);
      if (next_batch == kBatches) channel->finished = true;
    }
    const auto res = invoke(state, index);
    if (output->batch) {
      Batch out = std::move(*output->batch);
      output->batch.reset();
      if (out.num_rows() == 1000 && verified < kTotal - kBatchRows) saw_partial_slice = true;
      const auto cols = Columns(out);
      for (uint64_t r = 0; r < out.num_rows(); ++r, ++verified) {
        const size_t part = verified / kPartRows;
        const size_t pos = verified % kPartRows;
        int64_t rn = 0, sv = 0, lagv = 0;
        std::memcpy(&rn, cols[3].values.data() + (cols[3].offset + r) * sizeof(int64_t), sizeof(int64_t));
        std::memcpy(&sv, cols[4].values.data() + (cols[4].offset + r) * sizeof(int64_t), sizeof(int64_t));
        std::memcpy(&lagv, cols[5].values.data() + (cols[5].offset + r) * sizeof(int64_t), sizeof(int64_t));
        CHECK(rn == static_cast<int64_t>(pos + 1));
        CHECK(sv == expected_part_sum);
        CHECK(lagv == (pos == 0 ? int64_t{-1} : static_cast<int64_t>((pos - 1) % 100)));
        const auto got_min = StringAt(cols[6], r);
        CHECK(got_min && *got_min == make_payload(part * kPartRows));
      }
    }
    return res;
  });
  query->Wait();
  CHECK(verified == kTotal);
  CHECK(saw_partial_slice);
  CHECK(runtime->stats().working_live_bytes == 0);
  CHECK(runtime->stats().active_reserved_bytes == 0);
}

void ParallelSortMaterializeCollectAndStream() {
  using namespace quixote::detail;
  const Schema schema{{
      {"k", Type::Int64, true, {}},
      {"id", Type::Int64, false, {}},
      {"s", Type::Utf8, true, {}},
      {"ls", Type::LargeUtf8(), true, {}},
  }, {}};
  // Five input batches cross two radix slices. Three output chunks leave
  // one of the four contexts idle and the last chunk short.
  ScopedSortSteps steps({.order = 64, .output = 32});
  constexpr size_t kBatches = 5;
  constexpr size_t kRowsPerBatch = 15;
  constexpr size_t kTotal = kBatches * kRowsPerBatch;

  auto ledger = std::make_shared<MemoryLedger>();
  auto budget = std::make_shared<QueryBudget>(ledger, 128 << 20);
  std::vector<std::optional<std::string>> all_strings(kTotal);
  for (size_t id = 0; id < kTotal; ++id) {
    if (id % 11 == 0) all_strings[id] = std::nullopt;
    else if (id % 7 == 0) all_strings[id] = std::string{};
    else if (id % 13 == 0) all_strings[id] = std::string("a\0b", 3) + std::to_string(id);
    else if (id % 19 == 0) all_strings[id] = std::string(4500, static_cast<char>('a' + (id % 26)));
    else all_strings[id] = "row-" + std::to_string(id) + "-é";
  }

  std::vector<Batch> input_batches;
  std::vector<std::optional<int64_t>> all_keys(kTotal);
  for (size_t b = 0; b < kBatches; ++b) {
    const size_t pad = (b % 3) * 5;
    const size_t total = pad + kRowsPerBatch;
    auto k_buf = MutableBuffer::Allocate(budget, total * sizeof(int64_t));
    auto k_val = MutableBuffer::Allocate(budget, (total + 7) / 8);
    std::memset(k_val.data(), 0, k_val.size());
    auto id_buf = MutableBuffer::Allocate(budget, total * sizeof(int64_t));
    for (size_t r = 0; r < kRowsPerBatch; ++r) {
      const size_t gid = b * kRowsPerBatch + r;
      const size_t idx = pad + r;
      if (gid % 17 != 0) {
        const int64_t kv = (static_cast<int64_t>((gid * 7) % 19) - 9) * 257;
        all_keys[gid] = kv;
        std::memcpy(k_buf.data() + idx * sizeof(int64_t), &kv, sizeof(kv));
        k_val.data()[idx / 8] |= std::byte(1u << (idx % 8));
      }
      const int64_t idv = static_cast<int64_t>(gid);
      std::memcpy(id_buf.data() + idx * sizeof(int64_t), &idv, sizeof(idv));
    }
    auto make_str_col = [&](uint8_t offset_width) {
      auto col = MakeStrings(budget, total, offset_width, [&](size_t i) -> StringValue {
        if (i < pad) return std::nullopt;
        const auto& s = all_strings[b * kRowsPerBatch + (i - pad)];
        if (!s) return std::nullopt;
        return std::string_view(*s);
      });
      col.offset = pad;
      return col;
    };
    std::vector<Column> cols;
    cols.emplace_back(std::move(k_buf).Freeze(), std::move(k_val).Freeze(), pad);
    cols.emplace_back(std::move(id_buf).Freeze(), Buffer{}, pad);
    cols.push_back(make_str_col(4));
    cols.push_back(make_str_col(8));
    input_batches.push_back(MakeBatch(budget, schema, kRowsPerBatch, cols));
  }
  auto input_table = Table::FromBatches(schema, std::move(input_batches));

  std::vector<size_t> expected(kTotal);
  for (size_t i = 0; i < kTotal; ++i) expected[i] = i;
  std::stable_sort(expected.begin(), expected.end(), [&](size_t a, size_t b) {
    if (all_keys[a].has_value() != all_keys[b].has_value()) return all_keys[a].has_value();
    if (!all_keys[a]) return false;
    return *all_keys[a] < *all_keys[b];
  });

  {
    auto runtime = MakeTestRuntime({4, 1, 256 << 20});
    Session session(runtime, 192 << 20);
    for (bool collect : {true, false}) {
      auto query = session.FromSource(std::make_shared<BatchesSource>(input_table)).Sort({{"k", false, false}});
      std::optional<QueryProfile> profile;
      Table result = collect ? query.Collect({.profile = true}) : [&] {
        std::vector<Batch> out;
        auto stream = query.Stream({.profile = true});
        while (auto b = stream.Next()) out.push_back(std::move(*b));
        profile = stream.profile();
        return Table::FromBatches(schema, std::move(out));
      }();
      CHECK(result.num_rows() == kTotal);
      CHECK(result.batches().size() == 3);
      CHECK(result.batches()[0].num_rows() == 32 && result.batches()[1].num_rows() == 32);
      CHECK(result.batches()[2].num_rows() == 11);
      if (collect) profile = result.profile();
      CHECK(profile);
      CHECK(std::ranges::any_of(profile->spans, [](const TraceSpan& span) {
        return span.name == "Sort.Radix";
      }));
      const auto keys = Values(result, 0);
      size_t pos = 0;
      for (const auto& batch : result.batches()) {
        const auto cols = Columns(batch);
        for (uint64_t r = 0; r < batch.num_rows(); ++r, ++pos) {
          const size_t gid = expected[pos];
          CHECK(keys[pos] == all_keys[gid]);
          int64_t actual_id = 0;
          std::memcpy(&actual_id, cols[1].values.data() + (cols[1].offset + r) * sizeof(int64_t), sizeof(int64_t));
          CHECK(actual_id == static_cast<int64_t>(gid));
          const auto& exp_s = all_strings[gid];
          const auto s4 = StringAt(cols[2], r);
          const auto s8 = StringAt(cols[3], r);
          CHECK(s4.has_value() == exp_s.has_value());
          CHECK(s8.has_value() == exp_s.has_value());
          if (exp_s) {
            CHECK(*s4 == *exp_s);
            CHECK(*s8 == *exp_s);
          }
        }
      }
      CHECK(pos == kTotal);
    }
    CHECK(runtime->stats().working_live_bytes == 0);
    CHECK(runtime->stats().active_reserved_bytes == 0);
  }
}

void ParallelSortMaterializeStreamCloseAndLimitStop() {
  const Schema schema{{{"k", Type::Int64, false, {}}, {"id", Type::Int64, false, {}}}, {}};
  constexpr size_t kRows = 70000;
  std::vector<Cell> keys(kRows), ids(kRows);
  for (size_t i = 0; i < kRows; ++i) {
    keys[i] = static_cast<int64_t>(kRows - 1 - i);
    ids[i] = static_cast<int64_t>(i);
  }
  auto table = Table::FromBatches(schema, {FixtureBatch(schema, {keys, ids})});

  // 1. Close stream mid-materialization under 4 workers; retained batch stays valid.
  {
    auto runtime = MakeTestRuntime({4, 1, 64 << 20});
    Session session(runtime, 32 << 20);
    auto stream = session.FromTable(table).Sort({{"k"}}).Stream();
    auto first = stream.Next();
    CHECK(first && first->num_rows() == 32768);
    stream.Close();
    CHECK(runtime->stats().working_live_bytes == 0);
    CHECK(runtime->stats().active_reserved_bytes == 0);
    runtime->Close();
    const auto retained = Values(Table::FromBatches(schema, {*first}), 0);
    CHECK(retained.front() == 0 && retained.back() == 32767);
  }

  // 2. Full sort feeding a filter, and then a streaming Limit, which the sort does not know about:
  //    downstream Limit sets output->stopped mid-materialization.
  {
    auto runtime = MakeTestRuntime({4, 1, 64 << 20});
    Session session(runtime, 32 << 20);
    auto result = session.FromTable(table).Sort({{"k"}}).Filter({Col("k").Greater(Lit(int64_t{-1}))}).Limit(100, 5000).Collect();
    const auto vals = Values(result, 0);
    CHECK(vals.size() == 100);
    CHECK(vals.front() == 5000 && vals.back() == 5099);
    CHECK(runtime->stats().working_live_bytes == 0);
    CHECK(runtime->stats().active_reserved_bytes == 0);
  }
}

// A list of no rows is fine for each type, whether there are batches or not. Then nothing has an address.
void NoRowsOfAnyType() {
  using namespace quixote::detail;
  Session session(MakeTestRuntime({1, 1, 64 << 20}), 32 << 20);
  const auto table = session.Sql("SELECT nullif(i, 3) AS i, i > 2 AS b, nullif(i > 2, true) AS nb, i::DECIMAL(30,2) AS d, nullif(i, 1)::DECIMAL(9,2) AS nd, i / 2 AS f, "
                                 "'text ' || i AS s, nullif('a', 'a') AS ns, [i, NULL] AS l, {'a': i, 'b': 'x'} AS st, MAP {'k': i} AS m FROM range(5) AS t(i)").Collect();
  const auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 1 << 20);
  BudgetResource resource(budget);
  for (const bool narrow : {true, false}) {
    for (const auto& batches : {table.batches(), {}}) {
      const auto none = MaterializeRows(budget, &resource, table.schema(), batches, {}, narrow);
      CHECK(none.num_rows() == 0 && Columns(none).size() == table.schema().fields.size());
    }
  }
}

void ParallelSortMaterializeNarrowDecimals() {
  using namespace quixote::detail;
  const Schema schema{{
      {"d4", Type::Decimal128(9, 2), true, {}},
      {"d8", Type::Decimal128(15, 2), true, {}},
      {"d48", Type::Decimal128(15, 2), true, {}},
      {"dmix", Type::Decimal128(15, 2), true, {}},
  }, {}};
  auto ledger = std::make_shared<MemoryLedger>();
  auto budget = std::make_shared<QueryBudget>(ledger, 16 << 20);
  BudgetResource resource(budget);

  auto make_dec_col = [&](const std::vector<std::optional<int64_t>>& vals, uint8_t width) -> Column {
    const size_t n = vals.size();
    const size_t w = width ? width : 16;
    auto buf = MutableBuffer::Allocate(budget, n * w);
    std::memset(buf.data(), 0, buf.size());
    auto val = MutableBuffer::Allocate(budget, (n + 7) / 8);
    std::memset(val.data(), 0, val.size());
    for (size_t i = 0; i < n; ++i) {
      if (!vals[i]) continue;
      val.data()[i / 8] |= std::byte(1u << (i % 8));
      if (w == 4) {
        int32_t v = static_cast<int32_t>(*vals[i]);
        std::memcpy(buf.data() + i * 4, &v, 4);
      } else if (w == 8) {
        int64_t v = *vals[i];
        std::memcpy(buf.data() + i * 8, &v, 8);
      } else {
        Int128 v = *vals[i];
        std::memcpy(buf.data() + i * 16, &v, 16);
      }
    }
    return {std::move(buf).Freeze(), std::move(val).Freeze(), 0, width};
  };

  constexpr size_t kPerBatch = 100;
  std::vector<std::optional<int64_t>> v0(kPerBatch), v1(kPerBatch);
  for (size_t i = 0; i < kPerBatch; ++i) {
    v0[i] = (i % 9 == 0) ? std::nullopt : std::optional<int64_t>(static_cast<int64_t>(i) - 50);
    v1[i] = (i % 7 == 0) ? std::nullopt : std::optional<int64_t>(-1000 - static_cast<int64_t>(i));
  }
  std::vector<Column> c0{make_dec_col(v0, 4), make_dec_col(v0, 8), make_dec_col(v0, 4), make_dec_col(v0, 8)};
  std::vector<Column> c1{make_dec_col(v1, 4), make_dec_col(v1, 8), make_dec_col(v1, 8), make_dec_col(v1, 0)};
  std::vector<Batch> batches{
      MakeSinkBatch(budget, schema, kPerBatch, c0),
      MakeSinkBatch(budget, schema, kPerBatch, c1),
  };
  std::vector<SortRow> rows;
  rows.reserve(2 * kPerBatch);
  for (size_t i = 0; i < kPerBatch; ++i) {
    rows.push_back({1, kPerBatch - 1 - i});
    rows.push_back({0, i});
  }

  auto check_values = [&](const Batch& out, bool expect_narrow) {
    const auto cols = Columns(out);
    CHECK(cols[0].value_width == (expect_narrow ? 4 : 0));
    CHECK(cols[1].value_width == (expect_narrow ? 8 : 0));
    CHECK(cols[2].value_width == (expect_narrow ? 8 : 0));
    CHECK(cols[3].value_width == 0);
    for (size_t c = 0; c < 4; ++c) {
      const auto vec = ColumnVector(schema.fields[c].type, cols[c]);
      for (size_t i = 0; i < rows.size(); ++i) {
        const auto exp = rows[i].batch == 0 ? v0[rows[i].row] : v1[rows[i].row];
        const bool valid = !vec.validity || bits::GetBit(vec.validity, vec.offset + i);
        CHECK(valid == exp.has_value());
        if (exp) CHECK(ReadLane(vec, i) == Int128(*exp));
      }
    }
  };

  {
    auto internal = MaterializeRows(budget, &resource, schema, batches, rows, /*preserve_narrow_decimals=*/true);
    check_values(internal, true);
    auto pub = MaterializeRows(budget, &resource, schema, batches, rows, /*preserve_narrow_decimals=*/false);
    check_values(pub, false);
  }
  batches.clear();
  c0.clear();
  c1.clear();
  CHECK(ledger->stats().working_live_bytes == 0);
}

void ParallelSortMaterializeStringFallbackUnderTightBudget() {
  using namespace quixote::detail;
  // 1. TryGatherStrings fallback both when spans (256 KiB) cannot fit alone (180 KiB)
  //    and when spans fits alone but cannot coexist with offsets+values (~346 KiB > 310 KiB).
  {
    constexpr size_t kRows = 16384;
    const Schema schema{{{"s", Type::Utf8, false, {}}}, {}};
    auto src_ledger = std::make_shared<MemoryLedger>();
    auto src_budget = std::make_shared<QueryBudget>(src_ledger, 16 << 20);
    auto col = MakeStrings(src_budget, kRows, 4, [](size_t i) -> StringValue {
      return (i & 1) ? std::string_view("ab") : std::string_view("c");
    });
    std::vector<Column> src_cols{std::move(col)};
    std::vector<Batch> batches{MakeBatch(src_budget, schema, kRows, src_cols)};
    std::vector<SortRow> rows(kRows);
    for (size_t i = 0; i < kRows; ++i) rows[i] = {0, kRows - 1 - i};

    for (uint64_t limit : {uint64_t{180} << 10, uint64_t{310} << 10}) {
      auto ledger = std::make_shared<MemoryLedger>();
      auto budget = std::make_shared<QueryBudget>(ledger, limit);
      BudgetResource resource(budget);
      {
        auto out = MaterializeRows(budget, &resource, schema, batches, rows);
        CHECK(out.num_rows() == kRows);
        const auto& out_col = Columns(out)[0];
        for (size_t i = 0; i < kRows; ++i) {
          const size_t src = kRows - 1 - i;
          const auto got = StringAt(out_col, i);
          CHECK(got.has_value());
          CHECK(*got == ((src & 1) ? "ab" : "c"));
        }
      }
      CHECK(ledger->stats().working_live_bytes == 0);
    }
  }

  // 2. TryGatherFixedColumn fallback when sources table (4096 * 32 = 128 KiB) fits alone
  //    and output values (32 KiB) fit alone, but both together exceed 148 KiB.
  {
    constexpr size_t kCount = 4096;
    const Schema schema{{{"x", Type::Int64, false, {}}}, {}};
    std::vector<Batch> batches;
    std::vector<SortRow> rows;
    batches.reserve(kCount);
    rows.reserve(kCount);
    for (size_t i = 0; i < kCount; ++i) {
      batches.push_back(FixtureBatch(schema, {{Cell{static_cast<int64_t>(i)}}}));
      rows.push_back({kCount - 1 - i, 0});
    }
    auto ledger = std::make_shared<MemoryLedger>();
    auto budget = std::make_shared<QueryBudget>(ledger, 148 << 10);
    BudgetResource resource(budget);
    {
      auto out = MaterializeRows(budget, &resource, schema, batches, rows);
      CHECK(out.num_rows() == kCount);
      const auto& column = Columns(out)[0];
      for (size_t i = 0; i < kCount; ++i) {
        int64_t value = 0;
        std::memcpy(&value, column.values.data() + (column.offset + i) * 8, 8);
        CHECK(value == static_cast<int64_t>(kCount - 1 - i));
      }
    }
    CHECK(ledger->stats().working_live_bytes == 0);
  }

  // 3. StringColumnView fallback when views (4096 * 40 = 160 KiB) fits alone
  //    and output (~24 KiB) fits alone, but both together exceed 172 KiB.
  {
    constexpr size_t kCount = 4096;
    const Schema schema{{{"s", Type::Utf8, false, {}}}, {}};
    auto src_ledger = std::make_shared<MemoryLedger>();
    auto src_budget = std::make_shared<QueryBudget>(src_ledger, 32 << 20);
    std::vector<Batch> batches;
    std::vector<SortRow> rows;
    batches.reserve(kCount);
    rows.reserve(kCount);
    for (size_t i = 0; i < kCount; ++i) {
      auto col = MakeStrings(src_budget, 1, 4, [&](size_t) -> StringValue {
        return (i & 1) ? std::string_view("ab") : std::string_view("c");
      });
      std::vector<Column> cols{std::move(col)};
      batches.push_back(MakeBatch(src_budget, schema, 1, cols));
      rows.push_back({kCount - 1 - i, 0});
    }
    auto ledger = std::make_shared<MemoryLedger>();
    auto budget = std::make_shared<QueryBudget>(ledger, 172 << 10);
    BudgetResource resource(budget);
    {
      auto out = MaterializeRows(budget, &resource, schema, batches, rows);
      CHECK(out.num_rows() == kCount);
      const auto& out_col = Columns(out)[0];
      for (size_t i = 0; i < kCount; ++i) {
        const size_t src = kCount - 1 - i;
        const auto got = StringAt(out_col, i);
        CHECK(got.has_value());
        CHECK(*got == ((src & 1) ? "ab" : "c"));
      }
    }
    CHECK(ledger->stats().working_live_bytes == 0);
  }
}

void ParallelSortMaterializeSkewedTightBudgetFallback() {
  using namespace quixote::detail;
  const Schema schema{{{"k", Type::Int64, false, {}}, {"s", Type::Utf8, false, {}}}, {}};
  auto src_ledger = std::make_shared<MemoryLedger>();
  auto src_budget = std::make_shared<QueryBudget>(src_ledger, 128 << 20);

  auto make_batch = [&](size_t n, auto key_fn, size_t str_len) {
    auto kbuf = MutableBuffer::Allocate(src_budget, n * sizeof(int64_t));
    for (size_t r = 0; r < n; ++r) {
      const int64_t k = static_cast<int64_t>(key_fn(r));
      std::memcpy(kbuf.data() + r * sizeof(int64_t), &k, sizeof(k));
    }
    const std::string payload(str_len, 'x');
    auto scol = MakeStrings(src_budget, n, 4, [&](size_t) -> StringValue { return payload; });
    std::vector<Column> cols;
    cols.emplace_back(std::move(kbuf).Freeze());
    cols.push_back(std::move(scol));
    return MakeBatch(src_budget, schema, n, cols);
  };

  // 1. Streaming WITHOUT spill: 112,304 rows (4 chunks: 32,768/32,768/32,768/14,000).
  //    Batches 0..15 have 2-byte strings so StartEmit starts 4 parallel workers.
  //    Chunks 1, 2 and 3 each carry ~5.9 MiB of strings. Under a 10 MiB budget,
  //    any two wide chunks exceed the limit while one chunk fits serially (~8.3 MiB
  //    peak), so fallback must release all discarded and worker-retained batches
  //    before Serial starts.
  {
    constexpr size_t kPerBatch = 3500;
    constexpr size_t kWidePerChunk = 4 * kPerBatch;
    constexpr size_t kTotal = 3 * 32768 + kWidePerChunk;
    std::vector<Batch> batches;
    batches.reserve(32);
    std::vector<size_t> expected_len(kTotal, 2);
    size_t tiny_cursor = 0;
    auto next_tiny_key = [&] {
      while ((tiny_cursor >= 32768 && tiny_cursor < 32768 + kWidePerChunk) ||
             (tiny_cursor >= 65536 && tiny_cursor < 65536 + kWidePerChunk) ||
             (tiny_cursor >= 98304)) {
        ++tiny_cursor;
      }
      return tiny_cursor++;
    };
    for (size_t b = 0; b < 20; ++b) {
      const size_t n = b < 16 ? kPerBatch : 3576;
      std::vector<size_t> keys(n);
      for (size_t r = 0; r < n; ++r) keys[r] = next_tiny_key();
      batches.push_back(make_batch(n, [&](size_t r) { return keys[r]; }, 2));
    }
    CHECK(tiny_cursor == 98304);
    for (size_t chunk_base : {size_t{32768}, size_t{65536}, size_t{98304}}) {
      for (size_t b = 0; b < 4; ++b) {
        const size_t base = chunk_base + b * kPerBatch;
        for (size_t r = 0; r < kPerBatch; ++r) expected_len[base + r] = 420;
        batches.push_back(make_batch(kPerBatch, [&](size_t r) { return base + r; }, 420));
      }
    }
    auto table = Table::FromBatches(schema, std::move(batches));

    auto runtime = MakeTestRuntime({4, 1, 32 << 20});
    Session session(runtime, 10 << 20);
    for (int run = 0; run < 4; ++run) {
      auto stream = session.FromTable(table).Sort({{"k"}}).Stream();
      uint64_t rows = 0;
      int64_t prev = -1;
      while (auto b = stream.Next()) {
        const auto cols = Columns(*b);
        for (uint64_t r = 0; r < b->num_rows(); ++r) {
          int64_t v = 0;
          std::memcpy(&v, cols[0].values.data() + (cols[0].offset + r) * sizeof(int64_t), sizeof(int64_t));
          CHECK(v == prev + 1);
          const auto s = StringAt(cols[1], r);
          CHECK(s.has_value() && s->size() == expected_len[static_cast<size_t>(v)]);
          prev = v;
          ++rows;
        }
      }
      CHECK(rows == kTotal);
    }
    CHECK(runtime->stats().working_live_bytes == 0);
    CHECK(runtime->stats().active_reserved_bytes == 0);
  }

  // Build 70,000-row skewed table for spill-assisted streaming and collection fallback tests:
  // Batches 0..15 (tiny 2-byte strings) cover all of chunk 0 ([0, 32768)), the tail of chunk 1,
  // and all of chunk 2 ([65536, 70000), tiny ~70 KiB so it finishes rapidly before chunk 1).
  // Batches 16..19 (14,000 rows x 2,048 B = 28.7 MiB) map to chunk 1 ([32768, 46768)).
  constexpr size_t kSkewPerBatch = 3500;
  constexpr size_t kSkewTotal = 20 * kSkewPerBatch;
  std::vector<size_t> skew_expected_len(kSkewTotal, 2);
  Table skew_table = [&] {
    std::vector<Batch> batches;
    batches.reserve(20);
    size_t tiny_cursor = 0;
    auto next_tiny_key = [&] {
      if (tiny_cursor == 32768) tiny_cursor = 32768 + 4 * kSkewPerBatch;
      return tiny_cursor++;
    };
    for (size_t b = 0; b < 16; ++b) {
      std::vector<size_t> keys(kSkewPerBatch);
      for (size_t r = 0; r < kSkewPerBatch; ++r) keys[r] = next_tiny_key();
      batches.push_back(make_batch(kSkewPerBatch, [&](size_t r) { return keys[r]; }, 2));
    }
    for (size_t b = 0; b < 4; ++b) {
      const size_t base = 32768 + b * kSkewPerBatch;
      for (size_t r = 0; r < kSkewPerBatch; ++r) skew_expected_len[base + r] = 2048;
      batches.push_back(make_batch(kSkewPerBatch, [&](size_t r) { return base + r; }, 2048));
    }
    return Table::FromBatches(schema, std::move(batches));
  }();

  // 2. Streaming WITH spill enabled under a 16 MiB budget: high enough to avoid any
  //    ingestion spill (assert total_spilled_bytes == 0), so StartEmit enters ParallelStream.
  //    Chunk 2 (tiny) finishes before chunk 1 (28.7 MiB) hits ResourceLimit; fallback
  //    discards chunk 2, frees memory before Serial, halves chunk size, and delivers all rows.
  const auto spill_dir = MakeTestDirectory("quixote-parallel-materialize-skew-fallback");
  {
    auto runtime = MakeTestRuntime({4, 1, 64 << 20, spill_dir});
    Session session(runtime, 16 << 20);
    auto stream = session.FromTable(skew_table).Sort({{"k"}}).Stream();
    uint64_t rows = 0;
    int64_t prev = -1;
    while (auto b = stream.Next()) {
      const auto cols = Columns(*b);
      for (uint64_t r = 0; r < b->num_rows(); ++r) {
        int64_t v = 0;
        std::memcpy(&v, cols[0].values.data() + (cols[0].offset + r) * sizeof(int64_t), sizeof(int64_t));
        CHECK(v == prev + 1);
        const auto s = StringAt(cols[1], r);
        CHECK(s.has_value() && s->size() == skew_expected_len[static_cast<size_t>(v)]);
        prev = v;
        ++rows;
      }
    }
    CHECK(rows == kSkewTotal);
    CHECK(runtime->stats().total_spilled_bytes == 0);
    CHECK(runtime->stats().working_live_bytes == 0);
    CHECK(runtime->stats().active_reserved_bytes == 0);
  }

  // 3a. Collection OOM unwind: same 70,000-row skewed table under 16 MiB (no spill).
  //     ParallelCollect finishes tiny chunks 0 and 2, chunk 1 hits ResourceLimit,
  //     rewinds and releases discards, serial retry throws ResourceLimit with zero leaks.
  {
    auto runtime = MakeTestRuntime({4, 1, 64 << 20});
    Session session(runtime, 16 << 20);
    bool hit_limit = false;
    try {
      (void)session.FromTable(skew_table).Sort({{"k"}}).Collect();
    } catch (const EngineError& error) {
      hit_limit = error.code() == ErrorCode::ResourceLimit;
    }
    CHECK(hit_limit);
    CHECK(runtime->stats().working_live_bytes == 0);
    CHECK(runtime->stats().active_reserved_bytes == 0);
  }

  // 3b. Deterministic ParallelCollect fallback that succeeds after releasing pressure:
  //     70,000 rows where chunk 0 and chunk 2 are tiny and chunk 1 holds ~7.0 MiB (512 B strings).
  //     After ingest finishes (so no ingest spill happens), an 8 MiB sibling buffer on the query
  //     budget forces chunk 1 to fail in ParallelCollect while chunks 0 and 2 succeed. Fallback
  //     discards chunk 2, frees it before Serial, halves chunk rows, and once the first halved
  //     serial sub-chunk is counted (impossible before fallback), the sibling buffer releases and
  //     Serial finishes the complete, ordered 70,000-row table with zero drops or duplicates.
  {
    std::vector<size_t> collect_expected_len(kSkewTotal, 2);
    std::vector<Batch> batches;
    batches.reserve(20);
    size_t tiny_cursor = 0;
    auto next_tiny_key = [&] {
      if (tiny_cursor == 32768) tiny_cursor = 32768 + 4 * kSkewPerBatch;
      return tiny_cursor++;
    };
    for (size_t b = 0; b < 16; ++b) {
      std::vector<size_t> keys(kSkewPerBatch);
      for (size_t r = 0; r < kSkewPerBatch; ++r) keys[r] = next_tiny_key();
      batches.push_back(make_batch(kSkewPerBatch, [&](size_t r) { return keys[r]; }, 2));
    }
    for (size_t b = 0; b < 4; ++b) {
      const size_t base = 32768 + b * kSkewPerBatch;
      for (size_t r = 0; r < kSkewPerBatch; ++r) collect_expected_len[base + r] = 512;
      batches.push_back(make_batch(kSkewPerBatch, [&](size_t r) { return base + r; }, 512));
    }

    auto runtime = MakeTestRuntime({4, 1, 64 << 20, spill_dir});
    Session session(runtime, 16 << 20);
    auto channel = std::make_shared<OutputState>();
    channel->ordered_output = true;
    channel->internal_sink = true;
    channel->max_buffered = batches.size() + 1;
    for (size_t b = 0; b < batches.size(); ++b) channel->PushBatch(batches[b], b * kSkewPerBatch);
    channel->finished = true;

    QueryProfiler profiler(RuntimeAccess::Ledger(RuntimeAccess::Bind(session)), 4, 1, 4, {});
    auto output = std::make_shared<OutputState>();
    output->profiler = &profiler;
    output->op = profiler.Operator("Sort");
    auto plan = std::make_shared<BoundPlan>(BindSort(BindInput(schema), {{"k"}}));
    auto invoke = MakeSortPipeline(std::make_shared<Input>(schema, channel), plan, output, true, 4);

    std::mutex pressure_mu;
    std::optional<MutableBuffer> pressure;
    bool saw_empty_channel = false;
    bool pressure_armed = false;
    bool pressure_released = false;
    auto query = RuntimeAccess::Start(session,
        [invoke = std::move(invoke), channel, output, &pressure_mu, &pressure,
         &saw_empty_channel, &pressure_armed, &pressure_released](QueryState& state, size_t index) {
          {
            std::lock_guard lock(pressure_mu);
            if (!pressure_armed && index == 0) {
              // Wait until index 0 has already observed empty channel + EOF on an earlier
              // invocation so input_finished_ is true and MaybeFlush cannot trigger an ingest spill.
              if (saw_empty_channel) {
                pressure.emplace(MutableBuffer::Allocate(state.budget(), 8 << 20));
                pressure_armed = true;
              } else {
                std::lock_guard ch_lock(channel->mutex);
                if (!channel->batch && channel->finished) saw_empty_channel = true;
              }
            } else if (pressure_armed && !pressure_released) {
              // ParallelCollect commits output counts only on completion or fallback;
              // seeing a non-multiple of 32,768 proves Serial fallback ran and halved output_chunk_rows.
              const uint64_t out_rows = std::atomic_ref(output->op->op.rows_out).load(std::memory_order_relaxed);
              if (out_rows > 0 && (out_rows % 32768) != 0) {
                pressure.reset();
                pressure_released = true;
              }
            }
          }
          const auto res = invoke(state, index);
          bool ready = false;
          {
            std::lock_guard lock(output->mutex);
            ready = output->table.has_value();
          }
          if (ready) {
            if (index == 0) state.Wake();
            return InvokeResult::Finished;
          }
          return res;
        }, std::nullopt, {}, 4);
    query->Wait();
    CHECK(pressure_armed && pressure_released);
    CHECK(output->table.has_value());
    CHECK(output->op->op.rows_out == kSkewTotal);
    CHECK(runtime->stats().total_spilled_bytes == 0);
    const auto& result = *output->table;
    CHECK(result.num_rows() == kSkewTotal);
    int64_t prev = -1;
    uint64_t rows = 0;
    for (const auto& batch : result.batches()) {
      const auto cols = Columns(batch);
      for (uint64_t r = 0; r < batch.num_rows(); ++r) {
        int64_t v = 0;
        std::memcpy(&v, cols[0].values.data() + (cols[0].offset + r) * sizeof(int64_t), sizeof(int64_t));
        CHECK(v == prev + 1);
        const auto s = StringAt(cols[1], r);
        CHECK(s.has_value() && s->size() == collect_expected_len[static_cast<size_t>(v)]);
        prev = v;
        ++rows;
      }
    }
    CHECK(rows == kSkewTotal);
    output->table.reset();
    CHECK(runtime->stats().working_live_bytes == 0);
    CHECK(runtime->stats().active_reserved_bytes == 0);
  }

  // 3c. ParallelCollect WITHOUT spill: 84,000 rows (3 chunks; chunk 0 tiny, chunks 1 and 2
  //     ~5.0 MiB each). Under a 13.5 MiB budget with a 3.5 MiB sibling buffer held until
  //     more than chunk 0 has been committed, chunks 1 and 2 cannot coexist in parallel.
  //     Fallback must release discarded and worker-retained tail chunks before Serial retries
  //     chunk 1; once chunk 1 commits (> 32,768 rows), the sibling buffer releases and Serial
  //     finishes chunk 2 without OOM.
  {
    constexpr size_t kPerBatch = 3500;
    constexpr size_t kTotal = 24 * kPerBatch;
    std::vector<size_t> collect_expected_len(kTotal, 2);
    std::vector<Batch> batches;
    batches.reserve(24);
    size_t tiny_cursor = 0;
    auto next_tiny_key = [&] {
      while ((tiny_cursor >= 32768 && tiny_cursor < 32768 + 14000) ||
             (tiny_cursor >= 65536 && tiny_cursor < 65536 + 14000)) {
        ++tiny_cursor;
      }
      return tiny_cursor++;
    };
    for (size_t b = 0; b < 16; ++b) {
      std::vector<size_t> keys(kPerBatch);
      for (size_t r = 0; r < kPerBatch; ++r) keys[r] = next_tiny_key();
      batches.push_back(make_batch(kPerBatch, [&](size_t r) { return keys[r]; }, 2));
    }
    for (size_t chunk_base : {size_t{32768}, size_t{65536}}) {
      for (size_t b = 0; b < 4; ++b) {
        const size_t base = chunk_base + b * kPerBatch;
        for (size_t r = 0; r < kPerBatch; ++r) collect_expected_len[base + r] = 360;
        batches.push_back(make_batch(kPerBatch, [&](size_t r) { return base + r; }, 360));
      }
    }

    auto runtime = MakeTestRuntime({4, 1, 64 << 20});
    Session session(runtime, (13 << 20) + (512 << 10));
    for (int run = 0; run < 4; ++run) {
      auto channel = std::make_shared<OutputState>();
      channel->ordered_output = true;
      channel->internal_sink = true;
      channel->max_buffered = batches.size() + 1;
      for (size_t b = 0; b < batches.size(); ++b) channel->PushBatch(batches[b], b * kPerBatch);
      channel->finished = true;

      QueryProfiler profiler(RuntimeAccess::Ledger(RuntimeAccess::Bind(session)), 4, 1, 4, {});
      auto output = std::make_shared<OutputState>();
      output->profiler = &profiler;
      output->op = profiler.Operator("Sort");
      auto plan = std::make_shared<BoundPlan>(BindSort(BindInput(schema), {{"k"}}));
      auto invoke = MakeSortPipeline(std::make_shared<Input>(schema, channel), plan, output, true, 4);

      std::mutex pressure_mu;
      std::optional<MutableBuffer> pressure;
      bool saw_empty_channel = false;
      bool pressure_armed = false;
      bool pressure_released = false;
      auto query = RuntimeAccess::Start(session,
          [invoke = std::move(invoke), channel, output, &pressure_mu, &pressure,
           &saw_empty_channel, &pressure_armed, &pressure_released](QueryState& state, size_t index) {
            {
              std::lock_guard lock(pressure_mu);
              if (!pressure_armed && index == 0) {
                if (saw_empty_channel) {
                  pressure.emplace(MutableBuffer::Allocate(state.budget(), (3 << 20) + (512 << 10)));
                  pressure_armed = true;
                } else {
                  std::lock_guard ch_lock(channel->mutex);
                  if (!channel->batch && channel->finished) saw_empty_channel = true;
                }
              } else if (pressure_armed && !pressure_released) {
                const uint64_t out_rows = std::atomic_ref(output->op->op.rows_out).load(std::memory_order_relaxed);
                if (out_rows > 32768) {
                  pressure.reset();
                  pressure_released = true;
                }
              }
            }
            const auto res = invoke(state, index);
            bool ready = false;
            {
              std::lock_guard lock(output->mutex);
              ready = output->table.has_value();
            }
            if (ready) {
              if (index == 0) state.Wake();
              return InvokeResult::Finished;
            }
            return res;
          }, std::nullopt, {}, 4);
      query->Wait();
      CHECK(pressure_armed && pressure_released);
      CHECK(output->table.has_value());
      CHECK(output->op->op.rows_out == kTotal);
      const auto& result = *output->table;
      CHECK(result.num_rows() == kTotal);
      int64_t prev = -1;
      uint64_t rows = 0;
      for (const auto& batch : result.batches()) {
        const auto cols = Columns(batch);
        for (uint64_t r = 0; r < batch.num_rows(); ++r) {
          int64_t v = 0;
          std::memcpy(&v, cols[0].values.data() + (cols[0].offset + r) * sizeof(int64_t), sizeof(int64_t));
          CHECK(v == prev + 1);
          const auto s = StringAt(cols[1], r);
          CHECK(s.has_value() && s->size() == collect_expected_len[static_cast<size_t>(v)]);
          prev = v;
          ++rows;
        }
      }
      CHECK(rows == kTotal);
      output->table.reset();
    }
    CHECK(runtime->stats().working_live_bytes == 0);
    CHECK(runtime->stats().active_reserved_bytes == 0);
  }
  std::filesystem::remove_all(spill_dir);
}

// More rows than a sort hands on in one piece, with ties, NULLs, long and short texts, and decimals of three widths. The keys
// of these orders fit into one word beside the place of the row.
void ManyRowsKeepTheirColumns() {
  Session session(MakeTestRuntime({4, 1, 1 << 30}), 512 << 20);
  session.Execute("CREATE TABLE t AS SELECT range AS id, CASE WHEN range % 19 <> 0 THEN range * 7919 % 1009 - 500 END AS k,"
              " CASE WHEN range % 13 <> 0 THEN repeat('z', range % 5 * 50) || range % 97 END AS s, CASE WHEN range % 17 <> 0 THEN (range % 5000 * 0.01)::DECIMAL(9,2) END AS small,"
              " CASE WHEN range % 23 <> 0 THEN (range * 100000.01)::DECIMAL(15,2) END AS medium, (range * 12345678901234.5678)::DECIMAL(30,4) AS large, CASE WHEN range % 7 <> 0 THEN range::INTEGER END AS i,"
              " CASE WHEN range % 5 <> 0 THEN range % 3 = 0 END AS flag, CASE WHEN range % 11 <> 0 THEN encode('b' || range) END AS b FROM range(9000)");
  for (const std::string keys : {"k NULLS LAST", "k DESC NULLS FIRST", "small NULLS LAST", "s NULLS LAST"}) {
    const auto sorted = [&] {
      ScopedSortSteps steps({.order = 4096, .output = 2048});
      return session.Sql("SELECT * FROM t ORDER BY " + keys).Collect();
    }();
    CHECK(sorted.batches().size() > 1);
    session.RegisterQuery("sorted", session.FromTable(sorted));
    // The place of each row in the table, by its keys, and by its columns.
    CHECK(Values(session.Sql("SELECT count(*) FROM (SELECT row_number() OVER () AS place, row_number() OVER (ORDER BY " + keys + ", id) AS wanted FROM sorted)"
                             " WHERE place = wanted").Collect()) == (std::vector<Cell>{9000}));
    CHECK(Values(session.Sql("SELECT count(*) FROM t JOIN sorted USING (id) WHERE t.k IS NOT DISTINCT FROM sorted.k AND t.s IS NOT DISTINCT FROM sorted.s"
                             " AND t.small IS NOT DISTINCT FROM sorted.small AND t.medium IS NOT DISTINCT FROM sorted.medium AND t.large = sorted.large"
                             " AND t.i IS NOT DISTINCT FROM sorted.i AND t.flag IS NOT DISTINCT FROM sorted.flag AND t.b IS NOT DISTINCT FROM sorted.b").Collect()) ==
          (std::vector<Cell>{9000}));
  }
}

void SortsWithParallelOutput() {
  ManyRowsKeepTheirColumns();
  ParallelTopKTests();
  ParallelTopKWideRowBudgetTests();
  ParallelSortMaterializeCollectAndStream();
  ParallelSortMaterializeStreamCloseAndLimitStop();
  ParallelSortMaterializeNarrowDecimals();
  NoRowsOfAnyType();
  ParallelSortMaterializeStringFallbackUnderTightBudget();
  ParallelSortMaterializeSkewedTightBudgetFallback();
  SortWakesProducersOnceForHalfAQueue();
  for (const bool to_disk : {true, false})
    for (const bool collect : {true, false}) {
      SortsWithoutRoomForAFrame(2, 200, to_disk, collect);
      SortsWithoutRoomForAFrame(1, 200, to_disk, collect);
      SortsWithoutRoomForAFrame(1, {}, to_disk, collect);
    }
  for (const bool cancel : {false, true}) {
    ProducersWakeAfterEachPause({}, cancel);
    ProducersWakeAfterEachPause(5, cancel);
  }
  UnorderedOrdinalSortPreservesTies();
  UnorderedOrdinalSpillSortPreservesTies();
}

void Limits() {
  LimitsAreStableSorts();
  HeapsTakeLongBatchesFromEitherEnd();
  OffsetsOfLongLimits();
  EqualRowsKeepTheirOrderInDifferentFiles();
  for (const auto kind : {Misleading::Integers, Misleading::Decimals, Misleading::Nulls}) MisleadingSampleGivesNoBound(kind);
  for (const bool two_keys : {false, true}) TiesOfTheBound(two_keys);
  RowsKeepTheirPlacesInACut();
  for (const bool nulls : {false, true}) WinnersFarIntoABatch(nulls);
  LargeLimitWorksInSteps();
  SampleDoesNotFollowRepeatingKeys();
}

void Windows() {
  ShortQueryRunsDuringWindowReduction(false);
  ShortQueryRunsDuringWindowReduction(true);
  WindowPeersAcrossBatches();
  PartitionedWindowsAcrossSortChunks();
  WindowRangesFinishOutOfOrder(false);
  WindowRangesFinishOutOfOrder(true);
  WindowContextGoesOnBeforeEarlierRanges();
  for (const bool partitioned : {false, true}) {
    WindowRangesLeaveInAnyOrder(partitioned, 100);
    WindowRangesLeaveInAnyOrder(partitioned, 1);
  }
  RunningTotalsBelowAGrouping();
  for (const bool dense : {false, true}) RanksBelowAGrouping(dense);
  LargePartitionLeavesTheRestToOthers(false);
  LargePartitionLeavesTheRestToOthers(true);
  LargePartitionNeedsRoomForItsFunctions(true);
  LargePartitionNeedsRoomForItsFunctions(false);
  WindowRowsLeaveBeforeTheInputEnds();
  WindowTotalsWaitWithoutAContext();
  WindowRowsLeaveOneByOneWhileMemoryIsShort();
  SerialWindowFillsItsOutput();
  SerialWindowLeavesMemoryForItsOutput(false);
  SerialWindowLeavesMemoryForItsOutput(true);
  SmallWindowBudgetWithManyContexts();
  WindowLargeLiteralDefaults();
  WindowStreamingPartitionsBoundedMemory();
  WindowStreamingRetiresMidBatchPartitions();
  WindowTypedNarrowDecimalsAndEdgeValues();
  constexpr int64_t large = 999'999'999'999;
  for (const size_t contexts : {1, 2}) {
    WindowExtremesAcrossDecimalWidths(contexts, {}, std::vector<Cell>(8, -large), std::vector<Cell>(8, large));
    WindowExtremesAcrossDecimalWidths(contexts, {WindowFrame::Unit::Rows, {}, 0},
                                      {7, 7, 7, 7, 7, -2500, -large, -large}, {7, 7, large, large, large, large, large, large});
  }
}

void Sorts() {
  SortBatchesAndCompose(1);
  SortBatchesAndCompose(4);
  TopKSpansOutputBatches();
  CloseSortedStream();
  CancelAcceptedRead();
  CollectionHandoffIsFinal();
  EofWakeCanRunCancellationHook();
  IndependentQueryRunsDuringSorting();
  IndependentQueryRunsDuringSorting(true);
  // Cancel again after the sort has advanced into the radix passes.
  IndependentQueryRunsDuringSorting(true, 24);
  IndependentQueryRunsDuringSorting(true, 0, true);
  // In the middle of a slice that takes many steps.
  IndependentQueryRunsDuringSorting(false, 150, false, true);
  IndependentQueryRunsDuringSorting(true, 150, false, true);
  SortStepsBoundComparisonsAndPreserveRows();
  KeyOrderMatchesStableComparisonSort();
  SignedKeysAcrossSlices();
  TextContinuationsAcrossSlices();
  RadixSlicesResumeAcrossBatchBoundaries();
  DenseKeyRangesAcrossSteps();
  OrderedRadixSuffix();
  TiedRunsAcrossSlices();
  EqualRowsBeforeOtherTies();
  SortIndexAtWordBoundary();
  ConstantKeyFitsOneIndex();
  KeyOrderOrdersTiedRunsWithinTheIndexMemory();
  KeyOrderSpreadsBatchWorkOverSteps();
  ParallelSortNeedsNoMoreThanTheSerialOne();
  SlicesMeasureAcrossUnevenBatches();
  OneKeyNeedsHalfTheMemoryAtLeast();
  SortedRowsCopyWithoutRoomForTheBatchTable();
  MergeWorkspaceUsesQueryBudget();
}

// Three tests, because under sanitizers all of this takes longer than one test may: `windows` runs the windows, `limits`
// the sorts of which only the first rows are asked for, and without an argument the program runs the rest.
int main(int argc, char** argv) {
  if (argc > 1) {
    const std::string_view part = argv[1];
    CHECK(argc == 2 && (part == "windows" || part == "limits"));
    part == "windows" ? Windows() : Limits();
    return 0;
  }
  SortsWithParallelOutput();
  Sorts();
}
