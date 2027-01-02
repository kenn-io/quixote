// SPDX-License-Identifier: MIT
#include "array_fixture.h"
#include "distinct_group.h"
#include "utf8.h"
#include "pipeline.h"
#include "query.h"
#include "quixote/query.h"
#include "quixote/sql.h"
#include "runtime_factory.h"
#include "scan.h"
#include <algorithm>
#include <array>
#include <cmath>
#include <cstring>
#include <functional>
#include <memory_resource>
#include <random>
#include <set>
#include <stdexcept>
#include <string>

using namespace quixote;
using namespace quixote::detail;

namespace {
// Force the same hash and lane values for three different groups. A null
// in either key must be distinct from a zero inserted in an earlier batch.
void LateNullKeys() {
  std::pmr::monotonic_buffer_resource resource;
  DistinctTable table(&resource, std::array{Type::Int64, Type::Int64, Type::Int64}, 2);
  const std::array<int64_t, 3> tuple{0, 0, -1};
  const std::array<uint32_t, 1> hash{7};
  const std::array<uint8_t, 3> both{1, 1, 1}, left{1, 0, 1}, right{0, 1, 1};
  for (auto valid : {both, both, right, left, right, both, left})
    table.InsertBatch(tuple, valid, hash);
  CHECK(table.size() == 3);
  CHECK(table.ValidAt(0) && table.ValidAt(1));
  CHECK(!table.ValidAt(3) && table.ValidAt(4));
  CHECK(table.ValidAt(6) && !table.ValidAt(7));
}

// The middle context contributes no values. Fill a frame from the two
// others, then resume partway through the last set. The duplicate across
// contexts must disappear on replay, even across a frame boundary.
void SpillAcrossContexts(const Type& binary, size_t max_rows, size_t max_bytes,
                         const std::vector<size_t>& frame_rows) {
  const Schema schema{{{"k", Type::Int64}, {"v", Type::Int64}}};
  const Schema frames{{{"partial", binary, false}}};
  std::shared_ptr<const BoundPlan> group = std::make_shared<BoundPlan>(
      BindGroupBy(BindInput(schema), {Col("k")}, {Col("v").CountDistinct(), CountRows()}));
  while (group && !DistinctState::HasDistinct(*group)) group = group->upstream;
  CHECK(group);
  const auto storage = DistinctStoragePlan(group);
  const auto operands = DistinctOperands(*group, *storage);
  auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 1 << 20);
  BudgetResource resource(budget);
  DistinctState state(&resource, budget, *group, operands, 3);
  KernelScratch scratch(&resource);
  const auto first = FixtureBatch(schema, {{0, 1, 0}, {7, 8, 7}}, 5, true);
  const auto last = FixtureBatch(schema, {{{}, 0, 1}, {7, 7, INT64_MAX}}, 1, true);
  state.IngestBatch(0, scratch, Columns(first), 0, first.num_rows(), {});
  state.IngestBatch(2, scratch, Columns(last), 0, last.num_rows(), {});

  DistinctTable replay(&resource, state.tuple_types(0), 1);
  for (auto rows : frame_rows) {
    auto frame = state.PopSpillKeyFrame(0, frames, max_rows, max_bytes);
    CHECK(frame && frame->num_rows() == rows);
    CHECK(rows == 1 || Columns(*frame)[0].values.size() <= max_bytes);
    replay.MergeKeyFrame(*frame);
  }
  CHECK(!state.PopSpillKeyFrame(0, frames, max_rows, max_bytes));
  std::set<std::pair<Cell, int64_t>> pairs;
  for (size_t i = 0; i < replay.size(); ++i) {
    const auto key = replay.ValidAt(2 * i) ? Cell{replay.KeyAt(2 * i)} : Cell{};
    CHECK(pairs.emplace(key, replay.KeyAt(2 * i + 1)).second);
  }
  CHECK((pairs == decltype(pairs){{0, 7}, {1, 8}, {{}, 7}, {1, INT64_MAX}}));
}

// Fails the allocation it is told to, as a query at its memory limit does.
class FailingResource final : public std::pmr::memory_resource {
 public:
  explicit FailingResource(std::pmr::memory_resource* upstream) : upstream_(upstream) {}
  size_t allocations = 0;
  size_t fail_at = SIZE_MAX;

 private:
  void* do_allocate(size_t bytes, size_t alignment) override {
    if (++allocations == fail_at) throw EngineError(ErrorCode::ResourceLimit, "memory limit exceeded");
    return upstream_->allocate(bytes, alignment);
  }
  void do_deallocate(void* p, size_t bytes, size_t alignment) override { upstream_->deallocate(p, bytes, alignment); }
  bool do_is_equal(const std::pmr::memory_resource& other) const noexcept override { return this == &other; }
  std::pmr::memory_resource* upstream_;
};

// A context that runs out of memory while it adds tuples to a partition can leave its lookup table
// half grown. The query has failed, but other contexts are still in their batches. None of them may
// add to that partition: a probe of such a table reads outside of it, or never ends.
void PartitionLeftHalfFilledIsNotUsedAgain() {
  const Schema schema{{{"k", Type::Int64, false, {}}, {"v", Type::Int64, false, {}}}, {}};
  std::shared_ptr<const BoundPlan> group = std::make_shared<BoundPlan>(
      BindGroupBy(BindInput(schema), {Col("k")}, {Col("v").CountDistinct(), CountRows()}));
  while (group && !DistinctState::HasDistinct(*group)) group = group->upstream;
  CHECK(group);
  const auto storage = DistinctStoragePlan(group);
  const auto operands = DistinctOperands(*group, *storage);
  constexpr int64_t rows = 8192;
  auto batch = [&](int64_t first) {
    std::vector<Cell> keys, values;
    for (int64_t i = first; i < first + rows; ++i) {
      keys.push_back(i);
      values.push_back(i % 7);
    }
    return FixtureBatch(schema, {keys, values});
  };
  std::vector<Batch> input;
  for (int64_t i = 0; i < 4; ++i) input.push_back(batch(i * rows));
  const auto later = batch(4 * rows);
  size_t failures = 0;
  // Fail an allocation, in each run a later one, until a run needs fewer than that. A lookup table
  // that grows makes six in a row, so every fifth is enough.
  for (size_t fail_at = 1;; fail_at += 5) {
    auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 4 << 20);
    BudgetResource resource(budget);
    FailingResource failing(&resource);
    DistinctState state(&failing, budget, *group, operands, 2);
    KernelScratch scratch(&resource);
    failing.allocations = 0;
    failing.fail_at = fail_at;
    try {
      for (const auto& b : input) state.IngestBatch(0, scratch, Columns(b), 0, rows, {});
      break;
    } catch (const EngineError& error) {
      CHECK(error.code() == ErrorCode::ResourceLimit);
      ++failures;
    }
    failing.fail_at = SIZE_MAX;
    // Another context, still in its batch, brings tuples for every partition.
    state.IngestBatch(1, scratch, Columns(later), 0, rows, {});
  }
  CHECK(failures > 0);
}

// There are as many partitions as it takes until the rows of each fit into the cache of a thread.
void PartitionsFitTheCache() {
  const Schema schema{{{"k", Type::Int64, false}, {"v", Type::Int64, false}}, {}};
  constexpr int64_t rows = 10'000;
  std::vector<uint32_t> tenth;
  for (uint32_t i = 0; i < rows; i += 10) tenth.push_back(i);
  std::vector<Batch> input;
  for (int64_t b = 0; b < 10; ++b) {
    std::vector<Cell> keys, values;
    for (int64_t i = b * rows; i < (b + 1) * rows; ++i) {
      keys.push_back(i % 3);
      values.push_back(i);
    }
    input.push_back(FixtureBatch(schema, {keys, values}));
  }
  struct Case {
    uint64_t input_rows;
    size_t cache_bytes = 512 << 10;
    bool groups = false, filtered = false;
    size_t contexts = 2;
    uint64_t limit = 1 << 30;
    Expr counted = Col("v");
  };
  const auto partitions = [&](const Case& c) {
    std::shared_ptr<const BoundPlan> plan = std::make_shared<BoundPlan>(BindGroupBy(
        BindInput(schema), c.groups ? std::vector<Expr>{Col("k")} : std::vector<Expr>{}, {c.counted.CountDistinct(), CountRows()}));
    while (plan && !DistinctState::HasDistinct(*plan)) plan = plan->upstream;
    CHECK(plan);
    const auto storage = DistinctStoragePlan(plan);
    const auto operands = DistinctOperands(*plan, *storage);
    auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), c.limit);
    BudgetResource resource(budget);
    DistinctState state(&resource, budget, *plan, operands, c.contexts, c.input_rows, c.cache_bytes);
    KernelScratch scratch(&resource);
    // One context gets all rows. With a filter, a tenth of them passes, and it takes nearly all batches until there are
    // enough values for partitions.
    for (const auto& batch : std::span(input).first(c.filtered ? 10 : 1)) {
      state.CountInput(0, rows);
      state.IngestBatch(0, scratch, Columns(batch), 0, rows, c.filtered ? Selection(tenth) : Selection());
    }
    for (size_t worker = 0; worker < c.contexts; ++worker)
      while (!state.FinishWorkerFlush(worker)) {}
    state.PrepareFinalTasks();
    // The few rows here share the tasks at the end.
    CHECK(state.TotalFinalTasks() <= 3 && state.TotalFinalTasks() <= state.NumPartitions(0));
    return state.NumPartitions(0);
  };
  // 24 bytes for a number and its slots, and half as much again: 5 million take 171 parts of 1 MiB, or 42 of 4 MiB.
  CHECK(partitions({5'000'000, 1 << 20}) == 128 && partitions({5'000'000, 4 << 20}) == 32);
  // A million take 68 parts of 512 KiB, but none is for less than 20,000 values.
  CHECK(partitions({1'500'000}) == 64 && partitions({1'000'000}) == 32 && partitions({600'000}) == 16);
  CHECK(partitions({20'000'000}) == 256 && partitions({UINT64_MAX}) == 512 && partitions({UINT64_MAX, 4 << 20}) == 64);
  CHECK(partitions({0}) == 16 && partitions({.input_rows = 0, .contexts = 20}) == 128);  // As many as the contexts need.
  CHECK(partitions({.input_rows = 15'000'000, .filtered = true}) == 64);  // Only the share that passed so far.
  // Pairs and texts take more memory on their way.
  CHECK(partitions({.input_rows = 100'000'000, .groups = true}) == 256);
  const auto own_bytes = DistinctState::OwnTextBytes().exchange(0);  // Else the context waits for more texts before it makes some.
  CHECK(partitions({.input_rows = 100'000'000, .counted = Col("v").Cast(Type::Utf8)}) == 256);
  DistinctState::OwnTextBytes() = own_bytes;
  // With a small limit, additional ones have to be small beside it.
  CHECK(partitions({.input_rows = 100'000'000, .limit = 120 << 20}) == 64);
  CHECK(partitions({.input_rows = 100'000'000, .limit = 40 << 20}) == 16);
}

// The number of different texts, once all rows have come.
std::vector<Accumulator> FinishCounts(DistinctState& state, size_t contexts, const BoundPlan& plan) {
  for (size_t context = 0; context < contexts; ++context)
    while (!state.FinishWorkerFlush(context)) {}
  state.PrepareFinalTasks();
  std::vector<Accumulator> counts(plan.values.size());
  std::vector<DecimalSum> decimals(plan.values.size());
  for (size_t done = 0; done < state.TotalFinalTasks(); ++done) {
    auto& claim = state.FinalClaim(0);
    claim = state.ClaimFinalTask(0);
    while (!state.RunFinalStep(0, nullptr, counts, decimals)) {}
    claim = SIZE_MAX;
  }
  return counts;
}

uint64_t FinishCount(DistinctState& state, size_t contexts, const BoundPlan& plan) { return static_cast<uint64_t>(FinishCounts(state, contexts, plan)[0].count); }

// A context leaves out short texts that it has passed on before. Here are all lengths up to some that are too long for that, texts that differ only
// in zeros at their end, rows without a text, and rows that a filter leaves out. With 700 texts the small table has collisions, and with 20,000 no
// table has room for all.
void ShortTextsCountOnce() {
  const Schema schema{{{"v", Type::Utf8, true}}, {}};
  std::shared_ptr<const BoundPlan> plan = std::make_shared<BoundPlan>(BindGroupBy(BindInput(schema), {}, {Col("v").CountDistinct(), CountRows()}));
  while (plan && !DistinctState::HasDistinct(*plan)) plan = plan->upstream;
  CHECK(plan);
  const auto storage = DistinctStoragePlan(plan);
  const auto operands = DistinctOperands(*plan, *storage);
  constexpr size_t batch = 5'000, batches = 12;
  for (const size_t different : {3, 700, 3'000, 20'000})
    for (const size_t contexts : {1, 2, 4})
      for (const bool nulls : {false, true})
        for (const bool filter : {false, true}) {
          const auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), uint64_t{1} << 28);
          BudgetResource resource(budget);
          DistinctState state(&resource, budget, *plan, operands, contexts, batch * batches);
          KernelScratch scratch(&resource);
          std::set<std::string> expected;
          for (size_t b = 0; b < batches; ++b) {
            std::vector<std::optional<std::string>> texts;
            std::vector<uint32_t> selected;
            for (size_t i = 0; i < batch; ++i) {
              const size_t n = ((b * batch + i) * 2'654'435'761 + different) % 4'294'967'291 * 69'621 % 2'147'483'647 % different;
              auto text = std::to_string(n);
              if (n % 3 == 1) text.append(n % 7, '\0');
              if (n % 3 == 2) text.insert(0, n / 3 % 15, 'x');
              if (n == 0) text.clear();
              // In later batches, when the texts of the first ones are known: some texts with one more zero, and one of 16 bytes with which
              // another one begins.
              if (b >= batches / 2 && n % 3 == 1) text.push_back('\0');
              if (n == 2) text = std::string(b >= batches / 2 ? 16 : 20, 'p');
              const bool present = !nulls || (b * batch + i) % 11 != 4, chosen = !filter || i % 5 != 2;
              texts.push_back(present ? std::optional(text) : std::nullopt);
              if (chosen) selected.push_back(static_cast<uint32_t>(i));
              if (present && chosen) expected.insert(text);
            }
            const auto column = MakeStrings(budget, batch, b % 2 ? 8 : 4, [&](size_t i) -> StringValue { return texts[i] ? StringValue(*texts[i]) : StringValue(); });
            state.CountInput(b % contexts, batch);
            state.IngestBatch(b % contexts, scratch, {&column, 1}, 0, batch, filter ? Selection(selected) : Selection());
          }
          state.DivideTexts();
          CHECK(FinishCount(state, contexts, *plan) == expected.size());
        }
}

// A query over a few short texts takes that way, whatever plans it: without it, each row needs the hash of its text.
void AQueryLeavesOutShortTexts() {
  const Session session(MakeTestRuntime({2, 1, uint64_t{1} << 30}), uint64_t{1} << 28);
  const auto table = session.Sql("SELECT 'place ' || i * 7919 % 1000 AS v, i % 3 AS k FROM range(200000) t(i)").Collect();
  for (const std::string sql : {"SELECT count(DISTINCT v) AS n FROM t", "SELECT count(DISTINCT v) AS n, count(*) AS m, max(k) AS k FROM t", "SELECT count(DISTINCT v) AS n FROM t WHERE k < 2"}) {
    Session with(MakeTestRuntime({2, 1, uint64_t{1} << 30}), uint64_t{1} << 28);
    with.RegisterTable("t", table);
    DistinctState::RowsLeftOut() = 0;
    CHECK(with.Sql(sql).Collect().num_rows() == 1);
    CHECK(DistinctState::RowsLeftOut() > 100'000);
  }
}

// What a context remembers of dictionaries stays small, however many counts there are. Here each of 40 would take a byte for each of 200,000 entries,
// which is a quarter of the memory of both contexts. Four of them may do that.
void CountsRememberEntries(size_t counts, uint64_t least, uint64_t most) {
  constexpr size_t entries = 200'000, rows = 2'000;
  Schema schema;
  std::vector<Expr> values;
  for (size_t c = 0; c < counts; ++c) schema.fields.push_back({"c" + std::to_string(c), Type::Utf8, false, {}}), values.push_back(Col("c" + std::to_string(c)).CountDistinct());
  std::shared_ptr<const BoundPlan> plan = std::make_shared<BoundPlan>(BindGroupBy(BindInput(schema), {}, values));
  while (plan && !DistinctState::HasDistinct(*plan)) plan = plan->upstream;
  CHECK(plan);
  const auto storage = DistinctStoragePlan(plan);
  const auto operands = DistinctOperands(*plan, *storage);
  const auto much = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), uint64_t{1} << 30), budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), uint64_t{64} << 20);
  auto texts = MakeStrings(much, entries, 4, [](size_t i) -> StringValue { thread_local std::string text; return text = std::to_string(i); });
  auto numbers = MutableBuffer::Allocate(much, rows * sizeof(uint32_t));
  for (uint32_t i = 0; i < rows; ++i) {
    const uint32_t number = i % 500 * 400;
    std::memcpy(numbers.data() + i * sizeof(number), &number, sizeof(number));
  }
  Column column(std::move(numbers).Freeze(), {});
  column.children = NestedColumns::MakeDictionary(much, Type::Utf8, entries, std::move(texts));
  const std::vector<Column> input(counts, column);
  BudgetResource resource(budget);
  DistinctState state(&resource, budget, *plan, operands, 2, rows);
  KernelScratch scratch(&resource);
  state.CountInput(0, rows);
  state.IngestBatch(0, scratch, input, 0, rows, {});
  CHECK(budget->state()->Used() >= least && budget->state()->Used() < most);
  state.DivideTexts();
  for (const auto& count : FinishCounts(state, 2, *plan)) CHECK(count.count == 500);
}

// A context goes on with a set of its own as long as most texts come again there and the set does not get too large. Else the texts go to
// partitions, and so do the sets of many contexts in the end, where they take longer than the rows.
void TextsThatComeAgainStay() {
  const Schema schema{{{"v", Type::Utf8, false}}, {}};
  std::shared_ptr<const BoundPlan> plan = std::make_shared<BoundPlan>(BindGroupBy(BindInput(schema), {}, {Col("v").CountDistinct(), CountRows()}));
  while (plan && !DistinctState::HasDistinct(*plan)) plan = plan->upstream;
  CHECK(plan);
  const auto storage = DistinctStoragePlan(plan);
  const auto operands = DistinctOperands(*plan, *storage);
  constexpr uint64_t many = 10'000'000;
  struct Case {
    size_t different, rows;  // For each context.
    bool partitions;         // Once all rows have come.
    uint64_t input_rows = many;
    size_t contexts = 2;
    bool in_turn = false;  // Each text comes once before any comes again.
    size_t length = 20;
    uint64_t limit = uint64_t{1} << 30;
    bool divided = false;  // At the end.
  };
  const auto column = [](const auto& budget, const std::vector<size_t>& values, size_t length) {
    return MakeStrings(budget, values.size(), 4, [&](size_t i) -> StringValue {
      thread_local std::string text;
      text = std::to_string(values[i]);
      text.insert(0, length - text.size(), '0');
      return text;
    });
  };
  const auto check = [&](const Case& c) {
    const auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), c.limit);
    BudgetResource resource(budget);
    DistinctState state(&resource, budget, *plan, operands, c.contexts, c.input_rows);
    KernelScratch scratch(&resource);
    std::set<size_t> different;
    std::mt19937_64 random(7);
    constexpr size_t batch = 10'000;
    for (size_t begin = 0; begin < c.rows; begin += batch)
      for (size_t context = 0; context < c.contexts; ++context) {
        std::vector<size_t> values;
        for (size_t i = begin; i < begin + batch; ++i) values.push_back((c.in_turn ? i : random()) % c.different);
        const auto texts = column(budget, values, c.length);
        different.insert(values.begin(), values.end());
        state.CountInput(context, batch);
        state.IngestBatch(context, scratch, {&texts, 1}, 0, batch, {});
      }
    CHECK(!state.NumPartitions(0) == !c.partitions);
    state.DivideTexts();
    CHECK(!state.NumPartitions(0) == !(c.partitions || c.divided));
    CHECK(FinishCount(state, c.contexts, *plan) == different.size());
  };
  check({.different = 20'000, .rows = 100'000, .partitions = false});
  check({.different = 20'000, .rows = 100'000, .partitions = false, .length = 8});
  check({.different = 20'000, .rows = 100'000, .partitions = false, .in_turn = true});
  check({.different = 20'000, .rows = 50'000, .partitions = false, .contexts = 4, .divided = true});
  check({.different = 2'000, .rows = 50'000, .partitions = false, .contexts = 4});  // One context puts these together in no time.
  // If no text has come again, a context waits longer, for an eighth of its rows at most. In any other order some would have come again by then.
  check({.different = 1'000'000, .rows = 20'000, .partitions = false, .input_rows = 400'000, .in_turn = true});
  check({.different = 1'000'000, .rows = 40'000, .partitions = true, .input_rows = 400'000, .in_turn = true});
  check({.different = 1'000'000, .rows = 10'000, .partitions = true, .input_rows = 100'000, .in_turn = true});
  check({.different = 1'000'000, .rows = 20'000, .partitions = true});
  // Each context gets too few rows for its texts to come again often, or the texts take too much.
  check({.different = 20'000, .rows = 20'000, .partitions = true, .input_rows = 100'000});
  check({.different = 20'000, .rows = 40'000, .partitions = true, .length = 1'000});
  check({.different = 20'000, .rows = 40'000, .partitions = true, .limit = 16 << 20});
  // Once its set has gone to disk, a context decides again from the start.
  const auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), uint64_t{1} << 30);
  BudgetResource resource(budget);
  DistinctState state(&resource, budget, *plan, operands, 2, 1'000'000);
  KernelScratch scratch(&resource);
  std::mt19937_64 random(7);
  for (const auto& [rows, different] : {std::pair{40'000, 12'000}, std::pair{10'000, 1'000'000}}) {
    std::vector<size_t> values;
    for (int i = 0; i < rows; ++i) values.push_back(random() % static_cast<size_t>(different));
    const auto texts = column(budget, values, 20);
    CHECK(!state.NumPartitions(0));
    state.CountInput(0, static_cast<uint64_t>(rows));
    state.IngestBatch(0, scratch, {&texts, 1}, 0, static_cast<uint64_t>(rows), {});
    CHECK(!state.NumPartitions(0) == (different == 12'000));
    if (different == 12'000) state.ResetAfterSpill();
  }
}

// Flushing a worker's local distinct table into partitions packs a row's text columns with 32-bit
// offsets. A single row whose combined text exceeds the limit must fail with ResourceLimit rather
// than wrapping the offset and silently corrupting the flushed key/value.
void LocalFlushChecksRowTextLimit() {
  const Schema schema{{{"k", Type::Utf8, false}, {"v", Type::Utf8, false}}, {}};
  std::shared_ptr<const BoundPlan> plan = std::make_shared<BoundPlan>(
      BindGroupBy(BindInput(schema), {Col("k")}, {Col("v").CountDistinct(), CountRows()}));
  while (plan && !DistinctState::HasDistinct(*plan)) plan = plan->upstream;
  CHECK(plan);
  const auto storage = DistinctStoragePlan(plan);
  const auto operands = DistinctOperands(*plan, *storage);

  // Build small Utf8 batches directly without SQL. Worker 0 ingests one 20-byte text row into its local
  // table; worker 1 ingests three short distinct rows past a lowered promotion threshold so
  // FinishWorkerFlush(0) runs FlushWorkerLocalToPartitions.
  const auto utf8_batch = [&](const std::vector<std::string>& ks, const std::vector<std::string>& vs) {
    auto ledger = std::make_shared<MemoryLedger>();
    auto budget = std::make_shared<QueryBudget>(ledger, 1 << 20);
    auto make_col = [&](const std::vector<std::string>& items) {
      auto offsets = std::make_shared<std::vector<int32_t>>(items.size() + 1, 0);
      std::string joined;
      for (size_t i = 0; i < items.size(); ++i) {
        joined += items[i];
        (*offsets)[i + 1] = static_cast<int32_t>(joined.size());
      }
      auto bytes = std::make_shared<std::vector<std::byte>>(joined.size());
      if (!joined.empty()) std::memcpy(bytes->data(), joined.data(), joined.size());
      return Column(Buffer::Import(ledger, bytes, *bytes), {}, 0, 0,
                    Buffer::Import(ledger, offsets, std::as_bytes(std::span(*offsets))), 4);
    };
    const std::array cols{make_col(ks), make_col(vs)};
    return MakeBatch(budget, schema, ks.size(), cols);
  };
  const auto wide_batch = utf8_batch({"aaaaaaaaaa"}, {"bbbbbbbbbb"});
  const auto promote_batch = utf8_batch({"k0", "k1", "k2"}, {"v", "v", "v"});

  const auto run_flush = [&](uint32_t limit) {
    auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 64 << 20);
    BudgetResource resource(budget);
    DistinctState state(&resource, budget, *plan, operands, 2, 4, ThreadCacheBytes(), limit, 2);
    KernelScratch scratch(&resource);
    state.CountInput(0, wide_batch.num_rows());
    state.IngestBatch(0, scratch, Columns(wide_batch), 0, wide_batch.num_rows(), {});
    state.CountInput(1, promote_batch.num_rows());
    state.IngestBatch(1, scratch, Columns(promote_batch), 0, promote_batch.num_rows(), {});
    CHECK(state.NumPartitions(0) > 0);
    while (!state.FinishWorkerFlush(0)) {}
  };

  bool threw = false;
  try {
    run_flush(16);
  } catch (const EngineError& error) {
    threw = error.code() == ErrorCode::ResourceLimit;
  }
  CHECK(threw);
  run_flush(20);
}

// Like a file with a filter: one context gets slices of which an eighth passes, packed without the rows between, and
// skips as many rows after each, or hides them. It has to take the same steps in the end as an input without the other
// rows. With too many partitions, none would have enough rows for a table before the end.
struct PackedScan : ScanPlan {
  static constexpr uint64_t kPassing = 1024, kSlices = 100;
  uint64_t sparse, claimed_rows;  // One in so many rows passes in a slice.
  bool hides;
  Schema fields{{{"v", Type::Int64, false}}, {}};
  PackedScan(uint64_t sparse, uint64_t claimed_rows, bool hides) : sparse(sparse), claimed_rows(claimed_rows), hides(hides) {}
  const Schema& schema() const override { return fields; }
  std::optional<uint64_t> EstimatedRows() const override { return claimed_rows; }
  struct State : ScanState {
    const PackedScan& plan;
    std::vector<uint32_t> passing;
    std::optional<Batch> output;
    uint64_t step = 0;
    explicit State(const PackedScan& plan) : plan(plan) {
      for (uint32_t i = 0; i < kPassing; ++i) passing.push_back(i * plan.sparse);
    }
    std::optional<std::span<const Column>> BorrowOutput(size_t, uint32_t) override { return {}; }
    ScanResult Next(QueryState&, size_t context, uint64_t max_rows, ScanWork& work) override {
      if (context || step == 2 * kSlices) return {ScanStatus::Finished, {}, 0, 0};
      const auto rows = kPassing * plan.sparse, ordinal = step * rows;
      if (rows > max_rows) return {ScanStatus::Yield, {}, 0, 0};
      if (step++ % 2) {
        ScanResult skipped{ScanStatus::Skipped, {}, plan.sparse > 1 ? rows : 1, ordinal};
        if (plan.hides) {
          CHECK(work.count_hidden);
          skipped.hidden = skipped.rows;
        }
        return skipped;
      }
      return {ScanStatus::Ready, {}, rows, ordinal, passing};
    }
    ScanOutput Hydrate(size_t, uint32_t, std::span<const uint32_t> selection) override {
      std::vector<Cell> values;
      for (const auto row : selection) values.push_back(int64_t(step * 100'000 + row));
      output = FixtureBatch(plan.fields, {values});
      return {Columns(*output), true};
    }
  };
  std::unique_ptr<ScanState> Open(std::shared_ptr<QueryBudget>, const ScanProjection&, size_t,
                                  std::span<const ScanKeyFilter>) const override { return std::make_unique<State>(*this); }
};
void PackedRowsCountAsAllThatWereRead() {
  // Small limits would allow only the usual partitions. The query needs a few MiB.
  auto runtime = MakeTestRuntime({2, 1, uint64_t{8} << 30});
  const auto final_steps = [&](uint64_t sparse, uint64_t claimed_rows, bool hides = false) {
    Session session(runtime, uint64_t{4} << 30);
    session.RegisterQuery("t", QueryAccess::Make(session, std::make_shared<Input>(std::make_shared<PackedScan>(sparse, claimed_rows, hides))));
    const auto query = session.Sql("SELECT count(DISTINCT v) AS n FROM t");
    CHECK(Values(query.Collect()) == std::vector{Cell(PackedScan::kPassing * PackedScan::kSlices)});
    const auto result = query.Collect({.profile = true});
    CHECK(Values(result) == std::vector{Cell(PackedScan::kPassing * PackedScan::kSlices)});
    return std::ranges::count(result.profile()->spans, "Distinct.Drain", &TraceSpan::name);
  };
  CHECK(final_steps(8, 8'000'000) == final_steps(1, 8'000'000 / 16));
  // The estimate leaves hidden rows out, and so must the count. Otherwise it would be 32 partitions instead of 64 here, with
  // 512 KiB or 1 MiB of cache for each thread.
  CHECK(final_steps(8, 16'000'000, true) == final_steps(1, 16'000'000 / 8));
}
}

// Partitions that get no room keep their rows in the queues. All of them go to disk, and after that the next rows start with
// the same room as the first ones. What the groups beside them need is no room for them either.
void SetsWithoutRoomGoToDiskAndStartAgain() {
  const Schema schema{{{"v", Type::Int64, false, {}}}, {}};
  const Schema frames{{{"partial", Type::Binary(), false}}};
  std::shared_ptr<const BoundPlan> plan = std::make_shared<BoundPlan>(BindGroupBy(BindInput(schema), {}, {Col("v").CountDistinct(), CountRows()}));
  while (plan && !DistinctState::HasDistinct(*plan)) plan = plan->upstream;
  CHECK(plan);
  const auto storage = DistinctStoragePlan(plan);
  const auto operands = DistinctOperands(*plan, *storage);
  constexpr int64_t rows = 120'000;  // So many that partitions begin to add what waits.
  std::vector<Cell> values;
  for (int64_t i = 0; i < rows; ++i) values.push_back(i * 7919);
  const auto input = FixtureBatch(schema, {values});
  constexpr uint64_t limit = 32 << 20, kept = 1 << 20;
  auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), limit);
  BudgetResource resource(budget);
  DistinctState state(&resource, budget, *plan, operands, 2);
  KernelScratch scratch(&resource);
  const auto fills = [&](bool full) {
    CHECK(!state.Full());
    state.IngestBatch(0, scratch, Columns(input), 0, rows, {});
    CHECK(state.Full() == full && state.WorkToFinish().tuples == rows);
    size_t written = 0;
    while (const auto frame = state.PopSpillKeyFrame(0, frames, 4096, 1 << 20)) written += frame->num_rows();
    CHECK(written == rows);
    state.ResetAfterSpill();
  };
  state.KeepFree(limit);  // There is no room for anything.
  fills(true);
  fills(true);
  state.KeepFree(kept);
  fills(false);
  const auto most = limit - kept - budget->state()->Used();
  CHECK(state.KeepRoomForNextBatches(most) && state.KeepRoomForNextBatches(most));  // Not twice at the same time.
  fills(true);
  fills(false);  // They went to disk as well.
  CHECK(!state.KeepRoomForNextBatches(limit) && state.Full());
}

// A set from disk that takes more than a part of the memory is divided and written again. With a limit of 64 KiB, a first table
// of 16 KiB went on with that until each file had one number.
void AFewNumbersTakeLittle() {
  auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 1 << 20);
  BudgetResource resource(budget);
  DistinctTable table(&resource, std::array{Type::Int64}, 0);
  const auto before = budget->state()->Used();
  table.InsertBatch(std::array<int64_t, 3>{5, 0, 5}, std::array<uint8_t, 3>{1, 1, 1}, std::array<uint32_t, 3>{});
  CHECK(table.size() == 2 && budget->state()->Used() - before <= 2048);
}

// The pairs say how many groups there are. Keys are often all numbers up to some limit, or far apart by the same step.
void PairsTellTheNumberOfGroups() {
  const Schema schema{{{"k", Type::Int64, true}, {"v", Type::Int64, false}}, {}};
  std::shared_ptr<const BoundPlan> plan = std::make_shared<BoundPlan>(BindGroupBy(BindInput(schema), {Col("k")}, {Col("v").CountDistinct(), CountRows()}));
  while (plan && !DistinctState::HasDistinct(*plan)) plan = plan->upstream;
  CHECK(plan);
  const auto storage = DistinctStoragePlan(plan);
  const auto operands = DistinctOperands(*plan, *storage);
  const auto count = [&](int64_t rows, const std::function<Cell(int64_t)>& key) {
    std::vector<Cell> keys, values;
    for (int64_t i = 0; i < rows; ++i) keys.push_back(key(i)), values.push_back(i);
    const auto input = FixtureBatch(schema, {keys, values});
    auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 1 << 30);
    BudgetResource resource(budget);
    DistinctState state(&resource, budget, *plan, operands, 2);
    KernelScratch scratch(&resource);
    CHECK(state.KnowsGroups());
    // The other context keeps its few rows for itself.
    state.IngestBatch(0, scratch, Columns(input), 0, rows - 100, {});
    state.IngestBatch(1, scratch, Columns(input), rows - 100, 100, {});
    const auto exact = state.GroupCount(false, [] { return false; });
    CHECK(state.GroupCount(true, [] { return false; }) >= std::min<uint64_t>(exact, rows) * 9 / 10);
    return static_cast<double>(exact);
  };
  constexpr int64_t rows = 100'000;
  for (const int64_t step : {1, 7, 4096, 1'000'003})
    for (const int64_t groups : {1, 20, 3'000, 30'000, 100'000}) {
      const auto found = count(rows, [&](int64_t i) { return Cell{i % groups * step}; });
      if (std::abs(found - static_cast<double>(groups)) > 2 + 0.08 * static_cast<double>(groups))
        throw std::runtime_error(std::to_string(groups) + " groups, " + std::to_string(step) + " apart: " + std::to_string(found));
    }
  CHECK(count(rows, [](int64_t) { return Cell{}; }) < 3);  // No key at all.
}

int main() {
  PairsTellTheNumberOfGroups();
  AFewNumbersTakeLittle();
  PackedRowsCountAsAllThatWereRead();
  SetsWithoutRoomGoToDiskAndStartAgain();
  LateNullKeys();
  PartitionsFitTheCache();
  TextsThatComeAgainStay();
  ShortTextsCountOnce();
  AQueryLeavesOutShortTexts();
  CountsRememberEntries(40, 0, 5 << 20);
  CountsRememberEntries(4, 4 * 200'000, 5 << 20);
  LocalFlushChecksRowTextLimit();
  PartitionLeftHalfFilledIsNotUsedAgain();
  for (auto type : {Type::Binary(), Type::LargeBinary()}) {
    SpillAcrossContexts(type, 3, 1024, {3, 2});
    SpillAcrossContexts(type, 8, 1, {1, 1, 1, 1, 1});
    // A byte remains after the first context. Retry the next key in a fresh frame.
    SpillAcrossContexts(type, 8, 2 * type.offset_width() + 21, {2, 1, 2});
    // Three pairs of small integers fit exactly.
    SpillAcrossContexts(type, 8, 3 * type.offset_width() + 30, {3, 2});
  }
}
