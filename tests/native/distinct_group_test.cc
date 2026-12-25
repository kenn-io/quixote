// SPDX-License-Identifier: MIT
#include "array_fixture.h"
#include "distinct_group.h"
#include "quixote/query.h"
#include <array>
#include <memory_resource>
#include <set>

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

// Without groups, there are as many partitions as the rows that are likely to come can fill. The estimate counts only
// the share that passed the filter so far.
void PartitionsFollowTheRows() {
  const Schema schema{{{"k", Type::Int64, false}, {"v", Type::Int64, false}}, {}};
  constexpr int64_t rows = 10'000;
  std::vector<Cell> keys, values;
  std::vector<uint32_t> tenth;
  for (int64_t i = 0; i < rows; ++i) {
    keys.push_back(i % 3);
    values.push_back(i * 7);
  }
  for (uint32_t i = 0; i < rows; i += 10) tenth.push_back(i);
  const auto batch = FixtureBatch(schema, {keys, values});
  std::vector<Batch> filtered_batches;
  for (int64_t b = 1; b < 10; ++b) {
    for (int64_t i = 0; i < rows; ++i) values[i] = b * 100'000 + i;
    filtered_batches.push_back(FixtureBatch(schema, {keys, values}));
  }
  const auto partitions = [&](bool groups, uint64_t input_rows, bool filtered, size_t contexts = 2, uint64_t limit = 1 << 30) {
    std::shared_ptr<const BoundPlan> plan = std::make_shared<BoundPlan>(
        BindGroupBy(BindInput(schema), groups ? std::vector<Expr>{Col("k")} : std::vector<Expr>{}, {Col("v").CountDistinct(), CountRows()}));
    while (plan && !DistinctState::HasDistinct(*plan)) plan = plan->upstream;
    CHECK(plan);
    const auto storage = DistinctStoragePlan(plan);
    const auto operands = DistinctOperands(*plan, *storage);
    auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), limit);
    BudgetResource resource(budget);
    DistinctState state(&resource, budget, *plan, operands, contexts, input_rows);
    KernelScratch scratch(&resource);
    // One context gets all rows. If a tenth of each batch passes, it has enough values for partitions after nine.
    if (filtered) {
      for (const auto& part : filtered_batches) state.IngestBatch(0, scratch, Columns(part), 0, rows, tenth);
    } else {
      state.IngestBatch(0, scratch, Columns(batch), 0, rows, {});
    }
    for (size_t worker = 0; worker < contexts; ++worker)
      while (!state.FinishWorkerFlush(worker)) {}
    state.PrepareFinalTasks();
    return state.TotalFinalTasks();
  };
  CHECK(partitions(false, 100'000'000, false) == 256 && partitions(false, UINT64_MAX, false) == 256);
  CHECK(partitions(false, 64 * 16384, false) == 64);
  CHECK(partitions(false, 0, false) == 16);  // As many as the contexts need.
  CHECK(partitions(false, 0, false, 20) == 128);
  CHECK(partitions(false, 320 * 16384, true) == 32);
  CHECK(partitions(true, 100'000'000, false) == 16);
  // With a small limit, additional ones have to be small beside it.
  CHECK(partitions(false, 100'000'000, false, 2, 60 << 20) == 32 && partitions(false, 100'000'000, false, 2, 20 << 20) == 16);
}
}

int main() {
  LateNullKeys();
  PartitionsFollowTheRows();
  PartitionLeftHalfFilledIsNotUsedAgain();
  for (auto type : {Type::Binary(), Type::LargeBinary()}) {
    SpillAcrossContexts(type, 3, 1024, {3, 2});
    SpillAcrossContexts(type, 8, 1, {1, 1, 1, 1, 1});
    // A byte remains after the first context. Retry the next key in a fresh frame.
    SpillAcrossContexts(type, 8, 2 * type.offset_width() + 21, {2, 2, 1});
    // Two small integer pairs and one null-key pair fit exactly.
    SpillAcrossContexts(type, 8, 3 * type.offset_width() + 26, {3, 2});
  }
}
