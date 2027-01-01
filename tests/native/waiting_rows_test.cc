// SPDX-License-Identifier: MIT
// Rows with texts that wait until the input ends, and the memory that a partition gives back.
#include "array_fixture.h"
#include "check.h"
#include "grouping.h"
#include "kernels.h"
#include "plans.h"
#include "query.h"
#include "utf8.h"
#include "quixote/query.h"
#include "radix_group.h"
#include "run_test.h"
#include <algorithm>
#include <bit>
#include <functional>
#include <iostream>
#include <map>
#include <string>

using namespace quixote;
using namespace quixote::detail;
namespace {
constexpr size_t kPartitions = 4, kChunkRows = 16, kBatchRows = 1024, kBatches = 32, kRows = kBatches * kBatchRows;
const Schema kSchema{{{"k", Type::Utf8, true, {}}, {"n", Type::Int64, false, {}}}, {}};

struct Outcome {
  double waiting;  // The share of the rows that wait when the input has ended. One of the four partitions is the sample.
  uint64_t used;   // What the partitions take when only the groups are left that the limit keeps.
};

// Groups rows with the texts that `text` gives by a text and a number, and keeps the ten groups with the most rows.
Outcome Group(const std::function<std::string(size_t row)>& text, size_t expected_rows, size_t memory = 64 << 20,
              const std::function<int64_t(size_t row)>& number = [](size_t) { return 0; }) {
  constexpr GroupTopK kMost{.column = 2, .rows = 10, .descending = true, .nulls_first = false};
  const auto plan = BindGroupBy(BindInput(kSchema), {Col("k"), Col("n")}, {CountRows()});
  auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), memory);
  const auto source = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 64 << 20);
  BudgetResource resource(budget);
  KernelScratch scratch(&resource);
  RadixGroupState radix(&resource, &resource, budget, plan, 1, kPartitions, kChunkRows, 64 << 10);
  radix.Defer(expected_rows);
  std::map<std::pair<std::string, int64_t>, uint64_t> expected;
  for (size_t first = 0; first < kRows; first += kBatchRows) {
    std::vector<Cell> numbers;
    std::vector<std::string> texts;
    for (size_t row = first; row < first + kBatchRows; ++row) {
      numbers.push_back(row % 1000 ? number(row) : row / 1000 % 7);
      texts.push_back(row % 1000 ? text(row) : "frequent");
      ++expected[{texts.back(), *numbers.back()}];
    }
    const auto fixed = FixtureBatch(Schema{{{"n", Type::Int64, false, {}}}, {}}, {numbers});
    const std::array columns{MakeStrings(source, kBatchRows, 4, [&](size_t i) -> StringValue { return texts[i]; }), Columns(fixed)[0]};
    CHECK(radix.ScatterBatch(0, scratch, columns, 0, kBatchRows, {}, 4 * kBatchRows).empty());
  }
  Outcome outcome{.waiting = double(radix.PendingRows()) / kRows, .used = 0};
  radix.FinishWorkerFlush(0);
  std::vector<uint64_t> kept, best;
  for (size_t p = 0; p < kPartitions; ++p) {
    while (!radix.DrainPartitionFinal(p, 1000)) {}
    while (!radix.targets()[p].state->KeepTopK(kMost)) {}
    auto& state = *radix.targets()[p].state;
    state.ShrinkToFit();
    for (size_t id = 0; id < state.size(); ++id) {
      kept.push_back(state.accumulators()[id].count);
      CHECK(expected.at({std::string(state.KeyText(0, state.Key(id)[0])), state.Key(id)[1]}) == kept.back());
    }
  }
  outcome.used = budget->state()->Used();
  for (const auto& [key, count] : expected) best.push_back(count);
  for (auto* counts : {&kept, &best}) std::ranges::sort(*counts, std::greater{}), counts->resize(kMost.rows);
  CHECK(kept == best);
  return outcome;
}

std::string Padded(size_t number, size_t bytes) {
  auto text = std::to_string(number);
  text.resize(std::max(text.size(), bytes), 'x');
  return text;
}

// The texts of the groups that the limit drops go with them: here 7 MB.
void APartitionGivesItsTextsBack() {
  const auto outcome = Group([](size_t row) { return Padded(row, 200); }, kRows);
  CHECK(outcome.waiting > 0.6 && outcome.used < 1 << 20);
}

// Each group has two rows. A short text takes less memory twice than its group, a long one more. The whole input counts for
// that here, because four times as many rows are expected.
void LongTextsDoNotWaitTwice() {
  const auto twice = [](size_t bytes) { return Group([&](size_t row) { return Padded(row % (kRows / 2), bytes); }, 4 * kRows).waiting; };
  CHECK(twice(1) > 0.6 && twice(200) < 0.1);
}

// In the first quarter each row has a short text of its own, so the rows go on waiting. Then come long ones that repeat. The
// sample decides again when they have taken half of the memory. All of them would need twice as much as there is.
void RowsThatGetLongerStopWaiting() {
  const auto text = [](size_t row) { return row < kRows / 3 ? Padded(row, 1) : Padded(row % 1000, 400); };
  CHECK(Group(text, kRows).waiting > 0.4);
  CHECK(Group(text, kRows, 6 << 20).waiting < 0.4);
}

// Each row starts a group, but all share one long text. The sample must notice that after a few rows: as many as show how
// short ones go on would take 16 MB.
void ManyGroupsShareALongText() {
  const std::string shared(4000, 's');
  CHECK(Group([&](size_t) { return shared; }, 4 * kRows, 6 << 20, [](size_t row) { return int64_t(row); }).waiting < 0.1);
}

// With texts, the sample compares its rows only with the groups that they have added, and not with those that a context had
// before. Its first look counts even if the first quarter of the input has passed by then. Numbers wait in both cases.
void TheSampleLooksAtWhatItsRowsAdd() {
  constexpr size_t kGroups = 8192, kAtOnce = 4096;
  const auto waits = [&](bool groups_before, bool new_groups, size_t expected_rows, bool text = true) {
    const auto plan = BindGroupBy(BindInput(kSchema), text ? std::vector<Expr>{Col("k"), Col("n")} : std::vector<Expr>{Col("n")}, {CountRows()});
    auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 64 << 20);
    BudgetResource resource(budget);
    KernelScratch scratch(&resource);
    const auto batch = [&](size_t first) {
      std::vector<Cell> numbers;
      for (size_t row = first; row < first + kAtOnce; ++row) numbers.push_back(int64_t(row));
      const auto fixed = FixtureBatch(Schema{{{"n", Type::Int64, false, {}}}, {}}, {numbers});
      return std::array{MakeStrings(budget, kAtOnce, 4, [&](size_t i) -> StringValue { return std::string_view(numbers[i] && *numbers[i] % 2 ? "odd" : "even"); }), Columns(fixed)[0]};
    };
    RadixGroupState radix(&resource, &resource, budget, plan, 1, kPartitions, kChunkRows, 64 << 10);
    radix.Defer(expected_rows);
    GroupContext own;
    if (groups_before) {
      own.Init(&resource, plan);
      for (size_t first = 0; first < kGroups; first += kAtOnce) AccumulateGroups(scratch, plan, batch(first), 0, kAtOnce, {}, *own.state);
      CHECK(radix.FlushLocalGroupState(0, own) && radix.PartialBytes());
    }
    CHECK(radix.ScatterBatch(0, scratch, batch(new_groups ? kGroups : 0), 0, kAtOnce, {}, 4 * kGroups).empty());
    return radix.Deferring();
  };
  CHECK(waits(false, true, 100 * kAtOnce) && waits(true, true, 100 * kAtOnce));
  CHECK(!waits(true, false, 100 * kAtOnce) && !waits(true, false, 2 * kAtOnce));
  CHECK(waits(true, false, 100 * kAtOnce, false) && waits(true, false, 2 * kAtOnce, false));
}

// The groups that stay must not lose anything when their texts move: texts and wide numbers, NULL, and what an aggregate needs
// until the end, some of which lies outside of the group.
void MovedTextsStayTheSame() {
  const Schema schema{{{"k", Type::Utf8, true, {}}, {"d", Type::Decimal128(30, 2), true, {}}, {"n", Type::Int64, true, {}}, {"x", Type::Float64, true, {}}}, {}};
  const auto plan = BindGroupBy(BindInput(schema), {Col("k"), Col("d")},
      {CountRows(), Col("n").Sum(), Col("n").Avg(), Col("k").Min(), Col("k").Max(), Col("d").Sum(), Col("d").Avg(), Col("x").Min(), Col("x").Sum()});
  auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 64 << 20);
  BudgetResource resource(budget);
  KernelScratch scratch(&resource);
  RadixGroupState radix(&resource, &resource, budget, plan, 1, kPartitions, kChunkRows, 64 << 10);
  std::vector<Cell> d, n, x;
  std::vector<std::optional<std::string>> k;
  for (size_t row = 0; row < kBatchRows; ++row) {
    const int64_t group = row % 200;
    k.push_back(group % 9 ? std::optional(Padded(group, 30)) : std::nullopt);
    d.push_back(group % 7 ? Cell(group * 1'000'000'007) : Cell());
    n.push_back(row % 5 ? Cell(int64_t(row)) : Cell());
    x.push_back(row % 3 ? Cell(std::bit_cast<int64_t>(double(row) / 4)) : Cell());
  }
  const auto fixed = FixtureBatch(Schema{{schema.fields[1], schema.fields[2], schema.fields[3]}, {}}, {d, n, x});
  const std::array columns{MakeStrings(budget, kBatchRows, 4, [&](size_t i) -> StringValue { if (!k[i]) return {}; return *k[i]; }),
                           Columns(fixed)[0], Columns(fixed)[1], Columns(fixed)[2]};
  CHECK(radix.ScatterBatch(0, scratch, columns, 0, kBatchRows, {}, 4 * kBatchRows).empty());
  radix.FinishWorkerFlush(0);
  size_t moved = 0;
  for (size_t p = 0; p < kPartitions; ++p) {
    while (!radix.DrainPartitionFinal(p)) {}
    auto& target = radix.targets()[p];
    while (!target.state->KeepTopK({.column = 2, .rows = 5, .descending = true, .nulls_first = false})) {}
    const auto rows = [&] { return plans::ShowRows(Table::FromBatches(plan.schema, {ReduceGroups(budget, &resource, plan, *target.state, 0, target.state->size())})); };
    const auto before = rows();
    const auto texts = target.state->strings.size();
    target.state->ShrinkToFit();
    CHECK(rows() == before);
    moved += target.state->strings.size() < texts;
  }
  CHECK(moved == kPartitions);
}

// Three texts for each group, all of them new. With ties a limit keeps all groups with the most rows.
void TextsMoveOnlyIfThatHelps() {
  const Schema schema{{{"a", Type::Utf8, false, {}}, {"b", Type::Utf8, false, {}}, {"c", Type::Utf8, false, {}}}, {}};
  const auto plan = BindGroupBy(BindInput(schema), {Col("a"), Col("b"), Col("c")}, {CountRows()});
  constexpr size_t kGroups = 1000;
  // `frequent` groups have two rows, so these are left. A partition may move one group less than it has if `too_many`.
  const auto check = [&](size_t frequent, bool too_many, bool memory, bool moves) {
    auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 64 << 20);
    BudgetResource resource(budget);
    KernelScratch scratch(&resource);
    RadixGroupState radix(&resource, &resource, budget, plan, 1, kPartitions, kChunkRows, 64 << 10);
    std::vector<std::string> names[3];
    for (size_t c = 0; c < 3; ++c)
      for (size_t row = 0; row < kGroups + frequent; ++row) names[c].push_back(Padded(3 * (row % kGroups) + c, 40));
    const auto column = [&](size_t c) { return MakeStrings(budget, names[c].size(), 4, [&, c](size_t row) -> StringValue { return names[c][row]; }); };
    const std::array columns{column(0), column(1), column(2)};
    CHECK(radix.ScatterBatch(0, scratch, columns, 0, kGroups + frequent, {}, 4 * kGroups).empty());
    radix.FinishWorkerFlush(0);
    size_t left = 0;
    for (size_t p = 0; p < kPartitions; ++p) {
      while (!radix.DrainPartitionFinal(p)) {}
      auto& state = *radix.targets()[p].state;
      const auto groups = state.size();
      while (!state.KeepTopK({.column = 3, .rows = 10, .descending = true, .nulls_first = false, .keep_ties = true})) {}
      left += state.size();
      CHECK(state.strings.size() == 3 * groups);
      const auto rows = [&] { return plans::ShowRows(Table::FromBatches(plan.schema, {ReduceGroups(budget, &resource, plan, state, 0, state.size())})); };
      const auto before = rows();
      const auto* place = state.KeyText(0, state.Key(0)[0]).data();
      std::pmr::vector<std::byte> others(&resource);
      if (!memory) others.resize(budget->state()->Available());
      state.ShrinkToFit(state.size() - too_many);
      std::pmr::vector<std::byte>(&resource).swap(others);
      CHECK((state.KeyText(0, state.Key(0)[0]).data() != place) == moves);
      CHECK(state.strings.size() == 3 * (moves ? state.size() : groups));
      CHECK(rows() == before);
    }
    CHECK(left == frequent);
  };
  check(100, false, true, true);
  check(100, true, true, false);       // It would take too long.
  check(100, false, false, false);     // There is no memory for a copy.
  check(kGroups, false, true, false);  // No group was dropped.
}
}  // namespace

int main() try {
  RUN(APartitionGivesItsTextsBack());
  RUN(LongTextsDoNotWaitTwice());
  RUN(RowsThatGetLongerStopWaiting());
  RUN(ManyGroupsShareALongText());
  RUN(TheSampleLooksAtWhatItsRowsAdd());
  RUN(MovedTextsStayTheSame());
  RUN(TextsMoveOnlyIfThatHelps());
} catch (const std::exception& e) {
  std::cerr << e.what() << '\n';
  return 1;
}
