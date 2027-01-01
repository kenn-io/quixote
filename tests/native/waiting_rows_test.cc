// SPDX-License-Identifier: MIT
// Rows with texts that wait until the input ends, and the memory that a partition gives back.
#include "array_fixture.h"
#include "check.h"
#include "chosen_order.h"
#include "grouping.h"
#include "kernels.h"
#include "plans.h"
#include "query.h"
#include "utf8.h"
#include "quixote/query.h"
#include "quixote/sql.h"
#include "radix_group.h"
#include "run_test.h"
#include "runtime_factory.h"
#include "test_platform.h"
#include <algorithm>
#include <bit>
#include <filesystem>
#include <functional>
#include <iostream>
#include <map>
#include <memory_resource>
#include <numeric>
#include <optional>
#include <string>
#include <tuple>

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
              const std::function<int64_t(size_t row)>& number = [](size_t) { return 0; }, uint64_t cheap_bytes = 0, bool groups_stay = false) {
  constexpr GroupTopK kMost{.column = 2, .rows = 10, .descending = true, .nulls_first = false};
  const auto plan = BindGroupBy(BindInput(kSchema), {Col("k"), Col("n")}, {CountRows()});
  auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), memory);
  const auto source = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 64 << 20);
  BudgetResource resource(budget);
  KernelScratch scratch(&resource);
  RadixGroupState radix(&resource, &resource, budget, plan, 1, kPartitions, kChunkRows, 64 << 10);
  radix.Defer(expected_rows, cheap_bytes, groups_stay);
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

// In the first eighth of the input few keys come twice, so the rows take less memory than the groups. In the end each comes three
// or six times. If all groups stay, the rows must see that ahead. If a limit drops them, only the first quarter counts.
void KeysThatComeOftenStopWaiting() {
  const auto waiting = [](size_t keys, bool groups_stay) {
    const auto random = [](uint64_t row) { return (row * 0x9E3779B97F4A7C15 ^ row << 20) >> 24; };
    return Group([&](size_t row) { return Padded(random(row) % keys, 1); }, kRows, 64 << 20, [](size_t) { return 0; }, 64 << 10, groups_stay).waiting;
  };
  CHECK(waiting(kRows / 3, true) > 0.6 && waiting(kRows / 6, true) < 0.05);
  CHECK(waiting(kRows / 6, false) > 0.3);
  // Far more rows are to come, but these keys are too frequent already.
  CHECK(Group([](size_t row) { return Padded(row % 2000, 1); }, 16 * kRows, 64 << 20, [](size_t) { return 0; }, 64 << 10, true).waiting < 0.1);
}

// Few bytes wait however often a key comes, if they have no text. Here each key comes in 20 places. Neighbors with the same key
// become one row, so if a key comes in two rows each time, half of the bytes wait.
void FewBytesWithoutTextsWait() {
  const Schema numbers{{{"n", Type::Int64, false, {}}}, {}};
  const auto plan = BindGroupBy(BindInput(numbers), {Col("n")}, {CountRows()});
  const auto waits = [&](uint64_t cheap_bytes, bool groups_stay, size_t neighbors) {
    auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 64 << 20);
    BudgetResource resource(budget);
    KernelScratch scratch(&resource);
    RadixGroupState radix(&resource, &resource, budget, plan, 1, kPartitions, kChunkRows, 64 << 10);
    radix.Defer(kRows, cheap_bytes, groups_stay);
    for (size_t first = 0; first < kRows; first += kBatchRows) {
      std::vector<Cell> batch;
      for (size_t row = first; row < first + kBatchRows; ++row) batch.push_back(int64_t(row / neighbors * 7919 % (kRows / neighbors / 20)));
      const auto input = FixtureBatch(numbers, {batch});
      CHECK(radix.ScatterBatch(0, scratch, Columns(input), 0, kBatchRows, {}, 4 * kBatchRows).empty());
    }
    return radix.Deferring();
  };
  const size_t bytes = kRows * RadixGroupLayout::Build(plan).row_stride;
  for (const bool groups_stay : {false, true}) {
    CHECK(waits(bytes, groups_stay, 1) && !waits(bytes / 2, groups_stay, 1));
    CHECK(waits(bytes / 2, groups_stay, 2) && !waits(bytes / 4, groups_stay, 2));
  }
  // The same with a text.
  CHECK(Group([](size_t row) { return Padded(row % (kRows / 20), 100); }, kRows, 64 << 20, [](size_t) { return 0; }, 64 << 20, true).waiting < 0.2);
}

// Each row starts a group, but all share one long text. The sample must notice that after a few rows: as many as show how
// short ones go on would take 16 MB.
void ManyGroupsShareALongText() {
  const std::string shared(4000, 's');
  CHECK(Group([&](size_t) { return shared; }, 4 * kRows, 6 << 20, [](size_t row) { return int64_t(row); }).waiting < 0.1);
}

// The context that groups the sample has lost its processor, here because it may not group anything. Then the other partitions
// look at their own rows, of which they group up to 4,096 for that. Each row starts a group. If all share one long text, the groups need far less memory than the rows, and
// if each has a short one of its own, they need more.
void ALateSampleKeepsNoSharedTexts() {
  const auto plan = BindGroupBy(BindInput(kSchema), {Col("k"), Col("n")}, {CountRows()});
  auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 256 << 20);
  BudgetResource resource(budget);
  KernelScratch scratch(&resource);
  const std::string shared(300, 's');
  constexpr size_t kMany = 4 * kRows;
  for (const bool share : {true, false}) {
    const auto feed = [&](RadixGroupState& radix, size_t worker, const std::vector<int64_t>& rows, size_t drain_rows) {
      std::vector<std::string> texts;
      for (const auto row : rows) texts.push_back(share ? shared : Padded(row, 1));
      const auto numbers = FixtureBatch(Schema{{{"n", Type::Int64, false, {}}}, {}}, {std::vector<Cell>(rows.begin(), rows.end())});
      const std::array columns{MakeStrings(budget, rows.size(), 4, [&](size_t i) -> StringValue { return texts[i]; }), Columns(numbers)[0]};
      CHECK(radix.ScatterBatch(worker, scratch, columns, 0, rows.size(), {}, drain_rows).empty());
    };
    std::vector<int64_t> all(kMany);
    std::iota(all.begin(), all.end(), 0);
    RadixGroupState usual(&resource, &resource, budget, plan, 2, kPartitions, kChunkRows, 64 << 10);
    feed(usual, 0, all, SIZE_MAX);
    usual.FinishWorkerFlush(0), usual.FinishWorkerFlush(1);
    while (!usual.DrainPartitionFinal(0)) {}
    std::vector<bool> sampled(kMany);
    for (size_t id = 0; id < usual.targets()[0].state->size(); ++id) sampled[usual.targets()[0].state->Key(id)[1]] = true;

    RadixGroupState radix(&resource, &resource, budget, plan, 2, kPartitions, kChunkRows, 64 << 10);
    radix.Defer(kMany);
    for (size_t first = 0; first < kMany; first += kBatchRows) {
      std::vector<int64_t> late, others;
      for (size_t row = first; row < first + kBatchRows; ++row) (sampled[row] ? late : others).push_back(int64_t(row));
      feed(radix, 0, late, 0);
      feed(radix, 1, others, 4 * others.size());
    }
    const auto waiting = double(radix.PendingRows()) / kMany;
    CHECK(share ? waiting < 0.4 : waiting > 0.5);
  }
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

// Rows with texts wait in blocks that have several chunks. These differ in size: many texts are empty or NULL, others short, and
// one of 100 is longer than a block.
void BlocksHaveTextsOfAnyLength() {
  const Schema schema{{{"a", Type::Utf8, true, {}}, {"n", Type::Int64, false, {}}, {"b", Type::Utf8, true, {}}}, {}};
  const auto plan = BindGroupBy(BindInput(schema), {Col("a"), Col("n"), Col("b")}, {CountRows()});
  auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 64 << 20);
  BudgetResource resource(budget);
  KernelScratch scratch(&resource);
  RadixGroupState radix(&resource, &resource, budget, plan, 1, kPartitions, kChunkRows, 64 << 10);
  radix.Defer(4 * kBatchRows);
  using Text = std::optional<std::string>;
  std::map<std::tuple<Text, int64_t, Text>, uint64_t> expected, found;
  const auto text = [](size_t row, size_t salt) -> Text {
    switch ((row * 31 + salt) % 100 / 20) {
      case 0: return std::nullopt;
      case 1: return "";
      case 2: return Padded(row % 50, 8);
      case 3: return Padded(row, 200);
      default: return Padded(row, row * 31 % 100 == 99 ? 70'000 : 1500);
    }
  };
  for (size_t first = 0; first < 4 * kBatchRows; first += kBatchRows) {
    std::vector<Text> a, b;
    std::vector<Cell> n;
    for (size_t row = first; row < first + kBatchRows; ++row) {
      a.push_back(text(row, 0)), b.push_back(text(row, 50)), n.push_back(int64_t(row / 2));
      ++expected[{a.back(), *n.back(), b.back()}];
    }
    const auto column = [&](const std::vector<Text>& texts) {
      return MakeStrings(budget, kBatchRows, 4, [&](size_t i) -> StringValue { if (!texts[i]) return {}; return *texts[i]; });
    };
    const auto fixed = FixtureBatch(Schema{{schema.fields[1]}, {}}, {n});
    const std::array columns{column(a), Columns(fixed)[0], column(b)};
    CHECK(radix.ScatterBatch(0, scratch, columns, 0, kBatchRows, {}, 4 * kBatchRows).empty());
  }
  CHECK(radix.Deferring());
  radix.FinishWorkerFlush(0);
  for (size_t p = 0; p < kPartitions; ++p) {
    while (!radix.DrainPartitionFinal(p, 1000)) {}
    const auto& state = *radix.targets()[p].state;
    for (size_t id = 0; id < state.size(); ++id) {
      const auto key = [&](size_t c) { return state.Valid(id)[c] ? Text(state.KeyText(c, state.Key(id)[c])) : std::nullopt; };
      found[{key(0), state.Key(id)[1], key(2)}] += state.accumulators()[id].count;
    }
  }
  CHECK(found == expected);
  CHECK(radix.queued_bytes() == 0);
}

// The runtime keeps blocks of 64 KiB for the next query, and smaller pieces go back to the system.
void RowsWithTextsWaitInLargeBlocks() {
  struct Counting : std::pmr::memory_resource {
    explicit Counting(std::pmr::memory_resource* next) : next(next) {}
    void* do_allocate(size_t bytes, size_t alignment) override { return small += bytes < (64 << 10), next->allocate(bytes, alignment); }
    void do_deallocate(void* data, size_t bytes, size_t alignment) override { next->deallocate(data, bytes, alignment); }
    bool do_is_equal(const memory_resource& other) const noexcept override { return this == &other; }
    std::pmr::memory_resource* next;
    size_t small = 0;
  };
  const auto plan = BindGroupBy(BindInput(kSchema), {Col("k"), Col("n")}, {CountRows()});
  auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 256 << 20);
  BudgetResource resource(budget);
  Counting tables(&resource);
  KernelScratch scratch(&resource);
  RadixGroupState radix(&tables, &resource, budget, plan, 1, kPartitions, kChunkRows, 64 << 10);
  radix.Defer(kRows);
  size_t before = 0;
  for (size_t first = 0; first < kRows; first += kBatchRows) {
    std::vector<Cell> numbers;
    for (size_t row = first; row < first + kBatchRows; ++row) numbers.push_back(int64_t(row));
    const auto fixed = FixtureBatch(Schema{{{"n", Type::Int64, false, {}}}, {}}, {numbers});
    const std::array columns{MakeStrings(budget, kBatchRows, 4, [&](size_t) -> StringValue { return "a short text"; }), Columns(fixed)[0]};
    // Nothing is grouped, also not the sample.
    CHECK(radix.ScatterBatch(0, scratch, columns, 0, kBatchRows, {}, 0).empty());
    if (!first) before = tables.small;
  }
  // The others are the chunks of the sample, which waits as it came.
  CHECK(radix.Deferring() && tables.small - before < 3 * kRows / kPartitions / kChunkRows);
}

// A quantile keeps all its values beside the groups. If each row has a key of its own, that takes far more memory than the rows do
// while they wait, and after the input no group goes to disk any more. So these rows do not wait. With these limits there is room
// for the rows that would wait, but not for the groups with their values.
void RowsWithValuesToKeepDoNotWait() {
  constexpr int64_t kKeys = 30'000, kAtOnce = 500;
  const Schema schema{{{"k", Type::Int64, false, {}}, {"x", Type::Int64, false, {}}}, {}};
  std::vector<Batch> batches;
  for (int64_t row = 0; row < kKeys;) {
    std::vector<Cell> keys, values;
    for (const auto end = row + kAtOnce; row < end; ++row) keys.push_back(row * 7919 % 1'000'003 * 1'000'003), values.push_back(row);
    batches.push_back(FixtureBatch(schema, {std::move(keys), std::move(values)}));
  }
  const auto table = Table::FromBatches(schema, std::move(batches));
  auto& hooks = PartitionHooks();
  PartitionedGroupingActivationGroups() = 256;
  hooks.chunk_rows = 16;
  hooks.queue_bytes = 1 << 10;
  const auto directory = MakeTestDirectory("quixote-values-to-keep");
  for (const bool limited : {false, true}) {
    auto [runtime, order] = ChosenOrder::Make({2, 1, 64 << 20, directory, 64 << 20});
    Session session(runtime, limited ? 9 << 20 : 10 << 20);
    session.RegisterTable("t", table);
    auto stream = session.Sql(std::string("SELECT k, median(x) AS a, quantile_cont(x * 2, 0.9) AS b, quantile_cont(x + k, 0.1) AS c, quantile_cont(x + 1, 0.1) AS d, "
                                          "quantile_cont(x - k, 0.1) AS e, count(*) AS n FROM t GROUP BY k") + (limited ? " ORDER BY n DESC LIMIT 5" : "")).Stream({.max_contexts = 2});
    CHECK(order->TakeAll(stream) == (limited ? 5 : kKeys));
  }
  CHECK(std::filesystem::remove(directory));
  hooks.chunk_rows = hooks.queue_bytes = 0;
  PartitionedGroupingActivationGroups() = 0;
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
  RUN(KeysThatComeOftenStopWaiting());
  RUN(FewBytesWithoutTextsWait());
  RUN(ManyGroupsShareALongText());
  RUN(ALateSampleKeepsNoSharedTexts());
  RUN(TheSampleLooksAtWhatItsRowsAdd());
  RUN(BlocksHaveTextsOfAnyLength());
  RUN(RowsWithTextsWaitInLargeBlocks());
  RUN(RowsWithValuesToKeepDoNotWait());
  RUN(MovedTextsStayTheSame());
  RUN(TextsMoveOnlyIfThatHelps());
} catch (const std::exception& e) {
  std::cerr << e.what() << '\n';
  return 1;
}
