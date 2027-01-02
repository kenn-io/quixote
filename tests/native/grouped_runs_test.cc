// SPDX-License-Identifier: MIT
// Groupings of rows whose equal keys stand together: a run is hashed, looked up and handed to a partition once.
#include "array_fixture.h"
#include "check.h"
#include "run_test.h"
#include "grouping.h"
#include "kernels_ext.h"
#include "query.h"
#include "quixote/error.h"
#include "quixote/query.h"
#include "radix_group.h"
#include "utf8.h"
#include <array>
#include <cmath>
#include <functional>
#include <iostream>
#include <limits>
#include <map>
#include <random>
#include <string>

using namespace quixote;
using namespace quixote::detail;
namespace {
struct Memory {
  std::shared_ptr<QueryBudget> budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 256 << 20);
  BudgetResource resource{budget};
};
constexpr size_t kPartitions = 16, kChunkRows = 64;

// Calls `visit` with the groups that each partition has for the input. Returns how many rows were staged for them.
size_t VisitPartitions(const BoundPlan& plan, const Batch& input, Selection selection, const auto& visit) {
  Memory memory;
  KernelScratch scratch(&memory.resource);
  // No row is drained before the count.
  RadixGroupState radix(&memory.resource, &memory.resource, memory.budget, plan, 2, kPartitions, kChunkRows, 64 << 20);
  CHECK(radix.ScatterBatch(0, scratch, Columns(input), 0, input.num_rows(), selection, 0).empty());
  const auto staged = radix.PendingRows();
  for (size_t worker = 0; worker < 2; ++worker) radix.FinishWorkerFlush(worker);
  for (size_t p = 0; p < kPartitions; ++p) while (!radix.DrainPartitionFinal(p)) {}
  for (const auto& target : radix.targets())
    if (target.state && target.state->size()) visit(ReduceGroups(memory.budget, &memory.resource, plan, *target.state, 0, target.state->size()));
  return staged;
}

// These groups by key. For a text stands its length.
struct Partitioned {
  std::map<std::vector<Cell>, std::vector<Cell>> groups;
  size_t staged = 0;
};
Partitioned Partition(const BoundPlan& plan, const Batch& input, Selection selection = {}) {
  Partitioned out;
  const auto keys = plan.keys.size();
  out.staged = VisitPartitions(plan, input, selection, [&](const Batch& batch) {
    for (size_t r = 0; r < batch.num_rows(); ++r) {
      std::vector<Cell> cells;
      for (size_t c = 0; c < plan.schema.fields.size(); ++c) {
        const auto v = ColumnVector(plan.schema.fields[c].type, Columns(batch)[c], 0);
        if (plan.schema.fields[c].type.has_byte_offsets()) cells.push_back(static_cast<int64_t>(ReadString(v, r)->size()));
        else cells.push_back(IsValid(v, r) ? Cell{static_cast<int64_t>(ReadLane(v, r))} : Cell{});
      }
      CHECK(out.groups.emplace(std::vector<Cell>(cells.begin(), cells.begin() + keys),
                               std::vector<Cell>(cells.begin() + keys, cells.end())).second);
    }
  });
  return out;
}
Partitioned Partition(const BoundPlan& plan, const Schema& schema, const std::vector<std::vector<Cell>>& columns, Selection selection = {}) {
  return Partition(plan, FixtureBatch(schema, columns), selection);
}

const Schema kSchema{{{"k", Type::Int64, true}, {"m", Type::Int32, true}, {"v", Type::Int64, true}, {"d", Type::Decimal128(18, 0), true}}};
int64_t Bits(double value) { return std::bit_cast<int64_t>(value); }

// Exercise both ends of a staged row. In particular 32-bit keys can put the
// last value halfway through a word, right before the next row's header.
void RowsOfDifferentWidths() {
  const std::vector<std::vector<Cell>> columns{
      {INT64_MIN, 7, INT64_MIN, 7, {}}, {3, {}, 3, 0, -7}, {0, 11, 0, -2, 4}, {1, 2, 1, 3, 4}};
  for (const auto& keys : std::vector<std::vector<size_t>>{
           {1}, {0}, {0, 1}, {0, 2}, {0, 1, 2}, {0, 2, 3}, {0, 1, 2, 3}}) {
    std::vector<Expr> by;
    for (const auto k : keys) by.push_back(Col(kSchema.fields[k].name));
    const auto plan = BindGroupBy(BindInput(kSchema), by, {CountRows()});
    std::map<std::vector<Cell>, std::vector<Cell>> expected;
    for (size_t r = 0; r < columns[0].size(); ++r) {
      std::vector<Cell> key;
      for (const auto k : keys) key.push_back(columns[k][r]);
      auto& count = expected.try_emplace(key, std::vector<Cell>{0}).first->second[0];
      ++*count;
    }
    CHECK(Partition(plan, kSchema, columns).groups == expected);
  }
}

// Every aggregate that a staged row can carry for a run, against a plain loop over the rows.
void RunsAndNulls() {
  const auto plan = BindGroupBy(BindInput(kSchema), {Col("k"), Col("m")},
      {CountRows(), Col("v").Count(), Col("v").Min(), Col("v").Max(), Col("d").Sum()});
  for (uint32_t seed = 0; seed < 200; ++seed) {
    std::mt19937 random(seed);
    const auto pick = [&](int64_t low, int64_t high) { return std::uniform_int_distribution<int64_t>(low, high)(random); };
    const size_t rows = pick(1, 5000), longest = pick(1, 3) == 1 ? 1500 : pick(1, 12);
    const bool nulls = pick(0, 1);
    std::vector<std::vector<Cell>> columns(4);
    while (columns[0].size() < rows) {
      const Cell k = pick(0, 9) ? Cell{pick(-50, 50)} : Cell{}, m = pick(0, 9) ? Cell{pick(0, 3)} : Cell{};
      // NULLs come one by one or in stretches of their own.
      for (int64_t n = pick(1, longest); n && columns[0].size() < rows; --n) {
        const bool present = !nulls || pick(0, 3);
        columns[0].push_back(k);
        columns[1].push_back(m);
        columns[2].push_back(present ? Cell{pick(INT64_MIN, INT64_MAX)} : Cell{});
        columns[3].push_back(pick(0, 5) ? Cell{pick(-1000, 1000)} : Cell{});
      }
    }
    std::vector<uint32_t> some;
    for (uint32_t i = 0; i < rows; ++i) if (pick(0, 3)) some.push_back(i);
    if (some.empty()) continue;
    const auto selection = pick(0, 1) ? Selection(some) : Selection{};
    std::map<std::vector<Cell>, std::vector<Cell>> expected;
    for (size_t i = 0; i < (selection ? some.size() : rows); ++i) {
      const auto r = selection ? some[i] : i;
      auto& group = expected.try_emplace({columns[0][r], columns[1][r]}, std::vector<Cell>{0, 0, {}, {}, {}}).first->second;
      ++*group[0];
      if (const auto v = columns[2][r]) {
        ++*group[1];
        group[2] = std::min(*v, group[2].value_or(*v));
        group[3] = std::max(*v, group[3].value_or(*v));
      }
      if (const auto d = columns[3][r]) group[4] = group[4].value_or(0) + *d;
    }
    CHECK(Partition(plan, kSchema, columns, selection).groups == expected);
  }
}

// Rows that only count one number have a loop of their own. The numbers come in runs of every length, and again later.
void CountsOfOneNumber() {
  for (uint32_t seed = 0; seed < 300; ++seed) {
    std::mt19937 random(seed);
    const auto pick = [&](int64_t low, int64_t high) { return std::uniform_int_distribution<int64_t>(low, high)(random); };
    const size_t c = pick(0, 1), rows = pick(1, 6000), longest = std::array{1, 4, 700}[pick(0, 2)];
    const int64_t least = c ? INT32_MIN : INT64_MIN, numbers = std::array{3, 200, 100'000}[pick(0, 2)], nulls = pick(0, 1) * 7;
    std::vector<std::vector<Cell>> columns(4);
    while (columns[c].size() < rows) {
      const auto number = pick(0, numbers);
      const Cell key = nulls && !pick(0, nulls) ? Cell{} : Cell{number % 2 ? least + number : number};
      for (int64_t n = pick(1, longest); n && columns[c].size() < rows; --n) for (auto& column : columns) column.push_back(key ? *key : Cell{});
    }
    for (size_t other = 0; other < columns.size(); ++other) if (other != c) std::ranges::fill(columns[other], Cell{1});
    std::vector<uint32_t> some;
    for (uint32_t i = 0; i < rows; ++i) if (pick(0, 3)) some.push_back(i);
    const auto selection = !some.empty() && pick(0, 1) ? Selection(some) : Selection{};
    std::map<std::vector<Cell>, std::vector<Cell>> expected;
    for (size_t i = 0; i < (selection ? some.size() : rows); ++i)
      ++*expected.try_emplace({columns[c][selection ? some[i] : i]}, std::vector<Cell>{0}).first->second[0];
    const auto key = Col(kSchema.fields[c].name);
    CHECK(Partition(BindGroupBy(BindInput(kSchema), {key}, {CountRows()}), kSchema, columns, selection).groups == expected);
    for (auto& [_, count] : expected) count.clear();
    CHECK(Partition(BindGroupBy(BindInput(kSchema), {key}, {}), kSchema, columns, selection).groups == expected);
  }
}

// The same for one text, in every form that a column of texts can have.
void CountsOfOneText() {
  const Schema schema{{{"k", Type::Utf8, true}}};
  const auto counted = BindGroupBy(BindInput(schema), {Col("k")}, {CountRows()}), once = BindGroupBy(BindInput(schema), {Col("k")}, {});
  using Text = std::optional<std::string>;
  for (uint32_t seed = 0; seed < 400; ++seed) {
    std::mt19937 random(seed);
    const auto pick = [&](int64_t low, int64_t high) { return std::uniform_int_distribution<int64_t>(low, high)(random); };
    const bool dictionary = seed % 4 == 3, nulls = pick(0, 1);
    const size_t rows = pick(1, 4000), longest = std::array{1, 4, 700}[pick(0, 2)], skipped = pick(0, 70);
    // Texts of the same length, and an empty one. A dictionary has each of them twice.
    std::vector<std::string> texts{""};
    for (int64_t i = pick(1, 300); i; --i) texts.push_back(i % 50 ? "text " + std::to_string(1000 + i) : std::string(2000 + i, 'x'));
    const size_t different = texts.size();
    if (dictionary) for (size_t i = 0; i < different; ++i) texts.push_back(texts[i]);
    std::vector<std::optional<uint32_t>> numbers;
    while (numbers.size() < skipped + rows) {
      const auto number = nulls && !pick(0, 7) ? std::optional<uint32_t>() : pick(0, 2) ? pick(0, 3) * different % texts.size() : pick(0, texts.size() - 1);
      for (int64_t n = pick(1, longest); n; --n) numbers.push_back(number);
    }
    numbers.resize(skipped + rows);

    Memory memory;
    const auto read = [&](size_t r) { return numbers[r] ? StringValue(texts[*numbers[r]]) : std::nullopt; };
    auto column = MakeStrings(memory.budget, numbers.size(), seed % 4 == 2 ? 8 : 4, read);
    if (dictionary) {
      auto codes = MutableBuffer::Allocate(memory.budget, numbers.size() * sizeof(uint32_t));
      for (size_t r = 0; r < numbers.size(); ++r) {
        const uint32_t code = numbers[r].value_or(0);
        std::memcpy(codes.data() + r * sizeof(code), &code, sizeof(code));
      }
      column = Column(std::move(codes).Freeze(), std::move(column.validity));
      column.children = NestedColumns::MakeDictionary(memory.budget, Type::Utf8, texts.size(),
                                                      MakeStrings(memory.budget, texts.size(), 4, [&](size_t i) { return StringValue(texts[i]); }));
    }
    column.offset = skipped;
    const auto input = MakeUncheckedBatch(memory.budget, schema, rows, {&column, 1});
    std::vector<uint32_t> some;
    for (uint32_t i = 0; i < rows; ++i) if (pick(0, 3)) some.push_back(i);
    const auto selection = !some.empty() && pick(0, 1) ? Selection(some) : Selection{};

    std::map<Text, int64_t> expected, got;
    for (size_t i = 0; i < (selection ? some.size() : rows); ++i) ++expected[Text(read(skipped + (selection ? some[i] : i)))];
    for (const auto* plan : {&counted, &once}) {
      got.clear();
      VisitPartitions(*plan, input, selection, [&](const Batch& batch) {
        for (size_t r = 0; r < batch.num_rows(); ++r) {
          const auto n = plan == &once ? 1 : static_cast<int64_t>(ReadLane(ColumnVector(Type::Int64, Columns(batch)[1]), r));
          CHECK(got.emplace(Text(StringAt(Columns(batch)[0], r)), n).second);
        }
      });
      CHECK(got == expected);
      for (auto& [_, count] : expected) count = 1;
    }
  }
}

// The values of a run can leave 64 bits although the total of the group fits, and the other way round.
void SumsOfARunThatDoNotFit() {
  const int64_t all_bits = -1;  // The greatest value without a sign.
  for (const auto type : {Type::Int64, Type::UInt64}) {
    const Schema schema{{{"k", Type::Int64, true}, {"v", type, true}}};
    const auto plan = BindGroupBy(BindInput(schema), {Col("k")}, {Col("v").Sum()});
    const auto most = type == Type::UInt64 ? all_bits : INT64_MAX;
    // Runs of 64 rows with a few values at their begin. All others are 0.
    const auto fails = [&](const std::vector<int64_t>& first, const std::vector<int64_t>& later) {
      std::vector<std::vector<Cell>> columns(2);
      for (int64_t i = 0; i < 1024; ++i) {
        columns[0].push_back(i / 64 % 8);
        const auto& values = i < 512 ? first : later;
        columns[1].push_back(i % 512 < std::ssize(values) ? values[i % 512] : 0);
      }
      try {
        const auto groups = Partition(plan, schema, columns).groups;
        CHECK(groups.size() == 8 && groups.at({0}) == std::vector<Cell>{most} && groups.at({1}) == std::vector<Cell>{0});
      } catch (const EngineError& error) {
        CHECK(error.code() == ErrorCode::Invalid);
        return true;
      }
      return false;
    };
    CHECK(!fails({most}, {}) && !fails({most - 5, 2}, {3}));
    CHECK(fails({most, 1}, {}) && fails({most, 1}, {1}) && fails({most}, {1}) && fails({1, most}, {}));
    if (type == Type::Int64) CHECK(!fails({most, 1}, {-1}) && !fails({most, 1, -1}, {}) && fails({INT64_MIN, -1}, {}));
  }
}

// A staged row has 4 bytes for a number of 16 bits, also if it comes from a wider column.
void SumsOfNarrowedNumbers() {
  const Schema schema{{{"k", Type::Int64, true}, {"v", Type::Int64, true}}};
  for (const auto type : {Type::Int8, Type::Int16, Type::UInt16, Type::Int32, Type::UInt32}) {
    const auto v = Col("v").Cast(type);
    const auto plan = BindGroupBy(BindInput(schema), {Col("k")}, {v.Sum(), v.Avg(), Col("v").Sum(), CountRows()});
    for (const int64_t run : {1, 8}) {
      std::vector<std::vector<Cell>> columns(2);
      std::map<std::vector<Cell>, std::vector<Cell>> expected;
      for (int64_t i = 0; i < 8192; ++i) {
        const int64_t k = i / run % 512, value = 100 + i % 27;
        columns[0].push_back(k);
        columns[1].push_back(value);
        auto& group = expected.try_emplace({k}, std::vector<Cell>{0, 0, 0, 0}).first->second;
        *group[0] += value;
        *group[2] += value;
        ++*group[3];
      }
      for (auto& [k, group] : expected) group[1] = Bits(static_cast<double>(*group[0]) / static_cast<double>(*group[3]));
      CHECK(Partition(plan, schema, columns).groups == expected);
    }
  }
}

void ARunIsOneStagedRow() {
  const auto arg = Col("v").ArgMax(Col("d"));
  const auto& node = ExprAccess::Get(arg);
  const auto kept = ExprAccess::Store(Op::KeepNumber,
      StructPack({{"condition", Lit(true)}, {"value", Col("v")}, {"key1", Col("d")}}), node.decimal, node.value);
  const auto plan = BindGroupBy(BindInput(kSchema), {Col("k"), Col("m")}, {CountRows(), kept});
  // Eight rows for each key. A run ends with the 1,024 rows that are taken at once, and holds at most 256 rows.
  std::vector<std::vector<Cell>> columns(4);
  for (int64_t i = 0; i < 4096; ++i) for (auto& column : columns) column.push_back(i / 8);
  const auto runs = Partition(plan, kSchema, columns);
  CHECK(runs.groups.size() == 512 && runs.staged == 512);
  CHECK(runs.groups.at({3, 3}) == (std::vector<Cell>{8, 3}));
  for (auto& column : columns) std::ranges::fill(column, 7);
  const auto one = Partition(plan, kSchema, columns);
  CHECK(one.staged == 16 && one.groups.at({7, 7}) == (std::vector<Cell>{4096, 7}));
  // Without runs each row is staged: KeepNumber keeps rows with the same key apart.
  for (int64_t i = 0; i < 4096; ++i) for (auto& column : columns) column[i] = i % 512;
  CHECK(Partition(plan, kSchema, columns).staged == 4096);
  // Numeric MIN/MAX does merge non-contiguous rows with the same key.
  const auto merged = Partition(BindGroupBy(BindInput(kSchema), {Col("k"), Col("m")}, {CountRows(), Col("v").Max()}), kSchema, columns);
  CHECK(merged.groups.size() == 512 && merged.staged < 4096 && merged.groups.at({3, 3}) == (std::vector<Cell>{8, 3}));
}

// Runs do not stop rows with equal keys from joining each other in the partitions, whether NULLs in turn with values cut
// every run into single rows, or a few keys come again and again in short runs.
void RowsOfARunStillJoin() {
  const auto counted = BindGroupBy(BindInput(kSchema), {Col("k")}, {Col("v").Count()});
  std::vector<std::vector<Cell>> columns(4);
  for (int64_t i = 0; i < 4096; ++i) {
    for (auto& column : columns) column.push_back(7);
    if (i % 2) columns[2].back() = {};
  }
  const auto turns = Partition(counted, kSchema, columns);
  CHECK(turns.groups == (std::map<std::vector<Cell>, std::vector<Cell>>{{{7}, {2048}}}));
  CHECK(turns.staged == 16);  // 2,048 rows with a value and as many without, at most 256 in one.
  const auto added = BindGroupBy(BindInput(kSchema), {Col("k")}, {CountRows(), Col("v").Sum()});
  for (int64_t i = 0; i < 4096; ++i) for (auto& column : columns) column[i] = i / 4 % 32;
  const auto again = Partition(added, kSchema, columns);
  CHECK(again.staged == 32 && again.groups.size() == 32 && again.groups.at({5}) == (std::vector<Cell>{128, 640}));
  // A third run of 100 rows no longer fits with the two before it.
  for (int64_t i = 0; i < 4096; ++i) for (auto& column : columns) column[i] = i / 100 % 2;
  CHECK(Partition(added, kSchema, columns).groups == (std::map<std::vector<Cell>, std::vector<Cell>>{{{0}, {2096, 0}}, {{1}, {2000, 2000}}}));
}

// A batch that starts with long runs and goes on without any is searched as rarely as one that has none.
void LongRunsAtTheStartOfEachBatch() {
  const auto plan = BindGroupBy(BindInput(kSchema), {Col("k"), Col("m"), Col("v")}, {CountRows()});
  std::vector<std::vector<Cell>> columns(4);
  for (int64_t i = 0; i < 2048; ++i) for (auto& column : columns) column.push_back(i < 1024 ? 0 : i % 2);
  Memory memory;
  KernelScratch scratch(&memory.resource);
  GroupState groups(&memory.resource, plan, &memory.resource);
  const auto input = FixtureBatch(kSchema, columns);
  size_t looks = 0;
  for (size_t batch = 0; batch < 100; ++batch) {
    auto gauge = groups.scratch.run_gauge;
    looks += gauge.Look();
    AccumulateGroups(scratch, plan, Columns(input), 0, 2048, {}, groups);
  }
  CHECK(looks == 7 && groups.size() == 2);  // At the first batch, and after 1, 2, 4, 8, 16 and 32 without a look.
}

// After a stretch without runs the search for them goes on, only less often.
void RunsAreFoundAgain() {
  const auto plan = BindGroupBy(BindInput(kSchema), {Col("k"), Col("m")}, {Col("v").Max()});
  std::vector<std::vector<Cell>> columns(4);
  for (int64_t i = 0; i < 16'384; ++i) for (auto& column : columns) column.push_back(i < 4096 ? i : i / 8);
  // 4,096 single rows and 1,536 runs of eight. A few thousand rows may pass before the next look.
  CHECK(Partition(plan, kSchema, columns).staged < 8192);
}

// Key 2 crosses two runs and key 5 crosses three. A refusal at the second
// boundary must leave even the first one available to the ordinary merge.
void QuantilesAcrossRuns() {
  const Schema schema{{{"k", Type::Int64, false}, {"v", Type::Int64, true}, {"m", Type::Int32, true}}};
  const auto output = BindGroupBy(BindInput(schema), {Col("k")},
      {Col("v").Median().Alias("middle"), Col("m").QuantileCont(0.25).Alias("lo"), CountRows()});
  const auto& plan = *output.upstream;
  Memory memory;
  KernelScratch scratch(&memory.resource);
  std::array<GroupContext, 3> groups;
  const auto add = [&](size_t i, const std::vector<std::vector<Cell>>& rows) {
    const auto batch = FixtureBatch(schema, rows);
    std::vector<Column> input(Columns(batch).begin(), Columns(batch).end());
    input[0].validity = {};  // The non-null key column has no bitmap.
    groups[i].Init(&memory.resource, plan);
    AccumulateGroups(scratch, plan, input, 0, batch.num_rows(), {}, *groups[i].state);
  };
  add(0, {{5, 5, 6}, {4, 10, {}}, {20, 30, {}}});
  add(1, {{1, 2, 2, 5}, {1, 10, {}, 1}, {1, 2, 3, 12}});
  add(2, {{2, 2, 3, 5}, {20, 30, 99, 7}, {4, 5, {}, 4}});

  std::pmr::vector<GroupSlice> slices(&memory.resource);
  CHECK(!MergeOrderedGroups(groups, 16, 64, slices));
  CHECK(MergeOrderedGroups(groups, 16, 1024, slices));
  std::vector<Batch> batches;
  for (const auto& slice : slices) {
    const auto& state = *groups[slice.source].state;
    const auto batch = ReduceGroups(memory.budget, &memory.resource, plan, state, slice.begin, slice.end - slice.begin);
    batches.push_back(Project(memory.budget, &memory.resource, scratch, output, Columns(batch), 0, batch.num_rows(), {}));
  }
  const auto table = Table::FromBatches(output.schema, std::move(batches));
  CHECK(Values(table) == (std::vector<Cell>{1, 2, 3, 5, 6}));
  CHECK(Values(table, 1) == (std::vector<Cell>{Bits(1), Bits(20), Bits(99), Bits(5.5), {}}));
  CHECK(Values(table, 2) == (std::vector<Cell>{Bits(1), Bits(2.75), {}, Bits(10), {}}));
  CHECK(Values(table, 3) == (std::vector<Cell>{1, 4, 1, 4, 1}));
}

// Of rows with equal ranks in one run the first stays, for the least and for the greatest.
void EqualRanksKeepTheFirstOfARun() {
  // What the binding of a query stores for arg_min and arg_max of numbers.
  const auto kept = [](const Expr& arg, const char* name) {
    const auto& node = ExprAccess::Get(arg);
    const auto operand = StructPack({{"condition", Lit(true)}, {"value", Col("v")}, {"key1", Col("m")}});
    return ExprAccess::Store(Op::KeepNumber, operand, node.decimal, node.value).Alias(name);
  };
  const auto plan = BindGroupBy(BindInput(kSchema), {Col("k")},
      {kept(Col("v").ArgMin(Col("m")), "least"), kept(Col("v").ArgMax(Col("m")), "greatest")});
  std::vector<std::vector<Cell>> columns(4);
  for (int64_t i = 0; i < 100; ++i) {
    columns[0].push_back(1);
    columns[1].push_back(i % 10 == 3 ? 0 : i % 10 == 5 ? 9 : 4);
    columns[2].push_back(i);
    columns[3].push_back(0);
  }
  const auto result = Partition(plan, kSchema, columns);
  CHECK(result.staged == 1 && result.groups.at({1}) == (std::vector<Cell>{3, 5}));
}

// A context that finds the queue of a partition full groups the partition's rows itself. It must get every row of a
// run back, with its place in the batch. The column `s` has the numbers as texts.
void RowsOfARunAreHandedBack(const std::vector<Expr>& keys, const std::vector<Expr>& values) {
  auto schema = kSchema;
  schema.fields.push_back({"s", Type::Utf8, true});
  const auto plan = BindGroupBy(BindInput(schema), keys, values);
  Memory memory;
  KernelScratch scratch(&memory.resource);
  RadixGroupState radix(&memory.resource, &memory.resource, memory.budget, plan, 2, kPartitions, kChunkRows, 16 << 10);
  constexpr int64_t kRows = 4096, kRun = 16;
  int64_t next = 0;
  const auto batch = [&] {
    std::vector<std::vector<Cell>> columns(4);
    for (int64_t i = 0; i < kRows; ++i) for (auto& column : columns) column.push_back((next + i) / kRun);
    const auto numbers = FixtureBatch(kSchema, columns);
    std::vector<std::string> texts;
    for (const auto& number : columns.front()) texts.push_back(std::to_string(*number));
    std::vector<Column> all(Columns(numbers).begin(), Columns(numbers).end());
    all.push_back(MakeStrings(memory.budget, kRows, 4, [&](size_t i) { return StringValue(texts[i]); }));
    next += kRows;
    return MakeUncheckedBatch(memory.budget, schema, kRows, all);
  };
  bool full = false;
  for (int i = 0; i < 1000 && !full; ++i)
    full = !radix.ScatterBatch(0, scratch, Columns(batch()), 0, kRows, {}, 0).empty();
  CHECK(full);
  std::vector<uint32_t> odd;
  for (uint32_t r = 1; r < kRows; r += 2) odd.push_back(r);
  const auto input = batch();
  const size_t staged = radix.PendingRows();
  const auto back = radix.ScatterBatch(0, scratch, Columns(input), 0, kRows, odd, 0);
  std::map<uint32_t, size_t> runs;
  for (size_t i = 0; i < back.size(); ++i) {
    CHECK(back[i] % 2 == 1 && back[i] < kRows && (!i || back[i] > back[i - 1]));
    ++runs[back[i] / kRun];
  }
  CHECK(!runs.empty());
  for (const auto& [run, rows] : runs) CHECK(rows == kRun / 2);
  // The other runs are staged, one row for each.
  CHECK(radix.PendingRows() - staged == kRows / kRun - runs.size());
}

// Two expressions fail, the second one in an earlier row. The error is that of the first expression, as it is without
// a search for runs.
void ErrorsAreThoseOfSingleRows() {
  std::vector<std::vector<Cell>> columns(4);
  for (int64_t i = 0; i < 2048; ++i) for (auto& column : columns) column.push_back(1);
  columns[2].front() = 0;
  columns[1].back() = 0;
  const auto modulo = Col("v").Modulo(Col("m")), division = Lit(int64_t{1}).IntDivide(Col("v"));
  const auto error = [](const auto& run) -> std::string {
    try {
      run();
    } catch (const EngineError& failure) {
      return failure.what();
    }
    return {};
  };
  const auto has = [](const std::string& text, std::string_view part) { return text.find(part) != std::string::npos; };
  const auto by_keys = [&](const std::vector<Expr>& keys) {
    const auto plan = BindGroupBy(BindInput(kSchema), keys, {CountRows()});
    Memory memory;
    KernelScratch scratch(&memory.resource);
    GroupState groups(&memory.resource, plan, &memory.resource);
    const auto input = FixtureBatch(kSchema, columns);
    AccumulateGroups(scratch, plan, Columns(input), 0, columns[0].size(), {}, groups);
  };
  CHECK(has(error([&] { by_keys({division, Col("k"), Col("d")}); }), "integer division"));
  CHECK(has(error([&] { by_keys({modulo, division, Col("k")}); }), "modulo"));
  // Here one tile has both faults.
  for (auto& column : columns) column.erase(column.begin() + 1, column.begin() + 1025);
  const auto values = [&](const std::vector<Expr>& reductions) {
    Partition(BindGroupBy(BindInput(kSchema), {Col("k")}, reductions), kSchema, columns);
  };
  CHECK(has(error([&] { values({division.Count()}); }), "integer division"));
  CHECK(has(error([&] { values({modulo.Min(), division.Count()}); }), "modulo"));
}

// The most memory that grouping the rows takes at a time, or the selected ones.
uint64_t PeakBytes(const std::vector<Expr>& keys, const std::vector<std::vector<Cell>>& columns, Selection selection = {}) {
  const auto plan = BindGroupBy(BindInput(kSchema), keys, {CountRows()});
  const auto input = FixtureBatch(kSchema, columns);
  const auto ledger = std::make_shared<MemoryLedger>();
  const auto budget = std::make_shared<QueryBudget>(ledger, 64 << 20);
  BudgetResource resource(budget);
  KernelScratch scratch(&resource);
  GroupState groups(&resource, plan, &resource);
  AccumulateGroups(scratch, plan, Columns(input), 0, columns[0].size(), selection, groups);
  uint64_t rows = 0;
  for (const auto& group : groups.accumulators()) rows += group.count;
  CHECK(groups.size() == 2 && rows == (selection ? selection->size() : columns[0].size()));
  return ledger->stats().peak_working_bytes;
}

// A search for runs must not fail a query that fits without it. So it takes no memory of the query, whether it finds
// runs, finds none, or finds them only in the first rows.
void ASearchTakesNoMemory() {
  const auto rows = [](const auto& key) {
    std::vector<std::vector<Cell>> columns(4);
    for (int64_t i = 0; i < 32'768; ++i) for (auto& column : columns) column.push_back(key(i));
    return columns;
  };
  const auto none = rows([](int64_t i) { return i % 2; }), runs = rows([](int64_t i) { return i / 8 % 2; }),
             misleading = rows([](int64_t i) { return i < 1024 ? 0 : i % 2; });
  std::vector<uint32_t> some;
  for (uint32_t i = 0; i < 100; ++i) some.push_back(1024 + i * 101);
  const auto computed = Col("k").Add(Lit(int64_t{1}));
  for (const auto& keys : {std::vector<Expr>{Col("k"), Col("m"), Col("v")}, std::vector<Expr>{computed}}) {
    const auto usual = PeakBytes(keys, none);
    CHECK(PeakBytes(keys, runs) <= usual);
    CHECK(PeakBytes(keys, misleading) <= usual);
    CHECK(PeakBytes(keys, misleading, some) <= PeakBytes(keys, none, some) && PeakBytes(keys, none, some) < usual / 8);
  }
}

// Runs of three rows on average are the shortest that are looked up once. The first rows of the runs and their groups
// then lie closest together in one array. Every row must get the group with its own keys, from the smallest batch that
// is searched to the largest, and with a selection.
void ShortestRunsInEveryBatch() {
  const auto plan = BindGroupBy(BindInput(kSchema), {Col("k"), Col("m"), Col("v")}, {CountRows()});
  for (const size_t rows : {64, 1023, 1024, 32'768}) for (const bool some : {false, true}) {
    std::vector<std::vector<Cell>> columns(4);
    std::vector<uint32_t> odd;
    for (size_t r = 0; r < rows; ++r) {
      // Each 1,024 rows are searched by themselves, and one run more would be too many.
      const size_t tile = std::min<size_t>(1024, rows - r / 1024 * 1024);
      const auto run = int64_t(r / 1024 * 341 + std::min<size_t>(r % 1024 / 3, tile / 3 - 1));
      for (auto& column : columns) {
        if (some) column.push_back(-1 - int64_t(r));  // Other rows lie between those of a run.
        column.push_back(run % 7 || &column != &columns[1] ? Cell{run} : Cell{});
      }
      odd.push_back(static_cast<uint32_t>(2 * r + 1));
    }
    Memory memory;
    KernelScratch scratch(&memory.resource);
    GroupState groups(&memory.resource, plan, &memory.resource);
    AccumulateGroups(scratch, plan, Columns(FixtureBatch(kSchema, columns)), 0, columns[0].size(), some ? Selection(odd) : Selection{}, groups);
    CHECK(groups.scratch.run_gauge.Look());  // The runs were long enough. Else the next batch would go without a look.
    for (size_t n = 0; n < rows; ++n) {
      const auto id = groups.scratch.ids[n];
      for (size_t c = 0; c < 3; ++c) {
        const auto& cell = columns[c][some ? odd[n] : n];
        CHECK(groups.Valid(id)[c] == cell.has_value() && groups.Key(id)[c] == cell.value_or(0));
      }
    }
    CHECK(groups.size() == static_cast<size_t>(*columns[0].back() + 1));
  }
}

// A staged row has only four bytes for a number if they are enough, for a sum too. So every integer type is grouped, added
// up and compared with its least and greatest value, in runs and in rows that join others with their keys.
void EndsOfEveryIntegerType() {
  const Schema schema{{{"i8", Type::Int8, true}, {"u8", Type::UInt8, true}, {"i16", Type::Int16, true}, {"u16", Type::UInt16, true},
                       {"i32", Type::Int32, true}, {"u32", Type::UInt32, true}, {"date", Type::Date32, true}, {"i64", Type::Int64, true}, {"three", Type::Int64, false}}};
  const std::vector<std::vector<Cell>> groups{{INT8_MIN, 0, INT16_MIN, 0, INT32_MIN, 0, INT32_MIN, INT64_MIN},
      {INT8_MAX, UINT8_MAX, INT16_MAX, UINT16_MAX, INT32_MAX, UINT32_MAX, INT32_MAX, INT64_MAX}, std::vector<Cell>(8), std::vector<Cell>(8, 1)};
  const size_t types = groups[0].size();
  for (const size_t run : {1, 16}) {
    std::vector<std::vector<Cell>> columns(types + 1);
    for (size_t r = 0; r < 4096; ++r) {
      for (size_t c = 0; c < types; ++c) columns[c].push_back(groups[r / run % 4][c]);
      columns[types].push_back(r / run % 3);
    }
    for (size_t c = 0; c < types; ++c) for (const size_t keys : {1, 2, 3}) {
      std::vector<Expr> by;
      std::map<std::vector<Cell>, std::vector<Cell>> sums, extremes;
      for (size_t k = 0; k < keys; ++k) by.push_back(Col(schema.fields[(c + 3 * k) % types].name));
      for (const auto& group : groups) {
        std::vector<Cell> key;
        for (size_t k = 0; k < keys; ++k) key.push_back(group[(c + 3 * k) % types]);
        const auto value = group[c];
        extremes[key] = {1024, value, value};
        sums[key] = {1024, value ? Cell{int64_t(uint64_t(*value) * 1024)} : Cell{}, value ? Cell{Bits(double(*value))} : Cell{}};
      }
      const auto value = Col(schema.fields[c].name);
      // Each of these three groups has all four values.
      const auto mixed = Partition(BindGroupBy(BindInput(schema), {Col("three")}, {value.Min(), value.Max()}), schema, columns);
      CHECK(mixed.groups.size() == 3);
      for (const auto& [_, ends] : mixed.groups) CHECK(ends == (std::vector<Cell>{groups[0][c], groups[1][c]}));
      const auto found = Partition(BindGroupBy(BindInput(schema), by, {CountRows(), value.Min(), value.Max()}), schema, columns);
      CHECK(found.groups == extremes && found.staged == 16);  // Each stands for at most 256 rows.
      if (schema.fields[c].type == Type::Date32 || schema.fields[c].type == Type::Int64) continue;
      const auto added = Partition(BindGroupBy(BindInput(schema), by, {CountRows(), value.Sum(), value.Avg()}), schema, columns);
      CHECK(added.groups == sums && added.staged == 16);  // Each stands for at most 256 rows.
    }
  }
}

// The digits of a float sum depend on the order of the additions, so its rows stay single.
void FloatSumsStaySingle() {
  const Schema schema{{{"k", Type::Int64, false}, {"x", Type::Float64, false}}};
  std::vector<std::vector<Cell>> columns(2);
  for (int64_t i = 0; i < 2048; ++i) {
    columns[0].push_back(i / 16);
    columns[1].push_back(Bits(i % 3 ? 0.1 : 1e16));
  }
  const auto sum = BindGroupBy(BindInput(schema), {Col("k")}, {Col("x").Sum()});
  CHECK(Partition(sum, schema, columns).staged == 2048);
  // The least and the greatest are the same in any order.
  const auto least = Partition(BindGroupBy(BindInput(schema), {Col("k")}, {Col("x").Min(), Col("x").Max()}), schema, columns);
  CHECK(least.staged == 128 && least.groups.at({5}) == (std::vector<Cell>{Bits(0.1), Bits(1e16)}));
}

// NaN is greater than every number, wherever it stands in a run.
void NaNIsTheGreatestOfARun() {
  const Schema schema{{{"k", Type::Int64, false}, {"x", Type::Float64, false}}};
  const double nan = std::numeric_limits<double>::quiet_NaN();
  std::vector<std::vector<Cell>> columns(2);
  // The runs of 16 rows have it first, in the middle, last, everywhere and nowhere.
  for (int64_t i = 0; i < 1280; ++i) {
    const auto k = i / 16, place = i % 16, kind = k % 5;
    columns[0].push_back(k);
    columns[1].push_back(Bits(kind == 3 || place == (kind == 0 ? 0 : kind == 1 ? 7 : kind == 2 ? 15 : -1) ? nan : 1.5 + (place + 5) % 16));
  }
  const auto result = Partition(BindGroupBy(BindInput(schema), {Col("k")}, {Col("x").Min(), Col("x").Max()}), schema, columns);
  CHECK(result.staged == 80 && result.groups.size() == 80);
  for (const auto& [key, values] : result.groups) {
    const auto least = std::bit_cast<double>(*values[0]), greatest = std::bit_cast<double>(*values[1]);
    const auto kind = *key[0] % 5;
    CHECK(kind == 3 ? std::isnan(least) : least == 1.5);
    CHECK(kind == 4 ? greatest == 16.5 : std::isnan(greatest));
  }
}

// Non-contiguous rows merge numeric MIN/MAX across wide, floating, boolean, and temporal types,
// and leave the staged extremum untouched when a companion sum or text extremum rejects the merge.
void MergedNumericExtremesAcrossTypes() {
  // 1. UInt64 (including values above INT64_MAX), Boolean, Timestamp, and Float64 (with NaN, inf, NULL).
  const auto f64_bits = [](double v) { return std::bit_cast<int64_t>(v); };
  const double nan64 = std::numeric_limits<double>::quiet_NaN();
  const double inf64 = std::numeric_limits<double>::infinity();
  const Schema schema{{{"k", Type::Int64, false}, {"u64", Type::UInt64, true}, {"b", Type::Boolean, true},
                       {"ts", Type::TimestampUs(), true}, {"f64", Type::Float64, true}}};
  constexpr uint64_t kHigh = (uint64_t{1} << 63) + 17;
  constexpr uint64_t kMax = UINT64_MAX;
  // Interleaved keys 0..3 (run length 1 -> FoldRuns cannot fold them; only MergeStagedRow merges them).
  std::vector<std::vector<Cell>> columns(5);
  for (int64_t i = 0; i < 4096; ++i) {
    const int64_t k = i % 4, step = i / 4;
    columns[0].push_back(k);
    if (k == 0) {
      if (step % 5 == 0) {
        for (size_t c = 1; c < 5; ++c) columns[c].push_back({});
      } else {
        const uint64_t u = step % 4 == 1 ? 0 : step % 4 == 2 ? kHigh : step % 4 == 3 ? kMax : uint64_t{42};
        columns[1].push_back(static_cast<int64_t>(u));
        columns[2].push_back(step % 3 == 0 ? 1 : 0);
        columns[3].push_back(step % 2 == 0 ? -1'000'000 - step : 1'000'000 + step);
        const double v64 = step == 9 ? nan64 : step == 11 ? -inf64 : step == 13 ? inf64 : (step % 2 ? -2.5 : 3.5);
        columns[4].push_back(f64_bits(v64));
      }
    } else if (k == 1) {
      columns[1].push_back(static_cast<int64_t>(kHigh + static_cast<uint64_t>(step % 7)));
      columns[2].push_back(1);
      columns[3].push_back(step * 10);
      columns[4].push_back(f64_bits(step % 11 == 0 ? -0.0 : static_cast<double>(step % 9) - 4.0));
    } else if (k == 2) {
      columns[1].push_back({});
      columns[2].push_back({});
      columns[3].push_back({});
      columns[4].push_back(f64_bits(nan64));
    } else {
      for (size_t c = 1; c < 5; ++c) columns[c].push_back({});
    }
  }
  const auto res_u_b_ts = Partition(
      BindGroupBy(BindInput(schema), {Col("k")},
                  {Col("u64").Min(), Col("u64").Max(), Col("b").Min(), Col("b").Max(), Col("ts").Min(), Col("ts").Max()}),
      schema, columns);
  CHECK(res_u_b_ts.staged < 256);
  CHECK(res_u_b_ts.groups.at({0}) == (std::vector<Cell>{0, static_cast<int64_t>(kMax), 0, 1, -1'001'022, 1'001'023}));
  CHECK(res_u_b_ts.groups.at({1}) == (std::vector<Cell>{static_cast<int64_t>(kHigh), static_cast<int64_t>(kHigh + 6), 1, 1, 0, 10230}));
  CHECK(res_u_b_ts.groups.at({2}) == (std::vector<Cell>{{}, {}, {}, {}, {}, {}}));
  CHECK(res_u_b_ts.groups.at({3}) == (std::vector<Cell>{{}, {}, {}, {}, {}, {}}));

  const auto res_f64 = Partition(
      BindGroupBy(BindInput(schema), {Col("k")}, {Col("f64").Min(), Col("f64").Max()}),
      schema, columns);
  CHECK(res_f64.staged < 256);
  const auto as_f64 = [](const Cell& c) { return std::bit_cast<double>(*c); };
  CHECK(as_f64(res_f64.groups.at({0})[0]) == -inf64 && std::isnan(as_f64(res_f64.groups.at({0})[1])));
  CHECK(as_f64(res_f64.groups.at({1})[0]) == -4.0 && as_f64(res_f64.groups.at({1})[1]) == 4.0);
  CHECK(std::isnan(as_f64(res_f64.groups.at({2})[0])) && std::isnan(as_f64(res_f64.groups.at({2})[1])));
  CHECK(res_f64.groups.at({3}) == (std::vector<Cell>{{}, {}}));

  // 2. Float32 (REAL) with NaN, -inf, +inf, -0.0, finite values, and NULL.
  {
    const Session session(Runtime::Make({1, 1, 1 << 30}), 1 << 30);
    const auto table = session.Sql(
        "SELECT i % 4 AS k, "
        "CASE WHEN i % 4 = 0 AND (i // 4) % 5 = 0 THEN CAST(NULL AS REAL) "
        "     WHEN i % 4 = 0 AND i // 4 = 7 THEN CAST('NaN' AS REAL) "
        "     WHEN i % 4 = 0 AND i // 4 = 11 THEN CAST('-Infinity' AS REAL) "
        "     WHEN i % 4 = 0 AND i // 4 = 13 THEN CAST('Infinity' AS REAL) "
        "     WHEN i % 4 = 0 THEN CAST(CASE WHEN (i // 4) % 2 = 1 THEN -2.5 ELSE 3.5 END AS REAL) "
        "     WHEN i % 4 = 1 THEN CAST(CASE WHEN (i // 4) % 11 = 0 THEN -0.0 ELSE ((i // 4) % 9) - 4 END AS REAL) "
        "     WHEN i % 4 = 2 THEN CAST('NaN' AS REAL) "
        "     ELSE CAST(NULL AS REAL) END AS f32 "
        "FROM range(4096) AS r(i)").Collect();
    const auto res_f32 = Partition(
        BindGroupBy(BindInput(table.schema()), {Col("k")}, {Col("f32").Min(), Col("f32").Max()}),
        FirstBatch(table));
    CHECK(res_f32.staged < 256);
    const auto as_f32 = [](const Cell& c) { return std::bit_cast<float>(static_cast<int32_t>(*c)); };
    const float inf32 = std::numeric_limits<float>::infinity();
    CHECK(as_f32(res_f32.groups.at({0})[0]) == -inf32 && std::isnan(as_f32(res_f32.groups.at({0})[1])));
    CHECK(as_f32(res_f32.groups.at({1})[0]) == -4.0f && as_f32(res_f32.groups.at({1})[1]) == 4.0f);
    CHECK(std::isnan(as_f32(res_f32.groups.at({2})[0])) && std::isnan(as_f32(res_f32.groups.at({2})[1])));
    CHECK(res_f32.groups.at({3}) == (std::vector<Cell>{{}, {}}));
  }

  // 2. Wide Decimal128 (precision > 18) and narrow Decimal128 via SQL + multi-context RadixGroupState.
  {
    const Session session(Runtime::Make({4, 1, 256 << 20}), 128 << 20);
    const auto table = session.Sql(
        "SELECT i % 3 AS k, "
        "CASE WHEN i % 7 = 0 THEN CAST(NULL AS DECIMAL(38, 2)) "
        "     WHEN i % 4 = 0 THEN CAST('-999999999999999999999999.99' AS DECIMAL(38, 2)) "
        "     WHEN i % 4 = 1 THEN CAST('999999999999999999999999.99' AS DECIMAL(38, 2)) "
        "     ELSE CAST((i % 100 - 50) AS DECIMAL(38, 2)) END AS dec_w, "
        "CASE WHEN i % 5 = 0 THEN CAST(NULL AS DECIMAL(10, 2)) ELSE CAST((i % 200 - 100) AS DECIMAL(10, 2)) END AS dec_n "
        "FROM range(4096) AS r(i)").Collect();
    const auto plan = BindGroupBy(BindInput(table.schema()), {Col("k")},
                                  {Col("dec_w").Min(), Col("dec_w").Max(), Col("dec_n").Min(), Col("dec_n").Max()});
    Memory memory;
    KernelScratch scratch(&memory.resource);
    RadixGroupState radix(&memory.resource, &memory.resource, memory.budget, plan, 1, kPartitions, kChunkRows, 64 << 20);
    const auto& batch = FirstBatch(table);
    CHECK(radix.ScatterBatch(0, scratch, Columns(batch), 0, batch.num_rows(), {}, 0).empty());
    radix.FinishWorkerFlush(0);
    CHECK(radix.PendingRows() < 256);
    for (size_t p = 0; p < kPartitions; ++p) while (!radix.DrainPartitionFinal(p)) {}
    size_t groups = 0;
    for (const auto& target : radix.targets()) {
      if (!target.state || !target.state->size()) continue;
      const auto out = ReduceGroups(memory.budget, &memory.resource, plan, *target.state, 0, target.state->size());
      const auto vw_lo = ColumnVector(plan.schema.fields[1].type, Columns(out)[1], 0);
      const auto vw_hi = ColumnVector(plan.schema.fields[2].type, Columns(out)[2], 0);
      const auto vn_lo = ColumnVector(plan.schema.fields[3].type, Columns(out)[3], 0);
      const auto vn_hi = ColumnVector(plan.schema.fields[4].type, Columns(out)[4], 0);
      for (size_t r = 0; r < out.num_rows(); ++r) {
        CHECK(ReadLane(vw_lo, r) == -Int128{999999999999999999LL} * 100000000LL - 99999999LL);
        CHECK(ReadLane(vw_hi, r) == Int128{999999999999999999LL} * 100000000LL + 99999999LL);
        CHECK(ReadLane(vn_lo, r) == Int128{-9900});
        CHECK(ReadLane(vn_hi, r) == Int128{9900});
      }
      groups += out.num_rows();
    }
    CHECK(groups == 3);
  }

  // 3. Companion checked SUM overflow rollback must not lose or corrupt MIN/MAX.
  {
    const Schema sum_schema{{{"k", Type::Int64, false}, {"s", Type::Int64, false}, {"v", Type::Int64, false}}};
    const auto sum_plan = BindGroupBy(BindInput(sum_schema), {Col("k")}, {Col("s").Sum(), Col("v").Min(), Col("v").Max()});
    std::vector<std::vector<Cell>> sum_cols(3);
    for (int64_t i = 0; i < 1024; ++i) {
      sum_cols[0].push_back(i % 2);
      // Alternating +INT64_MAX and -INT64_MAX keeps the true sum at 0, while two adjacent +INT64_MAX rows overflow AddStagedSums.
      const int64_t step = i / 2;
      sum_cols[1].push_back((step % 4 < 2) ? INT64_MAX : -INT64_MAX);
      sum_cols[2].push_back(step == 1 ? -9999 : step == 2 ? 9999 : (step % 50));
    }
    const auto out = Partition(sum_plan, sum_schema, sum_cols);
    CHECK(out.groups.size() == 2);
    CHECK(out.groups.at({0}) == (std::vector<Cell>{0, -9999, 9999}));
    CHECK(out.groups.at({1}) == (std::vector<Cell>{0, -9999, 9999}));
  }

  // 4. Companion text MIN/MAX rejection must not corrupt numeric MIN/MAX.
  {
    const Session session(Runtime::Make({1, 1, 1 << 30}), 1 << 30);
    const auto table = session.Sql(
        "SELECT i % 2 AS k, "
        "CASE WHEN i % 4 = 0 THEN 'zzz' WHEN i % 4 = 2 THEN 'a' WHEN i % 4 = 1 THEN 'mmmm' ELSE 'bb' END AS t, "
        "CASE WHEN i = 2 THEN -500 WHEN i = 3 THEN 500 ELSE i % 10 END AS v "
        "FROM range(512) AS r(i)").Collect();
    const auto plan = BindGroupBy(BindInput(table.schema()), {Col("k")}, {Col("t").Min(), Col("v").Min(), Col("v").Max()});
    const auto out = Partition(plan, FirstBatch(table));
    CHECK(out.staged < 512);
    CHECK(out.groups.size() == 2);
    CHECK(out.groups.at({0}) == (std::vector<Cell>{1, -500, 8}));
    CHECK(out.groups.at({1}) == (std::vector<Cell>{2, 1, 500}));
  }
}

// A scan leaves decimals of a file in 4 or 8 bytes. Without NULLs they are copied as they are, 1,024 rows at a time.
void NarrowDecimalsWithoutNulls() {
  const auto plan = BindGroupBy(BindInput(kSchema), {Col("k")}, {Col("d").Sum(), Col("d").Avg(), CountRows()});
  std::vector<std::vector<Cell>> columns(4);
  for (int64_t i = 0; i < 5000; ++i)
    for (size_t c = 0; c < 4; ++c) columns[c].push_back(c < 3 ? i * 3 % 700 : i * 7919 % 100'003 - 50'000);
  const auto wide = FixtureBatch(kSchema, columns);
  const auto expected = Partition(plan, wide).groups;
  CHECK(expected.size() == 700);
  const auto narrow = [&]<class T>() {
    Memory memory;
    constexpr size_t kBefore = 3;  // The column begins later in its buffer.
    std::vector<T> values(kBefore, 99);
    for (const auto& cell : columns[3]) values.push_back(static_cast<T>(*cell));
    std::vector<Column> views(Columns(wide).begin(), Columns(wide).end());
    views[3] = Column(Buffer::Copy(memory.budget, std::as_bytes(std::span(values))), {}, kBefore, sizeof(T));
    CHECK(Partition(plan, MakeSinkBatch(memory.budget, kSchema, columns[0].size(), views)).groups == expected);
  };
  narrow.operator()<int32_t>();
  narrow.operator()<int64_t>();
}

// Different keys can have the same hash. Then only the keys tell the rows apart, also beside texts.
void EqualHashesOfDifferentKeys() {
  // The number that takes the hash of a row from `before` to `after`.
  const auto number = [](uint64_t before, uint64_t after) {
    const auto lane = (before ^ after) - 0x9e3779b97f4a7c15ULL - (before << 6) - (before >> 2);
    uint64_t factor = 11400714785074694791ULL, inverse = 1;
    for (int i = 0; i < 64; ++i) inverse *= 2 - factor * inverse;  // Modulo 2^64.
    return static_cast<int64_t>(__builtin_bswap64(lane) * inverse);
  };
  const auto step = [](uint64_t before, int64_t value) { return RadixStepHash(before, RadixNumericLaneHash(value, true)); };
  const auto first = RadixStepHash(0, HashText("x")), other = RadixStepHash(first, HashText("ab")), longer = RadixStepHash(first, HashText("abc"));
  const auto hash = step(step(other, 1), 5);
  const auto n2 = number(step(other, 2), hash), n3 = number(step(longer, 1), hash);
  CHECK(step(step(other, 2), n2) == hash && step(step(longer, 1), n3) == hash);
  std::string rows;
  for (int i = 0; i < 100; ++i)
    rows += std::string(i ? ", " : "") + "('x', 'ab', 1, 5), ('x', 'ab', 2, " + std::to_string(n2) + "), ('x', 'abc', 1, " + std::to_string(n3) + ")";
  const Session session(Runtime::Make({1, 1, 1 << 30}), 1 << 30);
  const auto table = session.Sql("SELECT t, u, CAST(m AS BIGINT) AS m, CAST(n AS BIGINT) AS n FROM (VALUES " + rows + ") AS r(t, u, m, n)").Collect();
  const auto plan = BindGroupBy(BindInput(table.schema()), {Col("t"), Col("u"), Col("m"), Col("n")}, {CountRows()});
  CHECK(Partition(plan, FirstBatch(table)).groups ==
        (std::map<std::vector<Cell>, std::vector<Cell>>{{{1, 2, 1, 5}, {100}}, {{1, 2, 2, n2}, {100}}, {{1, 3, 1, n3}, {100}}}));

  // Two numbers whose hashes only differ in the 16 bits that nothing but the lookup of their partition would see.
  const auto unmixed = [](uint64_t mixed) {  // Undoes MixRadixHash64.
    const uint64_t factor = 0xff51afd7ed558ccdULL;
    uint64_t inverse = 1;
    for (int i = 0; i < 64; ++i) inverse *= 2 - factor * inverse;
    const auto product = (mixed ^ mixed >> 33) * inverse;
    return product ^ product >> 33;
  };
  const auto one = number(0, unmixed(0x123456789abcdef0)), two = number(0, unmixed(0x1234a9879abcdef0));
  CHECK(one != two && (MixRadixHash64(step(0, one)) ^ MixRadixHash64(step(0, two))) == uint64_t{0xffff} << 32);
  std::vector<std::vector<Cell>> columns(4);
  for (int i = 0; i < 200; ++i) for (size_t c = 0; c < 4; ++c) columns[c].push_back(c ? 0 : i % 2 ? one : two);
  CHECK(Partition(BindGroupBy(BindInput(kSchema), {Col("k")}, {CountRows()}), kSchema, columns).groups ==
        (std::map<std::vector<Cell>, std::vector<Cell>>{{{one}, {100}}, {{two}, {100}}}));
}

// A context fills a buffer again that a partition is through with. The rows in it are of no use any more, even if one of them
// has the key and the place of a row that comes next.
void RowsOfAnEmptiedBufferAreGone(const std::vector<Expr>& keys) {
  const auto plan = BindGroupBy(BindInput(kSchema), keys, {CountRows()});
  Memory memory;
  KernelScratch scratch(&memory.resource);
  RadixGroupState radix(&memory.resource, &memory.resource, memory.budget, plan, 1, kPartitions, kChunkRows, 4 << 10);
  constexpr int64_t kRows = 4096, kRounds = 20;
  std::vector<std::vector<Cell>> columns(4);
  for (int64_t i = 0; i < kRows; ++i) for (auto& column : columns) column.push_back(i);
  const auto input = FixtureBatch(kSchema, columns);
  for (int64_t round = 0; round < kRounds; ++round)
    CHECK(radix.ScatterBatch(0, scratch, Columns(input), 0, kRows, {}, 4 * kRows).empty());
  radix.FinishWorkerFlush(0);
  for (size_t p = 0; p < kPartitions; ++p) while (!radix.DrainPartitionFinal(p)) {}
  size_t groups = 0;
  for (auto& target : radix.targets()) {
    groups += target.state->size();
    for (size_t id = 0; id < target.state->size(); ++id) CHECK(target.state->accumulators()[id].count == kRounds);
  }
  CHECK(groups == kRows);
}

// A staged decimal sum has 64 bits. Runs that need more are added row by row.
void DecimalRunsBeyond64Bits() {
  const auto plan = BindGroupBy(BindInput(kSchema), {Col("k")}, {Col("d").Sum(), CountRows()});
  std::vector<std::vector<Cell>> columns(4);
  for (int64_t i = 0; i < 1024; ++i) {
    for (auto& column : columns) column.push_back(i / 32);
    columns[3][i] = i < 32 ? 999'999'999'999'999'999 : 1;
  }
  Memory memory;
  KernelScratch scratch(&memory.resource);
  RadixGroupState radix(&memory.resource, &memory.resource, memory.budget, plan, 2, kPartitions, kChunkRows, 64 << 20);
  const auto input = FixtureBatch(kSchema, columns);
  CHECK(radix.ScatterBatch(0, scratch, Columns(input), 0, 1024, {}, 0).empty());
  for (size_t worker = 0; worker < 2; ++worker) radix.FinishWorkerFlush(worker);
  for (size_t p = 0; p < kPartitions; ++p) while (!radix.DrainPartitionFinal(p)) {}
  Int128 all = 0;
  size_t groups = 0;
  for (const auto& target : radix.targets()) {
    if (!target.state || !target.state->size()) continue;
    const auto batch = ReduceGroups(memory.budget, &memory.resource, plan, *target.state, 0, target.state->size());
    const auto v = ColumnVector(plan.schema.fields[1].type, Columns(batch)[1], 0);
    for (size_t r = 0; r < batch.num_rows(); ++r) all += ReadLane(v, r);
    groups += batch.num_rows();
  }
  CHECK(groups == 32 && all == Int128{999'999'999'999'999'999} * 32 + 992);
}
// Rows of a partition whose table gets no room wait in its queue, and are counted there. What a context has reserved for its own
// table is no room for a partition.
void RowsWithoutRoomWait() {
  constexpr int64_t rows = 60'000;
  std::vector<std::vector<Cell>> columns(4);
  for (int64_t i = 0; i < rows; ++i) {
    columns[0].push_back(i * 7919);
    columns[1].push_back(i % 5);
    columns[2].push_back(i);
    columns[3].push_back(i % 7);
  }
  const auto input = FixtureBatch(kSchema, columns);
  const auto plan = BindGroupBy(BindInput(kSchema), {Col("k")}, {CountRows(), Col("v").Sum()});
  // `kept` bytes stay free, and context 1 needs `own` for its table.
  const auto full = [&](uint64_t kept, uint64_t own) {
    Memory memory;
    KernelScratch scratch(&memory.resource);
    // The queues are short, so partitions group their rows while more come in.
    RadixGroupState radix(&memory.resource, &memory.resource, memory.budget, plan, 2, kPartitions, kChunkRows, 64 << 10);
    radix.KeepFree(kept, 0);
    radix.KeepRoomForOwn(1, own);
    CHECK(!radix.Full());
    const auto left = radix.ScatterBatch(0, scratch, Columns(input), 0, rows, {}, rows).size();
    size_t groups = 0;
    for (const auto& target : radix.targets()) groups += target.state ? target.state->size() : 0;
    // Each row has a key of its own. It is in a table, or it waits, or it is for the table of the context.
    CHECK(groups + radix.PendingRows() + left == rows);
    return radix.Full();
  };
  constexpr uint64_t limit = 256 << 20;
  CHECK(!full(1 << 20, 0) && !full(1 << 20, limit / 2));
  CHECK(full(limit, 0));
  CHECK(full(1 << 20, limit - (2 << 20)));
}
}  // namespace

int main() {
  try {
    RUN(ARunIsOneStagedRow());
    RUN(RowsOfDifferentWidths());
    RUN(RunsAndNulls());
    RUN(CountsOfOneNumber());
    RUN(CountsOfOneText());
    RUN(SumsOfARunThatDoNotFit());
    RUN(SumsOfNarrowedNumbers());
    RUN(EndsOfEveryIntegerType());
    RUN(FloatSumsStaySingle());
    RUN(NaNIsTheGreatestOfARun());
    RUN(MergedNumericExtremesAcrossTypes());
    RUN(NarrowDecimalsWithoutNulls());
    RUN(EqualHashesOfDifferentKeys());
    RUN(RowsOfAnEmptiedBufferAreGone({Col("k"), Col("m")}));
    RUN(RowsOfAnEmptiedBufferAreGone({Col("k")}));
    RUN(DecimalRunsBeyond64Bits());
    RUN(RowsOfARunStillJoin());
    RUN(LongRunsAtTheStartOfEachBatch());
    RUN(RunsAreFoundAgain());
    RUN(QuantilesAcrossRuns());
    RUN(EqualRanksKeepTheFirstOfARun());
    RUN(RowsOfARunAreHandedBack({Col("k"), Col("m")}, {CountRows(), Col("v").Max()}));
    RUN(RowsOfARunAreHandedBack({Col("k")}, {CountRows()}));
    RUN(RowsOfARunAreHandedBack({Col("s")}, {CountRows()}));
    RUN(RowsWithoutRoomWait());
    RUN(ErrorsAreThoseOfSingleRows());
    RUN(ASearchTakesNoMemory());
    RUN(ShortestRunsInEveryBatch());
  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
  }
}
