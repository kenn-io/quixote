// SPDX-License-Identifier: MIT
// Groupings by keys that take few values, which have a table with a place for each combination.
#include "array_fixture.h"
#include "check.h"
#include "run_test.h"
#include "expression.h"
#include "grouping.h"
#include "kernels_ext.h"
#include "string_ops_view.h"
#include "utf8.h"
#include <iostream>
#include <map>
#include <random>
#include <string>
#include <vector>

using namespace quixote;
using namespace quixote::detail;

namespace {
struct Memory {
  std::shared_ptr<QueryBudget> budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), uint64_t{1} << 28);
  BudgetResource resource{budget};
};
const Schema kSchema{{{"s", Type::Utf8}, {"u", Type::Utf8}, {"i", Type::Int64}, {"j", Type::Int32}, {"v", Type::Int64}}};
using Texts = std::vector<std::string>;

// A text column with a dictionary, or without one if `entries` is null.
Column TextColumn(const Memory& memory, const Texts& texts, const std::shared_ptr<const NestedColumns>& entries,
                  const std::vector<Cell>& rows) {
  if (!entries)
    return MakeStrings(memory.budget, rows.size(), 4, [&](size_t r) { return rows[r] ? StringValue(texts[*rows[r]]) : std::nullopt; });
  auto numbers = MutableBuffer::Allocate(memory.budget, rows.size() * 4);
  auto validity = MutableBuffer::Allocate(memory.budget, (rows.size() + 7) / 8);
  std::memset(validity.data(), 0, validity.size());
  for (size_t r = 0; r < rows.size(); ++r) {
    // Beneath a NULL is the number of the first entry, or in another column one that no entry has.
    const uint32_t number = rows[r] ? static_cast<uint32_t>(*rows[r]) : rows.size() % 2 ? 0 : UINT32_MAX;
    std::memcpy(numbers.data() + r * 4, &number, 4);
    if (rows[r]) validity.data()[r / 8] |= std::byte(1u << (r % 8));
  }
  const bool nulls = std::ranges::any_of(rows, [](const Cell& cell) { return !cell; });
  Column column(std::move(numbers).Freeze(), nulls ? std::move(validity).Freeze() : Buffer{});
  column.children = entries;
  return column;
}
std::shared_ptr<const NestedColumns> Entries(const Memory& memory, const Texts& texts) {
  return NestedColumns::MakeDictionary(memory.budget, Type::Utf8, texts.size(),
      MakeStrings(memory.budget, texts.size(), 4, [&](size_t i) { return StringValue(texts[i]); }));
}
std::vector<Column> Input(const Memory& memory, const std::array<Texts, 2>& texts,
                          const std::array<std::shared_ptr<const NestedColumns>, 2>& entries,
                          const std::vector<std::vector<Cell>>& cells) {
  const auto numbers = FixtureBatch({{kSchema.fields[2], kSchema.fields[3], kSchema.fields[4]}}, {cells[2], cells[3], cells[4]});
  std::vector<Column> input{TextColumn(memory, texts[0], entries[0], cells[0]), TextColumn(memory, texts[1], entries[1], cells[1])};
  for (const auto& column : Columns(numbers)) input.push_back(column);
  return input;
}

// Each group with its count and sum.
std::map<std::vector<std::string>, std::vector<Int128>> Result(Memory& memory, const BoundPlan& plan, GroupState& groups) {
  const auto batch = ReduceGroups(memory.budget, &memory.resource, plan, groups, 0, groups.size());
  std::map<std::vector<std::string>, std::vector<Int128>> result;
  for (size_t r = 0; r < batch.num_rows(); ++r) {
    std::vector<std::string> key;
    std::vector<Int128> values;
    for (size_t c = 0; c < plan.schema.fields.size(); ++c) {
      const auto& column = Columns(batch)[c];
      const auto v = ColumnVector(plan.schema.fields[c].type, column, 0);
      if (c >= plan.keys.size()) values.push_back(IsValid(v, r) ? ReadLane(v, r) : Int128{0});
      else if (!plan.schema.fields[c].type.has_byte_offsets())
        key.push_back(IsValid(v, r) ? std::to_string(static_cast<int64_t>(ReadLane(v, r))) : "NULL");
      else key.push_back(StringAt(column, r) ? '"' + std::string(*StringAt(column, r)) + '"' : "NULL");
    }
    CHECK(result.emplace(key, values).second);
  }
  return result;
}

// One group can have rows from batches of every kind: with the table, with a new dictionary, with texts, and with
// integers in too large a range. All of them must find the same group.
void EveryWayFindsTheSameGroups() {
  const auto i = Col("i"), j = Col("j");
  const auto plus = i.Add(Lit(int64_t{1})), rest = i.Modulo(Lit(int64_t{5}));
  struct Keys { std::vector<Expr> keys; std::vector<int> parts; };  // 0 s, 1 u, 2 i, 3 j, 4 i + 1, 5 i % 5.
  const Keys shapes[] = {{{Col("s")}, {0}}, {{Col("s"), Col("u")}, {0, 1}}, {{Col("s"), i}, {0, 2}}, {{plus}, {4}},
                         {{rest, j}, {5, 3}}, {{j, Col("u"), rest}, {3, 1, 5}}, {{i, Col("s"), j}, {2, 0, 3}},
                         {{Col("u"), j, i, Col("s")}, {1, 3, 2, 0}}, {{i, j}, {2, 3}}, {{i, j, plus}, {2, 3, 4}},
                         {{i}, {2}}, {{j}, {3}}};
  size_t with_table = 0, others = 0;
  for (uint32_t seed = 0; seed < 300; ++seed) {
    std::mt19937_64 random(seed);
    const auto pick = [&](int64_t low, int64_t high) { return std::uniform_int_distribution<int64_t>(low, high)(random); };
    const auto& shape = shapes[seed % std::size(shapes)];
    Memory memory;
    KernelScratch scratch(&memory.resource);
    const auto plan = BindGroupBy(BindInput(kSchema), shape.keys, {CountRows().Alias("c"), Col("v").Sum().Alias("sum")});
    GroupState groups(&memory.resource, plan, &memory.resource);
    std::map<std::vector<std::string>, std::vector<Int128>> expected;
    std::array<Texts, 2> texts;
    std::array<std::shared_ptr<const NestedColumns>, 2> entries;
    int64_t base = pick(-3, 3) * pick(0, 1 << 20), span = pick(0, 12);
    for (int64_t batch = pick(1, 6); batch-- > 0;) {
      if (texts[0].empty() || pick(0, 1)) {
        // The same texts get other numbers, and there are other ones too.
        for (auto& list : texts) {
          list.clear();
          for (int64_t n = pick(1, 9), first = pick(0, 4); n-- > 0;) list.push_back(std::string(1 + (first + n) % 3 * 9, 'a' + char(first + n)));
          std::ranges::shuffle(list, random);
        }
        for (size_t t = 0; t < 2; ++t) entries[t] = pick(0, 4) ? Entries(memory, texts[t]) : nullptr;
      }
      if (!pick(0, 3)) base += pick(-20, 20);
      const bool wide = !pick(0, 5), nulls = pick(0, 1), sorted = !pick(0, 4);
      const size_t rows = pick(0, 2) ? pick(1, 400) : pick(1, 40);
      std::vector<std::vector<Cell>> cells(5);
      const auto some = [&](int64_t value) { return nulls && !pick(0, 6) ? Cell{} : Cell{value}; };
      for (size_t r = 0; r < rows; ++r) {
        cells[0].push_back(some(pick(0, texts[0].size() - 1)));
        cells[1].push_back(some(pick(0, texts[1].size() - 1)));
        cells[2].push_back(some(wide && !pick(0, 9) ? pick(INT64_MIN / 2, INT64_MAX / 2) : base + pick(0, span)));
        cells[3].push_back(some(pick(-2, 2)));
        cells[4].push_back(some(pick(-1000, 1000)));
      }
      if (sorted) std::ranges::sort(cells[2]);
      std::vector<uint32_t> chosen;
      for (uint32_t r = 0; r < rows; ++r) if (pick(0, 3)) chosen.push_back(r);
      const auto selection = !chosen.empty() && pick(0, 1) ? Selection(chosen) : Selection{};
      const auto input = Input(memory, texts, entries, cells);
      const auto before = groups.scratch.small_keys.rows;
      AccumulateGroups(scratch, plan, input, 0, rows, selection, groups);
      ++(groups.scratch.small_keys.rows != before ? with_table : others);
      for (size_t n = 0; n < (selection ? chosen.size() : rows); ++n) {
        const size_t r = selection ? chosen[n] : n;
        std::vector<std::string> key;
        for (const int part : shape.parts) {
          const auto& cell = cells[part > 3 ? 2 : part][r];
          key.push_back(!cell ? "NULL" : part < 2 ? '"' + texts[part][*cell] + '"'
                        : std::to_string(part == 4 ? *cell + 1 : part == 5 ? *cell % 5 : *cell));
        }
        auto& group = expected.try_emplace(key, std::vector<Int128>{0, 0}).first->second;
        ++group[0];
        group[1] += cells[4][r].value_or(0);
      }
    }
    CHECK(Result(memory, plan, groups) == expected);
  }
  CHECK(with_table > 200 && others > 200);
}

GroupState& Accumulate(Memory& memory, KernelScratch& scratch, const BoundPlan& plan, std::optional<GroupState>& groups,
                       const std::vector<Cell>& keys) {
  if (!groups) groups.emplace(&memory.resource, plan, &memory.resource);
  const std::vector<Cell> ones(keys.size(), 1);
  const auto input = Input(memory, {Texts{"a"}, Texts{"a"}}, {}, {std::vector<Cell>(keys.size()), std::vector<Cell>(keys.size()), keys, ones, ones});
  AccumulateGroups(scratch, plan, input, 0, keys.size(), {}, *groups);
  return *groups;
}

void EndsOfTheIntegers() {
  const auto plan = BindGroupBy(BindInput(kSchema), {Col("i"), Col("j"), Col("j").Negate()}, {CountRows().Alias("c")});
  for (const int64_t end : {INT64_MIN, INT64_MAX}) {
    Memory memory;
    KernelScratch scratch(&memory.resource);
    std::optional<GroupState> groups;
    std::vector<Cell> keys;
    const auto step = end < 0 ? 1 : -1;
    for (int64_t n = 0; n < 1000; ++n) keys.push_back(n % 41 ? Cell{end + step * (n % 40)} : Cell{});
    Accumulate(memory, scratch, plan, groups, keys);
    CHECK(groups->scratch.small_keys.rows == 1000 && groups->size() == 41);
    // Only NULL, and then the other end too, which no table can have.
    Accumulate(memory, scratch, plan, groups, std::vector<Cell>(1000));
    CHECK(groups->size() == 41 && groups->scratch.small_keys.rows == 2000);
    Accumulate(memory, scratch, plan, groups, {Cell{INT64_MIN}, Cell{INT64_MAX}, Cell{}, Cell{0}});
    CHECK(groups->size() == 43);
    uint64_t rows = 0;
    for (const auto& group : groups->accumulators()) rows += group.count;
    CHECK(rows == 2004);
  }
}

// Sorted keys have few values in each batch, but always other ones. A table that has no place for the next values, or
// that had few rows for each place, does not pay, so most batches go without one. Once the values stay the same, a
// table comes back.
void TablesThatDoNotPay() {
  const auto plan = BindGroupBy(BindInput(kSchema), {Col("i").Add(Lit(int64_t{1})), Col("j")}, {CountRows().Alias("c")});
  for (const int64_t step : {1000, 100}) {
    Memory memory;
    KernelScratch scratch(&memory.resource);
    std::optional<GroupState> groups;
    size_t tables = 0;  // Batches after which there is one.
    const auto add = [&](int64_t first, int64_t values) {
      std::vector<Cell> keys;
      for (int64_t n = 0; n < 200; ++n) keys.push_back(first + (n * 7919) % values);
      Accumulate(memory, scratch, plan, groups, keys);
      tables += !groups->scratch.small_keys.groups.empty();
    };
    for (int64_t batch = 0; batch < 100; ++batch) add(batch * step, 100);
    CHECK(groups->size() == 10'000 && tables <= 10);
    tables = 0;
    for (int64_t batch = 0; batch < 200; ++batch) add(0, 10);
    CHECK(groups->size() == 10'000 && tables >= 100);
  }
}
// What the table needs beside the groups follows from how many combinations there are, and not from the rows. The same
// groups with keys too far apart for a table show what a grouping takes without one.
void FewCombinationsTakeLittleMemory() {
  const auto plan = BindGroupBy(BindInput(kSchema), {Col("i"), Col("j"), Col("v")}, {CountRows().Alias("c")});
  const auto peak = [&](int64_t distance) {
    std::vector<std::vector<Cell>> cells(5);
    for (int64_t r = 0; r < 32'768; ++r)
      for (int64_t c = 0; c < 5; ++c) cells[c].push_back(c < 2 ? 0 : c == 2 ? r % 7 * distance : r % 7);
    Memory source, memory;
    KernelScratch scratch(&memory.resource);
    GroupState groups(&memory.resource, plan, &memory.resource);
    AccumulateGroups(scratch, plan, Input(source, {Texts{"a"}, Texts{"a"}}, {}, cells), 0, 32'768, {}, groups);
    CHECK(groups.size() == 7 && groups.scratch.small_keys.groups.empty() == (distance > 1));
    return memory.resource.ledger()->stats().peak_working_bytes;
  };
  CHECK(peak(1) <= peak(int64_t{1} << 40) + 4096);
}

// A filter can leave few rows of each batch, while two dictionaries have far more combinations. One table serves all
// batches that share them. Where each batch has its own, clearing a table for so few rows would cost more than it saves.
void FewRowsOfLargeDictionaries() {
  const auto plan = BindGroupBy(BindInput(kSchema), {Col("s"), Col("u")}, {CountRows().Alias("c")});
  Texts texts;
  for (int i = 0; i < 64; ++i) texts.push_back(std::string(1, static_cast<char>('0' + i)));
  for (const bool shared : {true, false}) {
    Memory memory;
    KernelScratch scratch(&memory.resource);
    GroupState groups(&memory.resource, plan, &memory.resource);
    const auto first = Entries(memory, texts);
    size_t tables = 0;
    for (int64_t batch = 0; batch < 100; ++batch) {
      std::vector<std::vector<Cell>> cells(5);
      for (int64_t r = 0; r < 300; ++r) for (int64_t c = 0; c < 5; ++c) cells[c].push_back((r % 4 + 1) * (c + 3));
      const auto entries = shared ? first : Entries(memory, texts);
      AccumulateGroups(scratch, plan, Input(memory, {texts, texts}, {entries, entries}, cells), 0, 300, {}, groups);
      const auto& known = groups.scratch.small_keys;
      tables += !known.groups.empty() && known.digits[0].dictionary.lock() == entries;
    }
    CHECK(groups.size() == 4 && (shared ? tables == 100 : tables <= 8));
  }
}

// Where nearly every combination comes once, a table would only be one more thing to fill. The first rows show it, before
// the table takes memory. Where the same combinations come in any order, a table is made.
void CombinationsThatDoNotRepeat() {
  const auto plan = BindGroupBy(BindInput(kSchema), {Col("i"), Col("v")}, {CountRows().Alias("c")});
  const auto peak = [&](bool once, int64_t distance, size_t twice = 0) {
    std::mt19937 random(3);
    std::vector<int64_t> pairs(16'384);
    for (int64_t n = 0; auto& pair : pairs) pair = once ? n++ : random() % 8192;
    std::ranges::shuffle(pairs, random);
    for (size_t i = 0; i < twice; ++i) pairs[1000 + i] = pairs[i];
    std::vector<std::vector<Cell>> cells(5);
    for (const auto pair : pairs)
      for (int64_t c = 0; c < 5; ++c) cells[c].push_back(c < 2 ? 0 : c == 2 ? pair / 128 : c == 4 ? pair % 128 * distance : 0);
    Memory source, memory;
    KernelScratch scratch(&memory.resource);
    GroupState groups(&memory.resource, plan, &memory.resource);
    AccumulateGroups(scratch, plan, Input(source, {Texts{"a"}, Texts{"a"}}, {}, cells), 0, 16'384, {}, groups);
    CHECK(groups.scratch.small_keys.groups.empty() == (once || distance > 1) && (!once || groups.size() == 16'384 - twice));
    return memory.resource.ledger()->stats().peak_working_bytes;
  };
  CHECK(peak(true, 1) == peak(true, int64_t{1} << 40) && peak(true, 1, 8) == peak(true, int64_t{1} << 40, 8));
  peak(false, 1);
  // No batch repeats a combination, but each has those of the first one. The next look after that finds it out.
  Memory memory;
  KernelScratch scratch(&memory.resource);
  std::optional<GroupState> groups;
  std::vector<Cell> keys;
  for (int64_t n = 0; n < 2000; ++n) keys.push_back(n);
  const auto computed = BindGroupBy(BindInput(kSchema), {Col("i").Add(Lit(int64_t{1})), Col("j")}, {CountRows().Alias("c")});
  std::vector<bool> tables;
  for (size_t batch = 0; batch < 4; ++batch) {
    Accumulate(memory, scratch, computed, groups, keys);
    tables.push_back(!groups->scratch.small_keys.groups.empty());
  }
  CHECK(tables == (std::vector<bool>{false, false, true, true}) && groups->size() == 2000);
}

// Batches whose values go back and forth between two ranges soon share one table for both.
void OneTableForTwoRanges() {
  const auto plan = BindGroupBy(BindInput(kSchema), {Col("i"), Col("j")}, {CountRows().Alias("c")});
  Memory memory;
  KernelScratch scratch(&memory.resource);
  std::optional<GroupState> groups;
  for (int64_t batch = 0; batch < 10; ++batch) {
    std::vector<Cell> keys;
    for (int64_t n = 0; n < 200; ++n) keys.push_back(batch % 2 * 30 + n * 7 % 40);
    Accumulate(memory, scratch, plan, groups, keys);
  }
  CHECK(groups->size() == 70 && groups->scratch.small_keys.rows >= 200 * 8);
}

// Each part of a file has a dictionary of its own, and a table for each of them pays if it is used for many rows. The
// range of the integers must not grow with each of them, or it would soon be too large for any table.
void ManyDictionaries() {
  const auto plan = BindGroupBy(BindInput(kSchema), {Col("s"), Col("i")}, {CountRows().Alias("c")});
  Memory memory;
  KernelScratch scratch(&memory.resource);
  GroupState groups(&memory.resource, plan, &memory.resource);
  const Texts texts{"a", "bb", "ccc"};
  for (int64_t batch = 0; batch < 100; ++batch) {
    std::vector<std::vector<Cell>> cells(5);
    for (int64_t r = 0; r < 400; ++r)
      for (int64_t c = 0; c < 5; ++c) cells[c].push_back(c < 2 ? r % 3 : batch / 25 * 1000 + r * 7 % 32);
    const auto entries = Entries(memory, texts);
    AccumulateGroups(scratch, plan, Input(memory, {texts, texts}, {entries, entries}, cells), 0, 400, {}, groups);
    CHECK(groups.scratch.small_keys.rows == 400 && groups.scratch.small_keys.digits[1].size <= 40);
  }
  CHECK(groups.size() == 4 * 96);
}

// A grouping whose first key is sorted remembers the range of each batch, so that it can skip the hash table and a merge.
// The first rows of the places must come to the usual lookup in a way that keeps this.
void SortedKeysKeepTheirRanges() {
  const auto plan = BindGroupBy(BindInput(kSchema), {Col("i"), Col("j"), Col("s")}, {CountRows().Alias("c")});
  Memory memory;
  KernelScratch scratch(&memory.resource);
  GroupState groups(&memory.resource, plan, &memory.resource);
  const Texts texts{"same"};
  size_t with_table = 0;
  for (int64_t batch = 0; batch < 4; ++batch) {
    std::vector<std::vector<Cell>> cells{std::vector<Cell>(400, 0), std::vector<Cell>(400, 0), {}, std::vector<Cell>(400, 5), std::vector<Cell>(400, 1)};
    for (int64_t r = 0; r < 400; ++r) cells[2].push_back(batch * 1000 + r / 2);  // Too short for runs.
    const auto entries = Entries(memory, texts);
    AccumulateGroups(scratch, plan, Input(memory, {texts, texts}, {entries, entries}, cells), 0, 400, {}, groups);
    with_table += !groups.scratch.small_keys.groups.empty();
    CHECK(groups.size() == static_cast<size_t>(200 * (batch + 1)) && groups.KeyRanges().size() == static_cast<size_t>(batch + 1));
  }
  CHECK(with_table > 0);
}

// One integer column has a table too, for few keys in no order. Keys that rise need no lookup without a filter, and the
// groups of several contexts then need no merge. A table would lose that, even if two rows share each key.
void OneRisingKeyNeedsNoTable() {
  const auto plan = BindGroupBy(BindInput(kSchema), {Col("i")}, {Col("v").Sum().Alias("s")});
  for (const bool rising : {true, false}) for (const bool selected : {false, true}) {
    Memory memory;
    KernelScratch scratch(&memory.resource);
    GroupState groups(&memory.resource, plan, &memory.resource);
    for (int64_t batch = 0; batch < 4; ++batch) {
      std::vector<std::vector<Cell>> cells(5, std::vector<Cell>(400, 1));
      std::vector<uint32_t> rows;
      for (int64_t r = 0; r < 400; ++r) {
        // Without the selection, each tenth row would fall.
        const bool chosen = !selected || r % 10;
        cells[2][r] = !chosen ? -5 : rising ? batch * 1000 + r / 2 : r * 7919 % 50;
        if (chosen) rows.push_back(static_cast<uint32_t>(r));
      }
      auto input = Input(memory, {Texts{"a", "b"}, Texts{"a", "b"}}, {}, cells);
      input[2].validity = {};
      AccumulateGroups(scratch, plan, input, 0, 400, selected ? Selection(rows) : Selection{}, groups);
    }
    CHECK(groups.scratch.small_keys.groups.empty() == rising);
    CHECK(groups.size() == (rising ? 800 : selected ? 45 : 50));
    CHECK(selected || groups.OrderedKeys().size() == (rising ? 800 : 0));
  }
}

// The rows of one integer key can go back and forth between a hash table and arrays over the range of the keys, which a
// batch with a NULL key ends. The groups have other numbers after that, so a table from before must not be used.
void GroupsGetOtherNumbers() {
  const auto plan = BindGroupBy(BindInput(kSchema), {Col("i")}, {CountRows().Alias("c")});
  Memory memory;
  KernelScratch scratch(&memory.resource);
  GroupState groups(&memory.resource, plan, &memory.resource);
  std::map<std::string, Int128> expected;
  // As a pipeline does: the arrays first, and the lookup if they do not take the batch.
  const auto add = [&](const std::vector<Cell>& keys, bool nulls) {
    const std::vector<Cell> none(keys.size()), ones(keys.size(), 1);
    auto input = Input(memory, {Texts{"a"}, Texts{"a"}}, {}, {none, none, keys, ones, ones});
    if (!nulls) input[2].validity = {};
    for (const auto& key : keys) ++expected[key ? std::to_string(*key) : "NULL"];
    if (groups.AccumulateDense(input, 0, keys.size(), {}, 64 << 20, 1)) return true;
    AccumulateGroups(scratch, plan, input, 0, keys.size(), {}, groups);
    return false;
  };
  const auto few = [](int64_t rows, bool null) {
    std::vector<Cell> keys;
    for (int64_t r = 0; r < rows; ++r) keys.push_back(null && r == 7 ? Cell{} : Cell{40 - r * 7919 % 41});
    return keys;
  };
  // Two keys far apart refuse the arrays. The next batches have few keys, which come again and get a table.
  CHECK(!add({1'000'000, 0}, false));
  for (int batch = 0; batch < 3; ++batch) CHECK(!add(few(1000, false), false));
  CHECK(!groups.scratch.small_keys.groups.empty());
  // So many keys fill the range, and the arrays start with the groups of the hash table.
  std::vector<Cell> many;
  for (int64_t r = 0; r < 60'000; ++r) many.push_back(r * 7919 % 60'000 * 16);
  CHECK(add(many, false) && groups.DistinctWords());
  CHECK(!add({int64_t{1} << 40, 3}, false) && !groups.DistinctWords());
  // Only keys that had a place in the table, and then a NULL among them.
  CHECK(!add(few(1000, false), true) && !add(few(1000, true), true));
  std::map<std::string, Int128> counts;
  for (const auto& [key, values] : Result(memory, plan, groups)) counts[key.front()] = values.front();
  CHECK(counts == expected);
}

// A batch whose runs have three rows on average, the shortest that are looked up once. The first rows of the runs and
// their groups then lie closest together in one array. Every row must get the group with its own keys, from the
// smallest batch to the largest, with a selection and with dictionaries.
void ShortestRunsInEveryBatch() {
  const auto i = Col("i"), j = Col("j"), wide = i.Multiply(Lit(int64_t{1} << 30));
  const std::vector<Expr> shapes[] = {{Col("s"), Col("u"), j}, {Col("s"), i}, {wide, Col("s")}, {j, wide}, {wide}, {i, j, Col("u")}};
  const Texts letters{"a", "bb", "a long text that needs an entry", "d", "e"};
  struct Batch { size_t shape, rows; bool coded, some; };
  std::vector<Batch> batches;
  for (size_t shape = 0; shape < std::size(shapes); ++shape)
    for (const size_t rows : {64, 1023, 1024})
      for (const int kind : {0, 1, 2, 3}) batches.push_back({shape, rows, kind % 2 == 1, kind >= 2});
  for (const bool some : {false, true}) batches.push_back({1, 32'768, true, some});
  for (const auto& [shape, rows, coded, some] : batches) {
    const auto& keys = shapes[shape];
    Memory memory;
    KernelScratch scratch(&memory.resource);
    const auto plan = BindGroupBy(BindInput(kSchema), keys, {CountRows().Alias("c")});
    GroupState groups(&memory.resource, plan, &memory.resource);
    const auto entries = coded ? Entries(memory, letters) : nullptr;
    // Each 1,024 rows are searched by themselves, and one run more would be too many.
    std::vector<std::vector<Cell>> cells(5);
    std::vector<uint32_t> odd;
    for (size_t r = 0; r < rows; ++r) {
      const size_t tile = std::min<size_t>(1024, rows - r / 1024 * 1024);
      const auto run = int64_t(r / 1024 * 341 + std::min<size_t>(r % 1024 / 3, tile / 3 - 1));
      const std::vector<Cell> row{run % 7 ? Cell{run % 5} : Cell{}, run / 5 % 5, run % 11 ? Cell{run} : Cell{}, run % 3, 1};
      // With a selection there are other rows between those of a run.
      for (size_t c = 0; c < 5; ++c) {
        if (some) cells[c].push_back(c < 2 ? Cell{r % 5} : Cell{-1 - int64_t(r)});
        cells[c].push_back(row[c]);
      }
      odd.push_back(static_cast<uint32_t>(2 * r + 1));
    }
    const auto input = Input(memory, {letters, letters}, {entries, entries}, cells);
    const auto selection = some ? Selection(odd) : Selection{};
    // Two keys are searched from the second batch on.
    for (int batch = 0; batch < 2; ++batch) {
      AccumulateGroups(scratch, plan, input, 0, cells[0].size(), selection, groups);
      std::map<std::vector<Cell>, uint32_t> group_of;
      std::map<uint32_t, uint64_t> counts;
      for (size_t n = 0; n < rows; ++n) {
        const size_t r = some ? odd[n] : n;
        std::vector<Cell> key;
        for (size_t c = 0; c < 4; ++c) {
          const bool used = std::ranges::any_of(plan.keys, [&](const auto& k) {
            bool reads = false;
            VisitColumnRefs(*k, [&](size_t column) { reads |= column == c; });
            return reads;
          });
          if (used) key.push_back(cells[c][r]);
        }
        const auto id = groups.scratch.ids[n];
        CHECK(group_of.try_emplace(key, id).first->second == id);
        ++counts[id];
      }
      // Different keys have different groups, and nothing else was counted.
      CHECK(counts.size() == group_of.size() && groups.size() == group_of.size());
      for (const auto& [id, count] : counts) CHECK(groups.accumulators()[id].count == count * (batch + 1));
    }
    CHECK(groups.scratch.run_gauge.Look());  // The runs were long enough. Else the next batch would go without a look.
  }
}
}  // namespace

int main() {
  try {
    RUN(EveryWayFindsTheSameGroups());
    RUN(EndsOfTheIntegers());
    RUN(TablesThatDoNotPay());
    RUN(FewCombinationsTakeLittleMemory());
    RUN(CombinationsThatDoNotRepeat());
    RUN(FewRowsOfLargeDictionaries());
    RUN(OneTableForTwoRanges());
    RUN(ManyDictionaries());
    RUN(SortedKeysKeepTheirRanges());
    RUN(OneRisingKeyNeedsNoTable());
    RUN(GroupsGetOtherNumbers());
    RUN(ShortestRunsInEveryBatch());
  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
  }
}
