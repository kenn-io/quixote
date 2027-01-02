// SPDX-License-Identifier: MIT
#include <algorithm>
#include <cstring>
#include <iostream>
#include <string>
#include <vector>

#include "batch.h"
#include "check.h"
#include "memory.h"
#include "nested_copy.h"
#include "quixote/error.h"
#include "runtime.h"
#include "runtime_factory.h"

using namespace quixote;
using namespace quixote::detail;

namespace {
template <class T>
Buffer Values(const std::shared_ptr<QueryBudget>& budget, const std::vector<T>& values) {
  auto out = MutableBuffer::Allocate(budget, values.size() * sizeof(T));
  if (!values.empty()) std::memcpy(out.data(), values.data(), out.size());
  return std::move(out).Freeze();
}

template <class T>
std::vector<T> Read(const Buffer& buffer, size_t count) {
  CHECK(buffer.size() >= count * sizeof(T));
  std::vector<T> out(count);
  if (count) std::memcpy(out.data(), buffer.data(), count * sizeof(T));
  return out;
}

Column ListOf(const std::shared_ptr<QueryBudget>& budget, const Type& type, Column elements, uint64_t count,
              const std::vector<int32_t>& offsets, Buffer validity = {}) {
  Column out;
  out.validity = std::move(validity);
  out.offsets = Values(budget, offsets);
  out.children = NestedColumns::Make(budget, type, count, [&](size_t) { return elements; });
  return out;
}

template <class F>
void Throws(ErrorCode code, const std::string& text, const F& run) {
  try {
    run();
  } catch (const EngineError& error) {
    CHECK(error.code() == code);
    CHECK(std::string(error.what()).find(text) != std::string::npos);
    return;
  }
  CHECK(!"an error is missing");
}

struct Fixture {
  explicit Fixture(uint64_t limit = 64 << 20)
      : ledger(std::make_shared<MemoryLedger>()), source(std::make_shared<QueryBudget>(ledger, 64 << 20)),
        budget(std::make_shared<QueryBudget>(ledger, limit)) {}
  std::shared_ptr<MemoryLedger> ledger;
  std::shared_ptr<QueryBudget> source, budget;
};

void CopiesOnlyWhatRowsHold() {
  Fixture f;
  const auto type = Type::List(Type::Int64);
  // Rows [7], null, [], [8, 9]. The null has the elements 100 and 101, and the elements start at the second
  // value.
  Column elements(Values<int64_t>(f.source, {-1, 7, 100, 101, 8, 9}));
  elements.offset = 1;
  const auto lists = ListOf(f.source, type, elements, 5, {0, 1, 3, 3, 5}, Values<uint8_t>(f.source, {0b1101}));
  const std::vector<uint32_t> rows{3, 1, 0, 1, 2, 3, 3};
  const auto out = GatherNested(f.budget, type, lists, rows);
  CHECK((Read<int32_t>(out.offsets, 8) == std::vector<int32_t>{0, 2, 2, 3, 3, 3, 5, 7}));
  CHECK((Read<uint8_t>(out.validity, 1) == std::vector<uint8_t>{0b1110101}));
  CHECK(out.children->length == 7);
  const auto& copied = out.children->columns.front();
  CHECK(copied.validity.size() == 0);
  CHECK((Read<int64_t>(copied.values, 7) == std::vector<int64_t>{8, 9, 7, 8, 9, 8, 9}));
  // The copy is charged to its own query and the source is as before.
  CHECK(out.offsets.ChargedTo(*f.budget) && copied.values.ChargedTo(*f.budget));
  CHECK((Read<int64_t>(elements.values, 6) == std::vector<int64_t>{-1, 7, 100, 101, 8, 9}));
  CHECK(!elements.values.ChargedTo(*f.budget));
}

void MixesColumnsAndNulls() {
  Fixture f;
  const auto type = Type::List(Type::Boolean);
  // A bitmap that starts inside a byte, on both sides.
  const std::vector<uint8_t> bits{0b10110010, 0b01011101, 0b11100101};
  Column elements(Values(f.source, bits));
  elements.offset = 3;
  const auto a = ListOf(f.source, type, elements, 21, {0, 1, 20});
  const auto b = ListOf(f.source, type, elements, 21, {5, 9});
  BudgetResource resource(f.budget);
  std::pmr::vector<ColumnRun> runs(&resource);
  AddRow(runs, &a, 0);
  AddRow(runs, nullptr, 0);
  AddRow(runs, nullptr, 0);
  AddRow(runs, &b, 0);
  AddRow(runs, &a, 0);
  AddRow(runs, &a, 1);
  CHECK(runs.size() == 4);
  const auto out = CopyRuns(f.budget, type, runs, 6);
  CHECK((Read<int32_t>(out.offsets, 7) == std::vector<int32_t>{0, 1, 1, 1, 5, 6, 25}));
  CHECK((Read<uint8_t>(out.validity, 1) == std::vector<uint8_t>{0b111001}));
  std::vector<size_t> from{0, 5, 6, 7, 8, 0};
  for (size_t i = 1; i < 20; ++i) from.push_back(i);
  const auto copied = Read<uint8_t>(out.children->columns.front().values, 4);
  for (size_t i = 0; i < from.size(); ++i)
    CHECK((copied[i / 8] >> i % 8 & 1) == (bits[(from[i] + 3) / 8] >> (from[i] + 3) % 8 & 1));
}

void CopiesAListLongerThanARun() {
  Fixture f;
  const auto type = Type::List(Type::Int8);
  std::vector<int8_t> values(2 * kRunRows + 3);
  for (size_t i = 0; i < values.size(); ++i) values[i] = static_cast<int8_t>(i % 113);
  const auto size = static_cast<int32_t>(values.size());
  const auto lists = ListOf(f.source, type, Column(Values(f.source, values)), values.size(), {0, 1, size});
  const auto out = GatherNested(f.budget, type, lists, std::vector<uint32_t>{1, 0});
  std::rotate(values.begin(), values.begin() + 1, values.end());
  CHECK(Read<int8_t>(out.children->columns.front().values, values.size()) == values);
  BudgetResource resource(f.budget);
  std::pmr::vector<ColumnRun> runs(&resource);
  AddRun(runs, {&lists, 5, 2 * kRunRows + 3});
  AddRun(runs, {&lists, 2 * kRunRows + 8, 1});
  CHECK(runs.size() == 3 && runs[1].begin == kRunRows + 5 && runs[1].count == kRunRows);
  CHECK(runs[2].begin == 2 * kRunRows + 5 && runs[2].count == 4);
}

void HidesWhatANullStructHas() {
  Fixture f;
  // The first struct is null, with a list of two elements, a text and a number in storage.
  const auto type = Type::Struct({{"l", Type::List(Type::Int64)}, {"t", Type::Utf8, false}, {"n", Type::Int16}});
  const auto lists = ListOf(f.source, type.fields()[0].type, Column(Values<int64_t>(f.source, {7, 8, 9})), 3, {0, 2, 3});
  Column text(Values<char>(f.source, {'a', 'b', 'c'}));
  text.offsets = Values<int32_t>(f.source, {0, 2, 3});
  Column rows;
  rows.validity = Values<uint8_t>(f.source, {0b10});
  rows.children = NestedColumns::Make(f.source, type, 2, [&](size_t i) {
    return i == 0 ? lists : i == 1 ? text : Column(Values<int16_t>(f.source, {5, 6}));
  });
  const auto out = GatherNested(f.budget, type, rows, std::vector<uint32_t>{0, 1, 0, 0});
  CHECK((Read<uint8_t>(out.validity, 1) == std::vector<uint8_t>{0b0010}));
  const auto& fields = out.children->columns;
  CHECK((Read<int32_t>(fields[0].offsets, 5) == std::vector<int32_t>{0, 0, 1, 1, 1}));
  CHECK(fields[0].children->length == 1);
  CHECK((Read<int64_t>(fields[0].children->columns.front().values, 1) == std::vector<int64_t>{9}));
  CHECK((Read<int32_t>(fields[1].offsets, 5) == std::vector<int32_t>{0, 0, 1, 1, 1}));
  CHECK((Read<char>(fields[1].values, 1) == std::vector<char>{'c'}) && fields[1].values.size() == 1);
  CHECK((Read<int16_t>(fields[2].values, 4) == std::vector<int16_t>{0, 6, 0, 0}));
  // A field that may be null has the nulls of its struct, one that may not has none.
  CHECK((Read<uint8_t>(fields[2].validity, 1) == std::vector<uint8_t>{0b0010}));
  CHECK(!fields[1].validity.size());
}

void TakesTheSchemaOfATable() {
  Fixture f;
  const auto row = [](Field item) { return Type::Struct({{"l", Type::List(std::move(item))}, {"n", Type::Int16}}); };
  const Schema loose{{{"a", row({"item", Type::Int64}), true, {{"unit", "m"}}}, {"b", Type::Int16}}, {{"by", "host"}}};
  const Schema strict{{{"a", row({"element", Type::Int64, false})}}, {}};
  // The second struct is null, and so is the element that it has in storage.
  Column elements(Values<int64_t>(f.source, {7, 8, 9}), Values<uint8_t>(f.source, {0b101}));
  const auto lists = ListOf(f.source, loose.fields[0].type.fields()[0].type, elements, 3, {0, 1, 2, 3});
  const Column numbers(Values<int16_t>(f.source, {4, 5, 6}));
  Column rows;
  rows.validity = Values<uint8_t>(f.source, {0b101});
  rows.children = NestedColumns::Make(f.source, loose.fields[0].type, 3, [&](size_t i) { return i ? numbers : lists; });
  const auto table_of = [&](const Column& column) {
    const std::vector<Column> columns{column, numbers};
    return Table::FromBatches(loose, {MakeBatch(f.source, loose, 3, columns)});
  };
  const auto out = WithSchema(table_of(rows), strict);
  CHECK(out.schema() == strict && out.num_rows() == 3 && out.batches()[0].schema() == strict);
  const auto& column = Columns(out.batches()[0]).front();
  CHECK(column.children->type == strict.fields[0].type);
  CHECK(column.children->columns[0].children->type == strict.fields[0].type.fields()[0].type);
  CHECK(column.children->columns[0].children->columns[0].values.data() == elements.values.data());
  // Without the null struct its element is a row of the table.
  auto shown = rows;
  shown.validity = {};
  Throws(ErrorCode::Invalid, "non-nullable field contains nulls", [&] { WithSchema(table_of(shown), strict); });

  const auto fits = [&](Type type) { return SameColumns({{{"a", std::move(type)}}, {}}, strict); };
  CHECK(fits(row({"item", Type::Int64})) && !fits(row({"item", Type::Int32})) && !fits(Type::Int64));
  CHECK(!fits(Type::Struct({{"l", Type::List(Type::Int64)}, {"m", Type::Int16}})));
  CHECK(!fits(Type::Struct({{"l", Type::List(Type::Int64)}})) && !SameColumns(loose, strict));
  CHECK(!SameColumns({{{"a", Type::Map(Type::Utf8, Type::Int64, true)}}, {}}, {{{"a", Type::Map(Type::Utf8, Type::Int64)}}, {}}));
  Throws(ErrorCode::Type, "batch schema differs from table", [&] { WithSchema(out, loose); });
}

// Large texts of more than 2 GiB become several batches for a table whose offsets have 32 bits. The texts stay where they are:
// nothing here could read them, because only their first byte is there.
void DividesWhatOffsetsOf32BitsCannotCount() {
  Fixture f;
  constexpr int64_t gib = int64_t{1} << 30;
  const auto owner = std::make_shared<std::byte>();
  const auto texts = Buffer::Import(f.ledger, owner, {owner.get(), static_cast<size_t>(6 * gib)});
  const auto split = [&](const Type& to, const Type& from, const Column& column, uint64_t rows) {
    const Schema source{{{"a", from}}, {}};
    return WithSchema(Table::FromBatches(source, {MakeBatch(f.source, source, rows, std::span(&column, 1))}), {{{"a", to}}, {}});
  };
  const auto sizes = [](const Table& table) {
    std::vector<uint64_t> out;
    for (const auto& batch : table.batches()) out.push_back(batch.num_rows());
    return out;
  };
  // The first row is not part of the column. The third of the others is null.
  const Column large(texts, Values<uint8_t>(f.source, {0b110111}), 1, 0, Values<int64_t>(f.source, {0, 5, gib, 2 * gib, 2 * gib, 4 * gib, 6 * gib - 7}), 8);
  const auto expect_error = [&](const Type& to, const Type& from, const Column& column, uint64_t rows) {
    Throws(ErrorCode::ResourceLimit, "a value is too large for 32-bit offsets", [&] { split(to, from, column, rows); });
  };
  expect_error(Type::Utf8, Type::LargeUtf8(), large, 5);
  const auto out = split(Type::Utf8, Type::LargeUtf8(), large, 3);
  CHECK((sizes(out) == std::vector<uint64_t>{3}));
  auto last = large;
  last.offsets = Values<int64_t>(f.source, {0, 5, gib, 2 * gib, 2 * gib, 3 * gib, 5 * gib - 1});
  const auto parts = split(Type::Utf8, Type::LargeUtf8(), last, 5);
  CHECK((sizes(parts) == std::vector<uint64_t>{3, 1, 1}));
  const auto column = [](const Table& table, size_t batch) { return Columns(table.batches()[batch])[0]; };
  CHECK((Read<int32_t>(column(parts, 0).offsets, 4) == std::vector<int32_t>{0, gib - 5, 2 * gib - 5, 2 * gib - 5}));
  CHECK((Read<int32_t>(column(parts, 2).offsets, 2) == std::vector<int32_t>{0, INT32_MAX}));
  CHECK(column(parts, 0).values.data() == texts.data() + 5 && column(parts, 2).values.data() == texts.data() + 3 * gib);
  CHECK((Read<uint8_t>(column(parts, 0).validity, 1)[0] & 7) == 0b011);
  // The same texts inside a struct, and as the items of lists: two in each of the first two, and one in the last.
  const auto pair = [](const Type& text) { return Type::Struct({{"t", text}}); };
  Column rows;
  rows.offset = 1;
  auto whole = last;
  whole.offset = 0;
  rows.children = NestedColumns::Make(f.source, pair(Type::LargeUtf8()), 6, [&](size_t) { return whole; });
  CHECK((sizes(split(pair(Type::Utf8), pair(Type::LargeUtf8()), rows, 5)) == std::vector<uint64_t>{3, 1, 1}));
  const auto from = Type::List(Type::LargeUtf8()), to = Type::List(Type::Utf8);
  const auto lists = split(to, from, ListOf(f.source, from, last, 5, {0, 2, 4, 5}), 3);
  CHECK((sizes(lists) == std::vector<uint64_t>{1, 1, 1}));
  CHECK((Read<int32_t>(column(lists, 1).offsets, 2) == std::vector<int32_t>{0, 2}));
  CHECK((Read<int32_t>(column(lists, 1).children->columns[0].offsets, 3) == std::vector<int32_t>{0, 0, gib}));
}

// Columns without anything inside are searched 64 rows at a time, in whatever row they begin.
void FindsEachNullOfARequiredColumn() {
  Fixture f;
  constexpr uint64_t stored = 208;
  const Schema required{{{"a", Type::Int8, false}}, {}}, inside{{{"s", Type::Struct({{"a", Type::Int8, false}})}}, {}};
  const auto values = Values(f.source, std::vector<int8_t>(stored, 1));
  for (const uint64_t begin : {0, 3, 8, 64}) {
    for (const uint64_t rows : {0, 1, 7, 64, 70, 130}) {
      for (uint64_t null = 0; null < stored; ++null) {
        std::vector<uint8_t> bits(stored / 8, 0xff);
        bits[null / 8] &= static_cast<uint8_t>(~(1 << null % 8));
        const Column column(values, Values(f.source, bits), begin);
        Column outer;
        outer.offset = begin;
        outer.children = NestedColumns::Make(f.source, inside.fields[0].type, stored, [&](size_t) { return Column(values, column.validity); });
        for (const auto& [schema, one] : {std::pair{required, column}, std::pair{inside, outer}}) {
          const auto make = [&] { MakeBatch(f.source, schema, rows, std::span(&one, 1)); };
          if (null >= begin && null < begin + rows) Throws(ErrorCode::Invalid, "non-nullable field contains nulls", make);
          else make();
        }
      }
    }
  }
}

void StopsAtTheLimits() {
  constexpr int32_t kLong = 1 << 20;
  Fixture f(16 << 20);
  const auto type = Type::List(Type::Int32);
  const auto lists = ListOf(f.source, type, Column(Values(f.source, std::vector<int32_t>(kLong, 5))), kLong, {0, kLong});
  // Neither failure copies elements: one has too many for the offsets, the other for the memory.
  Throws(ErrorCode::ResourceLimit, "list exceeds 32-bit offsets",
         [&] { GatherNested(f.budget, type, lists, std::vector<uint32_t>(2048, 0)); });
  Throws(ErrorCode::ResourceLimit, "", [&] { GatherNested(f.budget, type, lists, std::vector<uint32_t>(4, 0)); });

  const auto texts = Type::List(Type::Utf8);
  Column text(Values(f.source, std::vector<char>(kLong, 'x')));
  text.offsets = Values<int32_t>(f.source, {0, kLong});
  const auto strings = ListOf(f.source, texts, text, 1, {0, 1});
  Throws(ErrorCode::ResourceLimit, "byte data exceeds 32-bit offsets",
         [&] { GatherNested(f.budget, texts, strings, std::vector<uint32_t>(2048, 0)); });

  // Rows that are no neighbours need memory for their positions, also without any element.
  const auto empty = ListOf(f.source, type, Column(Values<int32_t>(f.source, {})), 0, {0, 0, 0, 0});
  std::vector<uint32_t> apart(1 << 20);
  for (size_t i = 0; i < apart.size(); ++i) apart[i] = i % 2 * 2;
  Throws(ErrorCode::ResourceLimit, "", [&] { GatherNested(f.budget, type, empty, apart); });
  CHECK(GatherNested(f.budget, type, lists, std::vector<uint32_t>(2, 0)).children->length == 2 * kLong);
}

void StopsWithItsQuery() {
  Fixture f;
  const auto type = Type::Struct({{"n", Type::List(Type::Int16)}, {"s", Type::Utf8}});
  const auto numbers = ListOf(f.source, type.fields()[0].type, Column(Values<int16_t>(f.source, {1, 2, 3})), 3, {0, 1, 3});
  Column text(Values<char>(f.source, {'a', 'b'}));
  text.offsets = Values<int32_t>(f.source, {0, 1, 2});
  Column rows;
  rows.children = NestedColumns::Make(f.source, type, 2, [&](size_t i) { return i ? text : numbers; });
  const std::vector<uint32_t> both{1, 0};
  auto runtime = MakeTestRuntime({1, 1, 8 << 20});
  Session session(runtime, 4 << 20);
  bool checked = false;
  auto run = RuntimeAccess::Start(session, [&](QueryState& query, std::size_t) {
    CHECK(GatherNested(query.budget(), type, rows, both, &query).children->length == 2);
    query.Cancel();
    Throws(ErrorCode::Cancelled, "copy of nested values cancelled",
           [&] { GatherNested(query.budget(), type, rows, both, &query); });
    checked = true;
    return InvokeResult::Finished;
  });
  Throws(ErrorCode::Cancelled, "", [&] { run->Wait(); });
  CHECK(checked);
}
}  // namespace

int main() {
  try {
    CopiesOnlyWhatRowsHold();
    MixesColumnsAndNulls();
    CopiesAListLongerThanARun();
    HidesWhatANullStructHas();
    TakesTheSchemaOfATable();
    DividesWhatOffsetsOf32BitsCannotCount();
    FindsEachNullOfARequiredColumn();
    StopsAtTheLimits();
    StopsWithItsQuery();
  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
  }
}
