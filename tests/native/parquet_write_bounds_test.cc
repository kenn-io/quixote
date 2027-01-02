// SPDX-License-Identifier: MIT
#include "check.h"
#include "array_fixture.h"
#include "parquet/file.h"
#include "parquet/write_metadata.h"
#include "pipeline.h"
#include "query.h"
#include "quixote/parquet.h"
#include "runtime_factory.h"
#include "test_platform.h"
#include "utf8.h"
#include "utf8_check.h"
#include <algorithm>
#include <array>
#include <bit>
#include <filesystem>
#include <memory>
#include <memory_resource>
#include <random>
#include <string>
#include <string_view>
#include <vector>

using namespace quixote;
using namespace quixote::detail;
using namespace quixote::detail::parquet_write;

namespace {
// A bound of a cut value must still enclose it, and a text bound must stay valid UTF-8.
void CutByteBounds() {
  const std::string_view units[]{"a", "~", "\x7f", "\xc2\x80", "\xc2\xbf", "\xc3\xa9", "\xdf\xbf", "\xe0\xa0\x80",
                                 "\xed\x9f\xbf", "\xee\x80\x80", "\xef\xbf\xbf", "\xf0\x90\x80\x80", "\xf4\x8f\xbf\xbf"};
  auto check = [](Type type, const std::string& value) {
    std::pmr::string out = "other bounds";
    const auto bounds = AppendByteBounds(out, type, value, value);
    CHECK(out.starts_with("other bounds") && bounds.has_lower);
    const auto low = bounds.Lower(out);
    CHECK(low.size() <= 256 && low <= value && bounds.lower_exact == (low == value));
    if (bounds.has_upper) {
      const auto high = bounds.Upper(out);
      CHECK(high.size() <= 256 && high >= value && bounds.upper_exact == (high == value));
    }
    CHECK(bounds.lower_exact == (value.size() <= 256) && bounds.upper_exact == bounds.lower_exact);
    if (type.is_text())
      for (auto text : {low, bounds.has_upper ? bounds.Upper(out) : std::string_view{}})
        CHECK(ValidUtf8(reinterpret_cast<const uint8_t*>(text.data()), text.size()));
    return bounds.has_upper;
  };
  for (auto first : units)
    for (auto rest : units)
      for (size_t start : {0, 1, 2, 3, 250, 253, 254, 255, 256})
        for (size_t size : {255, 256, 257, 260, 600}) {
          std::string value;
          while (value.size() < start) value += first;
          while (value.size() < size) value += rest;
          for (auto type : {Type::Utf8, Type::LargeUtf8(), Type::Binary()}) check(type, value);
        }
  CHECK(check(Type::Binary(), std::string(300, '\xfe')) && !check(Type::Binary(), std::string(300, '\xff')));
  CHECK(check(Type::Binary(), std::string(256, '\xff')) && check(Type::Binary(), std::string(400, '\0')));
}

// Text that only the row group in the writer owns, as nothing else keeps the
// batches of a projection or a scan. The writer takes a group at a time from a
// projection. From a plain scan it encodes two groups at once.
void BoundsOutliveTheirGroups() {
  const auto dir = MakeTestDirectory("quixote-write-bounds");
  struct Cleanup { std::filesystem::path path; ~Cleanup() { std::filesystem::remove_all(path); } } cleanup{dir};
  const auto path = (dir / "text.parquet").string();
  constexpr size_t rows = 64, batches = 32;
  const Schema schema{{{"id", Type::Int64, false, {}}, {"a", Type::Utf8}, {"b", Type::Utf8}}, {}};
  auto name = [](size_t row) { return std::string(row % 3 ? 20 : 300, char('a' + row / 128)) + std::to_string(1000 + row % 1000); };
  std::vector<Batch> input;
  for (size_t b = 0; b < batches; ++b) {
    auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 1 << 20);
    std::vector<Cell> ids;
    std::vector<std::string> names;
    for (size_t r = 0; r < rows; ++r) {
      ids.push_back(b * rows + r);
      names.push_back(name(b * rows + r));
    }
    const Schema numbers{{schema.fields[0]}, {}};
    const auto text = MakeStrings(budget, rows, 4, [&](size_t r) -> StringValue { return names[r]; });
    std::array columns{Columns(FixtureBatch(numbers, {ids}))[0], text, text};
    input.push_back(MakeBatch(budget, schema, rows, columns));
  }
  // Two groups overlap only if the grant covers the worst case of both.
  auto runtime = MakeTestRuntime({4, 2, 512 << 20});
  Session session(runtime, 256 << 20);
  auto query = session.FromTable(Table::FromBatches(schema, input))
      .Select({Col("id"), Col("a").Upper().Alias("a"), Col("b").Upper().Alias("b")});
  const auto copy = (dir / "copy.parquet").string();
  WriteParquet(query, path, {.row_group_rows=128, .page_rows=16}, {.max_contexts=4});
  WriteParquet(ScanParquet(session, path), copy, {.row_group_rows=128, .page_rows=16}, {.max_contexts=4});
  for (const auto& file : {path, copy}) {
    auto scan = ScanParquet(session, file);
    // Each group has one first letter, so its bounds leave one group for each query.
    for (int group = 0; group < 16; ++group) {
      const std::string first(1, char('A' + group)), next(1, char('B' + group));
      for (const char* column : {"a", "b"}) {
        auto result = scan.Filter(Col(column).GreaterEqual(LitUtf8(first)).And(Col(column).Less(LitUtf8(next))))
            // The bounds could answer the first two for the whole group. The sum needs its rows.
            .Select({Col("id").Min(), Col("id").Max(), Col("id").Sum()}).Collect({.profile = true});
        CHECK(Values(result) == (std::vector<Cell>{group * 128}) && Values(result, 1) == (std::vector<Cell>{group * 128 + 127}));
        const auto profile = result.profile();
        const auto op = std::ranges::find(profile->operators, "ParquetScan", &OperatorProfile::name);
        CHECK(op != profile->operators.end() && op->row_groups_total == 16 && op->row_groups_pruned == 15);
      }
    }
  }
}

// The bounds answer a row group that lies inside a range. Threads share the ones at its ends, which have to be read.
void ThreadsShareOnlyGroupsThatAreRead() {
  const auto dir = MakeTestDirectory("quixote-answered-groups");
  struct Cleanup { std::filesystem::path path; ~Cleanup() { std::filesystem::remove_all(path); } } cleanup{dir};
  const auto path = (dir / "t.parquet").string();
  constexpr int64_t rows = 256, group_rows = 64, range_rows = 16;
  const Schema schema{{{"id", Type::Int64, false, {}}, {"x", Type::Int64, true, {}}}, {}};
  std::vector<Cell> ids, values;
  for (int64_t i = 0; i < rows; ++i) {
    ids.push_back(i);
    values.push_back(i % 9 ? Cell{i * 37 % 251} : Cell{});
  }
  Session session(MakeTestRuntime({4, 2, 256 << 20}), 128 << 20);
  WriteParquet(session.FromTable(Table::FromBatches(schema, {FixtureBatch(schema, {ids, values})})), path,
               {.row_group_rows = group_rows, .page_rows = 8});
  for (const auto& [from, to, read] : {std::tuple{20, 256, 1}, {20, 200, 2}, {64, 192, 0}, {0, 256, 0}, {130, 140, 1}}) {
    int64_t count = 0, present = 0;
    Cell least, greatest;
    for (int64_t i = from; i < to; ++i) {
      ++count;
      if (!values[i]) continue;
      ++present;
      least = least ? std::min(*least, *values[i]) : *values[i];
      greatest = greatest ? std::max(*greatest, *values[i]) : *values[i];
    }
    auto plan = parquet_scan::MakeScan(parquet_scan::OpenFile(path), RuntimeAccess::Ledger(RuntimeAccess::Bind(session)), {}, range_rows);
    const auto result = QueryAccess::Make(session, std::make_shared<Input>(plan))
        .Filter(Col("id").GreaterEqual(Lit(int64_t{from})).And(Col("id").Less(Lit(int64_t{to}))))
        .Select({CountRows(), Col("x").Count(), Col("x").Min(), Col("x").Max()}).Collect({.max_contexts = 4, .profile = true});
    CHECK(Values(result) == (std::vector<Cell>{count}) && Values(result, 1) == (std::vector<Cell>{present}));
    CHECK(Values(result, 2) == (std::vector<Cell>{least}) && Values(result, 3) == (std::vector<Cell>{greatest}));
    // The four contexts share the row groups that are left: one alone, or two with two contexts for each.
    const auto profile = result.profile();
    CHECK(std::ranges::count_if(profile->spans, [](const auto& span) { return span.name == "ParquetScan.RowRange"; }) == (read ? 4 : 0));
    const auto op = std::ranges::find(profile->operators, "ParquetScan", &OperatorProfile::name);
    CHECK(op != profile->operators.end() && op->row_groups_total == 4 && op->row_groups_pruned == uint64_t(4 - read));
  }
  // A filter without a column has nothing that statistics could say.
  for (const bool all : {true, false}) {
    const auto counted = ScanParquet(session, path).Filter(Lit(!all).Not()).Select({CountRows()}).Collect();
    CHECK(Values(counted) == (std::vector<Cell>{all ? rows : 0}));
  }
}

// A row group with nothing but empty text has bounds of no bytes. A join on text
// whose build side holds a join must not read them as numbers.
void JoinOnEmptyText() {
  const auto dir = MakeTestDirectory("quixote-empty-bounds");
  struct Cleanup { std::filesystem::path path; ~Cleanup() { std::filesystem::remove_all(path); } } cleanup{dir};
  const auto path = (dir / "text.parquet").string();
  const Schema schema{{{"part", Type::Int64, false, {}}, {"name", Type::Utf8}}, {}};
  constexpr size_t rows = 64;
  auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 1 << 20);
  std::vector<Cell> parts;
  std::vector<std::string> names;
  for (size_t r = 0; r < rows; ++r) {
    parts.push_back(r % 2);
    names.push_back(r < 8 ? "" : std::to_string(100 + r));
  }
  const Schema numbers{{schema.fields[0]}, {}};
  std::array columns{Columns(FixtureBatch(numbers, {parts}))[0],
                     MakeStrings(budget, rows, 1, [&](size_t r) -> StringValue { return names[r]; })};
  auto runtime = MakeTestRuntime({2, 1, 256 << 20});
  Session session(runtime, 128 << 20);
  WriteParquet(session.FromTable(Table::FromBatches(schema, {MakeBatch(budget, schema, rows, columns)})), path,
               {.row_group_rows=8, .page_rows=8});
  const Schema keys{{{"p", Type::Int64, false, {}}}, {}};
  auto build = ScanParquet(session, path).Join(
      session.FromTable(Table::FromBatches(keys, {FixtureBatch(keys, {{0, 1}})})), {"part"}, {"p"});
  auto result = ScanParquet(session, path).Select({Col("name").Alias("key")})
      .Join(build, {"key"}, {"name"}).Select({CountRows()}).Collect();
  // The eight empty names match each other, and every other name itself.
  CHECK(Values(result) == (std::vector<Cell>{8 * 8 + 56}));
}

// From the first pages, the writer guesses how many different values a column has. Two pages have room for these 12,000. With such
// seeds, more of the last values of a page are new than is usual, and that must not look as if there were no end to them.
void DictionaryOfManyValues() {
  const auto dir = MakeTestDirectory("quixote-many-values");
  struct Cleanup { std::filesystem::path path; ~Cleanup() { std::filesystem::remove_all(path); } } cleanup{dir};
  const auto path = (dir / "values.parquet").string();
  const Schema schema{{{"x", Type::Float64, false, {}}}, {}};
  auto runtime = MakeTestRuntime({1, 1, 256 << 20});
  Session session(runtime, 128 << 20);
  for (const uint64_t seed : {30, 317, 571}) {
    std::mt19937_64 random(seed);
    std::vector<Cell> values;
    for (int r = 0; r < 131'072; ++r) values.push_back(std::bit_cast<int64_t>(static_cast<double>(random() % 12'000) / 7));
    WriteParquet(session.FromTable(Table::FromBatches(schema, {FixtureBatch(schema, {values})})), path,
                 {.compression = ParquetCompression::Uncompressed, .overwrite = true});
    // 96,000 bytes for the dictionary and 14 bits for each row. The values take a million bytes.
    CHECK(std::filesystem::file_size(path) < 340'000);
  }
}
}

int main() {
  CutByteBounds();
  BoundsOutliveTheirGroups();
  ThreadsShareOnlyGroupsThatAreRead();
  JoinOnEmptyText();
  DictionaryOfManyValues();
}
