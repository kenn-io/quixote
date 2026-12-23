// SPDX-License-Identifier: MIT
#include "check.h"
#include "array_fixture.h"
#include "parquet/write_metadata.h"
#include "quixote/parquet.h"
#include "runtime_factory.h"
#include "test_platform.h"
#include "utf8.h"
#include "utf8_check.h"
#include <algorithm>
#include <array>
#include <filesystem>
#include <memory>
#include <memory_resource>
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
            .Select({Col("id").Min(), Col("id").Max()}).Collect({.profile = true});
        CHECK(Values(result) == (std::vector<Cell>{group * 128}) && Values(result, 1) == (std::vector<Cell>{group * 128 + 127}));
        const auto profile = result.profile();
        const auto op = std::ranges::find(profile->operators, "ParquetScan", &OperatorProfile::name);
        CHECK(op != profile->operators.end() && op->row_groups_total == 16 && op->row_groups_pruned == 15);
      }
    }
  }
}
}

int main() {
  CutByteBounds();
  BoundsOutliveTheirGroups();
}
