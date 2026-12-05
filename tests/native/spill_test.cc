// SPDX-License-Identifier: MIT
#include "spill.h"
#include "utf8.h"
#include "check.h"

#include <array>
#include <cstdlib>
#include <iostream>
#include "test_platform.h"

using namespace quixote;
using namespace quixote::detail;

namespace {
void CheckFixedWidths(const std::shared_ptr<MemoryLedger>& ledger,
                      const std::shared_ptr<QueryBudget>& budget) {
  const auto decimal = Type::Decimal128(16, 2);
  Schema schema{{{"i32", Type::Int32}, {"i64", Type::Int64}, {"double", Type::Float64},
                 {"date", Type::Date32}, {"naive", Type::TimestampUs()}, {"utc", Type::TimestampUtc()},
                 {"decimal", decimal}, {"short_decimal", decimal}, {"long_decimal", decimal}}};
  const std::array<uint64_t, 8> words{0, 0x7ff8000000001234ULL, 0x8000000000000000ULL,
                                      17, 19, UINT64_MAX, 31, 37};
  auto values = Buffer::Copy(budget, std::as_bytes(std::span(words)));
  const std::array bits{std::byte{0x06}};
  auto validity = Buffer::Copy(budget, bits);
  std::array<Column, 9> columns;
  columns.fill({values, validity, 1});
  columns[7].value_width = 4;
  columns[8].value_width = 8;
  SpillFile file(ledger);
  SpillWriter::Write(file, MakeSinkBatch(budget, schema, 3, columns), budget);
  auto output = SpillReader{}.Next(file, schema, budget);
  CHECK(output && output->schema() == schema && output->num_rows() == 3);
  for (size_t c = 0; c < columns.size(); ++c) {
    const auto& column = Columns(*output)[c];
    CHECK(column.offset == 0 && column.value_width == columns[c].value_width);
    const auto width = column.value_width ? column.value_width : ValueBitWidth(schema.fields[c].type)/8;
    CHECK(column.values.size() == 3 * width);
    CHECK(std::memcmp(column.values.data(), values.data() + width, 3 * width) == 0);
    CHECK((uint8_t(column.validity.data()[0]) & 7) == 3);
  }
}
}  // namespace

int main() {
  try {
    auto ledger = std::make_shared<MemoryLedger>();
    auto path = std::filesystem::canonical(std::filesystem::temp_directory_path()) / "quixote-spill-test-XXXXXX";
    auto name = path.string();
    CHECK(mkdtemp(name.data()));
    ledger->spill = std::make_shared<SpillDirectory>(name);
    auto budget = std::make_shared<QueryBudget>(ledger, 64 * 1024);
    CheckFixedWidths(ledger, budget);
    Schema schema{{{"flag", Type::Boolean}, {"payload", Type::Binary()}}};
    const std::array bits{std::byte{0xa6}, std::byte{0x01}};
    auto flags = Buffer::Copy(budget, bits);
    std::array columns{Column{flags, flags, 2}, MakeStrings(budget, 9, 4, [](size_t i) -> StringValue {
      if (i % 3 == 1) return {};
      return i % 3 ? std::string_view("\0\xff", 2) : std::string_view{};
    })};
    columns[1].offset = 2;
    auto input = MakeBatch(budget, schema, 7, columns);
    auto empty = MakeBatch(budget, schema, 0, columns);
    {
      SpillFile file(ledger);
      SpillWriter::Write(file, empty, budget);
      SpillWriter::Write(file, input, budget);
      CHECK(std::filesystem::is_empty(name));
      SpillReader reader;
      CHECK(reader.Next(file, schema, budget)->num_rows() == 0);
      auto result = reader.Next(file, schema, budget);
      CHECK(result && result->num_rows() == 7);
      auto output = Columns(*result);
      CHECK(output[0].offset == 0 && output[1].offset == 0);
      CHECK((uint8_t(output[0].values.data()[0]) & 127) == (0x1a6 >> 2));
      CHECK(output[0].validity.data()[0] == output[0].values.data()[0]);
      for (size_t i = 0; i < 7; ++i)
        CHECK(StringAt(output[1], i) == StringAt(columns[1], i));
      CHECK(!reader.Next(file, schema, budget));
      // Corrupt the magic, the last payload byte, and the stored checksum.
      for (const auto index : {uint64_t{0}, file.size() - 9, file.size() - 1}) {
        SpillFile corrupt(ledger);
        auto data = MutableBuffer::Allocate(budget, file.size());
        file.Read(0, {data.data(), data.size()});
        data.data()[index] ^= std::byte{1};
        corrupt.Append({data.data(), data.size()});
        SpillReader check;
        try {
          while (check.Next(corrupt, schema, budget)) {}
          CHECK(false);
        } catch (const EngineError& error) { CHECK(error.code() == ErrorCode::IO); }
      }
      const auto size = file.size();
      ledger->max_spill_bytes = size + 1;
      try {
        file.Append(bits);
        CHECK(false);
      } catch (const EngineError& error) { CHECK(error.code() == ErrorCode::ResourceLimit); }
      file.Append(std::span(bits).first(1));
      try {
        reader.Next(file, schema, budget);
        CHECK(false);
      } catch (const EngineError& error) { CHECK(error.code() == ErrorCode::IO); }
      CHECK(ledger->stats().spilled_bytes == size+1);
    }
    CHECK(ledger->stats().spilled_bytes == 0);
    CHECK(ledger->stats().peak_spilled_bytes > 0);
    CHECK(ledger->stats().peak_spilled_bytes < ledger->stats().total_spilled_bytes);
    CHECK(std::filesystem::remove(name));
    // The runtime still owns the open directory, but it can no longer create a file.
    try {
      SpillFile missing(ledger);
      CHECK(false);
    } catch (const EngineError& error) { CHECK(error.code() == ErrorCode::IO); }
  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
  }
}
