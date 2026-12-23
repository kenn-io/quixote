// SPDX-License-Identifier: MIT
// DELTA_LENGTH_BYTE_ARRAY pages from untrusted files, read through every path
// that decodes their lengths, and text that is not valid UTF-8.
#include "check.h"
#include "parquet/column.h"
#include "quixote/error.h"
#include "quixote/parquet.h"
#include "test_platform.h"
#include "utf8.h"
#include <algorithm>
#include <array>
#include <cstring>
#include <filesystem>
#include <optional>
#include <string>
#include <vector>

using namespace quixote;
using namespace quixote::detail;
using namespace quixote::detail::parquet_scan;

namespace {
void Varint(std::vector<uint8_t>& out, uint64_t value) {
  while (value > 127) { out.push_back((value & 127) | 128); value >>= 7; }
  out.push_back(value);
}

// One uncompressed V1 page of strings, cut to size bytes. Differences of lengths
// are packed in width bits. A set bit of valid marks a row that has a value, if any row is null.
std::vector<uint8_t> StringPage(uint32_t rows, const std::vector<uint32_t>& lengths, std::string_view payload,
                                std::optional<uint8_t> valid = {}, size_t size = SIZE_MAX, unsigned width = 32) {
  std::vector<uint8_t> body;
  if (valid) body = {2, 0, 0, 0, 3, *valid};  // One bit-packed run of eight levels.
  body.insert(body.end(), {128, 1, 4});
  Varint(body, lengths.size());
  Varint(body, (uint64_t(lengths[0]) << 1) & UINT32_MAX);
  if (lengths.size() > 1) {
    body.insert(body.end(), {0, uint8_t(width), 0, 0, 0});  // Minimum 0, one used miniblock.
    const auto start = body.size();
    body.resize(start + 32 * width / 8);
    for (size_t i = 1; i < lengths.size(); ++i) {
      const uint32_t difference = lengths[i] - lengths[i - 1];
      for (unsigned bit = 0; bit < width; ++bit)
        body[start + ((i - 1) * width + bit) / 8] |= ((difference >> bit) & 1) << (((i - 1) * width + bit) % 8);
    }
  }
  body.insert(body.end(), payload.begin(), payload.end());
  body.resize(std::min(size, body.size()));
  std::vector<uint8_t> page{0x15, 0, 0x15};
  Varint(page, body.size() * 2); page.push_back(0x15);
  Varint(page, body.size() * 2); page.insert(page.end(), {0x2c, 0x15});
  Varint(page, rows * 2); page.insert(page.end(), {0x15, 12, 0x15, 6, 0x15, 6, 0, 0});
  page.insert(page.end(), body.begin(), body.end());
  return page;
}

// The paths with lengths return no strings. Lengths reads the page in two batches.
enum class Path { Read, Select, SelectNothing, Lengths, SelectLengths, Filter, FilterProject, FilterLengths };

std::string JoinLengths(const Column& column, size_t count) {
  std::string joined;
  for (size_t i = 0; i < count; ++i) {
    const auto* valid = reinterpret_cast<const uint8_t*>(column.validity.data());
    int64_t length;
    std::memcpy(&length, column.values.data() + i * 8, 8);
    joined += (i ? "|" : "") + (valid && !(valid[i / 8] >> (i % 8) & 1) ? "null" : std::to_string(length));
  }
  return joined;
}

// The strings or lengths each path yields, joined by '|', or "invalid".
template<class Offset>
std::string DecodeAs(const std::vector<uint8_t>& bytes, uint32_t rows, Path path, bool nullable) {
  auto ledger = std::make_shared<MemoryLedger>();
  std::string joined;
  try {
    auto budget = std::make_shared<QueryBudget>(ledger, 1 << 20);
    BudgetResource resource(budget);
    std::pmr::vector<int16_t> levels(&resource);
    std::pmr::vector<uint32_t> indices(&resource);
    ZstdDecoder zstd(budget);
    ColumnReader reader(budget, zstd, sizeof(Offset) == 8 ? Type::LargeUtf8() : Type::Utf8, nullable, rows, Codec::Uncompressed, {0, false});
    const StringPredicate nonempty = [] { StringPredicate p; p.require_empty = false; return p; }();
    if (path >= Path::Filter) reader.SetStringFilter({&nonempty, 1}, path != Path::Filter);
    if (path == Path::Lengths || path == Path::SelectLengths || path == Path::FilterLengths) reader.ProjectLengths();
    PageInput input(budget, 0, bytes.size());
    size_t quantum = SIZE_MAX;
    while (!reader.Prepare(input, quantum)) {
      auto target = input.read_buffer();
      std::memcpy(target.data(), bytes.data() + input.read_offset(), target.size());
      input.CompleteRead();
    }
    std::vector<uint32_t> selection;
    for (uint32_t row = path == Path::SelectNothing ? rows : 1; row < rows; ++row) selection.push_back(row);
    Column column;
    if (path == Path::Read) column = reader.Read(rows, levels);
    else if (path == Path::Lengths) {
      joined = JoinLengths(reader.ReadLengths(1, {}, levels, indices), 1) + "|";
      joined += JoinLengths(reader.ReadLengths(rows - 1, {}, levels, indices), rows - 1);
      selection.clear();
    } else if (path == Path::SelectLengths) {
      joined = JoinLengths(reader.ReadLengths(rows, selection, levels, indices), selection.size());
      selection.clear();
    } else if (path < Path::Filter) column = reader.ReadSelected(rows, selection, levels, indices);
    else {
      std::vector<uint64_t> matches{(uint64_t{1} << rows) - 1};
      const auto positions = reader.FilterStrings(rows, levels, matches);
      if (path == Path::Filter) joined = std::to_string(matches[0]);
      selection.clear();
      for (uint32_t row = 0; row < rows; ++row) if ((matches[0] >> row) & 1) selection.push_back(row);
      if (path == Path::FilterLengths) joined = JoinLengths(reader.GatherLengths(positions, selection), selection.size());
      if (path == Path::FilterProject) column = reader.GatherStrings(positions, selection);
      else selection.clear();
    }
    const auto count = path == Path::Read ? rows : uint32_t(selection.size());
    const auto* ends = reinterpret_cast<const Offset*>(column.offsets.data());
    for (uint32_t i = 0; i < count; ++i) {
      if (i) joined += '|';
      joined.append(reinterpret_cast<const char*>(column.values.data()) + ends[i], ends[i + 1] - ends[i]);
    }
  } catch (const EngineError& error) {
    CHECK(error.code() == ErrorCode::Invalid);
    joined = "invalid";
  }
  CHECK(ledger->stats().working_live_bytes == 0);
  return joined;
}

std::string Decode(const std::vector<uint8_t>& bytes, uint32_t rows, Path path, bool nullable = false) {
  auto result = DecodeAs<int32_t>(bytes, rows, path, nullable);
  CHECK(DecodeAs<int64_t>(bytes, rows, path, nullable) == result);
  return result;
}
constexpr auto paths = {Path::Read, Path::Select, Path::SelectNothing, Path::Lengths, Path::SelectLengths,
                        Path::Filter, Path::FilterProject, Path::FilterLengths};
}

int main() {
  const auto good = StringPage(4, {2, 0, 3, 1}, "abcdef");
  CHECK(Decode(good, 4, Path::Read) == "ab||cde|f");
  CHECK(Decode(good, 4, Path::Select) == "|cde|f");
  CHECK(Decode(good, 4, Path::SelectNothing).empty());
  CHECK(Decode(good, 4, Path::Filter) == "13");
  CHECK(Decode(good, 4, Path::FilterProject) == "ab|cde|f");
  CHECK(Decode(good, 4, Path::Lengths) == "2|0|3|1");
  CHECK(Decode(good, 4, Path::SelectLengths) == "0|3|1");
  CHECK(Decode(good, 4, Path::FilterLengths) == "2|3|1");

  const std::vector<std::vector<uint8_t>> damaged{
      StringPage(4, {2, 0, 3, 1}, "abcde"),       // One byte missing.
      StringPage(4, {2, 0, 3, 1}, "abcdefg"),     // One byte extra.
      StringPage(4, {2, UINT32_MAX, 4, 1}, "abcdef"),  // Negative, with the right sum.
      StringPage(4, {0x40000000, 0x40000000, 0x40000000, 0x40000006}, "abcdef"),  // The right sum modulo 2^32.
      StringPage(4, {2, 0, 4}, "abcdef"),         // Fewer lengths than rows.
      StringPage(3, {2, 0, 3, 1}, "abcdef"),      // More lengths than rows.
  };
  for (const auto& page : damaged)
    for (auto path : paths) CHECK(Decode(page, &page == &damaged.back() ? 3 : 4, path) == "invalid");

  // Rows 0, 2 and 3 have a value. A fourth length passes the row count check.
  const auto nullable = StringPage(4, {2, 0, 4}, "abcdef", 0b1101);
  CHECK(Decode(nullable, 4, Path::Read, true) == "ab|||cdef");
  CHECK(Decode(nullable, 4, Path::Select, true) == "||cdef");
  CHECK(Decode(nullable, 4, Path::Filter, true) == "9");
  CHECK(Decode(nullable, 4, Path::FilterProject, true) == "ab|cdef");
  CHECK(Decode(nullable, 4, Path::Lengths, true) == "2|null|0|4");
  CHECK(Decode(nullable, 4, Path::SelectLengths, true) == "null|0|4");
  CHECK(Decode(nullable, 4, Path::FilterLengths, true) == "2|4");
  const auto extra = StringPage(4, {2, 0, 4, 0}, "abcdef", 0b1101);
  for (auto path : paths) CHECK(Decode(extra, 4, path, true) == "invalid");

  // The first string ends inside a character that the third one completes. Paths
  // that yield strings reject them. The others do not look at the text.
  const auto split = StringPage(4, {2, 0, 3, 1}, "a\xc3\xa9" "bcd");
  for (auto path : {Path::Read, Path::Select, Path::FilterProject}) CHECK(Decode(split, 4, path) == "invalid");
  CHECK(Decode(split, 4, Path::SelectNothing).empty());
  CHECK(Decode(split, 4, Path::Filter) == "13");
  CHECK(Decode(split, 4, Path::Lengths) == "2|0|3|1");
  CHECK(Decode(split, 4, Path::SelectLengths) == "0|3|1");
  CHECK(Decode(split, 4, Path::FilterLengths) == "2|3|1");

  // A whole miniblock of lengths in few bits, which the vector code unpacks.
  std::vector<uint32_t> lengths{1};
  for (uint32_t i = 0; i < 32; ++i) lengths.push_back(lengths.back() + i % 3);
  std::string payload, all, but_first;
  for (uint32_t i = 0; i < lengths.size(); ++i) {
    const std::string text(lengths[i], char('a' + i % 26));
    payload += text;
    all += (i ? "|" : "") + text;
    if (i) but_first += (i > 1 ? "|" : "") + text;
  }
  for (unsigned width : {2u, 5u, 13u, 24u}) {
    const auto page = StringPage(33, lengths, payload, {}, SIZE_MAX, width);
    CHECK(Decode(page, 33, Path::Read) == all);
    CHECK(Decode(page, 33, Path::Select) == but_first);
    CHECK(Decode(page, 33, Path::FilterProject) == all);
  }

  // Every byte of a page matters: headers, widths, lengths and strings.
  const auto complete = StringPage(4, {2, 0, 3, 1}, "abcdef");
  for (size_t size = 0;; ++size) {
    const auto page = StringPage(4, {2, 0, 3, 1}, "abcdef", {}, size);
    if (page == complete) break;
    for (auto path : paths) CHECK(Decode(page, 4, path) == "invalid");
  }

  // The same through the public API, for one thread and for several.
  char pattern[] = "quixote-text-XXXXXX";
  CHECK(mkdtemp(pattern));
  struct Cleanup { std::filesystem::path path; ~Cleanup() { std::filesystem::remove_all(path); } } cleanup{pattern};
  const auto file = (cleanup.path / "text.parquet").string();
  const Schema schema{{{"name", Type::Utf8}, {"other", Type::Utf8}}, {}};
  for (const std::string last : {"d\xc3\xa9", "d\xc3"}) {
    const bool valid = last.size() == 3;
    const std::vector<std::string> names{"a", "bb", "ccc", last};
    auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 1 << 20);
    const std::array columns{MakeStrings(budget, 4, 4, [&](size_t i) -> StringValue { return names[i]; }),
                             MakeStrings(budget, 4, 4, [&](size_t i) -> StringValue { return names[i % 3]; })};
    for (size_t threads : {1, 4}) {
      auto runtime = Runtime::Make({threads, 1, 64 << 20});
      Session session(runtime, 32 << 20);
      WriteParquet(session.FromTable(Table::FromBatches(schema, {MakeBatch(budget, schema, 4, columns)})), file, {.overwrite=true});
      auto fails = [&](auto run) {
        try {
          run();
          return false;
        } catch (const EngineError& error) {
          CHECK(error.code() == ErrorCode::Invalid);
          CHECK(std::string(error.what()).find("column \"name\" has a string that is not valid UTF-8, in file \"" + file) != std::string::npos);
          return true;
        }
      };
      CHECK(fails([&] { ScanParquet(session, file).Collect(); }) == !valid);
      CHECK(fails([&] { auto stream = ScanParquet(session, file).Stream(); while (stream.Next()) {} }) == !valid);
      ScanParquet(session, file, std::vector<std::string>{"other"}).Collect();
    }
  }
}
