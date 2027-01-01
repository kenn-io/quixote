// SPDX-License-Identifier: MIT
// If reads are slow, a scan on Linux asks for the bytes that it will need, and for no others. The file here takes long for
// each read and writes down which bytes were asked for and read.
#include <algorithm>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <string>
#include <utility>
#include <vector>

#include "array_fixture.h"
#include "check.h"
#include "parquet/file.h"
#include "parquet/page.h"
#include "parquet_pages.h"
#include "pipeline.h"
#include "query.h"
#include "runtime_factory.h"

using namespace quixote;
using namespace quixote::detail;
using namespace quixote::test;
using parquet_scan::PageInput;

namespace {
#if defined(__linux__)
constexpr bool kAsks = true;
#else
constexpr bool kAsks = false;
#endif
constexpr size_t kGroup = 100'000, kGroups = 4, kRows = kGroup * kGroups, kPage = 10'000;
// The scan reads a smaller chunk at once.
static_assert(kGroup * 8 > 512 << 10 && kGroup * 8 < PageInput::kReadAhead);

struct Range {
  int64_t begin, end;
  bool operator==(const Range&) const = default;
};

struct SlowFile final : parquet_scan::VectoredFile {
  explicit SlowFile(std::shared_ptr<const Bytes> bytes) : bytes(std::move(bytes)) {}
  int64_t size() const override { return static_cast<int64_t>(bytes->size()); }
  bool CanReadAvailable() const noexcept override { return false; }
  std::size_t ReadAvailable(int64_t, std::span<std::byte>) const override { return 0; }
  void Read(int64_t offset, std::span<std::byte> to) const override {
    // Longer than a read from memory may take. Not asleep: Windows would take many milliseconds.
    for (const auto began = std::chrono::steady_clock::now(); std::chrono::steady_clock::now() - began < std::chrono::microseconds(100);) {}
    std::memcpy(to.data(), bytes->data() + offset, to.size());
    std::lock_guard lock(mutex);
    read.push_back({offset, offset + static_cast<int64_t>(to.size())});
  }
  void ReadPair(int64_t offset, std::span<std::byte> first, size_t gap, std::span<std::byte> second) const override {
    Read(offset, first);
    Read(offset + static_cast<int64_t>(first.size() + gap), second);
  }
  void Prepare(int64_t offset, int64_t length) const noexcept override {
    std::lock_guard lock(mutex);
    asked.push_back({offset, offset + length});
  }
  bool ReadsAhead(int64_t length) const noexcept override { return system_reads >= length; }
  const std::shared_ptr<const Bytes> bytes;
  int64_t system_reads = 128 << 10;
  mutable std::mutex mutex;
  mutable std::vector<Range> read, asked;
};

int64_t Length(const std::vector<Range>& ranges) {
  int64_t sum = 0;
  for (const auto& range : ranges) sum += range.end - range.begin;
  return sum;
}
// What part of `ranges` is in `whole`.
std::vector<Range> Inside(const std::vector<Range>& ranges, Range whole) {
  std::vector<Range> out;
  for (const auto& range : ranges)
    if (const Range part{std::max(range.begin, whole.begin), std::min(range.end, whole.end)}; part.begin < part.end) out.push_back(part);
  return out;
}

struct Fixture {
  explicit Fixture(const PageLayout& layout) {
    std::vector<int64_t> row(kRows), value(kRows), other(kRows), entry(kRows), place(kRows);
    for (size_t i = 0; i < kRows; ++i) row[i] = i, value[i] = i * 7, other[i] = i * 13, entry[i] = i % (kGroup * 7 / 10) * 2, place[i] = i % kGroup;
    std::vector columns{Integers("row", row), Integers("value", value), Integers("other", other), Integers("entry", entry), Integers("place", place)};
    columns[3].coding = Coding::Dictionary;
    columns[4].statistics = true;  // With an index, also of each page.
    file = std::make_shared<SlowFile>(MakeFile(columns, layout, &pages));
    metadata = parquet_scan::ReadMetadata(*file, {});
    CHECK(metadata.groups.size() == kGroups);
    plan = parquet_scan::MakeScan(file, RuntimeAccess::Ledger(RuntimeAccess::Bind(session)));
  }
  Range Chunk(size_t group, size_t column) const {
    const auto& chunk = metadata.groups[group].Column(column);
    return {chunk.offset, chunk.offset + chunk.length};
  }
  // The answer of one context, so that the first row group is the first one to be read.
  Table Run(const std::function<Query(const Query&)>& make) {
    file->read.clear();
    file->asked.clear();
    auto result = make(QueryAccess::Make(session, std::make_shared<Input>(plan))).Collect({.max_contexts = 1});
    auto sorted = file->asked;
    std::ranges::sort(sorted, {}, &Range::begin);
    for (size_t i = 1; i < sorted.size(); ++i) CHECK(sorted[i - 1].end <= sorted[i].begin);  // Nothing twice.
    CHECK(kAsks || sorted.empty());
    return result;
  }
  std::vector<PagePlace> pages;
  std::shared_ptr<Runtime> runtime = MakeTestRuntime({1, 1, 256 << 20});
  Session session{runtime, 128 << 20};
  std::shared_ptr<SlowFile> file;
  parquet_scan::FileMetadata metadata;
  std::shared_ptr<ScanPlan> plan;
};

// The chunk ends where the next column begins, which nobody reads.
void EndsWithTheColumn(Fixture& f) {
  const auto result = f.Run([](const Query& scan) { return scan.Select({Col("value").Sum()}); });
  CHECK(Values(result) == (std::vector<Cell>{int64_t(7 * (kRows * (kRows - 1) / 2))}));
  int64_t inside = 0;
  for (size_t g = 0; g < kGroups; ++g) {
    const auto asked = Inside(f.file->asked, f.Chunk(g, 1));
    inside += Length(asked);
    // It takes two slow reads to find out. From then on it asks once for all of the chunk.
    if (kAsks && g) CHECK(asked == std::vector{f.Chunk(g, 1)});
  }
  CHECK(inside == Length(f.file->asked));
}

// All columns, one after the other as in the file.
void AsksForAllOfACopy(Fixture& f) {
  CHECK(f.Run([](const Query& scan) { return scan; }).num_rows() == kRows);
  if (kAsks) CHECK(Length(Inside(f.file->asked, {f.Chunk(1, 0).begin, f.Chunk(kGroups - 1, 4).end})) ==
                   f.Chunk(kGroups - 1, 4).end - f.Chunk(1, 0).begin);
}

// Two rows of each row group are left. The pages between them are not needed.
void LeavesOutPagesThatNoRowNeeds(Fixture& f) {
  const auto result = f.Run([](const Query& scan) {
    const auto place = Col("other").Modulo(Lit(int64_t{13 * kGroup}));
    return scan.Filter(place.Equal(Lit(int64_t{13 * 15'000})).Or(place.Equal(Lit(int64_t{13 * 75'000})))).Select({Col("value")});
  });
  CHECK(result.num_rows() == 2 * kGroups);
  for (size_t g = 1; g < kGroups; ++g) {
    const auto asked = Inside(f.file->asked, f.Chunk(g, 1)), read = Inside(f.file->read, f.Chunk(g, 1));
    // Two pages of ten, and without an index the headers of all.
    CHECK(Length(read) >= 2 * int64_t(kPage) * 8 && Length(read) < f.Chunk(g, 1).end - f.Chunk(g, 1).begin - 3 * int64_t(kPage) * 8);
    CHECK(Length(asked) <= Length(read) && (!kAsks || Length(asked) >= 2 * int64_t(kPage) * 8));
    // The filter needs all of its column. Two reads tell that there is no dictionary, which could rule out every page.
    const auto filter = Inside(f.file->asked, f.Chunk(g, 2));
    CHECK(!kAsks || (filter.size() <= 3 && Length(filter) == f.Chunk(g, 2).end - f.Chunk(g, 2).begin));
  }
}

// The first rows of each row group pass the filter, and no others. That does not mean that the next pages are needed too.
void StopsWhereTheRowsEnd(Fixture& f, bool index) {
  for (const int64_t rows : {kPage / 2, kPage * 5 / 2}) {
    const auto result = f.Run([&](const Query& scan) { return scan.Filter(Col("place").Less(Lit(rows))).Select({Col("value")}); });
    CHECK(result.num_rows() == size_t(rows) * kGroups);
    for (size_t g = 1; kAsks && g < kGroups; ++g) {
      const auto needed = std::ranges::count_if(f.pages, [&](const PagePlace& page) {
        return page.group == g && page.column == 1 && page.first_row < g * kGroup + rows;
      }) * int64_t(kPage * 8 + 100);
      CHECK(Length(Inside(f.file->asked, f.Chunk(g, 1))) <= needed + (index ? 0 : needed + int64_t(PageInput::kLookahead)));
      // The index of the filter column rules out its other pages. Without one, only the values tell.
      const auto filter = Length(Inside(f.file->asked, f.Chunk(g, 4)));
      CHECK(index ? filter <= needed : filter == f.Chunk(g, 4).end - f.Chunk(g, 4).begin);
    }
  }
}

// The filter leaves out the first pages of each row group, which makes the scan look for the page index, and then nothing. Each
// page that follows is on its way before it is needed, also if the index tells where each one ends.
void GoesOnFromPageToPage(Fixture& f) {
  constexpr int64_t from = 35'000;
  const auto result = f.Run([](const Query& scan) {
    return scan.Filter(Col("other").Modulo(Lit(int64_t{13 * kGroup})).GreaterEqual(Lit(13 * from))).Select({Col("value").Sum()});
  });
  int64_t sum = 0;
  for (size_t i = 0; i < kRows; ++i) if (i % kGroup >= from) sum += i * 7;
  CHECK(Values(result) == (std::vector<Cell>{sum}));
  for (size_t g = 1; kAsks && g < kGroups; ++g) {
    const auto first = std::ranges::find_if(f.pages, [&](const PagePlace& page) {
      return page.group == g && page.column == 1 && page.first_row == g * kGroup + from / kPage * kPage;
    });
    const auto asked = Inside(f.file->asked, {int64_t(first->offset), f.Chunk(g, 1).end});
    CHECK(Length(asked) == f.Chunk(g, 1).end - int64_t(first->offset));
    CHECK(std::ranges::any_of(asked, [](const Range& range) { return range.end - range.begin > 2 * int64_t(kPage) * 8; }));
  }
}

// The filter leaves a few rows of each page. The first row group shows that all pages are needed, so the next ones are asked for
// at once. Before that, one page after the other has to show it.
void LearnsFromTheLastRowGroup(Fixture& f) {
  const auto result = f.Run([](const Query& scan) {
    return scan.Filter(Col("other").Modulo(Lit(int64_t{13'000})).Equal(Lit(int64_t{13 * 500}))).Select({Col("value")});
  });
  CHECK(result.num_rows() == kRows / 1000);
  for (size_t g = 1; kAsks && g < kGroups; ++g) CHECK(Inside(f.file->asked, f.Chunk(g, 1)) == std::vector{f.Chunk(g, 1)});
}

// All entries are even. Once the dictionary is there, no page is needed.
void StopsAfterADictionaryWithoutAMatch(Fixture& f) {
  const auto result = f.Run([](const Query& scan) { return scan.Filter(Col("entry").Equal(Lit(int64_t{7}))).Select({Col("entry")}); });
  CHECK(!result.num_rows());
  for (size_t g = 1; g < kGroups; ++g) {
    const auto chunk = f.Chunk(g, 3);
    const auto first = std::ranges::find_if(f.pages, [&](const PagePlace& page) { return page.group == g && page.column == 3; });
    const auto dictionary = int64_t(first->offset) - chunk.begin, all = chunk.end - chunk.begin;
    CHECK(dictionary > 512 << 10 && all - dictionary > 150'000);
    const auto asked = Length(Inside(f.file->asked, chunk));
    CHECK(!kAsks || asked >= dictionary);
    CHECK(asked == 0 || asked <= dictionary + int64_t(PageInput::kLookahead) + Length(Inside(f.file->read, {int64_t(first->offset), chunk.end})));
  }
}

// The limit ends on the second page of the second row group. The scan knows that from the start, or behind a filter once
// enough rows have passed it. From then on, it asks for no more than what it reads.
void AsksForTheRowsOfALimit(Fixture& f) {
  constexpr uint64_t rows = kGroup + kPage * 3 / 2;
  const auto filtered = [](const Query& scan) { return scan.Filter(Col("other").GreaterEqual(Lit(int64_t{0}))).Select({Col("value")}); };
  for (const bool filter : {false, true}) {
    CHECK(f.Run([&](const Query& scan) { return (filter ? filtered(scan) : scan.Select({Col("value")})).Limit(rows); }).num_rows() == rows);
    const auto asked = Inside(f.file->asked, f.Chunk(1, 1)), read = Inside(f.file->read, f.Chunk(1, 1));
    CHECK(Length(read) >= 2 * int64_t(kPage) * 8 && asked.empty() != kAsks);
    if (kAsks && !filter) CHECK(std::ranges::max(asked, {}, &Range::end).end <= std::ranges::max(read, {}, &Range::end).end);
    CHECK(Inside(f.file->asked, {f.Chunk(2, 0).begin, f.file->size()}).empty());
  }
  // A sort and an aggregate below the limit need all.
  for (const auto& all : std::vector<std::function<Query(const Query&)>>{[&](const Query& scan) { return filtered(scan).Sort({{"value"}}).Limit(3); },
                                                                         [&](const Query& scan) { return filtered(scan).Select({Col("value").Sum()}).Limit(1); }}) {
    CHECK(f.Run(all).num_rows());
    for (size_t g = 1; kAsks && g < kGroups; ++g) CHECK(Length(Inside(f.file->asked, f.Chunk(g, 1))) == Length({f.Chunk(g, 1)}));
  }
}
// Somebody can set a disk to read far ahead by itself.
void LeavesItToTheSystem(Fixture& f) {
  const auto sum = [](const Query& scan) { return scan.Select({Col("value").Sum()}); };
  f.file->system_reads = PageInput::kReadAhead;
  CHECK(f.Run(sum).num_rows() == 1 && f.file->asked.empty());
  f.file->system_reads = PageInput::kReadAhead / 2;
  CHECK(f.Run(sum).num_rows() == 1 && f.file->asked.empty() != kAsks);
}
}  // namespace

int main() {
  for (const bool index : {false, true}) {
    Fixture f({.group_rows = kGroup, .page_rows = kPage, .index = index});
    EndsWithTheColumn(f);
    AsksForAllOfACopy(f);
    LeavesOutPagesThatNoRowNeeds(f);
    StopsWhereTheRowsEnd(f, index);
    GoesOnFromPageToPage(f);
    LearnsFromTheLastRowGroup(f);
    StopsAfterADictionaryWithoutAMatch(f);
    AsksForTheRowsOfALimit(f);
    LeavesItToTheSystem(f);
    CHECK(f.runtime->stats().working_live_bytes == 0);
  }
}
