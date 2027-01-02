// SPDX-License-Identifier: MIT
// Files without an index of their pages. A scan finds the pages from their headers, if these are in memory, and then divides large
// row groups as if there were an index. The rows and the errors must be the same as without that.
#include <algorithm>
#include <atomic>
#include <filesystem>
#include <fstream>
#include <functional>
#include <numeric>
#include <random>
#include <span>
#include <string>
#include <utility>
#include <vector>

#include "parquet/file.h"
#include "parquet/file_metadata.h"
#include "parquet/page.h"
#include "parquet_field_ids.h"
#include "parquet_kinds.h"
#include "pipeline.h"
#include "query.h"
#include "run_test.h"
#include "runtime_factory.h"
#include "test_platform.h"
#if defined(__linux__) || defined(__APPLE__)
#include <fcntl.h>
#include <sys/mman.h>
#include <unistd.h>
#endif

using namespace quixote;
using namespace quixote::test;
using namespace quixote::detail;

namespace {
using Places = std::vector<PagePlace>;
constexpr size_t kRows = 1200, kGroup = 400, kPage = 10;

// Its first `available` bytes are in memory. Counts how often somebody asked for these.
class SomeInMemory final : public parquet_scan::File {
 public:
  explicit SomeInMemory(std::shared_ptr<const Bytes> bytes, size_t available = SIZE_MAX) : bytes_(std::move(bytes)), available_(available) {}
  int64_t size() const override { return static_cast<int64_t>(bytes_->size()); }
  bool CanReadAvailable() const noexcept override { return available_ > 0; }
  size_t ReadAvailable(int64_t offset, std::span<std::byte> to) const override {
    ++asked;
    const auto end = std::min(available_, bytes_->size()), at = static_cast<size_t>(offset);
    const auto count = at < end ? std::min(end - at, to.size()) : 0;
    std::copy_n(bytes_->begin() + offset, count, to.begin());
    return count;
  }
  void Read(int64_t offset, std::span<std::byte> to) const override {
    if (offset < 0 || uint64_t(offset) + to.size() > bytes_->size()) throw EngineError(ErrorCode::IO, "read beyond the end");
    std::copy_n(bytes_->begin() + offset, to.size(), to.begin());
  }

  mutable std::atomic<size_t> asked{0};

 private:
  const std::shared_ptr<const Bytes> bytes_;
  const size_t available_;
};

struct Outcome {
  std::vector<Cells> cells;
  std::string error;
  int64_t parts = 0;
  size_t asked = 0;
  bool operator==(const Outcome& other) const { return cells == other.cells && error == other.error; }
};

// Of this file, or of the one with this path.
Outcome Ask(const std::shared_ptr<const Bytes>& file, size_t available, const std::function<Query(Query)>& above, uint64_t ahead = 200,
            const std::filesystem::path& path = {}, size_t contexts = 4) {
  ReadAheadSettings().query_bytes = 1 << 20;
  ReadAheadSettings().ahead_bytes = ahead;
  auto runtime = MakeTestRuntime({1, 1, 256 << 20});  // The contexts take turns in the same order each time.
  Session session(runtime, 64 << 20);
  Outcome out;
  try {
    const auto in_memory = std::make_shared<SomeInMemory>(file, available);
    const auto ledger = RuntimeAccess::Ledger(RuntimeAccess::Bind(session));
    const auto plan = path.empty() ? parquet_scan::MakeScan(in_memory, ledger, {}, kPage / 2)
                                   : parquet_scan::MakeScan(std::vector<parquet_scan::ScanFile>{{.path = path.string()}}, ledger, {}, kPage / 2);
    auto stream = above(QueryAccess::Make(session, std::make_shared<Input>(plan))).Stream({.max_contexts = contexts, .profile = true});
    out.cells.resize(stream.schema().fields.size());
    while (const auto batch = stream.Next())
      for (size_t c = 0; c < out.cells.size(); ++c) Append(out.cells[c], *batch, c);
    out.parts = std::ranges::count(stream.profile()->spans, "ParquetScan.RowRange", &TraceSpan::name);
    out.asked = in_memory->asked;
  } catch (const EngineError& error) {
    out.cells.clear();
    out.error = error.what();
  }
  return out;
}
const auto kAll = [](Query query) { return query; };
// Some of each row group.
Query Most(Query query) { return query.Filter(Col("id").Greater(Lit(int64_t{9}))); }

// Rows of each kind, in pages of 4 to 13 rows that do not end together.
KindRows ShortPages(bool nulls, uint64_t seed) {
  auto rows = AnyRows(kRows, kGroup, nulls, seed);
  for (auto& column : rows.columns) column.page_rows = 2 + column.page_rows / 20;
  return rows;
}

// Finds exactly the pages that the file was made of, for each type and with nulls, for parts that come in any order. In their
// order, each part finds a mark at its front, so it reads only the front of the column and the headers of its own pages, each of
// them in `reads` steps.
void AllPages(const KindRows& rows, const PageLayout& layout, size_t reads = 1) {
  Places places;
  const auto file = MakeFile(rows.columns, layout, &places);
  const SomeInMemory all(file);
  const auto metadata = parquet_scan::ReadMetadata(all, {}, nullptr, {});
  std::minstd_rand random(1);
  for (size_t g = 0; g < metadata.groups.size(); ++g)
    for (size_t c = 0; c < rows.columns.size(); ++c) {
      const auto& group = metadata.groups[g];
      const auto column = group.Column(c);
      CHECK(!group.indexed);
      std::vector<parquet_scan::PageLocation> made;
      for (const auto& place : places)
        if (place.group == g && place.column == c)
          made.push_back({int64_t(place.offset), int64_t(place.first_row - g * kGroup), int32_t(place.bytes), int32_t(place.rows)});
      // Some parts begin with a page, others in the middle of one, two of them in page 0.
      const std::vector<int64_t> begins{0, 2, 3, made[3].first_row, made[3].first_row + 1, made[4].first_row, made[9].first_row + 3,
                                        made.back().first_row, group.rows};
      std::vector<size_t> parts(begins.size() - 1);
      std::iota(parts.begin(), parts.end(), 0);
      for (const bool in_order : {true, false}) {
        std::vector<parquet_scan::PageMark> marks(parts.size() - 1);
        for (size_t i = 0; i < marks.size(); ++i) marks[i].row = begins[i + 1];
        if (!in_order) std::ranges::shuffle(parts, random);
        for (const auto part : parts) {
          const auto begin = begins[part], end = begins[part + 1];
          std::pmr::vector<parquet_scan::PageLocation> pages;
          const size_t before = all.asked;
          CHECK(parquet_scan::FindPages(all, column, group.rows, begin, end, marks, pages));
          std::vector<parquet_scan::PageLocation> expected{made[0]};
          for (const auto& page : std::span(made).subspan(1)) if (page.first_row < end && page.first_row + page.rows > begin) expected.push_back(page);
          CHECK(std::ranges::equal(pages, expected, [](const auto& a, const auto& b) {
            return a.offset == b.offset && a.first_row == b.first_row && a.size == b.size && a.rows == b.rows;
          }));
          const bool dictionary = made[0].offset != column.offset;
          if (in_order) CHECK(all.asked - before == expected.size() * reads + dictionary);
        }
        std::pmr::vector<parquet_scan::PageLocation> pages;
        // One page is left behind the last row.
        CHECK(!parquet_scan::FindPages(all, column, made.back().first_row, 0, made.back().first_row, {}, pages));
        // The header of the last page is not in memory, so its reader gives up.
        pages.clear();
        CHECK(!parquet_scan::FindPages(SomeInMemory(file, made.back().offset + 1), column, group.rows, begins[7], group.rows, marks, pages));
      }
    }
}

void SameRows(const KindRows& rows, const PageLayout& layout) {
  Places places;
  const auto file = MakeFile(rows.columns, layout, &places);
  const auto expected = Ask(file, 0, kAll), most = Ask(file, 0, Most);
  CHECK(expected.cells == rows.cells && expected.error.empty() && most.cells[0].size() == kRows - kPage);
  // Without the pages a filter divides nothing, and other scans make eight parts of a row group at most.
  CHECK(most.parts == 0 && expected.parts <= 8 * 3);
  const auto more = Ask(file, SIZE_MAX, kAll), more_most = Ask(file, SIZE_MAX, Most);
  CHECK(more == expected && more_most == most);
  std::printf("  %ld parts, %ld with the pages, %ld with a filter\n", long(expected.parts), long(more.parts), long(more_most.parts));
  CHECK(more.parts > expected.parts && more_most.parts == more.parts);
  // The search looks at each header once, and the reader at each page. Without the marks, each part would begin the search at the
  // front. And a reader that is not told where its pages are takes several of these short ones at once.
  CHECK(more.asked > places.size() && more.asked < 2 * places.size());
  // Only the first row groups are in memory. Then the scan divides none of them.
  CHECK(Ask(file, file->size() / 2, Most) == most && Ask(file, file->size() / 2, Most).parts == 0);
  // Everything that a scan of this column reads, or not the end of it.
  const auto ids = [](Query query) { return Most(query.Select({Col("id")})); };
  const auto last = std::ranges::find_if(places, [](const auto& place) { return place.group == 2 && place.column == 1; });
  CHECK(Ask(file, last->offset, ids).parts > 0 && Ask(file, (last - 5)->offset, ids).parts == 0);
}

#if defined(__linux__) || defined(__APPLE__)
// Throws the file out of memory, where the file system can do that. The first time, it may not be on the disk yet.
void Forget(const std::filesystem::path& path, bool first = false) {
  const int file = ::open(path.c_str(), O_RDWR | O_CLOEXEC);
  CHECK(file >= 0 && (!first || ::fsync(file) == 0));
#if defined(__linux__)
  CHECK(::posix_fadvise(file, 0, 0, POSIX_FADV_DONTNEED) == 0);
#else
  const auto size = std::filesystem::file_size(path);
  void* map = ::mmap(nullptr, size, PROT_READ, MAP_SHARED, file, 0);
  CHECK(map != MAP_FAILED && ::msync(map, size, MS_INVALIDATE) == 0 && ::munmap(map, size) == 0);
#endif
  ::close(file);
}

// A file on a disk, of which all, nothing or some pieces are in memory.
void OnADisk(const KindRows& rows, const PageLayout& layout) {
  Places places;
  const auto file = MakeFile(rows.columns, layout, &places);
  const auto expected = Ask(file, 0, Most);
  const auto folder = MakeTestDirectory("quixote-find-pages");
  const auto path = folder / "rows.parquet";
  std::ofstream(path, std::ios::binary).write(reinterpret_cast<const char*>(file->data()), static_cast<std::streamsize>(file->size()));
  const auto ask = [&] {
    const auto outcome = Ask(file, 0, Most, 200, path);
    CHECK(outcome == expected);
    return outcome.parts;
  };
  const auto parts = ask();
#if defined(__APPLE__)  // On Linux, this depends on the file system.
  CHECK(parts > 0);
  // And the contexts find the pages that the file was made of, also behind long headers.
  const auto local = parquet_scan::OpenFile(path.string());
  const auto metadata = parquet_scan::ReadMetadata(*local, {}, nullptr, {});
  for (size_t g = 0; g < metadata.groups.size(); ++g)
    for (size_t c = 0; c < rows.columns.size(); ++c) {
      std::pmr::vector<parquet_scan::PageLocation> pages;
      CHECK(parquet_scan::FindPages(*local, metadata.groups[g].Column(c), metadata.groups[g].rows, 0, metadata.groups[g].rows, {}, pages));
      const auto made = std::ranges::count_if(places, [&](const auto& place) { return place.group == g && place.column == c; });
      CHECK(std::cmp_equal(pages.size(), made));
    }
#endif
  Forget(path, true);
#if defined(__APPLE__)
  std::byte one;
  CHECK(!local->ReadAvailable(0, {&one, 1}));
#endif
  const auto none = ask();
  CHECK(none <= parts);
  std::minstd_rand random(2);
  for (int i = 1; i < 10; ++i) {
    Forget(path);
    std::ifstream in(path, std::ios::binary);
    std::vector<char> piece(1 + random() % 50'000);
    for (int pieces = 0; pieces < i; ++pieces) {
      in.clear();
      in.seekg(random() % file->size());
      in.read(piece.data(), static_cast<std::streamsize>(piece.size()));
    }
    ask();
  }
  std::printf("  %ld parts in memory, %ld on the disk\n", long(parts), long(none));
  std::filesystem::remove_all(folder);
}
#endif

// A damaged page gives the same error as without the walk, and none if no row needs it.
void DamagedPages(const KindRows& rows, const PageLayout& layout) {
  Places places;
  const auto file = MakeFile(rows.columns, layout, &places);
  const auto first_rows = [](Query query) { return query.Filter(Col("id").Less(Lit(int64_t{10}))); };
  size_t errors = 0, runs = 0;
  for (size_t p = 0; p < places.size(); p += 1 + places.size() / 5)
    for (const int byte : {0, 0x7f, 0xff})
      for (const size_t count : {size_t{1}, size_t{6}}) {
        auto damaged = std::make_shared<Bytes>(*file);
        std::fill_n(damaged->begin() + static_cast<std::ptrdiff_t>(places[p].offset + p % 5), count, static_cast<std::byte>(byte));
        for (const auto& above : {std::function<Query(Query)>(kAll), std::function<Query(Query)>(Most), std::function<Query(Query)>(first_rows)}) {
          const auto as_before = Ask(damaged, 0, above), now = Ask(damaged, SIZE_MAX, above);
          if (!(as_before == now)) std::fprintf(stderr, "%s\n%s\n", as_before.error.c_str(), now.error.c_str());
          CHECK(as_before == now);
          ++runs, errors += !now.error.empty();
        }
      }
  std::printf("  %zu of %zu queries fail\n", errors, runs);
  CHECK(errors > runs / 5 && errors < runs);
}
// A page that says it has too many rows, so one is left at the end. In version 2 it says that twice, and here the numbers differ.
void WrongRows(const KindRows& rows, bool version_2) {
  const PageLayout layout{.group_rows = kGroup, .page_rows = kPage, .version_2 = version_2, .page_counts = true, .page = [&](PageParts& page, size_t row) {
    if (row == 120 && page.definition) (version_2 ? page.rows : page.count) += kPage;  // Not in the column of the filter.
  }};
  const auto file = MakeFile(rows.columns, layout);
  size_t errors = 0;
  for (const int64_t from : {9, 125, 190}) {
    const auto above = [&](Query query) { return query.Filter(Col("id").Greater(Lit(from))); };
    const auto as_before = Ask(file, 0, above);
    CHECK(as_before == Ask(file, SIZE_MAX, above));
    errors += !as_before.error.empty();
  }
  CHECK(errors > 1);
}
// A page without rows is allowed, and the reader passes over it.
void EmptyPages(bool version_2) {
  std::vector<int64_t> ids(kRows);
  std::iota(ids.begin(), ids.end(), 0);
  std::vector<std::optional<std::string>> texts;
  for (const auto id : ids) texts.push_back(id % 7 ? std::optional("text " + std::to_string(id % 50)) : std::nullopt);
  const std::vector<PageColumn> columns{Integers("id", ids), Texts("plain", texts, Coding::Plain, true), Texts("coded", texts, Coding::Dictionary, true)};
  const PageLayout layout{.group_rows = kGroup, .page_rows = kPage, .version_2 = version_2, .page_counts = true, .after = [&](const PageParts& page, size_t row) {
    if (row % 100 != 30) return std::string();
    PageParts empty{.values = page.encoding == format::Encoding::RLE_DICTIONARY ? page.values.substr(0, 1) : "", .encoding = page.encoding};
    if (page.definition) empty.definition = "";
    return DataPage(empty, version_2);
  }};
  const auto file = MakeFile(columns, layout);
  for (const auto& above : {std::function<Query(Query)>(kAll), std::function<Query(Query)>(Most)}) {
    const auto as_before = Ask(file, 0, above);
    CHECK(as_before.error.empty() && as_before.cells[0].size() >= kRows - kPage);
    CHECK(as_before == Ask(file, SIZE_MAX, above));
  }
}
}  // namespace

// Three row groups for five or eight contexts. So that all of them end together, more parts are needed than one or two of each. But if the pages
// are not in memory, a reader for each part would walk to them, so there are as many as without that.
void MorePartsOnlyInMemory(const KindRows& rows, const PageLayout& layout) {
  const auto file = MakeFile(rows.columns, layout);
  for (const auto& [contexts, usual] : {std::pair<size_t, int64_t>{5, 0}, {8, 6}}) {
    const auto in_memory = Ask(file, SIZE_MAX, kAll, 1 << 20, {}, contexts), elsewhere = Ask(file, 0, kAll, 1 << 20, {}, contexts);
    CHECK(in_memory == elsewhere && in_memory.error.empty());
    CHECK(in_memory.parts > std::max<int64_t>(3, usual) && elsewhere.parts == usual);
  }
}

int main() {
  for (const bool other : {false, true}) {
    const auto rows = ShortPages(other, 5 + other);
    PageLayout layout{.group_rows = kGroup, .page_rows = kPage, .version_2 = other, .page_counts = true};
    RUN(AllPages(rows, layout));
    RUN(SameRows(rows, layout));
#if defined(__linux__) || defined(__APPLE__)
    RUN(OnADisk(rows, layout));
#endif
    layout.page = [](PageParts& page, size_t) { page.greatest.assign(1500, 'x'); };
    RUN(AllPages(rows, layout, 2));
#if defined(__linux__) || defined(__APPLE__)
    RUN(OnADisk(rows, layout));
#endif
    layout.page = [](PageParts& page, size_t) { page.greatest.assign(6000, 'x'); };
    RUN(AllPages(rows, layout, 3));
  }
  auto rows = ShortPages(true, 7);
  std::vector<PageColumn> few;
  for (const size_t c : {0, 1, 12, 25, 40}) few.push_back(std::move(rows.columns[c]));
  rows.columns = std::move(few);
  RUN(MorePartsOnlyInMemory(ShortPages(false, 9), {.group_rows = kGroup, .page_rows = kPage, .page_counts = true}));
  RUN(DamagedPages(rows, {.group_rows = kGroup, .page_rows = kPage, .page_counts = true}));
  for (auto& column : rows.columns) column.page_rows = kPage;
  RUN(WrongRows(rows, false));
  RUN(WrongRows(rows, true));
  RUN(EmptyPages(false));
  RUN(EmptyPages(true));
}
