// SPDX-License-Identifier: MIT
// Files without an index of their pages. A scan finds the pages from their headers, if these are in memory, and then divides large
// row groups as if there were an index. The rows and the errors must be the same as without that.
#include <algorithm>
#include <atomic>
#include <functional>
#include <numeric>
#include <random>
#include <span>
#include <string>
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

using namespace quixote;
using namespace quixote::test;
using namespace quixote::detail;

namespace {
using Places = std::vector<PagePlace>;
constexpr size_t kRows = 12000, kGroup = 4000;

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

// PyArrow says in the footer how many data pages a column has. Without that nobody would divide a row group.
std::shared_ptr<const Bytes> WithPageCounts(const Bytes& file, const Places& places) {
  return WithFooter(file, [&](format::FileMetaData& footer) {
    for (size_t g = 0; g < footer.row_groups.size(); ++g)
      for (size_t c = 0; c < footer.row_groups[g].columns.size(); ++c) {
        format::PageEncodingStats pages;
        pages.__set_page_type(format::PageType::DATA_PAGE);
        pages.__set_encoding(format::Encoding::PLAIN);
        pages.__set_count(static_cast<int32_t>(std::ranges::count_if(places, [&](const auto& p) { return p.group == g && p.column == c; })));
        footer.row_groups[g].columns[c].meta_data.__set_encoding_stats({pages});
      }
  });
}

struct Outcome {
  std::vector<Cells> cells;
  std::string error;
  int64_t parts = 0;
  bool operator==(const Outcome& other) const { return cells == other.cells && error == other.error; }
};

Outcome Ask(const std::shared_ptr<const Bytes>& file, size_t available, const std::function<Query(Query)>& above, uint64_t ahead = 2000) {
  ReadAheadSettings().query_bytes = 1 << 20;
  ReadAheadSettings().ahead_bytes = ahead;
  auto runtime = MakeTestRuntime({2, 1, 256 << 20});
  Session session(runtime, 64 << 20);
  Outcome out;
  try {
    const auto plan = parquet_scan::MakeScan(std::make_shared<SomeInMemory>(file, available), RuntimeAccess::Ledger(RuntimeAccess::Bind(session)), {}, 50);
    auto stream = above(QueryAccess::Make(session, std::make_shared<Input>(plan))).Stream({.max_contexts = 4, .profile = true});
    out.cells.resize(stream.schema().fields.size());
    while (const auto batch = stream.Next())
      for (size_t c = 0; c < out.cells.size(); ++c) Append(out.cells[c], *batch, c);
    out.parts = std::ranges::count(stream.profile()->spans, "ParquetScan.RowRange", &TraceSpan::name);
  } catch (const EngineError& error) {
    out.cells.clear();
    out.error = error.what();
  }
  return out;
}
const auto kAll = [](Query query) { return query; };
// Some of each row group.
Query Most(Query query) { return query.Filter(Col("id").Greater(Lit(int64_t{99}))); }

// Finds exactly the pages that the file was made of, for each type and with nulls, for parts that come in any order. In their
// order, each part finds a mark at its front, so it reads only the front of the column and the headers of its own pages.
void AllPages(const KindRows& rows, const PageLayout& layout) {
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
      const std::vector<int64_t> begins{0, 5, 9, made[3].first_row, made[3].first_row + 1, made[4].first_row, made[9].first_row + 7,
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
          if (in_order) CHECK(all.asked - before == expected.size() + dictionary);
        }
        // The header of the last page is not in memory, so its reader gives up.
        std::pmr::vector<parquet_scan::PageLocation> pages;
        CHECK(!parquet_scan::FindPages(SomeInMemory(file, made.back().offset + 1), column, group.rows, begins[7], group.rows, marks, pages));
      }
    }
}

void SameRows(const KindRows& rows, const PageLayout& layout) {
  Places places;
  const auto made = MakeFile(rows.columns, layout, &places);
  const auto file = WithPageCounts(*made, places);
  const auto expected = Ask(file, 0, kAll), most = Ask(file, 0, Most);
  CHECK(expected.cells == rows.cells && expected.error.empty() && most.cells[0].size() == kRows - 100);
  // Without the pages a filter divides nothing, and other scans make eight parts of a row group at most.
  CHECK(most.parts == 0 && expected.parts <= 8 * 3);
  const auto more = Ask(file, SIZE_MAX, kAll), more_most = Ask(file, SIZE_MAX, Most);
  CHECK(more == expected && more_most == most);
  std::printf("  %ld parts, %ld with the pages, %ld with a filter\n", long(expected.parts), long(more.parts), long(more_most.parts));
  CHECK(more.parts > expected.parts && more_most.parts == more.parts);
  // Only the first row groups are in memory.
  const auto half = Ask(file, file->size() / 2, Most);
  CHECK(half == most && half.parts > 0 && half.parts < more_most.parts);
  // Of this column, only the front.
  const auto ids = [](Query query) { return Most(query.Select({Col("id")})); };
  const auto end = std::ranges::find_if(places, [](const auto& place) { return place.column == 1; })->offset;
  CHECK(Ask(file, end, ids).parts > 0 && Ask(file, end / 2, ids).parts == 0);
}

// A damaged page gives the same error as without the walk, and none if no row needs it.
void DamagedPages(const KindRows& rows, const PageLayout& layout) {
  Places places;
  const auto made = MakeFile(rows.columns, layout, &places);
  const auto file = WithPageCounts(*made, places);
  const auto first_rows = [](Query query) { return query.Filter(Col("id").Less(Lit(int64_t{100}))); };
  size_t errors = 0, runs = 0;
  for (size_t p = 0; p < places.size(); p += 1 + places.size() / 12)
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
}  // namespace

int main() {
  for (const bool nulls : {false, true}) {
    const auto rows = AnyRows(kRows, kGroup, nulls, 5 + nulls);
    for (const bool v2 : {false, true}) {
      const PageLayout layout{.group_rows = kGroup, .page_rows = 100, .version_2 = v2};
      RUN(AllPages(rows, layout));
      RUN(SameRows(rows, layout));
    }
  }
  auto rows = AnyRows(kRows, kGroup, true, 7);
  std::vector<PageColumn> few;
  for (const size_t c : {0, 1, 12, 25, 40}) few.push_back(std::move(rows.columns[c]));
  rows.columns = std::move(few);
  RUN(DamagedPages(rows, {.group_rows = kGroup, .page_rows = 100}));
}
