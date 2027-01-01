// SPDX-License-Identifier: MIT
// ORDER BY with LIMIT and OFFSET. A sort keeps the rows up to the end of the page and no others, and gives out only the page,
// wherever it has these rows: in heaps, in memory, on disk, or in memory first and then on disk.
#include <algorithm>
#include <filesystem>
#include <iostream>
#include <numeric>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "array_fixture.h"
#include "check.h"
#include "chosen_order.h"
#include "query.h"
#include "quixote/sql.h"
#include "run_test.h"
#include "runtime.h"
#include "runtime_factory.h"
#include "sort.h"
#include "test_platform.h"

using namespace quixote;
using namespace quixote::detail;

namespace {
struct Directory {
  ~Directory() { std::error_code ignored; std::filesystem::remove_all(path, ignored); }
  const std::filesystem::path path = MakeTestDirectory("quixote-sort-pages");
};

struct Steps {
  explicit Steps(SortStepRows steps) { sort_step_rows = steps; }
  ~Steps() { sort_step_rows = {}; }
};

// Row i has the key k, which 30 rows share. They keep the order of i.
constexpr int64_t kRows = 12'000, kKeys = 400;
int64_t Key(int64_t i) { return i * 7919 % kKeys; }

const Table& Rows() {
  static const Table rows = [] {
    const Steps small({.output = 500});
    Session session(Runtime::Make({1, 1, 256 << 20}), 64 << 20);
    return session.Sql("SELECT i, i * 7919 % " + std::to_string(kKeys) + " AS k FROM range(" + std::to_string(kRows) + ") AS q(i) ORDER BY i").Collect();
  }();
  return rows;
}

struct Page { int64_t limit, offset; };
std::string Sql(Page page) { return " LIMIT " + std::to_string(page.limit) + " OFFSET " + std::to_string(page.offset); }

std::vector<int64_t> Expected(Page page) {
  static const std::vector<int64_t> all = [] {
    std::vector<int64_t> rows(kRows);
    std::iota(rows.begin(), rows.end(), int64_t{0});
    std::ranges::stable_sort(rows, {}, Key);
    return rows;
  }();
  const auto begin = std::min(page.offset, kRows), end = begin + std::min(page.limit, kRows - begin);
  return {all.begin() + begin, all.begin() + end};
}

struct Result { std::vector<int64_t> rows; uint64_t written; };

// The first column of a query. The seed decides in which order the contexts take their steps.
Result Run(const std::string& sql, size_t contexts, uint64_t memory, unsigned seed, const std::filesystem::path& disk = {}) {
  Rows();  // They need steps of another size.
  const Steps small({.order = 700, .output = 300, .heap = 64, .heaps = 256, .sample = 256, .cut = 4, .spill_heap = 64, .free = contexts == 1 ? size_t{4 << 10} : size_t{16 << 10}, .piece = 4 << 10});
  const auto [runtime, order] = ChosenOrder::Make({contexts, 1, 256 << 20, disk});
  order->Seed(seed);
  Result out{};
  {
    Session session(runtime, memory);
    session.RegisterTable("t", Rows());
    auto stream = session.Sql(sql).Stream();
    for (;;) {
      order->RunAll();
      CHECK(stream.WaitFor(std::chrono::milliseconds(0)));  // Otherwise a context was not woken.
      const auto batch = stream.Next();
      if (!batch) break;
      for (const auto& cell : Values(Table::FromBatches(batch->schema(), {*batch}), 0)) out.rows.push_back(*cell);
    }
  }
  const auto stats = runtime->stats();
  CHECK(!stats.working_live_bytes && !stats.active_reserved_bytes && !stats.spilled_bytes);
  out.written = stats.total_spilled_bytes;
  return out;
}

// The end of a page decides how the sort finds the rows: one heap, one for each context, a bound for the rows that come later,
// or all rows. Then there are those at the last row and behind it.
const std::vector<Page> pages{{5, 3}, {10, 54}, {10, 55}, {100, 100}, {10, 400}, {700, 900}, {1, 2999}, {1, 3000}, {2000, 5000}, {500, 11'000},
                              {10, 11'995}, {10, 11'999}, {10, 12'000}, {10, 50'000}, {int64_t{1} << 62, 11'990}};
// The columns are computed, so they count towards the memory of the query.
const std::string made = "(SELECT i + 0 AS i, k + 0 AS k FROM t) AS t";

void EveryPageHasItsRows(const std::filesystem::path& disk) {
  for (const auto page : pages)
    for (const size_t contexts : {1, 4})
      for (const auto& directory : {std::filesystem::path(), disk})
        // A sort by a list makes a key of bytes first, and drops it at the end.
        for (const auto& from : {std::string("t ORDER BY k"), made + " ORDER BY k", made + " ORDER BY [k]"}) {
          const auto got = Run("SELECT i FROM " + from + Sql(page), contexts, 32 << 20, unsigned(page.offset), directory);
          if (got.rows != Expected(page)) std::cerr << from << Sql(page) << " with " << contexts << " contexts" << (directory.empty() ? "" : " and a disk") << std::endl;
          CHECK(got.rows == Expected(page) && !got.written);
        }
  // Without a last row, as in "all from here on" through the C++ interface.
  Session session(Runtime::Make({2, 1, 256 << 20}), 64 << 20);
  const auto rest = Values(session.FromTable(Rows()).Sort({{"k"}}).Limit(UINT64_MAX, 11'990).Collect());
  CHECK(std::ranges::equal(rest, Expected({10, 11'990})));
}

// The window keeps the rows that the sort below it gives out. So with some of these limits the sort writes the rest of the page
// to disk, and the rows before the page are not in there any more.
void PagesOnDisk(const std::filesystem::path& disk) {
  size_t on_disk = 0;
  for (const auto& [limit, offset] : {Page{6000, 2500}, {3000, 8000}, {100, 11'950}}) {
    const auto page = "(SELECT i, k FROM " + made + " ORDER BY k" + Sql({limit, offset}) + ") AS p";
    for (const auto& sql : {"SELECT i, k FROM " + page, "SELECT i, max(k) OVER () AS m, count(*) OVER () AS n FROM " + page})
      for (const size_t contexts : {1, 4})
        for (uint64_t kib = 1600; kib > 250; kib = kib * 7 / 8) {
          const auto got = Run(sql, contexts, kib << 10, unsigned(kib), disk);
          if (got.rows != Expected({limit, offset})) std::cerr << sql << " with " << contexts << " contexts in " << kib << " KiB" << std::endl;
          CHECK(got.rows == Expected({limit, offset}));
          on_disk += got.written > 0;
        }
  }
  std::cout << "  " << on_disk << " sorts on disk" << std::endl;
  CHECK(on_disk > 20);
}

// A page costs about as much as all rows up to its end. Without a disk, there is no memory here to sort all rows.
void APageNeedsNoOtherRows() {
  const std::string values = "(VALUES (0), (1), (2), (3)) AS v(n)";
  const std::vector<std::string> inputs{
      "(SELECT i + n * 12000 AS i, k + 0 AS k FROM t, " + values + " WHERE n < 2 UNION ALL SELECT i + n * 12000, k + 0 FROM t, " + values + " WHERE n > 1) AS t",
      "(SELECT i, max(k) AS k FROM t GROUP BY i UNION ALL SELECT i + n * 12000, k + 0 FROM t, " + values + " WHERE n > 0) AS t",
  };
  const std::string rows = "SELECT i, k, i + 1 AS j FROM ";
  const std::vector<std::pair<std::string, uint64_t>> sorts{
      {rows + inputs[0] + " ORDER BY k, i", 1500}, {rows + inputs[1] + " ORDER BY k, i", 1500}, {rows + inputs[0] + " ORDER BY [k], i", 2700},
      // A selection of columns stands between the sort and the limit.
      {"SELECT i, j FROM (" + rows + inputs[0] + " ORDER BY k, i) AS s", 1500}};
  for (const auto& [sorted, kib] : sorts)
    for (const size_t contexts : {1, 4}) {
      const auto all = Run(sorted, contexts, 32 << 20, 1).rows;
      CHECK(all.size() == size_t(4 * kRows));
      bool fits = true;
      try {
        Run(sorted, contexts, kib << 10, 1);
      } catch (const EngineError& error) {
        fits = error.code() != ErrorCode::ResourceLimit;
      }
      const auto page = Run(sorted + Sql({20, 2100}), contexts, kib << 10, 1).rows;
      CHECK(!fits && std::ranges::equal(page, std::span(all).subspan(2100, 20)));
    }
}

// A page far down in a table of very many small batches. What the sort notes about the batches takes more memory than what it needs for
// the rows. But a heap for all rows up to the end of the page is slow, and can need more than that. So the sort may only go on with one if
// the whole table does not fit.
void PagesOfTinyBatches() {
  constexpr uint64_t kAll = 45'000;
  struct Case { std::string value; uint64_t rows; Page page; uint64_t memory; };
  Session session(MakeTestRuntime({4, 1, 256 << 20}), 128 << 20);
  for (const auto& [value, rows, page, memory] : {Case{"range / 3.0", 100, {2250, 15'000}, 3 << 20}, {"range / 3.0", 15, {2250, 15'000}, 3 << 20}, {"[range]", 15, {15'000, 5625}, 4 << 20}}) {
    session.RegisterTable("t", InBatchesOf(rows, session.Sql("SELECT range AS i, (range * 7919) % 199 AS s, " + value + " AS d FROM range(" + std::to_string(kAll) + ")").Collect()));
    // Behind a filter there are no more rows than before it. It copies them, so small batches need some more memory.
    for (const std::string filter : {"", "WHERE i % 10 < 9 "}) {
      if (!filter.empty() && value == "[range]") continue;
      const std::string sorted = "SELECT i, d FROM t " + filter + "ORDER BY s, i";
      const auto all = Values(session.Sql(sorted).Collect());
      const auto looks = BatchesAddedUp().load();
      const auto got = session.Sql(sorted + Sql(page)).Collect({.memory_limit = memory + (filter.empty() || rows > 15 ? 0 : 1 << 20), .profile = true});
      CHECK(std::ranges::equal(Values(got), std::span(all).subspan(page.offset, page.limit)));
      CHECK(BatchesAddedUp() - looks < 5 * kAll / rows);  // Not all of them again for each new one.
      const auto profile = got.profile();
      const auto steps = [&](std::string_view name) { return std::ranges::count(profile->spans, name, &TraceSpan::name); };
      CHECK(steps("Sort.Order") > 0 && steps("TopK.Order") == 0);
    }
  }
  // If not all of them fit, or nobody knows how many come, a heap for a few rows lets go of most batches.
  session.RegisterTable("t", InBatchesOf(15, session.Sql("SELECT range AS i, (range * 7919) % 199 AS s, range / 3.0 AS d FROM range(90000)").Collect()));
  for (const std::string from : {"t WHERE i >= 0", "(SELECT * FROM t UNION ALL SELECT * FROM t WHERE i < 0) AS u"}) {
    const auto first = "SELECT i, d FROM " + from + " ORDER BY s, i LIMIT 2100";
    CHECK(Values(session.Sql(first).Collect({.memory_limit = 1100 << 10})) == Values(session.Sql(first).Collect()));
  }
}
}  // namespace

int main() {
  const Directory disk;
  RUN(EveryPageHasItsRows(disk.path));
  RUN(PagesOnDisk(disk.path));
  RUN(APageNeedsNoOtherRows());
  RUN(PagesOfTinyBatches());
}
