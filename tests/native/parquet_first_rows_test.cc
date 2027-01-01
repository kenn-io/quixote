// SPDX-License-Identifier: MIT
// A LIMIT behind a filter takes the first rows that pass, in the order of the file. Once a scan knows enough of them, it reads
// nothing for the rows behind them, however long the first ones take.
#include <algorithm>
#include <array>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <functional>
#include <memory>
#include <numeric>
#include <optional>
#include <set>
#include <span>
#include <string>
#include <utility>
#include <vector>

#include "array_fixture.h"
#include "check.h"
#include "chosen_order.h"
#include "parquet/file.h"
#include "parquet/file_metadata.h"
#include "parquet_pages.h"
#include "query.h"
#include "quixote/file.h"
#include "quixote/parquet.h"
#include "quixote/sql.h"
#include "runtime_factory.h"

using namespace quixote;
using namespace quixote::detail;
using namespace quixote::test;

namespace {
constexpr size_t kGroups = 12, kGroup = 1000, kRows = kGroups * kGroup, kContexts = 4;

struct TwelveGroups {
  // Of each row group, the rows 100, 101, 350, 600 and 999 have a 7 in `key`.
  static bool Passes(size_t row) {
    const auto place = row % kGroup;
    return place == 100 || place == 101 || place == 350 || place == 600 || place == 999;
  }
  explicit TwelveGroups(PageLayout layout) {
    std::vector<int64_t> row(kRows), key(kRows), first(kRows), second(kRows);
    std::vector<std::optional<std::string>> text(kRows), note(kRows);
    for (size_t i = 0; i < kRows; ++i) {
      row[i] = i, first[i] = i * 3, second[i] = i * 5;
      key[i] = Passes(i) ? 7 : i % 7;
      text[i] = std::string(Passes(i) ? "found it" : i % 3 ? "nothing" : "a find") + std::to_string(i % 50);
      note[i] = std::string(i % 4 ? "good" : "bad") + std::to_string(i % 40);
    }
    bytes = MakeFile({Integers("key", key), Integers("row", row), Integers("first", first), Integers("second", second),
                      Texts("text", text, Coding::Dictionary), Texts("note", note, Coding::Dictionary)}, layout);
  }
  std::shared_ptr<const Bytes> bytes;
};

// Every read is a step of its own. `on_read` runs before it, and knows the row group and the column.
struct Watched {
  std::shared_ptr<const Bytes> bytes;
  std::vector<std::vector<parquet_scan::ColumnRange>> chunks;
  std::function<void(size_t group, size_t column)> on_read;
  bool slow = false;  // Each read takes longer than one from memory may take.
  void Read(int64_t offset, std::span<std::byte> to) const {
    // Not asleep: Windows would take many milliseconds.
    for (const auto began = std::chrono::steady_clock::now(); slow && std::chrono::steady_clock::now() - began < std::chrono::microseconds(70);) {}
    if (on_read)
      for (size_t g = 0; g < chunks.size(); ++g)
        for (size_t c = 0; c < chunks[g].size(); ++c)
          if (offset >= chunks[g][c].offset && offset < chunks[g][c].offset + chunks[g][c].length) on_read(g, c);
    std::memcpy(to.data(), bytes->data() + offset, to.size());
  }
};
struct WatchedFile final : parquet_scan::File {
  explicit WatchedFile(std::shared_ptr<Watched> watched) : watched(std::move(watched)) {}
  int64_t size() const override { return static_cast<int64_t>(watched->bytes->size()); }
  bool CanReadAvailable() const noexcept override { return false; }
  std::size_t ReadAvailable(int64_t, std::span<std::byte>) const override { return 0; }
  void Read(int64_t offset, std::span<std::byte> to) const override { watched->Read(offset, to); }
  const std::shared_ptr<Watched> watched;
};
// The same for a file that the application reads.
struct WatchedObject final : RandomAccessFile {
  explicit WatchedObject(std::shared_ptr<Watched> watched) : watched(std::move(watched)) {}
  uint64_t size() const override { return watched->bytes->size(); }
  std::size_t ReadAt(uint64_t offset, std::span<std::byte> to, const CancelToken&) override {
    watched->Read(static_cast<int64_t>(offset), to);
    return to.size();
  }
  const std::shared_ptr<Watched> watched;
};

struct Fixture {
  explicit Fixture(const TwelveGroups& table, std::vector<RowRange> hidden = {}, bool of_application = false) {
    std::tie(runtime, order) = ChosenOrder::Make({kContexts, kContexts, 256 << 20}, ChosenOrder::Calls::AreSteps);
    session.emplace(runtime, 128 << 20);
    file->bytes = table.bytes;
    const auto local = std::make_shared<WatchedFile>(file);
    const auto metadata = parquet_scan::ReadMetadata(*local, {});
    for (const auto& group : metadata.groups) {
      auto& chunks = file->chunks.emplace_back();
      for (size_t c = 0; c < 6; ++c) chunks.push_back(group.Column(c));
    }
    if (of_application) {
      scan = ScanParquet(*session, std::vector<ParquetFile>{{.file = std::make_shared<WatchedObject>(file)}});
    } else {
      scan = QueryAccess::Make(*session, std::make_shared<Input>(parquet_scan::MakeScan(
          {{.file = local, .hidden = std::move(hidden)}}, RuntimeAccess::Ledger(RuntimeAccess::Bind(*session)))));
    }
  }
  // The values of `row` in the result.
  std::vector<int64_t> Rows(const std::function<Query(const Query&)>& make) {
    auto stream = make(*scan).Stream();
    std::vector<int64_t> rows;
    for (;;) {
      order->RunAll();
      CHECK(stream.WaitFor(std::chrono::milliseconds(0)));  // Otherwise a wake is missing.
      const auto batch = stream.Next();
      if (!batch) break;
      for (const auto& value : Values(Table::FromBatches(batch->schema(), {*batch}))) rows.push_back(*value);
    }
    order->RunAll();
    CHECK(runtime->stats().active_reserved_bytes == 0);
    return rows;
  }
  std::shared_ptr<Runtime> runtime;
  ChosenOrder* order;
  std::optional<Session> session;
  std::shared_ptr<Watched> file = std::make_shared<Watched>();
  std::optional<Query> scan;
};

std::vector<int64_t> Expected(size_t limit, size_t offset = 0, const std::function<bool(size_t)>& passes = TwelveGroups::Passes) {
  std::vector<int64_t> rows;
  for (size_t i = 0; i < kRows; ++i) if (passes(i)) rows.push_back(i);
  rows.erase(rows.begin(), rows.begin() + std::min(offset, rows.size()));
  rows.resize(std::min(limit, rows.size()));
  return rows;
}
Query Matches(const Query& scan) {
  return scan.Filter(Col("key").Equal(Lit(int64_t{7}))).Select({Col("row"), Col("first"), Col("second")});
}

// The filter has found two rows in the first page, but their other columns take very long. Meanwhile all other contexts run
// until none can go on. After two more row groups, twelve rows are known.
void ASlowFirstRowGroup(const TwelveGroups& table, uint64_t seed) {
  Fixture f(table);
  f.order->Seed(seed);
  std::set<size_t> read;
  bool waited = false;
  f.file->on_read = [&](size_t group, size_t column) {
    read.insert(group);
    if (group || !column || std::exchange(waited, true)) return;
    f.order->RunOthers();
  };
  CHECK(f.Rows([](const Query& scan) { return Matches(scan).Limit(10); }) == Expected(10));
  // So one of the contexts can begin a second row group, and nobody goes on after that.
  CHECK(waited && *read.rbegin() <= kContexts);
}

// The two rows of the first page are enough. The filter has been to other row groups by then, and has found rows there too, but
// nobody reads any other column for them. One of these row groups has just begun with that: it stops before the next column.
void RowGroupsThatWereBegun(const TwelveGroups& table, uint64_t seed, bool of_application) {
  Fixture f(table, {}, of_application);
  f.order->Seed(seed);
  size_t behind = 0;
  bool known = false, waited = false;
  f.file->on_read = [&](size_t group, size_t column) {
    if (!group && column) known = true;
    else if (known && column) ++behind;
    else if (column && !std::exchange(waited, true)) while (!known && f.order->RunSteps(1)) {}
  };
  CHECK(f.Rows([](const Query& scan) { return Matches(scan).Limit(2); }) == Expected(2));
  CHECK(known && !behind);
}

// Every second match finds a partner.
Query Partners(Fixture& f, const Query& matches) {
  return matches.Join(f.session->Sql("SELECT range * 200 AS even FROM range(60)").Select({Col("even")}), {"row"}, {"even"});
}
bool HasPartner(size_t row) { return TwelveGroups::Passes(row) && row % 200 == 0; }

// Nobody knows how many matches the limit needs, as some find no partner. The disk is slow, and the first row group takes very long.
// The others do not begin one row group after the other meanwhile, since its reads would have to wait behind theirs. Once it is
// out, all go on, and not only the one who has read it, also if none of the first row groups has a match.
void ASlowFirstRowGroupBelowAJoin(const TwelveGroups& table, uint64_t seed, bool matches) {
  Fixture f(table);
  f.order->Seed(seed);
  f.file->slow = true;
  std::set<size_t> read;
  bool waited = false;
  size_t go_on = 0;
  f.file->on_read = [&](size_t group, size_t column) {
    if (!waited) read.insert(group);
    else if (group > *read.rbegin() && !go_on) go_on = 1 + f.order->waiting();
    if (group || waited || (matches && !column)) return;
    f.order->RunOthers();
    waited = true;
  };
  const auto first = matches ? 0 : 6 * kGroup;
  CHECK(f.Rows([&](const Query& scan) { return Partners(f, Matches(scan).Filter(Col("row").GreaterEqual(Lit(int64_t(first))))).Limit(10); }) ==
        Expected(10, 0, [&](size_t row) { return HasPartner(row) && row >= first; }));
  // One of them can begin a second one, if it does not know yet that the disk is slow.
  CHECK(waited && *read.rbegin() <= kContexts);
  CHECK(go_on > 1);
}

// One row group is all there is. Without an index it is not divided, so three of the four contexts have nothing to read.
void MoreContextsThanRowGroups() {
  const TwelveGroups table({.group_rows = kRows, .page_rows = 200});
  for (uint64_t seed = 0; seed < 10; ++seed) {
    Fixture f(table);
    CHECK(f.file->chunks.size() == 1);
    f.order->Seed(seed);
    f.file->slow = seed % 2;
    CHECK(f.Rows([&](const Query& scan) { return Partners(f, Matches(scan)).Limit(3); }) == Expected(3, 0, HasPartner));
    CHECK(f.Rows([](const Query& scan) { return Matches(scan).Limit(3); }) == Expected(3));
  }
}

// However many row groups the limit needs, those who wait for the first ones go on in time.
void BelowAJoinInAnyOrder(const TwelveGroups& table) {
  for (uint64_t seed = 0; seed < 60; ++seed) {
    const size_t limit = std::array{1, 3, 6, 11, 12, 20}[seed % 6];
    Fixture f(table);
    CHECK(f.file->chunks.size() == kGroups);
    f.order->Seed(seed);
    f.order->LetSomeWait(1 + seed % 5);
    f.file->slow = true;
    const auto query = Partners(f, Matches(*f.scan)).Limit(limit);
    if (seed % 2) CHECK(f.Rows([&](const Query&) { return query; }) == Expected(limit, 0, HasPartner));
    else CHECK(f.order->RunForASlowCaller(*f.session, query, 128 << 20) == std::min<size_t>(limit, kGroups));
  }
}

// In any order of steps, with an offset, and with more rows than there are.
void AnyOrder(const TwelveGroups& table) {
  const size_t limits[]{1, 2, 5, 6, 11, 23, 59, 60, 61, 1000, 3000, 7000};
  const auto text = Col("text").Contains("found");
  for (uint64_t seed = 0; seed < 360; ++seed) {
    const size_t limit = limits[seed % std::size(limits)], offset = seed % 3 ? seed % 13 : 0;
    std::function<bool(size_t)> passes = TwelveGroups::Passes;
    std::function<Query(const Query&)> make = Matches;
    std::vector<RowRange> hidden;
    switch (seed / 12 % 5) {
      case 0: break;
      case 1: make = [&](const Query& scan) { return scan.Filter(text).Select({Col("row"), Col("first")}); }; break;
      case 2:  // A text that must not be there is looked for last, in the rows that are left by then.
        make = [&](const Query& scan) { return scan.Filter(text.And(Col("note").Contains("bad").Not())).Select({Col("row"), Col("second")}); };
        passes = [](size_t row) { return TwelveGroups::Passes(row) && row % 4; };
        break;
      default:  // The first match of each row group is hidden, and rows that would not pass.
        for (size_t g = 0; g < kGroups; ++g) hidden.push_back({g * kGroup + 95, g * kGroup + 101});
        const auto is_hidden = [](size_t row) { return row % kGroup >= 95 && row % kGroup < 101; };
        if (seed / 12 % 5 == 3) {
          passes = [=](size_t row) { return TwelveGroups::Passes(row) && !is_hidden(row); };
        } else {
          passes = [=](size_t row) { return !is_hidden(row); };
          make = [](const Query& scan) { return scan.Select({Col("row"), Col("first")}); };
        }
    }
    Fixture f(table, std::move(hidden));
    f.order->Seed(seed);
    f.order->LetSomeWait(1 + seed % 5);
    CHECK(f.Rows([&](const Query& scan) { return make(scan).Limit(limit, offset); }) == Expected(limit, offset, passes));
  }
}

// Something between the filter and the limit needs all rows, or a different number of them.
void OnlyRightUnderTheLimit(const TwelveGroups& table) {
  Fixture f(table);
  CHECK(f.Rows([](const Query& scan) { return Matches(scan).Sort({{"row", true}}).Limit(2); }) == (std::vector<int64_t>{11999, 11600}));
  CHECK(f.Rows([](const Query& scan) { return Matches(scan).Select({Col("row").Modulo(Lit(int64_t{10})).Alias("row")}).Distinct().Sort({{"row"}}).Limit(3); }) ==
        (std::vector<int64_t>{0, 1, 9}));
  const auto rows = Expected(kRows);
  CHECK(f.Rows([](const Query& scan) { return Matches(scan).Select({Col("row").Sum()}).Limit(1); }) ==
        (std::vector<int64_t>{std::accumulate(rows.begin(), rows.end(), int64_t{0})}));
  CHECK(f.Rows([](const Query& scan) { return Matches(scan).Limit(0); }).empty());
}
}  // namespace

int main() {
  parquet_scan::HostReadAhead().window = 0;  // Column by column, as without memory to read ahead.
  MoreContextsThanRowGroups();
  for (const bool index : {false, true}) {
    const TwelveGroups table({.group_rows = kGroup, .page_rows = 200, .index = index});
    for (uint64_t seed = 0; seed < 20; ++seed) ASlowFirstRowGroupBelowAJoin(table, seed, seed % 2);
    BelowAJoinInAnyOrder(table);
    for (uint64_t seed = 0; seed < 50; ++seed) ASlowFirstRowGroup(table, seed), RowGroupsThatWereBegun(table, seed, false), RowGroupsThatWereBegun(table, seed, true);
    AnyOrder(table);
    OnlyRightUnderTheLimit(table);
  }
}
