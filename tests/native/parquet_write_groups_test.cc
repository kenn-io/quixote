// SPDX-License-Identifier: MIT
// The writer has many row groups at once, and any thread encodes any column of them. The file must be the same to the byte as with
// one thread, whatever the order of the steps. With little memory a column can have a simpler encoding, as with one thread, and the
// rows are the same. Or the write ends in the memory error.
//
//   parquet_write_groups_test      a sample of the orders, limits and requests, in a few seconds
//   parquet_write_groups_test all  many more orders and limits, and every request, in more than an hour
//   parquet_write_groups_test all 7 56  the part with the number 7 of 56, which are from 0 to 55
#include <algorithm>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <map>
#include <memory>
#include <optional>
#include <random>
#include <span>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include "check.h"
#include "chosen_order.h"
#include "parquet/file.h"
#include "parquet/write.h"
#include "parquet_files.h"
#include "query.h"
#include "quixote/error.h"
#include "quixote/parquet.h"
#include "quixote/sql.h"
#include "run_test.h"
#include "runtime.h"
#include "runtime_factory.h"
#include "show_row.h"
#include "stands_at_wakes.h"
#include "test_platform.h"
#include "utf8.h"

using namespace quixote;
using namespace quixote::detail;

namespace {
const uint64_t kUsualRows = RowsPerContext();  // Before a ChosenOrder changes it.

// The memory of a query that says no to `times` requests from number `first` on, and to number `again`.
struct Refused { size_t first = SIZE_MAX, times = 0, again = SIZE_MAX; };
struct Refusing final : BudgetState {
  using BudgetState::BudgetState;
  std::optional<uint64_t> Reserve(uint64_t bytes, bool optional) override {
    if (++asked == refused.again || (asked >= refused.first && asked - refused.first < refused.times)) {
      if (optional) return {};
      throw EngineError(ErrorCode::ResourceLimit, "refused by the test");
    }
    const auto granted = BudgetState::Reserve(bytes, optional);
    if (stands && after_wake) after_wake();
    return granted;
  }
  size_t asked = 0;
  bool stands = false;  // See Setting::stand.
  Refused refused;
};

// Keeps the bytes, and can fail with one of its calls.
struct File final : parquet_write::WriteFile {
  void Write(std::span<const std::byte> part) override {
    if (++calls == broken) throw EngineError(ErrorCode::IO, "broken by the test");
    bytes.append(reinterpret_cast<const char*>(part.data()), part.size());
  }
  void Finish() override { finished = true; }
  void RequestCancel() noexcept override {}
  std::string bytes;
  size_t calls = 0, broken = SIZE_MAX;
  bool finished = false;
};

const std::string kTable =
    "SELECT i AS a, i % 7 AS b, CASE WHEN i % 5 > 0 THEN 'text ' || (i * 31 % 503)::VARCHAR END AS c, (i * 7919 % 10007) / 8.0::DOUBLE AS d,"
    " CASE WHEN i % 11 > 2 THEN [i, i * 3, NULL] END AS e, (i % 3)::INTEGER AS f FROM range(12000) AS r(i)";
const std::vector<std::string> kSources{
    "SELECT * FROM t", "SELECT * FROM t WHERE b > 1", "SELECT a + 1 AS a, c, c || 'x' AS g FROM t", "SELECT * FROM t ORDER BY d, a",
    "SELECT * FROM t LIMIT 5321", "SELECT * FROM t ORDER BY d DESC, a LIMIT 7777 OFFSET 100", "SELECT f FROM t", "SELECT * FROM t WHERE a < 0"};

const Table& Rows() {
  // In batches of all lengths, so that row groups begin and end inside of them.
  static const Table table = [] {
    Session session(MakeTestRuntime({1, 1, 256 << 20}), 128 << 20);
    const auto all = session.Sql(kTable).Collect();
    CHECK(all.num_rows() == 12000);
    std::string sql;
    for (int64_t begin = 0, rows = 1; begin < 12000; begin += rows, rows = rows * 3 % 1601 + 1)
      sql += (sql.empty() ? "" : " UNION ALL ") + std::string("SELECT * FROM t WHERE a >= ") + std::to_string(begin) + " AND a < " + std::to_string(std::min<int64_t>(begin + rows, 12000));
    session.RegisterTable("t", all);
    return session.Sql(sql + " ORDER BY a").Collect();
  }();
  return table;
}

struct Outcome {
  std::string bytes;    // of the file, if it is complete
  std::optional<ErrorCode> error;
  size_t asked = 0, steps = 0, groups = 0;  // `groups` is the most at once.
  // How many groups began beside one other at most, as long as three or more were usual: one that goes to the file can still
  // be there when the next one begins.
  size_t alone = 0;
  uint64_t spilled = 0;
  size_t ahead = 0;  // How many row groups of a file had been read before the one in front of them.
};

struct Setting {
  size_t threads = 1;
  uint64_t seed = 0, limit = 64 << 20;
  Refused refused = {};
  size_t broken = SIZE_MAX, cancel = SIZE_MAX;  // The call of the file that fails, and after how many steps somebody cancels.
  uint32_t group_rows = 500, page_rows = 128;
  ParquetCompression compression = ParquetWriteOptions().compression;
  std::filesystem::path disk = {};  // For a sort that does not fit.
  const Table* table = nullptr;     // Instead of Rows().
  size_t odds = 1;                  // See ChosenOrder::LetSomeWait().
  size_t stand = 0;  // If not 0: at one in so many requests for memory, a context stands still with it while the others go on.
  std::shared_ptr<const test::Bytes> copied = nullptr;  // A Parquet file, as table `file`. Each of its reads is a step of its own.
};

Outcome Write(const std::string& sql, const Setting& setting) {
  Outcome out;
  auto [runtime, order] = ChosenOrder::Make({setting.threads, 1, 256 << 20, setting.disk}, setting.copied ? ChosenOrder::Calls::AreSteps : ChosenOrder::Calls::HaveThreads);
  order->Seed(setting.seed);
  order->LetSomeWait(setting.odds);
  order->StandAtWakes(setting.stand);
  std::shared_ptr<Refusing> state;
  auto file = std::make_shared<File>();
  file->broken = setting.broken;
  {
    Session session(runtime, 128 << 20);
    session.RegisterTable("t", setting.table ? *setting.table : Rows());
    if (setting.copied) session.RegisterQuery("file", ScanParquet(session, {{.file = std::make_shared<test::Remote>(setting.copied)}}));
    ParquetWriteOptions options;
    options.compression = setting.compression;
    options.row_group_rows = setting.group_rows;
    options.page_rows = std::min(setting.group_rows, setting.page_rows);
    try {
      auto write = parquet_write::StartWrite(session.Sql(sql), file, options, {.memory_limit = setting.limit, .profile = true}, nullptr, [&](QueryBudget& budget) {
        if (state) return;
        state = std::make_shared<Refusing>(budget.state()->ledger, setting.limit, budget.state()->reservation);
        state->refused = setting.refused;
        state->stands = setting.stand;
        const_cast<std::shared_ptr<BudgetState>&>(budget.state()) = state;
      });
      if (setting.cancel == SIZE_MAX) {
        order->RunAll();
        if (!write.WaitFor(std::chrono::milliseconds(0))) throw std::logic_error("the query stands still");
      } else {
        order->RunSteps(setting.cancel);
        write.Cancel();
        order->RunAll();
      }
      const auto profile = write.Finish();
      for (const auto& step : profile->operators) out.spilled += step.spill_bytes_written;
      // When each row group began and ended.
      const auto groups = [&](std::string_view name) {
        std::vector<std::pair<uint64_t, uint64_t>> spans;
        for (const auto& span : profile->spans)
          if (span.name == name) spans.emplace_back(span.start_ns, span.end_ns);
        std::ranges::sort(spans);
        return spans;
      };
      std::vector<uint64_t> open;
      for (const auto& [start, end] : groups("ParquetWrite.RowGroup")) {
        std::erase_if(open, [&](uint64_t other) { return other <= start; });
        open.push_back(end);
        out.groups = std::max(out.groups, open.size());
        out.alone += open.size() < 3;
      }
      uint64_t before = 0;
      for (const auto& [start, end] : groups("ParquetScan.RowGroup")) out.ahead += end < std::exchange(before, end);
      CHECK(file->finished);
      out.bytes = std::move(file->bytes);
    } catch (const EngineError& error) {
      out.error = error.code();
      CHECK(!file->finished);
    }
    order->RunAll();
  }
  const auto stats = runtime->stats();
  CHECK(!stats.working_live_bytes && !stats.active_reserved_bytes);
  if (state) {
    out.asked = state->asked;
    CHECK(!state->Used());
  }
  return out;
}

std::string Show(const std::string& sql, const Setting& s) {
  return sql + "\n  with " + std::to_string(s.threads) + " threads, seed " + std::to_string(s.seed) + ", " + std::to_string(s.limit) + " bytes, " +
         std::to_string(s.refused.times) + " requests refused from " + std::to_string(s.refused.first) + ", broken " + std::to_string(s.broken) + ", cancelled " + std::to_string(s.cancel);
}

std::vector<std::string> Read(const std::string& bytes) {
  static const struct Folder {
    ~Folder() { std::error_code ignored; std::filesystem::remove_all(path, ignored); }
    const std::filesystem::path path = MakeTestDirectory("quixote-write-groups");
  } folder;
  const auto path = (folder.path / "t.parquet").string();
  std::ofstream(path, std::ios::binary | std::ios::trunc).write(bytes.data(), std::streamsize(bytes.size()));
  Session session(MakeTestRuntime({1, 1, 256 << 20}), 128 << 20);
  std::vector<std::string> rows;
  const auto table = ScanParquet(session, path).Collect();
  for (const auto& batch : table.batches())
    for (uint64_t row = 0; row < batch.num_rows(); ++row) rows.push_back(ShowRow(batch, row));
  return rows;
}

size_t simpler = 0;  // How many files had other bytes and the same rows.
bool all = false;    // Whether to try more than a sample.
size_t part = 0, parts = 1;  // Which part of `all`.

// Whether the file is complete. If not, the error is one of these.
bool Same(const std::string& sql, const Setting& setting, const std::string& expected, std::initializer_list<ErrorCode> errors, Outcome* outcome = nullptr) try {
  auto got = Write(sql, setting);
  if (got.error) {
    CHECK(std::ranges::count(errors, *got.error));
  } else if (got.bytes != expected) {
    CHECK(std::ranges::count(errors, ErrorCode::ResourceLimit) && Read(got.bytes) == Read(expected));
    ++simpler;
  }
  const bool complete = !got.error;
  if (outcome) *outcome = std::move(got);
  return complete;
} catch (...) {
  std::cerr << Show(sql, setting) << std::endl;
  throw;
}

std::string Alone(const std::string& sql) {
  const auto one = Write(sql, {});
  // The next group can begin while the last column of the one before it goes to the file.
  CHECK(!one.error && one.groups <= 2 && one.bytes.size() > 100);
  return one.bytes;
}

void SameBytes() {
  size_t most = 0, small = 0, limits = 0;
  for (const auto& sql : kSources) {
    const auto expected = Alone(sql);
    for (const size_t threads : all ? std::vector<size_t>{2, 3, 5, 16} : std::vector<size_t>{2, 16})
      for (uint64_t seed = 0; seed < (all ? 8 : 1); ++seed) {
        Outcome got;
        CHECK(Same(sql, {threads, seed}, expected, {}, &got));
        most = std::max(most, got.groups);
        // With less and less memory, it ends in the error at some point, but never in another file.
        for (uint64_t limit = 32 << 20; limit > 4000; limit = limit / 10 * (all ? 7 : 2), ++limits) small += Same(sql, {threads, seed, limit}, expected, {ErrorCode::ResourceLimit});
      }
  }
  std::cout << "  at most " << most << " row groups at once, " << small << " of " << limits << " with less memory are complete, " << simpler << " with a simpler encoding" << std::endl;
  CHECK(most > 4 && small > limits / 3 && small < limits);
}

void RefusedRequests() {
  size_t request = 0, runs = 0, failed = 0;
  for (const auto& sql : kSources) {
    const auto expected = Alone(sql);
    for (const size_t threads : {1, 6}) {
      const auto asked = Write(sql, {threads, 3}).asked;
      for (const size_t times : all ? std::vector<size_t>{1, 5, 40, SIZE_MAX} : std::vector<size_t>{1, SIZE_MAX})
        for (size_t first = 1; first <= asked; first += all ? 1 : 1 + asked / 5) {
          if (request++ % parts != part) continue;
          const bool complete = Same(sql, {threads, 3, 64 << 20, {first, times}}, expected, {ErrorCode::ResourceLimit});
          ++runs, failed += !complete;
        }
    }
  }
  // An encoder begins its column again. Only the stages before it and the small requests of a finished column need theirs. In a write with
  // many requests, that is about one in thirty.
  const auto expected = Alone(kSources[0]);
  const auto asked = Write(kSources[0], {6, 3}).asked;
  size_t ended = 0;
  for (size_t i = 0; i < 24; ++i) ended += !Same(kSources[0], {6, 3, 64 << 20, {1 + asked * i / 24, 1}}, expected, {ErrorCode::ResourceLimit});
  std::cout << "  " << runs << " runs, " << failed << " with the memory error. Of 24 single requests, " << ended << " end the write" << std::endl;
  CHECK(ended < 6);
}

// At the end there is one group, and there are more threads than it has columns. If one of them is refused memory, it may be one
// too many for the column that it gives back, or the last one at work may be one too many for the column that is left. Then
// another thread has to take it. So these are the last requests.
void LastColumns() {
  for (const auto& [sql, threads] : {std::pair{"SELECT f FROM t", 3}, {"SELECT f, b FROM t", 4}, {"SELECT f FROM t", 6}, {"SELECT f, b, a FROM t", 6}}) {
    if (threads == 6 && !all) continue;
    const auto expected = Alone(sql);
    for (int seed = all ? 0 : 1; seed < (all ? 24 : 6); ++seed) {
      const auto asked = Write(sql, {size_t(threads), uint64_t(seed)}).asked;
      for (size_t first = asked - (all ? 160 : 44); first <= asked; first += all ? 1 : 2) Same(sql, {size_t(threads), uint64_t(seed), 64 << 20, {first, 1}}, expected, {ErrorCode::ResourceLimit});
    }
  }
}

// After a refused request there is one group at a time, until 16 have gone well. Several refusals at once count as one. Another one
// before the 16 are complete begins them anew. If it comes when there are many groups again, it takes 32. With more threads, more
// of these groups have begun before the refusal.
void BackToManyGroups() {
  const auto& sql = kSources[0];
  // In small pages, so that many encoders are at work. A single one has nothing to give back.
  const auto write = [&](size_t threads, uint64_t seed, Refused refused) {
    return Setting{.threads = threads, .seed = seed, .refused = refused, .group_rows = 100, .page_rows = 20};
  };
  const auto expected = Write(sql, write(1, 0, {})).bytes;
  const struct { size_t threads, once, twice; } cases[]{{4, 16, 45}, {16, 7, 28}};
  for (const auto& c : cases) {
    size_t once = 0, anew = 0, twice = 0;
    // Which of the three ways a refusal leads to depends on the sizes of a system. Hardly any order lacks one of them.
    for (uint64_t seed = 0; seed < 20 && (all || !(once && anew && twice)); ++seed) {
      const auto usual = Write(sql, write(c.threads, seed, {}));
      CHECK(!usual.error && usual.groups > 3 && usual.alone < 4);
      for (const size_t times : {1, 3}) for (const size_t later : {0, 60, 70, 80, 300, 400, 500}) {
        const auto again = later ? usual.asked * (50 * times + later) / 1000 : SIZE_MAX;
        Outcome got;
        // If the stage before cannot do without the memory, the write ends in the error.
        if (!Same(sql, write(c.threads, seed, {usual.asked * 50 * times / 1000, times, again}), expected, {ErrorCode::ResourceLimit}, &got)) continue;
        const auto is_about = [&](size_t groups) { return got.alone + 3 >= groups && got.alone <= groups + 3; };
        if (got.alone == usual.alone) continue;  // The query did without the memory.
        if (is_about(c.once)) {
          ++once;
        } else if (later < 100) {
          CHECK(later && got.alone > c.once && got.alone < c.once + 17);
          ++anew;
        } else {
          CHECK(is_about(c.twice));
          ++twice;
        }
      }
    }
    CHECK(once && anew && twice);
  }
}

// Row groups of 64 KiB and then two of 2 MiB, whose texts no codec makes smaller. One thread needs nearly 7 MiB for them. When the
// first large one is refused memory, the one before it can still be on its way to the file, and threads that have nothing to do
// have the buffers of the last column. All of that has to come back before the write may fail.
void LongTextsAfterShort() {
  std::vector<size_t> ends{0};
  for (size_t row = 0; row < 112; ++row) ends.push_back(ends.back() + (row < 96 ? 8 << 10 : 256 << 10));
  std::vector<uint64_t> words(ends.back() / 8);
  std::mt19937_64 random(7);
  for (auto& word : words) word = random();
  const std::string_view bytes(reinterpret_cast<const char*>(words.data()), ends.back());
  const auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), uint64_t{1} << 30);
  const auto texts = MakeStrings(budget, ends.size() - 1, 4, [&](size_t row) { return StringValue(bytes.substr(ends[row], ends[row + 1] - ends[row])); });
  const Schema schema{{{"x", Type::Binary(), true, {}}}, {}};
  const auto table = Table::FromBatches(schema, {MakeBatch(budget, schema, ends.size() - 1, std::span(&texts, 1))});
  const std::string sql = "SELECT * FROM t";
  const auto expected = Write(sql, {.group_rows = 8, .table = &table}).bytes;
  CHECK(expected.size() > ends.back());
  for (const uint64_t limit : {15 << 19, 9 << 20, 12 << 20})
    for (const size_t threads : all ? std::vector<size_t>{1, 2, 8, 16} : std::vector<size_t>{8})
      for (uint64_t seed = 0; seed < (all ? 60 : 8); ++seed)
        CHECK(Same(sql, {.threads = threads, .seed = seed, .limit = limit, .group_rows = 8, .table = &table, .odds = seed % 2 ? size_t{100} : 1}, expected,
                   {ErrorCode::ResourceLimit}));
}

// Rows cannot be given back. So a further group must not begin if the stages before the writer, or the encoders of the groups that
// are there, could need its memory. Each of these queries fails if the writer counts too little.
void RoomForTheRows() {
  const struct { std::string sql; size_t threads; std::vector<uint64_t> limits; } cases[]{
      // A group takes 600 KB, and there is not enough for a second one.
      {"SELECT a, repeat('text ' || a, 100) AS g FROM t WHERE b > 1", 16, {3'200'000, 3'600'000, 4'000'000}},
      // The sort keeps its rows, and takes more memory while it gives them out.
      {"SELECT a, repeat('text ' || a, 100) AS g FROM t ORDER BY g", 16, {25'200'000, 25'700'000, 26'200'000}},
      // A group takes 3 MB, and its encoded columns take several times as much on the way.
      {"SELECT a, repeat('text ' || a, 800) AS g FROM t WHERE a < 4000", 4, {14'500'000, 15'500'000, 16'500'000}}};
  for (const auto& [sql, threads, limits] : cases) {
    const auto expected = Alone(sql);
    for (const auto limit : limits)
      for (uint64_t seed = 0; seed < (all ? 8 : 2); ++seed) CHECK(Same(sql, {threads, seed, limit}, expected, {ErrorCode::ResourceLimit}));
  }
}

// Here 400 row groups are in the file before the large ones come, and what the footer says about their columns takes 2 MB. If the
// writer takes that for free memory, all of these writes fail. A few bytes more or less elsewhere can make one fail that has
// nothing to do with it.
void RoomForTheFooter() {
  std::string sql = "SELECT a";
  for (int i = 2; i < 42; ++i) sql += ", a % " + std::to_string(i) + " AS c" + std::to_string(i);
  sql += ", CASE WHEN a < 8000 THEN 'x' ELSE repeat('text ' || a, 2000) END AS g FROM t WHERE a < 8600";
  const auto expected = Write(sql, {.group_rows = 20}).bytes;
  size_t complete = 0, runs = 0;
  for (const uint64_t limit : {14'800'000, 15'000'000})
    for (uint64_t seed = 0; seed < (all ? 6 : 1); ++seed, ++runs)
      complete += Same(sql, {.threads = 4, .seed = seed, .limit = limit, .group_rows = 20}, expected, {ErrorCode::ResourceLimit});
  std::cout << "  " << complete << " of " << runs << " are complete" << std::endl;
  CHECK(!expected.empty() && complete >= runs / 2);
}

// With 100 columns one row group is enough for all threads.
void WideTable() {
  std::string sql = "SELECT a";
  for (int i = 1; i < 100; ++i) sql += i % 10 ? ", a * " + std::to_string(i) + " AS c" + std::to_string(i) : ", c || " + std::to_string(i) + " AS c" + std::to_string(i);
  sql += " FROM t WHERE b > 1";
  const auto expected = Alone(sql);
  for (const size_t threads : {4, 16}) {
    Outcome got;
    CHECK(Same(sql, {.threads = threads, .seed = threads, .limit = threads << 22}, expected, {ErrorCode::ResourceLimit}, &got) && got.groups <= 5);
  }
}

// A sort on disk reads its runs while the writer works, and needs memory for that. The limits are a little above those at which
// such a write begins to work with one row group at a time.
void SortOnDisk() {
  static const struct Folder {
    ~Folder() { std::error_code ignored; std::filesystem::remove_all(path, ignored); }
    const std::filesystem::path path = MakeTestDirectory("quixote-write-sorted");
  } folder;
  const std::string sql = "SELECT a, repeat('text ' || a, 200) AS g FROM t ORDER BY d, a", expected = Alone(sql);
  for (const uint64_t limit : {7'200'000, 7'600'000, 8'000'000})
    for (uint64_t seed = 0; seed < (all ? 8 : 2); ++seed) {
      Outcome got;
      CHECK(Same(sql, {.threads = 6, .seed = seed, .limit = limit, .disk = folder.path}, expected, {ErrorCode::ResourceLimit}, &got) && got.spilled);
    }
}

void BrokenFiles() {
  for (const auto& sql : {kSources[1], kSources[3]}) {
    const auto expected = Alone(sql);
    size_t broken = 1;
    while (!Same(sql, {6, broken, 64 << 20, {}, broken}, expected, {ErrorCode::IO})) broken += 1 + broken / 3;
    CHECK(broken > 5);
  }
}

void Cancelled() {
  for (const auto& sql : {kSources[0], kSources[3], kSources[4]}) {
    const auto expected = Alone(sql);
    size_t steps = 0, cancelled = 0;
    while (!Same(sql, {6, steps, 64 << 20, {}, SIZE_MAX, steps}, expected, {ErrorCode::Cancelled})) steps += 1 + steps / 4, ++cancelled;
    CHECK(cancelled > 8);
  }
}

// What a file needs for the list of its columns grows with it. If there is no memory for a list twice as long, one that is a little longer
// has to do. So a ninth row group, for which the list with eight places has to grow, takes hardly more than the eighth. And with little
// more than that, a write fits in whatever order its threads come. How many batches wait for the writer depends on it.
void LongerLists() {
  const auto numbers = [](int groups) {
    Session session(MakeTestRuntime({1, 1, 256 << 20}), 128 << 20);
    return session.Sql("SELECT range AS i FROM range(" + std::to_string(groups * 4096) + ")").Collect();
  };
  const auto fits = [](const Table& table, uint64_t limit, uint64_t seed = 0, size_t stand = 0) {
    return !Write("SELECT i FROM t", {.threads = 8, .seed = seed, .limit = limit, .group_rows = 4096, .page_rows = 257,
                                      .compression = ParquetCompression::Uncompressed, .table = &table, .stand = stand}).error;
  };
  const auto eight = numbers(8), nine = numbers(9);
  uint64_t low = 1024, high = 64 << 10;
  while (high - low > 8) {
    const auto middle = (low + high) / 2;
    (fits(eight, middle) ? high : low) = middle;
  }
  std::cout << "  eight row groups need " << high << " bytes" << std::endl;
  CHECK(fits(nine, high + 600));  // To double the list, it would be about 1,400 more.
  for (const size_t stand : {2, 8})
    for (uint64_t seed = 0; seed < 8; ++seed) CHECK(fits(nine, high + 1000, seed, stand));
}

// Each column of a row group is work for one thread. A write takes no more than that, since to wake 100 threads takes longer than to
// write a small file.
void ThreadsForSmallFiles() {
  const auto few = [] {
    Session session(MakeTestRuntime({1, 1, 256 << 20}), 128 << 20);
    session.RegisterTable("t", Rows());
    return session.Sql("SELECT * FROM t WHERE a < 120").Collect();
  }();
  struct Usual {
    ~Usual() { RowsPerContext() = 1; }  // As ChosenOrder leaves it.
  } const restore;
  const auto contexts = [&](const std::string& sql, uint32_t group_rows) {
    const auto [runtime, order] = ChosenOrder::Make({64, 1, uint64_t{4} << 30});
    RowsPerContext() = kUsualRows;
    Session session(runtime, uint64_t{2} << 30);
    session.RegisterTable("t", few);
    ParquetWriteOptions options;
    options.row_group_rows = group_rows;
    options.page_rows = std::min<uint32_t>(group_rows, 16);
    auto write = parquet_write::StartWrite(session.Sql(sql), std::make_shared<File>(), options, {}, nullptr, {});
    const auto waiting = order->waiting();
    order->RunAll();
    write.Finish();
    return waiting;
  };
  // One context reads the table and one writes to the file. So three columns make five.
  CHECK(contexts("SELECT a, b, f FROM t", 120) == 5);
  CHECK(contexts("SELECT a, b, f FROM t", 60) == 8);
  CHECK(contexts("SELECT a, b, f FROM t", 59) == 11);  // The third row group has two rows.
  CHECK(contexts("SELECT a, b, f FROM t WHERE b > 1", 120) == 5);
  CHECK(contexts("SELECT a, b, f FROM t LIMIT 10", 16) == 5);
  CHECK(contexts("SELECT a, b, f FROM t UNION ALL SELECT a, b, f FROM t", 120) == 8);
  CHECK(contexts("SELECT a, count(*) OVER () AS b, f FROM t", 120) == 5);
  // A struct has a column of the file for each field.
  CHECK(contexts("SELECT a, {'x': b, 'y': [f], 'z': {'u': a, 'v': c}} AS s FROM t", 120) == 7);
  // Here all of them have something to do, or nobody knows.
  CHECK(contexts("SELECT a, b, f FROM t", 4) == 64);
  CHECK(contexts("SELECT a, unnest(e) AS e FROM t", 120) == 64);
}

// A copy of a file reads the next row groups while an earlier one is not complete, also with not much more memory than a scan needs to
// read ahead at all. The writer finds out by itself how many of its own fit beside them. Each read is a step of its own here. A file by
// its path would not do: if the system has it in memory, a context reads a whole row group in one step, and nobody can overtake it.
void CopiesReadAhead() {
  std::shared_ptr<const test::Bytes> file;
  {
    const test::Directory folder;
    const auto path = folder.dir / "rows.parquet";
    Session session(MakeTestRuntime({1, 1, 256 << 20}), 128 << 20);
    session.RegisterTable("t", Rows());
    WriteParquet(session.Sql("SELECT a, b, c, d, f FROM t WHERE a < 1200"), path.string(), {.row_group_rows = 50, .page_rows = 10});
    file = test::Load(path);
  }
  // With the usual ones, the limit would have to be much larger than such a small file.
  struct Smaller {
    ~Smaller() { ReadAheadSettings().query_bytes = query; parquet_scan::HostReadAhead().window = window; }
    const uint64_t query = ReadAheadSettings().query_bytes.exchange(2 << 20);
    const int64_t window = parquet_scan::HostReadAhead().window.exchange(4096);
  } const smaller;
  const std::string sql = "SELECT * FROM file";
  const auto expected = Write(sql, {.group_rows = 50, .copied = file}).bytes;
  size_t ahead = 0;
  for (uint64_t seed = 0; seed < 6; ++seed) {
    const auto got = Write(sql, {.threads = 4, .seed = seed, .limit = 9 << 20, .group_rows = 50, .odds = 6, .copied = file});
    CHECK(!got.error && got.bytes == expected);
    ahead += got.ahead;
  }
  CHECK(ahead >= 30);  // Of 24 row groups in each run. Without reading ahead it is 3 in all six runs together.
}
}  // namespace

int main(int argc, char** argv) {
  all = argc > 1;
  if (argc > 3) part = std::stoul(argv[2]), parts = std::stoul(argv[3]);
  CHECK(part < parts);
  RUN(RefusedRequests());  // Nearly all of the time.
  size_t others = 0;
  const auto mine = [&] { return others++ % parts == part; };
  if (mine()) RUN(SameBytes());
  if (mine()) RUN(LastColumns());
  if (mine()) RUN(BackToManyGroups());
  if (mine()) RUN(LongTextsAfterShort());
  if (mine()) RUN(RoomForTheRows());
  if (mine()) RUN(RoomForTheFooter());
  if (mine()) RUN(WideTable());
  if (mine()) RUN(SortOnDisk());
  if (mine()) RUN(BrokenFiles());
  if (mine()) RUN(Cancelled());
  if (mine()) RUN(LongerLists());
  if (mine()) RUN(ThreadsForSmallFiles());
  if (mine()) RUN(CopiesReadAhead());
}
