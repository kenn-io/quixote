// SPDX-License-Identifier: MIT
// The order of the left rows through joins, also of those that go to disk. The right rows are those of the same join in memory, which
// join_rows_test compares with a model.
#include <algorithm>
#include <atomic>
#include <filesystem>
#include <functional>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>
#if !defined(_WIN32)
#include <sys/resource.h>
#endif

#include "check.h"
#include "join.h"
#include "nested.h"
#include "query.h"
#include "quixote/error.h"
#include "quixote/query.h"
#include "quixote/sql.h"
#include "run_test.h"
#include "runtime_factory.h"
#include "show_row.h"
#include "test_platform.h"

using namespace quixote;

namespace {
struct Directory {
  ~Directory() { std::error_code ignored; std::filesystem::remove(path, ignored); }
  const std::filesystem::path path = MakeTestDirectory("quixote-join-order");
};

// The left rows have a number that grows, and keys in no order. Some of them match several right rows, some none, and some are NULL.
struct Tables {
  // Many right rows fill the memory. So there can be enough of it for several threads and still too little for the join.
  Tables(const std::shared_ptr<Runtime>& runtime, bool many) : session(runtime, 256 << 20) {
    const int64_t rights = many ? 60000 : 4000;
    const auto make = [&](const std::string& columns, int64_t rows) {
      return session.Sql("SELECT i AS " + columns + " FROM generate_series(0, " + std::to_string(rows - 1) + ") AS g(i)").Collect();
    };
    const auto of = [&](int64_t tenths) { return std::to_string(rights * tenths / 10); };
    left = make("n, CASE WHEN i % 97 > 0 THEN i * 7919 % " + of(9) + " END AS k, i * 3 % " + of(9) + " AS j, 'left ' || i AS a", 8000);
    right = make("m, i * 104729 % " + of(7) + " AS k, " + (many ? "'r' || i" : "repeat('r', 200 + i % 100) || i") + " AS b", rights);
    other = make("o, i * 31 % " + of(9) + " AS j, repeat('o', " + (many ? "20" : "300") + ") || i AS c", rights * 4 / 5);
  }
  Query Of(const std::optional<Table>& table) const { return session.FromTable(*table); }
  Session session;
  std::optional<Table> left, right, other;
};

Query Join(const Query& left, const Query& right, const std::string& a, const std::string& b, JoinType type, bool keeps_order, std::optional<Expr> filter = {}) {
  const auto join = left.Join(right, {a}, {b}, type, std::move(filter));
  return keeps_order ? detail::QueryAccess::KeepOrder(join) : join;
}

// What a query gives, and how much it wrote to disk. Nothing if it needs more memory.
struct Outcome {
  detail::RowSums rows;
  bool grows = true;  // The numbers of the left rows never fall.
  uint64_t spilled = 0;
  uint64_t largest = 0;  // the bytes of the largest batch with several rows
};
std::optional<Outcome> Run(const Query& query, uint64_t limit, Runtime& runtime) {
  const detail::JoinsGoToDisk always(limit < 256 << 20);
  Outcome outcome;
  const auto before = runtime.stats().total_spilled_bytes;
  try {
    auto stream = query.Stream({.memory_limit = limit});
    int64_t last = 0;
    while (const auto batch = stream.Next()) {
      outcome.rows.Add(*batch);
      const auto& column = detail::Columns(*batch)[0];
      const auto* numbers = reinterpret_cast<const int64_t*>(column.values.data()) + column.offset;
      outcome.grows &= last <= numbers[0] && std::is_sorted(numbers, numbers + batch->num_rows());
      last = numbers[batch->num_rows() - 1];
      uint64_t bytes = 0;
      for (size_t c = 0; c < batch->schema().fields.size(); ++c)
        bytes += detail::ColumnRangeBytes(batch->schema().fields[c].type, detail::Columns(*batch)[c], 0, batch->num_rows());
      if (batch->num_rows() > 1) outcome.largest = std::max(outcome.largest, bytes);
    }
  } catch (const EngineError& error) {
    if (error.code() != ErrorCode::ResourceLimit) throw;
    return {};
  }
  outcome.spilled = runtime.stats().total_spilled_bytes - before;
  return outcome;
}

using Make = std::function<Query(const Tables&, bool keeps_order)>;

// What the cases of a group share.
struct Setup {
  Setup(size_t threads, bool many) : threads(threads), many(many) {}
  const size_t threads;
  const bool many;
  const Directory directory;
  const std::shared_ptr<Runtime> runtime = MakeTestRuntime({threads, 2, 1 << 30, directory.path});
  const Tables tables{runtime, many};
};
std::unique_ptr<const Setup> setup;

// Lets several threads match rows although there are few of them, and counts how often they do.
std::atomic<size_t> together{0};
struct ManyThreads {
  explicit ManyThreads(bool small) {
    if (small) detail::join_replay_steps = {.context_bytes = 0, .rows = 32};
    detail::join_replay_steps.together = &together;
    together = 0;
  }
  ~ManyThreads() { detail::join_replay_steps = {}; }
};

// Every combination, for the nightly run. Otherwise each case has one of its limits.
bool all = false;

// With the memory of one of these limits: the same rows in the same order as with much, and through the disk.
void SameOrder(const std::string& name, const Make& make, std::vector<uint64_t> limits) {
  static size_t next = 0;
  const auto query = make(setup->tables, true);
  const auto want = Run(query, 256 << 20, *setup->runtime);
  CHECK(want && want->rows.rows && want->grows && !want->spilled);
  if (!all) limits = {limits[next++ % limits.size()]};
  for (const auto kib : limits) {
    const auto got = Run(query, kib << 10, *setup->runtime);
    if (!got || !got->spilled || got->rows.rows != want->rows.rows || got->rows.sum != want->rows.sum || got->rows.ordered != want->rows.ordered)
      throw std::runtime_error(name + ", " + std::to_string(setup->threads) + " threads, " + std::to_string(kib) + " KiB: " +
                               (!got ? "no memory" : !got->spilled ? "in memory" : got->rows.sum == want->rows.sum ? "another order" : "other rows"));
  }
}

// In KiB. Many threads need memory for each of them.
std::vector<uint64_t> Limits() {
  if (!setup->many) return !all ? std::vector<uint64_t>{520, 432} : setup->threads > 1 ? std::vector<uint64_t>{520, 432, 324} : std::vector<uint64_t>{520, 432, 324, 250};
  if (setup->threads > 3) return {4000, 2500, 1500};
  return {2000, 1500};
}

void LeftRowsKeepTheirOrder() {
  for (const auto& [name, type] : {std::pair{"inner", JoinType::Inner}, {"left", JoinType::Left}, {"semi", JoinType::LeftSemi}, {"anti", JoinType::LeftAnti}})
    for (const bool condition : {false, true})
      if (all || setup->many || !condition) SameOrder(std::string(name) + (condition ? " with a condition" : ""), [&](const Tables& t, bool keep) {
        return Join(t.Of(t.left), t.Of(t.right), "k", "k", type, keep,
                    condition ? std::optional(Col("n").Add(Col("m")).Modulo(Lit(int64_t{3})).NotEqual(Lit(int64_t{1}))) : std::nullopt);
      }, Limits());
}

// The order goes through a second join, whose left side is the first one, and through the steps in between.
void OrderGoesThroughTwoJoins() {
  SameOrder("two joins", [](const Tables& t, bool keep) {
    const auto first = Join(t.Of(t.left), t.Of(t.right), "k", "k", JoinType::Left, keep).Filter(Col("n").Modulo(Lit(int64_t{5})).NotEqual(Lit(int64_t{2})))
                           .Select({Col("n"), Col("a"), Col("m"), Col("b"), Col("j")});
    return Join(first, t.Of(t.other), "j", "j", JoinType::Inner, keep);
  }, setup->many ? std::vector<uint64_t>{4000, 2500} : all ? std::vector<uint64_t>{650, 500, 400, 340} : std::vector<uint64_t>{400});
}

// A limit gives the first rows, whichever partition they are in.
void LimitsTakeTheFirstRows() {
  for (const auto type : {JoinType::Inner, JoinType::Left, JoinType::LeftAnti})
    for (const auto& [rows, offset] : {std::pair<uint64_t, uint64_t>{10, 0}, {50, 1100}})
      if (all || (type == JoinType::Left) == (offset > 0)) SameOrder("limit " + std::to_string(rows), [=](const Tables& t, bool keep) {
        return Join(t.Of(t.left), t.Of(t.right), "k", "k", type, keep).Limit(rows, offset); }, Limits());
  if (setup->many) return;
  // Only one or two partitions have rows, so what one of them leaves out no other has.
  SameOrder("limit with two keys", [](const Tables& t, bool keep) {
    const auto left = t.Of(t.left).Select({Col("n"), Col("a"), Col("n").Modulo(Lit(int64_t{2})).Alias("k")});
    return Join(left, t.Of(t.right), "k", "k", JoinType::Inner, keep).Limit(3000); }, Limits());
}

// The first and the last of rows that tie go by their place, which is that of the left rows here.
void TiedRowsGoByTheirPlace() {
  const std::vector<SortKey> tie{SortKey{"tie"}};
  const auto query = [&](bool keep) {
    return Join(setup->tables.Of(setup->tables.left), setup->tables.Of(setup->tables.right), "k", "k", JoinType::Left, keep)
        .Select({Col("n"), Col("n").Modulo(Lit(int64_t{40})).Alias("g"), Lit(int64_t{1}).Alias("tie"), Col("b")})
        .GroupBy({Col("g")}, {Col("n").First(tie).Alias("first"), Col("n").Last(tie).Alias("last"), Col("n").Min().Alias("least"), Col("n").Max().Alias("greatest"), Col("b").Max().Alias("b")});
  };
  for (const uint64_t limit : {uint64_t{256} << 20, (setup->many ? 4000 : 432) * uint64_t{1024}}) {
    const detail::JoinsGoToDisk always(limit < 256 << 20);
    const auto before = setup->runtime->stats().total_spilled_bytes;
    const auto groups = query(true).Filter(Col("first").Equal(Col("least")).And(Col("last").Equal(Col("greatest")))).Collect({.memory_limit = limit});
    CHECK(groups.num_rows() == 40 && (limit == uint64_t{256} << 20) == (setup->runtime->stats().total_spilled_bytes == before));
  }
}

// With 2 MiB for each thread, several of them match rows at once, and the next ones are read meanwhile. That takes more than 1,024
// rows of a partition that went to disk together, so most left rows have the same key. Its partner is short, for the size of the
// result. Of the other left rows, some have two partners and some none.
void SeveralThreadsMatchAtOnce() {
  const Directory directory;
  const auto runtime = MakeTestRuntime({4, 2, 1 << 30, directory.path});
  const Session session(runtime, 256 << 20);
  const auto left = session.Sql("SELECT i AS n, CASE WHEN i % 20 = 0 THEN i * 7919 % 100000 ELSE -1 END AS k FROM generate_series(0, 99999) AS g(i)").Collect();
  const auto right = session.Sql("SELECT i AS m, CASE WHEN i = 0 THEN -1 ELSE i % 2500 * 40 END AS k, CASE WHEN i = 0 THEN 'r' ELSE repeat('r', 2200) || i END AS b FROM generate_series(0, 4999) AS g(i)").Collect();
  for (const auto type : {JoinType::Inner, JoinType::Left})
    for (const uint64_t rows : std::vector<uint64_t>{UINT64_MAX, 1500}) {
      if (!all && (type == JoinType::Left) != (rows == UINT64_MAX)) continue;
      // Computed texts count toward the limit.
      const auto join = Join(session.FromTable(left), session.FromTable(right).Select({Col("m"), Col("k"), Col("b").Upper().Alias("b")}), "k", "k", type, true);
      const auto query = rows == UINT64_MAX ? join : join.Limit(rows);
      const auto want = Run(query, 256 << 20, *runtime), got = Run(query, 8 << 20, *runtime);
      CHECK(want && want->grows && !want->spilled && want->rows.rows >= std::min<uint64_t>(rows, 95000));
      CHECK(got && got->spilled && got->rows.rows == want->rows.rows && got->rows.ordered == want->rows.ordered);
    }
}

// Each partition has a few of the long texts beside many short ones. In their order the long ones stand together, and no batch may
// have more of them than the share of a thread.
void LongRowsStandTogether() {
  const Directory directory;
  const auto runtime = MakeTestRuntime({4, 2, 1 << 30, directory.path});
  const Session session(runtime, 256 << 20);
  const auto left = session.Sql("SELECT i AS n, i * 7919 % 4000 AS k, CASE WHEN i // 64 = 20 THEN repeat('x', 3000) ELSE 'y' END AS a FROM generate_series(0, 3999) AS g(i)").Collect();
  const auto right = session.Sql("SELECT i AS k, repeat('r', 200) AS b FROM generate_series(0, 3999) AS g(i)").Collect();
  const auto query = Join(session.FromTable(left), session.FromTable(right), "k", "k", JoinType::Inner, true);
  const auto outcome = Run(query, 512 << 10, *runtime);
  CHECK(outcome && outcome->spilled && outcome->grows && outcome->rows.rows == 4000);
  CHECK(outcome->largest <= (512 << 10) / 16 / 4);
}

#if !defined(_WIN32)
// A split join has hundreds of parts, or a thousand in the nightly run, and each of them is sorted for itself. They must not need a
// file each, nor a file for every few of them.
void ManyPartsNeedFewFiles() {
  const Directory directory;
  const auto runtime = MakeTestRuntime({1, 1, 1 << 30, directory.path});
  const Tables tables(runtime, false);
  const std::string rows = all ? "39999" : "3999", key = all ? "i * 104729 % 2800 * 10" : "i * 104729 % 2800";
  const auto wide = tables.session.Sql("SELECT i AS m, " + key + " AS k, repeat('r', 2000) || i AS b FROM generate_series(0, " + rows + ") AS g(i)").Collect();
  rlimit before;
  CHECK(::getrlimit(RLIMIT_NOFILE, &before) == 0);
  auto low = before;
  low.rlim_cur = 135;
  CHECK(::setrlimit(RLIMIT_NOFILE, &low) == 0);
  std::optional<Outcome> outcome;
  std::string error;
  try {
    outcome = Run(Join(tables.Of(tables.left), tables.Of(wide), "k", "k", JoinType::Left, true), (all ? 1000 : 512) << 10, *runtime);
  } catch (const EngineError& failed) { error = failed.what(); }
  CHECK(::setrlimit(RLIMIT_NOFILE, &before) == 0);
  if (!error.empty()) throw std::runtime_error(error);
  CHECK(outcome && outcome->spilled && outcome->grows);
}
#endif

// Who does not look at the order does not pay for it: the join writes as much as one without the promise.
void NobodyPaysWithoutNeed() {
  const Directory directory;
  const auto runtime = MakeTestRuntime({1, 1, 1 << 30, directory.path});
  const Tables tables(runtime, false);
  const auto written = [&](bool keep, const std::function<Query(const Query&)>& next) {
    const auto outcome = Run(next(Join(tables.Of(tables.left), tables.Of(tables.right), "k", "k", JoinType::Inner, keep)), 576 << 10, *runtime);
    CHECK(outcome && outcome->spilled);
    return outcome->spilled;
  };
  const auto totals = [](const Query& join) { return join.Select({Col("n").Sum(), Col("b").Max()}); };
  const auto rows = [](const Query& join) { return join; };
  CHECK(written(true, totals) == written(false, totals));
  CHECK(written(true, rows) > written(false, rows));
  // Of a limit that is far smaller than the result, not even the rest of the first partition goes to disk.
  CHECK(written(true, [](const Query& join) { return join.Limit(10); }) < written(false, rows) * 5 / 4);
}
}  // namespace

int main(int argc, char** argv) {
  all = argc > 1 && std::string(argv[1]) == "all";
  const auto group = [](size_t threads, bool many) {
    setup = std::make_unique<Setup>(threads, many);
    RUN(LeftRowsKeepTheirOrder());
    RUN(OrderGoesThroughTwoJoins());
    RUN(LimitsTakeTheFirstRows());
    RUN(TiedRowsGoByTheirPlace());
    setup.reset();
  };
  RUN(group(1, false));
  if (all) RUN(group(8, false));
  for (const size_t threads : {3, 8}) {
    const ManyThreads many(true);
    // On a machine with far more work than cores the threads can miss each other.
    for (int again = 0; again < 10 && !together; ++again) RUN(group(threads, true));
    CHECK(together > 0);
  }
  {
    const ManyThreads many(false);
    for (int again = 0; again < 10 && !together; ++again) RUN(SeveralThreadsMatchAtOnce());
    CHECK(together > 0);
  }
  RUN(LongRowsStandTogether());
#if !defined(_WIN32)
  RUN(ManyPartsNeedFewFiles());
#endif
  RUN(NobodyPaysWithoutNeed());
}
