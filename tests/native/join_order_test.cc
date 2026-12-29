// SPDX-License-Identifier: MIT
// The order of the left rows through joins, also of those that go to disk. The right rows are those of the same join in memory, which
// join_rows_test compares with a model.
#include <algorithm>
#include <filesystem>
#include <functional>
#include <optional>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>
#if !defined(_WIN32)
#include <sys/resource.h>
#endif

#include "check.h"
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
const char* const kLeft = "SELECT i AS n, CASE WHEN i % 97 > 0 THEN i * 7919 % 3600 END AS k, 'left ' || i AS a FROM generate_series(0, 7999) AS g(i)";
const char* const kRight = "SELECT i AS m, i * 104729 % 2800 AS k, repeat('r', 200 + i % 100) || i AS b FROM generate_series(0, 3999) AS g(i)";
const char* const kOther = "SELECT i AS o, i * 31 % 3800 AS j, repeat('o', 300) || i AS c FROM generate_series(0, 3199) AS g(i)";

struct Tables {
  explicit Tables(const std::shared_ptr<Runtime>& runtime) : session(runtime, 256 << 20) {
    left = session.Sql(kLeft).Collect(), right = session.Sql(kRight).Collect(), other = session.Sql(kOther).Collect();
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

// With less and less memory, until the query says that it needs more: the same rows in the same order as with much. Returns how often
// it wrote to disk.
size_t SameOrder(const std::string& name, const Make& make, size_t threads, uint64_t most = 576 << 10) {
  const Directory directory;
  const auto runtime = MakeTestRuntime({threads, 2, 1 << 30, directory.path});
  const Tables tables(runtime);
  const auto query = make(tables, true);
  const auto want = Run(query, 256 << 20, *runtime);
  CHECK(want && want->rows.rows && want->grows && !want->spilled);
  size_t written = 0;
  for (uint64_t limit = most; limit >= 240 << 10; limit = limit * 3 / 4) {
    const auto got = Run(query, limit, *runtime);
    if (!got) continue;  // A smaller limit makes other pieces, which can fit again.
    written += got->spilled > 0;
    if (got->rows.rows != want->rows.rows || got->rows.sum != want->rows.sum || got->rows.ordered != want->rows.ordered)
      throw std::runtime_error(name + ", " + std::to_string(threads) + " threads, " + std::to_string(limit >> 10) + " KiB: " +
                               (got->rows.sum == want->rows.sum ? "another order" : "other rows"));
  }
  return written;
}

void LeftRowsKeepTheirOrder(size_t threads) {
  for (const auto& [name, type] : {std::pair{"inner", JoinType::Inner}, {"left", JoinType::Left}, {"semi", JoinType::LeftSemi}, {"anti", JoinType::LeftAnti}})
    for (const bool condition : {false, true})
      CHECK(SameOrder(std::string(name) + (condition ? " with a condition" : ""), [&](const Tables& t, bool keep) {
        return Join(t.Of(t.left), t.Of(t.right), "k", "k", type, keep,
                    condition ? std::optional(Col("n").Add(Col("m")).Greater(Lit(int64_t{3600}))) : std::nullopt);
      }, threads) >= 2);
}

// The order goes through a second join, whose left side is the first one, and through the steps in between.
void OrderGoesThroughTwoJoins(size_t threads) {
  CHECK(SameOrder("two joins", [](const Tables& t, bool keep) {
    const auto first = Join(t.Of(t.left), t.Of(t.right), "k", "k", JoinType::Left, keep).Filter(Col("n").Modulo(Lit(int64_t{5})).NotEqual(Lit(int64_t{2})))
                           .Select({Col("n"), Col("a"), Col("m"), Col("b"), Col("n").Multiply(Lit(int64_t{3})).Modulo(Lit(int64_t{3800})).Alias("j")});
    return Join(first, t.Of(t.other), "j", "j", JoinType::Inner, keep);
  }, threads, 768 << 10) >= 1);
}

// A limit gives the first rows, whichever partition they are in.
void LimitsTakeTheFirstRows(size_t threads) {
  for (const auto& [rows, offset] : {std::pair<uint64_t, uint64_t>{10, 0}, {50, 1100}})
    for (const auto type : {JoinType::Inner, JoinType::Left, JoinType::LeftAnti})
      CHECK(SameOrder("limit " + std::to_string(rows), [=](const Tables& t, bool keep) {
        return Join(t.Of(t.left), t.Of(t.right), "k", "k", type, keep).Limit(rows, offset); }, threads) >= 2);
  // Only one or two partitions have rows, so what one of them leaves out no other has.
  CHECK(SameOrder("limit with two keys", [](const Tables& t, bool keep) {
    const auto left = t.Of(t.left).Select({Col("n"), Col("a"), Col("n").Modulo(Lit(int64_t{2})).Alias("k")});
    return Join(left, t.Of(t.right), "k", "k", JoinType::Inner, keep).Limit(3000); }, threads) >= 2);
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
    for (const uint64_t rows : std::vector<uint64_t>{UINT64_MAX, 1500, 10}) {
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
// A split join has hundreds of parts, and each of them is sorted for itself. They must not need a file each.
void ManyPartsNeedFewFiles() {
  const Directory directory;
  const auto runtime = MakeTestRuntime({1, 1, 1 << 30, directory.path});
  const Tables tables(runtime);
  const auto wide = tables.session.Sql("SELECT i AS m, i * 104729 % 2800 AS k, repeat('r', 2000) || i AS b FROM generate_series(0, 3999) AS g(i)").Collect();
  rlimit before;
  CHECK(::getrlimit(RLIMIT_NOFILE, &before) == 0);
  auto low = before;
  low.rlim_cur = 120;
  CHECK(::setrlimit(RLIMIT_NOFILE, &low) == 0);
  std::optional<Outcome> outcome;
  std::string error;
  try {
    outcome = Run(Join(tables.Of(tables.left), tables.Of(wide), "k", "k", JoinType::Left, true), 512 << 10, *runtime);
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
  const Tables tables(runtime);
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

int main() {
  for (const size_t threads : {1, 3, 8}) {
    RUN(LeftRowsKeepTheirOrder(threads));
    RUN(OrderGoesThroughTwoJoins(threads));
    RUN(LimitsTakeTheFirstRows(threads));
  }
  RUN(SeveralThreadsMatchAtOnce());
  RUN(LongRowsStandTogether());
#if !defined(_WIN32)
  RUN(ManyPartsNeedFewFiles());
#endif
  RUN(NobodyPaysWithoutNeed());
}
