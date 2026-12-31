// SPDX-License-Identifier: MIT
// A join that gives a left row at most one partner: a second one is an error, in memory and on disk, and no rewrite of the plan hides it.
#include <filesystem>
#include <functional>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <vector>

#include "check.h"
#include "join.h"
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
constexpr uint64_t kMuch = 64 << 20;
const std::string kSecond = "this row has two partners";

struct Directory {
  ~Directory() { std::error_code ignored; std::filesystem::remove(path, ignored); }
  const std::filesystem::path path = MakeTestDirectory("quixote-one-partner");
};
struct Setup {
  explicit Setup(size_t threads) : runtime(MakeTestRuntime({threads, 2, 1 << 30, directory.path})), session(runtime, 256 << 20) {}
  Query Rows(const std::string& sql) const { return session.FromTable(session.Sql(sql).Collect()); }
  const Directory directory;
  const std::shared_ptr<Runtime> runtime;
  const Session session;
};

struct Outcome {
  std::string error;
  detail::RowSums rows;
  bool spilled = false;
};
Outcome Run(const Setup& setup, const Query& query, uint64_t limit = kMuch) {
  const detail::JoinsGoToDisk always(limit < kMuch);
  Outcome out;
  const auto before = setup.runtime->stats().total_spilled_bytes;
  try {
    auto stream = query.Stream({.memory_limit = limit});
    while (const auto batch = stream.Next()) out.rows.Add(*batch);
  } catch (const EngineError& error) {
    if (error.code() != ErrorCode::Invalid) throw;
    out.error = error.what();
  }
  out.spilled = setup.runtime->stats().total_spilled_bytes > before;
  return out;
}

Query One(const Query& join) { return detail::QueryAccess::OnePartner(join, kSecond); }

// Of 3,000 right rows, two have the key 77, and two have no key. The left rows ask for each other key and for many that are not there.
void OnlyForAKeyThatSomebodyAsksFor(const Setup& setup) {
  for (const std::string key : {"{}", "'key ' || ({})", "({})::DOUBLE / 4"}) {
    const auto of = [&](const std::string& value) { auto text = key; return text.replace(text.find("{}"), 2, value); };
    const auto right = setup.Rows("SELECT i AS m, CASE WHEN i < 2998 THEN " + of("CASE WHEN i = 2000 THEN 77 ELSE i END") + " END AS k, repeat('r', 200) || i AS b FROM generate_series(0, 2999) AS g(i)");
    const auto left = [&](bool asks) {
      return setup.Rows("SELECT i AS n, " + of("i * 7919 % 4000") + " AS k FROM generate_series(0, 3999) AS g(i)" + (asks ? "" : " WHERE i * 7919 % 4000 <> 77"));
    };
    for (const auto type : {JoinType::Inner, JoinType::Left}) for (const uint64_t limit : {kMuch, uint64_t{400} << 10}) {
      const auto rows = left(false).Join(right, {"k"}, {"k"}, type);
      const auto want = Run(setup, rows), got = Run(setup, One(rows), limit), kept = Run(setup, detail::QueryAccess::KeepOrder(One(rows)), limit);
      CHECK(got.error.empty() && got.spilled == (limit < kMuch));
      CHECK(want.rows.rows == (type == JoinType::Left ? 3999 : 2996) && got.rows.rows == want.rows.rows && got.rows.sum == want.rows.sum);
      CHECK(kept.error.empty() && kept.rows.ordered == want.rows.ordered);
      const auto failed = Run(setup, One(left(true).Join(right, {"k"}, {"k"}, type)), limit);
      CHECK(failed.error == kSecond && failed.spilled == (limit < kMuch));
    }
  }
}

// The first and the last right row have the same key. With so little memory the join takes the rows of a partition in several parts, and with
// these limits the two are in different ones.
void PartnersInDifferentParts(const Setup& setup) {
  const auto left = setup.Rows("SELECT i AS n, i AS k FROM generate_series(0, 499) AS g(i)");
  const auto right = [&](const std::string& last) {
    return setup.Rows("SELECT CASE WHEN i = 499 THEN " + last + " ELSE i END AS k, repeat('r', 2000) || i AS b FROM generate_series(0, 499) AS g(i)");
  };
  const auto good = right("i"), bad = right("0");
  for (const auto type : {JoinType::Inner, JoinType::Left})
    for (const uint64_t limit : {240 << 10, 270 << 10, 300 << 10}) {
      const auto fine = Run(setup, One(left.Join(good, {"k"}, {"k"}, type)), limit), failed = Run(setup, One(left.Join(bad, {"k"}, {"k"}, type)), limit);
      CHECK(fine.error.empty() && fine.spilled && fine.rows.rows == 500);
      CHECK(failed.error == kSecond && failed.spilled);
    }
}

// What is above the join would do without the second partner, or without the right side.
void NoStepHidesIt(const Setup& setup) {
  const auto left = setup.Rows("SELECT i AS n, i // 2 AS k FROM generate_series(0, 9) AS g(i)");
  const auto right = setup.Rows("SELECT i AS m, i // 2 AS k, 'text ' || i AS t FROM generate_series(0, 9) AS g(i)");
  const auto single = setup.Rows("SELECT i AS j FROM generate_series(0, 9) AS g(i)"), none = single.Limit(0);
  const auto pairs = setup.Rows("SELECT i AS l, i + 1 AS u FROM generate_series(0, 9) AS g(i)");
  for (const auto type : {JoinType::Inner, JoinType::Left}) {
    const auto join = One(left.Join(right, {"k"}, {"k"}, type));
    CHECK(join.Explain().find(" join with one partner (") != std::string::npos);
    // Conditions are only moved in a small query if they keep a sum from an overflow.
    const auto sums = left.Select({Col("n"), Col("k").Add(Lit(int64_t{1})).Alias("k")});
    const auto groups = right.GroupBy({Col("k"), Col("m"), Col("t")}, {CountRows().Alias("c")});
    const std::vector<std::pair<std::string, Query>> queries{
        {"join", join},
        {"right condition", join.Filter(Col("m").Equal(Lit(int64_t{0})))},
        {"right condition, groups", One(sums.Join(groups, {"k"}, {"k"}, type)).Filter(Col("m").Equal(Lit(int64_t{0})))},
        {"left columns", join.Select({Col("n")})},
        {"left values", join.Select({Col("n")}).Distinct()},
        {"right values", join.Select({Col("m")}).Distinct()},
        {"count", join.Select({CountRows().Alias("c")})},
        {"groups", join.GroupBy({Col("n")}, {Col("n").Max().Alias("c")})},
        // The rows of the right side come twice from a join of its own.
        {"join on the right", One(single.Join(right.Join(pairs, {"k"}, {"l"}).Select({Col("u")}), {"j"}, {"u"}, type)).Select({Col("j")}).Distinct()},
        // Nobody needs the rows of the join.
        {"no rows", join.Join(none, {"n"}, {"j"})},
    };
    for (const auto& [name, query] : queries)
      if (const auto got = Run(setup, query); got.error != kSecond) throw std::runtime_error(name + ": " + query.Explain());
  }
}
}  // namespace

int main() {
  for (const size_t threads : {1, 4}) {
    const Setup setup(threads);
    RUN(OnlyForAKeyThatSomebodyAsksFor(setup));
    RUN(PartnersInDifferentParts(setup));
    RUN(NoStepHidesIt(setup));
  }
}
