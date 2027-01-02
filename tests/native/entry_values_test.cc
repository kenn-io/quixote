// SPDX-License-Identifier: MIT
// Functions of a text that comes from the dictionary of an Arrow table. The scan computes them once for each entry, where that pays. The answers
// have to be those for the same table with plain texts, and a query must not compute more than that.
#include <cstdint>
#include <cstring>
#include <iostream>
#include <stdexcept>
#include <string>
#include <vector>

#include "check.h"
#include "coded_table.h"
#include "entry_values.h"
#include "run_test.h"
#include "runtime_factory.h"

namespace {
// Each place where a value can go, and each way in which a function can treat NULL.
const std::vector<std::string> kQueries{
    "SELECT upper(d) AS k, count(*) AS n, sum(i) AS s FROM t GROUP BY k",
    "SELECT substr(d, 1, 2) AS k, lower(e) AS l, count(d) AS n FROM t GROUP BY k, l",
    "SELECT d, max(length(d)) AS a, min(upper(d)) AS b, count(reverse(e)) AS c FROM t GROUP BY d",
    "SELECT max(upper(d)) AS a, min(lower(e)) AS b, sum(octet_length(d)) AS c, avg(length(e)) AS f, count(nullif(d, 'x')) AS g FROM t",
    "SELECT v % 5 AS k, count(DISTINCT left(d, 1)) AS n, max(d || 'x') AS m FROM t GROUP BY k",
    "SELECT count(DISTINCT upper(d)) AS n FROM t WHERE v < 20",
    "SELECT DISTINCT trim(d) AS x, d LIKE '%1%' AS y FROM t",
    "SELECT i, length(d) AS a, d LIKE '%2%' AS b, d, e IN ('x1', 'x2') AS c FROM t ORDER BY i",
    "SELECT upper(d) AS x, i FROM t ORDER BY x DESC, i LIMIT 30",
    "SELECT d, i FROM t ORDER BY length(d), i LIMIT 30",
    "SELECT upper(d) AS x, length(e) AS y, i FROM t WHERE v % 3 = 1 ORDER BY x, y, i",
    "SELECT count(*) AS n, sum(u.i) AS s FROM t JOIN u ON upper(t.d) = upper(u.name)",
    "SELECT t.i, u.v FROM t LEFT JOIN u ON lower(t.d) = u.name AND t.i = u.i",
    // The other side of these joins has few rows, and the scan gets conditions from them.
    "SELECT count(*) AS n, sum(t.i) AS s FROM t JOIN (SELECT DISTINCT v % 7 AS x FROM u) w ON length(t.d) = w.x",
    "SELECT w.i, w.v FROM (SELECT * FROM u WHERE i < 30) w WHERE EXISTS (SELECT 1 FROM (SELECT d, i, length(d) AS l FROM t) x WHERE x.d = w.name AND x.l > w.v % 9)",
    "SELECT w.i, w.v FROM (SELECT * FROM u WHERE i < 30) w WHERE NOT EXISTS (SELECT 1 FROM (SELECT d, i, strpos(d, '1') AS l FROM t) x WHERE x.d = w.name AND x.l > w.v % 9)",
    "SELECT upper(d) AS k, count(*) AS n FROM t GROUP BY k HAVING max(length(d)) > 2 AND min(strpos(e, '1')) < 3",
    "SELECT i, row_number() OVER (PARTITION BY upper(d) ORDER BY i) AS r FROM t",
    "SELECT k, count(*) AS n FROM (SELECT upper(d) AS k FROM t UNION ALL SELECT lower(e) FROM t UNION ALL SELECT name FROM u) q GROUP BY k",
    "SELECT upper(d) AS x, e || '!' AS y FROM t",
    "SELECT upper(d) AS x, upper(e) AS y, strpos(e, '1') AS z, i FROM t WHERE v % 3 = 1 ORDER BY x, y, i",
    "SELECT strpos(d, '1') AS k, sum(i) AS s FROM t WHERE v % 3 = 1 GROUP BY k",
    "SELECT strpos(d, '1') AS k, sum(i) AS s FROM t WHERE v < 20 GROUP BY k",
    "SELECT d || e AS k, count(*) AS n FROM t GROUP BY k",
    "SELECT replace(d, 'a', 'bcd') AS k, regexp_replace(e, '[0-9]+', '#') AS l, count(*) AS n FROM t GROUP BY k, l",
    "SELECT replace(d, '1', e) AS k, replace(d, left(d, 1), '-') AS l, split_part(e, '1', 1) AS m FROM t",
    // NULL gives a text or a number, or a text gives NULL.
    "SELECT coalesce(d, 'none') AS k, count(*) AS n FROM t GROUP BY k",
    "SELECT coalesce(length(d), -1) AS k, count(*) AS n FROM t GROUP BY k",
    "SELECT CASE WHEN d IS NULL THEN 'nothing' WHEN d LIKE '%1%' THEN upper(d) END AS k, count(*) AS n FROM t GROUP BY k",
    "SELECT nullif(substr(d, 1, 1), 'a') AS k, d IS NULL AS b, count(*) AS n FROM t GROUP BY k, b",
    "SELECT max(coalesce(d, 'zzz')) AS a, min(nullif(d, '')) AS b, count(coalesce(e, '')) AS c FROM t",
    "SELECT i, coalesce(d, 'none') AS x, nullif(e, 'x1') AS y FROM t ORDER BY x, y, i LIMIT 60",
};

void TheSameAsPlainTexts(size_t threads) {
  const auto runtime = MakeTestRuntime({threads, 1, uint64_t{1} << 30});
  uint32_t seed = 100;
  for (const Shape& shape : {Shape{.rows = 600, .words = 20}, Shape{.rows = 600, .words = 20, .entry_nulls = false, .twice = true}, Shape{.rows = 600, .words = 20, .nulls = false, .entry_nulls = false, .empty = 9}, Shape{.batches = 1, .words = 200, .empty = 9},
                             Shape{.rows = 600, .words = 20, .entry_nulls = false, .small_numbers = true, .registered = true}}) {
    // One thread takes every other one of these tables, and four threads take the rest.
    if (++seed % 2 != threads % 2) continue;
    const Coded coded(shape, seed);
    const Both both(coded, runtime);
    for (const auto& sql : kQueries) {
      both.Check(sql, true);
      if (both.numbers.Sql(sql).schema() != both.texts.Sql(sql).schema()) throw std::runtime_error("another type than with plain texts: " + sql);
    }
  }
}

// A table can have a column whose name is that of the added one without its zero byte.
void ColumnsWithNumbersAsNames() {
  Coded coded({.rows = 600, .words = 20}, 77);
  coded.table.schema.fields[2].name = "4";
  coded.table.schema.fields[3].name = "5";
  const auto runtime = MakeTestRuntime({1, 1, uint64_t{1} << 30});
  Session numbers(runtime, uint64_t{1} << 28), texts(runtime, uint64_t{1} << 28);
  coded.AddTo(numbers, "t");
  texts.RegisterTable("t", numbers.Sql("SELECT * FROM t").Collect());
  for (const std::string sql : {"SELECT upper(d) AS k, max(\"4\") AS a, min(\"5\") AS b, max(length(e)) AS c FROM t GROUP BY k", "SELECT upper(d) AS \"4\", \"5\", length(e) AS \"6\" FROM t WHERE \"4\" < 50"})
    CHECK(Both::Lines(numbers, sql) == Both::Lines(texts, sql));
}

// Here the table has many times as many rows as a step, so the later ones read the values of all entries.
void TheSameAsPlainTextsFromLists(size_t threads) {
  const auto runtime = MakeTestRuntime({threads, 1, uint64_t{1} << 30});
  const Coded coded({.rows = 40000, .batches = 1, .words = 100, .empty = 9}, 21);
  const Both both(coded, runtime, (uint64_t{2} + threads) << 20);
  for (const std::string sql : {
           "SELECT upper(d) AS k, count(*) AS n, sum(i) AS s FROM t GROUP BY k", "SELECT coalesce(d, 'none') AS k, count(*) AS n FROM t GROUP BY k",
           "SELECT nullif(substr(d, 1, 1), 'a') AS k, count(*) AS n FROM t GROUP BY k", "SELECT coalesce(strpos(d, '1'), -1) AS k, count(*) AS n FROM t GROUP BY k",
           "SELECT d IS NULL AS a, d LIKE '%1%' AS b, count(*) AS n FROM t WHERE v % 3 > 0 GROUP BY a, b",
           "SELECT i, coalesce(upper(e), '') AS x, nullif(d, '') AS y FROM t WHERE v < 50 ORDER BY x, y, i LIMIT 30"}) {
    auto& lists = detail::CountsOfEntryValues().lists;
    lists = 0;
    both.Check(sql, true);
    if (!lists) throw std::runtime_error("no list of values: " + sql);
  }
}

// What a query computes for entries, and how often for a whole dictionary. With one thread that is the same each time.
void OnceForEachEntry() {
  const auto runtime = MakeTestRuntime({1, 1, uint64_t{1} << 30});
  auto& counts = detail::CountsOfEntryValues();
  const auto computed = [&](const Coded& coded, const std::string& sql) {
    Session session(runtime, uint64_t{1} << 28);
    coded.AddTo(session, "t");
    counts.values = counts.lists = 0;
    (void)session.Sql(sql).Collect();
    return std::pair(counts.values.load(), counts.lists.load());
  };
  const std::string key = "SELECT upper(d) AS k, count(*) AS n FROM t GROUP BY k";
  const auto table = [](size_t rows, int words) { return Shape{.rows = rows, .batches = 1, .words = words, .nulls = false, .entry_nulls = false, .empty = 9}; };
  const Coded few(table(100000, 40), 1);
  // Each of the 40 entries once, also if the value is there for two things, and twice for two values.
  CHECK(computed(few, key) == std::pair(uint64_t{40}, uint64_t{1}));
  CHECK(computed(few, "SELECT upper(d) AS k, max(upper(d)) AS m FROM t GROUP BY k") == std::pair(uint64_t{40}, uint64_t{1}));
  CHECK(computed(few, "SELECT upper(d) AS k, max(length(d)) AS m FROM t GROUP BY k") == std::pair(uint64_t{80}, uint64_t{2}));
  CHECK(computed(few, "SELECT upper(d) AS x FROM t") == std::pair(uint64_t{40}, uint64_t{1}));
  // Nothing for what the query computes later, for the rows that are left, and for what is known without a text.
  CHECK(computed(few, "SELECT upper(d) AS x, i FROM t ORDER BY i LIMIT 5") == std::pair(uint64_t{0}, uint64_t{0}));
  CHECK(computed(few, "SELECT upper(d) AS x FROM t LIMIT 5 OFFSET 7") == std::pair(uint64_t{0}, uint64_t{0}));
  // But with a limit as large as this, it is not later, unless the query returns the text too.
  CHECK(computed(few, "SELECT d, upper(d) AS x, i FROM t ORDER BY i LIMIT 16385") == std::pair(uint64_t{0}, uint64_t{0}));
  CHECK(computed(few, "SELECT upper(d) AS x, i FROM t ORDER BY i LIMIT 16384") == std::pair(uint64_t{0}, uint64_t{0}));
  CHECK(computed(few, "SELECT upper(d) AS x, i FROM t ORDER BY i LIMIT 16385") == std::pair(uint64_t{40}, uint64_t{1}));
  // Each batch has a dictionary of its own here, and is read in many steps, because the texts are long.
  const Coded many({.rows = 60000, .batches = 3, .words = 40, .longest = 2000, .nulls = false, .entry_nulls = false, .empty = 9}, 6);
  CHECK(computed(many, "SELECT i, upper(d) AS x FROM t") == std::pair(uint64_t{120}, uint64_t{3}));
  CHECK(computed(few, "SELECT count(*) FILTER (WHERE d IS NULL) AS n, sum(length(e)) AS l FROM t") == std::pair(uint64_t{0}, uint64_t{0}));
  // A scan has a shorter way for one kind of length alone, but not for both and not for a key.
  CHECK(computed(few, "SELECT sum(length(d)) AS a, max(length(d)) AS b FROM t") == std::pair(uint64_t{0}, uint64_t{0}));
  CHECK(computed(few, "SELECT sum(length(d)) AS a, max(octet_length(d)) AS b FROM t").second >= 1);
  CHECK(computed(few, "SELECT length(d) AS k, count(*) AS n FROM t GROUP BY k") == std::pair(uint64_t{40}, uint64_t{1}));
  // With an entry for four rows it pays, with one more it does not.
  const Coded above(table(150000, 37500), 2), below(table(150000, 37501), 3);
  CHECK(computed(above, key).second == 1);
  CHECK(computed(below, key) == std::pair(uint64_t{0}, uint64_t{0}));
  // Nor if a step takes so many of the rows that the others are too few.
  CHECK(computed(Coded(table(40000, 10000), 4), key).second == 0);
  // Each function by itself. Those of the second list can fail on a row, have no known length, or read more than one column.
  for (const std::string function : {"lower(d)", "upper(d)", "initcap(d)", "trim(d)", "ltrim(d)", "rtrim(d)", "reverse(d)", "substr(d, 2)", "left(d, 2)", "right(d, 2)",
                                     "split_part(d, '1', 1)", "regexp_extract(d, '[0-9]')", "replace(d, 'a', 'b')", "d || 'x'", "length(d)", "octet_length(d)", "strpos(d, '1')", "ascii(d)",
                                     "d LIKE '%1%'", "starts_with(d, 'a')", "regexp_matches(d, '1$')", "d < 'b'", "d IN ('a', 'b')", "d BETWEEN 'a' AND 'b'", "coalesce(d, 'x')",
                                     "nullif(d, 'a1')", "CASE WHEN d < 'b' THEN 1 ELSE 2 END", "NOT (d = 'a1' OR d = 'b2')", "d IS DISTINCT FROM 'a1'"})
    if (computed(few, "SELECT " + function + " AS k, count(*) AS n FROM t GROUP BY k") != std::pair(uint64_t{40}, uint64_t{1})) throw std::runtime_error("not computed once for each text: " + function);
  for (const std::string function : {"regexp_replace(d, '[0-9]', 'x')", "translate(d, 'a', 'b')", "repeat(d, 2)", "replace(d, 'a', d)", "d || e", "d || CAST(i AS VARCHAR)"})
    if (computed(few, "SELECT " + function + " AS k, count(*) AS n FROM t GROUP BY k").first) throw std::runtime_error("computed by the scan: " + function);
  // A filter leaves too few rows for a whole dictionary. Then only the entries of these rows are computed.
  const auto [values, lists] = computed(few, "SELECT upper(d) AS k, count(*) AS n FROM t WHERE i < 30 GROUP BY k");
  CHECK(values && values <= 30 && !lists);
  // Nor does a list pay for the last rows of the table, although as many of them pass the filter as there are entries.
  CHECK(computed(Coded(table(100000, 2000), 5), "SELECT upper(d) AS k, count(*) AS n FROM t WHERE i >= 97000 GROUP BY k").second == 0);
}

// The 40 entries have about 4 MB. With as little memory as that, the query takes those that it needs one after the other.
void LongEntriesInLittleMemory() {
  const auto runtime = MakeTestRuntime({1, 1, uint64_t{1} << 30});
  const Coded coded({.rows = 100000, .batches = 1, .words = 40, .longest = 200000, .nulls = false, .entry_nulls = false, .empty = 9}, 7);
  auto& lists = detail::CountsOfEntryValues().lists;
  const auto lines = [&](const std::string& sql, uint64_t limit, uint64_t made) {
    Session session(runtime, limit);
    coded.AddTo(session, "t");
    lists = 0;
    auto result = Both::Lines(session, sql);
    CHECK(lists == made);
    return result;
  };
  for (const std::string sql : {"SELECT sum(length(d || 'x')) AS a FROM t", "SELECT ascii(upper(d)) AS k, count(*) AS n FROM t GROUP BY k"})
    for (const uint64_t little : {4, 32}) CHECK(lines(sql, little << 20, 0) == lines(sql, 256 << 20, 1));
}

// A text can be longer than the memory of the query, as long as its values are short. It stays with the application, and nobody copies it.
void TextsLargerThanTheMemory() {
  const auto runtime = MakeTestRuntime({1, 1, uint64_t{1} << 30});
  // In the second table one is long, and it comes right after short ones. In the third one most take a step of their own.
  for (const Shape& shape : {Shape{.rows = 3000, .batches = 1, .words = 6, .longest = 8 << 20, .empty = 9}, Shape{.rows = 3000, .batches = 1, .words = 20, .entry_nulls = false, .empty = 9, .last = 8 << 20},
                             Shape{.rows = 30000, .batches = 1, .words = 4000, .longest = 9000, .empty = 9}}) {
    const Coded coded(shape, 14);
    Session much(runtime, uint64_t{1} << 29), little(runtime, 2 << 20);
    for (auto* session : {&much, &little}) coded.AddTo(*session, "t");
    CHECK(much.Sql("SELECT m FROM (SELECT max(octet_length(d)) AS m FROM t) q WHERE m > 7000").Collect().num_rows() == 1);
    for (const std::string sql : {"SELECT sum(CASE WHEN d = 'x' THEN 1 ELSE 0 END) AS n FROM t", "SELECT starts_with(d, 'a') AS a, count(*) AS n FROM t WHERE i < 4 GROUP BY a", "SELECT i, d LIKE '%1' AS a FROM t WHERE i % 700 = 3",
                                  "SELECT sum(octet_length(replace(d, 'b', 'bcde'))) AS n FROM t"})
      CHECK(Both::Lines(little, sql) == Both::Lines(much, sql));
  }
}

// Who wants no rows gets none, and nobody asks the application for its table.
void NoRowsWithoutTheTable() {
  Coded coded({.rows = 600, .words = 20}, 13);
  size_t opened = 0;
  coded.table.open = [&opened, open = coded.table.open](std::span<const size_t> wanted) { return ++opened, open(wanted); };
  coded.table.look = nullptr;
  Session session(MakeTestRuntime({1, 1, uint64_t{1} << 30}), uint64_t{1} << 28);
  coded.AddTo(session, "t");
  const std::string groups = "(SELECT upper(d) AS k, count(*) AS n FROM t GROUP BY k)";
  for (const std::string& sql : std::vector<std::string>{"SELECT max(upper(d)) AS m FROM t", "SELECT upper(d) AS k, count(*) AS n FROM t GROUP BY k", "SELECT upper(d) AS k FROM t UNION ALL SELECT lower(e) FROM t",
                                "SELECT a.k, b.n FROM " + groups + " a JOIN (SELECT lower(e) AS k, count(*) AS n FROM t GROUP BY k) b ON a.k = upper(b.k)",
                                "WITH c AS MATERIALIZED " + groups + " SELECT a.k, b.n FROM c a JOIN c b ON a.k = b.k AND a.n >= b.n",
                                // Only two other parts read the first one.
                                "WITH c AS MATERIALIZED " + groups + ", f AS MATERIALIZED (SELECT k, n + 1 AS n FROM c), g AS MATERIALIZED (SELECT k, n + 2 AS n FROM c) "
                                "SELECT a.k, b.n FROM f a JOIN f b ON a.k = b.k JOIN g x ON x.k = a.k JOIN g y ON y.k = a.k",
                                // Only the two recursions read the part that they share.
                                "WITH RECURSIVE c AS MATERIALIZED " + groups + ", r AS (SELECT 1::BIGINT AS n UNION ALL SELECT r.n + 1 FROM r JOIN c ON c.n > r.n WHERE r.n < 2), "
                                "s AS (SELECT 1::BIGINT AS n UNION ALL SELECT s.n + 1 FROM s JOIN c ON c.n > s.n WHERE s.n < 2) SELECT r.n FROM r JOIN s ON r.n = s.n"}) {
    opened = 0;
    CHECK(!session.Sql("SELECT * FROM (" + sql + ") q LIMIT 0").Collect().num_rows());
    CHECK(!opened);
    auto& values = detail::CountsOfEntryValues().values;
    values = 0;
    CHECK(session.Sql(sql).Collect().num_rows() && opened && values > 0);
  }
}

// Here the values are many times as long as the texts, and the steps have to be as small as that.
void ValuesThatGrow() {
  const Coded coded({.rows = 30000, .batches = 1, .words = 100, .longest = 30, .empty = 9}, 31);
  auto& values = detail::CountsOfEntryValues().values;
  for (const size_t threads : {1, 4}) {
    const Both both(coded, MakeTestRuntime({threads, 1, uint64_t{1} << 30}));
    // The second one grows too much, and how long the third one gets is not known from its constants. So they are computed for each row.
    for (const auto& [sql, computed] : {std::pair("SELECT i, replace('" + std::string(60, 'a') + "' || d, 'a', '" + std::string(15, 'x') + "') AS x FROM t", true),
                                        std::pair("SELECT i, replace('" + std::string(30, 'a') + "' || d, 'a', '" + std::string(40, 'x') + "') AS x FROM t", false),
                                        std::pair("SELECT i, replace('" + std::string(30, 'a') + "' || d, 'a', d || d) AS x FROM t", false)}) {
      for (const uint64_t limit : computed ? std::vector<uint64_t>{1, 3} : std::vector<uint64_t>{128}) {
        values = 0;
        detail::RowSums sums;
        auto stream = both.numbers.Sql(sql).Stream({.memory_limit = limit << 20});
        while (const auto batch = stream.Next()) sums.Add(*batch);
        CHECK((values > 0) == computed);
        CHECK(sums.SameRows(Both::Sums(both.texts, sql)));
      }
    }
  }
}

// A constant that stands for NULL can be longer than all texts. No query may need more memory for it than its own rows take.
void LongConstants() {
  const auto runtime = MakeTestRuntime({1, 1, uint64_t{1} << 30});
  const auto text = [](size_t length, char of) { return "'" + std::string(length, of) + "'"; };
  const Coded all({.rows = 30000, .batches = 1, .nulls = false, .entry_nulls = false, .empty = 9}, 41), some({.rows = 60000, .batches = 2}, 42),
      many({.rows = 60000, .batches = 1, .words = 7000, .null_tenths = 9, .empty = 9}, 43);
  struct Case {
    const Coded& table;
    std::string sql;
    uint64_t limit;
    bool computed;  // by the scan
  };
  for (const auto& [table, sql, limit, computed] : std::vector<Case>{
           // No row is NULL, so nobody needs the 2 MiB.
           {all, "SELECT i, coalesce(d, " + text(2 << 20, 'x') + ") AS x FROM t", 1 << 20, false},
           // The rows of the second batch are all NULL.
           {some, "SELECT i, coalesce(d, " + text(1000, 'x') + ") AS x FROM t", 3 << 20, true},
           {some, "SELECT i, coalesce(d, " + text(1000, 'x') + ") AS x FROM t WHERE i % 20000 = 7", 3 << 20, true},
           {some, "SELECT i, length(coalesce(d, " + text(1000, 'x') + ") || '!') AS x FROM t", 3 << 20, true},
           // Most rows are NULL, and there are more entries than rows that pass.
           {many, "SELECT i, length(coalesce(d, " + text(1000, 'x') + ") || '!') AS x FROM t WHERE i % 8 = 1", 3 << 20, true},
           // These replacements multiply.
           {all, "SELECT i, length(replace(replace(replace(d, 'a', " + text(8, 'b') + "), 'b', " + text(8, 'c') + "), 'c', " + text(8, 'd') + ")) AS x FROM t", 64 << 20, false}}) {
    Session numbers(runtime, 256 << 20), texts(runtime, 256 << 20);
    table.AddTo(numbers, "t");
    texts.RegisterTable("t", numbers.Sql("SELECT * FROM t").Collect());
    const auto answer = [&](const Session& session) {
      detail::RowSums sums;
      auto stream = session.Sql(sql).Stream({.memory_limit = limit});
      while (const auto batch = stream.Next()) sums.Add(*batch);
      return sums;
    };
    auto& values = detail::CountsOfEntryValues().values;
    values = 0;
    try {
      const auto got = answer(numbers);
      if ((values > 0) != computed) throw std::runtime_error(computed ? "the scan computes nothing" : "the scan computes it");
      if (!got.SameRows(answer(texts))) throw std::runtime_error("another answer than with plain texts");
    } catch (const std::exception& error) {
      throw std::runtime_error(std::string(error.what()) + ": " + sql.substr(0, 60) + " … " + sql.substr(sql.size() - 40));
    }
  }
}

// Some letters take two bytes, and three in upper case. A list counts with what it has in the end, and goes if that is too much.
void LettersThatGrow() {
  Session session(MakeTestRuntime({1, 1, uint64_t{1} << 30}));
  session.RegisterTable("x", session.Sql("SELECT 'a' AS s").Collect());
  const auto query = session.Sql("SELECT upper(s) AS r FROM x");
  const auto expression = detail::QueryAccess::Data(query).plan->values.front();
  const detail::EntryValue value{0, expression, expression};
  std::string large;
  for (int i = 0; i < 1000; ++i) large += "\u023f";
  for (const uint64_t mib : {4, 8}) {
    const auto budget = std::make_shared<detail::QueryBudget>(std::make_shared<detail::MemoryLedger>(), mib << 20);
    detail::BudgetResource resource(budget);
    const auto dictionary = detail::NestedColumns::MakeDictionary(budget, Type::Utf8, 100, detail::MakeStrings(budget, 100, 4, [&](size_t) { return detail::StringValue(large); }));
    const auto of_null = detail::ValueOfNull(budget, &resource, value);
    const auto bytes = std::make_shared<std::atomic<uint64_t>>(0);
    {
      detail::SharedEntryResults shared(bytes);
      // The texts have 200 kB, and the values 300 kB. A sixteenth of the memory is 256 or 512 KiB.
      const auto* const results = shared.Get(nullptr, budget, value, of_null, *dictionary, 1000, 1000, 100000, 100000);
      CHECK((results != nullptr) == (mib == 8));
      CHECK(results ? *bytes >= 300000 && detail::StringAt(results->texts->columns.front(), 0)->size() == 3000 : *bytes == 0);
    }
    CHECK(*bytes == 0);
  }
}

// All lists of a scan together take a part of the memory, and not each of them.
void ListsShareTheirMemory() {
  const auto runtime = MakeTestRuntime({1, 1, uint64_t{1} << 30});
  const Coded coded({.rows = 100000, .batches = 1, .words = 2000, .nulls = false, .entry_nulls = false, .empty = 9}, 51);
  auto& lists = detail::CountsOfEntryValues().lists;
  const auto lists_with = [&](uint64_t limit) {
    Session session(runtime, limit);
    coded.AddTo(session, "t");
    lists = 0;
    (void)session.Sql("SELECT max(upper(d)) AS a, max(lower(d)) AS b, max(reverse(d)) AS c FROM t").Collect();
    return lists.load();
  };
  // One needs room for about 50 kB, and takes 30 in the end.
  CHECK(lists_with(2 << 20) == 3 && lists_with(1280 << 10) == 2 && lists_with(1 << 20) == 1);
}

// The value of one entry does not fit into the memory. That must not matter if no row has the entry.
void AnEntryThatNoRowHas() {
  Session session(MakeTestRuntime({1, 1, uint64_t{1} << 30}));
  session.RegisterTable("x", session.Sql("SELECT 'a' AS s").Collect());
  const auto query = session.Sql("SELECT replace(s, 'a', '" + std::string(200, 'b') + "') AS r FROM x");
  const auto& values_of_query = detail::QueryAccess::Data(query).plan->values;
  CHECK(values_of_query.size() == 1);
  const auto expression = values_of_query.front();
  const detail::EntryValue value{0, expression, expression};
  const auto budget = std::make_shared<detail::QueryBudget>(std::make_shared<detail::MemoryLedger>(), uint64_t{64} << 20);
  detail::BudgetResource resource(budget);
  const std::string large(1 << 20, 'a');
  const auto text = [&](size_t entry) { return detail::StringValue(entry == 5 ? std::string_view(large) : std::string_view("cadaver").substr(entry % 7)); };
  const auto dictionary = detail::NestedColumns::MakeDictionary(budget, Type::Utf8, 100, detail::MakeStrings(budget, 100, 4, text));
  const auto of_null = detail::ValueOfNull(budget, &resource, value);
  detail::SharedEntryResults shared(std::make_shared<std::atomic<uint64_t>>(0));
  for (int again = 0; again < 2; ++again) CHECK(!shared.Get(nullptr, budget, value, of_null, *dictionary, 1000, 1000, 100000, 100000));
  const std::vector<uint32_t> numbers{1, 99, 1, 0, 2};
  auto copy = detail::MutableBuffer::Allocate(budget, numbers.size() * sizeof(uint32_t));
  std::memcpy(copy.data(), numbers.data(), numbers.size() * sizeof(uint32_t));
  detail::Column rows(std::move(copy).Freeze());
  rows.children = dictionary;
  const auto values = detail::ValuesOfUsedEntries(nullptr, budget, &resource, value, of_null, rows, numbers.size(), {}, false);
  for (size_t row = 0; row < numbers.size(); ++row) {
    std::string want;
    const auto entry = *text(numbers[row]);
    for (const char c : entry) want += c == 'a' ? std::string(200, 'b') : std::string(1, c);
    CHECK(detail::StringAt(values, row) == want);
  }
}
}  // namespace

int main() {
  try {
    RUN(TheSameAsPlainTexts(1));
    RUN(TheSameAsPlainTexts(4));
    RUN(TheSameAsPlainTextsFromLists(1));
    RUN(TheSameAsPlainTextsFromLists(4));
    RUN(ColumnsWithNumbersAsNames());
    RUN(OnceForEachEntry());
    RUN(LongEntriesInLittleMemory());
    RUN(TextsLargerThanTheMemory());
    RUN(NoRowsWithoutTheTable());
    RUN(ValuesThatGrow());
    RUN(AnEntryThatNoRowHas());
    RUN(LongConstants());
    RUN(LettersThatGrow());
    RUN(ListsShareTheirMemory());
  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
  }
}
