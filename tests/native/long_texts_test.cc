// SPDX-License-Identifier: MIT
// Stages that compute or copy long texts take fewer rows at a time, so that many threads need no more memory than a few.
// The limits follow from the sizes. All threads together have a quarter of the limit in the making, and the blocks that
// texts are built in can take twice of what is in them. So each query fits however the threads are scheduled. Where 16
// threads each make a whole batch of the input, all but the window need more than the limit.
#include <algorithm>
#include <cstdlib>
#include <functional>
#include <map>
#include <string>
#include <vector>

#include "array_fixture.h"
#include "batches_source.h"
#include "nested.h"
#include "quixote/error.h"
#include "quixote/query.h"
#include "quixote/sql.h"
#include "run_test.h"
#include "runtime_factory.h"
#include "utf8.h"

using namespace quixote;

namespace {
using Text = std::function<std::string(size_t)>;
using Number = std::function<int64_t(size_t)>;
using Row = std::pair<int64_t, std::string>;  // The number of a row, and its value.
constexpr uint64_t K = 1 << 10, M = 1 << 20;
constexpr size_t kThreads = 16, kLetters = 4096, kRows = 2560, kBatch = 64;

std::string Times(const std::string& text, size_t times) {
  std::string all;
  all.reserve(text.size() * times);
  while (times--) all += text;
  return all;
}
std::string Letters(size_t i, size_t length = kLetters) { return std::string(length, static_cast<char>('a' + i % 26)); }
std::string Word(size_t i) { return "w" + std::to_string(i); }
std::vector<size_t> Even(size_t rows, size_t batch) {
  std::vector<size_t> sizes(rows / batch, batch);
  if (rows % batch) sizes.push_back(rows % batch);
  return sizes;
}

// A table with the number i of each row, more numbers, and texts, in batches of these sizes.
Table Make(const std::vector<size_t>& sizes, const std::map<std::string, Text>& texts, const std::map<std::string, Number>& numbers = {}) {
  auto all = numbers;
  all.emplace("i", [](size_t i) { return static_cast<int64_t>(i); });
  Schema schema;
  for (const auto& [name, _] : all) schema.fields.push_back({name, Type::Int64, true, {}});
  for (const auto& [name, _] : texts) schema.fields.push_back({name, Type::Utf8, true, {}});
  const auto budget = std::make_shared<detail::QueryBudget>(std::make_shared<detail::MemoryLedger>(), 1ULL << 30);
  std::vector<Batch> batches;
  size_t first = 0;
  for (const auto rows : sizes) {
    std::vector<detail::Column> columns;
    for (const auto& [_, number] : all) {
      auto values = std::make_shared<std::vector<int64_t>>(rows);
      for (size_t r = 0; r < rows; ++r) (*values)[r] = number(first + r);
      columns.push_back({detail::Buffer::Import(std::make_shared<detail::MemoryLedger>(), values, std::as_bytes(std::span(*values)))});
    }
    for (const auto& [_, text] : texts) {
      std::vector<std::string> made;
      for (size_t r = 0; r < rows; ++r) made.push_back(text(first + r));
      columns.push_back(detail::MakeStrings(budget, rows, 4, [&](size_t r) -> detail::StringValue { return std::string_view(made[r]); }));
    }
    batches.push_back(detail::MakeBatch(budget, schema, rows, columns));
    first += rows;
  }
  return Table::FromBatches(schema, std::move(batches));
}

std::string Show(const Type& type, const detail::Column& column, uint64_t row) {
  if (type.id() == TypeId::kStruct) {
    std::string all;
    for (size_t f = 0; f < type.fields().size(); ++f)
      all += Show(type.fields()[f].type, column.children->columns[f], column.offset + row) + ";";
    return all;
  }
  const auto cell = detail::CellAt(type, column, row);
  return !cell.valid ? "NULL" : type.has_byte_offsets() ? std::string(cell.text) : std::to_string(static_cast<int64_t>(cell.number));
}
struct Result {
  std::vector<Row> rows;
  std::vector<uint64_t> batches;  // The rows of each.
  void Add(const Batch& batch) {
    const auto columns = detail::Columns(batch);
    batches.push_back(batch.num_rows());
    for (uint64_t row = 0; row < batch.num_rows(); ++row) {
      const bool numbered = columns.size() > 1;
      rows.emplace_back(numbered ? detail::CellAt(Type::Int64, columns[0], row).number : static_cast<int64_t>(rows.size()),
                        Show(batch.schema().fields[numbered].type, columns[numbered], row));
    }
  }
};

using Tables = std::map<std::string, Table>;
class Engine {
 public:
  // The rows come from a table, or from a source that gives one batch after the other.
  explicit Engine(bool from_source, size_t threads = kThreads)
      : from_source_(from_source), session_(MakeTestRuntime({threads, 1, 4ULL << 30}), 1ULL << 30) {}
  Query Sql(const std::string& sql, const Tables& tables) {
    std::map<std::string, Query> sources;
    for (const auto& [name, table] : tables)
      sources.emplace(name, from_source_ ? session_.FromSource(std::make_shared<BatchesSource>(table)) : session_.FromTable(table));
    return session_.Sql(sql, sources);
  }
  // The consumer keeps all batches.
  Result Stream(const std::string& sql, const Table& table, uint64_t limit = 8 * M, std::optional<size_t> contexts = {},
                const Tables& more = {}) {
    auto tables = more;
    tables.emplace("t", table);
    auto stream = Sql(sql, tables).Stream({.memory_limit = limit, .max_contexts = contexts});
    std::vector<Batch> batches;
    while (auto batch = stream.Next()) batches.push_back(*batch);
    Result result;
    for (const auto& batch : batches) result.Add(batch);
    return result;
  }
  // All columns, one row after the other.
  std::vector<std::string> Cells(const std::string& sql, const Table& table, uint64_t limit) {
    auto stream = Sql(sql, {{"t", table}}).Stream({.memory_limit = limit});
    std::vector<std::string> cells;
    while (const auto batch = stream.Next())
      for (uint64_t row = 0; row < batch->num_rows(); ++row)
        for (size_t c = 0; c < batch->schema().fields.size(); ++c)
          cells.push_back(Show(batch->schema().fields[c].type, detail::Columns(*batch)[c], row));
    return cells;
  }
  // With the rows and batches that the filter got.
  std::pair<Result, OperatorProfile> Collect(const std::string& sql, const Table& table, uint64_t limit,
                                             std::optional<size_t> contexts = {}) {
    const auto collected = Sql(sql, {{"t", table}}).Collect({.memory_limit = limit, .max_contexts = contexts, .profile = true});
    Result result;
    for (const auto& batch : collected.batches()) result.Add(batch);
    const auto profile = collected.profile();
    CHECK(profile);
    const auto filter = std::ranges::find(profile->operators, "Filter", &OperatorProfile::name);
    return {result, filter == profile->operators.end() ? OperatorProfile() : *filter};
  }
  bool Fails(const std::string& sql, const Table& table, uint64_t limit = 8 * M, std::string_view message = {}) {
    try { (void)Stream(sql, table, limit); }
    catch (const EngineError& error) {
      return error.code() == ErrorCode::ResourceLimit && std::string_view(error.what()).find(message) != std::string_view::npos;
    }
    return false;
  }

 private:
  const bool from_source_;
  Session session_;
};

std::vector<Row> Want(size_t rows, const Text& value, const std::function<bool(size_t)>& keep = [](size_t) { return true; }) {
  std::vector<Row> want;
  for (size_t i = 0; i < rows; ++i) if (keep(i)) want.emplace_back(static_cast<int64_t>(i), value(i));
  return want;
}
std::vector<Row> Sorted(std::vector<Row> rows) { std::ranges::sort(rows); return rows; }
void Same(const std::string& what, const std::vector<Row>& got, const std::vector<Row>& want) {
  if (got != want) throw std::runtime_error(what + " is wrong");
}

// 40 batches. If a text is doubled, a batch builds 512 KiB and copies them. The rows of a table keep their order.
void Stages(Engine& engine) {
  const auto table = Make(Even(kRows, kBatch), {{"s", [](size_t i) { return Letters(i); }}});
  const auto words = Make(Even(kRows, kBatch), {{"w", Word}});
  const Text twice = [](size_t i) { return Letters(i, 2 * kLetters); };
  const auto check = [&](const std::string& value, const std::string& where, const Table& from, uint64_t limit, const Text& expected,
                         const std::function<bool(size_t)>& keep = [](size_t) { return true; }) {
    Same(value, engine.Stream("SELECT i, " + value + " AS x FROM t " + where, from, limit).rows, Want(kRows, expected, keep));
  };
  check("concat(s, s)", "", table, 8 * M, twice);
  check("upper(concat(s, s))", "", table, 8 * M, [](size_t i) { return std::string(2 * kLetters, static_cast<char>('A' + i % 26)); });
  check("length(concat(s, s, s, s))", "", table, 8 * M, [](size_t) { return std::to_string(4 * kLetters); });
  check("length(concat(s, s, s, s)) + length(concat('a', 'b'))", "", table, 8 * M, [](size_t) { return std::to_string(4 * kLetters + 2); });
  check("concat(s, s)", "WHERE i % 4 <> 1", table, 8 * M, twice, [](size_t i) { return i % 4 != 1; });
  check("i", "WHERE length(concat(s, s, s)) > 5", table, 8 * M, [](size_t i) { return std::to_string(i); });
  check("struct_pack(a := concat(s, s), b := i)", "", table, 8 * M, [&](size_t i) { return twice(i) + ";" + std::to_string(i) + ";"; });
  // Texts that are much longer than the input.
  check("repeat(w, 2000)", "", words, 8 * M, [](size_t i) { return Times(Word(i), 2000); });
  check("repeat(repeat(w, 50), 40)", "", words, 8 * M, [](size_t i) { return Times(Word(i), 2000); });
  check("repeat(w, 1 + i % 3000)", "", words, 8 * M, [](size_t i) { return Times(Word(i), 1 + i % 3000); });
  check("concat(w, repeat('-', 8000))", "", words, 8 * M, [](size_t i) { return Word(i) + std::string(8000, '-'); });
  check("lpad(w, 8000, '-')", "", words, 8 * M, [](size_t i) { return std::string(8000 - Word(i).size(), '-') + Word(i); });
  // Copies: a batch copies 256 KiB and builds nothing.
  check("s", "WHERE i % 64 <> 1", table, 3 * M, [](size_t i) { return Letters(i); }, [](size_t i) { return i % 64 != 1; });
  check("substr(s, 2)", "", table, 3 * M, [](size_t i) { return Letters(i, kLetters - 1); });
  check("coalesce(s, 'none')", "", table, 3 * M, [](size_t i) { return Letters(i); });
  check("CASE WHEN i >= 0 THEN s ELSE '' END", "", table, 3 * M, [](size_t i) { return Letters(i); });
  // The rows come from another stage, or go into a join, a limit or a window.
  const auto few = Make({kRows / 2}, {}, {{"i", [](size_t i) { return static_cast<int64_t>(2 * i); }}});
  Same("a join", Sorted(engine.Stream("SELECT a.i, x FROM (SELECT i, concat(s, s) AS x FROM t) AS a JOIN few USING (i)", table, 12 * M, {},
                                      {{"few", few}}).rows),
       Want(kRows, twice, [](size_t i) { return i % 2 == 0; }));
  Same("a limit", engine.Stream("SELECT i, concat(s, s) AS x FROM t LIMIT 700 OFFSET 333", table).rows,
       Want(kRows, twice, [](size_t i) { return i >= 333 && i < 1033; }));
  Same("a window", Sorted(engine.Stream("SELECT i, row_number() OVER () + length(x) AS n FROM (SELECT i, concat(s, s) AS x FROM t)", table,
                                        64 * M).rows),
       Want(kRows, [](size_t i) { return std::to_string(i + 1 + 2 * kLetters); }));
  // What does not take much memory is taken as before, whatever else is in the table.
  const auto batches = [&](const std::string& sql, const Table& from,
                           uint64_t limit) { return engine.Stream(sql, from, limit).batches.size(); };
  constexpr auto whole = kRows / kBatch;
  const auto both = Make(Even(kRows, kBatch), {{"s", [](size_t i) { return Letters(i); }}, {"w", Word}});
  CHECK(batches("SELECT i, concat(w, 'x') AS x FROM t", words, 1 << 30) == whole);
  CHECK(batches("SELECT i, w FROM t WHERE i % 2 = 0", words, 1 << 30) == whole);
  CHECK(batches("SELECT i, concat(s, s) AS x FROM t", table, 1 << 30) == whole);
  CHECK(batches("SELECT i, concat(w, 'x') AS x FROM t", both, 8 * M) == whole);
  CHECK(batches("SELECT i, concat(w, 'x') AS x, s FROM t", both, 8 * M) == whole);
  // They are read, but the results are short.
  CHECK(batches("SELECT i, concat(substr(s, 1, 1), 'x') AS x FROM t", table, 8 * M) < 4 * whole);
  const std::string most = "9223372036854775807";
  const auto absurd = engine.Stream("SELECT i, CASE WHEN i < 0 THEN repeat(repeat(w, " + most + "), " + most + ") ELSE w END AS x FROM t",
                                    words, 1 << 30);
  CHECK(absurd.batches.size() < 300 && absurd.batches.back() > 10 && absurd.rows == Want(kRows, Word));
  const auto large = Make(Even(1 << 16, 1 << 15), {{"w", [](size_t i) { return "word number " + std::to_string(i); }}});
  CHECK(engine.Stream("SELECT i, concat(w, '" + std::string(40, '-') + "') AS x FROM t", large, 1 << 30).batches == std::vector<uint64_t>(2,
      1 << 15));
}

void BatchesWithoutRows(Engine& engine) {
  for (const auto& sizes : {std::vector<size_t>{0}, {0, 3, 0, 0, 2}}) {
    size_t rows = 0;
    for (const auto n : sizes) rows += n;
    Same("a table with empty batches",
         engine.Stream("SELECT i, concat(s, s) AS x FROM t WHERE i < 9 AND length(s || nullif(s, 'ab')) IS NULL",
                                                     Make(sizes, {{"s", [](size_t) { return "ab"; }}})).rows,
         Want(rows, [](size_t) { return "abab"; }));
  }
}

void RowsThatNeedTheMemory(Engine& engine) {
  // Each row builds 3 MiB and copies them, which leaves no room for a second one.
  constexpr size_t large = 3 << 19;
  const auto one = Make({24}, {{"s", [](size_t i) { return Letters(i, large); }}});
  const auto got = engine.Stream("SELECT i, concat(s, s) AS x FROM t", one);
  CHECK(got.batches == std::vector<uint64_t>(24, 1) && got.rows == Want(24, [](size_t i) { return Letters(i, 2 * large); }));
  CHECK(engine.Fails("SELECT i, concat(s, s, s, s) AS x FROM t", one));
  // Each batch has one row, so it cannot be cut. 16 threads that each keep what one result needs would fill the limit.
  const auto single = Make(Even(200, 1), {{"s", [](size_t i) { return Letters(i, 1 << 18); }}});
  Same("one row in each batch", engine.Stream("SELECT i, length(x) AS n FROM (SELECT i, concat(s, s) AS x FROM t) AS q", single).rows,
       Want(200, [](size_t) { return std::to_string(1 << 19); }));
  // Every 100th row needs 6 of 8 MiB. The rows around it are as many as the other threads can take.
  const auto length = [](size_t i) { return i % 100 == 50 ? large : kLetters; };
  const auto some = Make(Even(600, kBatch), {{"s", [&](size_t i) { return Letters(i, length(i)); }}});
  Same("a large row now and then", engine.Stream("SELECT i, concat(s, s) AS x FROM t", some).rows,
       Want(600, [&](size_t i) { return Letters(i, 2 * length(i)); }));
  // It is an error, whatever else the threads do, and not a query that waits forever.
  CHECK(engine.Fails("SELECT repeat('a', n) AS x FROM t",
                     Make(Even(6001, 1000), {}, {{"n", [](size_t i) { return i == 3000 ? 20 << 20 : 1; }}}), 14 * M));
}

// How many rows a stage takes follows the last results, the input and the expression.
void SizesThatChange(Engine& engine) {
  // 1,000 long results at the start. The 100,000 short ones behind them are not taken one by one.
  constexpr size_t n = 101'000;
  const auto got = engine.Stream("SELECT i, repeat(w, CASE WHEN i < 1000 THEN 2000 ELSE 1 END) AS x FROM t",
                                 Make(Even(n, 8192), {{"w", Word}}));
  CHECK(got.rows == Want(n, [](size_t i) { return Times(Word(i), i < 1000 ? 2000 : 1); }) && got.batches.back() > 100
        && got.batches.size() < 4000);
  // The first rows are as long as the padding, so their results do not show it. All rows behind them take 16 MiB.
  auto sizes = std::vector<size_t>(200, 1);
  sizes.push_back(4096);
  const Text word = [](size_t i) { return i < 200 ? std::string(kLetters, 'z') : "a"; };
  Same("a padding", engine.Stream("SELECT i, rpad(w, 4096, 'x') AS x FROM t", Make(sizes, {{"w", word}}), 12 * M).rows,
       Want(4296, [&](size_t i) { return word(i) + std::string(kLetters - word(i).size(), 'x'); }));
  // From 1 to 4,000 letters and back. The input shows it, so no batch gets too large, whatever the last ones were.
  for (const int64_t wave : {40, 700, 5000}) {
    const auto letters = [wave](size_t i) { return static_cast<size_t>(1
        + std::abs(static_cast<int64_t>(i) % (2 * wave) - wave) * 4000 / wave); };
    Same("lengths that rise and fall",
         engine.Stream("SELECT i, concat(s, s) AS x FROM t",
                       Make(Even(12'000, 1000), {{"s", [&](size_t i) { return std::string(letters(i), 'x'); }}}), 16 * M).rows,
         Want(12'000, [&](size_t i) { return std::string(2 * letters(i), 'x'); }));
  }
  // Each row builds 1 MB on its way to a short result. All 64 are in one batch.
  const auto short_ones = Make({64}, {{"w", [](size_t) { return "ab"; }}});
  for (const auto& [value, want] : std::map<std::string,
       std::string>{{"repeat(repeat(w, 500000), 0)", ""}, {"repeat(w, length(repeat(w, 500000)) - 999999)", "ab"},
                                                                      {"rpad(w, 5, repeat(w, 500000))", "ababa"},
                                                                      {"substr(repeat(w, 500000), 1, 3)", "aba"}})
    Same(value, engine.Stream("SELECT i, " + value + " AS x FROM t", short_ones, 24 * M).rows, Want(64, [&](size_t) { return want; }));
  // Every row makes 4 KiB. The long texts have 64 times as much, so they must not tell how much a short one makes.
  Same("short texts after long ones", engine.Stream("SELECT length(rpad(w, 4096, 'x')) AS x FROM t",
                                                    Make({64, 64, 8192},
                                                         {{"w", [](size_t i) { return i < 128 ? std::string(256 * K, 'a') : "b"; }}}),
                                                         8 * M, 1).rows,
       Want(8320, [](size_t) { return "4096"; }));
  // The padding is not in the result of rpad. Texts of 128 letters there must not make the guess for the rest far too high.
  const auto padded = engine.Stream("SELECT length(repeat(rpad('x', 2, p), 1024)) AS x FROM t",
                                    Make({12'288}, {{"p", [](size_t i) { return std::string(i < 4096 ? 128 : 1, '-'); }}}), 8 * M, 1);
  CHECK(padded.rows == Want(12'288, [](size_t) { return "2048"; }) && padded.batches.size() < 100);
}

void OneOrManyThreads(bool from_source, size_t threads) {
  Engine engine(from_source, threads);
  // One result of 512 KiB, and then 32,768 empty ones, again and again. The stage learns to go back to whole batches. Some 3
  // to 7 for each turn, as the threads happen to run. Without learning, it would be 11 and more.
  constexpr size_t turns = 60, many = 32'768;
  std::vector<size_t> sizes;
  for (size_t i = 0; i < turns; ++i) sizes.push_back(1), sizes.push_back(many);
  const auto turn = engine.Stream("SELECT length(repeat('a', n)) AS x FROM t",
                                  Make(sizes, {}, {{"n", [](size_t i) { return i % (many + 1) ? 0 : 1 << 19; }}}), 256 * M);
  CHECK(turn.rows == Want(turns * (many + 1), [](size_t i) { return i % (many + 1) ? "0" : "524288"; })
        && turn.batches.size() < 10 * turns);

  // At most one row of 100,000 makes 1 or 2 MB. A filter drops the others, so no result shows that they are short. The long
  // one is in a small batch of its own, so that nothing hides it.
  constexpr size_t n = 100'000;
  struct Dropped { std::string value, where; int64_t count; size_t length; };
  for (const size_t at : {size_t{0}, n / 2, n - 1}) {
    const auto here = std::to_string(at), last = std::to_string(n - 1);
    std::vector<size_t> parts = Even(at, 8192);
    parts.push_back(1);
    for (const auto size : Even(n - at - 1, 8192)) parts.push_back(size);
    for (const auto& [value, where, count, length] : {Dropped{"repeat(w, c)", "i IN (" + here + ", " + last + ")", 1'000'000, 2'000'000},
                                                      {"w", "length(repeat(w, c)) > 1000 OR i = " + last, 1'000'000, 2},
                                                      {"repeat(w, 1000000)", "i = " + here + " AND c > 1", 2, 2'000'000},
                                                      {"rpad(w, 500000, '-')", "i = " + here + " AND c > 1", 2, 500'000}}) {
      const auto table = Make(parts, {{"w", [](size_t) { return "ab"; }}},
                              {{"c", [&, count = count](size_t i) { return i == at ? count : 1; }}});
      const auto [got, filter] = engine.Collect("SELECT i, length(" + value + ") AS n FROM t WHERE " + where, table, 32 * threads * M);
      Same(value, Sorted(got.rows), Want(n, [&, length = length](size_t i) { return std::to_string(i == at ? length : 2); },
                                         [&, count = count](size_t i) { return i == at || (count > 2 && i == n - 1); }));
      // From one row, 15 steps lead back to whole batches. Every thread can take one in each step.
      CHECK(filter.rows_in == n && filter.batches_in < 200 + 40 * threads);
    }
  }

  // The first four batches say that the next one makes little. Taken whole, it makes 16 MiB and needs more than the limit.
  const auto quiet = Make(Even(7168, 1024), {{"s", [](size_t i) { return Letters(i); }}},
                          {{"k", [](size_t i) { return i >= 4096; }}, {"n", [](size_t i) { return i >= 4096 ? 2 * kLetters : 0; }}});
  const auto loud = [](size_t i) { return i >= 4096; };
  const auto check = [&](const std::string& value, const std::string& where, const Text& want) {
    Same(value, engine.Stream("SELECT i, " + value + " AS x FROM t " + where, quiet, 14 * M).rows,
         Want(7168, want, where.empty() ? [](size_t) { return true; } : std::function<bool(size_t)>(loud)));
  };
  check("concat(s, s)", "WHERE k = 1", [](size_t i) { return Letters(i, 2 * kLetters); });
  check("length(concat(s, s, s, s))", "WHERE k = 1", [](size_t) { return std::to_string(4 * kLetters); });
  check("length(CASE WHEN k = 1 THEN concat(s, s, s, s) ELSE '' END)", "",
        [&](size_t i) { return std::to_string(loud(i) ? 4 * kLetters : 0); });
  check("repeat('a', n)", "", [&](size_t i) { return std::string(loud(i) ? 2 * kLetters : 0, 'a'); });
  // The stage below a limit ends while its threads keep rows that they have not computed yet. The long texts are in the
  // filter, because the values of a query are only computed behind its limit.
  for (const auto& [limit, offset] : {std::pair<size_t, size_t>{1, 0}, {700, 0}, {1500, 1100}, {0, 0}})
    Same("a limit", engine.Stream("SELECT i, s FROM t WHERE k = 1 AND length(concat(s, s, s, s)) > 5 LIMIT " + std::to_string(limit)
                                  + " OFFSET " + std::to_string(offset), quiet, 14 * M).rows,
         Want(7168, [](size_t i) { return Letters(i); },
              [&, from = 4096 + offset, count = limit](size_t i) { return i >= from && i < from + count; }));
  // The profile counts a row once, also if the filter saw it again after there was not enough memory for its text.
  const auto [even, filter] = engine.Collect(
      "SELECT i FROM t WHERE k = 1 AND i % 2 = 0 AND length(concat(s, s, s, s, s, s, s, s)) > 5 LIMIT 10000", quiet, 14 * M);
  CHECK(even.rows.size() == 1536 && filter.rows_in == 7168 && filter.rows_out == 1536);
  for (size_t r = 0; r < 1536; ++r) CHECK(even.rows[r].second == std::to_string(4096 + 2 * r));

  // A table of one batch whose filtered rows are collected has a path of its own, which takes a batch again if it is too large.
  const auto batch = Make({kRows}, {{"s", [](size_t i) { return Letters(i); }}});
  Same("collected rows", engine.Collect("SELECT i, length(concat(s, s)) AS x FROM t WHERE i % 2 = 0", batch, 10 * M).first.rows,
       Want(kRows, [](size_t) { return std::to_string(2 * kLetters); }, [](size_t i) { return i % 2 == 0; }));
  Same("collected rows of a filter",
       engine.Collect("SELECT i, i AS x FROM t WHERE length(concat(s, s, i::VARCHAR)) % 2 = 0", batch, 10 * M).first.rows,
       Want(kRows, [](size_t i) { return std::to_string(i); }, [](size_t i) { return std::to_string(i).size() % 2 == 0; }));
  bool failed = false;
  try { (void)engine.Collect("SELECT concat(s, s) AS x FROM t WHERE i >= 0", batch, 10 * M); }
  catch (const EngineError& error) { failed = error.code() == ErrorCode::ResourceLimit; }
  CHECK(failed);
  // A few long texts do not make all batches behind them small.
  const auto [counted, first] = engine.Collect("SELECT i, length(concat(repeat('ab', c), repeat('ab', c))) AS x FROM t WHERE i <> 5",
                                               Make({n}, {}, {{"c", [](size_t i) { return i < 64 ? 100'000 : 1; }}}), 16 * M);
  Same("a few long texts", counted.rows,
       Want(n, [](size_t i) { return std::to_string(i < 64 ? 400'000 : 4); }, [](size_t i) { return i != 5; }));
  CHECK(first.rows_in == n && first.batches_in < 200 * threads);
}

// A row can take most of the limit, so whatever a batch before it needed must be free again.
void RoomForOthers() {
  Engine engine(false, 1);
  const auto collect = [&](size_t rows, const Number& count, size_t contexts) {
    std::vector<std::string> all;
    for (const auto& [_, x] : engine.Collect("SELECT length(repeat('x', c)) AS x FROM t WHERE c > 0", Make({rows}, {}, {{"c", count}}),
                                             8 * M, contexts).first.rows) all.push_back(x);
    return all;
  };
  // One context is done before the other one gets to its long text.
  CHECK(collect(65'536, [](size_t i) { return i % 32'768 ? 0 : 5 << 20; }, 2) == std::vector<std::string>(2, std::to_string(5 << 20)));
  // The first attempt makes room for 32,768 texts, and then the long one does not fit beside it.
  CHECK(collect(32'768, [](size_t i) { return i ? 0 : 8'000'000; }, 1) == std::vector<std::string>{"8000000"});
}

// A computed value that a query uses several times is computed once for each batch, and kept only if there is room.
void RepeatedParts() {
  constexpr size_t rows = 40'000;
  const auto host = [](size_t i) { return "host" + std::to_string(i % 97) + ".example"; };
  const auto table = Make({rows}, {{"s", [&](size_t i) { return i % 11 ? "https://" + host(i) + "/" + std::to_string(i) : ""; }}},
                          {{"g", [](size_t i) { return static_cast<int64_t>(i % 5); }}});
  Engine one(false, 1), four(false, 4);
  // Each arm of the CASE sees other rows than the outputs, and both use the repeated part.
  std::vector<Row> want;
  for (size_t g = 0; g < 5; ++g) {
    std::string most, least = "z";
    int64_t sum = 0;
    for (size_t i = g; i < rows; i += 5) {
      const auto h = i % 11 ? host(i) : "";
      if (h == "host7.example") continue;
      most = std::max(most, h), least = std::min(least, h), sum += static_cast<int64_t>(h.size()) * (i % 3 ? -1 : 1);
    }
    want.emplace_back(static_cast<int64_t>(g), most + least + std::to_string(sum));
  }
  const std::string hosts = "(SELECT i, g, regexp_replace(s, '^https?://([^/]+)/.*$', '\\1') AS h FROM t) AS q WHERE h <> 'host7.example'";
  const std::string lengths = "sum(CASE WHEN i % 3 = 0 THEN length(h) ELSE -length(h) END)";
  const auto by_group = "SELECT g, max(h) || min(h) || " + lengths + "::VARCHAR AS x FROM " + hosts + " GROUP BY g ORDER BY g";
  Same("a repeated part", four.Stream(by_group, table, 64 * M).rows, want);
  // An error in it counts only where it is used.
  const std::string part = " FROM (SELECT i, 100 % (i - 17) AS r FROM t) AS q", used = "SELECT 0 AS i, max(CASE WHEN i > 17 THEN r END) + ";
  Same("a part that can fail", one.Stream(used + "min(CASE WHEN i > 17 THEN r END) AS x" + part, table, 64 * M).rows, {{0, "100"}});
  bool failed = false;
  try { (void)one.Stream(used + "min(r) AS x" + part, table, 64 * M); }
  catch (const EngineError& error) { failed = error.code() == ErrorCode::Invalid; }
  CHECK(failed);
  // Every one of ten results is needed again after all others: all sums come first, and then all maxima. Without kept results
  // the numbers need 530 KiB, or 670 with groups. If all ten were kept, it would be 3 MiB, and 6.5 MiB for text.
  for (const bool text : {false, true})
    for (const bool grouped : {false, true}) {
      std::string outputs, inner;
      for (int v = 0; v < 10; ++v) {
        const auto n = std::to_string(v + 3);
        inner += ", " + (text ? "upper(substr(s, " + n + "))" : "i * " + n + " % 1000") + " AS v" + std::to_string(v);
      }
      for (const std::string f : {text ? "min" : "sum", "max"})
        for (int v = 0; v < 10; ++v) outputs += ", " + f + "(v" + std::to_string(v) + ")::VARCHAR AS " + f + std::to_string(v);
      const auto sql = "SELECT " + std::string(grouped ? "g" : "0 AS g") + outputs + " FROM (SELECT g" + inner + " FROM t) AS q" +
                       (grouped ? " GROUP BY g ORDER BY g" : "");
      CHECK(one.Cells(sql, table, text ? 3300 * K : 800 * K) == one.Cells(sql, table, 64 * M));
    }
  // With a small limit there is no room to keep a result of so large a batch. Then nothing may be computed in another way
  // either: a sum of decimals takes blocks of rows, and not the whole batch at once.
  const std::vector<std::string> texts{"", "a", "ab", "bab", "12", "7", "-3", " c ", std::string(20, 'a'), "zz \u00e9"};
  const auto large = Make({70'000}, {{"u", [&](size_t i) { return texts[i * 13 % 10]; }}},
                          {{"a", [](size_t i) { return static_cast<int64_t>(i * 31 % 41) - 20; }},
                           {"z", [](size_t i) { return static_cast<int64_t>(i * 17 % 59 + 1); }},
                           {"n", [](size_t i) { return static_cast<int64_t>(i * 7919 % 1999) - 999; }},
                           {"m", [](size_t i) { return static_cast<int64_t>(i * 23 % 99); }}});
  const auto decimals = one.Sql("SELECT *, n::DECIMAL(9, 2) AS p, m::DECIMAL(18, 2) AS r FROM t", {{"t", large}}).Collect();
  const std::string twice = "round(r, 1) + round(r, 1)", less = "r * p < p * p";
  const auto totals = "SELECT avg(" + twice + ")::VARCHAR AS a, max(" + twice + ") FILTER (WHERE " + less + ")::VARCHAR AS b, count("
      + less +
                      ") AS c, count(" + less + ") AS d FROM t";
  const std::string groups = "SELECT upper(substr(u, 3, 3)) AS k, (sum(abs(abs(a)) + z))::VARCHAR AS b, "
                             "(sum(CAST(abs(abs(abs(a)) + z) AS DECIMAL(18, 2))))::VARCHAR AS c FROM t GROUP BY 1 ORDER BY 1";
  CHECK(four.Cells(totals, decimals, 6 * M) == four.Cells(totals, decimals, 64 * M));
  CHECK(one.Cells(groups, decimals, 3 * M) == one.Cells(groups, decimals, 64 * M));
  CHECK(four.Cells(groups, decimals, 6 * M) == four.Cells(groups, decimals, 64 * M));
}

// Groups by a text that is computed. More than 16,384 of them are handed over to all threads, and the same keys come again
// after that, some of them long.
void TextKeys() {
  constexpr size_t names = 36'000, some = 8;
  const std::string longest(65'537, 'X');
  const std::vector<std::string> a{longest, "A", "AB", "", "", "a", "a", "a"}, b{"", "b", "", "b", "c", "", "b", "b"};
  std::vector<size_t> sizes{some};
  for (const auto size : Even(names, 1024)) sizes.push_back(size);
  sizes.push_back(some);
  // The first and the last rows have one of the keys above, and each one in between has its own.
  const auto key = [&](size_t i) -> std::pair<std::string, std::string> {
    if (i >= some && i < some + names) return {"item-" + std::to_string(i), ""};
    return {a[i % (some + names)], b[i % (some + names)]};
  };
  const auto table = Make(sizes, {{"a", [&](size_t i) { return key(i).first; }}, {"b", [&](size_t i) { return key(i).second; }}});
  std::map<std::pair<std::string, std::string>, std::pair<int64_t, int64_t>> want;  // How many rows, and the last one.
  for (size_t i = 0; i < names + 2 * some; ++i) {
    auto one = key(i);
    for (auto& c : one.first) c = static_cast<char>(std::tolower(c));
    auto& [n, last] = want[one];
    ++n, last = static_cast<int64_t>(i);
  }
  for (const bool from_source : {false, true}) {
    Engine engine(from_source, 2);
    const auto sql = "SELECT lower(a) AS k, nullif(b, '') AS b, count(*) AS n, max(i) AS last FROM t GROUP BY 1, 2";
    const auto got = engine.Sql(sql, {{"t", table}}).Collect({.memory_limit = 96 * M, .max_contexts = 2, .profile = true});
    auto left = want;  // Each group comes once, and none is missing.
    for (const auto& batch : got.batches())
      for (uint64_t r = 0; r < batch.num_rows(); ++r) {
        const auto columns = detail::Columns(batch);
        const auto cell = [&](size_t c) { return Show(batch.schema().fields[c].type, columns[c], r); };
        const auto group = left.extract({cell(0), cell(1) == "NULL" ? "" : cell(1)});
        CHECK(group && cell(2) == std::to_string(group.mapped().first) && cell(3) == std::to_string(group.mapped().second));
      }
    CHECK(left.empty());
  }
}

// A text of more than 2 GiB fails the query, but only if the query needs its row.
void TooLongTexts() {
  constexpr size_t rows = 40;
  // The last text has 1.1 GiB. Nobody reads its zeros, so they take no memory.
  constexpr size_t large = 1100 * M, bytes = 2 * (rows - 1) + large;
  const std::shared_ptr<std::byte> zeros(static_cast<std::byte*>(std::calloc(bytes, 1)), [](std::byte* memory) { std::free(memory); });
  CHECK(zeros);
  auto ends = std::make_shared<std::vector<int32_t>>(1);
  auto fits = std::make_shared<std::vector<uint8_t>>(rows / 8, uint8_t{0xff});
  for (size_t i = 1; i < rows; ++i) ends->push_back(static_cast<int32_t>(2 * i));
  ends->push_back(static_cast<int32_t>(bytes)), fits->back() = 0x7f;
  const auto ledger = std::make_shared<detail::MemoryLedger>();
  const auto import = [&](const auto& owner, std::span<const std::byte> memory) { return detail::Buffer::Import(ledger, owner, memory); };
  const auto first_columns = Make({rows}, {{"short", [](size_t) { return "q"; }}},
                          {{"g", [](size_t i) { return static_cast<int64_t>(i % 3); }},
                           {"kind", [](size_t i) { return i + 1 < rows ? 1 : 2; }}});
  auto schema = first_columns.schema();
  const auto from = detail::Columns(first_columns.batches()[0]);
  std::vector<detail::Column> columns(from.begin(), from.end());
  schema.fields.push_back({"fits", Type::Boolean, true, {}}), columns.push_back({import(fits, std::as_bytes(std::span(*fits)))});
  schema.fields.push_back({"s", Type::Utf8, true, {}});
  columns.push_back({import(zeros, {zeros.get(), bytes}), {}, 0, 0, import(ends, std::as_bytes(std::span(*ends)))});
  const auto budget = std::make_shared<detail::QueryBudget>(ledger, 1ULL << 30);
  const auto table = Table::FromBatches(schema, {detail::MakeBatch(budget, schema, rows, columns)});

  Engine engine(false);
  // Nearly all rows take the arm with the text. It is then computed for all of them at once.
  for (const std::string value : {"CASE WHEN fits THEN byte_length(s || s) END",
                                  "CASE WHEN NOT fits THEN NULL ELSE byte_length(s || s) END",
                                  "CASE kind WHEN 1 THEN byte_length(s || s) WHEN 2 THEN NULL END",
                                  "CASE WHEN i = 0 THEN 4 WHEN fits THEN byte_length(s || s) END",
                                  "CASE WHEN fits THEN byte_length(upper(s || s)) END",
                                  "nullif(byte_length(CASE WHEN fits THEN s || s ELSE short END), 1)",
                                  "nullif(coalesce(CASE WHEN fits THEN NULL ELSE 1 END, byte_length(s || s)), 1)"})
    Same(value, engine.Stream("SELECT i, " + value + " AS v FROM t ORDER BY i", table, 1 << 30).rows,
         Want(rows, [](size_t i) { return i + 1 < rows ? "4" : "NULL"; }));
  for (const std::string key : {"g", "struct_pack(g := g)", "[g]"})
    for (const std::string total : {"sum(CASE WHEN fits THEN x END)", "sum(x) FILTER (WHERE fits)"})
      Same(total, engine.Stream("SELECT min(g) AS g, " + total + "::BIGINT AS v FROM (SELECT g, " + key
                                + " AS k, fits, byte_length(s || s) AS x FROM t) GROUP BY k ORDER BY g", table, 1 << 30).rows,
           {{0, "52"}, {1, "52"}, {2, "52"}});
  for (const std::string sql : {"SELECT s || s FROM t", "SELECT byte_length(upper(s || s)) FROM t",
                                "SELECT CASE WHEN i >= 0 THEN byte_length(s || s) END FROM t",
                                "SELECT CASE WHEN fits THEN short ELSE s || s END FROM t", "SELECT i FROM t WHERE s || s = 'x'",
                                "SELECT i FROM t WHERE s || s IS NULL", "SELECT count(s || s) FROM t",
                                "SELECT g, max(s || s) FROM t GROUP BY g", "SELECT count(DISTINCT s || s) FROM t",
                                "SELECT s || s, count(*) FROM t GROUP BY 1", "SELECT i FROM t ORDER BY s || s",
                                "SELECT i, lag(s || s) OVER (ORDER BY i) FROM t",
                                "SELECT t.i FROM t LEFT JOIN (SELECT 'q' AS y) AS u ON t.s || t.s = u.y",
                                "SELECT i FROM t WHERE s || s IN (SELECT short FROM t)"})
    if (!engine.Fails(sql, table, 1 << 30, "concatenated text exceeds the output offset limit"))
      throw std::runtime_error(sql + " does not fail");
}
}  // namespace

int main() {
  for (const bool from_source : {false, true}) {
    Engine engine(from_source);
    RUN(Stages(engine));
    RUN(BatchesWithoutRows(engine));
    RUN(RowsThatNeedTheMemory(engine));
    RUN(SizesThatChange(engine));
    for (const size_t threads : {size_t{1}, size_t{3}, kThreads}) RUN(OneOrManyThreads(from_source, threads));
  }
  RUN(RoomForOthers());
  RUN(RepeatedParts());
  RUN(TextKeys());
  RUN(TooLongTexts());
}
