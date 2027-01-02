// SPDX-License-Identifier: MIT
// CASE WHEN c THEN text END hands on the numbers of dictionary entries and only says which rows are NULL. The answers are compared with those
// that this test works out by itself, for texts in memory, in the pages of a file, and as the numbers of dictionary entries.
#include <algorithm>
#include <filesystem>
#include <map>
#include <optional>
#include <random>
#include <string>
#include <vector>

#include "array_fixture.h"
#include "check.h"
#include "expression.h"
#include "kernels.h"
#include "kernels_ext.h"
#include "quixote/error.h"
#include "quixote/parquet.h"
#include "quixote/sql.h"
#include "range_selection.h"
#include "run_test.h"
#include "runtime_factory.h"
#include "string_ops_view.h"
#include "test_platform.h"
#include "utf8.h"

using namespace quixote;

namespace {
using Text = std::optional<std::string>;
struct Row { int64_t id; std::optional<int64_t> x; Text s; };

std::vector<Row> RandomRows(size_t count, int different, uint32_t seed) {
  std::mt19937 random(seed);
  std::vector<Row> rows;
  for (size_t i = 0; i < count; ++i) {
    const auto text = static_cast<int>(random() % static_cast<uint32_t>(different));
    rows.push_back({static_cast<int64_t>(i), random() % 9 ? std::optional<int64_t>(random() % 100) : std::nullopt,
                    random() % 7 ? Text(text % 5 ? "text " + std::to_string(text) : std::string(static_cast<size_t>(text % 3) * 20, 'z')) : std::nullopt});
  }
  return rows;
}
Query InMemory(const Session& session, const std::vector<Row>& rows) {
  std::string sql;
  for (const auto& [id, x, s] : rows) sql += (sql.empty() ? "(" : ", (") + std::to_string(id) + ", " + (x ? std::to_string(*x) : "NULL") + ", " + (s ? "'" + *s + "'" : "NULL") + ")";
  return session.FromTable(session.Sql("SELECT id::BIGINT AS id, x::BIGINT AS x, s::VARCHAR AS s FROM (VALUES " + sql + ") AS v(id, x, s) ORDER BY id").Collect());
}
std::vector<std::string> Lines(const Table& table) {
  std::vector<std::string> out;
  for (const auto& batch : table.batches())
    for (uint64_t row = 0; row < batch.num_rows(); ++row) {
      std::string line;
      for (size_t c = 0; c < batch.schema().fields.size(); ++c) {
        const auto& type = batch.schema().fields[c].type;
        const auto& column = detail::Columns(batch)[c];
        if (type.has_byte_offsets()) { const auto text = detail::StringAt(column, row); line += text ? "'" + std::string(*text) + "'|" : "NULL|"; }
        else { const auto value = detail::ColumnVector(type, column); line += detail::IsValid(value, row) ? std::to_string(static_cast<int64_t>(detail::ReadLane(value, row))) + "|" : "NULL|"; }
      }
      out.push_back(line);
    }
  return out;
}
std::string Show(const Text& text) { return text ? "'" + *text + "'|" : "NULL|"; }

void TheAnswersAreRight() {
  const auto dir = MakeTestDirectory("quixote-chosen-text");
  for (const size_t threads : {1, 3}) for (const int different : {12, 2000}) {
    Session session(MakeTestRuntime({threads, 1, 128 << 20}), 64 << 20);
    const auto rows = RandomRows(3000, different, static_cast<uint32_t>(different) + static_cast<uint32_t>(threads));
    session.RegisterQuery("memory", InMemory(session, rows));
    const auto path = (dir / (std::to_string(threads) + "_" + std::to_string(different) + ".parquet")).string();
    WriteParquet(session.Sql("SELECT * FROM memory ORDER BY id"), path, {.row_group_rows = 1000, .page_rows = 300});
    session.RegisterQuery("file", ScanParquet(session, path));
    session.Execute("CREATE TABLE names AS SELECT DISTINCT s, length(s) AS n FROM memory WHERE s IS NOT NULL AND s < 'text 5'");
    // Few rows, about half, nearly all, none, all, and a condition that is a text, too.
    for (const auto& [condition, holds] : std::vector<std::pair<std::string, std::function<bool(const Row&)>>>{
             {"x > 95", [](const Row& r) { return r.x && *r.x > 95; }}, {"x > 50", [](const Row& r) { return r.x && *r.x > 50; }}, {"x > 2", [](const Row& r) { return r.x && *r.x > 2; }},
             {"x > 1000", [](const Row&) { return false; }}, {"id >= 0", [](const Row&) { return true; }}, {"x IS NULL", [](const Row& r) { return !r.x; }},
             {"s LIKE '%1%'", [](const Row& r) { return r.s && r.s->find('1') != std::string::npos; }}, {"x % 10 < 7 OR s = 'text 1'", [](const Row& r) { return (r.x && *r.x % 10 < 7) || r.s == "text 1"; }}})
      for (const std::string table : {"memory", "file"}) {
        const std::string chosen = "CASE WHEN " + condition + " THEN s END";
        std::vector<std::string> all, some, pairs;
        std::map<Text, int64_t> groups;
        int64_t partners = 0, letters = 0;
        for (const auto& row : rows) {
          const Text value = holds(row) ? row.s : std::nullopt;
          all.push_back(std::to_string(row.id) + "|" + Show(value));
          pairs.push_back(std::to_string(row.id) + "|" + Show(value) + Show(row.s));
          if (row.x && *row.x % 3 == 1) some.push_back(std::to_string(row.id) + "|" + Show(value));
          ++groups[value];
          if (value && *value < "text 5") ++partners, letters += static_cast<int64_t>(value->size());
        }
        const auto check = [&](const std::string& sql, const std::vector<std::string>& want) {
          if (Lines(session.Sql(sql).Collect()) != want) throw std::runtime_error(sql);
        };
        check("SELECT id, " + chosen + " AS c FROM " + table + " ORDER BY id", all);
        check("SELECT id, " + chosen + " AS c, s FROM " + table + " ORDER BY id", pairs);  // The text itself is read as well.
        check("SELECT id, " + chosen + " AS c FROM " + table + " WHERE x % 3 = 1 ORDER BY id", some);
        std::vector<std::string> counted;
        for (const auto& [text, n] : groups) if (text) counted.push_back(Show(text) + std::to_string(n) + "|");
        if (groups.contains(std::nullopt)) counted.push_back("NULL|" + std::to_string(groups[std::nullopt]) + "|");
        check("SELECT " + chosen + " AS c, count(*) AS n FROM " + table + " GROUP BY 1 ORDER BY 1 NULLS LAST", counted);
        check("SELECT count(n) AS n, coalesce(sum(n), 0)::BIGINT AS letters FROM " + table + " t LEFT JOIN names ON names.s = CASE WHEN " + (condition.find("s ") == 0 ? "t." + condition : condition.find("s =") != condition.npos ? "x % 10 < 7 OR t.s = 'text 1'" : condition) + " THEN t.s END",
              {std::to_string(partners) + "|" + std::to_string(letters) + "|"});
      }
  }
  std::filesystem::remove_all(dir);
}

// Whoever hides texts with a CASE may send the result on, with all the memory that belongs to it.
void RejectedTextsStayBehind() {
  const auto dir = MakeTestDirectory("quixote-chosen-text-hidden");
  Session session(MakeTestRuntime({2, 1, 128 << 20}), 64 << 20);
  session.Execute("CREATE TABLE memory AS SELECT i AS id, CASE WHEN i % 20 = 7 THEN 'hidden ' ELSE 'shown ' END || i % 40 AS s FROM range(3000) AS t(i)");
  const auto path = (dir / "texts.parquet").string();
  WriteParquet(session.Sql("SELECT * FROM memory ORDER BY id"), path, {.row_group_rows = 1000, .page_rows = 300});
  session.RegisterQuery("file", ScanParquet(session, path));
  session.Execute("CREATE TABLE names AS SELECT DISTINCT s, length(s) AS n FROM memory");
  for (const std::string table : {"memory", "file"}) {
    const std::string chosen = "SELECT id, CASE WHEN id % 20 <> 7 THEN s END AS c FROM " + table;
    for (const auto& [sql, want] : std::vector<std::pair<std::string, uint64_t>>{
             {chosen, 3000}, {chosen + " WHERE id < 2000", 2000}, {chosen + " ORDER BY id LIMIT 100", 100}, {"SELECT c, count(*) AS n FROM (" + chosen + ") GROUP BY c", 39},
             {"SELECT c, n FROM (" + chosen + ") LEFT JOIN names ON s = c", 3000}, {"SELECT c FROM (" + chosen + ") WHERE c IS NULL OR c <> 'shown 1'", 2925}}) {
      const auto result = session.Sql(sql).Collect();
      uint64_t rows = 0;
      for (const auto& batch : result.batches()) {
        rows += batch.num_rows();
        for (const auto& column : detail::Columns(batch)) {
          const std::string_view bytes(reinterpret_cast<const char*>(column.values.data()), column.values.size());
          if (bytes.find("hidden") != bytes.npos) throw std::runtime_error("a hidden text is in the result of " + sql);
        }
      }
      if (rows != want) throw std::runtime_error(std::to_string(rows) + " rows: " + sql);
    }
  }
  std::filesystem::remove_all(dir);
}

// The entries of the dictionary stay where they are, with and without a filter before.
void NumbersAreHandedOn() {
  using namespace detail;
  const auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), uint64_t{1} << 24);
  BudgetResource resource(budget);
  KernelScratch scratch(&resource);
  const std::vector<std::string> texts{"a", "b", "c"};
  const auto entries = NestedColumns::MakeDictionary(budget, Type::Utf8, 3, MakeStrings(budget, 3, 4, [&](size_t i) { return StringValue(texts[i]); }));
  auto numbers = MutableBuffer::Allocate(budget, 7 * 4), ids = MutableBuffer::Allocate(budget, 7 * 8);
  for (size_t i = 0; i < 7; ++i) {
    const auto number = static_cast<uint32_t>(i % 3);
    const auto id = static_cast<int64_t>(i);
    std::memcpy(numbers.data() + i * 4, &number, 4);
    std::memcpy(ids.data() + i * 8, &id, 8);
  }
  Column text(std::move(numbers).Freeze(), {}, 0);
  text.children = entries;
  // True in every row, but NULL in rows 1 and 4.
  auto yes = MutableBuffer::Allocate(budget, 1), known = MutableBuffer::Allocate(budget, 1);
  yes.data()[0] = std::byte{0x7f}, known.data()[0] = std::byte{0x6d};
  const std::vector<Column> input{Column(std::move(ids).Freeze(), {}, 0), text, Column(std::move(yes).Freeze(), std::move(known).Freeze(), 0)};
  const auto column = [](size_t c, Type type) { BoundExpr e{Op::Column, type}; e.column = c; return std::make_shared<const BoundExpr>(std::move(e)); };
  auto five = std::make_shared<BoundExpr>(BoundExpr{Op::Literal, Type::Int64});
  five->value = 5;
  auto less = std::make_shared<BoundExpr>(BoundExpr{Op::Less, Type::Boolean});
  less->left = column(0, Type::Int64), less->right = five;
  const std::vector<uint32_t> odd{0, 2, 4};
  // Rows 1 to 6, and of these the first, third and fifth.
  struct Case { std::shared_ptr<const BoundExpr> condition; Selection selection; std::string want; };
  for (const auto& [condition, selection, want] : std::vector<Case>{{less, {}, "b c a b NULL NULL "}, {less, Selection(odd), "b a NULL "},
                                                                   {column(2, Type::Boolean), {}, "NULL c a NULL c a "}, {column(2, Type::Boolean), Selection(odd), "NULL a c "}}) {
    auto chosen = std::make_shared<BoundExpr>(BoundExpr{Op::IfElse, Type::Utf8, true});
    chosen->left = condition, chosen->right = column(1, Type::Utf8);
    chosen->otherwise = std::make_shared<BoundExpr>(BoundExpr{Op::TypedNull, Type::Utf8, true});
    BoundPlan plan;
    plan.schema = {{{"c", Type::Utf8}}};
    plan.values = {chosen};
    const auto batch = Project(budget, &resource, scratch, plan, input, 1, 6, selection, true);
    const auto& out = Columns(batch)[0];
    CHECK(Dictionary(out) && out.children == entries);
    std::string got;
    for (uint64_t row = 0; row < batch.num_rows(); ++row) {
      const auto value = StringColumnView(out).Get(row);
      got += (value ? std::string(*value) : "NULL") + " ";
    }
    CHECK(got == want);
  }
}

// Of the text itself in a table, and of its numbers in a file, which the join reads.
void AnErrorInTheCondition() {
  const auto dir = MakeTestDirectory("quixote-chosen-text-error");
  Session session(MakeTestRuntime({1, 1, 64 << 20}), 32 << 20);
  session.Execute("CREATE TABLE memory AS SELECT i AS id, 'text ' || i % 4 AS s FROM range(3000) AS t(i)");
  const auto path = (dir / "texts.parquet").string();
  WriteParquet(session.Sql("SELECT * FROM memory ORDER BY id"), path);
  session.RegisterQuery("file", ScanParquet(session, path));
  session.Execute("CREATE TABLE names AS SELECT DISTINCT s, length(s) AS n FROM memory");
  for (const std::string sql : {"SELECT CASE WHEN 10 // (id - 5) > 1 THEN s END AS c FROM memory",
                                "SELECT count(n) AS n\nFROM file LEFT JOIN names ON CASE WHEN 10 // (id - 5) > 1 THEN file.s END = names.s"}) {
    std::string got;
    try { (void)session.Sql(sql).Collect(); }
    catch (const EngineError& error) { got = error.what(); }
    const bool join = sql.find("JOIN") != sql.npos;
    if (got.find(join ? "line 2, column 43" : "line 1, column 21") == got.npos || got.find("division") == got.npos) throw std::runtime_error(sql + ": " + got);
  }
  std::filesystem::remove_all(dir);
}
// In CASE and FILTER. The dictionary of a file has to be checked once, and then its rows are compared by their numbers.
void TextsOfAFileAreLookedUp() {
  const auto dir = MakeTestDirectory("quixote-texts-of-a-file");
  const auto path = (dir / "texts.parquet").string();
  Session session(MakeTestRuntime({2, 1, 128 << 20}), 64 << 20);
  const auto rows = RandomRows(3000, 12, 5);
  WriteParquet(InMemory(session, rows), path);
  session.RegisterQuery("file", ScanParquet(session, path));
  int64_t sum = 0, count = 0;
  for (const auto& row : rows) if (row.s == "text 7") sum += row.x.value_or(0), ++count;
  CHECK(count > 100);
  for (const std::string sql : {"SELECT sum(x) FILTER (WHERE s = 'text 7')::BIGINT AS a, count(*) FILTER (WHERE s = 'text 7') AS n FROM file",
                                "SELECT sum(CASE WHEN s = 'text 7' THEN x END)::BIGINT AS a, count(CASE WHEN s = 'text 7' THEN 1 END) AS n FROM file",
                                "SELECT sum(a)::BIGINT AS a, sum(n)::BIGINT AS n FROM (SELECT id % 3 AS k, sum(x) FILTER (WHERE s = 'text 7') AS a, count(*) FILTER (WHERE s = 'text 7') AS n FROM file GROUP BY k) AS g"}) {
    const auto before = detail::TextsLookedUp().load();
    const auto got = Lines(session.Sql(sql).Collect());
    if (got != std::vector{std::to_string(sum) + "|" + std::to_string(count) + "|"}) throw std::runtime_error(sql + ": " + got.at(0));
    if (detail::TextsLookedUp().load() == before) throw std::runtime_error(sql + ": each row was compared by its text");
  }
  std::filesystem::remove_all(dir);
}
// The same for a table in memory that is grouped by the text of the condition. Each query gets a new table, as its dictionary is checked only once.
void TextsOfATableAreLookedUp() {
  const auto dir = MakeTestDirectory("quixote-texts-of-a-table");
  const auto path = (dir / "texts.parquet").string();
  Session session(MakeTestRuntime({2, 1, 128 << 20}), 64 << 20);
  const auto rows = RandomRows(3000, 12, 5);
  WriteParquet(InMemory(session, rows), path);
  session.RegisterQuery("file", ScanParquet(session, path));
  for (const auto& [from, text] : std::vector<std::pair<std::string, std::string>>{{"file WHERE s IS NOT NULL", "text 7"}, {"file", ""}}) {
    session.Execute("CREATE OR REPLACE TABLE stored AS SELECT * FROM " + from);
    std::map<Text, int64_t> groups;
    for (const auto& row : rows) if (row.s && *row.s != text) ++groups[row.s];
    std::vector<std::string> want;
    for (const auto& [s, n] : groups) want.push_back(Show(s) + std::to_string(n) + "|");
    const auto before = detail::TextsLookedUp().load();
    CHECK(Lines(session.Sql("SELECT s, count(*) AS n FROM stored WHERE s <> '" + text + "' GROUP BY s ORDER BY s").Collect()) == want);
    if (detail::TextsLookedUp().load() == before) throw std::runtime_error("'" + text + "': each row was compared by its text");
  }
  std::filesystem::remove_all(dir);
}
// If a condition or an earlier arm of a CASE leaves a few rows, they are compared sooner than all entries of the dictionary. So nobody looks there.
void FewRowsAreComparedByTheirTexts() {
  const auto dir = MakeTestDirectory("quixote-few-rows");
  const auto path = (dir / "texts.parquet").string();
  Session session(MakeTestRuntime({1, 1, 128 << 20}), 64 << 20);
  const auto rows = RandomRows(3000, 150, 5);
  WriteParquet(InMemory(session, rows), path);
  session.RegisterQuery("file", ScanParquet(session, path));
  const auto ask = [&](const std::string& sql, const auto& counts) {
    session.Execute("CREATE OR REPLACE TABLE stored AS SELECT * FROM file");
    const auto want = std::ranges::count_if(rows, counts);
    const auto before = detail::TextsLookedUp().load();
    if (const auto got = Lines(session.Sql(sql).Collect()); got != std::vector{std::to_string(want) + "|"}) throw std::runtime_error(sql + ": " + got.at(0));
    return detail::TextsLookedUp().load() != before;
  };
  const auto text = *std::ranges::find_if(rows, [](const Row& r) { return r.id % 100 == 0 && r.s && r.s->starts_with("text"); })->s;
  const auto is = [&](const Row& r) { return r.s == text; };
  const std::string one = "count(CASE WHEN s = '" + text + "' THEN 1 END) AS n FROM stored";
  const auto two = [&](const std::string& first) { return "SELECT sum(CASE WHEN " + first + " THEN 0 WHEN s = '" + text + "' THEN 1 ELSE 0 END)::BIGINT AS n FROM stored"; };
  CHECK(ask("SELECT " + one, is));
  CHECK(!ask("SELECT " + one + " WHERE id % 100 = 0", [&](const Row& r) { return is(r) && r.id % 100 == 0; }));
  CHECK(ask(two("id < 100"), [&](const Row& r) { return is(r) && r.id >= 100; }));
  CHECK(!ask(two("id >= 30"), [&](const Row& r) { return is(r) && r.id < 30; }));
  std::filesystem::remove_all(dir);
}
}  // namespace

int main() {
  RUN(TheAnswersAreRight());
  RUN(RejectedTextsStayBehind());
  RUN(NumbersAreHandedOn());
  RUN(TextsOfAFileAreLookedUp());
  RUN(TextsOfATableAreLookedUp());
  RUN(FewRowsAreComparedByTheirTexts());
  RUN(AnErrorInTheCondition());
}
