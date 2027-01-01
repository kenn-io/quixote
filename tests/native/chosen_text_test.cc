// SPDX-License-Identifier: MIT
// CASE WHEN c THEN text END hands the text on and only says which rows are NULL. The answers are compared with those that this test works
// out by itself, for texts in memory, in the pages of a file, and as the numbers of dictionary entries.
#include <algorithm>
#include <filesystem>
#include <map>
#include <optional>
#include <random>
#include <string>
#include <vector>

#include "array_fixture.h"
#include "check.h"
#include "kernels_ext.h"
#include "quixote/error.h"
#include "quixote/parquet.h"
#include "quixote/sql.h"
#include "run_test.h"
#include "runtime_factory.h"
#include "string_ops_view.h"
#include "test_platform.h"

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

// With many rows that are not NULL, the text is that of the table. With few of them a copy takes less memory than all the text.
void OnlyMuchTextIsHandedOn() {
  Session session(MakeTestRuntime({1, 1, 64 << 20}), 32 << 20);
  const auto table = session.Sql("SELECT range AS id, 'a longer text ' || range AS s FROM range(1000)").Collect();
  const auto* text = detail::Columns(FirstBatch(table))[1].values.data();
  const auto chosen = [&](const std::string& sql) {
    const auto out = session.Sql(sql, {{"t", session.FromTable(table)}}).Collect();
    return detail::Columns(FirstBatch(out))[0].values.data();
  };
  CHECK(chosen("SELECT CASE WHEN id > 300 THEN s END AS c FROM t") == text && chosen("SELECT CASE WHEN id > 900 THEN s END AS c FROM t") != text);
  CHECK(chosen("SELECT CASE WHEN id > 300 THEN s ELSE 'none' END AS c FROM t") != text);
}

void AnErrorInTheCondition() {
  Session session(MakeTestRuntime({1, 1, 64 << 20}), 32 << 20);
  std::string got;
  try { (void)session.Sql("SELECT CASE WHEN 10 // (id - 5) > 1 THEN s END AS c FROM (SELECT range AS id, 'text' AS s FROM range(10))").Collect(); }
  catch (const EngineError& error) { got = error.what(); }
  CHECK(got.find("line 1, column 21") != got.npos && got.find("division") != got.npos);
}
}  // namespace

int main() {
  RUN(TheAnswersAreRight());
  RUN(OnlyMuchTextIsHandedOn());
  RUN(AnErrorInTheCondition());
}
