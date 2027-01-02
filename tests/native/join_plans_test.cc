// SPDX-License-Identifier: MIT
// What the planner makes of outer joins, subqueries, set operations and conditions: which join it chooses, how often it reads a
// table, and that the work grows with a statement and not faster. The answers are in tests/sql and tests/sql_templates.
#include <algorithm>
#include <filesystem>
#include <functional>
#include <map>
#include <memory>
#include <set>
#include <string>
#include <thread>
#include <vector>

#include "plan_work.h"
#include "plans.h"
#include "quixote/error.h"
#include "quixote/parquet.h"
#include "query.h"
#include "run_test.h"
#include "shared_subplan.h"
#include "small_stack.h"
#include "test_platform.h"

using namespace quixote;
using namespace plans;

namespace {
using Strings = std::vector<std::string>;

std::string Fill(std::string text, const std::map<std::string, std::string>& parts) {  // Puts them in the place of {name}.
  for (const auto& [name, part] : parts)
    for (size_t at = 0; (at = text.find("{" + name + "}", at)) != text.npos; at += part.size()) text.replace(at, name.size() + 2, part);
  return text;
}
std::string Join(const Strings& parts, const std::string& between) {
  std::string all;
  for (const auto& part : parts) all += (all.empty() ? "" : between) + part;
  return all;
}
Strings Times(int count, const std::function<std::string(int)>& part) {
  Strings all;
  for (int i = 0; i < count; ++i) all.push_back(part(i));
  return all;
}

// WHERE above an outer join: which conditions go below it, and which make it an inner join.
void ConditionsAboveOuterJoins(const std::shared_ptr<Runtime>& runtime) {
  Session session(runtime, 128 << 20);
  // Each table has nulls, a key twice, and keys that no other table has.
  Run(session, {
      "CREATE TABLE a AS SELECT * FROM (VALUES (1::BIGINT, 1::BIGINT, '1'), (2, 0, '2'), (2, 5, 'x'), (3, NULL, NULL), (4, 3, '4'), (NULL, 2, '5'), (7, 0, '6')) AS v(k, x, s)",
      "CREATE TABLE b AS SELECT * FROM (VALUES (1::BIGINT, 0::BIGINT, 'p'), (2, 1, '2'), (3, NULL, 'q'), (3, 4, NULL), (5, 2, '5'), (NULL, 3, '6'), (8, 0, 'z')) AS v(k, y, t)",
      "CREATE TABLE c AS SELECT * FROM (VALUES (1::BIGINT, 2::BIGINT), (3, 0), (3, 7), (5, NULL), (9, 1), (NULL, 4)) AS v(k, z)",
      "CREATE TABLE narrow AS SELECT k::INTEGER AS k, x FROM (VALUES (1, 1::BIGINT), (2, 0), (3, 5), (NULL, 2), (-4, 3)) AS v(k, x)",
      "CREATE TABLE p AS SELECT * FROM (VALUES (1::BIGINT, 5::BIGINT), (2, 0), (3, NULL), (4, 2), (5, 7)) AS v(id, x)", "ALTER TABLE p ADD PRIMARY KEY (id) NOT ENFORCED"});
  // A condition that no null passes.
  for (const std::string condition : {"b.y > 1", "b.y > a.x", "b.y IN (1, 2)", "NOT (b.y > 1)", "a.x > 1 AND b.t LIKE 'p%'", "b.y IS NOT NULL", "b.y > 1 OR b.k = 2", "b.y BETWEEN 1 AND a.x"}) {
    for (const std::string tables : {"a {kind} JOIN b ON a.k = b.k", "a {kind} JOIN b ON a.k = b.k AND b.y < 4 JOIN c ON c.k = a.k"}) {
      const auto sql = "SELECT a.k, b.y FROM " + tables + " WHERE " + condition;
      Check(session, {{.sql = Fill(sql, {{"kind", "LEFT"}}), .same_as = Fill(sql, {{"kind", "INNER"}})}});
    }
    Check(session, {{"SELECT * FROM a LEFT JOIN b USING (k) WHERE " + condition, {{"inner join", 1}}}});
  }
  // So does the condition of the join with another table.
  const std::string sql = "SELECT a.k, z FROM a {kind} JOIN b ON a.k = b.k {kind} JOIN c ON b.y = c.z JOIN p ON p.id = c.k";
  Check(session, {{.sql = Fill(sql, {{"kind", "LEFT"}}), .same_as = Fill(sql, {{"kind", "INNER"}})}});
  // The text gives the inputs of a join in parentheses, and what follows it after them.
  struct Place { std::string tables, condition; bool below; };
  for (const auto& [tables, condition, below] : {
           Place{"a LEFT JOIN b ON a.k = b.k", "a.x > 1", true}, {"a LEFT JOIN b ON a.k = b.k", "10 // a.x > 1", true}, {"a RIGHT JOIN b ON a.k = b.k", "b.y > 1", true},
           {"a LEFT JOIN b USING (k)", "k > 1", true}, {"a RIGHT JOIN b USING (k)", "k > 1", true}, {"narrow LEFT JOIN b USING (k)", "k > 1", false},
           {"a FULL JOIN b USING (k)", "k > 1", false}, {"a FULL JOIN b ON a.k = b.k", "a.x IS NULL", false}, {"a LEFT JOIN b ON a.k = b.k", "b.y IS NULL", false},
           {"a LEFT JOIN b ON a.k = b.k", "coalesce(b.y, 1) = 1", false}, {"a LEFT JOIN b ON a.k = b.k", "a.x > 1 OR b.y IS NULL", false}}) {
    const auto statement = "SELECT count(*) FROM " + tables + " WHERE " + condition;
    const auto text = session.Sql(statement).Explain();
    const auto joined = text.rfind(')', text.find("reduce"));
    const bool outer = Count(text, "left join (") + Count(text, "right join (") + Count(text, "full join (") == 1;
    if (outer && Count(text, "filter") && (text.find("filter", joined) == text.npos) == below) continue;
    ++wrong, std::cerr << statement << "\n  the condition is in another place\n  " << text << '\n';
  }
  // Each arm of this OR reads one table besides c, so there is a condition on a alone. It goes below the join.
  for (const std::string kind : {"LEFT", "FULL"})
    Check(session, {{"SELECT a.k FROM a " + kind + " JOIN b ON a.k = b.k JOIN c ON ((a.x = 1 AND c.k = 1) OR (a.x = 3 AND c.k = 3)) WHERE b.k IS NULL", {{"table -> filter", 2}}}});
  // Planning the inputs of each join more than once would double the work with each of them.
  std::string left = "p t0", right = "p t39";
  for (int i = 1; i < 40; ++i) left += Fill(" LEFT JOIN p t{i} ON t{i}.id = t{o}.id", {{"i", std::to_string(i)}, {"o", std::to_string(i - 1)}});
  for (int i = 38; i >= 0; --i)
    right = Fill("p t{i} LEFT JOIN (" + right + ") ON t{i}.id = t{n}.id AND t{n}.x > 1", {{"i", std::to_string(i)}, {"n", std::to_string(i + 1)}});
  for (const auto& tables : {left, right})
    for (const auto& [condition, rows] : std::map<std::string, uint64_t>{{"t0.x > 1", 3}, {"t39.x > 1", 3}, {"t20.x > 1 AND t39.x IS NULL", 0}})
      CHECK(session.Sql("SELECT t0.id FROM " + tables + " WHERE " + condition).Collect().num_rows() == rows);
  // So would planning a join again for the conditions of WHERE and once more for the one that OR gives.
  std::string pairs = "p t0";
  for (int i = 0; i < 24; ++i)
    pairs += Fill(" JOIN c c{i} ON (t0.id = 1 AND c{i}.k = 1) OR (t0.id = 5 AND c{i}.k = 9) LEFT JOIN b b{i} ON b{i}.k = t0.id", {{"i", std::to_string(i)}});
  Check(session, {{.sql = "SELECT t0.id, b23.y FROM " + pairs + " WHERE t0.x > 1 ORDER BY 1", .rows = Strings{"1 | 0", "5 | 2"}}});
}

// Conditions that can fail keep their place in a query, and all others may move.
// `a LEFT JOIN b ON a.k = b.k WHERE b.k IS NULL` keeps the rows of a that have no match, as NOT EXISTS does. An anti join makes no row for each match.
// It is one only if the condition is never true for a match, and if nobody misses an error.
void RowsWithoutAMatch(const std::shared_ptr<Runtime>& runtime) {
  Session session(runtime, 128 << 20);
  Run(session, {"CREATE TABLE a AS SELECT * FROM (VALUES (1::BIGINT, 1::BIGINT), (2, 0), (3, NULL), (NULL, 2)) AS v(k, x)", "CREATE TABLE narrow AS SELECT k::INTEGER AS k, x FROM a",
                "CREATE TABLE b AS SELECT * FROM (VALUES (1::BIGINT, 0::BIGINT), (1, 3), (2, NULL), (NULL, 3)) AS v(k, y)", "CREATE VIEW seen AS SELECT k, y FROM b",
                "CREATE TABLE marked (k BIGINT, here BIGINT NOT NULL)", "INSERT INTO marked VALUES (1, 1), (NULL, 2)"});
  const auto check = [&](const std::string& from, const std::string& where, int anti) {
    for (const std::string select : {"*", "a.x", "count(*) AS n"}) {
      const auto sql = "SELECT " + select + " FROM " + from + " WHERE " + where;
      // The one that became an anti join was a left or right join.
      Check(session, {{sql, {{"anti join", anti}}}});
    }
  };
  const std::string equal = "a LEFT JOIN b ON a.k = b.k";
  for (const std::string where : {"b.k IS NULL", "NOT (b.k IS NOT NULL)", "b.k IS NULL AND a.x > 0", "a.x > 0 AND b.k IS NULL", "b.k IS NULL AND b.y IS NULL", "b.y IS NULL AND b.k IS NULL",
                                  "b.k IS NULL AND (a.x > 1 OR b.y IS NULL)", "(b.k IS NULL AND a.x > 1) OR (a.x < 1 AND b.k IS NULL)",
                                  // The first sees all rows of a either way, and the second only those without a match.
                                  "10 // (a.x + 1) > 1 AND b.k IS NULL", "b.k IS NULL AND 10 // (a.x + 1) > 1"})
    check(equal, where, 1);
  // In a row with a match b.k is the same as a.k, and b.y meets the condition on it.
  for (const auto& [from, where] : std::vector<std::pair<std::string, std::string>>{
           {"b RIGHT JOIN a ON a.k = b.k", "b.k IS NULL"}, {"a LEFT JOIN b USING (k)", "b.k IS NULL"}, {"b RIGHT JOIN a USING (k)", "b.k IS NULL"}, {"a NATURAL LEFT JOIN b", "b.k IS NULL"},
           {"narrow AS a LEFT JOIN b ON a.k = b.k", "b.k IS NULL"}, {"a LEFT JOIN b ON a.k = b.k + 1", "b.k IS NULL"}, {"a LEFT JOIN b ON a.x < b.y", "b.y IS NULL"},
           {equal + " AND b.y > 1", "b.y IS NULL"}, {equal + " AND a.x <= b.y", "b.y IS NULL"}, {equal + " AND a.x > 1", "b.k IS NULL"}, {equal + " AND b.y IS NOT NULL", "b.y IS NULL"},
           {"a LEFT JOIN b ON (a.k = b.k AND b.y = 0) OR (a.k = b.k AND a.x = 0)", "b.k IS NULL"}, {"a LEFT JOIN b ON a.k IS NOT DISTINCT FROM b.k AND a.x = b.y", "b.y IS NULL"},
           {"a LEFT JOIN seen AS b ON a.k = b.k", "b.k IS NULL"}, {"a LEFT JOIN (SELECT k, count(*) AS n FROM b GROUP BY k) AS b ON a.k = b.k", "b.k IS NULL"},
           {"a LEFT JOIN (SELECT b.k FROM b JOIN marked m ON b.k = m.k) AS b ON a.k = b.k", "b.k IS NULL"}, {"a LEFT JOIN (SELECT k FROM b UNION ALL SELECT k FROM marked) AS b ON a.k = b.k", "b.k IS NULL"},
           // These columns have no NULL.
           {"a LEFT JOIN marked AS b ON a.k = b.k", "b.here IS NULL"}, {"a LEFT JOIN marked AS b ON a.k IS NOT DISTINCT FROM b.k", "b.here IS NULL"}, {"marked AS b RIGHT JOIN a ON a.k = b.k OR a.x = b.k", "b.here IS NULL"},
           // Another condition leaves no row of b without a match.
           {"a FULL JOIN b ON a.k = b.k", "b.k IS NULL AND a.x > 0"}, {"b FULL JOIN a ON a.k = b.k", "a.k = 3 AND b.k IS NULL"},
           {equal + " LEFT JOIN marked m ON a.k = m.k", "b.k IS NULL"}, {equal + " LEFT JOIN marked m ON b.k = m.k", "b.k IS NULL"}, {equal + ", marked m", "b.k IS NULL AND m.k = a.k"}})
    check(from, where, 1);
  check(equal + " LEFT JOIN marked m ON a.k = m.k", "b.k IS NULL AND m.k IS NULL", 2);
  Check(session, {{"WITH w AS (SELECT * FROM b) SELECT a.* FROM a LEFT JOIN w ON a.k = w.k WHERE w.k IS NULL", {{"anti join", 1}}}});
  // A row with a match can meet the condition, or both sides keep rows without one.
  for (const auto& [from, where] : std::vector<std::pair<std::string, std::string>>{
           {equal, "b.y IS NULL"}, {"b RIGHT JOIN a ON a.k = b.k", "b.y IS NULL"}, {equal, "a.k IS NULL"}, {"b RIGHT JOIN a ON a.k = b.k", "a.k IS NULL"}, {"a LEFT JOIN b USING (k)", "k IS NULL"},
           {"a FULL JOIN b ON a.k = b.k", "b.k IS NULL"}, {"b FULL JOIN a ON a.k = b.k", "b.k IS NULL"}, {"a FULL JOIN b USING (k)", "b.k IS NULL"}, {equal, "b.k IS NULL OR a.x > 0"}, {equal, "b.k IS NULL OR b.y IS NULL"},
           {equal, "coalesce(b.k, 1) = 1"}, {equal, "b.k IS NOT NULL"}, {"a LEFT JOIN b ON a.k IS NOT DISTINCT FROM b.k", "b.k IS NULL"}, {"a LEFT JOIN b ON a.k = b.k OR a.x = b.y", "b.k IS NULL"},
           {"b RIGHT JOIN a ON a.k = b.k OR a.x = b.y", "b.y IS NULL"}, {"a LEFT JOIN b ON a.k = coalesce(b.k, 1)", "b.k IS NULL"}, {equal + " AND (b.y = 1 OR a.x = 1)", "b.y IS NULL"},
           {"a ASOF LEFT JOIN b ON a.k = b.k AND a.x >= b.y", "b.k IS NULL"}, {"a JOIN b ON a.k = b.k", "b.k IS NULL"}})
    check(from, where, 0);
  // ON, a condition, a key that has to be cast, or a column of b can fail.
  for (const auto& [from, where] : std::vector<std::pair<std::string, std::string>>{
           {equal + " AND 10 // b.y > 1", "b.k IS NULL"}, {"b RIGHT JOIN a ON a.k = b.k AND 10 // b.y > 1", "b.k IS NULL"}, {"narrow AS a LEFT JOIN b USING (k)", "b.k IS NULL"}, {equal, "coalesce(10 // b.y, 5) > 1 AND b.k IS NULL"},
           {equal, "(b.k IS NULL AND 10 // b.y > 1) OR (b.k IS NULL AND a.x = 1)"}, {"b RIGHT JOIN a ON a.k = b.k", "(10 // b.y > 1 AND b.k IS NULL) OR (b.k IS NULL AND a.x = 1)"},
           {"a LEFT JOIN (SELECT k, 10 // y AS y FROM b) AS b ON a.k = b.k", "b.k IS NULL"}, {"(SELECT k, 10 // y AS y FROM b) AS b RIGHT JOIN a ON a.k = b.k", "b.k IS NULL"},
           {"a LEFT JOIN (SELECT k FROM b WHERE 10 // y > 1) AS b ON a.k = b.k", "b.k IS NULL"}, {"a LEFT JOIN (SELECT k, sum(10 // y) AS y FROM b GROUP BY k) AS b ON a.k = b.k", "b.k IS NULL"},
           {"a LEFT JOIN (SELECT b.k FROM b JOIN marked m ON b.k = m.k AND 10 // b.y > 1) AS b ON a.k = b.k", "b.k IS NULL"}, {"a LEFT JOIN b ON a.k = b.y::VARCHAR::BIGINT", "b.y IS NULL"}})
    check(from, where, 0);
}

void OrderOfJoins(const std::shared_ptr<Runtime>& runtime) {
  Session session(runtime, 128 << 20);
  Run(session, {
      "CREATE TABLE sales AS SELECT range % 10 AS day, range % 12 AS item, range % 7 AS shop, range / 4 AS price FROM range(60)",
      "CREATE TABLE days AS SELECT range AS day, range // 3 AS month FROM range(10)",
      "CREATE TABLE items AS SELECT range AS item, (10 + range % 5)::VARCHAR || '-' || range::VARCHAR AS code, range::DOUBLE AS most, range % 4 AS pack FROM range(12)",
      "CREATE TABLE shops AS SELECT range AS shop, (10 + range)::VARCHAR || '999' AS zip, range AS size, range::DECIMAL(12, 2) AS rate FROM range(7)",
      "CREATE TABLE months AS SELECT 'shop ' || s.range::VARCHAR AS shop, 'item ' || i.range::VARCHAR AS item, m.range AS month, (1 + s.range + i.range + m.range)::DOUBLE AS price"
      " FROM range(2) AS s, range(2) AS i, range(4) AS m",
      "CREATE TABLE here AS SELECT range AS x, range % 7 AS y FROM range(20)", "CREATE TABLE there AS SELECT range AS x, range % 5 AS y FROM range(19, 39)",
      "CREATE TABLE ones AS SELECT 1::BIGINT AS one, range AS id, 10 + range AS ten_more FROM range(20)"});
  const std::string four = " FROM days, sales, items, shops WHERE days.day = sales.day AND sales.item = items.item AND sales.shop = shops.shop AND days.day = 3";
  for (const std::string condition : {"code <> zip", "substring(code, 1, 2) <> substring(zip, 1, 2)", "left(code, 2) <> right(zip, 2)", "most <= 0.5 * price", "pack + size > 1",
                                      "rate <= 0.5e0 * price", "(pack + size) % 3 > 0",
                                      // These fail only where no data is, such as for a text of 2 GiB.
                                      "upper(code) <> lower(zip)", "code || zip <> 'x'", "concat_ws('-', code, zip) <> 'x'", "length(code || zip) > 1", "replace(code, zip, '') <> 'x'",
                                      "CAST(pack AS VARCHAR) <> zip", "round(price, 1) <> most"}) {
    // In the order of the FROM clause, the first join would keep all sales in its hash table.
    int64_t rows = 0;
    for (const auto ok : Values(session.Sql("SELECT " + condition + " AS ok" + four).Collect())) rows += ok.value_or(0);
    Check(session, {{.sql = "SELECT count(*) AS n" + four + " AND " + condition, .rows = Strings{std::to_string(rows)}, .most_built = 59}});
  }
  // Each month meets the month before and the month after it. These two agree in shop and item, but nothing says which months
  // they are, so a join of the two alone gives every pair of months.
  for (const std::string number : {"month", "rank() OVER (PARTITION BY shop, item ORDER BY month)", "dense_rank() OVER (PARTITION BY item, shop ORDER BY month DESC)",
                                   "row_number() OVER (PARTITION BY shop, item ORDER BY sum(price))"})
    Check(session, {{.sql = "WITH m AS (SELECT sum(price) AS total, " + number + " AS number, item, shop FROM months GROUP BY shop, item, month) SELECT count(*) AS n FROM m a, m b, m c"
                            " WHERE a.shop = b.shop AND a.item = b.item AND a.shop = c.shop AND a.item = c.item AND a.number = b.number + 1 AND a.number = c.number - 1"
                            " AND abs(a.total - b.total) / c.total > 0", .rows = Strings{"8"}, .joins = 2, .most_joined = 16}});
  // Nothing here says that a row of g meets at most one of w. It meets all of them. Only one x is in both g and h, so a join of g
  // and w first would give all pairs of their rows.
  for (const auto& [w, condition] : std::vector<std::pair<std::string, std::string>>{
           {"SELECT one FROM ones GROUP BY one, id", "g.n = w.one"},
           {"SELECT one, rank() OVER (PARTITION BY one ORDER BY count(*)) AS place FROM ones GROUP BY one, id", "g.n = w.one AND g.m = w.place"},
           {"SELECT large FROM (SELECT 4611686018427387904 + id AS large FROM ones) GROUP BY large", "g.large = w.large"},
           {"SELECT large FROM (SELECT 4611686018427387904 + id AS large FROM ones) GROUP BY large", "g.large + g.m - 1 = w.large"},
           {"SELECT large FROM (SELECT CAST('1' || repeat('0', 28) || ten_more AS DECIMAL(38, 0)) AS large FROM ones) GROUP BY large", "g.larger = w.large"},
           {"SELECT rank() OVER (ORDER BY digit) AS place FROM (SELECT TRY_CAST(ten_more AS DECIMAL(1, 0)) AS digit FROM ones GROUP BY ten_more)", "g.m = w.place"}})
    Check(session, {{.sql = "WITH g AS (SELECT x, y, count(*) AS n, min(1) AS m, min(4611686018427387904e0) AS large, min(1e30) AS larger FROM here GROUP BY x, y),"
                            " h AS (SELECT x, y FROM there GROUP BY x, y), w AS (" + w + ") SELECT count(*) AS n FROM g, h, w WHERE g.x = h.x AND " + condition,
                     .rows = Strings{"20"}, .joins = 2, .most_joined = 20}});
  // Every item passes the part of the OR that is about it alone. The join leaves few rows to compute a text for.
  const auto profile = *session.Sql("SELECT count(*) AS n FROM items, shops WHERE items.item = shops.shop AND"
                                    " ((left(items.code, 1) = '1' AND shops.size = 1) OR (left(items.code, 1) = '1' AND shops.size = 2))").Collect({.profile = true}).profile();
  for (const auto& op : profile.operators) CHECK(!(op.name == "Filter" && op.rows_in == 12) && !(op.name == "HashJoin" && op.rows_in > 12 + 7));
}

// The plain parts of an OR over two tables filter both, whatever else its arms ask for. Without that, the join gets all rows.
void AnOrFiltersBothTables(const std::shared_ptr<Runtime>& runtime) {
  Session session(runtime, 128 << 20);
  Run(session, {"CREATE TABLE parts AS SELECT range AS part, range % 10 AS brand, 'b' || (range % 3) AS box FROM range(100)",
                "CREATE TABLE sales AS SELECT range % 100 AS part, range % 7 AS mode, 'note' || (range % 5) AS note, DATE '2024-01-01' + (range % 50)::INTEGER AS day, (range % 30)::DECIMAL(12, 2) AS price,"
                " range % 9 AS units FROM range(1000)"});
  for (const std::string condition : {
           "upper(note) = 'NOTE1'", "lower(note) = 'note1'", "length(note) = 5", "replace(note, 'n', 'm') <> 'x'", "note || 'x' <> 'x'", "concat(note, 'x') <> 'x'", "note || box <> 'x'", "reverse(note) <> 'x'",
           "trim(note) <> ''", "lpad(note, 9, ' ') <> 'x'", "regexp_replace(note, 'n', 'm') <> 'x'", "regexp_matches(note, '^n')", "CAST(units AS VARCHAR) <> 'x'", "CAST(day AS VARCHAR) <> 'x'",
           "day + INTERVAL 30 DAY > DATE '2024-02-01'", "day - DATE '2024-01-01' > 1", "date_trunc('month', day) = DATE '2024-01-01'", "extract(year FROM day) = 2024", "round(price, 0) > 1", "abs(units) > 1",
           "sqrt(units) >= 0", "units + brand > 1", "coalesce(note, 'x') <> 'x'", "CASE WHEN units > 1 THEN 1 ELSE 2 END > 0",
           // Some rows make these fail. They only get fewer rows to fail on.
           "10 // units > 0", "CAST(right(note, 1) AS INTEGER) >= 0"}) {
    const std::string from = "SELECT count(*) AS n FROM sales JOIN parts ON sales.part = parts.part WHERE ";
    for (const std::string where : {"(brand = 1 AND mode = 2 AND units <> 0 AND " + condition + ") OR (mode = 3 AND brand = 4 AND units <> 0)",
                                    "(units <> 0 AND brand = 4 AND mode = 3) OR (" + condition + " AND units <> 0 AND mode = 2 AND brand = 1)"})
      Check(session, {{.sql = from + where, .shown = {{"table -> filter", 2}}}});
  }
  // A part that makes a text for each row is left out alone, and not with the rest of its arm.
  Check(session, {{.sql = "SELECT count(*) AS n FROM sales JOIN parts ON sales.part = parts.part WHERE (brand = 1 AND mode = 2 AND left(note, 2) = 'no') OR (brand = 4 AND mode = 3 AND substring(note, 1, 1) = 'n')",
                   .shown = {{"table -> filter", 2}}}});
  // An arm that says nothing plain of a table lets all of its rows through.
  Check(session, {{.sql = "SELECT count(*) AS n FROM sales JOIN parts ON sales.part = parts.part WHERE (brand = 1 AND upper(note) = 'NOTE1') OR (mode = 3 AND brand = 4)", .shown = {{"table -> filter", 1}}}});
}

// Whether an integer can overflow is asked about the whole query. Asked for each of many conditions, that took seconds for 400, and the
// limit for the work of planning refused 800.
void ManyConditionsThatComputeTexts(const std::shared_ptr<Runtime>& runtime) {
  Session session(runtime, 128 << 20);
  constexpr int kMany = 100;
  const auto columns = Join(Times(kMany, [](int i) { return "'x' AS s" + std::to_string(i); }), ", ");
  for (const std::string table : {"a", "b"}) Run(session, {"CREATE TABLE " + table + " AS SELECT 1 AS k, " + columns});
  Run(session, {"CREATE TABLE c AS SELECT 1 AS k"});
  const auto sql = "SELECT count(*) AS n FROM a, b, c WHERE a.k = b.k AND b.k = c.k AND " +
                   Join(Times(kMany, [](int i) { return Fill("upper(a.s{i}) = upper(b.s{i})", {{"i", std::to_string(i)}}); }), " AND ");
  const auto usual = std::exchange(detail::max_plan_work, 4000);
  Check(session, {{.sql = sql, .rows = Strings{"1"}}});
  detail::max_plan_work = usual;
}

// A lookup takes longer in a large table than in a small one. So of two joins that leave about as many rows, that with the small table
// comes first, and then fewer rows are looked up in the large one. A join that leaves far fewer rows comes first in any case.
void LookupsInASmallTableComeFirst(const std::shared_ptr<Runtime>& runtime) {
  Session session(runtime, 128 << 20);
  Run(session, {"CREATE TABLE sales AS SELECT range * 7919 % 20000 AS item, range * 31 % 200 AS day FROM range(20000)",
                "CREATE TABLE items AS SELECT range AS item FROM range(20000)", "CREATE TABLE days AS SELECT range AS day FROM range(200)"});
  for (const auto& [items, first] : {std::pair<std::string, uint64_t>{"10000", 104}, {"2000", 2000}}) for (const std::string tables : {"items, days", "days, items"}) {
    const auto result = session.Sql("SELECT count(*) AS n FROM sales, " + tables + " WHERE sales.item = items.item AND sales.day = days.day AND items.item < " + items + " AND days.day < 104")
                            .Collect({.profile = true});
    const auto profile = *result.profile();
    const auto join = std::ranges::find(profile.operators, "HashJoin", &OperatorProfile::name);
    CHECK(join != profile.operators.end() && join->build_rows == first);
  }
}

// What the planner knows of the keys that come out of a UNION ALL, from the statistics of files.
void KeysOfUnions(const std::shared_ptr<Runtime>& runtime, const std::string& folder) {
  Session session(runtime, 128 << 20);
  EnableParquetSql(session);
  const std::string items = "range AS item, (range - 1000) * 11 % 3000 AS maker FROM range(1000, 2000)";
  for (const auto& [name, columns] : std::map<std::string, std::string>{
           {"old_items", "range AS item, range * 7 % 3000 AS maker FROM range(1000)"}, {"new_items", items}, {"narrow_items", "range::INTEGER AS item, (range - 1000) * 11 % 3000 AS maker FROM range(1000, 2000)"},
           {"items_with_nulls", "nullif(range, 1500) AS item, (range - 1000) * 11 % 3000 AS maker FROM range(1000, 2000)"}, {"sold", "range % 20 * 100 AS item FROM range(200)"},
           {"makers", "range AS maker FROM range(3000)"},
           // 2,000 rows for twenty items, a hundred for each.
           {"orders", "range % 20 AS item, range // 20 AS shop FROM range(2000)"}, {"stock", "range AS item, range % 100 AS shop FROM range(3000)"}, {"wanted", "range AS item FROM range(20)"},
           {"shops", "range AS shop FROM range(100)"}}) {
    session.Execute("COPY (SELECT " + columns + ") TO '" + folder + "/u_" + name + ".parquet' (FORMAT PARQUET)");
    session.Execute("CREATE VIEW " + name + " AS SELECT * FROM read_parquet('" + folder + "/u_" + name + ".parquet')");
  }
  session.Execute("CREATE TABLE items_in_memory AS SELECT " + items);
  const std::string old = "SELECT * FROM old_items UNION ALL ", sql = "SELECT count(*) AS n FROM ({items}) AS items, sold, makers WHERE items.item = sold.item AND items.maker = makers.maker";
  // The 200 sales leave as many of the items, or fewer. So the next join keeps these, and not the 3,000 makers or 2,000 items.
  for (const auto& [union_all, rows] : std::map<std::string, uint64_t>{
           {old + "SELECT * FROM new_items", 200}, {old + "SELECT * FROM narrow_items", 200}, {old + "SELECT * FROM items_with_nulls", 190},
           {"SELECT * FROM old_items WHERE item < 500 UNION ALL SELECT * FROM old_items WHERE item >= 500 UNION ALL SELECT * FROM new_items", 200},
           // A side without rows has no values, so nobody has to know them.
           {old + "SELECT * FROM new_items UNION ALL SELECT * FROM items_in_memory WHERE false", 200}})
    Check(session, {{.sql = Fill(sql, {{"items", union_all}}), .built = {{std::min<uint64_t>(rows, 200), 200}}, .rows = Strings{std::to_string(rows)}}});
  // A side without statistics leaves the union without.
  for (const std::string side : {"SELECT * FROM items_in_memory", "SELECT item + 0 * maker, maker FROM new_items"})
    Check(session, {{.sql = Fill(sql, {{"items", old + side}}), .built = {{200, 2000}}, .rows = Strings{"200"}}});
  // The orders have a hundred rows for each wanted item. The stock has one row for each of 3,000 items.
  Check(session, {{.sql = "SELECT count(*) AS n FROM (SELECT * FROM orders UNION ALL SELECT * FROM stock) AS moves, wanted, shops WHERE moves.item = wanted.item AND moves.shop = shops.shop",
                   .built = {{20, 100}}, .rows = Strings{"2020"}}});
}

// A subquery reads the rows around it once, or only for the keys that they have.
void SubqueriesReadOnce(const std::shared_ptr<Runtime>& runtime) {
  Session session(runtime, 128 << 20);
  Run(session, {
      "CREATE TABLE shops AS SELECT range AS id, chr(96 + range::INTEGER) AS area FROM range(1, 9)", "CREATE TABLE vendors AS SELECT * FROM (VALUES (10, true), (20, false), (30, true)) AS v(id, active)",
      "CREATE TABLE offers AS SELECT * FROM (VALUES (1, 10, 20, 5), (1, 10, 20, 5), (1, 30, 10, NULL), (1, 20, 30, 2), (1, NULL, 10, 1), (2, 10, 10, 4), (3, 30, 30, 3), (4, 10, 10, 4),"
      " (5, 10, 10, 5), (6, 10, 10, 6), (7, 10, 10, 7), (8, 10, 10, 8), (NULL, 10, 10, 0)) AS v(shop, vendor, alt, price)",
      "CREATE TABLE bins AS SELECT * FROM (VALUES (1, 10), (1, 30), (2, 10), (3, 30), (4, 10), (5, 10), (6, 10), (7, 10)) AS v(shop, vendor)",
      "CREATE TABLE departments AS SELECT * FROM (VALUES (1, 'a'), (2, 'a'), (3, 'b')) AS v(id, region)", "CREATE TABLE regions AS SELECT * FROM (VALUES ('a', 10), ('b', 20)) AS v(code, zone)",
      "CREATE TABLE items AS SELECT * FROM (VALUES (1, 17, 5), (1, 3, 5), (1, 3, NULL), (2, 2, 3), (2, 2, NULL), (3, 1, 50), (NULL, 3, 9), (4, 4, 1)) AS v(dept, alt, price)",
      "ALTER TABLE shops ADD PRIMARY KEY (id) NOT ENFORCED", "ALTER TABLE vendors ADD PRIMARY KEY (id) NOT ENFORCED", "ALTER TABLE bins ADD PRIMARY KEY (shop, vendor) NOT ENFORCED",
      "ALTER TABLE departments ADD PRIMARY KEY (id) NOT ENFORCED", "ALTER TABLE regions ADD PRIMARY KEY (code) NOT ENFORCED"});
  // The same filtered joins under other names.
  for (const auto& [aggregate, value] : std::map<std::string, std::string>{{"min(amount)", "5"}, {"max(amount)", "5"}, {"count(*)", "3"}, {"count(amount)", "2"}})
    Check(session, {{.sql = "SELECT o.vendor, (SELECT " + aggregate + " FROM vendors v2 JOIN offers AS i(s, v, a, amount) ON v2.id = i.v WHERE v2.active AND i.s = sh.id) AS answer"
                            " FROM offers o JOIN shops sh ON sh.id = o.shop JOIN vendors v ON o.vendor = v.id WHERE sh.area = 'a' AND v.active ORDER BY o.vendor",
                     .scans = 3, .rows = Strings{"10 | " + value, "10 | " + value, "30 | " + value}}});
  Check(session, {
      {.sql = "SELECT o.vendor, (SELECT count(*) FROM offers i WHERE i.shop = sh.id AND i.vendor <> 20) AS n FROM offers o JOIN shops sh ON sh.id = o.shop"
              " WHERE sh.area = 'a' AND o.vendor <> 20 ORDER BY o.vendor", .scans = 2, .rows = Strings{"10 | 3", "10 | 3", "30 | 3"}},
      {.sql = "SELECT o.vendor, (SELECT count(*) FROM offers i JOIN vendors w ON w.id = i.alt WHERE i.shop = b.shop AND i.vendor = b.vendor) AS n FROM bins b"
              " JOIN offers o ON o.shop = b.shop AND o.vendor = b.vendor JOIN vendors v ON v.id = o.alt WHERE b.shop = 1 ORDER BY o.vendor",
       .scans = 3, .rows = Strings{"10 | 2", "10 | 2", "30 | 1"}},
      // A grouping and one total of the same join.
      {.sql = "SELECT dept, sum(price) AS total FROM items JOIN departments ON dept = id WHERE region = 'a' GROUP BY dept HAVING sum(price) > ("
              "SELECT max(p) FROM items AS i(d, a, p) JOIN departments AS r ON i.d = r.id WHERE r.region = 'a')", .scans = 2, .rows = Strings{"1 | 10"}},
      {.sql = "SELECT dept, sum(price) AS total FROM items, departments, regions WHERE dept = id AND region = code AND zone = 10 GROUP BY dept HAVING sum(price) > ("
              "SELECT sum(alt) FROM items, departments, regions WHERE dept = id AND region = code AND zone = 10) / 2", .scans = 3, .rows = Strings{}}});
  // NOT IN without nulls is one join, which keeps the smaller side.
  Run(session, {"CREATE TABLE stock (item INTEGER NOT NULL, site BIGINT, lane BIGINT)", "INSERT INTO stock VALUES (1, 1, 1), (2, 1, 1), (2, 1, 1), (3, NULL, 1), (4, 2, 1)",
                "CREATE TABLE sold (item INTEGER NOT NULL, site BIGINT, lane BIGINT)", "INSERT INTO sold VALUES (1, 1, 1), (1, 1, 1), (3, NULL, 1), (4, 2, 2)"});
  for (const std::string kind : {"anti", "right_anti"}) {
    Check(session, {{.sql = "SELECT item FROM stock o WHERE item NOT IN (SELECT i.item FROM sold i) ORDER BY item", .kinds = {{kind}}, .rows = Strings{"2", "2"}},
                    {.sql = "SELECT item FROM stock o WHERE item NOT IN (SELECT i.item FROM sold i WHERE i.site = o.site AND i.lane = o.lane) ORDER BY item",
                     .kinds = {{kind}}, .rows = Strings{"2", "2", "3", "4"}}});
    session.Execute("INSERT INTO sold SELECT * FROM sold");  // Now it is the larger one.
  }
}

// The keys that a correlated subquery is computed for, taken from the rows around it.
void KeysThatSubqueriesNeed(const std::shared_ptr<Runtime>& runtime) {
  Session session(runtime, 128 << 20);
  // With few outer rows and many groups, only the groups that they ask for are computed. Item i was moved four times, always at
  // place i % 4: item 7 by 34 in all, item 9 by 42 and item 500 never.
  Run(session, {"CREATE TABLE moves AS SELECT range % 100 AS item, range % 4 AS place, range % 100 + range // 100 AS amount FROM range(400)",
                "CREATE TABLE stock AS SELECT * FROM (VALUES (7, 3, 8), (7, 1, 9), (9, 1, 99), (500, 0, 1)) AS v(item, place, held)", "CREATE TABLE keyed AS SELECT * FROM stock",
                "ALTER TABLE keyed ADD PRIMARY KEY (item, place) NOT ENFORCED", "CREATE TABLE where_to AS SELECT * FROM (VALUES (7, 3), (9, 0), (500, 0)) AS v(item, at)",
                "ALTER TABLE where_to ADD PRIMARY KEY (item) NOT ENFORCED", "CREATE TABLE names AS SELECT * FROM (VALUES (7, 8), (9, 99), (500, 1)) AS v(id, low)",
                "ALTER TABLE names ADD PRIMARY KEY (id) NOT ENFORCED", "CREATE TABLE tags AS SELECT * FROM (VALUES (7, 'a'), (7, 'b'), (9, 'c')) AS v(item, tag)",
                "CREATE TABLE wide AS SELECT CASE WHEN range < 10 THEN range ELSE 1000 + range END AS item, 0 AS held, repeat('x', 100) AS note FROM range(40)",
                "CREATE TABLE wide_keyed AS SELECT * FROM wide", "ALTER TABLE wide_keyed ADD PRIMARY KEY (item) NOT ENFORCED",
                "CREATE TABLE labels AS SELECT * FROM (VALUES (7, 'seven'), (9, 'nine')) AS v(item, label)", "CREATE TABLE twice AS SELECT * FROM (VALUES (7), (7), (9), (NULL)) AS v(id)",
                "ALTER TABLE twice ADD PRIMARY KEY (id) NOT ENFORCED"});
  const std::string less = " AS s WHERE held < (SELECT sum(amount) FROM moves AS m WHERE m.item = s.item";
  Check(session, {
      // A declared key is not made distinct again, but a part of it is.
      {.sql = "SELECT item, place, held FROM keyed" + less + " AND m.place = s.place) ORDER BY item, place", .shown = {{"distinct [", 0}}, .rows = Strings{"7 | 3 | 8"}},
      {.sql = "SELECT item, place, held FROM stock" + less + " AND m.place = s.place) ORDER BY item, place", .shown = {{"distinct [", 1}}, .rows = Strings{"7 | 3 | 8"}},
      {.sql = "SELECT item, place FROM keyed" + less + ") ORDER BY item, place", .shown = {{"distinct [", 1}}, .rows = Strings{"7 | 1", "7 | 3"}},
      // More than the key, and a value computed from it.
      {.sql = "SELECT item FROM where_to AS w WHERE 0 < (SELECT sum(amount) FROM moves AS m WHERE m.item = w.item AND m.place = w.at) ORDER BY item", .shown = {{"distinct [", 0}}, .rows = Strings{"7"}},
      {.sql = "SELECT item FROM where_to AS w WHERE 0 < (SELECT sum(amount) FROM moves AS m WHERE m.item = w.item + 0) ORDER BY item", .shown = {{"distinct [", 1}}, .rows = Strings{"7", "9"}},
      // A join that repeats the key.
      {.sql = "SELECT id, tag FROM names JOIN tags ON id = item WHERE low < (SELECT sum(amount) FROM moves WHERE item = id) ORDER BY id, tag", .shown = {{"distinct [", 1}}, .rows = Strings{"7 | 'a'", "7 | 'b'"}},
      // A declared key that is not unique must change neither the rows nor the error.
      {.sql = "SELECT id, (SELECT label FROM labels WHERE item = id) AS label FROM twice ORDER BY id NULLS LAST", .shown = {{"distinct [", 0}},
       .rows = Strings{"7 | 'seven'", "7 | 'seven'", "9 | 'nine'", "NULL | NULL"}}});
  // There are never more groups than outer rows. Here 10 of 40 outer items moved. A hash table of the outer rows would hold the
  // long texts too. One join filters the rows of the subquery by the 40 keys, and the other one adds the groups to the outer rows.
  for (const std::string table : {"wide", "wide_keyed"})
    Check(session, {{.sql = "SELECT item FROM (SELECT item, note FROM " + table + less + ")) ORDER BY item", .built = {{10, 40}}, .rows = Times(10, [](int i) { return std::to_string(i); })}});
  // Values that cannot fail are computed for all keys, if that is cheaper than to look for the keys first. Some have a step after
  // the grouping, which cannot fail for a single row either.
  Run(session, {"CREATE TABLE few AS SELECT * FROM (VALUES (1, 4, '4'), (2, 200, 'no'), (1, 5, '5'), (3, 7, '7')) AS v(k, x, s)", "CREATE TABLE many AS SELECT 1 + 2 * (range % 2) AS k FROM range(500)"});
  for (const std::string value : {"sum(x)", "sum(x * 2 + 1)", "max(abs(x % 7))", "avg(x // 10)", "count(*) FILTER (WHERE x > 4)", "CAST(sum(x) AS TINYINT)", "median(x)", "quantile_cont(x, 0.9)",
                                  "stddev(x)", "corr(x, k)", "arg_max(s, x)", "list(x)", "string_agg(s, ',')", "count(DISTINCT x)", "sum(DISTINCT x)", "count(DISTINCT x) + median(x)", "min(s)", "any_value(s)"})
    Check(session, {{"SELECT (SELECT " + value + " FROM few WHERE few.k = o.k) FROM many o", {{"semi join", 0}}}});
  // A subquery that finds one row is a join. It looks for the keys first if there are few of them, or if a value could fail.
  Run(session, {"CREATE TABLE one_each AS SELECT range AS k, range * 2 AS x, range::VARCHAR AS s FROM range(100)", "CREATE TABLE three AS SELECT * FROM (VALUES (5), (7), (500)) AS v(k)"});
  Check(session, {
      {.sql = "SELECT (SELECT x FROM one_each e WHERE e.k = o.k) AS x FROM many o", .shown = {{"left join with one partner (", 1}, {"semi join", 0}, {"group [", 0}}},
      {.sql = "SELECT (SELECT s::INTEGER FROM one_each e WHERE e.k = o.k) AS x FROM many o", .shown = {{"left join with one partner (", 1}, {"semi join", 1}, {"group [", 0}}},
      {.sql = "SELECT k, (SELECT x FROM one_each e WHERE e.k = o.k) AS x FROM three o ORDER BY k", .shown = {{"left join with one partner (", 1}, {"semi join", 1}, {"group [", 0}},
       .rows = Strings{"5 | 10", "7 | 14", "500 | NULL"}}});
}

// Joins that give one row for each group, conditions that are one key, and nothing between two joins.
void JoinsWithoutExtraSteps(const std::shared_ptr<Runtime>& runtime) {
  Session session(runtime, 128 << 20);
  Run(session, {
      "CREATE TABLE stores AS SELECT * FROM (VALUES (1, 1), (2, 1), (3, 2), (4, NULL)) AS v(id, area)", "ALTER TABLE stores ADD PRIMARY KEY (id) NOT ENFORCED",
      "CREATE TABLE sales AS SELECT * FROM (VALUES (1, 5), (1, 5), (1, NULL), (2, 7), (3, NULL), (3, NULL), (7, 8), (NULL, 9)) AS v(store, units)",
      "CREATE TABLE bins AS SELECT * FROM (VALUES (1, 1), (1, 2), (2, 1)) AS v(site, slot)", "ALTER TABLE bins ADD PRIMARY KEY (site, slot) NOT ENFORCED",
      "CREATE TABLE parts AS SELECT * FROM (VALUES (1, 1, true), (1, 1, true), (1, 1, true), (1, 2, false), (1, 2, true), (2, 1, NULL), (2, NULL, true)) AS v(s, k, ok)",
      "CREATE TABLE lines AS SELECT * FROM (VALUES (1, 10, 5), (1, 20, 6), (2, 10, 7), (3, 30, 8), (NULL, 10, 9)) AS v(ord, part, qty)",
      "CREATE TABLE orders AS SELECT * FROM (VALUES (1, 7), (2, 8), (3, 7), (4, 8)) AS v(id, cust)", "CREATE TABLE customers AS SELECT * FROM (VALUES (7, 'ann'), (8, 'bob')) AS v(cid, name)",
      "CREATE TABLE labels AS SELECT * FROM (VALUES (10, 'bolt'), (20, 'nut'), (30, NULL)) AS v(pid, label)", "CREATE TABLE a (k BIGINT, x BIGINT)", "CREATE TABLE b (k BIGINT)", "CREATE TABLE u (k BIGINT)",
      "CREATE TABLE s (rep VARCHAR, region VARCHAR, team VARCHAR, qty BIGINT)", "CREATE TABLE r (rep VARCHAR, region VARCHAR, team VARCHAR, quota BIGINT)",
      "CREATE TABLE few AS SELECT range AS i FROM range(3)", "CREATE TABLE many AS SELECT range AS j FROM range(300)"});
  for (const std::string tables : {"stores LEFT JOIN sales", "sales RIGHT JOIN stores"})
    Check(session, {{.sql = "SELECT id, area, count(*) AS n, count(units) AS present, min(units) AS lo, max(units) AS hi FROM " + tables + " ON id = store GROUP BY id, area ORDER BY id",
                     .rows = Strings{"1 | 1 | 3 | 2 | 5 | 5", "2 | 1 | 1 | 1 | 7 | 7", "3 | 2 | 2 | 0 | NULL | NULL", "4 | NULL | 1 | 0 | NULL | NULL"}, .joins = 1, .most_joined = 4}});
  Check(session, {{.sql = "SELECT site, slot, count(s) AS n FROM bins LEFT JOIN parts ON site = s AND slot = k AND ok GROUP BY site, slot ORDER BY site, slot",
                   .rows = Strings{"1 | 1 | 3", "1 | 2 | 1", "2 | 1 | 0"}, .joins = 1, .most_joined = 3}});
  // No join hands its rows to a projection that hands them to another join.
  const auto table = session.Sql("SELECT name, label, sum(qty) AS total FROM lines JOIN orders ON ord = id JOIN customers ON cust = cid JOIN labels ON part = pid"
                                 " GROUP BY name, label ORDER BY total").Collect({.profile = true});
  CHECK(ShowRows(table) == (Strings{"'ann' | 'bolt' | 5", "'ann' | 'nut' | 6", "'bob' | 'bolt' | 7", "'ann' | NULL | 8"}));
  const auto profile = *table.profile();
  std::map<uint32_t, const OperatorProfile*> steps;
  for (const auto& op : profile.operators) steps[op.id] = &op;
  int joins = 0;
  for (const auto& op : profile.operators) {
    if (op.name != "HashJoin") continue;
    ++joins;
    const auto* above = op.parent_id ? steps.at(*op.parent_id) : nullptr;
    CHECK(!(above && above->name == "Project" && above->parent_id && steps.at(*above->parent_id)->name == "HashJoin"));
  }
  CHECK(joins == 3);
  // A filter on one table reaches it beside a column of its name. And if the types differ, an equality is an expression and not a
  // plain key. In ON and WHERE it is still one key.
  const std::string cross = "SELECT s.k FROM (SELECT k, x AS f FROM a) s CROSS JOIN (SELECT k AS {name} FROM u) o WHERE s.k + s.f > 1",
                    one = "SELECT n.k FROM (SELECT CAST(k AS INTEGER) AS k FROM a) n JOIN b ON n.k = b.k";
  Check(session, {{.sql = Fill(cross, {{"name", "s"}}), .same_as = Fill(cross, {{"name", "t"}})}, {.sql = one + " WHERE n.k = b.k", .same_as = one}});
  // Each IN, EXISTS or ALL in an expression adds one join, or two without a correlation, and no copy of the rows around it.
  const std::string from = " FROM r WHERE r.team = s.team AND r.quota > s.qty + ";
  for (const std::string mark : {"s.rep IN (SELECT r.rep" + from, "EXISTS (SELECT 1" + from, "s.qty > ALL (SELECT r.quota" + from, "(s.region, s.rep) IN (SELECT r.region, r.rep" + from})
    Check(session, {{"SELECT count(*) FROM s WHERE qty > 100 OR " + Join(Times(3, [&](int i) { return mark + std::to_string(i) + ")"; }), " OR "), {{"join (", 3}, {"table", 4}}}});
  Check(session, {{"SELECT (region, rep) IN (SELECT region, rep FROM r) AS a, (region, rep) NOT IN (SELECT team, rep FROM r) AS b FROM s", {{"join (", 4}}}});
  for (const std::string source : {"s, r WHERE {on}", "s JOIN r ON {on}", "s LEFT JOIN r ON {on}", "s WHERE EXISTS (SELECT 1 FROM r WHERE {on})"})
    Check(session, {{"SELECT s.rep FROM " + Fill(source, {{"on", "(s.region, s.rep) = (r.region, r.rep)"}}), {{"cross join", 0}, {"join (", 1}}}});
  for (const auto& [exists, kind] : std::map<std::string, std::string>{{"NOT ", "anti join"}, {"NOT NOT ", "semi join"}})
    Check(session, {{"SELECT k FROM a WHERE " + exists + "EXISTS (SELECT 1 FROM u WHERE u.k = a.k)", {{kind, 1}}}});
  // Without keys the right input of the plan stays in memory and cannot go to disk. So that is the smaller table.
  for (const std::string on : {"few.i < many.j", "few.i * 2 + 1 < many.j"})
    for (const auto& [kind, kept, swapped] : std::vector<std::array<std::string, 3>>{{"LEFT", "left join", "right join"}, {"RIGHT", "right join", "left join"}})
      Check(session, {{"SELECT i, j FROM few " + kind + " JOIN many ON " + on, {{swapped, 1}}}, {"SELECT i, j FROM many " + kind + " JOIN few ON " + on, {{kept, 1}}}});
}

// `IS NOT DISTINCT FROM` between two columns gives a join keys to look up, as `=` does. Without them it tests every pair of rows.
void JoinsWhereNullsMatch(const std::shared_ptr<Runtime>& runtime) {
  Session session(runtime, 128 << 20);
  Run(session, {"CREATE TABLE a AS SELECT i AS id, nullif(i % 50, 0) AS k, nullif(i % 7, 0) AS m, [i % 3] AS l FROM range(200) AS t(i)", "CREATE TABLE b AS SELECT * FROM a WHERE id < 100",
                "CREATE TABLE c AS SELECT * FROM a WHERE id < 60"});
  const std::string same = "a.k IS NOT DISTINCT FROM b.k", all = "SELECT count(*) FROM a ";
  // Each of these conditions gives two keys, which are columns with names of their own in both inputs. An equality is faster to
  // look up alone. Between the columns of tables, it needs no other names in an inner join.
  for (const std::string kind : {"JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL JOIN"}) {
    const int names = kind == "JOIN" ? 0 : 2;
    Check(session, {{all + kind + " b ON " + same, {{"cross join", 0}, {"__jk", 4}}},
                    {all + kind + " b ON b.m IS NOT DISTINCT FROM a.m AND a.id < b.id + 9 AND " + same, {{"cross join", 0}, {"__jk", 8}}},
                    {all + kind + " b ON a.id = b.id AND " + same, {{"cross join", 0}, {"__jk", names}}}});
  }
  // An equality counts between the inputs that it connects, also through another one.
  Check(session, {{"SELECT count(*) FROM a, b, c WHERE a.id = b.id AND " + same + " AND b.k IS NOT DISTINCT FROM c.k", {{"cross join", 0}, {"__jk", 4}}},
                  {"SELECT count(*) FROM a, b, c WHERE a.id = b.id AND b.m = c.m AND a.k IS NOT DISTINCT FROM c.k", {{"cross join", 0}, {"__jk", 0}}}});
  // One that reads both inputs on one side is no key between them.
  Check(session, {{all + "JOIN b ON a.m + b.m = a.id + b.id AND " + same, {{"cross join", 0}, {"__jk", 4}}},
                  {"SELECT count(*) FROM a, b, c WHERE a.m + b.m = c.m AND " + same, {{"cross join", 0}}}});
  for (const std::string condition : {"EXISTS (SELECT 1 FROM b WHERE {same})", "NOT EXISTS (SELECT 1 FROM b WHERE {same} AND b.id > a.id)", "EXISTS (SELECT 1 FROM b WHERE {same}) OR id = 5",
                                      "id IN (SELECT id FROM b WHERE {same})", "id NOT IN (SELECT id FROM b WHERE {same})", "id > (SELECT max(id) FROM b WHERE {same})"})
    Check(session, {{all + "WHERE " + Fill(condition, {{"same", same}}), {{"cross join", 0}}}});
  // The numbers of range() are never NULL, so this is an equality. A list is no key of a join.
  Check(session, {{.sql = all + "JOIN range(9) AS n(i) ON a.k IS NOT DISTINCT FROM n.i", .same_as = all + "JOIN range(9) AS n(i) ON a.k = n.i"},
                  {.sql = all + "WHERE EXISTS (SELECT 1 FROM range(9) AS n(i) WHERE n.i IS NOT DISTINCT FROM a.k)", .same_as = all + "WHERE EXISTS (SELECT 1 FROM range(9) AS n(i) WHERE n.i = a.k)"},
                  {all + "JOIN b ON a.l IS NOT DISTINCT FROM b.l", {{"cross join", 1}}}});
}

// Set operations look for the rows of one side in the other, and a chain of them removes duplicates once.
void SetOperations(const std::shared_ptr<Runtime>& runtime) {
  Session session(runtime, 128 << 20);
  Run(session, {"CREATE TABLE a (x BIGINT)", "CREATE TABLE b (x BIGINT)", "CREATE TABLE c (x BIGINT)", "CREATE TABLE d (x DOUBLE)"});
  for (const auto& [name, rows] : std::map<std::string, std::string>{{"large", "range(20000)"}, {"small", "range(100)"}}) {
    Run(session, {"CREATE TABLE " + name + " (x BIGINT NOT NULL)", "INSERT INTO " + name + " SELECT range FROM " + rows});
    Run(session, {"CREATE TABLE " + name + "_texts (x VARCHAR NOT NULL)", "INSERT INTO " + name + "_texts SELECT 'text ' || range::VARCHAR FROM " + rows});
  }
  Run(session, {"CREATE TABLE more_texts (x VARCHAR NOT NULL)", "INSERT INTO more_texts SELECT 'text ' || range::VARCHAR FROM range(19000)",
                "CREATE TABLE some AS SELECT range AS x FROM range(100)", "CREATE TABLE some_and_null AS SELECT x FROM some UNION ALL SELECT NULL",
                "CREATE TABLE all_rows AS SELECT range AS x FROM range(200000)"});
  // Grouping the rows of both sides takes many times longer if one of them is large.
  Check(session, {
      {"SELECT x FROM large INTERSECT SELECT x FROM small", {{"semi join", 1}}}, {"SELECT x FROM small EXCEPT SELECT x FROM large", {{"anti join", 1}}},
      {"SELECT x FROM large EXCEPT SELECT x FROM small", {{"anti join", 1}}}, {"SELECT x FROM large_texts INTERSECT SELECT x FROM small_texts", {{"semi join", 1}}},
      // Texts have no short way through a join, so it does not pay for sides of about the same size.
      {"SELECT x FROM large_texts INTERSECT SELECT x FROM more_texts", {{"join", 0}}}, {"SELECT x FROM large INTERSECT ALL SELECT x FROM small", {{"join", 0}}}});
  // Only a UNION that reads another one can do its work too, and only if the rows need no conversion in between: d has another
  // type than the others.
  for (const auto& [sql, times] : std::map<std::string, int>{
           {"{a} UNION {b} UNION {c}", 1}, {"{a} UNION ALL {b} UNION {c}", 1}, {"{a} UNION ({b} UNION {c})", 1}, {"(({a} UNION {b}) UNION ALL {c}) UNION {a}", 1},
           {"SELECT * FROM ({a} UNION {b} UNION {c}) v WHERE x > 1", 1}, {"({a} UNION {b}) UNION ALL {c}", 1}, {"({a} UNION {b} ORDER BY x LIMIT 2) UNION {c}", 2},
           {"{a} UNION {b} UNION BY NAME SELECT 7 AS y, x FROM c", 1}, {"{a} UNION {b} UNION {d}", 2}, {"{d} UNION {a} UNION {b}", 1}, {"{d} UNION ({a} UNION {b})", 2},
           {"{a} UNION {b} UNION {d} UNION {c} UNION {d}", 2}})
    Check(session, {{Fill(sql, {{"a", "SELECT x FROM a"}, {"b", "SELECT x FROM b"}, {"c", "SELECT x FROM c"}, {"d", "SELECT x FROM d"}}), {{"-> distinct", times}}}});
  // The large side is read again only for NULL.
  for (const std::string operation : {"INTERSECT", "EXCEPT"})
    for (const std::string table : {"some", "some_and_null"}) {
      uint64_t rows = 0;
      const auto profile = *session.Sql("SELECT x FROM " + table + " " + operation + " SELECT x FROM all_rows").Collect({.profile = true}).profile();
      for (const auto& op : profile.operators) if (op.name == "TableScan") rows += op.rows_out;
      if (table == "some" ? rows < 300'000 : rows >= 400'000) continue;
      ++wrong, std::cerr << table << ' ' << operation << " reads " << rows << " rows\n";
    }
}

// The number of steps grows with a statement, and not faster.
void WorkThatGrows(const std::shared_ptr<Runtime>& runtime) {
  Session session(runtime, 128 << 20);
  Run(session, {"CREATE TABLE t AS SELECT * FROM (VALUES (1, 1, 10), (2, 1, 20), (3, 2, 30), (4, 2, NULL), (5, 3, 50), (6, NULL, 60), (7, 1, 10)) AS v(id, k, v)", "CREATE TABLE none AS SELECT * FROM t WHERE false",
                "CREATE TABLE x AS SELECT * FROM (VALUES (1, 12), (2, 45), (3, 1)) AS v(k, m)", "CREATE TABLE u AS SELECT * FROM (VALUES (1, 15), (2, 200), (2, 40), (5, 500), (NULL, 7), (2, NULL)) AS v(k, w)",
                "CREATE TABLE pairs AS SELECT * FROM (VALUES (1, 2), (3, 4)) AS v(x, y)"});
  const auto steps = [&](const std::string& sql, const std::string& name = "") {
    const auto table = session.Sql(sql).Collect({.profile = true});
    CHECK(table.num_rows() > 0);
    return std::ranges::count_if(table.profile()->operators, [&](const auto& op) { return name.empty() || op.name == name; });
  };
  // A LIMIT without ORDER BY and a UNION ALL stop the engine from sharing repeated inputs. Each subquery reads the rows before it
  // twice, so without care the work would double with every one.
  struct Form { std::string before, part, between; };
  for (const auto& [before, part, between] : {
           Form{"SELECT id * 0 + ", "(SELECT count(*) FROM u WHERE u.k < t.k + {i})", " + "}, {"SELECT id * 0 + ", "coalesce((SELECT m FROM x WHERE x.k <= t.k - 2 + {i} * 0), 0)", " + "},
           {"SELECT id FROM t WHERE ", "(SELECT count(*) FROM u WHERE u.k <> t.k + {i}) >= 0", " AND "}, {"SELECT id FROM t WHERE ", "id NOT IN (SELECT u.k FROM u WHERE u.k <> t.k + {i} AND u.k > 100)", " AND "},
           {"SELECT id FROM t WHERE ", "v <> ALL (SELECT u.w FROM u WHERE u.k <> t.k + {i} AND u.w > 100)", " AND "},
           {"SELECT id FROM t WHERE ", "(SELECT count(*) FROM u WHERE u.k <> t.k + {i}) / 1 >= 0", " AND "}, {"SELECT id FROM t, ", "LATERAL (SELECT max(w) FROM u WHERE u.k < t.k + {i}) l{i}", ", "}})
    for (const std::string tail : {" LIMIT 100", " UNION ALL SELECT id FROM none"}) {
      const auto sql = [&](int count) {
        return before + Join(Times(count, [&](int i) { return Fill(part, {{"i", std::to_string(i)}}); }), between) + (before.ends_with("+ ") ? " AS id FROM t" : "") + tail;
      };
      const auto two = steps(sql(2)), four = steps(sql(4)), six = steps(sql(6));
      if (six - four == four - two) continue;
      ++wrong, std::cerr << sql(2) << "\n  has " << two << " steps, then " << four << " and " << six << '\n';
    }
  // If the work doubled with each level, these would not end.
  const auto chain = [](const std::string& first, const std::string& level, int levels) {
    auto sql = "WITH c0 AS (" + first + ")";
    for (int i = 1; i <= levels; ++i) sql += ", c" + std::to_string(i) + " AS (" + Fill(level, {{"c", "c" + std::to_string(i - 1)}}) + ")";
    return sql + " SELECT {last} FROM c" + std::to_string(levels);
  };
  const auto one = chain("SELECT 1::BIGINT AS a, 2::BIGINT AS b", "SELECT a, a + 1 AS b FROM {c} UNION ALL SELECT 1::BIGINT, 2::BIGINT", 60);
  Check(session, {
      {.sql = Fill(one, {{"last", "a"}}) + " LIMIT 1", .rows = Strings{"1"}}, {.sql = Fill(one, {{"last", "sum(b)::BIGINT AS b"}}), .rows = Strings{"122"}},
      {.sql = Fill(one, {{"last", "count(*) AS n"}}), .rows = Strings{"61"}}, {.sql = Fill(one, {{"last", "sum(a)::BIGINT AS a, sum(b)::BIGINT AS b"}}), .rows = Strings{"61 | 122"}},
      {.sql = Fill(chain("SELECT k, 0::BIGINT AS v FROM two", "SELECT l.k, l.v + 1 AS v FROM {c} l JOIN two USING (k) UNION ALL SELECT k, 0::BIGINT FROM two", 40),
                   {{"last", "count(*) AS n, sum(v)::BIGINT AS v"}, {"c0 AS", "c0 AS"}}).replace(0, 5, "WITH two AS (SELECT * FROM (VALUES (1::BIGINT), (2)) v(k)), "),
       .rows = Strings{"82 | 1640"}}});
  // How often a part is evaluated that a query reads several times.
  const std::string part = "WITH c AS (SELECT a.x, b.y FROM pairs a JOIN pairs b USING (x)) ", first = "SELECT t.x, t.y FROM pairs t JOIN pairs u USING (x, y)";
  // Each branch needs all rows, but none has to hold them.
  CHECK(steps(part + Join(Times(4, [](int i) { return Fill("SELECT {i} AS n, sum(y) AS y FROM c WHERE x > {i}", {{"i", std::to_string(i)}}); }), " UNION ALL ") + " ORDER BY n", "HashJoin") == 4);
  // Side by side under a LIMIT: three times the part, and the two joins of them.
  CHECK(steps(part + "SELECT a.x FROM c a JOIN c b USING (x) JOIN c d USING (x) LIMIT 1", "HashJoin") == 5);
  // Seven parts inside each other. The right side of each join reads all rows, but may need little memory for that.
  CHECK(steps(Fill(chain(first, "SELECT x, y FROM {c} WHERE y <= (SELECT max(y) FROM {c})", 7), {{"last", "*"}}) + " LIMIT 1", "HashJoin") == 255);
  // Twelve would take 8191 joins, so some hold their rows.
  CHECK(steps(Fill(chain(first, "SELECT x, y FROM {c} WHERE y <= (SELECT max(y) FROM {c})", 12), {{"last", "*"}}) + " LIMIT 1", "HashJoin") < 500);
  // The first rows are enough here, so nothing is evaluated for the others.
  CHECK(steps(Fill(chain(first, "SELECT * FROM {c} UNION ALL SELECT * FROM {c}", 6), {{"last", "*"}}) + " LIMIT 1", "HashJoin") == 64);
  // Rows of constants are one table. A branch for each made a statement take time that grew with the square of their number.
  for (const std::string row : {"({k}, 'x{k}', -{k}.5)", "([{k}, NULL], {'a': {k}, 'b': ['{k}']}, [[{k}.5], []])"}) {
    const auto rows = [&](int count) { return "SELECT * FROM (VALUES " + Join(Times(count, [&](int k) { return Fill(row, {{"k", std::to_string(k)}}); }), ", ") + ") v(a, b, c)"; };
    Check(session, {{.sql = rows(500), .same_as = rows(2)}});
  }
  // Conditions come into a query in one step. With one for each, which keeps all conditions before it too, planning took memory
  // with the square of their number.
  for (const std::string from : {"t WHERE ", "t JOIN x ON t.k = x.k WHERE ", "t LEFT JOIN x ON t.k = x.k AND ", "t, LATERAL (SELECT w FROM u WHERE u.k < t.k) l WHERE "}) {
    const auto steps_of = [&](int count) {
      const auto query = session.Sql("SELECT * FROM " + from + Join(Times(count, [](int i) { return "t.id <> " + std::to_string(i + 9); }), " AND "));
      const auto all = [](const auto& self, const detail::QueryData* data) -> int { return data ? 1 + self(self, data->left.get()) + self(self, data->right.get()) : 0; };
      return all(all, &detail::QueryAccess::Data(query));
    };
    CHECK(steps_of(2) > 1 && steps_of(24) == steps_of(2));
  }
}

// A subquery in FROM is planned a fixed number of times, whatever is around it. The answers of a few levels are in
// tests/sql_templates/correlated.py.
void SubqueriesInSubqueries(const std::shared_ptr<Runtime>& runtime) {
  Session session(runtime, 128 << 20);
  session.Execute("CREATE TABLE x AS SELECT * FROM (VALUES (1::BIGINT, 3::BIGINT), (2, 1), (3, 2), (NULL, 2)) AS v(k, w)");
  // Of the level inside, the level around it is {o}.
  const auto nest = [](std::string sql, const std::string& level, int levels) {
    sql = Fill(sql, {{"o", std::to_string(levels)}});
    for (int i = levels; i > 0; --i) sql = Fill(level, {{"sql", sql}, {"i", std::to_string(i)}, {"o", std::to_string(i - 1)}});
    return sql;
  };
  // To plan a level twice for each one around it would take 2^24 steps here.
  const std::string exists = "SELECT k FROM x x0 WHERE EXISTS ({sql})", in = "SELECT k FROM x x0 WHERE k IN ({sql})", all = "SELECT k FROM x";
  struct Form { std::string sql, level, statement; };
  for (const auto& [sql, level, statement] : {
           Form{all, "SELECT k FROM (SELECT k FROM x WHERE EXISTS ({sql})) q", exists}, {all, "SELECT k FROM (SELECT k FROM x WHERE k > 2 OR EXISTS ({sql})) q", exists},
           {all, "SELECT k FROM (SELECT x.k FROM x JOIN x b ON x.k = b.k AND EXISTS ({sql})) q", exists},
           {all, "SELECT l.k FROM x x{i}, LATERAL (SELECT k FROM x y WHERE y.k = x{i}.k AND EXISTS ({sql})) l", exists},
           {"SELECT y.k FROM x y WHERE y.k = x{o}.k", "SELECT q.k FROM (SELECT x{i}.k FROM x x{i} WHERE EXISTS ({sql})) q WHERE q.k = x{o}.k AND q.k > 1", exists},
           {"SELECT y.k FROM x y WHERE y.k < x{o}.k", "SELECT q.k FROM (SELECT x{i}.k FROM x x{i} WHERE EXISTS ({sql})) q WHERE q.k <= x{o}.k", exists},
           {"SELECT y.k FROM x y WHERE y.k > x{o}.k", "SELECT q.k FROM (SELECT x{i}.k FROM x x{i} WHERE NOT EXISTS ({sql})) q WHERE q.k = x{o}.k", exists},
           {all + " WHERE k > 1", "SELECT k FROM (SELECT k FROM x WHERE k IN ({sql})) q", in},
           {"SELECT y.k FROM x y WHERE y.w = x{o}.w", "SELECT q.k FROM (SELECT * FROM x x{i} WHERE x{i}.k IN ({sql})) q WHERE q.w = x{o}.w AND q.k > 1", in},
           {all + " WHERE k < 3", "SELECT k FROM (SELECT k FROM x WHERE k >= ALL ({sql})) q", "SELECT k FROM x WHERE k >= ALL ({sql})"},
           {all + " WHERE k > 1", "SELECT k FROM (SELECT k FROM x WHERE k < ANY ({sql}) OR k = 3) q", "SELECT k FROM x WHERE k = ANY ({sql})"},
           {"SELECT max(k) FROM x", "SELECT max(q.k) FROM (SELECT k FROM x WHERE k <= ({sql})) q", "SELECT k FROM x WHERE k = ({sql})"},
           {"SELECT min(w) FROM x", "SELECT max(q.z) FROM (SELECT ({sql}) + 0 * k AS z FROM x) q", "SELECT k, ({sql}) AS z FROM x"}})
    (void)session.Sql(Fill(statement, {{"sql", nest(sql, level, 24)}}));
  // Each level uses the subquery inside it twice, so 15 levels ask for more than 2^15 of them.
  const std::string alias = "SELECT EXISTS ({sql}) AS a FROM x WHERE a", correlated = "SELECT EXISTS ({sql}) AS a FROM x x{i} WHERE x{i}.k = x{o}.k AND a AND a";
  const std::string too_many = "more than 20000 SELECTs to plan";
  const auto error = [&](const std::string& sql) -> std::string {
    try { (void)session.Sql(sql); }
    catch (const EngineError& failed) { CHECK(failed.code() == ErrorCode::Invalid); return failed.what(); }
    return "no error";
  };
  std::vector<std::function<void()>> parts;
  for (const std::string level : {alias, correlated, std::string("SELECT row_number() OVER w + rank() OVER w FROM x WINDOW w AS (PARTITION BY EXISTS ({sql}))"),
                                  std::string("SELECT EXISTS ({sql}) AS a FROM x x{i} WHERE x{i}.k = x{o}.k AND (a OR a)"),
                                  std::string("SELECT x{i}.k FROM x x{i} WHERE x{i}.k = x{o}.k AND x{i}.k IN ({sql}) AND x{i}.k IN ({sql})")})
    parts.push_back([&, level] {
      const auto nested = [&](int levels) { return Fill("SELECT k FROM x x0 WHERE k > 0 AND EXISTS ({sql})", {{"sql", nest("SELECT x{o}.k FROM x x{o}", level, levels - 1)}}); };
      CHECK(session.Sql(nested(6)).Collect().num_rows() == 3);
      const auto message = error(nested(16));
      CHECK(Count(message, too_many) && Count(message, "temporary table"));
    });
  // These repeat their subqueries too often. For a small stack they can also nest too deeply, which depends on the compiler.
  for (const auto& sql : {nest("SELECT 1 FROM x", alias, 40), Fill(exists, {{"sql", nest("SELECT 1 FROM x", correlated, 40)}})}) {
    parts.push_back([&, sql] { CHECK(Count(error(sql), too_many)); });
    parts.push_back([&, sql] {
      OnSmallStack([&] { const auto message = error(sql); CHECK(Count(message, too_many) || Count(message, "SQL nesting depth exceeds limit")); });
    });
  }
  // Each of them takes the time of 20000 SELECTs. With a sanitizer that is long, so there one with much stack and one with little do.
  if (detail::kFrameScale > 1) parts = {parts.front(), parts.back()};
  std::vector<std::thread> threads;
  for (const auto& part : parts) threads.emplace_back([&part] { OnSmallStack(part, 64 * kSmallStack); });
  for (auto& thread : threads) thread.join();
  for (const std::string view : {"SELECT k FROM x WHERE EXISTS (SELECT 1 FROM v{next} WHERE v{next}.k = x.k)", "SELECT x.k FROM x, LATERAL (SELECT k FROM v{next} WHERE v{next}.k = x.k) l",
                                 "SELECT k FROM x WHERE k IN (SELECT k FROM v{next})"}) {
    session.Execute("CREATE OR REPLACE VIEW v24 AS SELECT k FROM x WHERE k > 1");
    for (int i = 23; i > 0; --i) session.Execute("CREATE OR REPLACE VIEW v" + std::to_string(i) + " AS " + Fill(view, {{"next", std::to_string(i + 1)}}));
    Check(session, {{.sql = "SELECT * FROM v1 ORDER BY k", .rows = Strings{"2", "3"}}});
  }
}

// count(DISTINCT) takes one step, or a step of its own for the distinct values where that is faster.
void DistinctCounts(const std::shared_ptr<Runtime>& runtime, const std::string& folder) {
  Session session(runtime, 128 << 20);
  EnableParquetSql(session);
  Run(session, {"CREATE TABLE t AS SELECT k::INTEGER AS k, x, s FROM (VALUES (1, -9223372036854775807 - 1, 'a'), (1, -1, 'a'), (1, -1, 'b'), (2, NULL, 'b'), (2, NULL, NULL), (NULL, 9223372036854775807, NULL), (NULL, NULL, NULL)) AS v(k, x, s)",
                "COPY (SELECT * FROM (VALUES (1), (2), (3), (2), (1)) AS v(x)) TO '" + folder + "/dense.parquet' (FORMAT PARQUET)",
                "COPY (SELECT i % 2 AS few, i // 10 AS many, i * 1000 AS x FROM range(1000) AS r(i)) TO '" + folder + "/keys.parquet' (FORMAT PARQUET)"});
  WriteParquet(session.Sql("SELECT x::SMALLINT AS x FROM (VALUES (0), (0), (NULL), (6), (6), (NULL)) AS v(x)"), folder + "/filtered.parquet", {.row_group_rows = 3, .page_rows = 3});
  const std::string distinct = " -> distinct [";
  Check(session, {
      {.sql = "SELECT count(DISTINCT x) AS n FROM t WHERE true", .shown = {{distinct, 0}, {" -> reduce [", 1}}, .rows = Strings{"3"}},
      {.sql = "SELECT count(DISTINCT x) AS n FROM t WHERE k = 2", .shown = {{distinct, 0}, {" -> reduce [", 1}}, .rows = Strings{"0"}},
      {.sql = "SELECT k, count(DISTINCT x) AS n FROM t GROUP BY k HAVING count(DISTINCT x) < 2 ORDER BY n DESC", .shown = {{distinct, 1}, {" -> group [", 1}}, .rows = Strings{"NULL | 1", "2 | 0"}},
      {.sql = "SELECT * FROM (SELECT x, count(DISTINCT x) AS n, count(DISTINCT x) + 1 AS next_n FROM t GROUP BY x) AS grouped ORDER BY x NULLS LAST", .shown = {{distinct, 1}},
       .rows = Strings{"-9223372036854775808 | 1 | 2", "-1 | 1 | 2", "9223372036854775807 | 1 | 2", "NULL | 0 | 1"}},
      {.sql = "SELECT count(DISTINCT k) AS keys, count(DISTINCT x) AS vals FROM t", .shown = {{distinct, 0}}, .rows = Strings{"2 | 3"}},
      // A file says that there are few keys, or only that there could be many.
      {.sql = "SELECT few, count(DISTINCT x) AS n FROM read_parquet('" + folder + "/keys.parquet') GROUP BY few ORDER BY few", .shown = {{distinct, 0}, {" -> group [", 1}}, .rows = Strings{"0 | 500", "1 | 500"}},
      {.sql = "SELECT many, count(DISTINCT x) AS n FROM read_parquet('" + folder + "/keys.parquet') GROUP BY many ORDER BY many LIMIT 2", .shown = {{distinct, 1}, {" -> group [", 1}}, .rows = Strings{"0 | 10", "1 | 10"}},
      // The numbers of the file lie close together, so a bit for each is enough.
      {.sql = "SELECT count(DISTINCT x) AS n FROM read_parquet('" + folder + "/dense.parquet')", .shown = {{distinct, 1}}, .rows = Strings{"3"}},
      {.sql = "SELECT count(DISTINCT s) AS n FROM t", .shown = {{distinct, 0}, {" -> reduce [", 1}}, .rows = Strings{"2"}},
      {.sql = "SELECT count(DISTINCT x % 7) AS n FROM t", .shown = {{distinct, 0}, {" -> reduce [", 1}}, .rows = Strings{"2"}},
      {.sql = "SELECT s, count(DISTINCT x) AS n FROM t GROUP BY s ORDER BY s NULLS LAST", .shown = {{distinct, 1}}, .rows = Strings{"'a' | 2", "'b' | 1", "NULL | 1"}}});
  // The scan of a file tests a condition itself, and leaves out what its statistics rule out.
  for (const std::string condition : {"x <> 0", "0 <> x", "x IN (-1, 6)", "x BETWEEN 1 AND 6"}) {
    const auto sql = "SELECT x FROM read_parquet('" + folder + "/filtered.parquet') WHERE " + condition;
    Check(session, {{.sql = sql, .shown = {{"scan -> filter -> select [x]", 1}}, .rows = Strings{"6", "6"}}});
    const auto profile = *session.Sql(sql).Collect({.profile = true}).profile();
    const auto scan = std::ranges::find(profile.operators, "ParquetScan", &OperatorProfile::name);
    CHECK(scan != profile.operators.end() && scan->row_groups_total == 2 && scan->row_groups_pruned == 1);
  }
}
}  // namespace

int main() {
  const auto dir = MakeTestDirectory("quixote-join-plans");
  struct Cleanup { std::filesystem::path path; ~Cleanup() { std::filesystem::remove_all(path); } } cleanup{dir};
  auto runtime = MakeTestRuntime({2, 1, 256 << 20});
  RUN(ConditionsAboveOuterJoins(runtime));
  RUN(RowsWithoutAMatch(runtime));
  RUN(OrderOfJoins(runtime));
  RUN(AnOrFiltersBothTables(runtime));
  RUN(ManyConditionsThatComputeTexts(runtime));
  RUN(LookupsInASmallTableComeFirst(runtime));
  RUN(KeysOfUnions(runtime, dir.generic_string()));
  RUN(SubqueriesReadOnce(runtime));
  RUN(KeysThatSubqueriesNeed(runtime));
  RUN(JoinsWithoutExtraSteps(runtime));
  RUN(JoinsWhereNullsMatch(runtime));
  RUN(SetOperations(runtime));
  RUN(WorkThatGrows(runtime));
  // Some threads have 1 MiB of stack, which is not enough for all of these.
  OnSmallStack([&] { RUN(SubqueriesInSubqueries(runtime)); }, 64 * kSmallStack);
  RUN(DistinctCounts(runtime, dir.generic_string()));
  CHECK(wrong == 0);
}
