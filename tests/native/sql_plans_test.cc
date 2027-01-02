// SPDX-License-Identifier: MIT
// What the planner makes of a statement, seen in EXPLAIN and in the number of rows that each join keeps in memory. The
// answers are in tests/sql, where most of these statements are again: subqueries/reused_groups, subqueries/settled_conditions,
// aggregates/ranked_groups and joins/selective_groups.
#include <algorithm>
#include <filesystem>
#include <map>
#include <memory>
#include <string>
#include <vector>

#include "filter_pushdown.h"
#include "plans.h"
#include "quixote/parquet.h"
#include "run_test.h"
#include "test_platform.h"

using namespace quixote;
using namespace plans;

namespace {
// A grouped subquery below IN has computed the sums that the outer query wants.
void SumsOfASubqueryAreReused(const std::shared_ptr<Runtime>& runtime) {
  Session session(runtime, 128 << 20);
  Run(session, {
      "CREATE TABLE shops (id BIGINT, label VARCHAR)", "INSERT INTO shops VALUES (1, 'a'), (2, 'a'), (3, 'b'), (4, 'c')",
      "CREATE TABLE sales (shop BIGINT, units SMALLINT, cost BIGINT)",
      "INSERT INTO sales VALUES (1, 5, 1), (1, 5, 2), (1, NULL, 3), (2, 7, 4), (2, 8, 5), (3, NULL, 6), (5, 25, 7), (NULL, 40, 8)",
      "CREATE TABLE regions (code VARCHAR, area BIGINT)", "INSERT INTO regions VALUES ('a', 1), ('c', 9)",
      "CREATE TABLE areas (number BIGINT, place VARCHAR)", "INSERT INTO areas VALUES (1, 'east'), (2, 'west')",
      "CREATE TABLE places AS SELECT chr(97 + range::INTEGER) AS code, range::VARCHAR AS place FROM range(0, 8)",
      "ALTER TABLE shops ADD PRIMARY KEY (id) NOT ENFORCED", "ALTER TABLE regions ADD PRIMARY KEY (code) NOT ENFORCED",
      "ALTER TABLE areas ADD PRIMARY KEY (number) NOT ENFORCED", "ALTER TABLE places ADD PRIMARY KEY (code) NOT ENFORCED"});
  const std::string shops = " FROM shops JOIN sales ON id = shop WHERE ", large = "id IN (SELECT shop FROM sales GROUP BY shop HAVING sum(units) >= 10",
                    beside = large + " OR count(*) = 1) GROUP BY id, label";
  const std::map<std::string, int> once = {{"group [", 1}}, twice = {{"group [", 2}};
  Check(session, {
      {"SELECT id, label, sum(units) AS total, count(*) AS n, count(units) AS present" + shops + "id IN (SELECT k FROM sales AS history(k, x, y) GROUP BY k"
       " HAVING (sum(x) >= 10 OR count(x) = 0) AND count(*) > 0) GROUP BY id, label ORDER BY id", once, {}, {}, 2},
      {"SELECT id, min(cost), max(cost)" + shops + "id <> 3 AND id IN (SELECT shop FROM sales GROUP BY shop HAVING max(cost) >= 3 AND min(cost) > 0) GROUP BY id", once},
      // The shops can be joined to other tables first.
      {"SELECT id, label, area, sum(units), count(*) FROM shops JOIN regions ON label = code JOIN sales ON id = shop WHERE " + beside + ", area", once, {}, {}, 3},
      {"SELECT id, label, place, sum(units), count(*) FROM shops JOIN regions ON label = code JOIN areas ON area = number JOIN sales ON id = shop WHERE " +
       beside + ", place", once, {}, {}, 4},
      // There are more places than shops, so the shops are joined to the sales first.
      {"SELECT shop, place, sum(units) FROM sales JOIN shops ON shop = id JOIN places ON label = code WHERE " + large + ") GROUP BY shop, place", once},
      // The subquery has no such aggregates.
      {"SELECT id, sum(DISTINCT units)" + shops + large + ") GROUP BY id", twice}, {"SELECT id, sum(units) FILTER (WHERE cost > 1)" + shops + large + ") GROUP BY id", twice},
      {"SELECT id, count(*)" + shops + large + ") GROUP BY id", twice}, {"SELECT id, avg(units)" + shops + large + ") GROUP BY id", twice}});
}

// Operators of bits and functions of numbers are like + in a plan. A key that another one determines is computed after the grouping, and
// NULL for an outer row without a match never equals anything, so an inner join is enough.
void OperatorsOfBitsAreLikeOthers(const std::shared_ptr<Runtime>& runtime) {
  Session session(runtime, 128 << 20);
  Run(session, {"CREATE TABLE t (i BIGINT, j BIGINT)", "INSERT INTO t VALUES (1, 1), (6, 1), (3, 2), (NULL, 3)"});
  std::vector<Plan> plans{{"SELECT j, j & 1, count(*) FROM t GROUP BY j, j & 1", {{"group [", 1}, {"__gk", 0}}}};
  for (const std::string item : {"max(v.i) + 1", "max(v.i) & 7", "max(v.i) ^ 2", "sin(max(v.i))", "gcd(max(v.i), 6)"})
    plans.push_back({"SELECT j FROM t WHERE i = (SELECT " + item + " FROM t v WHERE v.j = t.j)", {{"inner join", 1}, {"left join", 0}}});
  Check(session, plans);
}

// A condition that a semi join has settled leaves no filter behind the join, which would copy every row that stays.
void SettledConditionsLeaveNoFilter(const std::shared_ptr<Runtime>& runtime) {
  Session session(runtime, 128 << 20);
  Run(session, {
      "CREATE TABLE t (k VARCHAR, n BIGINT, x VARCHAR)", "INSERT INTO t VALUES ('a', 1, 'w'), ('b', 2, 'x'), (NULL, 3, 'y'), ('c', NULL, 'z')",
      "CREATE TABLE same (k VARCHAR, n BIGINT)", "INSERT INTO same VALUES ('a', 1), ('b', 2), ('c', 3)",
      "CREATE TABLE some_rows (k VARCHAR, n BIGINT)", "INSERT INTO some_rows VALUES ('a', 2), (NULL, NULL)"});
  for (const std::string where : {
           "k IN (SELECT k FROM same)", "k = ANY (SELECT k FROM same)", "(k, n) IN (SELECT k, n FROM same)", "EXISTS (SELECT 1 FROM same WHERE same.k = t.k)",
           "EXISTS (SELECT 1 FROM same WHERE same.k = t.k AND same.n <= t.n)", "NOT EXISTS (SELECT 1 FROM some_rows WHERE some_rows.k = t.k)",
           "NOT (NOT EXISTS (SELECT 1 FROM same WHERE same.k = t.k))", "k IN (SELECT k FROM same) AND EXISTS (SELECT 1 FROM some_rows WHERE some_rows.n = t.n)"})
    Check(session, {{"SELECT * FROM t WHERE " + where, {{"filter", 0}}}});
  Check(session, {{"SELECT t.x FROM t JOIN same s ON t.k = s.k AND t.k IN (SELECT k FROM same) ORDER BY 1", {{"filter", 0}}},
                  {"SELECT k, count(*) AS c FROM t GROUP BY k HAVING k IN (SELECT k FROM same) ORDER BY k", {{"filter", 0}}}});
  // A NULL in the subquery, and conditions beside it, are left to a filter.
  for (const std::string where : {"k NOT IN (SELECT k FROM some_rows)", "NOT (k IN (SELECT k FROM some_rows))", "k NOT IN (SELECT k FROM same)",
                                  "n NOT IN (SELECT n FROM same)", "k IN (SELECT k FROM same) AND length(x) + n > 2"})
    Check(session, {{"SELECT * FROM t WHERE " + where, {{"filter", 1}}}});
}

// The columns of a wide table are looked up for the best groups alone.
void OnlyTheBestGroupsAreLookedUp(const std::shared_ptr<Runtime>& runtime) {
  Session session(runtime, 128 << 20);
  Run(session, {
      "CREATE TABLE shops AS SELECT range AS id, range::VARCHAR AS label, (range % 2)::VARCHAR AS city, '1' AS code FROM range(0, 512)",
      "CREATE TABLE sales AS SELECT range % 512 AS shop, range % 512 AS amount FROM range(0, 1024)",
      "CREATE TABLE bins AS SELECT range // 2 AS section, range % 2 AS slot, range::VARCHAR AS item, 'red' AS color, NULL::VARCHAR AS note FROM range(0, 256)",
      "CREATE TABLE stock AS SELECT range % 256 // 2 AS s, range % 2 AS k, range % 256 AS qty FROM range(0, 512)",
      "CREATE TABLE staff AS SELECT range AS id, range // 4 AS manager, range % 2 AS shift, range::VARCHAR AS name, 'HQ' AS office FROM range(0, 512)",
      "ALTER TABLE shops ADD PRIMARY KEY (id) NOT ENFORCED", "ALTER TABLE bins ADD PRIMARY KEY (section, slot) NOT ENFORCED",
      "ALTER TABLE staff ADD PRIMARY KEY (id) NOT ENFORCED"});
  Check(session, {
      {"SELECT label AS name, sum(amount) AS total, city FROM sales JOIN shops ON shop = id GROUP BY id, label, city ORDER BY 2 DESC, id LIMIT 2 OFFSET 1", {}, {{2, 512}}},
      {"SELECT id, label AS name, city, code, count(*) AS n FROM shops JOIN sales ON id = shop GROUP BY id, label, city, code ORDER BY name, id LIMIT 3", {}, {{3, 512}}},
      // One narrow column is read at once.
      {"SELECT label, sum(amount) AS total FROM sales JOIN shops ON shop = id GROUP BY id, label ORDER BY total DESC LIMIT 1", {}, {{512}}},
      {"SELECT item, color, note FROM stock JOIN bins ON slot = k AND section = s GROUP BY slot, section, item, color, note ORDER BY sum(qty) DESC LIMIT 2", {}, {{2, 256}}},
      {"SELECT boss.name, boss.office, worker.shift, count(*) AS n FROM staff worker JOIN staff boss ON worker.manager = boss.id"
       " GROUP BY boss.id, boss.name, boss.office, worker.shift ORDER BY n DESC, boss.id DESC, worker.shift LIMIT 3", {}, {{3, 256}}}});
}

// A condition on the columns of a LATERAL subquery is tested on the rows of its table, before they are paired with others.
void ConditionsMoveIntoLateral(const std::shared_ptr<Runtime>& runtime) {
  Session session(runtime, 128 << 20);
  Run(session, {"CREATE TABLE t (a INTEGER, b INTEGER)", "INSERT INTO t VALUES (1, 1), (2, 2)", "CREATE TABLE u (a INTEGER, b INTEGER)", "INSERT INTO u VALUES (1, 1), (2, 2), (3, 2)"});
  const std::string plain = "SELECT u.a, u.b FROM u WHERE u.a < t.a", scan = "table -> filter";
  for (const std::string& query : std::vector<std::string>{plain, "SELECT DISTINCT u.a, u.b FROM u WHERE u.a < t.a", "SELECT u.b, count(*) FROM u WHERE u.a < t.a GROUP BY 1"})
    Check(session, {{"SELECT * FROM t, LATERAL (" + query + ") l WHERE l.b = 2", {{scan, 1}}}, {"SELECT * FROM t LEFT JOIN LATERAL (" + query + ") l ON l.b = 2", {{scan, 1}}}});
  Check(session, {{"SELECT * FROM t, LATERAL (" + plain + " UNION ALL " + plain + ") l WHERE l.b = 2", {{scan, 2}}},
                  {"SELECT * FROM t LEFT JOIN LATERAL (" + plain + ") l ON true WHERE l.b = 2 OR l.b IS NULL", {{scan, 0}}},
                  {"SELECT * FROM t, LATERAL (" + plain + " ORDER BY u.a LIMIT 1) l WHERE l.b = 2", {{scan, 0}}},
                  // With one more column of t, the subquery would be planned for more values.
                  {"SELECT * FROM t, LATERAL (" + plain + ") l WHERE l.b = t.b", {{scan, 0}}}});
  // So is one on a constant or on a column of t that the subquery passes on. Nothing is left to test on the pairs.
  const std::string pairs = ") -> filter";
  const auto item = [](const std::string& s) { return "SELECT u.a, " + s + " AS s FROM u WHERE u.a < t.a"; };
  for (const std::string s : {"3", "NULL::INTEGER", "NULL", "t.b"})
    Check(session, {{"SELECT * FROM t, LATERAL (" + item(s) + ") l WHERE l.s = 2", {{pairs, 0}}},
                    {"SELECT * FROM t, LATERAL (" + item("u.b") + " UNION ALL " + item(s == "3" ? "3::INTEGER" : s) + ") l WHERE l.s = 2", {{pairs, 0}}}});
  Check(session, {{"SELECT * FROM t, LATERAL (" + item("u.b + 1.5::DOUBLE") + ") l WHERE l.s = 3", {{pairs, 1}}},
                  {"SELECT * FROM t, LATERAL (" + item("3") + ") l WHERE 6 // l.s = 3", {{pairs, 1}}},
                  {"SELECT * FROM t, LATERAL (" + item("3") + " LIMIT 1) l WHERE l.s = 2", {{scan, 0}}},
                  {"SELECT * FROM t LEFT JOIN LATERAL (" + item("3") + ") l ON true WHERE l.s = 2 OR l.s IS NULL", {{pairs, 1}}},
                  {"SELECT * FROM t, LATERAL (SELECT 3 AS s, count(*) FROM u WHERE u.a < t.a GROUP BY ALL) l WHERE l.s = 2", {{pairs, 1}}},
                  // And if no row can come out, neither of the tables is read.
                  {"SELECT * FROM t JOIN u ON t.a = u.a WHERE false", {{scan, 2}}}});
}

// A LATERAL subquery that reads nothing of the tables to its left is joined as if the word was not there.
void LateralThatReadsNothingOutside(const std::shared_ptr<Runtime>& runtime) {
  Session session(runtime, 128 << 20);
  Run(session, {"CREATE TABLE t (a INTEGER, b INTEGER)", "INSERT INTO t VALUES (1, 1), (2, 2)", "CREATE TABLE u (a INTEGER, b INTEGER)", "INSERT INTO u VALUES (1, 1), (2, 2), (3, 2)",
                "CREATE TABLE w (c INTEGER, d INTEGER)", "INSERT INTO w VALUES (1, 5), (3, 6)"});
  const auto without = [](std::string sql) {
    for (size_t at; (at = sql.find("LATERAL ")) != sql.npos;) sql.erase(at, 8);
    return sql;
  };
  const std::string u = "LATERAL (SELECT u.a, u.b FROM u) ";
  for (const std::string& rest : {
           "t, " + u + "l WHERE l.b = 2", "t CROSS JOIN " + u + "l WHERE l.b = 2 AND t.a > 1", "t JOIN " + u + "l ON l.a > 1 WHERE l.b = 2", "t, " + u + "l WHERE l.b = t.b",
           "t, " + u + "l WHERE l.b = t.b AND l.a < t.a", "t LEFT JOIN " + u + "l ON true WHERE l.b = 2", "t LEFT JOIN " + u + "l ON l.a = t.a WHERE l.b = 2 AND t.b = 2",
           "t LEFT JOIN " + u + "l ON l.a = t.a WHERE l.b IS NULL", std::string("t, LATERAL (SELECT u.a, u.b FROM u UNION ALL SELECT u.b, u.a FROM u) l WHERE l.b = 2"),
           std::string("t, LATERAL (SELECT u.a, 1 AS one FROM u) l WHERE l.one = 2"), std::string("t, LATERAL (SELECT u.b, count(*) AS n FROM u GROUP BY u.b) l WHERE l.n = 2"),
           std::string("t, LATERAL (SELECT u.a, u.b FROM u ORDER BY u.a LIMIT 2) l WHERE l.b = 2"), std::string("t, LATERAL (SELECT u.a FROM u ORDER BY u.a LIMIT 2) l WHERE l.a = t.a"),
           std::string("t, LATERAL (SELECT u.a, row_number() OVER (ORDER BY u.b) AS n FROM u) l WHERE l.a = t.a"),
           "t, " + u + "l JOIN w ON w.c = l.a WHERE l.a = t.a AND l.b = 2", "t CROSS JOIN " + u + "l LEFT JOIN w ON w.c = l.a WHERE l.b = 2"})
    Check(session, {{.sql = "SELECT * FROM " + rest, .same_as = "SELECT * FROM " + without(rest)}});
  // With more tables beside it, all of them are put in one order.
  for (const std::string& rest : {
           "t, " + u + "l, w WHERE l.a = w.c AND t.a = w.d", "t CROSS JOIN " + u + "l JOIN w ON w.c = l.a AND w.d = t.a", "t, " + u + "l, w WHERE l.a = w.c", "t, " + u + "l, w x, w WHERE l.a = x.c AND x.d = w.d AND t.a = w.c",
           "t, " + u + "l, w WHERE l.a = w.c AND t.a = w.d AND l.b = 2 AND 6 // w.c = 2"})
    Check(session, {{.sql = "SELECT * FROM " + rest, .same_as = "SELECT * FROM " + without(rest)}});
  // Not if a condition could then fail for a row that it does not see now.
  for (const std::string& sql : {"SELECT * FROM t, " + u + "l, w WHERE l.a = w.c AND t.a = w.d AND 6 // l.b = w.d", "SELECT * FROM t, " + u + "l, w WHERE l.a = w.c AND t.a = w.d AND 6 // l.b = 3",
                                 "SELECT * FROM t JOIN " + u + "l ON 6 // l.b > t.a, w WHERE l.a = w.c AND t.a = w.d"})
    Check(session, {{sql, {{"cross join", 1}}}});
  // Finding an order takes longer with each table, so more than eight stay as they are written.
  std::string chain = "SELECT * FROM t", where = " WHERE t.a = w.d AND l0.a = w.c";
  for (int i = 0; i < 9; ++i) chain += ", " + u + "l" + std::to_string(i), where += i ? " AND l" + std::to_string(i) + ".a = l0.a" : "";
  Check(session, {{chain + ", w" + where, {{"cross join", 8}}}});
  // Each condition is still tested on its table, and none on pairs.
  for (const std::string& rest : {"t, " + u + "l, w WHERE l.a = w.c AND l.b = 2", "t, w, " + u + "l WHERE l.a = w.c AND w.d = 5", "t CROSS JOIN " + u + "l JOIN w ON w.c = l.a WHERE l.b = 2",
                                  "t, " + u + "l, " + u + "m WHERE l.a = m.a AND m.b = 2", "t, " + u + "l, " + u + "m WHERE l.b = 2 AND m.b = t.b AND l.a = 1"})
    Check(session, {{"SELECT * FROM " + rest, {{"table -> filter", 1}, {") -> filter", 0}}}});
}

// Two staff and two accounts belong to the active site, and only they get into the joins. Each table is read once.
void ASiteRestrictsBothSidesOfAJoin(const std::shared_ptr<Runtime>& runtime) {
  Session session(runtime, 128 << 20);
  Run(session, {
      "CREATE TABLE sites AS SELECT * FROM (VALUES (1, 1), (2, 0)) AS v(site, active)", "CREATE TABLE staff AS SELECT * FROM (VALUES (1, 1), (2, 2), (3, 2), (5, 1)) AS v(code, office)",
      "CREATE TABLE accounts AS SELECT * FROM (VALUES (1, 1), (2, 2), (3, 1), (4, 2), (5, NULL)) AS v(num, dept)",
      "CREATE TABLE tickets AS SELECT * FROM (VALUES (3, 1), (1, 1), (3, 2), (1, 1), (5, 1), (1, 2), (2, 2), (6, 3), (7, 3), (4, 4)) AS v(ref, bill)",
      "ALTER TABLE sites ADD PRIMARY KEY (site) NOT ENFORCED", "ALTER TABLE staff ADD PRIMARY KEY (code) NOT ENFORCED", "ALTER TABLE accounts ADD PRIMARY KEY (num) NOT ENFORCED"});
  const std::string sql = "SELECT ref, code FROM tickets, staff, accounts, sites WHERE dept = office AND office = site AND ref = code AND num = bill AND active = ";
  Check(session, {{sql + "1", {}, {{1, 1, 2, 2}}, {}, 4}, {sql + "7", {}, {{0, 0, 0, 0}}, {}, 4}});
}

// A condition on a column also holds for what the join compares it with. A grouping on that side then gets fewer rows, in whatever order the tables
// are joined. A scan gets no such condition: it learns from the join which keys there are.
void ConditionsReachGroupings(const std::shared_ptr<Runtime>& runtime) {
  Session session(runtime, 128 << 20);
  Run(session, {"CREATE TABLE b AS SELECT range AS k, range % 10 AS x, range % 10 AS y, (range % 10)::DOUBLE AS f, 'n' || range % 10 AS s FROM range(1000)",
                "CREATE TABLE c AS SELECT range * 7 % 1000 AS k, range % 50 AS e FROM range(1000)",
                "CREATE TABLE e AS SELECT range AS e, range % 10 AS x, (range % 10)::INTEGER AS i, (range % 10)::DOUBLE AS f, 'n' || range % 10 AS s FROM range(50)"});
  const std::string groups = "(SELECT k, x, f, s, max(y) AS y FROM b GROUP BY k, x, f, s) AS g";
  const auto below = [&](const std::string& from, const std::string& where, int times) {
    Check(session, {{"SELECT count(*) AS n FROM " + from + " WHERE " + where, {{"] -> filter", times}}}});
  };
  const std::string three = "c JOIN e ON c.e = e.e JOIN " + groups + " ON c.k = g.k AND ";
  for (const std::string where : {"e.x < 3", "e.x = 3", "3 > e.x", "e.x IN (1, 2)", "e.x BETWEEN 1 AND 2", "e.x = 1 OR e.x > 7", "e.x % 2 = 1", "e.x IS NOT NULL AND e.x <> 4"}) below(three + "e.x = g.x", where, 1);
  below(three + "g.x = e.x", "e.x < 3", 1);
  below(three + "e.s = g.s", "e.s < 'n3'", 1);
  below("e JOIN " + groups + " ON e.x = g.x", "e.x < 3", 1);
  below("e, " + groups, "e.x < 3 AND e.x = g.x", 1);
  below("e JOIN (SELECT DISTINCT k, x FROM b) AS g ON e.x = g.x", "e.x < 3", 1);
  // By way of another table, and for two groupings.
  below("e JOIN c ON e.x = c.e JOIN " + groups + " ON c.e = g.x", "e.x < 3", 1);
  below("e JOIN " + groups + " ON e.x = g.x JOIN (SELECT DISTINCT x FROM b) AS h ON g.x = h.x", "e.x < 3", 2);
  // It is there already, or is none for this side alone.
  below(three + "e.x = g.x", "e.x < 3 AND g.x < 3", 1);
  for (const std::string where : {"e.x < e.i", "e.e < 3", "e.x < g.y", "c.k < e.x"}) below(three + "e.x = g.x", where, 0);
  // Equal numbers can differ, another type can have other values, and NULL is not equal to NULL elsewhere.
  below(three + "e.f = g.f", "e.f < 3", 0);
  below(three + "e.i = g.x", "e.i < 3", 0);
  below(three + "e.x IS NOT DISTINCT FROM g.x", "e.x < 3", 0);
  below(three + "e.x <= g.x", "e.x < 3", 0);
  // It can fail, or makes a text for each row.
  below(three + "e.x = g.x", "10 // e.x > 2", 0);
  below(three + "e.s = g.s", "upper(e.s) < 'N3'", 0);
  // Below the grouping, the condition leaves 300 of the 1,000 rows of b.
  const auto usual = detail::RowsWorthFiltering().exchange(1);
  const auto profile = *session.Sql("SELECT count(*) AS n FROM " + three + "e.x = g.x WHERE e.x < 3").Collect({.profile = true}).profile();
  detail::RowsWorthFiltering() = usual;
  const auto grouped = std::ranges::find(profile.operators, "GroupBy", &OperatorProfile::name);
  CHECK(grouped != profile.operators.end() && grouped->rows_in == 300);
  // The rows of a join without matches are there as well.
  below("e LEFT JOIN " + groups + " ON e.x = g.x", "e.x < 3", 0);
  below("e JOIN b ON e.x = b.x", "e.x < 3", 0);
}

// A join keeps the smaller table in memory, whichever comes first, also if its condition can fail: it is tested on the same pairs in either order.
void TheOrderOfTheTablesDoesNotMatter(const std::shared_ptr<Runtime>& runtime) {
  Session session(runtime, 128 << 20);
  Run(session, {"CREATE TABLE small AS SELECT * FROM (VALUES (1), (2), (30)) AS v(k)", "CREATE TABLE large AS SELECT (range % 50)::INTEGER AS k, (range % 50)::DECIMAL(9, 2) AS d, 's' || range % 50 AS s FROM range(2000)"});
  for (const auto& [key, rows] : std::map<std::string, uint64_t>{
           {"l.k", 3}, {"coalesce(l.k, 0)", 3}, {"greatest(l.k, 2)", 3}, {"least(l.k, 30)", 3}, {"nullif(l.k, 7)", 3}, {"coalesce(nullif(l.k, 7), greatest(l.k, 1))", 3},
           {"abs(l.k)", 3}, {"coalesce(abs(l.k), 0)", 3}, {"nullif(l.k, 7 // (l.k + 1))", 3}}) {
    Check(session, {{"SELECT count(*) AS n FROM small s JOIN large l ON s.k = " + key, {}, {{rows}}}, {"SELECT count(*) AS n FROM large l JOIN small s ON s.k = " + key, {}, {{3}}}});
  }
}

// The same for a range of times. An end of it, such as ts - INTERVAL 1 HOUR, can lie outside of all times.
void EventsNearAFewTimes(const std::shared_ptr<Runtime>& runtime, const std::string& folder) {
  Session session(runtime, 128 << 20);
  EnableParquetSql(session);
  Run(session, {"CREATE TABLE few AS SELECT range AS id, range % 5 AS k, TIMESTAMP '2026-01-05 10:00:00' + range * INTERVAL 7 MINUTE AS ts FROM range(20)",
                "CREATE TABLE many AS SELECT range AS id, range % 5 AS k, TIMESTAMP '2026-01-05 10:00:00' + range * INTERVAL 1 SECOND AS ts FROM range(5000)"});
  const std::string around = " m.ts BETWEEN f.ts - INTERVAL 1 MINUTE AND f.ts + INTERVAL 1 MINUTE", both = "ON f.k = m.k AND" + around;
  const auto counts = [](const std::string& from) { return "SELECT count(*) AS n, count(m.id) AS found, count(f.id) AS few FROM " + from; };
  Check(session, {
      {counts("few f JOIN many m " + both), {}, {{20}}, {{"inner"}}}, {counts("many m JOIN few f " + both), {}, {{20}}, {{"inner"}}},
      {counts("few f, many m WHERE f.k = m.k AND" + around), {}, {{20}}, {{"inner"}}},
      {counts("few f LEFT JOIN many m " + both), {}, {{20}}, {{"right"}}}, {counts("many m LEFT JOIN few f " + both), {}, {{20}}, {{"left"}}},
      {counts("few f RIGHT JOIN many m " + both), {}, {{20}}, {{"left"}}}, {counts("few f FULL JOIN many m " + both), {}, {{20}}, {{"full"}}},
      // The tables come in the order of FROM, and each join can keep either side.
      {counts("many m JOIN few f " + both + " JOIN few g ON g.id = f.id"), {}, {{20, 20}}}, {counts("few f JOIN many m " + both + " JOIN many o ON o.id = m.id"), {}, {{20, 283}}},
      {"SELECT f.id, EXISTS (SELECT 1 FROM many m WHERE m.k = f.k AND" + around + ") AS found FROM few f", {}, {{20}}},
      {"SELECT f.id, m.id FROM few f LEFT JOIN LATERAL (SELECT * FROM many m WHERE m.k = f.k AND" + around + ") m ON true", {}, {{20, 20}}},
      // A semi join stops at the first match, and another one could come first.
      {"SELECT f.id FROM few f WHERE EXISTS (SELECT 1 FROM many m WHERE m.k = f.k AND" + around + ")", {}, {{5000}}}});

  // Without a key nothing drops a row early, so the order is free even if an integer could overflow.
  Check(session, {{counts("(SELECT *, id * 2 AS twice FROM few WHERE id * 3 >= 0) f RIGHT JOIN many m ON" + around), {}, {{20}}, {{"left"}}}});

  // One row of a file has no partner, and its product does not fit. The keys of the other side drop the row before the product, so it is no error,
  // and it must not become one. So here the larger side stays in memory.
  for (const auto& [name, columns] : std::map<std::string, std::string>{{"few", "ts, id, if(id = 7, 77, k) AS k, if(id = 7, 9223372036854775807, id) AS n"}, {"many", "*"}}) {
    session.Execute("COPY (SELECT " + columns + " FROM " + name + ") TO '" + folder + "/" + name + ".parquet' (FORMAT PARQUET)");
    session.Execute("CREATE VIEW " + name + "_file AS SELECT * FROM read_parquet('" + folder + "/" + name + ".parquet')");
  }
  // The keys also get to the file through a join in the subquery, and to one that another key computes.
  const std::string file = "(SELECT * FROM few_file WHERE n * 2 >= 0) f";
  for (const auto& [from, built] : std::map<std::string, std::vector<uint64_t>>{
           {file, {5000}}, {"(SELECT f.* FROM " + file + " JOIN (SELECT * FROM few WHERE id < 15) g ON g.id = f.id) f", {15, 5000}},
           {"(SELECT * FROM " + file + " WHERE id IN (SELECT id FROM few WHERE id < 15)) f", {15, 5000}}})
    Check(session, {{"SELECT count(*) AS n FROM " + from + " JOIN many_file m " + both, {}, built, {}, {}, {{"259"}}}});
  // A function that fails only for a text of 2 GiB leaves the order of the joins free, but not here.
  const std::string text = " AND upper(f.id || 'x') <> m.id || 'y'";
  Check(session, {{"SELECT count(*) AS n FROM " + file + " JOIN many_file m ON f.k = m.k" + text, {}, {{5000}}, {}, {}, {{"19000"}}},
                  // The product can also stand in a key, or in front of IN.
                  {"SELECT count(*) AS n FROM few_file f JOIN many_file m ON f.k = m.k AND f.n * 2 = m.id * 2" + text, {}, {{5000}}, {}, {}, {{"19"}}},
                  {"SELECT count(*) AS n FROM few_file f JOIN many_file m ON f.k = m.k" + text + " WHERE f.n * 2 IN (SELECT range FROM range(5))", {}, {}, {}, {}, {{"3000"}}}});
  // A time to which an interval is added can leave its type, too, but no data has such a time. So the smaller side stays in memory.
  Check(session, {{"SELECT count(*) AS n FROM (SELECT * FROM few_file WHERE id <> 7 AND ts < ts + INTERVAL 5 HOUR) f JOIN many_file m " + both, {}, {{19}}, {}, {}, {{"259"}}}});
  Check(session, {{"SELECT count(*) AS n FROM few_file f JOIN many_file m " + both + " AND f.n * 2 - f.n * 2 = m.id - m.id", {}, {{5000}}, {}, {}, {{"259"}}}});
  // A file with statistics and a series say what their numbers are. If none of them can overflow, the smaller side stays in memory. The series is as
  // long as the table `few`, but its times come as seconds.
  const std::string seconds = "(SELECT range AS id, range % 5 AS k, 1767607200 + range * 420 AS s FROM range(20))";
  for (const auto& [from, built] : std::map<std::string, uint64_t>{
           {"(SELECT * FROM few_file WHERE id * 3 >= 0) f", 20}, {"(SELECT *, id + id AS twice FROM (SELECT id * 2 AS id, k, ts FROM few_file)) f", 20},
           {"(SELECT id, k, ts FROM few_file WHERE id * 4000000000000000000 >= 0 OR id > 2) f", 5000}})
    Check(session, {{"SELECT count(*) AS n FROM " + from + " JOIN many_file m " + both, {}, {{built}}, {}, {}, {{"259"}}}});
  Check(session, {{"SELECT count(*) AS n FROM " + seconds + " f JOIN many m ON f.k = m.k AND abs(epoch(m.ts)::BIGINT - f.s) <= 60", {}, {{20}}, {}, {}, {{"283"}}}});
  session.RegisterQuery("joined", session.Sql("SELECT * FROM " + file).Join(session.Sql("SELECT id AS g FROM few WHERE id < 15"), {"id"}, {"g"}, JoinType::Inner, Lit(true)));
  Check(session, {{"SELECT count(*) AS n FROM joined f JOIN many_file m " + both, {}, {{15, 5000}}, {}, {}, {{"259"}}}});
}

// A join keeps the side in memory that it expects to be smaller.
void SelectiveGroupsAreBuilt(const std::shared_ptr<Runtime>& runtime, const std::string& folder) {
  Session session(runtime, 128 << 20);
  EnableParquetSql(session);
  Run(session, {
      "CREATE TABLE sales (shop BIGINT, units BIGINT)",
      "INSERT INTO sales VALUES (1, 2), (1, 1), (1, 3), (1, 4), (1, 5), (2, NULL), (2, 3), (3, 1), (4, 2), (5, 3), (6, 4), (7, 5), (8, 6), (NULL, 7)",
      "CREATE TABLE shops (id BIGINT, name VARCHAR)", "INSERT INTO shops VALUES (1, 'west'), (2, 'east')", "ALTER TABLE shops ADD PRIMARY KEY (id) NOT ENFORCED",
      "CREATE TABLE catalog (id BIGINT, label VARCHAR)",
      "INSERT INTO catalog VALUES (1, 'a'), (1, 'b')"});
  WriteParquet(session.Sql("SELECT shop AS ref, CASE WHEN shop IS NOT NULL THEN 2.50::DECIMAL(9,2) END AS price FROM sales"), folder + "/items.parquet", {.row_group_rows = 3, .page_rows = 3});
  session.Execute("CREATE VIEW items AS SELECT * FROM read_parquet('" + folder + "/items.parquet')");
  for (const auto& [condition, rows] : std::map<std::string, uint64_t>{
           {"count(*) > 4", 1}, {"5 <= count(units)", 1}, {"count(*) = 5", 1}, {"count(DISTINCT units) >= 5", 1}, {"count(*) > 4 OR count(*) = 1", 2}})
    Check(session, {{"SELECT name, total FROM shops JOIN (SELECT shop, sum(units) AS total FROM sales GROUP BY shop HAVING " + condition + ") ON shop = id", {}, {{rows}}}});
  // No price is above 2.50, so a sum above 5.00 needs three rows. An expression has no such bound.
  for (const auto& [sum, rows] : std::map<std::string, uint64_t>{
           {"sum(price) > 5.00", 1}, {"5.001 <= sum(price)", 1}, {"sum(price) = 12.5", 1}, {"sum(price + 0) > 5.00", 2}, {"sum(price) < 20", 2}})
    Check(session, {{"SELECT label, total FROM catalog JOIN (SELECT ref, sum(price) AS total FROM items GROUP BY ref HAVING " + sum + ") ON id = ref", {}, {{rows}}}});
}

// The statistics of files say which keys a table can have. A calendar is longer than the sales that refer to it.
void RangesOfKeys(const std::shared_ptr<Runtime>& runtime, const std::string& folder) {
  std::vector<std::string> statements;
  for (const auto& [name, rows] : std::map<std::string, std::string>{
           {"days", "range AS day, range // 100 AS year FROM range(0, 2000)"},
           {"sales", "1000 + range * 7 % 200 AS day, range % 150 AS customer FROM range(0, 2000)"},  // Two years of twenty.
           {"customers", "range AS customer FROM range(0, 150)"}, {"old_sales", "-1 - range % 50 AS day, range % 150 AS customer FROM range(0, 200)"},
           {"narrow_sales", "(1000 + range * 7 % 200)::INTEGER AS day FROM range(0, 2000)"}, {"visits", "1000 + range * 31 % 200 AS day FROM range(0, 500)"},
           {"parts", "range * 13 % 1200 AS part, range * 7 % 100 AS price FROM range(0, 1200)"},
           {"orders", "range * 7 % 200 AS shop, 1000 + range * 73 % 200 AS part FROM range(0, 500)"}, {"makers", "range AS part, range // 100 AS maker FROM range(1000, 9000)"},
           {"visits_of_shops", "range * 7 % 20 AS shop, range % 10 AS day FROM range(0, 100)"}, {"wide", "range * 7 % 20 * 1000 AS shop FROM range(0, 100)"},
           // Every id once. As doubles, all of them are the same number.
           {"ids", "1152921504606846976 + range AS id, range % 10 AS day FROM range(0, 100)"}, {"twice", "1152921504606846976 + range // 2 AS id FROM range(0, 200)"}}) {
    statements.push_back("COPY (SELECT " + rows + ") TO '" + folder + "/" + name + ".parquet' (FORMAT PARQUET)");
    statements.push_back("CREATE VIEW " + name + " AS SELECT * FROM read_parquet('" + folder + "/" + name + ".parquet')");
  }
  Session session(runtime, 128 << 20);
  EnableParquetSql(session);
  Run(session, statements);
  Check(session, {
      // The year has 1,000 sales. Spread over all twenty years it would have 100, fewer than there are customers.
      {"SELECT count(*) FROM sales, days, customers WHERE sales.day = days.day AND sales.customer = customers.customer AND days.year = 10", {}, {{100, 150}}},
      {"SELECT count(*) FROM sales JOIN days ON sales.day = days.day JOIN customers ON sales.customer = customers.customer WHERE days.year = 10", {}, {{100, 150}}},
      // The same in a subquery. So the next join keeps the customers, and not the 1,000 sales.
      {"SELECT count(*) FROM (SELECT DISTINCT sales.day, customer FROM sales JOIN days ON sales.day = days.day WHERE days.year = 10) AS s JOIN customers ON s.customer = customers.customer", {}, {{100, 150}}},
      // Keys of two types: 253 visits lie in the year, and 1,000 sales.
      {"SELECT count(*) FROM narrow_sales, days, visits WHERE narrow_sales.day = days.day AND visits.day = days.day AND days.year = 10", {}, {{100, 253}}},
      // A key without a known range. Ten of the cheap parts are left after the join with the orders, and the maker has a hundred.
      {"SELECT count(*) FROM parts, (SELECT shop, min(part) AS part FROM orders GROUP BY shop) AS first, makers"
       " WHERE first.part = parts.part AND makers.part = first.part AND parts.price < 10 AND makers.maker = 11", {}, {{10, 100}}},
      // If keys repeat, a join below DISTINCT gives each row once. The statistics tell that by the range of the keys.
      {"SELECT DISTINCT a.day FROM visits_of_shops a JOIN visits_of_shops b ON a.shop = b.shop", {}, {}, {{"semi"}}},
      {"SELECT DISTINCT a.day FROM visits_of_shops a JOIN wide ON a.shop * 1000 = wide.shop", {}, {}, {{"inner"}}},
      {"SELECT DISTINCT ids.day FROM ids JOIN ids AS other ON ids.id = other.id", {}, {}, {{"inner"}}},
      {"SELECT DISTINCT ids.day FROM ids JOIN ids AS other ON ids.id = other.id AND ids.day = other.day", {}, {}, {{"inner"}}},
      {"SELECT DISTINCT ids.day FROM ids JOIN twice ON ids.id = twice.id", {}, {}, {{"right_semi"}}}});
  CHECK(session.Sql("SELECT * FROM old_sales, days, customers WHERE old_sales.day = days.day AND old_sales.customer = customers.customer").Collect().num_rows() == 0);
}

// LIMIT 1 for each outer row keeps one row for each in memory if there are many to choose from.
void OneRowOfManyIsKept(const std::shared_ptr<Runtime>& runtime) {
  Session session(runtime, 128 << 20);
  Run(session, {"CREATE TABLE t AS SELECT range AS a FROM range(20)", "CREATE TABLE many AS SELECT range AS a, range % 7 AS b FROM range(500)", "CREATE TABLE few AS SELECT range AS a, range % 7 AS b FROM range(50)"});
  const auto first = [](const std::string& table, const std::string& rest) { return "SELECT * FROM t, LATERAL (SELECT u.a, u.b FROM " + table + " u WHERE u.a <= t.a ORDER BY u.a DESC LIMIT " + rest + ") l"; };
  Check(session, {{first("many", "1"), {{"window", 0}, {"group [", 1}}}, {first("few", "1"), {{"window", 1}}},
                  {first("many", "2"), {{"window", 1}}}, {first("many", "1 OFFSET 1"), {{"window", 1}}},
                  // Without an order any row will do.
                  {"SELECT * FROM t, LATERAL (SELECT u.a, u.b, u.a + u.b FROM many u WHERE u.a <= t.a LIMIT 1) l", {{"window", 0}, {"group [", 1}}}});
}

// EXPLAIN writes a part that a query reads in many places only once, and then its number. Otherwise its text would double with
// each level.
void RepeatedPartsHaveANumber(const std::shared_ptr<Runtime>& runtime) {
  Session session(runtime, 128 << 20);
  Run(session, {"CREATE TABLE t AS SELECT 1::BIGINT AS x"});
  const auto chain = [](int levels) {
    std::string sql = "WITH c0 AS (SELECT x FROM t)";
    for (int i = 1; i <= levels; ++i) sql += ", c" + std::to_string(i) + " AS (SELECT * FROM c" + std::to_string(i - 1) + " UNION ALL SELECT * FROM c" + std::to_string(i - 1) + ")";
    return sql + " SELECT * FROM c" + std::to_string(levels);
  };
  std::map<std::string, int> numbers{{"#15", 0}};
  for (int i = 1; i < 15; ++i) numbers["union all #" + std::to_string(i) + " ("] = 1;
  std::string cubes = "SELECT 1 AS a, 2 AS b, 3 AS c, 4 AS d";
  for (int i = 0; i < 12; ++i) cubes = "SELECT * FROM (" + cubes + ") q GROUP BY CUBE(a, b, c, d)";
  Check(session, {
      {chain(4), {{"union all (table -> ", 8}, {"union all (", 15}, {"#", 0}}},
      {chain(5), {{"union all #1 (table -> ", 1}, {"union all #1 -> ", 15}, {"union all (", 15}, {"#2", 0}}},
      {chain(60), numbers}, {cubes, {{"group [", 12 * 15}, {"union all #1 (", 1}}}});
}
}  // namespace

int main() {
  const auto dir = MakeTestDirectory("quixote-sql-plans");
  struct Cleanup { std::filesystem::path path; ~Cleanup() { std::filesystem::remove_all(path); } } cleanup{dir};
  auto runtime = MakeTestRuntime({2, 1, 256 << 20});
  RUN(SumsOfASubqueryAreReused(runtime));
  RUN(OperatorsOfBitsAreLikeOthers(runtime));
  RUN(SettledConditionsLeaveNoFilter(runtime));
  RUN(OnlyTheBestGroupsAreLookedUp(runtime));
  RUN(ConditionsMoveIntoLateral(runtime));
  RUN(LateralThatReadsNothingOutside(runtime));
  RUN(ASiteRestrictsBothSidesOfAJoin(runtime));
  RUN(ConditionsReachGroupings(runtime));
  RUN(TheOrderOfTheTablesDoesNotMatter(runtime));
  RUN(EventsNearAFewTimes(runtime, dir.generic_string()));
  RUN(SelectiveGroupsAreBuilt(runtime, dir.generic_string()));
  RUN(RangesOfKeys(runtime, dir.generic_string()));
  RUN(OneRowOfManyIsKept(runtime));
  RUN(RepeatedPartsHaveANumber(runtime));
  CHECK(wrong == 0);
}
