// SPDX-License-Identifier: MIT
// A key that overflows has no partner. Each join here runs a second time with its numbers as DECIMAL(38, 0), where nothing overflows. That is the
// right answer, and a join of integers has to give it, or fail if it may: both sides of an equality can leave the type, and two such numbers can be
// equal. All kinds of joins, all orders of the tables, and one, several and many threads.
#include <algorithm>
#include <optional>
#include <random>
#include <stdexcept>
#include <string>
#include <vector>

#include "check.h"
#include "plans.h"
#include "quixote/error.h"
#include "run_test.h"

using namespace quixote;

namespace {
const std::string kMost = "9223372036854775807", kLeast = "(-9223372036854775807 - 1)";

// Columns id and x of BIGINT and i of INTEGER: small numbers, NULL, and the ends of the types. Of these there is each in one of `often` numbers.
void MakeTable(Session& session, const std::string& name, size_t rows, uint32_t seed, uint32_t often = 20) {
  std::mt19937 random(seed);
  const auto number = [&](bool wide) {
    const auto pick = random() % often;
    if (pick == 0) return std::string("NULL");
    if (pick == 1) return wide ? kMost : std::string("2147483647");
    if (pick == 2) return wide ? kLeast : std::string("-2147483648");
    if (pick == 3) return std::string(wide ? "2147483648" : "2147483646");
    return std::to_string(random() % 12);
  };
  std::string values;
  for (size_t i = 0; i < rows; ++i) {
    // One after the other, so that each compiler makes the same tables.
    values += i ? ", (" : "(";
    values += number(true) + ", ";
    values += number(true) + ", ";
    values += number(false) + ")";
  }
  session.Execute("CREATE TABLE " + name + " AS SELECT id::BIGINT AS id, x::BIGINT AS x, i::INTEGER AS i FROM (VALUES " + values + ") AS v(id, x, i)");
}

// The rows of an answer, sorted, or nothing if an integer overflows.
std::optional<std::vector<std::string>> Answer(const Session& session, const std::string& sql) {
  try {
    const auto table = session.Sql(sql).Collect();
    std::vector<std::string> rows;
    for (const auto& batch : table.batches())
      for (uint64_t row = 0; row < batch.num_rows(); ++row) rows.push_back(detail::ShowRow(batch, row));
    std::ranges::sort(rows);
    return rows;
  } catch (const EngineError& error) {
    if (std::string(error.what()).find("integer overflow") == std::string::npos) throw;
    return std::nullopt;
  }
}

// Whether the result is an INTEGER. Else it is a BIGINT, as any sum with a literal is.
struct Key { std::string before, column, after; bool overflows = true, narrow = false; };
std::string Show(const Key& key, const std::string& table, bool exact) { return key.before + table + "." + key.column + (exact ? "::DECIMAL(38, 0)" : "") + key.after; }
// Whether a key can leave the type in which the two are compared. In a BIGINT there is room for what an INTEGER has none for.
bool LeavesType(const Key& key, const Key& other) { return key.overflows && (!key.narrow || other.narrow); }

// If only one side can leave the type, the join has an answer. If both can, it may fail, and must not be wrong.
void JoinsAreExact() {
  const std::vector<Key> keys = {{"", "id", "", false}, {"", "i", "", false, true}, {"", "i", " + 1", false}, {"", "id", " + 1"}, {"1 - ", "x", ""}, {"-(", "i", ")", true, true}, {"", "x", " * 3"}, {"-(", "id", ")"}};
  size_t answers = 0, errors = 0;
  for (const size_t threads : {1, 4, 16}) {
    Session session(MakeTestRuntime({threads, 1, 256 << 20}), 128 << 20);
    MakeTable(session, "a", 90, 1);
    MakeTable(session, "b", 70, 2);
    MakeTable(session, "c", 25, 3);
    const auto check = [&](const auto& sql, bool may_fail) {
      const auto right = Answer(session, sql(true)), got = Answer(session, sql(false));
      CHECK(right.has_value());
      if (!got && may_fail) { ++errors; return; }
      ++answers;
      if (got != right) throw std::runtime_error((got ? "wrong rows, " : "an overflow, ") + std::to_string(threads) + " threads: " + sql(false));
    };
    for (const auto& left : keys) for (const auto& right : keys) {
      if (!left.overflows && !right.overflows) continue;
      const bool both = LeavesType(left, right) && LeavesType(right, left);
      const auto on = [&](bool exact) { return Show(left, "a", exact) + " = " + Show(right, "b", exact); };
      for (const std::string kind : {"JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL JOIN"})
        check([&](bool exact) { return "SELECT a.id, a.i, b.x, b.i AS other FROM a " + kind + " b ON " + on(exact); }, both);
      check([&](bool exact) { return "SELECT a.id, a.i, b.x, b.i AS other FROM b, a WHERE " + on(exact); }, both);
      for (const std::string kind : {"SEMI", "ANTI"}) check([&](bool exact) { return "SELECT a.id, a.i FROM a " + kind + " JOIN b ON " + on(exact); }, both);
      for (const std::string no : {"", "NOT "}) {
        const auto exists = [&](bool exact, const std::string& more) { return no + "EXISTS (SELECT 1 FROM b WHERE " + on(exact) + more + ")"; };
        check([&](bool exact) { return "SELECT a.id, a.i FROM a WHERE " + exists(exact, ""); }, both);
        // As a value, with and without another condition.
        for (const std::string more : {"", " AND b.i < a.i"}) check([&](bool exact) { return "SELECT a.id, a.i, " + exists(exact, more) + " AS found FROM a"; }, both);
      }
      // Three tables in each order, as joins and as conditions.
      for (const std::string from : {"a JOIN b ON # JOIN c ON c.id = b.id", "b JOIN a ON # JOIN c ON c.id = b.id", "c JOIN b ON c.id = b.id JOIN a ON #", "b JOIN c ON c.id = b.id JOIN a ON #",
                                     "a, b, c WHERE # AND c.id = b.id", "b, c, a WHERE # AND c.id = b.id", "c, a, b WHERE c.id = b.id AND #", "c, b LEFT JOIN a ON # WHERE c.id = b.id"})
        check([&](bool exact) { return "SELECT a.id, b.x, c.i FROM " + std::string(from).replace(from.find('#'), 1, on(exact)); }, both);
    }
  }
  if (answers < 2000 || errors < 200) throw std::runtime_error(std::to_string(answers) + " answers and " + std::to_string(errors) + " errors");
}

// A key over a column that a subquery computes. A pass over the plan can put the sum of the subquery into the key, where only the last step
// may give NULL: (id + 1) - 1 is the id again. Such a join may always fail, and must never lose a row.
void ComputedColumnsAreExact() {
  size_t answers = 0, errors = 0;
  for (const size_t threads : {1, 4}) {
    Session session(MakeTestRuntime({threads, 1, 256 << 20}), 128 << 20);
    MakeTable(session, "a", 40, 1, 40);
    MakeTable(session, "b", 30, 2);
    MakeTable(session, "c", 25, 3);
    for (const std::string inside : {"id + 1", "id", "-(id)", "x * 2"}) for (const std::string outside : {"k", "k + 1", "-(k)"}) for (const std::string key : {"s.k - 1", "s.k", "1 - s.k", "s.k * 2"}) {
      const auto both = [&](const auto& sql) {
        // The innermost column is the only place where a number comes into the key.
        const auto part = [&](bool exact) {
          auto first = inside;
          if (exact) first.replace(first.find(first.find('x') == first.npos ? "id" : "x"), first.find('x') == first.npos ? 2 : 1, first.find('x') == first.npos ? "id::DECIMAL(38, 0)" : "x::DECIMAL(38, 0)");
          return "(SELECT id, " + outside + " AS k FROM (SELECT id, " + first + " AS k FROM a) AS one)";
        };
        const auto right = Answer(session, sql(part(true))), got = Answer(session, sql(part(false)));
        CHECK(right.has_value());
        ++(got ? answers : errors);
        if (got && got != right) throw std::runtime_error("wrong rows, " + std::to_string(threads) + " threads: " + sql(part(false)));
      };
      const auto on = " ON " + key + " = b.id";
      for (const std::string kind : {"JOIN ", "LEFT JOIN "}) {
        both([&](const std::string& s) { return "SELECT s.id, b.x FROM " + s + " s " + kind + "b" + on; });
        both([&](const std::string& s) { return "WITH s AS " + s + " SELECT s.id, b.x FROM s " + kind + "b" + on; });
        both([&](const std::string& s) { return "SELECT c.id, b.x FROM c " + kind + s + " s ON s.id = c.id JOIN b" + on; });
        both([&](const std::string& s) { return "SELECT c.id, b.x FROM c " + kind + s + " s USING (id) LEFT JOIN b" + on; });
        for (const std::string no : {"", "NOT "})
          both([&](const std::string& s) { return "SELECT c.id FROM c " + kind + s + " s ON s.id = c.id WHERE " + no + "EXISTS (SELECT 1 FROM b WHERE b.id = " + key + ")"; });
      }
    }
  }
  if (answers < 300 || errors < 300) throw std::runtime_error(std::to_string(answers) + " answers and " + std::to_string(errors) + " errors");
}
}  // namespace

int main() {
  RUN(JoinsAreExact());
  RUN(ComputedColumnsAreExact());
}
