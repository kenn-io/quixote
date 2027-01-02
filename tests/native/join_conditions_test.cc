// SPDX-License-Identifier: MIT
// Conditions of a join that read one table alone. The join tests them once for each row and not for each pair, below itself or by leaving
// out the key of a row. The rows that it gives stay the same, and so do the errors.
#include <algorithm>
#include <filesystem>
#include <functional>
#include <map>
#include <optional>
#include <stdexcept>
#include <string>
#include <tuple>
#include <vector>

#include "array_fixture.h"
#include "check.h"
#include "iterate.h"
#include "join.h"
#include "join_conditions.h"
#include "nested.h"
#include "query.h"
#include "quixote/error.h"
#include "quixote/sql.h"
#include "run_test.h"
#include "runtime_factory.h"
#include "show_row.h"
#include "test_platform.h"

using namespace quixote;

namespace {
using Strings = std::vector<std::string>;
const std::map<JoinType, std::string> kTypes = {
    {JoinType::Inner, "inner"}, {JoinType::Left, "left"}, {JoinType::Right, "right"}, {JoinType::Full, "full"}, {JoinType::LeftSemi, "semi"},
    {JoinType::LeftAnti, "anti"}, {JoinType::RightSemi, "right semi"}, {JoinType::RightAnti, "right anti"}};

// `a` has the columns k, x and s, and `b` has l, y and t. The texts are keys as well.
struct Row { std::optional<int64_t> key, number; std::optional<std::string> text; };
using Rows = std::vector<Row>;
const Rows kA = {{1, 1, "p"}, {1, 7, "q"}, {2, 0, "p"}, {2, 9, {}}, {3, {}, "r"}, {4, 3, "p"}, {{}, 8, "q"}, {{}, 1, {}}, {7, 6, "z"}, {1, 1, "p"}},
           kB = {{1, 0, "p"}, {1, 8, "q"}, {2, {}, "p"}, {2, 5, {}}, {3, 9, "r"}, {3, 2, "r"}, {5, 7, "p"}, {{}, 9, "q"}, {{}, 0, {}}, {8, 1, "y"}, {2, 9, "p"}};

std::string Text(const std::optional<int64_t>& value) { return value ? std::to_string(*value) : "NULL"; }
std::string Text(const std::optional<std::string>& value) { return value ? "'" + *value + "'" : "NULL"; }
Query Table(const Session& session, const Rows& rows, const std::string& names) {
  std::string sql;
  for (const auto& [key, number, text] : rows) sql += (sql.empty() ? "(" : ", (") + Text(key) + ", " + Text(number) + ", " + Text(text) + ")";
  return session.FromTable(session.Sql("SELECT * FROM (VALUES " + sql + ") AS v(" + names + ")").Collect());
}

// A condition, and what it says about a pair: true, or false and NULL alike.
struct Condition { std::string name; Expr expr; std::function<bool(const Row&, const Row&)> holds; };
const std::vector<Condition>& Conditions() {
  static const std::vector<Condition> all = {
      {"left", Col("x").Greater(Lit(int64_t{5})), [](const Row& a, const Row&) { return a.number && *a.number > 5; }},
      {"left is NULL", Col("x").IsNull(), [](const Row& a, const Row&) { return !a.number; }},
      {"left text", Col("s").Equal(Lit("p")), [](const Row& a, const Row&) { return a.text == "p"; }},
      {"right", Col("y").Less(Lit(int64_t{8})), [](const Row&, const Row& b) { return b.number && *b.number < 8; }},
      {"right key", Col("l").NotEqual(Lit(int64_t{2})), [](const Row&, const Row& b) { return b.key && *b.key != 2; }},
      {"both", Col("x").Less(Col("y")), [](const Row& a, const Row& b) { return a.number && b.number && *a.number < *b.number; }},
      {"left and right", Col("x").Greater(Lit(int64_t{0})).And(Col("y").Greater(Lit(int64_t{1}))), [](const Row& a, const Row& b) { return a.number && *a.number > 0 && b.number && *b.number > 1; }},
      {"left and both", Col("x").Greater(Lit(int64_t{0})).And(Col("x").Add(Col("y")).Greater(Lit(int64_t{8}))),
       [](const Row& a, const Row& b) { return a.number && b.number && *a.number > 0 && *a.number + *b.number > 8; }},
      {"left or right", Col("x").Greater(Lit(int64_t{8})).Or(Col("y").Greater(Lit(int64_t{8}))), [](const Row& a, const Row& b) { return (a.number && *a.number > 8) || (b.number && *b.number > 8); }},
      {"always", Lit(int64_t{1}).Less(Lit(int64_t{2})), [](const Row&, const Row&) { return true; }},
      {"never", Lit(int64_t{1}).Equal(Lit(int64_t{2})), [](const Row&, const Row&) { return false; }},
      {"NULL", LitNull(Type::Boolean), [](const Row&, const Row&) { return false; }}};
  return all;
}

// What the join has to give, by looking at each pair.
Strings Expected(JoinType type, bool texts, const Condition& condition) {
  const auto line = [](const Row* a, const Row* b) {
    std::string out;
    for (const auto* row : {a, b}) if (row) out += Text(row->key) + " " + Text(row->number) + " " + Text(row->text) + " ";
      else out += "- - - ";
    return out;
  };
  const auto meet = [&](const Row& a, const Row& b) { return (texts ? a.text && a.text == b.text : a.key && a.key == b.key) && condition.holds(a, b); };
  Strings out;
  std::vector<bool> found(kB.size());
  const bool pairs = type == JoinType::Inner || type == JoinType::Left || type == JoinType::Right || type == JoinType::Full;
  for (const auto& a : kA) {
    bool any = false;
    for (size_t i = 0; i < kB.size(); ++i) {
      if (!meet(a, kB[i])) continue;
      any = found[i] = true;
      if (pairs) out.push_back(line(&a, &kB[i]));
    }
    if (!any && (type == JoinType::Left || type == JoinType::Full)) out.push_back(line(&a, nullptr));
    if (type == JoinType::LeftSemi ? any : type == JoinType::LeftAnti && !any) out.push_back(line(&a, nullptr));
  }
  for (size_t i = 0; i < kB.size(); ++i) {
    if (!found[i] && (type == JoinType::Right || type == JoinType::Full)) out.push_back(line(nullptr, &kB[i]));
    if (type == JoinType::RightSemi ? found[i] : type == JoinType::RightAnti && !found[i]) out.push_back(line(nullptr, &kB[i]));
  }
  std::ranges::sort(out);
  return out;
}

Strings Given(const quixote::Table& table) {
  // The columns by their names, so that a wrong place shows.
  Strings out;
  const auto& fields = table.schema().fields;
  for (const auto& batch : table.batches())
    for (uint64_t row = 0; row < batch.num_rows(); ++row) {
      std::string line;
      for (const char* side : {"kxs", "lyt"}) {
        std::string part;
        bool there = false;
        for (const char* name = side; *name; ++name) {
          const auto at = std::ranges::find(fields, std::string(1, *name), &Field::name) - fields.begin();
          if (at == static_cast<std::ptrdiff_t>(fields.size())) continue;
          const auto cell = detail::CellAt(fields[at].type, detail::Columns(batch)[at], row);
          part += (!cell.valid ? "NULL" : fields[at].type.has_byte_offsets() ? "'" + std::string(cell.text) + "'" : std::to_string(static_cast<int64_t>(cell.number))) + " ";
          there = true;
        }
        line += there ? part : "- - - ";
      }
      out.push_back(line);
    }
  std::ranges::sort(out);
  return out;
}

void TheRowsStay() {
  const auto path = MakeTestDirectory("quixote-join-conditions");
  for (const size_t threads : {1, 4}) for (const bool disk : {false, true}) {
    const detail::JoinsGoToDisk always(disk);
    Session session(MakeTestRuntime({threads, 1, 64 << 20, disk ? path : std::filesystem::path()}), 32 << 20);
    const auto a = Table(session, kA, "k, x, s"), b = Table(session, kB, "l, y, t");
    for (const auto& [type, name] : kTypes) for (const bool texts : {false, true}) for (const auto& condition : Conditions()) {
      const auto query = a.Join(b, {texts ? "s" : "k"}, {texts ? "t" : "l"}, type, condition.expr);
      auto want = Expected(type, texts, condition), got = Given(query.Collect());
      // An outer join has NULLs in place of a side that is not there.
      if (type != JoinType::LeftSemi && type != JoinType::LeftAnti && type != JoinType::RightSemi && type != JoinType::RightAnti) {
        for (auto& line : want) for (size_t at; (at = line.find("- ")) != line.npos;) line.replace(at, 1, "NULL");
        std::ranges::sort(want);
      }
      if (got == want) continue;
      std::string text = name + " join, " + condition.name + (texts ? ", text key" : "") + (disk ? ", on disk" : "") + ", " + std::to_string(threads) + " threads: " + std::to_string(got.size()) + " rows and not " + std::to_string(want.size());
      for (size_t i = 0; i < std::max(got.size(), want.size()); ++i) text += "\n  " + (i < got.size() ? got[i] : "") + " | " + (i < want.size() ? want[i] : "");
      throw std::runtime_error(text);
    }
  }
  std::filesystem::remove(path);
}

// Where a condition goes. EXPLAIN says it. Nearly all rows pass some of them. They are worth it, too: each row that does not can have many
// partners, which the join would all look at.
void WhereEachGoes(const Session& session) {
  const auto a = session.FromTable(session.Sql("SELECT range AS k, range AS x, range::VARCHAR AS s FROM range(100)").Collect());
  const auto b = session.FromTable(session.Sql("SELECT range AS l, range AS y, range::VARCHAR AS t FROM range(100)").Collect());
  const std::string left_filter = "] -> filter, ", right_filter = "] -> filter)", key = ", partners only for ";
  struct Case { std::vector<JoinType> types; std::string condition, says; };
  using enum JoinType;
  for (const auto& [types, condition, says] : std::vector<Case>{
           {{Inner, LeftSemi, Right, RightSemi, RightAnti}, "left", left_filter}, {{Left, LeftAnti, Full}, "left", key + "left rows that pass a filter ("},
           {{Inner, LeftSemi, LeftAnti, Left, RightSemi}, "right", right_filter}, {{Right, RightAnti, Full}, "right", key + "right rows that pass a filter ("},
           {{Full}, "left and right", key + "left and right rows that pass a filter ("},
           // Without rows on one side, nobody reads the other one. A full join reads both.
           {{Inner, Left, LeftAnti, LeftSemi, RightSemi}, "never", right_filter}, {{Right, RightAnti}, "never", left_filter}, {{Full}, "never", key + "right rows that pass a filter ("},
           {{Inner, Left, Right, Full, LeftAnti, LeftSemi, RightSemi, RightAnti}, "both", ""}, {{Inner, Left, Full, LeftAnti, LeftSemi}, "left or right", ""},
           {{Inner, Left, Right, Full, LeftAnti, LeftSemi, RightSemi, RightAnti}, "always", ""}})
    for (const auto type : types) for (const bool texts : {false, true}) {
      const auto text = a.Join(b, {texts ? "s" : "k"}, {texts ? "t" : "l"}, type, std::ranges::find(Conditions(), condition, &Condition::name)->expr).Explain();
      for (const auto& part : {left_filter, right_filter, key})
        if ((text.find(part) != text.npos) != says.starts_with(part) || text.find(says) == text.npos) throw std::runtime_error(kTypes.at(type) + " join, " + condition + ": " + text);
    }
}

// A join hands its keys down to a scan through one stage. So a select list and a filter take the condition themselves, and no stage may come
// between. Where a part of them can fail, nothing changes, because it could fail for other rows then. Behind a grouping there is no scan to reach.
void WhichStageTakesIt(const Session& session) {
  const auto rows = session.Sql("SELECT range AS k, range AS x FROM range(100)"), b = session.Sql("SELECT range AS l FROM range(9)");
  const auto x = Col("x").Greater(Lit(int64_t{5})), divides = Lit(int64_t{100}).IntDivide(Col("x").Add(Lit(int64_t{1}))).Greater(Lit(int64_t{3}));
  enum Place { Same, Behind, Pairs };
  for (const auto& [name, side, place] : std::vector<std::tuple<std::string, Query, Place>>{
           {"a table", rows, Same}, {"a filter", rows.Filter(Col("x").Less(Lit(int64_t{90}))), Same}, {"a filter that can overflow", rows.Filter(Col("x").Add(Col("k")).Greater(Lit(int64_t{7}))), Same},
           {"a computed column", rows.Select({Col("k"), Col("x").Add(Lit(int64_t{1})).Alias("x")}), Same}, {"a filter that divides", rows.Filter(divides), Pairs},
           {"a column that divides", rows.Select({Col("k"), Col("x"), Lit(int64_t{100}).IntDivide(Col("x")).Alias("y")}), Pairs},
           {"groups", rows.GroupBy({Col("k")}, {Col("x").Max().Alias("x")}), Behind}, {"a limit", rows.Limit(50), Behind}}) {
    for (const auto type : {JoinType::LeftSemi, JoinType::Left}) {
      const auto query = side.Join(b, {"k"}, {"l"}, type, x);
      const auto& data = detail::QueryAccess::Data(query);
      detail::JoinChild root{data.input, data.Plan()};
      std::vector<detail::SharedProducer> none;
      detail::FilterBelowJoins(root, none);
      detail::LeaveKeysOut(root, none, 1, 64 << 20);
      const auto &before = *data.input->join, &now = *root.input->join;
      const auto got = now.filter ? Pairs : now.left.plan->upstream == before.left.plan ? Behind : Same;
      // The key of a row that stays is computed behind a column that the condition reads. No scan has to be reached there.
      const bool drops = type == JoinType::LeftSemi, computed = name == "a computed column";
      if (got != (!drops && computed ? Behind : place) || (drops && got == Same && now.left.plan->predicates.size() != before.left.plan->predicates.size() + 1))
        throw std::runtime_error(name + " has it in another place, " + kTypes.at(type) + " join");
    }
  }
}

// A recursion has plans of its own: its first part, what each round reads again, and the repeated part with the parts that it shares. None
// of their joins may be left with a condition for its pairs.
void AlsoInRecursions(Session& session) {
  session.Execute("CREATE TABLE ra AS SELECT range % 5 AS k, range AS x FROM range(100)");
  session.Execute("CREATE TABLE rb AS SELECT range % 5 AS l, range AS y FROM range(70)");
  const std::string join = " LEFT JOIN rb ON k = l AND ", rounds = " UNION ALL SELECT ";
  const auto statements = [&](const std::string& condition) {
    return Strings{"SELECT count(*) AS n FROM ra" + join + condition,
                   "WITH RECURSIVE r AS (SELECT count(*) AS n, 0 AS d FROM ra" + join + condition + rounds + "n, d + 1 FROM r WHERE d < 2) SELECT max(n) AS n FROM r",
                   "WITH RECURSIVE r AS (SELECT 0::BIGINT AS n, 0 AS d" + rounds + "(SELECT count(*) FROM ra" + join + condition + "), d + 1 FROM r WHERE d < 2) SELECT max(n) AS n FROM r",
                   "WITH RECURSIVE r AS (SELECT k, x, 0 AS d FROM ra" + rounds + "k, x, d + 1 FROM r" + join + condition + " WHERE d < 1) SELECT count(*) - 100 AS n FROM r"};
  };
  // Each of the 100 rows has 14 partners, or none.
  for (const auto& [condition, rows] : std::map<std::string, int64_t>{{"1 = 2", 100}, {"x < 10", 10 * 14 + 90}, {"x < 10 AND y < 35", 10 * 7 + 90}})
    for (const auto& sql : statements(condition)) {
      const auto result = session.Sql(sql).Collect();
      const auto& batch = FirstBatch(result);
      const auto got = static_cast<int64_t>(detail::CellAt(batch.schema().fields[0].type, detail::Columns(batch)[0], 0).number);
      if (got != rows) throw std::runtime_error(std::to_string(got) + " rows and not " + std::to_string(rows) + ": " + sql);
    }

  const auto join_of = [&](const Expr& condition) {
    const auto query = session.Sql("SELECT * FROM ra").Join(session.Sql("SELECT * FROM rb"), {"k"}, {"l"}, JoinType::Left, condition);
    const auto& data = detail::QueryAccess::Data(query);
    return detail::JoinChild{data.input, data.Plan()};
  };
  const auto tested = [](const detail::JoinChild& part) { return part.input->join->filter.has_value(); };
  for (const auto& condition : {Col("x").Less(Lit(int64_t{10})), Col("y").Less(Lit(int64_t{35}))}) {
    const auto part = join_of(condition);
    CHECK(tested(part));
    auto plan = std::make_shared<detail::IteratePlan>();
    plan->seed = part;
    plan->inputs.push_back({part.input, part.plan, nullptr});
    plan->round = {part, {{part.input, part.plan, nullptr}}};
    detail::JoinChild root{std::make_shared<detail::Input>(part.plan->schema, std::shared_ptr<const detail::IteratePlan>(std::move(plan))), part.plan};
    std::vector<detail::SharedProducer> none;
    detail::FilterBelowJoins(root, none);
    detail::LeaveKeysOut(root, none, 1, 64 << 20);
    const auto& now = *root.input->iterate;
    CHECK(!tested(now.seed) && !tested(now.round.root));
    CHECK(!tested({now.inputs[0].input, {}}) && !tested({now.round.producers[0].input, {}}));
  }
}

// A condition that can fail is still only computed for rows that have a partner by their key, and the others go first, as before.
void TheErrorsStay(const Session& session) {
  const auto a = Table(session, {{1, 5, {}}, {2, 0, {}}, {3, 0, {}}}, "k, x, s"), b = Table(session, {{1, 5, {}}, {2, 4, {}}, {9, 0, {}}}, "l, y, t");
  const auto divides = [](const std::string& by) { return Lit(int64_t{100}).IntDivide(Col(by)).Greater(Lit(int64_t{3})); };
  const auto fails = [&](const Query& left, const Expr& condition, JoinType type) {
    try { (void)left.Join(b, {"k"}, {"l"}, type, condition).Collect(); }
    catch (const EngineError& error) {
      CHECK(std::string(error.what()).find("division") != std::string::npos);
      return true;
    }
    return false;
  };
  const auto no_two = a.Filter(Col("k").NotEqual(Lit(int64_t{2})));
  for (const auto& [type, name] : kTypes) {
    // The row with the key 2 has a partner and divides by zero. Those with 3 and 9 have none.
    CHECK(fails(a, divides("x"), type) && !fails(no_two, divides("x"), type) && !fails(a, divides("y"), type));
    CHECK(!fails(a, Col("x").Greater(Lit(int64_t{0})).And(divides("x")), type) && !fails(a, divides("x").And(Col("x").Greater(Lit(int64_t{0}))), type));
    CHECK(!fails(a, Col("y").NotEqual(Lit(int64_t{4})).And(divides("x")), type));
    // A filter below the join fails before the join can drop the row, on either side.
    const auto fails_below = [&](const Query& left, const Query& right, const Expr& condition) {
      try { (void)left.Join(right, {"k"}, {"l"}, type, condition).Collect(); }
      catch (const EngineError&) { return true; }
      return false;
    };
    CHECK(fails_below(a.Filter(divides("x")), b, Col("x").Greater(Lit(int64_t{0}))) && fails_below(a, b.Filter(divides("y")), Col("y").Greater(Lit(int64_t{0}))));
    CHECK(!fails_below(no_two.Filter(Col("k").NotEqual(Lit(int64_t{3}))).Filter(divides("x")), b, Col("x").Greater(Lit(int64_t{0}))));
    // So does a key that the join computes for all rows, also if nobody reads it. The row with a zero is there on both sides.
    const auto keyed = [&](const Query& side, const std::string& by, const std::string& key) { return side.Select({Lit(int64_t{100}).IntDivide(Col(by)).Alias(key), Col(by)}); };
    const auto counts = [&](const Query& left, const Query& right, const Expr& condition) {
      try { (void)left.Join(right, {"k"}, {"l"}, type, condition).Select({CountRows().Alias("n")}).Collect(); }
      catch (const EngineError&) { return true; }
      return false;
    };
    for (const bool counted : {false, true}) {
      const auto any = [&](const Query& left, const Query& right, const Expr& condition) { return counted ? counts(left, right, condition) : fails_below(left, right, condition); };
      if (!any(keyed(a, "x", "k"), b, Col("x").Greater(Lit(int64_t{0})))) throw std::runtime_error(name + " join lost the error of a left key");
      if (!any(a, keyed(b, "y", "l"), Col("y").Greater(Lit(int64_t{0})))) throw std::runtime_error(name + " join lost the error of a right key");
    }
    // This number can leave its type, so nobody computes it for a row without a partner.
    const auto most = session.Sql("SELECT * FROM (VALUES (1::BIGINT, 5::BIGINT), (3, 9223372036854775807)) AS v(k, x)");
    CHECK(!fails(most, Col("x").Add(Lit(int64_t{1})).Greater(Lit(int64_t{3})), type));
  }
}

// A new key takes memory in each thread, whatever the limit is. So it needs 1 MiB for each of them in a quarter of the limit, and the joins
// take that in the order of the plan. The others test their pairs, and then a query needs no more memory than one without new keys.
void KeysNeedMemory() {
  constexpr size_t kThreads = 4;
  constexpr uint64_t kOneKey = kThreads * 4 << 20;
  const auto runtime = MakeTestRuntime({kThreads, 1, 256 << 20});
  Session session(runtime, 128 << 20);
  const auto a = session.FromTable(session.Sql("SELECT range % 265 AS k, range % 100 AS x, range % 7 AS m FROM range(262144)").Collect());
  const auto b = session.FromTable(session.Sql("SELECT range AS l, range % 50 AS y FROM range(265)").Collect());
  const auto c = session.FromTable(session.Sql("SELECT range AS n, range AS z FROM range(7)").Collect());
  const auto few = Col("x").Less(Lit(int64_t{10})), right = Col("y").Less(Lit(int64_t{5}));
  const auto one = a.Join(b, {"k"}, {"l"}, JoinType::Left, few), two = one.Join(c, {"m"}, {"n"}, JoinType::Left, few);
  const auto both_sides = a.Join(b, {"k"}, {"l"}, JoinType::Full, few.And(right));
  // Which joins still test pairs, the upper one first.
  const auto tested = [](const Query& query, uint64_t limit) {
    const auto& data = detail::QueryAccess::Data(query);
    detail::JoinChild root{data.input, data.plan};
    std::vector<detail::SharedProducer> none;
    detail::FilterBelowJoins(root, none);
    detail::LeaveKeysOut(root, none, kThreads, limit);
    std::vector<bool> out;
    for (const auto* join = root.input->join.get(); join; join = join->left.input->join.get()) out.push_back(join->filter.has_value());
    return out;
  };
  using Tested = std::vector<bool>;
  CHECK(tested(one, kOneKey - 1) == Tested{true} && tested(one, kOneKey) == Tested{false});
  CHECK(tested(two, kOneKey - 1) == (Tested{true, true}) && tested(two, kOneKey) == (Tested{true, false}));
  CHECK(tested(two, 2 * kOneKey - 1) == (Tested{true, false}) && tested(two, 2 * kOneKey) == (Tested{false, false}));
  CHECK(tested(both_sides, 2 * kOneKey - 1) == Tested{true} && tested(both_sides, 2 * kOneKey) == Tested{false});

  const auto sums = [&](const Query& query, const Strings& columns, uint64_t limit) {
    std::vector<Expr> values{CountRows().Alias("rows")};
    for (const auto& column : columns) values.push_back(Col(column).Sum().Alias(column));
    const auto result = query.Select(values).Collect({.memory_limit = limit});
    const auto& batch = FirstBatch(result);
    std::vector<int64_t> out;
    for (size_t i = 0; i < values.size(); ++i) out.push_back(static_cast<int64_t>(detail::CellAt(batch.schema().fields[i].type, detail::Columns(batch)[i], 0).number));
    return out;
  };
  for (const auto& [query, columns] : std::vector<std::pair<Query, Strings>>{{one, {"x", "y"}}, {two, {"x", "y", "z"}}, {both_sides, {"x", "y"}}}) {
    const auto want = sums(query, columns, 128 << 20);
    // The keys of four threads alone would take more than the least of these limits.
    for (const uint64_t limit : {uint64_t{1} << 20, kOneKey - 1, kOneKey, 2 * kOneKey - 1, 2 * kOneKey}) CHECK(sums(query, columns, limit) == want);
  }
}

// All rows have one key, and few pass. A join that looks at each pair would have 900 million of them here.
void NoPairIsTested() {
  Session session(MakeTestRuntime({4, 1, 256 << 20}), 128 << 20);
  const auto side = [&](const std::string& key, const std::string& number) { return session.Sql("SELECT 1 AS " + key + ", 'key' AS s" + key + ", range AS " + number + " FROM range(30000)"); };
  const auto a = side("k", "x"), b = side("l", "y");
  for (const auto& [type, name] : kTypes) for (const bool texts : {false, true}) {
    const auto left = Col("x").Less(Lit(int64_t{2})), right = Col("y").Less(Lit(int64_t{3}));
    const auto rows = a.Join(b, {texts ? "sk" : "k"}, {texts ? "sl" : "l"}, type, left.And(right)).Collect().num_rows();
    const uint64_t kept = 30000, want = type == JoinType::Inner ? 6 : type == JoinType::Left ? 6 + kept - 2 : type == JoinType::Right ? 6 + kept - 3 : type == JoinType::Full ? 6 + 2 * kept - 5
                        : type == JoinType::LeftSemi ? 2 : type == JoinType::LeftAnti ? kept - 2 : type == JoinType::RightSemi ? 3 : kept - 3;
    if (rows != want) throw std::runtime_error(name + ": " + std::to_string(rows) + " rows and not " + std::to_string(want));
  }
}
}  // namespace

int main() {
  Session session(MakeTestRuntime({2, 1, 64 << 20}), 32 << 20);
  RUN(TheRowsStay());
  RUN(WhereEachGoes(session));
  RUN(WhichStageTakesIt(session));
  RUN(AlsoInRecursions(session));
  RUN(TheErrorsStay(session));
  RUN(KeysNeedMemory());
  RUN(NoPairIsTested());
}
