// SPDX-License-Identifier: MIT
#include "run_test.h"
#include "runtime_factory.h"
#include "array_fixture.h"
#include "kernels_ext.h"
#include "utf8.h"
#include "quixote/error.h"
#include "quixote/query.h"
#include "quixote/sql.h"
#include "pipeline.h"
#include "query.h"
#include "sql/ast.h"
#include "sql/catalog.h"
#include "sql/planner_internal.h"
#ifdef QUIXOTE_TEST_PARQUET
#include "quixote/parquet.h"
#include "parquet/file.h"
#endif
#include "scan.h"
#include "test_platform.h"

#include <algorithm>
#include <array>
#include <chrono>
#include <cmath>
#include <condition_variable>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <mutex>
#include <numeric>
#include <optional>
#include <set>
#include <string>
#include <vector>
#include <atomic>
#include <thread>
#include "failing_new.h"

using namespace quixote;

namespace {

Table IntTable(const std::string& c0, std::vector<std::optional<int64_t>> v0) {
  Schema s{{{c0, Type::Int64, true, {}}}, {}};
  return Table::FromBatches(s, {FixtureBatch(s, {std::move(v0)})});
}

// Blocks on Next() until RequestCancel() arrives (with a 5 s safety bound), so tests
// can deterministically exercise cancellation right after query/sink registration.
struct BlockingCancelSource final : BatchSource {
  explicit BlockingCancelSource(Schema schema) : schema_(std::move(schema)) {}
  const Schema& schema() const override { return schema_; }
  std::optional<Batch> Next() override {
    std::unique_lock lock(mutex_);
    entered_ = true;
    cv_.notify_all();
    cv_.wait_for(lock, std::chrono::seconds(5), [&] { return cancelled_; });
    return std::nullopt;
  }
  void RequestCancel() noexcept override {
    {
      std::lock_guard lock(mutex_);
      cancelled_ = true;
    }
    cv_.notify_all();
  }
  void WaitEntered() {
    std::unique_lock lock(mutex_);
    CHECK(cv_.wait_for(lock, std::chrono::seconds(5), [&] { return entered_; }));
  }
  Schema schema_;
  std::mutex mutex_;
  std::condition_variable cv_;
  bool entered_ = false;
  bool cancelled_ = false;
};

Table TwoIntTable(const std::string& c0, const std::string& c1,
                  std::vector<std::optional<int64_t>> v0,
                  std::vector<std::optional<int64_t>> v1) {
  Schema s{{{c0, Type::Int64, true, {}}, {c1, Type::Int64, true, {}}}, {}};
  return Table::FromBatches(s, {FixtureBatch(s, {std::move(v0), std::move(v1)})});
}

Table IntUtf8Table(const std::string& c0, const std::string& c1,
                   std::vector<std::optional<int64_t>> v0,
                   std::vector<std::optional<std::string>> v1) {
  using namespace quixote::detail;
  Schema ints{{{c0, Type::Int64, true, {}}}, {}};
  auto int_batch = FixtureBatch(ints, {std::move(v0)});
  auto ledger = std::make_shared<MemoryLedger>();
  auto budget = std::make_shared<QueryBudget>(ledger, 1024 * 1024);
  Schema s{{{c0, Type::Int64, true, {}}, {c1, Type::Utf8, true, {}}}, {}};
  std::vector<Column> columns{Columns(int_batch)[0],
      MakeStrings(budget, v1.size(), 4, [&](size_t i) -> StringValue {
        if (!v1[i]) return std::nullopt;
        return std::string_view(*v1[i]);
      })};
  return Table::FromBatches(s, {MakeBatch(budget, s, v1.size(), columns)});
}

bool IsValid(const detail::Column& data, uint64_t index) {
  return !data.validity.size() ||
         (std::to_integer<unsigned>(data.validity.data()[index / 8]) & (1U << (index % 8))) != 0;
}

template <class T>
T Load(const detail::Column& data, uint64_t index) {
  T value;
  std::memcpy(&value, data.values.data() + index * sizeof(T), sizeof(T));
  return value;
}

std::vector<std::optional<int64_t>> IntValues(const Table& table, std::size_t column) {
  std::vector<std::optional<int64_t>> out;
  const auto id = table.schema().fields[column].type.id();
  for (const auto& batch : table.batches()) {
    const auto& data = detail::Columns(batch)[column];
    for (uint64_t r = 0; r < batch.num_rows(); ++r) {
      const auto i = data.offset + r;
      if (!IsValid(data, i)) {
        out.push_back(std::nullopt);
        continue;
      }
      switch (id) {
        case TypeId::Int8: out.push_back(Load<int8_t>(data, i)); break;
        case TypeId::Int16: out.push_back(Load<int16_t>(data, i)); break;
        case TypeId::Int32: case TypeId::Date32: out.push_back(Load<int32_t>(data, i)); break;
        case TypeId::Int64: case TypeId::Timestamp: out.push_back(Load<int64_t>(data, i)); break;
        case TypeId::UInt8: out.push_back(Load<uint8_t>(data, i)); break;
        case TypeId::UInt16: out.push_back(Load<uint16_t>(data, i)); break;
        case TypeId::UInt32: out.push_back(Load<uint32_t>(data, i)); break;
        case TypeId::UInt64: out.push_back(static_cast<int64_t>(Load<uint64_t>(data, i))); break;
        case TypeId::Decimal128: {
          const auto value = Load<__int128_t>(data, i);
          CHECK(value >= INT64_MIN && value <= INT64_MAX);
          out.push_back(static_cast<int64_t>(value));
          break;
        }
        default: CHECK(false);
      }
    }
  }
  return out;
}

std::vector<std::optional<bool>> BoolValues(const Table& table, std::size_t column) {
  CHECK(table.schema().fields[column].type == Type::Boolean);
  std::vector<std::optional<bool>> out;
  for (const auto& batch : table.batches()) {
    const auto& data = detail::Columns(batch)[column];
    for (uint64_t r = 0; r < batch.num_rows(); ++r) {
      const auto i = data.offset + r;
      if (!IsValid(data, i)) out.push_back(std::nullopt);
      else out.push_back(((std::to_integer<unsigned>(data.values.data()[i / 8]) >> (i % 8)) & 1) != 0);
    }
  }
  return out;
}

std::vector<std::optional<std::string>> StringValues(const Table& table, std::size_t column) {
  const auto id = table.schema().fields[column].type.id();
  CHECK(id == TypeId::Utf8 || id == TypeId::kLargeUtf8);
  std::vector<std::optional<std::string>> out;
  for (const auto& batch : table.batches()) {
    const auto& data = detail::Columns(batch)[column];
    for (uint64_t r = 0; r < batch.num_rows(); ++r) {
      auto value = detail::StringAt(data, r);
      if (value) out.emplace_back(std::string(*value));
      else out.push_back(std::nullopt);
    }
  }
  return out;
}

template <class Fn>
void ExpectThrows(Fn&& fn, ErrorCode expected, std::string_view substr = "") {
  try {
    fn();
    CHECK(false);
  } catch (const EngineError& e) {
    CHECK(e.code() == expected);
    if (!substr.empty()) {
      CHECK(std::string_view(e.what()).find(substr) != std::string_view::npos);
    }
  }
}


// A source whose destructor calls back into the session that owned it.
struct ReentrantSource : BatchSource {
  ReentrantSource(Session* owner, Schema s) : owner(owner), s(std::move(s)) {}
  ~ReentrantSource() override {
    try { (void)owner->Unregister("anything"); } catch (const EngineError&) { reentered_after_close = true; }
  }
  const Schema& schema() const override { return s; }
  std::optional<Batch> Next() override { return std::nullopt; }
  void RequestCancel() noexcept override {}
  Session* owner;
  Schema s;
  static inline bool reentered_after_close = false;
};

// A source whose destructor lists the session's tables (re-entering the catalog).
struct ListingSource : BatchSource {
  ListingSource(Session* owner, Schema s) : owner(owner), s(std::move(s)) {}
  ~ListingSource() override {
    FailNewAfter(-1);
    (void)owner->ListTables();
    released = true;
  }
  const Schema& schema() const override { return s; }
  std::optional<Batch> Next() override { return std::nullopt; }
  void RequestCancel() noexcept override {}
  Session* owner;
  Schema s;
  static inline bool released = false;
};

// A stream source: it yields its batch once and cannot be read again.
struct OneBatchSource : BatchSource {
  explicit OneBatchSource(Batch b) : s(b.schema()), batch(std::move(b)) {}
  const Schema& schema() const override { return s; }
  std::optional<Batch> Next() override { return std::exchange(batch, std::nullopt); }
  void RequestCancel() noexcept override {}
  Schema s;
  std::optional<Batch> batch;
};

void FailedRegistrationTests() {
  auto rt = MakeTestRuntime({1, 1, 16 << 20});
  Session s(rt, 4 << 20);
  // A registration that fails at any allocation leaves the previous object readable.
  s.RegisterTable("r", IntTable("k", {1}));
  for (int n = 0; n < 12; ++n) {
    auto replacement = s.FromTable(IntTable("k", {2}));
    bool failed = false;
    FailNewAfter(n);
    try { s.RegisterQuery("r", std::move(replacement)); } catch (const std::bad_alloc&) { failed = true; }
    FailNewAfter(-1);
    size_t listed = 0;
    for (const auto& e : s.ListTables()) listed += e.name == "r";
    CHECK(listed == 1);
    const auto value = IntValues(s.Sql("SELECT k FROM r").Collect(), 0);
    CHECK(value == (std::vector<std::optional<int64_t>>{failed ? 1 : 2}));
    if (!failed) break;
    s.RegisterTable("r", IntTable("k", {1}));
  }
  // A rejected registration releases its object after the catalog lock, so a
  // destructor that re-enters the catalog cannot deadlock.
  Schema schema{{{"x", Type::Int64, true, {}}}, {}};
  auto query = s.FromSource(std::make_shared<ListingSource>(&s, schema));
  bool failed = false;
  FailNewAfter(0);
  try { s.RegisterQuery("listing", std::move(query)); } catch (const std::bad_alloc&) { failed = true; }
  FailNewAfter(-1);
  CHECK(failed && ListingSource::released);

  // IF NOT EXISTS is decided at publication: a name created meanwhile is kept.
  s.RegisterTable("r", IntTable("k", {1}));
  auto catalog = detail::CatalogAccess::Get(s);
  CHECK(!catalog->PutObject(false, "r", detail::TableCatalogEntry{IntTable("k", {9})},
                            detail::SessionCatalog::Existing::Skip));
  CHECK(IntValues(s.Sql("SELECT k FROM r").Collect(), 0) == (std::vector<std::optional<int64_t>>{1}));
  s.Close();
}

void CatalogConsistencyTests() {
  auto rt = MakeTestRuntime({2, 1, 16 << 20});
  auto shared_db = std::make_shared<detail::DatabaseCatalog>();
  auto a = detail::CatalogAccess::MakeSession(rt, 4 << 20, shared_db);
  auto b = detail::CatalogAccess::MakeSession(rt, 4 << 20, shared_db);

  // Readers never see a name vanish or appear twice while a writer replaces it with
  // another kind (a session-owned database, where registration replaces both schemas).
  {
    Session own(rt, 4 << 20);
    own.RegisterTable("r", IntTable("k", {1}));
    std::atomic<bool> done{false};
    std::thread writer([&] {
      for (int i = 0; i < 200; ++i) {
        if (i % 2) own.RegisterTable("r", IntTable("k", {1}));
        else own.RegisterQuery("r", own.FromTable(IntTable("k", {1})));
      }
      done = true;
    });
    int reads = 0;
    while (!done || reads < 50) {
      (void)own.Sql("SELECT k FROM r");
      size_t listed = 0;
      for (const auto& e : own.ListTables()) listed += e.name == "r";
      CHECK(listed == 1);
      ++reads;
    }
    writer.join();
    own.Close();
  }

  // One statement reads one version of a shared table.
  {
    a.RegisterTable("r", IntTable("k", {1}));
    std::atomic<bool> done{false};
    std::thread writer([&] {
      for (int i = 0; i < 200; ++i) a.RegisterTable("r", IntTable("k", {i % 2 + 1}));
      done = true;
    });
    int reads = 0;
    while (!done || reads < 50) {
      CHECK(b.Sql("SELECT l.k, r.k FROM r AS l CROSS JOIN r WHERE l.k <> r.k").Collect().num_rows() == 0);
      ++reads;
    }
    writer.join();
    CHECK(a.Unregister("r"));
  }

  // Unregister removes only the visible temporary name, not the shared object it shadows.
  b.Execute("CREATE VIEW shadowed AS SELECT 7 AS v");
  a.RegisterQuery("shadowed", a.FromTable(IntTable("v", {8})));
  CHECK(IntValues(a.Sql("SELECT v FROM shadowed").Collect(), 0) == (std::vector<std::optional<int64_t>>{8}));
  CHECK(a.Unregister("shadowed"));
  CHECK(IntValues(b.Sql("SELECT v FROM shadowed").Collect(), 0) == (std::vector<std::optional<int64_t>>{7}));
  CHECK(IntValues(a.Sql("SELECT v FROM shadowed").Collect(), 0) == (std::vector<std::optional<int64_t>>{7}));

  // Close detaches every session-owned entry without allocating.
  {
    Session owned(rt, 4 << 20);
    owned.RegisterTable("t", IntTable("x", {1}));
    owned.RegisterQuery("q", owned.FromTable(IntTable("x", {2})));
    auto catalog = detail::CatalogAccess::Get(owned);
    FailNewAfter(0);
    catalog->Close();
    FailNewAfter(-1);
    CHECK(catalog->temp->Current()->empty() && catalog->database->Current()->empty());
    owned.Close();
  }
  // Objects released by Close may call back into the closed session without deadlock.
  {
    Session owned(rt, 4 << 20);
    Schema schema{{{"x", Type::Int64, true, {}}}, {}};
    owned.RegisterQuery("q", owned.FromSource(std::make_shared<ReentrantSource>(&owned, schema)));
    owned.Close();
    CHECK(ReentrantSource::reentered_after_close);
  }
}

void ParserAndDepthTests() {
  auto rt = MakeTestRuntime({1, 1, 8 << 20});
  Session s(rt, 2 << 20);

  // Line/column error diagnostics
  ExpectThrows([&] { (void)s.Sql("SELECT\n  FROM t"); }, ErrorCode::Invalid, "line 2");
  // Unterminated nested block comment
  ExpectThrows([&] { (void)s.Sql("SELECT /* outer /* inner */ 1"); }, ErrorCode::Invalid, "unterminated block comment");
  // Nested block comment succeeds
  auto t = s.Sql("SELECT /* a /* b */ c */ 42 AS v").Collect();
  CHECK(IntValues(t, 0) == (std::vector<std::optional<int64_t>>{42}));

  // Recursion depth cap (>128 nested parens)
  std::string deep(150, '(');
  deep += "1";
  deep += std::string(150, ')');
  ExpectThrows([&] { (void)s.Sql("SELECT " + deep); }, ErrorCode::Invalid, "depth");

  // Mixing ? and $1 rejected
  ExpectThrows([&] { (void)s.Sql("SELECT ? + $1"); }, ErrorCode::Invalid, "cannot mix");

  // Duplicate STRUCT field names are rejected case-insensitively, and wide STRUCT types parse linearly.
  ExpectThrows([&] { (void)s.Sql("SELECT CAST(NULL AS STRUCT(a INT, A INT))"); },
               ErrorCode::Invalid, "two fields of the struct have the name 'A'");
  std::string wide = "SELECT CAST(NULL AS STRUCT(";
  for (int i = 0; i < 2000; ++i) {
    if (i) wide += ',';
    wide += "f" + std::to_string(i) + " INT";
  }
  wide += ")) AS s";
  CHECK(s.Sql(wide).schema().fields[0].type.fields().size() == 2000);

  // Embedded NUL bytes in a text literal are escaped in its display name without altering its value.
  const std::string mixed("a\0\0b\0", 5);
  const auto q_mixed = s.FromTable(IntTable("x", {1})).Select({LitUtf8(mixed)});
  CHECK(q_mixed.schema().fields[0].name == "a\\0\\0b\\0");
  CHECK(StringValues(q_mixed.Collect(), 0) == (std::vector<std::optional<std::string>>{mixed}));
  const std::string many_nuls(4096, '\0');
  const auto q_nuls = s.FromTable(IntTable("x", {1})).Select({LitUtf8(many_nuls)});
  CHECK(q_nuls.schema().fields[0].name.size() == 8192);
  CHECK(q_nuls.schema().fields[0].name.substr(0, 4) == "\\0\\0");
}

void GroupingLimitTests() {
  // The parser rejects a GROUP BY that would expand to more than
  // sql_max_grouping_nodes expression nodes. Reaching the shipped cap copies
  // close to a million nodes, so lower it on this (the parsing) thread and reach
  // the rejection with tiny inputs. ParseStatement only parses, so no table or
  // plan is needed; the cap is checked while the grouping sets are built.
  struct CapGuard {
    size_t saved = sql::sql_max_grouping_nodes;
    explicit CapGuard(size_t v) { sql::sql_max_grouping_nodes = v; }
    ~CapGuard() { sql::sql_max_grouping_nodes = saved; }
  } cap(4096);

  auto repeat = [](std::string_view tok, int n) {
    std::string s;
    for (int i = 0; i < n; ++i) {
      if (i) s += ',';
      s += tok;
    }
    return s;
  };

  // A wide leading tuple copied into every ROLLUP set is caught by node count.
  ExpectThrows([&] {
    (void)sql::ParseStatement("SELECT 1 GROUP BY ROLLUP ((" + repeat("a", 10) + "), " + repeat("b", 100) + ")");
  }, ErrorCode::Invalid, "too many grouping keys");

  // A CUBE crossed with trailing keys copies every key into each of its sets.
  ExpectThrows([&] {
    (void)sql::ParseStatement("SELECT 1 GROUP BY CUBE (" + repeat("a", 7) + "), " + repeat("a", 40));
  }, ErrorCode::Invalid, "too many grouping keys");

  // Counting nodes, not keys: one big key copied into many ROLLUP sets is
  // caught, while the same key in a single set parses.
  const std::string big = "coalesce(" + repeat("a", 80) + ")";
  ExpectThrows([&] {
    (void)sql::ParseStatement("SELECT 1 GROUP BY ROLLUP ((" + big + "), " + repeat("a", 30) + ")");
  }, ErrorCode::Invalid, "too many grouping keys");
  (void)sql::ParseStatement("SELECT 1 GROUP BY ROLLUP ((" + big + "))");  // one set: under the cap

  // The node count resets once per statement, not once per GROUP BY clause. Each
  // 50-key ROLLUP is under the cap on its own, so each parses; only together,
  // across the subquery, do they cross it. A per-clause reset would let the whole
  // statement parse and reach a later error instead.
  const std::string inner = "SELECT 1 GROUP BY ROLLUP (" + repeat("b", 50) + ")";
  const std::string outer_keys = repeat("a", 50);
  (void)sql::ParseStatement("SELECT 1 GROUP BY ROLLUP (" + outer_keys + ")");  // one clause: under the cap
  (void)sql::ParseStatement("SELECT (" + inner + ") AS k");                    // one clause: under the cap
  ExpectThrows([&] {
    (void)sql::ParseStatement("SELECT (" + inner + ") AS k GROUP BY ROLLUP (" + outer_keys + ")");
  }, ErrorCode::Invalid, "too many grouping keys");
}

void StarExpansionLimitTests() {
  // Star expansion happens at plan time: each `*` yields one output item per visible column, and
  // stars multiply when nested views are expanded, so a small statement over wide inputs can build an
  // enormous SELECT list before binding. The planner caps the columns star expansion yields across a
  // statement; lower sql_max_expanded_columns on this (the planning) thread to reach the cap with tiny
  // inputs. Each s.Sql() plans afresh, so the count starts over for each statement.
  auto rt = MakeTestRuntime({1, 1, 8 << 20});
  Session s(rt, 2 << 20);
  struct CapGuard {
    size_t saved = sql::sql_max_expanded_columns;
    explicit CapGuard(size_t v) { sql::sql_max_expanded_columns = v; }
    ~CapGuard() { sql::sql_max_expanded_columns = saved; }
  } cap(8);

  // Under the cap: a few stars over a few columns plan and run.
  auto ok = s.Sql("SELECT *, * FROM (SELECT 1 AS a, 2 AS b, 3 AS c)").Collect();  // 2 x 3 = 6 columns
  CHECK(ok.num_rows() == 1);
  CHECK(ok.schema().fields.size() == 6);

  // Over the cap: more stars multiply the columns past it, and the statement is rejected while
  // expanding, not after allocating the whole list.
  ExpectThrows([&] {
    (void)s.Sql("SELECT *, *, * FROM (SELECT 1 AS a, 2 AS b, 3 AS c)");  // 3 x 3 = 9 > 8
  }, ErrorCode::ResourceLimit, "columns");

  // A single star over an input wider than the cap is caught too.
  ExpectThrows([&] {
    (void)s.Sql("SELECT * FROM (SELECT 1 AS a, 2 AS b, 3 AS c, 4 AS d, 5 AS e, 6 AS f, 7 AS g, 8 AS h, 9 AS i)");
  }, ErrorCode::ResourceLimit, "columns");
}

void PlanWorkLimitTests() {
  // Binding an expression visits one node for each occurrence in its tree, and so do the walks the
  // planner makes around binding (which special aggregates it has, whether it makes a series, and so on).
  // A tuple IN repeats its probe in a comparison with every item, and a simple CASE its subject in a
  // comparison with every arm, so nesting such a form builds a tree whose size doubles at each level
  // while its text grows by a constant. The planner charges a budget for the nodes a pass visits and
  // fails once it is spent, before the doubling can allocate a huge tree. Lower detail::max_plan_work on
  // this (the planning) thread to reach the limit with a shallow, quick statement. Each s.Sql() plans
  // afresh, so the budget starts over for each statement.
  auto rt = MakeTestRuntime({1, 1, 8 << 20});
  Session s(rt, 2 << 20);
  struct CapGuard {
    size_t saved = detail::max_plan_work;
    explicit CapGuard(size_t v) { detail::max_plan_work = v; }
    ~CapGuard() { detail::max_plan_work = saved; }
  } cap(4000);

  // `r` is a real column over two rows, so nothing folds the nested IN to a constant before it is bound.
  // Each level wraps the last in a tuple IN whose probe is that level, which the expansion compares to
  // both items, so the previous level's tree appears twice in this one.
  const std::string from = " FROM range(2) t(r)";
  const auto nest = [](int levels, std::string e = "r") {
    for (int i = 0; i < levels; ++i)
      e = "(CASE WHEN ((" + e + ", 1) IN ((1, 1), (2, 1))) THEN 1 ELSE 0 END)";
    return e;
  };

  // An ordinary statement, and a shallow nesting, are far under the budget: they plan and run.
  CHECK(s.Sql("SELECT r, r + 1 AS a, r * 2 AS b" + from).Collect().num_rows() == 2);
  CHECK(s.Sql("SELECT " + nest(3) + " AS x" + from).Collect().num_rows() == 2);

  // A deeper nesting doubles the tree at each level and crosses the budget. It is rejected while the
  // planner walks the shared tree, not after it has allocated an enormous one. (The depth stays well
  // under the parser's nesting limit, so this is the budget talking, not the parser.)
  ExpectThrows([&] {
    (void)s.Sql("SELECT " + nest(14) + " AS x" + from);
  }, ErrorCode::ResourceLimit, "too complex to plan");

  // A constant that cannot be folded keeps the shared tree at each level too. The planner looks at it for something to
  // fold before it binds it, which is one more walk that has to be charged.
  ExpectThrows([&] {
    (void)s.Sql("SELECT " + nest(14, "CAST('x' AS INT)") + " AS x");
  }, ErrorCode::ResourceLimit, "too complex to plan");

  // Binding is charged as well, and would end the statement above too, but only after a look that doubles with each level.
  // So this limit lies between what binding alone needs here, 388,000 units, and what both need, 501,000.
  {
    const CapGuard between_both(440'000);
    const std::string constant = "SELECT " + nest(11, "CAST('x' AS INT)") + " AS x";
    ExpectThrows([&] { (void)s.Sql(constant); }, ErrorCode::ResourceLimit, "too complex to plan");
    detail::max_plan_work = 520'000;
    (void)s.Sql(constant);  // planned, and an error only when it runs
  }

  // The budget is for the whole planning pass, not reset per expression. One shallow nesting is under it,
  // but many of them in one SELECT add up and cross it, although their text adds to it as well.
  CHECK(s.Sql("SELECT " + nest(7) + " AS x" + from).Collect().num_rows() == 2);
  std::string many = "SELECT " + nest(7) + " AS c0";
  for (int i = 1; i < 40; ++i) many += ", " + nest(7) + " AS c" + std::to_string(i);
  ExpectThrows([&] { (void)s.Sql(many + from); }, ErrorCode::ResourceLimit, "too complex to plan");

  // A BETWEEN of nested types binds its probe once but shares it in two comparisons (four with
  // SYMMETRIC), so Bind's own work stays linear while the bound tree grows. Wrapping each level's result
  // in a one-element list feeds it back as the nested probe of the next, doubling that tree each time.
  // The charge on the bound BETWEEN tree catches it even though the per-node walks above do not.
  const auto between = [](int levels) {
    std::string e = "[r > 0]";
    for (int i = 0; i < levels; ++i) e = "[" + e + " BETWEEN [false] AND [true]]";
    return e;
  };
  (void)s.Sql("SELECT (" + between(2) + ") IS NOT NULL AS x" + from);  // shallow: plans
  ExpectThrows([&] {
    (void)s.Sql("SELECT (" + between(16) + ") IS NOT NULL AS x" + from);
  }, ErrorCode::ResourceLimit, "too complex to plan");

  // A Sancho program passes on columns instead: here each line all those above it. That costs little, up to a point.
  (void)s.Execute("CREATE TABLE numbers AS SELECT 1.0::DOUBLE AS a0");
  const auto chain = [](int lines) {
    std::string program = "input numbers\n  a0 : float\n\ntable result: each row of numbers\n";
    for (int i = 1; i <= lines; ++i) program += "  a" + std::to_string(i) + " = a" + std::to_string(i - 1) + " + 1.0\n";
    return program;
  };
  CHECK(s.Sancho(chain(50)).Collect().num_rows() == 1);
  const CapGuard low(200);
  ExpectThrows([&] { (void)s.Sancho(chain(300)); }, ErrorCode::ResourceLimit, "Sancho error: the program is too large to plan");
}

// The limit above is for trees that double with each level. A large statement that only is long, or reads wide tables, has
// to be planned. Each of these fails if the limit does not grow with its text or with the expressions of an operator.
void PlanWorkAllowanceTests() {
  auto rt = MakeTestRuntime({1, 1, 32 << 20});
  Session s(rt, 8 << 20);
  const auto repeat = [](const std::string& part, int times, const std::string& between = ",") {
    std::string all = part;
    for (int i = 1; i < times; ++i) all += between + part;
    return all;
  };
  const auto nest = [](int levels, std::string e = "r") {
    for (int i = 0; i < levels; ++i) e = "(CASE WHEN ((" + e + ", 1) IN ((1, 1), (2, 1))) THEN 1 ELSE 0 END)";
    return e;
  };
  (void)s.Execute("CREATE TABLE t AS SELECT r FROM range(2) t(r)");
  (void)s.Execute("CREATE TABLE five (a INTEGER, b INTEGER, c INTEGER, d DECIMAL(9, 2), e DATE)");
  std::string columns = "r";
  for (int i = 0; i < 60; ++i) columns += ", r AS c" + std::to_string(i);
  (void)s.Execute("CREATE TABLE wide AS SELECT " + columns + " FROM t");
  const std::string pairs = repeat("(1,1)", 300);
  (void)s.Execute("CREATE VIEW listed AS SELECT r FROM t WHERE (r, r) IN (" + pairs + ")");
  struct CapGuard {
    size_t saved = detail::max_plan_work;
    explicit CapGuard(size_t v) { detail::max_plan_work = v; }
    ~CapGuard() { detail::max_plan_work = saved; }
  } cap(200);
  const auto refused = [&](const std::string& statement) {
    ExpectThrows([&] { (void)s.Sql(statement); }, ErrorCode::ResourceLimit, "too complex to plan");
  };

  // Work that comes from the text, also with parameters, and where a SELECT is planned again because of the subquery in it.
  CHECK(s.Sql("SELECT r FROM t WHERE (r, r) IN (" + pairs + ")").Collect().num_rows() == 1);
  CHECK(s.Sql("SELECT r FROM t WHERE (r, r, r) IN (" + repeat("(1,1,1)", 300) + ")").Collect().num_rows() == 1);
  const std::vector<Value> ones(600, Value::Int64(1));
  CHECK(s.Sql("SELECT r FROM t WHERE (r, r) IN (" + repeat("(?,?)", 300) + ")", ones).Collect().num_rows() == 1);
  CHECK(s.Sql("SELECT r FROM t WHERE (r, r) IN (" + pairs + ") AND (SELECT EXISTS (SELECT 1 FROM wide w WHERE w.r = t.r))").Collect().num_rows() == 1);
  CHECK(s.Execute("INSERT INTO five VALUES " + repeat("(1,1,1,1,'2024-01-01')", 300)).rows_affected == 300);
  // Each term of a chain looks for constants in all terms before it.
  std::string chains = "SELECT r";
  for (int i = 0; i < 10; ++i) chains += ", r" + repeat("+1", 300, "") + " AS c" + std::to_string(i);
  CHECK(s.Sql(chains + " FROM t").schema().fields.size() == 11);
  // The text of a view counts each time that it is used, and that of a statement does not hold it.
  CHECK(s.Sql("SELECT count(*) AS n FROM listed a, listed b, listed c, listed d, listed e").Collect().num_rows() == 1);

  // Work that comes from the columns of the tables.
  std::string joins = "SELECT * FROM wide w0";
  for (int i = 1; i <= 10; ++i) joins += " LEFT JOIN wide w" + std::to_string(i) + " ON w" + std::to_string(i) + ".r = w0.r";
  CHECK(s.Sql(joins).schema().fields.size() == 11 * 61);
  std::string sums;
  for (int i = 10; i < 40; ++i) sums += ", sum(c" + std::to_string(i) + ")";
  CHECK(s.Sql("SELECT c0, c1, c2, c3, c4, c5" + sums + " FROM wide GROUP BY CUBE (c0, c1, c2, c3, c4, c5)").schema().fields.size() == 36);

  // An allowance ends with its operator. That of the 121 columns of the join is mostly left, and the condition above them
  // is bound next. It has some 1,900 units and needs more. With what the join has left it would have enough.
  CHECK(s.Sql("SELECT r FROM wide WHERE " + nest(3) + " = 1").Collect().num_rows() == 1);
  refused("SELECT a.r FROM wide a JOIN wide b USING (r) WHERE " + nest(6, "a.r") + " = 1");
  refused("SELECT r FROM wide WHERE " + nest(7) + " = 1");
  // Nor does a long text around it help an expression that doubles with each level.
  refused("SELECT r FROM t WHERE (r, r) IN (" + pairs + ") OR " + nest(14) + " = 1");
}

void NestedTypeLimitTests() {
  // Nested types share their child descriptors by reference, so doubling a struct at each level reaches
  // millions of expanded fields while staying well under the depth limit of 32. Type construction caps both
  // the expanded field count and the expanded name/metadata bytes.
  Type shared = Type::Int64;
  for (int i = 0; i < 15; ++i) shared = Type::Struct({{"a", shared}, {"b", shared}});
  CHECK(Type::List(shared).is_list());
  ExpectThrows([&] {
    (void)Type::Struct({{"a", shared}, {"b", shared}});
  }, ErrorCode::ResourceLimit, "fields");

  Type long_names = Type::Struct({{std::string(32 << 10, 'n'), Type::Int64}});
  for (int i = 0; i < 8; ++i) long_names = Type::Struct({{"a", long_names}, {"b", long_names}});
  ExpectThrows([&] {
    (void)Type::Struct({{"a", long_names}, {"b", long_names}});
  }, ErrorCode::ResourceLimit, "size limit");

  ExpectThrows([&] {
    Type meta = Type::Struct({Field{"m", Type::Int64, true, Metadata(1024, {"", ""})}});
    for (int i = 0; i < 10; ++i) meta = Type::Struct({{"a", meta}, {"b", meta}});
  }, ErrorCode::ResourceLimit, "size limit");

  // The same check stops chained CTEs that double a struct before DESCRIBE or result collection can walk it.
  auto rt = MakeTestRuntime({1, 1, 8 << 20});
  Session s(rt, 2 << 20);
  const auto chain = [](int levels, int fanout) {
    std::string sql = "WITH t0 AS (SELECT 1 AS x)";
    for (int i = 1; i <= levels; ++i) {
      sql += ", t" + std::to_string(i) + " AS (SELECT struct_pack(";
      for (int f = 0; f < fanout; ++f) {
        if (f) sql += ", ";
        sql += "f" + std::to_string(f) + " := x";
      }
      sql += ") AS x FROM t" + std::to_string(i - 1) + ")";
    }
    return sql + " SELECT x FROM t" + std::to_string(levels);
  };
  CHECK(s.Sql("DESCRIBE " + chain(4, 2)).Collect().num_rows() == 1);
  CHECK(s.Sql(chain(4, 2) + " LIMIT 0").Collect().num_rows() == 0);
  ExpectThrows([&] { (void)s.Sql("DESCRIBE " + chain(16, 2)); }, ErrorCode::ResourceLimit, "fields");
  ExpectThrows([&] { (void)s.Sql(chain(9, 4) + " LIMIT 0"); }, ErrorCode::ResourceLimit, "fields");
}
void ExpressionsAndTypedNullTests() {
  auto rt = MakeTestRuntime({1, 1, 8 << 20});
  Session s(rt, 2 << 20);

  // SELECT without FROM, VALUES, CAST / ::, CASE, TypedNull
  auto t1 = s.Sql("SELECT 1 + 2 AS a, 'hi'::varchar AS b, lower(NULL) AS c, coalesce(NULL, 'ok') AS d").Collect();
  CHECK(t1.num_rows() == 1);
  CHECK(IntValues(t1, 0) == (std::vector<std::optional<int64_t>>{3}));
  CHECK(StringValues(t1, 1) == (std::vector<std::optional<std::string>>{"hi"}));
  CHECK(StringValues(t1, 2) == (std::vector<std::optional<std::string>>{std::nullopt}));
  CHECK(StringValues(t1, 3) == (std::vector<std::optional<std::string>>{"ok"}));

  // CAST(NULL AS VARCHAR) with GROUP BY NULL
  auto t2 = s.Sql("SELECT CAST(NULL AS VARCHAR) AS k, COUNT(*) AS n FROM (VALUES (1), (2)) AS v(x) GROUP BY NULL").Collect();
  CHECK(t2.num_rows() == 1);
  CHECK(StringValues(t2, 0) == (std::vector<std::optional<std::string>>{std::nullopt}));
  CHECK(IntValues(t2, 1) == (std::vector<std::optional<int64_t>>{2}));

  // Implicit global grouping with HAVING and no aggregates on empty input
  s.RegisterTable("empty_t", IntTable("x", {}));
  auto t3 = s.Sql("SELECT 1 AS a FROM empty_t HAVING 1 = 1").Collect();
  CHECK(IntValues(t3, 0) == (std::vector<std::optional<int64_t>>{1}));
  auto t4 = s.Sql("SELECT 1 AS a FROM empty_t HAVING 1 = 2").Collect();
  CHECK(t4.num_rows() == 0);

  // BETWEEN (normal, SYMMETRIC, NOT, 3VL) and IN (list & expressions)
  s.RegisterTable("nums", IntTable("x", {1, 5, 10, std::nullopt}));
  auto tb = s.Sql(
      "SELECT x, x BETWEEN 1 AND 5 AS b1, x BETWEEN SYMMETRIC 5 AND 1 AS b2, "
      "x BETWEEN NULL AND 5 AS b3, x IN (1, x + 4) AS i1, x NOT IN (1, NULL) AS i2 "
      "FROM nums ORDER BY x").Collect();
  CHECK(IntValues(tb, 0) == (std::vector<std::optional<int64_t>>{1, 5, 10, std::nullopt}));
  CHECK(BoolValues(tb, 1) == (std::vector<std::optional<bool>>{true, true, false, std::nullopt}));
  CHECK(BoolValues(tb, 2) == (std::vector<std::optional<bool>>{true, true, false, std::nullopt}));
  // 10 BETWEEN NULL AND 5 -> NULL AND FALSE -> FALSE! 1 BETWEEN NULL AND 5 -> NULL AND TRUE -> NULL!
  CHECK(BoolValues(tb, 3) == (std::vector<std::optional<bool>>{std::nullopt, std::nullopt, false, std::nullopt}));
  // x IN (1, x + 4): for 1 -> true, 5 -> false, 10 -> false, NULL -> NULL
  CHECK(BoolValues(tb, 4) == (std::vector<std::optional<bool>>{true, false, false, std::nullopt}));
  // x NOT IN (1, NULL): for 1 -> false, 5 -> NULL, 10 -> NULL, NULL -> NULL
  CHECK(BoolValues(tb, 5) == (std::vector<std::optional<bool>>{false, std::nullopt, std::nullopt, std::nullopt}));

  // 28x nested CASE + BETWEEN does not blow up AST/expression tree size!
  std::string expr = "x";
  for (int i = 0; i < 28; ++i) {
    expr = "CASE WHEN (" + expr + ") BETWEEN 0 AND 100 THEN 1 ELSE 0 END";
  }
  auto t_deep = s.Sql("SELECT " + expr + " AS v FROM nums WHERE x = 5").Collect();
  CHECK(IntValues(t_deep, 0) == (std::vector<std::optional<int64_t>>{1}));

  // CONCAT ignores NULL while || propagates NULL
  auto tc = s.Sql("SELECT concat('a', NULL, 'b') AS c1, 'a' || NULL || 'b' AS c2").Collect();
  CHECK(StringValues(tc, 0) == (std::vector<std::optional<std::string>>{"ab"}));
  CHECK(StringValues(tc, 1) == (std::vector<std::optional<std::string>>{std::nullopt}));

  // LIKE with ESCAPE and ILIKE
  s.RegisterTable("strs", IntUtf8Table("id", "s", {1, 2, 3}, {"100%", "1000", "AbC"}));
  auto tl = s.Sql("SELECT id FROM strs WHERE s LIKE '100!%' ESCAPE '!' OR s ILIKE 'abc' ORDER BY id").Collect();
  CHECK(IntValues(tl, 0) == (std::vector<std::optional<int64_t>>{1, 3}));

  // Case-colliding columns A and a rejected as ambiguous unqualified
  Schema collide{{{"A", Type::Int64, true, {}}, {"a", Type::Int64, true, {}}}, {}};
  s.RegisterTable("col_t", Table::FromBatches(collide, {FixtureBatch(collide, {{1}, {2}})}));
  ExpectThrows([&] { (void)s.Sql("SELECT a FROM col_t"); }, ErrorCode::Invalid, "ambiguous");
}

// Maps of vectors that stand beside each other, of two lists, and as the arms of a CASE.
void MapLiteralTests() {
  Session s(MakeTestRuntime({2, 1, 64 << 20}), 48 << 20);
  const auto rows = [&](const std::string& sql) { return s.Sql(sql).Collect().num_rows(); };
  const std::string t = " FROM range(300) t(r)";
  CHECK(rows("SELECT 1 FROM (SELECT r, MAP {'a': r, 'b' || r: NULL, 'c': 7} AS m" + t +
             ") q WHERE m['a'] = r AND m['b' || r] IS NULL AND m['c'] = 7 AND cardinality(m) = 3") == 300);
  CHECK(rows("SELECT 1 FROM (SELECT r, MAP([r, r + 1, -1], ['x', NULL, 'long enough for the heap ' || r]) AS m" + t +
             " WHERE r % 3 = 1) q WHERE m[r] = 'x' AND m[r + 1] IS NULL AND m[-1] LIKE '%' || r") == 100);
  CHECK(rows("SELECT 1 FROM (SELECT r, CASE WHEN r % 2 = 0 THEN MAP {r: 'even'} ELSE MAP {} END AS m" + t + ") q WHERE map_keys(m) = [r]") == 150);
  CHECK(rows("SELECT 1" + t + " WHERE MAP {1: 'one', 299: 'last'}[r] IS NOT NULL") == 2);
  // Many keys are sorted to find equal ones.
  std::string keys = "[r";
  for (int i = 1; i < 40; ++i) keys += ", r + " + std::to_string(i * 7 % 40);
  CHECK(rows("SELECT 1 FROM (SELECT r, MAP(" + keys + "], " + keys + "]) AS m" + t + ") q WHERE m[r + 39] = r + 39") == 300);
  ExpectThrows([&] { rows("SELECT MAP(" + keys + ", r], " + keys + ", 0]) AS m" + t); }, ErrorCode::Invalid, "the keys of a map must be different");
  ExpectThrows([&] { rows("SELECT MAP {CASE WHEN r <> 7 THEN r END: 1} AS m" + t); }, ErrorCode::Invalid, "a key of a map cannot be NULL");
}

void DecorrelationEdgeCaseTests() {
  auto rt = MakeTestRuntime({2, 1, 16 << 20});
  Session s(rt, 4 << 20);

  s.RegisterTable("users", IntTable("id", {1, 2, 3, std::nullopt}));
  s.RegisterTable("items", TwoIntTable("uid", "val", {1, 1, 2}, {10, 20, 5}));
  s.RegisterTable("empty_sub", IntTable("y", {}));
  s.RegisterTable("null_sub", IntTable("y", {1, std::nullopt}));
  s.RegisterTable("clean_sub", IntTable("y", {1, 2}));

  // 1. Uncorrelated NOT IN:
  // (a) Empty inner: NULL NOT IN (empty) MUST be TRUE (all 4 rows survive!)
  auto ni_empty = s.Sql("SELECT id FROM users WHERE id NOT IN (SELECT y FROM empty_sub) ORDER BY id").Collect();
  CHECK(IntValues(ni_empty, 0) == (std::vector<std::optional<int64_t>>{1, 2, 3, std::nullopt}));

  // (b) Inner containing NULL: 0 rows survive!
  auto ni_null = s.Sql("SELECT id FROM users WHERE id NOT IN (SELECT y FROM null_sub)").Collect();
  CHECK(ni_null.num_rows() == 0);

  // (c) Clean non-empty inner {1, 2}: only 3 survives (NULL probe dropped!)
  auto ni_clean = s.Sql("SELECT id FROM users WHERE id NOT IN (SELECT y FROM clean_sub) ORDER BY id").Collect();
  CHECK(IntValues(ni_clean, 0) == (std::vector<std::optional<int64_t>>{3}));

  // 2. Correlated NOT IN with empty group, NULL-bearing group, and normal group!
  // outer: (g=1, x=NULL), (g=2, x=9), (g=3, x=9), (g=3, x=1), (g=3, x=NULL)
  // inner: (g=2, y=NULL), (g=3, y=1)
  // Expected:
  //   g=1: group is empty -> (1, NULL) SURVIVES!
  //   g=2: group has NULL -> (2, 9) DROPPED!
  //   g=3: group is {1} -> (3, 9) SURVIVES, (3, 1) DROPPED, (3, NULL) DROPPED!
  s.RegisterTable("c_outer", TwoIntTable("g", "x", {1, 2, 3, 3, 3}, {std::nullopt, 9, 9, 1, std::nullopt}));
  s.RegisterTable("c_inner", TwoIntTable("g", "y", {2, 3}, {std::nullopt, 1}));
  auto cni = s.Sql(
      "SELECT g, x FROM c_outer o WHERE o.x NOT IN (SELECT i.y FROM c_inner i WHERE i.g = o.g) ORDER BY g, x").Collect();
  CHECK(IntValues(cni, 0) == (std::vector<std::optional<int64_t>>{1, 3}));
  CHECK(IntValues(cni, 1) == (std::vector<std::optional<int64_t>>{std::nullopt, 9}));

  // 3. Correlated scalar aggregate COUNT bug:
  // COUNT(*) + 1 for absent user 3 & NULL user MUST be 1; COALESCE(SUM(val), 7) MUST be 7!
  auto cagg = s.Sql(
      "SELECT id, "
      "  (SELECT COUNT(*) + 1 FROM items WHERE items.uid = users.id) AS c1, "
      "  (SELECT COALESCE(SUM(val), 7) FROM items WHERE items.uid = users.id) AS s1 "
      "FROM users ORDER BY id").Collect();
  CHECK(IntValues(cagg, 0) == (std::vector<std::optional<int64_t>>{1, 2, 3, std::nullopt}));
  CHECK(IntValues(cagg, 1) == (std::vector<std::optional<int64_t>>{3, 2, 1, 1}));
  CHECK(IntValues(cagg, 2) == (std::vector<std::optional<int64_t>>{30, 5, 7, 7}));

  // 4. Correlated scalar aggregate with HAVING:
  // HAVING COUNT(*) > 1 -> uid=1 has 2 rows (30), uid=2 has 1 row (NULL), uid=3 absent (NULL)
  auto chav = s.Sql(
      "SELECT id, (SELECT SUM(val) FROM items WHERE items.uid = users.id HAVING COUNT(*) > 1) AS s "
      "FROM users ORDER BY id").Collect();
  CHECK(IntValues(chav, 1) == (std::vector<std::optional<int64_t>>{30, std::nullopt, std::nullopt, std::nullopt}));

  // 5. Correlated non-aggregate scalar subquery:
  // items has duplicate uid=1 (2 rows), unique uid=2 (1 row), missing uid=3 (0 rows).
  // Querying only users with id >= 2 MUST SUCCEED (unrequested uid=1 duplicate does not throw!).
  auto cscalar_ok = s.Sql(
      "SELECT id, (SELECT val FROM items WHERE items.uid = users.id) AS v "
      "FROM users WHERE id >= 2 ORDER BY id").Collect();
  CHECK(IntValues(cscalar_ok, 0) == (std::vector<std::optional<int64_t>>{2, 3}));
  CHECK(IntValues(cscalar_ok, 1) == (std::vector<std::optional<int64_t>>{5, std::nullopt}));

  // Querying uid=1 (which has 2 matching rows) MUST throw runtime error!
  ExpectThrows([&] {
    (void)s.Sql("SELECT id, (SELECT val FROM items WHERE items.uid = users.id) AS v FROM users WHERE id = 1").Collect();
  }, ErrorCode::Invalid, "more than one row");

  // 6. Uncorrelated scalar subquery: 0 rows -> NULL, 2 rows -> runtime error
  auto usq0 = s.Sql("SELECT (SELECT y FROM empty_sub) AS v").Collect();
  CHECK(IntValues(usq0, 0) == (std::vector<std::optional<int64_t>>{std::nullopt}));
  ExpectThrows([&] {
    (void)s.Sql("SELECT (SELECT y FROM clean_sub) AS v").Collect();
  }, ErrorCode::Invalid, "more than one row");

  // 7. EXISTS, IN and scalar subqueries inside OR/CASE.
  auto or_ex = s.Sql(
      "SELECT id FROM users WHERE id = 3 OR EXISTS (SELECT 1 FROM items WHERE items.uid = users.id) ORDER BY id")
      .Collect();
  CHECK(IntValues(or_ex, 0) == (std::vector<std::optional<int64_t>>{1, 2, 3}));
  auto or_scalar = s.Sql(
      "SELECT id FROM users WHERE id = 3 OR (SELECT COUNT(*) FROM items WHERE items.uid = users.id) > 1 ORDER BY id")
      .Collect();
  CHECK(IntValues(or_scalar, 0) == (std::vector<std::optional<int64_t>>{1, 3}));
  // 8. Parameter inference and execution through mark subqueries (IN and correlated residual EXISTS).
  {
    auto stmt = sql::ParseStatement(
        "SELECT id FROM users WHERE id = $1 OR id IN (SELECT y FROM clean_sub WHERE y > $2) ORDER BY id");
    auto inf = sql::InferParameterTypes(s, stmt);
    CHECK(inf.size() == 2 && inf[0] == Type::Int64 && inf[1] == Type::Int64);
    sql::BoundParam p1{.type = Type::Int64, .is_null = false, .int_val = 3};
    sql::BoundParam p2{.type = Type::Int64, .is_null = false, .int_val = 1};
    auto res = sql::PlanStatement(s, stmt, {}, {p1, p2}).Collect();
    CHECK(IntValues(res, 0) == (std::vector<std::optional<int64_t>>{2, 3}));
  }
  {
    // A scalar subquery inside OR gives a parameter its type.
    auto stmt = sql::ParseStatement(
        "SELECT id FROM users WHERE id = $1 OR (id > 1 AND (SELECT y FROM clean_sub WHERE y = 2) = $2) ORDER BY id");
    auto inf = sql::InferParameterTypes(s, stmt);
    CHECK(inf.size() == 2 && inf[0] == Type::Int64 && inf[1] == Type::Int64);
    sql::BoundParam p1{.type = Type::Int64, .is_null = false, .int_val = 1};
    sql::BoundParam p2{.type = Type::Int64, .is_null = false, .int_val = 2};
    auto res = sql::PlanStatement(s, stmt, {}, {p1, p2}).Collect();
    CHECK(IntValues(res, 0) == (std::vector<std::optional<int64_t>>{1, 2, 3}));
  }
  {
    auto stmt = sql::ParseStatement(
        "SELECT id FROM users WHERE id = $1 "
        "OR EXISTS (SELECT 1 FROM items WHERE items.uid = users.id AND items.val > users.id + $2) ORDER BY id");
    auto inf = sql::InferParameterTypes(s, stmt);
    CHECK(inf.size() == 2 && inf[0] == Type::Int64 && inf[1] == Type::Int64);
    sql::BoundParam p1{.type = Type::Int64, .is_null = false, .int_val = 3};
    sql::BoundParam p2{.type = Type::Int64, .is_null = false, .int_val = 15};
    auto planned = sql::PlanStatement(s, stmt, {}, {p1, p2});
    CHECK(planned.Explain().find("window") != std::string::npos);
    auto res = planned.Collect();
    CHECK(IntValues(res, 0) == (std::vector<std::optional<int64_t>>{1, 3}));
  }
  {
    // A parameter inside a subquery that is planned for the outer values it reads.
    auto stmt = sql::ParseStatement(
        "SELECT id FROM users WHERE (SELECT SUM(val) FROM items WHERE items.uid < users.id AND items.val > $1) = $2 "
        "ORDER BY id");
    auto inf = sql::InferParameterTypes(s, stmt);
    CHECK(inf.size() == 2 && inf[0] == Type::Int64 && inf[1] == Type::Int64);
    sql::BoundParam p1{.type = Type::Int64, .is_null = false, .int_val = 1};
    sql::BoundParam p2{.type = Type::Int64, .is_null = false, .int_val = 30};
    auto res = sql::PlanStatement(s, stmt, {}, {p1, p2}).Collect();
    CHECK(IntValues(res, 0) == (std::vector<std::optional<int64_t>>{2}));
  }
  {
    auto stmt = sql::ParseStatement(
        "SELECT id FROM users WHERE id = $1 "
        "OR id NOT IN (SELECT items.val FROM items WHERE items.uid = users.id AND items.val > users.id + $2) ORDER BY id");
    auto inf = sql::InferParameterTypes(s, stmt);
    CHECK(inf.size() == 2 && inf[0] == Type::Int64 && inf[1] == Type::Int64);
    sql::BoundParam p1{.type = Type::Int64, .is_null = false, .int_val = 3};
    sql::BoundParam p2{.type = Type::Int64, .is_null = false, .int_val = 15};
    auto planned = sql::PlanStatement(s, stmt, {}, {p1, p2});
    CHECK(planned.Explain().find("window") != std::string::npos);
    auto res = planned.Collect();
    CHECK(IntValues(res, 0) == (std::vector<std::optional<int64_t>>{1, 2, 3, std::nullopt}));
  }

  // 9. Quantified ANY/ALL subqueries with prepared parameters.
  {
    auto stmt = sql::ParseStatement(
        "SELECT id FROM users WHERE id > ALL (SELECT y FROM clean_sub WHERE y > $1) ORDER BY id");
    auto inf = sql::InferParameterTypes(s, stmt);
    CHECK(inf.size() == 1 && inf[0] == Type::Int64);
    sql::BoundParam p1{.type = Type::Int64, .is_null = false, .int_val = 1};
    auto res1 = sql::PlanStatement(s, stmt, {}, {p1}).Collect();
    CHECK(IntValues(res1, 0) == (std::vector<std::optional<int64_t>>{3}));
    // Binding $1 = 2 empties the subquery, so > ALL becomes TRUE for every row including NULL.
    sql::BoundParam p2{.type = Type::Int64, .is_null = false, .int_val = 2};
    auto res2 = sql::PlanStatement(s, stmt, {}, {p2}).Collect();
    CHECK(IntValues(res2, 0) == (std::vector<std::optional<int64_t>>{1, 2, 3, std::nullopt}));
  }
  {
    auto stmt = sql::ParseStatement(
        "SELECT id FROM users WHERE id < ANY (SELECT items.val FROM items WHERE items.uid = users.id AND items.val > users.id + $1) ORDER BY id");
    auto inf = sql::InferParameterTypes(s, stmt);
    CHECK(inf.size() == 1 && inf[0] == Type::Int64);
    sql::BoundParam p1{.type = Type::Int64, .is_null = false, .int_val = 2};
    auto res = sql::PlanStatement(s, stmt, {}, {p1}).Collect();
    CHECK(IntValues(res, 0) == (std::vector<std::optional<int64_t>>{1, 2}));
  }
  // 10. Tuple IN subquery with prepared parameters.
  {
    auto stmt = sql::ParseStatement(
        "SELECT id FROM users WHERE (id, id * 10) IN (SELECT uid, val FROM items WHERE val >= $1) ORDER BY id");
    auto inf = sql::InferParameterTypes(s, stmt);
    CHECK(inf.size() == 1 && inf[0] == Type::Int64);
    sql::BoundParam p1{.type = Type::Int64, .is_null = false, .int_val = 10};
    auto res1 = sql::PlanStatement(s, stmt, {}, {p1}).Collect();
    CHECK(IntValues(res1, 0) == (std::vector<std::optional<int64_t>>{1}));
    sql::BoundParam p2{.type = Type::Int64, .is_null = false, .int_val = 20};
    auto res2 = sql::PlanStatement(s, stmt, {}, {p2}).Collect();
    CHECK(res2.num_rows() == 0);
  }

  // 9. Correlated tuple NOT IN with prepared parameter in residual (exercises row-id mark path).
  {
    auto stmt = sql::ParseStatement(
        "SELECT g, x FROM c_outer o "
        "WHERE (o.g, o.x) NOT IN (SELECT i.g, i.y FROM c_inner i WHERE i.g = o.g AND (i.y IS NULL OR i.y >= $1)) "
        "ORDER BY g, x");
    auto inf = sql::InferParameterTypes(s, stmt);
    CHECK(inf.size() == 1 && inf[0] == Type::Int64);
    sql::BoundParam p1{.type = Type::Int64, .is_null = false, .int_val = 1};
    auto plan1 = sql::PlanStatement(s, stmt, {}, {p1});
    CHECK(plan1.Explain().find("window") != std::string::npos);
    auto res1 = plan1.Collect();
    CHECK(IntValues(res1, 0) == (std::vector<std::optional<int64_t>>{1, 3}));
    CHECK(IntValues(res1, 1) == (std::vector<std::optional<int64_t>>{std::nullopt, 9}));
    sql::BoundParam p2{.type = Type::Int64, .is_null = false, .int_val = 2};
    auto res2 = sql::PlanStatement(s, stmt, {}, {p2}).Collect();
    CHECK(IntValues(res2, 0) == (std::vector<std::optional<int64_t>>{1, 3, 3, 3}));
    CHECK(IntValues(res2, 1) == (std::vector<std::optional<int64_t>>{std::nullopt, 1, 9, std::nullopt}));
  }
}

void JoinsPushdownAndCteTests() {
  auto rt = MakeTestRuntime({2, 1, 16 << 20});
  Session s(rt, 4 << 20);

  s.RegisterTable("a", TwoIntTable("k", "av", {1, 2, 3}, {10, 20, 30}));
  s.RegisterTable("b", TwoIntTable("k", "bv", {1, 2, 4}, {100, -5, 400}));

  // LEFT JOIN with RHS-only ON predicate (TPC-H Q13 pattern): k=2 has bv=-5 so filtered out of RHS, k=2 preserved with NULL!
  auto lj = s.Sql("SELECT a.k, b.bv FROM a LEFT JOIN b ON a.k = b.k AND b.bv > 0 ORDER BY a.k").Collect();
  CHECK(IntValues(lj, 0) == (std::vector<std::optional<int64_t>>{1, 2, 3}));
  CHECK(IntValues(lj, 1) == (std::vector<std::optional<int64_t>>{100, std::nullopt, std::nullopt}));

  // LEFT JOIN with WHERE b.k IS NULL MUST NOT push WHERE below LEFT JOIN!
  auto lanti = s.Sql("SELECT a.k FROM a LEFT JOIN b ON a.k = b.k WHERE b.k IS NULL ORDER BY a.k").Collect();
  CHECK(IntValues(lanti, 0) == (std::vector<std::optional<int64_t>>{3}));

  // FULL OUTER JOIN USING (k): coalesces k and returns (k, av, bv) for SELECT *
  auto fj = s.Sql("SELECT * FROM a FULL OUTER JOIN b USING (k) ORDER BY k").Collect();
  CHECK(fj.schema().fields.size() == 3);
  CHECK(fj.schema().fields[0].name == "k");
  CHECK(IntValues(fj, 0) == (std::vector<std::optional<int64_t>>{1, 2, 3, 4}));
  CHECK(IntValues(fj, 1) == (std::vector<std::optional<int64_t>>{10, 20, 30, std::nullopt}));
  CHECK(IntValues(fj, 2) == (std::vector<std::optional<int64_t>>{100, -5, std::nullopt, 400}));

  // Q19 common-equality extraction across OR arms: plan MUST use keyed Inner join, NOT Cross!
  auto q19_like = s.Sql(
      "SELECT a.k, b.bv FROM a, b "
      "WHERE (a.k = b.k AND a.av = 10) OR (a.k = b.k AND a.av = 20) ORDER BY a.k");
  const std::string plan_text = q19_like.Explain();
  CHECK(plan_text.find("cross join") == std::string::npos);
  CHECK(plan_text.find("inner join") != std::string::npos);
  auto q19_res = q19_like.Collect();
  CHECK(IntValues(q19_res, 0) == (std::vector<std::optional<int64_t>>{1, 2}));

  // Q15 CTE sharing + GROUP BY SELECT alias
  auto q15_like = s.Sql(
      "WITH rev AS (SELECT k AS grp, SUM(av) AS total FROM a GROUP BY grp) "
      "SELECT grp, total FROM rev WHERE total = (SELECT MAX(total) FROM rev)").Collect();
  CHECK(IntValues(q15_like, 0) == (std::vector<std::optional<int64_t>>{3}));
  CHECK(IntValues(q15_like, 1) == (std::vector<std::optional<int64_t>>{30}));

  // ORDER BY NULLS LAST default for both ASC and DESC, explicit NULLS FIRST overrides
  s.RegisterTable("ord_t", IntTable("x", {2, std::nullopt, 1}));
  CHECK(IntValues(s.Sql("SELECT x FROM ord_t ORDER BY x ASC").Collect(), 0) ==
        (std::vector<std::optional<int64_t>>{1, 2, std::nullopt}));
  CHECK(IntValues(s.Sql("SELECT x FROM ord_t ORDER BY x DESC").Collect(), 0) ==
        (std::vector<std::optional<int64_t>>{2, 1, std::nullopt}));
  CHECK(IntValues(s.Sql("SELECT x FROM ord_t ORDER BY x DESC NULLS FIRST").Collect(), 0) ==
        (std::vector<std::optional<int64_t>>{std::nullopt, 2, 1}));

  // Window functions + FILTER (WHERE ...) + Set operations
  auto win = s.Sql(
      "SELECT k, av, ROW_NUMBER() OVER (ORDER BY av DESC) AS rn, "
      "LAG(av, 1, 0) OVER (ORDER BY k) AS prev_av FROM a ORDER BY k").Collect();
  CHECK(IntValues(win, 2) == (std::vector<std::optional<int64_t>>{3, 2, 1}));
  CHECK(IntValues(win, 3) == (std::vector<std::optional<int64_t>>{0, 10, 20}));

  auto flt = s.Sql(
      "SELECT COUNT(*) FILTER (WHERE av >= 20) AS hi, SUM(av) FILTER (WHERE av < 30) AS lo FROM a").Collect();
  CHECK(IntValues(flt, 0) == (std::vector<std::optional<int64_t>>{2}));
  CHECK(IntValues(flt, 1) == (std::vector<std::optional<int64_t>>{30}));

  auto uni = s.Sql("SELECT k FROM a UNION SELECT k FROM b ORDER BY k").Collect();
  CHECK(IntValues(uni, 0) == (std::vector<std::optional<int64_t>>{1, 2, 3, 4}));
  auto inter = s.Sql("SELECT k FROM a INTERSECT SELECT k FROM b ORDER BY k").Collect();
  CHECK(IntValues(inter, 0) == (std::vector<std::optional<int64_t>>{1, 2}));
  auto exc = s.Sql("SELECT k FROM a EXCEPT SELECT k FROM b ORDER BY k").Collect();
  CHECK(IntValues(exc, 0) == (std::vector<std::optional<int64_t>>{3}));
}

// Threads divide a series into parts of 131,072 rows.
void SeriesTests() {
  Session s(MakeTestRuntime({4, 1, 64 << 20}), 48 << 20);
  const auto rows = [&](const std::string& sql) { return s.Sql(sql).Collect().num_rows(); };
  for (int n : {0, 1, 131071, 131072, 131073, 700000}) {
    const auto series = "range(" + std::to_string(n) + ") r";
    CHECK(rows("SELECT * FROM " + series) == n);
    CHECK(rows("SELECT * FROM " + series + " WHERE r % 7 = 3") == (n + 3) / 7);
    const auto sum = std::to_string(int64_t{n} * (n - 1) / 2);
    CHECK(rows("SELECT 1 FROM (SELECT coalesce(sum(r), 0) AS a, count(*) AS c FROM " + series + ") q WHERE a = " + sum +
               " AND c = " + std::to_string(n)) == 1);
  }
  CHECK(rows("SELECT * FROM range(1000000000000) LIMIT 5") == 5);
  CHECK(rows("SELECT * FROM range(300000) a JOIN generate_series(299999, 0, -3) b ON a.a = b.b") == 100000);
  // The next value after the last one would not fit the type.
  const auto ends = [&](const std::string& arguments, const std::string& last) {
    CHECK(rows("SELECT 1 FROM (SELECT count(*) AS c, min(n) AS a, max(n) AS b FROM generate_series(" + arguments +
               ") n) q WHERE c = 300001 AND (a = " + last + " OR b = " + last + ")") == 1);
  };
  ends("9223372036854475807, 9223372036854775807", "9223372036854775807");
  ends("-9223372036854475807 - 1, -9223372036854775807 - 1, -1", "-9223372036854775807 - 1");
  ends("9223372036852675805, 9223372036854775807, 7", "9223372036854775805");
  // Threads start their parts of a series of months at values that the planner found.
  CHECK(rows("SELECT 1 FROM (SELECT count(*) AS c, count(DISTINCT CAST(d AS DATE)) AS k, min(d) AS a, max(d) AS b FROM "
             "generate_series(DATE '0001-01-31', DATE '29999-12-31', INTERVAL 1 MONTH) t(d)) q WHERE c = 359988 AND k = c "
             "AND a = DATE '0001-01-31' AND b = DATE '29999-12-28'") == 1);
  // As lists: of a column with nulls, beside others, after a filter, and in steps of months.
  CHECK(rows("SELECT 1 FROM (SELECT count(x) AS c, sum(x) AS s FROM (SELECT unnest(range(CASE WHEN r % 5 > 0 THEN r END)) AS x "
             "FROM range(200) t(r) WHERE r % 3 = 1)) q WHERE c = 5400 AND s = 359586") == 1);
  CHECK(rows("SELECT 1 FROM (SELECT r, [generate_series(r, -r, -2), range(3)] AS l FROM range(100) t(r)) q "
             "WHERE len(l[1]) = r + 1 AND l[1][-1] = -r AND l[2] = [0, 1, 2]") == 100);

  // 160 MB of numbers pass through 8 MiB, because no more than a batch per thread exists.
  Session small(MakeTestRuntime({4, 1, 16 << 20}), 8 << 20);
  CHECK(small.Sql("SELECT 1 FROM (SELECT count(*) AS c FROM range(20000000) r WHERE r % 2 = 0) q WHERE c = 10000000")
            .Collect().num_rows() == 1);
  // These would run for hours, so they can only end because they are cancelled.
  for (const auto* sql : {"SELECT * FROM range(1000000000000)", "SELECT sum(r) FROM range(1000000000000) r"}) {
    auto stream = small.Sql(sql).Stream();
    const bool has_rows = std::string_view(sql).starts_with("SELECT *");
    if (has_rows) CHECK(stream.Next()->num_rows() > 0);
    detail::QueryAccess::CancelHandle(stream)();
    bool cancelled = false;
    try {
      while (stream.Next()) {}
    } catch (const EngineError& e) {
      cancelled = e.code() == ErrorCode::Cancelled;
    }
    CHECK(cancelled);
  }
}

void SharedCatalogAndDdlTests() {
  auto rt = MakeTestRuntime({2, 1, 16 << 20});
  auto shared_db = std::make_shared<detail::DatabaseCatalog>();

  // Session 1 creates persistent table + view, registers a session-local Query, then closes and dies.
  {
    auto s1 = detail::CatalogAccess::MakeSession(rt, 4 << 20, shared_db);
    s1.RegisterTable("base", TwoIntTable("id", "v", {1, 2, 3}, {10, 20, 30}));
    s1.RegisterQuery("local_only", s1.Sql("SELECT id FROM base WHERE id > 1"));
    CHECK(s1.Sql("SELECT COUNT(*) FROM local_only").Collect().num_rows() == 1);
    auto r1 = s1.Execute("CREATE VIEW doubled AS SELECT id, v * 2 AS dv FROM base");
    CHECK(!r1.table.has_value() && r1.rows_affected == 0);
    auto r2 = s1.Execute("CREATE TABLE mat AS SELECT id, dv FROM doubled WHERE id >= 2");
    CHECK(r2.rows_affected == 2);
    s1.Close();
  }

  // A closed session cannot change the shared catalog that other sessions still use.
  {
    auto closed = detail::CatalogAccess::MakeSession(rt, 4 << 20, shared_db);
    auto live = detail::CatalogAccess::MakeSession(rt, 4 << 20, shared_db);
    closed.Close();
    live.Execute("CREATE TABLE live_t AS SELECT 1 AS x");
    ExpectThrows([&] { (void)closed.Unregister("live_t"); }, ErrorCode::Invalid, "closed");
    ExpectThrows([&] { closed.RegisterTable("other", IntTable("x", {1})); }, ErrorCode::Invalid, "closed");
    CHECK(live.Sql("SELECT x FROM live_t").Collect().num_rows() == 1);
    live.Execute("DROP TABLE live_t");
  }

  // Session 2 shares the same DatabaseCatalog: sees base, doubled, mat, NOT local_only!
  auto s2 = detail::CatalogAccess::MakeSession(rt, 4 << 20, shared_db);
  ExpectThrows([&] { (void)s2.Sql("SELECT * FROM local_only"); }, ErrorCode::Invalid, "unknown table");
  auto vres = s2.Sql("SELECT id, dv FROM doubled ORDER BY id").Collect();
  CHECK(IntValues(vres, 1) == (std::vector<std::optional<int64_t>>{20, 40, 60}));

  // Per-call table override CANNOT hijack persistent view expansion!
  auto poisoned = s2.FromTable(TwoIntTable("id", "v", {99}, {999}));
  auto safe_res = s2.Sql("SELECT id, dv FROM doubled ORDER BY id", {{"base", poisoned}}).Collect();
  CHECK(IntValues(safe_res, 0) == (std::vector<std::optional<int64_t>>{1, 2, 3}));

  // Cyclic view detection
  s2.Execute("CREATE VIEW v1 AS SELECT id FROM base");
  s2.Execute("CREATE VIEW v2 AS SELECT id FROM v1");
  s2.Execute("CREATE OR REPLACE VIEW v1 AS SELECT id FROM v2");
  ExpectThrows([&] { (void)s2.Sql("SELECT * FROM v1"); }, ErrorCode::Invalid, "cyclic view");

  // An expression without an alias is named by its text, also when a view is read again.
  s2.Execute("CREATE VIEW unnamed AS SELECT id, abs(v) + 1234567 FROM base; CREATE VIEW short AS SELECT 1+2;"
             "CREATE VIEW nested AS SELECT u.id, u.id * 1000000 + 7 FROM unnamed u JOIN unnamed w ON u.id = w.id");
  const auto names = [](const Schema& schema) {
    std::vector<std::string> out;
    for (const auto& field : schema.fields) out.push_back(field.name);
    return out;
  };
  using Names = std::vector<std::string>;
  const std::string twice = "SELECT * FROM unnamed a JOIN unnamed b ON a.id = b.id";
  const Names expected{"id", "abs(v) + 1234567", "id_1", "abs(v) + 1234567_1"};
  CHECK(names(s2.Sql(twice).schema()) == expected);
  CHECK((names(s2.Sql("SELECT * FROM short a, short b").schema()) == Names{"1+2", "1+2_1"}));
  CHECK((names(s2.Sql("SELECT * FROM nested a JOIN nested b ON a.id = b.id").schema()) ==
         Names{"id", "u.id * 1000000 + 7", "id_1", "u.id * 1000000 + 7_1"}));
  s2.Execute("CREATE TABLE copied AS " + twice);
  CHECK(names(s2.GetTableSchema("copied")) == expected);
  s2.Execute("DROP TABLE copied; DROP VIEW nested; DROP VIEW short; DROP VIEW unnamed");

  // SHOW TABLES, DESCRIBE, EXPLAIN, EXPLAIN ANALYZE, DROP VIEW/TABLE
  auto shown = s2.Sql("SHOW TABLES").Collect();
  CHECK(shown.num_rows() >= 3);
  auto desc = s2.Sql("DESCRIBE mat").Collect();
  CHECK(StringValues(desc, 0) == (std::vector<std::optional<std::string>>{"id", "dv"}));
  auto exp = s2.Sql("EXPLAIN SELECT * FROM mat").Collect();
  CHECK(!StringValues(exp, 0)[0]->empty());
  auto expa = s2.Execute("EXPLAIN ANALYZE SELECT * FROM mat");
  CHECK(expa.table.has_value());
  CHECK(StringValues(*expa.table, 0)[0]->find("Execution Profile") != std::string::npos);

  s2.Execute("DROP VIEW v1; DROP VIEW v2; DROP VIEW doubled; DROP TABLE mat");
  ExpectThrows([&] { (void)s2.Sql("SELECT * FROM mat"); }, ErrorCode::Invalid, "unknown table");
}

void ReviewRegressionTests() {
  auto rt = MakeTestRuntime({2, 1, 16 << 20});
  Session s(rt, 4 << 20);

  // H1: interval overflow & range errors (no UB under fatal UBSan)
  ExpectThrows([&] {
    (void)s.Sql("SELECT TIMESTAMP '2000-01-01 00:00:00' + INTERVAL '9223372036854775807' SECOND");
  }, ErrorCode::Invalid, "overflow");
  ExpectThrows([&] {
    (void)s.Sql("SELECT DATE '2000-01-01' - INTERVAL '-9223372036854775808' DAY");
  }, ErrorCode::Invalid, "overflow");
  ExpectThrows([&] {
    (void)s.Sql("SELECT DATE '2000-01-01' + INTERVAL '100000' YEAR");
  }, ErrorCode::Invalid, "out of range");
  ExpectThrows([&] {
    (void)s.Sql("SELECT d + INTERVAL '9223372036854775807' WEEK FROM (VALUES (DATE '2000-01-01')) t(d)");
  }, ErrorCode::Invalid, "overflow");

  // H2: window SUM(Float32) and YEAR() report exact native types so explicit casts stay effective
  auto wsum = s.Sql(
      "SELECT CAST(SUM(x) OVER () AS REAL) AS s FROM (VALUES (CAST(16777216 AS REAL)), (CAST(1 AS REAL))) t(x)")
      .Collect();
  CHECK(wsum.schema().fields[0].type == Type::Float32);
  auto yr_cast = s.Sql("SELECT CAST(YEAR(DATE '2024-05-01') AS INT) AS y, YEAR(DATE '2024-05-01') AS y64").Collect();
  CHECK(yr_cast.schema().fields[0].type == Type::Int32);
  CHECK(yr_cast.schema().fields[1].type == Type::Int64);

  // H3: ILIKE uses consistent Unicode folding with or without ESCAPE
  auto ilike = s.Sql("SELECT '\xE2\x84\xAA' ILIKE 'k' AS a, '\xE2\x84\xAA' ILIKE 'k' ESCAPE '!' AS b").Collect();
  CHECK(BoolValues(ilike, 0) == (std::vector<std::optional<bool>>{true}));
  CHECK(BoolValues(ilike, 1) == (std::vector<std::optional<bool>>{true}));

  // H4: comma-FROM and deeper dot chains enforce depth limits cleanly
  {
    std::string from_sql = "SELECT 1 FROM t a0";
    for (int i = 1; i <= 1005; ++i) from_sql += ", t a" + std::to_string(i);
    ExpectThrows([&] { (void)s.Sql(from_sql); }, ErrorCode::Invalid, "depth limit");

    std::string dot_sql = "SELECT a";
    for (int i = 0; i <= 1005; ++i) dot_sql += ".f" + std::to_string(i);
    ExpectThrows([&] { (void)s.Sql(dot_sql); }, ErrorCode::Invalid, "depth limit");
  }

  // H6: DatabaseCatalog::IngestTable checks cancellation under catalog lock before replacing
  {
    auto db = std::make_shared<detail::DatabaseCatalog>();
    CHECK(db->IngestTable("main", "t", IntTable("x", {1, 2}), detail::DatabaseCatalog::IngestMode::Create) ==
          detail::DatabaseCatalog::IngestStatus::Ok);
    CHECK(db->IngestTable("main", "t", IntTable("x", {99}), detail::DatabaseCatalog::IngestMode::Replace,
                          [] { return true; }) == detail::DatabaseCatalog::IngestStatus::Cancelled);
    auto kept = db->Lookup("main", "t");
    CHECK(kept.has_value());
    CHECK(std::get<detail::TableCatalogEntry>(kept->payload).table.num_rows() == 2);
  }

  // Another session can change the table after an append gave its rows the schema of it. Then the rows take the
  // schema that the table has now, and a table that is gone is made from the data as it came.
  {
    using Status = detail::DatabaseCatalog::IngestStatus;
    const auto data = IntTable("x", {7, 8});
    const Schema required{{{"x", Type::Int64, false, {{"unit", "m"}}}}, {}}, renamed{{{"y", Type::Int64}}, {}};
    // Appends `data` to a table with `before` as its schema. `change` runs between the two looks at the table.
    const auto append = [&](const Schema& before, const auto& change) {
      detail::SessionCatalog catalog;
      catalog.database->Put("main", "t", detail::TableCatalogEntry{Table::FromBatches(before, {})});
      bool changed = false;
      const auto status = catalog.Ingest(*catalog.database, "main", "t", data, detail::DatabaseCatalog::IngestMode::CreateAppend, [&] {
        if (!std::exchange(changed, true)) change(*catalog.database);
        return false;
      });
      const auto stored = catalog.database->Lookup("main", "t");
      CHECK(changed && stored);
      return std::pair(status, std::get<detail::TableCatalogEntry>(stored->payload).table);
    };
    const auto become = [](const Schema& schema) {
      return [&schema](detail::DatabaseCatalog& db) {
        db.Put("main", "t", detail::TableCatalogEntry{Table::FromBatches(schema, {})}, true);
      };
    };
    for (const auto& [before, after] : {std::pair(data.schema(), required), std::pair(required, data.schema())}) {
      const auto [status, table] = append(before, become(after));
      CHECK(status == Status::Ok && table.schema() == after && table.num_rows() == 2);
    }
    const auto [refused, other] = append(required, become(renamed));
    CHECK(refused == Status::SchemaMismatch && other.schema() == renamed && other.num_rows() == 0);
    const auto [made, table] = append(required, [](detail::DatabaseCatalog& db) { CHECK(db.Drop("main", "t")); });
    CHECK(made == Status::Ok && table.schema() == data.schema() && table.num_rows() == 2);
  }

  // A rewrite publishes only over the version it read, even when the table is empty and
  // was replaced by another empty table with the same schema.
  {
    auto db = std::make_shared<detail::DatabaseCatalog>();
    const Schema empty_schema = IntTable("x", {}).schema();
    // No batches, as CREATE TABLE makes them: both versions share (no) storage.
    db->Put("main", "t", detail::TableCatalogEntry{Table::FromBatches(empty_schema, {})});
    const auto read = db->Lookup("main", "t")->version;
    db->Put("main", "t", detail::TableCatalogEntry{Table::FromBatches(empty_schema, {})});
    CHECK(db->RewriteTable("main", "t", read, IntTable("x", {7})) == detail::DatabaseCatalog::RewriteStatus::Changed);
    const auto current = db->Lookup("main", "t")->version;
    CHECK(db->RewriteTable("main", "t", current, IntTable("x", {7})) == detail::DatabaseCatalog::RewriteStatus::Ok);
    CHECK(db->Lookup("main", "t")->version != current);
  }

  // Rows that arrive one by one end in few batches. Large batches stay where they are, and whoever has read an older
  // version of the table keeps it.
  {
    using Mode = detail::DatabaseCatalog::IngestMode;
    auto append_rt = MakeTestRuntime({1, 1, 64 << 20});
    auto shared = std::make_shared<detail::DatabaseCatalog>();
    auto session = detail::CatalogAccess::MakeSession(append_rt, 16 << 20, shared);
    auto catalog = detail::CatalogAccess::Get(session);
    const auto stored = [&] { return std::get<detail::TableCatalogEntry>(shared->Lookup("main", "t")->payload).table; };
    const auto numbers = [](const Table& table) {
      std::vector<std::optional<int64_t>> all;
      for (const auto& batch : table.batches())
        for (const auto x : IntValues(Table::FromBatches(table.schema(), {batch}), 0)) all.push_back(x);
      return all;
    };
    std::vector<std::optional<int64_t>> expected(40);
    std::iota(expected.begin(), expected.end(), 0);
    CHECK(catalog->Ingest(*shared, "main", "t", IntTable("x", expected), Mode::Create) == detail::DatabaseCatalog::IngestStatus::Ok);
    const auto stored_batches = [&] { const auto table = stored(); return table.batches().size(); };
    const auto* first = detail::Columns(FirstBatch(stored()))[0].values.data();
    std::optional<Table> older;
    for (int64_t x = 40; x < 62; ++x) {
      if (x == 50) older = stored();
      session.Execute("INSERT INTO t VALUES (" + std::to_string(x) + ")");
      expected.emplace_back(x);
    }
    CHECK(numbers(stored()) == expected);
    CHECK(stored_batches() <= 6);  // One for the first rows, and one for each bit of 22.
    CHECK(detail::Columns(FirstBatch(stored()))[0].values.data() == first);
    CHECK(numbers(*older) == std::vector(expected.begin(), expected.begin() + 50));
    CHECK(append_rt->stats().working_live_bytes == 0 && append_rt->stats().active_reserved_bytes == 0);
    // An INSERT without rows adds no batch.
    session.Execute("INSERT INTO t SELECT x FROM t WHERE x < 0");
    CHECK(numbers(stored()) == expected && stored_batches() <= 6);
    // What was made from an older version of the table does not replace a newer one.
    const detail::DatabaseCatalog::Appended stale{shared->Lookup("main", "t")->version, IntTable("x", {1})};
    session.Execute("INSERT INTO t VALUES (-1)");
    expected.emplace_back(-1);
    CHECK(shared->IngestTable("main", "t", IntTable("x", {-2}), Mode::Append, {}, nullptr, &stale) ==
          detail::DatabaseCatalog::IngestStatus::Ok);
    expected.emplace_back(-2);
    CHECK(numbers(stored()) == expected);
    // Batches with enough bytes stay apart, so that long texts are not copied again and again.
    struct Limit {
      uint64_t saved = std::exchange(detail::joined_batch_bytes, 40);
      ~Limit() { detail::joined_batch_bytes = saved; }
    } limit;
    session.Execute("CREATE OR REPLACE TABLE t (s VARCHAR)");
    for (const auto* text : {"'a text of 24 characters'", "'another of 24 characters'", "'x'", "'y'"})
      session.Execute(std::string("INSERT INTO t VALUES (") + text + ")");
    CHECK(stored().num_rows() == 4 && stored_batches() == 3);
  }

  // Sessions that append to one table at the same time lose no row, and each keeps its order.
  {
    auto append_rt = MakeTestRuntime({2, 1, 64 << 20});
    auto shared = std::make_shared<detail::DatabaseCatalog>();
    detail::CatalogAccess::MakeSession(append_rt, 4 << 20, shared).Execute("CREATE TABLE t (x BIGINT)");
    constexpr int64_t kThreads = 4, kRows = 20;
    std::vector<std::thread> threads;
    for (int64_t thread = 0; thread < kThreads; ++thread) threads.emplace_back([&, thread] {
      auto session = detail::CatalogAccess::MakeSession(append_rt, 4 << 20, shared);
      for (int64_t row = 0; row < kRows; ++row)
        session.Execute("INSERT INTO t VALUES (" + std::to_string(thread * kRows + row) + ")");
    });
    for (auto& thread : threads) thread.join();
    auto session = detail::CatalogAccess::MakeSession(append_rt, 4 << 20, shared);
    std::vector<int64_t> next(kThreads);
    const auto all = session.Sql("SELECT x FROM t").Collect();
    for (const auto& batch : all.batches())
      for (const auto x : IntValues(Table::FromBatches(all.schema(), {batch}), 0))
        CHECK(*x % kRows == next[*x / kRows]++);
    CHECK(std::ranges::all_of(next, [&](int64_t rows) { return rows == kRows; }));
  }

  // Joining batches takes only memory that is free. Without it, the rows are there all the same.
  {
    using Mode = detail::DatabaseCatalog::IngestMode;
    constexpr uint64_t kLimit = 16 << 20;
    auto busy_rt = MakeTestRuntime({1, 1, kLimit});
    auto shared = std::make_shared<detail::DatabaseCatalog>();
    // One query leaves room for a few stored rows, but not for a copy.
    auto session = detail::CatalogAccess::MakeSession(busy_rt, kLimit - 4096, shared);
    auto catalog = detail::CatalogAccess::Get(session);
    const auto batches = [&] { return std::get<detail::TableCatalogEntry>(shared->Lookup("main", "t")->payload).table.batches().size(); };
    const auto add = [&](int64_t x) {
      CHECK(catalog->Ingest(*shared, "main", "t", IntTable("x", {x}), Mode::CreateAppend) == detail::DatabaseCatalog::IngestStatus::Ok);
    };
    add(0);
    {
      auto source = std::make_shared<BlockingCancelSource>(Schema{{{"x", Type::Int64, true, {}}}, {}});
      auto stream = session.FromSource(source).Stream();
      source->WaitEntered();
      add(1);
      add(2);
      CHECK(batches() == 3 && busy_rt->stats().peak_reserved_bytes == kLimit - 4096);
      source->RequestCancel();
      CHECK(!stream.Next());
    }
    add(3);
    CHECK(batches() == 1);
    CHECK(IntValues(session.Sql("SELECT x FROM t").Collect(), 0) == (std::vector<std::optional<int64_t>>{0, 1, 2, 3}));
  }

  // Memory of the host goes back to it only when the session is not locked, as the host can use the session then.
  {
    auto host_rt = MakeTestRuntime({1, 1, 16 << 20});
    auto shared = std::make_shared<detail::DatabaseCatalog>();
    auto session = detail::CatalogAccess::MakeSession(host_rt, 4 << 20, shared);
    auto catalog = detail::CatalogAccess::Get(session);
    session.Execute("CREATE TABLE t (x BIGINT)");
    session.Execute("INSERT INTO t VALUES (1)");
    int released = 0;
    {
      const Schema schema = IntTable("x", {}).schema();
      auto* number = new int64_t{2};
      std::shared_ptr<void> owner(number, [&](void*) {
        catalog->CheckOpen();
        ++released;
        delete number;
      });
      auto ledger = std::make_shared<detail::MemoryLedger>();
      auto budget = std::make_shared<detail::QueryBudget>(ledger, 1 << 20);
      auto rows = [&] {
        const detail::Column column{detail::Buffer::Import(ledger, std::move(owner), std::as_bytes(std::span(number, 1)))};
        return Table::FromBatches(schema, {detail::MakeBatch(budget, schema, 1, std::span(&column, 1))});
      }();
      CHECK(catalog->Ingest(*shared, "main", "t", std::move(rows), detail::DatabaseCatalog::IngestMode::Append) ==
            detail::DatabaseCatalog::IngestStatus::Ok);
    }
    CHECK(released == 1);
    CHECK(IntValues(session.Sql("SELECT x FROM t").Collect(), 0) == (std::vector<std::optional<int64_t>>{1, 2}));
  }

  // A closed session cannot append to or rewrite a shared catalog.
  {
    auto closing_rt = MakeTestRuntime({1, 1, 16 << 20});
    auto shared = std::make_shared<detail::DatabaseCatalog>();
    auto closing = detail::CatalogAccess::MakeSession(closing_rt, 4 << 20, shared);
    closing.Execute("CREATE TABLE t (x BIGINT)");
    auto catalog = detail::CatalogAccess::Get(closing);
    const auto version = shared->Lookup("main", "t")->version;
    closing.Close();
    ExpectThrows([&] { (void)catalog->Ingest(*shared, "main", "t", IntTable("x", {1}),
                                             detail::DatabaseCatalog::IngestMode::Append); },
                 ErrorCode::Invalid, "session is closed");
    ExpectThrows([&] { (void)catalog->Rewrite(*shared, "main", "t", version, IntTable("x", {1})); },
                 ErrorCode::Invalid, "session is closed");
  }

  // M1: global COUNT(DISTINCT ...) works on non-empty, mixed, and empty inputs
  auto cd1 = s.Sql("SELECT COUNT(DISTINCT x) AS n, SUM(x) AS s FROM (VALUES (1), (1), (2), (NULL)) t(x)").Collect();
  CHECK(IntValues(cd1, 0) == (std::vector<std::optional<int64_t>>{2}));
  CHECK(IntValues(cd1, 1) == (std::vector<std::optional<int64_t>>{4}));
  s.RegisterTable("empty_cd", IntTable("x", {}));
  auto cd0 = s.Sql("SELECT COUNT(DISTINCT x) AS n, SUM(x) AS s FROM empty_cd").Collect();
  CHECK(IntValues(cd0, 0) == (std::vector<std::optional<int64_t>>{0}));
  CHECK(IntValues(cd0, 1) == (std::vector<std::optional<int64_t>>{std::nullopt}));

  // M2: BETWEEN masks operand errors per strict comparison
  auto btw_null = s.Sql(
      "SELECT CAST(NULL AS BIGINT) BETWEEN CAST(s AS BIGINT) AND 1 AS a, "
      "CAST(NULL AS BIGINT) BETWEEN SYMMETRIC CAST(s AS BIGINT) AND 1 AS b, "
      "CAST(s AS BIGINT) BETWEEN CAST(NULL AS BIGINT) AND CAST(NULL AS BIGINT) AS c "
      "FROM (VALUES ('bad')) t(s)").Collect();
  CHECK(BoolValues(btw_null, 0) == (std::vector<std::optional<bool>>{std::nullopt}));
  CHECK(BoolValues(btw_null, 1) == (std::vector<std::optional<bool>>{std::nullopt}));
  CHECK(BoolValues(btw_null, 2) == (std::vector<std::optional<bool>>{std::nullopt}));
  ExpectThrows([&] {
    (void)s.Sql("SELECT 5 BETWEEN CAST(s AS BIGINT) AND 1 FROM (VALUES ('bad')) t(s)").Collect();
  }, ErrorCode::Invalid);

  // M3: ROUND rejects digits outside int32 range instead of narrowing
  ExpectThrows([&] { (void)s.Sql("SELECT ROUND(1.25e0, 4294967296)"); }, ErrorCode::Invalid, "out of range");
  ExpectThrows([&] { (void)s.Sql("SELECT ROUND(1.25e0, -4294967296)"); }, ErrorCode::Invalid, "out of range");

  // M4: single-argument COALESCE
  auto coal1 = s.Sql("SELECT COALESCE(42) AS a, COALESCE(NULL) AS b").Collect();
  CHECK(IntValues(coal1, 0) == (std::vector<std::optional<int64_t>>{42}));
  CHECK(coal1.num_rows() == 1);

  // M5: CONCAT_WS scales linearly to many arguments and keeps null-skipping semantics
  {
    std::string sql = "SELECT CONCAT_WS('-'";
    std::string expected;
    for (int i = 0; i < 25; ++i) {
      if (i % 3 == 1) {
        sql += ", NULL";
      } else {
        sql += ", 'v" + std::to_string(i) + "'";
        if (!expected.empty()) expected += "-";
        expected += "v" + std::to_string(i);
      }
    }
    sql += ") AS joined, CONCAT_WS(NULL, 'a', 'b') AS null_sep, CONCAT_WS('-', NULL, '', 'x') AS empty_part";
    auto ws = s.Sql(sql).Collect();
    CHECK(StringValues(ws, 0) == (std::vector<std::optional<std::string>>{expected}));
    CHECK(StringValues(ws, 1) == (std::vector<std::optional<std::string>>{std::nullopt}));
    CHECK(StringValues(ws, 2) == (std::vector<std::optional<std::string>>{"-x"}));
  }

  // M6: CollectLeafDeps handles struct-field fallback in multi-table joins
  s.Execute("CREATE TABLE sa AS SELECT 1 AS k");
  s.Execute("CREATE TABLE sb AS SELECT struct_pack(v := 7) AS payload");
  auto st_join = s.Sql("SELECT sb.payload.v AS v FROM sa CROSS JOIN sb WHERE payload.v > 0").Collect();
  CHECK(IntValues(st_join, 0) == (std::vector<std::optional<int64_t>>{7}));

  // M7: ORDER BY temporary columns do not collide with user aliases like __ord0 / __ord1
  auto ord_col = s.Sql("SELECT 1 AS __ord0, 2 AS __ord1 ORDER BY 3 + 0").Collect();
  CHECK(ord_col.schema().fields[0].name == "__ord0");
  CHECK(ord_col.schema().fields[1].name == "__ord1");
  CHECK(IntValues(ord_col, 0) == (std::vector<std::optional<int64_t>>{1}));

  // M8: Session::Close rejected on a runtime worker thread must not clear or close the catalog
  {
    Session ws(rt, 4 << 20);
    ws.RegisterTable("kept", IntTable("k", {42}));
    struct ClosingSource : BatchSource {
      Session* sess;
      Schema sc;
      bool rejected = false;
      bool emitted = false;
      ClosingSource(Session* sess, Schema sc) : sess(sess), sc(std::move(sc)) {}
      const Schema& schema() const override { return sc; }
      std::optional<Batch> Next() override {
        if (emitted) return std::nullopt;
        emitted = true;
        try {
          sess->Close();
        } catch (const EngineError& e) {
          rejected = (e.code() == ErrorCode::Invalid);
        }
        return std::nullopt;
      }
      void RequestCancel() noexcept override {}
    };
    auto src = std::make_shared<ClosingSource>(&ws, Schema{{{"x", Type::Int64, true, {}}}, {}});
    CHECK(ws.FromSource(src).Collect().num_rows() == 0);
    CHECK(src->rejected);
    CHECK(IntValues(ws.Sql("SELECT k FROM kept").Collect(), 0) == (std::vector<std::optional<int64_t>>{42}));
    ws.RegisterTable("after", IntTable("k", {9}));
    CHECK(IntValues(ws.Sql("SELECT k FROM after").Collect(), 0) == (std::vector<std::optional<int64_t>>{9}));
  }

  // M9: GetTableSchema and ListTables reflect live view schema after base table replacement
  {
    s.Execute("CREATE TABLE live_base AS SELECT 1 AS a");
    s.Execute("CREATE VIEW live_view AS SELECT * FROM live_base");
    CHECK(s.GetTableSchema("live_view").fields.size() == 1);
    CHECK(s.GetTableSchema("live_view").fields[0].type == Type::Int64);
    s.Execute("CREATE OR REPLACE TABLE live_base AS SELECT 'hi' AS a, 2.5e0 AS b");
    auto vs = s.GetTableSchema("live_view");
    CHECK(vs.fields.size() == 2);
    CHECK(vs.fields[0].type == Type::Utf8);
    CHECK(vs.fields[1].type == Type::Float64);
    bool found_view = false;
    for (const auto& e : s.ListTables()) {
      if (e.name == "live_view") {
        found_view = true;
        CHECK(e.table_schema.fields.size() == 2);
        CHECK(e.table_schema.fields[0].type == Type::Utf8);
        CHECK(e.table_schema.fields[1].type == Type::Float64);
      }
    }
    CHECK(found_view);
  }

  // Round-2 review regressions (9b6d0eb):
  // 1. Effective AST depth across composed parenthesized chains (+, comma-FROM, UNION ALL)
  {
    std::string composed = "1";
    for (int wrap = 0; wrap < 5; ++wrap) {
      std::string next = "(" + composed;
      for (int i = 0; i < 300; ++i) next += " + 1";
      next += ")";
      composed = std::move(next);
    }
    ExpectThrows([&] { (void)s.Sql("SELECT " + composed); }, ErrorCode::Invalid, "depth limit");

    // Comparing tuples adds few levels to a value that is nearly as deep as is allowed, however many values they have.
    std::string deep = "0", ones;
    for (int i = 0; i < 980; ++i) deep += " + 1";
    for (int i = 0; i < 31; ++i) ones += ", 1";
    CHECK(Values(s.Sql("SELECT (" + deep + ones + ") = (980" + ones + ")").Collect()) == (std::vector<Cell>{true}));

    std::string from_composed = "t a0";
    for (int wrap = 0; wrap < 3; ++wrap) {
      std::string next = "(" + from_composed;
      for (int i = 0; i < 450; ++i) next += ", t a_" + std::to_string(wrap) + "_" + std::to_string(i);
      next += ")";
      from_composed = std::move(next);
    }
    ExpectThrows([&] { (void)s.Sql("SELECT 1 FROM " + from_composed); }, ErrorCode::Invalid, "depth limit");

    std::string union_composed = "SELECT 1";
    for (int wrap = 0; wrap < 3; ++wrap) {
      std::string next = "(" + union_composed;
      for (int i = 0; i < 450; ++i) next += " UNION ALL SELECT 1";
      next += ")";
      union_composed = std::move(next);
    }
    ExpectThrows([&] { (void)s.Sql(union_composed); }, ErrorCode::Invalid, "depth limit");
  }

  // 2. Order-independent IN type inference when probe is a quoted literal
  {
    auto in1 = s.Sql(
        "SELECT '2024-01-01' IN (NULL, DATE '2024-01-01') AS a, "
        "'2024-01-01' IN (DATE '2024-01-01', NULL) AS b, "
        "'2024-01-02' IN (NULL, DATE '2024-01-01') AS c, "
        "'1.50' IN (NULL, DECIMAL '1.5') AS d, "
        "'2024-01-01 00:00:00' IN (NULL, TIMESTAMP '2024-01-01 00:00:00') AS e, "
        "'abc' IN (NULL, 'abc') AS f").Collect();
    CHECK(BoolValues(in1, 0) == (std::vector<std::optional<bool>>{true}));
    CHECK(BoolValues(in1, 1) == (std::vector<std::optional<bool>>{true}));
    CHECK(BoolValues(in1, 2) == (std::vector<std::optional<bool>>{std::nullopt}));
    CHECK(BoolValues(in1, 3) == (std::vector<std::optional<bool>>{true}));
    CHECK(BoolValues(in1, 4) == (std::vector<std::optional<bool>>{true}));
    CHECK(BoolValues(in1, 5) == (std::vector<std::optional<bool>>{true}));
    ExpectThrows([&] { (void)s.Sql("SELECT 1 IN (NULL, 'abc')"); }, ErrorCode::Invalid, "'abc' cannot be converted to int64");
  }

  // 3. LAG / LEAD 3-argument constant defaults (including Int64->Int32 narrowing and NULL)
  {
    auto nav = s.Sql(
        "SELECT LAG(x, 1, 0) OVER (ORDER BY x) AS l0, "
        "LEAD(x, 1, -1) OVER (ORDER BY x) AS r1, "
        "LAG(x, 1, NULL) OVER (ORDER BY x) AS ln, "
        "LEAD(x, 1, CAST(NULL AS INT)) OVER (ORDER BY x) AS rn "
        "FROM (VALUES (CAST(10 AS INT)), (CAST(20 AS INT))) t(x) ORDER BY x").Collect();
    CHECK(nav.schema().fields[0].type == Type::Int32);
    CHECK(nav.schema().fields[1].type == Type::Int32);
    CHECK(nav.schema().fields[2].type == Type::Int32);
    CHECK(nav.schema().fields[3].type == Type::Int32);
    CHECK(IntValues(nav, 0) == (std::vector<std::optional<int64_t>>{0, 10}));
    CHECK(IntValues(nav, 1) == (std::vector<std::optional<int64_t>>{20, -1}));
    CHECK(IntValues(nav, 2) == (std::vector<std::optional<int64_t>>{std::nullopt, 10}));
    CHECK(IntValues(nav, 3) == (std::vector<std::optional<int64_t>>{20, std::nullopt}));
    ExpectThrows([&] {
      (void)s.Sql("SELECT LAG(x, 1, 999999999999) OVER (ORDER BY x) FROM (VALUES (CAST(1 AS INT))) t(x)");
    }, ErrorCode::Invalid);
  }

  // 4. Nested IS [NOT] DISTINCT FROM and simple CASE plan and evaluate linearly (no 3^N / 2^N blowup)
  {
    std::string distinct_expr = "TRUE";
    for (int i = 0; i < 24; ++i) {
      distinct_expr = "(" + distinct_expr + " IS DISTINCT FROM FALSE)";
    }
    auto dr = s.Sql("SELECT " + distinct_expr + " AS d, "
                    "(NULL IS DISTINCT FROM NULL) AS nn, "
                    "(NULL IS NOT DISTINCT FROM NULL) AS nnd, "
                    "(1 IS DISTINCT FROM NULL) AS vn").Collect();
    CHECK(BoolValues(dr, 0) == (std::vector<std::optional<bool>>{true}));
    CHECK(BoolValues(dr, 1) == (std::vector<std::optional<bool>>{false}));
    CHECK(BoolValues(dr, 2) == (std::vector<std::optional<bool>>{true}));
    CHECK(BoolValues(dr, 3) == (std::vector<std::optional<bool>>{true}));

    std::string case_expr = "1";
    for (int i = 0; i < 24; ++i) {
      case_expr = "CASE " + case_expr + " WHEN 0 THEN 2 WHEN 1 THEN 1 ELSE 3 END";
    }
    auto cr = s.Sql("SELECT " + case_expr + " AS c, "
                    "CASE 1 WHEN 1 THEN 42 WHEN 2 THEN CAST('bad' AS INT) ELSE 0 END AS sc, "
                    "CASE CAST(NULL AS INT) WHEN CAST('bad' AS INT) THEN 1 ELSE 9 END AS null_mask, "
                    "CASE '2024-01-01' WHEN NULL THEN 1 WHEN DATE '2024-01-01' THEN 7 ELSE 0 END AS ord_case").Collect();
    CHECK(IntValues(cr, 0) == (std::vector<std::optional<int64_t>>{1}));
    CHECK(IntValues(cr, 1) == (std::vector<std::optional<int64_t>>{42}));
    CHECK(IntValues(cr, 2) == (std::vector<std::optional<int64_t>>{9}));
    CHECK(IntValues(cr, 3) == (std::vector<std::optional<int64_t>>{7}));

    // Nested struct output through simple CASE
    auto ncase = s.Sql(
        "SELECT struct_field(CASE x WHEN 1 THEN struct_pack(v := 10) WHEN 2 THEN struct_pack(v := 20) "
        "ELSE struct_pack(v := 30) END, 'v') AS v FROM (VALUES (1), (2), (NULL)) t(x)").Collect();
    CHECK(IntValues(ncase, 0) == (std::vector<std::optional<int64_t>>{10, 20, 30}));
  }

  // 5. DDL cancellation token checked before planning, before StartCollect,
  // right after StartCollect (cancelling an already-started query), and under catalog lock before publish
  {
    auto stmt_ctas = sql::ParseStatement("CREATE TABLE ctas_cancelled AS SELECT 1 AS x");
    // Cancel after planning, before StartCollect (2nd check: entry=false, pre-StartCollect=true)
    int calls = 0;
    ExpectThrows([&] {
      (void)sql::ExecuteStatement(s, stmt_ctas, {}, {}, {}, [&] { return ++calls >= 2; });
    }, ErrorCode::Cancelled);
    CHECK(calls == 2);
    ExpectThrows([&] { (void)s.Sql("SELECT * FROM ctas_cancelled"); }, ErrorCode::Invalid, "unknown table");

    // Cancel right after StartCollect registers a blocking query (3rd check) so Finish() never hangs.
    auto blocking_src = std::make_shared<BlockingCancelSource>(Schema{{{"x", Type::Int64, false, {}}}, {}});
    s.RegisterQuery("blocking_ctas_src", s.FromSource(blocking_src));
    auto stmt_blocking = sql::ParseStatement("CREATE TABLE ctas_started AS SELECT x FROM blocking_ctas_src");
    calls = 0;
    ExpectThrows([&] {
      (void)sql::ExecuteStatement(s, stmt_blocking, {}, {}, {}, [&] {
        if (++calls < 3) return false;
        blocking_src->WaitEntered();
        return true;
      });
    }, ErrorCode::Cancelled);
    CHECK(calls == 3 && blocking_src->cancelled_);
    ExpectThrows([&] { (void)s.Sql("SELECT * FROM ctas_started"); }, ErrorCode::Invalid, "unknown table");
    CHECK(s.Unregister("blocking_ctas_src"));

    // Cancel COPY right after hooks.write registers its sink (3rd check) so Finish() never hangs.
    {
      struct CancelProbeSink final : detail::QuerySink {
        detail::InvokeResult Prepare(detail::QueryState& query, detail::OutputState& output, std::size_t) override {
          std::lock_guard lock(output.mutex);
          if (output.batch) {
            output.batch.reset();
            query.Wake();
            return detail::InvokeResult::Ready;
          }
          if (output.finished) {
            finished_ = true;
            query.Wake();
            return detail::InvokeResult::Finished;
          }
          return detail::InvokeResult::Waiting;
        }
        detail::InvokeResult Write(detail::QueryState&, std::size_t) override {
          return finished_ ? detail::InvokeResult::Finished : detail::InvokeResult::Waiting;
        }
        void RequestCancel() noexcept override {}
        std::atomic<bool> finished_{false};
      };
      Session copy_s(rt, 4 << 20);
      detail::FileFormatSqlHooks hooks;
      hooks.write = [](const Query& query, const std::string&, const detail::CopyWriteOptions&, ExecutionOptions opts,
                       const std::function<bool()>&) {
        return detail::QueryAccess::StartSink(
            query, [](const Schema&, std::shared_ptr<detail::QueryBudget>, std::size_t) {
              return std::make_shared<CancelProbeSink>();
            },
            1, opts);
      };
      detail::CatalogAccess::SetFormatHooks(copy_s, "parquet", std::move(hooks));
      auto blocking_copy = std::make_shared<BlockingCancelSource>(Schema{{{"x", Type::Int64, false, {}}}, {}});
      copy_s.RegisterQuery("blocking_copy_src", copy_s.FromSource(blocking_copy));
      auto stmt_copy = sql::ParseStatement("COPY (SELECT x FROM blocking_copy_src) TO 'unused.parquet' (FORMAT PARQUET)");
      calls = 0;
      ExpectThrows([&] {
        (void)sql::ExecuteStatement(copy_s, stmt_copy, {}, {}, {}, [&] {
          if (++calls < 3) return false;
          blocking_copy->WaitEntered();
          return true;
        });
      }, ErrorCode::Cancelled);
      CHECK(calls == 3 && blocking_copy->cancelled_);

      // The same COPY, run by a lookup of another session, is cancelled with that session.
      auto nested_copy = std::make_shared<BlockingCancelSource>(Schema{{{"x", Type::Int64, false, {}}}, {}});
      copy_s.RegisterQuery("blocking_copy_src", copy_s.FromSource(nested_copy));
      Session asking(rt, 4 << 20);
      asking.RegisterCatalog("remote", [&](const BindContext&, const TableName&) -> std::optional<Query> {
        copy_s.Execute("COPY (SELECT x FROM blocking_copy_src) TO 'unused.parquet' (FORMAT PARQUET)");
        return std::nullopt;
      });
      std::thread canceller([&] {
        nested_copy->WaitEntered();
        asking.Cancel();
      });
      ExpectThrows([&] { (void)asking.Sql("SELECT * FROM remote.s.t"); }, ErrorCode::Cancelled);
      canceller.join();
      CHECK(nested_copy->cancelled_);
    }

    // Cancellation arriving after sink publication (MarkPublished) but before Write finishes
    // preserves success for both explicit SinkExecution::Cancel() and Session::Cancel().
    {
      struct PublishedThenHoldSink final : detail::QuerySink {
        detail::InvokeResult Prepare(detail::QueryState& query, detail::OutputState& output, std::size_t) override {
          std::lock_guard lock(output.mutex);
          if (output.batch) {
            output.batch.reset();
            query.Wake();
            return detail::InvokeResult::Ready;
          }
          if (output.finished) {
            finished_ = true;
            query.Wake();
            return detail::InvokeResult::Finished;
          }
          return detail::InvokeResult::Waiting;
        }
        detail::InvokeResult Write(detail::QueryState& query, std::size_t index) override {
          std::lock_guard lock(mutex_);
          if (done_) return detail::InvokeResult::Finished;
          if (!finished_ || started_) return detail::InvokeResult::Waiting;
          started_ = true;
          query.StartIO(index, [this, &query] {
            query.MarkPublished();
            {
              std::lock_guard g(mutex_);
              published_ = true;
            }
            cv_.notify_all();
            {
              std::unique_lock g(mutex_);
              CHECK(cv_.wait_for(g, std::chrono::seconds(5), [&] { return release_; }));
              done_ = true;
            }
            query.Wake();
          });
          return detail::InvokeResult::Waiting;
        }
        void RequestCancel() noexcept override {}
        void WaitPublished() {
          std::unique_lock g(mutex_);
          CHECK(cv_.wait_for(g, std::chrono::seconds(5), [&] { return published_; }));
        }
        void Release() {
          {
            std::lock_guard g(mutex_);
            release_ = true;
          }
          cv_.notify_all();
        }
        std::mutex mutex_;
        std::condition_variable cv_;
        std::atomic<bool> finished_{false};
        bool started_ = false, published_ = false, release_ = false, done_ = false;
      };
      auto sink = std::make_shared<PublishedThenHoldSink>();
      Session pub_s(rt, 4 << 20);
      detail::FileFormatSqlHooks hooks;
      hooks.write = [sink](const Query& query, const std::string&, const detail::CopyWriteOptions&, ExecutionOptions opts,
                           const std::function<bool()>&) {
        return detail::QueryAccess::StartSink(
            query, [sink](const Schema&, std::shared_ptr<detail::QueryBudget>, std::size_t) { return sink; }, 1, opts);
      };
      detail::CatalogAccess::SetFormatHooks(pub_s, "parquet", std::move(hooks));
      auto stmt_pub = sql::ParseStatement("COPY (SELECT 1 AS x) TO 'published.parquet' (FORMAT PARQUET)");
      calls = 0;
      (void)sql::ExecuteStatement(pub_s, stmt_pub, {}, {}, {}, [&] {
        if (++calls < 3) return false;
        sink->WaitPublished();
        pub_s.Cancel();  // Session::Cancel while query is still Phase::Active after MarkPublished
        sink->Release();
        return true;     // Also triggers running.Cancel() in CopyAst while still active/draining
      });
      CHECK(calls == 3);
    }

    // Cancel after a startup failure preserves the first error instead of masking it as Cancelled.
    {
      struct FailingSource final : BatchSource {
        explicit FailingSource(Schema schema) : schema_(std::move(schema)) {}
        const Schema& schema() const override { return schema_; }
        std::optional<Batch> Next() override {
          {
            std::lock_guard lock(mutex_);
            failed_ = true;
          }
          cv_.notify_all();
          throw EngineError(ErrorCode::IO, "source startup boom");
        }
        void RequestCancel() noexcept override {}
        void WaitFailed() {
          std::unique_lock lock(mutex_);
          CHECK(cv_.wait_for(lock, std::chrono::seconds(5), [&] { return failed_; }));
        }
        Schema schema_;
        std::mutex mutex_;
        std::condition_variable cv_;
        bool failed_ = false;
      };
      auto failing_src = std::make_shared<FailingSource>(Schema{{{"x", Type::Int64, false, {}}}, {}});
      s.RegisterQuery("failing_ctas_src", s.FromSource(failing_src));
      auto stmt_fail = sql::ParseStatement("CREATE TABLE ctas_failed AS SELECT x FROM failing_ctas_src");
      calls = 0;
      ExpectThrows([&] {
        (void)sql::ExecuteStatement(s, stmt_fail, {}, {}, {}, [&] {
          if (++calls < 3) return false;
          failing_src->WaitFailed();
          while (rt->stats().active_reserved_bytes != 0) std::this_thread::yield();
          return true;
        });
      }, ErrorCode::IO, "source startup boom");
      CHECK(calls == 3);
      CHECK(s.Unregister("failing_ctas_src"));
    }

    // Tight-budget distinct-count queries succeed in a single native pass without retry,
    // and pre-execution cancellation still stops the statement cleanly.
    {
      auto retry_rt = MakeTestRuntime({2, 1, 1 << 30});
      Session retry_s(retry_rt, 512 << 20);
      const Schema schema{{{"k", Type::Int64, true, {}}, {"x", Type::Int64, true, {}}}, {}};
      constexpr int64_t rows = 200000, keys = 50;
      constexpr uint64_t tight = 10 << 20;
      std::vector<Cell> k, x;
      k.reserve(rows);
      x.reserve(rows);
      for (int64_t i = 0; i < rows; ++i) {
        k.push_back(i % keys);
        x.push_back(i);
      }
      retry_s.RegisterTable("distinct_retry_tbl", Table::FromBatches(schema, {FixtureBatch(schema, {k, x})}));
      auto stmt_distinct = sql::ParseStatement(
          "SELECT k, COUNT(DISTINCT x) AS dx, SUM(x) AS total FROM distinct_retry_tbl GROUP BY k");
      const ExecutionOptions tight_opts{.memory_limit = tight, .max_contexts = 2};

      auto ok_res = sql::ExecuteStatement(retry_s, stmt_distinct, {}, tight_opts, {}, [] { return false; });
      CHECK(ok_res.table && ok_res.table->num_rows() == keys);

      calls = 0;
      ExpectThrows([&] {
        (void)sql::ExecuteStatement(retry_s, stmt_distinct, {}, tight_opts, {}, [&] { return ++calls >= 2; });
      }, ErrorCode::Cancelled);
      CHECK(calls == 2);
    }

    // Cancel after Collect, under catalog lock inside PutObject (4th check)
    calls = 0;
    ExpectThrows([&] {
      (void)sql::ExecuteStatement(s, stmt_ctas, {}, {}, {}, [&] { return ++calls >= 4; });
    }, ErrorCode::Cancelled);
    CHECK(calls == 4);
    ExpectThrows([&] { (void)s.Sql("SELECT * FROM ctas_cancelled"); }, ErrorCode::Invalid, "unknown table");

    // Cancel DROP TABLE under catalog lock without dropping the existing table
    s.Execute("CREATE TABLE drop_kept AS SELECT 7 AS x");
    auto stmt_drop = sql::ParseStatement("DROP TABLE drop_kept");
    calls = 0;
    ExpectThrows([&] {
      (void)sql::ExecuteStatement(s, stmt_drop, {}, {}, {}, [&] { return ++calls >= 2; });
    }, ErrorCode::Cancelled);
    CHECK(IntValues(s.Sql("SELECT x FROM drop_kept").Collect(), 0) == (std::vector<std::optional<int64_t>>{7}));
  }
}

void ConstantFoldingAndDecimalLiteralTests() {
  auto rt = MakeTestRuntime({2, 1, 16 << 20});
  Session s(rt, 4 << 20);
  s.RegisterTable("t", TwoIntTable("id", "x", {1, 2}, {-5, 0}));
  s.RegisterTable("empty_t", TwoIntTable("id", "x", {}, {}));

  // Integer literals meeting Decimal128 keep their significant digit count so narrow
  // decimal arithmetic stays within 18 digits; explicit casts and bound parameters
  // keep their full integer width.
  {
    auto q1 = s.Sql("SELECT 1 - CAST(0.05 AS DECIMAL(15, 2)) AS a,"
                    " -1 - CAST(0.05 AS DECIMAL(15, 2)) AS b,"
                    " 00001 - CAST(0.05 AS DECIMAL(15, 2)) AS c,"
                    " 1000 * CAST(0.05 AS DECIMAL(10, 2)) AS d,"
                    " CAST(1 AS BIGINT) - CAST(0.05 AS DECIMAL(15, 2)) AS e,"
                    " COALESCE(CAST(0.05 AS DECIMAL(38, 25)), 0) AS f");
    const auto& fields = q1.schema().fields;
    CHECK(fields[0].type == Type::Decimal128(16, 2));
    CHECK(fields[1].type == Type::Decimal128(16, 2));
    CHECK(fields[2].type == Type::Decimal128(16, 2));
    CHECK(fields[3].type == Type::Decimal128(15, 2));
    CHECK(fields[4].type == Type::Decimal128(22, 2));
    CHECK(fields[5].type == Type::Decimal128(38, 25));
    auto res = q1.Collect();
    CHECK(IntValues(res, 0) == (std::vector<std::optional<int64_t>>{95}));
    CHECK(IntValues(res, 1) == (std::vector<std::optional<int64_t>>{-105}));
    CHECK(IntValues(res, 2) == (std::vector<std::optional<int64_t>>{95}));
    CHECK(IntValues(res, 3) == (std::vector<std::optional<int64_t>>{5000}));
    CHECK(IntValues(res, 4) == (std::vector<std::optional<int64_t>>{95}));
  }

  // Bound integer parameters must not change the output decimal schema based on value.
  {
    auto stmt = sql::ParseStatement("SELECT $1 - CAST(0.05 AS DECIMAL(15, 2)) AS r");
    sql::BoundParam p_small{.type = Type::Int64, .is_null = false, .int_val = 1};
    sql::BoundParam p_large{.type = Type::Int64, .is_null = false, .int_val = 1000000};
    auto q_small = sql::PlanStatement(s, stmt, {}, {p_small});
    auto q_large = sql::PlanStatement(s, stmt, {}, {p_large});
    CHECK(q_small.schema().fields[0].type == Type::Decimal128(22, 2));
    CHECK(q_large.schema().fields[0].type == Type::Decimal128(22, 2));
    CHECK(IntValues(q_small.Collect(), 0) == (std::vector<std::optional<int64_t>>{95}));
    CHECK(IntValues(q_large.Collect(), 0) == (std::vector<std::optional<int64_t>>{99999995}));
  }

  // COALESCE and CASE must keep uncast NULL and unconstrained parameters untyped until
  // the common type across all arguments is resolved, independent of argument order,
  // while preserving declared column types, explicit casts, and bound parameter widths.
  {
    const std::string dec_hi = "CAST(0.05 AS DECIMAL(38, 25))";
    const std::vector<std::array<std::string, 3>> perms = {
        {"0", "NULL", dec_hi}, {"0", dec_hi, "NULL"}, {"NULL", "0", dec_hi},
        {"NULL", dec_hi, "0"}, {dec_hi, "0", "NULL"}, {dec_hi, "NULL", "0"},
    };
    for (const auto& [a, b, c] : perms) {
      auto q = s.Sql("SELECT COALESCE(" + a + ", " + b + ", " + c + ") AS r");
      CHECK(q.schema().fields[0].type == Type::Decimal128(38, 25));
      (void)q.Collect();
      auto q_cast = s.Sql("SELECT CAST(COALESCE(" + a + ", " + b + ", " + c + ") AS BIGINT) AS r");
      CHECK(q_cast.schema().fields[0].type == Type::Int64);
      (void)q_cast.Collect();
      auto q_case = s.Sql("SELECT CASE WHEN id = 1 THEN " + a + " WHEN id = 2 THEN " + b + " ELSE " + c + " END AS r FROM t");
      CHECK(q_case.schema().fields[0].type == Type::Decimal128(38, 25));
      (void)q_case.Collect();
      auto q_case_cast = s.Sql("SELECT CAST(CASE WHEN id = 1 THEN " + a + " WHEN id = 2 THEN " + b + " ELSE " + c + " END AS BIGINT) AS r FROM t");
      CHECK(q_case_cast.schema().fields[0].type == Type::Int64);
      (void)q_case_cast.Collect();
    }

    // Parameter type inference across all orderings of (0, $1, DECIMAL(38, 25)).
    const std::vector<std::array<std::string, 3>> param_perms = {
        {"0", "$1", dec_hi}, {"0", dec_hi, "$1"}, {"$1", "0", dec_hi},
        {"$1", dec_hi, "0"}, {dec_hi, "0", "$1"}, {dec_hi, "$1", "0"},
    };
    for (const auto& [a, b, c] : param_perms) {
      auto stmt = sql::ParseStatement("SELECT COALESCE(" + a + ", " + b + ", " + c + ") AS r");
      auto inferred = sql::InferParameterTypes(s, stmt);
      CHECK(inferred.size() == 1);
      CHECK(inferred[0].has_value() && *inferred[0] == Type::Decimal128(38, 25));
      // Bound Int64 parameter keeps its 19-digit width (19 + 25 > 38 -> error).
      sql::BoundParam p_i64{.type = Type::Int64, .is_null = false, .int_val = 0};
      ExpectThrows([&] { (void)sql::PlanStatement(s, stmt, {}, {p_i64}); }, ErrorCode::Type, "38 decimal digits");
      // Bound Int16 parameter keeps its 5-digit width (max(5, 13) + 25 == 38 -> fits).
      sql::BoundParam p_i16{.type = Type::Int16, .is_null = false, .int_val = 0};
      auto q_i16 = sql::PlanStatement(s, stmt, {}, {p_i16});
      CHECK(q_i16.schema().fields[0].type == Type::Decimal128(38, 25));
    }

    // Outer expected_type still types all-untyped COALESCE / CASE parameters.
    {
      auto stmt1 = sql::ParseStatement("SELECT CAST(COALESCE(NULL, $1) AS VARCHAR) AS r");
      auto inf1 = sql::InferParameterTypes(s, stmt1);
      CHECK(inf1.size() == 1 && inf1[0] == Type::Utf8);
      auto stmt2 = sql::ParseStatement("SELECT CAST(CASE WHEN true THEN NULL ELSE $1 END AS VARCHAR) AS r");
      auto inf2 = sql::InferParameterTypes(s, stmt2);
      CHECK(inf2.size() == 1 && inf2[0] == Type::Utf8);
    }

    // Explicit casts and declared columns preserve their integer widths.
    ExpectThrows([&] {
      (void)s.Sql("SELECT COALESCE(0, CAST(0 AS BIGINT), " + dec_hi + ") AS r");
    }, ErrorCode::Type, "38 decimal digits");
    ExpectThrows([&] {
      (void)s.Sql("SELECT COALESCE(0, x, " + dec_hi + ") AS r FROM t");
    }, ErrorCode::Type, "38 decimal digits");
    auto q_small_cast = s.Sql("SELECT COALESCE(NULL, CAST(0 AS SMALLINT), " + dec_hi + ") AS r");
    CHECK(q_small_cast.schema().fields[0].type == Type::Decimal128(38, 25));

    // Nested all-untyped-NULL compound expressions stay unresolved until an outer expression
    // supplies a type, in any argument order, while explicit NULL casts keep their type and
    // side-effecting/throwing conditions are not discarded.
    for (const std::string& inner_null : {
             std::string("COALESCE(NULL, NULL)"),
             std::string("CASE WHEN true THEN NULL ELSE NULL END"),
             std::string("CASE 1 WHEN 1 THEN NULL ELSE NULL END"),
             std::string("IF(true, NULL, NULL)"),
             std::string("NULLIF(NULL, NULL)"),
         }) {
      auto r_a = s.Sql("SELECT COALESCE('ok', " + inner_null + ") AS r").Collect();
      CHECK(StringValues(r_a, 0) == (std::vector<std::optional<std::string>>{"ok"}));
      auto r_b = s.Sql("SELECT COALESCE(" + inner_null + ", 'ok') AS r").Collect();
      CHECK(StringValues(r_b, 0) == (std::vector<std::optional<std::string>>{"ok"}));
      auto r_c = s.Sql("SELECT CASE WHEN false THEN " + inner_null + " ELSE 'ok' END AS r").Collect();
      CHECK(StringValues(r_c, 0) == (std::vector<std::optional<std::string>>{"ok"}));
    }
    for (const auto& [a, b, c] : std::vector<std::array<std::string, 3>>{
             {"0", "COALESCE(NULL, NULL)", dec_hi}, {"0", dec_hi, "COALESCE(NULL, NULL)"},
             {"COALESCE(NULL, NULL)", "0", dec_hi}, {"COALESCE(NULL, NULL)", dec_hi, "0"},
             {dec_hi, "0", "COALESCE(NULL, NULL)"}, {dec_hi, "COALESCE(NULL, NULL)", "0"},
         }) {
      auto q = s.Sql("SELECT COALESCE(" + a + ", " + b + ", " + c + ") AS r");
      CHECK(q.schema().fields[0].type == Type::Decimal128(38, 25));
      (void)q.Collect();
    }
    auto r_union = s.Sql("SELECT COALESCE(NULL, NULL) AS a UNION ALL SELECT 'ok' AS a").Collect();
    CHECK(StringValues(r_union, 0) == (std::vector<std::optional<std::string>>{std::nullopt, "ok"}));
    ExpectThrows([&] {
      (void)s.Sql("SELECT COALESCE('ok', COALESCE(CAST(NULL AS INT), NULL)) AS r");
    }, ErrorCode::Invalid, "'ok' cannot be converted to int32");
    ExpectThrows([&] {
      (void)s.Sql("SELECT COALESCE('ok', CASE WHEN true THEN CAST(NULL AS INT) ELSE NULL END) AS r");
    }, ErrorCode::Invalid, "'ok' cannot be converted to int32");
    ExpectThrows([&] {
      (void)s.Sql("SELECT CASE WHEN 1 % 0 = 0 THEN NULL ELSE NULL END AS r").Collect();
    }, ErrorCode::Invalid);
    ExpectThrows([&] {
      (void)s.Sql("SELECT COALESCE(CASE WHEN 1 % 0 = 0 THEN NULL ELSE NULL END, 'ok') AS r").Collect();
    }, ErrorCode::Invalid);
    auto r_empty_cond = s.Sql("SELECT COALESCE(CASE WHEN 1 % 0 = 0 THEN NULL ELSE NULL END, 'ok') AS r FROM empty_t").Collect();
    CHECK(r_empty_cond.num_rows() == 0 && r_empty_cond.schema().fields[0].type == Type::Utf8);

    // Same-type VARCHAR casts still allow subsequent explicit casts to Boolean, Decimal128
    // (preserving half-away-from-zero rounding), Float64, Float32, and Date32.
    auto r_vcast = s.Sql(
        "SELECT CAST(CAST('true' AS VARCHAR) AS BOOLEAN) AS b,"
        " CAST(CAST('0.9' AS VARCHAR) AS DECIMAL(4, 0)) AS d,"
        " CAST(CAST('1.25' AS VARCHAR) AS DOUBLE) AS f64,"
        " CAST(CAST('1.25' AS VARCHAR) AS REAL) AS f32,"
        " CAST(CAST('2024-05-01' AS VARCHAR) AS DATE) AS dt").Collect();
    CHECK(BoolValues(r_vcast, 0) == (std::vector<std::optional<bool>>{true}));
    CHECK(IntValues(r_vcast, 1) == (std::vector<std::optional<int64_t>>{1}));
    CHECK(r_vcast.schema().fields[2].type == Type::Float64);
    CHECK(std::abs(Load<double>(detail::Columns(r_vcast.batches()[0])[2], 0) - 1.25) < 1e-12);
    CHECK(r_vcast.schema().fields[3].type == Type::Float32);
    CHECK(std::abs(Load<float>(detail::Columns(r_vcast.batches()[0])[3], 0) - 1.25f) < 1e-6f);
    CHECK(r_vcast.schema().fields[4].type == Type::Date32);
  }

  // Folding must leave failing constant expressions deferred until a row evaluates them.
  {
    auto empty_mod = s.Sql("SELECT 1 % 0 AS r FROM empty_t").Collect();
    CHECK(empty_mod.num_rows() == 0);
    auto empty_ovf = s.Sql("SELECT CAST(1000 AS DECIMAL(2, 0)) AS r FROM empty_t").Collect();
    CHECK(empty_ovf.num_rows() == 0);
    auto empty_cast = s.Sql("SELECT CAST('abc' AS INT) AS r FROM empty_t").Collect();
    CHECK(empty_cast.num_rows() == 0);
    auto safe_branch = s.Sql("SELECT CASE WHEN x > 0 THEN 1 % 0 ELSE x END AS r FROM t ORDER BY id").Collect();
    CHECK(IntValues(safe_branch, 0) == (std::vector<std::optional<int64_t>>{-5, 0}));
    auto short_circuit = s.Sql("SELECT CASE WHEN false THEN 1 % 0 ELSE 42 END AS r").Collect();
    CHECK(IntValues(short_circuit, 0) == (std::vector<std::optional<int64_t>>{42}));
    ExpectThrows([&] { (void)s.Sql("SELECT 1 % 0 AS r FROM t").Collect(); }, ErrorCode::Invalid);
    ExpectThrows([&] { (void)s.Sql("SELECT CAST(1000 AS DECIMAL(2, 0)) AS r FROM t").Collect(); }, ErrorCode::Invalid);
    ExpectThrows([&] { (void)s.Sql("SELECT CAST('abc' AS INT) AS r FROM t").Collect(); }, ErrorCode::Invalid);
  }

  // Constant folding handles NULL results and all scalar types, including large text/binary.
  {
    auto null_res = s.Sql("SELECT 1 + CAST(NULL AS INT) AS a, NULLIF(5, 5) AS b, NULLIF(5, 6) AS c").Collect();
    CHECK(IntValues(null_res, 0) == (std::vector<std::optional<int64_t>>{std::nullopt}));
    CHECK(IntValues(null_res, 1) == (std::vector<std::optional<int64_t>>{std::nullopt}));
    CHECK(IntValues(null_res, 2) == (std::vector<std::optional<int64_t>>{5}));

    auto text_res = s.Sql("SELECT LOWER(CAST('HELLO' AS VARCHAR)) AS a, UPPER('ab' || 'cd') AS b").Collect();
    CHECK(StringValues(text_res, 0) == (std::vector<std::optional<std::string>>{"hello"}));
    CHECK(StringValues(text_res, 1) == (std::vector<std::optional<std::string>>{"ABCD"}));
  }
}

#ifdef QUIXOTE_TEST_PARQUET
void ParquetSqlTests() {
  auto rt = MakeTestRuntime({2, 1, 16 << 20});
  Session s(rt, 4 << 20);
  const auto tmp = std::filesystem::temp_directory_path() / "quixote_sql_parquet_test.parquet";
  const auto tmp_rg = std::filesystem::temp_directory_path() / "quixote_sql_parquet_fold_test.parquet";
  std::filesystem::remove(tmp);
  std::filesystem::remove(tmp_rg);

  // Without EnableParquetSql, read_parquet, bare file literals, and COPY fail cleanly with NotImplemented
  ExpectThrows([&] { (void)s.Sql("SELECT * FROM read_parquet('" + tmp.string() + "')"); }, ErrorCode::NotImplemented);
  ExpectThrows([&] { (void)s.Sql("SELECT * FROM '" + tmp.string() + "'"); }, ErrorCode::NotImplemented);

  EnableParquetSql(s);
  s.RegisterTable("src", TwoIntTable("id", "v", {1, 2, 3}, {10, 20, 30}));
  s.Execute("COPY (SELECT id, v FROM src ORDER BY id) TO '" + tmp.string() + "' (FORMAT PARQUET)");

  // Cancel Parquet COPY right after StartWrite registers its sink; no output file is published.
  {
    const auto cancelled_tmp = std::filesystem::temp_directory_path() / "quixote_sql_parquet_cancel_test.parquet";
    std::filesystem::remove(cancelled_tmp);
    auto blocking_copy = std::make_shared<BlockingCancelSource>(Schema{{{"x", Type::Int64, false, {}}}, {}});
    s.RegisterQuery("blocking_pq_copy_src", s.FromSource(blocking_copy));
    auto stmt_copy =
        sql::ParseStatement("COPY (SELECT x FROM blocking_pq_copy_src) TO '" + cancelled_tmp.string() + "' (FORMAT PARQUET)");
    const auto caller_tid = std::this_thread::get_id();
    std::atomic<bool> cancel_flag{false};
    int caller_calls = 0;
    ExpectThrows([&] {
      (void)sql::ExecuteStatement(s, stmt_copy, {}, {}, {}, [&] {
        if (std::this_thread::get_id() != caller_tid) return cancel_flag.load();
        if (++caller_calls < 3) return false;
        blocking_copy->WaitEntered();
        cancel_flag.store(true);
        return true;
      });
    }, ErrorCode::Cancelled);
    CHECK(caller_calls == 3 && blocking_copy->cancelled_);
    CHECK(!std::filesystem::exists(cancelled_tmp));
    CHECK(s.Unregister("blocking_pq_copy_src"));
  }

  // Cancelling COPY with OVERWRITE true before publication never overwrites the existing destination.
  {
    const auto overwrite_tmp = std::filesystem::temp_directory_path() / "quixote_sql_parquet_overwrite_cancel.parquet";
    std::filesystem::remove(overwrite_tmp);
    s.Execute("COPY (SELECT 99 AS x) TO '" + overwrite_tmp.string() + "' (FORMAT PARQUET)");
    std::atomic<bool> cancel_flag{false};
    struct CancelBeforePublishSource final : BatchSource {
      CancelBeforePublishSource(Schema schema, std::atomic<bool>& flag) : schema_(std::move(schema)), flag_(flag) {}
      const Schema& schema() const override { return schema_; }
      std::optional<Batch> Next() override {
        if (emitted_) return std::nullopt;
        emitted_ = true;
        flag_.store(true);
        return FixtureBatch(schema_, {{Cell{int64_t{1}}}});
      }
      void RequestCancel() noexcept override {}
      Schema schema_;
      std::atomic<bool>& flag_;
      bool emitted_ = false;
    };
    auto src_cancel = std::make_shared<CancelBeforePublishSource>(Schema{{{"x", Type::Int64, false, {}}}, {}}, cancel_flag);
    s.RegisterQuery("overwrite_cancel_src", s.FromSource(src_cancel));
    auto stmt_overwrite = sql::ParseStatement(
        "COPY (SELECT x FROM overwrite_cancel_src) TO '" + overwrite_tmp.string() + "' (FORMAT PARQUET, OVERWRITE true)");
    ExpectThrows([&] {
      (void)sql::ExecuteStatement(s, stmt_overwrite, {}, {}, {}, [&] { return cancel_flag.load(); });
    }, ErrorCode::Cancelled);
    auto kept = s.Sql("SELECT x FROM read_parquet('" + overwrite_tmp.string() + "')").Collect();
    CHECK(IntValues(kept, 0) == (std::vector<std::optional<int64_t>>{99}));
    CHECK(s.Unregister("overwrite_cancel_src"));
    std::filesystem::remove(overwrite_tmp);
  }

  // When COPY finishes publishing before a late cancellation check, ExecuteStatement preserves success.
  {
    const auto completed_tmp = std::filesystem::temp_directory_path() / "quixote_sql_parquet_late_cancel.parquet";
    std::filesystem::remove(completed_tmp);
    auto stmt_done = sql::ParseStatement("COPY (SELECT 42 AS x) TO '" + completed_tmp.string() + "' (FORMAT PARQUET)");
    const auto caller_tid = std::this_thread::get_id();
    int caller_calls = 0;
    (void)sql::ExecuteStatement(s, stmt_done, {}, {}, {}, [&] {
      if (std::this_thread::get_id() != caller_tid) return false;
      if (++caller_calls < 3) return false;
      const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
      while (!std::filesystem::exists(completed_tmp) && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
      }
      CHECK(std::filesystem::exists(completed_tmp));
      // Wait for the runtime query to finish recording Phase::Done before cancelling.
      while (rt->stats().active_reserved_bytes != 0 && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::yield();
      }
      return true;
    });
    CHECK(caller_calls == 3);
    auto published = s.Sql("SELECT x FROM read_parquet('" + completed_tmp.string() + "')").Collect();
    CHECK(IntValues(published, 0) == (std::vector<std::optional<int64_t>>{42}));
    std::filesystem::remove(completed_tmp);
  }

  // read_parquet table function and bare file literal
  auto r1 = s.Sql("SELECT SUM(v) AS total FROM read_parquet('" + tmp.string() + "')").Collect();
  CHECK(IntValues(r1, 0) == (std::vector<std::optional<int64_t>>{60}));
  auto r1b = s.Sql("SELECT SUM(p.v) AS total FROM '" + tmp.string() + "' AS p").Collect();
  CHECK(IntValues(r1b, 0) == (std::vector<std::optional<int64_t>>{60}));

  // DESCRIBE on bare Parquet literal
  auto desc = s.Sql("DESCRIBE '" + tmp.string() + "'").Collect();
  CHECK(desc.num_rows() == 2);

  // RegisterParquet catalog entry
  RegisterParquet(s, "pq_tbl", tmp.string());
  auto r2 = s.Sql("SELECT id FROM pq_tbl WHERE v >= 20 ORDER BY id").Collect();
  CHECK(IntValues(r2, 0) == (std::vector<std::optional<int64_t>>{2, 3}));

  // Constant-folded filter expressions must prune Parquet row groups.
  s.RegisterTable("rg_src", TwoIntTable("id", "v", {1, 2, 3, 4}, {10, 20, 100, 110}));
  WriteParquet(s.Sql("SELECT id, CAST(v AS SMALLINT) AS s FROM rg_src ORDER BY id"), tmp_rg.string(),
               {.row_group_rows = 2, .page_rows = 2, .overwrite = true});
  RegisterParquet(s, "pq_rg", tmp_rg.string());
  auto stream = s.Sql("SELECT id FROM pq_rg WHERE s >= 50 + 50 ORDER BY id").Stream({.profile = true});
  std::vector<int64_t> ids;
  while (auto batch = stream.Next()) {
    const auto& data = detail::Columns(*batch)[0];
    for (uint64_t r = 0; r < batch->num_rows(); ++r) ids.push_back(Load<int64_t>(data, data.offset + r));
  }
  CHECK(ids == (std::vector<int64_t>{3, 4}));
  auto prof = stream.profile();
  CHECK(prof.has_value());
  bool found_scan = false;
  for (const auto& op : prof->operators) {
    if (op.name == "ParquetScan") {
      found_scan = true;
      CHECK(op.row_groups_total == 2);
      CHECK(op.row_groups_pruned == 1);
    }
  }
  CHECK(found_scan);

  // Multi-row-group Parquet TopK and Sort must preserve exact source tie order
  // across multiple worker contexts (including nulls, offsets, and filters).
  auto rt4 = MakeTestRuntime({4, 2, 32 << 20});
  Session s4(rt4, 16 << 20);
  EnableParquetSql(s4);
  const auto tmp_ties = std::filesystem::temp_directory_path() / "quixote_sql_parquet_ties_test.parquet";
  std::filesystem::remove(tmp_ties);
  {
    std::vector<std::optional<int64_t>> row_ids, keys;
    for (int64_t i = 0; i < 160; ++i) {
      row_ids.push_back(i);
      if (i % 7 == 0) keys.push_back(std::nullopt);
      else keys.push_back((i * 13) % 5);  // heavy ties across all row groups
    }
    Table ref = TwoIntTable("id", "k", row_ids, keys);
    s4.RegisterTable("ref_ties", ref);
    WriteParquet(s4.Sql("SELECT id, k FROM ref_ties"), tmp_ties.string(),
                 {.row_group_rows = 20, .page_rows = 10, .overwrite = true});
    RegisterParquet(s4, "pq_ties", tmp_ties.string());

    auto check_same = [&](const std::string& ref_sql, const std::string& pq_sql, bool expect_topk) {
      auto expected = s4.Sql(ref_sql).Collect({.max_contexts = 1});
      auto pq_stream = s4.Sql(pq_sql).Stream({.max_contexts = 4, .profile = true});
      std::vector<Batch> batches;
      while (auto b = pq_stream.Next()) batches.push_back(std::move(*b));
      auto actual = Table::FromBatches(expected.schema(), std::move(batches));
      CHECK(IntValues(actual, 0) == IntValues(expected, 0));
      if (expected.schema().fields.size() > 1) CHECK(IntValues(actual, 1) == IntValues(expected, 1));
      if (expect_topk) {
        auto p = pq_stream.profile();
        CHECK(p.has_value());
        bool has_topk = false, has_sort = false;
        for (const auto& op : p->operators) {
          if (op.name == "TopK") has_topk = true;
          if (op.name == "Sort") has_sort = true;
        }
        CHECK(has_topk);
        CHECK(!has_sort);
      }
    };

    check_same("SELECT id FROM ref_ties ORDER BY k DESC NULLS LAST LIMIT 15",
               "SELECT id FROM pq_ties ORDER BY k DESC NULLS LAST LIMIT 15", true);
    check_same("SELECT id FROM ref_ties ORDER BY k DESC NULLS FIRST LIMIT 15 OFFSET 5",
               "SELECT id FROM pq_ties ORDER BY k DESC NULLS FIRST LIMIT 15 OFFSET 5", true);
    check_same("SELECT id, k FROM ref_ties ORDER BY k ASC NULLS FIRST LIMIT 25",
               "SELECT id, k FROM pq_ties ORDER BY k ASC NULLS FIRST LIMIT 25", true);
    check_same("SELECT id, k FROM ref_ties WHERE id % 2 = 0 ORDER BY k DESC NULLS LAST LIMIT 12",
               "SELECT id, k FROM pq_ties WHERE id % 2 = 0 ORDER BY k DESC NULLS LAST LIMIT 12", true);
    check_same("SELECT id, k FROM ref_ties ORDER BY k DESC NULLS LAST",
               "SELECT id, k FROM pq_ties ORDER BY k DESC NULLS LAST", false);
  }
  std::filesystem::remove(tmp_ties);

  // Glob expansion (*, ?, [...], **), list of globs, literal bracket filename, and symlink cycle guard
  const auto root = std::filesystem::temp_directory_path() / "quixote_sql_parquet_globs";
  std::filesystem::remove_all(root);
  std::filesystem::create_directories(root / "sub" / "deep");
  s.RegisterTable("p0", TwoIntTable("id", "v", {1}, {10}));
  s.RegisterTable("p1", TwoIntTable("id", "v", {2}, {20}));
  s.RegisterTable("p2", TwoIntTable("id", "v", {3}, {30}));
  s.RegisterTable("p3", TwoIntTable("id", "v", {4}, {40}));
  s.Execute("COPY (SELECT id, v FROM p0) TO '" + (root / "part-0.parquet").string() + "' (FORMAT PARQUET)");
  s.Execute("COPY (SELECT id, v FROM p1) TO '" + (root / "part-1.parquet").string() + "' (FORMAT PARQUET)");
  s.Execute("COPY (SELECT id, v FROM p2) TO '" + (root / "sub" / "part-2.parquet").string() + "' (FORMAT PARQUET)");
  s.Execute("COPY (SELECT id, v FROM p3) TO '" + (root / "sub" / "deep" / "part-3.parquet").string() + "' (FORMAT PARQUET)");
  s.Execute("COPY (SELECT id, v FROM p0) TO '" + (root / "file[1].parquet").string() + "' (FORMAT PARQUET)");
  std::error_code sym_ec;
  std::filesystem::create_directory_symlink(root, root / "sub" / "loop", sym_ec);

  auto g_star = s.Sql("SELECT SUM(v) FROM '" + (root / "part-*.parquet").string() + "'").Collect();
  CHECK(IntValues(g_star, 0) == (std::vector<std::optional<int64_t>>{30}));
  auto g_qmark = s.Sql("SELECT SUM(v) FROM read_parquet('" + (root / "part-?.parquet").string() + "')").Collect();
  CHECK(IntValues(g_qmark, 0) == (std::vector<std::optional<int64_t>>{30}));
  auto g_class = s.Sql("SELECT SUM(v) FROM '" + (root / "part-[0-0].parquet").string() + "'").Collect();
  CHECK(IntValues(g_class, 0) == (std::vector<std::optional<int64_t>>{10}));
  auto g_neg = s.Sql("SELECT SUM(v) FROM '" + (root / "part-[!0].parquet").string() + "'").Collect();
  CHECK(IntValues(g_neg, 0) == (std::vector<std::optional<int64_t>>{20}));
  auto g_rec = s.Sql("SELECT SUM(v) FROM '" + (root / "**" / "part-*.parquet").string() + "'").Collect();
  CHECK(IntValues(g_rec, 0) == (std::vector<std::optional<int64_t>>{100}));
  auto g_list = s.Sql("SELECT SUM(v) FROM read_parquet(['" + (root / "part-0.parquet").string() + "', '" +
                      (root / "sub" / "**" / "*.parquet").string() + "'])").Collect();
  CHECK(IntValues(g_list, 0) == (std::vector<std::optional<int64_t>>{80}));
  auto g_lit_bracket = s.Sql("SELECT SUM(v) FROM '" + (root / "file[1].parquet").string() + "'").Collect();
  CHECK(IntValues(g_lit_bracket, 0) == (std::vector<std::optional<int64_t>>{10}));

  // ScanParquet and RegisterParquet expand globs too
  auto scan_glob = ScanParquet(s, (root / "**" / "part-*.parquet").string()).Collect();
  CHECK(scan_glob.num_rows() == 4);
  RegisterParquet(s, "pq_glob", std::vector<std::string>{(root / "part-*.parquet").string(),
                                                         (root / "sub" / "part-*.parquet").string()});
  auto r_glob = s.Sql("SELECT SUM(v) FROM pq_glob").Collect();
  CHECK(IntValues(r_glob, 0) == (std::vector<std::optional<int64_t>>{60}));

  // Registered literal path with glob characters must not re-expand as a glob if deleted later.
  s.Execute("COPY (SELECT id, v FROM p1) TO '" + (root / "file1.parquet").string() + "' (FORMAT PARQUET)");
  RegisterParquet(s, "pq_lit_bracket", (root / "file[1].parquet").string());
  auto r_lit = s.Sql("SELECT SUM(v) FROM pq_lit_bracket").Collect();
  CHECK(IntValues(r_lit, 0) == (std::vector<std::optional<int64_t>>{10}));
  std::filesystem::remove(root / "file[1].parquet");
  ExpectThrows([&] { (void)s.Sql("SELECT SUM(v) FROM pq_lit_bracket"); }, ErrorCode::IO);

  // Unmatched glob reports ErrorCode::IO
  ExpectThrows([&] { (void)s.Sql("SELECT * FROM '" + (root / "nope-*.parquet").string() + "'"); }, ErrorCode::IO);

  // Repeated ** and alternating **/*/** patterns deduplicate visited (dir, segment) states instead of
  // revisiting directories combinatorially.
  {
    constexpr int depth = 12;
    auto deep = root / "chain";
    for (int i = 0; i < depth; ++i) deep /= "d";
    std::filesystem::create_directories(deep);
    s.Execute("COPY (SELECT id, v FROM p0) TO '" + (deep / "leaf.parquet").string() + "' (FORMAT PARQUET)");

    // Adjacent ** segments collapse, so each of the depth + 1 directories is opened once.
    size_t collapsed_visits = 0;
    const auto collapsed = detail::CatalogAccess::ExpandFilePath(
        (root / "chain" / "**" / "**" / "**" / "leaf.parquet").string(), "parquet", {}, &collapsed_visits);
    CHECK(collapsed.size() == 1);
    CHECK(collapsed_visits == depth + 1);

    // Alternating **/*/** would revisit directories combinatorially without (dir, segment) memoization;
    // with deduplication, each directory is opened at most once per glob segment.
    auto pattern = root / "chain";
    for (int i = 0; i < 6; ++i) pattern = pattern / "**" / "*";
    pattern = pattern / "**" / "leaf.parquet";
    size_t alternating_visits = 0;
    const auto matched = detail::CatalogAccess::ExpandFilePath(pattern.string(), "parquet", {}, &alternating_visits);
    CHECK(matched.size() == 1);
    CHECK(alternating_visits <= static_cast<size_t>((depth + 1) * 13));
    auto g_chain = s.Sql("SELECT SUM(v) FROM '" + pattern.string() + "'").Collect();
    CHECK(IntValues(g_chain, 0) == (std::vector<std::optional<int64_t>>{10}));
  }

  // Stateful cancellation callbacks verify polling after discovery starts: once while opening queued
  // empty subdirectories in a recursive glob, and once inside plain-directory expansion.
  {
    const auto empty_tree = root / "empty_tree";
    for (int i = 0; i < 300; ++i) std::filesystem::create_directories(empty_tree / ("d" + std::to_string(i)));
    int calls = 0;
    ExpectThrows([&] {
      (void)detail::CatalogAccess::ExpandFilePath(
          (empty_tree / "**").string(), "parquet", [&] {
            if (++calls >= 4) throw EngineError(ErrorCode::Cancelled, "cancelled");
          });
    }, ErrorCode::Cancelled);
    CHECK(calls == 4);
  }
  {
    const auto plain_dir = root / "plain_dir";
    std::filesystem::create_directories(plain_dir);
    for (int i = 0; i < 260; ++i) std::ofstream(plain_dir / ("f" + std::to_string(i) + ".parquet"));
    int calls = 0;
    ExpectThrows([&] {
      (void)detail::CatalogAccess::ExpandFilePath(
          plain_dir.string(), "parquet", [&] {
            if (++calls >= 2) throw EngineError(ErrorCode::Cancelled, "cancelled");
          });
    }, ErrorCode::Cancelled);
    CHECK(calls == 2);
  }

  std::filesystem::remove_all(root);

  // Direct Parquet FetchPositions scan tests + native SQL late-topk tests.
  {
    const auto dir = MakeTestDirectory("quixote-sql-late-topk");
    const auto pq_single = (dir / "wide.parquet").string();
    const auto pq_part1 = (dir / "part1.parquet").string();
    const auto pq_part2 = (dir / "part2.parquet").string();

    // 2000 rows: 10 row groups of 200 rows, 4 pages of 50 rows each.
    std::vector<std::optional<int64_t>> ids, keys;
    std::vector<std::optional<std::string>> labels;
    ids.reserve(2000);
    keys.reserve(2000);
    labels.reserve(2000);
    for (int64_t i = 0; i < 2000; ++i) {
      ids.push_back(i);
      if (i % 125 == 42) keys.push_back(100);  // 8 tied winners in part1 (0..999) and 8 in part2 (1000..1999)
      else if (i % 19 == 0) keys.push_back(std::nullopt);
      else keys.push_back((i * 37) % 23);  // heavy ties across every RG & page
      if (i % 11 == 0) labels.push_back(std::nullopt);
      else labels.push_back("row_" + std::to_string(i));
    }
    auto make_wide = [&](int64_t start, int64_t count) {
      std::vector<std::optional<int64_t>> sub_id(ids.begin() + start, ids.begin() + start + count);
      std::vector<std::optional<int64_t>> sub_k(keys.begin() + start, keys.begin() + start + count);
      std::vector<std::optional<std::string>> sub_l(labels.begin() + start, labels.begin() + start + count);
      Table t_id_l = IntUtf8Table("id", "label", std::move(sub_id), std::move(sub_l));
      Table t_k = IntTable("k", std::move(sub_k));
      Schema combined{{{"id", Type::Int64, true}, {"k", Type::Int64, true}, {"label", Type::Utf8, true}}};
      auto c0 = detail::Columns(t_id_l.batches()[0])[0];
      auto c1 = detail::Columns(t_k.batches()[0])[0];
      auto c2 = detail::Columns(t_id_l.batches()[0])[1];
      auto ledger = std::make_shared<detail::MemoryLedger>();
      auto budget = std::make_shared<detail::QueryBudget>(ledger, 16 << 20);
      std::array<detail::Column, 3> cols{c0, c1, c2};
      return Table::FromBatches(combined, {detail::MakeBatch(budget, combined, static_cast<uint64_t>(count), cols)});
    };

    Table full_ref = make_wide(0, 2000);
    s4.RegisterTable("wide_ref", full_ref);
    WriteParquet(s4.Sql("SELECT id, k, label FROM wide_ref"), pq_single,
                 {.row_group_rows = 200, .page_rows = 50, .overwrite = true});
    s4.RegisterTable("part1_ref", make_wide(0, 1000));
    s4.RegisterTable("part2_ref", make_wide(1000, 1000));
    WriteParquet(s4.Sql("SELECT id, k, label FROM part1_ref"), pq_part1,
                 {.row_group_rows = 200, .page_rows = 50, .overwrite = true});
    WriteParquet(s4.Sql("SELECT id, k, label FROM part2_ref"), pq_part2,
                 {.row_group_rows = 200, .page_rows = 50, .overwrite = true});
    RegisterParquet(s4, "wide_pq", pq_single);
    RegisterParquet(s4, "wide_multi", std::vector<std::string>{pq_part1, pq_part2});

    // Direct ScanPlan::FetchPositions checks.
    {
      auto ledger = detail::RuntimeAccess::Ledger(detail::RuntimeAccess::Bind(s4));
      auto scan = detail::parquet_scan::MakeScan(detail::parquet_scan::OpenFile(pq_single), ledger, std::nullopt);
      CHECK(scan->CanFetchPositions());
      CHECK(scan->EstimatedRows() == std::optional<uint64_t>{2000});

      auto make_pos = [](std::initializer_list<uint64_t> items) {
        return std::make_shared<std::pmr::vector<uint64_t>>(items);
      };
      // Invalid position requests rejected.
      ExpectThrows([&] { (void)scan->FetchPositions(nullptr); }, ErrorCode::Invalid);
      ExpectThrows([&] { (void)scan->FetchPositions(make_pos({5, 5})); }, ErrorCode::Invalid);
      ExpectThrows([&] { (void)scan->FetchPositions(make_pos({10, 3})); }, ErrorCode::Invalid);
      ExpectThrows([&] { (void)scan->FetchPositions(make_pos({2000})); }, ErrorCode::Invalid);

      auto run_fetch = [&](std::pmr::vector<uint64_t> pos, bool check_pruning = false) {
        auto fetched_plan = scan->FetchPositions(std::make_shared<std::pmr::vector<uint64_t>>(pos));
        CHECK(fetched_plan && fetched_plan->IsPositionFetch());
        auto q = detail::QueryAccess::Make(s4, std::make_shared<detail::Input>(fetched_plan));
        auto res = q.Collect({.max_contexts = 4, .profile = true});
        auto got_ids = IntValues(res, 0);
        CHECK(got_ids.size() == pos.size());
        for (size_t i = 0; i < pos.size(); ++i) CHECK(got_ids[i] == static_cast<int64_t>(pos[i]));
        if (check_pruning) {
          auto p = res.profile();
          CHECK(p.has_value());
          bool found_fetch = false;
          for (const auto& op : p->operators) {
            if (op.name == "Fetch") {
              found_fetch = true;
              CHECK(op.row_groups_total == 10);
              CHECK(op.row_groups_pruned == 9);
              CHECK(op.pages_pruned > 0);
            }
          }
          CHECK(found_fetch);
        }
      };

      // Empty, single row in middle (prunes 9/10 RGs + pages), boundaries, and every row.
      run_fetch({});
      run_fetch({1125}, true);
      run_fetch({0, 49, 50, 199, 200, 1999});
      std::pmr::vector<uint64_t> all_pos(2000);
      for (uint64_t i = 0; i < 2000; ++i) all_pos[i] = i;
      run_fetch(std::move(all_pos));
    }

    // Later-column offset-index ResourceLimit fallback: column 0's offset index fits,
    // a later column's ReadLocations exceeds the query budget, and sequential fallback
    // must complete cleanly without reusing freed page locations (exercised under ASan).
    {
      constexpr int64_t n_rows = 10000;
      std::vector<std::optional<int64_t>> c0(n_rows), c1(n_rows);
      for (int64_t i = 0; i < n_rows; ++i) {
        c0[i] = i;
        c1[i] = i * 3 + 7;
      }
      const auto pq_idx = (dir / "many_pages.parquet").string();
      s4.RegisterTable("many_pages_ref", TwoIntTable("id", "val", std::move(c0), std::move(c1)));
      // 1 row group of 10,000 rows with 5 rows/page -> 2,000 pages per column (~48 KiB
      // locations + ~30 KiB wire bytes per column).
      WriteParquet(s4.Sql("SELECT id, val FROM many_pages_ref"), pq_idx,
                   {.row_group_rows = n_rows, .page_rows = 5, .overwrite = true});

      auto tight_rt = MakeTestRuntime({1, 1, 2 << 20});
      auto ledger = detail::RuntimeAccess::Ledger(detail::RuntimeAccess::Bind(Session(tight_rt, 1 << 20)));
      auto scan = detail::parquet_scan::MakeScan(detail::parquet_scan::OpenFile(pq_idx), ledger, std::nullopt);
      auto fetched = scan->FetchPositions(std::make_shared<std::pmr::vector<uint64_t>>(
          std::initializer_list<uint64_t>{7777}));
      // Baseline with ample memory uses offset indexes for both columns (minimal io_reads).
      uint64_t indexed_reads = 0;
      {
        Session wide_s(tight_rt, 1 << 20);
        auto res = detail::QueryAccess::Make(wide_s, std::make_shared<detail::Input>(fetched))
            .Collect({.max_contexts = 1, .profile = true});
        CHECK(IntValues(res, 0) == (std::vector<std::optional<int64_t>>{7777}));
        CHECK(IntValues(res, 1) == (std::vector<std::optional<int64_t>>{7777 * 3 + 7}));
        auto prof = res.profile();
        CHECK(prof.has_value());
        for (const auto& op : prof->operators)
          if (op.name == "Fetch") indexed_reads = op.io_reads;
        CHECK(indexed_reads > 0);
      }
      // Sweep tight budgets spanning the window where column 0's offset index fits
      // while column 1's offset index exceeds the budget, forcing sequential fallback
      // (more io_reads than indexed access) without reusing freed page locations.
      bool saw_fallback_success = false;
      for (uint64_t lim = 64ULL << 10; lim <= (256ULL << 10); lim += (8ULL << 10)) {
        Session tight_s(tight_rt, lim);
        try {
          auto res = detail::QueryAccess::Make(tight_s, std::make_shared<detail::Input>(fetched))
              .Collect({.max_contexts = 1, .profile = true});
          CHECK(IntValues(res, 0) == (std::vector<std::optional<int64_t>>{7777}));
          CHECK(IntValues(res, 1) == (std::vector<std::optional<int64_t>>{7777 * 3 + 7}));
          uint64_t reads = 0;
          auto prof = res.profile();
          CHECK(prof.has_value());
          for (const auto& op : prof->operators)
            if (op.name == "Fetch") reads = op.io_reads;
          if (reads > indexed_reads) saw_fallback_success = true;
        } catch (const EngineError& e) {
          CHECK(e.code() == ErrorCode::ResourceLimit);
        }
        CHECK(tight_rt->stats().working_live_bytes == 0);
      }
      CHECK(saw_fallback_success);
    }

    // End-to-end SQL late-topk checks on single-file and multi-file Parquet.
    auto check_late = [&](const std::string& ref_sql, const std::string& pq_sql, bool expect_late) {
      auto expected = s4.Sql(ref_sql).Collect({.max_contexts = 1});
      auto actual = s4.Sql(pq_sql).Collect({.max_contexts = 4, .profile = true});
      CHECK(actual.num_rows() == expected.num_rows());
      CHECK(actual.schema() == expected.schema());
      CHECK(IntValues(actual, 0) == IntValues(expected, 0));
      for (size_t c = 0; c < actual.schema().fields.size(); ++c) {
        if (actual.schema().fields[c].type == Type::Utf8)
          CHECK(StringValues(actual, c) == StringValues(expected, c));
      }
      auto p = actual.profile();
      CHECK(p.has_value());
      bool has_topk = false, has_fetch = false, has_gather = false;
      for (const auto& op : p->operators) {
        if (op.name == "TopK") has_topk = true;
        if (op.name == "Fetch") has_fetch = true;
        if (op.name == "RankGather") has_gather = true;
      }
      CHECK(has_fetch == expect_late);
      CHECK(has_gather == expect_late);
      if (expect_late) CHECK(has_topk);
      return actual;
    };

    // Eligible: K=10 <= 2000/64=31, defers id & label.
    check_late("SELECT id, k, label FROM wide_ref ORDER BY k DESC NULLS LAST LIMIT 10",
               "SELECT id, k, label FROM wide_pq ORDER BY k DESC NULLS LAST LIMIT 10", true);
    check_late("SELECT id, k, label FROM wide_ref ORDER BY k DESC NULLS FIRST LIMIT 10 OFFSET 5",
               "SELECT id, k, label FROM wide_pq ORDER BY k DESC NULLS FIRST LIMIT 10 OFFSET 5", true);
    // Multi-file Parquet with tied winners spanning BOTH part1 (0..999) and part2 (1000..1999).
    {
      auto multi_res = check_late("SELECT id, k, label FROM wide_ref ORDER BY k DESC NULLS LAST LIMIT 15",
                                  "SELECT id, k, label FROM wide_multi ORDER BY k DESC NULLS LAST LIMIT 15", true);
      auto multi_ids = IntValues(multi_res, 0);
      bool has_part1 = false, has_part2 = false;
      for (const auto& id : multi_ids) {
        CHECK(id.has_value());
        if (*id < 1000) has_part1 = true;
        if (*id >= 1000) has_part2 = true;
      }
      CHECK(has_part1 && has_part2);
    }
    // Unselected sort key (SQL limit before drop-extra + late materialization).
    check_late("SELECT id, label FROM wide_ref ORDER BY k ASC NULLS FIRST LIMIT 12",
               "SELECT id, label FROM wide_pq ORDER BY k ASC NULLS FIRST LIMIT 12", true);
    // Filter leaving 0 rows.
    check_late("SELECT id, k, label FROM wide_ref WHERE k > 1000 ORDER BY k DESC LIMIT 10",
               "SELECT id, k, label FROM wide_pq WHERE k > 1000 ORDER BY k DESC LIMIT 10", true);
    // Decline: no physical column saved.
    check_late("SELECT k FROM wide_ref ORDER BY k DESC LIMIT 10",
               "SELECT k FROM wide_pq ORDER BY k DESC LIMIT 10", false);
    // Decline: K > total_rows / 64 (100 > 31).
    check_late("SELECT id, k, label FROM wide_ref ORDER BY k DESC LIMIT 100",
               "SELECT id, k, label FROM wide_pq ORDER BY k DESC LIMIT 100", false);
    // Decline: LIMIT 0.
    check_late("SELECT id, k, label FROM wide_ref ORDER BY k DESC LIMIT 0",
               "SELECT id, k, label FROM wide_pq ORDER BY k DESC LIMIT 0", false);
    // A modulo by zero on a losing row does not count, but as the key it is needed for each row.
    {
      std::vector<std::optional<int64_t>> big_k(2000), big_p(2000);
      for (int64_t i = 0; i < 2000; ++i) {
        big_k[i] = i;
        big_p[i] = (i == 0) ? 0 : i;
      }
      const auto pq_ovf = (dir / "overflow.parquet").string();
      s4.RegisterTable("ovf_ref", TwoIntTable("k", "p", big_k, big_p));
      WriteParquet(s4.Sql("SELECT k, p FROM ovf_ref"), pq_ovf,
                   {.row_group_rows = 200, .page_rows = 50, .overwrite = true});
      RegisterParquet(s4, "ovf_pq", pq_ovf);
      // Row 0 has k=0 (losing row for ORDER BY k DESC LIMIT 5) and p=0.
      for (const std::string table : {"ovf_ref", "ovf_pq"}) {
        CHECK(IntValues(s4.Sql("SELECT 100 % p AS q, k FROM " + table + " ORDER BY k DESC LIMIT 5").Collect(), 0) ==
              std::vector<std::optional<int64_t>>(5, 100));
        ExpectThrows([&] { (void)s4.Sql("SELECT k, 100 % p AS q FROM " + table + " ORDER BY q DESC LIMIT 5").Collect(); }, ErrorCode::Invalid);
      }
    }
    std::filesystem::remove_all(dir);
  }
  std::filesystem::remove(tmp);
  std::filesystem::remove(tmp_rg);
}
#endif

void TopKUnselectedSortKeyTests() {
  auto rt = MakeTestRuntime({2, 1, 16 << 20});
  Session s(rt, 4 << 20);
  s.RegisterTable("items", TwoIntTable("id", "score", {1, 2, 3, 4, 5}, {30, 50, 50, 10, 40}));

  auto check_topk = [&](const std::string& sql, const std::vector<std::optional<int64_t>>& expected) {
    auto stream = s.Sql(sql).Stream({.profile = true});
    std::vector<Batch> batches;
    while (auto b = stream.Next()) batches.push_back(std::move(*b));
    auto table = Table::FromBatches(Schema{{{"id", Type::Int64}}}, std::move(batches));
    CHECK(IntValues(table, 0) == expected);
    auto prof = stream.profile();
    CHECK(prof.has_value());
    bool has_topk = false, has_sort = false;
    for (const auto& op : prof->operators) {
      if (op.name == "TopK") has_topk = true;
      if (op.name == "Sort") has_sort = true;
    }
    CHECK(has_topk);
    CHECK(!has_sort);
  };

  check_topk("SELECT id FROM items ORDER BY score DESC LIMIT 3", {2, 3, 5});
  check_topk("SELECT id FROM items ORDER BY score DESC LIMIT 2 OFFSET 1", {3, 5});
  check_topk("SELECT id FROM items ORDER BY score * -1 LIMIT 2", {2, 3});

  // LIMIT 0 with unselected sort key still returns empty table with right schema.
  auto empty = s.Sql("SELECT id FROM items ORDER BY score DESC LIMIT 0").Collect();
  CHECK(empty.num_rows() == 0);
  CHECK(empty.schema().fields.size() == 1);
  CHECK(empty.schema().fields[0].name == "id");
}

// Estimates for a join read the bounds of the columns they use and of no others. In a file
// with many row groups and columns, reading them all takes most of the time to plan.
void EstimatesAskForTheColumnsTheyUseTests() {
  struct RecordingScan final : detail::ScanPlan {
    const Schema fields{{{"k", Type::Int64, false, {}}, {"j", Type::Int64, false, {}}, {"d", Type::Int64, false, {}},
                         {"v", Type::Int64, false, {}}, {"w", Type::Int64, false, {}}}, {}};
    mutable std::set<std::string> asked;
    const Schema& schema() const override { return fields; }
    std::optional<detail::ScanFilterEstimate> EstimateScan(
        std::span<const std::shared_ptr<const detail::BoundExpr>>, const std::vector<bool>& wanted, size_t /*most_groups*/) const override {
      CHECK(wanted.size() == fields.fields.size());
      detail::ScanFilterEstimate out{1000, 1000, 1, 1, std::vector<detail::ScanColumnStats>(wanted.size())};
      for (size_t c = 0; c < wanted.size(); ++c) {
        if (!wanted[c]) continue;
        asked.insert(fields.fields[c].name);
        out.columns[c] = {true, 0, 999, 0, true, 0, 999};
      }
      return out;
    }
    std::unique_ptr<detail::ScanState> Open(std::shared_ptr<detail::QueryBudget>, const detail::ScanProjection&, size_t,
                                            std::span<const detail::ScanKeyFilter>) const override {
      throw std::logic_error("planning opened a scan");
    }
  };
  Session session(MakeTestRuntime({2, 1, 32 << 20}), 16 << 20);
  const auto a = std::make_shared<RecordingScan>(), b = std::make_shared<RecordingScan>();
  session.RegisterQuery("a", detail::QueryAccess::Make(session, std::make_shared<detail::Input>(a)));
  session.RegisterQuery("b", detail::QueryAccess::Make(session, std::make_shared<detail::Input>(b)));
  using Names = std::set<std::string>;
  int wrong = 0;
  const auto check = [&](const std::string& sql, const Names& from_a, const Names& from_b) {
    a->asked.clear();
    b->asked.clear();
    (void)session.Sql(sql).Explain();
    if (a->asked == from_a && b->asked == from_b) return;
    std::cerr << sql << "\n a:";
    for (const auto& name : a->asked) std::cerr << ' ' << name;
    std::cerr << "\n b:";
    for (const auto& name : b->asked) std::cerr << ' ' << name;
    std::cerr << '\n';
    ++wrong;
  };
  check("SELECT sum(a.v) FROM a JOIN b ON a.k = b.j", {"k"}, {"j"});
  check("SELECT sum(a.v) FROM a, b WHERE a.k = b.k AND a.j = b.j AND a.d < 5", {"k", "j", "d"}, {"k", "j"});
  check("SELECT sum(a.v) FROM a JOIN b ON a.k + a.d = b.k", {}, {"k"});
  // These joins only compare the sizes of their inputs. An expression that can fail keeps the order as it is.
  check("SELECT a.v, b.w FROM a LEFT JOIN b ON a.k = b.k AND b.d IS NULL", {}, {"d"});
  check("SELECT sum(a.v) FROM a JOIN b ON a.k // a.d = b.k", {}, {});
  // The number of groups comes from their keys, and a condition on a sum needs its column.
  check("SELECT q.s FROM (SELECT k AS x, d, sum(v) AS s FROM a GROUP BY k, d) q JOIN b ON q.x = b.k", {"k", "d"}, {"k"});
  check("SELECT q.s FROM (SELECT k AS x, sum(v) AS s FROM a GROUP BY k HAVING sum(v) > 5000) q JOIN b ON q.x = b.k",
        {"k", "v"}, {"k"});
  check("SELECT v FROM a WHERE k IN (SELECT j FROM b WHERE d > 5)", {}, {"d"});
  check("SELECT v FROM a WHERE v > (SELECT avg(w) FROM b WHERE b.k = a.k)", {}, {"k"});
  // One table under two names, each compared by another column.
  check("WITH c AS (SELECT * FROM a WHERE d < 5) SELECT x.v FROM c x JOIN c y ON x.k = y.j JOIN b ON y.k = b.w",
        {"k", "j", "d"}, {"w"});
  // Each side of a UNION ALL has its own name for the key.
  check("SELECT q.v FROM (SELECT k, v FROM a UNION ALL SELECT j, w FROM a) q JOIN b ON q.k = b.k", {"k", "j"}, {"k"});
  CHECK(wrong == 0);
}

void JoinOrderingAndBuildFlipTests() {
  auto rt = MakeTestRuntime({2, 1, 32 << 20});
  Session s(rt, 16 << 20);

  auto make_multi = [](std::vector<std::string> names,
                       std::vector<std::vector<std::optional<int64_t>>> cols) {
    Schema sc;
    for (auto& n : names) sc.fields.push_back({std::move(n), Type::Int64, true, {}});
    return Table::FromBatches(sc, {FixtureBatch(sc, std::move(cols))});
  };
  auto run_profiled = [](const Query& q) -> std::pair<Table, QueryProfile> {
    auto stream = q.Stream({.profile = true});
    std::vector<Batch> batches;
    while (auto b = stream.Next()) batches.push_back(std::move(*b));
    auto tbl = Table::FromBatches(q.schema(), std::move(batches));
    auto prof = stream.profile();
    CHECK(prof.has_value());
    return {std::move(tbl), std::move(*prof)};
  };
  auto max_join_build_rows = [](const QueryProfile& prof) {
    uint64_t mx = 0;
    for (const auto& op : prof.operators) {
      if (op.name == "HashJoin") mx = std::max(mx, op.build_rows);
    }
    return mx;
  };

  // 1. Star join written with small dimension first and huge fact middle:
  //    cost-based DPccp must keep fact (600 rows) on probe side and build dimensions.
  {
    std::vector<std::optional<int64_t>> da_k, da_v, db_k, db_v, f_ak, f_bk, f_amt;
    for (int64_t i = 1; i <= 5; ++i) { da_k.push_back(i); da_v.push_back(i * 10); }
    for (int64_t i = 1; i <= 8; ++i) { db_k.push_back(i); db_v.push_back(i * 100); }
    int64_t expected_sum = 0;
    for (int64_t i = 0; i < 600; ++i) {
      int64_t ak = (i % 5) + 1;
      int64_t bk = (i % 8) + 1;
      int64_t amt = i + 1;
      f_ak.push_back(ak);
      f_bk.push_back(bk);
      f_amt.push_back(amt);
      if (ak == 2 && bk <= 3) expected_sum += amt + ak * 10 + bk * 100;
    }
    s.RegisterTable("dim_a", TwoIntTable("k", "v", da_k, da_v));
    s.RegisterTable("dim_b", TwoIntTable("k", "v", db_k, db_v));
    s.RegisterTable("fact", make_multi({"ak", "bk", "amt"}, {f_ak, f_bk, f_amt}));

    auto q = s.Sql(
        "SELECT SUM(fact.amt + dim_a.v + dim_b.v) AS total "
        "FROM dim_a, fact, dim_b "
        "WHERE dim_a.k = fact.ak AND dim_b.k = fact.bk AND dim_a.k = 2 AND dim_b.k <= 3");
    const std::string plan = q.Explain();
    CHECK(plan.find("cross join") == std::string::npos);
    auto [tbl, prof] = run_profiled(q);
    CHECK(IntValues(tbl, 0) == (std::vector<std::optional<int64_t>>{expected_sum}));
    // Fact (600 rows) must never be built into a hash table.
    CHECK(max_join_build_rows(prof) <= 10);
  }

  // 2. Transitive equality equivalence class: a.k = big.k AND big.k = c.k.
  //    a (4 rows) and c (4 rows) can join directly via derived a.k = c.k without cross join
  //    and without building big (500 rows).
  {
    std::vector<std::optional<int64_t>> ak{1, 2, 3, 4}, av{10, 20, 30, 40};
    std::vector<std::optional<int64_t>> ck{2, 3, 5, 6}, cv{200, 300, 500, 600};
    std::vector<std::optional<int64_t>> bk, bv;
    int64_t expected = 0;
    for (int64_t i = 0; i < 500; ++i) {
      int64_t k = (i % 10) + 1;
      bk.push_back(k);
      bv.push_back(i);
      if (k == 2) expected += 20 + 200 + i;
      if (k == 3) expected += 30 + 300 + i;
    }
    s.RegisterTable("eq_a", TwoIntTable("k", "v", ak, av));
    s.RegisterTable("eq_b", TwoIntTable("k", "v", bk, bv));
    s.RegisterTable("eq_c", TwoIntTable("k", "v", ck, cv));

    auto q = s.Sql(
        "SELECT SUM(eq_a.v + eq_c.v + eq_b.v) "
        "FROM eq_a, eq_b, eq_c WHERE eq_a.k = eq_b.k AND eq_b.k = eq_c.k");
    CHECK(q.Explain().find("cross join") == std::string::npos);
    auto [tbl, prof] = run_profiled(q);
    CHECK(IntValues(tbl, 0) == (std::vector<std::optional<int64_t>>{expected}));
    CHECK(max_join_build_rows(prof) <= 10);

    // Intra-leaf multi-column equivalence class: a.x = b.k AND b.k = a.y MUST NOT drop a.x = a.y!
    s.RegisterTable("same_leaf_a", TwoIntTable("x", "y", {1, 2, 3}, {1, 99, 3}));
    s.RegisterTable("same_leaf_b", IntTable("k", {1, 2, 3}));
    auto same_res = s.Sql(
        "SELECT same_leaf_a.x FROM same_leaf_a, same_leaf_b "
        "WHERE same_leaf_a.x = same_leaf_b.k AND same_leaf_b.k = same_leaf_a.y "
        "ORDER BY same_leaf_a.x").Collect();
    CHECK(IntValues(same_res, 0) == (std::vector<std::optional<int64_t>>{1, 3}));
  }

  // 3. Six-table snowflake in worst-case FROM order (TPC-H Q05 shape):
  //    DPccp must keep lineitem (1200 rows) on probe side and build small dimension subtrees.
  {
    std::vector<std::optional<int64_t>> rk{1, 2}, nk, nrk, sk, snk, ck, cnk, ok, ock, oyr, lk, lok, lsk, lamt;
    for (int64_t n = 1; n <= 10; ++n) { nk.push_back(n); nrk.push_back((n <= 5) ? 1 : 2); }
    for (int64_t i = 1; i <= 40; ++i) { sk.push_back(i); snk.push_back(((i - 1) % 10) + 1); }
    for (int64_t i = 1; i <= 100; ++i) { ck.push_back(i); cnk.push_back(((i - 1) % 10) + 1); }
    for (int64_t i = 1; i <= 300; ++i) {
      ok.push_back(i);
      ock.push_back(((i - 1) % 100) + 1);
      oyr.push_back(1992 + (i % 5));
    }
    int64_t expected = 0;
    for (int64_t i = 1; i <= 1200; ++i) {
      int64_t o = ((i - 1) % 300) + 1;
      int64_t sup = ((i / 10) % 40) + 1;
      int64_t amt = i;
      lk.push_back(i); lok.push_back(o); lsk.push_back(sup); lamt.push_back(amt);
      int64_t cust = ((o - 1) % 100) + 1;
      int64_t cn = ((cust - 1) % 10) + 1;
      int64_t sn = ((sup - 1) % 10) + 1;
      int64_t yr = 1992 + (o % 5);
      if (cn == sn && cn <= 5 && yr == 1994) expected += amt;
    }
    CHECK(expected > 0);
    s.RegisterTable("sf_r", IntTable("rk", rk));
    s.RegisterTable("sf_n", TwoIntTable("nk", "rk", nk, nrk));
    s.RegisterTable("sf_s", TwoIntTable("sk", "nk", sk, snk));
    s.RegisterTable("sf_c", TwoIntTable("ck", "nk", ck, cnk));
    s.RegisterTable("sf_o", make_multi({"ok", "ck", "yr"}, {ok, ock, oyr}));
    s.RegisterTable("sf_l", make_multi({"lk", "ok", "sk", "amt"}, {lk, lok, lsk, lamt}));

    auto q = s.Sql(
        "SELECT SUM(l.amt) FROM sf_c c, sf_o o, sf_l l, sf_s s, sf_n n, sf_r r "
        "WHERE c.ck = o.ck AND l.ok = o.ok AND l.sk = s.sk "
        "AND c.nk = s.nk AND s.nk = n.nk AND n.rk = r.rk "
        "AND r.rk = 1 AND o.yr = 1994");
    CHECK(q.Explain().find("cross join") == std::string::npos);
    auto [tbl, prof] = run_profiled(q);
    CHECK(IntValues(tbl, 0) == (std::vector<std::optional<int64_t>>{expected}));
    // Never build sf_l (1200 rows) or unfiltered sf_o (300 rows).
    CHECK(max_join_build_rows(prof) <= 100);
  }

  // 4. Semi / Anti build-side flipping (EXISTS, NOT EXISTS, IN, NOT IN, throwing residual guard).
  {
    std::vector<std::optional<int64_t>> big_k, big_v;
    for (int64_t i = 0; i < 600; ++i) { big_k.push_back((i % 30) + 1); big_v.push_back(i); }
    s.RegisterTable("sm", TwoIntTable("k", "v", {1, 2, 31, 32, 3}, {10, 20, 310, 320, 30}));
    s.RegisterTable("bg", TwoIntTable("k", "v", big_k, big_v));

    auto q_ex = s.Sql("SELECT sm.k FROM sm WHERE EXISTS (SELECT 1 FROM bg WHERE bg.k = sm.k) ORDER BY sm.k");
    CHECK(q_ex.Explain().find("right semi join") != std::string::npos);
    CHECK(IntValues(q_ex.Collect(), 0) == (std::vector<std::optional<int64_t>>{1, 2, 3}));

    auto q_nex = s.Sql("SELECT sm.k FROM sm WHERE NOT EXISTS (SELECT 1 FROM bg WHERE bg.k = sm.k) ORDER BY sm.k");
    CHECK(q_nex.Explain().find("right anti join") != std::string::npos);
    CHECK(IntValues(q_nex.Collect(), 0) == (std::vector<std::optional<int64_t>>{31, 32}));

    // Reversed sizes: big outer, small inner -> stays LeftSemi (does NOT flip).
    auto q_rev = s.Sql("SELECT COUNT(*) FROM bg WHERE EXISTS (SELECT 1 FROM sm WHERE sm.k = bg.k)");
    CHECK(q_rev.Explain().find("right semi join") == std::string::npos);
    CHECK(q_rev.Explain().find("semi join") != std::string::npos);
    CHECK(IntValues(q_rev.Collect(), 0) == (std::vector<std::optional<int64_t>>{60}));

    // Uncorrelated IN / NOT IN (including NULL 3VL check) flip to RightSemi / RightAnti.
    auto q_in = s.Sql("SELECT sm.k FROM sm WHERE sm.k IN (SELECT bg.k FROM bg) ORDER BY sm.k");
    CHECK(q_in.Explain().find("right semi join") != std::string::npos);
    CHECK(IntValues(q_in.Collect(), 0) == (std::vector<std::optional<int64_t>>{1, 2, 3}));

    auto q_nin = s.Sql("SELECT sm.k FROM sm WHERE sm.k NOT IN (SELECT bg.k FROM bg) ORDER BY sm.k");
    CHECK(q_nin.Explain().find("right anti join") != std::string::npos);
    CHECK(IntValues(q_nin.Collect(), 0) == (std::vector<std::optional<int64_t>>{31, 32}));

    // NOT IN with NULL in right side must return empty under 3VL even after flipping.
    big_k.push_back(std::nullopt);
    big_v.push_back(999);
    s.RegisterTable("bg_null", TwoIntTable("k", "v", big_k, big_v));
    auto q_nin_null = s.Sql("SELECT sm.k FROM sm WHERE sm.k NOT IN (SELECT bg_null.k FROM bg_null)");
    CHECK(q_nin_null.Explain().find("right anti join") != std::string::npos);
    CHECK(q_nin_null.Collect().num_rows() == 0);

    // Throwing residual in EXISTS must NOT flip to RightSemi (use integer % which throws on 0).
    s.RegisterTable("sm_zero", TwoIntTable("k", "v", {1, 2, 99}, {10, 20, 0}));
    auto q_throw_ex = s.Sql(
        "SELECT sm_zero.k FROM sm_zero WHERE EXISTS (SELECT 1 FROM bg WHERE bg.k = sm_zero.k AND 100 % sm_zero.v = 0) "
        "ORDER BY sm_zero.k");
    CHECK(q_throw_ex.Explain().find("right semi join") == std::string::npos);
    CHECK(IntValues(q_throw_ex.Collect(), 0) == (std::vector<std::optional<int64_t>>{1, 2}));

    // Flipped RightSemi / RightAnti with NULL keys and duplicate build keys.
    s.RegisterTable("sm_dup", TwoIntTable("k", "v", {1, 1, std::nullopt, 31, 31}, {10, 11, 12, 310, 311}));
    auto q_ex_dup = s.Sql("SELECT sm_dup.v FROM sm_dup WHERE EXISTS (SELECT 1 FROM bg WHERE bg.k = sm_dup.k) ORDER BY sm_dup.v");
    CHECK(q_ex_dup.Explain().find("right semi join") != std::string::npos);
    CHECK(IntValues(q_ex_dup.Collect(), 0) == (std::vector<std::optional<int64_t>>{10, 11}));
    auto q_nex_dup = s.Sql("SELECT sm_dup.v FROM sm_dup WHERE NOT EXISTS (SELECT 1 FROM bg WHERE bg.k = sm_dup.k) ORDER BY sm_dup.v");
    CHECK(q_nex_dup.Explain().find("right anti join") != std::string::npos);
    CHECK(IntValues(q_nex_dup.Collect(), 0) == (std::vector<std::optional<int64_t>>{12, 310, 311}));
  }

  // 5. Outer join build-side flipping (LEFT <-> RIGHT, USING, FULL, NULL/dup build keys, throwing ON guard).
  {
    std::vector<std::optional<int64_t>> big_k, big_v;
    for (int64_t i = 0; i < 500; ++i) { big_k.push_back((i % 20) + 1); big_v.push_back(i + 1); }
    s.RegisterTable("osmall", TwoIntTable("k", "sv", {1, 2, 99}, {10, 20, 990}));
    s.RegisterTable("obig", TwoIntTable("k", "bv", big_k, big_v));

    auto q_lj = s.Sql(
        "SELECT osmall.k, osmall.sv, COUNT(obig.bv) AS cnt "
        "FROM osmall LEFT JOIN obig ON osmall.k = obig.k "
        "GROUP BY osmall.k, osmall.sv ORDER BY osmall.k");
    CHECK(q_lj.Explain().find("right join") != std::string::npos);
    auto lj_res = q_lj.Collect();
    CHECK(IntValues(lj_res, 0) == (std::vector<std::optional<int64_t>>{1, 2, 99}));
    CHECK(IntValues(lj_res, 1) == (std::vector<std::optional<int64_t>>{10, 20, 990}));
    CHECK(IntValues(lj_res, 2) == (std::vector<std::optional<int64_t>>{25, 25, 0}));

    // Flipped LEFT JOIN with NULL keys and duplicate build keys preserves every unmatched/NULL row.
    s.RegisterTable("osmall_nd", TwoIntTable("k", "sv", {1, 1, std::nullopt, 99}, {10, 11, 12, 990}));
    auto q_lj_nd = s.Sql(
        "SELECT osmall_nd.sv, COUNT(obig.bv) AS cnt "
        "FROM osmall_nd LEFT JOIN obig ON osmall_nd.k = obig.k "
        "GROUP BY osmall_nd.sv ORDER BY osmall_nd.sv");
    CHECK(q_lj_nd.Explain().find("right join") != std::string::npos);
    auto lj_nd = q_lj_nd.Collect();
    CHECK(IntValues(lj_nd, 0) == (std::vector<std::optional<int64_t>>{10, 11, 12, 990}));
    CHECK(IntValues(lj_nd, 1) == (std::vector<std::optional<int64_t>>{25, 25, 0, 0}));

    // Large LEFT JOIN small stays left join.
    auto q_lj_big = s.Sql("SELECT COUNT(*) FROM obig LEFT JOIN osmall ON obig.k = osmall.k");
    CHECK(q_lj_big.Explain().find("left join") != std::string::npos);
    CHECK(IntValues(q_lj_big.Collect(), 0) == (std::vector<std::optional<int64_t>>{500}));

    // Small RIGHT JOIN big flips to left join.
    auto q_rj = s.Sql("SELECT COUNT(*), COUNT(osmall.sv) FROM osmall RIGHT JOIN obig ON osmall.k = obig.k");
    CHECK(q_rj.Explain().find("left join") != std::string::npos);
    auto rj_res = q_rj.Collect();
    CHECK(IntValues(rj_res, 0) == (std::vector<std::optional<int64_t>>{500}));
    CHECK(IntValues(rj_res, 1) == (std::vector<std::optional<int64_t>>{50}));

    // Small LEFT JOIN big USING (k) flips to right join and preserves coalesced schema order.
    auto q_using = s.Sql("SELECT k, sv FROM osmall LEFT JOIN obig USING (k) WHERE k = 99");
    CHECK(q_using.Explain().find("right join") != std::string::npos);
    auto u_res = q_using.Collect();
    CHECK(IntValues(u_res, 0) == (std::vector<std::optional<int64_t>>{99}));
    CHECK(IntValues(u_res, 1) == (std::vector<std::optional<int64_t>>{990}));

    // Small FULL JOIN big builds small side (3 rows), not big (500 rows).
    auto q_fj = s.Sql("SELECT COUNT(*), COUNT(osmall.sv), COUNT(obig.bv) FROM osmall FULL JOIN obig ON osmall.k = obig.k");
    auto [fj_tbl, fj_prof] = run_profiled(q_fj);
    CHECK(IntValues(fj_tbl, 0) == (std::vector<std::optional<int64_t>>{501}));
    CHECK(IntValues(fj_tbl, 1) == (std::vector<std::optional<int64_t>>{51}));
    CHECK(IntValues(fj_tbl, 2) == (std::vector<std::optional<int64_t>>{500}));
    CHECK(max_join_build_rows(fj_prof) == 3);

    // An ON that fails for a row without a partner (integer % with sv = 0) is no error, whichever side is in memory.
    s.RegisterTable("osmall_zero", TwoIntTable("k", "sv", {1, 2, 99}, {10, 20, 0}));
    auto q_lj_throw = s.Sql(
        "SELECT osmall_zero.k FROM osmall_zero LEFT JOIN obig "
        "ON osmall_zero.k = obig.k AND 100 % osmall_zero.sv = 0 "
        "WHERE osmall_zero.k = 99");
    CHECK(q_lj_throw.Explain().find("right join") != std::string::npos);
    CHECK(IntValues(q_lj_throw.Collect(), 0) == (std::vector<std::optional<int64_t>>{99}));
  }

  // 6. Correlated scalar aggregate subquery (Q02/Q17 shape) flips build side to smaller outer.
  {
    std::vector<std::optional<int64_t>> big_k, big_v;
    for (int64_t i = 1; i <= 500; ++i) { big_k.push_back(i); big_v.push_back(i * 10); }
    s.RegisterTable("sc_sm", TwoIntTable("k", "v", {2, 5, 10}, {20, 99, 100}));
    s.RegisterTable("sc_bg", TwoIntTable("k", "v", big_k, big_v));

    auto q = s.Sql(
        "SELECT sc_sm.k FROM sc_sm "
        "WHERE sc_sm.v = (SELECT MIN(sc_bg.v) FROM sc_bg WHERE sc_bg.k = sc_sm.k) ORDER BY sc_sm.k");
    auto [tbl, prof] = run_profiled(q);
    CHECK(IntValues(tbl, 0) == (std::vector<std::optional<int64_t>>{2, 10}));
    CHECK(max_join_build_rows(prof) == 3);
  }

  // 7. Uncorrelated single-leaf IN pushdown before join ordering (Q18 pattern).
  {
    std::vector<std::optional<int64_t>> ck, ok, ock, lok, lv;
    for (int64_t i = 1; i <= 20; ++i) ck.push_back(i);
    for (int64_t i = 1; i <= 400; ++i) { ok.push_back(i); ock.push_back(((i - 1) % 20) + 1); }
    int64_t expected = 0;
    for (int64_t i = 1; i <= 1200; ++i) {
      int64_t o = ((i - 1) % 400) + 1;
      lok.push_back(o);
      lv.push_back(i);
      if (o == 7 || o == 42 || o == 399) expected += i;
    }
    s.RegisterTable("q18_c", IntTable("ck", ck));
    s.RegisterTable("q18_o", TwoIntTable("ok", "ck", ok, ock));
    s.RegisterTable("q18_l", TwoIntTable("ok", "v", lok, lv));
    s.RegisterTable("q18_tiny", IntTable("ok", {7, 42, 399}));

    auto q = s.Sql(
        "SELECT SUM(l.v) FROM q18_c c, q18_o o, q18_l l "
        "WHERE o.ok IN (SELECT ok FROM q18_tiny) AND c.ck = o.ck AND o.ok = l.ok");
    auto [tbl, prof] = run_profiled(q);
    CHECK(IntValues(tbl, 0) == (std::vector<std::optional<int64_t>>{expected}));
    // q18_o is filtered to 3 rows BEFORE joining with q18_c (20) and q18_l (1200).
    CHECK(max_join_build_rows(prof) <= 20);

    // Correlated IN referencing ANOTHER leaf in the same FROM clause must NOT be mis-pushed.
    s.RegisterTable("corr_a", TwoIntTable("k", "x", {1, 2, 3}, {10, 20, 30}));
    s.RegisterTable("corr_b", TwoIntTable("k", "y", {1, 2, 3}, {100, 200, 300}));
    s.RegisterTable("corr_t", TwoIntTable("x", "y", {10, 20, 30}, {100, 999, 300}));
    auto corr_res = s.Sql(
        "SELECT corr_a.k FROM corr_a, corr_b "
        "WHERE corr_a.k = corr_b.k AND corr_a.x IN (SELECT corr_t.x FROM corr_t WHERE corr_t.y = corr_b.y) "
        "ORDER BY corr_a.k").Collect();
    CHECK(IntValues(corr_res, 0) == (std::vector<std::optional<int64_t>>{1, 3}));
  }

  // 8. Per-leaf OR factor extraction (Q19/Q07 pattern) + throwing OR arm safety.
  {
    std::vector<std::optional<int64_t>> ak, ax, ay, bk, bz;
    for (int64_t i = 1; i <= 50; ++i) {
      ak.push_back(i);
      ax.push_back(i % 2);
      ay.push_back(i);
    }
    for (int64_t i = 1; i <= 400; ++i) {
      bk.push_back(((i - 1) % 50) + 1);
      bz.push_back(i % 40);
    }
    s.RegisterTable("or_a", make_multi({"k", "x", "y"}, {ak, ax, ay}));
    s.RegisterTable("or_b", TwoIntTable("k", "z", bk, bz));

    // Common single-leaf conjunct `or_a.x = 1` + per-arm predicates on both leaves.
    auto q_or = s.Sql(
        "SELECT or_a.k, or_b.z FROM or_a, or_b WHERE "
        "(or_a.k = or_b.k AND or_a.x = 1 AND or_a.y = 3 AND or_b.z = 3) OR "
        "(or_a.k = or_b.k AND or_a.x = 1 AND or_a.y = 5 AND or_b.z = 5) "
        "ORDER BY or_a.k, or_b.z");
    const std::string plan = q_or.Explain();
    CHECK(plan.find("cross join") == std::string::npos);
    // Both leaf scans must receive pushed filters before the inner join.
    size_t first_filter = plan.find("-> filter");
    size_t second_filter = first_filter == std::string::npos ? std::string::npos : plan.find("-> filter", first_filter + 1);
    CHECK(first_filter != std::string::npos && second_filter != std::string::npos);
    auto [or_tbl, or_prof] = run_profiled(q_or);
    // k=3 appears at i=3,53,103,153,203,253,303,353 -> i%40 = 3,13,23,33,3,13,23,33 (two z=3 matches).
    // k=5 appears at i=5,55,105,155,205,255,305,355 -> i%40 = 5,15,25,35,5,15,25,35 (two z=5 matches).
    CHECK(IntValues(or_tbl, 0) == (std::vector<std::optional<int64_t>>{3, 3, 5, 5}));
    CHECK(IntValues(or_tbl, 1) == (std::vector<std::optional<int64_t>>{3, 3, 5, 5}));
    // Pushed leaf filter on or_a drops 50 rows down to 2 rows before join build.
    CHECK(max_join_build_rows(or_prof) == 2);

    // Arithmetic and casts over literals fold to one literal, so arms written as in
    // TPC-H Q19 (`l_quantity <= 1 + 10`) still filter both leaves before the join.
    auto q_fold = s.Sql(
        "SELECT or_a.k, or_b.z FROM or_a, or_b WHERE "
        "(or_a.k = or_b.k AND or_a.y = 1 + 2 AND or_b.z BETWEEN 2 + 1 AND CAST(3 AS BIGINT)) OR "
        "(or_a.k = or_b.k AND or_a.y = 10 - 5 AND or_b.z = CAST('5' AS BIGINT)) "
        "ORDER BY or_a.k, or_b.z");
    auto [fold_tbl, fold_prof] = run_profiled(q_fold);
    CHECK(IntValues(fold_tbl, 0) == (std::vector<std::optional<int64_t>>{3, 3, 5, 5}));
    CHECK(IntValues(fold_tbl, 1) == (std::vector<std::optional<int64_t>>{3, 3, 5, 5}));
    CHECK(max_join_build_rows(fold_prof) == 2);

    // A constant that cannot be evaluated stays in the join's filter, so it fails only
    // when some pair of rows joins and has the flag of that arm. Filtering th_c by `z = CAST(300 AS TINYINT) OR z = 1`
    // would fail although no keys match.
    s.RegisterTable("th_c", TwoIntTable("k", "z", {1}, {0}));
    s.RegisterTable("th_d", TwoIntTable("k", "flag", {2}, {1}));
    const std::string unfoldable =
        " WHERE (th_c.k = d.k AND d.flag = 99 AND th_c.z = CAST(300 AS TINYINT)) OR "
        "(th_c.k = d.k AND d.flag = 1 AND th_c.z = 1)";
    CHECK(s.Sql("SELECT th_c.k FROM th_c, th_d d" + unfoldable).Collect().num_rows() == 0);
    s.RegisterTable("th_d_match", TwoIntTable("k", "flag", {1}, {1}));
    CHECK(s.Sql("SELECT th_c.k FROM th_c, th_d_match d" + unfoldable).Collect().num_rows() == 0);
    s.RegisterTable("th_d_match", TwoIntTable("k", "flag", {1}, {99}));
    ExpectThrows([&] {
      (void)s.Sql("SELECT th_c.k FROM th_c, th_d_match d" + unfoldable).Collect();
    }, ErrorCode::Invalid);

    // concat_ws fails for a row whose result passes 2 GiB, so it is not turned into a filter
    // on cw_a: every row of that reaches the join. The plain part of each arm filters or_b.
    std::vector<std::optional<int64_t>> ck;
    std::vector<std::optional<std::string>> cs;
    for (int64_t i = 1; i <= 50; ++i) {
      ck.push_back(i);
      cs.push_back("s" + std::to_string(i));
    }
    s.RegisterTable("cw_a", IntUtf8Table("k", "s", ck, cs));
    auto [cw_tbl, cw_prof] = run_profiled(s.Sql(
        "SELECT cw_a.k, or_b.z FROM cw_a, or_b WHERE "
        "(cw_a.k = or_b.k AND concat_ws('-', cw_a.s, 'x') = 's3-x' AND or_b.z = 3) OR "
        "(cw_a.k = or_b.k AND concat_ws('-', cw_a.s, 'x') = 's5-x' AND or_b.z = 5) "
        "ORDER BY cw_a.k, or_b.z"));
    CHECK(IntValues(cw_tbl, 0) == (std::vector<std::optional<int64_t>>{3, 3, 5, 5}));
    CHECK(std::ranges::any_of(cw_prof.operators, [](const auto& op) { return op.name == "HashJoin" && std::max(op.build_rows, op.probe_rows) == 50; }));
    CHECK(std::ranges::count(cw_prof.operators, "Filter", &OperatorProfile::name) == 1);

    // Throwing OR arm (integer % throws on zero):
    // 1. Must NOT extract onto leaf th_a and fail prematurely on unmatched key k=1.
    s.RegisterTable("th_a", TwoIntTable("k", "z", {1, 2}, {0, 1}));
    s.RegisterTable("th_b", TwoIntTable("k", "flag", {2}, {1}));
    auto th_res = s.Sql(
        "SELECT th_a.k FROM th_a, th_b WHERE "
        "(th_a.k = th_b.k AND th_b.flag = 99 AND 10 % th_a.z = 1) OR "
        "(th_a.k = th_b.k AND th_b.flag = 1 AND th_a.z = 1)").Collect();
    CHECK(IntValues(th_res, 0) == (std::vector<std::optional<int64_t>>{2}));

    // 2. A modulo by zero on a matching pair (k=1) counts only if the flag does not decide alone.
    s.RegisterTable("th_a2", TwoIntTable("k", "z", {1}, {0}));
    const std::string modulo =
        "SELECT th_a2.k FROM th_a2, th_b2 WHERE "
        "(th_a2.k = th_b2.k AND 10 % th_a2.z = 1 AND th_b2.flag = 99) OR "
        "(th_a2.k = th_b2.k AND th_b2.flag = 1 AND th_a2.z = 1)";
    s.RegisterTable("th_b2", TwoIntTable("k", "flag", {1}, {0}));
    CHECK(s.Sql(modulo).Collect().num_rows() == 0);
    s.RegisterTable("th_b2", TwoIntTable("k", "flag", {1}, {99}));
    ExpectThrows([&] { (void)s.Sql(modulo).Collect(); }, ErrorCode::Invalid);

    // Checked join key must preserve FROM-clause join order so row k=2 (z=0) is
    // discarded by a.k = b.k before 10 % a.z = c.k executes.
    s.RegisterTable("chk_a", TwoIntTable("k", "z", {1, 2}, {1, 0}));
    s.RegisterTable("chk_b", IntTable("k", {1, 1, 1}));
    s.RegisterTable("chk_c", IntTable("k", {0}));
    auto chk_res = s.Sql(
        "SELECT COUNT(*) FROM chk_a a, chk_b b, chk_c c "
        "WHERE a.k = b.k AND 10 % a.z = c.k").Collect();
    CHECK(IntValues(chk_res, 0) == (std::vector<std::optional<int64_t>>{3}));

    // Duplicate join-key deduplication: real a.k = b.k in EC plus same key in OR must
    // compare only one pair. Plain columns join under their own names, and a column
    // that is compared a second time gets a __jk copy.
    auto dup_q = s.Sql(
        "SELECT or_a.k FROM or_a, or_b WHERE or_a.k = or_b.k AND "
        "((or_a.k = or_b.k AND or_a.y = 3) OR (or_a.k = or_b.k AND or_b.z = 5))");
    const std::string dup_plan = dup_q.Explain();
    CHECK(dup_plan.find("__jk") == std::string::npos);
    // So a pair that is not a duplicate shows the copy of or_a.k and the computed key.
    const std::string two_pairs = s.Sql(
        "SELECT or_a.k FROM or_a, or_b WHERE or_a.k = or_b.k AND or_a.k = or_b.z + 1").Explain();
    const auto copy = two_pairs.find("__jk");
    CHECK(copy != std::string::npos && two_pairs.find("__jk", copy + 1) != std::string::npos);
  }

  // 9. Graph shapes: 4-cycle, disconnected components, and 14-table greedy fallback (N > 12).
  {
    s.RegisterTable("c0", IntTable("k", {1, 2, 3}));
    s.RegisterTable("c1", IntTable("k", {2, 3, 4}));
    s.RegisterTable("c2", IntTable("k", {2, 3, 5}));
    s.RegisterTable("c3", IntTable("k", {3, 4, 5}));
    auto cyc = s.Sql(
        "SELECT c0.k FROM c0, c1, c2, c3 "
        "WHERE c0.k = c1.k AND c1.k = c2.k AND c2.k = c3.k AND c3.k = c0.k").Collect();
    CHECK(IntValues(cyc, 0) == (std::vector<std::optional<int64_t>>{3}));

    // Disconnected components: (c0 = c1) CROSS (c2 = c3).
    auto disc = s.Sql(
        "SELECT c0.k, c2.k FROM c0, c1, c2, c3 "
        "WHERE c0.k = c1.k AND c2.k = c3.k ORDER BY c0.k, c2.k").Collect();
    CHECK(IntValues(disc, 0) == (std::vector<std::optional<int64_t>>{2, 2, 3, 3}));
    CHECK(IntValues(disc, 1) == (std::vector<std::optional<int64_t>>{3, 5, 3, 5}));

    // 14-table chain exercises greedy fallback (N > 12).
    for (int i = 0; i < 14; ++i) {
      std::vector<std::optional<int64_t>> vals;
      for (int64_t v = 1; v <= (i == 7 ? 50 : 5); ++v) vals.push_back(v);
      s.RegisterTable("g" + std::to_string(i), IntTable("k", vals));
    }
    std::string sql14 = "SELECT g0.k FROM g0";
    for (int i = 1; i < 14; ++i) sql14 += ", g" + std::to_string(i);
    sql14 += " WHERE g0.k = g1.k";
    for (int i = 1; i < 13; ++i) sql14 += " AND g" + std::to_string(i) + ".k = g" + std::to_string(i + 1) + ".k";
    sql14 += " ORDER BY g0.k";
    auto q14 = s.Sql(sql14);
    CHECK(q14.Explain().find("cross join") == std::string::npos);
    auto [res14, prof14] = run_profiled(q14);
    CHECK(IntValues(res14, 0) == (std::vector<std::optional<int64_t>>{1, 2, 3, 4, 5}));
    // Greedy fallback keeps the 50-row table g7 on probe and builds only 5-row tables.
    CHECK(max_join_build_rows(prof14) <= 5);

    // 14 disconnected tables exercise the unconnected greedy fallback path without crashing.
    for (int i = 0; i < 14; ++i) {
      s.RegisterTable("u" + std::to_string(i), IntTable("k", {1}));
    }
    std::string sql_u14 = "SELECT u0.k FROM u0";
    for (int i = 1; i < 14; ++i) sql_u14 += ", u" + std::to_string(i);
    CHECK(IntValues(s.Sql(sql_u14).Collect(), 0) == (std::vector<std::optional<int64_t>>{1}));
  }

  // 10. Parameterized queries (ADBC InferParameterTypes + bound PlanStatement) with
  //     OR factor extraction and outer/semi join flipping.
  {
    auto stmt_or = sql::ParseStatement(
        "SELECT or_a.k FROM or_a, or_b WHERE "
        "(or_a.k = or_b.k AND or_a.x = $1 AND or_a.y = 3 AND or_b.z = 3) OR "
        "(or_a.k = or_b.k AND or_a.x = $1 AND or_a.y = 5 AND or_b.z = 5) "
        "ORDER BY or_a.k");
    auto inf_or = sql::InferParameterTypes(s, stmt_or);
    CHECK(inf_or.size() == 1 && inf_or[0] == Type::Int64);
    sql::BoundParam p1{.type = Type::Int64, .is_null = false, .int_val = 1};
    auto res_or = sql::PlanStatement(s, stmt_or, {}, {p1}).Collect();
    CHECK(IntValues(res_or, 0) == (std::vector<std::optional<int64_t>>{3, 3, 5, 5}));

    auto stmt_lj = sql::ParseStatement(
        "SELECT COUNT(*) FROM osmall LEFT JOIN obig ON osmall.k = obig.k AND obig.bv > $1");
    auto inf_lj = sql::InferParameterTypes(s, stmt_lj);
    CHECK(inf_lj.size() == 1 && inf_lj[0] == Type::Int64);
    sql::BoundParam p0{.type = Type::Int64, .is_null = false, .int_val = 0};
    auto q_lj = sql::PlanStatement(s, stmt_lj, {}, {p0});
    CHECK(q_lj.Explain().find("right join") != std::string::npos);
    CHECK(IntValues(q_lj.Collect(), 0) == (std::vector<std::optional<int64_t>>{51}));
  }

  // 11. Adversarial regression guards:
  //     (a) A filter from an OR drops a row before a separate join condition fails on it, as a plain filter does.
  //     (b) Selective IN after EXISTS must NOT jump ahead and hide an EXISTS error.
  //     (c) Disconnected 3-way cross join (500 x 30 x 30) must stream 500 and build 30, not 900.
  //     (d) 28-level diamond CTE chain must plan in linear time via cardinality memoization.
  {
    s.RegisterTable("sep_a", make_multi({"k", "x", "flag"}, {{1}, {0}, {99}}));
    s.RegisterTable("sep_b", TwoIntTable("k", "y", {1}, {0}));
    const std::string separate = "SELECT sep_a.k FROM sep_a, sep_b WHERE sep_a.k = sep_b.k AND 10 % sep_a.x = sep_b.y AND ";
    for (const std::string drops : {"sep_a.flag = 1", "((sep_a.k = sep_b.k AND sep_a.flag = 1) OR (sep_a.k = sep_b.k AND sep_a.flag = 2))"})
      CHECK(s.Sql(separate + drops).Collect().num_rows() == 0);
    ExpectThrows([&] {
      (void)s.Sql(separate + "((sep_a.k = sep_b.k AND sep_a.flag = 99) OR (sep_a.k = sep_b.k AND sep_a.flag = 2))").Collect();
    }, ErrorCode::Invalid);

    s.RegisterTable("seq_a", TwoIntTable("k", "x", {1, 2}, {0, 1}));
    s.RegisterTable("seq_b", IntTable("k", {1, 2}));
    s.RegisterTable("seq_c", IntTable("k", {1, 2}));
    s.RegisterTable("seq_tiny", IntTable("k", {2}));
    ExpectThrows([&] {
      (void)s.Sql(
          "SELECT seq_a.k FROM seq_a, seq_b WHERE seq_a.k = seq_b.k "
          "AND EXISTS (SELECT 1 FROM seq_c WHERE seq_c.k = seq_a.k AND 10 % seq_a.x = 1) "
          "AND seq_a.k IN (SELECT k FROM seq_tiny)")
          .Collect();
    }, ErrorCode::Invalid);

    std::vector<std::optional<int64_t>> x_big, x_m1, x_m2;
    for (int64_t i = 0; i < 500; ++i) x_big.push_back(i);
    for (int64_t i = 0; i < 30; ++i) { x_m1.push_back(i); x_m2.push_back(i); }
    s.RegisterTable("x_big", IntTable("k", x_big));
    s.RegisterTable("x_m1", IntTable("k", x_m1));
    s.RegisterTable("x_m2", IntTable("k", x_m2));
    auto xq = s.Sql("SELECT x_big.k, x_m1.k, x_m2.k FROM x_m1, x_big, x_m2 LIMIT 1");
    auto [xtbl, xprof] = run_profiled(xq);
    CHECK(xtbl.num_rows() == 1);
    CHECK(max_join_build_rows(xprof) <= 30);

    std::string dag_sql = "WITH c0 AS (SELECT 1 AS k)";
    for (int i = 1; i <= 28; ++i) {
      dag_sql += ", c" + std::to_string(i) + " AS (SELECT a.k FROM c" + std::to_string(i - 1) +
                 " a JOIN c" + std::to_string(i - 1) + " b ON a.k = b.k GROUP BY a.k)";
    }
    dag_sql += " SELECT k FROM c28";
    CHECK(IntValues(s.Sql(dag_sql).Collect(), 0) == (std::vector<std::optional<int64_t>>{1}));

    // (e) Ordinary NOT BETWEEN with a single NULL bound simplifies under 3VL (`k > hi` or `k < lo`),
    //     yielding a nonzero estimate that flips LEFT JOIN to Right join building the small outer,
    //     while NOT BETWEEN SYMMETRIC NULL AND hi stays always UNKNOWN (0 rows).
    std::vector<std::optional<int64_t>> bn_big_k;
    for (int64_t i = 11; i <= 510; ++i) bn_big_k.push_back(i);
    s.RegisterTable("bn_sm", IntTable("k", {11, 12, 999}));
    s.RegisterTable("bn_big", IntTable("k", bn_big_k));
    auto q_not_bet_lo = s.Sql(
        "SELECT COUNT(*), COUNT(bn_big.k) FROM bn_sm LEFT JOIN bn_big "
        "ON bn_sm.k = bn_big.k AND bn_big.k NOT BETWEEN NULL AND 10");
    CHECK(q_not_bet_lo.Explain().find("right join") != std::string::npos);
    auto [nb_tbl, nb_prof] = run_profiled(q_not_bet_lo);
    CHECK(IntValues(nb_tbl, 0) == (std::vector<std::optional<int64_t>>{3}));
    CHECK(IntValues(nb_tbl, 1) == (std::vector<std::optional<int64_t>>{2}));
    CHECK(max_join_build_rows(nb_prof) == 3);

    auto q_not_bet_hi = s.Sql(
        "SELECT COUNT(*), COUNT(bn_big.k) FROM bn_sm LEFT JOIN bn_big "
        "ON bn_sm.k = bn_big.k AND bn_big.k NOT BETWEEN 1000 AND NULL");
    CHECK(q_not_bet_hi.Explain().find("right join") != std::string::npos);
    auto [nbh_tbl, nbh_prof] = run_profiled(q_not_bet_hi);
    CHECK(IntValues(nbh_tbl, 0) == (std::vector<std::optional<int64_t>>{3}));
    CHECK(IntValues(nbh_tbl, 1) == (std::vector<std::optional<int64_t>>{2}));
    CHECK(max_join_build_rows(nbh_prof) == 3);

    auto q_sym_bet = s.Sql(
        "SELECT COUNT(*), COUNT(bn_big.k) FROM bn_sm LEFT JOIN bn_big "
        "ON bn_sm.k = bn_big.k AND bn_big.k NOT BETWEEN SYMMETRIC NULL AND 10");
    CHECK(q_sym_bet.Explain().find("left join") != std::string::npos);
    auto [sb_tbl, sb_prof] = run_profiled(q_sym_bet);
    CHECK(IntValues(sb_tbl, 0) == (std::vector<std::optional<int64_t>>{3}));
    CHECK(IntValues(sb_tbl, 1) == (std::vector<std::optional<int64_t>>{0}));
    CHECK(max_join_build_rows(sb_prof) == 0);

    // (f) Split multi-table hyperedge equality `(a.k = b.k) = c.flag` must cross-join (a, b) first
    //     and hash-join against huge `c` instead of starting a cross join from `c`.
    std::vector<std::optional<int64_t>> ha_k(10, 1), hb_k(10, 1), hc_k(2000, 0);
    hc_k[0] = 1;
    hc_k[1] = 1;
    hc_k[2] = 1;
    s.RegisterTable("he_a", IntTable("k", ha_k));
    s.RegisterTable("he_b", IntTable("k", hb_k));
    s.RegisterTable("he_c", IntTable("k", hc_k));
    auto q_he = s.Sql(
        "SELECT COUNT(*) FROM he_a a, he_b b, he_c c WHERE (a.k = b.k) = (c.k = 1)");
    CHECK(q_he.Explain().find("inner join") != std::string::npos);
    auto [he_tbl, he_prof] = run_profiled(q_he);
    CHECK(IntValues(he_tbl, 0) == (std::vector<std::optional<int64_t>>{300}));
    CHECK(max_join_build_rows(he_prof) <= 100);

    // (g) Generated equivalence-class intra-leaf filters and per-leaf OR filters must NOT
    //     run ahead of potentially throwing computed columns in a leaf subquery (e.g. `10 % z`).
    s.RegisterTable("sub_err", make_multi({"x", "y", "z"}, {{1}, {2}, {0}}));
    s.RegisterTable("sub_ok", make_multi({"x", "y", "z"}, {{1, 1}, {1, 2}, {3, 3}}));
    s.RegisterTable("sub_b", TwoIntTable("k", "v", {1}, {1}));
    s.RegisterTable("sub_c", IntTable("k", {1}));
    // Direct intra-leaf equivalence (`a.x = b.k AND b.k = a.y`) on throwing subquery:
    ExpectThrows([&] {
      (void)s.Sql(
          "SELECT a.m FROM (SELECT x, y, 10 % z AS m FROM sub_err) a "
          "JOIN sub_b b ON a.x = b.k AND b.k = a.y").Collect();
    }, ErrorCode::Invalid);
    CHECK(IntValues(
        s.Sql("SELECT a.m FROM (SELECT x, y, 10 % z AS m FROM sub_ok) a "
              "JOIN sub_b b ON a.x = b.k AND b.k = a.y").Collect(), 0) ==
          (std::vector<std::optional<int64_t>>{1}));
    // Transitive multi-table equivalence chain merging two unsafe-leaf columns via safe tables:
    ExpectThrows([&] {
      (void)s.Sql(
          "SELECT a.m FROM (SELECT x, y, 10 % z AS m FROM sub_err) a "
          "JOIN sub_b b ON a.x = b.k JOIN sub_c c ON a.y = c.k AND b.k = c.k").Collect();
    }, ErrorCode::Invalid);
    CHECK(IntValues(
        s.Sql("SELECT a.m FROM (SELECT x, y, 10 % z AS m FROM sub_ok) a "
              "JOIN sub_b b ON a.x = b.k JOIN sub_c c ON a.y = c.k AND b.k = c.k").Collect(), 0) ==
          (std::vector<std::optional<int64_t>>{1}));
    // Per-leaf OR factor extraction on throwing subquery:
    s.RegisterTable("sub_or_err", TwoIntTable("k", "z", {99}, {0}));
    ExpectThrows([&] {
      (void)s.Sql(
          "SELECT a.m FROM (SELECT k, 10 % z AS m FROM sub_or_err) a "
          "JOIN sub_b b ON a.k = b.k "
          "WHERE (a.k = 1 AND b.v = 1) OR (a.k = 2 AND b.v = 2)").Collect();
    }, ErrorCode::Invalid);

    // (h) Parameter type inference must preserve original FROM-clause join order so changing
    //     table sizes does not flip the inferred type of a parameter used with Int32 and Int64,
    //     even though bound execution uses DPccp to keep the large table on the probe side.
    auto make_inf_table = [&](std::vector<std::optional<int64_t>> ks,
                              std::vector<std::optional<int64_t>> vs) {
      s.RegisterTable("_inf_tmp", TwoIntTable("k", "v", std::move(ks), std::move(vs)));
      return s.Sql("SELECT k, CAST(v AS INT) AS v32, v AS v64 FROM _inf_tmp").Collect();
    };
    auto stmt_inf = sql::ParseStatement(
        "SELECT a.k FROM inf_a a "
        "JOIN inf_b b ON a.k = b.k AND COALESCE(a.v32, b.v32) = $1 "
        "JOIN inf_c c ON b.k = c.k AND COALESCE(b.v64, c.v64) = $1");
    std::vector<std::optional<int64_t>> big_k(500), big_v(500, 1);
    for (int64_t i = 0; i < 500; ++i) big_k[i] = i;
    s.RegisterTable("inf_a", make_inf_table({0, 1}, {1, 2}));
    s.RegisterTable("inf_b", make_inf_table({0, 1}, {1, 2}));
    s.RegisterTable("inf_c", make_inf_table(big_k, big_v));
    auto inf_small_a = sql::InferParameterTypes(s, stmt_inf);
    CHECK(inf_small_a.size() == 1 && inf_small_a[0] == Type::Int32);
    // Flip table sizes (huge `inf_a`, tiny `inf_b` and `inf_c`): inferred type must stay Int32
    // even though bound execution reorders joins to keep `inf_a` on the probe side.
    s.RegisterTable("inf_a", make_inf_table(big_k, big_v));
    s.RegisterTable("inf_c", make_inf_table({0, 1}, {1, 2}));
    auto inf_large_a = sql::InferParameterTypes(s, stmt_inf);
    CHECK(inf_large_a.size() == 1 && inf_large_a[0] == Type::Int32);
    sql::BoundParam p_inf{.type = Type::Int32, .is_null = false, .int_val = 1};
    auto [inf_tbl, inf_prof] = run_profiled(sql::PlanStatement(s, stmt_inf, {}, {p_inf}));
    CHECK(IntValues(inf_tbl, 0) == (std::vector<std::optional<int64_t>>{0}));
    CHECK(max_join_build_rows(inf_prof) <= 2);

    // (i) GROUP BY with a known low-NDV key plus an unknown-NDV string key must not
    //     cap group cardinality to the known key's NDV and put the huge grouped output on build.
    std::vector<std::optional<int64_t>> gs_id(500);
    std::vector<std::optional<std::string>> gs_str(500);
    for (int64_t i = 0; i < 500; ++i) {
      gs_id[i] = i;
      gs_str[i] = "k" + std::to_string(i);
    }
    s.RegisterTable("grp_one", IntTable("c", {1}));
    s.RegisterTable("grp_str", IntUtf8Table("id", "s", gs_id, gs_str));
    s.RegisterTable("grp_sm", IntUtf8Table("id", "s", {0, 1, 2, 3, 4}, {"k0", "k1", "k2", "k3", "k4"}));
    auto q_mixed_grp = s.Sql(
        "SELECT COUNT(*) FROM "
        "(SELECT u.c, b.s, COUNT(*) AS cnt FROM (SELECT c FROM grp_one GROUP BY c) u, grp_str b "
        " GROUP BY u.c, b.s) g "
        "JOIN grp_sm sm ON g.s = sm.s");
    auto [mg_tbl, mg_prof] = run_profiled(q_mixed_grp);
    CHECK(IntValues(mg_tbl, 0) == (std::vector<std::optional<int64_t>>{5}));
    CHECK(max_join_build_rows(mg_prof) <= 5);

    // Control: when all GROUP BY keys have known NDV (known col + constant literal), the 1-row
    // grouped result IS built when joined to a larger table.
    std::vector<std::optional<int64_t>> sm2_c(20, 1);
    s.RegisterTable("grp_sm2", IntTable("c", sm2_c));
    auto q_known_grp = s.Sql(
        "SELECT COUNT(*) FROM "
        "(SELECT u.c, COUNT(*) AS cnt FROM (SELECT c FROM grp_one GROUP BY c) u, grp_str b "
        " GROUP BY u.c, 'const') g "
        "JOIN grp_sm2 sm ON g.c = sm.c");
    auto [kg_tbl, kg_prof] = run_profiled(q_known_grp);
    CHECK(IntValues(kg_tbl, 0) == (std::vector<std::optional<int64_t>>{20}));
    CHECK(max_join_build_rows(kg_prof) == 1);
  }
}

// A correlated aggregate reads only the groups an outer row asks for. When the outer
// relation is the smaller side, the subquery must not aggregate every key.
void CorrelatedAggregateDemandTests() {
  auto rt = MakeTestRuntime({2, 1, 32 << 20});
  Session s(rt, 16 << 20);
  auto profiled = [](const Query& q) {
    auto stream = q.Stream({.profile = true});
    std::vector<Batch> batches;
    while (auto b = stream.Next()) batches.push_back(std::move(*b));
    auto prof = stream.profile();
    CHECK(prof.has_value());
    uint64_t groups = 0;
    for (const auto& op : prof->operators) {
      if (op.name == "GroupBy") groups = std::max(groups, op.rows_out);
    }
    return std::pair{Table::FromBatches(q.schema(), std::move(batches)), groups};
  };
  auto three_ints = [](std::vector<std::string> names, std::vector<std::vector<std::optional<int64_t>>> cols) {
    Schema sc;
    for (auto& n : names) sc.fields.push_back({std::move(n), Type::Int64, true, {}});
    return Table::FromBatches(sc, {FixtureBatch(sc, std::move(cols))});
  };

  // 500 keys with 4 rows each: v = 1..4 for every key, and g alternates 0/1.
  std::vector<std::optional<int64_t>> bk, bg, bv;
  for (int64_t k = 1; k <= 500; ++k) {
    for (int64_t v = 1; v <= 4; ++v) {
      bk.push_back(k);
      bg.push_back(v % 2);
      bv.push_back(v);
    }
  }
  bk.push_back(std::nullopt);  // A NULL key matches no outer row.
  bg.push_back(0);
  bv.push_back(100);
  s.RegisterTable("agg_big", three_ints({"k", "g", "v"}, {bk, bg, bv}));
  // Keys 7 (twice) and 9 exist in agg_big; 1000 and NULL do not match.
  s.RegisterTable("agg_out", three_ints({"k", "g", "v"},
                                        {{7, 7, 9, 1000, std::nullopt}, {0, 1, 1, 0, 0}, {2, 3, 1, 5, 6}}));

  // SUM is NULL and COUNT is 0 for a key without rows; only keys 7 and 9 are grouped.
  auto [sum_tbl, sum_groups] = profiled(s.Sql(
      "SELECT o.v, (SELECT sum(b.v) FROM agg_big b WHERE b.k = o.k) AS total, "
      "(SELECT count(*) FROM agg_big b WHERE b.k = o.k) AS n FROM agg_out o ORDER BY o.v"));
  CHECK(IntValues(sum_tbl, 0) == (std::vector<std::optional<int64_t>>{1, 2, 3, 5, 6}));
  CHECK(IntValues(sum_tbl, 1) == (std::vector<std::optional<int64_t>>{10, 10, 10, std::nullopt, std::nullopt}));
  CHECK(IntValues(sum_tbl, 2) == (std::vector<std::optional<int64_t>>{4, 4, 4, 0, 0}));
  CHECK(sum_groups <= 3);

  // TPC-H Q17 shape: compare with the subquery's average (2.5 for every key).
  auto [cmp_tbl, cmp_groups] = profiled(s.Sql(
      "SELECT o.v FROM agg_out o WHERE o.v < (SELECT avg(b.v) FROM agg_big b WHERE b.k = o.k) ORDER BY o.v"));
  CHECK(IntValues(cmp_tbl, 0) == (std::vector<std::optional<int64_t>>{1, 2}));
  CHECK(cmp_groups <= 3);

  // Two correlation keys, an inner filter and HAVING.
  auto [two_tbl, two_groups] = profiled(s.Sql(
      "SELECT o.v, (SELECT sum(b.v) FROM agg_big b WHERE b.k = o.k AND b.g = o.g AND b.v > 1 "
      "HAVING count(*) > 1) AS total FROM agg_out o ORDER BY o.v"));
  // g = 0 keeps v in {2, 4}; g = 1 keeps v = 3 only, which HAVING rejects.
  CHECK(IntValues(two_tbl, 1) ==
        (std::vector<std::optional<int64_t>>{std::nullopt, 6, std::nullopt, std::nullopt, std::nullopt}));
  CHECK(two_groups <= 4);

  // A row whose key no outer row has is not part of any subquery evaluation, so its
  // aggregate argument is not computed: key 3 would divide by zero.
  std::vector<std::optional<int64_t>> zk, zz;
  for (int64_t k = 1; k <= 500; ++k) {
    zk.push_back(k);
    zz.push_back(k == 3 ? 0 : 1);
  }
  s.RegisterTable("agg_zero", TwoIntTable("k", "z", zk, zz));
  auto zero = s.Sql("SELECT (SELECT sum(10 % b.z) FROM agg_zero b WHERE b.k = o.k) FROM agg_out o "
                    "WHERE o.k = 9").Collect();
  CHECK(IntValues(zero, 0) == (std::vector<std::optional<int64_t>>{0}));
  s.RegisterTable("agg_three", IntTable("k", {3}));
  ExpectThrows([&] {
    (void)s.Sql("SELECT (SELECT sum(10 % b.z) FROM agg_zero b WHERE b.k = o.k) FROM agg_three o").Collect();
  }, ErrorCode::Invalid);

  // The larger side as the outer relation: every group is needed, with the same answers.
  auto [rev_tbl, rev_groups] = profiled(s.Sql(
      "SELECT count(*), sum(t) FROM (SELECT (SELECT sum(o.v) FROM agg_out o WHERE o.k = b.k) AS t "
      "FROM agg_big b) x"));
  CHECK(IntValues(rev_tbl, 0) == (std::vector<std::optional<int64_t>>{2001}));
  // Key 7 sums to 5 on four rows, key 9 to 1 on four rows.
  CHECK(IntValues(rev_tbl, 1) == (std::vector<std::optional<int64_t>>{24}));
  CHECK(rev_groups <= 5);

  // The rewrite reads the outer relation twice. The engine runs it once when a second read
  // could give other rows, so these outer relations are reduced too. Every key of agg_keys
  // has four rows in agg_big; any other count means the two reads disagreed.
  s.RegisterTable("agg_keys", three_ints({"k", "g", "v"}, {{7, 7, 9, 9, 11, 11}, {0, 1, 2, 3, 4, 5}, {1, 2, 3, 4, 5, 6}}));
  const std::string counted = "SELECT (SELECT count(*) FROM agg_big b WHERE b.k = o.k) AS n FROM ";
  for (const char* outer : {
           "(SELECT k FROM agg_keys GROUP BY k LIMIT 2) o",
           "(SELECT k FROM agg_keys ORDER BY g % 2 LIMIT 2) o",
           "(SELECT k, row_number() OVER (ORDER BY g % 2) AS rn FROM agg_keys) o WHERE o.rn <= 2",
           "(SELECT k FROM agg_keys GROUP BY k HAVING sum(CAST(v AS DOUBLE)) > 4) o",
           "(SELECT any_value(k) AS k FROM agg_keys GROUP BY g % 2) o"}) {
    auto [tbl, groups] = profiled(s.Sql(counted + outer));
    CHECK(IntValues(tbl, 0) == (std::vector<std::optional<int64_t>>{4, 4}));
    CHECK(groups <= 3);
  }

  // The profile lists an operator once for each time it runs.
  auto limit_runs = [](const Query& q) {
    auto stream = q.Stream({.profile = true});
    std::vector<Batch> batches;
    while (auto b = stream.Next()) batches.push_back(std::move(*b));
    const auto profile = stream.profile();
    size_t limits = 0;
    for (const auto& op : profile->operators) limits += op.name == "Limit";
    return std::pair{Table::FromBatches(q.schema(), std::move(batches)), limits};
  };
  // A CTE named twice is one relation: its LIMIT runs once, so both sides hold the same keys.
  auto [cte_tbl, cte_limits] = limit_runs(s.Sql(
      "WITH x AS (SELECT k FROM agg_big WHERE k IS NOT NULL GROUP BY k LIMIT 50) "
      "SELECT count(*) FROM x a JOIN x b ON a.k = b.k"));
  CHECK(IntValues(cte_tbl, 0) == (std::vector<std::optional<int64_t>>{50}));
  CHECK(cte_limits == 1);

  // A subquery without an aggregate also reads the outer relation twice: once for its keys
  // and once for the join. Keys 7 and 9 have a row in agg_keys; 1000 and NULL have none.
  auto [scalar_tbl, scalar_limits] = limit_runs(s.Sql(
      "SELECT o.k, (SELECT b.g FROM agg_keys b WHERE b.v = o.k - 6) FROM "
      "(SELECT k FROM agg_out GROUP BY k LIMIT 5) o ORDER BY o.k"));
  CHECK(IntValues(scalar_tbl, 0) == (std::vector<std::optional<int64_t>>{7, 9, 1000, std::nullopt}));
  CHECK(IntValues(scalar_tbl, 1) == (std::vector<std::optional<int64_t>>{0, 2, std::nullopt, std::nullopt}));
  CHECK(scalar_limits == 1);

  // A stream source can be read once. It serves both reads of the outer relation, and a
  // statement that names the stream table twice.
  Schema once_schema{{{"k", Type::Int64, true, {}}, {"v", Type::Int64, true, {}}}, {}};
  auto once_table = [&] {
    return s.FromSource(std::make_shared<OneBatchSource>(FixtureBatch(once_schema, {{7, 9, 1000}, {2, 3, 1}})));
  };
  s.RegisterQuery("agg_once", once_table());
  auto [once, once_groups] = profiled(s.Sql(
      "SELECT o.v FROM (SELECT * FROM agg_once LIMIT 5) o "
      "WHERE o.v < (SELECT avg(b.v) FROM agg_big b WHERE b.k = o.k) ORDER BY o.v"));
  CHECK(IntValues(once, 0) == (std::vector<std::optional<int64_t>>{2}));
  CHECK(once_groups <= 3);
  s.RegisterQuery("agg_once", once_table());
  CHECK(IntValues(s.Sql("SELECT (SELECT b.v FROM agg_out b WHERE b.v = o.v) FROM agg_once o ORDER BY 1").Collect(), 0) ==
        (std::vector<std::optional<int64_t>>{1, 2, 3}));
  s.RegisterQuery("agg_once", once_table());
  CHECK(IntValues(s.Sql("SELECT count(*) FROM agg_once a JOIN agg_once b ON a.k = b.k").Collect(), 0) ==
        (std::vector<std::optional<int64_t>>{3}));
}

void DeclaredPrimaryKeyTests() {
  auto rt = MakeTestRuntime({2, 1, 32 << 20});
  Session s(rt, 16 << 20);
  const auto key_columns = [&](const std::string& name) {
    const auto described = s.Sql("DESCRIBE " + name).Collect();
    std::vector<std::string> out;
    const auto names = StringValues(described, 0), keys = StringValues(described, 3);
    for (size_t i = 0; i < names.size(); ++i) if (keys[i] == "PRI") out.push_back(*names[i]);
    return out;
  };
  const std::string grouped = "SELECT id, label, sum(v) FROM items JOIN facts ON id = item GROUP BY id, label";
  s.RegisterTable("items", IntUtf8Table("id", "label", {1, 2, 3}, {"a", "b", "a"}));
  s.RegisterTable("facts", TwoIntTable("item", "v", {1, 1, 2, 3}, {10, 20, 5, 7}));
  // The plan lists a group's keys before a semicolon and its values after.
  const auto compared_keys = [&] {
    const auto plan = s.Sql(grouped).Explain();
    const auto begin = plan.find("group [");
    CHECK(begin != std::string::npos);
    const auto keys = plan.substr(begin, plan.find("; ", begin) - begin);
    return 1 + std::ranges::count(keys, ',');
  };
  CHECK(compared_keys() == 2);
  const auto plain = s.Sql(grouped + " ORDER BY id").Collect();

  // A rejected declaration leaves the table as it was.
  ExpectThrows([&] { s.DeclarePrimaryKey("items", {"nope"}); }, ErrorCode::Invalid, "primary key column not found");
  ExpectThrows([&] { s.DeclarePrimaryKey("items", {"id", "ID"}); }, ErrorCode::Invalid, "listed twice");
  ExpectThrows([&] { s.DeclarePrimaryKey("items", {}); }, ErrorCode::Invalid, "at least one column");
  ExpectThrows([&] { s.DeclarePrimaryKey("absent", {"id"}); }, ErrorCode::Invalid, "table not found");
  s.Execute("CREATE VIEW items_view AS SELECT * FROM items");
  ExpectThrows([&] { s.DeclarePrimaryKey("items_view", {"id"}); }, ErrorCode::Invalid, "view");
  CHECK(key_columns("items").empty());

  // With the key, `label` is one value per group and only `id` is compared.
  s.DeclarePrimaryKey("items", {"ID"});
  CHECK(key_columns("items") == std::vector<std::string>{"id"});
  CHECK(compared_keys() == 1);
  const auto keyed = s.Sql(grouped + " ORDER BY id").Collect();
  CHECK(keyed.schema() == plain.schema());
  CHECK(IntValues(keyed, 0) == IntValues(plain, 0));
  CHECK(StringValues(keyed, 1) == StringValues(plain, 1));
  CHECK(StringValues(keyed, 1) == (std::vector<std::optional<std::string>>{"a", "b", "a"}));

  // A second declaration replaces the first; registering the name again drops it.
  s.DeclarePrimaryKey("items", {"label", "id"});
  CHECK(key_columns("items") == (std::vector<std::string>{"id", "label"}));
  s.RegisterTable("items", IntUtf8Table("id", "label", {1}, {"a"}));
  CHECK(key_columns("items").empty());
}

void TemporalCastAndComparisonTests() {
  auto rt = Runtime::Make({2, 1, 16ULL << 20});
  Session s(rt, 4ULL << 20);
  s.Execute("CREATE TABLE dt (id INT, d DATE, ts TIMESTAMP, str VARCHAR)");
  s.Execute("INSERT INTO dt VALUES "
            "(1, DATE '2024-03-01', TIMESTAMP '2024-03-01 00:00:00', '2024-03-01'), "
            "(2, DATE '1969-12-31', TIMESTAMP '1969-12-31 23:59:59.999999', '1969-12-31'), "
            "(3, NULL, NULL, NULL)");
  auto r = s.Sql("SELECT CAST(ts AS DATE), CAST(d AS TIMESTAMP), CAST(d AS VARCHAR), CAST(ts AS VARCHAR),"
                 " CAST(str AS DATE), d > ts, d = ts FROM dt ORDER BY id").Collect();
  CHECK(r.schema().fields[0].type == Type::Date32);
  CHECK(r.schema().fields[1].type == Type::TimestampUs());
  CHECK(r.schema().fields[2].type == Type::Utf8);
  CHECK(r.schema().fields[3].type == Type::Utf8);
  CHECK(r.schema().fields[4].type == Type::Date32);
  CHECK(StringValues(r, 2) == (std::vector<std::optional<std::string>>{"2024-03-01", "1969-12-31", std::nullopt}));
  CHECK(StringValues(r, 3) ==
        (std::vector<std::optional<std::string>>{"2024-03-01 00:00:00", "1969-12-31 23:59:59.999999", std::nullopt}));
  CHECK(BoolValues(r, 5) == (std::vector<std::optional<bool>>{false, false, std::nullopt}));
  CHECK(BoolValues(r, 6) == (std::vector<std::optional<bool>>{true, false, std::nullopt}));
}

void CurrentDateAndTimestampTests() {
  auto rt = Runtime::Make({2, 1, 16ULL << 20});
  Session s(rt, 4ULL << 20);
  auto r = s.Sql("SELECT current_date, today(), current_timestamp, now(),"
                 " current_date = today(), current_timestamp = now(),"
                 " (now() + INTERVAL '1' HOUR) - INTERVAL '1' HOUR = current_timestamp").Collect();
  CHECK(r.schema().fields[0].type == Type::Date32);
  CHECK(r.schema().fields[1].type == Type::Date32);
  CHECK(r.schema().fields[2].type == Type::TimestampUtc());
  CHECK(r.schema().fields[3].type == Type::TimestampUtc());
  CHECK(BoolValues(r, 4) == (std::vector<std::optional<bool>>{true}));
  CHECK(BoolValues(r, 5) == (std::vector<std::optional<bool>>{true}));
  CHECK(BoolValues(r, 6) == (std::vector<std::optional<bool>>{true}));
  // Column named current_date takes precedence over the niladic function.
  s.RegisterTable("sh", IntTable("current_date", {42}));
  CHECK(IntValues(s.Sql("SELECT current_date + 1 FROM sh").Collect(), 0) == (std::vector<std::optional<int64_t>>{43}));
  ExpectThrows([&] { (void)s.Sql("SELECT now(1)"); }, ErrorCode::Invalid, "takes no arguments");
  ExpectThrows([&] { (void)s.Sql("SELECT today(1)"); }, ErrorCode::Invalid, "takes no arguments");
  ExpectThrows([&] { (void)s.Sql("SELECT current_timestamp()"); }, ErrorCode::NotImplemented, "unknown SQL function");
}

void ExtractAndDateTruncTests() {
  auto rt = Runtime::Make({2, 1, 16ULL << 20});
  Session s(rt, 4ULL << 20);
  s.Execute("CREATE TABLE dt (id INT, d DATE, ts TIMESTAMP)");
  s.Execute("INSERT INTO dt VALUES "
            "(1, DATE '2024-01-07', TIMESTAMP '2024-01-07 12:30:45.500000'), "
            "(2, DATE '2024-12-31', TIMESTAMP '2024-12-31 06:00:00'), "
            "(3, NULL, NULL)");
  auto r = s.Sql("SELECT extract(dow FROM d), extract(doy FROM d), extract(week FROM d),"
                 " extract(quarter FROM d), extract(epoch FROM ts),"
                 " date_trunc('week', ts), date_trunc('quarter', ts),"
                 " CAST(extract(epoch FROM ts) * 2 AS BIGINT),"
                 " extract(day FROM date_trunc('week', ts)),"
                 " extract(month FROM date_trunc('quarter', ts)) FROM dt ORDER BY id").Collect();
  CHECK(IntValues(r, 0) == (std::vector<std::optional<int64_t>>{0, 2, std::nullopt}));
  CHECK(IntValues(r, 1) == (std::vector<std::optional<int64_t>>{7, 366, std::nullopt}));
  CHECK(IntValues(r, 2) == (std::vector<std::optional<int64_t>>{1, 1, std::nullopt}));
  CHECK(IntValues(r, 3) == (std::vector<std::optional<int64_t>>{1, 4, std::nullopt}));
  CHECK(r.schema().fields[4].type == Type::Float64);
  CHECK(r.schema().fields[5].type == Type::TimestampUs());
  CHECK(r.schema().fields[6].type == Type::TimestampUs());
  CHECK(IntValues(r, 7) == (std::vector<std::optional<int64_t>>{3409261291LL, 3471249600LL, std::nullopt}));
  CHECK(IntValues(r, 8) == (std::vector<std::optional<int64_t>>{1, 30, std::nullopt}));
  CHECK(IntValues(r, 9) == (std::vector<std::optional<int64_t>>{1, 10, std::nullopt}));
}

void IntervalsAndDateDiffSqlTests() {
  auto rt = Runtime::Make({2, 1, 16ULL << 20});
  Session s(rt, 4ULL << 20);
  s.Execute("CREATE TABLE dt (id INT, d DATE, ts TIMESTAMP)");
  s.Execute("INSERT INTO dt VALUES "
            "(1, DATE '2024-01-31', TIMESTAMP '2024-01-31 12:30:00'), "
            "(2, DATE '2023-01-31', TIMESTAMP '2023-01-31 23:00:00'), "
            "(3, NULL, NULL)");
  auto r = s.Sql("SELECT extract(day FROM d + INTERVAL '1 month'),"
                 " extract(year FROM d + INTERVAL 1 YEAR),"
                 " extract(hour FROM ts + INTERVAL 90 MINUTE),"
                 " extract(day FROM ts + INTERVAL '1 day'),"
                 " date_diff('month', DATE '2023-01-01', d),"
                 " date_diff('minute', TIMESTAMP '2024-01-31 12:00:00', ts)"
                 " FROM dt ORDER BY id").Collect();
  CHECK(IntValues(r, 0) == (std::vector<std::optional<int64_t>>{29, 28, std::nullopt}));
  CHECK(IntValues(r, 1) == (std::vector<std::optional<int64_t>>{2025, 2024, std::nullopt}));
  CHECK(IntValues(r, 2) == (std::vector<std::optional<int64_t>>{14, 0, std::nullopt}));
  CHECK(IntValues(r, 3) == (std::vector<std::optional<int64_t>>{1, 1, std::nullopt}));
  CHECK(IntValues(r, 4) == (std::vector<std::optional<int64_t>>{12, 0, std::nullopt}));
  CHECK(IntValues(r, 5) == (std::vector<std::optional<int64_t>>{30, -524940, std::nullopt}));
}

// DESCRIBE, SHOW TABLES and EXPLAIN build a Utf8 result through MakeUtf8Table.
// Utf8 offsets are 32-bit, so a single column of more than 2 GiB of text once
// wrapped a signed cursor and wrote before the values buffer. A column over the
// limit must be refused instead. The cap is lowered here to avoid a 2 GiB test.
void Utf8ResultColumnFitsInt32Offsets() {
  auto ok = sql::MakeUtf8Table({"c"}, {{"abc"}, {"de"}}, /*max_column_bytes=*/8);
  CHECK(ok.num_rows() == 2);
  bool rejected = false;
  try {
    sql::MakeUtf8Table({"c"}, {{"abcdef"}, {"ghijk"}}, /*max_column_bytes=*/8);
  } catch (const EngineError& error) { rejected = error.code() == ErrorCode::ResourceLimit; }
  CHECK(rejected);
}

// The rows of VALUES are one table, whose batches stay small in rows and in text.
void LiteralRowsFillBatches() {
  std::vector<std::vector<Expr>> rows;
  for (int64_t k = 0; k < 7; ++k)
    rows.push_back({Lit(k), k == 4 ? LitNull(Type::Utf8) : LitUtf8(std::string(k == 5 ? 20 : 1, 'a' + k))});
  const Schema schema{{{"n", Type::Int64, false, {}}, {"s", Type::Utf8, false, {}}}, {}};
  const auto sizes = [&](size_t batch_rows, size_t batch_text) {
    std::vector<uint64_t> sizes;
    const auto table = sql::TableOfLiterals(schema, rows, 1 << 20, batch_rows, batch_text);
    CHECK(!table.schema().fields[0].nullable && table.schema().fields[1].nullable);
    int64_t n = 0;
    for (const auto& batch : table.batches()) {
      sizes.push_back(batch.num_rows());
      for (uint64_t r = 0; r < batch.num_rows(); ++r, ++n) {
        const auto text = detail::StringAt(detail::Columns(batch)[1], r);
        CHECK(n == 4 ? !text : text == std::string(n == 5 ? 20 : 1, 'a' + n));
        CHECK(detail::ReadLane(detail::ColumnVector(Type::Int64, detail::Columns(batch)[0]), r) == n);
      }
    }
    return sizes;
  };
  CHECK((sizes(100, 1000) == std::vector<uint64_t>{7}));
  CHECK((sizes(3, 1000) == std::vector<uint64_t>{3, 3, 1}));
  CHECK((sizes(100, 2) == std::vector<uint64_t>{2, 3, 1, 1}));  // The long text has a batch of its own.
  bool refused = false;
  try {
    (void)sql::TableOfLiterals(schema, rows, 64);
  } catch (const EngineError& error) { refused = error.code() == ErrorCode::ResourceLimit; }
  CHECK(refused);
}

}  // namespace

int main() {
  RUN(Utf8ResultColumnFitsInt32Offsets());
  RUN(LiteralRowsFillBatches());
  RUN(IntervalsAndDateDiffSqlTests());
  RUN(DeclaredPrimaryKeyTests());
  RUN(TemporalCastAndComparisonTests());
  RUN(CurrentDateAndTimestampTests());
  RUN(ExtractAndDateTruncTests());
  RUN(ParserAndDepthTests());
  RUN(GroupingLimitTests());
  RUN(StarExpansionLimitTests());
  RUN(PlanWorkLimitTests());
  RUN(PlanWorkAllowanceTests());
  RUN(NestedTypeLimitTests());
  RUN(ExpressionsAndTypedNullTests());
  RUN(MapLiteralTests());
  RUN(DecorrelationEdgeCaseTests());
  RUN(JoinsPushdownAndCteTests());
  RUN(SeriesTests());
  RUN(SharedCatalogAndDdlTests());
  RUN(CatalogConsistencyTests());
  RUN(FailedRegistrationTests());
  RUN(ReviewRegressionTests());
  RUN(ConstantFoldingAndDecimalLiteralTests());
  RUN(TopKUnselectedSortKeyTests());
  RUN(EstimatesAskForTheColumnsTheyUseTests());
  RUN(JoinOrderingAndBuildFlipTests());
  RUN(CorrelatedAggregateDemandTests());
#ifdef QUIXOTE_TEST_PARQUET
  RUN(ParquetSqlTests());
#endif
  std::cout << "sql_test passed\n";
  return 0;
}
