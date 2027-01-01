// SPDX-License-Identifier: MIT
// list_transform, list_filter and list comprehensions, over lists of all types in many layouts, see nested_rows.h, and for pieces of any
// number of elements. What such a function means is in tests/sql/lists/transform_and_filter.test.
#include <iostream>

#include "check.h"
#include "list_apply.h"
#include "nested_rows.h"
#include "quixote/error.h"
#include "run_test.h"
#include "runtime_factory.h"

using namespace nested_rows;

namespace {
const std::vector<Type> kTypes{
    Type::Boolean, Type::Int8, Type::UInt16, Type::Int32, Type::Int64, Type::UInt64, Type::Float32, Type::Float64, Type::Date32,
    Type::Decimal128(9, 2), Type::Decimal128(38, 3), Type::Utf8, Type::LargeUtf8(), Type::Binary(), Type::List(Type::Int32),
    Type::Struct({{"x", Type::Int64}, {"y", Type::Utf8}}), Type::Map(Type::Utf8, Type::Int16)};

// Sets how many elements are computed at once, as long as it lives.
struct AtOnce {
  explicit AtOnce(uint64_t elements) : before(quixote::detail::ElementsAtOnce().exchange(elements)) {}
  ~AtOnce() { quixote::detail::ElementsAtOnce() = before; }
  const uint64_t before;
};

struct Read {
  std::string sql;
  Type type;
  std::function<Item(const Items&)> of;
};
// value(element, place) for the elements of a list that meet the condition.
Item Apply(const Item& list, const std::function<Item(const Item&, int64_t)>& value, const std::function<bool(const Item&, int64_t)>& keeps = {}) {
  Item out{list.null};
  for (size_t i = 0; i < list.parts.size() && !list.null; ++i)
    if (const auto place = static_cast<int64_t>(i + 1); !keeps || keeps(list.parts[i], place)) out.parts.push_back(value(list.parts[i], place));
  return out;
}
Item Field(const Item& item, size_t field) { return item.null ? Null() : item.parts[field]; }
Item Of(std::vector<Item> parts) {
  Item out{false};
  out.parts = std::move(parts);
  return out;
}
Item Same(const Item& e, int64_t) { return e; }

void ElementsOfAnyType(const Type& type, unsigned nulls) {
  const auto pair = Type::Struct({{"x", type}, {"y", Type::Utf8}});
  const Schema schema{{{"id", Type::Int64, false}, {"f", type}, {"l", Type::List(type)}, {"b", Type::LargeList(type)}, {"p", Type::List(pair)}}, {}};
  Maker maker(nulls * 100 + static_cast<unsigned>(type.id()));
  maker.plain = !nulls;
  constexpr int64_t kRows = 150;
  std::vector<Items> values(schema.fields.size());
  for (int64_t id = 0; id < kRows; ++id) {
    values[0].push_back(Number(id));
    for (size_t c = 1; c < values.size(); ++c) values[c].push_back(Random(maker.random, schema.fields[c].type, nulls));
  }
  while (values[2][100].parts.size() < 40) values[2][100].null = false, values[2][100].parts.push_back(Random(maker.random, type, nulls));
  const auto table = maker.Batches(schema, values, {74, 1, 75});

  const auto text = [](const Item& e, int64_t) { return Field(e, 1); };
  const auto loud = [](const Item& e, int64_t) {
    auto y = Field(e, 1);
    y.text += "!";
    return y;
  };
  const auto is_there = [](const Item& e, int64_t) { return !e.null; };
  const auto odd = [](const Item&, int64_t place) { return place % 2 == 1; };
  const auto made = Type::Struct({{"v", type}, {"i", Type::Int64}, {"id", Type::Int64}});
  const std::vector<Read> reads{
      {"[x FOR x IN l]", Type::List(type), [](const Items& r) { return r[2]; }},
      {"[x FOR x IN l IF x IS NOT NULL]", Type::List(type), [&](const Items& r) { return Apply(r[2], Same, is_there); }},
      {"[x FOR x, i IN b IF i % 2 = 1]", Type::LargeList(type), [&](const Items& r) { return Apply(r[3], Same, odd); }},
      {"[f FOR x IN l]", Type::List(type), [](const Items& r) { return Apply(r[2], [&](const Item&, int64_t) { return r[1]; }); }},
      {"[f FOR x IN l IF x IS NULL OR id % 2 = 0]", Type::List(type),
       [](const Items& r) { return Apply(r[2], [&](const Item&, int64_t) { return r[1]; }, [&](const Item& e, int64_t) { return e.null || r[0].number % 2 == 0; }); }},
      {"[e.x FOR e IN p]", Type::List(type), [](const Items& r) { return Apply(r[4], [](const Item& e, int64_t) { return Field(e, 0); }); }},
      {"[e.y FOR e IN p IF e.x IS NOT NULL]", Type::List(Type::Utf8), [&](const Items& r) { return Apply(r[4], text, [](const Item& e, int64_t) { return !Field(e, 0).null; }); }},
      {"[e.y || '!' FOR e, i IN p IF i % 2 = 1]", Type::List(Type::Utf8), [&](const Items& r) { return Apply(r[4], loud, odd); }},
      {"[e.y || '!' FOR e IN p]", Type::List(Type::Utf8), [&](const Items& r) { return Apply(r[4], loud); }},
      {"[i * 1000 + id FOR x, i IN b]", Type::LargeList(Type::Int64), [](const Items& r) { return Apply(r[3], [&](const Item&, int64_t i) { return Number(i * 1000 + r[0].number); }); }},
      {"[{'v': x, 'i': i, 'id': id} FOR x, i IN l]", Type::List(made), [](const Items& r) { return Apply(r[2], [&](const Item& e, int64_t i) { return Of({e, Number(i), r[0]}); }); }},
      {"[[x, f] FOR x, i IN l IF i % 2 = 1]", Type::List(Type::List(type)), [&](const Items& r) { return Apply(r[2], [&](const Item& e, int64_t) { return Of({e, r[1]}); }, odd); }},
      {"[[y FOR y, j IN b IF j <= i] FOR x, i IN l]", Type::List(Type::LargeList(type)),
       [](const Items& r) { return Apply(r[2], [&](const Item&, int64_t i) { return Apply(r[3], Same, [&](const Item&, int64_t j) { return j <= i; }); }); }},
      {"CASE WHEN id % 3 = 0 THEN [x FOR x, i IN l IF i % 2 = 1] WHEN id % 3 = 1 THEN l END", Type::List(type),
       [&](const Items& r) { return r[0].number % 3 == 0 ? Apply(r[2], Same, odd) : r[0].number % 3 == 1 ? r[2] : Null(); }}};

  const auto session = Session(MakeTestRuntime({1, 1, 1ULL << 30}), 256ULL << 20);
  std::string sql;
  std::vector<Type> types;
  for (size_t i = 0; i < reads.size(); ++i) {
    sql += (sql.empty() ? "SELECT " : ", ") + reads[i].sql + " AS c" + std::to_string(i);
    types.push_back(reads[i].type);
  }
  for (const uint64_t at_once : {1, 2, 7, 1 << 16}) {
    const AtOnce set(at_once);
    for (const std::string filter : {"", " WHERE id % 4 = 1"}) {
      std::vector<std::string> want;
      for (int64_t id = 0; id < kRows; ++id) {
        if (!filter.empty() && id % 4 != 1) continue;
        Items row;
        for (const auto& column : values) row.push_back(column[static_cast<size_t>(id)]);
        auto& line = want.emplace_back();
        for (const auto& read : reads) line += (line.empty() ? "" : " | ") + Show(read.type, read.of(row));
      }
      const auto statement = sql + " FROM t" + filter;
      const auto where = type.ToString() + ", " + std::to_string(at_once) + " at once: " + statement;
      const auto got = session.Sql(statement, {{"t", session.FromTable(table)}}).Collect();
      CheckTypes(got, types, where);
      CheckRows(got, want, where);
    }
  }
}

// One row whose list is longer than a piece.
void OneLongList() {
  const auto runtime = MakeTestRuntime({1, 1, 1ULL << 30});
  const Session session(runtime, 256ULL << 20);
  const auto ask = [&](const std::string& sql, std::optional<uint64_t> memory = {}) { return session.Sql(sql).Collect({.memory_limit = memory}); };
  const std::string lists = "SELECT 3 AS k, range(200000) AS l UNION ALL SELECT 5, range(3) UNION ALL SELECT 7, NULL";
  const std::string sql = "SELECT len(v) AS n, v[1] AS a, v[-1] AS b, len(t) AS m, t[70000] AS c, t[2] AS d FROM (SELECT k, [x * 2 + k FOR x IN l IF x % 2 = 0] AS v, "
                          "[x || 'é' || i FOR x, i IN l] AS t FROM (" + lists + ") s) q ORDER BY k";
  CheckRows(ask(sql), {"100000 | 3 | 399999 | 200000 | '69999é70000' | '1é2'", "2 | 5 | 9 | 3 | NULL | '1é2'", "NULL | NULL | NULL | NULL | NULL | NULL"}, "a long list");
  // An error far behind, which counts only if the element is needed.
  const auto message = [&](const std::string& part) {
    try {
      ask("SELECT " + part + " AS v FROM (" + lists + ") s");
    } catch (const EngineError& error) {
      CHECK(error.code() == ErrorCode::Invalid);
      return std::string(error.what());
    }
    return std::string();
  };
  CHECK(message("[10 // (x - 150000) FOR x IN l]").find("division by zero") != std::string::npos);
  CHECK(message("[x FOR x IN l IF 10 // (x - 150000) < 9]").find("division by zero") != std::string::npos);
  CHECK(message("len([10 // (x - 150000) FOR x IN l IF x <> 150000])").empty());
  CHECK(message("CASE WHEN k > 3 THEN [10 // (x - 150000) FOR x IN l] END").empty());
  // Too little memory for the list is an error that leaves nothing behind.
  bool refused = false;
  try {
    ask(sql, 1 << 20);
  } catch (const EngineError& error) {
    refused = error.code() == ErrorCode::ResourceLimit;
  }
  CHECK(refused && runtime->stats().working_live_bytes == 0);
  // What a condition drops needs no memory: the list has 8 MB.
  Maker maker(1);
  Item list{false};
  for (int64_t i = 0; i < 1'000'000; ++i) list.parts.push_back(Number(i));
  const auto table = maker.Batches({{{"l", Type::List(Type::Int64)}}, {}}, {{list}}, {1});
  const auto few = session.Sql("SELECT [x FOR x IN l IF x % 500000 = 7] AS v, len([x::VARCHAR || '!' FOR x IN l IF x < 2]) AS n FROM t", {{"t", session.FromTable(table)}});
  CheckRows(few.Collect({.memory_limit = 7 << 20}), {"[7, 500007] | 2"}, "a condition that drops nearly all");
}

// Long texts for each element. The size of a batch is a guess of what they take, wherever they are made, so that they fit into the
// memory at once and no step has to be done again.
void LongTexts() {
  constexpr uint64_t kMemory = 32ULL << 20;
  const std::string rows = " FROM range(800) AS r(id)", list = "[1, 2, 3, 4, 5, 6, 7, 8]";
  for (const std::string text : {"[repeat('x', 25000) || x || id FOR x IN " + list + "]", "[repeat('x', 25000) || id || x FOR x IN " + list + "]",
                                 "[y || 'z' FOR y IN [repeat('x', 25000) || x || id FOR x IN " + list + "]]",
                                 "[x FOR x IN " + list + " IF length(repeat('x', 25000) || id || x) > 9]"}) {
    const auto runtime = MakeTestRuntime({1, 1, 1ULL << 30});
    const Session session(runtime, kMemory);
    CheckRows(session.Sql("SELECT sum(len(v)) AS n FROM (SELECT " + text + " AS v" + rows + " OFFSET 1) q").Collect(), {"6392"}, text);
    const auto peak = runtime->stats().peak_working_bytes;
    if (peak > kMemory * 2 / 5) throw std::runtime_error(text + " takes " + std::to_string(peak) + " bytes");
  }
}
}  // namespace

int main() {
  for (const auto& type : kTypes)
    for (const unsigned nulls : {0, 3}) RUN(ElementsOfAnyType(type, nulls));
  RUN(OneLongList());
  RUN(LongTexts());
}
