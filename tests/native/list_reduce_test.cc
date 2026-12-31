// SPDX-License-Identifier: MIT
// list_max and its relatives over lists of all types in many layouts, see nested_rows.h. What such a function means is in
// tests/sql/lists/one_value.test.
#include <iostream>
#include <iterator>

#include "check.h"
#include "nested_rows.h"
#include "quixote/error.h"
#include "run_test.h"
#include "runtime_factory.h"

using namespace nested_rows;

namespace {
const std::vector<Type> kTypes{
    Type::Boolean, Type::Int8, Type::UInt16, Type::Int32, Type::UInt32, Type::Int64, Type::UInt64, Type::Date32, Type::Duration(TimeUnit::Milli),
    Type::Decimal128(9, 2), Type::Decimal128(38, 3), Type::Utf8, Type::LargeUtf8(), Type::Binary(), Type::List(Type::Int32),
    Type::Struct({{"x", Type::Int64}, {"y", Type::Utf8}})};

// An item has the bits of an unsigned number as those of a signed one.
Int128 ValueOf(const Type& type, const Item& item) {
  return type.is_unsigned_integer() ? item.number & ((Int128{1} << type.integer_bits()) - 1) : item.number;
}
// The order of the values of a type, with NULL last inside of a list or struct.
int Order(const Type& type, const Item& a, const Item& b) {
  if (a.null || b.null) return static_cast<int>(a.null) - static_cast<int>(b.null);
  if (type.has_byte_offsets()) return a.text.compare(b.text);
  if (!type.is_nested()) return (ValueOf(type, a) > ValueOf(type, b)) - (ValueOf(type, a) < ValueOf(type, b));
  for (size_t i = 0; i < std::min(a.parts.size(), b.parts.size()); ++i)
    if (const int order = Order(type.fields()[type.has_list_offsets() ? 0 : i].type, a.parts[i], b.parts[i])) return order;
  return (a.parts.size() > b.parts.size()) - (a.parts.size() < b.parts.size());
}
Items Valid(const Item& list) {
  Items out;
  if (!list.null) std::ranges::copy_if(list.parts, std::back_inserter(out), [](const Item& e) { return !e.null; });
  return out;
}
// The first of the least or greatest elements.
Item Extreme(const Type& type, const Item& list, bool greatest) {
  Item best = Null();
  for (const auto& e : Valid(list))
    if (best.null || (greatest ? Order(type, e, best) > 0 : Order(type, e, best) < 0)) best = e;
  return best;
}
Item FirstValid(const Item& list) {
  const auto valid = Valid(list);
  return valid.empty() ? Null() : valid.front();
}
Item Part(const Item& list, size_t from, size_t to) {
  Item out{list.null};
  if (!list.null) for (size_t i = from; i < std::min(to, list.parts.size()); ++i) out.parts.push_back(list.parts[i]);
  return out;
}
Item Of(Items parts) {
  Item out{false};
  out.parts = std::move(parts);
  return out;
}
Item Fields(const Item& list, size_t field) {
  Item out{list.null};
  if (!list.null) for (const auto& e : list.parts) out.parts.push_back(e.null ? Null() : e.parts[field]);
  return out;
}

struct Read {
  std::string sql;
  Type type;
  std::function<Item(const Items&)> of;
};

void ElementsOfAnyType(const Type& type, unsigned nulls) {
  const Schema schema{{{"id", Type::Int64, false}, {"f", type}, {"l", Type::List(type)}, {"b", Type::LargeList(type)}, {"m", Type::Map(Type::Utf8, type)}}, {}};
  Maker maker(nulls * 100 + static_cast<unsigned>(type.id()));
  maker.plain = !nulls;
  constexpr int64_t kRows = 150;
  std::vector<Items> values(schema.fields.size());
  for (int64_t id = 0; id < kRows; ++id) {
    values[0].push_back(Number(id));
    for (size_t c = 1; c < values.size(); ++c) values[c].push_back(Random(maker.random, schema.fields[c].type, nulls));
  }
  // Long enough for whole words of a bitmap.
  while (values[2][100].parts.size() < 200) values[2][100].null = false, values[2][100].parts.push_back(Random(maker.random, type, nulls));
  const auto table = maker.Batches(schema, values, {74, 1, 75});

  std::vector<Read> reads;
  const auto add = [&](const std::string& list, const std::function<Item(const Items&)>& of) {
    reads.push_back({"list_max(" + list + ")", type, [=, &type](const Items& r) { return Extreme(type, of(r), true); }});
    reads.push_back({"list_min(" + list + ")", type, [=, &type](const Items& r) { return Extreme(type, of(r), false); }});
    reads.push_back({"list_any_value(" + list + ")", type, [=](const Items& r) { return FirstValid(of(r)); }});
    reads.push_back({"list_count(" + list + ")", Type::Int64, [=](const Items& r) {
      const auto l = of(r);
      return l.null ? Null() : Number(static_cast<int64_t>(Valid(l).size()));
    }});
    // The sum of larger numbers may not fit.
    if (type == Type::Boolean || (type.integer_bits() && type.integer_bits() <= 32)) reads.push_back({"list_sum(" + list + ")", type.is_unsigned_integer() ? Type::UInt64 : Type::Int64, [=, &type](const Items& r) {
      const auto valid = Valid(of(r));
      Int128 total = 0;
      for (const auto& e : valid) total += ValueOf(type, e);
      return valid.empty() ? Null() : Number(total);
    }});
    if (type.is_text()) reads.push_back({"array_to_string(" + list + ", '--')", type, [=](const Items& r) {
      const auto l = of(r);
      const auto valid = Valid(l);
      if (l.null || (valid.empty() && !l.parts.empty())) return Null();
      Item out{false};
      for (size_t i = 0; i < valid.size(); ++i) out.text += (i ? "--" : "") + valid[i].text;
      return out;
    }});
  };
  add("l", [](const Items& r) { return r[2]; });
  add("b", [](const Items& r) { return r[3]; });
  add("l[2:3]", [](const Items& r) { return Part(r[2], 1, 3); });
  add("map_values(m)", [](const Items& r) { return Fields(r[4], 1); });
  add("[f, l[1], f]", [](const Items& r) { return Of({r[1], r[2].null || r[2].parts.empty() ? Null() : r[2].parts[0], r[1]}); });
  add("CASE id % 4 WHEN 0 THEN l WHEN 1 THEN [f] WHEN 2 THEN map_values(m) END",
      [](const Items& r) { return std::vector{r[2], Of({r[1]}), Fields(r[4], 1), Null()}[static_cast<size_t>(r[0].number % 4)]; });

  const auto session = Session(MakeTestRuntime({1, 1, 1ULL << 30}), 256ULL << 20);
  std::string sql;
  std::vector<Type> types;
  for (size_t i = 0; i < reads.size(); ++i) {
    sql += (sql.empty() ? "SELECT " : ", ") + reads[i].sql + " AS c" + std::to_string(i);
    types.push_back(reads[i].type);
  }
  for (const std::string filter : {"", " WHERE id % 4 <> 1"}) {
    std::vector<std::string> want;
    for (int64_t id = 0; id < kRows; ++id) {
      if (!filter.empty() && id % 4 == 1) continue;
      Items row;
      for (const auto& column : values) row.push_back(column[static_cast<size_t>(id)]);
      auto& line = want.emplace_back();
      for (const auto& read : reads) line += (line.empty() ? "" : " | ") + Show(read.type, read.of(row));
    }
    const auto statement = sql + " FROM t" + filter;
    const auto got = session.Sql(statement, {{"t", session.FromTable(table)}}).Collect();
    CheckTypes(got, types, type.ToString() + ": " + statement);
    CheckRows(got, want, type.ToString() + ": " + statement);
  }
}

// One list with more elements than fit into one block, and lists that a group has collected.
void LongAndCollectedLists() {
  const Session session(MakeTestRuntime({1, 1, 1ULL << 30}), 256ULL << 20);
  const auto ask = [&](const std::string& sql) { return session.Sql(sql).Collect(); };
  CheckRows(ask("SELECT list_sum(l) AS a, list_avg(l) = 99999.5 AS b, list_max(l) AS c, list_count(l) AS d, length(array_to_string(l, ',')) AS e FROM (SELECT range(200000) AS l) v"),
            {"19999900000 | true | 199999 | 200000 | 1288889"}, "a long list");
  CheckRows(ask("SELECT k, list_sum(l) AS a, list_max(t) AS b, array_to_string(t, '') AS c FROM (SELECT x % 2 AS k, list(x ORDER BY x) AS l, list('é' || x ORDER BY x) AS t "
                "FROM generate_series(1, 5) AS g(x) GROUP BY x % 2) v ORDER BY k"),
            {"0 | 6 | 'é4' | 'é2é4'", "1 | 9 | 'é5' | 'é1é3é5'"}, "lists of a group");
}
}  // namespace

int main() {
  for (const auto& type : kTypes)
    for (const unsigned nulls : {0, 3}) RUN(ElementsOfAnyType(type, nulls));
  RUN(LongAndCollectedLists());
}
