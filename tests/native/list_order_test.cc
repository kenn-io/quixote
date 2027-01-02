// SPDX-License-Identifier: MIT
// list_sort and other functions that make new lists of the same elements, over lists of all types in many layouts, see nested_rows.h.
// What such a function means is in tests/sql/lists/sort_and_sets.test.
#include "check.h"
#include "kernels_visit.h"
#include "nested_rows.h"
#include "run_test.h"
#include "runtime.h"
#include "runtime_factory.h"

using namespace nested_rows;

namespace {
const std::vector<Type> kTypes{
    Type::Boolean, Type::Int8, Type::UInt16, Type::Int32, Type::UInt32, Type::Int64, Type::UInt64, Type::Float32, Type::Float64, Type::Date32,
    Type::Duration(TimeUnit::Milli), Type::Decimal128(9, 2), Type::Decimal128(38, 3), Type::Utf8, Type::LargeUtf8(), Type::Binary(), Type::List(Type::Int32),
    Type::Struct({{"x", Type::Int64}, {"y", Type::Utf8}})};

bool HasValue(const Type& type, const Items& values, const Item& value) {
  return std::ranges::any_of(values, [&](const Item& e) { return !Order(type, e, value); });
}
Items Once(const Type& type, const Items& values) {
  Items out;
  for (const auto& e : values) if (!HasValue(type, out, e)) out.push_back(e);
  return out;
}
Item Sorted(const Type& type, Item list, bool descends, bool nulls_first) {
  std::ranges::stable_sort(list.parts, [&](const Item& a, const Item& b) {
    if (a.null || b.null) return nulls_first ? a.null > b.null : a.null < b.null;
    return descends ? Order(type, b, a) < 0 : Order(type, a, b) < 0;
  });
  return list;
}
Item Zipped(const Items& lists, bool to_shortest) {
  size_t size = to_shortest ? SIZE_MAX : 0;
  for (const auto& list : lists) {
    const auto own = list.null ? 0 : list.parts.size();
    size = to_shortest ? std::min(size, own) : std::max(size, own);
  }
  Item out;
  for (size_t i = 0; i < size; ++i) {
    auto& element = out.parts.emplace_back();
    for (const auto& list : lists) element.parts.push_back(list.null || i >= list.parts.size() ? Null() : list.parts[i]);
  }
  return out;
}
Item Joined(const Items& lists) {
  Item out;
  for (const auto& list : lists) if (!list.null) out.parts.insert(out.parts.end(), list.parts.begin(), list.parts.end());
  return out;
}

struct Read {
  std::string sql;
  Type type;
  std::function<Item(const Items&)> of;
};

void ElementsOfAnyType(const Type& type, unsigned nulls) {
  const auto list = Type::List(type);
  const Schema schema{{{"id", Type::Int64, false}, {"f", type}, {"l", list}, {"m", list}, {"p", Type::Map(Type::Utf8, type)}, {"ll", Type::List(list)}}, {}};
  Maker maker(nulls * 100 + static_cast<unsigned>(type.id()));
  maker.plain = !nulls;
  constexpr int64_t kRows = 150;
  std::vector<Items> values(schema.fields.size());
  for (int64_t id = 0; id < kRows; ++id) {
    values[0].push_back(Number(id));
    for (size_t c = 1; c < values.size(); ++c) values[c].push_back(Random(maker.random, schema.fields[c].type, nulls));
    // Values that both lists have.
    if (id % 3 == 0 && !values[2].back().null && !values[3].back().null) std::ranges::copy(values[2].back().parts, std::back_inserter(values[3].back().parts));
  }
  // So long that they are sorted or searched in another way than short ones.
  for (const size_t c : {2, 3})
    while (values[c][100].parts.size() < 90) values[c][100].null = false, values[c][100].parts.push_back(Random(maker.random, type, nulls));
  const auto table = maker.Batches(schema, values, {74, 1, 75});

  std::vector<Read> reads;
  const auto add = [&](const std::string& text, const std::function<Item(const Items&)>& of) {
    const auto valid = [=](const Items& r, const auto& make) {
      const auto l = of(r);
      return l.null ? Null() : make(l);
    };
    reads.push_back({"list_sort(" + text + ")", list, [=, &type](const Items& r) { return Sorted(type, of(r), false, false); }});
    reads.push_back({"list_sort(" + text + ", 'DESC', 'NULLS FIRST')", list, [=, &type](const Items& r) { return Sorted(type, of(r), true, true); }});
    reads.push_back({"list_reverse(" + text + ")", list, [=](const Items& r) { auto l = of(r); std::ranges::reverse(l.parts); return l; }});
    reads.push_back({"list_distinct(" + text + ")", list, [=, &type](const Items& r) { return valid(r, [&](const Item& l) { return Of(Once(type, Valid(l))); }); }});
    reads.push_back({"list_unique(" + text + ")", Type::Int64, [=, &type](const Items& r) { return valid(r, [&](const Item& l) { return Number(static_cast<int64_t>(Once(type, Valid(l)).size())); }); }});
    const auto both = [=](const Items& r, const auto& make) { return valid(r, [&](const Item& l) { return r[3].null ? Null() : make(Valid(l), Valid(r[3])); }); };
    reads.push_back({"list_has_any(" + text + ", m)", Type::Boolean, [=, &type](const Items& r) { return both(r, [&](const Items& a, const Items& b) {
      return Number(std::ranges::any_of(b, [&](const Item& e) { return HasValue(type, a, e); })); }); }});
    reads.push_back({"list_has_all(m, " + text + ")", Type::Boolean, [=, &type](const Items& r) { return both(r, [&](const Items& a, const Items& b) {
      return Number(std::ranges::all_of(a, [&](const Item& e) { return HasValue(type, b, e); })); }); }});
    reads.push_back({"list_intersect(" + text + ", m)", list, [=, &type](const Items& r) { return both(r, [&](const Items& a, const Items& b) {
      Items out;
      for (const auto& e : Once(type, a)) if (HasValue(type, b, e)) out.push_back(e);
      return Of(out); }); }});
    const auto pair = Type::List(Type::Struct({{"element1", type}, {"element2", type}}));
    reads.push_back({"list_zip(" + text + ", m)", pair, [=](const Items& r) { return Zipped({of(r), r[3]}, false); }});
    reads.push_back({"list_zip(m, " + text + ", true)", pair, [=](const Items& r) { return Zipped({r[3], of(r)}, true); }});
    reads.push_back({"list_zip(" + text + ", " + text + ")", pair, [=](const Items& r) { return Zipped({of(r), of(r)}, false); }});
    reads.push_back({"flatten([" + text + ", m, " + text + "])", list, [=](const Items& r) { return Joined({of(r), r[3], of(r)}); }});
  };
  add("l", [](const Items& r) { return r[2]; });
  add("l[2:3]", [](const Items& r) { return Part(r[2], 1, 3); });
  add("[f, l[1], f]", [](const Items& r) { return Of({r[1], r[2].null || r[2].parts.empty() ? Null() : r[2].parts[0], r[1]}); });
  add("CASE id % 3 WHEN 0 THEN l WHEN 1 THEN [f] END", [](const Items& r) { return std::vector{r[2], Of({r[1]}), Null()}[static_cast<size_t>(r[0].number % 3)]; });
  reads.push_back({"flatten(ll)", list, [](const Items& r) { return r[5].null ? Null() : Joined(r[5].parts); }});
  reads.push_back({"flatten(ll[2:])", list, [](const Items& r) { return r[5].null ? Null() : Joined(Part(r[5], 1, SIZE_MAX).parts); }});
  const auto entry = Type::List(Type::Struct({{"key", Type::Utf8, false}, {"value", type}}));
  reads.push_back({"map_entries(p)", entry, [](const Items& r) { return r[4]; }});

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

// One list with more elements than are copied between two looks at whether the query is cancelled, and lists that a group has collected.
void LongAndCollectedLists() {
  const Session session(MakeTestRuntime({1, 1, 1ULL << 30}), 256ULL << 20);
  const auto ask = [&](const std::string& sql) { return session.Sql(sql).Collect(); };
  CheckRows(ask("SELECT list_sort(l, 'DESC')[1] AS a, list_unique(l) AS b, list_reverse(l)[200000] AS c, flatten([l, l])[200001] AS d, len(list_zip(l, [1])) AS e, "
                "list_zip(l, flatten([l]))[200000].element2 AS f, len(list_intersect(l, l)) AS g, list_has_all(l, l) AS h FROM (SELECT range(200000) AS l) v"),
            {"199999 | 200000 | 0 | 0 | 200000 | 199999 | 200000 | true"}, "a long list");
  CheckRows(ask("SELECT k, list_sort(l) AS a, flatten(ll) AS b, list_zip(l, t) AS c FROM (SELECT x % 2 AS k, list(x ORDER BY x DESC) AS l, list([x, x] ORDER BY x) AS ll, "
                "list('é' || x ORDER BY x) AS t FROM generate_series(1, 4) AS g(x) GROUP BY x % 2) v ORDER BY k"),
            {"0 | [2, 4] | [2, 2, 4, 4] | [{4, 'é2'}, {2, 'é4'}]", "1 | [1, 3] | [1, 1, 3, 3] | [{3, 'é1'}, {1, 'é3'}]"}, "lists of a group");
}

// Two rows are left of three, and the one between them has a million lists. They take no memory.
void ListsFarApart() {
  const auto runtime = MakeTestRuntime({1, 1, 1ULL << 30});
  const Session session(runtime, 256ULL << 20);
  const auto lists = Type::List(Type::List(Type::Int64));
  Item many{false};
  many.parts.assign(1'000'000, Of({}));
  Maker maker(1);
  maker.plain = true;
  const auto table = maker.Batches({{{"id", Type::Int64}, {"ll", lists}}, {}},
                                   {{Number(0), Number(1), Number(2), Number(3)}, {Of({Of({Number(1), Number(2)}), Null()}), many, Of({Of({Number(3)}), Of({Null()})}), Null()}}, {4});
  const auto few = session.Sql("SELECT id, flatten(ll) AS a, flatten([l FOR l IN ll IF len(l) > 1]) AS b FROM t WHERE id <> 1", {{"t", session.FromTable(table)}});
  CheckRows(few.Collect({.memory_limit = 4 << 20}), {"0 | [1, 2] | [1, 2]", "2 | [3, NULL] | []", "3 | NULL | NULL"}, "lists far apart");
}

// One list can have billions of elements, so each function has to look whether its query still wants it, also where it copies nothing.
void StopsWithItsQuery() {
  const auto list = Type::List(Type::Int64);
  const Schema schema{{{"l", list}, {"m", list}, {"ll", Type::List(list)}}, {}};
  Maker maker(1);
  maker.plain = true;
  const auto l = Of({Number(3), Number(1), Number(2)});
  const auto table = maker.Batches(schema, {{l}, {Of({Number(1)})}, {Of({l, l})}}, {1});
  const auto runtime = MakeTestRuntime({1, 1, 8 << 20});
  Session session(runtime, 4 << 20);
  const std::vector<Expr> functions{
      ExprAccess::ListOrder(Col("l"), kListSorts), ExprAccess::ListOrder(Col("l"), kListOnce), ExprAccess::ListOrder(Col("l"), kListReverses),
      ExprAccess::ListMeet(Col("l"), Col("m"), kFirstHasAny), ExprAccess::ListMeet(Col("l"), Col("m"), kListsShare),
      ExprAccess::ListZip({{"a", Col("l")}, {"b", Col("l")}}, false), ExprAccess::ListZip({{"a", Col("l")}, {"b", Col("m")}}, false), ExprAccess::ListFlatten(Col("ll"))};
  size_t stopped = 0;
  const auto run = RuntimeAccess::Start(session, [&](QueryState& query, size_t) {
    const auto evaluate = [&](const Expr& function) {
      const auto plan = BindSelect(BindInput(schema), {function});
      BudgetResource resource(query.budget());
      KernelScratch scratch(&resource);
      scratch.query = &query;
      (void)Evaluate(scratch, *plan.values.front(), Columns(table.batches().front()), 0, 1, {});
    };
    for (const auto& function : functions) evaluate(function);
    query.Cancel();
    for (const auto& function : functions) {
      try {
        evaluate(function);
      } catch (const EngineError& error) {
        stopped += error.code() == ErrorCode::Cancelled;
      }
    }
    return InvokeResult::Finished;
  });
  try {
    run->Wait();
  } catch (const EngineError&) {
  }
  CHECK(stopped == functions.size());
}
}  // namespace

int main() {
  for (const auto& type : kTypes)
    for (const unsigned nulls : {0, 3}) RUN(ElementsOfAnyType(type, nulls));
  RUN(LongAndCollectedLists());
  RUN(ListsFarApart());
  RUN(StopsWithItsQuery());
}
