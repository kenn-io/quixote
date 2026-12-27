// SPDX-License-Identifier: MIT
// What a query reads out of lists, structs and maps: fields, elements, lengths, and a row for each element. The columns hold
// each value in many ways, see nested_rows.h.
#include <iostream>

#include "check.h"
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

// A part of a row, and how SQL asks for it.
struct Read {
  std::string sql;
  Type type;
  std::function<Item(const Items&)> of;
};

Item Field(const Item& item, size_t field) { return item.null ? Null() : item.parts[field]; }
Item Element(const Item& list, int64_t index) {
  const auto size = static_cast<int64_t>(list.parts.size());
  const auto at = index > 0 ? index - 1 : index + size;
  return list.null || at < 0 || at >= size ? Null() : list.parts[static_cast<size_t>(at)];
}
Item Length(const Item& list) { return list.null ? Null() : Number(static_cast<Int128>(list.parts.size())); }
// One field of all entries of a map.
Item Side(const Item& map, size_t field) {
  Item list{map.null};
  for (const auto& entry : map.parts) list.parts.push_back(entry.parts[field]);
  return list;
}

Session Threads(unsigned count = 1) { return Session(MakeTestRuntime({count, 1, 1ULL << 30}), 256ULL << 20); }

struct Filter { std::string sql; std::function<bool(int64_t, const Items&)> keeps; };

void PartsOfRows(const Type& type, unsigned nulls) {
  const auto pair = Type::Struct({{"x", type}, {"y", Type::Utf8}});
  const Schema schema{{{"id", Type::Int64, false}, {"s", Type::Struct({{"n", Type::Int64}, {"f", type}, {"l", Type::List(type)}})}, {"l", Type::List(type)},
                       {"b", Type::LargeList(type)}, {"m", Type::Map(Type::Utf8, type)}, {"p", Type::List(pair)}, {"d", Type::Struct({{"p", pair}})}}, {}};
  const std::string where = type.ToString() + ", " + std::to_string(nulls) + " of 10 are NULL";
  Maker maker(nulls * 100 + static_cast<unsigned>(type.id()));
  maker.plain = !nulls;
  constexpr int64_t kRows = 200;
  std::vector<Items> values(schema.fields.size());
  for (int64_t id = 0; id < kRows; ++id) {
    values[0].push_back(Number(id));
    for (size_t c = 1; c < values.size(); ++c) values[c].push_back(Random(maker.random, schema.fields[c].type, nulls));
  }
  const auto table = maker.Batches(schema, values, {74, 1, 125});

  std::vector<Read> reads{
      {"s.n", Type::Int64, [](const Items& r) { return Field(r[1], 0); }},
      {"s.f", type, [](const Items& r) { return Field(r[1], 1); }},
      {"s.l", Type::List(type), [](const Items& r) { return Field(r[1], 2); }},
      {"s.l[2]", type, [](const Items& r) { return Element(Field(r[1], 2), 2); }},
      {"d.p.x", type, [](const Items& r) { return Field(Field(r[6], 0), 0); }},
      {"p[2]", pair, [](const Items& r) { return Element(r[5], 2); }},
      {"p[2].x", type, [](const Items& r) { return Field(Element(r[5], 2), 0); }},
      {"p[-1].y", Type::Utf8, [](const Items& r) { return Field(Element(r[5], -1), 1); }},
      {"(CASE WHEN id % 2 = 0 THEN p[1] ELSE p[2] END).x", type, [](const Items& r) { return Field(Element(r[5], r[0].number % 2 ? 2 : 1), 0); }},
      {"map_keys(m)", Type::List(quixote::Field{"item", Type::Utf8, false}), [](const Items& r) { return Side(r[4], 0); }},
      {"map_values(m)", Type::List(type), [](const Items& r) { return Side(r[4], 1); }},
      {"map_values(m)[1]", type, [](const Items& r) { return Element(Side(r[4], 1), 1); }},
      {"len(l)", Type::Int64, [](const Items& r) { return Length(r[2]); }},
      {"len(b)", Type::Int64, [](const Items& r) { return Length(r[3]); }},
      {"cardinality(m)", Type::Int64, [](const Items& r) { return Length(r[4]); }},
      {"len(map_keys(m))", Type::Int64, [](const Items& r) { return Length(r[4]); }},
      {"len(s.l)", Type::Int64, [](const Items& r) { return Length(Field(r[1], 2)); }},
      {"len(CASE WHEN id % 2 = 0 THEN l ELSE s.l END)", Type::Int64, [](const Items& r) { return Length(r[0].number % 2 ? Field(r[1], 2) : r[2]); }},
      {"len(coalesce(l, s.l))", Type::Int64, [](const Items& r) { return Length(r[2].null ? Field(r[1], 2) : r[2]); }},
      {"len(l) + len(b)", Type::Int64, [](const Items& r) { return r[2].null || r[3].null ? Null() : Number(static_cast<Int128>(r[2].parts.size() + r[3].parts.size())); }}};
  for (const int64_t index : {int64_t{1}, int64_t{3}, int64_t{7}, int64_t{8}, int64_t{-1}, int64_t{-3}, int64_t{-8}, INT64_MAX, -INT64_MAX})
    for (const size_t list : {2, 3})
      reads.push_back({schema.fields[list].name + "[" + std::to_string(index) + "]", type, [=](const Items& r) { return Element(r[list], index); }});
  const std::vector<Filter> filters{
      {"", [](int64_t, const Items&) { return true; }},
      {" WHERE id % 3 = 1", [](int64_t id, const Items&) { return id % 3 == 1; }},
      {" WHERE id % 3 = 1 AND len(l) > 1", [](int64_t id, const Items& r) { return id % 3 == 1 && !r[2].null && r[2].parts.size() > 1; }},
      {" WHERE s.f IS NULL AND l[1] IS NOT NULL", [](int64_t, const Items& r) { return Field(r[1], 1).null && !Element(r[2], 1).null; }},
      {" WHERE id = 74", [](int64_t id, const Items&) { return id == 74; }}};

  const auto session = Threads();
  std::string sql = "SELECT ";
  for (size_t i = 0; i < reads.size(); ++i) sql += (i ? ", " : "") + reads[i].sql + " AS c" + std::to_string(i);
  std::vector<Type> types;
  for (const auto& read : reads) types.push_back(read.type);
  for (const auto& filter : filters) {
    std::vector<std::string> want;
    for (int64_t id = 0; id < kRows; ++id) {
      Items row;
      for (const auto& column : values) row.push_back(column[static_cast<size_t>(id)]);
      if (!filter.keeps(id, row)) continue;
      auto& text = want.emplace_back();
      for (const auto& read : reads) text += (text.empty() ? "" : " | ") + Show(read.type, read.of(row));
    }
    const auto statement = sql + " FROM t" + filter.sql;
    const auto got = session.Sql(statement, {{"t", session.FromTable(table)}}).Collect();
    CheckTypes(got, types, where + ": " + statement);
    CheckRows(got, want, where + ": " + statement);
  }
}

// The keys and values of a map can be required and have metadata. A CASE around them has to work all the same.
void SidesOfAnnotatedMaps(const Type& type) {
  const Metadata note{{"note", "x"}};
  const auto side = [&](const char* name) { return quixote::Field{name, type, false, note}; };
  const Schema schema{{{"id", Type::Int64, false}, {"m", Type::Map(quixote::Field{"key", Type::Utf8, false, note}, side("value"))},
                       {"l", Type::List(type)}, {"r", Type::List(side("item"))}}, {}};
  Maker maker(static_cast<unsigned>(type.id()));
  maker.plain = true;
  constexpr int64_t kRows = 60;
  std::vector<Items> values(schema.fields.size());
  for (int64_t id = 0; id < kRows; ++id) {
    values[0].push_back(Number(id));
    for (size_t c = 1; c < values.size(); ++c) values[c].push_back(Random(maker.random, schema.fields[c].type, 0));
  }
  const auto table = maker.Batches(schema, values, {23, 1, 36});
  const auto session = Threads();
  for (const auto& [side_sql, part] : {std::pair{"map_keys(m)", size_t{0}}, std::pair{"map_values(m)", size_t{1}}})
    for (const auto& [other, of] : std::vector<std::pair<std::string, std::function<Item(const Items&)>>>{
             {"", [](const Items&) { return Null(); }},
             {" ELSE " + std::string(side_sql) + "[1:1]", [part](const Items& r) { auto all = Side(r[1], part); if (all.parts.size() > 1) all.parts.resize(1); return all; }},
             {" ELSE l", [](const Items& r) { return r[2]; }},
             {" ELSE r", [](const Items& r) { return r[3]; }}}) {
      const auto item = part ? type : Type::Utf8;
      if (other.size() == 7 && item != type) continue;  // The lists have the type of the values.
      const auto sql = std::string("SELECT CASE WHEN id % 2 = 0 THEN ") + side_sql + other + " END AS c FROM t";
      std::vector<std::string> want;
      for (size_t id = 0; id < kRows; ++id) {
        const Items row{values[0][id], values[1][id], values[2][id], values[3][id]};
        want.push_back(Show(Type::List(item), id % 2 ? of(row) : Side(row[1], part)));
      }
      CheckRows(session.Sql(sql, {{"t", session.FromTable(table)}}).Collect(), want, type.ToString() + ": " + sql);
    }
  // A UNION with a NULL that has no type, on both sides.
  std::vector<std::string> want;
  const auto row = [&](size_t id) { return Show(Type::List(Type::Utf8), Side(values[1][id], 0)) + " | " + Show(Type::List(type), Side(values[1][id], 1)); };
  for (const size_t id : {0, 1}) want.push_back(row(id));
  want.insert(want.end(), 2, "NULL | NULL");
  want.push_back(row(2));
  const std::string sql = "SELECT k, v FROM (SELECT id, map_keys(m) AS k, map_values(m) AS v FROM t WHERE id < 2 UNION ALL SELECT 10, NULL, NULL) "
                          "UNION ALL (SELECT NULL, NULL UNION ALL SELECT map_keys(m), map_values(m) FROM t WHERE id = 2)";
  CheckRows(session.Sql(sql, {{"t", session.FromTable(table)}}).Collect(), want, type.ToString() + ": " + sql);
}

Table Run(const Session& session, const std::string& sql, const Table& t, std::optional<uint64_t> memory = {}) {
  return session.Sql(sql, {{"t", session.FromTable(t)}}).Collect({.memory_limit = memory});
}

// A row for each element. The lists beside each other have other lengths, and one is much longer.
void RowsOfElements(const Type& type, unsigned nulls) {
  const Schema schema{{{"id", Type::Int64, false}, {"a", Type::List(type)}, {"b", nulls ? Type::LargeList(type) : Type::List(type)}}, {}};
  Maker maker(nulls + static_cast<unsigned>(type.id()));
  maker.plain = !nulls;
  constexpr int64_t kRows = 300;
  std::vector<Items> values(3);
  for (int64_t id = 0; id < kRows; ++id) {
    values[0].push_back(Number(id));
    for (const size_t c : {1, 2}) values[c].push_back(Random(maker.random, schema.fields[c].type, nulls));
  }
  while (values[2][100].parts.size() < 90) values[2][100].parts.push_back(Random(maker.random, type, nulls));
  // In a batch of three rows, a single hidden element can lie between the lists.
  std::vector<size_t> sizes(75, 3);
  sizes.insert(sizes.begin(), {74, 1});
  const auto table = maker.Batches(schema, values, sizes);
  const auto session = Threads(2);
  const auto parts = [](const Item& list) { return list.null ? Items{} : list.parts; };
  // `want` gets the lists of each row of the table, and adds the rows of the answer.
  const auto check = [&](const std::string& sql, const std::vector<Type>& types, const std::function<void(int64_t, const Items&, const Items&, std::vector<std::string>&)>& want) {
    std::vector<std::string> rows;
    for (int64_t id = 0; id < kRows; ++id) want(id, parts(values[1][static_cast<size_t>(id)]), parts(values[2][static_cast<size_t>(id)]), rows);
    const auto got = Run(session, sql, table);
    CheckTypes(got, types, type.ToString() + ": " + sql);
    CheckRows(got, rows, type.ToString() + ": " + sql);
  };
  const auto show = [&](const Items& list, size_t i) { return i < list.size() ? Show(type, list[i]) : "NULL"; };
  check("SELECT id, unnest(a) AS x, unnest(b) AS y FROM t", {Type::Int64, type, type}, [&](int64_t id, const Items& a, const Items& b, auto& rows) {
    for (size_t i = 0; i < std::max(a.size(), b.size()); ++i) rows.push_back(std::to_string(id) + " | " + show(a, i) + " | " + show(b, i));
  });
  check("SELECT unnest(b) AS y, id FROM t WHERE id % 3 = 1", {type, Type::Int64}, [&](int64_t id, const Items&, const Items& b, auto& rows) {
    if (id % 3 == 1) for (size_t i = 0; i < b.size(); ++i) rows.push_back(show(b, i) + " | " + std::to_string(id));
  });
  check("SELECT x FROM t, unnest(a) AS u(x)", {type}, [&](int64_t, const Items& a, const Items&, auto& rows) {
    for (size_t i = 0; i < a.size(); ++i) rows.push_back(show(a, i));
  });
  // An empty or missing list keeps its row here.
  check("SELECT id, x FROM t LEFT JOIN unnest(a) AS u(x) ON true", {Type::Int64, type}, [&](int64_t id, const Items& a, const Items&, auto& rows) {
    for (size_t i = 0; i < std::max<size_t>(a.size(), 1); ++i) rows.push_back(std::to_string(id) + " | " + show(a, i));
  });
}

// Lengths come from the offsets, for many rows at once. A batch uses the memory of the one before it again.
void LengthsOfManyRows() {
  const Schema schema{{{"id", Type::Int64, false}, {"l", Type::List(Type::Int8)}, {"b", Type::LargeList(Type::Int8)}}, {}};
  const auto session = Threads();
  for (const size_t rows : {0, 1, 63, 64, 65, 2500})
    for (const unsigned nulls : {0, 2}) {
      Maker maker(static_cast<unsigned>(rows) + nulls);
      std::vector<Items> values(3);
      for (size_t id = 0; id < 2 * rows; ++id) {
        values[0].push_back(Number(static_cast<Int128>(id)));
        for (const size_t c : {1, 2}) values[c].push_back(Random(maker.random, schema.fields[c].type, nulls));
      }
      std::vector<std::string> want, some;
      std::map<size_t, size_t> counts;
      for (size_t id = 0; id < 2 * rows; ++id) {
        const auto l = Length(values[1][id]), b = Length(values[2][id]);
        want.push_back(Show(Type::Int64, l) + " | " + Show(Type::Int64, b));
        if (id % 3 == 1 && !l.null && l.number > 1) some.push_back(std::to_string(id) + " | " + Show(Type::Int64, b)), ++counts[static_cast<size_t>(l.number)];
      }
      const auto table = maker.Batches(schema, values, {rows, rows});
      const auto what = std::to_string(rows) + " rows";
      CheckRows(Run(session, "SELECT len(l) AS l, len(b) AS b FROM t", table), want, what);
      CheckRows(Run(session, "SELECT id, len(b) AS b FROM t WHERE id % 3 = 1 AND len(l) > 1", table), some, what + ", filtered");
      want.clear();
      for (const auto& [length, count] : counts) want.push_back(std::to_string(length) + " | " + std::to_string(count) + " | " + std::to_string(length * count));
      CheckRows(Run(session, "SELECT len(l) AS n, count(*) AS c, CAST(sum(len(l)) AS BIGINT) AS s FROM t WHERE id % 3 = 1 AND len(l) > 1 GROUP BY len(l) ORDER BY n", table), want,
                what + ", grouped");
    }
}

// A struct and its field in one bitmap, where the field begins a bit later.
void OneBitmapForTwo() {
  Maker maker(1);
  const std::string bits("\xb6\x00", 2);
  const auto bitmap = Buffer::Copy(maker.budget, std::as_bytes(std::span(bits)));
  const auto bit = [](size_t i) { return 0xb6 >> i & 1; };
  for (const auto& type : {Type::Int64, Type::Boolean, Type::Utf8, Type::List(Type::Int32)}) {
    Items stored;
    for (int i = 0; i < 8; ++i) stored.push_back(Random(maker.random, type, 0));
    maker.plain = true;
    auto field = maker.Make(type, stored);
    field.offset = 1;
    field.validity = bitmap;
    const Schema schema{{{"v", Type::Struct({{"f", type}})}}, {}};
    Column v;
    v.validity = bitmap;
    v.children = NestedColumns::Make(maker.budget, schema.fields[0].type, 7, [&](size_t) { return field; });
    std::vector<std::string> want;
    for (size_t i = 0; i < 7; ++i) want.push_back(bit(i) && bit(i + 1) ? Show(type, stored[i + 1]) : "NULL");
    const std::vector<Column> columns{v};
    CheckRows(Run(Threads(), "SELECT v.f AS f FROM t", Table::FromBatches(schema, {MakeBatch(maker.budget, schema, 7, columns)})), want, type.ToString());
  }
}

// A struct that is NULL hides a list of 40,000 numbers. They would take more than the limit once they are cast.
void CastsLeaveOutWhatANullHides() {
  const auto session = Threads();
  for (const bool deep : {false, true})
    for (const bool own_nulls : {false, true}) {
      const auto list = deep ? Type::List(Type::List(Type::Int32)) : Type::List(Type::Int32);
      const Schema schema{{{"s", Type::Struct({{"a", Type::Struct({{"l", list}})}, {"l", list}})}}, {}};
      const Item hidden{false, 0, {}, Items(40'000, Number(5))}, two{false, 0, {}, Items(2, Number(5))}, last{own_nulls};
      Items rows;
      for (const auto& value : deep ? Items{{false, 0, {}, {hidden}}, {}, {false, 0, {}, {two}}, last} : Items{hidden, two, last})
        rows.push_back({rows.empty(), 0, {}, {Item{false, 0, {}, {value}}, value}});
      Maker maker(1);
      maker.plain = true;
      const auto table = maker.Batches(schema, {rows}, {rows.size()});
      const std::string to = deep ? "BIGINT[][]" : "BIGINT[]", from = deep ? "INTEGER[][]" : "INTEGER[]", end = own_nulls ? "NULL" : "[]";
      const auto want = deep ? std::vector<std::string>{"NULL", "[]", "[[5, 5]]", end} : std::vector<std::string>{"NULL", "[5, 5]", end};
      for (const auto& sql : {"CAST(s.l AS " + to + ")", "CAST(s.a AS STRUCT(l " + to + ")).l", "CAST(s.a.l AS " + to + ")", "CAST(s AS STRUCT(a STRUCT(l " + to + "), l " + to + ")).a.l",
                              "CAST(CAST(s.a AS STRUCT(l " + from + ", x BIGINT)) AS STRUCT(l " + to + ")).l",
                              "CAST(CAST(s AS STRUCT(a STRUCT(l " + from + ", x BIGINT))) AS STRUCT(a STRUCT(l " + to + "))).a.l"})
        CheckRows(Run(session, "SELECT " + sql + " AS x FROM t", table, 128 << 10), want, sql);
    }
}

void EdgesOfLists() {
  const auto session = Threads();
  Maker maker(1);
  // No list has an element.
  const auto pair = Type::List(Type::Struct({{"x", Type::Int64}}));
  const Schema empty{{{"t", Type::List(Type::Utf8)}, {"p", pair}}, {}};
  maker.plain = true;
  CheckRows(Run(session, "SELECT t[1] AS a, p[1].x AS b, len(t) AS c FROM t", maker.Batches(empty, {{{}, Null()}, {{}, Null()}}, {2})), {"NULL | NULL | 0", "NULL | NULL | NULL"}, "no element");
  // A missing element does not show in memory what another row has.
  const Schema one{{{"id", Type::Int64}, {"l", Type::List(Type::Int64)}}, {}};
  const auto rows = maker.Batches(one, {{Number(0), Number(1)}, {{false, 0, {}, {Number(41)}}, {}}}, {2});
  const auto missing = Run(session, "SELECT l[1] AS x FROM t WHERE id = 1", rows);
  const auto& column = detail::Columns(missing.batches()[0])[0];
  int64_t shown = 1;
  std::memcpy(&shown, column.values.data() + column.offset * sizeof shown, sizeof shown);
  CHECK(missing.num_rows() == 1 && shown == 0);
  // A list that is computed has a length as well.
  CheckRows(Run(session, "SELECT len(CAST(l AS VARCHAR[])) AS a, len([id, l[1], NULL]) AS b FROM t", rows), {"1 | 3", "0 | 3"}, "computed lists");
  // An element that fails also makes the length of its list fail.
  const auto large = maker.Batches(one, {{Number(0)}, {{false, 0, {}, {Number(1000)}}}}, {1});
  bool failed = false;
  try { Run(session, "SELECT len(CAST(l AS TINYINT[])) AS n FROM t", large); }
  catch (const EngineError& error) { failed = error.code() == ErrorCode::Invalid; }
  CHECK(failed);
}

// As a key, and as what an aggregate reads.
void ReadsInGroups() {
  const Schema schema{{{"v", Type::Struct({{"k", Type::Utf8}, {"l", Type::List(Type::Int64)}})}}, {}};
  const auto row = [](const std::string& k, const Items& l, bool null = false) { return Item{null, 0, {}, {Item{false, 0, k}, Item{false, 0, {}, l}}}; };
  for (unsigned seed = 0; seed < 4; ++seed) {
    Maker maker(seed);
    const auto table = maker.Batches(schema, {{row("a", {Number(1)}), row("b", {Number(2), Number(5)}), row("a", {Number(3)}), row("b", {Number(4)}, true), row("c", {})}}, {3, 2});
    CheckRows(Run(Threads(), "SELECT v.k AS k, CAST(sum(v.l[1]) AS BIGINT) AS s, max(v.k) AS m, count(v.l) AS n FROM t GROUP BY v.k ORDER BY k", table),
              {"'a' | 4 | 'a' | 2", "'b' | 2 | 'b' | 1", "'c' | NULL | 'c' | 1", "NULL | NULL | NULL | 0"}, "groups");
  }
}
}  // namespace

int main() {
  try {
    for (const auto& type : kTypes)
      for (const unsigned nulls : {0, 1, 5}) PartsOfRows(type, nulls), RowsOfElements(type, nulls);
    for (const auto& type : kTypes) SidesOfAnnotatedMaps(type);
    RUN(LengthsOfManyRows());
    RUN(OneBitmapForTwo());
    RUN(CastsLeaveOutWhatANullHides());
    RUN(EdgesOfLists());
    RUN(ReadsInGroups());
  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
  }
}
