// SPDX-License-Identifier: MIT
// Rows with lists, structs and maps that a query picks, repeats and puts in another order. The columns hold each value in many
// ways, see nested_rows.h, and what a NULL hides in them must not get into the answer.
#include <filesystem>
#include <iostream>
#include <numeric>

#include "check.h"
#include "join.h"
#include "nested_rows.h"
#include "quixote/error.h"
#include "run_test.h"
#include "runtime_factory.h"
#include "test_platform.h"

using namespace nested_rows;

namespace {
// Fields that must not be NULL, also not in the memory of a struct that is.
const Type kRequired = Type::Struct({{"a", Type::Int32, false}, {"t", Type::Utf8, false}, {"s", Type::Struct({{"x", Type::Int8, false}, {"y", Type::Int8}}), false},
                                     {"l", Type::List(Field{"item", Type::Int32, false}), false}});
const std::vector<Type> kTypes{
    Type::List(Type::Int64), Type::List(Type::Int8), Type::List(Type::Boolean), Type::List(Type::Utf8), Type::LargeList(Type::LargeBinary()),
    Type::List(Type::Decimal128(12, 2)), Type::List(Type::LargeList(Type::List(Type::Int32))),
    Type::Struct({{"a", Type::Int16}, {"b", Type::Utf8}, {"c", Type::Boolean}, {"l", Type::List(Type::Float64)}}),
    Type::List(Type::Struct({{"a", Type::Int32}, {"s", Type::Struct({{"t", Type::Utf8}})}})), Type::Map(Type::Utf8, Type::List(Type::Int64)), kRequired};

// The first `rows` rows of a column that was copied. Nothing is left in a row that is NULL, or that a NULL hides.
void CheckNothingHidden(const Column& column, const Type& type, uint64_t rows, bool nullable, const std::function<bool(uint64_t)>& gone) {
  const auto null = [&](uint64_t row) { return column.validity.size() && !ShownBit(column.validity, column.offset + row); };
  const auto empty = [&](uint64_t row) { return gone(row) || null(row); };
  for (uint64_t row = 0; row < rows; ++row) {
    CHECK(nullable || !null(row));
    if (!empty(row) || type.id() == TypeId::kStruct) continue;
    const auto at = column.offset + row;
    if (type.has_list_offsets() || type.has_byte_offsets()) CHECK(StringOffset(column, at) == StringOffset(column, at + 1));
    // A number that is NULL itself can stay.
    else if (!gone(row)) continue;
    else if (type == Type::Boolean) CHECK(!ShownBit(column.values, at));
    else for (size_t width = ValueBitWidth(type) / 8, byte = at * width; byte < (at + 1) * width; ++byte) CHECK(column.values.data()[byte] == std::byte{});
  }
  if (!type.is_nested()) return;
  if (type.id() == TypeId::kStruct) {
    for (size_t i = 0; i < type.fields().size(); ++i)
      CheckNothingHidden(column.children->columns[i], type.fields()[i].type, column.offset + rows, type.fields()[i].nullable, [&](uint64_t row) { return row >= column.offset && empty(row - column.offset); });
  } else {
    const auto elements = StringOffset(column, column.offset + rows);
    CheckNothingHidden(column.children->columns[0], type.fields()[0].type, elements, type.fields()[0].nullable, [](uint64_t) { return false; });
  }
}

using Picked = std::vector<std::optional<size_t>>;  // Rows of the source, or none for a row of NULLs.

void CopiedRows(unsigned seed) {
  constexpr size_t kRows = 200;
  Maker maker(seed);
  Schema schema{{{"id", Type::Int64, false}}, {}};
  std::vector<Items> values(1);
  for (size_t id = 0; id < kRows; ++id) values[0].push_back(Number(static_cast<Int128>(id)));
  std::string names;
  for (size_t c = 0; c < kTypes.size(); ++c) {
    schema.fields.push_back({"c" + std::to_string(c), kTypes[c]});
    names += (c ? ", c" : "c") + std::to_string(c);
    const auto nulls = std::vector{0U, 1U, 5U}[maker.random() % 3];
    auto& column = values.emplace_back();
    while (column.size() < kRows) column.push_back(Random(maker.random, kTypes[c], nulls));
  }
  const auto table = maker.Batches(schema, values, {130, 1, 69});
  Session session(MakeTestRuntime({seed % 2 ? 4U : 1U, 1, 1ULL << 30}), 256ULL << 20);
  // `each` stands for every column in turn, where it is #.
  const auto calls = [&](const std::string& each) {
    std::string all;
    for (size_t c = 0; c < kTypes.size(); ++c) {
      const auto name = "c" + std::to_string(c);
      auto call = each;
      for (size_t at; (at = call.find('#')) != std::string::npos;) call.replace(at, 1, name);
      all += (c ? ", " : "") + call + " AS " + name;
    }
    return all;
  };
  const auto show = [&](const Picked& picked) {
    std::vector<std::string> rows;
    for (const auto& from : picked) {
      auto& text = rows.emplace_back();
      for (size_t c = 0; c < kTypes.size(); ++c) text += (c ? " | " : "") + (from ? Show(kTypes[c], values[c + 1][*from]) : "NULL");
    }
    return rows;
  };
  std::vector<int64_t> wanted;
  struct Answer { Table rows; std::vector<std::string> want; std::string what; };
  std::vector<Answer> answers;
  const auto check = [&](const std::string& sql, const std::vector<std::string>& want) {
    const Schema ids{{{"pos", Type::Int64}, {"id", Type::Int64}}, {}};
    std::vector<Items> p(2);
    for (size_t i = 0; i < wanted.size(); ++i) p[0].push_back(Number(static_cast<Int128>(i))), p[1].push_back(Number(wanted[i]));
    const auto got = session.Sql(sql, {{"t", session.FromTable(table)}, {"p", session.FromTable(maker.Batches(ids, p, {wanted.size()}))}}).Collect();
    answers.push_back({got, want, "seed " + std::to_string(seed) + ": " + sql});
    // Which fields must not be NULL belongs to the type. Only the column itself can become nullable.
    CheckTypes(got, kTypes, answers.back().what);
    CheckRows(got, want, answers.back().what);
    for (const auto& batch : got.batches())
      for (size_t c = 0; c < kTypes.size(); ++c) CheckNothingHidden(detail::Columns(batch)[c], kTypes[c], batch.num_rows(), true, [](uint64_t) { return false; });
  };
  const auto pick = [&](const auto& rows) { return show(Picked(rows.begin(), rows.end())); };

  // Filters and sorts.
  std::vector<size_t> all(kRows), some;
  std::iota(all.begin(), all.end(), size_t{0});
  std::string list;
  for (const auto id : all) if (maker.random() % 2) some.push_back(id), list += (list.empty() ? "" : ", ") + std::to_string(id);
  check("SELECT " + names + " FROM t WHERE id IN (" + list + ") ORDER BY id", pick(some));
  check("SELECT " + names + " FROM t ORDER BY id DESC", pick(std::vector<size_t>(all.rbegin(), all.rend())));
  std::vector<size_t> sorted(all.begin() + 21, all.end());
  std::ranges::stable_sort(sorted, {}, [](size_t id) { return id % 7; });
  check("SELECT " + names + " FROM t WHERE id > 20 ORDER BY id % 7, id LIMIT 30 OFFSET 5", pick(std::vector<size_t>(sorted.begin() + 5, sorted.begin() + 35)));

  // A join repeats rows, and leaves some without any.
  for (int i = 0; i < 500; ++i) wanted.push_back(maker.random() % (kRows + 20));
  Picked found, either, rest;
  for (const auto id : wanted) {
    either.push_back(id < static_cast<int64_t>(kRows) ? std::optional(static_cast<size_t>(id)) : std::nullopt);
    if (either.back()) found.push_back(either.back());
  }
  for (const auto id : all) if (!std::ranges::count(wanted, static_cast<int64_t>(id))) rest.push_back(id);
  const auto with_rest = [&](Picked rows) { rows.insert(rows.end(), rest.begin(), rest.end()); return show(rows); };
  check("SELECT " + names + " FROM p JOIN t USING (id) ORDER BY pos", show(found));
  check("SELECT " + names + " FROM t JOIN p USING (id) ORDER BY pos", show(found));
  check("SELECT " + names + " FROM p LEFT JOIN t USING (id) ORDER BY pos", show(either));
  check("SELECT " + names + " FROM p RIGHT JOIN t USING (id) ORDER BY pos NULLS LAST, t.id", with_rest(found));
  check("SELECT " + names + " FROM p FULL JOIN t USING (id) ORDER BY pos NULLS LAST, t.id", with_rest(either));

  // Windows and a CASE take the value of another row or none.
  Picked before(3), first, chosen;
  for (const auto id : all) {
    if (id + 3 < kRows) before.push_back(id);
    first.push_back(id < 5 ? 0 : id - 5);
    chosen.push_back(id % 3 ? std::optional(id) : std::nullopt);
  }
  check("SELECT " + calls("lag(#, 3) OVER (ORDER BY id)") + " FROM t ORDER BY id", show(before));
  check("SELECT " + calls("first_value(#) OVER (ORDER BY id ROWS BETWEEN 5 PRECEDING AND CURRENT ROW)") + " FROM t ORDER BY id", show(first));
  check("SELECT " + calls("CASE WHEN id % 3 > 0 THEN # END") + " FROM t ORDER BY id", show(chosen));

  // An aggregate skips the rows where its value is NULL, so each column can come from another one.
  std::vector<std::string> last;
  for (size_t group = 0; group < 9; ++group) {
    auto& text = last.emplace_back();
    for (size_t c = 0; c < kTypes.size(); ++c) {
      std::string value = "NULL";
      for (size_t id = group; id < kRows; id += 9) if (!values[c + 1][id].null) value = Show(kTypes[c], values[c + 1][id]);
      text += (c ? " | " : "") + value;
    }
  }
  check("SELECT " + calls("arg_max(#, id)") + " FROM t GROUP BY id % 9 ORDER BY id % 9", last);
  // None of this has changed the source, or the answer to an earlier query.
  for (const auto& answer : answers) CheckRows(answer.rows, answer.want, "later, " + answer.what);
  CheckRows(session.Sql("SELECT " + names + " FROM t", {{"t", session.FromTable(table)}}).Collect(), pick(all), "the source");
}

// 2,500 copies of the list would have more elements than its offsets can count.
void HiddenListIsNotRepeated() {
  Maker maker(1);
  maker.plain = true;
  const Schema schema{{{"id", Type::Int64}, {"s", Type::Struct({{"l", Type::List(Type::Int32)}})}}, {}}, ids{{{"id", Type::Int64}}, {}};
  const Item hidden{true, 0, {}, {Item{false, 0, {}, Items(1'000'000, Number(0))}}};
  Session session(MakeTestRuntime({1, 1, 1ULL << 30}), 256ULL << 20);
  const auto got = session.Sql("SELECT s FROM p JOIN t USING (id)", {{"t", session.FromTable(maker.Batches(schema, {{Number(1)}, {hidden}}, {1}))},
                                                                    {"p", session.FromTable(maker.Batches(ids, {Items(2500, Number(1))}, {2500}))}}).Collect();
  CheckRows(got, std::vector<std::string>(2500, "NULL"), "a hidden list");
}

struct Directory {
  ~Directory() { std::error_code ignored; std::filesystem::remove(path, ignored); }
  const std::filesystem::path path = MakeTestDirectory("quixote-nested-moves");
};

// Four rows are so large that a join on disk hands them on without a copy. Their structs are NULL, with a NULL in a field that
// must not be one.
void LargeRowsOfAJoinOnDisk(JoinType how) {
  constexpr size_t kRows = 160'000, kLarge = 40'000, kBytes = 2'000 << 10;
  const auto type = Type::Struct({{"x", Type::Int32, false}, {"y", Type::Int32}});
  const Schema schema{{{"k", Type::Int64}, {"t", Type::Utf8}, {"v", type}}, {}}, keys{{{"k", Type::Int64}}, {}};
  std::vector<Items> build(3), probe(1);
  size_t want_nulls = 0;
  for (size_t i = 0; i < kRows; ++i) {
    const bool large = i % kLarge == 6, null = large || i % 3 == 0;
    build[0].push_back(Number(large ? 3 : static_cast<Int128>(i)));
    build[1].push_back({false, 0, large ? std::string(kBytes, 'x') : "text-" + std::to_string(i)});
    const Item number{null, null ? 0 : static_cast<Int128>(i)};
    build[2].push_back({null, 0, {}, {number, number}});
    want_nulls += null;
    if (i % 7 == 0) probe[0].push_back(Number(static_cast<Int128>(i)));
  }
  Maker maker(1);
  maker.plain = true;
  const Directory directory;
  auto runtime = MakeTestRuntime({.cpu_threads = 4, .io_threads = 2, .memory_limit = 1ULL << 30, .spill_directory = directory.path});
  Session session(runtime, 256ULL << 20);
  const auto query = session.FromTable(maker.Batches(keys, probe, {probe[0].size()}))
      .Join(session.FromTable(maker.Batches(schema, build, std::vector<size_t>(kRows / 500, 500))), {"k"}, {"k"}, how).Select({Col("t"), Col("v")});
  const detail::JoinsGoToDisk always;
  auto stream = query.Stream({.memory_limit = 14 << 20});
  size_t rows = 0, nulls = 0, alone = 0;
  while (const auto batch = stream.Next()) {
    const auto& v = detail::Columns(*batch)[1];
    const auto &x = v.children->columns[0], &y = v.children->columns[1];
    for (uint64_t row = 0; row < batch->num_rows(); ++row) {
      const bool null = v.validity.size() && !ShownBit(v.validity, v.offset + row);
      nulls += null;
      CHECK(!x.validity.size() || ShownBit(x.validity, x.offset + v.offset + row));
      // Both have the number of the row.
      CHECK((Show(y, Type::Int32, v.offset + row) == "NULL") == null);
      CHECK(null || Show(y, Type::Int32, v.offset + row) == Show(x, Type::Int32, v.offset + row));
    }
    rows += batch->num_rows();
    const auto text = batch->num_rows() == 1 ? StringAt(detail::Columns(*batch)[0], 0) : std::nullopt;
    alone += text && text->size() == kBytes;
  }
  CHECK(rows == kRows && nulls == want_nulls && alone == 4);
  CHECK(runtime->stats().total_spilled_bytes > 0);
}
}  // namespace

int main() {
  try {
    for (unsigned seed = 0; seed < 12; ++seed) CopiedRows(seed);
    RUN(HiddenListIsNotRepeated());
    RUN(LargeRowsOfAJoinOnDisk(JoinType::Right));
    RUN(LargeRowsOfAJoinOnDisk(JoinType::Full));
  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
  }
}
