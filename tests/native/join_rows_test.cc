// SPDX-License-Identifier: MIT
// The rows of every kind of join, over keys of every type and in every place, in memory and on disk. The key of a row is a
// number, or NULL. Equal numbers make equal keys, whatever their type, so a small model knows all answers.
#include <algorithm>
#include <array>
#include <filesystem>
#include <functional>
#include <iostream>
#include <limits>
#include <map>
#include <random>
#include <span>
#include <stdexcept>
#include <string>
#include <tuple>
#include <utility>
#include <vector>

#include "array_fixture.h"
#include "check.h"
#include "quixote/query.h"
#include "quixote/sql.h"
#include "run_test.h"
#include "runtime_factory.h"
#include "show_row.h"
#include "test_platform.h"

using namespace quixote;

namespace {
using Row = std::array<Cell, 3>;  // the numbers of up to three key columns
struct Shape {
  std::string name;
  size_t columns;
  std::vector<Row> left, right;
};
// Makes keys of the numbers `n`. The two sides can write the same key in two ways.
struct Kind {
  std::string sql, right = sql;
  int64_t most = 5000;  // different numbers
  Type cast = Type::Int64;  // to a type that SQL does not have, if another one is here
};
using Pairs = std::vector<std::pair<Cell, Cell>>;

struct Directory {
  ~Directory() { std::error_code ignored; std::filesystem::remove(path, ignored); }
  const std::filesystem::path path = MakeTestDirectory("quixote-join-rows");
};

// The keys, the number of the row, a text, a nested column and three narrow ones, in batches of different sizes that share their buffers.
Table Keys(const std::vector<Row>& rows, const std::vector<Kind>& kinds, bool right, const std::string& row, size_t largest) {
  std::vector<std::vector<Cell>> cells(kinds.size() + 1);
  for (size_t i = 0; i < rows.size(); ++i) {
    for (size_t c = 0; c < kinds.size(); ++c) cells[c].push_back(rows[i][c]);
    cells.back().push_back(static_cast<int64_t>(i));
  }
  const auto budget = std::make_shared<detail::QueryBudget>(std::make_shared<detail::MemoryLedger>(), 1 << 30);
  // Only a column with a NULL has a bitmap.
  Schema schema;
  for (size_t c = 0; c < kinds.size(); ++c) schema.fields.push_back({"n" + std::to_string(c), Type::Int64, bool(std::ranges::count(cells[c], Cell{}))});
  schema.fields.push_back({row, Type::Int64, false});
  const auto numbers = FixtureBatch(schema, cells);
  std::vector<detail::Column> columns(detail::Columns(numbers).begin(), detail::Columns(numbers).end());
  for (size_t c = 0; c < columns.size(); ++c) if (!schema.fields[c].nullable) columns[c].validity = {};
  Session session(MakeTestRuntime({1, 1, 1 << 30}), 1 << 30);
  session.RegisterTable("numbers", Table::FromBatches(schema, {detail::MakeBatch(budget, schema, rows.size(), columns)}));
  std::string sql = "SELECT ";
  for (size_t c = 0; c < kinds.size(); ++c) {
    auto value = right ? kinds[c].right : kinds[c].sql;
    const auto n = "n" + std::to_string(c);
    for (size_t at = 0; (at = value.find('#', at)) != std::string::npos;) value.replace(at, 1, n);
    if (schema.fields[c].nullable) value = "CASE WHEN " + n + " IS NOT NULL THEN " + value + " END";
    sql += value + " AS " + (right ? "b" : "a") + std::to_string(c) + ", ";
  }
  const auto casts = session.Sql(sql + row + ", CASE WHEN " + row + " % 5 <> 2 THEN 'r' || " + row + " END AS " + row + "_text, struct_pack(n := " + row + ", l := [" + row + ", NULL]) AS " + row +
                               "_nested, " + row + " % 3 = 0 AS " + row + "_flag, CAST(CASE WHEN " + row + " % 7 <> 1 THEN " + row + " % 100 END AS TINYINT) AS " + row + "_tiny, CAST(CASE WHEN " +
                               row + " % 11 <> 1 THEN " + row + " % 5000 END AS SMALLINT) AS " + row + "_small FROM numbers");
  std::vector<Expr> values;
  for (size_t c = 0; c < casts.schema().fields.size(); ++c) {
    const auto& name = casts.schema().fields[c].name;
    values.push_back(c < kinds.size() && kinds[c].cast != Type::Int64 ? Col(name).Cast(kinds[c].cast).Alias(name) : Col(name));
  }
  const auto whole = casts.Select(values).Collect();
  std::vector<Batch> batches;
  size_t next = 3;
  for (const auto& batch : whole.batches())
    for (uint64_t first = 0; first < batch.num_rows();) {
      const auto count = batches.size() % 5 == 4 ? 0 : std::min<uint64_t>(next, batch.num_rows() - first);
      columns.assign(detail::Columns(batch).begin(), detail::Columns(batch).end());
      for (auto& column : columns) {
        column.offset += first;
        // Only a batch with a NULL has a bitmap, so a batch without one can come before it.
        bool null = false;
        for (uint64_t row = 0; row < count && column.validity.size(); ++row) null |= !detail::ShownBit(column.validity, column.offset + row);
        if (!null) column.validity = {};
      }
      batches.push_back(detail::MakeBatch(budget, batch.schema(), count, columns));
      first += count;
      next = next * 7 % 4093 % largest + 1;
    }
  return Table::FromBatches(whole.schema(), std::move(batches));
}

// For each left row, the right rows with the same key, by comparing numbers.
std::vector<std::vector<int64_t>> Partners(const Shape& shape) {
  std::map<Row, std::vector<int64_t>> rows;
  for (const auto& row : shape.left)
    if (!std::ranges::count(std::span(row).first(shape.columns), Cell{})) rows[row];
  for (size_t j = 0; j < shape.right.size(); ++j)
    if (const auto at = rows.find(shape.right[j]); at != rows.end()) at->second.push_back(static_cast<int64_t>(j));
  std::vector<std::vector<int64_t>> partners;
  for (const auto& row : shape.left) {
    const auto at = rows.find(row);
    partners.push_back(at == rows.end() ? std::vector<int64_t>() : at->second);
  }
  return partners;
}

bool OnlyRight(JoinType type) { return type == JoinType::RightSemi || type == JoinType::RightAnti; }
// Pairs of rows in the order that a join in memory promises: that of the left side, then what is left of the right side.
Pairs Expected(const std::vector<std::vector<int64_t>>& partners, size_t right_rows, JoinType type, bool condition) {
  const bool semi = type == JoinType::LeftSemi, anti = type == JoinType::LeftAnti, right = OnlyRight(type);
  std::vector<bool> matched(right_rows);
  Pairs pairs;
  for (size_t i = 0; i < partners.size(); ++i) {
    bool found = false;
    for (const auto j : partners[i])
      if (!condition || static_cast<int64_t>(i) < j) {
        found = matched[j] = true;
        if (!semi && !anti && !right) pairs.emplace_back(i, j);
      }
    if (semi ? found : !found && (anti || type == JoinType::Left || type == JoinType::Full)) pairs.emplace_back(i, Cell{});
  }
  for (size_t j = 0; j < right_rows; ++j)
    if (right ? matched[j] == (type == JoinType::RightSemi) : !matched[j] && (type == JoinType::Right || type == JoinType::Full))
      pairs.emplace_back(Cell{}, j);
  return pairs;
}

const std::vector<JoinType> kAll{JoinType::Inner, JoinType::Left, JoinType::Right, JoinType::Full, JoinType::LeftSemi,
                                 JoinType::LeftAnti, JoinType::RightSemi, JoinType::RightAnti};
constexpr uint64_t kMuch = 512 << 20;

class Joins {
 public:
  Joins(Shape made, std::vector<Kind> kinds, size_t largest = 1500)
      : shape_(std::move(made)), kinds_(std::move(kinds)), left_(Keys(shape_.left, kinds_, false, "i", largest)),
        right_(Keys(shape_.right, kinds_, true, "j", largest)), partners_(Partners(shape_)) {}

  // From now on, some joins compare all columns.
  void WithValues() {
    for (auto [table, rows] : {std::pair{&left_, &left_rows_}, std::pair{&right_, &right_rows_}})
      for (const auto& batch : table->batches())
        for (uint64_t row = 0; row < batch.num_rows(); ++row) rows->push_back(detail::ShowRow(batch, row));
    for (size_t c = 0; c < left_.schema().fields.size(); ++c) nulls_ += c ? " | NULL" : "NULL";
  }
  // With one worker and with four. With the conditions also with a directory for the disk, where nothing goes.
  void InMemory(const std::vector<JoinType>& types = kAll, bool conditions = true) const {
    for (const auto type : types)
      for (const bool condition : {false, true}) {
        if (condition && !conditions) continue;
        const auto expected = Expected(partners_, shape_.right.size(), type, condition);
        for (const auto& runtime : condition ? std::vector{Without()[1]} : conditions ? std::vector{Without()[0], Without()[1], With()[1]} : std::vector{Without()[0], Without()[1]}) {
          const auto [rows, spilled] = Run(runtime, kMuch, type, condition);
          Check(rows == expected && !spilled, Name(type, condition, kMuch));
        }
        if (condition) continue;
        // A step that needs no order takes the rows as they come.
        std::vector<Expr> sums{CountRows().Alias("n")};
        std::vector<Cell> total{static_cast<int64_t>(expected.size())};
        const auto add = [&](const char* row, Cell Pairs::value_type::*side) {
          sums.push_back(Col(row).Sum().Alias(row)), total.push_back({});
          for (const auto& pair : expected) if (pair.*side) total.back() = total.back().value_or(0) + *(pair.*side);
        };
        if (!OnlyRight(type)) add("i", &Pairs::value_type::first);
        if (type != JoinType::LeftSemi && type != JoinType::LeftAnti) add("j", &Pairs::value_type::second);
        const Session session(Without()[1], kMuch);
        const auto result = Joined(session, type, condition).Select(sums).Collect();
        for (size_t c = 0; c < total.size(); ++c) Check(Values(result, c) == std::vector{total[c]}, Name(type, condition, kMuch) + ": totals");
      }
  }
  // On disk the rows come in another order. Such a join takes much longer, most of all with several workers and a condition.
  void OnDisk(const std::vector<JoinType>& types = {JoinType::Full}, bool both = false) const {
    for (const auto type : types)
      for (const bool condition : {false, true}) {
        if (condition && !both) continue;
        auto expected = Expected(partners_, shape_.right.size(), type, condition);
        std::ranges::sort(expected);
        // The build side counts 56 bytes for each row, and has to leave as much for all that follows.
        const uint64_t too_little = 96 * shape_.right.size() + (64 << 10);
        Check(OnDisk(With()[condition], too_little, type, condition, expected), Name(type, condition, too_little) + ": too little memory");
      }
  }
  // With less and less memory a part is divided again, or joined piece by piece, until there is not enough.
  void OnDiskWithLessAndLess() const {
    auto expected = Expected(partners_, shape_.right.size(), JoinType::Full, true);
    std::ranges::sort(expected);
    int enough = 0;
    for (uint64_t limit = 60 * shape_.right.size(); OnDisk(With()[0], limit, JoinType::Full, true, expected); limit = limit * 2 / 3) ++enough;
    Check(enough, shape_.name + ": less memory is never enough");
  }
  // The same numbers make groups, and so do NULLs.
  void Groups() const {
    std::map<Row, std::pair<int64_t, int64_t>> groups;
    for (size_t j = 0; j < shape_.right.size(); ++j) ++groups[shape_.right[j]].first, groups[shape_.right[j]].second += static_cast<int64_t>(j);
    std::vector<Expr> keys;
    for (size_t c = 0; c < shape_.columns; ++c) keys.push_back(Col("b" + std::to_string(c)));
    for (const auto& runtime : Without()) {
      const Session session(runtime, kMuch);
      const auto query = session.FromTable(right_);
      const auto result = query.GroupBy(keys, {CountRows().Alias("n"), Col("j").Sum().Alias("s")}).Collect();
      std::map<Row, std::pair<int64_t, int64_t>> found;
      std::vector<std::vector<Cell>> columns;
      for (size_t c = 0; c < shape_.columns + 2; ++c) columns.push_back(Values(result, c));
      for (size_t row = 0; row < columns[0].size(); ++row) {
        Row key{};
        for (size_t c = 0; c < shape_.columns; ++c) key[c] = columns[c][row];
        found[key] = {*columns[shape_.columns][row], *columns[shape_.columns + 1][row]};
      }
      Check(columns[0].size() == groups.size() && found == groups, shape_.name + ": groups");
      Check(query.Select(keys).Distinct().Collect().num_rows() == groups.size(), shape_.name + ": distinct keys");
    }
  }

 private:
  static const std::array<std::shared_ptr<Runtime>, 2>& Without() {
    static const std::array runtimes{MakeTestRuntime({1, 1, 1 << 30}), MakeTestRuntime({4, 1, 1 << 30})};
    return runtimes;
  }
  static const std::array<std::shared_ptr<Runtime>, 2>& With() {
    static const Directory directory;
    static const std::array runtimes{MakeTestRuntime({1, 1, 1 << 30, directory.path}), MakeTestRuntime({4, 1, 1 << 30, directory.path})};
    return runtimes;
  }
  static void Check(bool good, const std::string& what) { if (!good) throw std::runtime_error(what); }
  std::string Name(JoinType type, bool condition, uint64_t limit) const {
    return shape_.name + ", join " + std::to_string(static_cast<int>(type)) + (condition ? " with a condition" : "") + ", limit " + std::to_string(limit);
  }

  Query Joined(const Session& session, JoinType type, bool condition) const {
    std::vector<std::string> a, b;
    for (size_t c = 0; c < shape_.columns; ++c) a.push_back("a" + std::to_string(c)), b.push_back("b" + std::to_string(c));
    return session.FromTable(left_).Join(session.FromTable(right_), a, b, type, condition ? std::optional(Col("i").Less(Col("j"))) : std::nullopt);
  }
  Pairs Rows(const Session& session, JoinType type, bool condition, bool values) const {
    const auto joined = Joined(session, type, condition);
    const bool only_left = type == JoinType::LeftSemi || type == JoinType::LeftAnti, only_right = OnlyRight(type);
    // Either all columns, or only the numbers of the rows, which say what the others have to be.
    auto stream = (values ? joined : only_left ? joined.Select({Col("i")}) : only_right ? joined.Select({Col("j")}) : joined.Select({Col("i"), Col("j")})).Stream();
    const size_t columns = left_.schema().fields.size(), i = values ? shape_.columns : 0, j = values ? i + (only_right ? 0 : columns) : !only_right;
    Pairs pairs;
    while (const auto batch = stream.Next()) {
      const auto table = Table::FromBatches(batch->schema(), {*batch});
      const auto size = batch->num_rows();
      const auto left = only_right ? std::vector<Cell>(size) : Values(table, i), right = only_left ? std::vector<Cell>(size) : Values(table, j);
      for (size_t row = 0; row < size; ++row) {
        pairs.emplace_back(left[row], right[row]);
        if (!values) continue;
        const auto expected = (only_right ? "" : left[row] ? left_rows_[*left[row]] : nulls_) + (only_left || only_right ? "" : " | ") +
                              (only_left ? "" : right[row] ? right_rows_[*right[row]] : nulls_);
        const auto found = detail::ShowRow(*batch, row);
        Check(found == expected, shape_.name + ": the row is\n" + found + "\nand not\n" + expected);
      }
    }
    return pairs;
  }
  // The rows, or nothing if the limit is too small, and whether some went to disk.
  std::pair<std::optional<Pairs>, bool> Run(const std::shared_ptr<Runtime>& runtime, uint64_t limit, JoinType type, bool condition) const {
    const auto before = runtime->stats().total_spilled_bytes;
    std::optional<Pairs> rows;
    const bool values = !left_rows_.empty() && condition && (type == JoinType::Full || type == JoinType::RightAnti) &&
                        runtime == (limit == kMuch ? Without() : With())[1];
    try { rows = Rows(Session(runtime, limit), type, condition, values); }
    catch (const EngineError& error) { Check(error.code() == ErrorCode::ResourceLimit, Name(type, condition, limit) + ": " + error.what()); }
    const auto stats = runtime->stats();
    Check(!stats.working_live_bytes && !stats.spilled_bytes, Name(type, condition, limit) + ": something stays");
    return {std::move(rows), stats.total_spilled_bytes > before};
  }
  bool OnDisk(const std::shared_ptr<Runtime>& runtime, uint64_t limit, JoinType type, bool condition, const Pairs& expected) const {
    auto [rows, spilled] = Run(runtime, limit, type, condition);
    if (!rows) return false;
    std::ranges::sort(*rows);
    Check(spilled && rows == expected, Name(type, condition, limit) + (spilled ? " on disk" : " did not go to disk"));
    return true;
  }

  const Shape shape_;
  const std::vector<Kind> kinds_;
  const Table left_, right_;
  const std::vector<std::vector<int64_t>> partners_;
  std::vector<std::string> left_rows_, right_rows_;
  std::string nulls_;
};

// Some rows share a key, some keys are on one side only, and one key has a quarter of the right rows.
Shape Mixed(const std::string& name, size_t columns, int64_t most, bool nulls) {
  std::mt19937 random(7);
  Shape shape{name + (nulls ? " with NULLs" : ""), columns, {}, {}};
  const auto side = [&](std::vector<Row>& rows, size_t count, int64_t step) {
    for (size_t i = 0; i < count; ++i) {
      const auto key = i % (step == 3 ? 4 : 100) == 1 ? 1 : static_cast<int64_t>(random() % 700) * step % most;
      Row row{};
      // Rows with the same first key can differ in the others.
      for (size_t c = 0; c < columns; ++c)
        if (!nulls || i < count / 4 || random() % 9) row[c] = (key + (c && random() % 4 == 0)) % most;
      rows.push_back(row);
    }
  };
  side(shape.left, most < 100 ? 40 : 400, 2);
  side(shape.right, 2500, 3);
  return shape;
}

void EveryTypeOfKey() {
  const auto same = [](std::string sql, int64_t most = 2100, Type cast = Type::Int64) { return Kind{sql, sql, most, cast}; };
  const std::string text = "repeat('ä', # % 30) || CASE WHEN # > 0 THEN CAST(# AS VARCHAR) ELSE '' END";
  const std::string bytes = "CASE # WHEN 3 THEN CAST('\\x00' AS BLOB) WHEN 6 THEN CAST('\\x00\\xFF' AS BLOB) ELSE encode(" + text + ") END";
  // Zero and the one that is not a number can be written in several ways, and are the same key.
  const auto real = [](const std::string& type, const std::string& sign) {
    return "CAST(CASE # WHEN 0 THEN CAST('" + sign + "0.0' AS DOUBLE) WHEN 1 THEN " + sign + "CAST('NaN' AS DOUBLE) ELSE # / 8.0 END AS " + type + ")";
  };
  const auto number = same("#"), small = same("CAST(# - 128 AS TINYINT)", 256), narrow = same("CAST(# - 2147483648 AS INTEGER)");
  const auto decimal = same("CAST(# - 1000 AS DECIMAL(38, 0)) * 18446744073709551616"), key = same(text), blob = same(bytes);
  const Kind single{real("FLOAT", "-"), real("FLOAT", ""), 2100}, whole{real("DOUBLE", "-"), real("DOUBLE", ""), 2100};
  const std::vector<std::vector<Kind>> all{{same("# = 1", 2)}, {small}, {narrow}, {decimal}, {whole}, {key}, {blob},
      {number, number}, {narrow, number}, {key, number}, {blob, key}, {number, number, number}, {small, decimal, key}};
  // A join only reads the values of these in another way. All that follows is the same code as for one of those above.
  const std::vector<Kind> others{
      same("CAST(# - 32768 AS SMALLINT)"), same("# - 9223372036854775807 - 1"), same("CAST(255 - # AS UTINYINT)", 256), same("CAST(65535 - # AS USMALLINT)"),
      same("CAST(4294967295 - # AS UINTEGER)"), same("CAST(18446744073709551615 - CAST(# AS DECIMAL(38, 0)) * 4294967296 AS UBIGINT)"),
      single, same("CAST(# AS DECIMAL(9, 2)) / 4"), same("CAST(# AS DECIMAL(27, 2)) - 1234567890123456789012.25"),
      same("DATE '1966-01-02' + CAST(# AS INTEGER)"), same("DATE '1966-01-02' + CAST(# AS INTEGER)", 2100, Type::Date64()),
      same("(# - 1000) * 4294967296", 2100, Type::TimestampUs()), same("# - 1000", 2100, Type::TimestampUtc()), same("# - 1000", 2100, Type::Timestamp(TimeUnit::Nano)),
      same(text, 2100, Type::LargeUtf8()), same(bytes, 2100, Type::LargeBinary())};
  const auto shape = [](const std::vector<Kind>& kinds, bool nulls) {
    int64_t most = 2100;
    std::string name;
    for (const auto& kind : kinds) most = std::min(most, kind.most), name += (name.empty() ? "" : ", ") + kind.sql;
    return Mixed(name, kinds.size(), most, nulls);
  };
  for (const auto& kinds : all) {
    Joins(shape(kinds, false), kinds).InMemory({JoinType::Inner, JoinType::LeftAnti}, false);
    Joins joins(shape(kinds, true), kinds);
    joins.WithValues();
    joins.InMemory();
    joins.OnDisk();
  }
  for (const auto& kind : others) {
    Joins joins(shape({kind}, true), {kind});
    joins.WithValues();
    joins.InMemory({JoinType::Full});
    if (kind.cast == Type::LargeUtf8()) joins.OnDisk({JoinType::Full}, true);
  }
  Joins pair(shape({narrow, number}, true), {narrow, number});
  pair.WithValues();
  pair.OnDisk(kAll, true);
  pair.OnDiskWithLessAndLess();
}

// Enough rows for four threads to join them on disk. Each of these needs 2 MiB of the limit.
void ManyRowsOnDisk() {
  std::mt19937 random(7);
  Shape shape{"many rows", 1, {}, {}};
  const auto row = [](int64_t n, bool valid) { return valid ? Row{n, n / 3} : Row{}; };
  for (int64_t j = 0; j < 90000; ++j) shape.right.push_back(row(j % 1009 ? j : 7, j % 509));
  for (int i = 0; i < 20000; ++i) shape.left.push_back(row(random() % 90000, i % 211));
  const Kind text{"'key-' || #"};
  for (const auto& kinds : std::vector<std::vector<Kind>>{{{"#"}}, {text}, {{"CAST(# AS INTEGER)"}, text}}) {
    shape.columns = kinds.size();
    Joins(shape, kinds, 4000).OnDisk(kinds.size() == 2 ? std::vector{JoinType::Full, JoinType::LeftSemi, JoinType::RightAnti} : std::vector{JoinType::Full}, true);
  }
}

// A key has more pairs than a batch, and only some of the last ones pass the condition.
void OneKeyWithManyRows() {
  Shape shape{"a key with many rows", 1, std::vector<Row>(20001, {2}), std::vector<Row>(20000, {1})};
  for (const int i : {0, 7, 19997, 19998, 19999, 20000}) shape.left[i] = {1};
  shape.right[5000] = {}, shape.right[19990] = {3};
  const Joins joins(std::move(shape), {{"#"}}, 5000);
  joins.InMemory();
  joins.OnDisk({JoinType::Full, JoinType::LeftAnti, JoinType::RightSemi}, true);
}

// Threads take 4096 left rows each. Every second time these have many partners, and the next ones are done before.
void LaterRowsAreDoneFirst() {
  Shape shape{"later rows are done first", 1, {}, {}};
  for (int64_t j = 0; j < 1000; ++j) shape.right.push_back({j % 50}), shape.right.push_back({1000 + j});
  for (int64_t i = 0; i < 40000; ++i) shape.left.push_back({i / 4096 % 2 ? 1000 + i % 2000 : i % 200});
  Joins(std::move(shape), {{"#"}}, 5000).InMemory({JoinType::Inner, JoinType::Left, JoinType::LeftSemi});
}

void SidesWithoutRows() {
  for (const auto& kinds : std::vector<std::vector<Kind>>{{{"#"}}, {{"#"}, {"#"}}, {{"CAST(# AS VARCHAR)"}}}) {
    const auto full = Mixed("both sides", kinds.size(), 100, false);
    auto left = full, right = full, null = full;
    left.name = "no left rows", left.left.clear();
    right.name = "no right rows", right.right.clear();
    null.name = "only NULLs on the right side";
    for (auto& row : null.right) row.back() = row.front() = {};
    for (const auto& shape : {left, right, null}) Joins(shape, kinds).InMemory();
  }
}

const std::vector<Kind> kLong{{"#"}}, kInt{{"CAST(# AS INTEGER)"}}, kPair{{"#"}, {"#"}};
constexpr int64_t kLeast = std::numeric_limits<int64_t>::min(), kGreatest = std::numeric_limits<int64_t>::max();

// Integers that differ only in their upper bits, multiples, negative ones, those around 32 bits, and the greatest. Every
// second number has rows on the right side. A second key has few numbers, and stands behind or in front.
void IntegersInAllPlaces() {
  std::mt19937_64 random(7);
  std::vector<std::pair<std::string, std::vector<int64_t>>> places(6);
  size_t next = 0;
  for (const auto* name : {"around 32 bits", "multiples", "any", "tenant and number", "with equal halves of their hashes", "at both ends"}) places[next++].first = name;
  for (int64_t n = 0; n < 2000; ++n) {
    places[0].second.push_back((n % 2 ? 1 : -1) * (int64_t{1} << (31 + n / 2 % 3)) + n / 6 - 170);
    places[1].second.push_back((n - 1000) * 2036);
    places[2].second.push_back(static_cast<int64_t>(random()));
    places[3].second.push_back((n / 100 - 10) * (int64_t{1} << 48) + n % 100);
    places[4].second.push_back(static_cast<int64_t>(static_cast<uint64_t>(n / 2 - n % 2 * 1000) * 614540362697595703));
    places[5].second.push_back(n % 2 ? kLeast + n / 2 : kGreatest - n / 2);
  }
  for (const int shift : {0, 20, 31, 32, 33, 36, 40, 44, 48, 51}) {
    auto& [name, numbers] = places.emplace_back("shifted by " + std::to_string(shift), std::vector<int64_t>());
    for (int64_t n = -1000; n < 1000; ++n) numbers.push_back(n * (int64_t{1} << shift) + 1);
  }
  for (const auto& [name, numbers] : places) {
    Shape alone{name, 1, {}, {}}, before{name + ", then a small one", 2, {}, {}}, after{"a small one, then " + name, 2, {}, {}};
    const auto add = [&](std::vector<Row> Shape::*side, Cell n, int64_t small) {
      (alone.*side).push_back({n}), (before.*side).push_back({n, small}), (after.*side).push_back({small, n});
    };
    for (int row = 0; row < 3000; ++row) add(&Shape::right, random() % 1001 ? Cell(numbers[random() % 1000 * 2]) : Cell(), static_cast<int64_t>(random() % 3));
    for (int row = 0; row < 3000; ++row) add(&Shape::left, numbers[random() % 1000 * 2 + (random() % 5 < 2)], static_cast<int64_t>(random() % 3));
    for (const auto& [shape, kinds] : {std::pair{alone, kLong}, std::pair{before, kPair}, std::pair{after, kPair}}) {
      const Joins joins(shape, kinds);
      joins.InMemory({JoinType::Full, JoinType::LeftSemi, JoinType::RightAnti}, false);
      joins.Groups();
    }
  }
}

// A join on one integer finds its rows in an array with a place for each number of the range, or in a hash table, as its
// keys, gaps and rows decide. Here are both sides of each limit, and rows of the left side beyond both ends.
void ArraysAndHashTables() {
  struct Spread { int64_t keys, range, rows, low = 0; int repeats = 1; bool nulls = false; int64_t reach = 1; };
  for (const auto& [keys, range, rows, low, repeats, nulls, reach] : std::vector<Spread>{
           {3000, 6000, 5000}, {3000, 48000, 5000}, {3000, 48100, 5000}, {3000, 48000, 3000}, {3000, 48000, 2900}, {50, 5000, 20000}, {50, 5001, 20000}, {1, 1, 1000},
           {3000, 40000, 9000, 0, 3}, {3000, 40000, 9000, 0, 1, true}, {3000, 40000, 9000, -20000, 2, true}, {3000, 40000, 9000, 0, 1, false, 500},
           {3000, 40000, 9000, INT32_MIN + 10000}, {3000, 40000, 9000, INT32_MAX - 60000}, {3000, 40000, 9000, kLeast + 10000}, {3000, 40000, 9000, kGreatest - 60000},
           // Enough for several threads, with gaps and without.
           {70000, 100000, 3000}, {70000, 100000, 3000, 5, 2}, {70000, 70000, 3000, kGreatest - 80000}, {70000, 100000, 3000, 5, 1, true}, {100000, int64_t{1} << 40, 3000, 0, 2}}) {
    Shape shape{std::to_string(keys) + " keys in " + std::to_string(range) + " from " + std::to_string(low) + ", " + std::to_string(rows) + " rows", 1, {}, {}};
    const auto spread = [&](int64_t n) { return static_cast<int64_t>(static_cast<__int128_t>(n) * 2654435761 % range); };
    // Four threads divide the range of 100,000 keys among them. These are the numbers where a part can end.
    const auto border = [&](int64_t n) { return range / 16 * (n / 2) - n % 2; };
    for (int64_t i = 0; i < keys; ++i) {
      const int64_t n = i / repeats;
      auto number = spread(n);
      if (n == 1 || number == range - 1) number = n == 1 ? range - 1 : spread(1);  // The last one is always there, as the first.
      if (range > INT32_MAX && n > 1 && n < 32) number = border(n);
      shape.right.push_back({nulls && i % 7 == 3 ? Cell() : low + number});
    }
    for (int64_t n = 2; n < 32; ++n) shape.left.push_back({low + border(n)});
    const int64_t beyond = range / 8 * reach + 1;
    for (int64_t i = 0; i < rows; ++i)
      shape.left.push_back({nulls && i % 7 == 3 ? Cell() : low - beyond + static_cast<int64_t>(static_cast<__int128_t>(i * 2654435761 % 4294967296) * (range + 2 * beyond) >> 32)});
    const bool small = std::ranges::all_of(shape.left, [](const Row& row) { return !row[0] || *row[0] == static_cast<int32_t>(*row[0]); });
    Joins(shape, small ? kInt : kLong, 9000).InMemory({JoinType::Inner, JoinType::Full, JoinType::LeftSemi, JoinType::RightAnti});
    if (small) Joins(shape, kLong, 9000).InMemory({JoinType::Full, JoinType::LeftAnti}, false);
  }
}

// Numbers that follow one another need no table at all. The last one says whether they do.
void NumbersInARow() {
  for (const auto& [kinds, greatest] : {std::pair{kInt, int64_t{INT32_MAX}}, std::pair{kLong, kGreatest}})
    for (const int64_t count : {1, 4, 5000, 70000})
      for (const std::string last : {"follows", "repeated", "gap", "wraps", "none"}) {
        Shape shape{std::to_string(count) + " in a row, the last one " + last, 1, {}, {}};
        for (int64_t i = 0; i < count; ++i) shape.right.push_back({greatest - count + 1 + i});
        if (count > 3 && last == "repeated") shape.right.back() = {greatest - 1};
        if (count > 3 && last == "gap") shape.right[count - 2] = {greatest - 2};  // Both ends are still right.
        if (last == "wraps") shape.right.back() = {-greatest - 1};
        if (last == "none") shape.right.back() = {};
        shape.left = {{-greatest - 1}, {greatest}, {greatest - 1}, {greatest - 2}, {}, {greatest - count}, {greatest - count + 1}, {greatest}};
        const Joins joins(std::move(shape), kinds, 5000);
        joins.InMemory({JoinType::Full, JoinType::LeftSemi}, false);
        if (count == 5000 && greatest == kGreatest) joins.OnDisk();
      }
}

// Two integers, of which the first ones come in short runs. Then an array over the first one leads to the run.
void PairsInRuns() {
  std::mt19937 random(7);
  for (const auto& [firsts, longest, sorted] : {std::tuple{5, 4, true}, std::tuple{3000, 1, true}, std::tuple{3000, 8, true}, std::tuple{3000, 9, true}, std::tuple{3000, 4, false},
                                                std::tuple{70000, 1, true}, std::tuple{70000, 3, true}})
    for (const bool repeated : {false, true}) {
      Shape shape{std::to_string(firsts) + " runs of up to " + std::to_string(longest) + (sorted ? "" : ", mixed") + (repeated ? ", with the same pair twice" : ""), 2, {}, {}};
      for (int64_t a = 0; a < firsts; ++a) {
        if (a % 19 == 7) continue;
        const int64_t length = a % 11 == 3 ? longest : 1 + static_cast<int64_t>(random() % longest);
        for (int64_t b = 0; b < length; ++b) shape.right.push_back({kGreatest - firsts + a, repeated && b && a % 3 == 0 ? b - 1 : b});
      }
      shape.left = {{shape.right.front()[0], 0}, {shape.right.back()[0], 0}};
      if (!sorted) std::ranges::shuffle(shape.right, random);
      for (int i = 0; i < 3000; ++i) shape.left.push_back({random() % 50 ? Cell(kGreatest - firsts + static_cast<int64_t>(random() % (firsts + 1))) : Cell(), static_cast<int64_t>(random() % (longest + 1))});
      Joins(shape, kPair, 5000).InMemory({JoinType::Full, JoinType::LeftSemi, JoinType::RightAnti}, false);
      shape.right[shape.right.size() / 2][1] = {};
      Joins(std::move(shape), kPair, 5000).InMemory({JoinType::Full}, false);
    }
}
}  // namespace

int main() {
  try {
    RUN(EveryTypeOfKey());
    RUN(ManyRowsOnDisk());
    RUN(OneKeyWithManyRows());
    RUN(LaterRowsAreDoneFirst());
    RUN(SidesWithoutRows());
    RUN(IntegersInAllPlaces());
    RUN(ArraysAndHashTables());
    RUN(NumbersInARow());
    RUN(PairsInRuns());
  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
  }
}
