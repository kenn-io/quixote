// SPDX-License-Identifier: MIT
#pragma once
// The rows of a join in a small model, for tests that compare the engine with it. The key of a row is a number, or NULL. Equal
// numbers make equal keys, whatever their type, so comparing the numbers gives the right answer.
#include <algorithm>
#include <array>
#include <filesystem>
#include <functional>
#include <map>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include "array_fixture.h"
#include "join.h"
#include "quixote/query.h"
#include "quixote/sql.h"
#include "runtime_factory.h"
#include "show_row.h"
#include "test_platform.h"

namespace join_model {
using namespace quixote;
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
// The condition of a join without equal keys, and what it says about the numbers.
struct Condition {
  std::string name;
  Expr expr;
  std::function<bool(const Row&, const Row&)> fits;
};
using Pairs = std::vector<std::pair<Cell, Cell>>;

struct Directory {
  ~Directory() { std::error_code ignored; std::filesystem::remove(path, ignored); }
  const std::filesystem::path path = MakeTestDirectory("quixote-join-rows");
};

// What stands beside the keys. `#` is the number of the row.
const std::vector<std::string> kValues{"CASE WHEN # % 5 <> 2 THEN 'r' || # END", "struct_pack(n := #, l := [#, NULL])", "# % 3 = 0",
                                      "CAST(CASE WHEN # % 7 <> 1 THEN # % 100 END AS TINYINT)", "CAST(CASE WHEN # % 11 <> 1 THEN # % 5000 END AS SMALLINT)"};

inline std::string Insert(std::string sql, const std::string& number) {
  for (size_t at = 0; (at = sql.find('#', at)) != std::string::npos;) sql.replace(at, 1, number);
  return sql;
}

// The keys, the number of the row and the values, in batches of different sizes that share their buffers.
inline Table Keys(const std::vector<Row>& rows, const std::vector<Kind>& kinds, bool right, const std::string& row, size_t largest, const std::vector<std::string>& more) {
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
    const auto n = "n" + std::to_string(c);
    auto value = Insert(right ? kinds[c].right : kinds[c].sql, n);
    if (schema.fields[c].nullable) value = "CASE WHEN " + n + " IS NOT NULL THEN " + value + " END";
    sql += value + " AS " + (right ? "b" : "a") + std::to_string(c) + ", ";
  }
  sql += row;
  for (size_t v = 0; v < more.size(); ++v) sql += ", " + Insert(more[v], row) + " AS " + row + std::to_string(v);
  const auto casts = session.Sql(sql + " FROM numbers");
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
inline std::vector<std::vector<int64_t>> Partners(const Shape& shape) {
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

inline std::vector<std::vector<int64_t>> Partners(const Shape& shape, const Condition& condition) {
  std::vector<std::vector<int64_t>> partners(shape.left.size());
  for (size_t i = 0; i < shape.left.size(); ++i)
    for (size_t j = 0; j < shape.right.size(); ++j)
      if (condition.fits(shape.left[i], shape.right[j])) partners[i].push_back(static_cast<int64_t>(j));
  return partners;
}

inline bool OnlyRight(JoinType type) { return type == JoinType::RightSemi || type == JoinType::RightAnti; }
// Pairs of rows in the order that a join in memory promises: that of the left side, then what is left of the right side. The
// partners of a left row come in any order, see ByRow.
inline Pairs Expected(const std::vector<std::vector<int64_t>>& partners, size_t right_rows, JoinType type, bool condition) {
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

// Puts the partners of each left row in order.
inline Pairs ByRow(Pairs pairs) {
  for (size_t begin = 0, end; begin < pairs.size(); begin = end) {
    for (end = begin + 1; end < pairs.size() && pairs[begin].first && pairs[end].first == pairs[begin].first;) ++end;
    std::sort(pairs.begin() + static_cast<std::ptrdiff_t>(begin), pairs.begin() + static_cast<std::ptrdiff_t>(end));
  }
  return pairs;
}

const std::vector<JoinType> kAll{JoinType::Inner, JoinType::Left, JoinType::Right, JoinType::Full, JoinType::LeftSemi,
                                 JoinType::LeftAnti, JoinType::RightSemi, JoinType::RightAnti};
constexpr uint64_t kMuch = 512 << 20;

class Joins {
 public:
  // Only the batches of the right side can be smaller than usual.
  Joins(Shape made, std::vector<Kind> kinds, size_t largest = 1500, const std::vector<std::string>& left_values = {}, const std::vector<std::string>& right_values = {})
      : shape_(std::move(made)), kinds_(std::move(kinds)), left_(Keys(shape_.left, kinds_, false, "i", std::max<size_t>(largest, 1500), left_values)),
        right_(Keys(shape_.right, kinds_, true, "j", largest, right_values)), partners_(Partners(shape_)) {}

  // From now on, the condition replaces the keys.
  void On(Condition condition) { partners_ = Partners(shape_, condition), condition_ = std::move(condition); }
  // From now on, joins of these types compare all columns, with the values that the constructor got.
  void WithValues(std::vector<JoinType> types = {JoinType::Full, JoinType::RightAnti}) {
    compared_ = std::move(types);
    for (auto [table, rows] : {std::pair{&left_, &left_rows_}, std::pair{&right_, &right_rows_}})
      for (const auto& batch : table->batches())
        for (uint64_t row = 0; row < batch.num_rows(); ++row) rows->push_back(detail::ShowRow(batch, row));
    for (auto [table, nulls] : {std::pair{&left_, &left_nulls_}, std::pair{&right_, &right_nulls_}})
      for (size_t c = 0; c < table->schema().fields.size(); ++c) *nulls += c ? " | NULL" : "NULL";
  }
  // With one worker and with four. With the conditions also with a directory for the disk, where nothing goes, and totals.
  void InMemory(const std::vector<JoinType>& types = kAll, bool conditions = true) const {
    for (const auto type : types)
      for (const bool condition : {false, true}) {
        if (condition && !conditions) continue;
        const auto expected = Expected(partners_, shape_.right.size(), type, condition);
        for (const auto& runtime : condition ? std::vector{Without()[1]} : conditions ? std::vector{Without()[0], Without()[1], With()[1]} : std::vector{Without()[0], Without()[1]}) {
          const auto [rows, spilled] = Run(runtime, kMuch, type, condition);
          Check(rows && ByRow(*rows) == expected && !spilled, Name(type, condition, kMuch));
        }
        if (condition || !conditions) continue;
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
  // With room for some rows of a batch only.
  void InLittleMemory(uint64_t limit, JoinType type) const {
    const auto rows = Run(Without()[1], limit, type, false).first;
    Check(rows && ByRow(*rows) == Expected(partners_, shape_.right.size(), type, false), Name(type, false, limit) + (rows ? "" : ": too little memory"));
  }
  // On disk the rows come in another order. Such a join takes much longer, most of all with the condition and four workers. It
  // only has several threads for itself if each has 2 MiB of the limit, so if there are 90,000 right rows.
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
    static const std::array runtimes{MakeTestRuntime({1, 1, 1 << 30, directory.path}), MakeTestRuntime({4, 4, 1 << 30, directory.path})};
    return runtimes;
  }
  static void Check(bool good, const std::string& what) { if (!good) throw std::runtime_error(what); }
  std::string Name(JoinType type, bool condition, uint64_t limit) const {
    return shape_.name + (condition_ ? " on " + condition_->name : "") + ", join " + std::to_string(static_cast<int>(type)) + (condition ? " with a condition" : "") + ", limit " + std::to_string(limit);
  }

  Query Joined(const Session& session, JoinType type, bool condition) const {
    std::vector<std::string> a, b;
    for (size_t c = 0; c < shape_.columns && !condition_; ++c) a.push_back("a" + std::to_string(c)), b.push_back("b" + std::to_string(c));
    auto filter = condition_ ? std::optional(condition_->expr) : std::nullopt;
    if (condition) filter = filter ? filter->And(Col("i").Less(Col("j"))) : Col("i").Less(Col("j"));
    return session.FromTable(left_).Join(session.FromTable(right_), a, b, type, filter);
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
        const auto expected = (only_right ? "" : left[row] ? left_rows_[*left[row]] : left_nulls_) + (only_left || only_right ? "" : " | ") +
                              (only_left ? "" : right[row] ? right_rows_[*right[row]] : right_nulls_);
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
    // One run of each join does, with four workers.
    const bool values = std::ranges::count(compared_, type) && (runtime == Without()[1] || (runtime == With()[1] && limit != kMuch));
    try { rows = Rows(Session(runtime, limit), type, condition, values); }
    catch (const EngineError& error) { Check(error.code() == ErrorCode::ResourceLimit, Name(type, condition, limit) + ": " + error.what()); }
    const auto stats = runtime->stats();
    Check(!stats.working_live_bytes && !stats.spilled_bytes, Name(type, condition, limit) + ": something stays");
    return {std::move(rows), stats.total_spilled_bytes > before};
  }
  bool OnDisk(const std::shared_ptr<Runtime>& runtime, uint64_t limit, JoinType type, bool condition, const Pairs& expected) const {
    const detail::JoinsGoToDisk always;
    auto [rows, spilled] = Run(runtime, limit, type, condition);
    if (!rows) return false;
    std::ranges::sort(*rows);
    Check(spilled && rows == expected, Name(type, condition, limit) + (spilled ? " on disk" : " did not go to disk"));
    return true;
  }

  const Shape shape_;
  const std::vector<Kind> kinds_;
  const Table left_, right_;
  std::vector<std::vector<int64_t>> partners_;
  std::optional<Condition> condition_;
  std::vector<JoinType> compared_;
  std::vector<std::string> left_rows_, right_rows_;
  std::string left_nulls_, right_nulls_;
};
}  // namespace join_model
