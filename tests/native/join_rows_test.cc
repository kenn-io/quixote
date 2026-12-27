// SPDX-License-Identifier: MIT
// The rows of every kind of join, over keys of every type and in every place, in memory and on disk.
#include <iostream>
#include <limits>
#include <random>
#include <tuple>

#include "join_model.h"
#include "run_test.h"

using namespace join_model;

namespace {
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
    Joins joins(shape(kinds, true), kinds, 1500, kValues, kValues);
    joins.WithValues();
    joins.InMemory();
    joins.OnDisk();
  }
  for (const auto& kind : others) {
    Joins joins(shape({kind}, true), {kind}, 1500, kValues, kValues);
    joins.WithValues();
    joins.InMemory({JoinType::Full});
    if (kind.cast == Type::LargeUtf8()) joins.OnDisk({JoinType::Full}, true);
  }
  Joins pair(shape({narrow, number}, true), {narrow, number}, 1500, kValues, kValues);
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
    for (int row = 0; row < 1500; ++row) add(&Shape::right, random() % 401 ? Cell(numbers[random() % 1000 * 2]) : Cell(), static_cast<int64_t>(random() % 3));
    for (int row = 0; row < 1500; ++row) add(&Shape::left, numbers[random() % 1000 * 2 + (random() % 5 < 2)], static_cast<int64_t>(random() % 3));
    for (const auto& [shape, kinds] : {std::pair{alone, kLong}, std::pair{before, kPair}, std::pair{after, kPair}}) {
      const Joins joins(shape, kinds);
      joins.InMemory({JoinType::Full, JoinType::LeftSemi}, false);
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
    if (small && keys < 65536) Joins(shape, kLong, 9000).InMemory({JoinType::Full, JoinType::LeftAnti}, false);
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
