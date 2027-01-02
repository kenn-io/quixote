// SPDX-License-Identifier: MIT
// The keys of a join filter the scan of a Parquet file also if the file has another integer type than the other side. A number that does
// not fit into the type of the file has no partner there, and must not look like one that fits.
#include <algorithm>
#include <filesystem>
#include <random>
#include <string>
#include <utility>
#include <vector>

#include "array_fixture.h"
#include "check.h"
#include "join.h"
#include "parquet_files.h"
#include "parquet_pages.h"
#include "quixote/parquet.h"
#include "quixote/query.h"
#include "quixote/sql.h"
#include "run_test.h"
#include "runtime_factory.h"
#include "test_platform.h"

using namespace quixote;
using namespace quixote::detail;

namespace {
struct Integer {
  std::string name;
  Int128 least, most;
};
const std::vector<Integer> kIntegers{{"TINYINT", INT8_MIN, INT8_MAX},   {"SMALLINT", INT16_MIN, INT16_MAX}, {"INTEGER", INT32_MIN, INT32_MAX}, {"BIGINT", INT64_MIN, INT64_MAX},
                                     {"UTINYINT", 0, UINT8_MAX},        {"USMALLINT", 0, UINT16_MAX},       {"UINTEGER", 0, UINT32_MAX},       {"UBIGINT", 0, UINT64_MAX}};
// The least and the greatest number of each type, those beside them, and a few small ones. Many of them have the same lowest bits.
std::vector<Int128> Numbers(const Integer& type) {
  std::vector<Int128> out;
  const auto add = [&](Int128 n) { if (n >= type.least && n <= type.most) out.push_back(n); };
  for (const auto& other : kIntegers)
    for (const int by : {-1, 0, 1}) for (const auto bound : {other.least, other.most, other.most + 6}) add(bound + by);
  for (const int n : {-7, 3, 5, 44, 100}) add(n);
  std::ranges::sort(out);
  out.erase(std::unique(out.begin(), out.end()), out.end());
  return out;
}

std::string Text(Int128 n) {
  if (n < 0) return "-" + Text(-n);
  return (n > 9 ? Text(n / 10) : "") + std::to_string(static_cast<int>(n % 10));
}
std::vector<std::string> Texts(const std::vector<Int128>& numbers) {
  std::vector<std::string> out;
  for (const auto n : numbers) out.push_back(Text(n));
  return out;
}

struct Fixture {
  std::filesystem::path dir = MakeTestDirectory("quixote-join-key-types");
  std::shared_ptr<Runtime> runtime = MakeTestRuntime({4, 2, 256 << 20, dir / "disk"});
  Session session{runtime, 128 << 20};
  ~Fixture() { std::filesystem::remove_all(dir); }
  // `keys` as SQL, NULL too. The rows are numbered in `v`, and each row group has `group` of them.
  void File(const std::string& name, const std::string& type, const std::vector<std::string>& keys, uint32_t group = 100) {
    Memory("rows_of_" + name, type, keys);
    const auto path = (dir / (name + ".parquet")).generic_string();
    WriteParquet(session.Sql("SELECT k, v FROM rows_of_" + name + " ORDER BY v"), path, {.row_group_rows = group, .page_rows = std::min<uint32_t>(group, 50), .overwrite = true});
    RegisterParquet(session, name, path);
  }
  void Memory(const std::string& name, const std::string& type, const std::vector<std::string>& keys) {
    session.Execute("CREATE OR REPLACE TABLE " + name + " (k " + type + ", v BIGINT)");
    std::string rows;
    for (size_t i = 0; i < keys.size(); ++i) rows += (i ? ", (" : "(") + keys[i] + ", " + std::to_string(i) + ")";
    session.Execute("INSERT INTO " + name + " VALUES " + rows);
  }
  // The first row of the answer as text, and how many rows the scan of the file handed on. A join on disk makes its filter in another way.
  std::pair<std::string, uint64_t> Run(const std::string& sql, bool disk = false) {
    const JoinsGoToDisk always(disk);
    const auto result = session.Sql(sql).Collect({.profile = true});
    CHECK((result.profile()->total_spilled_bytes > 0) == disk);
    std::string row;
    for (size_t c = 0; c < result.schema().fields.size(); ++c) {
      const auto cell = Values(result, c).at(0);
      row += (c ? "|" : "") + (cell ? std::to_string(*cell) : "NULL");
    }
    const auto profile = result.profile();
    for (const auto& op : profile->operators) if (op.name == "ParquetScan") return {row, op.rows_out};
    return {row, 0};
  }
};


// Each type of the file with each type of the other side.
void EveryPairOfIntegers(bool sorted) {
  Fixture f;
  for (const auto& left : kIntegers) {
    // Each number is there a few times, far apart, and there are many others between them. If the rows are sorted, the statistics of the
    // row groups and the pages rule out most of them, and some have only numbers near the greatest one.
    auto numbers = Numbers(left);
    std::vector<Int128> rows;
    for (int i = 0; i < 900; ++i) rows.push_back(i % 3 == 1 ? numbers[i / 3 % numbers.size()] : Int128{i % 40 + 45});
    if (sorted) std::ranges::sort(rows);
    f.File("t", left.name, Texts(rows), 40);
    for (const auto& right : kIntegers) {
      const auto keys = Numbers(right);
      f.Memory("s", right.name, Texts(keys));
      int64_t count = 0, sum = 0, without = 0;
      for (size_t i = 0; i < rows.size(); ++i) if (std::ranges::binary_search(keys, rows[i])) ++count, sum += static_cast<int64_t>(i);
      // With a predicate: the C++ library of Windows does not compile a search for a number of 128 bits.
      for (const auto key : keys) without += std::ranges::none_of(rows, [&](Int128 n) { return n == key; });
      const auto expected = std::to_string(count) + "|" + std::to_string(sum);
      for (const bool disk : {false, true}) {
        if (disk && sorted) continue;  // Its filter does not depend on the order.
        const auto inner = f.Run("SELECT count(*), CAST(sum(t.v) AS BIGINT) FROM t JOIN s ON t.k = s.k", disk).first;
        if (inner != expected) std::fprintf(stderr, "%s with %s%s: %s, not %s\n", left.name.c_str(), right.name.c_str(), disk ? " on disk" : "", inner.c_str(), expected.c_str());
        CHECK(inner == expected);
        CHECK(f.Run("SELECT count(*), CAST(sum(v) AS BIGINT) FROM t WHERE k IN (SELECT k FROM s)", disk).first == expected);
        CHECK(f.Run("SELECT count(*) FROM s WHERE NOT EXISTS (SELECT 1 FROM t WHERE t.k = s.k)", disk).first == std::to_string(without));
      }
      // Few keys, so that only their rows come from the scan. UBIGINT and a type with a sign are compared as DECIMAL(20, 0), which
      // has numbers that no filter can have.
      f.Memory("s", right.name, {"5", "44"});
      const auto [few, rows_out] = f.Run("SELECT count(*), CAST(min(t.k) AS BIGINT) FROM t JOIN s ON t.k = s.k");
      const auto wanted = std::ranges::count_if(rows, [](Int128 n) { return n == 5 || n == 44; });
      CHECK(few == std::to_string(wanted) + "|5");
      const bool filters = (left.name != "UBIGINT" && right.name != "UBIGINT") || (!left.least && !right.least);
      if (filters != (rows_out == static_cast<uint64_t>(wanted))) std::fprintf(stderr, "%s with %s: %zu rows from the scan\n", left.name.c_str(), right.name.c_str(), static_cast<size_t>(rows_out));
      CHECK(filters ? rows_out == static_cast<uint64_t>(wanted) : rows_out == rows.size());
    }
  }
}

// Joins of one file with one or two tables. Keys of both sides lie close together or a power of two apart, and some are NULL. The
// same rows in memory have no filter and give the expected answer.
void RandomJoins(unsigned seed) {
  std::mt19937_64 random(seed);
  const auto pick = [&](uint64_t n) { return random() % n; };
  Fixture f;
  for (int round = 0; round < 6; ++round) {
    const auto& type_a = kIntegers[pick(kIntegers.size())];
    const auto& type_b = kIntegers[pick(kIntegers.size())];
    const uint64_t rows = 1 + pick(6000);
    // `span` different numbers from `from` on. Every thirteenth row has none.
    struct Range { Int128 from; uint64_t span; };
    const auto within = [&](const Integer& type) {
      const auto width = static_cast<UInt128>(type.most - type.least);
      const auto span = static_cast<uint64_t>(std::min<UInt128>(width, 1 + pick(pick(2) ? 50 : 20000)));
      const Int128 places[]{type.least, type.most - Int128{span}, type.least + static_cast<Int128>(width / 2) - Int128{span / 2}, 0};
      return Range{std::min(places[pick(4)], type.most - Int128{span}), span};
    };
    const auto key = [&](const Integer& type, const Range& range, const std::string& i) {
      return "CASE WHEN " + i + " % 13 <> 5 THEN CAST(CAST(" + i + " * 7919 % " + std::to_string(range.span + 1) + " AS DECIMAL(38, 0)) + " + Text(range.from) + " AS " + type.name + ") END";
    };
    const auto a = within(type_a), b = within(type_b);
    f.session.Execute("CREATE OR REPLACE TABLE memory AS SELECT " + key(type_a, a, "range") + " AS a, " + key(type_b, b, "(range * 31 // 7)") + " AS b, range AS v FROM range(" +
                      std::to_string(rows) + ")" + (pick(2) ? " ORDER BY a, v" : ""));
    const auto path = (f.dir / ("random" + std::to_string(round) + ".parquet")).generic_string();
    const auto group = static_cast<uint32_t>(1 + pick(2000));
    WriteParquet(f.session.Sql("SELECT * FROM memory"), path, {.row_group_rows = group, .page_rows = static_cast<uint32_t>(1 + pick(group)), .overwrite = true});
    RegisterParquet(f.session, "file", path);
    const auto table = [&](const std::string& name, const Range& beside) {
      const auto& type = kIntegers[pick(kIntegers.size())];
      auto range = Range{beside.from + static_cast<int64_t>(pick(20)) - 10, 1 + pick(pick(3) ? 10 : 30000)};
      if (pick(3) == 0) range.from += Int128{1} << (8 << pick(3));
      if (pick(3) == 0) range.from -= Int128{1} << (8 << pick(3));
      range.from = std::clamp(range.from, type.least, type.most);
      range.span = static_cast<uint64_t>(std::min<UInt128>(range.span, static_cast<UInt128>(type.most - range.from)));
      // With more rows for each key, two joins would make millions.
      const auto many = std::min<uint64_t>(pick(3) ? 100 : 40000, 3 * (range.span + 1));
      f.session.Execute("CREATE OR REPLACE TABLE " + name + " AS SELECT " + key(type, range, "range") + " AS k, range AS w FROM range(" + std::to_string(1 + pick(many)) + ")");
      return type.name;
    };
    const auto names = type_a.name + " " + type_b.name + " with " + table("one", a) + " " + table("two", b);
    const std::string answer = "SELECT count(*), coalesce(CAST(sum(t.v) AS BIGINT), 0), coalesce(CAST(sum(t.v * 7 % 1000) AS BIGINT), 0) FROM ";
    for (const std::string& joins : {answer + "%t AS t JOIN one ON t.a = one.k", answer + "%t AS t JOIN one ON t.a = one.k JOIN two ON t.b = two.k",
                                     answer + "%t AS t RIGHT JOIN one ON t.a = one.k",
                                     answer + "%t AS t JOIN one ON t.a = one.k AND t.b = one.w", answer + "%t AS t WHERE a IN (SELECT k FROM one) AND b IN (SELECT k FROM two) AND v % 5 <> 2",
                                     answer + "(SELECT DISTINCT w AS v FROM one WHERE NOT EXISTS (SELECT 1 FROM %t AS x WHERE x.a = one.k)) AS t"}) {
      const auto with = [&](const std::string& name) {
        auto sql = joins;
        return sql.replace(sql.find("%t"), 2, name);
      };
      const auto expected = f.Run(with("memory")).first;
      for (const bool disk : {false, true}) {
        const auto got = f.Run(with("file"), disk).first;
        if (got != expected) std::fprintf(stderr, "seed %u, round %d, %s%s: %s, not %s\n%s\n", seed, round, names.c_str(), disk ? " on disk" : "", got.c_str(), expected.c_str(), joins.c_str());
        CHECK(got == expected);
      }
    }
  }
}

// Times are numbers too. Two types of them need the same unit.
void Times() {
  Fixture f;
  const auto moment = [](const std::string& type, const std::string& i) {
    return type == "TIME" ? "CAST(TIMESTAMP '2027-01-01' + INTERVAL 1 SECOND * " + i + " AS TIME)" : type == "INTERVAL" ? "INTERVAL 1 SECOND * " + i
         : type == "DATE" ? "DATE '1969-12-01' + CAST(" + i + " AS INTEGER)" : "CAST(TIMESTAMP '1969-12-01' + INTERVAL 1 DAY * " + i + " AS " + type + ")";
  };
  const std::pair<std::string, std::string> pairs[]{{"DATE", "DATE"}, {"TIMESTAMP", "TIMESTAMP"}, {"TIMESTAMP_S", "TIMESTAMP_S"}, {"TIMESTAMP_MS", "TIMESTAMP_MS"}, {"TIMESTAMP_NS", "TIMESTAMP_NS"},
                                                    {"TIMESTAMP", "DATE"}, {"TIMESTAMP", "TIMESTAMP_S"}, {"TIME", "TIME"}};
  for (const auto& [left, right] : pairs) {
    const auto path = (f.dir / "times.parquet").generic_string();
    WriteParquet(f.session.Sql("SELECT " + moment(left, "(range % 60)") + " AS k, range AS v FROM range(6000)"), path, {.row_group_rows = 1000, .page_rows = 100, .overwrite = true});
    RegisterParquet(f.session, "t", path);
    f.session.Execute("CREATE OR REPLACE TABLE s AS SELECT " + moment(right, "(range * 30 + 7)") + " AS k FROM range(2)");
    for (const bool disk : {false, true}) {
      const auto [got, scanned] = f.Run("SELECT count(*), CAST(sum(v) AS BIGINT) FROM t JOIN s ON t.k = s.k", disk);
      if (got != "200|598400" || scanned > 1000) std::fprintf(stderr, "%s with %s: %s, %zu rows from the scan\n", left.c_str(), right.c_str(), got.c_str(), static_cast<size_t>(scanned));
      CHECK(got == "200|598400" && scanned <= 1000);  // A filter for numbers far apart takes a few others, too.
    }
  }
}

// A UBIGINT from 2^63 on is a negative number in a filter. So the bounds of a row group or page with keys on both sides of that say nothing,
// and it has to be read. Of the 400 keys in a row here, the second row group has such keys, and its first page too.
void KeysOnBothSidesOfTheSign(bool index) {
  Fixture f;
  constexpr int kRows = 400, kFirst = -130;
  const auto key = [](int from_border) { return (Int128{1} << 63) + from_border; };
  std::vector<std::string> keys;
  for (int v = 0; v < kRows; ++v) keys.push_back(Text(key(kFirst + v)));
  f.Memory("rows", "UBIGINT", keys);
  const auto file = test::MakeFile(test::PagesOf(f.session.Sql("SELECT k, v FROM rows ORDER BY v").Collect(), {.statistics = true}), {.group_rows = 100, .page_rows = 50, .index = index});
  f.session.RegisterQuery("t", ScanParquet(f.session, {test::InMemory(file)}));
  // The border itself, its neighbors, the ends of row groups and pages, and keys that are not there.
  const std::vector<std::vector<int>> partners{{0}, {-1}, {1}, {-1, 0}, {-30}, {-31}, {19}, {20}, {69}, {70}, {kFirst}, {kFirst + kRows - 1}, {kFirst, kFirst + kRows - 1}, {-2, 40}, {kFirst - 1}, {kFirst + kRows}, {-131, 5, 270}};
  for (const auto& wanted : partners) {
    std::vector<std::string> few{"0", "18446744073709551615"};
    int64_t count = 0, sum = 0;
    for (const int n : wanted) {
      few.push_back(Text(key(n)));
      if (n >= kFirst && n < kFirst + kRows) ++count, sum += n - kFirst;
    }
    const auto expected = std::to_string(count) + "|" + (count ? std::to_string(sum) : "NULL");
    // With 0 and the greatest number, and with nothing but the keys.
    for (const bool alone : {false, true}) {
      f.Memory("s", "UBIGINT", alone ? std::vector(few.begin() + 2, few.end()) : few);
      for (const bool disk : {false, true}) {
        const auto [joined, rows_out] = f.Run("SELECT count(*), CAST(sum(t.v) AS BIGINT) FROM t JOIN s ON t.k = s.k", disk);
        if (joined != expected) std::fprintf(stderr, "key %d from the border: %s, not %s\n", wanted.front(), joined.c_str(), expected.c_str());
        CHECK(joined == expected);
        CHECK(!alone || disk || rows_out < kRows);  // There is a filter.
        CHECK(f.Run("SELECT count(*), CAST(sum(v) AS BIGINT) FROM t WHERE k IN (SELECT k FROM s)", disk).first == expected);
      }
    }
  }
}

// A DECIMAL with up to 18 digits is a whole number of its smallest unit.
void Decimals(bool sorted) {
  Fixture f;
  const std::pair<std::string, std::string> types[]{{"DECIMAL(4, 1)", "0.1"}, {"DECIMAL(9, 2)", "0.01"}, {"DECIMAL(18, 0)", "1"}, {"DECIMAL(18, 4)", "0.0001"}};
  // Each number from -3,000 to 2,999 once. The other side has the third one and 1,234.
  constexpr int kRows = 6000;
  int64_t sum = 0;
  for (int64_t v = 0; v < kRows; ++v) if (const auto n = v * 7919 % kRows - 3000; n == -2998 || n == 1234) sum += v;
  for (const auto& [type, unit] : types) {
    const auto path = (f.dir / "decimals.parquet").generic_string();
    WriteParquet(f.session.Sql("SELECT CAST((range * 7919 % 6000 - 3000) * " + unit + " AS " + type + ") AS k, range AS v FROM range(6000)" + (sorted ? " ORDER BY k" : "")),
                 path, {.row_group_rows = 1000, .page_rows = 100, .overwrite = true});
    RegisterParquet(f.session, "t", path);
    f.session.Execute("CREATE OR REPLACE TABLE s AS SELECT CAST((range * 4232 - 2998) * " + unit + " AS " + type + ") AS k FROM range(2)");
    for (const bool disk : {false, true}) {
      const auto [got, scanned] = f.Run("SELECT count(*), CAST(sum(v) AS BIGINT) FROM t JOIN s ON t.k = s.k", disk);
      if (got != "2|" + std::to_string(sum) || scanned > 100) std::fprintf(stderr, "%s: %s, %zu rows from the scan\n", type.c_str(), got.c_str(), static_cast<size_t>(scanned));
      CHECK(got == "2|" + std::to_string(sum) && scanned <= 100);  // A filter for numbers far apart takes a few others, too.
    }
  }
}
}  // namespace

int main() {
  for (const bool sorted : {false, true}) RUN(EveryPairOfIntegers(sorted));
  RUN(Times());
  for (const bool index : {false, true}) RUN(KeysOnBothSidesOfTheSign(index));
  for (const bool sorted : {false, true}) RUN(Decimals(sorted));
  for (unsigned seed = 1; seed <= 3; ++seed) RUN(RandomJoins(seed));
}
