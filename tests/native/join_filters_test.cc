// SPDX-License-Identifier: MIT
// The filter that a join gives to a scan of a Parquet file on its left side. It can settle a join, which then needs no index
// and writes nothing to disk. The right rows are those of the same join over tables in memory.
#include <algorithm>
#include <filesystem>
#include <iostream>
#include <map>
#include <optional>
#include <stdexcept>
#include <string>
#include <vector>

#include "batch.h"
#include "check.h"
#include "join.h"
#include "quixote/parquet.h"
#include "quixote/query.h"
#include "quixote/sql.h"
#include "run_test.h"
#include "show_row.h"
#include "test_platform.h"

using namespace quixote;

namespace {
constexpr auto Inner = JoinType::Inner, Left = JoinType::Left, Right = JoinType::Right, Full = JoinType::Full, Semi = JoinType::LeftSemi,
               Anti = JoinType::LeftAnti, RightSemi = JoinType::RightSemi, RightAnti = JoinType::RightAnti;
// What the scan of the left side returns: all rows, some that have no partner, too, only those with one, or it reads nothing.
enum class Scan { Any, Some, Exact, Nothing };

struct Case {
  std::string name, left, right;  // both sides in SQL
  std::vector<JoinType> types;
  std::vector<std::string> columns = {"u"};  // that the next step wants, if it has them
  bool disk = false;                         // whether the join writes to it,
  bool always = false;                       // even if it has enough memory
  uint64_t limit = 32 << 20;
  std::vector<size_t> workers = {1, 4};
  Scan scan = Scan::Any;
  uint64_t skipped = 0;  // the least number of row groups that the scan does not read
  bool files = true;     // The right side comes from files, too, so it counts toward the limit.
  bool directory = true; // There is one for the disk.
  bool groups = false;   // The next step makes groups, and needs no order.
  std::vector<std::string> keys = {"k"};
  std::optional<Expr> condition = std::nullopt;  // beside the equal keys
};

std::string Series(const std::string& columns, int64_t rows, int64_t first = 0) {
  return "SELECT " + columns + " FROM generate_series(" + std::to_string(first) + ", " + std::to_string(rows - 1) + ") AS g(i)";
}
// Every fifteenth number up to 6 million, in no order, and a number far outside in row `place`. An index for them does not fit
// into 32 MiB, and an array over their range does not either. A bitmap does.
std::string Fifteenth(int64_t place) {
  const auto row = std::to_string(place);
  return Series("CASE WHEN i = " + row + " THEN 1000000000000 ELSE (i - CASE WHEN i > " + row + " THEN 1 ELSE 0 END) * 7919 % 400000 * 15 END AS k, i AS v", 400001);
}

// The tables that a case can name, and the rows in each of their row groups. Those with none are in memory only.
const std::map<std::string, std::pair<std::string, uint32_t>> kTables{
    {"tenths", {Series("CASE WHEN i >= 0 THEN i * 10 END AS k, i AS u", 200000, -1), 50000}},
    {"tenths_low", {Series("CASE WHEN i >= 0 THEN i * 10 - 9223372036854775807 - 1 END AS k, i AS u", 200000, -1), 50000}},
    {"tenths_int", {Series("CASE WHEN i >= 0 THEN CAST(i * 10 - 1000000 AS INTEGER) END AS k, i AS u", 200000, -1), 50000}},
    {"fifteenth", {Series("i * 7919 % 400000 * 15 AS k, i AS v", 400000), 50000}},
    {"fifteenth_low", {Series("CASE WHEN i % 1000 <> 7 THEN i * 7919 % 400000 * 15 - 9223372036854775807 - 1 END AS k, i AS v", 400000), 50000}},
    {"fifteenth_int", {Series("CASE WHEN i % 1000 <> 7 THEN CAST(i * 7919 % 400000 * 15 - 1000000 AS INTEGER) END AS k, i AS v", 400000), 50000}},
    // The last row repeats a key that has a partner.
    {"repeated", {Series("CASE WHEN i < 400000 THEN i * 7919 % 400000 * 15 ELSE 30 END AS k, i AS v", 400001), 50000}},
    {"far_first", {Fifteenth(0), 50000}},
    {"far_middle", {Fifteenth(200000), 50000}},
    {"far_last", {Fifteenth(400000), 50000}},
    // The first and the last of 9,600,000 numbers are there, and 400,000 between them.
    {"scattered", {Series("CASE i WHEN 0 THEN 0 WHEN 1 THEN 9599999 ELSE i * 2654435761 % 9600000 END AS k, i AS v", 400000), 131072}},
    {"asked", {Series("i * 1234577 % 9600000 AS k, i AS u", 160000), 131072}},
    {"row", {Series("i AS k, i AS u, i % 7 AS g", 600000), 50000}},
    {"thirds", {Series("i * 3 AS k, i AS v", 200000), 0}},
    {"few", {"SELECT * FROM (VALUES (NULL, 0), (10, 1), (7, 2), (-1, 3), (2048, 4), (198, 5), (100, 6), (5, 7), (11, 8), (201, 9), (299999, 10), (300000, 11), (5, 12)) AS t(k, u)", 3}},
    {"few_int", {"SELECT CAST(k AS INTEGER) AS k, u FROM (VALUES (NULL, 0), (10, 1), (7, 2), (-1, 3), (2048, 4), (198, 5), (100, 6), (5, 7), (11, 8), (201, 9), (299999, 10), (300000, 11), (5, 12)) AS t(k, u)", 3}},
    // Each row group has 200 keys of its own. They go up by 17 keys at a time and start again. Some are NULL or have no partner, but
    // not the least and the greatest ones, so that a filter of the scan would seem to be of no use.
    {"steps", {Series("CASE i * 17 % 20 WHEN 5 THEN NULL WHEN 7 THEN 1 ELSE 0 END + (i // 200 * 200 + i * 17 % 200) * 1000 AS k, i AS u", 2000), 200}},
    // All keys of a row group but one are NULL.
    {"mostly_null", {Series("CASE WHEN i % 8 = 3 THEN i END AS k, i AS u", 512), 8}},
    // One key lies outside the range of the others in its row group.
    {"outside", {Series("CASE WHEN i = 11 THEN -3000 ELSE i END AS k, i AS u", 512), 8}},
    // Numbers that differ by multiples of 131,072.
    {"apart", {"SELECT * FROM (VALUES (NULL, 0), (7, 1), (131079, 2), (262151, 3), (393223, 4), (8, 5), (7, 6)) AS t(k, u)", 7}},
    // A bitmap for these fits into little memory, and an index does not.
    {"evens", {Series("CASE WHEN i = 211 THEN -2 ELSE i * 2 END AS k", 8192), 0}},
    {"least", {"SELECT * FROM (VALUES (-2, 1), (6, 2), (7, 3), (422, 4)) AS t(k, u)", 4}},
    {"greatest", {"SELECT * FROM (VALUES (NULL, 0), (9223372036844775806, 1), (9223372036844775807, 2), (9223372036844775808 - 1, 3), (9223372036844775807 + 1, 4), (9223372036844775807 + 8, 5), (9223372036844775807 + 8999970, 6), (-9223372036854775807, 7)) AS t(k, u)", 2}},
    {"texts", {Series("CASE WHEN i % 509 <> 0 THEN i * 2 * 7919 % 600000 END AS k, 'build-' || i AS v", 300000), 0}},
    {"group", {Series("i AS k, i AS u, i % 4 AS g", 1024), 256}},
    // A file stores these in 4 and in 8 bytes, and other batches have 16.
    {"decimals", {Series("i AS k, CAST(CASE WHEN i <> 2 THEN i * 2.75 - 5 END AS DECIMAL(9, 2)) AS v", 4), 1}},
    {"other_decimals", {Series("i AS k, CAST(-9.75 AS DECIMAL(9, 2)) AS v", 6, 4), 0}},
    {"long_decimals", {Series("i AS k, CAST(CASE WHEN i <> 2 THEN i * 2.75 - 5 END AS DECIMAL(18, 2)) AS v", 4), 1}},
    {"other_long_decimals", {Series("i AS k, CAST(-9.75 AS DECIMAL(18, 2)) AS v", 6, 4), 0}},
};

struct Files {
  Files() {
    const Session session(runtime, 1 << 30);
    for (const auto& [name, made] : kTables) {
      const auto query = session.Sql(made.first);
      tables.emplace(name, query.Collect());
      if (made.second) WriteParquet(query, Path(name), {.compression = ParquetCompression::Uncompressed, .row_group_rows = made.second, .page_rows = std::min(made.second, 8192u)});
    }
  }
  ~Files() { std::error_code ignored; std::filesystem::remove_all(path, ignored); }
  std::string Path(const std::string& name) const { return (path / (name + ".parquet")).string(); }
  const std::shared_ptr<Runtime> runtime = Runtime::Make({4, 2, 2ull << 30});
  const std::filesystem::path path = MakeTestDirectory("quixote-join-filters"), spill = path / "a new" / "directory";
  std::map<std::string, Table> tables;
};

struct Result {
  detail::RowSums rows;
  OperatorProfile scan;  // of the left side
  MemoryStats stats;
};

Result Run(const Files& files, const Case& test, JoinType type, bool memory, RuntimeOptions options, uint64_t limit) {
  const auto runtime = Runtime::Make(options);
  Result result;
  {
    Session session(runtime, limit);
    for (const auto& [name, table] : files.tables) {
      const auto in = [&](const std::string& sql) { return (sql + " ").find(" " + name + " ") != std::string::npos; };
      if (!memory && kTables.at(name).second && (in(test.left) || (test.files && in(test.right)))) RegisterParquet(session, name, files.Path(name));
      else if (in(test.left) || in(test.right)) session.RegisterTable(name, table);
    }
    auto query = session.Sql(test.left).Join(session.Sql(test.right), test.keys, test.keys, type, test.condition);
    std::vector<Expr> columns;
    for (const auto& name : test.columns)
      if (std::ranges::any_of(query.schema().fields, [&](const Field& field) { return field.name == name; })) columns.push_back(Col(name));
    query = test.groups ? query.GroupBy({columns[0]}, {CountRows().Alias("n"), columns.back().Sum().Alias("s")}) : query.Select(columns);
    auto stream = query.Stream({.profile = true});
    while (const auto batch = stream.Next()) result.rows.Add(*batch);
    const auto profile = stream.profile();
    if (!memory) result.scan = profile->operators.at(0);
  }
  result.stats = runtime->stats();
  return result;
}

void Check(const Files& files, const Case& test) {
  for (const auto type : test.types) {
    const auto expected = Run(files, test, type, true, {8, 1, 4ull << 30}, 2ull << 30).rows;
    auto semi = test;
    semi.columns = {"u"}, semi.groups = false;
    const auto partners = test.scan == Scan::Any ? 0 : Run(files, semi, Semi, true, {8, 1, 4ull << 30}, 2ull << 30).rows.rows;
    for (const auto workers : test.workers) {
      const auto name = test.name + ", join " + std::to_string(static_cast<int>(type)) + ", " + std::to_string(workers) + " workers: ";
      const auto check = [&](bool good, const std::string& what) { if (!good) throw std::runtime_error(name + what); };
      RuntimeOptions options{workers, 2, 1ull << 30};
      if (test.directory) options.spill_directory = files.spill;
      Result result;
      const detail::JoinsGoToDisk always(test.always);
      try { result = Run(files, test, type, false, options, test.limit); }
      catch (const EngineError& error) { check(false, error.what()); }
      const auto& stats = result.stats;
      check(result.rows.SameRows(expected), "other rows");
      check((stats.total_spilled_bytes > 0) == test.disk, test.disk ? "nothing went to disk" : "something went to disk");
      check(!stats.working_live_bytes && !stats.spilled_bytes && (!std::filesystem::exists(files.spill) || std::filesystem::is_empty(files.spill)), "something stays");
      const auto found = result.scan.rows_out;
      const auto about = "the scan returns " + std::to_string(found) + " rows, and " + std::to_string(partners) + " have a partner";
      if (test.scan == Scan::Some) check(found > partners && found < result.scan.rows_in, about);
      if (test.scan == Scan::Exact) check(found == partners, about);
      if (test.scan == Scan::Nothing) check(!found && !result.scan.rows_in && !result.scan.io_reads, about);
      check(result.scan.row_groups_pruned >= test.skipped, "the scan skips " + std::to_string(result.scan.row_groups_pruned) + " row groups");
    }
  }
}

std::vector<Case> Cases() {
  const std::string all = "SELECT * FROM ", null = "CAST(NULL AS BIGINT)", nine = "SELECT 9 - i AS k, i AS u FROM generate_series(1, 9) AS g(i)";
  std::vector<Case> cases{
      {.name = "a bitmap settles the join", .left = all + "tenths ", .right = all + "fifteenth ", .types = {Inner, Semi}},
      {.name = "the same with the least integers", .left = all + "tenths_low ", .right = all + "fifteenth_low ", .types = {Inner, Semi}},
      {.name = "the same with small integers", .left = all + "tenths_int ", .right = all + "fifteenth_int ", .types = {Inner, Semi}},
      {.name = "a repeated key settles a semi join", .left = all + "tenths ", .right = all + "repeated ", .types = {Semi}},
      // An inner join returns the partner twice, which a bitmap cannot do.
      {.name = "a repeated key does not settle an inner join", .left = all + "tenths ", .right = all + "repeated ", .types = {Inner}, .disk = true},
      // The bitmap is too large then. The join can learn that from its first rows, or after it has kept all others for it.
      {.name = "a key far outside comes first", .left = all + "tenths ", .right = all + "far_first ", .types = {Inner, Semi}, .disk = true},
      {.name = "a key far outside", .left = all + "tenths ", .right = all + "far_middle ", .types = {Inner, Semi}, .disk = true},
      {.name = "a key far outside comes last", .left = all + "tenths ", .right = all + "far_last ", .types = {Inner, Semi}, .disk = true},
      // The scan goes on beside the steps after the join. With so little memory, a sort among them would not have enough.
      {.name = "enough memory for each thread", .left = all + "tenths ", .right = all + "fifteenth ", .types = {Semi}, .workers = {8}},
      {.name = "too little memory for each thread", .left = all + "tenths ", .right = all + "fifteenth ", .types = {Semi}, .disk = true, .workers = {9}},
      {.name = "joins that need more than a bitmap", .left = all + "tenths ", .right = all + "fifteenth ", .types = {Left, Anti}, .disk = true, .workers = {4}},
      {.name = "a column of the right side", .left = all + "tenths ", .right = all + "fifteenth ", .types = {Inner}, .columns = {"u", "v"}, .disk = true, .workers = {4}},
      {.name = "a right side that belongs to the caller", .left = all + "tenths ", .right = all + "fifteenth ", .types = {Semi}, .disk = true, .limit = 28 << 20, .workers = {4}, .files = false},
      {.name = "keys that take an eighth of the limit", .left = all + "tenths ", .right = all + "fifteenth ", .types = {Semi}, .disk = true, .limit = 20 << 20, .workers = {4}},
      // The filter has one bit for each number of the range, which takes 1.2 MB, if that is not more than 1/32 of the limit.
      {.name = "an exact filter", .left = all + "asked ", .right = all + "scattered ", .types = {Inner}, .limit = 40 << 20, .scan = Scan::Exact, .directory = false},
      {.name = "an exact filter and a column of the right side", .left = all + "asked ", .right = all + "scattered ", .types = {Inner, Right}, .columns = {"u", "v"}, .limit = 40 << 20, .scan = Scan::Exact, .directory = false},
      {.name = "a filter with too little memory to be exact", .left = all + "asked ", .right = all + "scattered ", .types = {Inner, Right}, .columns = {"u", "v"}, .limit = 36 << 20, .scan = Scan::Some, .directory = false},
      {.name = "an exact filter keeps the join from the disk", .left = all + "asked ", .right = all + "scattered ", .types = {Inner, Semi}, .limit = 40 << 20, .scan = Scan::Exact},
      // Several threads fill the filter. An inner join with a repeated key still returns each pair.
      {.name = "many keys", .left = all + "row ", .right = all + "thirds ", .types = {Inner, Semi, Right}, .columns = {"u", "g"}, .limit = 512 << 20, .workers = {8}, .scan = Scan::Exact},
      {.name = "many keys, one of them twice", .left = all + "row ", .right = "SELECT k FROM thirds UNION ALL SELECT 15 AS k", .types = {Inner, Semi, Right}, .columns = {"u", "g"}, .limit = 512 << 20, .workers = {8}, .scan = Scan::Exact},
      {.name = "a small filter, and groups in no order", .left = all + "row WHERE g < 5", .right = all + "thirds WHERE v < 80000", .types = {Inner, Semi}, .columns = {"g", "v"}, .limit = 256 << 20, .workers = {8}, .groups = true},
      {.name = "NULLs among many keys, and groups in no order", .left = all + "row WHERE g < 5", .right = "SELECT CASE WHEN k <> 3000 AND k <> 120000 THEN k END AS k, v FROM thirds ", .types = {Inner}, .columns = {"g", "v"}, .limit = 256 << 20, .workers = {8}, .groups = true},
      {.name = "a join on disk filters its left side", .left = all + "row ", .right = all + "texts ", .types = {Inner, Right}, .columns = {"u", "v"}, .disk = true, .workers = {1, 8}, .scan = Scan::Exact},
      {.name = "a join on disk with 32 keys", .left = all + "row ", .right = "SELECT k % 32 AS k FROM thirds ", .types = {Semi}, .disk = true, .always = true, .limit = 12 << 20, .workers = {4}, .scan = Scan::Exact},
      {.name = "a join on disk with 32 keys, and no room for the whole range", .left = all + "row ", .right = "SELECT k % 32 AS k FROM thirds ", .types = {Semi}, .disk = true, .limit = 4 << 20, .workers = {4}, .scan = Scan::Some},
      // The keys on the right side are sorted and far apart. The join looks them up from the place of the last one on.
      {.name = "sorted keys", .left = all + "steps ", .right = Series("i * 1000 AS k, i AS v", 2500), .types = {Inner}, .columns = {"u", "v"}},
      {.name = "sorted keys, all of them twice", .left = all + "steps ", .right = Series("i // 2 * 1000 AS k, i AS v", 5000), .types = {Inner}, .columns = {"u", "v"}},
      // A bitmap counts its keys to see that none repeats. A NULL is none, though a column stores a number for it.
      {.name = "one NULL among many keys", .left = all + "row ", .right = "SELECT CASE WHEN k <> 0 THEN k END AS k FROM thirds ", .types = {Inner, Semi, Right}, .workers = {1, 8}},
      {.name = "a condition beside the keys", .left = all + "row ", .right = all + "thirds ", .types = {Inner, Semi, Anti, Right}, .columns = {"u", "g"}, .workers = {1, 8},
       .condition = Col("g").Less(Col("v").Subtract(Lit(int64_t{1000})))},
      {.name = "one key among NULLs", .left = all + "mostly_null ", .right = Series("i * 3 AS k, i AS v", 100), .types = {Inner, Semi, Right}},
      {.name = "a key outside the range of its neighbors", .left = all + "outside ", .right = "SELECT CASE k % 4 WHEN 0 THEN 0 WHEN 1 THEN -3000 WHEN 2 THEN 511 END AS k FROM thirds ", .types = {Semi, Right}, .disk = true, .limit = 12 << 20, .workers = {4}},
      {.name = "few rows and a join on disk", .left = all + "few ", .right = "SELECT u AS k FROM row WHERE u < 300000", .types = {Inner, Semi}, .disk = true, .limit = 3 << 20, .workers = {2}, .files = false},
      {.name = "the range of the keys, with little memory", .left = all + "least ", .right = all + "evens ", .types = {Inner}, .limit = 384 << 10, .workers = {4}, .scan = Scan::Exact, .directory = false},
      {.name = "numbers far apart", .left = all + "apart ", .right = "SELECT CASE WHEN i = 0 THEN 7 WHEN i = 1 THEN 393223 ELSE 10000 + i END AS k FROM generate_series(0, 4096) AS g(i)", .types = {Semi, Right}, .workers = {2}},
      {.name = "the greatest numbers", .left = all + "greatest ", .right = "SELECT CASE WHEN i < 300000 THEN 9223372036844775807 + i * 30 WHEN i = 300000 THEN 9223372036844775807 END AS k FROM generate_series(0, 300001) AS g(i)", .types = {Inner, Semi, Anti, Right}, .limit = 256 << 20, .workers = {1}},
      // Only one of the four row groups can have a partner.
      {.name = "row groups without a partner", .left = all + "group ", .right = "SELECT * FROM (VALUES (600, 1), (" + null + ", 2), (2000, 3), (610, 4), (600, 5)) AS t(k, v)", .types = {Inner, Semi, RightSemi, RightAnti, Right}, .columns = {"u", "v"}, .workers = {4}, .skipped = 3},
      {.name = "no right rows", .left = all + "group ", .right = "SELECT k FROM evens WHERE k < -2", .types = {Inner, Semi, Right}, .columns = {"g", "u"}, .workers = {4}, .scan = Scan::Nothing, .groups = true},
      {.name = "NULLs on the right side", .left = all + "group ", .right = "SELECT " + null + " AS k FROM generate_series(1, 3) AS g(i)", .types = {Inner, Semi, Right}, .columns = {"g", "u"}, .workers = {4}, .scan = Scan::Nothing, .groups = true},
      {.name = "decimals of 4 bytes and of 16", .left = nine, .right = "SELECT * FROM decimals UNION ALL SELECT * FROM other_decimals ", .types = {Left, Inner, Right}, .columns = {"u", "v"}, .workers = {4}},
      {.name = "decimals of 8 bytes and of 16", .left = nine, .right = "SELECT * FROM long_decimals UNION ALL SELECT * FROM other_long_decimals ", .types = {Left, Inner, Right}, .columns = {"u", "v"}, .workers = {4}},
  };
  // One key can repeat another one, or lie outside the first and the last one of its batch.
  for (const std::string type : {"INTEGER", "BIGINT"})
    for (const std::string key : {"7", "10", "-1", "2048", "NULL"})
      cases.push_back({.name = key + " between other keys, " + type, .left = all + (type == "BIGINT" ? "few " : "few_int "),
                       .right = "SELECT CAST(CASE WHEN i = 50 THEN " + key + " WHEN i > 50 THEN i * 2 - 2 ELSE i * 2 END AS " + type + ") AS k FROM generate_series(0, 100) AS g(i)", .types = {Inner, Semi, Anti, Full, Right}, .workers = {4}});
  return cases;
}

// Where a number stands in an unbroken row of them follows from the number, so a join of such keys needs no index and no copy of them, whether the
// next step wants another column of their table or not. But if it does not and the left side is a scan that tests keys, the scan gets all of them and
// settles the join. Below a LIMIT it does not test them, and neither if the key is computed.
void NumbersInOrder(const Files& files) {
  const Session session(Runtime::Make({1, 1, 64 << 20}), 32 << 20);
  const auto table = [&](const std::string& sql) { return session.FromTable(session.Sql(sql).Collect()); };
  const auto all = table("SELECT i * 7919 % 20000 AS k, i AS u FROM generate_series(0, 19999) AS g(i)");
  const auto in_order = table("SELECT i + 1000 AS k, i % 7 AS v FROM generate_series(0, 4999) AS g(i)");
  const auto shuffled = table("SELECT i * 7 % 5000 + 1000 AS k, i % 7 AS v FROM generate_series(0, 4999) AS g(i)");
  WriteParquet(all, files.Path("all"));
  const auto peak = [](const Query& left, const Query& right, JoinType type, const std::string& column, uint64_t rows) {
    const auto result = left.Join(right, {"k"}, {"k"}, type).Select({Col(column)}).Collect({.profile = true});
    CHECK(result.num_rows() == rows);
    return result.profile()->peak_working_bytes;
  };
  const auto few = table("SELECT i * 79 AS k, i AS u FROM generate_series(0, 99) AS g(i)");
  for (const auto& [type, rows] : {std::pair(Inner, 63), {Left, 100}}) CHECK(peak(few, in_order, type, "u", rows) <= peak(few, in_order, type, "v", rows));
  const auto scan = ScanParquet(session, files.Path("all"));
  CHECK(peak(scan, in_order, Inner, "u", 5000) <= peak(scan, shuffled, Inner, "u", 5000));
  const auto many = table("SELECT i + 1000 AS k, i % 7 AS v FROM generate_series(0, 99999) AS g(i)");
  const auto mixed = table("SELECT i * 7 % 100000 + 1000 AS k, i % 7 AS v FROM generate_series(0, 99999) AS g(i)");
  for (const auto& left : {scan.Limit(100), scan.Select({Col("k").Add(Lit(int64_t{0})).Alias("k"), Col("u")})}) {
    const auto found = left.Join(many, {"k"}, {"k"}, Inner).Collect().num_rows();
    CHECK(peak(left, many, Inner, "u", found) < peak(left, mixed, Inner, "u", found) / 2);
  }
  // The third of three batches shows that the row is broken: one number is there twice, in place of the one before it or beside it, or one is
  // missing or NULL. Then the join needs the keys of the first two after all.
  struct Broken { std::string key; uint64_t inner, left, right; };
  for (const auto& [key, inner_rows, left_rows, right_rows] : std::vector<Broken>{
           {"i", 3000, 3000, 3000}, {"CASE i WHEN 2500 THEN 2501 ELSE i END", 3000, 3001, 3000}, {"i - i // 2500", 3000, 3001, 3000}, {"i + i // 2500", 2999, 3000, 3000}, {"CASE WHEN i <> 2500 THEN i END", 2999, 3000, 3000}}) {
    std::vector<Batch> batches;
    for (const int64_t first : {0, 1000, 2000}) {
      const auto part = session.Sql(Series(key + " AS k", first + 1000, first)).Collect();
      batches.insert(batches.end(), part.batches().begin(), part.batches().end());
    }
    CHECK(batches.size() == 3);
    for (const size_t workers : {1, 4}) {
      const Session other(Runtime::Make({workers, 1, 64 << 20}), 32 << 20);
      const auto left = other.Sql(Series("i AS k, i AS u", 3000)), right = other.FromTable(Table::FromBatches(batches[0].schema(), batches));
      for (const auto type : {Inner, Left, Right, Full}) {
        // A row of the right side without a partner has no u.
        const auto join = left.Join(right, {"k"}, {"k"}, type).Select({Col("u")});
        const auto rows = join.Collect().num_rows(), with_left = join.Filter(Col("u").IsNotNull()).Collect().num_rows();
        const auto expected = type == Inner ? inner_rows : type == Left ? left_rows : type == Right ? right_rows : left_rows + right_rows - inner_rows;
        if (rows != expected || with_left != (type == Inner || type == Right ? inner_rows : left_rows))
          throw std::runtime_error(key + ": " + std::to_string(rows) + " rows, " + std::to_string(with_left) + " with a left one");
      }
    }
  }
}
}  // namespace

int main() {
  try {
    const Files files;
    RunTest("numbers in order", [&] { NumbersInOrder(files); });
    for (const auto& test : Cases())
      RunTest(test.name.c_str(), [&] { Check(files, test); });
  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
  }
}
