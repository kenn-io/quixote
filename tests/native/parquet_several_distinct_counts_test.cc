// SPDX-License-Identifier: MIT
// A grouping that counts the different values of several arguments: with many groups it becomes a grouping for each argument, and a
// join by the keys. The answer has to be that of a single one, which a query gives that does not look at its rows first.
#include <algorithm>
#include <cstdio>
#include <filesystem>
#include <fstream>
#include <optional>
#include <random>
#include <stdexcept>
#include <string>
#include <vector>

#include "array_fixture.h"
#include "check.h"
#include "chosen_order.h"
#include "group_look.h"
#include "query.h"
#include "parquet_answers.h"
#include "parquet_files.h"
#include "parquet_pages.h"
#include "quixote/parquet.h"
#include "quixote/profile.h"
#include "run_test.h"
#include "runtime_factory.h"
#include "show_row.h"
#include "test_platform.h"
#include "utf8.h"

using namespace quixote;
using namespace quixote::detail;
using namespace quixote::test;

namespace {
struct Folder {
  ~Folder() { std::error_code ignored; std::filesystem::remove_all(path, ignored); }
  std::string File(const std::string& name) const { return (path / (name + ".parquet")).string(); }
  const std::filesystem::path path = MakeTestDirectory("quixote-several-counts"), disk = path / "disk";
};
struct Looks {
  explicit Looks(bool on) { RowsForGroupLook() = on ? 1 : UINT64_MAX; }
  ~Looks() { RowsForGroupLook() = before; }
  const uint64_t before = RowsForGroupLook();
};

// 6,000 rows. `k` has three rows each, `n` is that with NULL, `few` has 6. Some keys have only NULL in `v`. `c` is long. `zero` has NULL
// and 0, and `empty` has NULL and an empty text.
const std::string kRows =
    "SELECT r, r * 7919 % 2000 AS k, CASE WHEN r * 7919 % 2000 % 9 > 0 THEN r * 7919 % 2000 END AS n, 'key ' || (r * 7919 % 2000) AS t, CASE WHEN r * 7919 % 2000 % 5 > 0 THEN 'key ' || (r * 7919 % 2000) END AS nt, "
    "r % 6 AS few, r * r % 17 AS x, r % 4 AS y, 'text ' || (r % 23) AS z, CASE WHEN r * 7919 % 2000 % 7 > 0 THEN r % 5 END AS v, r % 3 = 0 AS b, r::DOUBLE / 4 AS d, r * 1000000007 AS w, "
    "(r % 90)::DECIMAL(9, 2) AS price, rpad((r * 7919 % 2000)::VARCHAR, 40, 'c') AS c, CASE WHEN r * 7919 % 2000 % 5 > 0 THEN 'key ' || (r * 7919 % 2000) END::BLOB AS blob, "
    "CASE WHEN r * 7919 % 2000 % 9 <> 1 THEN r * 7919 % 2000 END AS zero, CASE WHEN r * 7919 % 2000 % 9 <> 1 THEN ltrim((r * 7919 % 2000)::VARCHAR, '0') END AS empty, DATE '2020-01-01' + (r * 7919 % 2000)::INTEGER AS day FROM (SELECT range AS r FROM range(6000)) AS q";

class Tables {
 public:
  Tables(const Folder& folder, bool disk, uint64_t limit = 256 << 20, size_t threads = 4)
      : session_(MakeTestRuntime({threads, 2, uint64_t{1} << 30, disk ? folder.disk : std::filesystem::path()}), limit) {
    const auto path = folder.File("rows");
    if (!std::filesystem::exists(path)) WriteParquet(session_.Sql(kRows), path, {.row_group_rows = 500, .page_rows = 250});
    RegisterParquet(session_, "file", path);
    session_.RegisterTable("memory", session_.Sql(kRows).Collect());
  }
  Session& session() { return session_; }
  Table Run(const std::string& sql, bool looks) {
    const Looks on(looks);
    return session_.Sql(sql).Collect({.profile = true});
  }
  static int64_t Steps(const Table& table, std::string_view name) { return std::ranges::count(table.profile()->operators, name, &OperatorProfile::name); }

  // How many joins the query takes, for a file and for a table in memory. The answer is the same as in one step, as a query over the
  // table takes it that does not look. The statistics of the file can promise many groups by themselves.
  int64_t Joins(const std::string& sql) {
    const auto one = Run(With(sql, "memory"), false);
    CHECK(one.num_rows() && (!Steps(one, "HashJoin") || sql.find("JOIN") != std::string::npos));
    RowSums expected;
    for (const auto& batch : one.batches()) expected.Add(batch);
    std::optional<int64_t> joins;
    for (const std::string table : {"file", "memory"}) {
      const auto text = With(sql, table);
      const auto looked = Run(text, true);
      RowSums rows;
      for (const auto& batch : looked.batches()) rows.Add(batch);
      if (!rows.SameRows(expected) || one.schema().fields != looked.schema().fields) throw std::runtime_error("another answer: " + text);
      const auto found = Steps(looked, "HashJoin") - Steps(one, "HashJoin");
      if (joins && *joins != found) throw std::runtime_error(std::to_string(found) + " joins and not " + std::to_string(*joins) + ": " + text);
      joins = found;
    }
    return *joins;
  }

 private:
  Session session_;
};

void EachArgumentHasAGrouping(const Folder& folder) {
  for (const bool disk : {true, false}) {
    Tables tables(folder, disk, 900 << 20);
    const auto joins = [&](const std::string& keys, const std::string& values, const std::string& rest = "") {
      return tables.Joins("SELECT " + keys + ", " + values + " FROM {} " + rest + " GROUP BY ALL");
    };
    const std::string two = "count(DISTINCT x) AS xs, count(DISTINCT y) AS ys";
    // Keys of all kinds, also with NULL, and several.
    for (const std::string keys : {"k", "n", "t", "nt", "day", "n, nt", "k, b", "k + 1", "price, k", "blob", "zero", "empty", "empty, zero", "CASE WHEN few > 0 THEN price + k END"})
      if (joins(keys, two) != 1) throw std::runtime_error("no join by " + keys);
    // Lists and structs are grouped by their bytes. Nobody knows how many these are, so without a directory there is one step.
    for (const std::string keys : {"[k, v] AS l", "CASE WHEN n IS NOT NULL THEN [n / 2.0, 0.0] END AS l", "struct_pack(a := nt, b := n) AS s"}) CHECK(joins(keys, two) == disk);
    CHECK(joins("k", "count(DISTINCT x) AS xs, count(DISTINCT y) AS ys, count(DISTINCT z) AS zs") == 2);
    // Without a directory, half of the limit has to be enough for the tables of all groupings together.
    if (!disk) {
      const std::string sql = "SELECT k, " + two + ", count(DISTINCT z) AS zs FROM {} GROUP BY k";
      CHECK(Tables(folder, disk, 600 << 20).Joins(sql) == 0 && Tables(folder, disk, 900 << 20).Joins(sql) == 2);
    }
    // Everything else is computed once, and the columns stay in their order.
    CHECK(joins("n", "sum(w) AS sw, count(DISTINCT y) AS ys, count(*) AS n, count(DISTINCT z) AS zs, avg(w) AS aw, max(z) AS mz, min(r) AS lr, sum(price) AS sp") == 1);
    // A group has a row in each part, also if there is nothing to count in it.
    CHECK(joins("k", "count(DISTINCT v) AS vs, count(DISTINCT x) AS xs, count(v) AS cv") == 1);
    CHECK(joins("k", "count(DISTINCT x) FILTER (WHERE y = 1) AS some, count(DISTINCT x) AS xs, count(DISTINCT y) FILTER (WHERE r < 0) AS none") == 2);
    CHECK(joins("n", two, "WHERE b AND r < 5000") == 1);
    // The same argument twice counts as one, and a key as none.
    CHECK(joins("k", "count(DISTINCT x) AS xs, count(DISTINCT x) AS again, count(*) AS n") == 0);
    CHECK(joins("k", "count(DISTINCT x) AS xs, count(DISTINCT y) AS ys, count(DISTINCT x) + count(DISTINCT y) AS both") == 1);
    CHECK(joins("n", "count(DISTINCT n) AS ns, count(DISTINCT x) AS xs, count(*) AS c") == 0);
    CHECK(joins("n, t", "count(DISTINCT n) AS ns, count(DISTINCT y) AS ys, count(DISTINCT t) AS ts, count(DISTINCT x) AS xs") == 1);
    // What stands above or beside it does not change.
    CHECK(tables.Joins("SELECT k, xs + ys AS s FROM (SELECT k, " + two + " FROM {} GROUP BY k) AS q WHERE xs > 1") == 1);
    CHECK(tables.Joins("SELECT k, " + two + " FROM {} GROUP BY k HAVING count(DISTINCT x) > 1 AND count(*) > 2") == 1);
    CHECK(tables.Joins("SELECT k, " + two + " FROM {} GROUP BY k ORDER BY xs DESC, k LIMIT 7") == 1);
    CHECK(tables.Joins("SELECT sum(xs) AS a, sum(ys) AS b, count(*) AS n FROM (SELECT n, " + two + " FROM {} GROUP BY n) AS q") == 1);
    CHECK(tables.Joins("SELECT a.k, a.xs, b.few FROM (SELECT k, " + two + " FROM {} GROUP BY k) AS a JOIN {} AS b ON a.k = b.r AND a.ys = b.y") == 1);
    CHECK(tables.Joins("SELECT k, " + two + " FROM {} GROUP BY k UNION ALL SELECT few, " + two + " FROM {} GROUP BY few") == 1);
    CHECK(tables.Joins("WITH g AS (SELECT k, " + two + " FROM {} GROUP BY k) SELECT a.k, b.ys FROM g AS a JOIN g AS b ON a.xs = b.k") == 1);
  }
}

// These stay in one step: a join would be slower, could give something else, or would have to read something again that changes.
void OthersStayInOneStep(const Folder& folder) {
  Tables tables(folder, true);
  const std::string two = "count(DISTINCT x) AS xs, count(DISTINCT y) AS ys";
  for (const std::string sql : {"SELECT few, " + two + " FROM {} GROUP BY few", "SELECT d, " + two + " FROM {} GROUP BY d",
                                "SELECT k, " + two + ", count(DISTINCT z) AS zs, count(DISTINCT v) AS vs FROM {} GROUP BY k", "SELECT k, " + two + ", sum(d) AS s FROM {} GROUP BY k", "SELECT " + two + " FROM {}",
                                "SELECT k, " + two + " FROM (SELECT k, x, y FROM {} GROUP BY k, x, y) AS q GROUP BY k", "SELECT u, " + two + " FROM {}, unnest([k, r]) AS e(u) GROUP BY u",
                                "SELECT k, " + two + " FROM (SELECT k, x, y, row_number() OVER (ORDER BY r) AS i FROM {}) AS q WHERE i > 9 GROUP BY k"})
    if (tables.Joins(sql) != 0) throw std::runtime_error("joins: " + sql);
  // A LIMIT needs only a few groups. Nobody may read all rows for them, also if the statistics of the file promise many.
  for (const bool looks : {true, false}) {
    const auto limited = tables.Run("SELECT k, " + two + " FROM file GROUP BY k LIMIT 3", looks);
    CHECK(limited.num_rows() == 3 && !Tables::Steps(limited, "HashJoin"));
    const auto profile = *limited.profile();
    for (const auto& step : profile.operators) if (step.name == "GroupBy") CHECK(step.rows_out < 500);
  }
  // The keys and the columns of a filter are read again. In a file, these have 40 bytes for each row.
  CHECK(!Tables::Steps(tables.Run("SELECT c, " + two + " FROM file GROUP BY c", true), "HashJoin") && Tables::Steps(tables.Run("SELECT c, " + two + " FROM memory GROUP BY c", true), "HashJoin") == 1);
  CHECK(!Tables::Steps(tables.Run("SELECT k, " + two + " FROM file WHERE c <> 'x' GROUP BY k", true), "HashJoin") && Tables::Steps(tables.Run("SELECT k, " + two + " FROM file WHERE few <> 7 GROUP BY k", true), "HashJoin") == 1);
  // A source can be read only once.
  const Looks looks(true);
  CHECK(!Tables::Steps(tables.session().Sql("SELECT k, " + two + " FROM file GROUP BY k").Collect({.profile = true}), "Source"));
}

// A row each for the numbers 0 to 1,999, three times. The key is the number as a value of this type, or its last two digits if the type is
// narrow, and NULL for some if it may be.
Table KeysOf(const Type& type, bool nulls) {
  constexpr int64_t kRows = 6000, kNumbers = 2000;
  const auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), uint64_t{64} << 20);
  const int64_t most = type == Type::Boolean ? 2 : type.integer_bits() == 8 ? 100 : kNumbers, day = type.id() == TypeId::kDate64 ? 86'400'000 : 1;
  std::vector<Cell> keys, seconds, xs, ys;
  for (int64_t r = 0; r < kRows; ++r) {
    const auto n = r * 7919 % kNumbers;
    keys.push_back(nulls && n % 9 == 1 ? Cell() : Cell(n % most * day)), seconds.push_back(n / 10), xs.push_back(r * r % 17), ys.push_back(r % 4);
  }
  const auto others = FixtureBatch(Schema{{{"second", Type::Int64}, {"x", Type::Int64}, {"y", Type::Int64}}}, {seconds, xs, ys});
  std::vector<Column> columns;
  if (type.has_byte_offsets()) {
    std::string kept;
    columns.push_back(MakeStrings(budget, kRows, type.offset_width(), [&](size_t i) { return keys[i] ? StringValue(kept = *keys[i] ? std::to_string(static_cast<int64_t>(*keys[i])) : "") : StringValue(); }));
  } else columns.push_back(Columns(FixtureBatch(Schema{{{"key", type == Type::Float32 ? Type::Int32 : type}}}, {keys}))[0]);  // The bits of a number.
  for (const auto& column : Columns(others)) columns.push_back(column);
  const Schema schema{{{"key", type, nulls}, {"second", Type::Int64}, {"x", Type::Int64}, {"y", Type::Int64}}};
  return Table::FromBatches(schema, {MakeBatch(budget, schema, kRows, columns)});
}

// The join has a value that stands for a NULL key: 0, an empty text, false or the first day of 1970. A group with that value stays apart.
// These are all types that are not nested. Those that have no such value are not joined.
void EachTypeOfKey(const Folder& folder) {
  std::vector<Type> types{Type::Boolean, Type::Int8, Type::Int16, Type::Int32, Type::Int64, Type::UInt8, Type::UInt16, Type::UInt32, Type::UInt64, Type::Utf8, Type::LargeUtf8(), Type::Binary(), Type::LargeBinary(),
                          Type::Date32, Type::Date64(), Type::Float32, Type::Float64, Type::Decimal128(4, 0), Type::Decimal128(9, 2), Type::Decimal128(18, 3), Type::Decimal128(38, 10)};
  for (const auto unit : {TimeUnit::Second, TimeUnit::Milli, TimeUnit::Micro, TimeUnit::Nano}) {
    for (const std::string zone : {"", "UTC", "Europe/Berlin"}) types.push_back(Type::Timestamp(unit, zone));
    types.push_back(Type::Time(unit)), types.push_back(Type::Duration(unit));
  }
  for (int id = 0; id <= static_cast<int>(TypeId::kDuration); ++id) {
    const auto type = static_cast<TypeId>(id);
    const bool nested = type == TypeId::kStruct || type == TypeId::kList || type == TypeId::kLargeList || type == TypeId::kMap;
    CHECK(nested || std::ranges::count(types, type, &Type::id));
  }
  Session session(MakeTestRuntime({4, 2, uint64_t{1} << 30, folder.disk}), 256 << 20);
  for (const auto& type : types)
    for (const bool nulls : {false, true})
      for (const bool dictionary : {false, true}) {
        if (dictionary && type != Type::Utf8) continue;
        const auto rows = KeysOf(type, nulls);
        session.RegisterTable("t", rows);
        if (dictionary) {
          PageColumn texts = Texts("key", {}, Coding::Dictionary, nulls);
          std::vector<int64_t> numbers[3];
          for (uint64_t r = 0; r < rows.num_rows(); ++r) {
            const auto text = StringAt(Columns(rows.batches()[0])[0], r);
            texts.values.push_back(text ? std::optional(std::string(*text)) : std::nullopt);
          }
          for (size_t c = 0; c < 3; ++c) for (const auto& value : Values(rows, c + 1)) numbers[c].push_back(static_cast<int64_t>(*value));
          auto second = Integers("second", numbers[0]);
          second.coding = Coding::Dictionary;  // The keys may have at most 16 bytes for each row in a file.
          session.RegisterQuery("t", ScanParquet(session, std::vector{InMemory(MakeFile({texts, second, Integers("x", numbers[1]), Integers("y", numbers[2])}, {.group_rows = 1000, .page_rows = 500}))}));
        }
        std::optional<RowSums> answers[2];
        int64_t joins = 0;
        const auto where = type.ToString() + (nulls ? " with NULL" : "") + (dictionary ? ", dictionary" : "");
        for (const bool looks : {false, true}) {
          const Looks on(looks);
          try {
            const auto table = session.Sql("SELECT key, second, count(DISTINCT x) AS xs, count(DISTINCT y) AS ys, count(*) AS n FROM t GROUP BY key, second").Collect({.profile = true});
            RowSums sums;
            for (const auto& batch : table.batches()) sums.Add(batch);
            answers[looks] = sums, joins = Tables::Steps(table, "HashJoin");
          } catch (const EngineError& error) { throw std::runtime_error(where + ": " + error.what()); }
        }
        const bool stays = type.is_floating() || type.is_time() || type.is_duration() || type.id() == TypeId::kDate64;
        if (joins == stays || !answers[1]->SameRows(*answers[0])) throw std::runtime_error(std::to_string(joins) + " joins or other rows by " + where);
      }
}

// Each call of this function gives other values, although a host promises that it does not.
struct Changing final : FunctionEvaluator {
  Batch Evaluate(const Batch& arguments) override {
    std::vector<Cell> values(arguments.num_rows());
    for (auto& value : values) value = next++ * 7919 % 2000;
    return FixtureBatch(Schema{{{"x", Type::Int64}}}, {std::move(values)});
  }
  void RequestCancel() noexcept override {}
  static inline std::atomic<int64_t> next{0};
};

// What the application computes or reads itself comes once. It could be other rows the second time, and a file may be far away.
void TheApplicationIsAskedOnce(const Folder& folder) {
  Tables tables(folder, true);
  auto& session = tables.session();
  session.RegisterFunction("acme_changing", {{Type::Int64}, Type::Int64, [](const CallRequest&) { return std::make_shared<Changing>(); }});
  Bytes bytes(std::filesystem::file_size(folder.File("rows")));
  std::ifstream(folder.File("rows"), std::ios::binary).read(reinterpret_cast<char*>(bytes.data()), static_cast<std::streamsize>(bytes.size()));
  session.RegisterQuery("remote", ScanParquet(session, std::vector<ParquetFile>{{.file = std::make_shared<Remote>(std::make_shared<const Bytes>(std::move(bytes)))}}));
  const std::string two = "count(DISTINCT x) AS xs, count(DISTINCT y) AS ys, count(*) AS n FROM ";
  for (const std::string sql : {"SELECT acme_changing(k) AS c, " + two + "file GROUP BY 1", "SELECT c, " + two + "(SELECT acme_changing(k) AS c, x, y FROM memory) AS q GROUP BY c",
                                "SELECT k, " + two + "(SELECT k, acme_changing(x) AS x, y FROM memory) AS q GROUP BY k",
                                "SELECT k, " + two + "(SELECT k, x, y, acme_changing(x) AS c FROM file) AS q WHERE c < 1000 GROUP BY k", "SELECT k, " + two + "remote GROUP BY k"}) {
    const auto before = Changing::next.load();
    const auto table = tables.Run(sql, true);
    const auto called = Changing::next - before;
    if (Tables::Steps(table, "HashJoin") || Tables::Steps(table, "GroupBy") != 1 || (called && called != 6000)) throw std::runtime_error(std::to_string(called) + " calls: " + sql);
  }
}

// From more than enough down to where nothing works: the choice must not make a query fail that works in one step.
void NoQueryFailsBecauseOfTheJoin(const Folder& folder) {
  const std::string sql = "SELECT nt, count(DISTINCT x) AS xs, count(DISTINCT z) AS zs, sum(w) AS s, max(z) AS m FROM file GROUP BY nt";
  for (const bool disk : {true, false}) {
    size_t joined = 0, failed = 0;
    for (const uint64_t kib : {1 << 20, 100 << 10, 9 << 10, 3 << 10, 1 << 10, 512, 128}) {
      std::optional<RowSums> answers[2];
      for (const bool looks : {false, true}) {
        const Looks on(looks);
        const auto [runtime, order] = ChosenOrder::Make({4, 1, uint64_t{2} << 30, disk ? folder.disk : std::filesystem::path()});
        order->Seed(kib);
        {
          Session session(runtime, kib << 10);
          RegisterParquet(session, "file", folder.File("rows"));
          auto stream = session.Sql(sql).Stream({.profile = true});
          RowSums rows;
          try {
            for (;;) {
              order->RunAll();
              CHECK(stream.WaitFor(std::chrono::milliseconds(0)));
              const auto batch = stream.Next();
              if (!batch) break;
              rows.Add(*batch);
            }
            answers[looks] = rows;
            joined += looks && std::ranges::count(stream.profile()->operators, "HashJoin", &OperatorProfile::name);
          } catch (const EngineError& error) { CHECK(error.code() == ErrorCode::ResourceLimit); }
          order->RunAll();
        }
        CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0 && runtime->stats().spilled_bytes == 0);
      }
      failed += !answers[0];
      if (answers[0] && !answers[1]) throw std::runtime_error(std::to_string(kib) + " KiB: fails only because of the join");
      if (answers[0]) CHECK(answers[0]->SameRows(*answers[1]));
    }
    CHECK(failed && joined);
  }
}

// The file is read once for each argument, and somebody can replace it in between. All parts see the rows of the old one, or the query
// fails like any other whose file has changed.
[[maybe_unused]] void AFileIsReplacedBetweenItsReads(const Folder& folder) {
  const Looks looks(true);
  Session maker(MakeTestRuntime({2, 1, uint64_t{1} << 30}), 512 << 20);
  const auto path = folder.File("replaced"), other = folder.File("other");
  const std::string sql = "SELECT k, count(DISTINCT x) AS xs, count(DISTINCT y) AS ys, count(*) AS n FROM file GROUP BY k";
  size_t kept = 0, failed = 0;
  std::optional<RowSums> expected;
  bool ended = false;
  for (size_t steps = 0; !ended; steps += 1 + steps / 4) {
    for (const auto& old : {path, other}) std::filesystem::remove(old);
    WriteParquet(maker.Sql(kRows), path, {.row_group_rows = 500, .page_rows = 250});
    WriteParquet(maker.Sql("SELECT r, k, few AS x, r AS y FROM (" + kRows + ") AS q"), other, {.row_group_rows = 500, .page_rows = 250});
    const auto [runtime, order] = ChosenOrder::Make({3, 1, uint64_t{1} << 30});
    order->Seed(steps);
    {
      Session session(runtime, 900 << 20);
      RegisterParquet(session, "file", path);
      auto query = QueryAccess::StartCollect(session.Sql(sql), {.profile = true});
      ended = order->RunSteps(steps) < steps;
      std::filesystem::rename(other, path);
      order->RunAll();
      try {
        const auto table = query.Finish();
        RowSums rows;
        for (const auto& batch : table.batches()) rows.Add(batch);
        CHECK(Tables::Steps(table, "HashJoin") == 1 && table.num_rows() == 2000);
        if (!expected) {  // From the file before anybody replaces it.
          WriteParquet(maker.Sql(kRows), other, {});
          RegisterParquet(maker, "file", other);
          const Looks none(false);
          expected.emplace();
          const auto before = maker.Sql(sql).Collect();
          for (const auto& batch : before.batches()) expected->Add(batch);
        }
        CHECK(rows.SameRows(*expected));
        ++kept;
      } catch (const EngineError& error) {
        CHECK(std::string(error.what()).find("changed") != std::string::npos);
        ++failed;
      }
      order->RunAll();
    }
  }
  CHECK(kept && failed);
}

void RandomQueries(const Folder& folder) {
  std::mt19937 random(5);
  const auto pick = [&](const std::vector<std::string>& all) { return all[random() % all.size()]; };
  Tables disk(folder, true, 6 << 20), memory(folder, false, 900 << 20);
  int64_t joined = 0;
  constexpr int kQueries = 16;
  for (int i = 0; i < kQueries; ++i) {
    std::string keys, values;
    for (size_t k = 0, n = 1 + random() % 2; k < n; ++k) keys += pick({"k", "n", "t", "nt", "b", "day", "DATE '1970-01-01' + zero::INTEGER", "k // 2", "lower(nt)", "n + 1"}) + " AS k" + std::to_string(k) + ", ";
    for (size_t v = 0, n = 2 + random() % 4; v < n; ++v)
      values += (v ? ", " : "") + pick({"count(DISTINCT x)", "count(DISTINCT y)", "count(DISTINCT z)", "count(DISTINCT v)", "count(DISTINCT x) FILTER (WHERE b)", "count(DISTINCT k)", "count(*)", "sum(w)", "avg(price)", "min(z)", "count(v)"}) + " AS v" + std::to_string(v);
    joined += (i % 2 ? disk : memory).Joins("SELECT " + keys + values + " FROM {}" + pick({"", "", " WHERE b", " WHERE x > 3"}) + " GROUP BY ALL") > 0;
  }
  if (joined < kQueries / 4) throw std::runtime_error("only " + std::to_string(joined) + " queries joined");
}
}  // namespace

int main() try {
  const Folder folder;
  RUN(EachArgumentHasAGrouping(folder));
  RUN(EachTypeOfKey(folder));
  RUN(OthersStayInOneStep(folder));
  RUN(TheApplicationIsAskedOnce(folder));
  RUN(NoQueryFailsBecauseOfTheJoin(folder));
#ifndef _WIN32  // There nobody can replace a file that is open.
  RUN(AFileIsReplacedBetweenItsReads(folder));
#endif
  RUN(RandomQueries(folder));
} catch (const std::exception& error) {
  std::fprintf(stderr, "%s\n", error.what());
  return 1;
}
