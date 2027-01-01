// SPDX-License-Identifier: MIT
// ORDER BY ... LIMIT over a Parquet file. The scan leaves out what cannot be among the best rows, and a second pass may
// fetch their other columns. The answer has to be that of the same query over a table in memory, which does neither.
#include <algorithm>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <functional>
#include <memory>
#include <optional>
#include <random>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "array_fixture.h"
#include "check.h"
#include "chosen_order.h"
#include "parquet/file.h"
#include "parquet_files.h"
#include "pipeline.h"
#include "query.h"
#include "quixote/error.h"
#include "quixote/parquet.h"
#include "quixote/profile.h"
#include "quixote/sql.h"
#include "run_test.h"
#include "sort.h"
#include "runtime.h"
#include "runtime_factory.h"
#include "show_row.h"
#include "test_platform.h"
#include "vendor/parquet/parquet_types.h"
#include "vendor/thrift/protocol/TCompactProtocol.h"
#include "vendor/thrift/transport/TBufferTransports.h"

using namespace quixote;
using namespace quixote::test;
namespace format = quixote::detail::parquet_format;

namespace {
struct Folder {
  const std::filesystem::path path = MakeTestDirectory("quixote-parquet-topk");
  ~Folder() {
    std::error_code ignored;
    std::filesystem::remove_all(path, ignored);
  }
  std::string operator/(const char* name) const { return (path / name).string(); }
};

void EditFooter(const std::string& path, const std::function<void(format::FileMetaData&)>& change) {
  using Transport = quixote_thrift::thrift::transport::TMemoryBuffer;
  using Protocol = quixote_thrift::thrift::protocol::TCompactProtocolT<Transport>;
  auto file = *Load(path);
  uint32_t size = 0;
  std::memcpy(&size, file.data() + file.size() - 8, 4);
  const auto pages = file.size() - 8 - size;
  Protocol in(std::make_shared<Transport>(reinterpret_cast<uint8_t*>(file.data()) + pages, size, Transport::OBSERVE));
  format::FileMetaData footer;
  footer.read(&in);
  change(footer);
  const auto encoded = std::make_shared<Transport>();
  Protocol out(encoded);
  footer.write(&out);
  uint8_t* data = nullptr;
  encoded->getBuffer(&data, &size);
  file.resize(pages + size + 8);
  std::memcpy(file.data() + pages, data, size);
  std::memcpy(file.data() + pages + size, &size, 4);
  std::memcpy(file.data() + pages + size + 4, "PAR1", 4);
  std::ofstream(path, std::ios::binary).write(reinterpret_cast<const char*>(file.data()), static_cast<std::streamsize>(file.size()));
}

void DropPageIndex(const std::string& path) {
  EditFooter(path, [](format::FileMetaData& footer) {
    for (auto& group : footer.row_groups)
      for (auto& chunk : group.columns) chunk.__isset.offset_index_offset = chunk.__isset.column_index_offset = false;
  });
}

const OperatorProfile* Find(const QueryProfile& profile, std::string_view name) {
  const auto op = std::ranges::find(profile.operators, name, &OperatorProfile::name);
  return op == profile.operators.end() ? nullptr : &*op;
}
// The profile of a result is a copy, which has to live as long as the operator.
const OperatorProfile* Find(QueryProfile&&, std::string_view) = delete;

constexpr int kGroups = 20, kGroupRows = 32;

// Texts in row groups, one of them all null. The best ones in either direction lie one to a group, up to the 16th. Signed
// bytes sort the texts differently. In most groups the least one is then greater than the greatest, so that anybody sees
// that something is wrong. Not in groups 16 and 17, which have the very best texts: there the bounds just miss them. And
// the last two groups have enough texts between those bounds and the best ones.
std::vector<std::optional<std::string>> TextKeys(const std::string& shared) {
  const char* const letters[] = {"a", "é", "z", "€", "~", "ß"};
  const auto digits = [](int number, size_t width) {
    const auto text = std::to_string(number);
    return std::string(width - text.size(), '0') + text;
  };
  std::vector<std::optional<std::string>> keys(kGroups * kGroupRows);
  for (int i = 0; i < kGroups * kGroupRows; ++i) {
    const int group = i / kGroupRows, row = i % kGroupRows;
    if (group == 5) continue;
    if (group == 16) keys[i] = shared + (row == 9 ? "00" : row % 2 ? "0é" : "1") + digits(row, 2);
    else if (group == 17) keys[i] = shared + (row == 9 ? "😀1é" : row % 2 ? "😀1z" : "😀0") + digits(row, 2);
    else if (group == 18) keys[i] = shared + (row % 2 ? "0A99" : "1") + digits(row, 2);
    else if (group == 19) keys[i] = shared + (row % 2 ? "😀1~-" : "😀0") + digits(row, 2);
    else if (row == 12) keys[i] = shared + "0A" + digits(15 - group, 2);
    else if (row == 13) keys[i] = shared + "😀1~" + digits(group, 2);
    else if (i % 11) keys[i] = shared + letters[group % 6] + digits(i * 77 % kGroupRows + group * 1000, 5) + (i % 3 ? i % 3 == 1 ? "é" : "éé" : "");
  }
  return keys;
}

// What a writer may leave in the footer about a column of texts.
struct TextBounds {
  const char* name;
  std::function<void(format::Statistics&, int group)> change;  // Not called for the group of nulls.
  // Whether the scan has to leave out row groups by these bounds or must not trust them. Otherwise it may do either.
  std::optional<bool> useful;
  bool order_declared = true;  // The footer says how the bounds are ordered.
};

void TextKeysWithBoundsOfAnyWriter(const std::string& shared) {
  const auto keys = TextKeys(shared);
  const Schema schema{{{"id", Type::Int64, false, {}}, {"k", Type::Utf8}}, {}};
  std::vector<Cell> ids;
  for (size_t i = 0; i < keys.size(); ++i) ids.push_back(i);
  auto budget = std::make_shared<detail::QueryBudget>(std::make_shared<detail::MemoryLedger>(), 1 << 20);
  const std::array columns{detail::Columns(FixtureBatch({{schema.fields[0]}, {}}, {ids}))[0],
                           detail::MakeStrings(budget, keys.size(), 4, [&](size_t i) { return keys[i] ? detail::StringValue(*keys[i]) : detail::StringValue(); })};
  const auto table = Table::FromBatches(schema, {detail::MakeBatch(budget, schema, keys.size(), columns)});

  const auto shorten = [](size_t size) {
    return [size](format::Statistics& stats, int) {
      // A shorter minimum is still a bound. The last byte of a shorter maximum goes up.
      if (stats.min_value.size() > size) {
        stats.__set_min_value(stats.min_value.substr(0, size));
        stats.__set_is_min_value_exact(false);
      }
      if (stats.max_value.size() > size) {
        auto cut = stats.max_value.substr(0, size);
        ++cut.back();
        stats.__set_max_value(cut);
        stats.__set_is_max_value_exact(false);
      }
    };
  };
  // Old writers compared bytes as signed numbers.
  const auto signed_bounds = [&](int group) {
    const auto before = [](const std::string& a, const std::string& b) {
      return std::ranges::lexicographical_compare(a, b, {}, [](char c) { return static_cast<signed char>(c); }, [](char c) { return static_cast<signed char>(c); });
    };
    std::vector<std::string> texts;
    for (int i = group * kGroupRows; i < (group + 1) * kGroupRows; ++i) if (keys[i]) texts.push_back(*keys[i]);
    const auto [least, greatest] = std::ranges::minmax_element(texts, before);
    return std::pair{*least, *greatest};
  };
  const auto old_fields = [&](format::Statistics& stats, int group) {
    const auto [least, greatest] = signed_bounds(group);
    const auto nulls = stats.null_count;
    stats = {};
    stats.__set_null_count(nulls);
    stats.__set_min(least);
    stats.__set_max(greatest);
  };
  const std::vector<TextBounds> kinds{
      {"exact", [](auto&, int) {}, true},
      {"1 byte", shorten(1), {}},
      {"64 bytes", shorten(64), {}},
      {"65 bytes", shorten(65), true},
      {"70 bytes", shorten(70), true},
      {"only a minimum", [](auto& stats, int) { stats.__isset.max_value = stats.__isset.is_max_value_exact = stats.__isset.is_min_value_exact = false; }, {}},
      {"only a maximum", [](auto& stats, int) { stats.__isset.min_value = stats.__isset.is_max_value_exact = stats.__isset.is_min_value_exact = false; }, {}},
      {"nobody knows if exact", [](auto& stats, int) { stats.__isset.is_max_value_exact = stats.__isset.is_min_value_exact = false; }, true},
      {"no number of nulls", [](auto& stats, int) { stats.__isset.null_count = false; }, true},
      {"swapped", [](auto& stats, int) { std::swap(stats.min_value, stats.max_value); }, false},
      {"old fields", old_fields, false},
      {"old fields without an order", old_fields, false, false},
      {"signed without an order", [&](auto& stats, int group) {
        const auto [least, greatest] = signed_bounds(group);
        stats.__set_min_value(least);
        stats.__set_max_value(greatest);
      }, false, false},
  };

  Folder folder;
  Session one(MakeTestRuntime({1, 1, 1 << 30})), four(MakeTestRuntime({4, 2, 1 << 30}));
  std::vector<std::string> queries;
  for (const std::string order : {"ASC NULLS LAST", "ASC NULLS FIRST", "DESC NULLS LAST", "DESC NULLS FIRST"}) {
    queries.push_back("SELECT id, k FROM t ORDER BY k " + order + " LIMIT 7");
    queries.push_back("SELECT id FROM t ORDER BY k " + order + ", id DESC LIMIT 5 OFFSET 4");
    queries.push_back("SELECT k, id FROM t WHERE k LIKE '%7%' AND id % 3 = 0 ORDER BY k " + order + " LIMIT 60");
  }
  one.RegisterQuery("t", one.FromTable(table));
  std::vector<std::vector<std::string>> expected;
  for (const auto& sql : queries) expected.push_back(Rows(one.Sql(sql).Collect()));

  for (const auto& kind : kinds) {
    const auto path = folder / "t.parquet";
    WriteParquet(one.FromTable(table), path, {.row_group_rows = kGroupRows, .page_rows = 8, .overwrite = true});
    EditFooter(path, [&](format::FileMetaData& footer) {
      CHECK(footer.row_groups.size() == kGroups);
      for (int group = 0; group < kGroups; ++group)
        if (group != 5) kind.change(footer.row_groups[group].columns[1].meta_data.statistics, group);
      footer.__isset.column_orders = kind.order_declared;
    });
    for (auto* session : {&one, &four}) {
      session->RegisterQuery("t", ScanParquet(*session, path));
      uint64_t skipped = 0;
      for (size_t q = 0; q < queries.size(); ++q) {
        const auto result = session->Sql(queries[q]).Collect({.profile = true});
        if (Rows(result) != expected[q]) throw std::runtime_error(queries[q] + " with bounds: " + kind.name);
        const auto profile = *result.profile();
        skipped += Find(profile, "ParquetScan")->row_groups_pruned;
      }
      // The group of nulls may be left out by their number, once for each query. The bound of the sort holds 64 bytes,
      // so it cannot tell texts apart that differ later.
      if (session == &one && kind.useful) CHECK((skipped > queries.size()) == (*kind.useful && shared.empty()));
    }
  }
}

// The best rows are too much for the memory. So the sort moves them to disk while the scan goes on testing rows against
// its bound. It does so with a third of the memory, and the best rows alone take more, so it does not depend on what the
// contexts have at that moment. With 64 MiB, they find the best rows together before that.
void BestRowsOnDiskSurviveTheBound(size_t contexts, uint64_t memory, int64_t rows, int64_t limit, size_t width) {
  Folder folder;
  std::filesystem::create_directory(folder.path / "spill");
  const auto runtime = MakeTestRuntime({.cpu_threads = contexts, .io_threads = 2, .memory_limit = 1 << 30, .spill_directory = folder.path / "spill"});
  Session session(runtime, 512 << 20);
  // The texts are in the order of the numbers.
  WriteParquet(session.Sql("SELECT k, lpad(CAST(k AS VARCHAR), 5, '0') || repeat('y', " + std::to_string(width) + ") AS s FROM (SELECT range * 1021 % " +
                           std::to_string(rows) + " AS k FROM range(" + std::to_string(rows) + "))"), folder / "t.parquet", {.row_group_rows = 64, .page_rows = 8});
  session.RegisterQuery("t", ScanParquet(session, folder / "t.parquet"));
  for (const std::string key : {"k", "s"}) {
    const auto spilled = runtime->stats().total_spilled_bytes;
    auto stream = session.Sql("SELECT k, s FROM t WHERE s <> '' ORDER BY " + key + " DESC LIMIT " + std::to_string(limit))
        .Stream({.memory_limit = memory, .max_contexts = contexts});
    int64_t next = rows;
    while (const auto batch = stream.Next()) {
      const auto columns = detail::Columns(*batch);
      const auto numbers = Values(Table::FromBatches(batch->schema(), {*batch}));
      for (size_t row = 0; row < numbers.size(); ++row) {
        CHECK(numbers[row] == --next);
        const auto digits = std::to_string(next);
        CHECK(*detail::StringAt(columns[1], row) == std::string(5 - digits.size(), '0') + digits + std::string(width, 'y'));
      }
    }
    CHECK(next == rows - limit);
    CHECK(runtime->stats().total_spilled_bytes > spilled);
  }
  CHECK(runtime->stats().working_live_bytes == 0);
}

// The pages of the scan fill the memory, so the sort writes runs that are too short to find a bound in one of them. Their marks give
// one together, and the scan drops rows. How many depends on how far ahead it is. See ShortRunsFindABound() in sort_memory_test.cc.
void ShortRunsBoundTheScan(size_t contexts, const std::string& key, int64_t limit, uint64_t memory) {
  constexpr int64_t kRows = 300000;
  Folder folder;
  std::filesystem::create_directory(folder.path / "spill");
  const auto runtime = MakeTestRuntime({.cpu_threads = contexts, .io_threads = 2, .memory_limit = 1 << 30, .spill_directory = folder.path / "spill"});
  Session session(runtime, 512 << 20);
  WriteParquet(session.Sql("SELECT k, k // 1000 AS ties, range AS id FROM (SELECT range, range * 7919 % " + std::to_string(kRows) + " AS k FROM range(" + std::to_string(kRows) + "))"),
               folder / "t.parquet", {.row_group_rows = 30000, .page_rows = 30000});
  session.RegisterQuery("t", ScanParquet(session, folder / "t.parquet"));
  const auto sql = "SELECT k, id FROM t ORDER BY " + key + " LIMIT " + std::to_string(limit);
  const auto read = [](ResultStream& stream) {
    std::vector<std::string> rows;
    while (const auto batch = stream.Next())
      for (uint64_t row = 0; row < batch->num_rows(); ++row) rows.push_back(detail::ShowRow(*batch, row));
    return rows;
  };
  auto stream = session.Sql(sql).Stream({.memory_limit = memory, .max_contexts = contexts, .profile = true}), in_memory = session.Sql(sql).Stream({.max_contexts = 1});
  const auto rows = read(stream);
  CHECK(rows == read(in_memory) && int64_t(rows.size()) == limit);
  CHECK(stream.profile()->total_spilled_bytes > 0);
  CHECK(runtime->stats().working_live_bytes == 0);
}

// The texts of the key get shorter from run to run, and the longest ones come first in the order. So the marks of the first runs stay,
// and those of later ones must not count as if all were as short.
void MarksOfLongTextsTakeLittle() {
  constexpr uint64_t kMemory = 2 << 20;
  constexpr int64_t kLimit = 3000;
  Folder folder;
  std::filesystem::create_directory(folder.path / "spill");
  const auto runtime = MakeTestRuntime({.cpu_threads = 1, .io_threads = 2, .memory_limit = 1 << 30, .spill_directory = folder.path / "spill"});
  Session session(runtime, 512 << 20);
  WriteParquet(session.Sql("SELECT repeat('a', 4000 // (1 + range // 500)) || range AS s, range AS id FROM range(20000)"), folder / "t.parquet", {.row_group_rows = 500, .page_rows = 50});
  session.RegisterQuery("t", ScanParquet(session, folder / "t.parquet"));
  detail::MostBytesOfMarks() = 0;
  int64_t rows = 0;
  auto stream = session.Sql("SELECT s, id FROM t ORDER BY s DESC LIMIT " + std::to_string(kLimit)).Stream({.memory_limit = kMemory, .max_contexts = 1});
  while (const auto batch = stream.Next()) rows += batch->num_rows();
  CHECK(rows == kLimit && detail::MostBytesOfMarks() > 0 && detail::MostBytesOfMarks() <= kMemory / 128);
}

// Threads share the rows of a large group in the second pass too. A row where two parts meet must neither be lost nor come
// twice.
void ThreadsShareTheRowsToFetch() {
  constexpr int kRows = 4000, kPartRows = 800;
  // Groups of 4,000 and 2,000 rows in up to five parts. The best rows of `edge` lie around each place where two meet.
  std::string meets;
  for (const int size : {kRows, kRows / 2})
    for (int begin = 0; begin < kRows; begin += size)
      for (int parts = 1; parts <= 5; ++parts)
        for (int part = 0; part < parts; ++part)
          for (int row = -1; row <= 1; ++row) meets += (meets.empty() ? "" : ", ") + std::to_string(begin + size * part / parts + row);
  const std::string data = "SELECT id, k, k % 50 AS ties, CASE WHEN id IN (" + meets + ") THEN -1 ELSE id % 1000 END AS edge,"
      " CASE WHEN id % 11 = 0 THEN NULL ELSE 'row ' || CAST(id AS VARCHAR) || repeat('x', id % 17) END AS text,"
      " CASE WHEN id % 7 = 0 THEN NULL ELSE 'w' || CAST(id % 40 AS VARCHAR) END AS word,"
      " CASE WHEN id % 13 = 0 THEN NULL ELSE id % 3 = 0 END AS flag,"
      " CASE WHEN id % 17 = 0 THEN NULL ELSE CAST(id % 997 AS DECIMAL(12, 2)) / 100 END AS price,"
      " CASE WHEN id % 5 = 0 THEN NULL ELSE id * 0.25e0 END AS x FROM (SELECT range AS id, range * 7919 % 4000 AS k FROM range(4000))";
  std::vector<std::string> queries;
  for (const std::string order : {"k DESC", "ties, text DESC", "edge, id DESC"})
    for (const std::string limit : {"1", "12", "120"}) queries.push_back("SELECT * FROM t ORDER BY " + order + " LIMIT " + limit);
  // The scan has no bound for these, and leaves out no rows in the first pass.
  for (const std::string order : {"k + 1 DESC", "ties + 1, word, id DESC", "edge + 1, id DESC"})
    queries.push_back("SELECT * FROM t ORDER BY " + order + " LIMIT 150");
  queries.push_back("SELECT * FROM t WHERE id > 3900 ORDER BY k LIMIT 20");
  queries.push_back("SELECT * FROM t WHERE word = 'w3' ORDER BY k LIMIT 20 OFFSET 30");

  Folder folder;
  Session session(MakeTestRuntime({5, 2, 1 << 30}));
  const auto table = session.FromTable(session.Sql(data).Collect());
  session.RegisterQuery("t", table);
  std::vector<std::vector<std::string>> expected;
  for (const auto& sql : queries) expected.push_back(Rows(session.Sql(sql).Collect()));
  const auto path = folder / "t.parquet";
  for (const int group : {kRows, kRows / 2}) {
    for (const bool index : {true, false}) {
      WriteParquet(table, path, {.row_group_rows = uint32_t(group), .page_rows = 8, .overwrite = true});
      if (!index) DropPageIndex(path);
      session.RegisterQuery("t", detail::QueryAccess::Make(session, std::make_shared<detail::Input>(detail::parquet_scan::MakeScan(
          detail::parquet_scan::OpenFile(path), detail::RuntimeAccess::Ledger(detail::RuntimeAccess::Bind(session)), std::nullopt, kPartRows))));
      for (size_t q = 0; q < queries.size(); ++q)
        for (const size_t contexts : {2, 5}) {
          const auto result = session.Sql(queries[q]).Collect({.max_contexts = contexts, .profile = true});
          if (Rows(result) != expected[q]) throw std::runtime_error(queries[q]);
          const auto profile = *result.profile();
          const auto* fetch = Find(profile, "Fetch");
          CHECK(fetch);
          const auto parts = std::ranges::count_if(profile.spans, [&](const auto& span) { return span.operator_id == fetch->id && span.name == "ParquetScan.RowRange"; });
          // Few rows can lie in one part, which one thread reads. Many need all five, or two for each of the two groups.
          const bool many = queries[q].ends_with("120") || queries[q].ends_with("150");
          CHECK(!many || contexts == 2 || parts == (group == kRows ? 5 : 4));
        }
    }
  }
}

// Few different values of 16 bytes take almost nothing in the file. In memory, each fetched row brings a page of its own.
// With one page for a whole group, one pass holds whole columns, and that takes more. Either way the query has to end.
void BestRowsNearTheMemoryLimit(uint32_t page_rows, int64_t limit, uint64_t memory) {
  constexpr int64_t kRows = 15'000;
  Folder folder;
  std::filesystem::create_directory(folder.path / "spill");
  Session session(MakeTestRuntime({.cpu_threads = 4, .memory_limit = 1 << 30, .spill_directory = folder.path / "spill"}));
  std::string columns = "k";
  for (int c = 0; c < 40; ++c) columns += ", CAST(id % 5 AS DECIMAL(38, 0)) AS c" + std::to_string(c);
  WriteParquet(session.Sql("SELECT " + columns + " FROM (SELECT range AS id, range * 7919 % 15000 AS k FROM range(15000))"), folder / "t.parquet",
               {.row_group_rows = 5000, .page_rows = page_rows});
  session.RegisterQuery("t", ScanParquet(session, folder / "t.parquet"));
  const auto result = session.Sql("SELECT * FROM t ORDER BY k LIMIT " + std::to_string(limit)).Collect({.memory_limit = memory, .max_contexts = 4});
  std::vector<Cell> best, others(limit);
  std::vector<int64_t> id_of(kRows);
  for (int64_t id = 0; id < kRows; ++id) id_of[id * 7919 % kRows] = id;
  for (int64_t k = 0; k < limit; ++k) {
    best.push_back(k);
    others[k] = id_of[k] % 5;
  }
  CHECK(Values(result) == best);
  for (int c = 1; c <= 40; ++c) CHECK(Values(result, c) == others);
}

struct Reads {
  std::string sql;
  uint64_t pruned = 0;  // At least so many row groups are left out.
  std::optional<bool> fetch = {};  // Whether a second pass reads the other columns.
};

std::vector<std::string> Shown(const Table& table) {
  std::vector<std::string> rows;
  for (const auto& batch : table.batches())
    for (uint64_t row = 0; row < batch.num_rows(); ++row) rows.push_back(detail::ShowRow(batch, row));
  return rows;
}

// One context asks for the other columns of the best rows, which a scan of its own then reads. That ends only when all contexts have
// seen its end. So those that sleep by then, because the first scan is over, have to hear of it. That is so in a third of the orders.
// It does not show with a row group of 32,768 rows or fewer, which a scan reads in one step.
void AllHearOfTheFetch() {
  Folder folder;
  Session writes(MakeTestRuntime({1, 1, 1 << 30}));
  WriteParquet(writes.Sql("SELECT range * 7919 % 400009 AS k, range * 104729 % 1000003 AS a FROM range(33000)"), folder / "t.parquet",
               {.row_group_rows = 33000, .page_rows = 1000});
  auto [runtime, order] = ChosenOrder::Make({2, 2, 1 << 30}, ChosenOrder::Calls::AreSteps);
  Session session(runtime);
  session.RegisterQuery("t", ScanParquet(session, folder / "t.parquet"));
  for (uint64_t seed = 0; seed < 20; ++seed) {
    order->Seed(seed);
    auto stream = session.Sql("SELECT * FROM t ORDER BY k LIMIT 1").Stream();
    CHECK(order->TakeAll(stream) == 1);
  }
}

// A few rows of each row group pass the filter. Together they are soon enough to bound the scan, also if many contexts take
// them in turns. How many rows come after that depends on the turns, so the test chooses them.
void FewRowsBoundTheScanOfManyContexts() {
  Folder folder;
  Session writes(MakeTestRuntime({1, 1, 1 << 30}));
  // Of the 128 rows of a page, two pass.
  WriteParquet(writes.Sql("SELECT range * 7919 % 65536 AS k, range * 7919 % 65536 // 128 AS ties, range AS id, range % 64 AS g, 'text ' || (range * 31 % 65536) AS s, "
                           "CASE WHEN range % 8192 <> 7 THEN range * 7919 % 65536 END AS n FROM range(65536)"),
               folder / "t.parquet", {.row_group_rows = 1024, .page_rows = 128});
  auto [runtime, order] = ChosenOrder::Make({1, 1, 1 << 30});
  Session session(runtime);
  session.RegisterQuery("t", ScanParquet(session, folder / "t.parquet"));
  for (const std::string by : {"k LIMIT 40", "k LIMIT 30 OFFSET 10", "k DESC LIMIT 40", "n NULLS FIRST LIMIT 40", "n DESC NULLS LAST LIMIT 40", "ties LIMIT 40",
                               "ties, id DESC LIMIT 40", "s LIMIT 40"}) {
    const auto query = session.Sql("SELECT * FROM t WHERE g = 7 ORDER BY " + by);
    const auto run = [&](size_t contexts, uint64_t seed) {
      order->Seed(seed);
      order->LetSomeWait(seed % 2 ? 8 : 1);
      auto collection = detail::QueryAccess::StartCollect(query, {.max_contexts = contexts, .profile = true});
      order->RunAll();
      if (!collection.WaitFor(std::chrono::milliseconds(0))) throw std::runtime_error(by + ": the query stands still");
      const auto result = collection.Finish();
      const auto profile = *result.profile();
      return std::pair(Shown(result), Find(profile, "TopK")->rows_in);
    };
    const auto [rows, taken] = run(1, 0);
    CHECK(rows.size() >= 30 && taken < 800);  // Of 1,024 that pass.
    for (const size_t contexts : {4, 16, 32}) {
      // Each context goes on with up to two pages that it began before the bound was as good as it is now. And the row groups
      // come in another order, which makes fewer rows more or less than the LIMIT. A heap for each context would take about 70 to 850 more, but 30 to 340 for the text.
      const auto most = taken + 40 + 4 * contexts;
      // Of 400 orders, those that come nearest to it. Two are enough to find a heap for each context, whatever the key is.
      const std::vector<uint64_t> seeds = {240, 97, 32, 133, 126, 373};
      for (const auto seed : std::span(seeds).first(by == "k LIMIT 40" ? 6 : 2)) {
        const auto [same, more] = run(contexts, seed);
        if (same != rows || more > most)
          throw std::runtime_error(by + " with " + std::to_string(contexts) + " contexts and seed " + std::to_string(seed) + ": " + (same == rows ? "the right rows, " : "other rows, ") +
                                   std::to_string(more) + " taken, and " + std::to_string(taken) + " with one");
      }
    }
  }
}

// The answers over the file `t` are those over the same rows in memory. With one context, the best row group comes first.
void SameAsInMemory(Session& session, const Table& rows, const std::string& path, const std::vector<Reads>& queries, std::vector<size_t> contexts = {1}) {
  for (const auto& query : queries) {
    session.RegisterQuery("t", session.FromTable(rows));
    const auto expected = Shown(session.Sql(query.sql).Collect());
    session.RegisterQuery("t", ScanParquet(session, path));
    for (const auto count : contexts) {
      const auto result = session.Sql(query.sql).Collect({.max_contexts = count, .profile = true});
      const auto profile = *result.profile();
      const auto* scan = Find(profile, "ParquetScan");
      const bool late = Find(profile, "Fetch");
      if (Shown(result) != expected || (query.fetch && late != *query.fetch) || late != bool(Find(profile, "RankGather")) ||
          (count == 1 && query.pruned && scan->row_groups_pruned < query.pruned))
        throw std::runtime_error(query.sql + " with " + std::to_string(count) + " contexts, " + (Shown(result) == expected ? "the right rows, " : "other rows, ") +
                                 std::to_string(scan->row_groups_pruned) + " row groups left out" + (late ? ", in two passes" : ""));
    }
  }
}

// Sixteen row groups, of which few can have one of the first rows. The channel holds a batch or two before the sort reads the
// first, so a few more groups may start.
void ReadsOnlyGroupsThatCanWin() {
  Folder folder;
  Session session(MakeTestRuntime({4, 1, 1 << 30}));
  const auto path = folder / "t.parquet";
  const auto with = [&](const std::string& columns, uint32_t group, uint32_t page, const std::vector<Reads>& queries, std::vector<size_t> contexts = {1}) {
    const auto rows = session.Sql("SELECT " + columns).Collect();
    WriteParquet(session.FromTable(rows), path, {.row_group_rows = group, .page_rows = page, .overwrite = true});
    SameAsInMemory(session, rows, path, queries, std::move(contexts));
  };
  std::vector<Reads> queries{{"SELECT k FROM t ORDER BY k DESC LIMIT 2", 12}};
  // Reading p for the winners alone takes a second pass over the file. It would read s again if that is wanted too.
  for (const std::string columns : {"s", "k", "k, p", "*"})
    for (const std::string order : {"k", "k DESC"}) queries.push_back({"SELECT " + columns + " FROM t WHERE s <> '' ORDER BY " + order + " LIMIT 3", 12, columns == "k, p"});
  with("range // 256 * 1000 + range * 77 % 256 AS k, CASE WHEN range % 2 = 1 THEN 'value-' || range ELSE '' END AS s, -range::INTEGER AS p FROM range(4096)", 256, 64, queries);

  // Of `holes` the fourth group is all NULL, and of `mostly` all but the first one.
  queries.clear();
  for (const std::string order : {"t", "t DESC", "t DESC, id", "same", "same DESC", "holes NULLS LAST", "holes DESC NULLS LAST", "mostly NULLS LAST", "mostly DESC NULLS LAST"})
    queries.push_back({"SELECT id FROM t ORDER BY " + order + " LIMIT 3", 12});
  // Rows that tie on the first key may win by the second.
  for (const std::string order : {"same, id DESC", "holes NULLS FIRST"}) queries.push_back({"SELECT id FROM t ORDER BY " + order + " LIMIT 3"});
  // The first rows of equal ones win, so later groups cannot.
  queries.push_back({"SELECT id FROM t WHERE id > 1 ORDER BY seven LIMIT 3", 12});
  with("range AS id, 'key ' || lpad(range::VARCHAR, 5, '0') AS t, 'x' AS same, CASE WHEN range // 256 <> 3 THEN 'key ' || lpad(range::VARCHAR, 5, '0') END AS holes,"
       " CASE WHEN range < 256 THEN 'key ' || lpad(range::VARCHAR, 5, '0') END AS mostly, 7 AS seven FROM range(4096)", 256, 64, queries);

  // The middle of the range of each type, only NULLs, its least value twice, its greatest twice, and NULLs again.
  for (const std::string type : {"TINYINT", "SMALLINT", "INTEGER", "BIGINT", "UTINYINT", "USMALLINT", "UINTEGER", "UBIGINT"}) {
    const bool sign = type[0] != 'U';
    const int bits = type.ends_with("TINYINT") ? 8 : type.ends_with("SMALLINT") ? 16 : type.ends_with("BIGINT") ? 64 : 32;
    const std::string power = std::to_string(uint64_t{1} << (bits - 1)), middle = sign ? "0" : power,
                      least = sign ? "-" + power : "0", most = sign ? std::to_string((uint64_t{1} << (bits - 1)) - 1) : std::to_string(UINT64_MAX >> (64 - bits));
    queries.clear();
    for (const std::string order : {"k NULLS LAST LIMIT 3", "k DESC NULLS LAST LIMIT 3", "k NULLS FIRST LIMIT 7", "k DESC NULLS FIRST LIMIT 7", "k NULLS FIRST LIMIT 2", "k DESC NULLS LAST LIMIT 16"})
      queries.push_back({"SELECT id FROM t WHERE id >= 0 ORDER BY " + order});
    with("range AS id, CASE WHEN range // 4 = 1 OR (range // 4 = 4 AND range % 2 = 0) THEN NULL WHEN range IN (8, 10) THEN " + least + " WHEN range IN (12, 14) THEN " + most +
         " ELSE " + middle + " END::" + type + " AS k FROM range(20)", 4, 4, queries, {1, 4});
  }

  // Each group has one of the first rows, with the other small keys on its last pages.
  WriteParquet(session.Sql("SELECT (2047 - range % 2048) * 10 + range // 2048 AS k, 'text ' || range AS s FROM range(16384)"), path,
               {.row_group_rows = 2048, .page_rows = 64, .overwrite = true});
  session.RegisterQuery("t", ScanParquet(session, path));
  const auto result = session.Sql("SELECT k FROM t WHERE s LIKE '%text%' ORDER BY k LIMIT 12").Collect({.max_contexts = 1, .profile = true});
  CHECK(Values(result) == (std::vector<Cell>{0, 1, 2, 3, 4, 5, 6, 7, 10, 11, 12, 13}));
  const auto profile = *result.profile();
  const auto* scan = Find(profile, "ParquetScan");
  // 256 of the 512 pages have texts.
  CHECK(scan->row_groups_pruned == 0 && scan->pages_pruned > 128);
}

// The best value of a type comes first, and then NULLs that go before it, in the next row group and further down the same one.
void NullsAfterTheBestValue() {
  Folder folder;
  Session session(MakeTestRuntime({4, 2, 1 << 30}));
  const auto path = folder / "t.parquet";
  for (const auto& [best, order] : std::vector<std::pair<std::string, std::string>>{
           {"0::UBIGINT", "ASC"}, {"18446744073709551615::UBIGINT", "DESC"}, {"-9223372036854775808", "ASC"}, {"9223372036854775807", "DESC"},
           {"(-2147483648)::INTEGER", "ASC"}, {"255::UTINYINT", "DESC"}, {"''", "ASC"}, {"X''", "ASC"}}) {
    const auto rows = session.Sql("SELECT range AS id, CASE WHEN range <> 6 AND range < 12 THEN " + best + " END AS k FROM range(16)").Collect();
    for (const bool statistics : {true, false}) {
      WriteParquet(session.FromTable(rows), path, {.row_group_rows = 8, .page_rows = 1, .overwrite = true});
      if (!statistics) EditFooter(path, [](format::FileMetaData& footer) {
        for (auto& group : footer.row_groups)
          for (auto& chunk : group.columns) chunk.meta_data.__isset.statistics = chunk.__isset.offset_index_offset = chunk.__isset.column_index_offset = false;
      });
      session.RegisterQuery("t", ScanParquet(session, path));
      for (const size_t contexts : {1, 4})
        CHECK(Values(session.Sql("SELECT id FROM t ORDER BY k " + order + " NULLS FIRST LIMIT 7").Collect({.max_contexts = contexts})) == (std::vector<Cell>{6, 12, 13, 14, 15, 0, 1}));
    }
  }
}

// By its statistics the last file comes first, but the earliest of equal rows win.
void EqualKeysInSeveralFiles() {
  Folder folder;
  Session session(MakeTestRuntime({4, 2, 1 << 30}));
  EnableParquetSql(session);
  for (const std::string type : {"INTEGER", "VARCHAR"}) {
    for (int file = 0; file < 4; ++file)
      WriteParquet(session.Sql("SELECT CASE WHEN range = 4095 THEN 4 ELSE 5 END::" + type + " AS k, range AS id FROM range(" + std::to_string(file * 1024) + ", " + std::to_string((file + 1) * 1024) + ")"),
                   folder / ("f" + std::to_string(file) + ".parquet").c_str(), {.row_group_rows = 128, .page_rows = 32, .overwrite = true});
    session.Execute("CREATE OR REPLACE VIEW t AS SELECT * FROM read_parquet('" + (folder.path / "f*.parquet").generic_string() + "')");
    for (const size_t contexts : {1, 4})
      for (int round = 0; round < 5; ++round) {
        CHECK(Values(session.Sql("SELECT id FROM t WHERE id >= 100 ORDER BY k LIMIT 5").Collect({.max_contexts = contexts})) == (std::vector<Cell>{4095, 100, 101, 102, 103}));
        CHECK(Values(session.Sql("SELECT id FROM t ORDER BY k DESC LIMIT 3 OFFSET 1").Collect({.max_contexts = contexts})) == (std::vector<Cell>{1, 2, 3}));
      }
  }
}

void FailsAtTheZero(Session& session, const std::string& sql) {
  try {
    session.Sql(sql).Collect();
  } catch (const EngineError& error) {
    CHECK(std::string_view(error.what()).find("modulo") != std::string_view::npos);
    return;
  }
  throw std::runtime_error("no error: " + sql);
}

// The last row group has the zero, and none of the first rows. The error counts if the order or the condition needs the value.
void AnErrorInARowThatLoses() {
  Folder folder;
  Session session(MakeTestRuntime({1, 1, 1 << 30}));
  WriteParquet(session.Sql("SELECT range AS k, lpad(range::VARCHAR, 5, '0') AS s, CASE WHEN range = 2047 THEN 0 ELSE 1 END AS d FROM range(2048)"), folder / "t.parquet",
               {.row_group_rows = 256, .page_rows = 64});
  session.RegisterQuery("t", ScanParquet(session, folder / "t.parquet"));
  for (const std::string sql : {"SELECT k FROM t WHERE 100 % d >= 0 ORDER BY k LIMIT 2", "SELECT k, 100 % d AS m FROM t ORDER BY m, k LIMIT 2", "SELECT s FROM t WHERE 100 % d >= 0 ORDER BY s LIMIT 2"})
    FailsAtTheZero(session, sql);
  const auto result = session.Sql("SELECT k, 100 % d AS m FROM t ORDER BY k LIMIT 2").Collect();
  CHECK(Values(result) == (std::vector<Cell>{0, 1}) && Values(result, 1) == (std::vector<Cell>{0, 0}));
}

// A second pass fetches the other columns of the first rows, if it can leave out most pages.
void ASecondPassFetchesTheOtherColumns() {
  Folder folder;
  Session session(MakeTestRuntime({4, 2, 1 << 30}));
  const auto path = folder / "t.parquet";
  const auto with = [&](const std::string& columns, const ParquetWriteOptions& options, const std::vector<Reads>& queries, std::vector<size_t> contexts = {1, 4}) {
    const auto rows = session.Sql("SELECT " + columns).Collect();
    for (const bool index : {true, false}) {
      WriteParquet(session.FromTable(rows), path, options);
      if (!index) DropPageIndex(path);
      SameAsInMemory(session, rows, path, queries, contexts);
    }
  };
  const ParquetWriteOptions few_rows{.row_group_rows = 256, .page_rows = 8, .overwrite = true};
  const auto unless = [](int every, const std::string& value) { return "CASE WHEN range % " + std::to_string(every) + " <> 0 THEN " + value + " END"; };
  with("range AS id, " + unless(17, "range * 13 % 19") + " AS k1, " + unless(23, "'k' || range * 7 % 11") + " AS k2, " + unless(13, "(range % 200 - 100)::TINYINT") + " AS i8, " +
           unless(15, "(range * 31 % 60000)::USMALLINT") + " AS u16, " + unless(19, "(range % 97 * 0.25)::FLOAT") + " AS f32, " + unless(21, "range * 1.125::DOUBLE") + " AS f64, " +
           unless(9, "range % 3 = 0") + " AS flag, " + unless(11, "((range % 500 - 250) * 1.01)::DECIMAL(18,2)") + " AS dec18, " + unless(29, "(range * 123456789.1234)::DECIMAL(28,4)") + " AS dec28, " +
           unless(14, "DATE '2020-01-01' + (range % 400)::INTEGER") + " AS day, " + unless(16, "(DATE '2020-01-01' + (range % 777)::INTEGER)::TIMESTAMP") + " AS ts, " +
           unless(7, "'payload_' || range || repeat('x', range % 24)") + " AS text, " + unless(18, "encode('bin_' || range)") + " AS raw, " +
           unless(8, "{'a': range, 'b': " + unless(4, "'s' || range") + "}") + " AS st, " + unless(8, "CASE WHEN range % 3 = 0 THEN [] ELSE [range, range + 1, NULL] END") + " AS l, " +
           unless(10, "['v' || range, 'w' || range]") + " AS words, " + unless(11, "MAP {'k1': range, 'k2': range * 2}") + " AS m FROM range(2048)", few_rows, {
      {"SELECT * FROM t ORDER BY k1 DESC NULLS LAST LIMIT 15", 0, true}, {"SELECT * FROM t ORDER BY k1 ASC NULLS FIRST LIMIT 20", 0, true},
      {"SELECT * FROM t ORDER BY k1 DESC NULLS FIRST, k2 ASC NULLS LAST LIMIT 16 OFFSET 7", 0, true},
      // Few rows or none pass the condition.
      {"SELECT * FROM t WHERE id < 3 ORDER BY k1 DESC LIMIT 5 OFFSET 10", 0, true}, {"SELECT * FROM t WHERE k1 > 99999 ORDER BY k1 DESC LIMIT 10", 0, true},
      {"SELECT * FROM t WHERE id < 5 ORDER BY k1 DESC LIMIT 20", 0, true}, {"SELECT * FROM t WHERE flag = true ORDER BY k1 DESC NULLS LAST LIMIT 12", 0, true},
      {"SELECT id, text, dec28, flag FROM t ORDER BY k1 DESC NULLS LAST LIMIT 12", 0, true},
      {"SELECT id, text LIKE '%_1%' AS has_one, dec18 FROM t ORDER BY k1 + 10 DESC NULLS LAST LIMIT 12", 0, true},
      // However far down a page is, only its rows are fetched. Equal keys keep the order of the file.
      {"SELECT * FROM t ORDER BY k1 DESC LIMIT 5 OFFSET 1000", 0, true}, {"SELECT * FROM t ORDER BY k1 DESC LIMIT 15 OFFSET 2040", 0, true},
      {"SELECT * FROM t WHERE id >= 20 ORDER BY k1 DESC LIMIT 5 OFFSET 2028", 0, true}});

  const ParquetWriteOptions pages{.row_group_rows = 300, .page_rows = 4, .overwrite = true};
  with("range AS k, range AS p, 'v' || range AS txt FROM range(3000)", pages, {
      {"SELECT * FROM t ORDER BY k DESC LIMIT 10", 0, true},
      // Nothing is left to fetch.
      {"SELECT k FROM t ORDER BY k DESC LIMIT 10", 0, false}, {"SELECT k, p FROM t WHERE p >= 0 ORDER BY k DESC LIMIT 10", 0, false},
      // No rows, all rows, or too many.
      {"SELECT * FROM t ORDER BY k DESC LIMIT 0", 0, false}, {"SELECT * FROM t ORDER BY k DESC LIMIT 5000", 0, false}, {"SELECT * FROM t ORDER BY k DESC LIMIT 1500", 0, false},
      {"SELECT * FROM t ORDER BY k DESC LIMIT 1500 OFFSET 1400", 0, false}, {"SELECT * FROM t ORDER BY k DESC LIMIT 10 OFFSET 2040", 0, true},
      // A join has its own filter for the scan.
      {"SELECT t.k, t.txt, d FROM t JOIN (SELECT range * 10 AS k, range AS d FROM range(300)) AS dim ON t.k = dim.k ORDER BY t.k DESC LIMIT 10", 0, false}});
  // The row that loses divides by zero.
  FailsAtTheZero(session, "SELECT k, 100 % p AS m FROM t ORDER BY m DESC LIMIT 5");
  CHECK(Values(session.Sql("SELECT k, 100 % p AS m FROM t ORDER BY k DESC LIMIT 2").Collect(), 1) == (std::vector<Cell>{100, 100}));

  // The footer says how many pages there are, in the page index or in counts for each encoding.
  for (const uint32_t page : {50, 10'000})
    with("range * 7919 % 20000 AS k, range * 3 % 9973 AS a, range * 4 % 9973 AS b, range * 5 % 9973 AS c FROM range(20000)",
         {.row_group_rows = 10'000, .page_rows = page, .overwrite = true},
         {{"SELECT * FROM t ORDER BY k LIMIT 30", 0, page == 50}, {"SELECT * FROM t ORDER BY k LIMIT 3000", 0, false}, {"SELECT k, b FROM t ORDER BY k LIMIT 30", 0, page == 50}}, {2});
  // The scan can use a column to leave out rows, or a sum with a constant, but not a DOUBLE.
  with(unless(29, "range * 7 % 53 - 25") + " AS a, " + unless(31, "range * 13 % 41 - 20") + " AS b, range AS id, 'row_' || range || repeat('x', 60) AS text FROM range(35000)",
       {.row_group_rows = 5000, .page_rows = 512, .overwrite = true},
       {{"SELECT * FROM t ORDER BY a DESC NULLS LAST, b NULLS FIRST LIMIT 500", 0, false}, {"SELECT * FROM t ORDER BY a + 1 DESC NULLS LAST, b NULLS FIRST LIMIT 500", 0, false},
        {"SELECT * FROM t ORDER BY a::DOUBLE DESC NULLS LAST, b NULLS FIRST LIMIT 500", 0, true}}, {4});
}

// Each of twelve row groups has one of the first rows, at the end of a large page. Random numbers are stored as they are, so a
// fetched row points into its page. All pages together would not fit into the memory of the query.
void FetchedRowsLeaveTheirPages() {
  constexpr int64_t kGroups = 12, kRows = 16384;
  Folder folder;
  std::filesystem::create_directory(folder.path / "spill");
  Session session(MakeTestRuntime({.cpu_threads = 1, .io_threads = 1, .memory_limit = 1 << 30, .spill_directory = folder.path / "spill"}));
  Schema schema;
  for (const char* name : {"k", "a", "b", "c", "d"}) schema.fields.push_back({name, Type::Int64, false, {}});
  std::vector<std::vector<Cell>> columns(5), expected(5);
  std::mt19937_64 random(7);
  for (int64_t row = 0; row < kGroups * kRows; ++row) {
    const bool wins = row % kRows == kRows - 1;
    columns[0].push_back(wins ? kGroups - row / kRows : 0);
    for (int c = 1; c < 5; ++c) columns[c].push_back(static_cast<int64_t>(random()));
    for (int c = 0; wins && c < 5; ++c) expected[c].push_back(columns[c].back());
  }
  WriteParquet(session.FromTable(Table::FromBatches(schema, {FixtureBatch(schema, columns)})), folder / "t.parquet",
               {.compression = ParquetCompression::Uncompressed, .row_group_rows = kRows, .page_rows = kRows});
  session.RegisterQuery("t", ScanParquet(session, folder / "t.parquet"));
  const auto result = session.Sql("SELECT * FROM t ORDER BY k DESC LIMIT 12").Collect({.memory_limit = 2 << 20, .max_contexts = 1, .profile = true});
  const auto profile = *result.profile();
  CHECK(Find(profile, "Fetch"));
  for (int c = 0; c < 5; ++c) CHECK(Values(result, c) == expected[c]);
}
// Fetched rows cannot go to disk. So with a directory, a query fetches few rows, texts or not, and sorts whole rows if they are
// many, or if it has little memory. A collected result that is just these rows has them in memory anyway.
void WithADirectoryItFetchesFewRows() {
  Folder folder;
  std::filesystem::create_directory(folder.path / "spill");
  Session memory(MakeTestRuntime({4, 2, 1 << 30}));
  Session session(MakeTestRuntime({.cpu_threads = 4, .io_threads = 2, .memory_limit = 1 << 30, .spill_directory = folder.path / "spill"}), 512 << 20);
  EnableParquetSql(session);
  // The second file has its columns in another order, one more, and one less.
  const std::string first = "SELECT range AS id, range * 7919 % 20000 AS k, 'row ' || range || repeat('x', range % 40) AS text, [range, 7] AS l, range * 0.5e0 AS x FROM range(12000)",
                    second = "SELECT 'late' AS more, 'row ' || range AS text, range AS id, [range] AS l, range * 7919 % 20000 AS k FROM range(12000, 20000)";
  const ParquetWriteOptions pages{.row_group_rows = 2000, .page_rows = 50};
  WriteParquet(memory.Sql(first), folder / "a.parquet", pages);
  WriteParquet(memory.Sql(second), folder / "b.parquet", pages);
  memory.Execute("CREATE TABLE t AS " + first + " UNION ALL BY NAME " + second);
  session.Execute("CREATE VIEW t AS SELECT * FROM read_parquet(['" + folder / "a.parquet" + "', '" + folder / "b.parquet" + "'], union_by_name = true)");
  struct Case { std::string sql; uint64_t memory_limit; bool fetch; };
  const auto few = [](const std::string& columns, const std::string& rows) { return "SELECT " + columns + " FROM (SELECT * FROM t WHERE id >= 100 ORDER BY k " + rows + ") AS u"; };
  for (const auto& [sql, limit, fetch] : std::vector<Case>{
           {few("id + 1 AS next, text, more, l, x", "LIMIT 10"), 256 << 20, true}, {few("*", "DESC LIMIT 20 OFFSET 15"), 256 << 20, true},
           {few("upper(text) AS big, id", "LIMIT 7 OFFSET 19890"), 256 << 20, true}, {few("id, k * 2 AS twice", "LIMIT 10"), 256 << 20, false},  // Only numbers, which one pass reads as well.
           {few("id + 1 AS next, text, more, l, x", "LIMIT 10"), 16 << 20, true}, {few("id + 1 AS next, text, more, l, x", "LIMIT 10"), 8 << 20, false}, {few("id + 1 AS next, text, more, l, x", "LIMIT 5000"), 256 << 20, false},
           {few("*", "LIMIT 3 OFFSET 30000"), 256 << 20, true}, {"SELECT * FROM (SELECT * FROM t WHERE id < 0 ORDER BY k LIMIT 10) AS u", 256 << 20, true},
           {"SELECT id + 1 AS next, s, r, x, more, l FROM (SELECT *, repeat('z', 50) AS s, text AS r FROM t ORDER BY k LIMIT 10) AS u", 256 << 20, true}}) {
    const auto expected = Shown(memory.Sql(sql).Collect());
    const auto collected = session.Sql(sql).Collect({.memory_limit = limit, .max_contexts = 4, .profile = true});
    auto stream = session.Sql(sql).Stream({.memory_limit = limit, .max_contexts = 4, .profile = true});
    std::vector<std::string> streamed;
    while (const auto batch = stream.Next())
      for (uint64_t row = 0; row < batch->num_rows(); ++row) streamed.push_back(detail::ShowRow(*batch, row));
    for (const auto& profile : {*collected.profile(), *stream.profile()})
      if (bool(Find(profile, "Fetch")) != fetch) throw std::runtime_error(sql);
    CHECK(Shown(collected) == expected && streamed == expected);
  }
}
// The few best rows have by far the longest texts, which nobody knows before. Together they do not fit into the memory of the query. So
// they have to go to disk, or share a text that is there once, and go out one after the other.
void LongTextsGoToDisk(const std::string& text, const std::string& column, bool sizes, bool shared) {
  constexpr int64_t kBest = 100, kLength = 256 << 10;
  Folder folder;
  std::filesystem::create_directory(folder.path / "spill");
  Session session(MakeTestRuntime({.cpu_threads = 2, .io_threads = 2, .memory_limit = 1 << 30, .spill_directory = folder.path / "spill"}), 512 << 20);
  const auto path = folder / "t.parquet";
  WriteParquet(session.Sql("SELECT k, CASE WHEN k < 100 THEN " + text + " ELSE 'short' END AS s, sqrt(k) AS a, sqrt(k + 0.1e0) AS b "
                           "FROM (SELECT range * 7 % 10000 AS k FROM range(10000))"), path, {.row_group_rows = 10000, .page_rows = 20});
  if (!sizes) EditFooter(path, [](format::FileMetaData& file) {
    for (auto& group : file.row_groups)
      for (auto& part : group.columns) part.meta_data.__isset.size_statistics = false;
  });
  session.RegisterQuery("t", ScanParquet(session, path));
  auto stream = session.Sql("SELECT k, " + column + " AS s, a, b FROM t ORDER BY k LIMIT " + std::to_string(kBest)).Stream({.memory_limit = 16 << 20, .max_contexts = 2, .profile = true});
  int64_t next = 0;
  while (const auto batch = stream.Next())
    for (uint64_t row = 0; row < batch->num_rows(); ++row, ++next) {
      const auto columns = detail::Columns(*batch);
      CHECK(reinterpret_cast<const int64_t*>(columns[0].values.data())[columns[0].offset + row] == next);
      CHECK(detail::StringAt(columns[1], row)->size() >= kLength);
    }
  CHECK(next == kBest);
  const auto profile = *stream.profile();
  CHECK(Find(profile, "Fetch") && (shared || profile.total_spilled_bytes > 0));
}
}  // namespace

int main() {
  RUN(TextKeysWithBoundsOfAnyWriter(""));
  RUN(TextKeysWithBoundsOfAnyWriter(std::string(64, 'p')));
  RUN(BestRowsOnDiskSurviveTheBound(1, 3 << 20, 1536, 300, 4 << 10));
  RUN(BestRowsOnDiskSurviveTheBound(4, 3 << 20, 1536, 300, 4 << 10));
  RUN(BestRowsOnDiskSurviveTheBound(4, 64 << 20, 1024, 400, 64 << 10));
  for (const size_t contexts : {1, 4}) RUN(ShortRunsBoundTheScan(contexts, "k", 10000, 2 << 20));
  for (const size_t contexts : {1, 4}) RUN(ShortRunsBoundTheScan(contexts, "k", 40000, 3 << 20));
  RUN(ShortRunsBoundTheScan(1, "ties DESC, id", 10000, 2 << 20));
  RUN(MarksOfLongTextsTakeLittle());
  RUN(ReadsOnlyGroupsThatCanWin());
  RUN(AllHearOfTheFetch());
  RUN(FewRowsBoundTheScanOfManyContexts());
  RUN(NullsAfterTheBestValue());
  RUN(EqualKeysInSeveralFiles());
  RUN(AnErrorInARowThatLoses());
  RUN(ASecondPassFetchesTheOtherColumns());
  RUN(FetchedRowsLeaveTheirPages());
  RUN(WithADirectoryItFetchesFewRows());
  for (const bool sizes : {true, false}) RUN(LongTextsGoToDisk("repeat('y', 262144 + k)", "s", sizes, false));
  RUN(LongTextsGoToDisk("repeat('y', 262144)", "s", false, true));
  RUN(LongTextsGoToDisk("'short'", "repeat('z', 262144)", true, true));
  RUN(ThreadsShareTheRowsToFetch());
  RUN(BestRowsNearTheMemoryLimit(10, 625, 4 << 20));
  RUN(BestRowsNearTheMemoryLimit(5000, 225, 5 << 20));
}
