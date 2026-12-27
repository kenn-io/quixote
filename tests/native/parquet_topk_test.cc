// SPDX-License-Identifier: MIT
// ORDER BY ... LIMIT over a Parquet file. The scan leaves out what cannot be among the best rows, and a second pass may
// fetch their other columns. The answer has to be that of the same query over a table in memory, which does neither.
#include <algorithm>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "array_fixture.h"
#include "check.h"
#include "parquet/file.h"
#include "parquet_files.h"
#include "pipeline.h"
#include "query.h"
#include "quixote/parquet.h"
#include "quixote/profile.h"
#include "quixote/sql.h"
#include "run_test.h"
#include "runtime.h"
#include "runtime_factory.h"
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

const OperatorProfile* Find(const QueryProfile& profile, std::string_view name) {
  const auto op = std::ranges::find(profile.operators, name, &OperatorProfile::name);
  return op == profile.operators.end() ? nullptr : &*op;
}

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
// its bound. With 64 MiB, each context keeps its own best rows until all of them spill together.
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
      if (!index)
        EditFooter(path, [](format::FileMetaData& footer) {
          for (auto& row_group : footer.row_groups)
            for (auto& chunk : row_group.columns) chunk.__isset.offset_index_offset = chunk.__isset.column_index_offset = false;
        });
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
}  // namespace

int main() {
  RUN(TextKeysWithBoundsOfAnyWriter(""));
  RUN(TextKeysWithBoundsOfAnyWriter(std::string(64, 'p')));
  RUN(BestRowsOnDiskSurviveTheBound(1, 3 << 20, 1536, 300, 4 << 10));
  RUN(BestRowsOnDiskSurviveTheBound(4, 3 << 20, 1536, 300, 4 << 10));
  RUN(BestRowsOnDiskSurviveTheBound(4, 64 << 20, 1024, 250, 64 << 10));
  RUN(ThreadsShareTheRowsToFetch());
  RUN(BestRowsNearTheMemoryLimit(10, 625, 4 << 20));
  RUN(BestRowsNearTheMemoryLimit(5000, 225, 5 << 20));
}
