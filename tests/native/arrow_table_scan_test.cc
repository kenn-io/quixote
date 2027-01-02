// SPDX-License-Identifier: MIT
// Reads a table of the application that is in memory with several threads at once. The answers for tables of PyArrow and
// Polars are in tests/python/test_arrow_scan.py.
#include <algorithm>
#include <atomic>
#include <cmath>
#include <cstdint>
#include <iostream>
#include <memory>
#include <numeric>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "check.h"
#include "group_look.h"
#include "interchange/dictionary_keys.h"
#include "interchange/table_scan.h"
#include "query.h"
#include "query_work.h"
#include "shared_subplan.h"
#include "quixote/interchange.h"
#include "quixote/sql.h"
#include "run_test.h"
#include "runtime_factory.h"
#include "some_rows.h"
#include "sql/cardinality.h"
#include "sql/catalog.h"
#include "string_ops_view.h"
#include "test_platform.h"

using namespace quixote;
namespace interop = quixote::detail::interop;

namespace {
// Batches of these sizes with the number of the row, twice of it, and a text.
struct Host {
  Host(Session& session, std::vector<uint64_t> sizes, uint64_t text_bytes = 0) : sizes(std::move(sizes)) {
    const std::string text = text_bytes ? "rpad('text ' || range::VARCHAR, " + std::to_string(text_bytes) + ", '.')" : "'text ' || range::VARCHAR";
    uint64_t begin = 0;
    for (const auto size : this->sizes) {
      auto part = session.Sql("SELECT range AS id, range * 2 AS twice, " + text + " AS text FROM range(" + std::to_string(begin) + ", " +
                              std::to_string(begin + size) + ")").Collect();
      schema = part.schema();
      parts.push_back(std::move(part));
      begin += size;
    }
    rows = begin;
  }
  std::shared_ptr<const interop::TableInMemory> Table() {
    auto table = std::make_shared<interop::TableInMemory>();
    table->schema = schema;
    table->rows = rows + wrong_rows;
    table->open = [this](std::span<const size_t> columns) {
      ++opened;
      asked = {columns.begin(), columns.end()};
      if (fails) throw EngineError(ErrorCode::IO, "the host has no table");
      auto out = std::make_shared<interop::ForeignBatches>();
      out->places = asked;
      for (const auto& part : parts)
        for (const auto& batch : part.batches()) {
          interop::Owned<ArrowSchema> each;
          ExportArray(batch, &each.value, &out->arrays.emplace_back());
          if (!out->schema.value.release) each.MoveTo(&out->schema.value);
        }
      return out;
    };
    // All rows, or only the pieces that somebody asks for. A piece can lie in several batches.
    table->look = [this](std::span<const size_t> columns, std::span<const uint64_t> begins, uint64_t count) {
      auto out = std::make_shared<interop::ForeignBatches>();
      out->places = {columns.begin(), columns.end()};
      out->pieces = gives_pieces;
      const auto add = [&](const Batch& batch, uint64_t row, uint64_t length) {
        interop::Owned<ArrowSchema> each;
        ExportArray(batch, &each.value, &out->arrays.emplace_back());
        out->arrays.back().offset += static_cast<int64_t>(row);
        out->arrays.back().length = static_cast<int64_t>(length);
        if (!out->schema.value.release) each.MoveTo(&out->schema.value);
      };
      const std::vector<uint64_t> from = gives_pieces ? std::vector<uint64_t>(begins.begin(), begins.end()) : std::vector<uint64_t>{0};
      for (const auto begin : from) {
        const auto end = gives_pieces ? std::min(begin + count, rows) : rows;
        uint64_t first = 0;
        for (const auto& part : parts)
          for (const auto& batch : part.batches()) {
            const auto low = std::max(begin, first), high = std::min(end, first + batch.num_rows());
            if (low < high) add(batch, low - first, high - low);
            first += batch.num_rows();
          }
      }
      return out;
    };
    return table;
  }
  quixote::Table Registered() const {
    std::vector<Batch> batches;
    for (const auto& part : parts) batches.insert(batches.end(), part.batches().begin(), part.batches().end());
    return quixote::Table::FromBatches(schema, batches);
  }
  bool gives_pieces = false;
  std::vector<uint64_t> sizes;
  std::vector<quixote::Table> parts;
  Schema schema;
  uint64_t rows = 0, wrong_rows = 0;
  std::atomic<int> opened{0};
  std::vector<size_t> asked;
  bool fails = false;
};

int64_t Number(const Table& table, size_t column = 0) {
  CHECK(table.num_rows() == 1);
  for (const auto& batch : table.batches()) {
    if (!batch.num_rows()) continue;
    const auto& value = detail::Columns(batch)[column];
    return reinterpret_cast<const int64_t*>(value.values.data())[value.offset];
  }
  return -1;
}

void ManyThreads(const std::shared_ptr<Runtime>& runtime) {
  Session session(runtime, 256 << 20);
  for (const auto& sizes : std::vector<std::vector<uint64_t>>{{100'000}, {1, 0, 40'000, 3, 32'768, 32'769}, std::vector<uint64_t>(300, 101)}) {
    Host host(session, sizes);
    const auto rows = static_cast<int64_t>(host.rows);
    const auto table = interop::ScanTable(session, host.Table());
    session.RegisterQuery("t", table);
    for (int run = 0; run < 3; ++run) {
      CHECK(Number(session.Sql("SELECT sum(twice)::BIGINT AS s FROM t").Collect()) == rows * (rows - 1));
      CHECK((host.asked == std::vector<size_t>{1}));
      CHECK(Number(session.Sql("SELECT sum(id)::BIGINT AS s FROM t WHERE text = 'text 77'").Collect()) == 77);
      CHECK((host.asked == std::vector<size_t>{2, 0}));
    }
    const auto before = host.opened.load();
    CHECK(Number(session.Sql("SELECT count(*) AS n FROM t").Collect()) == rows);
    CHECK(host.opened == before);  // It says how many rows it has.
    // Neither do these need a column.
    for (const bool passes : {true, false}) {
      CHECK(Number(table.Filter(Lit(passes)).Select({CountRows().Alias("n")}).Collect()) == (passes ? rows : 0));
      CHECK(Number(session.Sql(std::string("SELECT count(*) AS n FROM t WHERE ") + (passes ? "true" : "false")).Collect()) == (passes ? rows : 0));
      CHECK(table.Filter(Lit(passes)).Select({Lit(int64_t{7}).Alias("x")}).Collect().num_rows() == (passes ? host.rows : 0));
    }
    CHECK(host.opened == before);
    const auto all = table.Collect();
    int64_t next = 0;
    for (const auto& batch : all.batches()) {
      const auto& id = detail::Columns(batch)[0];
      for (uint64_t row = 0; row < batch.num_rows(); ++row) CHECK(reinterpret_cast<const int64_t*>(id.values.data())[id.offset + row] == next++);
    }
    CHECK(next == rows);
  }
}

// The planner sees the same rows as of a registered table, whatever the batches are. Otherwise the two can get different plans.
void ThePlannerSeesTheSameRows(const std::shared_ptr<Runtime>& runtime) {
  Session session(runtime, 256 << 20);
  // The rows of each piece.
  const auto seen = [](const Query& query, std::span<const uint64_t> begins, uint64_t rows) {
    std::vector<std::vector<int64_t>> out;
    CHECK(detail::VisitSomeRows(*detail::QueryAccess::Data(query).input, {true, false, false}, begins, rows,
                                [&](size_t piece, std::span<const detail::Column> columns, uint64_t row, uint64_t count) {
      const auto* ids = reinterpret_cast<const int64_t*>(columns[0].values.data()) + columns[0].offset + row;
      out.resize(piece + 1);
      out[piece].insert(out[piece].end(), ids, ids + count);
    }));
    return out;
  };
  for (const auto& sizes : std::vector<std::vector<uint64_t>>{{5000}, {1}, {0, 7, 0, 3}, {1000, 1, 2000, 0, 15, 984}, std::vector<uint64_t>(40, 101), std::vector<uint64_t>(300, 5)}) {
    Host host(session, sizes);
    const auto registered = session.FromTable(host.Registered());
    for (const uint64_t rows : {1, 16, 128}) {
      std::vector<uint64_t> begins;
      for (uint64_t piece = 0; piece < 64; ++piece) begins.push_back(host.rows * piece / 64);
      const auto want = seen(registered, begins, rows);
      CHECK(want.size() == 64);
      for (size_t piece = 0; piece < 64; ++piece) {
        CHECK(want[piece].size() == std::min(rows, host.rows - begins[piece]));
        for (size_t i = 0; i < want[piece].size(); ++i) CHECK(want[piece][i] == static_cast<int64_t>(begins[piece] + i));
      }
      for (const bool pieces : {false, true}) {
        host.gives_pieces = pieces;
        CHECK(seen(interop::ScanTable(session, host.Table()), begins, rows) == want);
      }
    }
  }
}

// Long texts are much work, also in a table of the application, where only a few rows tell how long they are.
void TextsCountAsWork(const std::shared_ptr<Runtime>& runtime) {
  Session session(runtime);
  for (const bool pieces : {false, true}) {
    Host host(session, {3000, 1, 5000});
    host.gives_pieces = pieces;
    session.RegisterQuery("t", interop::ScanTable(session, host.Table()));
    session.Execute("CREATE OR REPLACE TABLE own AS SELECT * FROM t");
    const auto seconds = [&](const std::string& sql) { return detail::EstimateWork(detail::QueryAccess::Data(session.Sql(sql)))->seconds; };
    for (const std::string sql : {"SELECT text, count(*) FROM # GROUP BY text", "SELECT count(*) FROM # WHERE text LIKE '%9%'"}) {
      const auto of = [&](const std::string& table) { return seconds(std::string(sql).replace(sql.find('#'), 1, table)); };
      CHECK(of("t") > 0 && std::abs(of("t") - of("own")) < 0.05 * of("own"));
    }
    CHECK(seconds("SELECT text, count(*) FROM t GROUP BY text") > 1.05 * seconds("SELECT id, count(*) FROM t GROUP BY id"));
  }
}

void Failures(const std::shared_ptr<Runtime>& runtime) {
  Session session(runtime, 256 << 20);
  const auto error = [](const Query& query) {
    try {
      (void)query.Collect();
    } catch (const EngineError& e) {
      return std::string(e.what());
    }
    return std::string();
  };
  Host host(session, {50'000, 50'000});
  const auto sum = [&] {
    session.RegisterQuery("t", interop::ScanTable(session, host.Table()));
    return session.Sql("SELECT sum(id) AS s FROM t");
  };
  host.wrong_rows = 1;
  CHECK(error(sum()).find("another number of rows") != std::string::npos);
  host.wrong_rows = 0;
  host.fails = true;
  for (int run = 0; run < 50; ++run) {
    const auto before = host.opened.load();
    CHECK(error(sum()) == "the host has no table");
    CHECK(host.opened == before + 1);  // No other thread asks again.
  }
  host.fails = false;
  CHECK(error(sum()).empty());
  // The application hands over texts where the plan has numbers.
  auto changed = std::make_shared<interop::TableInMemory>(*host.Table());
  changed->open = [open = changed->open](std::span<const size_t>) { return open(std::vector<size_t>{2}); };
  changed->look = [look = changed->look](std::span<const size_t>, std::span<const uint64_t> begins, uint64_t rows) { return look(std::vector<size_t>{2}, begins, rows); };
  session.RegisterQuery("t", interop::ScanTable(session, changed));
  CHECK(error(session.Sql("SELECT sum(id) AS s FROM t")).find("column id was int64 and is ") != std::string::npos);
  CHECK(!detail::VisitSomeRows(*detail::QueryAccess::Data(interop::ScanTable(session, changed)).input, {true, false, false}, std::vector<uint64_t>{0}, 16,
                               [](size_t, std::span<const detail::Column>, uint64_t, uint64_t) {}));
  // A LIMIT ends the query while other threads still read.
  for (int run = 0; run < 20; ++run) CHECK(interop::ScanTable(session, host.Table()).Limit(3).Collect().num_rows() == 3);
}
// A grouping looks at a few rows first (group_look.h). It asks the application for the columns of its filter, and only if that leaves
// enough rows, also for those of its keys. It can do without.
void AGroupingLooksAtItsKeys(const std::shared_ptr<Runtime>& runtime) {
  Session session(runtime, 400 << 20);  // Without a directory, two steps want to have enough in half of it.
  Host short_host(session, {3000, 5000}), long_host(session, {3000, 5000}, 2000), longer_host(session, {3000, 5000}, 5000);
  const auto before = detail::RowsForGroupLook().exchange(4000);
  using Looks = std::vector<std::vector<size_t>>;
  const auto run = [&](const std::string& where, bool gives, uint64_t rows, int64_t groupings, Host* host = nullptr, const std::string& key = "text") {
    auto table = std::make_shared<interop::TableInMemory>(*(host ? host : &short_host)->Table());
    Looks looks;
    table->look = [&, look = table->look](std::span<const size_t> columns, std::span<const uint64_t> begins, uint64_t rows) {
      looks.emplace_back(columns.begin(), columns.end());
      return gives ? look(columns, begins, rows) : nullptr;
    };
    session.RegisterQuery("t", interop::ScanTable(session, table));
    const auto result = session.Sql("SELECT " + key + " AS k, count(DISTINCT id) AS ids, count(*) AS n FROM t " + where + " GROUP BY 1").Collect({.profile = true});
    CHECK(result.num_rows() == rows && std::ranges::count(result.profile()->operators, "GroupBy", &OperatorProfile::name) == groupings);
    return looks;
  };
  CHECK((run("", true, 8000, 2) == Looks{{2}, {2}}));
  CHECK((run("WHERE twice >= 0", true, 8000, 2) == Looks{{1}, {1, 2}, {1, 2}}));
  CHECK((run("WHERE twice < 100", true, 50, 1) == Looks{{1}}));
  CHECK((run("WHERE text >= ''", true, 8000, 2) == Looks{{2}, {2}, {2}}));
  CHECK((run("WHERE twice >= 0", false, 8000, 1) == Looks{{1}}));
  // Only the rows tell how long the texts are, and those that it has not seen can be longer. So it counts them twice: 40 MB fit into half of the limit
  // beside 134 MB for the tables, and 100 MB do not. Then it looks once more, all around the table, and finds that one step needs more.
  CHECK((run("", true, 8000, 2, &long_host) == Looks{{2}, {2}}) && (run("", true, 8000, 2, &longer_host) == Looks{{2}, {2}, {2}, {2}}));
  // A part of a text is no longer than all of it, but any other expression can be.
  CHECK((run("", true, 8000, 2, nullptr, "substr(text, 1, 20)") == Looks{{2}, {2}}) && (run("", true, 8000, 1, nullptr, "text || ''") == Looks{{2}, {2}}));
  detail::RowsForGroupLook() = before;
}

struct DictTableFixture {
  struct Chunk {
    std::vector<int64_t> ids;
    std::vector<int32_t> codes;
    std::vector<uint8_t> validity;
    const void* id_bufs[2] = {nullptr, nullptr};
    const void* key_bufs[2] = {nullptr, nullptr};
    const void* root_bufs[1] = {nullptr};
    ArrowArray id_arr{}, key_arr{}, dict_arr{}, root_arr{};
    ArrowArray* children[2] = {&id_arr, &key_arr};
  };

  std::vector<int32_t> dict_offsets;
  std::string dict_bytes;
  std::vector<uint8_t> dict_validity;
  bool has_dict_nulls = false;
  int64_t dict_len = 0;
  const void* dict_bufs[3] = {nullptr, nullptr, nullptr};
  std::vector<std::unique_ptr<Chunk>> chunks;
  uint64_t total_rows = 0;

  ArrowSchema dict_schema{"u", "", nullptr, ARROW_FLAG_NULLABLE, 0, nullptr, nullptr, DropSchema, nullptr};
  ArrowSchema id_schema{"l", "id", nullptr, ARROW_FLAG_NULLABLE, 0, nullptr, nullptr, DropSchema, nullptr};
  ArrowSchema key_schema{"i", "k", nullptr, ARROW_FLAG_NULLABLE, 0, nullptr, &dict_schema, DropSchema, nullptr};
  ArrowSchema* field_ptrs[2] = {&id_schema, &key_schema};
  ArrowSchema root_schema{"+s", "", nullptr, 0, 2, field_ptrs, nullptr, DropSchema, nullptr};

  static void DropArray(ArrowArray* a) { a->release = nullptr; }
  static void DropSchema(ArrowSchema* s) { s->release = nullptr; }

  void SetDictionary(const std::vector<std::optional<std::string>>& entries) {
    dict_offsets.clear();
    dict_bytes.clear();
    dict_validity.assign((entries.size() + 7) / 8, 0);
    has_dict_nulls = false;
    dict_offsets.push_back(0);
    for (size_t i = 0; i < entries.size(); ++i) {
      if (entries[i].has_value()) {
        dict_bytes.append(*entries[i]);
        dict_validity[i / 8] |= static_cast<uint8_t>(1u << (i % 8));
      } else {
        has_dict_nulls = true;
      }
      dict_offsets.push_back(static_cast<int32_t>(dict_bytes.size()));
    }
    dict_len = static_cast<int64_t>(entries.size());
    dict_bufs[0] = has_dict_nulls ? dict_validity.data() : nullptr;
    dict_bufs[1] = dict_offsets.data();
    dict_bufs[2] = dict_bytes.empty() ? "" : dict_bytes.data();
  }

  void AddChunk(std::vector<int64_t> ids, std::vector<int32_t> codes, std::vector<uint8_t> validity = {}) {
    auto c = std::make_unique<Chunk>();
    const int64_t n = static_cast<int64_t>(ids.size());
    c->ids = std::move(ids);
    c->codes = std::move(codes);
    c->validity = std::move(validity);
    total_rows += static_cast<uint64_t>(n);
    chunks.push_back(std::move(c));
  }

  std::shared_ptr<const interop::TableInMemory> Table() {
    for (auto& c : chunks) {
      const int64_t n = static_cast<int64_t>(c->ids.size());
      c->id_bufs[1] = c->ids.data();
      c->key_bufs[0] = c->validity.empty() ? nullptr : c->validity.data();
      c->key_bufs[1] = c->codes.data();
      c->dict_arr = ArrowArray{dict_len, has_dict_nulls ? -1 : 0, 0, 3, 0, dict_bufs, nullptr, nullptr, DropArray, nullptr};
      c->id_arr = ArrowArray{n, 0, 0, 2, 0, c->id_bufs, nullptr, nullptr, DropArray, nullptr};
      c->key_arr = ArrowArray{n, c->validity.empty() ? 0 : -1, 0, 2, 0, c->key_bufs, nullptr, &c->dict_arr, DropArray, nullptr};
      c->root_arr = ArrowArray{n, 0, 0, 1, 2, c->root_bufs, c->children, nullptr, DropArray, nullptr};
    }
    auto table = std::make_shared<interop::TableInMemory>();
    table->schema = {{Field{"id", Type::Int64, true, {}}, Field{"k", Type::Utf8, true, {}}}, {}};
    table->rows = total_rows;
    table->open = [this](std::span<const size_t> columns) {
      auto out = std::make_shared<interop::ForeignBatches>();
      out->places = {columns.begin(), columns.end()};
      out->schema.value = root_schema;
      for (const auto& c : chunks) out->arrays.push_back(c->root_arr);
      return out;
    };
    table->look = [this](std::span<const size_t> columns, std::span<const uint64_t>, uint64_t) {
      auto out = std::make_shared<interop::ForeignBatches>();
      out->places = {columns.begin(), columns.end()};
      out->schema.value = root_schema;
      for (const auto& c : chunks) out->arrays.push_back(c->root_arr);
      return out;
    };
    return table;
  }
};

// To find the least and the greatest text of each group, the entries of a dictionary are put in order. No row has the last two here, so nobody has seen
// that they lead out of the texts.
void ExtremesBesideDamagedEntries(const std::shared_ptr<Runtime>& runtime) {
  for (const int32_t end : {23, 1 << 30, -(1 << 30), 3}) {
    DictTableFixture fix;
    fix.SetDictionary({"abcdefgh-2", "abcdefgh-10", "zz", "yy"});
    CHECK(fix.dict_offsets[3] == 23);
    fix.dict_offsets[3] = end;
    std::vector<int64_t> ids(400);
    std::vector<int32_t> codes(ids.size());
    for (size_t r = 0; r < ids.size(); ++r) ids[r] = static_cast<int64_t>(r), codes[r] = static_cast<int32_t>(r / 5 % 2);
    fix.AddChunk(std::move(ids), std::move(codes));
    Session session(runtime, 256 << 20);
    session.RegisterQuery("d", interop::ScanTable(session, fix.Table()));
    CHECK(Number(session.Sql("SELECT count(*) AS n FROM (SELECT id % 5 AS g, min(k) AS a, max(k) AS b FROM d GROUP BY g) AS q WHERE a = 'abcdefgh-10' AND b = 'abcdefgh-2'").Collect()) == 5);
  }
}

void DictionaryPredicatesAndHydration(const std::shared_ptr<Runtime>& runtime) {
  Session session(runtime, 256 << 20);
  // 1. Multi-block parallel dictionary bitset (>4096 entries) with row nulls, dict nulls, duplicates, and byte lengths.
  {
    DictTableFixture fix;
    constexpr int kDict = 5000;
    std::vector<std::optional<std::string>> entries;
    entries.reserve(kDict);
    for (int i = 0; i < kDict; ++i) {
      if (i % 500 == 0) entries.push_back(std::nullopt);
      else if (i % 250 == 1) entries.push_back("");
      else if (i % 100 == 2) entries.push_back("match_alpha");  // Duplicate entries across dictionary.
      else if (i % 100 == 3) entries.push_back("UPPER_BETA_" + std::to_string(i));
      else entries.push_back("item_" + std::to_string(i));
    }
    fix.SetDictionary(entries);
    int64_t expected_like = 0, expected_ilike = 0, expected_eq = 0, expected_ne_empty = 0;
    int64_t expected_null = 0, expected_not_null = 0, expected_sel_like = 0, expected_len_sum = 0, expected_like_len_sum = 0;
    for (int c = 0; c < 4; ++c) {
      constexpr int kChunk = 5000;
      std::vector<int64_t> ids(kChunk);
      std::vector<int32_t> codes(kChunk);
      std::vector<uint8_t> valid((kChunk + 7) / 8, 0);
      for (int r = 0; r < kChunk; ++r) {
        const int64_t id = static_cast<int64_t>(c) * kChunk + r;
        ids[r] = id;
        const int code = static_cast<int>((id * 37) % kDict);
        codes[r] = code;
        const bool row_present = (id % 19) != 0;
        if (row_present) valid[r / 8] |= static_cast<uint8_t>(1u << (r % 8));
        const bool present = row_present && entries[code].has_value();
        if (!present) {
          ++expected_null;
          continue;
        }
        ++expected_not_null;
        const std::string& s = *entries[code];
        expected_len_sum += static_cast<int64_t>(s.size());
        const bool is_like = s.find("alpha") != std::string::npos;
        if (is_like) {
          ++expected_like;
          expected_like_len_sum += static_cast<int64_t>(s.size());
          if (id < 100) ++expected_sel_like;
        }
        if (s.find("BETA") != std::string::npos) ++expected_ilike;
        if (s == "match_alpha") ++expected_eq;
        if (!s.empty()) ++expected_ne_empty;
      }
      fix.AddChunk(std::move(ids), std::move(codes), std::move(valid));
    }
    session.RegisterQuery("d", interop::ScanTable(session, fix.Table()));
    CHECK(Number(session.Sql("SELECT count(*) AS n FROM d WHERE k LIKE '%alpha%'").Collect()) == expected_like);
    CHECK(Number(session.Sql("SELECT count(*) AS n FROM d WHERE k ILIKE '%beta%'").Collect()) == expected_ilike);
    CHECK(Number(session.Sql("SELECT count(*) AS n FROM d WHERE REGEXP_MATCHES(k, 'alpha|BETA')").Collect()) ==
          expected_like + expected_ilike);
    CHECK(Number(session.Sql("SELECT count(*) AS n FROM d WHERE k = 'match_alpha'").Collect()) == expected_eq);
    CHECK(Number(session.Sql("SELECT count(*) AS n FROM d WHERE k <> ''").Collect()) == expected_ne_empty);
    CHECK(Number(session.Sql("SELECT count(*) AS n FROM d WHERE k IS NULL").Collect()) == expected_null);
    CHECK(Number(session.Sql("SELECT count(*) AS n FROM d WHERE k IS NOT NULL").Collect()) == expected_not_null);
    CHECK(Number(session.Sql("SELECT count(*) AS n FROM d WHERE id < 100 AND k LIKE '%alpha%'").Collect()) == expected_sel_like);
    CHECK(Number(session.Sql("SELECT count(*) AS n FROM d WHERE id >= 0 AND k LIKE '%alpha%'").Collect()) == expected_like);
    CHECK(Number(session.Sql("SELECT sum(octet_length(k))::BIGINT AS s FROM d").Collect()) == expected_len_sum);
    CHECK(Number(session.Sql("SELECT sum(octet_length(k))::BIGINT AS s FROM d WHERE k LIKE '%alpha%'").Collect()) ==
          expected_like_len_sum);
    // Selective hydration for both filtered and late outputs.
    CHECK(session.Sql("SELECT id, k FROM d WHERE id = 7").Collect().num_rows() == 1);
    CHECK(Number(session.Sql("SELECT count(*) AS n FROM (SELECT k, count(*) AS c FROM d WHERE k LIKE '%alpha%' GROUP BY k) x").Collect()) == 1);
  }

  // 2. Shared dictionary whose expanded text exceeds 32-bit offsets (>2 GiB): filtering, byte length, and selective
  // hydration must all succeed without flattening the full column.
  {
    DictTableFixture fix;
    const std::string big_a(32768, 'a');
    const std::string big_b = std::string(16380, 'b') + "needle" + std::string(16382, 'b');
    fix.SetDictionary({big_a, big_b});
    for (int c = 0; c < 2; ++c) {
      constexpr int kChunk = 35000;
      std::vector<int64_t> ids(kChunk);
      std::vector<int32_t> codes(kChunk);
      for (int r = 0; r < kChunk; ++r) {
        const int64_t id = static_cast<int64_t>(c) * kChunk + r;
        ids[r] = id;
        codes[r] = (id % 7000 == 0) ? 1 : 0;  // 10 matching rows out of 70,000.
      }
      fix.AddChunk(std::move(ids), std::move(codes));
    }
    session.RegisterQuery("huge", interop::ScanTable(session, fix.Table()));
    CHECK(Number(session.Sql("SELECT count(*) AS n FROM huge WHERE k LIKE '%needle%'").Collect()) == 10);
    CHECK(Number(session.Sql("SELECT sum(octet_length(k))::BIGINT AS s FROM huge").Collect()) == int64_t{70000} * 32768);
    // Collect the filtered row directly so the planner does not prune k; verifies late selective hydration.
    const auto one = session.Sql("SELECT id, k FROM huge WHERE id = 5").Collect();
    CHECK(one.num_rows() == 1);
    CHECK(Number(one, 0) == 5);
    {
      const auto& col = detail::Columns(one.batches().front())[1];
      const auto* offsets = reinterpret_cast<const int32_t*>(col.offsets.data());
      const std::string_view got(reinterpret_cast<const char*>(col.values.data()) + offsets[col.offset],
                                   static_cast<size_t>(offsets[col.offset + 1] - offsets[col.offset]));
      CHECK(got == big_a);
    }
    CHECK(session.Sql("SELECT id, k FROM huge WHERE k LIKE '%needle%'").Collect().num_rows() == 10);
  }

  // 3. Throwing predicate (CAST): unreferenced invalid entry must not fail; deferred error must respect other filters.
  {
    DictTableFixture fix;
    fix.SetDictionary({"10", "20", "30", "not_a_number"});
    for (int c = 0; c < 2; ++c) {
      std::vector<int64_t> ids(50);
      std::vector<int32_t> codes(50);
      for (int i = 0; i < 50; ++i) {
        const int row = c * 50 + i;
        ids[i] = row;
        codes[i] = row % 3;  // Entry 3 ("not_a_number") is never referenced.
      }
      fix.AddChunk(std::move(ids), std::move(codes));
    }
    session.RegisterQuery("cast_unused", interop::ScanTable(session, fix.Table()));
    CHECK(Number(session.Sql("SELECT count(*) AS n FROM cast_unused WHERE CAST(k AS BIGINT) > 15").Collect()) == 66);

    // Reference entry 3 only on id = 0.
    DictTableFixture fix_bad;
    fix_bad.SetDictionary({"10", "20", "30", "not_a_number"});
    for (int c = 0; c < 2; ++c) {
      std::vector<int64_t> ids(50);
      std::vector<int32_t> codes(50);
      for (int i = 0; i < 50; ++i) {
        const int row = c * 50 + i;
        ids[i] = row;
        codes[i] = row == 0 ? 3 : row % 3;
      }
      fix_bad.AddChunk(std::move(ids), std::move(codes));
    }
    session.RegisterQuery("cast_defer", interop::ScanTable(session, fix_bad.Table()));
    CHECK(Number(session.Sql("SELECT count(*) AS n FROM cast_defer WHERE CAST(k AS BIGINT) > 15 AND id > 0").Collect()) == 66);
    CHECK(Number(session.Sql("SELECT count(*) AS n FROM cast_defer WHERE id > 0 AND CAST(k AS BIGINT) > 15").Collect()) == 66);
    bool failed = false;
    try {
      (void)session.Sql("SELECT count(*) AS n FROM cast_defer WHERE CAST(k AS BIGINT) > 15 AND id >= 0").Collect();
    } catch (const EngineError& e) {
      failed = e.code() == ErrorCode::Invalid;
    }
    CHECK(failed);
  }

  // 4. Falling offset in an unreferenced dictionary entry: two chunks share the dictionary so DictFilterCache is
  // populated and its !Ascends() guard falls back to lazy evaluation safely.
  {
    DictTableFixture fix;
    fix.SetDictionary({"good_one", "other", "good_two", "unused_bad", "tail"});
    fix.dict_offsets[4] = fix.dict_offsets[3] - 1;  // Falling offset on unreferenced entry 3; end offset stays valid.
    for (int c = 0; c < 2; ++c) {
      std::vector<int64_t> ids(100);
      std::vector<int32_t> codes(100);
      for (int i = 0; i < 100; ++i) {
        const int row = c * 100 + i;
        ids[i] = row;
        codes[i] = row % 3;  // Never references entry 3 or 4.
      }
      fix.AddChunk(std::move(ids), std::move(codes));
    }
    session.RegisterQuery("bad_unused", interop::ScanTable(session, fix.Table()));
    CHECK(Number(session.Sql("SELECT count(*) AS n FROM bad_unused WHERE k LIKE '%good%'").Collect()) == 133);
  }

  // 5. Small fixture that deterministically refuses DictFilterCache allocation and verifies bounded-block lazy
  // evaluation and deferred-error recovery row-for-row against an identical plain UTF-8 column.
  {
    struct DictFilterHooksGuard {
      uint64_t cap, bytes;
      size_t rows;
      DictFilterHooksGuard(uint64_t cap_in, size_t rows_in, uint64_t bytes_in)
          : cap(interop::DictFilterHooks().cache_budget_cap.exchange(cap_in)),
            bytes(interop::DictFilterHooks().lazy_block_bytes.exchange(bytes_in)),
            rows(interop::DictFilterHooks().lazy_block_rows.exchange(rows_in)) {
        ResetCounters();
      }
      ~DictFilterHooksGuard() {
        auto& h = interop::DictFilterHooks();
        h.cache_budget_cap.store(cap);
        h.lazy_block_rows.store(rows);
        h.lazy_block_bytes.store(bytes);
      }
      static void ResetCounters() {
        auto& h = interop::DictFilterHooks();
        h.cache_refusals.store(0);
        h.lazy_blocks.store(0);
        h.error_recovery_blocks.store(0);
      }
    };

    const auto read_id_text = [](const Table& table) {
      std::vector<std::pair<int64_t, std::optional<std::string>>> rows;
      for (const auto& batch : table.batches()) {
        const auto cols = detail::Columns(batch);
        const auto* ids = reinterpret_cast<const int64_t*>(cols[0].values.data()) + cols[0].offset;
        const auto& k = cols[1];
        const auto* offsets = reinterpret_cast<const int32_t*>(k.offsets.data());
        const auto* validity = k.validity.size() ? reinterpret_cast<const uint8_t*>(k.validity.data()) : nullptr;
        const auto* data = reinterpret_cast<const char*>(k.values.data());
        for (uint64_t r = 0; r < batch.num_rows(); ++r) {
          const size_t idx = static_cast<size_t>(k.offset + r);
          if (validity && ((validity[idx / 8] >> (idx % 8)) & 1u) == 0) {
            rows.emplace_back(ids[r], std::nullopt);
          } else {
            rows.emplace_back(ids[r], std::string(data + offsets[idx], static_cast<size_t>(offsets[idx + 1] - offsets[idx])));
          }
        }
      }
      return rows;
    };

    constexpr int kDict = 256;       // 4 bitset words = 32 bytes; cache requires 4x headroom = 128 bytes.
    constexpr int kChunks = 4;
    constexpr int kChunkRows = 160;  // 640 rows >= 256 entries so DictFilterCache is eligible.
    constexpr int64_t kBadRowId = 200;
    std::vector<std::optional<std::string>> entries;
    entries.reserve(kDict);
    for (int i = 0; i < kDict; ++i) {
      if (i % 64 == 0) entries.push_back(std::nullopt);
      else if (i % 32 == 1) entries.push_back("");
      else if (i % 16 == 2) entries.push_back("hit_dup");
      else if (i % 10 == 3) entries.push_back("hit_" + std::to_string(i));
      else entries.push_back("miss_" + std::to_string(i));
    }

    // Build shared dictionary buffers.
    std::vector<int32_t> dict_offsets{0};
    std::string dict_bytes;
    std::vector<uint8_t> dict_validity((kDict + 7) / 8, 0);
    for (int i = 0; i < kDict; ++i) {
      if (entries[i].has_value()) {
        dict_bytes.append(*entries[i]);
        dict_validity[i / 8] |= static_cast<uint8_t>(1u << (i % 8));
      }
      dict_offsets.push_back(static_cast<int32_t>(dict_bytes.size()));
    }
    const void* dict_bufs[3] = {dict_validity.data(), dict_offsets.data(), dict_bytes.data()};

    struct PairChunk {
      std::vector<int64_t> ids;
      std::vector<int32_t> codes;
      std::vector<uint8_t> code_valid;
      std::vector<int32_t> plain_offsets;
      std::string plain_bytes;
      std::vector<uint8_t> plain_valid;
      std::vector<int32_t> v_offsets;
      std::string v_bytes;
      const void* id_bufs[2] = {nullptr, nullptr};
      const void* code_bufs[2] = {nullptr, nullptr};
      const void* plain_bufs[3] = {nullptr, nullptr, nullptr};
      const void* v_bufs[3] = {nullptr, nullptr, nullptr};
      const void* root_bufs[1] = {nullptr};
      ArrowArray dict_arr{}, id_arr{}, code_arr{}, plain_arr{}, v_arr{}, dict_root{}, plain_root{};
      ArrowArray* dict_children[3] = {&id_arr, &code_arr, &v_arr};
      ArrowArray* plain_children[3] = {&id_arr, &plain_arr, &v_arr};
    };

    auto drop_a = [](ArrowArray* a) { a->release = nullptr; };
    auto drop_s = [](ArrowSchema* s) { s->release = nullptr; };
    std::vector<std::unique_ptr<PairChunk>> chunks;
    for (int c = 0; c < kChunks; ++c) {
      auto ch = std::make_unique<PairChunk>();
      ch->ids.resize(kChunkRows);
      ch->codes.resize(kChunkRows);
      ch->code_valid.assign((kChunkRows + 7) / 8, 0);
      ch->plain_valid.assign((kChunkRows + 7) / 8, 0);
      ch->plain_offsets.push_back(0);
      ch->v_offsets.push_back(0);
      for (int r = 0; r < kChunkRows; ++r) {
        const int64_t id = static_cast<int64_t>(c) * kChunkRows + r;
        const int code = static_cast<int>((id * 37) % kDict);
        const bool row_valid = (id % 23) != 0;
        ch->ids[r] = id;
        ch->codes[r] = code;
        if (row_valid) ch->code_valid[r / 8] |= static_cast<uint8_t>(1u << (r % 8));
        if (row_valid && entries[code].has_value()) {
          ch->plain_bytes.append(*entries[code]);
          ch->plain_valid[r / 8] |= static_cast<uint8_t>(1u << (r % 8));
        }
        ch->plain_offsets.push_back(static_cast<int32_t>(ch->plain_bytes.size()));
        if (id == kBadRowId) {
          CHECK(row_valid && entries[code].has_value() && entries[code]->starts_with("miss_"));
          ch->v_bytes.append("bad");
        } else {
          ch->v_bytes.append(std::to_string(10 + (id % 5)));
        }
        ch->v_offsets.push_back(static_cast<int32_t>(ch->v_bytes.size()));
      }
      ch->id_bufs[1] = ch->ids.data();
      ch->code_bufs[0] = ch->code_valid.data();
      ch->code_bufs[1] = ch->codes.data();
      ch->plain_bufs[0] = ch->plain_valid.data();
      ch->plain_bufs[1] = ch->plain_offsets.data();
      ch->plain_bufs[2] = ch->plain_bytes.data();
      ch->v_bufs[1] = ch->v_offsets.data();
      ch->v_bufs[2] = ch->v_bytes.data();
      ch->dict_arr = ArrowArray{kDict, -1, 0, 3, 0, dict_bufs, nullptr, nullptr, drop_a, nullptr};
      ch->id_arr = ArrowArray{kChunkRows, 0, 0, 2, 0, ch->id_bufs, nullptr, nullptr, drop_a, nullptr};
      ch->code_arr = ArrowArray{kChunkRows, -1, 0, 2, 0, ch->code_bufs, nullptr, &ch->dict_arr, drop_a, nullptr};
      ch->plain_arr = ArrowArray{kChunkRows, -1, 0, 3, 0, ch->plain_bufs, nullptr, nullptr, drop_a, nullptr};
      ch->v_arr = ArrowArray{kChunkRows, 0, 0, 3, 0, ch->v_bufs, nullptr, nullptr, drop_a, nullptr};
      ch->dict_root = ArrowArray{kChunkRows, 0, 0, 1, 3, ch->root_bufs, ch->dict_children, nullptr, drop_a, nullptr};
      ch->plain_root = ArrowArray{kChunkRows, 0, 0, 1, 3, ch->root_bufs, ch->plain_children, nullptr, drop_a, nullptr};
      chunks.push_back(std::move(ch));
    }

    ArrowSchema ds{"u", "", nullptr, ARROW_FLAG_NULLABLE, 0, nullptr, nullptr, drop_s, nullptr};
    ArrowSchema id_s{"l", "id", nullptr, ARROW_FLAG_NULLABLE, 0, nullptr, nullptr, drop_s, nullptr};
    ArrowSchema kd_s{"i", "k", nullptr, ARROW_FLAG_NULLABLE, 0, nullptr, &ds, drop_s, nullptr};
    ArrowSchema kp_s{"u", "k", nullptr, ARROW_FLAG_NULLABLE, 0, nullptr, nullptr, drop_s, nullptr};
    ArrowSchema v_s{"u", "v", nullptr, ARROW_FLAG_NULLABLE, 0, nullptr, nullptr, drop_s, nullptr};
    ArrowSchema* dict_fields[3] = {&id_s, &kd_s, &v_s};
    ArrowSchema* plain_fields[3] = {&id_s, &kp_s, &v_s};
    ArrowSchema dict_root_s{"+s", "", nullptr, 0, 3, dict_fields, nullptr, drop_s, nullptr};
    ArrowSchema plain_root_s{"+s", "", nullptr, 0, 3, plain_fields, nullptr, drop_s, nullptr};

    const Schema pair_schema{{Field{"id", Type::Int64, true, {}}, Field{"k", Type::Utf8, true, {}}, Field{"v", Type::Utf8, true, {}}}, {}};
    auto make_table = [&](bool dictionary) {
      auto t = std::make_shared<interop::TableInMemory>();
      t->schema = pair_schema;
      t->rows = static_cast<uint64_t>(kChunks * kChunkRows);
      t->open = [&, dictionary](std::span<const size_t> cols) {
        auto out = std::make_shared<interop::ForeignBatches>();
        out->places = {cols.begin(), cols.end()};
        out->schema.value = dictionary ? dict_root_s : plain_root_s;
        for (const auto& ch : chunks) out->arrays.push_back(dictionary ? ch->dict_root : ch->plain_root);
        return out;
      };
      t->look = [open = t->open](std::span<const size_t> cols, std::span<const uint64_t>, uint64_t) { return open(cols); };
      return t;
    };

    Session tight(runtime, 512 << 10);
    tight.RegisterQuery("tight_d", interop::ScanTable(tight, make_table(true)));
    tight.RegisterQuery("tight_p", interop::ScanTable(tight, make_table(false)));

    {
      // Cap available budget at 127 bytes (one byte below 4 * 32 = 128 bytes) so EnsureReady deterministically refuses.
      DictFilterHooksGuard guard(127, 16, 256);

      // Single predicate (all == true): cache refuses and bounded-block lazy path matches plain column row-for-row.
      const auto plain_hit = read_id_text(tight.Sql("SELECT id, k FROM tight_p WHERE k LIKE 'hit_%' ORDER BY id").Collect());
      CHECK(!plain_hit.empty());
      DictFilterHooksGuard::ResetCounters();
      const auto dict_hit = read_id_text(tight.Sql("SELECT id, k FROM tight_d WHERE k LIKE 'hit_%' ORDER BY id").Collect());
      CHECK(interop::DictFilterHooks().cache_refusals.load() > 0);
      CHECK(interop::DictFilterHooks().lazy_blocks.load() > 1);
      CHECK(dict_hit == plain_hit);

      // Two predicates (all == false): cache refuses on the second predicate and lazy selection matches plain column.
      const auto plain_two = read_id_text(tight.Sql("SELECT id, k FROM tight_p WHERE id % 3 <> 0 AND k LIKE 'hit_%' ORDER BY id").Collect());
      CHECK(!plain_two.empty());
      DictFilterHooksGuard::ResetCounters();
      const auto dict_two = read_id_text(tight.Sql("SELECT id, k FROM tight_d WHERE id % 3 <> 0 AND k LIKE 'hit_%' ORDER BY id").Collect());
      CHECK(interop::DictFilterHooks().cache_refusals.load() > 0);
      CHECK(interop::DictFilterHooks().lazy_blocks.load() > 1);
      CHECK(dict_two == plain_two);

      // Condition that fails on one rejected row (id == 200 has v == "bad" and k == "miss_..."):
      // bounded-block error recovery suppresses the rejected-row error and matches plain column row-for-row.
      const auto plain_defer =
          read_id_text(tight.Sql("SELECT id, k FROM tight_p WHERE CAST(v AS BIGINT) > 0 AND k LIKE 'hit_%' ORDER BY id").Collect());
      CHECK(plain_defer == plain_hit);
      DictFilterHooksGuard::ResetCounters();
      const auto dict_defer =
          read_id_text(tight.Sql("SELECT id, k FROM tight_d WHERE CAST(v AS BIGINT) > 0 AND k LIKE 'hit_%' ORDER BY id").Collect());
      CHECK(interop::DictFilterHooks().error_recovery_blocks.load() > 1);
      CHECK(dict_defer == plain_defer);

      // Same failing row surviving the filter (k LIKE 'miss_%') must raise Invalid on both plain and dictionary tables.
      bool plain_failed = false;
      try {
        (void)tight.Sql("SELECT id, k FROM tight_p WHERE CAST(v AS BIGINT) > 0 AND k LIKE 'miss_%' ORDER BY id").Collect();
      } catch (const EngineError& e) {
        plain_failed = e.code() == ErrorCode::Invalid;
      }
      CHECK(plain_failed);
      DictFilterHooksGuard::ResetCounters();
      bool dict_failed = false;
      try {
        (void)tight.Sql("SELECT id, k FROM tight_d WHERE CAST(v AS BIGINT) > 0 AND k LIKE 'miss_%' ORDER BY id").Collect();
      } catch (const EngineError& e) {
        dict_failed = e.code() == ErrorCode::Invalid;
      }
      CHECK(dict_failed);
      CHECK(interop::DictFilterHooks().error_recovery_blocks.load() > 0);
    }

    // Boundary check: at exactly 128 bytes (4 * 32), EnsureReady accepts the cache without refusal.
    {
      DictFilterHooksGuard guard(128, 16, 256);
      const auto plain_hit = read_id_text(tight.Sql("SELECT id, k FROM tight_p WHERE k LIKE 'hit_%' ORDER BY id").Collect());
      const auto dict_hit = read_id_text(tight.Sql("SELECT id, k FROM tight_d WHERE k LIKE 'hit_%' ORDER BY id").Collect());
      CHECK(interop::DictFilterHooks().cache_refusals.load() == 0);
      CHECK(dict_hit == plain_hit);
    }
  }

  // 6. Unfiltered OCTET_LENGTH on LargeUtf8, Binary, and LargeBinary shared dictionaries (>2 GiB expanded)
  // reads lengths directly from offsets without copying string bytes.
  {
    const std::string big(32768, 'x');
    constexpr int64_t kRows = 70000;
    std::vector<int32_t> codes(kRows, 0);
    std::vector<int32_t> off32{0, static_cast<int32_t>(big.size())};
    std::vector<int64_t> off64{0, static_cast<int64_t>(big.size())};
    auto drop_a = [](ArrowArray* a) { a->release = nullptr; };
    auto drop_s = [](ArrowSchema* s) { s->release = nullptr; };
    struct Spec { const char* fmt; Type type; bool large; };
    for (const auto& spec : std::vector<Spec>{{"U", Type::LargeUtf8(), true}, {"z", Type::Binary(), false}, {"Z", Type::LargeBinary(), true}}) {
      const void* dbufs[3] = {nullptr, spec.large ? static_cast<const void*>(off64.data()) : static_cast<const void*>(off32.data()), big.data()};
      const void* kbufs[2] = {nullptr, codes.data()};
      const void* rbufs[1] = {nullptr};
      ArrowSchema ds{spec.fmt, "", nullptr, ARROW_FLAG_NULLABLE, 0, nullptr, nullptr, drop_s, nullptr};
      ArrowSchema ks{"i", "k", nullptr, ARROW_FLAG_NULLABLE, 0, nullptr, &ds, drop_s, nullptr};
      ArrowSchema* fps[1] = {&ks};
      ArrowSchema rs{"+s", "", nullptr, 0, 1, fps, nullptr, drop_s, nullptr};
      ArrowArray da{1, 0, 0, 3, 0, dbufs, nullptr, nullptr, drop_a, nullptr};
      ArrowArray ka{kRows, 0, 0, 2, 0, kbufs, nullptr, &da, drop_a, nullptr};
      ArrowArray* ch[1] = {&ka};
      ArrowArray ra{kRows, 0, 0, 1, 1, rbufs, ch, nullptr, drop_a, nullptr};
      auto table = std::make_shared<interop::TableInMemory>();
      table->schema = {{Field{"k", spec.type, true, {}}}, {}};
      table->rows = kRows;
      table->open = [&](std::span<const size_t> cols) {
        auto out = std::make_shared<interop::ForeignBatches>();
        out->places = {cols.begin(), cols.end()};
        out->schema.value = rs;
        out->arrays.push_back(ra);
        return out;
      };
      table->look = [open = table->open](std::span<const size_t> cols, std::span<const uint64_t>, uint64_t) { return open(cols); };
      Session bounded(runtime, 64 << 20);
      bounded.RegisterQuery("b", interop::ScanTable(bounded, table));
      CHECK(Number(bounded.Sql("SELECT sum(octet_length(k))::BIGINT AS s FROM b").Collect()) == kRows * 32768);
    }
  }

  // 6b. Unfiltered dictionary decode splits by decoded bytes (no 32-bit offset overflow), charges budget_,
  // and evaluates UTF-8 length(k) per dictionary entry without decoding.
  {
    const std::string big(65536, 'a');
    constexpr int64_t kRows = 40000;
    std::vector<int32_t> codes(kRows, 0);
    std::vector<int32_t> off{0, static_cast<int32_t>(big.size())};
    const void* dbufs[3] = {nullptr, off.data(), big.data()};
    const void* kbufs[2] = {nullptr, codes.data()};
    const void* rbufs[1] = {nullptr};
    auto drop_a = [](ArrowArray* a) { a->release = nullptr; };
    auto drop_s = [](ArrowSchema* s) { s->release = nullptr; };
    ArrowSchema ds{"u", "", nullptr, ARROW_FLAG_NULLABLE, 0, nullptr, nullptr, drop_s, nullptr};
    ArrowSchema ks{"i", "k", nullptr, ARROW_FLAG_NULLABLE, 0, nullptr, &ds, drop_s, nullptr};
    ArrowSchema* fps[1] = {&ks};
    ArrowSchema rs{"+s", "", nullptr, 0, 1, fps, nullptr, drop_s, nullptr};
    ArrowArray da{1, 0, 0, 3, 0, dbufs, nullptr, nullptr, drop_a, nullptr};
    ArrowArray ka{kRows, 0, 0, 2, 0, kbufs, nullptr, &da, drop_a, nullptr};
    ArrowArray* ch[1] = {&ka};
    ArrowArray ra{kRows, 0, 0, 1, 1, rbufs, ch, nullptr, drop_a, nullptr};
    auto table = std::make_shared<interop::TableInMemory>();
    table->schema = {{Field{"k", Type::Utf8, true, {}}}, {}};
    table->rows = kRows;
    table->dictionary_columns = {1};
    table->open = [&](std::span<const size_t> cols) {
      auto out = std::make_shared<interop::ForeignBatches>();
      out->places = {cols.begin(), cols.end()};
      out->schema.value = rs;
      out->arrays.push_back(ra);
      return out;
    };
    table->look = [open = table->open](std::span<const size_t> cols, std::span<const uint64_t>, uint64_t) { return open(cols); };
    Session tight(runtime, 8 << 20);
    tight.RegisterQuery("big", interop::ScanTable(tight, table));
    // Stream all 40,000 rows (2.56 GiB expanded) within 8 MiB working memory.
    auto stream = tight.Sql("SELECT k FROM big").Stream();
    uint64_t streamed_rows = 0, batches = 0;
    while (auto batch = stream.Next()) {
      CHECK(batch->num_rows() > 0 && batch->num_rows() <= 4);
      streamed_rows += batch->num_rows();
      ++batches;
    }
    CHECK(streamed_rows == static_cast<uint64_t>(kRows));
    CHECK(batches >= static_cast<uint64_t>(kRows) / 4);
    // Collect exceeds 8 MiB and must raise ResourceLimit (not Invalid / byte offsets overflow).
    bool hit_limit = false;
    try {
      (void)tight.Sql("SELECT k FROM big").Collect();
    } catch (const EngineError& e) {
      hit_limit = e.code() == ErrorCode::ResourceLimit;
    }
    CHECK(hit_limit);
    // The planner looks at a few rows, and would write these texts out for each of them. It does without if that takes too long.
    const auto looks = [&](uint64_t rows) {
      return detail::VisitSomeRows(*detail::QueryAccess::Data(interop::ScanTable(tight, table)).input, {true}, std::vector<uint64_t>{0, 20'000}, rows,
                                   [](size_t, std::span<const detail::Column>, uint64_t, uint64_t) {});
    };
    CHECK(looks(8) && !looks(16));
    // length(k) evaluates per dictionary entry without decoding.
    CHECK(Number(tight.Sql("SELECT sum(length(k))::BIGINT AS s FROM big").Collect()) == kRows * 65536);
    CHECK(Number(tight.Sql("SELECT count(*) AS n FROM big WHERE k = k").Collect()) == kRows);
  }

  // 6c. Low-reuse dictionary (WorthADictionary == false) still splits by decoded bytes and charges budget_.
  {
    constexpr int64_t kEntries = 8000;
    constexpr int64_t kRows = 200;
    CHECK(!interop::WorthADictionary(kEntries, static_cast<uint64_t>(kRows)));
    const std::string payload(32768, 'z');
    std::vector<int32_t> dict_off(static_cast<size_t>(kEntries + 1), static_cast<int32_t>(payload.size()));
    dict_off[0] = 0;
    std::vector<int32_t> codes(kRows, 0);
    const void* dbufs[3] = {nullptr, dict_off.data(), payload.data()};
    const void* kbufs[2] = {nullptr, codes.data()};
    const void* rbufs[1] = {nullptr};
    auto drop_a = [](ArrowArray* a) { a->release = nullptr; };
    auto drop_s = [](ArrowSchema* s) { s->release = nullptr; };
    ArrowSchema ds{"u", "", nullptr, ARROW_FLAG_NULLABLE, 0, nullptr, nullptr, drop_s, nullptr};
    ArrowSchema ks{"i", "k", nullptr, ARROW_FLAG_NULLABLE, 0, nullptr, &ds, drop_s, nullptr};
    ArrowSchema* fps[1] = {&ks};
    ArrowSchema rs{"+s", "", nullptr, 0, 1, fps, nullptr, drop_s, nullptr};
    ArrowArray da{kEntries, 0, 0, 3, 0, dbufs, nullptr, nullptr, drop_a, nullptr};
    ArrowArray ka{kRows, 0, 0, 2, 0, kbufs, nullptr, &da, drop_a, nullptr};
    ArrowArray* ch[1] = {&ka};
    ArrowArray ra{kRows, 0, 0, 1, 1, rbufs, ch, nullptr, drop_a, nullptr};
    auto table = std::make_shared<interop::TableInMemory>();
    table->schema = {{Field{"k", Type::Utf8, true, {}}}, {}};
    table->rows = kRows;
    table->dictionary_columns = {1};
    table->open = [&](std::span<const size_t> cols) {
      auto out = std::make_shared<interop::ForeignBatches>();
      out->places = {cols.begin(), cols.end()};
      out->schema.value = rs;
      out->arrays.push_back(ra);
      return out;
    };
    table->look = [open = table->open](std::span<const size_t> cols, std::span<const uint64_t>, uint64_t) { return open(cols); };
    Session tight(runtime, 2 << 20);
    tight.RegisterQuery("sparse", interop::ScanTable(tight, table));
    // 200 * 32 KiB = 6.4 MiB decoded: Collect must hit 2 MiB limit while Stream succeeds.
    bool hit_limit = false;
    try {
      (void)tight.Sql("SELECT k FROM sparse").Collect();
    } catch (const EngineError& e) {
      hit_limit = e.code() == ErrorCode::ResourceLimit;
    }
    CHECK(hit_limit);
    auto stream = tight.Sql("SELECT k FROM sparse").Stream();
    uint64_t streamed = 0;
    while (auto batch = stream.Next()) streamed += batch->num_rows();
    CHECK(streamed == static_cast<uint64_t>(kRows));
    CHECK(Number(tight.Sql("SELECT sum(length(k))::BIGINT AS s FROM sparse").Collect()) == kRows * 32768);
  }

  // 7. Deferred error recovery with repeated 32-KiB dictionary strings under a 64 MiB limit must not spike memory.
  {
    const std::string big_miss(32768, 'm');
    const std::string big_hit = std::string(16380, 'h') + "needle" + std::string(16382, 'h');
    std::string k_bytes = big_miss + big_hit;
    std::vector<int32_t> k_off{0, static_cast<int32_t>(big_miss.size()), static_cast<int32_t>(k_bytes.size())};
    std::string v_bytes = "bad42";
    std::vector<int32_t> v_off{0, 3, 5};
    constexpr int64_t kRows = 40000;
    std::vector<int32_t> k_codes(kRows, 0), v_codes(kRows, 0);
    for (int64_t i = 0; i < kRows; ++i) {
      if (i % 4000 == 0) {
        k_codes[i] = 1;  // Surviving row has valid integer "42" in v.
        v_codes[i] = 1;
      }
    }
    const void* kd_bufs[3] = {nullptr, k_off.data(), k_bytes.data()};
    const void* vd_bufs[3] = {nullptr, v_off.data(), v_bytes.data()};
    const void* k_bufs[2] = {nullptr, k_codes.data()};
    const void* v_bufs[2] = {nullptr, v_codes.data()};
    const void* r_bufs[1] = {nullptr};
    auto drop_a = [](ArrowArray* a) { a->release = nullptr; };
    auto drop_s = [](ArrowSchema* s) { s->release = nullptr; };
    ArrowSchema kds{"u", "", nullptr, ARROW_FLAG_NULLABLE, 0, nullptr, nullptr, drop_s, nullptr};
    ArrowSchema vds{"u", "", nullptr, ARROW_FLAG_NULLABLE, 0, nullptr, nullptr, drop_s, nullptr};
    ArrowSchema ks{"i", "k", nullptr, ARROW_FLAG_NULLABLE, 0, nullptr, &kds, drop_s, nullptr};
    ArrowSchema vs{"i", "v", nullptr, ARROW_FLAG_NULLABLE, 0, nullptr, &vds, drop_s, nullptr};
    ArrowSchema* fps[2] = {&ks, &vs};
    ArrowSchema rs{"+s", "", nullptr, 0, 2, fps, nullptr, drop_s, nullptr};
    ArrowArray kda{2, 0, 0, 3, 0, kd_bufs, nullptr, nullptr, drop_a, nullptr};
    ArrowArray vda{2, 0, 0, 3, 0, vd_bufs, nullptr, nullptr, drop_a, nullptr};
    ArrowArray ka{kRows, 0, 0, 2, 0, k_bufs, nullptr, &kda, drop_a, nullptr};
    ArrowArray va{kRows, 0, 0, 2, 0, v_bufs, nullptr, &vda, drop_a, nullptr};
    ArrowArray* ch[2] = {&ka, &va};
    ArrowArray ra{kRows, 0, 0, 1, 2, r_bufs, ch, nullptr, drop_a, nullptr};
    auto table = std::make_shared<interop::TableInMemory>();
    table->schema = {{Field{"k", Type::Utf8, true, {}}, Field{"v", Type::Utf8, true, {}}}, {}};
    table->rows = kRows;
    table->open = [&](std::span<const size_t> cols) {
      auto out = std::make_shared<interop::ForeignBatches>();
      out->places = {cols.begin(), cols.end()};
      out->schema.value = rs;
      out->arrays.push_back(ra);
      return out;
    };
    table->look = [open = table->open](std::span<const size_t> cols, std::span<const uint64_t>, uint64_t) { return open(cols); };
    Session bounded(runtime, 64 << 20);
    bounded.RegisterQuery("rec", interop::ScanTable(bounded, table));
    CHECK(Number(bounded.Sql("SELECT count(*) AS n FROM rec WHERE CAST(v AS BIGINT) > 0 AND k = '" + big_hit + "'").Collect()) == 10);
    interop::DictFilterHooks().error_recovery_blocks.store(0);
    CHECK(Number(bounded.Sql("SELECT count(*) AS n FROM rec WHERE CAST(v AS BIGINT) > 0 AND k LIKE '%needle%'").Collect()) == 10);
    CHECK(interop::DictFilterHooks().error_recovery_blocks.load() > 1);
  }

  // 8. A single 64 KiB outlier entry in a short-text dictionary must not over-slice short-text scans
  // (whether referenced by one row or by zero surviving rows).
  {
    constexpr int64_t kRows = 131072;  // 4 x 32,768-row parts
    constexpr int kShort = 1000;
    const std::string outlier(65536, 'y');
    std::string d_bytes;
    std::vector<int32_t> d_off{0};
    for (int i = 0; i < kShort; ++i) {
      d_bytes.append("word_" + std::to_string(i));
      d_off.push_back(static_cast<int32_t>(d_bytes.size()));
    }
    d_bytes.append(outlier);
    d_off.push_back(static_cast<int32_t>(d_bytes.size()));

    std::vector<int32_t> codes(kRows);
    std::vector<int64_t> ids(kRows), vs(kRows);
    for (int64_t i = 0; i < kRows; ++i) {
      ids[i] = i;
      vs[i] = i % 50;
      codes[i] = (i == 12345) ? kShort : static_cast<int32_t>(i % kShort);
    }
    const void* dict_bufs[3] = {nullptr, d_off.data(), d_bytes.data()};
    const void* code_bufs[2] = {nullptr, codes.data()};
    const void* id_bufs[2] = {nullptr, ids.data()};
    const void* v_bufs[2] = {nullptr, vs.data()};
    const void* r_bufs[1] = {nullptr};
    auto drop_a = [](ArrowArray* a) { a->release = nullptr; };
    auto drop_s = [](ArrowSchema* s) { s->release = nullptr; };
    ArrowSchema ds{"u", "", nullptr, ARROW_FLAG_NULLABLE, 0, nullptr, nullptr, drop_s, nullptr};
    ArrowSchema ks{"i", "d", nullptr, ARROW_FLAG_NULLABLE, 0, nullptr, &ds, drop_s, nullptr};
    ArrowSchema is{"l", "id", nullptr, ARROW_FLAG_NULLABLE, 0, nullptr, nullptr, drop_s, nullptr};
    ArrowSchema vs_s{"l", "v", nullptr, ARROW_FLAG_NULLABLE, 0, nullptr, nullptr, drop_s, nullptr};
    ArrowSchema* fps[3] = {&ks, &is, &vs_s};
    ArrowSchema rs{"+s", "", nullptr, 0, 3, fps, nullptr, drop_s, nullptr};
    ArrowArray da{kShort + 1, 0, 0, 3, 0, dict_bufs, nullptr, nullptr, drop_a, nullptr};
    ArrowArray ka{kRows, 0, 0, 2, 0, code_bufs, nullptr, &da, drop_a, nullptr};
    ArrowArray ia{kRows, 0, 0, 2, 0, id_bufs, nullptr, nullptr, drop_a, nullptr};
    ArrowArray va{kRows, 0, 0, 2, 0, v_bufs, nullptr, nullptr, drop_a, nullptr};
    ArrowArray* ch[3] = {&ka, &ia, &va};
    ArrowArray ra{kRows, 0, 0, 1, 3, r_bufs, ch, nullptr, drop_a, nullptr};
    auto table = std::make_shared<interop::TableInMemory>();
    table->schema = {{Field{"d", Type::Utf8, true, {}}, Field{"id", Type::Int64, true, {}}, Field{"v", Type::Int64, true, {}}}, {}};
    table->rows = kRows;
    table->open = [&](std::span<const size_t> cols) {
      auto out = std::make_shared<interop::ForeignBatches>();
      out->places = {cols.begin(), cols.end()};
      out->schema.value = rs;
      out->arrays.push_back(ra);
      return out;
    };
    table->look = [open = table->open](std::span<const size_t> cols, std::span<const uint64_t>, uint64_t) { return open(cols); };

    Session sess(runtime, 256 << 20);
    sess.RegisterQuery("out_t", interop::ScanTable(sess, table));

    // One row (id=12345, v=45) has the 64 KiB outlier; v < 25 drops it, so every survivor is short.
    interop::DictFilterHooks().decode_slices.store(0);
    const auto r1 = sess.Sql("SELECT max(octet_length(d))::BIGINT AS m, max(d) AS mx FROM out_t WHERE v < 25").Collect();
    CHECK(Number(r1) == 8);
    CHECK(interop::DictFilterHooks().decode_slices.load() > 0);
    CHECK(interop::DictFilterHooks().decode_slices.load() <= 32);

    // Outlier row survives (v = 45): still slices only around the outlier, not every 8 rows.
    interop::DictFilterHooks().decode_slices.store(0);
    const auto r2 = sess.Sql("SELECT max(octet_length(d))::BIGINT AS m, max(d) AS mx FROM out_t WHERE v >= 25").Collect();
    CHECK(Number(r2) == 65536);
    CHECK(interop::DictFilterHooks().decode_slices.load() > 0);
    CHECK(interop::DictFilterHooks().decode_slices.load() <= 32);

    // Selective filter where 99%+ of parts have zero survivors: must not over-slice.
    interop::DictFilterHooks().decode_slices.store(0);
    const auto r3 = sess.Sql("SELECT count(d || 'x')::BIGINT AS c FROM out_t WHERE v = 7 AND id > 130000").Collect();
    CHECK(Number(r3) > 0);
    CHECK(interop::DictFilterHooks().decode_slices.load() > 0);
    CHECK(interop::DictFilterHooks().decode_slices.load() <= 16);
  }
}

// Values that lead out of their buffers, in a row that the condition drops. Each buffer has just the size that it needs.
struct Damaged {
  static constexpr int32_t kRows = 1000, kBad = 700;
  enum class Kind { FarOffset, NegativeOffset, FallingOffset, FarIndex, NegativeIndex, FarView, LongView };

  explicit Damaged(Kind kind) : dictionary(kind == Kind::FarIndex || kind == Kind::NegativeIndex), view(kind == Kind::FarView || kind == Kind::LongView) {
    for (int32_t i = 0; i < kRows; ++i) {
      ids.push_back(i);
      offsets.push_back(i * 2);
      indexes.push_back(static_cast<int8_t>(i % 2));
      views.insert(views.end(), {14, 0, 0, (i % 50) * 14});  // The length, four bytes of the text, a buffer and a place in it.
    }
    offsets.push_back(kRows * 2);
    text.assign(kRows * 2, 'x');
    switch (kind) {
      case Kind::FarOffset: offsets[kBad] = 1 << 30; break;
      case Kind::NegativeOffset: offsets[kBad] = -(1 << 30); break;
      case Kind::FallingOffset: offsets[kBad] = 3; break;
      case Kind::FarIndex: indexes[kBad] = 100; break;
      case Kind::NegativeIndex: indexes[kBad] = -100; break;
      case Kind::FarView: views[kBad * 4 + 2] = 1000; break;
      case Kind::LongView: views[kBad * 4] = 1 << 30; break;
    }
  }
  std::shared_ptr<const interop::TableInMemory> Table() {
    auto table = std::make_shared<interop::TableInMemory>();
    table->schema = {{Field{"id", Type::Int64, true, {}}, Field{"t", Type::Utf8, true, {}}}, {}};
    table->rows = kRows;
    table->open = [this](std::span<const size_t> columns) { return Batches(columns); };
    table->look = [this](std::span<const size_t> columns, std::span<const uint64_t>, uint64_t) { return Batches(columns); };
    return table;
  }

 private:
  static void Drop(ArrowArray* array) { array->release = nullptr; }
  static void DropSchema(ArrowSchema* schema) { schema->release = nullptr; }
  std::shared_ptr<const interop::ForeignBatches> Batches(std::span<const size_t> columns) {
    auto out = std::make_shared<interop::ForeignBatches>();
    out->places = {columns.begin(), columns.end()};
    out->schema.value = root_schema;
    out->arrays.push_back(root);
    return out;
  }

  bool dictionary, view;
  std::vector<int64_t> ids;
  std::vector<int32_t> offsets, views;
  std::vector<int8_t> indexes;
  std::vector<char> text;
  std::vector<int32_t> word_offsets{0, 1, 2};
  int64_t text_size = kRows * 2;
  const void* id_buffers[2] = {nullptr, nullptr};
  const void* text_buffers[4] = {};
  const void* word_buffers[3] = {};
  const void* root_buffers[1] = {nullptr};
  ArrowSchema word_schema{"u", "", nullptr, ARROW_FLAG_NULLABLE, 0, nullptr, nullptr, DropSchema, nullptr};
  ArrowSchema id_schema{"l", "id", nullptr, ARROW_FLAG_NULLABLE, 0, nullptr, nullptr, DropSchema, nullptr};
  ArrowSchema text_schema{"u", "t", nullptr, ARROW_FLAG_NULLABLE, 0, nullptr, nullptr, DropSchema, nullptr};
  ArrowSchema* fields[2] = {&id_schema, &text_schema};
  ArrowSchema root_schema{"+s", "", nullptr, 0, 2, fields, nullptr, DropSchema, nullptr};
  ArrowArray words{2, 0, 0, 3, 0, word_buffers, nullptr, nullptr, Drop, nullptr};
  ArrowArray id_array{kRows, 0, 0, 2, 0, id_buffers, nullptr, nullptr, Drop, nullptr};
  ArrowArray text_array{kRows, 0, 0, 3, 0, text_buffers, nullptr, nullptr, Drop, nullptr};
  ArrowArray* children[2] = {&id_array, &text_array};
  ArrowArray root{kRows, 0, 0, 1, 2, root_buffers, children, nullptr, Drop, nullptr};

 public:
  void Bind() {
    id_buffers[1] = ids.data();
    word_buffers[1] = word_offsets.data();
    word_buffers[2] = text.data();
    if (dictionary) {
      text_schema.format = "c";
      text_schema.dictionary = &word_schema;
      text_array.dictionary = &words;
      text_array.n_buffers = 2;
      text_buffers[1] = indexes.data();
    } else if (view) {
      text_schema.format = "vu";
      text_array.n_buffers = 4;
      text_buffers[1] = views.data();
      text_buffers[2] = text.data();
      text_buffers[3] = &text_size;
    } else {
      text_buffers[1] = offsets.data();
      text_buffers[2] = text.data();
    }
  }
};

// The last text offset of a part may not lie beyond that of the whole array, also in records and lists.
void DamageAtTheEndOfAPart(const std::shared_ptr<Runtime>& runtime) {
  constexpr int32_t kRows = 100'000, kPart = 32'768;
  const auto drop = [](ArrowArray* array) { array->release = nullptr; };
  const auto drop_schema = [](ArrowSchema* schema) { schema->release = nullptr; };
  Session session(runtime, 256 << 20);
  std::vector<int64_t> ids(kRows);
  std::iota(ids.begin(), ids.end(), int64_t{0});
  std::vector<int32_t> offsets(kRows + 1), item_offsets(kRows + 1);
  std::iota(offsets.begin(), offsets.end(), 0);
  std::iota(item_offsets.begin(), item_offsets.end(), 0);
  const std::vector<char> text(kRows, 'x');
  const std::vector<int8_t> codes(kRows, 0);
  offsets[kPart] = 1 << 30;
  const void* none[1] = {nullptr};
  const void* id_buffers[2] = {nullptr, ids.data()};
  const void* text_buffers[3] = {nullptr, offsets.data(), text.data()};
  const void* list_buffers[2] = {nullptr, item_offsets.data()};
  const void* code_buffers[2] = {nullptr, codes.data()};
  const void* word_buffers[3] = {nullptr, item_offsets.data(), text.data()};
  // The text itself, in a record, in a list, and in a list of records beside a column that has to be converted.
  for (const std::string kind : {"text", "record", "list", "records in a list"}) {
    const bool list = kind.find("list") != std::string::npos, record = kind.find("record") != std::string::npos;
    ArrowSchema word_schema{"u", "", nullptr, 0, 0, nullptr, nullptr, drop_schema, nullptr};
    ArrowSchema id_schema{"l", "id", nullptr, 0, 0, nullptr, nullptr, drop_schema, nullptr};
    ArrowSchema text_schema{"u", "t", nullptr, 0, 0, nullptr, nullptr, drop_schema, nullptr};
    ArrowSchema code_schema{"c", "c", nullptr, 0, 0, nullptr, &word_schema, drop_schema, nullptr};
    ArrowSchema* record_fields[2] = {&text_schema, &code_schema};
    ArrowSchema record_schema{"+s", "t", nullptr, 0, list ? 2 : 1, record_fields, nullptr, drop_schema, nullptr};
    ArrowSchema* item_fields[1] = {record ? &record_schema : &text_schema};
    ArrowSchema list_schema{"+l", "t", nullptr, 0, 1, item_fields, nullptr, drop_schema, nullptr};
    ArrowSchema* fields[2] = {&id_schema, list ? &list_schema : item_fields[0]};
    const ArrowSchema root_schema{"+s", "", nullptr, 0, 2, fields, nullptr, drop_schema, nullptr};
    ArrowArray words{1, 0, 0, 3, 0, word_buffers, nullptr, nullptr, drop, nullptr};
    ArrowArray id_array{kRows, 0, 0, 2, 0, id_buffers, nullptr, nullptr, drop, nullptr};
    ArrowArray text_array{kRows, 0, 0, 3, 0, text_buffers, nullptr, nullptr, drop, nullptr};
    ArrowArray code_array{kRows, 0, 0, 2, 0, code_buffers, nullptr, &words, drop, nullptr};
    ArrowArray* record_arrays[2] = {&text_array, &code_array};
    ArrowArray record_array{kRows, 0, 0, 1, list ? 2 : 1, none, record_arrays, nullptr, drop, nullptr};
    ArrowArray* item_arrays[1] = {record ? &record_array : &text_array};
    ArrowArray list_array{kRows, 0, 0, 2, 1, list_buffers, item_arrays, nullptr, drop, nullptr};
    ArrowArray* arrays[2] = {&id_array, list ? &list_array : item_arrays[0]};
    const ArrowArray root{kRows, 0, 0, 1, 2, none, arrays, nullptr, drop, nullptr};
    auto table = std::make_shared<interop::TableInMemory>();
    table->schema = detail::interop::ReadSchema(&root_schema);
    table->rows = kRows;
    table->open = [&](std::span<const size_t> columns) {
      auto out = std::make_shared<interop::ForeignBatches>();
      out->places = {columns.begin(), columns.end()};
      out->schema.value = root_schema;
      out->arrays.push_back(root);
      return out;
    };
    table->look = [open = table->open](std::span<const size_t> columns, std::span<const uint64_t>, uint64_t) { return open(columns); };
    const auto scan = interop::ScanTable(session, table);
    session.RegisterQuery("damaged", scan);
    bool invalid = false;
    try {
      // Only the first part has a row that passes.
      (void)session.Sql(std::string("SELECT max(upper(") + (list ? "t[1]" : "t") + (record ? ".t" : "") + ")) AS m FROM damaged WHERE id = 32767").Collect();
    } catch (const EngineError& e) {
      invalid = e.code() == ErrorCode::Invalid;
    }
    CHECK(invalid);
    // The planner's look can end at the same place.
    CHECK(!detail::VisitSomeRows(*detail::QueryAccess::Data(scan).input, {false, true}, std::vector<uint64_t>{kPart - 16}, 16,
                                 [](size_t, std::span<const detail::Column>, uint64_t, uint64_t) {}));
  }
}

void DamageInDroppedRows(const std::shared_ptr<Runtime>& runtime) {
  using Kind = Damaged::Kind;
  Session session(runtime, 256 << 20);
  const auto old = sql::RowsWorthALook().exchange(1);  // The planner looks at the rows of these small tables too.
  for (const auto kind : {Kind::FarOffset, Kind::NegativeOffset, Kind::FallingOffset, Kind::FarIndex, Kind::NegativeIndex, Kind::FarView, Kind::LongView}) {
    Damaged host(kind);
    host.Bind();
    session.RegisterQuery("t", interop::ScanTable(session, host.Table()));
    const auto invalid = [&](const char* sql) {
      try {
        (void)session.Sql(sql).Collect();
      } catch (const EngineError& e) {
        return e.code() == ErrorCode::Invalid;
      }
      return false;
    };
    // Other rows of the batch pass, so its texts are read, and all of them are checked first.
    CHECK(invalid("SELECT max(t) FROM t WHERE id <> 700"));
    CHECK(invalid("SELECT count(*) FROM t WHERE t = 'xx'"));
    CHECK(invalid("SELECT count(*) FROM t a JOIN t b ON a.id = b.id WHERE b.t = 'xx' AND a.id <> 700"));
    // No row passes, or nobody asks for the texts.
  CHECK(session.Sql("SELECT t FROM t WHERE id < 0").Collect().num_rows() == 0);
  CHECK(Number(session.Sql("SELECT count(*) AS n FROM t WHERE id <> 700").Collect()) == Damaged::kRows - 1);
  }
  sql::RowsWorthALook() = old;
}

void CharLengthsSkipOrdinaryAndGateCache(const std::shared_ptr<Runtime>& runtime) {
  auto drop_a = [](ArrowArray* a) { a->release = nullptr; };
  auto drop_s = [](ArrowSchema* s) { s->release = nullptr; };
  auto& hooks = interop::DictFilterHooks();
  Session session(runtime, 64 << 20);

  // 1. Ordinary flat text with a selective filter: length() stays in projection, not in scan.
  {
    constexpr int64_t kRows = 2000;
    std::vector<int64_t> xs(kRows);
    std::string chars;
    std::vector<int32_t> offs(kRows + 1, 0);
    for (int64_t i = 0; i < kRows; ++i) {
      xs[i] = i;
      chars += "caf\xc3\xa9";  // 4 UTF-8 chars, 5 bytes
      offs[i + 1] = static_cast<int32_t>(chars.size());
    }
    const void* xbufs[2] = {nullptr, xs.data()};
    const void* sbufs[3] = {nullptr, offs.data(), chars.data()};
    const void* rbufs[1] = {nullptr};
    ArrowSchema xs_s{"l", "x", nullptr, 0, 0, nullptr, nullptr, drop_s, nullptr};
    ArrowSchema ss_s{"u", "s", nullptr, ARROW_FLAG_NULLABLE, 0, nullptr, nullptr, drop_s, nullptr};
    ArrowSchema* fps[2] = {&xs_s, &ss_s};
    ArrowSchema rs{"+s", "", nullptr, 0, 2, fps, nullptr, drop_s, nullptr};
    ArrowArray xa{kRows, 0, 0, 2, 0, xbufs, nullptr, nullptr, drop_a, nullptr};
    ArrowArray sa{kRows, 0, 0, 3, 0, sbufs, nullptr, nullptr, drop_a, nullptr};
    ArrowArray* ch[2] = {&xa, &sa};
    ArrowArray ra{kRows, 0, 0, 1, 2, rbufs, ch, nullptr, drop_a, nullptr};
    auto tbl = std::make_shared<interop::TableInMemory>();
    tbl->schema = {{Field{"x", Type::Int64, false, {}}, Field{"s", Type::Utf8, true, {}}}, {}};
    tbl->rows = kRows;
    tbl->dictionary_columns = {0, 0};
    tbl->open = [&](std::span<const size_t> cols) {
      auto out = std::make_shared<interop::ForeignBatches>();
      out->places = {cols.begin(), cols.end()};
      out->schema.value = rs;
      out->arrays.push_back(ra);
      return out;
    };
    tbl->look = [open = tbl->open](std::span<const size_t> cols, std::span<const uint64_t>, uint64_t) { return open(cols); };
    session.RegisterQuery("flat_len", interop::ScanTable(session, tbl));
    hooks.char_len_texts.store(0);
    hooks.char_len_caches.store(0);
    const auto res = session.Sql("SELECT sum(length(s))::BIGINT AS tot FROM flat_len WHERE x < 20").Collect();
    CHECK(Number(res) == 20 * 4);
    CHECK(hooks.char_len_texts.load() == 0);
    CHECK(hooks.char_len_caches.load() == 0);
  }

  // 2. Shared dictionary (5,000 entries, 10,000 rows in 2 batches):
  //    LIMIT 10 and 1% filter must not fill the cache and must only count requested rows.
  {
    constexpr int64_t kEntries = 5000;
    constexpr int64_t kBatch = 5000;
    constexpr int64_t kRows = 2 * kBatch;
    std::string dict_bytes;
    std::vector<int32_t> dict_off(kEntries + 1, 0);
    for (int64_t i = 0; i < kEntries; ++i) {
      dict_bytes += "caf\xc3\xa9_" + std::to_string(i % 10);  // 6 UTF-8 chars
      dict_off[i + 1] = static_cast<int32_t>(dict_bytes.size());
    }
    std::vector<int64_t> x0(kBatch), x1(kBatch);
    std::vector<int32_t> c0(kBatch), c1(kBatch);
    for (int64_t i = 0; i < kBatch; ++i) {
      x0[i] = i;
      x1[i] = kBatch + i;
      c0[i] = static_cast<int32_t>(i % kEntries);
      c1[i] = static_cast<int32_t>((kBatch + i) % kEntries);
    }
    const void* dbufs[3] = {nullptr, dict_off.data(), dict_bytes.data()};
    const void* x0b[2] = {nullptr, x0.data()}, *x1b[2] = {nullptr, x1.data()};
    const void* c0b[2] = {nullptr, c0.data()}, *c1b[2] = {nullptr, c1.data()};
    const void* rbufs[1] = {nullptr};
    ArrowSchema ds{"u", "", nullptr, ARROW_FLAG_NULLABLE, 0, nullptr, nullptr, drop_s, nullptr};
    ArrowSchema xs_s{"l", "x", nullptr, 0, 0, nullptr, nullptr, drop_s, nullptr};
    ArrowSchema ks_s{"i", "d", nullptr, ARROW_FLAG_NULLABLE, 0, nullptr, &ds, drop_s, nullptr};
    ArrowSchema* fps[2] = {&xs_s, &ks_s};
    ArrowSchema rs{"+s", "", nullptr, 0, 2, fps, nullptr, drop_s, nullptr};
    ArrowArray da{kEntries, 0, 0, 3, 0, dbufs, nullptr, nullptr, drop_a, nullptr};
    ArrowArray xa0{kBatch, 0, 0, 2, 0, x0b, nullptr, nullptr, drop_a, nullptr};
    ArrowArray ka0{kBatch, 0, 0, 2, 0, c0b, nullptr, &da, drop_a, nullptr};
    ArrowArray* ch0[2] = {&xa0, &ka0};
    ArrowArray ra0{kBatch, 0, 0, 1, 2, rbufs, ch0, nullptr, drop_a, nullptr};
    ArrowArray xa1{kBatch, 0, 0, 2, 0, x1b, nullptr, nullptr, drop_a, nullptr};
    ArrowArray ka1{kBatch, 0, 0, 2, 0, c1b, nullptr, &da, drop_a, nullptr};
    ArrowArray* ch1[2] = {&xa1, &ka1};
    ArrowArray ra1{kBatch, 0, 0, 1, 2, rbufs, ch1, nullptr, drop_a, nullptr};
    auto tbl = std::make_shared<interop::TableInMemory>();
    tbl->schema = {{Field{"x", Type::Int64, false, {}}, Field{"d", Type::Utf8, true, {}}}, {}};
    tbl->rows = kRows;
    tbl->dictionary_columns = {0, 1};
    tbl->open = [&](std::span<const size_t> cols) {
      auto out = std::make_shared<interop::ForeignBatches>();
      out->places = {cols.begin(), cols.end()};
      out->schema.value = rs;
      out->arrays.push_back(ra0);
      out->arrays.push_back(ra1);
      return out;
    };
    tbl->look = [open = tbl->open](std::span<const size_t> cols, std::span<const uint64_t>, uint64_t) { return open(cols); };
    session.RegisterQuery("dict_len", interop::ScanTable(session, tbl));

    // LIMIT 10 (1 thread): cache stays unallocated, at most 10 texts counted in scan.
    hooks.char_len_texts.store(0);
    hooks.char_len_caches.store(0);
    const auto lim = session.Sql("SELECT length(d) AS l FROM dict_len LIMIT 10").Collect({.max_contexts = 1});
    CHECK(lim.num_rows() == 10);
    CHECK(hooks.char_len_caches.load() == 0);
    CHECK(hooks.char_len_texts.load() <= 10);

    // Filtered LIMIT 10: cache stays unallocated, only filtered survivors counted.
    hooks.char_len_texts.store(0);
    hooks.char_len_caches.store(0);
    const auto flim = session.Sql("SELECT length(d) AS l FROM dict_len WHERE x < 50 LIMIT 10").Collect({.max_contexts = 1});
    CHECK(flim.num_rows() == 10);
    CHECK(hooks.char_len_caches.load() == 0);
    CHECK(hooks.char_len_texts.load() <= 50);

    // 1% selective filter (100 rows << 5,000 entries): cache stays unallocated, exactly 100 texts counted.
    hooks.char_len_texts.store(0);
    hooks.char_len_caches.store(0);
    const auto sel = session.Sql("SELECT sum(length(d))::BIGINT AS tot FROM dict_len WHERE x < 100").Collect({.max_contexts = 1});
    CHECK(Number(sel) == 100 * 6);
    CHECK(hooks.char_len_caches.load() == 0);
    CHECK(hooks.char_len_texts.load() == 100);
  }

  // 3. Shared dictionary (200 entries, 10,000 rows in 10 batches of 1,000):
  //    Full aggregate fills the cache once asked_rows >= 200 and counts far fewer than 10,000 texts.
  {
    constexpr int64_t kEntries = 200;
    constexpr int64_t kBatch = 1000;
    constexpr int kBatches = 10;
    std::string dict_bytes;
    std::vector<int32_t> dict_off(kEntries + 1, 0);
    for (int64_t i = 0; i < kEntries; ++i) {
      dict_bytes += "caf\xc3\xa9_" + std::to_string(i % 10);  // 6 UTF-8 chars
      dict_off[i + 1] = static_cast<int32_t>(dict_bytes.size());
    }
    std::vector<int32_t> codes(kBatch);
    for (int64_t i = 0; i < kBatch; ++i) codes[i] = static_cast<int32_t>(i % kEntries);
    const void* dbufs[3] = {nullptr, dict_off.data(), dict_bytes.data()};
    const void* cbufs[2] = {nullptr, codes.data()};
    const void* rbufs[1] = {nullptr};
    ArrowSchema ds{"u", "", nullptr, ARROW_FLAG_NULLABLE, 0, nullptr, nullptr, drop_s, nullptr};
    ArrowSchema ks_s{"i", "d", nullptr, ARROW_FLAG_NULLABLE, 0, nullptr, &ds, drop_s, nullptr};
    ArrowSchema* fps[1] = {&ks_s};
    ArrowSchema rs{"+s", "", nullptr, 0, 1, fps, nullptr, drop_s, nullptr};
    ArrowArray da{kEntries, 0, 0, 3, 0, dbufs, nullptr, nullptr, drop_a, nullptr};
    ArrowArray ka{kBatch, 0, 0, 2, 0, cbufs, nullptr, &da, drop_a, nullptr};
    ArrowArray* ch[1] = {&ka};
    ArrowArray ra{kBatch, 0, 0, 1, 1, rbufs, ch, nullptr, drop_a, nullptr};
    auto tbl = std::make_shared<interop::TableInMemory>();
    tbl->schema = {{Field{"d", Type::Utf8, true, {}}}, {}};
    tbl->rows = kBatches * kBatch;
    tbl->dictionary_columns = {1};
    tbl->open = [&](std::span<const size_t> cols) {
      auto out = std::make_shared<interop::ForeignBatches>();
      out->places = {cols.begin(), cols.end()};
      out->schema.value = rs;
      for (int b = 0; b < kBatches; ++b) out->arrays.push_back(ra);
      return out;
    };
    tbl->look = [open = tbl->open](std::span<const size_t> cols, std::span<const uint64_t>, uint64_t) { return open(cols); };
    session.RegisterQuery("dict_small", interop::ScanTable(session, tbl));

    hooks.char_len_texts.store(0);
    hooks.char_len_caches.store(0);
    const auto full = session.Sql("SELECT sum(length(d))::BIGINT AS tot FROM dict_small").Collect({.max_contexts = 1});
    CHECK(Number(full) == kBatches * kBatch * 6);
    CHECK(hooks.char_len_caches.load() == 1);
    CHECK(hooks.char_len_texts.load() == static_cast<uint64_t>(kEntries));
  }
}

void LazySharedDictionariesAtTwoMiB(const std::shared_ptr<Runtime>& runtime) {
  // 2,000 dictionaries with 1,024 entries of 4 bytes each, each shared by two batches of 600 rows.
  // Describing lazily, borrowing buffers, and skipping caches for small reuse ratios must keep all
  // three queries well under 2 MiB and describe only the dictionary read by LIMIT 1.
  constexpr int kDicts = 2000;
  constexpr int64_t kEntries = 1024;
  constexpr int64_t kBatchRows = 600;
  auto drop_a = [](ArrowArray* a) { a->release = nullptr; };
  auto drop_s = [](ArrowSchema* s) { s->release = nullptr; };

  std::vector<int32_t> codes(kBatchRows);
  for (int64_t i = 0; i < kBatchRows; ++i) codes[i] = static_cast<int32_t>(i % kEntries);

  struct DictBuf {
    std::string bytes;
    std::vector<int32_t> offsets;
    const void* bufs[3];
    ArrowArray array{};
  };
  std::vector<std::unique_ptr<DictBuf>> dicts;
  dicts.reserve(kDicts);
  for (int d = 0; d < kDicts; ++d) {
    auto buf = std::make_unique<DictBuf>();
    buf->bytes.reserve(kEntries * 4);
    buf->offsets.resize(kEntries + 1, 0);
    for (int64_t i = 0; i < kEntries; ++i) {
      char s[5];
      s[0] = static_cast<char>('0' + (i / 1000) % 10);
      s[1] = static_cast<char>('0' + (i / 100) % 10);
      s[2] = static_cast<char>('0' + (i / 10) % 10);
      s[3] = static_cast<char>('0' + i % 10);
      buf->bytes.append(s, 4);
      buf->offsets[static_cast<size_t>(i + 1)] = static_cast<int32_t>(buf->bytes.size());
    }
    buf->bufs[0] = nullptr;
    buf->bufs[1] = buf->offsets.data();
    buf->bufs[2] = buf->bytes.data();
    buf->array = ArrowArray{kEntries, 0, 0, 3, 0, buf->bufs, nullptr, nullptr, drop_a, nullptr};
    dicts.push_back(std::move(buf));
  }

  struct Chunk {
    const void* cbufs[2];
    const void* rbufs[1];
    ArrowArray k_arr{};
    ArrowArray* ch[1];
    ArrowArray root{};
  };
  auto make_table = [&](bool interleaved) {
    auto chunks = std::make_shared<std::vector<std::unique_ptr<Chunk>>>();
    chunks->reserve(kDicts * 2);
    auto add_chunk = [&](int d) {
      auto c = std::make_unique<Chunk>();
      c->cbufs[0] = nullptr;
      c->cbufs[1] = codes.data();
      c->rbufs[0] = nullptr;
      c->k_arr = ArrowArray{kBatchRows, 0, 0, 2, 0, c->cbufs, nullptr, &dicts[static_cast<size_t>(d)]->array, drop_a, nullptr};
      c->ch[0] = &c->k_arr;
      c->root = ArrowArray{kBatchRows, 0, 0, 1, 1, c->rbufs, c->ch, nullptr, drop_a, nullptr};
      chunks->push_back(std::move(c));
    };
    if (interleaved) {
      for (int pass = 0; pass < 2; ++pass)
        for (int d = 0; d < kDicts; ++d) add_chunk(d);
    } else {
      for (int d = 0; d < kDicts; ++d) {
        add_chunk(d);
        add_chunk(d);
      }
    }
    auto schemas = std::make_shared<std::tuple<ArrowSchema, ArrowSchema, ArrowSchema*, ArrowSchema>>();
    std::get<0>(*schemas) = ArrowSchema{"u", "", nullptr, ARROW_FLAG_NULLABLE, 0, nullptr, nullptr, drop_s, nullptr};
    std::get<1>(*schemas) = ArrowSchema{"i", "k", nullptr, ARROW_FLAG_NULLABLE, 0, nullptr, &std::get<0>(*schemas), drop_s, nullptr};
    std::get<2>(*schemas) = &std::get<1>(*schemas);
    std::get<3>(*schemas) = ArrowSchema{"+s", "", nullptr, 0, 1, &std::get<2>(*schemas), nullptr, drop_s, nullptr};

    auto tbl = std::make_shared<interop::TableInMemory>();
    tbl->schema = {{Field{"k", Type::Utf8, true, {}}}, {}};
    tbl->rows = static_cast<uint64_t>(kDicts) * 2 * kBatchRows;
    tbl->dictionary_columns = {1};
    tbl->open = [chunks, schemas](std::span<const size_t> cols) {
      auto out = std::make_shared<interop::ForeignBatches>();
      out->places = {cols.begin(), cols.end()};
      out->schema.value = std::get<3>(*schemas);
      out->arrays.reserve(chunks->size());
      for (const auto& c : *chunks) out->arrays.push_back(c->root);
      return out;
    };
    tbl->look = [open = tbl->open](std::span<const size_t> cols, std::span<const uint64_t>, uint64_t) { return open(cols); };
    return tbl;
  };

  Session session(runtime);
  session.RegisterQuery("many_pair", interop::ScanTable(session, make_table(false)));
  session.RegisterQuery("many_inter", interop::ScanTable(session, make_table(true)));

  auto& hooks = interop::DictFilterHooks();
  const ExecutionOptions lim2m{.memory_limit = 2ULL << 20};
  const ExecutionOptions lim2m_1t{.memory_limit = 2ULL << 20, .max_contexts = 1};

  for (const char* name : {"many_pair", "many_inter"}) {
    // LIMIT 1 with 1 context must describe exactly 1 dictionary (never all 2,000).
    hooks.described_dicts.store(0);
    const auto one = session.Sql(std::string("SELECT k FROM ") + name + " LIMIT 1").Collect(lim2m_1t);
    CHECK(one.num_rows() == 1u);
    CHECK(hooks.described_dicts.load() == 1u);

    hooks.described_dicts.store(0);
    const auto one4 = session.Sql(std::string("SELECT k FROM ") + name + " LIMIT 1").Collect(lim2m);
    CHECK(one4.num_rows() == 1u);
    CHECK(hooks.described_dicts.load() <= 64u);

    hooks.described_dicts.store(0);
    const auto len1 = session.Sql(std::string("SELECT length(k) FROM ") + name + " LIMIT 1").Collect(lim2m_1t);
    CHECK(Number(len1) == 4);
    CHECK(hooks.described_dicts.load() == 1u);

    const auto len4 = session.Sql(std::string("SELECT length(k) FROM ") + name + " LIMIT 1").Collect(lim2m);
    CHECK(Number(len4) == 4);

    // Full equality filter at 2 MiB on 4 threads.
    const auto eq = session.Sql(std::string("SELECT count(*) FROM ") + name + " WHERE k = '0001'").Collect(lim2m);
    CHECK(Number(eq) == kDicts * 2);

    const auto neq = session.Sql(std::string("SELECT count(*) FROM ") + name + " WHERE k <> '0001'").Collect(lim2m);
    CHECK(Number(neq) == kDicts * 2 * (kBatchRows - 1));

    const auto miss = session.Sql(std::string("SELECT count(*) FROM ") + name + " WHERE k = 'nope'").Collect(lim2m);
    CHECK(Number(miss) == 0);
  }

  // Duplicate dictionary entries matching the same literal must all match in Narrow's dictionary fast path.
  {
    std::string dup_bytes;
    std::vector<int32_t> dup_off{0};
    for (int i = 0; i < 64; ++i) {
      dup_bytes += (i == 3 || i == 29) ? "same" : "diff";
      dup_off.push_back(static_cast<int32_t>(dup_bytes.size()));
    }
    std::vector<int32_t> dup_codes(128);
    for (int i = 0; i < 128; ++i) dup_codes[static_cast<size_t>(i)] = i % 64;
    const void* dbufs[3] = {nullptr, dup_off.data(), dup_bytes.data()};
    const void* cbufs[2] = {nullptr, dup_codes.data()};
    const void* rbufs[1] = {nullptr};
    ArrowSchema ds{"u", "", nullptr, ARROW_FLAG_NULLABLE, 0, nullptr, nullptr, drop_s, nullptr};
    ArrowSchema ks{"i", "k", nullptr, ARROW_FLAG_NULLABLE, 0, nullptr, &ds, drop_s, nullptr};
    ArrowSchema* fps[1] = {&ks};
    ArrowSchema rs{"+s", "", nullptr, 0, 1, fps, nullptr, drop_s, nullptr};
    ArrowArray da{64, 0, 0, 3, 0, dbufs, nullptr, nullptr, drop_a, nullptr};
    ArrowArray ka{128, 0, 0, 2, 0, cbufs, nullptr, &da, drop_a, nullptr};
    ArrowArray* ch[1] = {&ka};
    ArrowArray ra{128, 0, 0, 1, 1, rbufs, ch, nullptr, drop_a, nullptr};
    auto tbl = std::make_shared<interop::TableInMemory>();
    tbl->schema = {{Field{"k", Type::Utf8, true, {}}}, {}};
    tbl->rows = 128;
    tbl->dictionary_columns = {1};
    tbl->open = [&](std::span<const size_t> cols) {
      auto out = std::make_shared<interop::ForeignBatches>();
      out->places = {cols.begin(), cols.end()};
      out->schema.value = rs;
      out->arrays.push_back(ra);
      return out;
    };
    tbl->look = [open = tbl->open](std::span<const size_t> cols, std::span<const uint64_t>, uint64_t) { return open(cols); };
    session.RegisterQuery("dup_eq", interop::ScanTable(session, tbl));
    CHECK(Number(session.Sql("SELECT count(*) FROM dup_eq WHERE k = 'same'").Collect()) == 4);
    CHECK(Number(session.Sql("SELECT count(*) FROM dup_eq WHERE k <> 'same'").Collect()) == 124);
  }
}

void DictionaryCountNullAndExtremesWithoutUnpacking(const std::shared_ptr<Runtime>& runtime) {
  const auto drop_s = [](ArrowSchema* s) { s->release = nullptr; };
  const auto drop_a = [](ArrowArray* a) { a->release = nullptr; };

  struct Case {
    std::string name;
    bool idx_nulls;
    bool dict_nulls;
    bool sliced;
    bool empty_dict;
    bool use_registered;
  };
  const std::vector<Case> cases = {
      {"plain", false, false, false, false, false},
      {"idx_nulls", true, false, false, false, false},
      {"dict_nulls", false, true, false, false, false},
      {"both_nulls", true, true, false, false, false},
      {"sliced_both", true, true, true, false, false},
      {"empty_dict", true, false, false, true, false},
      {"registered_both", true, true, true, false, true},
      {"registered_empty", true, false, false, true, true},
  };

  auto& hooks = interop::DictFilterHooks();
  for (const auto& tc : cases) {
    constexpr int64_t kRows = 256;
    const int64_t idx_off = tc.sliced ? 5 : 0;
    const int64_t dict_off = (!tc.empty_dict && tc.sliced) ? 3 : 0;
    const int64_t dict_len = tc.empty_dict ? 0 : 16;

    std::vector<std::optional<std::string>> raw_dict;
    if (!tc.empty_dict) {
      for (int64_t i = 0; i < dict_off + dict_len; ++i) {
        if (tc.dict_nulls && (i % 5 == 0)) raw_dict.push_back(std::nullopt);
        else {
          char buf[32];
          std::snprintf(buf, sizeof(buf), "word_%02lld", static_cast<long long>(i));
          raw_dict.push_back(std::string(buf));
        }
      }
    }
    std::string dict_bytes;
    std::vector<int32_t> dict_offsets{0};
    std::vector<uint8_t> dict_valid((raw_dict.size() + 7) / 8, 0);
    int64_t dict_null_count = 0;
    for (size_t i = 0; i < raw_dict.size(); ++i) {
      if (raw_dict[i]) {
        dict_valid[i / 8] |= static_cast<uint8_t>(1u << (i % 8));
        dict_bytes += *raw_dict[i];
      } else {
        ++dict_null_count;
      }
      dict_offsets.push_back(static_cast<int32_t>(dict_bytes.size()));
    }

    std::vector<int32_t> codes(static_cast<size_t>(idx_off + kRows), 0);
    std::vector<uint8_t> idx_valid((codes.size() + 7) / 8, 0);
    std::vector<int64_t> xvals(static_cast<size_t>(idx_off + kRows), 0);
    std::vector<int64_t> gvals(static_cast<size_t>(idx_off + kRows), 0);
    int64_t expected_non_null = 0;
    int64_t expected_word04 = 0;
    int64_t expected_x_lt_50_non_null = 0;
    std::optional<std::string> expected_min, expected_max, expected_first;
    int64_t best_x = INT64_MAX;
    for (int64_t i = 0; i < idx_off + kRows; ++i) {
      const bool row_null = tc.empty_dict || (tc.idx_nulls && (i % 7 == 0));
      const int32_t code = tc.empty_dict ? 0 : static_cast<int32_t>((i * 3 + 1) % dict_len);
      codes[static_cast<size_t>(i)] = code;
      if (!row_null) idx_valid[static_cast<size_t>(i) / 8] |= static_cast<uint8_t>(1u << (i % 8));
      const int64_t x = ((i - idx_off) * 37) % kRows;
      xvals[static_cast<size_t>(i)] = x;
      gvals[static_cast<size_t>(i)] = (i - idx_off) % 4;
      if (i >= idx_off) {
        std::optional<std::string> val;
        if (!row_null) val = raw_dict[static_cast<size_t>(dict_off + code)];
        if (val) {
          ++expected_non_null;
          if (*val == "word_04") ++expected_word04;
          if (x < 50) ++expected_x_lt_50_non_null;
          if (!expected_min || *val < *expected_min) expected_min = *val;
          if (!expected_max || *val > *expected_max) expected_max = *val;
        }
        if (x < best_x) {
          best_x = x;
          expected_first = val;
        }
      }
    }

    const void* dbufs[3] = {tc.dict_nulls ? dict_valid.data() : nullptr, dict_offsets.data(),
                            dict_bytes.empty() ? nullptr : dict_bytes.data()};
    const void* cbufs[2] = {(tc.idx_nulls || tc.empty_dict) ? idx_valid.data() : nullptr, codes.data()};
    const void* xbufs[2] = {nullptr, xvals.data()};
    const void* gbufs[2] = {nullptr, gvals.data()};
    const void* rbufs[1] = {nullptr};

    ArrowSchema ds{"u", "", nullptr, ARROW_FLAG_NULLABLE, 0, nullptr, nullptr, drop_s, nullptr};
    ArrowSchema ks{"i", "k", nullptr, ARROW_FLAG_NULLABLE, 0, nullptr, &ds, drop_s, nullptr};
    ArrowSchema xs{"l", "x", nullptr, 0, 0, nullptr, nullptr, drop_s, nullptr};
    ArrowSchema gs{"l", "g", nullptr, 0, 0, nullptr, nullptr, drop_s, nullptr};
    ArrowSchema* fps[3] = {&ks, &xs, &gs};
    ArrowSchema rs{"+s", "", nullptr, 0, 3, fps, nullptr, drop_s, nullptr};

    ArrowArray da{dict_len, tc.dict_nulls ? -1 : 0, dict_off, 3, 0, dbufs, nullptr, nullptr, drop_a, nullptr};
    ArrowArray ka{kRows, (tc.idx_nulls || tc.empty_dict) ? -1 : 0, idx_off, 2, 0, cbufs, nullptr, &da, drop_a, nullptr};
    ArrowArray xa{kRows, 0, idx_off, 2, 0, xbufs, nullptr, nullptr, drop_a, nullptr};
    ArrowArray ga{kRows, 0, idx_off, 2, 0, gbufs, nullptr, nullptr, drop_a, nullptr};
    ArrowArray* ch[3] = {&ka, &xa, &ga};
    ArrowArray ra{kRows, 0, 0, 1, 3, rbufs, ch, nullptr, drop_a, nullptr};

    const Schema schema{{Field{"k", Type::Utf8, true, {}}, Field{"x", Type::Int64, false, {}},
                         Field{"g", Type::Int64, false, {}}},
                        {}};
    Session session(runtime);
    if (tc.use_registered) {
      auto fb = std::make_shared<interop::ForeignBatches>();
      fb->free = [](interop::ForeignBatches& v) {
        v.schema.value.release = nullptr;
        v.arrays.clear();
      };
      fb->schema.value = rs;
      fb->arrays.push_back(ra);
      fb->places = {0, 1, 2};
      auto reg = interop::CaptureRegisteredScan(std::move(fb), schema);
      session.RegisterQuery("t", detail::QueryAccess::Make(session, std::make_shared<detail::Input>(reg->plan)));
    } else {
      auto tbl = std::make_shared<interop::TableInMemory>();
      tbl->schema = schema;
      tbl->rows = static_cast<uint64_t>(kRows);
      tbl->dictionary_columns = {1, 0, 0};
      tbl->open = [&](std::span<const size_t> cols) {
        auto out = std::make_shared<interop::ForeignBatches>();
        out->places = {cols.begin(), cols.end()};
        out->schema.value = rs;
        out->arrays.push_back(ra);
        return out;
      };
      tbl->look = [open = tbl->open](std::span<const size_t> cols, std::span<const uint64_t>, uint64_t) {
        return open(cols);
      };
      session.RegisterQuery("t", interop::ScanTable(session, tbl));
    }

    // 1. Validity-only queries must neither describe dictionaries nor decode any texts.
    hooks.described_dicts.store(0);
    hooks.decoded_texts.store(0);
    CHECK(Number(session.Sql("SELECT count(k) FROM t").Collect()) == expected_non_null);
    CHECK(Number(session.Sql("SELECT count(*) FILTER (WHERE k IS NULL) FROM t").Collect()) == kRows - expected_non_null);
    CHECK(Number(session.Sql("SELECT count(*) FILTER (WHERE k IS NOT NULL) FROM t").Collect()) == expected_non_null);
    CHECK(Number(session.Sql("SELECT count(*) FROM t WHERE k IS NULL").Collect()) == kRows - expected_non_null);
    CHECK(Number(session.Sql("SELECT count(*) FROM t WHERE k IS NOT NULL").Collect()) == expected_non_null);
    CHECK(Number(session.Sql("SELECT count(k) FROM t WHERE x < 50").Collect()) == expected_x_lt_50_non_null);
    CHECK(hooks.described_dicts.load() == 0u);
    CHECK(hooks.decoded_texts.load() == 0u);

    // 2. Extremes, any_value, CASE WHEN equality, and first() must not decode texts when dictionary is non-empty.
    auto first_text = [](const Table& tbl, size_t col) -> std::optional<std::string> {
      CHECK(tbl.num_rows() == 1u);
      const auto sv = detail::StringColumnView(detail::Columns(tbl.batches().front())[col]).Get(0);
      return sv ? std::optional<std::string>(*sv) : std::nullopt;
    };
    hooks.decoded_texts.store(0);
    const auto mm = session.Sql("SELECT min(k), max(k) FROM t").Collect();
    CHECK(first_text(mm, 0) == expected_min);
    CHECK(first_text(mm, 1) == expected_max);

    const auto av = session.Sql("SELECT any_value(k) FROM t").Collect();
    CHECK(first_text(av, 0).has_value() == expected_min.has_value());

    CHECK(Number(session.Sql("SELECT sum(CASE WHEN k = 'word_04' THEN 1 ELSE 0 END) FROM t").Collect()) ==
          expected_word04);

    const auto fr = session.Sql("SELECT first(k ORDER BY x) FROM t").Collect();
    CHECK(first_text(fr, 0) == expected_first);

    const auto grp = session.Sql("SELECT g, count(k), min(k), max(k) FROM t GROUP BY g ORDER BY g").Collect();
    CHECK(grp.num_rows() == 4u);
    int64_t grp_sum = 0;
    for (const auto& b : grp.batches()) {
      const auto& c1 = detail::Columns(b)[1];
      for (uint64_t r = 0; r < b.num_rows(); ++r) {
        int64_t v = 0;
        std::memcpy(&v, c1.values.data() + (c1.offset + r) * sizeof(int64_t), sizeof(int64_t));
        grp_sum += v;
      }
    }
    CHECK(grp_sum == expected_non_null);

    if (!tc.empty_dict) CHECK(hooks.decoded_texts.load() == 0u);
  }

  // 3. Unvalidated ScanTable must still catch out-of-range indices and non-nullable violations on validity-only reads.
  auto check_invalid = [&](bool non_null_field, bool empty_dict, bool dict_nulls, bool oob) {
    std::string dbytes = empty_dict ? "" : "ab";
    std::vector<int32_t> doff = empty_dict ? std::vector<int32_t>{0} : std::vector<int32_t>{0, 1, 2};
    std::vector<uint8_t> dval = {0x01};  // entry 0 valid, entry 1 null
    std::vector<int32_t> codes = {0, oob ? 5 : 1, 0, 0};
    std::vector<uint8_t> ival = {0x0b};  // row 2 null
    const void* dbufs[3] = {dict_nulls ? dval.data() : nullptr, doff.data(), dbytes.empty() ? nullptr : dbytes.data()};
    const void* cbufs[2] = {(non_null_field && !dict_nulls) ? ival.data() : nullptr, codes.data()};
    const void* rbufs[1] = {nullptr};
    ArrowSchema ds{"u", "", nullptr, ARROW_FLAG_NULLABLE, 0, nullptr, nullptr, drop_s, nullptr};
    ArrowSchema ks{"i", "k", nullptr, non_null_field ? 0 : ARROW_FLAG_NULLABLE, 0, nullptr, &ds, drop_s, nullptr};
    ArrowSchema* fps[1] = {&ks};
    ArrowSchema rs{"+s", "", nullptr, 0, 1, fps, nullptr, drop_s, nullptr};
    ArrowArray da{empty_dict ? 0 : 2, dict_nulls ? 1 : 0, 0, 3, 0, dbufs, nullptr, nullptr, drop_a, nullptr};
    ArrowArray ka{4, (non_null_field && !dict_nulls) ? 1 : 0, 0, 2, 0, cbufs, nullptr, &da, drop_a, nullptr};
    ArrowArray* ch[1] = {&ka};
    ArrowArray ra{4, 0, 0, 1, 1, rbufs, ch, nullptr, drop_a, nullptr};
    auto tbl = std::make_shared<interop::TableInMemory>();
    tbl->schema = {{Field{"k", Type::Utf8, !non_null_field, {}}}, {}};
    tbl->rows = 4;
    tbl->dictionary_columns = {1};
    tbl->open = [&](std::span<const size_t> cols) {
      auto out = std::make_shared<interop::ForeignBatches>();
      out->places = {cols.begin(), cols.end()};
      out->schema.value = rs;
      out->arrays.push_back(ra);
      return out;
    };
    Session session(runtime);
    session.RegisterQuery("bad", interop::ScanTable(session, tbl));
    bool threw = false;
    try {
      if (non_null_field) {
        const auto budget = std::make_shared<detail::QueryBudget>(std::make_shared<detail::MemoryLedger>(), UINT64_MAX);
        const std::shared_ptr<void> owner;
        (void)interop::ReadKeyValidity(ks, ka, Field{"k", Type::Utf8, false, {}}, 0, 4, {owner, budget, false}, false);
      } else {
        (void)session.Sql("SELECT count(k) FROM bad").Collect();
      }
    } catch (const EngineError& e) {
      threw = e.code() == ErrorCode::Invalid;
    }
    CHECK(threw);
  };
  check_invalid(false, false, false, true);   // OOB index, no nulls
  check_invalid(false, false, true, true);    // OOB index, dict has nulls
  check_invalid(false, true, false, false);   // empty dict with non-null index
  check_invalid(true, false, false, false);   // non-nullable field with index null
  check_invalid(true, false, true, false);    // non-nullable field with dict null
}
}  // namespace

int main() {
  const auto runtime = MakeTestRuntime({4, 1, 512 << 20});
  try {
    RUN(ManyThreads(runtime));
    RUN(ThePlannerSeesTheSameRows(runtime));
    RUN(TextsCountAsWork(runtime));
    RUN(AGroupingLooksAtItsKeys(runtime));
    RUN(ExtremesBesideDamagedEntries(runtime));
    RUN(DictionaryPredicatesAndHydration(runtime));
    RUN(CharLengthsSkipOrdinaryAndGateCache(runtime));
    RUN(LazySharedDictionariesAtTwoMiB(runtime));
    RUN(DictionaryCountNullAndExtremesWithoutUnpacking(runtime));
    RUN(Failures(runtime));
    RUN(DamageInDroppedRows(runtime));
    RUN(DamageAtTheEndOfAPart(runtime));
  } catch (const std::exception& e) {
    std::cerr << e.what() << '\n';
    return 1;
  }
}
