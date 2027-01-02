// SPDX-License-Identifier: MIT
// Parquet files that the application takes instead of a path: which calls it gets, also when something fails, and
// what the description of the file says.
#include <algorithm>
#include <atomic>
#include <chrono>
#include <cmath>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <functional>
#include <iostream>
#include <iterator>
#include <latch>
#include <span>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include "array_fixture.h"
#include "check.h"
#include "host_defaults.h"
#include "quixote/error.h"
#include "quixote/file.h"
#include "quixote/parquet.h"
#include "quixote/query.h"
#include "quixote/sql.h"
#include "run_test.h"
#include "runtime.h"
#include "runtime_factory.h"
#include "test_platform.h"
#include "nested_copy.h"
#include "parquet/output_file.h"
#include "utf8.h"
#include "vendor/parquet/parquet_types.h"
#include "vendor/thrift/protocol/TCompactProtocol.h"
#include "vendor/thrift/transport/TBufferTransports.h"

using namespace quixote;
using namespace std::chrono_literals;
namespace format = quixote::detail::parquet_format;

namespace {
struct HostError : std::runtime_error { using std::runtime_error::runtime_error; };

// Keeps the bytes and checks the promises that hold for every write.
class MemoryOutput : public OutputFile {
 public:
  void Write(std::span<const std::byte> part, const CancelToken& cancel) override {
    const Call call(*this);
    CHECK(!part.empty() && !finishes && !abandons);
    CHECK(std::this_thread::get_id() != caller);
    ++writes;
    if (on_write) on_write(cancel);
    bytes.append(reinterpret_cast<const char*>(part.data()), part.size());
  }
  void Finish(const CancelToken& cancel) override {
    const Call call(*this);
    CHECK(!finishes && !abandons);
    CHECK(std::this_thread::get_id() != caller);
    ++finishes;
    if (on_finish) on_finish(cancel);
  }
  void Abandon() noexcept override {
    if (running || finishes) broken = true;
    ++abandons;
  }
  std::function<void(const CancelToken&)> on_write, on_finish;
  std::string bytes;
  std::thread::id caller = std::this_thread::get_id();
  int writes = 0, finishes = 0, abandons = 0;
  std::atomic<int> running = 0;
  std::atomic<bool> broken = false;

 private:
  struct Call {
    explicit Call(MemoryOutput& file) : file(file) { if (file.running++) file.broken = true; }
    ~Call() { --file.running; }
    MemoryOutput& file;
  };
};

format::FileMetaData Footer(const std::string& bytes, uint64_t footer_bytes) {
  CHECK(bytes.size() > 12 && bytes.starts_with("PAR1") && bytes.ends_with("PAR1"));
  uint32_t size = 0;
  for (int i = 0; i < 4; ++i) size |= uint32_t(uint8_t(bytes[bytes.size() - 8 + i])) << (8 * i);
  CHECK(size == footer_bytes);
  using Transport = quixote_thrift::thrift::transport::TMemoryBuffer;
  auto wire = std::make_shared<Transport>(
      reinterpret_cast<uint8_t*>(const_cast<char*>(bytes.data())) + bytes.size() - 8 - size, size, Transport::OBSERVE);
  quixote_thrift::thrift::protocol::TCompactProtocolT<Transport> protocol(wire);
  format::FileMetaData footer;
  CHECK(footer.read(&protocol) == size);
  return footer;
}

struct Written { ParquetFileInfo info; std::string bytes; };
Written Write(const Query& query, ParquetWriteOptions options = {}) {
  auto file = std::make_shared<MemoryOutput>();
  Written result;
  result.info = WriteParquet(query, file, std::move(options), {.max_contexts = 1});
  CHECK(!file->broken && file->finishes == 1 && !file->abandons && file.use_count() == 1);
  CHECK(result.info.bytes == file->bytes.size());
  result.bytes = std::move(file->bytes);
  // The description never says anything else than the footer.
  const auto footer = Footer(result.bytes, result.info.footer_bytes);
  CHECK(uint64_t(footer.num_rows) == result.info.rows);
  for (size_t c = 0; c < result.info.columns.size(); ++c) {
    uint64_t stored = 0, values = 0, nulls = 0, nans = 0;
    bool any = false, all_low = true, all_high = true, exact_low = false, exact_high = false;
    for (const auto& group : footer.row_groups) {
      CHECK(group.columns.size() == result.info.columns.size());
      const auto& chunk = group.columns[c].meta_data;
      CHECK(chunk.path_in_schema == result.info.columns[c].path);
      stored += chunk.total_compressed_size, values += chunk.num_values, nulls += chunk.statistics.null_count;
      const auto& statistics = chunk.statistics;
      nans += statistics.nan_count;
      if (statistics.null_count + statistics.nan_count == chunk.num_values) continue;
      any = true;
      all_low &= statistics.__isset.min_value, all_high &= statistics.__isset.max_value;
      exact_low |= statistics.is_min_value_exact, exact_high |= statistics.is_max_value_exact;
    }
    const auto& info = result.info.columns[c];
    CHECK(info.bytes == stored && info.values == values && info.nulls == nulls && info.nans.value_or(0) == nans);
    CHECK(info.min.has_value() == (any && all_low) && info.max.has_value() == (any && all_high));
    CHECK((exact_low || !info.min_exact) && (exact_high || !info.max_exact));
    // With one row group, its limits are those of the file. Texts are stored as they are.
    if (footer.row_groups.size() == 1 && info.type.has_byte_offsets()) {
      const auto& statistics = footer.row_groups[0].columns[c].meta_data.statistics;
      if (info.min) CHECK(info.min->as_string() == statistics.min_value && info.min_exact == statistics.is_min_value_exact);
      if (info.max) CHECK(info.max->as_string() == statistics.max_value && info.max_exact == statistics.is_max_value_exact);
    }
  }
  return result;
}
ParquetColumnInfo Column(Session& session, const std::string& sql, ParquetWriteOptions options = {}) {
  auto info = Write(session.Sql(sql), std::move(options)).info;
  CHECK(info.columns.size() == 1);
  return std::move(info.columns[0]);
}
std::string Text(Session& session, const std::string& sql) {
  const auto table = session.Sql(sql).Collect();
  CHECK(table.num_rows() == 1);
  const auto text = detail::StringAt(detail::Columns(table.batches()[0])[0], 0);
  return text ? std::string(*text) : "NULL";
}
std::string Show(const std::optional<Value>& value) { return value ? value->ToString() : "none"; }
std::string Repeat(std::string_view text, int count) {
  std::string result;
  for (int i = 0; i < count; ++i) result += text;
  return result;
}

const char* kAllTypes = R"(
  SELECT n % 2 = 0 AS boolean, CAST(n % 100 - 50 AS TINYINT) AS i8, CAST(n - 400 AS SMALLINT) AS i16, CAST(n * 7 - 900 AS INTEGER) AS i32,
    n * 1000000007 - 5000000000 AS i64, CAST(n % 200 + 50 AS UTINYINT) AS u8, CAST(n + 64000 AS USMALLINT) AS u16,
    CAST(n + 4294960000 AS UINTEGER) AS u32, CAST(CAST('18446744073709550000' AS UBIGINT) + CAST(n AS UBIGINT) AS UBIGINT) AS u64,
    CAST(n / 7.0 - 3 AS DECIMAL(9, 2)) AS d4, CAST(n * 1000003 AS DECIMAL(18, 4)) - 5 AS d8,
    CAST(n * 1000003 AS DECIMAL(38, 6)) * -1 AS d16, DATE '1969-06-01' + CAST(n AS INTEGER) AS day,
    make_timestamp(1969, 12, 25 + n % 5, 23, n % 60, n % 59 + 0.25) AS stamp,
    CAST('row ' || n AS VARCHAR) AS text, CASE WHEN n % 3 = 0 THEN n END AS some, CAST(NULL AS BIGINT) AS nothing
  FROM (SELECT * FROM generate_series(1, 1000) AS s(n)) AS t)";

// The same file as at a path, and limits that are those of the rows.
void SameFileAndLimits(Session& session, const std::filesystem::path& dir) {
  const auto query = session.Sql(kAllTypes);
  int groups = 0;
  for (const auto compression : {ParquetCompression::Zstd, ParquetCompression::Uncompressed}) {
    const ParquetWriteOptions options{.compression = compression, .row_group_rows = 300, .page_rows = 70};
    const auto written = Write(query, options);
    const auto path = (dir / "same.parquet").string();
    WriteParquet(query, path, {.compression = compression, .row_group_rows = 300, .page_rows = 70, .overwrite = true}, {.max_contexts = 1});
    std::ifstream input(path, std::ios::binary);
    CHECK(std::string(std::istreambuf_iterator<char>(input), {}) == written.bytes);
    CHECK(written.info.rows == 1000);
    groups = Footer(written.bytes, written.info.footer_bytes).row_groups.size();
    const auto& fields = query.schema().fields;
    CHECK(written.info.columns.size() == fields.size());
    for (size_t c = 0; c < fields.size(); ++c) {
      const auto& info = written.info.columns[c];
      const auto name = fields[c].name;
      CHECK(info.path == std::vector{name} && info.type == fields[c].type && !info.field_id && !info.nans);
      const auto limit = [&](const char* function) {
        return Text(session, "SELECT CAST(" + std::string(function) + "(" + name + ") AS VARCHAR) FROM (" + kAllTypes + ") AS q");
      };
      if (name == "nothing") {
        CHECK(!info.min && !info.max && info.nulls == 1000);
        continue;
      }
      if (Show(info.min) != limit("min") || Show(info.max) != limit("max") || !info.min_exact || !info.max_exact)
        throw std::runtime_error("wrong limits of " + name + ": " + Show(info.min) + " and " + Show(info.max));
      CHECK(info.min->type() == info.type && info.max->type() == info.type);
      CHECK(info.nulls == (name == "some" ? 667u : 0u) && info.values == 1000);
    }
  }
  CHECK(groups == 4);
}

void LimitsOfLongTexts(Session& session) {
  // Byte 256 is in the middle of a character. The limits are whole characters.
  auto info = Column(session, "SELECT 'a' || repeat('é', 200) AS x");
  CHECK(info.min->as_string() == "a" + Repeat("é", 127) && !info.min_exact);
  CHECK(info.max->as_string() == "a" + Repeat("é", 126) + "ê" && !info.max_exact);
  CHECK(info.values == 1 && !info.nulls);
  // No text is larger than the last character, so there is no limit above it. Then the file has none either.
  const ParquetWriteOptions one_by_one{.row_group_rows = 1, .page_rows = 1};
  const std::string last = "repeat(chr(1114111), 100)";
  info = Column(session, "SELECT " + last + " AS x");
  CHECK(info.min && !info.min_exact && !info.max && !info.max_exact);
  for (const auto* rows : {"('b'), (NULL), (%)", "(%), ('b'), (NULL)"}) {
    std::string values = rows;
    values.replace(values.find('%'), 1, last);
    info = Column(session, "SELECT x FROM (VALUES " + values + ") AS v(x)", one_by_one);
    CHECK(info.min->as_string() == "b" && info.min_exact && !info.max && info.nulls == 1);
  }
  // A short text can be both the limit of its row group and the real extreme of the file.
  info = Column(session, "SELECT x FROM (VALUES ('b'), ('a' || repeat('b', 300)), ('c')) AS v(x)", one_by_one);
  CHECK(info.min->as_string() == "a" + Repeat("b", 255) && !info.min_exact);
  CHECK(info.max->as_string() == "c" && info.max_exact);
  // One row group has the limit as a value, and another one only has a longer text that was cut to it.
  for (const auto* lengths : {"(256), (300)", "(300), (256)"}) {
    info = Column(session, "SELECT repeat('a', n) AS x FROM (VALUES " + std::string(lengths) + ") AS v(n)", one_by_one);
    CHECK(info.min->as_string() == Repeat("a", 256) && info.min_exact);
    CHECK(info.max->as_string() == Repeat("a", 255) + "b" && !info.max_exact);
  }
  // An empty text is a value and not a missing limit.
  info = Column(session, "SELECT x FROM (VALUES ('')) AS v(x)");
  CHECK(info.min->as_string().empty() && info.max->as_string().empty() && info.min_exact && info.max_exact);
}

void LimitsOfBytes(Session& session) {
  const auto bytes = [&](std::vector<std::string> values) {
    auto ledger = std::make_shared<detail::MemoryLedger>();
    auto budget = std::make_shared<detail::QueryBudget>(ledger, 1 << 20);
    const Schema schema{{{"x", Type::Binary(), false, {}}}, {}};
    const std::vector<detail::Column> columns{
        detail::MakeStrings(budget, values.size(), 4, [&](size_t i) { return detail::StringValue(values[i]); })};
    auto batch = detail::MakeBatch(budget, schema, values.size(), columns);
    auto info = Write(session.FromTable(Table::FromBatches(schema, {std::move(batch)}))).info;
    CHECK(info.columns.size() == 1);
    return std::move(info.columns[0]);
  };
  auto info = bytes({std::string(300, '\xff')});
  CHECK(info.type == Type::Binary() && info.min->as_string() == std::string(256, '\xff') && !info.min_exact && !info.max);
  info = bytes({std::string(255, '\xff') + "ab", std::string("\0", 1)});
  CHECK(info.min->as_string() == std::string("\0", 1) && info.min_exact);
  CHECK(info.max->as_string() == std::string(255, '\xff') + "b" && !info.max_exact);
}

void LimitsOfFloats(Session& session) {
  // The limits of a DOUBLE and of a FLOAT column with these values.
  const auto columns = [&](const std::string& values) {
    auto info = Write(session.Sql("SELECT CAST(x AS DOUBLE) AS d, CAST(x AS FLOAT) AS f FROM (VALUES " + values + ") AS v(x)"),
                      {.row_group_rows = 1, .page_rows = 1}).info;
    CHECK(info.columns.size() == 2 && info.columns[0].type == Type::Float64 && info.columns[1].type == Type::Float32);
    return std::move(info.columns);
  };
  for (const auto& info : columns("('nan'), ('2.5'), ('-1')")) {
    CHECK(info.nans == 1u && info.min->as_double() == -1 && info.max->as_double() == 2.5);
    CHECK(!info.min_exact && !info.max_exact);
  }
  for (const auto& info : columns("('nan'), (NULL), ('nan')"))
    CHECK(info.nans == 2u && info.nulls == 1 && info.values == 3 && !info.min && !info.max);
  // Both zeros are equal, and the limits hold for either.
  for (const auto* zero : {"('0.0')", "('-0.0')", "('0.0'), ('-0.0')"})
    for (const auto& info : columns(zero)) {
      CHECK(info.nans == 0u && std::signbit(info.min->as_double()) && !std::signbit(info.max->as_double()));
      CHECK(info.min->as_double() == 0 && info.max->as_double() == 0);
    }
  for (const auto& info : columns("('inf'), ('-inf')"))
    CHECK(info.min->as_double() == -INFINITY && info.max->as_double() == INFINITY);
}

void LimitsOfNothing(Session& session) {
  auto info = Column(session, "SELECT CAST(x AS BIGINT) AS x FROM (VALUES (NULL), (NULL), (7), (NULL)) AS v(x)", {.row_group_rows = 2, .page_rows = 1});
  CHECK(info.min->as_int64() == 7 && info.max->as_int64() == 7 && info.min_exact && info.nulls == 3 && info.values == 4);
  info = Column(session, "SELECT CAST(NULL AS VARCHAR) AS x FROM (VALUES (1), (2)) AS v(x)");
  CHECK(!info.min && !info.max && !info.min_exact && info.nulls == 2 && info.values == 2);
  const auto empty = Write(session.Sql("SELECT n, 'a' AS s, list(n) AS l FROM generate_series(1, 0) AS g(n) GROUP BY n"), {.field_ids = {{4}, {5}, {6, 7}}});
  CHECK(empty.info.rows == 0 && empty.info.columns.size() == 3 && Footer(empty.bytes, empty.info.footer_bytes).row_groups.empty());
  for (const auto& column : empty.info.columns)
    CHECK(column.field_id && !column.bytes && !column.values && !column.nulls && !column.min && !column.max);
}

void LimitsOfDecimals(Session& session) {
  for (const auto& [type, least, greatest] : std::vector<std::array<std::string, 3>>{
           {"DECIMAL(9, 2)", "-1234567.89", "9999999.99"},
           {"DECIMAL(18, 2)", "-1234567890123456.78", "9999999999999999.99"},
           {"DECIMAL(38, 2)", "-123456789012345678901234567890123456.78", "999999999999999999999999999999999999.99"}}) {
    const auto info = Column(session, "SELECT CAST(x AS " + type + ") AS x FROM (VALUES ('0'), ('" + least + "'), ('" + greatest + "'), ('-1')) AS v(x)",
                             {.row_group_rows = 2, .page_rows = 1});
    CHECK(Show(info.min) == least && Show(info.max) == greatest && info.min_exact && info.max_exact);
  }
}

// The file stores these types in the form of others. The limits have the type of the column again.
void LimitsOfConvertedTypes(Session& session) {
  const auto rows = session.Sql("SELECT x, d FROM (VALUES ('b', DATE '1969-12-30'), ('a', DATE '2024-02-29')) AS v(x, d)");
  for (const auto& type : {Type::LargeUtf8(), Type::Binary(), Type::LargeBinary()}) {
    const auto info = Write(rows.Select({Col("x").Cast(type).Alias("x")})).info.columns.at(0);
    CHECK(info.type == type && info.min->type() == type && info.min->as_string() == "a" && info.max->as_string() == "b");
  }
  const auto info = Write(rows.Select({Col("d").Cast(Type::Date64()).Alias("d")})).info.columns.at(0);
  CHECK(info.type == Type::Date64() && info.min->type() == Type::Date64());
  CHECK(info.min->as_int64() == -2 * 86'400'000LL && info.max->as_int64() == 19782 * 86'400'000LL && info.min_exact);

  // The file has milliseconds where a column has seconds.
  const auto times = Write(session.Sql("SELECT CAST(d AS TIMESTAMP(0)) AS s, CAST(d AS TIMESTAMP(9)) AS n "
                                       "FROM (VALUES (DATE '1969-12-30'), (DATE '2024-02-29')) AS v(d)")).info.columns;
  CHECK(times.at(0).min->as_int64() == -2 * 86'400LL && times.at(0).max->as_int64() == 19782 * 86'400LL);
  CHECK(times.at(1).min->as_int64() == -2 * 86'400'000'000'000LL && times.at(1).max->as_int64() == 19782 * 86'400'000'000'000LL);
}

// Each stored part has an entry and an ID of its own. The groups that Parquet puts inside lists and maps have none.
void PartsOfColumns(Session& session) {
  // Row 1: ['b', NULL, 'a'], {x: 15, inner: {y: 2020-01-02}}, {'k': 10}. Row 2: [], {x: NULL, inner: {y: 2019-01-02}},
  // {'a': 5, 'z': NULL}. Row 3: all NULL.
  auto ledger = std::make_shared<detail::MemoryLedger>();
  auto budget = std::make_shared<detail::QueryBudget>(ledger, 1 << 20);
  const auto numbers = [](Type type, std::vector<Cell> cells) {
    return detail::Columns(FixtureBatch({{{"x", type, true, {}}}, {}}, {std::move(cells)}))[0];
  };
  const auto texts = [&](std::vector<detail::StringValue> values) {
    return detail::MakeStrings(budget, values.size(), 4, [&](size_t i) { return values[i]; });
  };
  // `present` has a bit for each of the three rows.
  const auto parent = [&](const Type& type, int present, std::vector<int32_t> offsets, std::vector<detail::Column> parts) {
    detail::Column column;
    auto valid = detail::MutableBuffer::Allocate(budget, 1);
    *valid.data() = std::byte(present);
    column.validity = std::move(valid).Freeze();
    if (!offsets.empty()) {
      auto copy = detail::MutableBuffer::Allocate(budget, offsets.size() * sizeof(int32_t));
      std::memcpy(copy.data(), offsets.data(), copy.size());
      column.offsets = std::move(copy).Freeze();
    }
    column.children = detail::NestedColumns::Make(budget, type, 3, [&](size_t c) {
      return detail::StoredField(type.fields()[c], parts[c]);
    });
    return column;
  };
  const auto list = Type::List(Type::Utf8), map = Type::Map(Type::Utf8, Type::Int64);
  const auto inner = Type::Struct({{"y", Type::Date32, true, {}}});
  const auto point = Type::Struct({{"x", Type::Int64, true, {}}, {"inner", inner, true, {}}});
  const Schema schema{{{"id", Type::Int64, false, {}}, {"tags", list, true, {}}, {"point", point, true, {}}, {"m", map, true, {}}}, {}};
  const std::vector<detail::Column> columns{
      numbers(Type::Int64, {1, 2, 3}), parent(list, 0b011, {0, 3, 3, 3}, {texts({"b", {}, "a"})}),
      parent(point, 0b011, {}, {numbers(Type::Int64, {15, {}, {}}), parent(inner, 0b011, {}, {numbers(Type::Date32, {18263, 17898, {}})})}),
      parent(map, 0b011, {0, 1, 3, 3}, {parent(map.fields()[0].type, 0b111, {}, {texts({"k", "a", "z"}), numbers(Type::Int64, {10, 5, {}})})})};
  const auto query = session.FromTable(Table::FromBatches(schema, {detail::MakeBatch(budget, schema, 3, columns)}));
  const auto written = Write(query, {.row_group_rows = 2, .page_rows = 1, .field_ids = {{0}, {10, 11}, {20, 21, 22, 23}, {30, 31, 32}}});
  using Path = std::vector<std::string>;
  const std::vector<std::pair<Path, int32_t>> leaves{
      {{"id"}, 0}, {{"tags", "list", "element"}, 11}, {{"point", "x"}, 21}, {{"point", "inner", "y"}, 23},
      {{"m", "key_value", "key"}, 31}, {{"m", "key_value", "value"}, 32}};
  CHECK(written.info.columns.size() == leaves.size());
  for (size_t i = 0; i < leaves.size(); ++i)
    CHECK(written.info.columns[i].path == leaves[i].first && written.info.columns[i].field_id == leaves[i].second);
  const auto& tags = written.info.columns[1];
  CHECK(tags.values == 5 && tags.nulls == 3 && tags.min->as_string() == "a" && tags.max->as_string() == "b");
  const auto& day = written.info.columns[3];
  CHECK(Show(day.min) == "2019-01-02" && Show(day.max) == "2020-01-02" && day.nulls == 1);
  CHECK(Show(written.info.columns[4].min) == "a" && Show(written.info.columns[5].max) == "10");

  std::vector<std::pair<std::string, std::optional<int32_t>>> names;
  for (const auto& node : Footer(written.bytes, written.info.footer_bytes).schema)
    names.emplace_back(node.name, node.__isset.field_id ? std::optional(node.field_id) : std::nullopt);
  CHECK((names == std::vector<std::pair<std::string, std::optional<int32_t>>>{
      {"schema", {}}, {"id", 0}, {"tags", 10}, {"list", {}}, {"element", 11}, {"point", 20}, {"x", 21}, {"inner", 22}, {"y", 23},
      {"m", 30}, {"key_value", {}}, {"key", 31}, {"value", 32}}));

  // A scan by ID finds each column under another name and at another place, and writes the same file again.
  const auto bytes = std::make_shared<const std::string>(written.bytes);
  session.RegisterQuery("renamed", ScanParquet(session, {{.file = MemoryFile(std::as_bytes(std::span(*bytes)), bytes)}}, {.columns = {
      {.name = "a", .type = map, .field_ids = {30, 31, 32}}, {.name = "b", .type = point, .field_ids = {20, 21, 22, 23}},
      {.name = "tags", .type = Type::Int64, .nullable = false, .field_ids = {0}}, {.name = "id", .type = list, .field_ids = {10, 11}}}}));
  const auto again = session.Sql("SELECT tags AS id, id AS tags, b AS point, a AS m FROM renamed");
  CHECK(Write(again, {.row_group_rows = 2, .page_rows = 1, .field_ids = {{0}, {10, 11}, {20, 21, 22, 23}, {30, 31, 32}}}).bytes == written.bytes);
}

// The error is the one of the first thing that failed, and the file hears of it once.
template <class Error>
void Fails(const Query& query, const std::shared_ptr<MemoryOutput>& file, ParquetWriteOptions options, const std::string& message,
           bool abandoned = true) {
  bool failed = false;
  try { (void)WriteParquet(query, file, std::move(options), {.memory_limit = 4 << 20}); }
  catch (const Error& error) {
    failed = std::string(error.what()).find(message) != std::string::npos;
    if (!failed) std::cerr << "got: " << error.what() << "\n";
  }
  CHECK(failed && !file->broken && !file->running && file.use_count() == 1);
  CHECK(file->abandons == abandoned && file->finishes == !abandoned);
}

void WrongOptions(Session& session) {
  const auto query = session.Sql("SELECT n AS a, list(n) AS b FROM generate_series(1, 2) AS g(n) GROUP BY n");
  const auto rejects = [&](ParquetWriteOptions options, const std::string& message) {
    auto file = std::make_shared<MemoryOutput>();
    Fails<EngineError>(query, file, std::move(options), message);
    CHECK(!file->writes);
  };
  rejects({.overwrite = true}, "overwrite");
  rejects({.page_rows = 0}, "page_rows must be between 1 and 126322567");
  rejects({.row_group_rows = 0}, "row_group_rows must be between 1 and 2147483647");
  rejects({.row_group_rows = 1000}, "a row group of 1000 rows (row_group_rows) cannot hold a page of 8192 (page_rows); set page_rows to at most 1000");
  rejects({.field_ids = {{1}}}, "1 lists for 2 columns");
  rejects({.field_ids = {{1}, {2}}}, "column b needs 2 IDs and has 1");
  rejects({.field_ids = {{1, 2}, {3, 4}}}, "column a needs 1 IDs and has 2");
  rejects({.field_ids = {{-1}, {2, 3}}}, "column a has a negative ID");
  rejects({.field_ids = {{1}, {2, 1}}}, "field ID 1 occurs twice");
  // Each column stays within the per-type nested field limit (2^16 - 2 = 65,534 fields), while 17
  // columns together exceed ParquetSchemaLimits::nodes (1<<20).
  auto wide = Type::Int64;
  for (int level = 0; level < 15; ++level) wide = Type::Struct({{"a", wide, true, {}}, {"b", wide, true, {}}});
  Schema wide_schema;
  for (int c = 0; c < 17; ++c) wide_schema.fields.push_back({"x" + std::to_string(c), wide, true, {}});
  auto file = std::make_shared<MemoryOutput>();
  Fails<EngineError>(session.FromTable(Table::FromBatches(wide_schema, {})), file,
                     {.field_ids = std::vector<std::vector<int32_t>>(17, {1})}, "too large");
  bool failed = false;
  try { (void)WriteParquet(query, std::shared_ptr<OutputFile>()); }
  catch (const EngineError& error) { failed = error.code() == ErrorCode::Invalid; }
  CHECK(failed);
}

void FailingCalls(Session& session) {
  const auto query = session.Sql("SELECT n, 'text ' || n AS s FROM generate_series(1, 20) AS g(n)");
  const ParquetWriteOptions options{.row_group_rows = 10, .page_rows = 2};
  auto good = std::make_shared<MemoryOutput>();
  (void)WriteParquet(query, good, options);
  CHECK(good->writes > 5);
  for (int call = 1; call <= good->writes; ++call) {
    auto file = std::make_shared<MemoryOutput>();
    file->on_write = [&](const CancelToken&) { if (file->writes == call) throw HostError("write " + std::to_string(call)); };
    Fails<HostError>(query, file, options, "write " + std::to_string(call));
    CHECK(file->writes == call);
    file->on_write = nullptr;
  }
  auto file = std::make_shared<MemoryOutput>();
  file->on_finish = [](const CancelToken&) { throw HostError("lost the connection"); };
  Fails<HostError>(query, file, options, "lost the connection", false);
}

// A source of rows that fails after some batches.
class FailingSource final : public BatchSource {
 public:
  FailingSource(Batch batch, int good, std::function<void()> before) : batch_(std::move(batch)), good_(good), before_(std::move(before)) {}
  const Schema& schema() const override { return batch_.schema(); }
  std::optional<Batch> Next() override {
    if (good_--) return batch_;
    if (before_) before_();
    throw HostError("the rows are gone");
  }
  void RequestCancel() noexcept override {}
 private:
  const Batch batch_;
  int good_;
  std::function<void()> before_;
};

// Needs an I/O thread for the rows and one for the file, because both wait here.
void FailingRows(const std::shared_ptr<Runtime>& runtime) {
  Session session(runtime);
  const Schema schema{{{"x", Type::Int64, false, {}}}, {}};
  const auto batch = FixtureBatch(schema, {std::vector<Cell>(1000, 5)});
  // Before the first byte, and while a write waits, which hears of it.
  Fails<HostError>(session.FromSource(std::make_shared<FailingSource>(batch, 0, nullptr)), std::make_shared<MemoryOutput>(), {}, "the rows are gone");
  auto file = std::make_shared<MemoryOutput>();
  std::latch writing(1), told(1);
  file->on_write = [&](const CancelToken& cancel) {
    const auto connection = cancel.OnCancel([&] { told.count_down(); });
    writing.count_down();
    told.wait();
    file->on_write = nullptr;
  };
  Fails<HostError>(session.FromSource(std::make_shared<FailingSource>(batch, 3, [&] { writing.wait(); })), file,
                   {.row_group_rows = 1000, .page_rows = 1000}, "the rows are gone");
  CHECK(file->writes == 1);
}

// After three rows, the LIMIT needs no more of the source, but the read that has begun can still fail. The application
// must not publish a file for a query that then reports an error, so Finish waits for that read.
void FinishComesAfterEverythingElse() {
  const Schema schema{{{"x", Type::Int64, false, {}}}, {}};
  const auto batch = FixtureBatch(schema, {std::vector<Cell>(5, 7)});
  // Hands on the first rows once the source is at its second read. After the LIMIT there would be none.
  struct Pass final : FunctionEvaluator {
    explicit Pass(std::latch& l) : began(l) {}
    Batch Evaluate(const Batch& arguments) override { began.wait(); return arguments; }
    void RequestCancel() noexcept override {}
    std::latch& began;
  };
  const auto runtime = MakeTestRuntime({4, 2, 64 << 20});
  Session session(runtime, 4 << 20);
  std::latch began(1), may_end(1);
  session.RegisterFunction("acme_pass", {{Type::Int64}, Type::Int64, [&](const CallRequest&) { return std::make_shared<Pass>(began); }});
  const auto source = std::make_shared<FailingSource>(batch, 1, [&] { began.count_down(); may_end.wait(); });
  const auto file = std::make_shared<MemoryOutput>();
  std::thread other([&] {
    began.wait();
    // Meanwhile the same thread for I/O reads these. A Finish that did not wait would come before the last of them.
    for (int i = 0; i < 50; ++i)
      try { (void)session.FromSource(std::make_shared<FailingSource>(batch, 1, nullptr)).Collect(); }
      catch (const HostError&) {}
    may_end.count_down();
  });
  Fails<HostError>(session.Sql("SELECT acme_pass(x) AS x FROM s LIMIT 3", {{"s", session.FromSource(source)}}), file, {}, "the rows are gone");
  other.join();
}

void Cancels(const std::shared_ptr<Runtime>& runtime) {
  Session session(runtime);
  const auto query = session.Sql("SELECT n FROM generate_series(1, 50000) AS g(n)");
  // During a write that waits. It returns as if nothing had happened, or throws an error of its own.
  for (const bool throws : {false, true}) {
    auto file = std::make_shared<MemoryOutput>();
    file->on_write = [&, throws](const CancelToken& cancel) {
      std::latch told(1);
      const auto connection = cancel.OnCancel([&] { told.count_down(); });
      std::thread([&] { session.Cancel(); }).join();
      told.wait();
      CHECK(cancel.cancelled());
      if (throws) throw HostError("upload stopped");
    };
    Fails<EngineError>(query, file, {}, "cancelled");
    CHECK(file->writes == 1);
  }
  // During the last call, only its own outcome counts.
  CancelToken kept;
  for (const bool throws : {false, true}) {
    auto file = std::make_shared<MemoryOutput>();
    file->on_finish = [&, throws](const CancelToken& cancel) {
      std::latch told(1);
      const auto connection = cancel.OnCancel([&] { told.count_down(); });
      std::thread([&] { session.Cancel(); }).join();
      told.wait();  // Another thread can tell it, also after Cancel() has returned.
      if (throws) throw HostError("nobody knows");
    };
    if (throws) Fails<HostError>(query, file, {}, "nobody knows", false);
    else CHECK(WriteParquet(query, file).rows == 50000 && file->finishes == 1 && !file->abandons);
  }
  // After it, nothing happens to the token, also if the cancel comes before the runtime knows of the end.
  MemoryOutput file;
  file.caller = {};
  file.on_finish = [&](const CancelToken& cancel) { kept = cancel; };
  detail::parquet_write::HostWriteFile target(file);
  target.Finish();
  target.RequestCancel();
  CHECK(target.finish_called() && !target.finish_error() && !kept.cancelled());
}

// A write that waits holds the query back, which then needs neither a thread nor more than a little memory.
void SlowFile(size_t threads) {
  auto runtime = MakeTestRuntime({threads, 1, 16 << 20});
  Session session(runtime, 4 << 20);
  const Schema schema{{{"x", Type::Int64, false, {}}, {"y", Type::Int64, true, {}}}, {}};
  const auto batch = FixtureBatch(schema, {std::vector<Cell>(8192, 17), std::vector<Cell>(8192)});
  const auto query = session.FromTable(Table::FromBatches(schema, std::vector<Batch>(100, batch)));
  std::latch writing(1), go_on(1);
  auto file = std::make_shared<MemoryOutput>();
  file->on_write = [&](const CancelToken&) {
    if (file->writes != 2) return;
    writing.count_down();
    go_on.wait();
  };
  ParquetFileInfo info;
  std::thread writer([&] {
    file->caller = std::this_thread::get_id();
    info = WriteParquet(query, file, {.compression = ParquetCompression::Uncompressed, .row_group_rows = 8192, .page_rows = 1024});
  });
  writing.wait();
  CHECK(runtime->stats().working_live_bytes < (4 << 20));
  // The other query needs the CPU threads, which wait for nothing.
  CHECK(session.Sql("SELECT sum(n) AS s FROM generate_series(1, 1000) AS g(n)").Collect().num_rows() == 1);
  CHECK(!file->finishes);
  go_on.count_down();
  writer.join();
  CHECK(info.rows == 819200 && file->finishes == 1 && !file->broken);
  CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
}

// A thread of the runtime must not wait for a write. It learns that before anything starts.
void FromAThreadOfTheRuntime() {
  auto runtime = MakeTestRuntime({2, 2, 64 << 20});
  Session session(runtime);
  const auto inner = session.Sql("SELECT 1 AS a");
  auto file = std::make_shared<MemoryOutput>();
  const Schema schema{{{"x", Type::Int64, false, {}}}, {}};
  const auto rows = session.FromSource(std::make_shared<FailingSource>(FixtureBatch(schema, {{1}}), 1, [&] {
    file->caller = std::this_thread::get_id();
    const auto reserved = runtime->stats().peak_reserved_bytes;
    Fails<EngineError>(inner, file, {}, "external thread");
    CHECK(runtime->stats().peak_reserved_bytes == reserved);  // A query that starts reserves its limit.
  }));
  bool failed = false;
  try { (void)rows.Collect({.memory_limit = 4 << 20}); } catch (const HostError&) { failed = true; }
  CHECK(failed && file->abandons == 1 && !file->writes);
}

// Code of the application can wait for another query. So a query that writes to a file of the application gets no more memory than
// its quarter, and one that writes to a path does.
void AnOwnFileGivesNoMoreMemory(const std::filesystem::path& dir) {
  struct Machine {  // It has enough memory.
    Machine() { detail::AvailableMemoryForTests() = []() noexcept { return std::optional(uint64_t{1} << 40); }; }
    ~Machine() { detail::AvailableMemoryForTests() = nullptr; }
  } const machine;
  for (const bool own : {false, true}) {
    const auto runtime = MakeTestRuntime({4, 2, 64 << 20, std::filesystem::absolute(dir) / "disk"});
    Session session(runtime, 16 << 20);
    detail::RuntimeAccess::LetQueriesGrow(session);
    const auto query = session.Sql("SELECT range * 7046029 % 1000000007 AS x, count(*) AS n FROM range(400000) GROUP BY 1");
    if (own) CHECK(WriteParquet(query, std::make_shared<MemoryOutput>()).rows == 400000);
    else WriteParquet(query, (dir / "grown.parquet").string());
    CHECK((runtime->stats().peak_reserved_bytes == 16 << 20) == own);
  }
}
}  // namespace

// A length of time is a number in the file, in whole seconds as well. Parquet has no seconds only for times.
void LimitsOfLengths(Session& session, const std::filesystem::path& dir) {
  const auto path = (dir / "lengths.parquet").string();
  for (const auto unit : {TimeUnit::Second, TimeUnit::Milli, TimeUnit::Micro, TimeUnit::Nano}) {
    const auto type = Type::Duration(unit);
    for (const auto& [low, high] : {std::pair<int64_t, int64_t>{-1500, 1000}, {INT64_MIN, INT64_MAX}, {1, 999}}) {
      session.RegisterQuery("ends", session.Sql("SELECT ? AS n UNION ALL SELECT ? UNION ALL SELECT 7", {Value::Int64(low), Value::Int64(high)}).Select({Col("n").Cast(type).Alias("x")}));
      const auto query = session.Sql("SELECT x, [x] AS l, {'a': x} AS st FROM ends");
      const auto written = Write(query);
      const auto file = Footer(written.bytes, written.info.footer_bytes);
      WriteParquet(query, path, {.overwrite = true});
      session.RegisterQuery("written", ScanParquet(session, path));
      CHECK(written.info.columns.size() == 3);
      for (size_t c = 0; c < 3; ++c) {
        const auto& info = written.info.columns[c];
        CHECK(info.type == type && info.min_exact && info.max_exact && info.min->type() == type);
        CHECK(info.min->as_int64() == low && info.max->as_int64() == high);
        // As the file has them, and as a scan of it finds them.
        const auto& statistics = file.row_groups[0].columns[c].meta_data.statistics;
        const auto number = [](const std::string& bytes) {
          int64_t value = 0;
          CHECK(bytes.size() == sizeof(value));
          std::memcpy(&value, bytes.data(), sizeof(value));
          return value;
        };
        CHECK(number(statistics.min_value) == low && number(statistics.max_value) == high);
      }
      CHECK(Text(session, "SELECT CAST(count(*) AS VARCHAR) FROM written WHERE x = '" + written.info.columns[0].min->ToString() + "' OR st.a = '" + written.info.columns[2].max->ToString() + "'") == "2");
    }
  }
}
int main() {
  char pattern[] = "quixote-output-XXXXXX";
  CHECK(mkdtemp(pattern));
  const std::filesystem::path dir(pattern);
  struct Cleanup { std::filesystem::path path; ~Cleanup() { std::filesystem::remove_all(path); } } cleanup{dir};
  auto runtime = MakeTestRuntime({4, 1, 256 << 20});
  {
    Session session(runtime);
    RUN(SameFileAndLimits(session, dir));
    RUN(LimitsOfLongTexts(session));
    RUN(LimitsOfBytes(session));
    RUN(LimitsOfFloats(session));
    RUN(LimitsOfNothing(session));
    RUN(LimitsOfDecimals(session));
    RUN(LimitsOfConvertedTypes(session));
    RUN(LimitsOfLengths(session, dir));
    RUN(PartsOfColumns(session));
    RUN(WrongOptions(session));
    RUN(FailingCalls(session));
  }
  RUN(FailingRows(MakeTestRuntime({4, 2, 64 << 20})));
  RUN(FinishComesAfterEverythingElse());
  RUN(Cancels(runtime));
  RUN(FromAThreadOfTheRuntime());
  RUN(AnOwnFileGivesNoMoreMemory(dir));
  for (const size_t threads : {1, 4}) RUN(SlowFile(threads));
  const auto stats = runtime->stats();
  CHECK(stats.working_live_bytes == 0 && stats.active_reserved_bytes == 0);
}
