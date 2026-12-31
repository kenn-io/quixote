// SPDX-License-Identifier: MIT
// How the Parquet writer stores a column: with a dictionary, as deltas or plain, and what it needs for nulls and lists.
// The footer says what it chose, and Quixote reads the rows of every file again. Other readers get a file with a column of
// each kind in tests/python/test_parquet_write_readers.py.
#include <algorithm>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <functional>
#include <limits>
#include <optional>
#include <random>
#include <set>
#include <string>
#include <vector>

#include "array_fixture.h"
#include "nested.h"
#include "parquet_compare.h"
#include "parquet_pages.h"
#include "run_test.h"
#include "runtime_factory.h"
#include "temporal.h"
#include "utf8.h"
#include "vendor/parquet/parquet_types.h"
#include "vendor/thrift/protocol/TCompactProtocol.h"
#include "vendor/thrift/transport/TBufferTransports.h"

using namespace quixote;

namespace {
namespace format = quixote::detail::parquet_format;
namespace thrift = quixote_thrift::thrift;
using Codec = ParquetCompression;
using Encoding = format::Encoding;
constexpr auto kPlain = Codec::Uncompressed;

// Returns how many of the bytes it takes.
template <class T>
size_t Decode(T& to, const std::byte* data, size_t bytes) {
  auto wire = std::make_shared<thrift::transport::TMemoryBuffer>(
      reinterpret_cast<uint8_t*>(const_cast<std::byte*>(data)), static_cast<uint32_t>(bytes));
  thrift::protocol::TCompactProtocolT<thrift::transport::TMemoryBuffer> protocol(wire);
  to.read(&protocol);
  return bytes - wire->available_read();
}

// What a file says about its columns.
struct Footer {
  explicit Footer(const std::string& path) : file(test::Load(path)) {
    uint32_t bytes;
    std::memcpy(&bytes, file->data() + file->size() - 8, 4);
    Decode(data, file->data() + file->size() - 8 - bytes, bytes);
  }
  const format::ColumnMetaData& chunk(size_t column = 0, size_t group = 0) const {
    return data.row_groups.at(group).columns.at(column).meta_data;
  }
  bool Has(Encoding::type encoding, size_t column = 0, size_t group = 0) const {
    return std::ranges::count(chunk(column, group).encodings, encoding);
  }
  bool Deltas(size_t column = 0) const { return Has(Encoding::DELTA_BINARY_PACKED, column); }
  bool Dictionary(size_t column = 0, size_t group = 0) const { return chunk(column, group).__isset.dictionary_page_offset; }
  std::vector<bool> Dictionaries() const {
    std::vector<bool> all;
    for (size_t c = 0; c < data.row_groups[0].columns.size(); ++c) all.push_back(Dictionary(c));
    return all;
  }
  int Entries(size_t group) const {  // Of the dictionary.
    format::PageHeader page;
    const auto at = static_cast<size_t>(chunk(0, group).dictionary_page_offset);
    Decode(page, file->data() + at, file->size() - at);
    return page.dictionary_page_header.num_values;
  }
  int64_t size() const { return chunk().total_compressed_size; }

  std::shared_ptr<const test::Bytes> file;
  format::FileMetaData data;
};

size_t Leaves(const Type& type) {
  if (!type.is_nested()) return 1;
  size_t all = 0;
  for (const auto& field : type.fields()) all += Leaves(field.type);
  return all;
}

// The footer says how many pages a column of floating-point numbers has, but only if all of them use its dictionary.
void CheckPageCounts(const Footer& footer) {
  for (const auto& group : footer.data.row_groups)
    for (const auto& column : group.columns) {
      const auto& meta = column.meta_data;
      const bool floating = meta.type == format::Type::FLOAT || meta.type == format::Type::DOUBLE;
      int32_t pages = 0, coded = 0;
      const auto start = static_cast<size_t>(meta.__isset.dictionary_page_offset ? meta.dictionary_page_offset : meta.data_page_offset);
      for (size_t at = start, end = start + static_cast<size_t>(meta.total_compressed_size); at < end;) {
        format::PageHeader page;
        at += Decode(page, footer.file->data() + at, end - at);
        at += static_cast<size_t>(page.compressed_page_size);
        if (page.type == format::PageType::DICTIONARY_PAGE) continue;
        CHECK(page.type == format::PageType::DATA_PAGE_V2);
        ++pages;
        coded += page.data_page_header_v2.encoding == Encoding::RLE_DICTIONARY;
      }
      CHECK(meta.__isset.encoding_stats == (floating && meta.__isset.dictionary_page_offset && coded == pages));
      if (!meta.__isset.encoding_stats) continue;
      const auto &dictionary = meta.encoding_stats.at(0), &data = meta.encoding_stats.at(1);
      CHECK(meta.encoding_stats.size() == 2 && dictionary.count == 1 && data.count == pages);
      CHECK(dictionary.page_type == format::PageType::DICTIONARY_PAGE && dictionary.encoding == Encoding::PLAIN);
      CHECK(data.page_type == format::PageType::DATA_PAGE_V2 && data.encoding == Encoding::RLE_DICTIONARY);
    }
}

// The rows that Quixote reads, with all bits of a DOUBLE, and for each row group how many nulls it has and its smallest and
// largest value. Those of floating-point numbers are in Floats, and wide decimals and long texts have others.
void CheckSame(const Table& a, const Table& b, const Footer& footer) {
  CheckPageCounts(footer);
  CHECK(a.num_rows() == b.num_rows() && a.schema().fields.size() == b.schema().fields.size());
  size_t leaf = 0;
  for (size_t c = 0; c < a.schema().fields.size(); leaf += Leaves(a.schema().fields[c++].type)) {
    const auto& [name, type, nullable, metadata] = a.schema().fields[c];
    CHECK(b.schema().fields[c].type == type && b.schema().fields[c].nullable == nullable);
    size_t batch = 0, row = 0, group = 0;
    int64_t done = 0, nulls = 0;
    detail::CellValue low, high;
    for (const auto& left : a.batches())
      for (uint64_t r = 0; r < left.num_rows(); ++r, ++row) {
        for (; row == b.batches()[batch].num_rows(); ++batch) row = 0;
        const auto x = detail::CellAt(type, detail::Columns(left)[c], r);
        const auto y = detail::CellAt(type, detail::Columns(b.batches()[batch])[c], row);
        if (!detail::CellsEqual(type, x, y) || (type.is_floating() && x.number != y.number))
          throw std::runtime_error(name + " is wrong in row " + std::to_string(r));
        if (type.is_nested()) continue;
        nulls += !x.valid;
        if (x.valid && (!low.valid || detail::CompareCells(type, x, low) < 0)) low = x;
        if (x.valid && (!high.valid || detail::CompareCells(type, x, high) > 0)) high = x;
        if (++done < footer.data.row_groups.at(group).num_rows) continue;
        const auto& known = footer.chunk(leaf, group++).statistics;
        CHECK(known.null_count == nulls);
        CHECK(type.is_floating() || (known.__isset.min_value == low.valid && known.__isset.max_value == low.valid));
        const auto is = [&](const std::string& bound, const detail::CellValue& value) {
          if (type.is_floating() || type == Type::Boolean || type.precision() > 18 || value.text.size() > 256) return true;
          if (type.has_byte_offsets()) return bound == value.text;
          const bool short_one = type.id() == TypeId::Decimal128 ? type.precision() <= 9 : detail::ValueBitWidth(type) <= 32;
          return bound.size() == (short_one ? 4 : 8) && !std::memcmp(bound.data(), &value.number, bound.size());
        };
        CHECK(!low.valid || (is(known.min_value, low) && is(known.max_value, high)));
        done = nulls = 0, low = high = {};
      }
  }
}

using Number = std::function<Cell(size_t row)>;
std::mt19937_64& Random() { static std::mt19937_64 random(1); return random; }
int64_t Below(int64_t end) { return static_cast<int64_t>(Random()() % static_cast<uint64_t>(end)); }
std::vector<int64_t> Draw(size_t count, int64_t end) {
  std::vector<int64_t> all(count);
  for (auto& x : all) x = Below(end);
  return all;
}

using Budget = std::shared_ptr<detail::QueryBudget>;
Budget MakeBudget() { return std::make_shared<detail::QueryBudget>(std::make_shared<detail::MemoryLedger>(), 1 << 30); }
// The same memory as columns of other types.
detail::Column As(const Budget& budget, detail::Column column, const Type& type) {
  if (const auto from = column.children)
    column.children = detail::NestedColumns::Make(budget, type, from->length,
                                                  [&](size_t i) { return As(budget, from->columns[i], type.fields()[i].type); });
  return column;
}
Table As(const Table& table, const std::vector<Field>& fields) {
  const Schema schema{fields, {}};
  const auto budget = MakeBudget();
  std::vector<Batch> batches;
  for (const auto& batch : table.batches()) {
    std::vector<detail::Column> columns;
    for (size_t c = 0; c < fields.size(); ++c) columns.push_back(As(budget, detail::Columns(batch)[c], fields[c].type));
    batches.push_back(detail::MakeBatch(budget, schema, batch.num_rows(), columns));
  }
  return Table::FromBatches(schema, batches);
}
Table As(const Table& table, const Type& type) { return As(table, {{"x", type, true, {}}}); }

class Files {
 public:
  Files() : session_(MakeTestRuntime({2, 1, 4ULL << 30}), 1 << 30) { EnableParquetSql(session_); }
  // The columns i, the number of the row, and a, b and so on.
  Table Make(size_t rows, const std::vector<Number>& columns, const std::string& select) {
    Schema schema{{{"i", Type::Int64, false, {}}}, {}};
    std::vector<std::vector<Cell>> cells{std::vector<Cell>(rows)};
    for (size_t r = 0; r < rows; ++r) cells[0][r] = static_cast<int64_t>(r);
    for (const auto& number : columns) {
      schema.fields.push_back({std::string(1, static_cast<char>('a' + cells.size() - 1)), Type::Int64, true, {}});
      auto& column = cells.emplace_back();
      for (size_t r = 0; r < rows; ++r) column.push_back(number(r));
    }
    return session_.Sql("SELECT " + select + " FROM t",
                        {{"t", session_.FromTable(Table::FromBatches(schema, {FixtureBatch(schema, cells)}))}}).Collect();
  }
  static Table Texts(size_t rows, const std::function<detail::StringValue(size_t row)>& text) {
    const auto budget = MakeBudget();
    const auto column = detail::MakeStrings(budget, rows, 4, text);
    const Schema schema{{{"x", Type::Binary(), true, {}}}, {}};
    return Table::FromBatches(schema, {detail::MakeBatch(budget, schema, rows, std::span(&column, 1))});
  }
  Footer Write(const Table& table, ParquetWriteOptions options = {}) { return Write(table, options, table); }
  // The file has these rows if Parquet has no such type.
  Footer Write(const Table& table, ParquetWriteOptions options, const Table& stored) {
    options.overwrite = true;
    WriteParquet(session_.FromTable(table), path_, options);
    Footer footer(path_);
    CheckSame(stored, ScanParquet(session_, path_).Collect(), footer);
    return footer;
  }
  // The error, after which the file before it is still there, and nothing else.
  EngineError Refuse(const Table& table, ParquetWriteOptions options = {}) {
    options.overwrite = true;
    WriteParquet(session_.Sql("SELECT 1 AS before"), path_, {.overwrite = true});
    const auto before = test::Load(path_);
    try { WriteParquet(session_.FromTable(table), path_, options); }
    catch (const EngineError& error) {
      CHECK(*test::Load(path_) == *before && std::distance(std::filesystem::directory_iterator(folder_.dir), {}) == 1);
      return error;
    }
    throw std::runtime_error("no error for " + table.schema().fields[0].type.ToString());
  }
  // A file of ours, or of another writer.
  Query Stored(const Table& table, ParquetWriteOptions options) {
    options.overwrite = true;
    WriteParquet(session_.FromTable(table), other_, options);
    return ScanParquet(session_, other_);
  }
  Query Stored(const std::shared_ptr<const test::Bytes>& file) { return ScanParquet(session_, {test::InMemory(file)}); }
  // Writes what a statement gives over a file with these rows. It is the same as over the rows.
  void Copy(const Table& rows, const Query& file, const std::string& sql, ParquetWriteOptions options, uint64_t limit = 1 << 30) {
    const auto want = session_.Sql(sql, {{"t", session_.FromTable(rows)}}).Collect();
    options.overwrite = true;
    for (const size_t threads : {1, 2}) {
      WriteParquet(session_.Sql(sql, {{"t", file}}), path_, options, {.memory_limit = limit, .max_contexts = threads});
      const Footer footer(path_);
      CheckSame(want, ScanParquet(session_, path_).Collect(), footer);
      for (size_t group = 0; group + 1 < footer.data.row_groups.size(); ++group) CHECK(footer.data.row_groups[group].num_rows == options.row_group_rows);
    }
  }
  // The rows that COPY writes, of those with this condition.
  Footer Copied(const Table& table, const std::string& condition) {
    const auto sql = "SELECT * FROM t WHERE " + condition;
    const std::map<std::string, Query> tables{{"t", session_.FromTable(table)}};
    session_.Execute("COPY (" + sql + ") TO '" + path_ + "' (FORMAT PARQUET)", tables);
    Footer footer(path_);
    CheckSame(session_.Sql(sql, tables).Collect(), ScanParquet(session_, path_).Collect(), footer);
    return footer;
  }
  // Nothing if the limit is too small. The very file that this table gave the last time is not read again.
  std::optional<Footer> WriteWithin(uint64_t limit, const Table& table, ParquetWriteOptions options,
                                    const std::shared_ptr<Runtime>& runtime = MakeTestRuntime({1, 1, 4ULL << 30})) {
    options.overwrite = true;
    Session session(runtime, 1 << 30);
    try { WriteParquet(session.FromTable(table), path_, options, {.memory_limit = limit}); }
    catch (const EngineError& error) {
      const auto stats = runtime->stats();
      CHECK(error.code() == ErrorCode::ResourceLimit && !stats.working_live_bytes && !stats.active_reserved_bytes);
      return {};
    }
    Footer footer(path_);
    if (!last_table_ || &last_table_->batches()[0] != &table.batches()[0] || *last_file_ != *footer.file)
      CheckSame(table, ScanParquet(session_, path_).Collect(), footer);
    last_table_ = table, last_file_ = footer.file;
    return footer;
  }
  // A limit that is enough, of which one that is `step` smaller is not.
  uint64_t Least(uint64_t too_small, uint64_t enough, uint64_t step, const Table& table, const ParquetWriteOptions& options) {
    while (enough - too_small > step) {
      const auto middle = (too_small + enough) / 2;
      (WriteWithin(middle, table, options) ? enough : too_small) = middle;
    }
    return enough;
  }

 private:
  test::Folder folder_, other_folder_;
  Session session_;
  const std::string path_ = (folder_.dir / "t.parquet").string(), other_ = (other_folder_.dir / "t.parquet").string();
  std::optional<Table> last_table_;
  std::shared_ptr<const test::Bytes> last_file_;
};

// A type, how SQL stores value number a of it, and at most how many bytes that takes in a dictionary. All are different.
struct Kind { Type type; std::string storage, value; int64_t bytes = 8; };
std::string Of(const Kind& kind, const std::string& value) { return "(" + value + ")::" + kind.storage; }
const std::vector<Kind> kIntegers{
    {Type::Int8, "TINYINT"}, {Type::UInt8, "UTINYINT"}, {Type::Int16, "SMALLINT", "a * 7919 % 65521 - 32768", 4},
    {Type::UInt16, "USMALLINT"}, {Type::Int32, "INTEGER", "a * 1000003 % 2147483648 - 1073741824", 4},
    {Type::UInt32, "UINTEGER", "4294967295 - a * 65536", 4}, {Type::Date32, "INTEGER", "1073741823 - a * 1000003 % 2147483648", 4},
    {Type::Int64, "BIGINT", "4611686018427387903 - a * 7919000000"}, {Type::UInt64, "BIGINT", "-1 - a * 4294967296"},
    {Type::TimestampUs(), "BIGINT", "1577836800000000 + a * 86400000000"},
    {Type::Timestamp(TimeUnit::Micro, "UTC"), "BIGINT", "-1577836800000000 - a * 1000003"}};
std::vector<Kind> Kinds() {
  std::vector<Kind> kinds{{Type::Utf8, "VARCHAR", "CASE a WHEN 0 THEN '' ELSE 'value ' || a * 7919 END", 20},
                          {Type::Utf8, "VARCHAR", "(10000 + a * 7919 % 10007) || repeat(' and a rather long text', 3)", 80},
                          {Type::Binary(), "VARCHAR", "a * 2654435761 % 4294967296", 16}, {Type::Float32, "REAL", "a / 4", 4},
                          {Type::Float64, "DOUBLE", "a * 1099511627776"},
                          {Type::Time(TimeUnit::Micro), "BIGINT", "a * 1000003 % 86400000000"}};
  for (const auto& kind : kIntegers) if (!kind.value.empty()) kinds.push_back(kind);
  return kinds;
}
Type StructOf(const Type& type) { return Type::Struct({{"x", type, true, {}}}); }

// Runs of nulls begin and end inside and at the ends of groups of eight, and just reach 64 values or not.
void Nulls(Files& files) {
  for (const uint32_t rows : {1, 7, 8, 9, 63, 64, 65, 200, 1003})
    for (const std::string there : {"true", "false", "i % 2 = 0", "i <> a // 2", "i = a // 2", "i >= a // 2", "i // 64 % 2 = 0",
                                    "i // 63 % 2 = 0", "i // 75 % 2 = 1", "i > 20 OR i % 3 = 0"}) {
      std::string select = "[i, i + 1]::INTEGER[] AS same, CASE WHEN i % 90 = 0 THEN string_split(repeat('x,', 99), ',') ELSE []::VARCHAR[] END AS few";
      int column = 0;
      for (const std::string value : {"i * i", "(i % 5)::INTEGER", "i % 3 = 0", "i / 7", "'row ' || i % 9", "i::DECIMAL(20, 0)",
                                      "DATE '2024-01-01' + i", "[i, NULL, i + 1][:1 + i % 3]",
                                      "{'a': i, 'b': CASE WHEN i % 2 = 1 THEN {'c': i::VARCHAR} END}", "MAP([i::VARCHAR], [i])",
                                      "[range(i, i + 70), NULL, []]"}) {
        const auto x = "CASE WHEN " + there + " THEN " + value + " END";
        select += ", " + x + " AS c" + std::to_string(column) + ", {'x': " + x + "} AS s" + std::to_string(column), ++column;
      }
      const auto table = files.Make(rows, {[&](size_t) { return rows; }}, select);
      files.Write(table);
      files.Write(table, {.compression = kPlain, .row_group_rows = std::min(rows, 500U), .page_rows = std::min(rows, 100U)});
    }
}

// A page needs three bytes more if the column could hold nulls, and not one bit for each row.
void NoNulls(Files& files) {
  for (const std::string value : {"i % 97", "(i % 97)::INTEGER", "(i % 97)::DOUBLE", "i % 97 <> 0", "(i % 97)::VARCHAR",
                                  "(i % 97)::DECIMAL(12, 2)"})
    for (const bool nested : {false, true}) {
      const auto table = files.Make(20'000, {}, nested ? "{'x': " + value + "} AS s" : value + " AS x");
      const auto type = table.schema().fields[0].type;
      int64_t size[2];
      for (const bool nullable : {false, true}) {
        const Field field{"x", nested ? type.fields()[0].type : type, nullable, {}};
        const auto footer = files.Write(As(table, {nested ? Field{"s", Type::Struct({field})} : field}),
                                        {.compression = kPlain, .page_rows = 5000});
        CHECK((footer.data.schema.back().repetition_type == format::FieldRepetitionType::OPTIONAL) == nullable);
        size[nullable] = footer.size();
      }
      CHECK(size[0] <= size[1] && size[1] <= size[0] + 4 * 4);
    }
}

// A level says how deep a value goes before it is null. With 15 structs inside each other it takes five bits.
void Levels(Files& files) {
  for (const bool list : {false, true})
    for (const int depth : list ? std::vector{1, 2, 3, 4, 7, 8, 15, 16, 31} : std::vector{1, 2, 3, 6, 7, 14, 15, 16, 30, 31}) {
      // In a row, the struct or list with b others inside is null. Some of the outer lists have two elements.
      std::string value = "CASE WHEN b <> 0 THEN a END";
      for (int left = 1; left <= depth; ++left) {
        const auto two = "CASE c WHEN " + std::to_string(depth - left) + " THEN [" + value + ", " + value + "] ELSE ";
        value = !list ? "{'x': " + value + "}" : left > depth - 3 ? two + "[" + value + "] END" : "[" + value + "]";
        value = "CASE WHEN b <> " + std::to_string(left) + " THEN " + value + " END";
      }
      // The last ones become runs.
      const auto end = [&](size_t r) { return r < 200 ? Below(depth + 2) - 1 : static_cast<int64_t>(r - 200) / 40 - 1; };
      const auto below = [](int64_t most) { return [most](size_t) { return Below(most); }; };
      files.Write(files.Make(320, {below(100), end, below(6)}, value + " AS x"), {.page_rows = 77});
    }
  const auto footer = files.Write(files.Make(2, {}, "(SELECT list(7) FROM range(10000)) AS x"), {.compression = kPlain});
  CHECK(footer.size() < 1000);  // The levels alone would take 7,500 bytes with a bit for each.
}

void Integers(Files& files) {
  for (const auto& kind : kIntegers) {
    const auto bits = static_cast<int>(detail::ValueBitWidth(kind.type));
    const bool is_signed = !kind.type.is_unsigned_integer();
    const auto write = [&](size_t rows, const std::string& select, const Type& type, const Number& number, Codec codec) {
      const auto at = [&](size_t c) { return [&, c](size_t r) { return number(select[0] == '[' ? 3 * r + c : r); }; };
      return files.Write(As(files.Make(rows, {at(0), at(1), at(2)}, select + " AS x"), type), {.compression = codec});
    };
    const auto a = Of(kind, "a"), three = "[" + a + ", " + Of(kind, "b") + ", " + Of(kind, "c") + "]";
    // In order. The type has no room for more than 250 of them if it has eight bits.
    const int64_t count = bits == 8 ? 250 : 5000, first = kind.type == Type::Int8 ? -125 : 0;
    const Number ordered = [&](size_t r) { return r % 50 == 7 ? Cell() : first + static_cast<int64_t>(r) % count; };
    // The step from the largest to the smallest one does not fit the type, and wraps around. A UBIGINT has the bits of a BIGINT here.
    const auto least = is_signed ? std::numeric_limits<int64_t>::min() >> (64 - bits) : 0;
    const auto most = is_signed ? ~least : bits == 64 ? -1 : (int64_t{1} << bits) - 1;
    const Number ends = [&](size_t r) -> Cell {
      const auto k = static_cast<int64_t>(r);
      if (r == 104) return {};
      return r == 0 || r == 2 || r > 204 ? least : r == 1 || r == 103 ? most : r < 103 ? least + k - 3 : most - (204 - k);
    };
    const Number any = [&](size_t) { return bits == 64 ? static_cast<int64_t>(Random()()) : Below(int64_t{1} << bits) + least; };
    const std::pair<std::string, Type> shapes[]{{a, kind.type}, {"{'x': " + a + "}", StructOf(kind.type)}, {three, Type::List(kind.type)}};
    for (const auto& [select, type] : shapes) {
      const bool list = select[0] == '[';
      const auto in_order = write(static_cast<size_t>(list ? count / 3 : count), select, type, ordered, Codec::Zstd);
      CHECK(in_order.Deltas() && !in_order.Dictionary());
      const auto at_ends = write(list ? 68 : 206, select, type, ends, kPlain);
      CHECK(at_ends.Deltas());
      if (bits < 32) continue;
      const auto mixed = write(3000, select, type, any, Codec::Zstd);
      CHECK(!mixed.Deltas() && !mixed.Dictionary());
    }
  }
}

// Deltas take fewer bits for values that repeat, but hide the repetition from Zstd.
void DeltasOrPlain(Files& files) {
  const auto some = Draw(4000, 1LL << 45);
  for (const auto& type : {Type::UInt64, Type::TimestampUs(), Type::Int64}) {
    const auto five = [&](size_t c) { return [&, c](size_t r) { return some[(2 * r + c) / 5]; }; };
    const auto table = files.Make(10'000, {five(0), five(1)}, "[a, b] AS x");
    CHECK(files.Write(As(table, Type::List(type)), {.compression = kPlain}).Deltas());
    CHECK(!files.Write(As(table, Type::List(type)), {.compression = Codec::Zstd}).Deltas());
  }
  // Steps of every width, and a rest of every length behind the last eight of them.
  for (const int bits : {32, 64})
    for (int width = 1; width < bits; ++width) {
      const auto rows = static_cast<size_t>(280 + width);
      std::vector<int64_t> numbers{0};
      while (numbers.size() < rows) {
        const auto next = static_cast<uint64_t>(numbers.back()) + (Random()() >> (64 - width));
        numbers.push_back(bits == 64 ? static_cast<int64_t>(next) : static_cast<int32_t>(next));
      }
      const auto table = files.Make(rows, {[&](size_t r) { return numbers[r]; }}, bits == 64 ? "a" : "a::INTEGER");
      CHECK(files.Write(table, {.compression = kPlain}).Deltas() || width > bits * 3 / 4);
    }
  // A page chooses again if it looks different from the one before: here numbers in order, and then some that repeat.
  const auto part = [&](size_t from, size_t to) {
    const Number number = [&, from](size_t r) { return from + r < 500 ? Cell(r) : some[(from + r - 500) / 4] % (1 << 28); };
    return files.Write(files.Make(to - from, {number}, "a::UINTEGER"), {.page_rows = 500}).size();
  };
  CHECK(part(0, 4500) <= part(0, 500) + part(500, 4500) + 100);
  // Or if the codec finds more in it: first numbers that all differ, and then each of them five times.
  const Number later_equal = [&](size_t r) { return r < 1000 ? Below(1LL << 45) : some[(r - 1000) / 5]; };
  const auto twice = files.Write(As(files.Make(5000, {later_equal}, "{'x': a}"), StructOf(Type::UInt64)), {.page_rows = 1000});
  CHECK(twice.Deltas() && twice.Has(Encoding::PLAIN));
  // Each row group chooses with its first page. A BIGINT can choose for each page.
  const Number mixed = [](size_t r) { return r / 1000 % 3 ? static_cast<int64_t>(r % 1000) : static_cast<int64_t>(Random()()); };
  const auto numbers = files.Make(4000, {mixed}, "a");
  for (const auto& type : {Type::UInt64, Type::Int64}) {
    const auto footer = files.Write(As(numbers, type), {.row_group_rows = 2000, .page_rows = 1000});
    CHECK(footer.Has(Encoding::DELTA_BINARY_PACKED, 0, 0) == (type == Type::Int64));
    CHECK(footer.Has(Encoding::DELTA_BINARY_PACKED, 0, 1) && footer.Has(Encoding::PLAIN, 0, 1));
  }
}

// Up to 9 digits take 4 bytes, and up to 18 take 8.
void Decimals(Files& files) {
  for (int precision = 1; precision <= 38; ++precision) {
    auto most = std::string(static_cast<size_t>(precision), '9');
    most.insert(static_cast<size_t>(precision - precision / 2), ".");
    const auto type = "DECIMAL(" + std::to_string(precision) + ", " + std::to_string(precision / 2) + ")";
    const auto text = "CASE WHEN i % 5 < 2 THEN NULL WHEN i % 7 = 1 THEN '0' WHEN i % 2 = 0 THEN '" + most + "' ELSE '-" + most + "' END";
    const auto footer = files.Write(files.Make(40, {}, "(" + text + ")::" + type), {.row_group_rows = 7, .page_rows = 3});
    CHECK(footer.data.schema[1].precision == precision && footer.data.schema[1].scale == precision / 2);
    const auto wide = precision <= 18 ? format::Type::INT64 : format::Type::FIXED_LEN_BYTE_ARRAY;
    CHECK(footer.chunk().type == (precision <= 9 ? format::Type::INT32 : wide));
  }
}

// The scan hands on decimals in 4, 8 or 16 bytes, also where a filter leaves some of the rows. An addition makes them wide. Our own
// files never have a dictionary of decimals, but those of other writers do.
void ScannedDecimals(Files& files) {
  for (const int precision : {9, 18, 19})
    for (const auto coding : {test::Coding::Plain, test::Coding::Dictionary, test::Coding::EndsEarly}) {
      const auto type = "DECIMAL(" + std::to_string(precision) + ", 2)";
      // Few values, of which the first row group with 18 digits needs 4 bytes and the second one 8.
      const std::string few = precision == 9 ? "i % 41 - 20" : "CASE WHEN i % 41 = 1 AND i > 519 THEN 99999999999 ELSE i % 41 - 20 END";
      const std::string number = coding != test::Coding::Plain ? few : precision == 18 ? "(516 - i) * 10000000000" : "516 - i";
      const auto rows = files.Make(1033, {}, "i AS key, (CASE WHEN i % 7 <> 0 AND i NOT BETWEEN 257 AND 513 THEN (" + number + ") / 100 END)::" + type + " AS x");
      std::vector<Query> stored{files.Stored(rows, {.row_group_rows = 519, .page_rows = 257})};
      for (const bool integers : {false, true})
        stored.push_back(files.Stored(test::MakeFile(test::PagesOf(rows, {.coding = coding, .decimals_as_integers = integers, .required = {"key"}}), {.group_rows = 519, .page_rows = 257, .version_2 = integers})));
      for (const auto& file : stored)
        for (const std::string select : {"x FROM t WHERE x < 0", "x FROM t WHERE key < 516", "x + 0.01 AS x FROM t WHERE key < 516", "x, key FROM t WHERE key % 5 = 1"})
          files.Copy(rows, file, "SELECT " + select, {.row_group_rows = 263, .page_rows = 67});
    }
}

// A file without rows still has its columns, and says which of them hold no null.
void NoRows(Files& files) {
  const auto table = As(files.Make(3, {}, "(42 - i)::UINTEGER, CASE WHEN i <> 1 THEN 'abc' ELSE '' END, i"),
                        {{"id", Type::UInt32, false, {}}, {"label", Type::Utf8, false, {}}, {"maybe", Type::Int64, true, {}}});
  CHECK(files.Copied(table, "true").data.num_rows == 3 && files.Copied(table, "false").data.num_rows == 0);
}

// Parquet has no seconds, so they become milliseconds. Its older annotation has no nanoseconds: who knows only that one sees numbers.
void Times(Files& files) {
  using Old = format::ConvertedType;
  constexpr size_t rows = 3000;
  for (const bool of_day : {true, false})
    for (const auto unit : {TimeUnit::Second, TimeUnit::Milli, TimeUnit::Micro, TimeUnit::Nano})
      for (const std::string zone : of_day ? std::vector<std::string>{""} : std::vector<std::string>{"", "UTC"}) {
        const auto in_file = unit == TimeUnit::Second ? TimeUnit::Milli : unit;
        const auto type = of_day ? Type::Time(unit) : Type::Timestamp(unit, zone), stored = of_day ? Type::Time(in_file) : Type::Timestamp(in_file, zone);
        const bool narrow = of_day && in_file == TimeUnit::Milli;
        const std::string storage = narrow ? "::INTEGER" : "::BIGINT", scale = unit == TimeUnit::Second ? " * 1000)" : ")";
        const auto write = [&](size_t count, const Number& number, const ParquetWriteOptions& options) {
          return files.Write(As(files.Make(count, {number}, "a" + storage), type), options, As(files.Make(count, {number}, "(a" + scale + storage), stored));
        };
        // Few values, values in steps, and values without an order.
        CHECK(write(rows, [](size_t r) { return static_cast<int64_t>(r % 3); }, {.compression = kPlain}).Dictionary());
        CHECK(!write(rows, [](size_t r) { return static_cast<int64_t>(r); }, {.compression = kPlain}).Dictionary());
        CHECK(!write(rows, [](size_t r) { return static_cast<int64_t>(r * 2'654'435'761 % 86'399); }, {.compression = kPlain}).Dictionary());
        // The ends of a day, and for a timestamp also before 1970. Pages of nulls, and pages that begin with one.
        const auto last = 86'400 * detail::TicksPerSecond(unit) - 1;
        const std::vector<Cell> cells{Cell(), last, 0, Cell(), of_day ? last / 2 : int64_t{-1}};
        write(400, [&](size_t r) { return r / 50 == 2 ? Cell() : cells[r % 5]; }, {.row_group_rows = 200, .page_rows = 50});
        write(1, [&](size_t) { return cells[0]; }, {});

        const std::string x = "a" + storage, y = "(a" + scale + storage;
        const auto nested = [&](const Type& t, const std::string& v) {
          return As(files.Make(60, {[&](size_t r) { return cells[r % 5]; }}, v + ", [" + v + ", NULL], {'x': " + v + "}, MAP([i], [" + v + "])"),
                    {{"x", t, true, {}}, {"list", Type::List(t), true, {}}, {"struct", StructOf(t), true, {}}, {"map", Type::Map(Type::Int64, t), true, {}}});
        };
        const auto footer = files.Write(nested(type, x), {}, nested(stored, y));
        size_t found = 0;
        for (const auto& element : footer.data.schema) {
          if (element.num_children || element.type == format::Type::INT64 && !element.__isset.logicalType) continue;  // The key of the map is a number.
          ++found;
          CHECK(element.type == (narrow ? format::Type::INT32 : format::Type::INT64));
          const auto& logical = element.logicalType;
          CHECK(logical.__isset.TIME == of_day && logical.__isset.TIMESTAMP == !of_day);
          CHECK((of_day ? logical.TIME.isAdjustedToUTC : logical.TIMESTAMP.isAdjustedToUTC) == !zone.empty());
          const auto& units = of_day ? logical.TIME.unit : logical.TIMESTAMP.unit;
          CHECK(units.__isset.MILLIS == (in_file == TimeUnit::Milli) && units.__isset.MICROS == (in_file == TimeUnit::Micro) && units.__isset.NANOS == (in_file == TimeUnit::Nano));
          // The format demands it without UTC, too.
          CHECK(element.__isset.converted_type == (in_file != TimeUnit::Nano));
          const bool millis = in_file == TimeUnit::Milli;
          if (element.__isset.converted_type)
            CHECK(element.converted_type == (of_day ? millis ? Old::TIME_MILLIS : Old::TIME_MICROS : millis ? Old::TIMESTAMP_MILLIS : Old::TIMESTAMP_MICROS));
        }
        CHECK(found == 4);
      }
  // As far as seconds go in milliseconds.
  const int64_t most = INT64_MAX / 1000;
  const auto far_away = [&](const std::string& value) { return files.Make(2, {[&](size_t r) { return r ? most : -most; }}, value); };
  files.Write(As(far_away("a"), Type::Timestamp(TimeUnit::Second)), {}, As(far_away("a * 1000"), Type::Timestamp(TimeUnit::Milli)));
}

// A codec finds more in floating-point numbers if the first bytes of all come first, then the second ones, and so on.
void Floats(Files& files) {
  for (const auto& [type, word] : {std::pair(Type::Float32, Type::UInt32), {Type::Float64, Type::UInt64}}) {
    const std::string name = type == Type::Float32 ? "REAL" : "DOUBLE", bits = type == Type::Float32 ? "UINTEGER" : "BIGINT";
    const auto even = files.Make(8193, {}, "(CASE WHEN i % 19 <> 0 THEN (i - 2000) / 32 END)::" + name);
    for (const auto codec : {kPlain, Codec::Snappy, Codec::Zstd, Codec::Gzip, Codec::Lz4Raw}) {
      const auto footer = files.Write(even, {.compression = codec, .page_rows = 1024});
      CHECK(footer.Has(Encoding::BYTE_STREAM_SPLIT) == (codec != kPlain));
      CHECK(codec == kPlain || footer.size() < footer.chunk().total_uncompressed_size / 2);
    }
    // A page without any order stays plain, also behind one that is split. All bits come back, among them those of NaN.
    const bool wide = type == Type::Float64;
    const std::vector<int64_t> special = wide ? std::vector<int64_t>{INT64_MIN, 0x7FF8000000000011, -0x10000000000000}
                                              : std::vector<int64_t>{0x80000000, 0x7FC00011, 0xFF800000};
    const Number words = [&](size_t r) {
      if (r >= 2048) return wide ? static_cast<int64_t>(Random()()) : Below(1LL << 32);
      const double x = static_cast<double>(r) / 4;
      return r < 3 ? special[r] : wide ? std::bit_cast<int64_t>(x) : int64_t{std::bit_cast<uint32_t>(static_cast<float>(x))};
    };
    const auto mixed = files.Write(As(files.Make(4096, {words}, "a::" + bits), type), {.page_rows = 2048});
    CHECK(mixed.Has(Encoding::PLAIN) && mixed.Has(Encoding::BYTE_STREAM_SPLIT) && !mixed.Dictionary());
    // The bounds count a zero with both signs, whichever comes first, and leave out NaN.
    const std::string text = type == Type::Float32 ? "WHEN i % 2 = 0 THEN '-0' ELSE '0'" : "WHEN i % 2 = 0 THEN '0' ELSE '-0'";
    const auto footer = files.Write(files.Make(14, {},
                                               "(CASE WHEN i IN (1, 10, 12) THEN NULL WHEN i IN (0, 9, 11, 13) THEN 'nan' " + text
                                               + " END)::" + name),
                                    {.compression = kPlain, .row_group_rows = 10, .page_rows = 10});
    const auto& zeros = footer.chunk().statistics, &none = footer.chunk(0, 1).statistics;
    const std::string positive(detail::ValueBitWidth(type) / 8, '\0'), negative = positive.substr(1) + '\x80';
    CHECK(footer.Dictionary() && zeros.null_count == 1 && zeros.min_value == negative && zeros.max_value == positive);
    CHECK(none.null_count == 2 && !none.__isset.min_value && !none.__isset.max_value);
  }
}

// The dictionary has each value once, and the pages point to the right ones. The writer looks up 1024 rows at a time.
void Dictionaries(Files& files) {
  const auto kinds = Kinds();
  for (size_t k = 0; k < kinds.size(); ++k) {
    const auto& kind = kinds[k];
    if (kind.type == Type::Date32 || kind.type == Type::Int64) continue;  // The writer only looks for one in the others.
    const bool more = k == 0 || kind.type == Type::Float64;
    for (const int64_t different : more ? std::vector<int64_t>{1, 2, 256, 257, 1024, 1025, 2500} : std::vector<int64_t>{1, 1025}) {
      const auto rows = different + 8000;
      const Number number = [&](size_t r) {  // First every value, so that the first page has all of them.
        const auto i = static_cast<int64_t>(r);
        return i < different ? Cell(i) : r % 31 == 7 ? Cell() : Below(different);
      };
      const auto footer = files.Write(As(files.Make(static_cast<size_t>(rows), {number}, Of(kind, kind.value)), kind.type),
                                      {.compression = kPlain});
      CHECK(footer.Dictionary() && footer.Entries(0) == different);
      CHECK(footer.chunk().__isset.encoding_stats == kind.type.is_floating());
      const auto bits = std::bit_width(static_cast<uint64_t>(different - 1));
      CHECK(footer.size() < kind.bytes * different + rows * bits / 8 + rows / 8 + 500);
    }
    // Half of the values are new on every page. Each row group has its own dictionary.
    std::set<int64_t> known[2];
    const Number later = [&](size_t r) { return *known[r / 5000].insert(20 * static_cast<int64_t>(r / 1000) + Below(40)).first; };
    const auto footer = files.Write(As(files.Make(8000, {later}, Of(kind, kind.value)), kind.type),
                                    {.compression = kPlain, .row_group_rows = 5000, .page_rows = 1000});
    for (const size_t group : {0, 1}) {
      const auto& used = footer.chunk(0, group).encodings;
      CHECK(std::set(used.begin(), used.end()) == std::set({Encoding::PLAIN, Encoding::RLE, Encoding::RLE_DICTIONARY}));
      CHECK(footer.Entries(group) == static_cast<int>(known[group].size()));
      CHECK(footer.chunk(0, group).__isset.encoding_stats == kind.type.is_floating());
    }
  }
  // A page without any value does not use the dictionary.
  const auto footer = files.Write(files.Make(3000, {}, "(CASE WHEN i < 2000 THEN i % 3 END)::DOUBLE"), {.page_rows = 1000});
  CHECK(footer.Dictionary() && !footer.chunk().__isset.encoding_stats);
}

// The writer looks at up to 64 rows at a time, and a column can start within a byte of its validity bits.
void ValuesBetweenNulls(Files& files) {
  constexpr size_t count = 2200;
  const Number number = [](size_t r) {
    const auto percent = r < 70 ? 0 : r < 270 ? 100 : r < 400 ? r % 2 * 100 : r < 700 ? r % 64 / 63 * 100 : r < 1200 ? 2 : r < 1700 ? 50
    : 98;
    return Below(100) < static_cast<int64_t>(percent) ? Cell(Below(200)) : Cell();
  };
  for (const auto& kind : Kinds()) {
    const auto x = Of(kind, kind.value);
    const auto table = As(files.Make(count, {number}, x + " AS x, {'x': " + x + "} AS s"),
                          {{"x", kind.type, true, {}}, {"s", StructOf(kind.type), true, {}}});
    CHECK(table.batches().size() == 1);
    for (const size_t offset : {0, 1, 7, 8, 63})
      for (const size_t rows : {size_t{1}, size_t{65}, size_t{1500}, count - offset})
        for (const size_t first : {size_t{0}, rows / 3}) {  // The rows of the first of two batches.
          std::vector<Batch> batches;
          for (const auto& [from, to] : {std::pair(offset, offset + first), {offset + first, offset + rows}}) {
            const auto all = detail::Columns(table.batches()[0]);
            std::vector<detail::Column> columns(all.begin(), all.end());
            for (auto& column : columns) column.offset += from;
            if (from < to) batches.push_back(detail::MakeBatch(MakeBudget(), table.schema(), to - from, columns));
          }
          files.Write(Table::FromBatches(table.schema(), batches), {.row_group_rows = 1000, .page_rows = 450});
        }
  }
}

// Whether a dictionary is worth it.
void DictionaryOrNot(Files& files) {
  // For a BIGINT the writer never looks for one, so these are timestamps here.
  const auto dictionaries = [&](size_t rows, const std::vector<Number>& numbers, const std::string& select,
                                const ParquetWriteOptions& options = {}) {
    const auto table = files.Make(rows, numbers, select);
    auto fields = table.schema().fields;
    for (auto& field : fields) if (field.type == Type::Int64) field.type = Type::TimestampUs();
    return files.Write(As(table, fields), options).Dictionaries();
  };
  const auto from = [](const std::vector<int64_t>& values, size_t first = 0) -> Number {  // The first ones in order.
    return [&values, first](size_t r) { return values[r < first ? r : static_cast<size_t>(Below(static_cast<int64_t>(values.size())))]; };
  };
  const Number any = [](size_t) { return Below(1LL << 60); };
  using All = std::vector<bool>;
  // The writer remembers the numbers of values close to each other by their distance. Later pages can have others.
  for (const auto& [type, storage, low] : std::vector<std::tuple<Type, std::string, int64_t>>{
           {Type::Int16, "SMALLINT", -20}, {Type::Int32, "INTEGER", -100}, {Type::Int32, "INTEGER", INT32_MIN},
           {Type::UInt32, "UINTEGER", UINT32_MAX - 30'000}, {Type::UInt64, "BIGINT", -30'000}, {Type::TimestampUs(), "BIGINT", -100}}) {
    const auto distant = type == Type::Int16 ? -30'000 : 50'000;
    const Number number = [&, low = low](size_t r) { return r / 100 == 45 ? distant + static_cast<int64_t>(r % 7) : low + 100 * Below(300);
                                                    };
    CHECK(files.Write(As(files.Make(9100, {number}, "a::" + storage), type), {.compression = kPlain, .page_rows = 1000}).Dictionary());
  }
  // Numbers that are equal but have other bits stay apart: two zeros, and NaN.
  const std::vector<int64_t> bits{0, INT64_MIN, 0x7FF8000000000000, 0x7FF8000000000001, -0x8000000000000, 0x3FF0000000000000};
  CHECK(files.Write(As(files.Make(1800, {from(bits)}, "a"), Type::Float64)).Dictionary());

  // A reader of one row needs the whole dictionary, so it may only be as large as two pages. Nulls make a page smaller.
  for (const std::string value : {"'value ' || lpad((a * 7919)::VARCHAR, 7, '0')", "a * 1000003000007 % 1125899906842624"})
    for (const int64_t different : {150, 1000}) {  // A page of 1000 rows has 100 values.
      const auto order = Draw(20'000, different);
      const ParquetWriteOptions options{.compression = kPlain, .page_rows = 1000};
      CHECK(dictionaries(200'000, {[&](size_t r) { return r % 10 == 3 ? Cell(order[r / 10]) : Cell(); }}, value,
                         options) == All{different == 150});
      CHECK(dictionaries(20'000, {[&](size_t r) { return order[r]; }}, value, options) == All{true});
    }
  // Long texts have large pages, so their dictionary can be large as well.
  const auto texts = [&](size_t rows, size_t length, int64_t different) {
    std::vector<std::string> known(static_cast<size_t>(different), std::string(length, ' '));
    for (auto& text : known) for (auto& c : text) c = static_cast<char>(Random()());
    const auto text = [&](size_t) -> std::string_view { return known[static_cast<size_t>(Below(different))]; };
    return files.Write(files.Texts(rows, text), {.page_rows = 1000}).Dictionary();
  };
  CHECK(texts(20'000, 20, 1500) && !texts(20'000, 20, 3000) && texts(6000, 4000, 1500));
  // The writer guesses from the first page how many different values will come. Two pages allow 16,384 of these.
  for (const auto& [different, expected] : {std::pair(10'000, true), {30'000, false}}) {
    const auto values = Draw(static_cast<size_t>(different), 1LL << 62);
    const auto footer = files.Write(files.Make(3 * 131'072, {from(values)}, "a / 4611686018427387904"));
    for (const size_t group : {0, 1, 2}) CHECK(footer.Dictionary(0, group) == expected);
  }
  // More entries than the first caches hold.
  const auto many_values = Draw(40'000, 1LL << 62);
  CHECK(dictionaries(262'144, {from(many_values)}, "a, a::VARCHAR", {.row_group_rows = 262'144, .page_rows = 65'536}) == All(2, true));

  // The first pages are in order. On the fifth, which is not, the writer compares a dictionary with deltas. The rest has only new
  // values, so there is no dictionary, and the first pages have to look at deltas for themselves.
  const auto some = Draw(200, 1LL << 60);
  const Number given_up = [&](size_t r) { return r < 4000 ? Cell(r / 4 * 1'000'000) : r < 5000 ? from(some)(r) : any(r); };
  const auto footer = files.Write(As(files.Make(14'000, {given_up}, "a"), Type::TimestampUs()), {.compression = kPlain, .page_rows = 1000});
  CHECK(!footer.Dictionary() && footer.Deltas());
  const std::string no_use = "(a % 4294967296)::UINTEGER, a::VARCHAR || b, CASE WHEN i < 9000 THEN c / 7 ELSE a / 1e18 END";
  CHECK(dictionaries(40'000, {any, any, [](size_t) { return Below(100); }}, no_use) == All(3, false));

  // Of 4 bytes a dictionary has to save two thirds, if the first page does not have all values. These save 70 and 61 percent. Of 8
  // bytes it has to save a third, and these save 51 and 25. The codec does not make them smaller. But Zstd finds repeated
  // values of 8 bytes, so readers have to unpack them anyway.
  for (const auto& [codec, wide] : {std::pair(kPlain, false), {Codec::Zstd, false}, {kPlain, true}}) {
    const auto saves = Draw(wide ? 1500 : 200, 1LL << (wide ? 63 - 1 : 31)), loses = Draw(wide ? 3500 : 500, 1LL << (wide ? 63 - 1 : 31));
    const std::string type = wide ? "BIGINT" : "UINTEGER";
    CHECK(dictionaries(4500, {from(saves), from(loses)}, "a::" + type + ", b::" + type,
                       {.compression = codec, .page_rows = 1500}) == (All{true, false}));
  }
  // Zstd does not make these smaller, so readers only copy them. Snappy does, and then a dictionary is faster to read. It also
  // stays if the first page has all values.
  const auto few = Draw(600, 1LL << 31), more = Draw(3000, 1LL << 31);
  for (const auto& [codec, expected] : {std::pair(Codec::Zstd, All{true, false, true}), {Codec::Snappy, All(3, true)}})
    CHECK(dictionaries(40'000, {from(few), from(more), from(more, 3000)}, "a::INTEGER, b::INTEGER, c::INTEGER",
                       {.compression = codec}) == expected);
  // After Zstd these texts take some bytes less than the numbers of a dictionary, but they are eight times as many to read.
  for (const auto codec : {kPlain, Codec::Snappy, Codec::Zstd})
    CHECK(dictionaries(120'000, {}, "CASE WHEN i % 3 <> 0 THEN 'a' ELSE 'b' END", {.compression = codec}) == All{true});

  // Equal values in a row: 400 texts with their lengths and a few bytes for each run. Nine bits a row would be 45,000 more.
  const auto runs = files.Write(files.Make(40'000, {}, "'value ' || lpad((i // 100)::VARCHAR, 3, '0')"), {.compression = kPlain});
  CHECK(runs.Dictionary() && runs.size() < 400 * 13 + 400 * 5 + 500);
  // Values after the first million use the dictionary as well, but not a page with a value that is not in it.
  constexpr uint32_t rows = 1'100'000;
  const auto many = files.Make(rows, {}, "(CASE WHEN i = 1099999 THEN 1 ELSE i * 7919 % 1000 * 65537 END)::INTEGER");
  for (const auto& [page, plain] : {std::pair(8192U, 60'000), {1'050'000U, 210'000}}) {
    const auto million = files.Write(many, {.compression = kPlain, .row_group_rows = rows, .page_rows = page});
    CHECK(million.Dictionary() && million.Deltas() && million.Has(Encoding::RLE_DICTIONARY) && million.size() < rows * 10 / 8 + plain);
  }
}

// A query never has more memory than its limit, and these need little.
void SmallBudgets(Files& files) {
  constexpr uint64_t K = 1 << 10;
  const auto fits = [&](size_t threads, uint64_t limit, const Table& table, const ParquetWriteOptions& options) {
    auto runtime = MakeTestRuntime({threads, 2, 4ULL << 30});
    const auto footer = files.WriteWithin(limit, table, options, runtime);
    const auto stats = runtime->stats();
    if (!footer || stats.peak_working_bytes > limit)
      throw std::runtime_error(std::string(footer ? "a write took " : "a write did not fit, and had taken ") + std::to_string(stats.peak_working_bytes) +
                               " bytes, with a limit of " + std::to_string(limit) + " and " + std::to_string(threads) + " threads");
    CHECK(stats.working_live_bytes == 0 && stats.active_reserved_bytes == 0);
    return *footer;
  };
  // In a row group of the second one are 32 KiB of values, of which the query never has half. It needs 12 KiB, and more on Windows.
  const auto numbers = files.Make(64'001, {}, "i");
  for (const size_t threads : {1, 8}) fits(threads, 128 * K, numbers, {.row_group_rows = 4096, .page_rows = 257});
  fits(8, 15 * K, numbers, {.compression = kPlain, .row_group_rows = 4096, .page_rows = 257});
  std::string sixteen = "i";
  for (int c = 1; c < 16; ++c) sixteen += ", i + " + std::to_string(c);
  // Each thread that can encode takes some memory before the first row. So their number must not depend on the CPUs alone.
  for (const size_t threads : {32, 256})
    fits(threads, 15 * K, files.Make(1, {}, sixteen), {.compression = kPlain, .row_group_rows = 1, .page_rows = 1});
  // The values of a page alone are larger than the limit, but not as deltas.
  for (const std::string type : {"BIGINT", "INTEGER"})
    for (const bool nullable : {false, true}) {
      auto table = files.Make(32'771, {}, (nullable ? "CASE WHEN i % 7 <> 0 THEN i - 16390 END::" : "(i - 16390)::") + type);
      table = As(table, {{"x", type == "INTEGER" ? Type::Date32 : Type::Int64, nullable, {}}});
      for (const auto codec : {kPlain, Codec::Zstd})
        fits(1, (nullable && codec != kPlain ? 256 : 128) * K, table,
             {.compression = codec, .row_group_rows = 32'771, .page_rows = 32'768});
    }
  // The same from a file. The scan needs some of the memory, too.
  const ParquetWriteOptions options{.compression = kPlain, .row_group_rows = 32'768, .page_rows = 8192};
  const auto decimals = files.Make(65'539, {}, "((i - 32769) / 100)::DECIMAL(9, 2) AS x"), long_texts = files.Make(2000, {}, "repeat('abcdef', 500 + i % 7) AS x");
  files.Copy(decimals, files.Stored(decimals, options), "SELECT x FROM t", options, 384 * K);
  files.Copy(long_texts, files.Stored(long_texts, {.compression = Codec::Gzip}), "SELECT x FROM t", {.compression = Codec::Gzip}, 64 << 20);
  // Row groups with long texts come after others with short ones, and before.
  // Each has its own random bytes, so that no dictionary and no codec makes the pages smaller.
  const auto texts = [&](const std::vector<std::pair<size_t, size_t>>& sizes) {
    std::vector<size_t> ends{0};
    for (const auto& [count, size] : sizes) for (size_t n = 0; n < count; ++n) ends.push_back(ends.back() + size);
    std::vector<uint64_t> words(ends.back() / 8 + 1);
    for (auto& word : words) word = Random()();
    const std::string_view bytes(reinterpret_cast<const char*>(words.data()), ends.back());
    return files.Texts(ends.size() - 1, [&](size_t r) { return bytes.substr(ends[r], ends[r + 1] - ends[r]); });
  };
  const auto few = fits(8, 10 * K * K, texts({{8, 19}, {16, 256 * K}, {8, 19}}),
                        {.compression = kPlain, .row_group_rows = 8, .page_rows = 8});
  const auto late = fits(8, 12 * K * K, texts({{96, 8 * K}, {16, 256 * K}}), {.row_group_rows = 8, .page_rows = 8});
  for (const auto* chunk : {&few.chunk(0, 1), &few.chunk(0, 2), &late.chunk(0, 12), &late.chunk(0, 13)})
    CHECK(chunk->total_compressed_size > static_cast<int64_t>(8 * 256 * K));
}

// Arrow and C++ can hold values that Parquet cannot, or that are wrong for their type.
void Refused(Files& files) {
  const auto refuse = [&](const std::string& select, const Type& type, ErrorCode code, std::string_view part) {
    const auto error = files.Refuse(As(files.Make(3, {}, select), type));
    if (error.code() != code || !test::Has(error.what(), part)) throw std::runtime_error(select + " as " + type.ToString() + ": " + error.what());
  };
  for (const auto unit : {TimeUnit::Second, TimeUnit::Milli, TimeUnit::Micro, TimeUnit::Nano})
    for (const int64_t value : {int64_t{-1}, 86'400 * detail::TicksPerSecond(unit)}) {
      const auto x = "(i * " + std::to_string(value) + ")::" + (unit == TimeUnit::Second || unit == TimeUnit::Milli ? "INTEGER" : "BIGINT");
      const auto type = Type::Time(unit);
      for (const auto& [select, kind] : std::vector<std::pair<std::string, Type>>{{x, type}, {"[" + x + "]", Type::List(type)}})
        refuse("CASE WHEN i < 2 THEN " + select + " END", kind, ErrorCode::Invalid, "Parquet TIME requires values from 00:00:00 to before 24:00:00");
    }
  for (const std::string value : {"9223372036854776", "-9223372036854776"})
    refuse(value + "::BIGINT", Type::Timestamp(TimeUnit::Second), ErrorCode::Invalid, "Parquet has no seconds, and this timestamp(s) value is too large");
  // A file can only say whether a timestamp is in UTC.
  for (const std::string zone : {"Europe/Berlin", "+02:00"})
    refuse("i", Type::Timestamp(TimeUnit::Milli, zone), ErrorCode::NotImplemented, "does not support timestamp(ms, " + zone + ") (column x)");
  refuse("86400000 + i", Type::Date64(), ErrorCode::Invalid, "midnight");
  for (const int precision : {9, 18, 37})
    for (const std::string sign : {"", "-"}) {
      const auto limit = "1" + std::string(static_cast<size_t>(precision), '0');
      for (const std::string& value : precision < 18 ? std::vector{limit, std::string("79228162514264337593543950336")} : std::vector{limit})
        refuse("CASE WHEN i = 1 THEN '" + sign + value + "' ELSE '123' END::DECIMAL(38, 0)", Type::Decimal128(precision, 2), ErrorCode::Invalid, "decimal value exceeds its precision");
    }
  // Whatever lies under a null does not count.
  const auto wrong = As(files.Make(3, {}, "CASE WHEN i = 1 THEN '79228162514264337593543950336' ELSE '123' END::DECIMAL(38, 0)"), Type::Decimal128(9, 2));
  const auto holes = files.Make(3, {}, "CASE WHEN i <> 1 THEN 1.23 END::DECIMAL(9, 2) AS x");
  auto column = detail::Columns(wrong.batches()[0])[0];
  column.validity = detail::Columns(holes.batches()[0])[0].validity;
  const auto batch = detail::MakeBatch(MakeBudget(), holes.schema(), 3, std::span(&column, 1));
  files.Write(Table::FromBatches(holes.schema(), {batch}), {}, holes);

  const auto numbers = files.Make(3, {}, "i");
  for (const auto& options : {ParquetWriteOptions{.page_rows = 0}, {.row_group_rows = 0}, {.row_group_rows = 1, .page_rows = 2}})
    CHECK(files.Refuse(numbers, options).code() == ErrorCode::Invalid);
}

// Little memory makes a file larger, but more of it never makes a write fail.
void LittleMemory(Files& files) {
  constexpr uint32_t rows = 20'000;
  constexpr uint64_t kPage = 1 << 12;
  // The page of nulls comes first, so that the writer does not try a dictionary, which needs more memory than deltas.
  const auto after_nulls = [&](const std::function<int64_t(size_t)>& number) -> Number {
    return [=](size_t r) { return r < rows ? Cell() : number(r - rows); };
  };
  const auto options = [](Codec codec) { return ParquetWriteOptions{.compression = codec, .row_group_rows = 3 * rows, .page_rows = rows}; };
  const auto random = As(files.Make(3 * rows, {after_nulls([](size_t) { return Below(1LL << 50); })}, "a"), Type::UInt64);
  for (const auto codec : {kPlain, Codec::Snappy, Codec::Zstd}) {
    const auto best = files.WriteWithin(64 << 20, random, options(codec))->size();
    const auto enough = files.Least(1 << 18, 64 << 20, 4 * kPage, random, options(codec));
    // Where the comparison only just fits, the page has to fit after it as well. That can be a few KiB of all limits, and
    // where they are depends on how the standard library lets a buffer grow.
    std::vector<int64_t> sizes;
    for (uint64_t step = 0; step < 128; ++step) {
      const auto footer = files.WriteWithin(enough + step * kPage, random, options(codec));
      CHECK(footer);
      sizes.push_back(footer->size());
    }
    CHECK(*std::ranges::min_element(sizes) == best);
#ifndef _WIN32
    // The limits begin where the comparison does not fit, and the pages stay plain. On Windows a buffer grows in smaller steps,
    // and what the page needs is enough to compare.
    CHECK(static_cast<double>(sizes[0]) > 1.05 * static_cast<double>(best));
#endif
  }
  // The columns share the buffers of the writer. Those of the first one are larger than the second one needs.
  const auto some = Draw(rows, 1LL << 40);
  const Number any = [](size_t) { return static_cast<int64_t>(Random()()); };
  const auto two = As(files.Make(3 * rows, {any, after_nulls([&](size_t r) { return some[r / 5]; })}, "a, b"),
                      {{"a", Type::Int64, true, {}}, {"b", Type::UInt64, true, {}}});
  for (const auto codec : {Codec::Snappy, Codec::Lz4Raw, Codec::Zstd}) {
    std::vector<bool> works;
    for (uint64_t limit = 1 << 19; limit < 3 << 19; limit += 4 * kPage)
      works.push_back(files.WriteWithin(limit, two, options(codec)).has_value());
    CHECK(std::ranges::is_sorted(works) && !works.front() && works.back());
  }
  // A comparison that fails leaves the memory to the page. DOUBLEs with the same bytes have no deltas to compare with, so they
  // show how much the page itself needs.
  for (const auto& [codec, same] : {std::pair(Codec::Gzip, true), {Codec::Snappy, false}}) {
    const Number number = after_nulls([&, same = same](size_t r) { return same ? 1LL << 40 : static_cast<int64_t>(r); });
    const auto least = [&, codec = codec, table = files.Make(2 * rows, {number}, "a")](const Type& type) {
      return files.Least(1 << 17, 16 << 20, kPage, As(table, type), options(codec));
    };
    CHECK(least(Type::UInt64) <= least(Type::Float64) + 4 * kPage);
  }
  // With little memory a column has no dictionary, and with more it has one. In small steps first, as memory can run out at any
  // point, also while the writer writes the dictionary.
  for (const auto codec : {kPlain, Codec::Snappy, Codec::Zstd})
    for (const int64_t different : {1000, 9000}) {
      const Number number = [&](size_t) { return Below(different); }, other = [](size_t) { return (1LL << 40) + (Below(1 << 15) << 20); };
      const auto table = As(files.Make(20'000, {number, other},
                                       "lpad((a * 1000003000007 % 1125899906842624)::VARCHAR, 16, '0'), b"),
                            {{"a", Type::Utf8, true, {}}, {"b", Type::UInt64, true, {}}});
      const auto count = [](const Footer& footer) { return std::ranges::count(footer.Dictionaries(), true); };
      const auto most = count(*files.WriteWithin(64 << 20, table, {.compression = codec}));
      const auto enough = files.Least(1 << 18, 64 << 20, 4 * kPage, table, {.compression = codec});
      bool reached = false;
      for (uint64_t more = 0; more < 1 << 21; more += more < 1 << 18 ? 2 * kPage : 64 * kPage) {
        const auto footer = files.WriteWithin(enough + more, table, {.compression = codec});
        CHECK(footer);
        reached |= count(*footer) == most;
      }
      CHECK(most && reached);
    }
  // The limit that is enough for a column alone is also enough after one with a dictionary.
  const std::vector<Number> columns{[](size_t r) { return static_cast<int64_t>(r % 4); }, any};
  const auto both = files.Make(1 << 17, columns, "a + 1.5::DOUBLE, b"), alone = files.Make(1 << 17, columns, "b");
  const auto enough = files.Least(64 << 10, 16 << 20, 4 * kPage, alone, {.compression = kPlain}) + 8 * kPage;
  const auto footer = files.WriteWithin(enough, both, {.compression = kPlain});
  CHECK(footer && footer->Dictionary());
}
}  // namespace

int main() {
  Files files;
  RUN(Nulls(files));
  RUN(NoNulls(files));
  RUN(Levels(files));
  RUN(Integers(files));
  RUN(DeltasOrPlain(files));
  RUN(Decimals(files));
  RUN(ScannedDecimals(files));
  RUN(NoRows(files));
  RUN(Times(files));
  RUN(Floats(files));
  RUN(Dictionaries(files));
  RUN(ValuesBetweenNulls(files));
  RUN(DictionaryOrNot(files));
  RUN(Refused(files));
  RUN(SmallBudgets(files));
  RUN(LittleMemory(files));
}
