// SPDX-License-Identifier: MIT
// The smallest and largest values that the writer notes for each row group and page, and which rows a scan leaves out because of them.
// What other readers leave out is in tests/python/test_parquet_footer_bounds.py.
#include <algorithm>
#include <cstdint>
#include <cstring>
#include <functional>
#include <iostream>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <tuple>
#include <vector>

#include "array_fixture.h"
#include "parquet/write.h"
#include "parquet_compare.h"
#include "run_test.h"
#include "runtime_factory.h"
#include "show_row.h"
#include "utf8.h"
#include "vendor/parquet/parquet_types.h"
#include "vendor/thrift/protocol/TCompactProtocol.h"
#include "vendor/thrift/transport/TBufferTransports.h"

using namespace quixote;
using namespace std::string_literals;
using quixote::detail::parquet_write::PageBytes;

namespace {
namespace format = quixote::detail::parquet_format;
namespace thrift = quixote_thrift::thrift;
using Order = format::BoundaryOrder;

// What a file says about its columns.
struct Limits {
  explicit Limits(const std::string& path) : file(test::Load(path)) {
    uint32_t bytes;
    std::memcpy(&bytes, file->data() + file->size() - 8, 4);
    footer = Read<format::FileMetaData>(file->size() - 8 - bytes);
  }
  const format::ColumnChunk& chunk(size_t group = 0, size_t column = 0) const { return footer.row_groups.at(group).columns.at(column); }
  const format::Statistics& group(size_t group = 0, size_t column = 0) const { return chunk(group, column).meta_data.statistics; }
  // How many pages a column has.
  size_t CountPages(size_t column) const {
    return Read<format::OffsetIndex>(static_cast<size_t>(chunk(0, column).offset_index_offset)).page_locations.size();
  }
  format::ColumnIndex pages() const { return Read<format::ColumnIndex>(static_cast<size_t>(chunk().column_index_offset)); }

  template <class T>
  T Read(size_t from) const {
    auto wire = std::make_shared<thrift::transport::TMemoryBuffer>(
        reinterpret_cast<uint8_t*>(const_cast<std::byte*>(file->data() + from)), static_cast<uint32_t>(file->size() - from));
    thrift::protocol::TCompactProtocolT<thrift::transport::TMemoryBuffer> protocol(wire);
    T value;
    value.read(&protocol);
    return value;
  }
  std::shared_ptr<const test::Bytes> file;
  format::FileMetaData footer;
};

std::vector<std::string> RowsOf(const Table& table) {
  std::vector<std::string> rows;
  for (const auto& batch : table.batches())
    for (uint64_t row = 0; row < batch.num_rows(); ++row) rows.push_back(detail::ShowRow(batch, row));
  return rows;
}

class Files {
 public:
  Files() : session(MakeTestRuntime({4, 1, 256 << 20}), 128 << 20) {}
  Limits Write(const Query& query, ParquetWriteOptions options) {
    options.overwrite = true;
    WriteParquet(query, path, options);
    return Limits(path);
  }
  Limits Write(const std::vector<std::optional<std::string>>& values, const Type& type, const ParquetWriteOptions& options = {}) {
    return Write(Make(values, type), options);
  }
  Query Make(const std::vector<std::optional<std::string>>& values, const Type& type) {
    const auto budget = std::make_shared<detail::QueryBudget>(std::make_shared<detail::MemoryLedger>(), 1 << 20);
    const auto column = detail::MakeStrings(budget, values.size(), type.offset_width(),
                                            [&](size_t i) { return values[i] ? detail::StringValue(*values[i]) : std::nullopt; });
    const Schema schema{{{"x", type, true, {}}}, {}};
    return session.FromTable(Table::FromBatches(schema, {detail::MakeBatch(budget, schema, values.size(), std::span(&column, 1))}));
  }
  Query Scan() { return ScanParquet(session, path); }
  // Another file with the rows of this one, as a scan hands them on.
  Limits Copy(ParquetWriteOptions options) {
    options.overwrite = true;
    WriteParquet(Scan(), other, options);
    return Limits(other);
  }
  // The rows of a statement over the file `t`, and how many row groups and pages the scan left out.
  struct Found { std::vector<std::string> rows; uint64_t groups, groups_left_out, pages, pages_left_out; };
  Found Ask(const std::string& sql) {
    const auto table = session.Sql(sql, {{"t", Scan()}}).Collect({.profile = true});
    const auto profile = table.profile();
    const auto scan = std::ranges::find(profile->operators, "ParquetScan", &OperatorProfile::name);
    CHECK(scan != profile->operators.end());
    return {RowsOf(table), scan->row_groups_total, scan->row_groups_pruned, scan->pages_total, scan->pages_pruned};
  }

  Session session;

 private:
  test::Folder folder_;
  const std::string path = (folder_.dir / "t.parquet").string(), other = (folder_.dir / "other.parquet").string();
};

template <class T>
std::string Bytes(T number) {
  return {reinterpret_cast<const char*>(&number), sizeof(number)};
}
std::string Times(int count, std::string_view text) {
  std::string all;
  while (count--) all += text;
  return all;
}

// Two values of a type in SQL and in the footer. In every one, the bytes of the lower one sort after those of the other if somebody
// compares them without regard to the sign, the order of the bytes, or the width.
struct Kind { Type type; std::string low, high, low_bytes, high_bytes; };
const std::vector<Kind> kKinds{
    {Type::Boolean, "false", "true", "\0"s, "\1"},
    {Type::Int8, "-128", "127", Bytes(int32_t{-128}), Bytes(int32_t{127})},
    {Type::Int32, "-257", "256", Bytes(int32_t{-257}), Bytes(int32_t{256})},
    {Type::Int64, "-9223372036854775808", "1099511627776", Bytes(INT64_MIN), Bytes(int64_t{1} << 40)},
    {Type::UInt64, "256", "9223372036854775808", Bytes(uint64_t{256}), Bytes(uint64_t{1} << 63)},
    {Type::Date32, "DATE '1969-12-30'", "DATE '1970-04-11'", Bytes(int32_t{-2}), Bytes(int32_t{100})},
    {Type::TimestampUs(), "TIMESTAMP '1969-12-31'", "TIMESTAMP '1970-01-02 00:00:00.000004'", Bytes(int64_t{-86'400'000'000}), Bytes(int64_t{86'400'000'004})},
    {Type::Decimal128(9, 2), "-1.29", "2.56", Bytes(int32_t{-129}), Bytes(int32_t{256})},
    {Type::Decimal128(18, 2), "-1.29", "2.56", Bytes(int64_t{-129}), Bytes(int64_t{256})},
    {Type::Decimal128(38, 2), "-1.29", "2.56", Times(15, "\xff") + "\x7f", std::string(14, '\0') + "\1\0"s},
    {Type::Utf8, "'Zebra'", "'\u00e9t\u00e9'", "Zebra", "\u00e9t\u00e9"},
    {Type::LargeUtf8(), "''", "'\U0010ffff'", "", "\U0010ffff"},
    {Type::Binary(), "'\\x7F\\xFF'::BLOB", "'\\x80'::BLOB", "\x7f\xff", "\x80"},
    {Type::LargeBinary(), "''::BLOB", "'\\xFF\\x00'::BLOB", "", "\xff\0"s}};

// `rows` has one letter for each: l and h for the two values, and a dot for a null.
Query Column(Files& files, const Kind& kind, std::string_view rows) {
  std::string sql;
  for (size_t i = 0; i < rows.size(); ++i)
    sql += (i ? ", (" : "(") + std::to_string(i) + ", " + (rows[i] == '.' ? "NULL" : rows[i] == 'l' ? kind.low : kind.high) + ")";
  return files.session.Sql("SELECT x FROM (VALUES " + sql + ") AS v(i, x) ORDER BY i").Select({Col("x").Cast(kind.type).Alias("x")});
}

void EveryType(Files& files) {
  for (const auto& kind : kKinds) {
    // The first page has no values, the limits are in different pages, and the last row group has only nulls. The second file is made
    // from the first one, whose scan hands decimals over in fewer bytes.
    const ParquetWriteOptions options{.row_group_rows = 6, .page_rows = 2};
    auto limits = files.Write(Column(files, kind, "..hhll..."), options);
    for (int copy = 0; copy < 2; ++copy) {
      if (copy) limits = files.Copy(options);
      const auto &first = limits.group(0), &last = limits.group(1);
      if (first.min_value != kind.low_bytes || first.max_value != kind.high_bytes) throw std::runtime_error("the limits of " + kind.type.ToString());
      CHECK(first.null_count == 2 && first.is_min_value_exact && first.is_max_value_exact);
      CHECK(last.null_count == 3 && !last.__isset.min_value && !last.__isset.max_value && !last.__isset.is_min_value_exact && !last.__isset.is_max_value_exact);
      // Nobody agreed on how to compare what is in these older fields.
      for (const auto* old : {&first, &last}) CHECK(!old->__isset.min && !old->__isset.max);
    }
    if (kind.type == Type::Boolean) continue;
    // One row group with each value and one with nulls.
    files.Write(Column(files, kind, "llhh.."), {.row_group_rows = 2, .page_rows = 2});
    for (const auto& [condition, rows] : std::vector<std::pair<std::string, int>>{
             {"x < " + kind.low, 0}, {"x > " + kind.high, 0}, {"x <= " + kind.low, 2}, {"x > " + kind.low + " AND x < " + kind.high, 0}, {"x > " + kind.low, 2}}) {
      const auto found = files.Ask("SELECT x FROM t WHERE " + condition);
      if (found.rows.size() != size_t(rows) || found.groups != 3 || found.groups_left_out != (rows ? 2U : 3U))
        throw std::runtime_error(kind.type.ToString() + ": " + condition + " gives " + std::to_string(found.rows.size()) + " rows and leaves out " + std::to_string(found.groups_left_out) + " row groups");
    }
  }
}

// NaN is in no limit. So the limits are not marked as values of the column if it has one, for readers that do not know the count.
// A limit of zero stands for both, and so the smallest one is -0 and the largest one 0.
void FloatingPoint(Files& files) {
  for (const auto& type : {Type::Float32, Type::Float64}) {
    const auto rows = files.session.Sql("SELECT x FROM (VALUES (0, 'nan'::DOUBLE), (1, 1.5), (2, 0.0), (3, 'nan'), (4, 'nan'), (5, NULL)) AS v(i, x) ORDER BY i");
    const auto limits = files.Write(rows.Select({Col("x").Cast(type).Alias("x")}), {.row_group_rows = 3, .page_rows = 1});
    const auto &first = limits.group(0), &last = limits.group(1);
    CHECK(first.min_value == (type == Type::Float32 ? Bytes(-0.0F) : Bytes(-0.0)) && first.max_value == (type == Type::Float32 ? Bytes(1.5F) : Bytes(1.5)));
    CHECK(last.null_count == 1 && !last.__isset.min_value && !last.__isset.max_value);
    CHECK(first.nan_count == 1 && last.nan_count == 2);
    for (const auto* group : {&first, &last}) CHECK(!group->__isset.is_min_value_exact && !group->__isset.is_max_value_exact);
    const auto zero = [&](double sign) { return type == Type::Float32 ? Bytes(static_cast<float>(sign)) : Bytes(sign); };
    const auto without = files.Write(files.session.Sql("SELECT x FROM (VALUES (0, 2.5), (1, NULL), (2, 0.0), (3, -2.5), (4, '-0'), (5, NULL), (6, NULL)) AS v(i, x) ORDER BY i")
                                         .Select({Col("x").Cast(type).Alias("x")}), {.row_group_rows = 3, .page_rows = 1});
    const auto &low = without.group(0), &high = without.group(1), &none = without.group(2);
    CHECK(low.min_value == zero(-0.0) && high.max_value == zero(0.0));
    for (const auto* group : {&low, &high}) CHECK(group->is_min_value_exact && group->is_max_value_exact && group->__isset.nan_count && !group->nan_count);
    CHECK(!none.__isset.min_value && !none.__isset.is_min_value_exact && !none.__isset.is_max_value_exact);
  }
}

// 256 bytes stay, and of a text only whole characters. The largest value has to stay one, so its last character becomes the next one.
void LongValues(Files& files) {
  struct Case { Type type; std::string low, high, cut_low, cut_high; };
  for (const auto& [type, low, high, cut_low, cut_high] : std::vector<Case>{
           {Type::Utf8, Times(256, "a"), Times(256, "b"), Times(256, "a"), Times(256, "b")},
           {Type::Utf8, Times(257, "a"), Times(257, "b"), Times(256, "a"), Times(255, "b") + "c"},
           {Type::Utf8, "a" + Times(200, "\u00e9"), "b" + Times(200, "\u00e9"), "a" + Times(127, "\u00e9"), "b" + Times(126, "\u00e9") + "\u00ea"},
           {Type::Utf8, "a" + Times(80, "\U0001f600"), "b" + Times(80, "\U0001f600"), "a" + Times(63, "\U0001f600"), "b" + Times(62, "\U0001f600") + "\U0001f601"},
           // Nothing comes after the last character that there is, so the one before it becomes the next one.
           {Type::Utf8, "a", "b" + Times(80, "\U0010ffff"), "a", "c"},
           {Type::Binary(), std::string(300, '\0'), "\1" + Times(300, "\xff"), std::string(256, '\0'), "\2"},
           {Type::Binary(), "", Times(300, "\xfe"), "", Times(255, "\xfe") + "\xff"}}) {
    const auto limits = files.Write({high, std::nullopt, low}, type);
    const auto& group = limits.group();
    CHECK(group.min_value == cut_low && group.max_value == cut_high);
    CHECK(group.is_min_value_exact == (low == cut_low) && group.is_max_value_exact == (high == cut_high));
  }
}

// No short value comes after these. If one row group of a column has no upper limit, the others have none, either, as who puts them
// together would take one of theirs for the largest value.
void NoUpperLimit(Files& files) {
  for (const auto& [type, top] : std::vector<std::pair<Type, std::string>>{{Type::Utf8, Times(80, "\U0010ffff")}, {Type::Binary(), Times(300, "\xff")}}) {
    const auto rows = files.Make({"a", "b", "a", top, "a", "b", std::nullopt, std::nullopt}, type);
    const auto limits = files.Write(files.session.Sql("SELECT x, CASE WHEN octet_length(x) > 1 THEN 'b' ELSE 'a' END AS y FROM t", {{"t", rows}}), {.row_group_rows = 2, .page_rows = 2});
    for (const size_t group : {0, 1, 2}) {
      const auto &x = limits.group(group), &y = limits.group(group, 1);
      CHECK(x.min_value == "a" && x.is_min_value_exact && !x.__isset.max_value && !x.__isset.is_max_value_exact);
      CHECK(y.max_value == (group == 1 ? "b" : "a") && y.is_max_value_exact);
    }
    CHECK(!limits.group(3).__isset.min_value && !limits.group(3).__isset.max_value);
    const std::string b = type == Type::Utf8 ? "'b'" : "'b'::BLOB";
    CHECK(files.Ask("SELECT x FROM t WHERE x > " + b).rows == std::vector<std::string>{"'" + top + "'"});
    CHECK(files.Ask("SELECT max(x) FROM t").rows == std::vector<std::string>{"'" + top + "'"});
  }
  // The index of the pages cannot leave out the limit of one of them, so this row group has none, whatever is in its other page.
  const std::string top = Times(300, "\xff");
  const auto limits = files.Write({top, "c", "a", "b", "a", "b", "c", "d"}, Type::Binary(), {.row_group_rows = 4, .page_rows = 2});
  CHECK(!limits.chunk(0).__isset.column_index_offset && limits.chunk(1).__isset.column_index_offset);
  CHECK(limits.chunk(0).__isset.offset_index_offset && limits.chunk(1).__isset.offset_index_offset);
  CHECK(files.Ask("SELECT x FROM t WHERE x > 'c'::BLOB").rows == (std::vector<std::string>{"'" + top + "'", "'d'"}));
}

void Pages(Files& files) {
  // A long value in one page takes nothing from the others.
  const std::vector<std::optional<std::string>> values{"a", "b", Times(300, "c"), "d" + Times(200, "\u00e9"), {}, {}, "e", Times(257, "f"), "g", "h", {}, "i"};
  const auto pages = files.Write(values, Type::Utf8, {.page_rows = 2}).pages();
  CHECK(pages.min_values == (std::vector<std::string>{"a", Times(256, "c"), "", "e", "g", "i"}));
  CHECK(pages.max_values == (std::vector<std::string>{"b", "d" + Times(126, "\u00e9") + "\u00ea", "", Times(255, "f") + "g", "h", "i"}));
  CHECK(pages.null_pages == (std::vector<bool>{false, false, true, false, false, false}) && pages.null_counts == (std::vector<int64_t>{0, 0, 2, 0, 0, 1}));
  CHECK(pages.boundary_order == Order::ASCENDING);  // The page of nulls does not count.
  const auto c = "repeat('c', 300)", f = "repeat('f', 257)";
  for (const auto& [condition, rows, left_out] : std::vector<std::tuple<std::string, std::vector<size_t>, uint64_t>>{
           {"x = 'g'", {8}, 5}, {"x = "s + c, {2}, 5}, {"x = "s + f, {7}, 5}, {"x >= "s + f, {7, 8, 9, 11}, 3}, {"x <= "s + c, {0, 1, 2}, 4}}) {
    const auto found = files.Ask("SELECT x FROM t WHERE " + condition);
    std::vector<std::string> want;
    for (const auto row : rows) want.push_back("'" + *values[row] + "'");
    CHECK(found.rows == want && found.pages == 6 && found.pages_left_out == left_out);
  }
  // The order is that of the limits as they are stored. In the last case the values go up. But the first limit grows to "b", and the second
  // one stays below that.
  for (const auto& [texts, order] : std::vector<std::pair<std::vector<std::optional<std::string>>, Order::type>>{
           {{Times(300, "a"), Times(300, "b"), "c"}, Order::ASCENDING}, {{Times(300, "c"), Times(300, "b"), "a"}, Order::DESCENDING},
           {{"a" + Times(256, "\x7f"), "a\u0080"}, Order::UNORDERED}})
    CHECK(files.Write(texts, Type::Utf8, {.page_rows = 1}).pages().boundary_order == order);
}

// Rows of about 4 KiB, with a limit of 64 KiB for each page. In the file, all 20 would fit on one page. A short column beside them keeps its
// single page, also inside of the same struct.
void PagesOfLongValues(Files& files) {
  struct Limit { const uint64_t before = PageBytes().exchange(64 << 10); ~Limit() { PageBytes() = before; } } limit;
  CHECK(limit.before == 16 << 20);
  for (const auto& [value, right, want] : std::vector<std::tuple<std::string, std::string, std::vector<size_t>>>{
           {"repeat('a', 4096) || i", "x = repeat('a', 4096) || i", {1, 2}},
           {"struct_pack(n := i, long := repeat('b', 4096) || i)", "x.n = i AND x.long = repeat('b', 4096) || i", {1, 1, 2}},
           {"range(i, i + 400)", "len(x) = 400 AND x[1] = i AND x[400] = i + 399", {1, 2}},
           // Empty texts and lists have no bytes of their own, but each has a length or its levels.
           {"string_split(repeat(',', 799), ',')", "len(x) = 800 AND x[800] = ''", {1, 2}},
           {"CAST([" + Times(3999, "[], ") + "[]] AS BIGINT[][])", "len(x) = 4000 AND len(x[4000]) = 0", {1, 2}}}) {
    // The writer gets the rows in two batches, and the first has only one.
    const auto rows = [&](const std::string& range) { return "SELECT i, " + value + " AS x FROM range(" + range + ") AS r(i)"; };
    const auto limits = files.Write(files.session.Sql(rows("1") + " UNION ALL " + rows("1, 20")), {});
    std::vector<size_t> pages;
    for (size_t column = 0; column < want.size(); ++column) pages.push_back(limits.CountPages(column));
    CHECK(pages == want && limits.footer.row_groups.size() == 1);
    CHECK(files.Ask("SELECT count(*) AS n FROM t WHERE " + right).rows == std::vector<std::string>{"20"});
  }
}

// If all lists are empty, what is inside of them can have no buffer at all, as in an array of Arrow without elements.
void ListsWithoutValues(Files& files) {
  const auto budget = std::make_shared<detail::QueryBudget>(std::make_shared<detail::MemoryLedger>(), 1 << 20);
  for (const auto& inner : {Type::Utf8, Type::List({"item", Type::Utf8, true, {}}), Type::Struct({{"a", Type::List({"item", Type::Utf8, true, {}}), true, {}}})}) {
    const Schema schema{{{"x", Type::List({"item", inner, true, {}}), true, {}}}, {}};
    auto offsets = detail::MutableBuffer::Allocate(budget, 3 * sizeof(int32_t));
    std::memset(offsets.data(), 0, offsets.size());
    detail::Column lists({}, {}, 0, 0, std::move(offsets).Freeze());
    const std::function<detail::Column(const Type&)> without = [&](const Type& type) {
      detail::Column column;
      if (type.is_nested()) column.children = detail::NestedColumns::Make(budget, type, 0, [&](size_t i) { return without(type.fields()[i].type); });
      return column;
    };
    lists.children = detail::NestedColumns::Make(budget, schema.fields[0].type, 0, [&](size_t) { return without(inner); });
    files.Write(files.session.FromTable(Table::FromBatches(schema, {detail::MakeBatch(budget, schema, 2, std::span(&lists, 1))})), {});
    CHECK(RowsOf(files.Scan().Collect()) == (std::vector<std::string>{"[]", "[]"}));
  }
}

// With a sorted key, the limits tell a grouping which keys end inside of a row group. One that goes on in the next has to wait. The
// engine only looks at this if the sum in the condition is the only aggregate.
void SortedKeys(Files& files) {
  for (const std::string type : {"INTEGER", "BIGINT"}) {
    const auto rows = files.session.Sql("SELECT (k - 60)::" + type + " AS k, ((row_number() OVER (ORDER BY k, j) - 1) * 7919 % 101 - 50)::DECIMAL(12, 0) AS v"
                                        " FROM range(120) AS a(k), range(5) AS b(j) WHERE j <= k % 5 ORDER BY k, j").Collect();
    CHECK(rows.num_rows() == 360);
    files.Write(files.session.FromTable(rows), {.row_group_rows = 16, .page_rows = 4});
    for (const std::string sql : {"SELECT k, sum(v) AS s FROM t GROUP BY k HAVING sum(v) > 20", "SELECT t.k, t.v FROM t JOIN (SELECT i * 7 - 5 AS id FROM range(30) AS r(i)) AS b ON t.k = b.id"})
      for (const size_t threads : {1, 4}) {
        const auto ask = [&](const Query& t) {
          auto all = RowsOf(files.session.Sql(sql, {{"t", t}}).Collect({.max_contexts = threads}));
          std::ranges::sort(all);
          return all;
        };
        const auto want = ask(files.session.FromTable(rows));
        CHECK(want.size() > 20 && ask(files.Scan()) == want);
      }
  }
}
}  // namespace

int main() {
  try {
    Files files;
    RUN(EveryType(files));
    RUN(FloatingPoint(files));
    RUN(LongValues(files));
    RUN(NoUpperLimit(files));
    RUN(Pages(files));
    RUN(PagesOfLongValues(files));
    RUN(ListsWithoutValues(files));
    RUN(SortedKeys(files));
  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
  }
}
