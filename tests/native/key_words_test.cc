// SPDX-License-Identifier: MIT
// A merge compares rows by words that stand for their keys. They have to give the same order as the values, for all types and
// for blocks that hold the same type in different ways.
#include <algorithm>
#include <cmath>
#include <iostream>
#include <limits>
#include <numeric>
#include <random>
#include <string>
#include <vector>

#include "check.h"
#include "expression.h"
#include "merge_parts.h"
#include "nested.h"
#include "nested_rows.h"
#include "run_test.h"
#include "sort.h"

using namespace quixote;
using namespace quixote::detail;
using nested_rows::Item;
using nested_rows::Items;

namespace {
std::vector<Type> Types() {
  return {Type::Boolean, Type::Int8, Type::Int16, Type::Int32, Type::Int64, Type::UInt8, Type::UInt16, Type::UInt32, Type::UInt64,
          Type::Date32, Type::Date64(), Type::TimestampUs(), Type::TimestampUtc(), Type::Time(TimeUnit::Second), Type::Time(TimeUnit::Micro), Type::Duration(TimeUnit::Milli),
          Type::Float32, Type::Float64, Type::Decimal128(9, 2), Type::Decimal128(18, 0), Type::Decimal128(38, 10),
          Type::Utf8, Type::LargeUtf8(), Type::Binary(), Type::LargeBinary()};
}

// A value from the few at which two words can be equal although the values are not, or the other way round.
Item Edge(std::mt19937& random, const Type& type) {
  const auto pick = [&](const auto& from) { return from[random() % from.size()]; };
  Item item;
  if (type.has_byte_offsets()) {
    // The word has seven bytes.
    static const std::vector<std::string> texts{"", std::string(1, '\0'), std::string(2, '\0'), std::string(7, '\0'), std::string(8, '\0'), "a", std::string("a\0", 2), "abcdef",
        "abcdefg", std::string("abcdefg\0", 8), "abcdefgh", "abcdefgi", "abcdefgh and more", "abcdefgh and less", "abcdefh", "b", "\x7f", "\xc3\xa9",
        "\xff", std::string(7, '\xff'), std::string(8, '\xff'), std::string(9, '\xff'), std::string(300, 'l'), std::string(300, 'l') + "a", std::string(130, '\0'), std::string(200, 'l')};
    item.text = pick(texts);
    if (type == Type::Utf8 || type == Type::LargeUtf8()) while (item.text.find('\xff') != item.text.npos) item.text = pick(texts);
  } else if (type.is_floating()) {
    using D = std::numeric_limits<double>;
    const auto value = pick(std::vector<double>{0.0, -0.0, 1.5, -1.5, D::infinity(), -D::infinity(), D::quiet_NaN(), -D::quiet_NaN(), std::nan("7"), D::max(), D::lowest(), D::denorm_min(), -D::denorm_min(), 1e-300});
    item.number = type == Type::Float32 ? Int128{std::bit_cast<int32_t>(static_cast<float>(value))} : Int128{std::bit_cast<int64_t>(value)};
  } else if (type.id() == TypeId::Decimal128) {
    const auto digits = type.precision();
    Int128 most = 1;
    for (int i = 0; i < digits; ++i) most *= 10;
    std::vector<Int128> values{0, 1, -1, most - 1, 1 - most, most / 10};
    if (digits > 18) for (const Int128 near : {-1, 0, 1, 2}) values.push_back(INT64_MAX + near), values.push_back(INT64_MIN - near), values.push_back((Int128{1} << 64) + near);
    item.number = pick(values);
  } else {
    const auto bits = ValueBitWidth(type);
    const bool is_unsigned = type.is_unsigned_integer() || type == Type::Boolean;
    const Int128 least = is_unsigned ? 0 : -(Int128{1} << (bits - 1)), most = least + (Int128{1} << bits) - 1;
    item.number = pick(std::vector<Int128>{least, least + 1, most, most - 1, 0, 1, is_unsigned ? Int128{1} : Int128{-1}, most / 2});
    if (type == Type::Boolean) item.number = random() % 2;
  }
  return item;
}

// Stores decimals in four or eight bytes, as a scan does, if they fit.
void Narrow(nested_rows::Maker& maker, Column& column, uint64_t rows) {
  const auto width = maker.random() % 2 ? 4 : 8;
  const Int128 most = (Int128{1} << (8 * width - 1)) - 1;
  auto values = MutableBuffer::Allocate(maker.budget, (column.offset + rows) * width);
  for (uint64_t i = 0; i < column.offset + rows; ++i) {
    Int128 value;
    std::memcpy(&value, column.values.data() + i * sizeof(value), sizeof(value));
    if (value > most || value < -most - 1) return;
    std::memcpy(values.data() + i * width, &value, width);  // The low bytes come first on all machines that this runs on.
  }
  column.values = std::move(values).Freeze();
  column.value_width = uint8_t(width);
}

void WordsOrderLikeValues() {
  const auto types = Types();
  size_t decided = 0, all = 0, cut = 0;
  for (unsigned seed = 0; seed < 4000; ++seed) {
    nested_rows::Maker maker(seed);
    auto& random = maker.random;
    // One key of each type first, then up to six at random.
    std::vector<SortKey> keys;
    Schema schema;
    const size_t count = seed < 8 * types.size() ? 1 : 1 + random() % 6;
    for (size_t k = 0; k < count; ++k) {
      const auto name = "k" + std::to_string(k);
      const auto type = seed < 8 * types.size() ? types[seed / 8] : types[random() % types.size()];
      schema.fields.push_back({name, type, random() % 2 != 0, {}});
      keys.push_back({name, seed < 8 * types.size() ? (seed & 1) != 0 : random() % 2 != 0, seed < 8 * types.size() ? (seed & 2) != 0 : random() % 2 != 0});
    }
    const auto plan = BindSort(BindInput(schema), keys);
    // Two blocks that hold their rows differently.
    constexpr uint64_t rows = 12;
    std::vector<Batch> blocks;
    for (int block = 0; block < 2; ++block) {
      std::vector<Column> columns;
      for (const auto& field : schema.fields) {
        Items items;
        const bool nulls = field.nullable && random() % 3;
        while (items.size() < rows) items.push_back(nulls && random() % 4 == 0 ? nested_rows::Null() : random() % 8 ? Edge(random, field.type) : nested_rows::Random(random, field.type, 0));
        auto column = maker.Make(field.type, items, field.nullable);
        if (field.type.id() == TypeId::Decimal128 && random() % 2) Narrow(maker, column, rows);
        columns.push_back(std::move(column));
      }
      blocks.push_back(MakeSinkBatch(maker.budget, schema, rows, columns));
    }
    const KeyWords words(plan);
    const KeyBytes bytes(plan);
    std::vector<KeyWords::Row> read;
    std::vector<KeyBytes::Made> made;
    for (const auto& block : blocks) {
      KeyWords::Row row;
      words.Open(row, block, 0);
      for (uint64_t i = 0; i < rows; ++i) {
        row.row = i;
        words.Read(row);
        read.push_back(row);
        bytes.Make(row.columns, i, made.emplace_back());
      }
    }
    // The bytes that stand for a border order the rows in the same way. The place decides if the keys are equal.
    for (size_t a = 0; a < read.size(); ++a) for (size_t b = 0; b < read.size(); ++b) {
      const auto place = [&](size_t i) { return RowPlace{std::span(made[i].bytes).first(made[i].size), made[i].cut, i % 3, i}; };
      const auto order = place(a).Compare(place(b));
      const bool earlier = std::pair(a % 3, a) < std::pair(b % 3, b);
      if (made[a].cut || made[b].cut) {
        ++cut;
        CHECK(!(order < 0) || RowBefore(plan, read[a].columns, read[a].row, read[b].columns, read[b].row, false));
      } else {
        CHECK((order < 0) == RowBefore(plan, read[a].columns, read[a].row, read[b].columns, read[b].row, earlier) && (order == 0) == (a == b));
      }
    }
    for (const auto& a : read) for (const auto& b : read) {
      const auto want = [&](bool earlier) { return RowBefore(plan, a.columns, a.row, b.columns, b.row, earlier); };
      for (const bool earlier : {false, true}) if (words.Before(a, b, earlier) != want(earlier)) {
        std::cerr << "seed " << seed << ", rows " << a.row << " and " << b.row << ":";
        for (size_t k = 0; k < keys.size(); ++k) std::cerr << " " << schema.fields[k].type.ToString() << (keys[k].descending ? " desc" : "") << (keys[k].nulls_first ? " nulls first" : "");
        std::cerr << std::endl;
        CHECK(false);
      }
      ++all, decided += a.words != b.words;
    }
  }
  CHECK(decided > all / 2);  // Most comparisons need no values.
  CHECK(cut > 1000);
}

void LeastRowOfSeveral() {
  std::mt19937 random(1);
  for (int round = 0; round < 2000; ++round) {
    std::vector<unsigned> rows(1 + random() % 16);
    for (auto& row : rows) row = random() % 20;
    const auto before = [&](size_t a, size_t b) { return std::pair(rows[a], a) < std::pair(rows[b], b); };
    LeastRow<16> least;
    least.Begin(rows.size(), before);
    for (int step = 0; step < 50; ++step) {
      CHECK(*least == size_t(std::ranges::min_element(rows) - rows.begin()));
      rows[*least] += random() % 4;
      least.Next(before);
    }
  }
}

void SizesOfRows() {
  const auto types = Types();
  for (unsigned seed = 0; seed < 300; ++seed) {
    nested_rows::Maker maker(seed);
    auto& random = maker.random;
    Schema schema;
    std::vector<Column> columns;
    constexpr uint64_t rows = 5;
    std::vector<uint64_t> want(rows, sizeof(SortRow));
    bool same = true;
    for (size_t c = 0; c < 1 + random() % 5; ++c) {
      const auto type = random() % 6 ? types[random() % types.size()] : Type::List(Type::Int32);
      schema.fields.push_back({"c" + std::to_string(c), type, true, {}});
      Items items;
      while (items.size() < rows) items.push_back(nested_rows::Random(random, type, 3));
      for (auto& item : items) if (item.null) item = nested_rows::Null();
      columns.push_back(maker.Make(type, items));
      same &= !type.has_byte_offsets() && !type.is_nested();
      for (uint64_t row = 0; row < rows; ++row)
        want[row] += type.is_nested() ? ColumnRangeBytes(type, columns.back(), row, 1)
                   : type.has_byte_offsets() ? 1 + type.offset_width() + items[row].text.size() : 1 + (ValueBitWidth(type) + 7) / 8;
    }
    const RowSizes sizes(schema);
    CHECK(sizes.same().has_value() == same && (!same || *sizes.same() == want[0]));
    const auto batch = MakeSinkBatch(maker.budget, schema, rows, columns);
    const auto size = sizes(batch);
    for (uint64_t row = 0; row < rows; ++row) CHECK(size(row) == want[row]);
    // With the place of each row in one more column.
    auto placed = schema;
    placed.fields.push_back({"place", Type::UInt64, false, {}});
    columns.push_back({Buffer::Copy(maker.budget, std::as_bytes(std::span(want))), {}});
    CHECK(sizes(MakeSinkBatch(maker.budget, placed, rows, columns))(0) == want[0] + 8);
  }
}
}  // namespace

int main() {
  RUN(WordsOrderLikeValues());
  RUN(LeastRowOfSeveral());
  RUN(SizesOfRows());
}
