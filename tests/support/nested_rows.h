// SPDX-License-Identifier: MIT
#pragma once
// Values of lists, structs and maps as a tree, and columns that hold them in memory in many ways: behind other rows, with
// bitmaps that begin inside a byte, with elements that no list has, and with what a NULL hides.
#include <algorithm>
#include <bit>
#include <cstring>
#include <functional>
#include <iterator>
#include <map>
#include <random>
#include <stdexcept>
#include <string>
#include <vector>

#include "batch.h"
#include "decimal.h"
#include "memory.h"
#include "quixote/query.h"
#include "show_row.h"

namespace nested_rows {
using namespace quixote;
using namespace quixote::detail;

struct Item {
  bool null = false;  // It keeps all that is below.
  Int128 number = 0;  // Or the bits of a floating-point number.
  std::string text{};
  std::vector<Item> parts{};
};
using Items = std::vector<Item>;
inline Item Null() { return {true}; }
inline Item Number(Int128 number) { return {false, number}; }

// As the function of the same name writes a value of a column.
inline std::string Show(const Type& type, const Item& item) {
  if (item.null) return "NULL";
  if (type.has_byte_offsets()) return "'" + item.text + "'";
  if (type.is_nested()) {
    const bool list = type.has_list_offsets();
    std::string text;
    for (size_t i = 0; i < item.parts.size(); ++i) text += (i ? ", " : "") + Show(type.fields()[list ? 0 : i].type, item.parts[i]);
    return (list ? "[" : "{") + text + (list ? "]" : "}");
  }
  if (type == Type::Boolean) return item.number ? "true" : "false";
  const auto low = static_cast<int64_t>(item.number);
  return item.number == low ? std::to_string(low) : std::to_string(static_cast<int64_t>(item.number >> 64)) + ":" + std::to_string(static_cast<uint64_t>(item.number));
}

// An item has the bits of an unsigned number as those of a signed one.
inline Int128 ValueOf(const Type& type, const Item& item) {
  return type.is_unsigned_integer() ? item.number & ((Int128{1} << type.integer_bits()) - 1) : item.number;
}
// The order of the values of a type, with NULL last inside of a list or struct.
inline int Order(const Type& type, const Item& a, const Item& b) {
  if (a.null || b.null) return static_cast<int>(a.null) - static_cast<int>(b.null);
  if (type.has_byte_offsets()) return a.text.compare(b.text);
  if (type.is_floating()) {
    const auto value = [&](const Item& item) { return type == Type::Float32 ? double{std::bit_cast<float>(static_cast<int32_t>(item.number))} : std::bit_cast<double>(static_cast<int64_t>(item.number)); };
    return (value(a) > value(b)) - (value(a) < value(b));
  }
  if (!type.is_nested()) return (ValueOf(type, a) > ValueOf(type, b)) - (ValueOf(type, a) < ValueOf(type, b));
  for (size_t i = 0; i < std::min(a.parts.size(), b.parts.size()); ++i)
    if (const int order = Order(type.fields()[type.has_list_offsets() ? 0 : i].type, a.parts[i], b.parts[i])) return order;
  return (a.parts.size() > b.parts.size()) - (a.parts.size() < b.parts.size());
}
// The elements of a list that are not NULL.
inline Items Valid(const Item& list) {
  Items out;
  if (!list.null) std::ranges::copy_if(list.parts, std::back_inserter(out), [](const Item& e) { return !e.null; });
  return out;
}
// The elements of a list from one place up to another.
inline Item Part(const Item& list, size_t from, size_t to) {
  Item out{list.null};
  if (!list.null) for (size_t i = from; i < std::min(to, list.parts.size()); ++i) out.parts.push_back(list.parts[i]);
  return out;
}
// A list or struct of these.
inline Item Of(Items parts) {
  Item out{false};
  out.parts = std::move(parts);
  return out;
}

// A value of the type, where `nulls` of ten values are NULL if they may be.
inline Item Random(std::mt19937& random, const Type& type, unsigned nulls, bool nullable = true) {
  const auto below = [&](unsigned most) { return static_cast<unsigned>(random() % most); };
  Item item{nullable && below(10) < nulls};
  if (type.has_list_offsets()) {
    const auto& child = type.fields()[0];
    for (auto count = std::vector{0U, 0U, 1U, 2U, 3U, 7U}[below(6)]; count; --count) item.parts.push_back(Random(random, child.type, nulls, child.nullable));
    if (type.id() == TypeId::kMap) for (size_t i = 0; i < item.parts.size(); ++i) item.parts[i].parts[0].text = "k" + std::to_string(i);
  } else if (type.id() == TypeId::kStruct) {
    // Under a NULL a field can be NULL that otherwise must not.
    for (const auto& field : type.fields()) item.parts.push_back(Random(random, field.type, nulls, field.nullable || item.null));
  } else if (type.has_byte_offsets()) {
    const std::vector<std::string> texts{"", "é", "seven x", "longer than sixteen bytes"};
    for (auto count = below(3); count; --count) item.text += texts[below(4)];
  } else if (type == Type::Boolean) {
    item.number = below(2);
  } else if (type.is_floating()) {
    const double value = (static_cast<int>(below(2000)) - 1000) / 4.0;
    item.number = type == Type::Float32 ? Int128{std::bit_cast<int32_t>(static_cast<float>(value))} : Int128{std::bit_cast<int64_t>(value)};
  } else if (type.id() == TypeId::Decimal128) {
    for (int digit = 0; digit < type.precision(); ++digit) item.number = item.number * 10 + below(10);
    if (below(2)) item.number = -item.number;
  } else {
    const auto bits = ValueBitWidth(type);
    const Int128 high = (Int128{1} << (bits - 1)) - 1;
    item.number = std::vector<Int128>{-high - 1, high, 0, 1, -1, static_cast<Int128>(below(100))}[below(6)];
  }
  return item;
}

class Maker {
 public:
  explicit Maker(unsigned seed) : random(seed), budget(std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 1 << 30)) {}
  std::mt19937 random;
  std::shared_ptr<QueryBudget> budget;
  // Whether nothing lies around the rows.
  bool plain = false;

  // The rows, behind up to eleven others.
  Column Make(const Type& type, const Items& rows, bool nullable = true) {
    Items all;
    const auto add = [&](size_t count) { for (; count; --count) all.push_back(Random(random, type, 3, nullable)); };
    Column column;
    column.offset = plain ? 0 : random() % 12;
    add(column.offset);
    all.insert(all.end(), rows.begin(), rows.end());
    // A bitmap can be there although no row is NULL.
    if (std::ranges::any_of(all, &Item::null) || (nullable && !plain && random() % 2))
      column.validity = Bits(all, [](const Item& item) { return !item.null; });
    if (type.id() == TypeId::kStruct) {
      column.children = NestedColumns::Make(budget, type, all.size(), [&](size_t field) {
        Items values;
        for (const auto& item : all) values.push_back(item.parts.empty() ? Random(random, type.fields()[field].type, 3) : item.parts[field]);
        return Make(type.fields()[field].type, values, type.fields()[field].nullable);
      });
    } else if (type.has_list_offsets()) {
      const auto& element = type.fields()[0];
      Items values;
      const auto between = [&] { for (size_t count = plain ? 0 : random() % 3; count; --count) values.push_back(Random(random, element.type, 3, element.nullable)); };
      between();
      std::vector<uint64_t> ends{values.size()};
      for (const auto& item : all) values.insert(values.end(), item.parts.begin(), item.parts.end()), ends.push_back(values.size());
      between();
      Offsets(column, type, ends);
      column.children = NestedColumns::Make(budget, type, values.size(), [&](size_t) { return Make(element.type, values, element.nullable); });
    } else if (type.has_byte_offsets()) {
      std::string text = plain ? "" : "xyz";
      std::vector<uint64_t> ends{text.size()};
      for (const auto& item : all) text += item.text, ends.push_back(text.size());
      Offsets(column, type, ends);
      column.values = Bytes(text);
    } else if (type == Type::Boolean) {
      column.values = Bits(all, [](const Item& item) { return item.number != 0; });
    } else {
      const size_t width = ValueBitWidth(type) / 8;
      std::string bytes(all.size() * width, '\0');
      for (size_t i = 0; i < all.size(); ++i) std::memcpy(bytes.data() + i * width, &all[i].number, width);
      column.values = Bytes(bytes);
    }
    return column;
  }

  // Batches of these rows, each with a layout of its own.
  Table Batches(const Schema& schema, const std::vector<Items>& columns, const std::vector<size_t>& sizes) {
    std::vector<Batch> batches;
    size_t first = 0;
    for (const auto size : sizes) {
      std::vector<Column> parts;
      for (size_t c = 0; c < columns.size(); ++c)
        parts.push_back(Make(schema.fields[c].type, {columns[c].begin() + static_cast<ptrdiff_t>(first), columns[c].begin() + static_cast<ptrdiff_t>(first + size)}, schema.fields[c].nullable));
      batches.push_back(MakeBatch(budget, schema, size, parts));
      first += size;
    }
    return Table::FromBatches(schema, std::move(batches));
  }

 private:
  Buffer Bytes(const std::string& bytes) { return Buffer::Copy(budget, std::as_bytes(std::span(bytes))); }
  template <class Test>
  Buffer Bits(const Items& items, const Test& test) {
    std::string bytes((items.size() + 7) / 8, '\0');
    for (size_t i = 0; i < items.size(); ++i) if (test(items[i])) bytes[i / 8] = static_cast<char>(bytes[i / 8] | 1 << i % 8);
    return Bytes(bytes);
  }
  void Offsets(Column& column, const Type& type, const std::vector<uint64_t>& ends) {
    column.offset_width = static_cast<uint8_t>(type.offset_width());
    std::string bytes(ends.size() * column.offset_width, '\0');
    for (size_t i = 0; i < ends.size(); ++i) std::memcpy(bytes.data() + i * column.offset_width, &ends[i], column.offset_width);
    column.offsets = Bytes(bytes);
  }
};

// Stops if a column has another type, such as one without a sign or with another scale. Its rows would show the same bits.
inline void CheckTypes(const Table& got, const std::vector<Type>& want, const std::string& what) {
  const auto& fields = got.schema().fields;
  for (size_t c = 0; c < std::max(fields.size(), want.size()); ++c)
    if (c >= fields.size() || c >= want.size() || fields[c].type != want[c])
      throw std::runtime_error(what + "\n  column " + std::to_string(c) + " is " + (c < fields.size() ? fields[c].type.ToString() : "missing") + " and not " +
                               (c < want.size() ? want[c].ToString() : "there"));
}
// Stops with the first row that is not as `want` says.
inline void CheckRows(const Table& got, const std::vector<std::string>& want, const std::string& what) {
  size_t row = 0;
  const auto differs = [&](const std::string& one, const std::string& other) {
    throw std::runtime_error(what + "\n  row " + std::to_string(row) + " is      " + one + "\n  and should be " + other);
  };
  for (const auto& batch : got.batches())
    for (uint64_t i = 0; i < batch.num_rows(); ++i, ++row) {
      const auto shown = ShowRow(batch, i);
      if (row >= want.size()) differs(shown, "missing");
      if (shown != want[row]) differs(shown, want[row]);
    }
  if (row != want.size()) differs("missing", want[row]);
}
}  // namespace nested_rows
