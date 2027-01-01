// SPDX-License-Identifier: MIT
#pragma once
#include <algorithm>
#include <cstring>
#include <optional>
#include <vector>

#include "batch.h"
#include "check.h"

using Cell = std::optional<int64_t>;

// Of a table that nobody keeps: Table::batches() is a view, so a temporary has none.
inline quixote::Batch FirstBatch(const quixote::Table& table) { return table.batches().front(); }

// A cell of a Float64 column holds the bits of the number, as Values() returns them.
inline quixote::Batch FixtureBatch(const quixote::Schema& schema,
    const std::vector<std::vector<Cell>>& columns, std::size_t offset = 0,
    bool unaligned = false) {
  using namespace quixote;
  using namespace quixote::detail;
  auto ledger = std::make_shared<MemoryLedger>();
  auto budget = std::make_shared<QueryBudget>(ledger, 1024 * 1024);
  const auto rows = columns.empty() ? 0 : columns[0].size();
  std::vector<Column> views;
  for (std::size_t c = 0; c < columns.size(); ++c) {
    CHECK(columns[c].size() == rows);
    const auto length = rows + offset;
    const bool eight_bytes = schema.fields[c].type.id() != TypeId::Decimal128 && ValueBitWidth(schema.fields[c].type) == 64;
    // Of an integer of up to 32 bits, a date or a time.
    const std::size_t narrow_bytes = schema.fields[c].type == Type::Date32 || schema.fields[c].type.is_time() ? 4 :
                                     schema.fields[c].type.integer_bits() / 8;
    const auto bytes = eight_bytes ? length * 8 :
                       narrow_bytes ? length * narrow_bytes :
                       schema.fields[c].type.id() == TypeId::Decimal128 ? length * 16 : (length + 7) / 8;
    auto data = std::make_shared<std::vector<std::byte>>(bytes + unaligned);
    auto valid = std::make_shared<std::vector<std::byte>>((length + 7) / 8);
    auto* values = data->data();
    if (unaligned) ++values;
    for (std::size_t r = 0; r < rows; ++r) {
      const auto index = offset + r;
      if (columns[c][r]) (*valid)[index / 8] |= std::byte(1 << (index % 8));
      const int64_t value = columns[c][r].value_or(0);
      if (eight_bytes) std::memcpy(values + 8 * index, &value, 8);
      else if (schema.fields[c].type.id() == TypeId::Decimal128) {
        const __int128_t decimal = value;
        std::memcpy(values + 16 * index, &decimal, 16);
      }
      else if (narrow_bytes) {
        const bool negative = schema.fields[c].type != Type::UInt8 && schema.fields[c].type != Type::UInt16 &&
                              schema.fields[c].type != Type::UInt32;
        const int64_t values_of_type = int64_t{1} << (8 * narrow_bytes), least = negative ? -values_of_type / 2 : 0;
        CHECK(value >= least && value < least + values_of_type);
        std::memcpy(values + narrow_bytes * index, &value, narrow_bytes);
      }
      else if (value != 0) values[index / 8] |= std::byte(1 << (index % 8));
    }
    views.push_back({Buffer::Import(ledger, data, {values, bytes}),
                     Buffer::Import(ledger, valid, *valid), offset});
  }
  return MakeBatch(budget, schema, rows, views);
}

// The same rows in batches of at most `rows`, of which the first can be smaller.
inline quixote::Table InBatchesOf(uint64_t rows, const quixote::Table& table, uint64_t first = UINT64_MAX) {
  using namespace quixote::detail;
  const auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 16 << 20);
  std::vector<quixote::Batch> batches;
  for (const auto& batch : table.batches())
    for (uint64_t at = 0, count; at < batch.num_rows(); at += count) {
      count = std::min({rows, batch.num_rows() - at, batches.empty() ? first : rows});
      std::vector<Column> columns(Columns(batch).begin(), Columns(batch).end());
      for (auto& column : columns) column.offset += at;
      batches.push_back(MakeBatch(budget, batch.schema(), count, columns));
    }
  return quixote::Table::FromBatches(table.schema(), std::move(batches));
}

inline std::vector<Cell> Values(const quixote::Table& table, std::size_t column = 0) {
  std::vector<Cell> values;
  for (const auto& batch : table.batches()) {
    const auto& data = quixote::detail::Columns(batch)[column];
    for (uint64_t r = 0; r < batch.num_rows(); ++r) {
      const auto index = data.offset + r;
      if (data.validity.size() &&
          (std::to_integer<unsigned>(data.validity.data()[index / 8]) & (1U << (index % 8))) == 0) {
        values.push_back({});
      } else if (batch.schema().fields[column].type == quixote::Type::Boolean) {
        values.push_back((std::to_integer<unsigned>(data.values.data()[index / 8]) >> (index % 8)) & 1);
      } else if (batch.schema().fields[column].type.id() == quixote::TypeId::Decimal128) {
        __int128_t value;
        std::memcpy(&value, data.values.data() + index * 16, 16);
        CHECK(value >= INT64_MIN && value <= INT64_MAX);
        values.push_back(static_cast<int64_t>(value));
      } else {
        const auto& type = batch.schema().fields[column].type;
        const auto bits = quixote::detail::ValueBitWidth(type);
        uint64_t value = 0;
        std::memcpy(&value, data.values.data() + index * (bits / 8), bits / 8);
        const auto rest = 64 - bits;  // Moved out and back in, with the sign if the type has one.
        values.push_back(type.is_unsigned_integer() ? static_cast<int64_t>(value) : static_cast<int64_t>(value << rest) >> rest);
      }
    }
  }
  return values;
}
