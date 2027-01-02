// SPDX-License-Identifier: MIT
#pragma once
#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <span>
#include <vector>

#include "batch.h"
#include "pipeline.h"
#include "scan.h"

namespace quixote::detail {
// Whether the planner can look at rows of this input.
inline bool IsInMemory(const Input& input) { return input.table || (input.scan && input.scan->IsInMemory()); }
inline uint64_t RowsInMemory(const Input& input) {
  return input.table ? input.table->num_rows() : input.scan->EstimatedRows().value_or(0);
}

// Finds pieces of rows(piece) rows from each of `begins`, which increase, in batches that have length(i) rows. The last
// batch can end them earlier.
// Calls see(piece, batch, row, count) once for each batch that a piece has rows in.
template <class Rows, class Length, class See>
void FindPieces(size_t batches, std::span<const uint64_t> begins, Rows&& rows, Length&& length, See&& see) {
  size_t batch = 0;
  uint64_t first = 0;
  for (size_t piece = 0; piece < begins.size(); ++piece) {
    for (; batch < batches && begins[piece] >= first + length(batch); ++batch) first += length(batch);
    uint64_t row = begins[piece] - first, left = rows(piece);
    for (size_t i = batch; i < batches && left; row = 0, ++i) {
      const auto count = std::min(left, length(i) - row);
      if (count) see(piece, i, row, count);
      left -= count;
    }
  }
}

// Calls see(piece, columns, row, count) for `rows` rows from each of `begins`, which increase, and more than once for a
// piece that lies in several batches. Of the columns only the wanted ones need to have values. The rows are the same
// whether the application registered its table or a query brings it along, and however it is divided into batches. So all
// of them get the same plan. False if there are no rows at hand.
template <class See>
bool VisitSomeRows(const Input& input, const std::vector<bool>& wanted, std::span<const uint64_t> begins, uint64_t rows, See&& see) {
  if (!input.table) {
    const auto parts = input.scan->SomeRows(wanted, begins, rows);
    if (!parts) return false;
    for (const auto& [piece, batch] : *parts) see(piece, Columns(batch), uint64_t{0}, batch.num_rows());
    return true;
  }
  const auto batches = input.table->batches();
  FindPieces(batches.size(), begins, [&](size_t) { return rows; }, [&](size_t i) { return batches[i].num_rows(); },
             [&](size_t piece, size_t i, uint64_t row, uint64_t count) { see(piece, Columns(batches[i]), row, count); });
  return true;
}

template <typename T>
void AddBounds(const Column& column, uint64_t row, uint64_t rows, ScanColumnStats& bounds) {
  const auto* valid = column.validity.size() ? reinterpret_cast<const uint8_t*>(column.validity.data()) : nullptr;
  for (row += column.offset; rows; --rows, ++row) {
    if (valid && !(valid[row / 8] >> (row % 8) & 1)) continue;
    T value;
    std::memcpy(&value, column.values.data() + row * sizeof(T), sizeof(T));
    if (!bounds.has_int_bounds) bounds.min_int = bounds.max_int = value;
    bounds.has_int_bounds = true;
    bounds.min_int = std::min<int64_t>(bounds.min_int, value);
    bounds.max_int = std::max<int64_t>(bounds.max_int, value);
  }
}

// Widens the bounds with the values of these rows, if they are whole numbers or dates.
inline void AddIntBounds(const Column& column, const Type& type, uint64_t row, uint64_t rows, ScanColumnStats& bounds) {
  switch (type.id()) {
    case TypeId::Int8: AddBounds<int8_t>(column, row, rows, bounds); break;
    case TypeId::Int16: AddBounds<int16_t>(column, row, rows, bounds); break;
    case TypeId::Int32: case TypeId::Date32: AddBounds<int32_t>(column, row, rows, bounds); break;
    case TypeId::Int64: case TypeId::Timestamp: case TypeId::kDuration: AddBounds<int64_t>(column, row, rows, bounds); break;
    default: break;
  }
}
}  // namespace quixote::detail
