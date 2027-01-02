// SPDX-License-Identifier: MIT
#include "piece_filter.h"

#include <algorithm>
#include <array>
#include <bit>
#include <cmath>
#include <limits>

#include "../kernels.h"
#include "../memory.h"
#include "../nested.h"
#include "../text_hash.h"
#include "../utf8.h"
#include "../vendor/arrow/bit_util.h"
#include "series_index.h"

namespace quixote::detail {
namespace {
constexpr size_t kStep = 1024;  // rows at a time

bool IsValid(const Column& column, uint64_t row) {
  return !column.validity.size() || bits::GetBit(reinterpret_cast<const uint8_t*>(column.validity.data()), column.offset + row);
}
void ClearNulls(const Column& column, uint64_t begin, size_t count, uint8_t* valid) {
  if (column.validity.size())
    for (size_t i = 0; i < count; ++i) valid[i] &= uint8_t(IsValid(column, begin + i));
}

// A number for the series of each row, and whether it has one.
void HashSeries(const Schema& schema, std::span<const size_t> keys, std::span<const Column> columns, uint64_t begin, size_t count,
                uint64_t* hashes, uint8_t* valid) {
  std::fill_n(hashes, count, uint64_t{0});
  std::fill_n(valid, count, uint8_t{1});
  const auto add = [&](size_t i, uint64_t word) {
    const auto mixed = (hashes[i] ^ word) * UINT64_C(0x9e3779b97f4a7c15);
    hashes[i] = mixed ^ (mixed >> 32);
  };
  std::array<int64_t, kStep> values;
  for (const auto key : keys) {
    const auto& column = columns[key];
    const auto type = schema.fields[key].type;
    ClearNulls(column, begin, count, valid);
    if (type.has_byte_offsets()) {
      for (size_t i = 0; i < count; ++i) add(i, valid[i] ? HashText64(*StringAt(column, begin + i)) : 0);
    } else if (type == Type::Boolean) {
      for (size_t i = 0; i < count; ++i) add(i, bits::GetBit(reinterpret_cast<const uint8_t*>(column.values.data()), column.offset + begin + i));
    } else {
      ReadTimes(type, column, begin, std::span(values).first(count));
      for (size_t i = 0; i < count; ++i) add(i, static_cast<uint64_t>(values[i]));
    }
  }
}

uint64_t Number(uint64_t series, uint64_t piece) {
  const auto mixed = (series + piece * UINT64_C(0xbf58476d1ce4e5b9)) * UINT64_C(0x94d049bb133111eb);
  return mixed ^ (mixed >> 29);
}
uint64_t Bits(uint64_t place) { return uint64_t{1} << (place & 63) | uint64_t{1} << ((place >> 6) & 63); }
int64_t Within64(Int128 value) {
  return static_cast<int64_t>(std::clamp<Int128>(value, std::numeric_limits<int64_t>::min(), std::numeric_limits<int64_t>::max()));
}

// Calls visit(begin, count, first, last, valid) for some left rows at a time, with the ends of their ranges.
template <class Visit>
void ForEachRange(const Schema& schema, const PieceFilter::Ends& ends, std::span<const Column> columns, uint64_t rows, Visit visit) {
  std::array<int64_t, kStep> first, last;
  std::array<uint8_t, kStep> valid;
  for (uint64_t begin = 0; begin < rows; begin += kStep) {
    const auto count = static_cast<size_t>(std::min<uint64_t>(kStep, rows - begin));
    std::fill_n(valid.begin(), count, uint8_t{1});
    for (const auto column : {ends.first, ends.last}) ClearNulls(columns[column], begin, count, valid.data());
    ReadTimes(schema.fields[ends.first].type, columns[ends.first], begin, std::span(first).first(count));
    ReadTimes(schema.fields[ends.last].type, columns[ends.last], begin, std::span(last).first(count));
    for (size_t i = 0; i < count; ++i) {
      first[i] = Within64(Int128{first[i]} + ends.add_to_first), last[i] = Within64(Int128{last[i]} + ends.add_to_last);
      valid[i] &= uint8_t(first[i] <= last[i]);
    }
    visit(begin, count, first.data(), last.data(), valid.data());
  }
}

// About how many series the left rows have. Nothing if they have too many to tell from a few rows.
std::optional<size_t> CountSeries(const Schema& schema, std::span<const size_t> keys, std::span<const Batch> batches) {
  if (keys.empty()) return 1;
  uint64_t rows = 0;
  for (const auto& batch : batches) rows += batch.num_rows();
  const auto step = rows / kStep + 1;
  std::array<uint64_t, kStep> series;
  size_t count = 0;
  uint8_t valid;
  uint64_t next = 0, begin = 0;
  for (const auto& batch : batches) {
    for (; next < begin + batch.num_rows(); next += step) {
      HashSeries(schema, keys, Columns(batch), next - begin, 1, &series[count], &valid);
      count += valid;
    }
    begin += batch.num_rows();
  }
  const auto some = std::span(series).first(count);
  std::ranges::sort(some);
  const auto different = count - std::ranges::unique(some).size();
  return different > count / 2 ? std::nullopt : std::optional(std::max<size_t>(different, 1));
}
}  // namespace

PieceFilter::PieceFilter(const std::shared_ptr<BudgetResource>& resource, int shift, uint64_t pieces, uint64_t right_rows)
    : resource_(resource), shift_(shift), words_(resource_.get()), right_rows_(right_rows) {
  // Sixteen bits or more for each piece, of which it sets two. So one in a hundred rows passes by chance.
  const auto words = std::bit_ceil(std::max<uint64_t>(pieces / 4, 16));
  words_.resize(words);
  word_shift_ = 64 - std::countr_zero(words);
}

std::shared_ptr<const PieceFilter> PieceFilter::Make(const std::shared_ptr<BudgetResource>& resource, const Schema& schema, std::span<const size_t> keys,
                                                     const Ends& ends, std::span<const Batch> batches, uint64_t right_rows, bool inside) {
  uint64_t ranges = 0;
  Int128 length = 0;
  int64_t earliest = INT64_MAX, latest = INT64_MIN;
  for (const auto& batch : batches)
    ForEachRange(schema, ends, Columns(batch), batch.num_rows(), [&](uint64_t, size_t count, const int64_t* first, const int64_t* last, const uint8_t* valid) {
      for (size_t i = 0; i < count; ++i)
        if (valid[i]) ++ranges, length += Int128{last[i]} - first[i], earliest = std::min(earliest, first[i]), latest = std::max(latest, last[i]);
    });
  if (!ranges) return nullptr;
  // A piece is as long as the average range or up to twice that. So a range touches two pieces at most in the average, wherever it begins.
  const auto average = static_cast<uint64_t>(length / ranges);
  const int shift = std::min(static_cast<int>(std::bit_width(average)), 62);
  if (inside) {
    // If the pieces lie anywhere in the time of all series, half of that is free of them as long as they are seven tenths as long together.
    const auto series = CountSeries(schema, keys, batches);
    const auto pieces = static_cast<double>(ranges) * (static_cast<double>(average) + std::ldexp(1.0, shift));
    if (series && pieces > 0.7 * static_cast<double>(*series) * static_cast<double>(Int128{latest} - earliest)) return nullptr;
  }
  std::shared_ptr<PieceFilter> out(new PieceFilter(resource, shift, 2 * ranges, right_rows));
  std::array<uint64_t, kStep> series;
  std::array<uint8_t, kStep> named;
  for (const auto& batch : batches) {
    const auto columns = Columns(batch);
    ForEachRange(schema, ends, columns, batch.num_rows(), [&](uint64_t begin, size_t count, const int64_t* first, const int64_t* last, const uint8_t* valid) {
      HashSeries(schema, keys, columns, begin, count, series.data(), named.data());
      for (size_t i = 0; i < count; ++i) {
        if (!(valid[i] & named[i])) continue;
        const auto begin_piece = static_cast<uint64_t>(first[i] >> shift), pieces = static_cast<uint64_t>(last[i] >> shift) - begin_piece + 1;
        for (uint64_t piece = 0; piece < pieces; ++piece) {
          const auto place = Number(series[i], begin_piece + piece);
          out->words_[place >> out->word_shift_] |= Bits(place);
        }
      }
    });
  }
  return out;
}

// The join takes the columns of a table in memory as they are, and a copy of them comes on top. Each row that goes saves its place in the index
// of the join, and its values in the columns that belong to the query. If that is less, there has to be room for all rows. A place takes 8 bytes for
// the time, and up to about 20 with the series and the number of the row, which an index without keys over rows in their order does not need.
bool PieceFilter::MayCopy(const QueryBudget& budget, const Schema& schema, const Batch& batch, std::span<const uint32_t> chosen) const {
  constexpr uint64_t kLeastBytes = 8, kIndexBytes = 20;
  const auto columns = Columns(batch);
  const auto rows = batch.num_rows(), gone = rows - chosen.size();
  uint64_t borrowed = 0, copied = 0, saved = kLeastBytes * gone;
  for (size_t c = 0; c < columns.size(); ++c) {
    const auto& column = columns[c];
    const auto type = schema.fields[c].type;
    const auto all = ColumnRangeBytes(type, column, 0, rows);
    // The rows that stay can have the long texts.
    uint64_t some = 0;
    if (type.has_byte_offsets() || type.is_nested()) for (const auto row : chosen) some += ColumnRangeBytes(type, column, row, 1);
    else some = all / rows * chosen.size();
    if (column.ChargedTo(budget)) saved += all - std::min(all, some);
    else borrowed += all, copied += some;
  }
  return copied <= saved || static_cast<double>(borrowed + kIndexBytes * rows) / static_cast<double>(rows) * static_cast<double>(right_rows_) <=
                                static_cast<double>(budget.state()->limit) / 4;
}

std::optional<Batch> PieceFilter::Select(const std::shared_ptr<QueryBudget>& budget, const std::shared_ptr<BudgetResource>& resource, const Schema& schema,
                                         std::span<const size_t> keys, size_t time, const Batch& batch) const {
  // If most rows pass, it only looks at one batch of sixteen, to see whether that changes. A few batches say little, as they can be short.
  constexpr uint64_t kFirstRows = 1 << 16;
  const auto number = batches_.fetch_add(1, std::memory_order_relaxed);
  const auto tested = tested_.load(std::memory_order_relaxed), passed = passed_.load(std::memory_order_relaxed);
  if (number % 16 && tested >= kFirstRows && passed > tested / 2) return {};
  const auto columns = Columns(batch);
  const auto rows = batch.num_rows();
  std::pmr::vector<uint32_t> chosen(rows, resource.get());
  size_t some = 0;
  std::array<uint64_t, kStep> series;
  std::array<int64_t, kStep> times;
  std::array<uint8_t, kStep> valid;
  for (uint64_t begin = 0; begin < rows; begin += kStep) {
    const auto count = static_cast<size_t>(std::min<uint64_t>(kStep, rows - begin));
    HashSeries(schema, keys, columns, begin, count, series.data(), valid.data());
    ClearNulls(columns[time], begin, count, valid.data());
    ReadTimes(schema.fields[time].type, columns[time], begin, std::span(times).first(count));
    for (size_t i = 0; i < count; ++i) {
      const auto place = Number(series[i], static_cast<uint64_t>(times[i] >> shift_)), bits = Bits(place);
      chosen[some] = static_cast<uint32_t>(begin + i);
      some += valid[i] & uint8_t((words_[place >> word_shift_] & bits) == bits);
    }
  }
  tested_.fetch_add(rows, std::memory_order_relaxed);
  passed_.fetch_add(some, std::memory_order_relaxed);
  chosen.resize(some);
  if (some > rows / 2 || !MayCopy(*budget, schema, batch, chosen)) return {};
  std::pmr::vector<Column> out(resource.get());
  for (size_t c = 0; c < columns.size(); ++c) out.push_back(GatherColumn(budget, schema.fields[c], columns[c], chosen));
  return MakeSinkBatch(budget, schema, some, out);
}
}  // namespace quixote::detail
