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
// In place of a piece, for all time of a series. No piece has this number or kOutside if it is longer than one unit of time.
constexpr uint64_t kSeries = uint64_t{1} << 63 | 1;
uint64_t Bits(uint64_t place) { return uint64_t{1} << (place & 63) | uint64_t{1} << ((place >> 6) & 63); }
// The sum, or the largest or smallest number if it is too large or too small.
int64_t Add(int64_t a, int64_t b) {
  int64_t sum;
  return __builtin_add_overflow(a, b, &sum) ? (b < 0 ? INT64_MIN : INT64_MAX) : sum;
}
// From `first` to `last`. Doubles are far apart for times that are far from zero, so the times themselves cannot become doubles before.
double Length(int64_t first, int64_t last) { return static_cast<double>(static_cast<uint64_t>(last) - static_cast<uint64_t>(first)); }

// Calls visit(begin, count, first, last, valid) for some left rows at a time, with the ends of their ranges. A range can lie between two times that
// a column can have, such as from 1.5 to 1.2 seconds before a whole one. No row lies in it, but the newest one before it still counts. So it stands for
// its first time alone then.
template <class Visit>
void ForEachRange(const Schema& schema, const PieceFilter::Ends& ends, std::span<const Column> columns, uint64_t rows, Visit visit) {
  const auto to_first = static_cast<int64_t>(ends.add_to_first.value_or(0)), to_last = static_cast<int64_t>(ends.add_to_last.value_or(0));
  std::array<int64_t, kStep> first, last;
  std::array<uint8_t, kStep> valid;
  for (uint64_t begin = 0; begin < rows; begin += kStep) {
    const auto count = static_cast<size_t>(std::min<uint64_t>(kStep, rows - begin));
    std::fill_n(valid.begin(), count, uint8_t{1});
    for (const auto column : {ends.first, ends.last}) ClearNulls(columns[column], begin, count, valid.data());
    ReadTimes(schema.fields[ends.first].type, columns[ends.first], begin, std::span(first).first(count));
    ReadTimes(schema.fields[ends.last].type, columns[ends.last], begin, std::span(last).first(count));
    for (size_t i = 0; i < count; ++i) {
      first[i] = ends.add_to_first ? Add(first[i], to_first) : INT64_MIN, last[i] = ends.add_to_last ? Add(last[i], to_last) : INT64_MAX;
      if (ends.beyond == PieceFilter::Ends::Beyond::Newest) last[i] = std::max(first[i], last[i]);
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

std::shared_ptr<const PieceFilter> PieceFilter::Make(const std::shared_ptr<BudgetResource>& resource, const Schema& schema, std::span<const size_t> keys,
                                                     const Ends& ends, std::span<const Batch> batches, uint64_t right_rows, bool inside) {
  for (const auto add : {ends.add_to_first.value_or(0), ends.add_to_last.value_or(0)}) if (add != static_cast<int64_t>(add)) return nullptr;
  const bool takes_one = ends.beyond != Ends::Beyond::Nothing;
  inside = inside && !takes_one;  // The scan then knows one end only.
  uint64_t ranges = 0;
  double length = 0;
  int64_t earliest = INT64_MAX, latest = INT64_MIN;
  for (const auto& batch : batches)
    ForEachRange(schema, ends, Columns(batch), batch.num_rows(), [&](uint64_t, size_t count, const int64_t* first, const int64_t* last, const uint8_t* valid) {
      for (size_t i = 0; i < count; ++i) {
        if (!valid[i]) continue;
        ++ranges, length += Length(first[i], last[i]);
        earliest = std::min(earliest, first[i]), latest = std::max(latest, last[i]);
      }
    });
  std::shared_ptr<PieceFilter> out(new PieceFilter(resource, ends.beyond, earliest, latest, right_rows));
  if (!ranges) return inside ? nullptr : out;

  // The time of all series together, in which the ranges lie, and how many pieces there should be of it. A piece is as long as the average
  // range or up to twice that, so a range touches two pieces at most in the average. If one row is enough of all others, longer pieces are
  // better, as long as the ranges touch few of them.
  const auto count = static_cast<double>(ranges), average = length / count;
  const auto known = CountSeries(schema, keys, batches).value_or(ranges);
  const auto span = Length(earliest, latest) * static_cast<double>(known);
  const auto pieces = takes_one ? std::min<uint64_t>(right_rows / ranges / 8, 64) : 0;
  const auto shortest = std::max(average, pieces ? span / count / static_cast<double>(pieces) : 0.0);
  out->shift_ = std::clamp(std::ilogb(std::max(shortest, 0.5)) + 1, int(takes_one), 62);
  // With few right rows for each left one, no piece has enough of them to drop some. And if the touched pieces lie anywhere, half of the time
  // is free of them as long as they are seven tenths as long together.
  const bool most = (takes_one && pieces < 4) || count * (average + std::ldexp(1.0, out->shift_)) > 0.7 * span;
  // The right side can still have many series that no left row has.
  if (most && keys.empty()) return inside ? nullptr : out;
  out->only_series_ = most;

  // Sixteen bits or more for each piece. So one in a hundred rows passes by chance. Of the series there can be more than a few rows have shown.
  const auto words = std::bit_ceil(std::max<uint64_t>((most ? std::min<uint64_t>(4 * known, ranges) : ranges) / 2, 16));
  out->words_.resize(words);
  out->word_shift_ = 64 - std::countr_zero(words);
  std::array<uint64_t, kStep> series;
  std::array<uint8_t, kStep> named;
  for (const auto& batch : batches) {
    const auto columns = Columns(batch);
    ForEachRange(schema, ends, columns, batch.num_rows(), [&](uint64_t begin, size_t rows, const int64_t* first, const int64_t* last, const uint8_t* valid) {
      HashSeries(schema, keys, columns, begin, rows, series.data(), named.data());
      for (size_t i = 0; i < rows; ++i) {
        if (!(valid[i] & named[i])) continue;
        const auto add = [&](uint64_t piece) {
          const auto place = Number(series[i], piece);
          out->words_[place >> out->word_shift_] |= Bits(place);
        };
        if (most || takes_one) add(kSeries);
        if (most) continue;
        const auto piece = static_cast<uint64_t>(first[i] >> out->shift_), after = static_cast<uint64_t>(last[i] >> out->shift_) + 1;
        for (uint64_t p = piece; p != after; ++p) add(p);
      }
    });
  }
  return out;
}

namespace {
// The newest or the oldest row of each piece of a series, among the rows of one batch.
class OneOfEach {
 public:
  OneOfEach(std::pmr::memory_resource* resource, size_t most) : most_(most), slots_(1024, 0, resource), kept_(resource) {}
  struct Kept {
    uint64_t series, piece;
    int64_t time;
    uint32_t row;
  };
  std::span<const Kept> kept() const { return kept_; }
  // False if there are too many. `same(a, b)` tells whether two rows have equal keys, and `counts()` whether a series does that is not there yet.
  template <class Same, class Counts>
  bool Add(const Kept& row, bool newest, Same same, Counts counts) {
    for (auto slot = Number(row.series, row.piece);; ++slot) {
      auto& at = slots_[slot & (slots_.size() - 1)];
      if (!at) {
        if (!counts()) return true;
        kept_.push_back(row);
        at = static_cast<uint32_t>(kept_.size());
        if (2 * kept_.size() > slots_.size()) Grow();
        return kept_.size() <= most_;
      }
      auto& old = kept_[at - 1];
      if (old.series != row.series || old.piece != row.piece || !same(old.row, row.row)) continue;
      // Of rows with the same time the last one is the newest, and the first one the oldest.
      if (newest ? row.time >= old.time : row.time < old.time) old = row;
      return true;
    }
  }

 private:
  void Grow() {
    slots_.assign(2 * slots_.size(), 0);
    for (uint32_t k = 0; k < kept_.size(); ++k) {
      auto slot = Number(kept_[k].series, kept_[k].piece);
      while (slots_[slot & (slots_.size() - 1)]) ++slot;
      slots_[slot & (slots_.size() - 1)] = k + 1;
    }
  }
  const size_t most_;
  std::pmr::vector<uint32_t> slots_;  // Each one the number of an entry of kept_, from one on.
  std::pmr::vector<Kept> kept_;
};

// Whether test(bytes) holds for the values of a column or of one below it. Those of a struct or a list lie below it. Many columns can have the same
// dictionary, so that does not count.
template <class Test>
bool AnyValues(const Column& column, const Test& test) {
  if (column.values.size() && test(column.values.data())) return true;
  return column.children && !Dictionary(column) && std::ranges::any_of(column.children->columns, [&](const Column& below) { return AnyValues(below, test); });
}
bool ShareValues(const Column& a, const Column& b) {
  return AnyValues(a, [&](const void* some) { return AnyValues(b, [&](const void* other) { return some == other; }); });
}
}  // namespace

std::optional<size_t> PieceFilter::Choose(const std::shared_ptr<BudgetResource>& resource, const Schema& schema, std::span<const size_t> keys, size_t time,
                           const Batch& batch, uint64_t first, uint64_t rows, std::span<uint32_t> chosen) const {
  constexpr uint64_t kOutside = uint64_t{1} << 63;  // No piece has this number, as they are longer than one unit of time if this is needed.
  const auto columns = Columns(batch);
  std::array<uint64_t, kStep> series;
  std::array<int64_t, kStep> times;
  std::array<uint8_t, kStep> valid;
  const bool all = words_.empty(), takes_one = beyond_ != Ends::Beyond::Nothing, newest = beyond_ == Ends::Beyond::Newest;
  size_t some = 0;
  const auto has = [&](uint64_t a_series, uint64_t piece) {
    const auto place = Number(a_series, piece), bits = Bits(place);
    return (words_[place >> word_shift_] & bits) == bits;
  };
  // Calls visit(row, place, piece) for the rows that no range touches, and gives all others to `chosen`.
  const auto go = [&](auto visit) {
    for (uint64_t begin = first, end = first + rows; begin < end; begin += kStep) {
      const auto count = static_cast<size_t>(std::min<uint64_t>(kStep, end - begin));
      ReadTimes(schema.fields[time].type, columns[time], begin, std::span(times).first(count));
      if (!takes_one && (all || only_series_)) {
        // The ranges lie close together, so mostly no row is among them.
        unsigned inside = 0;
        for (size_t i = 0; i < count; ++i) inside |= unsigned(times[i] >= earliest_) & unsigned(times[i] <= latest_);
        if (!inside) continue;
      }
      HashSeries(schema, keys, columns, begin, count, series.data(), valid.data());
      ClearNulls(columns[time], begin, count, valid.data());
      for (size_t i = 0; i < count; ++i) {
        const auto piece = static_cast<uint64_t>(times[i] >> shift_);
        bool touched = times[i] >= earliest_ && times[i] <= latest_;
        if (!all) touched &= has(series[i], only_series_ ? kSeries : piece);
        chosen[some] = static_cast<uint32_t>(begin + i);
        some += size_t(touched & bool(valid[i]));
        if constexpr (!std::is_same_v<decltype(visit), std::nullptr_t>)
          if (!touched && valid[i] && !visit(i, static_cast<uint32_t>(begin + i), piece)) return false;
      }
    }
    return true;
  };
  if (!takes_one) {
    go(nullptr);
    return some;
  }
  OneOfEach each(resource.get(), rows / 2);
  // Two series can have one number. With a single number as the key they cannot.
  const bool exact = keys.empty() || (keys.size() == 1 && !schema.fields[keys[0]].type.has_byte_offsets());
  const auto same = [&](uint32_t a, uint32_t b) { return exact || EqualKeys(schema, keys, columns, a, keys, columns, b); };
  const bool fits = go([&](size_t i, uint32_t row, uint64_t piece) {
    // On the other side of all ranges nobody takes a row.
    if (newest ? times[i] > latest_ : times[i] < earliest_) return true;
    if (newest ? times[i] < earliest_ : times[i] > latest_) piece = kOutside;
    return each.Add({series[i], piece, times[i], row}, newest, same, [&] { return all || has(series[i], kSeries); });
  });
  if (!fits) return {};
  // Puts these rows between the others, from the end on. So nothing has to move twice.
  std::pmr::vector<uint32_t> late(resource.get());
  late.reserve(each.kept().size());
  for (const auto& kept : each.kept()) late.push_back(kept.row);
  std::ranges::sort(late);
  auto at = some + late.size();
  for (auto from = some, left = late.size(); left; --at) chosen[at - 1] = from && chosen[from - 1] > late[left - 1] ? chosen[--from] : late[--left];
  return some + late.size();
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
    // A column can be there twice, and its bytes only once. Then its second copy comes on top, too.
    const auto again = [&] { return std::ranges::any_of(columns.first(c), [&](const Column& other) { return ShareValues(column, other); }); };
    if (column.ChargedTo(budget) && !again()) saved += all - std::min(all, some);
    else borrowed += all, copied += some;
  }
  return copied <= saved || static_cast<double>(borrowed + kIndexBytes * rows) / static_cast<double>(rows) * static_cast<double>(right_rows_) <=
                                static_cast<double>(budget.state()->limit) / 4;
}

std::optional<Batch> PieceFilter::Select(const std::shared_ptr<QueryBudget>& budget, const std::shared_ptr<BudgetResource>& resource, const Schema& schema,
                                         std::span<const size_t> keys, size_t time, const Batch& batch) const {
  // To test a row takes far less than to keep it and to sort it, so it is worth it if a quarter of the rows can go. Once it was not for some
  // batches, it only looks at one of sixteen, until that changes.
  const auto rows = batch.num_rows();
  // A few rows tell if a batch has other series than the left rows. They come from all parts of it, as it can be in the order of the series.
  constexpr uint64_t kParts = 16, kFew = 16;
  if (only_series_ && beyond_ == Ends::Beyond::Nothing && rows > 4 * kParts * kFew) {
    std::array<uint32_t, kFew + 1> few;
    uint64_t pass = 0;
    for (uint64_t part = 0; part < kParts; ++part) pass += *Choose(resource, schema, keys, time, batch, part * (rows / kParts), kFew, few);
    if (pass > kParts * kFew * 3 / 4) return {};
  }
  const auto patience = patience_.load(std::memory_order_relaxed);
  if (batches_.fetch_add(1, std::memory_order_relaxed) % 16 && !patience) return {};
  std::pmr::vector<uint32_t> chosen(rows + 1, resource.get());
  const auto some = Choose(resource, schema, keys, time, batch, 0, rows, chosen);
  chosen.resize(some.value_or(0));
  const bool drops = some && 4 * (rows - *some) >= rows && MayCopy(*budget, schema, batch, chosen);
  patience_.store(drops ? std::min(patience + 3, kPatience) : std::max(patience - 1, 0), std::memory_order_relaxed);
  if (!drops) return {};
  const auto columns = Columns(batch);
  std::pmr::vector<Column> out(resource.get());
  for (size_t c = 0; c < columns.size(); ++c) out.push_back(GatherColumn(budget, schema.fields[c], columns[c], chosen));
  return MakeSinkBatch(budget, schema, *some, out);
}
}  // namespace quixote::detail
