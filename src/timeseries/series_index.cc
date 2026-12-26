// SPDX-License-Identifier: MIT
#include "series_index.h"
#include <algorithm>
#include <cstring>
#include <tuple>
#include "../kernels.h"
#include "../nested.h"
#include "../text_hash.h"
#include "../utf8.h"

namespace quixote::detail {
namespace {
uint64_t Mix(uint64_t word) {
  word ^= word >> 30;
  word *= UINT64_C(0xbf58476d1ce4e5b9);
  word ^= word >> 27;
  word *= UINT64_C(0x94d049bb133111eb);
  return word ^ (word >> 31);
}

const uint8_t* ValidBits(const Column& column) {
  return column.validity.size() ? reinterpret_cast<const uint8_t*>(column.validity.data()) : nullptr;
}
bool Valid(const Column& column, uint64_t row) {
  const auto* bits = ValidBits(column);
  return !bits || bits::GetBit(bits, column.offset + row);
}
bool BooleanAt(const Column& column, uint64_t row) {
  return bits::GetBit(reinterpret_cast<const uint8_t*>(column.values.data()), column.offset + row);
}
std::string_view TextAt(const Column& column, uint64_t row) {
  const auto start = StringOffset(column, column.offset + row);
  const auto end = StringOffset(column, column.offset + row + 1);
  return end == start ? std::string_view{}
                      : std::string_view(reinterpret_cast<const char*>(column.values.data()) + start, size_t(end - start));
}

// Calls visit.template operator()<T>() with an unsigned type as wide as a value of this type.
template <class Visit>
void VisitWidth(Type type, Visit visit) {
  switch (ValueBitWidth(type)) {
    case 8: return visit.template operator()<uint8_t>();
    case 16: return visit.template operator()<uint16_t>();
    case 32: return visit.template operator()<uint32_t>();
    case 64: return visit.template operator()<uint64_t>();
    default: throw EngineError(ErrorCode::Internal, "unsupported width of a series key");
  }
}
template <class T>
T LoadAt(const std::byte* values, uint64_t row) {
  T value;
  std::memcpy(&value, values + row * sizeof(T), sizeof(T));
  return value;
}
uint64_t FixedWord(Type type, const Column& column, uint64_t row) {
  uint64_t word = 0;
  VisitWidth(type, [&]<class T>() { word = LoadAt<T>(column.values.data(), column.offset + row); });
  return word;
}

// Compares keys without nulls.
bool EqualKeys(const Schema& schema, std::span<const size_t> keys, std::span<const Column> columns, uint64_t row,
               std::span<const size_t> other_keys, std::span<const Column> others, uint64_t other) {
  for (size_t k = 0; k < keys.size(); ++k) {
    const auto type = schema.fields[keys[k]].type;
    const auto &a = columns[keys[k]], &b = others[other_keys[k]];
    const bool equal = type.has_byte_offsets() ? TextAt(a, row) == TextAt(b, other)
        : type == Type::Boolean ? BooleanAt(a, row) == BooleanAt(b, other)
                                : FixedWord(type, a, row) == FixedWord(type, b, other);
    if (!equal) return false;
  }
  return true;
}
}  // namespace

void CheckSeriesTypes(const Schema& schema, const SeriesColumns& columns) {
  for (const auto key : columns.keys) {
    const auto type = schema.fields[key].type;
    if (!type.integer_bits() && !type.has_byte_offsets() && !type.is_date() && !type.is_time() &&
        type != Type::Boolean && type.id() != TypeId::Timestamp)
      throw EngineError(ErrorCode::Type, "a series key must be an integer, boolean, string, date or time, not " +
                                             type.ToString());
  }
  const auto time = schema.fields[columns.time].type;
  if (!time.integer_bits() && !time.is_date() && !time.is_time() && time.id() != TypeId::Timestamp)
    throw EngineError(ErrorCode::Type, "the time of a series must be a timestamp, date, time or integer, not " +
                                           time.ToString());
}

void MarkSeriesChanges(const Schema& schema, std::span<const size_t> keys, std::span<const Column> columns,
                       uint64_t begin, std::span<uint8_t> changed) {
  if (changed.empty()) return;
  std::memset(changed.data(), 0, changed.size());
  for (const auto key : keys) {
    const auto& column = columns[key];
    const auto type = schema.fields[key].type;
    if (type.has_byte_offsets()) {
      auto previous = TextAt(column, begin);
      for (size_t i = 1; i < changed.size(); ++i) {
        const auto text = TextAt(column, begin + i);
        changed[i] |= text != previous;
        previous = text;
      }
    } else if (type == Type::Boolean) {
      for (size_t i = 1; i < changed.size(); ++i)
        changed[i] |= BooleanAt(column, begin + i) != BooleanAt(column, begin + i - 1);
    } else {
      VisitWidth(type, [&]<class T>() {
        const auto* values = column.values.data() + (column.offset + begin) * sizeof(T);
        T previous = LoadAt<T>(values, 0);
        for (size_t i = 1; i < changed.size(); ++i) {
          const T value = LoadAt<T>(values, i);
          changed[i] |= value != previous;
          previous = value;
        }
      });
    }
    if (const auto* valid = ValidBits(column))
      for (size_t i = 1; i < changed.size(); ++i)
        changed[i] |= bits::GetBit(valid, column.offset + begin + i) != bits::GetBit(valid, column.offset + begin + i - 1);
  }
  changed[0] = 1;
}

void ReadTimes(Type type, const Column& column, uint64_t begin, std::span<int64_t> times) {
  const auto copy = [&]<class T>() {
    const auto* values = column.values.data() + (column.offset + begin) * sizeof(T);
    for (size_t i = 0; i < times.size(); ++i) times[i] = LoadAt<T>(values, i);
  };
  const bool is_signed = !type.is_unsigned_integer();
  switch (ValueBitWidth(type)) {
    case 8: return is_signed ? copy.template operator()<int8_t>() : copy.template operator()<uint8_t>();
    case 16: return is_signed ? copy.template operator()<int16_t>() : copy.template operator()<uint16_t>();
    case 32: return is_signed ? copy.template operator()<int32_t>() : copy.template operator()<uint32_t>();
    default: copy.template operator()<int64_t>();
  }
  // Moving all unsigned numbers down by 2^63 keeps their order and their distances.
  if (type == Type::UInt64)
    for (auto& time : times) time = static_cast<int64_t>(static_cast<uint64_t>(time) ^ (uint64_t{1} << 63));
}

SeriesIndex::SeriesIndex(std::shared_ptr<BudgetResource> resource, const Schema& schema, SeriesColumns columns,
                         size_t task_rows, size_t lookup_rows)
    : resource_(std::move(resource)), schema_(schema), columns_(std::move(columns)), task_rows_(task_rows),
      lookup_rows_(lookup_rows), text_keys_(resource_.get()), batches_(resource_.get()), starts_(resource_.get()),
      views_(resource_.get()), chunks_(resource_.get()), tasks_(resource_.get()), groups_(resource_.get()),
      times_(resource_.get()), rows_(resource_.get()), ranges_(resource_.get()) {
  for (const auto key : columns_.keys) text_keys_.push_back(schema.fields[key].type.has_byte_offsets());
}

SeriesIndex::View::View(const Column& column)
    : values(column.values.data()), valid(ValidBits(column)), offsets(column.offsets.data()), offset(column.offset),
      offset_width(column.offset_width) {}

void SeriesIndex::Append(const std::shared_ptr<QueryBudget>& budget, Batch batch) {
  if (!batch.num_rows()) return;
  if (batch.num_rows() >= none - size_)
    throw EngineError(ErrorCode::ResourceLimit, "too many rows for an index of series");
  if (std::ranges::any_of(Columns(batch), [](const Column& c) { return c.value_width != 0; })) {
    // A scan can hand on decimals in fewer bytes. Every batch here has the same layout.
    std::pmr::vector<uint32_t> all(batch.num_rows(), resource_.get());
    for (uint32_t i = 0; i < all.size(); ++i) all[i] = i;
    std::pmr::vector<Column> wide(Columns(batch).begin(), Columns(batch).end(), resource_.get());
    for (size_t c = 0; c < wide.size(); ++c)
      if (wide[c].value_width) wide[c] = GatherColumn(budget, schema_.fields[c], wide[c], all);
    batch = MakeSinkBatch(budget, schema_, batch.num_rows(), wide);
  }
  for (const auto& column : Columns(batch)) views_.emplace_back(column);
  starts_.push_back(size_);
  size_ += static_cast<uint32_t>(batch.num_rows());
  batches_.push_back(std::move(batch));
}

size_t SeriesIndex::NextPhase(const std::function<bool()>& stopped) {
  switch (phase_) {
    case Phase::Append:
      if (!size_) break;
      times_.resize_uninitialized(size_);
      for (uint32_t b = 0; b < batches_.size(); ++b) {
        const auto rows = static_cast<uint32_t>(batches_[b].num_rows());
        for (uint32_t row = 0; row < rows;) {
          const auto count = static_cast<uint32_t>(std::min<size_t>(task_rows_, rows - row));
          chunks_.emplace_back(b, row, starts_[b] + row, count, resource_.get());
          row += count;
        }
      }
      phase_ = Phase::Check;
      return chunks_.size();
    case Phase::Check:
      if (in_order_ && NumberStretches(stopped)) break;
      if (stopped()) return 0;
      for (auto& chunk : chunks_) std::pmr::vector<uint32_t>(resource_.get()).swap(chunk.stretches);
      groups_.resize_uninitialized(size_);
      phase_ = Phase::Group;
      return chunks_.size();
    case Phase::Group:
      PlaceGroups(stopped);
      phase_ = Phase::Distribute;
      return chunks_.size();
    case Phase::Distribute:
      groups_.Release();
      std::pmr::vector<Chunk>(resource_.get()).swap(chunks_);
      // Short series share a task. A series has no rows if all of its times are null.
      tasks_.push_back(0);
      for (uint32_t series = 0, first = 0; series < ranges_.size(); ++series) {
        if (ranges_[series].end - first < task_rows_ || series + 1 == ranges_.size()) continue;
        tasks_.push_back(series + 1);
        first = ranges_[series].end;
      }
      phase_ = Phase::Order;
      return tasks_.size();
    case Phase::Order:
    case Phase::Ready: break;
  }
  phase_ = Phase::Ready;
  std::pmr::vector<Chunk>(resource_.get()).swap(chunks_);
  std::pmr::vector<uint32_t>(resource_.get()).swap(tasks_);
  return 0;
}

void SeriesIndex::RunTask(size_t task, const std::function<bool()>& stopped) {
  if (stopped()) return;
  switch (phase_) {
    case Phase::Check: return Check(chunks_[task]);
    case Phase::Group: return Group(chunks_[task]);
    case Phase::Distribute: return Distribute(chunks_[task]);
    default: break;
  }
  std::pmr::vector<std::pair<int64_t, Row>> scratch(resource_.get());
  const auto end = task + 1 < tasks_.size() ? tasks_[task + 1] : static_cast<uint32_t>(ranges_.size());
  for (auto series = tasks_[task]; series < end; ++series) Order(series, scratch);
}

SeriesIndex::Row SeriesIndex::At(uint32_t position) const {
  const auto batch = static_cast<uint32_t>(std::ranges::upper_bound(starts_, position) - starts_.begin()) - 1;
  return {batch, position - starts_[batch]};
}
bool SeriesIndex::SameKeys(Row a, Row b) const {
  return EqualKeys(schema_, columns_.keys, Columns(batches_[a.batch]), a.row, columns_.keys, Columns(batches_[b.batch]), b.row);
}

// Whether the source order can serve as the order of positions. A null, or a time before that of the row
// above it, means that it cannot.
void SeriesIndex::Check(Chunk& chunk) {
  if (!in_order_.load(std::memory_order_relaxed)) return;
  const auto columns = Columns(batches_[chunk.batch]);
  const auto& time = columns[columns_.time];
  const auto has_null = [&](const Column& column) {
    const auto* valid = ValidBits(column);
    if (!valid) return false;
    for (uint32_t i = 0; i < chunk.count; ++i)
      if (!bits::GetBit(valid, column.offset + chunk.row + i)) return true;
    return false;
  };
  if (has_null(time) || std::ranges::any_of(columns_.keys, [&](size_t key) { return has_null(columns[key]); })) {
    in_order_.store(false, std::memory_order_relaxed);
    return;
  }
  const std::span times(times_.data() + chunk.begin, chunk.count);
  const auto type = schema_.fields[columns_.time].type;
  ReadTimes(type, time, chunk.row, times);
  std::pmr::vector<uint8_t> changed(chunk.count, resource_.get());
  MarkSeriesChanges(schema_, columns_.keys, columns, chunk.row, changed);
  bool backward = false;
  if (chunk.begin) {
    // Another task reads the row before. If that one has a null, this task's answer does not matter.
    const auto last = At(chunk.begin - 1);
    const auto before = Columns(batches_[last.batch]);
    const bool valid = std::ranges::all_of(columns_.keys, [&](size_t key) { return Valid(before[key], last.row); });
    changed[0] = !valid || !SameKeys(last, {chunk.batch, chunk.row});
    int64_t earlier;
    ReadTimes(type, before[columns_.time], last.row, {&earlier, 1});
    backward = !changed[0] && times[0] < earlier;
  }
  for (uint32_t i = 1; i < chunk.count; ++i) backward |= !changed[i] && times[i] < times[i - 1];
  if (backward) in_order_.store(false, std::memory_order_relaxed);
  if (!in_order_.load(std::memory_order_relaxed)) return;
  for (uint32_t i = 0; i < chunk.count; ++i)
    if (changed[i]) chunk.stretches.push_back(chunk.begin + i);
}

bool SeriesIndex::NumberStretches(const std::function<bool()>& stopped) {
  dictionary_.emplace(resource_.get());
  const auto lookup = std::allocate_shared<Lookup>(ResourceAllocator<Lookup>(resource_), resource_.get());
  std::array<Row, Lookup::rows> rows;
  std::array<uint32_t, Lookup::rows> numbers;
  size_t count = 0;
  const auto flush = [&] {
    const auto first = static_cast<uint32_t>(dictionary_->size());
    Number(*dictionary_, {rows.data(), count}, numbers.data(), *lookup);
    // Every stretch has a new key only if each one got a new number.
    const bool all_new = dictionary_->size() == first + count;
    count = 0;
    return all_new;
  };
  for (const auto& chunk : chunks_) {
    if (stopped()) return false;
    for (const auto position : chunk.stretches) {
      if (!ranges_.empty()) ranges_.back().end = position;
      ranges_.push_back({position, size_});
      rows[count++] = At(position);
      if (count == lookup_rows_ && !flush()) return ranges_.clear(), false;
    }
  }
  if (count && !flush()) return ranges_.clear(), false;
  // Keys got their numbers in no particular order within a group of lookups.
  std::pmr::vector<Range> ordered(ranges_.size(), resource_.get());
  for (size_t i = 0; i < ordered.size(); ++i) {
    const auto row = dictionary_->rows[i];
    const auto position = starts_[row.batch] + row.row;
    ordered[i] = *std::ranges::lower_bound(ranges_, position, {}, &Range::begin);
  }
  ranges_.swap(ordered);
  return true;
}

void SeriesIndex::Group(Chunk& chunk) {
  const auto columns = Columns(batches_[chunk.batch]);
  const auto& time = columns[columns_.time];
  std::pmr::vector<uint8_t> changed(chunk.count, resource_.get());
  MarkSeriesChanges(schema_, columns_.keys, columns, chunk.row, changed);
  const std::span groups(groups_.data() + chunk.begin, chunk.count);
  // A null in a key is a change, so the rows of a stretch have a null in it together or not at all.
  std::pmr::vector<View> nullable(resource_.get());
  for (const auto key : columns_.keys)
    if (columns[key].validity.size()) nullable.emplace_back(columns[key]);
  const auto has_keys = [&](uint32_t row) {
    return std::ranges::all_of(nullable, [&](const View& view) { return bits::GetBit(view.valid, view.offset + row); });
  };
  std::pmr::vector<Row> firsts(resource_.get());
  for (uint32_t i = 0; i < chunk.count; ++i)
    if (changed[i] && has_keys(chunk.row + i)) firsts.push_back({chunk.batch, chunk.row + i});
  Dictionary dictionary(resource_.get());
  const auto lookup = std::allocate_shared<Lookup>(ResourceAllocator<Lookup>(resource_), resource_.get());
  std::pmr::vector<uint32_t> numbers(firsts.size(), resource_.get());
  Number(dictionary, firsts, numbers.data(), *lookup);
  chunk.keys = std::move(dictionary.rows);
  chunk.places.assign(chunk.keys.size(), 0);
  const View times(time);
  size_t next = 0;
  uint32_t group = none;
  for (uint32_t i = 0; i < chunk.count; ++i) {
    if (changed[i]) group = next < firsts.size() && firsts[next].row == chunk.row + i ? numbers[next++] : none;
    const bool placed = group != none && (!times.valid || bits::GetBit(times.valid, times.offset + chunk.row + i));
    groups[i] = placed ? group : none;
    if (placed) ++chunk.places[group];
  }
}

// Gives each series its positions, and the rows of each chunk their part of them in source order.
void SeriesIndex::PlaceGroups(const std::function<bool()>& stopped) {
  dictionary_.emplace(resource_.get());
  const auto lookup = std::allocate_shared<Lookup>(ResourceAllocator<Lookup>(resource_), resource_.get());
  std::pmr::vector<uint32_t> numbers(resource_.get());  // The series of each key of each chunk.
  std::pmr::vector<uint32_t> next(resource_.get());
  for (const auto& chunk : chunks_) {
    if (stopped()) return;
    const auto first = numbers.size();
    numbers.resize(first + chunk.keys.size());
    Number(*dictionary_, chunk.keys, numbers.data() + first, *lookup);
    next.resize(dictionary_->size());
    for (size_t i = 0; i < chunk.keys.size(); ++i) next[numbers[first + i]] += chunk.places[i];
  }
  uint32_t position = 0;
  ranges_.reserve(next.size());
  for (auto& rows : next) {
    ranges_.push_back({position, position + rows});
    rows = position;
    position = ranges_.back().end;
  }
  rows_.resize_uninitialized(position);
  size_t key = 0;
  for (auto& chunk : chunks_)
    for (auto& place : chunk.places) {
      auto& start = next[numbers[key++]];
      const auto rows = std::exchange(place, start);
      start += rows;
    }
}

void SeriesIndex::Distribute(Chunk& chunk) {
  std::pmr::vector<int64_t> times(chunk.count, resource_.get());
  ReadTimes(schema_.fields[columns_.time].type, Columns(batches_[chunk.batch])[columns_.time], chunk.row, times);
  for (uint32_t i = 0; i < chunk.count; ++i) {
    const auto group = groups_[chunk.begin + i];
    if (group == none) continue;
    const auto position = chunk.places[group]++;
    rows_[position] = {chunk.batch, chunk.row + i};
    times_[position] = times[i];
  }
}

void SeriesIndex::Order(uint32_t series, std::pmr::vector<std::pair<int64_t, Row>>& scratch) {
  const auto [begin, end] = ranges_[series];
  if (std::is_sorted(times_.begin() + begin, times_.begin() + end)) return;
  scratch.clear();
  scratch.reserve(end - begin);
  for (auto i = begin; i < end; ++i) scratch.emplace_back(times_[i], rows_[i]);
  // The source order decides between equal times.
  std::ranges::sort(scratch, {}, [](const auto& e) { return std::tuple(e.first, e.second.batch, e.second.row); });
  for (auto i = begin; i < end; ++i) std::tie(times_[i], rows_[i]) = scratch[i - begin];
}

void SeriesIndex::StartLoad(size_t count, Lookup& lookup) const {
  const auto places = std::max<size_t>(1, columns_.keys.size()) * Lookup::rows;
  if (lookup.words.size() < places) {
    lookup.words.resize(places);
    if (std::ranges::find(text_keys_, 1) != text_keys_.end()) lookup.texts.resize(places);
  }
  std::fill_n(lookup.valid.begin(), count, uint8_t{1});
}

template <class Source>
void SeriesIndex::Load(size_t key, size_t count, Lookup& lookup, Source at) const {
  auto* words = lookup.words.data() + key * Lookup::rows;
  const auto type = schema_.fields[columns_.keys[key]].type;
  for (size_t i = 0; i < count; ++i) {
    const auto [view, row] = at(i);
    if (view->valid) lookup.valid[i] &= bits::GetBit(view->valid, view->offset + row);
  }
  if (text_keys_[key]) {
    auto* texts = lookup.texts.data() + key * Lookup::rows;
    for (size_t i = 0; i < count; ++i) {
      const auto [view, row] = at(i);
      if (!lookup.valid[i]) {
        // The bytes of the text that was here before may be gone.
        texts[i] = {}, words[i] = 0;
        continue;
      }
      const auto begin = StringOffset(view->offsets, view->offset + row, view->offset_width);
      const auto end = StringOffset(view->offsets, view->offset + row + 1, view->offset_width);
      if (end == begin) texts[i] = {};
      else texts[i] = {reinterpret_cast<const char*>(view->values) + begin, static_cast<size_t>(end - begin)};
      words[i] = HashText64(texts[i]);
    }
  } else if (type == Type::Boolean) {
    for (size_t i = 0; i < count; ++i) {
      const auto [view, row] = at(i);
      words[i] = bits::GetBit(reinterpret_cast<const uint8_t*>(view->values), view->offset + row);
    }
  } else {
    VisitWidth(type, [&]<class T>() {
      for (size_t i = 0; i < count; ++i) {
        const auto [view, row] = at(i);
        words[i] = LoadAt<T>(view->values, view->offset + row);
      }
    });
  }
}

void SeriesIndex::Match(const Dictionary& dictionary, size_t count, Lookup& lookup) const {
  std::array<uint64_t, Lookup::rows> hashes{};
  for (size_t key = 0; key < columns_.keys.size(); ++key) {
    const auto* words = lookup.words.data() + key * Lookup::rows;
    for (size_t i = 0; i < count; ++i) hashes[i] = Mix(hashes[i] + UINT64_C(0x9e3779b97f4a7c15) + words[i]);
  }
  for (size_t i = 0; i < count; ++i) lookup.hashes[i] = static_cast<uint32_t>(hashes[i]);
  const auto rows = static_cast<int>(count);
  const auto& table = dictionary.table;
  Matching matching{dictionary, lookup, text_keys_};
  table.prefetch_blocks(rows, lookup.hashes.data());
  table.early_filter(rows, lookup.hashes.data(), lookup.matches.data(), lookup.slots.data());
  table.find(rows, lookup.hashes.data(), lookup.matches.data(), lookup.slots.data(), lookup.ids.data(),
             &lookup.workspace, Compare, &matching);
}

// Nulls have no place in the table, but a row with one may meet a key by chance. The caller leaves it out.
void SeriesIndex::Compare(int count, const uint16_t* selection, const uint32_t* ids, uint32_t* mismatches, uint16_t* out,
                          void* context) {
  const auto& [dictionary, lookup, texts] = *static_cast<const Matching*>(context);
  const auto keys = texts.size();
  uint32_t missed = 0;
  const auto compare = [&](auto equal) {
    for (int i = 0; i < count; ++i) {
      const auto lane = selection ? selection[i] : static_cast<uint16_t>(i);
      out[missed] = lane;
      missed += !equal(lane, size_t{ids[lane]});
    }
  };
  if (keys == 1 && !texts[0]) {
    compare([words = lookup.words.data(), known = dictionary.words.data()](size_t lane, size_t id) {
      return words[lane] == known[id];
    });
  } else {
    compare([&](size_t lane, size_t id) {
      for (size_t key = 0; key < keys; ++key) {
        const auto place = key * Lookup::rows + lane, known = id * keys + key;
        if (lookup.words[place] != dictionary.words[known]) return false;
        if (texts[key] && lookup.texts[place] != dictionary.texts[known]) return false;
      }
      return true;
    });
  }
  *mismatches = missed;
}

void SeriesIndex::Number(Dictionary& dictionary, std::span<const Row> rows, uint32_t* numbers, Lookup& lookup) const {
  const auto width = schema_.fields.size();
  const auto keys = columns_.keys.size();
  struct Adding {
    Matching matching;
    Dictionary& dictionary;
    const Row* rows;
  };
  for (size_t begin = 0; begin < rows.size(); begin += lookup_rows_) {
    const auto count = std::min(lookup_rows_, rows.size() - begin);
    const auto* first = rows.data() + begin;
    StartLoad(count, lookup);
    for (size_t key = 0; key < keys; ++key) {
      const auto* views = views_.data() + columns_.keys[key];
      Load(key, count, lookup, [&](size_t i) {
        return std::pair{views + size_t{first[i].batch} * width, uint64_t{first[i].row}};
      });
    }
    Match(dictionary, count, lookup);
    uint32_t absent = 0;
    for (size_t i = 0; i < count; ++i)
      if (!swiss_util::GetBit(lookup.matches.data(), i)) lookup.absent[absent++] = static_cast<uint16_t>(i);
    Adding adding{{dictionary, lookup, text_keys_}, dictionary, first};
    dictionary.table.map_new_keys(absent, lookup.absent.data(), lookup.hashes.data(), lookup.slots.data(),
        lookup.ids.data(), &lookup.workspace,
        [](int n, const uint16_t* selection, const uint32_t* ids, uint32_t* mismatches, uint16_t* out, void* context) {
          Compare(n, selection, ids, mismatches, out, &static_cast<Adding*>(context)->matching);
        },
        [](int added, const uint16_t* selection, void* context) {
          auto& [matching, dictionary, rows] = *static_cast<Adding*>(context);
          for (int i = 0; i < added; ++i) {
            const auto lane = selection[i];
            dictionary.rows.push_back(rows[lane]);
            for (size_t key = 0; key < matching.texts.size(); ++key)
              dictionary.words.push_back(matching.lookup.words[key * Lookup::rows + lane]);
            if (!matching.lookup.texts.empty())
              for (size_t key = 0; key < matching.texts.size(); ++key)
                dictionary.texts.push_back(matching.lookup.texts[key * Lookup::rows + lane]);
          }
        }, &adding);
    std::copy_n(lookup.ids.begin(), count, numbers + begin);
  }
}

void SeriesIndex::Find(std::span<const size_t> keys, std::span<const Column> columns, std::span<const uint64_t> rows,
                       std::span<uint32_t> series, Lookup& lookup) const {
  if (ranges_.empty()) {
    std::ranges::fill(series, none);
    return;
  }
  for (size_t begin = 0; begin < rows.size(); begin += lookup_rows_) {
    const auto count = std::min(lookup_rows_, rows.size() - begin);
    StartLoad(count, lookup);
    for (size_t key = 0; key < keys.size(); ++key) {
      const View view(columns[keys[key]]);
      Load(key, count, lookup, [&](size_t i) { return std::pair{&view, rows[begin + i]}; });
    }
    Match(*dictionary_, count, lookup);
    for (size_t i = 0; i < count; ++i)
      series[begin + i] = lookup.valid[i] && swiss_util::GetBit(lookup.matches.data(), i) ? lookup.ids[i] : none;
  }
}

void SeriesIndex::Locate(std::span<const uint32_t> positions, std::span<Row> rows) const {
  if (!rows_.empty()) {
    for (size_t i = 0; i < positions.size(); ++i) rows[i] = positions[i] == none ? Row{none, 0} : rows_[positions[i]];
    return;
  }
  // Neighbors mostly lie in one batch.
  uint32_t batch = 0, begin = 0, end = 0;
  for (size_t i = 0; i < positions.size(); ++i) {
    const auto position = positions[i];
    if (position == none) {
      rows[i] = {none, 0};
      continue;
    }
    if (position < begin || position >= end) {
      batch = At(position).batch;
      begin = starts_[batch];
      end = begin + static_cast<uint32_t>(batches_[batch].num_rows());
    }
    rows[i] = {batch, position - begin};
  }
}

template <class Get>
Column SeriesIndex::GatherFixed(const std::shared_ptr<QueryBudget>& budget, size_t column, std::span<const Row> rows,
                                Get get) const {
  const auto width = schema_.fields.size();
  const auto bitmap = (rows.size() + 7) / 8;
  MutableBuffer validity = MutableBuffer::Allocate(budget, bitmap);
  auto* valid = reinterpret_cast<uint8_t*>(validity.data());
  std::memset(valid, 0, bitmap);
  size_t present = 0;
  for (size_t i = 0; i < rows.size(); ++i) {
    const auto [batch, row] = rows[i];
    const View* view = batch == none ? nullptr : &views_[size_t{batch} * width + column];
    const bool there = view && (!view->valid || bits::GetBit(view->valid, view->offset + row));
    get(i, there ? view : nullptr, there ? view->offset + row : 0);
    if (there) bits::SetBitTo(valid, i, true);
    present += there;
  }
  Column result;
  if (present != rows.size()) result.validity = std::move(validity).Freeze();
  return result;
}

Column SeriesIndex::Gather(const std::shared_ptr<QueryBudget>& budget, size_t column, std::span<const Row> rows) const {
  const auto type = schema_.fields[column].type;
  const auto at = [&](Row row) -> const Column& { return Columns(batches_[row.batch])[column]; };
  if (type.is_nested())
    return PackCells(budget, type, rows.size(), [&](size_t i) {
      return rows[i].batch == none ? CellValue{} : CellAt(type, at(rows[i]), rows[i].row);
    });
  if (type.has_byte_offsets())
    return MakeStrings(budget, rows.size(), type.offset_width(), [&](size_t i) -> StringValue {
      return rows[i].batch == none ? StringValue{} : StringAt(at(rows[i]), rows[i].row);
    });
  if (rows.empty()) return {};
  if (type == Type::Boolean) {
    auto values = MutableBuffer::Allocate(budget, (rows.size() + 7) / 8);
    auto* bits = reinterpret_cast<uint8_t*>(values.data());
    std::memset(bits, 0, values.size());
    auto result = GatherFixed(budget, column, rows, [&](size_t i, const View* view, uint64_t row) {
      if (view && bits::GetBit(reinterpret_cast<const uint8_t*>(view->values), row)) bits::SetBitTo(bits, i, true);
    });
    result.values = std::move(values).Freeze();
    return result;
  }
  const auto width = ValueBitWidth(type) / 8;
  auto values = MutableBuffer::Allocate(budget, CheckedSize(rows.size(), width));
  auto* data = values.data();
  const auto copy = [&]<size_t W>() {
    return GatherFixed(budget, column, rows, [data](size_t i, const View* view, uint64_t row) {
      if (view) std::memcpy(data + i * W, view->values + row * W, W);
      else std::memset(data + i * W, 0, W);
    });
  };
  Column result;
  switch (width) {
    case 1: result = copy.template operator()<1>(); break;
    case 2: result = copy.template operator()<2>(); break;
    case 4: result = copy.template operator()<4>(); break;
    case 8: result = copy.template operator()<8>(); break;
    case 16: result = copy.template operator()<16>(); break;
    default: throw EngineError(ErrorCode::Internal, "unsupported width of a gathered column");
  }
  result.values = std::move(values).Freeze();
  return result;
}
}  // namespace quixote::detail
