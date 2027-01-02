// SPDX-License-Identifier: MIT
#include "collected.h"
#include "kernels_visit.h"
#include "nested.h"

#include <algorithm>
#include <cmath>
#include <cstddef>
#include <functional>
#include <memory_resource>
#include <numeric>

namespace quixote::detail {
namespace {
void Append(std::pmr::string& out, std::string_view bytes) {
  MakeRoom(out, bytes.size());
  out.append(bytes);
}

template <class T>
void AppendBytes(std::pmr::string& out, const T& value) {
  Append(out, {reinterpret_cast<const char*>(&value), sizeof(value)});
}

void AppendSized(std::pmr::string& out, std::string_view bytes) {
  if (bytes.size() > UINT32_MAX) throw EngineError(ErrorCode::ResourceLimit, "value too long to collect");
  AppendBytes(out, static_cast<uint32_t>(bytes.size()));
  Append(out, bytes);
}

// Calls put with the number as the C++ value that it is stored as.
template <class Put>
void StoreNumber(const Type& type, Int128 lane, Put put) {
  VisitCollectedType(type, [&](auto kind) {
    using T = decltype(kind);
    if constexpr (std::is_same_v<T, double>) put(std::bit_cast<double>(static_cast<int64_t>(lane)));
    else if constexpr (std::is_same_v<T, float>) put(Float32Value(lane));
    else if constexpr (sizeof(T) == sizeof(lane)) put(lane);
    else put(static_cast<T>(Lane64(lane, type)));
  });
}

// Appends small values to a string a few at a time. Growing the string for each one costs more
// than all else that storing a row does.
class SmallWriter {
 public:
  explicit SmallWriter(std::pmr::string& out) : out_(out) {}
  template <class T>
  void Put(const T& value) {
    static_assert(sizeof(T) <= sizeof(buffer_));
    if (used_ + sizeof(T) > sizeof(buffer_)) Flush();
    std::memcpy(buffer_ + used_, &value, sizeof(T));
    used_ += sizeof(T);
  }
  void PutSized(std::string_view bytes) {
    if (bytes.size() > UINT32_MAX) throw EngineError(ErrorCode::ResourceLimit, "value too long to collect");
    Put(static_cast<uint32_t>(bytes.size()));
    Flush();
    Append(out_, bytes);
  }
  void Flush() {
    Append(out_, {buffer_, used_});
    used_ = 0;
  }

 private:
  std::pmr::string& out_;
  size_t used_ = 0;
  char buffer_[128];
};

// Memory for one short value, without the memory of the query. All threads count that together, and with an allocation for each value
// most of their time goes into the counting. A long value takes it all the same.
class ValueMemory final : public std::pmr::memory_resource {
 public:
  explicit ValueMemory(std::pmr::memory_resource* rest) : rest_(rest) {}

 private:
  void* do_allocate(size_t bytes, size_t alignment) override {
    const auto begin = (used_ + alignment - 1) / alignment * alignment;
    if (alignment > alignof(std::max_align_t) || bytes > sizeof(own_) || begin > sizeof(own_) - bytes) return rest_->allocate(bytes, alignment);
    used_ = begin + bytes;
    return own_ + begin;
  }
  void do_deallocate(void* at, size_t bytes, size_t alignment) override {
    if (std::less_equal<>()(static_cast<void*>(own_), at) && std::less<>()(at, static_cast<void*>(own_ + sizeof(own_)))) return;
    rest_->deallocate(at, bytes, alignment);
  }
  bool do_is_equal(const std::pmr::memory_resource& other) const noexcept override { return this == &other; }
  std::pmr::memory_resource* const rest_;
  size_t used_ = 0;
  alignas(std::max_align_t) char own_[1024];
};

template <class T>
T Take(const char*& at) {
  T value;
  std::memcpy(&value, at, sizeof(value));
  at += sizeof(value);
  return value;
}

// One field of a row. Rows are compared one at a time, so it is kept smaller than a CellValue.
struct StoredValue {
  bool valid = false;
  Int128 number = 0;
  std::string_view text;  // Of a nested value, its encoded cell.
};
StoredValue ValueAt(const Type& type, const Vector& values, uint64_t row) {
  if (!IsValid(values, row)) return {};
  if (type.has_byte_offsets()) return {.valid = true, .text = *ReadString(values, row)};
  return {.valid = true, .number = ReadLane(values, row)};
}
// Reads one field and moves past it.
StoredValue TakeValue(const Type& type, const char*& at) {
  if (!Take<uint8_t>(at)) return {};
  if (type.is_nested() || type.has_byte_offsets()) {
    const auto size = Take<uint32_t>(at);
    at += size;
    return {.valid = true, .text = {at - size, size}};
  }
  return VisitCollectedType(type, [&](auto kind) {
    return StoredValue{.valid = true, .number = CollectedLane(Take<decltype(kind)>(at))};
  });
}
CellValue TakeField(const Type& type, const char*& at) {
  const auto value = TakeValue(type, at);
  if (value.valid && type.is_nested()) return DecodeCell(type, value.text);
  return {.valid = value.valid, .number = value.number, .text = value.text};
}

template <class Value>
int CompareValues(const Type& type, const Value& a, const Value& b) {
  if (type.has_byte_offsets()) return a.text.compare(b.text);
  if (type.is_floating()) return FloatCompare(FloatValue(a.number, type), FloatValue(b.number, type));
  return (a.number > b.number) - (a.number < b.number);
}

// A collected row, by where its value and its keys start.
struct Entry {
  const char* value;
  const char* keys;
};
CellValue ValueOf(const Type& type, const Entry& entry) {
  auto at = entry.value;
  return TakeField(type, at);
}

// Orders two rows by their keys. type(k), left(k) and right(k) are called once for each key, in turn.
template <class KeyType, class Left, class Right>
int CompareKeys(Int128 flags, size_t keys, KeyType type, Left left, Right right) {
  for (size_t k = 0; k < keys; ++k, flags >>= 2) {
    const StoredValue x = left(k), y = right(k);
    if (x.valid != y.valid) return x.valid == ((flags & 2) != 0) ? 1 : -1;
    if (!x.valid) continue;
    if (const int order = CompareValues(type(k), x, y)) return flags & 1 ? -order : order;
  }
  return 0;
}
int CompareEntries(const BoundExpr& expr, const Entry& a, const Entry& b) {
  auto left = a.keys, right = b.keys;
  const auto type = [&](size_t k) -> const Type& { return expr.fields[k + 1]->type; };
  return CompareKeys(expr.decimal, expr.fields.size() - 1, type, [&](size_t k) { return TakeValue(type(k), left); },
                     [&](size_t k) { return TakeValue(type(k), right); });
}

// Where the keys of a row that Op::KeepFirst keeps start. Its fields are the condition, the value and the keys.
const char* StoredKeys(std::span<const Field> fields, const char* at) {
  (void)TakeValue(fields[1].type, at);
  return at;
}

// The totals of y and x over the pairs so far, by Welford's method and Chan's merge.
PairMoments LoadMoments(std::string_view bytes) {
  PairMoments moments;
  if (bytes.size() != sizeof(moments)) throw EngineError(ErrorCode::IO, "invalid grouped pair statistics");
  std::memcpy(&moments, bytes.data(), sizeof(moments));
  return moments;
}
void StoreMoments(const PairMoments& moments, std::pmr::string& state) {
  state.assign(reinterpret_cast<const char*>(&moments), sizeof(moments));
}
double NumberAt(const Type& type, const Vector& values, uint64_t row) {
  const auto lane = ReadLane(values, row);
  return type.is_floating() ? FloatValue(lane, type) : DecimalToFloat64(lane, type.scale());
}
PairMoments PairAt(const BoundExpr& aggregate, const Vector& values, uint64_t row) {
  const auto fields = aggregate.left->type.fields();
  const auto number = [&](size_t f) { return NumberAt(fields[f].type, values.packed_fields[f], row); };
  return PairMoments::Of(number(1), number(2));
}

// The rows of one group after the other. They share this memory, for the reason that ValueMemory gives.
struct Entries {
  explicit Entries(std::pmr::memory_resource* resource) : rows(resource), sorted(resource), repeated(resource) {}
  std::pmr::vector<Entry> rows;
  std::pmr::vector<size_t> sorted;
  std::pmr::vector<uint8_t> repeated;
  // What a large group needed is not kept for the next one.
  void Shrink() {
    if (sorted.capacity() <= 4096) return;
    std::pmr::vector<size_t>(sorted.get_allocator()).swap(sorted);
    std::pmr::vector<uint8_t>(repeated.get_allocator()).swap(repeated);
  }
};
void ReadEntries(const BoundExpr& expr, std::string_view bytes, Entries& group, CancelCheck& check) {
  auto& entries = group.rows;
  const auto& type = expr.fields.front()->type;
  entries.clear();
  for (const char* at = bytes.data(); at != bytes.data() + bytes.size();) {
    check();
    const auto size = Take<uint32_t>(at);
    Entry entry{at, at};
    (void)TakeField(type, entry.keys);
    at += size;
    entries.push_back(entry);
  }
  if (expr.fields.size() > 1) {
    // Rows that tie stay as collected. A stable sort would need memory outside the budget.
    std::sort(entries.begin(), entries.end(), [&](const Entry& a, const Entry& b) {
      check();
      const int order = CompareEntries(expr, a, b);
      return order ? order < 0 : a.value < b.value;
    });
  }
  if (!expr.value) return;
  // Keep the first of equal values where it stands.
  const auto order = [&](size_t a, size_t b) {
    check();
    const auto x = ValueOf(type, entries[a]), y = ValueOf(type, entries[b]);
    if (!x.valid || !y.valid) return int(y.valid) - int(x.valid);
    return CompareValues(type, x, y);
  };
  auto& sorted = group.sorted;
  sorted.resize(entries.size());
  std::iota(sorted.begin(), sorted.end(), size_t{0});
  std::sort(sorted.begin(), sorted.end(), [&](size_t a, size_t b) {
    const int c = order(a, b);
    return c ? c < 0 : a < b;
  });
  auto& repeated = group.repeated;
  repeated.assign(entries.size(), 0);
  for (size_t i = 1; i < sorted.size(); ++i) repeated[sorted[i]] = !order(sorted[i - 1], sorted[i]);
  size_t kept = 0;
  for (size_t i = 0; i < entries.size(); ++i)
    if (!repeated[i]) entries[kept++] = entries[i];
  entries.resize(kept);
  group.Shrink();
}

std::string_view Join(const BoundExpr& expr, std::span<const Entry> entries, BuiltText& built, CancelCheck& check) {
  const auto& type = expr.fields.front()->type;
  size_t size = expr.text.size() * (entries.size() - 1);
  for (const auto& entry : entries) {
    check();
    size += ValueOf(type, entry).text.size();
  }
  if (!size) return "";
  auto* const text = built.Allocate(size);
  auto* at = text;
  const auto put = [&](std::string_view bytes) {
    if (!bytes.empty()) std::memcpy(at, bytes.data(), bytes.size());
    at += bytes.size();
  };
  for (const auto& entry : entries) {
    check();
    if (&entry != entries.data()) put(expr.text);
    put(ValueOf(type, entry).text);
  }
  return {text, size};
}

// The layout that AppendCell gives a list: the start of each element and the end, then the elements.
std::string_view BuildList(const BoundExpr& expr, std::span<const Entry> entries, std::pmr::string& building,
                           BuiltText& built, CancelCheck& check) {
  const auto& type = expr.fields.front()->type;
  building.assign((entries.size() + 1) * sizeof(uint64_t), '\0');
  for (size_t i = 0;; ++i) {
    const uint64_t offset = building.size();
    std::memcpy(building.data() + i * sizeof(offset), &offset, sizeof(offset));
    if (i == entries.size()) break;
    check();
    AppendCell(building, type, ValueOf(type, entries[i]));
  }
  return built.Copy(building);
}
}  // namespace

std::optional<double> Statistic(const BoundExpr& statistic, const PairMoments& m) {
  const auto op = statistic.op;
  const bool if_varied = op == Op::Corr && statistic.value == kIfVaried;
  if (if_varied) {
    // A NaN or an infinity on the other side has left a NaN there.
    const bool varied = (m.yy != 0 && m.xx != 0) || std::isnan(m.yy) || std::isnan(m.xx);
    if (m.count < 2 || !varied) return {};
  }
  const auto n = static_cast<double>(m.count);
  if (op == Op::CovarPop) return m.yx / n;
  if (op == Op::CovarSamp) return m.count > 1 ? std::optional(m.yx / (n - 1)) : std::nullopt;
  if (op == Op::RegrSlope) return m.xx == 0 ? std::numeric_limits<double>::quiet_NaN() : m.yx / m.xx;
  const double spread = std::sqrt(m.yy) * std::sqrt(m.xx);
  if (spread == 0) return std::numeric_limits<double>::quiet_NaN();
  // The last digit of the quotient can be too large.
  return if_varied ? std::clamp(m.yx / spread, -1.0, 1.0) : m.yx / spread;
}

namespace {
// The fields of a struct after its condition, each a validity byte and, unless null, its bytes.
void PutFields(const Type& type, const Vector& values, uint64_t row, SmallWriter& writer, std::pmr::memory_resource* resource) {
  const auto fields = type.fields();
  for (size_t f = 1; f < fields.size(); ++f) {
    const auto& field = fields[f].type;
    const auto& column = values.packed_fields[f];
    const bool valid = IsValid(column, row);
    writer.Put(static_cast<uint8_t>(valid));
    if (!valid) continue;
    if (field.is_nested()) {
      ValueMemory memory(resource);
      std::pmr::string cell(&memory);
      cell.reserve(255);
      AppendCell(cell, field, CellAt(field, column, row));
      writer.PutSized(cell);
    } else if (field.has_byte_offsets()) {
      writer.PutSized(*ReadString(column, row));
    } else {
      StoreNumber(field, ReadLane(column, row), [&](auto value) { writer.Put(value); });
    }
  }
}
}  // namespace

void CollectValue(const Type& type, const Vector& values, uint64_t row, std::pmr::string& out) {
  const auto before = out.size();
  try {
    if (type.has_byte_offsets()) return AppendSized(out, *ReadString(values, row));
    if (!type.is_nested()) return StoreNumber(type, ReadLane(values, row), [&](auto value) { AppendBytes(out, value); });
    SmallWriter writer(out);
    writer.Put(uint32_t{0});
    PutFields(type, values, row, writer, out.get_allocator().resource());
    writer.Flush();
    const auto size = out.size() - before - sizeof(uint32_t);
    if (size > UINT32_MAX) throw EngineError(ErrorCode::ResourceLimit, "value too long to collect");
    const auto stored = static_cast<uint32_t>(size);
    std::memcpy(out.data() + before, &stored, sizeof(stored));
  } catch (...) {
    out.resize(before);  // All of the row or none of it.
    throw;
  }
}

namespace {
// Row numbers have less than 48 bits. Less is better.
constexpr size_t kPlaceBytes = 6;
uint64_t PlaceOf(const BoundExpr& aggregate, const Vector& values, uint64_t row) {
  const auto place = values.place() + row;
  return (aggregate.decimal & ExprAccess::kLatestPlace ? ~place : place) & ((uint64_t{1} << 48) - 1);
}
uint64_t StoredPlace(std::string_view state) {
  uint64_t place = 0;
  std::memcpy(&place, state.data() + state.size() - kPlaceBytes, kPlaceBytes);
  return place;
}
// The bytes of Op::KeepFirst.
void StoreRow(const BoundExpr& aggregate, const Vector& values, uint64_t row, std::pmr::string& out) {
  const auto before = out.size();
  try {
    SmallWriter writer(out);
    PutFields(aggregate.left->type, values, row, writer, out.get_allocator().resource());
    const auto place = PlaceOf(aggregate, values, row);
    std::array<char, kPlaceBytes> bytes;
    std::memcpy(bytes.data(), &place, kPlaceBytes);
    writer.Put(bytes);
    writer.Flush();
  } catch (...) {
    out.resize(before);  // All of the row or none of it.
    throw;
  }
}
}  // namespace

void AppendRowState(const BoundExpr& aggregate, const Vector& values, uint64_t row, std::pmr::string& out) {
  if (aggregate.op == Op::KeepFirst) return StoreRow(aggregate, values, row, out);
  if (aggregate.op != Op::CoMoments) return CollectValue(aggregate.left->type, values, row, out);
  const auto pair = PairAt(aggregate, values, row);
  out.append(reinterpret_cast<const char*>(&pair), sizeof(pair));
}

void AddToStored(const BoundExpr& aggregate, const Vector& values, uint64_t row, std::pmr::string& state) {
  const auto& type = aggregate.left->type;
  if (aggregate.op == Op::Collect) return CollectValue(type, values, row, state);
  if (aggregate.op == Op::CoMoments) {
    const auto pair = PairAt(aggregate, values, row);
    if (state.empty()) return StoreMoments(pair, state);
    auto moments = LoadMoments(state);
    moments.Merge(pair);
    return StoreMoments(moments, state);
  }
  if (!state.empty()) {
    const auto fields = type.fields();
    if (fields.size() == 2) return;
    const auto key_type = [&](size_t k) -> const Type& { return fields[k + 2].type; };
    auto kept = StoredKeys(fields, state.data());
    const int order = CompareKeys(aggregate.decimal, fields.size() - 2, key_type,
        [&](size_t k) { return ValueAt(key_type(k), values.packed_fields[k + 2], row); },
        [&](size_t k) { return TakeValue(key_type(k), kept); });
    if (order > 0 || (!order && PlaceOf(aggregate, values, row) > StoredPlace(state))) return;
  }
  // Build the row aside, so that running out of memory leaves the state as it was.
  std::pmr::string next(state.get_allocator());
  StoreRow(aggregate, values, row, next);
  state.swap(next);
}

void AddPairs(const BoundExpr& aggregate, const Vector& values, uint64_t rows, Selection selection, const RowStates& to) {
  const auto fields = aggregate.left->type.fields();
  auto& stored = to.storage.strings;
  const auto store = [](const PairMoments& moments, std::pmr::string& bytes) { std::memcpy(bytes.data(), &moments, sizeof(moments)); };
  Doubles y, x;
  for (uint64_t at = 0; at < rows; at += kLaneBlock) {
    const LaneRows block{at, std::min(kLaneBlock, rows - at), selection ? selection->data() + at : nullptr};
    LoadDoubles(values.packed_fields[1], fields[1].type, block, y);
    LoadDoubles(values.packed_fields[2], fields[2].type, block, x);
    if (!to.ids) {
      // All rows wait for the row before them, so the state stays in registers.
      auto& state = *to.states;
      PairMoments moments;
      if (state.count) moments = LoadMoments(stored[state.sum]);
      const auto before = state.count;
      uint64_t count = before;
      for (uint64_t i = 0; i < block.count; ++i) {
        if (!Collects(values, block[i])) continue;
        const auto pair = PairMoments::Of(y[i], x[i]);
        if (count++) moments.Merge(pair);
        else moments = pair;
      }
      if (count == before) continue;
      if (before) {
        store(moments, stored[state.sum]);
      } else {
        state.sum = stored.size();
        StoreMoments(moments, stored.emplace_back());
      }
      // Last, as growing the storage can exceed the budget.
      state.count = count;
      continue;
    }
    const bool prefetch = stored.size() >= kLargeGrouping;
    for (uint64_t i = 0; i < block.count; ++i) {
      if (prefetch) PrefetchStored(to.states, to.stride, to.storage, {to.ids, static_cast<size_t>(rows)}, at + i);
      if (!Collects(values, block[i])) continue;
      auto& state = to.states[size_t{to.ids[at + i]} * to.stride];
      const auto pair = PairMoments::Of(y[i], x[i]);
      if (state.count) {
        auto moments = LoadMoments(stored[state.sum]);
        moments.Merge(pair);
        store(moments, stored[state.sum]);
      } else {
        state.sum = stored.size();
        StoreMoments(pair, stored.emplace_back());
      }
      ++state.count;
    }
  }
}

std::optional<size_t> MostCollected(const Type& type) {
  const auto number = [](const Type& t) { return !t.has_byte_offsets() && !t.is_nested(); };
  const auto width = [](const Type& t) { return VisitCollectedType(t, [](auto value) { return sizeof(value); }); };
  if (number(type)) return width(type);
  if (type.id() != TypeId::kStruct || type.fields().empty() || !std::ranges::all_of(type.fields(), number, &Field::type)) return {};
  size_t bytes = sizeof(uint32_t);
  for (const auto& field : type.fields()) bytes += 1 + width(field.type);
  return bytes;
}

void GrowCollected(std::pmr::string& values, size_t more) {
  const size_t needed = values.size() + more;
  // Not reserve(), which doubles with some libraries.
  const auto grow = [&](size_t capacity) {
    std::pmr::string next(values.get_allocator());
    next.reserve(capacity);
    next.append(values);
    values.swap(next);
  };
  for (const size_t capacity : {2 * values.capacity(), values.capacity() / 2 * 3, needed + needed / 8, needed}) {
    if (capacity < needed) continue;
    try {
      return grow(capacity);
    } catch (const EngineError& error) {
      if (error.code() != ErrorCode::ResourceLimit || capacity == needed) throw;
    }
  }
}

void MergeStored(const BoundExpr& aggregate, std::string_view other, std::pmr::string& state) {
  if (aggregate.op == Op::Collect) {
    Append(state, other);
  } else if (state.empty()) {
    state.assign(other);
  } else if (aggregate.op == Op::CoMoments) {
    auto moments = LoadMoments(state);
    moments.Merge(LoadMoments(other));
    StoreMoments(moments, state);
  } else {
    const auto fields = aggregate.left->type.fields();
    const auto key_type = [&](size_t k) -> const Type& { return fields[k + 2].type; };
    if (fields.size() == 2) return;
    auto kept = StoredKeys(fields, state.data()), candidate = StoredKeys(fields, other.data());
    const int order = CompareKeys(aggregate.decimal, fields.size() - 2, key_type,
        [&](size_t k) { return TakeValue(key_type(k), candidate); },
        [&](size_t k) { return TakeValue(key_type(k), kept); });
    if (order < 0 || (!order && StoredPlace(other) < StoredPlace(state))) state.assign(other);
  }
}

bool KeepsNumber(std::span<const Field> fields) {
  const auto number = [](const Type& type) { return !type.is_nested() && !type.has_byte_offsets(); };
  if (fields.size() < 2 || fields.size() > 3 || !number(fields[1].type)) return false;
  if (fields.size() == 2) return true;
  const auto& key = fields[2].type;
  return number(key) && (key.id() != TypeId::Decimal128 || key.precision() <= 18);
}

RankedNumbers::RankedNumbers(const BoundExpr& aggregate, const Vector& rows)
    : rows_(rows), value_(rows.packed_fields[1]), type_(Type::Int64), required_(aggregate.value) {
  const auto& condition = rows.packed_fields[0];
  all_ = condition.kind == Vector::Scalar && !condition.validity && condition.scalar;
  const auto fields = aggregate.left->type.fields();
  if (fields.size() < 3) return;
  key_ = &rows.packed_fields[2];
  type_ = fields[2].type;
  floating_ = type_.is_floating();
  const bool descending = (aggregate.decimal & 1) != 0, nulls_first = (aggregate.decimal & 2) != 0;
  // Signed numbers become unsigned ones in the same order. Floating-point numbers are there already.
  flip_ = (floating_ || type_ == Type::UInt64 ? 0 : uint64_t{1} << 63) ^ (descending ? ~uint64_t{0} : 0);
  // A place takes the bits from 1 to 62. The last row has the lowest number there if it is the one to keep.
  const bool latest = (aggregate.decimal & ExprAccess::kLatestPlace) != 0;
  const uint64_t place = latest ? (uint64_t{1} << 63) - 2 - 2 * rows.place() : 2 * rows.place();
  step_ = latest ? ~uint64_t{1} : 2;  // -2 or 2.
  // Nulls that come last are behind the greatest key, and others before the least one.
  constexpr uint64_t kBehind = uint64_t{1} << 63;
  if (!nulls_first) null_half_ = ~uint64_t{0};
  ranked_low_ = place | (nulls_first ? kBehind : 0);
  null_low_ = place | (nulls_first ? 0 : kBehind);
}

void KeepNumbers(const BoundExpr& aggregate, const Vector& values, size_t rows, Selection selection,
                 std::span<const uint32_t> groups, Accumulator* states, size_t stride, std::pair<DecimalSum*, size_t> kept) {
  const RankedNumbers numbers(aggregate, values);
  using Lanes = RankedNumbers::Lanes;
  const auto add = [&]<Lanes kLanes>(std::integral_constant<Lanes, kLanes>) {
    // A copy whose address nobody has. Otherwise its members are read again after each row that is written.
    const RankedNumbers reader = numbers;
    const bool any_row = kLanes == Lanes::Any && !reader.HasKey();
    for (size_t r = 0; r < rows; ++r) {
      const uint64_t row = selection ? (*selection)[r] : r;
      RankedNumbers::Key key;
      if (!reader.Read<kLanes>(row, key)) continue;
      const size_t group = groups.empty() ? 0 : groups[r];
      auto& state = states[group * stride];
      auto& best = kept.first[group * kept.second];
      if (state.count++ && (any_row || !reader.Before(row, key, best.high))) continue;
      Int128 value;
      state.sum = reader.Value<kLanes>(row, value);
      best = {static_cast<UInt128>(value), reader.Rank(row, key)};
    }
  };
  switch (numbers.BestLanes()) {
    case Lanes::Any: return add(std::integral_constant<Lanes, Lanes::Any>{});
    case Lanes::Words: return add(std::integral_constant<Lanes, Lanes::Words>{});
    case Lanes::ValidWords: return add(std::integral_constant<Lanes, Lanes::ValidWords>{});
  }
}

void EvaluateCollected(const BoundExpr& expr, const Vector& collected, uint64_t count, Selection selection,
                       KernelScratch::Slot& out, const QueryState* query, std::span<NestedRow> lists) {
  if (IsQuantile(expr.op)) return EvaluateQuantile(expr, collected, count, selection, out, query);
  CancelCheck check(query);
  Entries group(out.values.get_allocator().resource());
  const auto& entries = group.rows;
  for (uint64_t j = 0; j < (selection ? selection->size() : count); ++j) {
    const auto row = selection ? (*selection)[j] : j;
    const auto bytes = ReadString(collected, row);
    if (!bytes) continue;
    check();
    if (IsPairStatistic(expr.op)) {
      const auto value = Statistic(expr, LoadMoments(*bytes));
      if (!value) continue;
      out.values[row] = std::bit_cast<int64_t>(*value);
      bits::SetBitTo(out.validity.data(), row, true);
      continue;
    }
    if (expr.op == Op::FirstKept) {
      const char* at = bytes->data();
      const auto value = TakeField(expr.fields.front()->type, at);
      if (!value.valid) continue;
      if (expr.type.is_nested()) lists[row] = value.nested;
      else if (expr.type.has_byte_offsets()) out.strings[row] = value.text;
      else if (expr.type.id() == TypeId::Decimal128) out.decimals[row] = value.number;
      else out.values[row] = static_cast<int64_t>(value.number);
      bits::SetBitTo(out.validity.data(), row, true);
      continue;
    }
    ReadEntries(expr, *bytes, group, check);
    if (expr.op == Op::StringAgg) out.strings[row] = Join(expr, entries, out.built, check);
    else lists[row] = {.encoded = BuildList(expr, entries, out.building, out.built, check)};
    bits::SetBitTo(out.validity.data(), row, true);
  }
}
}  // namespace quixote::detail
