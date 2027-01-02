// SPDX-License-Identifier: MIT
#include "nested_key.h"

#include <algorithm>
#include <bit>
#include <limits>
#include <string>

#include "quixote/error.h"
#include "kernels_visit.h"
#include "nested_copy.h"
#include "runtime.h"

namespace quixote::detail {
namespace {
constexpr char kEnd = 0, kValue = 1, kNull = 2;

// Calls visit(T{}) with the unsigned integer that is as wide as a value of this type in storage.
template <class Visit>
decltype(auto) VisitWidth(const Type& type, const Visit& visit) {
  switch (ValueBitWidth(type)) {
    case 1: case 8: return visit(uint8_t{});
    case 16: return visit(uint16_t{});
    case 32: return visit(uint32_t{});
    case 64: return visit(uint64_t{});
    case 128: return visit(UInt128{});
    default: throw EngineError(ErrorCode::Internal, "unsupported key width");
  }
}

static_assert(std::endian::native == std::endian::little);
template <class T>
T BigEndian(T value) {
  if constexpr (sizeof(T) == 1) return value;
  else if constexpr (sizeof(T) == 2) return __builtin_bswap16(value);
  else if constexpr (sizeof(T) == 4) return __builtin_bswap32(value);
  else if constexpr (sizeof(T) == 8) return __builtin_bswap64(value);
  else return UInt128{__builtin_bswap64(static_cast<uint64_t>(value))} << 64 | __builtin_bswap64(static_cast<uint64_t>(value >> 64));
}
template <class T>
constexpr T kSign = T{1} << (sizeof(T) * 8 - 1);

enum class Order { Unsigned, Signed, Float };
Order OrderOf(const Type& type) {
  if (type.is_floating()) return Order::Float;
  return type.id() == TypeId::Boolean || type.is_unsigned_integer() ? Order::Unsigned : Order::Signed;
}

// The bits of a value as an unsigned integer in the same order.
template <class T>
T Ordered(T bits, Order order) {
  if (order == Order::Unsigned) return bits;
  if (order == Order::Float) {
    if constexpr (sizeof(T) == 4 || sizeof(T) == 8) {
      using Float = std::conditional_t<sizeof(T) == 4, float, double>;
      bits = static_cast<T>(FloatKey(std::bit_cast<Float>(bits)));
      if (bits & kSign<T>) return static_cast<T>(~bits);
    }
  }
  return bits ^ kSign<T>;
}
template <class T>
T Unordered(T bits, Order order) {
  if (order == Order::Unsigned) return bits;
  return order == Order::Float && !(bits & kSign<T>) ? static_cast<T>(~bits) : static_cast<T>(bits ^ kSign<T>);
}

// One batch, or one list, can have gigabytes of keys. This is how much is made or read between two checks.
constexpr size_t kCheckBytes = 1 << 20;
void CheckCancelled(const QueryState* query) {
  if (query && query->IsTerminal()) throw EngineError(ErrorCode::Cancelled, "making keys cancelled");
}

class Writer {
 public:
  Writer(std::pmr::memory_resource* resource, const QueryState* query) : out_(resource), query_(query) {}
  std::string_view bytes() const { return {out_.data(), size_}; }
  void Byte(char byte) {
    *Reserve(1) = byte;
    ++size_;
  }
  void Text(std::string_view text) {
    for (; text.size() > kCheckBytes; text.remove_prefix(kCheckBytes)) Part(text.substr(0, kCheckBytes), false);
    Part(text, true);
  }
  // Room for more bytes, of which End takes those before `to`.
  char* Reserve(size_t bytes) {
    if (room_ - size_ < bytes) MakeRoom(bytes);
    return out_.data() + size_;
  }
  void End(const char* to) { size_ = static_cast<size_t>(to - out_.data()); }

 private:
  void Part(std::string_view text, bool last) {
    bool plain = true;
    for (const char c : text) plain &= static_cast<uint8_t>(c) > kValue;
    auto* to = Reserve(plain ? text.size() + 1 : CheckedSize(text.size(), 2) + 1);
    if (plain) {
      if (!text.empty()) std::memcpy(to, text.data(), text.size());
      to += text.size();
    } else {
      for (const char c : text) {
        if (static_cast<uint8_t>(c) > kValue) *to++ = c;
        else *to++ = 1, *to++ = static_cast<char>(c + 1);
      }
    }
    if (last) *to++ = kEnd;
    End(to);
  }
  void MakeRoom(size_t bytes) {
    CheckCancelled(query_);
    if (bytes > out_.max_size() / 2 - size_) throw EngineError(ErrorCode::ResourceLimit, "nested key too large");
    if (out_.size() - size_ < bytes) out_.resize(std::max({size_ + bytes, out_.size() * 2, size_t{64}}));
    room_ = std::min(out_.size(), size_ + std::max(bytes, kCheckBytes));
  }
  std::pmr::string out_;
  const QueryState* query_;
  size_t size_ = 0;
  size_t room_ = 0;  // Up to here Reserve() neither needs memory nor has to look for a cancel.
};

// Any value that is not null, which can have been computed.
void WriteCell(Writer& out, const Type& type, const CellValue& cell) {
  if (!type.is_nested()) {
    if (type.has_byte_offsets()) return out.Text(cell.text);
    return VisitWidth(type, [&](auto zero) {
      const auto value = BigEndian(Ordered(static_cast<decltype(zero)>(cell.number), OrderOf(type)));
      auto* to = out.Reserve(sizeof(value));
      std::memcpy(to, &value, sizeof(value));
      out.End(to + sizeof(value));
    });
  }
  const bool list = type.has_list_offsets();
  const auto count = list ? ListSize(cell.nested) : type.fields().size();
  for (uint64_t i = 0; i < count; ++i) {
    const auto& field = type.fields()[list ? 0 : i].type;
    const auto child = ChildAt(type, cell.nested, i);
    out.Byte(child.valid ? kValue : kNull);
    if (child.valid) WriteCell(out, field, child);
  }
  if (list) out.Byte(kEnd);
}

// Where the values of a column and of its children are, so that no row has to look for them.
struct Level {
  enum class Kind : uint8_t { Bit, Fixed, Text, List, Struct };
  Level(const Type& type, const Column& column, std::pmr::memory_resource* resource)
      : kind(type.has_list_offsets() ? Kind::List : type.is_nested() ? Kind::Struct : type.has_byte_offsets() ? Kind::Text :
             type.id() == TypeId::Boolean ? Kind::Bit : Kind::Fixed),
        width(static_cast<uint8_t>(kind == Kind::Fixed ? ValueBitWidth(type) / 8 : 1)), order(OrderOf(type)),
        offset_width(column.offset_width), origin(column.offset), values(column.values.data()), offsets(column.offsets.data()),
        valid(column.validity.size() ? reinterpret_cast<const uint8_t*>(column.validity.data()) : nullptr), children(resource) {
    children.reserve(type.fields().size());
    for (size_t i = 0; type.is_nested() && i < type.fields().size(); ++i)
      children.emplace_back(type.fields()[i].type, column.children->columns[i], resource);
  }
  Level(const Type& type, const StoredNestedLevel& level, std::pmr::memory_resource* resource)
      : kind(type.has_list_offsets() ? Kind::List : type.is_nested() ? Kind::Struct : type.has_byte_offsets() ? Kind::Text :
             type.id() == TypeId::Boolean ? Kind::Bit : Kind::Fixed),
        width(static_cast<uint8_t>(kind == Kind::Fixed ? ValueBitWidth(type) / 8 : 1)), order(OrderOf(type)),
        offset_width(level.offset_width), origin(0), values(level.values.data()), offsets(level.offsets.data()),
        valid(level.valid.empty() ? nullptr : level.valid.data()), children(resource) {
    children.reserve(type.fields().size());
    for (size_t i = 0; type.is_nested() && i < type.fields().size(); ++i)
      children.emplace_back(type.fields()[i].type, level.children[i], resource);
  }
  Level(const Type& type, NestedSource source, std::pmr::memory_resource* resource)
      : Level(source.column ? Level(type, *source.column, resource) : Level(type, *source.constant, resource)) {}

  // The value of a row that is not null. Rows count from the start of the buffers.
  void Value(Writer& out, uint64_t row) const {
    if (kind == Kind::List) {
      const auto begin = static_cast<uint64_t>(StringOffset(offsets, row, offset_width));
      const auto end = static_cast<uint64_t>(StringOffset(offsets, row + 1, offset_width));
      const auto& elements = children.front();
      elements.Rows(out, elements.origin + begin, elements.origin + end);
      out.Byte(kEnd);
    } else {
      for (const auto& field : children) field.Rows(out, field.origin + row, field.origin + row + 1);
    }
  }

  // Rows as elements or fields.
  void Rows(Writer& out, uint64_t row, uint64_t end) const {
    if (kind == Kind::Fixed) {
      constexpr uint64_t kPiece = 1 << 16;  // so that a cancel gets through
      for (; end - row > kPiece; row += kPiece) Rows(out, row, row + kPiece);
      switch (width) {
        case 1: return Fixed<uint8_t>(out, row, end);
        case 2: return Fixed<uint16_t>(out, row, end);
        case 4: return Fixed<uint32_t>(out, row, end);
        case 8: return Fixed<uint64_t>(out, row, end);
        default: return Fixed<UInt128>(out, row, end);
      }
    }
    for (; row < end; ++row) {
      const bool present = !valid || bits::GetBit(valid, row);
      out.Byte(present ? kValue : kNull);
      if (!present) continue;
      if (kind == Kind::Text) {
        const auto start = StringOffset(offsets, row, offset_width);
        out.Text({reinterpret_cast<const char*>(values) + start,
                  static_cast<size_t>(StringOffset(offsets, row + 1, offset_width) - start)});
      } else if (kind == Kind::Bit) {
        out.Byte(bits::GetBit(reinterpret_cast<const uint8_t*>(values), row));
      } else {
        Value(out, row);
      }
    }
  }

  template <class T>
  void Fixed(Writer& out, uint64_t row, uint64_t end) const {
    auto* to = out.Reserve(CheckedSize(end - row, 1 + sizeof(T)));
    for (; row < end; ++row) {
      const bool present = !valid || bits::GetBit(valid, row);
      *to++ = present ? kValue : kNull;
      if (!present) continue;
      T value;
      std::memcpy(&value, values + row * sizeof(T), sizeof(T));
      value = BigEndian(Ordered(value, order));
      std::memcpy(to, &value, sizeof(T));
      to += sizeof(T);
    }
    out.End(to);
  }

  Kind kind;
  uint8_t width;
  Order order;
  uint8_t offset_width;
  uint64_t origin;
  const std::byte* values;
  const std::byte* offsets;
  const uint8_t* valid;
  std::pmr::vector<Level> children;
};

int CompareRows(const Level& a, uint64_t row, const Level& b, uint64_t other, uint64_t count, StopCheck& stop);

// The elements of a list, by the first row and how many there are.
std::pair<uint64_t, uint64_t> Elements(const Level& list, uint64_t row) {
  const auto begin = static_cast<uint64_t>(StringOffset(list.offsets, row, list.offset_width));
  return {begin, static_cast<uint64_t>(StringOffset(list.offsets, row + 1, list.offset_width)) - begin};
}

int CompareValues(const Level& a, uint64_t row, const Level& b, uint64_t other, StopCheck& stop) {
  if (a.kind == Level::Kind::Struct) {
    for (size_t i = 0; i < a.children.size(); ++i) {
      const auto &x = a.children[i], &y = b.children[i];
      if (const int order = CompareRows(x, x.origin + row, y, y.origin + other, 1, stop)) return order;
    }
    return 0;
  }
  const auto [begin, size] = Elements(a, row);
  const auto [start, length] = Elements(b, other);
  const auto &x = a.children.front(), &y = b.children.front();
  if (const int order = CompareRows(x, x.origin + begin, y, y.origin + start, std::min(size, length), stop)) return order;
  return (size > length) - (size < length);
}

// Compares `count` rows, which are elements or fields, up to the first difference.
int CompareRows(const Level& a, uint64_t row, const Level& b, uint64_t other, uint64_t count, StopCheck& stop) {
  constexpr uint64_t kPiece = 1 << 16;
  for (; count > kPiece; row += kPiece, other += kPiece, count -= kPiece)
    if (const int order = CompareRows(a, row, b, other, kPiece, stop)) return order;
  stop.Add(count * 16);  // as much work as 16 bytes for each
  // Whether both have a value. If not, `order` says which one goes first.
  const auto both = [&](uint64_t i, int& order) {
    const bool x = !a.valid || bits::GetBit(a.valid, row + i), y = !b.valid || bits::GetBit(b.valid, other + i);
    order = int(y) - int(x);
    return x && y;
  };
  const auto fixed = [&]<class T>(T) {
    for (uint64_t i = 0; i < count; ++i) {
      int order;
      if (!both(i, order)) {
        if (order) return order;
        continue;
      }
      T x, y;
      std::memcpy(&x, a.values + (row + i) * sizeof(T), sizeof(T));
      std::memcpy(&y, b.values + (other + i) * sizeof(T), sizeof(T));
      if (x == y) continue;
      x = Ordered(x, a.order), y = Ordered(y, a.order);
      if (x != y) return x < y ? -1 : 1;
    }
    return 0;
  };
  if (a.kind == Level::Kind::Fixed) {
    switch (a.width) {
      case 1: return fixed(uint8_t{});
      case 2: return fixed(uint16_t{});
      case 4: return fixed(uint32_t{});
      case 8: return fixed(uint64_t{});
      default: return fixed(UInt128{});
    }
  }
  const auto text = [](const Level& level, uint64_t at) {
    const auto start = StringOffset(level.offsets, at, level.offset_width);
    return std::string_view(reinterpret_cast<const char*>(level.values) + start,
                            static_cast<size_t>(StringOffset(level.offsets, at + 1, level.offset_width) - start));
  };
  const auto bit = [](const Level& level, uint64_t at) { return int(bits::GetBit(reinterpret_cast<const uint8_t*>(level.values), at)); };
  const auto compare_text = [&](std::string_view x, std::string_view y) {
    stop.Add(std::min(x.size(), y.size()));
    return x.compare(y);
  };
  for (uint64_t i = 0; i < count; ++i) {
    int order;
    if (both(i, order))
      order = a.kind == Level::Kind::Text ? compare_text(text(a, row + i), text(b, other + i))
            : a.kind == Level::Kind::Bit ? bit(a, row + i) - bit(b, other + i)
                                         : CompareValues(a, row + i, b, other + i, stop);
    if (order) return order;
  }
  return 0;
}

// One level of a column in the making.
struct Built {
  Built(const Type& type, std::pmr::memory_resource* resource)
      : type(type), values(resource), valid(resource), ends(resource), children(resource) {
    children.reserve(type.fields().size());
    for (const auto& field : type.fields()) children.emplace_back(field.type, resource);
  }
  const Type& type;
  uint64_t rows = 0;
  bool nulls = false;
  std::pmr::vector<std::byte> values;
  std::pmr::vector<uint8_t> valid;  // a byte for each row
  std::pmr::vector<uint64_t> ends;
  std::pmr::vector<Built> children;
};

class Reader {
 public:
  Reader(std::string_view bytes, const QueryState* query)
      : at_(bytes.data()), end_(at_ + bytes.size()), check_(at_ + std::min(kCheckBytes, bytes.size())), query_(query) {}
  void Value(Built& to) {
    const auto& type = to.type;
    if (type.has_list_offsets()) {
      while (Peek() != kEnd) {
        Check();
        Row(to.children.front());
      }
      ++at_;
      to.ends.push_back(to.children.front().rows);
    } else if (type.is_nested()) {
      for (auto& field : to.children) Row(field);
    } else if (type.has_byte_offsets()) {
      for (;;) {
        // Most text has no byte that was changed.
        const auto* part = at_ + std::min(kCheckBytes, static_cast<size_t>(end_ - at_));
        const auto* stop = std::find_if(at_, part, [](char c) { return static_cast<uint8_t>(c) <= kValue; });
        const auto* bytes = reinterpret_cast<const std::byte*>(at_);
        to.values.insert(to.values.end(), bytes, bytes + (stop - at_));
        at_ = stop;
        Check();
        if (stop == part && part != end_) continue;
        if (Next() == kEnd) break;
        const char changed = Next();
        if (changed != 1 && changed != 2) Damaged();
        to.values.push_back(static_cast<std::byte>(changed - 1));
      }
      to.ends.push_back(to.values.size());
    } else {
      VisitWidth(type, [&](auto value) {
        if (static_cast<size_t>(end_ - at_) < sizeof(value)) Damaged();
        std::memcpy(&value, at_, sizeof(value));
        at_ += sizeof(value);
        value = Unordered(BigEndian(value), OrderOf(type));
        const auto* bytes = reinterpret_cast<const std::byte*>(&value);
        to.values.insert(to.values.end(), bytes, bytes + sizeof(value));
      });
    }
    ++to.rows;
    to.valid.push_back(1);
  }
  void Finish() const {
    if (at_ != end_) Damaged();
  }
  static void Null(Built& to) {
    const auto& type = to.type;
    if (type.has_list_offsets()) to.ends.push_back(to.children.front().rows);
    else if (type.has_byte_offsets()) to.ends.push_back(to.values.size());
    else if (type.is_nested()) for (auto& field : to.children) Null(field);
    else VisitWidth(type, [&](auto value) { to.values.resize(to.values.size() + sizeof(value)); });
    ++to.rows;
    to.valid.push_back(0);
    to.nulls = true;
  }

 private:
  void Check() {
    if (at_ < check_) return;
    CheckCancelled(query_);
    check_ = at_ + std::min(kCheckBytes, static_cast<size_t>(end_ - at_));
  }
  void Row(Built& to) {
    const char mark = Next();
    if (mark == kNull) Null(to);
    else if (mark == kValue) Value(to);
    else Damaged();
  }
  char Peek() const {
    if (at_ == end_) Damaged();
    return *at_;
  }
  char Next() {
    const char byte = Peek();
    ++at_;
    return byte;
  }
  [[noreturn]] static void Damaged() { throw EngineError(ErrorCode::Internal, "invalid nested key"); }
  const char* at_;
  const char* end_;
  const char* check_;  // where to look for a cancel next
  const QueryState* query_;
};

Buffer Bits(const std::shared_ptr<QueryBudget>& budget, std::span<const uint8_t> bytes, const QueryState* query) {
  auto out = MutableBuffer::Allocate(budget, (bytes.size() + 7) / 8);
  if (out.size()) std::memset(out.data(), 0, out.size());
  for (size_t i = 0; i < bytes.size();) {
    CheckCancelled(query);
    for (const auto end = std::min(bytes.size(), i + kCheckBytes); i < end; ++i)
      bits::SetBitTo(reinterpret_cast<uint8_t*>(out.data()), i, bytes[i] != 0);
  }
  return std::move(out).Freeze();
}

Buffer Copy(const std::shared_ptr<QueryBudget>& budget, std::span<const std::byte> bytes, const QueryState* query) {
  auto out = MutableBuffer::Allocate(budget, bytes.size());
  for (size_t at = 0, n; at < bytes.size(); at += n) {
    CheckCancelled(query);
    n = std::min(bytes.size() - at, 8 * kCheckBytes);
    std::memcpy(out.data() + at, bytes.data() + at, n);
  }
  return std::move(out).Freeze();
}

template <class Offset>
Buffer Offsets(const std::shared_ptr<QueryBudget>& budget, std::span<const uint64_t> ends, const char* overflow,
               const QueryState* query) {
  if (!ends.empty() && ends.back() > static_cast<uint64_t>(std::numeric_limits<Offset>::max()))
    throw EngineError(ErrorCode::ResourceLimit, overflow);
  auto out = MutableBuffer::Allocate(budget, CheckedSize(ends.size() + 1, sizeof(Offset)));
  auto* to = reinterpret_cast<Offset*>(out.data());
  *to++ = 0;
  while (!ends.empty()) {
    CheckCancelled(query);
    const auto part = ends.first(std::min(ends.size(), kCheckBytes));
    for (const auto end : part) *to++ = static_cast<Offset>(end);
    ends = ends.subspan(part.size());
  }
  return std::move(out).Freeze();
}

// Frees the storage of each level once it is copied.
Column Finish(const std::shared_ptr<QueryBudget>& budget, Built& level, const QueryState* query) {
  CheckCancelled(query);
  const auto& type = level.type;
  Column out;
  if (level.nulls) out.validity = Bits(budget, level.valid, query);
  std::pmr::vector<uint8_t>(level.valid.get_allocator()).swap(level.valid);
  if (type.has_list_offsets() || type.has_byte_offsets()) {
    out.offset_width = type.offset_width();
    out.offsets = out.offset_width == 8
        ? Offsets<int64_t>(budget, level.ends, "nested value exceeds 64-bit offsets", query)
        : Offsets<int32_t>(budget, level.ends, type.is_nested() ? "list exceeds 32-bit offsets" : "byte data exceeds 32-bit offsets", query);
  }
  std::pmr::vector<uint64_t>(level.ends.get_allocator()).swap(level.ends);
  if (type.is_nested()) {
    const auto length = type.has_list_offsets() ? level.children.front().rows : level.rows;
    out.children = NestedColumns::Make(budget, type, length, [&](size_t i) {
      return StoredField(type.fields()[i], Finish(budget, level.children[i], query));
    });
  } else if (type.id() == TypeId::Boolean) {
    out.values = Bits(budget, {reinterpret_cast<const uint8_t*>(level.values.data()), level.values.size()}, query);
  } else {
    out.values = Copy(budget, level.values, query);
  }
  std::pmr::vector<std::byte>(level.values.get_allocator()).swap(level.values);
  return out;
}
}  // namespace

Column EncodeKeys(const std::shared_ptr<QueryBudget>& budget, const Type& type, const Vector& values, size_t rows,
                  const std::function<uint64_t(size_t)>& at, const QueryState* query) {
  BudgetResource resource(budget);
  Writer writer(&resource, query);
  std::optional<Level> column;
  if (values.nested_column) column.emplace(type, *values.nested_column, &resource);
  auto offsets = MutableBuffer::Allocate(budget, CheckedSize(rows + 1, sizeof(int64_t)));
  auto* ends = reinterpret_cast<int64_t*>(offsets.data());
  ends[0] = 0;
  std::pmr::vector<uint8_t> valid(&resource);
  if (values.validity) valid.resize(rows);
  bool nulls = false;
  for (size_t i = 0; i < rows; ++i) {
    const auto row = at(i);
    const bool present = IsValid(values, row);
    if (values.validity) valid[i] = present;
    nulls |= !present;
    if (present && column) column->Value(writer, values.offset + row);
    else if (present) WriteCell(writer, type, CellAt(type, values, row));
    ends[i + 1] = static_cast<int64_t>(writer.bytes().size());
  }
  Column out;
  out.offset_width = 8;
  out.offsets = std::move(offsets).Freeze();
  if (nulls) out.validity = Bits(budget, valid, query);
  out.values = Copy(budget, std::as_bytes(std::span(writer.bytes())), query);
  return out;
}

Column DecodeKeys(const std::shared_ptr<QueryBudget>& budget, const Type& type, size_t rows,
                  const std::function<StringValue(size_t)>& get, const QueryState* query) {
  uint64_t bytes = 0, check = 0;
  BudgetResource resource(budget);
  Built level(type, &resource);
  for (size_t i = 0; i < rows; ++i) {
    if (bytes >= check) {
      CheckCancelled(query);
      check = bytes + kCheckBytes;
    }
    const auto key = get(i);
    if (!key) {
      Reader::Null(level);
      continue;
    }
    bytes += key->size();
    Reader reader(*key, query);
    reader.Value(level);
    reader.Finish();
  }
  return Finish(budget, level, query);
}

struct NestedOrder::Levels {
  Levels(const Type& type, NestedSource a, NestedSource b, std::pmr::memory_resource* resource, const QueryState* query)
      : a(type, a, resource), b(type, b, resource), stop(query, "comparison of nested values cancelled") {}
  Level a, b;
  StopCheck stop;
};
NestedOrder::NestedOrder(const Type& type, const Column& a, const Column& b, std::pmr::memory_resource* resource, const QueryState* query)
    : NestedOrder(type, NestedSource{&a, nullptr}, NestedSource{&b, nullptr}, resource, query) {}
NestedOrder::NestedOrder(const Type& type, NestedSource a, NestedSource b, std::pmr::memory_resource* resource, const QueryState* query)
    : levels_(std::make_unique<Levels>(type, a, b, resource, query)) {}
NestedOrder::NestedOrder(NestedOrder&&) noexcept = default;
NestedOrder::~NestedOrder() = default;
int NestedOrder::Compare(uint64_t a, uint64_t b) const { return CompareValues(levels_->a, a, levels_->b, b, levels_->stop); }
bool NestedOrder::Equal(uint64_t a, uint64_t b) const {
  if (levels_->a.kind == Level::Kind::List && Elements(levels_->a, a).second != Elements(levels_->b, b).second) return false;
  return !Compare(a, b);
}
}  // namespace quixote::detail
