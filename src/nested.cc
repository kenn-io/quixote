// SPDX-License-Identifier: MIT
#include "nested.h"
#include "string_ops_view.h"
#include "collected.h"
#include "kernels_visit.h"
#include "string_ops.h"
#include "nested_copy.h"
#include "kernels_ext.h"
#include "nested_key.h"
#include "simd_filter.h"
#include <algorithm>
#include <cmath>
#include <ranges>
#include <unordered_map>

namespace quixote::detail {
CellValue CellAt(const Type& type, const Vector& v, uint64_t row) {
  if (!IsValid(v, row)) return {};
  if (type.is_nested()) {
    if (v.nested_rows) return {.valid = true, .nested = v.nested_rows[row]};
    if (v.packed_fields) return {.valid = true, .nested = {nullptr, row, v.packed_fields}};
    return {.valid = true, .nested = {v.nested_column, v.offset - v.nested_column->offset + row}};
  }
  if (type.has_byte_offsets()) return {.valid = true, .text = *ReadString(v, row)};
  return {.valid = true, .number = ReadLane(v, row)};
}
CellValue CellAt(const Type& type, const Column& col, uint64_t row) {
  return CellAt(type, ColumnVector(type, col), row);
}
namespace {
// A grouped any_value outlives its input batch. Store only the winning value
// in the aggregate arena. End offsets give constant-time access to its children.
uint64_t Word(std::string_view bytes, size_t i) {
  if (i >= bytes.size() / sizeof(uint64_t)) throw EngineError(ErrorCode::IO, "short nested aggregate value");
  uint64_t n;
  std::memcpy(&n, bytes.data() + i * sizeof(n), sizeof(n));
  return n;
}

// Bound AppendCell's representation over a contiguous range. Buffer offsets
// include any masked children, so the estimate can be made without reading
// values or walking individual list elements.
void BoundEncodedColumn(WorkingBound& bytes, const Type& type, const Column& col,
                        uint64_t begin, uint64_t rows) {
  if (!rows) return;
  const auto start = col.offset + begin;
  bytes.Add(rows);  // Validity tag for each non-null cell.
  if (type.has_byte_offsets() && Dictionary(col)) {
    const StringColumnView view(col);
    for (uint64_t r = 0; r < rows; ++r) {
      if (const auto s = view.Get(begin + r)) bytes.Add(s->size());
    }
    return;
  }
  if (type.has_list_offsets() || type.has_byte_offsets()) {
    const auto first = StringOffset(col, start), last = StringOffset(col, start + rows);
    if (type.has_list_offsets()) {
      bytes.Add(rows, sizeof(uint64_t));  // First offset of each list.
      bytes.Add(last - first, sizeof(uint64_t));
      BoundEncodedColumn(bytes, type.fields().front().type, col.children->columns[0], first, last - first);
    } else bytes.Add(last - first);
  } else if (type.is_nested()) {
    bytes.Add(rows, sizeof(uint64_t));
    for (size_t c = 0; c < type.fields().size(); ++c) {
      bytes.Add(rows, sizeof(uint64_t));  // End offset of this field.
      BoundEncodedColumn(bytes, type.fields()[c].type, col.children->columns[c], start, rows);
    }
  } else bytes.Add(rows, sizeof(Int128));
}
}  // namespace

bool BoundEncodedWinner(WorkingBound& bytes, const BoundExpr& expr, std::span<const Column> columns,
                        uint64_t begin, uint64_t rows) {
  CheckStack();
  if (expr.op == Op::Column) {
    BoundEncodedColumn(bytes, expr.type, columns[expr.column], begin, rows);
  } else if (expr.op == Op::StructPack || expr.op == Op::ListPack) {
    bytes.Add(rows, 1 + sizeof(uint64_t));
    for (const auto& field : expr.fields) {
      bytes.Add(rows, sizeof(uint64_t));
      if (!BoundEncodedWinner(bytes, *field, columns, begin, rows)) return false;
    }
  } else if (!expr.type.is_nested() && !expr.type.has_byte_offsets()) {
    bytes.Add(rows, 1 + sizeof(Int128));
  } else if (expr.op == Op::Literal || expr.op == Op::TypedNull) {
    bytes.Add(rows);
    if (expr.op == Op::Literal) bytes.Add(rows, expr.text.size());
  } else if (expr.op == Op::StructField || expr.op == Op::ListElement || expr.op == Op::Slice || expr.op == Op::MapKeys ||
             expr.op == Op::MapValues || expr.op == Op::MapGet || expr.op == Op::NullIf) {
    return BoundEncodedWinner(bytes, *expr.left, columns, begin, rows);
  } else if (expr.op == Op::IfElse || expr.op == Op::Coalesce) {
    const bool conditional = expr.op == Op::IfElse;
    return BoundEncodedWinner(bytes, *(conditional ? expr.right : expr.left), columns, begin, rows) &&
           BoundEncodedWinner(bytes, *(conditional ? expr.otherwise : expr.right), columns, begin, rows);
  } else if (expr.op == Op::SimpleCase) {
    if (!BoundEncodedWinner(bytes, *expr.otherwise, columns, begin, rows)) return false;
    for (size_t k = 1; k < expr.fields.size(); k += 2) {
      if (!BoundEncodedWinner(bytes, *expr.fields[k], columns, begin, rows)) return false;
    }
    return true;
  } else {
    // Some computed strings can expand beyond their inputs.
    return false;
  }
  return true;
}

void AppendCell(std::pmr::string& out, const Type& type, const CellValue& value) {
  if (!value.valid) return;  // An empty extent denotes null, including in a struct slot.
  out.push_back(1);
  if (!type.is_nested()) {
    if (type.has_byte_offsets()) out.append(value.text);
    else out.append(reinterpret_cast<const char*>(&value.number), sizeof(value.number));
    return;
  }
  const auto base = out.size();
  const uint64_t n = type.has_list_offsets() ? ListSize(value.nested) : type.fields().size();
  const auto header = CheckedSize(n + 1, sizeof(uint64_t));
  if (header > out.max_size() - base) throw EngineError(ErrorCode::ResourceLimit, "nested value too large");
  out.resize(base + header);
  // The first start offset also identifies the number of elements.
  for (uint64_t i = 0; i <= n; ++i) {
    uint64_t offset = out.size() - base;
    std::memcpy(out.data() + base + i * sizeof(offset), &offset, sizeof(offset));
    if (i < n) AppendCell(out, type.fields()[type.has_list_offsets() ? 0 : i].type, ChildAt(type, value.nested, i));
  }
}
CellValue DecodeCell(const Type& type, std::string_view bytes) {
  if (bytes.empty()) return {};
  bytes.remove_prefix(1);
  if (type.has_byte_offsets()) return {.valid = true, .text = bytes};
  if (type.is_nested()) {
    const auto header = Word(bytes, 0);
    if (header < 8 || header % 8 || header > bytes.size() ||
        (!type.has_list_offsets() && header / 8 - 1 != type.fields().size()))
      throw EngineError(ErrorCode::IO, "invalid nested aggregate header");
    return {.valid = true, .nested = {.encoded = bytes}};
  }
  if (bytes.size() != sizeof(Int128)) throw EngineError(ErrorCode::IO, "invalid nested scalar size");
  CellValue v{.valid = true};
  std::memcpy(&v.number, bytes.data(), sizeof(v.number));
  return v;
}
uint64_t ListSize(NestedRow v) {
  if (v.packed_fields || v.across || v.slice) return v.size;
  if (!v.encoded.empty()) return Word(v.encoded, 0) / 8 - 1;
  const auto i = v.column->offset + v.row;
  return StringOffset(*v.column, i+1) - StringOffset(*v.column, i);
}
CellValue ChildAt(const Type& type, NestedRow v, uint64_t i) {
  if (const auto* projection = v.map_projection) {
    v.map_projection = nullptr;
    const auto& map = projection->left->type;
    const auto pair = ChildAt(map, v, i);
    return ChildAt(map.fields().front().type, pair.nested, projection->op == Op::MapValues);
  }
  if (!v.encoded.empty()) {
    if (v.slice) i += v.row;
    auto first = Word(v.encoded, i), last = Word(v.encoded, i+1);
    if (last < first || last > v.encoded.size()) throw EngineError(ErrorCode::IO, "invalid nested aggregate offset");
    return DecodeCell(type.fields()[type.has_list_offsets() ? 0 : i].type, v.encoded.substr(first, last-first));
  }
  if (v.packed_fields)
    return v.across ? CellAt(type.fields().front().type, v.packed_fields[i], v.row)
         : type.has_list_offsets() ? CellAt(type.fields().front().type, v.packed_fields[0], v.row + i)
                                   : CellAt(type.fields()[i].type, v.packed_fields[i], v.row);
  const auto row = v.column->offset + v.row;
  if (type.has_list_offsets())
    return CellAt(type.fields().front().type, v.column->children->columns[0], (v.slice ? v.row : StringOffset(*v.column, row)) + i);
  return CellAt(type.fields()[i].type, v.column->children->columns[i], row);
}
bool CellsEqual(const Type& type, const CellValue& a, const CellValue& b, StopCheck* stop) {
  if (stop) stop->Add(64);  // about as much work
  if (!a.valid || !b.valid) return a.valid == b.valid;
  if (type.is_nested()) {
    const auto n = type.has_list_offsets() ? ListSize(a.nested) : type.fields().size();
    if (type.has_list_offsets() && n != ListSize(b.nested)) return false;
    for (uint64_t i = 0; i < n; ++i) {
      if (!CellsEqual(type.fields()[type.has_list_offsets() ? 0 : i].type,
                      ChildAt(type, a.nested, i), ChildAt(type, b.nested, i), stop)) return false;
    }
    return true;
  }
  if (type.has_byte_offsets()) {
    if (stop && a.text.size() == b.text.size()) stop->Add(a.text.size());
    return a.text == b.text;
  }
  if (type.is_floating()) return !FloatCompare(FloatValue(a.number, type), FloatValue(b.number, type));
  return a.number == b.number;
}

int CompareCells(const Type& type, const CellValue& a, const CellValue& b, StopCheck* stop) {
  if (stop) stop->Add(64);  // about as much work
  if (!a.valid || !b.valid) return int(b.valid) - int(a.valid);
  if (type.is_nested()) {
    const bool list = type.has_list_offsets();
    const auto n = list ? ListSize(a.nested) : type.fields().size(), m = list ? ListSize(b.nested) : n;
    for (uint64_t i = 0; i < std::min(n, m); ++i)
      if (const int order = CompareCells(type.fields()[list ? 0 : i].type, ChildAt(type, a.nested, i), ChildAt(type, b.nested, i), stop)) return order;
    return (n > m) - (n < m);
  }
  if (type.has_byte_offsets()) {
    if (stop) stop->Add(std::min(a.text.size(), b.text.size()));
    return a.text.compare(b.text);
  }
  if (type.is_floating()) return FloatCompare(FloatValue(a.number, type), FloatValue(b.number, type));
  return (a.number > b.number) - (a.number < b.number);
}

// Makes a number, or a point in time, one of another type. False if none of that type is equal to it.
static bool ConvertExactly(Int128& value, const Type& from, const Type& to) {
  if (from.integer_bits() && to.integer_bits()) return FitsInteger(value, to);
  if (from.is_floating() && to.integer_bits() && to != Type::UInt64) {
    const auto number = FloatValue(value, from);
    if (!(number >= -0x1p63 && number < 0x1p63)) return false;  // Nor a NaN.
    const auto whole = static_cast<int64_t>(number);
    value = whole;
    return static_cast<double>(whole) == number && FitsInteger(whole, to);
  }
  // What comes from Arrow, on either side, can be a decimal with more digits than its type, or a DATE64 with a time of day.
  const auto widest = [](const Type& type) {
    if (type == Type::Date64()) return Type::Timestamp(TimeUnit::Milli);
    return type.id() == TypeId::Decimal128 ? Type::Decimal128(38, type.scale()) : type;
  };
  const auto source = widest(from), target = widest(to);
  Int128 converted = 0, back = 0;
  if (!ConvertNumeric(value, source, target, converted, true) || !ConvertNumeric(converted, target, source, back, true)) return false;
  const bool same = from.is_floating() ? !FloatCompare(FloatValue(back, from), FloatValue(value, from)) : back == value;
  value = converted;
  return same;
}

double EqualsSeveralFrom(const Type& type) {
  return type.id() == TypeId::Decimal128 ? 1e15 / static_cast<double>(DecimalPower(type.scale())) : 1e15;
}

bool IsInRange(double number, const Type& type) {
  if (type.id() == TypeId::Decimal128) return std::abs(number) <= 0x1p128 / static_cast<double>(DecimalPower(type.scale()));
  const auto least = IntegerMinimum(type), most = least + (Int128{1} << type.integer_bits()) - 1;
  return number >= static_cast<double>(least) && number <= static_cast<double>(most);
}

static bool EqualsAsDouble(Int128 value, const Type& type, double number) {
  if (type == Type::UInt64) return static_cast<double>(static_cast<uint64_t>(value)) == number;  // Its lanes are signed.
  if (type.integer_bits()) return static_cast<double>(static_cast<int64_t>(value)) == number;
  Int128 converted = 0;
  ConvertNumeric(value, type, Type::Float64, converted);
  return !FloatCompare(FloatValue(converted, Type::Float64), number);
}

// What the values of a list, or the keys of a map, are compared with.
class Needle {
 public:
  Needle(const CellValue& cell, const Type& from, const Type& to, bool converts) : cell_(cell), type_(to) {
    if (!converts) return;
    if (from == Type::Float64 && !to.is_floating())
      if (const double number = FloatValue(cell.number, from); !(std::abs(number) < EqualsSeveralFrom(to))) {
        number_ = number;
        possible_ = IsInRange(number, to);
        return;
      }
    possible_ = ConvertExactly(cell_.number, from, to);
  }
  bool possible() const { return possible_; }
  bool Is(const CellValue& value, StopCheck* stop) const {
    if (!number_) return CellsEqual(type_, value, cell_, stop);
    if (stop) stop->Add(64);
    return value.valid && EqualsAsDouble(value.number, type_, *number_);
  }

 private:
  CellValue cell_;
  const Type& type_;
  bool possible_ = true;
  std::optional<double> number_;
};

// Cells that are rows of columns, as after a filter, a join or a sort, can be copied together. Returns
// nothing if any of them was computed.
static std::optional<Column> CopyCells(const std::shared_ptr<QueryBudget>& budget, const Type& type, size_t count,
                                       const std::function<CellValue(size_t)>& get, const QueryState* query) {
  BudgetResource resource(budget);
  std::pmr::vector<ColumnRun> runs(&resource);
  for (size_t i = 0; i < count; ++i) {
    const auto cell = get(i);
    const auto& v = cell.nested;
    if (cell.valid && (!v.column || v.packed_fields || v.map_projection || v.slice || !v.encoded.empty())) return {};
    AddRow(runs, cell.valid ? v.column : nullptr, v.row);
  }
  return CopyRuns(budget, type, runs, count, query);
}

Column PackCells(const std::shared_ptr<QueryBudget>& budget, const Type& type, size_t count,
                 const std::function<CellValue(size_t)>& get, const QueryState* query) {
  if (type.is_nested())
    if (auto copied = CopyCells(budget, type, count, get, query)) return std::move(*copied);
  Column result;
  result.offset_width = type.offset_width();
  if (type.has_byte_offsets()) return MakeStrings(budget, count, type.offset_width(), [&](size_t i) -> StringValue {
    const auto v = get(i);
    return v.valid ? StringValue(v.text) : std::nullopt;
  });
  const size_t bitmap = count / 8 + (count % 8 != 0);
  MutableBuffer valid;
  auto set_null = [&](size_t i) {
    if (!valid.size()) {
      valid = MutableBuffer::Allocate(budget, bitmap);
      std::memset(valid.data(), 0xff, bitmap);
    }
    bits::SetBitTo(reinterpret_cast<uint8_t*>(valid.data()), i, false);
  };
  if (type.has_list_offsets()) {
    auto offsets = MutableBuffer::Allocate(budget, CheckedSize(count+1, type.offset_width()));
    auto pack = [&]<class Offset>() {
      auto* ends = reinterpret_cast<Offset*>(offsets.data());
      ends[0] = 0;
      for (size_t i = 0; i < count; ++i) {
        const auto v = get(i);
        if (!v.valid) set_null(i);
        const auto n = v.valid ? ListSize(v.nested) : 0;
        if (n > uint64_t(std::numeric_limits<Offset>::max() - ends[i]))
          throw EngineError(ErrorCode::ResourceLimit, sizeof(Offset) == 4 ?
                            "list exceeds 32-bit offsets" : "list exceeds 64-bit offsets");
        ends[i+1] = ends[i] + n;
      }
      result.children = NestedColumns::Make(budget, type, ends[count], [&](size_t) {
        size_t parent = 0;
        return PackCells(budget, type.fields().front().type, ends[count], [&](size_t j) {
          if (j < uint64_t(ends[parent]) || j >= uint64_t(ends[parent+1]))
            parent = std::upper_bound(ends, ends+count+1, static_cast<Offset>(j)) - ends - 1;
          return ChildAt(type, get(parent).nested, j - ends[parent]);
        });
      });
    };
    if (result.offset_width == 4) pack.template operator()<int32_t>();
    else pack.template operator()<int64_t>();
    result.offsets = std::move(offsets).Freeze();
  } else if (type.is_nested()) {
    for (size_t i = 0; i < count; ++i) if (!get(i).valid) set_null(i);
    result.children = NestedColumns::Make(budget, type, count, [&](size_t c) {
      return StoredField(type.fields()[c], PackCells(budget, type.fields()[c].type, count, [&](size_t i) {
        const auto v = get(i);
        return v.valid ? ChildAt(type, v.nested, c) : CellValue{};
      }));
    });
  } else {
    const auto width = ValueBitWidth(type) / 8;
    auto values = MutableBuffer::Allocate(budget, width ? CheckedSize(count, width) : bitmap);
    if (!width && count) std::memset(values.data(), 0, bitmap);
    for (size_t i = 0; i < count; ++i) {
      const auto v = get(i);
      if (!v.valid) set_null(i);
      auto store = [&](auto word) { std::memcpy(values.data() + i * sizeof(word), &word, sizeof(word)); };
      switch (width) {
        case 0: bits::SetBitTo(reinterpret_cast<uint8_t*>(values.data()), i, bool(v.number)); break;
        case 1: store(uint8_t(v.number)); break;
        case 2: store(uint16_t(v.number)); break;
        case 4: store(uint32_t(v.number)); break;
        case 8: store(uint64_t(v.number)); break;
        case 16: store(v.number); break;
      }
    }
    result.values = std::move(values).Freeze();
  }
  result.validity = std::move(valid).Freeze();
  return result;
}

Column NullColumn(const std::shared_ptr<QueryBudget>& budget, Type type, size_t count) {
  const auto bitmap = (count + 7) / 8;
  auto zeros = [&](size_t bytes) {
    auto buffer = MutableBuffer::Allocate(budget, bytes);
    if (bytes) std::memset(buffer.data(), 0, bytes);
    return std::move(buffer).Freeze();
  };
  if (type.is_nested()) return PackCells(budget, type, count, [](size_t) { return CellValue{}; });
  if (type.has_byte_offsets()) return {{}, zeros(bitmap), 0, 0, zeros(CheckedSize(count + 1, type.offset_width())), type.offset_width()};
  const auto width = ValueBitWidth(type) / 8;
  return {zeros(width ? width * count : bitmap), zeros(bitmap)};
}

uint64_t ColumnRangeBytes(const Type& type, const Column& col, uint64_t start, uint64_t count) {
  if (!count) return 0;
  if (Dictionary(col)) {
    const StringColumnView view(col);
    uint64_t bytes = count + CheckedSize(count, type.offset_width());
    constexpr uint64_t kSample = 16;
    if (count <= kSample) {
      for (uint64_t i = 0; i < count; ++i)
        if (const auto s = view.Get(start + i)) bytes += s->size();
      return bytes;
    }
    uint64_t sample_bytes = 0;
    for (uint64_t i = 0; i < kSample; ++i) {
      const uint64_t row = start + (i * count) / kSample;
      if (const auto s = view.Get(row)) sample_bytes += s->size();
    }
    return bytes + (sample_bytes * count + kSample - 1) / kSample;
  }
  start += col.offset;
  uint64_t size = count;
  if (type.has_list_offsets() || type.has_byte_offsets()) {
    auto first = StringOffset(col, start), last = StringOffset(col, start + count);
    size += CheckedSize(count, type.offset_width());
    return size + (type.has_list_offsets() ? ColumnRangeBytes(type.fields().front().type, col.children->columns[0],
                                                    first, last-first) : uint64_t(last-first));
  }
  if (!type.is_nested()) return size + CheckedSize(count, (ValueBitWidth(type)+7)/8);
  for (size_t c = 0; c < type.fields().size(); ++c)
    size += ColumnRangeBytes(type.fields()[c].type, col.children->columns[c], start, count);
  return size;
}

namespace {
NestedScratch& NestedOf(KernelScratch& scratch, size_t slot) {
  auto* resource = scratch.slots.get_allocator().resource();
  auto& state = scratch.slots[slot].nested;
  if (!state) state = std::allocate_shared<NestedScratch>(std::pmr::polymorphic_allocator<NestedScratch>(resource), resource);
  return *state;
}

// Rows of `type` in a slot, filled one by one. The others are null.
class CellVector {
 public:
  CellVector(KernelScratch& scratch, size_t slot, const Type& type, uint64_t count)
      : out_(scratch.slots[slot]), rows_(NestedOf(scratch, slot).rows) {
    out_.validity.assign((count + 7) / 8, 0);
    vector_.validity = out_.validity.data();
    if (type.is_nested()) {
      rows_.resize(count);
      vector_.nested_rows = rows_.data();
    } else if (type.has_byte_offsets()) {
      out_.strings.resize(count);
      vector_.strings = out_.strings.data();
    } else if (type.id() == TypeId::Decimal128) {
      out_.decimals.resize(count);
      vector_.kind = Vector::Decimal128;
      vector_.values = reinterpret_cast<const std::byte*>(out_.decimals.data());
    } else {
      out_.values.resize(count);
      vector_.kind = type == Type::UInt64 ? Vector::UInt64 : Vector::Integers;
      vector_.values = reinterpret_cast<const std::byte*>(out_.values.data());
    }
  }
  void Set(uint64_t row, const CellValue& value) {
    if (!value.valid) return;
    bits::SetBitTo(out_.validity.data(), row, true);
    if (vector_.nested_rows) rows_[row] = value.nested;
    else if (vector_.strings) out_.strings[row] = value.text;
    else if (vector_.kind == Vector::Decimal128) out_.decimals[row] = value.number;
    else out_.values[row] = int64_t(value.number);
  }
  const Vector& vector() const { return vector_; }

 private:
  KernelScratch::Slot& out_;
  std::pmr::vector<NestedRow>& rows_;
  Vector vector_;
};

// Whether a cast of a part reads this one. It has no operand but that.
bool ReadsPart(const BoundExpr& cast, size_t part) {
  return cast.op == Op::CastPart ? cast.column == part : cast.left && ReadsPart(*cast.left, part);
}

// A field of `count` structs, row for row.
Vector FieldVector(KernelScratch& scratch, const Type& type, const Vector& structs, size_t field,
                   uint64_t count, Selection selection) {
  const auto& part = type.fields()[field].type;
  if (structs.packed_fields) return structs.packed_fields[field];
  if (structs.nested_column) return ColumnVector(part, structs.nested_column->children->columns[field], structs.offset);
  const auto slot = scratch.next++;
  if (slot == scratch.slots.size()) scratch.slots.emplace_back(scratch.slots.get_allocator().resource());
  CellVector cells(scratch, slot, part, count);
  for (uint64_t j = 0; j < (selection ? selection->size() : count); ++j) {
    const auto row = selection ? (*selection)[j] : j;
    // A row with an error, such as one of a CASE, holds no struct.
    if (IsValid(structs, row) && !(structs.errors && bits::GetBit(structs.errors, row)))
      cells.Set(row, ChildAt(type, CellAt(type, structs, row).nested, field));
  }
  return cells.vector();
}

// Runs the casts of all parts, which read `parts`. A cast inside of one of them has its own.
void EvaluateParts(KernelScratch& scratch, const BoundExpr& expr, const Vector* parts, uint64_t count,
                   Selection selection, std::pmr::vector<Vector>& out) {
  struct Restore {
    KernelScratch& scratch;
    const Vector* outer;
    ~Restore() { scratch.parts = outer; }
  } restore{scratch, std::exchange(scratch.parts, parts)};
  out.clear();
  out.reserve(expr.part_casts.size() + 1);
  for (const auto& cast : expr.part_casts) out.push_back(Evaluate(scratch, *cast, {}, 0, count, selection));
}

// Converts the parts of all rows at once, with the cast that a column of their type would take.
Vector CastNested(KernelScratch& scratch, size_t slot, const BoundExpr& expr, const Vector& value,
                  uint64_t count, Selection selection) {
  const auto& from = expr.left->type;
  const bool lists = from.has_list_offsets(), try_cast = (expr.value & kCastTries) != 0;
  auto& nested = NestedOf(scratch, slot);
  const auto each_row = [&](auto&& visit) {
    for (uint64_t j = 0; j < (selection ? selection->size() : count); ++j) {
      const uint64_t row = selection ? (*selection)[j] : j;
      if (IsValid(value, row) && !(value.errors && bits::GetBit(value.errors, row))) visit(row);
    }
  };
  auto* resource = scratch.slots.get_allocator().resource();
  std::pmr::vector<Vector> parts(resource);
  // The parts that somebody can see, if they are nested and others are not seen. Those can be very long.
  std::pmr::vector<uint32_t> present(resource);
  Selection part_rows;
  nested.rows.assign(count, {});
  uint64_t elements = 0;
  if (lists) {
    const auto& item = from.fields().front().type;
    Vector items;
    // The elements of a column are read where they are. But if a filter left few of them, or most lie under a
    // NULL, these are collected first, so that the others cost neither time nor memory. A column without rows may
    // have no offsets.
    const auto* column = count ? value.nested_column : nullptr;
    const auto start = [&](uint64_t row) { return static_cast<uint64_t>(StringOffset(*column, value.offset + row)); };
    const auto first = column ? start(0) : 0;
    bool hidden = false;
    if (column) {
      elements = start(count) - first;
      uint64_t wanted = 0;
      const auto read = [&]<class Offset>(Offset) {
        const auto* ends = column->offsets.data();
        each_row([&](uint64_t row) {
          const auto begin = static_cast<uint64_t>(LoadOffset<Offset>(ends, value.offset + row));
          const auto size = static_cast<uint64_t>(LoadOffset<Offset>(ends, value.offset + row + 1)) - begin;
          nested.rows[row] = {.row = begin - first, .size = size};
          wanted += size;
        });
      };
      if (column->offset_width == 8) read(int64_t{}); else read(int32_t{});
      hidden = wanted < elements;
      if (2 * wanted < elements) column = nullptr;
    }
    if (column) {
      items = ColumnVector(item, column->children->columns[0], first);
      if (hidden && item.is_nested() && elements <= UINT32_MAX) {
        each_row([&](uint64_t row) {
          const auto& list = nested.rows[row];
          for (uint64_t i = 0; i < list.size; ++i) present.push_back(static_cast<uint32_t>(list.row + i));
        });
        part_rows = present;
      }
    } else {
      elements = 0;
      each_row([&](uint64_t row) {
        nested.rows[row] = {.row = elements, .size = ListSize(CellAt(from, value, row).nested)};
        elements += nested.rows[row].size;
      });
      const auto items_slot = scratch.next++;
      if (items_slot == scratch.slots.size()) scratch.slots.emplace_back(resource);
      CellVector cells(scratch, items_slot, item, elements);
      each_row([&](uint64_t row) {
        const auto list = CellAt(from, value, row).nested;
        for (uint64_t i = 0; i < nested.rows[row].size; ++i) cells.Set(nested.rows[row].row + i, ChildAt(from, list, i));
      });
      items = cells.vector();
    }
    if (from.id() == TypeId::kMap) {
      for (size_t field = 0; field < 2; ++field) parts.push_back(FieldVector(scratch, item, items, field, elements, {}));
    } else parts.push_back(items);
  } else {
    part_rows = selection;
    // A struct that is null can hide long lists in its fields. Then the casts look only at the other rows. Fields
    // that an earlier cast left as they were do not know about the struct either.
    const auto hides = [&](size_t field) {
      const auto& type = from.fields()[field].type;
      if (!type.is_nested()) return false;
      const auto values = value.packed_fields ? value.packed_fields[field]
                                              : ColumnVector(type, value.nested_column->children->columns[field], value.offset);
      if (selection) return std::ranges::any_of(*selection, [&](uint64_t row) { return !IsValid(value, row) && IsValid(values, row); });
      for (uint64_t at = 0; at < count; at += 64) {
        const auto rows = static_cast<unsigned>(std::min<uint64_t>(64, count - at));
        const auto shown = values.validity ? ValidityMask(values.validity, values.offset + at, rows) : UINT64_MAX;
        const auto hidden = shown & ~ValidityMask(value.validity, value.offset + at, rows);
        if (hidden << (64 - rows)) return true;
      }
      return false;
    };
    if ((value.nested_column || value.packed_fields) && value.validity && std::ranges::any_of(std::views::iota(size_t{0}, from.fields().size()), hides)) {
      present.reserve(selection ? selection->size() : count);
      each_row([&](uint64_t row) { present.push_back(static_cast<uint32_t>(row)); });
      part_rows = present;
    }
    parts.resize(from.fields().size());
    for (size_t field = 0; field < parts.size(); ++field)
      if (std::ranges::any_of(expr.part_casts, [&](const auto& cast) { return ReadsPart(*cast, field); }))
        parts[field] = FieldVector(scratch, from, value, field, count, part_rows);
  }
  EvaluateParts(scratch, expr, parts.data(), lists ? elements : count, part_rows, nested.fields);

  auto& out = scratch.slots[slot];
  out.validity.assign((count + 7) / 8, 0);
  out.errors.assign((count + 7) / 8, 0);
  Vector result{.validity = out.validity.data(), .errors = out.errors.data()};
  if (value.errors) {
    for (uint64_t j = 0; j < (selection ? selection->size() : count); ++j) {
      const uint64_t row = selection ? (*selection)[j] : j;
      if (!bits::GetBit(value.errors, row)) continue;
      bits::SetBitTo(out.errors.data(), row, true);
      bits::SetBitTo(out.validity.data(), row, true);
    }
  }
  const auto failed = [&](uint64_t part) {
    return std::ranges::any_of(nested.fields, [&](const Vector& v) { return v.errors && bits::GetBit(v.errors, part); });
  };
  if (!lists) {
    each_row([&](uint64_t row) {
      bits::SetBitTo(out.validity.data(), row, true);
      if (failed(row)) bits::SetBitTo(out.errors.data(), row, true);
    });
    result.packed_fields = nested.fields.data();
    return result;
  }
  const bool map = from.id() == TypeId::kMap;
  const bool can_fail = std::ranges::any_of(nested.fields, [](const Vector& v) { return v.errors != nullptr; });
  each_row([&](uint64_t row) {
    auto& list = nested.rows[row];
    bool error = false, valid = true;
    for (uint64_t i = list.row; i < list.row + list.size && (can_fail || map); ++i) {
      error |= can_fail && failed(i);
      // A key that TRY_CAST cannot convert leaves no map.
      if (map && !IsValid(nested.fields[0], i)) {
        valid = false;
        error |= !try_cast;
      }
    }
    bits::SetBitTo(out.validity.data(), row, valid || error);
    if (error) bits::SetBitTo(out.errors.data(), row, true);
  });
  if (map) nested.fields.push_back({.packed_fields = nested.fields.data()});
  for (auto& list : nested.rows) list.packed_fields = &nested.fields.back();
  result.nested_rows = nested.rows.data();
  return result;
}
}  // namespace

// Leaves the elements `first` to `last` of a list, as SlicePositions() gives them.
static void Narrow(NestedRow& list, Int128 first, Int128 last) {
  const Int128 size = ListSize(list);
  if (first < 0) first += size + 1;
  if (last < 0) last += size + 1;
  first = std::max<Int128>(first, 1);
  last = std::min(last, size);
  const auto skip = first <= last ? static_cast<uint64_t>(first - 1) : 0;
  list.size = first <= last ? static_cast<uint64_t>(last - first + 1) : 0;
  if (list.across) {
    list.packed_fields += skip;
    return;
  }
  if (!list.packed_fields && !list.slice && list.encoded.empty())
    list.row = static_cast<uint64_t>(StringOffset(*list.column, list.column->offset + list.row));
  list.slice = !list.packed_fields;
  list.row += skip;
}

namespace {
bool IsNestedColumn(const Vector& v) { return v.nested_column && !v.nested_rows && !v.packed_fields && !v.errors; }

bool IsConstantNestedExpr(const BoundExpr& expr, bool in_part_cast = false) {
  CheckStack();
  switch (expr.op) {
    case Op::Column:
    case Op::Unreadable:
    case Op::Assert:
    case Op::EncodeKey:
    case Op::DecodeKey:
    case Op::SeriesParts:
    case Op::ListAgg:
    case Op::FirstKept:
      return false;
    case Op::CastPart:
      if (!in_part_cast) return false;
      break;
    default:
      break;
  }
  if (expr.left && !IsConstantNestedExpr(*expr.left, in_part_cast)) return false;
  if (expr.right && !IsConstantNestedExpr(*expr.right, in_part_cast)) return false;
  if (expr.otherwise && !IsConstantNestedExpr(*expr.otherwise, in_part_cast)) return false;
  for (const auto& field : expr.fields)
    if (!IsConstantNestedExpr(*field, in_part_cast)) return false;
  for (const auto& cast : expr.part_casts)
    if (cast && !IsConstantNestedExpr(*cast, true)) return false;
  return true;
}

void InitStoredLevel(const Type& type, StoredNestedLevel& out, std::pmr::memory_resource* resource) {
  CheckStack();
  out.offset_width = type.offset_width();
  out.rows = 0;
  if (type.has_list_offsets() || type.has_byte_offsets()) {
    out.offsets.assign(out.offset_width, std::byte{0});
  }
  if (type.is_nested()) {
    out.children.reserve(type.fields().size());
    for (const auto& field : type.fields()) {
      out.children.emplace_back(resource);
      InitStoredLevel(field.type, out.children.back(), resource);
    }
  }
}

void AppendStoredOffset(StoredNestedLevel& out, uint64_t value) {
  if (out.offset_width == 4) {
    if (value > static_cast<uint64_t>(INT32_MAX))
      throw EngineError(ErrorCode::ResourceLimit, "nested constant exceeds 32-bit offsets");
    const int32_t v = static_cast<int32_t>(value);
    const auto at = out.offsets.size();
    out.offsets.resize(at + sizeof(v));
    std::memcpy(out.offsets.data() + at, &v, sizeof(v));
  } else {
    const int64_t v = static_cast<int64_t>(value);
    const auto at = out.offsets.size();
    out.offsets.resize(at + sizeof(v));
    std::memcpy(out.offsets.data() + at, &v, sizeof(v));
  }
}

void RecordStoredValidity(StoredNestedLevel& out, uint64_t row, bool valid) {
  if (!valid && out.valid.empty()) {
    out.valid.assign(row / 8 + 1, 0xff);
    bits::SetBitTo(out.valid.data(), static_cast<int64_t>(row), false);
  } else if (!out.valid.empty()) {
    const size_t need = row / 8 + 1;
    if (out.valid.size() < need) out.valid.resize(need, 0);
    bits::SetBitTo(out.valid.data(), static_cast<int64_t>(row), valid);
  }
}

void AppendStoredCell(const Type& type, const CellValue& cell, StoredNestedLevel& out, StopCheck& stop) {
  CheckStack();
  stop.Add(64);
  const uint64_t row = out.rows++;
  RecordStoredValidity(out, row, cell.valid);

  if (type.has_list_offsets()) {
    auto& child = out.children.front();
    if (cell.valid) {
      const uint64_t n = ListSize(cell.nested);
      const auto& elem_type = type.fields().front().type;
      for (uint64_t i = 0; i < n; ++i)
        AppendStoredCell(elem_type, ChildAt(type, cell.nested, i), child, stop);
    }
    AppendStoredOffset(out, child.rows);
    return;
  }

  if (type.is_nested()) {
    for (size_t c = 0; c < type.fields().size(); ++c) {
      const CellValue child_cell = cell.valid ? ChildAt(type, cell.nested, c) : CellValue{};
      AppendStoredCell(type.fields()[c].type, child_cell, out.children[c], stop);
    }
    return;
  }

  if (type.has_byte_offsets()) {
    if (cell.valid && !cell.text.empty()) {
      stop.Add(cell.text.size());
      const auto at = out.values.size();
      out.values.resize(at + cell.text.size());
      std::memcpy(out.values.data() + at, cell.text.data(), cell.text.size());
    }
    AppendStoredOffset(out, out.values.size());
    return;
  }

  const size_t width = ValueBitWidth(type) / 8;
  if (width == 0) {
    const size_t need = row / 8 + 1;
    if (out.values.size() < need) out.values.resize(need, std::byte{0});
    if (cell.valid && cell.number)
      bits::SetBitTo(reinterpret_cast<uint8_t*>(out.values.data()), static_cast<int64_t>(row), true);
    return;
  }

  const auto at = out.values.size();
  out.values.resize(at + width);
  if (!cell.valid) {
    std::memset(out.values.data() + at, 0, width);
    return;
  }
  auto store = [&](auto word) { std::memcpy(out.values.data() + at, &word, sizeof(word)); };
  switch (width) {
    case 1: store(static_cast<uint8_t>(cell.number)); break;
    case 2: store(static_cast<uint16_t>(cell.number)); break;
    case 4: store(static_cast<uint32_t>(cell.number)); break;
    case 8: store(static_cast<uint64_t>(cell.number)); break;
    case 16: store(cell.number); break;
  }
}

struct StoredSide {
  const Column* column = nullptr;
  const StoredNestedLevel* constant = nullptr;
  const uint8_t* validity = nullptr;
  uint64_t offset = 0;
  bool const_null = false;

  bool is_stored() const noexcept { return column != nullptr || constant != nullptr || const_null; }
  bool is_constant() const noexcept { return constant != nullptr || const_null; }
  NestedSource source() const noexcept { return {column, constant}; }
  bool valid(uint64_t row) const noexcept {
    if (const_null) return false;
    if (constant) return true;
    return !validity || bits::GetBit(validity, static_cast<int64_t>(offset + row));
  }
  uint64_t row_at(uint64_t row) const noexcept { return constant ? 0 : offset + row; }
};
}  // namespace

class ConstantNestedCache {
 public:
  struct Entry {
    std::weak_ptr<const BoundExpr> owner;
    bool constant = false;
    bool failed = false;
    bool valid = false;
    StoredNestedLevel value;
    explicit Entry(std::pmr::memory_resource* resource) : value(resource) {}
  };

  explicit ConstantNestedCache(std::pmr::memory_resource* resource)
      : resource_(resource), entries_(resource) {}

  const Entry* Lookup(KernelScratch& scratch, const std::shared_ptr<const BoundExpr>& expr) {
    if (!expr || expr->op == Op::Column || !expr->type.is_nested()) return nullptr;
    if (const auto it = entries_.find(expr.get()); it != entries_.end()) {
      if (!it->second.owner.expired()) {
        return (it->second.constant && !it->second.failed) ? &it->second : nullptr;
      }
      entries_.erase(it);
    }
    if (entries_.size() >= 256) {
      for (auto it = entries_.begin(); it != entries_.end();) {
        if (it->second.owner.expired()) it = entries_.erase(it);
        else ++it;
      }
    }

    Entry built(resource_);
    built.owner = expr;
    built.constant = IsConstantNestedExpr(*expr);
    if (!built.constant) {
      entries_.insert_or_assign(expr.get(), std::move(built));
      return nullptr;
    }

    if (expr->op == Op::TypedNull) {
      built.valid = false;
      auto [it, _] = entries_.insert_or_assign(expr.get(), std::move(built));
      return &it->second;
    }

    // Evaluate row 0 in isolation so KeptResults and parent slots are unaffected.
    struct Guard {
      KernelScratch& scratch;
      size_t saved_next;
      std::unique_ptr<KeptResults, DeleteKeptResults> saved_reuse;
      const Vector* saved_parts;
      ~Guard() {
        scratch.next = saved_next;
        scratch.reuse = std::move(saved_reuse);
        scratch.parts = saved_parts;
      }
    } guard{scratch, scratch.next, std::move(scratch.reuse), scratch.parts};
    scratch.parts = nullptr;

    const Vector v = Evaluate(scratch, *expr, {}, 0, 1, std::nullopt);
    if (v.errors && bits::GetBit(v.errors, 0)) {
      built.failed = true;
      entries_.insert_or_assign(expr.get(), std::move(built));
      return nullptr;
    }
    if (!IsValid(v, 0)) {
      built.valid = false;
    } else {
      built.valid = true;
      InitStoredLevel(expr->type, built.value, resource_);
      StopCheck stop(scratch.query, "nested constant evaluation cancelled");
      AppendStoredCell(expr->type, CellAt(expr->type, v, 0), built.value, stop);
    }
    auto [it, _] = entries_.insert_or_assign(expr.get(), std::move(built));
    return &it->second;
  }

 private:
  std::pmr::memory_resource* resource_;
  std::pmr::unordered_map<const BoundExpr*, Entry> entries_;
};

void DeleteConstantNestedCache::operator()(ConstantNestedCache* cache) const noexcept { delete cache; }

namespace {
const ConstantNestedCache::Entry* TryConstantNested(KernelScratch& scratch, const std::shared_ptr<const BoundExpr>& expr) {
  if (!expr || expr->op == Op::Column || !expr->type.is_nested()) return nullptr;
  if (!scratch.constant_nested) {
    scratch.constant_nested.reset(new ConstantNestedCache(scratch.slots.get_allocator().resource()));
  }
  return scratch.constant_nested->Lookup(scratch, expr);
}

StoredSide StoredFromEntry(const ConstantNestedCache::Entry& entry) noexcept {
  return entry.valid ? StoredSide{.constant = &entry.value} : StoredSide{.const_null = true};
}

StoredSide StoredFromVector(const Vector& v) noexcept {
  return IsNestedColumn(v) ? StoredSide{.column = v.nested_column, .validity = v.validity, .offset = v.offset}
                           : StoredSide{};
}

// Compares the rows of two stored columns or cached 1-row constants, which cannot fail.
template <class Slot>
void CompareStoredSides(const BoundExpr& expr, const StoredSide& a, const StoredSide& b, uint64_t count,
                        Selection selection, Slot& out, Vector& result, std::pmr::memory_resource* resource,
                        const QueryState* query) {
  out.values.resize(count);
  result.kind = Vector::Integers;
  result.values = reinterpret_cast<const std::byte*>(out.values.data());
  if (a.const_null || b.const_null) {
    out.validity.assign((count + 7) / 8, 0);
    result.validity = out.validity.data();
    return;
  }
  const NestedOrder order(expr.left->type, a.source(), b.source(), resource, query);
  auto* const dst = out.values.data();
  const auto compare_pair = [&](uint64_t x, uint64_t y) -> int64_t {
    switch (expr.op) {
      case Op::Less: return order.Compare(x, y) < 0;
      case Op::LessEqual: return order.Compare(x, y) <= 0;
      default: return order.Equal(x, y) == (expr.op == Op::Equal);
    }
  };
  if (a.is_constant() && b.is_constant()) {
    const int64_t ans = compare_pair(0, 0);
    result.validity = nullptr;
    if (selection) for (const auto row : *selection) dst[row] = ans;
    else std::fill_n(dst, count, ans);
    return;
  }
  if (!a.validity && !b.validity) {
    result.validity = nullptr;
    const uint64_t a_off = a.offset, b_off = b.offset;
    const bool a_const = a.constant != nullptr, b_const = b.constant != nullptr;
    const auto run = [&](auto&& cmp) {
      if (!a_const && b_const) {
        if (selection) for (const auto row : *selection) dst[row] = cmp(a_off + row, 0);
        else for (uint64_t row = 0; row < count; ++row) dst[row] = cmp(a_off + row, 0);
      } else if (a_const && !b_const) {
        if (selection) for (const auto row : *selection) dst[row] = cmp(0, b_off + row);
        else for (uint64_t row = 0; row < count; ++row) dst[row] = cmp(0, b_off + row);
      } else {
        if (selection) for (const auto row : *selection) dst[row] = cmp(a_off + row, b_off + row);
        else for (uint64_t row = 0; row < count; ++row) dst[row] = cmp(a_off + row, b_off + row);
      }
    };
    switch (expr.op) {
      case Op::Equal:     run([&](uint64_t x, uint64_t y) { return order.Equal(x, y); }); break;
      case Op::NotEqual:  run([&](uint64_t x, uint64_t y) { return !order.Equal(x, y); }); break;
      case Op::Less:      run([&](uint64_t x, uint64_t y) { return order.Compare(x, y) < 0; }); break;
      case Op::LessEqual: run([&](uint64_t x, uint64_t y) { return order.Compare(x, y) <= 0; }); break;
      default: break;
    }
    return;
  }
  out.validity.assign((count + 7) / 8, 0);
  result.validity = out.validity.data();
  const auto run_nullable = [&](auto&& cmp) {
    const auto one = [&](uint64_t row) {
      const bool valid = a.valid(row) && b.valid(row);
      dst[row] = valid && cmp(a.row_at(row), b.row_at(row));
      if (valid) bits::SetBitTo(out.validity.data(), static_cast<int64_t>(row), true);
    };
    if (selection) for (const auto row : *selection) one(row);
    else for (uint64_t row = 0; row < count; ++row) one(row);
  };
  switch (expr.op) {
    case Op::Equal:     run_nullable([&](uint64_t x, uint64_t y) { return order.Equal(x, y); }); break;
    case Op::NotEqual:  run_nullable([&](uint64_t x, uint64_t y) { return !order.Equal(x, y); }); break;
    case Op::Less:      run_nullable([&](uint64_t x, uint64_t y) { return order.Compare(x, y) < 0; }); break;
    case Op::LessEqual: run_nullable([&](uint64_t x, uint64_t y) { return order.Compare(x, y) <= 0; }); break;
    default: break;
  }
}
}  // namespace

namespace {
// The lengths of the lists in a column, from its offsets alone. A NULL list can
// have elements in storage, so its value means nothing.
Vector ListLengths(const Vector& lists, uint64_t count, Selection selection, KernelScratch::Slot& out) {
  Vector result{.kind = Vector::Integers};
  out.values.resize(count);
  auto fill = [&]<class Offset>() {
    // Copies, so that a compiler sees that no result changes them, and computes several rows at once.
    const auto* const ends = lists.nested_column->offsets.data() + lists.offset * sizeof(Offset);
    auto* const values = out.values.data();
    const auto length = [ends](uint64_t row) { return int64_t{LoadOffset<Offset>(ends, row + 1)} - LoadOffset<Offset>(ends, row); };
    if (selection) for (const auto row : *selection) values[row] = length(row);
    else for (uint64_t row = 0; row < count; ++row) values[row] = length(row);
  };
  if (lists.nested_column->offset_width == 8) fill.template operator()<int64_t>();
  else fill.template operator()<int32_t>();
  result.values = reinterpret_cast<const std::byte*>(out.values.data());
  if (!lists.validity || !count) return result;
  // The values start at zero, so the bitmap has to as well.
  out.validity.resize((count + 7) / 8);
  const auto* bits = lists.validity + lists.offset / 8;
  const unsigned shift = lists.offset % 8;
  const auto last = (shift + count - 1) / 8;
  for (uint64_t i = 0; i < out.validity.size(); ++i) {
    unsigned byte = bits[i] >> shift;
    if (shift && i < last) byte |= unsigned(bits[i + 1]) << (8 - shift);
    out.validity[i] = static_cast<uint8_t>(byte);
  }
  result.validity = out.validity.data();
  return result;
}

// Calls `fn` for each row, or each selected one.
template <class Fn>
void ForRows(uint64_t count, const Selection& selection, const Fn& fn) {
  if (selection) for (const uint64_t row : *selection) fn(row);
  else for (uint64_t row = 0; row < count; ++row) fn(row);
}

// Stores in `out` which rows hold `valid`, and returns the bitmap, or null if all do.
template <class Fn>
const uint8_t* StoreValid(uint64_t count, const Selection& selection, std::pmr::vector<uint8_t>& out, const Fn& valid) {
  bool all = true;
  if (selection) {
    out.assign((count + 7) / 8, 0);
    for (const uint64_t row : *selection) {
      const bool is = valid(row);
      all &= is;
      out[row / 8] |= static_cast<uint8_t>(is << row % 8);
    }
  } else {
    out.resize((count + 7) / 8);
    for (uint64_t row = 0; row < count; row += 8) {
      const auto rows = std::min<uint64_t>(8, count - row);
      unsigned byte = 0;
      for (unsigned bit = 0; bit < rows; ++bit) byte |= unsigned{valid(row + bit)} << bit;
      out[row / 8] = static_cast<uint8_t>(byte);
      all &= byte == (1u << rows) - 1;
    }
  }
  return all ? nullptr : out.data();
}

// Rows of `type` in a column, for values that are not computed.

// The value at(row) of `column` for each row, or nothing where that is negative. Then a zero is stored, and not some
// other value, which could be from a row that a filter removed.
template <class At>
Vector TakeValues(const Type& type, const Column& column, uint64_t count, const Selection& selection,
                  KernelScratch::Slot& out, NestedScratch& nested, const At& at) {
  const auto values = ColumnVector(type, column);
  const auto take = [&](uint64_t row, const auto& read) {
    const int64_t i = at(row);
    const auto value = read(static_cast<uint64_t>(std::max<int64_t>(i, 0)));
    return i < 0 ? decltype(read(0)){} : value;
  };
  Vector result{.kind = type == Type::UInt64 ? Vector::UInt64 : Vector::Integers};
  if (type.is_nested()) {
    nested.rows.resize(count);
    ForRows(count, selection, [&](uint64_t row) { nested.rows[row] = {&column, take(row, [](uint64_t i) { return i; })}; });
    result = {.nested_rows = nested.rows.data()};
  } else if (type.has_byte_offsets()) {
    out.strings.resize(count);
    const auto* bytes = reinterpret_cast<const char*>(column.values.data());
    const auto text = [&](uint64_t i) {
      const auto first = StringOffset(column, column.offset + i);
      return std::string_view(bytes + first, static_cast<size_t>(StringOffset(column, column.offset + i + 1) - first));
    };
    ForRows(count, selection, [&](uint64_t row) { out.strings[row] = take(row, text); });
    result = {.strings = out.strings.data()};
  } else if (type.id() == TypeId::Decimal128) {
    out.decimals.resize(count);
    ForRows(count, selection, [&](uint64_t row) { out.decimals[row] = take(row, [&](uint64_t i) { return ReadLane(values, i); }); });
    result.kind = Vector::Decimal128;
    result.values = reinterpret_cast<const std::byte*>(out.decimals.data());
  } else {
    out.values.resize(count);
    VisitTypedValues(type, values, [&](const auto& value) {
      ForRows(count, selection, [&](uint64_t row) { out.values[row] = static_cast<int64_t>(take(row, value)); });
    });
    result.values = reinterpret_cast<const std::byte*>(out.values.data());
  }
  return result;
}

// A field of a column of structs. Its values lie in a column already, and a row has the same number in both. But who
// reads only the field needs the nulls of the structs as well.
Vector FieldOfColumn(const BoundExpr& expr, const Vector& structs, uint64_t count, const Selection& selection,
                     KernelScratch::Slot& out, NestedScratch& nested) {
  const auto& column = structs.nested_column->children->columns[expr.column];
  auto field = ColumnVector(expr.type, column, structs.offset);
  if (!structs.validity) return field;
  // A reader of texts looks at the nulls of the column itself.
  if (!field.validity && field.offset == structs.offset && !expr.type.has_byte_offsets()) {
    field.validity = structs.validity;
    return field;
  }
  const auto* validity = StoreValid(count, selection, out.validity, [&](uint64_t row) { return IsValid(structs, row) && IsValid(field, row); });
  auto result = TakeValues(expr.type, column, count, selection, out, nested, [first = structs.offset](uint64_t row) { return static_cast<int64_t>(first + row); });
  result.validity = validity;
  return result;
}

// The same for structs that are rows of one column, as the elements of lists are. Nothing if they are not.
std::optional<Vector> FieldOfRows(const BoundExpr& expr, const Vector& structs, uint64_t count, const Selection& selection,
                                  KernelScratch::Slot& out, NestedScratch& nested) {
  const Column* source = nullptr;
  bool one = true;
  ForRows(count, selection, [&](uint64_t row) {
    if (!IsValid(structs, row)) return;
    const auto* column = structs.nested_rows[row].column;
    if (!source) source = column;
    one &= column && column == source;
  });
  if (!source || !one) return {};
  const auto& column = source->children->columns[expr.column];
  const auto field = ColumnVector(expr.type, column);
  const auto at = [&](uint64_t row) {
    return IsValid(structs, row) ? static_cast<int64_t>(source->offset + structs.nested_rows[row].row) : -1;
  };
  const auto* validity = StoreValid(count, selection, out.validity, [&](uint64_t row) { return IsValid(structs, row) && IsValid(field, static_cast<uint64_t>(at(row))); });
  auto result = TakeValues(expr.type, column, count, selection, out, nested, at);
  result.validity = validity;
  return result;
}

// An element of each list in a column. A negative index counts from the end.
Vector ElementOfColumn(const BoundExpr& expr, const Vector& lists, uint64_t count, const Selection& selection,
                       KernelScratch::Slot& out, NestedScratch& nested) {
  const auto& column = lists.nested_column->children->columns.front();
  // First the place of each element, or -1 for none. The values can then take its room.
  out.values.resize(count);
  auto* const places = out.values.data();
  const auto place = [&]<class Offset>() {
    const auto* ends = lists.nested_column->offsets.data();
    ForRows(count, selection, [&, wanted = static_cast<uint64_t>(expr.value)](uint64_t row) {
      const auto first = LoadOffset<Offset>(ends, lists.offset + row), last = LoadOffset<Offset>(ends, lists.offset + row + 1);
      const auto size = static_cast<uint64_t>(last - first), i = expr.value < 0 ? size + wanted : wanted;
      places[row] = i < size ? static_cast<int64_t>(first + i) : -1;
    });
  };
  if (lists.nested_column->offset_width == 8) place.template operator()<int64_t>();
  else place.template operator()<int32_t>();
  const auto items = ColumnVector(expr.type, column);
  const auto* validity = StoreValid(count, selection, out.validity, [&](uint64_t row) {
    return places[row] >= 0 && IsValid(lists, row) && IsValid(items, static_cast<uint64_t>(places[row]));
  });
  auto result = TakeValues(expr.type, column, count, selection, out, nested, [&](uint64_t row) { return places[row]; });
  result.validity = validity;
  return result;
}

// For each row the place of the first of these values in its list that is equal to the wanted one, or one of these. The
// lists begin `start` values after the first one of the column.
constexpr int64_t kNoPlace = -1, kEmptyList = -2;
void FindPlaces(const Type& type, const Column& column, uint64_t start, const Vector& lists, const Type& wanted_type,
                const Vector& wanted, uint64_t count, const Selection& selection, int64_t* places) {
  const auto values = ColumnVector(type, column);
  // `prepare` gives what a row looks for, or nothing if no value can be equal to it.
  const auto find = [&](const auto& prepare, const auto& equal) {
    const auto search = [&]<class Offset>() {
      const auto* ends = lists.nested_column->offsets.data();
      ForRows(count, selection, [&](uint64_t row) {
        const auto first = static_cast<uint64_t>(LoadOffset<Offset>(ends, lists.offset + row));
        const auto last = static_cast<uint64_t>(LoadOffset<Offset>(ends, lists.offset + row + 1));
        places[row] = first == last ? kEmptyList : kNoPlace;
        if (first == last || !IsValid(lists, row) || !IsValid(wanted, row)) return;
        const auto value = prepare(row);
        if (!value) return;
        for (auto place = start + first; place < start + last; ++place) {
          if (!equal(place, *value) || !IsValid(values, place)) continue;
          places[row] = static_cast<int64_t>(place);
          return;
        }
      });
    };
    if (lists.nested_column->offset_width == 8) search.template operator()<int64_t>();
    else search.template operator()<int32_t>();
  };
  if (type.has_byte_offsets()) {
    const auto* bytes = reinterpret_cast<const char*>(column.values.data());
    return find([&](uint64_t row) { return ReadString(wanted, row); }, [&](uint64_t place, std::string_view text) {
      const auto first = StringOffset(column, column.offset + place), last = StringOffset(column, column.offset + place + 1);
      return static_cast<size_t>(last - first) == text.size() && (text.empty() || !std::memcmp(bytes + first, text.data(), text.size()));
    });
  }
  if (wanted_type == Type::Float64 && !type.is_floating()) {
    return VisitTypedValues(type, values, [&, limit = EqualsSeveralFrom(type)](const auto& read) {
      using Value = decltype(read(0));
      struct Wanted { Value value; double number; bool several; };
      find([&](uint64_t row) -> std::optional<Wanted> {
        auto value = ReadLane(wanted, row);
        const double number = FloatValue(value, wanted_type);
        if (!(std::abs(number) < limit)) return IsInRange(number, type) ? std::optional(Wanted{{}, number, true}) : std::nullopt;
        if (!ConvertExactly(value, wanted_type, type)) return {};
        return Wanted{static_cast<Value>(value), number, false};
      }, [&](uint64_t place, const Wanted& value) {
        return value.several ? EqualsAsDouble(read(place), type, value.number) : read(place) == value.value;
      });
    });
  }
  VisitTypedValues(type, values, [&](const auto& read) {
    using Value = decltype(read(0));
    const auto lane = [&](uint64_t row) {
      auto value = ReadLane(wanted, row);
      return type == wanted_type || ConvertExactly(value, wanted_type, type) ? std::optional(value) : std::nullopt;
    };
    if (type.is_floating()) {
      return find([&](uint64_t row) { const auto value = lane(row); return value ? std::optional(FloatValue(*value, type)) : std::nullopt; },
                  [&](uint64_t place, double value) { return !FloatCompare(FloatValue(read(place), type), value); });
    }
    find([&](uint64_t row) { const auto value = lane(row); return value ? std::optional(static_cast<Value>(*value)) : std::nullopt; },
         [&](uint64_t place, const Value& value) { return read(place) == value; });
  });
}

// Whether each list of a column has a value.
Vector ValueInLists(const BoundExpr& expr, const Vector& lists, const Vector& wanted, uint64_t count,
                    const Selection& selection, KernelScratch::Slot& out) {
  const auto& column = *lists.nested_column;
  out.values.resize(count);
  auto* const values = out.values.data();
  FindPlaces(expr.left->type.value_field().type, column.children->columns.front(), 0, lists, expr.right->type, wanted, count, selection, values);
  // An empty list has nothing, also if it is not known what was wanted.
  const auto* validity = StoreValid(count, selection, out.validity, [&](uint64_t row) {
    return IsValid(lists, row) && (IsValid(wanted, row) || values[row] == kEmptyList);
  });
  ForRows(count, selection, [&](uint64_t row) { values[row] = values[row] >= 0; });
  return {.kind = Vector::Integers, .values = reinterpret_cast<const std::byte*>(values), .validity = validity};
}

// What each map of a column has for a key.
Vector ValueForKey(const BoundExpr& expr, const Vector& maps, const Vector& wanted, uint64_t count,
                   const Selection& selection, KernelScratch::Slot& out, NestedScratch& nested) {
  const auto& pairs = maps.nested_column->children->columns.front();
  const auto& column = pairs.children->columns[1];
  // The values can take the room of the places.
  out.values.resize(count);
  auto* const places = out.values.data();
  FindPlaces(expr.left->type.key_field().type, pairs.children->columns[0], pairs.offset, maps, expr.right->type, wanted, count, selection, places);
  const auto items = ColumnVector(expr.type, column);
  const auto* validity = StoreValid(count, selection, out.validity, [&](uint64_t row) {
    return places[row] >= 0 && IsValid(items, static_cast<uint64_t>(places[row]));
  });
  auto result = TakeValues(expr.type, column, count, selection, out, nested, [&](uint64_t row) { return places[row]; });
  result.validity = validity;
  return result;
}
}  // namespace

Vector EvaluateNested(KernelScratch& scratch, size_t slot, const BoundExpr& expr,
                      std::span<const Column> batch, uint64_t begin, uint64_t count, Selection selection) {
  auto operand = [&](const BoundExpr& e) { return Evaluate(scratch, e, batch, begin, count, selection); };
  if (expr.op == Op::Cast) return CastNested(scratch, slot, expr, operand(*expr.left), count, selection);
  auto* resource = scratch.slots.get_allocator().resource();
  auto& nested = NestedOf(scratch, slot);
  Vector result;
  if (expr.op == Op::EncodeKey || expr.op == Op::DecodeKey)
    throw EngineError(ErrorCode::Internal, "a nested key is part of another expression");
  if (expr.op == Op::StructPack || expr.op == Op::ListPack) {
    nested.fields.clear();
    for (const auto& field : expr.fields) nested.fields.push_back(operand(*field));
    result.packed_fields = nested.fields.data();
    if (expr.op == Op::StructPack) result.scalar = static_cast<int64_t>(scratch.place + begin);  // See Vector::place.
    auto& errors = scratch.slots[slot].errors;
    errors.assign((count + 7) / 8, 0);
    for (const auto& v : nested.fields) if (v.errors) {
      for (size_t i = 0; i < errors.size(); ++i) errors[i] |= v.errors[i];
      result.errors = errors.data();
    }
    if (expr.op == Op::ListPack) {
      const uint64_t size = nested.fields.size();
      nested.rows.resize(count);
      for (uint64_t row = 0; row < count; ++row)
        nested.rows[row] = {.row = row, .packed_fields = result.packed_fields, .size = size, .across = true};
      result.packed_fields = nullptr;
      result.nested_rows = nested.rows.data();
    }
    return result;
  }
  if (expr.op == Op::Split) {
    const auto text = operand(*expr.left), separator = operand(*expr.right);
    StopCheck stop(scratch.query, "split of a string cancelled");
    // The parts of all rows, one after the other. They point into the text.
    nested.fields.assign(1, {});
    auto& out = scratch.slots[slot];
    out.strings.clear();
    out.validity.assign((count + 7) / 8, 0);
    out.errors.assign((count + 7) / 8, 0);
    nested.rows.resize(count);
    for (size_t j = 0; j < (selection ? selection->size() : count); ++j) {
      const auto row = selection ? (*selection)[j] : j;
      const auto failed = [&](const Vector& value) { return value.errors && bits::GetBit(value.errors, row); };
      // A text that is NULL hides an error in the separator, as in split_part().
      if (failed(text) || (IsValid(text, row) && failed(separator))) {
        bits::SetBitTo(out.errors.data(), row, true);
        bits::SetBitTo(out.validity.data(), row, true);
        result.errors = out.errors.data();
        continue;
      }
      if (!IsValid(text, row)) continue;
      const auto whole = *ReadString(text, row);
      const auto first = out.strings.size();
      if (IsValid(separator, row)) SplitText(whole, *ReadString(separator, row), out.strings, stop);
      else out.strings.push_back(whole);
      bits::SetBitTo(out.validity.data(), row, true);
      nested.rows[row] = {.row = first, .packed_fields = nested.fields.data(), .size = out.strings.size() - first};
    }
    nested.fields.front().strings = out.strings.data();
    result.validity = out.validity.data();
    result.nested_rows = nested.rows.data();
    return result;
  }
  if (expr.op == Op::SimpleCase) {
    const bool nested_op = expr.left->type.is_nested();
    const bool active_rows = count > 0 && (!selection || !selection->empty());
    const auto* op_const = (nested_op && active_rows) ? TryConstantNested(scratch, expr.left) : nullptr;
    Vector op_vec = op_const ? Vector{} : operand(*expr.left);
    const StoredSide op_side = op_const ? StoredFromEntry(*op_const) : StoredFromVector(op_vec);
    const auto else_vec = operand(*expr.otherwise);
    const size_t arms = expr.fields.size() / 2;
    std::pmr::vector<Vector> vecs(expr.fields.size(), resource);
    std::pmr::vector<StoredSide> when_sides(arms, resource);
    std::pmr::vector<std::optional<NestedOrder>> orders(resource);
    orders.resize(arms);
    bool needs_op_vec = false;
    for (size_t k = 0; k < arms; ++k) {
      const auto* w_const = (nested_op && active_rows && op_side.is_stored())
                                ? TryConstantNested(scratch, expr.fields[2 * k])
                                : nullptr;
      if (w_const) {
        when_sides[k] = StoredFromEntry(*w_const);
      } else {
        vecs[2 * k] = operand(*expr.fields[2 * k]);
        if (nested_op && op_side.is_stored()) when_sides[k] = StoredFromVector(vecs[2 * k]);
      }
      if (nested_op && op_side.is_stored() && when_sides[k].is_stored() &&
          !op_side.const_null && !when_sides[k].const_null) {
        orders[k].emplace(expr.left->type, op_side.source(), when_sides[k].source(), resource, scratch.query);
      } else if (!when_sides[k].is_stored()) {
        needs_op_vec = true;
      }
      vecs[2 * k + 1] = operand(*expr.fields[2 * k + 1]);
    }
    if (op_const && needs_op_vec) op_vec = operand(*expr.left);
    auto& out = scratch.slots[slot];
    out.validity.assign((count + 7) / 8, 0);
    out.errors.assign((count + 7) / 8, 0);
    result.validity = out.validity.data();
    nested.rows.resize(count);
    result.nested_rows = nested.rows.data();
    const auto& op_type = expr.left->type;
    for (size_t j = 0; j < (selection ? selection->size() : count); ++j) {
      const auto row = selection ? (*selection)[j] : j;
      auto error = [&](const Vector& v) { return v.errors && bits::GetBit(v.errors, row); };
      const bool op_err = !op_const && error(op_vec);
      const bool op_null = !op_err && !(op_const ? op_side.valid(row) : IsValid(op_vec, row));
      bool failed = false;
      const Vector* winner = nullptr;
      for (size_t k = 0; k < arms; ++k) {
        if (when_sides[k].is_stored()) {
          if (op_null || !when_sides[k].valid(row)) continue;
          if (op_err) { failed = true; break; }
          if (orders[k]->Equal(op_side.row_at(row), when_sides[k].row_at(row))) {
            winner = &vecs[2 * k + 1];
            break;
          }
          continue;
        }
        const auto& w = vecs[2 * k];
        const bool w_err = error(w);
        const bool w_null = !w_err && !IsValid(w, row);
        if (op_null || w_null) continue;
        if (op_err || w_err) { failed = true; break; }
        const auto& wt = expr.fields[2 * k]->type;
        bool eq = false;
        if (op_type.is_nested()) eq = CellsEqual(op_type, CellAt(op_type, op_vec, row), CellAt(wt, w, row));
        else if (op_type.has_byte_offsets()) eq = *ReadString(op_vec, row) == *ReadString(w, row);
        else if (op_type.is_floating())
          eq = FloatCompare(FloatValue(ReadLane(op_vec, row), op_type), FloatValue(ReadLane(w, row), wt)) == 0;
        else if (op_type.id() == TypeId::Decimal128)
          eq = CompareDecimal(ReadLane(op_vec, row), op_type.scale(), ReadLane(w, row), wt.scale()) == 0;
        else eq = ReadLane(op_vec, row) == ReadLane(w, row);
        if (eq) { winner = &vecs[2 * k + 1]; break; }
      }
      if (!failed && !winner) winner = &else_vec;
      CellValue value;
      if (!failed) {
        failed = error(*winner);
        if (!failed) value = CellAt(expr.type, *winner, row);
      }
      if (failed) {
        bits::SetBitTo(out.errors.data(), row, true);
        result.errors = out.errors.data();
      }
      bits::SetBitTo(out.validity.data(), row, failed || value.valid);
      if (!failed && value.valid) nested.rows[row] = value.nested;
    }
    return result;
  }
  if (expr.op == Op::ListAgg || expr.op == Op::FirstKept) {
    const auto collected = operand(*expr.left);
    auto& out = scratch.slots[slot];
    out.ResetBuilt();
    out.validity.assign((count + 7) / 8, 0);
    result.validity = out.validity.data();
    nested.rows.resize(count);
    result.nested_rows = nested.rows.data();
    EvaluateCollected(expr, collected, count, selection, out, scratch.query, nested.rows);
    return result;
  }
  if (ComparesNested(expr)) {
    if (count == 0 || (selection && selection->empty())) {
      auto& out = scratch.slots[slot];
      out.values.assign(count, 0);
      return {Vector::Integers, reinterpret_cast<const std::byte*>(out.values.data())};
    }
    const auto* const_a = TryConstantNested(scratch, expr.left);
    const auto* const_b = TryConstantNested(scratch, expr.right);
    const Vector a = const_a ? Vector{} : operand(*expr.left);
    const Vector b = const_b ? Vector{} : operand(*expr.right);
    const StoredSide side_a = const_a ? StoredFromEntry(*const_a) : StoredFromVector(a);
    const StoredSide side_b = const_b ? StoredFromEntry(*const_b) : StoredFromVector(b);
    if (side_a.is_stored() && side_b.is_stored()) {
      auto& out = scratch.slots[slot];
      CompareStoredSides(expr, side_a, side_b, count, selection, out, result, resource, scratch.query);
      return result;
    }
    const Vector eval_a = const_a ? operand(*expr.left) : a;
    const Vector eval_b = const_b ? operand(*expr.right) : b;
    auto& out = scratch.slots[slot];
    out.validity.assign((count + 7) / 8, 0);
    out.errors.assign((count + 7) / 8, 0);
    out.values.resize(count);
    result.kind = Vector::Integers;
    result.values = reinterpret_cast<const std::byte*>(out.values.data());
    result.validity = out.validity.data();
    StopCheck stop(scratch.query, "comparison of nested values cancelled");
    const auto& type = expr.left->type;
    for (size_t j = 0; j < (selection ? selection->size() : count); ++j) {
      const auto row = selection ? (*selection)[j] : j;
      auto error = [&](const Vector& v) { return v.errors && bits::GetBit(v.errors, row); };
      const bool valid = IsValid(eval_a, row) && IsValid(eval_b, row);
      const bool failed = valid && (error(eval_a) || error(eval_b));
      bool val_valid = false;
      int64_t val = 0;
      if (valid && !failed) {
        val_valid = true;
        if (expr.op == Op::Equal || expr.op == Op::NotEqual) {
          val = CellsEqual(type, CellAt(type, eval_a, row), CellAt(type, eval_b, row), &stop) == (expr.op == Op::Equal);
        } else {
          const int order = CompareCells(type, CellAt(type, eval_a, row), CellAt(type, eval_b, row), &stop);
          val = expr.op == Op::Less ? order < 0 : order <= 0;
        }
      }
      if (failed) {
        bits::SetBitTo(out.errors.data(), row, true);
        result.errors = out.errors.data();
      }
      bits::SetBitTo(out.validity.data(), row, val_valid || failed);
      out.values[row] = val;
    }
    return result;
  }
  const auto a = operand(*expr.left);
  const auto b = expr.right ? operand(*expr.right) : Vector{};
  const auto c = expr.otherwise ? operand(*expr.otherwise) : Vector{};
  // NULLIF keeps the first value but can need another type to compare it.
  std::pmr::vector<Vector> compared(resource);
  if (expr.op == Op::NullIf && !expr.part_casts.empty()) EvaluateParts(scratch, expr, &a, count, selection, compared);
  const Vector* const converted = compared.empty() ? nullptr : compared.data();
  const auto* const compared_type = expr.right ? &expr.right->type : nullptr;
  auto& out = scratch.slots[slot];
  if (expr.op == Op::ListLength && IsNestedColumn(a))
    return ListLengths(a, count, selection, out);
  if (expr.op == Op::StructField && IsNestedColumn(a)) return FieldOfColumn(expr, a, count, selection, out, nested);
  if (expr.op == Op::StructField && a.nested_rows && !a.errors) {
    if (auto field = FieldOfRows(expr, a, count, selection, out, nested)) return *field;
  }
  if (expr.op == Op::ListElement && IsNestedColumn(a) && a.nested_column->children->length)
    return ElementOfColumn(expr, a, count, selection, out, nested);
  // What a list, or the keys of a map, are searched for.
  const Type* const item = !expr.right ? nullptr : expr.op == Op::MapGet ? &expr.left->type.key_field().type :
                           expr.op == Op::ListContains ? &expr.left->type.value_field().type : nullptr;
  const bool converts = item && expr.value && *item != expr.right->type;
  if (item && !item->is_nested() && IsNestedColumn(a) && !b.errors && a.nested_column->children->length)
    return expr.op == Op::MapGet ? ValueForKey(expr, a, b, count, selection, out, nested) : ValueInLists(expr, a, b, count, selection, out);
  out.validity.assign((count + 7) / 8, 0);
  out.errors.assign((count + 7) / 8, 0);
  result.validity = out.validity.data();
  if (expr.type.is_nested()) {
    nested.rows.resize(count);
    result.nested_rows = nested.rows.data();
  } else if (expr.type.has_byte_offsets()) {
    out.strings.resize(count);
    result.strings = out.strings.data();
  } else if (expr.type.id() == TypeId::Decimal128) {
    out.decimals.resize(count);
    result.kind = Vector::Decimal128;
    result.values = reinterpret_cast<const std::byte*>(out.decimals.data());
  } else {
    out.values.resize(count);
    result.kind = expr.type == Type::UInt64 ? Vector::UInt64 : Vector::Integers;
    result.values = reinterpret_cast<const std::byte*>(out.values.data());
  }
  StopCheck stop(scratch.query, "comparison of nested values cancelled");
  for (size_t j = 0; j < (selection ? selection->size() : count); ++j) {
    const auto row = selection ? (*selection)[j] : j;
    auto error = [&](const Vector& v) { return v.errors && bits::GetBit(v.errors, row); };
    bool failed = error(a);
    CellValue value;
    if (expr.op == Op::Greatest || expr.op == Op::Least) {
      failed = error(a) || error(b);
      if (!failed) {
        const auto left = CellAt(expr.type, a, row), right = CellAt(expr.type, b, row);
        const bool first = !right.valid || (left.valid && (CompareCells(expr.type, left, right, &stop) < 0) == (expr.op == Op::Least));
        value = first ? left : right;
      }
    } else if (expr.op == Op::IfElse || expr.op == Op::Coalesce) {
      const auto& arm = expr.op == Op::Coalesce ? (IsValid(a,row) ? a : b) :
          (IsValid(a,row) && !failed && ReadLane(a,row) ? b : c);
      failed |= error(arm);
      if (!failed) value = CellAt(expr.type, arm, row);
    } else if (IsValid(a,row) && !failed) {
      const auto& type = expr.left->type;
      const auto left = CellAt(type,a,row);
      const auto v = left.nested;
      if (expr.op == Op::StructField) value = ChildAt(type, v, expr.column);
      else if (expr.op == Op::MapKeys || expr.op == Op::MapValues) {
        value = left;
        value.nested.map_projection = &expr;
      } else if (expr.op == Op::MapGet) {
        failed = expr.right && error(b);
        if (expr.right && !failed && IsValid(b, row)) {
          const Needle needle(CellAt(expr.right->type, b, row), expr.right->type, *item, converts);
          const auto& pair = type.fields().front().type;
          for (uint64_t i = 0, n = needle.possible() ? ListSize(v) : 0; i < n; ++i) {
            auto entry = ChildAt(type, v, i);
            if (needle.Is(ChildAt(pair, entry.nested, 0), &stop)) {
              value = ChildAt(pair, entry.nested, 1);
              break;
            }
          }
        }
      } else if (expr.op == Op::Slice) {
        // As for a string, a position that is NULL hides an error in the other one.
        const bool positions = IsValid(b, row) && IsValid(c, row);
        failed = positions && (error(b) || error(c));
        if (positions && !failed) {
          value = left;
          const auto [first, last] = SlicePositions(expr.value, ReadLane(b, row), ReadLane(expr.otherwise ? c : b, row));
          Narrow(value.nested, first, last);
        }
      } else if (expr.op == Op::ListLength) value = {true, Int128(ListSize(v))};
      else if (expr.op == Op::ListElement) {
        const int64_t n = ListSize(v);
        auto i = expr.value < 0 ? n + expr.value : expr.value;
        if (i >= 0 && i < n) value = ChildAt(type, v, i);
      } else if (expr.op == Op::ListContains) {
        const auto n = ListSize(v);
        failed = n && error(b);
        if (!n || (expr.right && IsValid(b,row) && !failed)) {
          value.valid = true;
          if (n) {
            const Needle needle(CellAt(expr.right->type, b, row), expr.right->type, *item, converts);
            for (uint64_t i = 0; needle.possible() && i < n; ++i) {
              if (needle.Is(ChildAt(type, v, i), &stop)) { value.number = 1; break; }
            }
          }
        }
      } else {
        failed = error(b);
        if (!failed) {  // NullIf
          const auto right = CellAt(*compared_type, b, row);
          bool equal = false;
          if (right.valid && converted) {
            failed = error(*converted);
            equal = failed || CellsEqual(*compared_type, CellAt(*compared_type, *converted, row), right, &stop);
          } else if (right.valid) {
            equal = CellsEqual(type, left, right, &stop);
          }
          if (!equal) value = left;
        }
      }
    }
    if (failed) {
      bits::SetBitTo(out.errors.data(), row, true);
      result.errors = out.errors.data();
    }
    bits::SetBitTo(out.validity.data(), row, value.valid || failed);
    if (result.nested_rows) nested.rows[row] = value.nested;
    else if (result.strings) out.strings[row] = value.text;
    else if (result.kind == Vector::Decimal128) out.decimals[row] = value.number;
    else out.values[row] = int64_t(value.number);
  }
  return result;
}

Vector EvaluateNestedDistinct(KernelScratch& scratch, size_t slot, const BoundExpr& expr,
                              std::span<const Column> batch, uint64_t begin, uint64_t count, Selection selection) {
  if (count == 0 || (selection && selection->empty())) {
    auto& out = scratch.slots[slot];
    out.values.assign(count, 0);
    return {Vector::Integers, reinterpret_cast<const std::byte*>(out.values.data())};
  }

  auto* resource = scratch.slots.get_allocator().resource();
  const bool negated = expr.value != 0;
  auto operand = [&](const BoundExpr& e) { return Evaluate(scratch, e, batch, begin, count, selection); };
  const auto* const_a = TryConstantNested(scratch, expr.left);
  const auto* const_b = TryConstantNested(scratch, expr.right);
  const Vector left = const_a ? Vector{} : operand(*expr.left);
  const Vector right = const_b ? Vector{} : operand(*expr.right);
  const StoredSide side_a = const_a ? StoredFromEntry(*const_a) : StoredFromVector(left);
  const StoredSide side_b = const_b ? StoredFromEntry(*const_b) : StoredFromVector(right);

  if (side_a.is_stored() && side_b.is_stored()) {
    auto& out = scratch.slots[slot];
    out.values.assign(count, 0);
    Vector result{Vector::Integers, reinterpret_cast<const std::byte*>(out.values.data())};
    auto* const dst = out.values.data();
    if (side_a.const_null && side_b.const_null) {
      const int64_t ans = negated ? 1 : 0;
      if (selection) for (const auto row : *selection) dst[row] = ans;
      else std::fill_n(dst, count, ans);
      return result;
    }
    if (side_a.const_null || side_b.const_null) {
      const StoredSide& other = side_a.const_null ? side_b : side_a;
      ForRows(count, selection, [&](uint64_t row) {
        const bool eq = !other.valid(row);
        dst[row] = negated ? eq : !eq;
      });
      return result;
    }
    const NestedOrder order(expr.left->type, side_a.source(), side_b.source(), resource, scratch.query);
    if (side_a.is_constant() && side_b.is_constant()) {
      const bool eq = order.Equal(0, 0);
      const int64_t ans = negated ? eq : !eq;
      if (selection) for (const auto row : *selection) dst[row] = ans;
      else std::fill_n(dst, count, ans);
      return result;
    }
    if (!side_a.validity && !side_b.validity) {
      const uint64_t a_off = side_a.offset, b_off = side_b.offset;
      const bool a_const = side_a.constant != nullptr, b_const = side_b.constant != nullptr;
      if (!a_const && b_const) {
        ForRows(count, selection, [&](uint64_t row) { dst[row] = order.Equal(a_off + row, 0) == negated; });
      } else if (a_const && !b_const) {
        ForRows(count, selection, [&](uint64_t row) { dst[row] = order.Equal(0, b_off + row) == negated; });
      } else {
        ForRows(count, selection, [&](uint64_t row) { dst[row] = order.Equal(a_off + row, b_off + row) == negated; });
      }
      return result;
    }
    ForRows(count, selection, [&](uint64_t row) {
      const bool lv = side_a.valid(row), rv = side_b.valid(row);
      const bool eq = (!lv && !rv) || (lv && rv && order.Equal(side_a.row_at(row), side_b.row_at(row)));
      dst[row] = eq == negated;
    });
    return result;
  }

  const Vector eval_l = const_a ? operand(*expr.left) : left;
  const Vector eval_r = const_b ? operand(*expr.right) : right;
  auto& out = scratch.slots[slot];
  out.values.assign(count, 0);
  Vector result{Vector::Integers, reinterpret_cast<const std::byte*>(out.values.data())};
  if (eval_l.errors || eval_r.errors) out.errors.assign((count + 7) / 8, 0);
  StopCheck stop(scratch.query, "comparison of nested values cancelled");
  const auto& lt = expr.left->type;
  const auto& rt = expr.right->type;
  const auto rows = selection ? selection->size() : count;
  for (size_t j = 0; j < rows; ++j) {
    const auto row = selection ? (*selection)[j] : j;
    const bool l_err = eval_l.errors && bits::GetBit(eval_l.errors, row);
    const bool r_err = eval_r.errors && bits::GetBit(eval_r.errors, row);
    if (l_err || r_err) {
      bits::SetBitTo(out.errors.data(), row, true);
      result.errors = out.errors.data();
      continue;
    }
    const bool lv = IsValid(eval_l, row), rv = IsValid(eval_r, row);
    bool eq = false;
    if (!lv && !rv) eq = true;
    else if (lv && rv) eq = CellsEqual(lt, CellAt(lt, eval_l, row), CellAt(rt, eval_r, row), &stop);
    out.values[row] = eq == negated;
  }
  return result;
}

Vector EvaluateNestedIn(KernelScratch& scratch, size_t slot, const BoundExpr& expr,
                        std::span<const Column> batch, uint64_t begin, uint64_t count, Selection selection) {
  if (count == 0 || (selection && selection->empty())) {
    auto& out = scratch.slots[slot];
    out.values.assign(count, 0);
    out.validity.assign((count + 7) / 8, 0);
    return {Vector::Integers, reinterpret_cast<const std::byte*>(out.values.data()), out.validity.data()};
  }

  auto* resource = scratch.slots.get_allocator().resource();
  auto operand = [&](const BoundExpr& e) { return Evaluate(scratch, e, batch, begin, count, selection); };
  const auto* const_l = TryConstantNested(scratch, expr.left);
  const Vector left_vec = const_l ? Vector{} : operand(*expr.left);
  const StoredSide left_side = const_l ? StoredFromEntry(*const_l) : StoredFromVector(left_vec);

  const size_t n = expr.fields.size();
  std::pmr::vector<const ConstantNestedCache::Entry*> cand_consts(n, nullptr, resource);
  std::pmr::vector<Vector> cand_vecs(n, resource);
  std::pmr::vector<bool> cand_evaled(n, false, resource);
  std::pmr::vector<StoredSide> cand_sides(n, resource);
  bool all_stored = left_side.is_stored();
  if (all_stored) {
    for (size_t k = 0; k < n; ++k) {
      cand_consts[k] = TryConstantNested(scratch, expr.fields[k]);
      if (cand_consts[k]) {
        cand_sides[k] = StoredFromEntry(*cand_consts[k]);
      } else {
        cand_vecs[k] = operand(*expr.fields[k]);
        cand_evaled[k] = true;
        cand_sides[k] = StoredFromVector(cand_vecs[k]);
        if (!cand_sides[k].is_stored()) {
          all_stored = false;
          break;
        }
      }
    }
  }

  if (all_stored) {
    auto& out = scratch.slots[slot];
    out.values.assign(count, 0);
    if (left_side.const_null) {
      out.validity.assign((count + 7) / 8, 0);
      return {Vector::Integers, reinterpret_cast<const std::byte*>(out.values.data()), out.validity.data()};
    }
    struct CandOrder {
      NestedOrder order;
      StoredSide side;
    };
    std::pmr::vector<CandOrder> orders(resource);
    orders.reserve(n);
    bool any_null_const = false;
    bool any_cand_nullable = false;
    for (size_t k = 0; k < n; ++k) {
      if (cand_sides[k].const_null) {
        any_null_const = true;
        continue;
      }
      if (cand_sides[k].validity) any_cand_nullable = true;
      orders.push_back({NestedOrder(expr.left->type, left_side.source(), cand_sides[k].source(), resource, scratch.query),
                        cand_sides[k]});
    }
    auto* const dst = out.values.data();
    if (!left_side.validity && !any_null_const && !any_cand_nullable) {
      if (left_side.constant != nullptr &&
          std::ranges::all_of(orders, [](const CandOrder& c) { return c.side.constant != nullptr; })) {
        bool matched = false;
        for (const auto& c : orders) {
          if (c.order.Equal(0, 0)) { matched = true; break; }
        }
        const int64_t ans = matched;
        if (selection) for (const auto row : *selection) dst[row] = ans;
        else std::fill_n(dst, count, ans);
        return {Vector::Integers, reinterpret_cast<const std::byte*>(dst)};
      }
      ForRows(count, selection, [&](uint64_t row) {
        const uint64_t lr = left_side.row_at(row);
        bool matched = false;
        for (const auto& c : orders) {
          if (c.order.Equal(lr, c.side.row_at(row))) { matched = true; break; }
        }
        dst[row] = matched;
      });
      return {Vector::Integers, reinterpret_cast<const std::byte*>(dst)};
    }
    out.validity.assign((count + 7) / 8, 0);
    ForRows(count, selection, [&](uint64_t row) {
      if (!left_side.valid(row)) return;
      const uint64_t lr = left_side.row_at(row);
      bool matched = false;
      bool has_null = any_null_const;
      for (const auto& c : orders) {
        if (!c.side.valid(row)) { has_null = true; continue; }
        if (c.order.Equal(lr, c.side.row_at(row))) { matched = true; break; }
      }
      if (matched) {
        dst[row] = 1;
        bits::SetBitTo(out.validity.data(), static_cast<int64_t>(row), true);
      } else if (!has_null) {
        dst[row] = 0;
        bits::SetBitTo(out.validity.data(), static_cast<int64_t>(row), true);
      }
    });
    return {Vector::Integers, reinterpret_cast<const std::byte*>(dst), out.validity.data()};
  }

  const Vector eval_left = const_l ? operand(*expr.left) : left_vec;
  for (size_t k = 0; k < n; ++k) {
    if (!cand_evaled[k]) cand_vecs[k] = operand(*expr.fields[k]);
  }
  auto& out = scratch.slots[slot];
  out.values.assign(count, 0);
  out.validity.assign((count + 7) / 8, 0);
  out.errors.assign((count + 7) / 8, 0);
  Vector result{Vector::Integers, reinterpret_cast<const std::byte*>(out.values.data()), out.validity.data()};
  StopCheck stop(scratch.query, "comparison of nested values cancelled");
  const auto& lhs_type = expr.left->type;
  const auto rows = selection ? selection->size() : count;
  for (size_t j = 0; j < rows; ++j) {
    const auto row = selection ? (*selection)[j] : j;
    const bool p_error = eval_left.errors && bits::GetBit(eval_left.errors, row);
    const bool p_null = !p_error && !IsValid(eval_left, row);
    bool failed = false, matched = false, has_null = false;
    for (size_t k = 0; k < n; ++k) {
      const auto& c = cand_vecs[k];
      const bool c_error = c.errors && bits::GetBit(c.errors, row);
      if (p_null || (!c_error && !IsValid(c, row))) { has_null = true; continue; }
      if (p_error || c_error) { failed = true; break; }
      if (matched) continue;
      matched = CellsEqual(lhs_type, CellAt(lhs_type, eval_left, row), CellAt(expr.fields[k]->type, c, row), &stop);
    }
    if (failed) {
      bits::SetBitTo(out.errors.data(), row, true);
      result.errors = out.errors.data();
      bits::SetBitTo(out.validity.data(), row, true);
    } else if (!p_null) {
      if (matched) {
        out.values[row] = 1;
        bits::SetBitTo(out.validity.data(), row, true);
      } else {
        out.values[row] = 0;
        bits::SetBitTo(out.validity.data(), row, !has_null);
      }
    }
  }
  return result;
}

Vector EvaluateNestedSimpleCase(KernelScratch& scratch, size_t slot, const BoundExpr& expr,
                                std::span<const Column> batch, uint64_t begin, uint64_t count, Selection selection,
                                bool narrow_decimals) {
  auto* resource = scratch.slots.get_allocator().resource();
  const bool active_rows = count > 0 && (!selection || !selection->empty());
  const auto* op_const = active_rows ? TryConstantNested(scratch, expr.left) : nullptr;
  Vector op_vec = op_const ? Vector{} : Evaluate(scratch, *expr.left, batch, begin, count, selection, narrow_decimals);
  const StoredSide op_side = op_const ? StoredFromEntry(*op_const) : StoredFromVector(op_vec);
  const auto else_vec = Evaluate(scratch, *expr.otherwise, batch, begin, count, selection, narrow_decimals);
  const size_t arms = expr.fields.size() / 2;
  std::pmr::vector<Vector> vecs(expr.fields.size(), resource);
  std::pmr::vector<StoredSide> when_sides(arms, resource);
  std::pmr::vector<std::optional<NestedOrder>> orders(resource);
  orders.resize(arms);
  bool any_errors = (!op_const && op_vec.errors) || else_vec.errors;
  bool needs_op_vec = false;
  for (size_t k = 0; k < arms; ++k) {
    const auto* w_const = (active_rows && op_side.is_stored()) ? TryConstantNested(scratch, expr.fields[2 * k]) : nullptr;
    if (w_const) {
      when_sides[k] = StoredFromEntry(*w_const);
    } else {
      vecs[2 * k] = Evaluate(scratch, *expr.fields[2 * k], batch, begin, count, selection, narrow_decimals);
      any_errors = any_errors || vecs[2 * k].errors;
      if (op_side.is_stored()) when_sides[k] = StoredFromVector(vecs[2 * k]);
    }
    if (op_side.is_stored() && when_sides[k].is_stored() && !op_side.const_null && !when_sides[k].const_null) {
      orders[k].emplace(expr.left->type, op_side.source(), when_sides[k].source(), resource, scratch.query);
    } else if (!when_sides[k].is_stored()) {
      needs_op_vec = true;
    }
    vecs[2 * k + 1] = Evaluate(scratch, *expr.fields[2 * k + 1], batch, begin, count, selection, narrow_decimals);
    any_errors = any_errors || vecs[2 * k + 1].errors;
  }
  if (op_const && needs_op_vec) {
    op_vec = Evaluate(scratch, *expr.left, batch, begin, count, selection, narrow_decimals);
    any_errors = any_errors || op_vec.errors;
  }

  auto& out = scratch.slots[slot];
  const bool string = expr.type.has_byte_offsets();
  const bool decimal = expr.type.id() == TypeId::Decimal128;
  Vector result;
  if (string) {
    out.strings.assign(count, std::string_view{});
    result.strings = out.strings.data();
  } else if (decimal) {
    out.decimals.resize(count);
    result.kind = Vector::Decimal128;
    result.values = reinterpret_cast<const std::byte*>(out.decimals.data());
  } else {
    out.values.resize(count);
    result.kind = expr.type == Type::UInt64 ? Vector::UInt64 : Vector::Integers;
    result.values = reinterpret_cast<const std::byte*>(out.values.data());
  }
  if (expr.nullable) {
    out.validity.assign((count + 7) / 8, 0);
    result.validity = out.validity.data();
  }
  if (decimal || any_errors) out.errors.assign((count + 7) / 8, 0);

  StopCheck stop(scratch.query, "comparison of nested values cancelled");
  const auto& op_type = expr.left->type;
  const auto rows = selection ? selection->size() : count;
  for (size_t j = 0; j < rows; ++j) {
    const auto row = selection ? (*selection)[j] : j;
    auto error = [&](const Vector& v) { return v.errors && bits::GetBit(v.errors, row); };
    const bool op_err = !op_const && error(op_vec);
    const bool op_null = !op_err && !(op_const ? op_side.valid(row) : IsValid(op_vec, row));
    bool failed = false;
    const Vector* winner = nullptr;
    const Type* winner_type = nullptr;
    for (size_t k = 0; k < arms; ++k) {
      if (when_sides[k].is_stored()) {
        if (op_null || !when_sides[k].valid(row)) continue;
        if (op_err) { failed = true; break; }
        if (orders[k]->Equal(op_side.row_at(row), when_sides[k].row_at(row))) {
          winner = &vecs[2 * k + 1];
          winner_type = &expr.fields[2 * k + 1]->type;
          break;
        }
        continue;
      }
      const auto& w = vecs[2 * k];
      const bool w_err = error(w);
      const bool w_null = !w_err && !IsValid(w, row);
      if (op_null || w_null) continue;
      if (op_err || w_err) { failed = true; break; }
      if (CellsEqual(op_type, CellAt(op_type, op_vec, row), CellAt(expr.fields[2 * k]->type, w, row), &stop)) {
        winner = &vecs[2 * k + 1];
        winner_type = &expr.fields[2 * k + 1]->type;
        break;
      }
    }
    if (!failed && !winner) {
      winner = &else_vec;
      winner_type = &expr.otherwise->type;
    }
    bool valid = false;
    if (!failed) {
      if (error(*winner)) {
        failed = true;
      } else if (IsValid(*winner, row)) {
        valid = true;
        if (string) {
          out.strings[row] = *ReadString(*winner, row);
        } else if (decimal) {
          const auto value = ReadLane(*winner, row);
          if (value == 0 || winner_type->scale() == expr.type.scale()) out.decimals[row] = value;
          else failed = !ConvertNumeric(value, *winner_type, expr.type, out.decimals[row]);
        } else {
          out.values[row] = static_cast<int64_t>(ReadLane(*winner, row));
        }
      }
    }
    if (failed) {
      bits::SetBitTo(out.errors.data(), row, true);
      result.errors = out.errors.data();
    }
    if (result.validity) bits::SetBitTo(out.validity.data(), row, valid || failed);
  }
  return result;
}
}  // namespace quixote::detail
