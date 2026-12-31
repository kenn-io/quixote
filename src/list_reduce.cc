// SPDX-License-Identifier: MIT
#include "list_reduce.h"

#include "decimal.h"
#include "kernels_ext.h"
#include "kernels_visit.h"
#include "list_elements.h"
#include "nested.h"
#include "nested_copy.h"
#include "utf8.h"

#include <algorithm>
#include <limits>
#include <utility>

namespace quixote::detail {
namespace {
// How many elements are done between two looks at whether the query is cancelled. One list can have billions of them.
constexpr uint64_t kBlock = 1 << 16;
// The elements of a list: `size` from `first` on, in the vector that all lists of a batch share.
struct Run {
  uint64_t first = 0, size = 0;
};

// The lists of a batch, with all of their elements in one vector.
class FlatLists {
 public:
  FlatLists(KernelScratch& scratch, const BoundExpr& expr, const Vector& lists, uint64_t count, Selection selection)
      : runs(count, scratch.slots.get_allocator().resource()), type_(expr.type), item_(type_.value_field().type), lists_(lists),
        count_(count), selection_(selection) {
    if (!lists.nested_rows) ReadColumn();
    else if (!ReadPlaces()) Gather(scratch, expr);
  }
  Vector elements;
  std::pmr::vector<Run> runs;  // for each row, and empty where it has no list

  bool Failed(uint64_t row) const { return lists_.errors && bits::GetBit(lists_.errors, row); }
  bool Has(uint64_t row) const { return !Failed(row) && IsValid(lists_, row); }
  template <class Fn>
  void ForRows(const Fn& fn) const {
    if (selection_) for (const uint64_t row : *selection_) fn(row);
    else for (uint64_t row = 0; row < count_; ++row) fn(row);
  }

 private:
  template <class Fn>
  void ForLists(const Fn& fn) const { ForRows([&](uint64_t row) { if (Has(row)) fn(row); }); }

  void ReadColumn() {
    const auto& column = *lists_.nested_column;
    elements = ColumnVector(item_, column.children->columns.front());
    const auto read = [&]<class Offset>() {
      const auto* ends = column.offsets.data();
      ForLists([&](uint64_t row) {
        const auto first = static_cast<uint64_t>(LoadOffset<Offset>(ends, lists_.offset + row));
        runs[row] = {first, static_cast<uint64_t>(LoadOffset<Offset>(ends, lists_.offset + row + 1)) - first};
      });
    };
    if (column.offset_width == 8) read.template operator()<int64_t>();
    else read.template operator()<int32_t>();
  }

  // For lists that are places in one column or in one vector. False if some are not, as those that a group has collected.
  bool ReadPlaces() {
    const NestedRow* one = nullptr;
    uint64_t shift = 0;
    bool same = true;
    ForLists([&](uint64_t row) {
      const auto& list = lists_.nested_rows[row];
      const auto size = same ? ListSize(list) : 0;
      if (!size) return;
      if (!one) {
        one = &list;
        if (!list.encoded.empty() || list.across || (list.packed_fields && list.map_projection)) return void(same = false);
        const auto* const values = list.packed_fields ? nullptr : &list.column->children->columns.front();
        if (!values) elements = list.packed_fields[0];
        else if (!list.map_projection) elements = ColumnVector(item_, *values);
        else {  // the keys or the values of maps, a field of their entries
          elements = ColumnVector(item_, values->children->columns[list.map_projection->op == Op::MapValues]);
          shift = values->offset;
        }
      }
      same = list.encoded.empty() && !list.across && list.column == one->column && list.packed_fields == one->packed_fields &&
             list.map_projection == one->map_projection;
      if (!same) return;
      const bool counted = list.packed_fields || list.slice;
      runs[row] = {shift + (counted ? list.row : static_cast<uint64_t>(StringOffset(*list.column, list.column->offset + list.row))), size};
    });
    return same;
  }

  // Puts the elements of all lists into one vector.
  void Gather(KernelScratch& scratch, const BoundExpr& expr) {
    uint64_t total = 0;
    ForLists([&](uint64_t row) {
      runs[row] = {total, ListSize(lists_.nested_rows[row])};
      total += runs[row].size;
    });
    const auto slot = scratch.next++;
    while (slot >= scratch.slots.size()) scratch.slots.emplace_back(scratch.slots.get_allocator().resource());
    auto& store = scratch.slots[slot];
    if (store.keeps) store.keeps.reset();
    store.validity.assign((total + 7) / 8, 0xff);
    if (item_.is_nested()) {
      auto* resource = scratch.slots.get_allocator().resource();
      if (!store.nested) store.nested = std::allocate_shared<NestedScratch>(std::pmr::polymorphic_allocator<NestedScratch>(resource), resource);
      store.nested->rows.resize(total);
    }
    Elements all(item_, total, item_.is_nested() ? store.nested->rows.data() : nullptr, store.validity.data(), store);
    StopCheck stop(scratch.query, "a function over lists cancelled");
    if (expr.op == Op::ListPack && !item_.is_nested()) {
      // All of these lists point to the same vectors, one for each element.
      const Vector* parts = nullptr;
      ForLists([&](uint64_t row) { parts = lists_.nested_rows[row].packed_fields; });
      for (size_t i = 0; parts && i < expr.fields.size(); ++i) {
        stop.Add(count_ * sizeof(int64_t));
        all.Copy(parts[i], [&](const auto& copy) { ForLists([&](uint64_t row) { copy(runs[row].first + i, row, 1); }); });
      }
    } else ForLists([&](uint64_t row) {
      const auto run = runs[row];
      for (uint64_t i = 0; i < run.size; ++i) {
        if (i % kBlock == 0) stop.Add(std::min(kBlock, run.size - i) * sizeof(int64_t));
        all.Set(run.first + i, ChildAt(type_, lists_.nested_rows[row], i));
      }
    });
    elements = all.vector();
  }

  const Type& type_;
  const Type& item_;
  const Vector& lists_;
  const uint64_t count_;
  const Selection selection_;
};

// Calls fn(read), where read(i) is a number as its type has it: a double, an integer of 64 bits, or an Int128 for a decimal.
template <class Fn>
void VisitNumbers(const Type& type, const Vector& values, const Fn& fn) {
  const auto stored = [&]<class Stored, class Number>(Stored, Number) {
    fn([data = values.values + values.offset * sizeof(Stored)](uint64_t i) {
      Stored value;
      std::memcpy(&value, data + i * sizeof(Stored), sizeof(Stored));
      return static_cast<Number>(value);
    });
  };
  if (type.id() == TypeId::Decimal128) return VisitDecimals(values, fn);
  if (type.is_floating()) {
    if (type == Type::Float64 && values.kind == Vector::Integers) return stored(double{}, double{});
    if (type == Type::Float32 && values.kind == Vector::Integers32) return stored(float{}, double{});
    return fn([&](uint64_t i) { return FloatValue(ReadLane(values, i), type); });
  }
  if (type == Type::UInt64) {
    if (values.kind == Vector::UInt64) return stored(uint64_t{}, uint64_t{});
    return fn([&](uint64_t i) { return static_cast<uint64_t>(ReadLane(values, i)); });
  }
  if (values.kind == Vector::Integers) return stored(int64_t{}, int64_t{});
  if (values.kind == Vector::Integers32) return stored(int32_t{}, int64_t{});
  fn([&](uint64_t i) { return static_cast<int64_t>(ReadLane(values, i)); });
}

// Finds the value of each list and stores it in a slot.
class ListReduction {
 public:
  ListReduction(const BoundExpr& expr, const FlatLists& lists, KernelScratch::Slot& out, const QueryState* query)
      : expr_(expr), op_(static_cast<Op>(expr.value)), item_(expr.left->type.value_field().type), lists_(lists), elements_(lists.elements),
        out_(out), stop_(query, "a function over lists cancelled") {}

  void Compute() {
    switch (op_) {
      case Op::Count: return ForLists([&](uint64_t row, auto run) { SetNumber(row, static_cast<int64_t>(CountValid(run))); });
      case Op::StringAgg: return Join();
      case Op::Sum: case Op::Avg: return VisitNumbers(item_, elements_, [&](const auto& read) { Total(read); });
      case Op::Min: return Extreme<false>();
      case Op::Max: return Extreme<true>();
      default: return ForLists([&](uint64_t row, auto run) { Take(row, FirstValid(run)); });
    }
  }
  bool failed() const { return failed_; }

 private:
  template <class Fn>
  void ForLists(const Fn& fn) {
    lists_.ForRows([&](uint64_t row) {
      if (lists_.Has(row)) fn(row, lists_.runs[row]);
      else if (lists_.Failed(row)) Fail(row);
    });
  }
  // Calls fn(i, valid) for the elements of a list, from the first to the last.
  template <class Fn>
  void ForElements(Run run, const Fn& fn) {
    const auto each = [&](const auto& valid) {
      for (auto i = run.first; run.size;) {
        const auto end = i + std::min(kBlock, run.size);
        run.size -= end - i;
        stop_.Add((end - i) * sizeof(int64_t));
        for (; i < end; ++i) fn(i, valid(i));
      }
    };
    if (!elements_.validity) return each([](uint64_t) { return std::true_type{}; });
    each([bits = elements_.validity, offset = elements_.offset](uint64_t i) { return bits::GetBit(bits, offset + i); });
  }
  uint64_t CountValid(Run run) {
    const auto* const bits = elements_.validity;
    if (!bits) return run.size;
    stop_.Add(run.size / 8);  // A billion of them take some milliseconds.
    uint64_t valid = 0, i = elements_.offset + run.first;
    const auto end = i + run.size;
    for (; i < end && i % 8; ++i) valid += bits::GetBit(bits, i);
    for (; i + 64 <= end; i += 64) {
      uint64_t word;
      std::memcpy(&word, bits + i / 8, sizeof(word));
      valid += std::popcount(word);
    }
    for (; i < end; ++i) valid += bits::GetBit(bits, i);
    return valid;
  }
  static constexpr uint64_t kNone = UINT64_MAX;
  uint64_t FirstValid(Run run) {
    for (uint64_t i = 0; i < run.size; ++i) {
      if (i % kBlock == 0) stop_.Add(std::min(kBlock, run.size - i));
      if (IsValid(elements_, run.first + i)) return run.first + i;
    }
    return kNone;
  }

  template <class Read>
  void Total(const Read& read) {
    using Number = decltype(read(0));
    ForLists([&](uint64_t row, auto run) {
      uint64_t valid = 0;
      const auto add = [&](auto& total) {
        ForElements(run, [&](uint64_t i, bool is) {
          total += is ? read(i) : Number{};
          valid += is;
        });
      };
      if constexpr (std::is_same_v<Number, double>) {
        // From the first element to the last, so that the same list has the same sum each time.
        double total = 0;
        add(total);
        if (valid) SetFloat(row, op_ == Op::Avg ? total / static_cast<double>(valid) : total);
      } else {
        DecimalSum total;
        if constexpr (std::is_same_v<Number, Int128>) {
          ForElements(run, [&](uint64_t i, bool is) {
            if (is) total.Add(read(i));
            valid += is;
          });
        } else {
          Int128 narrow = 0;
          add(narrow);
          total.Add(narrow);
        }
        if (!valid) return;
        // The sum and the average of lengths of time are lengths too.
        const bool lengths = item_.is_duration();
        if (op_ == Op::Avg) return lengths ? SetNumber(row, total.WholeAverage(valid)) : SetFloat(row, total.Average(valid, item_.scale()));
        if (Int128 sum; total.Get(lengths ? Type(Type::Int64) : expr_.type, sum)) SetNumber(row, sum);
        else Fail(row);
      }
    });
  }

  template <bool greatest>
  void Extreme() {
    if (item_.is_nested()) return ForLists([&](uint64_t row, auto run) {
      Take(row, Best<greatest>(run, [&](uint64_t i) { return CellAt(item_, elements_, i); },
                               [&](const CellValue& a, const CellValue& b) { return CompareCells(item_, a, b, &stop_); }));
    });
    if (item_.has_byte_offsets()) return ForLists([&](uint64_t row, auto run) {
      Take(row, Best<greatest>(run, [&](uint64_t i) { return *ReadString(elements_, i); }, [&](std::string_view a, std::string_view b) {
        stop_.Add(std::min(a.size(), b.size()));
        return a.compare(b);
      }));
    });
    VisitNumbers(item_, elements_, [&](const auto& read) {
      using Number = decltype(read(0));
      ForLists([&](uint64_t row, auto run) {
        // What a NULL counts as. A NaN is the greatest number.
        constexpr auto kLast = [] {
          if constexpr (std::is_same_v<Number, double>)
            return greatest ? -std::numeric_limits<double>::infinity() : std::numeric_limits<double>::quiet_NaN();
          else if constexpr (std::is_same_v<Number, Int128>) return greatest ? kInt128Min : kInt128Max;
          else return greatest ? std::numeric_limits<Number>::min() : std::numeric_limits<Number>::max();
        }();
        auto best = kLast;
        uint64_t valid = 0;
        ForElements(run, [&](uint64_t i, bool is) {
          const auto value = is ? read(i) : kLast;
          // Only a NaN is not equal to itself.
          const bool better = greatest ? (value > best) | (value != value) : (value < best) | (best != best);
          best = better ? value : best;
          valid += is;
        });
        if (!valid) return;
        if constexpr (std::is_same_v<Number, double>) SetFloat(row, best);
        else SetNumber(row, best);
      });
    });
  }
  // The place of the first of the least or greatest elements.
  template <bool greatest, class Read, class Order>
  uint64_t Best(Run run, const Read& read, const Order& order) {
    auto best = kNone;
    decltype(read(0)) of_best{};
    ForElements(run, [&](uint64_t i, bool is) {
      if (!is) return;
      auto value = read(i);
      if (best != kNone && (greatest ? order(value, of_best) <= 0 : order(value, of_best) >= 0)) return;
      best = i;
      of_best = std::move(value);
    });
    return best;
  }

  void Join() {
    const std::string_view separator = expr_.text;
    const uint64_t most = expr_.type.offset_width() == 8 ? INT64_MAX : INT32_MAX;
    ForLists([&](uint64_t row, auto run) {
      uint64_t bytes = 0, valid = 0;
      ForElements(run, [&](uint64_t i, bool is) {
        if (is && bytes <= most) bytes += ReadString(elements_, i)->size() + (valid++ ? separator.size() : 0);
      });
      if (!valid) {
        if (expr_.length && !run.size) SetValid(row);
        return;
      }
      if (bytes > most) return Fail(row);
      SetValid(row);
      if (!bytes) return;
      char* const text = out_.built.Allocate(bytes);
      char* to = text;
      bool follows = false;
      ForElements(run, [&](uint64_t i, bool is) {
        if (!is) return;
        if (std::exchange(follows, true)) to = std::ranges::copy(separator, to).out;
        to = std::ranges::copy(*ReadString(elements_, i), to).out;
      });
      out_.strings[row] = {text, bytes};
    });
  }

  void SetValid(uint64_t row) { bits::SetBitTo(out_.validity.data(), static_cast<int64_t>(row), true); }
  void SetFloat(uint64_t row, double value) {
    SetNumber(row, expr_.type == Type::Float32 ? std::bit_cast<int32_t>(static_cast<float>(value)) : std::bit_cast<int64_t>(value));
  }
  template <class Number>
  void SetNumber(uint64_t row, Number value) {
    SetValid(row);
    if (expr_.type.id() == TypeId::Decimal128) out_.decimals[row] = value;
    else out_.values[row] = static_cast<int64_t>(value);
  }
  // Hands on an element.
  void Take(uint64_t row, uint64_t place) {
    if (place == kNone) return;
    if (item_.is_nested()) {
      out_.nested->rows[row] = CellAt(item_, elements_, place).nested;
      SetValid(row);
    } else if (item_.has_byte_offsets()) {
      out_.strings[row] = *ReadString(elements_, place);
      SetValid(row);
    } else SetNumber(row, ReadLane(elements_, place));
  }
  void Fail(uint64_t row) {
    SetValid(row);
    bits::SetBitTo(out_.errors.data(), static_cast<int64_t>(row), failed_ = true);
  }

  const BoundExpr& expr_;
  const Op op_;
  const Type& item_;
  const FlatLists& lists_;
  const Vector& elements_;
  KernelScratch::Slot& out_;
  StopCheck stop_;
  bool failed_ = false;
};
}  // namespace

Vector ReduceLists(KernelScratch& scratch, size_t slot, const BoundExpr& expr, std::span<const Column> batch, uint64_t begin,
                   uint64_t count, Selection selection) {
  const auto values = Evaluate(scratch, *expr.left, batch, begin, count, selection);
  const FlatLists lists(scratch, *expr.left, values, count, selection);
  auto& out = scratch.slots[slot];
  out.validity.assign((count + 7) / 8, 0);
  out.errors.assign((count + 7) / 8, 0);
  Vector result{.validity = out.validity.data()};
  if (expr.type.is_nested()) {
    if (!out.nested) {
      auto* resource = scratch.slots.get_allocator().resource();
      out.nested = std::allocate_shared<NestedScratch>(std::pmr::polymorphic_allocator<NestedScratch>(resource), resource);
    }
    out.nested->rows.assign(count, {});
    result.nested_rows = out.nested->rows.data();
  } else if (expr.type.has_byte_offsets()) {
    out.ResetBuilt();
    out.strings.assign(count, {});
    result.strings = out.strings.data();
  } else if (expr.type.id() == TypeId::Decimal128) {
    out.decimals.assign(count, 0);
    result.kind = Vector::Decimal128;
    result.values = reinterpret_cast<const std::byte*>(out.decimals.data());
  } else {
    out.values.assign(count, 0);
    result.kind = expr.type == Type::UInt64 ? Vector::UInt64 : Vector::Integers;
    result.values = reinterpret_cast<const std::byte*>(out.values.data());
  }
  ListReduction reduction(expr, lists, out, scratch.query);
  reduction.Compute();
  if (reduction.failed()) result.errors = out.errors.data();
  return result;
}
}  // namespace quixote::detail
