// SPDX-License-Identifier: MIT
#include "list_search.h"

#include "decimal.h"
#include "kernels_ext.h"
#include "kernels_visit.h"
#include "nested.h"
#include "nested_copy.h"
#include "utf8.h"

namespace quixote::detail {
namespace {
// What a row found in its list, up to the first element that fits. The places count from 0.
struct Found {
  uint64_t size = 0;
  bool given = false;               // whether the value is one, and not NULL
  int64_t match = -1, null = -1;
};
constexpr int64_t kNull = -1;

int64_t ResultOf(Op op, const Found& found) {
  if (op == Op::ListPosition) {
    const auto place = found.given ? found.match : found.null;
    return place < 0 ? kNull : place + 1;
  }
  if (!found.size) return 0;
  return found.match >= 0 ? 1 : !found.given || found.null >= 0 ? kNull : 0;
}

int64_t OrderBit(int order) { return order < 0 ? ExprAccess::kBefore : order > 0 ? ExprAccess::kAfter : ExprAccess::kSame; }

// `store(row, found, failed)` takes what each row finds.
class ListSearch {
 public:
  ListSearch(const BoundExpr& expr, const Vector& lists, const Vector& values, uint64_t count, Selection selection, const QueryState* query)
      : type_(expr.left->type), item_(type_.value_field().type), value_type_(expr.right->type), lists_(lists), values_(values),
        count_(count), selection_(selection), scales_differ_(item_.id() == TypeId::Decimal128 && item_.scale() != value_type_.scale()),
        orders_(expr.op == Op::ListAny ? expr.value : int64_t{ExprAccess::kSame}), stop_(query, "search in lists cancelled") {}

  // The lists of a column, whose elements lie together.
  bool IsStored() const {
    return !item_.is_nested() && lists_.nested_column && !lists_.nested_rows && !lists_.packed_fields && !lists_.errors && !values_.errors &&
           lists_.nested_column->children->length;
  }
  template <class Store>
  void Stored(const Store& store) {
    const auto elements = ColumnVector(item_, lists_.nested_column->children->columns.front());
    if (item_.has_byte_offsets())
      return Compare(elements, store, [&](uint64_t row) { return *ReadString(values_, row); },
                     [&](std::string_view value, uint64_t place) {
                       const auto element = *ReadString(elements, place);
                       stop_.Add(std::min(value.size(), element.size()));
                       return value.compare(element);
                     });
    VisitTypedValues(item_, elements, [&](const auto& read) {
      // Numbers without a sign lie in the same 64 bits as those with one.
      using Value = decltype(read(0));
      const auto numbers = [&]<class Number>(Number) {
        Compare(elements, store, [&](uint64_t row) { return static_cast<Number>(ReadLane(values_, row)); }, [&](const Number& value, uint64_t place) {
          const auto element = static_cast<Number>(read(place));
          return (value > element) - (value < element);
        });
      };
      if (item_.is_floating())
        Compare(elements, store, [&](uint64_t row) { return FloatValue(ReadLane(values_, row), item_); },
                [&](double value, uint64_t place) { return FloatCompare(value, FloatValue(read(place), item_)); });
      else if (scales_differ_)
        Compare(elements, store, [&](uint64_t row) { return ReadLane(values_, row); }, [&](Int128 value, uint64_t place) { return OrderDecimal(value, read(place)); });
      else if (item_ == Type::UInt64) numbers(uint64_t{});
      else numbers(Value{});
    });
  }
  // Lists of any kind, one element after the other.
  template <class Store>
  void Any(const Store& store) {
    ForRows([&](uint64_t row) {
      const auto error = [&](const Vector& v) { return v.errors && bits::GetBit(v.errors, row); };
      Found found;
      if (error(lists_)) return store(row, found, true);
      if (!IsValid(lists_, row)) return store(row, found, false);
      const auto list = CellAt(type_, lists_, row).nested;
      found.size = ListSize(list);
      if (found.size && error(values_)) return store(row, found, true);
      found.given = found.size && IsValid(values_, row);
      const auto value = found.given ? CellAt(value_type_, values_, row) : CellValue{};
      Scan(found, [&](uint64_t i) { return ChildAt(type_, list, i); }, [](const CellValue& element) { return element.valid; },
           [&](const CellValue& element) {
             return scales_differ_ ? OrderDecimal(value.number, element.number) : CompareCells(item_, value, element, &stop_);
           });
      store(row, found, false);
    });
  }

 private:
  template <class Fn>
  void ForRows(const Fn& fn) const {
    if (selection_) for (const uint64_t row : *selection_) fn(row);
    else for (uint64_t row = 0; row < count_; ++row) fn(row);
  }
  int OrderDecimal(Int128 value, Int128 element) const { return CompareDecimal(value, value_type_.scale(), element, item_.scale()); }
  // Fills in `match` and `null`.
  template <class At, class Valid, class Order>
  void Scan(Found& found, const At& at, const Valid& valid, const Order& order) {
    constexpr uint64_t kBlock = 1 << 16;
    for (uint64_t i = 0; i < found.size; ++i) {
      // One list can have billions of elements, also if all are NULL.
      if (i % kBlock == 0) stop_.Add(std::min(kBlock, found.size - i) * sizeof(int64_t));
      const auto element = at(i);
      if (!valid(element)) {
        if (found.null < 0) found.null = static_cast<int64_t>(i);
        if (!found.given) return;
      } else if (found.given && (OrderBit(order(element)) & orders_)) {
        found.match = static_cast<int64_t>(i);
        return;
      }
    }
  }
  template <class Store, class Prepare, class Order>
  void Compare(const Vector& elements, const Store& store, const Prepare& prepare, const Order& order) {
    const auto look = [&]<class Offset>() {
      const auto* ends = lists_.nested_column->offsets.data();
      ForRows([&](uint64_t row) {
        Found found;
        if (IsValid(lists_, row)) {
          const auto first = static_cast<uint64_t>(LoadOffset<Offset>(ends, lists_.offset + row));
          found.size = static_cast<uint64_t>(LoadOffset<Offset>(ends, lists_.offset + row + 1)) - first;
          found.given = IsValid(values_, row);
          const auto value = found.given ? prepare(row) : decltype(prepare(row)){};
          Scan(found, [&](uint64_t i) { return first + i; }, [&](uint64_t place) { return IsValid(elements, place); }, [&](uint64_t place) { return order(value, place); });
        }
        store(row, found, false);
      });
    };
    if (lists_.nested_column->offset_width == 8) look.template operator()<int64_t>();
    else look.template operator()<int32_t>();
  }

  const Type& type_;
  const Type& item_;
  const Type& value_type_;
  const Vector &lists_, &values_;
  const uint64_t count_;
  const Selection selection_;
  const bool scales_differ_;  // decimals that are compared without a common type, which could need more than 38 digits
  const int64_t orders_;
  StopCheck stop_;
};
}  // namespace

Vector SearchLists(KernelScratch& scratch, size_t slot, const BoundExpr& expr, std::span<const Column> batch, uint64_t begin,
                   uint64_t count, Selection selection) {
  const auto lists = Evaluate(scratch, *expr.left, batch, begin, count, selection);
  const auto values = Evaluate(scratch, *expr.right, batch, begin, count, selection);
  auto& out = scratch.slots[slot];
  out.values.resize(count);
  out.validity.assign((count + 7) / 8, 0);
  out.errors.assign((count + 7) / 8, 0);
  Vector result{.kind = Vector::Integers, .values = reinterpret_cast<const std::byte*>(out.values.data()), .validity = out.validity.data()};
  const auto store = [&](uint64_t row, const Found& found, bool failed) {
    const auto value = failed ? 0 : ResultOf(expr.op, found);
    out.values[row] = std::max<int64_t>(value, 0);
    out.validity[row / 8] |= static_cast<uint8_t>((value != kNull) << row % 8);
    if (!failed) return;
    bits::SetBitTo(out.errors.data(), row, true);
    result.errors = out.errors.data();
  };
  ListSearch search(expr, lists, values, count, selection, scratch.query);
  if (search.IsStored()) search.Stored(store);
  else search.Any(store);
  return result;
}
}  // namespace quixote::detail
