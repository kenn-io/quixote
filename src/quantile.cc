// SPDX-License-Identifier: MIT
#include "quantile.h"
#include "kernels_output.h"
#include "runtime.h"
#include "sort.h"
#include "temporal.h"

#include <algorithm>
#include <array>
#include <bit>
#include <charconv>
#include <cmath>
#include <span>

namespace quixote {
namespace {
Expr MakeQuantile(detail::Op op, Expr value, double fraction, int64_t flags) {
  if (!(fraction >= 0 && fraction <= 1)) throw EngineError(ErrorCode::Invalid, "a quantile must lie between 0 and 1");
  const detail::ExactFraction exact(fraction);
  return detail::ExprAccess::Quantile(std::move(value), op, exact.numerator, exact.scale, flags);
}
}  // namespace

Expr Expr::Median() const {
  return MakeQuantile(detail::Op::QuantileCont, *this, 0.5, detail::QuantileFlags::kMedian);
}
Expr Expr::QuantileCont(double fraction) const { return MakeQuantile(detail::Op::QuantileCont, *this, fraction, 0); }
Expr Expr::QuantileDisc(double fraction) const { return MakeQuantile(detail::Op::QuantileDisc, *this, fraction, 0); }

Expr detail::ExprAccess::Quantile(Expr value, Op op, Int128 numerator, int scale, int64_t flags) {
  ExprNode node{op, {}, flags, Type::Int64, value.node_};
  node.decimal = numerator;
  node.length = scale;
  return Make(std::move(node));
}
}  // namespace quixote

namespace quixote::detail {
namespace {
struct Division {
  UInt128 quotient, rest;
};
// a * b / c, though the product can need 256 bits. The quotient must fit in 128, and c in 127.
Division MultiplyDivide(UInt128 a, UInt128 b, UInt128 c) {
  if (UInt128 product; !__builtin_mul_overflow(a, b, &product)) return {product / c, product % c};
  // Long multiplication by the bits of b that divides as it goes.
  const auto whole = a / c, part = a % c;
  Division result{0, 0};
  const auto add = [&](UInt128 quotient, UInt128 rest) {
    result.quotient += quotient;
    result.rest += rest;
    if (result.rest >= c) result.rest -= c, ++result.quotient;
  };
  for (int bit = 127; bit >= 0; --bit) {
    add(result.quotient, result.rest);
    if (b >> bit & 1) add(whole, part);
  }
  return result;
}
}  // namespace

ExactFraction::ExactFraction(double fraction) {
  if (fraction < 1e-38) fraction = 0;
  std::array<char, 64> text;
  const auto end = std::to_chars(text.data(), text.data() + text.size(), fraction, std::chars_format::fixed).ptr;
  // A decimal holds 38 places, which follow "0." here.
  const auto exact = ParseDecimal({text.data(), std::min(static_cast<size_t>(end - text.data()), size_t{40})});
  numerator = exact.value;
  scale = exact.type.scale();
}

std::optional<Type> InterpolatedType(const Type& input, int64_t flags) {
  if (input.integer_bits() || (flags & QuantileFlags::kWhole && input.id() == TypeId::Decimal128 && input.scale() == 0)) return Type::Float64;
  if (input.is_date()) return Type::TimestampUs();
  if (input.is_floating() || input.is_time() || input.id() == TypeId::Decimal128 || input.id() == TypeId::Timestamp)
    return input;
  return {};
}

QuantilePosition LocateQuantile(const BoundExpr& quantile, uint64_t count) {
  const bool discrete = quantile.op == Op::QuantileDisc;
  if (quantile.value & QuantileFlags::kMedian) {
    const auto lower = (count - 1) / 2, upper = discrete ? lower : count / 2;
    return {lower, upper, upper - lower, 2};
  }
  const Int128 whole = DecimalPower(static_cast<int>(quantile.length));
  const auto place = MultiplyDivide(static_cast<UInt128>(quantile.decimal), discrete ? count : count - 1,
                                    static_cast<UInt128>(whole));
  auto lower = static_cast<uint64_t>(place.quotient);
  auto part = static_cast<Int128>(place.rest);
  if (discrete) {
    // The first value with at least this share of the values at or before it.
    if (!part && lower) --lower;
    part = 0;
  }
  lower = std::min(lower, count - 1);
  uint64_t upper = part ? lower + 1 : lower;
  if (quantile.value & QuantileFlags::kDescending) {
    lower = count - 1 - lower;
    upper = count - 1 - upper;
  }
  return {lower, upper, part, whole};
}

Int128 Interpolate(const BoundExpr& quantile, const Type& input, const QuantilePosition& position, Int128 lower, Int128 upper) {
  const auto output = quantile.type;
  if (output.is_floating()) {
    // One minus a rounded share could lose a small weight, which matters next to a large value.
    const auto share = [&](Int128 part) { return static_cast<double>(part) / static_cast<double>(position.whole); };
    const auto number = [&](Int128 lane) {
      return input.is_floating() ? FloatValue(lane, input) : static_cast<double>(lane);
    };
    double value = number(lower);
    if (position.part) {
      const auto [least, most] = std::minmax({value, number(upper)});
      value = value * share(position.whole - position.part) + number(upper) * share(position.part);
      // The rounded shares can add up to a little more than one.
      if (std::isfinite(least) && std::isfinite(most)) value = std::clamp(value, least, most);
    }
    return output == Type::Float32 ? Int128(std::bit_cast<int32_t>(static_cast<float>(value)))
                                   : Int128(std::bit_cast<int64_t>(value));
  }
  if (input.is_date()) {
    const Int128 micros = input == Type::Date32 ? 86'400'000'000 : 1000;
    lower *= micros;
    upper *= micros;
  }
  // A date can lie outside of the timestamps.
  const auto checked = [&](Int128 value) {
    if (input.is_date() && (value < INT64_MIN || value > INT64_MAX))
      throw EngineError(ErrorCode::Invalid, "date out of range for a timestamp");
    return value;
  };
  if (!position.part) return checked(lower);
  // Exact, then rounded toward zero to a value of the type. The distance fits 128 bits without its sign.
  const bool up = upper > lower;
  const auto distance = up ? static_cast<UInt128>(upper) - static_cast<UInt128>(lower)
                           : static_cast<UInt128>(lower) - static_cast<UInt128>(upper);
  const auto [steps, rest] = MultiplyDivide(distance, static_cast<UInt128>(position.part),
                                            static_cast<UInt128>(position.whole));
  const bool between = rest != 0;
  const auto start = static_cast<UInt128>(lower);
  const auto floor = static_cast<Int128>(up ? start + steps : start - steps - between);
  return checked(floor + (between && floor < 0));
}

namespace {
// NaN is the greatest number.
struct Precedes {
  template <class T>
  bool operator()(const T& a, const T& b) const {
    if constexpr (std::is_floating_point_v<T>) return !std::isnan(a) && (std::isnan(b) || a < b);
    else return a < b;
  }
};

// The sample suggests an interval. Count over the whole group to prove that both
// positions are inside and to find their exact ranks there. On a miss or if the
// interval holds too many values, the caller selects from the original bytes.
template <class T>
bool Narrow(std::string_view bytes, QuantilePosition& position, std::pmr::vector<T>& values,
            CancelCheck& check, size_t sample_rows) {
  const auto rows = bytes.size() / sizeof(T);
  const auto read = [&](size_t i) {
    T value;
    std::memcpy(&value, bytes.data() + i * sizeof(T), sizeof(T));
    return value;
  };
  // For 4,096 samples we expect to keep about 1/16 of the rows. Allow twice that
  // and one copy of each bound. The sample uses the same storage as the candidates.
  values.resize(rows / 8 + 2);
  const auto sample = std::span(values).first(sample_rows);
  const double stride = double(rows) / double(sample_rows);
  for (size_t i = 0; i < sample_rows; ++i) sample[i] = read(SampledRow(i, stride));
  // Four standard deviations at the median. Near either end the sample minimum or
  // maximum can easily miss the answer, so leave that end open.
  const double center = double(position.lower) / stride;
  const double margin = std::min(double(sample_rows) / 4, 2 * std::sqrt(double(sample_rows)));
  const auto bound = [&](double place) -> std::optional<T> {
    if (place < 0 || place >= double(sample_rows)) return {};
    const auto at = sample.begin() + static_cast<ptrdiff_t>(place);
    std::nth_element(sample.begin(), at, sample.end(), Precedes{});
    return *at;
  };
  const auto low = bound(center - margin), high = bound(center + margin);
  const auto key = [](T x) {
    if constexpr (std::is_floating_point_v<T>) return FloatWord(x);
    else return x;
  };
  const auto low_key = key(low.value_or(T{})), high_key = key(high.value_or(T{}));

  // Keep each bound just once, even if the whole group has that value.
  const size_t first = low.has_value();
  size_t below = 0, through_low = 0, above = 0, next = first;
  for (size_t i = 0; i < rows;) {
    check.Now();
    const size_t end = i + std::min({rows - i, values.size() - next, size_t{4096}});
    const auto take = [&](size_t row) {
      const T x = read(row);
      const auto k = key(x);
      const size_t left = low && k <= low_key, right = high && k >= high_key;
      below += k < low_key;
      through_low += left;
      above += k > high_key;
      // Advance only for an interior value, without branching on which side it falls.
      values[next] = x;
      next += !(left | right);
    };
    for (; i + 1 < end; i += 2) {
      take(i);
      take(i + 1);
    }
    if (i < end) take(i++);
    if (next == values.size()) return false;
  }
  if (low && std::min(position.lower, position.upper) < below) return false;
  if (high && std::max(position.lower, position.upper) >= rows - above) return false;
  if (low) values[0] = *low;
  if (high) values[next] = *high;
  values.resize(next + high.has_value());
  // Ranks tied at a bound map to its single copy. Interior ranks start at first.
  const auto rank = [&](size_t i) { return i < through_low ? 0 : std::min(i - through_low + first, next); };
  position.lower = rank(position.lower);
  position.upper = rank(position.upper);
  return true;
}

// The positions are either the same or neighbors, in either order.
template <class T, class Less>
QuantilePosition SelectAt(QuantilePosition position, std::pmr::vector<T>& values, Less precedes) {
  const auto [first, second] = std::minmax(position.lower, position.upper);
  const auto low = values.begin() + static_cast<ptrdiff_t>(first);
  std::nth_element(values.begin(), low, values.end(), precedes);
  // The next value is the smallest of those that follow.
  if (second != first) std::iter_swap(low + 1, std::min_element(low + 1, values.end(), precedes));
  return position;
}

struct CheckedPrecedes {
  CancelCheck& check;
  template <class T>
  bool operator()(const T& a, const T& b) const {
    check();
    return Precedes{}(a, b);
  }
};

// Only a large group is worth watching for cancellation at every comparison.
template <class T>
void SortDistinct(std::pmr::vector<T>& values, CancelCheck& check) {
  const auto sort = [&](auto precedes) {
    std::sort(values.begin(), values.end(), precedes);
    const auto equal = [&](const T& a, const T& b) { return !precedes(a, b) && !precedes(b, a); };
    values.erase(std::unique(values.begin(), values.end(), equal), values.end());
  };
  if (values.size() <= 1 << 16) sort(Precedes{});
  else sort(CheckedPrecedes{check});
}

template <class T>
QuantilePosition Select(const BoundExpr& quantile, std::pmr::vector<T>& values, CancelCheck& check) {
  if (quantile.value & QuantileFlags::kDistinct) {
    SortDistinct(values, check);
    return LocateQuantile(quantile, values.size());
  }
  const auto position = LocateQuantile(quantile, values.size());
  if (values.size() <= 1 << 16) return SelectAt(position, values, Precedes{});
  return SelectAt(position, values, CheckedPrecedes{check});
}

bool UseSample(const BoundExpr& quantile, size_t rows, size_t sample_rows) {
  return sample_rows >= 2 && rows / 16 >= sample_rows && !(quantile.value & QuantileFlags::kDistinct);
}

template <class T>
QuantilePosition SelectNumbers(const BoundExpr& quantile, std::string_view bytes, std::pmr::vector<T>& values,
                               CancelCheck& check, size_t sample_rows) {
  const auto rows = bytes.size() / sizeof(T);
  if (UseSample(quantile, rows, sample_rows)) {
    auto position = LocateQuantile(quantile, rows);
    if (Narrow(bytes, position, values, check, sample_rows)) return SelectAt(position, values, CheckedPrecedes{check});
    // Release the candidates before allocating scratch for the whole group.
    std::pmr::vector<T>(values.get_allocator()).swap(values);
  }
  values.resize(rows);
  std::memcpy(values.data(), bytes.data(), rows * sizeof(T));
  return Select(quantile, values, check);
}

template <class T>
Int128 Answer(const BoundExpr& quantile, const QuantilePosition& position, const std::pmr::vector<T>& values) {
  const auto lower = CollectedLane(values[position.lower]);
  if (quantile.op == Op::QuantileDisc) return lower;
  return Interpolate(quantile, quantile.fields.front()->type, position, lower, CollectedLane(values[position.upper]));
}

// Split at the middle of the sorted, unique ranks. Neither half will move
// that answer again. Each call halves the number of ranks, even for ties.
template <class T>
void SelectRanks(T* values, size_t begin, size_t end, std::span<const size_t> ranks) {
  if (ranks.empty() || end - begin < 2) return;
  const auto mid = ranks.size() / 2, at = ranks[mid];
  if (at == begin) std::iter_swap(values + at, std::min_element(values + begin, values + end, Precedes{}));
  else if (at + 1 == end) std::iter_swap(values + at, std::max_element(values + begin, values + end, Precedes{}));
  else std::nth_element(values + begin, values + at, values + end, Precedes{});
  SelectRanks(values, begin, at, ranks.first(mid));
  SelectRanks(values, at + 1, end, ranks.subspan(mid + 1));
}

struct QuantileReader {
  const BoundExpr& expr;
  OutputColumn output;
  size_t width;
  QuantilePosition position{};

  void Put(size_t row, Int128 value, bool valid = true) {
    if (output.valid && valid) bits::SetBitTo(output.valid, row, true);
    if (width) {
      static_assert(std::endian::native == std::endian::little);
      std::memcpy(output.data + row * width, &value, width);
    } else {
      bits::SetBitTo(reinterpret_cast<uint8_t*>(output.data), row, value != 0);
    }
  }
};

// The positions depend on the number of non-null values in this group.
// Keep both neighbors for interpolation, even when they come in reverse order.
template <class T>
void SelectGroup(std::span<QuantileReader> readers, std::pmr::vector<T>& values,
                 std::pmr::vector<size_t>& ranks, CancelCheck& check) {
  if (readers.front().expr.value & QuantileFlags::kDistinct) {
    SortDistinct(values, check);
    for (auto& r : readers) r.position = LocateQuantile(r.expr, values.size());
    return;
  }
  ranks.clear();
  for (auto& r : readers) {
    r.position = LocateQuantile(r.expr, values.size());
    ranks.push_back(r.position.lower);
    if (r.position.lower != r.position.upper) ranks.push_back(r.position.upper);
  }
  if (values.size() <= ranks.size()) {
    std::sort(values.begin(), values.end(), Precedes{});
    return;
  }
  std::sort(ranks.begin(), ranks.end());
  const auto last = std::unique(ranks.begin(), ranks.end());
  SelectRanks(values.data(), 0, values.size(), {ranks.begin(), last});
}

}  // namespace

void CancelCheck::Now() const {
  if (query_ && query_->IsTerminal()) throw EngineError(ErrorCode::Cancelled, "aggregate cancelled");
}

void EvaluateQuantile(const BoundExpr& quantile, const Vector& collected, uint64_t count, Selection selection,
                      KernelScratch::Slot& out, const QueryState* query, size_t sample_rows) {
  CancelCheck check(query);
  const auto input = quantile.fields.front()->type;
  auto* resource = out.values.get_allocator().resource();
  const auto for_each = [&](auto visit) {
    for (uint64_t j = 0; j < (selection ? selection->size() : count); ++j) {
      const auto row = selection ? (*selection)[j] : j;
      const auto bytes = ReadString(collected, row);
      if (!bytes) continue;
      check();
      visit(row, *bytes);
      bits::SetBitTo(out.validity.data(), row, true);
    }
  };
  if (input.has_byte_offsets()) {
    std::pmr::vector<std::string_view> values(resource);
    for_each([&](uint64_t row, std::string_view bytes) {
      values.clear();
      while (!bytes.empty()) {
        check();
        uint32_t size;
        std::memcpy(&size, bytes.data(), sizeof(size));
        values.push_back(bytes.substr(sizeof(size), size));
        bytes.remove_prefix(sizeof(size) + size);
      }
      const auto position = Select(quantile, values, check);
      out.strings[row] = values[position.lower];
    });
    return;
  }
  VisitCollectedType(input, [&](auto kind) {
    using T = decltype(kind);
    std::pmr::vector<T> values(resource);
    for_each([&](uint64_t row, std::string_view bytes) {
      const auto position = SelectNumbers(quantile, bytes, values, check, sample_rows);
      const auto value = Answer(quantile, position, values);
      if (quantile.type.id() == TypeId::Decimal128) out.decimals[row] = value;
      else out.values[row] = static_cast<int64_t>(value);
    });
  });
}

size_t ProjectQuantiles(const std::shared_ptr<QueryBudget>& budget, const BoundPlan& plan, size_t first,
                        const Vector& collected, uint64_t count, Selection selection, std::pmr::vector<Column>& columns,
                        const QueryState* query) {
  const auto& head = *plan.values[first];
  const auto input = head.fields.front()->type;
  if (input.has_byte_offsets()) return 0;
  const auto distinct = head.value & QuantileFlags::kDistinct;
  size_t end = first + 1;
  for (; end < plan.values.size(); ++end) {
    const auto& q = *plan.values[end];
    if (!IsQuantile(q.op) || q.left->op != Op::Column || q.left->column != head.left->column ||
        q.fields.front()->type != input || (q.value & QuantileFlags::kDistinct) != distinct) break;
  }
  if (end == first + 1) return 0;

  auto* resource = columns.get_allocator().resource();
  const auto rows = selection ? selection->size() : count;
  std::pmr::vector<QuantileReader> readers(resource);
  readers.reserve(end - first);
  for (size_t i = first; i < end; ++i) {
    const auto& field = plan.schema.fields[i];
    readers.push_back({*plan.values[i], OutputColumn(budget, field, rows), size_t(ValueBitWidth(field.type) / 8)});
  }
  std::pmr::vector<size_t> ranks(resource);
  if (!distinct) ranks.reserve(2 * readers.size());
  CancelCheck check(query);
  VisitCollectedType(input, [&](auto kind) {
    using T = decltype(kind);
    std::pmr::vector<T> values(resource);
    for (size_t row = 0; row < rows; ++row) {
      check.Now();
      const auto bytes = ReadString(collected, selection ? (*selection)[row] : row);
      if (!bytes) {
        for (auto& reader : readers) reader.Put(row, 0, false);
        continue;
      }
      const auto n = bytes->size() / sizeof(T);
      if (UseSample(head, n, kQuantileSample)) {
        // Each quantile can narrow to its own small interval.
        for (auto& r : readers) {
          const auto pos = SelectNumbers(r.expr, *bytes, values, check, kQuantileSample);
          r.Put(row, Answer(r.expr, pos, values));
        }
        continue;
      }
      values.resize(n);
      std::memcpy(values.data(), bytes->data(), n * sizeof(T));
      SelectGroup(readers, values, ranks, check);
      for (auto& r : readers) r.Put(row, Answer(r.expr, r.position, values));
    }
  });
  for (auto& r : readers) columns.push_back(r.output.Finish());
  return readers.size();
}
}  // namespace quixote::detail
