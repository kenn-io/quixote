// SPDX-License-Identifier: MIT
#include "quantile.h"
#include "runtime.h"
#include "temporal.h"

#include <algorithm>
#include <array>
#include <charconv>
#include <cmath>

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

std::optional<Type> InterpolatedType(const Type& input) {
  if (input.integer_bits()) return Type::Float64;
  if (input.is_date()) return Type::TimestampUs();
  if (input.is_floating() || input.is_time() || input.id() == TypeId::Decimal128 || input.id() == TypeId::Timestamp)
    return input;
  return {};
}

QuantilePosition LocateQuantile(const BoundExpr& quantile, uint64_t count) {
  const Int128 whole = DecimalPower(static_cast<int>(quantile.length));
  const bool discrete = quantile.op == Op::QuantileDisc;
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

namespace {
// The value of a continuous quantile, as a lane of its type.
Int128 Interpolate(const BoundExpr& quantile, const QuantilePosition& position, Int128 lower, Int128 upper) {
  const auto input = quantile.fields.front()->type, output = quantile.type;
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
  if (!position.part) return lower;
  // Exact, then rounded toward zero to a value of the type. The distance fits 128 bits without its sign.
  const bool up = upper > lower;
  const auto distance = up ? static_cast<UInt128>(upper) - static_cast<UInt128>(lower)
                           : static_cast<UInt128>(lower) - static_cast<UInt128>(upper);
  const auto [steps, rest] = MultiplyDivide(distance, static_cast<UInt128>(position.part),
                                            static_cast<UInt128>(position.whole));
  const bool between = rest != 0;
  const auto start = static_cast<UInt128>(lower);
  const auto floor = static_cast<Int128>(up ? start + steps : start - steps - between);
  return floor + (between && floor < 0);
}

// NaN is the greatest number.
struct Precedes {
  template <class T>
  bool operator()(const T& a, const T& b) const {
    if constexpr (std::is_floating_point_v<T>) return !std::isnan(a) && (std::isnan(b) || a < b);
    else return a < b;
  }
};

// Moves the values at the quantile's position into place and returns that position.
template <class T, class Less>
QuantilePosition Select(const BoundExpr& quantile, std::pmr::vector<T>& values, Less precedes) {
  if (quantile.value & QuantileFlags::kDistinct) {
    std::sort(values.begin(), values.end(), precedes);
    values.erase(std::unique(values.begin(), values.end(),
                             [&](const T& a, const T& b) { return !precedes(a, b) && !precedes(b, a); }), values.end());
    return LocateQuantile(quantile, values.size());
  }
  const auto position = LocateQuantile(quantile, values.size());
  const auto [first, second] = std::minmax(position.lower, position.upper);
  const auto low = values.begin() + static_cast<ptrdiff_t>(first);
  std::nth_element(values.begin(), low, values.end(), precedes);
  // The next value is the smallest of those that follow.
  if (second != first) std::iter_swap(low + 1, std::min_element(low + 1, values.end(), precedes));
  return position;
}

// Only a large group is worth watching for cancellation at every comparison.
template <class T>
QuantilePosition Select(const BoundExpr& quantile, std::pmr::vector<T>& values, CancelCheck& check) {
  if (values.size() <= 1 << 16) return Select(quantile, values, Precedes{});
  return Select(quantile, values, [&](const T& a, const T& b) {
    check();
    return Precedes{}(a, b);
  });
}

}  // namespace

void CancelCheck::Check() const {
  if (query_->IsTerminal()) throw EngineError(ErrorCode::Cancelled, "aggregate cancelled");
}

void EvaluateQuantile(const BoundExpr& quantile, const Vector& collected, uint64_t count, Selection selection,
                      KernelScratch::Slot& out, const QueryState* query) {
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
      values.resize(bytes.size() / sizeof(T));
      std::memcpy(values.data(), bytes.data(), values.size() * sizeof(T));
      const auto position = Select(quantile, values, check);
      const auto lower = CollectedLane(values[position.lower]);
      const auto value = quantile.op == Op::QuantileDisc
          ? lower : Interpolate(quantile, position, lower, CollectedLane(values[position.upper]));
      if (quantile.type.id() == TypeId::Decimal128) out.decimals[row] = value;
      else if (input.is_date() && (value < INT64_MIN || value > INT64_MAX)) throw EngineError(ErrorCode::Invalid, "date out of range for a timestamp");
      else out.values[row] = static_cast<int64_t>(value);
    });
  });
}
}  // namespace quixote::detail
