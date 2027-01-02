// SPDX-License-Identifier: MIT
#include "collected.h"
#include "kernels_visit.h"
#include "nested.h"
#include "nested_key.h"
#include "kernels_output.h"
#include "decimal_reduce.h"
#include "masked_reduce.h"
#include "simd_filter.h"
#include "string_ops_view.h"

#include <algorithm>
#include <array>
#include <cassert>
#include <limits>
#include <tuple>

namespace quixote::detail {
namespace {
bool IsLosslessInt64Source(Type type) noexcept {
  return type.integer_bits() && (!type.is_unsigned_integer() || type.integer_bits() < 64);
}

bool UnwrapIntColumn(const BoundExpr& expr, std::size_t& col_idx, Type& col_type) noexcept {
  if (expr.op == Op::Column && IsLosslessInt64Source(expr.type)) {
    col_idx = expr.column;
    col_type = expr.type;
    return true;
  }
  if (expr.op == Op::Cast && expr.type == Type::Int64 && expr.left &&
      expr.left->op == Op::Column && IsLosslessInt64Source(expr.left->type)) {
    col_idx = expr.left->column;
    col_type = expr.left->type;
    return true;
  }
  return false;
}

bool ExtractIntegerTotal(const BoundExpr& expr, uint64_t rows, std::size_t& col_idx,
                         Type& col_type, int64_t& sign, uint64_t& offset) noexcept {
  // For at most UINT32_MAX narrow values a 64-bit subtotal is exact.
  // Wider averages must not use the wrapping SUM cache.
  const auto& arg = *expr.left;
  if (expr.op == Op::Avg || (expr.op == Op::Sum && expr.type == Type::UInt64)) {
    if (arg.op != Op::Column || !arg.type.integer_bits()) return false;
    if (expr.op == Op::Avg && (arg.type.integer_bits() == 64 || rows > UINT32_MAX)) return false;
    col_idx = arg.column;
    col_type = arg.type;
    return true;
  }
  if (expr.op != Op::Sum || expr.type != Type::Int64) return false;
  if (UnwrapIntColumn(arg, col_idx, col_type)) {
    sign = 1;
    offset = 0;
    return true;
  }
  if ((arg.op == Op::Add || arg.op == Op::Subtract) && arg.type == Type::Int64 &&
      arg.left && arg.right) {
    if (UnwrapIntColumn(*arg.left, col_idx, col_type) &&
        arg.right->op == Op::Literal && arg.right->type == Type::Int64) {
      sign = 1;
      const auto lit = static_cast<uint64_t>(arg.right->value);
      offset = (arg.op == Op::Add) ? lit : (uint64_t{0} - lit);
      return true;
    }
    if (arg.left->op == Op::Literal && arg.left->type == Type::Int64 &&
        UnwrapIntColumn(*arg.right, col_idx, col_type)) {
      sign = (arg.op == Op::Add) ? 1 : -1;
      offset = static_cast<uint64_t>(arg.left->value);
      return true;
    }
  }
  return false;
}

// Calls `fn` with each of `count` rows that is NULL, and returns how many there are. A sum of all rows is exact, or wraps in a way
// that the opposite undoes. So it is faster to take off what stands in the place of the NULLs than to leave them out.
template <class Fn>
uint64_t VisitNulls(const uint8_t* valid, uint64_t first, uint64_t count, Fn fn) {
  uint64_t nulls = 0;
  if (!valid) return nulls;
  for (uint64_t at = 0; at < count; at += 64) {
    const auto rows = std::min<uint64_t>(64, count - at);
    for (auto bits = ~ValidityMask(valid, first + at, static_cast<unsigned>(rows)) & UINT64_MAX >> (64 - rows); bits; bits &= bits - 1, ++nulls)
      fn(at + std::countr_zero(bits));
  }
  return nulls;
}

template <class T>
void SumTypedColumn(const Column& col, uint64_t begin, uint64_t count, Selection selection,
                    uint64_t& sum_out, uint64_t& count_out) noexcept {
  const auto* raw = col.values.data() + (col.offset + begin) * sizeof(T);
  const auto* valid = col.validity.size()
      ? reinterpret_cast<const uint8_t*>(col.validity.data()) : nullptr;
  const uint64_t valid_base = col.offset + begin;
  uint64_t sum = 0;
  uint64_t valid_count = 0;
  auto load = [&](uint64_t i) noexcept -> uint64_t {
    T val;
    std::memcpy(&val, raw + i * sizeof(T), sizeof(T));
    if constexpr (std::is_signed_v<T>) return static_cast<uint64_t>(static_cast<int64_t>(val));
    else return static_cast<uint64_t>(val);
  };
  if (!selection) {
    if (std::is_same_v<T, int16_t> && count <= UINT32_MAX)
      sum = SumInt16(raw, count);
    else
      for (uint64_t i = 0; i < count; ++i) sum += load(i);
    valid_count = count - VisitNulls(valid, valid_base, count, [&](uint64_t i) { sum -= load(i); });
  } else {
    const auto sel = *selection;
    if (!valid) {
      for (uint32_t i : sel) sum += load(i);
      valid_count = sel.size();
    } else {
      for (uint32_t i : sel) {
        const bool ok = bits::GetBit(valid, valid_base + i);
        valid_count += ok;
        sum += ok ? load(i) : 0;
      }
    }
  }
  sum_out = sum;
  count_out = valid_count;
}

template <class Fn>
void VisitIntegerType(TypeId type, Fn fn) {
  switch (type) {
    case TypeId::Int8: return fn.template operator()<int8_t>();
    case TypeId::Int16: return fn.template operator()<int16_t>();
    case TypeId::Int32: case TypeId::Date32: case TypeId::kTime32:
      return fn.template operator()<int32_t>();
    case TypeId::UInt8: return fn.template operator()<uint8_t>();
    case TypeId::UInt16: return fn.template operator()<uint16_t>();
    case TypeId::UInt32: return fn.template operator()<uint32_t>();
    case TypeId::UInt64: return fn.template operator()<uint64_t>();
    default: return fn.template operator()<int64_t>();
  }
}

// Preserve row order, including the first of tied extrema and each floating
// addition. Choose the row source and validity check once per batch.
template <class Fn>
uint64_t VisitPresent(const Vector& values, uint64_t count, Selection selection, Fn fn) {
  const auto rows = selection ? selection->size() : count;
  uint64_t present = 0;
  VisitRows(selection.has_value(), selection.value_or(std::span<const uint32_t>{}), [&](auto index) {
    VisitValidity(values, [&](auto valid) {
      for (uint64_t i = 0; i < rows; ++i) {
        const auto row = index(i);
        if (valid(row)) {
          fn(row);
          ++present;
        }
      }
    });
  });
  return present;
}

// Adjacent MIN and MAX expressions can share the same pass.
template <class T>
void Extremes(const Vector& values, uint64_t count, Selection selection, Accumulator* minimum,
              Accumulator* maximum) {
  T low = std::numeric_limits<T>::max(), high = std::numeric_limits<T>::lowest();
  uint64_t present = count;
  if (std::is_same_v<T, int32_t> && !selection && !values.validity && count <= UINT32_MAX) {
    std::tie(low, high) = MinMaxInt32(values.values + values.offset * 4, count);
  } else {
    present = VisitPresent(values, count, selection, [&](uint64_t row) {
      const auto value = LoadLane<T>(values, row);
      low = std::min(low, value);
      high = std::max(high, value);
    });
  }
  if (!present) return;
  if (minimum) {
    if (!minimum->count || low < static_cast<T>(minimum->sum)) minimum->sum = low;
    minimum->count += present;
  }
  if (maximum) {
    if (!maximum->count || high > static_cast<T>(maximum->sum)) maximum->sum = high;
    maximum->count += present;
  }
}

template <class T>
void ReduceFloat(const Vector& values, uint64_t count, Selection selection, Op op, Accumulator& state) {
  if (op == Op::Sum || op == Op::Avg) {
    double sum = std::bit_cast<double>(state.sum);
    state.count += VisitPresent(values, count, selection, [&](uint64_t row) {
      sum += LoadLane<T>(values, row);
    });
    state.sum = std::bit_cast<uint64_t>(sum);
  } else {
    using Bits = std::conditional_t<sizeof(T) == 4, int32_t, int64_t>;
    T best = std::bit_cast<T>(static_cast<Bits>(state.sum));
    bool have = state.count != 0;
    const int better = op == Op::Min ? -1 : 1;
    state.count += VisitPresent(values, count, selection, [&](uint64_t row) {
      const auto value = LoadLane<T>(values, row);
      if (!have || FloatCompare(value, best) == better) best = value;
      have = true;
    });
    state.sum = std::bit_cast<Bits>(best);
  }
}

// AccumulateLanes for a single state and computed values that lie in 64-bit lanes already. The loops of columns
// keep the state in registers, and take less than half the time. Returns false, and has done nothing, for an
// aggregate or a type that has no such loop.
bool ReduceLanes(const BoundExpr& expr, const Vector& values, uint64_t count, Selection selection, Accumulator& state,
                 DecimalSum* wide, AggregateStorage& storage) {
  const auto& type = expr.left->type;
  const bool minimum = expr.op == Op::Min, maximum = expr.op == Op::Max;
  const bool number = type == Type::Float64;
  if (values.kind != Vector::Integers) return false;
  if (!minimum && !maximum && expr.op != Op::Avg && !(expr.op == Op::Sum && number)) return false;
  if (number) {
    ReduceFloat<double>(values, count, selection, expr.op, state);
    return true;
  }
  if (!(type.integer_bits() && type != Type::UInt64) && !((type == Type::Date32 || type.has_unit()) && (minimum || maximum))) return false;
  if (minimum || maximum) {
    Extremes<int64_t>(values, count, selection, minimum ? &state : nullptr, maximum ? &state : nullptr);
    return true;
  }
  Int128 total = 0;
  const auto present = VisitPresent(values, count, selection, [&](uint64_t row) { total += LoadLane<int64_t>(values, row); });
  if (wide) {
    wide->Add(total);
    state.count += present;
  } else {
    AddNarrowAverage(state, storage, type, total, present);
  }
  return true;
}

bool ConditionalSum(const BoundExpr& branch, std::span<const Column> input,
                    uint64_t begin, uint64_t count, Accumulator& state, bool exact) {
  if (branch.op != Op::IfElse || branch.otherwise->op != Op::Literal ||
      branch.otherwise->value != 0) return false;
  if (branch.right->op == Op::Literal && branch.right->type.integer_bits()) {
    PredicateMask predicate;
    if (!predicate.Bind(*branch.left, input, begin, count)) return false;
    uint64_t hits = 0;
    for (uint64_t base = 0; base < count; base += 64) {
      const auto n = static_cast<unsigned>(std::min<uint64_t>(64, count - base));
      hits += static_cast<uint64_t>(std::popcount(predicate.Mask(base, n)));
    }
    const Int128 total = Int128(hits) * Int128(branch.right->value);
    if (exact) {
      AddExact(state, total, count != 0);
      return true;
    }
    state.sum += static_cast<uint64_t>(total);
    state.count += count;
    return true;
  }
  size_t index;
  Type type;
  if (!UnwrapIntColumn(*branch.right, index, type)) return false;
  PredicateMask predicate;
  if (!predicate.Bind(*branch.left, input, begin, count)) return false;
  const auto values = ColumnVector(type, input[index], begin);
  uint64_t sum = 0, present = count;
  Int128 wide = 0;
  for (uint64_t base = 0; base < count; base += 64) {
    const auto n = static_cast<unsigned>(std::min<uint64_t>(64, count - base));
    auto mask = predicate.Mask(base, n);
    // A false or unknown test contributes zero. Only a selected null
    // value is absent from the sum.
    if (values.validity) {
      const auto valid = ValidityMask(values.validity, values.offset + base, n);
      present -= std::popcount(mask & ~valid);
      mask &= valid;
    }
    if (type.integer_bits() == 64) {
      for (; mask; mask &= mask - 1) wide += ReadLane(values, base + std::countr_zero(mask));
      continue;
    }
    while (mask) {
      sum += static_cast<uint64_t>(ReadLane(values, base + std::countr_zero(mask)));
      mask &= mask - 1;
    }
  }
  if (exact) {
    AddExact(state, wide + std::bit_cast<int64_t>(sum), present != 0);
    return true;
  }
  state.sum += sum;
  state.count += present;
  return true;
}

bool ConditionalCount(const BoundExpr& branch, std::span<const Column> input,
                      uint64_t begin, uint64_t count, Selection selection, Accumulator& state) {
  if (branch.op != Op::IfElse || !branch.left || !branch.right || !branch.otherwise) return false;
  if (branch.right->op != Op::Literal || branch.otherwise->op != Op::TypedNull) return false;
  PredicateMask predicate;
  if (!predicate.Bind(*branch.left, input, begin, selection ? selection->size() : count)) return false;
  uint64_t hits = 0;
  if (selection) {
    const auto& sel = *selection;
    for (size_t i = 0; i < sel.size();) {
      const uint64_t base = sel[i] & ~uint64_t{63};
      uint64_t open = 0;
      do { open |= uint64_t{1} << (sel[i++] - base); } while (i < sel.size() && sel[i] < base + 64);
      const auto n = static_cast<unsigned>(std::min<uint64_t>(64, count - base));
      hits += static_cast<uint64_t>(std::popcount(predicate.Mask(base, n, open)));
    }
  } else {
    for (uint64_t base = 0; base < count; base += 64) {
      const auto n = static_cast<unsigned>(std::min<uint64_t>(64, count - base));
      hits += static_cast<uint64_t>(std::popcount(predicate.Mask(base, n)));
    }
  }
  state.count += hits;
  return true;
}

void DictStringExtremes(const BoundExpr* min_expr, Accumulator* minimum,
                        const BoundExpr* max_expr, Accumulator* maximum,
                        const Column& col, uint64_t begin, uint64_t count, Selection selection,
                        AggregateStorage& storage) {
  const auto* dict = Dictionary(col);
  const uint64_t entries = col.children->length;
  const uint64_t rows = selection ? selection->size() : count;
  if (!entries || !rows) return;
  auto dict_text = [&](uint32_t code) -> std::optional<std::string_view> {
    if (dict->validity.size() && !bits::GetBit(reinterpret_cast<const uint8_t*>(dict->validity.data()), code))
      return std::nullopt;
    const int64_t a = StringOffset(*dict, code);
    const int64_t b = StringOffset(*dict, code + 1);
    return b > a ? std::string_view(reinterpret_cast<const char*>(dict->values.data()) + a, static_cast<size_t>(b - a))
                 : std::string_view{};
  };
  constexpr uint64_t kMaxBitsetEntries = 65536;
  std::optional<std::string_view> best_min, best_max;
  if (entries <= kMaxBitsetEntries && rows > 64) {
    const size_t words = static_cast<size_t>((entries + 63) / 64);
    std::array<uint64_t, kMaxBitsetEntries / 64> seen;
    std::memset(seen.data(), 0, words * sizeof(uint64_t));
    const auto* numbers = col.values.data() + (col.offset + begin) * sizeof(uint32_t);
    const auto* valid = col.validity.size() ? reinterpret_cast<const uint8_t*>(col.validity.data()) : nullptr;
    const uint64_t base = col.offset + begin;
    if (!selection) {
      if (!valid) {
        for (uint64_t i = 0; i < count; ++i) {
          uint32_t code;
          std::memcpy(&code, numbers + i * sizeof(uint32_t), sizeof(uint32_t));
          seen[code >> 6] |= uint64_t{1} << (code & 63);
        }
      } else {
        for (uint64_t i = 0; i < count; ++i) {
          if (!bits::GetBit(valid, base + i)) continue;
          uint32_t code;
          std::memcpy(&code, numbers + i * sizeof(uint32_t), sizeof(uint32_t));
          seen[code >> 6] |= uint64_t{1} << (code & 63);
        }
      }
    } else {
      for (const uint32_t row : *selection) {
        if (valid && !bits::GetBit(valid, base + row)) continue;
        uint32_t code;
        std::memcpy(&code, numbers + row * sizeof(uint32_t), sizeof(uint32_t));
        seen[code >> 6] |= uint64_t{1} << (code & 63);
      }
    }
    for (size_t w = 0; w < words; ++w) {
      uint64_t word = seen[w];
      while (word) {
        const uint32_t code = static_cast<uint32_t>(w * 64 + static_cast<size_t>(std::countr_zero(word)));
        word &= word - 1;
        if (const auto s = dict_text(code)) {
          if (minimum && (!best_min || *s < *best_min)) best_min = *s;
          if (maximum && (!best_max || *s > *best_max)) best_max = *s;
        }
      }
    }
  } else {
    const StringColumnView view(col);
    for (uint64_t r = 0; r < rows; ++r) {
      const uint64_t row = selection ? (*selection)[r] : r;
      if (const auto s = view.Get(begin + row)) {
        if (minimum && (!best_min || *s < *best_min)) best_min = *s;
        if (maximum && (!best_max || *s > *best_max)) best_max = *s;
      }
    }
  }
  if (minimum && best_min) AccumulateExtended(*min_expr, Vector{.string_literal = *best_min}, 0, *minimum, nullptr, storage);
  if (maximum && best_max) AccumulateExtended(*max_expr, Vector{.string_literal = *best_max}, 0, *maximum, nullptr, storage);
}

uint64_t CountPresent(const uint8_t* valid, uint64_t offset, uint64_t count, Selection selection) {
  if (!valid) return selection ? selection->size() : count;
  uint64_t total = 0;
  if (selection) {
    for (auto row : *selection) total += bits::GetBit(valid, offset + row);
  } else {
    for (uint64_t i = 0; i < count; i += 64) {
      const auto n = static_cast<unsigned>(std::min<uint64_t>(64, count - i));
      total += std::popcount(ValidityMask(valid, offset + i, n) & (UINT64_MAX >> (64 - n)));
    }
  }
  return total;
}
}  // namespace

bool CollectNumbers(const Type& type, const Vector& values, uint64_t rows, Selection selection, const RowStates& to) {
  if (type.has_byte_offsets() || type.is_nested() || !values.values) return false;
  if (!rows) return true;
  const auto width = VisitCollectedType(type, [](auto value) { return sizeof(value); });
  const auto copy = [&]<size_t Width>() {
    // Computed narrow values can occupy 64 bits. A decimal in 128 bits may
    // need an overflow check before it can be stored in 64.
    if (width != Width) return false;
    const auto* data = reinterpret_cast<const char*>(values.values) + values.offset * Width;
    if (to.ids) {
      CollectGroupedNumbers(to, rows, Width, [&](size_t r) {
        const auto row = selection ? (*selection)[r] : r;
        return IsValid(values, row) ? data + row * Width : nullptr;
      });
    } else {
      // Size the partial once, including only rows that contribute.
      const auto n = CountPresent(values.validity, values.offset, rows, selection);
      if (!n) return true;
      auto& out = CollectedBytes(*to.states, to.storage);
      MakeRoom(out, n * Width);
      if (!selection && n == rows) out.append(data, n * Width);
      else {
        const auto begin = out.size();
        out.resize(begin + n * Width);
        auto* next = out.data() + begin;
        VisitPresent(values, rows, selection, [&](uint64_t row) {
          std::memcpy(next, data + row * Width, Width);
          next += Width;
        });
      }
      to.states->count += n;
    }
    return true;
  };
  switch (values.kind) {
    case Vector::Int8: case Vector::UInt8: return copy.template operator()<1>();
    case Vector::Int16: case Vector::UInt16: return copy.template operator()<2>();
    case Vector::Integers32: case Vector::UInt32: return copy.template operator()<4>();
    case Vector::Integers: case Vector::UInt64: case Vector::Decimal64: return copy.template operator()<8>();
    case Vector::Decimal128: return copy.template operator()<16>();
    default: return false;
  }
}

size_t CollectedColumn::Prepare(const std::shared_ptr<QueryBudget>& budget, const BoundExpr& aggregate, const Table& table) {
  if (aggregate.op != Op::Collect || aggregate.left->op != Op::Column) return 0;
  const auto& type = aggregate.left->type;
  if (type.has_byte_offsets() || type.is_nested()) return 0;
  const auto width = VisitCollectedType(type, [](auto value) { return sizeof(value); });
  if (width * 8 != ValueBitWidth(type)) return 0;
  const Column* first = nullptr;
  uint64_t rows = 0;
  bool contiguous = true;
  for (const auto& batch : table.batches()) {
    const auto& col = Columns(batch)[aggregate.left->column];
    if (col.validity.size() || col.value_width) return 0;
    if (!batch.num_rows()) continue;
    if (!first) first = &col;
    contiguous &= col.values.data() == first->values.data() && col.offset == first->offset + rows &&
                  col.values.storage().origin == first->values.storage().origin;
    rows += batch.num_rows();
  }
  const auto bytes = CheckedSize(rows, width);
  // One owner on this ledger must already cover the entire slice. Even
  // adjacent addresses can have independent release callbacks.
  if (contiguous && first && !first->values.ForeignOwner(budget->state()->ledger.get()).first &&
      first->offset + rows <= first->values.size() / width)
    view = first->values.Slice(first->offset * width, bytes);
  else if (bytes) buffer = MutableBuffer::Allocate(budget, bytes);
  return width;
}

void Accumulate(KernelScratch& scratch, const BoundPlan& plan, std::span<const Column> input,
    uint64_t begin, uint64_t count, Selection selection,
    std::span<Accumulator> state, std::span<DecimalSum> decimals, std::span<CollectedColumn> collected) {
  const bool filtered = selection.has_value();
  const auto rows = filtered ? selection->size() : count;
  if (!rows) return;
  if (plan.values.size() == 2 && AccumulateConditionalTotal(
      scratch, plan, input, begin, count, selection, state, decimals, Evaluate)) return;
  const ReuseScope reuse(scratch, ReuseScope::Outputs(scratch), begin, count, selection);
  struct CachedColumnSum {
    std::size_t col;
    uint64_t sum;
    uint64_t count;
  };
  std::array<CachedColumnSum, 8> col_cache;
  std::size_t col_cache_size = 0;
  for (std::size_t c = 0; c < plan.values.size(); ++c) {
    const auto& expr = *plan.values[c];
    // The values of a distinct aggregate are reduced once its operand's set is complete.
    if (IsDistinctAggregate(expr.op)) continue;
    if (expr.op == Op::CountRows) { state[c].count += rows; continue; }
    if (expr.exact_sum && expr.left->type.id() == TypeId::Decimal128) {
      // A total of such totals, see DistinctInTwoSteps.
      VisitRows(filtered, selection.value_or(std::span<const uint32_t>{}), [&](auto index) {
        VisitExpression(scratch, *expr.left, input, begin, count, selection, [&](auto get, auto is_valid) {
          for (uint64_t r = 0; r < rows; ++r)
            if (const auto row = index(r); is_valid(row)) AddExact(state[c], static_cast<Int128>(get(row)), true);
        });
      });
      continue;
    }
    if (expr.left->op == Op::Column) {
      const auto& col = input[expr.left->column];
      const auto& type = expr.left->type;
      if (expr.op == Op::Collect && !collected.empty() && collected[c].size()) {
        const auto width = ValueBitWidth(type) / 8;
        assert(!selection && (scratch.place + begin + count) * width <= collected[c].size());
        if (!collected[c].view.size())
          std::memcpy(collected[c].buffer.data() + (scratch.place + begin) * width,
                      col.values.data() + (col.offset + begin) * width, count * width);
        state[c].count += count;
        continue;
      }
      if (expr.op == Op::Count) {
        const auto* valid = col.validity.size() ? reinterpret_cast<const uint8_t*>(col.validity.data()) : nullptr;
        state[c].count += CountPresent(valid, col.offset + begin, count, selection);
        continue;
      }
      if ((expr.op == Op::Avg || (expr.op == Op::Sum && expr.exact_sum)) && type.integer_bits() == 64 && rows <= UINT32_MAX) {
        if (!selection) {
          const auto* const data = col.values.data() + (col.offset + begin) * 8;
          auto total = SumInt64(data, count, type.is_unsigned_integer());
          const auto* valid = col.validity.size() ? reinterpret_cast<const uint8_t*>(col.validity.data()) : nullptr;
          const auto present = count - VisitNulls(valid, col.offset + begin, count, [&](uint64_t i) {
            int64_t lane;
            std::memcpy(&lane, data + i * 8, 8);
            total -= type.is_unsigned_integer() ? Int128(static_cast<uint64_t>(lane)) : Int128(lane);
          });
          if (expr.op == Op::Sum) {
            AddExact(state[c], total, present != 0);
            continue;
          }
          decimals[c].Add(total);
          state[c].count += present;
        } else if (expr.op == Op::Sum) {
          // The low and the high halves add up on their own, and none of the two can overflow within a batch.
          const auto values = ColumnVector(type, col, begin);
          const bool is_unsigned = type.is_unsigned_integer();
          uint64_t low = 0, present = 0;
          int64_t high = 0;
          VisitRows(selection.has_value(), selection.value_or(std::span<const uint32_t>{}), [&](auto index) {
            VisitValidity(values, [&](auto valid) {
              for (uint64_t i = 0; i < rows; ++i) {
                const auto row = index(i);
                const bool some = valid(row);
                const auto lane = some ? LoadLane<int64_t>(values, row) : 0;
                present += some;
                low += static_cast<uint32_t>(lane);
                high += is_unsigned ? static_cast<int64_t>(static_cast<uint64_t>(lane) >> 32) : lane >> 32;
              }
            });
          });
          AddExact(state[c], (static_cast<Int128>(high) << 32) + low, present != 0);
          continue;
        } else {
          const auto values = ColumnVector(type, col, begin);
          Int128 total = 0;
          state[c].count += VisitPresent(values, count, selection, [&](uint64_t row) {
            const auto bits = LoadLane<uint64_t>(values, row);
            total += type.is_unsigned_integer() ? Int128(bits) : Int128(std::bit_cast<int64_t>(bits));
          });
          decimals[c].Add(total);
        }
        continue;
      }
      if (type.is_floating() && (expr.op == Op::Sum || expr.op == Op::Avg ||
                                 expr.op == Op::Min || expr.op == Op::Max)) {
        const auto values = ColumnVector(type, col, begin);
        if (type == Type::Float32) ReduceFloat<float>(values, count, selection, expr.op, state[c]);
        else ReduceFloat<double>(values, count, selection, expr.op, state[c]);
        continue;
      }
      if ((expr.op == Op::Min || expr.op == Op::Max) &&
          (type.integer_bits() || type.is_date() || type.has_unit())) {
        auto* minimum = &state[c];
        Accumulator* maximum = nullptr;
        if (c + 1 < plan.values.size()) {
          const auto& next = *plan.values[c + 1];
          if (next.op == (expr.op == Op::Min ? Op::Max : Op::Min) && next.left->op == Op::Column &&
              next.left->column == expr.left->column)
            maximum = &state[++c];
        }
        if (expr.op == Op::Max) std::swap(minimum, maximum);
        const auto values = ColumnVector(type, col, begin);
        VisitIntegerType(type.id(), [&]<class T> {
          Extremes<T>(values, count, selection, minimum, maximum);
        });
        continue;
      }
      if ((expr.op == Op::Min || expr.op == Op::Max) && type.has_byte_offsets() && Dictionary(col)) {
        const BoundExpr* min_expr = &expr;
        const BoundExpr* max_expr = nullptr;
        Accumulator* minimum = &state[c];
        Accumulator* maximum = nullptr;
        if (c + 1 < plan.values.size()) {
          const auto& next = *plan.values[c + 1];
          if (next.op == (expr.op == Op::Min ? Op::Max : Op::Min) && next.left->op == Op::Column &&
              next.left->column == expr.left->column) {
            max_expr = &next;
            maximum = &state[++c];
          }
        }
        if (expr.op == Op::Max) {
          std::swap(min_expr, max_expr);
          std::swap(minimum, maximum);
        }
        DictStringExtremes(min_expr, minimum, max_expr, maximum, col, begin, count, selection, scratch.aggregate_storage);
        continue;
      }
      if (expr.op == Op::AnyValue && type.has_byte_offsets()) {
        if (state[c].count) continue;
        const StringColumnView view(col);
        for (uint64_t r = 0; r < rows; ++r) {
          const uint64_t row = selection ? (*selection)[r] : r;
          if (const auto s = view.Get(begin + row)) {
            AccumulateExtended(expr, Vector{.string_literal = *s}, 0, state[c], nullptr, scratch.aggregate_storage);
            break;
          }
        }
        continue;
      }
    }
    if (expr.op == Op::Count && ConditionalCount(*expr.left, input, begin, count, selection, state[c])) continue;
    if (!selection && expr.op == Op::Sum && expr.type == Type::Int64 &&
        ConditionalSum(*expr.left, input, begin, count, state[c], expr.exact_sum)) continue;
    std::size_t col_idx = 0;
    Type col_type = Type::Int64;
    int64_t sign = 1;
    uint64_t offset = 0;
    // The subtotal of a batch is exact if the column is narrow. A literal near the limit could take single rows over it.
    constexpr int64_t kSmallOffset = int64_t{1} << 62;
    if (!(expr.left && expr.left->can_overflow) && ExtractIntegerTotal(expr, rows, col_idx, col_type, sign, offset) &&
        (!expr.exact_sum || (col_type.integer_bits() <= 32 && rows <= UINT32_MAX && std::bit_cast<int64_t>(offset) < kSmallOffset &&
                             std::bit_cast<int64_t>(offset) > -kSmallOffset))) {
      uint64_t col_sum = 0, col_count = 0;
      bool hit = false;
      for (std::size_t k = 0; k < col_cache_size; ++k) {
        if (col_cache[k].col == col_idx) {
          col_sum = col_cache[k].sum;
          col_count = col_cache[k].count;
          hit = true;
          break;
        }
      }
      if (!hit) {
        VisitIntegerType(col_type.id(), [&]<class T> {
          SumTypedColumn<T>(input[col_idx], begin, count, selection, col_sum, col_count);
        });
        if (col_cache_size < col_cache.size())
          col_cache[col_cache_size++] = {col_idx, col_sum, col_count};
      }
      if (expr.op == Op::Avg) {
        const auto total = col_type.is_unsigned_integer() ? Int128(col_sum) : Int128(std::bit_cast<int64_t>(col_sum));
        AddNarrowAverage(state[c], scratch.aggregate_storage, col_type, total, col_count);
        continue;
      } else if (expr.exact_sum) {
        AddExact(state[c], Int128(std::bit_cast<int64_t>(col_sum)) * sign + Int128(std::bit_cast<int64_t>(offset)) * col_count,
                 col_count != 0);
        continue;
      } else {
        const uint64_t signed_sum = (sign >= 0) ? col_sum : (uint64_t{0} - col_sum);
        state[c].sum += signed_sum + offset * col_count;
      }
      state[c].count += col_count;
      continue;
    }
    auto& accumulator = state[c];
    if (expr.op == Op::Sum && expr.type.id() == TypeId::Decimal128 &&
        AccumulateDecimalChain(*expr.left, input, begin, count, selection, decimals[c], accumulator))
      continue;
    // A dense batch already has both factors. Use the same checked reduction
    // as a filtered scan without materializing an intermediate decimal column.
    if (!selection && expr.type.id() == TypeId::Decimal128) {
      if (auto product = BindDecimalProduct(expr)) {
        const auto& a = input[product->left_column];
        const auto& b = input[product->right_column];
        if (a.value_width && b.value_width) {
          product->Accumulate<false>({}, a, b, begin, count, decimals[c], accumulator);
          continue;
        }
      }
    }
    if (ExtendedAggregate(expr)) {
      scratch.next = 0;
      auto v = Evaluate(scratch, *expr.left, input, begin, count, selection);
      if (const auto row = FirstError(v, {}, count, selection, false))
        ThrowFailure(scratch, *expr.left, input, begin, count, *row);
      if (expr.op == Op::KeepNumber) {
        KeepNumbers(expr, v, rows, selection, {}, &accumulator, 0, {&decimals[c], 0});
        continue;
      }
      auto* wide = WideAggregate(expr) ? &decimals[c] : nullptr;
      if (ReduceLanes(expr, v, count, selection, accumulator, wide, scratch.aggregate_storage)) continue;
      if (AccumulateLanes(expr, v, rows, selection, {nullptr, &accumulator, 0, wide, 0, scratch.aggregate_storage})) continue;
      for (size_t r = 0; r < rows; ++r)
        AccumulateExtended(expr, v, selection ? (*selection)[r] : r, accumulator, wide, scratch.aggregate_storage);
      continue;
    }
    VisitRows(filtered, selection.value_or(std::span<const uint32_t>{}), [&](auto index) {
      VisitExpression(scratch, *expr.left, input, begin, count, selection, [&](auto get, auto is_valid) {
        if (expr.op == Op::Count) {
          for (uint64_t row = 0; row < rows; ++row) accumulator.count += is_valid(index(row));
        } else if (expr.type.id() == TypeId::Decimal128) {
          uint64_t valid_count = 0;
          for (uint64_t row = 0; row < rows; ++row) {
            const auto i = index(row);
            if (is_valid(i)) { decimals[c].Add(get(i)); ++valid_count; }
          }
          if (valid_count > UINT64_MAX - accumulator.count)
            throw EngineError(ErrorCode::Invalid, "decimal sum row count overflow");
          accumulator.count += valid_count;
        } else if (expr.exact_sum) {
          // The low and the high halves add up on their own, and none of the two can overflow within a batch.
          uint64_t low = 0, valid_count = 0;
          int64_t high = 0;
          const bool is_unsigned = expr.type == Type::UInt64;
          for (uint64_t row = 0; row < rows; ++row) {
            const auto i = index(row);
            const bool valid = is_valid(i);
            const auto lane = valid ? static_cast<int64_t>(get(i)) : 0;
            valid_count += valid;
            low += static_cast<uint32_t>(lane);
            high += is_unsigned ? static_cast<int64_t>(static_cast<uint64_t>(lane) >> 32) : lane >> 32;
          }
          AddExact(accumulator, (static_cast<Int128>(high) << 32) + low, valid_count != 0);
        } else {
          uint64_t sum = 0, valid_count = 0;
          for (uint64_t row = 0; row < rows; ++row) {
            const auto i = index(row);
            const bool valid = is_valid(i);
            valid_count += valid;
            sum += valid ? static_cast<uint64_t>(get(i)) : 0;
          }
          accumulator.sum += sum;
          accumulator.count += valid_count;
        }
      });
    });
  }
}

Batch Reduce(const std::shared_ptr<QueryBudget>& budget,
    const BoundPlan& plan, std::span<const Accumulator> state, std::span<const DecimalSum> decimals, const AggregateStorage& aggregate_storage,
    const QueryState* query, std::span<CollectedColumn> collected) {
  return BuildBatch(budget, plan.schema, 1, [&](size_t c) {
    const auto sum = plan.values[c]->op == Op::Sum;
    const bool valid = !sum || state[c].count != 0;
    const auto value = std::bit_cast<int64_t>(sum ? state[c].sum : state[c].count);
    const auto& expr = *plan.values[c];
    if (expr.exact_sum && !FitsResult(state[c], expr.type)) ThrowSumOverflow(expr.place);
    if (expr.type.is_nested() && KeepsKey(expr.op)) {
      return DecodeKeys(budget, expr.type, 1, [&](size_t) -> StringValue {
        return state[c].count ? StringValue(aggregate_storage.strings[state[c].sum]) : std::nullopt;
      }, query);
    }
    if (expr.type.is_nested()) {
      return PackCells(budget, expr.type, 1, [&](size_t) {
        return state[c].count ? DecodeCell(expr.type, aggregate_storage.strings[state[c].sum]) : CellValue{};
      });
    }
    if (expr.type.has_byte_offsets()) {
      if (expr.op == Op::Collect && state[c].count && !collected.empty()) {
        const int64_t offsets[] = {0, static_cast<int64_t>(collected[c].size())};
        return Column{std::move(collected[c]).Freeze(), {}, 0, 0, Buffer::Copy(budget, std::as_bytes(std::span(offsets))), 8};
      }
      return MakeStrings(budget, 1, expr.type.offset_width(), [&](size_t) -> StringValue {
        return state[c].count ? StringValue(aggregate_storage.strings[state[c].sum]) : std::nullopt;
      });
    }
    OutputColumn output(budget, plan.schema.fields[c], 1);
    if (ExtendedAggregate(expr)) {
      auto result = FinishExtended(expr, state[c], WideAggregate(expr) ? &decimals[c] : nullptr, &aggregate_storage);
      Write(output,expr.type,1,[](auto r){return r;},[&](auto){return result;},[&](auto){return AggregateValid(expr.op, state[c]);});
      return output.Finish();
    }
    if (plan.values[c]->type.id() == TypeId::Decimal128) {
      Int128 decimal = 0;
      if (expr.exact_sum) decimal = ExactTotal(state[c]);
      else if (valid && !decimals[c].Get(plan.values[c]->type, decimal))
        ThrowAt(expr.place, ErrorCode::Invalid, "decimal sum overflow");
      Write(output, plan.schema.fields[c].type, 1, [](uint64_t row) { return row; },
            [=](uint64_t) { return decimal; }, [=](uint64_t) { return valid; });
    } else {
      Write(output, plan.schema.fields[c].type, 1, [](uint64_t row) { return row; },
            [=](uint64_t) { return value; }, [=](uint64_t) { return valid; });
    }
    return output.Finish();
  });
}
}  // namespace quixote::detail
