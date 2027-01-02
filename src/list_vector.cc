// SPDX-License-Identifier: MIT
#include "list_vector.h"

#include <algorithm>
#include <bit>
#include <cmath>
#include <cstdint>
#include <limits>
#include <optional>

#include "stack_guard.h"

namespace quixote::detail {

const char* ListVectorName(ListVectorOp op) {
  switch (op) {
    case kVecInnerProduct: return "list_inner_product";
    case kVecNegativeInnerProduct: return "list_negative_inner_product";
    case kVecCosineSimilarity: return "list_cosine_similarity";
    case kVecCosineDistance: return "list_cosine_distance";
    case kVecDistance: return "list_distance";
    case kVecNorm: return "list_norm";
  }
  return "list_vector";
}

bool HasNullInRun(const Vector& elements, ListRun run, StopCheck& stop) {
  const auto* const bits = elements.validity;
  if (!bits || run.size == 0) return false;
  uint64_t i = elements.offset + run.first;
  const uint64_t end = i + run.size;
  while (i < end) {
    const uint64_t block_end = std::min(end, i + kElementBlock);
    stop.Add((block_end - i) / 8 + 1);
    for (; i < block_end && (i & 7) != 0; ++i) {
      if (!bits::GetBit(bits, i)) return true;
    }
    for (; i + 64 <= block_end; i += 64) {
      uint64_t word;
      std::memcpy(&word, bits + (i >> 3), sizeof(word));
      if (~word != 0) return true;
    }
    for (; i < block_end; ++i) {
      if (!bits::GetBit(bits, i)) return true;
    }
  }
  return false;
}

bool IsPureConstantList(const BoundExpr& expr) {
  CheckStack();
  switch (expr.op) {
    case Op::Literal:
    case Op::TypedNull:
      return true;
    case Op::ListPack:
      for (const auto& field : expr.fields) {
        if (!field || !IsPureConstantList(*field)) return false;
      }
      return true;
    case Op::Cast:
    case Op::Negate:
      return expr.left && IsPureConstantList(*expr.left);
    case Op::Add:
    case Op::Subtract:
    case Op::Multiply:
    case Op::Divide:
      return expr.left && expr.right && IsPureConstantList(*expr.left) && IsPureConstantList(*expr.right);
    default:
      return false;
  }
}

namespace {

constexpr uint64_t kLanes = 8;

template <class T>
T ReadFloatLane(const Vector& elements, uint64_t i) {
  return static_cast<T>(FloatValue(ReadLane(elements, i), std::is_same_v<T, float> ? Type::Float32 : Type::Float64));
}

// Plain multi-accumulator loops keep IEEE-754 evaluation order fixed per lane so GCC and Clang
// auto-vectorize them at -O2 without -ffast-math.
template <class T>
void AccumDotBlock(const std::byte* a, const std::byte* b, uint64_t n, T (&s)[kLanes], T& tail) {
  uint64_t i = 0;
  for (; i + kLanes <= n; i += kLanes) {
    for (uint64_t k = 0; k < kLanes; ++k) s[k] += LoadFloatAt<T>(a, i + k) * LoadFloatAt<T>(b, i + k);
  }
  for (; i < n; ++i) tail += LoadFloatAt<T>(a, i) * LoadFloatAt<T>(b, i);
}

template <class T>
void AccumNormSqBlock(const std::byte* a, uint64_t n, T (&s)[kLanes], T& tail) {
  uint64_t i = 0;
  for (; i + kLanes <= n; i += kLanes) {
    for (uint64_t k = 0; k < kLanes; ++k) {
      const T x = LoadFloatAt<T>(a, i + k);
      s[k] += x * x;
    }
  }
  for (; i < n; ++i) {
    const T x = LoadFloatAt<T>(a, i);
    tail += x * x;
  }
}

template <class T>
void AccumDistSqBlock(const std::byte* a, const std::byte* b, uint64_t n, T (&s)[kLanes], T& tail) {
  uint64_t i = 0;
  for (; i + kLanes <= n; i += kLanes) {
    for (uint64_t k = 0; k < kLanes; ++k) {
      const T d = LoadFloatAt<T>(a, i + k) - LoadFloatAt<T>(b, i + k);
      s[k] += d * d;
    }
  }
  for (; i < n; ++i) {
    const T d = LoadFloatAt<T>(a, i) - LoadFloatAt<T>(b, i);
    tail += d * d;
  }
}

template <class T>
void AccumDotAndNormABlock(const std::byte* a, const std::byte* b, uint64_t n, T (&sd)[kLanes], T& td,
                           T (&sa)[kLanes], T& ta) {
  uint64_t i = 0;
  for (; i + kLanes <= n; i += kLanes) {
    for (uint64_t k = 0; k < kLanes; ++k) {
      const T xa = LoadFloatAt<T>(a, i + k);
      const T xb = LoadFloatAt<T>(b, i + k);
      sd[k] += xa * xb;
      sa[k] += xa * xa;
    }
  }
  for (; i < n; ++i) {
    const T xa = LoadFloatAt<T>(a, i);
    const T xb = LoadFloatAt<T>(b, i);
    td += xa * xb;
    ta += xa * xa;
  }
}

template <class T>
void AccumDotAndBothNormsBlock(const std::byte* a, const std::byte* b, uint64_t n, T (&sd)[kLanes], T& td,
                               T (&sa)[kLanes], T& ta, T (&sb)[kLanes], T& tb) {
  uint64_t i = 0;
  for (; i + kLanes <= n; i += kLanes) {
    for (uint64_t k = 0; k < kLanes; ++k) {
      const T xa = LoadFloatAt<T>(a, i + k);
      const T xb = LoadFloatAt<T>(b, i + k);
      sd[k] += xa * xb;
      sa[k] += xa * xa;
      sb[k] += xb * xb;
    }
  }
  for (; i < n; ++i) {
    const T xa = LoadFloatAt<T>(a, i);
    const T xb = LoadFloatAt<T>(b, i);
    td += xa * xb;
    ta += xa * xa;
    tb += xb * xb;
  }
}

template <class T>
T ReduceLanes(const T (&s)[kLanes], T tail) {
  T total = T(0);
  for (uint64_t k = 0; k < kLanes; ++k) total += s[k];
  return total + tail;
}

template <class T>
T Dot(const std::byte* a, const std::byte* b, uint64_t n, StopCheck& stop) {
  T s[kLanes] = {};
  T tail = T(0);
  for (uint64_t i = 0; i < n; i += kElementBlock) {
    const uint64_t len = std::min(kElementBlock, n - i);
    stop.Add(len * sizeof(T));
    AccumDotBlock(a + i * sizeof(T), b + i * sizeof(T), len, s, tail);
  }
  return ReduceLanes(s, tail);
}

template <class T>
T NormSq(const std::byte* a, uint64_t n, StopCheck& stop) {
  T s[kLanes] = {};
  T tail = T(0);
  for (uint64_t i = 0; i < n; i += kElementBlock) {
    const uint64_t len = std::min(kElementBlock, n - i);
    stop.Add(len * sizeof(T));
    AccumNormSqBlock(a + i * sizeof(T), len, s, tail);
  }
  return ReduceLanes(s, tail);
}

template <class T>
T Norm(const std::byte* a, uint64_t n, StopCheck& stop) {
  const T ns = NormSq<T>(a, n, stop);
  if (std::isfinite(ns) && ns >= std::numeric_limits<T>::min()) return std::sqrt(ns);
  // Slow path: zero vector, subnormal/underflowed sum of squares, overflowed finite values, or Inf/NaN.
  T max_a = T(0);
  bool has_inf = false;
  for (uint64_t i = 0; i < n; i += kElementBlock) {
    const uint64_t len = std::min(kElementBlock, n - i);
    stop.Add(len * sizeof(T));
    for (uint64_t j = 0; j < len; ++j) {
      const T xa = std::abs(LoadFloatAt<T>(a, i + j));
      if (std::isnan(xa)) return std::numeric_limits<T>::quiet_NaN();
      if (std::isinf(xa)) has_inf = true;
      else if (xa > max_a) max_a = xa;
    }
  }
  if (has_inf) return std::numeric_limits<T>::infinity();
  if (max_a == T(0)) return T(0);
  double scaled = 0.0;
  const double scale = static_cast<double>(max_a);
  for (uint64_t i = 0; i < n; i += kElementBlock) {
    const uint64_t len = std::min(kElementBlock, n - i);
    stop.Add(len * sizeof(T));
    for (uint64_t j = 0; j < len; ++j) {
      const double q = static_cast<double>(LoadFloatAt<T>(a, i + j)) / scale;
      scaled += q * q;
    }
  }
  return static_cast<T>(scale * std::sqrt(scaled));
}

template <class T>
T DistSq(const std::byte* a, const std::byte* b, uint64_t n, StopCheck& stop) {
  T s[kLanes] = {};
  T tail = T(0);
  for (uint64_t i = 0; i < n; i += kElementBlock) {
    const uint64_t len = std::min(kElementBlock, n - i);
    stop.Add(len * sizeof(T));
    AccumDistSqBlock(a + i * sizeof(T), b + i * sizeof(T), len, s, tail);
  }
  return ReduceLanes(s, tail);
}

template <class T>
T Distance(const std::byte* a, const std::byte* b, uint64_t n, StopCheck& stop) {
  const T ds = DistSq<T>(a, b, n, stop);
  if (std::isfinite(ds) && ds >= std::numeric_limits<T>::min()) return std::sqrt(ds);
  // Slow path: identical vectors, subnormal/underflowed squared differences, overflowed finite differences, or Inf/NaN.
  T max_d = T(0);
  bool has_inf = false;
  for (uint64_t i = 0; i < n; i += kElementBlock) {
    const uint64_t len = std::min(kElementBlock, n - i);
    stop.Add(len * sizeof(T));
    for (uint64_t j = 0; j < len; ++j) {
      const T d = std::abs(LoadFloatAt<T>(a, i + j) - LoadFloatAt<T>(b, i + j));
      if (std::isnan(d)) return std::numeric_limits<T>::quiet_NaN();
      if (std::isinf(d)) has_inf = true;
      else if (d > max_d) max_d = d;
    }
  }
  if (has_inf) return std::numeric_limits<T>::infinity();
  if (max_d == T(0)) return T(0);
  double scaled = 0.0;
  const double scale = static_cast<double>(max_d);
  for (uint64_t i = 0; i < n; i += kElementBlock) {
    const uint64_t len = std::min(kElementBlock, n - i);
    stop.Add(len * sizeof(T));
    for (uint64_t j = 0; j < len; ++j) {
      const double q =
          (static_cast<double>(LoadFloatAt<T>(a, i + j)) - static_cast<double>(LoadFloatAt<T>(b, i + j))) / scale;
      scaled += q * q;
    }
  }
  return static_cast<T>(scale * std::sqrt(scaled));
}

template <class T>
T CosineFromAccum(const std::byte* a, const std::byte* b, uint64_t n, T dot, T na, T nb, StopCheck& stop) {
  constexpr T kMinNormal = std::numeric_limits<T>::min();
  constexpr double kMinNormalD = std::numeric_limits<double>::min();
  constexpr double kMinSafeDot =
      static_cast<double>(kMinNormal) / static_cast<double>(std::numeric_limits<T>::epsilon());
  if (std::isfinite(dot) && std::isfinite(na) && std::isfinite(nb) && na >= kMinNormal && nb >= kMinNormal) {
    const double prod = static_cast<double>(na) * static_cast<double>(nb);
    const double denom = (std::isfinite(prod) && prod >= kMinNormalD)
                             ? std::sqrt(prod)
                             : std::sqrt(static_cast<double>(na)) * std::sqrt(static_cast<double>(nb));
    if (std::isfinite(denom) && denom > 0.0 &&
        (denom >= 1.0 || std::abs(static_cast<double>(dot)) >= kMinSafeDot * static_cast<double>(n))) {
      const T sim = static_cast<T>(static_cast<double>(dot) / denom);
      return std::max(T(-1), std::min(T(1), sim));
    }
  }
  // Slow path: zero vector, NaN/Inf, or finite values whose squares overflowed, underflowed, or subnormalized.
  T max_a = T(0), max_b = T(0);
  for (uint64_t i = 0; i < n; i += kElementBlock) {
    const uint64_t len = std::min(kElementBlock, n - i);
    stop.Add(len * sizeof(T));
    for (uint64_t j = 0; j < len; ++j) {
      const T xa = std::abs(LoadFloatAt<T>(a, i + j));
      const T xb = std::abs(LoadFloatAt<T>(b, i + j));
      if (!std::isfinite(xa) || !std::isfinite(xb)) return std::numeric_limits<T>::quiet_NaN();
      if (xa > max_a) max_a = xa;
      if (xb > max_b) max_b = xb;
    }
  }
  if (max_a == T(0) || max_b == T(0)) return std::numeric_limits<T>::quiet_NaN();
  double sdot = 0.0, sna = 0.0, snb = 0.0;
  const double scale_a = static_cast<double>(max_a);
  const double scale_b = static_cast<double>(max_b);
  for (uint64_t i = 0; i < n; i += kElementBlock) {
    const uint64_t len = std::min(kElementBlock, n - i);
    stop.Add(len * sizeof(T));
    for (uint64_t j = 0; j < len; ++j) {
      const double xa = static_cast<double>(LoadFloatAt<T>(a, i + j)) / scale_a;
      const double xb = static_cast<double>(LoadFloatAt<T>(b, i + j)) / scale_b;
      sdot += xa * xb;
      sna += xa * xa;
      snb += xb * xb;
    }
  }
  const double sprod = sna * snb;
  const double sdenom = (std::isfinite(sprod) && sprod >= kMinNormalD)
                            ? std::sqrt(sprod)
                            : std::sqrt(sna) * std::sqrt(snb);
  if (!(sdenom > 0.0) || !std::isfinite(sdot) || !std::isfinite(sdenom)) return std::numeric_limits<T>::quiet_NaN();
  const T sim = static_cast<T>(sdot / sdenom);
  return std::max(T(-1), std::min(T(1), sim));
}

template <class T>
T CosineKnownNormB(const std::byte* a, const std::byte* b, uint64_t n, T nb, StopCheck& stop) {
  T sd[kLanes] = {}, sa[kLanes] = {};
  T td = T(0), ta = T(0);
  for (uint64_t i = 0; i < n; i += kElementBlock) {
    const uint64_t len = std::min(kElementBlock, n - i);
    stop.Add(len * sizeof(T));
    AccumDotAndNormABlock(a + i * sizeof(T), b + i * sizeof(T), len, sd, td, sa, ta);
  }
  return CosineFromAccum(a, b, n, ReduceLanes(sd, td), ReduceLanes(sa, ta), nb, stop);
}

template <class T>
T CosineBoth(const std::byte* a, const std::byte* b, uint64_t n, StopCheck& stop) {
  T sd[kLanes] = {}, sa[kLanes] = {}, sb[kLanes] = {};
  T td = T(0), ta = T(0), tb = T(0);
  for (uint64_t i = 0; i < n; i += kElementBlock) {
    const uint64_t len = std::min(kElementBlock, n - i);
    stop.Add(len * sizeof(T));
    AccumDotAndBothNormsBlock(a + i * sizeof(T), b + i * sizeof(T), len, sd, td, sa, ta, sb, tb);
  }
  return CosineFromAccum(a, b, n, ReduceLanes(sd, td), ReduceLanes(sa, ta), ReduceLanes(sb, tb), stop);
}

// Holds either a batch of lists via FlatLists or a single constant list evaluated once.
template <class T>
class FloatListInput {
 public:
  explicit FloatListInput(std::pmr::memory_resource* resource) : buffer_(resource) {}

  void Init(KernelScratch& scratch, const BoundExpr& expr, std::span<const Column> batch, uint64_t begin,
            uint64_t count, Selection selection, bool want_norm_sq, StopCheck& stop) {
    if (IsPureConstantList(expr)) {
      is_const_ = true;
      const auto vec = Evaluate(scratch, expr, batch, begin, /*count=*/1, /*selection=*/{});
      if (vec.errors && bits::GetBit(vec.errors, 0)) {
        const_failed_ = true;
        return;
      }
      if (!IsValid(vec, 0)) {
        const_valid_ = false;
        return;
      }
      const_valid_ = true;
      const FlatLists fl(scratch, expr, vec, 1, {});
      const auto run = fl.runs[0];
      const_has_null_ = HasNullInRun(fl.elements, run, stop);
      buffer_.resize(run.size);
      if (run.size > 0 && !const_has_null_) {
        if (const auto* bytes = ContiguousFloatBytes<T>(fl.elements)) {
          std::memcpy(buffer_.data(), bytes + run.first * sizeof(T), run.size * sizeof(T));
        } else {
          for (uint64_t i = 0; i < run.size; ++i) {
            if (i % kElementBlock == 0) stop.Add(std::min(kElementBlock, run.size - i) * sizeof(T));
            buffer_[i] = ReadFloatLane<T>(fl.elements, run.first + i);
          }
        }
        if (want_norm_sq) {
          const_norm_sq_ = NormSq<T>(reinterpret_cast<const std::byte*>(buffer_.data()), run.size, stop);
        }
      }
      return;
    }

    vec_ = Evaluate(scratch, expr, batch, begin, count, selection);
    flat_.emplace(scratch, expr, vec_, count, selection);
    contiguous_ = ContiguousFloatBytes<T>(flat_->elements);
  }

  bool is_const() const { return is_const_; }
  bool Failed(uint64_t row) const { return is_const_ ? const_failed_ : flat_->Failed(row); }
  bool Has(uint64_t row) const { return is_const_ ? (!const_failed_ && const_valid_) : flat_->Has(row); }
  uint64_t Size(uint64_t row) const { return is_const_ ? buffer_.size() : flat_->runs[row].size; }
  bool ConstHasNull() const { return const_has_null_; }
  T ConstNormSq() const { return const_norm_sq_; }
  const std::byte* ConstBytes() const { return reinterpret_cast<const std::byte*>(buffer_.data()); }

  bool HasNull(uint64_t row, StopCheck& stop) {
    if (is_const_) return const_has_null_;
    const auto run = flat_->runs[row];
    if (cached_valid_ && run.first == cached_first_ && run.size == cached_size_) {
      cached_repeated_ = true;
      return cached_has_null_;
    }
    cached_valid_ = true;
    cached_first_ = run.first;
    cached_size_ = run.size;
    cached_has_null_ = HasNullInRun(flat_->elements, run, stop);
    cached_has_norm_sq_ = false;
    cached_repeated_ = false;
    return cached_has_null_;
  }

  // Returns contiguous bytes for row's elements (zero-copy for column/flat storage; copies into buffer_ only for scalar fallback).
  const std::byte* Bytes(uint64_t row, StopCheck& stop) {
    if (is_const_) return ConstBytes();
    const auto run = flat_->runs[row];
    if (run.size == 0) return nullptr;
    if (contiguous_) return contiguous_ + run.first * sizeof(T);
    buffer_.resize(run.size);
    for (uint64_t i = 0; i < run.size; ++i) {
      if (i % kElementBlock == 0) stop.Add(std::min(kElementBlock, run.size - i) * sizeof(T));
      buffer_[i] = ReadFloatLane<T>(flat_->elements, run.first + i);
    }
    return reinterpret_cast<const std::byte*>(buffer_.data());
  }

  // Reuses norm_sq when consecutive rows refer to the exact same ListRun (e.g., CROSS JOIN with a single query vector).
  std::optional<T> CachedNormSq(uint64_t row, const std::byte* bytes, uint64_t n, StopCheck& stop) {
    if (is_const_) return const_norm_sq_;
    const auto run = flat_->runs[row];
    if (cached_valid_ && run.first == cached_first_ && run.size == cached_size_) {
      if (cached_has_norm_sq_) return cached_norm_sq_;
      if (cached_repeated_) {
        cached_norm_sq_ = NormSq<T>(bytes, n, stop);
        cached_has_norm_sq_ = true;
        return cached_norm_sq_;
      }
      return std::nullopt;
    }
    cached_valid_ = true;
    cached_first_ = run.first;
    cached_size_ = run.size;
    cached_has_null_ = false;
    cached_has_norm_sq_ = false;
    cached_repeated_ = false;
    return std::nullopt;
  }

 private:
  bool is_const_ = false;
  bool const_failed_ = false;
  bool const_valid_ = false;
  bool const_has_null_ = false;
  T const_norm_sq_ = T(0);
  Vector vec_{};  // Must outlive flat_, which stores a const Vector& reference.
  std::optional<FlatLists> flat_;
  const std::byte* contiguous_ = nullptr;
  std::pmr::vector<T> buffer_;
  bool cached_valid_ = false;
  uint64_t cached_first_ = 0;
  uint64_t cached_size_ = 0;
  bool cached_has_null_ = false;
  bool cached_has_norm_sq_ = false;
  bool cached_repeated_ = false;
  T cached_norm_sq_ = T(0);
};

template <class T>
int64_t PackFloat(T value) {
  if constexpr (std::is_same_v<T, float>) return static_cast<int64_t>(std::bit_cast<int32_t>(value));
  else return std::bit_cast<int64_t>(value);
}

template <class T>
Vector ComputeTyped(KernelScratch& scratch, size_t slot, const BoundExpr& expr, std::span<const Column> batch,
                    uint64_t begin, uint64_t count, Selection selection) {
  const auto op = static_cast<ListVectorOp>(expr.value);
  const bool unary = (op == kVecNorm);
  const bool cosine = (op == kVecCosineSimilarity || op == kVecCosineDistance);
  auto* resource = scratch.slots.get_allocator().resource();

  if (count == 0 || (selection && selection->empty())) {
    auto& out = scratch.slots[slot];
    out.validity.assign((count + 7) / 8, 0);
    out.errors.assign((count + 7) / 8, 0);
    out.values.assign(count, 0);
    Vector result;
    result.kind = Vector::Integers;
    result.values = reinterpret_cast<const std::byte*>(out.values.data());
    result.validity = out.validity.data();
    return result;
  }

  StopCheck stop(scratch.query, kListsCancelled);
  FloatListInput<T> left(resource);
  FloatListInput<T> right(resource);
  left.Init(scratch, *expr.left, batch, begin, count, selection, cosine, stop);
  if (!unary) right.Init(scratch, *expr.right, batch, begin, count, selection, cosine, stop);

  // Acquire output slot only after FlatLists/Evaluate finished growing scratch.slots.
  auto& out = scratch.slots[slot];
  out.validity.assign((count + 7) / 8, 0);
  out.errors.assign((count + 7) / 8, 0);
  out.values.assign(count, 0);
  bool any_errors = false;

  const auto set_value = [&](uint64_t row, T value) {
    bits::SetBitTo(out.validity.data(), static_cast<int64_t>(row), true);
    out.values[row] = PackFloat(value);
  };
  const auto fail_row = [&](uint64_t row) {
    bits::SetBitTo(out.validity.data(), static_cast<int64_t>(row), true);
    bits::SetBitTo(out.errors.data(), static_cast<int64_t>(row), true);
    any_errors = true;
  };

  const auto for_rows = [&](const auto& fn) {
    if (selection) {
      for (const uint64_t row : *selection) fn(row);
    } else {
      for (uint64_t row = 0; row < count; ++row) fn(row);
    }
  };

  if (unary) {
    for_rows([&](uint64_t row) {
      stop.Add(sizeof(ListRun));
      if (left.Failed(row)) return fail_row(row);
      if (!left.Has(row)) return;
      if (left.HasNull(row, stop)) return fail_row(row);
      const uint64_t n = left.Size(row);
      if (n == 0) return set_value(row, T(0));
      const std::byte* a = left.Bytes(row, stop);
      set_value(row, Norm<T>(a, n, stop));
    });
  } else {
    for_rows([&](uint64_t row) {
      stop.Add(sizeof(ListRun));
      if ((!left.Failed(row) && !left.Has(row)) || (!right.Failed(row) && !right.Has(row))) return;
      if (left.Failed(row) || right.Failed(row)) return fail_row(row);
      const uint64_t na = left.Size(row);
      const uint64_t nb = right.Size(row);
      if (na != nb) return fail_row(row);
      if (left.HasNull(row, stop) || right.HasNull(row, stop)) return fail_row(row);
      if (na == 0) {
        if (cosine) return;  // NULL for empty lists, matching DuckDB
        if (op == kVecNegativeInnerProduct) return set_value(row, -T(0));
        return set_value(row, T(0));
      }
      const std::byte* a = left.Bytes(row, stop);
      const std::byte* b = right.Bytes(row, stop);
      switch (op) {
        case kVecInnerProduct:
          set_value(row, Dot<T>(a, b, na, stop));
          return;
        case kVecNegativeInnerProduct:
          set_value(row, -Dot<T>(a, b, na, stop));
          return;
        case kVecDistance:
          set_value(row, Distance<T>(a, b, na, stop));
          return;
        case kVecCosineSimilarity:
        case kVecCosineDistance: {
          T sim;
          if (right.is_const()) {
            sim = CosineKnownNormB<T>(a, b, na, right.ConstNormSq(), stop);
          } else if (left.is_const()) {
            sim = CosineKnownNormB<T>(b, a, na, left.ConstNormSq(), stop);
          } else if (auto nb_sq = right.CachedNormSq(row, b, na, stop)) {
            sim = CosineKnownNormB<T>(a, b, na, *nb_sq, stop);
          } else {
            sim = CosineBoth<T>(a, b, na, stop);
          }
          set_value(row, op == kVecCosineDistance ? (std::isnan(sim) ? sim : T(1) - sim) : sim);
          return;
        }
        case kVecNorm:
          return;
      }
    });
  }

  Vector result;
  result.kind = Vector::Integers;
  result.values = reinterpret_cast<const std::byte*>(out.values.data());
  result.validity = out.validity.data();
  if (any_errors) result.errors = out.errors.data();
  return result;
}

}  // namespace

Vector ComputeListVector(KernelScratch& scratch, size_t slot, const BoundExpr& expr, std::span<const Column> batch,
                         uint64_t begin, uint64_t count, Selection selection) {
  if (expr.type == Type::Float32) {
    return ComputeTyped<float>(scratch, slot, expr, batch, begin, count, selection);
  }
  return ComputeTyped<double>(scratch, slot, expr, batch, begin, count, selection);
}

std::string ListVectorFailure(KernelScratch& scratch, const BoundExpr& expr, std::span<const Column> batch,
                              uint64_t begin, uint64_t count, uint64_t row) {
  const auto op = static_cast<ListVectorOp>(expr.value);
  const std::string name = ListVectorName(op);
  StopCheck stop(scratch.query, kListsCancelled);

  scratch.next = 0;
  const bool left_const = IsPureConstantList(*expr.left);
  const uint64_t left_count = left_const ? 1 : count;
  const uint32_t left_rows[1] = {left_const ? 0u : static_cast<uint32_t>(row)};
  const uint64_t left_row = left_const ? 0 : row;
  const auto lv = Evaluate(scratch, *expr.left, batch, begin, left_count, Selection(left_rows));
  const FlatLists left(scratch, *expr.left, lv, left_count, Selection(left_rows));
  if (op == kVecNorm) {
    if (HasNullInRun(left.elements, left.runs[left_row], stop)) return name + ": argument cannot contain NULL values";
    return name + ": invalid list argument";
  }

  const bool right_const = IsPureConstantList(*expr.right);
  const uint64_t right_count = right_const ? 1 : count;
  const uint32_t right_rows[1] = {right_const ? 0u : static_cast<uint32_t>(row)};
  const uint64_t right_row = right_const ? 0 : row;
  const auto rv = Evaluate(scratch, *expr.right, batch, begin, right_count, Selection(right_rows));
  const FlatLists right(scratch, *expr.right, rv, right_count, Selection(right_rows));
  if (HasNullInRun(left.elements, left.runs[left_row], stop)) return name + ": left argument cannot contain NULL values";
  if (HasNullInRun(right.elements, right.runs[right_row], stop)) return name + ": right argument cannot contain NULL values";
  const uint64_t na = left.runs[left_row].size;
  const uint64_t nb = right.runs[right_row].size;
  if (na != nb) {
    return name + ": list dimensions must be equal, got left length '" + std::to_string(na) + "' and right length '" +
           std::to_string(nb) + "'";
  }
  return name + ": invalid list argument";
}

}  // namespace quixote::detail
