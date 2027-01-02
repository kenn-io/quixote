// SPDX-License-Identifier: MIT
#pragma once

#include <cstddef>
#include <cstring>
#include <span>
#include <string>
#include <type_traits>

#include "flat_lists.h"
#include "kernels.h"

namespace quixote::detail {

// Shared numeric-list helpers (used by vector distance/similarity and matrix functions).
bool HasNullInRun(const Vector& elements, ListRun run, StopCheck& stop);
bool IsPureConstantList(const BoundExpr& expr);

// Pointer to the first contiguous T element (after elements.offset), or nullptr if the vector is scalar/non-contiguous.
template <class T>
inline const std::byte* ContiguousFloatBytes(const Vector& elements) {
  if (!elements.values) return nullptr;
  if constexpr (std::is_same_v<T, float>) {
    if (elements.kind == Vector::Integers32) return elements.values + elements.offset * sizeof(float);
  } else {
    static_assert(std::is_same_v<T, double>);
    if (elements.kind == Vector::Integers) return elements.values + elements.offset * sizeof(double);
  }
  return nullptr;
}

template <class T>
inline T LoadFloatAt(const std::byte* base, uint64_t i) {
  T v;
  std::memcpy(&v, base + i * sizeof(T), sizeof(T));
  return v;
}

const char* ListVectorName(ListVectorOp op);

// Op::ListVector: vector inner product, distance, cosine similarity/distance, and L2 norm on numeric lists.
Vector ComputeListVector(KernelScratch& scratch, size_t slot, const BoundExpr& expr, std::span<const Column> batch,
                         uint64_t begin, uint64_t count, Selection selection);

std::string ListVectorFailure(KernelScratch& scratch, const BoundExpr& expr, std::span<const Column> batch,
                              uint64_t begin, uint64_t count, uint64_t row);

}  // namespace quixote::detail
