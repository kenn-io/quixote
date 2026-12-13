// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.
#pragma once
#include "quixote/error.h"
#include <bit>
#include <cassert>
#include <cstdint>
#include <cstring>
#include <memory_resource>
#include <new>
#include <type_traits>
#include <utility>

namespace quixote::detail::swiss_util {

template <typename T> T SafeLoadAs(const void* p) {
  T value;
  std::memcpy(&value, p, sizeof(T));
  return value;
}
template <typename T> T SafeLoad(const T* p) { return SafeLoadAs<T>(p); }
template <typename T> void SafeStore(void* p, T value) {
  std::memcpy(p, &value, sizeof(T));
}
inline bool GetBit(const uint8_t* bits, int i) { return bits[i / 8] & (1u << (i % 8)); }
inline void ClearBit(uint8_t* bits, int i) { bits[i / 8] &= ~(1u << (i % 8)); }
namespace bit_util {
// Arrow util.cc scans whole words and skips unset bits. Mask the last word
// without reading beyond the bitmap, including when selecting zero bits.
template <typename Function>
inline void VisitWords(int count, const uint8_t* bits, Function visit) {
  int row = 0;
  for (; count - row >= 64; row += 64)
    visit(row, SafeLoadAs<uint64_t>(bits + row / 8), UINT64_MAX);
  if (const int tail = count - row) {
    uint64_t word = 0;
    std::memcpy(&word, bits + row / 8, (tail + 7) / 8);
    visit(row, word, UINT64_MAX >> (64 - tail));
  }
}

inline int CountSetBits(const uint8_t* bits, int count) {
  int result = 0;
  VisitWords(count, bits, [&](int, uint64_t word, uint64_t mask) {
    result += std::popcount(word & mask);
  });
  return result;
}

template <typename Function>
inline void VisitIndexes(int value, int count, const uint8_t* bits, Function visit) {
  VisitWords(count, bits, [&](int row, uint64_t word, uint64_t mask) {
    word = (value ? word : ~word) & mask;
    while (word) {
      visit(row + std::countr_zero(word));
      word &= word - 1;
    }
  });
}

inline void bits_to_indexes(int value, int count, const uint8_t* bits,
                            int* num_indexes, uint16_t* indexes) {
  int n = 0;
  VisitIndexes(value, count, bits, [&](int row) { indexes[n++] = row; });
  *num_indexes = n;
}
}  // namespace bit_util

// Arrow's padded LIFO temporary-vector stack, with PMR storage and exceptions.
// One owning execution context supplies the resource and reuses this workspace.
class TempVectorStack {
  template <typename> friend class TempVectorHolder;
 public:
  TempVectorStack(std::pmr::memory_resource* resource, uint32_t bytes)
      : resource_(resource), buffer_size_(EstimatedAllocationSize(bytes)),
        buffer_(::new (resource_->allocate(buffer_size_, alignof(uint64_t)))
                    uint8_t[buffer_size_]) {}
  ~TempVectorStack() {
    if (buffer_) resource_->deallocate(buffer_, buffer_size_, alignof(uint64_t));
  }
  TempVectorStack(const TempVectorStack&) = delete;
  TempVectorStack& operator=(const TempVectorStack&) = delete;
  TempVectorStack(TempVectorStack&& other) noexcept
      : resource_(other.resource_), buffer_size_(other.buffer_size_),
        buffer_(std::exchange(other.buffer_, nullptr)) {
    assert(other.top_ == 0);
  }
  std::size_t AllocatedSize() const { return top_; }
 private:
  static std::size_t EstimatedAllocationSize(std::size_t bytes) {
    return ((bytes + 7) & ~std::size_t(7)) + 64 + 2 * sizeof(uint64_t);
  }
  void alloc(uint32_t bytes, uint8_t** data, int* id) {
    const auto size = EstimatedAllocationSize(bytes);
    if (size > buffer_size_ - top_)
      throw EngineError(ErrorCode::ResourceLimit, "grouping temporary workspace exhausted");
    auto* base = buffer_;
    *data = base + top_ + sizeof(uint64_t);
#ifndef NDEBUG
    SafeStore(base + top_, kGuard1);
    SafeStore(base + top_ + size - sizeof(uint64_t), kGuard2);
#endif
    *id = num_vectors_++;
    top_ += size;
  }
  void release(int id, uint32_t bytes) noexcept {
    assert(num_vectors_ == id + 1);
    const auto size = EstimatedAllocationSize(bytes);
    assert(top_ >= size);
    assert(SafeLoadAs<uint64_t>(buffer_ + top_ - sizeof(uint64_t)) == kGuard2);
    top_ -= size;
    assert(SafeLoadAs<uint64_t>(buffer_ + top_) == kGuard1);
    --num_vectors_;
  }
  static constexpr uint64_t kGuard1 = 0x3141592653589793ULL;
  static constexpr uint64_t kGuard2 = 0x0577215664901532ULL;
  std::pmr::memory_resource* resource_;
  std::size_t buffer_size_;
  uint8_t* buffer_;
  std::size_t top_ = 0;
  int num_vectors_ = 0;
};

template <typename T> class TempVectorHolder {
 public:
  TempVectorHolder(TempVectorStack* stack, uint32_t count) : stack_(stack), count_(count) {
    static_assert(std::is_trivially_default_constructible_v<T> &&
                  std::is_trivially_destructible_v<T> && alignof(T) <= alignof(uint64_t));
    uint8_t* storage;
    stack_->alloc(count * sizeof(T), &storage, &id_);
    // Begin the typed array's lifetime in the byte storage without zero-filling.
    data_ = ::new (static_cast<void*>(storage)) T[count];
  }
  ~TempVectorHolder() { stack_->release(id_, count_ * sizeof(T)); }
  TempVectorHolder(const TempVectorHolder&) = delete;
  TempVectorHolder& operator=(const TempVectorHolder&) = delete;
  T* mutable_data() { return data_; }
 private:
  TempVectorStack* stack_;
  uint32_t count_;
  T* data_;
  int id_;
};
}  // namespace quixote::detail::swiss_util
