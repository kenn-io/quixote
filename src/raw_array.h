// SPDX-License-Identifier: MIT
#pragma once
#include <algorithm>
#include <cstddef>
#include <cstring>
#include <memory_resource>
#include <type_traits>
#include <utility>

namespace quixote::detail {
template <class T>
class RawArray {
  static_assert(std::is_trivially_copyable_v<T>);
 public:
  explicit RawArray(std::pmr::memory_resource* r) noexcept : resource_(r) {}
  RawArray(const RawArray&) = delete;
  RawArray& operator=(const RawArray&) = delete;
  RawArray(RawArray&& other) noexcept
      : resource_(other.resource_), data_(std::exchange(other.data_, nullptr)),
        size_(std::exchange(other.size_, 0)), capacity_(std::exchange(other.capacity_, 0)) {}
  RawArray& operator=(RawArray&& other) noexcept {
    if (this == &other) return *this;
    Release();
    resource_ = other.resource_;
    data_ = std::exchange(other.data_, nullptr);
    size_ = std::exchange(other.size_, 0);
    capacity_ = std::exchange(other.capacity_, 0);
    return *this;
  }
  ~RawArray() { Release(); }

  std::pmr::memory_resource* resource() const noexcept { return resource_; }
  T* data() noexcept { return data_; }
  const T* data() const noexcept { return data_; }
  size_t size() const noexcept { return size_; }
  size_t capacity() const noexcept { return capacity_; }
  bool empty() const noexcept { return size_ == 0; }
  T* begin() noexcept { return data_; }
  T* end() noexcept { return data_ + size_; }
  const T* begin() const noexcept { return data_; }
  const T* end() const noexcept { return data_ + size_; }
  T& operator[](size_t i) noexcept { return data_[i]; }
  const T& operator[](size_t i) const noexcept { return data_[i]; }
  T& back() noexcept { return data_[size_ - 1]; }
  const T& back() const noexcept { return data_[size_ - 1]; }

  void reserve(size_t n) {
    if (n <= capacity_) return;
    auto* next = static_cast<T*>(resource_->allocate(n * sizeof(T), alignof(T)));
    if (size_) std::memcpy(next, data_, size_ * sizeof(T));
    if (data_) resource_->deallocate(data_, capacity_ * sizeof(T), alignof(T));
    data_ = next;
    capacity_ = n;
  }
  void resize_uninitialized(size_t n) {
    if (n > capacity_) reserve(n);
    size_ = n;
  }
  void resize(size_t n) {
    const auto old = size_;
    if (n > capacity_) reserve(capacity_ ? std::max(n, capacity_ * 2) : n);
    size_ = n;
    if (n > old) std::memset(data_ + old, 0, (n - old) * sizeof(T));
  }
  void resize(size_t n, T value) {
    const auto old = size_;
    if (n > capacity_) reserve(capacity_ ? std::max(n, capacity_ * 2) : n);
    size_ = n;
    if (n > old) std::fill_n(data_ + old, n - old, value);
  }
  void append(const T* values, size_t count) {
    if (size_ + count > capacity_) reserve(std::max(size_ + count, capacity_ * 2));
    if (count) std::memcpy(data_ + size_, values, count * sizeof(T));
    size_ += count;
  }
  void push_back(T value) {
    if (size_ == capacity_) reserve(capacity_ ? capacity_ * 2 : 64);
    data_[size_++] = value;
  }

  void Release() noexcept {
    if (data_) resource_->deallocate(data_, capacity_ * sizeof(T), alignof(T));
    data_ = nullptr;
    size_ = capacity_ = 0;
  }
 private:
  std::pmr::memory_resource* resource_;
  T* data_ = nullptr;
  size_t size_ = 0, capacity_ = 0;
};
}  // namespace quixote::detail
