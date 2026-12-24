// SPDX-License-Identifier: MIT
#include "failing_new.h"
#include <cstdlib>
#include <new>
#include <utility>

namespace {
// Windows frees aligned allocations separately; elsewhere free() handles both.
void FreeAligned(void* ptr) noexcept {
#if defined(_WIN32)
  _aligned_free(ptr);
#else
  std::free(ptr);
#endif
}
thread_local int remaining = -1;
thread_local bool only_one = false;
thread_local int failures = 0;
thread_local std::size_t call_bytes = 0;
thread_local void (*call_before)(void*) = nullptr;
thread_local void* call_argument = nullptr;
void CheckAllocation(std::size_t size) {
  // Cleared first: the call may allocate too.
  if (call_before && size >= call_bytes) std::exchange(call_before, nullptr)(call_argument);
  if (remaining == 0) {
    ++failures;
    if (only_one) remaining = -1;
    throw std::bad_alloc();
  }
  if (remaining > 0) --remaining;
}
}
void FailNewAfter(int count) noexcept { remaining = count; only_one = false; }
void FailOneNewAfter(int count) noexcept { remaining = count; only_one = true; }
int FailedNewCount() noexcept { return failures; }
void CallBeforeNew(std::size_t bytes, void (*call)(void*), void* argument) noexcept {
  call_bytes = bytes;
  call_before = call;
  call_argument = argument;
}
void* operator new(std::size_t size) {
  CheckAllocation(size);
  if (auto* ptr = std::malloc(size ? size : 1)) return ptr;
  throw std::bad_alloc();
}
void* operator new[](std::size_t size) { return ::operator new(size); }
void* operator new(std::size_t size, std::align_val_t alignment) {
  CheckAllocation(size);
  void* ptr = nullptr;
  // PMR byte/bitmap containers can request alignment 1. posix_memalign also
  // requires a multiple of sizeof(void*); rounding up still meets the request.
  const auto requested = static_cast<std::size_t>(alignment);
  const auto actual = requested < sizeof(void*) ? sizeof(void*) : requested;
#if defined(_WIN32)
  if ((ptr = _aligned_malloc(size ? size : 1, actual))) return ptr;
#else
  if (posix_memalign(&ptr, actual, size ? size : 1) == 0) return ptr;
#endif
  throw std::bad_alloc();
}
void* operator new[](std::size_t size, std::align_val_t alignment) { return ::operator new(size, alignment); }
// The nothrow forms must come from this allocator too: the replaced deletes below free
// every pointer with std::free or FreeAligned (std::stable_partition, for example, uses nothrow new).
void* operator new(std::size_t size, const std::nothrow_t&) noexcept {
  try { return ::operator new(size); } catch (...) { return nullptr; }
}
void* operator new[](std::size_t size, const std::nothrow_t&) noexcept {
  try { return ::operator new(size); } catch (...) { return nullptr; }
}
void* operator new(std::size_t size, std::align_val_t alignment, const std::nothrow_t&) noexcept {
  try { return ::operator new(size, alignment); } catch (...) { return nullptr; }
}
void* operator new[](std::size_t size, std::align_val_t alignment, const std::nothrow_t&) noexcept {
  try { return ::operator new(size, alignment); } catch (...) { return nullptr; }
}
void operator delete(void* ptr, const std::nothrow_t&) noexcept { std::free(ptr); }
void operator delete[](void* ptr, const std::nothrow_t&) noexcept { std::free(ptr); }
void operator delete(void* ptr, std::align_val_t, const std::nothrow_t&) noexcept { FreeAligned(ptr); }
void operator delete[](void* ptr, std::align_val_t, const std::nothrow_t&) noexcept { FreeAligned(ptr); }
void operator delete(void* ptr) noexcept { std::free(ptr); }
void operator delete[](void* ptr) noexcept { std::free(ptr); }
void operator delete(void* ptr, std::size_t) noexcept { std::free(ptr); }
void operator delete[](void* ptr, std::size_t) noexcept { std::free(ptr); }
void operator delete(void* ptr, std::align_val_t) noexcept { FreeAligned(ptr); }
void operator delete[](void* ptr, std::align_val_t) noexcept { FreeAligned(ptr); }
void operator delete(void* ptr, std::size_t, std::align_val_t) noexcept { FreeAligned(ptr); }
void operator delete[](void* ptr, std::size_t, std::align_val_t) noexcept { FreeAligned(ptr); }
