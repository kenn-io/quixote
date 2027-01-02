// SPDX-License-Identifier: MIT
#pragma once
#include <cstdint>
#if defined(_WIN32)
// Declared as in processthreadsapi.h, so headers need not include windows.h.
extern "C" __declspec(dllimport) unsigned long __stdcall GetCurrentThreadId();
#elif defined(__APPLE__)
#include <pthread.h>
#elif defined(__linux__)
#include <sys/syscall.h>
#include <unistd.h>
#else
#include <atomic>
#endif

namespace quixote::detail {
inline uint64_t NativeThreadID() noexcept {
  thread_local const uint64_t id = [] {
#if defined(_WIN32)
    return uint64_t(GetCurrentThreadId());
#elif defined(__APPLE__)
    uint64_t value = 0;
    pthread_threadid_np(nullptr, &value);
    return value;
#elif defined(__linux__)
    return uint64_t(syscall(SYS_gettid));
#else
    static std::atomic<uint64_t> next{1};
    return next.fetch_add(1, std::memory_order_relaxed);
#endif
  }();
  return id;
}
}  // namespace quixote::detail
