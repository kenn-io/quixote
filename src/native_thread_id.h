// SPDX-License-Identifier: MIT
#pragma once
#include <cstdint>
#if defined(_WIN32)
// Declared as in processthreadsapi.h, so headers need not include windows.h.
extern "C" __declspec(dllimport) unsigned long __stdcall GetCurrentThreadId();
#elif defined(__APPLE__)
#include <pthread.h>
#else
#include <sys/syscall.h>
#include <unistd.h>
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
#else
    return uint64_t(syscall(SYS_gettid));
#endif
  }();
  return id;
}
}  // namespace quixote::detail
