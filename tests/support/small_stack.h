// SPDX-License-Identifier: MIT
#pragma once
#include <algorithm>
#include <climits>
#include <cstddef>
#include <functional>

#include "check.h"
#include "stack_guard.h"

#ifdef _WIN32
#include <process.h>

#include "win32.h"
#else
#include <pthread.h>
#endif

// What macOS gives a thread that a program starts. Sanitizers need larger frames.
constexpr size_t kSmallStack = quixote::detail::kFrameScale * 512 * 1024;

// Runs `body` on a thread with a stack of this size.
inline void OnSmallStack(std::function<void()> body, size_t size = kSmallStack) {
#ifdef _WIN32
  const auto run = [](void* f) -> unsigned { (*static_cast<std::function<void()>*>(f))(); return 0; };
  const auto thread = reinterpret_cast<HANDLE>(_beginthreadex(nullptr, static_cast<unsigned>(size),
      static_cast<unsigned(__stdcall*)(void*)>(run), &body, STACK_SIZE_PARAM_IS_A_RESERVATION, nullptr));
  CHECK(thread);
  WaitForSingleObject(thread, INFINITE);
  CloseHandle(thread);
#else
  pthread_attr_t attributes;
  pthread_t thread;
  // Linux on ARM gives a thread at least 128 KiB.
  CHECK(pthread_attr_init(&attributes) == 0 && pthread_attr_setstacksize(&attributes, std::max<size_t>(size, PTHREAD_STACK_MIN)) == 0);
  const auto run = [](void* f) -> void* { (*static_cast<std::function<void()>*>(f))(); return nullptr; };
  CHECK(pthread_create(&thread, &attributes, run, &body) == 0);
  CHECK(pthread_join(thread, nullptr) == 0 && pthread_attr_destroy(&attributes) == 0);
#endif
}
