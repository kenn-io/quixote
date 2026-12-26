// SPDX-License-Identifier: MIT
#pragma once
#include <cerrno>
#include <cstddef>
#include <functional>
#include <memory>
#include <system_error>
#include <utility>
#ifdef _WIN32
#ifndef NOMINMAX
#define NOMINMAX
#endif
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#include <windows.h>

#include <process.h>
#else
#include <pthread.h>
#endif

namespace quixote::detail {
// A thread with at least the stack of a Linux thread. Others are smaller, 512 KiB on macOS,
// and an expression that was planned on a main thread must also run here.
class Worker {
 public:
  explicit Worker(std::function<void()> body) {
    constexpr size_t stack = 8 << 20;
    auto start = std::make_unique<std::function<void()>>(std::move(body));
#ifdef _WIN32
    thread_ = reinterpret_cast<HANDLE>(
        _beginthreadex(nullptr, stack, &Run, start.get(), STACK_SIZE_PARAM_IS_A_RESERVATION, nullptr));
    if (!thread_) throw std::system_error(errno, std::generic_category(), "cannot start a worker thread");
#else
    pthread_attr_t attributes;
    size_t size = 0;
    int error = pthread_attr_init(&attributes);
    if (!error) {
      if (pthread_attr_getstacksize(&attributes, &size) == 0 && size < stack)
        (void)pthread_attr_setstacksize(&attributes, stack);
      error = pthread_create(&thread_, &attributes, &Run, start.get());
      pthread_attr_destroy(&attributes);
    }
    if (error) throw std::system_error(error, std::generic_category(), "cannot start a worker thread");
#endif
    (void)start.release();
  }
  Worker(Worker&& other) noexcept : thread_(std::exchange(other.thread_, {})) {}
  Worker(const Worker&) = delete;
  Worker& operator=(const Worker&) = delete;

  void Join() {
#ifdef _WIN32
    WaitForSingleObject(thread_, INFINITE);
    CloseHandle(thread_);
#else
    pthread_join(thread_, nullptr);
#endif
  }

 private:
#ifdef _WIN32
  static unsigned __stdcall Run(void* start) {
    (*std::unique_ptr<std::function<void()>>(static_cast<std::function<void()>*>(start)))();
    return 0;
  }
  HANDLE thread_;
#else
  static void* Run(void* start) {
    (*std::unique_ptr<std::function<void()>>(static_cast<std::function<void()>*>(start)))();
    return nullptr;
  }
  pthread_t thread_;
#endif
};
}  // namespace quixote::detail
