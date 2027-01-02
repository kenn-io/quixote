// SPDX-License-Identifier: MIT
// Ends a test whose threads all wait for each other. A time limit does that, too, but it also ends a test that is only slow because other
// programs have the processors: some of these tests hand over from thread to thread 200,000 times, and wait for a processor each time. What
// the threads do tells the two apart. Where processors are short, some thread always wants one. Where all are stuck, none does.
//
// Not for a test that sleeps for long or waits for another process: then no thread of its own wants a processor either.
#pragma once
#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <functional>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <utility>
#include <vector>
#if defined(__linux__)
#include <ctime>
#include <filesystem>
#include <fstream>
#include <system_error>
#elif defined(__APPLE__)
#include <ctime>
#include <mach/mach.h>
#include <pthread.h>
#elif defined(_WIN32)
#include "windows_threads.h"
#endif

#include "native_thread_id.h"
#include "stack_guard.h"

struct ThreadState {
  uint64_t id;
  uint64_t ran;  // Has another value once the thread has run again.
  bool wants;    // Whether it runs, waits for a processor, or for the disk.
  bool operator==(const ThreadState&) const = default;
};

// All threads of this process but the one that asks. Nothing if the system does not say.
inline std::optional<std::vector<ThreadState>> OtherThreads() {
  std::vector<ThreadState> threads;
#if defined(__linux__)
  std::error_code error;
  for (std::filesystem::directory_iterator task("/proc/self/task", error), end; !error && task != end; task.increment(error)) {
    ThreadState thread{std::strtoull(task->path().filename().c_str(), nullptr, 10), 0, false};
    if (thread.id == quixote::detail::NativeThreadID()) continue;
    std::ifstream status(task->path() / "status");  // Empty if the thread has ended meanwhile.
    for (std::string line; std::getline(status, line);) {
      if (line.starts_with("State:")) thread.wants = line.find_first_of("RD", 6) != line.npos && line.find_first_of("RD", 6) < line.find('(');
      if (const auto at = line.find("ctxt_switches:"); at != line.npos) thread.ran += std::strtoull(line.c_str() + at + 14, nullptr, 10);
    }
    threads.push_back(thread);
  }
  if (error) return {};
  return threads;
#elif defined(__APPLE__)
  thread_act_array_t ports = nullptr;
  mach_msg_type_number_t count = 0;
  if (task_threads(mach_task_self(), &ports, &count) != KERN_SUCCESS) return {};
  const auto self = pthread_mach_thread_np(pthread_self());
  for (mach_msg_type_number_t i = 0; i < count; ++i) {
    thread_basic_info_data_t info{};
    mach_msg_type_number_t size = THREAD_BASIC_INFO_COUNT;
    if (ports[i] != self && thread_info(ports[i], THREAD_BASIC_INFO, reinterpret_cast<thread_info_t>(&info), &size) == KERN_SUCCESS) {
      const auto microseconds = [](const time_value_t& time) { return static_cast<uint64_t>(time.seconds) * 1'000'000 + static_cast<uint64_t>(time.microseconds); };
      threads.push_back({ports[i], microseconds(info.user_time) + microseconds(info.system_time),
                         info.run_state == TH_STATE_RUNNING || info.run_state == TH_STATE_UNINTERRUPTIBLE});
    }
    mach_port_deallocate(mach_task_self(), ports[i]);
  }
  vm_deallocate(mach_task_self(), reinterpret_cast<vm_address_t>(ports), count * sizeof(*ports));
  return threads;
#elif defined(_WIN32)
  const auto all = WindowsThreads();
  if (!all) return {};
  for (const auto& thread : *all)
    if (thread.id != quixote::detail::NativeThreadID() && !thread.IdlesInPool()) threads.push_back({thread.id, thread.switches, thread.Wants()});
  return threads;
#else
  return {};
#endif
}

// What all threads of this process together have used of the processors.
inline std::chrono::nanoseconds ProcessorTime() {
#if defined(_WIN32)
  FILETIME made{}, over{}, kernel{}, user{};
  GetProcessTimes(GetCurrentProcess(), &made, &over, &kernel, &user);
  const auto time = [](FILETIME part) { return std::chrono::nanoseconds(((uint64_t{part.dwHighDateTime} << 32) | part.dwLowDateTime) * 100); };
  return time(kernel) + time(user);
#else
  timespec used{};
  clock_gettime(CLOCK_PROCESS_CPUTIME_ID, &used);
  return std::chrono::seconds(used.tv_sec) + std::chrono::nanoseconds(used.tv_nsec);
#endif
}

// Counts the looks, one after the other, at which no thread wanted to run or had run since the look before.
class QuietLooks {
 public:
  int Look(std::optional<std::vector<ThreadState>> threads) {
    const bool moves = !threads || std::ranges::any_of(*threads, &ThreadState::wants) || threads != before_;
    before_ = std::move(threads);
    return quiet_ = moves ? 0 : quiet_ + 1;
  }

 private:
  std::optional<std::vector<ThreadState>> before_;
  int quiet_ = 0;
};

class EndIfStuck {
 public:
  struct Limits {
    std::chrono::milliseconds between{100};
    int looks = 100;
    std::chrono::milliseconds processor{};
  };

  // `processor` is the most that all its threads together may use of the processors, for a test that runs on and on. Other programs do not
  // make it more. A program that is not optimized or has a sanitizer can need far more, and has only the limit of CTest.
  explicit EndIfStuck(std::chrono::seconds processor)
      : EndIfStuck({.processor = quixote::detail::kFrameScale > 1 ? std::chrono::hours(1) : processor}, &Abort) {}
  EndIfStuck(Limits limits, std::function<void(const std::string&)> then)
      : watch_([this, limits, then = std::move(then)] { Watch(limits, then); }) {}
  ~EndIfStuck() {
    {
      std::lock_guard lock(mutex_);
      over_ = true;
    }
    ended_.notify_all();
    watch_.join();
  }

 private:
  // macOS writes a report with the stacks of all threads then, which CI keeps. On Windows they come here.
  static void Abort(const std::string& why) {
    std::fprintf(stderr, "%s\n", why.c_str());
#if defined(_WIN32)
    std::fprintf(stderr, "%s", WindowsStacks().c_str());
    std::fflush(stderr);
    std::_Exit(3);
#else
    std::abort();
#endif
  }

  void Watch([[maybe_unused]] const Limits& limits, [[maybe_unused]] const std::function<void(const std::string&)>& then) {
#if defined(__linux__) || defined(__APPLE__) || defined(_WIN32)
    QuietLooks quiet;
    std::unique_lock lock(mutex_);
    while (!ended_.wait_for(lock, limits.between, [&] { return over_; })) {
      std::string why;
      if (quiet.Look(OtherThreads()) >= limits.looks)
        why = "This test is stuck. No thread of it has run or wanted to run at " + std::to_string(limits.looks) + " looks.";
      if (const auto used = ProcessorTime(); used > limits.processor)
        why = "This test does not come to an end. It has used the processors for " +
              std::to_string(std::chrono::duration_cast<std::chrono::seconds>(used).count()) + " seconds.";
      if (why.empty()) continue;
      lock.unlock();
      then(why);
      return;
    }
#endif
  }

  std::mutex mutex_;
  std::condition_variable ended_;
  bool over_ = false;
  std::thread watch_;  // The last one, because it uses the others.
};
