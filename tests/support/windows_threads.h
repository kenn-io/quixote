// SPDX-License-Identifier: MIT
// What the threads of this process do on Windows, and where they are. The functions are in windows_threads.cc, since the headers of Windows
// have names that tests use as well. quixote_ends_if_stuck() in CMakeLists.txt adds that file to a test.
#pragma once
#include <chrono>
#include <cstdint>
#include <optional>
#include <string>
#include <vector>

struct WindowsThread {
  uint32_t id;
  uint32_t switches;       // How often it has got a processor.
  uint32_t state, reason;  // What it does, and if it waits, for what. The numbers of KTHREAD_STATE and KWAIT_REASON.
  static constexpr uint32_t kEnded = 4, kWaits = 5, kWaitsForGate = 8;
  // A worker of the pool that Windows itself keeps in each process, with nothing to do. On some machines one of them wakes every second.
  // Nothing here waits for a queue like that.
  bool IdlesInPool() const noexcept { return state == kWaits && reason == 15; }
  // Whether it runs, waits for a processor, or for the system: for the disk or for a page of memory.
  bool Wants() const noexcept {
    if (state == kEnded) return false;  // Nobody has joined it yet.
    return (state != kWaits && state != kWaitsForGate) || reason <= 2 || (reason >= 7 && reason <= 9);
  }
};

// Lists the threads of all processes for this, which takes some milliseconds. Nothing if it fails.
std::optional<std::vector<WindowsThread>> WindowsThreads();

// The stacks of all other threads, with the names of the functions if the program was linked with -debug. Without debug information in the
// objects, a function that only one file knows has no name there. Then this prints the one before it, and how far behind its start the
// address is: several thousand bytes can be another function.
std::string WindowsStacks();

// What all threads of this process together have used of the processors.
std::chrono::nanoseconds WindowsProcessorTime();
