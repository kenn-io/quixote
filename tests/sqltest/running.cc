// SPDX-License-Identifier: MIT
#include "running.h"

#include <array>
#include <atomic>
#include <csignal>
#include <cstdint>
#include <cstring>
#include <stdexcept>
#ifdef _WIN32
#include <io.h>
#else
#include <unistd.h>
#endif

namespace sqltest {
namespace {
// A signal handler reads these, so there are only atomics that need no lock.
struct Slot {
  std::atomic<const char*> path = nullptr;
  std::atomic<std::size_t> line = 0;
  std::atomic<uint64_t> since = 0;
};
static_assert(std::atomic<const char*>::is_always_lock_free && std::atomic<std::size_t>::is_always_lock_free);
std::array<Slot, kMostRunning> slots;
std::atomic<uint64_t> started = 0;

std::atomic<bool> named = false;

// What a signal handler has to say. It goes out in one piece, because other threads can write at the same time.
class Words {
 public:
  void Add(const char* text) {
    for (; *text; ++text) {
      if (size_ == sizeof(text_)) Write();
      text_[size_++] = *text;
    }
  }
  void Add(std::size_t number) {
    char digits[24], *at = digits + sizeof(digits) - 1;
    *at = 0;
    do *--at = static_cast<char>('0' + number % 10);
    while (number /= 10);
    Add(at);
  }
  bool HasRoom(std::size_t size) const { return size <= sizeof(text_) - size_; }
  void Write() {
#ifdef _WIN32
    (void)_write(2, text_, static_cast<unsigned>(size_));
#else
    for (std::size_t done = 0; done < size_;) {
      const auto n = write(STDERR_FILENO, text_ + done, size_ - done);
      if (n <= 0) break;
      done += static_cast<std::size_t>(n);
    }
#endif
    size_ = 0;
  }

 private:
  char text_[4096];  // A small part of the stack that a sanitizer has for its handlers.
  std::size_t size_ = 0;
};

// Only calls what a signal handler may call.
void NameAll() {
  named = true;
  Words words;
  bool any = false;
  for (const auto& slot : slots) {
    const char* const path = slot.path;
    if (!path) continue;
    if (!words.HasRoom(std::strlen(path) + 64)) words.Write();  // Many files. Each line stays whole.
    words.Add(any ? "  " : "\nThese tests had not ended:\n  ");
    any = true;
    words.Add(path);
    words.Add(":");
    words.Add(slot.line);
    words.Add("\n");
  }
  words.Write();
}

constexpr int kSignals[] = {SIGSEGV, SIGABRT, SIGFPE, SIGILL, SIGINT, SIGTERM
#ifndef _WIN32
                            , SIGBUS
#endif
};
#ifdef _WIN32
void Handle(int signal) {
  NameAll();
  std::signal(signal, SIG_DFL);
  // A fault happens again as soon as this returns, and abort() goes on by itself.
  if (signal == SIGINT || signal == SIGTERM) std::raise(signal);
}
#else
// What was there before, such as the handler of a sanitizer, which then writes its report.
struct sigaction before[NSIG];

void Handle(int signal, siginfo_t* info, void*) {
  NameAll();
  sigaction(signal, &before[signal], nullptr);
  // A fault happens again as soon as this returns. A signal that somebody sent does not.
  if (info->si_code <= 0 || signal == SIGINT || signal == SIGTERM) raise(signal);
}
#endif
}  // namespace

Running::Running(const char* path) {
  for (slot_ = 0; slot_ < slots.size(); ++slot_) {
    const char* nobody = nullptr;
    if (!slots[slot_].path.compare_exchange_strong(nobody, path)) continue;
    slots[slot_].since = ++started;
    return;
  }
  throw std::logic_error("too many files at a time");
}

Running::~Running() {
  slots[slot_].line = 0;
  slots[slot_].path = nullptr;
}

void Running::At(std::size_t line) { slots[slot_].line = line; }

std::string LongestRunning() {
  std::string longest;
  uint64_t since = UINT64_MAX;
  for (const auto& slot : slots) {
    const char* const path = slot.path;
    if (!path || slot.since >= since) continue;
    since = slot.since;
    longest = std::string(path) + ":" + std::to_string(slot.line);
  }
  return longest;
}

bool NamedRunning() { return named; }

void NameRunningAtTheEnd() {
  for (const int signal : kSignals) {
#ifdef _WIN32
    std::signal(signal, Handle);
#else
    struct sigaction action {};
    action.sa_sigaction = Handle;
    action.sa_flags = SA_SIGINFO | SA_ONSTACK;
    sigaction(signal, &action, &before[signal]);
    // Such as the interrupt of a program that a shell runs in the background. It does not end the program.
    if (before[signal].sa_handler == SIG_IGN) sigaction(signal, &before[signal], nullptr);
#endif
  }
}
}  // namespace sqltest
