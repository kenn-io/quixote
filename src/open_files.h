// SPDX-License-Identifier: MIT
#pragma once
// Windows has no limit on open files that a program could reach.
#if !defined(_WIN32)
#include <atomic>
#include <cstdint>
#include <functional>
#include <mutex>

namespace quixote::detail {
// An open file that any number of threads read, each at the places that it names. A process may only have so many files open, often 1,024. If the
// process has too many of these, those that nobody reads at the moment are closed, and the next read opens its file again. So no query waits for
// another one to be done with its files.
class SharedDescriptor {
 public:
  // `open` opens the same file again. It throws if it cannot, or if the file is not the same any more.
  SharedDescriptor(int fd, std::function<int()> open);
  ~SharedDescriptor();
  SharedDescriptor(const SharedDescriptor&) = delete;
  SharedDescriptor& operator=(const SharedDescriptor&) = delete;

  // Keeps the file open for a read. Who may not wait for an open gets -1 if it is closed.
  class Use {
   public:
    explicit Use(const SharedDescriptor& file, bool may_open = true) : file_(file), fd_(file.Begin(may_open)) {}
    ~Use() { if (fd_ >= 0) file_.word_.fetch_sub(1, std::memory_order_release); }
    Use(const Use&) = delete;
    Use& operator=(const Use&) = delete;
    operator int() const { return fd_; }

   private:
    const SharedDescriptor& file_;
    const int fd_;
  };

  // How many of these may be open: a quarter of what the process may open. The application has files too, and so have the queries that write to disk.
  static size_t MostOpen();
  // Call this before another file is opened. It closes some if the process has too many.
  static void MakeRoom();
  // Calls `open`, which gives a descriptor, or -1 and sets errno. If the process has too many files open, it closes those of these that nobody reads
  // and tries again, as long as that helps. Others may take the free numbers first.
  static int Open(const std::function<int()>& open);

  // For tests: what happens between a look whether anybody reads a file and taking its descriptor.
  static inline std::function<void()> before_taking;

 private:
  int Begin(bool may_open) const;
  int OpenAgain() const;
  // Gives the descriptor to whoever closes it, or -1 if somebody uses it.
  int TakeIfIdle() const;

  static size_t CloseIdle(size_t wanted, bool all_idle);

  const std::function<int()> open_;
  // The descriptor, or -1, and below it how many use it. Both are in one word, so whoever counts himself as a user knows which descriptor was there in
  // that moment, and nobody takes one that has a user.
  static uint64_t Word(int fd, uint32_t users) { return uint64_t{static_cast<uint32_t>(fd)} << 32 | users; }
  static int Fd(uint64_t word) { return static_cast<int>(static_cast<uint32_t>(word >> 32)); }
  static uint32_t Users(uint64_t word) { return static_cast<uint32_t>(word); }
  mutable std::atomic<uint64_t> word_;
  mutable std::atomic<bool> recent_{true};  // Used since MakeRoom() has last seen it.
  mutable std::mutex opening_;
  const uint64_t epoch_;  // Of the process that has it in its list.
  size_t place_;  // Among all of them.
};
}  // namespace quixote::detail
#endif
