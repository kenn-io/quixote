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

  // Keeps the file open for a read.
  class Use {
   public:
    explicit Use(const SharedDescriptor& file) : file_(file), fd_(file.Begin()) {}
    ~Use() { file_.users_.fetch_sub(1, std::memory_order_release); }
    Use(const Use&) = delete;
    Use& operator=(const Use&) = delete;
    operator int() const { return fd_; }

   private:
    const SharedDescriptor& file_;
    const int fd_;
  };

  // Call this before another file is opened. It closes some if the process has too many.
  static void MakeRoom();
  // For an open that has failed with this error: whether it can try again, as the process had too many files open and some of these are closed now.
  static bool MakeRoomAfter(int error);

 private:
  int Begin() const;
  int OpenAgain() const;
  // Gives the descriptor to whoever closes it, or -1 if somebody reads the file.
  int TakeIfIdle() const;

  static size_t CloseIdle(size_t wanted, bool all_idle);

  const std::function<int()> open_;
  mutable std::atomic<int> fd_;
  mutable std::atomic<uint32_t> users_{0};
  mutable std::atomic<bool> recent_{true};  // Used since MakeRoom() has last seen it.
  mutable std::mutex opening_;
  size_t place_;  // Among all of them.
};
}  // namespace quixote::detail
#endif
