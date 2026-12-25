// SPDX-License-Identifier: MIT
#pragma once
#include <atomic>
#include <cstdint>
#include <list>
#include <memory>
#include <mutex>

namespace quixote::detail {
struct MemoryLedger;

// What a file format learned about files when it opened them. Only the format knows what is
// inside. It holds no file open.
struct OpenedFiles {
  virtual ~OpenedFiles() = default;
  virtual uint64_t bytes() const = 0;  // Can grow while statements read the files.
};

// What the tables of a runtime keep about their files from one statement to the next. They share
// one limit. If it does not suffice, what no statement has used for the longest time goes first.
class KeptFiles {
 public:
  static constexpr uint64_t kMostBytes = 64 << 20;

  // Belongs to one table, and what is in it goes with the table.
  class Place {
   public:
    explicit Place(std::shared_ptr<MemoryLedger> ledger);
    ~Place();
    Place(const Place&) = delete;
    Place& operator=(const Place&) = delete;
    std::shared_ptr<const OpenedFiles> Get() noexcept;  // Null if there is nothing.
    // Replaces what is there. Null, or more than there is room for, leaves nothing.
    void Put(std::shared_ptr<const OpenedFiles> files) noexcept;

   private:
    friend class KeptFiles;
    std::shared_ptr<MemoryLedger> ledger_;
    std::shared_ptr<const OpenedFiles> files_;
    uint64_t bytes_ = 0;  // Of `files_`, when they were last looked at.
    std::list<Place*> entry_;  // Its node, unless that is in `places_`. So moving it never allocates.
    std::list<Place*>::iterator at_;
  };

  uint64_t bytes() const noexcept { return bytes_.load(std::memory_order_relaxed); }
  // Drops the least recently used until the rest has at most this many bytes.
  void Trim(uint64_t most) noexcept;

 private:
  void Count(Place& place) noexcept;
  std::mutex mutex_;
  std::list<Place*> places_;  // Those that hold something. The last one used is in front.
  std::atomic<uint64_t> bytes_{0};  // Changes under the mutex.
};
}  // namespace quixote::detail
