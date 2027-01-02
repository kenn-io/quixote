// SPDX-License-Identifier: MIT
#include "open_files.h"

#if !defined(_WIN32)
#include <algorithm>
#include <cerrno>
#include <utility>
#include <vector>

#include <sys/resource.h>
#include <unistd.h>

namespace quixote::detail {
namespace {
struct AllFiles {
  std::mutex mutex;  // Of the next two. Nobody opens or closes a file while it holds it.
  std::vector<SharedDescriptor*> files;
  size_t hand = 0;  // Where MakeRoom() goes on.
  std::atomic<size_t> open{0};
};
// It never goes, as a file can be closed while the process ends.
AllFiles& All() {
  static auto& all = *new AllFiles;
  return all;
}

// A quarter of what the process may open. The application has files too, and so have the queries that write to disk.
size_t MostOpen() {
  rlimit limit;
  if (::getrlimit(RLIMIT_NOFILE, &limit) != 0 || limit.rlim_cur == RLIM_INFINITY) return SIZE_MAX;
  return std::max<size_t>(static_cast<size_t>(limit.rlim_cur) / 4, 8);
}
}  // namespace

SharedDescriptor::SharedDescriptor(int fd, std::function<int()> open) : open_(std::move(open)), fd_(fd) {
  auto& all = All();
  {
    std::lock_guard lock(all.mutex);
    place_ = all.files.size();
    all.files.push_back(this);
  }
  all.open.fetch_add(1, std::memory_order_relaxed);
}

SharedDescriptor::~SharedDescriptor() {
  auto& all = All();
  {
    std::lock_guard lock(all.mutex);
    all.files.back()->place_ = place_;
    all.files[place_] = all.files.back();
    all.files.pop_back();
  }
  if (const int fd = fd_.load(std::memory_order_relaxed); fd >= 0) {
    ::close(fd);
    all.open.fetch_sub(1, std::memory_order_relaxed);
  }
}

void SharedDescriptor::MakeRoom() {
  auto& all = All();
  const auto most = MostOpen();
  const auto open = all.open.load(std::memory_order_relaxed);
  if (open < most) return;
  // A few more than needed, so that not every open has to look for one.
  CloseIdle(open - most + 1 + most / 16, false);
}

bool SharedDescriptor::MakeRoomAfter(int error) { return (error == EMFILE || error == ENFILE) && CloseIdle(SIZE_MAX, true) > 0; }

size_t SharedDescriptor::CloseIdle(size_t wanted, bool all_idle) {
  auto& all = All();
  std::vector<int> idle;
  {
    std::lock_guard lock(all.mutex);
    // The first time around it leaves out those that somebody has used since the last look.
    for (size_t looks = 2 * all.files.size(); looks && wanted; --looks) {
      const auto& file = *all.files[all.hand++ % all.files.size()];
      if (file.recent_.exchange(false, std::memory_order_relaxed) && !all_idle) continue;
      if (const int fd = file.TakeIfIdle(); fd >= 0) idle.push_back(fd), --wanted;
    }
  }
  for (const int fd : idle) ::close(fd);
  all.open.fetch_sub(idle.size(), std::memory_order_relaxed);
  return idle.size();
}

// Either it sees the user that Begin() has counted, or Begin() sees that the descriptor is gone.
int SharedDescriptor::TakeIfIdle() const {
  if (users_.load()) return -1;
  const int fd = fd_.exchange(-1);
  if (fd < 0 || !users_.load()) return fd;
  // Somebody came in between. They can have opened the file again already, and then this one is the one too many.
  int none = -1;
  return fd_.compare_exchange_strong(none, fd) ? -1 : fd;
}

int SharedDescriptor::Begin() const {
  users_.fetch_add(1);
  if (!recent_.load(std::memory_order_relaxed)) recent_.store(true, std::memory_order_relaxed);
  if (const int fd = fd_.load(); fd >= 0) return fd;
  try {
    return OpenAgain();
  } catch (...) {
    users_.fetch_sub(1);
    throw;
  }
}

int SharedDescriptor::OpenAgain() const {
  std::lock_guard lock(opening_);
  if (const int fd = fd_.load(); fd >= 0) return fd;
  MakeRoom();
  const int fd = open_();
  int none = -1;
  if (!fd_.compare_exchange_strong(none, fd)) {  // TakeIfIdle() has given it back.
    ::close(fd);
    return none;
  }
  All().open.fetch_add(1, std::memory_order_relaxed);
  return fd;
}
}  // namespace quixote::detail
#endif
