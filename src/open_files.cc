// SPDX-License-Identifier: MIT
#include "open_files.h"
#include "made_once.h"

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
  std::mutex mutex;  // Of the next two.
  std::vector<SharedDescriptor*> files;
  size_t hand = 0;  // Where MakeRoom() goes on.
  std::atomic<size_t> open{0};
};
AllFiles& All() { return OfThisProcess<AllFiles>(); }

// A quarter of what the process may open. The application has files too, and so have the queries that write to disk.
size_t MostOpen() {
  rlimit limit;
  if (::getrlimit(RLIMIT_NOFILE, &limit) != 0 || limit.rlim_cur == RLIM_INFINITY) return SIZE_MAX;
  return std::max<size_t>(static_cast<size_t>(limit.rlim_cur) / 4, 8);
}
}  // namespace

SharedDescriptor::SharedDescriptor(int fd, std::function<int()> open) : open_(std::move(open)), word_(Word(fd, 0)), epoch_(CurrentForkEpoch()) {
  auto& all = All();
  {
    std::lock_guard lock(all.mutex);
    place_ = all.files.size();
    all.files.push_back(this);
  }
  all.open.fetch_add(1, std::memory_order_relaxed);
}

SharedDescriptor::~SharedDescriptor() {
  const bool listed = epoch_ == CurrentForkEpoch();
  if (listed) {
    auto& all = All();
    std::lock_guard lock(all.mutex);
    all.files.back()->place_ = place_;
    all.files[place_] = all.files.back();
    all.files.pop_back();
  }
  const int fd = Fd(word_.load(std::memory_order_acquire));
  if (fd < 0) return;
  ::close(fd);  // A child has a copy of its own.
  if (listed) All().open.fetch_sub(1, std::memory_order_relaxed);
}

void SharedDescriptor::MakeRoom() {
  auto& all = All();
  const auto most = MostOpen();
  const auto open = all.open.load(std::memory_order_relaxed);
  if (open < most) return;
  // A few more than needed, so that not every open has to look for one.
  CloseIdle(open - most + 1 + most / 16, false);
}

int SharedDescriptor::Open(const std::function<int()>& open) {
  for (int tries = 0, in_vain = 0;; ++tries) {
    const int fd = open(), error = errno;
    if (fd >= 0 || (error != EMFILE && error != ENFILE)) return errno = error, fd;
    // If there is nothing to close, somebody else can have done it since. So only twice in a row says that no try helps.
    in_vain = CloseIdle(SIZE_MAX, true) ? 0 : in_vain + 1;
    if (in_vain == 2 || tries == 16) return errno = error, -1;
  }
}

size_t SharedDescriptor::CloseIdle(size_t wanted, bool all_idle) {
  auto& all = All();
  size_t closed = 0;
  // Whoever comes second waits here until the files of the first one are closed, so that his next try finds the free numbers.
  std::lock_guard lock(all.mutex);
  // The first time around it leaves out those that somebody has used since the last look.
  for (size_t looks = 2 * all.files.size(); looks && closed < wanted; --looks) {
    const auto& file = *all.files[all.hand++ % all.files.size()];
    if (file.recent_.exchange(false, std::memory_order_relaxed) && !all_idle) continue;
    if (const int fd = file.TakeIfIdle(); fd >= 0) ::close(fd), ++closed;
  }
  all.open.fetch_sub(closed, std::memory_order_relaxed);
  return closed;
}

int SharedDescriptor::TakeIfIdle() const {
  auto word = word_.load(std::memory_order_relaxed);
  const int fd = Fd(word);
  if (fd < 0 || Users(word)) return -1;
  if (before_taking) before_taking();
  return word_.compare_exchange_strong(word, Word(-1, 0), std::memory_order_acquire, std::memory_order_relaxed) ? fd : -1;
}

int SharedDescriptor::Begin(bool may_open) const {
  const auto before = word_.fetch_add(1, std::memory_order_acquire);
  if (!recent_.load(std::memory_order_relaxed)) recent_.store(true, std::memory_order_relaxed);
  if (const int fd = Fd(before); fd >= 0) return fd;
  try {
    if (may_open) return OpenAgain();
    word_.fetch_sub(1, std::memory_order_release);
    return -1;
  } catch (...) {
    word_.fetch_sub(1, std::memory_order_release);
    throw;
  }
}

// Only a user calls this, so from here on nobody takes the descriptor.
int SharedDescriptor::OpenAgain() const {
  std::lock_guard lock(opening_);
  auto word = word_.load(std::memory_order_acquire);
  if (const int fd = Fd(word); fd >= 0) return fd;
  MakeRoom();
  const int fd = open_();
  while (!word_.compare_exchange_weak(word, Word(fd, Users(word)), std::memory_order_acq_rel, std::memory_order_relaxed)) {}
  All().open.fetch_add(1, std::memory_order_relaxed);
  return fd;
}
}  // namespace quixote::detail
#endif
