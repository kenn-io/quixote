// SPDX-License-Identifier: MIT
#include "kept_files.h"
#include <algorithm>
#include <utility>
#include "memory.h"

namespace quixote::detail {
KeptFiles::Place::Place(std::shared_ptr<MemoryLedger> ledger)
    : ledger_(std::move(ledger)), entry_{this}, at_(entry_.begin()) {}

KeptFiles::Place::~Place() { Put({}); }

std::shared_ptr<const OpenedFiles> KeptFiles::Place::Get() noexcept {
  auto& all = ledger_->kept_files;
  std::shared_ptr<const OpenedFiles> files;
  {
    std::lock_guard lock(all.mutex_);
    if (!files_) return {};
    files = files_;
    all.places_.splice(all.places_.begin(), all.places_, at_);
    all.Count(*this);
  }
  all.Trim(ledger_->RoomForFiles());
  return files;
}

void KeptFiles::Place::Put(std::shared_ptr<const OpenedFiles> files) noexcept {
  auto& all = ledger_->kept_files;
  // The other tables need not make way for files that do not fit in any case.
  if (files && files->bytes() > ledger_->RoomForFiles()) files.reset();
  {
    std::lock_guard lock(all.mutex_);
    if (files_ && !files) entry_.splice(entry_.begin(), all.places_, at_);
    if (files) all.places_.splice(all.places_.begin(), files_ ? all.places_ : entry_, at_);
    files_.swap(files);
    all.Count(*this);
  }
  all.Trim(ledger_->RoomForFiles());
  // What was here before is freed now, after the lock.
}

void KeptFiles::Count(Place& place) noexcept {
  const auto bytes = place.files_ ? place.files_->bytes() : 0;
  bytes_.fetch_add(bytes - std::exchange(place.bytes_, bytes), std::memory_order_relaxed);
}

void KeptFiles::Trim(uint64_t most) noexcept {
  while (bytes() > most) {
    std::shared_ptr<const OpenedFiles> dropped;  // Freed after the lock.
    std::lock_guard lock(mutex_);
    if (places_.empty() || bytes() <= most) return;
    auto& place = *places_.back();
    place.entry_.splice(place.entry_.begin(), places_, place.at_);
    dropped.swap(place.files_);
    Count(place);
  }
}
}  // namespace quixote::detail
