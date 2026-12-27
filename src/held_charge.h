// SPDX-License-Identifier: MIT
#pragma once
#include "batch.h"
#include "runtime.h"

namespace quixote::detail {
// The size of the buffers of a column that came from Arrow.
inline uint64_t ColumnBytes(const Column& column) {
  uint64_t bytes = column.values.size() + column.validity.size() + column.offsets.size();
  if (column.children)
    for (const auto& child : column.children->columns) bytes += ColumnBytes(child);
  return bytes;
}

inline uint64_t BatchBytes(std::span<const Column> columns) {
  uint64_t bytes = 0;
  for (const auto& column : columns) bytes += ColumnBytes(column);
  return bytes;
}

// Charges the buffers of a batch that a file library made to the query budget until released.
class HeldCharge {
 public:
  HeldCharge() = default;
  HeldCharge(const HeldCharge&) = delete;
  HeldCharge& operator=(const HeldCharge&) = delete;
  ~HeldCharge() { Release(); }
  void Charge(const std::shared_ptr<BudgetState>& state, uint64_t bytes) {
    Release();
    state->ledger->MakeRoom(*state->Reserve(bytes));
    state_ = state;
    bytes_ = bytes;
  }
  void Release() noexcept {
    if (bytes_) state_->ReleaseWorking(bytes_);
    bytes_ = 0;
    state_.reset();
  }

 private:
  std::shared_ptr<BudgetState> state_;
  uint64_t bytes_ = 0;
};
}  // namespace quixote::detail
