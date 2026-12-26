// SPDX-License-Identifier: MIT
#pragma once
#include "pipeline.h"

namespace quixote::detail {
// Publishes what several contexts make of the ranges of an input, in the order of the ranges. A context
// is assigned a range, adds its batches one after the other and finishes it. If a range before it has yet
// to finish, its batches are parked, so the context can go on. The lock of the owner protects all of it.
//
// Without `ordered` a batch goes out at once, and only the number of open ranges counts.
class RangePublisher {
 public:
  // At most `ranges` are open at once. Contexts stop to add batches while `parked_rows` rows are parked.
  RangePublisher(size_t ranges, uint64_t parked_rows, std::pmr::memory_resource* resource)
      : capacity_(ranges), max_parked_rows_(parked_rows), ranges_(resource) {}

  // How many ranges there have been.
  uint64_t assigned() const { return assigned_; }
  // What the parked batches take, as the owner counted them.
  uint64_t parked_bytes() const { return parked_bytes_; }

  // Whether every range is finished and published.
  bool Idle() const { return next_ == assigned_; }

  // Whether the context must wait before it is assigned a range. Publish() says when to wake it.
  bool Full(bool ordered) {
    if (!ordered || assigned_ - next_ < capacity_) return false;
    waiting_ = true;
    return true;
  }

  uint64_t Assign(bool ordered) {
    if (ordered) {
      if (ranges_.empty()) {
        ranges_.reserve(capacity_);
        while (ranges_.size() < capacity_) ranges_.emplace_back(ranges_.get_allocator().resource());
      }
      auto& range = At(assigned_);
      range.batches.clear();
      range.next = 0;
      range.finished = false;
    }
    return assigned_++;
  }

  // Takes `batch` to publish or park it. Returns false if there is no room for it, and leaves it then.
  // `size` gives the bytes of a batch to park, or nothing if there is no memory for it.
  template <class Size>
  bool Add(uint64_t ordinal, std::optional<Batch>& batch, OutputState& output, bool ordered, Size size) {
    auto* range = ordered ? &At(ordinal) : nullptr;
    if (!ordered || (ordinal == next_ && range->next == range->batches.size())) {
      std::lock_guard out(output.mutex);
      if (output.Full()) {
        output.BlockProducer();
        return false;
      }
      Push(std::move(*batch), output);
    } else if (const auto bytes = parked_rows_ < max_parked_rows_ ? size(*batch) : std::nullopt) {
      parked_rows_ += batch->num_rows();
      parked_bytes_ += *bytes;
      range->batches.push_back({std::move(*batch), *bytes});
    } else {
      waiting_ = true;
      return false;
    }
    batch.reset();
    return true;
  }

  void Finish(uint64_t ordinal, bool ordered) {
    if (ordered) At(ordinal).finished = true;
    else ++next_;
  }

  // Publishes the parked batches whose turn has come, as far as the output has room. Returns whether to
  // wake the contexts that wait for room here.
  bool Publish(OutputState& output) {
    bool progress = false;
    while (next_ != assigned_) {
      auto& front = At(next_);
      if (front.next < front.batches.size()) {
        std::lock_guard out(output.mutex);
        while (front.next < front.batches.size()) {
          if (output.Full()) {
            output.BlockProducer();
            front.DropPublished();
            return progress && std::exchange(waiting_, false);
          }
          auto& [batch, bytes] = front.batches[front.next++];
          parked_rows_ -= batch->num_rows();
          parked_bytes_ -= bytes;
          Push(std::move(*batch), output);
          batch.reset();
          progress = true;
        }
        front.DropPublished();
      }
      if (!front.finished) break;
      front.batches.clear();
      ++next_;
      progress = true;
    }
    return progress && std::exchange(waiting_, false);
  }

 private:
  struct Parked {
    std::optional<Batch> batch;
    uint64_t bytes;
  };
  struct Range {
    explicit Range(std::pmr::memory_resource* resource) : batches(resource) {}
    // A published batch is emptied at once: the consumer may free its storage long before this range
    // finishes. Emptied entries are dropped once they are half of the vector, so it stays in proportion
    // to what is waiting.
    std::pmr::vector<Parked> batches;
    size_t next = 0;  // batches[next] is the first one not yet published
    bool finished = false;
    void DropPublished() {
      if (next * 2 < batches.size()) return;
      batches.erase(batches.begin(), batches.begin() + static_cast<std::ptrdiff_t>(next));
      next = 0;
    }
  };
  static void Push(Batch batch, OutputState& output) {
    output.CountOutput(batch.num_rows());
    output.PushBatch(std::move(batch));
    output.Notify();
  }
  Range& At(uint64_t ordinal) { return ranges_[ordinal % ranges_.size()]; }

  // Every range changes these. An owner can place them next to its lock.
  uint64_t assigned_ = 0, next_ = 0, parked_rows_ = 0, parked_bytes_ = 0;
  bool waiting_ = false;
  const size_t capacity_;
  const uint64_t max_parked_rows_;
  // A ring with an entry for each open range, from next_ up to assigned_.
  std::pmr::vector<Range> ranges_;
};
}  // namespace quixote::detail
