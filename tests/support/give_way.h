// SPDX-License-Identifier: MIT
#pragma once
#include "runtime.h"
#include <utility>

// Contexts give their thread away after each step while this lives. So a test can say after which step of a
// query another one runs, without a clock.
class GiveWayAtOnce {
 public:
  GiveWayAtOnce() = default;
  ~GiveWayAtOnce() {
    quixote::detail::TimeSliceSettings().length = length_;
    quixote::detail::TimeSliceSettings().length_for_new = length_for_new_;
  }
  GiveWayAtOnce(const GiveWayAtOnce&) = delete;
  GiveWayAtOnce& operator=(const GiveWayAtOnce&) = delete;
 private:
  const int64_t length_ = quixote::detail::TimeSliceSettings().length.exchange(0);
  const int64_t length_for_new_ = quixote::detail::TimeSliceSettings().length_for_new.exchange(0);
};
