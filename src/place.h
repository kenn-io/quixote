// SPDX-License-Identifier: MIT
#pragma once
#include <cstdint>
#include <memory>
#include <string>
#include <utility>

#include "quixote/error.h"

namespace quixote::detail {
// A text that a frontend turns into expressions, such as a SQL statement or that of a view.
class SourceText {
 public:
  virtual ~SourceText() = default;
  // The error `message` with the place in this text. `at` is the number that the frontend gave to the expression. It means
  // nothing to anybody else.
  virtual std::string Describe(uint64_t at, const std::string& message) const = 0;
};

// Where a frontend's text has an expression, for the error if a value of it fails. Nothing else looks at this: expressions
// that differ in their places only are equal, and can be computed once.
struct Place {
  std::shared_ptr<const SourceText> text;  // Without one, nobody has said a place.
  uint64_t at = 0;
};

// The place of the expressions that this thread makes; see PlaceScope.
inline thread_local const Place* current_place = nullptr;
inline Place CurrentPlace() { return current_place ? *current_place : Place{}; }

// All expressions made while this lives have the place. If that is empty, the one around it goes on. `place` has to live as
// long. A copy of an expression keeps its place.
class PlaceScope {
 public:
  explicit PlaceScope(const Place& place) noexcept : previous_(current_place) {
    if (place.text) current_place = &place;
  }
  ~PlaceScope() { current_place = previous_; }
  PlaceScope(const PlaceScope&) = delete;
  PlaceScope& operator=(const PlaceScope&) = delete;

 private:
  const Place* const previous_;
};

// Reports a value that failed.
[[noreturn]] inline void ThrowAt(const Place& place, ErrorCode code, std::string message) {
  throw EngineError(code, place.text ? place.text->Describe(place.at, message) : std::move(message));
}
}  // namespace quixote::detail
