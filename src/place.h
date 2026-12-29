// SPDX-License-Identifier: MIT
#pragma once
#include <cstdint>
#include <memory>
#include <string>
#include <utility>

#include "quixote/error.h"

namespace quixote::detail {
// A text that a frontend turns into expressions, such as a SQL statement or the query of a view.
class SourceText {
 public:
  virtual ~SourceText() = default;
  // For the plan of a query, which can outlive the planning. This is for a static object, which nobody has to count.
  virtual std::shared_ptr<const SourceText> Keep() const { return {std::shared_ptr<void>(), this}; }
  // The error `message` with the place in this text. `at` is the number that the frontend gave to the expression. It means
  // nothing to anybody else.
  virtual std::string Describe(uint64_t at, const std::string& message) const = 0;
};

// Where a frontend's text has an expression, for the error if a value of it fails. Nothing else looks at this: expressions
// that differ in their places only are equal, and can be computed once.
struct Place {
  const SourceText* text = nullptr;  // Without one, nobody has said a place.
  uint64_t at = 0;
};

// The place of the operators that this thread makes; see PlaceScope.
inline constinit thread_local Place current_place;

// All operators made while this lives have the place. If that is empty, the one around it goes on. A copy of an expression
// keeps its place.
class PlaceScope {
 public:
  explicit PlaceScope(const Place& place) noexcept : current_(current_place), previous_(current_) {
    if (place.text) current_ = place;
  }
  ~PlaceScope() { current_ = previous_; }
  PlaceScope(const PlaceScope&) = delete;
  PlaceScope& operator=(const PlaceScope&) = delete;

 private:
  Place& current_;  // Finding it takes longer than all the rest.
  const Place previous_;
};

// The same in the plan of a query.
struct KeptPlace {
  std::shared_ptr<const SourceText> text;
  uint64_t at = 0;

  KeptPlace() = default;
  explicit KeptPlace(const Place& place) : text(place.text ? place.text->Keep() : nullptr), at(place.at) {}
};

// Reports a value that failed.
[[noreturn]] inline void ThrowAt(const KeptPlace& place, ErrorCode code, std::string message) {
  throw EngineError(code, place.text ? place.text->Describe(place.at, message) : std::move(message));
}
}  // namespace quixote::detail
