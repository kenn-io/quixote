// SPDX-License-Identifier: MIT
#pragma once
#include <cstdint>
#include <exception>
#include <memory>
#include <string>
#include <string_view>
#include <typeinfo>
#include <unordered_set>
#include <utility>
#include <vector>

#include "quixote/error.h"
#include "stack_guard.h"

namespace quixote::detail {
// A text that a frontend turns into expressions, such as a SQL statement or the query of a view.
class SourceText {
 public:
  virtual ~SourceText() = default;
  // The error `message` with the place in this text. `at` is the number that the frontend gave to the expression. It means
  // nothing to anybody else.
  virtual std::string Describe(uint64_t at, const std::string& message) const = 0;
  // Whether a message comes from Describe().
  virtual bool Describes(std::string_view message) const = 0;
  // Another text reads the query made of this one, as `name`. From then on a place has to say in which text it is. Any thread
  // can call this.
  virtual void ReadAs(const std::string& name) const = 0;
};

// Where a frontend's text has an expression, for the error if a value of it fails. Nothing else looks at this: expressions
// that differ in their places only are equal, and can be computed once.
struct Place {
  const SourceText* text = nullptr;  // Without one, nobody has said a place. SourceTexts owns it.
  uint64_t at = 0;
};

// Whether this thread drops the errors of values; see DroppedErrors.
inline constinit thread_local bool drops_errors = false;

// While this lives, nobody reads the error of a value that fails on this thread, so it has no place. Finding the place in a
// long text can take much longer than the value.
class DroppedErrors {
 public:
  DroppedErrors() noexcept : previous_(std::exchange(drops_errors, true)) {}
  ~DroppedErrors() { drops_errors = previous_; }
  DroppedErrors(const DroppedErrors&) = delete;
  DroppedErrors& operator=(const DroppedErrors&) = delete;

 private:
  const bool previous_;
};

// Reports a value that failed.
[[noreturn]] inline void ThrowAt(const Place& place, ErrorCode code, std::string message) {
  throw EngineError(code, place.text && !drops_errors ? place.text->Describe(place.at, message) : std::move(message));
}

// Returns run(). If that fails with an error about the types or the use of an expression that names no place yet, the error gets this
// one. For functions that call themselves: the innermost place is the first here.
template <class Run>
auto WithPlace(const Place& place, const Run& run) {
  std::exception_ptr error;
  try {
    return run();
  } catch (const EngineError& e) {
    const auto code = e.code();
    const bool about_expression = code == ErrorCode::Type || code == ErrorCode::Invalid || code == ErrorCode::NotImplemented;
    // One of the host stays as it is.
    if (!about_expression || typeid(e) != typeid(EngineError) || !place.text || drops_errors || place.text->Describes(e.what())) error = std::current_exception();
    else error = std::make_exception_ptr(EngineError(code, place.text->Describe(place.at, e.what())));
  }
  std::rethrow_exception(std::move(error));  // Not in the handler, as in WithCleanup().
}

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

// The texts that the places in the plan of a query point to. The query holds them, and so does each run of it.
class SourceTexts {
 public:
  void Add(std::shared_ptr<const SourceText> text) { texts_.push_back(std::move(text)); }
  // Those of a query that this one reads. Steps on top of it come here again and again. Looking further back than to the last
  // one would take long for thousands of queries, and one that is here twice does no harm.
  void Add(const std::shared_ptr<const SourceTexts>& others) {
    if (others && others.get() != this && (others_.empty() || others_.back() != others)) others_.push_back(others);
  }
  // Another text reads the query as `name`. Where nobody wrote a text that joins others, the name goes to each of those. There
  // can be a long chain of them, and one can be part of many.
  void ReadAs(const std::string& name) const {
    std::unordered_set<const SourceTexts*> seen{this};
    for (std::vector<const SourceTexts*> left{this}; !left.empty();) {
      const auto* const next = left.back();
      left.pop_back();
      if (!next->texts_.empty()) next->texts_.front()->ReadAs(name);
      else for (const auto& others : next->others_) if (seen.insert(others.get()).second) left.push_back(others.get());
    }
  }

 private:
  std::vector<std::shared_ptr<const SourceText>> texts_;  // that of the query itself first
  std::vector<TreePtr<const SourceTexts>> others_;
};

inline constinit thread_local const std::shared_ptr<SourceTexts>* current_texts = nullptr;
// While this lives, all queries that this thread makes hold `texts`, and its operators have no place yet. A frontend sets
// this before it plans anything. With null it is for code of the host, whose expressions can live longer than the texts.
class TextScope {
 public:
  explicit TextScope(const std::shared_ptr<SourceTexts>* texts) noexcept
      : texts_(std::exchange(current_texts, texts)), place_(std::exchange(current_place, {})) {}
  ~TextScope() {
    current_texts = texts_;
    current_place = place_;
  }
  TextScope(const TextScope&) = delete;
  TextScope& operator=(const TextScope&) = delete;

 private:
  const std::shared_ptr<SourceTexts>* const texts_;
  const Place place_;
};

// Those for a query that is made of two others, or of one. Each can be null.
inline std::shared_ptr<const SourceTexts> JoinTexts(const std::shared_ptr<const SourceTexts>& a,
                                                    const std::shared_ptr<const SourceTexts>& b) {
  if (current_texts) {
    (*current_texts)->Add(a);
    (*current_texts)->Add(b);
    return *current_texts;
  }
  if (!a || a == b) return b;
  if (!b) return a;
  auto both = std::make_shared<SourceTexts>();
  both->Add(a);
  both->Add(b);
  return both;
}
}  // namespace quixote::detail
