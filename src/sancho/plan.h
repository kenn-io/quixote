// SPDX-License-Identifier: MIT
// What Sancho computes with a query of the engine.
#pragma once
#include <string>
#include <string_view>

#include "place.h"
#include "plan_work.h"
#include "quixote/query.h"
#include "sancho/core.h"
#include "sql/planner_internal.h"

namespace quixote::sancho {
// Parses and checks a program, which needs no tables. Each line and each column of a table counts for `work`, the limit that the
// caller has installed for this thread. It is also what answers a cancel.
class ProgramText;
Core Read(ProgramText& program, const std::map<std::string, quixote::Value>& params, detail::PlanWork& work);
// A program, for the errors in it: each has the line and a mark below the place, whoever reports it. The words are those of Sancho.
class ProgramText final : public sql::SqlText {
 public:
  explicit ProgramText(Files files) : SqlText(files.whole), files_(std::move(files)) {}
  std::string Describe(uint64_t at, const std::string& message) const override;
  bool Describes(std::string_view message) const override { return message.starts_with("Sancho error at line "); }
  // A place as a number for Describe(). Finding its byte takes as long as the program, so only an error does that.
  static uint64_t Packed(Place place) {
    if (place.use && place.line < kSmall && place.column < kSmall && place.use < 4 * kSmall)
      return kPlace | kUsed | uint64_t{place.use} << 40 | uint64_t{place.line} << 20 | place.column;
    return kPlace | uint64_t{place.line} << 32 | place.column;
  }
  Uses& uses() { return uses_; }
  const Files& files() const { return files_; }

 private:
  static constexpr uint64_t kPlace = uint64_t{1} << 63, kUsed = uint64_t{1} << 62, kSmall = uint64_t{1} << 20;
  const Files files_;
  Uses uses_;  // Complete before anybody asks for a place.
};
// The rows of the last table, in its order. The inputs are tables that SQL finds by the same names.
Query Plan(sql::PlannerState& catalog, const ProgramText& text, const Core& core);
}  // namespace quixote::sancho
