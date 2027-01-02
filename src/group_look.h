// SPDX-License-Identifier: MIT
#pragma once
#include <atomic>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <span>
#include <unordered_map>
#include <vector>

#include "distinct_steps.h"
#include "expression.h"
#include "quixote/batch.h"

namespace quixote::detail {
struct QueryData;
struct PreparedPipeline;
struct OutputState;
class QueryBudget;

// Of a grouping with count(DISTINCT x) and other aggregates. Whether one step or two are faster (DistinctInTwoSteps) depends on how
// many groups there are, and no metadata tell that for a text, for several keys or for an expression. So the query looks at a few
// rows when it starts, before it prepares its pipeline. The planner does not: to read rows takes threads and memory, which can
// belong to another query of the application that waits for this one to be planned.
struct GroupLook {
  std::shared_ptr<const QueryData> rows;  // What the grouping reads.
  std::vector<Expr> keys;
  // Some of the rows below that: so many from each of these positions, which increase. Their number is even. They stand for as many
  // rows as statistics leave for the filter.
  std::vector<uint64_t> begins;
  uint64_t piece_rows = 0, all_rows = 0, end = 0;  // No position reaches `end`. A file can have rows that are hidden, and these count only there.
  bool filtered = false;  // Then the query first counts the rows that the filter leaves.
};
// A query takes nearly as long for a batch with a few rows as for one with thousands. So this copies the wanted columns of these batches
// into one. Nothing, before it copies any, if they take more than so many bytes in all, because nobody counts them as memory of the query.
// And nothing if one is nested or a dictionary.
constexpr uint64_t kMostBytesInOneBatch = 4 << 20;
std::optional<Batch> InOneBatch(const std::shared_ptr<QueryBudget>&, const Schema&, const std::vector<bool>& wanted, std::span<const Batch>);
// The columns of the input that these values need, and those that the filters need.
std::vector<bool> ColumnsFor(const Input& input, const BoundPlan& values, bool filters = true);
// Null if there are too few rows to matter, or if it takes too long to read some that are spread over all of them.
std::shared_ptr<const GroupLook> MakeGroupLook(std::shared_ptr<const QueryData> rows, std::span<const Expr> keys);
// Whether a query with this memory limit can look. With little memory it needs all of it for its own work.
bool HasMemoryFor(const GroupLook& look, uint64_t limit);
// Its plan. The result has a row for each different group among these few rows, see Guess().
std::shared_ptr<const QueryData> LookQuery(const GroupLook& look);
// The plan that only counts some of them. CountedRows() says from its result how many rows the grouping reads.
std::shared_ptr<const QueryData> CountQuery(const GroupLook& look);
double CountedRows(const GroupLook& look, const Table& result);
struct GroupGuess {
  double rows = 0;       // that the grouping reads, after its filters,
  double groups = 0;     // that it makes of them,
  double key_bytes = 0;  // and what the texts of the keys of a row take. Without end for lists, structs and maps: nobody has counted.
  double density = 0;    // How many groups there are for each of the few rows that it has seen.
  double least = 0;      // So many groups there are at least, if they have about as many rows each.
};
GroupGuess Guess(const GroupLook& look, const Table& result);
// Another look at as many rows of a table in memory, from a thousand random places. Null for a file. The same keys often come again and
// again in the same order, such as one row for each of many devices. At a few places, or at regular ones, they all look different.
std::shared_ptr<const GroupLook> LookAround(const GroupLook& look);
// In one step each thread has a table of its own. Which part of its rows starts a group there, by both looks. Less rather than more.
double NewInEachTable(const GroupGuess& first, const GroupGuess& around, size_t contexts);
// Fewer rows are grouped before a better plan could save the time of the look. Tests set less.
std::atomic<uint64_t>& RowsForGroupLook();

// What a query decides before it prepares its pipeline.
struct StageChoices {
  bool spill = false;  // Whether its stages can write to disk.
  std::shared_ptr<const std::unordered_map<const GroupLook*, bool>> two_steps = {};  // For each grouping that it has looked at.
  bool InTwoSteps(const BoundPlan& stage) const {
    if (two_steps) if (const auto it = two_steps->find(stage.look.get()); it != two_steps->end()) return it->second;
    return spill && stage.many_groups;
  }
};
// What the texts beside the keys take at most in two steps, for all rows of the input that the statistics leave: the operands of
// count(DISTINCT), min() and max(). Nothing if nobody can know.
std::optional<double> TextsBesideKeys(const BoundPlan& grouping, const Input& input);
struct LookAt {
  std::shared_ptr<const GroupLook> look;
  TwoStepCosts costs;
  std::optional<double> texts;  // See TextsBesideKeys.
  bool many;  // BoundPlan::many_groups
  uint64_t uses = 1;  // Several parts of a query can read the same grouping, and need other aggregates of it. All take the same way.
};
// The query looks before it prepares its pipeline with the answers. A look can fail where the query does not: it reads rows that the
// query may never get to, and some that are hidden. Then it has no answer, and nobody hears of the error. If the query meets it as
// well, it fails by itself.
PreparedPipeline LookFirst(std::vector<LookAt> looks, std::shared_ptr<OutputState> output, size_t contexts, uint64_t limit, bool spill,
                           std::function<PreparedPipeline(const StageChoices&)> prepare);
}  // namespace quixote::detail
