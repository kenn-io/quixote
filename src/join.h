// SPDX-License-Identifier: MIT
#pragma once
#include <atomic>
#include "one_row.h"
#include "pipeline.h"

namespace quixote::detail {
// When a scan stops to test keys. Tests set less.
struct KeyTrialLimits {
  std::atomic<uint64_t> rows{1 << 15};
};
KeyTrialLimits& KeyTrials();

// Per execution. The join writes filters before opening the left stage gate.
struct JoinKeyFilter {
  size_t key, source_column;
  std::shared_ptr<const RuntimeFilter> filter;
};
struct JoinFilters {
  std::shared_ptr<const ScanPlan> scan;
  std::vector<JoinKeyFilter> keys;
  // If the join compares the keys of all rows itself, a thread looks after so many rows if at least one in `worth` had none of the keys.
  // If not, it does without the filter for a while. Nothing if the scan has to test every row, because nobody does after it.
  std::optional<uint64_t> trial_rows = KeyTrials().rows.load();
  uint64_t worth = 32;
  TreePtr<const JoinFilters> downstream;
  // Only a build scan that can prove full coverage has a separate probe gate.
  std::shared_ptr<std::atomic<bool>> probe_gate;
};

// The keys of a join that are texts and that a scan on its left side gives. Once the join has all right rows in memory, it says of each
// what a left row with a partner has to pass. The scan leaves out what the statistics of a file exclude, and tests no rows with it.
// Exactly one join writes each condition, the one that has made the key, and it does so before the scan opens. It can only read `above`,
// since two joins can end their right sides at the same time. So nobody needs a lock: only a join by a single number has a `probe_gate`
// that lets a scan begin earlier, and a scan below several joins waits for all of them.
struct JoinTextKeys {
  struct Key {
    size_t key, source_column;
    Type type;
    std::shared_ptr<const BoundExpr> condition{};  // On `source_column`.
  };
  std::vector<Key> keys;
  TreePtr<const JoinTextKeys> above;  // Of the join that reads the result of this one.
};

// The keys of a join whose smallest and largest value the source of a host's table gets.
struct JoinBounds {
  struct Key { size_t key, entry; };  // `entry` is a position in SourceBounds::keys.
  std::shared_ptr<SourceBounds> source;
  std::vector<Key> keys;
};

struct JoinChild {
  TreePtr<Input> input;
  std::shared_ptr<const BoundPlan> plan;
};
class BuildRange;
struct RangeAggregates;
// Makes a left join take at most one right row for each left row: of those with equal keys, the one whose
// time is nearest. The time is no equality key, so nothing may skip rows of either side by its range.
struct AsofMatch {
  std::size_t left_time, right_time;
  bool forward, strict;
  std::optional<uint64_t> within;
  // If set, a left row gets these instead, over all right rows in a range of time around its own.
  std::shared_ptr<const RangeAggregates> aggregates{};
  std::optional<std::size_t> left_start{}, left_end{};  // The columns that such a range counts its start and its end from, if not from the time.
};
// For a join that gives a left row at most one partner: the error if it finds a second one.
struct OnePartner {
  std::string message;
  Place place;
};
struct JoinPlan {
  JoinChild left, right;
  JoinType type;
  Schema schema, combined;
  std::vector<std::size_t> left_keys, right_keys;
  std::optional<BoundPlan> filter;
  std::vector<std::size_t> output_columns;
  std::optional<AsofMatch> asof{};
  // The left rows come out in the order in which they came, also if the join goes to disk. Without this they do so only in
  // memory. It costs nothing if the next step does not look at the order.
  bool keeps_order = false;
  // Only for inner and left joins without a filter. Whatever rewrites the plan has to leave the join its right rows, or it hides the
  // error. A left row that a later step drops can be gone before the join. Then it gives no error.
  std::optional<OnePartner> one_partner{};
  // Joins that also give out right rows cannot do that.
  bool KeepsLeftOrder() const {
    return keeps_order && (type == JoinType::Inner || type == JoinType::Left || type == JoinType::LeftSemi || type == JoinType::LeftAnti);
  }
};
// What each thread of a join needs for its rows. A query with a join does not take more threads than its limit has room for, see
// ThreadsWithRoom(). If the caller wants more, one of them does most of the work of a join that went to disk.
inline constexpr uint64_t kJoinThreadBytes = 2 << 20;
// When several contexts match the rows of a join that went to disk: from this much memory for each of them on, and how many left rows
// one of them takes at first. A join takes the numbers of the thread that submits it. Tests can lower them for small inputs.
struct JoinReplaySteps {
  uint64_t context_bytes = kJoinThreadBytes;
  uint32_t rows = 1024;
  bool always = false;  // For tests: with a directory, each join goes to disk, also if it would fit.
  std::atomic<size_t>* together = nullptr;  // Counts how often a context takes rows while those before them are not out yet.
  bool (*refuses)() = nullptr;              // Whether there is no memory to join the pieces that a read has found.
  bool side_by_side = true;                 // Whether a join on disk works on several partitions at once if they fit.
  std::atomic<size_t>* lanes = nullptr;     // The most that did.
  bool (*part_fails)() = nullptr;           // Whether there is no memory for the next rows of such a partition.
  void (*batch_waits)() = nullptr;          // Called by a context that has a batch of such a partition and no lock.
  bool (*batch_fails)() = nullptr;          // Whether there is no memory for the next batch of such a partition.
};
inline thread_local JoinReplaySteps join_replay_steps;
// For tests, as long as it lives: the joins of this thread go to disk.
struct JoinsGoToDisk {
  explicit JoinsGoToDisk(bool always = true) { join_replay_steps.always = always; }
  ~JoinsGoToDisk() { join_replay_steps.always = false, join_replay_steps.side_by_side = true; }
};

// Whether a join reads its build side in the order of the scan below it, although nobody
// needs that order for the result. The join then has fewer cache misses, and it indexes
// one or two integer keys without a hash table if they arrive sorted. But the contexts
// wait for each other where row groups are large, and at each join on the build side.
bool KeepsBuildOrder(const JoinPlan& plan);
// When several threads make the table for keys that are not one or two integers. Tests set less.
struct JoinPartLimits {
  std::atomic<uint32_t> rows_per_part{4096};  // that are worth a part, and a task, of their own
  // That a row can need meanwhile, besides its text. There has to be twice as much memory.
  std::atomic<uint64_t> bytes_per_row{64};
  // For tests: the task with this number, counted from one, runs out of memory at its end. Zero if none does.
  std::atomic<uint32_t> failing_task{0};
  std::atomic<uint64_t> dict_caches_allocated{0};
  std::atomic<uint64_t> dict_caches_dropped{0};
};
JoinPartLimits& PartLimits();
// The first keys of `right` have the names in `right_key_names` in the result, if there are any.
std::shared_ptr<const JoinPlan> BindJoin(JoinChild left, JoinChild right,
    const std::vector<std::string>& left_keys, const std::vector<std::string>& right_keys,
    JoinType type, const std::optional<Expr>& filter, const std::string& suffix,
    const std::vector<std::string>& right_key_names = {});
Invocation MakeJoinPipeline(std::shared_ptr<const JoinPlan> plan,
    std::shared_ptr<OutputState> left, std::shared_ptr<OutputState> right,
    std::shared_ptr<OutputState> output, std::shared_ptr<std::atomic<bool>> built,
    std::size_t contexts, std::shared_ptr<JoinFilters> filters, JoinBounds bounds = {}, std::shared_ptr<OnlyRow> only_row = {},
    std::shared_ptr<BuildRange> build_range = {});
}  // namespace quixote::detail
