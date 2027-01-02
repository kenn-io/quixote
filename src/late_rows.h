// SPDX-License-Identifier: MIT
#pragma once
#include <cstdint>
#include <deque>
#include <memory_resource>
#include <optional>
#include <span>
#include <utility>
#include <vector>

#include "grouping.h"

namespace quixote::detail {
// Groups over rows whose keys are in order but for a few, as in a file that was sorted before some rows were added or changed. Groups of
// keys in order need no lookup and no merge, and a single row at another place would end that. So a context leaves such late rows out of its
// groups, and groups them on their own. After the input they are added to the groups in order.
//
// A late row can also be one that came too early. Then its key is greater than those of the rows behind it.
class LateRows {
 public:
  static bool Takes(const BoundPlan& plan);
  LateRows(std::pmr::memory_resource* resource, const BoundPlan& plan, size_t contexts);

  // The rows of a batch: parts that go on with the keys in order, as first row and number of rows, and the rows between them.
  struct Parts {
    std::span<const std::pair<uint32_t, uint32_t>> in_order;
    std::span<const uint32_t> late;
  };
  // Divides a batch between the groups of a context, whose keys are in order or which has none, and its late rows. Bits for keys in a narrow
  // range, which come from a batch before, become such groups. Nothing if all rows go into the groups: because their keys are in order, or
  // because so many are not that this context gives up. Then its groups take in the late ones after the batch.
  std::optional<Parts> Divide(size_t context, GroupState& groups, std::span<const Column> input, uint64_t begin, uint64_t count);
  GroupState& Late(size_t context);
  // Whether a context had late rows since it began with a row group. Then the groups of that are not complete at its end.
  void BeginRange(size_t context) { contexts_[context].late_in_range = false; }
  bool LateInRange(size_t context) const { return contexts_[context].late_in_range; }
  bool GaveUp(size_t context) const { return contexts_[context].gave_up; }
  bool HasLate(size_t context) const { return contexts_[context].late.state && contexts_[context].late.state->size(); }
  bool Any() const;
  // For a context whose groups are not in order any more.
  void TakeIn(size_t context, GroupState& groups);
  // The late groups of a context, for who hands them over.
  GroupContext& LateGroups(size_t context) { return contexts_[context].late; }

  // Keys that each context meets in order can still lie between those of the others. Then all groups have to be merged after all. Each context
  // tells under the lock of the pipeline between which keys its last batch was. Returns whether more than a few of them overlap, once there are
  // twice as many as at the last look.
  void Tell(size_t context);
  bool Overlap();

  // After the input: finds the groups that can stay as they are, which are all but the few where batches of two contexts overlap. Those go to
  // the late ones. The contexts look up where the late groups belong, and then add them there. The ones of keys that nobody else has are in
  // Left() after that. False if there is no such order. Then nothing has changed.
  bool Begin(std::span<const GroupContext> groups);
  // Or the groups of each context take in its late ones, and have to be merged.
  void BeginTakingIn();
  bool Works() const { return phase_ != Phase::None; }
  bool Adds() const { return phase_ == Phase::Add; }
  // A part of that for a context, if one is left. All but Work() is under the lock of the pipeline.
  std::optional<size_t> Claim();
  void Work(size_t part, std::span<GroupContext> groups);
  // Whether that was the last part of a step. After the last one of all nothing works here any more.
  bool PartEnds();
  // The groups that stay as they are, by key.
  std::pmr::vector<GroupSlice>& slices() { return slices_; }
  GroupContext& Left(size_t context) { return contexts_[context].left; }
  size_t size() const { return contexts_.size(); }

  // Whether a sequence of ranges, such as the smallest and the largest key of each row group, is so far from any order that the keys
  // cannot be in order but for a few rows. A range that has a good part of all keys says nothing: one row is enough for that.
  static bool FarFromOrder(std::span<const std::pair<int64_t, int64_t>> ranges, std::pmr::memory_resource* memory);

 private:
  struct Own {
    explicit Own(std::pmr::memory_resource* resource) : ends(resource), tails(resource), before(resource), parts(resource), rows_late(resource), ranges(resource), moved(resource), order(resource), owners(resource) {}
    GroupContext late, left;
    uint64_t rows = 0, late_rows = 0;
    bool gave_up = false, late_in_range = false;
    std::optional<std::pair<int64_t, int64_t>> earlier, last;  // Of what came before the first batch here, and of the last one.
    std::pmr::vector<int64_t> ends;
    std::pmr::vector<uint32_t> tails, before;
    std::pmr::vector<std::pair<uint32_t, uint32_t>> parts;
    std::pmr::vector<uint32_t> rows_late;
    std::pmr::vector<std::pair<int64_t, int64_t>> ranges;  // Of all batches.
    std::pmr::vector<std::pair<size_t, size_t>> moved;     // Groups that go to the late ones.
    std::pmr::vector<std::pair<int64_t, uint32_t>> order;  // The late groups by key.
    std::pmr::vector<uint32_t> owners;                      // Which slice each of them belongs to.
  };
  template<class Key>
  std::optional<Parts> Divide(Own& own, const std::byte* keys, std::optional<int64_t> last, uint64_t count);
  void FindSlices(Own& own, const GroupState& groups);
  void AddTo(size_t source, GroupState& groups);

  enum class Phase : uint8_t { None, Find, Add, TakeIn };
  std::pmr::memory_resource* const resource_;
  const BoundPlan& plan_;
  std::pmr::deque<Own> contexts_;
  size_t ranges_told_ = 0, ranges_seen_ = 0;
  Phase phase_ = Phase::None;
  size_t next_ = 0, done_ = 0;
  std::pmr::vector<GroupSlice> slices_;
  std::pmr::vector<int64_t> slice_ends_;  // The last key of each.
};
}  // namespace quixote::detail
