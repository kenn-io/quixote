// SPDX-License-Identifier: MIT
#pragma once
#include <array>
#include <atomic>
#include <memory>
#include <mutex>
#include <optional>
#include <vector>

#include "pipeline.h"
#include "spill.h"

namespace quixote::detail {
// Puts rows back into the order of a number that they have in one more column, the last one, and gives them out without it.
// For a step that has to take its input apart, such as a join on disk: it finishes one partition after the other, and within
// each the numbers grow. So each partition becomes a sorted run, and all runs are merged at the end. If the rows do not fit
// into a small part of the memory, the runs go to disk. As long as a merge can hold a frame of each run, they do so once.
class RestoredOrder {
 public:
  // The rows without the number have `schema`. The next step takes `wanted` rows at most, on `contexts` threads.
  RestoredOrder(const std::shared_ptr<BudgetResource>& resource, const std::shared_ptr<QueryBudget>& budget, const Schema& schema,
                uint64_t wanted, size_t contexts);

  // The schema with the number, and the channel for such rows, which the step before finishes after the last ones. The
  // ordinal of a batch is the number of its run. Of rows with the same number, those of an earlier run come first. Two runs
  // can grow at the same time, an even one and the odd one after it.
  const Schema& numbered() const { return numbered_; }
  OutputState& rows() { return *rows_; }
  // Rows with larger numbers are not wanted any more, because a limit has enough.
  int64_t last_number() const { return last_number_.load(std::memory_order_relaxed); }

  // One step of keeping rows, of the merge, or of handing the rows on. Waiting if there is nothing to do before more come.
  InvokeResult Invoke(QueryState& query, size_t index, OutputState& output);

 private:
  struct Run {
    explicit Run(uint64_t number, std::pmr::memory_resource* resource) : number(number), batches(resource) {}
    uint64_t number, rows = 0;
    int64_t last = INT64_MIN;  // the number of the last row so far
    std::pmr::vector<Batch> batches;
    // Or a part of a file, which other runs can share.
    std::shared_ptr<SpillFile> file;
    uint64_t begin = 0, end = 0;
    // Where the merge is.
    std::optional<Batch> head;
    SpillReader reader;
    size_t next = 0;
    uint64_t row = 0;
    int64_t Number() const;
  };
  uint64_t Bytes(const Batch& batch) const;
  uint64_t RowBytes(const Batch& batch, uint64_t row) const;
  void Keep(const Batch& batch, uint64_t number);
  // The first `rows` of the batch.
  void Write(Run& run, const Batch& batch, uint64_t rows);
  // The next batch of a run becomes its head. False if there is none.
  bool Advance(Run& run);
  // Opens these runs, and returns whether all of their heads fit into memory.
  bool Open(std::span<Run> runs);
  // The next rows of the merge, with the number or without it. Nothing at the end, or if the query has ended.
  std::optional<Batch> Merge(QueryState& query, std::span<Run> runs, const Schema& schema);
  // Merges some runs into larger ones until one merge can take all of them.
  void Reduce(QueryState& query);

  const std::shared_ptr<BudgetResource> resource_;
  const std::shared_ptr<QueryBudget> budget_;
  const Schema& schema_;
  const Schema numbered_;
  const uint64_t wanted_, frame_bytes_;
  const uint64_t frame_overhead_;  // what a batch takes in memory beside its values, about
  const uint64_t batch_bytes_;
  uint64_t fixed_bytes_ = 0;           // of a row, without the values of
  std::vector<size_t> varying_;        // these columns.
  const std::shared_ptr<OutputState> rows_ = std::make_shared<OutputState>();
  std::atomic<int64_t> last_number_{INT64_MAX};

  std::mutex mutex_;  // For the next two. One context keeps rows at a time.
  bool keeping_ = false;
  std::atomic<bool> merging_{false};
  std::pmr::vector<Run> runs_;
  std::array<size_t, 2> open_{SIZE_MAX, SIZE_MAX};  // the runs that grow
  // The files that the runs that grow go to, and how many runs each has. A file for each run would be too many, and a single one
  // would keep its space on the disk until all of its runs are merged.
  std::array<std::shared_ptr<SpillFile>, 2> files_;
  std::array<size_t, 2> file_runs_{};
  uint64_t held_ = 0, largest_frame_ = 1;
  bool on_disk_ = false;

  // Of the merge, which the first context does alone.
  bool opened_ = false, ended_ = false;
  std::pmr::vector<uint32_t> heap_;
  std::optional<uint32_t> due_;  // A run whose next batch did not fit into memory. It comes before any other row.
  uint64_t given_ = 0;
  std::optional<Batch> next_;
};
}  // namespace quixote::detail
