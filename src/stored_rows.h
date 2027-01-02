// SPDX-License-Identifier: MIT
#pragma once
#include "pipeline.h"
#include "scan.h"
#include "spill.h"

namespace quixote::detail {
// The rows of a shared part that took too much memory. All of them are there before the first reader starts, so
// each reader goes through them on its own, and none waits for another. The last one frees them.
struct StoredRows {
  // Rows that one thread reads at once: consecutive frames of the file.
  struct Piece {
    uint64_t offset, bytes, first_row;
    uint64_t memory;  // that its rows take, once they are read
  };

  StoredRows(std::shared_ptr<BudgetResource> r, SpillFile f)
      : resource(std::move(r)), file(std::move(f)), pieces(resource.get()), rest(resource.get()), rest_first(resource.get()) {}
  std::shared_ptr<BudgetResource> resource;
  SpillFile file;
  std::pmr::vector<Piece> pieces;
  std::pmr::vector<Batch> rest;  // the last rows, for which the disk had no more room
  std::pmr::vector<uint64_t> rest_first;  // where each of these batches starts, counted from the first row of all
  size_t readers = 1;  // How many stages go through them. They can do so at the same time.
};

// Collects what the last stage of a shared part hands over. The rows stay in memory until that leaves too little for
// the readers. Then they go to disk, and so does all that follows.
Invocation StoreRows(std::shared_ptr<OutputState> from, std::shared_ptr<SharedResult> part, Schema schema, size_t contexts);

// Copies the columns of a batch for StoreRows that this query is not charged for. Several contexts do so with their
// own batches, side by side. If the copies would take much of the memory, StoreRows makes this one later, a part of the
// batch at a time. Until then nothing shows how much memory it takes.
Batch OwnIfRoom(const std::shared_ptr<QueryBudget>& budget, BudgetResource* resource, Batch batch, OutputState& output);

std::shared_ptr<ScanPlan> ScanStoredRows(Schema schema, std::shared_ptr<const StoredRows> rows);
}  // namespace quixote::detail
