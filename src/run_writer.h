// SPDX-License-Identifier: MIT
#pragma once
#include <atomic>
#include <exception>
#include <functional>
#include <memory>
#include <mutex>
#include <utility>
#include <vector>

#include "batch.h"
#include "merge_parts.h"
#include "runtime.h"
#include "spill.h"

namespace quixote::detail {

// Several contexts write a run of a sort to disk. The order of its rows is known by then. A context takes the next stretch of
// them, copies the rows, makes the bytes of a block and writes these behind what the others have written so far. So the blocks
// lie in the file in any order, and the index of the run says which comes first.
//
// If memory is refused, a context gives its stretch back and leaves the run to the others. The last one needs no more than a
// single context that writes one block after the other.
class RunWriter {
 public:
  struct Sort {
    std::shared_ptr<QueryBudget> budget;
    const KeyBytes& keys;
    bool places;  // Whether the last column has the place of each row in the input.
    ProfileSlot* profile;
    // How many of the `most` rows from this one on make a block. At least one.
    std::function<uint64_t(uint64_t row, uint64_t most)> count;
    std::function<Batch(uint64_t row, uint64_t rows)> copy;
    // One row without a copy of its values.
    std::function<Batch(uint64_t row)> borrow;
  };
  RunWriter(std::pmr::memory_resource* resource, Sort sort, std::size_t contexts);
  // Begins with the rows from `begin` to `end`. Nobody works on another run any more.
  void Begin(std::shared_ptr<SpillFile> file, uint64_t begin, uint64_t end, uint64_t stretch, std::size_t contexts);
  bool working() const { return working_.load(std::memory_order_acquire); }
  // Once all is written: lets go of the file, and gives the index of the run and how long its largest block is.
  std::pair<RunIndex, uint64_t> End(std::pmr::memory_resource* resource);
  // How many runs more than one context has written so far, for tests.
  static std::atomic<uint64_t>& Shared();
  InvokeResult Step(QueryState& query, std::size_t context);

 private:
  struct Stretch { uint64_t begin, end; };
  struct Worker {
    explicit Worker(std::pmr::memory_resource* resource) : index(resource), rows(resource) {}
    Stretch stretch{};
    MutableBuffer bytes;
    RunIndex index;                    // Of the blocks that this context has written,
    std::pmr::vector<uint64_t> rows;   // and the place of each in the run.
    uint64_t largest = 0;
    bool active = false, alone = false;
    std::exception_ptr refused;
  };
  bool Take(Worker& worker);
  void WriteNext(QueryState& query, Worker& worker, std::size_t context);

  const Sort sort_;
  std::pmr::vector<Worker> workers_;
  std::shared_ptr<SpillFile> file_;
  std::atomic<bool> working_{false};

  std::mutex mutex_;
  uint64_t next_ = 0, end_ = 0, stretch_ = 1;
  std::pmr::vector<Stretch> given_back_;
  std::size_t active_ = 0, allowed_ = 0;  // How many contexts work, and how many may.
};
}  // namespace quixote::detail
