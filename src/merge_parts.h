// SPDX-License-Identifier: MIT
#pragma once
#include <array>
#include <atomic>
#include <cstring>
#include <exception>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <vector>

#include "batch.h"
#include "expression.h"
#include "runtime.h"
#include "sort.h"
#include "spill.h"

namespace quixote::detail {

// The keys of a row as bytes, which order like the rows themselves. Of long keys it has only the beginning. Then rows with
// the same beginning cannot be told apart, and all of them are in one part.
class KeyBytes {
 public:
  static constexpr std::size_t most = 256;
  explicit KeyBytes(const BoundPlan& plan) : plan_(plan) {}
  struct Made {
    std::array<std::byte, most> bytes;
    std::size_t size = 0;
    bool cut = false;
  };
  void Make(std::span<const Column> columns, uint64_t row, Made& made) const;

 private:
  const BoundPlan& plan_;
};

// Where a row stands in a merge: its keys and, if they are equal, its place. That is its place in the input, or the number
// of its run and its place in there. So no two rows are equal, unless their keys are cut.
struct RowPlace {
  std::span<const std::byte> key;
  bool cut = false;
  uint64_t first = 0, second = 0;
  // Less than zero if this one comes first.
  int Compare(const RowPlace& other) const;
};

// The blocks of a run, each with its place in the file, the rows before it, and its first row.
class RunIndex {
 public:
  explicit RunIndex(std::pmr::memory_resource* resource) : blocks_(resource), keys_(resource) {}
  // `place` is the one of the first row in the input, if the run has them.
  void Add(uint64_t offset, uint64_t rows, const KeyBytes::Made& key, uint64_t place);
  // Takes the memory for one more block, so that Add() cannot fail.
  void MakeRoom();
  // Takes the memory for so many blocks with so many bytes of keys.
  void Reserve(std::size_t blocks, std::size_t key_bytes) { blocks_.reserve(blocks), keys_.reserve(key_bytes); }
  void Append(const RunIndex& from, std::size_t block);
  std::size_t key_bytes() const { return keys_.size(); }
  std::size_t size() const { return blocks_.size(); }
  uint64_t offset(std::size_t block) const { return blocks_[block].offset; }
  uint64_t rows_before(std::size_t block) const { return blocks_[block].rows_before; }
  uint64_t rows() const { return rows_; }
  uint64_t rows(std::size_t block) const { return (block + 1 < blocks_.size() ? blocks_[block + 1].rows_before : rows_) - blocks_[block].rows_before; }
  RowPlace first(std::size_t block, bool places, uint64_t run) const {
    const auto& b = blocks_[block];
    const auto begin = block ? blocks_[block - 1].key_end : 0;
    return {std::span(keys_).subspan(begin, b.key_end - begin), b.cut, places ? b.place : run, places ? 0 : b.rows_before};
  }

 private:
  struct Block { uint64_t offset, rows_before, place, key_end; bool cut; };
  std::pmr::vector<Block> blocks_;
  std::pmr::vector<std::byte> keys_;
  uint64_t rows_ = 0;
};

// The next rows of a run in a merge, all from one block.
struct MergeHead {
  KeyWords::Row row;
  uint64_t end = 0;
  RowSizes::Of size;
  const std::byte* places = nullptr;  // Of the rows in the input, if the runs have them.
  void Open(const KeyWords& words, const RowSizes& sizes, const Batch& batch, bool with_places, uint64_t begin, uint64_t rows_end) {
    words.Open(row, batch, begin);
    size = sizes(batch);
    end = rows_end;
    const auto& last = Columns(batch).back();
    places = with_places ? last.values.data() + last.offset * sizeof(uint64_t) : nullptr;
  }
  uint64_t place() const {
    uint64_t value;
    std::memcpy(&value, places + row.row * sizeof(value), sizeof(value));
    return value;
  }
};

// Appends rows in their order until one of the heads ends, or until there are `most` rows or `bytes` bytes. `room` says
// whether the list can take one more. The number of a head stands for its batch.
template <std::size_t most_heads, class Room>
void MergeRows(std::span<MergeHead> heads, const KeyWords& words, uint64_t most, uint64_t bytes, const Room& room, std::pmr::vector<SortRow>& rows) {
  if (heads.empty()) return;
  // Rows with equal keys follow their places in the input, or the order in which the runs came.
  const auto before = [&](std::size_t a, std::size_t b) {
    return words.Before(heads[a].row, heads[b].row, heads[a].places ? heads[a].place() < heads[b].place() : a < b);
  };
  LeastRow<most_heads> least;
  least.Begin(heads.size(), before);
  uint64_t taken = 0;
  while (rows.size() < most) {
    auto& head = heads[*least];
    const auto size = head.size(head.row.row);
    if (!rows.empty() && (taken + size > bytes || !room())) break;
    taken += size;
    rows.push_back({*least, head.row.row++});
    if (head.row.row == head.end) break;
    words.Read(head.row);
    least.Next(before);
  }
}

// The last merge of a sort on disk, by several contexts. Borders between rows divide all runs into parts. A context takes
// the next part, finds it in each run and merges it. The parts go out in their order. A block of a run in which a border
// lies is read for the part before it and for the one after it.
//
// The first part that has not gone out never waits for the others. Those after it wait in memory, up to a limit. If memory is
// refused, they give theirs back and begin again later, and fewer contexts go on.
class MergeParts {
 public:
  static constexpr std::size_t most_runs = 64;  // Each is an open file.
  struct Run { const SpillFile* file; const RunIndex* index; uint64_t bytes; };  // The oldest first.
  enum class Given : uint8_t { Yes, Full, Failed };
  struct Sort {
    std::shared_ptr<QueryBudget> budget;
    const BoundPlan& plan;
    uint64_t offset;      // How many rows to leave out at the start.
    const Schema& spill_schema;
    const KeyWords& words;
    const RowSizes& sizes;
    bool places;          // Whether the runs hold the place of each row in the input.
    bool narrow;          // Whether decimals can stay narrow in the output.
    uint64_t piece;       // About how many bytes go out in one batch.
    ProfileSlot* profile;
    // Gives a batch to the next stage, which can have no room for it now. Both are called with the lock of the parts held.
    std::function<Given(const Batch&)> give;
    std::function<Batch(const Batch&, uint64_t begin, uint64_t rows)> slice;
    // Hears how much the merge can still take. Called with the same lock.
    std::function<void(uint64_t)> needs;
  };

  MergeParts(std::pmr::memory_resource* resource, Sort sort);
  // Divides the runs. False if fewer than two contexts can work with so many bytes. `largest` is that of the largest block.
  bool Plan(std::span<const Run> runs, std::size_t contexts, uint64_t bytes, uint64_t largest);
  // How many runs two contexts can merge with so much memory.
  static uint64_t MostRuns(const Schema& spill_schema, uint64_t bytes, uint64_t largest, uint64_t piece) {
    const auto each = Overhead(spill_schema);
    return bytes / 2 > 2 * (piece + each) ? (bytes / 2 - 2 * (piece + each)) / (2 * (largest + each)) : 0;
  }
  // What it takes at most, from Plan() on.
  uint64_t bytes() const { return workers_.size() * each_ + most_waiting_; }
  std::size_t contexts() const { return workers_.size(); }
  // How many merges have been divided so far, for tests.
  static std::atomic<uint64_t>& Divided();

  enum class State : uint8_t { Working, Done, NoMemory };
  // Done once all rows are out and all contexts have let go of their memory. NoMemory if there is none for a single context
  // and no row has gone out. The caller can then merge in another way.
  State state() const { return state_.load(std::memory_order_acquire); }
  InvokeResult Step(QueryState& query, std::size_t context);

 private:
  static constexpr std::size_t kNone = SIZE_MAX;
  // About what a batch takes beside its rows. With many columns or short blocks that can be more than the rows.
  static uint64_t Overhead(const Schema& schema) { return 1024 + 256 * schema.fields.size(); }
  // The first row of a block.
  struct Border { uint32_t run, block; };
  // Where a part goes on in a run.
  struct Cursor {
    std::size_t block = 0;
    uint64_t row = 0;
    bool found = false;  // Whether `row` is right. Otherwise the part begins somewhere in the block.
    bool ended = false;
  };
  struct Part {
    explicit Part(std::pmr::memory_resource* resource) : ready(resource) {}
    std::pmr::vector<std::optional<Batch>> ready;  // The first `given` of them are out.
    std::size_t given = 0;
    uint64_t bytes = 0;  // Of a part that waits for its turn.
    enum class Phase : uint8_t { Free, Taken, Done } phase = Phase::Free;
  };
  struct Worker {
    explicit Worker(std::shared_ptr<BudgetResource> r)
        : resource(std::move(r)), cursors(resource.get()), blocks(resource.get()), heads(resource.get()), batches(resource.get()), rows(resource.get()) {}
    std::shared_ptr<BudgetResource> resource;
    std::size_t part = kNone;
    std::pmr::vector<Cursor> cursors;               // One for each run.
    std::pmr::vector<std::optional<Batch>> blocks;  // The same.
    std::pmr::vector<MergeHead> heads;              // Of the runs that have a block.
    std::pmr::vector<uint32_t> runs;                // The run of each head.
    std::pmr::vector<Batch> batches;
    std::pmr::vector<SortRow> rows;
    bool holds = false;
    std::exception_ptr refused;                     // It got no memory. Its cursors are still right.
  };

  RowPlace First(Border border) const { return runs_[border.run].index->first(border.block, sort_.places, border.run); }
  // Whether the first row of the block comes before the border.
  bool Before(uint32_t run, std::size_t block, Border border) const { return First({run, uint32_t(block)}).Compare(First(border)) < 0; }
  // The first block of the run that does not begin before the border.
  std::size_t FirstBlock(uint32_t run, Border border) const;
  // The first row of the block that does not come before the border.
  uint64_t FirstRow(uint32_t run, std::size_t block, const Batch& rows, Border border) const;
  // The rows before the border, without those of blocks in which it lies.
  uint64_t RowsBefore(Border border) const;
  std::size_t parts() const { return borders_.size() + !bounded_; }

  void Begin(Worker& worker) const;
  // Reads a block for each run that has none and needs one.
  bool Misses(const Worker& worker) const;
  void Load(Worker& worker) const;
  // Puts the cursor on the next row of the part in a new block, or behind it.
  void Settle(Worker& worker, uint32_t run) const;
  // The next rows of the part, or nothing at its end. The cursors move only if there was memory for the rows.
  std::optional<Batch> Merge(Worker& worker, uint64_t& bytes) const;
  static void Drop(Worker& worker);

  Part& At(std::size_t part) { return window_[part % window_.size()]; }
  void GiveLocked(bool& wake, bool& full, bool& failed);
  void ShrinkLocked();
  void FreeLocked(Part& part);
  // Lets go of everything, once no context holds anything. The object itself can live on, because contexts still ask for its state.
  void EndLocked(State state);
  void HoldLocked(Worker& worker, bool holds);
  void TellNeedsLocked() const;

  const Sort sort_;
  const KeyBytes keys_;
  std::pmr::memory_resource* const resource_;
  std::pmr::vector<Run> runs_;
  std::pmr::vector<Border> borders_;
  bool bounded_ = false;  // The last border is the end, because of a limit.
  std::pmr::vector<Worker> workers_;
  uint64_t each_ = 0, most_waiting_ = 0;  // What one context takes, and what the parts can that wait.
  std::atomic<State> state_{State::Working};

  std::mutex mutex_;
  std::pmr::vector<Part> window_;        // The parts from first_ on.
  std::size_t first_ = 0, ahead_ = 1;    // The first part that is not out, and how many from there on may be worked on.
  std::size_t active_ = 0;               // Contexts that hold memory.
  uint64_t waiting_ = 0;                 // The bytes of the parts that wait for their turn.
  uint64_t rows_out_ = 0;
  bool began_ = false, ended_ = false;   // Whether a batch has gone out, and whether no more rows are wanted.
};
}  // namespace quixote::detail
