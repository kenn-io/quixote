// SPDX-License-Identifier: MIT
#pragma once
#include <cstring>
#include <memory_resource>
#include <optional>
#include <vector>
#include "expression.h"
#include "batch.h"
#include "memory.h"
#include "text_hash.h"

namespace quixote::detail {
class QueryState;
struct Vector;
// Invocation-local views never escape this context-owned, budgeted scratch.
// Slots form a stack: a parent reclaims its children's slots after evaluation.

// A pool of distinct strings, each with an ID: its number in the order added.
// The bytes go one after another into large blocks that never move, so a view
// from Get stays valid while the pool lives, and a string costs no allocation
// of its own. Each entry keeps its hash: the lookup table then grows without
// hashing stored bytes again, and a merge or partition reuses the hash.
// Append stores a key without looking it up, so the pool may then hold equal
// keys under different IDs. Only a state that appends groups uses it; see
// GroupState::AllowAppending.
//
// Moving a pool keeps its views valid only between pools on the same
// resources, as a moved vector keeps its storage only then.
class StringPool {
 public:
  StringPool(std::pmr::memory_resource* key_storage, std::pmr::memory_resource* resource)
      : blocks_(key_storage), slots_(key_storage), pages_(resource) {}
  static StringPool WithTagMaskForTest(std::pmr::memory_resource* key_storage,
                                       std::pmr::memory_resource* resource,
                                       uint32_t tag_mask) {
    if (tag_mask != 0 && ((~tag_mask) & ((~tag_mask) + 1)) != 0) {
      throw EngineError(ErrorCode::Invalid, "StringPool tag mask must reserve contiguous low ID bits");
    }
    StringPool pool(key_storage, resource);
    pool.tag_mask_ = tag_mask;
    return pool;
  }
  uint32_t tag_mask_for_test() const { return tag_mask_; }
  // Another pool on the same resources.
  StringPool Empty() const { return {blocks_.get_allocator().resource(), pages_.get_allocator().resource()}; }
  int64_t Intern(std::string_view text) { return Intern(text, HashText(text)); }
  // `hash` is HashText(text), already computed by the caller.
  int64_t Intern(std::string_view text, size_t hash) {
    size_t slot = 0;
    if (!slots_.empty()) {
      const auto mask = slots_.size() - 1;
      for (slot = hash & mask; slots_[slot]; slot = (slot + 1) & mask) {
        const auto packed = slots_[slot];
        if ((packed ^ hash) & tag_mask_) continue;
        const auto id = (packed & ~tag_mask_) - 1;
        const auto& entry = At(id);
        if (entry.hash == hash && View(entry) == text) return id;
      }
    }
    return Insert(text, hash, slot);
  }
  // The ID of this text, or -1 if it is not here. Several threads can ask at once.
  int64_t Find(std::string_view text, size_t hash) const {
    if (slots_.empty()) return -1;
    const auto mask = slots_.size() - 1;
    for (auto slot = hash & mask; slots_[slot]; slot = (slot + 1) & mask) {
      const auto packed = slots_[slot];
      if ((packed ^ hash) & tag_mask_) continue;
      const auto id = (packed & ~tag_mask_) - 1;
      const auto& entry = At(id);
      if (entry.hash == hash && View(entry) == text) return id;
    }
    return -1;
  }
  int64_t Append(std::string_view text, size_t hash);
  // The same for many strings whose IDs nobody needs. With a large pool it loads their places ahead.
  void InternAll(std::span<const std::string_view> texts, std::span<const uint64_t> hashes);
  int64_t Intern(const StringPool& other, size_t id) { return Intern(other.Get(id), other.HashOf(id)); }
  // Interning a string of another pool misses the cache three times: on the
  // other pool's entry, on the string's bytes and on the slot here. A caller
  // that knows the IDs ahead starts those loads early, the entry first.
  void PrefetchEntry(size_t id) const { __builtin_prefetch(&At(id), 0, 1); }
  void PrefetchSlot(size_t hash) const {
    if (!slots_.empty()) __builtin_prefetch(slots_.data() + (hash & (slots_.size() - 1)), 0, 1);
  }
  // Return the candidate's stable ID plus one for a later byte prefetch.
  uint32_t PrefetchCandidate(size_t hash) const {
    if (slots_.empty()) return 0;
    const auto slot = slots_[hash & (slots_.size() - 1)];
    if (!slot || ((slot ^ hash) & tag_mask_)) return 0;
    const auto id = slot & ~tag_mask_;
    PrefetchEntry(id - 1);
    return id;
  }
  void PrefetchIntern(const StringPool& other, size_t id) const {
    const auto& entry = other.At(id);
    __builtin_prefetch(other.View(entry).data(), 0, 1);
    PrefetchSlot(entry.hash);
  }
  std::string_view Get(size_t id) const { return View(At(id)); }
  size_t size() const { return size_; }
  // The bytes of its longest string, and of all of them.
  size_t longest() const { return longest_; }
  size_t bytes() const { return bytes_; }
  size_t HashOf(size_t id) const { return At(id).hash; }
  // The most that adding `count` strings can allocate at once beside their text.
  size_t GrowthBytes(size_t count) const;
  // What the blocks of its strings take, with the ends that stay empty. Another pool that gets the same strings takes about as much.
  size_t BlockBytes() const { return block_bytes_; }
  // What so many more bytes of strings take, if as much stays empty at the ends of blocks as so far. The last one can still fill.
  uint64_t TextGrowthBytes(uint64_t text_bytes) const {
    if (!bytes_) return text_bytes;
    const auto taken = block_bytes_ - (blocks_.back().size() - block_used_);
    return static_cast<uint64_t>(static_cast<double>(text_bytes) * static_cast<double>(taken) / static_cast<double>(bytes_));
  }
  static constexpr size_t kFirstBlock = 1024, kLastBlock = size_t{1} << 16;  // A string of more than half of that has a block of its own.

 private:
  struct Entry {
    size_t hash;
    uint32_t block;
    uint16_t offset, length;
  };
  // A length of UINT16_MAX refers to an entire block. This keeps even
  // very long strings in the same index without narrowing their length.
  std::string_view View(const Entry& entry) const {
    if (!entry.length) return "";
    const auto& block = blocks_[entry.block];
    return {block.data() + entry.offset, entry.length == UINT16_MAX ? block.size() : entry.length};
  }
  // Grow metadata in pages. A large pool can add keys without copying all
  // its entries or keeping room for twice as many distinct strings.
  static constexpr size_t kPageSize = 4096;
  const Entry& At(size_t id) const { return pages_[id / kPageSize][id % kPageSize]; }
  Entry Copy(std::string_view text, size_t hash);
  int64_t Insert(std::string_view text, size_t hash, size_t slot);
  void Grow();

  std::pmr::vector<std::pmr::vector<char>> blocks_;
  size_t block_used_ = 0;  // Bytes written in the last block.
  size_t block_bytes_ = 0;
  // One more than the ID, or zero. Keep a hash byte in the high bits until
  // the IDs need them. A mismatch saves a load of the entry on collisions.
  // Appended strings have no slot.
  uint32_t tag_mask_ = 0xff000000u;
  std::pmr::vector<uint32_t> slots_;
  std::pmr::vector<std::pmr::vector<Entry>> pages_;
  size_t size_ = 0;
  size_t longest_ = 0, bytes_ = 0;
  size_t indexed_ = 0;
};
struct Moments { double mean, m2; };
// The operation and count determine which value sum indexes. Sharing the
// numeric arena keeps a rare large average from growing every scan's scratch.
struct AggregateStorage {
  union Numeric {
    Moments moments;
    Int128 total;
  };
  explicit AggregateStorage(std::pmr::memory_resource* resource) : strings(resource), numbers(resource) {}
  std::pmr::vector<std::pmr::string> strings;
  std::pmr::vector<Numeric> numbers;

  size_t Keep(Numeric value) {
    numbers.push_back(value);
    return numbers.size() - 1;
  }
};

// ANY_VALUE never changes the string it keeps, so groups that keep the same
// text can share one. Each column has a table of the strings it has kept, as
// one more than their index in the storage. A column with more kinds than the
// table may hold has little to share: its table is dropped and each further
// text is stored without a lookup. The tables belong to one storage and must
// be replaced whenever it is.
struct KeptStrings {
  explicit KeptStrings(std::pmr::memory_resource* resource) : columns(resource) {}
  struct Column {
    const void* id;
    std::pmr::vector<uint32_t> slots;
    uint32_t kinds = 0;
  };
  std::pmr::vector<Column> columns;
  // The index in `strings` of a string equal to `text`, added if the column
  // has none on record. `column` tells one aggregate's strings from another's.
  size_t Keep(std::pmr::vector<std::pmr::string>& strings, std::string_view text, const void* column);
};

// The bytes of the strings an expression builds for one batch, one after
// another in blocks that do not move, so the views it hands out stay valid
// until Clear. A string of its own for every row went through the query
// budget twice a row, and every thread of the query met on the budget's
// counters: upper() over 1.5M rows took longer on 16 threads than on one.
class BuiltText {
 public:
  explicit BuiltText(std::pmr::memory_resource* resource) : blocks_(resource) {}
  // Room for `size` bytes.
  char* Allocate(size_t size);
  std::string_view Copy(std::string_view text) {
    if (text.empty()) return {};
    auto* bytes = Allocate(text.size());
    std::memcpy(bytes, text.data(), text.size());
    return {bytes, text.size()};
  }
  // What Allocate can give without a new block, and with the next one.
  size_t Room() const { return blocks_.empty() ? 0 : blocks_.back().capacity() - blocks_.back().size(); }
  size_t NextRoom() const { return blocks_.empty() ? kFirstBlock : std::min(kLastBlock, 2 * blocks_.back().capacity()); }
  // Gives back the last bytes of the room that Allocate gave last.
  void Return(size_t size) { blocks_.back().resize(blocks_.back().size() - size); }
  // Forgets the strings and keeps one block for the next batch, if it has no more than `keep` bytes.
  void Clear(size_t keep = kLastBlock);
  // The length of all strings that were forgotten since the last call.
  uint64_t TakeForgotten() { return std::exchange(forgotten_, 0); }
  uint64_t Bytes() const {
    uint64_t bytes = 0;
    for (const auto& block : blocks_) bytes += block.capacity();
    return bytes;
  }
  // Blocks double from the first size to the last; a longer string gets a block to itself.
  static constexpr size_t kFirstBlock = 4096, kLastBlock = size_t{1} << 20;
 private:
  std::pmr::vector<std::pmr::vector<char>> blocks_;
  uint64_t forgotten_ = 0;
};

struct NestedScratch;
class KeptResults;
struct DeleteKeptResults { void operator()(KeptResults* results) const noexcept; };
class ConstantNestedCache;
struct DeleteConstantNestedCache { void operator()(ConstantNestedCache* cache) const noexcept; };
struct KernelScratch {
  explicit KernelScratch(std::pmr::memory_resource* resource) : slots(resource), aggregate_storage(resource) {}
  struct Slot {
    explicit Slot(std::pmr::memory_resource* resource)
        : values(resource), decimals(resource), strings(resource), built(resource), building(resource), validity(resource), errors(resource), rows(resource) {}
    std::pmr::vector<int64_t> values;
    std::pmr::vector<Int128> decimals;
    std::pmr::vector<std::string_view> strings;
    // The strings this slot's expression built, and one it is building.
    BuiltText built;
    std::pmr::string building;
    // Before a batch of built strings, or after one if others need the memory. A very long string's storage is
    // not kept.
    void ResetBuilt(size_t keep = BuiltText::kLastBlock) {
      built.Clear(keep);
      if (building.capacity() > keep) std::pmr::string(building.get_allocator()).swap(building);
    }
    std::pmr::vector<uint8_t> validity;
    std::pmr::vector<uint8_t> errors;
    // The rows for which one side of an expression is computed.
    std::pmr::vector<uint32_t> rows;
    std::shared_ptr<NestedScratch> nested;
    // Keeps a result alive that whoever uses this slot reads. See KeptResults.
    std::shared_ptr<void> keeps;
    uint64_t Bytes() const {
      return values.capacity() * sizeof(int64_t) + decimals.capacity() * sizeof(Int128) +
             strings.capacity() * sizeof(std::string_view) + built.Bytes() + building.capacity() + validity.capacity() +
             errors.capacity() + rows.capacity() * sizeof(uint32_t);
    }
  };
  std::pmr::vector<Slot> slots;
  AggregateStorage aggregate_storage;
  std::size_t next = 0;
  // Lets the evaluation of one long row, or of a very long expression, stop when its query is cancelled.
  const QueryState* query = nullptr;
  uint32_t evaluated = 0;
  // Only if the stage computes something more than once.
  std::unique_ptr<KeptResults, DeleteKeptResults> reuse;
  // Cached 1-row stored values for constant nested expressions, keyed by expression identity.
  std::unique_ptr<ConstantNestedCache, DeleteConstantNestedCache> constant_nested;
  // What CastPart reads while a nested value is cast.
  const Vector* parts = nullptr;
  // The place of the first row of the batch at hand among all rows of the input. The places of later rows follow, and
  // those of later batches are all greater. Below 2^48. Also the row offset in an unfiltered table.
  uint64_t place = 0;
};
struct Accumulator { uint64_t sum = 0, count = 0; };
class GroupState;

struct SelectedPrefix { size_t predicates, rows; };

// Scratch retains initialized storage; only the returned span contains selected rows.
// A prefix has already run, and predicates from `end` on are left to the caller.
std::span<const uint32_t> SelectRows(KernelScratch& scratch, const BoundPlan& plan,
    std::span<const Column> input,
    uint64_t begin, uint64_t count, std::pmr::vector<uint32_t>& selection,
    ProfileSlot* filter, std::optional<SelectedPrefix> prefix = {}, size_t end = SIZE_MAX);
// nullopt means all rows; an empty selection means no rows.
using Selection = std::optional<std::span<const uint32_t>>;
Column GatherColumn(const std::shared_ptr<QueryBudget>&, const Field&, const Column&,
                    std::span<const uint32_t> selection, bool preserve_storage = false);
// `checked` if the input is a part of a table or comes from a stage of the query, so that nobody has to check its
// offsets again.
// With `takes_numbers`, texts can stay the numbers of dictionary entries although the batch leaves the engine: see StoreTexts.
Batch Project(const std::shared_ptr<QueryBudget>& budget, BudgetResource* resource,
    KernelScratch& scratch, const BoundPlan& plan, std::span<const Column> input,
    uint64_t begin, uint64_t count, Selection selection, bool preserve_storage = false,
    std::optional<Column> row_positions = {}, bool checked = false,
    bool takes_numbers = false);
// A scalar collection can use a contiguous input range directly. Otherwise
// the workers fill a buffer, or the merge does if the size is not known yet.
struct CollectedColumn {
  Buffer view;
  MutableBuffer buffer;
  size_t size() const { return view.size() ? view.size() : buffer.size(); }
  Buffer Freeze() && { return view.size() ? std::move(view) : std::move(buffer).Freeze(); }
  // The bytes per row for an unfiltered table, or zero to build partials.
  size_t Prepare(const std::shared_ptr<QueryBudget>& budget, const BoundExpr& aggregate, const Table& table);
};
void Accumulate(KernelScratch& scratch, const BoundPlan& plan, std::span<const Column> input,
    uint64_t begin, uint64_t count, Selection selection,
    std::span<Accumulator> state, std::span<DecimalSum> decimals, std::span<CollectedColumn> collected = {});
// A long list or text can take a while to build. With a query, both functions stop when that is cancelled.
Batch Reduce(const std::shared_ptr<QueryBudget>& budget,
    const BoundPlan& plan, std::span<const Accumulator> state, std::span<const DecimalSum> decimals, const AggregateStorage& aggregate_storage,
    const QueryState* query = nullptr, std::span<CollectedColumn> collected = {});
void AccumulateGroups(KernelScratch&, const BoundPlan&, std::span<const Column>,
    uint64_t begin, uint64_t count, Selection, GroupState&);
// For the functions of GroupState that map three or four keys, or tuples to count: makes a table from the dictionary entries of each text
// key that comes as their numbers to the strings of the groups, and offers what is known of short texts to the others.
void PrepareTexts(const KernelScratch&, const BoundPlan&, std::span<const Column>, size_t rows, GroupState&);
// Rows for a count of distinct tuples: the keys of the count, and one or zero
// for each tuple.
Batch ReduceTuples(const std::shared_ptr<QueryBudget>&, BudgetResource*, const BoundPlan& count_plan,
                   const GroupState& tuples, size_t begin, size_t count, uint64_t coded_text_mask = 0);
Batch ReduceGroups(const std::shared_ptr<QueryBudget>&, BudgetResource*,
    const BoundPlan&, const GroupState&, std::size_t begin, std::size_t count, const QueryState* query = nullptr,
    uint64_t coded_text_mask = 0, uint64_t counted_text_mask = 0);
}  // namespace quixote::detail
