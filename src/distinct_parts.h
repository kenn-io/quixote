// SPDX-License-Identifier: MIT
#pragma once
#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <memory>
#include <memory_resource>
#include <mutex>
#include <optional>
#include <span>
#include <string_view>
#include <vector>

#include "distinct_lookup.h"
#include "growth_room.h"
#include "memory.h"

namespace quixote::detail {

// The different values of a count(DISTINCT x), or its different pairs of a key and x, when they are too many for a small
// table in each context. Equal rows have the same hash, and that divides all rows into partitions.
//
// A context collects its rows in a block for each partition. Full blocks wait there, next to those that the partition keeps,
// whose rows all differ. From time to time a context makes a pass: it adds the kept rows to a lookup, and then those that
// wait, and keeps the new ones. The lookup belongs to the context, which uses it for one partition after the other, so it is in
// the cache. A table for each partition took two to three times the memory, and to let it grow took longer than all the rest.
//
// If nearly all rows differ, there is no pass before the input ends. Most rows then move once, and never into a table that
// has to grow.
class DistinctParts {
 public:
  enum class Kind : uint8_t { Number, Pair, Text };
  static constexpr size_t kMostPartitions = size_t{1} << kPartitionHashBits;
  static constexpr size_t kMostTextBytes = 1 << 20;  // In a block of texts, unless a single one is longer.
  static constexpr size_t RowBytes(Kind kind) { return kind == Kind::Number ? 8 : 16; }
  // For each row that is kept: itself and two slots.
  static constexpr size_t BytesPerRow(Kind kind) { return RowBytes(kind) + 2 * sizeof(int64_t); }

  struct Pair {
    int64_t key, value;
    uint64_t Hash() const { return HashPair(static_cast<uint64_t>(key), static_cast<uint64_t>(value)); }
    bool Equals(const Pair& other) const { return key == other.key && value == other.value; }
  };
  struct Text {
    uint64_t hash;      // HashText
    const char* bytes;  // The length stands before them, in four bytes.
    uint64_t Hash() const { return hash; }
    bool Equals(const Text& other) const { return hash == other.hash && View() == other.View(); }
    std::string_view View() const {
      uint32_t length;
      std::memcpy(&length, bytes - sizeof(length), sizeof(length));
      return {bytes, length};
    }
  };
  // Some different rows. Those without a key are pairs whose key is NULL.
  struct Rows {
    const int64_t* words = nullptr;
    size_t count = 0;
    bool without_key = false;
    const Text* texts() const { return reinterpret_cast<const Text*>(words); }
  };

  // `partitions` is a power of two. A block has `block_rows`, at most kDistinctBlockRows. Only with `missing_keys` a pair can come
  // without a key. Fewer than `pass_rows` that wait in a partition are not worth a pass.
  DistinctParts(std::pmr::memory_resource* resource, std::shared_ptr<QueryBudget> budget, Kind kind, bool missing_keys,
                size_t contexts, size_t partitions, size_t block_rows, size_t pass_rows = 4096);
  ~DistinctParts();
  DistinctParts(const DistinctParts&) = delete;
  DistinctParts& operator=(const DistinctParts&) = delete;

  // Each context adds its own rows. Any of these calls can make a pass.
  void AddNumbers(size_t context, std::span<const int64_t> numbers);
  void AddPairs(size_t context, std::span<const int64_t> keys, std::span<const int64_t> values);
  void AddWithoutKey(size_t context, std::span<const int64_t> values);
  void AddTexts(size_t context, std::span<const std::string_view> texts, std::span<const uint64_t> hashes);
  // Hands on the blocks that are not full.
  void Flush(size_t context);

  // If this is set, a lookup takes its memory from there, and so do the texts that a partition copies. A partition that gets none keeps
  // its rows as they are.
  void AskForRoom(GrowthRoom* room) { room_ = room; }
  // What a context takes at most with so many more rows, beside its lookup. If they are texts, these have so many bytes, and none is much
  // longer than those before.
  uint64_t GrowthBytes(size_t context, size_t rows, uint64_t text_bytes = 0) const;
  // Of the block that the context begins for its next texts once the last one is full, or after so many others.
  size_t NextTextBlockBytes(size_t context, size_t others = 0) const;
  // The rows of all blocks. While a context adds some, this can miss a few.
  uint64_t RowCount() const;
  // Calls `visit(Rows)` for all of them, in which a row can come more than once. No context adds any then.
  template <class Visit>
  void EachRow(Visit visit) const { EachRow(parts_.size(), visit); }
  // The same for the first so many partitions. All equal rows are in one.
  template <class Visit>
  void EachRow(size_t partitions, Visit visit) const {
    for (size_t p = 0; p < partitions; ++p) EachRowOf(p, visit);
  }

  // The same for one partition.
  template <class Visit>
  void EachRowOf(size_t p, Visit visit) const {
    for (const auto* blocks : {&parts_[p].kept, &parts_[p].waiting})
      for (const auto& block : *blocks) visit(Rows{block.rows, block.count, p >= hashed_});
    for (const auto& c : contexts_)
      if (const auto at = p < c.cursors.size() ? c.cursors[p] : Cursor{}; at.end) {
        const auto* const rows = at.end - block_rows_ * words();
        visit(Rows{rows, static_cast<size_t>(at.next - rows) / words(), p >= hashed_});
      }
  }

  // When all contexts are done, each partition is a task, or some with few rows together are one. The functions below are for
  // these. The partitions of pairs without a key come after those of the others.
  size_t partitions() const { return parts_.size(); }
  size_t partitions_with_key() const { return hashed_; }
  size_t WaitingRows(size_t part) const { return parts_[part].waiting_rows.load(std::memory_order_relaxed); }
  size_t KeptRows(size_t part) const { return parts_[part].kept_rows.load(std::memory_order_relaxed); }
  uint64_t LookupBytes(size_t rows) const { return NumberLookup::BytesFor(rows); }  // The slots of all lookups have eight bytes.
  // Where a task is. It is over when Finish returns true.
  struct Progress {
    size_t block = 0, rows = 0, most = 0;
    bool started = false;
  };
  // Calls `visit(Rows)` for the different rows of these partitions, about `max_rows` in one call. Of several, only the first one can
  // keep rows, and either all or none are for rows without a key.
  template <class Visit>
  bool Finish(size_t context, Progress& at, size_t first, size_t count, size_t max_rows, Visit visit) {
    for (size_t done = 0; done < max_rows;) {
      const auto rows = FinishBlock(context, at, first, count);
      if (!rows) return true;
      if (rows->count) visit(*rows);
      done += kDistinctBlockRows;
    }
    return false;
  }
  // Whether a context makes a pass now. For tests.
  bool AnyIsBusy() const;
  // Instead: all rows, one block after the other, to write them to disk. No context adds any then. A row can come twice if there is
  // no memory for a lookup.
  std::optional<Rows> NextToSpill();

 private:
  // The bytes of texts, in the order in which a context gets them. Blocks of rows of many partitions refer to one, and the last of
  // these frees it.
  struct TextBlock {
    TextBlock* next = nullptr;
    size_t size = 0, used = 0;  // With this head.
    uint64_t number = 0;
    std::atomic<size_t> users{0};
  };
  struct Block {
    int64_t* rows = nullptr;
    uint32_t count = 0;
    TextBlock* first_text = nullptr;  // The texts are in this one and those up to the last.
    uint64_t last_text = 0;
  };
  struct alignas(64) Part {
    std::mutex mutex;  // Of `waiting`.
    std::pmr::vector<Block> waiting, kept;
    std::pmr::vector<TextBlock*> kept_texts;
    std::atomic<size_t> waiting_rows{0}, kept_rows{0}, seen_rows{0};
    std::atomic<bool> busy{false};  // A context makes a pass.
    std::atomic<uint32_t> round{0};  // Of the last pass.
    explicit Part(std::pmr::memory_resource* r) : waiting(r), kept(r), kept_texts(r) {}
  };
  struct Cursor {
    int64_t *next = nullptr, *end = nullptr;
  };
  // Rows that this context sent on lately. To leave out one that comes again costs less than to send it. This is worth it only if
  // that happens, so a context tries it from time to time.
  struct Seen {
    static constexpr size_t kBytes = 16 << 10;
    RawArray<int64_t> words;
    bool on = true;
    size_t rows = 0, hits = 0, wait = 0, backoff = 1;
    explicit Seen(std::pmr::memory_resource* r) : words(r) {}
  };
  struct alignas(64) Context {
    std::pmr::vector<Cursor> cursors;
    std::pmr::vector<TextBlock*> first_texts;  // Of the block at each cursor.
    std::pmr::vector<Block> pass;              // The blocks of a pass.
    RawArray<int64_t*> free;
    Seen seen;
    NumberLookup numbers;
    RowLookup<Pair> pairs;
    RowLookup<Text> texts;
    TextBlock* text = nullptr;
    size_t longest = 0;  // The longest text that no longer fitted into a block. So much of a block can stay empty.
    size_t started = 0;  // So many cursors have a block.
    explicit Context(std::pmr::memory_resource* r)
        : cursors(r), first_texts(r), pass(r), free(r), seen(r), numbers(r), pairs(r), texts(r) {}
  };
  // Rows without a key are one group of many. They have a quarter as many partitions, as each one takes memory in every context.
  static constexpr unsigned kMissingKeyBits = 2;
  struct Slab {
    void* memory;
    size_t bytes;
  };

  size_t words() const { return RowBytes(kind_) / sizeof(int64_t); }
  size_t BlockBytes() const { return block_rows_ * RowBytes(kind_); }
  size_t SlabBlocks() const;  // In one allocation.
  template <class Use> auto WithLookup(Context& c, Use use);
  template <class Row, bool kFilter> size_t AddRows(Context& c, size_t count, size_t first_part, unsigned bits, auto row_at);
  template <class Row> void AddFiltered(Context& c, size_t count, auto row_at);
  void Start(Context& c, size_t part);
  void Send(Context& c, size_t part, bool may_pass);
  int64_t* NewBlock(Context& c);
  const char* CopyText(Context& c, std::string_view text);
  static const char* Write(TextBlock& block, std::string_view text);
  TextBlock* NewTextBlock(size_t bytes);
  static size_t TextBlockBytes(uint64_t number);
  void Free(TextBlock* block);
  void Leave(TextBlock* block);
  void LeaveTexts(Block& block);
  void TakeTextsAlong(Block& block);
  uint64_t UnkeptTextBytes() const;
  size_t Share(size_t part) const;
  bool IsDue(size_t part, size_t waiting);
  bool TextsPileUp(size_t part, size_t waiting) const;
  size_t DifferentRows(size_t part) const;
  size_t ExpectedRows(size_t part, size_t waiting) const;
  void MakePass(Context& c, size_t part);
  void Fill(Context& c, const Part& part, size_t blocks, size_t room);
  void MakeDistinct(Context& c, const Part& part, size_t block, size_t& have, size_t most);
  void Keep(Context& c, Part& part);
  std::optional<Rows> FinishBlock(size_t context, Progress& at, size_t first, size_t count);

  std::pmr::memory_resource* resource_;
  std::shared_ptr<QueryBudget> budget_;
  const Kind kind_;
  const size_t block_rows_, pass_rows_, hashed_;  // So many partitions for the rows with a key.
  const unsigned bits_;
  const size_t scouts_;
  GrowthRoom* room_ = nullptr;
  std::pmr::deque<Part> parts_;
  std::pmr::deque<Context> contexts_;
  std::mutex slabs_mutex_;
  std::pmr::vector<Slab> slabs_;
  RawArray<int64_t*> spare_;         // Blocks that contexts have too many of. Under the same mutex.
  std::atomic<size_t> spares_{0};
  // What the last pass of a scout found: it has seen so many rows and keeps so many, and of the last ones this share was new.
  alignas(64) std::atomic<size_t> scout_seen_{0};
  std::atomic<size_t> scout_kept_{0};
  std::atomic<float> scout_new_{1};
  // Only for texts. A block of them has those of many partitions, and it is there until all these have made a pass. So the first
  // one that is due begins a round for all.
  std::atomic<uint32_t> round_{0};
  std::atomic<size_t> text_length_{0};  // On average, of those that were new in the last pass.
  alignas(64) std::atomic<uint64_t> waiting_bytes_{0}, text_bytes_{0}, kept_text_bytes_{0};  // Of all texts, and of those that partitions have copied.
  size_t spill_part_ = 0;
  Progress spill_;
};

}  // namespace quixote::detail
