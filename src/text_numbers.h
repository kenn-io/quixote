// SPDX-License-Identifier: MIT
#pragma once
#include <atomic>
#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <string_view>
#include <vector>

#include "batch.h"
#include "memory.h"
#include "short_texts.h"

namespace quixote::detail {
// Numbers for the texts of a table that came without a dictionary, such as an Arrow table with plain strings. TextEntries says what they save.
// The second query that is faster with numbers for a column makes them while it reads the table, and leaves them beside the batches. So a table that is
// read once costs nothing. The table does not need the numbers, so they are Leftovers.

// The different texts of a column, each once. It only grows, so a number means the same text for good. All threads and queries add to it.
class NumberedPiece;
class NumberedTexts {
 public:
  static constexpr uint32_t kNone = UINT32_MAX;
  // Room for some texts. Texts are added behind the others, so whoever knows how many there were can read them without a lock.
  class Store {
   public:
    Store(uint32_t texts, uint64_t bytes);
    uint32_t Find(std::string_view text, uint64_t hash) const noexcept;
    const int32_t* starts() const noexcept { return starts_.get(); }
    const char* bytes() const noexcept { return bytes_.get(); }

   private:
    friend class NumberedTexts;
    void Add(std::string_view text, uint64_t hash, uint32_t number) noexcept;
    uint64_t Takes() const noexcept { return (mask_ + 1) * sizeof(uint64_t) + (uint64_t{most_texts_} + 1) * sizeof(int32_t) + most_bytes_; }
    const uint32_t most_texts_;
    const uint64_t most_bytes_;
    const uint64_t mask_;
    std::unique_ptr<std::atomic<uint64_t>[]> slots_;  // the high half of a hash, and the number from one. Set after the text is there.
    std::unique_ptr<int32_t[]> starts_;
    std::unique_ptr<char[]> bytes_;
  };
  struct Known {
    std::shared_ptr<const Store> store;
    uint32_t texts = 0;
  };
  // For a table with so many `rows`.
  NumberedTexts(std::shared_ptr<MemoryLedger> ledger, uint64_t rows);
  ~NumberedTexts();
  Known known() const;
  bool IsClosed() const;
  struct New {
    std::string_view text;
    uint64_t hash;
  };
  enum class Added : uint8_t { All, TooMany, NoMemory };
  // The numbers of these texts, which can be new.
  Added Add(std::span<const New> texts, uint32_t* numbers);

 private:
  friend class NumberedPiece;
  void GiveBack() noexcept;
  void Drop(NumberedPiece& piece) noexcept;
  bool Grow(uint64_t more_bytes);
  const std::shared_ptr<MemoryLedger> ledger_;
  const uint32_t most_texts_;
  const uint64_t most_bytes_;
  mutable std::mutex mutex_;  // Held for the texts that are new in a batch, and not for its rows. Nobody asks for memory of a query under it.
  std::shared_ptr<Store> store_;
  uint32_t texts_ = 0;
  uint64_t bytes_ = 0, counted_ = 0;  // `counted_` of the store among the Leftovers
  bool closed_ = false;               // Nothing is added any more, because the memory went back.
  std::vector<NumberedPiece*> pieces_;
};

// The numbers of one text column of a batch, in one or two bytes each. They belong to the batch.
class NumberedPiece {
 public:
  NumberedPiece() = default;
  ~NumberedPiece();
  NumberedPiece(const NumberedPiece&) = delete;
  NumberedPiece& operator=(const NumberedPiece&) = delete;
  bool IsThere() const noexcept { return state_.load(std::memory_order_acquire) > kNone; }
  bool IsHopeless() const noexcept { return state_.load(std::memory_order_relaxed) == kNever; }
  // For the first batch of a table, which stands for the column. Whether somebody has asked this before.
  bool IsWantedAgain() noexcept { return wanted_.load(std::memory_order_relaxed) || wanted_.exchange(true, std::memory_order_relaxed); }
  // The texts of the column, so that queries that begin at the same time add to the same ones. `known` if there are none yet, or new ones.
  std::shared_ptr<NumberedTexts> TextsOfColumn(std::shared_ptr<NumberedTexts> known, const std::shared_ptr<MemoryLedger>& ledger, uint64_t rows);
  // The numbers stay as long as this does.
  class Reading {
   public:
    explicit Reading(NumberedPiece& piece) noexcept;
    ~Reading();
    Reading(const Reading&) = delete;
    Reading& operator=(const Reading&) = delete;
    explicit operator bool() const noexcept { return piece_; }
    const std::byte* numbers() const noexcept { return piece_->numbers_.get(); }
    uint8_t width() const noexcept { return piece_->width_; }
    uint32_t highest() const noexcept { return piece_->highest_; }
    const std::shared_ptr<NumberedTexts>& texts() const noexcept { return piece_->texts_; }

   private:
    NumberedPiece* piece_ = nullptr;
  };
  // Whoever gets true makes the numbers, and calls one of the other two.
  bool Begin() noexcept;
  void GiveUp(bool for_good) noexcept { state_.store(for_good ? kNever : kNone, std::memory_order_release); }
  void Keep(const std::shared_ptr<NumberedTexts>& texts, const uint32_t* numbers, uint64_t rows, uint32_t highest);

 private:
  friend class NumberedTexts;
  static constexpr int32_t kNever = -2, kBusy = -1, kNone = 0;  // or else they are there, for one reader less than this
  std::atomic<int32_t> state_{kNone};
  uint8_t width_ = 0;
  uint32_t highest_ = 0;
  uint64_t bytes_ = 0;
  static constexpr size_t kNowhere = SIZE_MAX;
  size_t place_ = kNowhere;  // among those of `texts_`
  std::unique_ptr<std::byte[]> numbers_;
  std::shared_ptr<NumberedTexts> texts_;
  std::atomic<bool> wanted_{false};
  std::weak_ptr<NumberedTexts> of_column_;  // Under a lock of its own, which a query takes once for each column.
};
NumberedPiece& PieceOf(const Batch& batch, size_t column);
// For how many batches queries made numbers, and how often they read some. For tests.
struct NumberedPieceCounts {
  std::atomic<uint64_t> made{0}, read{0};
};
NumberedPieceCounts& CountsOfNumberedPieces();
// Without making room for one.
NumberedPiece* FindPieceOf(const Batch& batch, size_t column);

// The numbers of a text column of a table, for one query.
class ColumnNumbers {
 public:
  // Null if there are none and the query does not make them, or if they are not worth it. With `may_make` the query would be faster with them. Only
  // the second one of these makes them.
  static std::unique_ptr<ColumnNumbers> Of(const Table& table, size_t column, const std::shared_ptr<QueryBudget>& budget, size_t contexts, bool may_make);
  bool AreThere() const noexcept { return are_there_; }
  // The column as numbers of entries: see Dictionary in utf8.h. Nothing if its texts are the better way.
  std::optional<Column> Read(const Batch& batch, size_t context);

 private:
  // What a context remembers from one batch to the next.
  struct Maker {
    explicit Maker(std::pmr::memory_resource* resource) : recent(resource), fresh(resource), slots(resource) {}
    struct Recent {
      ShortText text;
      uint32_t size = 0, number = 0;  // from one
    };
    std::pmr::vector<Recent> recent;  // Short texts are found here without their hash.
    std::pmr::vector<NumberedTexts::New> fresh;
    std::pmr::vector<uint32_t> slots;  // of `fresh`, from one
  };
  ColumnNumbers(const Table& table, size_t column, const std::shared_ptr<QueryBudget>& budget, size_t contexts);
  // What a context may have for the numbers of a column. All of them together take a sixteenth of the query's memory.
  uint64_t Share() const noexcept { return budget_->state()->limit.load(std::memory_order_relaxed) / contexts_ / 16; }
  bool FitsInMemory(uint64_t rows) const noexcept;
  std::optional<Column> TryRead(const Batch& batch, size_t context);
  template <class Offset> NumberedTexts::Added Number(Maker& maker, const Column& texts, uint64_t rows, uint32_t* numbers);
  // Null if the steps behind this one would have to remember too much for all the dictionaries that a query sees while its texts are added.
  std::shared_ptr<const NestedColumns> Entries(const std::shared_ptr<NumberedTexts>& texts, uint32_t highest);

  const std::shared_ptr<QueryBudget> budget_;
  const std::shared_ptr<BudgetResource> resource_;
  const size_t column_;
  const Type type_;
  const uint64_t table_rows_;
  const size_t contexts_;
  bool are_there_ = false;
  std::atomic<bool> makes_{false};
  std::shared_ptr<NumberedTexts> texts_;
  std::vector<std::unique_ptr<Maker>> makers_;
  std::mutex mutex_;  // For the next ones, once for each batch.
  uint64_t given_entries_ = 0;
  std::vector<std::pair<std::shared_ptr<NumberedTexts>, std::shared_ptr<const NestedColumns>>> entries_;
};
}  // namespace quixote::detail
