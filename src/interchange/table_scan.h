// SPDX-License-Identifier: MIT
#pragma once
#include <atomic>
#include <cstdint>
#include <functional>
#include <memory>
#include <span>
#include <vector>

#include "interchange/internal.h"
#include "quixote/query.h"

namespace quixote::detail {
struct RegisteredScan;
}

namespace quixote::detail::interop {
struct DictFilterTestHooks {
  std::atomic<uint64_t> cache_budget_cap{0};
  std::atomic<size_t> lazy_block_rows{0};
  std::atomic<uint64_t> lazy_block_bytes{0};
  std::atomic<uint64_t> cache_refusals{0};
  std::atomic<uint64_t> lazy_blocks{0};
  std::atomic<uint64_t> error_recovery_blocks{0};
  std::atomic<uint64_t> decode_slices{0};
  std::atomic<uint64_t> char_len_texts{0};
  std::atomic<uint64_t> char_len_caches{0};
  std::atomic<uint64_t> described_dicts{0};
  std::atomic<uint64_t> decoded_texts{0};
};
DictFilterTestHooks& DictFilterHooks();
// Record batches as a producer gave them. Nothing in them is checked or converted.
struct ForeignBatches {
  ForeignBatches() = default;
  ForeignBatches(const ForeignBatches&) = delete;
  ForeignBatches& operator=(const ForeignBatches&) = delete;
  ~ForeignBatches() {
    if (free) free(*this);
    else Free();
  }
  void Free() noexcept {
    for (auto& array : arrays) Release(&array);
    Release(&schema.value);
  }
  // What the producer needs around the release of its memory, if anything. It calls Free().
  std::function<void(ForeignBatches&)> free;
  Owned<ArrowSchema> schema;
  std::vector<ArrowArray> arrays;
  bool pieces = false;              // Only the rows that `look` was asked for, one piece after the other.
  std::vector<std::size_t> places;  // Where the columns that somebody asked for are among those of the batches.
};

// A table of the application that is in memory as a whole. Any thread calls the functions, also several at a time.
struct TableInMemory {
  Schema schema;
  uint64_t rows = 0;
  // For each column: 0 if it has no Arrow dictionary, 2 if it has one with texts whose numbers can go on (see HasTextEntries), and 1 for
  // any other, such as one of string views.
  std::vector<uint8_t> dictionary_columns;
  // True when every batch's dictionary indices and non-nullability were already validated (e.g. CaptureRegisteredScan).
  bool validated = false;
  // All rows of these columns.
  std::function<std::shared_ptr<const ForeignBatches>(std::span<const std::size_t> columns)> open;
  // The same, or only `rows` rows from each of `begins`, up to the end of the table, if that takes less time. Null if it fails.
  std::function<std::shared_ptr<const ForeignBatches>(std::span<const std::size_t> columns, std::span<const uint64_t> begins, uint64_t rows)> look;
};

// Each thread checks and converts the rows that it reads, and of the columns only those that the query needs for them.
Query ScanTable(const Session& session, std::shared_ptr<const TableInMemory> table);

// Validates all readable columns of `batches` upfront and wraps them as an immutable, GIL-free RegisteredScan.
std::shared_ptr<const RegisteredScan> CaptureRegisteredScan(std::shared_ptr<const ForeignBatches> batches, Schema schema);
}  // namespace quixote::detail::interop
