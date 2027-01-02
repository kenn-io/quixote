// SPDX-License-Identifier: MIT
#include "interchange/table_scan.h"
#include "entry_values.h"

#include <algorithm>
#include <array>
#include <atomic>
#include <cmath>
#include <cstring>
#include <exception>
#include <map>
#include <mutex>
#include <numeric>
#include <optional>
#include <set>
#include <tuple>

#include "batch.h"
#include "interchange/dictionary_keys.h"
#include "interchange/foreign.h"
#include "nested.h"
#include "pipeline.h"
#include "profile.h"
#include "query.h"
#include "runtime.h"
#include "scan.h"
#include "scan_predicate.h"
#include "some_rows.h"
#include "sql/catalog.h"
#include "string_ops.h"
#include "string_ops_view.h"
#include "utf8.h"

namespace quixote::detail::interop {
namespace {
// Threads take at most so many rows at once, from one large batch or from several small ones.
constexpr uint64_t kPartRows = 32768;
// Entries evaluated per cooperative dictionary-filter claim (multiple of 64 for disjoint bitset words).
constexpr uint64_t kDictFilterBlock = 4096;

struct Dictionary;

// Cached result of one single-column non-throwing predicate over one Dictionary.
// Built lock-free across workers in 4,096-entry blocks; workers never sleep waiting for a peer.
struct DictFilterCache {
  std::atomic<uint8_t> state{0};       // 0 = pending/running, 1 = ready, 2 = fallback/failed
  std::atomic<uint8_t> init_state{0};  // 0 = uninitialized, 1 = initializing, 2 = initialized, 3 = disabled
  std::atomic<uint64_t> rows_reaching{0};
  std::atomic<uint64_t> next_entry{0};
  std::atomic<uint64_t> done_blocks{0};
  bool null_passes = false;
  uint64_t entries = 0;
  uint64_t total_blocks = 0;
  std::optional<MutableBuffer> bits;
  std::atomic<bool> has_error{false};
  std::mutex error_mu;
  std::exception_ptr error;

  bool EnsureReady(const QueryState& query, const Dictionary& dict, const BoundPlan& entry_plan,
                   const std::shared_ptr<QueryBudget>& budget, KernelScratch& scratch,
                   uint64_t entry_byte_budget);
  uint64_t* Words() noexcept { return reinterpret_cast<uint64_t*>(bits->data()); }
};

// Cached UTF-8 character lengths for each entry of a Dictionary, built lock-free in 4,096-entry blocks.
struct DictCharLenCache {
  std::atomic<uint64_t> asked_rows{0};
  std::atomic<uint64_t> scanned_rows{0};
  std::atomic<uint8_t> state{0};       // 0 = pending/running, 1 = ready, 2 = disabled
  std::atomic<uint8_t> init_state{0};  // 0 = uninitialized, 1 = initializing, 2 = allocated, 3 = disabled
  std::atomic<uint64_t> next_entry{0};
  std::atomic<uint64_t> done_blocks{0};
  uint64_t entries = 0;
  uint64_t total_blocks = 0;
  std::optional<MutableBuffer> lengths;

  const int64_t* EnsureReady(const QueryState* query, const Dictionary& dict,
                             const std::shared_ptr<QueryBudget>& budget);
};

// Some of the columns of the batches.
struct Selected {
  Selected(const ForeignBatches& batches, std::span<const size_t> columns) : schema(batches.schema.value) {
    for (const auto column : columns) {
      places.push_back(batches.places.at(column));
      fields.push_back(batches.schema.value.children[places.back()]);
    }
    schema.n_children = static_cast<int64_t>(fields.size());
    schema.children = fields.data();
  }
  Selected(const Selected&) = delete;
  Selected& operator=(const Selected&) = delete;
  std::vector<size_t> places;
  std::vector<ArrowSchema*> fields;
  ArrowSchema schema;  // Not an owner.
};

// A dictionary of a key column. Only the check of its offsets comes later.
struct Dictionary {
  std::shared_ptr<const NestedColumns> entries;
  enum Offsets : uint8_t { kUnknown, kAscend, kBroken };
  mutable std::atomic<Offsets> offsets{kUnknown};
  mutable std::vector<std::unique_ptr<DictFilterCache>> filter_caches;
  mutable DictCharLenCache char_len_cache;
  mutable std::vector<std::unique_ptr<SharedEntryResults>> values;  // Of each EntryValue that is made of it, or null.
  // The threads that need it at the same time each look, instead of waiting for one of them.
  bool Ascends() const {
    auto known = offsets.load(std::memory_order_relaxed);
    if (known == kUnknown) {
      const bool ok = OffsetsAscend(*entries);
      if (ok && entries->dictionary_identity)
        entries->dictionary_identity->offsets_valid.store(true, std::memory_order_release);
      offsets.store(known = ok ? kAscend : kBroken, std::memory_order_relaxed);
    }
    return known == kAscend;
  }
};

bool DictFilterCache::EnsureReady(const QueryState& query, const Dictionary& dict, const BoundPlan& entry_plan,
                                  const std::shared_ptr<QueryBudget>& budget, KernelScratch& scratch,
                                  uint64_t entry_byte_budget) {
  auto rethrow_if_error = [&] {
    if (has_error.load(std::memory_order_acquire)) {
      std::lock_guard lock(error_mu);
      if (error) std::rethrow_exception(error);
    }
  };
  if (const auto s = state.load(std::memory_order_acquire); s != 0) {
    if (s == 1) return true;
    rethrow_if_error();
    return false;
  }

  auto ist = init_state.load(std::memory_order_acquire);
  if (ist == 1 || ist == 3) return false;  // Peer is allocating or cache is disabled; run this slice lazily.
  if (ist == 0) {
    // Check offsets and buffer bounds before claiming initialization.
    if (!dict.entries->length || !dict.Ascends()) {
      state.store(2, std::memory_order_release);
      init_state.store(3, std::memory_order_release);
      return false;
    }
    const Column& dict_texts = dict.entries->columns.front();
    if (const uint64_t end = StringOffset(dict_texts.offsets.data(), dict.entries->length, dict_texts.offset_width);
        end && dict_texts.values.size() < end) {
      state.store(2, std::memory_order_release);
      init_state.store(3, std::memory_order_release);
      return false;
    }
    uint8_t expected = 0;
    if (init_state.compare_exchange_strong(expected, 1, std::memory_order_acq_rel, std::memory_order_acquire)) {
      entries = dict.entries->length;
      const size_t word_count = static_cast<size_t>((entries + 63) / 64);
      const uint64_t bytes = static_cast<uint64_t>(word_count) * sizeof(uint64_t);
      auto& hooks = DictFilterHooks();
      uint64_t available = budget->state()->Available();
      if (const uint64_t cap = hooks.cache_budget_cap.load(std::memory_order_relaxed)) {
        available = std::min<uint64_t>(available, cap);
      }
      if (available < bytes * 4) {
        hooks.cache_refusals.fetch_add(1, std::memory_order_relaxed);
        state.store(2, std::memory_order_release);
        init_state.store(3, std::memory_order_release);
        return false;
      }
      try {
        bits = MutableBuffer::Allocate(budget, bytes);
        const Column null_col = MakeStrings(budget, 1, dict_texts.offset_width,
                                            [](size_t) -> StringValue { return {}; });
        std::pmr::monotonic_buffer_resource local_mem;
        std::pmr::vector<uint32_t> sel(&local_mem);
        null_passes = !SelectRows(scratch, entry_plan, {&null_col, 1}, 0, 1, sel, nullptr).empty();
      } catch (const EngineError& e) {
        bits.reset();
        if (e.code() != ErrorCode::ResourceLimit) {
          std::lock_guard lock(error_mu);
          error = std::current_exception();
          has_error.store(true, std::memory_order_release);
        } else {
          hooks.cache_refusals.fetch_add(1, std::memory_order_relaxed);
        }
        state.store(2, std::memory_order_release);
        init_state.store(3, std::memory_order_release);
        if (e.code() != ErrorCode::ResourceLimit) throw;
        return false;
      } catch (...) {
        bits.reset();
        {
          std::lock_guard lock(error_mu);
          error = std::current_exception();
          has_error.store(true, std::memory_order_release);
        }
        state.store(2, std::memory_order_release);
        init_state.store(3, std::memory_order_release);
        throw;
      }
      total_blocks = (entries + kDictFilterBlock - 1) / kDictFilterBlock;
      init_state.store(2, std::memory_order_release);
    } else if (expected != 2) {
      return false;
    }
  }

  std::pmr::monotonic_buffer_resource local_mem;
  std::pmr::vector<uint32_t> local_sel(&local_mem);
  auto* words = reinterpret_cast<uint64_t*>(bits->data());
  const Column& dict_col = dict.entries->columns.front();
  while (true) {
    if (query.IsTerminal()) {
      state.store(2, std::memory_order_release);
      return false;
    }
    if (state.load(std::memory_order_acquire) != 0) break;
    const uint64_t begin = next_entry.fetch_add(kDictFilterBlock, std::memory_order_relaxed);
    if (begin >= entries) break;
    const uint64_t len = std::min<uint64_t>(kDictFilterBlock, entries - begin);
    std::memset(words + (begin >> 6), 0, static_cast<size_t>((len + 63) >> 6) * sizeof(uint64_t));
    try {
      const uint8_t width = dict_col.offset_width;
      const auto* raw_offsets = dict_col.offsets.data();
      for (uint64_t off = 0; off < len;) {
        uint64_t sub_len = 0;
        const uint64_t start_off = StringOffset(raw_offsets, dict_col.offset + begin + off, width);
        while (off + sub_len < len) {
          const uint64_t next_off = StringOffset(raw_offsets, dict_col.offset + begin + off + sub_len + 1, width);
          const uint64_t cur_bytes = (next_off - start_off) + (sub_len + 1) * (width + 1);
          if (sub_len && cur_bytes > entry_byte_budget) break;
          ++sub_len;
        }
        const auto matched = SelectRows(scratch, entry_plan, {&dict_col, 1}, begin + off, sub_len, local_sel, nullptr);
        for (const uint32_t r : matched) {
          const uint64_t idx = begin + off + r;
          words[idx >> 6] |= (uint64_t{1} << (idx & 63));
        }
        off += sub_len;
      }
    } catch (const EngineError& e) {
      if (e.code() != ErrorCode::ResourceLimit) {
        std::lock_guard lock(error_mu);
        if (!error) error = std::current_exception();
        has_error.store(true, std::memory_order_release);
      } else {
        DictFilterHooks().cache_refusals.fetch_add(1, std::memory_order_relaxed);
      }
      state.store(2, std::memory_order_release);
      if (e.code() != ErrorCode::ResourceLimit) throw;
      return false;
    } catch (...) {
      {
        std::lock_guard lock(error_mu);
        if (!error) error = std::current_exception();
        has_error.store(true, std::memory_order_release);
      }
      state.store(2, std::memory_order_release);
      throw;
    }
    if (done_blocks.fetch_add(1, std::memory_order_acq_rel) + 1 == total_blocks) {
      uint8_t expected = 0;
      state.compare_exchange_strong(expected, 1, std::memory_order_release, std::memory_order_relaxed);
    }
  }

  // Never park waiting on a peer finishing the last block: if the bitset is not ready yet, return false so
  // this worker evaluates its current morsel lazily and picks up the finished bitset on the next morsel.
  const auto s = state.load(std::memory_order_acquire);
  if (s == 1) return true;
  if (s == 2) rethrow_if_error();
  return false;
}

const int64_t* DictCharLenCache::EnsureReady(const QueryState* query, const Dictionary& dict,
                                             const std::shared_ptr<QueryBudget>& budget) {
  if (const auto s = state.load(std::memory_order_acquire); s != 0) {
    return s == 1 ? reinterpret_cast<const int64_t*>(lengths->data()) : nullptr;
  }
  const auto ist = init_state.load(std::memory_order_acquire);
  if (ist == 1 || ist == 3) return nullptr;
  if (ist == 0) {
    if (!dict.entries->length || !dict.Ascends()) {
      state.store(2, std::memory_order_release);
      init_state.store(3, std::memory_order_release);
      return nullptr;
    }
    const Column& dict_texts = dict.entries->columns.front();
    if (const uint64_t end = StringOffset(dict_texts.offsets.data(), dict.entries->length, dict_texts.offset_width);
        end && dict_texts.values.size() < end) {
      state.store(2, std::memory_order_release);
      init_state.store(3, std::memory_order_release);
      return nullptr;
    }
    uint8_t expected = 0;
    if (init_state.compare_exchange_strong(expected, 1, std::memory_order_acq_rel, std::memory_order_acquire)) {
      entries = dict.entries->length;
      const uint64_t bytes = entries * sizeof(int64_t);
      if (budget->state()->Available() < bytes * 4) {
        state.store(2, std::memory_order_release);
        init_state.store(3, std::memory_order_release);
        return nullptr;
      }
      try {
        lengths = MutableBuffer::Allocate(budget, bytes);
        DictFilterHooks().char_len_caches.fetch_add(1, std::memory_order_relaxed);
      } catch (const EngineError& e) {
        lengths.reset();
        state.store(2, std::memory_order_release);
        init_state.store(3, std::memory_order_release);
        if (e.code() != ErrorCode::ResourceLimit) throw;
        return nullptr;
      }
      total_blocks = (entries + kDictFilterBlock - 1) / kDictFilterBlock;
      init_state.store(2, std::memory_order_release);
    } else if (expected != 2) {
      return nullptr;
    }
  }
  auto* dst = reinterpret_cast<int64_t*>(lengths->data());
  const Column& dict_col = dict.entries->columns.front();
  const auto* offsets = dict_col.offsets.data();
  const uint8_t width = dict_col.offset_width;
  const auto* raw = reinterpret_cast<const char*>(dict_col.values.data());
  const Utf8Counter counter = NativeUtf8Counter();
  constexpr size_t kMaxBlocksPerCall = 2;
  for (size_t done_here = 0; done_here < kMaxBlocksPerCall; ++done_here) {
    if (query && query->IsTerminal()) return nullptr;
    if (state.load(std::memory_order_acquire) != 0) break;
    const uint64_t begin = next_entry.fetch_add(kDictFilterBlock, std::memory_order_relaxed);
    if (begin >= entries) break;
    const uint64_t len = std::min<uint64_t>(kDictFilterBlock, entries - begin);
    uint64_t counted = 0;
    for (uint64_t i = 0; i < len; ++i) {
      const uint64_t idx = begin + i;
      const int64_t a = StringOffset(offsets, idx, width);
      const int64_t b = StringOffset(offsets, idx + 1, width);
      if (b > a) {
        dst[idx] = static_cast<int64_t>(counter(std::string_view(raw + a, static_cast<size_t>(b - a))));
        ++counted;
      } else {
        dst[idx] = 0;
      }
    }
    if (counted) DictFilterHooks().char_len_texts.fetch_add(counted, std::memory_order_relaxed);
    if (done_blocks.fetch_add(1, std::memory_order_acq_rel) + 1 == total_blocks) {
      uint8_t expected = 0;
      state.compare_exchange_strong(expected, 1, std::memory_order_release, std::memory_order_relaxed);
    }
  }
  return state.load(std::memory_order_acquire) == 1 ? reinterpret_cast<const int64_t*>(lengths->data()) : nullptr;
}

Column GatherCodedColumn(const std::shared_ptr<QueryBudget>& budget, const Column& col,
                         std::span<const uint32_t> selection) {
  const size_t n = selection.size();
  MutableBuffer vals = MutableBuffer::Allocate(budget, n * sizeof(uint32_t));
  auto* dst = reinterpret_cast<uint32_t*>(vals.data());
  const auto* src = col.values.data() + col.offset * sizeof(uint32_t);
  const auto* validity = col.validity.size() ? reinterpret_cast<const uint8_t*>(col.validity.data()) : nullptr;
  Buffer out_validity;
  if (validity) {
    MutableBuffer vb = MutableBuffer::Allocate(budget, (n + 7) / 8);
    std::memset(vb.data(), 0, vb.size());
    for (size_t i = 0; i < n; ++i) {
      const uint32_t r = selection[i];
      if (bits::GetBit(validity, col.offset + r)) {
        vb.data()[i / 8] |= std::byte(1u << (i % 8));
        std::memcpy(dst + i, src + r * sizeof(uint32_t), sizeof(uint32_t));
      } else {
        dst[i] = 0;
      }
    }
    out_validity = std::move(vb).Freeze();
  } else {
    for (size_t i = 0; i < n; ++i) {
      std::memcpy(dst + i, src + selection[i] * sizeof(uint32_t), sizeof(uint32_t));
    }
  }
  Column out{std::move(vals).Freeze(), std::move(out_validity), 0, 0};
  out.children = col.children;
  return out;
}

Column GatherValidityOnly(const std::shared_ptr<QueryBudget>& budget, const Column& col,
                          std::span<const uint32_t> selection) {
  if (!col.validity.size()) return {};
  const size_t n = selection.size();
  MutableBuffer vb = MutableBuffer::Allocate(budget, (n + 7) / 8);
  std::memset(vb.data(), 0, vb.size());
  const auto* validity = reinterpret_cast<const uint8_t*>(col.validity.data());
  for (size_t i = 0; i < n; ++i) {
    if (bits::GetBit(validity, col.offset + selection[i])) {
      vb.data()[i / 8] |= std::byte(1u << (i % 8));
    }
  }
  return {{}, std::move(vb).Freeze(), 0, 0};
}

Column DecodeStringsSelected(const std::shared_ptr<QueryBudget>& budget, const Column& col,
                             std::span<const uint32_t> selection) {
  const auto* dict = detail::Dictionary(col);
  if (dict) DictFilterHooks().decoded_texts.fetch_add(selection.size(), std::memory_order_relaxed);
  const uint8_t width = dict ? dict->offset_width : col.offset_width;
  const StringColumnView view(col);
  return MakeStrings(budget, selection.size(), width, [&](size_t i) { return view.Get(selection[i]); });
}

Column DecodeByteLengths(const std::shared_ptr<QueryBudget>& budget, const Column& col, uint64_t count,
                         std::optional<std::span<const uint32_t>> selection = {}) {
  const size_t n = selection ? selection->size() : static_cast<size_t>(count);
  MutableBuffer values = MutableBuffer::Allocate(budget, n * sizeof(int64_t));
  auto* out = reinterpret_cast<int64_t*>(values.data());
  const auto* dict = detail::Dictionary(col);
  const auto& texts = dict ? *dict : col;
  const auto* offsets = texts.offsets.data();
  const auto width = texts.offset_width;
  const auto* validity = col.validity.size() ? reinterpret_cast<const uint8_t*>(col.validity.data()) : nullptr;
  auto len32 = [&](uint64_t idx) noexcept -> int64_t {
    int32_t a, b;
    std::memcpy(&a, offsets + idx * sizeof(int32_t), sizeof(int32_t));
    std::memcpy(&b, offsets + (idx + 1) * sizeof(int32_t), sizeof(int32_t));
    return static_cast<int64_t>(b) - static_cast<int64_t>(a);
  };
  auto len64 = [&](uint64_t idx) noexcept -> int64_t {
    int64_t a, b;
    std::memcpy(&a, offsets + idx * sizeof(int64_t), sizeof(int64_t));
    std::memcpy(&b, offsets + (idx + 1) * sizeof(int64_t), sizeof(int64_t));
    return b - a;
  };
  if (!validity && !selection) {
    if (!dict) {
      const uint64_t base = col.offset;
      if (width == 4) {
        for (size_t i = 0; i < n; ++i) out[i] = len32(base + i);
      } else {
        for (size_t i = 0; i < n; ++i) out[i] = len64(base + i);
      }
    } else {
      const auto* numbers = col.values.data() + col.offset * sizeof(uint32_t);
      if (width == 4) {
        for (size_t i = 0; i < n; ++i) {
          uint32_t code;
          std::memcpy(&code, numbers + i * sizeof(uint32_t), sizeof(uint32_t));
          out[i] = len32(code);
        }
      } else {
        for (size_t i = 0; i < n; ++i) {
          uint32_t code;
          std::memcpy(&code, numbers + i * sizeof(uint32_t), sizeof(uint32_t));
          out[i] = len64(code);
        }
      }
    }
    return {std::move(values).Freeze(), {}, 0, 0};
  }
  Buffer out_validity;
  std::byte* out_valid_bytes = nullptr;
  MutableBuffer vb;
  if (validity) {
    vb = MutableBuffer::Allocate(budget, (n + 7) / 8);
    std::memset(vb.data(), 0, vb.size());
    out_valid_bytes = vb.data();
  }
  if (dict) {
    const auto* numbers = col.values.data() + col.offset * sizeof(uint32_t);
    for (size_t i = 0; i < n; ++i) {
      const uint64_t r = selection ? (*selection)[i] : i;
      if (validity && !bits::GetBit(validity, col.offset + r)) {
        out[i] = 0;
        continue;
      }
      if (out_valid_bytes) out_valid_bytes[i / 8] |= std::byte(1u << (i % 8));
      uint32_t code;
      std::memcpy(&code, numbers + r * sizeof(uint32_t), sizeof(uint32_t));
      out[i] = width == 4 ? len32(code) : len64(code);
    }
  } else {
    for (size_t i = 0; i < n; ++i) {
      const uint64_t r = selection ? (*selection)[i] : i;
      if (validity && !bits::GetBit(validity, col.offset + r)) {
        out[i] = 0;
        continue;
      }
      if (out_valid_bytes) out_valid_bytes[i / 8] |= std::byte(1u << (i % 8));
      out[i] = width == 4 ? len32(col.offset + r) : len64(col.offset + r);
    }
  }
  if (validity) out_validity = std::move(vb).Freeze();
  return {std::move(values).Freeze(), std::move(out_validity), 0, 0};
}

Column DecodeCharLengths(const QueryState* query, const std::shared_ptr<QueryBudget>& budget,
                         const Dictionary* dict_meta, uint64_t dict_rows, const Column& col, uint64_t count,
                         std::optional<std::span<const uint32_t>> selection = {}, bool sparse = false) {
  const size_t n = selection ? selection->size() : static_cast<size_t>(count);
  const size_t out_len = sparse ? static_cast<size_t>(count) : n;
  MutableBuffer values = MutableBuffer::Allocate(budget, out_len * sizeof(int64_t));
  auto* out = reinterpret_cast<int64_t*>(values.data());
  if (sparse && out_len) std::memset(out, 0, out_len * sizeof(int64_t));
  const auto* dict = detail::Dictionary(col);
  const auto* validity = col.validity.size() ? reinterpret_cast<const uint8_t*>(col.validity.data()) : nullptr;
  const Utf8Counter counter = NativeUtf8Counter();
  const int64_t* cached = nullptr;
  std::optional<MutableBuffer> local_cache;
  if (dict) {
    if (dict_meta) {
      const uint64_t entries = dict_meta->entries->length;
      const uint64_t asked = dict_meta->char_len_cache.asked_rows.fetch_add(n, std::memory_order_relaxed) + n;
      const uint64_t scanned =
          dict_meta->char_len_cache.scanned_rows.fetch_add(count, std::memory_order_relaxed) + count;
      if (dict_meta->char_len_cache.state.load(std::memory_order_acquire) == 1) {
        cached = reinterpret_cast<const int64_t*>(dict_meta->char_len_cache.lengths->data());
      } else if (entries && asked >= entries) {
        const uint64_t rem = dict_rows > scanned ? dict_rows - scanned : 0;
        const bool started = dict_meta->char_len_cache.init_state.load(std::memory_order_acquire) == 2;
        if (started || (rem > entries &&
                        (scanned == asked || static_cast<double>(rem) * static_cast<double>(asked) >
                                                 static_cast<double>(entries) * static_cast<double>(scanned)))) {
          cached = dict_meta->char_len_cache.EnsureReady(query, *dict_meta, budget);
        }
      }
    } else if (col.children && col.children->length && n >= col.children->length * 2 &&
               OffsetsAscend(*col.children)) {
      const uint64_t entries = col.children->length;
      const uint64_t bytes = entries * sizeof(int64_t);
      const uint64_t end = StringOffset(dict->offsets.data(), entries, dict->offset_width);
      if ((!end || dict->values.size() >= end) && budget->state()->Available() >= bytes * 4) {
        try {
          local_cache = MutableBuffer::Allocate(budget, bytes);
          DictFilterHooks().char_len_caches.fetch_add(1, std::memory_order_relaxed);
          auto* dst = reinterpret_cast<int64_t*>(local_cache->data());
          const auto* offsets = dict->offsets.data();
          const uint8_t width = dict->offset_width;
          const auto* raw = reinterpret_cast<const char*>(dict->values.data());
          uint64_t counted = 0;
          for (uint64_t idx = 0; idx < entries; ++idx) {
            const int64_t a = StringOffset(offsets, idx, width);
            const int64_t b = StringOffset(offsets, idx + 1, width);
            if (b > a) {
              dst[idx] = static_cast<int64_t>(counter(std::string_view(raw + a, static_cast<size_t>(b - a))));
              ++counted;
            } else {
              dst[idx] = 0;
            }
          }
          if (counted) DictFilterHooks().char_len_texts.fetch_add(counted, std::memory_order_relaxed);
          cached = dst;
        } catch (const EngineError& e) {
          local_cache.reset();
          if (e.code() != ErrorCode::ResourceLimit) throw;
        }
      }
    }
  }
  uint64_t direct_counted = 0;
  auto eval_entry = [&](uint32_t code) noexcept -> int64_t {
    if (cached) return cached[code];
    const int64_t a = StringOffset(dict->offsets.data(), code, dict->offset_width);
    const int64_t b = StringOffset(dict->offsets.data(), code + 1, dict->offset_width);
    if (b <= a) return 0;
    ++direct_counted;
    return static_cast<int64_t>(
        counter(std::string_view(reinterpret_cast<const char*>(dict->values.data()) + a,
                                 static_cast<size_t>(b - a))));
  };
  auto eval_flat = [&](uint64_t row_idx) noexcept -> int64_t {
    const int64_t a = StringOffset(col.offsets.data(), row_idx, col.offset_width);
    const int64_t b = StringOffset(col.offsets.data(), row_idx + 1, col.offset_width);
    if (b <= a) return 0;
    ++direct_counted;
    return static_cast<int64_t>(
        counter(std::string_view(reinterpret_cast<const char*>(col.values.data()) + a,
                                 static_cast<size_t>(b - a))));
  };
  if (!validity && !selection) {
    if (dict) {
      const auto* numbers = col.values.data() + col.offset * sizeof(uint32_t);
      for (size_t i = 0; i < n; ++i) {
        uint32_t code;
        std::memcpy(&code, numbers + i * sizeof(uint32_t), sizeof(uint32_t));
        out[i] = eval_entry(code);
      }
    } else {
      for (size_t i = 0; i < n; ++i) out[i] = eval_flat(col.offset + i);
    }
    if (direct_counted) DictFilterHooks().char_len_texts.fetch_add(direct_counted, std::memory_order_relaxed);
    return {std::move(values).Freeze(), {}, 0, 0};
  }
  Buffer out_validity;
  std::byte* out_valid_bytes = nullptr;
  MutableBuffer vb;
  if (validity) {
    vb = MutableBuffer::Allocate(budget, (out_len + 7) / 8);
    std::memset(vb.data(), 0, vb.size());
    out_valid_bytes = vb.data();
  }
  if (dict) {
    const auto* numbers = col.values.data() + col.offset * sizeof(uint32_t);
    for (size_t i = 0; i < n; ++i) {
      const uint64_t r = selection ? (*selection)[i] : i;
      const size_t dst = sparse ? static_cast<size_t>(r) : i;
      if (validity && !bits::GetBit(validity, col.offset + r)) {
        out[dst] = 0;
        continue;
      }
      if (out_valid_bytes) out_valid_bytes[dst / 8] |= std::byte(1u << (dst % 8));
      uint32_t code;
      std::memcpy(&code, numbers + r * sizeof(uint32_t), sizeof(uint32_t));
      out[dst] = eval_entry(code);
    }
  } else {
    for (size_t i = 0; i < n; ++i) {
      const uint64_t r = selection ? (*selection)[i] : i;
      const size_t dst = sparse ? static_cast<size_t>(r) : i;
      if (validity && !bits::GetBit(validity, col.offset + r)) {
        out[dst] = 0;
        continue;
      }
      if (out_valid_bytes) out_valid_bytes[dst / 8] |= std::byte(1u << (dst % 8));
      out[dst] = eval_flat(col.offset + r);
    }
  }
  if (direct_counted) DictFilterHooks().char_len_texts.fetch_add(direct_counted, std::memory_order_relaxed);
  if (validity) out_validity = std::move(vb).Freeze();
  return {std::move(values).Freeze(), std::move(out_validity), 0, 0};
}

// A text column that reads dictionary entries on demand. Metadata for each dictionary is discovered up front,
// while describing its Arrow buffers waits until the first batch that uses it is read and is dropped when its
// last part finishes (or left unpinned once retained descriptions reach 1/16 of the query memory limit).
struct KeyColumn {
  struct Slot {
    std::shared_ptr<const Dictionary> dict;
    size_t first_batch = 0;
    uint64_t rows = 0;
    uint64_t entries = 0;
    uint32_t remaining_parts = 0;
    bool want_share = false;
  };
  static constexpr uint32_t kTexts = UINT32_MAX;
  static constexpr uint64_t kRetainedSlotBytes = 2048;

  KeyColumn(const std::shared_ptr<const ForeignBatches>& batches, const Field& field, size_t column)
      : field(field), texts(*batches, std::span(&column, 1)) {
    if (!HasTextEntries(schema())) return;
    has_any_dict = true;
    using Place = std::tuple<const void*, const void*, int64_t, int64_t>;
    // All batches stay where they are, so what is at the same place is the same.
    std::map<Place, uint32_t> known;
    Place last{};
    uint64_t rows = 0, entries = 0;
    of_batch.assign(batches->arrays.size(), kTexts);
    for (size_t i = 0; i < of_batch.size(); ++i) {
      const auto& array = batches->arrays[i];
      if (!array.length) continue;
      rows += static_cast<uint64_t>(array.length);
      const auto* values = Array(array) ? Array(array)->dictionary : nullptr;
      if (!values || values->length <= 0 || values->length > UINT32_MAX || values->n_buffers != 3 || !values->buffers) continue;
      const Place place{values->buffers[1], values->buffers[2], values->offset, values->length};
      if (place == last && i > 0) {
        const uint32_t id = of_batch[i - 1] == kTexts ? known.at(place) : of_batch[i - 1];
        of_batch[i] = id;
        slots[id].rows += static_cast<uint64_t>(array.length);
        continue;
      }
      // A thread begins a new table whenever another dictionary follows.
      entries += static_cast<uint64_t>(values->length);
      last = place;
      const auto [at, fresh] = known.try_emplace(place, static_cast<uint32_t>(slots.size()));
      if (fresh) {
        Slot slot;
        slot.first_batch = i;
        slot.entries = static_cast<uint64_t>(values->length);
        slots.push_back(std::move(slot));
      }
      of_batch[i] = at->second;
      slots[at->second].rows += static_cast<uint64_t>(array.length);
    }
    has_dicts = !slots.empty();
    use = has_dicts && WorthADictionary(static_cast<int64_t>(std::min<uint64_t>(entries, INT64_MAX)), rows);
    if (use && slots.size() == 1) slots[0].want_share = true;
  }

  void ConfigureFilterCache(size_t filter_idx, size_t total_filters, uint64_t min_ratio) {
    if (filter_cache_min_ratio.size() < total_filters) filter_cache_min_ratio.resize(total_filters, 0);
    filter_cache_min_ratio[filter_idx] = min_ratio;
  }

  template <class Parts>
  void InitParts(const Parts& parts) {
    if (!has_dicts) return;
    for (auto& slot : slots) slot.remaining_parts = 0;
    for (const auto& part : parts) {
      const uint32_t id = of_batch[part.batch];
      if (id != kTexts) ++slots[id].remaining_parts;
    }
    for (auto& slot : slots) {
      // A part can be read in many steps, and all of them can use what is computed for the entries.
      if (slot.remaining_parts > 1 || !entry_values.empty()) slot.want_share = true;
    }
  }

  const ArrowSchema& schema() const { return *texts.fields.front(); }
  const ArrowArray* Array(const ArrowArray& batch) const { return batch.children[texts.places.front()]; }

  std::shared_ptr<const NestedColumns> Describe(const std::shared_ptr<const ForeignBatches>& batches, size_t batch,
                                                const std::shared_ptr<QueryBudget>& budget) const {
    DictFilterHooks().described_dicts.fetch_add(1, std::memory_order_relaxed);
    const std::shared_ptr<void> owner = std::const_pointer_cast<ForeignBatches>(batches);
    // Borrow dictionary offsets (when naturally aligned) and text bytes without charging query working memory.
    return DescribeDictionary(*schema().dictionary, *Array(batches->arrays[batch])->dictionary, field.type,
                              {owner, budget, false});
  }

  std::shared_ptr<const Dictionary> MakeSharedDict(uint32_t id, std::shared_ptr<const NestedColumns> entries) const {
    auto made = std::make_shared<Dictionary>();
    made->entries = std::move(entries);
    if (!entry_values.empty()) made->values.resize(*entry_values.rbegin() + 1);
    for (const auto value : entry_values) made->values[value] = std::make_unique<SharedEntryResults>(bytes_of_lists);
    if (!filter_cache_min_ratio.empty()) {
      const uint64_t rows = slots[id].rows;
      const uint64_t n_entries = slots[id].entries;
      for (size_t fi = 0; fi < filter_cache_min_ratio.size(); ++fi) {
        const uint64_t ratio = filter_cache_min_ratio[fi];
        if (!ratio || !n_entries || rows / ratio < n_entries) continue;
        if (made->filter_caches.empty()) made->filter_caches.resize(filter_cache_min_ratio.size());
        made->filter_caches[fi] = std::make_unique<DictFilterCache>();
      }
    }
    return made;
  }

  std::shared_ptr<const NestedColumns> AcquireDict(const std::shared_ptr<const ForeignBatches>& batches, size_t batch,
                                                   const std::shared_ptr<QueryBudget>& budget, bool allow_pin,
                                                   bool force_pin, std::shared_ptr<const Dictionary>& out_dict) const {
    out_dict.reset();
    const uint32_t id = of_batch[batch];
    const auto& slot = slots[id];
    if (!slot.want_share && !force_pin) return Describe(batches, batch, budget);
    auto& mu = slot_mu_[id & (slot_mu_.size() - 1)];
    {
      std::lock_guard lock(mu);
      if (slot.dict) {
        out_dict = slot.dict;
        return out_dict->entries;
      }
    }
    const uint64_t limit = budget->state()->limit;
    const uint64_t max_retained = std::max<uint64_t>(1, (limit / 16) / kRetainedSlotBytes);
    const bool can_pin = force_pin || (allow_pin && retained_dicts_.load(std::memory_order_relaxed) < max_retained &&
                                       budget->state()->Available() >= limit / 16);
    auto entries = Describe(batches, batch, budget);
    if (!can_pin) return entries;
    auto made = MakeSharedDict(id, std::move(entries));
    {
      std::lock_guard lock(mu);
      if (slots[id].dict) {
        made = slots[id].dict;
      } else if (force_pin || (slots[id].remaining_parts > 0 &&
                               retained_dicts_.load(std::memory_order_relaxed) < max_retained)) {
        slots[id].dict = made;
        retained_dicts_.fetch_add(1, std::memory_order_relaxed);
      }
    }
    out_dict = std::move(made);
    return out_dict->entries;
  }

  void ReleasePart(size_t batch) const {
    if (batch >= of_batch.size()) return;
    const uint32_t id = of_batch[batch];
    if (id == kTexts || !slots[id].want_share) return;
    std::shared_ptr<const Dictionary> dropped;
    auto& mu = slot_mu_[id & (slot_mu_.size() - 1)];
    {
      std::lock_guard lock(mu);
      if (slots[id].remaining_parts > 0 && --slots[id].remaining_parts == 0 && slots[id].dict) {
        dropped = std::move(slots[id].dict);
        retained_dicts_.fetch_sub(1, std::memory_order_relaxed);
      }
    }
  }

  bool CanReadValidity(const ArrowArray& batch) const {
    if (!has_any_dict) return false;
    const auto* col = Array(batch);
    const auto* values = col ? col->dictionary : nullptr;
    return values && values->length >= 0 && values->length <= UINT32_MAX &&
           values->n_buffers == 3 && values->buffers;
  }

  Column ReadValidity(const std::shared_ptr<const ForeignBatches>& batches, size_t batch, uint64_t begin,
                      uint64_t rows, const std::shared_ptr<QueryBudget>& budget, bool validated) const {
    const auto& array = batches->arrays[batch];
    const std::shared_ptr<void> owner = std::const_pointer_cast<ForeignBatches>(batches);
    return ReadKeyValidity(schema(), *Array(array), field, array.offset + static_cast<int64_t>(begin),
                           static_cast<int64_t>(rows), {owner, budget, true}, validated);
  }

  Column Read(const std::shared_ptr<const ForeignBatches>& batches, size_t batch, uint64_t begin, uint64_t rows,
              const std::shared_ptr<QueryBudget>& budget, bool allow_pin,
              std::shared_ptr<const Dictionary>& out_dict, bool validated) const {
    const uint32_t id = of_batch[batch];
    auto entries = AcquireDict(batches, batch, budget, allow_pin, false, out_dict);
    const bool ascends = out_dict ? out_dict->Ascends()
                                  : (slots[id].rows >= entries->length && OffsetsAscend(*entries));
    const auto& array = batches->arrays[batch];
    const std::shared_ptr<void> owner = std::const_pointer_cast<ForeignBatches>(batches);
    return ReadKey(schema(), *Array(array), field, array.offset + static_cast<int64_t>(begin), static_cast<int64_t>(rows),
                   {owner, budget, true}, std::move(entries), ascends, validated);
  }

  std::shared_ptr<const NestedColumns> SharedDictionary(const std::shared_ptr<const ForeignBatches>& batches,
                                                        const std::shared_ptr<QueryBudget>& budget) const {
    if (!use || slots.size() != 1) return nullptr;
    for (size_t i = 0; i < of_batch.size(); ++i)
      if (batches->arrays[i].length > 0 && of_batch[i] != 0) return nullptr;
    try {
      std::shared_ptr<const Dictionary> dict;
      (void)AcquireDict(batches, slots[0].first_batch, budget, true, true, dict);
      return dict && dict->Ascends() ? dict->entries : nullptr;
    } catch (const EngineError& error) {
      if (error.code() != ErrorCode::Invalid) throw;
      return nullptr;
    }
  }

  uint64_t DictRowsOfBatch(size_t batch) const {
    const uint32_t id = of_batch[batch];
    return id == kTexts ? 0 : slots[id].rows;
  }

  Field field;
  Selected texts;
  mutable std::array<std::mutex, 64> slot_mu_;
  mutable std::vector<Slot> slots;
  mutable std::atomic<uint64_t> retained_dicts_{0};
  std::vector<uint64_t> filter_cache_min_ratio;
  std::set<size_t> entry_values;   // Those of the scan that are made of this column.
  SharedEntryResults::Bytes bytes_of_lists;
  std::vector<uint32_t> of_batch;  // Or kTexts, if the texts of the batch are read.
  bool has_any_dict = false;
  bool has_dicts = false;
  bool use = false;
};

// A column of the table, as a key or with its texts.
struct Wanted {
  size_t column;
  const KeyColumn* key = nullptr;
  bool validity_only = false;
  bool Is(const Wanted& other) const {
    return column == other.column && key == other.key && validity_only == other.validity_only;
  }
};

// Columns that are read together.
struct ColumnSet {
  struct KeySpec {
    size_t slot;
    const KeyColumn* key;
    bool validity_only = false;
  };
  ColumnSet(const ForeignBatches& batches, std::span<const size_t> asked, std::span<const Wanted> wanted)
      : size(wanted.size()), others(batches, Others(asked, wanted)) {
    for (size_t slot = 0; slot < size; ++slot) {
      if (wanted[slot].key) keys.push_back({slot, wanted[slot].key, wanted[slot].validity_only});
      else slots.push_back(slot);
    }
  }
  // Where those that are not keys are among the columns that the application was asked for.
  static std::vector<size_t> Others(std::span<const size_t> asked, std::span<const Wanted> wanted) {
    std::vector<size_t> out;
    for (const auto& w : wanted) if (!w.key) out.push_back(static_cast<size_t>(std::ranges::find(asked, w.column) - asked.begin()));
    return out;
  }
  size_t size;
  std::vector<KeySpec> keys;
  std::vector<size_t> slots;  // Of the others.
  Selected others;
};

// `columns` says which columns of `table` the application was asked for.
void CheckBatches(const ForeignBatches& batches, const Schema& table, std::span<const size_t> columns) {
  const auto& schema = batches.schema.value;
  const auto invalid = [] { throw EngineError(ErrorCode::Invalid, "invalid or released Arrow array"); };
  if (!schema.release || !schema.format || std::string_view(schema.format) != "+s") invalid();
  if (std::ranges::any_of(batches.places, [&](size_t place) { return place >= static_cast<size_t>(schema.n_children); })) invalid();
  for (const auto& array : batches.arrays) {
    if (!array.release || array.length < 0 || array.offset < 0 || array.length > INT64_MAX - array.offset ||
        array.n_children != schema.n_children || (array.n_children && !array.children)) invalid();
  }
  // The plan is for the types that the table had before. With others it would read beyond the end of a buffer.
  std::vector<size_t> places(columns.size());
  std::iota(places.begin(), places.end(), size_t{0});
  const Selected selected(batches, places);
  const auto got = ReadSchema(&selected.schema);
  for (size_t i = 0; i < columns.size(); ++i) {
    const auto& want = table.fields[columns[i]];
    if (got.fields[i].type != want.type || (got.fields[i].nullable && !want.nullable))
      throw EngineError(ErrorCode::Type, "the type of an Arrow table has changed since the query was made: column " + want.name + " was " +
                                             want.type.ToString() + " and is " + got.fields[i].type.ToString());
  }
}

// Checks and converts some rows of a batch. The result keeps the memory of the producer. What it converts can take `most_bytes`.
Batch ReadRows(const std::shared_ptr<const ForeignBatches>& batches, const Selected& columns, size_t index, uint64_t begin, uint64_t rows,
               uint64_t most_bytes = UINT64_MAX) {
  struct Part {
    std::shared_ptr<const ForeignBatches> batches;
    std::vector<ArrowArray*> children;
  };
  const auto& whole = batches->arrays[index];
  auto state = std::make_unique<Part>();
  for (const auto place : columns.places) state->children.push_back(whole.children[place]);
  state->batches = batches;
  Owned<ArrowArray> part;
  part.value = whole;
  part.value.offset += static_cast<int64_t>(begin);
  part.value.length = static_cast<int64_t>(rows);
  if (part.value.null_count > 0) part.value.null_count = -1;
  part.value.n_children = static_cast<int64_t>(state->children.size());
  part.value.children = state->children.data();
  part.value.release = [](ArrowArray* array) {
    array->release = nullptr;
    delete static_cast<Part*>(array->private_data);
  };
  part.value.private_data = state.release();
  // Lists and records have all of their items and fields. Each part would check those of the others again.
  const bool cut = begin || static_cast<int64_t>(rows) != whole.length;
  return ReadArray(&columns.schema, &part.value, nullptr, true, cut, most_bytes);
}

class State final : public ScanState {
 public:
  State(std::shared_ptr<const TableInMemory> table, const Schema& schema, std::span<const EntryValue> values, std::shared_ptr<QueryBudget> budget,
        const ScanProjection& projection, size_t contexts)
      : table_(std::move(table)), schema_(schema), entry_values_(values.begin(), values.end()), budget_(std::move(budget)), resource_(budget_), filtering_(projection.filtering),
        end_row_(projection.end_row), joins_(projection.hands_on), kept_tables_(projection.kept_tables), made_row_bytes_(projection.made_row_bytes),
        wanted_filters_(projection.filters), wanted_outputs_(projection.outputs), coded_text_(projection.coded_text),
        gathered_text_(projection.gathered_text),
        coded_filters_(projection.coded_filters), byte_lengths_(projection.byte_lengths),
        char_lengths_(projection.char_lengths), validity_only_(projection.validity_only),
        validity_filters_(projection.validity_filters),
        predicates_(projection.predicates.begin(), projection.predicates.end()) {
    if (!filtering_) wanted_filters_.clear();
    for (const auto* list : {&wanted_filters_, &wanted_outputs_})
      for (const auto wanted : *list)
        if (const auto column = SourceOf(wanted); std::ranges::find(columns_, column) == columns_.end()) columns_.push_back(column);
    BindEntryFilters();
    for (size_t i = 0; i < contexts; ++i) contexts_.push_back(std::make_unique<Context>(&resource_));
  }

  ScanResult Next(QueryState& query, size_t index, uint64_t max_rows, ScanWork& work) override {
    auto& c = *contexts_[index];
    c.query = &query;
    if (columns_.empty()) return Count(max_rows);
    if (!ready_.load(std::memory_order_acquire)) OpenOnce();
    const uint64_t share = PerContextShare();
    const uint64_t entry_budget = std::min<uint64_t>(256 * 1024, share);
    const uint64_t decode_cap = std::min<uint64_t>(2 * 1024 * 1024, share);
    const uint64_t byte_budget = DecodeByteBudget(work, decode_cap);
    if (byte_length_cols_) {
      max_rows = std::min(max_rows, std::max<uint64_t>(64, share / (9 * byte_length_cols_)));
    }
    while (c.begin == c.rows) {
      FinishCurrent(c);
      if (query.IsTerminal()) return {ScanStatus::Yield, {}, 0, 0};
      if (c.part == c.last) {
        const auto claim = next_.fetch_add(1, std::memory_order_relaxed);
        if (claim + 1 >= claims_.size()) return {ScanStatus::Finished, {}, 0, 0};
        c.part = claims_[claim];
        c.apart = false;
        c.last = claims_[claim + 1];
      }
      c.current = parts_[c.part++];
      c.has_current = true;
      ProfileScope read(work.scan_profile, "ArrowScan.Read");
      if (!joins_ || !ReadJoined(c)) Read(*first_columns_, c.current, c.first, c.first_dicts, true);
      c.rows = read.rows = c.current.rows;
    }
    const bool filter_in_scan =
        filtering_ && work.filter_plan && work.scratch && work.selection &&
        (!entry_filters_.empty() || (has_decode_selected_ && !work.filter_plan->predicates.empty()));
    if (filter_in_scan) {
      if (c.begin < c.pending_end) {
        return DrainPendingSlice(c, work, max_rows, byte_budget);
      }
      uint64_t sel_rows = std::min(max_rows, c.rows - c.begin);
      const uint64_t max_sel_rows = std::max<uint64_t>(16, share / sizeof(uint32_t));
      sel_rows = std::min(sel_rows, max_sel_rows);
      uint64_t bytes = 0;
      if (has_decode_filter_) {
        const auto wanted = sel_rows;
        sel_rows = FitDecodedRange(c.begin, sel_rows, MakeFilterDecodeSizer(c.first), byte_budget, bytes);
        NoteDecoded(work, bytes, sel_rows, wanted);
      }
      DecodeFilterSlice(c.first, c.begin, sel_rows, c.slice);
      work.tested_rows += sel_rows;
      const auto selected = !entry_filters_.empty()
                                ? SelectWithEntries(&query, c.current.batch, c.first_dicts, c.slice, sel_rows,
                                                    *work.filter_plan, *work.scratch, *work.selection,
                                                    work.filter_profile, byte_budget, entry_budget)
                                : SelectRows(*work.scratch, *work.filter_plan, c.slice, 0, sel_rows,
                                             *work.selection, work.filter_profile);
      if (!has_decode_selected_ || selected.empty()) {
        if (has_decode_selected_) DictFilterHooks().decode_slices.fetch_add(1, std::memory_order_relaxed);
        c.compact = false;
        c.row = c.begin;
        c.count = sel_rows;
        c.begin += sel_rows;
        c.pending_end = c.begin;
        return {ScanStatus::Ready, {}, c.count, c.current.ordinal + c.row, selected};
      }
      if (ReadsLater() && c.later.empty()) Read(*later_columns_, c.current, c.later, c.later_dicts, true);
      const bool compacting = selected.size() < sel_rows;
      const auto sizer = MakeOutputSizer(c, compacting);
      uint64_t compact_bytes = 0;
      size_t take = FitDecodedSelection(c.begin, selected, sizer, byte_budget, compact_bytes);
      bool use_compact = compacting;
      uint64_t cut_rows = take < selected.size() ? selected[take] : sel_rows;
      if (compacting && !sizer.wide_cols.empty()) {
        const auto uncompact_sizer = MakeOutputSizer(c, false);
        if (PreferUncompacted(c.begin, c.begin + cut_rows, compact_bytes, uncompact_sizer)) {
          use_compact = false;
          cut_rows = FitDecodedRange(c.begin, sel_rows, uncompact_sizer, byte_budget, compact_bytes);
          take = static_cast<size_t>(std::lower_bound(selected.begin(), selected.end(), static_cast<uint32_t>(cut_rows)) -
                                     selected.begin());
          if (take == 0) cut_rows = selected[0];
        }
      }
      DictFilterHooks().decode_slices.fetch_add(1, std::memory_order_relaxed);
      c.compact = use_compact;
      NoteDecoded(work, compact_bytes, cut_rows, sel_rows);
      if (take == selected.size() && cut_rows == sel_rows) {
        c.row = c.begin;
        c.count = sel_rows;
        c.begin += sel_rows;
        c.pending_end = c.begin;
        return {ScanStatus::Ready, {}, c.count, c.current.ordinal + c.row, selected};
      }
      c.pending_sel.clear();
      c.pending_sel.reserve(selected.size() - take);
      for (size_t k = take; k < selected.size(); ++k)
        c.pending_sel.push_back(static_cast<uint32_t>(c.begin + selected[k]));
      c.pending_pos = 0;
      c.pending_end = c.begin + sel_rows;
      c.row = c.begin;
      c.count = cut_rows;
      c.begin += cut_rows;
      return {ScanStatus::Ready, {}, c.count, c.current.ordinal + c.row, selected.first(take)};
    }
    c.count = std::min(max_rows, c.rows - c.begin);
    if (!filtering_ && end_row_ != UINT64_MAX) {
      const uint64_t pos = c.current.ordinal + c.begin;
      if (pos >= end_row_) {
        FinishCurrent(c);
        c.part = c.last;
        return {ScanStatus::Finished, {}, 0};
      }
      c.count = std::min(c.count, end_row_ - pos);
    }
    c.compact = false;
    uint64_t bytes = 0;
    if (has_decode_selected_) {
      if (ReadsLater() && c.later.empty()) Read(*later_columns_, c.current, c.later, c.later_dicts, true);
      const auto sizer = MakeOutputSizer(c, filtering_);
      const auto wanted = c.count;
      c.count = FitDecodedRange(c.begin, c.count, sizer, byte_budget, bytes);
      NoteDecoded(work, bytes, c.count, wanted);
      c.compact = filtering_;
      DictFilterHooks().decode_slices.fetch_add(1, std::memory_order_relaxed);
    }
    if (filtering_ && has_decode_filter_) {
      const auto wanted = c.count;
      c.count = FitDecodedRange(c.begin, c.count, MakeFilterDecodeSizer(c.first), byte_budget, bytes);
      NoteDecoded(work, bytes, c.count, wanted);
    }
    c.row = c.begin;
    c.begin += c.count;
    c.slice.clear();
    if (filtering_) {
      DecodeFilterSlice(c.first, c.row, c.count, c.slice);
    } else {
      Outputs(c);
      std::swap(c.slice, c.output);
    }
    return {ScanStatus::Ready, c.slice, c.count, c.current.ordinal + c.row};
  }

  std::optional<uint64_t> NextOrdinal(size_t index) const override {
    const auto& c = *contexts_[index];
    if (columns_.empty()) {
      const auto row = counted_.load(std::memory_order_relaxed);
      return row < table_->rows ? row : no_more_rows;
    }
    if (!ready_.load(std::memory_order_acquire)) return 0;
    if (c.begin != c.rows) return c.current.ordinal + c.begin;
    if (c.part != c.last) return parts_[c.part].ordinal;
    const auto claim = next_.load(std::memory_order_relaxed);
    return claim + 1 < claims_.size() ? parts_[claims_[claim]].ordinal : no_more_rows;
  }

  std::optional<std::span<const Column>> BorrowOutput(size_t index, uint32_t) override {
    if (has_decode_selected_) return {};
    auto& c = *contexts_[index];
    Outputs(c);
    return c.output;
  }
  ScanOutput Hydrate(size_t index, uint32_t rows, std::span<const uint32_t> selection) override {
    auto& c = *contexts_[index];
    if (selection.empty() && ((ReadsLater() && c.later.empty()) || has_decode_selected_ || byte_length_cols_)) {
      c.output.assign(outputs_.size(), Column{});
      return {c.output, true};
    }
    if (!selection.empty() && has_decode_selected_ && c.compact) {
      if (ReadsLater() && c.later.empty()) Read(*later_columns_, c.current, c.later, c.later_dicts, true);
      c.output.clear();
      c.output.reserve(outputs_.size());
      const bool all = selection.size() == rows;
      for (size_t i = 0; i < outputs_.size(); ++i) {
        const auto& out = outputs_[i];
        bool gathered = all;
        const Column src = out.value ? ValueOf(c, out, all ? std::nullopt : std::optional(selection), &gathered) : At(out.early ? c.first : c.later, out.at, c.row);
        if (gathered && !all) {
          c.output.push_back(src);
          continue;
        }
        if (out.decode_selected && detail::Dictionary(src)) {
          c.output.push_back(DecodeStringsSelected(budget_, src, selection));
        } else if (out.is_length) {
          c.output.push_back(DecodeByteLengths(budget_, src, c.count, all ? std::nullopt : std::optional(selection)));
        } else if (out.is_char_length) {
          const uint64_t dict_rows = char_len_keys_[i] ? char_len_keys_[i]->DictRowsOfBatch(c.current.batch) : 0;
          const auto& dicts = out.early ? c.first_dicts : c.later_dicts;
          const Dictionary* dict_meta = out.at < dicts.size() ? dicts[out.at].get() : nullptr;
          c.output.push_back(DecodeCharLengths(c.query, budget_, dict_meta, dict_rows, src, c.count,
                                               all ? std::nullopt : std::optional(selection)));
        } else if (all) {
          c.output.push_back(src);
        } else if (out.is_validity_only) {
          c.output.push_back(GatherValidityOnly(budget_, src, selection));
        } else if (detail::Dictionary(src)) {
          c.output.push_back(GatherCodedColumn(budget_, src, selection));
        } else {
          c.output.push_back(GatherColumn(budget_, schema_.fields[wanted_outputs_[i]], src, selection));
        }
      }
      return {c.output, true};
    }
    Outputs(c, selection.size() == rows ? std::nullopt : std::optional(selection));
    return {c.output, selection.size() == rows};
  }
  std::vector<std::shared_ptr<const NestedColumns>> SharedOutputDictionaries() override {
    if (columns_.empty()) return {};
    if (!ready_.load(std::memory_order_acquire)) OpenOnce();
    std::vector<std::shared_ptr<const NestedColumns>> result(output_keys_.size());
    for (size_t i = 0; i < output_keys_.size(); ++i)
      if (output_keys_[i]) result[i] = output_keys_[i]->SharedDictionary(batches_, budget_);
    return result;
  }
  std::optional<uint64_t> EstimatePassingRows(const BoundPlan& filter_plan, KernelScratch& scratch) override {
    if (filter_plan.predicates.empty()) return table_->rows;
    if (!filtering_ || !table_->rows || !ready_.load(std::memory_order_acquire)) return {};
    constexpr uint64_t kPieces = 32, kPieceRows = 128;
    const uint64_t all = table_->rows;
    const uint64_t pieces = std::min<uint64_t>(kPieces, (all + kPieceRows - 1) / kPieceRows);
    std::vector<uint64_t> begins(static_cast<size_t>(pieces), 0);
    for (uint64_t p = 1; p < pieces; ++p)
      begins[static_cast<size_t>(p)] = (all - std::min<uint64_t>(all, kPieceRows)) * p / (pieces - 1);
    const auto length = [&](size_t p) {
      return std::min<uint64_t>(kPieceRows, all - std::min<uint64_t>(begins[p], all));
    };
    std::pmr::monotonic_buffer_resource local_mem;
    std::pmr::vector<uint32_t> selection(&local_mem);
    std::vector<Column> first_cols, slice;
    std::vector<std::shared_ptr<const Dictionary>> first_dicts;
    size_t current = 0;
    uint64_t piece_rows = 0, piece_passed = 0;
    double sum = 0.0, squares = 0.0;
    const auto finish_piece = [&] {
      if (!piece_rows) return;
      const double share = static_cast<double>(piece_passed) / static_cast<double>(piece_rows);
      sum += share;
      squares += share * share;
      piece_rows = piece_passed = 0;
    };
    try {
      FindPieces(batches_->arrays.size(), begins, length,
                 [&](size_t i) { return static_cast<uint64_t>(batches_->arrays[i].length); },
                 [&](size_t piece, size_t batch, uint64_t row, uint64_t count) {
        if (std::exchange(current, piece) != piece) finish_piece();
        Read(*first_columns_, Part{batch, row, count, 0}, first_cols, first_dicts, false);
        DecodeFilterSlice(first_cols, 0, count, slice);
        if (!entry_filters_.empty()) {
          piece_passed += SelectWithEntries(nullptr, batch, first_dicts, slice, count, filter_plan, scratch, selection,
                                            nullptr, 256 * 1024, 256 * 1024).size();
        } else {
          piece_passed += SelectRows(scratch, filter_plan, slice, 0, count, selection, nullptr).size();
        }
        piece_rows += count;
      });
    } catch (const EngineError& error) {
      if (error.code() == ErrorCode::Cancelled) throw;
      return {};
    }
    finish_piece();
    if (!pieces) return {};
    const double mean = sum / static_cast<double>(pieces);
    const double variance = std::max(0.0, squares / static_cast<double>(pieces) - mean * mean);
    const double spread = std::sqrt(variance / static_cast<double>(pieces));
    const double conservative = mean - spread;
    if (conservative <= 0.0) return 0;
    return static_cast<uint64_t>(conservative * static_cast<double>(all));
  }

 private:
  struct EntryFilter {
    size_t predicate;
    size_t column;
    bool can_fail;
    bool works_on_dict;
    BoundPlan plan;
  };
  struct Part {
    size_t batch;
    uint64_t begin, rows, ordinal;
  };
  struct Output {
    bool early = false;
    bool is_length = false;
    bool is_char_length = false;
    bool decode_selected = false;
    bool is_validity_only = false;
    size_t at = 0;
    std::optional<size_t> value{};  // The EntryValue that it is, of the texts at `at`.
  };
  struct alignas(64) Context {
    explicit Context(std::pmr::memory_resource* r) : pending_sel(r) {}
    const QueryState* query = nullptr;
    size_t part = 0, last = 0;  // The parts left of its claim.
    bool apart = false;         // They are not joined.
    Part current{};
    bool has_current = false;
    uint64_t begin = 0, rows = 0;  // The next row of the part, and how many it has.
    uint64_t row = 0, count = 0;   // The rows that Next gave last.
    bool compact = false;          // Whether Hydrate compacts outputs for the current slice.
    uint64_t pending_end = 0;      // End row offset in `current` covered by `pending_sel`.
    size_t pending_pos = 0;
    std::pmr::vector<uint32_t> pending_sel;
    std::vector<Column> first, later, slice, output;
    std::vector<std::shared_ptr<const Dictionary>> first_dicts, later_dicts;
    void Drop() {
      slice.clear();
      output.clear();
      first.clear();
      later.clear();
      first_dicts.clear();
      later_dicts.clear();
      pending_sel.clear();
      pending_pos = 0;
      pending_end = 0;
      begin = rows = 0;
    }
  };

  void FinishCurrent(Context& c) {
    c.Drop();
    if (c.has_current) {
      c.has_current = false;
      for (const auto& [col, key] : keys_) key->ReleasePart(c.current.batch);
    }
  }

  uint64_t PerContextShare() const noexcept {
    return budget_->state()->limit / 8 / std::max<size_t>(1, contexts_.size());
  }

  static uint64_t DecodeByteBudget(const ScanWork& work, uint64_t entry_budget) noexcept {
    uint64_t cap = entry_budget;
    if (std::isfinite(work.room)) {
      cap = std::min<uint64_t>(cap, static_cast<uint64_t>(std::max(0.0, work.room)));
    }
    return cap;
  }

  struct OutputSizer {
    struct DecodeCol {
      StringColumnView view;
      uint8_t width;
      double times = 1;  // See EntryValue.
    };
    struct WideCol {
      const Type* type;
      const Column* col;
    };
    std::vector<DecodeCol> decode_cols;
    std::vector<WideCol> wide_cols;
    uint64_t fixed_per_row = 0;

    uint64_t RowBytes(size_t row) const {
      uint64_t bytes = fixed_per_row;
      for (const auto& dc : decode_cols) {
        const auto v = dc.view.Get(row);
        bytes += 1 + dc.width + (v ? dc.times == 1 ? v->size() : static_cast<uint64_t>(static_cast<double>(v->size()) * dc.times) : 0);
      }
      for (const auto& wc : wide_cols) {
        bytes += ColumnRangeBytes(*wc.type, *wc.col, row, 1);
      }
      return bytes;
    }
  };

  OutputSizer MakeFilterDecodeSizer(std::span<const Column> first_cols) const {
    OutputSizer sizer;
    for (size_t fi = 0; fi < filters_.size(); ++fi) {
      if (!filter_decode_[fi]) continue;
      const Column& col = first_cols[filters_[fi]];
      if (const auto* dict = detail::Dictionary(col)) {
        sizer.decode_cols.push_back({StringColumnView(col), dict->offset_width});
      }
    }
    return sizer;
  }

  void DecodeFilterSlice(std::span<const Column> first_cols, uint64_t row, uint64_t count,
                         std::vector<Column>& slice) const {
    slice.clear();
    slice.reserve(filters_.size());
    for (size_t fi = 0; fi < filters_.size(); ++fi) {
      const Column col = At(first_cols, filters_[fi], row);
      if (filter_decode_[fi]) {
        if (const auto* dict = detail::Dictionary(col)) {
          DictFilterHooks().decoded_texts.fetch_add(count, std::memory_order_relaxed);
          const StringColumnView view(col);
          slice.push_back(MakeStrings(budget_, static_cast<size_t>(count), dict->offset_width,
                                      [&](size_t r) { return view.Get(r); }));
          continue;
        }
      }
      slice.push_back(col);
    }
  }

  OutputSizer MakeOutputSizer(const Context& c, bool compacting) const {
    OutputSizer sizer;
    sizer.decode_cols.reserve(outputs_.size());
    for (size_t i = 0; i < outputs_.size(); ++i) {
      const auto& out = outputs_[i];
      const Column& col = (out.early ? c.first : c.later)[out.at];
      if (out.value && IsText(out)) {
        // How long the values are is known once they are there for all entries. Then they take memory only if they are written out.
        const auto& value = entry_values_[*out.value];
        if (const auto* const ready = ReadyValue(c, out); !ready) {
          sizer.decode_cols.push_back({StringColumnView(col), value.value->type.offset_width(), value.times});
          sizer.fixed_per_row += static_cast<uint64_t>(value.bytes);
          continue;
        } else if (out.decode_selected) {
          auto numbers = col;
          numbers.children = ready->texts;
          sizer.decode_cols.push_back({StringColumnView(numbers), value.value->type.offset_width()});
          if (!ready->only_null_gives_null) sizer.fixed_per_row += static_cast<uint64_t>(value.bytes);
          continue;
        }
      }
      if (out.decode_selected && !out.value) {
        if (const auto* dict = detail::Dictionary(col)) {
          sizer.decode_cols.push_back({StringColumnView(col), dict->offset_width});
          continue;
        }
      }
      if (out.is_length || out.is_char_length) {
        sizer.fixed_per_row += 9;
      } else if (out.is_validity_only) {
        if (compacting) sizer.fixed_per_row += 1;
      } else if (!compacting) {
        // Uncompacted non-decoded outputs are passed through zero-copy in Hydrate/Outputs.
      } else if (detail::Dictionary(col)) {
        sizer.fixed_per_row += 8;
      } else {
        const auto& type = schema_.fields[wanted_outputs_[i]].type;
        if (type.has_byte_offsets() || type.is_nested()) {
          sizer.wide_cols.push_back({&type, &col});
        } else {
          sizer.fixed_per_row += std::max<uint64_t>(8, 1 + (ValueBitWidth(type) + 7) / 8);
        }
      }
    }
    return sizer;
  }

  static bool PreferUncompacted(uint64_t begin, uint64_t end, uint64_t compact_bytes,
                                const OutputSizer& uncompact_sizer) {
    uint64_t uncompact_bytes = 0;
    for (uint64_t r = begin; r < end; ++r) {
      uncompact_bytes += uncompact_sizer.RowBytes(static_cast<size_t>(r));
      if (uncompact_bytes >= compact_bytes) return false;
    }
    return true;
  }

  // Returns how many leading entries of `selected` (relative to `base`) fit within `byte_budget`
  // when decoded in Hydrate (at least 1 when `selected` is non-empty).
  static size_t FitDecodedSelection(uint64_t base, std::span<const uint32_t> selected,
                                    const OutputSizer& sizer, uint64_t byte_budget, uint64_t& used_bytes) {
    used_bytes = 0;
    if (selected.empty()) return 0;
    for (size_t k = 0; k < selected.size(); ++k) {
      const uint64_t row_bytes = sizer.RowBytes(static_cast<size_t>(base + selected[k]));
      if (k && used_bytes + row_bytes > byte_budget) return k;
      used_bytes += row_bytes;
    }
    return selected.size();
  }

  // Exact per-row decoded length bound for a contiguous range [base, base + count). `used_bytes` is what these rows take.
  static uint64_t FitDecodedRange(uint64_t base, uint64_t count, const OutputSizer& sizer, uint64_t byte_budget, uint64_t& used_bytes) {
    used_bytes = 0;
    for (uint64_t k = 0; k < count; ++k) {
      const uint64_t row_bytes = sizer.RowBytes(static_cast<size_t>(base + k));
      if (k && used_bytes + row_bytes > byte_budget) return k;
      used_bytes += row_bytes;
    }
    return count;
  }

  // Tells the stage what it takes to write these texts out, of `count` of `wanted` rows. It finds from that how many fit next time.
  static void NoteDecoded(ScanWork& work, uint64_t bytes, uint64_t count, uint64_t wanted) {
    if (count) work.text_bytes += static_cast<double>(bytes) / static_cast<double>(count);
    work.cut |= count < wanted;
  }

  ScanResult DrainPendingSlice(Context& c, ScanWork& work, uint64_t max_rows, uint64_t byte_budget) {
    auto& selection = *work.selection;
    const uint64_t span_rows = std::min(max_rows, c.pending_end - c.begin);
    uint64_t slice_end = c.begin + span_rows;
    selection.clear();
    const bool compacting = (c.pending_sel.size() - c.pending_pos) < (c.pending_end - c.begin);
    const auto sizer = has_decode_selected_ ? MakeOutputSizer(c, compacting) : OutputSizer{};
    uint64_t bytes = 0;
    const size_t start_pos = c.pending_pos;
    while (c.pending_pos < c.pending_sel.size()) {
      const uint32_t r = c.pending_sel[c.pending_pos];
      if (r >= slice_end) break;
      if (has_decode_selected_) {
        const uint64_t row_bytes = sizer.RowBytes(r);
        if (!selection.empty() && bytes + row_bytes > byte_budget) {
          slice_end = r;
          break;
        }
        bytes += row_bytes;
      }
      selection.push_back(static_cast<uint32_t>(r - c.begin));
      ++c.pending_pos;
    }
    bool use_compact = has_decode_selected_ && compacting && !selection.empty();
    if (use_compact && !sizer.wide_cols.empty()) {
      const auto uncompact_sizer = MakeOutputSizer(c, false);
      if (PreferUncompacted(c.begin, slice_end, bytes, uncompact_sizer)) {
        use_compact = false;
        const uint64_t uncompact_rows = FitDecodedRange(c.begin, span_rows, uncompact_sizer, byte_budget, bytes);
        slice_end = c.begin + uncompact_rows;
        selection.clear();
        c.pending_pos = start_pos;
        while (c.pending_pos < c.pending_sel.size() && c.pending_sel[c.pending_pos] < slice_end) {
          selection.push_back(static_cast<uint32_t>(c.pending_sel[c.pending_pos] - c.begin));
          ++c.pending_pos;
        }
        if (selection.empty() && c.pending_pos < c.pending_sel.size()) {
          slice_end = std::min<uint64_t>(c.begin + span_rows, c.pending_sel[c.pending_pos]);
        }
      }
    }
    if (has_decode_selected_) DictFilterHooks().decode_slices.fetch_add(1, std::memory_order_relaxed);
    c.compact = use_compact;
    c.row = c.begin;
    c.count = slice_end - c.begin;
    NoteDecoded(work, bytes, c.count, span_rows);
    c.begin = slice_end;
    return {ScanStatus::Ready, {}, c.count, c.current.ordinal + c.row,
            std::span<const uint32_t>(selection.data(), selection.size())};
  }

  void BindEntryFilters() {
    if (!filtering_ || predicates_.empty()) return;
    auto only_column = [&](const BoundExpr& expr) -> std::optional<size_t> {
      std::optional<size_t> only;
      bool one = true;
      VisitColumnRefs(expr, [&](size_t c) { one &= !only || *only == c; only = c; });
      if (!one || !only || *only >= wanted_filters_.size()) return {};
      if (!schema_.fields[wanted_filters_[*only]].type.has_byte_offsets()) return {};
      return only;
    };
    std::vector<bool> needs_text(wanted_filters_.size());
    for (const auto& expr : predicates_) {
      if (!only_column(*expr) && !WorksOnDictionary(*expr)) VisitColumnRefs(*expr, [&](size_t c) { if (c < needs_text.size()) needs_text[c] = true; });
    }
    for (size_t i = 0; i < predicates_.size(); ++i) {
      const auto col = only_column(*predicates_[i]);
      if (!col || needs_text[*col]) continue;
      if (std::ranges::find(coded_filters_, wanted_filters_[*col]) == coded_filters_.end()) continue;
      const auto& expr = *predicates_[i];
      // SelectRows already evaluates IS NULL / IS NOT NULL and empty-string = / <> directly on coded
      // columns without copying string bytes or building a dictionary bitset.
      if ((expr.op == Op::IsNull || expr.op == Op::IsNotNull) && expr.left->op == Op::Column) continue;
      if (const auto cmp = TextComparison::Bind(expr); cmp && cmp->literal.empty()) continue;
      auto& f = entry_filters_.emplace_back(EntryFilter{
          i, *col, CanFailOnAnyRow(expr) || CanMakeLongText(expr), WorksOnDictionary(expr), {}});
      f.plan.predicates.push_back(RemapColumns(predicates_[i], [](size_t) { return size_t{0}; }));
    }
    errors_wait_ = !entry_filters_.empty() && predicates_.size() > 1 &&
        std::ranges::any_of(std::span(predicates_).first(predicates_.size() - 1),
                            [](const auto& e) { return CanFailOnAnyRow(*e); });
  }

  size_t SelectDictEntry(const QueryState* query, size_t batch, const Dictionary* dict, size_t filter_idx,
                         const Column& col, uint64_t count, size_t active, bool all,
                         KernelScratch& scratch, std::pmr::vector<uint32_t>& selection,
                         ProfileSlot* filter_profile, uint64_t byte_budget, uint64_t entry_budget) {
    ProfileScope prof(filter_profile);
    const auto& entry = entry_filters_[filter_idx];
    const auto* dict_col = detail::Dictionary(col);
    if (!dict_col) {
      // Non-dictionary chunk (KeyColumn::kTexts): evaluate directly on flat text column.
      return SelectRows(scratch, entry.plan, {&col, 1}, 0, count, selection, nullptr,
                        all ? std::nullopt : std::optional(SelectedPrefix{0, active}))
          .size();
    }

    // Cooperative shared dictionary bitset path for non-throwing predicates when dictionary repeats enough to pay.
    if (query && !entry.can_fail && dict && filter_idx < dict->filter_caches.size() && dict->filter_caches[filter_idx]) {
      const uint64_t dict_rows = filter_keys_[entry.column]->DictRowsOfBatch(batch);
      const uint64_t min_ratio = entry.works_on_dict ? 4 : 2;
      if (dict->entries->length && dict_rows / min_ratio >= dict->entries->length) {
        auto& cache = *dict->filter_caches[filter_idx];
        const uint64_t entries = dict->entries->length;
        const bool already_ready = cache.state.load(std::memory_order_acquire) == 1;
        bool use_cache = already_ready;
        if (!use_cache && cache.state.load(std::memory_order_relaxed) == 0) {
          if (entry.predicate == 0) {
            use_cache = true;
          } else {
            const uint64_t reached = cache.rows_reaching.fetch_add(active, std::memory_order_relaxed) + active;
            use_cache = reached >= entries / 2;
          }
        }
        if (use_cache && cache.EnsureReady(*query, *dict, entry.plan, budget_, scratch, entry_budget)) {
          const uint64_t* words = cache.Words();
          const bool null_ok = cache.null_passes;
          const auto* numbers = col.values.data() + col.offset * sizeof(uint32_t);
          const auto* validity = col.validity.size() ? reinterpret_cast<const uint8_t*>(col.validity.data()) : nullptr;
          uint32_t* out = selection.data();
          size_t kept = 0;
          if (all) {
            if (!validity) {
              for (uint32_t r = 0; r < count; ++r) {
                uint32_t code;
                std::memcpy(&code, numbers + r * sizeof(uint32_t), sizeof(uint32_t));
                if ((words[code >> 6] >> (code & 63)) & 1) out[kept++] = r;
              }
            } else {
              for (uint32_t r = 0; r < count; ++r) {
                if (bits::GetBit(validity, col.offset + r)) {
                  uint32_t code;
                  std::memcpy(&code, numbers + r * sizeof(uint32_t), sizeof(uint32_t));
                  if ((words[code >> 6] >> (code & 63)) & 1) out[kept++] = r;
                } else if (null_ok) {
                  out[kept++] = r;
                }
              }
            }
          } else {
            if (!validity) {
              for (size_t i = 0; i < active; ++i) {
                const uint32_t r = out[i];
                uint32_t code;
                std::memcpy(&code, numbers + r * sizeof(uint32_t), sizeof(uint32_t));
                if ((words[code >> 6] >> (code & 63)) & 1) out[kept++] = r;
              }
            } else {
              for (size_t i = 0; i < active; ++i) {
                const uint32_t r = out[i];
                if (bits::GetBit(validity, col.offset + r)) {
                  uint32_t code;
                  std::memcpy(&code, numbers + r * sizeof(uint32_t), sizeof(uint32_t));
                  if ((words[code >> 6] >> (code & 63)) & 1) out[kept++] = r;
                } else if (null_ok) {
                  out[kept++] = r;
                }
              }
            }
          }
          return kept;
        }
      }
    }

    // Lazy fallback: for WorksOnDictionary, SelectRows evaluates directly on coded columns zero-copy.
    if (entry.works_on_dict) {
      return SelectRows(scratch, entry.plan, {&col, 1}, 0, count, selection, nullptr,
                        all ? std::nullopt : std::optional(SelectedPrefix{0, active}))
          .size();
    }
    // Otherwise materialize only the active rows in bounded blocks (never touches unused entries).
    const StringColumnView view(col);
    const uint8_t width = dict_col->offset_width;
    auto& hooks = DictFilterHooks();
    const size_t hook_rows = hooks.lazy_block_rows.load(std::memory_order_relaxed);
    const uint64_t hook_bytes = hooks.lazy_block_bytes.load(std::memory_order_relaxed);
    const size_t kLazyBlock = hook_rows ? hook_rows : 4096;
    const uint64_t kLazyBytes = hook_bytes ? hook_bytes : byte_budget;
    const size_t total = all ? static_cast<size_t>(count) : active;
    uint32_t* out = selection.data();
    std::pmr::monotonic_buffer_resource local_mem;
    std::pmr::vector<uint32_t> sub(&local_mem);
    size_t kept = 0;
    for (size_t off = 0; off < total;) {
      size_t n = 0;
      uint64_t bytes = 0;
      const size_t limit = std::min<size_t>(kLazyBlock, total - off);
      while (n < limit) {
        const auto v = view.Get(all ? (off + n) : out[off + n]);
        const uint64_t row_bytes = 1 + width + (v ? v->size() : 0);
        if (n && bytes + row_bytes > kLazyBytes) break;
        bytes += row_bytes;
        ++n;
      }
      hooks.lazy_blocks.fetch_add(1, std::memory_order_relaxed);
      hooks.decoded_texts.fetch_add(n, std::memory_order_relaxed);
      const Column decoded = MakeStrings(budget_, n, width, [&](size_t i) {
        return view.Get(all ? (off + i) : out[off + i]);
      });
      const auto matched = SelectRows(scratch, entry.plan, {&decoded, 1}, 0, n, sub, nullptr);
      for (const uint32_t r : matched) out[kept++] = all ? static_cast<uint32_t>(off + r) : out[off + r];
      off += n;
    }
    return kept;
  }

  std::span<const uint32_t> SelectWithEntries(const QueryState* query, size_t batch,
                                              std::span<const std::shared_ptr<const Dictionary>> first_dicts,
                                              std::span<const Column> slice, uint64_t count,
                                              const BoundPlan& filter_plan, KernelScratch& scratch,
                                              std::pmr::vector<uint32_t>& selection, ProfileSlot* filter_profile,
                                              uint64_t byte_budget, uint64_t entry_budget) {
    if (filter_plan.predicates.empty() || !count) return {};
    if (selection.size() < count) {
      selection.clear();
      selection.reserve(static_cast<size_t>(count));
      selection.resize(static_cast<size_t>(count));
    }
    size_t active = static_cast<size_t>(count);
    size_t pred = 0;
    bool all = true;
    try {
      for (size_t fi = 0; fi < entry_filters_.size() && active; ++fi) {
        const auto& entry = entry_filters_[fi];
        if (pred < entry.predicate) {
          const auto res = SelectRows(scratch, filter_plan, slice, 0, count, selection, filter_profile,
                                      all ? std::nullopt : std::optional(SelectedPrefix{pred, active}), entry.predicate);
          active = res.size();
          all = false;
          pred = entry.predicate;
        }
        if (active) {
          const size_t first_slot = filters_[entry.column];
          const Dictionary* dict = first_slot < first_dicts.size() ? first_dicts[first_slot].get() : nullptr;
          active = SelectDictEntry(query, batch, dict, fi, slice[entry.column], count, active, all,
                                   scratch, selection, filter_profile, byte_budget, entry_budget);
          all = false;
        }
        pred = entry.predicate + 1;
      }
      if (active && pred < filter_plan.predicates.size()) {
        const auto res = SelectRows(scratch, filter_plan, slice, 0, count, selection, filter_profile,
                                    all ? std::nullopt : std::optional(SelectedPrefix{pred, active}), SIZE_MAX);
        active = res.size();
      }
      return std::span<const uint32_t>(selection.data(), active);
    } catch (const EngineError& error) {
      if (error.code() != ErrorCode::Invalid || !errors_wait_) throw;
    }
    // Deferred error semantics: recover in bounded blocks, keeping dictionary encoding for
    // columns used only by WorksOnDictionary predicates so repeated long strings never spike memory.
    std::vector<bool> flatten(slice.size(), false);
    for (const auto& p : filter_plan.predicates) {
      if (WorksOnDictionary(*p)) continue;
      VisitColumnRefs(*p, [&](size_t slot) {
        if (slot < flatten.size() && detail::Dictionary(slice[slot])) flatten[slot] = true;
      });
    }
    if (std::ranges::none_of(flatten, std::identity{})) {
      return SelectRows(scratch, filter_plan, slice, 0, count, selection, filter_profile);
    }
    auto& hooks = DictFilterHooks();
    const size_t hook_rows = hooks.lazy_block_rows.load(std::memory_order_relaxed);
    const uint64_t hook_bytes = hooks.lazy_block_bytes.load(std::memory_order_relaxed);
    const size_t kRecoverBlock = hook_rows ? hook_rows : 4096;
    const uint64_t kRecoverBytes = hook_bytes ? hook_bytes : byte_budget;
    std::pmr::monotonic_buffer_resource local_mem;
    std::pmr::vector<uint32_t> sub(&local_mem);
    std::vector<Column> block(slice.size());
    uint32_t* out = selection.data();
    size_t kept = 0;
    for (uint64_t off = 0; off < count;) {
      size_t n = 0;
      uint64_t bytes = 0;
      const size_t limit = static_cast<size_t>(std::min<uint64_t>(kRecoverBlock, count - off));
      while (n < limit) {
        uint64_t row_bytes = 0;
        for (size_t slot = 0; slot < slice.size(); ++slot) {
          if (!flatten[slot]) continue;
          const auto* dict = detail::Dictionary(slice[slot]);
          const StringColumnView view(slice[slot]);
          const auto v = view.Get(static_cast<size_t>(off) + n);
          row_bytes += 1 + dict->offset_width + (v ? v->size() : 0);
        }
        if (n && bytes + row_bytes > kRecoverBytes) break;
        bytes += row_bytes;
        ++n;
      }
      for (size_t slot = 0; slot < slice.size(); ++slot) {
        if (flatten[slot]) {
          const auto* dict = detail::Dictionary(slice[slot]);
          const StringColumnView view(slice[slot]);
          block[slot] = MakeStrings(budget_, n, dict->offset_width,
                                    [&](size_t i) { return view.Get(static_cast<size_t>(off) + i); });
        } else {
          block[slot] = slice[slot];
          block[slot].offset += off;
        }
      }
      hooks.error_recovery_blocks.fetch_add(1, std::memory_order_relaxed);
      const auto matched = SelectRows(scratch, filter_plan, block, 0, n, sub, filter_profile);
      for (const uint32_t r : matched) out[kept++] = static_cast<uint32_t>(off + r);
      off += n;
    }
    return std::span<const uint32_t>(out, kept);
  }

  // One context asks the application, and the others wait for it. If that fails, it fails for all of them. Not with
  // std::call_once, which can leave the others waiting for good after an exception.
  void OpenOnce() {
    std::lock_guard lock(open_mutex_);
    if (open_error_) std::rethrow_exception(open_error_);
    if (ready_.load(std::memory_order_relaxed)) return;
    try {
      Open();
    } catch (...) {
      open_error_ = std::current_exception();
      throw;
    }
  }
  void Open() {
    batches_ = table_->open(columns_);
    CheckBatches(*batches_, table_->schema, columns_);
    ChooseColumns();
    uint64_t part_rows = kPartRows;
    size_t coded_cols = 0;
    for (const auto& spec : first_columns_->keys) if (!spec.validity_only) ++coded_cols;
    for (const auto& spec : later_columns_->keys) if (!spec.validity_only) ++coded_cols;
    if (coded_cols) {
      // ReadKey allocates ~4.125 bytes/row when dictionary entries have nulls or indices widen.
      part_rows = std::min<uint64_t>(kPartRows, std::max<uint64_t>(64, PerContextShare() / (coded_cols * 5)));
    }
    uint64_t rows = 0, in_claim = 0;
    for (size_t i = 0; i < batches_->arrays.size(); ++i) {
      const auto length = static_cast<uint64_t>(batches_->arrays[i].length);
      for (uint64_t begin = 0; begin < length; begin += part_rows) {
        const auto count = std::min(part_rows, length - begin);
        if (claims_.empty() || in_claim + count > part_rows) {
          claims_.push_back(parts_.size());
          in_claim = 0;
        }
        in_claim += count;
        parts_.push_back({i, begin, count, rows});
        rows += count;
      }
    }
    claims_.push_back(parts_.size());
    // Joined parts are read as a whole, also the columns that otherwise wait for a row to pass. With texts that can take longer than it
    // saves.
    bool waits = false;
    for (size_t i = 0; i < outputs_.size(); ++i) waits = waits || (!outputs_[i].early && schema_.fields[wanted_outputs_[i]].type.has_byte_offsets());
    if (parts_.size() < kManyBatches || waits || !first_columns_->keys.empty() || !later_columns_->keys.empty() ||
        std::ranges::any_of(columns_, [&](size_t column) { return schema_.fields[column].type.is_nested(); })) joins_ = false;
    if (rows != table_->rows) throw EngineError(ErrorCode::Invalid, "an Arrow table has another number of rows than it said");
    for (auto& [col, key] : keys_) key->InitParts(parts_);
    ready_.store(true, std::memory_order_release);
  }

  ScanResult Count(uint64_t max_rows) {
    auto row = counted_.load(std::memory_order_relaxed);
    uint64_t rows;
    do {
      rows = std::min(max_rows, table_->rows - row);
      if (!rows) return {ScanStatus::Finished, {}, 0, 0};
    } while (!counted_.compare_exchange_weak(row, row + rows, std::memory_order_relaxed));
    return {ScanStatus::Ready, {}, rows, row};
  }

  // What is read first, what only if a row passes, and which keys come as numbers.
  void ChooseColumns() {
    const auto contains = [](const std::vector<size_t>& set, size_t column) { return std::ranges::find(set, column) != set.end(); };
    const auto wanted_key = [&](size_t column, bool require_worth = true, bool allow_empty_dict = false) -> KeyColumn* {
      auto key = std::ranges::find(keys_, column, [](const auto& known) { return known.first; });
      if (key == keys_.end()) {
        const auto place = static_cast<size_t>(std::ranges::find(columns_, column) - columns_.begin());
        keys_.emplace_back(column, std::make_unique<KeyColumn>(batches_, schema_.fields[column], place));
        key = std::prev(keys_.end());
      }
      const bool ok = allow_empty_dict ? key->second->has_any_dict
                                       : (require_worth ? key->second->use : key->second->has_dicts);
      return ok ? key->second.get() : nullptr;
    };
    const auto wanted = [&](size_t column, const std::vector<size_t>& coded, bool require_worth = true) {
      Wanted out{column};
      if (contains(coded, column)) out.key = wanted_key(column, require_worth);
      return out;
    };
    std::vector<Wanted> first, later;
    const auto find = [](const std::vector<Wanted>& set, const Wanted& column) {
      return std::ranges::find_if(set, [&](const Wanted& other) { return other.Is(column); });
    };
    const auto add = [&](std::vector<Wanted>& set, const Wanted& column) {
      const auto at = find(set, column) - set.cbegin();
      if (at == std::ssize(set)) set.push_back(column);
      return static_cast<size_t>(at);
    };
    for (const auto column : wanted_filters_) {
      Wanted w{column};
      bool decode_filter = false;
      if (contains(validity_filters_, column) && schema_.fields[column].type.has_byte_offsets()) {
        if (const auto* key = wanted_key(column, false, true)) {
          w.key = key;
          w.validity_only = true;
        }
      }
      if (!w.key) {
        w = wanted(column, coded_filters_);
        if (!w.key && schema_.fields[column].type.has_byte_offsets()) {
          if (const auto* key = wanted_key(column, false)) {
            w.key = key;
            decode_filter = true;
            has_decode_filter_ = true;
          }
        }
      }
      filters_.push_back(add(first, w));
      filter_keys_.push_back((decode_filter || w.validity_only) ? nullptr : w.key);
      filter_decode_.push_back(decode_filter);
    }
    for (const auto column : wanted_outputs_) {
      if (const auto source = SourceOf(column); source != column) {
        auto* const key = wanted_key(source, false);
        if (key) key->entry_values.insert(column - table_->schema.fields.size()), key->bytes_of_lists = bytes_of_lists_;
        const Wanted texts{source, key};
        const bool text = schema_.fields[column].type.has_byte_offsets();
        const bool early = !filtering_ || find(first, texts) != first.cend();
        Output output{.early = early, .decode_selected = text && !contains(coded_text_, column) && !contains(gathered_text_, column)};
        output.at = add(early ? first : later, texts);
        output.value = column - table_->schema.fields.size();
        of_null_.resize(entry_values_.size());
        of_null_[*output.value] = ValueOfNull(budget_, &resource_, entry_values_[*output.value]);
        // The steps are as large as the texts allow.
        if (text) has_decode_selected_ = true;
        else ++byte_length_cols_;
        outputs_.push_back(output);
        output_keys_.push_back(nullptr);
        char_len_keys_.push_back(nullptr);
        value_keys_.push_back(key);
        continue;
      }
      value_keys_.push_back(nullptr);
      const bool is_len = contains(byte_lengths_, column);
      const bool is_char_len = !is_len && contains(char_lengths_, column);
      const bool is_valid_only = !is_len && !is_char_len && contains(validity_only_, column) &&
                                 schema_.fields[column].type.has_byte_offsets();
      if (is_len || is_char_len) ++byte_length_cols_;
      Wanted output{column};
      bool decode_sel = false;
      bool out_valid_only = false;
      if (is_len) {
        output = wanted(column, byte_lengths_, false);
      } else if (is_char_len) {
        output = wanted(column, char_lengths_, false);
      } else if (is_valid_only) {
        // Reuse an already-read key column in `first` rather than reading the column a second time.
        const auto existing = std::ranges::find_if(first, [&](const Wanted& w) {
          return w.column == column && w.key != nullptr;
        });
        if (existing != first.cend()) {
          output = *existing;
          out_valid_only = true;
        } else if (const auto* key = wanted_key(column, false, true)) {
          output.key = key;
          output.validity_only = true;
          out_valid_only = true;
        }
      } else {
        output = wanted(column, coded_text_, true);
        // Numbers are the shorter way for these, whatever the size of the dictionary, because the consumer writes out the texts of the rows
        // that it keeps. But one that reads numbers itself, or hands them on to such a step, wants none of a dictionary that is too large.
        if (!output.key && !contains(coded_text_, column)) output = wanted(column, gathered_text_, false);
        // Keep dictionary text/binary outputs coded in first/later and decode in byte-bounded slices charged to budget_
        // so 32-bit offsets cannot overflow and tight memory limits are enforced.
        if (!output.key && schema_.fields[column].type.has_byte_offsets()) {
          if (const auto* key = wanted_key(column, false)) {
            output.key = key;
            decode_sel = true;
            has_decode_selected_ = true;
          }
        }
      }
      const bool early = !filtering_ || find(first, output) != first.cend();
      const size_t at = add(early ? first : later, output);
      outputs_.push_back({early, is_len, is_char_len, decode_sel, out_valid_only, at});
      output_keys_.push_back((is_len || is_char_len || decode_sel || out_valid_only) ? nullptr : output.key);
      char_len_keys_.push_back(is_char_len ? output.key : nullptr);
    }
    // Keep only entry filters whose filter column actually resolved to a KeyColumn.
    // Record per-filter minimum reuse ratios so lazy dictionary creation allocates caches only where they pay.
    std::erase_if(entry_filters_, [&](const EntryFilter& f) { return !filter_keys_[f.column]; });
    for (size_t fi = 0; fi < entry_filters_.size(); ++fi) {
      if (entry_filters_[fi].can_fail) continue;
      auto* key = const_cast<KeyColumn*>(filter_keys_[entry_filters_[fi].column]);
      key->ConfigureFilterCache(fi, entry_filters_.size(), entry_filters_[fi].works_on_dict ? 4 : 2);
    }
    first_columns_.emplace(*batches_, columns_, first);
    later_columns_.emplace(*batches_, columns_, later);
  }

  void Read(const ColumnSet& set, const Part& part, std::vector<Column>& out,
            std::vector<std::shared_ptr<const Dictionary>>& out_dicts, bool allow_pin) {
    auto read = [&](const Selected& columns) {
      BudgetResource scratch(budget_);
      return ImportBatch(budget_, &scratch, ReadRows(batches_, columns, part.batch, part.begin, part.rows), false);
    };
    std::vector<Column> columns(set.size);
    out_dicts.assign(set.size, nullptr);
    if (!set.others.fields.empty()) {
      const auto others = read(set.others);
      for (size_t i = 0; i < set.slots.size(); ++i) columns[set.slots[i]] = Columns(others)[i];
    } else {
      const auto& whole = batches_->arrays[part.batch];
      if (whole.null_count < -1 || whole.null_count > whole.length || whole.n_buffers != 1 || !whole.buffers ||
          whole.dictionary || (whole.null_count > 0 && !whole.buffers[0]) ||
          whole.offset + static_cast<int64_t>(part.begin + part.rows) > (INT64_MAX - 7)) {
        throw EngineError(ErrorCode::Invalid, "invalid or released Arrow array");
      }
      if (whole.buffers[0]) {
        const auto* bits = static_cast<const uint8_t*>(whole.buffers[0]);
        for (uint64_t i = 0; i < part.rows; ++i) {
          if (!bits::GetBit(bits, whole.offset + static_cast<int64_t>(part.begin + i)))
            throw EngineError(ErrorCode::NotImplemented, "null record-batch rows are unsupported");
        }
      }
    }
    for (const auto& spec : set.keys) {
      if (spec.validity_only) {
        columns[spec.slot] = spec.key->CanReadValidity(batches_->arrays[part.batch])
                                 ? spec.key->ReadValidity(batches_, part.batch, part.begin, part.rows, budget_,
                                                          table_->validated)
                                 : Columns(read(spec.key->texts)).front();
      } else {
        columns[spec.slot] = spec.key->of_batch[part.batch] == KeyColumn::kTexts
                                 ? Columns(read(spec.key->texts)).front()
                                 : spec.key->Read(batches_, part.batch, part.begin, part.rows, budget_, allow_pin,
                                                  out_dicts[spec.slot], table_->validated);
      }
    }
    out = std::move(columns);
  }
  // Reads the part that the context has taken together with the next ones of its claim, and copies them into one, if they are small. See
  // SmallBytes(). Otherwise it has read nothing and returns false.
  bool ReadJoined(Context& c) {
    const auto& budget = *budget_->state();
    if (c.part == c.last || c.apart || (!kept_tables_ && budget.Used() > budget.limit / 4)) return false;
    const auto most = JoinedBytes(budget);
    const std::array<const ColumnSet*, 2> sets{&*first_columns_, &*later_columns_};  // The columns that are read at once, and the others.
    std::array<std::vector<Column>, 2> columns;
    uint64_t rows = 0, bytes = 0;
    size_t count = 0;
    try {
      std::array<std::vector<Batch>, 2> read;
      for (; c.part - 1 + count != c.last; ++count) {
        const auto& next = parts_[c.part - 1 + count];
        uint64_t more = 0;
        for (size_t s = 0; s < sets.size(); ++s) {
          if (!sets[s]->size) continue;
          const auto& batch = read[s].emplace_back(ReadRows(batches_, sets[s]->others, next.batch, next.begin, next.rows));
          for (size_t i = 0; i < Columns(batch).size(); ++i) more += ColumnRangeBytes(batch.schema().fields[i].type, Columns(batch)[i], 0, next.rows);
        }
        if (count && bytes + more + (rows + next.rows) * made_row_bytes_ > most) break;
        rows += next.rows;
        bytes += more;
      }
      // As if all rows were as long as these.
      c.apart = count == 1 || bytes > SmallBytes(kept_tables_ && !filtering_) * count || (kept_tables_ && !CopiesFit(budget, kept_tables_, table_->rows, static_cast<double>(bytes) / static_cast<double>(rows)));
      for (size_t s = 0; s < sets.size() && !c.apart; ++s) {
        if (!sets[s]->size) continue;
        const auto joined = JoinBatches(budget_, std::span(read[s]).first(count));
        columns[s].assign(Columns(joined).begin(), Columns(joined).end());
      }
    } catch (const EngineError& error) {
      // The query can do without the copies if there is no memory for them. And a value that is damaged only counts if a row of its part
      // passes the filter. The parts tell that, one by one.
      if (error.code() == ErrorCode::Cancelled) throw;
      c.apart = true;
    }
    if (c.apart) return false;
    c.first = std::move(columns[0]);
    c.later = std::move(columns[1]);
    c.first_dicts.assign(c.first.size(), nullptr);
    c.later_dicts.assign(c.later.size(), nullptr);
    c.part += count - 1;
    c.current.rows = rows;
    return true;
  }
  static Column At(std::span<const Column> columns, size_t column, uint64_t row) {
    auto out = columns[column];
    out.offset += row;
    return out;
  }
  // Without any column the table is not opened.
  bool ReadsLater() const { return later_columns_ && later_columns_->size; }
  // The column of the table that a column of the scan is made of.
  size_t SourceOf(size_t column) const {
    const auto own = table_->schema.fields.size();
    return column < own ? column : entry_values_[column - own].column;
  }
  bool IsText(const Output& output) const { return entry_values_[*output.value].value->type.has_byte_offsets(); }
  static const SharedEntryResults* SharedValue(const Context& c, const Output& output) {
    const auto& dictionaries = output.early ? c.first_dicts : c.later_dicts;
    const auto* const dictionary = output.at < dictionaries.size() ? dictionaries[output.at].get() : nullptr;
    return dictionary && *output.value < dictionary->values.size() ? dictionary->values[*output.value].get() : nullptr;
  }
  static const EntryResults* ReadyValue(const Context& c, const Output& output) {
    const auto* const shared = SharedValue(c, output);
    return shared ? shared->Ready() : nullptr;
  }
  // The values for the rows that Next gave. Those outside of `selection` can be anything, or are left out if it says that they are `gathered`.
  Column ValueOf(Context& c, const Output& output, std::optional<std::span<const uint32_t>> selection, bool* gathered = nullptr) {
    const auto& value = entry_values_[*output.value];
    const Column texts = At(output.early ? c.first : c.later, output.at, c.row);
    const bool compact = selection && gathered;
    if (!detail::Dictionary(texts)) {
      if (compact) *gathered = true;
      return ValuesOfTexts(c.query, budget_, &resource_, value, texts, texts.offset_width, c.count, compact ? selection : std::nullopt);
    }
    const auto& dictionaries = output.early ? c.first_dicts : c.later_dicts;
    const auto* const dictionary = output.at < dictionaries.size() ? dictionaries[output.at].get() : nullptr;
    if (dictionary && *output.value < dictionary->values.size() && dictionary->Ascends()) {
      const auto& key = *value_keys_[static_cast<size_t>(&output - outputs_.data())];
      const auto rows = std::min(table_->rows, end_row_);
      if (const auto* results = dictionary->values[*output.value]->Get(c.query, budget_, value, of_null_[*output.value], *dictionary->entries, selection ? selection->size() : c.count,
                                                                      c.count, key.DictRowsOfBatch(c.current.batch),
                                                                      rows - std::min(rows, c.current.ordinal + c.row + c.count)))
        return ValuesOfRows(budget_, value, *results, texts, c.count);
    }
    if (compact) *gathered = true;
    return ValuesOfUsedEntries(c.query, budget_, &resource_, value, of_null_[*output.value], texts, c.count, selection, compact);
  }

  void Outputs(Context& c, std::optional<std::span<const uint32_t>> selection = {}) {
    if (ReadsLater() && c.later.empty()) Read(*later_columns_, c.current, c.later, c.later_dicts, true);
    c.output.clear();
    for (size_t i = 0; i < outputs_.size(); ++i) {
      const auto& output = outputs_[i];
      const Column col = output.value ? ValueOf(c, output, selection) : At(output.early ? c.first : c.later, output.at, c.row);
      if (output.is_length) {
        c.output.push_back(DecodeByteLengths(budget_, col, c.count));
      } else if (output.is_char_length) {
        const uint64_t dict_rows = char_len_keys_[i] ? char_len_keys_[i]->DictRowsOfBatch(c.current.batch) : 0;
        const auto& dicts = output.early ? c.first_dicts : c.later_dicts;
        const Dictionary* dict_meta = output.at < dicts.size() ? dicts[output.at].get() : nullptr;
        c.output.push_back(
            DecodeCharLengths(c.query, budget_, dict_meta, dict_rows, col, c.count, selection, selection.has_value()));
      } else if (output.decode_selected && detail::Dictionary(col)) {
        const auto* dict = detail::Dictionary(col);
        DictFilterHooks().decoded_texts.fetch_add(c.count, std::memory_order_relaxed);
        const StringColumnView view(col);
        c.output.push_back(MakeStrings(budget_, static_cast<size_t>(c.count), dict->offset_width,
                                       [&](size_t r) { return view.Get(r); }));
      } else {
        c.output.push_back(col);
      }
    }
  }

  const std::shared_ptr<const TableInMemory> table_;
  const Schema schema_;  // With the values of `entry_values_` behind the columns of the table.
  const std::vector<EntryValue> entry_values_;
  const SharedEntryResults::Bytes bytes_of_lists_ = std::make_shared<std::atomic<uint64_t>>(0);
  const std::shared_ptr<QueryBudget> budget_;
  BudgetResource resource_;
  const bool filtering_;
  const uint64_t end_row_;
  bool joins_;  // Whether the contexts copy small batches into larger ones.
  const uint32_t kept_tables_;     // See ScanProjection.
  const uint64_t made_row_bytes_;
  std::vector<size_t> wanted_filters_, wanted_outputs_, coded_text_, gathered_text_, coded_filters_, byte_lengths_, char_lengths_,
      validity_only_, validity_filters_;  // See ScanProjection.
  std::vector<std::shared_ptr<const BoundExpr>> predicates_;
  std::vector<EntryFilter> entry_filters_;
  bool errors_wait_ = false;
  bool has_decode_selected_ = false;
  bool has_decode_filter_ = false;
  size_t byte_length_cols_ = 0;
  std::vector<size_t> columns_;                                                       // All columns of the table that are read.
  std::mutex open_mutex_;
  std::exception_ptr open_error_;
  std::atomic<bool> ready_{false};
  std::shared_ptr<const ForeignBatches> batches_;
  std::vector<std::pair<size_t, std::unique_ptr<KeyColumn>>> keys_;
  std::optional<ColumnSet> first_columns_, later_columns_;  // Those that are read at once, and those that wait for a row to pass.
  std::vector<size_t> filters_;                             // Where they are among the first.
  std::vector<const KeyColumn*> filter_keys_;
  std::vector<bool> filter_decode_;
  std::vector<Output> outputs_;
  std::vector<const KeyColumn*> output_keys_;
  std::vector<const KeyColumn*> char_len_keys_;
  std::vector<const KeyColumn*> value_keys_;
  std::vector<Column> of_null_;  // The values of `entry_values_` for NULL.
  std::vector<Part> parts_;
  std::vector<size_t> claims_;  // The first part of each, and the end.
  std::atomic<size_t> next_{0};
  std::atomic<uint64_t> counted_{0};
  std::vector<std::unique_ptr<Context>> contexts_;
};

// Lists the texts that the consumer only hands on, and that this step does not read itself, in `gathered_text`.
void ProjectGatheredText(const BoundPlan& plan, ScanProjection& projection) {
  if (projection.gathers_text.empty() || plan.aggregate || !plan.order.empty() || plan.ExtendsRows() || plan.single_row ||
      plan.distinct != BoundPlan::Distinct::None) return;
  std::vector<bool> reads(projection.outputs.size()), gathers(projection.outputs.size());
  for (size_t out = 0; out < plan.values.size(); ++out) {
    const auto& value = *plan.values[out];
    if (projection.gathers_text[out] && value.op == Op::Column) gathers[value.column] = true;
    else VisitColumnRefs(value, [&](size_t slot) { reads[slot] = true; });
  }
  for (size_t slot = 0; slot < gathers.size(); ++slot)
    if (gathers[slot] && !reads[slot]) projection.gathered_text.push_back(projection.outputs[slot]);
}

class Plan final : public ScanPlan {
 public:
  explicit Plan(std::shared_ptr<const TableInMemory> table, std::span<const EntryValue> values = {})
      : table_(std::move(table)), schema_(table_->schema), entry_values_(values.begin(), values.end()) {
    for (const auto& value : entry_values_) schema_.fields.push_back({std::string("\0value", 6) + std::to_string(schema_.fields.size()), value.value->type, true, {}});
  }
  const Schema& schema() const override { return schema_; }
  std::shared_ptr<ScanPlan> WithEntryValues(std::span<const EntryValue> values) const override {
    return entry_values_.empty() ? std::make_shared<Plan>(table_, values) : nullptr;
  }
  std::span<const EntryValue> EntryValues() const override { return entry_values_; }
  const char* ProfileName() const override { return "ArrowScan"; }
  std::optional<uint64_t> EstimatedRows() const override { return table_->rows; }
  bool IsInMemory() const override { return true; }
  bool ComesAsNumbers(size_t column) const override {
    return IsValue(column) ? schema_.fields[column].type.has_byte_offsets() : column < table_->dictionary_columns.size() && table_->dictionary_columns[column] == 2;
  }
  bool HasFewEntries(size_t column) const override {
    try {
      const auto batches = table_->open(std::span(&column, 1));
      CheckBatches(*batches, table_->schema, std::span(&column, 1));
      const KeyColumn key(batches, table_->schema.fields[column], 0);
      uint64_t entries = 0;
      for (const auto& slot : key.slots) entries += slot.entries;
      return key.has_dicts && entries <= table_->rows / 4;
    } catch (const EngineError&) {
      return false;  // If it matters, the query fails when it runs.
    }
  }
  NoValues HasNoValues(size_t column) const override {
    if (IsValue(column)) return NoValues::Unknown;
    const auto batches = table_->open(std::span(&column, 1));
    CheckBatches(*batches, table_->schema, std::span(&column, 1));
    const auto only_nulls = [&](const auto& batch) {
      const auto& values = *batch.children[batches->places[0]];
      return values.null_count == values.length;  // PyArrow and Polars always count them.
    };
    return std::ranges::all_of(batches->arrays, only_nulls) ? NoValues::InRows : NoValues::Unknown;
  }
  void ProjectByteLengths(BoundPlan& plan, ScanProjection& projection) const override {
    detail::ProjectByteLengths(plan, projection, true, table_->dictionary_columns);
  }
  void ProjectCodedText(const BoundPlan& plan, ScanProjection& projection) const override {
    detail::ProjectCodedText(plan, projection, true);
    ProjectGatheredText(plan, projection);
    auto only_column = [&](const BoundExpr& expr) -> std::optional<size_t> {
      std::optional<size_t> only;
      bool one = true;
      VisitColumnRefs(expr, [&](size_t c) { one &= !only || *only == c; only = c; });
      if (!one || !only || *only >= projection.filters.size()) return {};
      if (!table_->schema.fields[projection.filters[*only]].type.has_byte_offsets()) return {};
      return only;
    };
    std::vector<bool> needs_text(projection.filters.size());
    std::vector<bool> takes_numbers(projection.filters.size());
    for (const auto& predicate : plan.predicates) {
      auto& slots = only_column(*predicate) || WorksOnDictionary(*predicate) ? takes_numbers : needs_text;
      VisitColumnRefs(*predicate, [&](size_t slot) { if (slot < slots.size()) slots[slot] = true; });
    }
    for (size_t slot = 0; slot < needs_text.size(); ++slot) {
      if (needs_text[slot] || !takes_numbers[slot]) continue;
      const auto column = projection.filters[slot];
      if (std::ranges::find(projection.coded_filters, column) == projection.coded_filters.end())
        projection.coded_filters.push_back(column);
    }
  }
  // As for a registered table: the rows are memory of the application.
  std::optional<uint64_t> LargestReadBytes(const ScanProjection&, uint64_t) const override { return 0; }
  std::optional<std::vector<PartOfPiece>> SomeRows(const std::vector<bool>& wanted, std::span<const uint64_t> begins, uint64_t rows) const override {
    std::vector<size_t> columns;
    for (size_t c = 0; c < wanted.size() && c < schema_.fields.size(); ++c)
      if (const auto source = IsValue(c) ? entry_values_[c - table_->schema.fields.size()].column : c;
          wanted[c] && std::ranges::find(columns, source) == columns.end()) columns.push_back(source);
    if (!table_->look) return {};
    try {
      const auto batches = table_->look(columns, begins, rows);
      if (!batches) return {};
      CheckBatches(*batches, table_->schema, columns);
      std::vector<size_t> places(columns.size());
      std::iota(places.begin(), places.end(), size_t{0});
      const Selected selected(*batches, places);
      const auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), UINT64_MAX);
      std::vector<PartOfPiece> out;
      // The last pieces can end with the table. If the batches have nothing but the pieces, one follows the other.
      const auto length = [&](size_t piece) { return std::min(rows, table_->rows - std::min(begins[piece], table_->rows)); };
      std::vector<uint64_t> places_of_pieces;
      uint64_t missing = 0;
      for (size_t piece = 0; piece < begins.size(); ++piece) {
        places_of_pieces.push_back(batches->pieces ? missing : begins[piece]);
        missing += length(piece);
      }
      FindPieces(batches->arrays.size(), places_of_pieces, length, [&](size_t i) { return static_cast<uint64_t>(batches->arrays[i].length); },
                 [&](size_t piece, size_t i, uint64_t row, uint64_t count) {
        // Texts of a dictionary are written out here. If they are long, that takes longer than a look is worth.
        const auto batch = ReadRows(batches, selected, i, row, count, std::max<uint64_t>(1 << 20, count * 4096));
        std::vector<Column> all(schema_.fields.size());
        for (size_t c = 0; c < columns.size(); ++c) all[columns[c]] = Columns(batch)[c];
        BudgetResource resource(budget);
        for (size_t v = 0; v < entry_values_.size(); ++v)
          if (const auto c = table_->schema.fields.size() + v; c < wanted.size() && wanted[c]) {
            const auto& texts = all[entry_values_[v].column];
            all[c] = ValuesOfTexts(nullptr, budget, &resource, entry_values_[v], texts, texts.offset_width, count, {});
          }
        out.push_back({piece, MakeUncheckedBatch(budget, schema_, count, all)});
        missing -= count;
      });
      if (missing) return {};  // It has fewer rows than it said.
      return out;
    } catch (const EngineError&) {
      return {};  // If it matters, the query fails when it runs.
    }
  }
  std::unique_ptr<ScanState> Open(std::shared_ptr<QueryBudget> budget, const ScanProjection& projection, size_t contexts,
                                  std::span<const ScanKeyFilter>) const override {
    return std::make_unique<State>(table_, schema_, entry_values_, std::move(budget), projection, contexts);
  }

 private:
  bool IsValue(size_t column) const { return column >= table_->schema.fields.size(); }
  const std::shared_ptr<const TableInMemory> table_;
  Schema schema_;  // With the values behind the columns of the table.
  const std::vector<EntryValue> entry_values_;
};
}  // namespace

DictFilterTestHooks& DictFilterHooks() {
  static DictFilterTestHooks hooks;
  return hooks;
}

Query ScanTable(const Session& session, std::shared_ptr<const TableInMemory> table) {
  return QueryAccess::Make(session, std::make_shared<Input>(std::make_shared<Plan>(std::move(table))));
}

std::shared_ptr<const RegisteredScan> CaptureRegisteredScan(std::shared_ptr<const ForeignBatches> batches, Schema schema) {
  if (!batches) throw EngineError(ErrorCode::Invalid, "missing Arrow batches");
  std::vector<size_t> all_cols(schema.fields.size());
  std::iota(all_cols.begin(), all_cols.end(), size_t{0});
  CheckBatches(*batches, schema, all_cols);
  const auto& c_schema = batches->schema.value;
  uint64_t total_rows = 0;
  for (const auto& array : batches->arrays) {
    if (array.null_count < -1 || array.null_count > array.length || array.n_buffers != 1 || !array.buffers ||
        array.offset < 0 || array.length < 0 || array.length > (INT64_MAX - 7) - array.offset)
      throw EngineError(ErrorCode::Invalid, "invalid or released Arrow array");
    if (array.dictionary) throw EngineError(ErrorCode::NotImplemented, "dictionary arrays are unsupported");
    if (array.null_count > 0 && !array.buffers[0])
      throw EngineError(ErrorCode::Invalid, "nulls require a validity buffer");
    if (array.buffers[0]) {
      const uint64_t uend = static_cast<uint64_t>(array.offset) + static_cast<uint64_t>(array.length);
      (void)CheckedSize(uend / 8 + (uend % 8 != 0));
      const auto* bits = static_cast<const uint8_t*>(array.buffers[0]);
      for (int64_t i = 0; i < array.length; ++i) {
        if (!bits::GetBit(bits, array.offset + i))
          throw EngineError(ErrorCode::NotImplemented, "null record-batch rows are unsupported");
      }
    }
    const auto len = static_cast<uint64_t>(array.length);
    if (len > UINT64_MAX - total_rows) throw EngineError(ErrorCode::Invalid, "Arrow table row count overflows");
    total_rows += len;
  }

  std::vector<size_t> plain_cols, dict_cols;
  for (size_t c = 0; c < schema.fields.size(); ++c) {
    if (HasTextEntries(*c_schema.children[batches->places[c]])) dict_cols.push_back(c);
    else plain_cols.push_back(c);
  }
  const Selected plain_sel(*batches, plain_cols);
  using Place = std::tuple<const void*, const void*, int64_t, int64_t>;
  struct CheckedDict {
    std::shared_ptr<const NestedColumns> entries;
    bool ascends = false;
  };
  std::vector<std::map<Place, CheckedDict>> checked_dicts(dict_cols.size());
  const std::shared_ptr<void> owner = std::const_pointer_cast<ForeignBatches>(batches);
  const auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), UINT64_MAX);

  for (size_t b = 0; b < batches->arrays.size(); ++b) {
    const auto& batch = batches->arrays[b];
    const auto rows = static_cast<uint64_t>(batch.length);
    if (!plain_cols.empty()) {
      if (!rows) {
        (void)ReadRows(batches, plain_sel, b, 0, 0);
      } else {
        for (uint64_t off = 0; off < rows; off += kPartRows) {
          const auto chunk = std::min<uint64_t>(kPartRows, rows - off);
          (void)ReadRows(batches, plain_sel, b, off, chunk);
        }
      }
    }
    for (size_t di = 0; di < dict_cols.size(); ++di) {
      const size_t c = dict_cols[di];
      const ArrowSchema& field_schema = *c_schema.children[batches->places[c]];
      const ArrowArray* col = batch.children[batches->places[c]];
      const ArrowArray* values = col ? col->dictionary : nullptr;
      if (!col || !values || values->length <= 0 || values->length > UINT32_MAX ||
          values->n_buffers != 3 || !values->buffers) {
        const Selected one(*batches, std::span(&c, 1));
        if (!rows) {
          (void)ReadRows(batches, one, b, 0, 0);
        } else {
          for (uint64_t off = 0; off < rows; off += kPartRows) {
            const auto chunk = std::min<uint64_t>(kPartRows, rows - off);
            (void)ReadRows(batches, one, b, off, chunk);
          }
        }
        continue;
      }
      const Place place{values->buffers[1], values->buffers[2], values->offset, values->length};
      auto [it, fresh] = checked_dicts[di].try_emplace(place);
      if (fresh) {
        it->second.entries = DescribeDictionary(*field_schema.dictionary, *values, schema.fields[c].type, {owner, budget, false});
        it->second.ascends = OffsetsAscend(*it->second.entries);
      }
      if (!rows) {
        const foreign::Source indices(&field_schema, col);
        (void)indices;
        continue;
      }
      for (uint64_t off = 0; off < rows; off += kPartRows) {
        const auto chunk = std::min<uint64_t>(kPartRows, rows - off);
        (void)ReadKey(field_schema, *col, schema.fields[c], batch.offset + static_cast<int64_t>(off),
                      static_cast<int64_t>(chunk), {owner, budget, false}, it->second.entries, it->second.ascends);
      }
    }
  }

  auto table = std::make_shared<TableInMemory>();
  table->schema = schema;
  table->rows = total_rows;
  table->validated = true;
  table->dictionary_columns.resize(schema.fields.size(), 0);
  for (size_t c = 0; c < schema.fields.size(); ++c) {
    const auto* child = batches->schema.value.children[batches->places[c]];
    if (child && child->dictionary) table->dictionary_columns[c] = HasTextEntries(*child) ? 2 : 1;
  }
  table->open = [batches = std::move(batches)](std::span<const size_t> columns) {
    auto view = std::make_shared<ForeignBatches>();
    // Install cleanup first so any subsequent copy/allocation failure never frees borrowed arrays.
    view->free = [owner = batches](ForeignBatches& v) mutable {
      v.schema.value.release = nullptr;
      v.arrays.clear();
      owner.reset();
    };
    view->schema.value = batches->schema.value;
    view->arrays = batches->arrays;
    view->places.reserve(columns.size());
    for (const auto col : columns) view->places.push_back(batches->places[col]);
    return std::shared_ptr<const ForeignBatches>(std::move(view));
  };
  table->look = [open = table->open](std::span<const size_t> columns, std::span<const uint64_t>, uint64_t) {
    return open(columns);
  };
  auto out = std::make_shared<RegisteredScan>();
  out->schema = std::move(schema);
  out->rows = total_rows;
  out->plan = std::make_shared<Plan>(std::move(table));
  return out;
}
}  // namespace quixote::detail::interop
