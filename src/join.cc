// SPDX-License-Identifier: MIT
#include "join.h"
#include "partitioned_keys.h"
#include "nested.h"
#include "nested_copy.h"
#include "pair_filter.h"
#include "build_range.h"
#include "first_touch.h"
#include "join_range.h"
#include "join_lookup.h"
#include "range_publisher.h"
#include "restored_order.h"
#include "runtime_filter.h"
#include "scan_predicate.h"
#include "shared_subplan.h"
#include "group_hash.h"
#include "growth_room.h"
#include "simd_filter.h"
#include "kernels_ext.h"
#include "spill.h"
#include "state_lock.h"
#include "string_ops_view.h"
#include "swiss_table.h"
#include "text_hash.h"
#include "utf8.h"
#include "vendor/arrow/bit_util.h"
#include <algorithm>
#include <array>
#include <atomic>
#include <bitset>
#include <cmath>
#include <cstring>
#include <deque>
#include <numeric>
#include <unordered_map>
#include <utility>

namespace quixote::detail {
KeyTrialLimits& KeyTrials() {
  static KeyTrialLimits limits;
  return limits;
}

namespace {
bool LeftOnly(JoinType type) {
  return type == JoinType::LeftSemi || type == JoinType::LeftAnti;
}
bool RightOnly(JoinType type) {
  return type == JoinType::RightSemi || type == JoinType::RightAnti;
}

bool KeepUnmatchedLeft(JoinType type) {
  return type == JoinType::Left || type == JoinType::Full;
}
bool KeepUnmatchedRight(JoinType type) {
  return type == JoinType::Right || type == JoinType::Full;
}
bool TrackMatchedLeft(const JoinPlan& plan) {
  return KeepUnmatchedLeft(plan.type) || LeftOnly(plan.type) || plan.one_partner;
}
bool TrackMatchedRight(JoinType type) {
  return KeepUnmatchedRight(type) || RightOnly(type);
}

[[noreturn]] void FailOnSecond(const OnePartner& one) { ThrowAt(one.place, ErrorCode::Invalid, one.message); }

// PMR-charged bitset for tracking matched build rows across concurrent probe contexts.
class MatchedBits {
 public:
  explicit MatchedBits(std::pmr::memory_resource* r) : words_(r) {}
  void Resize(size_t bits) {
    size_ = bits;
    words_.assign((bits + 63) / 64, 0);
  }
  void Clear() {
    size_ = 0;
    words_.clear();
    words_.shrink_to_fit();
  }
  size_t size() const noexcept { return size_; }
  bool empty() const noexcept { return size_ == 0; }
  bool Test(size_t i, std::memory_order order = std::memory_order_relaxed) const noexcept {
    const uint64_t word = std::atomic_ref<uint64_t>(words_[i / 64]).load(order);
    return (word & (uint64_t{1} << (i % 64))) != 0;
  }
  void Set(size_t i, std::memory_order order = std::memory_order_relaxed) noexcept {
    const uint64_t bit = uint64_t{1} << (i % 64);
    std::atomic_ref<uint64_t> word(words_[i / 64]);
    if (!(word.load(std::memory_order_relaxed) & bit)) word.fetch_or(bit, order);
  }
 private:
  size_t size_ = 0;
  mutable std::pmr::vector<uint64_t> words_;
};

// The most bytes NullColumn takes for one row of a long column.
uint64_t NullBytes(const Type& type) {
  if (type.has_byte_offsets() || type.has_list_offsets()) return 1 + type.offset_width();
  if (!type.is_nested()) return 1 + (ValueBitWidth(type) + 7) / 8;
  uint64_t width = 1;
  for (const auto& field : type.fields()) width += NullBytes(field.type);
  return width;
}

// The bytes of `count` rows in these columns.
uint64_t BatchBytes(const Batch& batch, std::span<const uint32_t> columns, uint64_t begin, uint64_t count) {
  uint64_t bytes = 0;
  for (auto c : columns) bytes += ColumnRangeBytes(batch.schema().fields[c].type, Columns(batch)[c], begin, count);
  return bytes;
}

// The rows of a text column with a dictionary, which they share with it.
Column GatherCodes(const std::shared_ptr<QueryBudget>& budget, const Column& col, std::span<const uint32_t> offsets, bool contiguous) {
  const auto n = offsets.size();
  const auto* codes = col.values.data() + col.offset * sizeof(uint32_t);
  auto values = MutableBuffer::Allocate(budget, CheckedSize(n, sizeof(uint32_t)));
  if (contiguous && n) {
    std::memcpy(values.data(), codes + offsets.front() * sizeof(uint32_t), n * sizeof(uint32_t));
  } else {
    for (size_t i = 0; i < n; ++i) std::memcpy(values.data() + i * sizeof(uint32_t), codes + offsets[i] * sizeof(uint32_t), sizeof(uint32_t));
  }
  Buffer validity;
  if (col.validity.size()) {
    const auto* valid = reinterpret_cast<const uint8_t*>(col.validity.data());
    auto bitmap = MutableBuffer::Allocate(budget, (n + 7) / 8);
    for (size_t begin = 0; begin < n; begin += 64) {
      const size_t len = std::min<size_t>(64, n - begin);
      uint64_t word = 0;
      for (size_t i = 0; i < len; ++i) word |= uint64_t{bits::GetBit(valid, col.offset + offsets[begin + i])} << i;
      std::memcpy(bitmap.data() + begin / 8, &word, (len + 7) / 8);
    }
    validity = std::move(bitmap).Freeze();
  }
  Column result(std::move(values).Freeze(), std::move(validity));
  result.children = col.children;
  return result;
}

// The bytes of these columns in the largest of `count` rows.
uint64_t MaxRowBytes(const Batch& batch, std::span<const uint32_t> columns, uint64_t begin, uint64_t count) {
  uint64_t width = 0;
  for (auto c : columns) {
    const auto& type = batch.schema().fields[c].type;
    const auto& col = Columns(batch)[c];
    uint64_t largest = 0;
    if (type.has_byte_offsets()) {
      if (Dictionary(col)) {
        const StringColumnView view(col);
        constexpr uint64_t kSample = 64;
        const uint64_t samples = std::min(count, kSample);
        for (uint64_t i = 0; i < samples; ++i) {
          const uint64_t row = count <= kSample ? begin + i : begin + (i * count) / kSample;
          if (const auto s = view.Get(row)) largest = std::max<uint64_t>(largest, s->size());
        }
        largest += 1 + type.offset_width();
      } else {
        // Other threads of the join can wait for this loop, so it makes no calls.
        auto longest = [&, first = col.offset + begin]<class Offset>() {
          const auto* offsets = col.offsets.data();
          Offset most = 0;
          for (uint64_t i = first; i < first + count; ++i)
            most = std::max<Offset>(most, LoadOffset<Offset>(offsets, i + 1) - LoadOffset<Offset>(offsets, i));
          return static_cast<uint64_t>(most);
        };
        largest = col.offset_width == 8 ? longest.template operator()<int64_t>() : longest.template operator()<int32_t>();
        largest += 1 + col.offset_width;
      }
    } else {
      for (uint64_t i = begin; i < begin + count; ++i) largest = std::max(largest, ColumnRangeBytes(type, col, i, 1));
    }
    width += largest;
  }
  return width;
}

// The largest count up to `most` for which `size(count)` is at most `bytes`, or 0.
template <class Size>
uint64_t LongestFit(uint64_t most, uint64_t bytes, Size&& size) {
  if (size(most) <= bytes) return most;
  uint64_t fits = 0, exceeds = most;
  while (exceeds - fits > 1) {
    const auto count = fits + (exceeds - fits) / 2;
    (size(count) <= bytes ? fits : exceeds) = count;
  }
  return fits;
}

std::size_t KeyIndex(const Schema& schema, const std::string& name) {
  auto field = std::ranges::find(schema.fields, name, &Field::name);
  if (field == schema.fields.end()) ThrowUnknown("unknown join key: ", schema.fields, name);
  return field - schema.fields.begin();
}

// A lookup covers one SwissTable minibatch. Duplicate expansion can span
// arbitrarily many invocations without increasing the per-context workspace.
constexpr uint32_t kLookup = 1024;
constexpr uint32_t kPairs = 4096;
constexpr uint64_t kRangePairs = 1 << 20;
// The same if such a join tests runs of rows, and the pairs that one step of it tests. A run also takes time to begin.
constexpr uint32_t kRunRows = 1 << 14;
constexpr uint32_t kStepPairs = 1 << 16;
constexpr uint32_t kVisits = 256;  // The probe rows of one step whose tests ExpandRange counts.
constexpr size_t kPrefetchRows = 1u << 20;
constexpr uint32_t missing = UINT32_MAX;
template <class F>
void VisitPayloadWidth(size_t width, F visit) {
  switch (width) {
    case 0: visit.template operator()<0>(); break;
    case 1: visit.template operator()<1>(); break;
    case 2: visit.template operator()<2>(); break;
    case 4: visit.template operator()<4>(); break;
    case 8: visit.template operator()<8>(); break;
    case 16: visit.template operator()<16>(); break;
    default: throw EngineError(ErrorCode::Internal, "unsupported join payload width");
  }
}
bool Valid(const Column& col, uint32_t row) {
  return !col.validity.size() || bits::GetBit(
      reinterpret_cast<const uint8_t*>(col.validity.data()), col.offset + row);
}

template<class T> T Read(const Column& col, uint32_t row) {
  T result;
  std::memcpy(&result, col.values.data() + (col.offset + row) * sizeof(T), sizeof(T));
  return result;
}
Int128 KeyValue(const Type& type, const Column& col, uint32_t row) {
  switch (type.id()) {
    case TypeId::Boolean: return bits::GetBit(
        reinterpret_cast<const uint8_t*>(col.values.data()), col.offset + row);
    case TypeId::kLargeBinary:
    case TypeId::kLargeUtf8:
    case TypeId::Binary:
    case TypeId::Utf8: break;  // Compared directly in the retained batch.
    case TypeId::Float32: return FloatKey(Read<float>(col, row));
    case TypeId::Float64: return FloatKey(Read<double>(col, row));
    case TypeId::Int8: return Read<int8_t>(col, row);
    case TypeId::Int16: return Read<int16_t>(col, row);
    case TypeId::UInt8: return Read<uint8_t>(col, row);
    case TypeId::UInt16: return Read<uint16_t>(col, row);
    case TypeId::UInt32: return Read<uint32_t>(col, row);
    case TypeId::UInt64: return Read<uint64_t>(col, row);
    case TypeId::Int32:
    case TypeId::kTime32:
    case TypeId::Date32: return Read<int32_t>(col, row);
    case TypeId::kDate64:
    case TypeId::Timestamp:
    case TypeId::kTime64:
    case TypeId::kDuration:
    case TypeId::Int64: return Read<int64_t>(col, row);
    case TypeId::Decimal128:
      if (col.value_width == 4) return Read<int32_t>(col, row);
      if (col.value_width == 8) return Read<int64_t>(col, row);
      return Read<Int128>(col, row);
  }
  throw EngineError(ErrorCode::Type, "unsupported join key type");
}
uint64_t Mix(uint64_t word) {
  word ^= word >> 30;
  word *= UINT64_C(0xbf58476d1ce4e5b9);
  word ^= word >> 27;
  word *= UINT64_C(0x94d049bb133111eb);
  return word ^ (word >> 31);
}

uint64_t MixKey(uint64_t hash, uint64_t value) {
  return Mix(hash + UINT64_C(0x9e3779b97f4a7c15) + value);
}

// Not inline, so that plain texts pay no more than the test for it.
[[gnu::noinline]] std::string_view TextOfEntry(const Column& col, uint64_t row) { return *StringColumnView(col).Get(row); }
// The text of a key that is not null. On the left side it can come as the number of a dictionary entry.
inline std::string_view KeyText(const Column& col, uint64_t row) {
  if (col.children) [[unlikely]] return TextOfEntry(col, row);
  const auto at = col.offset + row, start = static_cast<uint64_t>(StringOffset(col, at));
  return {reinterpret_cast<const char*>(col.values.data()) + start,
          static_cast<size_t>(static_cast<uint64_t>(StringOffset(col, at + 1)) - start)};
}

// `key(k)` is the column of the key k, and `type(k)` its type.
template <class Key, class KeyType>
uint64_t HashJoinKeys(size_t keys, uint32_t row, uint8_t& valid, Key key, KeyType type) {
  uint64_t hash = 0;
  valid = true;
  for (size_t k = 0; k < keys; ++k) {
    const Column& col = key(k);
    if (!Valid(col, row)) { valid = false; break; }
    const Type& t = type(k);
    const UInt128 value = t.has_byte_offsets()
        ? HashText(KeyText(col, row))
        : static_cast<UInt128>(KeyValue(t, col, row));
    hash = MixKey(hash, static_cast<uint64_t>(value));
    if (t.id() == TypeId::Decimal128)
      hash = Mix(hash + static_cast<uint64_t>(value >> 64));
  }
  return hash;
}
uint64_t JoinHash(std::span<const Column> columns, const Schema& schema,
                  const std::vector<size_t>& keys, uint32_t row, uint8_t& valid) {
  return HashJoinKeys(keys.size(), row, valid, [&](size_t k) -> const Column& { return columns[keys[k]]; },
                      [&](size_t k) -> const Type& { return schema.fields[keys[k]].type; });
}

struct IntegerLanes {
  std::array<int64_t, kLookup> first, second, words;
  std::array<uint32_t, kLookup> result;
  std::array<uint16_t, kLookup> selection;
};

class BuildStore;
// Wait-free cooperative block cache mapping dictionary entry codes -> build match/head.
// Activates lazily once enough probe rows arrive, probes each 4,096-entry block sequentially
// across workers with no waiting, and serves plain array/bitset reads once ready.
class DictProbeCache {
 public:
  enum State : uint8_t { kIdle, kBuilding, kReady, kDisabled };
  static constexpr uint32_t kBlockSize = 4096;  // Multiple of 64 for lock-free bitset words.
  static constexpr uint64_t kMaxCacheBytes = uint64_t{64} << 20;

  DictProbeCache(BudgetResource* resource, BudgetState* budget_state,
                 std::atomic<uint64_t>* cache_bytes, std::atomic<bool>* caches_disabled,
                 std::weak_ptr<const NestedColumns> owner, uint64_t entries, bool keys_only)
      : resource_(resource), budget_state_(budget_state), cache_bytes_(cache_bytes),
        caches_disabled_(caches_disabled), owner_(std::move(owner)), entries_(entries),
        keys_only_(keys_only),
        use_bits_(keys_only || entries >= 65536),
        num_blocks_(static_cast<size_t>((entries + kBlockSize - 1) / kBlockSize)),
        bit_words_(use_bits_ ? static_cast<size_t>((entries + 63) / 64) : 0),
        threshold_(std::max<uint64_t>(2048, entries < 16384 ? 2 * entries : entries)) {
    if (!entries_ ||
        (!keys_only_ && entries_ > kMaxCacheBytes / sizeof(uint32_t)) ||
        (use_bits_ && bit_words_ > kMaxCacheBytes / sizeof(uint64_t)))
      state_.store(kDisabled, std::memory_order_relaxed);
  }
  ~DictProbeCache() {
    if (heads_) resource_->deallocate(heads_, static_cast<size_t>(entries_) * sizeof(uint32_t), alignof(uint32_t));
    if (bits_) resource_->deallocate(bits_, bit_words_ * sizeof(uint64_t), alignof(uint64_t));
    if (charged_bytes_) {
      cache_bytes_->fetch_sub(charged_bytes_, std::memory_order_relaxed);
      if (caches_disabled_->load(std::memory_order_acquire))
        PartLimits().dict_caches_dropped.fetch_add(1, std::memory_order_relaxed);
    }
  }
  DictProbeCache(const DictProbeCache&) = delete;
  DictProbeCache& operator=(const DictProbeCache&) = delete;

  bool Expired() const noexcept { return owner_.expired(); }
  State state() const noexcept { return state_.load(std::memory_order_acquire); }
  bool keys_only() const noexcept { return keys_only_; }
  uint64_t entries() const noexcept { return entries_; }
  const uint32_t* heads() const noexcept { return heads_; }
  const uint64_t* bits() const noexcept { return bits_; }
  uint32_t* mutable_heads() noexcept { return heads_; }
  uint64_t* mutable_bits() noexcept { return bits_; }

  // Advances state from kIdle -> kBuilding once enough probe rows have arrived.
  State NoteRows(uint32_t count, const NestedColumns& dict) noexcept {
    const auto s = state_.load(std::memory_order_acquire);
    if (s != kIdle) return s;
    const uint64_t seen_before = probed_rows_.fetch_add(count, std::memory_order_relaxed);
    if (seen_before < threshold_) return kIdle;
    std::lock_guard lock(init_mu_);
    const auto cur = state_.load(std::memory_order_relaxed);
    if (cur != kIdle) return cur;
    if (caches_disabled_->load(std::memory_order_acquire)) {
      state_.store(kDisabled, std::memory_order_release);
      return kDisabled;
    }
    auto* id = dict.dictionary_identity.get();
    if (!id) {
      state_.store(kDisabled, std::memory_order_release);
      return kDisabled;
    }
    if (!EntriesAreValid(dict)) {
      state_.store(kDisabled, std::memory_order_release);
      return kDisabled;
    }
    const uint64_t bits_bytes = use_bits_ ? bit_words_ * sizeof(uint64_t) : 0;
    const uint64_t heads_bytes = !keys_only_ ? static_cast<uint64_t>(entries_) * sizeof(uint32_t) : 0;
    const uint64_t needed = bits_bytes + heads_bytes;
    if (needed > kMaxCacheBytes) {
      state_.store(kDisabled, std::memory_order_release);
      return kDisabled;
    }
    // Keep all live caches within a sixteenth of free memory so later stages are not starved.
    if (budget_state_) {
      const uint64_t free = std::min(budget_state_->Room(), budget_state_->Available());
      const uint64_t total_free = free + cache_bytes_->load(std::memory_order_relaxed);
      const uint64_t cap = std::min(kMaxCacheBytes, total_free / 16);
      uint64_t used = cache_bytes_->load(std::memory_order_relaxed);
      while (true) {
        if (needed > cap || used > cap - needed) {
          state_.store(kDisabled, std::memory_order_release);
          return kDisabled;
        }
        if (cache_bytes_->compare_exchange_weak(used, used + needed, std::memory_order_relaxed)) break;
      }
    } else {
      cache_bytes_->fetch_add(needed, std::memory_order_relaxed);
    }
    if (use_bits_) {
      bits_ = static_cast<uint64_t*>(resource_->TryAllocate(static_cast<size_t>(bits_bytes), alignof(uint64_t)));
      if (!bits_) {
        cache_bytes_->fetch_sub(needed, std::memory_order_relaxed);
        state_.store(kDisabled, std::memory_order_release);
        return kDisabled;
      }
    }
    if (!keys_only_) {
      heads_ = static_cast<uint32_t*>(resource_->TryAllocate(static_cast<size_t>(heads_bytes), alignof(uint32_t)));
      if (!heads_) {
        if (bits_) {
          resource_->deallocate(bits_, static_cast<size_t>(bits_bytes), alignof(uint64_t));
          bits_ = nullptr;
        }
        cache_bytes_->fetch_sub(needed, std::memory_order_relaxed);
        state_.store(kDisabled, std::memory_order_release);
        return kDisabled;
      }
    }
    charged_bytes_ = needed;
    if (caches_disabled_->load(std::memory_order_acquire)) {
      if (heads_) {
        resource_->deallocate(heads_, static_cast<size_t>(heads_bytes), alignof(uint32_t));
        heads_ = nullptr;
      }
      if (bits_) {
        resource_->deallocate(bits_, static_cast<size_t>(bits_bytes), alignof(uint64_t));
        bits_ = nullptr;
      }
      cache_bytes_->fetch_sub(std::exchange(charged_bytes_, 0), std::memory_order_relaxed);
      state_.store(kDisabled, std::memory_order_release);
      return kDisabled;
    }
    state_.store(kBuilding, std::memory_order_release);
    PartLimits().dict_caches_allocated.fetch_add(1, std::memory_order_relaxed);
    return kBuilding;
  }

  size_t ClaimBlock() noexcept { return next_block_.fetch_add(1, std::memory_order_relaxed); }
  size_t num_blocks() const noexcept { return num_blocks_; }
  void FinishBlock() noexcept {
    if (done_blocks_.fetch_add(1, std::memory_order_acq_rel) + 1 == num_blocks_)
      state_.store(kReady, std::memory_order_release);
  }

 private:
  BudgetResource* resource_;
  BudgetState* budget_state_;
  std::atomic<uint64_t>* cache_bytes_;
  std::atomic<bool>* caches_disabled_;
  std::weak_ptr<const NestedColumns> owner_;
  uint64_t entries_;
  bool keys_only_;
  bool use_bits_;
  size_t num_blocks_;
  size_t bit_words_;
  uint64_t threshold_;
  uint64_t charged_bytes_ = 0;
  std::mutex init_mu_;
  std::atomic<uint64_t> probed_rows_{0};
  std::atomic<size_t> next_block_{0};
  std::atomic<size_t> done_blocks_{0};
  std::atomic<State> state_{kIdle};
  uint32_t* heads_ = nullptr;
  uint64_t* bits_ = nullptr;
};

struct Lookup {
  static constexpr size_t kStack = 64 * 1024;
  explicit Lookup(std::pmr::memory_resource* r) : workspace(r, kStack) {}
  swiss_util::TempVectorStack workspace;
  std::array<uint32_t, kLookup> hashes, groups;
  std::array<uint8_t, kLookup> slots, valid;
  std::array<uint8_t, kLookup / 8> matches;
  std::array<uint16_t, kLookup> absent;
  const BuildStore* last_store = nullptr;
  uint64_t last_dict_id = 0;
  uint32_t last_dict_seen = 0;
  bool last_dict_looked_up = false;
  std::weak_ptr<DictProbeCache> last_cache;
  std::array<uint64_t, kLookup / 64> partners;  // a bit for each row that has one

  // Sets `partners` from `groups`.
  void SetPartners(uint32_t count) {
    const RangeColumn none{reinterpret_cast<const std::byte*>(groups.data()), nullptr, 0, 4, -1, -1};  // `missing`
    for (uint32_t i = 0; i < count; i += 64) {
      const auto n = std::min(64u, count - i);
      partners[i / 64] = ~RangeMask(none, i, n) & ~uint64_t{0} >> (64 - n);
    }
  }
  // The first of the rows from `lane` to `end` that has a partner, or `end`.
  uint32_t NextPartner(uint32_t lane, uint32_t end) const {
    if (lane >= end) return end;
    auto i = lane / 64;
    auto word = partners[i] & ~uint64_t{0} << (lane % 64);
    while (!word) {
      if (++i * 64 >= end) return end;
      word = partners[i];
    }
    return i * 64 + static_cast<uint32_t>(std::countr_zero(word));
  }
};

struct Row { uint32_t batch, offset; };

// Most runs of 64 build rows belong to one batch. Keep its location once.
// For a run crossing a boundary, consult the ordered batch starts.
class BuildRows {
 public:
  explicit BuildRows(std::pmr::memory_resource* r) : starts_(r), pages_(r) {}

  void Append(uint32_t count) {
    const auto batch = static_cast<uint32_t>(starts_.size());
    starts_.push_back(size_);
    if (size_ % kPage) pages_.back().offset = missing;
    const auto end = size_ + count;
    for (uint64_t start = pages_.size() * uint64_t{kPage}; start < end; start += kPage)
      pages_.push_back({batch, static_cast<uint32_t>(start - size_)});
    size_ = end;
  }

  Row operator[](uint32_t id) const {
    const auto page = pages_[id / kPage];
    if (page.offset != missing) return {page.batch, page.offset + id % kPage};
    auto batch = page.batch;
    if (id >= starts_[batch + 1]) {
      ++batch;
      if (batch + 1 < starts_.size() && id >= starts_[batch + 1]) {
        const auto end = starts_.begin() + std::min(starts_.size(), size_t(page.batch) + kPage);
        batch = static_cast<uint32_t>(std::upper_bound(starts_.begin() + batch + 1, end, id) -
                                      starts_.begin() - 1);
      }
    }
    return {batch, id - starts_[batch]};
  }

  uint32_t size() const { return size_; }
  size_t batches() const { return starts_.size(); }
  uint32_t start(uint32_t batch) const { return starts_[batch]; }
  uint32_t count(size_t batch) const { return (batch + 1 < starts_.size() ? starts_[batch + 1] : size_) - starts_[batch]; }

 private:
  static constexpr uint32_t kPage = 64;
  uint32_t size_ = 0;
  std::pmr::vector<uint32_t> starts_;
  std::pmr::vector<Row> pages_;
};
struct Pair { uint32_t left, right; };

// Each partition owns its SwissTable and the duplicate links for keys in its
// closed range. All partitions visit staged build rows in input order.
struct KeyRange {
  int64_t low = INT64_MAX, high = INT64_MIN;
  void Include(int64_t value) { low = std::min(low, value); high = std::max(high, value); }
};

// Whether 64 bits hold each value of the type, so that two keys are equal if these are. Both sides of a join have the same
// type. A UBIGINT from 2^63 on is a negative number then, on both sides.
bool IntegerKey(const Type& type) {
  return KeyLanes::Of(type) || type == Type::UInt64 || (type.id() == TypeId::Decimal128 && type.precision() <= 18);
}

// The bytes of each key, 4 or 8, if the column has them as signed numbers of that size. Otherwise zero.
unsigned SignedLanes(const Column& col, const Type& type) {
  if (type.id() == TypeId::Decimal128) return col.value_width;
  if (type == Type::UInt64) return 8;
  const auto lanes = *KeyLanes::Of(type);
  return lanes.has_sign && lanes.width >= 4 ? lanes.width : 0;
}

void LoadKey(const Column& col, const Type& type, uint32_t start, uint32_t n, int64_t* dest) {
  const auto load = [&]<class T>(T, size_t stride) {
    const auto* values = col.values.data() + (col.offset + start) * stride;
    for (uint32_t i = 0; i < n; ++i) dest[i] = swiss_util::SafeLoadAs<T>(values + i * stride);
  };
  switch (SignedLanes(col, type)) {
    case 8: std::memcpy(dest, col.values.data() + (col.offset + start) * 8, n * 8); return;
    case 4: return load(int32_t{}, 4);
    default: break;
  }
  if (type.id() == TypeId::Decimal128) {
    // The lower half is the whole number, unless one from Arrow has more digits than its type. What is below a NULL does not count.
    const auto* values = col.values.data() + (col.offset + start) * sizeof(Int128);
    int64_t beyond = 0;
    for (uint32_t i = 0; i < n; ++i) {
      dest[i] = swiss_util::SafeLoadAs<int64_t>(values + i * sizeof(Int128));
      beyond |= swiss_util::SafeLoadAs<int64_t>(values + i * sizeof(Int128) + sizeof(int64_t)) ^ (dest[i] >> 63);
    }
    if (beyond) [[unlikely]]
      for (uint32_t i = 0; i < n; ++i)
        if (Valid(col, start + i)) Lane64(swiss_util::SafeLoadAs<Int128>(values + i * sizeof(Int128)), type);
    return;
  }
  const auto lanes = *KeyLanes::Of(type);
  if (lanes.width == 4) return load(uint32_t{}, 4);
  if (lanes.width == 2) return lanes.has_sign ? load(int16_t{}, 2) : load(uint16_t{}, 2);
  return lanes.has_sign ? load(int8_t{}, 1) : load(uint8_t{}, 1);
}

// Validate the interior as well as the endpoints. The immutable batch can
// be checked by its caller while another context appends the next batch.
bool ConsecutiveKeys(const Batch& batch, size_t key, int64_t low, QueryState& query) {
  const auto type = batch.schema().fields[key].type;
  std::array<int64_t, kLookup> keys;
  for (uint32_t start = 0; start < batch.num_rows();) {
    if (query.IsTerminal()) return false;
    const auto n = static_cast<uint32_t>(std::min<uint64_t>(kLookup, batch.num_rows() - start));
    LoadKey(Columns(batch)[key], type, start, n, keys.data());
    for (uint32_t i = 0; i < n; ++i)
      if (uint64_t(keys[i]) - uint64_t(low) != start + i) return false;
    start += n;
  }
  return true;
}

// How many rows an input has before any filter, or zero.
uint64_t KnownRows(const Input& input) {
  if (input.table) return input.table->num_rows();
  return (input.scan ? input.scan->EstimatedRows() : input.estimated_rows).value_or(0);
}

// What the tables of an index may take for more free places than they need. Then the many rows without a partner find out sooner. Nothing if
// `probe_rows`, zero if nobody knows, are less than twice as many as the keys: to fill a larger table would take longer than it saves. The
// join has not announced this, so what others will need is not free.
uint64_t RoomForTables(BudgetState& state, uint64_t probe_rows, uint64_t keys) {
  if (probe_rows && probe_rows / 2 < keys) return 0;
  const auto free = std::min(state.Room(), state.Available());
  return (free - std::min<uint64_t>(free, state.will_need.load(std::memory_order_relaxed))) / 16;
}

class IntegerIndex {
  struct Chunk { uint32_t start, count; KeyRange range; };
  struct ExtractTask {
    size_t batch_begin = 0, batch_end = 0, chunk_begin = 0;
    uint32_t row_begin = 0, row_end = 0;
    KeyRange range, second_range;
    bool ordered = true, consecutive = true, has_duplicates = false;
    bool short_runs = true, has_dup_pair = false;
    size_t head_run = 0, tail_run = 0;
  };
  struct PairedRange {
    size_t idx_begin = 0, idx_end = 0, slot_begin = 0;
  };
  struct Partition {
    Partition(std::pmr::memory_resource* r, KeyRange range)
        : range(range), table(r), chains(r) {}
    KeyRange range;
    SwissTable table;
    std::pmr::vector<Chain> chains;
    bool has_duplicates = false;
  };
  struct Keys {
    const IntegerIndex& index;
    const Partition& part;
    const int64_t* first;
    const int64_t* second;
    const uint16_t* lanes;
    uint32_t build_start = 0;
    std::pmr::vector<Chain>* new_groups = nullptr;
  };
 public:
  IntegerIndex(const JoinPlan& plan, std::pmr::memory_resource* r)
      : membership_(LeftOnly(plan.type) && !plan.filter), first_(r), second_(r),
        payload_(r), chunks_(r), extract_tasks_(r), paired_ranges_(r), parts_(r), slots_(r) {
    const auto& schema = plan.right.plan->schema;
    enabled = !plan.right_keys.empty() && plan.right_keys.size() <= 2 &&
        std::ranges::all_of(plan.right_keys, [&](auto k) { return IntegerKey(schema.fields[k].type); });
    paired_ = plan.right_keys.size() == 2;
  }

  std::span<const int64_t> Values(size_t key) const { return key == 0 ? first_ : second_; }
  KeyRange range() const { return range_; }
  bool has_second_range() const { return has_second_range_; }
  KeyRange second_range() const { return second_range_; }
  // Staging has reached EOF. Verify the complete sequence before dropping
  // the key copy: a duplicate or gap in the last batch still needs an index.
  bool UseStagedSequence(const std::pmr::deque<Batch>& batches, size_t key, size_t rows,
                         QueryState& query) {
    if (membership_ || paired_ || !rows) return false;
    const auto type = batches.front().schema().fields[key].type;
    const auto low = static_cast<int64_t>(KeyValue(type, Columns(batches.front())[key], 0));
    const auto high = Int128(low) + rows - 1;
    if (high > INT64_MAX || KeyValue(type, Columns(batches.back())[key],
                                    batches.back().num_rows() - 1) != high) return false;
    uint64_t position = 0;
    for (const auto& batch : batches) {
      if (!ConsecutiveKeys(batch, key, static_cast<int64_t>(Int128(low) + position), query)) return false;
      position += batch.num_rows();
    }
    SetSequence({low, static_cast<int64_t>(high)});
    return true;
  }
  void SetSequence(KeyRange range) { range_ = range; consecutive_ = true; }
  size_t KeyCount() const {
    return consecutive_ ? uint64_t(range_.high) - uint64_t(range_.low) + 1 : first_.size();
  }
  void ReserveKeys(size_t rows) {
    first_.reserve(rows);
    if (paired_) second_.reserve(rows);
  }
  bool FullRange() const {
    if (!enabled || paired_) return false;
    if (consecutive_) return true;
    if (first_.empty()) return false;
    if (ordered_) return false;  // Selected only for sparse ranges.
    if (!slots_.empty()) return populated_.load(std::memory_order_relaxed) == slots_.size();
    uint64_t distinct = 0;
    for (const auto& part : parts_) distinct += part.table.num_inserted();
    return distinct - 1 == uint64_t(range_.high) - uint64_t(range_.low);
  }
  // This is a cost estimate only. The join still checks every probe key.
  bool SampleMatches(const ScanPlan& scan, size_t column, Lookup& s) const {
    if (!enabled || paired_ || first_.empty()) return false;
    std::array<int64_t, 32> sample;
    const auto count = scan.SampleKeyBounds(column, sample);
    if (!count) return false;
    if (ordered_)
      return std::ranges::all_of(std::span(sample).first(count),
          [&](int64_t value) { return std::ranges::binary_search(first_, value); });
    if (!slots_.empty()) {
      std::array<uint32_t, 32> found;
      LookupJoinSlots(slots_, range_.low, std::span(sample).first(count), found.data());
      return std::ranges::find(std::span(found).first(count), missing) == std::span(found).first(count).end();
    }
    swiss_util::TempVectorHolder<IntegerLanes> storage(&s.workspace, 1);
    auto& lanes = *storage.mutable_data();
    size_t hits = 0;
    for (const auto& part : parts_) {
      const auto n = Select(sample.data(), count, part.range, lanes.selection.data());
      if (!n) continue;
      Keys keys{*this, part, sample.data(), nullptr, lanes.selection.data()};
      Find(keys, n, lanes, s);
      for (uint32_t i = 0; i < n; ++i)
        if (!swiss_util::GetBit(s.matches.data(), i)) return false;
      hits += n;
    }
    return hits == count;
  }
  bool enabled;
  bool membership() const { return membership_; }
  bool needs_partition_links() const { return !membership_ && slots_.empty(); }
  bool AdjacentDuplicates() const { return ordered_ && payload_.empty(); }
  uint32_t OrderedNext(uint32_t row) const {
    return row + 1 < first_.size() && first_[row] == first_[row + 1] ? row + 1 : missing;
  }
  bool ordered() const { return ordered_; }

  // Once filters have consumed the staged keys, a direct lookup only needs
  // its slots (or sequence bounds). Paired slots still compare the second key.
  void FinishBuild(RawArray<uint32_t>& next) {
    std::pmr::vector<Chunk>(first_.resource()).swap(chunks_);
    if (!consecutive_ && slots_.empty()) {
      if (!next.empty()) {
        const bool no_dups = ordered_ ? !ordered_duplicates_.load(std::memory_order_relaxed)
                                      : (!parts_.empty() &&
                                         std::ranges::none_of(parts_, [](const Partition& p) { return p.has_duplicates; }));
        if (no_dups) next.Release();
      }
      return;
    }
    if (!paired_) {
      // Partition writers reserve links before they know about duplicates.
      if (slots_need_next_ && populated_.load(std::memory_order_relaxed) == first_.size())
        next.Release();
      if (!consecutive_) std::pmr::vector<uint32_t>(first_.resource()).swap(payload_);
    }
    first_.Release();
  }

  void Append(const Batch& batch, const std::vector<std::size_t>& keys, uint32_t base,
              Lookup& s, QueryState& query) {
    if (consecutive_) return;
    swiss_util::TempVectorHolder<IntegerLanes> storage(&s.workspace, 1);
    auto& lanes = *storage.mutable_data();
    if (batch.num_rows() > missing - first_.size())
      throw EngineError(ErrorCode::ResourceLimit, "right join input has too many keys");
    // Without null keys the position in the staged arrays is the build row.
    // Decode directly into those arrays and omit the identity row map.
    const auto begin = first_.size();
    if (payload_.empty() && (membership_ || base == begin) &&
        std::ranges::none_of(keys, [&](auto k) { return Columns(batch)[k].validity.size(); })) {
      const auto size = begin + batch.num_rows();
      first_.resize(size);
      if (paired_) second_.resize(size);
      for (uint32_t start = 0; start < batch.num_rows();) {
        if (query.IsTerminal()) return;
        const auto n = static_cast<uint32_t>(std::min<uint64_t>(kLookup, batch.num_rows() - start));
        for (size_t k = 0; k < keys.size(); ++k) {
          auto& dest = k ? second_ : first_;
          LoadKey(Columns(batch)[keys[k]], batch.schema().fields[keys[k]].type, start, n,
                  dest.data() + begin + start);
        }
        Chunk chunk{static_cast<uint32_t>(begin + start), n, {}};
        for (auto key : std::span(first_).subspan(chunk.start, n)) chunk.range.Include(key);
        range_.Include(chunk.range.low);
        range_.Include(chunk.range.high);
        chunks_.push_back(chunk);
        start += n;
      }
      return;
    }
    if (!membership_ && payload_.empty()) {
      payload_.resize(begin);
      std::iota(payload_.begin(), payload_.end(), 0u);
    }
    for (uint64_t start = 0; start < batch.num_rows(); start += kLookup) {
      if (query.IsTerminal()) return;
      const auto n = static_cast<uint32_t>(std::min<uint64_t>(kLookup, batch.num_rows() - start));
      Load(batch, keys, start, n, lanes, s);
      Chunk chunk{static_cast<uint32_t>(first_.size()), 0, {}};
      for (uint32_t i = 0; i < n; ++i) {
        if (!s.valid[i]) continue;
        first_.push_back(lanes.first[i]);
        if (paired_) second_.push_back(lanes.second[i]);
        if (!membership_) payload_.push_back(base + start + i);
        chunk.range.Include(lanes.first[i]);
        ++chunk.count;
      }
      if (!chunk.count) continue;
      range_.Include(chunk.range.low);
      range_.Include(chunk.range.high);
      chunks_.push_back(chunk);
    }
  }

  size_t PrepareExtract(const std::pmr::vector<Batch>& batches, const std::vector<std::size_t>& keys,
                        const BuildRows& rows, size_t contexts, QueryState& query) {
    if (consecutive_ || batches.empty() || !rows.size()) return 0;
    if (rows.size() > missing)
      throw EngineError(ErrorCode::ResourceLimit, "right join input has too many keys");
    bool any_null_bitmap = false;
    for (const auto& batch : batches) {
      const auto cols = Columns(batch);
      for (auto k : keys) {
        if (cols[k].validity.size()) {
          any_null_bitmap = true;
          break;
        }
      }
      if (any_null_bitmap) break;
    }
    if (any_null_bitmap) {
      serial_extract_ = true;
      return 1;
    }
    serial_extract_ = false;
    first_.resize_uninitialized(rows.size());
    if (paired_) second_.resize_uninitialized(rows.size());
    size_t total_chunks = 0;
    for (const auto& batch : batches)
      total_chunks += (batch.num_rows() + kLookup - 1) / kLookup;
    chunks_.resize(total_chunks);
    extract_tasks_.clear();
    const size_t target = std::max<size_t>(32768, (rows.size() + contexts - 1) / contexts);
    size_t b = 0, chunk_pos = 0;
    while (b < batches.size()) {
      if (query.IsTerminal()) return 0;
      ExtractTask task;
      task.batch_begin = b;
      task.chunk_begin = chunk_pos;
      task.row_begin = rows.start(static_cast<uint32_t>(b));
      size_t acc = 0;
      while (b < batches.size() && (acc == 0 || acc < target)) {
        const auto n = batches[b].num_rows();
        acc += n;
        chunk_pos += (n + kLookup - 1) / kLookup;
        ++b;
      }
      task.batch_end = b;
      task.row_end = static_cast<uint32_t>(task.row_begin + acc);
      extract_tasks_.push_back(task);
    }
    return extract_tasks_.size();
  }

  void Extract(size_t task_id, const std::pmr::vector<Batch>& batches,
               const std::vector<std::size_t>& keys, const BuildRows& rows,
               Lookup& s, QueryState& query) {
    if (serial_extract_) {
      uint32_t base = 0;
      for (const auto& batch : batches) {
        if (query.IsTerminal()) return;
        Append(batch, keys, base, s, query);
        base += static_cast<uint32_t>(batch.num_rows());
      }
      return;
    }
    auto& task = extract_tasks_[task_id];
    size_t chunk_idx = task.chunk_begin;
    bool have_prev = false;
    int64_t prev_key = 0;
    size_t run_start = task.row_begin;
    size_t current_run = 0;
    for (size_t b = task.batch_begin; b < task.batch_end; ++b) {
      const auto& batch = batches[b];
      const auto cols = Columns(batch);
      const auto batch_base = rows.start(static_cast<uint32_t>(b));
      const auto batch_rows = static_cast<uint32_t>(batch.num_rows());
      for (uint32_t start = 0; start < batch_rows; start += kLookup) {
        if (query.IsTerminal()) return;
        const auto n = std::min<uint32_t>(kLookup, batch_rows - start);
        const auto dest_pos = batch_base + start;
        LoadKey(cols[keys[0]], batch.schema().fields[keys[0]].type, start, n,
                first_.data() + dest_pos);
        if (paired_) {
          LoadKey(cols[keys[1]], batch.schema().fields[keys[1]].type, start, n,
                  second_.data() + dest_pos);
          const auto* sec = second_.data() + dest_pos;
          for (uint32_t i = 0; i < n; ++i) task.second_range.Include(sec[i]);
        }
        Chunk chunk{dest_pos, n, {}};
        const auto* f = first_.data() + dest_pos;
        for (uint32_t i = 0; i < n; ++i) {
          const auto key = f[i];
          chunk.range.Include(key);
          if (have_prev) {
            if (key < prev_key) {
              task.ordered = false;
              task.consecutive = false;
              task.short_runs = false;
            } else if (key == prev_key) {
              task.has_duplicates = true;
              task.consecutive = false;
              ++current_run;
              if (paired_ && task.short_runs) {
                if (current_run > 8) task.short_runs = false;
                else if (!membership_ && !task.has_dup_pair) {
                  const auto sec = second_[dest_pos + i];
                  for (size_t j = run_start; j < dest_pos + i; ++j) {
                    if (second_[j] == sec) {
                      task.has_dup_pair = true;
                      break;
                    }
                  }
                }
              }
            } else {
              if (task.consecutive && uint64_t(key) - uint64_t(prev_key) != 1)
                task.consecutive = false;
              if (task.head_run == 0) task.head_run = current_run;
              current_run = 1;
              run_start = dest_pos + i;
            }
          } else {
            have_prev = true;
            current_run = 1;
            run_start = dest_pos + i;
          }
          prev_key = key;
        }
        task.range.Include(chunk.range.low);
        task.range.Include(chunk.range.high);
        chunks_[chunk_idx++] = chunk;
      }
    }
    if (task.head_run == 0) task.head_run = current_run;
    task.tail_run = current_run;
  }

  void FinishExtract() {
    if (serial_extract_ || extract_tasks_.empty()) return;
    bool ordered = true, consecutive = true, has_duplicates = false;
    bool short_runs = true, has_dup_pair = false;
    size_t boundary_run = 0;
    for (size_t i = 0; i < extract_tasks_.size(); ++i) {
      const auto& t = extract_tasks_[i];
      range_.Include(t.range.low);
      range_.Include(t.range.high);
      if (paired_) {
        second_range_.Include(t.second_range.low);
        second_range_.Include(t.second_range.high);
      }
      ordered &= t.ordered;
      consecutive &= t.consecutive;
      has_duplicates |= t.has_duplicates;
      short_runs &= t.short_runs;
      has_dup_pair |= t.has_dup_pair;
      if (i == 0) {
        boundary_run = t.tail_run;
        continue;
      }
      const auto prev = first_[t.row_begin - 1];
      const auto cur = first_[t.row_begin];
      if (cur < prev) {
        ordered = consecutive = short_runs = false;
        boundary_run = t.tail_run;
      } else if (cur == prev) {
        has_duplicates = true;
        consecutive = false;
        const size_t merged = boundary_run + t.head_run;
        if (merged > 8) short_runs = false;
        if (paired_ && short_runs && !membership_ && !has_dup_pair) {
          const size_t lo = t.row_begin - boundary_run;
          const size_t hi = t.row_begin + t.head_run;
          for (size_t a = lo; a < t.row_begin && !has_dup_pair; ++a) {
            for (size_t b = t.row_begin; b < hi; ++b) {
              if (second_[a] == second_[b]) {
                has_dup_pair = true;
                break;
              }
            }
          }
        }
        boundary_run = (t.head_run == size_t(t.row_end - t.row_begin)) ? merged : t.tail_run;
      } else {
        if (consecutive && uint64_t(cur) - uint64_t(prev) != 1) consecutive = false;
        boundary_run = t.tail_run;
      }
    }
    extract_tasks_.clear();
    extract_meta_valid_ = true;
    has_second_range_ = paired_ && !second_.empty();
    extracted_ordered_ = ordered;
    extracted_consecutive_ = consecutive && !first_.empty() && first_[0] == range_.low &&
        Int128(range_.high) - range_.low + 1 == first_.size();
    extracted_duplicates_ = has_duplicates;
    extracted_short_runs_ = short_runs;
    extracted_dup_pair_ = has_dup_pair;
  }

  // `probe_rows` is how many rows may look something up, zero if nobody knows. Nothing for a join on disk, which has
  // no room for a large array: it counts the same few bytes for each row of any index.
  size_t Prepare(size_t contexts, const JoinFilters* filters, std::optional<uint64_t> probe_rows, QueryState& query,
                 RawArray<uint32_t>& next) {
    if (first_.empty()) return 0;
    const auto span = Int128(range_.high) - range_.low + 1;
    if (span == first_.size()) {
      if (extract_meta_valid_) {
        consecutive_ = extracted_consecutive_;
      } else {
        consecutive_ = true;
        for (const auto& chunk : chunks_) {
          if (query.IsTerminal()) return 0;
          for (size_t i = chunk.start; i < size_t(chunk.start) + chunk.count; ++i) {
            if (uint64_t(first_[i]) - uint64_t(range_.low) != i) {
              consecutive_ = false;
              break;
            }
          }
          if (!consecutive_) break;
        }
      }
      if (consecutive_) return 0;
    }
    auto setup_dense_slots = [&]() -> size_t {
      size_t count = (contexts > 1 && span >= 65536)
          ? std::min<size_t>({contexts, static_cast<size_t>(span / 16384)}) : 1;
      slots_need_next_ = false;
      if (count > 1 && !membership_ && !(extract_meta_valid_ && extracted_ordered_ && !extracted_duplicates_)) {
        const size_t next_size = size_t(Payload(first_.size() - 1)) + 1;
        try {
          if (payload_.empty()) next.resize_uninitialized(next_size);
          else next.resize(next_size, missing);
          slots_need_next_ = true;
        } catch (const EngineError& error) {
          if (error.code() != ErrorCode::ResourceLimit) throw;
          count = 1;
        }
      }
      slot_partitions_ = count;
      return count;
    };
    // A dense range needs at most eight bytes of slots per staged key.
    if (!paired_ && span <= Int128(first_.size()) * 2) {
      slots_.resize_uninitialized(static_cast<size_t>(span));
      return setup_dense_slots();
    }
    if (!paired_ && !membership_ && filters && first_.size() >= 65536 &&
        span <= Int128(first_.size()) * 16 && TryWideSlots(span, query))
      return setup_dense_slots();
    if (!paired_ && probe_rows && SlotsPay(span, *probe_rows) && TryWideSlots(span, query)) return setup_dense_slots();
    // When a composite build has short runs of the leading key, a slot can
    // point directly into the two staged key arrays. Bound both the slot
    // space and the work needed to check the trailing key.
    if (paired_ && span <= Int128(first_.size()) * 8 &&
        (span + 1) * sizeof(uint32_t) <= query.budget()->state()->limit / 16) {
      bool short_runs = true;
      if (extract_meta_valid_) {
        short_runs = extracted_short_runs_;
      } else {
        size_t run = 1;
        for (size_t i = 1; i < first_.size(); ++i) {
          if ((i % 32768) == 0 && query.IsTerminal()) return 0;
          run = first_[i] == first_[i - 1] ? run + 1 : 1;
          if (first_[i] < first_[i - 1] || run > 8) {
            short_runs = false;
            break;
          }
        }
      }
      if (short_runs) {
        slots_.resize_uninitialized(static_cast<size_t>(span) + 1);
        paired_ranges_.clear();
        slots_need_next_ = false;
        if (contexts > 1 && span >= 65536 && first_.size() >= 32768) {
          const size_t parts = std::min<size_t>({contexts, 32, first_.size() / 16384});
          size_t begin = 0;
          for (size_t p = 0; p < parts && begin < first_.size(); ++p) {
            size_t end = (p + 1 == parts) ? first_.size() : first_.size() * (p + 1) / parts;
            if (end < begin) end = begin;
            while (end < first_.size() && end > 0 && first_[end] == first_[end - 1]) ++end;
            if (end > begin) {
              const size_t slot_begin = begin == 0 ? 0
                  : static_cast<size_t>(uint64_t(first_[begin - 1]) - uint64_t(range_.low) + 1);
              paired_ranges_.push_back({begin, end, slot_begin});
              begin = end;
            }
          }
          if (paired_ranges_.size() > 1 && !membership_ && (!extract_meta_valid_ || extracted_dup_pair_)) {
            const size_t next_size = size_t(Payload(first_.size() - 1)) + 1;
            try {
              if (payload_.empty()) next.resize_uninitialized(next_size);
              else next.resize(next_size, missing);
              slots_need_next_ = true;
            } catch (const EngineError& error) {
              if (error.code() != ErrorCode::ResourceLimit) throw;
              paired_ranges_.clear();
            }
          }
        }
        return paired_ranges_.size() > 1 ? paired_ranges_.size() : 1;
      }
    }
    const auto n = std::min<size_t>({contexts, 8, (first_.size() + 32767) / 32768});
    if (!paired_ && filters && first_.size() >= kLookup) {
      std::array<int64_t, 32> sample;
      if (filters->scan->SampleKeyBounds(filters->keys.front().source_column, sample)) {
        if (extract_meta_valid_) {
          ordered_ = extracted_ordered_;
        } else {
          ordered_ = true;
          // Include each preceding endpoint when checking chunk boundaries.
          for (const auto& chunk : chunks_) {
            if (query.IsTerminal()) return 0;
            const auto begin = chunk.start ? chunk.start - 1 : 0;
            if (!std::is_sorted(first_.begin() + begin, first_.begin() + chunk.start + chunk.count)) {
              ordered_ = false;
              break;
            }
          }
        }
        if (ordered_) return membership_ || AdjacentDuplicates() ? 0 : (first_.size() + 32767) / 32768;
      }
    }
    const auto count = static_cast<size_t>(std::min<Int128>(n, span));
    for (size_t i = 0; i < count; ++i) {
      const auto lo = range_.low + span * i / count;
      const auto hi = range_.low + span * (i + 1) / count - 1;
      parts_.emplace_back(first_.resource(),
                          KeyRange{static_cast<int64_t>(lo), static_cast<int64_t>(hi)});
    }
    table_bytes_ = probe_rows ? RoomForTables(*query.budget()->state(), *probe_rows, first_.size()) / count : 0;
    return count;
  }

  void Build(size_t partition, Lookup& s, RawArray<uint32_t>& next, QueryState& query) {
    swiss_util::TempVectorHolder<IntegerLanes> storage(&s.workspace, 1);
    auto& lanes = *storage.mutable_data();
    // Single-partition slot builds have one writer and allocate links lazily.
    // Payload positions increase even when null keys leave gaps in the input.
    auto link = [&](uint32_t row, uint32_t following) {
      if (next.empty()) next.resize(size_t(Payload(first_.size() - 1)) + 1, missing);
      next[row] = following;
    };
    if (paired_ && !slots_.empty()) {
      if (paired_ranges_.size() > 1) {
        const auto& seg = paired_ranges_[partition];
        size_t filled = seg.slot_begin;
        for (size_t start = seg.idx_begin; start < seg.idx_end;) {
          if (query.IsTerminal()) return;
          size_t end = start + 1;
          while (end < seg.idx_end && first_[end] == first_[start]) ++end;
          const auto slot = static_cast<size_t>(uint64_t(first_[start]) - uint64_t(range_.low));
          std::fill(slots_.begin() + filled, slots_.begin() + slot + 1, static_cast<uint32_t>(start));
          filled = slot + 1;
          if (!membership_ && slots_need_next_) {
            for (size_t i = start; i < end; ++i) {
              const auto match = FindPair(i + 1, end, second_[i]);
              next[Payload(i)] = match != missing ? Payload(match) : missing;
            }
          }
          start = end;
        }
        if (partition + 1 == paired_ranges_.size())
          slots_.back() = static_cast<uint32_t>(first_.size());
        return;
      }
      // Adjacent slots delimit the trailing keys for a leading key. A hole
      // has equal offsets. Duplicate links keep their original input order.
      size_t filled = 0;
      for (size_t start = 0; start < first_.size();) {
        if (query.IsTerminal()) return;
        size_t end = start + 1;
        while (end < first_.size() && first_[end] == first_[start]) ++end;
        const auto slot = uint64_t(first_[start]) - uint64_t(range_.low);
        std::fill(slots_.begin() + filled, slots_.begin() + slot + 1, start);
        filled = slot + 1;
        if (!membership_) {
          for (size_t i = start; i + 1 < end; ++i) {
            const auto match = FindPair(i + 1, end, second_[i]);
            if (match != missing) link(Payload(i), Payload(match));
          }
        }
        start = end;
      }
      slots_.back() = static_cast<uint32_t>(first_.size());
      return;
    }
    if (!slots_.empty()) {
      if (slot_partitions_ > 1) {
        // All partitions go through the same rows in the same order, and each writes the links of its own keys.
        if (slots_need_next_) next_touch_.Share({next.data(), next.size()}, [&] { return query.IsTerminal(); });
        if (query.IsTerminal()) return;
        const auto total = slots_.size();
        const auto s_begin = total * partition / slot_partitions_;
        const auto s_end = total * (partition + 1) / slot_partitions_;
        std::fill(slots_.data() + s_begin, slots_.data() + s_end, missing);
        const auto lo = static_cast<int64_t>(Int128(range_.low) + s_begin);
        const auto hi = static_cast<int64_t>(Int128(range_.low) + s_end - 1);
        size_t local_populated = 0;
        const auto* keys = first_.data();
        for (size_t c = chunks_.size(); c-- > 0;) {
          if (query.IsTerminal()) return;
          const auto& chunk = chunks_[c];
          if (chunk.range.high < lo || chunk.range.low > hi) continue;
          for (size_t i = size_t(chunk.start) + chunk.count; i-- > chunk.start;) {
            const auto key = keys[i];
            if (key < lo || key > hi) continue;
            auto& slot = slots_[uint64_t(key) - uint64_t(range_.low)];
            local_populated += slot == missing;
            if (membership_) {
              slot = 0;
            } else {
              const auto row = Payload(i);
              if (slots_need_next_) std::atomic_ref(next[row]).store(slot, std::memory_order_relaxed);
              slot = row;
            }
          }
        }
        populated_.fetch_add(local_populated, std::memory_order_relaxed);
        return;
      }
      std::fill(slots_.begin(), slots_.end(), missing);
      size_t local_populated = 0;
      // Prepend in reverse input order so duplicates retain their build order.
      for (size_t i = first_.size(); i-- > 0;) {
        if ((i % 32768) == 0 && query.IsTerminal()) return;
        auto& slot = slots_[uint64_t(first_[i]) - uint64_t(range_.low)];
        local_populated += slot == missing;
        if (membership_) slot = 0;
        else {
          const auto row = Payload(i);
          if (slot != missing) link(row, slot);
          slot = row;
        }
      }
      populated_.store(local_populated, std::memory_order_relaxed);
      return;
    }
    if (ordered_) {
      const auto start = partition * 32768;
      const auto end = std::min(first_.size() - 1, start + 32768);
      bool dup = false;
      for (auto i = start; i < end; ++i)
        if (first_[i] == first_[i + 1]) {
          next[Payload(i)] = Payload(i + 1);
          dup = true;
        }
      if (dup) ordered_duplicates_.store(true, std::memory_order_relaxed);
      return;
    }
    auto& part = parts_[partition];
    for (const auto& chunk : chunks_) {
      if (query.IsTerminal()) return;
      if (chunk.range.high < part.range.low || chunk.range.low > part.range.high) continue;
      auto* a = first_.data() + chunk.start;
      auto* b = paired_ ? second_.data() + chunk.start : nullptr;
      const auto n = Select(a, chunk.count, part.range, lanes.selection.data());
      if (!n) continue;
      Keys keys{*this, part, a, b, lanes.selection.data(), chunk.start, &part.chains};
      Find(keys, n, lanes, s);
      int absent;
      swiss_util::bit_util::bits_to_indexes(0, n, s.matches.data(), &absent, s.absent.data());
      part.table.map_new_keys(absent, s.absent.data(), s.hashes.data(), s.slots.data(), s.groups.data(),
          &s.workspace, Compare, [](int count, const uint16_t* selection, void* opaque) {
            const auto& keys = *static_cast<Keys*>(opaque);
            for (int i = 0; i < count; ++i)
              keys.new_groups->push_back({keys.build_start + keys.lanes[selection[i]], missing});
          }, &keys);
      if (membership_) continue;
      for (uint32_t i = 0; i < n; ++i) {
        auto& chain = part.chains[s.groups[i]];
        const auto row = Payload(chunk.start + keys.lanes[i]);
        if (chain.last == missing) chain.first = chunk.start + keys.lanes[i];
        else {
          next[chain.last] = row;
          part.has_duplicates = true;
        }
        chain.last = row;
      }
    }
    part.table.loosen(table_bytes_);
  }

  // Whether Probe sets `partners` as well.
  bool SetsPartners() const { return consecutive_ && !paired_; }
  // Returns false if no row has a partner. Then it leaves out `groups`.
  bool Probe(const Batch& batch, const std::vector<std::size_t>& columns, uint32_t start,
             uint32_t count, Lookup& s) const {
    if (consecutive_) return ProbeSequence(batch, columns, start, count, s);
    if (!slots_.empty() && !paired_) return ProbeSlots(batch, columns.front(), start, count, s);
    swiss_util::TempVectorHolder<IntegerLanes> storage(&s.workspace, 1);
    auto& lanes = *storage.mutable_data();
    Load(batch, columns, start, count, lanes, s);
    if (!slots_.empty()) {
      const auto slots = std::span(slots_).first(slots_.size() - 1);
      if (!LookupJoinSlots(slots, range_.low, std::span(lanes.first).first(count), s.groups.data())) return false;
      if (second_.size() >= kPrefetchRows) {
        for (const auto row : std::span(s.groups).first(count)) {
          if (row == missing) continue;
          __builtin_prefetch(second_.data() + row, 0, 1);
        }
      }
      for (uint32_t i = 0; i < count; ++i) {
        const auto start = s.groups[i];
        if (!s.valid[i] || start == missing) {
          s.groups[i] = missing;
          continue;
        }
        const auto slot = uint64_t(lanes.first[i]) - uint64_t(range_.low);
        const auto row = FindPair(start, slots_[slot + 1], lanes.second[i]);
        s.groups[i] = row == missing ? missing : membership_ ? 0 : Payload(row);
      }
      return true;
    }
    if (ordered_) {
      auto it = first_.begin();
      auto previous = INT64_MIN;
      for (uint32_t i = 0; i < count; ++i) {
        const auto key = lanes.first[i];
        if (!s.valid[i]) { s.groups[i] = missing; continue; }
        if (key < previous) it = first_.begin();
        if (it != first_.end() && *it < key) {
          // Nearby probe keys walk the build array once. Seek across large gaps.
          if (first_.end() - it > 16 && it[16] < key)
            it = std::lower_bound(it + 17, first_.end(), key);
          else
            while (it != first_.end() && *it < key) ++it;
        }
        s.groups[i] = it == first_.end() || *it != key ? missing :
            membership_ ? 0 : Payload(it - first_.begin());
        previous = key;
      }
      return true;
    }
    std::fill_n(lanes.result.begin(), count, missing);
    for (const auto& part : parts_) {
      const auto n = Select(lanes.first.data(), count, part.range, lanes.selection.data());
      if (!n) continue;
      Keys keys{*this, part, lanes.first.data(), paired_ ? lanes.second.data() : nullptr,
                lanes.selection.data()};
      Find(keys, n, lanes, s);
      swiss_util::bit_util::VisitIndexes(1, n, s.matches.data(), [&](int i) {
        const auto lane = keys.lanes[i];
        if (s.valid[lane]) lanes.result[lane] =
            membership_ ? 0 : Payload(part.chains[s.groups[i]].first);
      });
    }
    std::copy_n(lanes.result.begin(), count, s.groups.begin());
    return true;
  }

 private:
  // With no gaps between the keys, whoever is in their range has a partner. A single row is the most common case. Of two keys,
  // that goes for the first one.
  bool ProbeSequence(const Batch& batch, const std::vector<std::size_t>& columns, uint32_t start, uint32_t count, Lookup& s) const {
    const auto& col = Columns(batch)[columns.front()];
    const auto& type = batch.schema().fields[columns.front()].type;
    auto width = SignedLanes(col, type);
    const auto* values = col.values.data() + (col.offset + start) * width;
    std::optional<swiss_util::TempVectorHolder<IntegerLanes>> loaded;
    if (!width) {
      auto* const keys = loaded.emplace(&s.workspace, 1).mutable_data()->first.data();
      LoadKey(col, type, start, count, keys);
      values = reinterpret_cast<const std::byte*>(keys);
      width = 8;
    }
    const bool wide = width == 8;
    const auto low = wide ? range_.low : std::max<int64_t>(range_.low, INT32_MIN);
    const auto high = wide ? range_.high : std::min<int64_t>(range_.high, INT32_MAX);
    if (low > high) return false;
    const RangeColumn keys{values, col.validity.size() ? reinterpret_cast<const uint8_t*>(col.validity.data()) : nullptr,
                           col.offset + start, width, low, high};
    uint64_t any = 0;
    for (uint32_t i = 0; i < count; i += 64) any |= s.partners[i / 64] = RangeMask(keys, i, std::min(64u, count - i));
    if (!any) return false;
    const auto fill = [&]<class T>() {
      for (uint32_t i = 0; i < count; i += 64) {
        const auto n = std::min(64u, count - i);
        auto* const groups = s.groups.data() + i;
        const auto mask = s.partners[i / 64];
        if (!mask) {
          std::fill_n(groups, n, missing);
          continue;
        }
        for (uint32_t j = 0; j < n; ++j) {
          const auto place = uint64_t(int64_t(swiss_util::SafeLoadAs<T>(values + (i + j) * sizeof(T)))) - uint64_t(range_.low);
          groups[j] = mask >> j & 1 ? static_cast<uint32_t>(place) : missing;
        }
      }
    };
    if (wide) fill.template operator()<int64_t>();
    else fill.template operator()<int32_t>();
    loaded.reset();
    if (paired_) {
      swiss_util::TempVectorHolder<IntegerLanes> storage(&s.workspace, 1);
      auto& lanes = *storage.mutable_data();
      Load(batch, columns, start, count, lanes, s);
      for (uint32_t i = 0; i < count; ++i)
        if (s.groups[i] != missing && (!s.valid[i] || second_[s.groups[i]] != lanes.second[i])) s.groups[i] = missing;
    }
    if (membership_ || !payload_.empty())
      for (auto& group : std::span(s.groups).first(count)) if (group != missing) group = membership_ ? 0 : payload_[group];
    return true;
  }

  bool ProbeSlots(const Batch& batch, std::size_t column, uint32_t start, uint32_t count, Lookup& s) const {
    const auto& col = Columns(batch)[column];
    const auto& type = batch.schema().fields[column].type;
    const auto find = [&](const int64_t* keys) { return LookupJoinSlots(slots_, range_.low, std::span(keys, count), s.groups.data()); };
    // Most columns can be read where they are.
    const auto width = SignedLanes(col, type);
    const auto* values = col.values.data() + (col.offset + start) * width;
    bool any;
    if (width == 8 && reinterpret_cast<uintptr_t>(values) % alignof(int64_t) == 0) {
      any = find(reinterpret_cast<const int64_t*>(values));
    } else {
      swiss_util::TempVectorHolder<IntegerLanes> storage(&s.workspace, 1);
      auto* const keys = storage.mutable_data()->first.data();
      LoadKey(col, type, start, count, keys);
      any = find(keys);
    }
    if (any && col.validity.size()) {
      const auto* bits = reinterpret_cast<const uint8_t*>(col.validity.data());
      for (uint32_t i = 0; i < count; ++i) if (!bits::GetBit(bits, col.offset + start + i)) s.groups[i] = missing;
    }
    return any;
  }

  uint32_t FindPair(size_t start, size_t end, int64_t second) const {
    for (size_t i = start; i < end; ++i)
      if (second_[i] == second) return static_cast<uint32_t>(i);
    return missing;
  }

  // Whether an array of slots with gaps is faster than the hash table. A lookup there is one load, but of more memory. In
  // joins of 1,000 to 1,000,000 keys with 3 million rows on a Threadripper PRO 5995WX, the array took fewer cycles with 1 and
  // with 32 threads as long as it had at most
  static constexpr uint64_t kSmallSlots = 4 << 20;  // bytes, whatever the gaps. 10 MB for 10,000 keys took 11 to 31 % more.
  static constexpr uint64_t kMostSlots = 16 << 20;  // bytes, if there are few gaps. 64 MB for a million keys took 39 % more.
  // Somebody has to fill the array, so there have to be keys in it and rows that look something up. With 256 bytes for each
  // row it took 47 % more with 32 threads.
  static constexpr uint64_t kSlotBytesPerRow = 64;
  bool SlotsPay(Int128 span, uint64_t probe_rows) const {
    if (span > Int128(kMostSlots / sizeof(uint32_t))) return false;
    const auto bytes = static_cast<uint64_t>(span) * sizeof(uint32_t);
    return (bytes <= kSmallSlots && bytes <= probe_rows) ||
           (bytes <= first_.size() * kSlotBytesPerRow && (!probe_rows || bytes <= probe_rows * kSlotBytesPerRow));
  }

  bool TryWideSlots(Int128 span, QueryState& query) {
    const auto& state = *query.budget()->state();
    {
      std::lock_guard lock(state.ledger->mutex);
      if (span * sizeof(uint32_t) > std::min(state.limit / 128, (state.reservation - state.Used()) / 16))
        return false;
    }
    // Another stage can use the reservation between the check and allocation.
    try {
      slots_.resize_uninitialized(static_cast<size_t>(span));
      return true;
    } catch (const EngineError& error) {
      if (error.code() != ErrorCode::ResourceLimit) throw;
      return false;
    }
  }
  uint32_t Payload(size_t i) const { return payload_.empty() ? static_cast<uint32_t>(i) : payload_[i]; }

  static void Load(const Batch& batch, const std::vector<std::size_t>& keys, uint32_t start,
                   uint32_t count, IntegerLanes& lanes, Lookup& s) {
    std::fill_n(s.valid.begin(), count, 1);
    for (size_t k = 0; k < keys.size(); ++k) {
      const auto& col = Columns(batch)[keys[k]];
      LoadKey(col, batch.schema().fields[keys[k]].type, start, count,
              k ? lanes.second.data() : lanes.first.data());
      if (col.validity.size()) {
        const auto* bits = reinterpret_cast<const uint8_t*>(col.validity.data());
        for (uint32_t i = 0; i < count; ++i) s.valid[i] &= bits::GetBit(bits, col.offset + start + i);
      }
    }
  }
  static uint32_t Select(const int64_t* first, uint32_t count, KeyRange range, uint16_t* lanes) {
    RangeColumn column{reinterpret_cast<const std::byte*>(first), nullptr, 0, 8, range.low, range.high};
    uint32_t n = 0;
    for (uint32_t i = 0; i < count; i += 64) {
      const auto size = std::min(64u, count - i);
      auto mask = RangeMask(column, i, size);
      if (std::popcount(mask) == static_cast<int>(size)) {
        for (uint32_t j = 0; j < size; ++j) lanes[n++] = i + j;
      } else {
        while (mask) {
          lanes[n++] = i + std::countr_zero(mask);
          mask &= mask - 1;
        }
      }
    }
    return n;
  }
  static void Compare(int n, const uint16_t* selection, const uint32_t* ids,
                      uint32_t* mismatches, uint16_t* out, void* opaque) {
    auto& k = *static_cast<Keys*>(opaque);
    if (k.index.first_.size() >= kPrefetchRows) {
      for (int i = 0; i < n; ++i) {
        const auto ref = k.part.chains[ids[selection ? selection[i] : i]].first;
        __builtin_prefetch(k.index.first_.data() + ref, 0, 1);
        if (k.second) __builtin_prefetch(k.index.second_.data() + ref, 0, 1);
      }
    }
    uint32_t missed = 0;
    for (int i = 0; i < n; ++i) {
      const auto slot = selection ? selection[i] : i;
      const auto lane = k.lanes[slot];
      const auto ref = k.part.chains[ids[slot]].first;
      if (k.first[lane] != k.index.first_[ref] ||
          (k.second && k.second[lane] != k.index.second_[ref])) out[missed++] = slot;
    }
    *mismatches = missed;
  }
  static void Find(Keys& keys, uint32_t count, IntegerLanes& lanes, Lookup& s) {
    for (uint32_t i = 0; i < count; ++i) {
      const auto lane = keys.lanes[i];
      auto word = static_cast<uint64_t>(keys.first[lane]);
      if (keys.second)
        word += std::rotl(static_cast<uint64_t>(keys.second[lane]) * UINT64_C(0x9e3779b97f4a7c15), 31);
      lanes.words[i] = std::bit_cast<int64_t>(word);
    }
    HashGroupKeys(lanes.words.data(), count, s.hashes.data());
    keys.part.table.prefetch_blocks(count, s.hashes.data());
    keys.part.table.early_filter(count, s.hashes.data(), s.matches.data(), s.slots.data());
    keys.part.table.find(count, s.hashes.data(), s.matches.data(), s.slots.data(), s.groups.data(),
                         &s.workspace, Compare, &keys);
  }

  bool membership_, paired_, ordered_ = false, consecutive_ = false;
  bool serial_extract_ = false, extract_meta_valid_ = false;
  bool extracted_ordered_ = false, extracted_consecutive_ = false, extracted_duplicates_ = false;
  bool extracted_short_runs_ = false, extracted_dup_pair_ = false;
  bool has_second_range_ = false;
  bool slots_need_next_ = false;
  size_t slot_partitions_ = 1;
  FirstTouch next_touch_;
  KeyRange range_, second_range_;
  RawArray<int64_t> first_, second_;
  std::pmr::vector<uint32_t> payload_;
  std::pmr::vector<Chunk> chunks_;
  std::pmr::vector<ExtractTask> extract_tasks_;
  std::pmr::vector<PairedRange> paired_ranges_;
  std::pmr::vector<Partition> parts_;
  uint64_t table_bytes_ = 0;  // What the table of each part may take, see RoomForTables.
  RawArray<uint32_t> slots_;
  std::atomic<size_t> populated_{0};
  std::atomic<bool> ordered_duplicates_{false};
};

// Borrow the buffers from the input batch or retained build columns. Resolve
// them once per column instead of calling Buffer::data for each value and bit.
struct PayloadView {
  explicit PayloadView(const Column& col)
      : data(col.values.data()),
        valid(col.validity.size() ? reinterpret_cast<const uint8_t*>(col.validity.data()) : nullptr),
        offsets(col.offsets.data()), offset(col.offset), narrow(col.value_width),
        offset_width(col.offset_width) {}
  bool Valid(uint32_t row) const { return !valid || bits::GetBit(valid, offset + row); }
  std::string_view NonNullString(uint32_t row) const {
    const auto start = StringOffset(offsets, offset + row, offset_width);
    const auto end = StringOffset(offsets, offset + row + 1, offset_width);
    if (start == end) return {};
    return {reinterpret_cast<const char*>(data) + start, static_cast<size_t>(end - start)};
  }
  const std::byte* data;
  const uint8_t* valid;
  const std::byte* offsets;
  uint64_t offset;
  uint8_t narrow;
  uint8_t offset_width;
};

// A non-null string run occupies one byte span, including for sliced inputs.
// Rebase the visible offsets so a retained key never pins its source batch.
Column CopyStringRun(const std::shared_ptr<QueryBudget>& budget, const Column& col,
                     size_t first, size_t count) {
  const auto start = col.offset + first;
  const auto begin = StringOffset(col, start);
  const auto end = StringOffset(col, start + count);
  auto offsets = MutableBuffer::Allocate(budget, CheckedSize(count + 1, col.offset_width));
  auto rebase = [&]<class Offset>() {
    auto* dest = reinterpret_cast<Offset*>(offsets.data());
    const auto* src = col.offsets.data() + start * sizeof(Offset);
    for (size_t i = 0; i <= count; ++i)
      dest[i] = LoadOffset<Offset>(src, i) - static_cast<Offset>(begin);
  };
  if (col.offset_width == 8) rebase.template operator()<int64_t>();
  else rebase.template operator()<int32_t>();
  auto bytes = std::span(col.values.data(), col.values.size()).subspan(begin, end - begin);
  return {Buffer::Copy(budget, bytes), {}, 0, 0, std::move(offsets).Freeze(), col.offset_width};
}

class BuildStore {
 public:
  BuildStore(const JoinPlan& plan, BudgetResource* r, std::shared_ptr<BudgetState> budget_state = {})
      : integer_(plan, r), plan_(plan), resource_(r), batches_(r), views_(r), widths_(r), key_columns_(r),
        build_dicts_(r),
        rows_(r), next_(r), chains_(r), index_(r), task_batches_(r), keyless_(plan.right_keys.empty()),
        parallel_filters_(r), filter_zero_tasks_(r), filter_insert_tasks_(r), filter_insert_distinct_(r),
        tested_(r), budget_state_(std::move(budget_state)) {
    if (plan.filter) {
      tested_.resize(plan.combined.fields.size());
      for (const auto& predicate : plan.filter->predicates)
        VisitColumnRefs(*predicate, [&](size_t column) { tested_[column] = true; });
    }
    // Register spare callback last, after every budgeted allocation in the constructor.
    if (SingleStringKey() && budget_state_) {
      budget_state_->AddSpare(this, [](void* self) noexcept {
        static_cast<BuildStore*>(self)->DropDictCaches();
      });
      dict_spare_registered_ = true;
    }
  }
  ~BuildStore() {
    if (dict_spare_registered_) budget_state_->RemoveSpare(this);
  }
  BuildStore(const BuildStore&) = delete;
  BuildStore& operator=(const BuildStore&) = delete;

  void ReserveStaged(const std::pmr::deque<Batch>& staged, QueryState& query) {
    size_t rows = 0, valid_rows = 0;
    for (const auto& batch : staged) {
      if (query.IsTerminal() || batch.num_rows() > missing - rows) return;
      rows += batch.num_rows();
      if (integer_.enabled && std::ranges::none_of(plan_.right_keys, [&](auto k) {
            return Columns(batch)[k].validity.size();
          })) valid_rows += batch.num_rows();
    }
    if (!integer_.enabled && !integer_.membership() && !keyless_) next_.reserve(rows);
    if (integer_.enabled) {
      if (rows == valid_rows && integer_.UseStagedSequence(staged, plan_.right_keys.front(), rows, query))
        return;
      integer_.ReserveKeys(valid_rows);
    }
  }

  void SetSequence(KeyRange range) { integer_.SetSequence(range); }

  bool ReplayKeys(size_t& batch_index, uint32_t& base, Lookup& scratch, QueryState& query) {
    if (batch_index == batches_.size()) return false;
    const auto& batch = batches_[batch_index++];
    integer_.Append(batch, plan_.right_keys, base, scratch, query);
    base += batch.num_rows();
    return true;
  }

  // With `defer_keys` the keys go into the index later: for integers by Extract, for others by the tasks of
  // PartitionedKeys or by InsertStaged.
  void Append(Batch batch, Lookup& scratch, QueryState& query, bool defer_keys = false) {
    if (!batch.num_rows()) return;
    received_rows_ = true;
    const bool keys_only = KeysOnly();
    const auto batch_count = rows_.batches();
    if (batch.num_rows() > missing - rows_.size() || batch_count >= missing)
      throw EngineError(ErrorCode::ResourceLimit, "right join input has too many rows or batches");
    const auto base = static_cast<uint32_t>(rows_.size());
    if (integer_.enabled) {
      if (!defer_keys) integer_.Append(batch, plan_.right_keys, base, scratch, query);
      if (integer_.membership()) return;
    }
    if (keys_only) {
      for (auto key : plan_.right_keys) key_columns_.push_back(Columns(batch)[key]);
      if (SingleStringKey()) views_.emplace_back(key_columns_.back());
    } else {
      batches_.push_back(batch);
      const auto cols = Columns(batch);
      if (batches_.size() == 1 && std::ranges::any_of(cols, &Column::value_width)) {
        for (const auto& col : cols) widths_.push_back(col.value_width);
      }
      for (size_t c = 0; c < cols.size(); ++c) {
        views_.emplace_back(cols[c]);
        if (!widths_.empty() && widths_[c] != cols[c].value_width) widths_[c] = 0;
      }
    }
    rows_.Append(static_cast<uint32_t>(batch.num_rows()));
    if (HasHashedKeys() && defer_keys && (staged_ || !base)) {
      staged_ = true;
      staged_bytes_ += batch.num_rows() * PartLimits().bytes_per_row;
      for (size_t k = 0; k < plan_.right_keys.size(); ++k)
        if (const auto& col = BuildKey(batch_count, k); KeyType(k).has_byte_offsets())
          staged_bytes_ += StringOffset(col, col.offset + batch.num_rows()) - StringOffset(col, col.offset);
      // With less memory the rows go into the index as they come. The other side of the join could begin to read
      // while rows wait here, and that would need more than such a query has.
      if (!RoomForParts(query)) InsertStaged(scratch, query);
      return;
    }
    OwnKeys(batch_count, query);
    if (HasHashedKeys()) Insert(batch_count, scratch, query);
  }

  // Whether the keys are neither one or two integers nor none at all.
  bool HasHashedKeys() const { return !integer_.enabled && !keyless_; }

  // Puts the rows into the index that Append has left out, unless tasks of several contexts do that.
  void InsertStaged(Lookup& scratch, QueryState& query) {
    if (!staged_ || partitioned_) return;
    staged_ = false;
    for (size_t batch = 0; batch < rows_.batches() && !query.IsTerminal(); ++batch) {
      OwnKeys(batch, query);
      Insert(batch, scratch, query);
    }
  }

  // Puts the first partner of each row into `groups`.
  void Probe(const Batch& batch, uint32_t start, uint32_t count, Lookup& scratch) const {
    if (!ProbeAny(batch, start, count, scratch)) std::fill_n(scratch.groups.begin(), count, missing);
  }
  // Sets `partners` as well. If there are none, it returns false and leaves out both. Whoever calls this may read `groups` only for the
  // 64 rows of a word in `partners` that has a bit: a row there without a partner has `missing`. The other words may not be filled in.
  bool ProbePartners(const Batch& batch, uint32_t start, uint32_t count, Lookup& scratch) const {
    if (SingleStringKey()) {
      const auto& col = Columns(batch)[plan_.left_keys.front()];
      if (Dictionary(col)) return ProbeDictionary(col, start, count, scratch, true);
    }
    if (!ProbeAny(batch, start, count, scratch)) return false;
    if (!integer_.SetsPartners()) scratch.SetPartners(count);
    return true;
  }
  // Returns false if no row has a partner. Then it leaves out `groups`.
  bool ProbeAny(const Batch& batch, uint32_t start, uint32_t count, Lookup& scratch) const {
    if (keyless_) {
      std::fill_n(scratch.groups.begin(), count, rows_.size() == 0 ? missing : 0u);
      return true;
    }
    if (integer_.enabled) return integer_.Probe(batch, plan_.left_keys, start, count, scratch);
    if (SingleStringKey()) {
      const auto& col = Columns(batch)[plan_.left_keys.front()];
      if (Dictionary(col)) return ProbeDictionary(col, start, count, scratch, false);
    }
    KeyBatch keys{*this, Columns(batch), plan_.left_keys.data(), start};
    Find(keys, count, scratch);
    for (uint32_t i = 0; i < count; ++i)
      scratch.groups[i] = scratch.valid[i] && swiss_util::GetBit(scratch.matches.data(), i)
          ? chains_[scratch.groups[i]].first : missing;
    return true;
  }

  static uint64_t ExactWords(KeyRange range) { return RuntimeFilter::ExactWords(range.low, range.high); }
  static bool ExactFits(KeyRange range, uint64_t max_bytes) { return ExactWords(range) <= max_bytes / 8; }

  static uint64_t FilterCapacity(size_t rows, KeyRange range, bool prefer_exact, size_t filters, QueryState& query) {
    return RuntimeFilter::Capacity(rows, range.low, range.high, prefer_exact, filters, query.budget()->state()->limit);
  }

  // A sparse build can still reject many rows on a large scan. Prefer a
  // bit per key when the domain fits in one bit per estimated probe row.
  // The normal filter capacity still limits the allocation.
  static bool PreferExact(const ScanPlan& scan, KeyRange range) {
    return ExactWords(range) <= scan.EstimatedRows().value_or(0) / 64;
  }

  // Whether an exact bitmap of the build keys can settle the join in the probe
  // scan, with no index and nothing of the build side in the output.
  bool MaySettleInScan(const JoinFilters* filters) const {
    if (!filters || filters->probe_gate || !plan_.left.input->scan || plan_.filter ||
        !integer_.enabled || plan_.right_keys.size() != 1) return false;
    if (plan_.type == JoinType::LeftSemi) return true;
    return plan_.type == JoinType::Inner && (plan_.schema.fields.empty() || (!plan_.output_columns.empty() &&
        plan_.output_columns.back() < plan_.left.plan->schema.fields.size()));
  }

  // A single exact membership test settles a semi join, or a projected inner
  // join with unique build keys. A covering filter may omit null rejection.
  // Returns the empty bitmap for that test, or null when the join needs its
  // index. With defer_zero the caller clears the words before inserting.
  std::shared_ptr<RuntimeFilter> MakeMembershipBitmap(const JoinFilters* filters,
      const std::shared_ptr<BudgetResource>& resource, QueryState& query, bool defer_zero,
      bool from_batches = false) const {
    if (!MaySettleInScan(filters) || (from_batches && plan_.type != JoinType::Inner)) return {};
    auto range = integer_.range();
    const auto count = from_batches ? rows_.size() : integer_.Values(0).size();
    if (!count) return {};
    if (from_batches) {
      // Small builds also supply the scan with a sorted list of keys.
      if (count <= RuntimeFilter::kMaxPruningKeys) return {};
      // A projected inner join can often fill the map straight from the
      // retained batches. Endpoints only size the attempt. A missed interior
      // extreme fails the same distinct-count check as a duplicate.
      const auto key = plan_.right_keys.front();
      const auto type = plan_.right.plan->schema.fields[key].type;
      for (const auto& batch : batches_) {
        const auto& col = Columns(batch)[key];
        if (col.validity.size() || query.IsTerminal()) return {};
        range.Include(static_cast<int64_t>(KeyValue(type, col, 0)));
        range.Include(static_cast<int64_t>(KeyValue(type, col, batch.num_rows() - 1)));
      }
      if (Int128(range.high) - range.low + 1 < count) return {};
    }
    return AllocateMembershipBitmap(*filters, resource, query, range, count, defer_zero);
  }

  std::shared_ptr<RuntimeFilter> AllocateMembershipBitmap(const JoinFilters& filters,
      const std::shared_ptr<BudgetResource>& resource, QueryState& query, KeyRange range, size_t count,
      bool defer_zero) const {
    const bool prefer_exact = (plan_.type == JoinType::Inner && ExactWords(range) <= (1 << 19)) ||
        PreferExact(*filters.scan, range);
    const auto cap = FilterCapacity(count, range, prefer_exact, 1, query);
    if (!ExactFits(range, cap)) return {};
    std::shared_ptr<RuntimeFilter> bitmap;
    try {
      // The exact bitmap can replace both the lookup index and the gather.
      bitmap = std::allocate_shared<RuntimeFilter>(ResourceAllocator<RuntimeFilter>(resource),
          range.low, range.high, count, cap, resource.get(), prefer_exact, defer_zero);
    } catch (const EngineError& error) {
      if (error.code() == ErrorCode::ResourceLimit) return {};
      throw;
    }
    if (!bitmap->dense()) return {};
    return bitmap;
  }

  // Binds a filled membership bitmap to the probe scan. Returns false when the
  // join needs its index after all: an inner join with a repeated build key,
  // or a scan that the filter would not reduce.
  bool PublishMembership(JoinFilters& filters, std::shared_ptr<RuntimeFilter> bitmap) const {
    const auto values = integer_.Values(0);
    return PublishMembership(filters, std::move(bitmap), values.empty() ? rows_.size() : values.size(), values);
  }

  bool PublishMembership(JoinFilters& filters, std::shared_ptr<RuntimeFilter> bitmap, size_t count,
                         std::span<const int64_t> values) const {
    if (plan_.type == JoinType::Inner && bitmap->distinct_keys() != count) return false;
    auto& binding = filters.keys.front();
    bitmap->SetPruningKeys(values);
    if (!filters.scan->NeedsRuntimeFilter(binding.source_column, *bitmap)) return false;
    binding.filter = std::move(bitmap);
    filters.trial_rows.reset();
    return true;
  }

  // Calls consume with the keys of one build batch that are not null.
  template<class Consume>
  void VisitKeys(const Batch& batch, Consume consume) const {
    const auto key = plan_.right_keys.front();
    const auto type = plan_.right.plan->schema.fields[key].type;
    const auto& col = Columns(batch)[key];
    std::array<int64_t, kLookup> keys;
    for (uint64_t start = 0; start < batch.num_rows(); start += kLookup) {
      auto n = static_cast<uint32_t>(std::min<uint64_t>(kLookup, batch.num_rows() - start));
      LoadKey(col, type, static_cast<uint32_t>(start), n, keys.data());
      if (col.validity.size()) {
        uint32_t valid = 0;
        for (uint32_t i = 0; i < n; ++i)
          if (Valid(col, start + i)) keys[valid++] = keys[i];
        n = valid;
      }
      for (const auto value : std::span(keys).first(n)) consume(value);
    }
  }

  // Settles the join from rows that the store does not have. The bitmap is all
  // that this allocates.
  bool SettleInScan(const std::pmr::deque<Batch>& build, KeyRange range, size_t count, JoinFilters& filters,
                    const std::shared_ptr<BudgetResource>& resource, QueryState& query) const {
    if (!count) return false;
    auto bitmap = AllocateMembershipBitmap(filters, resource, query, range, count, false);
    if (!bitmap) return false;
    for (const auto& batch : build) {
      if (query.IsTerminal()) return false;
      VisitKeys(batch, [&](int64_t value) { bitmap->Insert(value); });
    }
    return PublishMembership(filters, std::move(bitmap), count, {});
  }

  bool TryScanMembership(JoinFilters* filters, const std::shared_ptr<BudgetResource>& resource,
                         QueryState& query) {
    // Retry a failed direct build only when extraction found a wider range.
    // The corrected bitmap can fit a budget too small for a lookup index.
    const auto range = integer_.range();
    if (range.low == attempted_range_.low && range.high == attempted_range_.high) return false;
    auto bitmap = MakeMembershipBitmap(filters, resource, query, false);
    if (!bitmap) return false;
    const auto values = integer_.Values(0);
    for (size_t start = 0; start < values.size(); start += 32768) {
      if (query.IsTerminal()) return false;
      for (auto key : values.subspan(start, std::min<size_t>(32768, values.size() - start))) bitmap->Insert(key);
    }
    return PublishMembership(*filters, std::move(bitmap));
  }

  // The same test for a large build: the contexts clear and fill the bitmap
  // as RunFilterZero and RunFilterInsert tasks, and FinishScanMembership
  // settles it. Returns the task counts, or nothing when the join needs its
  // index.
  std::optional<std::pair<size_t, size_t>> PrepareScanMembership(JoinFilters* filters,
      const std::shared_ptr<BudgetResource>& resource, size_t contexts, QueryState& query,
      bool from_batches) {
    auto bitmap = MakeMembershipBitmap(filters, resource, query, true, from_batches);
    if (!bitmap) return {};
    if (from_batches) attempted_range_ = {bitmap->low, bitmap->high};
    parallel_filters_.clear();
    filter_zero_tasks_.clear();
    filter_insert_tasks_.clear();
    parallel_filters_.push_back(ParallelFilter{0, 0, bitmap, false});
    AddFilterTasks(0, *bitmap, from_batches ? rows_.size() : integer_.Values(0).size(), contexts);
    filter_insert_distinct_.assign(filter_insert_tasks_.size(), 0);
    return std::pair{filter_zero_tasks_.size(), filter_insert_tasks_.size()};
  }

  bool FinishScanMembership(JoinFilters& filters) {
    auto bitmap = std::move(parallel_filters_.front().filter);
    uint64_t distinct = 0;
    for (const auto added : filter_insert_distinct_) distinct += added;
    bitmap->AddDistinct(distinct);
    parallel_filters_.clear();
    filter_zero_tasks_.clear();
    filter_insert_tasks_.clear();
    filter_insert_distinct_.clear();
    return PublishMembership(filters, std::move(bitmap));
  }

  // Passes each value of a build key to `consume`, some of them more than once. Leaves out rows with a null
  // in any key. Stops early if the query is over.
  template <class F>
  void VisitKey(size_t key, const QueryState& query, F consume) const {
    const auto column = plan_.right_keys[key];
    const auto type = plan_.right.plan->schema.fields[column].type;
    if (integer_.enabled) {
      auto values = integer_.Values(key);
      while (!values.empty() && !query.IsTerminal()) {
        const auto chunk = values.first(std::min<size_t>(values.size(), 32768));
        for (auto value : chunk) consume(value);
        values = values.subspan(chunk.size());
      }
      return;
    }
    // Each chain starts with a complete, non-null composite key.
    size_t i = 0;
    for (const auto& chain : chains_) {
      if ((i++ % 32768) == 0 && query.IsTerminal()) return;
      const auto& row = rows_[chain.first];
      const auto& col = key_columns_.empty() ? Columns(batches_[row.batch])[column] :
          key_columns_[size_t(row.batch) * plan_.right_keys.size() + key];
      consume(static_cast<int64_t>(KeyValue(type, col, row.offset)));
    }
  }

  KeyRange FindRange(size_t key, const QueryState& query) const {
    if (integer_.enabled && !key) return integer_.range();
    KeyRange range;
    VisitKey(key, query, [&](int64_t v) { range.Include(v); });
    return range;
  }

  // Returns false if the query is over.
  bool TellSource(const JoinBounds& bounds, const QueryState& query) const {
    for (const auto& [key, entry] : bounds.keys) {
      const auto range = FindRange(key, query);
      if (query.IsTerminal()) return false;
      if (range.low > range.high) bounds.source->no_rows = true;
      bounds.source->keys[entry].low = range.low;
      bounds.source->keys[entry].high = range.high;
    }
    return true;
  }

  // A few texts are a list, and of more only the least and the greatest count. Nothing for a large table, where it takes longer and seldom
  // excludes anything, or for long texts, which nobody accounts for here. Reads each of them, so not under a lock.
  void TellTexts(JoinTextKeys& to) const {
    constexpr size_t kMostRows = 32768, kMostTexts = 64, kLongest = 256;
    // Whoever reads this drops all rows with other texts. So it has to know every one of them, also if the store has only the keys.
    const auto stored = key_columns_.empty() ? batches_.size() : key_columns_.size() / plan_.right_keys.size();
    if (rows_.size() > kMostRows || stored != rows_.batches()) return;
    for (auto& key : to.keys) {
      std::vector<std::string_view> texts;  // In their order, as long as there are few.
      std::string_view least, greatest;
      bool any = false, few = true, fits = true;
      for (size_t batch = 0; batch < stored; ++batch) {
        const auto& col = BuildKey(batch, key.key);
        for (uint64_t row = 0; row < rows_.count(batch); ++row) {
          if (!Valid(col, row)) continue;
          const auto text = KeyText(col, row);
          if (!std::exchange(any, true)) least = greatest = text;
          else if (text < least) least = text;
          else if (text > greatest) greatest = text;
          fits &= text.size() <= kLongest;
          if (!few) continue;
          const auto at = std::ranges::lower_bound(texts, text);
          if (at != texts.end() && *at == text) continue;
          few = texts.size() < kMostTexts;
          if (few) texts.insert(at, text);
        }
      }
      if (!fits) continue;
      auto column = std::make_shared<BoundExpr>();
      column->op = Op::Column;
      column->type = key.type;
      column->column = key.source_column;
      auto condition = std::make_shared<BoundExpr>();
      condition->type = Type::Boolean;
      condition->left = std::move(column);
      if (few) {  // Or none: then no row has a partner.
        auto list = std::make_shared<InList>();
        list->strings.assign(texts.begin(), texts.end());
        condition->op = Op::IsIn;
        condition->membership = std::move(list);
      } else {
        const auto literal = [&](std::string_view text) {
          auto value = std::make_shared<BoundExpr>();
          value->op = Op::Literal;
          value->type = key.type;
          value->text = text;
          return value;
        };
        condition->op = Op::Between;
        condition->right = literal(least);
        condition->otherwise = literal(greatest);
      }
      key.condition = std::move(condition);
    }
  }

  void MakeFilters(JoinFilters& filters, const std::shared_ptr<BudgetResource>& resource,
                   QueryState& query, Lookup& scratch) const {
    // Divide the optional bitmap allowance across keys. Larger ranges use
    // bounded Bloom storage. Descriptor and bitmap allocations charge the query.
    for (auto& binding : filters.keys) {
      const auto key = binding.key;
      const auto range = FindRange(key, query);
      if (query.IsTerminal()) return;
      const auto count = integer_.enabled ? integer_.KeyCount() : chains_.size();
      // Bounds still prune outlying groups when the sampled keys all match.
      const bool range_only = integer_.FullRange() ||
          integer_.SampleMatches(*filters.scan, binding.source_column, scratch);
      const bool prefer_exact = integer_.ordered() || (!range_only && PreferExact(*filters.scan, range));
      const auto cap = range_only ? 0 : FilterCapacity(count, range, prefer_exact, filters.keys.size(), query);
      auto filter = std::allocate_shared<RuntimeFilter>(ResourceAllocator<RuntimeFilter>(resource),
          range.low, range.high, count, cap, resource.get(), prefer_exact);
      if (!filter->words().empty()) VisitKey(key, query, [&](int64_t v) { filter->Insert(v); });
      if (integer_.enabled && !range_only) filter->SetPruningKeys(integer_.Values(key));
      // A sparse first key already avoids hydrating most rows. Keep a
      // nearly complete secondary key in the payload until those rows survive.
      if (&binding != &filters.keys.front() && filters.keys.front().filter->sparse_exact())
        filter->KeepBoundsIfNearlyFull();
      binding.filter = std::move(filter);
      if (query.IsTerminal()) return;
    }
  }

  bool CanParallelMakeFilters(size_t contexts) const {
    return integer_.enabled && contexts > 1 && integer_.Values(0).size() >= 65536;
  }

  std::pair<size_t, size_t> PrepareParallelFilters(JoinFilters& filters,
      const std::shared_ptr<BudgetResource>& resource, size_t contexts,
      QueryState& query, Lookup& scratch) {
    parallel_filters_.clear();
    filter_zero_tasks_.clear();
    filter_insert_tasks_.clear();
    filter_insert_distinct_.clear();
    parallel_filters_.reserve(filters.keys.size());
    for (size_t b = 0; b < filters.keys.size(); ++b) {
      const auto& binding = filters.keys[b];
      const auto key = binding.key;
      const auto values = integer_.Values(key);
      KeyRange range;
      if (key == 0) range = integer_.range();
      else if (integer_.has_second_range()) range = integer_.second_range();
      else {
        for (size_t i = 0; i < values.size(); ++i) {
          if ((i % 32768) == 0 && query.IsTerminal()) return {0, 0};
          range.Include(values[i]);
        }
      }
      if (query.IsTerminal()) return {0, 0};
      const auto count = integer_.KeyCount();
      const bool range_only = integer_.FullRange() ||
          integer_.SampleMatches(*filters.scan, binding.source_column, scratch);
      const bool prefer_exact = integer_.ordered() || (!range_only && PreferExact(*filters.scan, range));
      const auto cap = range_only ? 0 : FilterCapacity(count, range, prefer_exact, filters.keys.size(), query);
      auto filter = std::allocate_shared<RuntimeFilter>(ResourceAllocator<RuntimeFilter>(resource),
          range.low, range.high, count, cap, resource.get(), prefer_exact, true);
      const size_t pf_idx = parallel_filters_.size();
      parallel_filters_.push_back(ParallelFilter{b, key, filter, range_only});
      AddFilterTasks(pf_idx, *filter, values.size(), contexts);
    }
    filter_insert_distinct_.assign(filter_insert_tasks_.size(), 0);
    return {filter_zero_tasks_.size(), filter_insert_tasks_.size()};
  }

  // Splits clearing a filter's words and inserting `keys` keys between the
  // contexts. A small bitmap is cleared at once.
  void AddFilterTasks(size_t pf_index, RuntimeFilter& filter, size_t keys, size_t contexts) {
    const size_t words = filter.words().size();
    if (!words) return;
    if (words < 8192) {
      filter.ClearRange(0, words);
    } else {
      const size_t zero_parts = std::min<size_t>({contexts, words / 4096});
      for (size_t p = 0; p < zero_parts; ++p) {
        const size_t lo = words * p / zero_parts;
        const size_t hi = words * (p + 1) / zero_parts;
        if (lo < hi) filter_zero_tasks_.push_back({&filter, lo, hi});
      }
    }
    const size_t ins_parts = std::max<size_t>(1, std::min<size_t>({contexts, keys / 32768}));
    for (size_t p = 0; p < ins_parts; ++p) {
      const size_t lo = keys * p / ins_parts;
      const size_t hi = keys * (p + 1) / ins_parts;
      if (lo < hi) filter_insert_tasks_.push_back({pf_index, lo, hi});
    }
  }

  void RunFilterZero(size_t task) {
    const auto& t = filter_zero_tasks_[task];
    t.filter->ClearRange(t.begin, t.end);
  }

  void RunFilterInsert(size_t task, QueryState& query) {
    const auto& t = filter_insert_tasks_[task];
    auto& pf = parallel_filters_[t.pf_index];
    const auto values = integer_.Values(pf.key);
    uint64_t added = 0;
    if (values.empty()) {
      std::array<int64_t, kLookup> keys;
      const auto key = plan_.right_keys[pf.key];
      const auto type = plan_.right.plan->schema.fields[key].type;
      for (size_t pos = t.key_begin; pos < t.key_end;) {
        if (query.IsTerminal()) return;
        const auto row = rows_[pos];
        const auto& batch = batches_[row.batch];
        const auto n = static_cast<size_t>(std::min<uint64_t>({kLookup, t.key_end - pos, batch.num_rows() - row.offset}));
        LoadKey(Columns(batch)[key], type, row.offset, n, keys.data());
        added += pf.filter->InsertRangeAtomic(std::span(keys).first(n));
        pos += n;
      }
      filter_insert_distinct_[task] = added;
      return;
    }
    for (size_t pos = t.key_begin; pos < t.key_end; pos += 32768) {
      if (query.IsTerminal()) return;
      const size_t n = std::min<size_t>(32768, t.key_end - pos);
      added += pf.filter->InsertRangeAtomic(values.subspan(pos, n));
    }
    filter_insert_distinct_[task] = added;
  }

  void FinishParallelFilters(JoinFilters& filters) {
    for (size_t i = 0; i < filter_insert_tasks_.size(); ++i)
      parallel_filters_[filter_insert_tasks_[i].pf_index].distinct += filter_insert_distinct_[i];
    for (auto& pf : parallel_filters_) {
      pf.filter->AddDistinct(pf.distinct);
      if (!pf.range_only) pf.filter->SetPruningKeys(integer_.Values(pf.key));
      if (pf.binding_index > 0 && filters.keys.front().filter->sparse_exact())
        pf.filter->KeepBoundsIfNearlyFull();
      filters.keys[pf.binding_index].filter = std::move(pf.filter);
    }
    parallel_filters_.clear();
    filter_zero_tasks_.clear();
    filter_insert_tasks_.clear();
    filter_insert_distinct_.clear();
  }

  // Whether the keys are single integers. Then the index can take far less than usual.
  bool SingleInteger() const { return integer_.enabled && plan_.right_keys.size() == 1; }
  // What the index of so many rows takes, with its largest arrays beside the ones before. Most keys take about kIndexRow bytes
  // for a row. Single integers without a null are known better, above all if they lie so close together in `range` that each
  // value has a slot.
  static constexpr uint64_t kIndexRow = 56;
  uint64_t IndexBytes(uint64_t rows, size_t contexts, bool nulls, const KeyRange* range) const {
    if (keyless_) return 0;
    if (!SingleInteger() || nulls || !rows) return rows * kIndexRow;
    if (range && Int128(range->high) - range->low < Int128(rows) * 2) return SlotBytes(rows, *range);
    // A table for each part, and beside it a list of the keys that grows with it.
    const uint64_t parts = std::min<uint64_t>({contexts, 8, (rows + 32767) / 32768}), each = (rows + parts - 1) / parts;
    const auto [list, before] = FillVector(each);
    return std::min(rows * kIndexRow, KeyBytes(rows) + parts * (index_.GrowthBytes(each) + (list + before) * sizeof(Chain)));
  }

  // The same with a slot for each value from the first to the last one. More rows can only make that larger.
  uint64_t SlotBytes(uint64_t rows, const KeyRange& range) const {
    const auto slots = std::min<Int128>(Int128(range.high) - range.low + 1, Int128(1) << 60);
    return KeyBytes(rows) + static_cast<uint64_t>(slots) * sizeof(uint32_t);
  }
  uint64_t KeyBytes(uint64_t rows) const {
    return rows * (integer_.membership() ? sizeof(int64_t) : sizeof(int64_t) + sizeof(uint32_t));
  }

  bool CanDeferIntegerKeys() const { return integer_.enabled && !integer_.membership(); }
  bool staged() const { return staged_; }
  size_t PrepareExtract(size_t contexts, QueryState& query) {
    if (HasHashedKeys()) return PreparePartitions(contexts, query);
    return integer_.PrepareExtract(batches_, plan_.right_keys, rows_, contexts, query);
  }
  void Extract(size_t task, Lookup& s, QueryState& query) {
    if (partitioned_) TryPartitioned([&] { SortKeys(task, s, query); });
    else integer_.Extract(task, batches_, plan_.right_keys, rows_, s, query);
  }
  void FinishExtract() {
    if (partitioned_) DropFailedPartitions();
    else integer_.FinishExtract();
  }
  static constexpr size_t kMaxBuildDictRows = 65536;

  void FinishBuild(const std::shared_ptr<QueryBudget>& budget = {}, uint64_t coded_mask = 0,
                   std::optional<uint64_t> probe_rows = std::nullopt, size_t contexts = 1) {
    integer_.FinishBuild(next_);
    if (budget && !integer_.enabled) index_.loosen(RoomForTables(*budget->state(), probe_rows.value_or(0), index_.num_inserted()));
    if (!keyless_ && !integer_.enabled && !next_.empty() && !has_duplicates_) next_.Release();
    if (!budget || !coded_mask || !rows_.size() || rows_.size() > kMaxBuildDictRows || KeysOnly() || batches_.empty())
      return;
    // Each grouping worker allocates a per-entry table of `rows_.size()` entries; skip
    // when the known probe side does not have enough rows per worker to amortize it.
    if (probe_rows && *probe_rows < uint64_t{rows_.size()} * std::max<uint64_t>(2, uint64_t{contexts} * 2)) return;
    const auto nleft = RightOnly(plan_.type) ? 0 : plan_.left.plan->schema.fields.size();
    const auto& right_fields = plan_.right.plan->schema.fields;
    const auto ncols = std::min<size_t>(64, plan_.schema.fields.size());
    for (size_t out = 0; out < ncols; ++out) {
      if ((coded_mask & (uint64_t{1} << out)) == 0) continue;
      const size_t src = plan_.output_columns.empty() ? out : plan_.output_columns[out];
      if (src < nleft) continue;
      const size_t c = src - nleft;
      if (c >= right_fields.size() || !right_fields[c].type.has_byte_offsets()) continue;
      if (build_dicts_.empty()) build_dicts_.resize(right_fields.size());
      if (build_dicts_[c]) continue;
      try {
        Column dict_col;
        if (batches_.size() == 1 && Columns(batches_[0])[c].offset == 0 && !Dictionary(Columns(batches_[0])[c])) {
          dict_col = Columns(batches_[0])[c];
        } else {
          const uint32_t col_idx = static_cast<uint32_t>(c);
          const uint64_t bytes = AllBytes(std::span<const uint32_t>(&col_idx, 1));
          if (bytes > budget->state()->Room() / 16) continue;
          dict_col = MakeStrings(budget, rows_.size(), right_fields[c].type.offset_width(), [&](size_t r) {
            const auto ref = rows_[static_cast<uint32_t>(r)];
            return StringColumnView(Columns(batches_[ref.batch])[c]).Get(ref.offset);
          });
        }
        auto dict = NestedColumns::MakeDictionary(budget, right_fields[c].type, rows_.size(), std::move(dict_col));
        if (dict->dictionary_identity) dict->dictionary_identity->offsets_valid.store(true, std::memory_order_release);
        build_dicts_[c] = std::move(dict);
      } catch (const EngineError& error) {
        if (error.code() != ErrorCode::ResourceLimit) throw;
      }
    }
  }

  std::shared_ptr<const NestedColumns> BuildDict(size_t c) const {
    return c < build_dicts_.size() ? build_dicts_[c] : nullptr;
  }

  uint64_t ActiveCodedMask(uint64_t coded_mask) const {
    if (!coded_mask || build_dicts_.empty()) return 0;
    const auto nleft = RightOnly(plan_.type) ? 0 : plan_.left.plan->schema.fields.size();
    const auto ncols = std::min<size_t>(64, plan_.schema.fields.size());
    uint64_t active = 0;
    for (size_t out = 0; out < ncols; ++out) {
      const uint64_t bit = uint64_t{1} << out;
      if ((coded_mask & bit) == 0) continue;
      const size_t src = plan_.output_columns.empty() ? out : plan_.output_columns[out];
      if (src >= nleft && BuildDict(src - nleft)) active |= bit;
    }
    return active;
  }

  size_t Prepare(size_t contexts, const JoinFilters* filters, std::optional<uint64_t> probe_rows, QueryState& query) {
    if (partitioned_) return partitioned_->parts();
    const auto partitions = integer_.Prepare(contexts, filters, probe_rows, query, next_);
    if (partitions && integer_.needs_partition_links()) next_.resize(rows_.size(), missing);
    return partitions;
  }
  void Build(size_t partition, Lookup& s, QueryState& query) {
    if (!partitioned_) return integer_.Build(partition, s, next_, query);
    TryPartitioned([&] {
      partitioned_->Build(partition, s, KeysOnly() ? nullptr : next_.data(),
                          [&](uint32_t a, uint32_t b) { return SameKeys(rows_[a], rows_[b]); },
                          [&] { return query.IsTerminal(); });
    });
  }
  // The number of tasks that put the tables of all parts into one. None if one thread has to insert the rows.
  size_t PrepareMerge() {
    if (partitioned_)
      TryPartitioned([&] { partitioned_->BeginMerge(index_, chains_, RoomForTables(*budget_state_, KnownRows(*plan_.left.input), rows_.size())); });
    DropFailedPartitions();
    return partitioned_ ? partitioned_->parts() : 0;
  }
  void Merge(size_t partition) {
    TryPartitioned([&] { partitioned_->Merge(partition, index_, chains_); });
  }
  void FinishMerge() {
    DropFailedPartitions();
    if (!partitioned_) return;
    has_duplicates_ |= partitioned_->HasDuplicates();
    partitioned_->FinishMerge(index_);
    partitioned_.reset();
    staged_ = false;
  }

  size_t row_count() const { return rows_.size(); }
  // Of a join without keys, which keeps all columns.
  std::span<const Column> FirstRow() const { return Columns(batches_.front()); }
  // Whether any row came in, also one of which only the key is kept.
  bool received_rows() const { return received_rows_; }
  size_t batch_count() const { return rows_.batches(); }
  Row RowOf(uint32_t id) const { return rows_[id]; }
  const Batch& BatchAt(uint32_t batch) const { return batches_[batch]; }
  std::span<const Batch> batches() const { return batches_; }

  // How much memory the query gets back with the build rows, without what is in the resource of the join.
  uint64_t OwnedBytes(const QueryBudget& budget) const {
    uint64_t bytes = 0;
    for (const auto& batch : batches_) bytes += detail::OwnedBytes(batch, budget);
    for (const auto& column : key_columns_) bytes += detail::OwnedBytes(column, budget);
    for (const auto& dict : build_dicts_)
      if (dict) for (const auto& column : dict->columns) bytes += detail::OwnedBytes(column, budget);
    return bytes;
  }

  // The bytes of these columns in all build rows.
  uint64_t AllBytes(std::span<const uint32_t> columns) const {
    uint64_t bytes = 0;
    if (!columns.empty())
      for (const auto& batch : batches_) bytes += BatchBytes(batch, columns, 0, batch.num_rows());
    return bytes;
  }

  // The end of a run of build rows from `begin`, with at most `most` rows and
  // at most `bytes` bytes unless it is a single row. Each row counts these
  // columns and `extra` bytes. `used` receives the bytes of the run.
  size_t FitRows(size_t begin, size_t most, uint64_t bytes, std::span<const uint32_t> columns, uint64_t extra,
                 uint64_t& used) const {
    const auto stop = std::min<size_t>(rows_.size(), begin + most);
    auto end = begin;
    used = 0;
    while (end < stop) {
      const auto ref = rows_[static_cast<uint32_t>(end)];
      const auto& batch = batches_[ref.batch];
      const auto size = [&](uint64_t count) {
        return used + count * extra + BatchBytes(batch, columns, ref.offset, count);
      };
      const auto whole = std::min<uint64_t>(stop - end, batch.num_rows() - ref.offset);
      auto count = LongestFit(whole, bytes, size);
      if (end == begin) count = std::max<uint64_t>(count, 1);
      used = size(count);
      end += count;
      if (count < whole || used >= bytes) break;
    }
    return end;
  }

  // Whether a build row takes at least half the bytes of its build batch, in
  // these columns.
  bool FillsBatch(size_t row, std::span<const uint32_t> columns) const {
    const auto ref = rows_[static_cast<uint32_t>(row)];
    const auto& batch = batches_[ref.batch];
    return BatchBytes(batch, columns, ref.offset, 1) >= BatchBytes(batch, columns, 0, batch.num_rows()) / 2;
  }

  static uint32_t RightId(const Pair& pair) noexcept { return pair.right; }
  static uint32_t RightId(uint32_t right) noexcept { return right; }

  // The bytes of these columns in the build rows of `items`. A row without one gets nulls.
  template <class Item>
  uint64_t PairBytes(std::span<const Item> items, std::span<const uint32_t> columns) const {
    const auto& fields = plan_.right.plan->schema.fields;
    uint64_t bytes = 0;
    for (auto c : columns) {
      const auto& type = fields[c].type;
      if (type.has_byte_offsets()) {
        const auto width = type.offset_width();
        bytes += items.size() * (1 + width);
        for (const auto& item : items) {
          const auto right = RightId(item);
          if (right == missing) continue;
          const auto ref = rows_[right];
          const auto& col = views_[size_t(ref.batch) * fields.size() + c];
          const auto row = col.offset + ref.offset;
          bytes += StringOffset(col.offsets, row + 1, width) - StringOffset(col.offsets, row, width);
        }
        continue;
      }
      const auto null = NullBytes(type);
      for (const auto& item : items) {
        const auto right = RightId(item);
        if (right == missing) {
          bytes += null;
          continue;
        }
        const auto ref = rows_[right];
        bytes += ColumnRangeBytes(type, Columns(batches_[ref.batch])[c], ref.offset, 1);
      }
    }
    return bytes;
  }

  // The build rows in [begin, end) that `matched` selects, as one batch. The
  // range may cross retained build batches, so the output does not depend on
  // how the build arrived. With `borrow` the range is one row, and the batch
  // refers to the build batch instead of holding a copy.
  template <class MatchedFn>
  std::optional<Batch> GatherBuildRange(const std::shared_ptr<QueryBudget>& budget, BudgetResource& resource,
      MatchedFn&& matched, bool keep_matched, size_t begin, size_t end, std::pmr::vector<Pair>& pairs,
      const QueryState& query, bool borrow = false, uint64_t coded_mask = 0, uint64_t counted_mask = 0) const {
    pairs.clear();
    for (auto row = begin; row < end; ++row)
      if (matched(row) == keep_matched) pairs.push_back({0, static_cast<uint32_t>(row)});
    if (pairs.empty()) return {};
    std::pmr::vector<Column> columns(&resource);
    std::pmr::vector<uint32_t> offsets(pairs.size(), &resource);
    const auto& fields = plan_.schema.fields;
    columns.reserve(fields.size());
    const auto nleft = RightOnly(plan_.type) ? 0 : plan_.left.plan->schema.fields.size();
    auto source = [&](size_t out) { return plan_.output_columns.empty() ? out : plan_.output_columns[out]; };
    size_t out = 0;
    for (; out < fields.size() && source(out) < nleft; ++out)
      columns.push_back(NullColumn(budget, fields[out].type, pairs.size()));
    bool can_borrow = borrow;
    if (can_borrow && (coded_mask | counted_mask)) {
      for (size_t o = out; o < std::min<size_t>(64, fields.size()); ++o) {
        if ((coded_mask | counted_mask) & (uint64_t{1} << o)) {
          can_borrow = false;
          break;
        }
      }
    }
    if (can_borrow) {
      const auto row = rows_[pairs.front().right];
      for (; out < fields.size(); ++out) {
        columns.push_back(Columns(batches_[row.batch])[source(out) - nleft]);
        columns.back().offset += row.offset;
      }
      return MakeSinkBatch(budget, plan_.schema, 1, columns);
    }
    GatherBuildColumns(budget, plan_.schema, std::span<const Pair>(pairs), out,
                       [&](size_t o) { return source(o) - nleft; }, offsets, columns, &query,
                       UINT64_MAX, false, coded_mask, counted_mask);
    return MakeSinkBatch(budget, plan_.schema, pairs.size(), columns);
  }

  // Whether no build row has another one with the same key.
  bool HasUniqueKeys() const { return !keyless_ && next_.empty() && !integer_.AdjacentDuplicates(); }
  // Whether the build side is a keyless single row (e.g. a scalar subquery) or empty keyless.
  bool IsSingleKeylessRow() const { return keyless_ && rows_.size() == 1; }
  bool IsEmptyKeyless() const { return keyless_ && rows_.size() == 0; }
  bool HasAtMostOnePartner() const { return HasUniqueKeys() || IsSingleKeylessRow(); }
  uint32_t Next(uint32_t row) const {
    if (keyless_) return row + 1 < rows_.size() ? row + 1 : missing;
    if (!next_.empty()) return next_[row];
    return integer_.AdjacentDuplicates() ? integer_.OrderedNext(row) : missing;
  }

  // Nothing if the bytes of its texts exceed `room`. That costs no extra work, since they are added up anyway.
  std::optional<Batch> Gather(const std::shared_ptr<QueryBudget>& budget, BudgetResource& resource,
                              const Schema& schema, const Batch& left, std::span<const Pair> pairs,
                              const QueryState& query, uint64_t room = UINT64_MAX,
                              uint64_t coded_mask = 0, uint64_t counted_mask = 0) const {
    const auto columns = GatherColumns(budget, resource, schema, left, pairs, query, room, false, coded_mask, counted_mask);
    return columns ? std::optional(MakeSinkBatch(budget, schema, pairs.size(), *columns)) : std::nullopt;
  }

  // Hands all left output columns of `left` through unchanged, see HandOnLeft, and gathers right columns for `right_rows`.
  // Returns nullopt if the texts exceed `room`.
  std::optional<Batch> GatherLeftPassThrough(const std::shared_ptr<QueryBudget>& budget, BudgetResource& resource,
                                             const Schema& schema, const Batch& left, std::span<const uint32_t> right_rows,
                                             const QueryState& query, uint64_t room = UINT64_MAX,
                                             uint64_t coded_mask = 0, uint64_t counted_mask = 0) const {
    std::pmr::vector<Column> columns(&resource);
    const auto nleft = plan_.left.plan->schema.fields.size();
    columns.reserve(schema.fields.size());
    const bool use_map = !plan_.output_columns.empty();
    auto source = [&](size_t out) { return use_map ? plan_.output_columns[out] : out; };
    size_t out = 0;
    for (; out < schema.fields.size() && source(out) < nleft; ++out)
      if (!HandOnLeft(budget, schema.fields[out], out, Columns(left)[source(out)], left.num_rows(), room, coded_mask, columns)) return {};
    if (out < schema.fields.size()) {
      std::pmr::vector<uint32_t> offsets(&resource);
      offsets.resize(right_rows.size());
      if (!GatherBuildColumns(budget, schema, right_rows, out, [&](size_t o) { return source(o) - nleft; },
                              offsets, columns, &query, room, false, coded_mask, counted_mask))
        return {};
    }
    return MakeSinkBatch(budget, schema, right_rows.size(), columns);
  }

  // Copies these rows of `left` and the build rows beside them, column by column. Returns nullopt if the texts have more bytes than `room`.
  std::optional<Batch> GatherMatches(const std::shared_ptr<QueryBudget>& budget, BudgetResource& resource, const Schema& schema, const Batch& left,
                                     std::span<const uint32_t> left_rows, std::span<const uint32_t> right_rows, const QueryState& query, uint64_t room,
                                     uint64_t coded_mask, uint64_t counted_mask) const {
    std::pmr::vector<Column> columns(&resource);
    const auto nleft = plan_.left.plan->schema.fields.size();
    columns.reserve(schema.fields.size());
    const auto source = [&](size_t out) { return plan_.output_columns.empty() ? out : plan_.output_columns[out]; };
    size_t out = 0;
    for (; out < schema.fields.size() && source(out) < nleft; ++out)
      if (!AddLeftRows(budget, schema.fields[out], out, Columns(left)[source(out)], left_rows, false, query, room, coded_mask, columns)) return {};
    std::pmr::vector<uint32_t> offsets(&resource);
    offsets.resize(right_rows.size());
    if (!GatherBuildColumns(budget, schema, right_rows, out, [&](size_t o) { return source(o) - nleft; }, offsets, columns, &query, room, false, coded_mask, counted_mask))
      return {};
    return MakeSinkBatch(budget, schema, right_rows.size(), columns);
  }

  // Hands all left output columns of `left` through unchanged and fills right columns from the single
  // keyless build row (or NULLs when the keyless build side is empty). Returns nullopt if right bytes exceed `room`.
  std::optional<Batch> GatherSingleRowPassThrough(const std::shared_ptr<QueryBudget>& budget, BudgetResource& resource,
                                                  const Schema& schema, const Batch& left,
                                                  const QueryState& query, uint64_t room = UINT64_MAX,
                                                  uint64_t coded_mask = 0, uint64_t counted_mask = 0) const {
    std::pmr::vector<Column> columns(&resource);
    const auto nleft = plan_.left.plan->schema.fields.size();
    const uint64_t count = left.num_rows();
    columns.reserve(schema.fields.size());
    const bool use_map = !plan_.output_columns.empty();
    auto source = [&](size_t out) { return use_map ? plan_.output_columns[out] : out; };
    size_t out = 0;
    for (; out < schema.fields.size() && source(out) < nleft; ++out)
      if (!HandOnLeft(budget, schema.fields[out], out, Columns(left)[source(out)], count, room, coded_mask, columns)) return {};
    for (; out < schema.fields.size(); ++out) {
      const auto& field = schema.fields[out];
      if (rows_.size() == 0) {
        columns.push_back(NullColumn(budget, field.type, count));
        continue;
      }
      const size_t c = source(out) - nleft;
      const uint64_t bit = out < 64 ? (uint64_t{1} << out) : 0;
      if (bit & coded_mask) {
        if (const auto dict = BuildDict(c)) {
          const auto& dict_col = dict->columns.front();
          const bool is_null = dict_col.validity.size() &&
                               !bits::GetBit(reinterpret_cast<const uint8_t*>(dict_col.validity.data()), 0);
          auto values = MutableBuffer::Allocate(budget, CheckedSize(count, sizeof(uint32_t)));
          if (values.size()) std::memset(values.data(), 0, values.size());
          Buffer validity;
          if (is_null && field.nullable) {
            auto valid_buf = MutableBuffer::Allocate(budget, (count + 7) / 8);
            if (valid_buf.size()) std::memset(valid_buf.data(), 0, valid_buf.size());
            validity = std::move(valid_buf).Freeze();
          }
          Column col(std::move(values).Freeze(), std::move(validity));
          col.children = dict;
          columns.push_back(std::move(col));
          continue;
        }
      }
      if (bit & counted_mask) {
        const auto ref = rows_[0];
        const bool is_null = !views_[size_t(ref.batch) * plan_.right.plan->schema.fields.size() + c].Valid(ref.offset);
        const uint8_t width = field.type.offset_width();
        auto offsets = MutableBuffer::Allocate(budget, CheckedSize(count + 1, width));
        std::memset(offsets.data(), 0, offsets.size());
        Buffer validity;
        if (is_null && field.nullable) {
          auto valid_buf = MutableBuffer::Allocate(budget, (count + 7) / 8);
          if (valid_buf.size()) std::memset(valid_buf.data(), 0, valid_buf.size());
          validity = std::move(valid_buf).Freeze();
        }
        columns.push_back({Buffer{}, std::move(validity), 0, 0, std::move(offsets).Freeze(), width});
        continue;
      }
      auto col = RepeatBuildColumn(budget, resource, field, c, count, query, room);
      if (!col) return {};
      columns.push_back(std::move(*col));
    }
    return MakeSinkBatch(budget, schema, count, columns);
  }

  // The columns of both sides that the filter of the join reads. The others stay empty, since a pair that the filter drops needs none of them.
  std::optional<std::pmr::vector<Column>> GatherTested(const std::shared_ptr<QueryBudget>& budget, BudgetResource& resource, const Batch& left,
                                                       std::span<const Pair> pairs, const QueryState& query, uint64_t room = UINT64_MAX) const {
    return GatherColumns(budget, resource, plan_.combined, left, pairs, query, room, true, 0, 0);
  }

 private:
  std::optional<std::pmr::vector<Column>> GatherColumns(const std::shared_ptr<QueryBudget>& budget, BudgetResource& resource,
                                                        const Schema& schema, const Batch& left, std::span<const Pair> pairs,
                                                        const QueryState& query, uint64_t room, bool tested,
                                                        uint64_t coded_mask = 0, uint64_t counted_mask = 0) const {
    std::pmr::vector<Column> columns(&resource);
    const auto nleft = plan_.left.plan->schema.fields.size();  // `left` can have a number too, see GraceJoin.
    columns.reserve(schema.fields.size());
    std::pmr::vector<uint32_t> offsets(&resource);
    offsets.resize(pairs.size());
    uint32_t apart = 0;  // a bit wherever the rows are no run
    for (uint32_t i = 0; i < pairs.size(); ++i) {
      offsets[i] = pairs[i].left;
      apart |= offsets[i] - pairs.front().left - i;
    }
    const bool consecutive = !apart;
    const bool use_map = !tested && !plan_.output_columns.empty();
    auto source = [&](size_t out) { return use_map ? plan_.output_columns[out] : out; };
    size_t out = 0;
    for (; out < schema.fields.size() && source(out) < nleft; ++out) {
      if (tested && !tested_[out]) {
        columns.emplace_back();
        continue;
      }
      if (!AddLeftRows(budget, schema.fields[out], out, Columns(left)[source(out)], offsets, consecutive, query, room, coded_mask, columns)) return {};
    }
    if (!GatherBuildColumns(budget, schema, pairs, out, [&](size_t o) { return source(o) - nleft; },
                            offsets, columns, &query, room, tested, coded_mask, counted_mask))
      return {};
    return columns;
  }

  // Copies these rows of the left column that is output column `out`, as codes if they come like that and the next step reads codes. False
  // if they are texts with more bytes than `room`.
  static bool AddLeftRows(const std::shared_ptr<QueryBudget>& budget, const Field& field, size_t out, const Column& col, std::span<const uint32_t> rows,
                          bool consecutive, const QueryState& query, uint64_t& room, uint64_t coded_mask, std::pmr::vector<Column>& columns) {
    if (out < 64 && (coded_mask & (uint64_t{1} << out)) && Dictionary(col)) {
      columns.push_back(GatherCodes(budget, col, rows, consecutive));
      return true;
    }
    columns.push_back(GatherRows(budget, field, col, rows, consecutive, &query, room));
    return TakeRoom(field.type, columns.back(), room);
  }

  // Hands on all `count` rows of the left column that is output column `out`, without a copy. But if they are texts as codes and the next
  // step does not read codes, it writes the texts out. False if these have more bytes than `room`.
  static bool HandOnLeft(const std::shared_ptr<QueryBudget>& budget, const Field& field, size_t out, const Column& col, uint64_t count,
                         uint64_t& room, uint64_t coded_mask, std::pmr::vector<Column>& columns) {
    if (!Dictionary(col) || (out < 64 && (coded_mask & (uint64_t{1} << out)))) {
      columns.push_back(col);
      return true;
    }
    const StringColumnView view(col);
    columns.push_back(MakeStrings(budget, count, field.type.offset_width(), [&](size_t i) { return view.Get(i); }, room));
    return TakeRoom(field.type, columns.back(), room);
  }

  // Subtracts the bytes of a new text column. False if it was not made because there are too many.
  static bool TakeRoom(const Type& type, const Column& col, uint64_t& room) {
    if (!type.has_byte_offsets() || Dictionary(col)) return true;
    if (!col.offsets.size()) return false;
    room -= col.values.size();
    return true;
  }

  // Join output stays private until the consumer projects its public result. A text column with more than `room` bytes
  // is not made, and has no offsets then.
  static Column GatherRows(const std::shared_ptr<QueryBudget>& budget, const Field& field, const Column& col,
                           std::span<const uint32_t> offsets, bool contiguous, const QueryState* query, uint64_t room) {
    if (field.type.is_nested()) return GatherNested(budget, field.type, col, offsets, query);
    if (Dictionary(col)) {
      const StringColumnView view(col);
      return MakeStrings(budget, offsets.size(), field.type.offset_width(),
                         [&](size_t i) { return view.Get(offsets[i]); }, room);
    }
    if (contiguous && !col.validity.size() && field.type != Type::Boolean) {
      if (field.type.has_byte_offsets()) {
        const auto first = col.offset + offsets.front();
        if (static_cast<uint64_t>(StringOffset(col, first + offsets.size()) - StringOffset(col, first)) > room) return {};
        return CopyStringRun(budget, col, offsets.front(), offsets.size());
      }
      const auto width = col.value_width ? col.value_width : ValueBitWidth(field.type) / 8;
      const auto* data = col.values.data() + (col.offset + offsets.front()) * width;
      return Column{Buffer::Copy(budget, {data, offsets.size() * width}), {}, 0, col.value_width};
    }
    if (field.type.has_byte_offsets()) return GatherStrings(budget, col, offsets, room);
    return GatherColumn(budget, field, col, offsets, true);
  }

  static std::optional<Column> RepeatColumnValue(const std::shared_ptr<QueryBudget>& budget, BudgetResource& resource,
                                                 const Type& type, const Column& src, uint64_t row, uint64_t count,
                                                 const QueryState& query, uint64_t& room) {
    const uint64_t src_row = src.offset + row;
    if (src.validity.size() && !bits::GetBit(reinterpret_cast<const uint8_t*>(src.validity.data()), src_row))
      return NullColumn(budget, type, count);
    if (type.has_list_offsets()) {
      const uint64_t first = static_cast<uint64_t>(StringOffset(src, src_row));
      const uint64_t last = static_cast<uint64_t>(StringOffset(src, src_row + 1));
      const uint64_t len = last - first;
      const uint8_t width = type.offset_width();
      const uint64_t most = width == 8 ? UINT64_MAX : uint64_t{INT32_MAX};
      if (len && count > most / len) return {};
      const uint64_t offset_bytes = static_cast<uint64_t>(count + 1) * width;
      if (offset_bytes > room) return {};
      if (len == 0) {
        room -= offset_bytes;
        auto offsets = MutableBuffer::Allocate(budget, static_cast<size_t>(offset_bytes));
        std::memset(offsets.data(), 0, offsets.size());
        const auto& child_type = type.fields().front().type;
        auto children = NestedColumns::Make(budget, type, 0, [&](size_t) {
          return NullColumn(budget, child_type, 0);
        });
        Column out{{}, {}, 0, 0, std::move(offsets).Freeze(), width};
        out.children = std::move(children);
        return out;
      }
      if (len == 1) {
        room -= offset_bytes;
        auto child = RepeatColumnValue(budget, resource, type.fields().front().type,
                                       src.children->columns[0], first, count, query, room);
        if (!child) return {};
        auto offsets = MutableBuffer::Allocate(budget, static_cast<size_t>(offset_bytes));
        auto fill_offsets = [&]<class Offset>() {
          auto* const dst = reinterpret_cast<Offset*>(offsets.data());
          for (uint64_t i = 0; i <= count; ++i) dst[i] = static_cast<Offset>(i);
        };
        if (width == 8) fill_offsets.template operator()<int64_t>();
        else fill_offsets.template operator()<int32_t>();
        auto children = NestedColumns::Make(budget, type, count, [&](size_t) { return std::move(*child); });
        Column out{{}, {}, 0, 0, std::move(offsets).Freeze(), width};
        out.children = std::move(children);
        return out;
      }
      const uint64_t one_bytes = ColumnRangeBytes(type, src, row, 1);
      if (one_bytes && count > room / one_bytes) return {};
      room -= count * one_bytes;
      std::pmr::vector<uint32_t> offsets(static_cast<size_t>(count), static_cast<uint32_t>(row), &resource);
      return GatherNested(budget, type, src, offsets, &query);
    }
    if (type.is_nested()) {
      std::vector<Column> fields;
      fields.reserve(type.fields().size());
      for (size_t i = 0; i < type.fields().size(); ++i) {
        auto child = RepeatColumnValue(budget, resource, type.fields()[i].type,
                                       src.children->columns[i], src_row, count, query, room);
        if (!child) return {};
        fields.push_back(std::move(*child));
      }
      Column out;
      out.children = NestedColumns::Make(budget, type, count, [&](size_t i) { return std::move(fields[i]); });
      return out;
    }
    if (type.has_byte_offsets()) {
      const auto sv = StringColumnView(src).Get(row);
      if (!sv) return NullColumn(budget, type, count);
      const uint8_t width = type.offset_width();
      const uint64_t len = sv->size();
      const uint64_t most = width == 8 ? UINT64_MAX : uint64_t{INT32_MAX};
      if (len && count > std::min(room, most) / len) return {};
      const uint64_t total = count * len;
      auto offsets = MutableBuffer::Allocate(budget, static_cast<size_t>(count + 1) * width);
      auto fill_offsets = [&]<class Offset>() {
        auto* const dst = reinterpret_cast<Offset*>(offsets.data());
        for (uint64_t i = 0; i <= count; ++i) dst[i] = static_cast<Offset>(i * len);
      };
      if (width == 8) fill_offsets.template operator()<int64_t>();
      else fill_offsets.template operator()<int32_t>();
      auto values = MutableBuffer::Allocate(budget, static_cast<size_t>(total));
      if (len) {
        auto* const dst = values.data();
        for (uint64_t i = 0; i < count; ++i) std::memcpy(dst + i * len, sv->data(), len);
      }
      room -= total;
      return Column{std::move(values).Freeze(), {}, 0, 0, std::move(offsets).Freeze(), width};
    }
    if (type == Type::Boolean) {
      const bool val = bits::GetBit(reinterpret_cast<const uint8_t*>(src.values.data()), src_row);
      auto values = MutableBuffer::Allocate(budget, static_cast<size_t>((count + 7) / 8));
      std::memset(values.data(), val ? 0xff : 0x00, values.size());
      return Column{std::move(values).Freeze(), {}, 0, 0};
    }
    const uint8_t narrow = src.value_width;
    const auto width = narrow ? narrow : ValueBitWidth(type) / 8;
    auto values = MutableBuffer::Allocate(budget, static_cast<size_t>(count) * width);
    const auto* const from = src.values.data() + src_row * width;
    auto fill_fixed = [&]<class T>() {
      T v;
      std::memcpy(&v, from, sizeof(T));
      std::fill_n(reinterpret_cast<T*>(values.data()), count, v);
    };
    if (width == 4) fill_fixed.template operator()<uint32_t>();
    else if (width == 8) fill_fixed.template operator()<uint64_t>();
    else if (width == 1) std::memset(values.data(), static_cast<unsigned char>(*from), static_cast<size_t>(count));
    else if (width == 2) fill_fixed.template operator()<uint16_t>();
    else {
      auto* const dst = values.data();
      for (uint64_t i = 0; i < count; ++i) std::memcpy(dst + i * width, from, width);
    }
    return Column{std::move(values).Freeze(), {}, 0, narrow};
  }

  std::optional<Column> RepeatBuildColumn(const std::shared_ptr<QueryBudget>& budget, BudgetResource& resource,
                                          const Field& field, size_t c, uint64_t count,
                                          const QueryState& query, uint64_t& room) const {
    const auto ref = rows_[0];
    return RepeatColumnValue(budget, resource, field.type, Columns(batches_[ref.batch])[c], ref.offset, count, query, room);
  }

  // The texts of build column `c`, or a column without offsets if they have more than `room` bytes. The rows of a large build
  // side lie far apart in memory, and so do the offsets and the bytes of a text. So this looks each text up once, and asks for
  // the memory of some rows before it reads any of them.
  template <class Offset, class Item>
  Column GatherBuildTexts(const std::shared_ptr<QueryBudget>& budget, std::span<const Item> pairs, size_t nright, size_t c,
                          uint64_t room) const {
    constexpr uint64_t most = std::numeric_limits<Offset>::max();
    BudgetResource resource(budget);
    std::pmr::vector<const std::byte*> texts(pairs.size(), &resource);
    auto offsets = MutableBuffer::Allocate(budget, (pairs.size() + 1) * sizeof(Offset));
    auto* const ends = reinterpret_cast<Offset*>(offsets.data());
    MutableBuffer validity;
    const auto mark_null = [&](size_t i) {
      if (!validity.size()) {
        validity = MutableBuffer::Allocate(budget, (pairs.size() + 7) / 8);
        std::memset(validity.data(), 0xff, validity.size());
      }
      swiss_util::ClearBit(reinterpret_cast<uint8_t*>(validity.data()), i);
    };
    uint64_t end = 0;
    ends[0] = 0;
    struct Place { const PayloadView* view; uint64_t row; };
    std::array<Place, 32> places{};
    for (size_t start = 0; start < pairs.size(); start += places.size()) {
      const auto count = std::min(places.size(), pairs.size() - start);
      for (size_t i = 0; i < count; ++i) {
        const auto id = RightId(pairs[start + i]);
        places[i].view = nullptr;
        if (id == missing) continue;
        const auto ref = rows_[id];
        const auto& view = views_[size_t(ref.batch) * nright + c];
        const auto row = view.offset + ref.offset;
        if (view.valid && !bits::GetBit(view.valid, row)) continue;
        places[i] = {&view, row};
        __builtin_prefetch(view.offsets + row * sizeof(Offset), 0, 1);
      }
      for (size_t i = 0; i < count; ++i) {
        const auto [view, row] = places[i];
        if (!view) {
          mark_null(start + i);
        } else {
          Offset bounds[2];
          std::memcpy(bounds, view->offsets + row * sizeof(Offset), sizeof(bounds));
          texts[start + i] = view->data + bounds[0];
          __builtin_prefetch(view->data + bounds[0], 0, 1);
          end += static_cast<uint64_t>(bounds[1] - bounds[0]);
        }
        ends[start + i + 1] = static_cast<Offset>(end);
      }
    }
    if (end > std::min(room, most)) {
      if (room <= most) return {};
      throw EngineError(ErrorCode::ResourceLimit, "byte data exceeds 32-bit offsets");
    }
    auto values = MutableBuffer::Allocate(budget, end);
    auto* const to = values.data();
    for (size_t i = 0; i < pairs.size(); ++i)
      if (const auto size = static_cast<size_t>(ends[i + 1] - ends[i])) std::memcpy(to + ends[i], texts[i], size);
    return {std::move(values).Freeze(), std::move(validity).Freeze(), 0, 0, std::move(offsets).Freeze(), sizeof(Offset)};
  }

  // The same if most rows have no partner. Those that have one are `partners`.
  template <class Offset, class Item>
  Column GatherFewTexts(const std::shared_ptr<QueryBudget>& budget, std::span<const Item> pairs, std::span<const uint32_t> partners,
                        size_t nright, size_t c, uint64_t room) const {
    constexpr uint64_t most = std::numeric_limits<Offset>::max();
    auto offsets = MutableBuffer::Allocate(budget, (pairs.size() + 1) * sizeof(Offset));
    auto* const ends = reinterpret_cast<Offset*>(offsets.data());
    auto validity = MutableBuffer::Allocate(budget, (pairs.size() + 7) / 8);
    auto* const valid = reinterpret_cast<uint8_t*>(validity.data());
    std::memset(valid, 0, validity.size());
    // Calls `each` with the row, the text and its size, for all rows with a text.
    const auto visit = [&](const auto& each) {
      for (const auto i : partners) {
        const auto ref = rows_[RightId(pairs[i])];
        const auto& view = views_[size_t(ref.batch) * nright + c];
        const auto row = view.offset + ref.offset;
        if (view.valid && !bits::GetBit(view.valid, row)) continue;
        Offset bounds[2];
        std::memcpy(bounds, view.offsets + row * sizeof(Offset), sizeof(bounds));
        each(i, view.data + bounds[0], static_cast<size_t>(bounds[1] - bounds[0]));
      }
    };
    uint64_t end = 0;
    size_t filled = 0;  // the rows before this one have their first byte
    visit([&](uint32_t i, const std::byte*, size_t size) {
      std::fill(ends + filled, ends + i + 1, static_cast<Offset>(end));
      filled = i + 1;
      end += size;
      bits::SetBitTo(valid, i, true);
    });
    if (end > std::min(room, most)) {
      if (room <= most) return {};
      throw EngineError(ErrorCode::ResourceLimit, "byte data exceeds 32-bit offsets");
    }
    std::fill(ends + filled, ends + pairs.size() + 1, static_cast<Offset>(end));
    auto values = MutableBuffer::Allocate(budget, end);
    visit([&](uint32_t i, const std::byte* text, size_t size) { if (size) std::memcpy(values.data() + ends[i], text, size); });
    return {std::move(values).Freeze(), std::move(validity).Freeze(), 0, 0, std::move(offsets).Freeze(), sizeof(Offset)};
  }

  // The values of 4 or 8 bytes in `rows` of one build batch, and null where that is `missing`.
  static Column GatherWithNulls(const std::shared_ptr<QueryBudget>& budget, const Field& field, const PayloadView& view,
                                std::span<const uint32_t> rows) {
    auto values = MutableBuffer::Allocate(budget, rows.size() * (ValueBitWidth(field.type) / 8));
    auto validity = MutableBuffer::Allocate(budget, (rows.size() + 7) / 8);
    auto* const valid = validity.data();
    const auto gather = [&]<class T>() {
      auto* const to = values.data();
      const auto* const from = view.data + view.offset * sizeof(T);
      for (size_t begin = 0; begin < rows.size(); begin += 64) {
        const auto n = std::min<size_t>(64, rows.size() - begin);
        uint64_t word = 0;
        for (size_t i = 0; i < n; ++i) {
          const auto row = rows[begin + i];
          // Reads the first row in place of none, so that nothing here depends on what is hard to foresee.
          const bool present = row != missing && (!view.valid || bits::GetBit(view.valid, view.offset + row));
          const T value = swiss_util::SafeLoadAs<T>(from + size_t(present ? row : 0) * sizeof(T)) & (present ? ~T{0} : T{0});
          std::memcpy(to + (begin + i) * sizeof(T), &value, sizeof(T));
          word |= uint64_t{present} << i;
        }
        std::memcpy(valid + begin / 8, &word, (n + 7) / 8);
      }
    };
    if (ValueBitWidth(field.type) == 64) gather.template operator()<uint64_t>();
    else gather.template operator()<uint32_t>();
    return {std::move(values).Freeze(), field.nullable ? std::move(validity).Freeze() : Buffer()};
  }

  // Emits build row numbers as 4-byte dictionary codes pointing into `dict`.
  // Both unmatched left rows (`missing`) and NULL entries in the build column
  // are folded into the code column's validity bitmap.
  template <class Item>
  static Column GatherCodedColumn(const std::shared_ptr<QueryBudget>& budget, const Field& field,
                                  std::span<const Item> pairs, const std::shared_ptr<const NestedColumns>& dict,
                                  bool all_matched) {
    const size_t n = pairs.size();
    auto values = MutableBuffer::Allocate(budget, CheckedSize(n, sizeof(uint32_t)));
    auto* const out = reinterpret_cast<uint32_t*>(values.data());
    const auto& dict_col = dict->columns.front();
    const auto* const dict_valid = dict_col.validity.size()
        ? reinterpret_cast<const uint8_t*>(dict_col.validity.data()) : nullptr;
    Buffer validity;
    if (all_matched && !dict_valid) {
      if constexpr (std::is_same_v<Item, uint32_t>) {
        if (n) std::memcpy(out, pairs.data(), n * sizeof(uint32_t));
      } else {
        for (size_t i = 0; i < n; ++i) out[i] = RightId(pairs[i]);
      }
    } else {
      auto valid_buf = MutableBuffer::Allocate(budget, (n + 7) / 8);
      auto* const valid_bytes = valid_buf.data();
      bool any_null = false;
      for (size_t begin = 0; begin < n; begin += 64) {
        const size_t len = std::min<size_t>(64, n - begin);
        uint64_t word = 0;
        for (size_t i = 0; i < len; ++i) {
          const uint32_t id = RightId(pairs[begin + i]);
          const bool ok = id != missing && (!dict_valid || bits::GetBit(dict_valid, id));
          out[begin + i] = ok ? id : 0;
          word |= uint64_t{ok} << i;
        }
        const uint64_t full = len == 64 ? ~uint64_t{0} : ((uint64_t{1} << len) - 1);
        any_null |= (word != full);
        std::memcpy(valid_bytes + begin / 8, &word, (len + 7) / 8);
      }
      if (any_null && field.nullable) validity = std::move(valid_buf).Freeze();
    }
    Column col(std::move(values).Freeze(), std::move(validity));
    col.children = dict;
    return col;
  }

  // Emits empty texts with exact validity for a build text column that the consumer only counts.
  template <class Item>
  Column GatherCountedColumn(const std::shared_ptr<QueryBudget>& budget, const Field& field,
                             std::span<const Item> pairs, size_t nright, size_t c, bool all_matched,
                             bool same_batch, uint32_t first_batch) const {
    const size_t n = pairs.size();
    const uint8_t width = field.type.offset_width();
    auto offset_buf = MutableBuffer::Allocate(budget, CheckedSize(n + 1, width));
    std::memset(offset_buf.data(), 0, offset_buf.size());
    Buffer validity;
    const auto* same_valid = same_batch ? views_[size_t(first_batch) * nright + c].valid : nullptr;
    const uint64_t same_off = same_batch ? views_[size_t(first_batch) * nright + c].offset : 0;
    const uint32_t start = same_batch ? rows_.start(first_batch) : 0;
    if (field.nullable && (!all_matched || !same_batch || same_valid)) {
      auto valid_buf = MutableBuffer::Allocate(budget, (n + 7) / 8);
      auto* const valid_bytes = valid_buf.data();
      bool any_null = false;
      for (size_t begin = 0; begin < n; begin += 64) {
        const size_t len = std::min<size_t>(64, n - begin);
        uint64_t word = 0;
        if (same_batch) {
          for (size_t i = 0; i < len; ++i) {
            const uint32_t id = RightId(pairs[begin + i]);
            const bool ok = id != missing && (!same_valid || bits::GetBit(same_valid, same_off + (id - start)));
            word |= uint64_t{ok} << i;
          }
        } else {
          for (size_t i = 0; i < len; ++i) {
            const uint32_t id = RightId(pairs[begin + i]);
            bool ok = false;
            if (id != missing) {
              const auto ref = rows_[id];
              ok = views_[size_t(ref.batch) * nright + c].Valid(ref.offset);
            }
            word |= uint64_t{ok} << i;
          }
        }
        const uint64_t full = len == 64 ? ~uint64_t{0} : ((uint64_t{1} << len) - 1);
        any_null |= (word != full);
        std::memcpy(valid_bytes + begin / 8, &word, (len + 7) / 8);
      }
      if (any_null) validity = std::move(valid_buf).Freeze();
    }
    return {Buffer{}, std::move(validity), 0, 0, std::move(offset_buf).Freeze(), width};
  }

  // Appends output columns schema.fields[out...], which all read the build
  // side: `build_column(out)` is the build column of output column `out`.
  // `offsets` is scratch with one entry for each pair. Returns false if the
  // texts have more than `room` bytes.
  template <class Item, class BuildColumn>
  bool GatherBuildColumns(const std::shared_ptr<QueryBudget>& budget, const Schema& schema,
                          std::span<const Item> pairs, size_t out, BuildColumn&& build_column,
                          std::pmr::vector<uint32_t>& offsets, std::pmr::vector<Column>& columns,
                          const QueryState* query, uint64_t room = UINT64_MAX, bool tested = false,
                          uint64_t coded_mask = 0, uint64_t counted_mask = 0) const {
    if (out == schema.fields.size()) return true;
    const auto nright = plan_.right.plan->schema.fields.size();
    // Most small sides are a single batch. In `offsets` are the rows there then, and `missing` where a row has no partner.
    const auto some = std::ranges::find_if(pairs, [](const Item& pair) { return RightId(pair) != missing; });
    const auto first_batch = some == pairs.end() ? 0 : rows_[RightId(*some)].batch;
    size_t present = 0;
    bool same_batch = some != pairs.end();
    if (same_batch) {
      const auto start = rows_.start(first_batch);
      const uint64_t count = batches_[first_batch].num_rows();
      for (size_t i = 0; i < pairs.size(); ++i) {
        const auto right = RightId(pairs[i]);
        offsets[i] = right == missing ? missing : right - start;
        present += right != missing;
        same_batch &= right == missing || offsets[i] < count;
      }
    }
    if (same_batch && present == pairs.size()) {
      const auto data = Columns(batches_[first_batch]);
      const bool run = std::adjacent_find(offsets.begin(), offsets.end(),
          [](uint32_t a, uint32_t b) { return b != a + 1; }) == offsets.end();
      for (; out < schema.fields.size(); ++out) {
        if (tested && !tested_[out]) {
          columns.emplace_back();
          continue;
        }
        const auto c = build_column(out);
        const uint64_t bit = out < 64 ? (uint64_t{1} << out) : 0;
        if (bit & coded_mask) {
          if (const auto dict = BuildDict(c)) {
            columns.push_back(GatherCodedColumn(budget, schema.fields[out], pairs, dict, true));
            continue;
          }
        }
        if (bit & counted_mask) {
          columns.push_back(GatherCountedColumn(budget, schema.fields[out], pairs, nright, c, true, true, first_batch));
          continue;
        }
        columns.push_back(GatherRows(budget, schema.fields[out], data[c], offsets, run, query, room));
        if (!TakeRoom(schema.fields[out].type, columns.back(), room)) return false;
      }
      return true;
    }
    // If most rows have no partner, a column begins as all null, and only the others are written. `offsets` has their places then.
    const bool few = present < pairs.size() / 2;
    if (few) {
      size_t places = 0;
      for (uint32_t i = 0; i < pairs.size(); ++i) {
        offsets[places] = i;
        places += RightId(pairs[i]) != missing;
      }
    }
    const auto partners = std::span<const uint32_t>(offsets).first(present);
    for (; out < schema.fields.size(); ++out) {
      if (tested && !tested_[out]) {
        columns.emplace_back();
        continue;
      }
      const auto c = build_column(out);
      const auto& field = schema.fields[out];
      const uint64_t bit = out < 64 ? (uint64_t{1} << out) : 0;
      if (bit & coded_mask) {
        if (const auto dict = BuildDict(c)) {
          columns.push_back(GatherCodedColumn(budget, field, pairs, dict, present == pairs.size()));
          continue;
        }
      }
      if (bit & counted_mask) {
        columns.push_back(GatherCountedColumn(budget, field, pairs, nright, c, present == pairs.size(), same_batch, first_batch));
        continue;
      }
      auto visit = [&](size_t i, auto get_value) {
        const auto id = RightId(pairs[i]);
        if (id == missing) return false;
        const auto ref = rows_[id];
        const auto& col = views_[size_t(ref.batch) * nright + c];
        const auto row = col.offset + ref.offset;
        if (col.valid && !bits::GetBit(col.valid, row)) return false;
        get_value(col, row);
        return true;
      };
      if (field.type.is_nested()) {
        columns.push_back(PackCells(budget, field.type, pairs.size(), [&](size_t i) {
          const auto id = RightId(pairs[i]);
          if (id == missing) return CellValue{};
          const auto ref = rows_[id];
          return CellAt(field.type, Columns(batches_[ref.batch])[c], ref.offset);
        }, query));
        continue;
      }
      if (field.type.has_byte_offsets()) {
        const auto gather = [&]<class Offset>() {
          return few ? GatherFewTexts<Offset>(budget, pairs, partners, nright, c, room) : GatherBuildTexts<Offset>(budget, pairs, nright, c, room);
        };
        columns.push_back(field.type.offset_width() == 8 ? gather.template operator()<int64_t>() : gather.template operator()<int32_t>());
        if (!TakeRoom(field.type, columns.back(), room)) return false;
        continue;
      }
      const auto bitmap = (pairs.size() + 7) / 8;
      const uint8_t narrow = widths_.empty() ? 0 : widths_[c];
      const auto width = narrow ? narrow : ValueBitWidth(field.type) / 8;
      if (same_batch && !few && !narrow && (width == 4 || width == 8)) {
        const auto& view = views_[size_t(first_batch) * nright + c];
        if (view.data) {
          columns.push_back(GatherWithNulls(budget, field, view, offsets));
          continue;
        }
      }
      auto values = MutableBuffer::Allocate(budget, width ? width * pairs.size() : bitmap);
      auto* data = values.data();
      if (few || !width) std::memset(data, 0, width ? width * pairs.size() : bitmap);
      MutableBuffer validity;
      uint8_t* valid = nullptr;
      const auto begin_validity = [&](int bits) {
        validity = MutableBuffer::Allocate(budget, bitmap);
        valid = reinterpret_cast<uint8_t*>(validity.data());
        std::memset(valid, bits, bitmap);
      };
      if (few && field.nullable) begin_validity(0);
      auto copy = [&]<size_t Width>() {
        auto mark_null = [&](size_t i) {
          if constexpr (Width) std::memset(data + i * Width, 0, Width);
          if (!field.nullable) return;
          if (!valid) begin_validity(0xff);
          swiss_util::ClearBit(valid, i);
        };
        if constexpr (Width == 4 || Width == 8) {
          if (rows_.size() >= kPrefetchRows && !few) {
            std::array<const std::byte*, 32> addresses;
            for (size_t start = 0; start < pairs.size(); start += addresses.size()) {
              const auto n = std::min(addresses.size(), pairs.size() - start);
              for (size_t j = 0; j < n; ++j) {
                addresses[j] = nullptr;
                visit(start + j, [&](const PayloadView& col, uint64_t row) {
                  addresses[j] = col.data + row * Width;
                  __builtin_prefetch(addresses[j], 0, 1);
                });
              }
              for (size_t j = 0; j < n; ++j) {
                if (addresses[j]) std::memcpy(data + (start + j) * Width, addresses[j], Width);
                else mark_null(start + j);
              }
            }
            return;
          }
        }
        const auto copy_one = [&](size_t i) {
          return visit(i, [&](const PayloadView& col, uint64_t row) {
            if constexpr (Width == 0) {
              if (bits::GetBit(reinterpret_cast<const uint8_t*>(col.data), row))
                data[i / 8] |= std::byte(1u << (i % 8));
            } else {
              if constexpr (Width == 16) {
                if (col.narrow) {
                  Int128 wide = col.narrow == 4 ? swiss_util::SafeLoadAs<int32_t>(col.data + row * 4)
                                                : swiss_util::SafeLoadAs<int64_t>(col.data + row * 8);
                  std::memcpy(data + i * Width, &wide, Width);
                  return;
                }
              }
              std::memcpy(data + i * Width, col.data + row * Width, Width);
            }
          });
        };
        if (few) {
          for (const auto i : partners) if (copy_one(i) && valid) bits::SetBitTo(valid, i, true);
        } else {
          for (size_t i = 0; i < pairs.size(); ++i) if (!copy_one(i)) mark_null(i);
        }
      };
      VisitPayloadWidth(width, copy);
      columns.push_back({std::move(values).Freeze(), std::move(validity).Freeze(), 0, narrow});
    }
    return true;
  }

  bool SingleStringKey() const {
    return plan_.right_keys.size() == 1 &&
        plan_.right.plan->schema.fields[plan_.right_keys.front()].type.has_byte_offsets();
  }

  // A membership join without a filter keeps no more than its keys.
  bool KeysOnly() const { return !integer_.enabled && integer_.membership(); }
  const Type& KeyType(size_t key) const { return plan_.right.plan->schema.fields[plan_.right_keys[key]].type; }
  // The column of a key in a batch of the build side.
  const Column& BuildKey(size_t batch, size_t key) const {
    return key_columns_.empty() ? Columns(batches_[batch])[plan_.right_keys[key]] :
        key_columns_[batch * plan_.right_keys.size() + key];
  }
  const PayloadView& BuildText(size_t batch) const {
    return key_columns_.empty() ? views_[batch * plan_.right.plan->schema.fields.size() + plan_.right_keys.front()] :
        views_[batch];
  }

  // Imported buffers normally remain caller-owned. Retain variable-width build keys inside the working budget,
  // reusing keys produced by this query.
  void OwnKeys(size_t batch, QueryState& query) {
    const auto budget = query.budget();
    std::pmr::vector<Column> owned(batches_.get_allocator().resource());
    const auto rows = rows_.count(batch);
    for (size_t k = 0; k < plan_.right_keys.size(); ++k) {
      if (!KeyType(k).has_byte_offsets()) continue;
      const auto c = plan_.right_keys[k];
      if (!key_columns_.empty()) {
        // One column can be a key more than once.
        const auto same = std::ranges::find(plan_.right_keys, c) - plan_.right_keys.begin();
        if (same < static_cast<ptrdiff_t>(k)) {
          key_columns_[batch * plan_.right_keys.size() + k] = BuildKey(batch, same);
          continue;
        }
      }
      const auto& col = owned.empty() ? BuildKey(batch, k) : owned[c];
      if (col.values.ChargedTo(*budget) && col.offsets.ChargedTo(*budget) && col.validity.ChargedTo(*budget)) continue;
      auto copy = col.validity.size()
          ? MakeStrings(budget, rows, col.offset_width, [&](size_t row) { return StringAt(col, row); })
          : CopyStringRun(budget, col, 0, rows);
      if (!key_columns_.empty()) {
        auto& kept = key_columns_[batch * plan_.right_keys.size() + k];
        kept = std::move(copy);
        if (SingleStringKey()) views_[batch] = PayloadView(kept);
        continue;
      }
      const auto columns = Columns(batches_[batch]);
      if (owned.empty()) owned.assign(columns.begin(), columns.end());
      owned[c] = std::move(copy);
    }
    if (owned.empty()) return;
    batches_[batch] = MakeSinkBatch(budget, batches_[batch].schema(), rows, owned);
    for (const auto c : plan_.right_keys)
      views_[batch * owned.size() + c] = PayloadView(Columns(batches_[batch])[c]);
  }

  // Rows of one input, the build side or the probe side, that are looked up in the index.
  struct KeyBatch {
    const BuildStore& store;
    std::span<const Column> columns;
    const size_t* keys;  // the column of each key, or null if they are the only columns
    uint32_t start, base = 0;
    RawArray<Chain>* new_groups = nullptr;
    const Column& key(size_t k) const { return columns[keys ? keys[k] : k]; }
  };
  KeyBatch BuildBatch(size_t batch, uint32_t start) {
    const auto keys = plan_.right_keys.size();
    if (key_columns_.empty())
      return {*this, Columns(batches_[batch]), plan_.right_keys.data(), start, rows_.start(batch) + start, &chains_};
    return {*this, std::span(key_columns_).subspan(batch * keys, keys), nullptr, start, rows_.start(batch) + start, &chains_};
  }

  void Insert(size_t batch, Lookup& scratch, QueryState& query) {
    const auto rows = rows_.count(batch), base = rows_.start(batch);
    const bool keys_only = KeysOnly();
    if (!keys_only) next_.resize(base + rows, missing);
    for (uint32_t start = 0; start < rows;) {
      if (query.IsTerminal()) return;
      const auto count = std::min(kLookup, rows - start);
      auto keys = BuildBatch(batch, start);
      Find(keys, count, scratch);
      uint32_t absent = 0;
      for (uint32_t i = 0; i < count; ++i)
        if (scratch.valid[i] && !swiss_util::GetBit(scratch.matches.data(), i))
          scratch.absent[absent++] = i;
      index_.map_new_keys(absent, scratch.absent.data(), scratch.hashes.data(), scratch.slots.data(), scratch.groups.data(),
          &scratch.workspace, Compare, [](int n, const uint16_t* selection, void* opaque) {
            auto& keys = *static_cast<KeyBatch*>(opaque);
            for (int j = 0; j < n; ++j)
              keys.new_groups->push_back({keys.base + selection[j], missing});
          }, &keys);
      // The first row already identifies a complete key for a membership
      // test. Only joins that enumerate matches need duplicate links.
      for (uint32_t i = 0; !keys_only && i < count; ++i) {
        if (!scratch.valid[i]) continue;
        auto& chain = chains_[scratch.groups[i]];
        const auto row = base + start + i;
        if (chain.last != missing) {
          next_[chain.last] = row;
          has_duplicates_ = true;
        }
        chain.last = row;
      }
      start += count;
    }
  }

  static void Compare(int n, const uint16_t* selection, const uint32_t* groups,
                      uint32_t* mismatches, uint16_t* out, void* opaque) {
    const auto& keys = *static_cast<KeyBatch*>(opaque);
    const auto& store = keys.store;
    uint32_t missed = 0;
    if (store.SingleStringKey()) {
      const PayloadView probe(keys.key(0));
      for (int i = 0; i < n; ++i) {
        const uint16_t lane = selection ? selection[i] : i;
        const auto row = keys.start + lane;
        const auto ref = store.rows_[store.chains_[groups[lane]].first];
        // Every indexed key is non-null.
        if (!probe.Valid(row) || probe.NonNullString(row) != store.BuildText(ref.batch).NonNullString(ref.offset))
          out[missed++] = lane;
      }
    } else {
      for (int i = 0; i < n; ++i) {
        const uint16_t lane = selection ? selection[i] : i;
        const auto ref = store.rows_[store.chains_[groups[lane]].first];
        if (!store.SameKeys([&](size_t k) -> const Column& { return keys.key(k); }, keys.start + lane, ref))
          out[missed++] = lane;
      }
    }
    *mismatches = missed;
  }
  // Whether a row has the keys of a build row, in which none is null.
  template <class Key>
  bool SameKeys(Key key, uint32_t row, Row build) const {
    for (size_t k = 0; k < plan_.right_keys.size(); ++k) {
      const Column& a = key(k);
      const Column& b = BuildKey(build.batch, k);
      const auto& type = KeyType(k);
      if (!Valid(a, row) || (type.has_byte_offsets() ? KeyText(a, row) != KeyText(b, build.offset) :
                             KeyValue(type, a, row) != KeyValue(type, b, build.offset))) return false;
    }
    return true;
  }
  bool SameKeys(Row a, Row b) const {
    if (SingleStringKey())
      return BuildText(a.batch).NonNullString(a.offset) == BuildText(b.batch).NonNullString(b.offset);
    return SameKeys([&](size_t k) -> const Column& { return BuildKey(a.batch, k); }, a.offset, b);
  }

  // The hash of each row, zero if a key is null.
  void HashRows(const KeyBatch& input, uint32_t count, uint32_t* hashes, uint8_t* valid) const {
    const auto finish = [](uint64_t hash) { return std::max<uint32_t>(static_cast<uint32_t>(hash), 1); };
    if (SingleStringKey()) {
      const PayloadView key(input.key(0));
      for (uint32_t i = 0; i < count; ++i) {
        valid[i] = key.Valid(input.start + i);
        hashes[i] = valid[i] ? finish(MixKey(0, HashText(key.NonNullString(input.start + i)))) : 0;
      }
      return;
    }
    for (uint32_t i = 0; i < count; ++i) {
      const auto hash = HashJoinKeys(plan_.right_keys.size(), input.start + i, valid[i],
          [&](size_t k) -> const Column& { return input.key(k); }, [&](size_t k) -> const Type& { return KeyType(k); });
      hashes[i] = valid[i] ? finish(hash) : 0;
    }
  }
  struct DictKeyBatch {
    const BuildStore& store;
    PayloadView texts;
    const uint32_t* codes;
  };

  static void CompareDict(int n, const uint16_t* selection, const uint32_t* groups,
                          uint32_t* mismatches, uint16_t* out, void* opaque) {
    const auto& keys = *static_cast<DictKeyBatch*>(opaque);
    const auto& store = keys.store;
    uint32_t missed = 0;
    for (int i = 0; i < n; ++i) {
      const uint16_t lane = selection ? selection[i] : i;
      const auto ref = store.rows_[store.chains_[groups[lane]].first];
      if (keys.texts.NonNullString(keys.codes[lane]) != store.BuildText(ref.batch).NonNullString(ref.offset))
        out[missed++] = lane;
    }
    *mismatches = missed;
  }

  static constexpr size_t kMaxLiveDictCaches = 64;

  void DropDictCaches() noexcept {
    dict_caches_disabled_.store(true, std::memory_order_release);
    std::unordered_map<uint64_t, std::shared_ptr<DictProbeCache>> doomed;
    {
      std::lock_guard lock(dict_cache_mu_);
      doomed.swap(dict_caches_);
    }
  }

  std::shared_ptr<DictProbeCache> GetDictCache(const std::shared_ptr<const NestedColumns>& dict,
                                               uint64_t dict_id) const {
    if (dict_caches_disabled_.load(std::memory_order_acquire)) return {};
    std::vector<std::shared_ptr<DictProbeCache>> expired;
    std::shared_ptr<DictProbeCache> found;
    {
      std::lock_guard lock(dict_cache_mu_);
      if (dict_caches_disabled_.load(std::memory_order_acquire)) return {};
      if (const auto it = dict_caches_.find(dict_id); it != dict_caches_.end()) {
        if (!it->second->Expired()) return it->second;
        expired.push_back(std::move(it->second));
        dict_caches_.erase(it);
      }
      if (dict_caches_.size() >= dict_cache_next_prune_) {
        for (auto it = dict_caches_.begin(); it != dict_caches_.end();) {
          if (it->second->Expired()) {
            expired.push_back(std::move(it->second));
            it = dict_caches_.erase(it);
          } else {
            ++it;
          }
        }
        dict_cache_next_prune_ = std::max<size_t>(32, dict_caches_.size() * 2);
      }
      if (dict_caches_.size() >= kMaxLiveDictCaches) return {};
      found = std::make_shared<DictProbeCache>(resource_, budget_state_.get(), &dict_cache_bytes_,
                                               &dict_caches_disabled_, dict, dict->length, KeysOnly());
      dict_caches_.emplace(dict_id, found);
    }
    return found;
  }

  // Probes one sequential 4,096-entry dictionary block into the cache.
  void FillDictBlock(DictProbeCache& cache, const PayloadView& texts, size_t block, Lookup& scratch) const {
    const uint64_t begin = block * DictProbeCache::kBlockSize;
    const uint64_t end = std::min(begin + DictProbeCache::kBlockSize, cache.entries());
    const auto finish = [](uint64_t hash) { return std::max<uint32_t>(static_cast<uint32_t>(hash), 1); };
    uint32_t* heads = cache.mutable_heads();
    uint64_t* bits = cache.mutable_bits();
    std::array<uint32_t, kLookup> codes;
    for (uint64_t pos = begin; pos < end; pos += kLookup) {
      const auto n = static_cast<uint32_t>(std::min<uint64_t>(kLookup, end - pos));
      for (uint32_t i = 0; i < n; ++i) {
        const uint32_t code = static_cast<uint32_t>(pos + i);
        codes[i] = code;
        const bool ok = texts.Valid(code);
        scratch.valid[i] = ok;
        scratch.hashes[i] = ok ? finish(MixKey(0, HashText(texts.NonNullString(code)))) : 0;
      }
      DictKeyBatch dict_keys{*this, texts, codes.data()};
      index_.prefetch_blocks(n, scratch.hashes.data());
      index_.early_filter(n, scratch.hashes.data(), scratch.matches.data(), scratch.slots.data());
      if (texts.valid) {
        for (uint32_t i = 0; i < n; ++i)
          if (!scratch.valid[i]) swiss_util::ClearBit(scratch.matches.data(), i);
      }
      index_.find(n, scratch.hashes.data(), scratch.matches.data(), scratch.slots.data(),
                  scratch.groups.data(), &scratch.workspace, CompareDict, &dict_keys);
      if (bits) {
        // `pos` is a multiple of 1024 (and 64); write complete 64-bit words for this block.
        const size_t word_base = static_cast<size_t>(pos >> 6);
        const size_t words = (n + 63) / 64;
        for (size_t w = 0; w < words; ++w) {
          uint64_t word = 0;
          const size_t byte_off = w * 8;
          const size_t take = std::min<size_t>(8, (n + 7) / 8 - byte_off);
          std::memcpy(&word, scratch.matches.data() + byte_off, take);
          const uint32_t rem = n - static_cast<uint32_t>(w * 64);
          if (rem < 64) word &= (uint64_t{1} << rem) - 1;
          bits[word_base + w] = word;
        }
      }
      if (heads) {
        for (uint32_t i = 0; i < n; ++i)
          heads[pos + i] = swiss_util::GetBit(scratch.matches.data(), i) ? chains_[scratch.groups[i]].first : missing;
      }
    }
    cache.FinishBlock();
  }

  bool ProbeDictDirect(const Column& col, const PayloadView& texts, uint32_t start, uint32_t count,
                       Lookup& scratch, bool want_partners) const {
    const auto* codes = col.values.data() + (col.offset + start) * sizeof(uint32_t);
    const auto* valid = col.validity.size() ? reinterpret_cast<const uint8_t*>(col.validity.data()) : nullptr;
    const uint64_t valid_base = col.offset + start;

    constexpr uint32_t kDedupMask = 63;
    std::array<uint32_t, 64> dedup_code;
    std::array<uint16_t, 64> dedup_pos;
    dedup_code.fill(UINT32_MAX);
    std::array<uint32_t, kLookup> unique_codes, miss_groups;
    std::array<uint16_t, kLookup> miss_lane, miss_pos;
    uint32_t misses = 0, unique = 0;

    for (uint32_t i = 0; i < count; ++i) {
      if (valid && !bits::GetBit(valid, valid_base + i)) {
        scratch.groups[i] = missing;
        continue;
      }
      uint32_t code;
      std::memcpy(&code, codes + i * sizeof(uint32_t), sizeof(uint32_t));
      if (!texts.Valid(code)) {
        scratch.groups[i] = missing;
        continue;
      }
      const uint32_t slot = (code * 2654435761u >> 26) & kDedupMask;
      uint16_t pos;
      if (dedup_code[slot] == code) {
        pos = dedup_pos[slot];
      } else {
        pos = static_cast<uint16_t>(unique);
        unique_codes[unique++] = code;
        dedup_code[slot] = code;
        dedup_pos[slot] = pos;
      }
      miss_lane[misses] = static_cast<uint16_t>(i);
      miss_pos[misses] = pos;
      ++misses;
    }
    if (!unique) return false;

    const auto finish = [](uint64_t hash) { return std::max<uint32_t>(static_cast<uint32_t>(hash), 1); };
    for (uint32_t u = 0; u < unique; ++u)
      scratch.hashes[u] = finish(MixKey(0, HashText(texts.NonNullString(unique_codes[u]))));
    DictKeyBatch dict_keys{*this, texts, unique_codes.data()};
    index_.prefetch_blocks(unique, scratch.hashes.data());
    index_.early_filter(unique, scratch.hashes.data(), scratch.matches.data(), scratch.slots.data());
    index_.find(unique, scratch.hashes.data(), scratch.matches.data(), scratch.slots.data(),
                miss_groups.data(), &scratch.workspace, CompareDict, &dict_keys);

    bool any = false;
    for (uint32_t u = 0; u < unique; ++u) {
      const bool hit = swiss_util::GetBit(scratch.matches.data(), u);
      any |= hit;
      miss_groups[u] = hit ? chains_[miss_groups[u]].first : missing;
    }
    if (!any) return false;
    for (uint32_t m = 0; m < misses; ++m)
      scratch.groups[miss_lane[m]] = miss_groups[miss_pos[m]];
    if (want_partners) scratch.SetPartners(count);
    return true;
  }

  bool ProbeDictionary(const Column& col, uint32_t start, uint32_t count, Lookup& scratch, bool want_partners) const {
    if (rows_.size() == 0) return false;
    const PayloadView texts(*Dictionary(col));
    const auto* dict_id_obj = col.children->dictionary_identity.get();
    if (!dict_id_obj || dict_caches_disabled_.load(std::memory_order_acquire))
      return ProbeDictDirect(col, texts, start, count, scratch, want_partners);
    const uint64_t dict_id = dict_id_obj->id;
    std::shared_ptr<DictProbeCache> cache;
    uint32_t noted = count;
    if (scratch.last_store != this || scratch.last_dict_id != dict_id) {
      scratch.last_store = this;
      scratch.last_dict_id = dict_id;
      scratch.last_dict_seen = count;
      scratch.last_dict_looked_up = false;
      scratch.last_cache.reset();
      return ProbeDictDirect(col, texts, start, count, scratch, want_partners);
    }
    if (!scratch.last_dict_looked_up) {
      if (scratch.last_dict_seen < kLookup) {
        scratch.last_dict_seen += count;
        return ProbeDictDirect(col, texts, start, count, scratch, want_partners);
      }
      noted = scratch.last_dict_seen + count;
      scratch.last_dict_looked_up = true;
      cache = GetDictCache(col.children, dict_id);
      scratch.last_cache = cache;
    } else {
      cache = scratch.last_cache.lock();
    }
    if (!cache) return ProbeDictDirect(col, texts, start, count, scratch, want_partners);
    auto state = cache->NoteRows(noted, *col.children);
    if (state == DictProbeCache::kBuilding) {
      // Build at most two 4,096-entry blocks per 1,024-row lookup so large dictionaries
      // yield to cancellation and concurrent queries instead of monopolizing a worker.
      for (size_t built = 0; built < 2; ++built) {
        const size_t b = cache->ClaimBlock();
        if (b >= cache->num_blocks()) break;
        FillDictBlock(*cache, texts, b, scratch);
      }
      state = cache->state();
    }
    if (state != DictProbeCache::kReady) return ProbeDictDirect(col, texts, start, count, scratch, want_partners);

    const auto* codes = col.values.data() + (col.offset + start) * sizeof(uint32_t);
    const auto* valid = col.validity.size() ? reinterpret_cast<const uint8_t*>(col.validity.data()) : nullptr;
    const uint64_t valid_base = col.offset + start;
    const uint64_t* bits = cache->bits();
    const uint32_t* heads = cache->heads();
    auto load_code = [codes](uint32_t i) noexcept {
      uint32_t code;
      std::memcpy(&code, codes + i * sizeof(uint32_t), sizeof(uint32_t));
      return code;
    };

    if (cache->keys_only()) {
      uint64_t any = 0;
      for (uint32_t base = 0; base < count; base += 64) {
        const uint32_t n = std::min(64u, count - base);
        uint64_t word = 0;
        if (!valid) {
          for (uint32_t j = 0; j < n; ++j) {
            const uint32_t code = load_code(base + j);
            word |= ((bits[code >> 6] >> (code & 63)) & uint64_t{1}) << j;
          }
        } else {
          for (uint32_t j = 0; j < n; ++j) {
            if (!bits::GetBit(valid, valid_base + base + j)) continue;
            const uint32_t code = load_code(base + j);
            word |= ((bits[code >> 6] >> (code & 63)) & uint64_t{1}) << j;
          }
        }
        scratch.partners[base / 64] = word;
        if (word && !any && base) std::fill_n(scratch.groups.begin(), base, missing);
        any |= word;
        if (any) {
          std::fill_n(scratch.groups.data() + base, n, missing);
          uint64_t w = word;
          while (w) {
            const uint32_t j = static_cast<uint32_t>(std::countr_zero(w));
            w &= w - 1;
            scratch.groups[base + j] = 0u;
          }
        }
      }
      return any != 0;
    }

    if (bits) {
      uint64_t any = 0;
      for (uint32_t base = 0; base < count; base += 64) {
        const uint32_t n = std::min(64u, count - base);
        uint64_t word = 0;
        if (!valid) {
          for (uint32_t j = 0; j < n; ++j) {
            const uint32_t code = load_code(base + j);
            word |= ((bits[code >> 6] >> (code & 63)) & uint64_t{1}) << j;
          }
        } else {
          for (uint32_t j = 0; j < n; ++j) {
            if (!bits::GetBit(valid, valid_base + base + j)) continue;
            const uint32_t code = load_code(base + j);
            word |= ((bits[code >> 6] >> (code & 63)) & uint64_t{1}) << j;
          }
        }
        scratch.partners[base / 64] = word;
        if (word && !any && base) std::fill_n(scratch.groups.begin(), base, missing);
        any |= word;
        if (any) {
          std::fill_n(scratch.groups.data() + base, n, missing);
          uint64_t w = word;
          while (w) {
            const uint32_t j = static_cast<uint32_t>(std::countr_zero(w));
            w &= w - 1;
            scratch.groups[base + j] = heads[load_code(base + j)];
          }
        }
      }
      return any != 0;
    }

    uint64_t any = 0;
    for (uint32_t base = 0; base < count; base += 64) {
      const uint32_t n = std::min(64u, count - base);
      uint64_t word = 0;
      if (!valid) {
        for (uint32_t j = 0; j < n; ++j) {
          const uint32_t r = heads[load_code(base + j)];
          scratch.groups[base + j] = r;
          word |= uint64_t(r != missing) << j;
        }
      } else {
        for (uint32_t j = 0; j < n; ++j) {
          const uint32_t r = bits::GetBit(valid, valid_base + base + j) ? heads[load_code(base + j)] : missing;
          scratch.groups[base + j] = r;
          word |= uint64_t(r != missing) << j;
        }
      }
      scratch.partners[base / 64] = word;
      any |= word;
    }
    return any != 0;
  }

  void Find(KeyBatch& input, uint32_t count, Lookup& s) const {
    HashRows(input, count, s.hashes.data(), s.valid.data());
    index_.prefetch_blocks(count, s.hashes.data());
    index_.early_filter(count, s.hashes.data(), s.matches.data(), s.slots.data());
    index_.find(count, s.hashes.data(), s.matches.data(), s.slots.data(), s.groups.data(),
                &s.workspace, Compare, &input);
  }

  // Whether there is plenty of memory for the staged rows, which can need more than in the finished index while
  // their parts are built and merged.
  bool RoomForParts(const QueryState& query) const {
    return staged_bytes_ <= query.budget()->state()->Available() / 2;
  }

  // Divides the staged rows between the contexts, if that is worth it.
  size_t PreparePartitions(size_t contexts, QueryState& query) {
    // One key can have most of the rows, and its part takes longer than others. With several parts for each context,
    // the rest finds other work meanwhile. Small parts also fit into the caches.
    constexpr size_t kPartsPerContext = 4, kMostParts = 1024;
    const uint32_t rows = rows_.size(), rows_per_part = PartLimits().rows_per_part;
    if (!staged_ || contexts < 2 || rows / 2 < rows_per_part || !RoomForParts(query)) return 0;
    const auto parts = std::bit_ceil(static_cast<uint32_t>(std::min<size_t>({rows / rows_per_part, contexts * kPartsPerContext, kMostParts})));
    // Each part goes through the rows of all tasks, so there should not be too many.
    const auto rows_per_task = std::max<size_t>(2 * rows_per_part, rows / (8 * contexts));
    TryPartitioned([&] {
      std::pmr::vector<uint32_t> ends(batches_.get_allocator().resource());
      task_batches_.clear();
      for (size_t batch = 0; batch < rows_.batches(); ++batch) {
        const auto end = rows_.start(batch) + rows_.count(batch);
        if (ends.empty() || end - (ends.size() > 1 ? ends[ends.size() - 2] : 0) > rows_per_task) {
          ends.push_back(end);
          task_batches_.push_back(batch);
        } else {
          ends.back() = end;
        }
      }
      partitioned_.emplace(batches_.get_allocator().resource());
      if (!KeysOnly()) next_.resize_uninitialized(rows);
      partitioned_->Begin(ends, std::countr_zero(parts));
    });
    DropFailedPartitions();
    return partitioned_ ? partitioned_->ranges() : 0;
  }

  void SortKeys(size_t task, Lookup& s, QueryState& query) {
    const size_t end = task + 1 < task_batches_.size() ? task_batches_[task + 1] : rows_.batches();
    const auto first = rows_.start(task_batches_[task]);
    RawArray<uint32_t> hashes(batches_.get_allocator().resource());
    hashes.resize_uninitialized(rows_.start(end - 1) + rows_.count(end - 1) - first);
    if (!KeysOnly()) std::fill_n(next_.data() + first, hashes.size(), missing);
    for (size_t batch = task_batches_[task]; batch < end; ++batch) {
      OwnKeys(batch, query);
      const auto rows = rows_.count(batch);
      for (uint32_t start = 0; start < rows; start += kLookup) {
        if (query.IsTerminal()) return;
        const auto keys = BuildBatch(batch, start);
        HashRows(keys, std::min(kLookup, rows - start), hashes.data() + (keys.base - first), s.valid.data());
      }
    }
    partitioned_->Sort(task, hashes);
  }

  // Another part of the query can take the memory that was free before. Then all tasks end soon, and one thread
  // inserts the rows, which needs less.
  template <class Work>
  void TryPartitioned(Work work) {
    if (partitions_failed_.load(std::memory_order_relaxed)) return;
    try {
      work();
      auto& failing = PartLimits().failing_task;
      auto left = failing.load(std::memory_order_relaxed);
      while (left && !failing.compare_exchange_weak(left, left - 1)) {}
      if (left == 1) throw EngineError(ErrorCode::ResourceLimit, "memory limit exceeded");
    } catch (const EngineError& error) {
      if (error.code() != ErrorCode::ResourceLimit) throw;
      partitions_failed_.store(true, std::memory_order_relaxed);
    }
  }
  // Only while no task runs.
  void DropFailedPartitions() {
    if (!partitions_failed_.exchange(false, std::memory_order_relaxed)) return;
    partitioned_.reset();
    chains_.Release();
    next_.Release();
    index_.cleanup();  // or it would keep the memory
    index_.init();
  }

  IntegerIndex integer_;
  const JoinPlan& plan_;
  BudgetResource* resource_;
  std::pmr::vector<Batch> batches_;
  std::pmr::vector<PayloadView> views_;
  std::pmr::vector<uint8_t> widths_;
  std::pmr::vector<Column> key_columns_;
  // One shared dictionary per coded right text column. Codes are build row
  // numbers, so equal texts may have different codes and must never be
  // compared in place of the texts.
  std::pmr::vector<std::shared_ptr<const NestedColumns>> build_dicts_;
  struct ParallelFilter {
    size_t binding_index;
    size_t key;
    std::shared_ptr<RuntimeFilter> filter;
    bool range_only;
    uint64_t distinct = 0;
  };
  struct FilterZeroTask {
    RuntimeFilter* filter;
    size_t begin, end;
  };
  struct FilterInsertTask {
    size_t pf_index;
    size_t key_begin, key_end;
  };
  BuildRows rows_;
  bool received_rows_ = false;
  bool has_duplicates_ = false;
  RawArray<uint32_t> next_;
  RawArray<Chain> chains_;
  SwissTable index_;
  bool staged_ = false;  // the index has none of the rows yet
  uint64_t staged_bytes_ = 0;  // that they may need
  std::optional<PartitionedKeys> partitioned_;
  std::pmr::vector<size_t> task_batches_;  // the first batch of each task that sorts keys
  std::atomic<bool> partitions_failed_{false};
  const bool keyless_;  // every build row is a candidate for every probe row
  KeyRange attempted_range_;
  std::pmr::vector<ParallelFilter> parallel_filters_;
  std::pmr::vector<FilterZeroTask> filter_zero_tasks_;
  std::pmr::vector<FilterInsertTask> filter_insert_tasks_;
  std::pmr::vector<uint64_t> filter_insert_distinct_;
  std::pmr::vector<bool> tested_;  // Which columns of both sides the filter reads. Empty without a filter.
  std::shared_ptr<BudgetState> budget_state_;
  bool dict_spare_registered_ = false;
  mutable std::atomic<bool> dict_caches_disabled_{false};
  mutable std::atomic<uint64_t> dict_cache_bytes_{0};
  mutable std::mutex dict_cache_mu_;
  mutable size_t dict_cache_next_prune_ = 32;
  mutable std::unordered_map<uint64_t, std::shared_ptr<DictProbeCache>> dict_caches_;
};

// What one kind of batch copies. The rows of the columns in `left` and
// `right` differ in size. All else takes `fixed` bytes for each pair.
struct Copied {
  explicit Copied(BudgetResource* r) : left(r), right(r) {}
  void Add(std::pmr::vector<uint32_t>& side, uint32_t column, const Type& type) {
    const bool is_right = &side == &right;
    if (type.has_byte_offsets()) {
      text_nulls += NullBytes(type);
      if (is_right) right_text_nulls += NullBytes(type);
    }
    nested |= type.is_nested();
    if (is_right) right_nested |= type.is_nested();
    if (type.has_byte_offsets() || type.is_nested()) side.push_back(column);
    else {
      fixed += NullBytes(type);
      if (is_right) right_fixed += NullBytes(type);
      else left_fixed += NullBytes(type);
    }
  }
  // A column of the left side that is output column `out`.
  void AddLeft(uint32_t source, const Type& type, size_t out, uint64_t coded_mask) {
    Add(left, source, type);
    if (source < 64 && out < 64 && (coded_mask & (uint64_t{1} << out))) left_codes |= uint64_t{1} << source;
  }
  // The bytes of `count` rows of a left column in this batch. Texts that come as codes can go on as codes.
  uint64_t LeftBytes(const Batch& batch, uint32_t column, uint64_t begin, uint64_t count) const {
    const auto& col = Columns(batch)[column];
    if (column < 64 && (left_codes & (uint64_t{1} << column)) && Dictionary(col)) return count * kCodeBytes;
    return ColumnRangeBytes(batch.schema().fields[column].type, col, begin, count);
  }
  uint64_t LeftBytes(const Batch& batch, uint64_t begin, uint64_t count) const {
    uint64_t bytes = 0;
    for (auto c : left) bytes += LeftBytes(batch, c, begin, count);
    return bytes;
  }
  // The largest batch that a join makes of matches.
  void AddMatches(const JoinPlan& plan, uint64_t coded_mask = 0, uint64_t counted_mask = 0) {
    const auto& probe = plan.left.plan->schema.fields;
    const auto& build = plan.right.plan->schema.fields;
    if (plan.filter) {
      // The filter reads a batch of all columns. What passes is smaller.
      for (uint32_t c = 0; c < probe.size(); ++c) Add(left, c, probe[c].type);
      for (uint32_t c = 0; c < build.size(); ++c) Add(right, c, build[c].type);
    } else if (!LeftOnly(plan.type) && !RightOnly(plan.type)) {
      for (size_t out = 0; out < plan.schema.fields.size(); ++out) {
        const auto source = static_cast<uint32_t>(plan.output_columns.empty() ? out : plan.output_columns[out]);
        if (source < probe.size()) {
          AddLeft(source, plan.schema.fields[out].type, out, coded_mask);
        } else {
          const uint64_t bit = out < 64 ? (uint64_t{1} << out) : 0;
          if (bit & coded_mask) {
            fixed += kCodeBytes;
            right_fixed += kCodeBytes;
          } else if (bit & counted_mask) {
            const uint64_t bytes = NullBytes(plan.schema.fields[out].type);
            fixed += bytes;
            right_fixed += bytes;
          } else {
            Add(right, static_cast<uint32_t>(source - probe.size()), plan.schema.fields[out].type);
          }
        }
      }
    }
  }
  void Reset() {
    left.clear();
    right.clear();
    fixed = sizeof(Pair);
    text_nulls = left_fixed = right_fixed = right_text_nulls = 0;
    nested = right_nested = false;
    left_codes = 0;
    build_largest = build_bytes = largest = 0;
    pairs = kPairs;
  }
  static constexpr uint64_t kCodeBytes = sizeof(uint32_t) + 1;  // of a text as the number of its entry, with the byte for NULL
  std::pmr::vector<uint32_t> left, right;
  uint64_t left_codes = 0;  // a bit for each of the first 64 left columns that the next step can read as codes
  uint64_t fixed = sizeof(Pair), text_nulls = 0;  // what a pair takes in all other columns, and beside the bytes of texts
  uint64_t left_fixed = 0, right_fixed = 0, right_text_nulls = 0;
  bool nested = false, right_nested = false;
  uint64_t build_largest = 0, build_bytes = 0;  // of the build chunk
  uint64_t largest = 0, pairs = kPairs;  // the largest pair, and how many usually fit
};

// The build rows that a join emits after the probe, each with nulls for the probe side.
struct Emitted {
  Emitted(const JoinPlan& plan, BudgetResource* r, uint64_t coded_mask = 0, uint64_t counted_mask = 0) : columns(r) {
    Reset(plan, coded_mask, counted_mask);
  }
  void Reset(const JoinPlan& plan, uint64_t coded_mask = 0, uint64_t counted_mask = 0) {
    columns.clear();
    nulls = 0;
    const auto nleft = plan.left.plan->schema.fields.size();
    for (size_t out = 0; out < plan.schema.fields.size(); ++out) {
      const auto source = static_cast<uint32_t>(plan.output_columns.empty() ? out : plan.output_columns[out]);
      const uint64_t bit = out < 64 ? (uint64_t{1} << out) : 0;
      if (!RightOnly(plan.type) && source < nleft) nulls += NullBytes(plan.schema.fields[out].type);
      else if (bit & coded_mask) nulls += sizeof(uint32_t) + 1;
      else if (bit & counted_mask) nulls += NullBytes(plan.schema.fields[out].type);
      else columns.push_back(RightOnly(plan.type) ? source : static_cast<uint32_t>(source - nleft));
    }
  }
  static constexpr uint64_t kScratch = sizeof(Pair) + sizeof(uint32_t);
  std::pmr::vector<uint32_t> columns;  // of the build side
  uint64_t nulls = 0;                  // the bytes beside them
};

// How many of `pairs` to gather as one batch, at least one. Go by the bytes
// of these pairs: one long value must not split up all the others. None of them
// takes more than `largest`.
size_t FitPairs(const Copied& batch, const BuildStore& store, const Batch& left, std::span<const Pair> pairs,
                uint64_t share, uint64_t largest) {
  if (pairs.size() * largest <= share) return pairs.size();
  const auto size = [&](std::span<const Pair> part) {
    auto bytes = part.size() * batch.fixed + store.PairBytes(part, batch.right);
    for (auto c : batch.left) {
      const auto& type = left.schema().fields[c].type;
      const auto& col = Columns(left)[c];
      if (c < 64 && (batch.left_codes & (uint64_t{1} << c)) && Dictionary(col)) {
        bytes += part.size() * Copied::kCodeBytes;
      } else if (type.has_byte_offsets()) {
        const auto width = type.offset_width();
        bytes += part.size() * (1 + width);
        if (Dictionary(col)) {
          const StringColumnView view(col);
          for (auto pair : part) {
            if (const auto s = view.Get(pair.left)) bytes += s->size();
          }
        } else {
          for (auto pair : part)
            bytes += StringOffset(col, col.offset + pair.left + 1) - StringOffset(col, col.offset + pair.left);
        }
      } else {
        for (auto pair : part) bytes += ColumnRangeBytes(type, col, pair.left, 1);
      }
    }
    return bytes;
  };
  // Take steps that double until one does not fit, and then halve. So the
  // work follows the pairs that fit, not all that wait.
  size_t count = 0;
  uint64_t used = 0;
  bool grow = true;
  for (size_t step = 16; step && count < pairs.size();) {
    const auto part = pairs.subspan(count, std::min(step, pairs.size() - count));
    const auto bytes = size(part);
    if (used + bytes <= share) {
      used += bytes;
      count += part.size();
      if (grow) step *= 2;
    } else {
      grow = false;
      step = part.size() / 2;
    }
  }
  return std::max<size_t>(count, 1);
}

// What a context of a join with a RangeSearch knows about its range of probe rows.
static_assert(RangeSearch::kBlock == kLookup);
struct RangeProbe {
  std::optional<bool> bound;      // Whether the search has the bounds of these rows. Nothing before the first of them.
  bool enters = false;            // The probe row at `lane` has not begun.
  uint32_t place = 0, stop = 0;   // where it is in the order, and up to where. Both are zero if its key has none.
  bool exact = false;             // as in RangeSearch::Place
  uint32_t tested = 0;            // or how many rows of the key were tested one by one, and are not counted yet
  uint32_t last = missing;        // the last build row that it got from the order
  uint32_t from = 0;              // It had all build rows before this one when it turned to the order.
  std::optional<std::pair<int64_t, uint32_t>> after;  // Once the order is gone, leave out what was before this: key and row.
  // On disk: whether all candidates so far come from an order, and whether none of them needs a test for the end.
  bool all_ordered = true, all_exact = true;
};

struct ProbeContext {
  explicit ProbeContext(BudgetResource* r)
      : lookup(r), candidates(r), result(r), selection(r), left_rows(r), scratch(r), places(r) {}
  Lookup lookup;
  std::pmr::vector<Pair> candidates, result;
  std::pmr::vector<uint32_t> selection;
  std::pmr::vector<uint32_t> left_rows;  // of a whole left batch, the rows with a partner. That is in `selection`.
  KernelScratch scratch;
  std::optional<Batch> left, pending;
  uint64_t ordinal = 0;
  uint32_t begin = 0, count = 0, lane = 0, probed = 0, next = missing;
  uint32_t staying = 0, taken = 0;  // of a semi or anti join: the rows of the range in `selection`, and those handed on
  // Whether nothing of the range is left, except for `pending`.
  bool Done() const { return lane == count && result.empty() && taken == staying; }
  uint32_t most = kPairs;  // the rows of a batch if they are of the usual size
  uint64_t share = 0;      // the bytes that a batch can take
  uint64_t pairs = 0;
  bool matched = false;
  bool whole_batch = false;  // Whether this range may hand its whole left batch on without copying left columns.
  // Whether it goes on in small pieces if a row of that batch has to go: with little memory or nested columns, which have no fixed size, and
  // if the first rows may be enough.
  bool pieces = false;
  // After the probe a context takes a range of build rows instead of a range
  // of `left`, and emits the rows of it that the join keeps.
  bool tail = false;
  size_t tail_begin = 0, tail_end = 0;
  uint64_t tail_bytes = 0;
  // Of a join without keys: its filter for one row of the left side and for one build row, the most rows for its next block, and
  // where the pairs of each of them go.
  std::optional<PairFilter> for_left, for_build;
  uint32_t step = kRunRows;
  std::pmr::vector<uint32_t> places;
  bool in_runs = false;  // whether the range goes through ExpandRuns
  std::optional<RangeProbe> range;  // Only while the join has an order.
};

// Whether the conditions beside the keys are no error for any pair. Then a right semi or anti join can leave out the build rows that
// have a partner already.
bool FilterNeverThrows(const JoinPlan& plan) {
  return plan.filter && std::ranges::all_of(plan.filter->predicates, [](const auto& e) { return IsNonThrowingScanExpr(*e); });
}

// A right semi or anti join without other conditions only marks the build rows with a partner, lock-free, and emits them later. Goes
// on with the range of `p`, for a limited number of build rows. The chain of a key is passed over once its head is marked.
void MarkPartners(BuildStore& store, MatchedBits& matched, ProbeContext& p) {
  size_t visited = 0;
  while (p.lane < p.count && visited < kPairs) {
    if (p.lane == p.probed) {
      const auto n = std::min(kLookup, p.count - p.lane);
      p.probed += n;
      if (!store.ProbePartners(*p.left, p.begin + p.lane, n, p.lookup)) p.lane = p.probed;
      if (p.lane == p.probed) continue;
    }
    // The rows of one word. If the row `lane` has marked a part of its chain before, `next` is where to go on.
    const auto at = p.lane % kLookup, start = at / 64 * 64, first = p.lane - at, end = std::min(start + 64, at + p.probed - p.lane);
    auto word = p.lookup.partners[at / 64] & ~uint64_t{0} << (at % 64);
    for (; word && visited < kPairs; word &= word - 1) {
      const auto lane = start + static_cast<uint32_t>(std::countr_zero(word));
      const auto head = p.lookup.groups[lane];
      if (p.next == missing && matched.Test(head, std::memory_order_acquire)) continue;
      // Mark tail links before the chain head so another context only skips
      // the chain once every duplicate build row in it has been marked.
      auto cur = p.next == missing ? store.Next(head) : p.next;
      while (cur != missing && visited < kPairs) {
        matched.Set(cur, std::memory_order_relaxed);
        cur = store.Next(cur);
        ++visited;
      }
      p.next = cur;
      if (cur != missing) {
        p.lane = first + lane;
        return;
      }
      matched.Set(head, std::memory_order_release);
      ++visited;
    }
    p.lane = first + (word ? start + static_cast<uint32_t>(std::countr_zero(word)) : end);
  }
}

// One frame fits both gather and decode scratch. A partition that still exceeds
// the budget is joined in build chunks. Probe matches survive chunk boundaries
// in a sequential side file, so a hot key never needs an unbounded bitmap.
class GraceJoin {
  static constexpr size_t kPartitions = 16;
  static constexpr uint32_t kEmitRows = 4 * kPairs;
  static constexpr size_t kFramesAhead = 2;      // in each of several partitions that the join works on
  // What these leave for the next steps, at least. With less memory than that, they take an eighth of it. See NextFits().
  static constexpr uint64_t kLeftForOthers = 64 << 20;
  // If so many contexts wait for room for a batch, the next step is slower than the join. Then nobody takes more rows. Otherwise all contexts
  // would have a batch in the end, and get up for each place that becomes free.
  static constexpr size_t kMostBlocked = 4;
  struct SpillRow { uint32_t frame, row; };
  // The rows of one frame, grouped by bucket and in input order within each.
  struct FrameRows {
    explicit FrameRows(BudgetResource* r) : rows(r) {}
    std::span<const uint32_t> bucket(size_t i) const {
      return std::span(rows).subspan(begin[i], begin[i + 1] - begin[i]);
    }
    std::pmr::vector<uint32_t> rows;
    std::array<uint32_t, kPartitions + 2> begin{};
  };
  struct SpillBuffer {
    explicit SpillBuffer(BudgetResource* r) : frames(r), rows(r) {}
    std::pmr::vector<Batch> frames;
    std::pmr::vector<FrameRows> rows;
    bool build = false;
  };
  // Rows by a part of the hash of their key.
  struct KeyCounts : std::array<uint32_t, 32> {
    void Add(uint64_t hash) { ++(*this)[(hash >> 16) % size()]; }
    // Among how many rows with its key a row stands, on average. One key with half of the rows counts for much, and many others beside
    // it change little. This is a guess that can be wrong by a third.
    double RowsOfAKey() const {
      double rows = 0, squares = 0;
      for (const double count : *this) rows += count, squares += count * count;
      const double m = size();
      return rows ? (m * squares - rows * rows) / (m - 1) / rows : 0;
    }
  };
  struct Partition {
    std::optional<SpillFile> build, probe;
    uint64_t build_rows = 0;
    uint32_t build_frames = 0;
    std::optional<uint64_t> first_hash;
    bool different_hashes = false, null_keys = false;
    uint8_t depth = 0;
    KeyCounts keys{};  // of the build rows, if the join has a range
  };
  // What the join knows of the partition that it works on. It takes as many build rows as fit, a chunk, and goes over all probe rows with
  // them, frame by frame. Then it does the same with the next chunk.
  struct Active {
    explicit Active(BudgetResource* r) : matches(r), others(r), left_hits(r), read_hits(r), right_hits(r) {}
    // The chunk, and the tasks that build its index.
    SpillReader build_reader;
    std::optional<Batch> frame;
    std::optional<BuildStore> chunk;
    uint64_t chunk_rows = 0, chunk_begin = 0;
    size_t building = 0, next_build = 0, built = 0;
    bool chunk_ready = false;
    // The order of the rows of each key in the chunk, for a join with a range. Without it the join tests all rows of a key.
    std::optional<RangeSearch> search;
    bool wants_order = false;
    // The probe rows. Contexts take ranges of a frame while the next one is read.
    SpillReader probe_reader;
    std::optional<Batch> probe_frame, read_frame;
    bool probing = false, probe_done = false;
    uint32_t position = 0, published = 0, unmatched = 0;
    uint64_t probed_rows = 0, probed_pairs = 0;
    Copied matches;  // pairs, as the filter reads them if there is one
    Copied others;   // probe rows without a build row
    // Which rows have a partner. Those of the probe side go from one chunk to the next in a file.
    std::pmr::vector<std::byte> left_hits, read_hits;
    MatchedBits right_hits;
    std::optional<SpillFile> previous_hits, next_hits;
    uint64_t hit_offset = 0;
    // Build rows up to `tail` are taken by a context, and up to `tail_published` emitted. The copies between them hold `tail_bytes`.
    size_t tail = 0, tail_published = 0;
    uint64_t tail_bytes = 0;
    bool emitting = false;
  };
  // One of several partitions that the join works on side by side. All of its build rows are in one chunk. A context takes a whole frame of
  // probe rows, and nobody waits for the turn of its rows. See SideBySide().
  struct Lane : Active {
    Lane(Partition p, uint64_t bytes, const Active& sizes, BudgetResource* r)
        : Active(r), part(std::move(p)), need(bytes), frames(r) {
      matches = sizes.matches;
      others = sizes.others;
    }
    Partition part;
    const uint64_t need;   // of memory, for the chunk
    bool ready = false;    // whether the index is there
    bool starved = false;  // whether there was no memory for its rows
    std::pmr::deque<Batch> frames;  // that have been read and nobody has taken: of the build side until all are in the chunk, then of the probe side
    bool reading = false;
    size_t users = 0;  // contexts that have rows of it, also if these are only in a batch that waits to go out
  };
  // What a context has of such a partition.
  struct Hand {
    explicit Hand(BudgetResource* r) : matches(r), others(r), hits(r) {}
    std::shared_ptr<Lane> lane;
    bool loads = false;  // It fills the chunk, which one context does alone.
    bool whole = false;  // It has a frame of probe rows,
    bool sized = false;  // and has looked at how large these are.
    bool blocked = false;  // It has a batch, and there is no room for that in the next step.
    Copied matches, others;
    std::pmr::vector<std::byte> hits;
    uint32_t unmatched = 0;
  };
 public:
  // With `order` the rows come out with the number of their left row in one more column. The left rows get it when they are
  // read, and take it with them to disk.
  GraceJoin(const JoinPlan& plan, const std::shared_ptr<QueryBudget>& budget, const std::shared_ptr<BudgetResource>& resource, size_t contexts,
            const RestoredOrder* order, JoinReplaySteps steps, std::mutex& mutex)
      : plan_(plan), budget_(budget), resource_(resource), r_(resource.get()), order_(order), left_schema_(plan.left.plan->schema), probe_bytes_(std::min<uint64_t>(budget->state()->limit / 8, 1 << 20)),
        contexts_(budget->state()->limit / contexts >= steps.context_bytes ? contexts : 1), steps_(steps),
        filter_non_throwing_(FilterNeverThrows(plan)),
        holders_(std::max<size_t>(contexts_, std::min<size_t>(contexts, 4))), all_contexts_(contexts),
        roomy_(budget->state()->limit / contexts >= (4 << 20)), staged_(r_),
        buffer_(r_), flush_(r_), emitted_(plan, r_), parts_(r_), active_(r_), lanes_(r_), hands_(r_), mutex_(mutex) {
    auto& a = active_;
    const auto nleft = plan.left.plan->schema.fields.size();
    a.matches.AddMatches(plan);
    if (order_) {
      left_schema_.fields.push_back(order_->numbered().fields.back());
      a.matches.fixed += sizeof(int64_t);
      a.others.fixed += sizeof(int64_t);
    }
    for (size_t out = 0; out < plan.schema.fields.size(); ++out) {
      const auto& type = plan.schema.fields[out].type;
      const auto source = static_cast<uint32_t>(plan.output_columns.empty() ? out : plan.output_columns[out]);
      if (RightOnly(plan.type)) break;
      if (source < nleft) a.others.Add(a.others.left, source, type);
      else a.others.fixed += NullBytes(type);
    }
    // Rows with a number go out in the order of these, one partition after the other. Without a key all rows are in one partition.
    side_by_side_ = steps.side_by_side && contexts_ > 2 && !order_ && !plan.right_keys.empty();
  }

  ~GraceJoin() { Claim(0); }
  bool spilled() const { return spilled_; }
  bool settled() const { return settled_; }
  // The index has its memory now.
  void IndexIsBuilt() { if (claimed_.load(std::memory_order_relaxed)) Claim(0); }
  // Whether the store has the rows of the build side but not their integer keys.
  bool keys_wait() const { return keys_wait_; }
  void StartScanFilter(const JoinFilters& filters, const std::shared_ptr<BudgetResource>& resource) {
    // A covering-range observer can open its own gate while the build runs.
    if (filters.probe_gate) return;
    filter_key_ = plan_.right_keys[filters.keys.front().key];
    const auto& state = *budget_->state();
    size_t cap;
    {
      std::lock_guard lock(state.ledger->mutex);
      cap = std::min(state.limit / 64, (state.reservation - state.Used()) / 16);
    }
    if (cap < 8) return;
    std::array<int64_t, 32> sample;
    const auto n = filters.scan->SampleKeyBounds(filters.keys.front().source_column, sample);
    filter_ = std::allocate_shared<RuntimeFilter>(ResourceAllocator<RuntimeFilter>(resource),
        std::span(sample).first(n), build_rows_, cap, resource.get());
  }
  std::shared_ptr<const RuntimeFilter> TakeScanFilter() { return std::move(filter_); }

  // Return no result once the ordinary build finalization can open the gate.
  template<class Local>
  std::optional<InvokeResult> BuildInput(QueryState& q, size_t index, OutputState& right,
                                         BuildStore& store, Local local, JoinFilters* filters,
                                         const std::shared_ptr<BudgetResource>& resource,
                                         std::unique_lock<std::mutex>& lock) {
    if (JoinFlush(q, index)) return InvokeResult::Ready;
    if (io_ || (writing_ && (build_eof_ || !CanBufferDuringWrite()))) return InvokeResult::Waiting;
    if (flush_due_) return Flush(q, index);
    if (build_eof_ && may_settle_) {
      may_settle_ = false;
      settled_ = store.SettleInScan(staged_, range_, keys_, *filters, resource, q);
      if (q.IsTerminal()) return InvokeResult::Cancelled;
      if (settled_) {
        staged_.clear();
        return {};
      }
      spilled_ = true;
      AddPartitions(0);
      q.Wake();
      return InvokeResult::Ready;
    }
    if (!staged_.empty() && (spilled_ || build_eof_)) {
      if (spilled_) return WriteInput(q, index, true, lock);
      // The build side stays in memory now. So its integer keys can wait too, until all contexts take them out together.
      // What is left to do for a batch is so little that one step does it for all.
      keys_wait_ = contexts_ > 1 && store.CanDeferIntegerKeys();
      do {
        store.Append(staged_.front(), local(0).lookup, q, keys_wait_ || (contexts_ > 1 && store.HasHashedKeys()));
        staged_.pop_front();
      } while (keys_wait_ && !staged_.empty());
      return InvokeResult::Ready;
    }
    if (build_eof_ && !buffer_.frames.empty()) return Flush(q, index);
    if (build_eof_) return {};
    std::optional<Batch> batch;
    {
      std::lock_guard lock(right.mutex);
      batch = right.TakeBatch();
      if (auto* op = ProfileScope::Current(); op && batch) op->BuildInput(batch->num_rows());
      if (!batch && !right.finished) return InvokeResult::Waiting;
    }
    if (batch && batch->num_rows()) {
      staged_.push_back(*batch);
      build_rows_ += batch->num_rows();
      if (!spilled_) {
        for (auto key : plan_.right_keys) {
          const auto& col = Columns(*batch)[key];
          null_keys_ |= col.validity.size() != 0;
          // The join keeps a copy of texts that belong to somebody else.
          if (batch->schema().fields[key].type.has_byte_offsets() && !col.values.ChargedTo(*budget_))
            key_bytes_ += StringOffset(col, col.offset + batch->num_rows()) -
                          StringOffset(col, col.offset) + col.offset_width * batch->num_rows();
        }
        for (size_t c = 0; c < Columns(*batch).size(); ++c) {
          const auto& col = Columns(*batch)[c];
          owned_ &= col.ChargedTo(*budget_);
          staged_bytes_ += ColumnRangeBytes(batch->schema().fields[c].type, col, 0, batch->num_rows());
        }
        if (may_settle_ || steps_.always || budget_->state()->StaysShort([&] { return !MayFit(store, right); })) SettleOrSpill(store, filters);
      }
    } else if (!batch) {
      build_eof_ = true;
      if (build_rows_ && !spilled_ && !may_settle_ && budget_->state()->StaysShort([&] { return !Fits(q, store); })) SettleOrSpill(store, filters);
      if (!spilled_ && !may_settle_) store.ReserveStaged(staged_, q);
    }
    q.Wake();
    return InvokeResult::Ready;
  }

  template<class Local>
  InvokeResult Replay(QueryState& q, size_t index, OutputState& left, OutputState& out,
                      Local local, std::unique_lock<std::mutex>& lock) {
    ProfileScope replay(out.op);
    auto& a = active_;
    if (!lanes_.empty()) return *SideBySide(q, index, local(index), out, lock);
    if (a.building) {
      if (a.next_build == a.building) return Idle();
      const auto task = a.next_build++;
      auto& lookup = local(index).lookup;
      lock.unlock();
      {
        ProfileScope build(out.op, "HashJoin.Build", ProfilePhase::Build);
        a.chunk->Build(task, lookup, q);
      }
      lock.lock();
      if (q.IsTerminal()) return InvokeResult::Cancelled;
      if (++a.built == a.building) {
        a.next_build = a.built = a.building = 0;
        q.WakeBusy();
      }
      return InvokeResult::Ready;
    }
    if (a.probing) return ProbeRange(q, contexts_ == 1 ? 0 : index, a, local(contexts_ == 1 ? 0 : index), out, lock);
    if (a.emitting) return EmitRange(q, a, local(contexts_ == 1 ? 0 : index), out, lock);
    if (JoinFlush(q, index)) return InvokeResult::Ready;
    if (io_ || (writing_ && (probe_eof_ || !CanBufferDuringWrite()))) return Idle();
    if (flush_due_) return Flush(q, index);
    auto& p = local(0);
    if (p.pending) {
      {
        std::lock_guard lock(out.mutex);
        if (out.batch) return out.BlockProducer();
        out.batch.swap(p.pending);
        if (order_) out.batch_ordinal = 2 * pass_ + 1;
        out.CountOutput(out.batch->num_rows());
        out.Notify();
      }
      q.WakeBusy();
      return InvokeResult::Ready;
    }
    if (!probe_eof_) {
      ProfileScope probe(out.op, "HashJoin.Probe", ProfilePhase::Probe);
      if (!staged_.empty()) return WriteInput(q, index, false, lock);
      std::optional<Batch> batch;
      {
        std::lock_guard lock(left.mutex);
        batch = left.TakeBatch();
        if (auto* op = ProfileScope::Current(); op && batch) op->ProbeInput(batch->num_rows());
        if (!batch && !left.finished) return InvokeResult::Waiting;
      }
      if (!batch) probe_eof_ = true;
      else if (batch->num_rows()) staged_.push_back(std::move(*batch));
      // Only one more context has work here. The stages before this one can have news for others at the same moment, such as the turn of their
      // rows. This reaches them because whoever has rows or a part of a file does not rest: see the end of a turn in MakePipeline.
      q.WakeBusyAnd(1);
      return InvokeResult::Ready;
    }
    if (split_) {
      ProfileScope split(out.op, "HashJoin.Repartition");
      return SplitStep(q, index, lock);
    }
    if (!buffer_.frames.empty()) return Flush(q, index);
    if (side_by_side_ && !a.chunk && !a.build_reader.offset())
      if (const auto result = SideBySide(q, index, local(index), out, lock)) return *result;
    if (parts_.empty()) {
      {
        std::lock_guard lock(out.mutex);
        out.finished = true;
        out.Notify();
      }
      q.Wake();
      return InvokeResult::Finished;
    }
    auto& part = parts_.back();
    if (part.null_keys) return EmitNullKeys(q, index, a, part, p);
    if (!a.chunk && part.depth < 3 && part.different_hashes &&
        budget_->state()->StaysShort([&] { return Full(part.build_rows * BuildStore::kIndexRow + part.build->size()); })) {
      split_.emplace(std::move(part));
      parts_.pop_back();
      AddPartitions(split_->depth + 1);
      return InvokeResult::Ready;
    }
    if (!a.chunk_ready) return BuildChunk(q, index, a, part, p, out.op);
    ProfileScope probe(out.op, "HashJoin.Probe", ProfilePhase::Probe);
    if (a.probe_frame) {
      // Publish outer and membership rows only after all matches for this
      // frame, and only once all build chunks have contributed their hits.
      if (!part.build_rows && GatherLeft(q, a, *a.probe_frame, a.left_hits, a.others, a.unmatched, p)) return InvokeResult::Ready;
      a.probe_frame.reset();
      if (a.next_hits) return IO(q, index, [&a] { a.next_hits->Append(a.left_hits); });
    }
    if (a.read_frame) {
      a.probe_frame.swap(a.read_frame);
      a.left_hits.swap(a.read_hits);
      a.position = a.published = a.unmatched = 0;
      SizePairs(a, a.matches, *a.probe_frame);
      if (std::exchange(a.wants_order, false)) {
        a.search.emplace(plan_, *terms_, resource_, budget_, contexts_);
        if (!a.search->PrepareNow(a.chunk->batches(), static_cast<uint32_t>(a.chunk->row_count()), budget_->state()->Room(), q)) a.search.reset();
      }
      a.probing = true;
      const bool reads_on = contexts_ > 1 && !Pressure(0);
      // One context for each range. This one takes the first of them, unless it reads on.
      q.WakeBusyAnd((a.probe_frame->num_rows() - 1) / ProbeRows(a) + reads_on);
      if (reads_on) return ReadProbe(q, index, a, part);
      return InvokeResult::Ready;
    }
    if (!a.probe_done && part.probe) return ReadProbe(q, index, a, part);
    if (a.tail < a.right_hits.size()) {
      a.emitting = true;
      q.WakeBusyAnd((a.right_hits.size() - a.tail - 1) / kEmitRows);
      return InvokeResult::Ready;
    }
    a.search.reset();
    a.chunk.reset();
    ++pass_;
    a.chunk_ready = a.probe_done = false;
    a.tail = a.tail_published = a.hit_offset = 0;
    a.probe_reader = {};
    a.previous_hits.reset();
    if (a.next_hits) {
      a.previous_hits.emplace(std::move(*a.next_hits));
      a.next_hits.reset();
    }
    if (!part.build_rows) {
      part.probe.reset();
      a.build_reader = {};
      parts_.pop_back();
    }
    return InvokeResult::Ready;
  }

 private:
  // A step of a context while the join works on several partitions at once. Whoever makes work for others wakes as many, one fewer if it goes
  // on itself: each step but the last one returns Ready, or comes back from its read. Returns nothing if the partition that comes next has to go the
  // usual way, and no other is at work: it is too large for that, or the rows without a key are in it.
  std::optional<InvokeResult> SideBySide(QueryState& q, size_t index, ProbeContext& p, OutputState& out, std::unique_lock<std::mutex>& lock) {
    if (hands_.empty()) {
      hands_.reserve(all_contexts_);
      for (size_t i = 0; i < all_contexts_; ++i) hands_.emplace_back(r_);
    }
    auto& hand = hands_[index];
    if (hand.loads) return Load(q, index, hand, p, out.op, lock);
    if (p.tail) return GiveOutTail(q, hand, p, out, lock);
    if (p.pending) return GiveOut(q, index, hand, p, out, lock);
    if (hand.whole) return ProbeFrame(q, index, hand, p, out.op, lock);
    // Each context begins with another partition, so that they spread over them.
    for (size_t i = 0; i < lanes_.size(); ++i) {
      auto& lane = lanes_[(index + i) % lanes_.size()];
      if (lane->next_build < lane->building) return BuildPart(q, lane, p, out.op, lock);
      if (!lane->ready) continue;
      if (lane->emitting) {
        if (lane->tail == lane->right_hits.size()) continue;
        hand.lane = lane;
        ++lane->users;
        return GiveOutTail(q, hand, p, out, lock);
      }
      if (blocked_ >= kMostBlocked) continue;
      if (WantsRead(*lane)) return ReadAhead(q, index, lane);
      if (!lane->frames.empty()) {
        TakeFrame(hand, lane, p);
        WakeNext(q, *lane);
        return InvokeResult::Ready;
      }
    }
    return OpenLane(q, hand, out);
  }

  // Whether to read more probe rows of a partition. That goes on while there is memory, or if nobody has any.
  bool WantsRead(const Lane& lane) const {
    return !lane.probe_done && !lane.reading && lane.frames.size() < kFramesAhead &&
        (!frames_out_ || (!starved_ && budget_->state()->Room() / 4 >= ReadBytes()));
  }

  // Whoever takes something from a partition wakes another context if something is left.
  void WakeNext(QueryState& q, const Lane& lane) const { if (!lane.frames.empty() || WantsRead(lane)) q.WakeForWork(1); }

  // What the chunk of a partition takes, about. Each block of rows has a few columns of its own.
  uint64_t Need(const Partition& part) const {
    if (!part.build) return 0;
    return part.build->size() + part.build_rows * BuildStore::kIndexRow + part.build_frames * plan_.right.plan->schema.fields.size() * 2 * sizeof(Column);
  }
  // Whether the partition that comes next can go beside those at work.
  bool NextFits(const OutputState& out) {
    if (!side_by_side_ || starved_ || blocked_ >= kMostBlocked) return false;
    // Without rows on one side, nothing comes out of an inner join.
    while (plan_.type == JoinType::Inner && !parts_.empty() && !parts_.back().null_keys && !(parts_.back().build && parts_.back().probe)) parts_.pop_back();
    if (parts_.empty() || parts_.back().null_keys) return false;
    const auto& part = parts_.back();
    // An order of the rows of each key pays here, and that takes memory of its own.
    if (HasRange() && part.keys.RowsOfAKey() >= RangeSearch::kMany) return false;
    uint64_t all = Need(part), there = 0;
    for (const auto& lane : lanes_) all += lane->need, there += lane->ready ? lane->need : 0;
    // A sum keeps no rows. Other steps do, and a sort that has little memory meanwhile writes many small runs, which it has to merge later.
    const auto free = budget_->state()->Room() + there;
    const auto next = out.taker.lock();
    const auto share = next && next->Ready() ? free : std::max(free / 8, free - std::min(free, kLeftForOthers));
    return all <= std::min(free / 2, share);
  }

  // Takes one more partition.
  std::optional<InvokeResult> OpenLane(QueryState& q, Hand& hand, const OutputState& out) {
    if (!NextFits(out)) return lanes_.empty() ? std::nullopt : std::optional(Idle());
    auto& part = parts_.back();
    const auto need = Need(part);
    hand.lane = std::allocate_shared<Lane>(ResourceAllocator<Lane>(resource_), std::move(part), need, active_, r_);
    parts_.pop_back();
    lanes_.push_back(hand.lane);
    hand.loads = true;
    ++hand.lane->users;
    if (steps_.lanes) steps_.lanes->store(std::max(steps_.lanes->load(), lanes_.size()));
    if (NextFits(out)) q.WakeForWork(1);
    return InvokeResult::Ready;
  }

  // Puts the build rows of a partition into its chunk, one read after the other. Nobody else touches it until the index is there.
  InvokeResult Load(QueryState& q, size_t index, Hand& hand, ProbeContext& p, ProfileSlot* op, std::unique_lock<std::mutex>& lock) {
    auto& lane = *hand.lane;
    lock.unlock();
    size_t tasks = 0;
    try {
      if (steps_.part_fails && steps_.part_fails()) throw EngineError(ErrorCode::ResourceLimit, "refused by a test");
      if (lane.starved) throw EngineError(ErrorCode::ResourceLimit, "no memory for the rows of a join");
      ProfileScope build(op, "HashJoin.Build", ProfilePhase::Build);
      if (!lane.chunk) lane.chunk.emplace(plan_, r_, budget_->state());
      for (; !lane.frames.empty(); lane.frames.pop_front()) {
        const auto& frame = lane.frames.front();
        lane.matches.build_largest = std::max(lane.matches.build_largest, MaxRowBytes(frame, lane.matches.right, 0, frame.num_rows()));
        lane.matches.build_bytes += BatchBytes(frame, lane.matches.right, 0, frame.num_rows());
        lane.chunk->Append(frame, p.lookup, q);
        if (q.IsTerminal()) return InvokeResult::Cancelled;
        lane.chunk_rows += frame.num_rows();
        if (op) build.rows += frame.num_rows();
      }
      if (lane.chunk_rows < lane.part.build_rows) {
        q.StartIO(index, [this, &lane] {
          try {
            std::pmr::vector<Batch> pieces(r_);
            lane.build_reader.Next(*lane.part.build, plan_.right.plan->schema, budget_, ReadBytes(plan_.right.plan->schema), pieces);
            for (auto& piece : pieces) lane.frames.push_back(std::move(piece));
          } catch (const EngineError& error) {
            if (error.code() != ErrorCode::ResourceLimit) throw;
            lane.starved = true;
          }
          if (!lane.starved && lane.frames.empty()) throw EngineError(ErrorCode::IO, "missing join build frame");
        });
        return InvokeResult::Ready;
      }
      tasks = lane.chunk->Prepare(contexts_, nullptr, {}, q);
      if (tasks == 1) lane.chunk->Build(0, p.lookup, q);
      if (q.IsTerminal()) return InvokeResult::Cancelled;
      if (TrackMatchedRight(plan_.type)) lane.right_hits.Resize(lane.chunk->row_count());
    } catch (const EngineError& error) {
      if (error.code() != ErrorCode::ResourceLimit) throw;
      return GiveBack(hand, lock);
    }
    lock.lock();
    hand.loads = false;
    hand.lane.reset();
    --lane.users;
    lane.probe_done = !lane.part.probe;
    if (tasks > 1) lane.building = tasks;
    else lane.ready = true;
    if (tasks) q.WakeForWork(tasks - 1);
    EndIfDone(q, lane, lock);
    return InvokeResult::Ready;
  }

  // The partition did not fit after all. The rows are still in their files, so it goes the usual way, in chunks if it has to. So do all others
  // that have not begun.
  InvokeResult GiveBack(Hand& hand, std::unique_lock<std::mutex>& lock) {
    const auto lane = std::exchange(hand.lane, nullptr);
    hand.loads = false;
    lock.lock();
    GiveBack(lane, lock);
    return InvokeResult::Ready;
  }
  void GiveBack(const std::shared_ptr<Lane>& lane, std::unique_lock<std::mutex>& lock) {
    side_by_side_ = false;
    // Only once its memory is free: then it can come next, and has to fit.
    lock.unlock();
    lane->chunk.reset();
    lane->frames.clear();
    lock.lock();
    parts_.push_back(std::move(lane->part));
    std::erase(lanes_, lane);
  }

  InvokeResult BuildPart(QueryState& q, const std::shared_ptr<Lane>& of, ProbeContext& p, ProfileSlot* op, std::unique_lock<std::mutex>& lock) {
    const auto lane = of;  // `of` is in lanes_.
    const auto task = lane->next_build++;
    lock.unlock();
    bool starved = false;
    try {
      if (steps_.part_fails && steps_.part_fails()) throw EngineError(ErrorCode::ResourceLimit, "refused by a test");
      ProfileScope build(op, "HashJoin.Build", ProfilePhase::Build);
      lane->chunk->Build(task, p.lookup, q);
    } catch (const EngineError& error) {
      if (error.code() != ErrorCode::ResourceLimit) throw;
      starved = true;
    }
    lock.lock();
    if (q.IsTerminal()) return InvokeResult::Cancelled;
    lane->starved |= starved;
    if (++lane->built < lane->building) return InvokeResult::Ready;
    if (lane->starved) {
      GiveBack(lane, lock);
      return InvokeResult::Ready;
    }
    lane->ready = true;
    EndIfDone(q, *lane, lock);
    return InvokeResult::Ready;
  }

  // For somebody who finds no memory: partitions whose chunk is there but that nobody has begun to probe go back. Returns whether there were any.
  bool MakeRoom(std::unique_lock<std::mutex>& lock) {
    bool any = false;
    for (;;) {
      const auto at = std::ranges::find_if(lanes_, [](const auto& lane) { return lane->ready && lane->part.build && !lane->users && !lane->emitting; });
      if (at == lanes_.end()) return any;
      const auto lane = *at;
      lane->ready = false;  // So nobody begins with it meanwhile.
      GiveBack(lane, lock);
      any = true;
    }
  }

  // How many bytes to read at once, so that a read is worth its task.
  uint64_t ReadBytes() const { return std::clamp<uint64_t>(budget_->state()->limit / 128, 64 << 10, 1 << 20); }
  // But just one frame if its rows need much more memory than on disk.
  uint64_t ReadBytes(const Schema& schema) const { return RowsGrow(schema) ? 0 : ReadBytes(); }

  InvokeResult ReadAhead(QueryState& q, size_t index, const std::shared_ptr<Lane>& lane) {
    lane->part.build.reset();  // It cannot go back any more.
    lane->reading = true;
    ++lane->users;
    ++frames_out_;
    WakeNext(q, *lane);
    q.StartIO(index, [this, &q, lane] {
      std::pmr::deque<Batch> frames(r_);
      bool starved = false, ended = false;
      try {
        if (steps_.part_fails && steps_.part_fails()) throw EngineError(ErrorCode::ResourceLimit, "refused by a test");
        const auto begin = lane->probe_reader.offset();
        do {
          // Small pieces come as one batch. What the join makes of a batch is one, too, and small ones take more memory than their rows.
          auto frame = NextRows(lane->probe_reader, *lane->part.probe, left_schema_);
          if ((ended = !frame)) break;
          frames.push_back(std::move(*frame));
        } while (lane->probe_reader.offset() - begin < ReadBytes(left_schema_));
      } catch (const EngineError& error) {
        if (error.code() != ErrorCode::ResourceLimit) throw;
        std::unique_lock lock(mutex_);
        // If others have rows, they give back their memory soon, and then somebody reads on. Otherwise it tries again once.
        if (frames_out_ == 1 && frames.empty() && !MakeRoom(lock) && std::exchange(lane->starved, true)) throw;
        starved = frames_out_ > 1;
      }
      std::unique_lock lock(mutex_);
      lane->reading = false;
      --lane->users;
      --frames_out_;
      starved_ = starved;
      if (ended) lane->probe_done = true;
      frames_out_ += frames.size();
      for (auto& frame : frames) lane->frames.push_back(std::move(frame));
      EndIfDone(q, *lane, lock);
    });
    return InvokeResult::Ready;
  }

  void TakeFrame(Hand& hand, const std::shared_ptr<Lane>& lane, ProbeContext& p) {
    if (hand.lane != lane) {
      hand.lane = lane;
      hand.matches = lane->matches;
      hand.others = lane->others;
    }
    ++lane->users;
    hand.whole = true;
    hand.sized = false;
    hand.unmatched = 0;
    p.left = std::move(lane->frames.front());
    lane->frames.pop_front();
    p.begin = p.lane = p.probed = 0;
    p.count = static_cast<uint32_t>(p.left->num_rows());
    p.next = missing;
    p.candidates.clear();
    p.range.reset();
  }

  InvokeResult ProbeFrame(QueryState& q, size_t index, Hand& hand, ProbeContext& p, ProfileSlot* op, std::unique_lock<std::mutex>& lock) {
    lock.unlock();
    auto& lane = *hand.lane;
    try {
      ProfileScope probe(op, "HashJoin.Probe", ProfilePhase::Probe);
      if (!hand.sized) {
        if (op) probe.rows = p.count;
        SizePairs(lane, hand.matches, *p.left);
        hand.hits.assign(TrackMatchedLeft(plan_) ? p.count : 0, std::byte{});
        hand.sized = true;
      }
      if (steps_.batch_fails && steps_.batch_fails()) throw EngineError(ErrorCode::ResourceLimit, "refused by a test");
      if (p.lane < p.count || !p.candidates.empty()) {
        FindPairs(q, index, lane, hand.matches, hand.hits, p);
        if (p.pending && steps_.batch_waits) steps_.batch_waits();
        return InvokeResult::Ready;
      }
      if (GatherLeft(q, lane, *p.left, hand.hits, hand.others, hand.unmatched, p)) {
        if (steps_.batch_waits) steps_.batch_waits();
        return InvokeResult::Ready;
      }
    } catch (const EngineError& error) {
      // There was no memory for a batch. Its pairs are still there, so it can try again if another partition makes room.
      if (error.code() != ErrorCode::ResourceLimit) throw;
      lock.lock();
      if (!MakeRoom(lock)) throw;
      return InvokeResult::Ready;
    }
    // All batches of the frame are out now. Until then the partition has to stay: the join ends with the last one.
    p.left.reset();
    lock.lock();
    hand.whole = false;
    --lane.users;
    --frames_out_;
    starved_ = false;
    EndIfDone(q, lane, lock);
    return InvokeResult::Ready;
  }

  // Hands `p.pending` on, in this thread if the next step can take it here.
  InvokeResult GiveOut(QueryState& q, size_t index, Hand& hand, ProbeContext& p, OutputState& out, std::unique_lock<std::mutex>& lock) {
    const auto unblock = [&] { if (std::exchange(hand.blocked, false)) --blocked_; };  // It takes more rows itself.
    if (const auto next = out.taker.lock(); next && next->Ready()) {
      unblock();
      lock.unlock();
      const auto batch = *std::exchange(p.pending, std::nullopt);
      out.CountOutput(batch.num_rows());
      next->Take(q, index, batch);
      return InvokeResult::Ready;
    }
    {
      std::lock_guard output(out.mutex);
      if (out.Full()) {
        if (!std::exchange(hand.blocked, true)) ++blocked_;
        return out.BlockProducer();
      }
      out.CountOutput(p.pending->num_rows());
      out.PushBatch(*std::exchange(p.pending, std::nullopt));
      out.Notify();
    }
    unblock();
    return InvokeResult::Ready;
  }

  // The build rows that the join keeps, a range for each context. These go out in turn.
  InvokeResult GiveOutTail(QueryState& q, Hand& hand, ProbeContext& p, OutputState& out, std::unique_lock<std::mutex>& lock) {
    auto& lane = *hand.lane;
    const bool had = p.tail;
    const auto result = EmitRange(q, lane, p, out, lock);
    if (!lock.owns_lock() && steps_.batch_waits) steps_.batch_waits();
    if (!lock.owns_lock() || p.tail) return result;  // It has a range.
    if (had || result != InvokeResult::Ready) {
      --lane.users;
      EndIfDone(q, lane, lock);
    }
    return result;
  }

  // Under the lock. Once all probe rows of a partition have met its build rows, those without a partner can go out, and then it is done.
  void EndIfDone(QueryState& q, Lane& lane, std::unique_lock<std::mutex>& lock) {
    if (!lane.ready || !lane.probe_done || lane.users || !lane.frames.empty()) return;
    if (lane.tail_published < lane.right_hits.size()) {
      if (!std::exchange(lane.emitting, true)) q.WakeForWork((lane.right_hits.size() - 1) / kEmitRows);
      return;
    }
    const auto at = std::ranges::find(lanes_, &lane, [](const auto& of) { return of.get(); });
    if (at == lanes_.end()) return;
    const auto last = std::move(*at);
    lanes_.erase(at);
    // It takes a moment to give back the memory, and nobody needs the lock for that.
    lock.unlock();
    last->chunk.reset();
    last->part.probe.reset();
  }

  // What a context returns if there is nothing to do for it. With many of them, most parts have work for only a few. The others rest, and
  // each wake says how many of them it needs. With little memory one context does it all, and whoever is awake goes on for it the soonest.
  InvokeResult Idle() const { return contexts_ > 1 ? InvokeResult::Resting : InvokeResult::Waiting; }

  // A bitmap in the probe scan can settle some joins without an index. The last
  // row shows whether it does. Until then keep a build that is small beside the
  // limit, because other operators need memory too. Rows borrowed from Arrow
  // may keep far more memory alive than they show. Keys that are already too
  // far apart for any bitmap decide at once. With little memory for each
  // context, the scan that such a join leaves running takes what a sort needs.
  bool MaySettleLater(const BuildStore& store, const JoinFilters* filters) {
    const uint64_t limit = budget_->state()->limit;
    if (!roomy_ || !owned_ || staged_bytes_ > limit / 8 || Pressure(0) || !store.MaySettleInScan(filters)) return false;
    for (;; LookAtKeys(store)) {
      if (keys_ && !BuildStore::ExactFits(range_, RuntimeFilter::ExactShare(limit))) return false;
      if (ranged_ == staged_.size()) return true;
    }
  }

  // Those of one more batch.
  void LookAtKeys(const BuildStore& store) {
    store.VisitKeys(staged_[ranged_++], [&](int64_t value) { range_.Include(value); ++keys_; });
  }

  void SettleOrSpill(const BuildStore& store, const JoinFilters* filters) {
    may_settle_ = !steps_.always && MaySettleLater(store, filters);
    spilled_ = !may_settle_;
    Claim(0);
    if (spilled_) AddPartitions(0);
  }

  // What the index will take, from the decision to make it until it is there. Others leave that out when they look for free
  // memory, so they have to hear of it before this join looks at them. Before that it can still make room for them.
  void Claim(uint64_t bytes) {
    auto& all = budget_->state()->will_need;
    if (const auto old = claimed_.exchange(bytes); bytes > old) all.fetch_add(bytes - old);
    else if (bytes < old) all.fetch_sub(old - bytes);
  }

  // What the join finds free for its index, if `held` bytes of the used ones will be free by then. If its own rows and all others
  // take half of the limit, that is nothing.
  uint64_t FreeForIndex(uint64_t held = 0) const {
    const auto& state = *budget_->state();
    const uint64_t all = state.limit, used = std::min(state.Used(), all), below = std::min(held, used);
    // Until then the rows must still be able to go to disk.
    if (used - below >= all / 2 || (below && all - used < all / 8)) return 0;
    return all - (used - below);
  }

  // While rows come in, they can go to disk at any time. So wait unless Fits() will say no in any case: the sooner the join
  // begins to write, the less it waits for that. The stages below hold much of their memory until their last row is out, such
  // as a sort, and the index comes only after that.
  bool MayFit(const BuildStore& store, const OutputState& right) {
    const auto room = FreeForIndex(right.Held()) / 2;
    const auto fits = [&](uint64_t index) { return index + key_bytes_ + probe_bytes_ < room; };
    if (fits(store.IndexBytes(build_rows_, all_contexts_, null_keys_, nullptr))) return true;
    if (!store.SingleInteger() || null_keys_) return false;
    // With more rows it can still turn out that the keys lie close together. Often the first batch shows that they do not.
    for (;; LookAtKeys(store)) {
      if (keys_ && !fits(store.SlotBytes(build_rows_, range_))) return false;
      if (ranged_ == staged_.size()) return true;
    }
  }

  // With all rows, whether to keep them and make the index. That is for good: once the probe has begun, nothing of it can go to
  // disk. So leave half of what is free for the others. If some of these have claimed theirs already, all of it has to fit, and
  // an eighth of the limit beside it.
  bool Fits(const QueryState& q, const BuildStore& store) {
    const auto fits = [&](const KeyRange* range) {
      const auto index = store.IndexBytes(build_rows_, all_contexts_, null_keys_, range) + key_bytes_;
      Claim(index);
      const auto& state = *budget_->state();
      const auto free = FreeForIndex(), others = state.will_need.load() - claimed_.load();
      return index + probe_bytes_ < free / 2 && (!others || index + probe_bytes_ + others + state.limit / 8 < free);
    };
    if (fits(nullptr)) return !NeedsOrderOnDisk(q, store);
    if (!store.SingleInteger() || null_keys_) return false;
    // It takes a moment to look at all keys, so only if it matters.
    while (ranged_ < staged_.size()) LookAtKeys(store);
    return fits(&range_) && !NeedsOrderOnDisk(q, store);
  }

  bool HasRange() {
    if (!terms_known_) terms_ = RangeTerms::Find(plan_), terms_known_ = true;
    return terms_.has_value();
  }
  // Whether the rows and their index fit into memory, but not the order that a join with a range needs, and it would compare so many pairs
  // one by one that it is faster on disk. There each part has an order that fits. With very little memory, that would need more than there is.
  bool NeedsOrderOnDisk(const QueryState& q, const BuildStore& store) {
    if (build_rows_ < RangeSearch::kFewest || budget_->state()->limit < 1 << 19 || !HasRange()) return false;
    const auto fits = [&, order = RangeSearch::Bytes(*terms_, build_rows_)] {
      const auto index = claimed_.load(), free = FreeForIndex();
      // Until the search begins, the join and others take some more.
      return order <= (free - std::min(free, index)) / (RangeSearch::kShare + 1);
    };
    if (fits()) return false;
    if (store.SingleInteger() && !null_keys_) {  // The index can be much smaller than most are.
      while (ranged_ < staged_.size()) LookAtKeys(store);
      Claim(store.IndexBytes(build_rows_, all_contexts_, null_keys_, &range_) + key_bytes_);
      if (fits()) return false;
    }
    // To write a row and read it takes about as long as to compare 16 pairs, or 64 if the join can take them in runs because there is no
    // key. All threads compare pairs, and writing takes as long with several of them.
    const double pairs_for_a_row = (plan_.right_keys.empty() ? 64.0 : 16.0) * all_contexts_, known = KnownRows(*plan_.left.input), asking = known ? known : build_rows_;
    return asking * RowsOfAKey(q) > pairs_for_a_row * (asking + build_rows_);
  }
  // Among how many build rows with its key a row stands, on average. If there are many, it looks at a random part of them, and at how
  // many pairs of these have the same key. With 20 million rows that takes 20 ms and not 400.
  double RowsOfAKey(const QueryState& q) {
    if (plan_.right_keys.empty()) return static_cast<double>(build_rows_);
    if (rows_of_a_key_) return *rows_of_a_key_;
    const auto most = std::max<uint64_t>(RangeLimits().counted.load(std::memory_order_relaxed), build_rows_ / 256);
    const auto share = std::min(1.0, static_cast<double>(most) / static_cast<double>(build_rows_));
    std::pmr::vector<uint64_t> hashes(r_);
    hashes.reserve(std::min(most + most / 8 + 64, build_rows_));
    // Each row has the same chance, also beside one that was taken. Otherwise rows that come sorted by their key would seem to have fewer
    // partners.
    auto gap = [state = uint64_t{0}, scale = 1 / std::log1p(-share)]() mutable {
      const auto random = (Mix(state += 0x9e3779b97f4a7c15) >> 11) + 1;
      return static_cast<uint64_t>(std::log(static_cast<double>(random) * 0x1p-53) * scale);
    };
    uint64_t row = gap(), begin = 0;
    for (const auto& batch : staged_) {
      if (q.IsTerminal()) return 0;
      const auto end = begin + batch.num_rows();
      for (; row < end && hashes.size() < hashes.capacity(); row += 1 + gap()) {
        uint8_t valid;
        if (const auto hash = JoinHash(Columns(batch), batch.schema(), plan_.right_keys, static_cast<uint32_t>(row - begin), valid); valid) hashes.push_back(hash);
      }
      begin = end;
    }
    std::ranges::sort(hashes);
    double others = 0;  // that have the same key, for all of them together
    for (size_t i = 0, end; i < hashes.size(); i = end) {
      for (end = i + 1; end < hashes.size() && hashes[end] == hashes[i];) ++end;
      others += static_cast<double>(end - i) * static_cast<double>(end - i - 1);
    }
    return *(rows_of_a_key_ = 1 + others / std::max<double>(1, static_cast<double>(hashes.size())) / share);
  }

  void AddPartitions(uint8_t depth) {
    partition_base_ = parts_.size();
    parts_.resize(partition_base_ + kPartitions + 1);
    for (auto& part : std::span(parts_).subspan(partition_base_)) part.depth = depth;
    parts_[partition_base_].null_keys = true;
  }

  InvokeResult EmitNullKeys(QueryState& q, size_t index, Active& a, Partition& part, ProbeContext& p) {
    if (!part.probe && !part.build) {
      parts_.pop_back();
      ++pass_;
      return InvokeResult::Ready;
    }
    const bool build = !part.probe;
    return IO(q, index, [this, &a, &part, &p, build] {
      auto& file = build ? part.build : part.probe;
      auto& reader = build ? a.build_reader : a.probe_reader;
      const auto& input = build ? plan_.right.plan->schema : left_schema_;
      auto batch = reader.Next(*file, input, budget_);
      if (!batch) {
        file.reset();
        reader = {};
        return;
      }
      const bool right_only = RightOnly(plan_.type);
      const size_t nleft = plan_.left.plan->schema.fields.size();
      std::pmr::vector<Column> columns(r_);
      for (size_t out = 0; out < plan_.schema.fields.size(); ++out) {
        const auto source = plan_.output_columns.empty() ? out : plan_.output_columns[out];
        if (right_only) columns.push_back(Columns(*batch)[source]);
        else if ((source >= nleft) == build) columns.push_back(Columns(*batch)[build ? source - nleft : source]);
        else columns.push_back(NullColumn(budget_, plan_.schema.fields[out].type, batch->num_rows()));
      }
      if (order_) columns.push_back(Columns(*batch).back());
      p.pending = MakeSinkBatch(budget_, order_ ? order_->numbered() : plan_.schema, batch->num_rows(), columns);
    });
  }

  // Split only partitions with distinct hashes. Equal hashes, including a
  // dominant key isolated by an earlier split, go straight to chunked probing.
  InvokeResult SplitStep(QueryState& q, size_t index, std::unique_lock<std::mutex>& lock) {
    if (!staged_.empty()) return WriteInput(q, index, splitting_build_, lock);
    if (!buffer_.frames.empty() && !(splitting_build_ ? split_->build : split_->probe))
      return Flush(q, index);
    if (!split_->build && !split_->probe) {
      split_.reset();
      return InvokeResult::Ready;
    }
    splitting_build_ = split_->build.has_value();
    return IO(q, index, [this] {
      auto& file = splitting_build_ ? split_->build : split_->probe;
      const auto& schema = splitting_build_ ? plan_.right.plan->schema : left_schema_;
      if (auto batch = NextRows(split_reader_, *file, schema)) staged_.push_back(std::move(*batch));
      else {
        file.reset();
        split_reader_ = {};
      }
    });
  }

  bool Pressure(uint64_t estimate) const {
    const auto& state = *budget_->state();
    std::lock_guard lock(state.ledger->mutex);
    return state.Used() >= state.limit / 2 || estimate >= (state.limit - state.Used()) / 2;
  }

  // Whether something that holds `held` bytes and needs `estimate` more has to
  // be split, or to stop growing. Others, such as a collected result, can hold
  // half of the limit until the query ends. Going by Pressure() then splits
  // every partition down to a few rows and makes a chunk of each frame, which
  // reads all of its probe rows again. So take a share of what others leave.
  bool Full(uint64_t estimate, uint64_t held = 0) const {
    const auto& state = *budget_->state();
    const auto free = state.Room();
    if (state.Used() < state.limit / 2) return estimate >= free / 2;
    return held + estimate >= free / 4;
  }

  // Whether rows need much more memory than their bytes on disk once they are here. These are nested ones and those with nothing but Booleans.
  static bool RowsGrow(const Schema& schema) {
    const auto nested = [](const Field& field) { return field.type.is_nested(); };
    const auto one_bit = [](const Field& field) { return field.type == Type::Boolean; };
    return std::ranges::any_of(schema.fields, nested) || std::ranges::all_of(schema.fields, one_bit);
  }

  // The next rows of a file. With little memory they lie in pieces of a few hundred bytes, and each task for a read takes longer than to
  // join such a piece. So one task takes many of them, as one batch. If that does not fit, it is a single one.
  // Not for the build side: there, the size of a piece says how closely a chunk can fill the memory. And not for rows that need much more
  // memory than their bytes on disk once they are here, which are those without a key and those with nothing but Booleans.
  std::optional<Batch> NextRows(SpillReader& reader, const SpillFile& file, const Schema& schema) const {
    if (RowsGrow(schema)) return reader.Next(file, schema, budget_);
    const auto begin = reader.offset();
    try {
      std::pmr::vector<Batch> pieces(r_);
      reader.Next(file, schema, budget_, std::min<uint64_t>(64 << 10, budget_->state()->limit / 32), pieces);
      if (pieces.empty()) return {};
      if (pieces.size() == 1) return pieces.front();
      if (steps_.refuses && steps_.refuses()) throw EngineError(ErrorCode::ResourceLimit, "refused by a test");
      return JoinBatches(budget_, pieces);
    } catch (const EngineError& error) {
      if (error.code() != ErrorCode::ResourceLimit) throw;
    }
    reader = SpillReader(begin);
    return reader.Next(file, schema, budget_);
  }

  template<class Work> InvokeResult IO(QueryState& q, size_t index, Work work) {
    io_ = true;
    q.StartIO(index, [this, &q, work = std::move(work)]() mutable {
      work();
      io_ = false;
      q.WakeBusy();
    });
    return InvokeResult::Ready;
  }

  bool CanBufferDuringWrite() const {
    return budget_->state()->limit >= (64 << 20) && !Pressure(buffered_bytes_);
  }

  // Take the next slice of the input under the lock and assign its rows to
  // partitions outside it. A flush waits for every slice taken before it.
  InvokeResult WriteInput(QueryState& q, size_t index, bool build, std::unique_lock<std::mutex>& lock) {
    const Batch batch = staged_.front();
    const auto& keys = build ? plan_.right_keys : plan_.left_keys;
    // Include varlen payload bytes when bounding the input to a gather.
    const uint64_t first = input_offset_;
    const uint64_t frame_bytes = std::min<uint64_t>(1 << 20, budget_->state()->limit / 32);
    auto n = std::min<uint64_t>(32768, batch.num_rows() - first);
    uint64_t bytes;
    for (;;) {
      bytes = n * sizeof(SpillRow);
      bool overflow = false;
      for (size_t c = 0; c < Columns(batch).size(); ++c) {
        auto type = batch.schema().fields[c].type;
        const auto& col = Columns(batch)[c];
        if (type.has_byte_offsets()) {
          const auto width = type.offset_width();
          bytes += n * (1 + width);
          if (Dictionary(col)) {
            const StringColumnView view(col);
            uint64_t text_bytes = 0;
            const uint64_t limit32 = width == 4 ? uint64_t{INT32_MAX} : UINT64_MAX;
            for (uint64_t r = 0; r < n; ++r) {
              if (const auto s = view.Get(first + r)) text_bytes += s->size();
              if (text_bytes > limit32) { overflow = true; break; }
              if (n > 1 && bytes + text_bytes > frame_bytes) break;
            }
            bytes += text_bytes;
          } else {
            const auto row = col.offset + first;
            bytes += StringOffset(col, row + n) - StringOffset(col, row);
          }
        } else if (type.is_nested()) bytes += ColumnRangeBytes(type, col, first, n);
        else bytes += n * (1 + ValueBitWidth(type) / 8);
        if (overflow || (n > 1 && bytes > frame_bytes)) break;
      }
      if (n <= 1 || (!overflow && bytes <= frame_bytes)) break;
      n /= 2;
    }
    // Slice first so row indices remain representable for large imported batches.
    std::pmr::vector<Column> columns(r_);
    columns.reserve(Columns(batch).size() + size_t(order_ && !build && !split_));
    for (size_t c = 0; c < Columns(batch).size(); ++c) {
      const auto& col = Columns(batch)[c];
      if (Dictionary(col)) {
        const StringColumnView view(col);
        columns.push_back(MakeStrings(budget_, n, batch.schema().fields[c].type.offset_width(),
                                      [&](size_t i) { return view.Get(first + i); }));
      } else {
        auto sliced = col;
        sliced.offset += first;
        columns.push_back(std::move(sliced));
      }
    }
    const bool numbers = order_ && !build && !split_;
    if (numbers) {
      auto rows = MutableBuffer::Allocate(budget_, n * sizeof(int64_t));
      std::iota(reinterpret_cast<int64_t*>(rows.data()), reinterpret_cast<int64_t*>(rows.data()) + n, next_row_);
      columns.push_back({std::move(rows).Freeze(), {}});
      next_row_ += n;
      bytes += n * sizeof(int64_t);
    }
    auto slice = MakeSinkBatch(budget_, numbers ? left_schema_ : batch.schema(), n, columns);
    input_offset_ += n;
    if (input_offset_ == batch.num_rows()) {
      staged_.pop_front();
      input_offset_ = 0;
    }
    const auto frame = buffer_.frames.size();
    buffer_.frames.push_back(slice);
    buffer_.rows.emplace_back(r_);
    buffer_.build = build;
    buffered_bytes_ += bytes;
    // Limit both the gathers and the lifetime of large backing allocations
    // held by short slices. Flush all buckets together to release every input.
    // The frames of a partition that is split hold no more than their rows.
    const auto target = std::min<uint64_t>(8 << 20, budget_->state()->limit / 64);
    if (buffered_bytes_ >= target || buffer_.frames.size() >= 64 ||
        budget_->state()->StaysShort([&] { return split_ ? Full(buffered_bytes_) : Pressure(buffered_bytes_); })) flush_due_ = true;
    const auto depth = parts_.back().depth;
    auto* filter = build && !split_ ? filter_.get() : nullptr;
    const bool counts_keys = build && HasRange();
    ++assigning_;
    if (contexts_ > 1) {
      if (!flush_due_ && (!staged_.empty() || !(build ? build_eof_ : probe_eof_))) q.WakeBusyAnd(1);
      lock.unlock();
    }

    const bool keep_nulls = build ? (KeepUnmatchedRight(plan_.type) || plan_.type == JoinType::RightAnti) :
        (KeepUnmatchedLeft(plan_.type) || plan_.type == JoinType::LeftAnti);
    // One bucket for each partition, one for null keys, and one for dropped rows.
    std::array<uint32_t, kPartitions + 2> counts{};
    std::array<uint64_t, kPartitions> first_hash{};
    std::array<bool, kPartitions> different{};
    std::array<KeyCounts, kPartitions> of_keys{};
    std::pmr::vector<uint8_t> buckets(n, r_);
    const auto assign = [&](uint32_t i, uint64_t hash, bool valid) {
      size_t bucket = keep_nulls ? kPartitions : kPartitions + 1;
      if (valid) {
        bucket = (depth ? Mix(hash + depth) : hash) % kPartitions;
        if (!counts[bucket]) first_hash[bucket] = hash;
        else different[bucket] |= first_hash[bucket] != hash;
        if (counts_keys) of_keys[bucket].Add(hash);
      }
      buckets[i] = static_cast<uint8_t>(bucket);
      ++counts[bucket];
    };
    const auto& schema = slice.schema();
    const auto type = keys.empty() ? Type::Boolean : schema.fields[keys.front()].type;
    if (keys.empty()) {  // Each row can meet all others, so they stay together.
      for (uint32_t i = 0; i < n; ++i) assign(i, 0, true);
    } else if (keys.size() == 1 && (type == Type::Int32 || type == Type::Int64)) {
      const auto& key = columns[keys.front()];
      const auto hash = [&]<class T>() {
        const auto* values = key.values.data() + key.offset * sizeof(T);
        const auto* valid = key.validity.size() ? reinterpret_cast<const uint8_t*>(key.validity.data()) : nullptr;
        for (uint32_t i = 0; i < n; ++i) {
          const auto value = swiss_util::SafeLoadAs<T>(values + i * sizeof(T));
          assign(i, Mix(UINT64_C(0x9e3779b97f4a7c15) + uint64_t(value)),
                 !valid || bits::GetBit(valid, key.offset + i));
        }
      };
      if (type == Type::Int32) hash.template operator()<int32_t>();
      else hash.template operator()<int64_t>();
    } else {
      for (uint32_t i = 0; i < n; ++i) {
        uint8_t valid;
        const auto hash = JoinHash(columns, schema, keys, i, valid);
        assign(i, hash, valid);
      }
    }
    FrameRows rows(r_);
    for (size_t i = 0; i <= kPartitions; ++i) rows.begin[i + 1] = rows.begin[i] + counts[i];
    rows.rows.resize(rows.begin.back());
    auto next = rows.begin;
    for (uint32_t i = 0; i < n; ++i)
      if (buckets[i] <= kPartitions) rows.rows[next[buckets[i]]++] = i;
    uint64_t distinct = 0;
    if (filter) {
      const auto& col = columns[filter_key_];
      const auto key_type = schema.fields[filter_key_].type;
      const auto key = [&](uint32_t i) -> int64_t {
        if (key_type == Type::Int64) return Read<int64_t>(col, i);
        return static_cast<int64_t>(KeyValue(key_type, col, i));
      };
      std::array<int64_t, 256> values;
      size_t count = 0;
      for (uint32_t i = 0; i < n; ++i) {
        if (Valid(col, i)) values[count++] = key(i);
        if (count == values.size() || (count && i + 1 == n)) {
          distinct += filter->InsertRangeAtomic(std::span(values).first(count));
          count = 0;
        }
      }
    }

    if (contexts_ > 1) lock.lock();
    buffer_.rows[frame] = std::move(rows);
    if (filter) filter->AddDistinct(distinct);
    if (build) for (size_t i = 0; i < kPartitions; ++i) {
      if (!counts[i]) continue;
      auto& part = parts_[partition_base_ + kPartitions - i];
      if (!part.first_hash) part.first_hash = first_hash[i];
      part.different_hashes |= different[i] || *part.first_hash != first_hash[i];
      if (counts_keys) std::ranges::transform(part.keys, of_keys[i], part.keys.begin(), std::plus<>());
    }
    --assigning_;
    // The next step does a flush that is due. Another thread begins to write at once then, and needs the memory that this
    // step still holds.
    return InvokeResult::Ready;
  }

  Column GatherSpillColumn(std::span<const Batch> frames, size_t c, std::span<const SpillRow> rows) const {
    const auto type = frames.front().schema().fields[c].type;
    std::pmr::vector<const Column*> inputs(r_);
    bool nullable = false;
    auto width = Columns(frames.front())[c].value_width;
    for (const auto& batch : frames) {
      const auto& col = Columns(batch)[c];
      inputs.push_back(&col);
      nullable |= col.validity.size() != 0;
      if (col.value_width != width) width = 0;
    }
    if (type.is_nested()) return PackCells(budget_, type, rows.size(), [&](size_t i) {
      auto [frame, row] = rows[i];
      return CellAt(type, *inputs[frame], row);
    });
    if (type.has_byte_offsets()) return MakeStrings(budget_, rows.size(), type.offset_width(), [&](size_t i) {
      auto [f, row] = rows[i];
      return StringAt(*inputs[f], row);
    });
    const auto bitmap = (rows.size() + 7) / 8;
    MutableBuffer validity;
    auto fill_bits = [&](MutableBuffer& buffer, auto bit) {
      auto* out = reinterpret_cast<uint8_t*>(buffer.data());
      std::memset(out, 0, bitmap);
      for (size_t i = 0; i < rows.size(); ++i) {
        auto [f, row] = rows[i];
        bits::SetBitTo(out, i, bit(*inputs[f], row));
      }
    };
    if (nullable) {
      validity = MutableBuffer::Allocate(budget_, bitmap);
      fill_bits(validity, Valid);
    }
    const auto bytes = width ? width : ValueBitWidth(type) / 8;
    auto values = MutableBuffer::Allocate(budget_, bytes ? rows.size() * bytes : bitmap);
    auto gather = [&]<size_t N>() {
      auto* out = values.data();
      // A single source frame has a uniform physical width. Its values
      // can be gathered directly, including narrow decimal payloads.
      if (inputs.size() == 1) {
        const auto& col = *inputs.front();
        const auto* base = col.values.data() + col.offset * N;
        for (auto ref : rows) {
          std::memcpy(out, base + size_t(ref.row) * N, N);
          out += N;
        }
        return;
      }
      for (auto [f, row] : rows) {
        const auto& col = *inputs[f];
        if constexpr (N == 16) {
          if (col.value_width) {
            const Int128 value = KeyValue(type, col, row);
            std::memcpy(out, &value, N);
            out += N;
            continue;
          }
        }
        std::memcpy(out, col.values.data() + (col.offset + row) * N, N);
        out += N;
      }
    };
    VisitPayloadWidth(bytes, [&]<size_t N>() {
      if constexpr (N == 0) fill_bits(values, [](const Column& col, uint32_t i) {
        return bits::GetBit(reinterpret_cast<const uint8_t*>(col.values.data()), col.offset + i);
      });
      else gather.template operator()<N>();
    });
    return {std::move(values).Freeze(), std::move(validity).Freeze(), 0, width};
  }

  InvokeResult Flush(QueryState& q, size_t index) {
    // The end of the write, or the context that assigns the last slice, goes on
    // with the flush.
    if (writing_ || assigning_) {
      flush_due_ = true;
      return InvokeResult::Waiting;
    }
    flush_due_ = false;
    buffered_bytes_ = 0;
    writing_ = true;
    flush_.frames.swap(buffer_.frames);
    flush_.rows.swap(buffer_.rows);
    flush_.build = buffer_.build;
    // Leave a context to go on partitioning and an I/O thread for the scans. A
    // tight budget has no room for several gathers at once.
    flush_helpers_ = 0;
    if (budget_->state()->limit >= (64 << 20) && q.io_threads() > 2 && contexts_ > 2)
      flush_helpers_ = std::min<size_t>({contexts_ - 2, q.io_threads() - 2, 3});
    unwritten_ = kPartitions + 1;
    next_bucket_ = 0;
    q.StartIO(index, [this, &q] { WriteBuckets(q); });
    if (contexts_ > 1 && budget_->state()->limit >= (64 << 20)) q.WakeBusyAnd(flush_helpers_ + 1);
    return InvokeResult::Ready;
  }

  // Each bucket has its own file, so several contexts can write one flush.
  // Only one flush is live, which keeps the rows of every file in input order.
  bool JoinFlush(QueryState& q, size_t index) {
    if (!writing_ || !flush_helpers_ || next_bucket_ >= kPartitions + 1) return false;
    --flush_helpers_;
    q.StartIO(index, [this, &q] { WriteBuckets(q); });
    return true;
  }

  void WriteBuckets(QueryState& q) {
    std::pmr::vector<Column> gathered(r_);
    std::pmr::vector<SpillRow> rows(r_);
    // Claiming a bucket acquires the flush it belongs to. A task that starts
    // late may serve the next flush instead.
    for (size_t i; (i = next_bucket_.fetch_add(1)) < kPartitions + 1;) {
      if (q.IsTerminal()) return;
      const auto& frames = flush_.frames;
      size_t count = 0;
      for (const auto& frame : flush_.rows) count += frame.bucket(i).size();
      if (count) {
        rows.clear();
        rows.reserve(count);
        for (uint32_t frame = 0; frame < frames.size(); ++frame)
          for (auto row : flush_.rows[frame].bucket(i)) rows.push_back({frame, row});
        const auto& schema = frames.front().schema();
        auto& part = parts_[partition_base_ + kPartitions - i];
        auto& file = flush_.build ? part.build : part.probe;
        if (!file) file.emplace(r_->ledger());
        if (frames.size() == 1 && rows.size() == frames.front().num_rows())
          SpillWriter::Write(*file, frames.front(), budget_);
        else {
          gathered.clear();
          for (size_t c = 0; c < schema.fields.size(); ++c)
            gathered.push_back(GatherSpillColumn(frames, c, rows));
          SpillWriter::Write(*file, MakeSinkBatch(budget_, schema, rows.size(), gathered), budget_);
          gathered.clear();
        }
        if (flush_.build) part.build_rows += rows.size(), ++part.build_frames;
      }
      if (unwritten_.fetch_sub(1) == 1) {
        flush_.frames.clear();
        flush_.rows.clear();
        writing_ = false;
        q.WakeBusy();
      }
    }
  }

  // Every context can hold a batch, so bound them together by the limit. More of them than holders_ can wait in the
  // next steps if there are few cores: for each context one until its turn comes, and one that a later step works with.
  // So the last part of the memory has room for these. That is an eighth of the limit for their rows, and what a batch
  // takes without any row, which can be more if it has many columns.
  uint64_t PairShare() const {
    const uint64_t limit = budget_->state()->limit, free = budget_->state()->Available();
    const auto last = limit / 8 + 2 * all_contexts_ * plan_.schema.fields.size() * sizeof(Column);
    const auto large = free > last ? (free - last) / 4 : 0;
    return std::min(limit / 16 / holders_, std::max(large, free / 4 / all_contexts_));
  }

  void SizePairs(const Active& a, Copied& batch, const Batch& frame) const {
    const auto rows = frame.num_rows();
    batch.largest = batch.fixed + batch.build_largest + MaxRowBytes(frame, batch.left, 0, rows);
    const auto typical = batch.fixed + BatchBytes(frame, batch.left, 0, rows) / rows +
                         batch.build_bytes / std::max<uint64_t>(a.chunk->row_count(), 1);
    // Leave some room, or half of the batches would hand a few pairs over to another one.
    batch.pairs = std::clamp<uint64_t>(PairShare() / 16 * 15 / typical, 1, kPairs);
  }

  InvokeResult BuildChunk(QueryState& q, size_t index, Active& a, Partition& part, ProbeContext& p, ProfileSlot* op) {
    ProfileScope build(op, "HashJoin.Build", ProfilePhase::Build);
    if (!a.chunk) {
      part.different_hashes = false;  // Subsequent chunks share one probe match history.
      a.chunk_begin = a.build_reader.offset();
      a.wants_order = terms_ && part.keys.RowsOfAKey() >= RangeSearch::kMany;
      a.chunk.emplace(plan_, r_, budget_->state());
      a.matches.build_largest = a.matches.build_bytes = 0;
    }
    if (a.frame) {
      if (op) build.rows = a.frame->num_rows();
      a.matches.build_largest = std::max(a.matches.build_largest, MaxRowBytes(*a.frame, a.matches.right, 0, a.frame->num_rows()));
      a.matches.build_bytes += BatchBytes(*a.frame, a.matches.right, 0, a.frame->num_rows());
      a.chunk->Append(*a.frame, p.lookup, q);
      // Each step on the index stops where it is if the query ends, by a LIMIT or an error in another thread. After that
      // the index can have keys outside the range that it knows, so nothing may use it.
      if (q.IsTerminal()) return InvokeResult::Cancelled;
      part.build_rows -= a.frame->num_rows();
      a.chunk_rows += a.frame->num_rows();
      a.frame.reset();
    }
    const uint64_t index_bytes = plan_.right_keys.empty() ? 0 : BuildStore::kIndexRow;
    const auto row_bytes = a.wants_order ? RangeSearch::RowBytes(*terms_, index_bytes) : index_bytes;
    if (part.build_rows && (!a.chunk_rows || !Full(a.chunk_rows * row_bytes, a.build_reader.offset() - a.chunk_begin))) {
      return IO(q, index, [&] {
        a.frame = a.build_reader.Next(*part.build, plan_.right.plan->schema, budget_);
        if (!a.frame) throw EngineError(ErrorCode::IO, "missing join build frame");
      });
    }
    if (!part.build_rows) part.build.reset();
    const auto count = a.chunk->Prepare(contexts_, nullptr, {}, q);
    if (q.IsTerminal()) return InvokeResult::Cancelled;
    if (count == 1) a.chunk->Build(0, p.lookup, q);
    else a.building = count;
    if (q.IsTerminal()) return InvokeResult::Cancelled;
    if (a.building) q.WakeBusyAnd(a.building - 1);
    if (TrackMatchedRight(plan_.type)) a.right_hits.Resize(a.chunk->row_count());
    if (part.build_rows && TrackMatchedLeft(plan_))
      a.next_hits.emplace(r_->ledger());
    a.chunk_rows = a.probed_rows = a.probed_pairs = 0;
    a.chunk_ready = true;
    return InvokeResult::Ready;
  }

  Batch Gather(const Active& a, const Batch& left, std::span<const Pair> pairs, const QueryState& q) {
    auto rows = *a.chunk->Gather(budget_, *r_, plan_.schema, left, pairs, q);
    if (!order_) return rows;
    const auto& from = Columns(left).back();
    auto numbers = MutableBuffer::Allocate(budget_, pairs.size() * sizeof(int64_t));
    auto* out = reinterpret_cast<int64_t*>(numbers.data());
    for (const auto pair : pairs) *out++ = Read<int64_t>(from, pair.left);
    std::pmr::vector<Column> columns(Columns(rows).begin(), Columns(rows).end(), r_);
    columns.push_back({std::move(numbers).Freeze(), {}});
    return MakeSinkBatch(budget_, order_->numbered(), pairs.size(), columns);
  }

  // Of an outer, semi or anti join: the next left rows of a frame that go out by themselves, from `next` on, as `p.pending`. Comes once the
  // whole frame has met all build rows. Returns whether there were any.
  bool GatherLeft(QueryState& q, const Active& a, const Batch& frame, std::span<const std::byte> hits, Copied& others, uint32_t& next, ProbeContext& p) {
    if (!KeepUnmatchedLeft(plan_.type) && !LeftOnly(plan_.type)) return false;
    if (!next) SizePairs(a, others, frame);
    p.result.clear();
    auto end = next;
    while (end < hits.size() && p.result.size() < others.pairs) {
      const auto row = end++;
      if ((hits[row] != std::byte{}) == (plan_.type == JoinType::LeftSemi)) p.result.push_back({row, missing});
    }
    if (p.result.empty()) return false;
    const auto count = FitPairs(others, *a.chunk, frame, p.result, PairShare(), others.largest);
    if (count < p.result.size()) end = p.result[count].left;
    p.result.resize(count);
    p.pending = Gather(a, frame, p.result, q);
    next = end;
    return true;
  }

  InvokeResult ReadProbe(QueryState& q, size_t index, Active& a, Partition& part) {
    return IO(q, index, [this, &a, &part] {
      a.read_frame = NextRows(a.probe_reader, *part.probe, left_schema_);
      // The numbers in a file grow, so a limit can have enough by now.
      if (a.read_frame && order_ && Read<int64_t>(Columns(*a.read_frame).back(), 0) > order_->last_number()) a.read_frame.reset();
      if (!a.read_frame) { a.probe_done = true; return; }
      if (!TrackMatchedLeft(plan_)) return;
      a.read_hits.assign(a.read_frame->num_rows(), std::byte{});
      // The pass before this one stopped behind the last row that a limit wants. Where exactly depends on how many pieces were read at once.
      // Nobody wants the rows that it has not seen.
      if (a.previous_hits && a.hit_offset < a.previous_hits->size())
        a.previous_hits->Read(a.hit_offset, std::span(a.read_hits).first(std::min<uint64_t>(a.read_hits.size(), a.previous_hits->size() - a.hit_offset)));
      a.hit_offset += a.read_hits.size();
    });
  }

  // Ranges publish in order, one batch at a time, so a range that expands to
  // several batches holds up the ranges after it. A range much smaller than a
  // batch costs a handoff for few rows. Aim for one batch per range, going by
  // the matches of the ranges already published from this build chunk.
  uint32_t ProbeRows(const Active& a) const {
    if (!a.probed_rows) return steps_.rows;
    const auto rows = a.matches.pairs * a.probed_rows / std::max(a.probed_pairs, a.probed_rows);
    // Where a row has many partners, few of them make a batch. The other contexts would wait for each further batch of a longer range.
    return rows < steps_.rows ? std::max<uint64_t>(rows, std::min<uint32_t>(steps_.rows, 16)) : rows / steps_.rows * steps_.rows;
  }

  // Finds the next candidates in a chunk whose keys can have an order. A row whose key has one only gets the build rows in its range.
  void SearchRange(QueryState& q, size_t context, Active& a, ProbeContext& p) {
    const bool skip_matched = RightOnly(plan_.type) && filter_non_throwing_;
    // One match settles a row of a semi or anti join.
    const bool one_is_enough = LeftOnly(plan_.type) && a.search->rest(true).predicates.empty();
    auto& r = *p.range;
    if (p.candidates.empty()) r.all_ordered = r.all_exact = true;
    p.candidates.reserve(a.matches.pairs);  // Nothing may allocate while there is a Reading.
    size_t visited = 0;
    const auto goes_on = [&] { return p.candidates.size() < a.matches.pairs && visited < kPairs * 4; };
    while (p.lane < p.count && goes_on()) {
      if (p.lane == p.probed) {
        const auto n = std::min(kLookup, p.count - p.lane);
        a.chunk->Probe(*p.left, p.begin + p.lane, n, p.lookup);
        p.probed += n;
        r.bound = a.search->Bind(context, *p.left, p.begin + p.lane, n);
        r.enters = true;
      }
      uint32_t key = missing, tested = 0;  // that ended with so many rows tested one by one
      {
        const auto reading = a.search->Read(context);
        if (!reading && !r.enters && r.stop) {
          // The query took the memory of the order back in the middle of this row. Go through all rows of the key, without those before.
          r.after = {KeyOf(a, r.last), r.last};
          r.place = r.stop = 0;
          p.next = p.lookup.groups[p.lane % kLookup];
        }
        while (p.lane < p.probed && !tested && goes_on()) {
          const auto row = p.begin + p.lane, lane = p.lane % kLookup, head = p.lookup.groups[lane];
          if (std::exchange(r.enters, false)) {
            r.place = r.stop = r.tested = 0;
            r.after.reset();
            p.next = head;
            if (const auto found = reading && head != missing && *r.bound ? a.search->Find(reading, head, lane) : std::nullopt) {
              r.place = found->begin, r.stop = found->end, r.exact = found->exact;
              if (r.place < r.stop && one_is_enough && r.exact) r.stop = r.place + 1;
              p.next = r.place < r.stop ? a.search->RowAt(reading, r.place) : missing;
            }
          }
          if (LeftOnly(plan_.type) && a.left_hits[row] != std::byte{}) p.next = missing;
          if (p.next != missing && r.stop) {
            // All that the order has for the row, as far as there is room.
            const auto end = static_cast<uint32_t>(std::min<size_t>(r.stop, r.place + a.matches.pairs - p.candidates.size()));
            visited += end - r.place;
            for (; r.place < end; ++r.place) {
              const auto build_row = a.search->RowAt(reading, r.place);
              if (!skip_matched || !a.right_hits.Test(build_row)) p.candidates.push_back({row, build_row});
            }
            r.last = a.search->RowAt(reading, end - 1);
            r.all_exact &= r.exact;
            p.next = end < r.stop ? a.search->RowAt(reading, end) : missing;
          } else if (p.next != missing) {
            ++visited;
            const bool known = r.after && std::pair(KeyOf(a, p.next), p.next) <= *r.after;
            if (!known && (!skip_matched || !a.right_hits.Test(p.next))) p.candidates.push_back({row, p.next});
            r.all_ordered = false;
            ++r.tested;
            p.next = a.chunk->Next(p.next);
          }
          if (p.next == missing) {
            if (r.tested >= RangeSearch::kFewest) key = head, tested = r.tested;
            r.enters = true;
            ++p.lane;
          }
        }
      }
      if (tested) a.search->TestedKey(context, key, tested, q, [&](uint32_t build_row) { return a.chunk->Next(build_row); });
    }
  }
  // By what the order goes, for a row of the chunk.
  static int64_t KeyOf(const Active& a, uint32_t build_row) {
    const auto [batch, row] = a.chunk->RowOf(build_row);
    return a.search->KeyOf(a.chunk->BatchAt(batch), row);
  }

  InvokeResult ProbeRange(QueryState& q, size_t context, Active& a, ProbeContext& p, OutputState& out,
                          std::unique_lock<std::mutex>& lock) {
    if (p.left && (p.pending || (p.lane == p.count && p.candidates.empty()))) {
      if (p.begin != a.published) return InvokeResult::OutputBlocked;
      if (p.pending) {
        std::lock_guard output(out.mutex);
        if (out.batch) return out.BlockProducer();
        out.batch.swap(p.pending);
        if (order_) out.batch_ordinal = 2 * pass_;
        out.CountOutput(out.batch->num_rows());
        out.Notify();
      }
      if (p.lane == p.count && p.candidates.empty()) {
        a.published += p.count;
        a.probed_rows += p.count;
        a.probed_pairs += p.pairs;
        p.left.reset();
        if (a.published == a.probe_frame->num_rows()) a.probing = false;
      }
      q.WakeBusy();
      return InvokeResult::Ready;
    }
    const bool fresh = !p.left;
    if (fresh) {
      if (a.position == a.probe_frame->num_rows()) return Idle();
      p.left = a.probe_frame;
      p.begin = a.position;
      if (steps_.together && a.position != a.published) ++*steps_.together;
      p.count = std::min<uint64_t>(ProbeRows(a), a.probe_frame->num_rows() - a.position);
      a.position += p.count;
      p.lane = p.probed = 0;
      p.pairs = 0;
      p.next = missing;
      p.candidates.clear();
      p.range.reset();
      if (a.search && a.search->ready()) p.range.emplace();
    }
    // Each range owns its lookup scratch and left-hit bytes through publication.
    // With one scratch context, any executor context may drive it under the lock.
    if (contexts_ > 1) lock.unlock();
    ProfileScope probe(out.op, "HashJoin.Probe", ProfilePhase::Probe);
    if (fresh && out.op) probe.rows = p.count;
    FindPairs(q, context, a, a.matches, a.left_hits, p);
    return InvokeResult::Ready;
  }

  // Goes on with the rows of `p` and makes a batch of pairs, if it finds some. `hits` gets the left rows that have a partner, if the join wants
  // to know them. Takes no lock: nobody else has these rows.
  void FindPairs(QueryState& q, size_t context, Active& a, const Copied& matches, std::span<std::byte> hits, ProbeContext& p) {
    const bool right_only = RightOnly(plan_.type);
    if (right_only && !plan_.filter) {
      MarkPartners(*a.chunk, a.right_hits, p);
      return;
    }
    const auto kept = p.candidates.size();  // Pairs that the last batch had no room for.
    const bool skip_matched = right_only && filter_non_throwing_;
    size_t visited = 0;
    if (p.range) SearchRange(q, context, a, p);
    else while (p.lane < p.count && p.candidates.size() < matches.pairs && visited < kPairs * 4) {
      if (p.lane == p.probed) {
        const auto n = std::min(kLookup, p.count - p.lane);
        a.chunk->Probe(*p.left, p.begin + p.lane, n, p.lookup);
        p.probed += n;
        p.next = p.lookup.groups[0];
      }
      auto row = p.begin + p.lane;
      if (p.next != missing && LeftOnly(plan_.type) && (!plan_.filter || hits[row] != std::byte{})) {
        hits[row] = std::byte{1};
        p.next = missing;
      }
      if (p.next != missing) {
        ++visited;
        if (!skip_matched || !a.right_hits.Test(p.next)) p.candidates.push_back({row, p.next});
        p.next = a.chunk->Next(p.next);
        // The first partner can be in a chunk before this one.
        if (plan_.one_partner && (p.next != missing || hits[row] != std::byte{})) FailOnSecond(*plan_.one_partner);
      }
      if (p.next == missing && ++p.lane < p.probed) p.next = p.lookup.groups[p.lane % kLookup];
    }
    p.pairs += p.candidates.size() - kept;
    if (p.candidates.empty()) return;
    const bool emits = !LeftOnly(plan_.type) && !right_only;
    // What the order has not settled.
    const BoundPlan* filter = plan_.filter ? &*plan_.filter : nullptr;
    if (p.range && p.range->all_ordered) filter = &a.search->rest(p.range->all_exact);
    if (filter && filter->predicates.empty()) filter = nullptr;
    std::span<const Pair> pairs = p.candidates;
    if (emits || filter) pairs = pairs.first(FitPairs(matches, *a.chunk, *p.left, pairs, PairShare(), matches.largest));
    if (filter) {
      std::span<const uint32_t> selected;
      for (bool tested = false; !tested;) {
        try {
          const auto columns = *a.chunk->GatherTested(budget_, *r_, *p.left, pairs, q);
          selected = SelectRows(p.scratch, *filter, columns, 0, pairs.size(), p.selection, nullptr);
          tested = true;
        } catch (const EngineError& error) {
          // All pairs in a range reach the other conditions at once, and of those tested one by one only a few do. What these conditions
          // compute can be long texts. So test fewer pairs at a time if there is no memory for that.
          if (error.code() != ErrorCode::ResourceLimit || pairs.size() == 1) throw;
          pairs = pairs.first(pairs.size() / 2);
        }
        // The next step needs the memory of these texts, too, such as for the rows that it reads.
        for (auto& slot : p.scratch.slots) slot.ResetBuilt();
      }
      p.result.clear();
      for (auto i : selected) p.result.push_back(pairs[i]);
    }
    const auto taken = pairs.size();
    if (filter) pairs = p.result;
    if (!hits.empty())
      for (auto pair : pairs) hits[pair.left] = std::byte{1};
    if (!pairs.empty() && emits)
      p.pending = Gather(a, *p.left, pairs, q);
    if (!a.right_hits.empty())
      for (auto pair : pairs) a.right_hits.Set(pair.right);
    p.candidates.erase(p.candidates.begin(), p.candidates.begin() + taken);
    if (LeftOnly(plan_.type))
      std::erase_if(p.candidates, [&](Pair pair) { return hits[pair.left] != std::byte{}; });
  }

  // Emit the build rows of a chunk that the join keeps, once every probe range
  // has published. Ranges publish in order, which keeps the build's row order.
  InvokeResult EmitRange(QueryState& q, Active& a, ProbeContext& p, OutputState& out, std::unique_lock<std::mutex>& lock) {
    if (p.tail) {
      if (p.tail_begin != a.tail_published) return InvokeResult::OutputBlocked;
      if (p.pending) {
        std::lock_guard output(out.mutex);
        if (out.batch) return out.BlockProducer();
        out.batch.swap(p.pending);
        out.CountOutput(out.batch->num_rows());
        out.Notify();
      }
      p.tail = false;
      a.tail_bytes -= p.tail_bytes;
      a.tail_published = p.tail_end;
      if (a.tail_published == a.right_hits.size()) a.emitting = false;
      q.WakeBusy();
      return InvokeResult::Ready;
    }
    if (a.tail == a.right_hits.size()) return Idle();
    // Gathering a few thousand narrow rows costs less than handing them over.
    // Every context can hold a range, so bound them by the limit. A row takes
    // its build columns, a null for each left column, and gathering scratch.
    // Go by the bytes of these rows: one long value must not shorten the
    // ranges of all the others.
    const auto limit = budget_->state()->limit / 16;
    uint64_t bytes;
    const auto share = PairShare();
    const auto end = a.chunk->FitRows(a.tail, kEmitRows, share, emitted_.columns,
                                     emitted_.nulls + Emitted::kScratch, bytes);
    // A single row can exceed the share of a context. Copies of such rows would
    // add up in the operators that take the batches, where nothing here can
    // wait for them. The chunk holds the row anyway, so its batch refers to it.
    // But that keeps the whole build batch alive. If the row is a small part of
    // it, contexts take turns with copies.
    const bool borrow = bytes > share && a.chunk->FillsBatch(a.tail, emitted_.columns);
    if (borrow) bytes = emitted_.nulls;
    if (a.tail_bytes && a.tail_bytes + bytes > limit) return InvokeResult::Waiting;
    a.tail_bytes += p.tail_bytes = bytes;
    p.tail_begin = a.tail;
    p.tail_end = a.tail = end;
    if (contexts_ > 1) lock.unlock();
    ProfileScope probe(out.op, "HashJoin.Probe", ProfilePhase::Probe);
    p.pending = a.chunk->GatherBuildRange(budget_, *r_, [&](size_t i) { return a.right_hits.Test(i); },
        plan_.type == JoinType::RightSemi, p.tail_begin, p.tail_end, p.candidates, q, borrow);
    // Not before: all executor contexts can share `p`, and another one must
    // not take a range whose gather failed for one without rows.
    p.tail = true;
    return InvokeResult::Ready;
  }

  const JoinPlan& plan_;
  std::shared_ptr<QueryBudget> budget_;
  const std::shared_ptr<BudgetResource> resource_;
  BudgetResource* r_;
  const RestoredOrder* const order_;
  Schema left_schema_;    // of the files, with the number if there is one
  int64_t next_row_ = 0;  // the number of the next left row
  // Counts the chunks and the files with null keys. What comes out of each has growing numbers, if the pairs and the rows
  // without a partner count as two.
  uint64_t pass_ = 0;
  // For a few contexts to probe an index in memory. After a join on disk the rows have another order, so the choice
  // should not depend on the number of threads.
  const uint64_t probe_bytes_;
  const size_t contexts_;
  const JoinReplaySteps steps_;
  const bool filter_non_throwing_;
  // How many batches of the output can be there at once. With little memory one context makes them, but the next
  // stage runs on all. While one of them waits for a core, the others can each hold a batch until it is its turn.
  const size_t holders_, all_contexts_;
  const bool roomy_;
  std::pmr::deque<Batch> staged_;
  // buffer_ collects slices under the lock. flush_ is read-only while writing_.
  SpillBuffer buffer_, flush_;
  // Slices whose rows a context is assigning outside the lock.
  size_t assigning_ = 0;
  size_t flush_helpers_ = 0;
  std::atomic<size_t> next_bucket_{0}, unwritten_{0};
  bool flush_due_ = false;
  std::atomic<bool> writing_{false};
  uint64_t buffered_bytes_ = 0;
  size_t filter_key_ = 0;
  std::shared_ptr<RuntimeFilter> filter_;
  // Of the build side: its rows, the texts to copy, and what this join has claimed for the index.
  uint64_t build_rows_ = 0, key_bytes_ = 0;
  std::optional<double> rows_of_a_key_;  // of the build side, once it was asked for
  std::atomic<uint64_t> claimed_{0};
  bool null_keys_ = false;
  uint64_t input_offset_ = 0;
  bool spilled_ = false, build_eof_ = false, probe_eof_ = false, keys_wait_ = false;
  bool owned_ = true, may_settle_ = false, settled_ = false;
  uint64_t staged_bytes_ = 0;
  KeyRange range_;  // of the first ranged_ staged batches, which have keys_ keys
  size_t ranged_ = 0, keys_ = 0;
  const Emitted emitted_;
  std::atomic<bool> io_{false};
  // Pop in bucket order. At most one fan-out per recursion level is live.
  std::pmr::vector<Partition> parts_;
  std::optional<Partition> split_;
  SpillReader split_reader_;
  bool splitting_build_ = true;
  size_t partition_base_ = 0;
  std::optional<RangeTerms> terms_;  // Of a join with a range of a value.
  bool terms_known_ = false;
  Active active_;
  // Of a join that works on several partitions at once. All under the lock of the join, which is mutex_: a read takes it when it is done.
  bool side_by_side_ = false;
  std::pmr::vector<std::shared_ptr<Lane>> lanes_;
  std::pmr::vector<Hand> hands_;  // One for each context.
  size_t frames_out_ = 0;  // Frames of probe rows that are here, and reads that bring some.
  size_t blocked_ = 0;     // Contexts that wait for room for a batch.
  bool starved_ = false;   // There was no memory for a frame, so nobody reads before another one is done.
  std::mutex& mutex_;
};

struct JoinSequence {
  KeyRange range;
  size_t active = 0, cursor = 0;
  uint32_t base = 0;
  bool matches = true;
};

// Whether no row can fail in what an input computes. That says nothing about data that cannot be read.
bool CannotFail(const JoinChild& child) {
  CheckStack();
  const auto safe = [](const auto& expressions) {
    return std::ranges::all_of(expressions, [](const auto& e) { return IsNonThrowingScanExpr(*e); });
  };
  for (const auto* stage = child.plan.get(); stage; stage = stage->upstream.get())
    if (stage->aggregate || stage->single_row || stage->ExtendsRows() || !safe(stage->predicates) || !safe(stage->values)) return false;
  const auto& input = *child.input;
  if (const auto& join = input.join)
    return !join->asof && !join->one_partner && (!join->filter || safe(join->filter->predicates)) && CannotFail(join->left) && CannotFail(join->right);
  if (const auto& set = input.set_op) return CannotFail(set->left) && CannotFail(set->right);
  // Nothing here tells what the rows of another part of the query took.
  return !input.shared && !input.iterate && !input.channel;
}

class JoinState {
 public:
  JoinState(std::shared_ptr<BudgetResource> resource, std::shared_ptr<QueryBudget> budget,
            const JoinPlan& plan, std::size_t contexts, const OutputState& output, const JoinFilters* filters = nullptr)
      : resource_(std::move(resource)), budget_(std::move(budget)), plan_(plan),
        coded_mask_(output.accepts_coded_text), counted_mask_(output.counted_text),
        store_(std::in_place, plan, resource_.get(), budget_->state()), matched_build_(resource_.get()), locals_(contexts, resource_.get()), takers_(resource_.get()),
        filter_non_throwing_(FilterNeverThrows(plan)),
        left_in_memory_(plan.left.input->table || (plan.left.input->scan && plan.left.input->scan->IsInMemory())),
        tests_runs_(plan.filter && plan.right_keys.empty() && PairFilter::Takes(*plan.filter)),
        publisher_(contexts * 4, contexts * uint64_t{kPairs}, resource_.get()), copied_(resource_.get()),
        emitted_(plan, resource_.get(), 0, counted_mask_) {
    // The left side knows what the next step reads as codes, see AppendStages. Those of the right side follow with its rows.
    const auto nleft = plan.left.plan->schema.fields.size();
    if (!RightOnly(plan.type))
      for (size_t out = 0; out < std::min<size_t>(64, plan.schema.fields.size()); ++out)
        if ((plan.output_columns.empty() ? out : plan.output_columns[out]) < nleft)
          active_coded_ |= (coded_mask_ | ColumnMask(output.gathers_text)) & (uint64_t{1} << out);
    RebuildOutputSizing();
    if (!resource_->ledger()->spill && !LeftOnly(plan.type) && plan.right_keys.size() == 1 &&
        IntegerKey(plan.right.plan->schema.fields[plan.right_keys.front()].type) &&
        (plan.schema.fields.empty() || !store_->MaySettleInScan(filters)))
      sequence_.emplace();
  }

  // A build side that spills tells the source nothing.
  void SetBounds(const JoinBounds& bounds) { bounds_ = bounds; }
  void SetOnlyRow(std::shared_ptr<OnlyRow> row) { only_row_ = std::move(row); }
  void SetBuildRange(std::shared_ptr<BuildRange> range) { build_range_ = std::move(range); }

  // Whether the step before this one can join its rows itself, see TakesRows.
  bool TakesRowsHere() const { return takes_rows_.load(std::memory_order_acquire); }
  // Joins the rows of `batch` and gives what comes out to the next step. It needs no lock: nobody else looks at the scratch space of
  // this context, and the build side no longer changes.
  void TakeRows(QueryState& query, std::size_t index, const Batch& batch, OutputState& output, TakesRows& next) {
    if (filter_only_) {
      std::optional<Batch> some;
      {
        ProfileScope phase(output.op, "HashJoin.Probe", ProfilePhase::Probe);
        phase.rows = batch.num_rows();
        if (output.op) output.op->ProbeInput(batch.num_rows());
        if (!HandsOnAll(batch)) some = TakeColumns(batch);
      }
      output.CountOutput(batch.num_rows());
      next.Take(query, index, some ? *some : batch);
      return;
    }
    auto& own = takers_[index];
    if (!own) own = std::allocate_shared<ProbeContext>(ResourceAllocator<ProbeContext>(resource_), resource_.get());
    auto& p = *own;
    const auto all = static_cast<uint32_t>(batch.num_rows());
    const bool membership = LeftOnly(plan_.type);
    const bool whole = !membership && all <= kMaxHandOnRows;
    if (output.op) output.op->ProbeInput(all);
    p.left = batch;
    p.most = taker_most_;
    p.share = taker_share_;
    for (p.begin = 0; p.begin < all; p.begin += p.count) {
      p.whole_batch = whole;
      p.pieces = KeepUnmatchedLeft(plan_.type) || copied_.nested;
      p.count = std::min(whole || membership ? kMaxHandOnRows : kPairs, all - p.begin);
      p.lane = p.probed = p.staying = p.taken = 0;
      do {
        {
          ProfileScope phase(output.op, "HashJoin.Probe", ProfilePhase::Probe);
          if (output.op) phase.rows = p.count - p.lane;
          ExpandUnfiltered(p, query, false);
        }
        if (!p.pending) continue;
        output.CountOutput(p.pending->num_rows());
        next.Take(query, index, *p.pending);
        p.pending.reset();
      } while (!p.Done());
    }
    p.left.reset();
  }

  InvokeResult Invoke(QueryState& query, std::size_t index, OutputState& left, OutputState& right,
                      OutputState& output, std::atomic<bool>& built, JoinFilters* filters) {
    if (!built) {
      // Probe batches may queue behind a covering filter. Only a finished
      // index may consume them.
      auto open = [&] {
        built = true;
        if (filters && filters->probe_gate) *filters->probe_gate = true;
      };
      auto complete_publish = [&] {
        if (!query.IsTerminal()) {
          if (bounds_.source && !store_->TellSource(bounds_, query)) return;
          const uint64_t known_probe_rows = KnownRows(*plan_.left.input);
          store_->FinishBuild(budget_, coded_mask_,
                              known_probe_rows ? std::optional<uint64_t>(known_probe_rows) : std::nullopt,
                              locals_.size());
          active_coded_ |= store_->ActiveCodedMask(coded_mask_);
          if (active_coded_) RebuildOutputSizing();
          if (store_->row_count() >= RangeSearch::kFewest)
            if (auto terms = RangeTerms::Find(plan_)) range_.emplace(plan_, std::move(*terms), resource_, budget_, locals_.size());
          output.Hold(resource_, store_->OwnedBytes(*budget_));
          PrepareToTake(output);
          if (only_row_ && store_->row_count() == 1) only_row_->Set(plan_.right.plan->schema, store_->FirstRow());
          // To look at each text takes as long as to join some rows, and often nothing comes of it. So the left side has to have many more.
          tells_texts_ = left.text_keys && !left.text_keys->keys.empty() && (!known_probe_rows || store_->row_count() <= known_probe_rows / 32);
          tells_range_ = build_range_ && build_range_->Wants(store_->row_count());
          // These read each row, and the caller may have the lock. So it is a phase of its own, and the left side waits for that.
          if (tells_texts_ || tells_range_) build_phase_.store(BuildPhase::Tell, std::memory_order_release);
          else open();
        }
      };
      auto publish = [&] {
        if (filters && (!filters->probe_gate || !*filters->probe_gate)) {
          if (store_->CanParallelMakeFilters(locals_.size())) {
            const auto [zero_n, ins_n] = store_->PrepareParallelFilters(
                *filters, resource_, locals_.size(), query, Local(index).lookup);
            if (query.IsTerminal()) return;
            if (zero_n) {
              filter_zero_tasks_.store(zero_n, std::memory_order_release);
              filter_insert_tasks_.store(ins_n, std::memory_order_release);
              build_phase_.store(BuildPhase::FilterZero, std::memory_order_release);
              return;
            }
            if (ins_n) {
              filter_insert_tasks_.store(ins_n, std::memory_order_release);
              build_phase_.store(BuildPhase::FilterInsert, std::memory_order_release);
              return;
            }
            store_->FinishParallelFilters(*filters);
            complete_publish();
            return;
          }
          store_->MakeFilters(*filters, resource_, query, Local(index).lookup);
        }
        complete_publish();
      };
      // Called once it is known whether a scan filter settles the join.
      auto finish_index = [&]() -> InvokeResult {
        if (query.IsTerminal()) return InvokeResult::Cancelled;
        if (filter_only_) {
          SettleInScan(built);
        } else {
          store_->InsertStaged(Local(index).lookup, query);
          const auto count = store_->Prepare(locals_.size(), filters, KnownRows(*plan_.left.input), query);
          if (count) {
            partitions_.store(count, std::memory_order_release);
            build_phase_.store(BuildPhase::Build, std::memory_order_release);
          } else {
            publish();
          }
        }
        return InvokeResult::Ready;
      };
      auto start_membership = [&](bool from_batches) {
        const auto tasks = store_->PrepareScanMembership(filters, resource_, locals_.size(), query, from_batches);
        if (!tasks) return false;
        membership_zero_tasks_.store(tasks->first, std::memory_order_release);
        membership_insert_tasks_.store(tasks->second, std::memory_order_release);
        build_phase_.store(tasks->first ? BuildPhase::MembershipZero : BuildPhase::MembershipInsert,
                           std::memory_order_release);
        return true;
      };
      auto start_extract = [&] {
        deferred_keys_ = false;
        const auto tasks = store_->PrepareExtract(locals_.size(), query);
        if (!tasks) return false;
        extract_tasks_.store(tasks, std::memory_order_release);
        build_phase_.store(BuildPhase::Extract, std::memory_order_release);
        return true;
      };
      auto finalize_index = [&]() -> InvokeResult {
        if (TrackMatchedRight(plan_.type)) matched_build_.Resize(store_->row_count());
        // Each parallel phase has one set of task counters. A retry after
        // extraction uses the serial path.
        if (!membership_insert_tasks_ && store_->CanParallelMakeFilters(locals_.size())) {
          if (start_membership(false)) return InvokeResult::Ready;
        } else {
          filter_only_ = store_->TryScanMembership(filters, resource_, query);
        }
        return finish_index();
      };
      const auto phase_state = build_phase_.load(std::memory_order_acquire);
      bool wake = false;
      if (phase_state == BuildPhase::Ingest) {
        // A blocking producer can spend most of the query computing one batch.
        // Leave that empty channel to context zero until it starts streaming.
        if (index && !received_build_batch_.load(std::memory_order_relaxed) &&
            !right.has_batch.load(std::memory_order_acquire) && !right.finished.load(std::memory_order_acquire))
          return InvokeResult::Waiting;
        std::optional<Batch> batch;
        // Serialize channel removal and append so the index retains build order.
        // A context decoding the next scan batch need not drain this one first.
        StateLock append(mutex_, broken_, std::try_to_lock);
        if (!append || broken_ || built || build_phase_.load(std::memory_order_acquire) != BuildPhase::Ingest)
          return InvokeResult::Waiting;
        const bool defer_keys = locals_.size() > 1 && (store_->HasHashedKeys() ||
            (!resource_->ledger()->spill && store_->CanDeferIntegerKeys()));
        if (!defer_keys && sequence_ && !sequence_->matches) {
          if (sequence_->active) return InvokeResult::Waiting;
          ProfileScope phase(output.op, "HashJoin.Build", ProfilePhase::Build);
          if (store_->ReplayKeys(sequence_->cursor, sequence_->base, Local(index).lookup, query))
            return InvokeResult::Ready;
          sequence_.reset();
        }
        uint64_t appended_rows = 0;
        bool wake_producer = false;
        const uint64_t burst = defer_keys ? 524288 : 65536;
        for (;;) {
          {
            std::lock_guard lock(right.mutex);
            batch = right.TakeBatch(&wake_producer);
            if (!batch && !right.finished) {
              if (appended_rows) break;
              return InvokeResult::Waiting;
            }
          }
          ProfileScope phase(output.op, "HashJoin.Build", ProfilePhase::Build);
          if (batch) {
            const auto rows = batch->num_rows();
            if (output.op) {
              phase.rows = rows;
              output.op->BuildInput(rows);
            }
            received_build_batch_.store(true, std::memory_order_relaxed);
            if (sequence_ && sequence_->matches && rows) {
              const auto key = plan_.right_keys.front();
              const auto& col = Columns(*batch)[key];
              const auto type = batch->schema().fields[key].type;
              const auto base = store_->row_count();
              if (!col.validity.size()) {
                const auto low = static_cast<int64_t>(KeyValue(type, col, 0));
                const auto high = Int128(low) + rows - 1;
                if (high <= INT64_MAX && (!base || Int128(sequence_->range.high) + 1 == low) &&
                    KeyValue(type, col, rows - 1) == high) {
                  if (!base) sequence_->range.low = low;
                  sequence_->range.high = static_cast<int64_t>(high);
                  store_->Append(*batch, Local(0).lookup, query, true);
                  ++sequence_->active;
                  append.unlock();
                  const bool matches = ConsecutiveKeys(*batch, key, low, query);
                  append.lock();
                  sequence_->matches &= matches;
                  --sequence_->active;
                  append.unlock();
                  query.Wake();
                  return InvokeResult::Ready;
                }
              }
              if (!base) sequence_.reset();
              else sequence_->matches = false;
            }
            // Rows of the application go after the lock, because their release function can do anything.
            const bool foreign = IsForeign(*batch, *budget_);
            store_->Append(foreign ? *batch : std::move(*batch), Local(0).lookup, query, defer_keys || sequence_.has_value());
            wake |= foreign;
            if (defer_keys && rows) deferred_keys_ = true;
            appended_rows += rows;
            if (foreign || appended_rows >= burst || query.IsTerminal() || !right.has_batch.load(std::memory_order_acquire))
              break;
          } else {
            if (sequence_) {
              if (sequence_->active) {
                append.unlock();
                if (wake_producer) query.Wake();
                return appended_rows ? InvokeResult::Ready : InvokeResult::Waiting;
              }
              if (sequence_->matches && store_->row_count()) {
                store_->SetSequence(sequence_->range);
                deferred_keys_ = false;
              } else if (defer_keys && store_->row_count()) {
                deferred_keys_ = true;
              }
              sequence_.reset();
            }
            if ((deferred_keys_ || store_->staged()) && store_->row_count()) {
              if (start_membership(true) || start_extract()) {
                wake = true;
                break;
              }
              if (query.IsTerminal()) return InvokeResult::Cancelled;
            }
            const auto result = finalize_index();
            if (result == InvokeResult::Cancelled) return result;
            wake = true;
            break;
          }
        }
        append.unlock();
        if (wake || wake_producer) query.Wake();
        return InvokeResult::Ready;
      } else if (phase_state == BuildPhase::Extract) {
        const auto total = extract_tasks_.load(std::memory_order_acquire);
        const auto task = next_extract_.fetch_add(1, std::memory_order_relaxed);
        if (task >= total) return InvokeResult::Waiting;
        ProfileScope phase(output.op, "HashJoin.Build", ProfilePhase::Build);
        store_->Extract(task, Local(index).lookup, query);
        if (completed_extract_.fetch_add(1, std::memory_order_acq_rel) + 1 == total) {
          if (query.IsTerminal()) return InvokeResult::Cancelled;
          store_->FinishExtract();
          const auto result = finalize_index();
          if (result == InvokeResult::Cancelled) return result;
          wake = true;
        }
      } else if (phase_state == BuildPhase::Build) {
        const auto partitions = partitions_.load(std::memory_order_acquire);
        const auto task = next_partition_.fetch_add(1, std::memory_order_relaxed);
        if (task >= partitions) return InvokeResult::Waiting;
        ProfileScope phase(output.op, "HashJoin.Build", ProfilePhase::Build);
        store_->Build(task, Local(index).lookup, query);
        if (completed_.fetch_add(1, std::memory_order_acq_rel) + 1 == partitions) {
          if (query.IsTerminal()) return InvokeResult::Cancelled;
          if (const auto merges = store_->PrepareMerge()) {
            merge_tasks_.store(merges, std::memory_order_release);
            build_phase_.store(BuildPhase::Merge, std::memory_order_release);
          } else {
            store_->InsertStaged(Local(index).lookup, query);
            publish();
          }
          wake = true;
        }
      } else if (phase_state == BuildPhase::Merge) {
        const auto total = merge_tasks_.load(std::memory_order_acquire);
        const auto task = next_merge_.fetch_add(1, std::memory_order_relaxed);
        if (task >= total) return InvokeResult::Waiting;
        ProfileScope phase(output.op, "HashJoin.Build", ProfilePhase::Build);
        store_->Merge(task);
        if (completed_merge_.fetch_add(1, std::memory_order_acq_rel) + 1 == total) {
          if (query.IsTerminal()) return InvokeResult::Cancelled;
          store_->FinishMerge();
          store_->InsertStaged(Local(index).lookup, query);
          publish();
          wake = true;
        }
      } else if (phase_state == BuildPhase::MembershipZero) {
        const auto total = membership_zero_tasks_.load(std::memory_order_acquire);
        const auto task = next_membership_zero_.fetch_add(1, std::memory_order_relaxed);
        if (task >= total) return InvokeResult::Waiting;
        ProfileScope phase(output.op, "HashJoin.Build", ProfilePhase::Build);
        store_->RunFilterZero(task);
        if (completed_membership_zero_.fetch_add(1, std::memory_order_acq_rel) + 1 == total) {
          if (query.IsTerminal()) return InvokeResult::Cancelled;
          build_phase_.store(BuildPhase::MembershipInsert, std::memory_order_release);
          wake = true;
        }
      } else if (phase_state == BuildPhase::MembershipInsert) {
        const auto total = membership_insert_tasks_.load(std::memory_order_acquire);
        const auto task = next_membership_insert_.fetch_add(1, std::memory_order_relaxed);
        if (task >= total) return InvokeResult::Waiting;
        ProfileScope phase(output.op, "HashJoin.Build", ProfilePhase::Build);
        store_->RunFilterInsert(task, query);
        if (completed_membership_insert_.fetch_add(1, std::memory_order_acq_rel) + 1 == total) {
          if (query.IsTerminal()) return InvokeResult::Cancelled;
          filter_only_ = store_->FinishScanMembership(*filters);
          if (filter_only_ || !deferred_keys_ || !start_extract()) {
            const auto result = finish_index();
            if (result == InvokeResult::Cancelled) return result;
          }
          wake = true;
        }
      } else if (phase_state == BuildPhase::FilterZero) {
        const auto total = filter_zero_tasks_.load(std::memory_order_acquire);
        const auto task = next_filter_zero_.fetch_add(1, std::memory_order_relaxed);
        if (task >= total) return InvokeResult::Waiting;
        ProfileScope phase(output.op, "HashJoin.Build", ProfilePhase::Build);
        store_->RunFilterZero(task);
        if (completed_filter_zero_.fetch_add(1, std::memory_order_acq_rel) + 1 == total) {
          if (query.IsTerminal()) return InvokeResult::Cancelled;
          const auto ins_n = filter_insert_tasks_.load(std::memory_order_acquire);
          if (ins_n) {
            build_phase_.store(BuildPhase::FilterInsert, std::memory_order_release);
          } else {
            store_->FinishParallelFilters(*filters);
            complete_publish();
          }
          wake = true;
        }
      } else if (phase_state == BuildPhase::Tell) {
        if (tell_taken_.exchange(true, std::memory_order_relaxed)) return InvokeResult::Waiting;
        ProfileScope phase(output.op, "HashJoin.Build", ProfilePhase::Build);
        if (tells_texts_) store_->TellTexts(*left.text_keys);
        if (tells_range_) build_range_->Set(store_->batches(), query, budget_);
        if (query.IsTerminal()) return InvokeResult::Cancelled;
        open();
        wake = true;
      } else {
        const auto total = filter_insert_tasks_.load(std::memory_order_acquire);
        const auto task = next_filter_insert_.fetch_add(1, std::memory_order_relaxed);
        if (task >= total) return InvokeResult::Waiting;
        ProfileScope phase(output.op, "HashJoin.Build", ProfilePhase::Build);
        store_->RunFilterInsert(task, query);
        if (completed_filter_insert_.fetch_add(1, std::memory_order_acq_rel) + 1 == total) {
          if (query.IsTerminal()) return InvokeResult::Cancelled;
          store_->FinishParallelFilters(*filters);
          complete_publish();
          wake = true;
        }
      }
      if (wake) query.Wake();
      return InvokeResult::Ready;
    }
    if (filter_only_) {
      if (!left.has_batch.load(std::memory_order_acquire) && !left.finished.load(std::memory_order_acquire))
        return InvokeResult::Waiting;
      bool wake_producer = false;
      // Freed after the locks, because that can run host code or the cancel hook of a query.
      std::array<std::optional<Batch>, 8> taken;
      {
        // Whoever has this lock takes what is there, so the others can sleep. The lock of the channel says no such thing:
        // the scan's contexts take it too, only to see if there is room, and wake nobody after that.
        StateLock passing(mutex_, broken_, std::try_to_lock);
        if (!passing || broken_) return InvokeResult::Waiting;
        std::lock_guard left_lock(left.mutex);
        std::lock_guard out_lock(output.mutex);
        size_t forwarded_count = 0;
        while (left.batch && !output.Full() && forwarded_count < taken.size()) {
          ProfileScope phase(output.op, "HashJoin.Probe", ProfilePhase::Probe);
          std::optional<Batch> forwarded;
          if (HandsOnAll(*left.batch)) {
            forwarded = left.TakeBatch(&wake_producer);
          } else {
            forwarded = TakeColumns(*left.batch);
            taken[forwarded_count] = left.TakeBatch(&wake_producer);
            wake_producer |= IsForeign(*taken[forwarded_count], *budget_);
          }
          const auto rows = forwarded->num_rows();
          output.PushBatch(std::move(*forwarded));
          output.CountOutput(rows);
          if (output.op) {
            phase.rows = rows;
            output.op->ProbeInput(rows);
          }
          ++forwarded_count;
        }
        if (forwarded_count) {
          output.Notify();
        } else if (output.Full()) {
          return output.BlockProducer();
        } else if (left.finished) {
          output.finished = true;
          output.Notify();
          return InvokeResult::Finished;
        } else {
          return InvokeResult::Waiting;
        }
      }
      if (wake_producer) query.Wake();
      return InvokeResult::Ready;
    }
    // Freed after the lock and the wake, as above.
    std::optional<Batch> probed;
    StateLock lock(mutex_, broken_);
    if (broken_) return InvokeResult::Waiting;
    if (ended_) return InvokeResult::Finished;
    if (!store_->received_rows() && EndsWithoutBuildRows()) {
      output.limit_reached = true;
      ended_ = true;
      lock.unlock();
      return FinishProbe(query, output);
    }
    auto* taken = locals_[index].get();
    // A right semi or anti join emits nothing while it probes. Its build rows
    // come afterwards, in build order like those of a right or full join.
    bool ordered = output.ordered_output && (tail_ || !RightOnly(plan_.type));
    bool consumed = false;
    // Wake the contexts that wait for room in the window once there is some.
    bool wake = ordered && publisher_.Publish(output);
    auto leave = [&](InvokeResult result) {
      lock.unlock();
      if (wake) query.Wake();
      return result;
    };
    bool assigned = taken && (taken->left || taken->tail);
    if (!assigned || taken->pending || taken->Done()) {
      if (assigned) {
        auto& local = *taken;
        const bool had_pending = local.pending.has_value();
        if (had_pending) {
          ProfileScope phase(output.op, "HashJoin.Probe", ProfilePhase::Probe);
          if (!publisher_.Add(local.ordinal, local.pending, output, ordered, [&](const Batch& batch) { return ParkedSize(batch); }))
            return leave(InvokeResult::OutputBlocked);
        }
        bool ordered_published = false;
        if (local.Done()) {
          reserved_ -= local.share;
          probed.swap(local.left);
          wake |= probed && IsForeign(*probed, *budget_);
          local.tail = false;
          publisher_.Finish(local.ordinal, ordered);
          if (ordered) {
            ordered_published = publisher_.Publish(output);
            wake |= ordered_published;
          }
          // Other contexts can take the next ranges. Do not let each of them keep
          // its scratch space if that leaves too little for the batches.
          if (!plenty_ && !HasRoom(index)) {
            locals_[index].reset();
            taken = nullptr;
          }
          assigned = false;
        }
        wake |= !current_ && left.finished && publisher_.Idle();
        if (had_pending || ordered_published || assigned) return leave(InvokeResult::Ready);
      }
      if (publisher_.Full(ordered)) return leave(InvokeResult::OutputBlocked);
      if (!current_ && !tail_) {
        bool more;
        {
          std::lock_guard in(left.mutex);
          current_ = left.TakeBatch(&consumed);
          if (output.op && current_) output.op->ProbeInput(current_->num_rows());
          more = !left.finished || !publisher_.Idle();
        }
        if (current_ && current_->num_rows() && !copied_.left.empty()) {
          const auto usual = copied_.LeftBytes(*current_, 0, current_->num_rows()) / current_->num_rows();
          plenty_ = plenty_ && usual <= left_bytes_;
          left_bytes_ = usual;
        }
        if (!current_ && more) return leave(InvokeResult::Waiting);
        // Every probe range has published, so the matched build rows are final.
        if (!current_) {
          tail_ = true;
          plenty_ = false;
          ordered = output.ordered_output;
        }
        position_ = 0;
      }
      if (tail_ && tail_position_ == matched_build_.size()) {
        if (!publisher_.Idle()) return leave(InvokeResult::Waiting);
        // No other context uses the build side any more, or looks at it after this.
        ended_ = true;
        leave(InvokeResult::Finished);
        return FinishProbe(query, output);
      }
      // A semi/anti probe keeps at most one copy of each input row.
      // Keep a shared replay batch together through the membership test
      // when the channel has room and no ordered window has to retain it.
      const bool membership = !plan_.filter && LeftOnly(plan_.type);
      // All threads write the counter of used memory. Do not read it for each range.
      if (!plenty_ || publisher_.assigned() % 32 == 0)
        SizeRanges(membership && !ordered && left.max_buffered > 1 && plan_.left.input->shared &&
                   plan_.left.input->shared->coalesce ? SharedResult::kReplayRows : kPairs);
      // The contexts that have a range go on with the next one. So this one can
      // leave the join to them if a further range has no room.
      if (!plenty_ && !publisher_.Idle() && !HasRoom(index)) {
        locals_[index].reset();
        wake |= consumed;
        return leave(InvokeResult::Waiting);
      }
      auto& local = Local(index);
      taken = &local;
      local.ordinal = publisher_.Assign(ordered);
      local.most = most_;
      local.share = share_;
      reserved_ += share_;
      local.result.clear();
      local.staying = local.taken = 0;
      local.whole_batch = false;
      if (tail_) {
        uint64_t used;
        local.tail = true;
        local.tail_begin = tail_position_;
        tail_position_ = store_->FitRows(tail_position_, kPairs, share_, emitted_.columns,
                                         emitted_.nulls + Emitted::kScratch, used);
        local.tail_end = tail_position_;
        local.count = local.lane = 0;
      } else {
        local.left = current_;
        local.begin = position_;
        uint64_t quantum = plan_.filter ? kLookup : kPairs;
        // Without keys, each probe row meets every build row. Bound the pairs in a
        // range, so that a few probe rows still spread over the contexts.
        if (plan_.filter && plan_.right_keys.empty())
          quantum = SearchesAll(index) ? kLookup : std::clamp<uint64_t>(kRangePairs / std::max<size_t>(1, store_->row_count()), 1, InRuns() ? kRunRows : kLookup);
        if (membership) quantum = most_;
        local.count = std::min<uint64_t>(quantum, current_->num_rows() - position_);
        if (membership) {
          const auto bytes = [&](uint64_t rows) {
            return rows * copied_.fixed + copied_.LeftBytes(*current_, position_, rows);
          };
          // If all rows of a batch stay, the join hands it on without a copy, and takes such a batch as a whole.
          // Otherwise all rows of the range should fit into one batch.
          const auto all = static_cast<uint32_t>(current_->num_rows());
          if (!position_ && all <= std::max(most_, kPairs) && CanHandOn(*current_, bytes(all), output.keeps_rows))
            local.count = all;
          else local.count = std::max<uint64_t>(1, LongestFit(local.count, share_, bytes));
        } else if (!plan_.filter && !RightOnly(plan_.type) && !position_ && current_->num_rows() &&
                   (store_->HasAtMostOnePartner() || (store_->IsEmptyKeyless() && KeepUnmatchedLeft(plan_.type)))) {
          const auto all = static_cast<uint32_t>(current_->num_rows());
          const bool one_row = store_->IsSingleKeylessRow() || store_->IsEmptyKeyless();
          const uint64_t left_bytes = uint64_t{all} * copied_.left_fixed + copied_.LeftBytes(*current_, 0, all);
          const uint64_t right_row = copied_.right_fixed + copied_.right_text_nulls + copied_.build_bytes +
                                     (one_row ? 0 : sizeof(uint32_t));
          const uint64_t right_bytes = uint64_t{all} * right_row;
          if (all <= kMaxHandOnRows && CanHandOnJoin(*current_, left_bytes, right_bytes + WrittenTextBytes(*current_), output.keeps_rows)) {
            local.count = all;
            local.whole_batch = true;
            local.pieces = KeepUnmatchedLeft(plan_.type) || !plenty_ || copied_.nested || (output.may_stop & OutputState::kLimit);
          }
        }
        position_ += local.count;
        if (position_ == current_->num_rows()) current_.reset();
        local.lane = local.probed = 0;
        local.matched = false;
        local.next = missing;
      }
    }
    // An assigned range keeps its context alive until its output is published or parked.
    auto& local = *taken;
    if (assigned && !plenty_ && !local.tail) {
      // Other batches have taken memory since this range began. Its next one goes by what is left.
      SizeRanges(kPairs);
      reserved_ += share_ - local.share;
      local.share = share_;
      local.most = most_;
    }
    lock.unlock();
    if (consumed || wake) query.Wake();
    probed.reset();
    // For unordered output, publish the finished batch directly under output.mutex (outside JoinState::mutex_)
    // so MakePipeline can hop immediately to the consumer and the next call can finish this range and claim
    // the next one in a single JoinState::mutex_ acquisition.
    auto publish_unordered = [&]() -> InvokeResult {
      if (!ordered && local.pending) {
        std::lock_guard out(output.mutex);
        if (output.stopped) return InvokeResult::Finished;
        if (output.failed) return InvokeResult::Cancelled;
        if (output.Full()) return output.BlockProducer();
        output.CountOutput(local.pending->num_rows());
        output.PushBatch(std::move(*local.pending));
        output.Notify();
        local.pending.reset();
      }
      return InvokeResult::Ready;
    };
    ProfileScope phase(output.op, "HashJoin.Probe", ProfilePhase::Probe);
    if (local.tail) {
      local.pending = store_->GatherBuildRange(
          budget_, *resource_, [&](size_t row) { return matched_build_.Test(row); },
          plan_.type == JoinType::RightSemi, local.tail_begin, local.tail_end, local.result, query,
          false, active_coded_, counted_mask_);
      local.result.clear();
      return publish_unordered();
    }
    if (output.op) phase.rows = local.count - local.lane;
    if (!plan_.filter) {
      ExpandUnfiltered(local, query, output.keeps_rows);
      return publish_unordered();
    }
    const bool start = local.lane == 0 && local.next == missing;
    if (start && range_ && range_->ready() && plan_.right_keys.empty())
      if (const auto reading = range_->Read(index); reading && range_->IsInLongSort(reading, 0)) return InvokeResult::Waiting;
    // Another context can have published an order since this one got its range. Then the range can have more rows than a lookup, and
    // only ExpandRuns takes those.
    if (start) local.in_runs = InRuns() && (local.count > kLookup || !SearchesAll(index));
    if (local.in_runs) {
      if (start) local.next = 0;
      const auto tests = ExpandRuns(local, query);
      // Such a test takes a fraction of the time of one in Expand.
      if (range_ && range_->ready()) CountKeyTests(index, 0, tests / 4, query);
      else if (range_) CountTests(index, tests / 4, 0, query);
      return publish_unordered();
    }
    if (local.count && start) {
      store_->Probe(*local.left, local.begin, local.count, local.lookup);
      local.lookup.SetPartners(local.count);
      local.next = local.lookup.groups[0];
      if (local.range) {
        local.range->bound.reset();
        local.range->enters = true;
      }
    }
    if (range_ && UsesOrder(local, index)) return ExpandRange(local, query, index) ? publish_unordered() : InvokeResult::Waiting;
    if (range_ && InRuns() && local.next == 0 && !local.matched && local.result.empty()) {
      // The query took back the memory of the order, or the search cannot do these probe rows. So they go through ExpandRuns again.
      local.in_runs = true;
      ExpandRuns(local, query);
      return publish_unordered();
    }
    const auto first = local.lane;
    const bool expands = local.result.empty();
    Expand(local, query);
    if (range_ && expands) CountTests(index, local.candidates.size(), local.lane - first + 1, query);
    return publish_unordered();
  }

 private:
  friend class SpillableJoinState;
  // Without a build row, only three kinds of joins have rows. For the others, nobody needs the rest of the other input. But the
  // join reads it if a row can fail there. Otherwise it would depend on the threads whether the query fails.
  bool EndsWithoutBuildRows() {
    if (!ends_without_build_rows_)
      ends_without_build_rows_ = plan_.type != JoinType::Left && plan_.type != JoinType::LeftAnti && plan_.type != JoinType::Full &&
                                 CannotFail(plan_.left);
    return *ends_without_build_rows_;
  }
  // The probe scan drops every row without a match, so no row needs an index.
  void SettleInScan(std::atomic<bool>& built) {
    filter_only_ = true;
    store_.reset();
    locals_.clear();
    takes_rows_.store(true, std::memory_order_release);
    built = true;
  }
  // What it hands on of a batch then: all of it, or some of its columns as they are.
  bool HandsOnAll(const Batch& batch) const {
    return plan_.output_columns.empty() && plan_.schema.fields.size() == batch.schema().fields.size();
  }
  Batch TakeColumns(const Batch& batch) const {
    const auto columns = Columns(batch);
    std::pmr::vector<Column> taken(resource_.get());
    taken.reserve(plan_.schema.fields.size());
    for (const auto c : plan_.output_columns) taken.push_back(columns[c]);
    return MakeSinkBatch(budget_, plan_.schema, batch.num_rows(), taken);
  }
  // Every probe range and every range of build rows has published its own buffers. Freeing the
  // build side of a large join takes many milliseconds, and it can run host code or the cancel
  // hook of a query. So this holds no lock meanwhile, and the next stage does not wait for it.
  InvokeResult FinishProbe(QueryState& query, OutputState& output) {
    const auto announce = [&] {
      std::lock_guard lock(output.mutex);
      output.finished = true;
      output.Notify();
    };
    // What is not freed yet still counts against the query. So the next stage begins before that
    // only if hardly any of the limit is in use. Else it could spill, or fail, for memory that it
    // gets a moment later.
    const auto& state = budget_->state();
    const bool early = state->Available() >= state->limit - state->limit / 16;
    if (early) {
      announce();
      query.Wake();
    }
    output.ReleaseBatches();
    range_.reset();
    store_.reset();
    matched_build_.Clear();
    locals_.clear();
    takers_.clear();
    if (!early) announce();
    return InvokeResult::Finished;
  }

  // Once the build side is complete, and before anybody probes it. A row can have one partner at most, so what comes out of a batch has a
  // bound, and there is memory for one batch in each context. Joins with other conditions or with build rows at the end go the usual way.
  void PrepareToTake(const OutputState& output) {
    if (output.taker.expired() || plan_.filter || plan_.right_keys.empty() || range_ ||
        resource_->ledger()->spill || !store_->received_rows()) return;
    if (!LeftOnly(plan_.type) && !((plan_.type == JoinType::Inner || plan_.type == JoinType::Left) && store_->HasUniqueKeys())) return;
    SizeRanges(kPairs);
    if (!plenty_) return;
    taker_most_ = most_;
    taker_share_ = share_;
    takers_.resize(locals_.size());
    takes_rows_.store(true, std::memory_order_release);
  }

  // Called with mutex_ held. Sets how many rows and bytes a batch of the next
  // ranges can have, up to `rows`. A batch of rows of the usual size takes a
  // small part of the limit. If they are too long for that, it gets fewer.
  void SizeRanges(uint32_t rows) {
    const auto build_rows = std::max<size_t>(1, store_->row_count());
    if (!sized_) {
      // A probe row without a partner takes nulls, also if there is no build row to go by.
      uint64_t nulls = 0;
      for (auto c : copied_.right) nulls += NullBytes(plan_.right.plan->schema.fields[c].type);
      copied_.build_bytes = std::max(nulls, store_->AllBytes(copied_.right) / build_rows);
      sized_ = true;
    }
    if (tail_ && !tail_bytes_)
      tail_bytes_ = Emitted::kScratch + emitted_.nulls + store_->AllBytes(emitted_.columns) / build_rows;
    const bool emits = plan_.filter || !RightOnly(plan_.type);
    const auto width = tail_ ? tail_bytes_ : emits ? copied_.fixed + copied_.build_bytes + left_bytes_ : sizeof(Pair);
    const auto free = Free();
    room_ = std::max(room_, free);
    // With few cores, each thread of the next steps can hold a batch for long. So batches are large only until three
    // quarters of the memory are taken. In the last one there has to be room for one in each thread.
    const auto large = free > room_ / 4 ? (free - room_ / 4) / 4 : 0;
    most_ = static_cast<uint32_t>(std::clamp<uint64_t>(std::max(large, free / 4 / locals_.size()) / width, 1, rows));
    // Matches can repeat a row that is much longer than usual, in all contexts at
    // once. Leave some room above the usual size, or half of the ranges would
    // hand over a few rows to another batch. The upper bound also keeps the
    // offsets of a column within 32 bits.
    const auto usual = most_ * width;
    share_ = std::min(kMostBytes, std::max<uint64_t>(usual + usual / 8, free / 4 / locals_.size()));
    plenty_ = 2 * locals_.size() * (kScratchBytes + usual) <= free / 2;
  }

  bool HasForeignLeftOutput(const Batch& batch) const {
    const auto nleft = plan_.left.plan->schema.fields.size();
    const auto cols = Columns(batch);
    for (size_t out = 0; out < plan_.schema.fields.size(); ++out) {
      const auto source = plan_.output_columns.empty() ? out : plan_.output_columns[out];
      if (source < nleft && !cols[source].ChargedTo(*budget_)) return true;
    }
    return false;
  }

  // Called with mutex_ held. Whether this join can hand on the left columns of `batch` without copying them.
  // The next step then keeps all of it for a while, so there has to be room for one like it in each context.
  // With less, a copy of a few rows at a time is better — unless the left batch takes no memory of this query
  // (such as a table in memory), or a single row needs much of what is left. When the next stage keeps all rows
  // (StoreRows), foreign batches are copied into the budget so uncounted application memory cannot pile up.
  bool CanHandOn(const Batch& batch, uint64_t bytes, bool keeps_rows) const {
    const bool foreign = HasForeignLeftOutput(batch);
    if (keeps_rows && foreign) return false;
    if (bytes <= room_ / locals_.size()) return true;
    return foreign || MaxRowBytes(batch, copied_.left, 0, batch.num_rows()) > Free() / 4 / locals_.size();
  }

  // Called with mutex_ held. Whether a non-membership join can hand on the left columns of `batch` without copying.
  // Foreign batches from in-memory tables cost no working memory, so only the new columns must fit in `share_`: the right ones, and the
  // texts that have to be written out.
  // Charged batches must fit together with the new right columns within `share_`. When the next stage keeps all rows,
  // foreign batches are copied into the budget instead of handed on uncounted.
  bool CanHandOnJoin(const Batch& batch, uint64_t left_bytes, uint64_t right_bytes, bool keeps_rows) const {
    if (right_bytes > share_ || right_bytes > kMostBytes) return false;
    const bool foreign = HasForeignLeftOutput(batch);
    if (keeps_rows && foreign) return false;
    return foreign || left_bytes + right_bytes <= share_;
  }

  // Whether the next step reads output column `out` as codes, if it comes like that.
  bool TakesCodes(size_t out) const { return out < 64 && (active_coded_ & (uint64_t{1} << out)); }

  // Whether no output column of this batch takes memory of the query. Texts that have to be written out do not count.
  bool AllForeignLeftOutput(const Batch& batch) const {
    const auto cols = Columns(batch);
    for (size_t out = 0; out < plan_.schema.fields.size(); ++out) {
      const auto& col = cols[plan_.output_columns.empty() ? out : plan_.output_columns[out]];
      if (col.ChargedTo(*budget_) && (!Dictionary(col) || TakesCodes(out))) return false;
    }
    return true;
  }

  // About how many bytes the texts of the batch have that come as codes, and that the next step needs as texts.
  uint64_t WrittenTextBytes(const Batch& batch) const {
    const auto nleft = plan_.left.plan->schema.fields.size();
    const auto cols = Columns(batch);
    uint64_t bytes = 0;
    for (size_t out = 0; out < plan_.schema.fields.size(); ++out) {
      const auto source = plan_.output_columns.empty() ? out : plan_.output_columns[out];
      if (source < nleft && Dictionary(cols[source]) && !TakesCodes(out))
        bytes += ColumnRangeBytes(plan_.schema.fields[out].type, cols[source], 0, batch.num_rows());
    }
    return bytes;
  }

  // Copies the columns of the first pairs that fit into one batch, and reduces `pairs` to those. Nearly always all of
  // them fit. So copy first, and count the bytes of each pair only if that finds too many.
  template <class Make>
  auto Fit(const ProbeContext& p, std::span<const Pair>& pairs, const Make& make) const {
    for (;;) try {
      const auto beside = pairs.size() * (copied_.fixed + copied_.text_nulls);
      if (!copied_.nested && beside <= p.share)
        if (auto made = make(p.share - beside)) return std::move(*made);
      pairs = pairs.first(FitPairs(copied_, *store_, *p.left, pairs, p.share, kUnknown));
      return *make(UINT64_MAX);
    } catch (const EngineError& error) {
      // The share was there when this range began. The stages below can have taken it since then.
      if (error.code() != ErrorCode::ResourceLimit || pairs.size() < 2) throw;
      pairs = pairs.first(pairs.size() / 2);
    }
  }
  void RebuildOutputSizing() {
    copied_.Reset();
    copied_.AddMatches(plan_, active_coded_, counted_mask_);
    if (!plan_.filter && (LeftOnly(plan_.type) || RightOnly(plan_.type))) {
      for (size_t out = 0; out < plan_.schema.fields.size(); ++out) {
        const uint64_t bit = out < 64 ? (uint64_t{1} << out) : 0;
        if (LeftOnly(plan_.type)) {
          copied_.AddLeft(static_cast<uint32_t>(plan_.output_columns.empty() ? out : plan_.output_columns[out]),
                          plan_.schema.fields[out].type, out, active_coded_);
        } else if (bit & active_coded_) {
          copied_.fixed += Copied::kCodeBytes;
          copied_.right_fixed += Copied::kCodeBytes;
        } else if (bit & counted_mask_) {
          const uint64_t bytes = NullBytes(plan_.schema.fields[out].type);
          copied_.fixed += bytes;
          copied_.right_fixed += bytes;
        } else {
          copied_.Add(copied_.right, static_cast<uint32_t>(plan_.output_columns.empty() ? out : plan_.output_columns[out]),
                      plan_.schema.fields[out].type);
        }
      }
    }
    emitted_.Reset(plan_, active_coded_, counted_mask_);
  }

  Batch GatherFit(const ProbeContext& p, std::span<const Pair>& pairs, const Schema& schema, const QueryState& query) const {
    return Fit(p, pairs, [&](uint64_t room) {
      return store_->Gather(budget_, *resource_, schema, *p.left, pairs, query, room, active_coded_, counted_mask_);
    });
  }
  // The same for the columns that the filter reads.
  std::pmr::vector<Column> GatherTested(const ProbeContext& p, std::span<const Pair>& pairs, const QueryState& query) const {
    return Fit(p, pairs, [&](uint64_t room) { return store_->GatherTested(budget_, *resource_, *p.left, pairs, query, room); });
  }

  uint64_t Free() const { return budget_->state()->Room(); }

  // What a finished batch takes while it waits for its turn, without the columns that belong to the caller,
  // or nothing if there is no room for it. Waiting batches take at most a quarter of what the join could
  // have. With few cores a thread can be away for long, and the others would fill the memory that it needs
  // when it goes on.
  std::optional<uint64_t> ParkedSize(const Batch& batch) const {
    uint64_t bytes = 0;
    for (size_t c = 0; c < Columns(batch).size(); ++c)
      if (const auto& col = Columns(batch)[c]; !left_in_memory_ || col.ChargedTo(*budget_))
        bytes += ColumnRangeBytes(batch.schema().fields[c].type, col, 0, batch.num_rows());
    const auto parked = publisher_.parked_bytes();
    if (parked + bytes > (Free() + parked) / 4) return std::nullopt;
    return bytes;
  }

  // Called with mutex_ held. Whether this context can have scratch space and a range when each range has made another batch.
  // That leaves half of the free memory to the rest of the query, and half of all to the readers of the probe side: the scratch
  // space that contexts have by now counts too, or each further one would take half of what the others have left.
  bool HasRoom(size_t index) const {
    const uint64_t have = std::ranges::count_if(locals_, [](const auto& local) { return local != nullptr; });
    const auto free = Free(), ranges = reserved_ + share_;
    return ranges + kScratchBytes <= free / 2 && ranges + kScratchBytes * (have + !locals_[index]) <= (free + kScratchBytes * have) / 2;
  }

  ProbeContext& Local(std::size_t i) {
    if (!locals_[i]) locals_[i] = std::allocate_shared<ProbeContext>(
        ResourceAllocator<ProbeContext>(resource_), resource_.get());
    return *locals_[i];
  }

  // A membership join produces at most one output per probe row. Keep the
  // selected offsets directly, without materializing build/probe pairs. The
  // first call finds the rows of the range that stay. Each call makes a batch
  // of those that fit.
  void ProbeMembership(ProbeContext& p, bool keeps_rows) {
    if (p.lane < p.count) {
      p.selection.resize(p.count);
      // Count in a local: a member would go through memory for each row, because the selection could overlap it.
      size_t staying = 0;
      const bool semi = plan_.type == JoinType::LeftSemi;
      while (p.lane < p.count) {
        const auto n = std::min(kLookup, p.count - p.lane);
        const auto begin = p.begin + p.lane;
        p.lane += n;
        if (!store_->ProbeAny(*p.left, begin, n, p.lookup)) {
          if (semi) continue;
          std::iota(p.selection.begin() + staying, p.selection.begin() + staying + n, begin);
          staying += n;
          continue;
        }
        for (uint32_t i = 0; i < n; ++i) {
          p.selection[staying] = begin + i;
          staying += (p.lookup.groups[i] != missing) == semi;
        }
      }
      p.staying = static_cast<uint32_t>(staying);
      p.taken = 0;
    }
    auto selected = std::span<const uint32_t>(p.selection).subspan(p.taken, p.staying - p.taken);
    if (selected.empty()) return;
    const auto input = Columns(*p.left);
    struct DictOut {
      uint8_t width;
      StringColumnView view;
      uint64_t text_bytes = 0;
    };
    std::pmr::vector<DictOut> dict_outs(resource_.get());
    std::pmr::vector<std::pair<size_t, size_t>> var_outs(resource_.get());
    for (size_t out = 0; out < plan_.schema.fields.size(); ++out) {
      const auto source = plan_.output_columns.empty() ? out : plan_.output_columns[out];
      const auto& type = plan_.schema.fields[out].type;
      if (Dictionary(input[source])) {
        if (!TakesCodes(out)) dict_outs.push_back({type.offset_width(), StringColumnView(input[source])});
      } else if (type.has_byte_offsets() || type.is_nested()) {
        var_outs.emplace_back(out, source);
      }
    }
    const bool has_dict_out = !dict_outs.empty();
    // If all rows stay, they go on without a copy, in several pieces perhaps if texts have to be written out. But a part of a batch would
    // keep all of its memory.
    const bool whole = p.staying == p.count && !(keeps_rows && HasForeignLeftOutput(*p.left)) &&
                       (p.count == p.left->num_rows() || AllForeignLeftOutput(*p.left));
    if (has_dict_out) {
      size_t count = 0;
      uint64_t used = 0;
      std::pmr::vector<uint64_t> row_dict_sz(dict_outs.size(), 0, resource_.get());
      for (size_t i = 0; i < selected.size(); ++i) {
        const uint32_t row = selected[i];
        uint64_t row_bytes = whole ? 0 : copied_.fixed;
        bool overflow = false;
        for (size_t d = 0; d < dict_outs.size(); ++d) {
          const auto s = dict_outs[d].view.Get(row);
          const uint64_t sz = s ? s->size() : 0;
          row_dict_sz[d] = sz;
          row_bytes += 1 + dict_outs[d].width + sz;
          if (dict_outs[d].width == 4 && dict_outs[d].text_bytes + sz > uint64_t{INT32_MAX}) overflow = true;
        }
        for (const auto [out, source] : var_outs)
          if (!whole) row_bytes += ColumnRangeBytes(plan_.schema.fields[out].type, input[source], row, 1);
        if (count && (overflow || used + row_bytes > p.share)) break;
        used += row_bytes;
        for (size_t d = 0; d < dict_outs.size(); ++d) dict_outs[d].text_bytes += row_dict_sz[d];
        ++count;
      }
      selected = selected.first(std::max<size_t>(1, count));
    } else if (!whole) {
      const auto bytes = [&](uint64_t rows) {
        return rows * copied_.fixed + copied_.LeftBytes(*p.left, selected[0], selected[rows - 1] - selected[0] + 1);
      };
      selected = selected.first(std::max<uint64_t>(1, LongestFit(selected.size(), p.share, bytes)));
    }
    p.taken += static_cast<uint32_t>(selected.size());
    std::pmr::vector<Column> columns(resource_.get());
    columns.reserve(plan_.schema.fields.size());
    for (size_t out = 0; out < plan_.schema.fields.size(); ++out) {
      const auto source = plan_.output_columns.empty() ? out : plan_.output_columns[out];
      const auto& col = input[source];
      if (Dictionary(col) && !TakesCodes(out)) {
        columns.push_back(MakeStrings(budget_, selected.size(), plan_.schema.fields[out].type.offset_width(),
                                      [&, view = StringColumnView(col)](size_t i) { return view.Get(selected[i]); }));
      } else if (whole) {
        columns.push_back(col);
        columns.back().offset += selected.front();
      } else if (Dictionary(col)) {
        columns.push_back(GatherCodes(budget_, col, selected, false));
      } else {
        columns.push_back(GatherColumn(budget_, plan_.schema.fields[out], col, selected, true));
      }
    }
    p.pending = MakeSinkBatch(budget_, plan_.schema, selected.size(), columns);
  }

  // Each context records the build rows its own range matched, outside
  // mutex_, so the others go on probing. The unmatched rows are read only
  // after every range has published under mutex_.
  void MarkMatched(std::span<const Pair> pairs) {
    if (matched_build_.empty()) return;
    for (const auto pair : pairs)
      if (pair.right != missing) matched_build_.Set(pair.right);
  }

  void ExpandUnfiltered(ProbeContext& p, const QueryState& query, bool keeps_rows) {
    if (LeftOnly(plan_.type)) return ProbeMembership(p, keeps_rows);
    if (RightOnly(plan_.type)) return MarkPartners(*store_, matched_build_, p);
    if (p.whole_batch && ExpandWholeBatch(p, query)) return;
    const bool keep_left = KeepUnmatchedLeft(plan_.type);
    if (p.taken < p.staying) {
      while (p.taken < p.staying && p.result.size() < p.most) {
        const uint32_t right = p.selection[p.taken++];
        if (keep_left || right != missing) p.result.push_back({p.begin + p.taken - 1, right});
      }
      if (!p.result.empty()) return Emit(p, query);
    }
    if (plan_.one_partner) keep_left ? ExpandPairs<true, true>(p) : ExpandPairs<false, true>(p);
    else keep_left ? ExpandPairs<true, false>(p) : ExpandPairs<false, false>(p);
    Emit(p, query);
  }

  // Of up to 64 rows from `first` on, writes those with a bit in `word` to `rows` and their partners to `kept`. Returns how many. There is room
  // for all of them.
  static uint32_t KeepPartners(const uint32_t* partners, uint64_t word, uint32_t first, uint32_t count, uint32_t* kept, uint32_t* rows) {
    const auto found = static_cast<uint32_t>(std::popcount(word));
    if (found == count) {
      std::memcpy(kept, partners, count * sizeof(uint32_t));
      std::iota(rows, rows + count, first);
    } else if (found > 16) {
      // Whether a single row has a partner is hard to foresee, so this does not depend on it.
      for (uint32_t lane = 0, n = 0; lane < count; ++lane) {
        kept[n] = partners[lane];
        rows[n] = first + lane;
        n += (word >> lane) & 1;
      }
    } else {
      for (uint32_t n = 0; word; word &= word - 1, ++n) {
        const auto lane = static_cast<uint32_t>(std::countr_zero(word));
        kept[n] = partners[lane];
        rows[n] = first + lane;
      }
    }
    return found;
  }

  // Whole-batch pass-through when each probe row has at most one partner: hands left columns through
  // unchanged for single-row keyless joins, unique-key LEFT/FULL joins, and unique-key INNER/RIGHT
  // joins where every row of the batch matches. If some do not, those joins copy the others at once: many small
  // batches cost the next step more than the copy. Returns false if it falls back to normal pair emission.
  bool ExpandWholeBatch(ProbeContext& p, const QueryState& query) {
    const uint32_t all = p.count;
    const uint64_t right_beside = uint64_t{all} * (copied_.right_fixed + copied_.right_text_nulls);
    if (right_beside > p.share) {
      p.whole_batch = false;
      return false;
    }
    const uint64_t right_room = p.share - right_beside;
    auto try_gather = [&](auto&& make) -> std::optional<Batch> {
      try {
        return make();
      } catch (const EngineError& e) {
        if (e.code() == ErrorCode::ResourceLimit) return std::nullopt;
        throw;
      }
    };
    if (store_->IsSingleKeylessRow() || store_->IsEmptyKeyless()) {
      auto batch = try_gather([&] {
        return store_->GatherSingleRowPassThrough(
            budget_, *resource_, plan_.schema, *p.left, query, right_room, active_coded_, counted_mask_);
      });
      if (!batch) {
        p.whole_batch = false;
        return false;
      }
      if (!matched_build_.empty() && store_->IsSingleKeylessRow()) matched_build_.Set(0);
      p.pending = std::move(*batch);
      p.lane = p.probed = all;
      return true;
    }
    const bool keep_left = KeepUnmatchedLeft(plan_.type);
    // The partner of each row, or `missing`. But without `pieces`, from the first row without one on, only the partners that there are, and
    // then their rows are listed in `left_rows`. Most joins find a partner for each row, and need no list.
    p.selection.resize(all);
    uint32_t found = 0;  // how many are listed
    bool listed = false, misses = false;
    const auto list = [&](uint32_t first) {
      if (std::exchange(listed, true)) return;
      p.left_rows.resize(all);
      std::iota(p.left_rows.begin(), p.left_rows.begin() + first, 0u);
      found = first;
    };
    const auto fallback = [&](uint32_t probed_rows) {
      // The pairs want the partner of each row. None has to move to a place before its own.
      if (listed)
        for (uint32_t row = probed_rows; row-- > 0;) p.selection[row] = found && p.left_rows[found - 1] == row ? p.selection[--found] : missing;
      p.whole_batch = false;
      p.taken = 0;
      p.staying = probed_rows;
      p.lane = p.probed = probed_rows;
      return false;
    };
    for (uint32_t pos = 0; pos < all; pos += kLookup) {
      const uint32_t n = std::min(kLookup, all - pos);
      const bool any = store_->ProbePartners(*p.left, pos, n, p.lookup);
      if (!any) {
        misses = true;
        if (p.pieces) std::fill_n(p.selection.data() + pos, n, missing);
        else list(pos);
      }
      for (uint32_t off = 0; any && off < n; off += 64) {
        const uint32_t wlen = std::min(64u, n - off);
        const uint64_t full = wlen == 64 ? ~uint64_t{0} : ((uint64_t{1} << wlen) - 1);
        const uint64_t word = p.lookup.partners[off / 64] & full;
        const auto* const partners = p.lookup.groups.data() + off;
        if (word != full) {
          misses = true;
          if (!p.pieces) list(pos + off);
        }
        if (listed) {
          if (word) found += KeepPartners(partners, word, pos + off, wlen, p.selection.data() + found, p.left_rows.data() + found);
          continue;
        }
        if (!word) std::fill_n(p.selection.data() + pos + off, wlen, missing);
        else std::memcpy(p.selection.data() + pos + off, partners, wlen * sizeof(uint32_t));
      }
      if (!keep_left && p.pieces && misses) return fallback(pos + n);
    }
    if (listed) {
      const auto left_rows = std::span<const uint32_t>(p.left_rows).first(found), matches = std::span<const uint32_t>(p.selection).first(found);
      const uint64_t beside = uint64_t{found} * (copied_.fixed + copied_.text_nulls);
      std::optional<Batch> batch;
      if (found && beside <= p.share)
        batch = try_gather([&] {
          return store_->GatherMatches(budget_, *resource_, plan_.schema, *p.left, left_rows, matches, query, p.share - beside, active_coded_, counted_mask_);
        });
      if (found && !batch) return fallback(all);
      if (!matched_build_.empty())
        for (const auto right : matches) matched_build_.Set(right);
      if (batch) p.pending = std::move(*batch);
      p.lane = p.probed = all;
      return true;
    }
    const auto right_rows = std::span<const uint32_t>(p.selection).first(all);
    if (copied_.right_nested && store_->PairBytes(right_rows, copied_.right) > right_room) return fallback(all);
    auto batch = try_gather([&] {
      return store_->GatherLeftPassThrough(
          budget_, *resource_, plan_.schema, *p.left, right_rows, query, right_room, active_coded_, counted_mask_);
    });
    if (!batch) return fallback(all);
    if (!matched_build_.empty()) {
      for (const uint32_t r : right_rows)
        if (r != missing) matched_build_.Set(r);
    }
    p.pending = std::move(*batch);
    p.lane = p.probed = all;
    return true;
  }

  // Of a join without other conditions that keeps the left rows without a partner or drops them. In `next` is the next partner of the
  // row `lane` if it had one already, or else nothing. With `one_partner` it is an error if there is a next one.
  template <bool keep_left, bool one_partner>
  void ExpandPairs(ProbeContext& p) {
    const bool unique = store_->HasUniqueKeys();
    while (p.lane < p.count && p.result.size() < p.most) {
      if (p.next != missing) {
        p.result.push_back({p.begin + p.lane, p.next});
        p.next = store_->Next(p.next);
        p.lane += p.next == missing;
        continue;
      }
      if (p.lane == p.probed) {
        const auto n = std::min(kLookup, p.count - p.lane);
        p.probed += n;
        if (!store_->ProbePartners(*p.left, p.begin + p.lane, n, p.lookup)) {
          if (keep_left) p.lookup.partners.fill(0);
          else p.lane = p.probed;
        }
        if (p.lane == p.probed) continue;
      }
      // The rows of one word. Whether a single one has a partner is hard to foresee, so the loops without `keep_left` do not depend on it.
      const auto at = p.lane % kLookup, end = std::min(at / 64 * 64 + 64, at + p.probed - p.lane), first = p.begin + p.lane - at;
      auto word = p.lookup.partners[at / 64] & ~uint64_t{0} << (at % 64);
      std::array<Pair, 64> pairs;
      const auto room = p.most - p.result.size();
      size_t n = 0;
      auto next = missing;
      auto lane = at;
      if constexpr (keep_left) {
        const auto stop = static_cast<uint32_t>(std::min<size_t>(end, at + room));
        if (!word) {
          for (; lane < stop; ++lane) pairs[n++] = {first + lane, missing};
        } else if (unique) {
          for (; lane < stop; ++lane) pairs[n++] = {first + lane, p.lookup.groups[lane]};
        } else {
          while (lane < stop) {
            const auto right = p.lookup.groups[lane];
            pairs[n++] = {first + lane, right};
            if (right != missing && (next = store_->Next(right)) != missing) break;
            ++lane;
          }
        }
        p.lane += lane - at;
      } else {
        while (word && n < room && next == missing) {
          lane = at / 64 * 64 + static_cast<uint32_t>(std::countr_zero(word));
          word &= word - 1;
          const auto right = p.lookup.groups[lane];
          pairs[n++] = {first + lane, right};
          if (!unique) next = store_->Next(right);
        }
        p.lane += (next != missing ? lane : word ? lane + 1 : end) - at;
      }
      if constexpr (one_partner)
        if (next != missing) FailOnSecond(*plan_.one_partner);
      p.result.insert(p.result.end(), pairs.begin(), pairs.begin() + n);
      p.next = next;
    }
  }

  // Makes a batch of the first rows in `result`, at most of so many. The others wait for the next call.
  void Emit(ProbeContext& p, const QueryState& query, size_t most = SIZE_MAX) {
    if (p.result.empty()) return;
    auto pairs = std::span<const Pair>(p.result).first(std::min(most, p.result.size()));
    p.pending = GatherFit(p, pairs, plan_.schema, query);
    MarkMatched(pairs);
    p.result.erase(p.result.begin(), p.result.begin() + pairs.size());
  }

  // Whether a finished build side has runs of rows that are worth it. A run costs about as much as copying three pairs.
  bool InRuns() const {
    const auto rows = store_->row_count();
    return tests_runs_ && rows && (rows <= 64 || rows / 8 >= store_->batch_count());
  }

  // Does what Expand does for a join without keys, but copies no row before the filter has kept its pair. One row of a side at a
  // time meets a run of rows of the other side. Goes on until there is a whole batch or many pairs were tested, because the
  // threads meet after each call. Returns how many it tested.
  uint64_t ExpandRuns(ProbeContext& p, const QueryState& query) {
    const auto build = static_cast<uint32_t>(store_->row_count());
    uint64_t tested = 0;
    while (p.lane < p.count && p.result.size() < p.most && tested < kRangePairs) {
      const auto lanes = std::min(p.count - p.lane, kStepPairs / build);
      if (p.next == 0 && lanes >= build) tested += uint64_t{TestBuildRows(p, build, std::min({lanes, p.step, p.most * 4}))} * build;
      else tested += TestLeftRow(p, build);
    }
    Emit(p, query, p.most);
    return tested;
  }

  template <class Make>
  static void AppendPairs(std::pmr::vector<Pair>& pairs, std::span<const uint32_t> rows, const Make& make) {
    const auto count = pairs.size();
    pairs.resize(count + rows.size());
    std::ranges::transform(rows, pairs.data() + count, make);
  }

  // Tests a block of left rows against each build row, and returns how many. The pairs come in the order of the build rows,
  // and go to `result` in that of the left rows.
  uint32_t TestBuildRows(ProbeContext& p, uint32_t build, uint32_t lanes) {
    if (!p.for_build) p.for_build.emplace(*plan_.filter, plan_.left.plan->schema.fields.size(), false);
    const auto begin = p.begin + p.lane;
    const auto input = Columns(*p.left);
    const bool left_only = LeftOnly(plan_.type), right_only = RightOnly(plan_.type);
    p.candidates.clear();
    p.places.assign(lanes, 0);
    auto* const places = p.places.data();
    uint32_t open = lanes;
    bool shrunk = false;
    for (uint32_t id = 0; id < build && open; ++id) {
      if (right_only && matched_build_.Test(id, std::memory_order_relaxed)) continue;
      const auto [batch, row] = store_->RowOf(id);
      p.for_build->SetRow(Columns(store_->BatchAt(batch)), row);
      const auto selected = p.for_build->Select(p.scratch, input, begin, lanes, p.selection);
      if (right_only) {
        if (!selected.empty()) matched_build_.Set(id, std::memory_order_relaxed);
        continue;
      }
      if (left_only) {
        for (const auto lane : selected) open -= places[lane]++ == 0;
        continue;
      }
      for (const auto lane : selected) ++places[lane];
      AppendPairs(p.candidates, selected, [&](uint32_t lane) { return Pair{lane, id}; });
      // If too many pairs fit, the later rows of the block wait for the next one. So these take little memory.
      while (p.candidates.size() > size_t{p.most} * 2 && lanes > 1) {
        lanes /= 2;
        shrunk = true;
        std::erase_if(p.candidates, [&](Pair pair) { return pair.left >= lanes; });
      }
    }
    p.lane += lanes;
    if (shrunk) p.step = lanes;
    else if (lanes == p.step && p.candidates.size() <= p.most) p.step = std::min(lanes * 2, kRunRows);
    if (right_only) return lanes;
    if (left_only) {
      for (uint32_t lane = 0; lane < lanes; ++lane)
        if ((places[lane] != 0) == (plan_.type == JoinType::LeftSemi)) p.result.push_back({begin + lane, missing});
      return lanes;
    }
    const bool keep_left = KeepUnmatchedLeft(plan_.type);
    const auto kept = p.result.size();
    p.result.resize(kept + p.candidates.size() + (keep_left ? std::count(places, places + lanes, 0u) : 0));
    auto* const result = p.result.data() + kept;
    uint32_t place = 0;
    for (uint32_t lane = 0; lane < lanes; ++lane) {
      const auto matches = std::exchange(places[lane], place);
      if (!matches && keep_left) result[place++] = {begin + lane, missing};
      place += matches;
    }
    for (const auto pair : p.candidates) result[places[pair.left]++] = {begin + pair.left, pair.right};
    return lanes;
  }

  // Tests the next run of build rows against one left row, and returns how many.
  uint32_t TestLeftRow(ProbeContext& p, uint32_t build) {
    if (!p.for_left) p.for_left.emplace(*plan_.filter, plan_.left.plan->schema.fields.size(), true);
    const auto left = p.begin + p.lane;
    const auto [batch, row] = store_->RowOf(p.next);
    const auto& rows = store_->BatchAt(batch);
    const auto count = std::min({static_cast<uint32_t>(rows.num_rows()) - row, p.most, kPairs});
    p.for_left->SetRow(Columns(*p.left), left);
    const auto selected = p.for_left->Select(p.scratch, Columns(rows), row, count, p.selection);
    p.matched |= !selected.empty();
    const bool left_only = LeftOnly(plan_.type);
    if (RightOnly(plan_.type)) for (const auto i : selected) matched_build_.Set(p.next + i, std::memory_order_relaxed);
    else if (!left_only) AppendPairs(p.result, selected, [&, next = p.next](uint32_t i) { return Pair{left, next + i}; });
    p.next += count;
    // A match settles a row of a semi or anti join.
    if (p.next < build && !(left_only && p.matched)) return count;
    if (p.matched ? plan_.type == JoinType::LeftSemi : KeepUnmatchedLeft(plan_.type) || plan_.type == JoinType::LeftAnti)
      p.result.push_back({left, missing});
    p.matched = false;
    p.next = 0;
    ++p.lane;
    return count;
  }

  void Expand(ProbeContext& p, const QueryState& query) {
    if (!p.result.empty()) return Emit(p, query);
    auto& candidates = p.candidates;
    candidates.clear();
    const bool skip_matched = RightOnly(plan_.type) && filter_non_throwing_;
    const auto first = p.lane, begin = p.begin, count = p.count;
    // The cursor advances over at most one minibatch of left rows and one batch
    // of matching build rows. Resume a long duplicate chain at its saved link.
    // It is local, so that a row does not read and write the members of `p`.
    {
      const size_t most = p.most;
      auto lane = p.lane, next = p.next;
      size_t visited = 0;
      while (lane < count && candidates.size() < most && visited < kPairs * 4) {
        if (next != missing) {
          ++visited;
          if (!skip_matched || !matched_build_.Test(next, std::memory_order_relaxed))
            candidates.push_back({begin + lane, next});
          next = store_->Next(next);
        }
        if (next == missing && (lane = p.lookup.NextPartner(lane + 1, count)) < count) next = p.lookup.groups[lane];
      }
      p.lane = lane;
      p.next = next;
    }
    std::span<const uint32_t> selected;
    if (!candidates.empty()) {
      std::span<const Pair> pairs = candidates;
      const auto columns = GatherTested(p, pairs, query);
      if (const auto fit = pairs.size(); fit < candidates.size()) {
        // Go on with the first one that has no room.
        p.lane = candidates[fit].left - p.begin;
        p.next = candidates[fit].right;
        candidates.resize(fit);
      }
      selected = SelectRows(p.scratch, *plan_.filter, columns, 0, candidates.size(), p.selection, nullptr);
    }
    Settle(p, query, first, selected);
  }

  // Goes on with the candidates that the filter selected. They are for the probe rows from `first` to `lane`. All before `lane` have no
  // others.
  void Settle(ProbeContext& p, const QueryState& query, uint32_t first, std::span<const uint32_t> selected) {
    const std::span<const Pair> pairs = p.candidates;
    const auto begin = p.begin, count = p.count;
    if (RightOnly(plan_.type)) {
      for (auto idx : selected) matched_build_.Set(pairs[idx].right, std::memory_order_relaxed);
      return;
    }
    const bool keep_left = KeepUnmatchedLeft(plan_.type), left_only = LeftOnly(plan_.type);
    if (!keep_left && !left_only) {
      for (const auto i : selected) p.result.push_back(pairs[i]);
      p.matched = false;
      return Emit(p, query);
    }
    const bool semi = plan_.type == JoinType::LeftSemi, keep_unmatched = keep_left || plan_.type == JoinType::LeftAnti;
    std::size_t i = 0, selected_at = 0;
    bool matched = p.matched;
    for (auto lane = first; lane < count && lane <= p.lane; ++lane) {
      const auto row = begin + lane;
      for (; i < pairs.size() && pairs[i].left == row; ++i) {
        if (selected_at == selected.size() || selected[selected_at] != i) continue;
        ++selected_at;
        matched = true;
        if (!left_only) p.result.push_back(pairs[i]);
      }
      if (lane == p.lane) {
        if (!matched || !left_only) break;
        // A match settles a semi/anti row even if its chain continues.
        ++p.lane;
        if (p.lane < count) p.next = p.lookup.groups[p.lane];
      }
      if (matched ? semi : keep_unmatched) p.result.push_back({row, missing});
      matched = false;
    }
    p.matched = matched;
    Emit(p, query);
  }

  // Whether a join without keys finds all its pairs in an order.
  bool SearchesAll(size_t context) {
    if (!range_ || !range_->ready() || !plan_.right_keys.empty()) return false;
    const auto reading = range_->Read(context);
    return reading && range_->HasOrder(reading, 0);
  }

  // Counts rows that were tested one by one for so many probe rows, as long as the join has no order.
  void CountTests(size_t context, uint64_t tests, uint32_t probes, const QueryState& query) {
    range_->Tested(context, tests, probes, store_->batches(), static_cast<uint32_t>(store_->row_count()), Free(), query);
  }
  // The same after that, for one key.
  void CountKeyTests(size_t context, uint32_t head, uint64_t tests, QueryState& query) {
    if (range_->TestedKey(context, head, static_cast<uint32_t>(std::min<uint64_t>(tests, UINT32_MAX)), query, [&](uint32_t row) { return store_->Next(row); }))
      query.Wake();
  }

  // Whether the context goes on in ExpandRange. Before the join has an order, after the query has taken its memory back, and for
  // probe rows whose bounds the search cannot have, it does and needs no more than a join without a range.
  bool UsesOrder(ProbeContext& p, size_t context) {
    if (range_->ready()) {
      if (!p.range) p.range.emplace();
      if (!p.range->bound) p.range->bound = range_->Bind(context, *p.left, p.begin, p.count);
      return *p.range->bound;
    }
    // In the middle of a row, only ExpandRange knows where to go on.
    if (p.range && (p.range->enters || (!p.range->stop && !p.range->after))) p.range.reset();
    return p.range.has_value();
  }

  // Does what Expand does for a join with a range of a build value. If the key of a probe row has an order, only the build rows in
  // the range are candidates, and most often they need no test. Otherwise all rows of the key are, as in Expand. Returns false if it
  // can do nothing before another thread has sorted the rows of a key.
  bool ExpandRange(ProbeContext& p, QueryState& query, size_t context) {
    if (!p.result.empty()) {
      Emit(p, query);
      return true;
    }
    auto& r = *p.range;
    auto& candidates = p.candidates;
    const bool skip_matched = RightOnly(plan_.type) && filter_non_throwing_;
    // One match settles a row of a semi or anti join.
    const bool one_is_enough = LeftOnly(plan_.type) && range_->rest(true).predicates.empty();
    const auto first = p.lane, begin = p.begin, count = p.count;
    if (r.enters) {  // Nothing holds any more of the row before.
      r.place = r.stop = r.tested = r.from = 0;
      r.last = missing;
      r.after.reset();
    }
    candidates.clear();
    if (range_->ready()) candidates.reserve(p.most);  // Nothing may allocate while there is a Reading.
    struct Visit { uint32_t head, tests; };
    std::array<Visit, kVisits> visits;
    size_t visit_count = 0;
    std::bitset<kLookup> ordered;           // the probe rows whose candidates come from an order
    bool one_by_one = false, exact = true;  // Whether other candidates do not, and whether those need no test for the end.
    bool waits = false;
    const auto find = [&](const RangeSearch::Reading& reading, uint32_t lane) {
      auto found = range_->Find(reading, p.lookup.groups[lane], lane);
      if (found && found->begin != found->end && one_is_enough && found->exact) found->end = found->begin + 1;
      return found;
    };
    auto after = r.after;
    const auto start = r.place;
    const auto last = r.last;
    auto from = r.from;  // of the row at `first`
    {
      const auto reading = range_->Read(context);
      auto lane = p.lane, next = p.next, place = r.place, stop = r.stop, tested = r.tested;
      const auto count_visit = [&] {
        if (tested >= RangeSearch::kFewest && visit_count < kVisits) visits[visit_count++] = {p.lookup.groups[lane], std::exchange(tested, 0)};
      };
      const auto enter = [&] {
        place = stop = tested = r.from = 0;
        r.after.reset();
        r.last = missing;
        const auto head = p.lookup.groups[lane];
        if (!reading || head == missing) return head;
        const auto found = find(reading, lane);
        if (!found) {
          r.enters = waits = range_->IsInLongSort(reading, head);
          return head;
        }
        if (found->begin == found->end) return missing;
        ordered.set(lane);
        exact &= r.exact = found->exact;
        place = found->begin;
        stop = found->end;
        return range_->RowAt(reading, place);
      };
      if (r.enters) {
        r.enters = false;
        next = enter();
      } else if (stop && !reading) {
        // The query took the memory of the order back in the middle of this row. Go through all rows of the key.
        if (last != missing) {
          const auto [batch, row] = store_->RowOf(last);
          after = r.after = {range_->KeyOf(store_->BatchAt(batch), row), last};
        }
        place = stop = 0;
        next = from ? from : p.lookup.groups[lane];
      } else if (stop) {
        ordered.set(lane);
        exact &= r.exact;
      } else if (reading && next != missing && !after) {
        // It is in the middle of the rows of a key, which come in ascending order one by one. If there is an order by now, it takes the
        // others from there.
        if (const auto found = range_->Find(reading, p.lookup.groups[lane], lane)) {
          from = r.from = next;
          ordered.set(lane);
          exact &= r.exact = found->exact;
          place = found->begin;
          stop = found->end;
          next = place < stop ? range_->RowAt(reading, place) : missing;
          tested = 0;
        } else {
          waits = range_->IsInLongSort(reading, p.lookup.groups[lane]);
        }
      }
      size_t visited = 0;
      while (lane < count && candidates.size() < p.most && visited < kPairs * 4 && !waits) {
        if (next != missing) {
          ++visited;
          if (next >= r.from && (!skip_matched || !matched_build_.Test(next, std::memory_order_relaxed))) candidates.push_back({begin + lane, next});
          if (stop) {
            next = ++place < stop ? range_->RowAt(reading, place) : missing;
          } else {
            one_by_one = true;
            ++tested;
            next = store_->Next(next);
          }
        }
        if (next == missing) {
          count_visit();
          place = stop = tested = 0;
          if (++lane < count) next = enter();
        }
      }
      count_visit();
      p.lane = lane, p.next = next;
      r.place = place, r.stop = stop, r.tested = tested;
      if (stop && !candidates.empty() && candidates.back().left == begin + lane) r.last = candidates.back().right;
    }
    std::span<const uint32_t> selected;
    const auto& filter = one_by_one ? *plan_.filter : range_->rest(exact);
    if (filter.predicates.empty()) {
      p.selection.resize(std::max(p.selection.size(), candidates.size()));
      std::iota(p.selection.begin(), p.selection.begin() + candidates.size(), uint32_t{0});
      selected = std::span(p.selection).first(candidates.size());
    } else if (!candidates.empty()) {
      std::span<const Pair> pairs = candidates;
      const auto columns = GatherTested(p, pairs, query);
      if (const auto fit = pairs.size(); fit < candidates.size()) {
        // Go on with the first one that has no room.
        const auto next = candidates[fit];
        const auto lane = next.left - begin;
        const auto taken = std::ranges::count(candidates.begin(), candidates.begin() + fit, next.left, &Pair::left);
        p.lane = lane, p.next = next.right;
        r.enters = false;
        r.place = r.stop = r.tested = 0;
        r.after = lane == first ? after : std::nullopt;
        r.from = lane == first ? from : 0;
        if (r.from && ordered[lane]) {
          // The place of this one is not known, as the order also has rows that came before. So go on one by one after it.
          const auto before = taken ? candidates[fit - 1].right : last;
          if (before != missing) {
            const auto [build_batch, row] = store_->RowOf(before);
            r.after = {range_->KeyOf(store_->BatchAt(build_batch), row), before};
          }
          p.next = r.from;
        } else if (ordered[lane]) {
          r.last = taken ? candidates[fit - 1].right : lane == first ? last : missing;
          if (const auto reading = range_->Read(context)) {
            const auto found = find(reading, lane);
            // A right semi join can have left out rows here that have a match. Then some come again, which does no harm.
            r.place = static_cast<uint32_t>((lane == first && start ? start : found->begin) + taken);
            r.stop = found->end;
            r.exact = found->exact;
          } else {
            r.stop = 1;  // The next step sees that the order is gone, and goes on after `last`.
          }
        }
        candidates.resize(fit);
      }
      selected = SelectRows(p.scratch, filter, columns, 0, candidates.size(), p.selection, nullptr);
      if (after && !selected.empty()) {
        const auto keys = range_->KeysOf(columns, selected, static_cast<uint32_t>(candidates.size()));
        size_t kept = 0;
        for (size_t i = 0; i < selected.size(); ++i) {
          const auto pair = candidates[selected[i]];
          if (pair.left != begin + first || std::pair(keys[i], pair.right) > *after) p.selection[kept++] = selected[i];
        }
        selected = std::span(p.selection).first(kept);
      }
    }
    const auto lane = p.lane;
    Settle(p, query, first, selected);
    const bool worked = lane != first || !candidates.empty();
    if (p.lane != lane) {  // A match settled the row.
      r.enters = true;
    }
    for (const auto& visit : std::span(visits).first(visit_count))
      if (range_->ready()) CountKeyTests(context, visit.head, visit.tests, query);
    return worked || !waits;
  }

  std::shared_ptr<BudgetResource> resource_;
  std::shared_ptr<QueryBudget> budget_;
  const JoinPlan& plan_;
  const uint64_t coded_mask_ = 0;
  const uint64_t counted_mask_ = 0;
  uint64_t active_coded_ = 0;
  std::optional<JoinSequence> sequence_;
  std::optional<BuildStore> store_;
  MatchedBits matched_build_;
  std::optional<RangeSearch> range_;  // Set with the build side, if the filter gives a range.
  // Set under mutex_ when the probe input has ended and every probe range has
  // published. Contexts then take ranges of build rows from tail_position_.
  bool tail_ = false;
  size_t tail_position_ = 0;
  std::pmr::vector<std::shared_ptr<ProbeContext>> locals_;
  // The same for contexts that run TakeRows, and the size of their batches. Each touches only its own.
  std::pmr::vector<std::shared_ptr<ProbeContext>> takers_;
  uint32_t taker_most_ = 0;
  uint64_t taker_share_ = 0;
  std::atomic<bool> takes_rows_{false};
  // Set under mutex_ when the join has published its last rows.
  bool ended_ = false;
  std::optional<bool> ends_without_build_rows_;  // Set under mutex_ when it is first asked.
  std::atomic<bool> broken_{false};  // After an error, see StateLock.
  bool filter_non_throwing_ = false;
  bool left_in_memory_ = false;
  bool tests_runs_ = false;  // whether the filter allows ExpandRuns in place of Expand
  enum class BuildPhase : uint8_t {
    Ingest, Extract, MembershipZero, MembershipInsert, Build, Merge, FilterZero, FilterInsert, Tell
  };
  std::atomic<bool> received_build_batch_{false};
  std::atomic<BuildPhase> build_phase_{BuildPhase::Ingest};
  std::atomic<size_t> extract_tasks_{0}, next_extract_{0}, completed_extract_{0};
  std::atomic<size_t> partitions_{0}, next_partition_{0}, completed_{0};
  std::atomic<size_t> merge_tasks_{0}, next_merge_{0}, completed_merge_{0};
  // The membership bitmap has its own counters: a join whose bitmap does not
  // settle it goes on to build its index and its ordinary filters.
  std::atomic<size_t> membership_zero_tasks_{0}, next_membership_zero_{0}, completed_membership_zero_{0};
  std::atomic<size_t> membership_insert_tasks_{0}, next_membership_insert_{0}, completed_membership_insert_{0};
  std::atomic<size_t> filter_zero_tasks_{0}, next_filter_zero_{0}, completed_filter_zero_{0};
  std::atomic<size_t> filter_insert_tasks_{0}, next_filter_insert_{0}, completed_filter_insert_{0};
  bool deferred_keys_ = false;
  bool filter_only_ = false;
  JoinBounds bounds_;
  std::shared_ptr<OnlyRow> only_row_;  // Who waits for the right side wants to know it.
  std::shared_ptr<BuildRange> build_range_;  // The same.
  bool tells_texts_ = false, tells_range_ = false;  // What the phase Tell says to the left side.
  std::atomic<bool> tell_taken_{false};             // by the context that does it
  // Each range changes these under the lock. They are next to it, so that few
  // cache lines move to the next context.
  alignas(64) std::mutex mutex_;
  // With ordered output a context need not wait for its turn to publish.
  RangePublisher publisher_;
  uint32_t position_ = 0, most_ = kPairs;
  uint64_t share_ = 0, reserved_ = 0;  // the sum of `share` over the ranges at work
  uint64_t room_ = 0;                  // the most memory that was free while the join handed over rows
  bool plenty_ = false;  // room for each context to hold two usual batches
  std::optional<Batch> current_;
  // What the batches of a range copy: `build_bytes` and left_bytes_ are the
  // usual size of the columns whose rows differ. See SizeRanges.
  Copied copied_;
  static constexpr uint32_t kMaxHandOnRows = 65536;
  static constexpr uint64_t kUnknown = uint64_t{1} << 48, kMostBytes = (uint64_t{1} << 28) - 1;
  static constexpr uint64_t kScratchBytes = sizeof(ProbeContext) + Lookup::kStack;
  bool sized_ = false;
  uint64_t left_bytes_ = 0;
  Emitted emitted_;
  uint64_t tail_bytes_ = 0;  // the usual size of a row that it emits
};

class SpillableJoinState final : public JoinState {
 public:
  SpillableJoinState(const std::shared_ptr<BudgetResource>& r, const std::shared_ptr<QueryBudget>& budget,
                     const JoinPlan& plan, size_t contexts, const OutputState& output, JoinReplaySteps steps)
      : JoinState(r, budget, plan, contexts, output),
        order_(plan.KeepsLeftOrder() && output.ordered_output
                   ? std::make_unique<RestoredOrder>(r, budget, plan.schema, output.wanted_rows, contexts) : nullptr),
        grace_(plan, budget, r, contexts, order_.get(), steps, mutex_) {
    if (order_) order_->rows().op = output.op;
  }

  InvokeResult Invoke(QueryState& query, size_t index, OutputState& left, OutputState& right,
                      OutputState& output, std::atomic<bool>& built, JoinFilters* filters) {
    if (in_memory_) {
      if (built.load(std::memory_order_acquire)) grace_.IndexIsBuilt();
      return JoinState::Invoke(query, index, left, right, output, built, filters);
    }
    // First what comes after the join, so that it does not run ahead.
    if (built && order_)
      if (const auto result = order_->Invoke(query, index, output); result != InvokeResult::Waiting || order_->rows().finished) return result;
    StateLock lock(mutex_, broken_, std::defer_lock);
    // During replay only the owner of the next range can publish it. That
    // worker must observe the current output slot even if a peer holds the lock.
    if (built) lock.lock();
    else if (!lock.try_lock()) return InvokeResult::Waiting;
    if (broken_) return InvokeResult::Waiting;
    if (in_memory_) return InvokeResult::Ready;
    auto local = [this](size_t i) -> ProbeContext& { return Local(i); };
    if (built && order_) {
      const auto result = grace_.Replay(query, index, left, order_->rows(), local, lock);
      return result == InvokeResult::Finished ? InvokeResult::Ready : result;
    }
    if (built) return grace_.Replay(query, index, left, output, local, lock);
    ProfileScope phase(output.op, "HashJoin.Build", ProfilePhase::Build);
    const bool spilling = grace_.spilled();
    if (auto step = grace_.BuildInput(query, index, right, *store_, local, filters, resource_, lock)) {
      if (!spilling && grace_.spilled() && filters) grace_.StartScanFilter(*filters, resource_);
      return *step;
    }
    if (grace_.spilled()) {
      // Bound Parquet probe scans dereference every binding when the gate
      // opens. Preserve a published covering range and fill any unfiltered bindings.
      if (filters && (!filters->probe_gate || !*filters->probe_gate)) {
        auto all = std::allocate_shared<RuntimeFilter>(ResourceAllocator<RuntimeFilter>(resource_),
            INT64_MIN, INT64_MAX, 0, 0, resource_.get());
        for (auto& binding : filters->keys) binding.filter = all;
        if (auto filter = grace_.TakeScanFilter()) filters->keys.front().filter = std::move(filter);
      }
      built = true;
      if (filters && filters->probe_gate) *filters->probe_gate = true;
    } else {
      if (grace_.settled()) SettleInScan(built);
      deferred_keys_ = grace_.keys_wait();
      received_build_batch_ = true;
      in_memory_ = true;
    }
    // This one could do the rest alone. But a scan on the left side ends only when all contexts have seen its end.
    query.Wake();
    return InvokeResult::Ready;
  }

 private:
  const std::unique_ptr<RestoredOrder> order_;  // If the next step looks at the order of the left rows.
  GraceJoin grace_;
  std::atomic<bool> in_memory_{false};
};
}  // namespace

JoinPartLimits& PartLimits() {
  static JoinPartLimits limits;
  return limits;
}

std::shared_ptr<const JoinPlan> BindJoin(JoinChild left, JoinChild right,
    const std::vector<std::string>& left_keys, const std::vector<std::string>& right_keys,
    JoinType type, const std::optional<Expr>& filter, const std::string& suffix, const std::vector<std::string>& right_key_names) {
  if (type > JoinType::RightAnti || left_keys.size() != right_keys.size() ||
      (type == JoinType::Cross && !left_keys.empty()))
    throw EngineError(ErrorCode::Invalid, "join type and key counts are incompatible");
  // Leaving out the keys by mistake must not give every pair.
  if (left_keys.empty() && type != JoinType::Cross && !filter)
    throw EngineError(ErrorCode::Invalid, "a join without keys needs a filter; a cross join gives every pair");
  auto plan = std::make_shared<JoinPlan>(std::move(left), std::move(right), type);
  const auto& a = plan->left.plan->schema;
  const auto& b = plan->right.plan->schema;
  for (std::size_t i = 0; i < left_keys.size(); ++i) {
    auto x = KeyIndex(a, left_keys[i]), y = KeyIndex(b, right_keys[i]);
    if (a.fields[x].type.is_nested()) throw EngineError(ErrorCode::Type, "nested join keys are unsupported");
    if (a.fields[x].type != b.fields[y].type)
      throw EngineError(ErrorCode::Invalid, "join key types must match: " + left_keys[i] + " is " + a.fields[x].type.ToString() + " on the left, and " +
          right_keys[i] + " is " + b.fields[y].type.ToString() + " on the right. Cast one of them");
    plan->left_keys.push_back(x);
    plan->right_keys.push_back(y);
  }
  if (LeftOnly(type) && !filter) {
    plan->schema = a;
    return plan;
  }
  if (RightOnly(type) && !filter) {
    plan->schema = b;
    return plan;
  }
  plan->combined = a;
  if (KeepUnmatchedRight(type))
    for (auto& field : plan->combined.fields) field.nullable = true;
  for (std::size_t i = 0; i < b.fields.size(); ++i) {
    auto field = b.fields[i];
    const auto key = static_cast<std::size_t>(std::ranges::find(plan->right_keys, i) - plan->right_keys.begin());
    if (key < right_key_names.size()) field.name = right_key_names[key];
    else if (std::ranges::find(a.fields, field.name, &Field::name) != a.fields.end()) field.name += suffix;
    if (KeepUnmatchedLeft(type)) field.nullable = true;
    plan->combined.fields.push_back(std::move(field));
  }
  auto combined = BindInput(plan->combined);
  if (filter) plan->filter = BindFilter(combined, *filter);
  plan->schema = LeftOnly(type) ? a : RightOnly(type) ? b : plan->combined;
  return plan;
}

Invocation MakeJoinPipeline(std::shared_ptr<const JoinPlan> plan, std::shared_ptr<OutputState> left,
    std::shared_ptr<OutputState> right, std::shared_ptr<OutputState> output,
    std::shared_ptr<std::atomic<bool>> built, std::size_t contexts, std::shared_ptr<JoinFilters> filters,
    JoinBounds bounds, std::shared_ptr<OnlyRow> only_row, std::shared_ptr<BuildRange> build_range) {
  struct Lazy final : TakesRows {
    std::once_flag init;
    std::shared_ptr<JoinState> state;
    std::shared_ptr<SpillableJoinState> spill;
    std::atomic<bool> made{false};  // whether `state` is set, for contexts that come from the step before
    std::shared_ptr<OutputState> output;
    bool Ready() const override {
      if (!made.load(std::memory_order_acquire) || !state->TakesRowsHere()) return false;
      const auto next = output->taker.lock();
      return next && next->Ready();
    }
    void Take(QueryState& query, std::size_t index, const Batch& batch) override {
      const auto next = output->taker.lock();
      state->TakeRows(query, index, batch, *output, *next);
    }
  };
  auto lazy = std::make_shared<Lazy>();
  lazy->output = output;
  left->LetTake(lazy, *output);
  return [=, steps = join_replay_steps](QueryState& query, std::size_t index) {
    std::call_once(lazy->init, [&] {
      auto r = std::make_shared<BudgetResource>(query.budget());
      // Without a key, only a join with a range goes to disk. The others compare all pairs anyway, which they do faster in memory.
      if (r->ledger()->spill && (!plan->right_keys.empty() || RangeTerms::Find(*plan))) {
        // Grace can submit a partition write while its input scan fills the
        // next slot. Use the same grant threshold as the probe channel.
        {
          std::lock_guard lock(right->mutex);
          right->max_buffered = std::max(right->max_buffered, left->max_buffered);
          right->max_buffered_rows = std::max(right->max_buffered_rows, left->max_buffered_rows);
        }
        lazy->spill = std::allocate_shared<SpillableJoinState>(ResourceAllocator<SpillableJoinState>(r),
            r, query.budget(), *plan, contexts, *output, steps);
        lazy->spill->SetBounds(bounds);
        lazy->spill->SetOnlyRow(only_row);
        lazy->spill->SetBuildRange(build_range);
        return;
      }
      lazy->state = std::allocate_shared<JoinState>(ResourceAllocator<JoinState>(r),
          r, query.budget(), *plan, contexts, *output, filters.get());
      lazy->state->SetBounds(bounds);
      lazy->state->SetOnlyRow(only_row);
      lazy->state->SetBuildRange(build_range);
      lazy->made.store(true, std::memory_order_release);
    });
    if (lazy->spill) return lazy->spill->Invoke(query, index, *left, *right, *output, *built, filters.get());
    return lazy->state->Invoke(query, index, *left, *right, *output, *built, filters.get());
  };
}
}  // namespace quixote::detail
