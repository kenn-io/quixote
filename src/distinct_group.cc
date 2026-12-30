// SPDX-License-Identifier: MIT
#include "distinct_group.h"
#include "group_keys.h"
#include "kernels_ext.h"
#include "kernels_visit.h"
#include "string_ops_view.h"
#include "text_hash.h"
#include "vendor/arrow/bit_util.h"
#include "quixote/error.h"
#include <algorithm>
#include <array>
#include <bit>
#include <cassert>
#include <cstring>
#include <limits>
#include <type_traits>
#include <utility>

namespace quixote::detail {
namespace {

constexpr size_t kTileRows = 1024;

inline size_t AlignUp8(size_t n) noexcept { return (n + 7) & ~size_t{7}; }

inline void SetValidBit(std::byte* row, size_t bit_index) noexcept {
  row[4 + (bit_index >> 3)] |= std::byte(1u << (bit_index & 7));
}

inline bool GetValidBit(const std::byte* row, size_t bit_index) noexcept {
  return (static_cast<uint8_t>(row[4 + (bit_index >> 3)]) >> (bit_index & 7)) & 1u;
}

DistinctState::LaneKind ClassifyLane(Type type) noexcept {
  if (type.has_byte_offsets()) return DistinctState::LaneKind::Text;
  if (type.id() == TypeId::Decimal128 && type.precision() > 18)
    return DistinctState::LaneKind::WideDecimal128;
  return DistinctState::LaneKind::Fixed64;
}

struct KeyRecord {
  std::byte* data;
  uint8_t offset_width;
  size_t size = 0;

  void Append(std::span<const std::byte> bytes) {
    if (data && !bytes.empty()) std::memcpy(data + size, bytes.data(), bytes.size());
    size += bytes.size();
  }
  template <class T>
  void Put(const T& value) {
    Append(std::as_bytes(std::span(&value, 1)));
  }
  void PutText(std::string_view text) {
    if (offset_width == 8) Put(static_cast<uint64_t>(text.size()));
    else Put(static_cast<uint32_t>(text.size()));
    Append(std::as_bytes(std::span(text)));
  }
};

template <class T>
T TakeValue(std::string_view& bytes) {
  if (bytes.size() < sizeof(T)) throw EngineError(ErrorCode::IO, "truncated distinct spill record");
  T value;
  std::memcpy(&value, bytes.data(), sizeof(T));
  bytes.remove_prefix(sizeof(T));
  return value;
}

std::string_view TakeTextSlice(std::string_view& bytes, uint8_t width) {
  const uint64_t len = width == 8 ? TakeValue<uint64_t>(bytes) : TakeValue<uint32_t>(bytes);
  if (len > bytes.size()) throw EngineError(ErrorCode::IO, "truncated distinct spill text");
  const auto text = bytes.substr(0, static_cast<size_t>(len));
  bytes.remove_prefix(static_cast<size_t>(len));
  return text;
}

}  // namespace

// --- DistinctTable ---

DistinctTable::DistinctTable(std::pmr::memory_resource* resource,
                             std::span<const Type> tuple_types,
                             size_t group_key_count)
    : resource_(resource),
      tuple_types_(tuple_types.begin(), tuple_types.end(), resource),
      group_key_count_(group_key_count),
      width_(tuple_types.size()),
      pool_only_(width_ == 1 && InternedGroupKey(tuple_types.front())),
      keys_(resource),
      valid_(resource),
      strings_(resource, resource) {}

void DistinctTable::EnsureLookup() {
  if (!swiss_) {
    swiss_.emplace(resource_);
    temp_.emplace(resource_, 8 * SwissTable::kMiniBatchLength);
  }
}

void DistinctTable::InsertBatch(std::span<const int64_t> keys,
                                std::span<const uint8_t> valid,
                                std::span<const uint32_t> hashes) {
  // For a single interned operand the pool already holds the distinct set.
  if (pool_only_ || hashes.empty()) return;
  EnsureLookup();

  // The one-lane SwissTable probe reads validity unconditionally. For a
  // grouped set we compare the tuples ourselves. Until the first null key
  // arrives, every stored lane and every incoming lane is present.
  if (width_ > 1 && valid_.empty()) {
    if (std::memchr(valid.data(), 0, valid.size())) {
      valid_.reserve(keys_.capacity());
      valid_.resize(keys_.size(), 1);
    } else {
      valid = {};
    }
  }

  struct Input {
    DistinctTable& table;
    std::span<const int64_t> keys;
    std::span<const uint8_t> valid;
  };
  static const SwissTable::EqualImpl equal = [](int count, const uint16_t* selected,
      const uint32_t* gids, uint32_t* mismatches, uint16_t* output, void* context) {
    const auto& in = *static_cast<const Input*>(context);
    const auto& tbl = in.table;
    const size_t width = tbl.width_;
    const int64_t* stored_keys = tbl.keys_.data();
    const uint8_t* stored_valid = tbl.valid_.data();
    const int64_t* kdata = in.keys.data();
    const uint8_t* vdata = in.valid.data();
    uint32_t out = 0;
    auto compare = [&]<bool Selected>(auto matches) {
      for (int i = 0; i < count; ++i) {
        const auto row = Selected ? selected[i] : i;
        if (!matches(row, gids[row])) output[out++] = row;
      }
    };
    auto compare_rows = [&](auto matches) {
      if (selected) compare.template operator()<true>(matches);
      else compare.template operator()<false>(matches);
    };
    if (width == 1) {
      compare_rows([&](int row, uint32_t id) {
        return stored_keys[id] == kdata[row];
      });
    } else if (width == 2) {
      compare_rows([&](int row, uint32_t id) {
        const size_t r2 = static_cast<size_t>(row) * 2;
        const size_t i2 = static_cast<size_t>(id) * 2;
        return stored_keys[i2] == kdata[r2] && stored_keys[i2 + 1] == kdata[r2 + 1] &&
               (in.valid.empty() || stored_valid[i2] == vdata[r2]);
      });
    } else {
      const KeyRows rows{kdata, vdata}, stored{stored_keys, stored_valid};
      out = in.valid.empty() ? DifferentKeys<false>(width, count, selected, gids, rows, stored, output)
                             : DifferentKeys(width, count, selected, gids, rows, stored, output);
    }
    *mismatches = out;
  };
  static const SwissTable::AppendImpl append = [](int count, const uint16_t* selected, void* context) {
    if (!count) return;
    const auto& in = *static_cast<const Input*>(context);
    auto& tbl = in.table;
    const size_t width = tbl.width_;
    const size_t old_n = tbl.keys_.size() / width;
    const size_t new_n = old_n + static_cast<size_t>(count);
    if (new_n > std::numeric_limits<uint32_t>::max())
      throw EngineError(ErrorCode::ResourceLimit, "too many distinct values");
    tbl.keys_.resize(CheckedSize(new_n, width));
    if (width == 1) {
      tbl.valid_.resize(new_n, 1);
      for (int i = 0; i < count; ++i) tbl.keys_[old_n + i] = in.keys[selected[i]];
      return;
    }
    if (width == 2) {
      for (int i = 0; i < count; ++i)
        std::memcpy(tbl.keys_.data() + (old_n + i) * 2, in.keys.data() + selected[i] * 2, 2 * sizeof(int64_t));
    } else {
      for (int i = 0; i < count; ++i)
        std::memcpy(tbl.keys_.data() + (old_n + i) * width, in.keys.data() + selected[i] * width,
                    width * sizeof(int64_t));
    }
    if (in.valid.empty()) return;
    tbl.valid_.resize(tbl.keys_.size());
    for (int i = 0; i < count; ++i)
      std::memcpy(tbl.valid_.data() + (old_n + i) * width, in.valid.data() + selected[i] * width, width);
  };

  std::array<uint32_t, SwissTable::kMiniBatchLength> ids;
  for (size_t begin = 0; begin < hashes.size(); begin += SwissTable::kMiniBatchLength) {
    const auto count = std::min<size_t>(SwissTable::kMiniBatchLength, hashes.size() - begin);
    Input input{*this, keys.subspan(begin * width_, count * width_),
                valid.empty() ? valid : valid.subspan(begin * width_, count * width_)};
    const SwissTable::OneKey one{input.keys.data(), input.valid.data(), keys_.data(), valid_.data()};
    swiss_->map(static_cast<int>(count), hashes.data() + begin, ids.data(), &*temp_, equal, append, &input,
                width_ == 1 ? &one : nullptr);
  }
}

uint64_t DistinctTable::TupleHash64(size_t row) const noexcept {
  const size_t base = row * width_;
  uint64_t h = 0;
  for (size_t c = 0; c < width_; ++c) {
    const bool present = ValidAt(base + c);
    uint64_t lane = 0x9e3779b97f4a7c15ULL;
    if (present) {
      if (InternedGroupKey(tuple_types_[c])) lane = strings_.HashOf(KeyAt(base + c));
      else lane = DistinctNumericLaneHash(KeyAt(base + c), true);
    }
    h = DistinctStepHash(h, lane);
  }
  return MixDistinctHash64(h);
}

uint64_t DistinctTable::GrowthBytes(size_t rows, bool tight) const {
  ArrayGrowth arrays;
  uint64_t bytes = swiss_ ? swiss_->GrowthBytes(rows) : 0;
  arrays.Add(keys_, rows * width_, tight);
  if (width_ == 1 || !valid_.empty()) {
    arrays.Add(valid_, rows * width_, tight);
  } else {
    // The first missing key makes this array as long as that of the keys, which can grow with the same rows.
    const size_t need = keys_.size() + rows * width_, room = keys_.capacity();
    bytes += need <= room ? room : tight ? std::max(need, keys_.size() + keys_.size() / 8) : 3 * std::max(need, room);
  }
  return bytes + arrays.more + arrays.moved;
}

void DistinctTable::ReserveMore(size_t rows) {
  if (pool_only_) return;
  const size_t need = size() + rows;
  if (need * width_ <= keys_.capacity()) return;
  const size_t next = std::max(need, size() + size() / 8) * width_;
  keys_.reserve(next);
  if (width_ == 1 || !valid_.empty()) valid_.reserve(next);
}

void DistinctTable::MergeFrom(const DistinctTable& other, size_t begin, size_t count) {
  const size_t total = begin + count;
  if (pool_only_) {
    for (size_t i = begin; i < total; ++i) strings_.Intern(other.strings_, i);
    return;
  }
  std::pmr::vector<int64_t> kbuf(resource_);
  std::pmr::vector<uint8_t> vbuf(resource_);
  std::pmr::vector<uint32_t> hbuf(resource_);
  for (; begin < total; begin += SwissTable::kMiniBatchLength) {
    const size_t n = std::min<size_t>(SwissTable::kMiniBatchLength, total - begin);
    kbuf.resize(n * width_);
    vbuf.resize(n * width_);
    hbuf.resize(n);
    for (size_t r = 0; r < n; ++r) {
      const size_t src = (begin + r) * width_;
      const size_t dst = r * width_;
      uint64_t h = 0;
      for (size_t c = 0; c < width_; ++c) {
        const bool present = other.ValidAt(src + c);
        vbuf[dst + c] = present;
        uint64_t lane = 0x9e3779b97f4a7c15ULL;
        if (!present) {
          kbuf[dst + c] = 0;
        } else if (InternedGroupKey(tuple_types_[c])) {
          const auto id = other.keys_[src + c];
          lane = other.strings_.HashOf(id);
          kbuf[dst + c] = strings_.Intern(other.strings_, id);
        } else {
          const int64_t val = other.keys_[src + c];
          kbuf[dst + c] = val;
          lane = DistinctNumericLaneHash(val, true);
        }
        h = DistinctStepHash(h, lane);
      }
      hbuf[r] = static_cast<uint32_t>(MixDistinctHash64(h));
    }
    InsertBatch(kbuf, vbuf, hbuf);
  }
}

namespace {
size_t EncodeKey(const DistinctTable& table, size_t row, uint8_t width, std::byte* destination) {
  KeyRecord rec{destination, width};
  if (width == 8) rec.Put(uint64_t{0});
  else rec.Put(uint32_t{0});
  const size_t base = row * table.width();
  for (size_t c = 0; c < table.width(); ++c) {
    if (!table.ValidAt(base + c)) {
      rec.Put(uint8_t{0});
    } else if (InternedGroupKey(table.tuple_types()[c])) {
      rec.Put(uint8_t{1});
      rec.PutText(table.GetText(table.KeyAt(base + c)));
    } else if (std::in_range<int32_t>(table.KeyAt(base + c))) {
      rec.Put(uint8_t{1});
      rec.Put(static_cast<int32_t>(table.KeyAt(base + c)));
    } else {
      rec.Put(uint8_t{2});
      rec.Put(table.KeyAt(base + c));
    }
  }
  if (destination) {
    KeyRecord header{destination, width};
    if (width == 8) header.Put(static_cast<uint64_t>(rec.size - width));
    else header.Put(static_cast<uint32_t>(rec.size - width));
  }
  return rec.size;
}

// Each nonempty disk bucket needs its own read on replay. Fill a frame
// across small tables before splitting it into buckets. Encode each range
// before advancing so the next call can release the previous table.
template <class Next>
Batch BuildKeyFrame(const std::shared_ptr<QueryBudget>& budget, std::pmr::memory_resource* resource,
                    const Schema& schema, const DistinctTable* table, size_t& offset,
                    size_t max_rows, size_t max_bytes, Next next) {
  const auto width = schema.fields.front().type.offset_width();
  auto frame = [&]<class Offset>() {
    std::pmr::vector<Offset> offsets(1, 0, resource);
    MutableBuffer data;
    do {
      const size_t first = offset;
      const size_t start = offsets.back();
      while (offset < table->size() && offsets.size() <= max_rows) {
        const size_t bytes = EncodeKey(*table, offset, width, nullptr);
        const size_t used = offsets.back();
        if (used && bytes > max_bytes - used) break;
        if (bytes > std::numeric_limits<Offset>::max() - used)
          throw EngineError(ErrorCode::ResourceLimit, "distinct spill record exceeds binary offset range");
        offsets.push_back(static_cast<Offset>(used + bytes));
        ++offset;
        if (used + bytes >= max_bytes) break;
      }
      const size_t end = offsets.back();
      const bool full = offset < table->size() || offsets.size() > max_rows || end >= max_bytes;
      if (!start) {
        const size_t capacity = full || std::is_null_pointer_v<Next> ? end : max_bytes;
        data = MutableBuffer::Allocate(budget, capacity);
      }
      for (size_t row = first, pos = start; row < offset; ++row)
        pos += EncodeKey(*table, row, width, data.data() + pos);
      if (full) break;
      if constexpr (std::is_null_pointer_v<Next>) break;
      else table = next();
    } while (table);
    Column col{std::move(data).Freeze().Slice(0, offsets.back()), {}, 0, 0,
               Buffer::Copy(budget, std::as_bytes(std::span(offsets))), width};
    return MakeSinkBatch(budget, schema, offsets.size() - 1, {&col, 1});
  };
  return width == 8 ? frame.template operator()<int64_t>() : frame.template operator()<int32_t>();
}
}  // namespace

Batch DistinctTable::EncodeKeyFrame(const std::shared_ptr<QueryBudget>& budget,
                                    const Schema& frame_schema,
                                    size_t& offset,
                                    size_t max_rows,
                                    size_t max_bytes) const {
  return BuildKeyFrame(budget, resource_, frame_schema, this, offset, max_rows, max_bytes, nullptr);
}

void DistinctTable::MergeKeyFrame(const Batch& frame) {
  const size_t total = frame.num_rows();
  if (!total) return;
  const auto width = Columns(frame)[0].offset_width;
  const StringColumnView records(Columns(frame)[0]);
  std::pmr::vector<int64_t> kbuf(resource_);
  std::pmr::vector<uint8_t> vbuf(resource_);
  std::pmr::vector<uint32_t> hbuf(resource_);
  for (size_t begin = 0; begin < total; begin += SwissTable::kMiniBatchLength) {
    const size_t n = std::min<size_t>(SwissTable::kMiniBatchLength, total - begin);
    kbuf.resize(n * width_);
    vbuf.resize(n * width_);
    hbuf.resize(n);
    for (size_t r = 0; r < n; ++r) {
      auto record = records.Get(begin + r).value();
      auto key = TakeTextSlice(record, width);
      if (!record.empty()) throw EngineError(ErrorCode::IO, "trailing bytes in distinct spill record");
      uint64_t h = 0;
      const size_t dst = r * width_;
      for (size_t c = 0; c < width_; ++c) {
        const auto tag = TakeValue<uint8_t>(key);
        const bool valid = tag != 0;
        int64_t value = 0;
        uint64_t lane = 0x9e3779b97f4a7c15ULL;
        if (valid && InternedGroupKey(tuple_types_[c])) {
          if (tag != 1) throw EngineError(ErrorCode::IO, "invalid distinct spill string tag");
          const auto text = TakeTextSlice(key, width);
          lane = HashText(text);
          value = strings_.Intern(text, lane);
        } else if (tag == 1) {
          value = TakeValue<int32_t>(key);
          lane = DistinctNumericLaneHash(value, true);
        } else if (tag == 2) {
          value = TakeValue<int64_t>(key);
          lane = DistinctNumericLaneHash(value, true);
        } else if (valid) {
          throw EngineError(ErrorCode::IO, "invalid distinct spill integer tag");
        }
        kbuf[dst + c] = value;
        vbuf[dst + c] = valid;
        h = DistinctStepHash(h, lane);
      }
      if (!key.empty()) throw EngineError(ErrorCode::IO, "invalid distinct spill key length");
      hbuf[r] = static_cast<uint32_t>(MixDistinctHash64(h));
    }
    InsertBatch(kbuf, vbuf, hbuf);
  }
}

void DistinctTable::DropLookup() {
  if (swiss_) {
    swiss_->cleanup();
    swiss_.reset();
  }
  temp_.reset();
}

void DistinctTable::Clear() {
  DropLookup();
  std::pmr::vector<int64_t>(resource_).swap(keys_);
  std::pmr::vector<uint8_t>(resource_).swap(valid_);
  strings_ = StringPool(resource_, resource_);
}

// --- Distinct operands and their reductions ---

std::vector<DistinctOperand> DistinctOperands(const BoundPlan& plan, const BoundPlan& storage) {
  std::vector<DistinctOperand> operands;
  for (size_t slot = 0; slot < plan.values.size(); ++slot) {
    const auto& value = plan.values[slot];
    if (!IsDistinctAggregate(value->op)) continue;
    auto found = std::ranges::find_if(operands, [&](const auto& operand) {
      return BoundExprEqual(operand.expr, value->left);
    });
    if (found == operands.end()) found = operands.insert(operands.end(), {value->left, {}});
    found->reductions.push_back({slot, storage.values[slot].get()});
  }
  return operands;
}

namespace {
// A narrow integer has at most 2^32 distinct values, so even the complete
// set fits in an average's inline total.
template <class Target>
void AddDistinctValuesTo(const DistinctTable& table, std::span<const DistinctReduction> reductions,
                         size_t begin, size_t count, const Target& target) {
  const size_t width = table.width();
  const Type type = table.tuple_types().back();
  const size_t first = begin * width + (width - 1);
  const auto lane_at = [&](size_t i) { return table.KeyAt(first + i * width); };
  const bool interned = InternedGroupKey(type);
  const auto value = [&](size_t i) -> Int128 {
    const int64_t lane = lane_at(i);
    if (interned) {
      Int128 wide;
      std::memcpy(&wide, table.GetText(lane).data(), sizeof(wide));
      return wide;
    }
    return type.is_unsigned_integer() ? Int128{static_cast<uint64_t>(lane)} : Int128{lane};
  };
  for (size_t j = 0; j < reductions.size(); ++j) {
    const auto& reduction = *reductions[j].reduction;
    if (reduction.op == Op::Count) continue;
    if (type.is_floating()) {
      for (size_t i = 0; i < count; ++i) {
        auto& a = target.accumulator(i, j);
        a.sum = std::bit_cast<uint64_t>(std::bit_cast<double>(a.sum) + FloatValue(lane_at(i), type));
        ++a.count;
      }
    } else if (WideAggregate(reduction)) {
      bool failed = false;
      for (size_t i = 0; i < count; ++i) {
        failed |= ++target.accumulator(i, j).count == 0;
        target.decimal(i, j).Add(value(i));
      }
      if (failed) throw EngineError(ErrorCode::Invalid, "decimal sum row count overflow");
    } else if (reduction.exact_sum) {
      for (size_t i = 0; i < count; ++i) AddExactLane(target.accumulator(i, j), lane_at(i), type == Type::UInt64);
    } else {
      for (size_t i = 0; i < count; ++i) {
        auto& a = target.accumulator(i, j);
        ++a.count;
        a.sum += static_cast<uint64_t>(lane_at(i));
      }
    }
  }
}

void AddDistinctValues(const DistinctTable& table, std::span<const DistinctReduction> reductions,
                       std::span<Accumulator> accumulators, std::span<DecimalSum> decimals,
                       size_t begin, size_t count) {
  struct Scalar {
    std::span<const DistinctReduction> reductions;
    std::span<Accumulator> accumulators;
    std::span<DecimalSum> decimals;
    Accumulator& accumulator(size_t, size_t j) const { return accumulators[reductions[j].slot]; }
    DecimalSum& decimal(size_t, size_t j) const { return decimals[reductions[j].slot]; }
  };
  for (const auto& reduction : reductions)
    if (reduction.reduction->op == Op::Count) accumulators[reduction.slot].count += count;
  AddDistinctValuesTo(table, reductions, begin, count, Scalar{reductions, accumulators, decimals});
}

void SummarizeDistinctTable(std::pmr::memory_resource* resource, DistinctTable& table,
                            GroupDistinctSummary& out, size_t begin, size_t count) {
  const size_t K = table.group_key_count();
  const auto reductions = out.reductions;
  const size_t stride = reductions.size();
  const bool sums = std::ranges::any_of(reductions, [](const auto& r) { return r.reduction->op != Op::Count; });
  const bool wide = std::ranges::any_of(reductions, [](const auto& r) { return WideAggregate(*r.reduction); });
  struct ByGroup {
    GroupDistinctSummary& summary;
    const uint32_t* ids;
    size_t stride;
    Accumulator& accumulator(size_t i, size_t j) const { return summary.accumulators[ids[i] * stride + j]; }
    DecimalSum& decimal(size_t i, size_t j) const { return summary.decimals[ids[i] * stride + j]; }
  };
  const size_t total = begin + count;
  const size_t width = table.width();
  const auto types = table.tuple_types();
  const auto src_keys = table.keys();
  std::array<uint32_t, SwissTable::kMiniBatchLength> ids;
  auto reduce = [&](size_t cnt) {
    for (size_t r = 0; r < cnt; ++r) ++out.counts[ids[r]];
    if (sums) {
      out.accumulators.resize(CheckedSize(out.counts.size(), stride));
      if (wide) out.decimals.resize(out.accumulators.size());
      AddDistinctValuesTo(table, reductions, begin, cnt, ByGroup{out, ids.data(), stride});
    }
  };

  // With a single interned key and a fixed-width operand, every pool ID
  // names one group. Make room for NULL where it first appears, shifting
  // only IDs we have yet to assign. No second dictionary or index is needed.
  if (K == 1 && InternedGroupKey(types[0]) && !InternedGroupKey(types[1])) {
    if (!begin) {
      const size_t capacity = table.strings().size() + 1;
      out.counts.reserve(capacity);
      out.keys.reserve(capacity);
      out.valid.reserve(capacity);
    }
    for (; begin < total; begin += SwissTable::kMiniBatchLength) {
      const size_t cnt = std::min<size_t>(SwissTable::kMiniBatchLength, total - begin);
      size_t groups = out.size();
      for (size_t r = 0; r < cnt; ++r) {
        const size_t i = (begin + r) * 2;
        if (!table.ValidAt(i)) {
          if (out.null_id == UINT32_MAX) out.null_id = static_cast<uint32_t>(groups);
          ids[r] = out.null_id;
        } else {
          const auto id = static_cast<uint32_t>(src_keys[i]);
          ids[r] = id + (id >= out.null_id);
        }
        groups = std::max(groups, size_t{ids[r]} + 1);
      }
      for (size_t i = out.size(); i < groups; ++i) {
        out.keys.push_back(i == out.null_id ? 0 : i - (i > out.null_id));
        out.valid.push_back(i != out.null_id);
      }
      out.counts.resize(groups);
      reduce(cnt);
    }
    if (total == table.size()) out.strings = table.TakeStrings();
    return;
  }

  if (!out.lookup) out.lookup.emplace(resource);
  auto& swiss = *out.lookup;
  swiss_util::TempVectorStack temp(resource, 8 * SwissTable::kMiniBatchLength);

  struct Input {
    GroupDistinctSummary& summary;
    std::span<const int64_t> keys;
    std::span<const uint8_t> valid;
  };
  static const SwissTable::EqualImpl equal = [](int count, const uint16_t* selected,
      const uint32_t* gids, uint32_t* mismatches, uint16_t* output, void* context) {
    const auto& in = *static_cast<const Input*>(context);
    const auto& s = in.summary;
    *mismatches = DifferentKeys(s.key_count, count, selected, gids, {in.keys.data(), in.valid.data()},
                                {s.keys.data(), s.valid.data()}, output);
  };
  static const SwissTable::AppendImpl append = [](int count, const uint16_t* selected, void* context) {
    if (!count) return;
    const auto& in = *static_cast<const Input*>(context);
    auto& s = in.summary;
    s.counts.resize(AppendKeys(s.key_count, count, selected, {in.keys.data(), in.valid.data()}, s.keys, s.valid), 0);
  };

  std::pmr::vector<int64_t> kbuf(resource);
  std::pmr::vector<uint8_t> vbuf(resource);
  std::pmr::vector<uint32_t> hbuf(resource);
  for (; begin < total; begin += SwissTable::kMiniBatchLength) {
    const size_t cnt = std::min<size_t>(SwissTable::kMiniBatchLength, total - begin);
    kbuf.resize(cnt * K);
    vbuf.resize(cnt * K);
    hbuf.resize(cnt);
    for (size_t r = 0; r < cnt; ++r) {
      const size_t sbase = (begin + r) * width;
      const size_t dbase = r * K;
      uint64_t h = 0;
      for (size_t c = 0; c < K; ++c) {
        const bool present = table.ValidAt(sbase + c);
        vbuf[dbase + c] = present;
        uint64_t lane = 0x9e3779b97f4a7c15ULL;
        if (!present) {
          kbuf[dbase + c] = 0;
        } else if (InternedGroupKey(types[c])) {
          const int64_t sid = src_keys[sbase + c];
          // Reuse the pool's hash without initializing a remap for every
          // string in the set, including strings that are only operands.
          lane = table.strings().HashOf(sid);
          kbuf[dbase + c] = out.strings.Intern(table.GetText(sid), lane);
        } else {
          const int64_t v = src_keys[sbase + c];
          kbuf[dbase + c] = v;
          lane = DistinctNumericLaneHash(v, true);
        }
        h = DistinctStepHash(h, lane);
      }
      hbuf[r] = static_cast<uint32_t>(MixDistinctHash64(h));
    }
    Input input{out, kbuf, vbuf};
    const int n = static_cast<int>(cnt);
    const SwissTable::OneKey one{kbuf.data(), vbuf.data(), out.keys.data(), out.valid.data()};
    swiss.map(n, hbuf.data(), ids.data(), &temp, equal, append, &input, K == 1 ? &one : nullptr);
    reduce(cnt);
  }
}
}  // namespace

uint64_t GroupDistinctSummary::BytesPerGroup(size_t key_count, std::span<const DistinctReduction> reductions) {
  uint64_t arrays = 9 * key_count + sizeof(uint64_t), largest = sizeof(uint64_t) * std::max<size_t>(key_count, 1);
  if (!std::ranges::all_of(reductions, [](const auto& r) { return r.reduction->op == Op::Count; })) {
    arrays += reductions.size() * (sizeof(Accumulator) + sizeof(DecimalSum));
    largest = std::max<uint64_t>(largest, reductions.size() * std::max(sizeof(Accumulator), sizeof(DecimalSum)));
  }
  // An array ends below twice of what it needs, and while the last one of them moves, the one before stands beside it. A
  // lookup has five bytes for each slot and four for a hash, and a new one is half empty.
  constexpr uint64_t lookup = 32;
  return 2 * arrays + largest + lookup;
}

bool DistinctReducer::Step(std::pmr::memory_resource* resource, DistinctTable& table,
                           std::span<const DistinctReduction> reductions,
                           std::span<Accumulator> accumulators, std::span<DecimalSum> decimals, size_t max_rows) {
  if (!next) table.DropLookup();
  const size_t count = std::min(max_rows, table.size() - next);
  if (!count) return true;
  if (table.group_key_count()) {
    if (!summary) summary.emplace(resource, reductions, table.group_key_count());
    SummarizeDistinctTable(resource, table, *summary, next, count);
  } else {
    AddDistinctValues(table, reductions, accumulators, decimals, next, count);
  }
  next += count;
  if (next < table.size()) return false;
  if (summary) summary->lookup.reset();
  next = 0;
  return true;
}

// --- DistinctState ---

bool DistinctState::HasDistinct(const BoundPlan& plan) {
  return plan.aggregate && std::ranges::any_of(plan.values, [](const auto& v) {
    return IsDistinctAggregate(v->op);
  });
}

DistinctState::DistinctState(std::pmr::memory_resource* table_resource,
                             std::shared_ptr<QueryBudget> budget,
                             const BoundPlan& plan,
                             std::span<const DistinctOperand> operands,
                             size_t contexts, uint64_t input_rows, size_t cache_bytes,
                             uint32_t max_row_text, size_t partition_threshold)
    : table_resource_(table_resource),
      budget_(std::move(budget)),
      plan_(plan),
      contexts_(contexts),
      input_rows_(input_rows),
      cache_bytes_(cache_bytes),
      max_row_text_(max_row_text),
      partition_threshold_(partition_threshold),
      key_count_(plan.keys.size()),
      operands_(table_resource),
      workers_(table_resource),
      final_tasks_(table_resource) {
  key_kinds_.reserve(key_count_);
  bool all_fixed_keys = true;
  for (const auto& k : plan_.keys) {
    const auto kind = ClassifyLane(k->type);
    key_kinds_.push_back(kind);
    if (kind == LaneKind::Text) {
      ++key_text_count_;
      all_fixed_keys = false;
    } else if (kind == LaneKind::WideDecimal128) {
      ++key_wide_count_;
      all_fixed_keys = false;
    }
  }

  for (const auto& operand : operands) {
    auto& op = operands_.emplace_back(table_resource_);
    op.layout.reductions = operand.reductions;
    op.layout.expr = operand.expr.get();
    op.layout.val_kind = ClassifyLane(operand.expr->type);
    op.layout.tuple_types.reserve(key_count_ + 1);
    for (const auto& k : plan_.keys) op.layout.tuple_types.push_back(k->type);
    op.layout.tuple_types.push_back(operand.expr->type);

    op.layout.valid_bytes = (key_count_ + 7) / 8;
    size_t off = AlignUp8(4 + op.layout.valid_bytes);
    op.layout.col_offsets.reserve(key_count_ + 1);
    op.layout.text_slot_count = key_text_count_;
    for (size_t c = 0; c < key_count_; ++c) {
      op.layout.col_offsets.push_back(off);
      if (key_kinds_[c] == LaneKind::Text) off += sizeof(StrRef);
      else if (key_kinds_[c] == LaneKind::WideDecimal128) off += sizeof(Int128);
      else off += sizeof(int64_t);
    }
    op.layout.col_offsets.push_back(off);
    if (op.layout.val_kind == LaneKind::Text) {
      off += sizeof(StrRef);
      ++op.layout.text_slot_count;
    } else if (op.layout.val_kind == LaneKind::WideDecimal128) {
      off += sizeof(Int128);
    } else {
      off += sizeof(int64_t);
    }
    op.layout.row_stride = AlignUp8(off);
    op.layout.has_text = op.layout.text_slot_count > 0;
    op.layout.filter_eligible =
        all_fixed_keys && key_count_ <= 1 && op.layout.val_kind == LaneKind::Fixed64;
  }

  for (size_t w = 0; w < contexts_; ++w) {
    auto& ws = workers_.emplace_back(table_resource_);
    for (size_t d = 0; d < operands_.size(); ++d) {
      auto& wo = ws.ops.emplace_back(table_resource_);
      wo.next_filter_probe = 1 + (w & 7);
    }
  }
}

void DistinctState::TryActivatePartitioned(size_t d, uint64_t expected_rows) {
  auto& op = operands_[d];
  if (op.partitioned.load(std::memory_order_acquire) || contexts_ < 2) return;
  std::lock_guard guard(op.init_mu);
  if (op.partitioned.load(std::memory_order_relaxed)) return;

  uint64_t headroom = 0;
  {
    const auto& bstate = *budget_->state();
    std::lock_guard bguard(bstate.ledger->mutex);
    headroom = bstate.limit > bstate.Used() ? bstate.limit - bstate.Used() : 0;
  }
  const size_t usual_p = std::clamp<size_t>(std::bit_ceil(contexts_ * 4), 16, 128);
  // The more partitions, the more likely the table of each fits into a cache. Texts gain nothing by that, and groups
  // neither: each partition has a part of most groups, and these have to be added up in the end.
  const bool single_numbers = !key_count_ && op.layout.val_kind == LaneKind::Fixed64;
  const size_t max_p = single_numbers ? std::max(usual_p, PartitionsThatFit(expected_rows, cache_bytes_)) : usual_p;
  size_t chosen_p = 0;
  size_t chosen_chunk = 0;
  for (size_t p = max_p; p >= 16; p >>= 1) {
    for (size_t chunk : {size_t{256}, size_t{128}, size_t{64}}) {
      const uint64_t staging = static_cast<uint64_t>(contexts_) * p * chunk * op.layout.row_stride;
      const uint64_t per_part = static_cast<uint64_t>(p) * (24ULL << 10);
      // More than usual are only for speed. So those of all operands and the rows that wait in them may take just a
      // small share of the memory.
      const uint64_t waiting = static_cast<uint64_t>(p) * kFewestPassRows * op.layout.row_stride;
      if (headroom >= (p > usual_p ? (staging + per_part + waiting) * 32 * operands_.size() : (staging + per_part) * 3)) {
        chosen_p = p;
        chosen_chunk = chunk;
        break;
      }
    }
    if (chosen_p) break;
  }
  if (!chosen_p) return;

  op.num_partitions = chosen_p;
  op.part_shift = 64 - static_cast<unsigned>(std::countr_zero(chosen_p));
  op.chunk_rows = chosen_chunk;
  op.more_partitions = chosen_p > usual_p;
  op.max_queued_bytes = std::clamp<size_t>(headroom / 8, 256ULL << 10, 32ULL << 20);
  op.most_pass_rows = std::clamp(op.max_queued_bytes / (chosen_p * op.layout.row_stride), kFewestPassRows, kMostPassRows);
  op.max_recycled_chunks = std::clamp<size_t>(
      op.max_queued_bytes / std::max<size_t>(1, chosen_p * chosen_chunk * op.layout.row_stride * 2),
      1, kMaxRecycledChunks);
  for (size_t p = 0; p < chosen_p; ++p) {
    auto& part = op.partitions.emplace_back(table_resource_);
    part.queue.reserve(op.max_recycled_chunks);
    part.drain_chunks.reserve(op.max_recycled_chunks);
    part.free_chunks.reserve(op.max_recycled_chunks);
    // Partitions fill evenly. If all were due for a pass at the same time, a context that is the last one still reading
    // could get all these passes, while the others have nothing to do.
    if (op.more_partitions) part.pass_rows.store(kFewestPassRows + p * kFewestPassRows / chosen_p, std::memory_order_relaxed);
  }
  op.partitioned.store(true, std::memory_order_release);
}

void DistinctState::FlushChunkToPartition(size_t d, WorkerOperandState& wo, size_t p, bool allow_drain) {
  auto& st = wo.staging[p];
  if (!st.count) return;
  auto& op = operands_[d];
  StagedChunk full(table_resource_);
  full.rows.swap(st.rows);
  full.text.swap(st.text);
  full.count = st.count;
  st.count = 0;
  full.queued_bytes = full.rows.capacity() + full.text.capacity();
  const size_t added_rows = full.count;
  const size_t total_q = op.queued_bytes.fetch_add(full.queued_bytes, std::memory_order_relaxed) + full.queued_bytes;
  auto& part = op.partitions[p];
  size_t p_rows = 0;
  {
    std::lock_guard lock(part.mu);
    part.queue.push_back(std::move(full));
    p_rows = part.queued_rows.fetch_add(added_rows, std::memory_order_relaxed) + added_rows;
    if (allow_drain && !part.free_chunks.empty()) {
      st = std::move(part.free_chunks.back());
      part.free_chunks.pop_back();
    }
  }
  // With little memory left, rows wait no longer than they have to.
  const auto scarce = [&] {
    const auto& state = *budget_->state();
    return total_q >= (state.limit - std::min<uint64_t>(state.limit, state.Used())) / 64;
  };
  if (allow_drain && (p_rows >= part.pass_rows.load(std::memory_order_relaxed) || total_q >= op.max_queued_bytes ||
                      (p_rows >= kFewestPassRows && scarce()))) {
    DrainPartitionTry(d, p);
    if (op.queued_bytes.load(std::memory_order_relaxed) >= op.max_queued_bytes) {
      for (size_t off = 1; off < op.num_partitions; ++off) {
        const size_t q = (p + off) & (op.num_partitions - 1);
        if (op.partitions[q].queued_rows.load(std::memory_order_relaxed) >= op.chunk_rows) {
          DrainPartitionTry(d, q);
          if (op.queued_bytes.load(std::memory_order_relaxed) * 2 < op.max_queued_bytes) break;
        }
      }
    }
  }
}

bool DistinctState::FlushWorkerLocalToPartitions(size_t worker, size_t d, bool at_eof) {
  auto& ws = workers_[worker];
  auto& wo = ws.ops[d];
  auto& op = operands_[d];
  if (wo.staging.empty()) {
    wo.staging.reserve(op.num_partitions);
    for (size_t p = 0; p < op.num_partitions; ++p) wo.staging.emplace_back(table_resource_);
  }
  if (wo.local_flushed) return true;
  if (!wo.local || wo.local->empty()) {
    wo.local.reset();
    wo.local_flushed = true;
    return true;
  }

  const auto& tbl = *wo.local;
  const size_t n = at_eof ? std::min(tbl.size(), ws.eof_row + DistinctReducer::kStepRows) : tbl.size();
  const size_t width = tbl.width();
  const size_t stride = op.layout.row_stride;
  const uint32_t max_row_text = max_row_text_;
  ws.row_scratch.resize(stride);

  for (size_t r = ws.eof_row; r < n; ++r) {
    const uint64_t h64 = tbl.TupleHash64(r);
    const uint32_t h32 = static_cast<uint32_t>(h64);
    const size_t p = static_cast<size_t>(h64 >> op.part_shift);
    auto& st = wo.staging[p];

    size_t row_text = 0;
    if (op.layout.has_text) {
      for (size_t c = 0; c < width; ++c) {
        if (tbl.ValidAt(r * width + c) && op.layout.tuple_types[c].has_byte_offsets())
          row_text += tbl.GetText(tbl.KeyAt(r * width + c)).size();
      }
      if (row_text > max_row_text) throw EngineError(ErrorCode::ResourceLimit, "distinct row text exceeds 4 GiB");
      if (st.count > 0 && (st.text.size() + row_text >= kChunkTextBytes ||
                           st.text.size() > max_row_text - row_text)) {
        FlushChunkToPartition(d, wo, p, !at_eof);
      }
    }
    if (st.rows.empty()) st.rows.resize(op.chunk_rows * stride);
    if (op.layout.has_text && st.text.capacity() == 0) st.text.reserve(4096);
    std::byte* dst = st.rows.data() + static_cast<size_t>(st.count) * stride;
    std::memset(dst, 0, stride);
    if (!key_count_ && op.layout.val_kind == LaneKind::Text) {
      const uint64_t hash = tbl.strings().HashOf(r);
      std::memcpy(dst, &hash, sizeof(hash));
    } else {
      std::memcpy(dst, &h32, sizeof(h32));
    }
    for (size_t c = 0; c < width; ++c) {
      const bool present = tbl.ValidAt(r * width + c);
      if (c < key_count_ && present) SetValidBit(dst, c);
      if (!present) continue;
      const Type t = op.layout.tuple_types[c];
      const size_t off = op.layout.col_offsets[c];
      if (t.has_byte_offsets()) {
        const auto sv = tbl.GetText(tbl.KeyAt(r * width + c));
        const StrRef ref{static_cast<uint32_t>(st.text.size()), static_cast<uint32_t>(sv.size())};
        st.text.insert(st.text.end(), sv.begin(), sv.end());
        std::memcpy(dst + off, &ref, sizeof(ref));
      } else if (t.id() == TypeId::Decimal128 && t.precision() > 18) {
        const auto sv = tbl.GetText(tbl.KeyAt(r * width + c));
        std::memcpy(dst + off, sv.data(), sizeof(Int128));
      } else {
        const int64_t val = tbl.KeyAt(r * width + c);
        std::memcpy(dst + off, &val, sizeof(int64_t));
      }
    }
    if (++st.count == op.chunk_rows || (op.layout.has_text && st.text.size() >= kChunkTextBytes)) {
      FlushChunkToPartition(d, wo, p, !at_eof);
    }
  }
  if (n < tbl.size()) {
    ws.eof_row = n;
    return false;
  }
  ws.eof_row = 0;
  wo.local.reset();
  wo.local_flushed = true;
  return true;
}

// The filter handles fixed-width values with at most one group key. A hit
// means this worker already sent the exact tuple to its partition.
template <bool Filter>
bool DistinctState::StageFixed(size_t d, WorkerOperandState& wo, uint64_t hash,
                               int64_t key, uint8_t valid, int64_t value) {
  if constexpr (Filter) {
    auto& slot = wo.seen_filter[hash & (kSeenFilterSlots - 1)];
    if (slot.occupied && slot.val == value && slot.k0_valid == valid && slot.k0 == key) return true;
    slot = {key, value, valid, 1};
  }

  const auto& op = operands_[d];
  const size_t p = hash >> op.part_shift;
  auto& st = wo.staging[p];
  const size_t stride = op.layout.row_stride;
  if (st.rows.empty()) st.rows.resize(op.chunk_rows * stride);
  std::byte* dst = st.rows.data() + st.count * stride;
  const uint32_t h32 = static_cast<uint32_t>(hash);
  std::memcpy(dst, &h32, sizeof(h32));
  if (key_count_) {
    dst[4] = static_cast<std::byte>(valid);
    std::memcpy(dst + op.layout.col_offsets[0], &key, sizeof(key));
  }
  std::memcpy(dst + op.layout.col_offsets[key_count_], &value, sizeof(value));
  if (++st.count == op.chunk_rows) FlushChunkToPartition(d, wo, p, true);
  return false;
}

// Compare adjacent integers before hashing. The filter still catches
// repeats across runs and tiles.
std::optional<size_t> DistinctState::StageIntegerRuns(WorkerOperandState& wo, std::span<const Column> input,
                                                      uint64_t begin, size_t count) {
  const auto& value = *operands_[0].layout.expr;
  if (value.op != Op::Column || value.type != Type::Int64) return std::nullopt;
  const auto values = ColumnVector(value.type, input[value.column], begin);
  if (values.validity) return std::nullopt;

  size_t hits = 0;
  auto stage = [&]<bool Grouped>(auto key_at) {
    int64_t last_key = 0, last_value = 0;
    for (size_t r = 0; r < count; ++r) {
      const int64_t k = key_at(r);
      const int64_t v = LoadLane<int64_t>(values, r);
      if (r && k == last_key && v == last_value) {
        ++hits;
        continue;
      }
      last_key = k;
      last_value = v;
      const auto kh = Grouped ? DistinctStepHash(0, DistinctNumericLaneHash(k, true)) : 0;
      const auto hash = MixDistinctHash64(DistinctStepHash(kh, DistinctNumericLaneHash(v, true)));
      hits += StageFixed<true>(0, wo, hash, k, 1, v);
    }
  };
  if (key_count_) {
    const auto& key = *plan_.keys[0];
    if (key.op != Op::Column || (key.type != Type::Int32 && key.type != Type::Int64)) return std::nullopt;
    const auto keys = ColumnVector(key.type, input[key.column], begin);
    if (keys.validity) return std::nullopt;
    VisitValues(keys, [&](auto key_at) { stage.template operator()<true>(key_at); });
  } else {
    stage.template operator()<false>([](size_t) { return int64_t{0}; });
  }
  return hits;
}

// Both rows have non-null operands. A matching hash only selects a
// candidate: compare the actual values while the tile still owns the text.
bool DistinctState::SameTextTuple(const WorkerState& w, LaneKind value_kind, size_t a, size_t b) const {
  if (value_kind == LaneKind::Text) {
    if (w.tile_val_strs[a].Resolve(w.tile_val_text_copy) != w.tile_val_strs[b].Resolve(w.tile_val_text_copy))
      return false;
  } else if (value_kind == LaneKind::WideDecimal128) {
    if (w.tile_val128[a] != w.tile_val128[b]) return false;
  } else if (w.tile_val64[a] != w.tile_val64[b]) {
    return false;
  }
  size_t text = 0, wide = 0;
  for (size_t c = 0; c < key_count_; ++c) {
    const size_t i = a * key_count_ + c, j = b * key_count_ + c;
    if (w.tile_key_valid[i] != w.tile_key_valid[j]) return false;
    if (key_kinds_[c] == LaneKind::Text) {
      if (w.tile_key_valid[i] &&
          w.tile_key_strs[a * key_text_count_ + text].Resolve(w.tile_key_text_copy) !=
          w.tile_key_strs[b * key_text_count_ + text].Resolve(w.tile_key_text_copy)) return false;
      ++text;
    } else if (key_kinds_[c] == LaneKind::WideDecimal128) {
      if (w.tile_key_valid[i] &&
          w.tile_wide_keys[a * key_wide_count_ + wide] != w.tile_wide_keys[b * key_wide_count_ + wide]) return false;
      ++wide;
    } else if (w.tile_keys[i] != w.tile_keys[j]) {
      return false;
    }
  }
  return true;
}

void DistinctState::IngestBatch(size_t worker, KernelScratch& scratch,
                                std::span<const Column> input, uint64_t begin,
                                uint64_t count, Selection selection) {
  auto& w = workers_[worker];
  const size_t total_rows = selection ? selection->size() : static_cast<size_t>(count);
  if (!total_rows) return;

  const size_t K = key_count_;
  const size_t D = operands_.size();

  const size_t tile_cap = std::min(total_rows, kTileRows);
  if (K) {
    if (w.tile_keys.size() < tile_cap * K) w.tile_keys.resize(tile_cap * K);
    if (w.tile_key_valid.size() < tile_cap * K) w.tile_key_valid.resize(tile_cap * K);
    if (w.tile_key_hash.size() < tile_cap) w.tile_key_hash.resize(tile_cap);
    if (key_text_count_ && w.tile_key_strs.size() < tile_cap * key_text_count_)
      w.tile_key_strs.resize(tile_cap * key_text_count_);
    if (key_wide_count_ && w.tile_wide_keys.size() < tile_cap * key_wide_count_)
      w.tile_wide_keys.resize(tile_cap * key_wide_count_);
  }
  if (w.tile_val_valid.size() < tile_cap) w.tile_val_valid.resize(tile_cap);
  if (w.tile_val64.size() < tile_cap) w.tile_val64.resize(tile_cap);
  if (w.tile_h64.size() < tile_cap) w.tile_h64.resize(tile_cap);
  if (w.tile_h32.size() < tile_cap) w.tile_h32.resize(tile_cap);

  std::array<size_t, 16> filter_hits_small{};
  std::array<size_t, 16> filter_rows_small{};
  std::pmr::vector<size_t> filter_hits_large(table_resource_);
  std::pmr::vector<size_t> filter_rows_large(table_resource_);
  size_t* filter_hits = filter_hits_small.data();
  size_t* filter_rows = filter_rows_small.data();
  if (D > 16) {
    filter_hits_large.assign(D, 0);
    filter_rows_large.assign(D, 0);
    filter_hits = filter_hits_large.data();
    filter_rows = filter_rows_large.data();
  }

  for (size_t tile_start = 0; tile_start < total_rows; tile_start += kTileRows) {
    const size_t n = std::min(kTileRows, total_rows - tile_start);
    const uint64_t eval_begin = selection ? begin : begin + tile_start;
    const uint64_t eval_count = selection ? count : n;
    Selection tile_sel;
    if (selection) tile_sel = selection->subspan(tile_start, n);
    auto row_at = [&](size_t r) -> uint64_t { return tile_sel ? (*tile_sel)[r] : r; };

    if (K <= 1 && D == 1 && !selection && w.ops[0].filter_enabled) {
      if (auto hits = StageIntegerRuns(w.ops[0], input, eval_begin, n)) {
        filter_rows[0] += n;
        filter_hits[0] += *hits;
        continue;
      }
    }

    // 1. Evaluate shared group keys once for the tile.
    if (K) {
      std::memset(w.tile_key_hash.data(), 0, n * sizeof(uint64_t));
      if (key_text_count_) {
        w.tile_key_text_copy.clear();
        std::memset(w.tile_key_strs.data(), 0, n * key_text_count_ * sizeof(TileStr));
      }
      size_t ts = 0;
      size_t ws = 0;
      for (size_t c = 0; c < K; ++c) {
        const auto& expr = *plan_.keys[c];
        const auto kind = key_kinds_[c];
        if (kind == LaneKind::Text) {
          const size_t tslot = ts++;
          if (expr.op == Op::Column) {
            const StringColumnView view(input[expr.column]);
            for (size_t r = 0; r < n; ++r) {
              const auto sv = view.Get(eval_begin + row_at(r));
              uint64_t lane = 0x9e3779b97f4a7c15ULL;
              w.tile_key_valid[r * K + c] = sv.has_value();
              w.tile_keys[r * K + c] = 0;
              if (sv) {
                lane = HashText(*sv);
                if (sv->size() > UINT32_MAX) throw EngineError(ErrorCode::ResourceLimit, "string key exceeds 4 GiB");
                w.tile_key_strs[r * key_text_count_ + tslot] = {sv->data(), 0, static_cast<uint32_t>(sv->size())};
              }
              w.tile_key_hash[r] = DistinctStepHash(w.tile_key_hash[r], lane);
            }
          } else {
            scratch.next = 0;
            const auto v = Evaluate(scratch, expr, input, eval_begin, eval_count, tile_sel);
            if (const auto err = FirstError(v, {}, eval_count, tile_sel, false))
              ThrowFailure(scratch, expr, input, eval_begin, eval_count, *err);
            for (size_t r = 0; r < n; ++r) {
              const uint64_t ri = row_at(r);
              const bool present = IsValid(v, ri);
              w.tile_key_valid[r * K + c] = present;
              w.tile_keys[r * K + c] = 0;
              uint64_t lane = 0x9e3779b97f4a7c15ULL;
              if (present) {
                const auto sv = *ReadString(v, ri);
                lane = HashText(sv);
                if (sv.size() > UINT32_MAX || w.tile_key_text_copy.size() > UINT32_MAX - sv.size())
                  throw EngineError(ErrorCode::ResourceLimit, "string key exceeds tile arena");
                const uint32_t off = static_cast<uint32_t>(w.tile_key_text_copy.size());
                w.tile_key_text_copy.insert(w.tile_key_text_copy.end(), sv.begin(), sv.end());
                w.tile_key_strs[r * key_text_count_ + tslot] = {nullptr, off, static_cast<uint32_t>(sv.size())};
              }
              w.tile_key_hash[r] = DistinctStepHash(w.tile_key_hash[r], lane);
            }
          }
        } else if (kind == LaneKind::WideDecimal128) {
          const size_t wslot = ws++;
          scratch.next = 0;
          const auto v = Evaluate(scratch, expr, input, eval_begin, eval_count, tile_sel);
          if (const auto err = FirstError(v, {}, eval_count, tile_sel, false))
            ThrowFailure(scratch, expr, input, eval_begin, eval_count, *err);
          for (size_t r = 0; r < n; ++r) {
            const uint64_t ri = row_at(r);
            const bool present = IsValid(v, ri);
            w.tile_key_valid[r * K + c] = present;
            w.tile_keys[r * K + c] = 0;
            uint64_t lane = 0x9e3779b97f4a7c15ULL;
            if (present) {
              const Int128 dec = ReadLane(v, ri);
              w.tile_wide_keys[r * key_wide_count_ + wslot] = dec;
              lane = HashText({reinterpret_cast<const char*>(&dec), sizeof(Int128)});
            }
            w.tile_key_hash[r] = DistinctStepHash(w.tile_key_hash[r], lane);
          }
        } else {
          const bool is_float = expr.type.is_floating();
          const bool is_dec = expr.type.id() == TypeId::Decimal128;
          Vector v;
          if (expr.op == Op::Column) {
            v = ColumnVector(expr.type, input[expr.column], eval_begin);
          } else {
            scratch.next = 0;
            v = Evaluate(scratch, expr, input, eval_begin, eval_count, tile_sel);
            if (const auto err = FirstError(v, {}, eval_count, tile_sel, false))
              ThrowFailure(scratch, expr, input, eval_begin, eval_count, *err);
          }
          if (!v.validity && !tile_sel && !is_float && !is_dec &&
              (v.kind == Vector::Integers || v.kind == Vector::Integers32)) {
            if (v.kind == Vector::Integers) {
              const auto* src = v.values + v.offset * sizeof(int64_t);
              for (size_t r = 0; r < n; ++r) {
                int64_t val;
                std::memcpy(&val, src + r * sizeof(int64_t), sizeof(int64_t));
                w.tile_key_valid[r * K + c] = 1;
                w.tile_keys[r * K + c] = val;
                w.tile_key_hash[r] = DistinctStepHash(w.tile_key_hash[r], DistinctNumericLaneHash(val, true));
              }
            } else {
              const auto* src = v.values + v.offset * sizeof(int32_t);
              for (size_t r = 0; r < n; ++r) {
                int32_t v32;
                std::memcpy(&v32, src + r * sizeof(int32_t), sizeof(int32_t));
                const int64_t val = v32;
                w.tile_key_valid[r * K + c] = 1;
                w.tile_keys[r * K + c] = val;
                w.tile_key_hash[r] = DistinctStepHash(w.tile_key_hash[r], DistinctNumericLaneHash(val, true));
              }
            }
          } else {
            for (size_t r = 0; r < n; ++r) {
              const uint64_t ri = row_at(r);
              const bool present = IsValid(v, ri);
              w.tile_key_valid[r * K + c] = present;
              int64_t val = 0;
              uint64_t lane = 0x9e3779b97f4a7c15ULL;
              if (present) {
                const Int128 raw = ReadLane(v, ri);
                val = !is_float ? Lane64(raw, expr.type)
                      : expr.type == Type::Float32 ? FloatKey(Float32Value(raw)) : FloatKey(FloatValue(raw, expr.type));
                lane = DistinctNumericLaneHash(val, true);
              }
              w.tile_keys[r * K + c] = val;
              w.tile_key_hash[r] = DistinctStepHash(w.tile_key_hash[r], lane);
            }
          }
        }
      }
    }

    // 2. Evaluate and ingest each distinct operand.
    for (size_t d = 0; d < D; ++d) {
      auto& op = operands_[d];
      auto& wo = w.ops[d];
      const auto& expr = *op.layout.expr;
      const auto vkind = op.layout.val_kind;
      const size_t width = K + 1;

      size_t valid_count = 0;
      if (vkind == LaneKind::Text) {
        if (w.tile_val_strs.size() < tile_cap) w.tile_val_strs.resize(tile_cap);
        w.tile_val_text_copy.clear();
        if (expr.op == Op::Column) {
          const StringColumnView view(input[expr.column]);
          for (size_t r = 0; r < n; ++r) {
            const auto sv = view.Get(eval_begin + row_at(r));
            w.tile_val_valid[r] = sv.has_value();
            if (sv) {
              ++valid_count;
              if (sv->size() > UINT32_MAX) throw EngineError(ErrorCode::ResourceLimit, "distinct string exceeds 4 GiB");
              w.tile_val_strs[r] = {sv->data(), 0, static_cast<uint32_t>(sv->size())};
              const uint64_t base_h = K ? w.tile_key_hash[r] : 0;
              const uint64_t hash = HashText(*sv);
              if (!K) w.tile_val64[r] = static_cast<int64_t>(hash);
              const uint64_t h = MixDistinctHash64(DistinctStepHash(base_h, hash));
              w.tile_h64[r] = h;
              w.tile_h32[r] = static_cast<uint32_t>(h);
            }
          }
        } else {
          scratch.next = 0;
          const auto v = Evaluate(scratch, expr, input, eval_begin, eval_count, tile_sel);
          if (const auto err = FirstError(v, {}, eval_count, tile_sel, false))
            ThrowFailure(scratch, expr, input, eval_begin, eval_count, *err);
          for (size_t r = 0; r < n; ++r) {
            const uint64_t ri = row_at(r);
            const bool present = IsValid(v, ri);
            w.tile_val_valid[r] = present;
            if (present) {
              ++valid_count;
              const auto sv = *ReadString(v, ri);
              if (sv.size() > UINT32_MAX || w.tile_val_text_copy.size() > UINT32_MAX - sv.size())
                throw EngineError(ErrorCode::ResourceLimit, "distinct string exceeds tile arena");
              const uint32_t off = static_cast<uint32_t>(w.tile_val_text_copy.size());
              w.tile_val_text_copy.insert(w.tile_val_text_copy.end(), sv.begin(), sv.end());
              w.tile_val_strs[r] = {nullptr, off, static_cast<uint32_t>(sv.size())};
              const uint64_t base_h = K ? w.tile_key_hash[r] : 0;
              const uint64_t hash = HashText(sv);
              if (!K) w.tile_val64[r] = static_cast<int64_t>(hash);
              const uint64_t h = MixDistinctHash64(DistinctStepHash(base_h, hash));
              w.tile_h64[r] = h;
              w.tile_h32[r] = static_cast<uint32_t>(h);
            }
          }
        }
      } else if (vkind == LaneKind::WideDecimal128) {
        if (w.tile_val128.size() < tile_cap) w.tile_val128.resize(tile_cap);
        scratch.next = 0;
        const auto v = Evaluate(scratch, expr, input, eval_begin, eval_count, tile_sel);
        if (const auto err = FirstError(v, {}, eval_count, tile_sel, false))
          ThrowFailure(scratch, expr, input, eval_begin, eval_count, *err);
        for (size_t r = 0; r < n; ++r) {
          const uint64_t ri = row_at(r);
          const bool present = IsValid(v, ri);
          w.tile_val_valid[r] = present;
          if (present) {
            ++valid_count;
            const Int128 dec = ReadLane(v, ri);
            w.tile_val128[r] = dec;
            const uint64_t lane = HashText({reinterpret_cast<const char*>(&dec), sizeof(Int128)});
            const uint64_t base_h = K ? w.tile_key_hash[r] : 0;
            const uint64_t h = MixDistinctHash64(DistinctStepHash(base_h, lane));
            w.tile_h64[r] = h;
            w.tile_h32[r] = static_cast<uint32_t>(h);
          }
        }
      } else {
        const bool is_float = expr.type.is_floating();
        const bool is_dec = expr.type.id() == TypeId::Decimal128;
        Vector v;
        if (expr.op == Op::Column) {
          v = ColumnVector(expr.type, input[expr.column], eval_begin);
        } else {
          scratch.next = 0;
          v = Evaluate(scratch, expr, input, eval_begin, eval_count, tile_sel);
          if (const auto err = FirstError(v, {}, eval_count, tile_sel, false))
            ThrowFailure(scratch, expr, input, eval_begin, eval_count, *err);
        }
        if (!v.validity && !tile_sel && !is_float && !is_dec &&
            (v.kind == Vector::Integers || v.kind == Vector::Integers32)) {
          valid_count = n;
          std::memset(w.tile_val_valid.data(), 1, n);
          if (v.kind == Vector::Integers) {
            const auto* src = v.values + v.offset * sizeof(int64_t);
            if (K == 0) {
              for (size_t r = 0; r < n; ++r) {
                int64_t val;
                std::memcpy(&val, src + r * sizeof(int64_t), sizeof(int64_t));
                w.tile_val64[r] = val;
                const uint64_t h = MixDistinctHash64(DistinctStepHash(0, DistinctNumericLaneHash(val, true)));
                w.tile_h64[r] = h;
                w.tile_h32[r] = static_cast<uint32_t>(h);
              }
            } else {
              for (size_t r = 0; r < n; ++r) {
                int64_t val;
                std::memcpy(&val, src + r * sizeof(int64_t), sizeof(int64_t));
                w.tile_val64[r] = val;
                const uint64_t h = MixDistinctHash64(
                    DistinctStepHash(w.tile_key_hash[r], DistinctNumericLaneHash(val, true)));
                w.tile_h64[r] = h;
                w.tile_h32[r] = static_cast<uint32_t>(h);
              }
            }
          } else {
            const auto* src = v.values + v.offset * sizeof(int32_t);
            for (size_t r = 0; r < n; ++r) {
              int32_t v32;
              std::memcpy(&v32, src + r * sizeof(int32_t), sizeof(int32_t));
              const int64_t val = v32;
              w.tile_val64[r] = val;
              const uint64_t base_h = K ? w.tile_key_hash[r] : 0;
              const uint64_t h = MixDistinctHash64(DistinctStepHash(base_h, DistinctNumericLaneHash(val, true)));
              w.tile_h64[r] = h;
              w.tile_h32[r] = static_cast<uint32_t>(h);
            }
          }
        } else {
          for (size_t r = 0; r < n; ++r) {
            const uint64_t ri = row_at(r);
            const bool present = IsValid(v, ri);
            w.tile_val_valid[r] = present;
            if (!present) continue;
            ++valid_count;
            const Int128 raw = ReadLane(v, ri);
            const int64_t val = !is_float ? Lane64(raw, expr.type)
                                : expr.type == Type::Float32 ? FloatKey(Float32Value(raw)) : FloatKey(FloatValue(raw, expr.type));
            w.tile_val64[r] = val;
            const uint64_t base_h = K ? w.tile_key_hash[r] : 0;
            const uint64_t h = MixDistinctHash64(DistinctStepHash(base_h, DistinctNumericLaneHash(val, true)));
            w.tile_h64[r] = h;
            w.tile_h32[r] = static_cast<uint32_t>(h);
          }
        }
      }

      if (!valid_count) continue;

      // Remember row numbers so repeated text needs no copy or pool
      // lookup. After partitioning, a hot tuple can otherwise fill one
      // queue faster than its single consumer drains it.
      if (op.layout.has_text) {
        std::array<uint16_t, kTileRows> seen{};
        for (size_t r = 0; r < n; ++r) {
          if (!w.tile_val_valid[r]) continue;
          const auto hash = w.tile_h64[r];
          auto& slot = seen[hash % seen.size()];
          if (slot && w.tile_h64[slot - 1] == hash && SameTextTuple(w, vkind, slot - 1, r)) {
            w.tile_val_valid[r] = 0;
            --valid_count;
          } else {
            slot = static_cast<uint16_t>(r + 1);
          }
        }
      }

      if (!op.partitioned.load(std::memory_order_acquire)) {
        // Tier 1: Local per-context SwissTable.
        if (!wo.local) wo.local.emplace(table_resource_, op.layout.tuple_types, K);
        auto& tbl = *wo.local;
        w.local_kbuf.resize(valid_count * width);
        w.local_vbuf.resize(valid_count * width);
        w.local_hbuf.resize(valid_count);
        size_t out = 0;
        for (size_t r = 0; r < n; ++r) {
          if (!w.tile_val_valid[r]) continue;
          const size_t dst = out * width;
          size_t ts = 0;
          size_t ws = 0;
          for (size_t c = 0; c < K; ++c) {
            const bool present = w.tile_key_valid[r * K + c] != 0;
            w.local_vbuf[dst + c] = present;
            if (key_kinds_[c] == LaneKind::Text) {
              const auto tstr = w.tile_key_strs[r * key_text_count_ + ts++];
              w.local_kbuf[dst + c] = present ? tbl.InternKey(tstr.Resolve(w.tile_key_text_copy)) : 0;
            } else if (key_kinds_[c] == LaneKind::WideDecimal128) {
              const size_t idx = ws++;
              if (present) {
                const Int128 dec = w.tile_wide_keys[r * key_wide_count_ + idx];
                w.local_kbuf[dst + c] = tbl.InternKey({reinterpret_cast<const char*>(&dec), sizeof(Int128)});
              } else {
                w.local_kbuf[dst + c] = 0;
              }
            } else {
              w.local_kbuf[dst + c] = present ? w.tile_keys[r * K + c] : 0;
            }
          }
          w.local_vbuf[dst + K] = 1;
          if (vkind == LaneKind::Text) {
            w.local_kbuf[dst + K] = tbl.InternKey(w.tile_val_strs[r].Resolve(w.tile_val_text_copy));
          } else if (vkind == LaneKind::WideDecimal128) {
            const Int128 dec = w.tile_val128[r];
            w.local_kbuf[dst + K] = tbl.InternKey({reinterpret_cast<const char*>(&dec), sizeof(Int128)});
          } else {
            w.local_kbuf[dst + K] = w.tile_val64[r];
          }
          w.local_hbuf[out] = w.tile_h32[r];
          ++out;
        }
        tbl.InsertBatch(w.local_kbuf, w.local_vbuf, w.local_hbuf);
        wo.local_rows += valid_count;
        if (contexts_ >= 2 && tbl.size() > partition_threshold_) {
          // Of the last rows, what comes after this tile does not count yet.
          const double read = double(w.rows_read) - double(w.last_read) * (1 - double(tile_start + n) / double(total_rows));
          const double expected = double(input_rows_) * std::min(1.0, double(wo.local_rows) / read);
          TryActivatePartitioned(d, uint64_t(std::min(expected, double(kManyValues))));
        }
        continue;
      }

      // Tier 2: Partitioned SwissTable with optional zero-eviction L1 dedup filter.
      if (!wo.local_flushed || wo.staging.empty()) FlushWorkerLocalToPartitions(worker, d);

      if (op.layout.filter_eligible && !wo.filter_enabled &&
          tile_start == 0 && wo.batches_seen >= wo.next_filter_probe) {
        std::array<uint64_t, 256> seen{};
        size_t sample_hits = 0;
        for (size_t r = 0; r < n; ++r) {
          if (!w.tile_val_valid[r]) continue;
          const uint64_t sig = w.tile_h64[r] | 1ULL;
          const size_t idx = (sig >> 8) & 255;
          sample_hits += (seen[idx] == sig);
          seen[idx] = sig;
        }
        if (sample_hits * 10 >= valid_count) {
          if (wo.seen_filter.empty()) wo.seen_filter.assign(kSeenFilterSlots, SeenSlot{});
          wo.filter_enabled = true;
          wo.filter_probe_interval = 16;
        } else {
          wo.next_filter_probe = wo.batches_seen + wo.filter_probe_interval;
          wo.filter_probe_interval = std::min<size_t>(wo.filter_probe_interval * 2, 128);
        }
      }

      const size_t stride = op.layout.row_stride;
      const unsigned shift = op.part_shift;

      if (op.layout.filter_eligible) {
        auto stage = [&]<bool Filter>() {
          size_t hits = 0;
          for (size_t r = 0; r < n; ++r) {
            if (!w.tile_val_valid[r]) continue;
            hits += StageFixed<Filter>(d, wo, w.tile_h64[r], K ? w.tile_keys[r] : 0,
                                       K ? w.tile_key_valid[r] : 1, w.tile_val64[r]);
          }
          return hits;
        };
        if (wo.filter_enabled) {
          filter_rows[d] += valid_count;
          filter_hits[d] += stage.template operator()<true>();
        } else {
          stage.template operator()<false>();
        }
      } else if (!op.layout.has_text) {
        for (size_t r = 0; r < n; ++r) {
          if (!w.tile_val_valid[r]) continue;
          const size_t p = static_cast<size_t>(w.tile_h64[r] >> shift);
          auto& st = wo.staging[p];
          if (st.rows.empty()) st.rows.resize(op.chunk_rows * stride);
          std::byte* dst = st.rows.data() + static_cast<size_t>(st.count) * stride;
          std::memset(dst, 0, stride);
          std::memcpy(dst, &w.tile_h32[r], sizeof(uint32_t));
          size_t ws = 0;
          for (size_t c = 0; c < K; ++c) {
            const bool present = w.tile_key_valid[r * K + c] != 0;
            if (present) SetValidBit(dst, c);
            if (key_kinds_[c] == LaneKind::WideDecimal128) {
              const size_t idx = ws++;
              if (present) std::memcpy(dst + op.layout.col_offsets[c], &w.tile_wide_keys[r * key_wide_count_ + idx], sizeof(Int128));
            } else if (present) {
              std::memcpy(dst + op.layout.col_offsets[c], &w.tile_keys[r * K + c], sizeof(int64_t));
            }
          }
          if (vkind == LaneKind::WideDecimal128) {
            std::memcpy(dst + op.layout.col_offsets[K], &w.tile_val128[r], sizeof(Int128));
          } else {
            std::memcpy(dst + op.layout.col_offsets[K], &w.tile_val64[r], sizeof(int64_t));
          }
          if (++st.count == op.chunk_rows) FlushChunkToPartition(d, wo, p, true);
        }
      } else {
        const uint32_t max_row_text = max_row_text_;
        for (size_t r = 0; r < n; ++r) {
          if (!w.tile_val_valid[r]) continue;
          const size_t p = static_cast<size_t>(w.tile_h64[r] >> shift);
          auto& st = wo.staging[p];
          size_t row_text = 0;
          for (size_t ts = 0; ts < key_text_count_; ++ts)
            row_text += w.tile_key_strs[r * key_text_count_ + ts].length;
          if (vkind == LaneKind::Text) row_text += w.tile_val_strs[r].length;
          if (row_text > max_row_text) throw EngineError(ErrorCode::ResourceLimit, "distinct row text exceeds 4 GiB");
          if (st.count > 0 && (st.text.size() + row_text >= kChunkTextBytes ||
                               st.text.size() > max_row_text - row_text)) {
            FlushChunkToPartition(d, wo, p, true);
          }
          if (st.rows.empty()) st.rows.resize(op.chunk_rows * stride);
          if (st.text.capacity() == 0) st.text.reserve(4096);
          std::byte* dst = st.rows.data() + static_cast<size_t>(st.count) * stride;
          if (!K) {
            // No validity bits or tuple index. Keep the pool hash in the
            // eight-byte header to avoid hashing these bytes on drain.
            std::memcpy(dst, &w.tile_val64[r], sizeof(uint64_t));
          } else {
            std::memcpy(dst, &w.tile_h32[r], sizeof(uint32_t));
            std::memset(dst + 4, 0, op.layout.valid_bytes);
          }
          size_t ts = 0;
          size_t ws = 0;
          for (size_t c = 0; c < K; ++c) {
            const bool present = w.tile_key_valid[r * K + c] != 0;
            if (present) SetValidBit(dst, c);
            if (key_kinds_[c] == LaneKind::Text) {
              const auto tstr = w.tile_key_strs[r * key_text_count_ + ts++];
              if (present) {
                const auto sv = tstr.Resolve(w.tile_key_text_copy);
                const StrRef ref{static_cast<uint32_t>(st.text.size()), static_cast<uint32_t>(sv.size())};
                st.text.insert(st.text.end(), sv.begin(), sv.end());
                std::memcpy(dst + op.layout.col_offsets[c], &ref, sizeof(ref));
              }
            } else if (key_kinds_[c] == LaneKind::WideDecimal128) {
              const size_t idx = ws++;
              if (present) std::memcpy(dst + op.layout.col_offsets[c], &w.tile_wide_keys[r * key_wide_count_ + idx], sizeof(Int128));
            } else if (present) {
              std::memcpy(dst + op.layout.col_offsets[c], &w.tile_keys[r * K + c], sizeof(int64_t));
            }
          }
          if (vkind == LaneKind::Text) {
            const auto sv = w.tile_val_strs[r].Resolve(w.tile_val_text_copy);
            const StrRef ref{static_cast<uint32_t>(st.text.size()), static_cast<uint32_t>(sv.size())};
            st.text.insert(st.text.end(), sv.begin(), sv.end());
            std::memcpy(dst + op.layout.col_offsets[K], &ref, sizeof(ref));
          } else if (vkind == LaneKind::WideDecimal128) {
            std::memcpy(dst + op.layout.col_offsets[K], &w.tile_val128[r], sizeof(Int128));
          } else {
            std::memcpy(dst + op.layout.col_offsets[K], &w.tile_val64[r], sizeof(int64_t));
          }
          if (++st.count == op.chunk_rows || st.text.size() >= kChunkTextBytes)
            FlushChunkToPartition(d, wo, p, true);
        }
      }
    }
  }

  for (size_t d = 0; d < D; ++d) {
    auto& wo = w.ops[d];
    ++wo.batches_seen;
    if (wo.filter_enabled && filter_rows[d]) {
      if (filter_hits[d] * 20 < filter_rows[d]) {
        std::pmr::vector<SeenSlot>(table_resource_).swap(wo.seen_filter);
        wo.filter_enabled = false;
        wo.next_filter_probe = wo.batches_seen + wo.filter_probe_interval;
        wo.filter_probe_interval = std::min<size_t>(wo.filter_probe_interval * 2, 1024);
      } else {
        wo.filter_probe_interval = 16;
      }
    }
  }
}

void DistinctState::IngestStagedChunk(size_t d, size_t p, const StagedChunk& chunk,
                                      std::pmr::vector<int64_t>& kbuf,
                                      std::pmr::vector<uint8_t>& vbuf,
                                      std::pmr::vector<uint32_t>& hbuf) {
  const size_t n = chunk.count;
  if (!n) return;
  auto& op = operands_[d];
  auto& part = op.partitions[p];
  if (!part.table) part.table.emplace(table_resource_, op.layout.tuple_types, key_count_);
  auto& tbl = *part.table;

  const size_t K = key_count_;
  const size_t width = K + 1;
  const size_t stride = op.layout.row_stride;
  const std::byte* rows = chunk.rows.data();
  const auto vkind = op.layout.val_kind;

  if (!K && vkind == LaneKind::Text) {
    for (size_t r = 0; r < n; ++r) {
      const auto* src = rows + r * stride;
      uint64_t hash;
      StrRef ref;
      std::memcpy(&hash, src, sizeof(hash));
      std::memcpy(&ref, src + op.layout.col_offsets[0], sizeof(ref));
      tbl.InternKey({chunk.text.data() + ref.offset, ref.length}, hash);
    }
    return;
  }

  kbuf.resize(n * width);
  vbuf.resize(n * width);
  hbuf.resize(n);

  if (op.layout.filter_eligible) {
    // Fixed lanes are adjacent after the hash and validity header. Null
    // keys are staged as zero. The distinct operand is always present.
    std::memset(vbuf.data(), 1, vbuf.size());
    if (K) {
      for (size_t r = 0; r < n; ++r) {
        const auto* src = rows + r * stride;
        std::memcpy(&hbuf[r], src, sizeof(uint32_t));
        vbuf[2 * r] = GetValidBit(src, 0);
        std::memcpy(&kbuf[2 * r], src + op.layout.col_offsets[0], 2 * sizeof(int64_t));
      }
    } else {
      for (size_t r = 0; r < n; ++r) {
        const auto* src = rows + r * stride;
        std::memcpy(&hbuf[r], src, sizeof(uint32_t));
        std::memcpy(&kbuf[r], src + op.layout.col_offsets[0], sizeof(int64_t));
      }
    }
    tbl.InsertBatch(kbuf, vbuf, hbuf);
    return;
  }

  for (size_t r = 0; r < n; ++r) {
    const std::byte* src = rows + r * stride;
    std::memcpy(&hbuf[r], src, sizeof(uint32_t));
    const size_t dst = r * width;
    for (size_t c = 0; c < K; ++c) {
      const bool present = GetValidBit(src, c);
      vbuf[dst + c] = present;
      if (!present) {
        kbuf[dst + c] = 0;
        continue;
      }
      const size_t off = op.layout.col_offsets[c];
      if (key_kinds_[c] == LaneKind::Fixed64) {
        std::memcpy(&kbuf[dst + c], src + off, sizeof(int64_t));
      } else if (key_kinds_[c] == LaneKind::Text) {
        StrRef ref;
        std::memcpy(&ref, src + off, sizeof(ref));
        kbuf[dst + c] = tbl.InternKey({chunk.text.data() + ref.offset, ref.length});
      } else {
        kbuf[dst + c] = tbl.InternKey({reinterpret_cast<const char*>(src + off), sizeof(Int128)});
      }
    }
    vbuf[dst + K] = 1;
    const size_t voff = op.layout.col_offsets[K];
    if (vkind == LaneKind::Fixed64) {
      std::memcpy(&kbuf[dst + K], src + voff, sizeof(int64_t));
    } else if (vkind == LaneKind::Text) {
      StrRef ref;
      std::memcpy(&ref, src + voff, sizeof(ref));
      kbuf[dst + K] = tbl.InternKey({chunk.text.data() + ref.offset, ref.length});
    } else {
      kbuf[dst + K] = tbl.InternKey({reinterpret_cast<const char*>(src + voff), sizeof(Int128)});
    }
  }

  tbl.InsertBatch(kbuf, vbuf, hbuf);
}

uint64_t DistinctState::FreeBytes() const {
  const auto& memory = *budget_->state();
  return memory.limit - std::min<uint64_t>(memory.limit, memory.Used());
}

std::optional<GrowthRoom::Taken> DistinctState::MakeRoom(size_t d, size_t p, size_t rows) {
  auto& op = operands_[d];
  auto& table = op.partitions[p].table;
  if (!table) table.emplace(table_resource_, op.layout.tuple_types, key_count_);
  const auto free = FreeBytes();
  // More partitions than usual have smaller tables, which take fewer bytes for a value. With half the share, they stop
  // growing in large steps where the larger ones do.
  table->ShareMemory(free, op.num_partitions * (op.more_partitions ? 2 : 1));
  const bool tight = room_ && GrowsTight(op, *table, free);
  const auto bytes = asks_ ? table->GrowthBytes(rows, tight) : 0;
  auto room = bytes ? room_->Take(*budget_->state(), bytes) : std::optional<GrowthRoom::Taken>(std::in_place);
  if (room && tight) table->ReserveMore(rows);
  return room;
}

uint64_t DistinctState::OwnGrowthBytes(size_t worker, size_t rows) const {
  uint64_t bytes = 0;
  for (size_t d = 0; d < operands_.size(); ++d) {
    const auto& op = operands_[d];
    const auto& own = workers_[worker].ops[d];
    // If another context makes partitions, all tuples move to these first.
    const uint64_t moves = own.local ? own.local->size() * op.layout.row_stride : 0;
    if (!op.partitioned.load(std::memory_order_acquire)) {
      bytes += own.local ? std::max(moves, own.local->GrowthBytes(rows, false)) : 0;
      continue;
    }
    // A chunk for each partition, and then as many as the rows fill.
    size_t missing = op.num_partitions - own.staging.size();
    for (const auto& chunk : own.staging) missing += chunk.rows.empty();
    bytes += moves + (missing * op.chunk_rows + rows) * op.layout.row_stride;
  }
  return bytes;
}

DistinctState::FinalWork DistinctState::WorkToFinish() const {
  const auto free = FreeBytes();
  FinalWork work;
  const auto task = [&](uint64_t bytes, uint64_t tuples) {
    ++work.tasks;
    work.tuples += tuples;
    work.task_bytes = std::max(work.task_bytes, bytes);
    work.task_tuples = std::max(work.task_tuples, tuples);
  };
  for (size_t d = 0; d < operands_.size(); ++d) {
    const auto& op = operands_[d];
    uint64_t own = 0;
    for (const auto& w : workers_) {
      const auto& local = w.ops[d].local;
      if (!local) continue;
      own += local->size();
      if (op.num_partitions) work.chunk_bytes += std::min(local->size(), op.num_partitions + local->size() / op.chunk_rows) * op.chunk_rows * op.layout.row_stride;
    }
    if (!op.num_partitions) {
      // The first context gets what the others have.
      const auto& first = workers_[0].ops[d].local;
      const auto more = own - (first ? first->size() : 0);
      task(first ? first->GrowthBytes(more, false) : DistinctTable::BytesFor(more, key_count_ + 1), own);
      continue;
    }
    uint64_t few = 0;  // In partitions without a set. Several of them can be one task.
    for (size_t p = 0; p < op.num_partitions; ++p) {
      const auto& part = op.partitions[p];
      uint64_t rows = part.queued_rows.load(std::memory_order_relaxed) + (own + op.num_partitions - 1) / op.num_partitions;
      for (const auto& w : workers_) if (!w.ops[d].staging.empty()) rows += w.ops[d].staging[p].count;
      if (part.table) task(part.table->GrowthBytes(rows, GrowsTight(op, *part.table, free)), part.table->size() + rows);
      else task(DistinctTable::BytesFor(rows, key_count_ + 1), rows), few += rows;
    }
    few = std::min<uint64_t>(few, kSharedTaskRows);
    work.task_bytes = std::max(work.task_bytes, DistinctTable::BytesFor(few, key_count_ + 1));
    work.task_tuples = std::max(work.task_tuples, few);
  }
  return work;
}

void DistinctState::DrainPartitionLoop(size_t d, size_t p) {
  auto& op = operands_[d];
  auto& part = op.partitions[p];
  auto& kbuf = part.drain_kbuf;
  auto& vbuf = part.drain_vbuf;
  auto& hbuf = part.drain_hbuf;
  auto& chunks = part.drain_chunks;

  while (true) {
    chunks.clear();
    if (Full()) return;
    {
      std::lock_guard lock(part.mu);
      if (part.queue.empty()) return;
      chunks.swap(part.queue);
      part.queued_rows.store(0, std::memory_order_relaxed);
    }
    size_t popped = 0;
    for (const auto& ch : chunks) popped += ch.queued_bytes;
    if (popped) op.queued_bytes.fetch_sub(popped, std::memory_order_relaxed);

    for (size_t i = 0; i < chunks.size(); ++i) {
      auto& ch = chunks[i];
      const auto room = MakeRoom(d, p, ch.count);
      if (!room) {
        // What is left waits again, until it goes to disk.
        size_t rows = 0, bytes = 0;
        std::lock_guard lock(part.mu);
        for (auto& left : std::span(chunks).subspan(i)) {
          rows += left.count;
          bytes += left.queued_bytes;
          part.queue.push_back(std::move(left));
        }
        op.queued_bytes.fetch_add(bytes, std::memory_order_relaxed);
        part.queued_rows.fetch_add(rows, std::memory_order_relaxed);
        chunks.clear();
        return;
      }
      IngestStagedChunk(d, p, ch, kbuf, vbuf, hbuf);
      ch.count = 0;
      ch.queued_bytes = 0;
      ch.text.clear();
    }
    if (!chunks.empty()) {
      std::lock_guard lock(part.mu);
      for (auto& ch : chunks) {
        if (part.free_chunks.size() < op.max_recycled_chunks && ch.text.capacity() <= kChunkTextBytes * 2) {
          part.free_chunks.push_back(std::move(ch));
        }
      }
    }
    chunks.clear();
  }
}

void DistinctState::DrainPartitionTry(size_t d, size_t p) {
  auto& part = operands_[d].partitions[p];
  if (part.draining.exchange(true, std::memory_order_acquire)) return;
  // A drain that throws can stop while the lookup table grows, or between a
  // tuple and its entry there. The claim is not released then: no context may
  // use this table again, and the query fails with the error the drain raised.
  DrainPartitionLoop(d, p);
  if (operands_[d].more_partitions && part.table)
    part.pass_rows.store(std::clamp(part.table->size(), kFewestPassRows, operands_[d].most_pass_rows), std::memory_order_relaxed);
  part.draining.store(false, std::memory_order_release);
}

bool DistinctState::FinishWorkerFlush(size_t worker) {
  auto& w = workers_[worker];
  if (w.eof_operand < operands_.size()) {
    const size_t d = w.eof_operand;
    auto& op = operands_[d];
    auto& wo = w.ops[d];
    if (op.partitioned.load(std::memory_order_acquire)) {
      if (!wo.local_flushed && !FlushWorkerLocalToPartitions(worker, d, true)) return false;
      for (size_t p = 0; p < wo.staging.size(); ++p) FlushChunkToPartition(d, wo, p, false);
      std::pmr::vector<StagedChunk>(table_resource_).swap(wo.staging);
    }
    std::pmr::vector<SeenSlot>(table_resource_).swap(wo.seen_filter);
    if (++w.eof_operand < operands_.size()) return false;
  }
  std::pmr::vector<int64_t>(table_resource_).swap(w.tile_keys);
  std::pmr::vector<uint8_t>(table_resource_).swap(w.tile_key_valid);
  std::pmr::vector<uint64_t>(table_resource_).swap(w.tile_key_hash);
  std::pmr::vector<Int128>(table_resource_).swap(w.tile_wide_keys);
  std::pmr::vector<TileStr>(table_resource_).swap(w.tile_key_strs);
  std::pmr::vector<char>(table_resource_).swap(w.tile_key_text_copy);
  std::pmr::vector<int64_t>(table_resource_).swap(w.tile_val64);
  std::pmr::vector<Int128>(table_resource_).swap(w.tile_val128);
  std::pmr::vector<uint8_t>(table_resource_).swap(w.tile_val_valid);
  std::pmr::vector<TileStr>(table_resource_).swap(w.tile_val_strs);
  std::pmr::vector<char>(table_resource_).swap(w.tile_val_text_copy);
  std::pmr::vector<uint64_t>(table_resource_).swap(w.tile_h64);
  std::pmr::vector<uint32_t>(table_resource_).swap(w.tile_h32);
  std::pmr::vector<int64_t>(table_resource_).swap(w.local_kbuf);
  std::pmr::vector<uint8_t>(table_resource_).swap(w.local_vbuf);
  std::pmr::vector<uint32_t>(table_resource_).swap(w.local_hbuf);
  std::pmr::vector<std::byte>(table_resource_).swap(w.row_scratch);
  return true;
}

void DistinctState::PrepareFinalTasks() {
  if (final_tasks_prepared_.load(std::memory_order_acquire)) return;
  final_tasks_.clear();
  for (size_t d = 0; d < operands_.size(); ++d) {
    if (!operands_[d].partitioned.load(std::memory_order_acquire)) {
      final_tasks_.push_back({d, 0, 0});
      continue;
    }
    size_t waiting = SIZE_MAX;  // In the partitions of the last task, if it can take another one.
    for (size_t p = 0; p < operands_[d].num_partitions; ++p) {
      const auto& part = operands_[d].partitions[p];
      const size_t rows = part.table ? SIZE_MAX : part.queued_rows.load(std::memory_order_relaxed);
      if (waiting < kSharedTaskRows && rows <= kSharedTaskRows - waiting) {
        ++final_tasks_.back().partitions;
        waiting += rows;
      } else {
        final_tasks_.push_back({d, p, 1});
        waiting = rows;
      }
    }
  }
  total_final_tasks_.store(final_tasks_.size(), std::memory_order_release);
  final_tasks_prepared_.store(true, std::memory_order_release);
}

bool DistinctState::MergeFinalStep(const FinalTask& task, FinalCursor& cursor, size_t max_rows) {
  auto& op = operands_[task.operand];
  if (task.partitions) {
    // All producers have finished. Only the claimant reads these queues. What is in several partitions goes into the
    // table of the first one.
    size_t rows = 0;
    for (; cursor.offset < task.partitions; ++cursor.offset, cursor.source = 0) {
      auto& part = op.partitions[task.partition + cursor.offset];
      while (cursor.source < part.queue.size()) {
        auto& chunk = part.queue[cursor.source];
        if (rows && rows + chunk.count > max_rows) return false;
        [[maybe_unused]] const auto room = MakeRoom(task.operand, task.partition, chunk.count);
        assert(room);  // Nobody asks any more.
        IngestStagedChunk(task.operand, task.partition, chunk, part.drain_kbuf, part.drain_vbuf, part.drain_hbuf);
        rows += chunk.count;
        chunk = StagedChunk(table_resource_);
        ++cursor.source;
      }
      std::pmr::vector<StagedChunk>(table_resource_).swap(part.queue);
      std::pmr::vector<StagedChunk>(table_resource_).swap(part.free_chunks);
      std::pmr::vector<int64_t>(table_resource_).swap(part.drain_kbuf);
      std::pmr::vector<uint8_t>(table_resource_).swap(part.drain_vbuf);
      std::pmr::vector<uint32_t>(table_resource_).swap(part.drain_hbuf);
      std::pmr::vector<StagedChunk>(table_resource_).swap(part.drain_chunks);
    }
    cursor.offset = 0;
    return true;
  }

  // Worker zero already has a deduplicated set. A single context never
  // needs to copy it, however large it gets.
  auto& table = workers_[0].ops[task.operand].local;
  if (!cursor.source) cursor.source = 1;
  while (cursor.source < contexts_) {
    auto& local = workers_[cursor.source].ops[task.operand].local;
    if (local && !local->empty()) {
      if (!table) table.emplace(table_resource_, op.layout.tuple_types, key_count_);
      const auto n = std::min(max_rows, local->size() - cursor.offset);
      table->MergeFrom(*local, cursor.offset, n);
      cursor.offset += n;
      max_rows -= n;
      if (cursor.offset < local->size()) return false;
    }
    local.reset();
    cursor.offset = 0;
    ++cursor.source;
    if (!max_rows) break;
  }
  return cursor.source == contexts_;
}

bool DistinctState::RunFinalStep(size_t context, GroupState* groups,
                                 std::span<Accumulator> accumulators, std::span<DecimalSum> decimals,
                                 size_t max_rows) {
  using Phase = FinalCursor::Phase;
  auto& cursor = workers_[context].cursor;
  const auto& task = final_tasks_[workers_[context].claim];
  auto& op = operands_[task.operand];
  auto& table = task.partitions ? op.partitions[task.partition].table : workers_[0].ops[task.operand].local;
  if (cursor.phase == Phase::Merge) {
    if (!MergeFinalStep(task, cursor, max_rows)) return false;
    cursor.source = 0;
    if (!table) return true;
    cursor.phase = Phase::Reduce;
    if (contexts_ > 1) return false;
  }
  auto& reducer = cursor.reducer;
  if (cursor.phase == Phase::Reduce) {
    if (!reducer.Step(table_resource_, *table, op.layout.reductions, accumulators, decimals, max_rows))
      return false;
    table.reset();
    if (reducer.summary) {
      cursor.phase = Phase::Fold;
      return false;
    }
  } else {
    const size_t end = cursor.offset + max_rows;
    groups->AddDistinct(*reducer.summary, cursor.offset, end);
    cursor.offset = end;
    if (end < reducer.summary->size()) return false;
    reducer.summary.reset();
    cursor.offset = 0;
  }
  cursor.phase = Phase::Merge;
  return true;
}

std::optional<Batch> DistinctState::PopSpillKeyFrame(size_t d, const Schema& frame_schema,
                                                     size_t max_rows, size_t max_bytes) {
  // Limit queued input as well as output. Many chunks can collapse to
  // just a few tuples, but the scheduler still needs a turn between drains.
  size_t drain_rows = max_rows;
  auto next = [&] { return drain_rows ? NextSpillTable(d, drain_rows) : nullptr; };
  auto* table = next();
  if (!table) return std::nullopt;
  return BuildKeyFrame(budget_, table_resource_, frame_schema, table, operands_[d].spill_offset,
                       max_rows, max_bytes, next);
}

DistinctTable* DistinctState::NextSpillTable(size_t d, size_t& drain_rows) {
  auto& op = operands_[d];
  while (op.spill_worker < contexts_) {
    auto& wo = workers_[op.spill_worker].ops[d];
    if (wo.local && op.spill_offset < wo.local->size()) {
      wo.local->DropLookup();
      return &*wo.local;
    }
    wo.local.reset();
    wo.local_flushed = true;
    for (size_t p = 0; p < wo.staging.size(); ++p) FlushChunkToPartition(d, wo, p, false);
    std::pmr::vector<StagedChunk>(table_resource_).swap(wo.staging);
    std::pmr::vector<SeenSlot>(table_resource_).swap(wo.seen_filter);
    ++op.spill_worker;
    op.spill_offset = 0;
  }

  while (op.spill_part < op.num_partitions) {
    const size_t p = op.spill_part;
    auto& part = op.partitions[p];
    std::pmr::vector<StagedChunk>(table_resource_).swap(part.free_chunks);
    std::pmr::vector<int64_t>(table_resource_).swap(part.drain_kbuf);
    std::pmr::vector<uint8_t>(table_resource_).swap(part.drain_vbuf);
    std::pmr::vector<uint32_t>(table_resource_).swap(part.drain_hbuf);
    std::pmr::vector<StagedChunk>(table_resource_).swap(part.drain_chunks);
    if (part.table && op.spill_offset < part.table->size()) {
      part.table->DropLookup();
      return &*part.table;
    }
    part.table.reset();
    op.spill_offset = 0;
    if (!part.queue.empty()) {
      std::pmr::vector<int64_t> kbuf(table_resource_);
      std::pmr::vector<uint8_t> vbuf(table_resource_);
      std::pmr::vector<uint32_t> hbuf(table_resource_);
      while (!part.queue.empty() && drain_rows) {
        StagedChunk ch = std::move(part.queue.back());
        part.queue.pop_back();
        if (ch.queued_bytes) op.queued_bytes.fetch_sub(ch.queued_bytes, std::memory_order_relaxed);
        IngestStagedChunk(d, p, ch, kbuf, vbuf, hbuf);
        drain_rows -= std::min<size_t>(drain_rows, ch.count);
      }
      part.queued_rows.store(0, std::memory_order_relaxed);
      continue;
    }
    ++op.spill_part;
    op.spill_offset = 0;
  }
  return nullptr;
}

void DistinctState::ResetAfterSpill() {
  if (room_) KeepFree(room_->kept());
  for (auto& op : operands_) {
    op.partitions.clear();
    op.partitioned.store(false, std::memory_order_relaxed);
    op.num_partitions = 0;
    op.part_shift = 0;
    op.chunk_rows = 0;
    op.more_partitions = false;
    op.max_queued_bytes = 0;
    op.most_pass_rows = 0;
    op.max_recycled_chunks = 0;
    op.queued_bytes.store(0, std::memory_order_relaxed);
    op.spill_worker = 0;
    op.spill_part = 0;
    op.spill_offset = 0;
  }
  for (size_t w = 0; w < contexts_; ++w) {
    auto& ws = workers_[w];
    ws.rows_read = ws.last_read = 0;
    for (auto& wo : ws.ops) {
      wo.local.reset();
      wo.local_rows = 0;
      wo.staging.clear();
      wo.seen_filter.clear();
      wo.filter_enabled = false;
      wo.local_flushed = false;
      wo.batches_seen = 0;
      wo.next_filter_probe = 1 + (w & 7);
      wo.filter_probe_interval = 16;
    }
  }
}

}  // namespace quixote::detail
