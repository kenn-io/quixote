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
#include <cmath>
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
      numbers_only_(width_ == 1 && !pool_only_),
      keys_(resource),
      valid_(resource),
      strings_(resource, resource) {}

void DistinctTable::EnsureLookup() {
  if (!swiss_) {
    swiss_.emplace(resource_);
    temp_.emplace(resource_, 8 * SwissTable::kMiniBatchLength);
  }
}

void DistinctTable::AddNumbers(std::span<const int64_t> numbers) {
  assert(numbers_only_);
  if (!numbers_) numbers_.emplace(resource_);
  std::array<int64_t, kDistinctBlockRows> block;
  for (size_t begin = 0; begin < numbers.size(); begin += block.size()) {
    const auto some = numbers.subspan(begin, std::min(block.size(), numbers.size() - begin));
    if (const size_t need = keys_.size() + some.size(); numbers_->room() < need) {
      const size_t room = NextRoom(need);
      numbers_->Release();  // The list needs memory for its old and its new place, and that is not there beside two lookups.
      keys_.reserve(room);
      numbers_->Reset(room);
      for (size_t i = 0; i < keys_.size(); i += block.size()) numbers_->AddDifferent(keys_.data() + i, std::min(block.size(), keys_.size() - i));
    }
    std::ranges::copy(some, block.begin());
    keys_.insert(keys_.end(), block.begin(), block.begin() + static_cast<std::ptrdiff_t>(numbers_->AddNew(block.data(), some.size())));
  }
}

void DistinctTable::InsertBatch(std::span<const int64_t> keys,
                                std::span<const uint8_t> valid,
                                std::span<const uint32_t> hashes) {
  // For a single interned operand the pool already holds the distinct set.
  if (pool_only_ || hashes.empty()) return;
  if (numbers_only_) return AddNumbers(keys);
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
  if (numbers_only_) {
    const size_t need = size() + rows;
    if (numbers_ && need <= numbers_->room()) return 0;
    // The old list is there until the numbers are in the new one.
    return NumberLookup::BytesFor(NextRoom(need)) - (numbers_ ? numbers_->bytes() : 0) + NextRoom(need) * sizeof(int64_t);
  }
  ArrayGrowth arrays;
  uint64_t bytes = swiss_ ? swiss_->GrowthBytes(rows) : 0;
  arrays.Add(keys_, rows * width_, tight);
  if (!valid_.empty()) {
    arrays.Add(valid_, rows * width_, tight);
  } else {
    // The first missing key makes this array as long as that of the keys, which can grow with the same rows.
    const size_t need = keys_.size() + rows * width_, room = keys_.capacity();
    bytes += need <= room ? room : tight ? std::max(need, keys_.size() + keys_.size() / 8) : 3 * std::max(need, room);
  }
  return bytes + arrays.more + arrays.moved;
}

void DistinctTable::ReserveMore(size_t rows) {
  if (pool_only_ || numbers_only_) return;
  const size_t need = size() + rows;
  if (need * width_ <= keys_.capacity()) return;
  const size_t next = std::max(need, size() + size() / 8) * width_;
  keys_.reserve(next);
  if (!valid_.empty()) valid_.reserve(next);
}

void DistinctTable::MergeFrom(const DistinctTable& other, size_t begin, size_t count) {
  const size_t total = begin + count;
  if (pool_only_) {
    std::array<std::string_view, 256> texts;
    std::array<uint64_t, 256> hashes;
    while (begin < total) {
      const size_t n = std::min(texts.size(), total - begin);
      for (size_t i = 0; i < n; ++i, ++begin) texts[i] = other.strings_.Get(begin), hashes[i] = other.strings_.HashOf(begin);
      strings_.InternAll(std::span(texts).first(n), std::span(hashes).first(n));
    }
    return;
  }
  if (numbers_only_) return AddNumbers(other.keys().subspan(begin, count));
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
size_t EncodeKey(const DistinctState::SpillSource& source, size_t row, uint8_t width, std::byte* destination) {
  KeyRecord rec{destination, width};
  if (width == 8) rec.Put(uint64_t{0});
  else rec.Put(uint32_t{0});
  const auto& tuples = source.tuples;
  for (size_t c = 0; c < tuples.width(); ++c) {
    if (source.texts) {
      rec.Put(uint8_t{1});
      rec.PutText(source.texts[row].View());
      continue;
    }
    const int64_t lane = tuples.LaneAt(row, c);
    if (!tuples.ValidAt(row, c)) {
      rec.Put(uint8_t{0});
    } else if (InternedGroupKey(tuples.types[c])) {
      rec.Put(uint8_t{1});
      rec.PutText(tuples.strings->Get(lane));
    } else if (std::in_range<int32_t>(lane)) {
      rec.Put(uint8_t{1});
      rec.Put(static_cast<int32_t>(lane));
    } else {
      rec.Put(uint8_t{2});
      rec.Put(lane);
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
                    const Schema& schema, const DistinctState::SpillSource* source, size_t& offset,
                    size_t max_rows, size_t max_bytes, Next next) {
  const auto width = schema.fields.front().type.offset_width();
  auto frame = [&]<class Offset>() {
    std::pmr::vector<Offset> offsets(1, 0, resource);
    MutableBuffer data;
    do {
      const size_t first = offset;
      const size_t start = offsets.back();
      while (offset < source->rows && offsets.size() <= max_rows) {
        const size_t bytes = EncodeKey(*source, offset, width, nullptr);
        const size_t used = offsets.back();
        if (used && bytes > max_bytes - used) break;
        if (bytes > std::numeric_limits<Offset>::max() - used)
          throw EngineError(ErrorCode::ResourceLimit, "distinct spill record exceeds binary offset range");
        offsets.push_back(static_cast<Offset>(used + bytes));
        ++offset;
        if (used + bytes >= max_bytes) break;
      }
      const size_t end = offsets.back();
      const bool full = offset < source->rows || offsets.size() > max_rows || end >= max_bytes;
      if (!start) {
        const size_t capacity = full || std::is_null_pointer_v<Next> ? end : max_bytes;
        data = MutableBuffer::Allocate(budget, capacity);
      }
      for (size_t row = first, pos = start; row < offset; ++row)
        pos += EncodeKey(*source, row, width, data.data() + pos);
      if (full) break;
      if constexpr (std::is_null_pointer_v<Next>) break;
      else source = next();
    } while (source);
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
  const DistinctState::SpillSource all{From(0), nullptr, size()};
  return BuildKeyFrame(budget, resource_, frame_schema, &all, offset, max_rows, max_bytes, nullptr);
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
  numbers_.reset();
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
void AddDistinctValuesTo(const DistinctTuples& tuples, std::span<const DistinctReduction> reductions, size_t count, const Target& target) {
  const Type type = tuples.types.back();
  const auto lane_at = [&](size_t i) { return tuples.LaneAt(i, tuples.width() - 1); };
  const bool interned = InternedGroupKey(type);
  const auto value = [&](size_t i) -> Int128 {
    const int64_t lane = lane_at(i);
    if (interned) {
      Int128 wide;
      std::memcpy(&wide, tuples.strings->Get(lane).data(), sizeof(wide));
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

void AddDistinctValues(const DistinctTuples& tuples, std::span<const DistinctReduction> reductions,
                       std::span<Accumulator> accumulators, std::span<DecimalSum> decimals, size_t count) {
  struct Scalar {
    std::span<const DistinctReduction> reductions;
    std::span<Accumulator> accumulators;
    std::span<DecimalSum> decimals;
    Accumulator& accumulator(size_t, size_t j) const { return accumulators[reductions[j].slot]; }
    DecimalSum& decimal(size_t, size_t j) const { return decimals[reductions[j].slot]; }
  };
  for (const auto& reduction : reductions)
    if (reduction.reduction->op == Op::Count) accumulators[reduction.slot].count += count;
  AddDistinctValuesTo(tuples, reductions, count, Scalar{reductions, accumulators, decimals});
}

struct SummaryOfTuples {
  GroupDistinctSummary& out;
  const size_t stride = out.reductions.size();
  const bool sums = std::ranges::any_of(out.reductions, [](const auto& r) { return r.reduction->op != Op::Count; });
  const bool wide = std::ranges::any_of(out.reductions, [](const auto& r) { return WideAggregate(*r.reduction); });
  struct ByGroup {
    GroupDistinctSummary& summary;
    const uint32_t* ids;
    size_t stride;
    Accumulator& accumulator(size_t i, size_t j) const { return summary.accumulators[ids[i] * stride + j]; }
    DecimalSum& decimal(size_t i, size_t j) const { return summary.decimals[ids[i] * stride + j]; }
  };
  void Add(const DistinctTuples& tuples, const uint32_t* ids, size_t count) {
    for (size_t r = 0; r < count; ++r) ++out.counts[ids[r]];
    if (!sums) return;
    out.accumulators.resize(CheckedSize(out.counts.size(), stride));
    if (wide) out.decimals.resize(out.accumulators.size());
    AddDistinctValuesTo(tuples, out.reductions, count, ByGroup{out, ids, stride});
  }
};

void SummarizeTuples(std::pmr::memory_resource* resource, const DistinctTuples& all, GroupDistinctSummary& out, size_t count);

void SummarizeDistinctTable(std::pmr::memory_resource* resource, DistinctTable& table,
                            GroupDistinctSummary& out, size_t begin, size_t count) {
  const size_t K = table.group_key_count();
  const size_t total = begin + count;
  const auto types = table.tuple_types();
  const auto src_keys = table.keys();
  std::array<uint32_t, SwissTable::kMiniBatchLength> ids;
  SummaryOfTuples summary{out};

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
      summary.Add(table.From(begin), ids.data(), cnt);
    }
    if (total == table.size()) out.strings = table.TakeStrings();
    return;
  }
  SummarizeTuples(resource, table.From(begin), out, count);
}

void SummarizeTuples(std::pmr::memory_resource* resource, const DistinctTuples& all, GroupDistinctSummary& out, size_t count) {
  const size_t K = all.width() - 1;
  std::array<uint32_t, SwissTable::kMiniBatchLength> ids;
  SummaryOfTuples summary{out};

  if (!out.lookup) out.lookup.emplace(resource);
  auto& [swiss, temp, kbuf, vbuf, hbuf] = *out.lookup;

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

  for (size_t begin = 0; begin < count; begin += SwissTable::kMiniBatchLength) {
    const size_t cnt = std::min<size_t>(SwissTable::kMiniBatchLength, count - begin);
    auto tuples = all;
    tuples.lanes += begin * all.width();
    if (tuples.valid) tuples.valid += begin * all.width();
    kbuf.resize(cnt * K);
    vbuf.resize(cnt * K);
    hbuf.resize(cnt);
    for (size_t r = 0; r < cnt; ++r) {
      const size_t dbase = r * K;
      uint64_t h = 0;
      for (size_t c = 0; c < K; ++c) {
        const bool present = tuples.ValidAt(r, c);
        vbuf[dbase + c] = present;
        uint64_t lane = 0x9e3779b97f4a7c15ULL;
        if (!present) {
          kbuf[dbase + c] = 0;
        } else if (InternedGroupKey(tuples.types[c])) {
          const int64_t sid = tuples.LaneAt(r, c);
          // Reuse the pool's hash without initializing a remap for every
          // string in the set, including strings that are only operands.
          lane = tuples.strings->HashOf(sid);
          kbuf[dbase + c] = out.strings.Intern(tuples.strings->Get(sid), lane);
        } else {
          const int64_t v = tuples.LaneAt(r, c);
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
    summary.Add(tuples, ids.data(), cnt);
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
    AddDistinctValues(table.From(next), reductions, accumulators, decimals, count);
  }
  next += count;
  if (next < table.size()) return false;
  if (summary) summary->lookup.reset();
  next = 0;
  return true;
}

// --- DistinctState ---

double ExpectedDifferent(double different, double read, double all) {
  all = std::max(all, read);
  const auto share = different / read;
  if (share >= 1) return all * share;
  // Solves (1 - exp(-x)) / x = share, where x is `read` divided by the number of values. The left side falls from one to zero.
  double low = 0, high = 1 / share;
  for (int step = 0; step < 50; ++step) {
    const auto x = (low + high) / 2;
    (x > 0 && -std::expm1(-x) / x > share ? low : high) = x;
  }
  const auto values = read / high;
  return -values * std::expm1(-all / values);
}

std::atomic<size_t>& DistinctState::SmallSetRows() {
  static std::atomic<size_t> rows{8192};
  return rows;
}

std::atomic<uint64_t>& DistinctState::RowsLeftOut() {
  static std::atomic<uint64_t> rows{0};
  return rows;
}

DistinctState::~DistinctState() {
  uint64_t rows = 0;
  for (const auto& w : workers_) for (const auto& own : w.ops) rows += own.left_out;
  if (rows) RowsLeftOut().fetch_add(rows, std::memory_order_relaxed);
}

std::atomic<uint64_t>& DistinctState::OwnTextBytes() {
  static std::atomic<uint64_t> bytes{16 << 20};
  return bytes;
}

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
    if (!key_count_ && op.layout.val_kind == LaneKind::Text) op.layout.kind = DistinctParts::Kind::Text;
    else if (!key_count_ && op.layout.val_kind == LaneKind::Fixed64) op.layout.kind = DistinctParts::Kind::Number;
    else if (key_count_ == 1 && all_fixed_keys && op.layout.val_kind == LaneKind::Fixed64) op.layout.kind = DistinctParts::Kind::Pair;
  }

  for (size_t w = 0; w < contexts_; ++w) {
    auto& ws = workers_.emplace_back(table_resource_);
    for (size_t d = 0; d < operands_.size(); ++d) {
      ws.ops.emplace_back(table_resource_);
    }
  }
}

std::pair<size_t, size_t> DistinctState::ChooseParts(size_t contexts, std::optional<DistinctParts::Kind> kind, size_t row_bytes,
                                                     uint64_t expected_rows, size_t cache_bytes, uint64_t headroom) {
  const size_t usual_p = std::clamp<size_t>(std::bit_ceil(contexts * 4), 16, 128);
  // The more partitions, the more likely the rows of each fit into a cache.
  const size_t max_p = kind ? std::max(usual_p, PartitionsThatFit(expected_rows, *kind, cache_bytes)) : usual_p;
  for (size_t p = max_p; p >= 16; p >>= 1) {
    for (size_t chunk : {size_t{256}, size_t{128}, size_t{64}}) {
      // A block that is not full yet keeps its texts too, and every context has one for each partition.
      if (chunk == 256 && kind == DistinctParts::Kind::Text) continue;
      const uint64_t staging = static_cast<uint64_t>(contexts) * p * chunk * row_bytes;
      const uint64_t per_part = static_cast<uint64_t>(p) * (24ULL << 10);
      // More than usual are only for speed, so these and the rows that wait in them may take just a small share of the memory.
      const uint64_t waiting = static_cast<uint64_t>(p) * kPassRows * row_bytes;
      if (headroom >= (p > usual_p ? (staging + per_part + waiting) * 32 : (staging + per_part) * 3)) return {p, chunk};
    }
  }
  return {0, 0};
}

void DistinctState::TryActivatePartitioned(size_t d, uint64_t expected_rows) {
  auto& op = operands_[d];
  if (op.partitioned.load(std::memory_order_acquire) || contexts_ < 2) return;
  const size_t row_bytes = op.layout.kind ? DistinctParts::RowBytes(*op.layout.kind) : op.layout.row_stride;
  std::lock_guard guard(op.init_mu);
  if (op.partitioned.load(std::memory_order_relaxed)) return;

  uint64_t headroom = 0;
  {
    const auto& bstate = *budget_->state();
    std::lock_guard bguard(bstate.ledger->mutex);
    headroom = bstate.Room();
  }
  const auto [chosen_p, chosen_chunk] = ChooseParts(contexts_, op.layout.kind, row_bytes, expected_rows, cache_bytes_, headroom / operands_.size());
  if (!chosen_p) return;

  if (op.layout.kind) {
    op.parts.emplace(table_resource_, budget_, *op.layout.kind, key_count_ && plan_.keys[0]->nullable, contexts_, chosen_p, chosen_chunk, partition_threshold_ / 2);
    if (asks_) op.parts->AskForRoom(&*room_);
    op.partitioned.store(true, std::memory_order_release);
    return;
  }
  op.num_partitions = chosen_p;
  op.part_shift = 64 - static_cast<unsigned>(std::countr_zero(chosen_p));
  op.chunk_rows = chosen_chunk;
  op.max_queued_bytes = std::clamp<size_t>(headroom / 8, 256ULL << 10, 32ULL << 20);
  op.max_recycled_chunks = std::clamp<size_t>(
      op.max_queued_bytes / std::max<size_t>(1, chosen_p * chosen_chunk * op.layout.row_stride * 2),
      1, kMaxRecycledChunks);
  for (size_t p = 0; p < chosen_p; ++p) {
    auto& part = op.partitions.emplace_back(table_resource_);
    part.queue.reserve(op.max_recycled_chunks);
    part.drain_chunks.reserve(op.max_recycled_chunks);
    part.free_chunks.reserve(op.max_recycled_chunks);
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
  if (allow_drain && (p_rows >= kPassRows || total_q >= op.max_queued_bytes)) {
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
  if (op.parts) {
    if (!wo.local_flushed && wo.local && !wo.local->empty()) {
      const auto& set = *wo.local;
      const size_t end = at_eof ? std::min(set.size(), ws.eof_row + DistinctReducer::kStepRows) : set.size();
      while (ws.eof_row < end) {
        const size_t begin = ws.eof_row, rows = std::min(kTileRows, end - begin);
        ws.eof_row += rows;
        if (*op.layout.kind == DistinctParts::Kind::Number) {
          op.parts->AddNumbers(worker, set.keys().subspan(begin, rows));
          continue;
        }
        ws.keys.clear(), ws.values.clear(), ws.without_key.clear(), ws.texts.clear();
        if (*op.layout.kind == DistinctParts::Kind::Text) {
          ws.tile_h64.resize(std::max(ws.tile_h64.size(), rows));
          for (size_t r = 0; r < rows; ++r) {
            ws.texts.push_back(set.strings().Get(begin + r));
            ws.tile_h64[r] = set.strings().HashOf(begin + r);
          }
          op.parts->AddTexts(worker, ws.texts, std::span(ws.tile_h64).first(rows));
          continue;
        }
        const auto tuples = set.From(begin);
        for (size_t r = 0; r < rows; ++r) {
          if (tuples.ValidAt(r, 0)) ws.keys.push_back(tuples.LaneAt(r, 0)), ws.values.push_back(tuples.LaneAt(r, 1));
          else ws.without_key.push_back(tuples.LaneAt(r, 1));
        }
        op.parts->AddPairs(worker, ws.keys, ws.values);
        op.parts->AddWithoutKey(worker, ws.without_key);
      }
      if (ws.eof_row < set.size()) return false;
    }
    ws.eof_row = 0;
    wo.local.reset();
    wo.local_flushed = true;
    return true;
  }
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
    std::memcpy(dst, &h32, sizeof(h32));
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

void ReadLanes(const Type& type, const Vector& values, size_t count, Selection selection, int64_t* out) {
  const auto read = [&](auto get) {
    if (selection) for (size_t r = 0; r < count; ++r) out[r] = get((*selection)[r]);
    else for (size_t r = 0; r < count; ++r) out[r] = get(r);
  };
  if (type == Type::Float64 && values.kind == Vector::Integers) {
    VisitInt64(values, [&](auto get) { read([&](uint64_t row) { return FloatKey(std::bit_cast<double>(get(row))); }); });
  } else if (type == Type::Float32) {
    read([&](uint64_t row) { return FloatKey(Float32Value(ReadLane(values, row))); });
  } else if (type.is_floating()) {
    read([&](uint64_t row) { return FloatKey(FloatValue(ReadLane(values, row), type)); });
  } else if (type.id() != TypeId::Decimal128 && (values.kind == Vector::Integers || values.kind == Vector::Integers32)) {
    VisitValues(values, read);
  } else {
    read([&](uint64_t row) { return IsValid(values, row) ? Lane64(ReadLane(values, row), type) : 0; });
  }
}

std::span<const uint32_t> DistinctState::RowsWithoutValue(size_t worker, std::span<const Column> input, uint64_t begin, uint64_t count,
                                                          Selection selection) {
  const auto& value = *operands_[0].layout.expr;
  if (!value.nullable || !input[value.column].validity.size()) return {};
  const auto* const valid = reinterpret_cast<const uint8_t*>(input[value.column].validity.data());
  const auto first = input[value.column].offset + begin;
  auto& rows = workers_[worker].without_value;
  rows.clear();
  const auto visit = [&](uint32_t row) { if (!bits::GetBit(valid, first + row)) rows.push_back(row); };
  if (selection) std::ranges::for_each(*selection, visit);
  else for (uint32_t row = 0; row < count; ++row) visit(row);
  return rows;
}

// The entries of a dictionary whose numbers are new to this context.
size_t DistinctState::TakeEntries(WorkerState& w, WorkerOperandState& wo, const Column& column, const Column& texts, uint64_t begin,
                                  size_t count, Selection selection) {
  const auto& entries = *column.children;
  if (const auto id = entries.dictionary_identity->id; wo.dictionary != id) {
    wo.seen_entries.assign(entries.length, 0);
    wo.dictionary = id;
  }
  const auto* const numbers = column.values.data();
  auto* const seen = wo.seen_entries.data();
  std::array<uint32_t, kTileRows> found;
  size_t taken = 0;
  const auto take = [&](auto valid) {
    for (size_t r = 0; r < count; ++r) {
      const uint64_t row = column.offset + begin + (selection ? (*selection)[r] : r);
      if (!valid(row)) continue;
      uint32_t entry;
      std::memcpy(&entry, numbers + row * sizeof(entry), sizeof(entry));
      found[taken] = entry;
      taken += !seen[entry];
      seen[entry] = 1;
    }
  };
  if (column.validity.size()) take([valid = reinterpret_cast<const uint8_t*>(column.validity.data())](uint64_t row) { return bits::GetBit(valid, row); });
  else take([](uint64_t) { return true; });
  const auto* const bytes = reinterpret_cast<const char*>(texts.values.data());
  for (size_t i = 0; i < taken; ++i) {
    const auto from = StringOffset(texts, found[i]), to = StringOffset(texts, found[i] + uint64_t{1});
    w.texts[i] = {bytes + from, static_cast<size_t>(to - from)};
    w.tile_h64[i] = HashText(w.texts[i]);
  }
  return taken;
}

namespace {
// Lists the rows with a text that is not in `known`. Reads the buffer 16 bytes at a time, but never behind its end. As FindShortTexts.
template <class Offset, bool nullable, bool chosen>
size_t ListUnknownTexts(const ShortTexts& known, const Column& column, uint64_t from, size_t rows, Selection selection, uint32_t* rest, size_t& present) {
  const auto* const bytes = reinterpret_cast<const char*>(column.values.data());
  const auto* const offsets = column.offsets.data() + (column.offset + from) * sizeof(Offset);
  const auto* const bitmap = reinterpret_cast<const uint8_t*>(column.validity.data());
  const auto readable = static_cast<int64_t>(column.values.size()) - static_cast<int64_t>(ShortText::kMost);
  size_t left = 0;
  for (size_t i = 0; i < rows; ++i) {
    const uint32_t row = chosen ? (*selection)[i] : static_cast<uint32_t>(i);
    std::array<Offset, 2> ends;
    std::memcpy(&ends, offsets + row * sizeof(Offset), sizeof(ends));
    const auto size = static_cast<size_t>(ends[1] - ends[0]);
    const bool valid = !nullable || bits::GetBit(bitmap, column.offset + from + row);
    bool found = false;
    if (size <= ShortText::kMost) [[likely]] {
      const auto text = ends[0] <= readable ? ShortText::ReadAll(bytes + ends[0], size)
                                            : ShortText::Read(size ? std::string_view(bytes + ends[0], size) : std::string_view());
      found = known.Find(text, size);
    }
    present += valid;
    rest[left] = row;
    left += valid && !found;
  }
  return left;
}
}  // namespace

Selection DistinctState::WithoutKnownTexts(WorkerState& w, WorkerOperandState& own, const Column& column, uint64_t from, size_t rows, Selection selection, size_t& present) const {
  auto& known = own.short_texts;
  const auto fits = [&](size_t places) { return ShortTexts::Bytes(places) <= budget_->state()->Room() / contexts_ / 64; };
  if (rows < 256 || Dictionary(column) || known.Rests()) return {};
  if (!known.places()) {
    if (!fits(ShortTexts::kPlaces)) return {};
    known.Make(ShortTexts::kPlaces);
  }
  w.unknown.resize(kTileRows);
  const auto list = [&]<class Offset>() {
    const auto of = [&]<bool nullable>() {
      return selection ? ListUnknownTexts<Offset, nullable, true>(known, column, from, rows, selection, w.unknown.data(), present)
                       : ListUnknownTexts<Offset, nullable, false>(known, column, from, rows, selection, w.unknown.data(), present);
    };
    return column.validity.size() ? of.template operator()<true>() : of.template operator()<false>();
  };
  const auto left = column.offset_width == 8 ? list.template operator()<int64_t>() : list.template operator()<int32_t>();
  const auto found = present - left;
  own.left_out += found;
  // Some hundred texts already push each other out of the small table. Each row that is not found there costs as much as ten others.
  const bool collide = known.places() == ShortTexts::kPlaces && ++own.looks > 16 && 2 * found >= present && 16 * left > present;
  if ((collide || (2 * found < present && known.WantsMore(present, found))) && fits(ShortTexts::kMostPlaces)) known.Make(ShortTexts::kMostPlaces);
  else known.Judge(present, found);
  return std::span<const uint32_t>(w.unknown).first(left);
}

template <class Get>
size_t DistinctState::TakeTexts(WorkerState& w, size_t count, Selection selection, Get get) {
  // A table for the tile. A frequent text would otherwise fill the blocks of one partition.
  std::array<uint16_t, kTileRows> seen{};
  std::string_view last;
  size_t taken = 0;
  for (size_t r = 0; r < count; ++r) {
    const StringValue text = get(selection ? (*selection)[r] : r);
    if (!text || (taken && *text == last)) continue;
    last = *text;
    const uint64_t hash = HashText(*text);
    auto& slot = seen[hash % seen.size()];
    if (slot && w.tile_h64[slot - 1] == hash && w.texts[slot - 1] == *text) continue;
    w.texts[taken] = *text;
    w.tile_h64[taken] = hash;
    slot = static_cast<uint16_t>(++taken);
  }
  return taken;
}

// Equal rows often follow one another, so all of these leave out a row that equals the one before.
void DistinctState::IngestPlain(size_t worker, size_t d, KernelScratch& scratch, std::span<const Column> input, uint64_t begin,
                                uint64_t count, Selection selection) {
  auto& w = workers_[worker];
  const auto& op = operands_[d];
  const auto& value = *op.layout.expr;
  const size_t total = selection ? selection->size() : static_cast<size_t>(count);
  for (size_t tile = 0; tile < total; tile += kTileRows) {
    const size_t rows = std::min(kTileRows, total - tile);
    const uint64_t from = selection ? begin : begin + tile, slice = selection ? count : rows;
    const Selection chosen = selection ? Selection(selection->subspan(tile, rows)) : Selection();
    // This uses the same arrays as the tile, so it comes first. If another context makes partitions now, the tile still goes into the
    // table of this one.
    const bool parts = op.partitioned.load(std::memory_order_acquire);
    if (parts && !w.ops[d].local_flushed) FlushWorkerLocalToPartitions(worker, d);
    scratch.next = 0;  // What the key and the value are in stays there until both are read.
    const auto evaluate = [&](const BoundExpr& expr) {
      if (expr.op == Op::Column) return ColumnVector(expr.type, input[expr.column], from);
      const auto out = Evaluate(scratch, expr, input, from, slice, chosen);
      if (const auto error = FirstError(out, {}, slice, chosen, false)) ThrowFailure(scratch, expr, input, from, slice, *error);
      return out;
    };
    size_t taken = 0, passed = 0;
    w.without_key.clear();
    // The first tiles, and then one of 64, tell how many rows have a value. Long texts can fill the memory after some hundred rows, and what is
    // wrong in this number looks like values that repeat.
    const auto count_values = [&](const auto& valid) {
      auto& own = w.ops[d];
      if (own.tiles++ % 64 && own.counted_rows >= 4096) return;
      own.counted_rows += rows;
      for (size_t r = 0; r < rows; ++r) own.counted_values += bool(valid(chosen ? (*chosen)[r] : r));
    };
    if (*op.layout.kind == DistinctParts::Kind::Text) {
      w.texts.resize(kTileRows);
      w.tile_h64.resize(std::max(w.tile_h64.size(), kTileRows));
      const auto* entries = value.op == Op::Column ? Dictionary(input[value.column]) : nullptr;
      // Each context remembers for each count which entries it has seen. The dictionary of an application can have far more of them than there are
      // rows, and a query can have many counts.
      if (value.op == Op::Column) count_values([&, &column = input[value.column]](uint64_t row) { return !column.validity.size() || bits::GetBit(reinterpret_cast<const uint8_t*>(column.validity.data()), column.offset + from + row); });
      if (entries && input[value.column].children->length <= budget_->state()->limit / contexts_ / 16 / std::max<size_t>(4, operands_.size())) {
        taken = TakeEntries(w, w.ops[d], input[value.column], *entries, from, rows, chosen);
      } else if (value.op == Op::Column) {
        auto& known = w.ops[d].short_texts;
        const auto unknown = WithoutKnownTexts(w, w.ops[d], input[value.column], from, rows, chosen, passed);
        taken = TakeTexts(w, unknown ? unknown->size() : rows, unknown ? unknown : chosen, [&, texts = StringColumnView(input[value.column])](uint64_t row) { return texts.Get(from + row); });
        // All of these are in a set or on their way to one after this tile, also if that goes to disk.
        if (unknown)
          for (const auto text : std::span(w.texts).first(taken)) if (text.size() <= ShortText::kMost) known.Add(ShortText::Read(text), text.size(), 0);
        if (unknown) w.ops[d].local_rows += passed - taken;  // They tell NextLook how often texts come again.
      } else {
        const auto texts = evaluate(value);
        count_values([&](uint64_t row) { return IsValid(texts, row); });
        taken = TakeTexts(w, rows, chosen, [&](uint64_t row) { return IsValid(texts, row) ? ReadString(texts, row) : StringValue(); });
      }
    } else {
      w.values.resize(kTileRows);
      const auto values = evaluate(value);
      count_values([&](uint64_t row) { return IsValid(values, row); });
      ReadLanes(value.type, values, rows, chosen, w.values.data());
      const auto row_at = [&](size_t r) { return chosen ? (*chosen)[r] : r; };
      if (*op.layout.kind == DistinctParts::Kind::Number) {
        auto* const numbers = w.values.data();
        int64_t last = 0;
        VisitValidity(values, [&](auto valid) {
          for (size_t r = 0; r < rows; ++r) {
            if (!valid(row_at(r))) continue;
            const int64_t number = numbers[r];
            numbers[taken] = number;
            taken += !taken | (number != last);
            last = number;
          }
        });
      } else {
        w.keys.resize(kTileRows);
        const auto& key = *plan_.keys[0];
        const auto keys = evaluate(key);
        ReadLanes(key.type, keys, rows, chosen, w.keys.data());
        auto *const key_lanes = w.keys.data(), *const value_lanes = w.values.data();
        int64_t last_key = 0, last_value = 0;
        VisitValidity(keys, [&](auto key_valid) {
          VisitValidity(values, [&](auto valid) {
            for (size_t r = 0; r < rows; ++r) {
              const uint64_t row = row_at(r);
              if (!valid(row)) continue;
              const int64_t k = key_lanes[r], v = value_lanes[r];
              if (!key_valid(row)) {
                if (w.without_key.empty() || w.without_key.back() != v) w.without_key.push_back(v);
                continue;
              }
              key_lanes[taken] = k;
              value_lanes[taken] = v;
              taken += !taken | (k != last_key) | (v != last_value);
              last_key = k;
              last_value = v;
            }
          });
        });
      }
    }
    if (taken || !w.without_key.empty()) AddPlain(worker, d, parts, taken, double(tile + rows) / double(total));
  }
}

// Adds what IngestPlain has taken from a tile.
void DistinctState::AddPlain(size_t worker, size_t d, bool parts, size_t taken, double seen) {
  auto& w = workers_[worker];
  auto& wo = w.ops[d];
  auto& op = operands_[d];
  const auto kind = *op.layout.kind;
  if (!HasRows()) has_rows_.store(true, std::memory_order_relaxed);
  for (size_t i = 0; kind == DistinctParts::Kind::Text && i < taken; ++i)
    if (w.texts[i].size() > max_row_text_) throw EngineError(ErrorCode::ResourceLimit, "distinct row text exceeds 4 GiB");
  if (parts) {
    if (kind == DistinctParts::Kind::Number) {
      op.parts->AddNumbers(worker, std::span(w.values).first(taken));
    } else if (kind == DistinctParts::Kind::Text) {
      op.parts->AddTexts(worker, std::span(w.texts).first(taken), std::span(w.tile_h64).first(taken));
    } else {
      op.parts->AddPairs(worker, std::span(w.keys).first(taken), std::span(w.values).first(taken));
      op.parts->AddWithoutKey(worker, w.without_key);
    }
    return;
  }
  if (!wo.local) wo.local.emplace(table_resource_, op.layout.tuple_types, key_count_);
  auto& set = *wo.local;
  if (kind == DistinctParts::Kind::Number) {
    set.AddNumbers(std::span(w.values).first(taken));
  } else if (kind == DistinctParts::Kind::Text) {
    set.InternKeys(std::span(w.texts).first(taken), std::span(w.tile_h64).first(taken));
  } else {
    const auto insert = [&](size_t rows, bool valid, auto key_at, const int64_t* values) {
      w.local_kbuf.resize(2 * rows);
      w.local_hbuf.resize(rows);
      w.local_vbuf.assign(2 * rows, 1);
      for (size_t i = 0; i < rows; ++i) {
        const int64_t key = key_at(i), value = values[i];
        w.local_kbuf[2 * i] = key;
        w.local_kbuf[2 * i + 1] = value;
        if (!valid) w.local_vbuf[2 * i] = 0;
        const auto hash = DistinctStepHash(DistinctStepHash(0, DistinctNumericLaneHash(key, valid)), DistinctNumericLaneHash(value, true));
        w.local_hbuf[i] = static_cast<uint32_t>(MixDistinctHash64(hash));
      }
      set.InsertBatch(w.local_kbuf, w.local_vbuf, w.local_hbuf);
    };
    insert(taken, true, [&](size_t i) { return w.keys[i]; }, w.values.data());
    insert(w.without_key.size(), false, [](size_t) { return int64_t{0}; }, w.without_key.data());
  }
  wo.local_rows += taken + w.without_key.size();
  TryActivate(worker, d, seen);
}

void DistinctState::TryActivate(size_t worker, size_t d, double seen) {
  auto& w = workers_[worker];
  auto& wo = w.ops[d];
  if (contexts_ < 2 || wo.local->size() <= std::max(partition_threshold_, wo.next_look)) return;
  // Of the last rows, what comes later does not count yet.
  const double read = double(w.rows_read) - double(w.last_read) * (1 - seen);
  const double expected = double(input_rows_) * std::min(1.0, double(wo.local_rows) / read);
  if (operands_[d].layout.kind == DistinctParts::Kind::Text && (wo.next_look = NextLook(*wo.local, double(wo.local_rows), input_rows_ ? expected : std::numeric_limits<double>::infinity()))) return;
  TryActivatePartitioned(d, uint64_t(std::min(expected, double(4 * kManyValues))));
}

size_t DistinctState::NextLook(const DistinctTable& set, double rows, double expected_rows) const {
  const double size = double(set.size()), different = ExpectedDifferent(size, rows, std::numeric_limits<double>::infinity());
  const double text_bytes = double(set.strings().bytes()) / size + 32, each = expected_rows / double(contexts_);
  const double most = double(std::min(OwnTextBytes().load(std::memory_order_relaxed), budget_->state()->limit.load(std::memory_order_relaxed) / contexts_ / 8));
  if (different * text_bytes <= most && each >= 4 * different) return 2 * set.size();
  // Values that come in turn show no repeat before all of them have come. To wait for that costs little if all turn out to be different, as long
  // as it is only an eighth of the rows. Values in any other order would have shown some by now.
  const double later = std::min(each / 8, most / text_bytes);
  return rows - size < rows / 512 && size < later ? static_cast<size_t>(std::min(2 * size, later)) : 0;
}

void DistinctState::DivideTexts() {
  if (contexts_ < 4) return;  // Two are as fast if one of them does it.
  for (size_t d = 0; d < operands_.size(); ++d) {
    if (operands_[d].layout.kind != DistinctParts::Kind::Text || operands_[d].partitioned.load(std::memory_order_relaxed)) continue;
    uint64_t rows = 0, most = 0, bytes = 0;
    for (const auto& w : workers_) {
      const auto& own = w.ops[d].local;
      if (!own) continue;
      rows += own->size();
      most = std::max<uint64_t>(most, own->size());
      bytes += own->strings().bytes();
    }
    if (rows - most >= 2 * partition_threshold_ && bytes <= budget_->state()->Room() / 4) TryActivatePartitioned(d, rows);
  }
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
  size_t plain = 0;
  for (size_t d = 0; d < D; ++d) {
    if (!operands_[d].layout.kind) continue;
    IngestPlain(worker, d, scratch, input, begin, count, selection);
    ++plain;
  }
  if (plain == D) return;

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

  for (size_t tile_start = 0; tile_start < total_rows; tile_start += kTileRows) {
    const size_t n = std::min(kTileRows, total_rows - tile_start);
    const uint64_t eval_begin = selection ? begin : begin + tile_start;
    const uint64_t eval_count = selection ? count : n;
    Selection tile_sel;
    if (selection) tile_sel = selection->subspan(tile_start, n);
    auto row_at = [&](size_t r) -> uint64_t { return tile_sel ? (*tile_sel)[r] : r; };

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
      if (op.layout.kind) continue;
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
        TryActivate(worker, d, double(tile_start + n) / double(total_rows));
        continue;
      }

      // Tier 2: Partitioned SwissTable.
      if (!wo.local_flushed || wo.staging.empty()) FlushWorkerLocalToPartitions(worker, d);

      const size_t stride = op.layout.row_stride;
      const unsigned shift = op.part_shift;

      if (!op.layout.has_text) {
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
          std::memcpy(dst, &w.tile_h32[r], sizeof(uint32_t));
          std::memset(dst + 4, 0, op.layout.valid_bytes);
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

  kbuf.resize(n * width);
  vbuf.resize(n * width);
  hbuf.resize(n);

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

uint64_t DistinctState::FreeBytes() const { return budget_->state()->Room(); }

std::optional<GrowthRoom::Taken> DistinctState::MakeRoom(size_t d, size_t p, size_t rows) {
  auto& op = operands_[d];
  auto& table = op.partitions[p].table;
  if (!table) table.emplace(table_resource_, op.layout.tuple_types, key_count_);
  const auto free = FreeBytes();
  table->ShareMemory(free, op.num_partitions);
  const bool tight = room_ && GrowsTight(op, *table, free);
  const auto bytes = asks_ ? table->GrowthBytes(rows, tight) : 0;
  auto room = bytes ? room_->Take(*budget_->state(), bytes) : std::optional<GrowthRoom::Taken>(std::in_place);
  if (room && tight) table->ReserveMore(rows);
  return room;
}

uint64_t DistinctState::OwnGrowthBytes(size_t worker, size_t rows, uint64_t text_bytes) const {
  uint64_t bytes = 0, of_texts = 0, blocks = 0, least_block = UINT64_MAX;
  for (size_t d = 0; d < operands_.size(); ++d) {
    const auto& op = operands_[d];
    const auto& own = workers_[worker].ops[d];
    if (op.layout.kind == DistinctParts::Kind::Text) {
      const uint64_t has = own.local ? own.local->strings().bytes() : 0;
      const bool parts = op.partitioned.load(std::memory_order_acquire);
      const auto growth = [&](uint64_t text) -> uint64_t {
        if (parts) return op.parts->GrowthBytes(worker, rows + (own.local ? own.local->size() : 0), text + has);
        return own.local ? std::max<uint64_t>(has + own.local->size() * op.layout.row_stride, own.local->strings().GrowthBytes(rows) + own.local->strings().TextGrowthBytes(text)) : 0;
      };
      // The texts are those of all columns together. One of them gets most, and each other one can begin another block for a few. `without` can have
      // one already.
      const auto without = growth(0);
      const uint64_t block = parts ? op.parts->NextTextBlockBytes(worker, 1) : StringPool::kLastBlock;
      bytes += without;
      of_texts = std::max(of_texts, growth(text_bytes) - without);
      blocks += block;
      least_block = std::min(least_block, block);
      continue;
    }
    // If another context makes partitions, all tuples move to these first.
    const uint64_t moves = own.local ? own.local->size() * op.layout.row_stride : 0;
    if (!op.partitioned.load(std::memory_order_acquire)) {
      bytes += own.local ? std::max(moves, own.local->GrowthBytes(rows, false)) : 0;
      continue;
    }
    if (op.parts) {
      bytes += op.parts->GrowthBytes(worker, rows + (own.local ? own.local->size() : 0));
      continue;
    }
    // A chunk for each partition, and then as many as the rows fill.
    size_t missing = op.num_partitions - own.staging.size();
    for (const auto& chunk : own.staging) missing += chunk.rows.empty();
    bytes += moves + (missing * op.chunk_rows + rows) * op.layout.row_stride;
  }
  return bytes + of_texts + (blocks && text_bytes ? blocks - least_block : 0);
}

DistinctState::FinalWork DistinctState::WorkToFinish() const {
  const auto free = FreeBytes();
  FinalWork work;
  for (size_t d = 0; d < operands_.size(); ++d) {
    const auto& op = operands_[d];
    const bool texts = op.layout.kind == DistinctParts::Kind::Text;
    uint64_t own = 0, moved_text = 0;
    for (size_t i = 0; i < workers_.size(); ++i) {
      const auto& local = workers_[i].ops[d].local;
      if (!local) continue;
      own += local->size();
      if (texts && i) moved_text += local->strings().BlockBytes();
      if (op.parts) work.chunk_bytes += op.parts->GrowthBytes(i, local->size(), op.layout.kind == DistinctParts::Kind::Text ? local->strings().bytes() : 0);
      if (op.num_partitions) work.chunk_bytes += std::min(local->size(), op.num_partitions + local->size() / op.chunk_rows) * op.chunk_rows * op.layout.row_stride;
    }
    if (op.parts) {
      // Rows that are on their way to a partition can be in any of them.
      const uint64_t all = op.parts->RowCount() + own, partitions = op.parts->partitions_with_key();
      uint64_t there = 0;
      for (size_t p = 0; p < op.parts->partitions(); ++p) there += op.parts->KeptRows(p) + op.parts->WaitingRows(p);
      for (size_t p = 0; p < op.parts->partitions(); ++p) {
        const uint64_t rows = op.parts->KeptRows(p) + op.parts->WaitingRows(p) + (p < partitions ? (all - there + partitions - 1) / partitions : 0);
        // A context can get the groups of all partitions into its summary.
        if (rows) work.tasks.push_back({op.parts->LookupBytes(std::max<uint64_t>(rows, kSharedTaskRows)), all});
      }
      work.tuples += all;
      continue;
    }
    if (!op.num_partitions) {
      // The first context gets what the others have. Its own texts stay where they are.
      const auto& first = workers_[0].ops[d].local;
      const auto more = own - (first ? first->size() : 0);
      work.tuples += own;
      const auto bytes = first ? texts ? first->strings().GrowthBytes(more) : first->GrowthBytes(more, false) : DistinctTable::BytesFor(more, key_count_ + 1);
      work.tasks.push_back({bytes + moved_text, own});
      continue;
    }
    for (size_t p = 0; p < op.num_partitions; ++p) {
      const auto& part = op.partitions[p];
      uint64_t rows = part.queued_rows.load(std::memory_order_relaxed) + (own + op.num_partitions - 1) / op.num_partitions;
      for (const auto& w : workers_) if (!w.ops[d].staging.empty()) rows += w.ops[d].staging[p].count;
      work.tuples += rows + (part.table ? part.table->size() : 0);
      if (part.table) {
        work.tasks.push_back({part.table->GrowthBytes(rows, GrowsTight(op, *part.table, free)), part.table->size() + rows});
      } else if (rows) {
        rows = std::max<uint64_t>(rows, kSharedTaskRows);  // With those of the partitions after it.
        work.tasks.push_back({DistinctTable::BytesFor(rows, key_count_ + 1), rows});
      }
    }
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
      if (op.parts) op.parts->Flush(worker);
      for (size_t p = 0; p < wo.staging.size(); ++p) FlushChunkToPartition(d, wo, p, false);
      std::pmr::vector<StagedChunk>(table_resource_).swap(wo.staging);
    }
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
    if (const auto& parts = operands_[d].parts) {
      for (size_t p = 0; p < parts->partitions(); ++p) {
        const size_t rows = parts->KeptRows(p) ? SIZE_MAX : parts->WaitingRows(p);
        if (waiting < kSharedTaskRows && rows <= kSharedTaskRows - waiting && p != parts->partitions_with_key()) {
          ++final_tasks_.back().partitions;
          waiting += rows;
        } else {
          final_tasks_.push_back({d, p, 1});
          waiting = rows;
        }
      }
      continue;
    }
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

// As Merge and Reduce. But the summary goes on with the next partition of the same context, as each has a part of most groups.
bool DistinctState::FinishParts(size_t context, const FinalTask& task, std::span<Accumulator> accumulators, std::span<DecimalSum> decimals, size_t max_rows) {
  auto& op = operands_[task.operand];
  auto& cursor = workers_[context].cursor;
  auto& summary = cursor.reducer.summary;
  return op.parts->Finish(context, cursor.parts, task.partition, task.partitions, max_rows, [&](const DistinctParts::Rows& rows) {
    const DistinctTuples tuples{.types = op.layout.tuple_types, .lanes = rows.words, .without_key = rows.without_key};
    if (key_count_) {
      if (!summary) {
        summary.emplace(table_resource_, op.layout.reductions, key_count_);
        total_final_tasks_.fetch_add(1, std::memory_order_acq_rel);  // See ClaimFinalTask.
      }
      SummarizeTuples(table_resource_, tuples, *summary, rows.count);
    } else {
      // Only the number of texts can be asked for, so nothing reads those lanes.
      AddDistinctValues(tuples, op.layout.reductions, accumulators, decimals, rows.count);
    }
  });
}

// Adds some groups of the summary to those of the context.
bool DistinctState::FoldStep(size_t context, GroupState& groups, size_t max_rows) {
  auto& cursor = workers_[context].cursor;
  auto& summary = cursor.reducer.summary;
  summary->lookup.reset();
  const size_t end = cursor.offset + max_rows;
  groups.AddDistinct(*summary, cursor.offset, end);
  cursor.offset = end;
  if (end < summary->size()) return false;
  summary.reset();
  cursor.offset = 0;
  return true;
}

bool DistinctState::RunFinalStep(size_t context, GroupState* groups,
                                 std::span<Accumulator> accumulators, std::span<DecimalSum> decimals,
                                 size_t max_rows) {
  using Phase = FinalCursor::Phase;
  auto& cursor = workers_[context].cursor;
  if (workers_[context].claim == kFoldTask) return FoldStep(context, *groups, max_rows);
  const auto& task = final_tasks_[workers_[context].claim];
  auto& op = operands_[task.operand];
  if (auto& summary = cursor.reducer.summary; summary && cursor.phase != Phase::Fold && summary->reductions.data() != op.layout.reductions.data()) {
    // That of another distinct aggregate. There is no task for it any more.
    if (FoldStep(context, *groups, max_rows)) total_final_tasks_.fetch_sub(1, std::memory_order_acq_rel);
    return false;
  }
  if (op.parts) return FinishParts(context, task, accumulators, decimals, max_rows);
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
    if (!FoldStep(context, *groups, max_rows)) return false;
  }
  cursor.phase = Phase::Merge;
  return true;
}

// Each of 4,096 registers keeps the longest run of zeros among its hashes (HyperLogLog, by Flajolet and others).
uint64_t DistinctState::GroupCount(bool rough, const std::function<bool()>& stop) {
  if (group_counts_[rough]) return *group_counts_[rough];
  constexpr unsigned kBits = 12;
  constexpr size_t kRegisters = size_t{1} << kBits;
  std::vector<uint8_t> longest(kRegisters);
  const auto add = [&](int64_t key) {
    const uint64_t hash = MixDistinctHash64(static_cast<uint64_t>(key));  // HashNumber divides keys in a row too evenly.
    const auto zeros = static_cast<uint8_t>(std::countl_zero(hash << kBits | uint64_t{1} << (kBits - 1)) + 1);
    if (auto& most = longest[hash >> (64 - kBits)]; zeros > most) most = zeros;
  };
  for (const auto& w : workers_)
    if (const auto& local = w.ops[0].local)
      for (size_t i = 0; i < local->size(); ++i) add(local->KeyAt(2 * i));
  bool stopped = false;
  const size_t each = rough ? 16 : 1;
  size_t block = 0;
  if (operands_[0].parts)
    operands_[0].parts->EachRow([&](const DistinctParts::Rows& rows) {
      if (block++ % each || stopped || (stopped = stop())) return;
      for (size_t i = 0; i < rows.count; ++i) add(rows.words[2 * i]);
    });
  double sum = 0;
  size_t empty = 0;
  for (const auto most : longest) sum += std::ldexp(1.0, -most), empty += !most;
  constexpr double m = kRegisters;
  const double count = 0.7213 / (1 + 1.079 / m) * m * m / sum;
  const auto groups = static_cast<uint64_t>(count <= 2.5 * m && empty ? m * std::log(m / static_cast<double>(empty)) : count) + 1;  // One has no key.
  if (!stopped) group_counts_[rough] = groups * each;
  return groups * each;
}

namespace {
// Counts how many of some hashes are different. It takes all with the same first bits and leaves out the others, so that there are never too many.
// Equal ones are then all among them, or none is.
class DifferentHashes {
 public:
  explicit DifferentHashes(std::pmr::memory_resource* resource) : slots_(kSlots, resource), before_(kSlots, resource) {}
  void Add(uint64_t hash) {
    hash = MixDistinctHash64(hash);
    Put(hash, 1);
  }
  double Share() const { return all_ ? static_cast<double>(different_) / static_cast<double>(all_) : 1; }

 private:
  static constexpr size_t kSlots = 4096;
  struct Slot { uint64_t hash = 0, count = 0; };
  void Put(uint64_t hash, uint64_t count) {
    if (bits_ && hash >> (64 - bits_)) return;
    auto at = hash & (kSlots - 1);
    while (slots_[at].count && slots_[at].hash != hash) at = (at + 1) & (kSlots - 1);
    const bool fresh = !slots_[at].count;
    slots_[at].hash = hash;
    slots_[at].count += count;
    all_ += count;
    if (!fresh || ++different_ <= kSlots / 2) return;
    slots_.swap(before_);
    std::ranges::fill(slots_, Slot{});
    all_ = different_ = 0;
    const auto stays = [&](const Slot& slot) { return slot.count && !(slot.hash >> (64 - bits_)); };
    do ++bits_;
    while (static_cast<size_t>(std::ranges::count_if(before_, stays)) > kSlots / 2);
    for (const auto& slot : before_) if (stays(slot)) Put(slot.hash, slot.count);
  }
  std::pmr::vector<Slot> slots_, before_;
  int bits_ = 0;
  uint64_t all_ = 0, different_ = 0;
};
}  // namespace

std::optional<DistinctState::Seen> DistinctState::SeenBy(size_t d, const std::function<bool()>& stop) const {
  using Kind = DistinctParts::Kind;
  const auto& op = operands_[d];
  if (!op.layout.kind) return {};
  std::optional<DifferentHashes> hashes;
  try {
    hashes.emplace(table_resource_);
  } catch (const EngineError& error) {
    if (error.code() != ErrorCode::ResourceLimit) throw;
    return {};
  }
  const auto pair = [](bool has_key, int64_t key, int64_t value) {
    return has_key ? MixDistinctHash64(static_cast<uint64_t>(key)) * 3 + static_cast<uint64_t>(value) : MixDistinctHash64(static_cast<uint64_t>(value)) * 5;
  };
  // The first partitions are enough once they have so many rows. Until then most are in the sets of the contexts.
  constexpr uint64_t kEnough = 1 << 16, kFew = 4096;
  uint64_t rows_there = 0, tuples = op.parts ? op.parts->RowCount() : 0, rows = 0, values = 0;
  uint64_t texts = 0, text_bytes = 0;
  const auto note = [&](std::string_view text) { ++texts, text_bytes += text.size(); };
  size_t partitions = 0;
  while (op.parts && partitions < op.parts->partitions_with_key() && rows_there < kEnough) rows_there += op.parts->KeptRows(partitions) + op.parts->WaitingRows(partitions), ++partitions;
  if (op.parts && rows_there < kEnough) partitions = op.parts->partitions();
  for (const auto& w : workers_) {
    const auto& own = w.ops[d];
    rows += own.counted_rows;
    values += own.counted_values;
    if (!own.local) continue;
    const auto& local = *own.local;
    tuples += local.size();
    if (rows_there >= kFew) continue;
    const auto all = local.From(0);
    for (size_t i = 0; i < local.size(); ++i) {
      if (i % kEnough == kEnough - 1 && stop()) return {};
      if (*op.layout.kind == Kind::Text && i % 16 == 0) note(local.GetText(static_cast<int64_t>(i)));
      hashes->Add(*op.layout.kind == Kind::Text ? local.strings().HashOf(i) : *op.layout.kind == Kind::Pair ? pair(all.ValidAt(i, 0), local.KeyAt(2 * i), local.KeyAt(2 * i + 1)) : static_cast<uint64_t>(local.KeyAt(i)));
    }
  }
  bool stopped = false;
  if (op.parts)
    op.parts->EachRow(partitions, [&](const DistinctParts::Rows& some) {
      if (stopped || (stopped = stop())) return;
      if (*op.layout.kind == Kind::Text) for (size_t i = 0; i < some.count; i += 16) note(some.texts()[i].View());
      for (size_t i = 0; i < some.count; ++i)
        hashes->Add(*op.layout.kind == Kind::Text ? some.texts()[i].hash : *op.layout.kind == Kind::Pair ? pair(!some.without_key, some.words[2 * i], some.words[2 * i + 1]) : static_cast<uint64_t>(some.words[i]));
    });
  if (stopped) return {};
  Seen seen{hashes->Share() * static_cast<double>(tuples), rows && values ? static_cast<double>(values) / static_cast<double>(rows) : 1, static_cast<double>(tuples), {}};
  if (*op.layout.kind == Kind::Text) seen.text_bytes = texts ? static_cast<double>(text_bytes) / static_cast<double>(texts) : 0;
  return seen;
}

std::optional<Batch> DistinctState::PopSpillKeyFrame(size_t d, const Schema& frame_schema,
                                                     size_t max_rows, size_t max_bytes) {
  // Limit queued input as well as output. Many chunks can collapse to
  // just a few tuples, but the scheduler still needs a turn between drains.
  size_t drain_rows = max_rows;
  auto& op = operands_[d];
  const auto next = [&]() -> const SpillSource* {
    if (op.spill_source && op.spill_offset < op.spill_source->rows) return &*op.spill_source;
    op.spill_source.reset();
    if (const auto* table = drain_rows ? NextSpillTable(d, drain_rows) : nullptr) {
      op.spill_source = {table->From(0), nullptr, table->size()};
    } else if (op.parts && drain_rows) {
      const auto rows = op.parts->NextToSpill();
      if (!rows) return nullptr;
      op.spill_offset = 0;
      op.spill_source = {{.types = op.layout.tuple_types, .lanes = rows->words, .without_key = rows->without_key},
                         *op.layout.kind == DistinctParts::Kind::Text ? rows->texts() : nullptr, rows->count};
      drain_rows -= std::min(drain_rows, rows->count);
    }
    return op.spill_source ? &*op.spill_source : nullptr;
  };
  const auto* source = next();
  if (!source) return std::nullopt;
  return BuildKeyFrame(budget_, table_resource_, frame_schema, source, op.spill_offset, max_rows, max_bytes, next);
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
    if (op.parts) op.parts->Flush(op.spill_worker);
    for (size_t p = 0; p < wo.staging.size(); ++p) FlushChunkToPartition(d, wo, p, false);
    std::pmr::vector<StagedChunk>(table_resource_).swap(wo.staging);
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
  has_rows_.store(false, std::memory_order_relaxed);
  for (auto& op : operands_) {
    op.partitions.clear();
    op.partitioned.store(false, std::memory_order_relaxed);
    op.num_partitions = 0;
    op.part_shift = 0;
    op.chunk_rows = 0;
    op.parts.reset();
    op.max_queued_bytes = 0;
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
      wo.next_look = 0;
      wo.staging.clear();
      wo.local_flushed = false;
      wo.dictionary = 0;
      wo.seen_entries.clear();
    }
  }
}

}  // namespace quixote::detail
