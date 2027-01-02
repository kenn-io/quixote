// SPDX-License-Identifier: MIT
#include "group_choice.h"
#include "batch.h"
#include "grouping.h"
#include "kernels_visit.h"
#include "scan_predicate.h"
#include "string_ops_view.h"
#include "text_hash.h"
#include <algorithm>
#include <bit>
#include <cstring>

namespace quixote::detail {
namespace {
constexpr size_t kBlockRows = 1024;
constexpr size_t kSampleRows = 4096;
constexpr size_t kSampleStep = 512;
constexpr uint32_t kMaxPause = 1024;

bool TestedType(Type type) { return type == Type::Int64 || type == Type::Int32 || type == Type::Date32; }

uint64_t WideHash(Int128 value) {
  const auto lane = static_cast<int64_t>(value);
  if (lane == value) return RadixNumericLaneHash(lane, true);
  return HashText({reinterpret_cast<const char*>(&value), sizeof(value)});
}

// Hashes whole keys by value: equal keys have one hash, whether they are read
// from the input or from a column of finished groups.
void HashKeys(KernelScratch& scratch, GroupChoice::Keys keys, std::span<const Column> input, uint64_t begin,
              uint64_t count, Selection selection, uint64_t* hashes) {
  const size_t rows = selection ? selection->size() : count;
  constexpr uint64_t kNull = 0x9e3779b97f4a7c15ULL;
  std::fill_n(hashes, rows, uint64_t{0});
  for (const auto& key : keys) {
    const auto& expr = *key;
    scratch.next = 0;
    const auto v = Evaluate(scratch, expr, input, begin, count, selection);
    if (const auto row = FirstError(v, {}, count, selection, false))
      ThrowFailure(scratch, expr, input, begin, count, *row);
    VisitRows(selection.has_value(), selection.value_or(std::span<const uint32_t>{}), [&](auto index) {
      auto add = [&](auto lane_hash) {
        VisitValidity(v, [&](auto valid) {
          for (size_t r = 0; r < rows; ++r) {
            const auto row = index(r);
            hashes[r] = RadixStepHash(hashes[r], valid(row) ? lane_hash(row) : kNull);
          }
        });
      };
      if (expr.type.has_byte_offsets()) {
        if (expr.op == Op::Column) {
          const StringColumnView strings(input[expr.column]);
          add([&](uint64_t row) -> uint64_t { return HashText(*strings.Get(begin + row)); });
        } else {
          add([&](uint64_t row) -> uint64_t { return HashText(*ReadString(v, row)); });
        }
      } else if (expr.type.is_floating()) {
        add([&](uint64_t row) {
          const auto lane = ReadLane(v, row);
          return RadixNumericLaneHash(expr.type == Type::Float32 ? FloatKey(Float32Value(lane))
                                                                 : FloatKey(FloatValue(lane, expr.type)), true);
        });
      } else if (expr.type.id() == TypeId::Decimal128) {
        add([&](uint64_t row) { return WideHash(ReadLane(v, row)); });
      } else {
        VisitTypedValues(expr.type, v, [&](auto get) {
          add([get](uint64_t row) { return RadixNumericLaneHash(static_cast<int64_t>(get(row)), true); });
        });
      }
    });
  }
  for (size_t r = 0; r < rows; ++r) hashes[r] = MixRadixHash64(hashes[r]);
}

struct Lanes {
  Lanes(Type type, const Column& column, uint64_t begin)
      : width(type == Type::Int64 ? 8 : 4), offset(column.offset + begin),
        values(column.values.data() + offset * width),
        validity(column.validity.size() ? reinterpret_cast<const uint8_t*>(column.validity.data()) : nullptr) {}
  int64_t Get(uint64_t row) const {
    if (width == 8) {
      int64_t value;
      std::memcpy(&value, values + row * 8, 8);
      return value;
    }
    int32_t value;
    std::memcpy(&value, values + row * 4, 4);
    return value;
  }
  bool Valid(uint64_t row) const { return !validity || bits::GetBit(validity, offset + row); }

  unsigned width;
  uint64_t offset;
  const std::byte* values;
  const uint8_t* validity;
};
}  // namespace

bool GroupChoice::CanSkip(const BoundExpr& e) {
  CheckStack();
  const auto operands = [&] {
    const auto safe = [](const auto& operand) { return !operand || CanSkip(*operand); };
    return safe(e.left) && safe(e.right) && safe(e.otherwise) && std::ranges::all_of(e.fields, safe);
  };
  switch (e.op) {
    case Op::Column: case Op::Literal: case Op::TypedNull:
      return true;
    // An integer that overflows in a group that is dropped needs no error, and division gives a float.
    case Op::Add: case Op::Subtract: case Op::Multiply: case Op::Divide:
      return (e.type.integer_bits() || e.type.is_floating()) && operands();
    case Op::Equal: case Op::NotEqual: case Op::Less: case Op::LessEqual: case Op::And: case Op::Or: case Op::Not:
    case Op::IsNull: case Op::IsNotNull:
      return operands();
    // Decimal results can overflow when the operands have other scales.
    case Op::IfElse: case Op::NullIf: case Op::Coalesce: case Op::SimpleCase: case Op::Length: case Op::ByteLength:
    case Op::Year: case Op::Month: case Op::Day: case Op::Hour: case Op::Minute: case Op::Second:
    case Op::Quarter: case Op::Week: case Op::DayOfWeek: case Op::IsoDayOfWeek: case Op::DayOfYear:
      return e.type.id() != TypeId::Decimal128 && operands();
    default:
      return IsNonThrowingScanExpr(e, Overflow::MayHide) && operands();
  }
}

GroupChoice::GroupChoice(std::pmr::memory_resource* resource, Keys keys, size_t groups, size_t contexts)
    : resource_(resource), keys_(keys.begin(), keys.end(), resource), output_keys_(resource), groups_(groups),
      contexts_(resource), accept_all_(INT64_MIN, INT64_MAX, 0, 0, resource) {
  output_keys_.reserve(keys_.size());
  for (size_t c = 0; c < keys_.size(); ++c) {
    const auto& key = *keys_[c];
    output_keys_.push_back(std::make_shared<BoundExpr>(BoundExpr{Op::Column, key.type, true, c}));
    // A wide integer is likely to tell more rows apart than a narrow one.
    if (key.op == Op::Column && TestedType(key.type) &&
        (lane_key_ == SIZE_MAX || (key.type == Type::Int64 && keys_[lane_key_]->type != Type::Int64)))
      lane_key_ = c;
  }
  contexts_.reserve(contexts);
  for (size_t i = 0; i < contexts; ++i) contexts_.emplace_back(resource);
}

GroupChoice::~GroupChoice() {
  if (const auto* test = test_.load(std::memory_order_acquire))
    std::pmr::polymorphic_allocator<>(resource_).delete_object(const_cast<Test*>(test));
}

std::optional<size_t> GroupChoice::TestedColumn() const {
  if (lane_key_ == SIZE_MAX) return {};
  return keys_[lane_key_]->column;
}

void GroupChoice::BindScan(size_t filter_column) {
  scan_column_ = filter_column;
  open_ = {filter_column, &accept_all_};
}

std::span<const ScanKeyFilter> GroupChoice::ScanFilters() const {
  if (scan_column_ == SIZE_MAX) return {};
  const auto* test = test_.load(std::memory_order_acquire);
  return {test ? &test->scan : &open_, 1};
}

Selection GroupChoice::Select(size_t context, KernelScratch& scratch, std::span<const Column> input,
                              uint64_t begin, uint64_t count, Selection selection) {
  auto& local = contexts_[context];
  if (!test_.load(std::memory_order_acquire) && !Sample(local, scratch, input, begin, count, selection))
    return selection;
  return Apply(*test_.load(std::memory_order_acquire), keys_, local, scratch, input, begin, count, selection);
}

// Looks for keys this context has not seen in the first rows of the batch.
// Every sampled row is grouped, in this batch or an earlier one, so each key
// seen is a group. Returns whether the test is fixed.
bool GroupChoice::Sample(Context& context, KernelScratch& scratch, std::span<const Column> input,
                         uint64_t begin, uint64_t count, Selection selection) {
  const size_t rows = std::min<size_t>(selection ? selection->size() : count, kSampleRows);
  if (!rows) return false;
  if (context.skip) {
    --context.skip;
    return false;
  }
  auto& seen = context.seen;
  context.hashes.resize(std::max(context.hashes.size(), std::min(rows, kSampleStep)));
  std::optional<Lanes> lanes;
  if (lane_key_ != SIZE_MAX)
    lanes.emplace(keys_[lane_key_]->type, input[keys_[lane_key_]->column], begin);
  for (size_t first = 0; first < rows; first += kSampleStep) {
    const auto n = std::min(kSampleStep, rows - first);
    if (selection) HashKeys(scratch, keys_, input, begin, count, selection->subspan(first, n), context.hashes.data());
    else HashKeys(scratch, keys_, input, begin + first, n, {}, context.hashes.data());
    const auto known = seen.size();
    const auto by_hash = std::ranges::less{};
    for (size_t r = 0; r < n; ++r) {
      const auto hash = context.hashes[r];
      if ((r && hash == context.hashes[r - 1]) ||
          std::ranges::binary_search(std::span(seen).first(known), hash, by_hash, &Seen::hash)) continue;
      const auto row = selection ? (*selection)[first + r] : first + r;
      const bool valid = lanes && lanes->Valid(row);
      seen.push_back({hash, valid ? lanes->Get(row) : 0, valid});
    }
    std::ranges::sort(seen, by_hash, &Seen::hash);
    const auto repeats = std::ranges::unique(seen, {}, &Seen::hash);
    seen.erase(repeats.begin(), repeats.end());
    if (seen.size() >= groups_) {
      Fix(std::span<const Seen>(seen).first(groups_));
      return true;
    }
    // With few keys in the input the test may never be fixed. Sample less and
    // less often while that brings little.
    if ((seen.size() - known) * 32 < n) {
      context.pause = std::min(std::max(1u, context.pause * 2), kMaxPause);
      context.skip = context.pause;
      return false;
    }
  }
  context.pause = 0;
  return false;
}

bool GroupChoice::Test::Chose(int64_t lane) const {
  // A filter over a dense range holds one bit for each value.
  return lanes->dense() || std::ranges::binary_search(chosen_lanes, lane);
}

// Contexts can get here together. Each builds its own test and one is kept.
void GroupChoice::Fix(std::span<const Seen> seen) {
  std::pmr::polymorphic_allocator<> memory(resource_);
  const auto release = [&](Test* test) { memory.delete_object(test); };
  std::unique_ptr<Test, decltype(release)> test(memory.new_object<Test>(resource_), release);
  // A two-bit filter with one word for each sixteenth of a key accepts about
  // one other key in ten thousand.
  const size_t rows = seen.size() * 64, bytes = 512 << 10;
  if (lane_key_ != SIZE_MAX) {
    auto& lanes = test->chosen_lanes;
    lanes.reserve(seen.size());
    for (const auto& key : seen) {
      if (key.valid) lanes.push_back(key.lane);
      else test->null_lane = true;
    }
    if (lanes.empty()) {
      test->lanes.emplace(int64_t{0}, int64_t{-1}, 0, 0, resource_);
    } else {
      std::ranges::sort(lanes);
      test->lanes.emplace(lanes.front(), lanes.back(), rows, bytes, resource_);
      for (const auto lane : lanes) test->lanes->Insert(lane);
      test->lanes->SetPruningKeys(lanes);
    }
    test->scan = {scan_column_, &*test->lanes};
  }
  if (keys_.size() > 1 || lane_key_ == SIZE_MAX) {
    test->hashes.emplace(INT64_MIN, INT64_MAX, rows, bytes, resource_);
    for (const auto& key : seen) test->hashes->Insert(std::bit_cast<int64_t>(key.hash));
  }
  const Test* expected = nullptr;
  if (test_.compare_exchange_strong(expected, test.get(), std::memory_order_acq_rel)) test.release();
}

Selection GroupChoice::Apply(const Test& test, Keys keys, Context& context, KernelScratch& scratch,
                             std::span<const Column> input, uint64_t begin, uint64_t count,
                             Selection selection) const {
  auto& rows = context.rows;
  size_t kept = 0;
  // Few rows pass in the common case, so grow with what is kept.
  auto reserve = [&](size_t more) {
    if (rows.size() < kept + more) rows.resize(std::max(kept + more, 2 * rows.size()));
  };
  if (test.lanes) {
    const Lanes lanes(keys[lane_key_]->type, input[keys[lane_key_]->column], begin);
    if (selection) {
      reserve(selection->size());
      for (const auto row : *selection) {
        rows[kept] = row;
        const auto lane = lanes.Get(row);
        kept += lanes.Valid(row) ? test.lanes->Contains(lane) && test.Chose(lane) : test.null_lane;
      }
    } else {
      for (uint64_t start = 0; start < count; start += 64) {
        const auto n = static_cast<unsigned>(std::min<uint64_t>(64, count - start));
        auto word = test.lanes->Mask(lanes.values + start * lanes.width, lanes.width, n);
        if (lanes.validity) {
          for (unsigned i = 0; i < n; ++i) {
            const auto bit = uint64_t{1} << i;
            if (!lanes.Valid(start + i)) word = test.null_lane ? word | bit : word & ~bit;
          }
        }
        reserve(std::popcount(word));
        for (; word; word &= word - 1) {
          const auto row = start + std::countr_zero(word);
          rows[kept] = static_cast<uint32_t>(row);
          kept += !lanes.Valid(row) || test.Chose(lanes.Get(row));
        }
      }
    }
    selection = std::span<const uint32_t>(rows).first(kept);
  }
  if (!test.hashes) return selection;
  const size_t total = selection ? selection->size() : count;
  auto& hashes = context.hashes;
  hashes.resize(std::max(hashes.size(), std::min(total, kBlockRows)));
  kept = 0;
  for (size_t first = 0; first < total; first += kBlockRows) {
    const auto n = std::min(kBlockRows, total - first);
    if (selection) HashKeys(scratch, keys, input, begin, count, selection->subspan(first, n), hashes.data());
    else HashKeys(scratch, keys, input, begin + first, n, {}, hashes.data());
    for (size_t start = 0; start < n; start += 64) {
      const auto lanes = static_cast<unsigned>(std::min<size_t>(64, n - start));
      auto word = test.hashes->Mask(reinterpret_cast<const std::byte*>(hashes.data() + start), 8, lanes);
      // The selection can be `rows` itself. Writes stay behind its reads, and
      // it is as long as the rows it can keep.
      if (!test.lanes) reserve(std::popcount(word));
      for (; word; word &= word - 1) {
        const auto r = first + start + std::countr_zero(word);
        rows[kept++] = selection ? (*selection)[r] : static_cast<uint32_t>(r);
      }
    }
  }
  return std::span<const uint32_t>(rows).first(kept);
}

std::optional<Batch> GroupChoice::Keep(const std::shared_ptr<QueryBudget>& budget, Batch groups) const {
  const auto* test = test_.load(std::memory_order_acquire);
  if (!test || !groups.num_rows()) return groups;
  KernelScratch scratch(resource_);
  Context context(resource_);
  const auto input = Columns(groups);
  const auto rows = *Apply(*test, output_keys_, context, scratch, input, 0, groups.num_rows(), {});
  if (rows.size() == groups.num_rows()) return groups;
  if (rows.empty()) return {};
  std::pmr::vector<Column> columns(resource_);
  columns.reserve(input.size());
  for (size_t c = 0; c < input.size(); ++c)
    columns.push_back(GatherColumn(budget, groups.schema().fields[c], input[c], rows));
  return MakeBatch(budget, groups.schema(), rows.size(), columns);
}

}  // namespace quixote::detail
