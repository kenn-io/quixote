// SPDX-License-Identifier: MIT
#include "list_unnest.h"
#include "kernels.h"
#include "kernels_output.h"
#include "nested.h"
#include "profile.h"
#include "quixote/error.h"
#include "range_publisher.h"
#include "simd_filter.h"
#include "utf8.h"
#include <algorithm>
#include <cstring>
#include <mutex>
#include <ranges>
#include <utility>

namespace quixote::detail {
namespace {
constexpr uint32_t kMissing = UINT32_MAX;

// The elements of a list, as positions in the child column.
struct Elements { uint64_t begin = 0, count = 0; };
// The lists of a column, to look up many of them.
class Lists {
 public:
  explicit Lists(const Column& column, uint64_t first = 0)
      : offsets_(column.offsets.data()), validity_(column.validity.size() ? reinterpret_cast<const uint8_t*>(column.validity.data()) : nullptr),
        first_(column.offset + first), width_(column.offset_width) {}
  Elements At(uint64_t row) const {
    const auto at = first_ + row;
    // A null list can have elements in storage.
    if (validity_ && !bits::GetBit(validity_, at)) return {};
    const auto begin = StringOffset(offsets_, at, width_);
    return {static_cast<uint64_t>(begin), static_cast<uint64_t>(StringOffset(offsets_, at + 1, width_) - begin)};
  }

 private:
  const std::byte* offsets_;
  const uint8_t* validity_;
  uint64_t first_;
  uint8_t width_;
};
Elements ElementsAt(const Column& list, uint64_t row) { return Lists(list).At(row); }

// Writes a bitmap from its first bit to its last.
class BitWriter {
 public:
  explicit BitWriter(std::byte* out) : out_(out) {}
  // The lowest `count` bits, up to 64. The others are zero.
  void Add(uint64_t bits, unsigned count) {
    word_ |= bits << used_;
    if (used_ + count < 64) {
      used_ += count;
      return;
    }
    std::memcpy(out_, &word_, 8);
    out_ += 8;
    word_ = used_ ? bits >> (64 - used_) : 0;
    used_ += count - 64;
  }
  void Fill(bool value, uint64_t count) {
    for (; count > 64; count -= 64) Add(value ? UINT64_MAX : 0, 64);
    if (count) Add(value ? Lowest(count) : 0, static_cast<unsigned>(count));
  }
  void Copy(const uint8_t* from, uint64_t bit, uint64_t count) {
    for (; count > 64; count -= 64, bit += 64) Add(ValidityMask(from, bit, 64), 64);
    if (count) Add(ValidityMask(from, bit, static_cast<unsigned>(count)) & Lowest(count), static_cast<unsigned>(count));
  }
  void Finish() { std::memcpy(out_, &word_, (used_ + 7) / 8); }

 private:
  static uint64_t Lowest(uint64_t count) { return UINT64_MAX >> (64 - count); }
  std::byte* out_;
  uint64_t word_ = 0;
  unsigned used_ = 0;
};

Column Slice(Column column, uint64_t begin) {
  column.offset += begin;
  return column;
}

// The rows `rows` of `column`, and null for each kMissing.
Column GatherOrNull(const std::shared_ptr<QueryBudget>& budget, const Field& field, const Column& column,
                    std::span<uint32_t> rows) {
  const auto& type = field.type;
  if (type.has_byte_offsets())
    return MakeStrings(budget, rows.size(), type.offset_width(),
                       [&](size_t i) { return rows[i] == kMissing ? StringValue{} : StringAt(column, rows[i]); });
  const auto first = std::ranges::find_if(rows, [](uint32_t row) { return row != kMissing; });
  if (type.is_nested() || first == rows.end())
    return PackCells(budget, type, rows.size(),
                     [&](size_t i) { return rows[i] == kMissing ? CellValue{} : CellAt(type, column, rows[i]); });
  // Gather any value in place of a null, then clear its bit.
  const auto bytes = (rows.size() + 7) / 8;
  auto validity = MutableBuffer::Allocate(budget, bytes);
  auto* valid = reinterpret_cast<uint8_t*>(validity.data());
  std::memset(valid, 0, bytes);
  const auto* source = column.validity.size() ? reinterpret_cast<const uint8_t*>(column.validity.data()) : nullptr;
  for (size_t i = 0; i < rows.size(); ++i) {
    if (rows[i] == kMissing) rows[i] = *first;
    else if (!source || bits::GetBit(source, column.offset + rows[i])) bits::SetBitTo(valid, i, true);
  }
  auto result = GatherColumn(budget, {"", type, false, {}}, column, rows, true);
  result.validity = std::move(validity).Freeze();
  return result;
}

class UnnestStep {
 public:
  UnnestStep(std::shared_ptr<BudgetResource> resource, std::shared_ptr<QueryBudget> budget,
             std::shared_ptr<Input> input, std::shared_ptr<const BoundPlan> plan, std::shared_ptr<OutputState> output,
             size_t contexts, uint32_t rows, uint64_t bytes)
      : resource_(std::move(resource)), budget_(std::move(budget)), input_(std::move(input)), plan_(std::move(plan)),
        output_(std::move(output)), rows_(rows), bytes_(bytes),
        repeats_wide_(std::ranges::any_of(plan_->unnest->outputs, [&](const auto& output) {
          return !output.elements && IsWide(input_->schema.fields[output.column].type);
        })),
        publisher_(contexts * 4, contexts * uint64_t{rows}, resource_.get()),
        locals_(contexts, resource_.get()) {}

  InvokeResult Invoke(QueryState& query, size_t index) {
    std::optional<Batch> used;  // Freed without the lock: that can run code of the host.
    const bool ordered = output_->ordered_output;
    bool wake = false, consumed = false;
    std::unique_lock lock(mutex_);
    auto& local = locals_[index];
    const auto leave = [&](InvokeResult result) {
      lock.unlock();
      if (wake || consumed) query.Wake();
      return result;
    };
    if (ordered) wake = publisher_.Publish(*output_);
    const bool made = local.pending.has_value();
    // The publisher limits the rows that wait. Of wide ones, one full batch for each context can wait.
    const auto size = [&](const Batch&) {
      return publisher_.parked_bytes() < locals_.size() * bytes_ ? std::optional(local.bytes) : std::nullopt;
    };
    if (made && !publisher_.Add(local.ordinal, local.pending, *output_, ordered, size)) return leave(InvokeResult::OutputBlocked);
    if (local.rows && local.row == local.end) {
      used.swap(local.rows);
      publisher_.Finish(local.ordinal, ordered);
      if (ordered) wake |= publisher_.Publish(*output_);
    }
    // Let the consumer have this batch before the next one is made. A limit may need no more.
    if (made) return leave(InvokeResult::Ready);
    if (!local.rows) {
      if (publisher_.Full(ordered)) return leave(InvokeResult::OutputBlocked);
      if (!shared_) {
        auto& source = *input_->channel;
        bool ended;
        {
          std::lock_guard in(source.mutex);
          shared_ = source.TakeBatch(&consumed);
          ended = !shared_ && source.finished;
        }
        if (!shared_) {
          if (!ended || !publisher_.Idle()) return leave(InvokeResult::Waiting);
          std::lock_guard out(output_->mutex);
          output_->finished = true;
          output_->Notify();
          return leave(InvokeResult::Finished);
        }
        if (output_->op) output_->op->Input(shared_->num_rows());
        shared_row_ = 0;
      }
      local.ordinal = publisher_.Assign(ordered);
      local.rows = shared_;
      local.row = shared_row_;
      local.element = 0;
      local.counts.reset();
      local.end = shared_row_ = EndOfPart(*shared_, shared_row_);
      local.wide = ListedBytes(*local.rows, local.row, local.end) > bytes_;
      if (shared_row_ == shared_->num_rows()) shared_.reset();
      else wake = true;  // There is more for others.
    }
    lock.unlock();
    if (wake || consumed) query.Wake();
    used.reset();
    local.pending = Expand(local);
    return InvokeResult::Ready;
  }

 private:
  // What one context works on. It belongs to that context without the lock.
  struct Local {
    std::optional<Batch> rows, pending;
    uint64_t ordinal = 0;
    // Where the next batch of output starts: an input row, and a place in its lists. The part ends before row `end`.
    uint64_t row = 0, element = 0, end = 0;
    uint64_t bytes = 0;  // of `pending`, if it has wide rows
    // The number of output rows for each row of the part from `first` on, once they are counted, if the plan has a gap.
    std::optional<std::pmr::vector<uint64_t>> counts;
    uint64_t first = 0;
    // Whether the elements of `rows` have more bytes than a batch of output. If not, nobody has to count them.
    bool wide = false;
  };

  // The number of elements that all lists have in these rows, including any under a null.
  uint64_t Elements(std::span<const Column> columns, uint64_t begin, uint64_t end) const {
    uint64_t elements = 0;
    for (const auto list : plan_->unnest->lists) {
      const auto& column = columns[list];
      elements += static_cast<uint64_t>(StringOffset(column, column.offset + end) - StringOffset(column, column.offset + begin));
    }
    return elements;
  }

  // Where the part of a batch ends that starts at row `begin`. A few rows can have millions of elements, which one
  // context should not work on alone. Every part has a row, however long its lists are.
  uint64_t EndOfPart(const Batch& batch, uint64_t begin) const {
    const auto most = uint64_t{rows_} * 4;
    const auto columns = Columns(batch);
    if (plan_->unnest->gap) {
      // To count all of them is work for the part, without the lock. A few rows tell about how many rows this batch gives.
      const auto rest = batch.num_rows() - begin, samples = std::min<uint64_t>(rest, 16);
      uint64_t seen = 0;
      for (uint64_t i = 0, count; i < samples; ++i, seen += count) CountGaps(columns, begin + i * rest / samples, {&count, 1});
      return begin + std::min(rest, std::max<uint64_t>(most * samples / std::max<uint64_t>(seen, 1), 1));
    }
    if (begin == batch.num_rows() || Elements(columns, begin, batch.num_rows()) <= most) return batch.num_rows();
    auto end = begin + 1;
    for (auto beyond = batch.num_rows(); end + 1 < beyond;) {
      const auto middle = end + (beyond - end) / 2;
      (Elements(columns, begin, middle) <= most ? end : beyond) = middle;
    }
    return end;
  }

  void CountGaps(std::span<const Column> columns, uint64_t begin, std::span<uint64_t> counts) const {
    CountGapRows(*plan_->unnest->gap, input_->schema, columns, begin, counts, budget_, resource_.get());
  }

  // The number of elements in the longest list of an input row.
  static uint64_t Longest(std::span<const Lists> lists, uint64_t row) {
    uint64_t longest = 0;
    for (const auto& list : lists) longest = std::max(longest, list.At(row).count);
    return longest;
  }

  static bool IsWide(const Type& type) { return type.has_byte_offsets() || type.is_nested(); }

  // The bytes that an input row takes in each of its output rows, apart from values of a fixed width.
  uint64_t RepeatedBytes(std::span<const Column> columns, uint64_t row) const {
    uint64_t bytes = 0;
    const auto& fields = input_->schema.fields;
    for (const auto& output : plan_->unnest->outputs) {
      const auto& type = fields[output.column].type;
      if (!output.elements && IsWide(type)) bytes += ColumnRangeBytes(type, columns[output.column], row, 1);
    }
    return bytes;
  }

  // The bytes of all elements that the lists in these rows can have, in the same way.
  uint64_t ListedBytes(const Batch& rows, uint64_t begin, uint64_t end) const {
    uint64_t bytes = 0;
    for (const auto list : plan_->unnest->lists) {
      const auto& type = input_->schema.fields[list].type.value_field().type;
      const auto& column = Columns(rows)[list];
      if (!IsWide(type) || begin == end) continue;
      const auto first = static_cast<uint64_t>(StringOffset(column, column.offset + begin));
      const auto last = static_cast<uint64_t>(StringOffset(column, column.offset + end));
      bytes += ColumnRangeBytes(type, column.children->columns.front(), first, last - first);
    }
    return bytes;
  }

  // The bytes of `count` elements of an input row from `place` on, in the same way.
  uint64_t ElementBytes(std::span<const Column> columns, uint64_t row, uint64_t place, uint64_t count) const {
    uint64_t bytes = 0;
    for (const auto list : plan_->unnest->lists) {
      const auto& type = input_->schema.fields[list].type.value_field().type;
      if (!IsWide(type)) continue;
      const auto elements = ElementsAt(columns[list], row);
      if (place < elements.count)
        bytes += ColumnRangeBytes(type, columns[list].children->columns.front(), elements.begin + place,
                                  std::min(count, elements.count - place));
    }
    return bytes;
  }

  // Calls visit(input row, first place, count, first output row) for each part of a batch of output.
  template <class Visit>
  static void ForEachRun(std::span<const uint64_t> heights, uint64_t row, uint64_t element, uint64_t count, Visit visit) {
    for (uint64_t out = 0; out < count; ++row, element = 0) {
      const auto n = std::min(heights[row] - element, count - out);
      if (n) visit(row, element, n, out);
      out += n;
    }
  }

  // The next batch of output, or nothing if the rows that are left have no elements.
  std::optional<Batch> Expand(Local& local) const {
    const auto columns = Columns(*local.rows);
    if (plan_->unnest->gap) {
      if (!local.counts) {
        local.counts.emplace(local.end - local.row, resource_.get());
        local.first = local.row;
        CountGaps(columns, local.row, *local.counts);
      }
      return Expand(local, columns, [&counts = *local.counts, first = local.first](uint64_t row) { return counts[row - first]; });
    }
    std::pmr::vector<Lists> lists(resource_.get());
    for (const auto list : plan_->unnest->lists) lists.emplace_back(columns[list]);
    return Expand(local, columns, [&](uint64_t row) { return Longest(lists, row); });
  }

  // `elements(row)` tells how many an input row has.
  template <class ElementsOf>
  std::optional<Batch> Expand(Local& local, std::span<const Column> columns, const ElementsOf& elements) const {
    const auto& unnest = *plan_->unnest;
    const auto& fields = plan_->schema.fields;
    // The number of output rows for each input row from local.row on that this batch of output reads.
    std::pmr::vector<uint64_t> heights(resource_.get());
    uint64_t count = 0, bytes = 0;
    auto row = local.row, element = local.element;
    while (row < local.end && count < rows_ && bytes < bytes_ && heights.size() < rows_) {
      const auto height = std::max<uint64_t>(elements(row), unnest.keep_empty);
      auto n = std::min<uint64_t>(height - element, rows_ - count);
      if (n && (repeats_wide_ || local.wide)) {
        // Elements often go on without a copy. But if one list ends before another, or if other elements lie between
        // them, all of the batch are copied, so they count too.
        const auto width = repeats_wide_ ? RepeatedBytes(columns, row) : 0, room = bytes_ - bytes;
        const auto size = [&](uint64_t rows) { return rows * width + (local.wide ? ElementBytes(columns, row, element, rows) : 0); };
        auto total = size(n);
        if (total > room) {
          // The most rows that have room. A batch gets at least one, however wide it is.
          uint64_t fit = 0;
          for (uint64_t end = n; fit < end;) {
            const auto middle = fit + (end - fit + 1) / 2;
            if (size(middle) <= room) fit = middle;
            else end = middle - 1;
          }
          if (!fit && count) break;
          n = std::max<uint64_t>(fit, 1);
          total = size(n);
        }
        bytes += total;
      }
      heights.push_back(height);
      count += n;
      element += n;
      if (element < height) break;
      ++row;
      element = 0;
    }
    const auto begin = std::exchange(local.row, row), place = std::exchange(local.element, element);
    local.bytes = bytes;
    if (!count) return {};

    const auto runs = [&](auto visit) { ForEachRun(heights, 0, place, count, visit); };
    std::pmr::vector<uint32_t> index(resource_.get());
    std::pmr::vector<Column> out(resource_.get());
    out.reserve(fields.size());
    // Whether each row goes on once, so that a value needs no copy.
    const bool once = count == heights.size() && std::ranges::all_of(heights, [](uint64_t h) { return h == 1; });
    if (!once && std::ranges::any_of(unnest.outputs, [](const auto& o) { return !o.elements; })) {
      index.resize(count);
      runs([&](uint64_t at, uint64_t, uint64_t n, uint64_t to) { std::fill_n(index.begin() + to, n, at); });
    }
    for (size_t i = 0; i < unnest.outputs.size(); ++i) {
      if (unnest.outputs[i].elements) {
        out.emplace_back();
        continue;
      }
      const auto values = Slice(columns[unnest.outputs[i].column], begin);
      if (!once && unnest.gap && unnest.outputs[i].column == unnest.gap->time) out.push_back(Times(fields[i], values, count, runs));
      else out.push_back(once ? values : GatherColumn(budget_, fields[i], values, index, true));
    }
    for (size_t i = 0; i < unnest.outputs.size(); ++i)
      if (unnest.outputs[i].elements)
        out[i] = GatherElements(fields[i], Slice(columns[unnest.outputs[i].column], begin), count, index, runs);
    if (unnest.position)
      out.push_back(Positions(count, [&](uint64_t at) { return elements(begin + at) == 0; }, runs));
    return MakeSinkBatch(budget_, plan_->schema, count, out);
  }

  // Calls visit(first output row, first element, number of elements, output rows without one) for each run of a batch.
  template <class Runs, class Visit>
  static void ForEachPart(const Lists& lists, const Runs& runs, const Visit& visit) {
    runs([&](uint64_t row, uint64_t place, uint64_t n, uint64_t to) {
      const auto elements = lists.At(row);
      const auto present = place < elements.count ? std::min(n, elements.count - place) : 0;
      visit(to, elements.begin + place, present, n - present);
    });
  }

  template <class Runs>
  Column GatherElements(const Field& field, const Column& list, uint64_t count, std::pmr::vector<uint32_t>& index,
                        const Runs& runs) const {
    const auto& child = list.children->columns.front();
    const auto& type = field.type;
    const Lists lists(list);
    // Whether the elements that this batch reads lie one after the other, from `first` on, and whether a list ends before
    // the longest one of its row.
    std::optional<uint64_t> first;
    uint64_t next = 0;
    bool together = true, missing = false;
    ForEachPart(lists, runs, [&](uint64_t, uint64_t begin, uint64_t present, uint64_t absent) {
      missing |= absent != 0;
      if (!present) return;
      if (!first) first = next = begin;
      together &= begin == next;
      next = begin + present;
    });
    // One piece of the child column needs no copy.
    if (together && !missing) return Slice(child, first.value_or(0));
    if (first && !type.is_nested()) {
      if (type.has_byte_offsets()) {
        if (together) return TextsWithGaps(child, *first, count, lists, runs);
      } else if (type != Type::Boolean && !child.value_width) {
        return CopyParts(field, child, count, missing, lists, runs);
      }
    }
    index.resize(count);
    ForEachPart(lists, runs, [&](uint64_t to, uint64_t begin, uint64_t present, uint64_t absent) {
      if (present && begin + present - *first >= kMissing)
        throw EngineError(ErrorCode::ResourceLimit, "the elements of a batch of lists are too far apart");
      for (uint64_t i = 0; i < present; ++i) index[to + i] = static_cast<uint32_t>(begin + i - *first);
      std::fill_n(index.begin() + to + present, absent, kMissing);
    });
    const auto values = Slice(child, first.value_or(0));
    return missing ? GatherOrNull(budget_, field, values, index) : GatherColumn(budget_, field, values, index, true);
  }

  // The validity of the elements of `child` in a batch, where an output row without one is null.
  template <class Runs>
  Buffer ValidityOfParts(const Column& child, uint64_t count, const Lists& lists, const Runs& runs) const {
    auto out = MutableBuffer::Allocate(budget_, (count + 7) / 8);
    BitWriter bits(out.data());
    const auto* valid = child.validity.size() ? reinterpret_cast<const uint8_t*>(child.validity.data()) : nullptr;
    ForEachPart(lists, runs, [&](uint64_t, uint64_t begin, uint64_t present, uint64_t absent) {
      if (valid) bits.Copy(valid, child.offset + begin, present);
      else bits.Fill(true, present);
      bits.Fill(false, absent);
    });
    bits.Finish();
    return std::move(out).Freeze();
  }

  // Texts that lie one after the other, and nulls between them. The bytes stay where they are, and get other offsets.
  template <class Runs>
  Column TextsWithGaps(const Column& child, uint64_t first, uint64_t count, const Lists& lists, const Runs& runs) const {
    auto offsets = MutableBuffer::Allocate(budget_, CheckedSize(count + 1, child.offset_width));
    const auto fill = [&]<class Offset>(Offset) {
      const auto* from = child.offsets.data() + child.offset * sizeof(Offset);
      auto* to = reinterpret_cast<Offset*>(offsets.data());
      auto end = LoadOffset<Offset>(from, first);
      ForEachPart(lists, runs, [&](uint64_t row, uint64_t begin, uint64_t present, uint64_t absent) {
        if (present) {
          std::memcpy(to + row, from + begin * sizeof(Offset), present * sizeof(Offset));
          end = LoadOffset<Offset>(from, begin + present);
        }
        std::fill_n(to + row + present, absent, end);
      });
      to[count] = end;
    };
    if (child.offset_width == 8) fill(int64_t{});
    else fill(int32_t{});
    return {child.values, ValidityOfParts(child, count, lists, runs), 0, 0, std::move(offsets).Freeze(), child.offset_width};
  }

  // Values of a fixed width, list by list.
  template <class Runs>
  Column CopyParts(const Field& field, const Column& child, uint64_t count, bool missing, const Lists& lists, const Runs& runs) const {
    const auto width = ValueBitWidth(field.type) / 8;
    auto values = MutableBuffer::Allocate(budget_, CheckedSize(count, width));
    if (missing) std::memset(values.data(), 0, values.size());
    const auto copy = [&]<size_t W>() {
      const auto* from = child.values.data() + child.offset * W;
      auto* to = values.data();
      ForEachPart(lists, runs, [&](uint64_t row, uint64_t begin, uint64_t present, uint64_t) {
        for (uint64_t i = 0; i < present; ++i) std::memcpy(to + (row + i) * W, from + (begin + i) * W, W);
      });
    };
    switch (width) {
      case 1: copy.template operator()<1>(); break;
      case 2: copy.template operator()<2>(); break;
      case 4: copy.template operator()<4>(); break;
      case 8: copy.template operator()<8>(); break;
      case 16: copy.template operator()<16>(); break;
      default: throw EngineError(ErrorCode::Internal, "unsupported width of an element");
    }
    Column out(std::move(values).Freeze());
    if (missing || (field.nullable && child.validity.size())) out.validity = ValidityOfParts(child, count, lists, runs);
    return out;
  }

  // The time of each input row, and for the rows after the first one that of so many steps later.
  template <class Runs>
  Column Times(const Field& field, const Column& from, uint64_t count, const Runs& runs) const {
    OutputColumn out(budget_, field, count);
    const auto every = plan_->unnest->gap->every;
    const auto* valid = from.validity.size() ? reinterpret_cast<const uint8_t*>(from.validity.data()) : nullptr;
    const auto write = [&]<class T>() {
      const auto* times = from.values.data() + from.offset * sizeof(T);
      runs([&](uint64_t row, uint64_t place, uint64_t n, uint64_t to) {
        T time;
        std::memcpy(&time, times + row * sizeof(T), sizeof(T));
        time = static_cast<T>(time + place * every);
        const bool is_valid = !valid || bits::GetBit(valid, from.offset + row);
        for (uint64_t i = 0; i < n; ++i, time = static_cast<T>(time + every)) {
          std::memcpy(out.data + (to + i) * sizeof(T), &time, sizeof(T));
          if (out.valid && is_valid) bits::SetBitTo(out.valid, to + i, true);
        }
      });
    };
    switch (ValueBitWidth(field.type)) {
      case 8: write.template operator()<uint8_t>(); break;
      case 16: write.template operator()<uint16_t>(); break;
      case 32: write.template operator()<uint32_t>(); break;
      default: write.template operator()<uint64_t>();
    }
    return out.Finish();
  }

  template <class IsEmpty, class Runs>
  Column Positions(uint64_t count, const IsEmpty& is_empty, const Runs& runs) const {
    OutputColumn out(budget_, plan_->schema.fields.back(), count);
    auto* values = reinterpret_cast<int64_t*>(out.data);
    runs([&](uint64_t row, uint64_t place, uint64_t n, uint64_t to) {
      const bool empty = out.valid && is_empty(row);
      for (uint64_t i = 0; i < n; ++i) {
        values[to + i] = empty ? 0 : static_cast<int64_t>(place + i + 1);
        if (out.valid) bits::SetBitTo(out.valid, to + i, !empty);
      }
    });
    return out.Finish();
  }

  const std::shared_ptr<BudgetResource> resource_;
  const std::shared_ptr<QueryBudget> budget_;
  const std::shared_ptr<Input> input_;
  const std::shared_ptr<const BoundPlan> plan_;
  const std::shared_ptr<OutputState> output_;
  // The most rows in a batch of output, and about the most bytes in its columns without a fixed width.
  const uint32_t rows_;
  const uint64_t bytes_;
  const bool repeats_wide_;  // whether a column without a fixed width stands beside the elements
  std::mutex mutex_;
  std::optional<Batch> shared_;  // The rest of a batch that contexts divide, from shared_row_ on.
  uint64_t shared_row_ = 0;
  RangePublisher publisher_;
  std::pmr::vector<Local> locals_;
};
}  // namespace

namespace {
BoundPlan FinishUnnest(const BoundPlan& input, BoundPlan plan, std::shared_ptr<UnnestPlan> unnest, bool keep_empty,
                       const std::string& position) {
  unnest->keep_empty = keep_empty;
  unnest->position = !position.empty();
  if (unnest->position) plan.schema.fields.push_back({position, Type::Int64, keep_empty, {}});
  plan.unnest = std::move(unnest);
  plan.upstream = std::make_shared<BoundPlan>(input);
  // The projection after it hands the output over, and finds a name that is there twice.
  auto out = BindInput(plan.schema);
  out.upstream = std::make_shared<BoundPlan>(std::move(plan));
  return out;
}
}  // namespace

BoundPlan BindUnnest(const BoundPlan& input, const std::vector<std::string>& columns, bool keep_empty, const std::string& position) {
  if (columns.empty()) throw EngineError(ErrorCode::Invalid, "unnest needs at least one list column");
  BoundPlan plan;
  plan.schema = input.schema;
  auto unnest = std::make_shared<UnnestPlan>();
  for (size_t i = 0; i < input.schema.fields.size(); ++i) unnest->outputs.push_back({i, false});
  for (const auto& name : columns) {
    const auto found = std::ranges::find(input.schema.fields, name, &Field::name);
    if (found == input.schema.fields.end()) throw EngineError(ErrorCode::Invalid, "unknown column: " + name);
    if (!found->type.is_list())
      throw EngineError(ErrorCode::Type, "unnest requires a list, but column '" + name + "' is " + found->type.ToString());
    const auto c = static_cast<size_t>(found - input.schema.fields.begin());
    if (std::exchange(unnest->outputs[c].elements, true))
      throw EngineError(ErrorCode::Invalid, "column '" + name + "' is in unnest twice");
    unnest->lists.push_back(c);
    const auto item = found->type.value_field();
    plan.schema.fields[c] = {name, item.type, item.nullable || columns.size() > 1 || keep_empty, {}};
  }
  return FinishUnnest(input, std::move(plan), std::move(unnest), keep_empty, position);
}

BoundPlan BindGap(const BoundPlan& input, Gap gap, const std::string& position) {
  BoundPlan plan;
  plan.schema = input.schema;
  auto unnest = std::make_shared<UnnestPlan>();
  for (size_t i = 0; i < input.schema.fields.size(); ++i) unnest->outputs.push_back({i, false});
  unnest->gap = std::move(gap);
  return FinishUnnest(input, std::move(plan), std::move(unnest), false, position);
}

namespace {
uint64_t Plus(uint64_t a, uint64_t b) { return a > UINT64_MAX - b ? UINT64_MAX : a + b; }

// The number of elements in column `column` of the output of `plan`, at most. `rows` is that of its steps so far.
std::optional<uint64_t> MostElements(const BoundPlan* plan, size_t column, uint64_t rows, const Table& table) {
  for (; plan; plan = plan->upstream.get()) {
    if (plan->AddsColumns()) {
      if (column >= plan->upstream->schema.fields.size()) return {};
      continue;
    }
    if (plan->ExtendsRows()) return {};
    if (plan->aggregate && column >= plan->keys.size()) return {};
    const auto& value = *(plan->aggregate ? plan->keys : plan->values)[column];
    if (value.op == Op::TypedNull) return 0;
    if (value.op == Op::ListPack) return value.fields.empty() || rows <= UINT64_MAX / value.fields.size() ? rows * value.fields.size() : UINT64_MAX;
    if (value.op != Op::Column) return {};
    column = value.column;
  }
  uint64_t elements = 0;
  for (const auto& batch : table.batches()) {
    const auto& list = Columns(batch)[column];
    if (batch.num_rows())
      elements = Plus(elements, static_cast<uint64_t>(StringOffset(list, list.offset + batch.num_rows()) - StringOffset(list, list.offset)));
  }
  return elements;
}
}  // namespace

std::optional<uint64_t> MostRows(const BoundPlan& plan, const Table& table) {
  std::vector<const BoundPlan*> steps;
  for (auto step = &plan; step; step = step->upstream.get()) steps.push_back(step);
  uint64_t rows = table.num_rows(), most = rows;
  for (const auto* step : std::views::reverse(steps)) {
    if (!step->unnest) continue;
    if (step->unnest->gap) return {};
    uint64_t made = step->unnest->keep_empty ? rows : 0;
    for (const auto list : step->unnest->lists) {
      const auto elements = MostElements(step->upstream.get(), list, most, table);
      if (!elements) return {};
      made = Plus(made, *elements);
    }
    rows = made;
    most = std::max(most, rows);
  }
  return most;
}

PreparedPipeline MakeUnnestPipeline(std::shared_ptr<Input> input, std::shared_ptr<const BoundPlan> plan,
                                    std::shared_ptr<OutputState> output, size_t contexts, uint64_t limit) {
  if (!input->channel) throw EngineError(ErrorCode::Internal, "an unnest step requires an upstream channel");
  struct Lazy {
    std::once_flag init;
    std::shared_ptr<UnnestStep> step;
  };
  // Batches of the usual size only where every context has room for them. Each can have one in the
  // making, one that waits in the window, and one that the consumer reads.
  const auto share = limit / contexts;
  const auto rows = share >= (64U << 20) ? unnest_rows : std::min<uint32_t>(unnest_rows, 4096);
  const auto bytes = std::clamp<uint64_t>(share / 8, 64U << 10, 8U << 20);
  auto* op = output->op;
  return {[=, lazy = std::make_shared<Lazy>()](QueryState& query, size_t index) {
            if (query.IsTerminal()) return InvokeResult::Cancelled;
            std::call_once(lazy->init, [&] {
              auto resource = std::make_shared<BudgetResource>(query.budget());
              lazy->step = std::allocate_shared<UnnestStep>(ResourceAllocator<UnnestStep>(resource), resource,
                                                            query.budget(), input, plan, output, contexts, rows, bytes);
            });
            const ProfileScope scope(op);
            return lazy->step->Invoke(query, index);
          },
          limit};
}
}  // namespace quixote::detail
