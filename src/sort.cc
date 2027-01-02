// SPDX-License-Identifier: MIT
#include "merge_parts.h"
#include "pipeline.h"
#include "sort.h"
#include "text_ranks.h"
#include "window.h"
#include "masked_reduce.h"
#include "nested.h"
#include "run_writer.h"
#include "spill.h"
#include "string_ops_view.h"
#include "topk_cutoff.h"
#include "kernels_ext.h"

#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <cmath>
#include <cstring>
#include <mutex>
#include <numeric>
#include <tuple>
#include <type_traits>
#include <variant>
#include "vendor/arrow/bit_util.h"

namespace quixote::detail {
namespace {
constexpr uint64_t kSignBit = uint64_t{1} << 63;
// The low byte of a string's word when the string goes on past the word's seven bytes.
constexpr uint64_t kTextContinues = 8;

bool Valid(const Column& column, uint64_t row) {
  return !column.validity.size() || bits::GetBit(
      reinterpret_cast<const uint8_t*>(column.validity.data()), column.offset + row);
}

template <typename T>
T Load(const Column& column, uint64_t row) {
  T value;
  std::memcpy(&value, column.values.data() + (column.offset + row) * sizeof(T), sizeof(T));
  return value;
}

Int128 Value(Type type, const Column& column, uint64_t row) {
  switch (type.id()) {
    case TypeId::Boolean:
      return bits::GetBit(reinterpret_cast<const uint8_t*>(column.values.data()), column.offset + row);
    case TypeId::Int8: return Load<int8_t>(column, row);
    case TypeId::Int16: return Load<int16_t>(column, row);
    case TypeId::UInt8: return Load<uint8_t>(column, row);
    case TypeId::UInt16: return Load<uint16_t>(column, row);
    case TypeId::UInt32: return Load<uint32_t>(column, row);
    case TypeId::UInt64: return Load<uint64_t>(column, row);
    case TypeId::Int32:
    case TypeId::kTime32:
    case TypeId::Date32: return Load<int32_t>(column, row);
    case TypeId::Decimal128:
      if (column.value_width == 4) return Load<int32_t>(column, row);
      if (column.value_width == 8) return Load<int64_t>(column, row);
      return Load<Int128>(column, row);
    case TypeId::kDate64:
    case TypeId::Timestamp:
    case TypeId::kTime64:
    case TypeId::kDuration:
    case TypeId::Int64: return Load<int64_t>(column, row);
  }
  throw EngineError(ErrorCode::Internal, "unsupported sort type");
}

// Not inline, so that plain texts pay no more than the test for it.
[[gnu::noinline]] StringValue TextOfEntry(const Column& column, uint64_t row) {
  return Valid(column, row) ? StringAt(*Dictionary(column), Load<uint32_t>(column, row)) : StringValue();
}
// The text in a row of an input batch, which can come as the number of a dictionary entry. In files and results there are only texts.
inline StringValue TextAt(const Column& column, uint64_t row) {
  if (column.children) [[unlikely]] return TextOfEntry(column, row);
  return StringAt(column, row);
}

// Offer the worst row of a full heap to the scan. A null bounds nothing here:
// rows on either side of it still need the operator's own comparison.
void PublishCutoff(TopKCutoff& cutoff, const BoundPlan& plan, std::span<const Column> columns, uint64_t row,
                   uint64_t ordinal) {
  const auto c = plan.order.front().column;
  if (!Valid(columns[c], row)) return;
  if (cutoff.is_text()) cutoff.TightenText(*TextAt(columns[c], row), ordinal);
  else cutoff.Tighten(Value(plan.schema.fields[c].type, columns[c], row), ordinal);
}

// Encode a low-cardinality compound ordering in one word. Batches retain the
// storage backing string_view keys until sorting and materialization finish.
class SortRanks {
 public:
  SortRanks(std::pmr::memory_resource* resource, const BoundPlan& plan)
      : fields_(resource), codes_(resource), bases_(resource), positions_(resource),
        scratch_(resource), batch_order_(resource) {
    fields_.resize(plan.order.size());
  }

  static bool Supports(const BoundPlan& plan) {
    return plan.order.size() >= 2 && plan.order.size() <= 8 &&
        std::ranges::all_of(plan.order, [&](const auto& key) {
          const auto type = plan.schema.fields[key.column].type;
          return type == Type::Int64 || type == Type::Date64() || type.has_unit() || type == Type::Int32 || type == Type::Date32 || type.has_byte_offsets();
        });
  }

  bool Append(const BoundPlan& plan, const Batch& batch) {
    const auto base = codes_.size();
    bases_.push_back(base);
    codes_.resize(base + batch.num_rows());
    for (size_t k = 0; k < plan.order.size(); ++k) {
      const auto c = plan.order[k].column;
      const auto type = plan.schema.fields[c].type;
      const auto& column = Columns(batch)[c];
      auto& dictionary = fields_[k];
      const auto rows = batch.num_rows();
      auto encode = [&](Key value) -> Entry* {
        const auto [it, inserted] = dictionary.try_emplace(value, Entry{static_cast<uint8_t>(dictionary.size()), 0});
        return inserted && dictionary.size() > 254 ? nullptr : &it->second;
      };
      auto append = [&](size_t row, Entry* entry) {
        if (entry) ++entry->count;
        codes_[base + row] = (codes_[base + row] << 8) | (entry ? entry->code : 255);
      };
      if (type.has_byte_offsets()) {
        const StringColumnView view(column);
        Entry* entry = nullptr;
        StringValue previous;
        for (size_t row = 0; row < rows; ++row) {
          const auto value = view.Get(row);
          if (value != previous) {
            entry = value ? encode(*value) : nullptr;
            if (value && !entry) return false;
            previous = value;
          }
          append(row, entry);
        }
      } else {
        // Small integers often repeat throughout a batch. Cache their dictionary
        // entries; unordered_map keeps references valid across rehashes.
        std::array<Entry*, 256> small{};
        const auto* data = column.values.data();
        const auto* valid = column.validity.size() ? reinterpret_cast<const uint8_t*>(column.validity.data()) : nullptr;
        auto integers = [&]<typename T>() {
          for (size_t row = 0; row < rows; ++row) {
            const auto index = column.offset + row;
            Entry* entry = nullptr;
            if (!valid || bits::GetBit(valid, index)) {
              T value;
              std::memcpy(&value, data + index * sizeof(T), sizeof(T));
              const bool cached = static_cast<uint64_t>(value) < small.size();
              entry = cached ? small[value] : nullptr;
              if (!entry) {
                entry = encode(static_cast<int64_t>(value));
                if (!entry) return false;
                if (cached) small[value] = entry;
              }
            }
            append(row, entry);
          }
          return true;
        };
        const bool wide = type == Type::Int64 || type == Type::Date64() || type.id() == TypeId::Timestamp || type.id() == TypeId::kTime64 || type.is_duration();
        const bool encoded = wide ? integers.template operator()<int64_t>() : integers.template operator()<int32_t>();
        if (!encoded) return false;
      }
    }
    return true;
  }

  void Finish(const BoundPlan& plan) {
    positions_.resize(fields_.size());
    for (size_t k = 0; k < fields_.size(); ++k) {
      const auto& field = fields_[k];
      std::array<Key, 254> sorted;
      size_t non_null = 0;
      for (const auto& [value, entry] : field) {
        sorted[entry.code] = value;
        non_null += entry.count;
      }
      auto end = sorted.begin() + field.size();
      std::sort(sorted.begin(), end);
      if (plan.order[k].descending) std::reverse(sorted.begin(), end);
      auto& positions = positions_[fields_.size() - 1 - k];
      positions[255] = plan.order[k].nulls_first ? 0 : non_null;
      size_t start = plan.order[k].nulls_first ? codes_.size() - non_null : 0;
      for (auto it = sorted.begin(); it != end; ++it) {
        const auto& entry = field.at(*it);
        positions[entry.code] = start;
        start += entry.count;
      }
    }
  }

  void OrderBatches(std::span<const Batch> batches, std::span<const uint64_t> ordinals) {
    batch_order_.clear();
    batch_order_.reserve(batches.size());
    for (size_t b = 0; b < batches.size(); ++b) batch_order_.push_back({b, batches[b].num_rows()});
    std::sort(batch_order_.begin(), batch_order_.end(), [&](const auto& a, const auto& b) {
      return ordinals[a.first] < ordinals[b.first];
    });
    rebuild_batch_ = 0;
    rebuild_row_ = 0;
  }

  // Stable counting passes from the last column to the first preserve the
  // input ordinal for ties. Each invocation rebuilds, initializes, or scatters one tile.
  uint64_t bytes() const { return codes_.capacity() * sizeof(codes_[0]); }
  void Reserve(size_t rows) { scratch_.reserve(rows); }

  bool Step(std::pmr::vector<SortRow>& rows) {
    constexpr size_t tile = 32768;
    if (rebuild_batch_ < batch_order_.size()) {
      if (rebuild_batch_ == 0 && rebuild_row_ == 0) rows.clear();
      size_t remaining = tile;
      while (remaining && rebuild_batch_ < batch_order_.size()) {
        const auto [batch, count] = batch_order_[rebuild_batch_];
        const auto take = std::min<uint64_t>(remaining, count - rebuild_row_);
        for (uint64_t i = 0; i < take; ++i) rows.push_back({batch, rebuild_row_ + i});
        rebuild_row_ += take;
        remaining -= take;
        if (rebuild_row_ == count) {
          ++rebuild_batch_;
          rebuild_row_ = 0;
        }
      }
      if (rebuild_batch_ == batch_order_.size()) batch_order_.clear();
      return false;
    }
    if (scratch_.size() < rows.size()) {
      scratch_.reserve(rows.size());
      scratch_.resize(scratch_.size() + std::min(tile, rows.size() - scratch_.size()));
      if (scratch_.size() != rows.size()) return false;
    }
    auto& positions = positions_[pass_];
    const size_t end = offset_ + std::min(tile, rows.size() - offset_);
    for (; offset_ < end; ++offset_) {
      const auto row = rows[offset_];
      const auto code = codes_[bases_[row.batch] + row.row] >> (8 * pass_);
      scratch_[positions[code & 255]++] = row;
    }
    if (offset_ < rows.size()) return false;
    rows.swap(scratch_);
    offset_ = 0;
    return ++pass_ == positions_.size();
  }

 private:
  using Key = std::variant<int64_t, std::string_view>;
  struct Entry { uint8_t code; size_t count; };
  std::pmr::vector<std::pmr::unordered_map<Key, Entry>> fields_;
  std::pmr::vector<uint64_t> codes_;
  std::pmr::vector<size_t> bases_;
  std::pmr::vector<std::array<size_t, 256>> positions_;
  std::pmr::vector<SortRow> scratch_;
  std::pmr::vector<std::pair<size_t, uint64_t>> batch_order_;
  size_t offset_ = 0, pass_ = 0, rebuild_batch_ = 0;
  uint64_t rebuild_row_ = 0;
};

// Runs remain in arrival order. Compact adjacent equal-level runs as
// input arrives, so even a long stream needs only logarithmically many files.
struct ExternalSort {
  static constexpr size_t max_fan_in = 16;
  static constexpr size_t max_frame_rows = 32768;
  // So many runs of a level share a file, because a process may have only a few hundred of them open. A merge takes that many
  // runs of a level at once, and then the disk gets the space back.
  static constexpr size_t runs_per_file = max_fan_in;
  struct Shared {
    std::shared_ptr<SpillFile> file;
    size_t runs = 0;
  };
  struct Run {
    std::shared_ptr<SpillFile> file;
    uint64_t begin, end;  // Where it is in the file.
    unsigned level;
    SpillReader reader;
    uint64_t row = 0;
    bool eof = false;
    std::optional<Batch> head;
    std::optional<RunIndex> index;  // Not if there was no memory for it. Then the blocks lie one after the other.
    size_t block = 0;               // The next one, if there is an index.
    std::optional<Batch> Next(const Schema& schema, const std::shared_ptr<QueryBudget>& budget) {
      if (!index) return reader.offset() < end ? reader.Next(*file, schema, budget) : std::nullopt;
      if (block == index->size()) return {};
      auto batch = SpillReader(index->offset(block)).Next(*file, schema, budget);
      ++block;
      return batch;
    }
  };
  ExternalSort(std::pmr::memory_resource* resource, const BoundPlan& plan) : words(plan), sizes(plan.schema), keys(plan), runs(resource) {}
  Schema spill_schema;
  const KeyWords words;
  const RowSizes sizes;
  const KeyBytes keys;
  std::pmr::vector<Run> runs;
  std::shared_ptr<SpillFile> destination;
  uint64_t begin = 0, rows_before = 0;  // What the file had before the run that is written now.
  std::vector<Shared> shared;  // The file of each level that takes the next run.
  // The level of the run that is written now: zero for a new one, or one more than the highest of those that are merged. At the
  // end they can have different ones. The new run must not go into the file of one of them, which has to go after the merge.
  unsigned level() const {
    unsigned level = 0;
    for (const auto& run : std::span(runs).last(merge_count)) level = std::max(level, run.level + 1);
    return level;
  }
  std::optional<RunIndex> index;  // Of the blocks in there.
  std::optional<Batch> remainder;
  uint64_t remainder_ordinal = 0;
  size_t merge_count = 0, run_position = 0, output_chunk_rows = 0;
  size_t run_writers = 0;  // How many contexts write the next run together.
  bool together = false;   // Whether they order it together.
  size_t fan_in = max_fan_in;  // Less once there was no memory for so many. See MergeFewer().
  uint64_t emitted = 0, input_offset = 0, largest_frame = 0;
  int refused = 0;  // How many steps of a merge in a row got no memory. See TriesAgain().
  bool flush = false, final_merge = false;
  // Several contexts use these at once.
  std::shared_ptr<RunWriter> writer;
  std::shared_ptr<MergeParts> parts;
  bool parts_begun = false;
};

// The first `equal_keys` are known to be equal.
template <size_t equal_keys = 0>
bool BeforeRows(const BoundPlan& plan, std::span<const Column> a, uint64_t left,
                std::span<const Column> b, uint64_t right, bool earlier_ordinal) {
  for (auto next = plan.order.begin() + equal_keys; next != plan.order.end(); ++next) {
    const auto& key = *next;
    const auto& ca = a[key.column];
    const auto& cb = b[key.column];
    const auto va = Valid(ca, left), vb = Valid(cb, right);
    if (va != vb) return key.nulls_first ? !va : va;
    if (!va) continue;
    const auto type = plan.schema.fields[key.column].type;
    if (type.has_byte_offsets() || type.is_floating()) {
      auto cmp = type.has_byte_offsets() ? TextAt(ca, left)->compare(*TextAt(cb, right)) :
                type == Type::Float32 ? FloatCompare(Load<float>(ca, left), Load<float>(cb, right)) :
                FloatCompare(Load<double>(ca, left), Load<double>(cb, right));
      if (cmp) return key.descending ? cmp > 0 : cmp < 0;
      continue;
    }
    const auto av = Value(type, ca, left), bv = Value(type, cb, right);
    if (av != bv) return key.descending ? av > bv : av < bv;
  }
  return earlier_ordinal;
}

// Calls `work` with the type in which the values of a sort key are stored, if they order as integers. False for
// other keys.
template <class Work>
bool WithIntegers(Type type, const Column& column, Work&& work) {
  if (type == Type::Boolean || type.is_floating() || type.has_byte_offsets()) return false;
  if (type == Type::Int8) work.template operator()<int8_t>();
  else if (type == Type::Int16) work.template operator()<int16_t>();
  else if (type == Type::UInt8) work.template operator()<uint8_t>();
  else if (type == Type::UInt16) work.template operator()<uint16_t>();
  else if (type == Type::UInt32) work.template operator()<uint32_t>();
  else if (type == Type::UInt64) work.template operator()<uint64_t>();
  else if (type == Type::Int32 || type == Type::Date32 || type.id() == TypeId::kTime32 || column.value_width == 4)
    work.template operator()<int32_t>();
  else if (type == Type::Int64 || type == Type::Date64() || type.id() == TypeId::Timestamp || type.id() == TypeId::kTime64 || type.is_duration() || column.value_width == 8)
    work.template operator()<int64_t>();
  else work.template operator()<Int128>();
  return true;
}

// Whether a stored value of a column can be equal to `value`. If not, all of them are less, or all are greater. One column
// can store its decimals in 4, 8 or 16 bytes from batch to batch, so a value from another batch may not fit.
template <class Lane>
bool Fits(Int128 value) { return Int128(static_cast<Lane>(value)) == value; }

// The rows of a batch that a heap looks at in one step. A heap may look at the rows in any order, because equal ones
// are told apart by their place in the input. If the input rises against the order that is asked for, such as the
// latest rows of a table that grows by time, then from the front each row would replace one in the heap. So the last
// rows go first there: once they are in the heap, the others lose at the first look.
struct HeapStep {
  uint64_t begin, end;
};

// `done` rows of the batch have been looked at, from its end or from its front.
inline HeapStep NextHeapStep(uint64_t rows, uint64_t done, bool from_end) {
  const auto count = std::min<uint64_t>(rows - done, RowOrder::run_rows);
  return from_end ? HeapStep{rows - done - count, rows - done} : HeapStep{done, done + count};
}

// Both heaps keep the root batch alive until they replace its entry. Borrow
// its string once and scan the incoming offsets without reopening either
// column for each comparison. Equal keys still use the source order.
// Not inline, because it needs a seventh more time among all the loops of VisitWinners().
[[gnu::noinline]] uint64_t NextTopKString(const BoundPlan& plan, std::span<const Column> columns,
                        uint64_t row, uint64_t end, std::span<const Column> worst,
                        uint64_t worst_row, bool earlier) {
  const auto& key = plan.order.front();
  const StringColumnView values(columns[key.column]);
  const auto threshold = TextAt(worst[key.column], worst_row);
  for (; row < end; ++row) {
    const auto value = values.Get(row);
    if (value.has_value() != threshold.has_value()) {
      if (key.nulls_first != value.has_value()) break;
      continue;
    }
    if (value) {
      // Avoid a full comparison when the first unsigned bytes differ.
      int cmp = 0;
      if (!value->empty() && !threshold->empty())
        cmp = static_cast<uint8_t>(value->front()) - static_cast<uint8_t>(threshold->front());
      if (!cmp) cmp = value->compare(*threshold);
      if (cmp) {
        if (key.descending ? cmp > 0 : cmp < 0) break;
        continue;
      }
    }
    if (plan.order.size() == 1 ? earlier :
        BeforeRows(plan, columns, row, worst, worst_row, earlier)) break;
  }
  return row;
}

// How many bytes the text in a row has, which can come as the number of a dictionary entry.
uint64_t TextBytes(const Column& column, uint64_t row) {
  const auto index = column.offset + row;
  const auto* const entries = Dictionary(column);
  if (!entries) return static_cast<uint64_t>(StringOffset(column, index + 1) - StringOffset(column, index));
  if (!Valid(column, row)) return 0;  // Any number can be there.
  const uint64_t entry = Load<uint32_t>(column, row);
  return static_cast<uint64_t>(StringOffset(*entries, entry + 1) - StringOffset(*entries, entry));
}
// Those of the first `rows` rows, or about so many if they come as numbers.
uint64_t AboutTextBytes(const Column& column, uint64_t rows) {
  if (!Dictionary(column)) return static_cast<uint64_t>(StringOffset(column, column.offset + rows) - StringOffset(column, column.offset));
  const auto step = rows / 256 + 1;
  uint64_t bytes = 0, looked = 0;
  for (uint64_t row = 0; row < rows; row += step, ++looked) bytes += TextBytes(column, row);
  return looked ? static_cast<uint64_t>(double(bytes) / double(looked) * double(rows)) : 0;
}
// Moves the columns of a batch to one of its rows, which is written to disk without a copy of its values. A file has no dictionaries.
void GoToRow(const std::shared_ptr<QueryBudget>& budget, const Schema& schema, std::span<Column> columns, uint64_t row) {
  for (size_t c = 0; c < columns.size(); ++c) {
    auto& column = columns[c];
    const auto* const entries = Dictionary(column);
    if (!entries) {
      column.offset += row;
      continue;
    }
    const auto width = schema.fields[c].type.offset_width();
    const uint64_t entry = Valid(column, row) ? Load<uint32_t>(column, row) : 0;
    if (Valid(column, row) && entries->offset_width == width) {
      column = Column(entries->values, {}, entry, 0, entries->offsets, width);
    } else if (Valid(column, row) && width == 8) {
      // The dictionary of a Parquet file has offsets of 4 bytes, also for a type with 8.
      const std::array<int64_t, 2> ends{static_cast<int64_t>(StringOffset(*entries, entry)), static_cast<int64_t>(StringOffset(*entries, entry + 1))};
      column = Column(entries->values, {}, 0, 0, Buffer::Copy(budget, std::as_bytes(std::span(ends))), width);
    } else {
      const auto text = TextAt(column, row);
      column = MakeStrings(budget, 1, width, [&](size_t) { return text; });
    }
  }
}
}  // namespace

RowSizes::RowSizes(const Schema& schema) : fixed_(sizeof(SortRow)), fields_(schema.fields.size()) {
  for (size_t c = 0; c < fields_; ++c) {
    const auto& type = schema.fields[c].type;
    if (type.has_byte_offsets() || type.is_nested()) varying_.emplace_back(c, type);
    else fixed_ += 1 + (ValueBitWidth(type) + 7) / 8;
  }
}

RowSizes::Of RowSizes::operator()(const Batch& batch) const {
  Of of;
  of.sizes_ = this;
  of.columns_ = Columns(batch);
  of.fixed_ = fixed_ + (of.columns_.size() > fields_ ? sizeof(uint64_t) : 0);
  return of;
}

uint64_t RowSizes::Varying(std::span<const Column> columns, uint64_t row) const {
  uint64_t bytes = 0;
  for (const auto& [c, type] : varying_) {
    const auto& column = columns[c];
    if (type.has_byte_offsets()) {
      bytes += 1u + type.offset_width() + TextBytes(column, row);
    } else {
      bytes += ColumnRangeBytes(type, column, row, 1);
    }
  }
  return bytes;
}

bool RowBefore(const BoundPlan& plan, std::span<const Column> a, uint64_t left, std::span<const Column> b, uint64_t right, bool earlier) {
  return BeforeRows(plan, a, left, b, right, earlier);
}

KeyWords::KeyWords(const BoundPlan& plan) : plan_(plan), count_(std::min(plan.order.size(), most)) {
  for (size_t k = 0; k < count_; ++k) {
    const auto& key = plan.order[k];
    keys_[k] = {key.column, key.nulls_first ? 0 : UINT64_MAX, key.descending ? UINT64_MAX : 0,
                plan.schema.fields[key.column].type.has_byte_offsets()};
  }
}

std::size_t KeyWords::keys() const { return plan_.order.size(); }

KeyWords::Source SourceOf(const Type& type, const Column& column) {
  using Load = KeyWords::Source::Load;
  const auto load = [&] {
    switch (type.id()) {
      case TypeId::Boolean: return Load::Bool;
      case TypeId::Int8: return Load::I8;
      case TypeId::Int16: return Load::I16;
      case TypeId::Int32: case TypeId::Date32: case TypeId::kTime32: return Load::I32;
      case TypeId::Int64: case TypeId::kDate64: case TypeId::Timestamp: case TypeId::kTime64: case TypeId::kDuration: return Load::I64;
      case TypeId::UInt8: return Load::U8;
      case TypeId::UInt16: return Load::U16;
      case TypeId::UInt32: return Load::U32;
      case TypeId::UInt64: return Load::U64;
      case TypeId::Float32: return Load::F32;
      case TypeId::Float64: return Load::F64;
      // A run can have a wider block after a narrow one.
      case TypeId::Decimal128: return column.value_width == 4 ? Load::I32 : column.value_width == 8 ? Load::I64 : Load::Decimal;
      default:
        if (!type.has_byte_offsets()) throw EngineError(ErrorCode::Internal, "unsupported sort type");
        return column.offset_width == 8 ? Load::LongText : Load::Text;
    }
  }();
  return {load, column.values.data(), column.offsets.data(),
          column.validity.size() ? reinterpret_cast<const uint8_t*>(column.validity.data()) : nullptr, column.offset};
}

void KeyWords::Open(Row& row, const Batch& batch, uint64_t number) const {
  row.columns = Columns(batch);
  row.row = number;
  for (size_t k = 0; k < count_; ++k)
    row.sources[k] = SourceOf(plan_.schema.fields[keys_[k].column].type, row.columns[keys_[k].column]);
  Read(row);
}

uint64_t KeyWords::Word(const Key& key, const Source& source, uint64_t row) {
  return source.valid && !bits::GetBit(source.valid, source.offset + row) ? key.null : WordOf(source, row) ^ key.flip;
}

uint64_t WordOf(const KeyWords::Source& source, uint64_t row) {
  using Load = KeyWords::Source::Load;
  const auto at = source.offset + row;
  const auto value = [&]<class T>(T) {
    T v;
    std::memcpy(&v, source.values + at * sizeof(T), sizeof(T));
    return v;
  };
  const auto integer = [](int64_t v) { return uint64_t(v) ^ kSignBit; };
  const auto text = [&]<class Offset>(Offset) {
    Offset ends[2];
    std::memcpy(ends, source.offsets + at * sizeof(Offset), sizeof(ends));
    const auto bytes = uint64_t(ends[1] - ends[0]);
    const auto* from = source.values + ends[0];
    uint64_t word = 0;
    if (bytes >= sizeof(word)) {
      std::memcpy(&word, from, sizeof(word));
      if constexpr (std::endian::native == std::endian::little) word = __builtin_bswap64(word);
      return (word & ~uint64_t{0xFF}) | kTextContinues;
    }
    for (uint64_t i = 0; i < bytes; ++i) word |= uint64_t(from[i]) << (56 - 8 * i);
    return word | bytes;
  };
  switch (source.load) {
    case Load::Bool: return integer(bits::GetBit(reinterpret_cast<const uint8_t*>(source.values), at));
    case Load::I8: return integer(value(int8_t{}));
    case Load::I16: return integer(value(int16_t{}));
    case Load::I32: return integer(value(int32_t{}));
    case Load::I64: return integer(value(int64_t{}));
    case Load::U8: return integer(value(uint8_t{}));
    case Load::U16: return integer(value(uint16_t{}));
    case Load::U32: return integer(value(uint32_t{}));
    case Load::U64: return value(uint64_t{});
    case Load::F32: return FloatWord(value(float{}));
    case Load::F64: return FloatWord(value(double{}));
    // Those beyond 64 bits get the least or the greatest word.
    case Load::Decimal: return integer(int64_t(std::clamp<Int128>(value(Int128{}), INT64_MIN, INT64_MAX)));
    case Load::Text: return text(int32_t{});
    case Load::LongText: return text(int64_t{});
  }
  return 0;
}

bool KeyWords::IsOpen(const Key& key, uint64_t word) {
  return word + 1 <= 1 || (key.text && ((word ^ key.flip) & 0xFF) == kTextContinues);
}

bool KeyWords::BeforeByValue(std::size_t key, const Row& a, const Row& b, bool earlier) const {
  switch (key) {
    case 0: return BeforeRows<0>(plan_, a.columns, a.row, b.columns, b.row, earlier);
    case 1: return BeforeRows<1>(plan_, a.columns, a.row, b.columns, b.row, earlier);
    case 2: return BeforeRows<2>(plan_, a.columns, a.row, b.columns, b.row, earlier);
    case 3: return BeforeRows<3>(plan_, a.columns, a.row, b.columns, b.row, earlier);
    default: return BeforeRows<most>(plan_, a.columns, a.row, b.columns, b.row, earlier);
  }
}

namespace {
// Whether a sort has to make do with less memory. A grouping or the build side of a join below it can hold most of the
// memory of the query, and there is nothing that the sort can do about that. So it looks only at the rest. Scans count in
// full: the faster the sort takes their rows, the more of them are under way.
struct SortMemory {
  // `rows` is how many the sort has an index for. It also needs room to sort that.
  bool Short(uint64_t rows = 0) const {
    const auto& state = *budget.state();
    const uint64_t used = state.Used(), limit = state.limit;
    if (used < limit / 3 && rows < limit / (8 * sizeof(SortRow))) return false;
    const auto held = std::min(input->Held(), used), rest = limit - std::min(limit, held);
    return used - held >= rest / 3 || rows >= rest / (8 * sizeof(SortRow));
  }
  // The same after the query has asked for more. Only this decides that rows go to disk.
  bool StaysShort(uint64_t rows = 0) const { return budget.state()->StaysShort([&] { return Short(rows); }); }
  // What is free now, without the bytes that others have said they will need.
  uint64_t Free(uint64_t others = 0) const {
    const auto free = budget.state()->Room();
    return free - std::min(free, others);
  }
  // All but what the stages below hold.
  uint64_t Rest() const {
    const auto& state = *budget.state();
    const uint64_t used = state.Used(), limit = state.limit;
    return limit - std::min({limit, input->Held(), used});
  }
  const QueryBudget& budget;
  const OutputState* input;
};

// What a sort has, and what it will ask for once it orders that. It has no other use for its rows, so the other sorts and the
// joins of the query must not count on the same free memory. Each says what it needs before it looks at the others. So of two that take in
// rows at the same moment, at least one sees both.
class SortClaims {
 public:
  explicit SortClaims(std::shared_ptr<BudgetState> state) : state_(std::move(state)) {}
  ~SortClaims() { Has(0), Needs(0), OnDisk(false); }
  SortClaims(const SortClaims&) = delete;
  SortClaims& operator=(const SortClaims&) = delete;
  void Has(uint64_t bytes) noexcept { Change(state_->in_sorts, has_, bytes); }
  void Needs(uint64_t bytes) noexcept { Change(state_->will_need, needs_, bytes); }
  void OnDisk(bool runs) noexcept { Change(state_->sorts_on_disk, runs_, runs); }
  uint64_t has() const noexcept { return has_; }
  uint64_t OthersNeed() const noexcept { return state_->will_need.load() - needs_; }
  uint64_t AllHave() const noexcept { return state_->in_sorts.load(); }
 private:
  static void Change(std::atomic<uint64_t>& all, uint64_t& own, uint64_t bytes) noexcept {
    if (bytes > own) all.fetch_add(bytes - own);
    else if (bytes < own) all.fetch_sub(own - bytes);
    own = bytes;
  }
  const std::shared_ptr<BudgetState> state_;
  uint64_t has_ = 0, needs_ = 0, runs_ = 0;
};

bool BatchHasBorrowedBuffers(const Batch& batch, const QueryBudget& budget) {
  for (const auto& column : Columns(batch)) {
    if (!column.ChargedTo(budget)) return true;
  }
  return false;
}

// What the batches keep in memory that a heap of best rows has taken. That can be much more than their rows, which can be a part of large
// pages.
class TakenBytes {
 public:
  static uint64_t Of(const Batch& batch, const QueryBudget& budget) {
    uint64_t bytes = 0;
    const void* last = nullptr;
    Visit(Columns(batch), budget, [&](const void* origin, uint64_t more) { bytes += std::exchange(last, origin) == origin ? 0 : more; });
    return bytes;
  }
  // Batches one after another are often parts of the same pages, and these count once.
  void Add(const Batch& batch, const QueryBudget& budget) {
    std::size_t at = 0;
    const void* last = nullptr;
    Visit(Columns(batch), budget, [&](const void* origin, uint64_t more) {
      if (at == before_.size()) before_.push_back(nullptr);
      const bool known = std::exchange(before_[at++], origin) == origin;
      if (std::exchange(last, origin) != origin && !known) bytes_ += more;
    });
  }
  void Reset() { bytes_ = 0; }
  // Whether to look which batches to copy the rows out of. That takes time for each row of the heap, so there have to be some bytes for each.
  bool AreMany(const QueryBudget& budget, bool memory_is_short, std::size_t rows) const {
    const auto most = memory_is_short ? 1 : std::clamp<uint64_t>(budget.state()->limit / 64, 64 << 10, 4 << 20);
    return bytes_ >= std::max<uint64_t>(most, 128 * uint64_t{rows});
  }
  // Whether a batch keeps so much more than these of its rows that a copy of them pays.
  static bool PaysToCopy(uint64_t rows, uint64_t kept) { return kept >= 2 * rows + 1024; }

 private:
  // The allocations of the query. Not the entries of a dictionary, which many batches have.
  template <class F>
  static void Visit(std::span<const Column> columns, const QueryBudget& budget, const F& visit) {
    for (const auto& column : columns) {
      for (const auto* buffer : {&column.values, &column.validity, &column.offsets})
        if (buffer->capacity() && buffer->ChargedTo(budget)) visit(buffer->storage().origin, buffer->capacity());
      if (column.children && !Dictionary(column)) Visit(column.children->columns, budget, visit);
    }
  }
  uint64_t bytes_ = 0;
  std::vector<const void*> before_;  // the allocations of the last batch
};

struct GatherSource {
  const std::byte* values;
  const uint8_t* validity;
  uint64_t offset;
  // Bytes a decimal is stored in where that is fewer than its type's 16, else 0.
  uint8_t narrow;
};

struct StringGatherSource {
  const std::byte* offsets;
  const char* bytes;
  const uint8_t* validity;
  uint64_t offset;
};

// Where the values of one column are in each batch. Only for columns that TryGatherFixedColumn and TryGatherStrings can gather.
struct ColumnSources {
  explicit ColumnSources(std::pmr::memory_resource* resource) : fixed(resource), texts(resource), numbers(resource) {}
  std::pmr::vector<GatherSource> fixed;
  std::pmr::vector<StringGatherSource> texts;
  // Of the batches whose texts come as the numbers of dictionary entries, and null for others. Empty if none do. The offsets and bytes
  // in `texts` are those of the entries then, and the rest is of the rows.
  std::pmr::vector<const std::byte*> numbers;
  bool any_nulls = false, any_narrow = false, all_narrow = true;
  bool other_offsets = false;  // Whether a batch has offsets of another width than the type.
  uint8_t min_narrow = UINT8_MAX, max_narrow = 0;
};
bool HasSources(const Type& type) { return !type.is_nested() && type != Type::Boolean; }
ColumnSources SourcesOf(const Type& type, std::span<const Batch> batches, std::size_t c, std::pmr::memory_resource* resource);
using SourceList = std::pmr::vector<ColumnSources>;  // Of all columns.

// The list that all output batches share. It only saves time, so the query gets its memory back when it runs out, whichever stage
// needs it. Who reads the list at that moment finishes its batch, and the last one frees it.
class SharedSources {
 public:
  explicit SharedSources(std::shared_ptr<BudgetState> budget) : budget_(std::move(budget)) {}
  SharedSources(const SharedSources&) = delete;
  SharedSources& operator=(const SharedSources&) = delete;
  ~SharedSources() { Drop(); }
  void Set(std::shared_ptr<const SourceList> list) {
    Drop();
    list_ = std::move(list);
    budget_->AddSpare(this, [](void* self) noexcept { static_cast<SharedSources*>(self)->Free(); });
    offered_ = true;
  }
  std::shared_ptr<const SourceList> Get() const {
    std::lock_guard lock(mutex_);
    return list_;
  }
  // Not while others call Set() or this.
  void Drop() noexcept {
    if (std::exchange(offered_, false)) budget_->RemoveSpare(this);
    Free();
  }
 private:
  void Free() noexcept {
    std::shared_ptr<const SourceList> last;  // Goes after the lock.
    std::lock_guard lock(mutex_);
    last.swap(list_);
  }
  const std::shared_ptr<BudgetState> budget_;
  mutable std::mutex mutex_;  // Nobody asks for memory while holding it.
  std::shared_ptr<const SourceList> list_;
  bool offered_ = false;
};

// Gather directly from either the radix index or the comparison sort's
// wider row positions. Choose the layout once per output chunk. `sources` has all columns, or it is null. Then this looks at all
// batches itself, or if there are more of them than rows, at the batch of each row.
template <class Rows>
Batch GatherRows(const std::shared_ptr<QueryBudget>& budget, std::pmr::memory_resource* resource,
                 const Schema& schema, std::span<const Batch> batches,
                 const Rows& rows, bool preserve_narrow_decimals, const SourceList* sources = nullptr, bool keeps_numbers = false);

// Whether all of these bits are set. A column can have a null mask although nothing in it is null.
bool AllBitsSet(const uint8_t* bits, uint64_t begin, uint64_t count) {
  const auto end = begin + count;
  for (; begin < end && begin % 8; ++begin) if (!bits::GetBit(bits, begin)) return false;
  for (; begin + 64 <= end; begin += 64) {
    uint64_t word;
    std::memcpy(&word, bits + begin / 8, sizeof(word));
    if (~word) return false;
  }
  for (; begin < end; ++begin) if (!bits::GetBit(bits, begin)) return false;
  return true;
}

// The rows that a loop without branches looks at before anything is decided.
constexpr uint64_t kBlockRows = 1024;

// A row that others are compared with. `earlier` says whether those come before it in the input.
struct RowBound {
  std::span<const Column> columns;
  uint64_t row;
  bool earlier;
};

// Calls visit(row) for each of the rows [row, end) that sorts before the bound. A heap changes its bound when it takes a
// row, so bound_at(row) is asked again after each visit, for the rows from there on. In between, the value of the bound is
// read once, and a row that loses on the first key costs one comparison.
template <class BoundAt, class Visit>
void VisitWinners(const BoundPlan& plan, std::span<const Column> columns, uint64_t row, uint64_t end, BoundAt bound_at,
                  Visit visit) {
  const auto& key = plan.order.front();
  const auto type = plan.schema.fields[key.column].type;
  const auto& incoming = columns[key.column];
  const bool single_key = plan.order.size() == 1;
  if (WithIntegers(type, incoming, [&]<class Lane>() {
        const auto* data = incoming.values.data() + incoming.offset * sizeof(Lane);
        const auto* valid = incoming.validity.size() ? reinterpret_cast<const uint8_t*>(incoming.validity.data()) : nullptr;
        if (valid && AllBitsSet(valid, incoming.offset + row, end - row)) valid = nullptr;
        const auto value = [&](uint64_t at) {
          Lane loaded;
          std::memcpy(&loaded, data + at * sizeof(Lane), sizeof(loaded));
          return loaded;
        };
        // Moves `row` on to the next one that sorts before the bound, or to `end`.
        const auto find_next = [&](const RowBound& bound) {
          const auto& limit = bound.columns[key.column];
          const bool has_threshold = Valid(limit, bound.row);
          const Int128 exact = has_threshold ? Value(type, limit, bound.row) : 0;
          if (!Fits<Lane>(exact)) {
            // Either every value wins or none does, and nulls as ever.
            const bool wins = key.descending ? exact < 0 : exact > 0;
            while (row < end && !(!valid || bits::GetBit(valid, incoming.offset + row) ? wins : key.nulls_first)) ++row;
            return;
          }
          const auto threshold = static_cast<Lane>(exact);
          // `may_win` looks at the first key alone. If more keys follow, a tie does not decide yet.
          const auto find = [&](auto may_win) {
            for (; row < end; ++row) {
              // If the next rows lose, most others do too, so look at many at once. That costs more if a row in them wins.
              if (!valid && has_threshold) {
                constexpr uint64_t few = 64, block = 64;
                const auto look = [&](uint64_t stop) { while (row < stop && !may_win(value(row))) ++row; };
                const auto first = std::min(end, row + few);
                look(first);
                if (row == first) {
                  for (bool any = false; end - row >= block; row += block) {
                    for (uint64_t i = 0; i < block; ++i) any |= may_win(value(row + i));
                    if (any) break;
                  }
                  look(end);
                }
                if (row == end) return;
              }
              const bool present = !valid || bits::GetBit(valid, incoming.offset + row);
              if (present != has_threshold) {
                if (key.nulls_first != present) return;
              } else if (!present || may_win(value(row))) {
                if (single_key ? present || bound.earlier : (present && value(row) != threshold) ||
                        BeforeRows(plan, columns, row, bound.columns, bound.row, bound.earlier)) return;
              }
            }
          };
          const bool ties = !single_key || bound.earlier;
          if (key.descending) ties ? find([=](Lane v) { return v >= threshold; }) : find([=](Lane v) { return v > threshold; });
          else ties ? find([=](Lane v) { return v <= threshold; }) : find([=](Lane v) { return v < threshold; });
        };
        while (row < end) {
          find_next(bound_at(row));
          if (row < end) visit(row++);
        }
      })) return;
  while (row < end) {
    const RowBound bound = bound_at(row);
    if (type.has_byte_offsets()) row = NextTopKString(plan, columns, row, end, bound.columns, bound.row, bound.earlier);
    else while (row < end && !BeforeRows(plan, columns, row, bound.columns, bound.row, bound.earlier)) ++row;
    if (row < end) visit(row++);
  }
}

// How many rows of a batch sort before the bound by the first key alone, which needs no branch for integers. Null if the
// key has another type or the bound is null.
std::optional<uint64_t> CountByFirstKey(const BoundPlan& plan, const Batch& batch, std::span<const Column> bound) {
  const auto& key = plan.order.front();
  const auto type = plan.schema.fields[key.column].type;
  const auto& column = Columns(batch)[key.column];
  if (!Valid(bound[key.column], 0)) return {};
  const auto rows = batch.num_rows();
  uint64_t count = 0;
  const bool counted = WithIntegers(type, column, [&]<class Lane>() {
    const auto exact = Value(type, bound[key.column], 0);
    const auto* data = column.values.data() + column.offset * sizeof(Lane);
    const auto* valid = column.validity.size() ? reinterpret_cast<const uint8_t*>(column.validity.data()) : nullptr;
    const auto add = [&](auto before) {
      const auto load = [&](uint64_t row) {
        Lane value;
        std::memcpy(&value, data + row * sizeof(Lane), sizeof(value));
        return value;
      };
      for (uint64_t start = 0; start < rows; start += kBlockRows) {
        const auto end = std::min(rows, start + kBlockRows);
        if (!valid || AllBitsSet(valid, column.offset + start, end - start))
          for (auto row = start; row < end; ++row) count += before(load(row));
        else
          for (auto row = start; row < end; ++row)
            count += bits::GetBit(valid, column.offset + row) ? before(load(row)) : key.nulls_first;
      }
    };
    const auto threshold = static_cast<Lane>(exact);
    const bool wins = key.descending ? exact < 0 : exact > 0;
    if (!Fits<Lane>(exact)) add([&](Lane) { return wins; });
    else if (key.descending) add([&](Lane value) { return value > threshold; });
    else add([&](Lane value) { return value < threshold; });
  });
  return counted ? std::optional{count} : std::nullopt;
}

class SortState {
 public:
  SortState(std::shared_ptr<BudgetResource> resource, std::shared_ptr<QueryBudget> budget,
      std::shared_ptr<Input> input, std::shared_ptr<const BoundPlan> plan,
      std::shared_ptr<OutputState> output, bool collect, std::size_t contexts, SortStepRows steps,
      bool track_row_ordinals = false, uint64_t next_row_ordinal = 0)
      : resource_(std::move(resource)), budget_(std::move(budget)), input_(std::move(input)),
        plan_(std::move(plan)), output_(std::move(output)), collect_(collect),
        unordered_input_(input_->channel && !input_->channel->ordered_output),
        spill_ordinals_(unordered_input_ || track_row_ordinals),
        contexts_(std::max<std::size_t>(1, contexts)), order_rows_(steps.order), sample_rows_(steps.sample), cut_times_(steps.cut), spill_heap_(steps.spill_heap), piece_bytes_(steps.piece), divided_bytes_(steps.divided), addresses_(steps.addresses),
        kept_free_(std::max<uint64_t>(contexts_ * steps.free, budget_->state()->limit / 16)), claims_(budget_->state()),
        batches_(resource_.get()), order_(resource_.get()), batch_numbers_(resource_.get()),
        buffered_(resource_.get()), buffered_numbers_(resource_.get()), marks_(resource_.get()), split_(resource_.get()),
        next_row_ordinal_(next_row_ordinal),
        collected_resource_(std::make_shared<BudgetResource>(budget_)),
        collected_(collected_resource_.get()), position_(plan_->row_offset), offset_(plan_->row_offset),
        emit_collected_(collected_resource_.get()),
        emit_ring_(resource_.get()),
        emit_resources_(resource_.get()), sources_(budget_->state()), emit_chunk_rows_(std::max<std::size_t>(1, steps.output)) {
    refuses_ranked_ = steps.refuses_ranked;
    if (!input_->channel) throw EngineError(ErrorCode::Internal, "sort requires a stage channel");
    heap_ = plan_->row_limit && *plan_->row_limit <= steps.heap;
    if (resource_->ledger()->spill) {
      external_ = std::allocate_shared<ExternalSort>(ResourceAllocator<ExternalSort>(resource_), resource_.get(), *plan_);
      external_->output_chunk_rows = emit_chunk_rows_;
      external_->spill_schema = plan_->schema;
      if (spill_ordinals_) external_->spill_schema.fields.push_back({"__sort_ordinal", Type::UInt64, false});
    }
    if (!heap_ && SortRanks::Supports(*plan_)) ranks_.emplace(resource_.get(), *plan_);
    for (const auto& key : plan_->order)
      order_keys_.push_back({key.column, plan_->schema.fields[key.column].type, key.descending, key.nulls_first});
    order_slices_.resize(contexts_);
  }

  const Schema& SpillSchema() const { return external_->spill_schema; }

  void AdoptSpilledRun(SpillFile file, uint64_t largest_frame) {
    const auto size = file.size();
    external_->runs.push_back({std::make_shared<SpillFile>(std::move(file)), 0, size, 0, SpillReader()});
    external_->largest_frame = std::max(external_->largest_frame, largest_frame);
  }

  void PrepareHandoffMerge() {
    if (external_ && !external_->runs.empty()) ScheduleMerge();
  }

  InvokeResult Invoke(QueryState& query, std::size_t index = 0) {
    if (query.IsTerminal()) return InvokeResult::Cancelled;
    if (output_->stopped) return StopEmit();
    const auto mode = emit_mode_.load(std::memory_order_acquire);
    if (mode == EmitMode::Done) return collect_ ? InvokeResult::Waiting : InvokeResult::Finished;
    if (mode == EmitMode::ParallelCollect) return ParallelCollectStep(query, index);
    if (mode == EmitMode::ParallelStream) return ParallelStreamStep(query, index);
    if (mode == EmitMode::Files) return index ? InvokeResult::Waiting : BeginFiles(query);
    if (merges_in_parts_.load(std::memory_order_acquire)) return MergePartsStep(query, index);
    if (writes_run_.load(std::memory_order_acquire)) return WriteRunStep(query, index);
    if (order_remaining_.load(std::memory_order_acquire)) return OrderSlice(query, index);
    if (cut_remaining_.load(std::memory_order_acquire)) return CutSlice(query);
    if (index != 0) return InvokeResult::Waiting;
    if (external_ && external_->merge_count) return MergeStep(query);
    if (external_ && external_->flush && sorted_) return WriteRun(query);
    if ((!external_ || !external_->flush) && !pending_ && !buffered_.empty()) {
      batch_number_ = buffered_numbers_[buffered_index_];
      pending_.emplace(buffered_[buffered_index_++]);
      if (buffered_index_ == buffered_.size()) {
        std::pmr::vector<Batch>(resource_.get()).swap(buffered_);
        std::pmr::vector<uint64_t>(resource_.get()).swap(buffered_numbers_);
        buffered_index_ = 0;
      }
    }
    if (pending_ && (!external_ || !external_->flush)) {
      ProfileScope phase(output_->op);
      KeepBest();
      if (buffered_.empty()) MaybeFlush(query);  // Until then there are fewer and fewer batches.
      return InvokeResult::Ready;
    }
    if (cut_.phase != Cut::Phase::None) return CutStep(query);
    if (!input_finished_ && (!external_ || !external_->flush)) {
      std::optional<Batch> batch;
      uint64_t batch_ordinal = 0;
      bool eof = false;
      if (external_ && external_->remainder) {
        batch.swap(external_->remainder);
        batch_ordinal = external_->remainder_ordinal;
      } else {
        bool wake_producer = false, together = false;
        {
          auto& source = *input_->channel;
          std::lock_guard lock(source.mutex);
          batch = source.TakeBatch(&wake_producer, &batch_ordinal);
          if (batch && output_->op) output_->op->Input(batch->num_rows());
          eof = !batch && source.finished;
          together = batch && source.has_batch.load(std::memory_order_relaxed) && DropsTogether();
          if (together) {
            TakeAll(source, std::move(batch), batch_ordinal, &wake_producer);
            batch.reset();
          }
        }
        if (together) {
          DropTogether(query);
          return InvokeResult::Ready;
        }
        if (wake_producer) query.Wake();
        if (batch && output_->totals) output_->totals->Add(*batch);
      }
      if (batch && !batch->num_rows()) return InvokeResult::Ready;  // A run must not get batches without any row.
      if (batch) {
        ProfileScope phase(output_->op);
        if (external_ && !heap_) {
          const auto start = external_->input_offset;
          const auto remaining = batch->num_rows() - start;
          const auto count = std::min(RowsWithRoom(), remaining);
          if (start || count < remaining) {
            auto prefix = SliceBatch(*batch, start, count);
            if (count < remaining) {
              external_->remainder.emplace(*batch);
              external_->remainder_ordinal = batch_ordinal;
              external_->input_offset = start + count;
            } else external_->input_offset = 0;
            if (unordered_input_) batch_ordinal += start;
            batch.emplace(prefix);
          }
        }
        if (!unordered_input_) batch_ordinal = NextNumber(batch->num_rows());
        if (heap_) {
          batch_number_ = batch_ordinal;
          pending_.swap(batch);
          KeepBest();
          MaybeFlush(query);
          return InvokeResult::Ready;
        }
        if (cut_.drops && !DropAfterBound(*batch, batch_ordinal)) return InvokeResult::Ready;
        if (split_.active) {
          cut_.first = batches_.size();
          batches_.push_back(*batch);
          batch_numbers_.push_back(batch_ordinal);
          StartTake(query);
          return InvokeResult::Ready;
        }
        const auto index = batches_.size();
        cut_.rows += batch->num_rows();
        batches_.push_back(*batch);
        batch_numbers_.push_back(batch_ordinal);
        if (external_) claims_.Has(claims_.has() + OwnBytes(*batch)), Keeps(*batch);
        // Before the sort makes anything else for these rows.
        if (plan_->row_limit && MakeRoom(query)) return InvokeResult::Ready;
        // KeyOrder builds its index in source order from the batches.
        // Only the dictionary sort needs one during input.
        if (ranks_ && !AddToRanks(index)) DropRanks();
        if (!ranks_ && external_) TakeIndex();
        if (plan_->row_limit && StartCut()) {
          StartCutPass(query, Cut::Phase::Count, batches_.size());
          return InvokeResult::Ready;
        }
        MaybeFlush(query);
        return InvokeResult::Ready;
      }
      if (!eof) return InvokeResult::Waiting;
      ProfileScope phase(output_->op);
      input_finished_ = true;
      ForgetBound();
      if (!split_.last.empty()) {
        WriteLast();
      } else if (external_ && !external_->runs.empty() && !Collected()) {
        ScheduleMerge();
      } else {
        if (external_ && !external_->runs.empty() && !split_.active) WriteAll();
        else FinishIndex();
      }
      return InvokeResult::Ready;
    }
    if (!sorted_) {
      try {
        return OrderStep(query);
      } catch (const EngineError& error) {
        if (error.code() != ErrorCode::ResourceLimit) throw;
        // Others can have taken memory since the sort looked. What it does not need goes first, and it begins again with the texts.
        if (text_ranks_) {
          keys_.reset();
          text_ranks_.reset();
          return InvokeResult::Ready;
        }
        // Without rows there is nothing to write.
        if (external_ && !heap_ && !external_->flush && cut_.rows) {
          ForgetOrder();
          WriteAll();
        } else if (!CutForOrder(query) && !RetryWithHeap()) {
          throw;
        }
        query.Wake();
        return InvokeResult::Ready;
      }
    }

    if (emit_mode_.load(std::memory_order_acquire) == EmitMode::Pending) {
      const auto started = StartEmit(query);
      if (started == EmitMode::Done) return collect_ ? InvokeResult::Waiting : InvokeResult::Finished;
      if (started == EmitMode::ParallelCollect) return ParallelCollectStep(query, 0);
      if (started == EmitMode::ParallelStream) return ParallelStreamStep(query, 0);
      if (started == EmitMode::Files) return BeginFiles(query);  // The others have put out all rows already.
      if (query.IsTerminal()) return InvokeResult::Cancelled;
      if (output_->stopped) return InvokeResult::Finished;
    }

    {
      std::lock_guard lock(output_->mutex);
      if (output_->failed) return InvokeResult::Cancelled;
      const bool full = output_->max_buffered > 1 ? output_->Full() : output_->batch.has_value();
      if (!collect_ && full) return output_->BlockProducer();
    }
    ProfileScope publish(output_->op, "Sort.Materialize");
    if (position_ < emit_output_rows_ && GivesWay()) {
      WriteRest();
      return InvokeResult::Ready;
    }
    if (position_ < emit_output_rows_) {
      const auto chunk = external_ ? external_->output_chunk_rows : emit_chunk_rows_;
      const auto count = std::min<std::size_t>(chunk, static_cast<std::size_t>(emit_output_rows_ - position_));
      std::optional<Batch> batch;
      const bool with_sources = sources_.Get() != nullptr;
      try {
        batch.emplace(MaterializeRange(resource_.get(), static_cast<std::size_t>(position_), count));
      } catch (const EngineError& error) {
        // The query has asked for the list of the batches, but this batch had it in use. Now it is free.
        if (error.code() == ErrorCode::ResourceLimit && with_sources) {
          sources_.Drop();
          return InvokeResult::Ready;
        }
        // A wide imported column can fit in the row index but exceed the
        // working budget when copied into one output batch.
        if (!external_ || error.code() != ErrorCode::ResourceLimit) throw;
        if (count > 1) external_->output_chunk_rows = count / 2;
        else if (beyond_third_) WriteRest();  // Without the other rows there may be room for this one.
        else throw;
        return InvokeResult::Ready;
      }
      position_ += count;
      return Publish(std::move(*batch));
    }
    if (!collect_ && !output_->internal_sink) {
      std::lock_guard lock(output_->mutex);
      if (output_->failed) return InvokeResult::Cancelled;
      if (output_->batch) return output_->BlockProducer();
    }
    // Foreign release callbacks and exported-buffer accounting can synchronously
    // pump cancellation, whose hook needs output_->mutex.
    ReleaseEmitInputs();
    if (query.IsTerminal()) return InvokeResult::Cancelled;
    if (external_ && !external_->runs.empty()) return BeginFiles(query);
    if (collect_) {
      if (published_) return InvokeResult::Waiting;
      auto table = MakeTable(plan_->schema, collected_resource_, std::move(collected_));
      std::lock_guard lock(output_->mutex);
      if (output_->failed) return InvokeResult::Cancelled;
      output_->table.emplace(std::move(table));
      published_ = true;
      emit_mode_.store(EmitMode::Done, std::memory_order_release);
      output_->Notify();
      return InvokeResult::Waiting;
    }
    {
      std::lock_guard lock(output_->mutex);
      if (output_->failed) return InvokeResult::Cancelled;
      output_->finished = true;
      emit_mode_.store(EmitMode::Done, std::memory_order_release);
      output_->Notify();
    }
    query.Wake();
    return InvokeResult::Finished;
  }

 private:
  // After the rows in memory come those of the files, if the sort has split its rows.
  enum class EmitMode : uint8_t { Pending, Serial, ParallelCollect, ParallelStream, Files, Done };

  // Puts some more rows into their order.
  InvokeResult OrderStep(QueryState& query) {
    ProfileScope phase(output_->op, heap_ ? "TopK.Order" : "Sort.Order");
    if (heap_) {
      const auto before = [this](SortRow a, SortRow b) { return BeforeWinner(a, b); };
      const size_t stop = heap_size_ - std::min(heap_size_, RowOrder::run_rows);
      while (heap_size_ > stop) {
        std::pop_heap(order_.rows.begin(), order_.rows.begin() + heap_size_, before);
        --heap_size_;
      }
      sorted_ = heap_size_ == 0;
    } else if (ranks_) {
      sorted_ = ranks_->Step(order_.rows);
      if (sorted_) ranks_.reset();
    } else if (keys_ || (!compared_ && KeyOrder::Supports(order_keys_))) {
      const bool parallel = contexts_ > 1 && (input_finished_ || (external_ && external_->flush && external_->together));
      const auto share = [&](const KeyOrder& order) {
        order_remaining_.store(order.slices(), std::memory_order_relaxed);
        order_available_.store(order.slices(), std::memory_order_release);
        query.Wake();
        return InvokeResult::Ready;
      };
      if (!keys_) {
        if (!RankTexts(parallel)) return share(text_ranks_->order());
        if (text_ranks_ && !text_ranks_->done()) return InvokeResult::Ready;
        keys_.emplace(resource_.get(), text_ranks_ ? text_ranks_->keys() : std::span<const KeyOrder::Key>(order_keys_), RunBatches(), std::span<const uint64_t>(batch_numbers_), order_rows_);
      }
      if (text_ranks_ && std::exchange(refuses_ranked_, false)) throw EngineError(ErrorCode::ResourceLimit, "a test has no memory for an index");
      const auto status = keys_->Step(order_.rows, parallel);
      if (keys_->has_index()) claims_.Needs(0);
      if (status == KeyOrder::Status::Parallel) return share(*keys_);
      sorted_ = status == KeyOrder::Status::Sorted;
      compared_ = status == KeyOrder::Status::TooLarge;
      if (compared_) keys_.reset();
    } else {
      compared_ = true;
      // A batch or batch count beyond 32 bits needs the comparison
      // sort. Complete any missing part of its index in bounded steps.
      if (!indexed_batches_ && !next_row_) order_.Reserve(RowsOf(RunBatches()));
      if (indexed_batches_ < RunBatches().size()) {
        const auto count = batches_[indexed_batches_].num_rows();
        const auto end = next_row_ + std::min<uint64_t>(count - next_row_, emit_chunk_rows_);
        for (; next_row_ < end; ++next_row_) order_.rows.push_back({indexed_batches_, next_row_});
        if (next_row_ == count) {
          ++indexed_batches_;
          next_row_ = 0;
        }
        return InvokeResult::Ready;
      }
      std::size_t comparisons = 0;
      sorted_ = order_.Step([&](const SortRow& left, const SortRow& right) {
        if (++comparisons % 4096 == 0 && query.IsTerminal())
          throw EngineError(ErrorCode::Cancelled, "sort cancelled");
        return Before(Columns(batches_[left.batch]), left.row, Columns(batches_[right.batch]), right.row,
                      std::tie(batch_numbers_[left.batch], left.row) < std::tie(batch_numbers_[right.batch], right.row));
      });
    }
    if (sorted_) claims_.Needs(0), text_ranks_.reset();
    if (sorted_ && !heap_ && !external_ && plan_->row_limit) KeepIndex(*plan_->row_limit);
    return InvokeResult::Ready;
  }

  // A step to give the texts of the keys their ranks, if they come from dictionaries and there is memory for it. False if all contexts
  // have slices to do before the next one.
  bool RankTexts(bool parallel) {
    try {
      if (!asked_for_ranks_) {
        asked_for_ranks_ = true;
        // A run goes to disk at once. It has the memory that it needs, and no more.
        if (external_ && external_->flush) return true;
        text_ranks_ = TextRanks::For(budget_, order_keys_, batches_, cut_.rows, order_rows_, [&](uint64_t bytes) {
          return SortMemory{*budget_, input_->channel.get()}.Free(claims_.OthersNeed()) / 2 >= BytesToOrder() + bytes;
        });
      }
      return !text_ranks_ || text_ranks_->done() || text_ranks_->Step(parallel) != KeyOrder::Status::Parallel;
    } catch (const EngineError& error) {
      if (error.code() != ErrorCode::ResourceLimit) throw;
      text_ranks_.reset();
      return true;
    }
  }

  // Makes the index as small as that of a heap, because the output needs room, too.
  void KeepIndex(uint64_t rows) {
    try {
      if (keys_) {
        if (rows < keys_->size()) keys_->Keep(static_cast<std::size_t>(rows));
      } else if (order_.rows.size() > rows) {
        const auto keep = static_cast<std::size_t>(rows);
        std::pmr::vector<SortRow>(order_.rows.begin(), order_.rows.begin() + keep, resource_.get()).swap(order_.rows);
      }
    } catch (const EngineError& error) {
      // The output may not fit either. The sort starts again if a heap of 64 bytes for each row takes less than this index
      // of 16 bytes for each. Otherwise the index stays as it is.
      if (error.code() != ErrorCode::ResourceLimit || rows < cut_.rows / 4) {
        sorted_ = false;
        throw;
      }
    }
  }

  InvokeResult OrderSlice(QueryState& query, std::size_t index) {
    // A context keeps a slice that needs more than one step.
    auto& slice = order_slices_[index];
    if (!slice) {
      // Acquire a slice before touching keys_. A late caller may find
      // the pass finished, or claim a slice of the next published pass.
      auto available = order_available_.load(std::memory_order_relaxed);
      do {
        if (!available) return InvokeResult::Waiting;
      } while (!order_available_.compare_exchange_weak(available, available - 1,
                    std::memory_order_acquire, std::memory_order_relaxed));
      slice = available;
    }
    ProfileScope phase(output_->op, "Sort.Radix");
    if (!(keys_ ? *keys_ : text_ranks_->order()).RunSlice(slice - 1)) return InvokeResult::Ready;
    slice = 0;
    // Context zero can resume Step once all writes are visible.
    if (order_remaining_.fetch_sub(1, std::memory_order_acq_rel) == 1) query.Wake();
    return InvokeResult::Ready;
  }

  struct EmitSlot {
    std::optional<Batch> batch;
    std::size_t begin = 0, count = 0;
    uint64_t ordinal = 0;
    bool active = false, ready = false;
  };

  InvokeResult Publish(Batch batch) {
    std::lock_guard lock(output_->mutex);
    if (output_->failed) return InvokeResult::Cancelled;
    output_->CountOutput(batch.num_rows());
    if (collect_) collected_.push_back(std::move(batch));
    else if (output_->max_buffered > 1) output_->PushBatch(std::move(batch));
    else output_->batch.emplace(std::move(batch));
    output_->Notify();
    return InvokeResult::Ready;
  }

  uint64_t EstimateEmitChunkBytes(std::size_t chunk_rows) const {
    const bool preserve_narrow = output_->internal_sink && !collect_;
    uint64_t sampled_rows = 0, sampled_bytes = 0;
    std::size_t sampled_batches = 0;
    for (const auto& batch : batches_) {
      const auto rows = batch.num_rows();
      if (!rows) continue;
      const auto cols = Columns(batch);
      for (std::size_t c = 0; c < plan_->schema.fields.size(); ++c) {
        const auto& field = plan_->schema.fields[c];
        const auto& col = cols[c];
        if (field.type.has_byte_offsets()) {
          sampled_bytes += AboutTextBytes(col, rows);
          sampled_bytes += rows * col.offset_width;
        } else if (field.type.is_nested()) {
          sampled_bytes += ColumnRangeBytes(field.type, col, 0, rows);
        } else if (field.type == Type::Boolean) {
          sampled_bytes += (rows + 7) / 8;
        } else {
          const uint64_t w = (preserve_narrow && col.value_width) ? col.value_width : ValueBitWidth(field.type) / 8;
          sampled_bytes += rows * w;
        }
        if (col.validity.size()) sampled_bytes += (rows + 7) / 8;
      }
      sampled_rows += rows;
      if (++sampled_batches == 16) break;
    }
    const uint64_t per_row = sampled_rows ? std::max<uint64_t>(8, (sampled_bytes + sampled_rows - 1) / sampled_rows) : 64;
    return per_row * chunk_rows;
  }

  // Finds the values of all batches once for all output batches. Without this, each of those looks at all input batches again, and
  // with more of these than output rows, it has to look up each row by itself. That took five times as long.
  void FindSources() {
    const auto& fields = plan_->schema.fields;
    const auto columns = std::ranges::count_if(fields, [](const Field& field) { return HasSources(field.type); });
    if (double(batches_.size() * columns * sizeof(StringGatherSource)) > double(budget_->state()->Room()) * addresses_) return;
    try {
      auto all = std::allocate_shared<SourceList>(ResourceAllocator<SourceList>(resource_), resource_.get());
      all->reserve(fields.size());
      for (std::size_t c = 0; c < fields.size(); ++c)
        all->push_back(HasSources(fields[c].type) ? SourcesOf(fields[c].type, batches_, c, resource_.get())
                                                  : ColumnSources(resource_.get()));
      sources_.Set(std::move(all));
    } catch (const EngineError& error) {
      if (error.code() != ErrorCode::ResourceLimit) throw;
    }
  }

  EmitMode StartEmit(QueryState& query) {
    const auto rows = keys_ ? keys_->size() : order_.rows.size();
    emit_output_rows_ = std::min<uint64_t>(plan_->row_limit.value_or(UINT64_MAX), rows);
    const std::size_t remaining = emit_output_rows_ > position_ ? static_cast<std::size_t>(emit_output_rows_ - position_) : 0;
    // A sort above this one must not take these rows for its own.
    if (external_ && remaining) output_->Hold(resource_, claims_.has());
    sources_.Drop();
    if (remaining > emit_chunk_rows_ && !(external_ && external_->final_merge)) FindSources();
    used_before_output_ = budget_->state()->Used();
    output_bytes_ = EstimateEmitChunkBytes(remaining);
    auto& chunk_rows = external_ ? external_->output_chunk_rows : emit_chunk_rows_;
    // The next stage needs memory too. A window keeps such a batch and makes results that can be as large.
    const auto most = std::min(budget_->state()->limit / 8, beyond_third_ ? kept_free_ / 4 : UINT64_MAX);
    if (const auto bytes = EstimateEmitChunkBytes(chunk_rows); bytes > most)
      chunk_rows = std::max<std::size_t>(1, static_cast<std::size_t>(double(chunk_rows) * double(most) / double(bytes)));
    const std::size_t chunk = chunk_rows;
    if (contexts_ <= 1 || remaining <= chunk || (external_ && external_->final_merge)) {
      emit_mode_.store(EmitMode::Serial, std::memory_order_release);
      return EmitMode::Serial;
    }
    const std::size_t chunks = (remaining + chunk - 1) / chunk;
    const uint64_t headroom = budget_->state()->Room();
    const bool has_strings = std::ranges::any_of(plan_->schema.fields, [](const Field& f) {
      return f.type.has_byte_offsets();
    });
    const uint64_t scratch_per_worker = has_strings ? (uint64_t(chunk) * 16 + (64ULL << 10)) : (64ULL << 10);
    const uint64_t per_worker = EstimateEmitChunkBytes(chunk) + scratch_per_worker;
    const uint64_t usable = headroom / 2;
    const std::size_t budget_slots = per_worker ? static_cast<std::size_t>(usable / per_worker) : contexts_ * 2;
    const std::size_t workers = std::min({contexts_, chunks, budget_slots});
    if (workers < 2) {
      emit_mode_.store(EmitMode::Serial, std::memory_order_release);
      return EmitMode::Serial;
    }
    try {
      emit_resources_.clear();
      emit_resources_.reserve(workers);
      for (std::size_t i = 0; i < workers; ++i)
        emit_resources_.push_back(std::make_shared<BudgetResource>(budget_));
      emit_workers_ = workers;
      emit_chunk_rows_ = chunk;
      emit_start_pos_ = static_cast<std::size_t>(position_);
      emit_total_chunks_ = chunks;
      emit_in_flight_ = 0;
      emit_serial_fallback_ = false;
      emit_finishing_ = false;
      emit_ring_waiters_ = false;
      if (collect_) {
        collected_.reserve(collected_.size() + chunks);
        emit_collected_.assign(chunks, std::nullopt);
        emit_next_chunk_ = 0;
        emit_done_chunks_ = 0;
        emit_rewind_chunk_ = SIZE_MAX;
        emit_mode_.store(EmitMode::ParallelCollect, std::memory_order_release);
      } else {
        const std::size_t ring_size = std::clamp<std::size_t>(budget_slots, workers, std::min(chunks, workers * 2));
        emit_ring_.assign(ring_size, EmitSlot{});
        emit_next_pos_ = static_cast<std::size_t>(position_);
        emit_next_ordinal_ = 0;
        emit_drain_ordinal_ = 0;
        emit_rewind_ordinal_ = UINT64_MAX;
        emit_rewind_pos_ = 0;
        emit_mode_.store(EmitMode::ParallelStream, std::memory_order_release);
      }
    } catch (const EngineError& error) {
      if (error.code() != ErrorCode::ResourceLimit) throw;
      std::pmr::vector<std::optional<Batch>>(collected_resource_.get()).swap(emit_collected_);
      std::pmr::vector<EmitSlot>(resource_.get()).swap(emit_ring_);
      std::pmr::vector<std::shared_ptr<BudgetResource>>(resource_.get()).swap(emit_resources_);
      emit_mode_.store(EmitMode::Serial, std::memory_order_release);
      return EmitMode::Serial;
    }
    query.Wake();
    return emit_mode_.load(std::memory_order_acquire);
  }

  void ReleaseEmitInputs() {
    if (external_) output_->ReleaseBatches();
    claims_.Has(0);
    keys_.reset();
    std::pmr::vector<std::optional<Batch>>(collected_resource_.get()).swap(emit_collected_);
    std::pmr::vector<EmitSlot>(resource_.get()).swap(emit_ring_);
    std::pmr::vector<std::shared_ptr<BudgetResource>>(resource_.get()).swap(emit_resources_);
    std::pmr::vector<uint64_t>(resource_.get()).swap(batch_numbers_);
    sources_.Drop();
    batches_.clear();
    std::pmr::vector<Batch>(resource_.get()).swap(batches_);
    std::pmr::vector<SortRow>(resource_.get()).swap(order_.rows);
  }

  InvokeResult StopEmit() {
    const auto mode = emit_mode_.load(std::memory_order_acquire);
    if (mode == EmitMode::ParallelCollect || mode == EmitMode::ParallelStream) {
      bool release = false;
      {
        std::lock_guard lock(emit_mutex_);
        if (emit_in_flight_ == 0 && !emit_finishing_) {
          emit_finishing_ = true;
          emit_mode_.store(EmitMode::Done, std::memory_order_release);
          release = true;
        }
      }
      if (release) ReleaseEmitInputs();
    }
    return InvokeResult::Finished;
  }

  // Calls `visit` with some of the rows in their order.
  template <class Visit>
  auto WithRows(std::size_t begin, std::size_t count, Visit visit) const {
    if (!keys_) return visit(std::span(order_.rows).subspan(begin, count));
    if (keys_->compact()) return visit(keys_->compact_rows(begin, count));
    return visit(keys_->wide_rows().subspan(begin, count));
  }

  Batch MaterializeRange(std::pmr::memory_resource* resource, std::size_t begin, std::size_t count) {
    const auto sources = sources_.Get();
    return WithRows(begin, count, [&](const auto& rows) {
      return GatherRows(budget_, resource, plan_->schema, batches_, rows, output_->internal_sink && !collect_, sources.get());
    });
  }

  // What a batch takes of the memory of the query. Columns of a table do not count.
  uint64_t OwnBytes(const Batch& batch) const {
    const auto columns = Columns(batch);
    const auto rows = batch.num_rows();
    uint64_t bytes = 0;
    for (std::size_t c = 0; rows && c < plan_->schema.fields.size(); ++c) {
      const auto type = plan_->schema.fields[c].type;
      const auto& column = columns[c];
      if (!column.ChargedTo(*budget_)) continue;
      if (type.is_nested()) bytes += ColumnRangeBytes(type, column, 0, rows);
      else if (Dictionary(column)) bytes += rows * sizeof(uint32_t);  // The entries are not its own.
      else if (type.has_byte_offsets())
        bytes += StringOffset(column, column.offset + rows) - StringOffset(column, column.offset) + rows * column.offset_width;
      else bytes += rows * (column.value_width ? column.value_width : (ValueBitWidth(type) + 7) / 8);
    }
    return bytes;
  }

  uint64_t OwnBytes(std::span<const Batch> batches) const {
    BatchesAddedUp().fetch_add(batches.size(), std::memory_order_relaxed);
    uint64_t bytes = 0;
    for (const auto& batch : batches) bytes += OwnBytes(batch);
    return bytes;
  }

  // Whether to write the rest of the rows to disk although it has its order. All rows take their memory until the last one is
  // out, and the stages above can need it, for example a window that keeps a large partition. They do not ask before: a list
  // that is full asks for twice its size at once. So as much has to be free as that would be if all that they have taken since
  // the first row were one list. If there is no stage above and the rows make a table, that needs room for the others of them.
  // A sort that has a third of the memory or less never gives way.
  bool GivesWay() const {
    return beyond_third_ && budget_->state()->StaysShort([&] { return LeavesTooLittle(); });
  }
  bool LeavesTooLittle() const {
    const SortMemory memory{*budget_, input_->channel.get()};
    const auto used = budget_->state()->Used(), kept = std::min(kept_free_, memory.Rest() / 8);
    const auto taken = used > used_before_output_ ? used - used_before_output_ : 0;
    const auto grows = collect_ ? kept + output_bytes_ - std::min(output_bytes_, taken) : std::max(kept, 2 * taken);
    return memory.Free(claims_.OthersNeed()) < grows;
  }

  // They make a run like any other, and the last one. So it only has to be read. The rows before an offset are not in it.
  void WriteRest() {
    external_->run_position = static_cast<std::size_t>(std::min<uint64_t>(position_, emit_output_rows_));
    offset_ = 0;
    if (split_.active) EndKeeping(batches_.size());
    external_->flush = true;
    run_batches_ = batches_.size();
    position_ = emit_output_rows_ = 0;
    sources_.Drop();
    emit_mode_.store(EmitMode::Pending, std::memory_order_release);
  }

  InvokeResult ParallelCollectStep(QueryState& query, std::size_t index) {
    if (index >= emit_workers_) return InvokeResult::Waiting;
    std::size_t chunk_id = SIZE_MAX;
    bool transition_serial = false;
    std::vector<Batch> discards;
    {
      std::lock_guard lock(emit_mutex_);
      const auto mode = emit_mode_.load(std::memory_order_acquire);
      if (mode == EmitMode::Done) return InvokeResult::Waiting;
      if (mode == EmitMode::Files) return index == 0 ? InvokeResult::Ready : InvokeResult::Waiting;
      if (mode == EmitMode::Serial) return index == 0 ? InvokeResult::Ready : InvokeResult::Waiting;
      if (output_->failed) return InvokeResult::Cancelled;
      if (emit_finishing_) return InvokeResult::Waiting;
      if (emit_serial_fallback_) {
        if (emit_in_flight_ == 0 && !emit_finishing_) {
          FinishCollectSerialFallbackLocked(discards);
          transition_serial = true;
        }
      } else if (emit_next_chunk_ < emit_total_chunks_) {
        chunk_id = emit_next_chunk_++;
        ++emit_in_flight_;
      }
    }
    if (transition_serial) return CompleteSerialFallback(query, index, discards);
    discards.clear();
    if (chunk_id == SIZE_MAX) return InvokeResult::Waiting;

    struct InFlightGuard {
      SortState& self;
      QueryState& query;
      bool active = true;
      ~InFlightGuard() {
        if (!active) return;
        {
          std::lock_guard lock(self.emit_mutex_);
          if (self.emit_in_flight_) --self.emit_in_flight_;
        }
        query.Wake();
      }
    } guard{*this, query};

    const std::size_t begin = emit_start_pos_ + chunk_id * emit_chunk_rows_;
    const std::size_t count = std::min(emit_chunk_rows_, emit_output_rows_ - begin);
    std::optional<Batch> batch;
    bool hit_limit = false;
    {
      ProfileScope phase(output_->op, "Sort.Materialize");
      try {
        hit_limit = GivesWay();
        if (!hit_limit) batch.emplace(MaterializeRange(emit_resources_[index].get(), begin, count));
      } catch (const EngineError& error) {
        if (error.code() != ErrorCode::ResourceLimit) throw;
        hit_limit = true;
      }
    }

    bool finish_table = false;
    bool more = false;
    bool stopped_release = false;
    bool cancelled = false;
    bool deferred_discard = false;
    {
      std::lock_guard lock(emit_mutex_);
      if (output_->failed || query.IsTerminal()) {
        guard.active = false;
        --emit_in_flight_;
        cancelled = true;
        if (batch) {
          discards.push_back(*batch);
          batch.reset();
        }
      } else if (output_->stopped) {
        guard.active = false;
        --emit_in_flight_;
        if (batch) {
          discards.push_back(*batch);
          batch.reset();
        }
        if (emit_in_flight_ == 0 && !emit_finishing_) {
          emit_finishing_ = true;
          emit_mode_.store(EmitMode::Done, std::memory_order_release);
          stopped_release = true;
        }
      } else if (hit_limit || emit_serial_fallback_) {
        if (hit_limit) {
          emit_serial_fallback_ = true;
          if (chunk_id < emit_rewind_chunk_) {
            const std::size_t prev = std::min(emit_rewind_chunk_, emit_collected_.size());
            emit_rewind_chunk_ = chunk_id;
            for (std::size_t c = chunk_id; c < prev; ++c) {
              if (emit_collected_[c]) {
                discards.push_back(*emit_collected_[c]);
                emit_collected_[c].reset();
              }
            }
          }
        } else if (chunk_id < emit_rewind_chunk_) {
          emit_collected_[chunk_id].emplace(*batch);
          batch.reset();
        } else {
          discards.push_back(*batch);
          batch.reset();
        }
        if (emit_in_flight_ == 1 && !emit_finishing_) {
          guard.active = false;
          --emit_in_flight_;
          FinishCollectSerialFallbackLocked(discards);
          transition_serial = true;
        } else if (!discards.empty()) {
          // Keep emit_in_flight_ held until discarded batches release their
          // budget outside locks so serial retry cannot start early.
          deferred_discard = true;
        } else {
          guard.active = false;
          --emit_in_flight_;
        }
      } else {
        guard.active = false;
        --emit_in_flight_;
        emit_collected_[chunk_id].emplace(*batch);
        batch.reset();
        const std::size_t done = ++emit_done_chunks_;
        if (done == emit_total_chunks_ && !emit_finishing_) {
          emit_finishing_ = true;
          finish_table = true;
        } else {
          more = emit_next_chunk_ < emit_total_chunks_;
        }
      }
    }
    if (deferred_discard) {
      discards.clear();
      {
        std::lock_guard lock(emit_mutex_);
        guard.active = false;
        --emit_in_flight_;
        if (output_->failed || query.IsTerminal()) {
          cancelled = true;
        } else if (output_->stopped) {
          if (emit_in_flight_ == 0 && !emit_finishing_) {
            emit_finishing_ = true;
            emit_mode_.store(EmitMode::Done, std::memory_order_release);
            stopped_release = true;
          }
        } else if (emit_serial_fallback_ && emit_in_flight_ == 0 && !emit_finishing_) {
          FinishCollectSerialFallbackLocked(discards);
          transition_serial = true;
        }
      }
    }
    if (transition_serial) return CompleteSerialFallback(query, index, discards);
    discards.clear();
    if (cancelled) return InvokeResult::Cancelled;
    if (stopped_release) {
      ReleaseEmitInputs();
      return InvokeResult::Finished;
    }
    if (finish_table) {
      collected_.reserve(collected_.size() + emit_collected_.size());
      for (auto& slot : emit_collected_) {
        if (slot) {
          output_->CountOutput(slot->num_rows());
          collected_.push_back(*slot);
          slot.reset();
        }
      }
      ReleaseEmitInputs();
      if (query.IsTerminal()) return InvokeResult::Cancelled;
      if (external_ && !external_->runs.empty()) {
        emit_mode_.store(EmitMode::Files, std::memory_order_release);
        query.Wake();
        return InvokeResult::Waiting;
      }
      auto table = MakeTable(plan_->schema, collected_resource_, std::move(collected_));
      {
        std::lock_guard lock(output_->mutex);
        if (output_->failed) return InvokeResult::Cancelled;
        output_->table.emplace(std::move(table));
        published_ = true;
        emit_mode_.store(EmitMode::Done, std::memory_order_release);
        output_->Notify();
      }
      query.Wake();
      return InvokeResult::Waiting;
    }
    if (output_->stopped) return InvokeResult::Finished;
    return more ? InvokeResult::Ready : InvokeResult::Waiting;
  }

  // Keeps emit_mode_ in the parallel state with emit_finishing_ = true until
  // CompleteSerialFallback releases all discarded batches and scratch outside
  // locks, preventing context 0 from starting serial emit before budget frees.
  void FinishCollectSerialFallbackLocked(std::vector<Batch>& discards) {
    emit_finishing_ = true;
    const std::size_t keep = std::min(emit_rewind_chunk_, emit_collected_.size());
    for (std::size_t c = 0; c < keep; ++c) {
      if (emit_collected_[c]) {
        output_->CountOutput(emit_collected_[c]->num_rows());
        collected_.push_back(*emit_collected_[c]);
        emit_collected_[c].reset();
      }
    }
    for (std::size_t c = keep; c < emit_collected_.size(); ++c) {
      if (emit_collected_[c]) {
        discards.push_back(*emit_collected_[c]);
        emit_collected_[c].reset();
      }
    }
    position_ = emit_start_pos_ + keep * emit_chunk_rows_;
    if (external_ && emit_chunk_rows_ > 1) external_->output_chunk_rows = emit_chunk_rows_ / 2;
  }

  InvokeResult CompleteSerialFallback(QueryState& query, std::size_t index,
                                      std::vector<Batch>& discards) {
    discards.clear();
    std::pmr::vector<std::optional<Batch>>(collected_resource_.get()).swap(emit_collected_);
    std::pmr::vector<EmitSlot>(resource_.get()).swap(emit_ring_);
    std::pmr::vector<std::shared_ptr<BudgetResource>>(resource_.get()).swap(emit_resources_);
    sources_.Drop();
    if (query.IsTerminal()) return InvokeResult::Cancelled;
    emit_mode_.store(EmitMode::Serial, std::memory_order_release);
    query.Wake();
    return index == 0 ? InvokeResult::Ready : InvokeResult::Waiting;
  }

  void DrainRingLocked(bool& drained_any, bool& output_blocked, bool& output_failed) {
    const std::size_t ring_size = emit_ring_.size();
    const bool multi = output_->max_buffered > 1;
    while (emit_drain_ordinal_ < emit_next_ordinal_) {
      if (emit_serial_fallback_ && emit_drain_ordinal_ >= emit_rewind_ordinal_) break;
      auto& slot = emit_ring_[emit_drain_ordinal_ % ring_size];
      if (!slot.active || !slot.ready || slot.ordinal != emit_drain_ordinal_) break;
      {
        std::lock_guard out_lock(output_->mutex);
        if (output_->failed) { output_failed = true; return; }
        const bool full = multi ? output_->Full() : output_->batch.has_value();
        if (full) {
          output_->BlockProducer();
          output_blocked = true;
          return;
        }
        output_->CountOutput(slot.batch->num_rows());
        if (multi) output_->PushBatch(*slot.batch);
        else output_->batch.emplace(*slot.batch);
        slot.batch.reset();
        output_->Notify();
      }
      slot = {};
      ++emit_drain_ordinal_;
      drained_any = true;
    }
  }

  void FinishStreamSerialFallbackLocked(std::vector<Batch>& discards) {
    emit_finishing_ = true;
    for (auto& slot : emit_ring_) {
      if (slot.batch) {
        discards.push_back(*slot.batch);
        slot.batch.reset();
      }
      slot = {};
    }
    position_ = emit_rewind_pos_;
    if (external_ && emit_chunk_rows_ > 1) external_->output_chunk_rows = emit_chunk_rows_ / 2;
  }

  InvokeResult FinishParallelStream(QueryState& query) {
    ReleaseEmitInputs();
    if (query.IsTerminal()) return InvokeResult::Cancelled;
    if (external_ && !external_->runs.empty()) {
      emit_mode_.store(EmitMode::Files, std::memory_order_release);
      query.Wake();
      return InvokeResult::Waiting;
    }
    {
      std::lock_guard lock(output_->mutex);
      if (output_->failed) return InvokeResult::Cancelled;
      output_->finished = true;
      emit_mode_.store(EmitMode::Done, std::memory_order_release);
      output_->Notify();
    }
    query.Wake();
    return InvokeResult::Finished;
  }

  InvokeResult ParallelStreamStep(QueryState& query, std::size_t index) {
    if (index >= emit_workers_) {
      return emit_mode_.load(std::memory_order_acquire) == EmitMode::Done
          ? InvokeResult::Finished : InvokeResult::Waiting;
    }
    bool claimed = false, drained_any = false, output_blocked = false, output_failed = false;
    bool finish_stream = false, transition_serial = false, wake_peers = false;
    std::size_t begin = 0, count = 0;
    uint64_t ord = 0;
    std::vector<Batch> discards;
    {
      std::lock_guard lock(emit_mutex_);
      const auto mode = emit_mode_.load(std::memory_order_acquire);
      if (mode == EmitMode::Done) return InvokeResult::Finished;
      if (mode == EmitMode::Files) return index == 0 ? InvokeResult::Ready : InvokeResult::Waiting;
      if (mode == EmitMode::Serial) return index == 0 ? InvokeResult::Ready : InvokeResult::Waiting;
      if (emit_finishing_) return InvokeResult::Waiting;
      DrainRingLocked(drained_any, output_blocked, output_failed);
      if (output_failed) return InvokeResult::Cancelled;
      if (emit_serial_fallback_) {
        if (emit_in_flight_ == 0 && emit_drain_ordinal_ == emit_rewind_ordinal_ && !emit_finishing_) {
          FinishStreamSerialFallbackLocked(discards);
          transition_serial = true;
        }
      } else if (emit_next_pos_ == emit_output_rows_ &&
                 emit_drain_ordinal_ == emit_next_ordinal_ && emit_in_flight_ == 0) {
        bool consumer_busy = false;
        if (!output_->internal_sink) {
          std::lock_guard out_lock(output_->mutex);
          if (output_->failed) return InvokeResult::Cancelled;
          if (output_->batch) {
            output_->BlockProducer();
            consumer_busy = true;
          }
        }
        if (consumer_busy) {
          output_blocked = true;
        } else {
          emit_finishing_ = true;
          finish_stream = true;
        }
      } else if (emit_next_pos_ < emit_output_rows_ &&
                 (emit_next_ordinal_ - emit_drain_ordinal_) < emit_ring_.size()) {
        ord = emit_next_ordinal_++;
        begin = emit_next_pos_;
        count = std::min(emit_chunk_rows_, emit_output_rows_ - begin);
        emit_next_pos_ += count;
        emit_ring_[ord % emit_ring_.size()] = {std::nullopt, begin, count, ord, true, false};
        ++emit_in_flight_;
        claimed = true;
      } else if (emit_next_pos_ < emit_output_rows_) {
        emit_ring_waiters_ = true;
      }
      if (drained_any && emit_ring_waiters_ &&
          (emit_next_ordinal_ - emit_drain_ordinal_) < emit_ring_.size()) {
        emit_ring_waiters_ = false;
        wake_peers = true;
      }
    }
    if (transition_serial) return CompleteSerialFallback(query, index, discards);
    discards.clear();
    if (wake_peers) query.Wake();
    if (finish_stream) return FinishParallelStream(query);
    if (!claimed) {
      if (output_blocked) return InvokeResult::OutputBlocked;
      return InvokeResult::Waiting;
    }

    struct InFlightGuard {
      SortState& self;
      QueryState& query;
      uint64_t ord;
      bool active = true;
      bool clear_slot = true;
      ~InFlightGuard() {
        if (!active) return;
        {
          std::lock_guard lock(self.emit_mutex_);
          if (self.emit_in_flight_) --self.emit_in_flight_;
          if (clear_slot && !self.emit_ring_.empty()) self.emit_ring_[ord % self.emit_ring_.size()] = {};
        }
        query.Wake();
      }
    } guard{*this, query, ord};

    std::optional<Batch> batch;
    bool hit_limit = false;
    {
      ProfileScope phase(output_->op, "Sort.Materialize");
      try {
        hit_limit = GivesWay();
        if (!hit_limit) batch.emplace(MaterializeRange(emit_resources_[index].get(), begin, count));
      } catch (const EngineError& error) {
        if (error.code() != ErrorCode::ResourceLimit) throw;
        hit_limit = true;
      }
    }

    bool can_continue = false, stopped_release = false, cancelled = false;
    bool deferred_discard = false;
    drained_any = false;
    output_blocked = false;
    output_failed = false;
    wake_peers = false;
    {
      std::lock_guard lock(emit_mutex_);
      guard.clear_slot = false;
      auto& slot = emit_ring_[ord % emit_ring_.size()];
      const bool stopped = output_->stopped.load(std::memory_order_acquire);
      if (output_->failed || query.IsTerminal()) {
        slot = {};
        if (batch) {
          discards.push_back(*batch);
          batch.reset();
        }
        cancelled = true;
      } else if (stopped) {
        slot = {};
        if (batch) {
          discards.push_back(*batch);
          batch.reset();
        }
        guard.active = false;
        --emit_in_flight_;
        if (emit_in_flight_ == 0 && !emit_finishing_) {
          emit_finishing_ = true;
          emit_mode_.store(EmitMode::Done, std::memory_order_release);
          stopped_release = true;
        }
      } else if (hit_limit) {
        slot = {};
        emit_serial_fallback_ = true;
        if (ord < emit_rewind_ordinal_) {
          emit_rewind_ordinal_ = ord;
          emit_rewind_pos_ = begin;
          for (auto& s : emit_ring_) {
            if (s.active && s.ready && s.ordinal >= emit_rewind_ordinal_) {
              if (s.batch) {
                discards.push_back(*s.batch);
                s.batch.reset();
              }
              s = {};
            }
          }
        }
      } else if (emit_serial_fallback_ && ord >= emit_rewind_ordinal_) {
        slot = {};
        discards.push_back(*batch);
        batch.reset();
      } else {
        slot.batch.emplace(*batch);
        batch.reset();
        slot.ready = true;
      }
      if (cancelled) {
        guard.active = false;
        --emit_in_flight_;
      } else if (!stopped) {
        DrainRingLocked(drained_any, output_blocked, output_failed);
        if (output_failed) {
          guard.active = false;
          --emit_in_flight_;
          cancelled = true;
        } else if (emit_serial_fallback_) {
          if (emit_in_flight_ == 1 && emit_drain_ordinal_ == emit_rewind_ordinal_ && !emit_finishing_) {
            guard.active = false;
            --emit_in_flight_;
            FinishStreamSerialFallbackLocked(discards);
            transition_serial = true;
          } else if (!discards.empty()) {
            // Keep emit_in_flight_ held until discarded batches release their
            // budget outside locks so serial retry cannot start early.
            deferred_discard = true;
          } else {
            guard.active = false;
            --emit_in_flight_;
          }
        } else {
          guard.active = false;
          --emit_in_flight_;
          if (emit_next_pos_ == emit_output_rows_ &&
              emit_drain_ordinal_ == emit_next_ordinal_ && emit_in_flight_ == 0 && !emit_finishing_) {
            bool consumer_busy = false;
            if (!output_->internal_sink) {
              std::lock_guard out_lock(output_->mutex);
              if (output_->failed) {
                cancelled = true;
              } else if (output_->batch) {
                output_->BlockProducer();
                consumer_busy = true;
              }
            }
            if (!cancelled) {
              if (consumer_busy) {
                output_blocked = true;
              } else {
                emit_finishing_ = true;
                finish_stream = true;
              }
            }
          } else {
            can_continue = emit_next_pos_ < emit_output_rows_ &&
                (emit_next_ordinal_ - emit_drain_ordinal_) < emit_ring_.size();
            if (!can_continue && emit_next_pos_ < emit_output_rows_) emit_ring_waiters_ = true;
            if (drained_any && emit_ring_waiters_ &&
                (emit_next_ordinal_ - emit_drain_ordinal_) < emit_ring_.size()) {
              emit_ring_waiters_ = false;
              wake_peers = true;
            }
          }
        }
      }
    }
    if (deferred_discard) {
      discards.clear();
      {
        std::lock_guard lock(emit_mutex_);
        guard.active = false;
        --emit_in_flight_;
        if (output_->failed || query.IsTerminal()) {
          cancelled = true;
        } else if (output_->stopped) {
          if (emit_in_flight_ == 0 && !emit_finishing_) {
            emit_finishing_ = true;
            emit_mode_.store(EmitMode::Done, std::memory_order_release);
            stopped_release = true;
          }
        } else {
          drained_any = false;
          output_blocked = false;
          DrainRingLocked(drained_any, output_blocked, output_failed);
          if (output_failed) {
            cancelled = true;
          } else if (emit_serial_fallback_ && emit_in_flight_ == 0 &&
                     emit_drain_ordinal_ == emit_rewind_ordinal_ && !emit_finishing_) {
            FinishStreamSerialFallbackLocked(discards);
            transition_serial = true;
          }
        }
      }
    }
    if (transition_serial) return CompleteSerialFallback(query, index, discards);
    discards.clear();
    if (cancelled) return InvokeResult::Cancelled;
    if (stopped_release) {
      ReleaseEmitInputs();
      return InvokeResult::Finished;
    }
    if (finish_stream) return FinishParallelStream(query);
    if (output_->stopped) return InvokeResult::Finished;
    if (wake_peers) query.Wake();
    if (can_continue) return InvokeResult::Ready;
    if (output_blocked) return InvokeResult::OutputBlocked;
    return InvokeResult::Waiting;
  }

  void FinishIndex() {
    heap_size_ = order_.rows.size();
    if (order_.rows.size() < RowOrder::run_rows) ranks_.reset();
    if (ranks_ && !GetsMemory([&] {
          if (unordered_input_ && batches_.size() > 1) ranks_->OrderBatches(batches_, batch_numbers_);
          ranks_->Finish(*plan_);
        })) DropRanks();
  }

  // The rows that wait to be ordered, or that a heap has.
  uint64_t Collected() const { return heap_ ? order_.rows.size() : cut_.rows; }

  // False if the keys have too many values for a dictionary sort, or if there is no memory for its codes and its index. The
  // sort can do without them.
  bool AddToRanks(size_t index) {
    bool few = true;
    const bool fits = GetsMemory([&] {
      few = ranks_->Append(*plan_, batches_[index]);
      for (uint64_t row = 0; few && row < batches_[index].num_rows(); ++row) order_.rows.push_back({index, row});
    });
    indexed_batches_ = batches_.size();
    return few && fits;
  }

  // Whether there was memory for all that `take` asks for.
  template <class Take>
  static bool GetsMemory(const Take& take) {
    try {
      take();
      return true;
    } catch (const EngineError& error) {
      if (error.code() != ErrorCode::ResourceLimit) throw;
      return false;
    }
  }

  void DropRanks() {
    ranks_.reset();
    std::pmr::vector<SortRow>(resource_.get()).swap(order_.rows);
    indexed_batches_ = 0;
  }

  // Takes the memory for an index of the rows, although nothing writes to it before the last one is there. So the stages below
  // see early how much of it the sort needs. A scan, for example, reads ahead if there is room.
  void TakeIndex() {
    if (cut_.rows <= order_.rows.capacity()) return;
    std::pmr::vector<SortRow>(resource_.get()).swap(order_.rows);
    (void)GetsMemory([&] { order_.rows.reserve(std::bit_ceil(cut_.rows)); });  // If it does not, the rows go to disk.
  }
  uint64_t IndexBytes() const { return order_.rows.capacity() * sizeof(SortRow); }

  // What it takes to order the rows, beside what the sort has already. That is an index and as much again to move its entries,
  // and the index that it has goes first. The codes and the index of a dictionary sort are vectors, which can double with the
  // next batch and stand beside their copies then. That is less with a library that lets vectors grow by half.
  uint64_t BytesToOrder() const {
    const auto bytes = cut_.rows * sizeof(SortRow);
    return ranks_ ? 3 * bytes : 2 * bytes - std::min(2 * bytes, IndexBytes());
  }

  // Whether the rows go to disk before more of them come. While a query uses less than a third of its memory, there is
  // nothing to decide. After that a sort stays in memory as long as it can order its rows there and enough stays free. But
  // once any stage has written to disk, it goes by the third alone: a join, for example, can need more for its next part than
  // it has now. `more` is what the last batch will take.
  bool GoesToDisk(uint64_t more = 0) {
    const SortMemory memory{*budget_, input_->channel.get()};
    claims_.Needs(BytesToOrder() + more);
    const auto index = IndexBytes() + (ranks_ ? ranks_->bytes() : 0), used = budget_->state()->Used(), below = Below();
    most_below_ = std::max(most_below_, below);
    beyond_third_ = memory.Short(cut_.rows) || (more && used + more >= budget_->state()->limit / 3);
    if (!beyond_third_) return false;
    if (budget_->state()->on_disk.load(std::memory_order_relaxed)) return true;  // The last rows of a split do not count.
    // With long texts one batch can be most of what the stages below have. They make the next one out of another, and it takes a
    // copy to write one. With twice a batch, such queries failed.
    const auto kept = std::max({kept_free_, BelowCanTake(below), 4 * OwnBytes(batches_.empty() ? split_.last.back() : batches_.back())});
    const auto free = memory.Free(claims_.OthersNeed());
    if (BytesToOrder() + more + kept <= free) return false;
    if (!ranks_ || 2 * cut_.rows * sizeof(SortRow) + kept > free + index) return true;
    DropRanks();
    TakeIndex();
    claims_.Needs(BytesToOrder());
    return false;
  }

  // What a batch takes beside its buffers.
  uint64_t NoteBytes() const { return 64 + plan_->schema.fields.size() * sizeof(Column); }

  // Calls `visit` with each allocation of a batch that counts towards the memory of the query, and its bytes. A view without any bytes
  // keeps its allocation, too.
  template <class Visit>
  void VisitAllocations(std::span<const Column> columns, const Visit& visit) const {
    for (const auto& column : columns) {
      for (const auto* buffer : {&column.values, &column.validity, &column.offsets})
        if (buffer->capacity() && buffer->ChargedTo(*budget_)) visit(buffer->storage().origin, buffer->capacity());
      if (!column.children) continue;
      visit(column.children.get(), sizeof(NestedColumns) + column.children->columns.size() * sizeof(Column));
      VisitAllocations(column.children->columns, visit);
    }
  }

  // Notes what a new batch keeps in memory. That can be much more than its rows: a few of them can be a part of a large page.
  void Keeps(const Batch& batch) {
    if (!external_ || !plan_->row_limit) return;
    kept_most_ += NoteBytes();
    VisitAllocations(Columns(batch), [&](const void*, uint64_t bytes) { kept_most_ += bytes; });
  }

  // Whether hardly more memory would be free if the rows went to disk. The pages of a scan can take most of the memory of a query, and
  // then a sort with a limit wrote each batch as a run, although all its rows took less than a megabyte.
  bool FreesLittle() {
    if (!plan_->row_limit || split_.active) return false;
    const auto little = SortMemory{*budget_, input_->channel.get()}.Free(claims_.OthersNeed()) / 8;
    const auto index = IndexBytes() + (ranks_ ? ranks_->bytes() : 0) + BytesToOrder();
    // With so little memory that this is only a few blocks of a run, a query can fail for it.
    if (index > little || little < 8 * piece_bytes_) return false;
    // While a heap is in the middle of a batch, that stays in memory anyway.
    if (index + kept_most_ <= little || (heap_ && pending_)) return true;
    // Two batches can share a page, and the heap can have let go of others. To count takes a while, so there has to be room for more
    // batches after that.
    return GetsMemory([&] {
      std::pmr::vector<std::pair<const void*, uint64_t>> kept(resource_.get());
      uint64_t lists = 0;
      const Batch* last = nullptr;
      for (const auto& batch : batches_) {
        if (last && Columns(*last).data() == Columns(batch).data()) continue;  // A heap has a batch once for each row.
        last = &batch;
        lists += NoteBytes();
        VisitAllocations(Columns(batch), [&](const void* origin, uint64_t bytes) { kept.emplace_back(origin, bytes); });
      }
      BatchesAddedUp().fetch_add(batches_.size(), std::memory_order_relaxed);
      std::ranges::sort(kept);
      kept_most_ = lists;
      for (std::size_t i = 0; i < kept.size(); ++i)
        if (!i || kept[i].first != kept[i - 1].first) kept_most_ += kept[i].second;
    }) && index + kept_most_ <= little / 2;
  }

  // What the stages below hold, apart from the batches that wait for this one.
  uint64_t Below() const {
    const auto index = IndexBytes() + (ranks_ ? ranks_->bytes() : 0) + (keys_ ? keys_->bytes() : 0);
    const auto used = budget_->state()->Used(), known = claims_.AllHave() + index + input_->channel->Held();
    return used > known ? used - known : 0;
  }
  // They can take as much again as they once did, and also twice that.
  uint64_t BelowCanTake(uint64_t below) const { return 2 * std::max(most_below_, below) - below; }
  // What has to stay free while several contexts make a run. The stages below go on meanwhile, also in the contexts that help.
  uint64_t KeptForRun() const { return std::max(std::min(kept_free_, budget_->state()->limit / 8), input_finished_ ? 0 : BelowCanTake(Below())); }

  // How many rows of the next batch the sort can take. The batches of a table can be longer than any index. The codes and the
  // index of a dictionary sort take up to 96 bytes for a row while they grow and at the end, and any other index up to 32.
  uint64_t RowsWithRoom() const {
    const auto usual = budget_->state()->limit / (8 * sizeof(SortRow));
    uint64_t rows = usual > cut_.rows ? usual - cut_.rows : 0;
    if (!budget_->state()->on_disk.load(std::memory_order_relaxed)) {
      const auto free = SortMemory{*budget_, input_->channel.get()}.Free(claims_.OthersNeed()), taken = BytesToOrder() + kept_free_;
      if (free > taken) rows = std::max(rows, (free - taken) / (ranks_ ? 96 : 2 * sizeof(SortRow)));
    }
    return std::max<uint64_t>(rows, 1);
  }

  // Writes all rows to disk. The memory to order them comes in this step, before a stage below can take more. If there is not
  // enough for all of them, some go first. WriteRun begins again with the others.
  void BeginRun(std::size_t batches = SIZE_MAX) {
    if (batches == SIZE_MAX) FinishIndex();
    external_->flush = true;
    external_->together = false;
    if (heap_) return;
    run_batches_ = std::min(batches, batches_.size());
    if (ranks_ && !GetsMemory([&] { ranks_->Reserve(cut_.rows); })) DropRanks();
    if (ranks_) return;
    ReserveLargestRun();
    if (contexts_ == 1 || input_finished_ || !KeyOrder::Supports(order_keys_)) return;
    // The index of all rows can leave too little for the other contexts, and then this one orders the run alone. That took most of
    // the time of a sort that just misses its memory, because its one run is as large as the memory. So fewer rows go at once.
    const auto most = run_batches_;
    const auto few = 4 * contexts_ * order_rows_;  // Less is quick for one context as well.
    while (!(external_->together = SortMemory{*budget_, input_->channel.get()}.Free(claims_.OthersNeed()) >= KeptForRun())) {
      ForgetOrder();
      const auto half = (run_batches_ + 1) / 2;
      if (run_batches_ == 1 || RowsOf(std::span(batches_).first(half)) < few) {
        // The memory is short for another reason. So take as many rows as before.
        run_batches_ = most;
        return ReserveLargestRun();
      }
      run_batches_ = half;
      ReserveLargestRun();
    }
  }
  // Takes the memory to order as many of the batches as possible.
  void ReserveLargestRun() {
    while (!ReserveRun()) {
      if (run_batches_ == 1) return;  // OrderStep asks once more, and fails if there is still nothing.
      run_batches_ = (run_batches_ + 1) / 2;
    }
  }
  // Takes the memory to order the batches of the run. False if there is not enough.
  bool ReserveRun() {
    if (GetsMemory([&] {
      const auto rows = RowsOf(RunBatches());
      if (!indexed_batches_) std::pmr::vector<SortRow>(resource_.get()).swap(order_.rows);
      if (KeyOrder::Supports(order_keys_))
        keys_.emplace(resource_.get(), order_keys_, RunBatches(), std::span<const uint64_t>(batch_numbers_), order_rows_).Reserve(rows);
      else order_.Reserve(rows);
    })) return true;
    ForgetOrder();
    return false;
  }

  // The batches that are ordered now.
  std::span<const Batch> RunBatches() const { return std::span(batches_).first(external_ && external_->flush ? run_batches_ : batches_.size()); }
  static uint64_t RowsOf(std::span<const Batch> batches) {
    BatchesAddedUp().fetch_add(batches.size(), std::memory_order_relaxed);
    uint64_t rows = 0;
    for (const auto& batch : batches) rows += batch.num_rows();
    return rows;
  }

  void ForgetOrder() {
    ranks_.reset();
    keys_.reset();
    text_ranks_.reset();
    asked_for_ranks_ = false;
    order_ = RowOrder(resource_.get());
    indexed_batches_ = 0;
    if (!heap_) next_row_ = 0;  // A heap is in the middle of a batch.
    sorted_ = compared_ = false;
  }

  // A sort with a limit that is too large for a heap. It collects rows like any other sort. Once it has several times as
  // many as the limit, it looks for a bound: a row with at least that many before it. Neither the bound nor any row after
  // it can be in the result. Once such a row leaves out nine of ten rows, the sort drops those it has and new ones that
  // come after it. So its time and memory depend on the limit more than on the input. If memory is short and the sort cannot
  // write to disk, it does so as soon as it has twice as many rows as the limit, and again each time. Only if that does not
  // help, it goes on with a heap, which is slow for a large limit.
  struct Bound {
    explicit Bound(std::pmr::memory_resource* resource) : keys(resource) {}
    Bound(Bound&&) = default;  // No copies: their keys would not count as memory of the query.
    Bound& operator=(Bound&&) = default;
    std::pmr::vector<Column> keys;  // One row. Only the columns of the sort keys have it, the others are empty.
    uint64_t number = 0, row = 0;   // Its place in the input, which decides among rows with equal keys.
  };
  struct Cut {
    enum class Phase : uint8_t { None, Count, Copy, Drop, Split, Take };
    Phase phase = Phase::None;
    std::optional<Bound> bound, candidate;
    uint64_t rows = 0, before = 0;  // The rows that the sort has, and those before the candidate.
    uint64_t had = 0;               // The rows that it had when it began to copy.
    uint64_t next = 0;              // How many rows it has when it looks again.
    size_t first = 0;               // The first batch of a pass. Those before it have been cut.
    bool exact = false;
    bool drops = false;             // Whether new rows have to come before the bound.
    bool for_room = false;          // Memory is short. So a pass has to leave out a fifth of the rows at least.
  };
  static constexpr uint64_t kCopyRows = 10;

  // A sort that is short of memory can write a run each time before it has enough rows to look for a bound among them. So each run
  // leaves marks: rows at even distances, which stand for themselves and for the rows since the mark before. Once all marks up to
  // one stand for as many rows as the limit, no later row can be in the result.
  struct Mark {
    Bound row;
    uint64_t rows = 0, bytes = 0;  // `bytes` is what the mark itself takes.
  };
  static constexpr uint64_t kMarksOfRun = 16;

  // A sort that just misses its memory. It writes the rows to disk that come last in the order, and keeps the others. These go
  // out as if nothing was on disk, and the files follow after them. All rows of a file come after those in memory, and equal
  // ones too, because the bound between them also has a place. If memory gets short once more and few rows after the bound
  // are there, the input is so large that all rows go to disk.
  struct Split {
    bool active = false, tried = false;
    // Of a pass: the rows after the bound, for each batch. If that are all of its rows, the batch itself is not changed.
    struct Part { std::optional<Batch> rows; uint64_t number = 0; bool whole = false; };
    std::pmr::vector<Part> parts;
    std::pmr::vector<Batch> batches;               // The lists after a pass. They have their memory before it begins.
    std::pmr::vector<uint64_t> numbers;
    std::pmr::vector<Batch> last;                  // Rows after the bound that are not on disk yet.
    std::pmr::vector<uint64_t> last_numbers;
    std::size_t writes = 0;  // How many of the first batches go to disk now, as runs of their own.
    // Once the sort does not keep rows any more, those that it has kept become runs too. They come before the others.
    std::size_t front_runs = 0;
    explicit Split(std::pmr::memory_resource* resource) : parts(resource), batches(resource), numbers(resource), last(resource), last_numbers(resource) {}
  };
  // At most how many times as many rows as fit may come, if the sort knows that, for a split to pay. It copies each row once.
  static constexpr double kMostToSplit = 2;
  // The number of a batch of which no row comes before the bound.
  static constexpr uint64_t kDropped = UINT64_MAX;

  // The number of the next batch, if the input comes in its order.
  uint64_t NextNumber(uint64_t rows) {
    return spill_ordinals_ ? std::exchange(next_row_ordinal_, next_row_ordinal_ + rows) : next_batch_number_++;
  }

  Batch SliceBatch(const Batch& batch, uint64_t start, uint64_t rows) const {
    std::pmr::vector<Column> columns(Columns(batch).begin(), Columns(batch).end(), resource_.get());
    for (auto& column : columns) column.offset += start;
    return MakeSinkBatch(budget_, plan_->schema, rows, columns);
  }

  // Lets go of rows after the limit if memory is short. Then a pass of all contexts has begun, or the rest of the rows goes
  // through a heap, after those that the sort has. That can take many times as long as to sort all rows, so it is only for the
  // case that nothing else helps. A sort that can write to disk only does it for a limit that is not too large, as the heap is small
  // then. The last batch has no index yet.
  bool MakeRoom(QueryState& query) {
    const auto limit = *plan_->row_limit;
    if (cut_.rows <= limit || cut_.rows - limit <= limit) return false;
    const auto& state = *budget_->state();
    if (external_) {
      const auto more = batches_.back().num_rows() * (sizeof(SortRow) + (ranks_ ? sizeof(uint64_t) : 0));
      if (limit > spill_heap_ || !budget_->state()->StaysShort([&] { return GoesToDisk(more); })) return false;
      if (StartCutForRoom(query)) return true;
    } else {
      // The codes of the keys and the index take up to 96 bytes for a row while they grow and at the end. Without them the
      // sort needs no more than the batches until it has all rows.
      if (ranks_ && cut_.rows * 96 >= state.limit / 2) DropRanks();
      // The batches of a table take little themselves, but there can be so many that what the sort notes about them fills
      // the memory. It has all of them until it looks for a bound. Then up to one for each row of the limit has a row that
      // can win, and more than twice as many until it looks again.
      const auto note = double(NoteBytes()), batches = double(batches_.size());
      const auto expected = note * double(limit) * std::max(1.0, double(cut_times_) * batches / double(cut_.rows));
      const bool many = batches * note >= double(state.limit) / 16 && expected > double(state.limit) / 4 && !AllFit();
      if (!many && (state.Used() < state.limit / 3 || !AnyTakesMemory())) return false;
      if (!many && StartCutForRoom(query)) return true;
    }
    StartHeap();
    query.Wake();
    return true;
  }

  // Whether the sort knows how many rows come at most, and has room for all of them and an index, if the others take as much as those
  // that it has.
  // To order them can take as much again as the index. If that fails, the rows still go through a heap, see RetryWithHeap().
  bool AllFit() const {
    const auto& state = *budget_->state();
    const auto all = double(input_->channel->most_rows), share = std::max(all / double(cut_.rows), 1.0);
    return all && share * (double(state.Used()) + double(cut_.rows) * sizeof(SortRow)) <= double(state.limit);
  }

  bool StartCutForRoom(QueryState& query) {
    cut_.for_room = true;
    if (StartCut()) StartCutPass(query, Cut::Phase::Count, batches_.size());
    else cut_.for_room = false;
    return cut_.for_room;
  }

  // The index of all rows did not fit. One of about as many as the limit can.
  bool CutForOrder(QueryState& query) {
    if (heap_ || external_ || !plan_->row_limit || cut_.rows / 5 * 4 <= *plan_->row_limit) return false;
    ForgetOrder();
    return StartCutForRoom(query);
  }

  // Whether any column of a batch counts towards the memory of the query. Those of a table in memory do not.
  bool TakesMemory(const Batch& batch) const {
    return std::ranges::any_of(Columns(batch), [&](const Column& column) { return column.ChargedTo(*budget_); });
  }

  // The same for all batches. This is asked for each new one, so it looks at each only once.
  bool AnyTakesMemory() {
    const auto from = foreign_batches_;
    while (foreign_batches_ < batches_.size() && !TakesMemory(batches_[foreign_batches_])) ++foreign_batches_;
    BatchesAddedUp().fetch_add(foreign_batches_ - from, std::memory_order_relaxed);
    return foreign_batches_ < batches_.size();
  }

  // Goes on with a heap, which takes the rows that the sort has first.
  void StartHeap() {
    heap_ = true;
    beyond_third_ = false;
    claims_.Has(0), claims_.Needs(0);
    ranks_.reset();
    std::pmr::vector<SortRow>(resource_.get()).swap(order_.rows);
    buffered_.swap(batches_);
    buffered_numbers_.swap(batch_numbers_);
    if (external_ && external_->remainder) {
      const auto start = std::exchange(external_->input_offset, 0);
      const auto rows = external_->remainder->num_rows() - start;
      buffered_.push_back(SliceBatch(*external_->remainder, start, rows));
      buffered_numbers_.push_back(unordered_input_ ? external_->remainder_ordinal + start : NextNumber(rows));
      external_->remainder.reset();
    }
    cut_ = {};
  }

  // No cut has helped. An index of as many rows as the limit may fit.
  bool RetryWithHeap() {
    if (heap_ || external_ || !plan_->row_limit || cut_.rows <= *plan_->row_limit) return false;
    ForgetOrder();
    StartHeap();
    input_finished_ = false;
    return true;
  }

  // Whether there is a candidate now. In most cases a tenth more rows than the limit come before it.
  bool StartCut() {
    const auto limit = *plan_->row_limit;
    // A scan drops rows on all threads, so any bound helps it.
    const auto times = input_->channel->cutoff ? std::min<uint64_t>(4, cut_times_) : cut_times_;
    if (!cut_.for_room && (cut_.rows / times < limit || cut_.rows < cut_.next)) return false;
    cut_.next = 2 * cut_.rows;
    try {
      cut_.candidate = FindCandidate(limit);
    } catch (const EngineError& error) {
      // The sort can do without a bound.
      if (error.code() != ErrorCode::ResourceLimit) throw;
    }
    if (!cut_.candidate) return false;
    cut_.exact = false;
    return true;
  }

  std::optional<Bound> FindCandidate(uint64_t limit) {
    std::pmr::vector<SortRow> sample(resource_.get());
    const auto stride = std::max(1.0, double(cut_.rows) / double(sample_rows_));
    uint64_t start = 0;
    auto next = SampledRow(0, stride);
    for (size_t b = 0; b < batches_.size(); start += batches_[b++].num_rows())
      for (; next < start + batches_[b].num_rows(); next = SampledRow(sample.size(), stride)) sample.push_back({b, next - start});
    const auto share = double(limit) / double(cut_.rows), size = double(sample.size());
    const auto place = size_t(size * share + 3 * std::sqrt(size * share * (1 - share))) + 1;
    if (place >= sample.size()) return {};
    std::ranges::nth_element(sample, sample.begin() + place, [this](SortRow a, SortRow b) { return BeforeWinner(a, b); });
    if (sample[place].row > UINT32_MAX) return {};
    return BoundAt(sample[place]);
  }

  Bound BoundAt(SortRow at) const {
    const auto selected = static_cast<uint32_t>(at.row);
    Bound found(resource_.get());
    found.number = batch_numbers_[at.batch];
    found.row = at.row;
    found.keys.resize(plan_->schema.fields.size());
    for (const auto& key : plan_->order)
      found.keys[key.column] = GatherColumn(budget_, plan_->schema.fields[key.column], Columns(batches_[at.batch])[key.column],
                                            std::span(&selected, 1), true);
    return found;
  }

  bool BeforeBound(const Bound& a, const Bound& b) const {
    return Before(a.keys, 0, b.keys, 0, std::tie(a.number, a.row) < std::tie(b.number, b.row));
  }

  // Calls `visit` for each row of a batch that comes before the bound.
  template <class Visit>
  void VisitBefore(const Batch& batch, uint64_t number, const Bound& bound, Visit visit) const {
    const auto columns = Columns(batch);
    // Among rows with the keys of the bound, those before it in the input come first.
    const auto rows = batch.num_rows();
    const auto earlier = number < bound.number ? rows : number > bound.number ? 0 : std::min(rows, bound.row);
    if (VisitIntegersBefore(columns, rows, bound, earlier, visit)) return;
    const auto look = [&](uint64_t row, uint64_t end, bool earlier) {
      VisitWinners(*plan_, columns, row, end, [&](uint64_t) { return RowBound{bound.keys, 0, earlier}; }, visit);
    };
    look(0, earlier, true);
    look(earlier, rows, false);
  }

  // The same for a first key of integers. A tenth of the rows can pass, too many for a branch on each of them. False if the
  // key has another type or the bound is null.
  template <class Visit>
  bool VisitIntegersBefore(std::span<const Column> columns, uint64_t rows, const Bound& bound, uint64_t earlier,
                           Visit& visit) const {
    const auto& key = plan_->order.front();
    const auto type = plan_->schema.fields[key.column].type;
    const auto& column = columns[key.column];
    const auto& limit = bound.keys[key.column];
    if (!Valid(limit, 0)) return false;
    bool visited = false;
    WithIntegers(type, column, [&]<class Lane>() {
      const auto exact = Value(type, limit, 0);
      if (!Fits<Lane>(exact)) return;
      const auto threshold = static_cast<Lane>(exact);
      const auto* data = column.values.data() + column.offset * sizeof(Lane);
      const auto value = [&](uint64_t row) {
        Lane loaded;
        std::memcpy(&loaded, data + row * sizeof(Lane), sizeof(loaded));
        return loaded;
      };
      const auto* valid = column.validity.size() ? reinterpret_cast<const uint8_t*>(column.validity.data()) : nullptr;
      const bool single_key = plan_->order.size() == 1;
      const auto scan = [&](uint64_t begin, uint64_t end, auto may_win) {
        std::array<uint16_t, kBlockRows> found;
        for (auto start = begin; start < end; start += kBlockRows) {
          const auto count = std::min(kBlockRows, end - start);
          const bool dense = !valid || AllBitsSet(valid, column.offset + start, count);
          const auto null = [&](uint64_t row) { return !dense && !bits::GetBit(valid, column.offset + row); };
          size_t winners = 0;
          if (dense) {
            for (uint64_t i = 0; i < count; ++i) {
              found[winners] = static_cast<uint16_t>(i);
              winners += may_win(value(start + i));
            }
          } else {
            for (uint64_t i = 0; i < count; ++i) {
              found[winners] = static_cast<uint16_t>(i);
              winners += null(start + i) ? key.nulls_first : may_win(value(start + i));
            }
          }
          for (size_t i = 0; i < winners; ++i) {
            const auto row = start + found[i];
            // Equal ones are decided by the other keys, and then by their place.
            if (single_key || null(row) || value(row) != threshold ||
                BeforeRows<1>(*plan_, columns, row, bound.keys, 0, row < earlier)) visit(row);
          }
        }
      };
      const auto with_ties = [&](uint64_t end) {
        if (key.descending) scan(0, end, [=](Lane v) { return v >= threshold; });
        else scan(0, end, [=](Lane v) { return v <= threshold; });
      };
      const auto without_ties = [&](uint64_t begin) {
        if (key.descending) scan(begin, rows, [=](Lane v) { return v > threshold; });
        else scan(begin, rows, [=](Lane v) { return v < threshold; });
      };
      // With one key all ties before some row win, and none from there on.
      with_ties(single_key ? earlier : rows);
      if (single_key) without_ties(earlier);
      visited = true;
    });
    return visited;
  }

  // All contexts share the last `count` batches in a pass, as in OrderSlice(). Context 0 begins it, and goes on in CutStep()
  // when it is over.
  void StartCutPass(QueryState& query, Cut::Phase phase, size_t count) {
    cut_.phase = phase;
    cut_.first = batches_.size() - count;
    cut_before_.store(0, std::memory_order_relaxed);
    cut_remaining_.store(count, std::memory_order_relaxed);
    cut_available_.store(count, std::memory_order_release);
    query.Wake();
  }

  InvokeResult CutSlice(QueryState& query) {
    std::optional<ProfileScope> profile;
    uint64_t rows = 0, before = 0;
    size_t done = 0;
    while (rows < order_rows_) {
      // Nothing else can be read before this. A late caller may find the pass finished, or claim a batch of the next one.
      auto available = cut_available_.load(std::memory_order_relaxed);
      while (available && !cut_available_.compare_exchange_weak(available, available - 1, std::memory_order_acquire,
                                                                std::memory_order_relaxed)) {}
      if (!available) break;
      if (!profile) profile.emplace(output_->op, "Sort.Cut");
      auto& batch = batches_[cut_.first + available - 1];
      auto& number = batch_numbers_[cut_.first + available - 1];
      rows += batch.num_rows();
      if (cut_.phase == Cut::Phase::Count) before += CountBeforeCandidate(batch, number);
      else if (cut_.phase >= Cut::Phase::Split) SplitBatch(batch, number, split_.parts[available - 1]);
      else if (!KeepBefore(batch, number)) number = kDropped;
      ++done;
    }
    if (!done) return InvokeResult::Waiting;
    cut_before_.fetch_add(before, std::memory_order_relaxed);
    if (cut_remaining_.fetch_sub(done, std::memory_order_acq_rel) == done) query.Wake();
    return InvokeResult::Ready;
  }

  InvokeResult CutStep(QueryState& query) {
    ProfileScope phase(output_->op, "Sort.Cut");
    if (cut_.phase == Cut::Phase::Count) {
      cut_.before = cut_before_.load(std::memory_order_relaxed);
      if (cut_.before < *plan_->row_limit) {
        // Too many rows tie with the candidate on the first key, or the sample was misleading.
        if (std::exchange(cut_.exact, true)) return EndCut(query);
        StartCutPass(query, Cut::Phase::Count, batches_.size());
        return InvokeResult::Ready;
      }
      if (!cut_.bound || BeforeBound(*cut_.candidate, *cut_.bound)) cut_.bound.swap(cut_.candidate);
      if (auto* cutoff = input_->channel->cutoff.get())
        PublishCutoff(*cutoff, *plan_, cut_.bound->keys, 0, cut_.bound->number + cut_.bound->row);
      // To copy the rows that stay takes longer than to sort all, if they are many. The scan drops rows in any case.
      if (cut_.before > (cut_.for_room ? cut_.rows / 5 * 4 : cut_.rows / kCopyRows)) return EndCut(query);
      cut_.drops = true;
      cut_.had = std::exchange(cut_.rows, 0);
      ranks_.reset();
      order_.rows.clear();
      StartCutPass(query, Cut::Phase::Copy, batches_.size());
      return InvokeResult::Ready;
    }
    if (cut_.phase >= Cut::Phase::Split) return EndSplit(query);
    auto kept = cut_.first;
    for (size_t b = kept; b < batches_.size(); ++b) {
      if (batch_numbers_[b] == kDropped) continue;
      if (kept < b) batches_[kept] = std::move(batches_[b]);
      batch_numbers_[kept] = batch_numbers_[b];
      cut_.rows += batches_[kept].num_rows();
      ++kept;
    }
    batches_.erase(batches_.begin() + kept, batches_.end());
    batch_numbers_.resize(kept);
    if (external_) claims_.Has(OwnBytes(batches_));
    kept_most_ = kUnknownBytes;  // The texts of the caller count only once they are copied.
    if (cut_.phase == Cut::Phase::Copy) {
      indexed_batches_ = foreign_batches_ = 0;
      cut_.next = 2 * cut_.rows;
      if (cut_.rows <= cut_.had / 5 * 4) cut_.for_room = false;
      return EndCut(query);
    }
    cut_.phase = Cut::Phase::None;
    if (!MakeRoom(query) && StartCut()) StartCutPass(query, Cut::Phase::Count, batches_.size());
    return InvokeResult::Ready;
  }

  // Whether all contexts drop the rows of new batches after the bound. While they do, the query holds a few batches more.
  // A sort that can go to disk takes no more rows at once than it can order.
  bool DropsTogether() const {
    if (split_.active) return !batches_.empty() && 2 * contexts_ * OwnBytes(batches_.back()) <= kept_free_ && contexts_ * batches_.back().num_rows() <= RowsWithRoom();
    return cut_.drops && !external_ && contexts_ > 1 && !ScanDropped() && !SortMemory{*budget_, input_->channel.get()}.Short();
  }

  // Adds a batch and those that wait behind it, one for each context at most, but none without rows: a run must not get one. The
  // caller has the lock of the source.
  void TakeAll(OutputState& source, std::optional<Batch> batch, uint64_t ordinal, bool* wake_producer) {
    cut_.first = batches_.size();
    for (std::size_t taken = 1;; ++taken) {
      if (batch->num_rows()) {
        batches_.push_back(std::move(*batch));
        batch_numbers_.push_back(ordinal);
      }
      if (taken == contexts_) return;
      batch = source.TakeBatch(wake_producer, &ordinal);
      if (!batch) return;
      if (output_->op) output_->op->Input(batch->num_rows());
    }
  }

  // Starts a pass for these batches. That also wakes the stage before this one.
  void DropTogether(QueryState& query) {
    for (size_t b = cut_.first; b < batches_.size(); ++b) {
      if (output_->totals) output_->totals->Add(batches_[b]);
      if (!unordered_input_) batch_numbers_[b] = NextNumber(batches_[b].num_rows());
    }
    if (split_.active) StartTake(query);
    else StartCutPass(query, Cut::Phase::Drop, batches_.size() - cut_.first);
  }

  uint64_t CountBeforeCandidate(const Batch& batch, uint64_t number) const {
    if (const auto count = cut_.exact ? std::nullopt : CountByFirstKey(*plan_, batch, cut_.candidate->keys)) return *count;
    uint64_t before = 0;
    VisitBefore(batch, number, *cut_.candidate, [&](uint64_t) { ++before; });
    return before;
  }

  InvokeResult EndCut(QueryState& query) {
    cut_.phase = Cut::Phase::None;
    cut_.candidate.reset();
    if (cut_.for_room) {
      // It did not help enough. If the input has ended, its end comes once more after the rows that the heap takes.
      StartHeap();
      input_finished_ = false;
      query.Wake();
      return InvokeResult::Ready;
    }
    if (input_finished_) ForgetBound();
    MaybeFlush(query);  // The search took the place of a look at the memory after the last batch.
    return InvokeResult::Ready;
  }

  // Whether the scan has dropped the rows after the bound. It does if there is one key. Of more keys it knows the first, and
  // of a text only the statistics.
  bool ScanDropped() const {
    const auto* cutoff = input_->channel->cutoff.get();
    return cutoff && cutoff->drops_all();
  }

  // Drops the rows of a new batch that do not come before the bound. False if none are left.
  bool DropAfterBound(Batch& batch, uint64_t number) { return ScanDropped() || KeepBefore(batch, number); }

  // Copies the rows of a batch that come before the bound, unless that are most of them. False if there are none.
  bool KeepBefore(Batch& batch, uint64_t number) {
    const auto rows = batch.num_rows();
    // To count takes much less time than to visit the rows.
    if (const auto count = CountByFirstKey(*plan_, batch, cut_.bound->keys); count && *count > rows - rows / 4) return true;
    try {
      std::pmr::vector<SortRow> kept(resource_.get());
      VisitBefore(batch, number, *cut_.bound, [&](uint64_t row) { kept.push_back({0, row}); });
      if (kept.empty()) return false;
      if (kept.size() <= rows - rows / 4 && MayCopy(batch, kept))
        batch = GatherRows(budget_, resource_.get(), plan_->schema, std::span<const Batch>(&batch, 1),
                           std::span<const SortRow>(kept), true);
    } catch (const EngineError& error) {
      if (error.code() != ErrorCode::ResourceLimit) throw;
    }
    return true;
  }

  // Whether to copy these rows and let go of their batch. That frees the columns that the query has made. Others, such as the
  // texts of a table, take no memory as long as the sort only refers to them, so there has to be room for them.
  bool MayCopy(const Batch& batch, std::span<const SortRow> rows) const {
    const auto columns = Columns(batch);
    if (std::ranges::all_of(columns, [&](const Column& column) { return column.ChargedTo(*budget_); })) return true;
    double copied = 0, freed = 0;
    for (size_t c = 0; c < plan_->schema.fields.size(); ++c) {
      const auto type = plan_->schema.fields[c].type;
      const auto& column = columns[c];
      const auto bytes = [&](uint64_t start, uint64_t count) {
        if (type.is_nested()) return double(ColumnRangeBytes(type, column, start, count));
        if (!type.has_byte_offsets()) return double(count * ((ValueBitWidth(type) + 7) / 8));
        return double(StringOffset(column, column.offset + start + count) - StringOffset(column, column.offset + start) +
                      count * column.offset_width);
      };
      if (Dictionary(column)) {
        for (const auto [_, row] : rows) copied += double(TextBytes(column, row) + column.offset_width);
        if (column.ChargedTo(*budget_)) freed += double(batch.num_rows() * sizeof(uint32_t));
        continue;
      }
      if (type.is_nested() || type.has_byte_offsets()) for (const auto [_, row] : rows) copied += bytes(row, 1);
      else copied += bytes(0, rows.size());
      if (column.ChargedTo(*budget_)) freed += bytes(0, batch.num_rows());
    }
    if (copied <= freed) return true;
    // A heap may still need 64 bytes for each row of the limit, and the output needs as many rows as wide as these.
    const auto& state = *budget_->state();
    const auto used = double(state.Used()) + copied, limit = double(state.limit);
    const auto result = double(*plan_->row_limit);
    return used + result * 64 < limit / 4 && used + result * (64 + copied / double(rows.size())) < limit * 3 / 4;
  }

  void MaybeFlush(QueryState& query) {
    if (!external_ || (!Collected() && split_.last.empty())) return;
    if (!(heap_ ? SortMemory{*budget_, input_->channel.get()}.StaysShort(order_.rows.size())
                : budget_->state()->StaysShort([&] { return GoesToDisk(); }))) return;
    if (FreesLittle()) return;
    if (!split_.last.empty() && 16 * RowsOf(split_.last) >= cut_.rows) WriteLast();
    else if (!StartSplit(query)) WriteAll();
  }

  // Whether the contexts have begun to take the last rows out of the batches.
  bool StartSplit(QueryState& query) {
    // A file with all rows, or with those of a limit, does not get shorter by that. And the rows of a table take no memory
    // that would be free without them.
    if (std::exchange(split_.tried, true) || !external_->runs.empty() || !HasRoomForParts() || heap_ || plan_->row_limit || batches_.size() < contexts_ ||
        !KeyOrder::Supports(order_keys_)) return false;
    // So many of the rows stay that those of the whole input fit, beside the ones that wait to be written. If nobody knows how many
    // will come, it is half of them.
    const auto all = double(input_->channel->all_rows), have = double(cut_.rows);
    if (all > kMostToSplit * have) return false;
    const auto stays = uint64_t(have * (all ? std::min(0.75, 0.75 * have / all) : 0.5));
    uint64_t largest = 0, bytes = 0;
    for (const auto& batch : batches_) {
      if (!std::ranges::all_of(Columns(batch), [&](const Column& column) { return column.ChargedTo(*budget_); })) return false;
      const auto own = OwnBytes(batch);
      largest = std::max(largest, own);
      bytes += own;
    }
    if (bytes < divided_bytes_ * batches_.size()) return false;
    ForgetOrder();
    std::pmr::vector<SortRow>(resource_.get()).swap(order_.rows);
    if (2 * contexts_ * largest > SortMemory{*budget_, input_->channel.get()}.Free(claims_.OthersNeed())) return false;
    if (!GetsMemory([&] {
          cut_.candidate = FindCandidate(stays);
          split_.parts.resize(std::max(contexts_, batches_.size()));
          split_.batches.reserve(2 * batches_.size());
          split_.numbers.reserve(2 * batches_.size());
        }) || !cut_.candidate) return false;
    cut_.bound.swap(cut_.candidate);
    cut_.candidate.reset();
    split_refused_.store(false, std::memory_order_relaxed);
    StartCutPass(query, Cut::Phase::Split, batches_.size());
    return true;
  }

  // Room for some more entries. A list at least doubles, so that it is not copied for every few of them.
  template <class T>
  static void MakeListRoom(std::pmr::vector<T>& list, std::size_t more) {
    if (const auto all = list.size() + more; all > list.capacity()) list.reserve(std::max(all, 2 * list.capacity()));
  }

  // Divides the new batches too. All lists get their room before, so that EndSplit() needs none. If there is none, no row stays.
  void StartTake(QueryState& query) {
    const auto passed = batches_.size() - cut_.first;
    if (GetsMemory([&] {
          MakeListRoom(split_.last, passed), MakeListRoom(split_.last_numbers, passed);
          MakeListRoom(batches_, passed), MakeListRoom(batch_numbers_, passed);
        })) return StartCutPass(query, Cut::Phase::Take, passed);
    cut_.rows = RowsOf(batches_);
    WriteAll(cut_.first);
    query.Wake();
  }

  // Takes the rows after the bound out of a batch. If there is no memory for that, the batch stays as it is.
  void SplitBatch(Batch& batch, uint64_t number, Split::Part& last) {
    if (!GetsMemory([&] { Divide(batch, number, last); })) split_refused_.store(true, std::memory_order_relaxed);
  }
  // `batch` keeps the rows before the bound, and `last` gets the others. Equal rows of both keep their order, because those that
  // the batch keeps are the first of them.
  void Divide(Batch& batch, uint64_t number, Split::Part& last) const {
    const auto rows = batch.num_rows();
    std::pmr::vector<SortRow> first(resource_.get()), others(resource_.get());
    uint64_t next = 0;
    VisitBefore(batch, number, *cut_.bound, [&](uint64_t row) {
      for (; next < row; ++next) others.push_back({0, next});
      first.push_back({0, next++});
    });
    for (; next < rows; ++next) others.push_back({0, next});
    if (others.empty()) return;
    last.number = spill_ordinals_ ? number + first.size() : number;
    last.whole = first.empty();
    if (last.whole) {
      last.rows = batch;
      return;
    }
    // Texts that came as numbers stay numbers. Written out, they can take many times as much, and memory is short.
    const auto gather = [&](const auto& list) {
      return GatherRows(budget_, resource_.get(), plan_->schema, std::span<const Batch>(&batch, 1), std::span<const SortRow>(list), true, nullptr, true);
    };
    auto kept = gather(first);
    last.rows = gather(others);
    batch = std::move(kept);
  }

  InvokeResult EndSplit(QueryState& query) {
    const bool takes = std::exchange(cut_.phase, Cut::Phase::None) == Cut::Phase::Take;
    const bool refused = split_refused_.exchange(false, std::memory_order_relaxed);
    const auto passed = batches_.size() - cut_.first;
    query.Wake();
    if (takes && !refused) {
      auto kept = cut_.first;
      uint64_t bytes = 0;
      for (std::size_t b = 0; b < passed; ++b) {
        auto& batch = batches_[cut_.first + b];
        const auto number = batch_numbers_[cut_.first + b];
        const auto part = std::exchange(split_.parts[b], {});
        if (part.rows) split_.last.push_back(*part.rows), split_.last_numbers.push_back(part.number), bytes += OwnBytes(*part.rows);
        if (part.whole) continue;
        cut_.rows += batch.num_rows();
        bytes += OwnBytes(batch);
        if (kept < cut_.first + b) batches_[kept] = std::move(batch);
        batch_numbers_[kept++] = number;
      }
      batches_.erase(batches_.begin() + std::ptrdiff_t(kept), batches_.end());
      batch_numbers_.resize(kept);
      claims_.Has(claims_.has() + bytes);
      TakeIndex();
      MaybeFlush(query);
      return InvokeResult::Ready;
    }
    if (takes) {
      // A batch in one piece can have rows of both kinds. So none of the new ones may stay among those that the sort keeps. Each
      // part goes right behind its own batch, because the next ones can end up in another run, and equal rows come in the order of
      // the runs.
      for (std::size_t b = passed; b-- > 0;) {
        const auto part = std::exchange(split_.parts[b], {});
        if (!part.rows || part.whole) continue;
        const auto behind = std::ptrdiff_t(cut_.first + b + 1);
        batches_.insert(batches_.begin() + behind, *part.rows);
        batch_numbers_.insert(batch_numbers_.begin() + behind, part.number);
      }
      cut_.rows = RowsOf(batches_);
      WriteAll(cut_.first);
      return InvokeResult::Ready;
    }
    split_.batches.clear(), split_.numbers.clear();
    for (std::size_t b = 0; b < passed && !refused; ++b)
      if (const auto& part = split_.parts[b]; part.rows) split_.batches.push_back(*part.rows), split_.numbers.push_back(part.number);
    split_.writes = split_.batches.size();
    for (std::size_t b = 0; b < passed; ++b) {
      const auto part = std::exchange(split_.parts[b], {});
      if (refused || !part.whole) split_.batches.push_back(batches_[b]), split_.numbers.push_back(batch_numbers_[b]);
      if (refused && part.rows && !part.whole) split_.batches.push_back(*part.rows), split_.numbers.push_back(part.number);
    }
    batches_.swap(split_.batches);
    batch_numbers_.swap(split_.numbers);
    std::pmr::vector<Batch>(resource_.get()).swap(split_.batches);
    cut_.rows = RowsOf(batches_);
    indexed_batches_ = 0;
    claims_.Has(OwnBytes(batches_));
    if (refused) {
      WriteAll();
      return InvokeResult::Ready;
    }
    split_.active = true;
    SortsSplit().fetch_add(1, std::memory_order_relaxed);
    BeginRun(split_.writes);
    return InvokeResult::Ready;
  }

  // Writes the rows after the bound that have come since the last time.
  void WriteLast() {
    if (!GetsMemory([&] {
          MakeListRoom(batches_, split_.last.size()), MakeListRoom(batch_numbers_, split_.last.size());
        })) return WriteAll();
    split_.writes = split_.last.size();
    JoinLast();
    ForgetOrder();
    BeginRun(split_.writes);
  }

  // Puts these rows before the others, as batches like them.
  void JoinLast() {
    batches_.insert(batches_.begin(), split_.last.begin(), split_.last.end());
    batch_numbers_.insert(batch_numbers_.begin(), split_.last_numbers.begin(), split_.last_numbers.end());
    cut_.rows += RowsOf(split_.last);
    split_.last.clear();
    split_.last_numbers.clear();
  }

  // From now on, the sort treats all rows alike. The first `kept` batches are those that it has kept, and come before the rows
  // on disk.
  void EndKeeping(std::size_t kept) {
    split_.active = false;
    split_.writes = kept;
    cut_.bound.reset();
    budget_->state()->on_disk.store(true, std::memory_order_relaxed);
  }

  void WriteAll(std::size_t kept = SIZE_MAX) {
    if (split_.active) EndKeeping(std::min(kept, batches_.size()));
    if (!split_.writes) {
      JoinLast();
      return BeginRun();
    }
    ForgetOrder();
    BeginRun(split_.writes);
  }

  // The rows in memory are out. Those in the files follow.
  InvokeResult BeginFiles(QueryState& query) {
    sorted_ = false;
    emit_mode_.store(EmitMode::Pending, std::memory_order_release);
    budget_->state()->on_disk.store(true, std::memory_order_relaxed);
    ScheduleMerge();
    query.Wake();
    return InvokeResult::Ready;
  }

  uint64_t FrameBudget() const {
    return std::min<uint64_t>(piece_bytes_, budget_->state()->limit / 32);
  }

  // The file for the next run, on an I/O thread.
  void OpenDestination() {
    auto& ext = *external_;
    if (ext.shared.size() <= ext.level()) ext.shared.resize(ext.level() + 1);
    auto& shared = ext.shared[ext.level()];
    if (!shared.file || shared.runs == ExternalSort::runs_per_file) shared = {std::make_shared<SpillFile>(resource_->ledger())};
    ++shared.runs;
    ext.destination = shared.file;
    ext.destination->keeps_others = split_.active && split_.writes;
    ext.begin = ext.destination->size();
    ext.rows_before = ext.destination->rows();
    if (HasRoomForParts()) ext.index.emplace(resource_.get());
  }

  InvokeResult WriteFrame(QueryState& query, Batch batch) {
    query.StartIO(0, [this, batch = std::move(batch)] {
      if (!external_->destination) OpenDestination();
      auto& file = *external_->destination;
      const auto start = file.size();
      SpillWriter::Write(file, batch, budget_);
      external_->largest_frame = std::max(external_->largest_frame, file.size() - start);
      if (!external_->index) return;
      const auto columns = Columns(batch);
      KeyBytes::Made key;
      external_->keys.Make(columns, 0, key);
      const auto place = spill_ordinals_ ? Load<uint64_t>(columns.back(), 0) : 0;
      if (!GetsMemory([&] { external_->index->Add(start, batch.num_rows(), key, place); })) external_->index.reset();
    });
    return InvokeResult::Ready;
  }

  // One row as the writer takes it, without a copy of its values.
  Batch SliceForFrame(uint64_t batch, uint64_t row) const {
    const auto source = Columns(batches_[batch]);
    std::pmr::vector<Column> columns(source.begin(), source.end(), resource_.get());
    GoToRow(budget_, external_->spill_schema, columns, row);
    if (spill_ordinals_) {
      auto ordinal = MutableBuffer::Allocate(budget_, sizeof(uint64_t));
      const uint64_t place = batch_numbers_[batch] + row;
      std::memcpy(ordinal.data(), &place, sizeof(place));
      columns.push_back({std::move(ordinal).Freeze(), {}});
    }
    return MakeSinkBatch(budget_, external_->spill_schema, 1, columns);
  }

  // How many rows of the run from this one on make a block.
  uint64_t RowsOfBlock(uint64_t position, uint64_t most) const {
    most = std::min<uint64_t>(most, ExternalSort::max_frame_rows);
    if (const auto same = external_->sizes.same()) return std::clamp<uint64_t>(FrameBudget() / *same, 1, most);
    return WithRows(position, most, [&](const auto& rows) {
      uint64_t count = 0;
      for (uint64_t bytes = 0; count < most; ++count) {
        const auto row = rows[count];
        bytes += external_->sizes(batches_[row.batch])(row.row);
        if (count && bytes > FrameBudget()) break;
      }
      return count;
    });
  }
  Batch CopyForRun(uint64_t position, uint64_t count) {
    return WithRows(position, count, [&](const auto& rows) {
      return Materialize(rows, spill_ordinals_ ? MaterializeMode::SpillFromInput : MaterializeMode::Public);
    });
  }
  Batch BorrowForRun(uint64_t position) const {
    return WithRows(position, 1, [&](const auto& rows) { return SliceForFrame(rows[0].batch, rows[0].row); });
  }

  // How many contexts can write a run of so many rows at the same time. Each has a copy of the rows of a block and its bytes.
  size_t RunWriters(uint64_t rows) {
    if (!HasRoomForParts()) return 1;
    const uint64_t each = 2 * FrameBudget() + FrameBudget() / 4 + 1024 * external_->spill_schema.fields.size();
    claims_.Needs(contexts_ * each);  // The others hear of it before this one looks.
    const auto free = SortMemory{*budget_, input_->channel.get()}.Free(claims_.OthersNeed());
    const auto kept = KeptForRun();
    const auto writers = std::min<uint64_t>({contexts_, (free - std::min(free, kept)) / each, rows / RowsOfStretch()});
    claims_.Needs(writers > 1 ? writers * each : 0);
    return writers;
  }

  // About a block. If rows are of different lengths, it can be more than one.
  uint64_t RowsOfStretch() const {
    const auto row = external_->sizes.same().value_or(EstimateEmitChunkBytes(1) + 2 * sizeof(uint64_t));
    return std::clamp<uint64_t>(FrameBudget() / row, 1, ExternalSort::max_frame_rows);
  }

  InvokeResult WriteRunStep(QueryState& query, std::size_t index) {
    auto& ext = *external_;
    if (ext.writer->working()) return ext.writer->Step(query, index);
    if (index) return InvokeResult::Waiting;
    claims_.Needs(0);
    writes_run_.store(false, std::memory_order_release);
    return FinishRun(true);
  }

  InvokeResult WriteRun(QueryState& query) {
    ProfileScope phase(output_->op, "Sort.SpillRun");
    auto& ext = *external_;
    const auto end = std::min<uint64_t>(keys_ ? keys_->size() : order_.rows.size(), plan_->row_limit.value_or(UINT64_MAX));
    if (ext.run_position < end) {
      if (const auto writers = std::exchange(ext.run_writers, 0); writers > 1) {
        const auto shared = GetsMemory([&] {
          if (!ext.writer) {
            ext.writer = std::allocate_shared<RunWriter>(ResourceAllocator<RunWriter>(resource_), resource_.get(), RunWriter::Sort{
                budget_, ext.keys, spill_ordinals_, output_->op, [this](uint64_t row, uint64_t most) { return RowsOfBlock(row, most); },
                [this](uint64_t row, uint64_t rows) { return CopyForRun(row, rows); }, [this](uint64_t row) { return BorrowForRun(row); }}, contexts_);
          }
          ext.writer->Begin(ext.destination, ext.run_position, end, RowsOfStretch(), writers);
        });
        if (shared) {
          writes_run_.store(true, std::memory_order_release);
          query.Wake();
          return InvokeResult::Ready;
        }
        claims_.Needs(0);  // Others have taken it since. Then this context writes the run alone.
      }
      if (!ext.destination) {
        if (const auto writers = RunWriters(end - ext.run_position); writers > 1) {
          query.StartIO(0, [this, writers] {
            OpenDestination();
            external_->run_writers = writers;
          });
          return InvokeResult::Ready;
        }
      }
      // Others can have taken what was free. A run has to go to disk nevertheless, with fewer rows in a frame.
      std::optional<Batch> batch;
      auto count = RowsOfBlock(ext.run_position, end - ext.run_position);
      for (; count > 1 && !batch;)
        if (!GetsMemory([&] { batch.emplace(CopyForRun(ext.run_position, count)); })) count /= 2;
      if (!batch) batch.emplace(BorrowForRun(ext.run_position));
      ext.run_position += count;
      return WriteFrame(query, std::move(*batch));
    }
    return FinishRun();
  }

  // At the end of the input. Its keys can be large, and no row is compared with them any more.
  void ForgetBound() {
    cut_.bound.reset();
    marks_.clear();
    marked_rows_ = marked_bytes_ = 0;
  }

  // Keeps marks of the run that has been written, and the bound that follows from all of them.
  void MarkRun() {
    if (!plan_->row_limit || input_finished_) return;
    const auto limit = *plan_->row_limit, rows = std::min<uint64_t>(keys_ ? keys_->size() : order_.rows.size(), limit);
    // The sort can do without a bound, so the marks take little. If there is not room for many, each stands for more rows.
    // Each has its place in a list that can be half empty, a column for each field, and for each key a buffer and what belongs to it.
    const uint64_t room = budget_->state()->limit / 128,
                   each = 2 * sizeof(Mark) + plan_->schema.fields.size() * sizeof(Column) + plan_->order.size() * 192;
    const auto step = std::max<uint64_t>({1, rows / kMarksOfRun, std::min(rows, 2 * limit / std::max<uint64_t>(1, room / each))});
    const auto later = [this](const Mark& a, const Mark& b) { return BeforeBound(a.row, b.row); };
    GetsMemory([&] {
      for (auto at = step; at <= rows; at += step) {
        const auto row = WithRows(at - 1, 1, [](const auto& sorted) { return SortRow{sorted[0].batch, sorted[0].row}; });
        auto bytes = each;
        for (const auto& key : plan_->order)
          if (const auto& column = Columns(batches_[row.batch])[key.column]; plan_->schema.fields[key.column].type.has_byte_offsets() && Valid(column, row.row))
            bytes += TextBytes(column, row.row);
        if (marked_bytes_ + bytes > room || row.row > UINT32_MAX) return;  // A long text can be most of the memory.
        marks_.push_back({BoundAt(row), step, bytes});
        std::ranges::push_heap(marks_, later);
        marked_rows_ += step;
        marked_bytes_ += bytes;
        if (marked_bytes_ > MostBytesOfMarks().load(std::memory_order_relaxed)) MostBytesOfMarks().store(marked_bytes_, std::memory_order_relaxed);
      }
    });
    // The last mark is not needed if the others stand for enough rows.
    while (!marks_.empty() && marked_rows_ - marks_.front().rows >= limit) {
      marked_rows_ -= marks_.front().rows;
      marked_bytes_ -= marks_.front().bytes;
      std::ranges::pop_heap(marks_, later);
      marks_.pop_back();
    }
    if (marks_.empty() || marked_rows_ < limit || (cut_.bound && !BeforeBound(marks_.front().row, *cut_.bound))) return;
    std::optional<Bound> found;
    if (!GetsMemory([&] {
          const auto& mark = marks_.front().row;
          found.emplace(resource_.get());
          found->keys = mark.keys;
          found->number = mark.number;
          found->row = mark.row;
        })) return;
    cut_.bound.swap(found);
    cut_.drops = true;
    if (auto* cutoff = input_->channel->cutoff.get()) PublishCutoff(*cutoff, *plan_, cut_.bound->keys, 0, cut_.bound->number + cut_.bound->row);
  }

  // `shared` says that several contexts have written the run.
  InvokeResult FinishRun(bool shared = false) {
    auto& ext = *external_;
    ext.flush = false;
    MarkRun();
    ForgetOrder();
    ext.run_position = 0;
    // Nobody can read the blocks of several contexts without the list of them. So the rows go first, to make room for it.
    const auto add = [&](bool front) {
      if (shared) {
        auto [blocks, largest] = ext.writer->End(resource_.get());
        ext.index.emplace(std::move(blocks));
        ext.largest_frame = std::max(ext.largest_frame, largest);
      }
      AddRun(0, front);
    };
    const bool front = split_.writes && !split_.active;  // See EndKeeping().
    if (run_batches_ && (run_batches_ < batches_.size() || !split_.last.empty())) {
      cut_.rows -= RowsOf(std::span(batches_).first(run_batches_));
      batches_.erase(batches_.begin(), batches_.begin() + run_batches_);
      batch_numbers_.erase(batch_numbers_.begin(), batch_numbers_.begin() + run_batches_);
      claims_.Has(OwnBytes(batches_) + OwnBytes(split_.last));
      add(front);
      split_.writes -= std::min(split_.writes, run_batches_);
      if (split_.writes) {
        BeginRun(split_.writes);
      } else if (split_.active && !split_.last.empty()) {
        WriteLast();
      } else {
        if (!split_.active) JoinLast();
        // The other rows stay: those before the bound or, after a split that was no use, as the first ones of the next run. Each
        // run more is one that the contexts may not be able to merge together.
        if (split_.active || (front && !input_finished_)) {
          run_batches_ = 0;
          if (input_finished_) FinishIndex();
          else TakeIndex();
        } else {
          BeginRun();
        }
      }
      return InvokeResult::Ready;
    }
    split_.writes = 0;
    run_batches_ = 0;
    beyond_third_ = false;
    kept_most_ = 0;
    pending_kept_ = false;  // The heap can take more rows of that batch.
    claims_.Has(0);
    output_->ReleaseBatches();
    std::pmr::vector<Batch>(resource_.get()).swap(batches_);
    std::pmr::vector<uint64_t>(resource_.get()).swap(batch_numbers_);
    cut_.rows = cut_.next = 0;
    add(front);
    ScheduleMerge();
    return InvokeResult::Ready;
  }

  // What has been written becomes a run. Equal rows come in the order of the runs, and some of a split belong to the front.
  void AddRun(unsigned level, bool front = false) {
    auto& ext = *external_;
    const auto place = front ? ext.runs.begin() + std::ptrdiff_t(split_.front_runs++) : ext.runs.end();
    const auto run = ext.runs.insert(place, {ext.destination, ext.begin, ext.destination->size(), level, SpillReader(ext.begin)});
    run->index = std::move(ext.index);
    ext.destination.reset();
    ext.index.reset();
    // All runs of lower levels are merged now. The next ones get new files, so that the space of the old ones is free.
    for (unsigned lower = 0; lower < std::min<size_t>(level, ext.shared.size()); ++lower) ext.shared[lower] = {};
  }

  // How much memory the merges of this sort may take. All sorts of the query share half of the limit for that. Several contexts
  // take what they get, so for them it is a quarter: the stages above need room for the rows as well. In three sorts on top of
  // each other, the second one wrote twice as much to disk when the merge below it had half of the limit.
  uint64_t MergeBytes(bool several = false) const {
    const auto& state = *budget_->state();
    return state.limit / (several ? 4 : 2) / std::max<uint64_t>(1, state.sorts_on_disk.load());
  }

  // With less memory, in which even a block has to be shorter than usual, every kilobyte counts: for the lists of blocks as
  // well as for a second context. There one context does it with as little as it can.
  bool HasRoomForParts() const { return contexts_ > 1 && budget_->state()->limit / 32 >= piece_bytes_; }

  // How many runs one merge can take if several contexts do it, or none if they cannot. It takes memory for two of them.
  size_t RunsForParts() const {
    const auto& ext = *external_;
    if (!HasRoomForParts() || ext.parts || std::ranges::any_of(ext.runs, [](const auto& run) { return !run.index; })) return 0;
    return std::min<uint64_t>(MergeParts::most_runs, MergeParts::MostRuns(ext.spill_schema, MergeBytes(true), ext.largest_frame, FrameBudget()));
  }

  // Lets several contexts do the last merge, if there are enough blocks and memory for them. It is tried once.
  void DivideMerge() {
    auto& ext = *external_;
    const auto fits = GetsMemory([&] {
      std::vector<MergeParts::Run> runs;
      for (const auto& run : ext.runs) runs.push_back({run.file.get(), &*run.index, run.end - run.begin});
      const auto& state = *budget_->state();
      // As much as all sorts of the query may take for their merges, but of what is free, and without the reserve. The others
      // hear of it before this one looks.
      const auto most = MergeBytes(true);
      claims_.Needs(most);
      const auto free = SortMemory{*budget_, input_->channel.get()}.Free(claims_.OthersNeed()), kept = std::min(kept_free_, state.limit / 8);
      ext.parts = std::allocate_shared<MergeParts>(ResourceAllocator<MergeParts>(resource_), resource_.get(), MergeParts::Sort{
          budget_, *plan_, offset_, ext.spill_schema, ext.words, ext.sizes, spill_ordinals_, output_->internal_sink && !collect_, FrameBudget(), output_->op,
          [this](const Batch& batch) { return Give(batch); },
          [this](const Batch& batch, uint64_t begin, uint64_t rows) { return SliceBatch(batch, begin, rows); },
          [this](uint64_t bytes) { claims_.Needs(bytes); }});
      if (!ext.parts->Plan(runs, contexts_, std::min(most, free - std::min(free, kept)), ext.largest_frame)) ext.parts.reset();
    });
    if (!fits) ext.parts.reset();
    claims_.Needs(ext.parts ? ext.parts->bytes() : 0);
    if (ext.parts) merges_in_parts_.store(true, std::memory_order_release);
  }

  MergeParts::Given Give(const Batch& batch) {
    std::lock_guard lock(output_->mutex);
    if (output_->failed) return MergeParts::Given::Failed;
    if (!collect_ && (output_->max_buffered > 1 ? output_->Full() : output_->batch.has_value())) {
      output_->BlockProducer();
      return MergeParts::Given::Full;
    }
    output_->CountOutput(batch.num_rows());
    if (collect_) collected_.push_back(batch);
    else if (output_->max_buffered > 1) output_->PushBatch(batch);
    else output_->batch.emplace(batch);
    output_->Notify();
    return MergeParts::Given::Yes;
  }

  InvokeResult MergePartsStep(QueryState& query, std::size_t index) {
    auto& ext = *external_;
    const auto state = ext.parts->state();
    if (state == MergeParts::State::Working) {
      if (!index && !std::exchange(ext.parts_begun, true)) query.Wake();  // The other contexts still wait for a turn.
      return ext.parts->Step(query, index);
    }
    if (index) return InvokeResult::Waiting;
    claims_.Needs(0);
    if (state == MergeParts::State::Done) {
      external_->merge_count = 0;
      external_->runs.clear();
      external_->shared.clear();
      claims_.OnDisk(false);
      sorted_ = true;  // The ordinary output path publishes EOF or the collected table.
    } else {
      ScheduleMerge();  // By one context, and of fewer runs at once.
    }
    merges_in_parts_.store(false, std::memory_order_release);
    query.Wake();
    return InvokeResult::Ready;
  }

  void ScheduleMerge() {
    auto& ext = *external_;
    // A single long string can exceed the normal frame target. Leave room for
    // output and upstream work and reduce merge width for these runs. At the end of the input the steps below have given
    // their memory back. Other sorts of the query can merge at the same time, and they share this half of the memory.
    claims_.OnDisk(true);
    const auto n = ext.runs.size();
    // Several contexts take more runs at once, so that no row is written twice.
    if (const auto most = RunsForParts(); n <= most && ext.fan_in == ExternalSort::max_fan_in) {
      if (!input_finished_) return;
      ext.merge_count = n;
      ext.final_merge = true;
      DivideMerge();
      if (merges_in_parts_.load(std::memory_order_relaxed)) return;
    }
    const auto fan_in = std::clamp<size_t>(MergeBytes() / ext.largest_frame, 2, input_finished_ ? ExternalSort::max_fan_in : ext.fan_in);
    if (!input_finished_) {
      // All of one level, or a run that is already merged would be written again with every few new ones.
      const auto newest = std::span(ext.runs).last(std::min(n, fan_in));
      if (n < fan_in || !std::ranges::all_of(newest, [&](const auto& run) { return run.level == newest.back().level; })) return;
    }
    // At the end only so many that the last merge can take the rest. The newest runs are the shortest.
    ext.merge_count = input_finished_ && n > fan_in ? std::min(fan_in, n - fan_in + 1) : std::min(n, fan_in);
    ext.final_merge = input_finished_ && n <= fan_in;
  }

  // A merge got no more memory while it held rows of `have` runs. A join below the sort can hold that now and give it back
  // later. So begin again with half of these runs. Until the input ends, all merges then take only so many, but still of
  // one level, so the rows are not written more often than that takes. False if there are no fewer to merge, or if the next
  // stage has already got some of the rows.
  bool MergeFewer(size_t have) {
    auto& ext = *external_;
    const auto level = ext.level();
    const auto count = std::max<size_t>(have / 2, 2);
    if ((ext.emitted && ext.final_merge) || have < 2 || count >= ext.merge_count) return false;
    const auto others = ext.runs.size() - count;
    for (size_t i = ext.runs.size() - ext.merge_count; i < ext.runs.size(); ++i) {
      auto& run = ext.runs[i];
      run.row = 0;
      if (i >= others && !ext.emitted) continue;  // This is still its first head.
      run.head.reset();
      run.reader = SpillReader(run.begin);
      run.block = 0;
      run.eof = false;
    }
    ext.merge_count = count;
    ext.final_merge = false;
    ext.fan_in = count;
    ext.emitted = 0;
    if (ext.destination) {  // The other runs in the file stay.
      ext.destination->Truncate(ext.begin, ext.rows_before);
      --ext.shared[level].runs;
      ext.index.reset();
    }
    ext.destination.reset();
    return true;
  }

  // A merge that cannot begin again got no memory. Another step of the query can have it just now and give it back when it ends. So
  // the next steps try the same once more, but not for ever, because nobody may have any to give.
  bool TriesAgain() { return ++external_->refused <= 8; }

  // The rows of the last merge go to the next stage, which needs some memory for its own batches. A merge that only just fits
  // would let that one fail, although the query works with less memory, where the merge does not fit and takes fewer runs.
  bool LeavesNothingAbove() const {
    return budget_->state()->StaysShort([&] {
      return budget_->state()->Available() < output_->reader_bytes + std::min(4 * external_->largest_frame, budget_->state()->limit / 8);
    });
  }

  // The same for a merge while rows still come, which has the first blocks of `have` runs. A scan lets a thread read if all that it needs has room
  // at that moment. If the merge took this room later, that thread would fail. Returns how many of the runs leave an eighth of the limit.
  size_t RunsBesideInput(size_t have) const {
    auto& state = *budget_->state();
    if (input_finished_ || !state.StaysShort([&] { return state.Available() < state.limit / 8; })) return have;
    const auto kept = state.limit / 8, missing = kept - std::min(kept, state.Available());
    return have - std::min<uint64_t>(have, (missing + external_->largest_frame - 1) / external_->largest_frame);
  }

  // Whether the index of a merge can take one more row. If there is no memory for that, a smaller frame goes out first.
  bool RoomForRow() {
    return order_.rows.size() < order_.rows.capacity() || GetsMemory([&] { order_.rows.reserve(2 * order_.rows.capacity()); });
  }

  InvokeResult MergeStep(QueryState& query) {
    ProfileScope phase(output_->op, "Sort.Merge");
    auto& ext = *external_;
    const auto first = ext.runs.size() - ext.merge_count;
    auto runs = std::span(ext.runs).subspan(first);
    const auto limit = plan_->row_limit.value_or(UINT64_MAX);
    if (ext.emitted < limit) {
      if (ext.final_merge) {
        std::lock_guard lock(output_->mutex);
        if (output_->batch) return output_->BlockProducer();
      }
      for (size_t i = runs.size(); i--;) {  // The newest first: if there are fewer to merge, it is those.
        auto& run = runs[i];
        if (run.head && run.row == run.head->num_rows()) run.head.reset();
        if (!run.head && !run.eof) {
          query.StartIO(0, [this, &run, have = ext.emitted ? runs.size() : runs.size() - 1 - i] {
            try {
              run.head = run.Next(external_->spill_schema, budget_);
            } catch (const EngineError& error) {
              if (error.code() != ErrorCode::ResourceLimit || (!MergeFewer(have) && !TriesAgain())) throw;
              return;
            }
            external_->refused = 0;
            run.eof = !run.head;
            run.row = 0;
            if (external_->emitted) return;
            if (external_->final_merge) {
              if (LeavesNothingAbove()) MergeFewer(have + 1);
            } else if (const auto fit = RunsBesideInput(have + 1); fit <= have) {
              MergeFewer(2 * std::max<size_t>(fit, 1));  // It takes half of these.
            }
          });
          return InvokeResult::Ready;
        }
      }
      // Gather only from current heads. Stop before crossing a frame boundary
      // so all selected rows remain valid through materialization.
      std::array<MergeHead, ExternalSort::max_fan_in> heads;
      std::array<ExternalSort::Run*, ExternalSort::max_fan_in> run_of;
      size_t active = 0;
      std::optional<Batch> batch;
      try {
        for (auto& run : runs) {
          if (!run.head) continue;
          heads[active].Open(ext.words, ext.sizes, *run.head, spill_ordinals_, run.row, run.head->num_rows());
          run_of[active++] = &run;
          batches_.push_back(*run.head);
        }
        MergeRows<ExternalSort::max_fan_in>(std::span(heads).first(active), ext.words, std::min<uint64_t>(ExternalSort::max_frame_rows, limit - ext.emitted),
                                            FrameBudget(), [&] { return RoomForRow(); }, order_.rows);
        for (size_t i = 0; i < active; ++i) run_of[i]->row = heads[i].row.row;
        auto rows = std::span<const SortRow>(order_.rows);
        // Intermediate runs keep the whole candidate prefix. Only a final
        // merge knows which ranks belong before the requested page.
        if (ext.final_merge && ext.emitted < offset_)
          rows = rows.subspan(std::min<uint64_t>(rows.size(), offset_ - ext.emitted));
        if (!rows.empty()) batch.emplace(Materialize(rows, (ext.final_merge || !spill_ordinals_) ? MaterializeMode::Public : MaterializeMode::SpillFromRuns));
        // The batch has its place before the merge goes on, because Publish() cannot be tried again.
        if (batch && ext.final_merge && collect_ && collected_.size() == collected_.capacity()) collected_.reserve(2 * collected_.size() + 1);
      } catch (const EngineError& error) {
        if (error.code() != ErrorCode::ResourceLimit) throw;
        if (!MergeFewer(runs.size())) {
          if (!TriesAgain()) throw;
          for (size_t i = order_.rows.size(); i--;) run_of[order_.rows[i].batch]->row = order_.rows[i].row;  // These rows come again.
        }
        order_.rows.clear();
        batches_.clear();
        return InvokeResult::Ready;
      }
      if (!order_.rows.empty()) {
        ext.refused = 0;
        ext.emitted += order_.rows.size();
        order_.rows.clear();
        batches_.clear();
        if (!batch) return InvokeResult::Ready;
        return ext.final_merge ? Publish(std::move(*batch)) : WriteFrame(query, std::move(*batch));
      }
    }
    const auto level = ext.level();
    while (ext.runs.size() > first) ext.runs.pop_back();
    ext.merge_count = ext.emitted = 0;
    if (ext.final_merge) {
      ext.shared.clear();
      claims_.OnDisk(false);
      sorted_ = true;  // The ordinary output path publishes EOF or the collected table.
    } else {
      AddRun(level);
      ScheduleMerge();
    }
    return InvokeResult::Ready;
  }

  bool Before(std::span<const Column> a, uint64_t left, std::span<const Column> b, uint64_t right,
              bool earlier_ordinal) const {
    return BeforeRows(*plan_, a, left, b, right, earlier_ordinal);
  }

  bool BeforeWinner(SortRow a, SortRow b) const {
    return Before(Columns(batches_[a.batch]), a.row, Columns(batches_[b.batch]), b.row,
                  std::tie(batch_numbers_[a.batch], a.row) < std::tie(batch_numbers_[b.batch], b.row));
  }

  void KeepBest() {
    const auto& batch = *pending_;
    const auto rows = batch.num_rows();
    const auto columns = Columns(batch);
    const auto before = [this](SortRow a, SortRow b) { return BeforeWinner(a, b); };
    auto& heap = order_.rows;
    bool takes = false;  // any row of this batch
    const auto comes_before = [&](uint64_t row, SortRow kept) {
      return std::tie(batch_number_, row) < std::tie(batch_numbers_[kept.batch], kept.row);
    };
    const auto beats_worst = [&](uint64_t row) {
      const auto worst = heap.front();
      return Before(columns, row, Columns(batches_[worst.batch]), worst.row, comes_before(row, worst));
    };
    if (!next_row_) {
      // The heap may spill between two steps. Runs without ordinals must then hold the rows in the order of the input,
      // because merging takes equal rows from the oldest run first.
      const bool any_order = !external_ || spill_ordinals_;
      from_end_ = any_order && rows && (heap.size() < *plan_->row_limit ? Before(columns, rows - 1, columns, 0, false)
                                                                        : beats_worst(rows - 1));
    }
    const auto step = NextHeapStep(rows, next_row_, from_end_);
    const auto end = step.end;
    uint64_t row = step.begin;
    // Sift only row indexes. A slot changes its owning batch reference once
    // when a new winner replaces the previous occupant.
    while (row < end && heap.size() < *plan_->row_limit) {
      heap.push_back({batches_.size(), row++});
      batches_.push_back(batch);
      batch_numbers_.push_back(batch_number_);
      std::push_heap(heap.begin(), heap.end(), before);
      takes = true;
    }
    const auto replace = [&](uint64_t row) {
      takes = true;
      std::pop_heap(heap.begin(), heap.end(), before);
      const auto slot = heap.back().batch;
      batches_[slot] = batch;
      batch_numbers_[slot] = batch_number_;
      heap.back().row = row;
      std::push_heap(heap.begin(), heap.end(), before);
    };
    const auto worst_at = [&](uint64_t row) {
      const auto worst = heap.front();
      return RowBound{Columns(batches_[worst.batch]), worst.row, comes_before(row, worst)};
    };
    const auto visit = [&](uint64_t from, uint64_t end) { VisitWinners(*plan_, columns, from, end, worst_at, replace); };
    // Within the step, too: first as many rows as the heap holds.
    const auto from = row;
    if (end - from > *plan_->row_limit && beats_worst(end - 1)) {
      visit(end - *plan_->row_limit, end);
      visit(from, end - *plan_->row_limit);
    } else if (from < end) {
      visit(from, end);
    }
    if (auto* cutoff = input_->channel->cutoff.get(); cutoff && heap.size() == *plan_->row_limit) {
      const auto worst = heap.front();
      PublishCutoff(*cutoff, *plan_, Columns(batches_[worst.batch]), worst.row, batch_numbers_[worst.batch] + worst.row);
    }
    if (takes && !std::exchange(pending_kept_, true)) Keeps(batch), taken_.Add(batch, *budget_);
    next_row_ += end - step.begin;
    if (next_row_ == rows) {
      pending_kept_ = false;
      pending_.reset();
      next_row_ = 0;
      if (taken_.AreMany(*budget_, SortMemory{*budget_, input_->channel.get()}.Short(), heap.size())) CopyBest();
    }
  }

  // Copies the rows of the heap out of each batch that keeps much more memory than they take, and lets go of the batch.
  void CopyBest() {
    taken_.Reset();
    auto& heap = order_.rows;
    try {
      // The rows of a batch one after another, in its order. The same order is that of their places in the input.
      std::pmr::vector<std::size_t> places(heap.size(), resource_.get());
      std::iota(places.begin(), places.end(), std::size_t{0});
      std::ranges::sort(places, {}, [&](std::size_t place) { return std::pair(batch_numbers_[heap[place].batch], heap[place].row); });
      std::pmr::vector<SortRow> rows(resource_.get());
      const RowSizes sizes(plan_->schema);
      for (std::size_t begin = 0, end = 0; begin < places.size(); begin = end) {
        const Batch batch = batches_[heap[places[begin]].batch];
        const auto size = sizes(batch);
        uint64_t bytes = 0;
        rows.clear();
        for (; end < places.size() && Columns(batches_[heap[places[end]].batch]).data() == Columns(batch).data(); ++end) {
          rows.push_back({0, heap[places[end]].row});
          bytes += size(rows.back().row);
        }
        if (!TakenBytes::PaysToCopy(bytes, TakenBytes::Of(batch, *budget_))) continue;
        const auto copy = GatherRows(budget_, resource_.get(), plan_->schema, std::span(&batch, 1), std::span<const SortRow>(rows), true);
        for (std::size_t i = 0; i < rows.size(); ++i) {
          auto& kept = heap[places[begin + i]];
          batches_[kept.batch] = copy;
          // The sum of both is the place of the row, also beside other rows of the batch that are on disk already.
          if (spill_ordinals_) batch_numbers_[kept.batch] += kept.row - i;
          kept.row = i;
        }
      }
    } catch (const EngineError& error) {
      if (error.code() != ErrorCode::ResourceLimit) throw;
    }
    kept_most_ = kUnknownBytes;
  }

  enum class MaterializeMode { Public, SpillFromInput, SpillFromRuns };

  template <class Rows>
  Batch Materialize(const Rows& rows, MaterializeMode mode) {
    if (mode == MaterializeMode::Public)
      return GatherRows(budget_, resource_.get(), plan_->schema, batches_, rows, output_->internal_sink && !collect_);
    const auto count = rows.size();
    auto base = GatherRows(budget_, resource_.get(), plan_->schema, batches_, rows, false);
    const auto base_cols = Columns(base);
    std::pmr::vector<Column> columns(base_cols.begin(), base_cols.end(), resource_.get());
    auto ordinals = MutableBuffer::Allocate(budget_, CheckedSize(count, sizeof(uint64_t)));
    auto* out = reinterpret_cast<uint64_t*>(ordinals.data());
    for (std::size_t i = 0; i < count; ++i) {
      const auto& row = rows[i];
      out[i] = mode == MaterializeMode::SpillFromInput
          ? batch_numbers_[row.batch] + row.row
          : Load<uint64_t>(Columns(batches_[row.batch]).back(), row.row);
    }
    columns.push_back({std::move(ordinals).Freeze(), {}});
    return MakeBatch(budget_, external_->spill_schema, count, columns);
  }

  std::shared_ptr<BudgetResource> resource_;
  std::shared_ptr<QueryBudget> budget_;
  std::shared_ptr<Input> input_;
  std::shared_ptr<const BoundPlan> plan_;
  std::shared_ptr<OutputState> output_;
  bool collect_, unordered_input_, spill_ordinals_, input_finished_ = false, sorted_ = false, published_ = false;
  const std::size_t contexts_, order_rows_, sample_rows_, cut_times_, spill_heap_, piece_bytes_, divided_bytes_;
  const double addresses_;
  // What a sort that can write to disk leaves free while it takes in rows, for the stages below it.
  const uint64_t kept_free_;
  SortClaims claims_;
  uint64_t most_below_ = 0;  // The most that these stages have taken.
  uint64_t kept_most_ = 0;   // What the batches keep in memory at most, of a sort with a limit. See Keeps().
  static constexpr uint64_t kUnknownBytes = UINT64_MAX / 2;
  // Whether it has stayed in memory with more than a third of it. And what the query used when the output began.
  bool beyond_third_ = false;
  size_t run_batches_ = 0;  // How many of the batches the run has that goes to disk.
  uint64_t used_before_output_ = 0, output_bytes_ = 0;
  std::pmr::vector<Batch> batches_;
  RowOrder order_;
  std::size_t indexed_batches_ = 0;
  std::size_t foreign_batches_ = 0;  // So many batches from the first on take no memory of the query.
  std::shared_ptr<ExternalSort> external_;
  std::atomic<bool> merges_in_parts_{false};
  std::atomic<bool> writes_run_{false};
  std::optional<SortRanks> ranks_;
  // The keys for `keys_`, which orders the rows unless a key's type or a batch's
  // size is beyond it. `compared_` says this run fell back to comparing rows.
  std::vector<KeyOrder::Key> order_keys_;
  std::unique_ptr<TextRanks> text_ranks_;  // Until the rows are in order.
  bool asked_for_ranks_ = false;
  bool refuses_ranked_ = false;  // See SortStepRows.
  std::optional<KeyOrder> keys_;
  std::atomic<std::size_t> order_available_{0}, order_remaining_{0};
  std::vector<std::size_t> order_slices_;  // For each context, one more than the slice it works on.
  bool compared_ = false;
  std::pmr::vector<uint64_t> batch_numbers_;
  // The rows that the sort had before it went on with a heap, which takes them in the order in which they came.
  std::pmr::vector<Batch> buffered_;
  std::pmr::vector<uint64_t> buffered_numbers_;
  size_t buffered_index_ = 0;
  bool heap_ = false;
  std::optional<Batch> pending_;
  bool pending_kept_ = false;  // Whether the heap has a row of it.
  TakenBytes taken_;           // since the heap looked which batches to copy its rows out of
  Cut cut_;
  std::pmr::vector<Mark> marks_;  // A heap with the last one in the order on top. Together they stand for these rows:
  uint64_t marked_rows_ = 0, marked_bytes_ = 0;
  Split split_;
  std::atomic<bool> split_refused_{false};
  // Of a pass over the batches: how many nobody has claimed yet, how many are not done, and the rows before the candidate.
  std::atomic<size_t> cut_available_{0}, cut_remaining_{0};
  std::atomic<uint64_t> cut_before_{0};
  uint64_t next_batch_number_ = 0, next_row_ordinal_ = 0, batch_number_ = 0, next_row_ = 0;
  bool from_end_ = false;  // KeepBest takes the rows of the pending batch from its end.
  std::shared_ptr<BudgetResource> collected_resource_;
  std::pmr::vector<Batch> collected_;
  uint64_t position_;
  std::size_t heap_size_ = 0;
  uint64_t offset_;  // How many rows the last merge has to leave out at the start.
  // Parallel materialization state. Protected by emit_mutex_ once emit_mode_
  // transitions from Pending to ParallelCollect or ParallelStream.
  std::atomic<EmitMode> emit_mode_{EmitMode::Pending};
  std::mutex emit_mutex_;
  std::pmr::vector<std::optional<Batch>> emit_collected_;
  std::pmr::vector<EmitSlot> emit_ring_;
  std::pmr::vector<std::shared_ptr<BudgetResource>> emit_resources_;
  SharedSources sources_;  // Of batches_, while the rows go out. Nothing if there is no memory for that.
  std::size_t emit_workers_ = 0, emit_chunk_rows_;
  std::size_t emit_start_pos_ = 0, emit_output_rows_ = 0, emit_total_chunks_ = 0;
  std::size_t emit_next_chunk_ = 0, emit_done_chunks_ = 0, emit_rewind_chunk_ = SIZE_MAX;
  std::size_t emit_next_pos_ = 0, emit_rewind_pos_ = 0, emit_in_flight_ = 0;
  uint64_t emit_next_ordinal_ = 0, emit_drain_ordinal_ = 0, emit_rewind_ordinal_ = UINT64_MAX;
  bool emit_serial_fallback_ = false, emit_finishing_ = false, emit_ring_waiters_ = false;
};

struct HeapEntry {
  uint32_t batch;
  uint32_t row;
  uint64_t ordinal;
};

struct LocalTopKHeap {
  std::shared_ptr<BudgetResource> resource;
  const SortMemory* memory;
  std::pmr::vector<Batch> batches;
  std::pmr::vector<HeapEntry> heap;
  std::optional<Batch> pending;
  uint64_t pending_ordinal = 0, next_row = 0;
  bool from_end = false;  // The rows of the pending batch are taken from its end.
  uint32_t pending_batch_id = UINT32_MAX;
  uint32_t batches_since_compact = 0;
  TakenBytes taken_since_compact;

  LocalTopKHeap(std::shared_ptr<BudgetResource> res, const SortMemory& memory)
      : resource(std::move(res)), memory(&memory), batches(resource.get()), heap(resource.get()) {}

  void Reset() {
    pending.reset();
    next_row = 0;
    pending_batch_id = UINT32_MAX;
    batches_since_compact = 0;
    taken_since_compact.Reset();
    std::pmr::vector<HeapEntry>(resource.get()).swap(heap);
    batches.clear();
    std::pmr::vector<Batch>(resource.get()).swap(batches);
  }

  void DropUnreferenced() {
    batches_since_compact = 0;
    taken_since_compact.Reset();
    if (heap.empty()) {
      batches.clear();
      return;
    }
    std::pmr::vector<uint32_t> live_counts(batches.size(), 0, resource.get());
    for (const auto& entry : heap) ++live_counts[entry.batch];
    std::pmr::vector<uint32_t> remap(batches.size(), UINT32_MAX, resource.get());
    uint32_t kept = 0;
    for (uint32_t b = 0; b < batches.size(); ++b) {
      if (live_counts[b] == 0) continue;
      remap[b] = kept;
      if (kept != b) batches[kept] = std::move(batches[b]);
      ++kept;
    }
    batches.erase(batches.begin() + kept, batches.end());
    for (auto& entry : heap) entry.batch = remap[entry.batch];
  }

  void Compact(const BoundPlan& plan, const std::shared_ptr<QueryBudget>& budget) {
    DropUnreferenced();
    if (batches.empty()) return;
    const uint32_t kept = static_cast<uint32_t>(batches.size());
    std::pmr::vector<uint32_t> live_counts(kept, 0, resource.get());
    for (const auto& entry : heap) ++live_counts[entry.batch];

    // 2. Copy the rows out of each batch that keeps much more memory than they
    //    take, and with little memory out of each that has other rows too. Keep
    //    the rest by reference, above all batches that take no memory of the
    //    query. Many tiny batches of its own become one only when their
    //    combined copy fits in headroom.
    auto headroom = [&]() -> uint64_t {
      return budget->state()->Room();
    };
    const bool pressure = memory->Short();

    std::pmr::vector<uint8_t> mode(kept, 0, resource.get());  // 0=keep, 1=sparse, 2=dense-charged
    std::pmr::vector<uint64_t> live_bytes(kept, 0, resource.get());
    const RowSizes sizes(plan.schema);
    for (const auto& entry : heap) live_bytes[entry.batch] += sizes(batches[entry.batch])(entry.row);
    uint32_t sparse_count = 0, dense_charged_count = 0;
    uint64_t sparse_live_bytes = 0, dense_live_bytes = 0;
    for (uint32_t b = 0; b < kept; ++b) {
      const bool dense = live_counts[b] == batches[b].num_rows(), borrowed = BatchHasBorrowedBuffers(batches[b], *budget);
      if (TakenBytes::PaysToCopy(live_bytes[b], TakenBytes::Of(batches[b], *budget)) || (pressure && !dense && !borrowed)) {
        mode[b] = 1;
        ++sparse_count;
        sparse_live_bytes += live_bytes[b];
      } else if (dense && !borrowed) {
        mode[b] = 2;
        ++dense_charged_count;
        dense_live_bytes += live_bytes[b];
      }
    }
    if (sparse_count == 0 && dense_charged_count < 16) return;

    const uint64_t avail = headroom();
    const bool coalesce_dense = dense_charged_count >= 16 &&
        dense_live_bytes <= std::min<uint64_t>(256 << 10, avail / 4);
    if (!coalesce_dense) {
      for (uint32_t b = 0; b < kept; ++b) {
        if (mode[b] == 2) mode[b] = 0;
      }
      dense_charged_count = 0;
      dense_live_bytes = 0;
    }
    const uint32_t target_count = sparse_count + dense_charged_count;
    const uint64_t target_bytes = sparse_live_bytes + dense_live_bytes;
    if (target_count == 0) return;

    // 3a. Fast path when the combined copy fits comfortably in headroom.
    if (target_count >= 2 && target_bytes <= avail / 4) {
      std::pmr::vector<SortRow> rows(resource.get());
      std::pmr::vector<uint32_t> heap_indices(resource.get());
      rows.reserve(heap.size());
      heap_indices.reserve(heap.size());
      for (uint32_t hi = 0; hi < heap.size(); ++hi) {
        if (mode[heap[hi].batch] != 0) {
          rows.push_back({heap[hi].batch, heap[hi].row});
          heap_indices.push_back(hi);
        }
      }
      try {
        auto compacted = MaterializeRows(budget, resource.get(), plan.schema, batches, rows);
        std::pmr::vector<uint32_t> new_id(kept, UINT32_MAX, resource.get());
        uint32_t next_id = 0;
        for (uint32_t b = 0; b < kept; ++b) {
          if (mode[b] != 0) continue;
          new_id[b] = next_id;
          if (next_id != b) batches[next_id] = std::move(batches[b]);
          ++next_id;
        }
        batches.erase(batches.begin() + next_id, batches.end());
        const uint32_t comp_id = static_cast<uint32_t>(batches.size());
        batches.push_back(std::move(compacted));
        for (auto& entry : heap) {
          if (mode[entry.batch] == 0) entry.batch = new_id[entry.batch];
        }
        for (uint32_t i = 0; i < heap_indices.size(); ++i) {
          auto& entry = heap[heap_indices[i]];
          entry.batch = comp_id;
          entry.row = i;
        }
        return;
      } catch (const EngineError& error) {
        if (error.code() != ErrorCode::ResourceLimit) throw;
      }
    }

    // 3b. Tight-headroom / wide-row path: compact sparse charged batches one
    //     at a time (smallest live footprint first) so each old batch is
    //     released before the next temporary copy is allocated.
    if (sparse_count == 0) return;
    std::pmr::vector<uint32_t> order(resource.get());
    order.reserve(sparse_count);
    for (uint32_t b = 0; b < kept; ++b) {
      if (mode[b] == 1) order.push_back(b);
    }
    std::sort(order.begin(), order.end(), [&](uint32_t a, uint32_t b) {
      return live_bytes[a] < live_bytes[b];
    });
    std::pmr::vector<SortRow> rows(resource.get());
    std::pmr::vector<uint32_t> heap_indices(resource.get());
    for (const uint32_t b : order) {
      const uint64_t cur_avail = headroom();
      if (live_bytes[b] >= cur_avail || cur_avail - live_bytes[b] < 4096) continue;
      rows.clear();
      heap_indices.clear();
      rows.reserve(live_counts[b]);
      heap_indices.reserve(live_counts[b]);
      for (uint32_t hi = 0; hi < heap.size(); ++hi) {
        if (heap[hi].batch == b) {
          rows.push_back({b, heap[hi].row});
          heap_indices.push_back(hi);
        }
      }
      try {
        auto compacted = MaterializeRows(budget, resource.get(), plan.schema, batches, rows);
        batches[b] = std::move(compacted);
        for (uint32_t i = 0; i < heap_indices.size(); ++i) {
          heap[heap_indices[i]].row = i;
        }
      } catch (const EngineError& error) {
        if (error.code() != ErrorCode::ResourceLimit) throw;
      }
    }
  }

  // Returns true when pending batch is completely consumed.
  bool Step(const BoundPlan& plan, const std::shared_ptr<QueryBudget>& budget, uint64_t limit, TopKCutoff* cutoff) {
    const auto& batch = *pending;
    const auto rows = batch.num_rows();
    const auto columns = Columns(batch);
    const auto before = [&](const HeapEntry& a, const HeapEntry& b) {
      return BeforeRows(plan, Columns(batches[a.batch]), a.row,
                        Columns(batches[b.batch]), b.row, a.ordinal < b.ordinal);
    };
    auto ensure_batch = [&]() -> uint32_t {
      if (pending_batch_id == UINT32_MAX) {
        pending_batch_id = static_cast<uint32_t>(batches.size());
        batches.push_back(batch);
        ++batches_since_compact;
        taken_since_compact.Add(batch, *budget);
      }
      return pending_batch_id;
    };
    const auto beats_worst = [&](uint64_t row) {
      const auto worst = heap.front();
      return BeforeRows(plan, columns, row, Columns(batches[worst.batch]), worst.row, pending_ordinal + row < worst.ordinal);
    };
    if (!next_row) from_end = rows && (heap.size() < limit ? BeforeRows(plan, columns, rows - 1, columns, 0, false)
                                                           : beats_worst(rows - 1));
    const auto step = NextHeapStep(rows, next_row, from_end);
    const auto end = step.end;
    uint64_t row = step.begin;
    while (row < end && heap.size() < limit) {
      const uint32_t bid = ensure_batch();
      heap.push_back({bid, static_cast<uint32_t>(row), pending_ordinal + row});
      ++row;
      std::push_heap(heap.begin(), heap.end(), before);
    }
    const auto replace = [&](uint64_t row) {
      const uint32_t bid = ensure_batch();
      std::pop_heap(heap.begin(), heap.end(), before);
      heap.back() = {bid, static_cast<uint32_t>(row), pending_ordinal + row};
      std::push_heap(heap.begin(), heap.end(), before);
    };
    const auto worst_at = [&](uint64_t row) {
      const auto worst = heap.front();
      return RowBound{Columns(batches[worst.batch]), worst.row, pending_ordinal + row < worst.ordinal};
    };
    const auto visit = [&](uint64_t from, uint64_t end) { VisitWinners(plan, columns, from, end, worst_at, replace); };
    const auto from = row;
    if (end - from > limit && beats_worst(end - 1)) {
      visit(end - limit, end);
      visit(from, end - limit);
    } else if (from < end) {
      visit(from, end);
    }
    if (cutoff && heap.size() == limit) {
      const auto worst = heap.front();
      PublishCutoff(*cutoff, plan, Columns(batches[worst.batch]), worst.row, worst.ordinal);
    }
    next_row += end - step.begin;
    if (next_row < rows) return false;
    pending.reset();
    next_row = 0;
    pending_batch_id = UINT32_MAX;
    if (batches_since_compact >= 16 || taken_since_compact.AreMany(*budget, false, heap.size()) ||
        (batches_since_compact && memory->Short())) Compact(plan, budget);
    return true;
  }
};

class ParallelTopKState {
 public:
  ParallelTopKState(std::shared_ptr<BudgetResource> resource, std::shared_ptr<QueryBudget> budget,
      std::shared_ptr<Input> input, std::shared_ptr<const BoundPlan> plan,
      std::shared_ptr<OutputState> output, bool collect, std::size_t workers)
      : resource_(std::move(resource)), budget_(std::move(budget)), input_(std::move(input)),
        plan_(std::move(plan)), output_(std::move(output)), collect_(collect),
        unordered_input_(input_->channel && !input_->channel->ordered_output),
        spill_enabled_(resource_->ledger()->spill != nullptr),
        limit_(*plan_->row_limit), position_(plan_->row_offset),
        active_workers_(workers),
        memory_{*budget_, input_->channel.get()},
        locals_(resource_.get()),
        idle_(resource_.get()),
        held_(workers, nullptr, resource_.get()),
        merge_src_bids_(resource_.get()),
        collected_resource_(std::make_shared<BudgetResource>(budget_)),
        collected_(collected_resource_.get()) {
    if (!input_->channel) throw EngineError(ErrorCode::Internal, "sort requires a stage channel");
    locals_.reserve(workers);
    for (size_t i = 0; i < workers; ++i)
      locals_.emplace_back(std::make_shared<BudgetResource>(budget_), memory_);
    idle_.reserve(workers);
    for (size_t i = workers; i-- > 0;) idle_.push_back(&locals_[i]);
  }

  InvokeResult Invoke(QueryState& query, std::size_t index) {
    if (query.IsTerminal()) return InvokeResult::Cancelled;
    if (output_->stopped) return InvokeResult::Finished;
    if (index >= locals_.size()) {
      return output_->finished.load(std::memory_order_acquire) ? InvokeResult::Finished : InvokeResult::Waiting;
    }

    auto phase = phase_.load(std::memory_order_acquire);
    if (phase == Phase::Accumulate) {
      auto*& local = held_[index];
      if (!local) {
        if (index >= active_workers_.load(std::memory_order_acquire)) {
          return InvokeResult::Waiting;
        }
        // Lock-free fast path when channel has no batch and is not finished yet.
        auto& source = *input_->channel;
        if (!source.has_batch.load(std::memory_order_acquire) &&
            !source.finished.load(std::memory_order_acquire)) {
          return InvokeResult::Waiting;
        }
        std::optional<Batch> batch;
        uint64_t batch_ordinal = 0;
        bool wake_producer = false, wake_merge = false, eof = false, paused = false;
        {
          std::lock_guard state_lock(state_mutex_);
          phase = phase_.load(std::memory_order_relaxed);
          if (phase == Phase::Accumulate) {
            if (!folding_ && (spill_enabled_ || active_workers_.load(std::memory_order_relaxed) > 1) && memory_.StaysShort()) {
              folding_ = true;
              if (in_flight_ == 0) {
                const auto next = spill_enabled_ ? Phase::Spill : Phase::Fold;
                phase_.store(next, std::memory_order_release);
                phase = next;
                wake_merge = true;
              }
            }
            if (phase == Phase::Accumulate &&
                (folding_ || index >= active_workers_.load(std::memory_order_relaxed))) {
              paused = true;
            } else if (phase == Phase::Accumulate) {
              {
                std::lock_guard source_lock(source.mutex);
                batch = source.TakeBatch(&wake_producer, &batch_ordinal);
                if (batch) {
                  if (output_->op) output_->op->Input(batch->num_rows());
                  if (!unordered_input_) {
                    batch_ordinal = next_row_ordinal_;
                    next_row_ordinal_ += batch->num_rows();
                  }
                } else {
                  eof = source.finished;
                }
              }
              if (batch && batch->num_rows()) {
                ++in_flight_;
                local = idle_.back();
                idle_.pop_back();
              } else if (eof) {
                input_eof_ = true;
                if (in_flight_ == 0) {
                  phase_.store(Phase::Merge, std::memory_order_release);
                  phase = Phase::Merge;
                  wake_merge = true;
                }
              }
            }
          }
        }
        if (wake_producer || wake_merge) query.Wake();
        if (paused) return InvokeResult::Waiting;
        if (phase != Phase::Accumulate) {
          if (index != 0) return InvokeResult::Waiting;
        } else if (batch) {
          if (batch->num_rows() == 0) return InvokeResult::Ready;
          local->pending.emplace(std::move(*batch));
          local->pending_ordinal = batch_ordinal;
          local->next_row = 0;
          local->pending_batch_id = UINT32_MAX;
        } else {
          return InvokeResult::Waiting;
        }
      }
      if (phase == Phase::Accumulate) {
        bool completed = false;
        struct InFlightGuard {
          ParallelTopKState& self;
          bool active = true;
          ~InFlightGuard() {
            if (!active) return;
            std::lock_guard lock(self.state_mutex_);
            if (self.in_flight_) --self.in_flight_;
          }
        } guard{*this};
        {
          ProfileScope scope(output_->op);
          completed = local->Step(*plan_, budget_, limit_, input_->channel->cutoff.get());
        }
        if (!completed) {
          guard.active = false;
          return InvokeResult::Ready;
        }
        bool wake_merge = false, paused = false;
        const bool pressure = memory_.StaysShort();
        {
          std::lock_guard state_lock(state_mutex_);
          guard.active = false;
          --in_flight_;
          idle_.push_back(std::exchange(local, nullptr));
          if (pressure && !folding_ && (spill_enabled_ || active_workers_.load(std::memory_order_relaxed) > 1)) {
            folding_ = true;
          }
          if (in_flight_ == 0) {
            if (folding_ && spill_enabled_) {
              phase_.store(Phase::Spill, std::memory_order_release);
              phase = Phase::Spill;
              wake_merge = true;
            } else if (input_eof_) {
              phase_.store(Phase::Merge, std::memory_order_release);
              phase = Phase::Merge;
              wake_merge = true;
            } else if (folding_) {
              phase_.store(Phase::Fold, std::memory_order_release);
              phase = Phase::Fold;
              wake_merge = true;
            }
          } else if (folding_) {
            paused = true;
          }
        }
        if (wake_merge) query.Wake();
        if (phase != Phase::Accumulate) return index == 0 ? InvokeResult::Ready : InvokeResult::Waiting;
        return paused ? InvokeResult::Waiting : InvokeResult::Ready;
      }
    }

    if (index != 0) {
      return output_->finished.load(std::memory_order_acquire) ? InvokeResult::Finished : InvokeResult::Waiting;
    }

    if (phase == Phase::Serial) return serial_->Invoke(query);
    if (phase == Phase::Spill) return SpillStep(query);

    if (phase == Phase::Fold) {
      ProfileScope scope(output_->op, "TopK.Merge");
      if (!merge_started_) {
        merge_started_ = true;
        merge_target_ = 0;
        merge_idx_ = 1;
        merge_pos_ = 0;
        merge_src_bids_.clear();
      }
      if (StepMerge(active_workers_.load(std::memory_order_relaxed))) {
        auto& dst = locals_[0];
        if (dst.batches_since_compact >= 1) dst.Compact(*plan_, budget_);
        merge_started_ = false;
        merge_idx_ = 0;
        merge_pos_ = 0;
        merge_src_bids_.clear();
        {
          std::lock_guard state_lock(state_mutex_);
          active_workers_.store(1, std::memory_order_release);
          idle_.assign(1, &locals_[0]);  // The only one that is not empty.
          folding_ = false;
          phase_.store(input_eof_ ? Phase::Merge : Phase::Accumulate, std::memory_order_release);
        }
      }
      return InvokeResult::Ready;
    }

    if (phase == Phase::Merge) {
      ProfileScope scope(output_->op, "TopK.Merge");
      if (!merge_started_) {
        merge_started_ = true;
        merge_pos_ = 0;
        merge_src_bids_.clear();
        // Adopt the first non-empty local heap in place (same BudgetResource, zero copy).
        while (merge_idx_ < locals_.size() && locals_[merge_idx_].heap.empty()) {
          locals_[merge_idx_].Reset();
          ++merge_idx_;
        }
        merge_target_ = merge_idx_;
        if (merge_idx_ < locals_.size()) ++merge_idx_;
      }
      if (StepMerge(locals_.size())) {
        merge_src_bids_.clear();
        std::pmr::vector<uint32_t>(resource_.get()).swap(merge_src_bids_);
        if (spill_enabled_ && memory_.StaysShort()) {
          phase_.store(Phase::Spill, std::memory_order_release);
          return InvokeResult::Ready;
        }
        heap_size_ = merge_target_ < locals_.size() ? locals_[merge_target_].heap.size() : 0;
        phase_.store(Phase::Order, std::memory_order_release);
      } else if (merge_pos_ == 0 && spill_enabled_ && memory_.StaysShort()) {
        merge_src_bids_.clear();
        std::pmr::vector<uint32_t>(resource_.get()).swap(merge_src_bids_);
        phase_.store(Phase::Spill, std::memory_order_release);
      }
      return InvokeResult::Ready;
    }

    if (phase == Phase::Order) {
      ProfileScope scope(output_->op, "TopK.Order");
      if (merge_target_ < locals_.size()) {
        auto& dst = locals_[merge_target_];
        const auto before = [&](const HeapEntry& a, const HeapEntry& b) {
          return BeforeRows(*plan_, Columns(dst.batches[a.batch]), a.row,
                            Columns(dst.batches[b.batch]), b.row, a.ordinal < b.ordinal);
        };
        const size_t stop = heap_size_ - std::min(heap_size_, RowOrder::run_rows);
        while (heap_size_ > stop) {
          std::pop_heap(dst.heap.begin(), dst.heap.begin() + heap_size_, before);
          --heap_size_;
        }
      }
      if (heap_size_ == 0) phase_.store(Phase::Emit, std::memory_order_release);
      return InvokeResult::Ready;
    }

    {
      std::lock_guard lock(output_->mutex);
      if (output_->failed) return InvokeResult::Cancelled;
      if (output_->batch) return output_->BlockProducer();
    }
    ProfileScope publish(output_->op);
    const size_t output_rows = merge_target_ < locals_.size()
        ? std::min<uint64_t>(limit_, locals_[merge_target_].heap.size()) : 0;
    if (position_ < output_rows) {
      auto& dst = locals_[merge_target_];
      const auto count = std::min<size_t>(emit_chunk_rows_, static_cast<size_t>(output_rows - position_));
      std::optional<Batch> batch;
      try {
        std::pmr::vector<SortRow> rows(resource_.get());
        rows.reserve(count);
        for (size_t i = 0; i < count; ++i) {
          const auto& e = dst.heap[static_cast<size_t>(position_) + i];
          rows.push_back({e.batch, e.row});
        }
        batch.emplace(MaterializeRows(budget_, resource_.get(), plan_->schema, dst.batches, rows));
      } catch (const EngineError& error) {
        if (error.code() != ErrorCode::ResourceLimit) throw;
        if (!collect_ && count > 1) {
          emit_chunk_rows_ = count / 2;
          return InvokeResult::Ready;
        }
        if (spill_enabled_ && position_ == plan_->row_offset) {
          already_ordered_ = true;
          phase_.store(Phase::Spill, std::memory_order_release);
          return InvokeResult::Ready;
        }
        throw;
      }
      position_ += count;
      std::lock_guard lock(output_->mutex);
      if (output_->failed) return InvokeResult::Cancelled;
      output_->CountOutput(batch->num_rows());
      if (collect_) collected_.push_back(std::move(*batch));
      else output_->batch.emplace(std::move(*batch));
      output_->Notify();
      return InvokeResult::Ready;
    }
    for (auto& local : locals_) local.Reset();
    if (query.IsTerminal()) return InvokeResult::Cancelled;
    if (collect_) {
      if (published_) return InvokeResult::Waiting;
      auto table = MakeTable(plan_->schema, collected_resource_, std::move(collected_));
      std::lock_guard lock(output_->mutex);
      if (output_->failed) return InvokeResult::Cancelled;
      output_->table.emplace(std::move(table));
      published_ = true;
      output_->Notify();
      return InvokeResult::Waiting;
    }
    {
      std::lock_guard lock(output_->mutex);
      if (output_->failed) return InvokeResult::Cancelled;
      output_->finished = true;
      output_->Notify();
    }
    query.Wake();
    return InvokeResult::Finished;
  }

 private:
  bool StepMerge(size_t merge_end) {
    while (merge_idx_ < merge_end && locals_[merge_idx_].heap.empty()) {
      locals_[merge_idx_].Reset();
      ++merge_idx_;
    }
    if (merge_idx_ >= merge_end) return true;
    auto& dst = locals_[merge_target_];
    auto& src = locals_[merge_idx_];
    if (merge_pos_ == 0) {
      merge_src_bids_.assign(src.batches.size(), UINT32_MAX);
    }
    const auto before = [&](const HeapEntry& a, const HeapEntry& b) {
      return BeforeRows(*plan_, Columns(dst.batches[a.batch]), a.row,
                        Columns(dst.batches[b.batch]), b.row, a.ordinal < b.ordinal);
    };
    auto ensure_src_batch = [&](uint32_t src_batch_id) -> uint32_t {
      auto& mapped = merge_src_bids_[src_batch_id];
      if (mapped == UINT32_MAX) {
        mapped = static_cast<uint32_t>(dst.batches.size());
        dst.batches.push_back(src.batches[src_batch_id]);
        ++dst.batches_since_compact;
      }
      return mapped;
    };
    const auto end = std::min<size_t>(src.heap.size(), merge_pos_ + RowOrder::run_rows);
    const auto& key0 = plan_->order.front();
    const auto type0 = plan_->schema.fields[key0.column].type;
    const bool fast_key0 = type0 != Type::Boolean && !type0.is_floating() && !type0.has_byte_offsets();
    for (; merge_pos_ < end; ++merge_pos_) {
      const auto& cand = src.heap[merge_pos_];
      const auto src_cols = Columns(src.batches[cand.batch]);
      if (dst.heap.size() < limit_) {
        const uint32_t bid = ensure_src_batch(cand.batch);
        dst.heap.push_back({bid, cand.row, cand.ordinal});
        std::push_heap(dst.heap.begin(), dst.heap.end(), before);
      } else {
        const auto& worst = dst.heap.front();
        const auto worst_cols = Columns(dst.batches[worst.batch]);
        if (fast_key0) {
          const auto& src_k0 = src_cols[key0.column];
          const bool c_valid = Valid(src_k0, cand.row);
          const bool w_valid = Valid(worst_cols[key0.column], worst.row);
          if (c_valid != w_valid) {
            if (key0.nulls_first == c_valid) continue;
          } else if (c_valid) {
            const auto cv = Value(type0, src_k0, cand.row);
            const auto wv = Value(type0, worst_cols[key0.column], worst.row);
            if (key0.descending ? (cv < wv) : (cv > wv)) continue;
            if (cv == wv && !BeforeRows(*plan_, src_cols, cand.row, worst_cols, worst.row,
                                        cand.ordinal < worst.ordinal)) continue;
          } else if (!BeforeRows(*plan_, src_cols, cand.row, worst_cols, worst.row,
                                 cand.ordinal < worst.ordinal)) {
            continue;
          }
        } else if (!BeforeRows(*plan_, src_cols, cand.row, worst_cols, worst.row,
                               cand.ordinal < worst.ordinal)) {
          continue;
        }
        const uint32_t bid = ensure_src_batch(cand.batch);
        std::pop_heap(dst.heap.begin(), dst.heap.end(), before);
        dst.heap.back() = {bid, cand.row, cand.ordinal};
        std::push_heap(dst.heap.begin(), dst.heap.end(), before);
      }
    }
    if (merge_pos_ == src.heap.size()) {
      src.Reset();
      ++merge_idx_;
      merge_pos_ = 0;
      merge_src_bids_.clear();
      if (dst.batches_since_compact >= 16 || (dst.batches_since_compact && memory_.Short())) dst.Compact(*plan_, budget_);
    }
    return false;
  }

  Batch MaterializeSpillFrame(const LocalTopKHeap& local, size_t start, size_t count,
                              const Schema& spill_schema) {
    auto slice_single = [&](size_t idx) {
      const auto& e = local.heap[idx];
      const auto src_cols = Columns(local.batches[e.batch]);
      std::pmr::vector<Column> columns(src_cols.begin(), src_cols.end(), resource_.get());
      GoToRow(budget_, spill_schema, columns, e.row);
      auto ordinals = MutableBuffer::Allocate(budget_, sizeof(uint64_t));
      std::memcpy(ordinals.data(), &e.ordinal, sizeof(uint64_t));
      columns.push_back({std::move(ordinals).Freeze(), {}});
      return MakeSinkBatch(budget_, spill_schema, 1, columns);
    };
    if (count == 1) return slice_single(start);
    std::pmr::vector<SortRow> rows(resource_.get());
    rows.reserve(count);
    for (size_t i = 0; i < count; ++i) {
      const auto& e = local.heap[start + i];
      rows.push_back({e.batch, e.row});
    }
    auto base = MaterializeRows(budget_, resource_.get(), plan_->schema, local.batches, rows);
    const auto base_cols = Columns(base);
    std::pmr::vector<Column> columns(base_cols.begin(), base_cols.end(), resource_.get());
    auto ordinals = MutableBuffer::Allocate(budget_, CheckedSize(count, sizeof(uint64_t)));
    auto* out = reinterpret_cast<uint64_t*>(ordinals.data());
    for (size_t i = 0; i < count; ++i) out[i] = local.heap[start + i].ordinal;
    columns.push_back({std::move(ordinals).Freeze(), {}});
    return MakeBatch(budget_, spill_schema, count, columns);
  }

  InvokeResult SpillStep(QueryState& query) {
    ProfileScope scope(output_->op, "Sort.SpillRun");
    if (!serial_) {
      merge_src_bids_.clear();
      std::pmr::vector<uint32_t>(resource_.get()).swap(merge_src_bids_);
      for (auto& local : locals_) {
        try {
          local.DropUnreferenced();
        } catch (const EngineError& error) {
          if (error.code() != ErrorCode::ResourceLimit) throw;
        }
      }
      serial_ = std::allocate_shared<SortState>(
          ResourceAllocator<SortState>(resource_),
          resource_, budget_, input_, plan_, output_, collect_,
          /*contexts=*/1, SortStepRows{}, /*track_row_ordinals=*/true, next_row_ordinal_);
      spill_local_idx_ = 0;
      spill_row_pos_ = 0;
      spill_heap_size_ = 0;
      spill_local_ordered_ = false;
    }
    while (spill_local_idx_ < locals_.size() && locals_[spill_local_idx_].heap.empty()) {
      locals_[spill_local_idx_].Reset();
      ++spill_local_idx_;
      spill_local_ordered_ = false;
      spill_row_pos_ = 0;
    }
    if (spill_local_idx_ < locals_.size()) {
      auto& local = locals_[spill_local_idx_];
      if (!spill_local_ordered_) {
        if (already_ordered_) {
          spill_local_ordered_ = true;
          spill_row_pos_ = 0;
        } else {
          if (spill_heap_size_ == 0) spill_heap_size_ = local.heap.size();
          const auto before = [&](const HeapEntry& a, const HeapEntry& b) {
            return BeforeRows(*plan_, Columns(local.batches[a.batch]), a.row,
                              Columns(local.batches[b.batch]), b.row, a.ordinal < b.ordinal);
          };
          const size_t stop = spill_heap_size_ - std::min(spill_heap_size_, RowOrder::run_rows);
          while (spill_heap_size_ > stop) {
            std::pop_heap(local.heap.begin(), local.heap.begin() + spill_heap_size_, before);
            --spill_heap_size_;
          }
          if (spill_heap_size_ == 0) {
            spill_local_ordered_ = true;
            spill_row_pos_ = 0;
          }
          return InvokeResult::Ready;
        }
      }
      if (spill_row_pos_ < local.heap.size()) {
        const uint64_t frame_budget = std::min<uint64_t>(256 * 1024, budget_->state()->limit / 32);
        const RowSizes sizes(plan_->schema);
        size_t count = 0;
        uint64_t bytes = 0;
        while (spill_row_pos_ + count < local.heap.size() && count < ExternalSort::max_frame_rows) {
          const auto& e = local.heap[spill_row_pos_ + count];
          const auto size = sizes(local.batches[e.batch])(e.row) + sizeof(uint64_t);
          if (count && bytes + size > frame_budget) break;
          bytes += size;
          ++count;
        }
        std::optional<Batch> batch;
        try {
          batch.emplace(MaterializeSpillFrame(local, spill_row_pos_, count, serial_->SpillSchema()));
        } catch (const EngineError& error) {
          if (count == 1 || error.code() != ErrorCode::ResourceLimit) throw;
          count = 1;
          batch.emplace(MaterializeSpillFrame(local, spill_row_pos_, 1, serial_->SpillSchema()));
        }
        spill_row_pos_ += count;
        query.StartIO(0, [this, batch = std::move(*batch)] {
          if (!spill_dest_) spill_dest_.emplace(resource_->ledger());
          auto& file = *spill_dest_;
          const auto start = file.size();
          SpillWriter::Write(file, batch, budget_);
          spill_largest_frame_ = std::max(spill_largest_frame_, file.size() - start);
        });
        return InvokeResult::Ready;
      }
      serial_->AdoptSpilledRun(std::move(*spill_dest_), spill_largest_frame_);
      spill_dest_.reset();
      spill_largest_frame_ = 1;
      local.Reset();
      ++spill_local_idx_;
      spill_local_ordered_ = false;
      spill_row_pos_ = 0;
      return InvokeResult::Ready;
    }
    serial_->PrepareHandoffMerge();
    phase_.store(Phase::Serial, std::memory_order_release);
    return InvokeResult::Ready;
  }

  enum class Phase : uint8_t { Accumulate, Fold, Merge, Order, Emit, Spill, Serial };
  std::shared_ptr<BudgetResource> resource_;
  std::shared_ptr<QueryBudget> budget_;
  std::shared_ptr<Input> input_;
  std::shared_ptr<const BoundPlan> plan_;
  std::shared_ptr<OutputState> output_;
  bool collect_, unordered_input_, spill_enabled_, published_ = false;
  uint64_t limit_;
  uint64_t position_ = 0;
  size_t heap_size_ = 0, emit_chunk_rows_ = 32768;
  std::mutex state_mutex_;
  std::atomic<Phase> phase_{Phase::Accumulate};
  std::atomic<size_t> active_workers_{1};
  size_t in_flight_ = 0;
  bool input_eof_ = false, folding_ = false, already_ordered_ = false;
  uint64_t next_row_ordinal_ = 0;
  SortMemory memory_;
  std::pmr::vector<LocalTopKHeap> locals_;
  // A context takes the heap that was used last, for one batch. If few rows come, because a filter leaves few, one or two
  // heaps get them all. A heap of its own for each context would fill late or never, and only a full one bounds the scan.
  std::pmr::vector<LocalTopKHeap*> idle_, held_;
  bool merge_started_ = false;
  size_t merge_target_ = 0, merge_idx_ = 0, merge_pos_ = 0;
  std::pmr::vector<uint32_t> merge_src_bids_;
  std::shared_ptr<SortState> serial_;
  size_t spill_local_idx_ = 0, spill_row_pos_ = 0, spill_heap_size_ = 0;
  bool spill_local_ordered_ = false;
  std::optional<SpillFile> spill_dest_;
  uint64_t spill_largest_frame_ = 1;
  std::shared_ptr<BudgetResource> collected_resource_;
  std::pmr::vector<Batch> collected_;
};
}  // namespace

namespace {
// Runs this short are ordered by insertion on their words; a radix pass costs 256 counters.
constexpr std::size_t kInsertionRows = 64;
}  // namespace

bool KeyOrder::Supports(std::span<const Key> keys) {
  return !keys.empty() && std::ranges::all_of(keys, [](const Key& key) {
    switch (key.type.id()) {
      case TypeId::Boolean: case TypeId::Int8: case TypeId::Int16: case TypeId::Int32: case TypeId::Int64:
      case TypeId::UInt8: case TypeId::UInt16: case TypeId::UInt32: case TypeId::UInt64:
      case TypeId::kTime32: case TypeId::Date32: case TypeId::kDate64: case TypeId::Timestamp:
      case TypeId::kTime64: case TypeId::kDuration: case TypeId::Decimal128: case TypeId::Float32: case TypeId::Float64:
        return true;
      default:
        return key.type.has_byte_offsets();
    }
  });
}

KeyOrder::KeyOrder(std::pmr::memory_resource* resource, std::span<const Key> keys, std::span<const Batch> batches,
                   std::span<const uint64_t> batch_numbers, std::size_t quantum)
    : slices_(resource), level_(resource), next_level_(resource), resource_(resource), keys_(resource), batches_(batches),
      batch_numbers_(batch_numbers), quantum_(std::max<std::size_t>(quantum, 1)), starts_(resource), ranges_(resource),
      walk_{} {
  keys_.reserve(keys.size());
  for (const auto& key : keys) {
    // A decimal is one signed word until a batch stores it sixteen bytes wide.
    Kind kind = Kind::Signed;
    if (key.type.has_byte_offsets()) kind = key.ranks.empty() ? Kind::Text : Kind::Rank;
    else if (key.type == Type::Float32) kind = Kind::Float32;
    else if (key.type == Type::Float64) kind = Kind::Float64;
    else if (key.type == Type::UInt64) kind = Kind::Unsigned;
    keys_.push_back({key, kind, false});
    if (kind == Kind::Rank) keys_.back().low = 0, keys_.back().high = key.most_rank;
  }
}

// The word of an integer value, as an ascending key orders it.
uint64_t KeyOrder::IntegerWord(const KeyState& state, std::size_t batch, const Column& column, uint64_t row) {
  if (state.kind == Kind::Rank) return state.key.ranks[batch][Load<uint32_t>(column, row)];
  if (state.kind == Kind::Unsigned) return Load<uint64_t>(column, row);
  return uint64_t(int64_t(Value(state.key.type, column, row))) ^ kSignBit;
}

// Dense signed columns can reduce the stored values before converting
// just the two bounds to the unsigned words used by Pack.
void KeyOrder::Measure(KeyState& state, const Column& column, uint64_t begin, uint64_t end) {
  if (begin == end || state.kind == Kind::Rank) return;  // The ranks are known.
  const auto type = state.key.type.id();
  if (!column.validity.size() && (type == TypeId::Int32 || type == TypeId::Date32 || type == TypeId::kTime32)) {
    const auto* data = column.values.data() + (column.offset + begin) * sizeof(int32_t);
    const auto [low, high] = MinMaxInt32(data, uint32_t(end - begin));
    state.low = std::min(state.low, uint64_t(low) ^ kSignBit);
    state.high = std::max(state.high, uint64_t(high) ^ kSignBit);
    return;
  }
  if (!column.validity.size() && (type == TypeId::Int64 || type == TypeId::kDate64 ||
                                  type == TypeId::Timestamp || type == TypeId::kTime64 || type == TypeId::kDuration)) {
    const auto* data = column.values.data() + (column.offset + begin) * sizeof(int64_t);
    int64_t low = INT64_MAX, high = INT64_MIN;
    for (uint64_t i = 0; i < end - begin; ++i) {
      int64_t value;
      std::memcpy(&value, data + i * sizeof(value), sizeof(value));
      low = std::min(low, value);
      high = std::max(high, value);
    }
    state.low = std::min(state.low, uint64_t(low) ^ kSignBit);
    state.high = std::max(state.high, uint64_t(high) ^ kSignBit);
    return;
  }
  for (auto row = begin; row < end; ++row) {
    if (!Valid(column, row)) continue;
    const auto word = IntegerWord(state, 0, column, row);
    state.low = std::min(state.low, word);
    state.high = std::max(state.high, word);
  }
}

// Puts integer keys that follow one another in one word, as many as fit. A key alone keeps its own word
// unless it has nulls, whose flag then shares the word with the value, or is the only one, for a compact index.
// A rank stays out if the keys before it have as many values as there are rows. Then few rows get to it, and each bit of a word takes
// time for all of them. Texts without ranks are compared as late.
void KeyOrder::Pack() {
  const auto integer = [&](std::size_t k) { return keys_[k].measured; };
  const auto enough = std::size_t(std::bit_width(count_ - 1));
  for (std::size_t first = 0; first < keys_.size();) {
    std::size_t total = 0, end = first;
    for (; end < keys_.size() && integer(end); ++end) {
      auto& state = keys_[end];
      state.bits = state.low > state.high ? 0 : uint8_t(std::bit_width(state.high - state.low));  // no values: all null
      const std::size_t width = state.bits + state.has_nulls;
      if (total + width > 64 || (state.kind == Kind::Rank && end > first && total >= enough)) break;
      total += width;
    }
    if (end - first > 1 || (end - first == 1 && (keys_[first].has_nulls || keys_.size() == 1))) {
      keys_[first].packed = uint8_t(std::min<std::size_t>(end - first, UINT8_MAX));
      end = first + keys_[first].packed;
      for (auto k = first; k < end; ++k) {
        total -= keys_[k].bits + keys_[k].has_nulls;
        keys_[k].shift = uint8_t(total);
      }
    }
    first = std::max(end, first + 1);
  }
}

template <class Visit>
void KeyOrder::VisitRows(std::size_t position, std::size_t end, Visit visit) const {
  auto start = std::ranges::upper_bound(starts_, position, {}, &Start::row) - 1;
  for (; position < end; ++start) {
    const auto row = position - start->row;
    const auto rows = std::min<uint64_t>(end - position, batches_[start->batch].num_rows() - row);
    visit(start->batch, row, rows);
    position += rows;
  }
}

void KeyOrder::MeasureSlice(std::size_t slice) {
  const auto begin = slice * quantum_, end = begin + std::min(quantum_, count_ - begin);
  for (std::size_t k = 0; k < keys_.size(); ++k) {
    if (!keys_[k].measured) continue;
    auto state = keys_[k];
    VisitRows(begin, end, [&](uint32_t batch, uint64_t row, uint64_t rows) {
      Measure(state, Columns(batches_[batch])[state.key.column], row, row + rows);
    });
    ranges_[slice * keys_.size() + k] = {state.low, state.high};
  }
}

KeyOrder::~KeyOrder() {
  std::pmr::polymorphic_allocator<Entry> allocator(resource_);
  if (compact_) std::pmr::polymorphic_allocator<uint64_t>(resource_).deallocate(compact_, count_);
  if (compact_scratch_) std::pmr::polymorphic_allocator<uint64_t>(resource_).deallocate(compact_scratch_, count_);
  // Before it has looked at all batches, it knows only how many rows it has asked for.
  if (entries_) allocator.deallocate(entries_, std::max(count_, reserved_));
  if (scratch_) allocator.deallocate(scratch_, std::max(count_, reserved_));
  if (batch_order_) allocator.deallocate(batch_order_, batches_.size());
  if (batch_scratch_) allocator.deallocate(batch_scratch_, batches_.size());
}

// The word that the keys from `index` share: for each, its null flag and then its value less the key's
// smallest, or the key's greatest less its value where it descends.
uint64_t KeyOrder::SharedWord(const Entry& entry, uint32_t index) const {
  uint64_t word = 0;
  for (const auto& state : std::span(keys_).subspan(index, keys_[index].packed)) {
    if (!state.bits && !state.has_nulls) continue;  // one value in every row
    const auto& column = Columns(batches_[entry.batch])[state.key.column];
    uint64_t field;
    if (state.has_nulls && !Valid(column, entry.row)) {
      field = state.key.nulls_first ? 0 : uint64_t{1} << state.bits;
    } else {
      const auto value = IntegerWord(state, entry.batch, column, entry.row);
      field = state.key.descending ? state.high - value : value - state.low;
      if (state.has_nulls && state.key.nulls_first) field |= uint64_t{1} << state.bits;
    }
    word |= field << state.shift;
  }
  return word;
}

uint64_t KeyOrder::Word(const Entry& entry, uint32_t index, uint32_t part) const {
  if (keys_[index].packed) return SharedWord(entry, index);
  const auto& key = keys_[index].key;
  const auto kind = keys_[index].kind;
  const auto has_nulls = keys_[index].has_nulls;
  const auto& column = Columns(batches_[entry.batch])[key.column];
  if (has_nulls) {
    // Nulls first: a null is 0 and a value 1. Nulls last: the other way round.
    if (part == 0) return Valid(column, entry.row) == key.nulls_first;
    --part;
  }
  uint64_t word = 0;
  switch (kind) {
    case Kind::Signed: word = uint64_t(int64_t(Value(key.type, column, entry.row))) ^ kSignBit; break;
    case Kind::Unsigned: word = Load<uint64_t>(column, entry.row); break;
    case Kind::Rank: word = IntegerWord(keys_[index], entry.batch, column, entry.row); break;
    case Kind::Float32: word = FloatWord(Load<float>(column, entry.row)); break;
    case Kind::Float64: word = FloatWord(Load<double>(column, entry.row)); break;
    case Kind::WideDecimal: {
      const auto value = Value(key.type, column, entry.row);
      word = part == 0 ? uint64_t(value >> 64) ^ kSignBit : uint64_t(value);
      break;
    }
    case Kind::Text: {
      const auto text = *TextAt(column, entry.row);
      const auto left = text.size() - std::size_t{part} * 7;
      const auto take = std::min<std::size_t>(left, 7);
      const auto* bytes = reinterpret_cast<const uint8_t*>(text.data()) + std::size_t{part} * 7;
      for (std::size_t i = 0; i < take; ++i) word |= uint64_t{bytes[i]} << (56 - 8 * i);
      word |= left > 7 ? kTextContinues : take;
      break;
    }
  }
  return key.descending ? ~word : word;
}

// Moves to what orders the rows that share `word` at (key, part). False when they tie on every key.
bool KeyOrder::Advance(uint32_t& index, uint32_t& part, uint64_t word) const {
  if (const auto packed = keys_[index].packed) {
    index += packed;
    return index < keys_.size();
  }
  const auto& key = keys_[index].key;
  const auto kind = keys_[index].kind;
  const auto has_nulls = keys_[index].has_nulls;
  bool more = false;
  if (has_nulls && part == 0) {
    more = word == uint64_t{key.nulls_first};  // values go on to their value; nulls tie on this key
  } else {
    const auto value = key.descending ? ~word : word;
    more = (kind == Kind::WideDecimal && part == uint32_t{has_nulls}) ||
           (kind == Kind::Text && (value & 0xFF) == kTextContinues);
  }
  if (more) {
    ++part;
    return true;
  }
  ++index;
  part = 0;
  return index < keys_.size();
}

bool KeyOrder::Last(uint32_t index, uint32_t part) const {
  if (index >= keys_.size()) return true;
  const auto& state = keys_[index];
  if (state.packed) return index + state.packed == keys_.size();
  if (index + 1 < keys_.size() || state.kind == Kind::Text) return false;
  return part + 1 == state.has_nulls + (state.kind == Kind::WideDecimal ? 2U : 1U);
}

// Start the first digit immediately above any ordered suffix. Its
// boundary need not be byte aligned.
void KeyOrder::Passes::Set(uint64_t differing, uint8_t skip_bits) {
  next = count = 0;
  for (uint8_t shift = skip_bits; shift < 64; shift += 8)
    if ((differing >> shift) & 0xFF) shifts[count++] = shift;
}

void KeyOrder::Begin(Walk& walk, const Range& range) const {
  walk.range = range;
  walk.position = range.begin;
  walk.differing = 0;
  walk.ordered = true;
  walk.phase = range.end - range.begin <= kInsertionRows ? Walk::Phase::Small : Walk::Phase::Fill;
}

void KeyOrder::Keep(std::size_t count) {
  if (count >= count_) return;
  const auto shrink = [&]<class T>(T*& entries) {
    std::pmr::polymorphic_allocator<T> allocator(resource_);
    auto* kept = allocator.allocate(count);
    std::memcpy(kept, entries, count * sizeof(T));
    allocator.deallocate(std::exchange(entries, kept), count_);
  };
  if (compact_) shrink(compact_);
  else shrink(entries_);
  count_ = count;
}

void KeyOrder::Reserve(std::size_t count) {
  std::pmr::polymorphic_allocator<Entry> allocator(resource_);
  reserved_ = count;
  entries_ = allocator.allocate(count);
  scratch_ = allocator.allocate(count);
}

KeyOrder::Entry* KeyOrder::Scratch(Entry*& scratch) const {
  if (!scratch) scratch = std::pmr::polymorphic_allocator<Entry>(resource_).allocate(count_);
  return scratch;
}

// The range is in order by its word. Look for runs that need another one.
void KeyOrder::FinishPasses(Walk& walk) const {
  walk.position = walk.run_begin = walk.range.begin;
  walk.phase = Last(walk.range.key, walk.range.part) ? Walk::Phase::Next : Walk::Phase::Runs;
}

void KeyOrder::SortSmall(const Range& range, Entry* entries) const {
  auto* first = entries + range.begin;
  auto* last = entries + range.end;
  for (auto* entry = first; entry != last; ++entry) entry->word = Word(*entry, range.key, range.part);
  for (auto* entry = first + 1; entry < last; ++entry) {
    const auto moved = *entry;
    auto* slot = entry;
    for (; slot != first && moved.word < slot[-1].word; --slot) *slot = slot[-1];
    *slot = moved;
  }
}

bool KeyOrder::Continue(Walk& walk, Entry* entries, Entry*& scratch, std::size_t& budget) const {
  auto& phase = walk.phase;
  auto& range = walk.range;
  auto& position = walk.position;
  auto& run_begin = walk.run_begin;
  auto& passes = walk.passes;
  auto& offsets = walk.offsets;
  // Visits up to the budget of rows from the position, and returns where it stops.
  const auto stop = [&] {
    const auto to = position + std::min(budget, range.end - position);
    budget -= to - position;
    return to;
  };
  while (budget) {
    switch (phase) {
      case Walk::Phase::Next:
        if (range.end == walk.end) {
          phase = Walk::Phase::Done;
          return true;
        }
        {
          const auto rest = scratch[range.end];
          range = {range.end, static_cast<size_t>(rest.word), rest.batch, rest.row};
        }
        position = run_begin = range.begin;
        phase = Walk::Phase::Runs;
        break;
      case Walk::Phase::Small:
        budget -= std::min(budget, range.end - range.begin);
        SortSmall(range, entries);
        FinishPasses(walk);
        break;
      case Walk::Phase::Fill: {
        if (position == range.begin) walk.first_word = walk.last_word = Word(entries[position], range.key, range.part);
        for (const auto to = stop(); position < to; ++position) {
          auto& entry = entries[position];
          entry.word = Word(entry, range.key, range.part);
          walk.differing |= entry.word ^ walk.first_word;
          walk.ordered &= walk.last_word <= entry.word;
          walk.last_word = entry.word;
        }
        if (position < range.end) break;
        if (!walk.differing) {  // The whole range is one run.
          auto run = range;
          if (Advance(run.key, run.part, walk.first_word)) Begin(walk, run);
          else phase = Walk::Phase::Next;
          break;
        }
        if (walk.ordered) {
          FinishPasses(walk);
          break;
        }
        Scratch(scratch);
        passes.Set(walk.differing);
        walk.in_scratch = false;
        position = range.begin;
        offsets.fill(0);
        phase = Walk::Phase::Count;
        break;
      }
      case Walk::Phase::Count: {
        const auto* source = walk.in_scratch ? scratch : entries;
        const auto shift = passes.shifts[passes.next];
        for (const auto to = stop(); position < to; ++position) ++offsets[(source[position].word >> shift) & 0xFF];
        if (position < range.end) break;
        auto next = range.begin;
        for (auto& offset : offsets) next += std::exchange(offset, next);
        position = range.begin;
        phase = Walk::Phase::Scatter;
        break;
      }
      case Walk::Phase::Scatter: {
        const auto* source = walk.in_scratch ? scratch : entries;
        auto* target = walk.in_scratch ? entries : scratch;
        const auto shift = passes.shifts[passes.next];
        for (const auto to = stop(); position < to; ++position)
          target[offsets[(source[position].word >> shift) & 0xFF]++] = source[position];
        if (position < range.end) break;
        walk.in_scratch = !walk.in_scratch;
        position = range.begin;
        offsets.fill(0);
        if (++passes.next < passes.count) phase = Walk::Phase::Count;
        else if (walk.in_scratch) phase = Walk::Phase::Copy;
        else FinishPasses(walk);
        break;
      }
      case Walk::Phase::Copy: {
        const auto from = position;
        position = stop();
        std::copy(scratch + from, scratch + position, entries + from);
        if (position == range.end) FinishPasses(walk);
        break;
      }
      case Walk::Phase::Runs: {
        // Rows from `run_begin` up to `position` share a word. Scans to the
        // end of the next run that needs another word to order it.
        const auto first = position;
        const auto to = position + std::min(budget, range.end - position);
        Range run{};
        const auto unordered = [&](std::size_t end) {
          run = {run_begin, end, range.key, range.part};
          return end - run_begin > 1 && Advance(run.key, run.part, entries[run_begin].word);
        };
        bool found = false;
        for (; position < to; ++position) {
          if (entries[position].word == entries[run_begin].word) continue;
          if ((found = unordered(position))) break;
          run_begin = position;
        }
        budget -= position - first;
        if (found) {
          // Order the run now and come back for the rows after it.
          Scratch(scratch)[position] = {range.end, range.key, range.part};
        } else if (position < range.end) {
          break;  // this step's visits are used up
        } else if (!unordered(range.end)) {
          phase = Walk::Phase::Next;
          break;
        }
        Begin(walk, run);
        break;
      }
      case Walk::Phase::Done:
        return true;
    }
  }
  return phase == Walk::Phase::Done;
}

void KeyOrder::AllocateIndex() {
  auto& first = keys_.front();
  position_bits_ = row_bits_ + std::bit_width(batches_.size() - 1);
  const auto key_bits = first.bits + first.has_nulls + first.shift;
  // No later pass may need another word or a depth-first traversal.
  const bool compact = split_ && !reserved_ && first.packed == keys_.size() && position_bits_ < 64 && position_bits_ + key_bits <= 64;
  std::pmr::polymorphic_allocator<Entry> wide(resource_);
  std::pmr::polymorphic_allocator<uint64_t> narrow(resource_);
  if (!split_) {
    entries_ = wide.allocate(count_);
    return;
  }
  try {
    if (compact) {
      compact_ = narrow.allocate(count_);
      compact_scratch_ = narrow.allocate(count_);
    } else if (!reserved_) {  // Otherwise both are there.
      entries_ = wide.allocate(count_);
      scratch_ = wide.allocate(count_);
    }
    // The ranges of a level are disjoint and longer than a slice, so there are
    // never more of them, or of their slices, than of the whole index.
    level_.reserve(active_);
    next_level_.reserve(active_);
    slices_.resize(active_);
  } catch (const EngineError& error) {
    if (error.code() != ErrorCode::ResourceLimit) throw;
    // One integer without nulls sorts faster unmeasured. But only its range shows whether a compact index will do, which
    // takes half as much.
    if (!reserved_ && keys_.size() == 1 && !first.measured && (first.kind == Kind::Signed || first.kind == Kind::Unsigned)) {
      if (entries_) wide.deallocate(std::exchange(entries_, nullptr), count_);
      if (scratch_) wide.deallocate(std::exchange(scratch_, nullptr), count_);
      std::pmr::vector<Shared>(resource_).swap(level_);
      std::pmr::vector<Range>(resource_).swap(next_level_);
      try {
        ranges_.assign(active_, {UINT64_MAX, 0});
        first.measured = true;
        return;
      } catch (const EngineError& no_ranges) {
        if (no_ranges.code() != ErrorCode::ResourceLimit) throw;
      }
    }
    // Without histograms keep the serial passes and their fixed offsets.
    std::pmr::vector<Start>(resource_).swap(starts_);
    std::pmr::vector<Shared>(resource_).swap(level_);
    std::pmr::vector<Range>(resource_).swap(next_level_);
    std::pmr::vector<Slice>(resource_).swap(slices_);
    if (compact_) narrow.deallocate(std::exchange(compact_, nullptr), count_);
    if (compact_scratch_) narrow.deallocate(std::exchange(compact_scratch_, nullptr), count_);
    if (!entries_) entries_ = wide.allocate(count_);
  }
}

template <class T>
void KeyOrder::FillSlice(Slice& slice, T* entries) {
  const auto& shared = level_[slice.shared];
  const auto word = [&](const T& item) {
    if constexpr (std::is_same_v<T, Entry>) return item.word;
    else return item >> position_bits_;
  };
  slice.differing = slice.high = 0;
  slice.low = UINT64_MAX;
  const auto fill = [&](T& out, Entry entry) {
    entry.word = Word(entry, shared.range.key, shared.range.part);
    slice.differing |= entry.word ^ shared.first_word;
    slice.low = std::min(slice.low, entry.word);
    slice.high = std::max(slice.high, entry.word);
    if constexpr (std::is_same_v<T, Entry>) out = entry;
    else out = Encode(entry);
  };
  if (filled_) {
    if constexpr (std::is_same_v<T, Entry>)
      for (auto i = slice.begin; i < slice.end; ++i) fill(entries[i], entries[i]);
  } else {
    auto* out = entries + slice.begin;
    VisitRows(slice.begin, slice.end, [&](uint32_t batch, uint64_t row, uint64_t rows) {
      for (uint64_t i = 0; i < rows; ++i) fill(*out++, {0, batch, uint32_t(row + i)});
    });
  }
  // Check the encoded words, so descending keys and null placement are
  // already accounted for. Unordered slices usually fail in a few rows.
  const std::span<const T> rows(entries + slice.begin, slice.end - slice.begin);
  slice.ordered = std::ranges::is_sorted(rows, {}, word);
  slice.suffix_ordered = shared.suffix_mask && std::ranges::is_sorted(rows, {}, [&](const T& e) {
    return word(e) & shared.suffix_mask;
  });
}

template <class T>
void KeyOrder::PassSlice(Slice& slice, const T* source, T* target) {
  const auto& shared = level_[slice.shared];
  if (phase_ == Phase::Copy) {
    std::copy(source + slice.begin, source + slice.end, target + slice.begin);
    return;
  }
  const auto shift = shared.passes.shifts[shared.passes.next];
  const auto digit = [&, base = shared.base](const T& item) {
    if constexpr (std::is_same_v<T, Entry>) return ((item.word - base) >> shift) & 0xFF;
    else return (((item >> position_bits_) - base) >> shift) & 0xFF;
  };
  auto& offsets = slice.walk.offsets;
  if (phase_ == Phase::Count) {
    offsets.fill(0);
    for (auto i = slice.begin; i < slice.end; ++i) ++offsets[digit(source[i])];
  } else {
    for (auto i = slice.begin; i < slice.end; ++i) target[offsets[digit(source[i])]++] = source[i];
  }
}

// Runs one slice of the current round. Ranges that are done with their passes
// sit out the rounds that others still need.
bool KeyOrder::RunSlice(std::size_t index) {
  if (phase_ == Phase::Measure) {
    MeasureSlice(index);
    return true;
  }
  auto& slice = slices_[index];
  const auto& shared = level_[slice.shared];
  switch (phase_) {
    case Phase::Fill:
      if (compact_) FillSlice(slice, compact_);
      else FillSlice(slice, entries_);
      return true;
    case Phase::Find: {
      if (!shared.has_runs) return true;
      // A run belongs to the slice in which it begins.
      const auto begins = [&](std::size_t i) { return i == shared.range.begin || entries_[i].word != entries_[i - 1].word; };
      for (slice.first = slice.begin; slice.first < slice.end && !begins(slice.first);) ++slice.first;
      slice.last = slice.end;
      if (slice.first < slice.end)
        while (!begins(--slice.last)) {}
      return true;
    }
    // Only orders runs that no other slice reads or writes.
    case Phase::Runs: {
      auto budget = quantum_;
      return Continue(slice.walk, entries_, scratch_, budget);
    }
    default:
      if (phase_ == Phase::Copy ? !shared.in_scratch : !shared.passing()) return true;
      if (compact_) PassSlice(slice, shared.in_scratch ? compact_scratch_ : compact_, shared.in_scratch ? compact_ : compact_scratch_);
      else PassSlice(slice, shared.in_scratch ? scratch_ : entries_, shared.in_scratch ? entries_ : scratch_);
      return true;
  }
}

KeyOrder::Status KeyOrder::Round(Phase phase) {
  phase_ = phase;
  position_ = 0;
  return Status::Parallel;
}

// Puts a range into this level and divides it into at least two slices. A part of
// the index is longer than two quanta. Its slices take up to 1.5, so that all
// parts together never need more slices than the whole index.
void KeyOrder::AddRange(const Range& range) {
  auto& shared = level_.emplace_back();
  shared.range = range;
  shared.first_slice = active_;
  // The first packed key sits above all the other keys in the word. A
  // 64-bit suffix is covered by the check of the whole word.
  const auto shift = keys_[range.key].shift;
  shared.suffix_mask = shift < 64 ? (uint64_t{1} << shift) - 1 : 0;
  const Entry first = filled_ ? entries_[range.begin] : Entry{0, starts_.front().batch, 0};
  shared.first_word = Word(first, range.key, range.part);
  const auto rows = range.end - range.begin, slices = rows == count_ ? 1 + (rows - 1) / quantum_ : rows / quantum_;
  for (std::size_t i = 0; i < slices; ++i) {
    auto& slice = slices_[active_++];
    slice.shared = level_.size() - 1;
    slice.begin = range.begin + rows / slices * i + std::min(i, rows % slices);
    slice.end = slice.begin + rows / slices + (i < rows % slices);
  }
}

KeyOrder::Status KeyOrder::NextLevel() {
  if (next_level_.empty()) return Finish();
  level_.clear();
  active_ = 0;
  for (const auto& range : next_level_) AddRange(range);
  next_level_.clear();
  return Round(Phase::Fill);
}

KeyOrder::Status KeyOrder::NextPass() {
  if (std::ranges::any_of(level_, &Shared::passing)) {
    shared_ = digit_ = 0;
    return Round(Phase::Count);
  }
  if (std::ranges::none_of(level_, &Shared::in_scratch)) return FindRuns();
  if (level_.front().range.end - level_.front().range.begin < count_) return Round(Phase::Copy);
  // The whole index can exchange its buffers. A part has to return.
  std::swap(entries_, scratch_);
  std::swap(compact_, compact_scratch_);
  level_.front().in_scratch = false;
  return FindRuns();
}

// All ranges are in order by their word.
KeyOrder::Status KeyOrder::FindRuns() {
  return std::ranges::any_of(level_, &Shared::has_runs) ? Round(Phase::Find) : NextLevel();
}

KeyOrder::Status KeyOrder::Finish() {
  std::pmr::polymorphic_allocator<Entry> wide(resource_);
  if (scratch_) wide.deallocate(std::exchange(scratch_, nullptr), count_);
  if (compact_scratch_)
    std::pmr::polymorphic_allocator<uint64_t>(resource_).deallocate(std::exchange(compact_scratch_, nullptr), count_);
  std::pmr::vector<Slice>(resource_).swap(slices_);
  std::pmr::vector<Shared>(resource_).swap(level_);
  std::pmr::vector<Range>(resource_).swap(next_level_);
  std::pmr::vector<KeyState>(resource_).swap(keys_);
  phase_ = Phase::Done;
  return Status::Sorted;
}

// Runs between two rounds, on one context.
KeyOrder::Status KeyOrder::AdvanceSlices() {
  auto budget = quantum_;
  switch (phase_) {
    case Phase::Measure:
      for (; position_ < active_ && budget; ++position_) {
        for (std::size_t k = 0; k < keys_.size(); ++k) {
          const auto [low, high] = ranges_[position_ * keys_.size() + k];
          keys_[k].low = std::min(keys_[k].low, low);
          keys_[k].high = std::max(keys_[k].high, high);
        }
        budget -= std::min(budget, keys_.size());
      }
      if (position_ < active_) return Status::Working;
      std::pmr::vector<std::pair<uint64_t, uint64_t>>(resource_).swap(ranges_);
      Pack();
      phase_ = Phase::Build;
      return Status::Working;
    case Phase::Fill: {
      for (; position_ < active_ && budget; ++position_, --budget) {
        const auto& slice = slices_[position_];
        auto& shared = level_[slice.shared];
        if (position_ == shared.first_slice) {
          shared.differing = slice.differing;
          shared.low = slice.low;
          shared.high = slice.high;
          shared.ordered = slice.ordered;
          shared.suffix_ordered = slice.suffix_ordered;
          continue;
        }
        shared.differing |= slice.differing;
        shared.low = std::min(shared.low, slice.low);
        shared.high = std::max(shared.high, slice.high);
        // Only now are both sides of every slice boundary available.
        const auto before = (*this)[slice.begin - 1].word, after = (*this)[slice.begin].word;
        shared.ordered &= slice.ordered && before <= after;
        shared.suffix_ordered &= slice.suffix_ordered && (before & shared.suffix_mask) <= (after & shared.suffix_mask);
      }
      if (position_ < active_) return Status::Working;
      filled_ = true;
      std::pmr::vector<Start>(resource_).swap(starts_);
      for (auto& shared : level_) {
        auto run = shared.range;
        if (!shared.differing) {  // One run. It goes on with the next word.
          if (Advance(run.key, run.part, shared.first_word)) next_level_.push_back(run);
          continue;
        }
        shared.has_runs = !Last(run.key, run.part);
        if (shared.ordered) continue;
        // Stable passes on the leading key preserve an already ordered suffix
        // within each tie. Keep the original words for any later tie breaking.
        shared.passes.Set(shared.differing, shared.suffix_ordered ? keys_[run.key].shift : 0);
        // A small signed range crossing zero can differ in all eight bytes.
        // Subtract the minimum only for digit selection, preserving the
        // original word for ties, null flags and text continuations.
        const auto bytes = std::size_t(std::bit_width(shared.high - shared.low) + 7) / 8;
        if (bytes < shared.passes.count) {
          shared.base = shared.low;
          shared.passes.count = bytes;
          for (uint8_t i = 0; i < bytes; ++i) shared.passes.shifts[i] = 8 * i;
        }
      }
      return NextPass();
    }
    case Phase::Count:
      // All earlier slices of a digit precede this one, irrespective of who
      // finishes first. All earlier digits precede every slice of this digit.
      for (; shared_ < level_.size(); ++shared_) {
        const auto& shared = level_[shared_];
        if (!shared.passing()) continue;
        const auto first = shared.first_slice, end = shared_ + 1 < level_.size() ? level_[shared_ + 1].first_slice : active_;
        if (!digit_ && !position_) prefix_ = shared.range.begin;
        for (; digit_ < 256; ++digit_) {
          for (; first + position_ < end; ++position_) {
            if (!budget) return Status::Working;
            prefix_ += std::exchange(slices_[first + position_].walk.offsets[digit_], prefix_);
            --budget;
          }
          position_ = 0;
        }
        digit_ = 0;
      }
      return Round(Phase::Scatter);
    case Phase::Scatter:
      for (auto& shared : level_) {
        if (!shared.passing()) continue;
        shared.in_scratch = !shared.in_scratch;
        ++shared.passes.next;
      }
      return NextPass();
    case Phase::Copy:
      for (auto& shared : level_) shared.in_scratch = false;
      return FindRuns();
    case Phase::Find:
      // From the last slice to the first, `run_begin_` is where the runs of the
      // slices before it end. Only the last run of a slice can be long.
      for (; position_ < active_ && budget; ++position_, --budget) {
        const auto index = active_ - 1 - position_;
        auto& slice = slices_[index];
        const auto& range = level_[slice.shared].range;
        slice.walk.phase = Walk::Phase::Done;
        if (slice.end == range.end) run_begin_ = range.end;
        if (!level_[slice.shared].has_runs || slice.first == slice.end) continue;
        auto end = std::exchange(run_begin_, slice.first);
        if (end - slice.last > 2 * quantum_) {
          Range run{slice.last, end, range.key, range.part};
          if (Advance(run.key, run.part, entries_[slice.last].word)) next_level_.push_back(run);
          end = slice.last;
        }
        if (slice.first == end) continue;
        slice.walk.range = {slice.first, end, range.key, range.part};
        slice.walk.end = end;
        FinishPasses(slice.walk);
      }
      if (position_ < active_) return Status::Working;
      return Round(Phase::Runs);
    default:
      return NextLevel();
  }
}

KeyOrder::Status KeyOrder::Step(std::pmr::vector<SortRow>& input_index, bool parallel) {
  if (split_ && (phase_ == Phase::Measure || phase_ >= Phase::Fill) && phase_ != Phase::Done) return AdvanceSlices();
  std::pmr::polymorphic_allocator<Entry> allocator(resource_);
  auto budget = quantum_;
  // Visits up to the budget of rows from `position_`, and returns where it stopped.
  const auto stop = [&](std::size_t end) {
    const auto to = position_ + std::min(budget, end - position_);
    budget -= to - position_;
    return to;
  };
  // Starts the index of rows, after putting the batches in source order if they did not arrive in it.
  const auto index_rows = [&] {
    if (in_order_ || batch_order_) {
      phase_ = Phase::Build;
    } else {
      batch_order_ = allocator.allocate(batches_.size());
      phase_ = Phase::Number;
    }
  };
  while (budget) {
    switch (phase_) {
      case Phase::Inspect: {
        if (batches_.size() > UINT32_MAX) return Status::TooLarge;
        for (; budget && position_ < batches_.size(); ++position_) {
          const auto& batch = batches_[position_];
          if (batch.num_rows() > UINT32_MAX || batch.num_rows() > std::numeric_limits<std::size_t>::max() - count_)
            return Status::TooLarge;
          if (batch.num_rows()) row_bits_ = std::max(row_bits_, uint8_t(std::bit_width(batch.num_rows() - 1)));
          in_order_ &= !position_ || batch_numbers_[position_ - 1] <= batch_numbers_[position_];
          count_ += static_cast<std::size_t>(batch.num_rows());
          for (auto& state : keys_) {
            const auto& column = Columns(batch)[state.key.column];
            state.has_nulls |= column.validity.size() != 0;
            if (state.key.type.id() == TypeId::Decimal128 && column.value_width != 4 && column.value_width != 8)
              state.kind = Kind::WideDecimal;
          }
          budget -= std::min(budget, keys_.size());
        }
        if (position_ < batches_.size()) break;
        std::pmr::vector<SortRow>(input_index.get_allocator()).swap(input_index);
        if (!count_) {
          phase_ = Phase::Done;
          return Status::Sorted;
        }
        position_ = 0;
        // An integer key is worth measuring where it can share a word: with a neighbour, or with its own
        // null flag.
        const auto integer = [&](std::size_t k) {
          return k < keys_.size() && (keys_[k].kind == Kind::Signed || keys_[k].kind == Kind::Unsigned || keys_[k].kind == Kind::Rank);
        };
        bool measure = false;
        for (std::size_t k = 0; k < keys_.size(); ++k) {
          keys_[k].measured = integer(k) && (keys_[k].has_nulls || (k && integer(k - 1)) || integer(k + 1));
          measure |= keys_[k].measured;
        }
        split_ = parallel && count_ > kInsertionRows && count_ > quantum_;
        if (split_) active_ = 1 + (count_ - 1) / quantum_;
        // Slices measure once the batches are in source order.
        if (measure && !split_) phase_ = Phase::Measure;
        else index_rows();
        break;
      }
      case Phase::Measure: {
        while (budget && build_batch_ < batches_.size()) {
          auto& state = keys_[measure_key_];
          const auto& batch = batches_[build_batch_];
          if (state.measured) {
            const auto& column = Columns(batch)[state.key.column];
            const auto to = run_begin_ + std::min<uint64_t>(budget, batch.num_rows() - run_begin_);
            budget -= to - run_begin_;
            Measure(state, column, run_begin_, to);
            run_begin_ = to;
            if (run_begin_ < batch.num_rows()) break;
          }
          run_begin_ = 0;
          if (++measure_key_ == keys_.size()) {
            measure_key_ = 0;
            ++build_batch_;
            budget -= std::min<std::size_t>(budget, 1);
          }
        }
        if (build_batch_ < batches_.size()) break;
        build_batch_ = 0;
        Pack();
        index_rows();
        break;
      }
      case Phase::Number: {
        for (const auto to = stop(batches_.size()); position_ < to; ++position_) {
          batch_order_[position_] = {batch_numbers_[position_], uint32_t(position_), 0};
          walk_.differing |= batch_numbers_[position_] ^ batch_numbers_[0];
        }
        if (position_ < batches_.size()) break;
        position_ = 0;
        batch_scratch_ = allocator.allocate(batches_.size());
        // The words are there. No key follows the batch number.
        walk_.range = {0, batches_.size(), uint32_t(keys_.size()), 0};
        walk_.end = batches_.size();
        walk_.passes.Set(walk_.differing);
        walk_.phase = walk_.passes.count ? Walk::Phase::Count : Walk::Phase::Done;
        phase_ = Phase::OrderBatches;
        break;
      }
      case Phase::OrderBatches:
        if (!Continue(walk_, batch_order_, batch_scratch_, budget)) break;
        allocator.deallocate(std::exchange(batch_scratch_, nullptr), batches_.size());
        phase_ = Phase::Build;
        break;
      case Phase::Build: {
        if (split_) {
          const bool measure = std::ranges::any_of(keys_, &KeyState::measured);
          if (!build_batch_) {
            try {
              starts_.reserve(batches_.size());
              if (measure) ranges_.assign(active_ * keys_.size(), {UINT64_MAX, 0});
            } catch (const EngineError& error) {
              if (error.code() != ErrorCode::ResourceLimit) throw;
              std::pmr::vector<Start>(resource_).swap(starts_);
              split_ = false;
              if (measure) phase_ = Phase::Measure;
              break;
            }
          }
          for (; budget && build_batch_ < batches_.size(); ++build_batch_, --budget) {
            const auto batch = batch_order_ ? batch_order_[build_batch_].batch : uint32_t(build_batch_);
            if (const auto rows = batches_[batch].num_rows()) {
              starts_.push_back({position_, batch});
              position_ += rows;
            }
          }
          if (build_batch_ < batches_.size()) break;
          if (ranges_.empty()) AllocateIndex();
          if (!ranges_.empty()) {
            position_ = 0;
            phase_ = Phase::Measure;
            return Status::Parallel;
          }
          if (!slices_.empty()) {
            if (batch_order_) allocator.deallocate(std::exchange(batch_order_, nullptr), batches_.size());
            active_ = 0;
            AddRange({0, count_, 0, 0});
            return Round(Phase::Fill);
          }
          build_batch_ = position_ = 0;
          split_ = false;  // Not enough memory for slices.
        } else if (!entries_) {
          AllocateIndex();
        }
        while (budget && build_batch_ < batches_.size()) {
          const auto batch = batch_order_ ? batch_order_[build_batch_].batch : uint32_t(build_batch_);
          const auto batch_rows = batches_[batch].num_rows();
          const auto take = std::min<uint64_t>(budget, batch_rows - run_begin_);
          for (uint64_t i = 0; i < take; ++i)
            entries_[position_ + i] = {0, batch, uint32_t(run_begin_ + i)};
          budget -= take;
          position_ += take;
          run_begin_ += take;
          if (run_begin_ == batch_rows) {
            ++build_batch_;
            run_begin_ = 0;
            budget -= std::min<std::size_t>(budget, 1);
          }
        }
        if (build_batch_ == batches_.size()) {
          if (batch_order_) allocator.deallocate(std::exchange(batch_order_, nullptr), batches_.size());
          Begin(walk_, {0, count_, 0, 0});
          walk_.end = count_;
          phase_ = Phase::Walk;
        }
        break;
      }
      case Phase::Walk:
        if (Continue(walk_, entries_, scratch_, budget)) return Finish();
        break;
      default:
        return Status::Sorted;
    }
  }
  return Status::Working;
}

namespace {
struct StringSpan {
  const char* ptr;
  uint64_t size;
};

constexpr uint64_t kNullStringSpan = UINT64_MAX;
constexpr std::size_t kGatherPrefetchTile = 32;

// Copies column `c` of each row into `out`, setting `valid` bits when nullable.
// A null row receives zeroes in `out`. Uses a stack prefetch tile to hide
// random cross-batch cache misses.
template <std::size_t Width, class Rows>
void GatherWidth(std::span<const GatherSource> sources, const Rows& rows, bool any_nulls,
                 std::byte* out, uint8_t* valid) {
  if (!any_nulls) {
    if (rows.size() >= kGatherPrefetchTile * 2) {
      std::array<const std::byte*, kGatherPrefetchTile> addrs;
      for (std::size_t base = 0; base < rows.size(); base += kGatherPrefetchTile) {
        const auto n = std::min(kGatherPrefetchTile, rows.size() - base);
        for (std::size_t j = 0; j < n; ++j) {
          const auto& r = rows[base + j];
          const auto& source = sources[r.batch];
          addrs[j] = source.values + (source.offset + r.row) * Width;
          __builtin_prefetch(addrs[j], 0, 1);
        }
        for (std::size_t j = 0; j < n; ++j)
          std::memcpy(out + (base + j) * Width, addrs[j], Width);
      }
      return;
    }
    for (std::size_t i = 0; i < rows.size(); ++i) {
      const auto& source = sources[rows[i].batch];
      std::memcpy(out + i * Width, source.values + (source.offset + rows[i].row) * Width, Width);
    }
    return;
  }
  if (rows.size() >= kGatherPrefetchTile * 2) {
    std::array<const std::byte*, kGatherPrefetchTile> addrs;
    for (std::size_t base = 0; base < rows.size(); base += kGatherPrefetchTile) {
      const auto n = std::min(kGatherPrefetchTile, rows.size() - base);
      for (std::size_t j = 0; j < n; ++j) {
        const auto& r = rows[base + j];
        const auto& source = sources[r.batch];
        const auto index = source.offset + r.row;
        if (source.validity && !bits::GetBit(source.validity, index)) {
          addrs[j] = nullptr;
        } else {
          addrs[j] = source.values + index * Width;
          __builtin_prefetch(addrs[j], 0, 1);
        }
      }
      for (std::size_t j = 0; j < n; ++j) {
        const auto i = base + j;
        if (addrs[j]) {
          if (valid) valid[i / 8] |= uint8_t(1u << (i % 8));
          std::memcpy(out + i * Width, addrs[j], Width);
        } else {
          std::memset(out + i * Width, 0, Width);
        }
      }
    }
    return;
  }
  for (std::size_t i = 0; i < rows.size(); ++i) {
    const auto& source = sources[rows[i].batch];
    const auto index = source.offset + rows[i].row;
    if (source.validity && !bits::GetBit(source.validity, index)) {
      std::memset(out + i * Width, 0, Width);
      continue;
    }
    if (valid) valid[i / 8] |= uint8_t(1u << (i % 8));
    std::memcpy(out + i * Width, source.values + index * Width, Width);
  }
}

// The same for a decimal column that some batches store in 4 or 8 bytes. Every value is written in 16.
template <class Rows>
void GatherDecimals(std::span<const GatherSource> sources, const Rows& rows, bool any_nulls,
                    std::byte* out, uint8_t* valid) {
  auto widen = [](const std::byte* ptr, uint8_t narrow) -> Int128 {
    if (narrow == 8) {
      int64_t stored;
      std::memcpy(&stored, ptr, 8);
      return stored;
    }
    if (narrow == 4) {
      int32_t stored;
      std::memcpy(&stored, ptr, 4);
      return stored;
    }
    Int128 value;
    std::memcpy(&value, ptr, 16);
    return value;
  };
  if (rows.size() >= kGatherPrefetchTile * 2) {
    std::array<const std::byte*, kGatherPrefetchTile> addrs;
    std::array<uint8_t, kGatherPrefetchTile> widths;
    for (std::size_t base = 0; base < rows.size(); base += kGatherPrefetchTile) {
      const auto n = std::min(kGatherPrefetchTile, rows.size() - base);
      for (std::size_t j = 0; j < n; ++j) {
        const auto& r = rows[base + j];
        const auto& source = sources[r.batch];
        const auto index = source.offset + r.row;
        if (any_nulls && source.validity && !bits::GetBit(source.validity, index)) {
          addrs[j] = nullptr;
          widths[j] = 0;
        } else {
          const uint8_t w = source.narrow ? source.narrow : 16;
          widths[j] = source.narrow;
          addrs[j] = source.values + index * w;
          __builtin_prefetch(addrs[j], 0, 1);
        }
      }
      for (std::size_t j = 0; j < n; ++j) {
        const auto i = base + j;
        if (addrs[j]) {
          if (valid) valid[i / 8] |= uint8_t(1u << (i % 8));
          const Int128 value = widen(addrs[j], widths[j]);
          std::memcpy(out + i * 16, &value, 16);
        } else {
          std::memset(out + i * 16, 0, 16);
        }
      }
    }
    return;
  }
  for (std::size_t i = 0; i < rows.size(); ++i) {
    const auto& source = sources[rows[i].batch];
    const auto index = source.offset + rows[i].row;
    if (any_nulls && source.validity && !bits::GetBit(source.validity, index)) {
      std::memset(out + i * 16, 0, 16);
      continue;
    }
    if (valid) valid[i / 8] |= uint8_t(1u << (i % 8));
    const uint8_t w = source.narrow ? source.narrow : 16;
    const Int128 value = widen(source.values + index * w, source.narrow);
    std::memcpy(out + i * 16, &value, 16);
  }
}

// Gathers a decimal column whose batches store values in 4 or 8 bytes into an 8-byte sink column.
template <class Rows>
void GatherDecimalsTo8(std::span<const GatherSource> sources, const Rows& rows, bool any_nulls,
                       std::byte* out, uint8_t* valid) {
  if (rows.size() >= kGatherPrefetchTile * 2) {
    std::array<const std::byte*, kGatherPrefetchTile> addrs;
    std::array<uint8_t, kGatherPrefetchTile> widths;
    for (std::size_t base = 0; base < rows.size(); base += kGatherPrefetchTile) {
      const auto n = std::min(kGatherPrefetchTile, rows.size() - base);
      for (std::size_t j = 0; j < n; ++j) {
        const auto& r = rows[base + j];
        const auto& source = sources[r.batch];
        const auto index = source.offset + r.row;
        if (any_nulls && source.validity && !bits::GetBit(source.validity, index)) {
          addrs[j] = nullptr;
          widths[j] = 0;
        } else {
          widths[j] = source.narrow;
          addrs[j] = source.values + index * source.narrow;
          __builtin_prefetch(addrs[j], 0, 1);
        }
      }
      for (std::size_t j = 0; j < n; ++j) {
        const auto i = base + j;
        if (addrs[j]) {
          if (valid) valid[i / 8] |= uint8_t(1u << (i % 8));
          int64_t value;
          if (widths[j] == 4) {
            int32_t stored;
            std::memcpy(&stored, addrs[j], 4);
            value = stored;
          } else {
            std::memcpy(&value, addrs[j], 8);
          }
          std::memcpy(out + i * 8, &value, 8);
        } else {
          std::memset(out + i * 8, 0, 8);
        }
      }
    }
    return;
  }
  for (std::size_t i = 0; i < rows.size(); ++i) {
    const auto& source = sources[rows[i].batch];
    const auto index = source.offset + rows[i].row;
    if (any_nulls && source.validity && !bits::GetBit(source.validity, index)) {
      std::memset(out + i * 8, 0, 8);
      continue;
    }
    if (valid) valid[i / 8] |= uint8_t(1u << (i % 8));
    int64_t value;
    if (source.narrow == 4) {
      int32_t stored;
      std::memcpy(&stored, source.values + index * 4, 4);
      value = stored;
    } else {
      std::memcpy(&value, source.values + index * 8, 8);
    }
    std::memcpy(out + i * 8, &value, 8);
  }
}

ColumnSources SourcesOf(const Type& type, std::span<const Batch> batches, std::size_t c, std::pmr::memory_resource* resource) {
  ColumnSources all(resource);
  if (type.has_byte_offsets()) all.texts.reserve(batches.size());
  else all.fixed.reserve(batches.size());
  for (const auto& batch : batches) {
    const auto& column = Columns(batch)[c];
    const auto* validity = column.validity.size() ? reinterpret_cast<const uint8_t*>(column.validity.data()) : nullptr;
    all.any_nulls |= validity != nullptr;
    if (type.has_byte_offsets()) {
      const auto* const entries = Dictionary(column);
      const auto& from = entries ? *entries : column;
      all.other_offsets |= batch.num_rows() && from.offset_width != type.offset_width();
      all.texts.push_back({from.offsets.data(), reinterpret_cast<const char*>(from.values.data()), validity, column.offset});
      if (entries && all.numbers.empty()) all.numbers.resize(all.texts.size() - 1);
      if (entries || !all.numbers.empty()) all.numbers.push_back(entries ? column.values.data() : nullptr);
      continue;
    }
    all.any_narrow |= column.value_width != 0;
    if (batch.num_rows()) {
      if (column.value_width == 4 || column.value_width == 8) {
        all.min_narrow = std::min(all.min_narrow, column.value_width);
        all.max_narrow = std::max(all.max_narrow, column.value_width);
      } else {
        all.all_narrow = false;
      }
    }
    all.fixed.push_back({column.values.data(), validity, column.offset, column.value_width});
  }
  return all;
}

template <class Rows>
std::optional<Column> TryGatherFixedColumn(const std::shared_ptr<QueryBudget>& budget, const Field& field,
                                           const ColumnSources& all, const Rows& rows, bool preserve_narrow_decimals) {
  // Release any partial output buffers on ResourceLimit so the caller can retry row by row with zero scratch.
  try {
    const std::span<const GatherSource> sources = all.fixed;
    const bool any_nulls = all.any_nulls, any_narrow = all.any_narrow;
    const auto min_narrow = all.min_narrow, max_narrow = all.max_narrow;
    const uint8_t out_narrow = (preserve_narrow_decimals && field.type.id() == TypeId::Decimal128 &&
                                field.type.precision() <= 18 && all.all_narrow && max_narrow != 0)
        ? max_narrow : 0;
    const std::size_t out_width = out_narrow ? out_narrow : ValueBitWidth(field.type) / 8;
    if (out_width != 1 && out_width != 2 && out_width != 4 && out_width != 8 && out_width != 16)
      return std::nullopt;
    if (!out_narrow && any_narrow && out_width != 16) return std::nullopt;

    auto values = MutableBuffer::Allocate(budget, CheckedSize(rows.size(), out_width));
    MutableBuffer validity;
    if (any_nulls && field.nullable) {
      validity = MutableBuffer::Allocate(budget, (rows.size() + 7) / 8);
      std::fill_n(validity.data(), validity.size(), std::byte{});
    }
    auto* out = values.data();
    auto* valid = reinterpret_cast<uint8_t*>(validity.data());
    if (out_narrow == 4) {
      GatherWidth<4>(sources, rows, any_nulls, out, valid);
    } else if (out_narrow == 8) {
      if (min_narrow == 8) GatherWidth<8>(sources, rows, any_nulls, out, valid);
      else GatherDecimalsTo8(sources, rows, any_nulls, out, valid);
    } else if (any_narrow) {
      GatherDecimals(sources, rows, any_nulls, out, valid);
    } else {
      switch (out_width) {
        case 1: GatherWidth<1>(sources, rows, any_nulls, out, valid); break;
        case 2: GatherWidth<2>(sources, rows, any_nulls, out, valid); break;
        case 4: GatherWidth<4>(sources, rows, any_nulls, out, valid); break;
        case 8: GatherWidth<8>(sources, rows, any_nulls, out, valid); break;
        case 16: GatherWidth<16>(sources, rows, any_nulls, out, valid); break;
        default: return std::nullopt;
      }
    }
    return Column{std::move(values).Freeze(), std::move(validity).Freeze(), 0, out_narrow};
  } catch (const EngineError& error) {
    if (error.code() != ErrorCode::ResourceLimit) throw;
    return std::nullopt;
  }
}

// Single-pass resolution + prefetched byte copy for string/binary columns.
// Resolves each row's (ptr, len) once into a scratch span array so offsets and
// validity bitmaps are visited only once instead of twice, and prefetches both
// offsets and string payloads in 32-row tiles. Falls back to MakeStrings if
// scratch plus output buffers cannot coexist within the working budget.
template <class Offset, class Rows>
std::optional<Column> TryGatherStrings(const std::shared_ptr<QueryBudget>& budget,
                                       std::pmr::memory_resource* resource, const ColumnSources& all,
                                       std::optional<ColumnSources>& own, const Rows& rows) {
  const auto count = rows.size();
  if (!count || all.other_offsets) return std::nullopt;
  bool offset_overflow = false;
  try {
    const std::span<const StringGatherSource> sources = all.texts;
    const bool any_nulls = all.any_nulls;
    std::pmr::vector<StringSpan> spans(resource);
    spans.resize(count);

    auto offsets = MutableBuffer::Allocate(budget, CheckedSize(count + 1, sizeof(Offset)));
    auto* ends = reinterpret_cast<Offset*>(offsets.data());
    ends[0] = 0;
    bool has_null = false;

    // Pass 1: resolve offsets & validity once with tiled prefetch.
    std::array<const std::byte*, kGatherPrefetchTile> off_ptrs;
    for (std::size_t base = 0; base < count; base += kGatherPrefetchTile) {
      const auto n = std::min(kGatherPrefetchTile, count - base);
      if (!all.numbers.empty()) {
        // First the number of each row, and then where its entry is.
        for (std::size_t j = 0; j < n; ++j) {
          const auto& r = rows[base + j];
          if (const auto* const numbers = all.numbers[r.batch]) __builtin_prefetch(numbers + (sources[r.batch].offset + r.row) * sizeof(uint32_t), 0, 1);
        }
        for (std::size_t j = 0; j < n; ++j) {
          const auto& r = rows[base + j];
          const auto& s = sources[r.batch];
          auto at = s.offset + r.row;
          if (const auto* const numbers = all.numbers[r.batch]) {
            uint32_t entry;
            std::memcpy(&entry, numbers + at * sizeof(entry), sizeof(entry));
            // Under a NULL is any number, and nothing reads the offsets of that.
            at = entry;
          }
          off_ptrs[j] = s.offsets + at * sizeof(Offset);
          __builtin_prefetch(off_ptrs[j], 0, 1);
        }
      } else if (n >= 8) {
        for (std::size_t j = 0; j < n; ++j) {
          const auto& r = rows[base + j];
          const auto& s = sources[r.batch];
          const auto idx = s.offset + r.row;
          off_ptrs[j] = s.offsets + idx * sizeof(Offset);
          __builtin_prefetch(off_ptrs[j], 0, 1);
          if (any_nulls && s.validity) __builtin_prefetch(s.validity + idx / 8, 0, 1);
        }
      } else {
        for (std::size_t j = 0; j < n; ++j) {
          const auto& r = rows[base + j];
          const auto& s = sources[r.batch];
          off_ptrs[j] = s.offsets + (s.offset + r.row) * sizeof(Offset);
        }
      }
      for (std::size_t j = 0; j < n; ++j) {
        const auto i = base + j;
        const auto& r = rows[i];
        const auto& s = sources[r.batch];
        if (any_nulls && s.validity && !bits::GetBit(s.validity, s.offset + r.row)) {
          spans[i] = {nullptr, kNullStringSpan};
          has_null = true;
          ends[i + 1] = ends[i];
          continue;
        }
        Offset start, end;
        std::memcpy(&start, off_ptrs[j], sizeof(Offset));
        std::memcpy(&end, off_ptrs[j] + sizeof(Offset), sizeof(Offset));
        const uint64_t len = static_cast<uint64_t>(end - start);
        if (len > static_cast<uint64_t>(std::numeric_limits<Offset>::max() - ends[i])) {
          offset_overflow = true;
          throw EngineError(ErrorCode::ResourceLimit,
              sizeof(Offset) == 4 ? "byte data exceeds 32-bit offsets" : "byte data exceeds 64-bit offsets");
        }
        spans[i] = {len ? (s.bytes + start) : nullptr, len};
        ends[i + 1] = ends[i] + static_cast<Offset>(len);
      }
    }
    // Release per-batch source table before allocating output string payload buffer.
    own.reset();

    auto values = MutableBuffer::Allocate(budget, CheckedSize(static_cast<uint64_t>(ends[count])));
    auto* out = values.data();
    MutableBuffer validity;
    if (has_null) {
      validity = MutableBuffer::Allocate(budget, (count + 7) / 8);
      std::fill_n(validity.data(), validity.size(), std::byte{});
    }
    auto* valid = reinterpret_cast<uint8_t*>(validity.data());

    // Pass 2: copy bytes from cached spans with tiled prefetch.
    if (!has_null) {
      for (std::size_t base = 0; base < count; base += kGatherPrefetchTile) {
        const auto n = std::min(kGatherPrefetchTile, count - base);
        if (n >= 8) {
          for (std::size_t j = 0; j < n; ++j) {
            if (spans[base + j].size) __builtin_prefetch(spans[base + j].ptr, 0, 1);
          }
        }
        for (std::size_t j = 0; j < n; ++j) {
          const auto i = base + j;
          const auto& sp = spans[i];
          if (sp.size) std::memcpy(out + ends[i], sp.ptr, sp.size);
        }
      }
    } else {
      for (std::size_t base = 0; base < count; base += kGatherPrefetchTile) {
        const auto n = std::min(kGatherPrefetchTile, count - base);
        if (n >= 8) {
          for (std::size_t j = 0; j < n; ++j) {
            const auto& sp = spans[base + j];
            if (sp.size && sp.size != kNullStringSpan) __builtin_prefetch(sp.ptr, 0, 1);
          }
        }
        for (std::size_t j = 0; j < n; ++j) {
          const auto i = base + j;
          const auto& sp = spans[i];
          if (sp.size == kNullStringSpan) continue;
          valid[i / 8] |= uint8_t(1u << (i % 8));
          if (sp.size) std::memcpy(out + ends[i], sp.ptr, sp.size);
        }
      }
    }
    return Column{std::move(values).Freeze(), std::move(validity).Freeze(), 0, 0,
                  std::move(offsets).Freeze(), sizeof(Offset)};
  } catch (const EngineError& error) {
    if (offset_overflow || error.code() != ErrorCode::ResourceLimit) throw;
    return std::nullopt;
  }
}

// Of a column with the numbers of dictionary entries, those of some rows. They keep the dictionary.
template <class Rows>
Column GatherNumbers(const std::shared_ptr<QueryBudget>& budget, const Column& column, const Rows& rows) {
  auto numbers = MutableBuffer::Allocate(budget, CheckedSize(rows.size(), sizeof(uint32_t)));
  MutableBuffer validity;
  if (column.validity.size()) {
    validity = MutableBuffer::Allocate(budget, (rows.size() + 7) / 8);
    std::fill_n(validity.data(), validity.size(), std::byte{});
  }
  for (std::size_t i = 0; i < rows.size(); ++i) {
    const auto row = rows[i].row;
    const auto number = Load<uint32_t>(column, row);  // Under a null it can be any.
    std::memcpy(numbers.data() + i * sizeof(number), &number, sizeof(number));
    if (validity.size() && Valid(column, row)) validity.data()[i / 8] |= std::byte(1 << (i % 8));
  }
  Column gathered(std::move(numbers).Freeze(), std::move(validity).Freeze());
  gathered.children = column.children;
  return gathered;
}

template <class Rows>
Batch GatherRows(const std::shared_ptr<QueryBudget>& budget, std::pmr::memory_resource* resource,
                 const Schema& schema, std::span<const Batch> batches,
                 const Rows& rows, bool preserve_narrow_decimals, const SourceList* sources, bool keeps_numbers) {
  const auto count = rows.size();
  std::pmr::vector<Column> columns(resource);
  columns.reserve(schema.fields.size());
  for (std::size_t c = 0; c < schema.fields.size(); ++c) {
    const auto& field = schema.fields[c];
    if (keeps_numbers && batches.size() == 1 && Dictionary(Columns(batches.front())[c])) {
      columns.push_back(GatherNumbers(budget, Columns(batches.front())[c], rows));
      continue;
    }
    if (field.type.is_nested()) {
      columns.push_back(PackCells(budget, field.type, count, [&](size_t i) {
        const auto& row = rows[i];
        return CellAt(field.type, Columns(batches[row.batch])[c], row.row);
      }));
      continue;
    }
    std::optional<ColumnSources> own;
    if (!sources && HasSources(field.type) && batches.size() <= count) {
      try {
        own.emplace(SourcesOf(field.type, batches, c, resource));
      } catch (const EngineError& error) {
        if (error.code() != ErrorCode::ResourceLimit) throw;
      }
    }
    const auto* all = own ? &*own : sources ? &(*sources)[c] : nullptr;
    if (field.type.has_byte_offsets()) {
      std::optional<Column> gathered;
      if (all) gathered = field.type.offset_width() == 8 ? TryGatherStrings<int64_t>(budget, resource, *all, own, rows)
                                                         : TryGatherStrings<int32_t>(budget, resource, *all, own, rows);
      own.reset();
      if (gathered) {
        columns.push_back(std::move(*gathered));
        continue;
      }
      if (batches.size() <= count) {
        try {
          std::pmr::vector<StringColumnView> views(resource);
          views.reserve(batches.size());
          for (const auto& batch : batches) views.emplace_back(Columns(batch)[c]);
          columns.push_back(MakeStrings(budget, count, field.type.offset_width(), [&](size_t i) {
            const auto& row = rows[i];
            return views[row.batch].Get(row.row);
          }));
          continue;
        } catch (const EngineError& error) {
          if (error.code() != ErrorCode::ResourceLimit) throw;
        }
      }
      columns.push_back(MakeStrings(budget, count, field.type.offset_width(), [&](size_t i) {
        const auto& row = rows[i];
        return StringColumnView(Columns(batches[row.batch])[c]).Get(row.row);
      }));
      continue;
    }
    if (all && HasSources(field.type)) {
      if (auto gathered = TryGatherFixedColumn(budget, field, *all, rows, preserve_narrow_decimals)) {
        columns.push_back(std::move(*gathered));
        continue;
      }
      own.reset();
    }
    const auto width = ValueBitWidth(field.type) / 8;
    auto values = MutableBuffer::Allocate(budget, field.type == Type::Boolean ?
        (count + 7) / 8 : CheckedSize(count, width));
    auto* out = values.data();
    std::fill_n(out, values.size(), std::byte{});  // Without rows there is no address, which memset() does not take.
    MutableBuffer validity;
    if (field.nullable) {
      validity = MutableBuffer::Allocate(budget, (count + 7) / 8);
      std::fill_n(validity.data(), validity.size(), std::byte{});
    }
    auto* valid = validity.data();
    for (std::size_t i = 0; i < count; ++i) {
      const auto& row = rows[i];
      const auto& source = Columns(batches[row.batch])[c];
      if (!Valid(source, row.row)) continue;
      if (valid) valid[i / 8] |= std::byte(1 << (i % 8));
      if (field.type == Type::Boolean) {
        if (Value(field.type, source, row.row)) out[i / 8] |= std::byte(1 << (i % 8));
      } else if (field.type.id() == TypeId::Decimal128 && source.value_width) {
        const auto value = Value(field.type, source, row.row);
        std::memcpy(out + i * 16, &value, 16);
      } else {
        std::memcpy(out + i * width, source.values.data() + (source.offset + row.row) * width, width);
      }
    }
    columns.push_back({std::move(values).Freeze(), std::move(validity).Freeze()});
  }
  return preserve_narrow_decimals ? MakeSinkBatch(budget, schema, count, columns)
                                  : MakeBatch(budget, schema, count, columns);
}

}  // namespace

Batch MaterializeRows(const std::shared_ptr<QueryBudget>& budget, std::pmr::memory_resource* resource,
                      const Schema& schema, std::span<const Batch> batches,
                      std::span<const SortRow> rows, bool preserve_narrow_decimals) {
  return GatherRows(budget, resource, schema, batches, rows, preserve_narrow_decimals);
}

std::atomic<uint64_t>& MostBytesOfMarks() {
  static constinit std::atomic<uint64_t> most{0};
  return most;
}

Invocation MakeSortPipeline(std::shared_ptr<Input> input, std::shared_ptr<const BoundPlan> plan,
    std::shared_ptr<OutputState> output, bool collect, std::size_t contexts) {
  struct Lazy {
    std::once_flag init;
    const SortStepRows steps = sort_step_rows;
    std::shared_ptr<ParallelTopKState> parallel;
    std::shared_ptr<SortState> serial;
  };
  if (output->totals) output->totals->expected = true;
  return [input = std::move(input), plan = std::move(plan), output = std::move(output), collect,
          contexts, lazy = std::make_shared<Lazy>()](QueryState& query, std::size_t index) {
    std::call_once(lazy->init, [&] {
      ProfileScope init(output->op);
      auto resource = std::make_shared<BudgetResource>(query.budget());
      const uint64_t limit_bytes = query.budget()->state()->limit;
      const bool spill_enabled = resource->ledger()->spill != nullptr;
      size_t workers = 0;
      if (contexts > 1 && plan->row_limit && *plan->row_limit > 0 &&
          *plan->row_limit <= std::clamp<uint64_t>(contexts * lazy->steps.heaps / 20, lazy->steps.heap, lazy->steps.heaps) &&
          input->channel) {
        const uint64_t k = *plan->row_limit, heaps_bytes = HeapsBytes();
        bool fixed_only = true;
        bool has_nested = false;
        WorkingBound fixed_row_bound(limit_bytes);
        for (const auto& field : plan->schema.fields) {
          if (field.type.is_nested()) {
            fixed_only = false;
            has_nested = true;
            break;
          }
          if (field.type.has_byte_offsets()) {
            fixed_only = false;
            continue;
          }
          const uint64_t width = (ValueBitWidth(field.type) + 7) / 8 + (field.nullable ? 1 : 0);
          fixed_row_bound.Add(k, width);
        }
        // When spilling is enabled, nested rows have unbounded structure sizes
        // and large limits can exceed working memory; preserve spill-capable
        // serial SortState there. For small non-nested top-K on ample budgets,
        // ParallelTopKState compacts batches and transitions to spill-capable
        // SortState under memory pressure.
        const bool allow_variable_with_spill = !has_nested && k <= 1024 && limit_bytes >= 4 * heaps_bytes;
        if (fixed_only || !spill_enabled || allow_variable_with_spill) {
          WorkingBound per_worker_bound(limit_bytes);
          if (fixed_only) {
            // Bound each worker's compacted K-row heap, one temporary
            // compaction copy, and heap/batch metadata.
            per_worker_bound.Add(fixed_row_bound.bytes(), 2);
            per_worker_bound.Add(k, 64);
          } else {
            per_worker_bound.Add(fixed_row_bound.bytes(), 2);
            per_worker_bound.Add(k, spill_enabled ? 4096 : 256);
          }
          const uint64_t min_budget = spill_enabled ? (fixed_only ? 1 : 4) * heaps_bytes : (1U << 20);
          if (limit_bytes >= min_budget && fixed_row_bound.bytes() < limit_bytes &&
              per_worker_bound.bytes() > 0 && per_worker_bound.bytes() < limit_bytes) {
            const uint64_t usable = limit_bytes / (spill_enabled ? 8 : 4);
            const uint64_t output_reserve = fixed_only ? fixed_row_bound.bytes() : 0;
            if (usable > output_reserve) {
              // Each finds best rows of its own first. So those that are only there to wait for requests take none.
              workers = std::min<size_t>({contexts, query.UsualContexts(),
                  static_cast<size_t>((usable - output_reserve) / per_worker_bound.bytes())});
            }
          }
        }
      }
      if (workers >= 2) {
        lazy->parallel = std::allocate_shared<ParallelTopKState>(
            ResourceAllocator<ParallelTopKState>(resource),
            resource, query.budget(), input, plan, output, collect, workers);
      } else {
        lazy->serial = std::allocate_shared<SortState>(ResourceAllocator<SortState>(resource),
            resource, query.budget(), input, plan, output, collect, contexts, lazy->steps);
      }
    });
    if (lazy->parallel) return lazy->parallel->Invoke(query, index);
    return lazy->serial->Invoke(query, index);
  };
}
std::atomic<uint64_t>& BatchesAddedUp() {
  static constinit std::atomic<uint64_t> count{0};
  return count;
}
std::atomic<uint64_t>& SortsSplit() {
  static constinit std::atomic<uint64_t> count{0};
  return count;
}
bool FusesTopK(const BoundPlan& sort, const BoundPlan& limit) {
  const auto k = limit.row_limit.value_or(0);
  return !sort.order.empty() && k && limit.row_offset <= UINT64_MAX - k;
}
}  // namespace quixote::detail
