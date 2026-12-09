// SPDX-License-Identifier: MIT
#include "window.h"
#include "nested.h"

#include "kernels_ext.h"
#include "vendor/arrow/bit_util.h"

namespace quixote {
Expr RowNumber() { return detail::ExprAccess::Make({detail::Op::RowNumber}); }
Expr Rank() { return detail::ExprAccess::Make({detail::Op::Rank}); }
Expr DenseRank() { return detail::ExprAccess::Make({detail::Op::DenseRank}); }
Expr Expr::Lag(int64_t offset, std::optional<Expr> fallback) const {
  return detail::ExprAccess::Make({detail::Op::Lag, {}, offset, Type::Int64, node_,
                                   fallback ? fallback->node_ : nullptr});
}
Expr Expr::Lead(int64_t offset, std::optional<Expr> fallback) const {
  return detail::ExprAccess::Make({detail::Op::Lead, {}, offset, Type::Int64, node_,
                                   fallback ? fallback->node_ : nullptr});
}
}  // namespace quixote

namespace quixote::detail {
namespace {
// String views borrow a retained input batch or a bound literal.
struct Cell {
  Int128 value = 0;
  std::string_view text{};
  bool valid = true;
  NestedRow nested;
};

Cell Read(Type type, const Column& col, size_t row) {
  const auto v = ColumnVector(type, col);
  if (v.validity && !bits::GetBit(v.validity, v.offset + row)) return {.valid = false};
  if (type.is_nested()) return {.nested = {&col, row}};
  if (type.has_byte_offsets()) return {.text = *StringAt(col, row)};
  return {ReadLane(v, row)};
}

int Compare(Type type, Cell a, Cell b) {
  if (!a.valid || !b.valid) return int(a.valid) - int(b.valid);
  if (type.has_byte_offsets()) return a.text.compare(b.text);
  if (type.is_floating()) return FloatCompare(FloatValue(a.value, type), FloatValue(b.value, type));
  return (a.value > b.value) - (a.value < b.value);
}

Column Pack(const std::shared_ptr<QueryBudget>& budget, Type type, std::span<const Cell> cells) {
  if (type.is_nested()) return PackCells(budget, type, cells.size(), [&](size_t i) {
    return CellValue{.valid = cells[i].valid, .nested = cells[i].nested};
  });
  if (type.has_byte_offsets())
    return MakeStrings(budget, cells.size(), type.offset_width(), [&](size_t i) -> StringValue {
      return cells[i].valid ? StringValue(cells[i].text) : std::nullopt;
    });
  const size_t bytes = (cells.size() + 7) / 8;
  const size_t width = ValueBitWidth(type) / 8;
  auto values = MutableBuffer::Allocate(budget, width ? cells.size() * width : bytes);
  if (!width) std::memset(values.data(), 0, bytes);
  MutableBuffer validity;
  for (size_t i = 0; i < cells.size(); ++i) {
    const auto& cell = cells[i];
    if (!cell.valid) {
      if (!validity.size()) {
        validity = MutableBuffer::Allocate(budget, bytes);
        std::memset(validity.data(), 0xff, bytes);
      }
      validity.data()[i / 8] &= ~std::byte(1 << (i % 8));
    }
    auto store = [&](auto v) { std::memcpy(values.data() + i * width, &v, sizeof(v)); };
    if (width == 16) store(cell.value);
    else if (width == 8) store(static_cast<int64_t>(cell.value));
    else if (width == 4) store(static_cast<int32_t>(cell.value));
    else if (width == 2) store(static_cast<uint16_t>(cell.value));
    else if (width == 1) store(static_cast<uint8_t>(cell.value));
    else if (cell.value) values.data()[i / 8] |= std::byte(1 << (i % 8));
  }
  return {std::move(values).Freeze(), std::move(validity).Freeze()};
}

// Marks each row after the first whose value differs from the row before. Two nulls are equal, whatever
// bytes lie under them.
template <class T, class Differs>
void MarkLanes(const Vector& v, size_t rows, uint8_t mark, uint8_t* changed, Differs differs) {
  const auto* values = v.values + v.offset * sizeof(T);
  const auto load = [&](size_t row) {
    T value;
    std::memcpy(&value, values + row * sizeof(T), sizeof(T));
    return value;
  };
  if (!v.validity) {
    for (size_t row = 1; row < rows; ++row) changed[row] |= differs(load(row - 1), load(row)) ? mark : 0;
    return;
  }
  bool before = bits::GetBit(v.validity, v.offset);
  for (size_t row = 1; row < rows; ++row) {
    const bool valid = bits::GetBit(v.validity, v.offset + row);
    changed[row] |= valid != before || (valid && differs(load(row - 1), load(row))) ? mark : 0;
    before = valid;
  }
}

// Sets `mark` in `changed` for each row after the first whose value in `col` is not a peer of the row
// before. Sorted input is compared a column at a time, and a value is read once in its own width.
void MarkChanges(Type type, const Column& col, size_t rows, uint8_t mark, uint8_t* changed) {
  if (type.has_byte_offsets()) {
    auto before = StringAt(col, 0);
    for (size_t row = 1; row < rows; ++row) {
      const auto value = StringAt(col, row);
      changed[row] |= value != before ? mark : 0;
      before = value;
    }
    return;
  }
  if (!type.is_nested()) {
    const auto v = ColumnVector(type, col);
    const auto bits_differ = [](const auto& a, const auto& b) { return a != b; };
    // NaNs are peers of each other, and so are the two zeros.
    const auto floats_differ = [](double a, double b) { return FloatCompare(a, b) != 0; };
    if (type == Type::Float32) return MarkLanes<float>(v, rows, mark, changed, floats_differ);
    if (type.is_floating()) return MarkLanes<double>(v, rows, mark, changed, floats_differ);
    switch (v.kind) {
      case Vector::Int8: case Vector::UInt8: return MarkLanes<uint8_t>(v, rows, mark, changed, bits_differ);
      case Vector::Int16: case Vector::UInt16: return MarkLanes<uint16_t>(v, rows, mark, changed, bits_differ);
      case Vector::Integers32: case Vector::Decimal32: case Vector::UInt32:
        return MarkLanes<uint32_t>(v, rows, mark, changed, bits_differ);
      case Vector::Integers: case Vector::Decimal64: case Vector::UInt64:
        return MarkLanes<uint64_t>(v, rows, mark, changed, bits_differ);
      case Vector::Decimal128: return MarkLanes<Int128>(v, rows, mark, changed, bits_differ);
      default: break;
    }
  }
  // Booleans and nested values.
  for (size_t row = 1; row < rows; ++row)
    changed[row] |= Compare(type, Read(type, col, row - 1), Read(type, col, row)) ? mark : 0;
}

struct AggregateState {
  size_t partition = SIZE_MAX, consumed = 0;
  Accumulator acc{};
  DecimalSum wide{};
  Cell extremum{.valid = false};
};

class WindowState {
 public:
  WindowState(std::shared_ptr<BudgetResource> resource, std::shared_ptr<QueryBudget> budget,
              const Input& input, const BoundPlan& plan)
      : resource_(std::move(resource)), budget_(std::move(budget)), input_(input), plan_(plan),
        spec_(*plan.window), batches_(resource_.get()), starts_(resource_.get()),
        peers_(resource_.get()), partitions_(resource_.get()), changed_(resource_.get()),
        aggregates_(spec_.functions.size(), resource_.get()), cells_(resource_.get()), columns_(resource_.get()) {}

  InvokeResult Invoke(QueryState& query, OutputState& output) {
    if (output.stopped) return InvokeResult::Finished;
    if (!sealed_) {
      std::optional<Batch> batch;
      bool eof;
      {
        auto& channel = *input_.channel;
        std::lock_guard lock(channel.mutex);
        batch.swap(channel.batch);
        eof = channel.finished;
      }
      if (batch) {
        ProfileScope append(output.op);
        if (output.op) output.op->Input(batch->num_rows());
        if (batch->num_rows()) Append(query, std::move(*batch));
        query.Wake();
        return InvokeResult::Ready;
      }
      if (!eof) return InvokeResult::Waiting;
      sealed_ = true;
      partitions_.push_back(peers_.size());
      peers_.push_back(rows_);
    }
    {
      std::lock_guard lock(output.mutex);
      if (output.failed) return InvokeResult::Cancelled;
      if (output.batch) return output.BlockProducer();
      if (position_ == rows_) {
        output.finished = true;
        output.Notify();
      }
    }
    if (position_ == rows_) {
      query.Wake();
      return InvokeResult::Finished;
    }
    ProfileScope emit(output.op);
    auto batch = Emit();
    if (!batch) return InvokeResult::Ready;
    std::lock_guard lock(output.mutex);
    if (output.failed) return InvokeResult::Cancelled;
    output.CountOutput(batch->num_rows());
    output.batch = std::move(batch);
    output.Notify();
    return InvokeResult::Ready;
  }

 private:
  static void CheckCancelled(QueryState& query) {
    if (query.IsTerminal()) throw EngineError(ErrorCode::Cancelled, "window cancelled");
  }

  // All indexes use sorted row ordinals. A partition starts at a peer boundary.
  void Append(QueryState& query, Batch batch) {
    CheckCancelled(query);
    const size_t index = batches_.size();
    starts_.push_back(rows_);
    batches_.push_back(OwnSharedBuffers(budget_, resource_.get(), std::move(batch)));
    const auto& current = batches_.back();
    const auto columns = Columns(current);
    const size_t count = current.num_rows();
    changed_.assign(count, 0);
    if (!rows_) changed_[0] = kPartition | kPeer;
    for (size_t k = 0; k < spec_.keys.size(); ++k) {
      const auto c = spec_.keys[k].column;
      const auto type = input_.schema.fields[c].type;
      // A row whose partition key changed starts a peer group too.
      const uint8_t mark = k < spec_.partition_keys ? kPartition | kPeer : kPeer;
      if (index) {
        const auto& previous = batches_[index - 1];
        if (Compare(type, Read(type, Columns(previous)[c], previous.num_rows() - 1), Read(type, columns[c], 0)))
          changed_[0] |= mark;
      }
      MarkChanges(type, columns[c], count, mark, changed_.data());
    }
    for (size_t row = 0; row < count; ++row, ++rows_) {
      if (changed_[row] & kPartition) partitions_.push_back(peers_.size());
      if (changed_[row]) peers_.push_back(rows_);
    }
  }

  static size_t RangeIndex(std::span<const size_t> starts, size_t position) {
    return size_t(std::upper_bound(starts.begin(), starts.end(), position) - starts.begin() - 1);
  }

  Cell Navigation(const WindowFunction& fn, Type type, size_t row, size_t start, size_t end) const {
    const bool lag = fn.op == Op::Lag;
    if (fn.offset > (lag ? row - start : end - 1 - row)) {
      if (!fn.fallback) return {.valid = false};
      const auto& v = *fn.fallback;
      return {LiteralNumber(v), v.text};
    }
    const size_t target = lag ? row - fn.offset : row + fn.offset;
    const auto b = RangeIndex(starts_, target);
    return Read(type, Columns(batches_[b])[fn.column], target - starts_[b]);
  }

  bool AccumulateFrame(const WindowFunction& fn, AggregateState& state,
                       size_t start, size_t end, size_t& remaining) {
    if (state.partition != start) {
      state = {};
      state.partition = state.consumed = start;
    }
    const Type type = input_.schema.fields[fn.column].type;
    while (state.consumed < end) {
      if (!remaining) return false;
      const size_t b = RangeIndex(starts_, state.consumed);
      const auto& batch = batches_[b];
      const auto& col = Columns(batch)[fn.column];
      const auto local = state.consumed - starts_[b];
      const auto count = std::min({remaining, end - state.consumed, size_t(batch.num_rows() - local)});
      const auto view = ColumnVector(type, col);
      for (size_t i = local; i < local + count; ++i) {
        if (view.validity && !bits::GetBit(view.validity, view.offset + i)) continue;
        if (fn.op == Op::Min || fn.op == Op::Max) {
          const auto cell = Read(type, col, i);
          int cmp = Compare(type, cell, state.extremum);
          if (!state.extremum.valid || (fn.op == Op::Min ? cmp < 0 : cmp > 0)) state.extremum = cell;
        } else if (fn.op != Op::Count) {
          auto value = ReadLane(view, i);
          if (type.is_floating()) {
            const double sum = std::bit_cast<double>(state.acc.sum) +
                               FloatValue(value, type);
            state.acc.sum = std::bit_cast<uint64_t>(sum);
          } else state.wide.Add(value);
        }
        ++state.acc.count;
      }
      state.consumed += count;
      remaining -= count;
    }
    return true;
  }

  Cell FrameValue(const WindowFunction& fn, Type output, const AggregateState& state) const {
    if (fn.op == Op::Count) return {state.acc.count};
    if (fn.op == Op::Min || fn.op == Op::Max) return state.extremum;
    if (!state.acc.count) return {.valid = false};
    if (fn.op == Op::Avg || output == Type::Float64)
      return {FinishExtended(*fn.aggregate, state.acc, &state.wide, {})};
    Int128 sum;
    if (!state.wide.Get(output, sum)) throw EngineError(ErrorCode::Invalid, "window sum overflow");
    return {sum};
  }

  std::optional<Batch> Emit() {
    const size_t b = RangeIndex(starts_, position_);
    const auto& batch = batches_[b];
    const auto offset = position_ - starts_[b];
    const auto count = std::min(quantum, size_t(batch.num_rows() - offset));
    const size_t original = plan_.schema.fields.size() - spec_.functions.size();
    if (columns_.empty()) {
      if (spec_.pass_through.empty()) {
        auto source = Columns(batch).first(original);
        columns_.assign(source.begin(), source.end());
      } else {
        const auto source = Columns(batch);
        columns_.reserve(original);
        for (auto c : spec_.pass_through) columns_.push_back(source[c]);
      }
      for (auto& col : columns_) col.offset += offset;
    }
    cells_.resize(count);
    // Finish at most one output column and scan at most one input quantum.
    // Earlier cells and packed columns stay private while a frame is incomplete.
    const size_t f = columns_.size() - original;
    const auto& fn = spec_.functions[f];
    const auto type = plan_.schema.fields[original + f].type;
    size_t peer = RangeIndex(peers_, position_ + next_cell_);
    size_t partition = RangeIndex(partitions_, peer);
    size_t remaining = quantum;
    while (next_cell_ < count) {
      const size_t row = position_ + next_cell_;
      if (row == peers_[peer + 1]) ++peer;
      if (peer == partitions_[partition + 1]) ++partition;
      const size_t start = peers_[partitions_[partition]], end = peers_[peer + 1];
      switch (fn.op) {
        case Op::RowNumber: cells_[next_cell_] = {row - start + 1}; break;
        case Op::Rank: cells_[next_cell_] = {peers_[peer] - start + 1}; break;
        case Op::DenseRank: cells_[next_cell_] = {peer - partitions_[partition] + 1}; break;
        case Op::CountRows: cells_[next_cell_] = {end - start}; break;
        case Op::Lag: case Op::Lead:
          cells_[next_cell_] = Navigation(fn, type, row, start, peers_[partitions_[partition + 1]]);
          break;
        default: {
          auto& state = aggregates_[f];
          if (!AccumulateFrame(fn, state, start, end, remaining)) return {};
          const auto same_frame = std::min(count - next_cell_, end - row);
          std::fill_n(cells_.begin() + next_cell_, same_frame, FrameValue(fn, type, state));
          next_cell_ += same_frame;
          continue;
        }
      }
      ++next_cell_;
    }
    columns_.push_back(Pack(budget_, type, cells_));
    next_cell_ = 0;
    if (columns_.size() < plan_.schema.fields.size()) return {};
    auto result = MakeSinkBatch(budget_, plan_.schema, count, columns_);
    columns_.clear();
    position_ += count;
    return result;
  }

  static constexpr size_t quantum = 4096;
  // Bits of changed_: the row starts a peer group, and it starts a partition.
  static constexpr uint8_t kPeer = 1, kPartition = 2;
  std::shared_ptr<BudgetResource> resource_;
  std::shared_ptr<QueryBudget> budget_;
  const Input& input_;
  const BoundPlan& plan_;
  const WindowPlan& spec_;
  std::pmr::vector<Batch> batches_;
  std::pmr::vector<size_t> starts_, peers_, partitions_;
  std::pmr::vector<uint8_t> changed_;
  std::pmr::vector<AggregateState> aggregates_;
  std::pmr::vector<Cell> cells_;
  std::pmr::vector<Column> columns_;
  size_t rows_ = 0, position_ = 0, next_cell_ = 0;
  bool sealed_ = false;
};
}  // namespace

Invocation MakeWindowPipeline(std::shared_ptr<Input> input, std::shared_ptr<const BoundPlan> plan,
                              std::shared_ptr<OutputState> output) {
  return [input = std::move(input), plan = std::move(plan), output = std::move(output),
          state = std::shared_ptr<WindowState>{}](QueryState& query, size_t index) mutable {
    if (index) return InvokeResult::Waiting;
    if (query.IsTerminal()) return InvokeResult::Cancelled;
    if (!state) {
      ProfileScope init(output->op);
      auto resource = std::make_shared<BudgetResource>(query.budget());
      state = std::allocate_shared<WindowState>(ResourceAllocator<WindowState>(resource),
          resource, query.budget(), *input, *plan);
    }
    const auto result = state->Invoke(query, *output);
    if (result == InvokeResult::Finished) state.reset();
    return result;
  };
}
}  // namespace quixote::detail
