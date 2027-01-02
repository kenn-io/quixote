// SPDX-License-Identifier: MIT
#include "set_ops.h"
#include "window.h"
#include "partition_totals.h"
#include "host_aggregate.h"
#include "host_function.h"
#include "list_unnest.h"
#include "sort.h"
#include "stored_rows.h"
#include "build_range.h"
#include "timeseries/asof_join.h"
#include "timeseries/left_first.h"
#include "timeseries/window_join.h"
#include "column_range.h"
#include "topk_cutoff.h"
#include "runtime_filter.h"
#include "scan_predicate.h"
#include "expression_reuse.h"
#include "kernels_ext.h"
#include "nested.h"
#include "task_trace.h"
#include "collected.h"
#include "grouping.h"
#include "group_choice.h"
#include "distinct_group.h"
#include "entry_values.h"
#include "distinct_steps.h"
#include "filter_pushdown.h"
#include "radix_group.h"
#include "spill.h"
#include "state_lock.h"
#include "utf8.h"
#include "string_ops_view.h"
#include "filtered_collect.h"
#include "table_input.h"
#include "masked_reduce.h"
#include "decimal_reduce.h"
#include <algorithm>
#include <array>
#include <bit>
#include <cassert>
#include <cmath>
#include <cstring>
#include <deque>
#include <functional>
#include <list>
#include <limits>
#include <unordered_map>
#include <unordered_set>
#include <numeric>
#include <ranges>
#include <shared_mutex>
#include <variant>
#include "batch.h"
#include "iterate.h"
#include "quixote/error.h"

namespace quixote::detail {
size_t SetCountBatchRows(const GroupState& groups, size_t begin, size_t count, uint64_t byte_target) {
  if (count <= 1) return count;
  struct ByteKey { size_t column, bytes; };
  std::pmr::vector<ByteKey> keys(groups.scratch.ids.get_allocator().resource());
  uint64_t row_bytes = 0, end_offsets = 0;
  const auto& fields = groups.plan.schema.fields;
  for (size_t c = 0; c < fields.size(); ++c) {
    const auto type = fields[c].type;
    if (type.has_byte_offsets()) {
      keys.push_back({c, 0});
      row_bytes += type.offset_width();
      end_offsets += type.offset_width();
    } else {
      row_bytes += (ValueBitWidth(type) + 7) / 8;
    }
    ++row_bytes;  // Conservative allowance for validity, including the two count columns.
  }
  // Each offsets buffer also has a final entry. Even when a single group
  // exceeds the target, its independently valid columns can form one batch.
  uint64_t remaining = byte_target - std::min<uint64_t>(byte_target, end_offsets);
  count = std::min<uint64_t>(count, std::max<uint64_t>(1, remaining / row_bytes));
  if (keys.empty() || count == 1) return count;
  for (size_t r = 0; r < count; ++r) {
    if (row_bytes > remaining) return r;
    remaining -= row_bytes;
    const auto id = begin + r;
    for (auto& [c, bytes] : keys) {
      if (!groups.Valid(id)[c]) continue;
      const auto length = groups.KeyText(c, groups.Key(id)[c]).size();
      if (length > remaining || length > std::numeric_limits<int32_t>::max() - bytes)
        return std::max<size_t>(1, r);
      remaining -= length;
      bytes += length;
    }
  }
  return count;
}

void OutputState::Fail() noexcept {
  std::optional<Batch> discard_batch;
  std::vector<std::optional<Batch>> discard_extra;
  std::optional<Table> discard_table;
  {
    std::lock_guard lock(mutex);
    failed = true;
    producer_blocked = false;
    buffered_rows = 0;
    extra_head = 0;
    extra_count = 0;
    discard_batch.swap(batch);
    discard_extra.swap(extra);
    discard_table.swap(table);
    Notify();
  }
}

namespace {
uint64_t ScratchSlots(const BoundExpr& expr, uint64_t cap) {
  CheckStack();
  if (expr.op == Op::Literal || expr.op == Op::Column || !cap) return 0;
  // Transformed text can fill the budget even for a single row.
  if (OwnsStringBytes(expr.op) || expr.type.is_nested() || expr.op >= Op::StructPack) return cap;
  WorkingBound count(cap);
  count.Add(1);
  if (expr.left) count.Add(ScratchSlots(*expr.left, cap - count.bytes()));
  if (expr.right) count.Add(ScratchSlots(*expr.right, cap - count.bytes()));
  if (expr.otherwise) count.Add(ScratchSlots(*expr.otherwise, cap - count.bytes()));
  for (const auto& field : expr.fields) count.Add(ScratchSlots(*field, cap - count.bytes()));
  return count.bytes();
}

// About how long the texts are that an expression computes for a row: how often it holds the texts of the row, and
// how many bytes it adds. A length that is not a constant is a guess. `built` gets the texts that are built on the way
// and are not in the result. Parts can be shared very often, so this stops after `nodes`.
struct TextSize {
  double times = 0, bytes = 0;
  void Add(const TextSize& other) { times += other.times; bytes += other.bytes; }
};
bool HoldsText(const Type& type) { return type.has_byte_offsets() || type.is_nested(); }
// `parts` are those that a function over a list reads: the element, its place, and what the function needs of the row.
TextSize ComputedText(const BoundExpr& expr, size_t& nodes, TextSize& built, std::span<const TextSize> parts = {}) {
  CheckStack();
  if (expr.op == Op::CastPart && expr.column < parts.size()) return parts[expr.column];
  if (!nodes || expr.op == Op::Column || expr.op == Op::CastPart) return {.times = 1};
  --nodes;
  if (expr.op == Op::Literal) return {.bytes = static_cast<double>(expr.text.size())};
  TextSize size;
  const auto add = [&](const auto& operand, TextSize& to) {
    if (operand) to.Add(ComputedText(*operand, nodes, built, parts));
  };
  add(expr.left, size);
  if (expr.op == Op::ListApply) {
    // The function runs for each element. How many there are is a guess, unless the list is written out.
    const auto count = expr.left->op == Op::ListPack ? static_cast<double>(expr.left->fields.size()) : 10;
    built.Add(size);
    std::vector<TextSize> inside{{size.times / std::max(count, 1.0), size.bytes / std::max(count, 1.0)}, {}};
    for (const auto& field : expr.fields) {
      const auto of_row = ComputedText(*field, nodes, built, parts);
      built.Add(of_row);
      inside.push_back(HoldsText(field->type) ? of_row : TextSize{});
    }
    for (const auto& part : expr.part_casts) {  // The last one is the value, and the others are conditions.
      const auto of_one = ComputedText(*part, nodes, built, inside);
      size = {of_one.times * count, of_one.bytes * count};
      if (&part != &expr.part_casts.back()) built.Add(size);
    }
    return size;
  }
  if (expr.op == Op::Repeat || expr.op == Op::LPad || expr.op == Op::RPad) {
    const bool constant = expr.right->op == Op::Literal;
    const auto length = constant ? std::max(0.0, static_cast<double>(expr.right->value)) : 1024;
    // Counts multiply, so they need a limit to stay numbers.
    constexpr double most = 1e9;
    if (expr.op == Op::Repeat) {
      built.Add(size);
      size = {std::min(size.times * length, most), std::min(size.bytes * length, most)};
    } else {
      size.bytes = std::min(size.bytes + length, most);
    }
    if (!constant) add(expr.right, built);
    add(expr.otherwise, built);
    return size;
  }
  add(expr.right, size);
  add(expr.otherwise, size);
  for (const auto& field : expr.fields) add(field, size);
  return size;
}

uint64_t ReductionWorkingBytes(const BoundPlan& plan, uint64_t scan_bytes,
                              std::size_t contexts, uint64_t limit) {
  // The winning string and its output buffer can each span the query budget.
  for (const auto& value : plan.values)
    if (value->type.has_byte_offsets() || value->type.is_nested()) return limit;
  WorkingBound total(limit);
  total.Add(scan_bytes);
  if (total.bytes() == limit) return limit;
  constexpr uint64_t rows = 32768;
  // A reused slot can retain integer and decimal payloads; include growth overlap.
  constexpr uint64_t slot_bytes = 3 * (sizeof(KernelScratch::Slot) +
      rows * (sizeof(int64_t) + sizeof(Int128) + sizeof(std::string_view)) + 2 * ((rows + 7) / 8));
  const auto slot_cap = limit / slot_bytes + 1;
  uint64_t slots = 0;
  // The columns of all keys are needed at once.
  WorkingBound keys(slot_cap);
  for (const auto& key : plan.keys) keys.Add(ScratchSlots(*key, slot_cap));
  slots = keys.bytes();
  for (const auto& predicate : plan.predicates)
    slots = std::max(slots, ScratchSlots(*predicate, slot_cap));
  for (const auto& value : plan.values)
    if (value->op != Op::CountRows)
      slots = std::max(slots, ScratchSlots(*value->left, slot_cap));
  const auto has_decimals = std::any_of(plan.values.begin(), plan.values.end(),
      [](const auto& value) { return WideAggregate(*value); });
  const auto numbers = std::ranges::count_if(plan.values, [](const auto& e) {
    return IsVariance(e->op) || NarrowAverage(*e);
  });
  WorkingBound per_context(limit);
  per_context.Add(numbers, 3 * sizeof(AggregateStorage::Numeric));
  per_context.Add(slots, slot_bytes);
  if (const auto repeated = RepeatedParts::Find(plan))
    per_context.Add(std::min<uint64_t>(CheckedSize(repeated->size(), slot_bytes), KeptResultBytes(limit, contexts)));
  if (!plan.predicates.empty()) per_context.Add(rows, 3 * sizeof(uint32_t));
  per_context.Add(plan.values.size(), 3 * sizeof(Accumulator));
  if (has_decimals) per_context.Add(plan.values.size(), 3 * sizeof(DecimalSum));
  total.Add(contexts, per_context.bytes());
  // Final merge, temporary/final descriptors, scalar payloads and table.
  total.Add(plan.values.size(), 3 * sizeof(Accumulator) +
      6 * sizeof(Column) + sizeof(Int128) + 1);
  if (has_decimals) total.Add(plan.values.size(), 3 * sizeof(DecimalSum));
  total.Add(numbers, 3 * sizeof(AggregateStorage::Numeric));
  total.Add(3, sizeof(Batch));
  return total.bytes();
}

class GroupMemory final : public std::pmr::memory_resource {
 public:
  explicit GroupMemory(std::pmr::memory_resource* upstream) : upstream_(upstream) {}
  size_t size() const { return bytes_.load(std::memory_order_relaxed); }
  // The largest block that one context has ever had here, so no string of its groups takes more.
  size_t largest() const { return largest_.load(std::memory_order_relaxed); }
 private:
  void* do_allocate(size_t n, size_t alignment) override {
    auto* p = upstream_->allocate(n, alignment);
    bytes_.fetch_add(n, std::memory_order_relaxed);
    if (n > largest()) largest_.store(n, std::memory_order_relaxed);
    return p;
  }
  void do_deallocate(void* p, size_t n, size_t alignment) override {
    bytes_.fetch_sub(n, std::memory_order_relaxed);
    upstream_->deallocate(p, n, alignment);
  }
  bool do_is_equal(const memory_resource& other) const noexcept override { return this == &other; }
  std::pmr::memory_resource* upstream_;
  std::atomic<size_t> bytes_{0}, largest_{0};
};

// Complete each input morsel before its context flushes any partials.
// Context zero owns reduction and publication of disk partitions.
struct GroupSpill {
  static constexpr size_t fanout = 16;
  static constexpr size_t max_fanout = 128;
  // Each file stays open until it is merged, and other systems than Linux allow a process far fewer by default.
#if defined(__linux__)
  static constexpr size_t most_files = max_fanout;
#else
  static constexpr size_t most_files = 64;
#endif
  // The least memory for each context with which all of them write groups by text at once. With 16 MiB that was faster or
  // much slower, depending on the texts.
  static constexpr uint64_t text_flush_bytes = 32 << 20;
  using Files = std::pmr::vector<std::optional<SpillFile>>;
  struct BufferedRun {
    explicit BufferedRun(std::pmr::memory_resource* resource) : frames(resource) {}
    std::pmr::vector<Batch> frames;
    uint64_t rows = 0;
  };
  struct Run {
    std::optional<SpillFile> file;
    unsigned level;
    std::shared_ptr<BufferedRun> buffered{};
  };
  enum class Phase {
    Input, Flush, DistinctRead, DistinctConsume, DistinctEmit, Read, Consume, ParallelRead, ParallelPublish, Publish
  };
  struct Replay {
    explicit Replay(std::pmr::memory_resource* resource) : frames(resource) {}
    SpillReader reader;
    std::pmr::vector<Batch> frames;
    size_t remaining_rows = 0, next_frame = 0;
    size_t run = 0, end = 0;
    uint64_t reserve_rows = 0;
    bool read_pending = false, eof = false, done = false, limited = false, pruning = false;
  };
  struct Tail {
    std::span<const Column> columns;
    uint64_t begin = 0, rows = 0;
    Selection selection;
    uint64_t place = 0;  // Of the first row of the columns. See KernelScratch, which a flush replaces.
    uint64_t new_read = 0;  // See GroupContext. The whole batch counts once its last rows are in the groups.
  };
  struct PendingWork {
    Batch input;
    uint64_t begin = 0, count = 0, place = 0;
    bool unbound = false;
  };
  GroupSpill(std::pmr::memory_resource* resource, size_t contexts, uint64_t limit, const BoundPlan& plan,
             size_t distinct_operands = 0)
      : frame_schema(GroupState::SpillSchema(plan)), memory(resource), context_memory(resource),
        partitions(fanout, resource),
        runs(resource), numeric(resource), next_growth(contexts, resource), distinct_files(resource), distinct_runs(resource),
        replays(resource), max_replay_width(contexts), tails(contexts, resource), pending_work(contexts, resource),
        flush_offsets(contexts, resource),
        grouped_rows(contexts, resource), put_aside(contexts, resource), expanding(contexts, resource),
        nested_values(resource), collected(contexts, resource),
        input_bytes(limit / contexts / 16),
        read_bytes(std::min<uint64_t>(64 * 1024, input_bytes / 4)), frames(resource) {
    for (size_t i = 0; i < contexts; ++i) context_memory.emplace_back(&memory);
    distinct_files.reserve(distinct_operands);
    distinct_runs.reserve(distinct_operands);
    for (size_t d = 0; d < distinct_operands; ++d) {
      distinct_files.emplace_back(fanout);
      distinct_runs.emplace_back();
    }
    for (const auto& value : plan.values) {
      const bool nested = value->op == Op::Collect || value->op == Op::KeepFirst
          ? std::ranges::any_of(value->left->fields, [](const auto& field) { return field->type.is_nested(); })
          : value->op == Op::AnyValue && value->type.is_nested();
      if (nested) nested_values.push_back(value->left.get());
    }
  }

  // The bytes of the strings from row `begin` to `end` of a column with a dictionary, and those of the longest.
  // Stops at the row that brings them to `most`.
  static std::pair<uint64_t, uint64_t> CodedBytes(const Column& column, uint64_t begin, uint64_t end,
                                                  uint64_t most = UINT64_MAX) {
    const StringColumnView texts(column);
    uint64_t total = 0, longest = 0;
    for (uint64_t row = begin; row < end && total < most; ++row) {
      const uint64_t bytes = texts.Get(row).value_or(std::string_view{}).size();
      total += bytes;
      longest = std::max(longest, bytes);
    }
    return {total, longest};
  }

  static uint64_t LongestString(const Column& column, uint64_t begin, uint64_t end) {
    if (Dictionary(column)) return CodedBytes(column, begin, end).second;
    const auto longest = [&]<class Offset>(Offset) {
      const auto* offsets = column.offsets.data();
      Offset previous = LoadOffset<Offset>(offsets, column.offset + begin), most = 0;
      for (uint64_t row = begin; row < end; ++row) {
        const auto next = LoadOffset<Offset>(offsets, column.offset + row + 1);
        most = std::max<Offset>(most, next - previous);
        previous = next;
      }
      return static_cast<uint64_t>(most);
    };
    return column.offset_width == 8 ? longest(int64_t{}) : longest(int32_t{});
  }

  // Foreign Arrow buffers may exceed the query budget. Use physical offsets
  // to bound the bytes a morsel could copy into its group and extrema arenas.
  // If the table is `large` and a string is too long for it, no row is taken
  // before a flush, which needs room for copies of its longest key.
  size_t BoundRows(std::span<const Column> columns, size_t begin, size_t rows, Selection selection, bool large,
                   bool* flush_first_out = nullptr) {
    auto count = selection ? selection->size() : rows;
    // A group table takes the text of an entry once, so small dictionaries need no look at the rows. Larger ones
    // together could exceed the bound for any number of rows.
    WorkingBound dictionaries(input_bytes);
    for (const auto& column : columns) if (const auto* texts = Dictionary(column)) dictionaries.Add(texts->values.size());
    while (count) {
      const auto first = begin + (selection ? selection->front() : 0);
      const auto end = begin + (selection ? uint64_t((*selection)[count - 1]) + 1 : count);
      WorkingBound growth(input_bytes + 1);
      for (const auto& column : columns) {
        if (const auto* texts = Dictionary(column)) {
          uint64_t bytes = texts->values.size();
          if (count == 1 || dictionaries.bytes() > input_bytes / 2)
            bytes = std::min(bytes, CodedBytes(column, first, end, std::min(bytes, input_bytes + 1)).first);
          growth.Add(bytes);
          continue;
        }
        if ((column.children && !HasTextEntries(column)) || !column.offsets.size()) continue;
        growth.Add(StringOffset(column, column.offset + end) - StringOffset(column, column.offset + first));
      }
      for (const auto* value : nested_values) {
        WorkingBound encoded(input_bytes + 1);
        // Give an unbounded computed value one row without evaluating it before its filter.
        if (!BoundEncodedWinner(encoded, *value, columns, first, end - first)) return 1;
        // A growing value can briefly hold its old buffer and a double-sized replacement.
        growth.Add(count, sizeof(std::pmr::string) + 1);
        growth.Add(encoded.bytes(), 3);
      }
      const bool fits = growth.bytes() <= input_bytes;
      if (fits || count == 1) {
        if (!fits) oversized_input.store(true, std::memory_order_relaxed);
        // An oversized single key must still have the budget to itself at flush.
        // Only scan individual row lengths when the whole morsel exceeds the
        // length that a key may have.
        if (long_key_bytes && !oversized_keys.load(std::memory_order_relaxed)) {
          if (!fits) {
            oversized_keys.store(true, std::memory_order_relaxed);
          } else if (growth.bytes() > long_key_bytes && std::ranges::any_of(columns, [&](const auto& column) {
                return (Dictionary(column) || ((!column.children || HasTextEntries(column)) && column.offsets.size())) &&
                    LongestString(column, first, end) > long_key_bytes;
              })) {
            oversized_keys.store(true, std::memory_order_relaxed);
          }
        }
        const bool too_long = flush_first_out
            ? oversized_input.load(std::memory_order_relaxed)
            : oversized_keys.load(std::memory_order_relaxed);
        if (large && too_long) {
          if (flush_first_out) *flush_first_out = true;
          else flush_first = true;
          return 0;
        }
        break;
      }
      count = (count + 1) / 2;
    }
    return count;
  }

  // IEEE additions cannot be regrouped at flush boundaries. Once the first
  // partial has been written, give each input row a private ordinal key so
  // the ordinary kernels produce one unrounded contribution per row. Omit
  // that key from the record and replay the contributions in frame order.
  // `input` is the plan that accumulates rows. It is `plan` except where the
  // plan has distinct aggregates: those read no rows, so a float among their
  // operands asks for nothing here, and the kernels skip them in `input`.
  void PrepareFloatingRows(const BoundPlan& plan, const BoundPlan& input, const std::shared_ptr<QueryBudget>& budget) {
    if (float_rows || !std::ranges::any_of(input.values, [](const auto& expr) {
          return (expr->op == Op::Sum || expr->op == Op::Avg) && expr->left->type.is_floating();
        })) return;
    float_rows.emplace(plan);
    auto ordinal = std::make_shared<BoundExpr>();
    ordinal->op = Op::Column;
    ordinal->type = Type::Int32;
    ordinal->column = input_columns;
    if (&input != &plan) {
      float_rows_input.emplace(input);
      float_rows_input->keys.push_back(ordinal);
    }
    float_rows->keys.emplace_back(std::move(ordinal));
    auto buffer = MutableBuffer::Allocate(budget, input_rows * sizeof(int32_t));
    std::iota(reinterpret_cast<int32_t*>(buffer.data()),
              reinterpret_cast<int32_t*>(buffer.data()) + input_rows, 0);
    ordinals = std::move(buffer).Freeze();
  }

  void AccumulateFloatingRows(GroupState& group, KernelScratch& scratch, std::span<const Column> columns,
                              uint64_t begin, uint64_t count, Selection selection, bool* mutated = nullptr) {
    std::pmr::vector<Column> input(columns.begin(), columns.end(), scratch.slots.get_allocator().resource());
    for (auto& column : input) column.offset += begin;
    input.push_back({ordinals, {}});
    scratch.place += begin;
    AccumulateGroups(scratch, float_rows_input ? *float_rows_input : group.plan, input, 0, count, selection, group,
                     mutated);
    scratch.place -= begin;  // Rows that did not fit into the budget come with the same batch.
  }

  void Push(Files& files, unsigned level) { PushTo(files, runs, level); }
  static void PushTo(Files& files, std::pmr::vector<Run>& dest, unsigned level) {
    for (auto& file : files) {
      if (file) dest.push_back({std::move(*file), level});
      file.reset();
    }
  }

  // Lets go of the frame. Another thread begins to write at once and needs memory for that. The caller must not hold what is
  // written already, or it depends on the threads whether the memory is enough.
  void Write(QueryState& query, const std::shared_ptr<QueryBudget>& budget, Files& files,
             std::optional<Batch>& frame, unsigned level, BudgetResource* resource, size_t context = 0) {
    if (!frame->num_rows()) return;
    if (context) ParallelSpillFrames().fetch_add(1, std::memory_order_relaxed);
    std::pmr::vector<std::pair<size_t, Batch>> parts(resource);
    GroupState::Buckets buckets(files.size(), resource);
    GroupState::PartitionPartials(*frame, level, buckets);
    const auto part = [this, budget](const Batch& all, std::span<const uint32_t> rows) {
      if (rows.size() == all.num_rows()) return all;
      const auto column = GatherColumn(budget, frame_schema.fields[0], Columns(all)[0], rows);
      return MakeSinkBatch(budget, frame_schema, rows.size(), {&column, 1});
    };
    try {
      for (size_t p = 0; p < files.size(); ++p) if (!buckets[p].empty()) parts.emplace_back(p, part(*frame, buckets[p]));
    } catch (const EngineError& error) {
      if (error.code() != ErrorCode::ResourceLimit) throw;
      // All parts of a small frame take several times as much as the frame, since each has a header. So they are made where they are
      // written, one after the other.
      std::pmr::vector<std::pair<size_t, Batch>>(resource).swap(parts);
      query.StartIO(context, [this, &files, budget, part, all = std::move(*frame), buckets = std::move(buckets)] {
        for (size_t p = 0; p < files.size(); ++p) if (!buckets[p].empty()) WritePart(files, p, part(all, buckets[p]), budget);
      });
      frame.reset();
      return;
    }
    GroupState::Buckets(resource).swap(buckets);
    frame.reset();
    WriteParts(query, budget, files, context, std::move(parts));
  }

  // The same for several frames, last first, so that the parts of a partition become one frame. False if there is no memory
  // for that; then nothing has happened.
  bool WriteTogether(QueryState& query, const std::shared_ptr<QueryBudget>& budget, Files& files,
                     std::pmr::vector<Batch>& from, unsigned level, BudgetResource* resource) {
    std::pmr::vector<std::pair<size_t, Batch>> parts(resource);
    try {
      std::pmr::vector<GroupState::Buckets> buckets(resource);
      for (const auto& frame : from) {
        buckets.emplace_back(files.size());
        GroupState::PartitionPartials(frame, level, buckets.back());
      }
      std::pmr::vector<std::pair<const Column*, uint32_t>> rows(resource);
      for (size_t p = 0; p < files.size(); ++p) {
        rows.clear();
        for (size_t f = from.size(); f-- > 0;)
          for (const auto row : buckets[f][p]) rows.emplace_back(&Columns(from[f])[0], row);
        if (rows.empty()) continue;
        const auto column = MakeStrings(budget, rows.size(), frame_schema.fields[0].type.offset_width(),
                                        [&](size_t i) { return StringAt(*rows[i].first, rows[i].second); });
        parts.emplace_back(p, MakeSinkBatch(budget, frame_schema, rows.size(), {&column, 1}));
      }
    } catch (const EngineError& error) {
      if (error.code() != ErrorCode::ResourceLimit) throw;
      return false;
    }
    from.clear();
    WriteParts(query, budget, files, 0, std::move(parts));
    return true;
  }

  void WriteParts(QueryState& query, const std::shared_ptr<QueryBudget>& budget, Files& files,
                  size_t context, std::pmr::vector<std::pair<size_t, Batch>> parts) {
    query.StartIO(context, [this, &files, budget, context, parts = std::move(parts)] {
      const size_t n = parts.size();
      const size_t start = n ? context % n : 0;
      for (size_t i = 0; i < n; ++i) {
        const auto& [p, frame] = parts[(start + i) % n];
        WritePart(files, p, frame, budget);
      }
    });
  }

  void WritePart(Files& files, size_t p, const Batch& frame, const std::shared_ptr<QueryBudget>& budget) {
    std::lock_guard guard(file_locks[p % file_locks.size()]);
    if (!files[p]) files[p].emplace(budget->state()->ledger);
    SpillWriter::Write(*files[p], frame, budget);
  }

  Phase phase = Phase::Input;
  const Schema& frame_schema;
  GroupMemory memory;
  std::pmr::deque<GroupMemory> context_memory;
  Files partitions;
  std::pmr::vector<Run> runs;
  std::pmr::vector<NumericPartitions> numeric;
  // How many rows wait there, and what one of their frames takes. See NumericMemoryPressure, which leaves `kept_free` bytes.
  uint64_t numeric_rows = 0, numeric_frame_bytes = 0, kept_free = 0;
  // What each context can add with its next batch, to these frames or to its groups beside the sets of distinct aggregates.
  std::pmr::vector<uint64_t> next_growth;
  uint64_t GrowthToCome() const {
    uint64_t total = 0;
    for (const auto bytes : next_growth) {
      if (bytes >= UINT64_MAX - total) return UINT64_MAX;
      total += bytes;
    }
    return total;
  }
  // What the values that each context has collected can add with its next batch. See CollectedMemoryPressure.
  std::pmr::vector<std::optional<GroupState::CollectedRoom>> collected;
  std::pmr::vector<Files> distinct_files;
  std::pmr::vector<std::pmr::vector<Run>> distinct_runs;
  size_t distinct_flush_op = 0;
  size_t distinct_replay_op = 0;
  std::optional<DistinctTable> distinct_table;
  // A replayed set's reductions by group, and the groups of it that are being written out
  // as partials. A group's partial has a slot for every aggregate of the plan, so the
  // groups are taken `distinct_summary_step` at a time: that many fit the budget.
  DistinctReducer distinct_reducer;
  size_t distinct_summary_next = 0, distinct_summary_step = 0;
  std::optional<GroupContext> distinct_summary_group;
  size_t distinct_summary_pos = 0;
  // The runs remain intact until the entire window fits in memory.
  std::pmr::vector<Replay> replays;
  size_t completed_replays = 0, publish_replay = 0;
  size_t max_replay_width = 0, replay_expansion = 6;
  bool replay_limited = false;
  bool publish_refused = false;  // A slice found no memory, and nothing was left to give any back.
  std::pmr::vector<Tail> tails;
  std::pmr::vector<std::optional<PendingWork>> pending_work;
  size_t pending_work_count = 0;
  size_t active_mergers = 0, active_publishers = 0;
  bool merge_aborted = false, flush_slices = false;
  std::pmr::vector<size_t> flush_offsets;
  std::array<std::mutex, max_fanout> file_locks;
  size_t flushed_sources = 0;
  bool parallel_flush = false;
  // For Pipeline::ChooseSpillFiles, which is called once: the rows that each context has grouped, and how many groups that
  // gave in all of them, or in the one that made the partitions.
  bool files_chosen = false;
  size_t usual_files = 0;  // If there are more now.
  struct Sample {
    uint64_t groups = 0, rows = 0, key_text = 0;
    double context_rows = 0;  // How many of the rows one context has, see ChooseSpillFiles.
    double slot_bytes = 0;
  } sample;
  std::pmr::vector<uint64_t> grouped_rows;
  // Sets oversized_keys if a key is longer. Zero does not look.
  uint64_t long_key_bytes = 0;
  // Worst-case per-context scan read/decode bytes from LargestReadBytes().
  uint64_t scan_read_bytes = 0;
  std::atomic<bool> oversized_keys{false};
  // Set if any single row's raw texts exceeded input_bytes (so next-morsel text growth is unbounded).
  std::atomic<bool> oversized_input{false};
  // Set once per-context input tables grow past GroupMemoryPressure()'s conservative share.
  std::atomic<bool> beyond_share{false};
  // Set by BoundRows for the only context, which clears it before it goes on.
  bool flush_first = false;
  // The bitmap of a context, or its sums of keys in order, if there is no memory to make a hash table of them. They go to disk
  // as they are.
  std::pmr::vector<std::shared_ptr<GroupState>> put_aside;
  // For each context that turns these into a hash table now, the most that it takes. If there is no memory for all of
  // them, one goes after the other: it holds `expansions` alone.
  std::pmr::vector<std::atomic<uint64_t>> expanding;
  std::shared_mutex expansions;
  std::pmr::vector<const BoundExpr*> nested_values;
  const uint64_t input_bytes;
  // A replay read fetches consecutive frames up to this many file bytes, so
  // the CPU and I/O threads trade places once per read, not once per frame.
  // Small budgets write frames of a few KiB; the frames held between reads
  // stay within a quarter of one morsel's input bound. A read stores its
  // frames last first: taking one from the back releases it.
  const uint64_t read_bytes;
  std::optional<BoundPlan> float_rows, float_rows_input;
  Buffer ordinals;
  size_t input_columns = 0;
  SpillReader reader;
  std::pmr::vector<Batch> frames;
  // Frames read ahead share the budget with the merge. A partition whose
  // merge runs short of memory beside them starts again with one frame per
  // read, as it was replayed before; only that replay may split it or fail.
  bool one_frame = false;
  size_t source = 0, position = 0;
  size_t input_rows = 32768;
  bool coordinating = false, spilled = false, splitting = false;
};

// DISTINCT(a, b, ...) followed by GROUP BY(a, ...) COUNT(*) or COUNT(b) can count
// the tuples of a partition once they are distinct. The next stage then adds up
// a few counts in place of every tuple. So one prefix can spread over several
// partitions. If none does, which is the usual case, the next stage has nothing
// left to do: see OutputState::keys_once and RadixGroupState::DivideByPrefix.
// Null is a key in both stages; two null suffixes still represent just one
// distinct tuple, which COUNT(b) leaves out.
bool CanCountPrefixes(const BoundPlan& distinct, const BoundPlan& count) {
  if (!distinct.aggregate || !distinct.values.empty() || distinct.row_limit || distinct.single_row ||
      !count.aggregate || !count.predicates.empty() || count.keys.empty() ||
      count.keys.size() >= distinct.keys.size() || count.values.size() != 1 ||
      count.row_limit || count.single_row) return false;
  const auto& value = *count.values[0];
  if (value.op != Op::CountRows && !(value.op == Op::Count && value.left->op == Op::Column &&
                                     value.left->column >= count.keys.size())) return false;
  for (size_t i = 0; i < count.keys.size(); ++i)
    if (count.keys[i]->op != Op::Column || count.keys[i]->column != i) return false;
  return true;
}

// The stage after such a count.
std::shared_ptr<const BoundPlan> SumPrefixCounts(const BoundPlan& count) {
  auto plan = std::make_shared<BoundPlan>();
  plan->schema = count.schema;
  plan->keys = count.keys;
  plan->aggregate = true;
  auto sum = std::make_shared<BoundExpr>(*count.values[0]);
  sum->op = Op::Sum;
  sum->left = std::make_shared<BoundExpr>(BoundExpr{Op::Column, Type::Int64, false, count.keys.size()});
  plan->values.push_back(std::move(sum));
  return plan;
}

// After input settles each context distributes its dense group IDs. A single
// context then owns each destination table. Both phases yield every 32K IDs.
struct ParallelGroupMerge {
  struct Source {
    Source(std::pmr::memory_resource* resource, size_t partitions)
        : buckets(partitions, resource) {}
    GroupState::Buckets buckets;
    size_t offset = 0;
    bool done = false;
  };
  struct Cursor { size_t source = 0, offset = 0; };
  ParallelGroupMerge(std::pmr::memory_resource* resource, const BoundPlan& plan,
                     size_t inputs, size_t partitions, const BoundPlan* prefix, size_t packed_limit = 32768)
      : sources(resource), targets(partitions, resource), cursors(partitions, resource),
        counts(resource), heavy(resource), next_partition(inputs, resource), packed_limit(packed_limit) {
    std::iota(next_partition.begin(), next_partition.end(), size_t{0});
    sources.reserve(inputs);
    for (size_t i = 0; i < inputs; ++i) sources.emplace_back(resource, partitions);
    if (prefix) counts.reserve(partitions);
    for (auto& target : targets) {
      target.Init(resource, plan);
      if (prefix) counts.emplace_back(resource, *prefix, &*target.key_storage);
    }
  }

  // A small partition can deduplicate its full tuples in one bounded sort.
  bool TryCountPacked(size_t partition, const std::pmr::vector<GroupContext>& groups, size_t limit) {
    auto& target = *targets[partition].state;
    if (target.plan.keys.size() > 4) return false;
    size_t rows = 0;
    for (const auto& source : sources) rows += source.buckets[partition].size();
    if (rows > limit) return false;
    std::pmr::vector<uint64_t> tuples(sources.get_allocator().resource());
    tuples.reserve(rows);
    for (size_t i = 0; i < groups.size(); ++i) {
      if (!target.PackDistinct(*groups[i].state, sources[i].buckets[partition], tuples)) return false;
    }
    counts[partition].CountPackedPrefixes(tuples, target.plan.keys.size());
    return true;
  }

  void Merge(size_t partition, const std::pmr::vector<GroupContext>& groups) {
    auto& cursor = cursors[partition];
    auto& target = *targets[partition].state;
    size_t remaining = 32768;
    if (!counts.empty() && cursor.source == 0 && cursor.offset == 0 &&
        TryCountPacked(partition, groups, packed_limit)) cursor.source = groups.size();
    while (remaining && cursor.source < groups.size()) {
      const auto& rows = sources[cursor.source].buckets[partition];
      const auto count = std::min(remaining, rows.size() - cursor.offset);
      const auto first_new = target.size();
      target.Merge(*groups[cursor.source].state, 0, count,
                   std::span(rows).subspan(cursor.offset, count));
      if (!counts.empty()) {
        auto& subtotal = counts[partition];
        subtotal.CountPrefixes(target, first_new, target.size());
      }
      remaining -= count;
      cursor.offset += count;
      if (cursor.offset == rows.size()) {
        cursor.offset = 0;
        ++cursor.source;
      }
    }
    if (cursor.source == groups.size()) {
      if (!counts.empty()) {
        // Both states use this partition's arena. Keep the same intern IDs and
        // the storage their views point into through final publication.
        auto& subtotal = counts[partition];
        subtotal.strings = std::move(target.strings);
        targets[partition].state.emplace(std::move(subtotal));
      }
      targets[partition].state->DropLookup();
    }
  }
  std::pmr::vector<Source> sources;
  std::pmr::vector<GroupContext> targets;
  std::pmr::vector<Cursor> cursors;
  std::pmr::vector<GroupState> counts;
  // Hashes of the prefixes that would overfill a partition, in order.
  std::pmr::vector<uint32_t> heavy;
  std::pmr::vector<size_t> next_partition;
  size_t packed_limit;
  size_t sources_done = 0, targets_done = 0;
};

// Whether an aggregate keeps one of several rows with equal keys by its place in the input. See collected.h.
bool KeepsRowByPlace(const BoundPlan& plan) {
  if (plan.host_groups) return KeepsRowByPlace(plan.host_groups->groups);
  return plan.aggregate && std::ranges::any_of(plan.values, [](const auto& value) {
    return (value->op == Op::KeepNumber || value->op == Op::KeepFirst) && value->left->type.fields().size() > 2;
  });
}

// Whether the output is the input, with each column as it is. Then Project() checks all of its rows, on all threads, and
// nothing reads them before.
bool PassesAllOn(const BoundPlan& plan, const Schema& input) {
  if (!PassesOn(plan)) return false;
  std::vector<bool> passed(input.fields.size());
  for (const auto& value : plan.values) passed[value->column] = true;
  return std::ranges::all_of(passed, std::identity());
}

bool AllSampledGroupsOverlap(const ScanPlan& scan, size_t column, const RuntimeFilter& filter) {
  std::array<int64_t, 32> bounds;
  const auto n = scan.SampleKeyBounds(column, bounds);
  if (!n || n % 2) return false;
  for (size_t i = 0; i < n; i += 2)
    if (bounds[i] > filter.high || bounds[i + 1] < filter.low) return false;
  return true;
}

// A limit without an order takes any `rows` complete groups. The first `keys`
// keys tell its groups apart; a grouping that feeds another one can have more.
struct GroupPage {
  uint64_t rows;
  uint32_t keys;
  // A group is complete once it exists: there is nothing to aggregate.
  bool complete;
};
// Only the prefixes with the most tuples are wanted: `limit` is for the plan of GroupOutput::prefix.
struct PrefixTopK { GroupTopK limit; };
// A post-group filter, a direct TopK and a page are mutually exclusive. Keep
// their storage shared so unrelated pipelines still fit small grants.
using GroupPruning = std::variant<std::monostate, SumFilter, GroupTopK, GroupPage, PrefixTopK>;
struct GroupOutput {
  std::shared_ptr<const BoundPlan> prefix;
  GroupPruning pruning;
};
// Set by a step that did not wake the others, because nothing that they can wait for has changed. The loop over the stages takes
// it, see MakePipeline. And see OweWake().
thread_local bool owes_wake = false;
// Set by a step that waits and has rows that nobody else can take on. Then the context does not rest, see QueryState::WakeBusy.
thread_local bool has_own_rows = false;

// The text columns of which `plan` can do with the numbers of dictionary entries, if it reads rows with so many `columns`. Its conditions
// get the same columns, so they have to do with the numbers, too. `accepted` is OutputState::accepts_coded_text.
static std::vector<size_t> TextsAsNumbers(const BoundPlan& plan, size_t columns, uint64_t accepted = 0) {
  ScanProjection texts{};
  texts.outputs.resize(columns);
  std::iota(texts.outputs.begin(), texts.outputs.end(), size_t{0});
  texts.accepts_coded_text = accepted;
  ProjectCodedText(plan, texts, true);
  ProjectCounts(plan, texts);  // These look only for NULL, and that is beside the numbers and beside the text.
  for (const auto c : texts.counted) std::erase(texts.coded_text, c);
  for (const auto& predicate : plan.predicates)
    if (!WorksOnDictionary(*predicate)) VisitColumnRefs(*predicate, [&](size_t c) { std::erase(texts.coded_text, c); });
  return std::move(texts.coded_text);
}

class Pipeline final : public std::enable_shared_from_this<Pipeline>, public ScanOwner {
 public:
  // The rebound allocate_shared object must fit this checked envelope.
  static constexpr std::size_t AllocationBytes() { return 2 * sizeof(Pipeline); }
  static uint64_t InitialWorkingBytes(const Input& input, const BoundPlan& plan,
      const ScanProjection& projection, std::size_t contexts, uint64_t limit) {
    if (!input.scan || !plan.aggregate || !plan.keys.empty() || DistinctState::HasDistinct(plan)) return limit;
    WorkingBound total(limit);
    total.Add(detail::ReductionWorkingBytes(plan,
        input.scan->ReductionWorkingBytes(projection, contexts, limit), contexts, limit));
    total.Add(AllocationBytes());
    total.Add(contexts, sizeof(ExecutionContext) + sizeof(Local));
    total.Add(OrderedBatches::StorageBytes(contexts, limit));
    return total.bytes();
  }

  Pipeline(std::shared_ptr<BudgetResource> resource, std::shared_ptr<QueryBudget> budget,
      std::shared_ptr<Input> input, std::shared_ptr<const BoundPlan> plan,
      std::shared_ptr<OutputState> output, bool collect, std::size_t contexts,
      ScanProjection& projection, const std::shared_ptr<JoinFilters>& filters, const GroupOutput& group_output,
      std::optional<Table> replay)
      : resource_(std::move(resource)), budget_(std::move(budget)), input_(std::move(input)),
        plan_(DistinctState::HasDistinct(*plan) ? DistinctStoragePlan(plan) : plan),
        output_(std::move(output)), collect_(collect), rows_stay_(collect || output_->rows_stay), pruning_(group_output.pruning),
        prefix_(group_output.prefix), contexts_(contexts),
        locals_(resource_.get()), groups_(plan_->keys.empty() ? 0 : contexts, resource_.get()),
        join_filters_(filters), runtime_filters_(resource_.get()), key_worth_(resource_.get()), payload_filters_(resource_.get()),
        filtered_(input_->scan &&
                  (projection.filtering || !plan_->predicates.empty() || filters || input_->scan->IsPositionFetch() ||
                   input_->scan->HidesRows())),
        few_wait_(filtered_ && (output_->internal_sink || collect_ || budget_->state()->limit / contexts >= (4u << 20))),
        scan_ahead_(contexts > 1 && input_->scan && !plan_->aggregate && !plan_->row_limit && output_->ordered_output &&
                    (HasPlenty(contexts, budget_->state()->limit) || RowsCanWait() || few_wait_)),
        direct_unordered_((contexts > 1 || projection.cutoff) && input_->scan && !plan_->aggregate && !collect_ &&
                          !plan_->row_limit && !output_->ordered_output && output_->internal_sink),
        ordered_(contexts, !scan_ahead_ ? 1 : few_wait_ || HasPlenty(contexts, budget_->state()->limit) ? kScanAhead : 2, resource_.get(), output_->ordered_output || plan_->row_limit.has_value()),
        collected_resource_(std::make_shared<BudgetResource>(budget_)),
        collected_(collected_resource_.get()), replay_(std::move(replay)), replay_places_(resource_.get()) {
    if (replay_ && KeepsRowByPlace(*plan_)) {
      uint64_t rows = 0;
      for (const auto& batch : replay_->batches()) {
        replay_places_.push_back(rows);
        rows += batch.num_rows();
      }
    }
    locals_.reserve(contexts);
    has_decimal_sums_ = plan_->aggregate && std::any_of(plan_->values.begin(), plan_->values.end(),
        [](const auto& value) { return WideAggregate(*value); });
    const auto rows = input_->table ? std::optional<uint64_t>(input_->table->num_rows())
        : input_->scan ? input_->scan->EstimatedRows() : input_->estimated_rows;
    input_rows_known_ = rows.has_value();
    passes_on_ = PassesAllOn(*plan_, input_->schema);
    if (rows) input_rows_ = *rows;
    if (input_->table) {
      needed_columns_.resize(input_->schema.fields.size());
      for (const auto* list : {&plan->keys, &plan->values, &plan->predicates})
        for (const auto& e : *list) VisitColumnRefs(*e, [&](size_t c) { needed_columns_[c] = Needed::AsText; });
      // A new table can refer to all rows of this one as they are.
      const bool refers = output_->stored && plan->predicates.empty() && !plan->aggregate;
      for (const auto c : TextsAsNumbers(*plan, needed_columns_.size(), output_->accepts_coded_text)) needed_columns_[c] = refers ? Needed::AsStored : Needed::AsNumbers;
      const auto has_numbers = [&](Needed needed) {
        return std::ranges::any_of(input_->table->batches(), [&](const Batch& batch) {
          const auto columns = Columns(batch);
          return std::ranges::any_of(std::views::iota(size_t{0}, columns.size()), [&](size_t c) { return needed_columns_[c] == needed && TextEntriesOf(columns[c]); });
        });
      };
      reads_numbers_ = has_numbers(Needed::AsNumbers);
      // A joined batch has the texts alone. The numbers save more than that.
      if (HandsOn() && !reads_numbers_ && !has_numbers(Needed::AsStored)) ChooseJoins();
    }
    if (input_->source && !input_->source_replay && !filters && plan->aggregate)
      for (const auto c : TextsAsNumbers(*plan, input_->schema.fields.size())) source_keys_.push_back({c});
    has_distinct_ = DistinctState::HasDistinct(*plan);
    if (has_distinct_) {
      distinct_plan_ = std::allocate_shared<DistinctPlan>(ResourceAllocator<DistinctPlan>(resource_));
      distinct_plan_->operands = DistinctOperands(*plan, *plan_);
      distinct_plan_->input = std::move(plan);
    }
    if (!groups_.empty()) partition_limit_ = PartitionLimit(groups_.size());
    // With little memory the limit is low already. Tests that set it want no other reason for partitions.
    if (contexts > 1 && groups_.size() == contexts && input_rows_known_ && input_rows_ / contexts >= GroupCensus::kFewestContextRows &&
        !has_distinct_ && partition_limit_ > RadixGroupState::kTightActivateGroups &&
        !PartitionedGroupingActivationGroups().load(std::memory_order_relaxed))
      census_.emplace(resource_.get(), RadixGroupState::UsualLimit(contexts), partition_limit_);
    repeated_ = RepeatedParts::Find(InputPlan());
    for (std::size_t i = 0; i < contexts; ++i) locals_.emplace_back(resource_.get());
    if ((!groups_.empty() || has_distinct_) && budget_->state()->ledger->spill) {
      spill_ = std::allocate_shared<GroupSpill>(ResourceAllocator<GroupSpill>(resource_), resource_.get(), contexts,
                                                budget_->state()->limit, InputPlan(),
                                                distinct_plan_ ? distinct_plan_->operands.size() : 0);
      moment_bytes_per_group_ = sizeof(Moments) * std::ranges::count_if(plan_->values, [](const auto& e) { return IsVariance(e->op); });
      has_variable_groups_ = std::ranges::any_of(plan_->keys, [](const auto& expr) {
        return InternedGroupKey(expr->type);
      }) || std::ranges::any_of(plan_->values, [](const auto& expr) {
        return expr->type.has_byte_offsets() || expr->type.is_nested();
      }) || (distinct_plan_ && std::ranges::any_of(distinct_plan_->operands, [](const auto& operand) {
        return InternedGroupKey(operand.expr->type);
      }));
      // Without texts, only the values that a quantile or a list of numbers keeps have a size of their own, and that is known.
      collects_numbers_ = !has_distinct_ &&
          std::ranges::none_of(plan_->keys, [](const auto& e) { return InternedGroupKey(e->type); }) &&
          std::ranges::any_of(plan_->values, [](const auto& e) { return e->op == Op::Collect; }) &&
          std::ranges::all_of(plan_->values, [](const auto& e) {
            return e->op == Op::Collect ? MostCollected(e->left->type).has_value() : !e->type.has_byte_offsets() && !e->type.is_nested();
          });
      // Preserve frame order for floating-point partials and leave room
      // for every concurrent frame, partition copy and writer buffer.
      const auto per_context = budget_->state()->limit / contexts;
      if (!has_distinct_ && has_variable_groups_ && contexts > 1 &&
          std::ranges::all_of(plan_->keys, [](const auto& e) {
            return !InternedGroupKey(e->type) || e->op == Op::Column;
          }) &&
          std::ranges::all_of(plan_->values, [](const auto& e) {
            return !e->type.has_byte_offsets() && !e->type.is_nested();
          })) {
        // Even repeated copies of a direct key fit inside a small part of a flush frame.
        spill_->long_key_bytes = LongestText();
      }
      BindLargeTable(projection);
      spill_->parallel_flush = !has_distinct_ && contexts > 1 && (!has_variable_groups_ || spill_->long_key_bytes) &&
          per_context >= (4u << 20) &&
          std::ranges::none_of(plan_->values, [](const auto& expr) {
            return expr->left && expr->left->type.is_floating();
          });
      // Smaller disk partitions can be reduced concurrently within the budget.
      // Correspondingly larger flush frames amortize each per-bucket header.
      if (spill_->parallel_flush && per_context >= (128u << 20)) {
#if defined(__linux__)
        spill_->partitions.resize(contexts >= 32 ? GroupSpill::max_fanout : 64);
#else
        spill_->partitions.resize(64);
#endif
      }
      spill_->input_columns = input_->scan ? projection.outputs.size() : input_->schema.fields.size();
      // Bound concurrent group growth between opportunities to flush.
      const size_t row_bytes = 64 + 32 * plan_->keys.size() + 128 * plan_->values.size();
      spill_->input_rows = std::clamp<size_t>(budget_->state()->limit / contexts / 8 / row_bytes, 1, 32768);
      const auto scan_pages = input_->scan
          ? input_->scan->LargestReadBytes(projection, budget_->state()->limit)
          : std::optional<uint64_t>(0);
      spill_->scan_read_bytes = scan_pages.value_or(0);
      const auto builds_variable = [](const auto& self, const BoundExpr& e,
                                      std::unordered_set<const BoundExpr*>& seen) -> bool {
        CheckStack();
        if (e.op != Op::Column && e.op != Op::Literal &&
            (OwnsStringBytes(e.op) || e.type.has_byte_offsets() || e.type.is_nested() || e.op >= Op::StructPack))
          return true;
        const auto part = [&](const auto& operand) {
          return operand && (operand.use_count() == 1 || seen.insert(operand.get()).second) &&
                 self(self, *operand, seen);
        };
        return part(e.left) || part(e.right) || part(e.otherwise) ||
               std::ranges::any_of(e.fields, part) || std::ranges::any_of(e.part_casts, part);
      };
      const auto simple_expr = [&](const auto& e) {
        std::unordered_set<const BoundExpr*> seen;
        return !builds_variable(builds_variable, *e, seen);
      };
      bounded_input_groups_ = has_variable_groups_ && !has_distinct_ && !prefix_ && groups_.size() > 1 &&
          scan_pages.has_value() &&
          std::ranges::all_of(plan_->keys, [](const auto& e) {
            return !InternedGroupKey(e->type) || !e->type.has_byte_offsets() || e->op == Op::Column;
          }) &&
          std::ranges::none_of(plan_->values, [](const auto& e) {
            return StoresBytes(e->op) || e->type.has_byte_offsets() || e->type.is_nested();
          }) &&
          std::ranges::all_of(plan_->keys, simple_expr) &&
          std::ranges::all_of(plan_->values, simple_expr) &&
          std::ranges::all_of(plan_->predicates, simple_expr);
    }
    for (size_t i = 0; i < groups_.size(); ++i) {
      std::pmr::memory_resource* table_memory = spill_
          ? static_cast<std::pmr::memory_resource*>(&spill_->context_memory[i])
          : resource_.get();
      groups_[i].Init(table_memory, *plan_);
      if (spill_ && bounded_input_groups_) spill_->next_growth[i] = OwnTableGrowth(i);
    }
    BeginWithFewTables();
    if (has_distinct_) {
      std::pmr::memory_resource* table_memory = resource_.get();
      if (spill_) table_memory = &spill_->memory;
      distinct_ = std::allocate_shared<DistinctState>(
          ResourceAllocator<DistinctState>(resource_), table_memory, budget_, InputPlan(),
          distinct_plan_->operands, contexts, input_rows_);
      const auto& value = *distinct_plan_->operands.front().expr;
      sets_have_groups_ = distinct_->KnowsGroups() && (value.op == Op::Column || !value.nullable) &&
          std::ranges::all_of(InputPlan().values, [](const auto& e) { return IsDistinctAggregate(e->op); });
      // Texts within groups, texts that are computed and wide decimals stay below a share of the memory, as nobody adds up what they take.
      // So do all texts with little memory. What a few long ones take would then often be more than what is free.
      const bool texts = has_variable_groups_ && plan_->keys.empty() && distinct_->SaysTextGrowth() && budget_->state()->limit / contexts >= (16u << 20) &&
          std::ranges::none_of(plan_->values, [](const auto& e) { return StoresBytes(e->op) || e->type.has_byte_offsets() || e->type.is_nested(); });
      if (spill_ && contexts > 1 && (texts || (!has_variable_groups_ && GrowthIsKnown()))) distinct_->KeepFree(KeptFree());
      // Only a text that takes a slice of rows for itself can be longer than what they say.
      if (spill_ && texts) spill_->long_key_bytes = spill_->input_bytes;
    }
    // A state that appended groups can only be merged into new states. The
    // spill, prefix-count and filtered-range paths read a context's state as
    // one group per key, so they keep their lookups. So does a grouping that
    // stops its input once a state holds enough groups.
    if (!spill_ && !prefix_ && !SumPredicate() && !has_distinct_ && !(Page() && Page()->complete))
      for (auto& group : groups_) group.state->AllowAppending();
    for (const JoinFilters* group = filters.get(); group && !eof_; group = group->downstream.get()) {
      for (const auto& binding : group->keys) {
        if (!binding.filter) continue;  // The other side has too many rows for one.
        const auto& filter = *binding.filter;
        if (filter.empty()) { eof_ = true; break; }
        if (!input_->scan->NeedsRuntimeFilter(binding.source_column, filter)) continue;
        auto pos = std::ranges::find(projection.filters, binding.source_column);
        // A later join cannot force a payload read in a group rejected by
        // the first join. Apply its bitmap to hydrated survivors instead.
        if (group != filters.get() && !runtime_filters_.empty() && !filter.words().empty() &&
            pos == projection.filters.end()) {
          auto output = std::ranges::find(projection.outputs, binding.source_column);
          if (output != projection.outputs.end()) {
            payload_filters_.push_back({size_t(output - projection.outputs.begin()),
                                        *KeyLanes::Of(input_->schema.fields[binding.source_column].type), &filter});
          }
          continue;
        }
        // Keep a later join key in the payload when the earlier filter already
        // selects rows and the bounds would admit every sampled row group.
        if (!runtime_filters_.empty() && filter.words().empty() && pos == projection.filters.end() &&
            AllSampledGroupsOverlap(*input_->scan, binding.source_column, filter)) continue;
        projection.filtering = true;
        runtime_filters_.push_back({size_t(pos - projection.filters.begin()), &filter});
        key_worth_.push_back({group->trial_rows, group->worth});
        if (pos == projection.filters.end()) projection.filters.push_back(binding.source_column);
      }
    }
    if (direct_unordered_ && (projection.filtering || !plan_->predicates.empty() || !payload_filters_.empty()) && GathersRows())
      MakeGathered(contexts);
    const bool plenty = HasPlenty(contexts, budget_->state()->limit);
    if (scan_ahead_ && (plenty || RowsCanWait()) && !input_->scan->IsPositionFetch()) {
      ahead_ = std::make_unique<ReadAhead>();
      ahead_->max_bytes = MaxReadAhead(contexts, budget_->state()->limit);
      ahead_->counts_steps = !plenty;
      ahead_->end = RowsEnd();
      ahead_->rows = std::min(ahead_->max_rows, ReadAheadSettings().first_rows.load());
      // Behind a filter or a join, a limit needs an unknown number of rows. The lead does not grow for it.
      if ((output_->may_stop & OutputState::kLimit) && ahead_->end == UINT64_MAX) ahead_->max_rows = ahead_->rows;
      if (!output_->internal_sink && !collect_) {
        // Many batches can be complete when the turn of their row group comes. The caller need not wake
        // the contexts for each of them.
        std::lock_guard lock(output_->mutex);
        if (plenty) output_->max_buffered = 4;
      }
    }
    if (scan_ahead_ && filtered_ && ordered_.ordered() && output_->internal_sink && !collect_ &&
        !input_->scan->IsPositionFetch() && budget_->state()->limit / contexts >= (64u << 20) &&
        std::ranges::none_of(plan_->schema.fields, [](const auto& field) { return field.type.is_nested(); })) {
      held_ = std::make_unique<std::pmr::vector<Held>>(resource_.get());
      held_->reserve(contexts);
      for (std::size_t i = 0; i < contexts; ++i) held_->emplace_back(resource_.get());
    }
    // Too small a budget for the choice still has room to group and spill.
    const auto share = budget_->state()->limit / contexts;
    if (Page() && !Page()->complete && Page()->rows * GroupChoice::kGroupBytes <= share / 16 &&
        GroupChoice::kContextBytes <= share / 8) {
      const auto keys = std::span(plan_->keys).first(Page()->keys);
      choice_ = std::allocate_shared<GroupChoice>(ResourceAllocator<GroupChoice>(resource_), resource_.get(), keys,
                                                  Page()->rows, contexts);
      BindChoiceScan(projection);
    }
    if (plan_->row_limit == 0) eof_ = true;
    if (input_->scan && !eof_) {
      ProfileScope open(output_->scan_op);
      scan_columns_ = projection.filtering ? projection.filters.size() : projection.outputs.size();
      auto parts = projection;
      const bool host = input_->scan->ReadsHostFiles();
      // The application would have to read the dictionaries again for each part. And nobody knows how far a limit behind a
      // filter has to read, so more readers would only read more for nothing.
      const bool stops_early = filtered_ && (output_->may_stop & OutputState::kLimit);
      if (ahead_ && plenty && !stops_early && !host) parts.part_bytes = ahead_->max_bytes / contexts;
      parts.keeps_rows = rows_stay_;
      parts.batch_waits = !rows_stay_ && !plan_->aggregate && ordered_.ordered();
      parts.made_row_bytes = MadeRowBytes();
      parts.consumer_rows = output_->retained_rows / 2;
      parts.consumer_bytes = output_->sink_bytes;
      parts.hands_on = HandsOn();
      parts.kept_tables = output_->kept_tables;
      parts.end_row = RowsEnd();
      if (filtered_) parts.wanted_rows = FirstRows();
      for (const JoinTextKeys* join = output_->text_keys.get(); join; join = join->above.get())
        for (const auto& key : join->keys) if (key.condition) parts.hints.push_back(key.condition);
      scan_ = input_->scan->Open(budget_, parts, contexts, runtime_filters_);
      if ((output_->may_stop & OutputState::kCaller) && !plan_->aggregate && !plan_->single_row) scan_->CallerMayStop();
      // A limit directly above tells the scan how many rows it needs. Behind a join, nobody knows that.
      near_ = filtered_ && (output_->may_stop & OutputState::kLimit) && output_->ordered_output && !plan_->aggregate && !plan_->single_row;
      if (host) scan_->SetOwner(*this);
      if (output_->reader_counts) scan_->ShareCounts(output_->reader_counts);
      if (plan_->keys.size() == 1 && plan_->keys.front()->op == Op::Column) scan_key_ = projection.outputs[plan_->keys.front()->column];
      if (SumPredicate() && !projection.filtering && !filters && plan_->keys.front()->op == Op::Column) {
        const auto key = projection.outputs[plan_->keys.front()->column];
        const auto& value = *plan_->values.front()->left;
        prune_ranges_ = input_->scan->HasDisjointKeyInteriors(key) ||
            (value.op == Op::Column && value.type.id() == TypeId::Decimal128 && value.type.precision() <= 18 &&
             scan_->EnableKeyOrderCheck(key));
      }
      if (input_->scan->IsInMemory() && !groups_.empty() && !has_distinct_ && !Page() && !SumPredicate() &&
          RadixGroupState::Eligible(*plan_, groups_.size(), false) &&
          std::ranges::any_of(plan_->keys, [](const auto& k) {
            return k->op == Op::Column && k->type.has_byte_offsets();
          })) {
        dict_radix_ = std::make_unique<DictRadixInit>();
      }
    }
    decimal_product_ = has_distinct_ ? std::nullopt : BindDecimalProduct(*plan_);
    masked_reduction_ = !has_distinct_ && SupportsMaskedReduction(*plan_);
    FindLongTexts(projection);
    if (!eof_ && plan_->aggregate && groups_.empty() && std::ranges::any_of(plan_->values,
        [](const auto& value) { return value->op == Op::Collect; })) PrepareCollections();
    direct_scan_agg_ = scan_ && plan_->aggregate && groups_.empty() && contexts > 1 &&
                       !output_->joined && !plan_->row_limit && !Page() && !near_ && !ahead_ &&
                       runtime_filters_.empty() && payload_filters_.empty() &&
                       !spill_ && !has_distinct_ && !distinct_ && !replay_ &&
                       !choice_ && !held_ && !PassesGroups() && !KeepsRowByPlace(*plan_) &&
                       collections_.empty() && !eof_;
    if (direct_scan_agg_) direct_finished_ = std::make_unique<bool[]>(contexts_);
    direct_table_agg_ = input_->table && plan_->aggregate && groups_.empty() && contexts > 1 &&
                        !spill_ && !texts_ && !has_distinct_ && !distinct_ && !replay_ && !scan_ &&
                        !plan_->row_limit && !Page() && !choice_ &&
                        !PassesGroups() && !KeepsRowByPlace(*plan_) && collections_.empty() && !eof_;
    // A filter can leave a few rows of each batch of a table, as of each page of a file. See Gathered. Without one the rows only change
    // hands, and then the lock of this stage is a third of what the threads of a join with a small table wait for. But small batches are
    // joined first, which leaves few locks.
    direct_table_rows_ = input_->table && !plan_->aggregate && !collect_ && contexts > 1 && !plan_->row_limit &&
                         !plan_->ExtendsRows() && !plan_->emit_row_position && !output_->ordered_output && output_->internal_sink && !output_->cutoff &&
                         HandsOnTexts() && !replay_ && !spill_ && !eof_ && GathersRows() && (!plan_->predicates.empty() || !JoinsSeveral());
    if ((direct_table_agg_ || direct_table_rows_) && !SliceTable()) direct_table_agg_ = direct_table_rows_ = false;
    takes_rows_ = input_->channel && contexts > 1 && !plan_->row_limit && !spill_ && !texts_ && !replay_ && !eof_ &&
                  plan_->keys.empty() && plan_->distinct == BoundPlan::Distinct::None &&
                  (plan_->aggregate ? !has_distinct_ && !distinct_ && !PassesGroups() && !KeepsRowByPlace(*plan_) && collections_.empty()
                                    : !plan_->ExtendsRows() && !plan_->emit_row_position);
    if (direct_table_rows_) {
      MakeGathered(contexts);
      texts_.reset();  // They fit, see SliceTable.
    }
  }

#if defined(__APPLE__)
  uint64_t ReductionWorkingBytes() {
#else
  uint64_t ReductionWorkingBytes() const {
#endif
    const uint64_t limit = budget_->state()->limit;
    if (!scan_ || !plan_->aggregate || !plan_->keys.empty() || has_distinct_) return limit;
    const auto total = detail::ReductionWorkingBytes(*plan_, scan_->ReductionWorkingBytes(limit),
                                                   locals_.size(), limit);
#if defined(__APPLE__)
    bool fits = false;
    if (total < limit) {
      const auto& state = *budget_->state();
      std::lock_guard lock(state.ledger->mutex);
      fits = total < state.reservation - state.Used();
    }
    if (fits) scan_->EnableAdaptiveIO();
#endif
    return total;
  }

  void PrepareScratch(KernelScratch& scratch, const QueryState& query) const {
    scratch.query = &query;
    // Several steps replace the scratch by a new one.
    if (repeated_ && !scratch.reuse) KeptResults::Attach(scratch, *repeated_, resource_.get(), budget_->state(), locals_.size());
  }

  InvokeResult Invoke(QueryState& query, std::size_t index) {
    const auto result = spill_ ? InvokeInput<true>(query, index) : InvokeInput<false>(query, index);
    if (input_->poll_source && output_->input_stopped.load(std::memory_order_acquire)) {
      if (input_->source_replay) input_->source_replay->StopReader(*input_);
      else CancelPoll();
    }
    return result;
  }

  // Whether the steps before this one can add rows to the sums of their own context, or compute the columns of this step, without a lock.
  // See TakesRows.
  bool TakesRowsHere() const { return takes_rows_ && (plan_->aggregate || NextTakesRows()); }
  void TakeRows(QueryState& query, std::size_t index, const Batch& batch) {
    PrepareScratch(locals_[index].scratch, query);
    std::optional<ProfileScope> work_phase;
    if (output_->op) work_phase.emplace(output_->op);
    constexpr uint64_t kMost = 32768;
    for (uint64_t begin = 0; begin < batch.num_rows(); begin += kMost) {
      const auto count = std::min(kMost, batch.num_rows() - begin);
      if (plan_->aggregate) AddToSums(index, Columns(batch), begin, count);
      else GiveColumns(query, index, Columns(batch), begin, count);
    }
  }

  std::shared_ptr<const void> Keep() const override { return shared_from_this(); }
  // Nobody needs more rows of the scan. Interrupts what the application reads for it.
  void StopScan() noexcept { if (scan_) scan_->RequestCancel(); }
  void CancelPoll() noexcept {
    if (!input_->poll_source) return;
    std::shared_ptr<PollLease> lease;
    {
      std::lock_guard lock(mutex_);
      if (poll_) lease = std::exchange(poll_->lease, nullptr);
    }
    RetirePollLease(lease);
  }
  // After a step of this context. Its next step can go on with the rest of a batch, without a call of Next.
  void LeaveScan(std::size_t index) noexcept {
    if (scan_ && !(spill_ && spill_->tails[index].rows)) scan_->Leave(index);
  }
  // Whether this stage has ended its input itself, with rows left to read.
  bool enough() const { return enough_; }

 private:
  // A scan that can take a filter after it has opened reads the tested key
  // first, and the other columns only for the rows whose key passes.
  void BindChoiceScan(ScanProjection& projection) {
    const auto column = choice_->TestedColumn();
    if (!column || !input_->scan || eof_ || !runtime_filters_.empty() ||
        !std::ranges::all_of(plan_->predicates, [](const auto& e) { return IsNonThrowingScanExpr(*e, Overflow::MayHide); })) return;
    const auto source = projection.outputs[*column];
    // An output slot can hold the byte or character lengths of a string column.
    if (std::ranges::find(projection.byte_lengths, source) != projection.byte_lengths.end() ||
        std::ranges::find(projection.char_lengths, source) != projection.char_lengths.end())
      return;
    const auto bounds = input_->scan->LateFilterBounds(source);
    // The filter saves little if the column has not many more values than the
    // page has groups, and its rows are then read through a filter for nothing.
    if (!bounds || (uint64_t(bounds->second) - uint64_t(bounds->first)) / 16 < Page()->rows) return;
    const auto pos = std::ranges::find(projection.filters, source);
    choice_->BindScan(pos - projection.filters.begin());
    if (pos == projection.filters.end()) projection.filters.push_back(source);
    projection.filtering = true;
    runtime_filters_.push_back(choice_->ScanFilters().front());
  }

  ScanResult NextScanned(QueryState& query, std::size_t index, uint64_t max_rows, ScanWork& work) {
    if (texts_) {
      auto& taken = texts_->taken[index] = texts_->Next();
      const auto share = static_cast<double>(MakingShare());
      taken.most = share;
      work.room = share / (taken.factor * texts_->times);
      work.entry_room = share / (std::max(taken.factor, 1.0) * texts_->times);
      work.row_bytes = sizeof(int32_t) + texts_->row_bytes / texts_->times;
      work.text_bytes = 0;
      work.tested_rows = 0;
      work.cut = false;
      work.unseen_rows = max_rows;
      const auto each_row = taken.row_factor * texts_->row_bytes;
      while (max_rows > 1 && (!work.Fits(max_rows, 0) || each_row * static_cast<double>(max_rows) > share)) {
        max_rows = (max_rows + 1) / 2;
        work.cut = true;
      }
    }
    auto next = scan_->Next(query, index, max_rows, work);
    assert(next.status != ScanStatus::Ready || next.selection || next.columns.size() == scan_columns_);
    if (texts_ && work.tested_rows) {
      // The slices of a filter batch can have far fewer rows than the filter has built texts for.
      auto& local = locals_[index];
      local.filter_bytes = static_cast<double>(TakeMade(local.scratch, nullptr, true, true)) / static_cast<double>(work.tested_rows);
      if (next.status == ScanStatus::Skipped) NoteScanned(work, next.rows, index, local, nullptr);
    }
    return next;
  }

  // So many rows of the input are behind this context, before any filter and also if nothing of them is left. An estimate of
  // what the filter leaves over needs this number: a scan can hand on what passed without the rows between. Rows that the
  // scan hides do not belong to the input, and input_rows_ does not count them either. See ScanWork::count_hidden.
  void CountInput(std::size_t index, uint64_t rows, bool skipped = false) {
    if (distinct_) distinct_->CountInput(index, rows);
    if (census_) groups_[index].read_rows += rows;
    if (plan_->keys.empty()) return;
    if (skipped) skipped_input_.fetch_add(rows, std::memory_order_relaxed);
    else groups_[index].new_read += rows;
  }

  // From so many groups in a context on, the grouping makes partitions.
  size_t PartitionLimit(size_t contexts) const {
    const uint64_t memory = budget_->state()->limit;
    if (memory / contexts < (64ULL << 20)) return RadixGroupState::kTightActivateGroups;
    const auto usual = RadixGroupState::UsualLimit(contexts);
    if (!input_rows_known_) return usual;
    // More only if groups can repeat often enough.
    return std::clamp<uint64_t>(input_rows_ / contexts / GroupCensus::kFewestMeets, usual,
                                RadixGroupState::TableLimit(*plan_, contexts, LastCacheBytes(contexts), memory));
  }

  size_t GroupsForPartitions() const {
    const size_t set = PartitionedGroupingActivationGroups().load(std::memory_order_relaxed);
    return set ? set : partition_limit_;
  }

  // Groups whose keys came in order need no lookup, and no merge if the next context goes on where this one ends.
  static bool InOrder(const GroupState& groups) { return !groups.KeyRanges().empty() || !groups.OrderedKeys().empty(); }

  // Whether keys that each context meets in order are not in order over the whole input, as with several sorted files. Then the groups
  // of all contexts have to be merged after all, and until then nearly every row is a group of its own. The row groups of a file tell
  // it, and a few keys of a table in memory. Of other inputs nobody knows it. Call it without the lock: whoever asks first looks at
  // all of that. Until it has, the others hear that nobody knows. If any groups will do, there is no need to divide them.
  bool OutOfOrder() {
    auto known = Known::Nothing;
    if (Page() || !out_of_order_.compare_exchange_strong(known, Known::Asked, std::memory_order_relaxed)) return known == Known::Yes;
    const bool out = plan_->keys.size() == 1 && plan_->keys.front()->op == Op::Column &&
        (scan_key_ ? scan_->IsOutOfOrder(*scan_key_) : input_->table && OutOfOrder(*input_->table, *plan_, resource_.get()));
    out_of_order_.store(out ? Known::Yes : Known::No, std::memory_order_relaxed);
    return out;
  }
  static bool OutOfOrder(const Table& table, const BoundPlan& plan, std::pmr::memory_resource* memory) try {
    const auto& key = *plan.keys.front();
    if (key.type.is_unsigned_integer() ||
        !std::ranges::all_of(plan.predicates, [](const auto& e) { return IsNonThrowingScanExpr(*e, Overflow::Fails); })) return false;
    KernelScratch scratch(memory);
    std::pmr::vector<uint32_t> kept(memory);
    const uint64_t step = std::max<uint64_t>(1, table.num_rows() / 512);
    std::optional<int64_t> previous;
    uint64_t begin = 0, next = 0;
    for (const auto& batch : table.batches()) {
      if (const auto end = begin + batch.num_rows(); next < end) {
        RequireCanonicalBatch(batch);
        const auto columns = Columns(batch);
        const auto keys = ColumnVector(key.type, columns[key.column]);
        for (; next < end; next += step) {
          const auto row = next - begin;
          // Of several sorted parts a condition can leave one.
          if (!IsValid(keys, row) || (!plan.predicates.empty() && SelectRows(scratch, plan, columns, row, 1, kept, nullptr).empty())) continue;
          const auto value = static_cast<int64_t>(ReadLane(keys, row));
          if (previous && value < *previous) return true;
          previous = value;
        }
      }
      begin += batch.num_rows();
    }
    return false;
  } catch (const EngineError& error) {
    if (error.code() != ErrorCode::ResourceLimit) throw;
    return false;  // Without memory for a row, nobody knows it.
  }

  // Whether the contexts should go on with their own tables although there are many groups. All groups so far would have to
  // move to the partitions, and only the rows that still come gain from it. Near the end of the input they are too few. How
  // near is counted for all contexts together, since it is chance which of them asks and how much that one has grouped. Rows
  // that the scan skips do not count: it can rule out most of a file before the first row is grouped. The tables may take a
  // quarter of the free memory for more groups, if the rest of the input is like the rows so far. If nobody knows how many
  // rows come, or more came than were expected, the end can be far away. Call it with the lock.
  bool TablesPay() const {
    constexpr double kNearTheEnd = 0.85;
    if (!input_rows_known_ || partition_limit_ <= RadixGroupState::kTightActivateGroups) return false;
    const auto skipped = skipped_input_.load(std::memory_order_relaxed);
    if (grouped_input_ + skipped > input_rows_) return false;
    const auto share = static_cast<double>(grouped_input_) / static_cast<double>(input_rows_ - skipped);
    if (share < kNearTheEnd) return false;
    uint64_t groups = 0;
    for (const auto& context : groups_) groups += context.settled;
    return static_cast<double>(groups * GroupRowBytes()) * (1 / share - 1) <= static_cast<double>(GroupHeadroom()) / 4;
  }

  // With little memory not all contexts group at once. Each has a table of its own, and if the keys are not in order, each table gets
  // most groups. So one begins. After a step it shows how often keys repeat, and that tells how large the tables become. If there is room
  // for twice as many tables, as many others join, and so on. At the end of the input nobody waits. Sets of distinct values ask for
  // their room themselves. All of this is under the lock.
  bool WithFewTables() const { return may_group_ != UINT16_MAX && may_group_ < groups_.size(); }
  void BeginWithFewTables() {
    if (groups_.size() < 2 || groups_.size() >= UINT16_MAX || has_distinct_ || PrepareMergeHooks().all_begin.load(std::memory_order_relaxed)) return;
    // A step can start a group with each row. Later ones can bring several times as many, and a table that is full has to move.
    const auto rows = ReadAheadSettings().step_rows.load(std::memory_order_relaxed);
    // A text has 32 bytes here, and an entry in a pool and a place in the lookup of that.
    const auto texts = static_cast<uint64_t>(std::ranges::count_if(plan_->keys, [](const auto& e) { return InternedGroupKey(e->type); }));
    if (budget_->state()->limit / groups_.size() >= 8 * rows * (GroupRowBytes() + 56 * texts)) return;
    may_group_ = 1;
    PrepareMergeHooks().places.store(1, std::memory_order_relaxed);
  }
  bool MayGroup(size_t index) {
    if (!WithFewTables() || eof_ || groups_[index].takes_part) return true;
    if (grouping_ >= may_group_) return false;
    ++grouping_;
    return groups_[index].takes_part = true;
  }
  // For a context that reads no more rows, or none for now. Returns whether another one can take its place, which has to hear of that.
  bool GivesUpPlace(size_t index) {
    if (!WithFewTables() || !std::exchange(groups_[index].takes_part, false)) return false;
    --grouping_;
    return true;
  }
  // After a step of a context that had so many rows. If all keys are about equally frequent, the rows that had a group already tell how many
  // keys there are. But often one key has most rows, and then the others look as if there were few of them. So that counts only if it has
  // foretold the groups of twice as many rows. And a few repeats can be a matter of luck.
  void ExpectTable(size_t index, uint64_t rows) {
    auto& group = groups_[index];
    if (!rows || !group.state || !group.state->size()) return;
    constexpr uint64_t kFewRows = 1024, kFewRepeats = 16;
    const uint64_t groups = group.state->size();
    group.grouped_rows += rows;
    group.new_share = std::min(1.0, static_cast<double>(groups - std::min(groups, group.table_groups) + 1) / static_cast<double>(rows));
    const auto expected = ExpectedGroups(static_cast<double>(group.half_groups), static_cast<double>(group.half_rows), static_cast<double>(group.grouped_rows));
    // What has been right can become wrong, as with rows in another order further on.
    const bool right = group.half_rows && std::abs(static_cast<double>(groups) - expected) <= static_cast<double>(groups) / 16;
    if (!right) group.as_expected = false;
    if (group.grouped_rows >= 2 * group.half_rows) {
      group.as_expected = right;
      group.half_rows = group.grouped_rows;
      group.half_groups = groups;
    }
    const auto again = group.grouped_rows - std::min(groups, group.grouped_rows);
    group.keys = group.as_expected && group.grouped_rows >= kFewRows && again >= kFewRepeats
        ? ExpectedKeys(static_cast<double>(groups), static_cast<double>(groups + again)) * (1 + 2 / std::sqrt(static_cast<double>(again)))
        : std::numeric_limits<double>::infinity();
    group.table_groups = groups;
    group.table_bytes = group.state->FilledBytes();
  }
  // How many groups a table gets at most, if so many contexts share the rows that are left. If each key comes once, each has a part of
  // the groups. If all keys come often, each has all of them.
  double GroupsInEach(size_t tables) const {
    double keys = 0;
    uint64_t rows = 0;
    for (const auto& group : groups_) {
      // The rows of one context can repeat by chance where others find new keys. So the largest number counts.
      if (!std::isinf(group.keys)) keys = std::max(keys, group.keys);
      rows += group.grouped_rows;
    }
    // If nobody knows how many rows come, all keys can.
    const auto each = input_rows_known_ ? static_cast<double>(std::max(rows, input_rows_)) / static_cast<double>(tables) : std::numeric_limits<double>::infinity();
    double expected = keys ? GroupsOfKeys(keys, each) : 0;
    // Most of the first rows start a group. So one that has just begun tells nothing new as long as it has fewer than this one.
    const auto& longest = *std::ranges::max_element(groups_, {}, &GroupContext::grouped_rows);
    for (const auto& group : groups_) {
      const auto here = static_cast<double>(group.table_groups);
      if (!here || (&group != &longest && here <= static_cast<double>(longest.table_groups) * 9 / 8)) continue;
      if (keys && here <= GroupsOfKeys(keys, static_cast<double>(group.grouped_rows)) * 9 / 8 + 1) continue;
      // Here the keys are not like that. But the later a row comes, the more likely its key is there already. So of the rows to come no
      // larger share starts a group than of the last ones.
      expected = std::max(expected, std::min(each, here + group.new_share * each));
    }
    return expected;
  }
  bool TablesFit(size_t tables) const {
    uint64_t groups = 0, bytes = 0;
    for (const auto& group : groups_) {
      bytes += group.table_bytes;
      groups += group.table_groups;
      tables += group.table_groups && !group.takes_part;  // One that reads no more keeps its table.
    }
    if (!groups) return false;
    // A table that is full gets twice the room, and stands beside that until all groups have moved. And each context has arrays for
    // the rows of a step.
    const auto needed = 4 * static_cast<double>(tables) * GroupsInEach(tables) * static_cast<double>(bytes) / static_cast<double>(groups);
    return needed <= static_cast<double>(GroupHeadroom() + bytes);
  }
  // Whether others that wait may group now.
  bool LetMoreGroup() {
    size_t fit = groups_.size();
    if (radix_ && !eof_) {
      // In partitions each group is there once, but each context has a chunk of rows for each partition, and as many wait there.
      fit = std::min<uint64_t>(grouping_ + GroupHeadroom() / 4 / (2 * radix_->StagingBytes()), fit);
    } else if (!eof_) {
      // Twice as many at a time, so that the new ones can say what they find. If the keys come in turn, such as a row for each device
      // every minute, the first context can meet the same few of them again and again. But if each has come several times, it knows.
      const auto sure = std::ranges::all_of(groups_, [](const auto& group) { return group.table_groups <= group.grouped_rows / 8; });
      if (!sure) fit = std::min<size_t>(2 * may_group_, fit);
      while (fit > may_group_ && !TablesFit(fit)) fit /= 2;
    }
    if (fit <= may_group_) return false;
    may_group_ = static_cast<uint16_t>(fit);
    PrepareMergeHooks().places.store(fit, std::memory_order_relaxed);
    return true;
  }
  // With little memory the partitions begin early. But to group rows in them takes several times as long as in tables that hold few
  // groups. So they wait as long as enough tables fit, or one if it is that small.
  bool FewTablesPay() const {
    if (may_group_ == UINT16_MAX || PartitionedGroupingActivationGroups().load(std::memory_order_relaxed)) return false;
    return TablesFit(GroupsInEach(1) <= 32768 ? 1 : std::max<size_t>(2, groups_.size() / 4));
  }

  // Adds the new groups of this context to the census. Returns whether there are so many that the partitions should not
  // wait for a context to reach its limit. Call it without the lock: it hashes the groups.
  bool CountGroups(std::size_t index, uint64_t rows) {
    auto& context = groups_[index];
    context.kept_rows += rows;
    if (radix_active_.load(std::memory_order_relaxed) || !context.state || census_->Done()) return false;
    const auto& state = *context.state;
    if (&state.plan != plan_.get() || state.DistinctWords()) return false;
    if (InOrder(state) && !OutOfOrder()) return false;
    census_->Add(context);
    return census_->ManyGroups(input_rows_, groups_.size());
  }

  // How many files it takes until the groups of one fit into a table, if all files together have so many groups. A merge is
  // stopped once its table has a third of the memory, or a quarter with texts, see GroupMemoryPressure. Tables double, so
  // the groups of a file have to fit into the largest power of two that takes less. A twentieth more, because files differ.
  uint64_t FilesNeeded(double groups) const {
    const auto room = static_cast<double>(budget_->state()->limit) / (has_variable_groups_ ? 4 : 3);
    const auto slots = std::bit_floor(static_cast<uint64_t>(std::max(1.0, room / spill_->sample.slot_bytes)));
    return static_cast<uint64_t>(std::min(1.05 * groups / static_cast<double>(slots), 1e9)) + 1;
  }

  // What a table takes for each group that it has room for. For numbers that is a hash and about three slots, as in
  // RadixGroupState::TableLimit; GroupRowBytes has twice of that, since it must not be too low. With texts it is what the
  // table takes that this context has filled, or a guess if it has few groups. The arrays of the texts double as well, but at
  // other times, so a table can take twice as much.
  double SlotBytes(size_t context, uint64_t key_text) const {
    if (!has_variable_groups_) return static_cast<double>(GroupRowBytes() - 16);
    const auto& state = groups_[context].state;
    if (!state || state->size() < 1024) return static_cast<double>(GroupRowBytes() + 4 * key_text);
    return 2 * static_cast<double>(spill_->context_memory[context].size()) / static_cast<double>(std::bit_ceil(state->size()));
  }

  // The same for the sets of distinct aggregates. One of them comes back as a table with nothing else beside it. If ExpectedDifferent says too
  // few, a file is divided and written once more. That costs far less than many files with small pieces.
  void ChooseSetFiles(const QueryState& query) {
    auto& spill = *spill_;
    const auto tuples = static_cast<double>(distinct_->WorkToFinish().tuples);
    const auto read = static_cast<double>(std::accumulate(spill.grouped_rows.begin(), spill.grouped_rows.end(), uint64_t{0}));
    if (tuples < 1 || read < 1 || !input_rows_known_) return;
    const auto all = std::max(read, static_cast<double>(input_rows_));
    // A number has 24 bytes there with its slots, and a pair about as much, or twice that in a table that has just doubled. Texts take what the
    // numbers leave of the memory in use, and long ones more of it than short ones. If nobody can tell which is which, all take as much.
    constexpr double kNumber = 48, kBesideText = 32;
    const auto memory = static_cast<double>(spill.memory.size()), average = has_variable_groups_ ? memory / tuples : kNumber;
    const auto room = static_cast<double>(budget_->state()->limit) / (has_variable_groups_ ? 4 : 3);  // See DistinctMemoryPressure.
    try {
      std::vector<std::optional<DistinctState::Seen>> all_seen;
      double numbers = 0, texts = 0;
      for (size_t d = 0; d < spill.distinct_files.size(); ++d) {
        const auto& seen = all_seen.emplace_back(distinct_->SeenBy(d, [&] { return query.IsTerminal(); }));
        if (seen) (seen->text_bytes ? texts : numbers) += seen->tuples * (seen->text_bytes ? kBesideText + *seen->text_bytes : kNumber);
      }
      const auto grown = texts > 0 ? std::max(1.0, (memory - numbers) / texts) : 1.0;
      for (size_t d = 0; d < spill.distinct_files.size(); ++d) {
        const auto& seen = all_seen[d];
        const auto bytes = !seen ? average : seen->text_bytes ? (kBesideText + *seen->text_bytes) * grown : kNumber;
        const auto expected = seen ? ExpectedDifferent(seen->different, read * seen->with_value, all * seen->with_value)
                                   : tuples / static_cast<double>(distinct_->num_operands()) * all / read;
        const auto files = std::min<uint64_t>(static_cast<uint64_t>(std::min(1.05 * expected * bytes / room, 1e9)) + 1,
                                              std::min<uint64_t>(GroupSpill::most_files, SerialFlushFrameBytes() / 1024));
        if (files > spill.distinct_files[d].size()) spill.distinct_files[d].resize(files);
      }
      if (!spill.distinct_files.empty()) {
        NumericPartitionHooks().first_set_files.store(spill.distinct_files.front().size(), std::memory_order_relaxed);
        NumericPartitionHooks().last_set_files.store(spill.distinct_files.back().size(), std::memory_order_relaxed);
      }
    } catch (const EngineError& error) {
      if (error.code() != ErrorCode::ResourceLimit) throw;  // As below.
    }
  }

  // Before the first group goes to disk: into how many files. If the groups of a file do not fit into a table later, the
  // file is read, divided and written once more by a single context. The files are about as large as each other, so a
  // little less memory can be the difference between none of them and all.
  void ChooseSpillFiles(const QueryState& query) {
    auto& spill = *spill_;
    if (distinct_) ChooseSetFiles(query);
    // Without keys only the sets of distinct values go to disk. The numeric partitions have divided their groups already.
    if (groups_.empty() || !spill.numeric.empty()) return;
    auto& sample = spill.sample;
    if (!sample.rows) {
      // No context reads or groups now, so the tables of all of them tell how often keys repeat.
      size_t most = 0;
      for (size_t context = 0; context < groups_.size(); ++context) {
        if (!spill.grouped_rows[context]) continue;
        sample.rows += spill.grouped_rows[context];
        // A context with twice as many rows meets four times as many equal ones. So the average is one of the squares.
        sample.context_rows += static_cast<double>(spill.grouped_rows[context]) * static_cast<double>(spill.grouped_rows[context]);
        if (spill.grouped_rows[context] > spill.grouped_rows[most]) most = context;
        for (const auto* state : {groups_[context].state ? &*groups_[context].state : nullptr,
                                  spill.put_aside[context] ? &*spill.put_aside[context] : nullptr}) {
          if (!state) continue;
          sample.groups += state->size();
          sample.key_text = std::max<uint64_t>(sample.key_text, state->KeyTextBytes());
        }
      }
      if (sample.rows) sample.context_rows /= static_cast<double>(sample.rows);
      sample.slot_bytes = SlotBytes(most, sample.key_text);
    }
    if (!sample.groups || !sample.rows) return;
    // Nobody knows how many rows a stream or a filter still has. Then a guess: seven times as many as until now.
    const auto grouped = std::accumulate(spill.grouped_rows.begin(), spill.grouped_rows.end(), uint64_t{0});
    auto rows = 8 * grouped;
    if (input_rows_known_) rows = filtered_ ? std::min(rows, input_rows_) : std::max(grouped, input_rows_);
    // With fewer than three repeats there could be any number of keys. Else it is as uncertain as their number.
    const auto repeats = static_cast<double>(sample.rows - std::min(sample.rows, sample.groups)), all = static_cast<double>(rows);
    const auto new_groups = static_cast<double>(sample.groups) / static_cast<double>(sample.rows);
    const auto groups = repeats < 3 ? all : ExpectedGroups(new_groups * sample.context_rows, sample.context_rows, all);
    const auto at_most = std::min(all, groups * (1 + 2 / std::sqrt(std::max(repeats, 1.0))));
    // Each frame is divided among all files, and very small pieces take longer to write than they save. If that many files
    // are not enough, each has to be divided again in any case, and few files are better.
    const uint64_t frame = spill.parallel_flush ? ParallelFlushFrameBytes() : SerialFlushFrameBytes();
    const auto most = std::min<uint64_t>(GroupSpill::most_files, frame / 1024);
    auto files = FilesNeeded(at_most);
    // Contexts that merge texts at the same time share the memory, so more of them can do that if the files are smaller.
    if (files <= most && spill.parallel_flush && spill.long_key_bytes)
      files = std::max(files, std::min<uint64_t>(64, std::bit_floor((budget_->state()->limit / groups_.size()) >> 20)));
    if (files > most || files <= spill.partitions.size()) return;
    spill.usual_files = spill.partitions.size();
    try {
      spill.partitions.resize(files);
    } catch (const EngineError& error) {
      // The memory is short already. The query does not need more files.
      if (error.code() != ErrorCode::ResourceLimit) throw;
    }
  }

  // Whether at most a quarter of the contexts still reads a scan, each a part of it that can be a whole row group. While
  // more of them read, they can group what is queued as well as all contexts could later, and rows that wait take memory.
  // How many rows can wait depends on the number of parts that are still open, so that has a limit as well: with 48 of 192
  // contexts, so many texts waited that a grouping by them took 3 to 12% longer.
  bool FewStillRead() const {
    constexpr size_t kMostReaders = 16;
    return locals_.size() - finished_inputs_ <= std::min(kMostReaders, locals_.size() / 4);
  }

  // Select once per invocation so the in-memory loop has no per-batch spill
  // accounting, scan-tail handling, or coordination checks.
  // If the next step takes the rows in this thread, nobody waits for them, and several steps can follow each other. In between, the
  // context would go through all stages of the query, and lock each of them only to find nothing to do.
  template<bool spillable>
  InvokeResult InvokeInput(QueryState& query, std::size_t index) {
    // All others free what a context has when they end, and a context can still come after that.
    if (!direct_unordered_ && !direct_table_rows_) return InvokeStep<spillable>(query, index);
    constexpr int kSteps = 16;
    for (int step = 1;; ++step) {
      locals_[index].goes_on = false;
      const auto result = InvokeStep<spillable>(query, index);
      if (result != InvokeResult::Ready || !locals_[index].goes_on || step == kSteps || query.IsTerminal() || query.ShouldYield() ||
          query.HasOutstandingIO(RunningContext(index))) return result;
    }
  }

  template<bool spillable>
  InvokeResult InvokeStep(QueryState& query, std::size_t index) {
    const uint64_t quantum = spillable ? spill_->input_rows : 32768;
    uint64_t remaining = quantum;
    ScanWork scan_work;
    scan_work.filter_profile = output_->filter_op;
    scan_work.scan_profile = output_->scan_op;
    // Not `distinct_` or `groups_`: another context can change these at the end, and this one does not hold the lock yet.
    scan_work.count_hidden = output_->scan_op || has_distinct_ || !plan_->keys.empty();
    InvokeResult result;
    do {
      result = InvokeBatch<spillable>(query, index, remaining, scan_work);
    } while (scan_ && result == InvokeResult::Ready && remaining && scan_work.read_bytes);
    return result;
  }

  // Holds mutex_. After an error, some group tables can be ready for the merge and others not.
  struct StateLock : detail::StateLock {
    explicit StateLock(Pipeline& pipeline) : detail::StateLock(pipeline.mutex_, pipeline.broken_) {}
  };

  template<bool spillable>
  InvokeResult InvokeBatch(QueryState& query, std::size_t index, uint64_t& remaining,
                           ScanWork& scan_work) {
    if (direct_unordered_) return InvokeDirectUnordered(query, index, remaining, scan_work);
    if (direct_scan_agg_ && !scan_eof_.load(std::memory_order_acquire))
      return InvokeDirectScanAgg(query, index, remaining, scan_work);
    if (direct_table_rows_) return InvokeDirectTableRows(query, index, remaining);
    if (direct_table_agg_ && !table_eof_.load(std::memory_order_acquire))
      return InvokeDirectTableAgg(query, index, remaining);
    std::optional<Work> work;
    bool run_poll = false;
    std::optional<Table> replay;
    size_t slot = index;
    std::span<const Column> columns;
    Selection selection;
    std::optional<std::span<const uint32_t>> source_rows;
    bool hydrated_compacted = false;
    uint64_t begin = 0, count = 0, slice_ordinal = 0, slice_extent = 0;
    bool end_of_group = false;
    bool end_of_range = false;
    NumericPartitions* numeric = nullptr;
    const bool keeps_rows = KeepsRows();
    bool wake_after_lock = false, turn_moved = false, resumes = false;
    struct WakeGuard {
      QueryState& query;
      const bool &all, &busy;
      ~WakeGuard() {
        if (all) query.Wake();
        else if (busy) query.WakeBusy();
      }
    };
    {
      WakeGuard wake_guard{query, wake_after_lock, turn_moved};
      StateLock lock(*this);
      if (output_->stopped) return InvokeResult::Finished;
      // The runtime ends the query as soon as it has the error. Cancelled would be another one.
      if (broken_) return InvokeResult::Waiting;
      if (output_->failed) return InvokeResult::Cancelled;
      if (spillable && spill_->coordinating) return InvokeResult::Waiting;
      if (TakeWaiting(DrainOrdered())) turn_moved = true;
      if (texts_ && texts_->alone && !texts_->own[index].alone && LeaveMemory(index)) wake_after_lock = true;
      // To merge the tables or to write them to disk, all contexts have to come, also those that still wait for a table of their own.
      if (eof_ && WithFewTables()) {
        may_group_ = static_cast<uint16_t>(groups_.size());
        wake_after_lock = true;
      }
      if (spillable && !finished_) {
        // A batch already in flight when partitioning starts still goes into
        // its local table. Both sources are flushed after all batches settle.
        if (!spill_->numeric.empty()) numeric = &spill_->numeric[index];
        if (eof_ && !spill_->pending_work_count && (spill_->spilled || numeric) &&
            spill_->phase == GroupSpill::Phase::Input) {
          spill_->phase = GroupSpill::Phase::Flush;
          wake_after_lock = true;
        }
        if (spill_->phase != GroupSpill::Phase::Input) {
          scan_work.read_bytes = 0;
          if (active_) return InvokeResult::Waiting;
          if (!std::exchange(spill_->files_chosen, true)) ChooseSpillFiles(query);
          if (spill_->phase == GroupSpill::Phase::Flush && radix_)
            return RadixSpillStep(query, index, lock);
          if (spill_->phase == GroupSpill::Phase::Flush && spill_->parallel_flush &&
              !spill_->oversized_keys.load(std::memory_order_relaxed))
            return FlushContext(query, index, lock);
          if (spill_->phase == GroupSpill::Phase::ParallelRead)
            return ReplayContext(query, index, lock);
          if (spill_->phase == GroupSpill::Phase::ParallelPublish)
            return PublishSpillSlice(query, index, lock);
          if (index != 0) return InvokeResult::Waiting;
          spill_->coordinating = true;
          lock.unlock();
          ProfileScope phase(output_->op);
          const auto result = SpillStep(query);
          lock.lock();
          spill_->coordinating = false;
          if (finished_ || spill_->phase == GroupSpill::Phase::Input ||
              spill_->phase == GroupSpill::Phase::ParallelRead ||
              spill_->phase == GroupSpill::Phase::ParallelPublish) query.Wake();
          return result;
        }
      }
      if (!finished_ && !eof_ && dict_radix_ && !dict_radix_->done) {
        if (dict_radix_->probing) return InvokeResult::Waiting;
        if (!dict_radix_->canonicalizer) {
          dict_radix_->probing = true;
          ++active_;
          lock.unlock();
          std::vector<std::shared_ptr<const NestedColumns>> output_dicts;
          std::optional<uint64_t> est_rows;
          try {
            output_dicts = scan_->SharedOutputDictionaries();
            if (ShouldEstimateDictRows(output_dicts)) {
              if (!runtime_filters_.empty() || !payload_filters_.empty()) {
                est_rows = std::nullopt;
              } else if (plan_->predicates.empty()) {
                est_rows = input_rows_;
              } else {
                PrepareScratch(locals_[index].scratch, query);
                est_rows = scan_->EstimatePassingRows(*plan_, locals_[index].scratch);
              }
            }
          } catch (...) {
            lock.lock();
            dict_radix_->probing = false;
            dict_radix_->done = true;
            --active_;
            throw;
          }
          lock.lock();
          --active_;
          dict_radix_->probing = false;
          if (!PrepareDictRadix<spillable>(std::move(output_dicts), est_rows)) dict_radix_->done = true;
          wake_after_lock = true;
          remaining = 0;
          return InvokeResult::Ready;
        }
        auto canon = dict_radix_->canonicalizer;
        if (canon->Aborted() || canon->Done()) {
          if (active_) return InvokeResult::Waiting;
          FinishDictRadix<spillable>(*canon);
          wake_after_lock = true;
          remaining = 0;
          return InvokeResult::Ready;
        }
        ++active_;
        lock.unlock();
        DictCanonicalizer::StepResult step = DictCanonicalizer::StepResult::Done;
        bool oom = false;
        try {
          ProfileScope phase(output_->op, "GroupBy.DictCanon", ProfilePhase::Build);
          step = canon->Step(index);
        } catch (const EngineError& error) {
          if (error.code() != ErrorCode::ResourceLimit) {
            lock.lock();
            --active_;
            throw;
          }
          oom = true;
        } catch (...) {
          lock.lock();
          --active_;
          throw;
        }
        if (oom) canon->Abort();
        lock.lock();
        --active_;
        if ((canon->Aborted() || canon->Done()) && !active_ &&
            dict_radix_ && dict_radix_->canonicalizer == canon) {
          FinishDictRadix<spillable>(*canon);
          wake_after_lock = true;
          remaining = 0;
          return InvokeResult::Ready;
        }
        if (step == DictCanonicalizer::StepResult::WakeAndContinue ||
            canon->Done() || canon->Aborted()) {
          wake_after_lock = true;
          remaining = 0;
          return InvokeResult::Ready;
        }
        if (step == DictCanonicalizer::StepResult::Worked) {
          remaining = 0;
          return InvokeResult::Ready;
        }
        return InvokeResult::Waiting;
      }
      const auto eof_ready = [&] { return eof_ && !(spillable && spill_->pending_work_count); };
      if (!finished_ && eof_ready() && !active_ && distinct_) {
        const auto result = DistinctFinalizeStep(query, index, lock);
        if (result == InvokeResult::Ready) remaining = 0;
        return result;
      }
      if (!finished_ && eof_ready() && !active_ && radix_active_.load(std::memory_order_acquire)) {
        const auto result = RadixFinalizeStep(query, index, lock);
        if (result == InvokeResult::Ready) remaining = 0;
        return result;
      }
      // A context writes the groups it held when the partitions were made to
      // the partitions before it takes more input: one range a call, since it
      // can hold millions of them. It counts as an active invocation, so
      // neither a spill nor the end of input reads its groups between steps.
      if (!finished_ && !eof_ && radix_active_.load(std::memory_order_acquire) &&
          !radix_->WorkerLocalFlushed(index)) {
        auto radix = radix_;
        ++active_;
        lock.unlock();
        {
          ProfileScope build(output_->op, "GroupBy.RadixBuild", ProfilePhase::Build);
          HandOverGroups(*radix, index);
        }
        lock.lock();
        // The partials a step queues are a second copy of its groups, with
        // every string written out again, until a batch drains them. No batch
        // tests the memory while every context is in these steps, so each
        // step does. A spill writes the queued partials to disk as they are.
        if (spillable && budget_->state()->StaysShort([&] { return RadixMemoryPressure(); })) {
          spill_->spilled = true;
          spill_->phase = GroupSpill::Phase::Flush;
        }
        if (!--active_ && (eof_ || (spillable && spill_->phase == GroupSpill::Phase::Flush)))
          wake_after_lock = true;
        remaining = 0;
        return InvokeResult::Ready;
      }
      if (!finished_ && eof_ready() && !active_ && !groups_.empty() && !merge_target_) {
        ProfileScope phase(output_->op);
        PrepareMerge<spillable>();
        if (spillable && spill_->phase == GroupSpill::Phase::Flush) {
          // Each context writes its own groups, so all have to come. They do: the end of the input has woken everybody, and this
          // context was the first one after that.
          query.Wake();
          return InvokeResult::Ready;
        }
        if (parallel_output_ || dense_merge_) query.Wake();
      }
      if (index < groups_.size() && groups_[index].release) {
        groups_[index].release = false;
        lock.unlock();
        groups_[index].Reset();
        lock.lock();
      }
      if (parallel_merge_ && merged_) return ReleaseMergeInputs(query, lock);
      if (parallel_output_ && !finished_) {
        remaining = 0;
        return PublishGroupSlice(query, index, lock);
      }
      if (!finished_ && eof_ready() && active_ == 0 && ordered_.empty()) {
        if (!groups_.empty()) {
          if (!parallel_merge_ && !dense_merge_) {
            // One context merges, whichever comes first: often the one that has read the last rows and is awake.
            if (merger_ == UINT32_MAX) merger_ = static_cast<uint32_t>(index);
            if (merger_ != index) return InvokeResult::Waiting;
          }
          ProfileScope merge(output_->op, "GroupBy.Merge", ProfilePhase::Probe);
          InvokeResult result;
          if (parallel_merge_) result = MergePartition(query, index, lock);
          else if (dense_merge_) result = MergeDenseRange(query, lock);
          else {
            result = FinishGroups(query, lock);
            // When there is room again, any context may go on.
            if (result == InvokeResult::OutputBlocked) merger_ = UINT32_MAX;
          }
          // Only progress consumes the invocation and wakes the scan contexts.
          if (result == InvokeResult::Ready) remaining = 0;
          if (finished_) query.Wake();
          return result;
        }
        Finish(query);
        if (!finished_) return InvokeResult::OutputBlocked;
        if (output_->only_stage) wake_after_lock = true;  // Those that rest end now, too.
      }
      if (finished_) {
        std::lock_guard output_lock(output_->mutex);
        if (output_->failed) return InvokeResult::Cancelled;
        if (collect_ || output_->batch) {
          if (output_->batch) output_->producer_blocked = true;
          return InvokeResult::OutputBlocked;
        }
        output_->finished = true;
        output_->Notify();
        return InvokeResult::Finished;
      }
      // One that has read its last rows, or has no room for more, can only hand on those of others. One is enough for that.
      if (scan_ && output_->only_stage && !held_ && (locals_[index].finished || scan_->HasNoRoom(index))) {
        std::lock_guard output_lock(output_->mutex);
        if (ordered_.front_ready()) (void)output_->BlockProducer();
        return InvokeResult::Resting;
      }
      // It gave up its place in this stage when the read began. If it took one again, it would wake contexts that wait
      // for room, although there is none, and they would wake it, for as long as the read takes.
      if (scan_ && (scan_->IsReading(index) || scan_->HasToRest(query, index)) && !(held_ && (*held_)[index].due)) {
        if (!scan_->IsReading(index) && GivesUpPlace(index)) wake_after_lock = true;
        return InvokeResult::Waiting;
      }
      // A context that has not taken a batch yet may miss this. It is then the
      // same as before the first batch, and its slot is free.
      const bool pass = PassesGroups();
      // It only has to find out that nothing is left for it, and needs no slot for that.
      const bool ends = scan_ && !held_ && !locals_[index].finished && scan_->NextOrdinal(index) == ScanState::no_more_rows;
      if (!ends && !(scan_ && locals_[index].finished) && !MayGroup(index)) return InvokeResult::Waiting;
      if ((!plan_->aggregate || pass) && !ends) {
        std::lock_guard output_lock(output_->mutex);
        // Rows that it still holds back can be the next ones.
        if (near_ && !(held_ && (*held_)[index].due))
          if (const auto row = scan_->WaitsForRow(index, ordered_.next(), locals_.size())) {
            near_row_ = std::min(near_row_, *row);
            return ordered_.front_ready() ? output_->BlockProducer() : InvokeResult::Waiting;
          }
        // A later row group may finish its first page before the preceding
        // group. Allow one more filtered batch per context in a staged scan.
        // A filtered scan may finish later row groups while an earlier one is
        // still being read. Let each context hold as many extra rows as one
        // unfiltered batch, in however many small batches that takes.
        slot = ordered_.FreeSlot(index, few_wait_ && OneMoreCanWait(index) ? locals_.size() * RowsHeldBack() : 0);
        const std::size_t in_flight = (scan_ || (replay_ && !spillable)) ? active_ : 0;
        bool full = !ahead_ && ordered_.full(output_->Unread() + in_flight);
        if (ahead_ && scan_) {
          const auto next = scan_->NextOrdinal(index);
          // This context has read its last rows, or the consumer stops before it gets to the next ones.
          const bool rests = locals_[index].finished ||
                             (next && *next >= ahead_->end && *next != ScanState::no_more_rows);
          if (!rests && slot == SIZE_MAX) slot = SlotAhead(index, next);
          // Rows that are ready did not fit into the output. Whoever makes room there has to say so.
          if (rests || slot == SIZE_MAX) return ordered_.front_ready() ? output_->BlockProducer() : InvokeResult::Waiting;
          // With little memory left there are no more batches than contexts, as in a scan that does not read
          // ahead. But the rows whose turn comes next always go on.
          full = !filtered_ && next && *next != ordered_.next() && !HasRoom() &&
                 ordered_.count() + output_->Unread() + in_flight >= locals_.size();
        }
        if (slot == SIZE_MAX || full) {
          ordered_waiting_ = true;
          if (output_->batch) return output_->BlockProducer();
          has_own_rows = HasOwnRows(index);
          return InvokeResult::Waiting;
        }
      }
      // Batches still in flight finish before an early end of input counts.
      if (eof_ && Page() && (scan_ || (replay_ && !spillable))) return InvokeResult::Waiting;
      if (scan_) {
        if (locals_[index].finished) return InvokeResult::Waiting;
      } else if (replay_ && !spillable) {
        replay = replay_;
      } else {
        ProfileScope acquire(output_->scan_op);
        resumes = HasOwnRows(index);
        bool flush_now = false;
        if (!resumes && spillable && spill_->pending_work[index]) {
          auto pending = std::exchange(spill_->pending_work[index], std::nullopt);
          --spill_->pending_work_count;
          work = Work{std::move(pending->input), pending->begin, pending->count, pending->place, {}, pending->unbound};
        } else if (!resumes) {
          try {
            work = Acquire<spillable>(query, index, remaining, wake_after_lock, run_poll, &flush_now);
          } catch (const EngineError& error) {
            if constexpr (spillable) {
              if (error.code() == ErrorCode::ResourceLimit && CanSpillInputGroups()) {
                StartSerialFlush();
                wake_after_lock = true;
                flush_now = true;
              } else {
                throw;
              }
            } else {
              throw;
            }
          }
        } else if (!keeps_rows) work = NextApart(locals_[index]);
        if (resumes && keeps_rows ? !TakeOwnRows(index) : !work) {
          if (!run_poll) {
            if (spillable && flush_now) {
              const bool ready = active_ == 0;
              if (ready) wake_after_lock = true;
              return ready ? InvokeResult::Ready : InvokeResult::Waiting;
            }
            if (eof_ready() && active_ == 0) {
              if (ordered_.empty()) return InvokeResult::Ready;
              std::lock_guard output_lock(output_->mutex);
              if (!output_->Full()) return InvokeResult::Ready;
              ordered_waiting_ = true;
              return output_->BlockProducer();
            }
            // While others wait for a place among those that group, nobody else can take the next rows for this one.
            has_own_rows = resumes || (WithFewTables() && groups_[index].takes_part);
            return texts_ && std::exchange(texts_->output_blocked, false) ? InvokeResult::OutputBlocked : InvokeResult::Waiting;
          }
          if (WithFewTables() && groups_[index].takes_part) has_own_rows = true;
        } else if (keeps_rows) {
          if (!resumes) KeepOwnRows(index, std::move(*work));
        } else if (!plan_->aggregate) {
          const auto batches = work->joined ? work->following.size() : 1;
          if (!resumes) work->ordinal = std::exchange(next_ordinal_, next_ordinal_ + batches);
          ordered_.Reserve(slot, work->ordinal, batches);
        } else if (PassesGroups()) {
          position_ = work->input.num_rows();
          remaining -= std::min<uint64_t>(remaining, position_);
          ordered_.Reserve(index, next_ordinal_++, 1);
          ordered_.Publish(index, std::move(work->input));
          DrainOrdered();
          query.Wake();
          return InvokeResult::Ready;
        }
      }
      if (!resumes && !run_poll) ++active_;
    }
    if (run_poll) [[unlikely]] {
      ProfileScope acquire(output_->scan_op);
      return input_->source_replay
          ? input_->source_replay->RunPoll(query, input_)
          : RunPoll(query);
    }
    if (keeps_rows) return MakeTexts(query, index);
    const bool can_retry_input = spillable && !groups_.empty() && !numeric && !distinct_ && !held_ && !texts_ &&
                                 !radix_active_.load(std::memory_order_acquire) && !PassesGroups();
    const size_t group_size_before = can_retry_input && groups_[index].state ? groups_[index].state->size() : 0;
    bool group_mutated = false;
    bool scan_ready = false;
    GroupSpill::Tail retry_tail;
    auto retry_input_after_flush = [&](const EngineError& error) -> InvokeResult {
      if (!can_retry_input || error.code() != ErrorCode::ResourceLimit || group_mutated) throw;
      if (scan_ && !scan_ready) throw;
      if (groups_[index].state) groups_[index].state->RollbackInserted(group_size_before);
      bool wake_all = false, ready = false;
      {
        StateLock lock(*this);
        if (!CanSpillInputGroups()) throw;
        if (scan_) {
          spill_->tails[index] = retry_tail;
        } else if (work) {
          spill_->pending_work[index] = GroupSpill::PendingWork{
              std::move(work->input), work->begin, work->count, work->place, work->unbound};
          ++spill_->pending_work_count;
        }
        StartSerialFlush();
        --active_;
        ready = active_ == 0;
        if (ready) wake_all = true;
      }
      if (wake_all) query.Wake();
      remaining = 0;
      return ready ? InvokeResult::Ready : InvokeResult::Waiting;
    };
    if (work && work->joined && !Join(*work)) LeaveApart(*work, index, slot);
    if (work && work->unbound) {
      try {
        Bind(*work);
      } catch (const EngineError& error) {
        return retry_input_after_flush(error);
      }
    }

    std::optional<ProfileScope> work_phase;
    if (output_->op && (!scan_ || (spillable && spill_->tails[index].rows)))
      work_phase.emplace(output_->op);
    if (replay) {
      // Each consumer has its own cursor. Workers claim sealed batches
      // independently and publish projections in original batch order.
      const auto ordinal = replay_index_.fetch_add(1, std::memory_order_relaxed);
      const auto batches = replay->batches();
      if (ordinal >= batches.size()) {
        {
          StateLock lock(*this);
          eof_ = true;
          replay_.reset();
          --active_;
        }
        query.Wake();
        return InvokeResult::Ready;
      }
      const auto& batch = batches[ordinal];
      work.emplace(Work{batch, 0, batch.num_rows()});
      slice_ordinal = ordinal;
      slice_extent = 1;
      if (!replay_places_.empty()) work->place = replay_places_[ordinal];
    }

    auto& local = locals_[index];
    PrepareScratch(local.scratch, query);
    bool reduced = false;
    uint64_t reduction_rows = 0;
    uint64_t filter_input = 0;
    if (scan_ && spillable && spill_->tails[index].rows) {
      const auto tail = std::exchange(spill_->tails[index], {});
      columns = tail.columns;
      begin = tail.begin;
      count = tail.rows;
      selection = tail.selection;
      local.scratch.place = tail.place;
      if (tail.new_read) groups_[index].new_read = tail.new_read;
      remaining = 0;
    } else if (scan_) {
      if (!plan_->predicates.empty() || !runtime_filters_.empty()) {
        const auto chosen = choice_ ? choice_->ScanFilters() : std::span<const ScanKeyFilter>{};
        scan_work.runtime_filters = chosen.empty() ? runtime_filters_ : chosen;
        scan_work.key_trials = KeyTrialsOf(local);
        scan_work.fused_reduction = decimal_product_.has_value() || masked_reduction_;
        scan_work.filter_plan = plan_.get();
        scan_work.scratch = &local.scratch;
        scan_work.selection = &local.selection;
      }
      auto* const held = held_ ? &(*held_)[index] : nullptr;
      if (held && held->due) {
        StateLock lock(*this);
        HandOn(query, slot, *held, SIZE_MAX, lock, true);
        return InvokeResult::Ready;
      }
      if (output_->scan_op) work_phase.emplace(output_->scan_op);
      auto next = held && held->ended ? ScanResult{ScanStatus::Finished, {}, 0}
                                      : NextScanned(query, index, remaining, scan_work);
      if (next.status == ScanStatus::Ready || next.status == ScanStatus::Skipped)
        CountInput(index, next.rows - next.hidden, next.status == ScanStatus::Skipped);
      JudgeKeys(local);
      if (work_phase) {
        if (next.status == ScanStatus::Ready) work_phase->SwitchWork(*output_->op);
        else work_phase.reset();
      }
      if (auto* scan = output_->scan_op; scan && (next.status == ScanStatus::Ready || next.status == ScanStatus::Skipped)) {
        scan->Input(next.rows - next.hidden);
        if (output_->filter_op) scan->Output(next.rows - next.hidden);
      }
      if (next.summary) {
        AddSummary(local, *next.summary, next.rows);
        // In a profile it makes no difference that nobody read them.
        if (auto* op = output_->filter_op ? output_->filter_op : output_->scan_op) op->Output(next.rows);
        if (output_->op) output_->op->Input(next.rows);
      }
      if (next.status == ScanStatus::Skipped) {
        if (output_->filter_op) output_->filter_op->Input(next.rows - next.hidden);
        if (held) {
          remaining -= std::min(remaining, next.rows);
          HoldBack(query, slot, *held, {}, next.ordinal, next.rows, false);
          return InvokeResult::Ready;
        }
        bool wake_all = false;
        {
          StateLock lock(*this);
          if (!plan_->aggregate) {
            ordered_.Reserve(slot, next.ordinal, next.rows);
            ordered_.Publish(slot, {});
            if (TakeWaiting(DrainOrdered())) wake_all = true;
          }
          --active_;
          // The last active reader wakes context zero if it is waiting to start a flush.
          if (spillable && !active_ && spill_->phase == GroupSpill::Phase::Flush) wake_all = true;
          if (eof_ && !active_) wake_all = true;
        }
        if (wake_all) query.Wake();
        remaining -= std::min(remaining, next.rows);
        return InvokeResult::Ready;
      }
      if (next.status != ScanStatus::Ready) {
        // Nothing more comes from the row group that these rows are from.
        if (held && (next.status == ScanStatus::Finished || (next.status == ScanStatus::Waiting && next.first_in_group))) {
          StateLock lock(*this);
          held->ended = next.status == ScanStatus::Finished;
          const bool more = held->ended && !held->pieces.empty();
          HandOn(query, slot, *held, SIZE_MAX, lock, more);
          if (more) return InvokeResult::Ready;
        }
        bool wake_all = false;
        {
          StateLock lock(*this);
          --active_;
          // A pending scan read wakes its own context. The last active reader
          // must also wake context zero if it was waiting to start a flush.
          if (!active_ && spillable && spill_->phase == GroupSpill::Phase::Flush) wake_all = true;
          if (next.status == ScanStatus::Finished) {
            local.finished = true;
            if (++finished_inputs_ == locals_.size()) eof_ = true;
            if (GivesUpPlace(index)) wake_all = true;  // Those without a place can only end now, or take what the scan has for them.
            // No more rows come for its own table.
            if (radix_) radix_->KeepRoomForOwn(index, 0);
            else if (spill_ && (distinct_ || (bounded_input_groups_ && spill_->numeric.empty())))
              spill_->next_growth[index] = 0;
            if (radix_ && FewStillRead()) radix_->InputEnds();
          } else if (next.status == ScanStatus::Waiting && scan_->HasToRest(query, index) && GivesUpPlace(index)) {
            wake_all = true;
          }
          if (eof_ && !active_) wake_all = true;
          if (!wake_all && ordered_waiting_ && !plan_->aggregate) {
            ordered_waiting_ = false;
            wake_all = true;
          }
        }
        if (wake_all) query.Wake();
        if (next.status == ScanStatus::Yield) {
          scan_work.read_bytes = 0;
          return InvokeResult::Ready;
        }
        return InvokeResult::Waiting;
      }
      if (!next.rows || next.rows > remaining)
        throw EngineError(ErrorCode::Internal, "scan batch exceeds invocation row budget or is empty");
      if (prune_ranges_) {
        // Without one if the partitions have its groups: the row groups can be in order, but not the rows in them.
        if (next.first_in_group && groups_[index].state) groups_[index].range_begin = groups_[index].state->size();
        end_of_range = next.last_in_group;
      }
      count = next.rows;
      filter_input = next.rows - next.hidden;
      slice_ordinal = local.scratch.place = next.ordinal;
      slice_extent = count;
      end_of_group = next.last_in_group;
      columns = next.columns;
      remaining -= count;
      bool borrowed_output = false;
      if (!next.selection && decimal_product_) {
        reduced = ReduceDecimal(local, columns, 0, count, index, reduction_rows);
      } else if (!next.selection && masked_reduction_) {
        if (auto borrowed = scan_->BorrowOutput(index, count)) {
          const auto filters = columns;
          columns = *borrowed;
          reduced = ReduceMasked(local, filters, columns, 0, count, reduction_rows);
          if (!reduced)
            selection = SelectRows(local.scratch, *plan_, filters, 0, count, local.selection, output_->filter_op);
          borrowed_output = true;
        }
      }
      if (!reduced && !borrowed_output && (next.selection || !plan_->predicates.empty())) {
        const auto selected = next.selection ? *next.selection :
            SelectRows(local.scratch, *plan_, columns, 0, count, local.selection, output_->filter_op);
        source_rows = selected;
        const auto hydrated = [&] {
          ProfileScope scan(output_->scan_op);
          return scan_->Hydrate(index, count, selected);
        }();
        columns = hydrated.columns;
        hydrated_compacted = hydrated.compacted;
        if (hydrated.compacted) count = selected.size();
        else selection = selected;
        if (!payload_filters_.empty()) {
          const auto tested = selection ? selection->size() : count;
          selection = SelectPayload(columns, count, selection, local.payload_rows);
          if (auto* scan = output_->scan_op) {
            ProfileSlot::Add(scan->op.runtime_filter_rows_in, tested);
            ProfileSlot::Add(scan->op.runtime_filter_rows_pruned, tested - selection->size());
          }
        }
      }
    }
    if (filter_input && scan_ && output_->scan_op) {
      const auto survivors = reduced ? reduction_rows : selection ? selection->size() : count;
      if (output_->filter_op) {
        output_->filter_op->Input(filter_input);
        if (survivors) output_->filter_op->Output(survivors);
      } else if (survivors) output_->scan_op->Output(survivors);
    }
    bool scan_flush_first = false;
    if (scan_ && spillable) {
      scan_ready = true;
      retry_tail = {columns, begin, count, selection, local.scratch.place};
      const bool multi_large = bounded_input_groups_ && !radix_active_.load(std::memory_order_acquire) &&
                               spill_->beyond_share.load(std::memory_order_relaxed);
      auto n = multi_large
          ? spill_->BoundRows(columns, begin, count, selection, true, &scan_flush_first)
          : spill_->BoundRows(columns, begin, count, selection, large_table_reserve_ && LargeInputTable());
      if (LongTextWaits()) n = 0;
      if (n < (selection ? selection->size() : count)) {
        // Scan views and selection indices live until Next on this context.
        // Consume the tail after a flush without advancing the scan cursor.
        end_of_range = false;
        auto& tail = spill_->tails[index];
        if (selection) {
          tail = {columns, begin, count, selection->subspan(n), local.scratch.place};
          selection = selection->first(n);
        } else {
          tail = {columns, begin + n, count - n, {}, local.scratch.place};
          count = n;
        }
        if (!plan_->keys.empty()) tail.new_read = std::exchange(groups_[index].new_read, 0);
        remaining = 0;
      }
    }
    std::optional<Batch> result;
    const bool flush_first = scan_flush_first || (spillable && groups_.size() == 1 && std::exchange(spill_->flush_first, false));
    uint64_t rows_added = 0;  // By all batches of this step, after the filter.
    try {
    // One batch, or several small ones of a table.
    do {
      const KeptResults::SameColumns same(local.scratch, !scan_);
      if (!scan_) {
        columns = Columns(work->input);
        local.scratch.place = work->place;
        begin = work->begin;
        count = filter_input = work->count;
        CountInput(index, count);
        if (output_->scan_op) {
          output_->scan_op->Input(count);
          output_->scan_op->Output(count);
        }
        remaining -= count;
        if (decimal_product_) reduced = ReduceDecimal(local, columns, begin, count, index, reduction_rows);
        else if (masked_reduction_) reduced = ReduceMasked(local, columns, columns, begin, count, reduction_rows);
        if (!reduced) {
          const auto selected = SelectRows(local.scratch, *plan_, columns, begin, count, local.selection,
                                           output_->filter_op);
          // Without a list for a batch that keeps every row, the loops over its values are quicker.
          if (!plan_->predicates.empty() && selected.size() != count) selection = selected;
        }
      }
      if (output_->op) {
        const auto n = reduced ? reduction_rows : selection ? selection->size() : count;
        if (!scan_ && output_->filter_op && filter_input) {
          output_->filter_op->Input(filter_input);
          if (n) output_->filter_op->Output(n);
        }
        if (n) output_->op->Input(n);
      }
      if (choice_) {
        ProfileScope choose(output_->op, "GroupBy.Choose", ProfilePhase::Build);
        choose.rows = selection ? selection->size() : count;
        selection = choice_->Select(index, local.scratch, columns, begin, count, selection);
      }
      if (!reduced && !flush_first && !(choice_ && selection && selection->empty())) {
        if (!groups_.empty()) {
          // A context that took this batch before the partitions were made
          // still adds it to its own groups, which it has not handed over.
          if (numeric) {
            ProfileScope build(output_->op, "GroupBy.Partition", ProfilePhase::Build);
            numeric->Append(columns, begin, count, selection);
          } else if (radix_active_.load(std::memory_order_acquire) && radix_->WorkerLocalFlushed(index)) {
            ProfileScope build(output_->op, "GroupBy.RadixBuild", ProfilePhase::Build);
            auto& radix = *radix_;
            const size_t rows = selection ? selection->size() : count;
            const auto own_rows = radix.ScatterBatch(index, local.scratch, columns, begin, count, selection, 4 * rows);
            if (!own_rows.empty()) {
              auto& own = groups_[index];
              if (!own.state) {
                own.Init(spillable ? static_cast<std::pmr::memory_resource*>(&spill_->context_memory[index])
                                   : static_cast<std::pmr::memory_resource*>(resource_.get()), *plan_);
              }
              // The profile shows the batches whose rows a context kept from a partition.
              ProfileScope kept(output_->op, "GroupBy.RadixOwn", ProfilePhase::Build);
              AccumulateGroups(local.scratch, *plan_, columns, begin, count, own_rows, *own.state);
            }
          } else {
          auto& group = *groups_[index].state;
          const char* phase = "GroupBy.Build";
          if (group_merge_certain_.load(std::memory_order_relaxed)) group.MergeIsCertain();
          // The profile shows which batches a context appended without lookups.
          if (group.Appending()) phase = "GroupBy.Append";
          ProfileScope build(output_->op, phase, ProfilePhase::Build);
          if (spillable && &group.plan != plan_.get()) {
            spill_->AccumulateFloatingRows(group, local.scratch, columns, begin, count, selection, &group_mutated);
          } else {
            // Without wider arrays all groups need a hash table, which takes more than these. So they get more of the limit
            // than arrays that start, but all contexts can need them at the same point.
            const auto wider = std::min(budget_->state()->limit / 2, GroupHeadroom()) / groups_.size();
            // The stored plan shows a distinct aggregate as its plain reduction. The
            // shortcuts below read that plan and would add every row, where only the
            // sets may add: they are for a plan without distinct aggregates.
            if (sets_have_groups_) {
              // A group is in the set as soon as one of its rows has a value.
              if (const auto missing = distinct_->RowsWithoutValue(index, columns, begin, count, selection); !missing.empty())
                AccumulateGroups(local.scratch, InputPlan(), columns, begin, count, missing, group);
            } else if (has_distinct_ ||
                !group.AccumulateDense(columns, begin, count, selection,
                                       std::min(budget_->state()->limit / groups_.size() / 3, GroupHeadroom() / 2),
                                       groups_.size(), (input_rows_known_ ? input_rows_ : kUnknownRows) / groups_.size(), wider)) {
              // An out-of-domain key can expand one membership bit into a full
              // hash entry, and a key out of order the sums of all before it. Keep
              // these for the disk writer before that jump.
              // Other contexts can be at the same point, and each sees the same
              // free memory. So they only go on together if it is enough for all.
              // That is asked once in a batch at most, or a context would wait for its
              // own lock: such sums have no bitmap, and begin only with an empty state
              // or go on from the batch before, at the start of AccumulateNarrowSum.
              std::shared_lock<std::shared_mutex> together;
              std::unique_lock<std::shared_mutex> alone;
              const auto make_room = [&] {
                together = std::shared_lock(spill_->expansions);
                spill_->expanding[index] = group.MaterializePeak();
                if (!ExpansionsFit()) {
                  spill_->expanding[index] = 0;
                  together.unlock();
                  alone = std::unique_lock(spill_->expansions);
                }
                if (MergeWouldExceedShare(group.size())) {
                  auto& aside = spill_->put_aside[index];
                  auto* mem = &spill_->context_memory[index];
                  aside = std::allocate_shared<GroupState>(ResourceAllocator<GroupState>(resource_), mem, *plan_, mem);
                  group.PutAside(*aside);
                }
              };
              if (spillable && group.DistinctWords()) make_room();
              const std::function<void()> ask = std::ref(make_room);
              const struct Asks {
                ~Asks() { group.before_expanding = nullptr; }
                GroupState& group;
              } asks{group};
              if (spillable && SumPredicate()) group.before_expanding = &ask;
              if (prefix_ && !has_distinct_) PrepareTexts(local.scratch, group.plan, columns, selection ? selection->size() : count, group);
              if (has_distinct_ ||
                  (!(prefix_ && group.BufferDistinct(columns, begin, count, selection,
                       budget_->state()->limit / groups_.size() / 32)) &&
                   (selection || !group.AccumulateNarrowSum(columns, begin, count, SumPredicate() != nullptr))))
                AccumulateGroups(local.scratch, InputPlan(), columns, begin, count, selection, group, &group_mutated);
              if (together) spill_->expanding[index] = 0;
            }
            if (end_of_range && groups_[index].range_begin) {
              group.PruneOrderedRange(*groups_[index].range_begin, *SumPredicate());
              groups_[index].range_begin.reset();
            }
          }
          if (distinct_) {
            ProfileScope dbuild(output_->op, "Distinct.Build", ProfilePhase::Build);
            distinct_->IngestBatch(index, local.scratch, columns, begin, count, selection);
          }
          }
        } else if (plan_->aggregate) {
          SizeScalarState(local);
          Accumulate(local.scratch, InputPlan(), columns, begin, count,
                     selection, local.accumulators, local.decimals, collections_);
          if (!collections_.empty() && !copy_rows_) KeepCollectionBlocks(local);
          if (work && !work->unbound && !work->following.empty()) {
            local.scratch.place += begin + count;
            for (const auto& batch : work->following) {
              RequireCanonicalBatch(batch);
              Accumulate(local.scratch, InputPlan(), Columns(batch), 0, batch.num_rows(), {},
                         local.accumulators, local.decimals, collections_);
              local.scratch.place += batch.num_rows();
              CountCollectionRows(batch.num_rows());
            }
          }
          if (distinct_) {
            ProfileScope dbuild(output_->op, "Distinct.Build", ProfilePhase::Build);
            distinct_->IngestBatch(index, local.scratch, columns, begin, count, selection);
          }
        } else if (count && (!selection || !selection->empty())) {
          std::optional<Column> row_positions;
          if (plan_->emit_row_position)
            row_positions.emplace(MakePositionColumn(slice_ordinal, count, source_rows, hydrated_compacted, selection));
          result = Project(budget_, resource_.get(), local.scratch, *plan_, columns,
                           begin, count, selection, output_->internal_sink, std::move(row_positions),
                           input_->table || input_->channel || input_->shared, output_->stored != nullptr);
          if (output_->stored)
            result = StoreForTable(*result);
          else if (collect_ && output_->internal_sink)
            result = OwnSharedBuffers(budget_, resource_.get(), std::move(*result));
          else if (output_->keeps_rows)
            result = OwnIfRoom(budget_, resource_.get(), std::move(*result), *output_);
        }
      }
      rows_added += selection ? selection->size() : count;
    } while (work && NextOfTable(*work, selection));
    } catch (const EngineError& error) {
      return retry_input_after_flush(error);
    }
    if (texts_ && scan_) NoteScanned(scan_work, filter_input, index, local, result ? &*result : nullptr);
    else if (texts_) NoteStep(index, local);
    if (held_) {
      HoldBack(query, slot, (*held_)[index], std::move(result), slice_ordinal, slice_extent, end_of_group);
      return InvokeResult::Ready;
    }
    const bool many_groups = census_ && !reduced && CountGroups(index, rows_added);
    // Then partitions may start below, and they depend on this.
    if (!groups_.empty() && groups_[index].state && groups_[index].state->size() > GroupsForPartitions() && InOrder(*groups_[index].state)) (void)OutOfOrder();
    const uint64_t next_growth = numeric ? numeric->GrowthBytes(spill_->input_rows)
                                 : spillable && has_distinct_ && distinct_->Asks() ? distinct_->OwnGrowthBytes(index, spill_->input_rows, has_variable_groups_ ? spill_->input_bytes : 0)
                                 : spillable && bounded_input_groups_ && !radix_active_.load(std::memory_order_acquire)
                                       ? OwnTableGrowth(index)
                                       : 0;
    if (spillable && radix_active_.load(std::memory_order_acquire) && radix_->WorkerLocalFlushed(index) && groups_[index].state)
      radix_->KeepRoomForOwn(index, groups_[index].state->GrowthBytes(spill_->input_rows).value_or(0));
    std::optional<GroupState::CollectedRoom> collected;
    if (const auto& hold = AfterCollecting(); hold && spillable && (collects_numbers_ || bounded_input_groups_)) hold();
    // Before GroupMemoryPressure asks for it, so that most contexts have done it then.
    if (spillable && collects_numbers_ && groups_[index].state && spill_->memory.size() >= GroupHeadroom() / 6)
      if ((collected = groups_[index].state->RoomForCollected(CollectedWidth() * spill_->input_rows, spill_->input_rows)))
        collected->more += groups_[index].key_storage->NextBlock();
    bool wake_all = false, wake_one = false;
    {
      StateLock lock(*this);
      if (spillable && collects_numbers_) spill_->collected[index] = collected;
      if (!groups_.empty() && groups_[index].state) {
        groups_[index].settled = static_cast<uint32_t>(groups_[index].state->size());
        grouped_input_ += std::exchange(groups_[index].new_read, 0);
      }
      // A context may append groups only once the parallel merge is certain:
      // it then costs no merge that would not run anyway. That merge runs
      // when the contexts other than the largest hold 32,768 groups, and
      // their counts only grow. One context alone never merges, so it keeps
      // its lookups: they are its final grouping.
      if (!radix_active_.load(std::memory_order_relaxed) && !groups_.empty() &&
          groups_[index].state && groups_[index].state->MayAppend() &&
          !group_merge_certain_.load(std::memory_order_relaxed)) {
        uint64_t total = 0, largest = 0;
        for (const auto& context : groups_) {
          total += context.settled;
          largest = std::max<uint64_t>(largest, context.settled);
        }
        if (total - largest >= 32768) group_merge_certain_.store(true, std::memory_order_relaxed);
      }
      if (spillable) {
        if (!spill_->files_chosen) spill_->grouped_rows[index] += rows_added;
        const uint64_t flush_override =
            NumericPartitionHooks().flush_bytes.load(std::memory_order_relaxed);
        const bool numbers = !spill_->numeric.empty();
        // A batch that began before the partitions says nothing about them. They can still take all their first frames.
        if (numbers && numeric) spill_->next_growth[index] = next_growth;
        else if (!numbers && !radix_ && bounded_input_groups_) spill_->next_growth[index] = next_growth;
        if (numbers) spill_->numeric_rows += rows_added;
        const auto short_of_memory = [&] {
          if (flush_override && (numbers || spill_->spilled || (radix_ && radix_->Deferring()))) return budget_->state()->Used() >= flush_override;
          if (numbers) return NumericMemoryPressure();
          if (has_distinct_ && SetsMustSpill(index, next_growth)) return true;
          if (radix_) return RadixMemoryPressure();
          if (groups_.empty() || !groups_[index].state || !groups_[index].state->size()) return false;
          if (groups_.size() == 1) return InputTableMustSpill();
          // Beside sets that ask for their room, SetsMustSpill decides for the groups too.
          return !(distinct_ && distinct_->Asks()) && InputTablesMustSpill(index);
        };
        // These have to go to disk whatever is free.
        const bool must = flush_first || (!numbers && !groups_.empty() && (spill_->put_aside[index] ||
            (!radix_ && groups_[index].state && groups_[index].state->size() && &groups_[index].state->plan != plan_.get())));
        if (must || budget_->state()->StaysShort(short_of_memory)) {
          spill_->spilled = true;
          spill_->phase = GroupSpill::Phase::Flush;
        }
      }
      if (!groups_.empty() && !radix_ && groups_[index].state)
        groups_[index].bitmap = groups_[index].state->DistinctWords() != 0;
      // Partitions start only while no context holds its groups as a bitmap.
      // Each context writes its groups to the partitions at its next batch,
      // which takes a full entry for every group: millions of them for a
      // context that held one bit each, with no test of the memory that needs
      // and no way to spill first. Such a grouping stays on the path that
      // merges at end of input, also when that context takes no more batches.
      // A context in its first batch has not said yet which form it holds, so
      // it can expand that one batch.
      // A context that puts its bitmap aside for the disk does so without this
      // lock. It has had the bitmap since an earlier batch, so `bitmap` says so
      // until it has the lock again. Then it sets `spilled`, which is for good.
      if (may_group_ != UINT16_MAX) ExpectTable(index, rows_added);
      if (!groups_.empty() && !radix_ &&
          (!spillable || (!spill_->spilled && spill_->numeric.empty() && spill_->phase == GroupSpill::Phase::Input)) &&
          // The partitions group rows by the stored plan, which shows a distinct aggregate
          // as its plain reduction, so a plan with distinct aggregates keeps its contexts.
          !has_distinct_ &&
          // Tuples that fit a word are counted faster by a sort.
          groups_[index].state && groups_[index].state->PackedRows() <= groups_[index].state->size() / 2 &&
          RadixGroupState::Eligible(*plan_, groups_.size(), false)) {
        groups_[index].input_rows += rows_added;
        const auto batches = ++groups_[index].batches;
        const auto& g = *groups_[index].state;
        const size_t threshold = GroupsForPartitions();
        if ((many_groups || (batches >= 2 && g.size() > threshold) || g.size() > threshold * 2) &&
            (!InOrder(g) || out_of_order_.load(std::memory_order_relaxed) == Known::Yes) && !TablesPay() && !FewTablesPay() &&
            std::ranges::none_of(groups_, [](const GroupContext& context) { return context.bitmap; })) {
          const auto headroom = GroupHeadroom();
          // If almost every row starts a group, the initial table buys
          // little reduction before a spill. Partition single contributions
          // directly. Tight budgets retain the bounded radix queues.
          const auto seen = groups_[index].input_rows;
          const uint64_t headroom_override =
              NumericPartitionHooks().headroom_per_context.load(std::memory_order_relaxed);
          const uint64_t numeric_headroom = headroom_override ? headroom_override : (128ULL << 20);
          const bool mostly_new = g.size() >= seen - seen / 16;
          auto cfg = RadixGroupState::ChooseConfig(*plan_, groups_.size(), headroom);
          // How many there will be if they go on to repeat as they did here.
          const auto groups = static_cast<double>(input_rows_) * static_cast<double>(g.size()) / static_cast<double>(std::max<uint64_t>(seen, g.size()));
          if (cfg && input_rows_known_ && RadixGroupState::TablesNeedLess(*plan_, g, groups_.size(), *cfg, static_cast<uint64_t>(groups),
                                                                         GroupRowBytes(), headroom)) cfg.reset();
          // Tuples whose first keys are counted next are better divided by these if they are many.
          const bool divides = prefix_ && cfg && RadixGroupState::ManyPrefixes(g, prefix_->keys.size(), resource_.get());
          // Other rows wait for the end if there is memory for all of them. If almost every row starts a group, they take less
          // than their groups, so without a spill directory they wait in any case. With one they wait in the form in
          // which they go to disk. If any groups will do, only a few are made. And some aggregates, such as a median, keep values
          // beside the groups. These can take far more than the rows do, and after the input no partition goes to disk any more.
          // Tuples of a prefix come to one partition, and are grouped as they come. If only the prefixes with the most are wanted, they
          // wait if they fit, because most of them need no group then. Else they do not: each row has the whole text of its prefix, and
          // the groups have it once.
          const bool may_wait = cfg && (!divides || PrefixLimit()) && !Page() &&
              std::ranges::none_of(plan_->values, [](const auto& e) { return StoresBytes(e->op); });
          const bool all_fit = may_wait && RowsCanWait(cfg->first, g, GroupsStay(divides));
          const bool rows_wait = all_fit || (may_wait && mostly_new && !spillable && !divides);
          if (spillable && !rows_wait && spill_->parallel_flush && headroom / groups_.size() >= numeric_headroom &&
              mostly_new && NumericPartitions::Supports(*plan_)) {
            // With one reusable table per context, smaller partitions bound
            // the live group payload without adding publication rounds.
            if (GroupLimit() && !GroupLimit()->keep_ties) {
              const auto partitions = std::min(GroupSpill::max_fanout, 8 * std::bit_ceil(groups_.size()));
              if (partitions > spill_->partitions.size()) spill_->partitions.resize(partitions);
            }
            spill_->numeric.reserve(groups_.size());
            for (size_t i = 0; i < groups_.size(); ++i)
              spill_->numeric.emplace_back(resource_.get(), budget_, *plan_, spill_->partitions.size());
            // Until a context has added rows, all of its partitions can take a frame.
            std::ranges::fill(spill_->next_growth, spill_->numeric.front().GrowthBytes(spill_->input_rows));
            spill_->kept_free = KeptFree();
            spill_->numeric_frame_bytes = spill_->numeric.front().FrameBytes();
            NumericPartitionHooks().numeric_activations.fetch_add(1, std::memory_order_relaxed);
          } else if (cfg) {
            std::pmr::memory_resource* table_mem = spillable
                ? static_cast<std::pmr::memory_resource*>(&spill_->memory)
                : static_cast<std::pmr::memory_resource*>(resource_.get());
            const size_t max_q = std::clamp<size_t>(headroom / 8, 256ULL << 10, 64ULL << 20);
            const size_t test_q = PartitionHooks().queue_bytes, test_rows = PartitionHooks().chunk_rows;
            radix_ = std::allocate_shared<RadixGroupState>(
                ResourceAllocator<RadixGroupState>(resource_), table_mem, resource_.get(), budget_, *plan_,
                groups_.size(), cfg->first, test_rows ? test_rows : cfg->second, test_q ? test_q : max_q, 2 * GroupRowBytes());
            if (spillable && !spill_->files_chosen) spill_->sample = {g.size(), seen, g.KeyTextBytes(), static_cast<double>(seen),
                                                                        SlotBytes(index, g.KeyTextBytes())};
            if (divides) radix_->DivideByPrefix(prefix_->keys.size(), g, headroom);
            const bool stay = GroupsStay(radix_->EachHasWholePrefixes());
            const bool chooses = divides && rows_wait && (!stay || !all_fit || RowsCanWait(cfg->first, g, true)) && radix_->CountTheBest(*prefix_, *PrefixLimit());
            // Rows that wait are faster to group, and such a number of bytes may be more than their groups take.
            constexpr uint64_t kCheapBytes = uint64_t{1} << 30;
            if (rows_wait && (!divides || chooses)) radix_->Defer(all_fit ? std::optional(input_rows_) : std::nullopt, kCheapBytes, stay);
            if (spillable && GrowthIsKnown()) radix_->KeepFree(KeptFree(), LongestText());
            if (FewStillRead()) radix_->InputEnds();
            radix_active_.store(true, std::memory_order_release);
          }
        }
      }
      if (!plan_->aggregate) {
        if (scan_ || replay) ordered_.Reserve(slot, slice_ordinal, slice_extent);
        const auto bytes = ahead_ && result ? FollowConsumer(slice_ordinal, *result) : 0;
        ordered_.Publish(slot, std::move(result), bytes);
        // This context can take the rows to the next stage at once. If they went out only when it comes here again, without
        // work, all others would be woken for them.
        if ((input_->channel || (scan_ && !plan_->row_limit)) && TakeWaiting(DrainOrdered())) turn_moved = true;
      }
      if (Page() && Page()->complete && !eof_ && groups_[index].state && groups_[index].state->size() >= Page()->rows)
        StopInput();
      if (locals_[index].apart.empty()) --active_;
      if (WithFewTables() && LetMoreGroup()) wake_all = true;
      // The last active reader wakes context zero if it is waiting to start a flush.
      if (spillable && !active_ && spill_->phase == GroupSpill::Phase::Flush) wake_all = true;
      if (eof_ && !active_) wake_all = true;
      // Nobody waits for the next batch of a table, except for those without a table of groups, and they would only look and sleep again.
      else if (!scan_ && OthersMayWait() && !(input_->table && WithFewTables())) wake_one = true;
      else if (!scan_) owes_wake = true;
      // Finite scalar input needs no later invocation to discover EOF.
      if (collect_ && input_->table && plan_->aggregate && groups_.empty() && !distinct_ && !spillable &&
          active_ == 0 && current_ && table_index_ == input_->table->batches().size() &&
          position_ == current_->num_rows()) {
        eof_ = true;
        // Imported descriptors must not overlap the scalar output's budget peak.
        work.reset();
        current_.reset();
        Finish(query);
        return InvokeResult::Waiting;
      }
    }
    if (wake_all) query.Wake();
    else if (wake_one) query.WakeBusyAnd(1);
    else if (turn_moved) query.WakeBusy();
    return InvokeResult::Ready;
  }

  // `count` rows of a batch from `begin` on, and all rows of those behind it.
  struct TableSlice {
    size_t batch;
    uint32_t batch_count;
    uint64_t begin, count;
  };
  // Divides the table among the steps: parts of a large batch, or small ones together, up to `step_rows` rows (at most 32 following,
  // matching Acquire). Whole batches need no list. False if there is no room for it, or if the texts of a step could be too long.
  bool SliceTable() {
    uint64_t step = std::max<uint64_t>(1, ReadAheadSettings().step_rows.load(std::memory_order_relaxed));
    // A filter copies the rows that stay, and hands them on at the end of its step. With very many columns that is less than usual.
    if (direct_table_rows_) step = std::clamp<uint64_t>(MakingShare() / 2 / FixedRowBytes(), 1, step);
    const auto batches = input_->table->batches();
    const auto each = [&](const auto& visit) {
      for (size_t b = 0; b < batches.size();) {
        const uint64_t n = batches[b].num_rows();
        if (n > step) {
          for (uint64_t begin = 0; begin < n; begin += step) visit(TableSlice{b, 1, begin, std::min(step, n - begin)});
          ++b;
          continue;
        }
        const size_t first = b++;
        for (auto left = step - n; n && b < batches.size() && b - first <= 32 && batches[b].num_rows() && batches[b].num_rows() <= left; ++b)
          left -= batches[b].num_rows();
        visit(TableSlice{first, static_cast<uint32_t>(b - first), 0, n});
      }
    };
    size_t slices = 0;
    bool whole = true;
    uint64_t longest = 0;
    each([&](const TableSlice& slice) {
      ++slices;
      whole = whole && slice.batch_count == 1 && slice.count == batches[slice.batch].num_rows();
      if (!texts_) return;
      auto bytes = InputBytes(batches[slice.batch], slice.begin, slice.count);
      for (uint32_t i = 1; i < slice.batch_count; ++i) bytes += InputBytes(batches[slice.batch + i], 0, batches[slice.batch + i].num_rows());
      longest = std::max(longest, bytes);
    });
    if (texts_ && longest > MakingShare()) return false;
    if (whole) return true;
    if (slices * sizeof(TableSlice) > budget_->state()->Available() / 8) return false;
    table_slices_.reserve(slices);
    each([&](const TableSlice& slice) { table_slices_.push_back(slice); });
    return true;
  }
  size_t TableSlices() const { return table_slices_.empty() ? input_->table->batches().size() : table_slices_.size(); }
  TableSlice SliceAt(size_t i) const { return table_slices_.empty() ? TableSlice{i, 1, 0, input_->table->batches()[i].num_rows()} : table_slices_[i]; }

  InvokeResult EnterTableEof(QueryState& query) {
    {
      StateLock lock(*this);
      if (output_->stopped) return InvokeResult::Finished;
      if (broken_) return InvokeResult::Waiting;
      if (output_->failed) return InvokeResult::Cancelled;
      if (!eof_) {
        eof_ = true;
        table_eof_.store(true, std::memory_order_release);
      }
      if (!finished_) Finish(query);
      if (!finished_) return InvokeResult::OutputBlocked;
    }
    query.Wake();
    return InvokeResult::Ready;
  }

  // Lock-free batch claiming for unordered scalar aggregates over an immutable in-memory table
  // (no LIMIT, spilling, texts, distinct, or partitions). A single packed atomic holds both the
  // next slice index (low 44 bits) and the count of active contexts (high 20 bits), so claiming a
  // slice increments both in one acq_rel RMW; the context whose acq_rel decrement drops active
  // from 1 to 0 with next >= total synchronizes with every worker and transitions once into EOF.
  static constexpr unsigned kTableActiveShift = 44;
  static constexpr uint64_t kTableActiveOne = uint64_t{1} << kTableActiveShift;
  static constexpr uint64_t kTableNextMask = kTableActiveOne - 1;

  InvokeResult InvokeDirectTableAgg(QueryState& query, std::size_t index, uint64_t& remaining) {
    if (output_->stopped.load(std::memory_order_acquire)) return InvokeResult::Finished;
    if (broken_.load(std::memory_order_acquire)) return InvokeResult::Waiting;
    if (output_->failed.load(std::memory_order_acquire)) return InvokeResult::Cancelled;
    const uint64_t total = TableSlices();
    const uint64_t claimed = table_state_.fetch_add(kTableActiveOne + 1, std::memory_order_acq_rel);
    struct ActiveGuard {
      Pipeline& self;
      bool armed = true;
      ~ActiveGuard() {
        if (armed) {
          self.broken_.store(true, std::memory_order_release);
          self.table_state_.fetch_sub(kTableActiveOne, std::memory_order_acq_rel);
        }
      }
    } guard{*this};
    const uint64_t slot = claimed & kTableNextMask;
    if (slot >= total) {
      guard.armed = false;
      const uint64_t prev = table_state_.fetch_sub(kTableActiveOne, std::memory_order_acq_rel);
      if (broken_.load(std::memory_order_acquire)) return InvokeResult::Waiting;
      if (output_->failed.load(std::memory_order_acquire)) return InvokeResult::Cancelled;
      if ((prev >> kTableActiveShift) == 1) return EnterTableEof(query);
      return InvokeResult::Waiting;
    }
    {
      auto& local = locals_[index];
      PrepareScratch(local.scratch, query);
      const auto batches = input_->table->batches();
      auto* const bound_counter = ReadAheadSettings().bound_by_steps.load(std::memory_order_relaxed);
      const size_t first_batch = table_slices_.empty() ? static_cast<size_t>(slot) : table_slices_[slot].batch;
      const uint32_t batch_count = table_slices_.empty() ? 1u : table_slices_[slot].batch_count;
      const uint64_t first_begin = table_slices_.empty() ? 0 : table_slices_[slot].begin;
      const uint64_t first_count = table_slices_.empty() ? batches[first_batch].num_rows() : table_slices_[slot].count;
      for (uint32_t bi = 0; bi < batch_count; ++bi) {
        const auto& batch = batches[first_batch + bi];
        RequireCanonicalBatch(batch);
        const uint64_t begin = bi == 0 ? first_begin : 0;
        const uint64_t count = bi == 0 ? first_count : batch.num_rows();
        if (bound_counter && begin == 0) bound_counter->fetch_add(1, std::memory_order_relaxed);
        std::optional<ProfileScope> work_phase;
        if (output_->op) work_phase.emplace(output_->op);
        // The batch is read where it is, unless a text has numbers that are enough here.
        std::optional<Batch> bound;
        if (reads_numbers_ && count == batch.num_rows()) bound = ImportBatch(budget_, resource_.get(), batch, false, needed_columns_, locals_.size());
        const auto columns = Columns(bound ? *bound : batch);
        if (output_->scan_op) {
          output_->scan_op->Input(count);
          output_->scan_op->Output(count);
        }
        remaining -= std::min(remaining, count);
        AddToSums(index, columns, begin, count);
      }
    }
    guard.armed = false;
    const uint64_t prev = table_state_.fetch_sub(kTableActiveOne, std::memory_order_acq_rel);
    if (broken_.load(std::memory_order_acquire)) return InvokeResult::Waiting;
    if (output_->failed.load(std::memory_order_acquire)) return InvokeResult::Cancelled;
    const bool drained = (prev & kTableNextMask) >= total;
    if (drained && (prev >> kTableActiveShift) == 1) return EnterTableEof(query);
    return drained ? InvokeResult::Waiting : InvokeResult::Ready;
  }

  // Adds the rows that pass the filter to the sums of this context. Of an aggregate without keys whose state no other context touches.
  void AddToSums(std::size_t index, std::span<const Column> columns, uint64_t begin, uint64_t count) {
    auto& local = locals_[index];
    local.scratch.place = 0;
    const KeptResults::SameColumns same(local.scratch);
    uint64_t reduced_rows = 0;
    if (decimal_product_ ? ReduceDecimal(local, columns, begin, count, index, reduced_rows)
                         : masked_reduction_ && ReduceMasked(local, columns, columns, begin, count, reduced_rows)) {
      if (output_->filter_op && count) {
        output_->filter_op->Input(count);
        if (reduced_rows) output_->filter_op->Output(reduced_rows);
      }
      if (output_->op && reduced_rows) output_->op->Input(reduced_rows);
      return;
    }
    const auto selection = Passing(index, columns, begin, count);
    if (const auto rows = selection ? selection->size() : count; output_->op && rows) output_->op->Input(rows);
    SizeScalarState(local);
    Accumulate(local.scratch, InputPlan(), columns, begin, count, selection, local.accumulators, local.decimals, collections_);
  }

  // Hands rows to the next step in this thread, if that can take them. After an error there this context does not end its input, so the
  // others cannot finish with what it has added by then.
  bool GiveRows(QueryState& query, std::size_t index, const Batch& rows) {
    const auto next = output_->taker.lock();
    if (!next || !next->Ready()) return false;
    output_->CountOutput(rows.num_rows());
    next->Take(query, index, rows);
    return locals_[index].goes_on = true;
  }
  static bool ForChannel() {
    return batches_for_channel.load(std::memory_order_relaxed) > 0 && batches_for_channel.fetch_sub(1, std::memory_order_relaxed) > 0;
  }
  bool NextTakesRows() const {
    const auto next = output_->taker.lock();
    return next && next->Ready();
  }
  // A step that leaves no row has nothing to hand over.
  InvokeResult GaveNothing(std::size_t index) {
    locals_[index].goes_on = NextTakesRows();
    return InvokeResult::Ready;
  }
  // Between two joins, a stage computes the key of the second one or takes the columns that are still needed.
  void GiveColumns(QueryState& query, std::size_t index, std::span<const Column> columns, uint64_t begin, uint64_t count) {
    const KeptResults::SameColumns same(locals_[index].scratch);
    const auto selection = Passing(index, columns, begin, count);
    const auto rows = selection ? selection->size() : count;
    if (output_->op && rows) output_->op->Input(rows);
    if (rows) GiveRows(query, index, Project(budget_, resource_.get(), locals_[index].scratch, *plan_, columns, begin, count, selection, true));
  }
  // The rows that pass the filter, or nothing if all do.
  Selection Passing(std::size_t index, std::span<const Column> columns, uint64_t begin, uint64_t count) {
    if (plan_->predicates.empty()) return {};
    auto& local = locals_[index];
    const auto selected = SelectRows(local.scratch, *plan_, columns, begin, count, local.selection, output_->filter_op);
    if (output_->filter_op && count) {
      output_->filter_op->Input(count);
      if (!selected.empty()) output_->filter_op->Output(selected.size());
    }
    return selected.size() == count ? Selection() : Selection(selected);
  }

  InvokeResult EnterScanEof(QueryState& query) {
    {
      StateLock lock(*this);
      if (output_->stopped) return InvokeResult::Finished;
      if (broken_) return InvokeResult::Waiting;
      if (output_->failed) return InvokeResult::Cancelled;
      if (!eof_) {
        eof_ = true;
        scan_eof_.store(true, std::memory_order_release);
      }
      if (!finished_) Finish(query);
      if (!finished_) return InvokeResult::OutputBlocked;
    }
    query.Wake();
    return InvokeResult::Ready;
  }

  // Lock-free scan and accumulation for unordered scalar aggregates over a scan (no groups,
  // LIMIT, runtime filters, spilling, distinct, or collections). Each context reads from `scan_`
  // and accumulates into its own `locals_[index]` without taking `mutex_`; the last context whose
  // acq_rel increment of `finished_inputs_` reaches `locals_.size()` synchronizes with all earlier
  // contexts and transitions once into EOF.
  InvokeResult InvokeDirectScanAgg(QueryState& query, std::size_t index,
                                   uint64_t& remaining, ScanWork& scan_work) {
    if (auto* const hook = ReadAheadSettings().on_direct_scan_agg_enter.load(std::memory_order_relaxed)) hook(index);
    if (output_->stopped.load(std::memory_order_acquire)) return InvokeResult::Finished;
    if (broken_.load(std::memory_order_acquire)) return InvokeResult::Waiting;
    if (output_->failed.load(std::memory_order_acquire)) return InvokeResult::Cancelled;
    if (direct_finished_[index]) return InvokeResult::Waiting;
    if (scan_->IsReading(index) || scan_->HasToRest(query, index)) return InvokeResult::Waiting;
    auto& local = locals_[index];
    struct FailGuard {
      Pipeline& self;
      bool armed = true;
      ~FailGuard() {
        if (armed) self.broken_.store(true, std::memory_order_release);
      }
    } guard{*this};
    PrepareScratch(local.scratch, query);
    std::optional<ProfileScope> work_phase;
    if (!plan_->predicates.empty()) {
      scan_work.runtime_filters = {};
      scan_work.fused_reduction = decimal_product_.has_value() || masked_reduction_;
      scan_work.filter_plan = plan_.get();
      scan_work.scratch = &local.scratch;
      scan_work.selection = &local.selection;
    }
    if (output_->scan_op) work_phase.emplace(output_->scan_op);
    auto next = NextScanned(query, index, remaining, scan_work);
    if (work_phase) {
      if (next.status == ScanStatus::Ready) work_phase->SwitchWork(*output_->op);
      else work_phase.reset();
    }
    if (auto* scan = output_->scan_op; scan && (next.status == ScanStatus::Ready || next.status == ScanStatus::Skipped)) {
      scan->Input(next.rows - next.hidden);
      if (output_->filter_op) scan->Output(next.rows - next.hidden);
    }
    if (next.summary) {
      AddSummary(local, *next.summary, next.rows);
      if (auto* op = output_->filter_op ? output_->filter_op : output_->scan_op) op->Output(next.rows);
      if (output_->op) output_->op->Input(next.rows);
    }
    if (next.status == ScanStatus::Skipped) {
      if (output_->filter_op) output_->filter_op->Input(next.rows - next.hidden);
      guard.armed = false;
      remaining -= std::min(remaining, next.rows);
      return InvokeResult::Ready;
    }
    if (next.status != ScanStatus::Ready) {
      guard.armed = false;
      if (next.status == ScanStatus::Finished) {
        direct_finished_[index] = true;
        local.finished = true;
        if (finished_inputs_.fetch_add(1, std::memory_order_acq_rel) + 1 == contexts_)
          return EnterScanEof(query);
        return InvokeResult::Waiting;
      }
      if (next.status == ScanStatus::Yield) {
        scan_work.read_bytes = 0;
        return InvokeResult::Ready;
      }
      return InvokeResult::Waiting;
    }
    if (!next.rows || next.rows > remaining)
      throw EngineError(ErrorCode::Internal, "scan batch exceeds invocation row budget or is empty");
    uint64_t count = next.rows;
    const uint64_t filter_input = next.rows - next.hidden;
    std::span<const Column> columns = next.columns;
    Selection selection;
    local.scratch.place = next.ordinal;
    remaining -= count;
    bool reduced = false, borrowed_output = false;
    uint64_t reduction_rows = 0;
    if (!next.selection && decimal_product_) {
      reduced = ReduceDecimal(local, columns, 0, count, index, reduction_rows);
    } else if (!next.selection && masked_reduction_) {
      if (auto borrowed = scan_->BorrowOutput(index, count)) {
        const auto filters = columns;
        columns = *borrowed;
        reduced = ReduceMasked(local, filters, columns, 0, count, reduction_rows);
        if (!reduced)
          selection = SelectRows(local.scratch, *plan_, filters, 0, count, local.selection, output_->filter_op);
        borrowed_output = true;
      }
    }
    if (!reduced && !borrowed_output && (next.selection || !plan_->predicates.empty())) {
      const auto selected = next.selection ? *next.selection :
          SelectRows(local.scratch, *plan_, columns, 0, count, local.selection, output_->filter_op);
      const auto hydrated = [&] {
        ProfileScope scan(output_->scan_op);
        return scan_->Hydrate(index, count, selected);
      }();
      columns = hydrated.columns;
      if (hydrated.compacted) count = selected.size();
      else selection = selected;
    }
    const auto survivors = reduced ? reduction_rows : selection ? selection->size() : count;
    if (filter_input && output_->scan_op) {
      if (output_->filter_op) {
        output_->filter_op->Input(filter_input);
        if (survivors) output_->filter_op->Output(survivors);
      } else if (survivors) output_->scan_op->Output(survivors);
    }
    if (output_->op && survivors) output_->op->Input(survivors);
    if (!reduced) {
      SizeScalarState(local);
      Accumulate(local.scratch, InputPlan(), columns, 0, count,
                 selection, local.accumulators, local.decimals, collections_);
    }
    if (texts_) NoteScanned(scan_work, filter_input, index, local, nullptr);
    guard.armed = false;
    return InvokeResult::Ready;
  }

  // What a context of the direct path has to do before it takes more rows, if anything.
  std::optional<InvokeResult> BeforeMoreRows(QueryState& query, size_t index) {
    auto& local = locals_[index];
    auto* const gathered = gathered_ ? &(*gathered_)[index] : nullptr;
    if (output_->stopped.load(std::memory_order_acquire)) {
      ordered_.DirectSlot(index).reset();
      if (gathered) gathered->Clear();
      return InvokeResult::Finished;
    }
    if (output_->failed.load(std::memory_order_acquire)) {
      ordered_.DirectSlot(index).reset();
      if (gathered) gathered->Clear();
      return InvokeResult::Cancelled;
    }
    if (!scan_ && !direct_table_rows_) {
      std::lock_guard output_lock(output_->mutex);
      if (output_->failed) return InvokeResult::Cancelled;
      if (!output_->finished) {
        output_->finished = true;
        output_->Notify();
      }
      return InvokeResult::Finished;
    }
    PrepareScratch(local.scratch, query);
    auto& pending = ordered_.DirectSlot(index);
    if (pending) {
      std::lock_guard output_lock(output_->mutex);
      if (output_->failed) {
        pending.reset();
        return InvokeResult::Cancelled;
      }
      if (output_->Full()) return output_->BlockProducer();
      ProfileScope publish(output_->op);
      output_->CountOutput(pending->num_rows());
      output_->PushBatch(std::move(*pending), ordered_.DirectOrdinal(index));
      pending.reset();
      output_->Notify();
      return InvokeResult::Ready;
    }
    if (gathered && gathered->publishing) {
      const auto result = PublishGathered(*gathered);
      if (result != InvokeResult::Ready || !gathered->ended) return result;
      return FinishDirectInput(local);
    }
    if (local.finished) {
      if (finished_inputs_.load(std::memory_order_acquire) < Readers()) return InvokeResult::Waiting;
      std::lock_guard output_lock(output_->mutex);
      if (output_->failed) return InvokeResult::Cancelled;
      if (output_->finished) return InvokeResult::Finished;
      if (output_->batch) {
        output_->producer_blocked = true;
        return InvokeResult::OutputBlocked;
      }
      output_->finished = true;
      output_->Notify();
      return InvokeResult::Finished;
    }
    return {};
  }

  InvokeResult InvokeDirectUnordered(QueryState& query, std::size_t index,
                                     uint64_t& remaining, ScanWork& scan_work) {
    if (const auto result = BeforeMoreRows(query, index)) return *result;
    auto& local = locals_[index];
    auto* const gathered = gathered_ ? &(*gathered_)[index] : nullptr;
    auto& pending = ordered_.DirectSlot(index);
    if (scan_->HasToRest(query, index)) return InvokeResult::Waiting;
    std::optional<ProfileScope> work_phase;
    if (!plan_->predicates.empty() || !runtime_filters_.empty() || (output_->cutoff && !output_->cutoff->is_text())) {
      scan_work.runtime_filters = runtime_filters_;
      scan_work.key_trials = KeyTrialsOf(local);
      scan_work.fused_reduction = false;
      scan_work.filter_plan = plan_.get();
      scan_work.scratch = &local.scratch;
      scan_work.selection = &local.selection;
    }
    if (output_->scan_op) work_phase.emplace(output_->scan_op);
    auto next = NextScanned(query, index, remaining, scan_work);
    if (work_phase) {
      if (next.status == ScanStatus::Ready) work_phase->SwitchWork(*output_->op);
      else work_phase.reset();
    }
    if (auto* scan = output_->scan_op; scan && (next.status == ScanStatus::Ready || next.status == ScanStatus::Skipped)) {
      scan->Input(next.rows - next.hidden);
      if (output_->filter_op) scan->Output(next.rows - next.hidden);
    }
    JudgeKeys(local);
    if (next.status == ScanStatus::Skipped) {
      if (output_->filter_op) output_->filter_op->Input(next.rows - next.hidden);
      remaining -= std::min(remaining, next.rows);
      return GaveNothing(index);
    }
    if (next.status != ScanStatus::Ready) {
      if (next.status == ScanStatus::Finished) {
        if (gathered && !gathered->batches.empty()) {
          gathered->ended = true;
          if (const auto result = PublishGathered(*gathered); result != InvokeResult::Ready) return result;
        }
        return FinishDirectInput(local);
      }
      if (next.status == ScanStatus::Yield) {
        scan_work.read_bytes = 0;
        return InvokeResult::Ready;
      }
      // The application can take any time for its read, and these rows can be all that the query still needs. Then
      // only they can end the read.
      if (gathered && !gathered->batches.empty() && input_->scan->ReadsHostFiles() && !query.HasOutstandingIO(RunningContext(index)))
        if (const auto result = PublishGathered(*gathered); result != InvokeResult::Ready) return result;
      return InvokeResult::Waiting;
    }
    if (!next.rows || next.rows > remaining)
      throw EngineError(ErrorCode::Internal, "scan batch exceeds invocation row budget or is empty");
    uint64_t count = next.rows;
    const uint64_t filter_input = next.rows - next.hidden;
    std::span<const Column> columns = next.columns;
    Selection selection;
    std::optional<std::span<const uint32_t>> source_rows;
    bool hydrated_compacted = false;
    remaining -= count;
    if (next.selection || !plan_->predicates.empty()) {
      const auto selected = next.selection ? *next.selection :
          SelectRows(local.scratch, *plan_, columns, 0, count, local.selection, output_->filter_op);
      source_rows = selected;
      const auto hydrated = [&] {
        ProfileScope scan(output_->scan_op);
        return scan_->Hydrate(index, count, selected);
      }();
      columns = hydrated.columns;
      hydrated_compacted = hydrated.compacted;
      if (hydrated.compacted) count = selected.size();
      else selection = selected;
      if (!payload_filters_.empty()) {
        const auto tested = selection ? selection->size() : count;
        selection = SelectPayload(columns, count, selection, local.payload_rows);
        if (auto* scan = output_->scan_op) {
          ProfileSlot::Add(scan->op.runtime_filter_rows_in, tested);
          ProfileSlot::Add(scan->op.runtime_filter_rows_pruned, tested - selection->size());
        }
      }
    }
    const auto survivors = selection ? selection->size() : count;
    if (filter_input && output_->scan_op) {
      if (output_->filter_op) {
        output_->filter_op->Input(filter_input);
        if (survivors) output_->filter_op->Output(survivors);
      } else if (survivors) output_->scan_op->Output(survivors);
    }
    if (output_->op && survivors) output_->op->Input(survivors);
    if (!survivors) {
      // Without this, a guess that is far too high would make small batches for as long as no row is left.
      if (texts_) NoteScanned(scan_work, filter_input, index, local, nullptr);
      return GaveNothing(index);
    }
    std::optional<Column> row_positions;
    if (plan_->emit_row_position)
      row_positions.emplace(MakePositionColumn(next.ordinal, count, source_rows, hydrated_compacted, selection));
    auto result = Project(budget_, resource_.get(), local.scratch, *plan_, columns,
                          0, count, selection, output_->internal_sink, std::move(row_positions), false, output_->stored != nullptr);
    if (output_->stored) result = StoreForTable(result);
    if (texts_) NoteScanned(scan_work, filter_input, index, local, &result);
    if (!ForChannel() && GiveRows(query, index, result)) return InvokeResult::Ready;
    if (gathered && result.num_rows() < Gathered::small_batch) {
      uint64_t bytes = 0;
      // A batch that lost no row to the filter can be a view of its page, and keeps all of it.
      for (const auto& c : Columns(result)) bytes += c.values.capacity() + c.offsets.capacity() + c.validity.capacity();
      if (bytes < Gathered::max_bytes) {
        gathered->rows += result.num_rows();
        gathered->bytes += bytes;
        gathered->batches.push_back(std::move(result));
        if (gathered->batches.size() < gathered->wanted && gathered->rows < Gathered::max_rows &&
            gathered->bytes < Gathered::max_bytes) return InvokeResult::Ready;
        gathered->wanted = std::min(2 * gathered->wanted, Gathered::max_batches);
        return PublishGathered(*gathered);
      }
    }
    std::lock_guard output_lock(output_->mutex);
    if (output_->failed) return InvokeResult::Cancelled;
    if (output_->Full()) {
      pending = std::move(result);
      ordered_.DirectOrdinal(index) = next.ordinal;
      return output_->BlockProducer();
    }
    output_->CountOutput(result.num_rows());
    output_->PushBatch(std::move(result), next.ordinal);
    output_->Notify();
    return InvokeResult::Ready;
  }

  // The same for a table in memory instead of a scan. Each step takes the next slice of it, and no lock for that.
  InvokeResult InvokeDirectTableRows(QueryState& query, size_t index, uint64_t& remaining) {
    if (const auto result = BeforeMoreRows(query, index)) return *result;
    auto& local = locals_[index];
    auto& gathered = (*gathered_)[index];
    const auto place = next_slice_.fetch_add(1, std::memory_order_relaxed);
    if (place >= TableSlices()) {
      if (!gathered.batches.empty()) {
        gathered.ended = true;
        if (const auto result = PublishGathered(gathered); result != InvokeResult::Ready) return result;
      }
      return FinishDirectInput(local);
    }
    const auto slice = SliceAt(place);
    const auto batches = input_->table->batches();
    bool large = false;
    for (uint32_t i = 0; i < slice.batch_count; ++i) {
      Work work{batches[slice.batch + i], i ? 0 : slice.begin, i ? batches[slice.batch + i].num_rows() : slice.count};
      if (!work.count) continue;
      Bind(work);
      std::optional<ProfileScope> work_phase;
      if (output_->op) work_phase.emplace(output_->op);
      const auto columns = Columns(work.input);
      if (output_->scan_op) {
        output_->scan_op->Input(work.count);
        output_->scan_op->Output(work.count);
      }
      remaining -= std::min(remaining, work.count);
      const KeptResults::SameColumns same(local.scratch);
      const auto selection = Passing(index, columns, work.begin, work.count);
      const auto rows = selection ? selection->size() : work.count;
      if (!rows) continue;
      if (output_->op) output_->op->Input(rows);
      auto result = Project(budget_, resource_.get(), local.scratch, *plan_, columns, work.begin, work.count, selection, true, {}, true);
      if (!ForChannel() && GiveRows(query, index, result)) continue;
      uint64_t bytes = 0;
      for (const auto& c : Columns(result)) bytes += c.values.capacity() + c.offsets.capacity() + c.validity.capacity();
      large = large || result.num_rows() >= Gathered::small_batch || bytes >= Gathered::max_bytes;
      gathered.rows += result.num_rows();
      gathered.bytes += bytes;
      gathered.batches.push_back(std::move(result));
    }
    if (gathered.batches.empty()) return GaveNothing(index);
    // Large ones go on as they are.
    if (large) gathered.publishing = true;
    else if (gathered.batches.size() < gathered.wanted && gathered.rows < Gathered::max_rows && gathered.bytes < Gathered::max_bytes)
      return InvokeResult::Ready;
    else gathered.wanted = std::min(2 * gathered.wanted, Gathered::max_batches);
    return PublishGathered(gathered);
  }

  struct Local {
    explicit Local(std::pmr::memory_resource* resource)
        : scratch(resource), selection(resource), payload_rows(resource), key_trials(resource), accumulators(resource), decimals(resource),
          collection_blocks(resource) {}
    KernelScratch scratch;
    std::pmr::vector<uint32_t> selection, payload_rows;
    double filter_bytes = 0;  // The texts that a scan built to test a row of its last filter batch.
    std::pmr::vector<KeyTrial> key_trials;
    std::pmr::vector<Accumulator> accumulators;
    std::pmr::vector<DecimalSum> decimals;
    std::pmr::vector<std::pmr::vector<std::pmr::string>> collection_blocks;
    bool finished = false, pruning = false;
    bool goes_on = false;  // Nobody else has to hear of the last step, see GiveRows.
    // Batches of a table that the context has taken and could not join. Each of its next steps hands on one. Until then it counts as
    // active.
    std::span<const Batch> apart;
    uint64_t apart_ordinal = 0, apart_place = 0;
  };

  // A filter can leave a few rows of every page. Handed on as they are, each of
  // those batches takes the lock of every join and grouping after the scan. A
  // context gathers them and hands them on as one, once it has max_rows,
  // max_bytes or the number of batches it waits for. That number is one at first
  // and doubles each time, so a query that can stop early reads at most about
  // twice what it needed.
  struct Gathered {
    static constexpr uint64_t small_batch = 2048, max_rows = 4096, max_bytes = 1 << 20;
    static constexpr size_t max_batches = 64;
    explicit Gathered(std::pmr::memory_resource* resource) : batches(resource) {}
    void Clear() {
      batches.clear();
      rows = bytes = published = 0;
      publishing = false;
    }
    std::pmr::vector<Batch> batches;
    uint64_t rows = 0, bytes = 0;
    size_t published = 0, wanted = 1;
    // The context is handing its batches on, and its input has ended.
    bool publishing = false, ended = false;
  };

  // What a row that comes out takes, without the bytes of its texts.
  uint64_t FixedRowBytes() const {
    uint64_t bytes = 1;
    for (const auto& field : plan_->schema.fields)
      bytes += 1 + (field.type.has_byte_offsets() ? field.type.offset_width() : (ValueBitWidth(field.type) + 7) / 8);
    return bytes;
  }
  // Whether the texts that come out are those of the input, each at most once. Then they are no longer than what the stage reads.
  bool HandsOnTexts() const {
    if (texts_ && texts_->made) return false;
    std::vector<bool> seen(input_->schema.fields.size());
    return std::ranges::all_of(plan_->values, [&](const auto& value) {
      if (!HoldsText(value->type)) return true;
      if (value->op != Op::Column || seen[value->column]) return false;
      seen[value->column] = true;
      return true;
    });
  }
  // What this context knows of the filters by key, if a join can do without one of them.
  std::span<KeyTrial> KeyTrialsOf(Local& local) const {
    if (std::ranges::none_of(key_worth_, [](const auto& key) { return key.trial_rows.has_value(); })) return {};
    if (local.key_trials.empty()) local.key_trials.resize(key_worth_.size());
    return local.key_trials;
  }
  // Decides after enough rows if a filter is worth its time. If not, many more rows pass without a test. Later ones are tested again, because
  // the keys can lie in another order there.
  void JudgeKeys(Local& local) const {
    constexpr uint64_t kRest = 16;
    for (size_t k = 0; k < local.key_trials.size(); ++k) {
      auto& trial = local.key_trials[k];
      const auto& key = key_worth_[k];
      if (!key.trial_rows || !trial.tested || trial.tested < *key.trial_rows) continue;
      trial = {.rest = trial.left_out * key.worth < trial.tested ? kRest * std::max<uint64_t>(*key.trial_rows, 1) : 0};
    }
  }
  // Whether the next step takes small batches as one, and there is memory for it.
  bool GathersRows() const {
    return output_->accepts_gathered && budget_->state()->limit / locals_.size() >= (64u << 20) &&
           std::ranges::none_of(plan_->schema.fields, [](const auto& field) { return field.type.is_nested(); });
  }
  void MakeGathered(size_t contexts) {
    gathered_ = std::make_unique<std::pmr::vector<Gathered>>(resource_.get());
    gathered_->reserve(contexts);
    for (size_t i = 0; i < contexts; ++i) gathered_->emplace_back(resource_.get());
  }

  // The rows of all these batches in one, or nothing if the budget has no room for a copy.
  std::optional<Batch> Combine(std::span<const Batch> batches, uint64_t count) {
    try {
      std::pmr::vector<SortRow> rows(resource_.get());
      rows.reserve(count);
      for (size_t b = 0; b < batches.size(); ++b)
        for (uint64_t row = 0; row < batches[b].num_rows(); ++row) rows.push_back({b, row});
      const auto is_coded = [&](size_t c) { return std::ranges::any_of(batches, [&](const auto& batch) { return Dictionary(Columns(batch)[c]) != nullptr; }); };
      const auto& fields = plan_->schema.fields;
      std::pmr::vector<size_t> coded(resource_.get());
      for (size_t c = 0; c < fields.size(); ++c) if (is_coded(c)) coded.push_back(c);
      if (coded.empty()) return MaterializeRows(budget_, resource_.get(), plan_->schema, batches, rows, true);
      return CombineCoded(batches, rows, coded);
    } catch (const EngineError& error) {
      if (error.code() != ErrorCode::ResourceLimit) throw;
      return {};
    }
  }

  // The same if some texts come as codes. Those of one dictionary stay codes, and are copied as the numbers that they are. Codes of
  // several dictionaries, as at the end of a row group, become texts.
  Batch CombineCoded(std::span<const Batch> batches, std::span<const SortRow> rows, std::span<const size_t> coded) {
    auto schema = plan_->schema;
    std::pmr::vector<bool> stays(schema.fields.size(), resource_.get());
    for (const auto c : coded) {
      const auto& first = Columns(batches.front())[c];
      stays[c] = std::ranges::all_of(batches, [&](const auto& batch) { return Dictionary(Columns(batch)[c]) && Columns(batch)[c].children == first.children; });
      if (stays[c]) schema.fields[c].type = Type::Int32;
    }
    std::pmr::vector<Batch> plain(resource_.get());
    plain.reserve(batches.size());
    for (const auto& batch : batches) {
      std::pmr::vector<Column> columns(Columns(batch).begin(), Columns(batch).end(), resource_.get());
      for (const auto c : coded) {
        if (stays[c]) columns[c].children.reset();
        else columns[c] = MakeStrings(budget_, batch.num_rows(), schema.fields[c].type.offset_width(), [view = StringColumnView(columns[c])](size_t row) { return view.Get(row); });
      }
      plain.push_back(MakeSinkBatch(budget_, schema, batch.num_rows(), columns));
    }
    const auto combined = MaterializeRows(budget_, resource_.get(), schema, plain, rows, true);
    std::pmr::vector<Column> columns(Columns(combined).begin(), Columns(combined).end(), resource_.get());
    for (const auto c : coded) if (stays[c]) columns[c].children = Columns(batches.front())[c].children;
    return MakeSinkBatch(budget_, plan_->schema, rows.size(), columns);
  }

  // Rows of an ordered scan that a context has read one after the other and holds back, to hand
  // them on as one batch. Every batch takes a turn at each join above, and most have a few rows.
  // The pieces are under mutex_, so that any context can hand them on when their turn has come.
  struct Held {
    static constexpr uint64_t small_batch = 2048, max_rows = 4096, max_bytes = 1 << 20;
    static constexpr size_t max_pieces = 64;
    // `extent` source rows from `ordinal` on, and those that passed the filter, if any did.
    struct Piece {
      std::optional<Batch> batch;
      uint64_t ordinal, extent, bytes;
    };
    explicit Held(std::pmr::memory_resource* resource) : pieces(resource) {}
    std::pmr::vector<Piece> pieces;
    uint64_t rows = 0, bytes = 0;
    // Only their own context reads these. The pieces go out before it reads on; they go out one by
    // one, because there was no room for a copy; it has no more to read.
    bool due = false, apart = false, ended = false;
  };

  // Ends a step of a context that holds rows back. It has read `extent` source rows, of which `batch`
  // passed the filter.
  void HoldBack(QueryState& query, size_t slot, Held& held, std::optional<Batch> batch, uint64_t ordinal,
                uint64_t extent, bool end_of_group) {
    auto& pieces = held.pieces;
    const uint64_t rows = batch ? batch->num_rows() : 0;
    uint64_t bytes = 0;
    // A batch that lost no row to the filter can be a view of its page, and keeps all of it.
    if (batch)
      for (const auto& c : Columns(*batch)) bytes += c.values.capacity() + c.offsets.capacity() + c.validity.capacity();
    const bool last = rows >= Held::small_batch || bytes >= Held::max_bytes || end_of_group;
    StateLock lock(*this);
    const bool follows = !pieces.empty() && pieces.back().ordinal + pieces.back().extent == ordinal;
    // What is held goes out now, and the new piece stays, unless they fit together.
    size_t count = 0;
    if (!pieces.empty() && (!follows || (held.rows && (held.rows + rows > Held::max_rows ||
                                                       held.bytes + bytes > Held::max_bytes || pieces.size() == Held::max_pieces))))
      count = pieces.size();
    if (follows && !count && (!batch || !pieces.back().batch)) {
      pieces.back().extent += extent;
      if (batch) {
        pieces.back().batch = std::move(batch);
        pieces.back().bytes = bytes;
      }
    } else {
      pieces.push_back({std::move(batch), ordinal, extent, bytes});
    }
    held.rows += rows;
    held.bytes += bytes;
    if (count) held.due = last;
    // A range without matches needs no slot for long, and others can go on after it.
    else if (last || !held.rows) count = pieces.size();
    HandOn(query, slot, held, count, lock, true);
  }

  // Publishes the first `count` pieces as one batch, once all rows before them are out.
  void HandOn(QueryState& query, size_t slot, Held& held, size_t count, std::unique_lock<std::mutex>& lock, bool end_step) {
    auto& pieces = held.pieces;
    // Freed after the lock is released, because that can run host code or a cancel hook.
    std::pmr::vector<typename Held::Piece> taken(resource_.get());
    std::pmr::vector<Batch> batches(resource_.get());
    std::optional<Batch> batch;
    // Other contexts can have handed on some of them meanwhile.
    count = std::min(count, pieces.size());
    if (held.apart) count = std::min<size_t>(count, 1);
    if (count) {
      taken.assign(std::make_move_iterator(pieces.begin()), std::make_move_iterator(pieces.begin() + count));
      pieces.erase(pieces.begin(), pieces.begin() + count);
      const auto ordinal = taken.front().ordinal;
      uint64_t extent = 0, rows = 0, bytes = 0;
      for (const auto& piece : taken) {
        extent += piece.extent;
        bytes += piece.bytes;
        if (piece.batch) {
          rows += piece.batch->num_rows();
          batches.push_back(*piece.batch);
        }
      }
      held.rows -= rows;
      held.bytes -= bytes;
      if (batches.size() > 1) {
        lock.unlock();
        batch = Combine(batches, rows);
        lock.lock();
      } else if (!batches.empty()) {
        batch = std::move(batches.front());
      }
      if (!batch && batches.size() > 1) {
        held.rows += rows;
        held.bytes += bytes;
        pieces.insert(pieces.begin(), std::make_move_iterator(taken.begin()), std::make_move_iterator(taken.end()));
        held.apart = held.due = true;
      } else {
        ordered_.Reserve(slot, ordinal, extent);
        const auto held_bytes = ahead_ && batch ? FollowConsumer(ordinal, *batch) : 0;
        ordered_.Publish(slot, std::move(batch), held_bytes);
      }
    }
    if (pieces.empty()) held.due = held.apart = false;
    bool wake = TakeWaiting(DrainOrdered());
    if (end_step) {
      --active_;
      // A step counts as a batch until it ends, so others can have waited for its room.
      if ((eof_ && !active_) || std::exchange(ordered_waiting_, false)) wake = true;
    }
    lock.unlock();
    if (wake) query.Wake();
  }

  // Hands on the next piece that is held back, if its turn has come and the consumer has nothing to do.
  // While it has, its own context can still combine the piece with those that follow. A consumer that keeps
  // all rows leaves batches in the channel until it is full, so they do not say that it has something to do.
  // If the piece waited for them, both could wait for each other.
  bool PushHeld() {
    const auto turn = std::ranges::find_if(*held_, [&](const Held& held) {
      return !held.pieces.empty() && held.pieces.front().ordinal == ordered_.next();
    });
    if (turn == held_->end()) return false;
    auto& piece = turn->pieces.front();
    if (piece.batch) {
      std::lock_guard output_lock(output_->mutex);
      if (output_->failed || output_->Unread() || output_->Full()) return false;
      ProfileScope publish(output_->op);
      turn->rows -= piece.batch->num_rows();
      turn->bytes -= piece.bytes;
      output_->CountOutput(piece.batch->num_rows());
      output_->PushBatch(std::move(*piece.batch), piece.ordinal);
      output_->Notify();
    }
    ordered_.Advance(piece.extent);
    turn->pieces.erase(turn->pieces.begin());
    return true;
  }

  InvokeResult PublishGathered(Gathered& gathered) {
    ProfileScope publish(output_->op);
    if (!gathered.publishing) {
      gathered.publishing = true;
      if (gathered.batches.size() > 1) {
        // Without room for the copy, hand the batches on as they are.
        if (auto combined = Combine(gathered.batches, gathered.rows)) {
          gathered.batches.clear();
          gathered.batches.push_back(std::move(*combined));
        }
      }
    }
    {
      std::lock_guard output_lock(output_->mutex);
      if (!output_->failed) {
        for (; gathered.published < gathered.batches.size(); ++gathered.published) {
          if (output_->Full()) return output_->BlockProducer();
          auto& batch = gathered.batches[gathered.published];
          output_->CountOutput(batch.num_rows());
          output_->PushBatch(std::move(batch));
          output_->Notify();
        }
      }
    }
    const bool failed = output_->failed.load(std::memory_order_acquire);
    gathered.Clear();
    return failed ? InvokeResult::Cancelled : InvokeResult::Ready;
  }

  // How many contexts come to this stage.
  size_t Readers() const { return output_->joined ? output_->joined->load(std::memory_order_acquire) : locals_.size(); }
  InvokeResult FinishDirectInput(Local& local) {
    local.finished = true;
    if (finished_inputs_.fetch_add(1, std::memory_order_acq_rel) + 1 < Readers()) return InvokeResult::Waiting;
    std::lock_guard output_lock(output_->mutex);
    if (output_->failed) return InvokeResult::Cancelled;
    if (output_->batch) {
      output_->producer_blocked = true;
      return InvokeResult::OutputBlocked;
    }
    output_->finished = true;
    output_->Notify();
    return InvokeResult::Finished;
  }

  Column MakePositionColumn(uint64_t slice_ordinal, uint64_t count,
                            std::optional<std::span<const uint32_t>> source_rows,
                            bool hydrated_compacted, Selection selection) const {
    const auto out_rows = selection ? selection->size() : count;
    auto buffer = MutableBuffer::Allocate(budget_, CheckedSize(out_rows, sizeof(uint64_t)));
    auto* out = reinterpret_cast<uint64_t*>(buffer.data());
    if (source_rows) {
      if (hydrated_compacted && selection) {
        for (size_t i = 0; i < out_rows; ++i) out[i] = slice_ordinal + (*source_rows)[(*selection)[i]];
      } else if (hydrated_compacted) {
        for (size_t i = 0; i < out_rows; ++i) out[i] = slice_ordinal + (*source_rows)[i];
      } else {
        for (size_t i = 0; i < out_rows; ++i) out[i] = slice_ordinal + (*selection)[i];
      }
    } else {
      for (size_t i = 0; i < out_rows; ++i) out[i] = slice_ordinal + i;
    }
    return {std::move(buffer).Freeze(), {}};
  }
  struct PayloadFilter {
    size_t column;
    KeyLanes lanes;
    const RuntimeFilter* filter;
  };
  std::span<const uint32_t> SelectPayload(std::span<const Column> columns, uint64_t count,
      Selection rows, std::pmr::vector<uint32_t>& output) const {
    ProfileScope filter(output_->filter_op ? output_->filter_op : output_->scan_op);
    output.clear();
    const auto size = rows ? rows->size() : count;
    output.reserve(size);
    for (size_t i = 0; i < size; ++i) {
      const auto row = rows ? (*rows)[i] : static_cast<uint32_t>(i);
      const bool keep = std::ranges::all_of(payload_filters_, [&](const PayloadFilter& key) {
        const auto& column = columns[key.column];
        const auto offset = column.offset + row;
        if (column.validity.size() && !(uint8_t(column.validity.data()[offset / 8]) & (1u << (offset % 8))))
          return false;
        return key.filter->Contains(key.lanes.Load(column.values.data() + offset * key.lanes.width));
      });
      if (keep) output.push_back(row);
    }
    return output;
  }
  bool ReduceDecimal(Local& local, std::span<const Column> columns, uint64_t begin,
                     uint64_t count, std::size_t context, uint64_t& matched) {
    if (!count) return true;
    const auto& product = *decimal_product_;
    if (!scan_ && (!columns[product.left_column].value_width || !columns[product.right_column].value_width))
      return false;
    const auto ranges = BindRanges(*plan_, columns, begin);
    if (ranges.predicates != plan_->predicates.size()) return false;
    if (local.accumulators.empty()) local.accumulators.resize(1);
    if (local.decimals.empty()) local.decimals.resize(1);
    if (scan_) {
      auto factors = scan_->ReadNarrowDecimalOutput(context, count);
      if (!factors) return false;
      columns = *factors;
    }
    const auto accumulate = [&]<bool profile>() {
      return product.Accumulate<profile>(ranges, columns[product.left_column], columns[product.right_column],
                                          begin, count, local.decimals[0], local.accumulators[0]);
    };
    if (output_->filter_op) {
      ProfileScope fused(output_->filter_op, "FilterAggregate.PartialSum", ProfilePhase::Fused);
      fused.rows = matched = accumulate.template operator()<true>();
    } else {
      accumulate.template operator()<false>();
    }
    return true;
  }

  bool ReduceMasked(Local& local, std::span<const Column> filters,
                    std::span<const Column> output, uint64_t begin, uint64_t count, uint64_t& matched) {
    if (!count) return true;
    // The pruned filter and output column indices occupy separate spaces.
    const auto& predicate = *plan_->predicates[0];
    const auto& value = *plan_->values[0]->left;
    const auto& p = filters[predicate.left->column];
    const auto& left = output[value.left->column];
    const auto& right = output[value.right->column];
    if (p.validity.size() || left.validity.size() || right.validity.size() ||
        p.value_width || left.value_width || right.value_width) return false;
    const auto* const x = left.values.data() + (left.offset + begin) * 8;
    const auto* const y = right.values.data() + (right.offset + begin) * 8;
    // The usual way finds out whether such a row passes the filter.
    if (AnyOverflow(false, false, x, y, count)) return false;
    if (local.accumulators.empty()) local.accumulators.resize(1);
    ProfileScope fused(output_->filter_op, "FilterAggregate.PartialSum", ProfilePhase::Fused);
    const auto result = FilterSumInt64(p.values.data() + (p.offset + begin) * 8, x, y,
        count, predicate.right->value, predicate.op == Op::Less);
    fused.rows = matched = result.count;
    AddExact(local.accumulators[0], result.sum, result.count != 0);
    return true;
  }
  struct Work {
    Batch input;
    uint64_t begin, count;
    uint64_t place = 0;  // See KernelScratch.
    std::span<const Batch> following{};  // More whole batches of a table, for the same step.
    bool unbound = false;                // All of these are still the batches of the table. See unbound_.
    bool joined = false;                 // The step copies them into one, and `following` has the first one too.
    uint64_t ordinal = 0;                // Of the first batch, for the order of what a stage hands on.
  };

  // What the stage makes for each row, beside the columns that it passes on. Nobody knows how long texts and lists will be.
  uint64_t MadeRowBytes() const {
    uint64_t bytes = 0;
    if (!plan_->aggregate)
      for (const auto& value : plan_->values)
        if (const auto& type = value->type; value->op != Op::Column)
          bytes += type.is_nested() ? 2 * sizeof(int64_t) : type.has_byte_offsets() ? type.offset_width() : (ValueBitWidth(type) + 7) / 8;
    return bytes;
  }
  bool MemoryIsShort() const { return budget_->state()->Used() > budget_->state()->limit / 4; }
  // Whether the batches of this stage go to another one that needs all rows.
  bool HandsOn() const { return !plan_->aggregate && !collect_ && output_->internal_sink && ReadsAhead(); }
  // Whether a step joins two batches of the table or more, on average.
  bool JoinsSeveral() const { return joined_rows_ && joined_rows_ * input_->table->batches().size() >= 2 * input_->table->num_rows(); }
  // Sets how many rows of a table a step joins, if its batches are small. See SmallBytes().
  void ChooseJoins() {
    const auto batches = input_->table->batches();
    const auto rows = input_->table->num_rows();
    if (batches.size() < kManyBatches || !rows) return;
    uint64_t bits = 0, texts = 0;  // Of a row without texts, and of all texts.
    double densest = 0;            // The most bytes of texts for each row that a batch has.
    for (size_t c = 0; c < needed_columns_.size(); ++c) {
      const auto& type = input_->schema.fields[c].type;
      if (needed_columns_[c] == Needed::No) continue;
      if (type.is_nested()) return;
      bits += 8 + (type.has_byte_offsets() ? 8 * type.offset_width() : ValueBitWidth(type));  // As ColumnRangeBytes counts.
    }
    for (const auto& batch : batches) {
      const auto bytes = NeededTexts(batch);
      texts += bytes;
      if (batch.num_rows()) densest = std::max(densest, static_cast<double>(bytes) / static_cast<double>(batch.num_rows()));
    }
    const auto text = static_cast<double>(texts) / static_cast<double>(rows), row_bytes = static_cast<double>(bits) / 8 + text;
    const auto& budget = *budget_->state();
    // A filter copies the rows that pass, so nobody keeps the others.
    const bool copies_stay = output_->kept_tables && plan_->predicates.empty();
    if (row_bytes * static_cast<double>(rows) > static_cast<double>(SmallBytes(copies_stay) * batches.size())) return;
    if (output_->kept_tables && !CopiesFit(budget, output_->kept_tables, rows, row_bytes)) return;
    const auto bytes = JoinedBytes(budget);
    joined_row_bytes_ = static_cast<double>(bits) / 8 + static_cast<double>(MadeRowBytes()) + 1;
    joined_rows_ = ReadAheadSettings().step_rows.load(std::memory_order_relaxed);
    // The rows say how many bytes there are at most, if the texts are about as long everywhere. If not, a step adds up those that it
    // takes. That is under mutex_.
    if (densest > 2 * text) joined_bytes_ = bytes;
    else joined_rows_ = std::min(joined_rows_, static_cast<uint64_t>(static_cast<double>(bytes) / (joined_row_bytes_ + densest)));
  }
  // The bytes of the texts in a batch of the table that the stage reads.
  uint64_t NeededTexts(const Batch& batch) const {
    uint64_t bytes = 0;
    for (size_t c = 0; c < needed_columns_.size(); ++c)
      if (needed_columns_[c] != Needed::No && input_->schema.fields[c].type.has_byte_offsets() && batch.num_rows())
        bytes += static_cast<uint64_t>(StringOffset(Columns(batch)[c], Columns(batch)[c].offset + batch.num_rows()) -
                                       StringOffset(Columns(batch)[c], Columns(batch)[c].offset));
    return bytes;
  }

  // Binds what this step has taken of a table to the query, but only the columns that the plan names, as a scan would
  // deliver them. The others are empty. Called without mutex_.
  void Bind(Work& work) {
    ProfileScope acquire(output_->scan_op);
    work.input = ImportBatch(budget_, resource_.get(), work.input, false, needed_columns_, locals_.size());
    CountBound();
  }
  static void CountBound() {
    if (auto* count = ReadAheadSettings().bound_by_steps.load(std::memory_order_relaxed)) count->fetch_add(1, std::memory_order_relaxed);
  }

  // Copies the batches that this step has taken into one. The query can do without that if there is no memory for it. Then it returns
  // false. Called without mutex_.
  bool Join(Work& work) {
    ProfileScope acquire(output_->scan_op);
    try {
      work.input = JoinBatches(budget_, work.following, needed_columns_);
    } catch (const EngineError& error) {
      if (error.code() != ErrorCode::ResourceLimit) throw;
      return false;
    }
    work.count = work.input.num_rows();
    work.following = {};
    work.unbound = false;
    CountBound();
    return true;
  }
  // The step goes on with only the first batch.
  void LeaveApart(Work& work, size_t index, size_t slot) {
    StateLock lock(*this);
    auto& local = locals_[index];
    local.apart = std::exchange(work.following, {}).subspan(1);
    local.apart_ordinal = work.ordinal + 1;
    local.apart_place = work.place + work.count;
    work.joined = false;
    ordered_.Shorten(slot, 1);
    joined_rows_ = 0;  // The other batches of the table need no memory either.
  }
  Work NextApart(Local& local) {
    const auto& batch = local.apart.front();
    Work work{batch, 0, batch.num_rows(), local.apart_place, {}, true};
    work.ordinal = local.apart_ordinal++;
    local.apart_place += batch.num_rows();
    local.apart = local.apart.subspan(1);
    return work;
  }

  // Goes on with the next batch that the step has taken, if there is one. So a step holds one bound batch at a time.
  bool NextOfTable(Work& work, Selection& selection) {
    if (!work.unbound || work.following.empty()) return false;
    const auto& next = work.following.front();
    work = Work{next, 0, next.num_rows(), work.place + work.count, work.following.subspan(1), true};
    Bind(work);
    selection.reset();
    return true;
  }

  // Whether a source may be asked for more rows than the steps need now. Not if the query can end early for a limit.
  bool ReadsAhead() const { return !(output_->may_stop & OutputState::kLimit) && !plan_->row_limit && !Page(); }
  // About how much memory a batch keeps alive that the one before it does not. A few rows can hold a large allocation of
  // the application, and many batches are often slices of the same one. The batch is not checked yet, so nothing here
  // follows an offset.
  static uint64_t BatchBytes(const Batch& batch, std::vector<const void*>& last_buffers) {
    uint64_t bytes = 256;
    auto last = last_buffers.begin();
    for (const auto& column : Columns(batch)) {
      // Each by itself: texts of the same length can share their offsets.
      for (const auto* buffer : {&column.values, &column.offsets, &column.validity})
        if (const void* const at = buffer->data(); std::exchange(*last++, at) != at) bytes += buffer->capacity();
      if (const void* const at = column.children.get(); std::exchange(*last++, at) != at && column.children)
        for (const auto& child : column.children->columns) bytes += BackingBytes(child);
    }
    return bytes;
  }
  // One call of the source, on a thread that may wait. The rows can be taken at once, whatever the next call does. But
  // only a context that has come in vain is woken for them. Returns whether to make another call right away.
  bool ReadOne(QueryState& query) {
    const auto& limits = ReadAheadSettings();
    auto& source = *source_;
    // Steps wait for this batch, and more of them fall asleep if it comes even a little later. So a query alone does
    // not pay for what calls ahead need, and the look at the other queries comes last, for the next call.
    const bool ahead = source.calls_ahead;
    const auto began = ahead ? std::chrono::steady_clock::now() : std::chrono::steady_clock::time_point();
    // Has its place in the queue before there are any rows. If there is no memory for it, no release function runs here,
    // which could wait for a query that does not know of the error yet.
    std::list<SourceRows::Received> next;
    std::exception_ptr error;
    try {
      source.last_buffers.resize(ahead ? 4 * input_->schema.fields.size() : 0);
      auto& batch = next.emplace_back().batch;
      SourceRead read{budget_, source_keys_, passes_on_};
      batch = ReadSource(*input_->source, query, &read);
      next.front().bound = read.bound;
      if (batch && batch->schema() != input_->schema) throw EngineError(ErrorCode::Type, "source batch schema changed");
    } catch (const EngineError& e) {
      if (e.code() != ErrorCode::Cancelled || !output_->stopped) error = std::current_exception();
    } catch (...) {
      error = std::current_exception();
    }
    bool quick = false;
    if (ahead && !error && next.front().batch) {
      // What the source has let go of while it caught an exception is released when this thread is done here, and its next
      // call can wait for that.
      quick = (std::chrono::steady_clock::now() - began).count() < limits.quick_call && ReleaseScope::Empty();
      next.front().bytes = BatchBytes(*next.front().batch, source.last_buffers);
    }
    const bool last = error || !next.front().batch;
    bool more = false, wake = false;
    {
      StateLock lock(*this);
      if (error) {
        // Somebody has to need this call first. Until then, rows of the calls before it are on their way to the caller.
        if (!came_in_vain_ || !source.received.empty()) source.error = std::exchange(error, nullptr);
      } else if (auto& received = next.front(); !received.batch) {
        source.ended = wake = true;
      } else {
        source.rows += std::max<uint64_t>(received.batch->num_rows(), 1);  // A source can give empty ones for ever.
        source.bytes += received.bytes;
        source.received.splice(source.received.end(), next);
        // Never further ahead than the query has got, which may want only the first rows.
        more = quick && !eof_ && !query.IsTerminal() && !output_->stopped &&
               source.rows < std::min(limits.source_rows.load(), source.used_rows) &&
               source.bytes < budget_->state()->limit / 16;
      }
      has_received_ = !source.received.empty() || source.ended || source.error;
      // After an error, nobody may call before the query knows of it. The source has ended, and that would pass for its end.
      reading_ = more || error;
      if (std::exchange(came_in_vain_, false)) wake = true;
    }
    // No other call comes then. After a batch, another thread can be in the next one already.
    if (last) source_keys_.clear();
    if (error) std::rethrow_exception(error);
    if (wake) query.Wake();
    source.calls_ahead = ReadsAhead() && (query.OthersWork() || !limits.beside_others);
    return more;
  }

  // Whether the contexts may read a table as fast as they can. Each one gathers groups or distinct values of its own, and
  // the more of them do so at the same time, the more memory that takes. So with a low limit they take turns at binding a
  // batch, and a query that has just enough memory does not fail because it runs with more threads.
  bool GathersFreely() const {
    return (groups_.empty() && !has_distinct_) ||
           budget_->state()->limit / locals_.size() >= ReadAheadSettings().query_bytes.load(std::memory_order_relaxed);
  }

  [[gnu::noinline]] bool AcquirePoll(QueryState& query, bool& bound, bool& run_poll) {
    if (!poll_) poll_ = std::allocate_shared<PollState>(ResourceAllocator<PollState>(resource_));
    auto& poll = *poll_;
    if (poll.batch) {
      current_.swap(poll.batch);
      bound = true;
      return true;
    }
    if (poll.failed) return false;
    if (poll.ended) {
      eof_ = true;
      return true;
    }
    if (poll.active) return false;
    if (poll.lease && poll.lease->state.load(std::memory_order_acquire) != PollLease::kWoken) return false;
    poll.active = true;
    poll.lease = std::make_shared<PollLease>(query.WeakSelf());
    run_poll = true;
    return false;
  }

  [[gnu::noinline]] InvokeResult RunPoll(QueryState& query) {
    std::shared_ptr<PollLease> lease;
    {
      StateLock lock(*this);
      if (poll_) lease = poll_->lease;
    }
    if (!lease) return InvokeResult::Ready;
    BatchPoll polled = BatchEnd{};
    try {
      polled = input_->poll_source->PollNext(PollLease::MakeWake(lease));
    } catch (const EngineError& e) {
      lease->state.store(PollLease::kDone, std::memory_order_release);
      const bool cancelled_stop =
          e.code() == ErrorCode::Cancelled && (output_->stopped || output_->input_stopped);
      {
        StateLock lock(*this);
        poll_->lease.reset();
        poll_->active = false;
        if (cancelled_stop) poll_->ended = true;
        else poll_->failed = true;
      }
      if (cancelled_stop) {
        query.Wake();
        return InvokeResult::Ready;
      }
      throw;
    } catch (...) {
      lease->state.store(PollLease::kDone, std::memory_order_release);
      StateLock lock(*this);
      poll_->lease.reset();
      poll_->active = false;
      poll_->failed = true;
      throw;
    }

    if (auto* batch = std::get_if<Batch>(&polled)) {
      lease->state.store(PollLease::kDone, std::memory_order_release);
      if (batch->schema() != input_->schema) {
        {
          StateLock lock(*this);
          poll_->lease.reset();
          poll_->active = false;
          poll_->failed = true;
        }
        throw EngineError(ErrorCode::Type, "source batch schema changed");
      }
      std::optional<Batch> imported;
      try {
        if (batch->num_rows() > 0) imported = ImportBatch(budget_, resource_.get(), *batch, !passes_on_);
      } catch (...) {
        StateLock lock(*this);
        poll_->lease.reset();
        poll_->active = false;
        poll_->failed = true;
        throw;
      }
      {
        StateLock lock(*this);
        if (imported) poll_->batch = std::move(imported);
        poll_->lease.reset();
        poll_->active = false;
      }
      query.Wake();
      return InvokeResult::Ready;
    }

    if (std::holds_alternative<BatchEnd>(polled)) {
      lease->state.store(PollLease::kDone, std::memory_order_release);
      {
        StateLock lock(*this);
        poll_->ended = true;
        poll_->lease.reset();
        poll_->active = false;
      }
      query.Wake();
      return InvokeResult::Ready;
    }

    // BatchPending{}.
    if (!query.BeginExternalWait()) {
      lease->state.store(PollLease::kDone, std::memory_order_release);
      StateLock lock(*this);
      poll_->lease.reset();
      poll_->active = false;
      return InvokeResult::Waiting;
    }
    uint8_t expected = PollLease::kInPoll;
    if (lease->state.compare_exchange_strong(expected, PollLease::kWaiting, std::memory_order_acq_rel,
                                             std::memory_order_acquire)) {
      bool retire = false;
      {
        StateLock lock(*this);
        poll_->active = false;
        if (output_->stopped || eof_) {
          poll_->lease.reset();
          retire = true;
        }
      }
      if (retire) RetirePollLease(lease);
      return InvokeResult::Waiting;
    }
    query.EndExternalWait();
    if (expected == PollLease::kWokenEarly) {
      lease->state.store(PollLease::kDone, std::memory_order_release);
      {
        StateLock lock(*this);
        poll_->lease.reset();
        poll_->active = false;
      }
      query.Wake();
      return InvokeResult::Ready;
    }
    lease->state.store(PollLease::kDone, std::memory_order_release);
    {
      StateLock lock(*this);
      poll_->lease.reset();
      poll_->active = false;
      if (expected == PollLease::kAbandonedEarly) poll_->failed = true;
    }
    if (expected == PollLease::kAbandonedEarly) {
      throw EngineError(ErrorCode::Invalid, "poll source returned pending without keeping or waking SourceWake");
    }
    return InvokeResult::Waiting;
  }

  template<bool spillable>
  std::optional<Work> Acquire(QueryState& query, size_t index, size_t remaining, bool& wake_producer,
                              bool& run_poll, bool* flush_now = nullptr) {
    if (eof_) return {};
    if (!current_ || position_ == current_->num_rows()) {
      current_.reset();
      unbound_ = false;
      bool bound = false;
      position_ = 0;
      if (input_->table || (spillable && replay_)) {
        const auto batches = spillable && replay_ ? replay_->batches() : input_->table->batches();
        if (table_index_ < batches.size()) current_ = batches[table_index_++];
        else {
          if constexpr (spillable) replay_.reset();
          eof_ = true;
        }
      } else if (input_->source_replay) {
        if (!input_->source_replay->Pull(query, input_, current_, run_poll)) return {};
        eof_ = !current_;
      } else if (input_->channel) {
        auto& channel = *input_->channel;
        if (!channel.has_batch.load(std::memory_order_acquire) && !channel.finished) return {};
        bool consumed = false;
        {
          std::lock_guard channel_lock(channel.mutex);
          if (channel.batch) {
            uint64_t ordinal = 0;
            current_ = channel.TakeBatch(&wake_producer, &ordinal);
            if (channel.has_places) place_ = ordinal;
            consumed = true;
          } else if (channel.finished) eof_ = true;
        }
        if (consumed) {
          if (current_->schema() != input_->schema)
            throw EngineError(ErrorCode::Internal, "stage output schema changed");
        } else if (!eof_) return {};
      } else if (input_->poll_source) [[unlikely]] {
        if (!AcquirePoll(query, bound, run_poll)) return {};
      } else {
        if (reading_ && !has_received_) {
          came_in_vain_ = true;
          return {};
        }
        if (!source_) source_ = std::allocate_shared<SourceRows>(ResourceAllocator<SourceRows>(resource_));
        auto& source = *source_;
        if (!source.received.empty()) {
          auto& front = source.received.front();
          bound = front.bound;
          if (!bound && !collection_input_) {
            current_ = ImportBatch(budget_, resource_.get(), *front.batch, !passes_on_);
            bound = true;
          } else {
            current_.swap(front.batch);
          }
          const auto rows = std::max<uint64_t>(current_->num_rows(), 1);
          source.rows -= rows;
          source.used_rows += rows;
          source.bytes -= front.bytes;
          source.received.pop_front();
          has_received_ = !source.received.empty() || source.ended || source.error;
        } else if (source.ended) {
          eof_ = true;
        } else if (source.error) {
          std::rethrow_exception(source.error);
        } else {
          came_in_vain_ = reading_ = true;
          query.StartHostCall([self = shared_from_this(), &query] { while (self->ReadOne(query)) {} });
          return {};
        }
      }
      if (current_ && !(input_->channel && input_->channel->has_places))
        place_ = std::exchange(taken_rows_, taken_rows_ + current_->num_rows());
      // A private channel already owns sealed storage on this query's budget;
      // importing it would reject narrow decimals and duplicate descriptors.
      if (current_ && collection_input_) {
        RequireCanonicalBatch(*current_);
      } else if (current_ && input_->table && (!spillable || !replay_)) {
        unbound_ = true;
      } else if (current_ && !bound && !input_->channel && !input_->source_replay && (!spillable || !replay_)) {
        current_ = ImportBatch(budget_, resource_.get(), *current_, !passes_on_);
      }
    }
    if (eof_) return {};
    auto count = std::min<uint64_t>(spillable ? remaining : ReadAheadSettings().step_rows.load(std::memory_order_relaxed),
                                    current_->num_rows() - position_);
    if (count && KeepsRows()) {
      count = texts_->alone ? 0 : RowsWithRoom(index, *current_, position_, count, next_ordinal_);
      if (!count) return {};
    }
    if constexpr (spillable) {
      const bool multi_large = bounded_input_groups_ && !radix_ && spill_->numeric.empty() &&
                               spill_->beyond_share.load(std::memory_order_relaxed);
      bool flush_oversized = false;
      count = multi_large
          ? spill_->BoundRows(Columns(*current_), position_, count, {}, true, &flush_oversized)
          : spill_->BoundRows(Columns(*current_), position_, count, {}, large_table_reserve_ && LargeInputTable());
      if (flush_oversized) {
        spill_->spilled = true;
        spill_->phase = GroupSpill::Phase::Flush;
        wake_producer = true;
        if (flush_now) *flush_now = true;
        return {};
      }
      if (LongTextWaits()) count = 0;
    }
    if (count && texts_ && plan_->aggregate) count = RowsInShare(index, *current_, position_, count);
    const bool whole = !position_ && count == current_->num_rows();
    if (unbound_ && (!whole || KeepsRows() || !GathersFreely())) {
      // A stage that makes texts looks at the length of those that it reads, for each step.
      const auto needed = texts_ && !output_->stored ? std::span<const Needed>() : std::span<const Needed>(needed_columns_);
      current_ = ImportBatch(budget_, resource_.get(), *current_, false, needed, locals_.size());
      unbound_ = false;
    }
    Work work{*current_, position_, count, place_, {}, unbound_};
    position_ += count;
    // A pure copy takes little time per row, and so do many aggregates. Claim adjacent small batches
    // together to avoid contending for the next one after each. An aggregate that can spill, or that
    // makes texts, looks at the size of each batch first. One that keeps groups or distinct values gets
    // by with less memory if each context hands them over after a few rows, so it takes more rows only
    // where there is plenty.
    uint64_t most = copy_rows_;
    if constexpr (!spillable) {
      if (unbound_ && plan_->aggregate && !texts_ && !Page())
        most = ReadAheadSettings().step_rows.load(std::memory_order_relaxed);
      // If the next stage takes rows in any order, it gets the batches as they are once the query has much of its memory.
      work.joined = unbound_ && joined_rows_ && (output_->kept_tables || !MemoryIsShort());
      if (work.joined) most = joined_rows_;
    }
    const size_t most_batches = work.joined ? 1024 : 33;
    const auto joined_bytes = [&](const Batch& batch) { return static_cast<double>(batch.num_rows()) * joined_row_bytes_ + static_cast<double>(NeededTexts(batch)); };
    if (count < most && position_ == current_->num_rows()) {
      const auto batches = input_->table->batches();
      const auto first = table_index_;
      auto left = most - count;
      const bool adds_up = work.joined && joined_bytes_;
      auto bytes_left = adds_up ? static_cast<double>(joined_bytes_) - joined_bytes(*current_) : 0;
      // Bound the work under the lock even for one-row batches.
      while (table_index_ < batches.size() && table_index_ - first + 1 < most_batches) {
        const auto n = batches[table_index_].num_rows();
        if (!n || n > left) break;
        if (adds_up && (bytes_left -= joined_bytes(batches[table_index_])) < 0) break;
        left -= n;
        taken_rows_ += n;
        ++table_index_;
      }
      work.following = batches.subspan(first, table_index_ - first);
      if (work.joined && !work.following.empty()) work.following = batches.subspan(first - 1, table_index_ - first + 1);
    }
    if (work.following.empty()) work.joined = false;
    return work;
  }

  // A stage that computes texts or nested values, or copies them. Long ones
  // make a batch of the usual number of rows very large, and every context makes one. The same query would then work
  // with few contexts and fail with many. So a context takes a whole batch only while there is plenty of memory: the
  // batch may be a sixteenth of what is free, because whoever reads it can need room to copy its rows, and all that the
  // contexts are making three quarters. What a batch has made so far is counted twice then, as made and as no longer
  // free. The rest is there for blocks that are half empty and for wrong guesses. Beyond that a context takes what fits
  // into its share: all shares together are a quarter of the limit.
  // Over a scan a context never takes more than its share, and all shares together are an eighth of the limit, because
  // the pages that each context has decoded take memory too.
  // An aggregate keeps little of the texts and hands on no batches, so no context waits there, and none takes more than
  // its share.
  struct LongTexts {
    std::vector<uint32_t> columns;  // The texts and nested values of the input that the stage reads.
    bool made = false;              // Whether the stage makes any itself. Otherwise it only reads them and hands them on.
    // What a batch makes, built and copied to the result, is first a guess from the constants in the expressions: so
    // many times the texts of its rows, and so many bytes for each row.
    double times = 4, row_bytes = 0;
    // How much of the guess the batches take, and how much of the bytes for each row alone. An expression can cut long
    // texts to a fixed length. The first factor is then very small, and does not tell what comes of short texts.
    std::atomic<double> factor{1}, row_factor{1};
    struct Taken {
      double bytes = 0;                  // The guess for a batch.
      double input = 0, rows = 0;        // What it was for,
      double factor = 1, row_factor = 1; // and with which factors.
      double most = 0;                   // How much a batch could take then.
      bool above_share = false;          // Whether the guess, before the batch was cut, was more than a share.
      bool cut = false;                  // Whether the batch has fewer rows because of it.
      bool single = false;               // Whether even one row is too large, so that the others have to make room.
      bool Tight() const { return cut || single; }
    };
    std::vector<Taken> taken;  // The last batch of each context.
    Taken Next() const {
      return {.factor = factor.load(std::memory_order_relaxed), .row_factor = row_factor.load(std::memory_order_relaxed)};
    }
    double Guess(const Taken& batch) const {
      const auto each_row = row_bytes * batch.rows;
      return std::max(batch.factor * (times * batch.input + each_row), batch.row_factor * each_row);
    }
    void Note(const Taken& batch, double made) {
      const auto each_row = row_bytes * batch.rows;
      const bool lower = Follow(factor, batch.factor, made / (times * batch.input + each_row), batch.above_share);
      if (each_row > 0) Follow(row_factor, batch.row_factor, std::min(made / each_row, 1.0), batch.above_share);
      // Long texts can come now and then, each time with many short ones after it. Then it does not take ten small
      // batches each time to find out. But a batch that takes more than it could is a reason to be careful again.
      if (made > batch.most) fall.store(2, std::memory_order_relaxed);
      else if (lower && batch.cut && made < batch.most / 8)
        fall.store(std::min(fall.load(std::memory_order_relaxed) * 1.25, 32.0), std::memory_order_relaxed);
    }
    // A factor follows what the batches take. It rises at once and falls slowly, first by half at most, so that a few
    // rows without results do not make the next batches very large. But it falls after every batch that took less than
    // its guess, if that was more than a share. Such a guess makes batches smaller or lets others wait: after a very long
    // text, or with a wrong guess, a few batches later they have their size back. Contexts that have taken their batches
    // with the same factor finish together, and only the first of them lowers it. Contexts of a scan come here at the same
    // time.
    std::atomic<double> fall{2};
    bool Follow(std::atomic<double>& factor, double used, double seen, bool above_share) const {
      auto now = factor.load(std::memory_order_relaxed);
      while (seen > now)
        if (factor.compare_exchange_weak(now, seen, std::memory_order_relaxed)) return false;
      return above_share && now == used &&
             factor.compare_exchange_strong(now, std::max(seen, now / fall.load(std::memory_order_relaxed)), std::memory_order_relaxed);
    }
    // The rows of a table that a context has taken. It makes a batch from the first ones. If they need more memory than
    // there is, it takes them again, a quarter of them at a time. So the rest can take several steps.
    struct Own {
      std::optional<Batch> input;
      uint64_t begin = 0, count = 0, ordinal = 0;
      uint64_t now = 0;               // How many rows this step takes,
      uint64_t most = UINT64_MAX;     // and how many it may take after a step that failed.
      bool alone = false;             // Not even one row had enough memory. It runs when no other context has any.
      bool working = false;           // Whether the context has memory to work with. It keeps some between its steps.
    };
    std::vector<Own> own;
    size_t alone = 0, working = 0;  // How many contexts are so.
    bool single = false;          // Whether a batch of one row that is too large can still be in the making.
    bool output_blocked = false;  // Whether the last refusal waits for the consumer.
    std::atomic<double> scanned_row{0};  // The size of a row in the last result over a scan.
  };

  void FindLongTexts(const ScanProjection& projection) {
    const bool scan = input_->scan != nullptr;
    // A limit has a stage of its own, which only hands on columns. It could end while a context still keeps rows.
    if (input_->shared || (!scan && !plan_->aggregate && plan_->row_limit)) return;
    auto found_texts = std::make_unique<LongTexts>();
    auto& texts = *found_texts;
    bool found = false, makes = false;
    // Parts that several expressions share are looked at once. Counted each time, they can be millions.
    std::unordered_set<const BoundExpr*> seen;
    const auto look = [&](const auto& self, const BoundExpr& e) -> void {
      CheckStack();
      if (e.op == Op::Column) {
        if (!scan && HoldsText(input_->schema.fields[e.column].type) && std::ranges::find(texts.columns, e.column) == texts.columns.end())
          texts.columns.push_back(static_cast<uint32_t>(e.column));
        return;
      }
      makes |= OwnsStringBytes(e.op) || (e.op != Op::Literal && (e.type.is_nested() || e.op >= Op::StructPack));
      const auto part = [&](const auto& operand) {
        if (operand && (operand.use_count() == 1 || seen.insert(operand.get()).second)) self(self, *operand);
      };
      part(e.left);
      part(e.right);
      part(e.otherwise);
      for (const auto& field : e.fields) part(field);
    };
    // The scan gives these as the numbers of dictionary entries, and this stage only hands them on. So such a text takes what a number
    // takes. But a join writes out all those of a batch at once, and with little memory it needs small batches for that. Where a thread has
    // next to none, even numbers need small batches.
    constexpr uint64_t kLeastForThread = 4 << 20;
    const bool large_steps = scan && output_->keeps_numbers && budget_->state()->limit / locals_.size() >= kLeastForThread;
    const auto is_number = [&](size_t c) {
      return large_steps && input_->scan->ComesAsNumbers(c) && std::ranges::find(projection.gathered_text, c) != projection.gathered_text.end();
    };
    // A column that is passed on without a filter takes no memory. One of a scan is decoded.
    const auto copied = [&](const BoundExpr& value) {
      if (value.op != Op::Column) return true;
      return scan ? !is_number(projection.outputs[value.column]) : !plan_->predicates.empty();
    };
    for (const auto& predicate : plan_->predicates) look(look, *predicate);
    for (const auto& value : plan_->values) {
      if (!copied(*value)) continue;
      // An aggregate keeps one text for each group, and copies none for each row.
      found |= !plan_->aggregate && HoldsText(value->type);
      look(look, *value);
    }
    for (const auto& key : plan_->keys) look(look, *key);
    found |= makes;
    if (scan && output_->keeps_numbers && !plan_->aggregate) {
      // All or nothing: a heap of best rows keeps the batches that they are in, so beside other texts the steps have to stay small.
      const auto is_text = [&](size_t c) { return input_->scan->schema().fields[c].type.has_byte_offsets(); };
      const auto lists = [](const auto& columns, size_t c) { return std::ranges::find(columns, c) != columns.end(); };
      // A filter that takes numbers looks at each entry, and not at the text of each row.
      const auto filters_numbers = [&](size_t c) { return !is_text(c) || (input_->scan->ComesAsNumbers(c) && lists(projection.coded_filters, c)); };
      const auto gives_numbers = [&](size_t c) {
        return !is_text(c) || (input_->scan->ComesAsNumbers(c) && (lists(projection.gathered_text, c) || lists(projection.coded_text, c)));
      };
      only_numbers_ = std::ranges::all_of(projection.filters, filters_numbers) && std::ranges::all_of(projection.outputs, gives_numbers) &&
          std::ranges::all_of(plan_->values, [](const auto& value) { return value->op == Op::Column || !HoldsText(value->type); });
      // What goes to the caller, or to a table, has its texts.
      assert(!only_numbers_ || (!collect_ && output_->internal_sink && !output_->stored));
    }
    if (scan) {
      // It decodes texts also for a number, as in length(s). If an output needs only the length, a filter can still
      // need the text.
      const auto is_text = [&](size_t c) { return input_->scan->schema().fields[c].type.has_byte_offsets(); };
      found |= std::ranges::any_of(projection.filters, is_text) || std::ranges::any_of(projection.outputs, [&](size_t c) {
        return is_text(c) && !is_number(c) &&
               std::ranges::find(projection.byte_lengths, c) == projection.byte_lengths.end() &&
               std::ranges::find(projection.char_lengths, c) == projection.char_lengths.end();
      });
    }
    if (!found) return;
    TextSize size;
    size_t nodes = 1000;
    for (const auto& predicate : plan_->predicates) size.Add(ComputedText(*predicate, nodes, size));
    for (const auto& value : plan_->values)
      if (copied(*value)) size.Add(ComputedText(*value, nodes, size));
    for (const auto& key : plan_->keys) size.Add(ComputedText(*key, nodes, size));
    // Until the first batch is done, this is a guess. A text can be built, built into another one and copied. An
    // absurd count, perhaps in a branch that no row takes, must not slow down all batches.
    // An aggregate that makes none reads them where the scan has decoded them.
    texts.times = plan_->aggregate && !makes ? 1 : std::clamp(3 * size.times, texts.times, 1e9);
    texts.row_bytes = std::min(3 * size.bytes, 1e9);
    texts.made = makes;
    texts.taken.resize(locals_.size());
    if (!scan && !plan_->aggregate) texts.own.resize(locals_.size());
    texts_ = std::move(found_texts);
  }

  // What the slice of a scan took, whether or not rows were left. The guess was for the texts that the scan expected, so
  // this corrects that too. No context waits for another one: in an ordered scan the others wait for the rows whose turn
  // it is.
  void NoteScanned(const ScanWork& work, uint64_t count, size_t index, Local& local, const Batch* result) {
    const auto rows = static_cast<double>(count);
    // The decoded texts take memory too, even if the results are short.
    const auto input = (sizeof(int32_t) + work.text_bytes) * rows;
    const auto copied = result ? static_cast<double>(ResultBytes(*result, true)) : 0;
    const auto made = std::max(input, local.filter_bytes * rows + static_cast<double>(TakeMade(local.scratch, nullptr, true, true)) + copied);
    if (result && result->num_rows())
      texts_->scanned_row.store(copied / static_cast<double>(result->num_rows()), std::memory_order_relaxed);
    if (!count) return;  // The rest of a batch, after groups went to disk. It has been counted.
    auto& taken = texts_->taken[index];
    taken.input = input;
    taken.rows = rows;
    taken.cut = taken.above_share = work.cut;
    texts_->Note(taken, made);
  }

  // Whether each context keeps the rows that it has taken from a table, until it has made batches of all of them.
  bool KeepsRows() const { return texts_ && !texts_->own.empty(); }
  // Whether the context has taken rows that nobody else can take on. Called with mutex_ held, before the input has ended.
  bool HasOwnRows(size_t index) const { return KeepsRows() ? texts_->own[index].count > 0 : !locals_[index].apart.empty(); }

  // How many of the next rows of a table an aggregate takes. Called with mutex_ held.
  uint64_t RowsInShare(size_t index, const Batch& input, uint64_t begin, uint64_t count) {
    const auto share = static_cast<double>(MakingShare());
    auto batch = texts_->Next();
    const auto all = count;
    for (;; count = (count + 1) / 2) {
      batch.input = static_cast<double>(InputBytes(input, begin, count));
      batch.rows = static_cast<double>(count);
      batch.bytes = texts_->Guess(batch);
      if (batch.bytes <= share || count == 1) break;
    }
    batch.most = share;
    batch.cut = count < all;
    batch.above_share = batch.cut || batch.bytes > share;
    texts_->taken[index] = batch;
    return count;
  }
  void NoteStep(size_t index, Local& local) {
    const auto& taken = texts_->taken[index];
    if (taken.rows > 0) texts_->Note(taken, static_cast<double>(TakeMade(local.scratch, nullptr, true, taken.above_share)));
  }

  // How many rows each context can leave behind that wait for their turn.
  uint64_t RowsHeldBack() const {
    constexpr uint64_t batch = 32768;
    const double row = texts_ ? texts_->scanned_row.load(std::memory_order_relaxed) : 0;
    return row * batch > static_cast<double>(MakingShare()) ? static_cast<uint64_t>(static_cast<double>(MakingShare()) / row) : batch;
  }


  // The texts that the stage reads in these rows, and a little for each row that has none.
  uint64_t InputBytes(const Batch& input, uint64_t begin, uint64_t count) const {
    if (!count) return 0;  // A batch without rows need not have any offsets.
    uint64_t bytes = count * sizeof(int32_t);
    for (const auto c : texts_->columns) {
      const auto& column = Columns(input)[c];
      const auto& type = input_->schema.fields[c].type;
      if (type.is_nested()) bytes += ColumnRangeBytes(type, column, begin, count);
      // A dictionary key needs no space for the text of each row in the expression scratch.
      else if (Dictionary(column)) bytes += count * sizeof(uint32_t);
      else bytes += StringOffset(column, column.offset + begin + count) - StringOffset(column, column.offset + begin);
    }
    return bytes;
  }

  // A step that hands on numbers from a table without a filter copies nothing. So it gets twice as much, but not more: a sort leaves the
  // stages below it as much again as they take, and would have to write its rows to disk for that.
  uint64_t MakingShare() const { return budget_->state()->limit / (scan_ && (filtered_ || !only_numbers_) ? 8 : 4) / locals_.size(); }

  // How many of the next rows this context can take. Zero if it has to wait: a row that is too large for a share, and for
  // the memory that is free, starts only when it has room beside all that the others make and that waits, or when there
  // is nothing else. And while there is such a row, all others need room beside it too. Called with mutex_ held.
  uint64_t RowsWithRoom(size_t index, const Batch& input, uint64_t begin, uint64_t count, uint64_t ordinal) {
    const auto share = static_cast<double>(MakingShare());
    auto& taken = texts_->taken;
    auto& own = texts_->own[index];
    // It needs whatever there is.
    if (own.alone && texts_->working > own.working) return 0;
    auto batch = texts_->Next();
    const auto guess = [&] {
      batch.input = static_cast<double>(InputBytes(input, begin, count));
      batch.rows = static_cast<double>(count);
      return batch.bytes = own.alone ? static_cast<double>(budget_->state()->limit) : texts_->Guess(batch);
    };
    const auto free = static_cast<double>(budget_->state()->Available());
    const auto most = std::max(share, free / 16);
    const auto all = count;
    auto bytes = guess();
    double others = 0, last = 0;
    bool single = false;
    // A batch that fits into its share does not depend on the others, unless one of them has such a row.
    if (bytes > share || texts_->single) {
      for (size_t i = 0; i < taken.size(); ++i) {
        last = std::max(last, taken[i].bytes);
        if (ordered_.available(i) || ordered_.WaitsFor(i, ordinal)) continue;
        others += taken[i].bytes;
        single |= taken[i].single;
      }
      texts_->single = single;
    }
    const auto fits = [&](double bytes) { return bytes <= share || (bytes <= most && others + bytes <= free * 3 / 4); };
    while (!fits(bytes) && count > 1) {
      count = (count + 1) / 2;
      bytes = guess();
    }
    const bool too_large = !fits(bytes);
    if (too_large || single) {
      std::lock_guard output_lock(output_->mutex);
      others += static_cast<double>(output_->Count()) * last;
      if (others > 0 && others + bytes > share * static_cast<double>(taken.size())) {
        // A step that has ended can be all that is in the way. If a filter left none of its rows, no batch reaches the next
        // stage when it goes out, so only this wakes the context.
        ordered_waiting_ = true;
        texts_->output_blocked = output_->batch.has_value();
        if (texts_->output_blocked) output_->producer_blocked = true;
        return 0;
      }
    }
    texts_->single |= too_large;
    batch.most = most;
    batch.above_share = count < all || bytes > share;
    batch.cut = count < all;
    batch.single = too_large;
    taken[index] = batch;
    if (!std::exchange(own.working, true)) ++texts_->working;
    return count;
  }

  // The next functions are about a context's own rows, and are called with mutex_ held. This one is for new rows.
  void KeepOwnRows(size_t index, Work work) {
    auto& own = texts_->own[index];
    own.input = std::move(work.input);
    own.begin = work.begin;
    own.count = own.now = work.count;
    own.most = UINT64_MAX;
    own.ordinal = next_ordinal_;
    // Each row has an ordinal, because every one can become the first of a batch.
    const auto extent = std::max<uint64_t>(work.count, 1);
    ordered_.Reserve(index, next_ordinal_, extent);
    next_ordinal_ += extent;
  }
  bool TakeOwnRows(size_t index) {
    auto& own = texts_->own[index];
    own.now = RowsWithRoom(index, *own.input, own.begin, std::min(own.count, own.most), own.ordinal);
    if (!own.now) return false;
    ordered_.Reserve(index, own.ordinal, own.count);
    return true;
  }
  // Gives back what a context keeps between its steps, and says whether there was anything.
  bool LeaveMemory(size_t index) {
    auto& own = texts_->own[index];
    if (!std::exchange(own.working, false)) return false;
    --texts_->working;
    FreeScratch(locals_[index]);
    return true;
  }
  void FreeScratch(Local& local) {
    local.scratch = KernelScratch(resource_.get());
    std::pmr::vector<uint32_t>(resource_.get()).swap(local.selection);
  }

  // From here on, another thread can take the numbers away: see StoredNumbers::GiveBack. So until the statement has all its rows, nobody may
  // look at them, as whoever copies rows of an input or keeps them for another stage does. Such an output is never that of a table.
  Batch StoreForTable(const Batch& batch) {
    assert(!output_->internal_sink && !output_->keeps_rows);
    return StoreTexts(budget_, batch, *output_->stored);
  }

  // A step of a stage that makes texts from a table. Until its batch is ready, it changes nothing outside of this
  // context, so it can start again with fewer rows. Functions of the application never run here.
  InvokeResult MakeTexts(QueryState& query, size_t index) {
    auto& local = locals_[index];
    auto& own = texts_->own[index];
    assert(!plan_->emit_row_position);
    ProfileScope work_phase(output_->op);
    PrepareScratch(local.scratch, query);
    const auto columns = Columns(*own.input);
    const bool filters = !plan_->predicates.empty();
    std::optional<Batch> result;
    uint64_t rows = own.now;
    try {
      const KeptResults::SameColumns same(local.scratch);
      const auto selected = SelectRows(local.scratch, *plan_, columns, own.begin, own.now, local.selection, output_->filter_op);
      if (filters) rows = selected.size();
      if (rows) {
        result = Project(budget_, resource_.get(), local.scratch, *plan_, columns, own.begin, own.now,
                         filters ? Selection(selected) : Selection(), output_->internal_sink, {}, false, output_->stored != nullptr);
        if (output_->stored) result = StoreForTable(*result);
        else if (collect_ && output_->internal_sink) result = OwnSharedBuffers(budget_, resource_.get(), std::move(*result));
        else if (output_->keeps_rows) result = OwnIfRoom(budget_, resource_.get(), std::move(*result), *output_);
      }
    } catch (const EngineError& error) {
      if (error.code() != ErrorCode::ResourceLimit) throw;
      result.reset();
      if (!TakeAgain(index)) throw;
      query.Wake();
      return InvokeResult::Ready;
    }
    if (output_->scan_op) {
      output_->scan_op->Input(own.now);
      output_->scan_op->Output(own.now);
    }
    if (output_->filter_op && own.now) {
      output_->filter_op->Input(own.now);
      if (rows) output_->filter_op->Output(rows);
    }
    if (output_->op && rows) output_->op->Input(rows);
    const auto made = TakeMade(local.scratch, result ? &*result : nullptr, filters,
                               texts_->taken[index].Tight() || own.most != UINT64_MAX);
    std::optional<Batch> done;  // Freed without the lock, because that can run code of the application.
    {
      StateLock lock(*this);
      if (own.now) texts_->Note(texts_->taken[index], static_cast<double>(made));
      if (own.now < own.count) ordered_.Shorten(index, own.now);
      ordered_.Publish(index, std::move(result));
      if (std::exchange(own.alone, false)) --texts_->alone;
      if (own.most < UINT64_MAX / 2) own.most *= 2;
      own.begin += own.now;
      own.ordinal += own.now;
      own.count -= own.now;
      if (!own.count) {
        done.swap(own.input);
        --active_;
      }
    }
    query.Wake();
    return InvokeResult::Ready;
  }

  // There was not enough memory for the rows of this step. Other contexts can have it at the moment. So one row is too
  // large only if it had no room while no other context had memory to work with. Then this returns false.
  bool TakeAgain(size_t index) {
    auto& local = locals_[index];
    auto& own = texts_->own[index];
    const auto made = TakeMade(local.scratch, nullptr, true, true);
    FreeScratch(local);
    StateLock lock(*this);
    if (own.alone) return false;
    auto taken = texts_->taken[index];
    taken.above_share = false;  // It is not done, so this can only make the guess larger.
    texts_->Note(taken, static_cast<double>(made));
    ordered_.Cancel(index);
    LeaveMemory(index);
    own.most = std::max<uint64_t>(own.now / 4, 1);
    if (own.now == 1) own.alone = true, ++texts_->alone;
    return true;
  }

  // The size of the texts that a batch built and of its result. Frees the texts that were built: they are in the
  // result now. If memory is tight, whoever waits for room needs theirs. Each context would keep a block otherwise.
  uint64_t TakeMade(KernelScratch& scratch, const Batch* result, bool copied, bool tight) const {
    // Each slot can keep a block and a text that it was building.
    const uint64_t most = BuiltText::kLastBlock, keep = tight ? std::min(MakingShare() / (2 * scratch.slots.size() + 1), most) : most;
    uint64_t made = 0;
    for (auto& slot : scratch.slots) {
      slot.ResetBuilt(keep);
      made += slot.built.TakeForgotten() + slot.strings.size() * sizeof(std::string_view);
      if (tight) slot.strings.clear();  // To fill it again costs a little for each row.
    }
    return result ? made + ResultBytes(*result, copied) : made;
  }

  // The rows and not the buffers: a column that is passed on shares its buffer with other batches.
  uint64_t ResultBytes(const Batch& result, bool copied) const {
    uint64_t bytes = 0;
    for (size_t c = 0; c < plan_->values.size(); ++c)
      if (copied || plan_->values[c]->op != Op::Column)
        bytes += only_numbers_ && Dictionary(Columns(result)[c]) ? result.num_rows() * (sizeof(uint32_t) + 1)
                                                                 : ColumnRangeBytes(plan_->schema.fields[c].type, Columns(result)[c], 0, result.num_rows());
    return bytes;
  }

  // How far contexts read ahead in an ordered scan. The nearest rows come first, so that row groups
  // are complete soon after their turn has come, and no context reads what the consumer may never want.
  struct ReadAhead {
    // A context can go on up to this many source rows after the last ones that are out.
    uint64_t rows = 0, max_rows = UINT64_MAX / 4, max_bytes = 0;
    // The consumer needs no source rows from here on.
    uint64_t end = UINT64_MAX;
    // The first rows among those that contexts want to read and that are too far ahead.
    uint64_t wanted = UINT64_MAX;
    // The rows and the size of the batches so far.
    uint64_t seen_rows = 0, seen_bytes = 0, seen_batches = 0;
    // With little memory, the batches that are still to come count too, with the usual size: those in the making, and the first one of
    // each context that has none, which it can begin at any time.
    bool counts_steps = false;
  };
  // The rows go to the caller or to a join that keeps them, and not to a file or to a step that needs the memory for other things.
  bool RowsCanWait() const { return collect_ || !output_->internal_sink || output_->can_wait; }

  // How many of the rows that this stage takes from a scan the consumer needs, if each of them stays one row and it wants the
  // first ones.
  uint64_t FirstRows() const {
    const bool plain = input_->scan && !plan_->aggregate && !plan_->row_limit && !plan_->ExtendsRows() && !plan_->single_row &&
        plan_->order.empty() && plan_->distinct == BoundPlan::Distinct::None;
    return plain && output_->ordered_output ? output_->wanted_rows : UINT64_MAX;
  }
  // The consumer needs no source rows from here on. Without a filter, the rows that a limit takes are the first
  // ones of the file.
  uint64_t RowsEnd() const { return filtered_ ? UINT64_MAX : FirstRows(); }

  // Whether the query has memory for more than it needs to get by. A collected result fills it up anyway.
  bool HasRoom() const {
    const auto& state = budget_->state();
    return state->Available() >= state->limit / (rows_stay_ ? 8 : 2);
  }

  // Whether the rows that wait for their turn leave room for one more batch.
  bool OneMoreCanWait(size_t index) const { return !scan_ || scan_->OneMoreCanWait(index, ordered_.waiting_rows()); }

  // A slot for a context whose first one is taken, or SIZE_MAX if it has to wait. If the result
  // keeps all rows anyway, contexts need not wait for each other.
  size_t SlotAhead(size_t index, std::optional<uint64_t> next) {
    if (next == ScanState::no_more_rows) {
      // It only has to find out that it has finished, which takes no slot unless it holds rows back.
      if (!held_) return index;
      ordered_waiting_ = true;
      return SIZE_MAX;
    }
    if (next && !rows_stay_ && *next >= ordered_.next() + ahead_->rows) {
      ahead_->wanted = std::min(ahead_->wanted, *next);
      return SIZE_MAX;
    }
    bool fits;
    if (ahead_->counts_steps) {
      const auto& state = budget_->state();
      const auto coming = (ordered_.FreeFirstSlots(locals_.size()) + active_ + 1) * (ahead_->seen_bytes / std::max<uint64_t>(1, ahead_->seen_batches));
      // Half of the memory stays free for a collected result too. If all contexts went on side by side until it is complete, the pages
      // that each of them reads would come on top of it. In order, one context after the other lets go of its own.
      fits = state->Available() >= state->limit / 2 + coming && (rows_stay_ || ordered_.waiting_bytes() + coming <= ahead_->max_bytes);
    } else {
      fits = HasRoom() && (rows_stay_ || ordered_.waiting_bytes() < ahead_->max_bytes);
    }
    fits = fits && (rows_stay_ || OneMoreCanWait(index));
    const auto slot = next && fits ? ordered_.SlotAhead(index) : SIZE_MAX;
    if (slot == SIZE_MAX) ordered_waiting_ = true;
    return slot;
  }

  static uint64_t BackingBytes(const Column& column) {
    uint64_t bytes = column.values.capacity() + column.offsets.capacity() + column.validity.capacity();
    if (column.children)
      for (const auto& child : column.children->columns) bytes += BackingBytes(child);
    return bytes;
  }

  // Notes the size of a batch, and returns it. Doubles the lead if the next rows find a consumer that has
  // none left, while contexts wait because they are too far ahead. A consumer that is slower than the
  // scan, or stops early, never gets there.
  uint64_t FollowConsumer(uint64_t ordinal, const Batch& batch) {
    auto& ahead = *ahead_;
    if (rows_stay_ && !ahead.counts_steps) return 0;
    const auto columns = Columns(batch);
    uint64_t bytes = columns.size() * sizeof(Column);
    // Rows that a filter left can keep whole pages. All others share their pages with the batches around them.
    for (size_t c = 0; c < columns.size(); ++c)
      bytes += filtered_ ? BackingBytes(columns[c])
                         : ColumnRangeBytes(plan_->schema.fields[c].type, columns[c], 0, batch.num_rows());
    ahead.seen_bytes += bytes;
    ahead.seen_rows += batch.num_rows();
    ++ahead.seen_batches;
    if (rows_stay_) return 0;
    if (ahead.wanted == UINT64_MAX || ordinal != ordered_.next() || !ordinal) return bytes;
    {
      std::lock_guard lock(output_->mutex);
      if (output_->batch) return bytes;
    }
    const auto fits = std::min(static_cast<double>(ahead.max_bytes) / std::max<uint64_t>(1, ahead.seen_bytes) *
                               ahead.seen_rows, static_cast<double>(ahead.max_rows));
    ahead.rows = std::max(ahead.rows, std::min(2 * ahead.rows, static_cast<uint64_t>(fits)));
    return bytes;
  }

  // Whether another context can wait for something that a step over a batch of the stage before has changed. Such batches
  // can have a single row each, and to wake all contexts for each of them takes far longer than the step. Holds mutex_.
  // A context that finds nothing to do in any stage sleeps until the next wake. From this step it can wait for
  //  - the rest of the batch, of which each step takes a part: everybody who comes here,
  //  - the next batch, which can be there without a wake of its own: the same,
  //  - its turn to hand on rows: who has them, or has no place for more, and has set `ordered_waiting_`,
  //  - memory that the batch has given back: a join or a sort in a stage before that has left the work to others,
  //  - the end of the input: who merges, writes to disk or finishes. The caller looks at that, and at a flush to disk.
  // Room for the stage before is no news of the step. Whoever takes a batch tells that at once. The stage after this one gets
  // news with the rows. The stages before can have more to do, but this context comes to them itself. If it does not, because
  // it has to wait first, it makes up for the wake, see `owes_wake`. Everything else wakes as if it were waited for: other
  // kinds of input, and stages that share more than this between contexts, such as partitions, sets and long texts.
  bool OthersMayWait() const {
    if (!input_->channel || replay_ || radix_ || distinct_ || texts_ || spill_ || Page()) return true;
    const bool rest = current_ && position_ < current_->num_rows();
    return rest || input_->channel->has_batch.load(std::memory_order_acquire) || ordered_waiting_ || !HasRoom();
  }

  // Whether contexts that wait for their turn can go on, now that the scan has got further. `drained` says
  // that rows went out.
  bool TakeWaiting(bool drained) {
    const bool in_window = (ahead_ && ahead_->wanted < ordered_.next() + ahead_->rows) || ordered_.next() >= near_row_;
    if (!in_window && !(drained && ordered_waiting_)) return false;
    if (ahead_) ahead_->wanted = UINT64_MAX;
    near_row_ = UINT64_MAX;
    ordered_waiting_ = false;
    return true;
  }

  bool DrainOrdered() {
    bool drained = DrainReady();
    while (held_ && PushHeld()) DrainReady(), drained = true;
    return drained;
  }

  bool DrainReady() {
    bool drained = false;
    while (ordered_.front_ready()) {
      // Destroyed after the output is unlocked. A cancel takes that lock.
      std::optional<Batch> batch;
      std::lock_guard output_lock(output_->mutex);
      const bool quota_met = plan_->row_limit && emitted_rows_ == *plan_->row_limit;
      if (output_->failed) return drained;
      // A longer queue is for spare memory only.
      if ((output_->Full() || (output_->batch && ahead_ && !output_->internal_sink && !HasRoom())) && !quota_met) {
        // A caller wakes the contexts only if they say so. Consumers inside the query come here themselves.
        if (!output_->internal_sink) output_->producer_blocked = true;
        return drained;
      }
      ProfileScope publish(output_->op);
      uint64_t ordinal = 0;
      batch = ordered_.Take(&ordinal);
      drained = true;
      if (quota_met) batch.reset();
      if (!batch) continue;
      if (plan_->row_limit) {
        const auto skip = std::min(batch->num_rows(), plan_->row_offset - skipped_rows_);
        skipped_rows_ += skip;
        if (skip == batch->num_rows()) {
          batch.reset();
          continue;
        }
        const auto rows = std::min(batch->num_rows() - skip, *plan_->row_limit - emitted_rows_);
        if (rows != batch->num_rows()) {
          auto columns = Columns(*batch);
          std::pmr::vector<Column> sliced(resource_.get());
          if (skip) {
            sliced.assign(columns.begin(), columns.end());
            for (auto& column : sliced) column.offset += skip;
            columns = sliced;
          }
          batch = output_->internal_sink ? MakeSinkBatch(budget_, batch->schema(), rows, columns)
                                         : MakeBatch(budget_, batch->schema(), rows, columns);
        }
        emitted_rows_ += rows;
        if (emitted_rows_ == *plan_->row_limit) StopInput();
      }
      output_->CountOutput(batch->num_rows());
      if (collect_) collected_.push_back(std::move(*batch));
      else {
        output_->PushBatch(std::move(*batch), ordinal);
        output_->Notify();
      }
      // Moving copies the reference. The consumer must not be done with the batch before this one goes.
      batch.reset();
    }
    return drained;
  }

  // Ends the input with rows left to read: the groups of one context or a
  // row limit are enough. Called with mutex_ held.
  void StopInput() {
    eof_ = true;
    current_.reset();
    if (source_) source_->received.clear();
    enough_ = output_->limit_reached = true;
    output_->input_stopped.store(true, std::memory_order_release);
  }

  std::optional<Batch> KeepGroups(Batch groups) const {
    return choice_ ? choice_->Keep(budget_, std::move(groups)) : std::optional(std::move(groups));
  }
  // Whether these groups are tuples that this stage still has to count for each prefix.
  bool CountsPrefixes(const BoundPlan& groups) const { return prefix_ && &groups == plan_.get(); }

  // Finishes `count` groups. Returns nothing if the next stage needs none.
  std::optional<Batch> FinishRows(const QueryState& query, const BoundPlan& plan, const GroupState& groups, size_t begin, size_t count) {
    if (SumPredicate()) return SumPredicate()->Reduce(budget_, resource_.get(), groups, begin, count);
    const uint64_t coded = (choice_ || output_->keys_once.load(std::memory_order_relaxed)) ? 0 : output_->accepts_coded_text;
    if (CountsPrefixes(groups.plan))
      return KeepGroups(ReduceTuples(budget_, resource_.get(), *prefix_, groups, begin, count, coded));
    return KeepGroups(ReduceGroups(budget_, resource_.get(), plan, groups, begin, count, &query, coded,
                                   choice_ ? 0 : output_->counted_text));
  }

  bool ShouldEstimateDictRows(std::span<const std::shared_ptr<const NestedColumns>> output_dicts) const {
    if (!input_rows_known_) return false;
    uint64_t max_dict_len = 0;
    for (const auto& expr : plan_->keys) {
      if (expr->op != Op::Column || !expr->type.has_byte_offsets() || expr->column >= output_dicts.size()) continue;
      const auto& d = output_dicts[expr->column];
      if (!d || !d->dictionary_identity ||
          !d->dictionary_identity->offsets_valid.load(std::memory_order_acquire) ||
          !d->length || d->length >= UINT32_MAX) continue;
      max_dict_len = std::max<uint64_t>(max_dict_len, d->length);
    }
    const size_t min_entries = DirectDictMinEntries().load(std::memory_order_relaxed);
    return max_dict_len >= min_entries && input_rows_ >= max_dict_len;
  }

  template<bool spillable>
  bool PrepareDictRadix(std::vector<std::shared_ptr<const NestedColumns>> output_dicts,
                        std::optional<uint64_t> est_rows) {
    std::vector<std::shared_ptr<const NestedColumns>> dicts(plan_->keys.size());
    uint64_t max_dict_len = 0;
    bool all_checked = true;
    uint64_t canon_bytes = 0;
    for (size_t c = 0; c < plan_->keys.size(); ++c) {
      const auto& expr = *plan_->keys[c];
      if (expr.op != Op::Column || !expr.type.has_byte_offsets() || expr.column >= output_dicts.size()) continue;
      const auto& d = output_dicts[expr.column];
      if (!d || !d->dictionary_identity ||
          !d->dictionary_identity->offsets_valid.load(std::memory_order_acquire) ||
          !d->length || d->length >= UINT32_MAX) continue;
      dicts[c] = d;
      max_dict_len = std::max<uint64_t>(max_dict_len, d->length);
      if (!d->dictionary_identity->identity_checked.load(std::memory_order_acquire)) {
        all_checked = false;
        canon_bytes += d->length * 16;
      }
    }
    const size_t min_entries = DirectDictMinEntries().load(std::memory_order_relaxed);
    if (max_dict_len < min_entries || !est_rows || *est_rows < max_dict_len) return false;
    const auto headroom = GroupHeadroom();
    if (!RadixGroupState::ChooseConfig(*plan_, groups_.size(), headroom, dicts) ||
        (!all_checked && headroom < canon_bytes * 2)) return false;
    dict_radix_->pending_keys = std::move(dicts);
    if (all_checked) {
      ActivateDictRadix<spillable>();
      return false;
    }
    try {
      dict_radix_->canonicalizer = std::make_shared<DictCanonicalizer>(
          resource_.get(), dict_radix_->pending_keys, groups_.size());
    } catch (const EngineError& error) {
      if (error.code() != ErrorCode::ResourceLimit) throw;
      dict_radix_->pending_keys.clear();
      return false;
    }
    if (dict_radix_->canonicalizer->Done()) {
      dict_radix_->canonicalizer.reset();
      ActivateDictRadix<spillable>();
      return false;
    }
    return true;
  }

  template<bool spillable>
  void FinishDictRadix(const DictCanonicalizer& canon) {
    dict_radix_->canonicalizer.reset();
    dict_radix_->done = true;
    if (canon.Aborted()) dict_radix_->pending_keys.clear();
    else ActivateDictRadix<spillable>();
  }

  template<bool spillable>
  void ActivateDictRadix() {
    auto dicts = std::move(dict_radix_->pending_keys);
    const auto headroom = GroupHeadroom();
    const auto cfg = RadixGroupState::ChooseConfig(*plan_, groups_.size(), headroom, dicts);
    if (!cfg) return;
    try {
      std::pmr::memory_resource* table_mem = spillable
          ? static_cast<std::pmr::memory_resource*>(&spill_->memory)
          : static_cast<std::pmr::memory_resource*>(resource_.get());
      const size_t max_q = std::clamp<size_t>(headroom / 8, 256ULL << 10, 64ULL << 20);
      const size_t test_q = PartitionHooks().queue_bytes, test_rows = PartitionHooks().chunk_rows;
      const size_t q_bytes = test_q ? test_q : max_q;
      const uint64_t direct_bytes = RadixGroupState::DirectDictBytes(*plan_, dicts, groups_.size(), cfg->first, q_bytes);
      const bool allow_direct = direct_bytes > 0 && direct_bytes * 2 <= headroom;
      radix_ = std::allocate_shared<RadixGroupState>(
          ResourceAllocator<RadixGroupState>(resource_), table_mem, resource_.get(), budget_, *plan_,
          groups_.size(), cfg->first, test_rows ? test_rows : cfg->second, q_bytes,
          2 * GroupRowBytes(), std::move(dicts), allow_direct);
    } catch (const EngineError& error) {
      if (error.code() != ErrorCode::ResourceLimit) throw;
      return;
    }
    if (spillable && GrowthIsKnown()) radix_->KeepFree(KeptFree(), LongestText());
    if (FewStillRead()) radix_->InputEnds();
    radix_active_.store(true, std::memory_order_release);
  }

  // Group IDs are dense in insertion order. A morsel whose integer prefix
  // range misses every other morsel can publish its new groups directly.
  // Reconcile the small overlapping portion through the ordinary tuple merge.
  bool PrepareRangeGroups(size_t rows) {
    if (std::ranges::any_of(plan_->values, [](const auto& value) {
          return value->left && value->left->type.is_floating();
        })) return false;
    struct Range { GroupState::KeyRange keys; size_t source, begin, end; };
    std::pmr::vector<Range> ranges(resource_.get());
    for (size_t i = 0; i < groups_.size(); ++i) {
      const auto& state = *groups_[i].state;
      if (!state.size()) continue;
      auto recorded = state.KeyRanges();
      if (recorded.empty()) return false;
      size_t covered = 0;
      for (auto keys : recorded) {
        covered += keys.end - keys.begin;
        if (keys.end != keys.begin) ranges.push_back({keys, i, keys.begin, keys.end});
      }
      if (covered != state.size()) return false;
    }
    std::ranges::sort(ranges, {}, [](const Range& r) { return std::pair(r.keys.low, r.keys.high); });
    // Check all intersections before modifying partials. Bound the synchronous
    // boundary merge, including sequences of single-prefix morsels.
    size_t contested = 0;
    for (size_t i = 0; i < ranges.size(); ++i) {
      auto& [keys, source, begin, end] = ranges[i];
      if (i && ranges[i - 1].keys.high > keys.low) return false;
      const auto& state = *groups_[source].state;
      if (i && ranges[i - 1].keys.high == keys.low)
        while (begin < end && state.Key(begin)[0] == keys.low) ++begin;
      if (i + 1 < ranges.size() && ranges[i + 1].keys.low == keys.high)
        while (end > begin && state.Key(end - 1)[0] == keys.high) --end;
      contested += (begin - keys.begin) + (keys.end - end);
      if (contested > std::min<size_t>(32768, rows / 32)) return false;
    }
    for (auto& source : groups_) source.state->DropLookup();
    boundary_groups_ = std::allocate_shared<GroupContext>(ResourceAllocator<GroupContext>(resource_));
    boundary_groups_->Init(resource_.get(), *plan_);
    auto& boundary = *boundary_groups_->state;
    size_t pending = 0;
    for (size_t i = 0; i < ranges.size(); ++i) {
      const auto& [keys, source, begin, end] = ranges[i];
      const auto& state = *groups_[source].state;
      const bool right = i + 1 < ranges.size() && ranges[i + 1].keys.low == keys.high;
      boundary.Merge(state, keys.begin, begin - keys.begin);
      if (i && ranges[i - 1].keys.high == keys.low && (!right || keys.low != keys.high)) {
        if (pending < boundary.size()) group_slices_.push_back({groups_.size(), pending, boundary.size()});
        pending = boundary.size();
      }
      if (begin < end) group_slices_.push_back({source, begin, end});
      if (right) boundary.Merge(state, end, keys.end - end);
    }
    std::reverse(group_slices_.begin(), group_slices_.end());
    CountUnpublished();
    parallel_output_ = merged_ = true;
    return true;
  }

  bool PrepareOrderedGroups(size_t to_merge) {
    // Leave the spill decision unchanged for variable-size groups.
    if (spill_ && has_variable_groups_ &&
        MergeExceedsHeadroom(to_merge + groups_[*merge_target_].state->size(), true, *merge_target_)) return false;
    std::pmr::vector<GroupSlice> slices(resource_.get());
    const auto max_slices = std::min<size_t>(4096, groups_.size() + to_merge / 256);
    // At most one quantum of 64-bit values while other contexts wait. Leave room for growth and output.
    const auto max_bytes = std::min<uint64_t>(32768 * sizeof(int64_t), GroupHeadroom() / 8);
    if (!MergeOrderedGroups(groups_, max_slices, max_bytes, slices)) return false;
    std::reverse(slices.begin(), slices.end());
    group_slices_.swap(slices);
    CountUnpublished();
    parallel_output_ = true;
    merged_ = true;
    return true;
  }

  // Whether the input rows are the groups of this stage, one for each key. Every
  // context knows once it has taken a batch.
  bool PassesGroups() const {
    return plan_->aggregate && !choice_ && input_->channel && input_->channel->keys_once.load(std::memory_order_relaxed);
  }

  // The context whose arrays cover the groups of all others, if there is one. A context that only had small batches
  // has a hash table. Its few groups go into those arrays here, so that the others need no hash table for its sake.
  // Without room for that, the merge goes on with hash tables, which it can write to disk.
  std::optional<size_t> GatherDense() {
    size_t widest = 0;
    const auto width = [&](size_t i) { return std::pair(groups_[i].state->DistinctWords(), groups_[i].state->size()); };
    for (size_t i = 1; i < groups_.size(); ++i) if (width(i) > width(widest)) widest = i;
    auto& target = *groups_[widest].state;
    if (!target.DistinctWords()) return {};
    size_t hashed = 0;
    for (const auto& group : groups_) {
      if (target.CoversDistinct(*group.state)) continue;
      hashed += group.state->size();
      if (hashed > target.size() || !target.FitsDense(*group.state)) return {};
    }
    if (hashed && target.DenseBytesToCome(hashed) > GroupHeadroom() / 2) return {};
    if (hashed) for (auto& group : groups_) if (!target.CoversDistinct(*group.state)) {
      target.AddToDense(*group.state);
      group.state->Reset();
    }
    return widest;
  }

  // Whether all contexts merge the groups. `to_merge` of them are not in the context that has the most.
  bool MergesTogether(size_t to_merge, size_t largest) const {
    if (to_merge >= 32768) return true;
    // One context only has to take in `to_merge` groups, and several together have to move all of them. With 16,384 groups in
    // eight contexts, that took 55 to 75 % of the time, and with two contexts it took longer. Each context is also a task of
    // its own: 64 of them with 150 groups each took 15 % longer. And it needs memory for each group a second time.
    const auto& state = *budget_->state();
    return to_merge >= std::max<size_t>(8192, 256 * groups_.size()) && to_merge / 2 >= largest && state.Used() <= state.limit / 4;
  }

  template<bool spillable>
  void PrepareMerge() {
    if (PassesGroups()) {
      // No context holds a group. The output ends once it has taken the last one.
      merge_target_ = 0;
      merged_ = parallel_output_ = true;
      return;
    }
    std::size_t largest = 0;
    for (std::size_t i = 1; i < groups_.size(); ++i)
      if (groups_[i].state->size() > groups_[largest].state->size()) largest = i;
    merge_target_ = largest;
    // The input stopped because one context had enough groups. Every group is
    // complete, so the others need no merge.
    if (Page() && Page()->complete && groups_[largest].state->size() >= Page()->rows) {
      for (size_t i = 0; i < groups_.size(); ++i) {
        if (i == largest) continue;
        groups_[i].Reset();
        groups_[i].Init(spill_ ? static_cast<std::pmr::memory_resource*>(&spill_->context_memory[i]) : resource_.get(), *plan_);
      }
    }
    // Expression/selection scratch is no longer used once all input settles.
    for (auto& local : locals_) {
      local.scratch = KernelScratch(resource_.get());
      std::pmr::vector<uint32_t>(resource_.get()).swap(local.selection);
    }
    for (auto& group : groups_) {
      auto& scratch = group.state->scratch;
      scratch = GroupScratch(scratch.ids.get_allocator().resource());
    }
    size_t to_merge = 0;
    for (size_t i = 0; i < groups_.size(); ++i)
      if (i != largest) to_merge += groups_[i].state->size();
    PrepareMergeHooks().tables.store(std::ranges::count_if(groups_, [](const auto& group) { return group.state->size() > 0; }), std::memory_order_relaxed);
    // Appended groups can repeat a key within one state, the largest included.
    // Only the parallel merge of every state into new ones leaves one group
    // per key. A state appends only when that merge is certain, so this adds
    // none; it keeps the shortcuts below from skipping it.
    bool appended = false;
    appended = std::ranges::any_of(groups_, [](const auto& g) { return g.state->HasAppended(); });
    if (const auto dense = prefix_ ? std::nullopt : GatherDense()) {
      merge_target_ = dense;
      // Merge disjoint blocks of the shared key domain in parallel.
      dense_merge_ = locals_.size() > 1 && groups_.size() > 1 &&
                     groups_[*dense].state->DistinctWords() > GroupState::kDenseBlockWords;
      if (dense_merge_) group_slices_.resize(groups_[*dense].state->DistinctWords() / GroupState::kDenseBlockWords);
      return;
    }
    const auto& destination = *groups_[largest].state;
    if (spillable && (prefix_ || std::ranges::any_of(groups_, [](const auto& g) {
          return g.state->DistinctWords() != 0;
        })) && budget_->state()->StaysShort([&] { return MergeWouldExceedShare(to_merge + destination.size()); })) {
      merge_target_.reset();
      spill_->spilled = true;
      spill_->phase = GroupSpill::Phase::Flush;
      return;
    }
    for (auto& group : groups_) group.state->MaterializeDistinct();
    const bool together = appended || MergesTogether(to_merge, destination.size());
    if (!prefix_ && !appended && !has_distinct_ && (to_merge == 0 || (together && PrepareOrderedGroups(to_merge)))) return;
    if (!prefix_ && !appended && !has_distinct_ && together && PrepareRangeGroups(to_merge + destination.size())) return;
    uint64_t compact_expand_bytes = 0;
    const uint64_t expand_row = sizeof(uint8_t) + sizeof(GroupHash) + sizeof(DecimalSum);
    for (const auto& group : groups_) {
      if (group.state->compact_sums()) {
        const auto n = group.state->size();
        if (n > (UINT64_MAX - compact_expand_bytes) / expand_row) compact_expand_bytes = UINT64_MAX;
        else compact_expand_bytes += n * expand_row;
      }
    }
    if (spillable && !prefix_) {
      const size_t total_rows = to_merge + groups_[largest].state->size();
      bool must_spill = false;
      if (together || to_merge > 0 || compact_expand_bytes > 0) {
        if (budget_->state()->StaysShort([&] { return MergeExceedsHeadroom(total_rows, together, largest, compact_expand_bytes); })) {
          auto& hooks = PrepareMergeHooks();
          (together ? hooks.parallel_headroom_spills : hooks.serial_headroom_spills)
              .fetch_add(1, std::memory_order_relaxed);
          must_spill = true;
        }
      } else if (collect_ && !choice_ && !GroupLimit() && has_variable_groups_ &&
                 groups_[largest].state->strings.bytes() >= GroupHeadroom()) {
        must_spill = true;
      }
      if (must_spill) {
        merge_target_.reset();
        spill_->spilled = true;
        spill_->phase = GroupSpill::Phase::Flush;
        return;
      }
    }
    for (auto& group : groups_) group.state->ExpandOrderedSums();
    try {
      if (prefix_) {
        const auto rows = to_merge + groups_[largest].state->size();
        // Larger cache-resident sorts amortize per-partition dictionaries and
        // output batches. Keep the smaller sort buffers for tight budgets.
        const size_t target_rows = budget_->state()->limit / groups_.size() >= (64u << 20) ? 49152 : 16384;
        const auto partitions = std::max(std::min<size_t>({8, groups_.size(), 1 + to_merge / 4096}),
                                         std::min<size_t>(2048, 1 + rows / target_rows));
        // The counts take a table beside that of the tuples. Without room for it the tuples go on as they are, as they can
        // from RadixGroupState::CountPrefixes().
        const uint64_t counted_bytes = GroupRowBytes() + 32 + 9 * prefix_->keys.size() + sizeof(Accumulator);
        const bool counts = rows <= GroupHeadroom() / 2 / counted_bytes;
        parallel_merge_.emplace(resource_.get(), *plan_, groups_.size(), partitions, counts ? prefix_.get() : nullptr, 2 * target_rows);
        // A prefix with more tuples than a partition should hold would keep one
        // context busy while the others wait. Spread its tuples by all of their
        // keys. The next stage adds up its counts.
        std::pmr::vector<uint32_t> sample(resource_.get());
        const auto step = std::max<size_t>(1, rows / (128 * groups_.size()));
        for (const auto& group : groups_) group.state->SamplePrefixes(prefix_->keys.size(), step, sample);
        std::ranges::sort(sample);
        auto& heavy = parallel_merge_->heavy;
        for (size_t i = 0; i < sample.size();) {
          const auto first = i;
          while (i < sample.size() && sample[i] == sample[first]) ++i;
          if (i - first > 1 && (i - first) * rows > target_rows * sample.size()) heavy.push_back(sample[first]);
        }
        output_->keys_once.store(counts && heavy.empty(), std::memory_order_relaxed);
      } else if (together) {
        // Size destinations independently of the 32K scheduling quantum. A
        // moderate merge can already keep several destination workers busy.
        // More than eight small ones made a large merge no faster.
        const auto partitions = std::min(groups_.size(), std::max(1 + to_merge / 8192, std::min<size_t>(8, 1 + to_merge / 4096)));
        parallel_merge_.emplace(resource_.get(), *plan_, groups_.size(), partitions, nullptr);
      }
    } catch (const EngineError& error) {
      if (!spillable || error.code() != ErrorCode::ResourceLimit) throw;
      parallel_merge_.reset();
      merge_target_.reset();
      StartSerialFlush();
      return;
    }
  }

  InvokeResult MergePartition(QueryState& query, size_t index, std::unique_lock<std::mutex>& lock) {
    auto& merge = *parallel_merge_;
    if (spill_ && spill_->merge_aborted) return InvokeResult::Waiting;
    auto abort_merge = [&](std::unique_lock<std::mutex>& guard) -> InvokeResult {
      spill_->merge_aborted = true;
      if (--spill_->active_mergers == 0) {
        parallel_merge_.reset();
        merge_target_.reset();
        spill_->merge_aborted = false;
        StartSerialFlush();
        query.Wake();
        return InvokeResult::Ready;
      }
      return InvokeResult::Waiting;
    };
    if (merge.sources_done < groups_.size()) {
      auto& source = merge.sources[index];
      if (source.done) return InvokeResult::Waiting;
      const auto& state = *groups_[index].state;
      const auto count = std::min<size_t>(32768, state.size() - source.offset);
      if (spill_) ++spill_->active_mergers;
      lock.unlock();
      try {
        state.Partition(source.offset, count, source.buckets, prefix_ ? prefix_->keys.size() : 0, merge.heavy);
      } catch (const EngineError& error) {
        if (!spill_ || error.code() != ErrorCode::ResourceLimit) throw;
        lock.lock();
        return abort_merge(lock);
      }
      lock.lock();
      if (spill_) {
        if (spill_->merge_aborted) return abort_merge(lock);
        --spill_->active_mergers;
      }
      source.offset += count;
      if (source.offset == state.size()) {
        source.done = true;
        if (!source.offset) PrepareMergeHooks().empty_sources.fetch_add(1, std::memory_order_relaxed);
        if (++merge.sources_done == groups_.size()) query.Wake();
      }
      return InvokeResult::Ready;
    }
    const auto partition = merge.next_partition[index];
    if (partition >= merge.targets.size()) return InvokeResult::Waiting;
    if (spill_) ++spill_->active_mergers;
    lock.unlock();
    bool done = false;
    try {
      if (merge.cursors[partition].source != groups_.size()) merge.Merge(partition, groups_);
      done = merge.cursors[partition].source == groups_.size() &&
          (!GroupLimit() || merge.targets[partition].state->KeepTopK(*GroupLimit()));
    } catch (const EngineError& error) {
      if (!spill_ || error.code() != ErrorCode::ResourceLimit) throw;
      lock.lock();
      return abort_merge(lock);
    }
    lock.lock();
    if (spill_) {
      if (spill_->merge_aborted) return abort_merge(lock);
      --spill_->active_mergers;
    }
    if (!done) return InvokeResult::Ready;
    merge.next_partition[index] += groups_.size();
    if (++merge.targets_done == merge.targets.size()) {
      groups_.swap(merge.targets);
      // merge.targets now holds the inputs, with every context's keys and
      // sums. Freeing them here, on one context under the lock, took longer
      // than the merge. ReleaseMergeInputs frees them on every context.
      for (auto& input : merge.targets) input.release = true;
      merge.sources.clear();
      // The count states were moved into their targets. Drop what is left of
      // them here, as before, while the targets' key storage is alive.
      merge.counts.clear();
      merge_target_ = 0;
      for (size_t i = groups_.size(); i-- > 0;)
        group_slices_.push_back({i, 0, groups_[i].state->size()});
      CountUnpublished();
      merged_ = true;
      query.Wake();
    }
    return InvokeResult::Ready;
  }

  // Called with mutex_ held after a parallel merge, until its inputs are
  // freed. Each call frees one outside the lock. Output starts only when none
  // are left, so the operator never emits or ends while it still holds them.
  InvokeResult ReleaseMergeInputs(QueryState& query, std::unique_lock<std::mutex>& lock) {
    ProfileScope phase(output_->op, "GroupBy.Merge", ProfilePhase::Probe);
    auto& inputs = parallel_merge_->targets;
    const auto next = std::ranges::find(inputs, true, &GroupContext::release);
    if (next != inputs.end()) {
      next->release = false;
      next->releasing = true;
      lock.unlock();
      next->Reset();
      lock.lock();
      next->releasing = false;
    }
    if (std::ranges::any_of(inputs, [](const GroupContext& input) { return input.release || input.releasing; }))
      return next != inputs.end() ? InvokeResult::Ready : InvokeResult::Waiting;
    parallel_merge_.reset();
    parallel_output_ = true;
    query.Wake();
    return InvokeResult::Ready;
  }

  // These are estimates for choosing a spill strategy. Claims and releases
  // update used without the ledger mutex. Actual allocations still check
  // the grant through QueryBudget.
  uint64_t GroupHeadroom() const { return budget_->state()->Room(); }

  // What to read at once of a partition that is split. There is no table then, so there is room for many frames, which make a
  // few larger ones for each new partition.
  uint64_t SplitReadBytes() const { return std::clamp<uint64_t>(GroupHeadroom() / 8, 1, 4 << 20); }

  bool DistinctMemoryPressure() const {
    const auto free = GroupHeadroom();
    const auto used = spill_->memory.size();
    return has_variable_groups_ ? used >= free / 3 : used >= free / 2;
  }

  // Whether sets of texts have to go to disk before the next rows come. There was a text longer than a slice of rows may be, so nobody
  // knows how long the next ones are. Then the sets may have only the share that leaves three quarters of the memory to one text. What stays after a
  // write can be more than that with many counts, such as their tables of short texts. So no text waits for a write that gives nothing back.
  bool LongTextWaits() const {
    return distinct_ && has_variable_groups_ && distinct_->Asks() && spill_->oversized_keys.load(std::memory_order_relaxed) && distinct_->HasRows() &&
        DistinctMemoryPressure();
  }

  // Whether the sets of distinct values, and the groups beside them, have to go to disk after this batch of a context.
  // `set_growth` is what the context can take for the sets with the next one.
  bool SetsMustSpill(size_t index, uint64_t set_growth) {
    if (distinct_->Full()) return true;
    std::optional<size_t> more = 0;
    if (!groups_.empty() && groups_[index].state && groups_[index].state->size()) more = groups_[index].state->GrowthBytes(spill_->input_rows);
    spill_->next_growth[index] = more.value_or(0) + set_growth;
    if (!DistinctMemoryPressure()) return false;
    if (LongTextWaits()) return true;
    // If the sets ask before they grow, they can have all but what stays free, and what all contexts can take without asking
    // with their next batches.
    return !more || !distinct_->Asks() || !distinct_->KeepRoomForNextBatches(spill_->GrowthToCome());
  }

  // How many contexts can add up the sets at the same time with the memory that is left, if there are so many groups in all.
  // Each of them lets a set grow, makes a summary of it, and adds that to its own table, which can get all groups of the
  // others by that.
  size_t ContextsToAddUp(uint64_t groups) const {
    const auto work = distinct_->WorkToFinish();
    // The largest tasks at the same time, and nobody knows which contexts come first.
    std::vector<uint64_t> tasks;
    for (const auto& task : work.tasks) tasks.push_back(task.bytes + (groups_.empty() ? 0 : std::min(groups, task.tuples) * distinct_->SummaryBytes()));
    std::ranges::sort(tasks, std::greater());
    std::vector<std::pair<uint64_t, uint64_t>> tables(locals_.size());  // What each takes for all groups, and what it has.
    for (size_t i = 0; i < groups_.size(); ++i) {
      const auto& state = groups_[i].state;
      const auto more = std::min(groups - std::min<uint64_t>(groups, state ? state->size() : 0), work.tuples);
      const auto arrays = state ? state->GrowthBytes(more) : std::nullopt;
      tables[i] = {arrays ? *arrays : 2 * more * GroupRowBytes(), spill_->context_memory[i].size()};
    }
    std::ranges::sort(tables, std::greater());
    // All of them together add no more groups than there are tuples. Each array doubles, with the one before beside it.
    uint64_t needed = work.chunk_bytes + distinct_->KeptFree() / 2, grown = 0, doubled = groups_.empty() ? 0 : 3 * work.tuples * GroupRowBytes();
    const auto free = GroupHeadroom();
    for (size_t n = 0; n < std::min(tables.size(), tasks.size()); ++n) {
      needed += tasks[n];
      grown += tables[n].first;
      doubled += tables[n].second / 4 * 9;
      if (needed + std::min(grown, doubled) > free) return n;
    }
    return tables.size();
  }

  // The same without the number of groups. To count them takes a while if there are many, so only if it matters.
  size_t ContextsToAddUp(const QueryState& query) const {
    std::vector<const GroupState*> states;
    uint64_t most = 0, sum = 0;
    for (const auto& group : groups_) {
      if (!group.state) continue;
      states.push_back(&*group.state);
      sum += group.state->size();
      most = std::max<uint64_t>(most, group.state->size());
    }
    if (sets_have_groups_) {
      // There are at most as many as pairs. To count them takes a while as well.
      const auto pairs = distinct_->WorkToFinish().tuples;
      const auto with = [&](uint64_t groups) { return ContextsToAddUp(sum + std::min(pairs, groups / 10 * 11 + 16)); };
      const auto stop = [&] { return query.IsTerminal(); };
      if (with(pairs) == locals_.size() || with(distinct_->GroupCount(true, stop)) == locals_.size()) return locals_.size();
      return with(distinct_->GroupCount(false, stop));
    }
    const auto fewest = ContextsToAddUp(sum);
    if (most == sum || fewest == locals_.size() || ContextsToAddUp(most) == fewest) return fewest;
    return ContextsToAddUp(DifferentGroups(states, GroupHeadroom() / 8, resource_.get(), [&] { return query.IsTerminal(); }));
  }

  InvokeResult DistinctFinalizeStep(QueryState& query, size_t index, std::unique_lock<std::mutex>& lock) {
    auto distinct = distinct_;
    const bool first = !std::exchange(distinct->finalize_started, true);
    if (first) distinct->DivideTexts();
    if (first && spill_) {
      // From here on nothing asks for room.
      auto contexts = locals_.size();
      if (distinct->Asks()) (void)budget_->state()->StaysShort([&] { return !(contexts = ContextsToAddUp(query)); });
      distinct->StopAsking();
      distinct->LetAddUp(contexts);
      if (!contexts) {
        spill_->spilled = true;
        spill_->phase = GroupSpill::Phase::Flush;
        query.Wake();  // The others come anyway, as after PrepareMerge.
        return InvokeResult::Ready;
      }
    }
    auto& claim = distinct->FinalClaim(index);
    if (!distinct->AllEofWorkersFlushed()) {
      if (claim == SIZE_MAX && (claim = distinct->ClaimEofWorker()) == SIZE_MAX) return InvokeResult::Waiting;
      ProfileScope phase(output_->op, "Distinct.Build", ProfilePhase::Build);
      lock.unlock();
      if (!distinct->FinishWorkerFlush(claim)) return InvokeResult::Ready;
      claim = SIZE_MAX;
      if (distinct->MarkWorkerFlushedEof()) {
        distinct->PrepareFinalTasks();
        query.Wake();
      }
      return InvokeResult::Ready;
    }
    if (claim == SIZE_MAX && (claim = distinct->ClaimFinalTask(index)) == SIZE_MAX) return InvokeResult::Waiting;
    ProfileScope phase(output_->op, "Distinct.Drain", ProfilePhase::Probe);
    lock.unlock();
    auto& local = locals_[index];
    if (groups_.empty()) SizeScalarState(local);
    auto* target = groups_.empty() ? nullptr : &*groups_[index].state;
    if (!distinct->RunFinalStep(index, target, local.accumulators, local.decimals)) return InvokeResult::Ready;
    claim = SIZE_MAX;
    if (distinct->MarkFinalTaskDone()) {
      lock.lock();
      distinct_.reset();
      lock.unlock();
      query.Wake();
    }
    return InvokeResult::Ready;
  }

  static size_t StepAfterInput() {
    const size_t set = PartitionHooks().step_groups.load(std::memory_order_relaxed);
    return set ? set : 32768;
  }

  // One bounded step at end of input, so that a context returns to the
  // scheduler between steps and a cancelled query stops. A context keeps the
  // worker or partition it took until that is finished. The step is the
  // merge's quantum of 32,768 groups.
  InvokeResult RadixFinalizeStep(QueryState& query, size_t index, std::unique_lock<std::mutex>& lock) {
    const size_t step_rows = StepAfterInput();
    auto radix = radix_;
    if (spill_ && !radix->finalize_started) {
      radix->finalize_started = true;
      // The rest of the work adds groups to the partitions and tests no
      // memory limit: a group for each row that no partition has grouped
      // yet, and the groups the contexts kept, which are held twice while
      // they are handed over. Where that may not fit, write the grouping to
      // disk now, while no context has begun. A new group takes its keys,
      // accumulators, decimal sums and moments, in storage that can be twice
      // as large as it needs after it grows, and the text of its row.
      size_t kept = 0;
      for (const auto& memory : spill_->context_memory) kept += memory.size();
      const uint64_t cap = NumericPartitionHooks().replay_budget_cap.load(std::memory_order_relaxed);
      // The groups that a partition drops make room for the next one.
      const auto needed = radix->DirectDictMode() ? radix->DirectFinalizeBytes(GroupLimit())
                          : radix->Deferring() ? GroupsStay(radix->EachHasWholePrefixes()) ? radix->GroupsToCome(WaitingGroupBytes())
                                                              : OnePartitionEach(radix->LargestPartition(WaitingGroupBytes()))
                          : radix->Asks() && BeyondShare() ? radix->BytesToFinish() + radix->KeptFree() / 2
                                                           : 2 * radix->PendingRows() * GroupRowBytes() + radix->PendingBytes();
      radix->StopAsking();
      if (budget_->state()->StaysShort([&] { return std::min(GroupHeadroom(), cap ? cap : UINT64_MAX) < needed + kept; })) {
        spill_->spilled = true;
        spill_->phase = GroupSpill::Phase::Flush;
        query.Wake();
        return InvokeResult::Ready;
      }
    }
    auto& claim = radix->FinalClaim(index);
    if (!radix->AllEofWorkersFlushed()) {
      if (claim == SIZE_MAX && (claim = radix->ClaimEofWorker()) == SIZE_MAX) return InvokeResult::Waiting;
      const size_t w = claim;
      ProfileScope phase(output_->op, "GroupBy.RadixBuild", ProfilePhase::Build);
      lock.unlock();
      if (!HandOverGroups(*radix, w)) return InvokeResult::Ready;
      radix->FinishWorkerFlush(w);
      claim = SIZE_MAX;
      if (radix->MarkWorkerFlushedEof()) query.Wake();
      return InvokeResult::Ready;
    }
    if (!radix->LookedUp()) {
      if (claim == SIZE_MAX && (claim = radix->ClaimLookup()) == SIZE_MAX) return InvokeResult::Waiting;
      ProfileScope lookup(output_->op, "GroupBy.RadixLookup", ProfilePhase::Build);
      lock.unlock();
      const auto [done, wake] = radix->RunLookup(claim, step_rows);
      if (done) claim = SIZE_MAX;
      if (wake) query.Wake();
      return InvokeResult::Ready;
    }
    if (claim == RadixGroupState::kJoinCounts) {
      PublishPartitions(query, index, lock);
      return InvokeResult::Ready;
    }
    if (claim == SIZE_MAX && (claim = radix->ClaimFinalPartition()) == SIZE_MAX) return InvokeResult::Waiting;
    const size_t p = claim;
    ProfileScope drain(output_->op, "GroupBy.RadixDrain", ProfilePhase::Probe);
    lock.unlock();
    auto& pruning = locals_[index].pruning;
    if (!pruning) {
      const auto queued = radix->QueuedRows(p);
      const bool done = radix->DrainPartitionFinal(p, step_rows, GroupLimit());
      if (queued) {
        PartitionHooks().rows_at_end.fetch_add(queued - radix->QueuedRows(p), std::memory_order_relaxed);
        PartitionHooks().contexts_at_end.fetch_or(uint64_t{1} << (index % 64), std::memory_order_relaxed);
      }
      if (!done) return InvokeResult::Ready;
    }
    auto& target = radix->targets()[p].state;
    if (target && ((GroupLimit() && !target->KeepTopK(*GroupLimit())) ||
                   (prefix_ && !radix->CountPrefixes(p, *prefix_, step_rows)) ||
                   (PrefixLimit() && radix->HasWholePrefixes(p) && !target->KeepTopK(*PrefixLimit(), step_rows)))) {
      pruning = true;
      return InvokeResult::Ready;
    }
    // The partitions still to come need the memory of the groups that the limit dropped.
    if (target && (GroupLimit() || PrefixLimit())) target->ShrinkToFit();
    pruning = false;
    claim = SIZE_MAX;
    lock.lock();
    if (radix->MarkFinalPartitionDone()) PublishPartitions(query, index, lock);
    return InvokeResult::Ready;
  }

  // Hands the partitions to the output. On the context that has finished the last one, while all others wait.
  void PublishPartitions(QueryState& query, size_t index, std::unique_lock<std::mutex>& lock) {
    auto* const radix = radix_.get();
    if (prefix_) {
      lock.unlock();
      const bool joined = radix->JoinCounts(*prefix_, StepAfterInput());
      lock.lock();
      radix->FinalClaim(index) = joined ? SIZE_MAX : RadixGroupState::kJoinCounts;
      if (!joined) return;
      if (radix->PrefixesAreCounted()) output_->keys_once.store(true, std::memory_order_relaxed);
    }
    groups_.swap(radix->targets());
    for (auto& local : locals_) {
      local.scratch = KernelScratch(resource_.get());
      std::pmr::vector<uint32_t>(resource_.get()).swap(local.selection);
    }
    for (size_t i = groups_.size(); i-- > 0;) {
      if (groups_[i].state && groups_[i].state->size())
        group_slices_.push_back({i, 0, groups_[i].state->size()});
    }
    CountUnpublished();
    radix_.reset();
    radix_active_.store(false, std::memory_order_release);
    merge_target_ = 0;
    merged_ = true;
    parallel_output_ = true;
    lock.unlock();
    query.Wake();
  }

  // Adds one range of every context's dense counts to the merge target.
  InvokeResult MergeDenseRange(QueryState& query, std::unique_lock<std::mutex>& lock) {
    auto& target = *groups_[*merge_target_].state;
    // merge_offset_ is the next bitmap word to claim.
    const auto words = target.DistinctWords();
    if (merge_offset_ == words) return InvokeResult::Waiting;
    const auto begin = merge_offset_;
    const auto count = std::min(GroupState::kDenseBlockWords, words - begin);
    merge_offset_ += count;
    ++dense_merging_;
    GroupState::DenseCarries carries(resource_.get());
    size_t added = 0;
    lock.unlock();
    for (size_t i = 0; i < groups_.size(); ++i) {
      const auto& source = *groups_[i].state;
      if (i != *merge_target_ && source.size()) added += target.MergeDistinctRange(source, begin, count, carries);
    }
    const auto rows = static_cast<uint32_t>(target.DistinctRows(begin, count));
    lock.lock();
    // Emitting is independent per key as well, so every context emits different
    // blocks. The first one is the last slice, because they are taken from the
    // back, and the ordered buffer keeps key order.
    group_slices_[group_slices_.size() - 1 - begin / GroupState::kDenseBlockWords] = {*merge_target_, begin, begin + count, true, rows};
    target.FinishDistinctRange(added, carries);
    if (--dense_merging_ == 0 && merge_offset_ == words) {
      // Each context frees its own counts before it emits. Freeing all of
      // them here, on one context under the lock, held every other context
      // back for longer than the merge took.
      for (size_t i = 0; i < groups_.size(); ++i) groups_[i].release = i != *merge_target_;
      merge_source_ = groups_.size();
      merge_offset_ = 0;
      dense_merge_ = false;
      merged_ = true;
      CountUnpublished();
      parallel_output_ = true;
      query.Wake();
    }
    return InvokeResult::Ready;
  }

  // How many keys a batch from the arrays may get, except that a step of DenseStep() words is always allowed. With more,
  // a small result would give fewer batches than there are threads. All contexts together take an eighth of the free
  // memory for it.
  static constexpr size_t kDenseBatchRows = 16384;
  size_t DenseBatchRows(size_t publishers) const {
    constexpr size_t kRowBytes = sizeof(int64_t) + sizeof(uint64_t);  // a key and its count
    return std::min<uint64_t>(kDenseBatchRows, GroupHeadroom() / (publishers * 8 * kRowBytes));
  }

  // The words of the smallest batch, which can all be full. Where so many keys would take too much of the free memory,
  // the batches get smaller: the arrays leave little to the next stage as it is.
  static size_t DenseStep(size_t most) {
    constexpr size_t kStep = GroupState::kDenseBlockWords / 2;
    return most == kDenseBatchRows ? kStep : std::clamp<size_t>(most / 64, 1, kStep);
  }

  // Takes the words of the next batch: a step of a block if it has too many keys, or else as many blocks as fit.
  GroupSlice TakeDenseSlice() {
    const auto most = DenseBatchRows(locals_.size()), step = DenseStep(most);
    auto slice = group_slices_.back();
    if (slice.dense_rows > most && slice.end - slice.begin > step) {
      slice.end = group_slices_.back().begin += step;
      return slice;
    }
    group_slices_.pop_back();
    while (!group_slices_.empty() && slice.dense_rows + group_slices_.back().dense_rows <= most &&
           slice.end - slice.begin < GroupState::kDenseStepWords) {
      slice.end = group_slices_.back().end;
      slice.dense_rows += group_slices_.back().dense_rows;
      group_slices_.pop_back();
    }
    return slice;
  }

  size_t GroupBatchRows(const GroupState& groups, size_t begin, size_t end, size_t max_rows = 32768) const {
    const auto count = std::min(max_rows, end - begin);
    if (!output_->set_counts) return count;
    const auto publishers = parallel_output_ ? locals_.size() : 1;
    return SetCountBatchRows(groups, begin, count, SetBatchByteTarget(budget_->state()->limit / publishers));
  }

  GroupContext& SliceSource(const GroupSlice& slice) {
    return slice.source == groups_.size() ? *boundary_groups_ : groups_[slice.source];
  }

  // Call it once group_slices_ is complete. Every context publishes ranges of
  // it, and the one that publishes the last of a source frees it.
  void CountUnpublished() {
    std::erase_if(group_slices_, [](const auto& slice) { return slice.begin == slice.end; });
    group_slices_.reserve(group_slices_.size() + locals_.size());  // Each can give a range back.
    for (const auto& slice : group_slices_) SliceSource(slice).unpublished += slice.end - slice.begin;
    for (auto& source : groups_)
      if (!source.unpublished && !source.release) source.Reset();
  }

  // Claim disjoint ranges of the finalized groups. OrderedBatches bounds
  // speculative output to one batch per context and retains slice order.
  // Called with mutex_ held when all groups are there and the first ones go out. Groups on disk come back one part after
  // the other, so they do not stay.
  void HoldGroups() {
    if (!output_->holds.load(std::memory_order_relaxed) && !(spill_ && spill_->spilled)) output_->Hold(resource_);
  }

  // The same for rows that wait in memory until their part is grouped. The groups of one part go out while the rows of the
  // others wait. Without this, a sort behind it takes them for its own and makes do with less memory.
  void HoldRuns() {
    auto& spill = *spill_;
    if (!spill.numeric_frame_bytes || spill.spilled) return;
    uint64_t frames = 0;
    for (const auto& run : spill.runs) if (run.buffered) frames += run.buffered->frames.size();
    if (output_->holds.load(std::memory_order_relaxed)) output_->held_batches.store(frames * spill.numeric_frame_bytes, std::memory_order_relaxed);
    else output_->Hold(resource_, frames * spill.numeric_frame_bytes);
  }

  InvokeResult PublishGroupSlice(QueryState& query, size_t index, std::unique_lock<std::mutex>& lock) {
    ProfileScope phase(output_->op);
    HoldGroups();
    if (spill_ && spill_->flush_slices) {
      if (ordered_.front_ready() && DrainOrdered()) query.Wake();
      if (spill_->active_publishers == 0) {
        if (!ordered_.empty()) {
          std::lock_guard output_lock(output_->mutex);
          if (output_->batch) return output_->BlockProducer();
          return InvokeResult::Waiting;
        }
        output_->holds.store(false, std::memory_order_release);
        spill_->position = SIZE_MAX;
        StartSerialFlush();
        query.Wake();
        return InvokeResult::Ready;
      }
      return InvokeResult::Waiting;
    }
    if (group_slices_.empty() || !ordered_.available(index)) {
      {
        std::lock_guard output_lock(output_->mutex);
        if (output_->batch) return output_->BlockProducer();
        if (!ordered_.empty()) return InvokeResult::Waiting;
        if (collect_)
          output_->table.emplace(MakeTable(prefix_ ? prefix_->schema : plan_->schema, collected_resource_, std::move(collected_)));
        finished_ = true;
        output_->Notify();
      }
      // Wake can run the cancellation hook inline, which locks the output.
      query.Wake();
      return InvokeResult::Ready;
    }
    auto slice = group_slices_.back();
    const bool dense_words = slice.dense_words;
    if (dense_words) slice = TakeDenseSlice();
    auto& source = SliceSource(slice);
    const auto begin = slice.begin;
    auto count = dense_words ? slice.end - begin : GroupBatchRows(*source.state, begin, slice.end);
    if (!dense_words) {
      slice.end = begin + count;
      if ((group_slices_.back().begin += count) == group_slices_.back().end) group_slices_.pop_back();
    }
    const bool has_more_slices = !group_slices_.empty();
    ordered_.Reserve(index, next_ordinal_++, 1);
    if (spill_) ++spill_->active_publishers;
    lock.unlock();
    auto& target = *source.state;
    const uint64_t flush_reserve = spill_ ? FlushReserveBytes(target) : 0;
    std::optional<Batch> batch;
    bool spill_slice = false;
    if (dense_words) {
      try {
        auto keys = target.EmitDistinct(budget_, begin, count);
        if (keys.num_rows()) batch = KeepGroups(std::move(keys));
      } catch (const EngineError& error) {
        if (!spill_ || error.code() != ErrorCode::ResourceLimit) throw;
        spill_slice = true;
      }
    } else {
      // This looks at each group, so not under the lock.
      count = StringBatchRows(target, begin, count, locals_.size());
      if (spill_ && GroupHeadroom() < flush_reserve &&
          (count < slice.end - begin || has_more_slices)) {
        spill_slice = true;
      } else {
        while (true) {
          try {
            batch = FinishRows(query, target.plan, target, begin, count);
            break;
          } catch (const EngineError& error) {
            if (error.code() != ErrorCode::ResourceLimit) throw;
            if (spill_ && (count <= 1 || GroupHeadroom() < flush_reserve)) {
              spill_slice = true;
              break;
            }
            if (count <= 1) throw;
            count /= 2;
          }
        }
      }
    }
    lock.lock();
    if (spill_) --spill_->active_publishers;
    if (spill_slice) {
      group_slices_.push_back(slice);
      ordered_.Publish(index, {});
      DrainOrdered();
      spill_->flush_slices = true;
      if (spill_->active_publishers == 0 && ordered_.empty()) {
        output_->holds.store(false, std::memory_order_release);
        spill_->position = SIZE_MAX;
        StartSerialFlush();
      }
      query.Wake();
      return InvokeResult::Ready;
    }
    slice.begin += count;
    if (slice.begin != slice.end) group_slices_.push_back(slice);
    ordered_.Publish(index, std::move(batch));
    if (!(source.unpublished -= count)) {
      lock.unlock();
      source.Reset();
      lock.lock();
    }
    if (spill_ && spill_->flush_slices) {
      DrainOrdered();
      if (spill_->active_publishers == 0 && ordered_.empty()) {
        output_->holds.store(false, std::memory_order_release);
        spill_->position = SIZE_MAX;
        StartSerialFlush();
      }
    }
    query.Wake();
    return InvokeResult::Ready;
  }

  bool MergeExceedsHeadroom(size_t total_rows, bool parallel, size_t largest_index,
                            uint64_t extra_bytes = 0) const {
    const auto free = GroupHeadroom();
    if (extra_bytes >= free) return true;
    const uint64_t used_groups = spill_->memory.size();
    const uint64_t key_vec = plan_->keys.size() * sizeof(int64_t);
    const uint64_t acc_vec = plan_->values.size() * sizeof(Accumulator);
    const uint64_t dec_vec = has_decimal_sums_ ? plan_->values.size() * sizeof(DecimalSum) : 0;
    const uint64_t fixed_row = key_vec + plan_->keys.size() + acc_vec + dec_vec +
        sizeof(GroupHash) + moment_bytes_per_group_ + 8;
    const uint64_t max_vec = std::max<uint64_t>({key_vec, acc_vec, dec_vec, uint64_t{16}});
    // Account for power-of-2 destination capacity rounding (including when all
    // rows hash into one skewed partition) plus overlapping growth of the
    // largest vector during its final doubling.
    const uint64_t rounded = total_rows > (UINT64_MAX / 2)
        ? UINT64_MAX
        : std::bit_ceil(std::max<size_t>(total_rows, 16));
    const uint64_t cap_slots = parallel
        ? (total_rows > (UINT64_MAX / 2) ? UINT64_MAX : std::max<uint64_t>(rounded, uint64_t{total_rows} * 2))
        : rounded;
    const uint64_t overlap_slots = parallel ? uint64_t{total_rows} : cap_slots / 2;
    const uint64_t already_in_largest = parallel ? 0 : spill_->context_memory[largest_index].size();
    const uint64_t ceiling = free > UINT64_MAX - already_in_largest ? UINT64_MAX : free + already_in_largest;
    WorkingBound peak(ceiling);
    peak.Add(extra_bytes);
    if (parallel) peak.Add(total_rows, sizeof(uint32_t) * 2);
    peak.Add(cap_slots, fixed_row);
    peak.Add(overlap_slots, max_vec);
    if (has_variable_groups_) {
      const bool only_key_texts = !collects_numbers_ &&
          std::ranges::none_of(plan_->values, [](const auto& e) {
            return StoresBytes(e->op) || e->type.has_byte_offsets() || e->type.is_nested();
          }) &&
          std::ranges::none_of(groups_, [](const auto& g) { return g.state && g.state->HasKeyDictionaries(); });
      if (!parallel && only_key_texts && groups_[largest_index].state) {
        const size_t to_merge = total_rows - groups_[largest_index].state->size();
        if (const auto growth = groups_[largest_index].state->GrowthBytes(to_merge)) {
          // FinishGroups merges each source into `largest` and immediately resets it.
          // Text blocks never move, so net text block growth is bounded by sum_other +
          // max_other + kLastBlock even if all sources have disjoint strings.
          uint64_t sum_other = 0, max_other = 0;
          for (size_t i = 0; i < groups_.size(); ++i) {
            if (i == largest_index || !groups_[i].state) continue;
            const uint64_t b = groups_[i].state->strings.bytes();
            sum_other += b;
            max_other = std::max(max_other, b);
          }
          WorkingBound extra(free);
          extra.Add(extra_bytes);
          extra.Add(*growth);
          extra.Add(groups_[largest_index].key_storage->NextBlock());
          if (sum_other) {
            extra.Add(sum_other);
            extra.Add(max_other);
            extra.Add(StringPool::kLastBlock);
          }
          extra.Add(std::min<uint64_t>(1u << 20, budget_->state()->limit / 16));
          return extra.bytes() >= free;
        }
      }
      WorkingBound source_fixed(used_groups);
      source_fixed.Add(total_rows, fixed_row - 8);
      const uint64_t var_bytes = used_groups > source_fixed.bytes() ? used_groups - source_fixed.bytes() : 0;
      uint64_t merged = collects_numbers_ ? 0 : UINT64_MAX;
      if (collects_numbers_)
        for (const auto& group : groups_) {
          const auto room = group.state->RoomForCollected(0, 0);
          if (!room) {
            merged = UINT64_MAX;
            break;
          }
          // Each context can have a string of the result twice for a moment.
          merged += room->merged + 2 * room->largest;
        }
      if (merged / 2 < var_bytes) peak.Add(merged);
      else peak.Add(var_bytes, 2);
    }
    return peak.bytes() >= ceiling;
  }

  // The storage of one group without its text: lookup, keys, accumulators,
  // moments and decimal sums.
  size_t GroupRowBytes() const {
    return 32 + moment_bytes_per_group_ + 9 * plan_->keys.size() + sizeof(Accumulator) * plan_->values.size() +
        (has_decimal_sums_ ? sizeof(DecimalSum) * plan_->values.size() : 0);
  }

  bool MergeWouldExceedShare(size_t rows) const {
    return rows > GroupHeadroom() / 2 / GroupRowBytes();
  }

  // Hands one range of a context's groups to the partitions. Returns whether
  // it was the last. Groups that share long strings take many times the memory
  // of their table once each is written out. So a step goes by the memory that
  // is left. If what waits takes a quarter of that, each context merges more
  // than it adds, and at half of it no context adds any.
  bool HandOverGroups(RadixGroupState& radix, size_t context) {
    const auto step = std::clamp<uint64_t>(GroupHeadroom() / (8 * groups_.size()), 1, 8 << 20);
    const bool done = radix.PartialBytes() <= GroupHeadroom() / 2 &&
        radix.FlushLocalGroupState(context, groups_[context], 32768, step);
    if (radix.PartialBytes() > GroupHeadroom() / 4) radix.DrainPartials(context, 2 * step);
    return done;
  }

  // Whether the contexts that turn their arrays into hash tables now can do so at the same time.
  bool ExpansionsFit() const {
    uint64_t missing = 0;
    for (size_t c = 0; c < groups_.size(); ++c) {
      const uint64_t most = spill_->expanding[c], has = spill_->context_memory[c].size();
      missing += most > has ? most - has : 0;
    }
    return missing <= GroupHeadroom();
  }

  bool GroupMemoryPressure([[maybe_unused]] const GroupState& group,
                           bool parallel_input = false,
                           bool parallel_replay = false,
                           size_t context_bytes = 0) const {
    // Other stages (notably join builds and collected output) can stay live
    // across the entire disk pass. Repartition only when the table itself
    // consumes its share of the remaining space.
    const auto free = GroupHeadroom();
    const auto used = spill_->memory.size();
    if (parallel_replay) {
      // Completed replay partitions drop their lookups and publish directly
      // without a second merge copy. Keep one third of the remaining headroom
      // free for in-flight frames, table growth and downstream output batches.
      return used >= free * 2;
    }
    // Dense membership and count arrays keep their capacity until materialization.
    if (group.DistinctWords()) return used >= free;
    if (parallel_input && spill_->parallel_flush &&
        !spill_->oversized_keys.load(std::memory_order_relaxed)) {
      // A single dominant context still needs full vector-doubling headroom
      // before flushing, and wide fixed-width aggregate tables or small worker
      // counts can triple concurrently if every worker doubles in lockstep.
      const auto self_limit = has_variable_groups_ ? free / 4 : free / 3;
      if (context_bytes >= self_limit) return true;
      if (groups_.size() >= 8 && plan_->values.size() <= 4) return used >= (free / 4) * 3;
      return used >= free / 2;
    }
    // Variable-width arenas may need to serialize an oversized key before release.
    if (has_variable_groups_) return used >= free / 3 && (!collects_numbers_ || spill_->phase != GroupSpill::Phase::Input || CollectedMemoryPressure());
    // Growing tables can hold an old vector and its double-sized replacement at once.
    return used >= free / 2;
  }

  // What a row adds to the values that quantiles and lists of numbers collect.
  uint64_t CollectedWidth() const {
    uint64_t width = 0;
    for (const auto& e : plan_->values) if (e->op == Op::Collect) width += *MostCollected(e->left->type);
    return width;
  }

  // Whether the values that the contexts collect can be too much after their next batches. Each context can copy a string into one
  // twice as large. And to write the largest string takes two copies of it: the frame, and the part of that for one file.
  // If all strings double in one batch, a context can hold most of the memory before it has looked at them. Then it counts as if
  // everything that it holds could double.
  bool CollectedMemoryPressure() const {
    uint64_t more = 0, largest = 0, together = 0;
    for (size_t i = 0; i < spill_->collected.size(); ++i) {
      const auto& memory = spill_->context_memory[i];
      const auto room = spill_->collected[i].value_or(GroupState::CollectedRoom{.more = memory.size(), .largest = std::min(memory.size(), memory.largest())});
      more += room.more;
      together += room.largest;
      largest = std::max(largest, room.largest);
    }
    return GroupHeadroom() < more + std::max(together, 2 * largest) + KeptFree();
  }

  // The share that GroupMemoryPressure allows leaves room to copy the whole
  // table, and for whatever else the query may need. Text never moves, so a
  // table that is mostly text could hold far more. That is safe only if what
  // else the query needs has a bound. The only context reads its input itself. A
  // top-K without ties takes at most 128 groups at the end. No expression builds
  // strings, and no string that is stored has been long. The file tells what a
  // scan holds of its pages, and the plan what its expressions do. Decoded text
  // can be longer, up to 2 GiB in a page or a batch with 32-bit offsets. There
  // are up to three such copies: a page or a dictionary, the column, and its
  // selected rows.
  void BindLargeTable(const ScanProjection& projection) {
    if (groups_.size() != 1 || !GroupLimit() || GroupLimit()->keep_ties ||
        !(input_->scan || input_->HasSource() || input_->table) || has_distinct_ || prefix_ || moment_bytes_per_group_) return;
    const auto texts = std::ranges::count_if(plan_->keys, [](const auto& key) { return key->type.has_byte_offsets(); });
    const auto builds = [](const auto& self, const BoundExpr& e) -> bool {
      CheckStack();
      if (e.op != Op::Column && e.op != Op::Literal && (e.type.has_byte_offsets() || e.type.is_nested())) return true;
      const auto operand = [&](const auto& child) { return child && self(self, *child); };
      return operand(e.left) || operand(e.right) || operand(e.otherwise) || std::ranges::any_of(e.fields, operand);
    };
    const auto simple = [&](const auto& e) { return !builds(builds, *e); };
    if (!texts || !std::ranges::all_of(plan_->values, simple) || !std::ranges::all_of(plan_->predicates, simple) ||
        !std::ranges::all_of(plan_->keys, [&](const auto& key) {
          return key->type.has_byte_offsets() ? key->op == Op::Column : simple(key);
        })) return;
    std::vector<bool> read(input_->schema.fields.size());
    if (input_->scan) {
      for (const auto c : projection.outputs) read[c] = true;
      for (const auto c : projection.filters) read[c] = true;
    } else {
      for (const auto* list : {&plan_->keys, &plan_->values, &plan_->predicates})
        for (const auto& e : *list) VisitColumnRefs(*e, [&](size_t c) { read[c] = true; });
    }
    uint64_t columns = 0;
    for (size_t c = 0; c < read.size(); ++c) {
      const auto type = input_->schema.fields[c].type;
      if (!read[c] || (!type.has_byte_offsets() && !type.is_nested())) continue;
      if (type.is_nested() || type.offset_width() != 4) return;
      ++columns;
    }
    const uint64_t limit = budget_->state()->limit;
    const auto pages = input_->scan ? input_->scan->LargestReadBytes(projection, limit) : std::optional<uint64_t>(0);
    if (!pages) return;
    WorkingBound reserve(limit);
    reserve.Add(columns, LargestTextBatch().load(std::memory_order_relaxed));
    reserve.Add(detail::ReductionWorkingBytes(*plan_, *pages, 1, limit));
    reserve.Add(spill_->input_bytes);
    if (reserve.bytes() >= limit) return;
    large_table_reserve_ = std::max(reserve.bytes(), limit / 4);
    spill_->long_key_bytes = std::max<uint64_t>(1, std::min<uint64_t>(16 << 10, limit / 1024) / texts);
  }

  // Whether the only context has a table that takes its share of the memory.
  bool LargeInputTable() const {
    return groups_[0].state && groups_[0].state->size() && GroupMemoryPressure(*groups_[0].state);
  }

  uint64_t OwnTableGrowth(size_t index) const {
    if (!groups_[index].state) return UINT64_MAX;
    const auto g = groups_[index].state->GrowthBytes(spill_->input_rows);
    if (!g) return UINT64_MAX;
    WorkingBound total(UINT64_MAX);
    total.Add(*g);
    total.Add(groups_[index].key_storage->NextBlock());
    total.Add(spill_->scan_read_bytes);
    bool text_keys = false;
    size_t wide_decimals = 0;
    for (const auto& key : plan_->keys) {
      if (!InternedGroupKey(key->type)) continue;
      if (key->type.has_byte_offsets()) text_keys = true;
      else ++wide_decimals;
    }
    if (text_keys) total.Add(spill_->input_bytes, 2);
    if (wide_decimals) total.Add(spill_->input_rows * wide_decimals, 2 * sizeof(Int128));
    return total.bytes();
  }

  // Whether per-context input tables must flush before taking their next morsel.
  // Once GroupMemoryPressure's conservative share is exceeded, plans whose next-morsel
  // growth is bounded by GrowthBytes() + BoundRows() can keep growing in memory as long
  // as headroom covers all contexts' worst-case next morsels plus flush space.
  bool InputTablesMustSpill(size_t index) const {
    if (!GroupMemoryPressure(*groups_[index].state, true, false, spill_->context_memory[index].size()))
      return false;
    if (!bounded_input_groups_ || spill_->oversized_input.load(std::memory_order_relaxed))
      return true;
    spill_->beyond_share.store(true, std::memory_order_relaxed);
    const uint64_t more = spill_->GrowthToCome();
    const uint64_t flush_room = std::max<uint64_t>(KeptFree(), 4 * SerialFlushFrameBytes());
    return more >= UINT64_MAX - flush_room || GroupHeadroom() < more + flush_room;
  }

  bool InputTableMustSpill() const {
    if (!LargeInputTable()) return false;
    if (!large_table_reserve_ || spill_->oversized_keys.load(std::memory_order_relaxed)) return true;
    const auto growth = groups_[0].state->GrowthBytes(spill_->input_rows);
    if (!growth) return true;
    // A flush and the groups of the top-K need far less than the reserve, and
    // come when the scan holds no batch.
    const uint64_t used = budget_->state()->Used(), table = spill_->memory.size();
    return GroupHeadroom() < *growth + std::max<uint64_t>(large_table_reserve_, used > table ? used - table : 0);
  }

  // What the groups of so many waiting rows take while each context groups the rows of one partition. A quarter more,
  // because the partitions differ.
  uint64_t OnePartitionEach(uint64_t partition_bytes) const { return partition_bytes * groups_.size() / 4 * 5; }
  // What a group of waiting rows takes at most, without its text. Each text has an entry in a pool, and a place in its lookup.
  size_t WaitingGroupBytes() const {
    constexpr size_t kText = 32, kWide = kText + sizeof(Int128);  // A wide number is stored like a text.
    size_t bytes = GroupRowBytes();
    for (const auto& key : plan_->keys) if (InternedGroupKey(key->type)) bytes += key->type.has_byte_offsets() ? kText : kWide;
    return bytes;
  }
  // Whether a partition can keep most of its groups, or something of each, until all partitions are grouped. Else a limit
  // drops them, and the next partition gets their memory. With a second sort key all groups can tie, and the moments of a
  // variance stay in any case. A limit for prefixes drops nothing if a partition has only some of the tuples of each.
  bool GroupsStay(bool whole_prefixes) const {
    const auto* const limit = !PrefixLimit() ? GroupLimit() : whole_prefixes ? PrefixLimit() : nullptr;
    return !limit || limit->keep_ties || moment_bytes_per_group_;
  }
  // Whether the whole input can wait and be grouped in three quarters of the memory that is left. A filter can only make
  // it fewer rows. All partitions are grouped before the first one is handed on. If the groups stay, they take the place of
  // the rows partition by partition, and each row can have a group of its own. `groups` are those that a context has so far.
  bool RowsCanWait(size_t partitions, const GroupState& groups, bool groups_stay) const {
    const auto text = groups.AverageKeyText();
    const auto bytes = input_rows_known_ ? RadixGroupState::DeferredBytes(*plan_, input_rows_, text) : std::nullopt;
    const auto room = budget_->state()->Available() / 4 * 3;
    const auto group = WaitingGroupBytes() + text;
    if (!bytes || *bytes > room || input_rows_ > UINT64_MAX / 8 / group / groups_.size()) return false;
    if (groups_stay) return *bytes <= room / 3 * 2 && input_rows_ * group <= room;
    return OnePartitionEach(input_rows_ / partitions * group) <= room - *bytes;
  }

  // How long a text can be if copies of it have to fit into what KeptFree leaves. Zero if there is too little memory for each
  // context to go by that.
  uint64_t LongestText() const {
    const auto texts = std::ranges::count_if(plan_->keys, [](const auto& e) { return InternedGroupKey(e->type); }) +
        std::ranges::count_if(plan_->values, [](const auto& e) { return e->type.has_byte_offsets(); });
    const auto per_context = budget_->state()->limit / locals_.size();
    return per_context < GroupSpill::text_flush_bytes ? 0 : std::min<uint64_t>(8 << 20, per_context / 64) / 2 / std::max<size_t>(1, texts);
  }

  // Whether GroupState::GrowthOfPartition knows all that the groups of this plan take. It does not see the bytes that some
  // aggregates store. With texts, only from 128 MiB for each context: with less, a single long text would often find too little
  // memory free if the groups had stayed until then.
  bool GrowthIsKnown() const {
    return (!has_variable_groups_ || (budget_->state()->limit / locals_.size() >= (128u << 20) && LongestText() &&
                                      !spill_->oversized_keys.load(std::memory_order_relaxed))) &&
           std::ranges::none_of(plan_->values, [](const auto& e) { return StoresBytes(e->op) || e->type.is_nested(); });
  }

  // What a grouping leaves free when its tables ask before they grow: an eighth of what it can have. Until all contexts have
  // finished their batches, the rows of these wait in it. Then it has the buffers that write to disk, which are smaller if
  // less is free, see ParallelFlushFrameBytes.
  uint64_t KeptFree() const { return (GroupHeadroom() + spill_->memory.size()) / 8; }

  // Whether the rows that wait as they came have to go to disk before more input comes. There has to be room for the next
  // batches of all contexts, and then for more: either to write, or at the end to group what waits, one partition for each
  // context. If only a few of these fit at a time, that still takes less time than the disk. A partition that does not fit
  // alone goes there by itself, see StartReplays.
  bool NumericMemoryPressure() const {
    const auto& spill = *spill_;
    const auto tables = (groups_.size() + 3) / 4 * (spill.numeric_rows / spill.partitions.size()) * GroupRowBytes() / 2 * 3;
    return GroupHeadroom() < std::max(spill.kept_free, tables) + spill.GrowthToCome();
  }

  // Whether the partitions have to go to disk before more input comes.
  bool RadixMemoryPressure() const {
    if (radix_->Full()) return true;
    // Rows that wait for the end need little more there, because each context groups one partition and keeps few groups.
    if (radix_->Deferring()) return spill_->memory.size() / 2 >= GroupHeadroom();
    if (!BeyondShare()) return false;
    // If no table grows without asking, the groups can have all but what stays free.
    return !radix_->Asks() || radix_->LongText() || !GrowthIsKnown() || GroupHeadroom() <= radix_->KeptFree();
  }

  // Whether the partitions take so much that all their tables may be unable to double at the same time.
  bool BeyondShare() const {
    const auto free = GroupHeadroom();
    const auto used = spill_->memory.size();
    if (spill_->parallel_flush && !spill_->oversized_keys.load(std::memory_order_relaxed)) {
      // The same room as GroupMemoryPressure leaves contexts that flush in
      // parallel. No context holds a table of its own share here, so the
      // limit for one context does not apply.
      if (groups_.size() >= 8 && plan_->values.size() <= 4) return used >= (free / 4) * 3;
      return used >= free / 2;
    }
    return has_variable_groups_ ? used >= free / 3 : used >= free / 2;
  }

  // Writes a partitioned grouping to the spill partitions, one frame a call.
  // First each worker's own groups and its staged rows, then each partition.
  // Contexts claim the workers and the partitions between them, as at end of
  // input, where the frames can be written in parallel; otherwise context
  // zero takes them all in turn. No input invocation runs meanwhile.
  //
  // A partition gives up memory at every step: its queued partial batches go
  // to disk as they are, then its table without its lookup, then its queued
  // rows through a small table at a time.
  InvokeResult RadixSpillStep(QueryState& query, size_t index, std::unique_lock<std::mutex>& lock) {
    ProfileScope flush(output_->op, "GroupBy.Spill");
    auto& spill = *spill_;
    auto radix = radix_;
    const bool parallel = spill.parallel_flush && !spill.oversized_keys.load(std::memory_order_relaxed);
    if (!parallel && index != 0) return InvokeResult::Waiting;
    if (!radix->spill_started) {
      radix->spill_started = true;
      // Input invocations have settled. Scan tails can still borrow selection
      // indices and scan columns, but expression temporaries can be released.
      for (auto& local : locals_) local.scratch = KernelScratch(resource_.get());
    }
    const size_t frame_bytes = parallel ? ParallelFlushFrameBytes() : SerialFlushFrameBytes();
    const size_t frame_rows = parallel ? std::max<size_t>(16384, frame_bytes / 32) : 16384;
    auto& claim = radix->FinalClaim(index);
    auto& cursor = radix->SpillCursor(index);
    const auto write = [&](const GroupState& groups) {
      std::optional<Batch> frame(groups.EncodePartials(budget_, spill.frame_schema, cursor.offset, frame_rows, frame_bytes));
      spill.Write(query, budget_, spill.partitions, frame, 0, resource_.get(), index);
      return InvokeResult::Ready;
    };
    if (!radix->AllEofWorkersFlushed()) {
      if (claim == SIZE_MAX && (claim = radix->ClaimEofWorker()) == SIZE_MAX) return InvokeResult::Waiting;
      const size_t w = claim;
      lock.unlock();
      if (cursor.stage == 0) {
        if (auto& bitmap = spill.put_aside[w]) {
          if (cursor.offset < bitmap->SpillExtent()) return write(*bitmap);
          bitmap.reset();
        }
        // The partitions already hold the groups a worker handed over before
        // the spill began.
        cursor.offset = radix->LocalFlushPosition(w);
        cursor.stage = 1;
      }
      if (groups_[w].state) {
        auto& state = *groups_[w].state;
        if (cursor.offset < state.SpillExtent()) return write(state);
        groups_[w].Reset();
      }
      radix->FinishWorkerFlush(w);
      claim = SIZE_MAX;
      cursor = {};
      if (radix->MarkWorkerFlushedEof()) query.Wake();
      return InvokeResult::Ready;
    }
    if (claim == SIZE_MAX && (claim = radix->ClaimFinalPartition()) == SIZE_MAX) return InvokeResult::Waiting;
    const size_t p = claim;
    lock.unlock();
    if (cursor.stage == 0) {
      if (auto frame = radix->PopPartials(p)) {
        spill.Write(query, budget_, spill.partitions, frame, 0, resource_.get(), index);
        return InvokeResult::Ready;
      }
      cursor.stage = 1;
    }
    while (true) {
      if (cursor.stage == 1) {
        radix->DropPartitionLookup(p);
        auto& target = radix->targets()[p];
        if (target.state && cursor.offset < target.state->SpillExtent()) return write(*target.state);
        target.Reset();
        cursor.offset = 0;
        cursor.stage = 2;
      }
      if (!radix->DrainSpillSlice(p, std::min<size_t>(frame_rows, 65536))) break;
      cursor.stage = 1;
    }
    claim = SIZE_MAX;
    cursor = {};
    lock.lock();
    if (radix->MarkFinalPartitionDone()) {
      radix_.reset();
      radix_active_.store(false, std::memory_order_release);
      const bool more_input = !eof_ || spill.pending_work_count > 0;
      for (size_t i = 0; i < groups_.size(); ++i) {
        auto& g = groups_[i];
        g.Reset();
        if (more_input) {
          spill.PrepareFloatingRows(*plan_, InputPlan(), budget_);
          g.Init(&spill.context_memory[i], spill.float_rows ? *spill.float_rows : *plan_);
          if (bounded_input_groups_) spill.next_growth[i] = locals_[i].finished ? 0 : OwnTableGrowth(i);
        }
      }
      spill.beyond_share.store(false, std::memory_order_relaxed);
      spill.source = 0;
      spill.position = 0;
      if (!more_input) spill.Push(spill.partitions, 1);
      spill.phase = more_input ? GroupSpill::Phase::Input : GroupSpill::Phase::Read;
      query.Wake();
    }
    return InvokeResult::Ready;
  }

  size_t SpillPublishRows(size_t publishers) const {
    const auto free = GroupHeadroom();
    const size_t row_bytes = has_variable_groups_ ? 512 : 64;
    return std::clamp<size_t>(free / (publishers * 8) / row_bytes, 1024, 32768);
  }

  bool CanParallelPublishReplays() const {
    return spill_->replays.size() > 1 &&
        budget_->state()->limit / groups_.size() >= (4u << 20);
  }

  size_t OutputBatchRows(const GroupState& groups, size_t begin, size_t end,
                         size_t max_rows, size_t publishers) const {
    return StringBatchRows(groups, begin, GroupBatchRows(groups, begin, end, max_rows), publishers);
  }

  // How many of `count` groups go into one output batch by their strings. The
  // table stores a string that many groups share once, but the batch repeats
  // it for each.
  size_t StringBatchRows(const GroupState& groups, size_t begin, size_t count, size_t publishers) const {
    if (count <= 1) return count;
    // All contexts together get a sixteenth of the limit at least, unless free memory is even tighter.
    const uint64_t free = GroupHeadroom();
    const uint64_t least = std::min<uint64_t>(1u << 20, budget_->state()->limit / (publishers * 16));
    uint64_t byte_target = std::max<uint64_t>(least, free / (publishers * 8));
    if (choice_) byte_target /= 2;
    if (free) {
      const uint64_t cap = std::max<uint64_t>(1, free / (publishers * (choice_ ? 4 : 2)));
      byte_target = std::min(byte_target, cap);
    }
    struct Text { size_t column; uint64_t room; };
    // Not from the budget: a spill publishes its groups when nothing is left of it.
    std::vector<Text> keys, values;
    // Tuples that are counted for each prefix leave only the prefix and the counts.
    const bool counts = CountsPrefixes(groups.plan);
    const auto key_count = counts ? prefix_->keys.size() : groups.plan.keys.size();
    const auto value_count = counts ? 0 : groups.plan.values.size();
    const uint64_t coded = (choice_ || output_->keys_once.load(std::memory_order_relaxed)) ? 0 : output_->accepts_coded_text;
    for (size_t c = 0; c < key_count + value_count; ++c) {
      if (c < key_count && c < 64 && (coded & (uint64_t{1} << c)) && groups.KeyDictionary(c)) continue;
      if (c < key_count && c < 64 && !choice_ && (output_->counted_text & (uint64_t{1} << c))) continue;
      const auto type = groups.plan.schema.fields[c].type;
      if (!type.has_byte_offsets() && (c < key_count || !type.is_nested())) continue;
      // Also for 64-bit offsets: a list that becomes a key of such bytes can hold a column with 32-bit ones.
      if (c < key_count) keys.push_back({c, INT32_MAX});
      else values.push_back({c - key_count, INT32_MAX});
    }
    if (keys.empty() && values.empty()) return count;
    // Mostly even the longest key would fit in every row.
    if (values.empty() && !groups.HasKeyDictionaries() &&
        groups.strings.longest() <= std::min<uint64_t>(byte_target, INT32_MAX) / keys.size() / count)
      return count;
    uint64_t total = 0;
    for (size_t r = 0; r < count; ++r) {
      const auto id = begin + r;
      bool fits = true;
      auto add = [&](Text& text, uint64_t bytes) {
        fits &= bytes <= text.room;
        text.room -= std::min(text.room, bytes);
        total += bytes;
      };
      for (auto& key : keys)
        if (groups.Valid(id)[key.column]) add(key, groups.KeyText(key.column, groups.Key(id)[key.column]).size());
      for (auto& value : values) {
        const auto& state = groups.accumulators()[id * value_count + value.column];
        if (state.count) add(value, groups.aggregate_storage.strings[state.sum].size());
      }
      if (r && (!fits || total > byte_target)) return r;
    }
    return count;
  }

  // Called with mutex_ held when a slice found no memory. Batches that are being made or wait in the
  // output hold some of it. The context that finishes one wakes the others, and so does the consumer
  // that takes one. When there are none, waiting would never end. But the last one may have left
  // after the refusal, so the slice gets one more try.
  InvokeResult WaitForSpillOutput(std::exception_ptr refused) {
    const bool again = std::exchange(spill_->publish_refused, false);
    DrainOrdered();
    {
      std::lock_guard output_lock(output_->mutex);
      if (output_->batch) return output_->BlockProducer();
    }
    for (size_t i = 0; i < spill_->replays.size(); ++i)
      if (groups_[i].readers || groups_[i].releasing) return InvokeResult::Waiting;
    if (again) std::rethrow_exception(std::move(refused));
    spill_->publish_refused = true;
    return InvokeResult::Ready;
  }

  InvokeResult PublishSpillSlice(QueryState& query, size_t index, std::unique_lock<std::mutex>& lock) {
    ProfileScope phase(output_->op);
    if (ordered_.front_ready() && DrainOrdered()) query.Wake();
    if (group_slices_.empty()) {
      bool any_active = false;
      for (size_t i = 0; i < spill_->replays.size(); ++i) {
        if (groups_[i].readers || groups_[i].releasing || spill_->replays[i].remaining_rows) {
          any_active = true;
          break;
        }
      }
      if (any_active || !ordered_.empty()) {
        if (ordered_.front_ready()) {
          std::lock_guard output_lock(output_->mutex);
          if (output_->Full()) return output_->BlockProducer();
          return InvokeResult::Ready;
        }
        return InvokeResult::Waiting;
      }
      for (size_t i = 0; i < spill_->replays.size(); ++i) groups_[i].Reset();
      spill_->replays.clear();
      spill_->phase = GroupSpill::Phase::Read;
      query.Wake();
      return InvokeResult::Ready;
    }
    if (!ordered_.available(index)) {
      if (ordered_.front_ready()) {
        std::lock_guard output_lock(output_->mutex);
        if (output_->Full()) return output_->BlockProducer();
        return InvokeResult::Ready;
      }
      return InvokeResult::Waiting;
    }
    auto& slice = group_slices_.back();
    const size_t slice_source = slice.source;
    auto& source = groups_[slice_source];
    auto& replay = spill_->replays[slice_source];
    const auto begin = slice.begin;
    const auto count = OutputBatchRows(*source.state, begin, slice.end,
                                       SpillPublishRows(groups_.size()), groups_.size());
    slice.begin += count;
    if (slice.begin == slice.end) group_slices_.pop_back();
    ++source.readers;
    ordered_.Reserve(index, next_ordinal_++, 1);
    lock.unlock();
    auto& target = *source.state;
    std::optional<Batch> batch;
    size_t reduced = count;
    std::exception_ptr refused;
    while (reduced) {
      try {
        batch = FinishRows(query, target.plan, target, begin, reduced);
        break;
      } catch (const EngineError& error) {
        if (error.code() != ErrorCode::ResourceLimit) throw;
        reduced /= 2;
        if (!reduced) refused = std::current_exception();
      }
    }
    lock.lock();
    if (refused) {
      // Not even one row fits. Give the slice back, and its place in the output.
      if (!group_slices_.empty() && group_slices_.back().source == slice_source &&
          group_slices_.back().begin == begin + count)
        group_slices_.back().begin = begin;
      else
        group_slices_.push_back({slice_source, begin, begin + count});
      --source.readers;
      ordered_.Publish(index, {});
      return WaitForSpillOutput(std::move(refused));
    }
    spill_->publish_refused = false;
    replay.remaining_rows -= reduced;
    if (reduced < count) {
      group_slices_.push_back({slice_source, begin + reduced, begin + count});
    }
    ordered_.Publish(index, std::move(batch));
    DrainOrdered();
    if (!--source.readers && replay.remaining_rows == 0) {
      source.releasing = true;
      lock.unlock();
      source.Reset();
      lock.lock();
      source.releasing = false;
    }
    query.Wake();
    return InvokeResult::Ready;
  }

  // The size of one frame of partials where context zero writes them all.
  size_t SerialFlushFrameBytes() const { return std::clamp<uint64_t>(budget_->state()->limit / 64, 1, 1 << 20); }

  // The size of one frame of partials where every context writes frames at
  // once: large, since each frame is a round trip to an I/O thread, within
  // what the contexts can hold together.
  size_t ParallelFlushFrameBytes() const {
    const auto free_bytes = GroupHeadroom();
    const auto per_context = budget_->state()->limit / groups_.size();
    const uint64_t target = per_context >= (128u << 20) || spill_->long_key_bytes
        ? std::min<uint64_t>(16 << 20, per_context / 16)
        : std::min<uint64_t>(8 << 20, per_context / 64);
    const uint64_t free_cap = std::max<uint64_t>(64 << 10, free_bytes / groups_.size() / 8);
    return static_cast<size_t>(std::min(target, free_cap));
  }

  InvokeResult FlushContext(QueryState& query, size_t index, std::unique_lock<std::mutex>& lock) {
    auto& spill = *spill_;
    ProfileScope phase(output_->op, spill.spilled ? "GroupBy.Spill" : "GroupBy.Partition");
    auto& position = spill.flush_offsets[index];
    if (position == SIZE_MAX) return InvokeResult::Waiting;
    auto& group = groups_[index];
    auto& bitmap = spill.put_aside[index];
    auto& state = bitmap ? *bitmap : *group.state;
    if (position == 0) locals_[index].scratch = KernelScratch(resource_.get());
    if (position < state.SpillExtent()) {
      const size_t bytes = ParallelFlushFrameBytes();
      lock.unlock();
      std::optional<Batch> batch(state.EncodePartials(budget_, spill.frame_schema, position, std::max<size_t>(16384, bytes / 32), bytes));
      if (!spill.numeric.empty() && !spill.spilled) spill.numeric[index].Append(*batch);
      else spill.Write(query, budget_, spill.partitions, batch, 0, resource_.get(), index);
      return InvokeResult::Ready;
    }
    if (!spill.numeric.empty()) {
      lock.unlock();
      auto& numeric = spill.numeric[index];
      numeric.Finish();
      if (spill.spilled) {
        // Under pressure, drain one frame per partition per I/O task.
        std::pmr::vector<std::pair<size_t, Batch>> parts(resource_.get());
        for (size_t p = 0; p < numeric.partitions.size(); ++p) {
          auto& frames = numeric.partitions[p].frames;
          if (frames.empty()) continue;
          parts.emplace_back(p, frames.back());
          frames.pop_back();
        }
        if (!parts.empty()) {
          spill.WriteParts(query, budget_, spill.partitions, index, std::move(parts));
          return InvokeResult::Ready;
        }
      }
      lock.lock();
    }
    if (bitmap) {
      bitmap.reset();
      position = 0;
      return InvokeResult::Ready;
    }
    const bool more_input = !eof_ || spill.pending_work_count > 0;
    group.Reset();
    if (more_input) {
      group.Init(&spill.context_memory[index], *plan_);
      if (bounded_input_groups_) spill.next_growth[index] = locals_[index].finished ? 0 : OwnTableGrowth(index);
    }
    position = SIZE_MAX;
    if (++spill.flushed_sources == groups_.size()) {
      std::ranges::fill(spill.flush_offsets, 0);
      spill.flushed_sources = 0;
      spill.beyond_share.store(false, std::memory_order_relaxed);
      if (spill.spilled) {
        if (more_input) NumericPartitionHooks().input_flushes.fetch_add(1, std::memory_order_relaxed);
        spill.numeric.clear();
      }
      spill.phase = more_input ? GroupSpill::Phase::Input : GroupSpill::Phase::Read;
      if (!more_input) spill.Push(spill.partitions, 1);
      query.Wake();
    }
    return InvokeResult::Ready;
  }

  // Size a window of disjoint partitions from the remaining query budget.
  // Buffered integer rows have a known upper bound per group. For files
  // estimate the expansion from their byte sizes and adapt after a retry.
  bool StartReplays() {
    auto& spill = *spill_;
    if (spill.max_replay_width <= 1 || groups_.size() < 2) return false;
    uint64_t ram_budget = (GroupHeadroom() / 3) * 2;
    if (const uint64_t cap = NumericPartitionHooks().replay_budget_cap.load(std::memory_order_relaxed))
      ram_budget = std::min(ram_budget, cap);
    auto available = ram_budget;
    const auto limit = std::min(groups_.size(), spill.max_replay_width);
    size_t width = 0;
    for (auto run = spill.runs.rbegin(); run != spill.runs.rend() && width < limit; ++run) {
      if (run->level != 1) break;
      const auto units = run->buffered ? run->buffered->rows : run->file->size();
      const auto cost = run->buffered ? GroupRowBytes() : spill.replay_expansion;
      if (units > available / cost) break;
      available -= units * cost;
      ++width;
    }
    if (!width || (width == 1 && !spill.runs.back().buffered)) return false;

    // For disjoint numeric runs we can append to the K survivors with an
    // empty lookup. Give each context consecutive runs so ties still arrive
    // in publication order. Keep the normal window on a tight budget or retry.
    size_t runs = width;
    uint64_t reserve_rows = 0;
    if (GroupLimit() && !GroupLimit()->keep_ties && width == groups_.size() &&
        width < spill.runs.size() && spill.runs.back().buffered) {
      const auto capacity = std::min<uint64_t>(UINT32_MAX, ram_budget / width / GroupRowBytes());
      uint64_t largest = 0;
      for (const auto& run : spill.runs) {
        if (!run.buffered || run.file || run.level != 1) { largest = capacity; break; }
        largest = std::max(largest, run.buffered->rows);
      }
      if (largest < capacity && GroupLimit()->rows <= capacity - largest) {
        runs = spill.runs.size();
        reserve_rows = largest + GroupLimit()->rows;
      }
    }
    spill.replays.reserve(width);
    for (size_t i = 0; i < width; ++i) {
      auto& replay = spill.replays.emplace_back(resource_.get());
      replay.run = i * runs / width;
      replay.end = (i + 1) * runs / width;
      replay.reserve_rows = reserve_rows;
    }
    spill.phase = GroupSpill::Phase::ParallelRead;
    return true;
  }

  InvokeResult ReplayContext(QueryState& query, size_t index, std::unique_lock<std::mutex>& lock) {
    auto& spill = *spill_;
    if (index >= spill.replays.size() || spill.replays[index].done) return InvokeResult::Waiting;
    auto& replay = spill.replays[index];
    auto& group = groups_[index];
    const auto& run = spill.runs[spill.runs.size() - 1 - replay.run];
    const auto& plan = *plan_;
    if (!spill.replay_limited && !replay.limited && !replay.pruning) {
      if (!run.buffered && !replay.read_pending) {
        const auto& file = *run.file;
        replay.read_pending = true;
        const size_t read_byte_target = std::clamp<size_t>(
            budget_->state()->limit / (spill.replays.size() * 32), 64 << 10, 4 << 20);
        lock.unlock();
        ProfileScope reading(output_->op, "GroupBy.Spill");
        query.StartIO(index, [&replay, &file, &spill, budget = budget_, read_byte_target] {
          size_t rows = 0;
          size_t bytes = 0;
          try {
            while (rows < 32768 && bytes < read_byte_target) {
              const auto pos_before = replay.reader.offset();
              auto frame = replay.reader.Next(file, spill.frame_schema, budget);
              if (!frame) {
                replay.eof = true;
                break;
              }
              rows += frame->num_rows();
              bytes += replay.reader.offset() - pos_before;
              replay.frames.push_back(std::move(*frame));
            }
          } catch (const EngineError& error) {
            if (error.code() != ErrorCode::ResourceLimit) throw;
            replay.frames.clear();
            replay.limited = true;
          }
        });
        return InvokeResult::Ready;
      }
      if (run.buffered || !replay.frames.empty()) {
        lock.unlock();
        try {
          ProfileScope merge(output_->op, "GroupBy.Merge", ProfilePhase::Probe);
          if (!group.state) {
            group.Init(&spill.memory, plan);
            if (!run.buffered) {
              // Narrow spill records still expand to full accumulators.
              // Leave a third of this run's share for frames and scratch.
              const auto allowance = run.file->size() * spill.replay_expansion;
              group.state->ReserveReplay(run.file->rows(), allowance - allowance / 3);
            }
          }
          if (run.buffered && !replay.next_frame) {
            const auto rows = replay.reserve_rows ? replay.reserve_rows : run.buffered->rows;
            group.state->ReserveReplay(rows, rows * GroupRowBytes());
          }
          // Keep buffered sources intact until the whole window succeeds.
          const auto frames = run.buffered ? std::span(run.buffered->frames).subspan(replay.next_frame)
                                           : std::span(replay.frames);
          for (const auto& frame : frames) {
            group.state->MergePartials(frame);
            merge.rows += frame.num_rows();
            replay.limited = GroupMemoryPressure(*group.state, false, true);
            if (replay.limited) break;
            if (run.buffered) {
              ++replay.next_frame;
              if (merge.rows >= 32768) break;
            }
          }
          if (run.buffered) replay.eof = replay.next_frame == run.buffered->frames.size();
        } catch (const EngineError& error) {
          if (error.code() != ErrorCode::ResourceLimit) throw;
          replay.limited = true;
        }
        replay.frames.clear();
        replay.read_pending = false;
        if (!replay.limited && !replay.eof) return InvokeResult::Ready;
        if (!replay.limited && replay.eof && group.state) group.state->DropLookup();
        lock.lock();
      } else if (group.state) {
        group.state->DropLookup();
      }
    }
    if (GroupLimit() && !spill.replay_limited && !replay.limited && group.state) {
      replay.pruning = true;
      lock.unlock();
      if (!group.state->KeepTopK(*GroupLimit())) return InvokeResult::Ready;
      if (replay.run + 1 < replay.end) {
        ++replay.run;
        replay.next_frame = 0;
        replay.pruning = replay.eof = false;
        return InvokeResult::Ready;
      }
      lock.lock();
    }
    spill.replay_limited |= replay.limited;
    replay.done = true;
    if (++spill.completed_replays == spill.replays.size()) {
      spill.completed_replays = 0;
      if (spill.replay_limited) {
        // Nothing in this window has been published. Reduce the replay width
        // and raise the expansion estimate so the next attempt fits without
        // collapsing immediately to single-threaded replay.
        for (size_t i = 0; i < spill.replays.size(); ++i) groups_[i].Reset();
        spill.max_replay_width = spill.replays.size() <= 2 ? 1 : (spill.replays.size() * 2) / 3;
        spill.replay_expansion = std::min<size_t>(64, spill.replay_expansion + std::max<size_t>(2, spill.replay_expansion / 2));
        spill.replay_limited = false;
        spill.replays.clear();
        spill.phase = GroupSpill::Phase::Read;
      } else {
        spill.runs.resize(spill.runs.size() - spill.replays.back().end);
        HoldRuns();
        spill.publish_replay = 0;
        if (CanParallelPublishReplays()) {
          // Each context may give a slice back when there is no memory for a longer list.
          group_slices_.reserve(spill.replays.size() + groups_.size());
          for (size_t i = spill.replays.size(); i-- > 0;) {
            groups_[i].readers = 0;
            groups_[i].releasing = false;
            const size_t rows = groups_[i].state ? groups_[i].state->size() : 0;
            spill.replays[i].remaining_rows = rows;
            if (rows)
              group_slices_.push_back({i, 0, rows});
            else
              groups_[i].Reset();
          }
          spill.phase = GroupSpill::Phase::ParallelPublish;
        } else {
          spill.phase = GroupSpill::Phase::Publish;
        }
      }
      query.Wake();
    }
    return InvokeResult::Ready;
  }

  bool CanSpillInputGroups() const {
    if (!spill_ || groups_.empty() || radix_ || !spill_->numeric.empty() || distinct_) return false;
    return std::ranges::any_of(groups_, [](const GroupContext& g) { return g.state && g.state->size() > 0; });
  }

  void StartSerialFlush() {
    spill_->spilled = true;
    spill_->parallel_flush = false;
    spill_->phase = GroupSpill::Phase::Flush;
  }

  uint64_t FlushReserveBytes(const GroupState& target) const {
    const uint64_t single_row = target.strings.longest() + 256;
    const uint64_t need = std::max<uint64_t>(2 * SerialFlushFrameBytes(), 2 * single_row);
    return std::min<uint64_t>(budget_->state()->limit / 4, need);
  }

  InvokeResult SpillRemainingTarget(QueryState& query, const GroupState& target) {
    const auto target_index = *merge_target_;
    const auto start_pos = target.DistinctWords() ? group_output_ * 64 : group_output_;
    std::ranges::fill(spill_->flush_offsets, 0);
    spill_->flush_offsets[target_index] = start_pos;
    spill_->source = target_index;
    spill_->position = start_pos;
    output_->holds.store(false, std::memory_order_release);
    merge_target_.reset();
    merged_ = false;
    merger_ = UINT32_MAX;
    group_output_ = 0;
    StartSerialFlush();
    query.Wake();
    return InvokeResult::Ready;
  }

  InvokeResult SpillStep(QueryState& query) {
    using Phase = GroupSpill::Phase;
    auto& spill = *spill_;
    auto& position = spill.position;
    const auto& plan = *plan_;
    const auto frame_bytes = SerialFlushFrameBytes();
    if (spill.phase == Phase::Flush) {
      ProfileScope flush(output_->op, "GroupBy.Spill");
      auto encode_range = [&](const GroupState& state, size_t& pos, size_t end_pos, size_t prefix) {
        const auto max_rows = std::min<size_t>(16384, end_pos - pos);
        std::optional<Batch> batch;
        for (size_t target_bytes = frame_bytes;;) {
          const size_t before = pos;
          try {
            batch = state.EncodePartials(budget_, spill.frame_schema, pos, max_rows, target_bytes, prefix);
            break;
          } catch (const EngineError& error) {
            pos = before;
            if (error.code() != ErrorCode::ResourceLimit || target_bytes <= 1) throw;
            target_bytes /= 2;
          }
        }
        spill.Write(query, budget_, spill.partitions, batch, 0, resource_.get());
      };
      if (spill.flush_slices) {
        while (!group_slices_.empty()) {
          auto& slice = group_slices_.back();
          auto& source = SliceSource(slice);
          auto& state = *source.state;
          const size_t start_pos = slice.dense_words ? slice.begin * 64 : slice.begin;
          const size_t end_pos = slice.dense_words ? slice.end * 64 : slice.end;
          if (position < start_pos || position > end_pos) position = start_pos;
          if (position < end_pos) {
            const size_t prefix = &state.plan == plan_.get() ? 0 : plan_->keys.size();
            encode_range(state, position, end_pos, prefix);
            if (position >= end_pos) {
              const auto span = slice.end - slice.begin;
              group_slices_.pop_back();
              position = SIZE_MAX;
              if (!(source.unpublished -= span)) source.Reset();
            }
            return InvokeResult::Ready;
          }
          const auto span = slice.end - slice.begin;
          group_slices_.pop_back();
          position = SIZE_MAX;
          if (!(source.unpublished -= span)) source.Reset();
        }
        boundary_groups_.reset();
        for (auto& g : groups_) g.Reset();
        spill.flush_slices = false;
        parallel_output_ = false;
        merge_target_.reset();
        merged_ = false;
        spill.source = 0;
        position = 0;
        spill.beyond_share.store(false, std::memory_order_relaxed);
        spill.Push(spill.partitions, 1);
        spill.phase = Phase::Read;
        return InvokeResult::Ready;
      }
      if (spill.distinct_flush_op == 0 && spill.source == 0 && position == 0) {
        // Input invocations have settled. Scan tails can still borrow selection
        // indices and scan columns, but expression temporaries can be released.
        // Without keys, a context's accumulators index the strings and moments
        // that its scratch keeps for them, and more rows follow this flush.
        for (auto& local : locals_) {
          auto kept = std::move(local.scratch.aggregate_storage);
          local.scratch = KernelScratch(resource_.get());
          local.scratch.aggregate_storage = std::move(kept);
        }
      }
      const bool more_input = !eof_ || spill.pending_work_count > 0;
      if (distinct_) {
        while (spill.distinct_flush_op < distinct_->num_operands()) {
          const size_t d = spill.distinct_flush_op;
          if (auto frame = distinct_->PopSpillKeyFrame(d, spill.frame_schema, 16384, frame_bytes)) {
            spill.Write(query, budget_, spill.distinct_files[d], frame, 0, resource_.get());
            return InvokeResult::Ready;
          }
          ++spill.distinct_flush_op;
        }
        spill.distinct_flush_op = 0;
        NumericPartitionHooks().set_writes.fetch_add(1, std::memory_order_relaxed);
        if (more_input) distinct_->ResetAfterSpill();
        else distinct_.reset();
      }
      while (spill.source < groups_.size()) {
        auto& group = groups_[spill.source];
        auto& bitmap = spill.put_aside[spill.source];
        if (!bitmap && !group.state) {
          ++spill.source;
          position = spill.source < groups_.size() ? spill.flush_offsets[spill.source] : 0;
          continue;
        }
        auto& state = bitmap ? *bitmap : *group.state;
        if (position < state.SpillExtent()) {
          const size_t prefix = &state.plan == plan_.get() ? 0 : plan_->keys.size();
          encode_range(state, position, state.SpillExtent(), prefix);
          return InvokeResult::Ready;
        }
        if (bitmap) {
          bitmap.reset();
          position = spill.flush_offsets[spill.source];
          continue;
        }
        group.Reset();
        if (more_input) {
          spill.PrepareFloatingRows(plan, InputPlan(), budget_);
          group.Init(&spill.context_memory[spill.source], spill.float_rows ? *spill.float_rows : plan);
          if (bounded_input_groups_)
            spill.next_growth[spill.source] = locals_[spill.source].finished ? 0 : OwnTableGrowth(spill.source);
        }
        ++spill.source;
        position = spill.source < groups_.size() ? spill.flush_offsets[spill.source] : 0;
      }
      spill.source = 0;
      std::ranges::fill(spill.flush_offsets, 0);
      position = 0;
      spill.beyond_share.store(false, std::memory_order_relaxed);
      if (more_input) {
        spill.phase = Phase::Input;
        return InvokeResult::Ready;
      }
      if (has_distinct_) {
        for (size_t d = 0; d < spill.distinct_files.size(); ++d)
          GroupSpill::PushTo(spill.distinct_files[d], spill.distinct_runs[d], 1);
        spill.distinct_replay_op = 0;
        spill.phase = Phase::DistinctRead;
        return InvokeResult::Ready;
      }
      spill.Push(spill.partitions, 1);
      spill.phase = Phase::Read;
    }

    if (spill.phase == Phase::DistinctRead) {
      while (spill.distinct_replay_op < spill.distinct_runs.size() &&
             spill.distinct_runs[spill.distinct_replay_op].empty()) {
        ++spill.distinct_replay_op;
      }
      if (spill.distinct_replay_op == spill.distinct_runs.size()) {
        if (groups_.empty()) {
          Finish(query);
          return finished_ ? InvokeResult::Ready : InvokeResult::OutputBlocked;
        }
        spill.Push(spill.partitions, 1);
        spill.phase = Phase::Read;
        return InvokeResult::Ready;
      }
      const size_t d = spill.distinct_replay_op;
      if (!spill.distinct_table && !spill.splitting) {
        std::vector<Type> types;
        types.reserve(plan_->keys.size() + 1);
        for (const auto& k : plan_->keys) types.push_back(k->type);
        types.push_back(distinct_plan_->operands[d].expr->type);
        spill.distinct_table.emplace(&spill.memory, types, plan_->keys.size());
      }
      spill.phase = Phase::DistinctConsume;
      ProfileScope read(output_->op, "GroupBy.Spill");
      NumericPartitionHooks().set_reads.fetch_add(1, std::memory_order_relaxed);
      // As many bytes as one frame had before it was divided. Each way to an I/O thread and back wakes two threads, and the pieces can be small.
      query.StartIO(0, [&spill, d, bytes = spill.splitting ? SplitReadBytes() : SerialFlushFrameBytes(), budget = budget_] {
        // Keep the file through reduction. A set can fit even when the
        // running totals of its groups need another split.
        const auto& file = spill.distinct_runs[d].back().file;
        spill.reader.Next(*file, spill.frame_schema, budget, bytes, spill.frames);
        std::ranges::reverse(spill.frames);
      });
      return InvokeResult::Ready;
    }

    if (spill.phase == Phase::DistinctConsume) {
      const size_t d = spill.distinct_replay_op;
      auto& runs = spill.distinct_runs[d];
      const unsigned level = runs.back().level;
      std::optional<Batch> frame;  // None at the end of the file.
      if (spill.splitting && spill.frames.size() > 1) {
        ProfileScope split_frames(output_->op, "GroupBy.Spill");
        if (spill.WriteTogether(query, budget_, spill.distinct_files[d], spill.frames, level, resource_.get())) {
          spill.phase = Phase::DistinctRead;
          return InvokeResult::Ready;
        }
      }
      if (!spill.frames.empty()) {
        frame = std::move(spill.frames.back());
        spill.frames.pop_back();
      }
      if (spill.splitting) {
        if (frame) {
          ProfileScope split_frame(output_->op, "GroupBy.Spill");
          spill.Write(query, budget_, spill.distinct_files[d], frame, level, resource_.get());
        } else {
          spill.reader = SpillReader{};
          runs.pop_back();
          GroupSpill::PushTo(spill.distinct_files[d], runs, level + 1);
          spill.splitting = false;
        }
        if (spill.frames.empty()) spill.phase = Phase::DistinctRead;
        return InvokeResult::Ready;
      }

      auto& table = *spill.distinct_table;
      auto& reducer = spill.distinct_reducer;
      const bool can_split = frame ? !table.empty() || frame->num_rows() > 1
                                   : !groups_.empty() && table.size() > 1;
      bool split = false;
      try {
        ProfileScope drain(output_->op, "Distinct.Drain", ProfilePhase::Probe);
        if (frame) {
          // A list that doubles can take twice what it needs. If it does not fit for that reason, the file is divided and written again.
          table.ReserveMore(frame->num_rows());
          table.MergeKeyFrame(*frame);
          drain.rows = frame->num_rows();
          split = table.size() > 1 && DistinctMemoryPressure();
        } else {
          // Stay in DistinctConsume at EOF until all tuples have contributed.
          // No partial may reach the group files while we can still retry.
          auto& local = locals_[0];
          if (groups_.empty()) SizeScalarState(local);
          const bool done = reducer.Step(&spill.memory, table, distinct_plan_->operands[d].reductions,
                                         local.accumulators, local.decimals, DistinctReducer::kStepRows);
          split = reducer.summary && reducer.summary->size() > 1 && DistinctMemoryPressure();
          if (!split && !done) return InvokeResult::Ready;
        }
      } catch (const EngineError& error) {
        if (error.code() != ErrorCode::ResourceLimit || !can_split || level >= 16) throw;
        split = true;
      }

      spill.phase = spill.frames.empty() ? Phase::DistinctRead : Phase::DistinctConsume;
      if (split) {
        if (level >= 16)
          throw EngineError(ErrorCode::ResourceLimit, "distinct partition exceeds working memory");
        spill.frames.clear();
        spill.phase = Phase::DistinctRead;
        spill.distinct_table.reset();
        reducer.summary.reset();
        reducer.next = 0;
        spill.reader = SpillReader{};
        spill.splitting = true;
      } else if (!frame) {
        spill.reader = SpillReader{};
        runs.pop_back();
        spill.distinct_table.reset();
        if (reducer.summary) {
          spill.distinct_summary_next = 0;
          // Storage that grows holds its old and new copies for a moment.
          spill.distinct_summary_step =
              std::clamp<uint64_t>(GroupHeadroom() / 8 / GroupRowBytes(), 1, DistinctReducer::kStepRows);
          spill.phase = Phase::DistinctEmit;
        }
      }
      return InvokeResult::Ready;
    }

    if (spill.phase == Phase::DistinctEmit) {
      auto& summary = spill.distinct_reducer.summary;
      if (spill.distinct_summary_group) {
        auto& sg = *spill.distinct_summary_group->state;
        if (spill.distinct_summary_pos < sg.SpillExtent()) {
          ProfileScope emit_spill(output_->op, "GroupBy.Spill");
          std::optional<Batch> batch(sg.EncodePartials(budget_, spill.frame_schema, spill.distinct_summary_pos, 16384, frame_bytes));
          spill.Write(query, budget_, spill.partitions, batch, 0, resource_.get());
          return InvokeResult::Ready;
        }
        spill.distinct_summary_group.reset();
        spill.distinct_summary_pos = 0;
      }
      if (spill.distinct_summary_next < summary->size()) {
        const size_t end = spill.distinct_summary_next + spill.distinct_summary_step;
        spill.distinct_summary_group.emplace();
        spill.distinct_summary_group->Init(&spill.memory, *plan_);
        spill.distinct_summary_group->state->AddDistinct(*summary, spill.distinct_summary_next, end);
        spill.distinct_summary_group->state->DropLookup();
        spill.distinct_summary_next = end;
        return InvokeResult::Ready;
      }
      summary.reset();
      spill.phase = Phase::DistinctRead;
      return InvokeResult::Ready;
    }

    auto& group = groups_[spill.replays.empty() ? 0 : spill.publish_replay];
    if (spill.phase == Phase::Read) {
      if (!spill.numeric.empty()) {
        // Join one partition's frame lists across contexts without copying
        // the payloads. The coordinator runs outside the pipeline lock.
        auto run = std::allocate_shared<GroupSpill::BufferedRun>(
            ResourceAllocator<GroupSpill::BufferedRun>(resource_), resource_.get());
        for (auto& source : spill.numeric) {
          auto& frames = source.partitions.back().frames;
          for (const auto& frame : frames) run->rows += frame.num_rows();
          run->frames.insert(run->frames.end(), frames.begin(), frames.end());
          source.partitions.pop_back();
        }
        if (run->rows) spill.runs.push_back({{}, 1, std::move(run)});
        if (spill.numeric.front().partitions.empty()) spill.numeric.clear();
        return InvokeResult::Ready;
      }
      // A part that waited can have gone to disk since then.
      if (output_->holds.load(std::memory_order_relaxed)) HoldRuns();
      if (spill.runs.empty()) {
        DrainOrdered();
        if (!ordered_.empty()) {
          std::lock_guard lock(output_->mutex);
          if (output_->Full()) return output_->BlockProducer();
          return InvokeResult::Ready;
        }
        {
          std::lock_guard lock(output_->mutex);
          if (collect_) output_->table.emplace(MakeTable(plan.schema, collected_resource_, std::move(collected_)));
          finished_ = true;
          output_->Notify();
        }
        return InvokeResult::Ready;
      }
      if (!collect_) {
        DrainOrdered();
        // A published batch stays on the working budget until its consumer
        // takes it. Reading the next frame on top of it can exceed a budget
        // that fits one partition, so wait for the output slot first.
        std::lock_guard lock(output_->mutex);
        if (!ordered_.empty() || output_->batch) return output_->BlockProducer();
      }
      if (!group.state && !spill.splitting && !spill.one_frame) {
        auto& run = spill.runs.back();
        if (!(run.file && run.buffered) && StartReplays()) return InvokeResult::Ready;
        if (run.buffered) {
          // Even a single partition may be too large (e.g. skew). Give it
          // to the ordinary disk replay, which can repartition recursively.
          if (!run.file)
            NumericPartitionHooks().buffered_disk_fallbacks.fetch_add(1, std::memory_order_relaxed);
          query.StartIO(0, [&run, budget = budget_] {
            if (!run.file) run.file.emplace(budget->state()->ledger);
            auto& frames = run.buffered->frames;
            size_t rows = 0;
            while (!frames.empty() && rows < 32768) {
              SpillWriter::Write(*run.file, frames.back(), budget);
              rows += frames.back().num_rows();
              frames.pop_back();
            }
            if (frames.empty()) run.buffered.reset();
          });
          return InvokeResult::Ready;
        }
      }
      if (!group.state && !spill.splitting) group.Init(&spill.memory, plan);
      spill.phase = Phase::Consume;
      ProfileScope read(output_->op, "GroupBy.Spill");
      const auto bytes = spill.splitting ? SplitReadBytes() : spill.one_frame ? 0 : spill.read_bytes;
      query.StartIO(0, [&spill, bytes, budget = budget_] {
        auto& file = spill.runs.back().file;
        spill.reader.Next(*file, spill.frame_schema, budget, bytes, spill.frames);
        if (spill.frames.empty()) file.reset();
        std::ranges::reverse(spill.frames);
      });
      return InvokeResult::Ready;
    }

    if (spill.phase == Phase::Consume) {
      const unsigned level = spill.runs.back().level;
      if (spill.splitting && spill.frames.size() > 1) {
        ProfileScope split_frames(output_->op, "GroupBy.Spill");
        if (spill.WriteTogether(query, budget_, spill.partitions, spill.frames, level, resource_.get())) {
          spill.phase = Phase::Read;
          return InvokeResult::Ready;
        }
      }
      if (!spill.frames.empty()) {
        std::optional<Batch> frame(spill.frames.back());
        spill.frames.pop_back();
        // Later frames of the same read still hold part of the budget.
        const bool read_ahead = !spill.frames.empty();
        if (spill.splitting) {
          ProfileScope split_frame(output_->op, "GroupBy.Spill");
          spill.Write(query, budget_, spill.partitions, frame, level, resource_.get());
        } else {
          bool split, short_alone = false;
          const bool can_split = group.state->size() || frame->num_rows() > 1;
          try {
            ProfileScope merge(output_->op, "GroupBy.Merge", ProfilePhase::Probe);
            group.state->MergePartials(*frame);
            if (output_->op) merge.rows = frame->num_rows();
            split = GroupMemoryPressure(*group.state) && group.state->size() > 1;
            if (split && read_ahead) {
              frame.reset();
              spill.frames.clear();
              short_alone = GroupMemoryPressure(*group.state);
            }
          } catch (const EngineError& error) {
            // An oversized row can exhaust the budget before the pressure
            // check. A single row in an empty table cannot be split further.
            if (error.code() != ErrorCode::ResourceLimit || (!read_ahead && (!can_split || level >= 16))) throw;
            split = true;
          }
          if (split) {
            if (!read_ahead && level >= 16)
              throw EngineError(ErrorCode::ResourceLimit, "group partition exceeds working memory");
            // Replay the parent from its first frame, one frame per read. This
            // avoids serializing the growing merge table while memory is
            // tight. A merge that ran short beside frames read ahead is first
            // tried again without them, unless it is short without them too.
            group.Reset();
            spill.reader = SpillReader{};
            spill.frames.clear();
            spill.one_frame = true;
            spill.splitting = !read_ahead || short_alone;
            // One file has far fewer groups than all that ChooseSpillFiles expected.
            if (spill.splitting && spill.usual_files) spill.partitions.resize(spill.usual_files);
          }
        }
        if (spill.frames.empty()) spill.phase = Phase::Read;
      } else {
        spill.reader = SpillReader{};
        spill.runs.pop_back();
        spill.one_frame = false;
        if (spill.splitting) {
          spill.Push(spill.partitions, level + 1);
          spill.splitting = false;
          spill.phase = Phase::Read;
        } else {
          group.state->DropLookup();
          spill.phase = Phase::Publish;
        }
      }
      return InvokeResult::Ready;
    }

    auto& target = *group.state;
    if (GroupLimit() && position == 0 && !target.KeepTopK(*GroupLimit())) return InvokeResult::Ready;
    if (position == target.size()) {
      DrainOrdered();
      if (!ordered_.empty()) {
        std::lock_guard lock(output_->mutex);
        if (output_->Full()) return output_->BlockProducer();
        return InvokeResult::Ready;
      }
      group.Reset();
      position = 0;
      if (spill.replays.empty() || ++spill.publish_replay == spill.replays.size()) {
        spill.replays.clear();
        spill.phase = Phase::Read;
      }
    } else {
      const auto max_rows = SpillPublishRows(1);
      const bool multi_buffer = max_rows > 1024;
      if (ordered_.front_ready()) DrainOrdered();
      {
        std::lock_guard lock(output_->mutex);
        if (output_->stopped) return InvokeResult::Finished;
        if (!ordered_.available(0) || (multi_buffer ? output_->Full() : output_->batch.has_value()))
          return output_->BlockProducer();
      }
      auto n = OutputBatchRows(target, position, target.size(), max_rows, 1);
      std::optional<Batch> batch;
      while (true) {
        try {
          batch = FinishRows(query, plan, target, position, n);
          break;
        } catch (const EngineError& error) {
          if (error.code() != ErrorCode::ResourceLimit || n <= 1) throw;
          n /= 2;
        }
      }
      position += n;
      if (batch) {
        ordered_.Reserve(0, next_ordinal_++, 1);
        ordered_.Publish(0, std::move(batch));
        DrainOrdered();
      }
    }
    return InvokeResult::Ready;
  }

  bool CanMergeCollectedNumbers(const GroupState& target) const {
    if (plan_->values.size() != 1 || plan_->values[0]->op != Op::Collect ||
        plan_->keys.size() != 1 || InternedGroupKey(plan_->keys.front()->type) ||
        collect_ || prefix_ || choice_ || has_distinct_ || output_->set_counts ||
        !std::holds_alternative<std::monostate>(pruning_)) return false;
    const auto& type = plan_->values[0]->left->type;
    if (type.has_byte_offsets() || type.is_nested() || target.size() <= GroupState::small_groups) return false;

    // Map at most one ordinary merge step. Allow a single publisher the
    // same share of free memory as StringBatchRows.
    size_t partials = 0;
    for (const auto& group : groups_) partials += group.state->size();
    return partials > target.size() && partials <= 32768 && budget_->state()->Used() <= GroupHeadroom() / 8;
  }

  InvokeResult FinishGroups(QueryState& query, std::unique_lock<std::mutex>& lock) {
    auto& target = *groups_[*merge_target_].state;
    if (!merged_ && !merge_source_ && CanMergeCollectedNumbers(target)) {
      // Only merger_ may change these groups.
      lock.unlock();
      try {
        if (const auto bytes = GroupNumberMerge::BatchBytes(groups_, 4 << 20))
          number_merge_ = std::allocate_shared<GroupNumberMerge>(ResourceAllocator<GroupNumberMerge>(resource_),
                                                                 resource_.get(), groups_, target, bytes, &query);
      } catch (const EngineError& error) {
        if (!spill_ || error.code() != ErrorCode::ResourceLimit) throw;
        number_merge_.reset();
      }
      lock.lock();
      if (number_merge_) {
        merged_ = true;
        return InvokeResult::Ready;
      }
    }
    if (!merged_) {
      std::size_t remaining = 32768;
      while (merge_source_ < groups_.size() && remaining) {
        if (merge_source_ == *merge_target_) { ++merge_source_; continue; }
        auto& source = *groups_[merge_source_].state;
        size_t extent = source.size();
        if (target.CoversDistinct(source)) {
          extent = extent ? target.DistinctWords() : 0;
          const auto words = std::min((remaining + 63) / 64, extent - merge_offset_);
          target.MergeDistinctWords(source, merge_offset_, words);
          merge_offset_ += words;
          remaining -= std::min(remaining, words * 64);
        } else {
          const auto count = std::min(remaining, extent - merge_offset_);
          size_t done_rows = 0;
          bool partial_row = false;
          try {
            target.Merge(source, merge_offset_, count, {}, &done_rows, &partial_row);
          } catch (const EngineError& error) {
            if (!spill_ || error.code() != ErrorCode::ResourceLimit || partial_row) throw;
            merge_offset_ += done_rows;
            if (merge_offset_ == extent) {
              groups_[merge_source_].Reset();
              ++merge_source_;
              merge_offset_ = 0;
            }
            std::ranges::fill(spill_->flush_offsets, 0);
            if (merge_source_ < groups_.size()) spill_->flush_offsets[merge_source_] = merge_offset_;
            spill_->source = 0;
            spill_->position = spill_->flush_offsets[0];
            merge_target_.reset();
            merged_ = false;
            merger_ = UINT32_MAX;
            merge_source_ = 0;
            merge_offset_ = 0;
            StartSerialFlush();
            query.Wake();
            return InvokeResult::Ready;
          }
          merge_offset_ += count;
          remaining -= count;
        }
        if (merge_offset_ == extent) {
          groups_[merge_source_].Reset();
          ++merge_source_;
          merge_offset_ = 0;
        }
      }
      if (merge_source_ < groups_.size()) return InvokeResult::Ready;
      if (!target.DistinctWords())
        target.DropLookup();
      merged_ = true;
      return InvokeResult::Ready;
    }
    HoldGroups();
    if (!group_output_ && GroupLimit() && target.size() > GroupState::small_groups) {
      // Only this context has the final table, see merger_.
      lock.unlock();
      bool done = false;
      try {
        done = target.KeepTopK(*GroupLimit());
      } catch (const EngineError& error) {
        if (!spill_ || error.code() != ErrorCode::ResourceLimit) throw;
        lock.lock();
        return SpillRemainingTarget(query, target);
      }
      lock.lock();
      if (!done) return InvokeResult::Ready;
    }
    std::unique_lock output_lock(output_->mutex);
    if (output_->failed) return InvokeResult::Cancelled;
    if (output_->batch) return output_->BlockProducer();
    size_t end = target.size();
    const uint64_t flush_reserve = spill_ ? FlushReserveBytes(target) : 0;
    if (target.DistinctWords()) {
      end = target.DistinctWords();
      // As in TakeDenseSlice, but nobody has counted the keys before.
      const auto last = std::min(end, group_output_ + GroupState::kDenseStepWords);
      const auto most = DenseBatchRows(1), step = DenseStep(most);
      size_t words = 0, rows = 0;
      while (group_output_ + words < last) {
        const auto more = std::min(step, last - group_output_ - words);
        const auto keys = target.DistinctRows(group_output_ + words, more);
        if (words && rows + keys > most) break;
        words += more;
        rows += keys;
      }
      std::optional<Batch> batch;
      try {
        batch = KeepGroups(target.EmitDistinct(budget_, group_output_, words, rows));
      } catch (const EngineError& error) {
        if (!spill_ || error.code() != ErrorCode::ResourceLimit) throw;
        output_lock.unlock();
        return SpillRemainingTarget(query, target);
      }
      group_output_ += words;
      if (batch && batch->num_rows()) {
        output_->CountOutput(batch->num_rows());
        if (collect_) collected_.push_back(std::move(*batch));
        else output_->batch.emplace(std::move(*batch));
      }
    } else if (group_output_ < end) {
      std::optional<Batch> batch;
      if (number_merge_) {
        // Let the projection start selecting ranks while the next batch is copied.
        output_lock.unlock();
        lock.unlock();
        batch = number_merge_->Output(budget_, resource_.get(), target, group_output_, &query);
        if (group_output_ + batch->num_rows() == end) {
          number_merge_.reset();
          for (auto& group : groups_) if (&*group.state != &target) group.Reset();
        }
        lock.lock();
        output_lock.lock();
        if (output_->failed) return InvokeResult::Cancelled;
        group_output_ += batch->num_rows();
      } else {
        auto count = OutputBatchRows(target, group_output_, end, 32768, 1);
        if (spill_ && count < end - group_output_ && GroupHeadroom() < flush_reserve) {
          output_lock.unlock();
          return SpillRemainingTarget(query, target);
        }
        while (true) {
          try {
            batch = FinishRows(query, target.plan, target, group_output_, count);
            break;
          } catch (const EngineError& error) {
            if (error.code() != ErrorCode::ResourceLimit) throw;
            if (spill_ && (count <= 1 || GroupHeadroom() < flush_reserve)) {
              output_lock.unlock();
              return SpillRemainingTarget(query, target);
            }
            if (count <= 1) throw;
            count /= 2;
          }
        }
        group_output_ += count;
      }
      if (batch) {
        output_->CountOutput(batch->num_rows());
        if (collect_) collected_.push_back(std::move(*batch));
        else output_->batch.emplace(std::move(*batch));
      }
    }
    if (group_output_ == end) {
      groups_[*merge_target_].Reset();
      if (collect_) {
        output_->table.emplace(MakeTable(prefix_ ? prefix_->schema : plan_->schema, collected_resource_, std::move(collected_)));
        QUIXOTE_TRACE(task_trace::MarkQuery(task_trace::Kind::output_publish);)
      }
      finished_ = true;
    }
    output_->Notify();
    return InvokeResult::Ready;
  }

  void CountCollectionRows(uint64_t rows) {
    if (output_->scan_op) {
      output_->scan_op->Input(rows);
      output_->scan_op->Output(rows);
    }
    if (output_->op) output_->op->Input(rows);
  }

  // Without keys, a collection is a single LargeBinary value. An unfiltered
  // table may already have it, or give each context a disjoint range to fill.
  void PrepareCollections() {
    collections_.resize(plan_->values.size());
    if (!input_->table || !input_rows_ || replay_ || has_distinct_) return;
    ProfileScope scan(output_->scan_op);
    // Keep the immutable batches instead of importing each one under the input lock.
    collection_input_.emplace(budget_->state()->ledger, *input_->table, resource_.get());
    if (!plan_->predicates.empty()) return;
    size_t bytes = 0;
    bool only_copies = true;
    for (size_t c = 0; c < plan_->values.size(); ++c) {
      const auto& value = *plan_->values[c];
      if (const auto width = collections_[c].Prepare(budget_, value, *input_->table)) bytes += width;
      else if (value.op != Op::CountRows) only_copies = false;
    }
    if (!only_copies || !bytes) return;
    if (std::ranges::any_of(collections_, [](const auto& col) { return col.buffer.size(); })) {
      copy_rows_ = (1 << 20) / bytes;
      return;
    }
    // Only views and count(*). Nothing remains for the workers to copy.
    for (const auto& batch : input_->table->batches()) RequireCanonicalBatch(batch);
    SizeScalarState(locals_.front());
    for (auto& state : locals_.front().accumulators) state.count = input_rows_;
    CountCollectionRows(input_rows_);
    eof_ = true;
  }

  // If the final size is unknown, set aside each large partial before
  // another batch can make its string grow and copy everything so far.
  void KeepCollectionBlocks(Local& local) {
    for (size_t c = 0; c < collections_.size(); ++c) {
      const auto& state = local.accumulators[c];
      if (plan_->values[c]->op != Op::Collect || collections_[c].size() || !state.count) continue;
      auto& bytes = local.scratch.aggregate_storage.strings[state.sum];
      if (bytes.size() < (64 << 10)) continue;
      if (local.collection_blocks.empty()) local.collection_blocks.resize(collections_.size());
      local.collection_blocks[c].push_back(std::move(bytes));
      bytes.clear();
    }
  }

  // Copy the partials in context order straight into the final buffer.
  void MergeCollection(size_t c, const QueryState& query) {
    const auto parts = [&](auto visit) {
      for (auto& local : locals_) {
        if (local.accumulators.empty() || !local.accumulators[c].count) continue;
        if (!local.collection_blocks.empty()) {
          for (auto& bytes : local.collection_blocks[c]) visit(bytes);
        }
        visit(local.scratch.aggregate_storage.strings[local.accumulators[c].sum]);
      }
    };
    size_t total = 0;
    parts([&](std::string_view bytes) {
      if (bytes.size() > INT64_MAX - total) throw EngineError(ErrorCode::ResourceLimit, "byte data exceeds 64-bit offsets");
      total += bytes.size();
    });
    collections_[c].buffer = MutableBuffer::Allocate(budget_, total);
    auto* out = collections_[c].buffer.data();
    parts([&](std::pmr::string& bytes) {
      std::string_view source = bytes;
      while (!source.empty()) {
        if (query.IsTerminal()) throw EngineError(ErrorCode::Cancelled, "aggregate cancelled");
        const auto n = std::min<size_t>(source.size(), 8 << 20);
        std::memcpy(out, source.data(), n);
        out += n;
        source.remove_prefix(n);
      }
      // Give this column's space back before merging the next.
      std::pmr::string(bytes.get_allocator()).swap(bytes);
    });
  }

  void Finish(QueryState& query) {
    ProfileScope phase(output_->op);
    std::lock_guard output_lock(output_->mutex);
    if (output_->failed) return;
    if (output_->batch) { output_->producer_blocked = true; return; }
    if (plan_->aggregate) {
      std::pmr::vector<Accumulator> merged(plan_->values.size(), resource_.get());
      std::pmr::vector<DecimalSum> decimals(resource_.get());
      if (has_decimal_sums_) decimals.resize(plan_->values.size());
      AggregateStorage aggregate_storage(resource_.get());
      for (const auto& local : locals_) {
        for (std::size_t c = 0; c < local.accumulators.size(); ++c) {
          const auto& expr = *plan_->values[c];
          if (expr.op == Op::Collect) {
            merged[c].count += local.accumulators[c].count;
            continue;
          }
          if (ExtendedAggregate(expr)) {
            MergeExtended(expr, merged[c], WideAggregate(expr) ? &decimals[c] : nullptr, aggregate_storage,
                          local.accumulators[c], WideAggregate(expr) ? &local.decimals[c] : nullptr,
                          local.scratch.aggregate_storage);
            continue;
          }
          if (expr.exact_sum) {
            MergeExact(merged[c], local.accumulators[c]);
            continue;
          }
          merged[c].sum += local.accumulators[c].sum;
          if (plan_->values[c]->type.id() == TypeId::Decimal128) {
            if (local.accumulators[c].count > UINT64_MAX - merged[c].count)
              throw EngineError(ErrorCode::Invalid, "decimal sum row count overflow");
            decimals[c].Merge(local.decimals[c]);
          }
          merged[c].count += local.accumulators[c].count;
        }
      }
      for (size_t c = 0; c < collections_.size(); ++c) {
        if (plan_->values[c]->op != Op::Collect || !merged[c].count) continue;
        if (!collections_[c].size()) MergeCollection(c, query);
        else if (merged[c].count != input_rows_) throw EngineError(ErrorCode::Internal, "incomplete collection");
      }
      // Final columns and their published descriptors overlap. Once all
      // partials are merged, their scratch and accumulators can be released.
      locals_.clear();
      auto batch = Reduce(budget_, *plan_, merged, decimals, aggregate_storage, &query, collections_);
      output_->CountOutput(batch.num_rows());
      if (collect_) collected_.push_back(std::move(batch));
      else output_->batch.emplace(std::move(batch));
    }
    if (collect_) {
      output_->table.emplace(MakeTable(plan_->schema, collected_resource_, std::move(collected_)));
      QUIXOTE_TRACE(task_trace::MarkQuery(task_trace::Kind::output_publish);)
    }
    finished_ = true;
    output_->Notify();
  }

  std::shared_ptr<BudgetResource> resource_;
  std::shared_ptr<QueryBudget> budget_;
  std::shared_ptr<Input> input_;
  std::shared_ptr<const BoundPlan> plan_;
  std::shared_ptr<OutputState> output_;
  std::pmr::vector<CollectedColumn> collections_{resource_.get()};
  std::optional<TableInputLease> collection_input_;
  size_t copy_rows_ = 0;
  // See ChooseJoins. Without joined_bytes_, the rows alone say how many of them fit.
  uint64_t joined_rows_ = 0, joined_bytes_ = 0;
  double joined_row_bytes_ = 0;
  // Outlives locals_, whose kept results refer to it.
  std::unique_ptr<const RepeatedParts> repeated_;
  size_t moment_bytes_per_group_ = 0;
  // What must stay free beside a table that takes more than its share, or zero.
  uint64_t large_table_reserve_ = 0;
  // Together, to save their padding: a sink must fit an 8 KiB grant.
  bool collects_numbers_ = false, has_variable_groups_ = false, prune_ranges_ = false, masked_reduction_ = false;
  bool has_decimal_sums_ = false, has_distinct_ = false, bounded_input_groups_ = false, collect_, rows_stay_;
  uint64_t input_rows_ = uint64_t{1} << 20;  // Before any filter. A guess if nobody knows.
  // The guess for arrays over the range of the keys. If it is too low, a grouping of a large stream loses much more time
  // without them than arrays of the size that so many rows allow can cost.
  static constexpr uint64_t kUnknownRows = uint64_t{1} << 23;
  bool input_rows_known_ = false;
  std::optional<size_t> scan_key_;  // The only key of a grouping, as the scan knows it.
  enum class Known : uint8_t { Nothing, Asked, No, Yes };
  std::atomic<Known> out_of_order_{Known::Nothing};  // See OutOfOrder.
  // Whether the set of a distinct aggregate knows all groups but those without a value, and nothing else needs them.
  bool sets_have_groups_ = false;
  // See MayGroup. How many contexts may have a table of groups now, and how many have begun one.
  uint16_t may_group_ = UINT16_MAX, grouping_ = 0;
  size_t partition_limit_ = RadixGroupState::kActivateGroups;  // See PartitionLimit.
  // So many of the input_rows_ are in the groups of all contexts, or a filter has dropped them. And so many the scan has skipped.
  uint64_t grouped_input_ = 0;
  std::atomic<uint64_t> skipped_input_{0};
  bool passes_on_ = false;  // See PassesAllOn.
  std::optional<GroupCensus> census_;  // If the partitions can start early.
  GroupPruning pruning_;
  std::shared_ptr<const BoundPlan> prefix_;
  const SumFilter* SumPredicate() const { return std::get_if<SumFilter>(&pruning_); }
  const GroupTopK* GroupLimit() const { return std::get_if<GroupTopK>(&pruning_); }
  const GroupTopK* PrefixLimit() const { const auto* top = std::get_if<PrefixTopK>(&pruning_); return top ? &top->limit : nullptr; }
  const GroupPage* Page() const { return std::get_if<GroupPage>(&pruning_); }
  std::optional<DecimalProduct> decimal_product_;
  // A plan with distinct aggregates as it was bound, and its operands. `plan_`
  // is then its DistinctStoragePlan: rows are accumulated by `input`, whose
  // distinct aggregates the kernels skip, and everything after that sees the
  // plain reductions. Allocated only for such a plan: every pipeline pays for
  // a member here.
  struct DistinctPlan {
    std::shared_ptr<const BoundPlan> input;
    std::vector<DistinctOperand> operands;
  };
  std::shared_ptr<DistinctPlan> distinct_plan_;
  const BoundPlan& InputPlan() const { return distinct_plan_ ? *distinct_plan_->input : *plan_; }
  void SizeScalarState(Local& local) const {
    if (local.accumulators.empty()) local.accumulators.resize(plan_->values.size());
    if (has_decimal_sums_ && local.decimals.empty()) local.decimals.resize(plan_->values.size());
  }

  // Adds rows that the scan has not read, because it knows all that the aggregates ask of them.
  void AddSummary(Local& local, const ScanSummary& summary, uint64_t rows) {
    SizeScalarState(local);
    Accumulate(local.scratch, *plan_, summary.extremes, 0, 2, {}, local.accumulators, local.decimals);
    // The two rows were counted as such. They stand for all.
    for (size_t c = 0; c < plan_->values.size(); ++c) {
      const auto& value = *plan_->values[c];
      if (value.op == Op::CountRows) local.accumulators[c].count += rows - 2;
      if (value.op != Op::Count) continue;
      const auto column = value.left->column;
      local.accumulators[c].count += summary.present[column] - (summary.extremes[column].validity.size() ? 0 : 2);
    }
  }
  const std::size_t contexts_;
  std::pmr::vector<Local> locals_;
  // Null unless the scan combines small batches, the first in any order and the second in order.
  std::unique_ptr<std::pmr::vector<Gathered>> gathered_;
  std::unique_ptr<std::pmr::vector<Held>> held_;
  std::shared_ptr<GroupSpill> spill_;
  // Declared after distinct_plan_ and spill_, so that it is destroyed before them: its
  // sets allocate from the spill's memory and read the plan's operands.
  std::shared_ptr<DistinctState> distinct_;
  // Drops the rows of groups that a page does not need.
  std::shared_ptr<GroupChoice> choice_;
  std::pmr::vector<GroupContext> groups_;
  std::shared_ptr<GroupNumberMerge> number_merge_;
  std::shared_ptr<GroupContext> boundary_groups_;
  std::pmr::vector<GroupSlice> group_slices_{resource_.get()};
  std::optional<std::size_t> merge_target_;
  std::size_t merge_source_ = 0, merge_offset_ = 0, group_output_ = 0;
  std::optional<ParallelGroupMerge> parallel_merge_;
  std::shared_ptr<RadixGroupState> radix_;
  struct DictRadixInit {
    std::shared_ptr<DictCanonicalizer> canonicalizer;
    std::vector<std::shared_ptr<const NestedColumns>> pending_keys;
    bool probing = false;
    bool done = false;
  };
  std::unique_ptr<DictRadixInit> dict_radix_;
  // dense_merge_: contexts are adding ranges of dense counts to the merge
  // target. dense_merging_ counts those still adding a claimed range. They sit
  // here, in existing padding, because a sink must still fit an 8 KiB grant.
  bool merged_ = false, parallel_output_ = false, dense_merge_ = false;
  // Set once the contexts hold enough groups that the parallel merge will run.
  std::atomic<bool> group_merge_certain_{false};
  std::atomic<bool> radix_active_{false};
  std::atomic<bool> enough_{false};  // See enough().
  uint32_t dense_merging_ = 0;
  uint32_t merger_ = UINT32_MAX;  // The context that merges the groups of all others, if one does it alone.
  std::unique_ptr<ScanState> scan_;
  size_t scan_columns_ = 0;  // How many columns its Next returns.
  const std::shared_ptr<const JoinFilters> join_filters_;  // Has the filters of the next two.
  std::pmr::vector<ScanKeyFilter> runtime_filters_;
  struct KeyWorth { std::optional<uint64_t> trial_rows; uint64_t worth; };  // of JoinFilters
  std::pmr::vector<KeyWorth> key_worth_;  // One for each of `runtime_filters_` that is of a join.
  std::pmr::vector<PayloadFilter> payload_filters_;
  // Slots per context for a filtered scan that feeds another stage.
  static constexpr std::size_t kScanAhead = 16;
  const bool filtered_;
  const bool few_wait_;  // Whether rows that a filter has left can wait for their turn without a look at the memory.
  const bool scan_ahead_, direct_unordered_;
  bool only_numbers_ = false;  // Whether all texts that come from the scan are numbers of dictionary entries, and stay numbers in the next step.
  std::unique_ptr<ReadAhead> ahead_;
  std::unique_ptr<LongTexts> texts_;  // Only if this stage makes some. Guarded by mutex_.
  OrderedBatches ordered_;
  std::shared_ptr<BudgetResource> collected_resource_;
  std::pmr::vector<Batch> collected_;
  std::mutex mutex_;
  std::optional<Table> replay_;
  std::pmr::vector<uint64_t> replay_places_;  // Of the first row of each batch, if the plan needs them.
  std::atomic<size_t> replay_index_{0};
  std::optional<Batch> current_;
  // Whether current_ is still the batch of a table as the table has it. Binding it to this query takes a few allocations
  // for each column. A step that takes all of its rows, as most do, does that itself and without mutex_, so that the
  // others need not wait: see Bind. Only a batch that several steps share is bound under mutex_, once for all of them.
  // In a stage that makes texts, a shared batch keeps all columns as texts, because their length counts before each step.
  bool unbound_ = false;
  std::pmr::vector<Needed> needed_columns_{resource_.get()};
  bool reads_numbers_ = false;  // whether the table has any for the columns that need no more
  std::pmr::vector<SourceKey> source_keys_{resource_.get()};
  // What a source of the application has given and the steps have not used yet.
  struct SourceRows {
    struct Received {
      std::optional<Batch> batch;
      uint64_t bytes = 0;
      bool bound = false;
    };
    std::list<Received> received;
    std::exception_ptr error;  // Comes after them.
    std::atomic<bool> calls_ahead{false};  // Whether the next call may be followed by one more at once, if it is quick.
    std::vector<const void*> last_buffers;  // Of the last batch, only to compare.
    // An empty batch counts as a row here, so these say nothing about places in the source.
    uint64_t rows = 0, bytes = 0, used_rows = 0;
    bool ended = false;
  };
  // Null without a source. A pipeline counts toward the memory limit of the query, so the others do not pay for it.
  std::shared_ptr<SourceRows> source_;
  struct PollState {
    std::optional<Batch> batch;
    std::shared_ptr<PollLease> lease;
    bool active = false, ended = false, failed = false;
  };
  std::shared_ptr<PollState> poll_;
  std::size_t table_index_ = 0, active_ = 0;
  std::atomic<std::size_t> finished_inputs_{0};
  uint64_t next_ordinal_ = 0;
  uint64_t position_ = 0;
  uint64_t place_ = 0, taken_rows_ = 0;  // Of the current batch, and how many rows the batches had.
  uint64_t emitted_rows_ = 0, skipped_rows_ = 0;
  bool eof_ = false, finished_ = false, ordered_waiting_ = false;
  // Whether contexts stay near the first rows that are not out yet, see ScanState::WaitsForRow(), and the first row that one of them
  // waits for.
  bool near_ = false;
  uint64_t near_row_ = UINT64_MAX;
  // Of the source: a call is under way, somebody has come in vain since then, and `source_` has something to take. After
  // each batch most contexts come in vain, with the lock held. They need only these, which lie beside what the lock guards
  // anyway. `source_` is on a cache line that the thread of the call has just changed.
  bool reading_ = false, came_in_vain_ = false, has_received_ = false;
  // See StateLock.
  std::atomic<bool> broken_{false};
  bool direct_scan_agg_ = false;
  std::unique_ptr<bool[]> direct_finished_;
  std::atomic<bool> scan_eof_{false};
  bool direct_table_agg_ = false, direct_table_rows_ = false;
  bool takes_rows_ = false;  // See TakesRowsHere.
  alignas(64) std::atomic<uint64_t> next_slice_{0};
  std::pmr::vector<TableSlice> table_slices_{resource_.get()};
  alignas(64) std::atomic<uint64_t> table_state_{0};
  std::atomic<bool> table_eof_{false};
};
struct LazyPipeline final : TakesRows {
  bool Ready() const override { return ready.load(std::memory_order_acquire) && value->TakesRowsHere(); }
  void Take(QueryState& query, std::size_t index, const Batch& batch) override { value->TakeRows(query, index, batch); }
  std::mutex mutex;
  std::atomic<bool> ready{false};
  std::shared_ptr<Pipeline> value;
  // Nobody needs more rows of its scan. Can come before it is ready, and then counts from there on.
  std::atomic<bool> stop_scan{false};
  ScanProjection projection{};
  std::shared_ptr<const BoundPlan> plan;  // Has what `projection` points to, if the stage got more conditions when it began.
  std::optional<SharedReader> reader;
};
}  // namespace

std::atomic<uint64_t>& OrderedBuildGroupRows() {
  static std::atomic<uint64_t> rows{1 << 18};
  return rows;
}

ReadAheadLimits& ReadAheadSettings() {
  static ReadAheadLimits limits;
  return limits;
}

uint64_t MaxReadAhead(size_t contexts, uint64_t limit) {
  const auto& limits = ReadAheadSettings();
  return std::min(contexts * limits.ahead_bytes, limit / 4);
}
bool HasPlenty(size_t contexts, uint64_t limit) { return limit / contexts >= ReadAheadSettings().query_bytes; }

static Invocation Timed(ProfileSlot* slot, Invocation invoke) {
  if (!slot) return invoke;
  return [slot, invoke = std::move(invoke)](QueryState& state, size_t index) {
    ProfileScope scope(slot);
    return invoke(state, index);
  };
}
static Invocation MakeSingleRowPipeline(std::shared_ptr<Input> input, std::shared_ptr<const BoundPlan> plan,
                                        std::shared_ptr<OutputState> output, bool collect) {
  struct State {
    std::optional<Batch> row;
    uint64_t seen = 0;
    bool finished = false;
  };
  return [input = std::move(input), plan = std::move(plan), output = std::move(output), collect,
          state = std::make_shared<State>()](QueryState& query, size_t index) -> InvokeResult {
    if (index) return InvokeResult::Waiting;
    {
      std::lock_guard out_lock(output->mutex);
      if (output->failed || output->stopped || state->finished) {
        state->row.reset();
        return InvokeResult::Finished;
      }
      if (!collect && output->batch) return output->BlockProducer();
    }
    if (!input->channel) throw EngineError(ErrorCode::Internal, "single row stage requires an upstream channel");
    for (;;) {
      std::optional<Batch> batch;
      bool upstream_eof = false;
      bool wake_producer = false;
      {
        std::lock_guard in_lock(input->channel->mutex);
        batch = input->channel->TakeBatch(&wake_producer);
        upstream_eof = !batch && input->channel->finished;
      }
      if (wake_producer) query.Wake();
      if (batch) {
        const auto rows = batch->num_rows();
        if (output->op) output->op->Input(rows);
        if (!rows) continue;
        if (state->seen + rows > 1) {
          state->row.reset();
          ThrowAt(plan->single_row_place, ErrorCode::Invalid, "scalar subquery returned more than one row");
        }
        state->seen = 1;
        const auto budget = query.budget();
        BudgetResource resource(budget);
        const auto cols = Columns(*batch);
        const uint32_t zero = 0;
        std::pmr::vector<Column> owned(&resource);
        owned.reserve(plan->schema.fields.size());
        for (size_t i = 0; i < plan->schema.fields.size(); ++i)
          owned.push_back(GatherColumn(budget, plan->schema.fields[i], cols[i], std::span<const uint32_t>(&zero, 1), false));
        state->row = output->internal_sink ? MakeSinkBatch(budget, plan->schema, 1, owned)
                                           : MakeBatch(budget, plan->schema, 1, owned);
        return InvokeResult::Ready;
      }
      if (!upstream_eof) return InvokeResult::Waiting;
      Batch result = [&] {
        if (state->row) return std::move(*state->row);
        const auto budget = query.budget();
        BudgetResource resource(budget);
        std::pmr::vector<Column> cols(&resource);
        cols.reserve(plan->schema.fields.size());
        for (const auto& field : plan->schema.fields)
          cols.push_back(PackCells(budget, field.type, 1, [](size_t) { return CellValue{}; }));
        return output->internal_sink ? MakeSinkBatch(budget, plan->schema, 1, cols)
                                     : MakeBatch(budget, plan->schema, 1, cols);
      }();
      state->row.reset();
      state->finished = true;
      output->CountOutput(1);
      {
        std::lock_guard out_lock(output->mutex);
        if (!output->failed && !output->stopped) {
          if (collect) output->table = Table::FromBatches(plan->schema, {std::move(result)});
          else output->batch = std::move(result);
          output->finished = true;
          output->Notify();
        }
      }
      return InvokeResult::Finished;
    }
  };
}

// What the values of a plan need to know of each output of its scan, or nothing if they need the rows.
static std::optional<std::vector<SummaryNeed>> SummariesFor(const BoundPlan& plan, const ScanProjection& projection) {
  if (!plan.aggregate || !plan.keys.empty() || !projection.byte_lengths.empty() || !projection.char_lengths.empty())
    return {};
  std::vector<SummaryNeed> needs(projection.outputs.size());
  for (const auto& value : plan.values) {
    if (value->op == Op::CountRows) continue;
    if ((value->op != Op::Min && value->op != Op::Max && value->op != Op::Count) || value->left->op != Op::Column) return {};
    auto& need = needs[value->left->column];
    (value->op == Op::Count ? need.count : need.extremes) = true;
  }
  return needs;
}

// What the stage reads from its scan. The plan gets the numbers that its columns have there.
static ScanProjection ProjectScan(const ScanPlan& scan, BoundPlan& plan, const OutputState& output, bool joined) {
  ConditionsOnTexts(scan, plan);
  SplitScanConjunctions(plan);
  auto* cutoff = output.cutoff.get();
  // The scan reads an integer key for the rows it can drop. A text key only
  // decides which row groups it reads, and in which order.
  const bool selects_rows = cutoff && !cutoff->is_text();
  auto projection = PruneInput(plan, selects_rows ? std::optional(cutoff->column) : std::nullopt);
  projection.cutoff = cutoff;
  projection.filtering |= selects_rows;
  projection.accepts_coded_text = output.accepts_coded_text;
  projection.gathers_text = output.gathers_text;
  projection.sorts_all = output.sorts_all && !plan.aggregate && plan.keys.empty();  // Otherwise the sort has the groups, not the rows.
  scan.ProjectByteLengths(plan, projection);
  scan.ProjectCodedText(plan, projection);
  ProjectCounts(plan, projection);
  projection.predicates = plan.predicates;
  projection.preserve_storage = output.internal_sink;
  projection.require_positions = plan.emit_row_position;
  if (!joined) projection.summaries = SummariesFor(plan, projection);
  return projection;
}

// Conditions on conversions that could fail for other values than those of the file. Whether any has become one on the column itself.
static bool ConvertWithinBounds(const ScanPlan& scan, BoundPlan& plan) {
  std::vector<bool> wanted(scan.schema().fields.size());
  bool any = false;
  for (const auto& condition : plan.predicates)
    if (!IsNonThrowingScanExpr(*condition)) VisitColumnRefs(*condition, [&](size_t c) { any = wanted[c] = true; });
  const auto known = any ? scan.EstimateScan({}, wanted) : std::nullopt;
  if (!known) return false;
  const ColumnBounds bounds = [&](size_t c) -> std::optional<std::pair<int64_t, int64_t>> {
    const auto& column = known->columns.at(c);
    return column.has_total_bounds ? std::optional(std::pair(column.total_min_int, column.total_max_int)) : std::nullopt;
  };
  any = false;
  for (auto& condition : plan.predicates) {
    if (IsNonThrowingScanExpr(*condition)) continue;
    auto on_column = OnColumn(condition, bounds);
    any = any || on_column != condition;
    condition = std::move(on_column);
  }
  return any;
}

// A condition that holds for every row needs no look at the rows, and the simple ones come first.
static std::shared_ptr<const BoundPlan> SettleConditions(const Input& input, std::shared_ptr<const BoundPlan> plan) {
  if (plan->predicates.empty()) return plan;
  if (!input.scan) {
    auto conditions = OrderConditions(plan->predicates);
    if (!conditions) return plan;
    auto ordered = std::make_shared<BoundPlan>(*plan);
    ordered->predicates = std::move(*conditions);
    return ordered;
  }
  auto rest = std::make_shared<BoundPlan>(*plan);
  const bool fitting = ConvertWithinBounds(*input.scan, *rest);
  SplitScanConjunctions(*rest);
  const auto count = rest->predicates.size();
  input.scan->DropSettled(rest->predicates);
  if (fitting || rest->predicates.size() < count) return rest;
  return plan;
}

// The plan with the conditions whose values are known now, if they are worth it.
static std::shared_ptr<const BoundPlan> AddKnown(const Input& input, std::shared_ptr<const BoundPlan> plan, const WaitingConditions& waiting,
                                                 const std::shared_ptr<QueryBudget>& budget) {
  auto known = waiting.WithConstants(budget);
  if (known && (known->empty() || !DropsMany(input, plan->predicates, *known))) return plan;
  auto more = std::make_shared<BoundPlan>(*plan);
  if (!known) {
    more->row_limit = 0;
    return more;
  }
  std::ranges::move(*known, std::back_inserter(more->predicates));
  return SettleConditions(input, std::move(more));
}

static PreparedPipeline PrepareStage(std::shared_ptr<Input> input, std::shared_ptr<const BoundPlan> plan,
    std::shared_ptr<OutputState> output, bool collect, std::size_t contexts, uint64_t limit,
    bool restrict_memory, std::shared_ptr<JoinFilters> filters = {}, GroupOutput group_output = {},
    std::optional<SharedReader> reader = {}, WaitingConditions waiting = {}) {
  auto* op = output->op;
  if (plan->single_row) return {Timed(op, MakeSingleRowPipeline(std::move(input), std::move(plan), std::move(output), collect)), limit};
  if (plan->window) return {MakeWindowPipeline(input, plan, output, contexts), limit};
  if (plan->call) return MakeCallPipeline(std::move(input), std::move(plan), std::move(output), contexts, limit);
  if (plan->unnest) return MakeUnnestPipeline(std::move(input), std::move(plan), std::move(output), contexts, limit);
  if (plan->host_groups) return MakeHostGroupPipeline(std::move(input), std::move(plan), std::move(output), contexts, limit);
  if (!plan->order.empty())
    return {MakeSortPipeline(std::move(input), std::move(plan), std::move(output), collect, contexts), limit};
  const auto has_entries = [&](const Batch& batch) { return std::ranges::any_of(Columns(batch), [](const auto& column) { return TextEntriesOf(column) != nullptr; }); };
  if (collect && !output->internal_sink && input->table && !plan->predicates.empty() && !(output->stored && std::ranges::any_of(input->table->batches(), has_entries)) &&
      !plan->aggregate && plan->keys.empty())
    return {Timed(op, MakeFilteredCollect(std::move(input), std::move(plan), std::move(output), contexts)), limit, true};
  auto lazy = std::make_shared<LazyPipeline>();
  if (input->channel) input->channel->LetTake(lazy, *output);
  if (reader) lazy->reader.emplace(std::move(*reader));
  const auto whole = waiting.empty() ? nullptr : plan;
  if (input->scan) {
    auto bound = std::make_shared<BoundPlan>(*plan);
    lazy->projection = ProjectScan(*input->scan, *bound, *output, filters != nullptr);
    plan = std::move(bound);
  }
  const auto reservation = restrict_memory ?
      Pipeline::InitialWorkingBytes(*input, *plan, lazy->projection, contexts, limit) : limit;
  // What tells the application to stop its reads, for a LIMIT of another stage and for the end of the query. A reader of a
  // shared part gives its rows back.
  std::function<void()> cancel;
  const bool stops_reads = input->shared || (input->scan && input->scan->ReadsHostFiles());
  if (stops_reads || input->poll_source)
    cancel = [weak = std::weak_ptr(lazy)] {
      const auto stage = weak.lock();
      if (!stage) return;
      stage->stop_scan = true;
      if (!stage->ready && stage->reader) {
        // It may never begin, or is about to.
        std::lock_guard lock(stage->mutex);
        if (!stage->value) return stage->reader->Release();
      }
      if (stage->ready) {
        stage->value->StopScan();
        stage->value->CancelPoll();
      }
    };
  return {[input = std::move(input), plan = std::move(plan), output = std::move(output), stops_reads,
          collect, contexts, lazy = std::move(lazy), restrict_memory, group_output = std::move(group_output),
          filters = std::move(filters), whole, waiting = std::move(waiting)](QueryState& query, std::size_t index) {
    // The invocation owns lazy throughout Invoke. Publish its immutable
    // owning pointer once so later batches need neither a lock nor a copy.
    if (!lazy->ready.load(std::memory_order_acquire)) {
      QUIXOTE_TRACE(task_trace::InitializationScope initialization(true);)
      std::lock_guard lock(lazy->mutex);
      if (!lazy->value) {
        QUIXOTE_TRACE(task_trace::Mark(task_trace::Kind::initialization_owner);)
        std::optional<Table> replay;
        std::shared_ptr<const StoredRows> stored;
        if (lazy->reader && lazy->stop_scan) return InvokeResult::Finished;
        if (auto shared = input->shared) {
          std::lock_guard ready(shared->output->mutex);
          if (!shared->output->finished) {
            shared->requested = true;
            return InvokeResult::Waiting;
          }
          replay = shared->output->table;
          stored = shared->stored;
        }
        auto source = input;
        auto stage = plan;
        if (stored) {
          // Only now it is known that the rows are on disk.
          auto bound = std::make_shared<BoundPlan>(*plan);
          SplitScanConjunctions(*bound);
          lazy->projection = PruneInput(*bound);
          lazy->projection.preserve_storage = output->internal_sink;
          stage = std::move(bound);
          source = std::make_shared<Input>(ScanStoredRows(input->schema, std::move(stored)));
        } else if (whole) {
          // The scan has waited for these values, and can go by them as if they stood in the query.
          if (const auto more = AddKnown(*input, whole, waiting, query.budget()); more != whole) {
            auto bound = std::make_shared<BoundPlan>(*more);
            if (input->scan) lazy->projection = ProjectScan(*input->scan, *bound, *output, filters != nullptr);
            stage = lazy->plan = std::move(bound);
          }
        }
        ProfileScope init(output->op);
        auto budget = query.budget();
        auto resource = std::make_shared<BudgetResource>(budget);
        auto created = std::allocate_shared<Pipeline>(
            ResourceAllocator<Pipeline, Pipeline::AllocationBytes()>(resource),
            resource, std::move(budget), std::move(source), std::move(stage), output, collect, contexts,
            lazy->projection, filters, group_output, std::move(replay));
        QUIXOTE_TRACE(task_trace::Mark(task_trace::Kind::initialization_constructed);)
        if (restrict_memory && input->scan) query.RestrictWorkingMemory(created->ReductionWorkingBytes());
        if (input->HasSource()) {
          if (input->source_replay) input->source_replay->Claim(*input, query.budget());
          else if (!input->ClaimSource()) throw EngineError(ErrorCode::Invalid, "stream input has already been executed");
          output->source_claimed = true;
        }
        if (lazy->reader) lazy->reader->Release();
        lazy->value = std::move(created);
        QUIXOTE_TRACE(task_trace::Mark(task_trace::Kind::initialization_built);)
        lazy->ready = true;
      }
    }
    // Internal output slots are not the public cancellation target. Recheck
    // after lazy initialization before starting any source I/O.
    if (output->internal_sink && query.IsTerminal()) return InvokeResult::Cancelled;
    const auto result = lazy->value->Invoke(query, index);
    // Ends the reads of the other contexts, if a LIMIT in this stage has its rows.
    if (stops_reads) {
      lazy->value->LeaveScan(index);
      if (lazy->value->enough() || lazy->stop_scan) lazy->value->StopScan();
    }
    return result;
  }, reservation, false, std::move(cancel)};
}

namespace {
void Connect(ProfileSlot* child, ProfileSlot* parent) {
  if (child) child->Parent(parent);
}
PreparedPipeline MakeStagePipeline(std::shared_ptr<Input> input, std::shared_ptr<const BoundPlan> plan,
    std::shared_ptr<OutputState> output, bool collect, std::size_t contexts, uint64_t limit,
    bool restrict_memory, std::shared_ptr<JoinFilters> filters = {}, GroupOutput group_output = {},
    std::optional<SharedReader> reader = {}, WaitingConditions waiting = {}) {
  if (!input->table && !input->scan && !input->HasSource() && !input->channel && !input->shared)
    throw EngineError(ErrorCode::Internal, "the rows of a recursion are read outside its step");
  plan = SettleConditions(*input, std::move(plan));
  if (input->channel) output->below[0] = input->channel;
  // The plan of the whole query makes it the number of all such stages.
  output->kept_tables = output->internal_sink && !output->accepts_gathered && (input->table || (input->scan && input->scan->IsInMemory()));
  if (auto* profiler = output->profiler) {
    ProfileSlot* previous = nullptr;
    if (input->channel) previous = input->channel->op;
    else if (input->shared) previous = input->shared->output->op;
    else {
      previous = output->scan_op = profiler->Operator(
          input->scan && input->scan->IsPositionFetch() ? "Fetch" :
          input->scan ? input->scan->ProfileName() :
          input->table ? "TableScan" : "StreamScan");
    }
    if (!plan->predicates.empty() || !waiting.empty()) {
      output->filter_op = profiler->Operator("Filter");
      Connect(previous, output->filter_op);
      previous = output->filter_op;
    }
    const char* name = plan->window ? "Window" : plan->call ? "Call" : plan->unnest ? plan->unnest->gap ? "Fill gaps" : "Unnest" : plan->distinct != BoundPlan::Distinct::None ? "Distinct" :
        !plan->order.empty() ? (plan->row_limit ? "TopK" : "Sort") : plan->row_limit ? "Limit" :
        plan->aggregate || plan->host_groups ? "GroupBy" : "Project";
    std::string detail;
    if (plan->call) detail = plan->call->function->name;
    else for (const auto& field : plan->schema.fields) {
      if (!detail.empty()) detail += ", ";
      detail += field.name;
    }
    output->op = profiler->Operator(name, std::move(detail));
    Connect(previous, output->op);
  }
  return PrepareStage(std::move(input), std::move(plan), std::move(output), collect, contexts, limit,
                      restrict_memory, std::move(filters), std::move(group_output), std::move(reader), std::move(waiting));
}
struct UnionWork {
  std::vector<Invocation> invocations;
  std::function<void()> on_retire;
  ~UnionWork() {
    if (on_retire) {
      invocations.clear();
      on_retire();
    }
  }
};

class OpenBranches;

thread_local std::size_t running_context = SIZE_MAX;  // See RunningContext().
class Seated {
 public:
  explicit Seated(std::size_t context) : before_(std::exchange(running_context, context)) {}
  ~Seated() { running_context = before_; }
  Seated(const Seated&) = delete;
  Seated& operator=(const Seated&) = delete;

 private:
  const std::size_t before_;
};

// A subtree occupies a contiguous range ending at its consumer. This lets a
// limit stop exactly its own inputs, including either branch of a nested join.
struct Stage {
  Invocation invoke;
  std::shared_ptr<OutputState> output;
  std::size_t begin;
  std::shared_ptr<Input> source_input;
  // Tells a host that computes this stage's rows that no more are needed.
  std::function<void()> cancel;
  std::vector<std::shared_ptr<std::atomic<bool>>> build_gates;
  std::vector<WaitingConditions::Value> waits_for = {};  // Of a scan: what it tests its rows with once the gates are open.
  std::shared_ptr<SharedResult> producer;
  std::vector<std::weak_ptr<UnionWork>> branches;  // innermost first
  size_t branch_offset = 0;
  std::shared_ptr<OpenBranches> parts;  // of a union whose branches run at the same time
  // The unions with such branches whose rows this stage works on.
  std::vector<std::shared_ptr<ReaderCounts>> uses = {};
};
// A step of a stage that works on rows of such unions.
class UseOfRows {
 public:
  UseOfRows(QueryState& query, const Stage& stage) : query_(query), counts_(stage.uses) {
    for (const auto& counts : counts_) counts->BeginStep();
  }
  UseOfRows(const UseOfRows&) = delete;
  UseOfRows& operator=(const UseOfRows&) = delete;
  ~UseOfRows() {
    for (const auto& counts : counts_) {
      counts->EndStep();
      std::atomic_thread_fence(std::memory_order_seq_cst);
      if (!counts->held_back.load(std::memory_order_seq_cst) || counts->InUse() || !counts->held_back.exchange(false)) continue;
      counts->room.fetch_add(1, std::memory_order_seq_cst);
      query_.Wake();
    }
  }

 private:
  QueryState& query_;
  const std::vector<std::shared_ptr<ReaderCounts>>& counts_;
};
// Nobody reads what these stages give any more. Drops what waits there, and ends their reads.
void StopStages(std::span<Stage> stages) {
  for (auto& previous : stages) {
    previous.output->stopped = true;
    std::optional<Batch> discard;
    std::vector<std::optional<Batch>> discard_extra;
    std::optional<std::pmr::vector<Batch>> discard_returned;
    bool finished;
    {
      std::lock_guard lock(previous.output->mutex);
      finished = previous.output->finished;
      previous.output->producer_blocked = false;
      previous.output->buffered_rows = 0;
      previous.output->extra_head = 0;
      previous.output->extra_count = 0;
      discard.swap(previous.output->batch);
      discard_extra.swap(previous.output->extra);
      discard_returned.emplace(std::move(previous.output->returned));
      previous.output->next_returned = 0;
      previous.output->has_batch.store(false, std::memory_order_release);
    }
    if (previous.cancel && (!finished || (previous.source_input && previous.source_input->poll_source)))
      previous.cancel();
    if (auto source = previous.source_input) {
      const auto replay = source->source_replay;
      if (replay) {
        replay->StopReader(*source);
      } else if (previous.output->source_claimed &&
                 (!finished || (source->poll_source && previous.output->input_stopped.load(std::memory_order_acquire)))) {
        source->CancelSource();
      }
    }
  }
}
// A shared part runs in front of the stages that read it, so a limit above them does not stop it. Stops
// those whose readers have all stopped or gone. One of them can read another one before it.
void StopUnreadParts(std::vector<Stage>& stages) {
  for (size_t i = stages.size(); i-- > 0;) {
    const auto& part = stages[i];
    if (!part.producer || part.output->finished || part.output->stopped) continue;
    const bool unread = [&] {
      std::lock_guard lock(part.output->mutex);
      return std::ranges::all_of(part.producer->readers, [](const auto& reader) { return !reader || reader->stopped; });
    }();
    if (unread) StopStages(std::span(stages).subspan(part.begin, i + 1 - part.begin));
  }
}
// A reader of `part` whose stage has the output `reader`. A round of a recursion can read a part that
// runs outside it. The entry of the recursion then stands for the stages of the round.
SharedReader ReadPart(const std::vector<Stage>& stages, const std::shared_ptr<SharedResult>& part,
                      const std::shared_ptr<OutputState>& reader) {
  const bool here = std::ranges::find(stages, part, &Stage::producer) != stages.end();
  return {part, here ? reader : nullptr};
}
std::shared_ptr<OutputState> Channel(QueryProfiler* profiler) {
  auto channel = std::make_shared<OutputState>();
  channel->profiler = profiler;
  channel->internal_sink = true;
  return channel;
}
// How many rows of its input a stage reads that does nothing but take the first ones, or UINT64_MAX.
uint64_t FirstRowsRead(const BoundPlan& plan) {
  if (!plan.row_limit || !plan.order.empty() || !plan.predicates.empty() || plan.aggregate || !plan.keys.empty() ||
      plan.distinct != BoundPlan::Distinct::None || plan.ExtendsRows() || plan.single_row ||
      *plan.row_limit > UINT64_MAX - plan.row_offset) return UINT64_MAX;
  return *plan.row_limit + plan.row_offset;
}
// Whether a left row without a partner never comes out of the join.
bool CanFilterProbe(JoinType type) {
  return type == JoinType::Inner || type == JoinType::Right || type == JoinType::LeftSemi ||
         type == JoinType::RightSemi || type == JoinType::RightAnti;
}

// Where the rows of a join's probe side come from, and which column there is the key.
struct ProbeKey {
  const Input* input;
  size_t column;
};
// Follows a key of one side of a join through projections and left-side join outputs to the scan or the host's
// source that gives it. Removing a row early must preserve every expression that would have run on that row.
std::optional<ProbeKey> FindProbeKey(const JoinChild& side, size_t column, bool texts = false) {
  const JoinChild* probe = &side;
  for (;;) {
    const auto& plan = *probe->plan;
    if (plan.upstream || plan.aggregate || plan.row_limit || plan.single_row || !plan.order.empty()) return {};
    const auto safe = [](const auto& e) { return IsNonThrowingScanExpr(*e, Overflow::AllMayHide); };
    if (!std::ranges::all_of(plan.predicates, safe) || !std::ranges::all_of(plan.values, safe)) return {};
    const auto* e = plan.values[column].get();
    if (texts ? !e->type.has_byte_offsets() : !KeyLanes::Of(e->type)) return {};
    // The join may compare a larger integer type than that of the column. Each value stays the same then.
    if (e->op == Op::Cast && e->type.integer_bits() && e->left->type.integer_bits() &&
        (e->left->type.is_unsigned_integer() ? e->left->type.integer_bits() < e->type.integer_bits()
                                             : e->left->type.integer_bits() <= e->type.integer_bits() && !e->type.is_unsigned_integer()))
      e = e->left.get();
    if (e->op != Op::Column) return {};
    column = e->column;
    if (probe->input->scan || probe->input->bounds) return {{probe->input.get(), column}};
    const auto& nested = probe->input->join;
    if (!nested || (nested->type != JoinType::Inner && nested->type != JoinType::LeftSemi) || nested->filter || nested->one_partner)
      return {};
    if (!nested->output_columns.empty()) column = nested->output_columns[column];
    if (column >= nested->left.plan->schema.fields.size()) return {};
    probe = &nested->left;
  }
}
const Type& KeyType(const JoinPlan& join, size_t key) { return join.left.plan->schema.fields[join.left_keys[key]].type; }
// Beside those of `above`, which the same scan gives. A join without such keys has an empty list of its own, because it writes into what it gets.
std::shared_ptr<JoinTextKeys> BindTextKeys(const JoinPlan& join, const std::shared_ptr<JoinTextKeys>& above) {
  auto keys = above ? std::make_shared<JoinTextKeys>() : nullptr;
  for (size_t k = 0; CanFilterProbe(join.type) && k < join.left_keys.size(); ++k) {
    const auto& type = KeyType(join, k);
    if (!type.has_byte_offsets()) continue;
    const auto found = FindProbeKey(join.left, join.left_keys[k], true);
    if (!found || !found->input->scan) continue;
    if (!keys) keys = std::make_shared<JoinTextKeys>();
    keys->keys.push_back({k, found->column, type});
  }
  if (keys) keys->above = above;
  return keys;
}
// The filters by key for the scan below one side of a join, whose rows can go if the other side does not have their keys.
std::shared_ptr<JoinFilters> BindRuntimeFilters(const JoinChild& side, std::span<const size_t> keys) {
  std::shared_ptr<JoinFilters> filters;
  for (size_t k = 0; k < keys.size(); ++k) {
    const auto found = FindProbeKey(side, keys[k]);
    if (!found || !found->input->scan) continue;
    if (!filters) {
      filters = std::make_shared<JoinFilters>();
      filters->scan = found->input->scan;
    }
    filters->keys.push_back({k, found->column, {}});
  }
  return filters;
}
JoinBounds BindSourceBounds(const JoinPlan& join) {
  JoinBounds out;
  if (!CanFilterProbe(join.type)) return out;
  for (size_t k = 0; k < join.left_keys.size(); ++k) {
    const auto found = FindProbeKey(join.left, join.left_keys[k]);
    if (!found || !found->input->bounds) continue;
    // The table of a host only hears of keys that are compared as one of these.
    const auto& type = KeyType(join, k);
    if (type != Type::Int64 && type != Type::Int32 && type != Type::Date32) continue;
    out.source = found->input->bounds;
    out.keys.push_back({k, out.source->keys.size()});
    out.source->keys.push_back({found->column});
  }
  return out;
}

}  // namespace

bool KeepsBuildOrder(const JoinPlan& plan) {
  const auto max_group_rows = OrderedBuildGroupRows().load(std::memory_order_relaxed);
  const JoinChild* input = &plan.right;
  if (!input->input->join)
    return !input->input->scan || input->plan->upstream || input->plan->aggregate ||
        input->input->scan->KeepsOrderWithin(max_group_rows);
  const auto indexed = [&](size_t key) {
    const auto type = plan.right.plan->schema.fields[key].type;
    return type == Type::Int64 || type == Type::Int32 || type == Type::Date32;
  };
  if (plan.right_keys.empty() || plan.right_keys.size() > 2 || !std::ranges::all_of(plan.right_keys, indexed))
    return false;
  // Follow the first key to its scan and ask the file's metadata whether it is sorted.
  size_t column = plan.right_keys.front();
  for (;;) {
    const auto& stage = *input->plan;
    if (stage.upstream || stage.aggregate || stage.single_row || !stage.order.empty()) return false;
    const auto& key = *stage.values[column];
    if (key.op != Op::Column) return false;
    column = key.column;
    std::array<int64_t, 32> bounds;
    if (const auto& scan = input->input->scan)
      return scan->SampleKeyBounds(column, bounds) != 0 && scan->KeepsOrderWithin(max_group_rows);
    const auto& join = input->input->join;
    if (!join) return false;
    if (!join->output_columns.empty()) column = join->output_columns[column];
    // These two hand on their build rows, in order, and no column of the probe side.
    const bool right_only = join->type == JoinType::RightSemi || join->type == JoinType::RightAnti;
    const auto& source = right_only ? join->right : join->left;
    if (column >= source.plan->schema.fields.size()) return false;
    input = &source;
  }
}

bool PassesOn(const BoundPlan& plan) {
  return !plan.aggregate && !plan.ExtendsRows() && !plan.single_row && plan.predicates.empty() && plan.keys.empty() &&
         plan.order.empty() && plan.distinct == BoundPlan::Distinct::None &&
         std::ranges::all_of(plan.values, [](const auto& value) { return value->op == Op::Column; });
}

bool IsIdentityProjection(const BoundPlan& plan, const Schema& schema) {
  if (plan.upstream || plan.aggregate || !plan.predicates.empty() || !plan.order.empty() ||
      plan.row_limit || plan.single_row || plan.schema != schema) return false;
  for (size_t i = 0; i < plan.values.size(); ++i)
    if (plan.values[i]->op != Op::Column || plan.values[i]->column != i) return false;
  return true;
}

namespace {
// One output row for each input row, in the same order.
bool IsProjection(const BoundPlan& plan) {
  return !plan.upstream && !plan.aggregate && plan.predicates.empty() && plan.order.empty() &&
         !plan.row_limit && !plan.single_row && !plan.ExtendsRows();
}

bool IsColumnProjection(const BoundPlan& plan) {
  return IsProjection(plan) && std::ranges::all_of(plan.values, [](const auto& expr) { return expr->op == Op::Column; });
}

// Flatten adjacent unions before creating channels. Unary plans between two
// unions stay in place (a filter, limit or sort belongs to that branch).
void UnionLeaves(const JoinChild& child, std::vector<JoinChild>& leaves) {
  CheckStack();
  if (child.input->set_op && child.input->set_op->kind == SetKind::UnionAll && IsIdentityProjection(*child.plan, child.input->schema)) {
    UnionLeaves(child.input->set_op->left, leaves);
    UnionLeaves(child.input->set_op->right, leaves);
  } else {
    leaves.push_back(child);
  }
}

struct UnionBranch {
  explicit UnionBranch(QueryProfiler* profiler) : channel(Channel(profiler)) {}
  std::shared_ptr<OutputState> channel;
  std::shared_ptr<std::atomic<bool>> open = std::make_shared<std::atomic<bool>>(false);
  // Invocations in flight own their reference until they return. At EOF the
  // union drops this branch's execution state before opening its successor.
  std::shared_ptr<UnionWork> work = std::make_shared<UnionWork>();
};

Invocation Concatenate(std::vector<UnionBranch> branches,
                       Schema schema, std::shared_ptr<OutputState> output,
                       std::optional<uint64_t> quota) {
  return [branches = std::move(branches), schema = std::move(schema), output,
          index = size_t{0}, quota](QueryState& query, size_t) mutable {
    // Drop the owning reference after releasing both channel locks.
    std::shared_ptr<UnionWork> retired;
    std::lock_guard lock(output->mutex);
    if (output->stopped || output->finished) return InvokeResult::Finished;
    if (output->batch || quota == 0) {
      if (output->batch) output->producer_blocked = true;
      return InvokeResult::OutputBlocked;
    }
    if (index == branches.size() || !*branches[index].open) return InvokeResult::Waiting;
    auto& branch = branches[index];
    std::lock_guard input_lock(branch.channel->mutex);
    auto& batch = branch.channel->batch;
    if (batch) {
      if (batch->schema() == schema) output->batch.swap(batch);
      else {
        output->batch = MakeSinkBatch(query.budget(), schema, batch->num_rows(), Columns(*batch));
        batch.reset();
      }
      if (output->op) { output->op->Input(output->batch->num_rows()); output->op->Output(output->batch->num_rows()); }
      if (quota) *quota -= std::min(*quota, output->batch->num_rows());
    } else if (branch.channel->finished) {
      *branch.open = false;
      retired = std::move(branch.work);
      auto next = ++index == branches.size() ? nullptr : branches[index].open;
      retired->on_retire = [next, output, &query] {
        if (query.IsTerminal()) return;
        if (next) {
          *next = true;
        } else {
          std::lock_guard lock(output->mutex);
          output->finished = true;
          output->Notify();
        }
        query.Wake();
      };
    } else {
      return InvokeResult::Waiting;
    }
    output->Notify();
    return InvokeResult::Ready;
  };
}

// Whether a branch only reads rows and hands them on, so that several of them can be open without more memory than one scan.
bool OnlyReads(const JoinChild& branch) {
  const auto* scan = branch.input->scan.get();
  if (!branch.input->table && (!scan || scan->ReadsHostFiles() || !(scan->IsInMemory() || scan->CountsReaders()))) return false;
  for (const auto* stage = branch.plan.get(); stage; stage = stage->upstream.get())
    if (stage->aggregate || stage->ExtendsRows() || stage->single_row || stage->row_limit || !stage->order.empty() ||
        stage->distinct != BoundPlan::Distinct::None) return false;
  return true;
}

// How many contexts can read a file or a table at the same time.
size_t Seats(const Input& input, size_t contexts) {
  constexpr uint64_t kPartRows = 65536;  // as a scan divides large row groups
  const auto rows = input.table ? input.table->num_rows() : input.scan->EstimatedRows().value_or(UINT64_MAX);
  return static_cast<size_t>(std::clamp<uint64_t>(rows / kPartRows + (rows % kPartRows != 0), 1, contexts));
}

// The branches of a union whose rows can come in any order. Each context opens one of its own, and joins those of others when
// there is none left. So there are never more of them open than contexts. A branch has as many seats as contexts can find work
// there, since others would only be in the way of these. One that keeps rows, as a grouping or a join does, is open alone.
class OpenBranches : public std::enable_shared_from_this<OpenBranches> {
 public:
  struct Part {
    UnionBranch branch;
    bool alone;
    size_t seats;
    std::shared_ptr<std::atomic<size_t>> joined;  // how many of the seats are taken
    size_t first, end;                            // its stages
  };
  OpenBranches(std::vector<Part> parts, Schema schema, std::shared_ptr<OutputState> output, std::shared_ptr<const ReaderCounts> counts, size_t contexts)
      : parts_(std::move(parts)), schema_(std::move(schema)), output_(std::move(output)), counts_(std::move(counts)), readers_(contexts) {}

  // Hands on what the open branches have.
  InvokeResult Invoke(QueryState& query) {
    // Their memory goes after the locks.
    std::vector<std::shared_ptr<UnionWork>> retired;
    bool wake = false, moved = false;
    std::unique_lock lock(output_->mutex);
    if (output_->stopped || output_->finished) return InvokeResult::Finished;
    if (output_->Full()) return output_->BlockProducer();
    for (size_t i = 0; i < reading_.size() && !output_->Full();) {
      auto& branch = parts_[reading_[i]].branch;
      auto& channel = *branch.channel;
      if (channel.has_batch.load(std::memory_order_acquire) || channel.finished.load(std::memory_order_acquire)) {
        std::lock_guard input_lock(channel.mutex);
        while (!output_->Full()) {
          auto batch = channel.TakeBatch(&wake);
          if (!batch) break;
          if (batch->schema() != schema_) batch = MakeSinkBatch(query.budget(), schema_, batch->num_rows(), Columns(*batch));
          if (output_->op) { output_->op->Input(batch->num_rows()); output_->op->Output(batch->num_rows()); }
          output_->PushBatch(std::move(*batch));
          moved = true;
        }
        if (channel.finished && !channel.batch) {
          *branch.open = false;
          retired.push_back(std::move(branch.work));
          retired.back()->on_retire = [self = shared_from_this(), &query] { if (!query.IsTerminal()) self->Retire(query); };
          reading_.erase(reading_.begin() + static_cast<ptrdiff_t>(i));
          continue;
        }
      }
      ++i;
    }
    if (moved) output_->Notify();
    lock.unlock();
    // For a context that sleeps with a batch. Each one comes here before it reads, so its branch is full only if another one has
    // put a batch there in the meantime. That takes two threads at the same moment, and no test gets there at will.
    if (wake) query.Wake();
    return moved || !retired.empty() ? InvokeResult::Ready : InvokeResult::Waiting;
  }

  const std::shared_ptr<std::atomic<bool>>& first_gate() const { return parts_.front().branch.open; }

  // The branch where a context looks for work next, and none if there is no other. `begins` tells that it has not looked yet.
  // It comes to every branch that it has joined, since it can have rows there.
  struct Seat { const Part* part = nullptr; size_t number = 0; };
  Seat Next(size_t index, bool begins, bool may_open) {
    auto& reader = readers_[index];
    if (begins) {
      std::erase_if(reader.joined, [&](const Seat& seat) { return !*seat.part->branch.open; });
      reader.unseen = reader.joined.size();
    }
    if (reader.unseen) return reader.joined[--reader.unseen];
    std::lock_guard lock(output_->mutex);
    auto at = next_;
    if (!may_open || !Open()) {
      const auto found = std::ranges::find_if(reading_, [&](size_t other) {
        return *parts_[other].joined < parts_[other].seats && std::ranges::find(reader.joined, &parts_[other], &Seat::part) == reader.joined.end();
      });
      if (found == reading_.end()) return {};
      at = *found;
    }
    const auto& part = parts_[at];
    const auto number = part.joined->fetch_add(1);
    return reader.joined.emplace_back(&part, part.alone ? index : number);
  }

 private:
  bool Open() {
    if (output_->stopped || next_ == parts_.size() || open_ == readers_.size()) return false;
    if (open_ && (parts_[next_].alone || parts_[next_ - 1].alone)) return false;
    // Somebody waits for memory already.
    if (open_ && counts_->resting.load(std::memory_order_relaxed)) return false;
    reading_.push_back(next_);
    *parts_[next_++].branch.open = true;
    ++open_;
    return true;
  }
  // The last context has left a branch, and its memory is gone.
  void Retire(QueryState& query) {
    {
      std::lock_guard lock(output_->mutex);
      if (!--open_ && next_ == parts_.size()) {
        output_->finished = true;
        output_->Notify();
      }
    }
    query.Wake();
  }

  struct alignas(64) Reader {
    std::vector<Seat> joined;
    size_t unseen = 0;  // how many of them are left, from the first one on
  };
  // The mutex of the output protects them, apart from the readers, which belong to one context each.
  std::vector<Part> parts_;
  const Schema schema_;
  const std::shared_ptr<OutputState> output_;
  const std::shared_ptr<const ReaderCounts> counts_;
  std::vector<Reader> readers_;
  std::vector<size_t> reading_;  // the open branches that can still have rows
  size_t next_ = 0, open_ = 0;
};

struct BudgetedPositions {
  // Declare resource before positions so the vector deallocates before releasing it.
  std::shared_ptr<BudgetResource> resource;
  std::pmr::vector<uint64_t> positions;
  explicit BudgetedPositions(std::shared_ptr<BudgetResource> res)
      : resource(std::move(res)), positions(resource.get()) {}
};

struct SharedFetchPositions {
  std::mutex mutex;
  std::shared_ptr<const std::pmr::vector<uint64_t>> positions;
  std::shared_ptr<ScanPlan> opened;
};

class DeferredFetchPlan final : public ScanPlan {
 public:
  DeferredFetchPlan(std::shared_ptr<ScanPlan> base, std::shared_ptr<SharedFetchPositions> shared)
      : base_(std::move(base)), shared_(std::move(shared)) {}
  const Schema& schema() const override { return base_->schema(); }
  bool IsPositionFetch() const override { return true; }
  bool ReadsHostFiles() const override { return base_->ReadsHostFiles(); }
  std::unique_ptr<ScanState> Open(std::shared_ptr<QueryBudget> budget,
      const ScanProjection& projection, std::size_t contexts,
      std::span<const ScanKeyFilter> keys) const override {
    std::shared_ptr<const std::pmr::vector<uint64_t>> positions;
    {
      std::lock_guard lock(shared_->mutex);
      positions = shared_->positions;
    }
    if (!positions) throw EngineError(ErrorCode::Internal, "late top-K fetch opened before positions were published");
    auto fetch = base_->FetchPositions(std::move(positions));
    if (!fetch) throw EngineError(ErrorCode::Internal, "scan declined position fetch");
    {
      // Keep the concrete fetch ScanPlan alive as long as its ScanState (which may hold a reference to it).
      std::lock_guard lock(shared_->mutex);
      shared_->opened = fetch;
    }
    return fetch->Open(std::move(budget), projection, contexts, keys);
  }
 private:
  std::shared_ptr<ScanPlan> base_;
  std::shared_ptr<SharedFetchPositions> shared_;
};

// Takes the places of the best rows, which are the last column of their keys. Once all are there, the fetch can begin.
class FetchStart {
 public:
  FetchStart(std::shared_ptr<BudgetResource> resource, std::shared_ptr<QueryBudget> budget, std::shared_ptr<OutputState> keys,
      std::shared_ptr<OutputState> fetched, std::shared_ptr<SharedFetchPositions> shared, std::shared_ptr<std::atomic<bool>> gate)
      : resource_(std::move(resource)), budget_(std::move(budget)), keys_(std::move(keys)), fetched_(std::move(fetched)),
        shared_(std::move(shared)), gate_(std::move(gate)), ranked(resource_.get()) {}

  // Ready as long as more can be there, and Finished at the end.
  InvokeResult Invoke(QueryState& query, ProfileSlot* op) {
    std::optional<Batch> batch;
    bool eof = false, wake_producer = false;
    {
      std::lock_guard lock(keys_->mutex);
      batch = keys_->TakeBatch(&wake_producer);
      eof = !batch && keys_->finished;
    }
    if (wake_producer) query.Wake();
    if (!batch && !eof) return InvokeResult::Waiting;
    ProfileScope phase(op);
    if (batch) {
      if (const auto rows = batch->num_rows()) {
        const auto& places = Columns(*batch).back();
        const auto* data = reinterpret_cast<const uint64_t*>(places.values.data()) + places.offset;
        ranked.insert(ranked.end(), data, data + rows);
      }
      return InvokeResult::Ready;
    }
    auto resource = std::make_shared<BudgetResource>(budget_);
    auto holder = std::allocate_shared<BudgetedPositions>(ResourceAllocator<BudgetedPositions>(resource), resource);
    holder->positions.assign(ranked.begin(), ranked.end());
    std::sort(holder->positions.begin(), holder->positions.end());
    if (std::adjacent_find(holder->positions.begin(), holder->positions.end()) != holder->positions.end())
      throw EngineError(ErrorCode::Internal, "duplicate source position in late top-K");
    sorted = {holder, &holder->positions};
    if (ranked.empty()) {
      std::lock_guard lock(fetched_->mutex);
      fetched_->finished = true;
      fetched_->Notify();
    } else {
      {
        std::lock_guard lock(shared_->mutex);
        shared_->positions = sorted;
      }
      gate_->store(true, std::memory_order_release);
    }
    // All have to come to this scan, because it ends only when each has seen its end.
    query.Wake();
    return InvokeResult::Finished;
  }

 private:
  std::shared_ptr<BudgetResource> resource_;
  std::shared_ptr<QueryBudget> budget_;
  std::shared_ptr<OutputState> keys_, fetched_;
  std::shared_ptr<SharedFetchPositions> shared_;
  std::shared_ptr<std::atomic<bool>> gate_;

 public:
  std::pmr::vector<uint64_t> ranked;  // In the order of the result, and then in that of the source.
  std::shared_ptr<const std::pmr::vector<uint64_t>> sorted;
};

class RankGatherState {
 public:
  RankGatherState(std::shared_ptr<BudgetResource> resource, std::shared_ptr<QueryBudget> budget,
      std::shared_ptr<OutputState> key_channel, std::shared_ptr<OutputState> fetch_channel,
      std::shared_ptr<OutputState> output, Schema schema, bool collect,
      std::shared_ptr<SharedFetchPositions> shared_positions,
      std::shared_ptr<std::atomic<bool>> fetch_gate)
      : resource_(std::move(resource)), budget_(std::move(budget)),
        fetch_channel_(std::move(fetch_channel)),
        output_(std::move(output)), schema_(std::move(schema)), collect_(collect),
        fetched_unordered_(!fetch_channel_->ordered_output),
        start_(resource_, budget_, std::move(key_channel), fetch_channel_, std::move(shared_positions), std::move(fetch_gate)),
        fetched_batches_(resource_.get()), fetched_ordinals_(resource_.get()),
        batch_offsets_(resource_.get()),
        rank_rows_(resource_.get()),
        collected_resource_(std::make_shared<BudgetResource>(budget_)),
        collected_(collected_resource_.get()) {}

  InvokeResult Invoke(QueryState& query) {
    if (query.IsTerminal()) return InvokeResult::Cancelled;
    if (output_->stopped) return InvokeResult::Finished;
    if (phase_ == Phase::CollectKeys) {
      const auto result = start_.Invoke(query, output_->op);
      if (result != InvokeResult::Finished) return result;
      phase_ = Phase::CollectPayload;
      return InvokeResult::Waiting;
    }
    if (phase_ == Phase::CollectPayload) {
      std::optional<Batch> batch;
      uint64_t batch_ordinal = 0;
      bool eof = false, wake_producer = false;
      {
        std::lock_guard lock(fetch_channel_->mutex);
        batch = fetch_channel_->TakeBatch(&wake_producer, &batch_ordinal);
        eof = !batch && fetch_channel_->finished;
      }
      if (wake_producer) query.Wake();
      if (batch) {
        ProfileScope phase(output_->op);
        const auto rows = batch->num_rows();
        if (rows) {
          if (output_->op) output_->op->Input(rows);
          total_fetched_ += rows;
          fetched_ordinals_.push_back(batch_ordinal);
          // Compact fetched slices so retained rows do not pin whole upstream Parquet pages.
          fetched_batches_.push_back(OwnSharedBuffers(budget_, resource_.get(), std::move(*batch), true));
        }
        return InvokeResult::Ready;
      }
      if (!eof) return InvokeResult::Waiting;
      ProfileScope phase(output_->op);
      if (total_fetched_ != start_.sorted->size())
        throw EngineError(ErrorCode::Internal, "late top-K fetch row count mismatch");
      if (fetched_unordered_ && fetched_batches_.size() > 1) {
        std::pmr::vector<size_t> order(fetched_batches_.size(), resource_.get());
        std::iota(order.begin(), order.end(), size_t{0});
        std::sort(order.begin(), order.end(), [&](size_t a, size_t b) {
          return fetched_ordinals_[a] < fetched_ordinals_[b];
        });
        std::pmr::vector<Batch> sorted_batches(resource_.get());
        sorted_batches.reserve(fetched_batches_.size());
        for (size_t idx : order) sorted_batches.push_back(std::move(fetched_batches_[idx]));
        fetched_batches_.swap(sorted_batches);
      }
      std::pmr::vector<uint64_t>(resource_.get()).swap(fetched_ordinals_);
      batch_offsets_.reserve(fetched_batches_.size());
      uint64_t offset = 0;
      for (const auto& b : fetched_batches_) {
        batch_offsets_.push_back(offset);
        offset += b.num_rows();
      }
      rank_rows_.reserve(start_.ranked.size());
      phase_ = Phase::ResolveRanks;
      return InvokeResult::Ready;
    }
    if (phase_ == Phase::ResolveRanks) {
      ProfileScope phase(output_->op);
      constexpr size_t tile = 4096;
      const auto end = std::min(start_.ranked.size(), resolve_pos_ + tile);
      for (; resolve_pos_ < end; ++resolve_pos_) {
        const auto pos = start_.ranked[resolve_pos_];
        const auto it = std::lower_bound(start_.sorted->begin(), start_.sorted->end(), pos);
        if (it == start_.sorted->end() || *it != pos)
          throw EngineError(ErrorCode::Internal, "late top-K position lookup failed");
        const auto fetched_idx = static_cast<uint64_t>(it - start_.sorted->begin());
        const auto bit = std::upper_bound(batch_offsets_.begin(), batch_offsets_.end(), fetched_idx);
        const auto batch_idx = static_cast<size_t>((bit - batch_offsets_.begin()) - 1);
        rank_rows_.push_back({batch_idx, fetched_idx - batch_offsets_[batch_idx]});
      }
      if (resolve_pos_ == start_.ranked.size()) {
        std::pmr::vector<uint64_t>(resource_.get()).swap(start_.ranked);
        start_.sorted.reset();
        std::pmr::vector<uint64_t>(resource_.get()).swap(batch_offsets_);
        phase_ = Phase::Emit;
      }
      return InvokeResult::Ready;
    }
    if (!collect_) {
      std::lock_guard lock(output_->mutex);
      if (output_->failed) return InvokeResult::Cancelled;
      if (output_->Full()) return output_->BlockProducer();
    }
    ProfileScope publish(output_->op);
    if (emit_pos_ < rank_rows_.size()) {
      constexpr size_t chunk = 4096;
      const auto count = std::min(chunk, rank_rows_.size() - emit_pos_);
      auto batch = MaterializeRows(budget_, resource_.get(), schema_, fetched_batches_,
                                   std::span(rank_rows_).subspan(emit_pos_, count));
      emit_pos_ += count;
      std::lock_guard lock(output_->mutex);
      if (output_->failed) return InvokeResult::Cancelled;
      output_->CountOutput(count);
      if (collect_) collected_.push_back(std::move(batch));
      else output_->PushBatch(std::move(batch));
      output_->Notify();
      return InvokeResult::Ready;
    }
    std::pmr::vector<Batch>(resource_.get()).swap(fetched_batches_);
    std::pmr::vector<SortRow>(resource_.get()).swap(rank_rows_);
    if (query.IsTerminal()) return InvokeResult::Cancelled;
    if (collect_) {
      if (published_) return InvokeResult::Waiting;
      auto table = MakeTable(schema_, collected_resource_, std::move(collected_));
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
  enum class Phase { CollectKeys, CollectPayload, ResolveRanks, Emit };
  std::shared_ptr<BudgetResource> resource_;
  std::shared_ptr<QueryBudget> budget_;
  std::shared_ptr<OutputState> fetch_channel_, output_;
  Schema schema_;
  bool collect_, fetched_unordered_, published_ = false;
  FetchStart start_;
  Phase phase_ = Phase::CollectKeys;
  std::pmr::vector<Batch> fetched_batches_;
  std::pmr::vector<uint64_t> fetched_ordinals_, batch_offsets_;
  std::pmr::vector<SortRow> rank_rows_;
  uint64_t total_fetched_ = 0;
  size_t resolve_pos_ = 0, emit_pos_ = 0;
  std::shared_ptr<BudgetResource> collected_resource_;
  std::pmr::vector<Batch> collected_;
};

// For rows that another stage sorts.
Invocation MakeFetchStartPipeline(std::shared_ptr<OutputState> keys, std::shared_ptr<OutputState> fetched,
    std::shared_ptr<OutputState> output, std::shared_ptr<SharedFetchPositions> positions, std::shared_ptr<std::atomic<bool>> gate) {
  return [keys = std::move(keys), fetched = std::move(fetched), output = std::move(output), positions = std::move(positions),
          gate = std::move(gate), start = std::shared_ptr<FetchStart>{}](QueryState& query, std::size_t index) mutable {
    if (query.IsTerminal()) return InvokeResult::Cancelled;
    if (index) return InvokeResult::Waiting;
    if (!start) {
      auto resource = std::make_shared<BudgetResource>(query.budget());
      start = std::allocate_shared<FetchStart>(ResourceAllocator<FetchStart>(resource), resource, query.budget(), keys, fetched, positions, gate);
    }
    const auto result = start->Invoke(query, nullptr);
    if (result == InvokeResult::Finished) {
      std::lock_guard lock(output->mutex);
      output->finished = true;
      output->Notify();
    }
    return result;
  };
}

Invocation MakeRankGatherPipeline(std::shared_ptr<OutputState> key_channel,
    std::shared_ptr<OutputState> fetch_channel, std::shared_ptr<OutputState> output,
    Schema schema, bool collect, std::shared_ptr<SharedFetchPositions> shared_positions,
    std::shared_ptr<std::atomic<bool>> fetch_gate) {
  return [key_channel = std::move(key_channel), fetch_channel = std::move(fetch_channel),
          output = std::move(output), schema = std::move(schema), collect,
          shared_positions = std::move(shared_positions), fetch_gate = std::move(fetch_gate),
          state = std::shared_ptr<RankGatherState>{}](QueryState& query, std::size_t index) mutable {
    if (index) return InvokeResult::Waiting;
    if (!state) {
      ProfileScope init(output->op);
      auto resource = std::make_shared<BudgetResource>(query.budget());
      state = std::allocate_shared<RankGatherState>(ResourceAllocator<RankGatherState>(resource),
          resource, query.budget(), key_channel, fetch_channel, output, schema, collect,
          shared_positions, fetch_gate);
    }
    return state->Invoke(query);
  };
}

constexpr uint64_t kLateTopKMaxRatio = 64;

bool IsPassThroughValues(const BoundPlan& plan, const Schema& input_schema) {
  if (plan.schema != input_schema || plan.values.size() != input_schema.fields.size()) return false;
  for (size_t i = 0; i < plan.values.size(); ++i)
    if (plan.values[i]->op != Op::Column || plan.values[i]->column != i) return false;
  return true;
}

// Let a scan drop rows that a top-K directly after it would reject. The first
// sort key must be a column the scan can bound, and no expression on a dropped
// row may have been able to fail.
std::shared_ptr<TopKCutoff> BindCutoff(const Input& input, const BoundPlan& scan, const BoundPlan& sort) {
  if (!input.scan || scan.aggregate || scan.ExtendsRows() || scan.distinct != BoundPlan::Distinct::None ||
      scan.single_row || !scan.order.empty() || scan.row_limit || !sort.predicates.empty() ||
      !IsPassThroughValues(sort, scan.schema)) return {};
  const auto& key = sort.order.front();
  const auto& value = *scan.values[key.column];
  // A conversion such as epoch_ms(t * 1000) gives a bound of its column. Most can only fail for values that the file does not have.
  const ColumnBounds bounds = [&](size_t c) -> std::optional<std::pair<int64_t, int64_t>> {
    std::vector<bool> wanted(input.scan->schema().fields.size());
    wanted[c] = true;
    const auto known = input.scan->EstimateScan({}, wanted);
    if (!known || !known->columns.at(c).has_total_bounds) return {};
    return std::pair(known->columns[c].total_min_int, known->columns[c].total_max_int);
  };
  const auto back = WayBack::Of(value, bounds);
  if (value.op != Op::Column && !back) return {};
  const auto column = back ? back->column : value.column;
  if (!TopKCutoff::Supports(input.scan->schema().fields[column].type) || !input.scan->CanUseCutoff(column)) return {};
  auto safe = [&](const auto& expr) { return IsNonThrowingScanExpr(*expr, Overflow::MayHide) || WayBack::Of(*expr, bounds); };
  if (!std::ranges::all_of(scan.predicates, safe) || !std::ranges::all_of(scan.values, safe)) return {};
  if (back) return std::make_shared<TopKCutoff>(back, key, sort.order.size() == 1);
  return std::make_shared<TopKCutoff>(value.column, value.type, key, sort.order.size() == 1);
}

// Whether a top-K should first find its rows by the columns that it needs for that, and then fetch these rows.
// The other way is one pass that reads the other columns too, for each row that is among the best so far. The first
// `known` columns of `costs` are read in either way before that. Of the `best` rows only the last `page` are wanted.
bool FetchPays(const ScanCosts& costs, size_t known, uint64_t page, uint64_t best, size_t filters, const TopKCutoff* cutoff) {
  if (!costs.rows) return false;
  const auto wanted = static_cast<double>(page), kept = static_cast<double>(best);
  // Nobody knows how many rows the filters keep. Only the logarithm of that counts.
  const auto rows = std::max(kept, costs.rows * std::pow(0.2, static_cast<double>(filters)));
  // In random order, row number n is among the best `kept` so far with a probability of kept / n.
  const auto candidates = cutoff ? kept * (1 + std::log(rows / kept)) : rows;
  // How much of a column is read for some rows anywhere in it.
  const auto part = [](double some, double pages) { return 1 - std::exp(-some / pages); };
  // The scan compares numbers with the worst of the best rows, but texts only the bounds of a row group.
  const bool by_part = cutoff && cutoff->is_text();
  const auto passed = by_part ? part(candidates, costs.parts) * rows : candidates;
  double fetch = 0, one_pass = 0;
  for (size_t i = 0; i < costs.columns.size(); ++i) {
    const auto& column = costs.columns[i];
    // To hand a row on costs about half of decoding it.
    const auto hand_on = column.plain / costs.rows / 2;
    fetch += column.bytes * part(wanted, column.pages) + wanted * hand_on;
    one_pass += passed * hand_on;
    if (i >= known) one_pass += column.bytes * part(candidates, by_part ? costs.parts : column.pages);
  }
  // The fetch starts when the first pass has ended, and threads have less of it to share. Chosen by measurement.
  return 1.2 * fetch < one_pass;
}

// Whether a top-K may need more than a quarter of its limit, in one pass or with a fetch.
bool ShortOfMemory(const ScanCosts& costs, uint64_t page, uint64_t best, size_t contexts, uint64_t limit) {
  const auto wanted = static_cast<double>(page), threads = static_cast<double>(contexts);
  // Most of the fetched rows come alone, from a page of their own. Then each value has buffers of its own, which take
  // about 160 bytes.
  const auto fetch = wanted * (costs.most_row_bytes + 160. * static_cast<double>(costs.columns.size()));
  // Each context holds up to four batches of 32,768 rows, and about twice the best rows.
  const auto one_pass = (std::min(costs.rows, threads * 4 * 32768) + threads * 2 * static_cast<double>(best)) * costs.row_bytes;
  return std::max(fetch, one_pass) > static_cast<double>(limit) / 4;
}

bool TryAppendLateTopK(std::vector<Stage>& stages, std::size_t begin,
    const std::shared_ptr<Input>& input, const std::shared_ptr<const BoundPlan>& scan_stage,
    const std::shared_ptr<const BoundPlan>& sort_stage,
    const std::shared_ptr<const BoundPlan>& limit_stage,
    const std::shared_ptr<OutputState>& destination, bool last_collect,
    std::size_t contexts, uint64_t limit, const std::shared_ptr<JoinFilters>& filters,
    bool spill_enabled) {
  if (!input->scan || filters || !input->scan->CanFetchPositions()) return false;
  if (scan_stage->aggregate || scan_stage->ExtendsRows() || scan_stage->distinct != BoundPlan::Distinct::None ||
      scan_stage->single_row || !scan_stage->order.empty() || scan_stage->row_limit ||
      scan_stage->emit_row_position) return false;
  if (sort_stage->order.empty() ||
      sort_stage->aggregate || sort_stage->ExtendsRows() || sort_stage->single_row ||
      !sort_stage->predicates.empty() || sort_stage->row_limit ||
      !IsPassThroughValues(*sort_stage, scan_stage->schema)) return false;
  if (!limit_stage->row_limit || *limit_stage->row_limit == 0 || limit_stage->aggregate ||
      limit_stage->ExtendsRows() || limit_stage->distinct != BoundPlan::Distinct::None ||
      limit_stage->single_row || !limit_stage->order.empty() || !limit_stage->predicates.empty() ||
      !IsPassThroughValues(*limit_stage, sort_stage->schema)) return false;
  const uint64_t k = *limit_stage->row_limit;
  const uint64_t offset = limit_stage->row_offset;
  if (offset > UINT64_MAX - k) return false;
  const uint64_t total_k = k + offset;
  if (k > kLateTopKMaxRows) return false;
  // RankGather retains fetched rows in memory until emission. When streaming (or
  // feeding a downstream stage) with disk spilling enabled, they have to fit
  // comfortably inside the query working budget. Nobody knows that of texts, so
  // those rows go to another TopK, which can spill like the one of a single pass.
  // With less than this for each thread, there is no room for both steps, and some
  // queries failed that one pass can answer.
  constexpr uint64_t kLeastForThread = 4 << 20;
  bool sorts_rows = false;
  if (!last_collect && spill_enabled) {
    WorkingBound gather_bound(limit);
    for (const auto& field : scan_stage->schema.fields) {
      if (field.type.has_byte_offsets() || field.type.is_nested()) {
        sorts_rows = true;
        break;
      }
      const uint64_t width = (ValueBitWidth(field.type) + 7) / 8 + (field.nullable ? 1 : 0);
      gather_bound.Add(k, width * 2);
    }
    gather_bound.Add(k, 32);
    if (sorts_rows ? limit / contexts < kLeastForThread : gather_bound.bytes() > limit / 4) return false;
  }

  const size_t num_outputs = scan_stage->values.size();
  std::vector<bool> needed_output(num_outputs, false);
  for (const auto& key : sort_stage->order) needed_output[key.column] = true;
  for (size_t c = 0; c < num_outputs; ++c) {
    if (!needed_output[c] && !IsNonThrowingScanExpr(*scan_stage->values[c], Overflow::MayHide)) return false;
  }
  const size_t num_physical = input->scan->schema().fields.size();
  std::vector<bool> phase1_physical(num_physical, false), all_physical(num_physical, false);
  for (const auto& pred : scan_stage->predicates)
    VisitColumnRefs(*pred, [&](size_t col) { phase1_physical[col] = true; });
  for (size_t c = 0; c < num_outputs; ++c) {
    VisitColumnRefs(*scan_stage->values[c], [&](size_t col) {
      all_physical[col] = true;
      if (needed_output[c]) phase1_physical[col] = true;
    });
  }
  // Those that both ways read first, then the others.
  std::vector<size_t> columns;
  for (const bool first : {true, false})
    for (size_t p = 0; p < num_physical; ++p)
      if (all_physical[p] && phase1_physical[p] == first) columns.push_back(p);
  const auto known = static_cast<size_t>(std::ranges::count_if(columns, [&](size_t p) { return phase1_physical[p]; }));
  if (known == columns.size()) return false;
  auto cutoff = BindCutoff(*input, *scan_stage, *sort_stage);
  const auto costs = input->scan->CostsOf(columns);
  if (costs && (sorts_rows || !ShortOfMemory(*costs, k, total_k, contexts, limit))) {
    if (!FetchPays(*costs, known, k, total_k, scan_stage->predicates.size(), cutoff.get())) return false;
  } else if (const auto rows = input->scan->EstimatedRows(); rows && k > *rows / kLateTopKMaxRatio) {
    return false;
  }

  // Build Phase 1 key scan plan (sort key expressions + trailing UInt64 source position).
  auto key_scan_plan = std::make_shared<BoundPlan>();
  key_scan_plan->predicates = scan_stage->predicates;
  key_scan_plan->emit_row_position = true;
  std::vector<size_t> output_remap(num_outputs, SIZE_MAX);
  for (const auto& key : sort_stage->order) {
    if (output_remap[key.column] != SIZE_MAX) continue;
    output_remap[key.column] = key_scan_plan->values.size();
    key_scan_plan->values.push_back(scan_stage->values[key.column]);
    key_scan_plan->schema.fields.push_back(scan_stage->schema.fields[key.column]);
  }
  std::string pos_name = "__row_pos";
  while (std::ranges::any_of(key_scan_plan->schema.fields, [&](const Field& f) { return f.name == pos_name; }))
    pos_name += "_";
  key_scan_plan->schema.fields.push_back({std::move(pos_name), Type::UInt64, false});

  // Build Phase 1 key top-K plan.
  auto key_topk_plan = std::make_shared<BoundPlan>();
  key_topk_plan->schema = key_scan_plan->schema;
  for (size_t i = 0; i < key_topk_plan->schema.fields.size(); ++i) {
    auto col = std::make_shared<BoundExpr>();
    col->op = Op::Column;
    col->type = key_topk_plan->schema.fields[i].type;
    col->nullable = key_topk_plan->schema.fields[i].nullable;
    col->column = i;
    key_topk_plan->values.push_back(std::move(col));
  }
  for (const auto& key : sort_stage->order)
    key_topk_plan->order.push_back({output_remap[key.column], key.descending, key.nulls_first});
  key_topk_plan->row_limit = total_k;
  key_topk_plan->row_offset = offset;

  // Build Phase 2 payload fetch plan (original scan values, no predicates).
  auto fetch_plan = std::make_shared<BoundPlan>();
  fetch_plan->schema = scan_stage->schema;
  fetch_plan->values = scan_stage->values;

  auto shared_positions = std::make_shared<SharedFetchPositions>();
  auto fetch_gate = std::make_shared<std::atomic<bool>>(false);
  auto proxy_scan = std::make_shared<DeferredFetchPlan>(input->scan, shared_positions);
  auto fetch_input = std::make_shared<Input>(std::move(proxy_scan));

  auto key_scan_ch = Channel(destination->profiler);
  key_scan_ch->cutoff = std::move(cutoff);
  key_scan_ch->ordered_output = contexts == 1 && !key_scan_ch->cutoff;
  auto key_topk_ch = Channel(destination->profiler);
  key_topk_ch->ordered_output = true;
  auto fetch_ch = Channel(destination->profiler);
  fetch_ch->ordered_output = (contexts == 1);

  const size_t idx_key_scan = stages.size();
  const size_t idx_key_topk = idx_key_scan + 1;
  const size_t idx_fetch = idx_key_topk + (sorts_rows ? 2 : 1);  // The stage between them opens the fetch.
  const size_t idx_last = idx_fetch + 1;

  key_scan_ch->consumer = idx_key_topk;
  key_topk_ch->consumer = sorts_rows ? idx_key_topk + 1 : idx_last;
  fetch_ch->consumer = idx_last;
  if (contexts > 1 && limit / contexts >= (64U << 20)) {
    key_scan_ch->max_buffered = std::min<size_t>(contexts, 32);
    key_scan_ch->max_buffered_rows = std::min<size_t>(contexts, 8) * 32768;
    fetch_ch->max_buffered = std::min<size_t>(contexts, 32);
    fetch_ch->max_buffered_rows = std::min<size_t>(contexts, 8) * 32768;
  }

  auto key_scan_prepared = MakeStagePipeline(input, key_scan_plan, key_scan_ch, false, contexts, limit, false);
  stages.push_back({std::move(key_scan_prepared.invoke), key_scan_ch, begin, nullptr, std::move(key_scan_prepared.cancel_sources)});

  auto key_topk_input = std::make_shared<Input>(key_scan_plan->schema, key_scan_ch);
  auto key_topk_prepared = MakeStagePipeline(key_topk_input, key_topk_plan, key_topk_ch, false, contexts, limit, false);
  stages.push_back({std::move(key_topk_prepared.invoke), key_topk_ch, begin});
  if (sorts_rows) {
    auto opened = Channel(nullptr);
    stages.push_back({MakeFetchStartPipeline(key_topk_ch, fetch_ch, opened, shared_positions, fetch_gate), opened, begin});
  }

  auto fetch_prepared = MakeStagePipeline(fetch_input, fetch_plan, fetch_ch, false, contexts, limit, false);
  Stage fetch_stage{std::move(fetch_prepared.invoke), fetch_ch, idx_fetch, nullptr, std::move(fetch_prepared.cancel_sources)};
  fetch_stage.build_gates.push_back(fetch_gate);
  stages.push_back(std::move(fetch_stage));

  if (sorts_rows) {
    // Equal keys keep the order of the source, as in the first TopK.
    auto rows_plan = std::make_shared<BoundPlan>(*sort_stage);
    rows_plan->row_limit = k;
    if (destination->profiler) Connect(key_topk_ch->op, fetch_ch->scan_op);
    auto rows_prepared = MakeStagePipeline(std::make_shared<Input>(fetch_plan->schema, fetch_ch), std::move(rows_plan), destination,
                                           last_collect, contexts, limit, false);
    stages.push_back({std::move(rows_prepared.invoke), destination, begin});
    return true;
  }
  if (destination->profiler) {
    destination->op = destination->profiler->Operator("RankGather");
    Connect(key_topk_ch->op, destination->op);
    Connect(fetch_ch->op, destination->op);
  }
  stages.push_back({MakeRankGatherPipeline(key_topk_ch, fetch_ch, destination, scan_stage->schema,
                                           last_collect, std::move(shared_positions), std::move(fetch_gate)),
                    destination, begin});
  return true;
}

bool SafeGroupProjection(const BoundExpr& e) {
  if (e.type.has_byte_offsets() || e.type.is_nested()) return e.op == Op::Column || e.op == Op::Literal;
  return IsNonThrowingScanExpr(e, Overflow::MayHide);
}

// Leave the actual filter, projection and TopK in place. A filter must
// participate in ranking, or the first K groups might all be filtered out.
std::optional<GroupTopK> BindGroupTopK(const BoundPlan& group, auto next, auto end) {
  if (group.keys.empty() || next == end) return {};
  const BoundPlan* projection = nullptr;
  GroupTopK::CountFilter having{};
  if ((*next)->order.empty()) {
    projection = next->get();
    if (projection->aggregate || projection->ExtendsRows() || projection->single_row || projection->row_limit ||
        projection->distinct != BoundPlan::Distinct::None ||
        std::ranges::any_of(projection->values, [](const auto& e) {
          return !SafeGroupProjection(*e);
        })) return {};
    if (!projection->predicates.empty()) {
      if (projection->predicates.size() != 1) return {};
      const auto& pred = *projection->predicates.front();
      if (pred.op != Op::Less && pred.op != Op::LessEqual) return {};
      const bool swapped = pred.left->op == Op::Literal;
      const auto& col = swapped ? *pred.right : *pred.left;
      const auto& lit = swapped ? *pred.left : *pred.right;
      if (lit.op != Op::Literal || lit.type != Type::Int64 ||
          col.op != Op::Column || col.column < group.keys.size()) return {};
      const size_t index = col.column - group.keys.size();
      const auto op = BaseAggregateOp(group.values[index]->op);
      if (op != Op::Count && op != Op::CountRows) return {};
      if (index >= UINT32_MAX) return {};
      having = GroupTopK::CountFilter{lit.value, static_cast<uint32_t>(index), swapped, pred.op == Op::LessEqual};
    }
    ++next;
  }
  if (next == end || (*next)->order.empty()) return {};
  const bool keep_ties = (*next)->order.size() > 1;
  const auto& key = (*next)->order.front();
  if (++next == end) return {};
  const auto rows = (*next)->row_limit.value_or(0);
  const auto offset = (*next)->row_offset;
  if (!rows || rows > GroupTopK::max_rows || offset > GroupTopK::max_rows - rows) return {};
  auto column = key.column;
  if (projection) {
    const auto& expr = *projection->values[column];
    if (expr.op != Op::Column) return {};
    column = expr.column;
  }
  if (column > UINT32_MAX ||
      std::ranges::any_of(group.schema.fields, [](const auto& f) { return f.type.is_nested(); })) return {};
  return GroupTopK{static_cast<uint32_t>(column), static_cast<uint16_t>(rows + offset),
                   key.descending, key.nulls_first, keep_ties, having};
}

// A limit that follows a grouping directly, or after projections of its
// groups, takes groups in no particular order. A second grouping can stand
// between them, as in COUNT(DISTINCT). If its keys lead the keys of the first,
// each of its groups needs only the first one's groups with the same leading keys.
std::optional<GroupPage> BindGroupPage(const BoundPlan& input, auto next, auto end) {
  if (input.keys.empty() || next == end) return {};
  // A dropped row must not hide an error. A sum of wide decimals can pass 38
  // digits, which 2^64 values of at most 18 digits cannot, nor a total of
  // integers in 128 bits. A sum of integers can leave 64 bits, too. But nobody
  // asks for the total of a group that is left out, and to read all rows for it
  // would make these queries many times slower.
  const auto short_decimals = [](const BoundExpr& value) { return value.left->type.id() != TypeId::Decimal128 || value.left->type.precision() <= 18; };
  // A second grouping can add up the sums of the first.
  const auto adds_short_decimals = [&](const BoundPlan& group, const BoundExpr& value) {
    const auto& part = *value.left;
    if (&group == &input || part.op != Op::Column || part.column < input.keys.size()) return false;
    const auto& sum = *input.values[part.column - input.keys.size()];
    return sum.op == Op::Sum && short_decimals(sum);
  };
  const auto can_skip = [&](const BoundPlan& group) {
    return std::ranges::all_of(group.keys, [](const auto& key) {
      return !key->type.is_nested() && GroupChoice::CanSkip(*key);
    }) && std::ranges::all_of(group.values, [&](const auto& value) {
      return !value->left || (GroupChoice::CanSkip(*value->left) && (short_decimals(*value) || value->exact_sum || adds_short_decimals(group, *value)));
    });
  };
  auto keys = input.keys.size();
  bool complete = input.values.empty();
  if (const auto& group = **next; group.aggregate) {
    if (group.keys.empty() || group.keys.size() > keys || !group.predicates.empty()) return {};
    for (size_t c = 0; c < group.keys.size(); ++c)
      if (group.keys[c]->op != Op::Column || group.keys[c]->column != c) return {};
    if (!can_skip(group)) return {};
    complete = complete && group.keys.size() == keys;
    keys = group.keys.size();
    if (++next == end) return {};
  }
  const auto streams = [](const BoundPlan& stage) {
    return !stage.aggregate && !stage.ExtendsRows() && !stage.single_row && stage.order.empty() && stage.predicates.empty() &&
           stage.distinct == BoundPlan::Distinct::None;
  };
  while (streams(**next) && !(*next)->row_limit) {
    // Nor must a dropped group.
    if (!std::ranges::all_of((*next)->values, [](const auto& e) { return GroupChoice::CanSkip(*e); }) || ++next == end)
      return {};
  }
  if (!streams(**next) || !(*next)->row_limit) return {};
  const auto rows = *(*next)->row_limit, offset = (*next)->row_offset;
  if (!rows || offset > UINT64_MAX - rows) return {};
  // Without aggregates the rows left over are not read at all, so their errors
  // are not reported either, as with any limit that stops its input.
  if (!complete && (!can_skip(input) || rows + offset > GroupChoice::kMaxGroups)) return {};
  return GroupPage{rows + offset, static_cast<uint32_t>(keys), complete};
}

// Computes a select list after a limit right above it, and so for the rows that are left. An error in another
// row is not reported, as with any limit that stops its input. `plans` go from the consumer to the source.
void LimitBeforeSelect(std::vector<std::shared_ptr<const BoundPlan>>& plans, const Schema& source) {
  const auto is_column = [](const auto& value) { return value->op == Op::Column; };
  // A file can give the length of a text without the text.
  const auto is_length = [&](const auto& value) { return value->op == Op::ByteLength && is_column(value->left); };
  const auto computed = [&](const auto& value) {
    return !is_column(value) && !is_length(value) && value->op != Op::Literal && value->op != Op::TypedNull;
  };
  const auto plain = [](const BoundPlan& plan) {
    return !plan.aggregate && !plan.ExtendsRows() && !plan.single_row && plan.order.empty() && !plan.emit_row_position &&
           plan.distinct == BoundPlan::Distinct::None;
  };
  for (size_t i = 0; i + 1 < plans.size();) {
    const auto limit = plans[i], select = plans[i + 1];
    if (!limit->row_limit || !plain(*limit) || !limit->predicates.empty() || !std::ranges::all_of(limit->values, is_column) ||
        !plain(*select) || select->row_limit || std::ranges::none_of(select->values, computed) ||
        // A filter computes the rows that pass without a copy of their columns. That is worth a batch of rows
        // too many, if none of them can fail or overflow.
        (!select->predicates.empty() && !limit->row_offset && *limit->row_limit >= 32768 &&
         std::ranges::all_of(select->values, [](const auto& value) { return SafeGroupProjection(*value) && !MayOverflow(*value); }))) {
      ++i;
      continue;
    }
    // What the limit takes is the output of the stage before, or with a filter or at the source, which reads no
    // more than it must, the columns and lengths that the select list needs.
    const bool first = i + 2 == plans.size();
    const auto& input = first ? source : plans[i + 2]->schema;
    const bool direct = !first && select->predicates.empty() && !input.fields.empty();
    BoundPlan rows{{{}, input.metadata}, {}, select->predicates};
    rows.upstream = select->upstream;
    const auto add = [&](const Field& field, std::shared_ptr<const BoundExpr> value) {
      rows.schema.fields.push_back(field);
      rows.values.push_back(std::move(value));
      return rows.values.size() - 1;
    };
    std::vector<size_t> slots(input.fields.size(), SIZE_MAX), lengths(select->values.size(), SIZE_MAX);
    for (size_t v = 0; v < select->values.size(); ++v) {
      const auto& value = select->values[v];
      if (!direct && is_length(value)) lengths[v] = add(select->schema.fields[v], value);
      else VisitColumnRefs(*value, [&](size_t c) { slots[c] = 0; });
    }
    for (size_t c = 0; c < slots.size(); ++c) {
      if (!direct && slots[c] == SIZE_MAX) continue;
      const auto& field = input.fields[c];
      slots[c] = add(field, std::make_shared<BoundExpr>(BoundExpr{Op::Column, field.type, field.nullable, c}));
    }
    // Constants need no column, but the limit has to count rows.
    if (rows.values.empty())
      add({"", Type::Boolean, false, {}}, std::make_shared<BoundExpr>(BoundExpr{Op::Literal, Type::Boolean, false}));
    auto page = rows;
    page.predicates.clear();
    if (!direct) {
      page.upstream = std::make_shared<BoundPlan>(std::move(rows));
      for (size_t c = 0; c < page.values.size(); ++c) {
        const auto& field = page.schema.fields[c];
        page.values[c] = std::make_shared<BoundExpr>(BoundExpr{Op::Column, field.type, field.nullable, c});
      }
    }
    page.row_limit = limit->row_limit;
    page.row_offset = limit->row_offset;
    BoundPlan top{limit->schema};
    for (const auto& value : limit->values) {
      const auto v = value->column;
      const auto& field = select->schema.fields[v];
      top.values.push_back(lengths[v] == SIZE_MAX ? RemapColumns(select->values[v], [&](size_t c) { return slots[c]; }) :
                           std::make_shared<BoundExpr>(BoundExpr{Op::Column, field.type, field.nullable, lengths[v]}));
    }
    top.upstream = std::make_shared<BoundPlan>(std::move(page));
    plans[i] = std::make_shared<BoundPlan>(std::move(top));
    plans[i + 1] = plans[i]->upstream;
    if (!direct) plans.insert(plans.begin() + i + 2, plans[i + 1]->upstream);
    if (i) --i;  // Another limit can follow.
  }
}

// Computes a select list after the ORDER BY with a LIMIT that is above it, and so for the rows that are left. An error in
// another row is not reported. The sort then carries the columns that the list reads, which costs next to nothing as long as
// they stay where they are. `plans` go from the consumer to the source, and `at` is the place of the LIMIT.
void TopKBeforeSelect(std::vector<std::shared_ptr<const BoundPlan>>& plans, const Input& source, size_t at) {
  const auto limit = plans[at], sort = plans[at + 1], select = plans[at + 2];
  const auto plain = [](const BoundPlan& plan) {
    return !plan.aggregate && !plan.ExtendsRows() && !plan.single_row && !plan.emit_row_position && plan.distinct == BoundPlan::Distinct::None;
  };
  if (!limit->row_limit || !plain(*limit) || !limit->order.empty() || !limit->predicates.empty() || !IsPassThroughValues(*limit, sort->schema) ||
      sort->order.empty() || sort->row_limit || !plain(*sort) || !sort->predicates.empty() || !IsPassThroughValues(*sort, select->schema) ||
      !plain(*select) || !select->order.empty() || select->row_limit) return;
  const bool first = at + 3 == plans.size();
  const auto& input = (first ? source.schema : plans[at + 3]->schema).fields;
  const bool few = *limit->row_limit + limit->row_offset <= kLateTopKMaxRows;
  const bool in_memory = first && (source.table || (source.scan && source.scan->IsInMemory()));
  // What the sort carries in any case, and what costs it little: it only refers to the rows of a table in memory. A filter copies them, but
  // not the texts of a dictionary.
  std::vector<bool> carried(input.size()), moves(select->values.size());
  for (size_t c = 0; in_memory && few && c < input.size(); ++c)
    carried[c] = select->predicates.empty() || (source.scan && source.scan->ComesAsNumbers(c));
  for (const auto& value : select->values) if (value->op == Op::Column) carried[value->column] = true;
  for (size_t v = 0; v < moves.size(); ++v) {
    const auto& value = *select->values[v];
    if (value.op == Op::Column || value.op == Op::Literal || value.op == Op::TypedNull ||
        std::ranges::any_of(sort->order, [&](const auto& key) { return key.column == v; })) continue;
    // A text or a list can be far larger than what is computed from it. And a scan gets the columns of many winners later,
    // from many places of the file.
    bool wide = first && source.scan && !in_memory && !few;
    VisitColumnRefs(value, [&](size_t c) { wide = wide || (!carried[c] && (input[c].type.has_byte_offsets() || input[c].type.is_nested())); });
    moves[v] = !wide || CanFailOnAnyRow(value);
  }
  if (std::ranges::none_of(moves, std::identity{})) return;

  const auto column = [](const Field& field, size_t c) { return std::make_shared<const BoundExpr>(BoundExpr{Op::Column, field.type, field.nullable, c}); };
  BoundPlan below{{{}, select->schema.metadata}, {}, select->predicates};
  below.upstream = select->upstream;
  const auto add = [&](Field field, std::shared_ptr<const BoundExpr> value) {
    below.schema.fields.push_back(std::move(field));
    below.values.push_back(std::move(value));
    return below.values.size() - 1;
  };
  std::vector<std::shared_ptr<const BoundExpr>> list(moves.size()), inputs(input.size());
  std::vector<size_t> kept(moves.size());
  for (size_t v = 0; v < moves.size(); ++v) {
    if (moves[v]) continue;
    const auto& value = select->values[v];
    kept[v] = add(select->schema.fields[v], value);
    list[v] = column(select->schema.fields[v], kept[v]);
    if (value->op == Op::Column && !inputs[value->column]) inputs[value->column] = column(input[value->column], kept[v]);
  }
  for (size_t v = 0; v < moves.size(); ++v) {
    if (!moves[v]) continue;
    VisitColumnRefs(*select->values[v], [&](size_t c) {
      if (inputs[c]) return;
      const auto& field = input[c];
      // No user can write such a name.
      inputs[c] = column(field, add({std::string("\0read", 5) + std::to_string(c), field.type, field.nullable, {}}, column(field, c)));
    });
    ExprCopies copies;
    list[v] = ReplaceColumns(select->values[v], inputs, false, copies);
  }
  // Without any column there is nothing to sort or count.
  auto sorted = std::make_shared<BoundPlan>(BoundPlan{below.schema});
  for (size_t c = 0; c < below.values.size(); ++c) sorted->values.push_back(column(below.schema.fields[c], c));
  auto page = std::make_shared<BoundPlan>(*sorted);
  for (auto key : sort->order) {
    key.column = kept[key.column];
    sorted->order.push_back(key);
  }
  page->row_limit = limit->row_limit;
  page->row_offset = limit->row_offset;
  sorted->upstream = std::make_shared<BoundPlan>(std::move(below));
  page->upstream = sorted;
  plans[at + 2] = sorted->upstream;
  plans[at + 1] = sorted;
  plans[at] = page;
  // A select that follows anyway, as after an ORDER BY that nobody sees, computes the list. Otherwise there is one more. That
  // is also so if the select leaves out a value that can fail: its error counts for a row that is left.
  const auto leaves_out = [&](size_t v) {
    return moves[v] && CanFailOnAnyRow(*select->values[v]) && std::ranges::none_of(plans[at - 1]->values, [&](const auto& value) { return value->column == v; });
  };
  if (at && plain(*plans[at - 1]) && plans[at - 1]->order.empty() && !plans[at - 1]->row_limit && plans[at - 1]->predicates.empty() &&
      std::ranges::all_of(plans[at - 1]->values, [](const auto& value) { return value->op == Op::Column; }) &&
      std::ranges::none_of(std::views::iota(size_t{0}, moves.size()), leaves_out)) {
    auto top = std::make_shared<BoundPlan>(*plans[at - 1]);
    for (auto& value : top->values) value = list[value->column];
    plans[at - 1] = top;
  } else {
    auto top = std::make_shared<BoundPlan>(BoundPlan{limit->schema});
    top->values = std::move(list);
    plans.insert(plans.begin() + static_cast<std::ptrdiff_t>(at), top);
    ++at;
  }
  for (size_t p = at; p-- > 0;) {
    auto above = std::make_shared<BoundPlan>(*plans[p]);
    above->upstream = plans[p + 1];
    plans[p] = above;
  }
}

// The least value of something that rises with a column is that of the column's least value. So `min(day::DATE)` can take the
// extremes of a file from its statistics, and compute the rest once. Only without keys: a sort of the groups looks for their
// best rows in the values of the grouping itself. `plans` go from the consumer to the source.
void ExtremesBeforeSelect(std::vector<std::shared_ptr<const BoundPlan>>& plans, const Schema& source, size_t at) {
  const auto& plan = *plans[at];
  if (!plan.aggregate || !plan.keys.empty() || plan.row_limit || plan.single_row || !plan.order.empty()) return;
  const auto& input = at + 1 == plans.size() ? source : plans[at + 1]->schema;
  const auto column = [](const Field& field, size_t c) { return std::make_shared<const BoundExpr>(BoundExpr{Op::Column, field.type, field.nullable, c}); };
  auto extremes = std::make_shared<BoundPlan>(plan);
  auto select = std::make_shared<BoundPlan>(BoundPlan{plan.schema});
  bool found = false;
  for (size_t v = 0; v < plan.values.size(); ++v) {
    const auto& value = plan.values[v];
    const bool extreme = (value->op == Op::Min || value->op == Op::Max) && value->left->op != Op::Column;
    const int direction = extreme ? Direction(*value->left) : 0;
    auto& field = extremes->schema.fields[v];
    if (!direction) {
      select->values.push_back(column(field, v));
      continue;
    }
    found = true;
    size_t read = 0;
    VisitColumnRefs(*value->left, [&](size_t c) { read = c; });
    auto of_column = std::make_shared<BoundExpr>(*value);
    if (direction < 0) of_column->op = value->op == Op::Min ? Op::Max : Op::Min;
    of_column->left = column(input.fields[read], read);
    of_column->type = field.type = input.fields[read].type;
    extremes->values[v] = std::move(of_column);
    std::vector<std::shared_ptr<const BoundExpr>> columns(input.fields.size());
    columns[read] = column(field, v);
    ExprCopies copies;
    select->values.push_back(ReplaceColumns(value->left, columns, field.nullable, copies));
  }
  if (!found) return;
  select->upstream = extremes;
  plans[at] = extremes;
  plans.insert(plans.begin() + static_cast<std::ptrdiff_t>(at), select);
  for (size_t p = at; p-- > 0;) {
    auto above = std::make_shared<BoundPlan>(*plans[p]);
    above->upstream = plans[p + 1];
    plans[p] = above;
  }
}

void SplitDistinctCounts(std::vector<std::shared_ptr<const BoundPlan>>& plans, const Input& input, const StageChoices& choices) {
  for (size_t at = plans.size(); at-- > 0;) {
    const auto stage = plans[at];
    if (!AlwaysInTwoSteps(*stage) && !choices.InTwoSteps(*stage)) continue;
    const auto steps = DistinctInTwoSteps(*stage, input);
    if (steps.empty()) continue;
    if (at && AlwaysInTwoSteps(*stage)) plans[at - 1] = ReadingEachOnce(plans[at - 1], *stage);
    plans.erase(plans.begin() + static_cast<std::ptrdiff_t>(at));
    plans.insert(plans.begin() + static_cast<std::ptrdiff_t>(at), steps.begin(), steps.end());
    for (size_t p = at; p-- > 0;) {
      auto above = std::make_shared<BoundPlan>(*plans[p]);
      above->upstream = plans[p + 1];
      plans[p] = above;
    }
  }
}

// Whether a stage hands on some of its input rows as they are, with other columns perhaps. A call of the application
// computes such a column. An unnest makes several rows of one, in the order of the elements.
bool KeepsRows(const BoundPlan& plan) {
  return !plan.aggregate && (!plan.ExtendsRows() || plan.call || plan.unnest) && !plan.single_row && plan.order.empty() &&
         plan.distinct == BoundPlan::Distinct::None;
}

struct ConsumerTextMasks {
  // Columns the consumer can read as dictionary-encoded text. Codes may be
  // build-row or entry numbers, so equal texts can have different codes and
  // must never be compared in place of the texts.
  uint64_t coded = 0;
  // Columns whose texts the consumer only checks for NULL (or does not read).
  uint64_t counted = 0;
  // See OutputState::gathers_text.
  uint64_t gathered = 0;
};

// Which text columns of `input_schema` (within the first `limit` columns)
// `consumer` can read as dictionary codes or as NULL-only placeholders.
ConsumerTextMasks ConsumerTextUsage(const Schema& input_schema, const BoundPlan& consumer, size_t limit = 64) {
  const bool safe_consumer = consumer.aggregate && consumer.predicates.empty() && consumer.order.empty() &&
      consumer.distinct == BoundPlan::Distinct::None && !consumer.host_groups &&
      !DistinctState::HasDistinct(consumer) &&
      std::ranges::none_of(consumer.values, [](const auto& v) { return v->op == Op::Collect; });
  if (!safe_consumer) return {};
  const size_t ncols = std::min<size_t>({64, limit, input_schema.fields.size()});
  uint64_t mask = 0;
  for (size_t c = 0; c < ncols; ++c)
    if (input_schema.fields[c].type.has_byte_offsets()) mask |= uint64_t{1} << c;
  if (!mask) return {};
  uint64_t unsafe = 0, keys = 0;
  const auto mark = [](uint64_t& columns, const BoundExpr& e) {
    VisitColumnRefs(e, [&](size_t col) { if (col < 64) columns |= uint64_t{1} << col; });
  };
  for (const auto& k : consumer.keys) mark(k->op == Op::Column ? keys : unsafe, *k);
  for (const auto& v : consumer.values) {
    if (v->op == Op::Count && v->left && v->left->op == Op::Column) continue;
    mark(unsafe, *v);
  }
  return {mask & keys & ~unsafe, mask & ~keys & ~unsafe};
}

// For OutputState::gathers_text: a sort compares its keys in both forms, and all of its rows leave it through one function, which takes
// both, too.
std::vector<bool> TextsToGather(const Schema& input_schema, const BoundPlan& consumer) {
  if (consumer.order.empty() || consumer.aggregate || consumer.ExtendsRows() || consumer.single_row || !consumer.predicates.empty() ||
      consumer.distinct != BoundPlan::Distinct::None || !IsPassThroughValues(consumer, input_schema)) return {};
  std::vector<bool> texts;
  for (const auto& field : input_schema.fields) texts.push_back(field.type.has_byte_offsets());
  if (std::ranges::find(texts, true) == texts.end()) texts.clear();
  return texts;
}

ConsumerTextMasks TextMasks(const OutputState& output) {
  return {output.accepts_coded_text, output.counted_text, ColumnMask(output.gathers_text)};
}

// The same for the input columns that a step hands on as they are: output column i is input column sources[i], if the input has that.
// What the step behind it does with them, `next`, counts then. A column that the step reads itself is not among them.
ConsumerTextMasks PassedTexts(const Schema& input_schema, std::span<const size_t> sources, uint64_t read, const ConsumerTextMasks& next) {
  ConsumerTextMasks passed{~uint64_t{0}, ~uint64_t{0}, ~uint64_t{0}};
  uint64_t texts = 0;
  for (size_t out = 0; out < sources.size(); ++out) {
    if (sources[out] >= std::min<size_t>(64, input_schema.fields.size()) || !input_schema.fields[sources[out]].type.has_byte_offsets()) continue;
    const auto source = uint64_t{1} << sources[out], bit = out < 64 ? uint64_t{1} << out : 0;
    texts |= source;
    if (!(next.coded & bit)) passed.coded &= ~source;
    if (!(next.counted & bit)) passed.counted &= ~source;
    if (!((next.coded | next.gathered) & bit)) passed.gathered &= ~source;
  }
  return {passed.coded & texts & ~read, passed.counted & texts & ~read, passed.gathered & texts & ~read};
}

void MarkColumns(uint64_t& columns, const BoundExpr& expr) {
  VisitColumnRefs(expr, [&](size_t column) { if (column < 64) columns |= uint64_t{1} << column; });
}

// For the left side of a join, whatever the step behind the join takes. It looks at the texts of its condition. A single key has a way of
// its own for numbers, which wants none of a dictionary that is too large.
std::vector<bool> TextsToGather(const JoinPlan& join) {
  if (join.asof || join.type == JoinType::RightSemi || join.type == JoinType::RightAnti) return {};
  std::vector<bool> texts;
  for (const auto& field : join.left.plan->schema.fields) texts.push_back(field.type.has_byte_offsets());
  if (join.left_keys.size() == 1) texts[join.left_keys.front()] = false;
  if (join.filter)
    for (const auto& predicate : join.filter->predicates)
      VisitColumnRefs(*predicate, [&](size_t column) { if (column < texts.size()) texts[column] = false; });
  if (std::ranges::find(texts, true) == texts.end()) texts.clear();
  return texts;
}

// Whether all texts that a join takes from its left side as numbers go on as numbers.
bool HandsOnNumbers(const JoinPlan& join, const OutputState& output) {
  const auto taken = output.accepts_coded_text | ColumnMask(output.gathers_text);
  const auto& left = join.left.plan->schema.fields;
  for (size_t out = 0; out < join.schema.fields.size(); ++out) {
    const auto source = join.output_columns.empty() ? out : join.output_columns[out];
    if (source < left.size() && left[source].type.has_byte_offsets() && (out >= 64 || !(taken >> out & 1))) return false;
  }
  return true;
}

// For the left side of a join.
ConsumerTextMasks PassedTexts(const JoinPlan& join, const OutputState& output) {
  if (join.asof || join.type == JoinType::RightSemi || join.type == JoinType::RightAnti) return {};
  auto sources = join.output_columns;
  if (sources.empty()) for (size_t c = 0; c < join.schema.fields.size(); ++c) sources.push_back(c);
  uint64_t read = 0;
  for (const auto key : join.left_keys) if (key < 64) read |= uint64_t{1} << key;
  if (join.filter) for (const auto& predicate : join.filter->predicates) MarkColumns(read, *predicate);
  return PassedTexts(join.left.plan->schema, sources, read, TextMasks(output));
}

// For a projection, as there is one between two outer joins, or between a join and a sort.
ConsumerTextMasks PassedTexts(const Schema& input_schema, const BoundPlan& plan, const ConsumerTextMasks& next) {
  if (!KeepsRows(plan) || plan.ExtendsRows() || !plan.predicates.empty() || plan.row_limit || plan.emit_row_position) return {};
  std::vector<size_t> sources;
  uint64_t read = 0;
  for (const auto& value : plan.values) {
    sources.push_back(value->op == Op::Column ? value->column : SIZE_MAX);
    if (value->op != Op::Column) MarkColumns(read, *value);
  }
  return PassedTexts(input_schema, sources, read, next);
}

// The last step of a stored table writes the texts out itself, if it makes each row of one row of its input: see StoreTexts.
void TakeStoredNumbers(const BoundPlan& last, OutputState& output) {
  if (!output.stored) return;
  output.accepts_coded_text = 0;
  if (!KeepsRows(last) || last.ExtendsRows() || last.window) return;
  for (size_t out = 0; out < std::min<size_t>(64, last.values.size()); ++out)
    if (last.values[out]->op == Op::Column && last.values[out]->type.has_byte_offsets()) output.accepts_coded_text |= uint64_t{1} << out;
}

void AppendStages(std::vector<Stage>& stages, std::shared_ptr<Input> input,
    std::shared_ptr<const BoundPlan> plan, std::shared_ptr<OutputState> output,
    bool collect, std::size_t contexts, uint64_t limit, std::shared_ptr<JoinFilters> filters = {},
    const StageChoices& choices = {}, WaitingConditions waiting = {}) {
  CheckStack();
  std::vector<std::shared_ptr<const BoundPlan>> plans;
  for (auto stage = plan; stage; stage = stage->upstream) plans.push_back(stage);
  LimitBeforeSelect(plans, input->schema);
  for (size_t at = 0; at + 2 < plans.size(); ++at) TopKBeforeSelect(plans, *input, at);
  for (size_t at = plans.size(); at-- > 0;) ExtremesBeforeSelect(plans, input->schema, at);
  SplitDistinctCounts(plans, *input, choices);
  plan = plans.front();
  TakeStoredNumbers(*plan, *output);
  // On the rows of the input. A join has more to say about the last stage.
  waiting = BelowStages(std::span(plans).first(plans.size() - (input->join != nullptr)), std::move(waiting));
  // Work from the consumer toward its source. Sort is stable for tied keys,
  // and limit and window operations can observe input order. A call keeps it. An
  // unnest keeps it if its consumer asks for it.
  bool ordered = output->ordered_output;
  bool takes_first = false;  // Of rows that tie, the one that comes first from the input counts.
  // A limit stops its input early, unless a step in between needs all rows first.
  auto stops = output->may_stop;
  std::vector<bool> stage_order, stage_can_wait;
  std::vector<uint8_t> stage_stops;
  bool can_wait = collect || !output->internal_sink || output->can_wait;
  // Only the rows of a scan, a table or a stream have places that mean something, and those of a join that keeps an order.
  // Others come in any order. What several parts of the query share is kept in the order of its own input.
  const bool has_places = input->scan || input->table || input->HasSource() || input->shared || (input->join && input->join->KeepsLeftOrder());
  for (size_t p = 0; p < plans.size(); ++p) {
    const auto& stage = plans[p];
    stage_order.push_back(ordered);
    stage_can_wait.push_back(can_wait);
    can_wait = can_wait && KeepsRows(*stage) && !stage->window && !stage->call && !stage->row_limit;
    stage_stops.push_back(stops);
    // So does a window, for example with the number of all rows. If it has keys, the sort below it needs them anyway.
    const auto& below = p + 1 < plans.size() ? plans[p + 1]->schema : input->schema;
    if (stage->aggregate || stage->host_groups || stage->single_row || !stage->order.empty() ||
        (stage->window && !RunsOnRanges(below, *stage->window, false)))
      stops = 0;
    else if (stage->row_limit) stops |= OutputState::kLimit;
    if (stage->aggregate || stage->host_groups) {
      takes_first = KeepsRowByPlace(*stage) &&
                    std::all_of(plans.begin() + p + 1, plans.end(), [](const auto& below) { return KeepsRows(*below); });
      ordered = has_places && takes_first;
    }
    if (stage->row_limit || stage->single_row || stage->window || stage->call || !stage->order.empty()) ordered = true;
  }
  const auto begin = stages.size();
  if (input->set_op && input->set_op->kind != SetKind::UnionAll) {
    auto counts = CountSetInputs(*input->set_op, input->schema);
    auto groups = Channel(output->profiler), rows = Channel(output->profiler);
    groups->set_counts = true;
    AppendStages(stages, counts.input, counts.plan, groups, false, contexts, limit, {}, choices);
    if (output->profiler) {
      rows->op = output->profiler->Operator(input->set_op->kind == SetKind::Except || input->set_op->kind == SetKind::ExceptAll ? "Except" : "Intersect");
      Connect(groups->op, rows->op);
    }
    stages.push_back({Timed(rows->op, EmitSetRows(input->set_op->kind, input->schema, groups, rows)), rows, begin});
    input = std::make_shared<Input>(input->schema, rows);
  } else if (input->set_op) {
    std::vector<JoinChild> leaves;
    UnionLeaves(input->set_op->left, leaves);
    UnionLeaves(input->set_op->right, leaves);
    // Count rows after a fused filter/project and before opening the next
    // branch. Other workers may still be delivering the prefix to Limit.
    std::optional<uint64_t> quota;
    std::shared_ptr<const BoundPlan> projection;
    const auto& first_plan = *plans.back();
    if (plans.size() > 1 && plans[plans.size() - 2]->row_limit && !first_plan.aggregate &&
        !first_plan.ExtendsRows() && !first_plan.single_row && first_plan.order.empty() && !first_plan.row_limit) {
      const auto& page = *plans[plans.size() - 2];
      const auto rows = *page.row_limit;
      if (!rows) quota = 0;
      else if (page.row_offset <= UINT64_MAX - rows) quota = rows + page.row_offset;
      if (!IsIdentityProjection(first_plan, input->schema)) projection = plans.back();
      plans.pop_back();
    }
    // A limit further up stops the query after the first rows, and nobody reads more than these. A query with little memory
    // for each context needs all of it to get by.
    const bool at_once = contexts > 1 && leaves.size() > 1 && !ordered && !takes_first && !(stops & OutputState::kLimit) &&
        !projection && !quota && HasPlenty(contexts, limit);
    // One after the other, but each in any order.
    const bool any_order = contexts > 1 && !at_once && !ordered && !takes_first && !(stops & OutputState::kLimit) && !projection && !quota;
    // Nothing between the union and the result leaves out rows or makes others of them.
    const bool rows_stay = (collect || output->rows_stay) && plans.size() == 1 && !projection && !quota && IsColumnProjection(*plans.back());
    std::vector<UnionBranch> branches;
    branches.reserve(leaves.size());
    std::vector<OpenBranches::Part> parts;
    parts.reserve(at_once ? leaves.size() : 0);
    const auto counts = at_once ? std::make_shared<ReaderCounts>() : nullptr;
    for (const auto& leaf : leaves) {
      auto& branch = branches.emplace_back(output->profiler);
      const auto first = stages.size();
      auto child = projection ? Channel(output->profiler) : branch.channel;
      child->may_stop = stops | (quota ? OutputState::kLimit : 0);
      child->rows_stay = rows_stay;
      child->can_wait = can_wait;
      if (any_order) child->ordered_output = false;
      if (at_once) {
        child->ordered_output = false;
        child->accepts_gathered = plans.back()->aggregate || plans.back()->host_groups;
        child->max_buffered = std::min<size_t>(contexts, 32);
        child->max_buffered_rows = std::min<size_t>(contexts, 8) * 32768;
      }
      const bool alone = !OnlyReads(leaf);
      auto joined = std::make_shared<std::atomic<size_t>>(0);
      const auto seats = at_once && !alone ? Seats(*leaf.input, contexts) : contexts;
      // All branches wait for what the first one waits for.
      AppendStages(stages, leaf.input, leaf.plan, child, false, contexts, limit, {}, choices, waiting);
      if (projection) {
        auto rows = std::make_shared<Input>(leaf.plan->schema, child);
        auto prepared = MakeStagePipeline(rows, projection, branch.channel, false, contexts, limit, false);
        stages.push_back({std::move(prepared.invoke), branch.channel, first});
      }
      for (auto j = first; j < stages.size(); ++j) {
        auto& stage = stages[j];
        if (stage.branches.empty()) {
          stage.branch_offset = branch.work->invocations.size();
          branch.work->invocations.push_back(std::move(stage.invoke));
          stage.invoke = {};
        }
        stage.branches.push_back(branch.work);
        stage.build_gates.push_back(branch.open);
        if (at_once && !alone) {
          stage.output->joined = joined;
          stage.output->reader_counts = counts;
          counts->queues.push_back(&stage.output->has_batch);
          if (j > first) stage.uses.push_back(counts);
        }
      }
      if (at_once) parts.push_back({branch, alone, seats, std::move(joined), first, stages.size()});
    }
    if (!at_once) *branches.front().open = true;
    const auto& schema = projection ? projection->schema : input->schema;
    auto channel = Channel(output->profiler);
    if (output->profiler) {
      channel->op = output->profiler->Operator("UnionAll");
      for (const auto& branch : branches) Connect(branch.channel->op, channel->op);
    }
    if (at_once) {
      branches.clear();
      for (auto& part : parts) part.branch.channel->consumer = stages.size();
      channel->ordered_output = false;
      channel->reader_counts = counts;
      counts->queues.push_back(&channel->has_batch);
      auto open = std::make_shared<OpenBranches>(std::move(parts), schema, channel, counts, contexts);
      stages.push_back({Timed(channel->op, [open](QueryState& query, size_t) { return open->Invoke(query); }), channel, begin});
      stages.back().parts = std::move(open);
    } else {
      for (auto& branch : branches) branch.channel->union_above = stages.size();
      if (any_order) channel->ordered_output = false;
      stages.push_back({Timed(channel->op, Concatenate(std::move(branches), schema, channel, quota)), channel, begin});
    }
    input = std::make_shared<Input>(schema, channel);
  } else if (input->iterate) {
    const auto iterate = StartRecursion(*input->iterate);
    // No round has to run for rows that a LIMIT right above does not need.
    std::optional<uint64_t> quota;
    if (plans.size() > 1 && plans[plans.size() - 2]->row_limit && IsProjection(*plans.back())) {
      const auto& page = *plans[plans.size() - 2];
      if (page.row_offset <= UINT64_MAX - *page.row_limit) quota = *page.row_limit + page.row_offset;
    }
    auto seed = Channel(output->profiler), channel = Channel(output->profiler);
    AppendStages(stages, iterate->seed.input, iterate->seed.plan, seed, false, contexts, limit, {}, choices);
    for (const auto& kept : iterate->inputs) {
      kept.result->output->profiler = output->profiler;
      AppendStages(stages, kept.input, kept.plan, kept.result->output, true, contexts, limit, {}, choices);
      stages.back().producer = kept.result;
    }
    if (output->profiler) {
      channel->op = output->profiler->Operator("RecursiveUnion", iterate->distinct ? "distinct" : "all");
      Connect(seed->op, channel->op);
      for (const auto& kept : iterate->inputs) Connect(kept.result->output->op, channel->op);
    }
    seed->consumer = stages.size();
    std::vector<SharedReader> kept;
    for (const auto& part : iterate->inputs) kept.push_back(ReadPart(stages, part.result, channel));
    for (const auto& part : iterate->borrowed) kept.push_back(ReadPart(stages, part, channel));
    auto iteration = std::make_shared<Iteration>(iterate, std::move(seed), std::move(kept), channel, input->schema, contexts,
                                                 limit, quota, choices.spill);
    auto cancel = [weak = std::weak_ptr(iteration)] { if (const auto running = weak.lock()) running->RequestCancel(); };
    stages.push_back({Timed(channel->op, [iteration = std::move(iteration)](QueryState& query, size_t index) {
                        return iteration->Invoke(query, index);
                      }), channel, begin, nullptr, std::move(cancel)});
    input = std::make_shared<Input>(input->schema, channel);
  } else if (auto join = input->join) {
    // Internal identity projections can forward the join's own private batch.
    const bool forward = output->internal_sink && !collect && IsIdentityProjection(*plan, join->schema);
    auto left = Channel(output->profiler), right = Channel(output->profiler), joined = forward ? output : Channel(output->profiler);
    joined->ordered_output = ordered;
    joined->can_wait = left->can_wait = can_wait;
    // Of a limit right above the join, which can have the choice of columns between them.
    const bool chooses = plans.size() > 1 && IsProjection(*plans.back()) && plans.back()->distinct == BoundPlan::Distinct::None;
    joined->wanted_rows = FirstRowsRead(**(plans.end() - (chooses ? 2 : 1)));
    left->ordered_output = ordered;
    joined->may_stop = stops;
    if (!forward && !join->asof && !plans.empty()) {
      const auto& next = *plans.back();
      const auto text_masks = next.aggregate    ? ConsumerTextUsage(join->schema, next)
                            : plans.size() == 1 ? PassedTexts(join->schema, *plan, TextMasks(*output))
                            : PassedTexts(join->schema, next, {0, 0, ColumnMask(TextsToGather(next.schema, *plans[plans.size() - 2]))});
      joined->accepts_coded_text = text_masks.coded;
      joined->counted_text = text_masks.counted;
      for (size_t c = 0; text_masks.gathered && c < 64; ++c) joined->gathers_text.push_back(text_masks.gathered & (uint64_t{1} << c));
      joined->keeps_numbers = next.aggregate || (plans.size() > 1 ? !plans[plans.size() - 2]->order.empty() : output->keeps_numbers);
    }
    // These need all probe rows before their first result.
    left->may_stop = join->type == JoinType::RightSemi || join->type == JoinType::RightAnti ? 0 : stops;
    // Among rows with the same time, the order decides which one an as-of join takes. It keeps all of them until
    // it has the last, so a scan can hand over its batches as they come: they carry their place in the source.
    const auto& rows = *join->right.plan;
    const bool placed = join->asof && join->right.input->scan && !rows.upstream && !rows.aggregate && !rows.ExtendsRows() &&
                        !rows.single_row && !rows.row_limit && rows.order.empty() && rows.distinct == BoundPlan::Distinct::None;
    right->ordered_output = !placed && (ordered || join->asof || KeepsBuildOrder(*join));
    right->can_wait = true;
    right->accepts_gathered = !right->ordered_output && !placed;
    left->accepts_gathered = !ordered;
    if (!join->asof && join->left_keys.size() == 1) {
      const auto key = join->left_keys.front();
      bool filter_uses_key = false;
      if (join->filter) {
        for (const auto& pred : join->filter->predicates)
          VisitColumnRefs(*pred, [&](size_t col) { if (col == key) filter_uses_key = true; });
      }
      if (!filter_uses_key && key < 64 && join->left.plan->schema.fields[key].type.has_byte_offsets())
        left->accepts_coded_text = uint64_t{1} << key;
    }
    const auto passed = PassedTexts(*join, *joined);
    left->accepts_coded_text |= passed.coded;
    left->counted_text |= passed.counted & ~left->accepts_coded_text;
    left->gathers_text = TextsToGather(*join);
    left->keeps_numbers = joined->keeps_numbers && HandsOnNumbers(*join, *joined);
    // Allow multiple batches in flight on internal channels when the budget
    // gives each context headroom. Row caps keep memory bounded for wide full
    // batches while absorbing dozens of small filtered batches without stalling.
    if (contexts > 1 && limit / contexts >= (64U << 20)) {
      left->max_buffered = std::min<size_t>(contexts, 32);
      left->max_buffered_rows = std::min<size_t>(contexts, 8) * 32768;
      right->max_buffered = std::min<size_t>(contexts, 64);
      right->max_buffered_rows = std::min<size_t>(contexts, 8) * 32768;
    }
    auto built = std::make_shared<std::atomic<bool>>(false);
    auto probe_filters = CanFilterProbe(join->type) ? BindRuntimeFilters(join->left, join->left_keys) : nullptr;
    if (probe_filters) probe_filters->downstream = filters;
    left->text_keys = BindTextKeys(*join, output->text_keys);
    // A shared part does not wait for the join.
    const bool pairs = join->left_keys.empty() && !join->asof && !join->left.input->shared && (join->type == JoinType::Cross || join->type == JoinType::Inner);
    const auto only_row = pairs ? std::make_shared<OnlyRow>(built) : nullptr;
    auto left_first = join->asof && !join->left.input->shared ? LeftFirst::Make(*join, limit, contexts) : nullptr;
    auto right_waiting = left_first ? left_first->conditions() : OnRightRows(*join, *plans.back(), waiting);
    if (join->asof) AddRightKeys(*join, right_waiting);
    if (only_row || !waiting.empty()) waiting = BesideRow(*join, *plans.back(), waiting, only_row);
    const auto build_range = !join->asof && !join->left.input->shared ? BuildRange::Make(*join, built) : nullptr;
    if (build_range) build_range->AddTo(waiting);
    AppendStages(stages, join->left.input, join->left.plan, left, false, contexts, limit,
                 probe_filters ? probe_filters : filters, choices, std::move(waiting));
    waiting = {};
    filters.reset();
    // The leftmost input needs all probe-side filters before it opens. Each
    // nested right branch can read and build its index independently. Only a
    // scan there that tests its rows with a value waits for that.
    auto build_input = join->right.input;
    if (contexts > 1 && probe_filters && probe_filters->keys.size() == 1 && join->type == JoinType::Inner &&
        join->left.input->scan && !join->left.plan->predicates.empty() && join->right_keys.size() == 1 &&
        build_input->scan && IsColumnProjection(*join->right.plan)) {
      auto gate = std::make_shared<std::atomic<bool>>(false);
      auto publish = [probe_filters, gate](QueryState& query, int64_t low, int64_t high) {
        auto resource = std::make_shared<BudgetResource>(query.budget());
        probe_filters->keys.front().filter = std::allocate_shared<RuntimeFilter>(
            ResourceAllocator<RuntimeFilter>(resource), low, high, 0, 0, resource.get());
        *gate = true;
        query.Wake();
      };
      const auto build_key = join->right.plan->values[join->right_keys.front()]->column;
      auto observed = build_input->scan->ObserveCoveringRange(build_key, contexts,
          *probe_filters->scan, probe_filters->keys.front().source_column, std::move(publish));
      if (observed) {
        probe_filters->probe_gate = std::move(gate);
        build_input = std::make_shared<Input>(std::move(observed));
      }
    }
    const auto right_begin = stages.size();
    const auto right_filters = left_first ? BindRuntimeFilters(join->right, join->right_keys) : nullptr;
    AppendStages(stages, std::move(build_input), join->right.plan, right, false, contexts, limit, right_filters, choices, std::move(right_waiting));
    if (left_first) {
      bool waits = false;
      if (right_filters) {
        right_filters->trial_rows = FewRows().trial;
        right_filters->worth = 8;
        const auto time = FindProbeKey(join->right, join->asof->right_time);
        left_first->Fill(right_filters, time && time->input->scan == right_filters->scan ? std::optional(time->column) : std::nullopt);
        stages[right_begin].build_gates.push_back(left_first->gate());
      }
      for (const auto& stage : std::span(stages).subspan(right_begin)) {
        waits |= std::ranges::find(stage.build_gates, left_first->gate()) != stage.build_gates.end();
        left_first->ScanReads(stage.waits_for);
      }
      // It is no use to begin with the left rows if neither the join nor a scan on the right wants to know anything of them.
      if (!waits && !left_first->MakesPieces()) left_first = nullptr;
    }
    if (!left_first && !join->left.input->shared)
      stages[begin].build_gates.push_back(probe_filters && probe_filters->probe_gate ? probe_filters->probe_gate : built);
    if (output->profiler) {
      constexpr const char* kinds[] = {
          "inner", "left", "semi", "anti", "cross", "right", "full", "right_semi", "right_anti"};
      joined->op = join->asof && join->asof->aggregates ? output->profiler->Operator("WindowJoin")
                 : join->asof ? output->profiler->Operator("AsofJoin", join->asof->forward ? "forward" : "backward")
                              : output->profiler->Operator("HashJoin", kinds[static_cast<unsigned>(join->type)]);
      Connect(left->op, joined->op);
      Connect(right->op, joined->op);
    }
    left->consumer = right->consumer = stages.size();
    joined->below = {left, right};
    stages.push_back({join->asof && join->asof->aggregates ? MakeWindowJoinPipeline(join, left, right, joined, built, contexts, std::move(left_first))
                      : join->asof ? MakeAsofPipeline(join, left, right, joined, built, contexts, std::move(left_first))
                                   : MakeJoinPipeline(join, left, right, joined, built, contexts, std::move(probe_filters),
                                                      BindSourceBounds(*join), only_row, build_range),
                      joined, begin});
    if (forward) return;
    input = std::make_shared<Input>(join->schema, joined);
  }
  std::shared_ptr<PartitionTotals> totals;  // In front of the sort before a window, until the window has its output.
  for (auto it = plans.rbegin(); it != plans.rend(); ++it) {
    auto stage = *it;
    const auto next = std::next(it);
    if (it == plans.rbegin() && next != plans.rend() && std::next(next) != plans.rend()) {
      const auto limit_it = std::next(next);
      const bool last = *limit_it == plan;
      auto destination = last ? output : Channel(output->profiler);
      if (!last) {
        destination->ordered_output = stage_order[std::distance(limit_it, plans.rend()) - 1];
        destination->may_stop = stage_stops[std::distance(limit_it, plans.rend()) - 1];
      }
      if (TryAppendLateTopK(stages, begin, input, stage, *next, *limit_it,
                            destination, last && collect, contexts, limit, filters, choices.spill)) {
        it = limit_it;
        input = std::make_shared<Input>((*it)->schema, destination);
        continue;
      }
    }
    if (next != plans.rend() && FusesTopK(*stage, **next)) {
      auto top = std::make_shared<BoundPlan>(*stage);
      top->row_limit = *(*next)->row_limit + (*next)->row_offset;
      top->row_offset = (*next)->row_offset;
      stage = std::move(top);
      ++it;
    }
    std::shared_ptr<const BoundPlan> prefix;
    if (contexts > 1 && next != plans.rend() && CanCountPrefixes(*stage, **next)) {
      prefix = *next;
      auto sum = SumPrefixCounts(*prefix);
      if (*next == plan) plan = sum;
      *next = std::move(sum);
    }
    const bool last = *it == plan;
    auto destination = last ? output : Channel(output->profiler);
    if (!last) {
      destination->ordered_output = stage_order[std::distance(it, plans.rend()) - 1];
      destination->can_wait = stage_can_wait[std::distance(it, plans.rend()) - 1];
      destination->may_stop = stage_stops[std::distance(it, plans.rend()) - 1];
      const bool by_place = destination->ordered_output && next != plans.rend() && KeepsRowByPlace(**next);
      destination->accepts_gathered = !by_place && next != plans.rend() && ((*next)->aggregate || (*next)->host_groups);
      if (next != plans.rend() && !prefix) {
        const auto text_masks = *next == plan && output->stored ? PassedTexts(stage->schema, **next, TextMasks(*output))
                                                                : ConsumerTextUsage(stage->schema, **next, stage->keys.size());
        destination->accepts_coded_text = text_masks.coded;
        destination->counted_text = text_masks.counted;
        destination->gathers_text = TextsToGather(stage->schema, **next);
        // A limit can be a step of its own behind the sort.
        const auto limit = std::next(next);
        destination->sorts_all = !destination->gathers_text.empty() && !(*next)->row_limit && (limit == plans.rend() || !FusesTopK(**next, **limit));
        destination->keeps_numbers = !(*next)->order.empty() || (*next)->aggregate;
      }
      // The batches of a scan carry their places, and need not wait for each other.
      if (by_place && input->scan && !stage->row_limit) {
        destination->has_places = true;
        destination->ordered_output = false;
      }
      if (next != plans.rend()) destination->wanted_rows = FirstRowsRead(**next);
      if (next != plans.rend() && !(*next)->order.empty() && (input->scan || input->table) && !stage->aggregate &&
          !stage->ExtendsRows() && !stage->single_row && !stage->row_limit && stage->distinct == BoundPlan::Distinct::None) {
        destination->most_rows = input->table ? input->table->num_rows() : input->scan->EstimatedRows().value_or(0);
        if (!filters && stage->predicates.empty()) destination->all_rows = destination->most_rows;
      }
      if (next != plans.rend() && (*next)->window && !stage->order.empty() && !stage->row_limit)
        destination->totals = WindowTotals::For(stage->schema, *next);
      if (!filters && next != plans.rend() && std::next(next) != plans.rend() && FusesTopK(**next, **std::next(next)))
        destination->cutoff = BindCutoff(*input, *stage, **next);
      // A multi-context scan feeding a sort or top-K directly can deliver
      // batches out of order; each batch carries its source row ordinal so
      // tie-breaking still matches source order without head-of-line blocking.
      if ((contexts > 1 || destination->cutoff) && input->scan && !stage->aggregate && !stage->ExtendsRows() && !stage->single_row &&
          stage->order.empty() && !stage->row_limit && stage->distinct == BoundPlan::Distinct::None &&
          next != plans.rend() && !(*next)->order.empty()) {
        destination->ordered_output = false;
      }
    }
    if (stage->window && totals) totals->SetOutput(destination);
    totals.reset();
    if (input->channel && next != plans.rend() && (totals = PartitionTotals::For(input->schema, *stage, *next, contexts))) {
      auto rows = Channel(output->profiler);
      rows->ordered_output = false;
      rows->most_rows = input->channel->most_rows;
      rows->all_rows = input->channel->all_rows;
      rows->below[0] = input->channel;
      if (output->profiler) {
        rows->op = output->profiler->Operator("PartitionTotals");
        Connect(input->channel->op, rows->op);
      }
      input->channel->consumer = stages.size();
      if (contexts > 1 && limit / contexts >= (64U << 20)) {
        input->channel->max_buffered = std::min<size_t>(contexts, 32);
        input->channel->max_buffered_rows = std::min<size_t>(contexts, 8) * 32768;
      }
      totals->Connect(input->channel, rows);
      stages.push_back({[totals](QueryState& query, size_t index) { return totals->Invoke(query, index); }, rows, begin});
      input = std::make_shared<Input>(input->schema, rows);
    }
    if (input->channel) {
      input->channel->consumer = stages.size();
      if ((stage->window || stage->call) && contexts > 1 && limit / contexts >= (64U << 20)) {
        // Overlap sorted input with window evaluation while Sort retains its index,
        // and have the next rows ready when a call returns.
        input->channel->max_buffered = 2;
        input->channel->max_buffered_rows = 2 * 32768;
      } else if (!stage->window && !stage->call && !stage->single_row &&
                 contexts > 1 && limit / contexts >= (64U << 20)) {
        input->channel->max_buffered = std::min<size_t>(contexts, 32);
        input->channel->max_buffered_rows = std::min<size_t>(contexts, 8) * 32768;
      }
      if (totals) {
        input->channel->max_buffered = 1024;  // At most, see Totals::MostForSort().
        input->channel->max_buffered_rows = 0;
      }
    }
    if ((*it)->row_limit == 0)
      for (auto j = begin; j < stages.size(); ++j) stages[j].output->stopped = true;
    std::optional<SharedReader> reader;
    if (input->shared) reader.emplace(ReadPart(stages, input->shared, destination));
    // One execution-local cursor for each logical use of a one-shot source.
    if (input->HasSource()) input = std::make_shared<Input>(*input);
    GroupOutput groups{prefix, {}};
    if (auto top = prefix ? BindGroupTopK(*prefix, std::next(next), plans.rend()) : std::nullopt) {
      // By the count itself. A condition on it could leave out the best.
      if (top->descending && !top->having && top->column == prefix->keys.size()) groups.pruning = PrefixTopK{*top};
    } else if (auto filter = SumFilter::Bind(*stage, next == plans.rend() ? nullptr : next->get()))
      groups.pruning = *filter;
    else if (auto top = BindGroupTopK(*stage, next, plans.rend()))
      groups.pruning = *top;
    else if (auto page = BindGroupPage(*stage, next, plans.rend()))
      groups.pruning = *page;
    const bool reads = (input->scan || input->table || input->HasSource()) && stage->order.empty();
    auto gates = reads ? waiting.Gates() : decltype(waiting.Gates()){};
    auto waits_for = reads ? waiting.Read() : decltype(waiting.Read()){};
    auto prepared = MakeStagePipeline(input, stage, destination, last && collect,
                                      contexts, limit, false, filters, std::move(groups), std::move(reader),
                                      reads ? std::exchange(waiting, {}) : WaitingConditions{});
    stages.push_back({std::move(prepared.invoke), destination, begin, input->HasSource() ? input : nullptr});
    stages.back().cancel = std::move(prepared.cancel_sources);
    stages.back().build_gates = std::move(gates);
    stages.back().waits_for = std::move(waits_for);
    input = std::make_shared<Input>(prefix ? prefix->schema : (*it)->schema, destination);
  }
}
}  // namespace

std::size_t RunningContext(std::size_t index) { return running_context == SIZE_MAX ? index : running_context; }
bool RunsAStep() { return running_context != SIZE_MAX; }
void OweWake() { owes_wake = true; }
bool TakeOwedWake() { return std::exchange(owes_wake, false); }

PreparedPipeline MakePipeline(std::shared_ptr<Input> input, std::shared_ptr<const BoundPlan> plan,
    std::shared_ptr<OutputState> output, bool collect, std::size_t contexts, uint64_t limit,
    std::span<const SharedProducer> producers, const StageChoices& choices, bool round) {
  TakeStoredNumbers(*plan, *output);
  if (!plan->upstream) {
    std::vector plans{std::move(plan)};
    ExtremesBeforeSelect(plans, input->schema, 0);
    SplitDistinctCounts(plans, *input, choices);
    plan = std::move(plans.front());
  }
  // A single stage sizes the memory reservation of its query. A round has none of its own.
  if (!round && producers.empty() && !plan->upstream && !input->join && !input->set_op && !input->iterate && !input->shared) {
    output->only_stage = !output->internal_sink;
    auto pipeline = MakeStagePipeline(input, std::move(plan), output, collect, contexts, limit, true);
    if (input->HasSource()) {
      auto inner = std::move(pipeline.cancel_sources);
      pipeline.cancel_sources = [input, output, inner = std::move(inner)] {
        if (inner) inner();
        if (output->source_claimed) input->CancelSource();
      };
    }
    return pipeline;
  }
  auto stages = std::make_shared<std::vector<Stage>>();
  for (const auto& producer : producers) {
    const auto& part = producer.result;
    part->output->profiler = output->profiler;
    if (choices.spill && !round && !part->in_memory) {
      auto rows = Channel(output->profiler);
      rows->keeps_rows = true;
      rows->max_buffered = std::max<size_t>(64, 2 * contexts);
      const auto begin = stages->size();
      AppendStages(*stages, producer.input, producer.plan, rows, false, contexts, limit, {}, choices);
      part->output->op = rows->op;
      rows->consumer = stages->size();
      stages->push_back({StoreRows(rows, part, producer.plan->schema, contexts), part->output, begin});
    } else {
      AppendStages(*stages, producer.input, producer.plan, part->output, true, contexts, limit, {}, choices);
    }
    stages->back().producer = part;
  }
  AppendStages(*stages, input, plan, output, collect, contexts, limit, {}, choices);
  const auto tables = static_cast<uint32_t>(std::ranges::count_if(*stages, [](const Stage& stage) { return stage.output->kept_tables > 0; }));
  for (auto& stage : *stages) if (stage.output->kept_tables) stage.output->kept_tables = tables;
  if (std::ranges::any_of(*stages, [](const Stage& stage) { return !stage.branches.empty(); })) {
    std::unordered_map<const void*, std::vector<Stage*>> uses;
    for (auto& stage : *stages)
      if (stage.source_input) uses[stage.source_input->SourceKey()].push_back(&stage);
    for (auto& [source, readers] : uses) {
      if (readers.size() < 2) continue;
      auto replay = std::make_shared<SourceReplay>();
      for (auto* reader : readers) {
        reader->source_input->source_replay = replay;
        reader->source_input->replay_reader = replay->AddReader(reader->output);
      }
    }
  }
  for (size_t at = 0; at < stages->size(); ++at) {
    if (!(*stages)[at].parts) continue;
    // Also the union itself: it takes a batch out of the queue of a branch before it puts it into its own.
    for (auto& user : std::span(*stages).subspan(at)) if (user.begin <= at) user.uses.push_back((*stages)[at].output->reader_counts);
  }
  auto cancel = [graph = std::weak_ptr(stages)] {
    const auto stages = graph.lock();
    if (!stages) return;
    for (const auto& stage : *stages) {
      if (stage.cancel) stage.cancel();
      if (!stage.source_input) continue;
      if (stage.source_input->source_replay) stage.source_input->source_replay->Cancel(*stage.source_input);
      else if (stage.output->source_claimed) stage.source_input->CancelSource();
    }
  };
  // A context goes through one branch of a union after the other, and through the stages of each from the last to the first.
  struct Visit {
    const Stage* stage;  // of the union
    size_t first, end;   // the stages of the branch
    size_t seat;
    bool begins, blocked;
  };
  // One turn of a context. `owes` tells whether the others have been spared a wake, and `passes` whether it leaves out stages below,
  // which can have work.
  auto turn = [stages, active = std::vector<std::shared_ptr<UnionWork>>{}, visits = std::vector<Visit>{}](
                  QueryState& query, std::size_t index, bool& owes, bool& passes) mutable {
    // Each execution context gets its own copy of this invocation. The
    // runtime re-enters it only after its previous CPU and I/O calls return.
    auto release = [&] {
      // Drop inner work before an outer retirement can open its successor.
      while (!active.empty()) active.pop_back();
    };
    release();
    if (query.IsTerminal()) return InvokeResult::Cancelled;
    size_t hops = 0;
    OutputState* deferred_wake = nullptr;
    size_t blocked_hop_consumer = SIZE_MAX;
    bool asked_for_room = false;  // whether somebody waited for room when that stage was asked
    bool is_blocked = false, own_rows = false;
    uint64_t resting = 0, waiting = 0;  // The stages that have said so, as bits. With more than 64 of them nobody rests.
    const auto go_up_to = [&](size_t stage) { while (!visits.empty() && stage >= visits.back().end) visits.pop_back(); };
    auto flush_deferred = [&] {
      if (deferred_wake) {
        if (deferred_wake->has_batch.load(std::memory_order_acquire)) query.WakeBusyAnd(1);
        deferred_wake = nullptr;
      }
    };
    visits.clear();
    for (auto i = stages->size();;) {
      while (!visits.empty() && i == visits.back().first) {
        // Nothing is left to do in this branch of a union.
        auto& visit = visits.back();
        // The gates behind that of the branch itself are for the whole union.
        const auto& gates = (*stages)[visit.stage->begin].build_gates;
        const auto own = std::ranges::find(gates, visit.stage->parts->first_gate());
        const bool may_open = std::all_of(own + 1, gates.end(), [](const auto& gate) { return gate->load(); });
        const auto seat = visit.blocked ? OpenBranches::Seat{} : visit.stage->parts->Next(index, visit.begins, may_open);
        if (seat.part) {
          visit = {visit.stage, seat.part->first, seat.part->end, seat.number, false, false};
          i = seat.part->end;
        } else {
          i = visit.stage->begin;
          visits.pop_back();
        }
      }
      if (!i) break;
      --i;
      const auto& stage = (*stages)[i];
      const bool last = i + 1 == stages->size();
      if (stage.producer && !stage.producer->requested) { i = stage.begin; continue; }
      // Its branches have no work either, and nobody gets a seat there.
      const auto pass = [&] { if (stage.parts) i = stage.begin; };
      if (std::ranges::any_of(stage.build_gates, [](const auto& gate) { return !*gate; })) { pass(); continue; }
      if (stage.output->stopped) { pass(); continue; }
      if (stage.output->finished.load(std::memory_order_acquire)) {
        if (last) { flush_deferred(); return InvokeResult::Finished; }
        i = stage.begin;
        continue;
      }
      for (const auto& branch : std::views::reverse(stage.branches)) {
        if (auto owner = branch.lock()) active.push_back(std::move(owner));
        else break;
      }
      if (active.size() != stage.branches.size()) {
        release();
        pass();
        continue;
      }
      const auto& invoke = active.empty() ? stage.invoke : active.back()->invocations[stage.branch_offset];
      if (stage.output->keeps_rows && !stage.output->kept_for.load(std::memory_order_relaxed))
        stage.output->kept_for = query.budget().get();
      const auto begun = query.BegunIO(index);
      auto result = [&] {
        const Seated seated(index);
        const UseOfRows use(query, stage);
        return invoke(query, visits.empty() ? index : visits.back().seat);
      }();
      if (result == InvokeResult::Resting || result == InvokeResult::Waiting) {
        (result == InvokeResult::Resting && i < 64 ? resting : waiting) |= i < 64 ? uint64_t{1} << i : ~uint64_t{0};
        result = InvokeResult::Waiting;
      }
      own_rows |= std::exchange(has_own_rows, false);
      flush_deferred();
      owes |= TakeOwedWake();
      if (stage.producer) result = stage.producer->Publish(query, result);
      if (stage.output->limit_reached.exchange(false)) {
        StopStages(std::span(*stages).subspan(stage.begin, i - stage.begin));
        StopUnreadParts(*stages);
        query.Wake();
      }
      // Nobody is woken for the batches of a stage that keeps all rows. It can take them later, see below.
      const bool added = !last && stage.output->sink_wake.exchange(false);
      const bool published = added && !stage.output->keeps_rows;
      const bool stage_done = !last && stage.output->finished.load(std::memory_order_acquire);
      if (!active.empty() && query.HasOutstandingIO(index)) {
        if (stage_done || published) query.Wake();
        passes = true;
        return InvokeResult::Waiting;
      }
      release();
      const bool will_hop = result == InvokeResult::Ready && published && stage.output->consumer != SIZE_MAX &&
          hops < 3 && stage.output->has_batch.load(std::memory_order_acquire) &&
          !query.IsTerminal() && !query.ShouldYield() && !query.HasOutstandingIO(index);
      if (stage_done) query.Wake();
      else if (published && !will_hop) query.WakeBusyAnd(1);
      if (will_hop) {
        ++hops;
        deferred_wake = stage.output.get();
        go_up_to(stage.output->consumer);
        i = stage.output->consumer + 1;
        continue;
      }
      // It waits for a read that has ended by now. Another file must not come before that, because nobody else can go on here.
      if (result == InvokeResult::Waiting && query.BegunIO(index) != begun && !query.HasOutstandingIO(index)) return InvokeResult::Ready;
      if (result == InvokeResult::Ready || result == InvokeResult::Cancelled) return result;
      if (last && result == InvokeResult::Finished) return result;
      if (query.IsTerminal()) return InvokeResult::Cancelled;
      const bool blocked = result == InvokeResult::OutputBlocked;
      if (blocked && !visits.empty()) visits.back().blocked = true;
      is_blocked |= blocked;
      if (stage.output->consumer != SIZE_MAX && stage.output->has_batch.load(std::memory_order_acquire) &&
          !query.HasOutstandingIO(index)) {
        const bool asked = stage.output->consumer == blocked_hop_consumer;
        // The rule for a stage that keeps all rows: a context that leaves batches in front of it and does not come back by
        // itself has to ask it. That is so for every result but Ready, whatever the reason to wait, because all others can
        // have passed that stage before, and nobody tells them. One with a read under way comes back. If another context is
        // in that stage, it looks again, and after a write to disk all do. The stage can also leave the batches there on
        // purpose, so it is asked again only if there are new ones, or if a context waits for room since then.
        bool waits_for_room = false;
        if (stage.output->keeps_rows) {
          std::lock_guard output_lock(stage.output->mutex);
          waits_for_room = stage.output->producer_blocked;
        }
        const bool must_ask = stage.output->keeps_rows && (added || !asked || (waits_for_room && !asked_for_room));
        // Any other consumer has been woken. This context is only faster, if it can drain the full channel at once.
        if (must_ask || (blocked && !stage.output->keeps_rows && !asked && hops < 3 && !query.ShouldYield())) {
          ++hops;
          blocked_hop_consumer = stage.output->consumer;
          asked_for_room = waits_for_room;
          go_up_to(stage.output->consumer);
          i = stage.output->consumer + 1;
          continue;
        }
      }
      // A context waiting to publish must remain available when the output
      // slot opens or the preceding range finishes. Skip its input stages.
      if (blocked) {
        passes |= stage.begin < i;
        i = stage.begin;
        continue;
      }
      // The next stage can read a file of its own: that of a sibling, or that of a part a recursion keeps. A
      // channel wait can fall through, but a context with a pending read must yield.
      if (result == InvokeResult::Waiting && query.HasOutstandingIO(index)) {
        passes = true;
        return result;
      }
      if (stage.parts && result == InvokeResult::Waiting) visits.push_back({&stage, i, i, index, true, false});
    }
    flush_deferred();
    if (!resting || is_blocked || own_rows) return InvokeResult::Waiting;
    // The stages that take the rows of a resting one only wait for these. Any other can wait for the turn of its rows, or have a part of a
    // file that nobody else reads. WakeBusy() has to reach those.
    const auto above = [&](size_t stage) { const auto& rows = *(*stages)[stage].output; return std::min(rows.consumer, rows.union_above); };
    for (auto left = resting; left; left &= left - 1)
      for (auto up = above(std::countr_zero(left)); up < 64; up = above(up)) waiting &= ~(uint64_t{1} << up);
    return waiting ? InvokeResult::Waiting : InvokeResult::Resting;
  };
  return {[turn = std::move(turn), owes = false](QueryState& query, std::size_t index) mutable {
    bool passes = false;
    const auto result = turn(query, index, owes, passes);
    // A context that is ready comes back at once, unless its own read or write is under way. If it does not come back, others can do
    // what it has left out, and whoever has been spared a wake has to hear of that now.
    const bool back = result == InvokeResult::Ready && !query.HasOutstandingIO(index);
    // A round of a recursion runs within a step. Only the loop around it knows if the context comes back.
    if (owes && (!back || RunsAStep())) {
      owes = false;
      if (back) owes_wake = true;
      else if (passes || result == InvokeResult::Ready) query.WakeBusyAnd(1);
    }
    return result;
  }, limit, false, std::move(cancel)};
}
}  // namespace quixote::detail
