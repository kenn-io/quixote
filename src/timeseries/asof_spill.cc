// SPDX-License-Identifier: MIT
#include "asof_spill.h"

#include <algorithm>
#include <numeric>
#include <utility>

#include "../nested.h"
#include "../pipeline.h"
#include "../vendor/arrow/bit_util.h"

namespace quixote::detail {
namespace {
bool Valid(const Column& column, uint64_t row) {
  return !column.validity.size() || bits::GetBit(reinterpret_cast<const uint8_t*>(column.validity.data()), column.offset + row);
}
const int64_t* Numbers(const Column& column) { return reinterpret_cast<const int64_t*>(column.values.data()) + column.offset; }

std::shared_ptr<OutputState> InnerChannel() {
  auto channel = std::make_shared<OutputState>();
  channel->internal_sink = true;
  return channel;
}
Schema Pick(const Schema& schema, std::span<const size_t> columns) {
  Schema picked;
  for (const auto c : columns) picked.fields.push_back(schema.fields[c]);
  return picked;
}
}  // namespace

AsofSpill::AsofSpill(std::shared_ptr<BudgetResource> resource, std::shared_ptr<QueryBudget> budget, const JoinPlan& plan,
                     size_t contexts, SortStepRows steps, bool ordered)
    : resource_(std::move(resource)), budget_(std::move(budget)), plan_(plan), match_(*plan.asof), keys_(plan.left_keys.size()),
      rows_(InnerChannel()), sorted_(InnerChannel()), matched_(InnerChannel()), ordered_(InnerChannel()),
      batch_bytes_(std::clamp<uint64_t>(budget_->state()->limit / 16 / contexts, 16 << 10, 1 << 20)), changed_(resource_.get()), times_(resource_.get()) {
  const auto &left = plan.left.plan->schema, &right = plan.right.plan->schema;
  const auto add = [&](Field field, size_t from_left, size_t from_right) {
    field.name = "c" + std::to_string(rows_schema_.fields.size());
    field.nullable = true;
    rows_schema_.fields.push_back(std::move(field));
    from_left_.push_back(from_left);
    from_right_.push_back(from_right);
    return rows_schema_.fields.size() - 1;
  };
  for (size_t k = 0; k < keys_; ++k) keys_slots_.push_back(add(left.fields[plan.left_keys[k]], plan.left_keys[k], plan.right_keys[k]));
  add(left.fields[match_.left_time], match_.left_time, match_.right_time);
  add({"", Type::Int64, false, {}}, kNone, kNone);
  for (size_t out = 0; out < plan.schema.fields.size(); ++out) {
    const auto source = plan.output_columns.empty() ? out : plan.output_columns[out];
    const bool of_left = source < left.fields.size();
    const auto column = of_left ? source : source - left.fields.size();
    auto& from = of_left ? from_left_ : from_right_;
    auto slot = size_t(std::ranges::find(from, column) - from.begin());
    if (slot == from.size()) slot = of_left ? add(left.fields[column], column, kNone) : add(right.fields[column], kNone, column);
    (of_left ? left_out_ : right_out_).push_back(slot);
    (of_left ? left_schema_ : right_schema_).fields.push_back(plan.schema.fields[out]);
  }
  left_out_.push_back(keys_ + 1);
  left_schema_.fields.push_back(rows_schema_.fields[keys_ + 1]);
  keys_schema_ = Pick(rows_schema_, keys_slots_);
  matched_schema_ = plan.schema;
  matched_schema_.fields.push_back(rows_schema_.fields[keys_ + 1]);
  // Nobody sees these names, and those of the user could be the same as one of ours.
  for (size_t c = 0; c < matched_schema_.fields.size(); ++c) matched_schema_.fields[c].name = "c" + std::to_string(c);

  // A right row comes before the left rows of its time, or after them if it may not match these.
  auto by_time = std::make_shared<BoundPlan>(BindInput(rows_schema_));
  for (size_t k = 0; k < keys_; ++k) by_time->order.push_back({k, false, false});
  by_time->order.push_back({keys_, match_.forward, false});
  by_time->order.push_back({keys_ + 1, match_.strict, false});
  auto by_number = std::make_shared<BoundPlan>(BindInput(matched_schema_));
  by_number->order.push_back({matched_schema_.fields.size() - 1, false, false});
  rows_->ordered_output = ordered;
  // Each batch has a list of its columns. With many columns and little memory these lists take more than the rows. Match() has about
  // eight of them at once, and Deliver() and a projection above it have a few. The sorts must not take the room for them: with a little
  // more memory one more run fits into their last merge, and then the join would fail, although it works with less.
  sorted_->reader_bytes = 10 * rows_schema_.fields.size() * sizeof(Column);
  ordered_->reader_bytes = 4 * matched_schema_.fields.size() * sizeof(Column);
  // The sorts take their sizes from the thread that makes them.
  const auto before = std::exchange(sort_step_rows, steps);
  sort_rows_ = MakeSortPipeline(std::make_shared<Input>(rows_schema_, rows_), std::move(by_time), sorted_, false, contexts);
  sort_back_ = MakeSortPipeline(std::make_shared<Input>(matched_schema_, matched_), std::move(by_number), ordered_, false, contexts);
  sort_step_rows = before;

  uint64_t width = 1;
  for (const auto& [name, type, nullable, metadata] : rows_schema_.fields)
    width += 1 + (type.is_nested() ? 8 : type.has_byte_offsets() ? type.offset_width() : (ValueBitWidth(type) + 7) / 8);
  step_rows_ = std::clamp<uint64_t>(budget_->state()->limit / 64 / width, 64, 32768);
}

InvokeResult AsofSpill::Invoke(QueryState& query, size_t context, OutputState& left, OutputState& right, OutputState& output,
                               std::atomic<bool>& built) {
  ProfileScope scope(output.op, "AsofJoin.Disk");
  const auto done = [](InvokeResult result) { return result != InvokeResult::Waiting && result != InvokeResult::OutputBlocked; };
  // Steps further down come first, as between the stages of a query.
  bool blocked = false;
  if (!context) {
    const auto result = Deliver(query, output);
    if (done(result)) return result;
    blocked = result == InvokeResult::OutputBlocked;
  }
  const auto sort = [&](const Invocation& invoke, OutputState& to) -> std::optional<InvokeResult> {
    if (to.finished.load(std::memory_order_acquire)) return {};
    const auto result = invoke(query, context);
    if (to.sink_wake.exchange(false)) query.Wake();
    if (result == InvokeResult::Ready || result == InvokeResult::Cancelled || query.HasOutstandingIO(context)) return result;
    return {};
  };
  if (const auto result = sort(sort_back_, *ordered_)) return *result;
  if (!context && !matched_->finished)
    if (const auto result = Match(query); done(result)) return result;
  if (const auto result = sort(sort_rows_, *sorted_)) return *result;
  if (!context && !rows_->finished)
    if (const auto result = Feed(query, left, right, output, built); done(result)) return result;
  return blocked ? InvokeResult::OutputBlocked : InvokeResult::Waiting;
}

// Hands on some rows of the right input, or of the left one after it.
InvokeResult AsofSpill::Feed(QueryState& query, OutputState& left, OutputState& right, OutputState& output, std::atomic<bool>& built) {
  {
    std::lock_guard lock(rows_->mutex);
    if (rows_->Full()) return rows_->BlockProducer();
  }
  if (!input_) {
    bool wake = false, finished = false;
    if (!held_.empty()) {
      place_ = held_.front().first;
      input_ = std::move(held_.front().second);
      held_.pop_front();
    } else {
      auto& input = right_done_ ? left : right;
      std::lock_guard lock(input.mutex);
      input_ = input.TakeBatch(&wake, &place_);
      finished = !input_ && input.finished;
      if (input_ && output.op) right_done_ ? output.op->ProbeInput(input_->num_rows()) : output.op->BuildInput(input_->num_rows());
    }
    if (wake) query.Wake();
    if (!input_) {
      if (!finished) return InvokeResult::Waiting;
      if (right_done_) {
        std::lock_guard lock(rows_->mutex);
        rows_->finished = true;
        rows_->Notify();
      } else {
        right_done_ = true;
        built.store(true, std::memory_order_release);
      }
      query.Wake();
      return InvokeResult::Ready;
    }
    offset_ = 0;
  }
  const auto rows = std::min<uint64_t>(input_->num_rows() - offset_, step_rows_);
  if (rows) {
    if (nulls_.empty()) {
      auto numbers = MutableBuffer::Allocate(budget_, step_rows_ * sizeof(int64_t));
      std::fill_n(reinterpret_cast<int64_t*>(numbers.data()), step_rows_, -1);
      no_numbers_ = {std::move(numbers).Freeze(), {}};
      for (const auto& field : rows_schema_.fields) nulls_.push_back(NullColumn(budget_, field.type, step_rows_));
    }
    std::pmr::vector<Column> columns(resource_.get());
    for (size_t slot = 0; slot < rows_schema_.fields.size(); ++slot) {
      const auto from = (right_done_ ? from_left_ : from_right_)[slot];
      columns.push_back(from == kNone ? nulls_[slot] : Columns(*input_)[from]);
      if (from != kNone) columns.back().offset += offset_;
    }
    auto& numbers = columns[keys_ + 1] = no_numbers_;
    auto place = place_ + offset_;
    if (right_done_) {
      auto own = MutableBuffer::Allocate(budget_, rows * sizeof(int64_t));
      std::iota(reinterpret_cast<int64_t*>(own.data()), reinterpret_cast<int64_t*>(own.data()) + rows, next_number_);
      numbers = {std::move(own).Freeze(), {}};
      place = (uint64_t{1} << 62) + next_number_;
      next_number_ += rows;
    }
    auto batch = MakeSinkBatch(budget_, rows_schema_, rows, columns);
    std::lock_guard lock(rows_->mutex);
    rows_->PushBatch(std::move(batch), place);
    rows_->Notify();
  }
  offset_ += rows;
  if (offset_ == input_->num_rows()) input_.reset();
  query.Wake();
  return InvokeResult::Ready;
}

// Some of the columns. All of them can have nulls here, those of the other input.
Batch AsofSpill::View(const Batch& batch, std::span<const size_t> slots) const {
  std::pmr::vector<Column> columns(resource_.get());
  columns.reserve(slots.size());
  for (const auto slot : slots) columns.push_back(Columns(batch)[slot]);
  return MakeSinkBatch(budget_, Pick(rows_schema_, slots), batch.num_rows(), columns);
}

uint64_t AsofSpill::RowBytes(std::span<const size_t> slots, const Batch& batch, uint64_t row) const {
  uint64_t bytes = 0;
  for (const auto slot : slots) bytes += ColumnRangeBytes(rows_schema_.fields[slot].type, Columns(batch)[slot], row, 1);
  return bytes;
}

void AsofSpill::StartBatch() {
  const auto columns = Columns(*current_);
  changed_.resize(current_->num_rows());
  times_.resize(current_->num_rows());
  MarkSeriesChanges(rows_schema_, keys_slots_, columns, 0, changed_);
  ReadTimes(rows_schema_.fields[keys_].type, columns[keys_], 0, times_);
  row_ = 0;
  if (!std::exchange(begun_, true)) return;
  if (!keys_) {
    changed_[0] = 0;
    return;
  }
  // The first row can go on with the series of the row before it.
  const Batch both[] = {*tail_, View(*current_, keys_slots_)};
  const SortRow rows[] = {{0, 0}, {1, 0}};
  const auto pair = MaterializeRows(budget_, resource_.get(), keys_schema_, both, rows);
  uint8_t changed[2];
  MarkSeriesChanges(keys_schema_, keys_slots_, Columns(pair), 0, changed);
  changed_[0] = changed[1];
}

// Keeps the rows that the next batch asks for, so that this one can go.
void AsofSpill::EndBatch() {
  if (keys_) {
    const SortRow last{0, current_->num_rows() - 1};
    const auto keys = View(*current_, keys_slots_);
    tail_ = MaterializeRows(budget_, resource_.get(), keys_schema_, {&keys, 1}, {&last, 1});
  }
  if (has_match_ && match_row_ != kNone) {
    const SortRow match{0, match_row_};
    kept_ = MaterializeRows(budget_, resource_.get(), rows_schema_, {&*current_, 1}, {&match, 1});
    match_row_ = kNone;
  }
  current_.reset();
}

// Finds the matches of some left rows.
InvokeResult AsofSpill::Match(QueryState& query) {
  {
    std::lock_guard lock(matched_->mutex);
    if (matched_->Full()) return matched_->BlockProducer();
  }
  if (!current_) {
    bool wake = false, finished;
    {
      std::lock_guard lock(sorted_->mutex);
      current_ = sorted_->TakeBatch(&wake);
      finished = !current_ && sorted_->finished;
    }
    if (wake) query.Wake();
    if (!current_ || !current_->num_rows()) {
      current_.reset();
      if (!finished) return InvokeResult::Waiting;
      std::lock_guard lock(matched_->mutex);
      matched_->finished = true;
      matched_->Notify();
      query.Wake();
      return InvokeResult::Ready;
    }
    StartBatch();
  }
  if (!nothing_) {
    std::pmr::vector<Column> columns(resource_.get());
    columns.reserve(rows_schema_.fields.size());
    for (const auto& field : rows_schema_.fields) columns.push_back(NullColumn(budget_, field.type, 1));
    nothing_ = MakeSinkBatch(budget_, rows_schema_, 1, columns);
  }
  const auto columns = Columns(*current_);
  const auto* numbers = Numbers(columns[keys_ + 1]);
  std::pmr::vector<SortRow> lefts(resource_.get()), rights(resource_.get());
  enum : size_t { Nothing, Kept, Current };
  // `kept_` can change only at the end of a batch, so the rows below can refer to it.
  uint64_t bytes = 0;
  for (; row_ < current_->num_rows() && bytes < batch_bytes_; ++row_) {
    if (changed_[row_]) {
      has_match_ = false;
      matches_ = std::ranges::all_of(keys_slots_, [&](size_t slot) { return Valid(columns[slot], row_); });
    }
    const bool can_match = matches_ && Valid(columns[keys_], row_);
    if (numbers[row_] < 0) {
      // Of right rows with the same time, the last one counts, or the first one if the join looks forward.
      if (!can_match || (match_.forward && has_match_ && match_time_ == times_[row_])) continue;
      has_match_ = true;
      match_row_ = row_;
      match_time_ = times_[row_];
      continue;
    }
    lefts.push_back({0, row_});
    bytes += RowBytes(left_out_, *current_, row_);
    const auto from = static_cast<uint64_t>(times_[row_]), to = static_cast<uint64_t>(match_time_);
    if (can_match && has_match_ && (!match_.within || (match_.forward ? to - from : from - to) <= *match_.within)) {
      const bool kept = match_row_ == kNone;
      rights.push_back({kept ? Kept : Current, kept ? 0 : match_row_});
      bytes += RowBytes(right_out_, kept ? *kept_ : *current_, kept ? 0 : match_row_);
    } else rights.push_back({Nothing, 0});
  }
  if (!lefts.empty()) {
    const auto a = [&] {
      const auto left = View(*current_, left_out_);
      return MaterializeRows(budget_, resource_.get(), left_schema_, {&left, 1}, lefts, true);
    }();
    const auto b = [&] {
      const Batch right[] = {View(*nothing_, right_out_), View(kept_ ? *kept_ : *nothing_, right_out_), View(*current_, right_out_)};
      return MaterializeRows(budget_, resource_.get(), right_schema_, right, rights, true);
    }();
    std::pmr::vector<Column> out(resource_.get());
    out.reserve(matched_schema_.fields.size());
    size_t next_left = 0, next_right = 0;
    for (size_t c = 0; c < plan_.schema.fields.size(); ++c) {
      const auto source = plan_.output_columns.empty() ? c : plan_.output_columns[c];
      out.push_back(source < plan_.left.plan->schema.fields.size() ? Columns(a)[next_left++] : Columns(b)[next_right++]);
    }
    out.push_back(Columns(a)[next_left]);
    auto batch = MakeSinkBatch(budget_, matched_schema_, lefts.size(), out);
    std::lock_guard lock(matched_->mutex);
    matched_->PushBatch(std::move(batch));
    matched_->Notify();
  }
  if (row_ == current_->num_rows()) EndBatch();
  query.Wake();
  return InvokeResult::Ready;
}

InvokeResult AsofSpill::Deliver(QueryState& query, OutputState& output) {
  bool wake = false;
  std::unique_lock lock(output.mutex);
  if (output.failed) return InvokeResult::Cancelled;
  if (output.Full()) return output.BlockProducer();
  std::optional<Batch> batch;
  {
    std::lock_guard from(ordered_->mutex);
    batch = ordered_->TakeBatch(&wake);
    if (!batch && !ordered_->finished) return InvokeResult::Waiting;
  }
  if (batch) {
    output.CountOutput(batch->num_rows());
    output.PushBatch(MakeSinkBatch(budget_, plan_.schema, batch->num_rows(), Columns(*batch).first(plan_.schema.fields.size())));
  } else output.finished = true;
  output.Notify();
  lock.unlock();
  if (wake) query.Wake();
  return batch ? InvokeResult::Ready : InvokeResult::Finished;
}
}  // namespace quixote::detail
