// SPDX-License-Identifier: MIT
#include "asof_join.h"
#include "../nested.h"
#include "../utf8.h"
#include "../vendor/arrow/bit_util.h"
#include "../window_frame.h"
#include "asof_spill.h"
#include "series_probe.h"

namespace quixote::detail {
namespace {
class AsofJoin final : public SeriesProbe {
 public:
  AsofJoin(std::shared_ptr<BudgetResource> resource, std::shared_ptr<QueryBudget> budget, const JoinPlan& plan,
           size_t contexts, SeriesStepRows steps, SortStepRows sorts)
      : SeriesProbe(std::move(resource), std::move(budget), plan, {plan.right_keys, plan.asof->right_time}, contexts, steps),
        match_(*plan.asof), max_hints_(steps.hints), contexts_(contexts), looked_up_(steps.looked_up), sorts_(sorts),
        share_(std::max<uint64_t>(budget_->state()->limit / 16 / contexts, 16 << 10)) {
    const auto left = plan.left.plan->schema.fields.size();
    for (size_t out = 0; out < plan.schema.fields.size(); ++out) {
      const auto source = plan.output_columns.empty() ? out : plan.output_columns[out];
      if (source >= left) right_out_.push_back(source - left);
    }
  }

 private:
  struct Hints final : Local {
    using Local::Local;
    std::optional<std::pmr::vector<uint32_t>> last;  // For each series, near the last position found in it.
    // The matches of the range at hand, and how many of them earlier results have.
    std::optional<std::pmr::vector<SeriesIndex::Row>> rows;
    size_t given = 0;
  };
  std::shared_ptr<Local> MakeLocal() override {
    return std::allocate_shared<Hints>(ResourceAllocator<Hints>(resource_), resource_.get());
  }

  // The workspace of a look-up, for each key its values and texts, and the hints. This is a little more than it takes.
  uint64_t LocalBytes() const override {
    const auto keys = sizeof(uint64_t) + sizeof(std::string_view);
    return (128 << 10) + plan_.left_keys.size() * SeriesIndex::Lookup::rows * (keys + 8) +
           (index_->series() <= max_hints_ ? index_->series() * sizeof(uint32_t) : 0);
  }
  bool CanSpill() const override { return resource_->ledger()->spill != nullptr; }
  std::unique_ptr<SeriesSpill> MakeSpill(bool ordered) override {
    if (!CanSpill()) return {};
    return std::make_unique<AsofSpill>(resource_, budget_, plan_, contexts_, sorts_, ordered);
  }

  const Type& RightType(size_t column) const { return plan_.right.plan->schema.fields[column].type; }

  // Contexts can hold two results each, and each result has a share of the memory. So together they take an eighth of it. The
  // left rows are not copied. For the right ones this goes by the average, unless some of them are far longer. While a context
  // makes a result, it also has the number, the time and the match of each row.
  size_t PrepareTasks() override { return right_out_.empty() ? 0 : index_->batches().size(); }
  void Prepare(size_t task) override {
    const auto& batch = index_->batches()[task];
    uint64_t bytes = 0, longest = 0;
    for (const auto c : right_out_) {
      const auto& type = RightType(c);
      const auto& column = Columns(batch)[c];
      bytes += ColumnRangeBytes(type, column, 0, batch.num_rows());
      int64_t most = 0;
      if (type.has_byte_offsets())
        for (uint64_t i = column.offset; i < column.offset + batch.num_rows(); ++i)
          most = std::max(most, StringOffset(column, i + 1) - StringOffset(column, i));
      longest += type.is_nested() ? UINT32_MAX : most;
    }
    bytes_ += bytes;
    rows_ += batch.num_rows();
    for (auto before = longest_.load(); before < longest && !longest_.compare_exchange_weak(before, longest);) {}
  }
  void Prepared() override {
    uint64_t width = kRowScratch;
    if (rows_) width += bytes_ / rows_;
    else // A row of nulls takes memory too.
      for (const auto c : right_out_) {
        const auto& type = RightType(c);
        width += 1 + (type.is_nested() ? sizeof(int64_t) : type.has_byte_offsets() ? type.offset_width() : (ValueBitWidth(type) + 7) / 8);
      }
    probe_rows_ = std::clamp<uint64_t>(share_ / width, 1, probe_rows_);
    weigh_ = longest_ > 2 * share_ / probe_rows_;
  }
  // How many of these right rows fit into the share of a result.
  size_t Fitting(std::span<const SeriesIndex::Row> rows) const {
    uint64_t bytes = 0;
    for (size_t i = 0; i < rows.size(); ++i) {
      if (rows[i].batch == SeriesIndex::none) continue;
      for (const auto c : right_out_) bytes += ColumnRangeBytes(RightType(c), Columns(index_->batches()[rows[i].batch])[c], rows[i].row, 1);
      if (bytes > share_) return std::max<size_t>(i, 1);
    }
    return rows.size();
  }

  Batch Compute(const Range& range, Local& local, const QueryState&) const override {
    auto& hints = static_cast<Hints&>(local);
    // The rest of a range has its matches already.
    if (!right_out_.empty() && !hints.rows) Find(range, hints);
    const auto input = Columns(range.left);
    std::pmr::vector<Column> columns(resource_.get());
    std::span<const SeriesIndex::Row> rows;
    if (hints.rows) {
      rows = std::span(*hints.rows).subspan(hints.given);
      if (weigh_) rows = rows.first(Fitting(rows));
    }
    const auto& fields = plan_.schema.fields;
    columns.reserve(fields.size());
    for (size_t i = 0; i < fields.size(); ++i) {
      const auto source = plan_.output_columns.empty() ? i : plan_.output_columns[i];
      if (source < input.size()) {
        columns.push_back(input[source]);
        columns.back().offset += range.begin;
        continue;
      }
      columns.push_back(index_->Gather(budget_, source - input.size(), rows));
    }
    const auto count = right_out_.empty() ? range.count : rows.size();
    auto batch = MakeSinkBatch(budget_, plan_.schema, count, columns);
    hints.given += count;
    if (count == range.count) {
      hints.rows.reset();
      hints.given = 0;
    }
    return batch;
  }

  void Find(const Range& range, Hints& hints) const {
    if (looked_up_) *looked_up_ += range.count;
    std::pmr::vector<uint32_t> positions(range.count, SeriesIndex::none, resource_.get());
    if (match_.forward) {
      if (match_.strict) FindRows<true, true>(range, hints, positions);
      else FindRows<true, false>(range, hints, positions);
    } else {
      if (match_.strict) FindRows<false, true>(range, hints, positions);
      else FindRows<false, false>(range, hints, positions);
    }
    hints.rows.emplace(range.count, resource_.get());
    index_->Locate(positions, *hints.rows);
  }

  // Sets the position of the matching row for each row that has one.
  template <bool forward, bool strict>
  void FindRows(const Range& range, Hints& hints, std::span<uint32_t> positions) const {
    const auto& time = Columns(range.left)[match_.left_time];
    std::pmr::vector<int64_t> times(range.count, resource_.get());
    ReadTimes(plan_.left.plan->schema.fields[match_.left_time].type, time, range.begin, times);
    const auto* valid = time.validity.size() ? reinterpret_cast<const uint8_t*>(time.validity.data()) : nullptr;
    const auto* all = index_->times().data();
    const bool keep = index_->series() <= max_hints_;
    if (keep && !hints.last) hints.last.emplace(index_->series(), resource_.get());
    ForEachStretch(range, hints, [&](size_t first, size_t count, uint32_t series) {
      if (series == SeriesIndex::none) return;
      const auto [begin, end] = index_->range(series);
      auto hint = keep ? (*hints.last)[series] : begin;
      for (size_t i = first; i < first + count; ++i) {
        if (valid && !bits::GetBit(valid, time.offset + range.begin + i)) continue;
        // The first row after the time, counting rows with the same time as after it or before it.
        const auto after = SearchTime<forward != strict>(all, begin, end, times[i], hint);
        hint = after;
        if (forward ? after == end : after == begin) continue;
        const auto found = forward ? after : after - 1;
        const auto distance = forward ? static_cast<uint64_t>(all[found]) - static_cast<uint64_t>(times[i])
                                      : static_cast<uint64_t>(times[i]) - static_cast<uint64_t>(all[found]);
        if (!match_.within || distance <= *match_.within) positions[i] = found;
      }
      if (keep) (*hints.last)[series] = hint;
    });
  }

  static constexpr uint64_t kRowScratch = 40;
  const AsofMatch match_;
  const size_t max_hints_, contexts_;
  std::atomic<size_t>* const looked_up_;
  const SortStepRows sorts_;
  const uint64_t share_;
  std::vector<size_t> right_out_;  // the right columns in the result
  // The right rows in these columns, the text in the longest one, and whether it is so long that a result has to count.
  std::atomic<uint64_t> bytes_{0}, rows_{0}, longest_{0};
  bool weigh_ = false;
};
}  // namespace

std::shared_ptr<const JoinPlan> BindAsofJoin(JoinChild left, JoinChild right,
    std::vector<std::string> left_keys, std::vector<std::string> right_keys,
    const std::string& left_time, const std::string& right_time, const AsofOptions& options,
    const std::vector<std::string>& right_key_names) {
  if (left_keys.size() != right_keys.size())
    throw EngineError(ErrorCode::Invalid, "an as-of join needs as many keys on the left as on the right");
  left_keys.push_back(left_time);
  right_keys.push_back(right_time);
  auto plan = std::make_shared<JoinPlan>(*BindJoin(std::move(left), std::move(right), left_keys, right_keys,
                                                   JoinType::Left, {}, options.right_suffix, right_key_names));
  AsofMatch match{plan->left_keys.back(), plan->right_keys.back(), options.forward, options.strict, {}};
  plan->left_keys.pop_back();
  plan->right_keys.pop_back();
  CheckSeriesTypes(plan->right.plan->schema, {plan->right_keys, match.right_time});
  if (options.within.offset) {
    WindowFrame frame;
    frame.end = options.within;
    const Type type = plan->right.plan->schema.fields[match.right_time].type;
    const auto bound = BindFrame(frame, {&type, 1});
    // Nothing is bound for a distance of zero.
    const auto edge = bound ? bound->end : FrameEdge{FrameEdge::CurrentRow};
    if (edge.kind == FrameEdge::Offset && (edge.months || edge.beyond))
      throw EngineError(ErrorCode::Invalid, "the distance of an as-of join must have a fixed length, not months");
    if (edge.distance < 0) throw EngineError(ErrorCode::Invalid, "the distance of an as-of join cannot be negative");
    // No two times lie further apart than 64 bits hold.
    match.within = edge.distance > Int128{UINT64_MAX} ? UINT64_MAX : static_cast<uint64_t>(edge.distance);
  }
  plan->asof = match;
  return plan;
}

Invocation MakeAsofPipeline(std::shared_ptr<const JoinPlan> plan, std::shared_ptr<OutputState> left,
    std::shared_ptr<OutputState> right, std::shared_ptr<OutputState> output,
    std::shared_ptr<std::atomic<bool>> built, size_t contexts, std::shared_ptr<LeftFirst> left_first) {
  auto make = [plan = std::move(plan), contexts, steps = series_step_rows, sorts = sort_step_rows](std::shared_ptr<BudgetResource> resource,
                                                                         std::shared_ptr<QueryBudget> budget) {
    return std::allocate_shared<AsofJoin>(ResourceAllocator<AsofJoin>(resource), resource, budget, *plan, contexts, steps, sorts);
  };
  return RunSeriesProbe(std::move(make), std::move(left), std::move(right), std::move(output), std::move(built), std::move(left_first));
}
}  // namespace quixote::detail
