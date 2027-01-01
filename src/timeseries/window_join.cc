// SPDX-License-Identifier: MIT
#include "window_join.h"
#include "../vendor/arrow/bit_util.h"
#include "../composed_reductions.h"
#include "../window_frame.h"
#include "series_probe.h"
#include <map>

namespace quixote::detail {
namespace {
class WindowJoin final : public SeriesProbe {
 public:
  WindowJoin(std::shared_ptr<BudgetResource> resource, std::shared_ptr<QueryBudget> budget, const JoinPlan& plan,
             size_t contexts, SeriesStepRows steps, unsigned block_bits)
      : SeriesProbe(std::move(resource), std::move(budget), plan, {plan.right_keys, plan.asof->right_time}, contexts, steps),
        aggregates_(*plan.asof->aggregates), block_bits_(block_bits), chunk_rows_(std::max<size_t>(1, steps.build)), max_hints_(steps.hints),
        put_in_order_(steps.ordered), ordered_(resource_.get()), batches_(resource_.get()), starts_(resource_.get()) {
    // The functions read only these columns.
    const auto& fields = plan.right.plan->schema.fields;
    auto read = aggregates_.functions.size();
    for (const auto& function : aggregates_.functions)
      if (HasSecondColumn(function.op)) read = std::max(read, function.by + 1);
    inputs_.fields.assign(fields.begin(), fields.begin() + static_cast<std::ptrdiff_t>(read));
  }

 private:
  struct Work final : Local {
    Work(std::pmr::memory_resource* resource, RangeFunctions functions)
        : Local(resource), functions(std::move(functions)), hints(resource) {}
    RangeFunctions functions;
    std::pmr::vector<RowRange> hints;  // For each series, near the last range found in it.
  };
  std::shared_ptr<Local> MakeLocal() override {
    auto work = std::allocate_shared<Work>(ResourceAllocator<Work>(resource_), resource_.get(),
        RangeFunctions(resource_, budget_, inputs_, aggregates_.functions, block_bits_));
    if (index_->series() <= max_hints_) work->hints.resize(index_->series());
    return work;
  }

  // The functions read their columns by position. If the rows are not in that order, put these columns
  // into it once, so that the rows of a range lie side by side.
  size_t PrepareTasks() override {
    if (!index_->distributed()) {
      for (const auto start : index_->starts()) starts_.push_back(start);
      return 0;
    }
    for (size_t start = 0; start < index_->size(); start += chunk_rows_) starts_.push_back(start);
    ordered_.resize(starts_.size());
    return starts_.size();
  }
  void Prepare(size_t task) override {
    const auto begin = starts_[task], count = std::min<size_t>(chunk_rows_, index_->size() - begin);
    std::pmr::vector<uint32_t> positions(count, resource_.get());
    for (size_t i = 0; i < count; ++i) positions[i] = static_cast<uint32_t>(begin + i);
    std::pmr::vector<SeriesIndex::Row> rows(count, resource_.get());
    index_->Locate(positions, rows);
    std::pmr::vector<Column> columns(resource_.get());
    for (size_t c = 0; c < inputs_.fields.size(); ++c) columns.push_back(index_->Gather(budget_, c, rows));
    ordered_[task].emplace(MakeSinkBatch(budget_, inputs_, count, columns));
  }
  void Release() override {
    ordered_.clear();
    batches_.clear();
    batches_.shrink_to_fit();
  }
  void Prepared() override {
    for (auto& batch : ordered_) batches_.push_back(std::move(*batch));
    ordered_.clear();
  }

  Batch Compute(const Range& range, Local& local, const QueryState& query) const override {
    auto& work = static_cast<Work&>(local);
    std::pmr::vector<RowRange> ranges(range.count, resource_.get());
    std::pmr::vector<RangeFunctions::Stretch> stretches(resource_.get());
    Held held(resource_.get());
    if (aggregates_.holding) held.ranges.resize(range.count), held.spans.resize(range.count);
    FindRanges(range, work, ranges, stretches, held);
    std::pmr::vector<uint32_t> places(resource_.get());
    OrderRanges(ranges, stretches, places, held);
    std::optional<TimeSpans> spans;
    if (const auto& all = aggregates_.holding) spans = {index_->times().data(), all->unit, all->valid_for, held.ranges, held.spans};
    const auto input = Columns(range.left);
    const auto batches = index_->distributed() ? std::span<const Batch>(batches_) : index_->batches();
    std::pmr::vector<Column> columns(resource_.get());
    const auto& fields = plan_.schema.fields;
    for (size_t i = 0; i < fields.size(); ++i) {
      const auto source = plan_.output_columns.empty() ? i : plan_.output_columns[i];
      if (source < input.size()) {
        columns.push_back(input[source]);
        columns.back().offset += range.begin;
      } else {
        const auto function = source - input.size();
        const bool over_time = aggregates_.functions[function].op == Op::TimeMean;
        columns.push_back(work.functions.Evaluate(function, fields[i].type, batches, starts_, stretches, over_time ? held.ranges : ranges, query,
                                                  over_time ? &*spans : nullptr));
        if (!places.empty()) columns.back() = GatherColumn(budget_, fields[i], columns.back(), places);
      }
    }
    return MakeSinkBatch(budget_, plan_.schema, range.count, columns);
  }

  // For a mean over time: the ranges with the rows that were valid at their starts, and the times from which and until which they go. Else both are empty.
  struct Held {
    explicit Held(std::pmr::memory_resource* resource) : ranges(resource), spans(resource) {}
    std::pmr::vector<RowRange> ranges;
    std::pmr::vector<TimeSpans::Span> spans;
  };

  // The positions of the right rows for each left row.
  void FindRanges(const Range& range, Work& work, std::span<RowRange> ranges,
                  std::pmr::vector<RangeFunctions::Stretch>& stretches, Held& held) const {
    const auto& match = *plan_.asof;
    std::pmr::vector<int64_t> starts(resource_.get()), other_ends(resource_.get());
    std::pmr::vector<uint8_t> missing(resource_.get());  // Empty if no time is.
    const auto read = [&](size_t column, std::pmr::vector<int64_t>& times) {
      const auto& time = Columns(range.left)[column];
      times.resize(range.count);
      ReadTimes(plan_.left.plan->schema.fields[column].type, time, range.begin, times);
      if (!time.validity.size()) return;
      missing.resize(range.count);
      const auto* valid = reinterpret_cast<const uint8_t*>(time.validity.data());
      for (size_t i = 0; i < range.count; ++i) missing[i] |= !bits::GetBit(valid, time.offset + range.begin + i);
    };
    const auto start_from = match.left_start.value_or(match.left_time), end_from = match.left_end.value_or(match.left_time);
    read(start_from, starts);
    if (end_from != start_from) read(end_from, other_ends);
    const auto& ends = end_from != start_from ? other_ends : starts;
    const auto* all = index_->times().data();
    // A place of its own for rows without a series, because no two stretches of rows may start at the same one.
    const RowRange nowhere{index_->size(), index_->size()};
    ForEachStretch(range, work, [&](size_t first, size_t count, uint32_t series) {
      const auto rows = series == SeriesIndex::none ? SeriesIndex::Range{0, 0} : index_->range(series);
      if (rows.begin == rows.end) {
        stretches.push_back({first, count, nowhere});
        std::fill_n(ranges.begin() + static_cast<std::ptrdiff_t>(first), count, nowhere);
        if (aggregates_.holding) std::fill_n(held.ranges.begin() + static_cast<std::ptrdiff_t>(first), count, nowhere);
        return;
      }
      stretches.push_back({first, count, {rows.begin, rows.end}});
      RowRange last = work.hints.empty() ? RowRange{rows.begin, rows.begin} : work.hints[series];
      for (size_t i = first; i < first + count; ++i) {
        if (!missing.empty() && missing[i]) {
          ranges[i] = {last.begin, last.begin};
          if (aggregates_.holding) held.ranges[i] = ranges[i];
          continue;
        }
        // Nothing is valid in a range that ends before it starts. If it has no length and leaves out its end, that is the time of its start, and the
        // last row before that is valid.
        bool lasts = true, instant = false;
        if (const auto& apart = aggregates_.apart) {
          const auto from = starts[i] * apart->unit + apart->start, to = ends[i] * apart->unit + apart->end;
          lasts = from <= to;
          instant = from == to && !aggregates_.include_end;
        }
        auto begin = aggregates_.start ? Edge(all, rows, starts[i] + *aggregates_.start, aggregates_.include_start || instant, last.begin)
                                       : rows.begin;
        auto end = aggregates_.end ? Edge(all, rows, ends[i] + *aggregates_.end, !aggregates_.include_end, last.end)
                                   : rows.end;
        const bool valid_before = (aggregates_.valid_at_start || (aggregates_.holding && aggregates_.holding->with_valid)) && lasts &&
                                  begin > rows.begin && ValidAtStart(all, rows, begin, starts[i], instant);
        end = std::max(begin, end);
        const RowRange with_valid{begin - valid_before, end};
        ranges[i] = last = aggregates_.valid_at_start ? with_valid : RowRange{begin, end};
        if (const auto& holding = aggregates_.holding) {
          held.ranges[i] = with_valid;
          held.spans[i] = {starts[i] * holding->unit + holding->start.value_or(-kFar), ends[i] * holding->unit + holding->end};
        }
      }
      if (!work.hints.empty()) work.hints[series] = last;
    });
    // Left rows are often in the order of time, and then nearly each one has another series than the one
    // before it. The functions begin anew for each stretch with other right rows.
    const auto place = [](const RangeFunctions::Stretch& s) { return std::pair{s.rows.begin, s.first}; };
    if (!std::ranges::is_sorted(stretches, {}, place)) std::ranges::sort(stretches, {}, place);
  }
  // What the functions do with the rows of their ranges, if they look at more than the two at the ends.
  struct Reading {
    bool any = false;
    bool prepares = false;  // Whether one first looks at all rows that the ranges of a stretch have or that lie between them, as a median does.
    bool walks = false;     // Whether one goes from a range to the next through all rows between them, to count the values that are there.
  };
  Reading WhatFunctionsRead() const {
    Reading read;
    for (const auto& function : aggregates_.functions) {
      switch (function.op) {
        case Op::CountRows: break;
        case Op::FirstValue: case Op::LastValue: case Op::NthValue:
          if (function.ignore_nulls) read = {true, true, true};
          break;
        case Op::CountDistinct: case Op::SumDistinct: case Op::AvgDistinct: case Op::QuantileCont: case Op::QuantileDisc: read.any = read.prepares = true; break;
        default: read.any = true;
      }
    }
    return read;
  }

  // A function steps through all rows that only one of two neighboring ranges of a series has. If the left rows are not in
  // the order of time, or some have no time, that can be most rows of the series for each of them. Then this puts the
  // ranges of each series together and in order, empty ones first, and `places` says where each left row has its result. Where a range shares
  // no row with those before it, a new stretch begins, so nothing looks at the rows between them.
  void OrderRanges(std::pmr::vector<RowRange>& ranges, std::pmr::vector<RangeFunctions::Stretch>& stretches,
                   std::pmr::vector<uint32_t>& places, Held& held) const {
    const auto read = WhatFunctionsRead();
    if (!read.any) return;
    // The stretches of a series stand side by side.
    const auto begins = [&](size_t s) { return !s || stretches[s - 1].rows.begin != stretches[s].rows.begin; };
    const auto for_neighbors = [&](auto visit) {
      for (size_t s = 0; s < stretches.size(); ++s) {
        const auto [first, count, rows] = stretches[s];
        if (!begins(s)) visit(ranges[stretches[s - 1].first + stretches[s - 1].count - 1], ranges[first]);
        for (size_t i = first + 1; i < first + count; ++i) visit(ranges[i - 1], ranges[i]);
      }
    };
    bool back = false, apart = false;
    for_neighbors([&](const RowRange& a, const RowRange& b) {
      back |= (b.begin < a.begin) | (b.end < a.end);
      apart |= b.begin >= a.end;
    });
    if (!back) {  // Each end moves over the rows of a series once.
      if (read.prepares && apart && held.spans.empty()) SplitWhereApart(ranges, stretches);
      return;
    }
    const auto distance = [](size_t a, size_t b) { return a < b ? b - a : a - b; };
    uint64_t steps = 0, rows = ranges.size();
    // From a range to another one without a common row it is no further than through both of them, unless a function walks.
    for_neighbors([&](const RowRange& a, const RowRange& b) {
      const auto between = distance(a.begin, b.begin) + distance(a.end, b.end);
      steps += read.walks ? between : std::min(between, a.end - a.begin + (b.end - b.begin));
    });
    // In order, they step through the rows that they have together. These can be a small part of a long series.
    for (size_t s = 0; s < stretches.size();) {
      RowRange all{SIZE_MAX, 0}, prepared{SIZE_MAX, 0};
      uint64_t each = 0;
      do {
        RowRange own{SIZE_MAX, 0};
        for (const auto& [begin, end] : std::span(ranges).subspan(stretches[s].first, stretches[s].count)) {
          if (begin == end) continue;
          own = {std::min(own.begin, begin), std::max(own.end, end)};
          each += end - begin;
        }
        if (own.begin >= own.end) continue;
        all = {std::min(all.begin, own.begin), std::max(all.end, own.end)};
        if (!read.prepares || (own.begin >= prepared.begin && own.end <= prepared.end)) continue;
        // As FrameFunction::ForEachPreparedRow() does it: each time three times as many rows, up to the whole series. That takes longer than a step.
        const auto more = prepared.begin < prepared.end ? prepared.end - prepared.begin : 0;
        const auto& whole = stretches[s].rows;
        prepared = {own.begin - std::min(more, own.begin - whole.begin), own.end + std::min(more, whole.end - own.end)};
        steps += 4 * (prepared.end - prepared.begin);
      } while (++s < stretches.size() && !begins(s));
      if (each) rows += std::min<uint64_t>(each, all.end - all.begin);
    }
    if (steps <= 4 * rows) return;
    std::pmr::vector<uint32_t> order(resource_.get());
    order.reserve(ranges.size());
    std::pmr::vector<RangeFunctions::Stretch> together(resource_.get());
    for (size_t s = 0; s < stretches.size(); ++s) {
      const auto [first, count, rows] = stretches[s];
      if (begins(s)) together.push_back({order.size(), 0, rows});
      for (size_t i = first; i < first + count; ++i) order.push_back(static_cast<uint32_t>(i));
      together.back().count += count;
    }
    for (const auto& stretch : together) {
      const auto first = order.begin() + static_cast<std::ptrdiff_t>(stretch.first);
      const auto all = std::ranges::subrange(first, first + static_cast<std::ptrdiff_t>(stretch.count));
      // By time both kinds of ranges move forward. One that is empty can be another one with the row that was valid at its start.
      if (!held.spans.empty())
        std::ranges::sort(all, {}, [&](uint32_t i) {
          const auto& [start, end] = held.spans[i];
          return held.ranges[i].begin == held.ranges[i].end ? std::tuple{false, Int128{0}, Int128{0}} : std::tuple{true, start, end};
        });
      else
        std::ranges::sort(all, {}, [&](uint32_t i) {
          const auto [begin, end] = ranges[i];
          return begin == end ? std::tuple{false, size_t{0}, size_t{0}} : std::tuple{true, begin, end};
        });
    }
    std::pmr::vector<RowRange> ordered(ranges.size(), resource_.get());
    places.resize(ranges.size());
    for (size_t i = 0; i < order.size(); ++i) {
      ordered[i] = ranges[order[i]];
      places[order[i]] = static_cast<uint32_t>(i);
    }
    if (put_in_order_) *put_in_order_ += together.size();
    ranges.swap(ordered);
    // A mean over time has its own ranges, which also take the row before.
    if (held.spans.empty()) SplitWhereApart(ranges, together);
    if (!held.spans.empty()) {
      Held in_order(resource_.get());
      for (const auto i : order) in_order.ranges.push_back(held.ranges[i]), in_order.spans.push_back(held.spans[i]);
      held.ranges.swap(in_order.ranges), held.spans.swap(in_order.spans);
    }
    stretches.swap(together);
  }

  // Where a range of a series shares no row with those before it, this begins a new stretch. All stretches then tell only the rows that their ranges
  // have or that lie between two of them with common rows. The ranges of each series are in order.
  void SplitWhereApart(std::span<const RowRange> ranges, std::pmr::vector<RangeFunctions::Stretch>& stretches) const {
    std::pmr::vector<RangeFunctions::Stretch> parts(resource_.get());
    std::optional<RowRange> rows;  // of the last parts, from `open` on
    size_t open = 0;
    const auto close = [&] {
      for (; open < parts.size(); ++open) if (rows) parts[open].rows = *rows;
      rows.reset();
    };
    for (size_t s = 0; s < stretches.size(); ++s) {
      const auto& stretch = stretches[s];
      if (s && stretches[s - 1].rows.begin != stretch.rows.begin) close();
      parts.push_back({stretch.first, 0, stretch.rows});
      for (size_t i = stretch.first; i < stretch.first + stretch.count; ++i) {
        const auto& range = ranges[i];
        if (range.begin != range.end) {
          if (rows && range.begin >= rows->end) {
            auto next = parts.back();
            const bool whole = !next.count;  // All of this stretch lies apart.
            if (whole) parts.pop_back();
            close();
            next.first = i, next.count = 0;
            parts.push_back(next);
          }
          if (!rows) rows = range;
          rows->end = std::max(rows->end, range.end);
        }
        ++parts.back().count;
      }
    }
    close();
    stretches.swap(parts);
  }

  // Whether the row before the first one of a range is the one that was valid at its start.
  bool ValidAtStart(const int64_t* all, SeriesIndex::Range rows, uint32_t begin, Int128 time, bool instant) const {
    const bool there = aggregates_.include_start && !aggregates_.between_units && !instant && begin < rows.end && all[begin] == time + *aggregates_.start;
    return !there && (!aggregates_.oldest || all[begin - 1] >= time + *aggregates_.oldest);
  }

  // The first position after `time`, or the first one at it if `at` is set.
  static uint32_t Edge(const int64_t* all, SeriesIndex::Range rows, Int128 time, bool at, size_t hint) {
    if (time < INT64_MIN) return rows.begin;
    if (time > INT64_MAX) return rows.end;
    // A series that was never searched has no hint yet.
    const auto near = std::clamp(static_cast<uint32_t>(hint), rows.begin, rows.end);
    return at ? SearchTime<true>(all, rows.begin, rows.end, static_cast<int64_t>(time), near)
              : SearchTime<false>(all, rows.begin, rows.end, static_cast<int64_t>(time), near);
  }

  static constexpr Int128 kFar = kInt128Max / 4;  // Before all times.
  const RangeAggregates& aggregates_;
  const unsigned block_bits_;
  const size_t chunk_rows_, max_hints_;
  std::atomic<size_t>* const put_in_order_;
  Schema inputs_;
  std::pmr::vector<std::optional<Batch>> ordered_;
  std::pmr::vector<Batch> batches_;  // By position, if that is not the source order.
  std::pmr::vector<size_t> starts_;  // The first position of each batch.
};

std::optional<Int128> Distance(const FrameEdge& edge) {
  if (edge.kind == FrameEdge::Unbounded) return {};
  if (edge.kind == FrameEdge::Offset && (edge.months || edge.beyond))
    throw EngineError(ErrorCode::Invalid, "the range of a window join must have a fixed length, not months");
  // No two times lie further apart than UINT64_MAX, so all that is longer reaches none.
  constexpr auto out_of_reach = Int128{UINT64_MAX} + 1;
  return std::clamp(edge.distance, -out_of_reach, out_of_reach);
}

struct Limit {
  std::optional<Int128> distance;
  bool included;
  bool between_units = false;
};
// A limit in the unit of the time. One that lies between two units excludes neither of them.
Limit BindLimit(const FrameBound& bound, bool included, bool start, const Type& type) {
  if (!bound.offset) return {{}, true};
  WindowFrame both;  // Rounds up as a start, and down as an end.
  both.start = both.end = bound;
  const auto edges = BindFrame(both, {&type, 1});
  const auto up = Distance(edges->start), down = Distance(edges->end);
  return {start ? up : down, included || up != down, up != down};
}
}  // namespace

void NeedSecondColumns(const RangeAggregates& all, std::span<uint8_t> needed) {
  for (const auto& function : all.functions)
    if (needed[function.column] && HasSecondColumn(function.op)) needed[function.by] = 1;
}

std::shared_ptr<const RangeAggregates> KeepAggregates(const RangeAggregates& all, std::span<const size_t> columns) {
  auto kept = std::make_shared<RangeAggregates>(all);
  kept->functions.clear();
  for (const auto column : columns) {
    if (column >= all.functions.size()) break;
    auto& function = kept->functions.emplace_back(all.functions[column]);
    function.column = kept->functions.size() - 1;
    if (HasSecondColumn(function.op)) function.by = static_cast<size_t>(std::ranges::find(columns, function.by) - columns.begin());
  }
  return kept;
}

RangeInputs BindRangeInputs(const BoundPlan& right, const std::vector<std::string>& keys, const std::string& time,
                            const std::vector<Expr>& aggregates, const TimeRange& range, const std::optional<FrameBound>& held_until) {
  // The functions are those of a window over the right rows, with the same types and checks.
  WindowFrame frame;
  // They do not depend on where a range ends that a row says by itself.
  const bool starts_at_moment = IsMoment(range.start), ends_at_moment = IsMoment(range.end);
  const FrameBound none;
  const auto &range_start = starts_at_moment ? none : range.start, &range_end = ends_at_moment ? none : range.end;
  frame.start = range_start;
  frame.end = range_end;
  // Inside, each result gets a name that no column of the right input has. An aggregate may well be called
  // like the column that it reads.
  std::vector<Expr> renamed;
  std::vector<std::string> output_names;
  // Computes what the functions read together with the right rows, and not in a stage of its own.
  std::vector<Expr> columns;
  bool over_time = false;
  for (const auto& field : right.schema.fields) columns.push_back(Col(field.name));
  for (const auto& expression : aggregates) {
    const auto& node = ExprAccess::Get(expression);
    if (node.op != Op::Alias || node.name.empty())
      throw EngineError(ErrorCode::Invalid, "the aggregates of a window join require an alias");
    // The others need the current row, and a left row is none of the right rows.
    if (!ReadsRange(node.left->op))
      throw EngineError(ErrorCode::Invalid, "a window join takes aggregates, first_value, last_value, nth_value and time_mean");
    output_names.push_back(node.name);
    auto name = "aggregate" + std::to_string(renamed.size());
    const auto& taken = right.schema.fields;
    while (std::ranges::find(taken, name, &Field::name) != taken.end()) name += '_';
    auto function = *node.left;
    if (function.op == Op::TimeMean) over_time = function.value = 1;
    const auto as_column = [&](TreePtr<const ExprNode>& value, const char* which) {
      if (!value || value->op == Op::Column) return;
      auto input = which + name;
      while (std::ranges::find(taken, input, &Field::name) != taken.end()) input += '_';
      columns.push_back(ExprAccess::Make(*value).Alias(input));
      value = std::make_shared<const ExprNode>(ExprAccess::Get(Col(input)));
    };
    as_column(function.left, "input of ");
    if (HasSecondColumn(function.op)) as_column(function.op == Op::FirstKept && function.fields.size() == 1 ? function.fields[0].second : function.right, "second input of ");
    renamed.push_back(ExprAccess::Make(std::move(function)).Alias(std::move(name)));
  }
  const auto windowed = BindWindow(BindSelect(right, columns), keys, {{time}}, renamed, frame);
  const auto& bound = *windowed.upstream->window;
  const auto& source = *windowed.upstream->upstream->upstream;  // Below the sort, with the values as columns.
  const auto& output = windowed.schema.fields;
  const auto first_output = output.size() - bound.functions.size();
  const auto type = source.schema.fields[bound.keys.back().column].type;
  RangeInputs result;
  auto start = BindLimit(range_start, range.include_start, true, type), end = BindLimit(range_end, range.include_end, false, type);
  if (starts_at_moment) start = {0, range.include_start};
  if (ends_at_moment) end = {0, range.include_end};
  result.aggregates.start = start.distance;
  result.aggregates.end = end.distance;
  result.aggregates.include_start = start.included;
  result.aggregates.include_end = end.included;
  // The bounds as they were given. Rounded to the unit of the time, two of them between the same units would change places.
  auto exact = ReadExactly({&range_start, &range_end, &range.valid_for, held_until ? &*held_until : &range_end}, type);
  if (starts_at_moment) exact.distances[0] = 0;
  if (ends_at_moment) exact.distances[1] = 0;
  if (ends_at_moment && !held_until) exact.distances[3] = 0;
  const auto &from = exact.distances[0], &to = exact.distances[1], &age = exact.distances[2];
  const bool apart = from && to && (starts_at_moment || ends_at_moment);
  if ((over_time || range.valid_at_start) && exact.unit > DecimalPower(18))
    throw EngineError(ErrorCode::NotImplemented, "a window join that needs the row before the range takes bounds with up to 18 digits after the point");
  if (over_time) {
    if (!to) throw EngineError(ErrorCode::Invalid, "a mean over time needs an end of the range, because the last value holds until then");
    if (type.is_date()) throw EngineError(ErrorCode::NotImplemented, "a mean over time is not supported for a time that is a date");
    result.aggregates.holding = {exact.unit, from, {}, *exact.distances[3], from && (apart || *to >= *from)};
  }
  if (from && (over_time || range.valid_at_start)) {
    result.aggregates.between_units = start.between_units;
    if (apart) result.aggregates.apart = {exact.unit, *from, *to};
    // The end leaves out all rows at its time. If the range has no length, that is the time of its start, and the last row before that is valid.
    else if (to == from && !range.include_end) result.aggregates.include_start = result.aggregates.between_units = true;
  }
  if (range.valid_at_start) {
    if (!start.distance) throw EngineError(ErrorCode::Invalid, "a range without a start has no row that is valid at it: it takes in all rows before its end");
    // Nothing is valid in a range that ends before it starts.
    result.aggregates.valid_at_start = !to || apart || *to >= *from;
    if (BindLimit(range.valid_for, true, false, type).distance) {
      if (*age < 0) throw EngineError(ErrorCode::Invalid, "a row is valid for a length of time that is not negative");
      result.aggregates.oldest = exact.Up(*from - *age);
      if (over_time) result.aggregates.holding->valid_for = age;
    }
  }

  // If the values are computed by a projection, this picks its columns there, and is no stage of its own.
  const bool fused = !source.aggregate && !source.ExtendsRows() && !source.single_row && source.order.empty() &&
                     !source.row_limit && source.distinct == BoundPlan::Distinct::None;
  auto inputs = fused ? source : BindInput(source.schema);
  if (!fused) inputs.upstream = std::make_shared<BoundPlan>(source);
  auto values = std::exchange(inputs.values, {});
  inputs.schema.fields.clear();
  const auto add = [&](size_t column, std::string name) {
    inputs.values.push_back(values[column]);
    inputs.schema.fields.push_back({std::move(name), source.schema.fields[column].type, source.schema.fields[column].nullable, {}});
  };
  for (const auto& function : bound.functions) {
    const auto i = result.aggregates.functions.size();
    // A function without an input still gets a column, so that columns and functions stay pairs.
    add(function.op == Op::CountRows ? bound.keys.back().column : function.column, "value" + std::to_string(i));
    result.aggregates.functions.push_back(function);
    result.aggregates.functions.back().column = i;
  }
  std::map<size_t, size_t> seconds;  // Two functions can compare the same values.
  for (auto& function : result.aggregates.functions) {
    if (!HasSecondColumn(function.op)) continue;
    const auto [at, added] = seconds.try_emplace(function.by, inputs.values.size());
    if (added) add(function.by, "second" + std::to_string(at->second));
    function.by = at->second;
  }
  for (size_t k = 0; k < bound.keys.size(); ++k) {
    result.keys.push_back("key" + std::to_string(k));
    add(bound.keys[k].column, result.keys.back());
  }
  for (size_t i = 0; i < output_names.size(); ++i) {
    result.outputs.push_back(output[first_output + i]);
    result.outputs.back().name = output_names[i];
    result.nested.emplace_back();
    const auto* value = windowed.values[first_output + i].get();
    if (value->op == Op::DecodeKey) result.nested.back() = std::exchange(result.outputs.back().type, Type::LargeBinary());
    if (value->op == Op::Cast) {  // LengthFromTicks()
      while (value->op == Op::Cast) value = value->left.get();
      result.nested.back() = std::exchange(result.outputs.back().type, value->type);
    }
  }
  result.plan = std::move(inputs);
  return result;
}

bool IsMoment(const FrameBound& bound) { return bound.offset && bound.unit.empty() && Contains(ExprAccess::Get(*bound.offset), [](Op op) { return op == Op::Column; }); }

std::shared_ptr<const JoinPlan> BindWindowJoin(JoinChild left, JoinChild right, std::vector<std::string> left_keys, std::string left_time,
                                               const std::optional<std::string>& start, const std::optional<std::string>& end, RangeInputs inputs) {
  const auto& columns = left.plan->schema.fields;
  const auto& time = std::ranges::find(right.plan->schema.fields, inputs.keys.back(), &Field::name)->type;
  const auto moment = [&](const std::optional<std::string>& name, const char* which) -> std::optional<size_t> {
    if (!name) return {};
    const auto at = static_cast<size_t>(std::ranges::find(columns, *name, &Field::name) - columns.begin());
    if (at == columns.size()) throw EngineError(ErrorCode::Invalid, "unknown column '" + *name + "'");
    if (columns[at].type != time)
      throw EngineError(ErrorCode::Type, std::string("the ") + which + " of the range has the type " + columns[at].type.ToString() + ", and the time on the right has " + time.ToString() +
                                             ": a column is the moment itself, so for a distance write for example ts - lookback");
    return at;
  };
  auto from = moment(start, "start"), to = moment(end, "end");
  // An end that is a distance, or no end beside a time, counts from the time of the row. Without that one all counts from what is there.
  if (left_time.empty()) {
    if ((!from && inputs.aggregates.start) || (!to && inputs.aggregates.end) || (!from && !to))
      throw EngineError(ErrorCode::Invalid, "a window join needs the time of the left rows, unless each end of the range is one of their columns or is open");
    left_time = from ? *start : *end;
  }
  if (from && !inputs.aggregates.end) to = from;
  if (to && !inputs.aggregates.start) from = to;
  left_keys.push_back(std::move(left_time));
  if (left_keys.size() != inputs.keys.size())
    throw EngineError(ErrorCode::Invalid, "a window join needs as many keys on the left as on the right");
  // The columns of the right input are private, so whatever the left ones are called is fine.
  const auto collides = [&](const std::string& suffix) {
    return std::ranges::any_of(right.plan->schema.fields, [&](const Field& field) {
      return std::ranges::find(left.plan->schema.fields, field.name + suffix, &Field::name) != left.plan->schema.fields.end();
    });
  };
  std::string suffix = "_right";
  while (collides(suffix)) suffix += '_';
  auto plan = std::make_shared<JoinPlan>(*BindJoin(std::move(left), std::move(right), left_keys, inputs.keys, JoinType::Left, {}, suffix));
  AsofMatch match{plan->left_keys.back(), plan->right_keys.back(), false, false, {},
                  std::make_shared<const RangeAggregates>(std::move(inputs.aggregates)), from, to};
  plan->left_keys.pop_back();
  plan->right_keys.pop_back();
  CheckSeriesTypes(plan->right.plan->schema, {plan->right_keys, match.right_time});
  plan->asof = std::move(match);
  plan->schema = plan->left.plan->schema;
  for (auto& field : inputs.outputs) plan->schema.fields.push_back(std::move(field));
  (void)BindInput(plan->schema);  // Rejects names that are there twice.
  return plan;
}

Invocation MakeWindowJoinPipeline(std::shared_ptr<const JoinPlan> plan, std::shared_ptr<OutputState> left,
    std::shared_ptr<OutputState> right, std::shared_ptr<OutputState> output,
    std::shared_ptr<std::atomic<bool>> built, size_t contexts, std::shared_ptr<LeftFirst> left_first) {
  auto make = [plan = std::move(plan), contexts, steps = series_step_rows, block_bits = window_frame_block_bits](
                  std::shared_ptr<BudgetResource> resource, std::shared_ptr<QueryBudget> budget) {
    return std::allocate_shared<WindowJoin>(ResourceAllocator<WindowJoin>(resource), resource, budget, *plan, contexts,
                                            steps, block_bits);
  };
  return RunSeriesProbe(std::move(make), std::move(left), std::move(right), std::move(output), std::move(built), std::move(left_first));
}
}  // namespace quixote::detail
