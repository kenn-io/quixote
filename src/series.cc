// SPDX-License-Identifier: MIT
#include "series.h"
#include <algorithm>
#include <atomic>
#include <optional>
#include <vector>
#include "temporal.h"

namespace quixote::detail {
std::optional<int64_t> NextInCalendar(int64_t value, CalendarStep step) {
  constexpr int64_t kDay = 86'400'000'000;
  const auto next = AddMonths(value, step.months, kDay) + step.micros;
  if (next < INT64_MIN || next > INT64_MAX) return std::nullopt;
  return static_cast<int64_t>(next);
}

uint64_t SeriesLength(int64_t start, int64_t stop, int64_t step, bool with_stop) {
  if (!step) return 0;
  const auto distance = step > 0 ? Int128{stop} - start : Int128{start} - stop;
  // The last value lies at `distance`, or before it.
  const auto reach = with_stop ? distance : distance - 1;
  if (reach < 0) return 0;
  return static_cast<uint64_t>(std::min<Int128>(reach / (step > 0 ? Int128{step} : -Int128{step}) + 1, UINT64_MAX));
}

namespace {
constexpr uint64_t kPartRows = 1U << 17;

struct Bounds {
  int64_t first, step, last;
  uint64_t rows;
  // With steps of months, each value depends on the one before it. These are the first
  // values of the parts, and `step` is not used.
  std::vector<int64_t> parts;
  CalendarStep calendar{};

  // Wraps on the way to a value that fits.
  int64_t At(uint64_t row) const {
    return static_cast<int64_t>(static_cast<uint64_t>(first) + row * static_cast<uint64_t>(step));
  }
};

class State final : public ScanState {
 public:
  State(const Bounds& bounds, std::shared_ptr<QueryBudget> budget, const ScanProjection& projection, size_t contexts)
      : bounds_(bounds), budget_(std::move(budget)), outputs_(projection.outputs.size()),
        first_(projection.filtering ? projection.filters.size() : outputs_), contexts_(contexts) {}

  ScanResult Next(QueryState&, size_t index, uint64_t max_rows, ScanWork&) override {
    auto& c = contexts_[index];
    if (c.next == c.end) {
      const uint64_t part = next_part_.fetch_add(1, std::memory_order_relaxed);
      if (part >= bounds_.rows / kPartRows + 1) return {ScanStatus::Finished, {}, 0, 0};
      c.next = part * kPartRows;
      c.end = c.next + std::min(kPartRows, bounds_.rows - c.next);
      if (c.next == c.end) return {ScanStatus::Finished, {}, 0, 0};
      if (!bounds_.parts.empty()) c.value = bounds_.parts[part];
    }
    const uint64_t begin = c.next, rows = std::min(max_rows, c.end - begin);
    c.next += rows;
    c.columns.clear();
    if (const size_t count = std::max(first_, outputs_)) {
      auto values = MutableBuffer::Allocate(budget_, rows * sizeof(int64_t));
      auto* out = reinterpret_cast<int64_t*>(values.data());
      if (bounds_.parts.empty()) {
        for (uint64_t i = 0; i < rows; ++i) out[i] = bounds_.At(begin + i);
      } else {
        for (uint64_t i = 0; i < rows; ++i) {
          out[i] = c.value;
          c.value = NextInCalendar(c.value, bounds_.calendar).value_or(0);  // Nothing only after the last one.
        }
      }
      c.columns.assign(count, Column{std::move(values).Freeze()});
    }
    return {ScanStatus::Ready, std::span(c.columns).first(first_), rows, begin};
  }

  std::optional<uint64_t> NextOrdinal(size_t index) const override {
    const auto& c = contexts_[index];
    if (c.next != c.end) return c.next;
    const uint64_t begin = next_part_.load(std::memory_order_relaxed) * kPartRows;
    return begin < bounds_.rows ? begin : no_more_rows;
  }

  std::optional<std::span<const Column>> BorrowOutput(size_t index, uint32_t) override { return Outputs(index); }
  ScanOutput Hydrate(size_t index, uint32_t rows, std::span<const uint32_t> selection) override {
    return {Outputs(index), selection.size() == rows};
  }

 private:
  struct alignas(64) Context {
    uint64_t next = 0, end = 0;  // The rows left of the part it has claimed.
    int64_t value = 0;           // The next one, with steps of months.
    std::vector<Column> columns;
  };
  std::span<const Column> Outputs(size_t index) const { return std::span(contexts_[index].columns).first(outputs_); }

  const Bounds& bounds_;  // The plan's, which outlives the scan.
  const std::shared_ptr<QueryBudget> budget_;
  const size_t outputs_;
  const size_t first_;  // The columns that Next returns: the filter's, or the outputs without one.
  std::atomic<uint64_t> next_part_{0};
  std::vector<Context> contexts_;
};

class Plan final : public ScanPlan {
 public:
  Plan(std::string name, Type type, Bounds bounds)
      : schema_{{{std::move(name), type, false, {}}}, {}}, bounds_(std::move(bounds)) {}
  const Schema& schema() const override { return schema_; }
  const char* ProfileName() const override { return "Series"; }
  std::optional<uint64_t> EstimatedRows() const override { return bounds_.rows; }
  std::optional<ScanFilterEstimate> EstimateScan(std::span<const std::shared_ptr<const BoundExpr>>,
                                                 const std::vector<bool>& /*wanted*/, size_t /*most_groups*/) const override {
    ScanFilterEstimate estimate{bounds_.rows, bounds_.rows, 1, 1, {}};
    auto& column = estimate.columns.emplace_back();
    column.null_count = 0;
    if (bounds_.rows) {
      const auto [low, high] = std::minmax({bounds_.first, bounds_.last});
      column.has_int_bounds = column.has_total_bounds = true;
      column.min_int = column.total_min_int = low;
      column.max_int = column.total_max_int = high;
    }
    return estimate;
  }
  std::unique_ptr<ScanState> Open(std::shared_ptr<QueryBudget> budget, const ScanProjection& projection, size_t contexts,
                                  std::span<const ScanKeyFilter>) const override {
    return std::make_unique<State>(bounds_, std::move(budget), projection, contexts);
  }

 private:
  const Schema schema_;
  const Bounds bounds_;
};
}  // namespace

std::shared_ptr<ScanPlan> MakeSeries(std::string name, Type type, int64_t first, int64_t step, uint64_t rows) {
  Bounds bounds{first, step, first, rows, {}};
  if (rows) bounds.last = bounds.At(rows - 1);
  return std::make_shared<Plan>(std::move(name), std::move(type), std::move(bounds));
}

std::shared_ptr<ScanPlan> MakeCalendarSeries(std::string name, Type type, int64_t first, CalendarStep step,
                                             int64_t stop, bool with_stop) {
  Bounds bounds{first, 0, first, 0, {}, step};
  const bool up = step.months > 0;
  // The longest one has 7 million months, so counting them takes no time worth saving.
  for (std::optional<int64_t> value = first;
       value && (up ? *value < stop : *value > stop) | (with_stop && *value == stop); value = NextInCalendar(*value, step)) {
    if (bounds.rows++ % kPartRows == 0) bounds.parts.push_back(*value);
    bounds.last = *value;
  }
  return std::make_shared<Plan>(std::move(name), std::move(type), std::move(bounds));
}
}  // namespace quixote::detail
