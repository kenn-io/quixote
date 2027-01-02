// SPDX-License-Identifier: MIT
#include "table_source.h"
#include "cancel_token.h"
#include "kernels_ext.h"
#include "memory.h"
#include "pipeline.h"
#include "scan_predicate.h"
#include "stack_guard.h"
#include "value.h"
#include "quixote/error.h"
#include <algorithm>
#include <bit>
#include <cmath>
#include <limits>
#include <map>
#include <mutex>
#include <string>
#include <utility>

namespace quixote::detail {
namespace {
std::string Describe(const Schema& schema, std::size_t column) {
  if (column >= schema.fields.size()) return "missing";
  const auto& field = schema.fields[column];
  return "'" + field.name + "' " + field.type.ToString() + (field.nullable ? "" : " not null");
}

struct Limits { int64_t low, high; };
// The smallest and largest number of an integer, date, or timestamp type other than UInt64.
Limits LimitsOf(Type type) {
  const auto bits = type.is_date() || type.id() == TypeId::Timestamp ? ValueBitWidth(type) : type.integer_bits();
  if (type.is_unsigned_integer()) return {0, (int64_t{1} << bits) - 1};
  const int64_t high = INT64_MAX >> (64 - bits);
  return {-high - 1, high};
}

struct FloatEnd {
  double value;
  bool inclusive;
};

// Range of a Float32 or Float64 column in Quixote's float order: -inf < finite < +inf < NaN, with -0.0 == 0.0.
// NaN bounds are canonicalized to +inf (x >= NaN <=> x > +inf; x < NaN <=> x <= +inf), and -0.0 to 0.0,
// so emitted Bound::value is never NaN or -0.0.
struct FloatLimits {
  std::optional<FloatEnd> low;   // Empty means -inf inclusive (no lower bound).
  std::optional<FloatEnd> high;  // Empty means NaN inclusive (no upper bound).
  bool empty = false;

  void TightenLow(double v, bool inclusive) {
    if (empty) return;
    if (std::isnan(v)) {
      if (!inclusive) { empty = true; return; }
      v = std::numeric_limits<double>::infinity();
      inclusive = false;
    } else if (v == 0.0) {
      v = 0.0;
    } else if (v == -std::numeric_limits<double>::infinity() && inclusive) {
      return;
    }
    if (!low || v > low->value || (v == low->value && !inclusive)) low = {v, inclusive};
  }

  void TightenHigh(double v, bool inclusive) {
    if (empty) return;
    if (std::isnan(v)) {
      if (inclusive) return;
      v = std::numeric_limits<double>::infinity();
      inclusive = true;
    } else if (v == 0.0) {
      v = 0.0;
    } else if (v == -std::numeric_limits<double>::infinity() && !inclusive) {
      empty = true;
      return;
    }
    if (!high || v < high->value || (v == high->value && !inclusive)) high = {v, inclusive};
  }

  bool NonEmpty(bool float32) const {
    if (empty) return false;
    if (!low || !high) return true;
    if (low->value > high->value || (low->value == high->value && (!low->inclusive || !high->inclusive))) return false;
    if (!low->inclusive && !high->inclusive) {
      const double next = float32 ? static_cast<double>(std::nextafter(static_cast<float>(low->value),
                                                                       std::numeric_limits<float>::infinity()))
                                  : std::nextafter(low->value, std::numeric_limits<double>::infinity());
      if (next >= high->value) return false;
    }
    return true;
  }
};

void TightenFloat32Low(FloatLimits& lim, double v, bool inclusive) {
  if (std::isnan(v) || std::isinf(v)) return lim.TightenLow(v, inclusive);
  constexpr double kMin = std::numeric_limits<float>::lowest();
  constexpr double kMax = std::numeric_limits<float>::max();
  if (v > kMax) return lim.TightenLow(std::numeric_limits<double>::infinity(), true);
  if (v < kMin) return lim.TightenLow(kMin, true);
  const float f = static_cast<float>(v);
  const double d = static_cast<double>(f);
  if (d == v) return lim.TightenLow(d, inclusive);
  const float ceil_f = d < v ? std::nextafter(f, std::numeric_limits<float>::infinity()) : f;
  lim.TightenLow(static_cast<double>(ceil_f), true);
}

void TightenFloat32High(FloatLimits& lim, double v, bool inclusive) {
  if (std::isnan(v) || std::isinf(v)) return lim.TightenHigh(v, inclusive);
  constexpr double kMin = std::numeric_limits<float>::lowest();
  constexpr double kMax = std::numeric_limits<float>::max();
  if (v > kMax) return lim.TightenHigh(kMax, true);
  if (v < kMin) return lim.TightenHigh(-std::numeric_limits<double>::infinity(), true);
  const float f = static_cast<float>(v);
  const double d = static_cast<double>(f);
  if (d == v) return lim.TightenHigh(d, inclusive);
  const float floor_f = d > v ? std::nextafter(f, -std::numeric_limits<float>::infinity()) : f;
  lim.TightenHigh(static_cast<double>(floor_f), true);
}

Value MakeFloatValue(Type type, double value) {
  if (type == Type::Float32) return ValueAccess::Make(type, std::bit_cast<int32_t>(static_cast<float>(value)));
  return ValueAccess::Make(type, std::bit_cast<int64_t>(value));
}

void CheckSchema(const Schema& expected, const Schema& actual) {
  if (actual == expected) return;
  std::string message = "table source schema differs from the requested columns";
  for (std::size_t i = 0; i < std::max(expected.fields.size(), actual.fields.size()); ++i) {
    const auto want = Describe(expected, i), got = Describe(actual, i);
    if (want == got) continue;
    throw EngineError(ErrorCode::Type, message + ": column " + std::to_string(i) + " is " + got +
                                           ", expected " + want);
  }
  throw EngineError(ErrorCode::Type, message + " in its metadata");
}

std::optional<Batch> ReadNext(BatchSource& source, SourceRead* read) {
  const ApplicationCall call;
  if (read && (read->reader_checks || !read->keys.empty()))
    if (auto* special = dynamic_cast<QueryReads*>(&source)) return special->NextForQuery(*read);
  return source.Next();
}

class OpenedSource final : public BatchSource {
 public:
  OpenedSource(Schema schema, ScanRequest request, std::shared_ptr<const OpenSource> open,
               std::shared_ptr<const SourceBounds> bounds)
      : schema_(std::move(schema)), request_(std::move(request)), bounds_(std::move(bounds)), open_(std::move(open)) {}
  const Schema& schema() const override { return schema_; }

  std::optional<Batch> Next() override { return Read(nullptr); }
  std::optional<Batch> Read(const QueryState* query, SourceRead* read = nullptr) {
    if (!open_) return {};
    std::optional<Batch> batch;
    try {
      if (!source_ && !Open(query)) {
        Drop(query);
        return {};
      }
      batch = ReadNext(*source_, read);
      if (batch) CheckSchema(schema_, batch->schema());
    } catch (...) {
      Drop(query, true);
      throw;
    }
    if (!batch) Drop(query);
    return batch;
  }

  void RequestCancel() noexcept override {
    // Next() can end the read while the host handles this call. As in Drop().
    CancelledTokens to_tell;
    std::shared_ptr<const OpenSource> open;
    std::shared_ptr<BatchSource> source;
    {
      std::lock_guard lock(mutex_);
      if (std::exchange(cancelled_, true)) return;
      cancel_.Cancel(to_tell);
      open = open_;
      source = source_;
    }
    to_tell.Tell();
    if (source) source->RequestCancel();
  }

 private:
  // A cancel marks the query before RequestCancel() comes here, which can be on a busy thread.
  void CheckCancelled(const QueryState* query) const {
    if (cancelled_ || (query && query->IsTerminal())) throw EngineError(ErrorCode::Cancelled, "table source cancelled");
  }

  // Puts what the joins know about their keys into the filters. Returns false if no row can match.
  bool AddBounds(ScanRequest& request) const {
    if (!bounds_) return true;
    if (bounds_->no_rows) return false;
    for (const auto& key : bounds_->keys) {
      const auto column = request.columns[key.column];
      auto filter = std::ranges::lower_bound(request.filters, column, {}, &ScanRequest::Filter::column);
      if (filter == request.filters.end() || filter->column != column) filter = request.filters.insert(filter, {column});
      const auto& type = schema_.fields[key.column].type;
      // The keys can have a larger type than the column.
      const auto limits = LimitsOf(type);
      const auto low = std::max(key.low, filter->min ? filter->min->value.as_int64() : limits.low);
      const auto high = std::min(key.high, filter->max ? filter->max->value.as_int64() : limits.high);
      // A null matches no key.
      if (low > high || filter->nulls == ScanRequest::Filter::Nulls::Only) return false;
      filter->nulls = ScanRequest::Filter::Nulls::None;
      if (low > limits.low) filter->min = {ValueAccess::Make(type, low)};
      if (high < limits.high) filter->max = {ValueAccess::Make(type, high)};
    }
    return true;
  }

  // Returns false if the query needs no row of the table.
  bool Open(const QueryState* query) {
    {
      std::lock_guard lock(mutex_);
      CheckCancelled(query);
    }
    auto request = request_;
    if (!AddBounds(request)) return false;
    request.cancel = cancel_.token();
    auto source = [&] {
      const ApplicationCall call;
      return (*open_)(request);
    }();
    if (!source) throw EngineError(ErrorCode::Invalid, "table source returned no batch source");
    if (!Input::Claim(*source))
      throw EngineError(ErrorCode::Invalid, "table source returned a batch source that is already in use");
    CheckSchema(schema_, source->schema());
    // A cancel that came during the open found no source to pass on to. Either
    // this check sees it, or it sees the source.
    std::lock_guard lock(mutex_);
    CheckCancelled(query);
    source_ = std::move(source);
    return true;
  }

  // Ends the read. The host's destructors run without the lock, the source's
  // before those of the captures of `open`, which it may refer to.
  // `failed` says that this ends the query too.
  void Drop(const QueryState* query, bool failed = false) noexcept {
    CancelledTokens to_tell;
    std::shared_ptr<const OpenSource> open;
    std::shared_ptr<BatchSource> source;
    {
      std::lock_guard lock(mutex_);
      open.swap(open_);
      source.swap(source_);
      // RequestCancel() can still be on its way here, and finds nobody then.
      if (failed || (query && query->IsTerminal())) cancel_.Cancel(to_tell);
      else cancel_.End(to_tell);
    }
    to_tell.Tell();
  }

  const Schema schema_;
  const ScanRequest request_;
  const std::shared_ptr<const SourceBounds> bounds_;
  // Next() alone changes these two. It reads them without the lock, since the
  // engine makes one call at a time.
  std::shared_ptr<const OpenSource> open_;
  std::shared_ptr<BatchSource> source_;
  std::mutex mutex_;  // Guards cancelled_ and changes to open_ and source_.
  bool cancelled_ = false;
  CancelSource cancel_;  // For the host. It ends with the read.
};
}  // namespace

std::vector<ScanRequest::Filter> FilterHints(const Schema& schema, const BoundPlan& plan) {
  using Nulls = ScanRequest::Filter::Nulls;
  struct Conditions {
    std::optional<Limits> limits;
    std::optional<FloatLimits> float_limits;
    bool null = false, not_null = false;
    std::vector<Value> one_of, none_of;
  };
  std::map<std::size_t, Conditions> columns;
  // BindIntegerRange takes the width from the type of an integer or date column
  // and only computes an address in its data, so columns without data will do.
  const std::vector<Column> no_data(schema.fields.size());
  const auto add_text = [&](const BoundExpr& expr) {
    const auto text = StringPredicate::Bind(expr);
    if (!text || (text->expr->op != Op::Equal && text->expr->op != Op::NotEqual)) return;
    auto& conditions = columns[text->column];
    const auto& literal = text->expr->left->op == Op::Literal ? *text->expr->left : *text->expr->right;
    const auto value = ValueAccess::Make(schema.fields[text->column].type, 0, literal.text);
    if ((text->expr->op == Op::Equal) != text->negate) {
      // Two different values contradict each other. Either alone is still true of every row that passes.
      if (conditions.one_of.empty()) conditions.one_of.push_back(value);
    } else if (std::ranges::find(conditions.none_of, value) == conditions.none_of.end()) {
      conditions.none_of.push_back(value);
    }
  };
  const auto add_null = [&](const BoundExpr& expr) {
    const auto* test = &expr;
    bool negate = false;
    for (; test->op == Op::Not; test = test->left.get()) negate = !negate;
    if ((test->op != Op::IsNull && test->op != Op::IsNotNull) || test->left->op != Op::Column) return;
    auto& conditions = columns[test->left->column];
    ((test->op == Op::IsNull) != negate ? conditions.null : conditions.not_null) = true;
  };
  const auto add_float = [&](const BoundExpr& expr) {
    if (expr.op != Op::Less && expr.op != Op::LessEqual && expr.op != Op::Equal && expr.op != Op::Between) return;
    const auto* field = expr.left.get();
    const auto* literal = expr.right.get();
    const bool reversed = field->op == Op::Literal && expr.op != Op::Between;
    if (reversed) std::swap(field, literal);
    if (literal->op != Op::Literal || !literal->type.is_floating() ||
        (expr.op == Op::Between && (expr.otherwise->op != Op::Literal || !expr.otherwise->type.is_floating())))
      return;
    if (field->op == Op::Cast && field->type == Type::Float64 && field->left->type == Type::Float32)
      field = field->left.get();
    if (field->op != Op::Column || !field->type.is_floating()) return;
    const auto read = [](const BoundExpr& lit) {
      return lit.type == Type::Float32 ? static_cast<double>(std::bit_cast<float>(static_cast<int32_t>(lit.value)))
                                       : std::bit_cast<double>(lit.value);
    };
    const bool narrow = field->type == Type::Float32;
    auto& limits = columns[field->column].float_limits;
    if (!limits) limits.emplace();
    const auto low = [&](double v, bool inc) {
      if (narrow) TightenFloat32Low(*limits, v, inc);
      else limits->TightenLow(v, inc);
    };
    const auto high = [&](double v, bool inc) {
      if (narrow) TightenFloat32High(*limits, v, inc);
      else limits->TightenHigh(v, inc);
    };
    const double v = read(*literal);
    if (expr.op == Op::Between) {
      double lo = v, hi = read(*expr.otherwise);
      if (expr.value && FloatCompare(lo, hi) > 0) std::swap(lo, hi);
      low(lo, true);
      high(hi, true);
    } else if (expr.op == Op::Equal) {
      low(v, true);
      high(v, true);
    } else if (reversed) {
      low(v, expr.op == Op::LessEqual);
    } else {
      high(v, expr.op == Op::LessEqual);
    }
  };
  auto add = [&](auto&& self, const BoundExpr& expr) -> void {
    CheckStack();
    if (expr.op == Op::And) {
      self(self, *expr.left);
      self(self, *expr.right);
      return;
    }
    add_text(expr);
    add_null(expr);
    add_float(expr);
    if (expr.op == Op::NotEqual) return;  // Two ranges.
    // A zero width says that no value of the type passes. Any range holds then.
    const auto bound = BindIntegerRange(expr, no_data, 0);
    if (!bound || !bound->width) return;
    std::size_t column = 0;
    VisitColumnRefs(expr, [&](std::size_t c) { column = c; });
    const auto& type = schema.fields[column].type;
    // Values of UInt64 need not fit the ends of a range, and zoned timestamps are omitted.
    const bool unzoned_ts = type.id() == TypeId::Timestamp && type.timezone().empty();
    if ((!type.integer_bits() && !type.is_date() && !unzoned_ts) || type == Type::UInt64) return;
    auto& limits = columns[column].limits;
    if (!limits) limits = LimitsOf(type);
    limits->low = std::max(limits->low, static_cast<int64_t>(bound->lower));
    limits->high = std::min(limits->high, static_cast<int64_t>(bound->lower + bound->extent));
  };
  // A row reaches a filter once it has passed those before it.
  for (const auto& predicate : plan.predicates) {
    if (!IsNonThrowingScanExpr(*predicate, Overflow::AllMayHide)) break;
    add(add, *predicate);
  }
  std::vector<ScanRequest::Filter> filters;
  for (auto& [column, conditions] : columns) {
    // One value that a text must have says more than those it must not, and cannot contradict them then.
    if (!conditions.one_of.empty()) conditions.none_of.clear();
    ScanRequest::Filter filter{column, Nulls::Any, {}, {}, std::move(conditions.one_of), std::move(conditions.none_of)};
    const auto& type = schema.fields[column].type;
    if (const auto& limits = conditions.limits; limits && limits->low <= limits->high) {
      const auto all = LimitsOf(type);
      if (limits->low > all.low) filter.min = {ValueAccess::Make(type, limits->low)};
      if (limits->high < all.high) filter.max = {ValueAccess::Make(type, limits->high)};
    } else if (const auto& fl = conditions.float_limits; fl && fl->NonEmpty(type == Type::Float32)) {
      if (fl->low) filter.min = {MakeFloatValue(type, fl->low->value), fl->low->inclusive};
      if (fl->high) filter.max = {MakeFloatValue(type, fl->high->value), fl->high->inclusive};
    }
    if (conditions.not_null || filter.min || filter.max || !filter.one_of.empty() || !filter.none_of.empty())
      filter.nulls = Nulls::None;
    else if (conditions.null)
      filter.nulls = Nulls::Only;
    if (filter.nulls != Nulls::Any) filters.push_back(std::move(filter));
  }
  return filters;
}

std::shared_ptr<BatchSource> OpenOnFirstRead(const Schema& schema, ScanRequest request,
                                             std::shared_ptr<const OpenSource> open,
                                             std::shared_ptr<const SourceBounds> bounds) {
  auto narrowed = request.Project(schema);
  return std::make_shared<OpenedSource>(std::move(narrowed), std::move(request), std::move(open), std::move(bounds));
}

std::optional<Batch> ReadSource(BatchSource& source, const QueryState& query, SourceRead* read) {
  if (auto* opened = dynamic_cast<OpenedSource*>(&source)) return opened->Read(&query, read);
  return ReadNext(source, read);
}
}  // namespace quixote::detail

namespace quixote {
Schema ScanRequest::Project(const Schema& registered) const {
  Schema out{{}, registered.metadata};
  out.fields.reserve(columns.size());
  for (const auto column : columns) {
    if (column >= registered.fields.size())
      throw EngineError(ErrorCode::Invalid, "the schema has no column at position " + std::to_string(column));
    out.fields.push_back(registered.fields[column]);
  }
  return out;
}
}  // namespace quixote
