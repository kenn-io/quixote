// SPDX-License-Identifier: MIT
#include "table_source.h"
#include "pipeline.h"
#include "scan_predicate.h"
#include "quixote/error.h"
#include <algorithm>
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

class OpenedSource final : public BatchSource {
 public:
  OpenedSource(Schema schema, ScanRequest request, std::shared_ptr<const OpenSource> open)
      : schema_(std::move(schema)), request_(std::move(request)), open_(std::move(open)) {}
  const Schema& schema() const override { return schema_; }

  std::optional<Batch> Next() override {
    if (!open_) return {};
    std::optional<Batch> batch;
    try {
      if (!source_) Open();
      batch = source_->Next();
      if (batch) CheckSchema(schema_, batch->schema());
    } catch (...) {
      Drop();
      throw;
    }
    if (!batch) Drop();
    return batch;
  }

  void RequestCancel() noexcept override {
    // Next() can end the read while the host handles this call. As in Drop().
    std::shared_ptr<const OpenSource> open;
    std::shared_ptr<BatchSource> source;
    {
      std::lock_guard lock(mutex_);
      if (std::exchange(cancelled_, true)) return;
      open = open_;
      source = source_;
    }
    if (source) source->RequestCancel();
  }

 private:
  void CheckCancelled() const {
    if (cancelled_) throw EngineError(ErrorCode::Cancelled, "table source cancelled");
  }

  void Open() {
    {
      std::lock_guard lock(mutex_);
      CheckCancelled();
    }
    auto source = (*open_)(request_);
    if (!source) throw EngineError(ErrorCode::Invalid, "table source returned no batch source");
    if (!Input::Claim(*source))
      throw EngineError(ErrorCode::Invalid, "table source returned a batch source that is already in use");
    CheckSchema(schema_, source->schema());
    // A cancel that came during the open found no source to pass on to. Either
    // this check sees it, or it sees the source.
    std::lock_guard lock(mutex_);
    CheckCancelled();
    source_ = std::move(source);
  }

  // Ends the read. The host's destructors run without the lock, the source's
  // before those of the captures of `open`, which it may refer to.
  void Drop() noexcept {
    std::shared_ptr<const OpenSource> open;
    std::shared_ptr<BatchSource> source;
    std::lock_guard lock(mutex_);
    open.swap(open_);
    source.swap(source_);
  }

  const Schema schema_;
  const ScanRequest request_;
  // Next() alone changes these two. It reads them without the lock, since the
  // engine makes one call at a time.
  std::shared_ptr<const OpenSource> open_;
  std::shared_ptr<BatchSource> source_;
  std::mutex mutex_;  // Guards cancelled_ and changes to open_ and source_.
  bool cancelled_ = false;
};
}  // namespace

std::vector<ScanRequest::Range> FilterHints(const Schema& schema, const BoundPlan& plan) {
  struct Limits { int64_t low, high; };
  const auto limits_of = [](Type type) {
    const auto bits = type.is_date() ? ValueBitWidth(type) : type.integer_bits();
    if (type.is_unsigned_integer()) return Limits{0, (int64_t{1} << bits) - 1};
    const int64_t high = INT64_MAX >> (64 - bits);
    return Limits{-high - 1, high};
  };
  std::map<std::size_t, Limits> limits;
  // BindIntegerRange takes the width from the type of an integer or date column
  // and only computes an address in its data, so columns without data will do.
  const std::vector<Column> no_data(schema.fields.size());
  auto add = [&](auto&& self, const BoundExpr& expr) -> void {
    if (expr.op == Op::And) {
      self(self, *expr.left);
      self(self, *expr.right);
      return;
    }
    if (expr.op == Op::NotEqual) return;  // Two ranges.
    // A zero width says that no value of the type passes. Any range holds then.
    const auto bound = BindIntegerRange(expr, no_data, 0);
    if (!bound || !bound->width) return;
    std::size_t column = 0;
    VisitColumnRefs(expr, [&](std::size_t c) { column = c; });
    const auto& type = schema.fields[column].type;
    // Values of UInt64 need not fit the ends of a range.
    if ((!type.integer_bits() && !type.is_date()) || type == Type::UInt64) return;
    auto& limit = limits.try_emplace(column, limits_of(type)).first->second;
    limit.low = std::max(limit.low, static_cast<int64_t>(bound->lower));
    limit.high = std::min(limit.high, static_cast<int64_t>(bound->lower + bound->extent));
  };
  // A row reaches a filter once it has passed those before it.
  for (const auto& predicate : plan.predicates) {
    if (!IsNonThrowingScanExpr(*predicate)) break;
    add(add, *predicate);
  }
  std::vector<ScanRequest::Range> ranges;
  for (const auto& [column, limit] : limits) {
    if (limit.low > limit.high) continue;
    const auto type = limits_of(schema.fields[column].type);
    ScanRequest::Range range{column, {}, {}};
    if (limit.low > type.low) range.min = limit.low;
    if (limit.high < type.high) range.max = limit.high;
    if (range.min || range.max) ranges.push_back(range);
  }
  return ranges;
}

std::shared_ptr<BatchSource> OpenOnFirstRead(const Schema& schema, ScanRequest request,
                                             std::shared_ptr<const OpenSource> open) {
  Schema narrowed{{}, schema.metadata};
  narrowed.fields.reserve(request.columns.size());
  for (const auto column : request.columns) narrowed.fields.push_back(schema.fields[column]);
  return std::make_shared<OpenedSource>(std::move(narrowed), std::move(request), std::move(open));
}
}  // namespace quixote::detail
