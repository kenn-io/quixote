// SPDX-License-Identifier: MIT
#include "vortex/scan_plan.h"

#include <algorithm>
#include <atomic>
#include <numeric>

#include "batch.h"
#include "kernels.h"
#include "pipeline.h"
#include "profile.h"
#include "query.h"
#include "quixote/vortex.h"
#include "runtime.h"
#include "runtime_filter.h"
#include "simd_filter.h"
#include "sql/catalog.h"
#include "vortex/arrow_filter.h"
#include "vortex/deferred_payload.h"
#include "vortex/narrow_decimal.h"
#include "vortex/pushdown.h"
#include "vortex/source.h"
#include "vortex/write.h"

namespace quixote::detail::vortex {
namespace {
// Planning state shared by every execution of a query.
struct Files {
  std::shared_ptr<const SessionHandle> session;  // See SharedSession.
  std::vector<std::string> paths;  // Literal, normalized paths.
  std::vector<FileSource> sources;
  std::vector<uint64_t> base;  // Source ordinal of each file's first row.
  Schema schema;               // Selected fields in output order.
};

struct Granule {
  std::size_t file = 0;
  uint64_t begin = 0, end = 0;
  uint64_t ordinal_base = 0;
  std::shared_ptr<const std::pmr::vector<uint64_t>> positions;
  std::size_t pos_offset = 0, pos_count = 0;
};

std::string Quoted(const std::string& path) { return "'" + path + "'"; }

// Sample complete ranges. Commit each range's entire contribution before
// counting it, since a switch to a single pass is permanent.
struct AdaptiveRead {
  std::atomic<bool> enabled{false};
  std::atomic<int64_t> balance{0};
  std::atomic<uint64_t> scans{0};

  void Record(uint64_t rows, uint64_t passed, uint64_t divisor) {
    balance.fetch_add(int64_t(divisor * passed) - int64_t(rows), std::memory_order_relaxed);
    if (scans.fetch_add(1, std::memory_order_acq_rel) + 1 >= 4 && balance.load(std::memory_order_relaxed) > 0)
      enabled.store(false, std::memory_order_relaxed);
  }
};

// Combine adjacent granules of the same file to amortize scan setup.
constexpr std::size_t kGranulesPerScan = 4;
constexpr std::size_t kPushedGranules = 4;
constexpr std::size_t kFileGranules = 16;

// Cuts a fetch by position so that its contexts can share it. Every piece starts
// a Vortex scan of its own and can decode a chunk that another piece decodes too.
// So the pieces are only as small as it takes to give each of up to 32 contexts one.
// The last piece of a file can be smaller.
std::vector<Granule> ShareFetch(const std::vector<Granule>& files, uint64_t positions, std::size_t contexts) {
  constexpr std::size_t kMaxFetchContexts = 32, kMinFetchRows = 64, kMaxFetchRows = 2048;
  const std::size_t sharing = std::clamp<std::size_t>(contexts, 1, kMaxFetchContexts);
  const std::size_t rows = std::clamp<std::size_t>((positions + sharing - 1) / sharing, kMinFetchRows, kMaxFetchRows);
  std::vector<Granule> pieces;
  for (auto piece : files) {
    const std::size_t end = piece.pos_offset + piece.pos_count;
    for (; piece.pos_offset < end; piece.pos_offset += rows) {
      piece.ordinal_base = piece.pos_offset;
      piece.pos_count = std::min(rows, end - piece.pos_offset);
      pieces.push_back(piece);
    }
  }
  return pieces;
}

bool SmallDecimal(const Field& field) {
  return field.type.id() == TypeId::Decimal128 && field.type.precision() <= 18;
}

bool Narrowable(const Field& field, const Column& column) {
  return SmallDecimal(field) && !column.value_width;
}

uint64_t ColumnBytes(const Column& column) {
  uint64_t bytes = column.values.size() + column.validity.size() + column.offsets.size();
  if (column.children)
    for (const auto& child : column.children->columns) bytes += ColumnBytes(child);
  return bytes;
}

uint64_t BatchBytes(std::span<const Column> columns) {
  uint64_t bytes = 0;
  for (const auto& column : columns) bytes += ColumnBytes(column);
  return bytes;
}

// Vortex 0.93 exposes no per-range key bounds. Check the projected key on
// the same immutable sources before any context may discard a partial sum.
// Each granule has one writer. The last one checks the boundaries in file
// order, including across empty files. Equal endpoints remain mergeable.
struct KeyOrder {
  struct Bounds {
    int64_t first, last;

    template <class T>
    bool Append(const Column& column, uint64_t rows, bool initial) {
      const auto* values = column.values.data() + column.offset * sizeof(T);
      for (uint64_t i = 0; i < rows; ++i) {
        T key;
        std::memcpy(&key, values + i * sizeof(T), sizeof(key));
        if (!i && initial) first = key;
        else if (key < last) return false;
        last = key;
      }
      return true;
    }
  };
  enum class Status { Checking, Ordered, Unordered };

  KeyOrder(const Field& key, size_t count, std::pmr::memory_resource* resource)
      : field(key), bounds(count, resource) {}

  const Field& field;
  std::pmr::vector<Bounds> bounds;
  std::atomic<size_t> next{0}, completed{0};
  std::atomic<Status> status{Status::Checking};
};

std::shared_ptr<const Files> OpenFiles(const std::vector<std::string>& paths,
                                       const std::optional<std::vector<std::string>>& columns) {
  auto files = std::make_shared<Files>();
  for (const auto& path : paths) files->paths.push_back(LiteralPath(path));
  files->session = SharedSession(files->paths);
  std::vector<std::string> names;
  uint64_t ordinal = 0;
  for (const auto& path : files->paths) {
    auto source = FileSource::Open(*files->session, path);
    if (files->sources.empty()) {
      if (columns) {
        for (const auto& name : *columns) {
          if (std::find(names.begin(), names.end(), name) != names.end())
            throw EngineError(ErrorCode::Invalid, "duplicate Vortex column: " + name);
          names.push_back(name);
          files->schema.fields.push_back(source.Select(name));
        }
      } else {
        files->schema = source.schema();
        for (const auto& field : files->schema.fields) names.push_back(field.name);
      }
    } else {
      for (auto& field : files->schema.fields) {
        const auto& other = source.Select(field.name);
        if (other.type != field.type)
          throw EngineError(ErrorCode::Invalid,
                            "incompatible Vortex type for column " + field.name + " in " + Quoted(path));
        field.nullable |= other.nullable;
      }
      // Selecting all columns means every file has the same set, as for Parquet.
      if (!columns && source.columns().size() != names.size()) {
        for (const auto& column : source.columns())
          if (std::find(names.begin(), names.end(), column.name) == names.end())
            throw EngineError(ErrorCode::Invalid, "unexpected Vortex column: " + column.name + " in " + Quoted(path));
      }
    }
    if (source.rows() > UINT64_MAX - ordinal)
      throw EngineError(ErrorCode::Invalid, "multi-file Vortex row count overflow");
    files->base.push_back(ordinal);
    ordinal += source.rows();
    files->sources.push_back(std::move(source));
  }
  return files;
}

class State final : public ScanState {
 public:
  State(std::shared_ptr<const Files> files, std::vector<Granule> granules,
        std::shared_ptr<QueryBudget> budget, const ScanProjection& projection, std::size_t contexts,
        Pushdown pushdown, std::span<const ScanKeyFilter> runtime_filters)
      : files_(std::move(files)), granules_(std::move(granules)), budget_(std::move(budget)),
        resource_(std::make_shared<BudgetResource>(budget_)), filtering_(projection.filtering),
        reduction_(projection.scalar_reduction || projection.grouped_reduction), pushdown_(pushdown) {
    // Read the union of predicate and output columns once, in schema order.
    std::vector<std::size_t> wanted(projection.filters.begin(), projection.filters.end());
    wanted.insert(wanted.end(), projection.outputs.begin(), projection.outputs.end());
    std::sort(wanted.begin(), wanted.end());
    wanted.erase(std::unique(wanted.begin(), wanted.end()), wanted.end());
    for (const auto column : wanted) read_names_.push_back(files_->schema.fields[column].name);
    read_columns_ = wanted;
    length_columns_ = projection.byte_lengths;
    filter_strings_ = !length_columns_.empty() || (filtering_ && std::ranges::any_of(wanted, [&](size_t i) {
      return files_->schema.fields[i].type == Type::Utf8;
    }));
    const bool fixed_reduction = reduction_ && !filtering_ && runtime_filters.empty() && !wanted.empty() &&
        !granules_.empty() && !granules_.front().positions && std::ranges::all_of(wanted, [&](std::size_t i) {
          const auto& type = files_->schema.fields[i].type;
          return !type.is_nested() && !type.has_byte_offsets() && type.id() != TypeId::Decimal128;
        });
    // Leave at least one range per context. Allow for validity and keep
    // half the per-context budget for the reduction and its intermediates.
    if (fixed_reduction && granules_.size() / kGranulesPerScan >= contexts) {
      uint64_t width = 0;
      for (const auto i : wanted) width += ValueBitWidth(files_->schema.fields[i].type) / 8 + 1;
      combine_rows_ = budget_->state()->limit / contexts / 2 / width;
    }
    auto position = [&](std::size_t column) {
      return std::size_t(std::lower_bound(wanted.begin(), wanted.end(), column) - wanted.begin());
    };
    for (const auto column : projection.filters) filter_positions_.push_back(position(column));
    for (const auto column : projection.outputs) output_positions_.push_back(position(column));
    // Decimal sums and products have dense kernels. Carrying even a short
    // list of gaps through grouping would disable those kernels.
    compact_decimals_ = reduction_ && std::ranges::any_of(projection.outputs, [&](std::size_t i) {
      return files_->schema.fields[i].type.id() == TypeId::Decimal128;
    });
    for (const auto& binding : runtime_filters) {
      const auto column = projection.filters[binding.column];
      keys_.push_back({filter_positions_[binding.column], 0,
                       *KeyLanes::Of(files_->schema.fields[column].type), binding.filter});
    }
    PlanPushdown(projection, contexts);
    for (std::size_t i = 0; i < contexts; ++i) contexts_.push_back(std::make_unique<Context>(resource_.get()));
    PlanDeferred(projection);
  }

  bool EnableKeyOrderCheck(size_t column) override {
    if (filtering_ || granules_.size() < 2 || granules_.front().positions) return false;
    const auto& key = files_->schema.fields[column];
    if (key.type != Type::Int32 && key.type != Type::Int64) return false;
    order_.emplace(key, granules_.size(), resource_.get());
    return true;
  }

  ScanResult Next(QueryState& query, std::size_t index, uint64_t max_rows, ScanWork& work) override {
    if (index >= contexts_.size()) return {ScanStatus::Finished, {}, 0};
    if (order_ && order_->status.load(std::memory_order_acquire) == KeyOrder::Status::Checking)
      return CheckKeyOrder(query, work.scan_profile);
    auto& c = *contexts_[index];
    c.compacted.clear();
    for (;;) {
      if (c.held && c.held_position < c.held->num_rows()) return Slice(c, max_rows, work);
      c.filter.clear();
      c.output.clear();
      c.slice.clear();
      c.held.reset();
      c.strings.reset();
      c.charge.Release();
      if (!c.granule) {
        const bool defer = defer_.enabled.load(std::memory_order_relaxed);
        const bool push = defer ? deferred_.pushed : push_.enabled.load(std::memory_order_relaxed);
        if (c.claimed == c.claimed_end) {
          const std::size_t count = defer ? deferred_granules_ :
              push ? pushed_granules_ : (combine_rows_ ? kGranulesPerScan : 1);
          const auto next = next_granule_.fetch_add(count, std::memory_order_relaxed);
          if (next >= granules_.size()) return {ScanStatus::Finished, {}, 0};
          c.claimed = next;
          c.claimed_end = std::min(next + count, granules_.size());
        }
        c.granule = granules_[c.claimed++];
        c.delivered = 0;
        c.pushed = push;
        const auto limit = defer ? deferred_rows_ : push ? UINT64_MAX : combine_rows_;
        while (c.claimed < c.claimed_end && granules_[c.claimed].file == c.granule->file &&
               granules_[c.claimed].end - c.granule->begin <= limit)
          c.granule->end = granules_[c.claimed++].end;
        if (defer) {
          c.deferred.emplace(resource_.get());
          if (!PreparePayload(query, c, work)) return {ScanStatus::Yield, {}, 0};
        }
      }
      const uint64_t granule_rows = c.granule->positions ? c.granule->pos_count
                                                         : (c.granule->end - c.granule->begin);
      if (read_names_.empty()) {
        // Row counts come from metadata; no column data is read.
        if (c.delivered == granule_rows) {
          c.granule.reset();
          continue;
        }
        const uint64_t rows = std::min(max_rows, granule_rows - c.delivered);
        const uint64_t ordinal = Ordinal(c);
        c.delivered += rows;
        c.filter.clear();
        c.output.clear();
        return {ScanStatus::Ready, {}, rows, ordinal};
      }
      // Vortex decodes on the thread that calls it, so read here on the CPU
      // context rather than on an I/O worker. Vortex reads the file on its
      // own blocking threads.
      auto batch = Read(c, work.scan_profile);
      if (batch) {
        // Keep Vortex's buffers, charged to the budget, and copy only what
        // later operators keep: filters read them in place.
        uint64_t bytes = c.strings ? c.strings->bytes() : 0;
        for (const auto& column : Columns(*batch))
          if (__builtin_add_overflow(bytes, ColumnBytes(column), &bytes))
            throw EngineError(ErrorCode::ResourceLimit, "Vortex batch size overflow");
        c.charge.Charge(budget_->state(), bytes);
        c.held = std::move(batch);
        c.held_position = 0;
        continue;
      }
      if (c.deferred && c.delivered != c.deferred->size())
        throw EngineError(ErrorCode::Internal, "short Vortex payload read");
      if (c.pushed || c.deferred) {
        // Vortex returned only the passing rows, each delivered as one source
        // row. Skipping the rest keeps source order and row counts exact.
        if (c.delivered > granule_rows)
          throw EngineError(ErrorCode::Internal, "Vortex returned more rows than it scanned from " +
              Quoted(files_->sources[c.granule->file].path()));
        const uint64_t skipped = granule_rows - c.delivered;
        const uint64_t ordinal = Ordinal(c);
        if (!c.deferred && pushdown_ == Pushdown::Adaptive)
          push_.Record(granule_rows, c.delivered, pass_divisor_);
        c.deferred.reset();
        c.reader.reset();
        c.granule.reset();
        if (skipped) return {ScanStatus::Skipped, {}, skipped, ordinal};
        continue;
      }
      if (c.delivered != granule_rows)
        throw EngineError(ErrorCode::Internal, "Vortex returned " + std::to_string(c.delivered) + " of " +
            std::to_string(granule_rows) + " rows from " + Quoted(files_->sources[c.granule->file].path()));
      c.reader.reset();
      c.granule.reset();
    }
  }

  std::optional<uint64_t> NextOrdinal(std::size_t index) const override {
    if (index >= contexts_.size()) return no_more_rows;
    const auto& c = *contexts_[index];
    if (c.granule && c.delivered < (c.granule->positions ? c.granule->pos_count : c.granule->end - c.granule->begin))
      return Ordinal(c);
    const auto next = c.claimed != c.claimed_end ? c.claimed : next_granule_.load(std::memory_order_relaxed);
    return next < granules_.size() ? granules_[next].ordinal_base : no_more_rows;
  }

  std::optional<std::span<const Column>> BorrowOutput(std::size_t index, uint32_t rows) override {
    auto& c = *contexts_[index];
    PrepareOutputs(c, rows, reduction_);
    return std::span<const Column>(c.output);
  }

  // Gathers the passing rows, or borrows dense/reduction slices in place.
  // Outputs can come from either pass of a deferred read.
  ScanOutput Hydrate(std::size_t index, uint32_t rows, std::span<const uint32_t> selection) override {
    auto& c = *contexts_[index];
    const bool all = selection.size() == rows;
    c.compacted.clear();
    // A partial selection makes Project gather into its own budget. With
    // all rows it can publish a column directly, so only reductions can
    // borrow the charged slice in that case.
    const bool dense = !all && !compact_decimals_ && selection.size() >= rows - rows / 8;
    if (dense || all) {
      PrepareOutputs(c, rows, dense || reduction_);
      return {c.output, all};
    }
    for (const auto position : c.pushed ? pushed_output_positions_ : output_positions_) {
      const auto& field = FieldAt(c, position);
      const auto& column = c.slice[position];
      if (const auto* strings = c.strings ? c.strings->At(position) : nullptr) {
        c.compacted.push_back(GatherText(c, position, *strings, selection));
      } else if (Narrowable(field, column)) {
        c.compacted.push_back(NarrowDecimal(budget_, field, column, selection.size(), selection));
      } else {
        c.compacted.push_back(GatherColumn(budget_, field, column, selection, true));
      }
    }
    return {c.compacted, true};
  }

 private:
  struct JoinKey {
    std::size_t position, pushed_position;
    KeyLanes lanes;
    const RuntimeFilter* filter;
  };

  struct Context {
    std::optional<Granule> granule;
    uint64_t delivered = 0;  // Rows of this granule already returned.
    bool pushed = false;     // Vortex evaluates this granule's predicates.
    std::size_t claimed = 0, claimed_end = 0;  // Claimed granules not yet started.
    std::optional<DeferredRows> deferred;
    std::optional<RangeReader> reader;
    std::optional<ArrowFilter> strings;
    std::optional<Batch> held;  // Vortex's buffers, charged while held.
    HeldCharge charge;
    uint64_t held_position = 0;
    // The current slice by read position; owned marks budget copies.
    std::vector<Column> slice;
    std::vector<bool> owned;
    std::pmr::vector<uint32_t> rows;  // 0, 1, ...: gathers every row of a slice.
    std::vector<Column> filter, output, compacted;
    explicit Context(std::pmr::memory_resource* resource) : rows(resource) {}
  };

  const Field& FieldAt(const Context& c, std::size_t position) const {
    return files_->schema.fields[(c.pushed ? pushed_columns_ : read_columns_)[position]];
  }

  void Iota(Context& c, uint64_t rows) {
    if (c.rows.size() < rows) {
      const auto size = c.rows.size();
      c.rows.resize(rows);
      std::iota(c.rows.begin() + size, c.rows.end(), uint32_t(size));
    }
  }

  // A pushed scan exports only outputs, residual inputs and join keys.
  // Keep the original projection for ranges claimed after adaptive fallback.
  void PlanPushdown(const ScanProjection& projection, std::size_t& contexts) {
    if (pushdown_ == Pushdown::Never || !filtering_) return;
    auto decline = [&](const char* reason) {
      filters_.clear();
      if (pushdown_ == Pushdown::Always)
        throw EngineError(ErrorCode::NotImplemented, std::string("Vortex cannot evaluate this filter: ") + reason);
    };
    if (projection.predicates.empty()) return decline("no scan predicates");
    if (projection.require_positions) return decline("source positions are required");
    const bool fixed = std::ranges::none_of(read_columns_, [&](std::size_t c) {
      return files_->schema.fields[c].type.has_byte_offsets();
    });
    // On fixed-width probes the join bitmap can discard rows before Quixote
    // tests the predicate. A broad date range in Vortex delays that cheaper
    // check, especially when many contexts claim their first range at once.
    if (fixed && pushdown_ == Pushdown::Adaptive && !keys_.empty()) return;
    pass_divisor_ = fixed ? 8 : 2;
    for (const auto& granule : granules_)
      if (granule.positions) return decline("position fetch");
    std::vector<std::string> names;
    for (const auto column : projection.filters) names.push_back(files_->schema.fields[column].name);
    for (const auto& source : files_->sources) {
      auto filter = TranslateFilter(source, projection.predicates, names);
      if (!filter.pushed || (pushdown_ == Pushdown::Always && !filter.residual.empty()))
        return decline("a predicate has no exact Vortex form");
      if (filters_.empty()) residual_.predicates = std::move(filter.residual);
      else if (filter.residual != residual_.predicates) return decline("files need different residual filters");
      filters_.push_back(std::move(filter.pushed));
    }
    // PruneInput remaps each residual expression to its own dense column
    // list. Its input slots still refer to the original filter projection.
    const auto residual = PruneInput(residual_);
    // An exact filter gives decimal groups contiguous values and lets them
    // read normalized strings in place. Switching back after a broad sample
    // would require gathering both. Amortize the reader over longer ranges
    // when there is enough work for the available contexts.
    const bool dense_groups = projection.grouped_reduction && compact_decimals_ && keys_.empty() &&
        residual_.predicates.empty() && std::ranges::any_of(projection.outputs, [&](std::size_t i) {
          return files_->schema.fields[i].type.has_byte_offsets();
        });
    // Use smaller claims for uneven string searches and when merging four
    // fixed-width ranges would leave contexts idle. With enough large files,
    // amortize opening the reader across more ranges of each file.
    const auto files = files_->sources.size();
    if (dense_groups) {
      pushdown_ = Pushdown::Always;
      // Vortex expands small decimals to 16 bytes for Arrow. Grouping
      // reads them again to narrow them. On a 64-core host these passes
      // saturated at 32 readers. Wider decimals skip the narrowing pass.
      const bool narrow = std::ranges::any_of(projection.outputs, [&](std::size_t i) {
        return SmallDecimal(files_->schema.fields[i]);
      });
      if (narrow) contexts = std::min(contexts, std::size_t{32});
      const auto ranges = (granules_.size() + contexts - 1) / contexts;
      pushed_granules_ = std::clamp(ranges, std::size_t{1}, kFileGranules);
    } else if (fixed ? granules_.size() / kPushedGranules < contexts : !residual_.predicates.empty()) {
      pushed_granules_ = 2;
    } else if (fixed && files > 1 && files >= contexts && granules_.size() / files >= kFileGranules) {
      pushed_granules_ = kFileGranules;
    }
    std::vector<std::size_t> wanted(projection.outputs.begin(), projection.outputs.end());
    for (const auto slot : residual.filters) wanted.push_back(projection.filters[slot]);
    for (const auto& key : keys_) wanted.push_back(read_columns_[key.position]);
    std::sort(wanted.begin(), wanted.end());
    wanted.erase(std::unique(wanted.begin(), wanted.end()), wanted.end());
    for (const auto column : wanted) pushed_names_.push_back(files_->schema.fields[column].name);
    auto position = [&](std::size_t column) {
      return std::size_t(std::lower_bound(wanted.begin(), wanted.end(), column) - wanted.begin());
    };
    for (const auto column : projection.outputs) pushed_output_positions_.push_back(position(column));
    for (const auto slot : residual.filters) pushed_filter_positions_.push_back(position(projection.filters[slot]));
    for (auto& key : keys_) key.pushed_position = position(read_columns_[key.position]);
    pushed_columns_ = std::move(wanted);
    push_.enabled.store(true, std::memory_order_relaxed);
  }

  void PlanDeferred(const ScanProjection& projection) {
    if (pushdown_ != Pushdown::Adaptive || projection.require_positions || !length_columns_.empty() ||
        granules_.empty() || granules_.front().positions) return;
    auto& plan = deferred_;
    // Keep partial pushdown ahead of residuals. Dense ranges can fall
    // back to ordinary pushdown.
    plan.pushed = !filters_.empty() && !residual_.predicates.empty();
    if (!keys_.empty()) {
      // If exact pushdown removes all variable-width columns, test the
      // join keys on the surviving fixed-width rows. A key-first take
      // would export the strings just to evaluate the same predicate.
      if (!filters_.empty() && !plan.pushed && std::ranges::all_of(pushed_columns_, [&](size_t i) {
            const auto& type = files_->schema.fields[i].type;
            return !type.has_byte_offsets() && !type.is_nested();
          })) return;
      for (const auto& key : keys_) plan.early.push_back(plan.pushed ? key.pushed_position : key.position);
    } else if (!plan.pushed || !plan.SplitSearch(residual_, pushed_filter_positions_)) {
      return;
    }
    plan.Split(plan.pushed ? pushed_names_ : read_names_);
    if (plan.late.empty()) return;
    // Leave two claims per worker when grouping four ranges. Use shorter
    // claims for uneven string searches. On tight budgets avoid combining
    // ranges if the position lists alone could occupy half a context.
    const auto contexts = contexts_.size();
    deferred_granules_ = !plan.pushed && granules_.size() / kGranulesPerScan >= 2 * contexts
        ? kGranulesPerScan : 2;
    const auto position_bytes = sizeof(uint64_t) * (plan.pushed ? 2 : 1);
    deferred_rows_ = budget_->state()->limit / contexts / 2 / position_bytes;
    defer_.enabled.store(true, std::memory_order_relaxed);
  }

  bool PreparePayload(QueryState& query, Context& c, ScanWork& work) {
    const auto& range = *c.granule;
    const auto& source = files_->sources[range.file];
    auto& output = *c.deferred;
    std::pmr::vector<uint64_t> candidates(resource_.get());
    const auto rows = range.end - range.begin;
    if (c.pushed) {
      ProfileScope mask(work.scan_profile, "VortexScan.Predicate");
      if (!PredicatePositions(query, budget_->state(), *files_->session, source, filters_[range.file].get(),
                              range.begin, range.end, candidates)) return false;
      mask.rows = rows;
    }
    const auto expected = c.pushed ? candidates.size() : rows;
    uint64_t seen = 0;
    ProfileScope read(work.scan_profile, c.pushed ? "VortexScan.PushedRead" : "VortexScan.Read");
    RangeReader reader(*files_->session, source, deferred_.early_names, range.begin, range.end,
                       c.pushed ? std::optional<std::span<const uint64_t>>(candidates) : std::nullopt);
    for (;;) {
      HeldCharge charge;
      ArrowFilter strings;
      auto batch = reader.Next(Available(), keys_.empty() ? &strings : nullptr);
      if (!batch) break;
      if (query.IsTerminal()) return false;
      const auto columns = Columns(*batch);
      const auto n = batch->num_rows();
      // SplitSearch probes just the first string. It can stay in Arrow
      // form until the matching rows need to survive the second read.
      const auto* text = strings.empty() ? nullptr : strings.At(0);
      const auto width = strings.empty() ? columns.size() : strings.width();
      if (width != deferred_.early.size() || n > expected - seen || n > UINT32_MAX)
        throw EngineError(ErrorCode::Internal, "unexpected Vortex probe batch");
      charge.Charge(budget_->state(), text ? strings.bytes() : BatchBytes(columns));
      std::span<const uint32_t> selected;
      if (text) {
        constexpr size_t position[]{0};
        strings.Slice(c.slice, columns, 0);
        selected = strings.Select(budget_, deferred_.search, position, c.slice, 0, n, work, {});
      } else {
        c.slice.resize(deferred_.width());
        for (size_t i = 0; i < columns.size(); ++i) c.slice[deferred_.early[i]] = columns[i];
        selected = keys_.empty()
            ? SelectRows(*work.scratch, deferred_.search, columns, 0, n, *work.selection, work.filter_profile)
            : SelectKeys(c, n, work);
      }
      if (!selected.empty()) {
        for (auto row : selected) {
          const auto index = seen + row;
          output.positions.push_back(c.pushed ? candidates[index] : range.begin + index);
        }
        if (text) {
          output.columns.push_back(text->Gather(budget_, c.slice[0].offset, selected));
        } else {
          for (auto pos : deferred_.early)
            output.columns.push_back(GatherColumn(budget_, FieldAt(c, pos), c.slice[pos], selected, true));
        }
        output.ends.push_back(output.positions.size());
      }
      c.slice.clear();
      seen += n;
      read.rows = seen;
      if (query.IsTerminal()) return false;
    }
    if (seen != expected) throw EngineError(ErrorCode::Internal, "short Vortex probe read");
    // Stay below the observed crossover near one in four passing rows.
    defer_.Record(rows, output.size(), 5);
    return !query.IsTerminal();
  }

  Column GatherText(const Context& c, size_t position, const ArrowStrings& strings,
                    std::span<const uint32_t> selection) const {
    const auto column = (c.pushed ? pushed_columns_ : read_columns_)[position];
    const auto begin = c.slice[position].offset;
    if (std::ranges::find(length_columns_, column) != length_columns_.end())
      return strings.Lengths(budget_, begin, selection);
    return strings.Gather(budget_, begin, selection);
  }

  // Copies a slice column into the budget, narrowing a small decimal.
  void Own(Context& c, std::size_t position, uint64_t rows) {
    if (c.owned[position]) return;
    const auto& field = FieldAt(c, position);
    auto& column = c.slice[position];
    if (const auto* strings = c.strings ? c.strings->At(position) : nullptr) {
      Iota(c, rows);
      column = GatherText(c, position, *strings, std::span(c.rows).first(rows));
    } else if (Narrowable(field, column)) {
      column = NarrowDecimal(budget_, field, column, rows);
    } else if (!column.validity.size() && !field.type.is_nested() && !field.type.has_byte_offsets() &&
               field.type != Type::Boolean) {
      const auto width = ValueBitWidth(field.type) / 8;
      column = Column(Buffer::Copy(budget_, {column.values.data() + column.offset * width, rows * width}));
    } else {
      Iota(c, rows);
      column = GatherColumn(budget_, field, column, std::span<const uint32_t>(c.rows).first(rows), true);
    }
    c.owned[position] = true;
  }

  // Reductions consume the slice before Next releases its charge. Even
  // when borrowing, raw string views and narrow decimals need conversion.
  void PrepareOutputs(Context& c, uint64_t rows, bool borrow) {
    c.output.clear();
    for (const auto position : c.pushed ? pushed_output_positions_ : output_positions_) {
      if (!borrow || (c.strings && c.strings->At(position)) || Narrowable(FieldAt(c, position), c.slice[position]))
        Own(c, position, rows);
      c.output.push_back(c.slice[position]);
    }
  }

  uint64_t Ordinal(const Context& c) const {
    return c.granule->ordinal_base + c.delivered;
  }

  // Test keys on the borrowed buffers before copying any payload. An exact
  // membership filter can replace a semi join, so nulls must never pass.
  std::span<const uint32_t> SelectKeys(const Context& c, uint64_t rows, ScanWork& work) const {
    auto& selection = *work.selection;
    if (selection.size() < rows) {
      selection.clear();
      selection.reserve(rows);
      selection.resize(rows);
    }
    const auto matches = CompactMasks(rows, reinterpret_cast<std::byte*>(selection.data()),
        [&](uint64_t row, unsigned lanes) {
          uint64_t mask = UINT64_MAX >> (64 - lanes);
          auto before = lanes;
          for (size_t k = 0; k < keys_.size() && mask; ++k) {
            if (work.Rests(k)) continue;
            const auto& key = keys_[k];
            const auto& column = c.slice[c.pushed ? key.pushed_position : key.position];
            const auto offset = column.offset + row;
            const auto key_lanes = key.lanes.In(column);
            mask &= key.filter->Mask(column.values.data() + offset * key_lanes.step(), key_lanes, lanes);
            if (column.validity.size())
              mask &= ValidityMask(reinterpret_cast<const uint8_t*>(column.validity.data()), offset, lanes);
            const auto after = static_cast<unsigned>(std::popcount(mask));
            if (k < work.key_trials.size()) work.key_trials[k].tested += before, work.key_trials[k].left_out += before - after;
            before = after;
          }
          return mask;
        });
    const bool tested = work.TestsKeys();
    for (auto& trial : work.key_trials) trial.rest -= std::min(trial.rest, rows);
    if (auto* scan = work.scan_profile; scan && tested) {
      ProfileSlot::Add(scan->op.runtime_filter_rows_in, rows);
      ProfileSlot::Add(scan->op.runtime_filter_rows_pruned, rows - matches);
    }
    return std::span<const uint32_t>(selection).first(matches);
  }

  ScanResult Slice(Context& c, uint64_t max_rows, ScanWork& work) {
    uint64_t rows = std::min(max_rows, c.held->num_rows() - c.held_position);
    const auto columns = Columns(*c.held);
    if (c.deferred) {
      c.slice.resize(deferred_.width());
      rows = c.deferred->Slice(deferred_, c.delivered, columns, c.held_position, rows, c.slice);
    } else if (c.strings) {
      c.strings->Slice(c.slice, columns, c.held_position);
    } else {
      c.slice.assign(columns.begin(), columns.end());
      for (auto& column : c.slice) column.offset += c.held_position;
    }
    c.owned.assign(c.slice.size(), false);
    c.filter.clear();
    c.output.clear();
    const uint64_t ordinal = Ordinal(c);
    c.delivered += rows;
    c.held_position += rows;
    // Filters read Vortex's buffers in place, except that small decimals are
    // narrowed first so comparisons take the eight-byte paths.
    const auto& positions = c.pushed ? pushed_filter_positions_ : filter_positions_;
    for (const auto position : positions) {
      if (Narrowable(FieldAt(c, position), c.slice[position]) ||
          (!work.filter_plan && c.strings && c.strings->At(position)))
        Own(c, position, rows);
      c.filter.push_back(c.slice[position]);
    }
    if (!filtering_) PrepareOutputs(c, rows, reduction_);
    if (!keys_.empty() || c.pushed || c.deferred || (filtering_ && c.strings && work.filter_plan)) {
      const BoundPlan* plan = c.deferred && keys_.empty() ? &deferred_.remaining :
          c.pushed ? &residual_ : work.filter_plan;
      std::optional<size_t> active;
      if (!keys_.empty() && !c.deferred) {
        auto selected = SelectKeys(c, rows, work);
        if (!plan || plan->predicates.empty()) return {ScanStatus::Ready, {}, rows, ordinal, selected};
        active = selected.size();
      }
      if (plan && !plan->predicates.empty()) {
        if (c.strings)
          return {ScanStatus::Ready, {}, rows, ordinal,
                  c.strings->Select(budget_, *plan, positions, c.filter, c.held_position - rows, rows, work, active)};
        std::optional<SelectedPrefix> prefix;
        if (active) prefix = SelectedPrefix{0, *active};
        return {ScanStatus::Ready, {}, rows, ordinal,
                SelectRows(*work.scratch, *plan, c.filter, 0, rows, *work.selection, work.filter_profile, prefix)};
      }
      Iota(c, rows);
      return {ScanStatus::Ready, {}, rows, ordinal, std::span<const uint32_t>(c.rows).first(rows)};
    }
    const bool ordered = order_ && order_->status.load(std::memory_order_acquire) == KeyOrder::Status::Ordered;
    return {ScanStatus::Ready, filtering_ ? std::span<const Column>(c.filter) : std::span<const Column>(c.output),
            rows, ordinal, {}, nullptr, ordered && c.delivered == rows,
            ordered && c.delivered == c.granule->end - c.granule->begin};
  }

  ScanResult CheckKeyOrder(QueryState& query, ProfileSlot* profile) {
    auto& order = *order_;
    const size_t index = order.next.fetch_add(1, std::memory_order_relaxed);
    if (index >= granules_.size()) return {ScanStatus::Waiting, {}, 0};
    ProfileScope check(profile, "VortexScan.CheckKeyOrder");
    const auto& granule = granules_[index];
    RangeReader reader(*files_->session, files_->sources[granule.file], {&order.field.name, 1},
                       granule.begin, granule.end);
    auto& bounds = order.bounds[index];
    uint64_t seen = 0;
    while (auto batch = reader.Next(Available())) {
      const auto& column = Columns(*batch).front();
      HeldCharge charge;
      charge.Charge(budget_->state(), ColumnBytes(column));
      const auto rows = batch->num_rows();
      const bool sorted = !column.validity.size() && (order.field.type == Type::Int64
          ? bounds.Append<int64_t>(column, rows, !seen)
          : bounds.Append<int32_t>(column, rows, !seen));
      seen += rows;
      check.rows = seen;
      if (!sorted || query.IsTerminal()) {
        if (order.status.exchange(KeyOrder::Status::Unordered) == KeyOrder::Status::Checking) query.Wake();
        return {ScanStatus::Yield, {}, 0};
      }
    }
    if (seen != granule.end - granule.begin)
      throw EngineError(ErrorCode::Internal, "unexpected row count checking Vortex key order");
    if (order.completed.fetch_add(1, std::memory_order_acq_rel) + 1 == order.bounds.size()) {
      const bool sorted = std::adjacent_find(order.bounds.begin(), order.bounds.end(),
          [](const auto& a, const auto& b) { return a.last > b.first; }) == order.bounds.end();
      order.status.store(sorted ? KeyOrder::Status::Ordered : KeyOrder::Status::Unordered,
                         std::memory_order_release);
      query.Wake();
    }
    return {ScanStatus::Yield, {}, 0};
  }

  std::optional<Batch> Read(Context& c, ProfileSlot* profile) {
    // A pull includes decoding and Arrow conversion. Vortex owns the file I/O,
    // so this interval is scan work, not a physical read request.
    if (c.deferred && !c.deferred->size()) return {};
    ProfileScope pull(profile, c.deferred ? "VortexScan.DeferredPayload" :
                       c.pushed ? "VortexScan.PushedRead" : "VortexScan.Read");
    if (!c.reader) {
      const auto& granule = *c.granule;
      if (c.deferred) {
        // vx_data_source_scan copies the file-local positions.
        c.reader.emplace(*files_->session, files_->sources[granule.file], deferred_.late_names,
                         granule.begin, granule.end, c.deferred->positions);
        std::pmr::vector<uint64_t>(resource_.get()).swap(c.deferred->positions);
      } else if (granule.positions) {
        const uint64_t base = files_->base[granule.file];
        const auto global =
            std::span<const uint64_t>(*granule.positions).subspan(granule.pos_offset, granule.pos_count);
        if (base == 0) {
          c.reader.emplace(*files_->session, files_->sources[granule.file], read_names_,
                           granule.begin, granule.end, global);
        } else {
          std::pmr::vector<uint64_t> local(resource_.get());
          local.reserve(global.size());
          for (const uint64_t pos : global) local.push_back(pos - base);
          c.reader.emplace(*files_->session, files_->sources[granule.file], read_names_,
                           granule.begin, granule.end, std::span<const uint64_t>(local));
        }
      } else if (c.pushed) {
        c.reader.emplace(*files_->session, files_->sources[granule.file], pushed_names_,
                         granule.begin, granule.end, std::nullopt, filters_[granule.file].get());
      } else {
        c.reader.emplace(*files_->session, files_->sources[granule.file], read_names_,
                         granule.begin, granule.end);
      }
    }
    // Capture raw Arrow strings when filtering, computing byte lengths, or
    // copying outputs into the budget. A fully pushed reduction with no
    // residuals, runtime keys, or byte-length projections borrows the
    // normalized column directly, keeping NormalizeArray's short-view paths.
    const bool capture_strings = !c.deferred && filter_strings_ &&
        (!c.pushed || !residual_.predicates.empty() || !keys_.empty() || !length_columns_.empty() || !reduction_);
    auto batch = c.reader->Next(Available(), capture_strings ? &c.strings.emplace() : nullptr);
    if (c.strings && c.strings->empty()) c.strings.reset();
    if (batch) pull.rows = batch->num_rows();
    return batch;
  }

  uint64_t Available() const {
    // Conversion storage is not charged to the budget; read a non-wrapped
    // balance lock-free so Vortex pulls do not stall concurrent allocations.
    return budget_->state()->Available();
  }

  std::shared_ptr<const Files> files_;
  const std::vector<Granule> granules_;
  std::shared_ptr<QueryBudget> budget_;
  std::shared_ptr<BudgetResource> resource_;
  std::optional<KeyOrder> order_;
  const bool filtering_;
  bool filter_strings_ = false;
  std::vector<size_t> length_columns_;
  const bool reduction_;
  bool compact_decimals_ = false;
  uint64_t combine_rows_ = 0;
  Pushdown pushdown_;
  std::vector<std::string> read_names_;
  std::vector<std::size_t> read_columns_, filter_positions_, output_positions_;
  std::vector<JoinKey> keys_;
  DeferredPayload deferred_;
  size_t deferred_granules_ = 1;
  uint64_t deferred_rows_ = 0;
  AdaptiveRead defer_;
  // All files share one residual plan and projection.
  std::vector<ExpressionHandle> filters_;
  BoundPlan residual_;
  std::vector<std::string> pushed_names_;
  std::vector<std::size_t> pushed_columns_, pushed_output_positions_, pushed_filter_positions_;
  std::size_t pushed_granules_ = kPushedGranules;
  uint64_t pass_divisor_ = 2;
  AdaptiveRead push_;
  std::vector<std::unique_ptr<Context>> contexts_;
  std::atomic<std::size_t> next_granule_{0};
};

class Plan final : public ScanPlan {
 public:
  Plan(const std::vector<std::string>& paths, const std::optional<std::vector<std::string>>& columns,
       uint64_t granule_rows, Pushdown pushdown)
      : files_(OpenFiles(paths, columns)), pushdown_(pushdown) {
    if (granule_rows == 0) throw EngineError(ErrorCode::Internal, "Vortex granule size must be positive");
    for (std::size_t f = 0; f < files_->sources.size(); ++f) {
      const uint64_t rows = files_->sources[f].rows();
      total_rows_ += rows;
      for (uint64_t begin = 0; begin < rows; begin += std::min(granule_rows, rows - begin)) {
        const uint64_t end = begin + std::min(granule_rows, rows - begin);
        granules_.push_back({f, begin, end, files_->base[f] + begin, {}, 0, 0});
      }
    }
  }
  Plan(std::shared_ptr<const Files> files, std::vector<Granule> granules, uint64_t total_rows)
      : files_(std::move(files)), granules_(std::move(granules)),
        total_rows_(total_rows), is_position_fetch_(true) {}
  const Schema& schema() const override { return files_->schema; }
  const char* ProfileName() const override { return "VortexScan"; }
  bool NeedsRuntimeFilter(std::size_t, const RuntimeFilter& filter) const override {
    // Bounds alone cannot skip Vortex reads. Testing them on decoded rows
    // slowed joins against a full key range, where almost every row passes.
    return !is_position_fetch_ && !filter.words().empty();
  }
  void ProjectByteLengths(BoundPlan& plan, ScanProjection& projection) const override {
    detail::ProjectByteLengths(plan, projection);
  }
  bool CanFetchPositions() const override { return !is_position_fetch_; }
  bool IsPositionFetch() const override { return is_position_fetch_; }
  std::optional<uint64_t> EstimatedRows() const override { return total_rows_; }
  std::shared_ptr<ScanPlan> FetchPositions(
      std::shared_ptr<const std::pmr::vector<uint64_t>> requested) const override {
    if (is_position_fetch_) return {};
    if (!requested) throw EngineError(ErrorCode::Invalid, "position fetch requires positions");
    for (std::size_t i = 0; i < requested->size(); ++i) {
      if (i && (*requested)[i] <= (*requested)[i - 1])
        throw EngineError(ErrorCode::Invalid, "position fetch requires strictly increasing positions");
      if ((*requested)[i] >= total_rows_)
        throw EngineError(ErrorCode::Invalid, "position fetch index exceeds scan row count");
    }
    std::vector<Granule> granules;  // One for each file that has a position. Open divides them.
    std::size_t pos_idx = 0;
    for (std::size_t f = 0; f < files_->sources.size() && pos_idx < requested->size(); ++f) {
      const uint64_t rows = files_->sources[f].rows();
      if (rows == 0) continue;
      const uint64_t file_end = files_->base[f] + rows;
      std::size_t end_idx = pos_idx;
      while (end_idx < requested->size() && (*requested)[end_idx] < file_end) ++end_idx;
      if (end_idx == pos_idx) continue;
      granules.push_back({f, 0, rows, pos_idx, requested, pos_idx, end_idx - pos_idx});
      pos_idx = end_idx;
    }
    return std::make_shared<Plan>(files_, std::move(granules), requested->size());
  }
  std::unique_ptr<ScanState> Open(std::shared_ptr<QueryBudget> budget, const ScanProjection& projection,
                                  std::size_t contexts, std::span<const ScanKeyFilter> runtime_filters) const override {
    return std::make_unique<State>(files_, is_position_fetch_ ? ShareFetch(granules_, total_rows_, contexts) : granules_,
                                   std::move(budget), projection, contexts, pushdown_, runtime_filters);
  }

 private:
  std::shared_ptr<const Files> files_;
  std::vector<Granule> granules_;
  uint64_t total_rows_ = 0;
  bool is_position_fetch_ = false;
  Pushdown pushdown_ = Pushdown::Never;  // Position fetches carry no predicates.
};
}  // namespace

std::shared_ptr<ScanPlan> MakeVortexScan(std::vector<std::string> paths, std::optional<std::vector<std::string>> columns,
                                         uint64_t granule_rows, Pushdown pushdown) {
  if (paths.empty()) throw EngineError(ErrorCode::Invalid, "ScanVortex requires at least one path");
  return std::make_shared<Plan>(paths, columns, granule_rows, pushdown);
}
}  // namespace quixote::detail::vortex

namespace quixote {
namespace {
Query ScanExpandedVortex(const Session& session, const std::vector<std::string>& expanded,
                         std::optional<std::vector<std::string>> columns = std::nullopt) {
  (void)detail::RuntimeAccess::Bind(session);
  auto scan = detail::vortex::MakeVortexScan(expanded, std::move(columns));
  return detail::QueryAccess::Make(session, std::make_shared<detail::Input>(std::move(scan)));
}

// The files that the paths stand for, in the order of the paths.
std::vector<std::string> ExpandVortexPaths(const std::vector<std::string>& paths) {
  std::vector<std::string> expanded;
  expanded.reserve(paths.size());
  for (const auto& path : paths) {
    auto files = detail::CatalogAccess::ExpandFilePath(path, "vortex");
    expanded.insert(expanded.end(), files.begin(), files.end());
  }
  return expanded;
}
}  // namespace

Query ScanVortex(const Session& session, const std::string& path, std::optional<std::vector<std::string>> columns) {
  return ScanExpandedVortex(session, detail::CatalogAccess::ExpandFilePath(path, "vortex"), std::move(columns));
}

Query ScanVortex(const Session& session, const std::vector<std::string>& paths,
                 std::optional<std::vector<std::string>> columns) {
  return ScanExpandedVortex(session, ExpandVortexPaths(paths), std::move(columns));
}

void EnableVortexSql(Session& session) {
  detail::FileFormatSqlHooks hooks;
  hooks.scan = [](const Session& s, const std::vector<std::string>& paths, const detail::FileScanOptions&) {
    return ScanExpandedVortex(s, paths);
  };
  hooks.inspect = [](const Session& s, const std::vector<std::string>& paths) {
    return ScanExpandedVortex(s, paths).schema();
  };
  hooks.write = [](const Query& query, const std::string& path, const detail::CopyWriteOptions& copy,
                   ExecutionOptions options, const std::function<bool()>& cancelled) {
    return detail::vortex::StartWrite(query, path, {.overwrite = copy.overwrite}, options, cancelled);
  };
  detail::CatalogAccess::SetFormatHooks(session, "vortex", std::move(hooks));
}

namespace {
void RegisterExpandedVortex(Session& session, std::string name, std::vector<std::string> expanded,
                            const std::vector<std::string>& primary_key = {}) {
  if (expanded.empty()) throw EngineError(ErrorCode::Invalid, "RegisterVortex requires at least one path");
  EnableVortexSql(session);
  auto schema = ScanExpandedVortex(session, expanded).schema();
  detail::CatalogAccess::RegisterFileEntry(session, "vortex", std::move(name), std::move(expanded), std::move(schema),
                                           false, primary_key);
}
}  // namespace

void RegisterVortex(Session& session, std::string name, const std::string& path) {
  RegisterExpandedVortex(session, std::move(name), detail::CatalogAccess::ExpandFilePath(path, "vortex"));
}

void RegisterVortex(Session& session, std::string name, const std::vector<std::string>& paths) {
  detail::vortex::RegisterVortexWithKey(session, std::move(name), paths, {});
}

void detail::vortex::RegisterVortexWithKey(Session& session, std::string name, const std::vector<std::string>& paths,
                                           const std::vector<std::string>& primary_key) {
  if (paths.empty()) throw EngineError(ErrorCode::Invalid, "RegisterVortex requires at least one path");
  std::vector<std::string> expanded;
  expanded.reserve(paths.size());
  for (const auto& p : paths) {
    auto ex = detail::CatalogAccess::ExpandFilePath(p, "vortex");
    expanded.insert(expanded.end(), ex.begin(), ex.end());
  }
  RegisterExpandedVortex(session, std::move(name), std::move(expanded), primary_key);
}
}  // namespace quixote
