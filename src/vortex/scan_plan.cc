// SPDX-License-Identifier: MIT
#include "vortex/scan_plan.h"

#include <algorithm>
#include <atomic>
#include <mutex>

#include "batch.h"
#include "pipeline.h"
#include "query.h"
#include "quixote/vortex.h"
#include "runtime.h"
#include "sql/catalog.h"
#include "vortex/source.h"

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
  State(std::shared_ptr<const Files> files, const std::vector<Granule>& granules,
        std::shared_ptr<QueryBudget> budget, const ScanProjection& projection, std::size_t contexts)
      : files_(std::move(files)), granules_(granules), budget_(std::move(budget)),
        resource_(std::make_shared<BudgetResource>(budget_)), filtering_(projection.filtering) {
    // Read the union of predicate and output columns once, in schema order.
    std::vector<std::size_t> wanted(projection.filters.begin(), projection.filters.end());
    wanted.insert(wanted.end(), projection.outputs.begin(), projection.outputs.end());
    std::sort(wanted.begin(), wanted.end());
    wanted.erase(std::unique(wanted.begin(), wanted.end()), wanted.end());
    for (const auto column : wanted) read_names_.push_back(files_->schema.fields[column].name);
    auto position = [&](std::size_t column) {
      return std::size_t(std::lower_bound(wanted.begin(), wanted.end(), column) - wanted.begin());
    };
    for (const auto column : projection.filters) filter_positions_.push_back(position(column));
    for (const auto column : projection.outputs) output_positions_.push_back(position(column));
    for (std::size_t i = 0; i < contexts; ++i) contexts_.push_back(std::make_unique<Context>());
  }

  ScanResult Next(QueryState& query, std::size_t index, uint64_t max_rows, ScanWork&) override {
    auto& c = *contexts_[index];
    for (;;) {
      if (c.held && c.held_position < c.held->num_rows()) return Slice(c, max_rows);
      c.filter.clear();
      c.output.clear();
      c.held.reset();
      if (!c.granule) {
        const auto next = next_granule_.fetch_add(1, std::memory_order_relaxed);
        if (next >= granules_.size()) return {ScanStatus::Finished, {}, 0};
        c.granule = granules_[next];
        c.delivered = 0;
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
      Fetch fetched;
      {
        std::lock_guard lock(c.mutex);
        if (c.pending && !c.fetched) return {ScanStatus::Waiting, {}, 0};
        if (c.pending) {
          fetched = std::move(*c.fetched);
          c.fetched.reset();
          c.pending = false;
        }
      }
      if (fetched.batch) {
        // Copy into budget-charged storage and release Vortex's buffers now.
        c.held = OwnSharedBuffers(budget_, resource_.get(), std::move(*fetched.batch), true);
        c.held_position = 0;
        continue;
      }
      if (fetched.eof) {
        if (c.delivered != granule_rows)
          throw EngineError(ErrorCode::Internal, "Vortex returned " + std::to_string(c.delivered) + " of " +
              std::to_string(granule_rows) + " rows from " + Quoted(files_->sources[c.granule->file].path()));
        c.reader.reset();
        c.granule.reset();
        continue;
      }
      StartRead(query, index, c);
      return {ScanStatus::Waiting, {}, 0};
    }
  }

  std::optional<std::span<const Column>> BorrowOutput(std::size_t index, uint32_t) override {
    return std::span<const Column>(contexts_[index]->output);
  }

  ScanOutput Hydrate(std::size_t index, uint32_t, std::span<const uint32_t>) override {
    return {contexts_[index]->output, false};
  }

 private:
  struct Fetch {
    std::optional<Batch> batch;
    bool eof = false;
  };
  struct Context {
    std::optional<Granule> granule;
    uint64_t delivered = 0;  // Rows of this granule already returned.
    std::optional<RangeReader> reader;  // Used only inside this context's I/O body.
    std::optional<Batch> held;
    uint64_t held_position = 0;
    std::vector<Column> filter, output;
    std::mutex mutex;
    bool pending = false;  // A read was accepted and its result not yet consumed.
    std::optional<Fetch> fetched;
  };

  uint64_t Ordinal(const Context& c) const {
    return c.granule->ordinal_base + c.delivered;
  }

  ScanResult Slice(Context& c, uint64_t max_rows) {
    const uint64_t rows = std::min(max_rows, c.held->num_rows() - c.held_position);
    const auto columns = Columns(*c.held);
    auto view = [&](std::size_t position) {
      Column column = columns[position];
      column.offset += c.held_position;
      return column;
    };
    c.filter.clear();
    c.output.clear();
    for (const auto position : filter_positions_) c.filter.push_back(view(position));
    for (const auto position : output_positions_) c.output.push_back(view(position));
    const uint64_t ordinal = Ordinal(c);
    c.delivered += rows;
    c.held_position += rows;
    return {ScanStatus::Ready, filtering_ ? std::span<const Column>(c.filter) : std::span<const Column>(c.output),
            rows, ordinal};
  }

  void StartRead(QueryState& query, std::size_t index, Context& c) {
    {
      std::lock_guard lock(c.mutex);
      c.pending = true;
    }
    // A failure propagates to the runtime, which keeps the first error and
    // never resumes this context.
    query.StartIO(index, [this, &query, &c] {
      if (query.IsTerminal()) return;
      Fetch result;
      if (!c.reader) {
        const auto& granule = *c.granule;
        if (granule.positions) {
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
        } else {
          c.reader.emplace(*files_->session, files_->sources[granule.file], read_names_,
                           granule.begin, granule.end);
        }
      }
      // Conversion storage is not charged to the budget; read the settled
      // remaining balance under the ledger mutex so concurrent overdraw claims
      // cannot expose a wrapped uint64_t.
      uint64_t available = 0;
      {
        auto& state = *budget_->state();
        std::lock_guard lock(state.ledger->mutex);
        BudgetState::Exact exact(state);
        available = state.remaining.load(std::memory_order_relaxed);
      }
      result.batch = c.reader->Next(available);
      result.eof = !result.batch;
      std::lock_guard lock(c.mutex);
      c.fetched = std::move(result);
    });
  }

  std::shared_ptr<const Files> files_;
  const std::vector<Granule> granules_;
  std::shared_ptr<QueryBudget> budget_;
  std::shared_ptr<BudgetResource> resource_;
  const bool filtering_;
  std::vector<std::string> read_names_;
  std::vector<std::size_t> filter_positions_, output_positions_;
  std::vector<std::unique_ptr<Context>> contexts_;
  std::atomic<std::size_t> next_granule_{0};
};

class Plan final : public ScanPlan {
 public:
  Plan(const std::vector<std::string>& paths, const std::optional<std::vector<std::string>>& columns,
       uint64_t granule_rows)
      : files_(OpenFiles(paths, columns)) {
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
    constexpr std::size_t kFetchGranulePositions = 2048;
    std::vector<Granule> granules;
    std::size_t pos_idx = 0;
    for (std::size_t f = 0; f < files_->sources.size() && pos_idx < requested->size(); ++f) {
      const uint64_t rows = files_->sources[f].rows();
      if (rows == 0) continue;
      const uint64_t file_end = files_->base[f] + rows;
      std::size_t end_idx = pos_idx;
      while (end_idx < requested->size() && (*requested)[end_idx] < file_end) ++end_idx;
      if (end_idx == pos_idx) continue;
      for (std::size_t first = pos_idx; first < end_idx; first += kFetchGranulePositions) {
        const std::size_t count = std::min<std::size_t>(kFetchGranulePositions, end_idx - first);
        granules.push_back({f, 0, rows, first, requested, first, count});
      }
      pos_idx = end_idx;
    }
    return std::make_shared<Plan>(files_, std::move(granules), requested->size());
  }
  std::unique_ptr<ScanState> Open(std::shared_ptr<QueryBudget> budget, const ScanProjection& projection,
                                  std::size_t contexts, std::span<const ScanKeyFilter>) const override {
    return std::make_unique<State>(files_, granules_, std::move(budget), projection, contexts);
  }

 private:
  std::shared_ptr<const Files> files_;
  std::vector<Granule> granules_;
  uint64_t total_rows_ = 0;
  bool is_position_fetch_ = false;
};
}  // namespace

std::shared_ptr<ScanPlan> MakeVortexScan(std::vector<std::string> paths, std::optional<std::vector<std::string>> columns,
                                         uint64_t granule_rows) {
  if (paths.empty()) throw EngineError(ErrorCode::Invalid, "ScanVortex requires at least one path");
  return std::make_shared<Plan>(paths, columns, granule_rows);
}
}  // namespace quixote::detail::vortex

namespace quixote {
Query ScanVortex(const Session& session, const std::string& path, std::optional<std::vector<std::string>> columns) {
  return ScanVortex(session, std::vector<std::string>{path}, std::move(columns));
}

Query ScanVortex(const Session& session, const std::vector<std::string>& paths,
                 std::optional<std::vector<std::string>> columns) {
  (void)detail::RuntimeAccess::Bind(session);
  auto scan = detail::vortex::MakeVortexScan(paths, std::move(columns));
  return detail::QueryAccess::Make(session, std::make_shared<detail::Input>(std::move(scan)));
}

void EnableVortexSql(Session& session) {
  detail::FileFormatSqlHooks hooks;
  hooks.scan = [](const Session& s, const std::vector<std::string>& paths) { return ScanVortex(s, paths); };
  hooks.inspect = [](const Session& s, const std::vector<std::string>& paths) {
    return ScanVortex(s, paths).schema();
  };
  hooks.write = [](const Query& query, const std::string& path, std::string_view compression, bool overwrite,
                   ExecutionOptions options) {
    if (!compression.empty())
      throw EngineError(ErrorCode::Invalid, "Vortex files do not take a COPY compression option");
    WriteVortex(query, path, {.overwrite = overwrite}, options);
  };
  detail::CatalogAccess::SetFormatHooks(session, "vortex", std::move(hooks));
}

namespace {
void RegisterExpandedVortex(Session& session, std::string name, std::vector<std::string> expanded) {
  if (expanded.empty()) throw EngineError(ErrorCode::Invalid, "RegisterVortex requires at least one path");
  EnableVortexSql(session);
  auto schema = ScanVortex(session, expanded).schema();
  detail::CatalogAccess::RegisterFileEntry(session, "vortex", std::move(name), std::move(expanded), std::move(schema),
                                           false);
}
}  // namespace

void RegisterVortex(Session& session, std::string name, const std::string& path) {
  RegisterExpandedVortex(session, std::move(name), detail::CatalogAccess::ExpandFilePath(path, "vortex"));
}

void RegisterVortex(Session& session, std::string name, const std::vector<std::string>& paths) {
  if (paths.empty()) throw EngineError(ErrorCode::Invalid, "RegisterVortex requires at least one path");
  std::vector<std::string> expanded;
  expanded.reserve(paths.size());
  for (const auto& p : paths) {
    auto ex = detail::CatalogAccess::ExpandFilePath(p, "vortex");
    expanded.insert(expanded.end(), ex.begin(), ex.end());
  }
  RegisterExpandedVortex(session, std::move(name), std::move(expanded));
}
}  // namespace quixote
